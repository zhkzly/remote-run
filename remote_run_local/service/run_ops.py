"""Run inspection/control operations: host selection, status, cancel, pull, sessions, and prune."""
from __future__ import annotations

import math
from pathlib import Path

from remote_run_local import shell as shell_plane, transfer, transport
from remote_run_local.config import (
    load_hosts_config,
    resolve_effective_config,
    select_host_from_catalog,
)
from remote_run_local.core import MAX_LOG_TAIL_BYTES, identifier, remote_path
from remote_run_local.service.exec_ops import follow_run, wait_for_status, wait_until_done
from remote_run_local.service.state import _lookup_run_host, _other_bound_hosts, resolve_config_path


def _select_host_for_run_op(
    config_path: Path,
    host: str | None,
    repo: str | Path | None = None,
    *,
    run_id: str | None = None,
) -> tuple[dict, dict | None]:
    default_host, hosts = load_hosts_config(config_path)
    if not host and run_id:
        inferred = _lookup_run_host(run_id, config_path, hosts)
        if inferred is not None:
            host = inferred
    if repo is not None:
        resolved = resolve_effective_config(
            config_path,
            repo_dir=Path(repo),
            cli_host=host,
            inspect_dirty=False,
            inspect_git_refs=False,
            _preloaded_catalog=(default_host, hosts),
        )
        return resolved["host"], resolved
    selected, _ = select_host_from_catalog(default_host, hosts, cli_host=host)
    return selected, None


def op_status(
    *,
    run_id: str | None = None,
    host: str | None = None,
    repo: str | Path | None = None,
    project: str = "",
    wait: float = 0.0,
    follow: bool = False,
    until_done: bool = False,
    retry_window: float | None = None,
    offset: int | None = None,
    tail_bytes: int = 8192,
    raw_log: bool = False,
    log_grep: str = "",
    log_exclude: str = "",
    limit: int = 20,
    config: str | Path | None = None,
) -> dict:
    if retry_window is not None:
        if isinstance(retry_window, bool) or not isinstance(retry_window, (int, float)) or not math.isfinite(retry_window) or retry_window < 0:
            raise ValueError("--retry-window must be a finite non-negative number of seconds")
        if not until_done:
            raise ValueError("--retry-window requires --until-done")
    cfg_path = resolve_config_path(config)
    if not run_id:
        host_cfg, resolved = _select_host_for_run_op(cfg_path, host, repo)
        if follow or until_done or wait or offset is not None or tail_bytes != 8192 or raw_log or log_grep or log_exclude:
            raise ValueError("Waiting and log options require a run_id")
        if limit < 1:
            raise ValueError("limit must be positive")
        proj_filter = project
        if not proj_filter and resolved is not None and resolved["workspace"] is not None:
            proj_filter = resolved["workspace"]["project_id"]
        return transport.ssh_call(host_cfg, "list", {"limit": limit, "project_id": proj_filter}, read_only_transport=True)

    rid = identifier(run_id, "run_id")
    if project or limit != 20:
        raise ValueError("--project and --limit are for listing runs without a run_id")
    if isinstance(tail_bytes, bool) or not isinstance(tail_bytes, int) or tail_bytes <= 0 or tail_bytes > MAX_LOG_TAIL_BYTES:
        raise ValueError(f"--tail-bytes must be an integer between 1 and {MAX_LOG_TAIL_BYTES}")
    if log_grep or log_exclude:
        if follow:
            raise ValueError("--grep/--exclude cannot be combined with --follow")
        if raw_log:
            raise ValueError("--grep/--exclude cannot be combined with --raw-log")
        if offset is not None:
            raise ValueError("--grep/--exclude cannot be combined with --offset")
    host_cfg, resolved = _select_host_for_run_op(cfg_path, host, repo, run_id=rid)
    if until_done:
        if follow or wait:
            raise ValueError("--until-done cannot be combined with --follow or --wait")
        return wait_until_done(
            host_cfg,
            rid,
            retry_window=600.0 if retry_window is None else float(retry_window),
            offset=offset,
            tail_bytes=tail_bytes,
            raw_log=raw_log,
            log_grep=log_grep,
            log_exclude=log_exclude,
            config_path=cfg_path,
        )
    if follow:
        if wait or offset is not None or tail_bytes != 8192:
            raise ValueError("--follow cannot be combined with --wait, --offset or --tail-bytes")
        return follow_run(host_cfg, rid, raw_log=raw_log)
    return wait_for_status(
        host_cfg, rid, wait, offset=offset, tail_bytes=tail_bytes, raw_log=raw_log,
        log_grep=log_grep, log_exclude=log_exclude,
        config_path=cfg_path, other_bound_hosts=_other_bound_hosts(resolved, host_cfg["name"]),
    )


def op_cancel(
    run_id: str,
    *,
    host: str | None = None,
    repo: str | Path | None = None,
    grace_sec: float = 1.5,
    config: str | Path | None = None,
) -> dict:
    if isinstance(grace_sec, bool) or not isinstance(grace_sec, (int, float)) or not math.isfinite(grace_sec) or not (0.0 <= grace_sec <= 60.0):
        raise ValueError("--grace-sec must be a finite number between 0 and 60")
    cfg_path = resolve_config_path(config)
    rid = identifier(run_id, "run_id")
    host_cfg, _ = _select_host_for_run_op(cfg_path, host, repo, run_id=rid)
    grace_val = float(grace_sec)
    return transport.ssh_call(
        host_cfg,
        "cancel",
        {"run_id": rid, "grace_sec": grace_val},
        timeout=max(60.0, grace_val + 30.0),
    )


def op_pull(
    run_id: str | None = None,
    destination: str | Path = "",
    *,
    host: str | None = None,
    repo: str | Path | None = None,
    max_file_mib: int | None = None,
    artifacts: list[str] = (),
    paths: list[str] = (),
    shared_paths: list[str] = (),
    paths_only: bool = False,
    force: bool = False,
    config: str | Path | None = None,
) -> dict:
    if not destination:
        raise ValueError("pull requires destination")
    cfg_path = resolve_config_path(config)
    if run_id is None:
        if not shared_paths:
            raise ValueError("pull without run_id requires at least one --shared-path")
        if repo is None:
            raise ValueError("Pulling shared_paths without run_id requires repo")
        resolved = resolve_effective_config(
            cfg_path,
            repo_dir=Path(repo),
            cli_host=host,
            inspect_dirty=False,
            inspect_git_refs=False,
        )
        return transfer.pull_run_files(
            resolved["host"],
            None,
            Path(destination),
            max_file_mib=max_file_mib,
            artifacts=list(artifacts),
            paths=list(paths),
            shared_paths=list(shared_paths),
            workspace=resolved["workspace"],
            paths_only=paths_only,
            force=force,
        )
    rid = identifier(run_id, "run_id")
    host_cfg, _ = _select_host_for_run_op(cfg_path, host, repo, run_id=rid)
    return transfer.pull_run_files(
        host_cfg,
        rid,
        Path(destination),
        max_file_mib=max_file_mib,
        artifacts=list(artifacts),
        paths=list(paths),
        shared_paths=list(shared_paths),
        paths_only=paths_only,
        force=force,
    )


def op_session(
    action: str,
    *,
    name: str = "",
    host: str | None = None,
    repo: str | Path | None = None,
    workspace: str = "",
    remote_dir: str = "",
    scope: str = "worker",
    config: str | Path | None = None,
) -> dict:
    if action not in ("list", "reset"):
        raise ValueError(f"Unsupported session action: {action!r}")
    if scope not in ("worker", "shell"):
        raise ValueError("session scope must be 'worker' or 'shell'")
    cfg_path = resolve_config_path(config)
    if scope == "shell":
        default_host, hosts = load_hosts_config(cfg_path)
        host_cfg, _ = select_host_from_catalog(default_host, hosts, cli_host=host)
        config_id = shell_plane.shell_config_id(cfg_path)
        if action == "list":
            return shell_plane.list_shell_sessions(host_cfg, config_id, cfg_path)
        if not name:
            raise ValueError("session reset requires a session name")
        return shell_plane.reset_shell_session(host_cfg, config_id, name, cfg_path)
    wdir = ""
    if remote_dir:
        wdir = remote_path(remote_dir, "remote_dir")
        host_cfg, _ = _select_host_for_run_op(cfg_path, host, repo)
    elif repo is not None:
        resolved = resolve_effective_config(
            cfg_path,
            repo_dir=Path(repo),
            cli_host=host,
            workspace_override=workspace,
            inspect_dirty=False,
            inspect_git_refs=False,
        )
        host_cfg = resolved["host"]
        wdir = resolved["workspace"]["workdir"]
    else:
        if action == "reset":
            raise ValueError("session reset requires repo or remote_dir")
        host_cfg, _ = _select_host_for_run_op(cfg_path, host, None)
    payload: dict = {"subaction": action, "workdir": wdir}
    if action == "reset":
        payload["name"] = identifier(name, "session")
    return transport.ssh_call(host_cfg, "session", payload, read_only_transport=(action == "list"))


def op_prune(
    *,
    host: str | None = None,
    repo: str | Path | None = None,
    days: float = 14.0,
    apply: bool = False,
    verbose: bool = False,
    config: str | Path | None = None,
) -> dict:
    if not math.isfinite(days) or days < 0:
        raise ValueError("days must be a non-negative finite number")
    cfg_path = resolve_config_path(config)
    host_cfg, _ = _select_host_for_run_op(cfg_path, host, repo)
    return transport.ssh_call(host_cfg, "prune", {"days": days, "apply": apply, "verbose": verbose}, read_only_transport=(not apply))
