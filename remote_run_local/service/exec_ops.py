"""Managed execution operations: sync, push, status waiting/following, and exec submission."""
from __future__ import annotations

import base64
import codecs
from contextlib import nullcontext
from datetime import datetime, timezone
import math
from pathlib import Path
import subprocess
import sys
import time
from uuid import uuid4

from remote_run_local import transfer, transport
from remote_run_local.config import resolve_effective_config
from remote_run_local.core import (
    MAX_LOG_TAIL_BYTES,
    TERMINAL,
    clean_label,
    identifier,
    join_remote_path,
    remote_path,
)
from remote_run_local.service.state import (
    _is_transient_transport_error,
    _other_bound_hosts,
    _record_run_host,
    continuation,
    resolve_config_path,
)


def op_sync(
    repo: str | Path,
    *,
    host: str | None = None,
    workspace: str = "",
    dry_run: bool = False,
    max_untracked_mib: int | None = None,
    config: str | Path | None = None,
) -> dict:
    cfg_path = resolve_config_path(config)
    resolved = resolve_effective_config(
        cfg_path,
        repo_dir=Path(repo),
        cli_host=host,
        workspace_override=workspace,
        max_untracked_mib=max_untracked_mib,
        inspect_dirty=False,
    )
    return transfer.sync_workspace(resolved["repo_ctx"]["repo_root"], resolved, dry_run=dry_run)


def op_push(
    source: str | Path,
    *,
    dest: str = "",
    repo: str | Path | None = None,
    host: str | None = None,
    target: str = "shared",
    workspace: str = "",
    overwrite: bool = False,
    compress: bool = False,
    dry_run: bool = False,
    config: str | Path | None = None,
    emit_progress: bool = False,
) -> dict:
    if repo is None:
        raise ValueError("Controlled push requires repo (or default cwd repo)")
    if target == "shared" and workspace:
        raise ValueError("--workspace cannot be combined with --target shared")
    cfg_path = resolve_config_path(config)
    resolved = resolve_effective_config(
        cfg_path,
        repo_dir=Path(repo),
        cli_host=host,
        workspace_override=workspace,
        inspect_dirty=False,
    )
    return transfer.push_data(
        resolved["repo_ctx"]["repo_root"],
        resolved,
        Path(source),
        dest=dest,
        target=target,
        overwrite=overwrite,
        compress=compress,
        dry_run=dry_run,
        emit_progress=emit_progress,
    )


def wait_for_status(
    host: dict,
    run_id: str,
    wait_sec: float,
    *,
    include_log: bool | str = True,
    offset: int | None = None,
    tail_bytes: int = 8192,
    raw_log: bool = False,
    log_grep: str = "",
    log_exclude: str = "",
    config_path: Path | None = None,
    other_bound_hosts: list[str] | tuple[str, ...] = (),
    return_on_lock_wait_sec: float | None = None,
) -> dict:
    if not math.isfinite(wait_sec) or wait_sec < 0:
        raise ValueError("--wait must be a finite non-negative number of seconds")
    if isinstance(tail_bytes, bool) or not isinstance(tail_bytes, int) or tail_bytes <= 0 or tail_bytes > MAX_LOG_TAIL_BYTES:
        raise ValueError(f"--tail-bytes must be an integer between 1 and {MAX_LOG_TAIL_BYTES}")
    status_payload: dict = {
        "run_id": run_id,
        "include_log": include_log,
        "offset": offset,
        "tail_bytes": tail_bytes,
        "raw_log": raw_log,
        "wait_sec": wait_sec,
    }
    if log_grep:
        status_payload["log_grep"] = log_grep
    if log_exclude:
        status_payload["log_exclude"] = log_exclude
    if return_on_lock_wait_sec is not None:
        status_payload["return_on_lock_wait_sec"] = return_on_lock_wait_sec
    res = transport.ssh_call(
        host,
        "status",
        status_payload,
        timeout=max(60, int(wait_sec) + 30),
        read_only_transport=True,
    )
    res["detached"] = res["status"] not in TERMINAL
    if res["detached"]:
        res["next_action"] = continuation(
            host, run_id, config_path, state=res, other_bound_hosts=other_bound_hosts,
        )
    return res


def wait_until_done(
    host: dict,
    run_id: str,
    *,
    poll_sec: float = 60.0,
    max_retries: int = 20,
    retry_window: float = 600.0,
    offset: int | None = None,
    tail_bytes: int = 8192,
    raw_log: bool = False,
    log_grep: str = "",
    log_exclude: str = "",
    config_path: Path | None = None,
) -> dict:
    """Wait across bounded chunks with transient SSH retry/backoff until the remote job reaches a terminal state."""
    if isinstance(retry_window, bool) or not isinstance(retry_window, (int, float)) or not math.isfinite(retry_window) or retry_window < 0:
        raise ValueError("--retry-window must be a finite non-negative number of seconds")
    consecutive_errors = 0
    outage_started: float | None = None
    while True:
        try:
            res = wait_for_status(
                host, run_id, poll_sec,
                include_log="terminal",
                offset=offset, tail_bytes=tail_bytes, raw_log=raw_log,
                log_grep=log_grep, log_exclude=log_exclude, config_path=config_path,
            )
            consecutive_errors = 0
            outage_started = None
        except Exception as exc:
            if not _is_transient_transport_error(exc):
                raise
            consecutive_errors += 1
            now_m = time.monotonic()
            if outage_started is None:
                outage_started = now_m
            elapsed_outage = now_m - outage_started
            if retry_window == 0 or consecutive_errors > max_retries or elapsed_outage >= retry_window:
                raise
            transport.evict_ssh_control(host)
            delay = min(60.0, 2.0 * (2 ** min(consecutive_errors - 1, 5)))
            delay = min(delay, max(0.5, float(retry_window) - elapsed_outage))
            time.sleep(delay)
            continue
        if res.get("status") in TERMINAL:
            return res


def output_log_bytes(data: bytes, decoder, *, raw_log: bool, final: bool) -> None:
    if raw_log and hasattr(sys.stdout, "buffer"):
        if data:
            sys.stdout.buffer.write(data)
            sys.stdout.buffer.flush()
    else:
        text = decoder.decode(data, final=final)
        if text:
            sys.stdout.write(text)
            sys.stdout.flush()


class _LocalOutputError(RuntimeError):
    """Wrap local stdout write errors so streaming retry logic never treats them as SSH drops."""

    def __init__(self, cause: BaseException) -> None:
        super().__init__(str(cause))
        self.cause = cause


def follow_run(
    host: dict,
    run_id: str,
    *,
    raw_log: bool = False,
    retry_window: float = 600.0,
    max_retries: int = 20,
) -> dict:
    """Single-connection streaming log follower with automatic transient-drop reconnect."""
    if isinstance(retry_window, bool) or not isinstance(retry_window, (int, float)) or not math.isfinite(retry_window) or retry_window < 0:
        raise ValueError("--retry-window must be a finite non-negative number of seconds")
    offset = 0
    decoder = codecs.getincrementaldecoder("utf-8")(errors="replace")
    consecutive_errors = 0
    consecutive_empty_eof = 0
    saw_event_in_conn = False
    outage_started: float | None = None
    final_box: dict = {"done": None}

    def on_event(ev: dict) -> None:
        nonlocal offset, consecutive_errors, consecutive_empty_eof, saw_event_in_conn, outage_started
        consecutive_errors = 0
        consecutive_empty_eof = 0
        saw_event_in_conn = True
        outage_started = None
        kind = ev.get("event")
        if kind == "chunk":
            data = base64.b64decode(ev.get("data", ""))
            try:
                output_log_bytes(data, decoder, raw_log=raw_log, final=False)
            except OSError as exc:
                raise _LocalOutputError(exc) from exc
            nxt = ev.get("next_offset")
            if isinstance(nxt, int) and nxt >= offset:
                offset = nxt
        elif kind == "done":
            try:
                output_log_bytes(b"", decoder, raw_log=raw_log, final=True)
            except OSError as exc:
                raise _LocalOutputError(exc) from exc
            st = dict(ev.get("state") or {})
            st.pop("log", None)
            st["log_bytes"] = ev.get("log_bytes", offset)
            st["detached"] = False
            if st.get("status") in ("failed", "interrupted", "cancelled", "timed_out", "busy"):
                st["_exec_failed"] = True
            final_box["done"] = st

    while final_box["done"] is None:
        saw_event_in_conn = False
        try:
            transport.ssh_call_stream(
                host,
                "stream_log",
                {"run_id": run_id, "offset": offset, "max_chunk_bytes": 65536},
                on_event=on_event,
                read_only_transport=True,
                idle_timeout=45.0,
            )
        except _LocalOutputError as exc:
            raise exc.cause from None
        except Exception as exc:
            if not _is_transient_transport_error(exc):
                raise
            consecutive_errors += 1
            now_m = time.monotonic()
            if outage_started is None:
                outage_started = now_m
            elapsed_outage = now_m - outage_started
            if retry_window == 0 or consecutive_errors > max_retries or elapsed_outage >= retry_window:
                raise
            transport.evict_ssh_control(host)
            delay = min(30.0, 1.5 * (2 ** min(consecutive_errors - 1, 5)))
            delay = min(delay, max(0.5, float(retry_window) - elapsed_outage))
            time.sleep(delay)
            continue
        if final_box["done"] is None:
            if saw_event_in_conn:
                # Normal bounded stream rollover (e.g. 1h timeout event); reconnect from latest offset.
                time.sleep(0.1)
                continue
            consecutive_empty_eof += 1
            if retry_window == 0 or consecutive_empty_eof > 3:
                raise RuntimeError(
                    f"Log stream for {run_id} on {host['name']!r} ended cleanly without emitting events"
                )
            time.sleep(min(2.0, 0.5 * consecutive_empty_eof))
            continue
    return final_box["done"]


def _validate_run_request(
    argv: list[str] | None,
    shell: str,
    *,
    no_sync: bool,
    no_project: bool,
    workspace: str,
    remote_dir: str,
    repo: str | Path | None,
    wait: float,
    follow: bool,
    tail_bytes: int,
    if_busy: str | None,
    timeout_sec: float | None,
    label: str = "",
) -> tuple[bool, str, str]:
    # Strict mutual exclusion and element validation BEFORE any SSH/sync work.
    if argv is not None and not isinstance(argv, list):
        raise ValueError("argv must be a list of strings")
    if not isinstance(shell, str):
        raise ValueError("shell must be a string")
    has_shell = bool(shell)
    has_argv = bool(argv)
    if has_shell and has_argv:
        raise ValueError("Provide either argv (after '--') OR -c/--cmd/--stdin, never both")
    if not has_shell and not has_argv:
        raise ValueError("Provide a command after '--', via -c/--cmd, via --stdin, or pass --sync-only")
    if has_argv:
        if not all(isinstance(a, str) and "\0" not in a for a in argv or ()):
            raise ValueError("argv must be a list of strings without NUL bytes")
        if not argv[0] or any(ord(c) < 32 for c in argv[0]):
            raise ValueError(f"Invalid executable in argv[0]: {argv[0]!r}")
    if has_shell and "\0" in shell:
        raise ValueError("shell command cannot contain NUL bytes")
    if not math.isfinite(wait) or wait < 0:
        raise ValueError("wait must be a finite non-negative number of seconds")
    if isinstance(tail_bytes, bool) or not isinstance(tail_bytes, int) or tail_bytes <= 0 or tail_bytes > MAX_LOG_TAIL_BYTES:
        raise ValueError(f"tail_bytes must be an integer between 1 and {MAX_LOG_TAIL_BYTES}")
    if no_project and not no_sync:
        raise ValueError("--no-project requires --no-sync")
    if no_project and workspace:
        raise ValueError("--workspace cannot be used with --no-project")
    if remote_dir and not no_project:
        raise ValueError("--remote-dir is only for ad-hoc execution with --no-project --no-sync")
    if not no_project and repo is None:
        raise ValueError("Project execution requires repo (or pass --no-project --no-sync for ad-hoc execution)")
    effective_if_busy = "queue" if if_busy is None else if_busy
    if effective_if_busy not in ("queue", "fail"):
        raise ValueError(f"Invalid if_busy {if_busy!r}; expected 'queue' or 'fail'")
    if timeout_sec is not None:
        if isinstance(timeout_sec, bool) or not isinstance(timeout_sec, (int, float)) or not math.isfinite(timeout_sec) or timeout_sec <= 0:
            raise ValueError("timeout_sec must be a finite positive number of seconds")
    clean_lbl = clean_label(label, "label") if label else ""
    return has_shell, effective_if_busy, clean_lbl


def _prepare_exec_workspace(
    resolved: dict,
    host_cfg: dict,
    *,
    no_project: bool,
    remote_dir: str,
) -> tuple[dict, bool]:
    if not no_project:
        return resolved["workspace"], False
    adhoc_existing = bool(remote_dir)
    workdir_raw = remote_path(remote_dir, "remote_dir") if remote_dir else join_remote_path(host_cfg["root"], "adhoc")
    ws_info = {
        "project_id": "",
        "project_label": "",
        "workspace_id": "",
        "managed": not adhoc_existing,
        "workdir": workdir_raw,
        "shared_dir": "",
        "rel_subdir": "",
        "in_git": False,
        "root_commit": "",
        "git_commit": "",
        "git_branch": "",
        "git_dirty": False,
    }
    return ws_info, adhoc_existing


def _busy_preflight(
    host_cfg: dict,
    resolved: dict,
    *,
    effective_if_busy: str,
    chosen_run_id: str,
    no_sync: bool,
    no_project: bool,
    ws_info: dict,
) -> dict | None:
    if effective_if_busy != "fail" or not (resolved["gpus"] or (not no_sync and not no_project)):
        return None
    chk = transport.ssh_call(
        host_cfg,
        "check_gpu_locks",
        {
            "gpus": resolved["gpus"],
            "workdir": ws_info["workdir"] if not no_sync else "",
            "check_active_workdir": (not no_sync and not no_project),
            "run_id": chosen_run_id,
        },
        read_only_transport=True,
    )
    if not chk.get("busy"):
        return None
    out_busy: dict = {
        "host": host_cfg["name"],
        "run_id": chosen_run_id,
        "status": "busy",
        "submitted": False,
        "detached": False,
        "gpus": resolved["gpus"],
        "reason": chk.get("reason", "gpu_busy"),
        "_exec_failed": True,
    }
    for k in ("busy_gpus", "blocked_by_runs", "blocked_by_details", "active_workdir_runs", "locked_externally"):
        if chk.get(k):
            out_busy[k] = chk[k]
    return out_busy


def _build_exec_request(
    *,
    host_cfg: dict,
    resolved: dict,
    ws_info: dict,
    label: str,
    has_shell: bool,
    argv: list[str] | None,
    shell: str,
    effective_if_busy: str,
    timeout_sec: float | None,
    no_sync: bool,
    no_project: bool,
    skipped_for_existing_run: bool,
    adhoc_existing: bool,
    workdir: str,
    shared_dir: str,
    sync_manifest_sha: str,
) -> dict:
    request: dict = {
        "host": host_cfg["name"],
        "gpus": resolved["gpus"],
        "path_layers": resolved["path_layers"],
        "config_env": resolved["config_env"],
        "invocation_env": resolved["invocation_env"],
        "workdir": workdir,
        "shared_dir": shared_dir,
        "rel_subdir": ws_info["rel_subdir"],
        "require_workdir": bool(no_sync and not no_project),
        "reuse_only": skipped_for_existing_run,
        "adhoc_existing_dir": adhoc_existing,
        "project_id": ws_info["project_id"],
        "project_label": ws_info.get("project_label", ""),
        "workspace_id": ws_info["workspace_id"],
        "root_commit": ws_info.get("root_commit", ""),
        "git_commit": ws_info.get("git_commit", ""),
        "git_branch": ws_info.get("git_branch", ""),
        "git_dirty": bool(ws_info.get("git_dirty", False)),
        "argv": [] if has_shell else list(argv or []),
        "shell": shell if has_shell else "",
        "pull_policy": resolved["pull_policy"],
    }
    if label:
        request["label"] = label
    if sync_manifest_sha:
        request["sync_manifest_sha256"] = sync_manifest_sha
    if effective_if_busy == "fail":
        request["if_busy"] = "fail"
    if timeout_sec is not None:
        request["timeout_sec"] = float(timeout_sec)
    return request


def _submit_exec_run(
    host_cfg: dict,
    resolved: dict,
    cfg_path: Path,
    ws_info: dict,
    *,
    chosen_run_id: str,
    adhoc_existing: bool,
    label: str,
    has_shell: bool,
    argv: list[str] | None,
    shell: str,
    effective_if_busy: str,
    timeout_sec: float | None,
    no_sync: bool,
    no_project: bool,
    emit_banner: bool,
    resume: str,
    submit_state_box: dict,
) -> tuple[dict, list[str]]:
    lease_ctx = (
        nullcontext(None)
        if (no_project and not adhoc_existing)
        else transport.workspace_lease(host_cfg, ws_info["workdir"])
    )
    active_warning: list[str] = []
    with lease_ctx as lease:
        rpc = {"lease": lease}
        workdir = ws_info["workdir"]
        shared_dir = ws_info["shared_dir"]
        skipped_for_existing_run = False
        sync_manifest_sha = ""
        if not no_sync:
            synced = transfer.sync_workspace(resolved["repo_ctx"]["repo_root"], resolved, run_id=chosen_run_id, lease=lease)
            workdir = synced.get("workdir", workdir)
            skipped_for_existing_run = bool(synced.get("skipped_for_existing_run"))
            sync_manifest_sha = str(synced.get("sync_manifest_sha256") or "")
        request = _build_exec_request(
            host_cfg=host_cfg,
            resolved=resolved,
            ws_info=ws_info,
            label=label,
            has_shell=has_shell,
            argv=argv,
            shell=shell,
            effective_if_busy=effective_if_busy,
            timeout_sec=timeout_sec,
            no_sync=no_sync,
            no_project=no_project,
            skipped_for_existing_run=skipped_for_existing_run,
            adhoc_existing=adhoc_existing,
            workdir=workdir,
            shared_dir=shared_dir,
            sync_manifest_sha=sync_manifest_sha,
        )
        submit_state_box["state"] = "submitting"
        submit_payload: dict = {"run_id": chosen_run_id, "request": request}
        if no_sync and not no_project and resolved["sync_policy"]["shared"]:
            submit_payload["shared_dirs"] = list(resolved["sync_policy"]["shared"])
        try:
            receipt = transport.ssh_call(host_cfg, "submit", submit_payload, **rpc)
        except Exception as exc:
            msg = str(exc)
            if "exited 1: remote-run:" in msg:
                raise
            raise RuntimeError(
                f"Submit of {chosen_run_id} on {host_cfg['name']!r} left unconfirmed after transport/timeout error: {exc}. "
                f"Check status before retrying: {resume}"
            ) from exc
        _record_run_host(
            chosen_run_id,
            host_cfg["name"],
            cfg_path,
            ws_info["project_id"],
            label=label,
            ephemeral_ssh=host_cfg["ssh"] if host_cfg.get("ephemeral") else "",
        )
        active_warning = list(receipt.pop("active_runs_warning", []) or [])
        submit_state_box["state"] = "submitted"
        if emit_banner:
            lbl_s = f" [{label}]" if label else ""
            print(f"remote-run: run {chosen_run_id}{lbl_s} on {host_cfg['name']}. {resume}", file=sys.stderr, flush=True)
    return receipt, active_warning


def _wait_for_exec(
    host_cfg: dict,
    chosen_run_id: str,
    *,
    follow: bool,
    wait: float,
    tail_bytes: int,
    raw_log: bool,
    cfg_path: Path,
    other_hosts: list[str],
    receipt: dict,
) -> dict:
    if follow:
        return follow_run(host_cfg, chosen_run_id, raw_log=raw_log)
    if wait > 0:
        try:
            return wait_for_status(
                host_cfg, chosen_run_id, wait, tail_bytes=tail_bytes, raw_log=raw_log,
                config_path=cfg_path, other_bound_hosts=other_hosts,
                return_on_lock_wait_sec=3.0 if wait > 3.0 else None,
            )
        except (subprocess.TimeoutExpired, RuntimeError, OSError) as exc:
            return {
                "host": host_cfg["name"],
                **receipt,
                "detached": True,
                "wait_error": str(exc),
                "next_action": continuation(
                    host_cfg, chosen_run_id, cfg_path, state=receipt, other_bound_hosts=other_hosts,
                ),
            }
    return receipt


def _handle_exec_interrupt(
    *,
    emit_banner: bool,
    submit_state: str,
    chosen_run_id: str,
    host_cfg: dict,
    resume: str,
) -> None:
    if emit_banner:
        if submit_state == "submitted":
            print(f"\nremote-run: stopped local wait for {chosen_run_id}. {resume}", file=sys.stderr)
        elif submit_state == "submitting":
            print(
                f"\nremote-run: interrupted while submitting {chosen_run_id} on {host_cfg['name']}; "
                f"remote launch status is unconfirmed. {resume}",
                file=sys.stderr,
            )
        else:
            print("\nremote-run: interrupted before job submission completed.", file=sys.stderr)
    raise SystemExit(130)


def _finalize_exec_result(
    out: dict,
    *,
    receipt: dict,
    active_warning: list[str],
    resolved: dict,
    host_cfg: dict,
    cfg_path: Path,
    chosen_run_id: str,
    other_hosts: list[str],
) -> dict:
    out["reused"] = receipt.get("reused", False)
    out["detached"] = out["status"] not in TERMINAL
    if out["detached"]:
        out["next_action"] = continuation(
            host_cfg, chosen_run_id, cfg_path, state=out, other_bound_hosts=other_hosts,
        )
    if active_warning:
        out["active_runs_warning"] = active_warning
    if resolved["bindings"]["skipped"]:
        out["skipped_bindings"] = resolved["bindings"]["skipped"]
    if out["status"] in ("failed", "interrupted", "cancelled", "timed_out", "busy"):
        out["_exec_failed"] = True
    return out


def _resolve_exec_context(
    *,
    config: str | Path | None,
    host: str | None,
    repo: str | Path | None,
    no_project: bool,
    workspace: str,
    gpus: list[int] | None,
    no_gpu: bool,
    paths: list[str],
    env_vars: dict[str, str] | None,
    max_untracked_mib: int | None,
) -> tuple[Path, dict, dict]:
    cfg_path = resolve_config_path(config)
    resolved = resolve_effective_config(
        cfg_path,
        repo_dir=None if no_project else Path(repo),  # type: ignore[arg-type]
        cli_host=host,
        workspace_override="" if no_project else workspace,
        cli_gpus=gpus,
        cli_no_gpu=no_gpu,
        cli_paths=list(paths),
        cli_env=env_vars or {},
        max_untracked_mib=max_untracked_mib,
        inspect_dirty=not no_project,
    )
    return cfg_path, resolved, resolved["host"]


def op_run(
    *,
    repo: str | Path | None = None,
    host: str | None = None,
    workspace: str = "",
    remote_dir: str = "",
    argv: list[str] | None = None,
    shell: str = "",
    sync_only: bool = False,
    dry_run: bool = False,
    no_sync: bool = False,
    no_project: bool = False,
    label: str = "",
    wait: float = 15.0,
    follow: bool = False,
    gpus: list[int] | None = None,
    no_gpu: bool = False,
    paths: list[str] = (),
    env_vars: dict[str, str] | None = None,
    run_id: str = "",
    tail_bytes: int = 8192,
    raw_log: bool = False,
    max_untracked_mib: int | None = None,
    if_busy: str = "queue",
    timeout_sec: float | None = None,
    config: str | Path | None = None,
    emit_banner: bool = False,
) -> dict:
    if sync_only:
        if argv or shell:
            raise ValueError("--sync-only cannot be combined with a command")
        if no_sync or no_project or remote_dir:
            raise ValueError("--sync-only requires a project workspace and cannot combine with --no-sync/--no-project/--remote-dir")
        if repo is None:
            raise ValueError("--sync-only requires a project directory")
        return op_sync(
            repo, host=host, workspace=workspace, dry_run=dry_run,
            max_untracked_mib=max_untracked_mib, config=config,
        )
    if dry_run:
        raise ValueError("--dry-run on `run` requires --sync-only")

    has_shell, effective_if_busy, clean_lbl = _validate_run_request(
        argv,
        shell,
        no_sync=no_sync,
        no_project=no_project,
        workspace=workspace,
        remote_dir=remote_dir,
        repo=repo,
        wait=wait,
        follow=follow,
        tail_bytes=tail_bytes,
        if_busy=if_busy,
        timeout_sec=timeout_sec,
        label=label,
    )
    cfg_path, resolved, host_cfg = _resolve_exec_context(
        config=config, host=host, repo=repo, no_project=no_project, workspace=workspace,
        gpus=gpus, no_gpu=no_gpu, paths=list(paths), env_vars=env_vars,
        max_untracked_mib=max_untracked_mib,
    )
    ws_info, adhoc_existing = _prepare_exec_workspace(
        resolved, host_cfg, no_project=no_project, remote_dir=remote_dir,
    )
    if run_id == "last":
        raise ValueError("--run-id cannot be 'last' (reserved shorthand)")
    chosen_run_id = identifier(run_id, "run_id") if run_id else (
        datetime.now(timezone.utc).strftime("rr-%Y%m%dT%H%M%S-") + uuid4().hex[:8]
    )
    busy = _busy_preflight(
        host_cfg,
        resolved,
        effective_if_busy=effective_if_busy,
        chosen_run_id=chosen_run_id,
        no_sync=no_sync,
        no_project=no_project,
        ws_info=ws_info,
    )
    if busy is not None:
        return busy
    other_hosts = _other_bound_hosts(resolved, host_cfg["name"])
    resume = continuation(host_cfg, chosen_run_id, cfg_path)
    submit_state_box = {"state": "before_submit"}
    try:
        receipt, active_warning = _submit_exec_run(
            host_cfg,
            resolved,
            cfg_path,
            ws_info,
            chosen_run_id=chosen_run_id,
            adhoc_existing=adhoc_existing,
            label=clean_lbl,
            has_shell=has_shell,
            argv=argv,
            shell=shell,
            effective_if_busy=effective_if_busy,
            timeout_sec=timeout_sec,
            no_sync=no_sync,
            no_project=no_project,
            emit_banner=emit_banner,
            resume=resume,
            submit_state_box=submit_state_box,
        )
        out = _wait_for_exec(
            host_cfg,
            chosen_run_id,
            follow=follow,
            wait=wait,
            tail_bytes=tail_bytes,
            raw_log=raw_log,
            cfg_path=cfg_path,
            other_hosts=other_hosts,
            receipt=receipt,
        )
    except KeyboardInterrupt:
        _handle_exec_interrupt(
            emit_banner=emit_banner,
            submit_state=submit_state_box["state"],
            chosen_run_id=chosen_run_id,
            host_cfg=host_cfg,
            resume=resume,
        )
    return _finalize_exec_result(
        out,
        receipt=receipt,
        active_warning=active_warning,
        resolved=resolved,
        host_cfg=host_cfg,
        cfg_path=cfg_path,
        chosen_run_id=chosen_run_id,
        other_hosts=other_hosts,
    )
