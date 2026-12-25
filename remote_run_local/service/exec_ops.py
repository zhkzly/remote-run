"""Workspace sync, dataset push, idempotent submit, and foreground/follow run orchestration."""
from __future__ import annotations

from contextlib import ExitStack
from datetime import datetime, timezone
import math
import os
from pathlib import Path
import time
from uuid import uuid4

from remote_run_local import transfer, transport
from remote_run_local.config import is_safe_project_dir, resolve_effective_config
from remote_run_local.core import (
    clean_label,
    identifier,
    join_remote_path,
    parse_priority,
    posix_env_name,
    remote_path,
)
from remote_run_local.service.run_ops import follow_run_stream
from remote_run_local.service.state import (
    _LocalOutputError,
    append_run_index,
    is_transient_transport_error,
)


def parse_env_items(items: list[str] | tuple[str, ...]) -> dict[str, str]:
    out: dict[str, str] = {}
    for item in items:
        if "=" in item:
            k, v = item.split("=", 1)
            out[posix_env_name(k, "env")] = v
        else:
            k = posix_env_name(item, "env")
            if k not in os.environ:
                raise ValueError(f"Environment variable {k!r} is not set locally (pass {k}=VALUE or export it first)")
            out[k] = os.environ[k]
    return out


def _new_run_id() -> str:
    stamp = datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S")
    return f"r-{stamp}-{uuid4().hex[:6]}"


def _active_sync_busy_payload(host: dict, workdir: str, msg: str) -> dict | None:
    for prefix in (
        "Cannot sync a workspace used by active runs: ",
        "Cannot push to workspace used by active runs: ",
        "Cannot overwrite project shared files while runs are active: ",
    ):
        if prefix in msg:
            tail = msg.split(prefix, 1)[1].split(".", 1)[0]
            blockers = [part.strip() for part in tail.split(",") if part.strip()]
            return {
                "status": "busy",
                "reason": "workspace_active",
                "host": host["name"],
                "workdir": workdir,
                "blocked_by_runs": blockers,
            }
    return None


def op_sync(
    *,
    config_path: Path,
    repo_dir: Path,
    cli_host: str | None = None,
    workspace: str = "",
    max_untracked_mib: int | None = None,
    dry_run: bool = False,
) -> dict:
    if not is_safe_project_dir(repo_dir):
        raise ValueError(
            f"sync requires a Git repository or directory containing .remote-run[.local].toml: {repo_dir}"
        )
    resolved = resolve_effective_config(
        config_path,
        repo_dir=repo_dir,
        cli_host=cli_host,
        workspace_override=workspace,
        max_untracked_mib=max_untracked_mib,
        inspect_dirty=False,
        validate_gpus=False,
    )
    try:
        return transfer.sync_workspace(resolved["repo_ctx"]["repo_root"], resolved, dry_run=dry_run)
    except (ValueError, RuntimeError) as exc:
        busy = _active_sync_busy_payload(resolved["host"], resolved["workspace"]["workdir"], str(exc))
        if busy is not None:
            return busy
        raise


def op_push(
    source: str | Path,
    *,
    config_path: Path,
    repo_dir: Path,
    dest: str = "",
    cli_host: str | None = None,
    target: str = "shared",
    workspace: str = "",
    overwrite: bool = False,
    compress: bool = False,
    dry_run: bool = False,
    emit_progress: bool = False,
) -> dict:
    if target == "shared" and workspace:
        raise ValueError("--workspace cannot be combined with target='shared'")
    if not is_safe_project_dir(repo_dir):
        raise ValueError(
            f"push requires a Git repository or directory containing .remote-run[.local].toml: {repo_dir}"
        )
    resolved = resolve_effective_config(
        config_path,
        repo_dir=repo_dir,
        cli_host=cli_host,
        workspace_override=workspace,
        inspect_dirty=False,
        validate_gpus=False,
    )
    try:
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
    except (ValueError, RuntimeError) as exc:
        busy = _active_sync_busy_payload(resolved["host"], resolved["workspace"]["workdir"], str(exc))
        if busy is not None:
            return busy
        raise


def _submit_with_retry(host: dict, payload: dict, *, lease=None) -> dict:
    delays = (0.5, 1.5)
    last_err: Exception | None = None
    for attempt in range(len(delays) + 1):
        try:
            return transport.ssh_call(host, "submit", payload, timeout=60, lease=lease)
        except Exception as exc:
            if isinstance(exc, _LocalOutputError) or not is_transient_transport_error(exc):
                raise
            last_err = exc
            if transport.has_managed_control_socket(host):
                transport.evict_ssh_control(host)
            if attempt < len(delays):
                time.sleep(delays[attempt])
    out = {
        "status": "unconfirmed",
        "run_id": payload["run_id"],
        "host": host["name"],
        "error": str(last_err or "Submit response unconfirmed after transport retries"),
    }
    if host.get("ephemeral"):
        out["ephemeral_ssh"] = host["ssh"]
    return out


def op_run(
    *,
    config_path: Path,
    repo_dir: Path | None = None,
    cli_host: str | None = None,
    workspace: str = "",
    gpu_spec: dict | None = None,
    queue: bool = False,
    priority: int | None = None,
    detach: bool = False,
    follow: bool = False,
    no_sync: bool = False,
    no_project: bool = False,
    remote_dir: str = "",
    venv: str = "",
    paths: tuple[str, ...] = (),
    env: dict[str, str] | None = None,
    timeout_sec: float | None = None,
    label: str = "",
    run_id: str = "",
    max_untracked_mib: int | None = None,
    argv: list[str] | tuple[str, ...] = (),
    shell_cmd: str = "",
    stream_raw: bool = False,
    explicit_repo: bool = False,
) -> dict:
    """Sync workspace (unless --no-sync/--no-project), submit remote job, and attach or detach."""
    if detach and follow:
        raise ValueError("Cannot combine --detach (-d) and --follow (-f)")
    if no_project and workspace:
        raise ValueError("--workspace cannot be combined with --no-project")
    if no_project and not no_sync:
        no_sync = True
    if not shell_cmd and not argv:
        raise ValueError("Provide a remote command after `--` (e.g. `remote-run run -- python train.py`)")
    if shell_cmd and argv:
        raise ValueError("Specify either command argv after `--` or a shell string, not both")
    if timeout_sec is not None and (isinstance(timeout_sec, bool) or not math.isfinite(timeout_sec) or timeout_sec <= 0):
        raise ValueError("--timeout must be a finite positive number of seconds")
    eff_priority = 0
    if priority is not None:
        eff_priority = parse_priority(priority, "--priority")
        if not queue:
            raise ValueError("--priority requires --queue")

    use_repo = None
    if not no_project and repo_dir is not None and is_safe_project_dir(repo_dir):
        use_repo = repo_dir
    elif explicit_repo and not no_project:
        raise ValueError(
            f"-C/--repo directory is not a valid project repository: {repo_dir} (pass --no-project for ad-hoc runs)"
        )
    elif not no_project and not remote_dir and repo_dir is not None:
        # Outside a git repo with no .remote-run*.toml -> treat cleanly as no-project adhoc unless forced.
        no_project = True
        no_sync = True

    resolved = resolve_effective_config(
        config_path,
        repo_dir=use_repo,
        cli_host=cli_host,
        workspace_override=workspace,
        cli_gpu_spec=gpu_spec,
        cli_venv=venv,
        cli_paths=paths,
        cli_env=env,
        max_untracked_mib=max_untracked_mib,
        inspect_dirty=not no_sync,
        inspect_git_refs=(use_repo is not None),
        allow_ephemeral=True,
    )
    host = resolved["host"]
    ws = resolved["workspace"]

    if ws is None:
        workdir = remote_path(remote_dir, "--remote-dir") if remote_dir else join_remote_path(host["root"], "adhoc")
        ws_fields = {
            "workdir": workdir,
            "shared_dir": "",
            "project_id": "",
            "project_label": "",
            "workspace_id": "",
            "repo_fingerprint": "",
            "root_commit": "",
            "git_commit": "",
            "git_branch": "",
            "git_dirty": False,
        }
        adhoc_existing = bool(remote_dir)
        require_workdir = False
    else:
        if remote_dir:
            raise ValueError("--remote-dir requires --no-project")
        ws_fields = {
            "workdir": ws["workdir"],
            "shared_dir": ws.get("shared_dir", ""),
            "project_id": ws["project_id"],
            "project_label": ws.get("project_label", ""),
            "workspace_id": ws["workspace_id"],
            "repo_fingerprint": ws.get("repo_fingerprint", ""),
            "root_commit": ws.get("root_commit", ""),
            "git_commit": ws.get("git_commit", ""),
            "git_branch": ws.get("git_branch", ""),
            "git_dirty": bool(ws.get("git_dirty", False)),
        }
        adhoc_existing = False
        require_workdir = True

    rid = identifier(run_id, "run_id") if run_id else _new_run_id()
    req = {
        "host": host["name"],
        **ws_fields,
        "gpu_spec": resolved["gpu_spec"],
        "venv": resolved["venv"],
        "path_layers": resolved["path_layers"],
        "config_env": resolved["config_env"],
        "invocation_env": resolved["invocation_env"],
        "if_busy": "queue" if queue else "fail",
        "priority": eff_priority,
        "require_workdir": require_workdir,
        "adhoc_existing_dir": adhoc_existing,
    }
    if label:
        req["label"] = clean_label(label, "label")
    if timeout_sec is not None:
        req["timeout_sec"] = float(timeout_sec)
    if shell_cmd:
        req["shell"] = shell_cmd
    else:
        req["argv"] = list(argv)

    shared_dirs = list(resolved["sync_policy"]["shared"]) if use_repo is not None else []
    submit_payload = {
        "run_id": rid,
        "request": req,
        "shared_dirs": shared_dirs,
    }

    sync_res: dict | None = None
    with ExitStack() as stack:
        lease = None
        if use_repo is not None:
            lease = stack.enter_context(transport.workspace_lease(host, ws_fields["workdir"]))
            if not no_sync:
                try:
                    sync_res = transfer.sync_workspace(
                        resolved["repo_ctx"]["repo_root"],
                        resolved,
                        run_id=rid,
                        lease=lease,
                    )
                except (ValueError, RuntimeError) as exc:
                    busy = _active_sync_busy_payload(host, ws_fields["workdir"], str(exc))
                    if busy is not None:
                        return busy
                    raise
        if sync_res is not None and sync_res.get("skipped_for_existing_run"):
            submit_payload["request"]["reuse_only"] = True
        sub = _submit_with_retry(host, submit_payload, lease=lease)

    if sub.get("status") in ("busy", "unconfirmed"):
        return sub

    sub.setdefault("project_id", ws_fields["project_id"])
    append_run_index({
        "run_id": rid,
        "host": host["name"],
        "ephemeral_ssh": host["ssh"] if host.get("ephemeral") else "",
        "project_id": ws_fields["project_id"],
        "workspace_id": ws_fields["workspace_id"],
        "label": req.get("label", ""),
        "workdir": ws_fields["workdir"],
        "submitted_at": sub.get("submitted_at", ""),
    })

    if sync_res is not None:
        if sync_res.get("skipped_for_existing_run"):
            sub["sync"] = {"skipped_for_existing_run": True}
        else:
            sub["sync"] = {
                "updated_count": sync_res.get("updated_count", 0),
                "manifest_sha256": sync_res.get("manifest_sha256", ""),
            }

    if detach:
        return sub

    # Foreground follow / wait until terminal.
    try:
        final_state = follow_run_stream(
            host,
            rid,
            offset=0,
            stream_raw=stream_raw,
        )
        if sync_res is not None:
            final_state["sync"] = sub["sync"]
        return final_state
    except KeyboardInterrupt:
        return {
            **sub,
            "status": "detached",
            "detached_by_interrupt": True,
        }
