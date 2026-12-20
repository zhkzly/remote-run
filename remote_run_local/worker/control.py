"""Worker RPC dispatcher and detached _worker CLI entrypoint (Py3.8+ stdlib only)."""
from __future__ import annotations

from contextlib import suppress
import fcntl
import hashlib
import os
from pathlib import Path
import signal
import sys

from remote_run_local.core import (
    expand_remote_path,
    identifier,
    open_lock,
    private_directory,
    PROTOCOL_VERSION,
    remote_rsync_info,
    reply_line,
)
from remote_run_local.worker.probe import build_trusted_host_path, handle_host_status
from remote_run_local.worker.pull_prune import _remove_pull_stage, prune_runs, pull_stage_worker
from remote_run_local.worker.runs import (
    list_runs,
    remote_cancel,
    remote_submit,
    stream_run_log,
    wait_job_terminal,
)
from remote_run_local.worker.runtime import run_job_worker
from remote_run_local.worker.workspace import (
    ensure_root_owned,
    prepare_remote_workspace,
    push_prepare,
    reconcile_synced_manifest,
    validate_remote_shared_dir,
    validate_remote_workdir,
)


def _hold_workspace_lease(root: Path, payload: dict) -> None:
    """Hold exclusive flock on workspace or project shared dir until EOF or SIGTERM."""
    ensure_root_owned(root, dry_run=False)
    target_kind = payload.get("lease_target", "workspace")
    wdir_raw = expand_remote_path(payload["workdir"], "workdir")
    wdir = Path(wdir_raw)
    if target_kind == "shared":
        project_id = identifier(payload.get("project_id", ""), "project_id")
        validate_remote_shared_dir(root, wdir, project_id)
    else:
        validate_remote_workdir(root, wdir)

    lock_root = root / "workspace-locks"
    private_directory(lock_root)
    digest = hashlib.sha256(f"{target_kind}:{wdir_raw}".encode("utf-8")).hexdigest()[:24]
    lock_path = lock_root / f"{digest}.lock"

    def _exit_signal(_signum, _frame) -> None:
        raise SystemExit(0)

    with suppress(ValueError, OSError):
        signal.signal(signal.SIGTERM, _exit_signal)
        signal.signal(signal.SIGHUP, _exit_signal)

    with open_lock(lock_path) as fh:
        fcntl.flock(fh, fcntl.LOCK_EX)
        sys.stdout.write(reply_line({"locked": True}) + "\n")
        sys.stdout.flush()
        with suppress(OSError, ValueError):
            sys.stdin.buffer.read(1)


def control(payload: dict) -> dict | None:
    if payload.get("protocol_version") != PROTOCOL_VERSION:
        raise ValueError(
            f"Unsupported protocol version: {payload.get('protocol_version')!r} (expected {PROTOCOL_VERSION})"
        )
    host_cfg = payload["host"]
    action = payload["action"]
    ssh_base_env = dict(os.environ)
    ssh_base_path = ssh_base_env.get("PATH", "")
    trusted_path = build_trusted_host_path(ssh_base_path, list(host_cfg.get("path") or ()))
    root = Path(expand_remote_path(host_cfg["root"], "root"))

    if action == "host_status":
        return handle_host_status(root, payload, host_cfg, trusted_path, ssh_base_path)

    if action == "workspace_lease":
        _hold_workspace_lease(root, payload)
        return None

    if action == "prepare_workspace":
        prep = prepare_remote_workspace(
            root,
            payload["workspace"],
            list(payload.get("shared_dirs") or ()),
            trusted_path=trusted_path,
            check_run_id=str(payload.get("run_id") or ""),
            dry_run=bool(payload.get("dry_run", False)),
            for_sync=bool(payload.get("for_sync", True)),
            create_if_missing=bool(payload.get("create_if_missing", True)),
            manifest_parents=list(payload.get("manifest_parents") or ()),
        )
        if not prep.get("run_exists"):
            prep["rsync"] = remote_rsync_info(trusted_path)
        return prep

    if action == "reconcile_synced":
        return reconcile_synced_manifest(
            root,
            payload["workdir"],
            payload.get("uploaded_files") or {},
            list(payload.get("prune_candidates") or ()),
            list(payload.get("protected_prefixes") or ()),
            uploaded_symlinks=payload.get("uploaded_symlinks"),
            dry_run=bool(payload.get("dry_run", False)),
            sync_manifest_sha256=str(payload.get("sync_manifest_sha256") or ""),
        )

    if action == "push_prepare":
        return push_prepare(root, payload, trusted_path)

    if action == "submit":
        ensure_root_owned(root, dry_run=False)
        job = root / "runs" / identifier(payload["run_id"], "run_id")
        return remote_submit(
            root,
            job,
            host_cfg,
            payload["request"],
            str(payload.get("script") or ""),
            trusted_path,
            ssh_base_env,
            shared_dirs=list(payload.get("shared_dirs") or ()),
        )

    if action == "run_status":
        job = root / "runs" / identifier(payload["run_id"], "run_id")
        return wait_job_terminal(
            job,
            root,
            float(payload.get("wait_sec", 0.0)),
            trusted_path,
            include_log=payload.get("include_log", True),
            offset=payload.get("offset"),
            tail_bytes=int(payload.get("tail_bytes", 8192)),
        )

    if action == "stream_log":
        job = root / "runs" / identifier(payload["run_id"], "run_id")
        stream_run_log(
            job,
            root,
            trusted_path,
            offset=int(payload.get("offset", 0)),
            max_chunk_bytes=int(payload.get("max_chunk_bytes", 65536)),
            max_duration_sec=float(payload.get("max_duration_sec", 3600.0)),
        )
        return None

    if action == "list":
        return list_runs(root, payload, trusted_path)

    if action == "cancel":
        job = root / "runs" / identifier(payload["run_id"], "run_id")
        return remote_cancel(
            root,
            job,
            trusted_path,
            grace_sec=float(payload.get("grace_sec", 1.5)),
        )

    if action == "pull_stage":
        return pull_stage_worker(root, payload, trusted_path)

    if action == "pull_cleanup":
        return _remove_pull_stage(root, payload["stage_id"])

    if action == "prune":
        return prune_runs(
            root,
            str(host_cfg.get("name") or ""),
            float(payload.get("days", 30.0)),
            bool(payload.get("apply", False)),
            trusted_path,
            verbose=bool(payload.get("verbose", False)),
        )

    raise ValueError(f"Unknown worker action: {action!r}")


def run_payload(payload: dict) -> None:
    try:
        res = control(payload)
        if res is not None:
            sys.stdout.write(reply_line(res) + "\n")
            sys.stdout.flush()
    except Exception as exc:
        sys.stderr.write(f"{type(exc).__name__}: {exc}\n")
        sys.stderr.flush()
        sys.exit(1)


def run_cli(argv: list[str]) -> None:
    if len(argv) == 3 and argv[0] == "_worker":
        rc = run_job_worker(Path(argv[1]), Path(argv[2]))
        sys.exit(rc)
    raise ValueError(f"Invalid worker CLI args: {argv!r}")
