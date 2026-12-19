"""Remote worker entrypoint and action dispatch table (executed in memory or via cached bundle)."""
from __future__ import annotations

from contextlib import ExitStack, suppress
from dataclasses import dataclass
from hashlib import sha256
import fcntl
import math
import os
from pathlib import Path
import select
import stat
import subprocess
import sys

from remote_run_local.core import (
    PROTOCOL_VERSION,
    SCHEMA_VERSION,
    TERMINAL,
    expand_remote_path,
    identifier,
    is_single_user_group,
    join_remote_path,
    open_lock,
    private_directory,
    read_json,
    remote_rsync_info,
    reply_line,
    session_key_for,
    validate_gpu_indices,
    write_private_text,
)
from remote_run_local.worker import probe
from remote_run_local.worker.gpu import busy_gpu_response, resolve_gpu_allocation
from remote_run_local.worker.probe import build_trusted_host_path
from remote_run_local.worker.pull_prune import (
    _create_pull_stage,
    _remove_pull_stage,
    eligible_shared_pull_files,
    prune_runs,
    pull_run_files_worker,
)
from remote_run_local.worker.runs import (
    _scan_live_runs,
    list_runs,
    remote_cancel,
    remote_submit,
    wait_job_terminal,
)
from remote_run_local.worker.runtime import worker
from remote_run_local.worker.workspace import (
    active_runs_for_project,
    active_runs_for_workdir,
    ensure_root_owned,
    prepare_remote_workspace,
    push_prepare,
    reconcile_synced_manifest,
    validate_locks_dir,
    validate_remote_shared_dir,
    validate_remote_workdir,
)


@dataclass(frozen=True)
class ActionContext:
    payload: dict
    host_cfg: dict
    action: str
    ssh_base_env: dict
    ssh_base_path: str
    trusted_path: str
    root: Path
    gpu_cfg: dict
    locks_dir: Path | None


def is_read_only_action(action: str, payload: dict) -> bool:
    return (
        action in ("probe_init", "doctor", "check_gpu_locks", "status", "list")
        or (action == "session" and payload.get("subaction") == "list")
        or (action == "prune" and not bool(payload.get("apply", False)))
        or (action in ("prepare_workspace", "reconcile_synced", "push_prepare") and bool(payload.get("dry_run", False)))
    )


def _maybe_populate_worker_cache(root: Path, script_src: str) -> None:
    """Best-effort atomic population of <root>/cache/worker-<sha256[:16]>.py on initialized roots only."""
    if not isinstance(script_src, str) or not script_src:
        return
    with suppress(OSError, ValueError):
        if ensure_root_owned(root, dry_run=True) != "ready":
            return
        full_digest = sha256(script_src.encode("utf-8")).hexdigest()
        cache_dir = root / "cache"
        private_directory(cache_dir)
        target = cache_dir / f"worker-{full_digest[:16]}.py"
        need_write = True
        if target.exists() and not target.is_symlink() and target.is_file():
            try:
                info = target.lstat()
                if (
                    stat.S_ISREG(info.st_mode)
                    and info.st_uid == os.geteuid()
                    and not (info.st_mode & 0o022)
                    and info.st_nlink == 1
                    and sha256(target.read_bytes()).hexdigest() == full_digest
                ):
                    need_write = False
                    os.utime(target, None)
            except OSError:
                need_write = True
        if need_write:
            write_private_text(target, script_src)
        entries: list[tuple[float, Path]] = []
        for item in cache_dir.iterdir():
            if item.name.startswith("worker-") and item.name.endswith(".py") and not item.is_symlink() and item.is_file():
                with suppress(OSError):
                    entries.append((item.stat().st_mtime, item))
        entries.sort(key=lambda pair: pair[0], reverse=True)
        for _, old_path in entries[3:]:
            with suppress(OSError):
                old_path.unlink(missing_ok=True)


def _maybe_cache(ctx: ActionContext) -> None:
    if ctx.payload.get("populate_worker_cache") and not is_read_only_action(ctx.action, ctx.payload):
        _maybe_populate_worker_cache(ctx.root, ctx.payload.get("script", ""))


def _prepare_workspace_action(ctx: ActionContext, *, dry_run: bool) -> dict:
    payload = ctx.payload
    info = prepare_remote_workspace(
        ctx.root, payload["workspace"], payload.get("shared_dirs", []),
        trusted_path=ctx.trusted_path, check_run_id=payload.get("run_id", ""),
        dry_run=dry_run, for_sync=bool(payload.get("for_sync", True)),
        create_if_missing=bool(payload.get("create_if_missing", True)),
        manifest_parents=list(payload.get("manifest_parents") or ()),
        locks_dir=ctx.locks_dir,
    )
    if dry_run or payload.get("for_sync", True):
        info["rsync"] = remote_rsync_info(ctx.trusted_path)
    return info


def _reconcile_synced_action(ctx: ActionContext, *, dry_run: bool) -> dict:
    payload = ctx.payload
    if dry_run:
        ensure_root_owned(ctx.root, dry_run=True)
        return reconcile_synced_manifest(
            ctx.root,
            payload["workdir"],
            {},
            payload["prune_candidates"],
            payload["protected_prefixes"],
            dry_run=True,
        )
    return reconcile_synced_manifest(
        ctx.root,
        payload["workdir"],
        payload.get("uploaded_files", {}),
        payload.get("prune_candidates", []),
        payload.get("protected_prefixes", []),
        uploaded_symlinks=payload.get("uploaded_symlinks"),
        sync_manifest_sha256=str(payload.get("sync_manifest_sha256") or ""),
    )


def _prune_action(ctx: ActionContext, *, apply_del: bool) -> dict:
    payload = ctx.payload
    if not apply_del:
        ensure_root_owned(ctx.root, dry_run=True)
    return prune_runs(
        ctx.root,
        ctx.host_cfg["name"],
        float(payload.get("days", 14.0)),
        apply_del,
        ctx.trusted_path,
        verbose=bool(payload.get("verbose", False)),
    )


def _handle_workspace_lease(ctx: ActionContext) -> None:
    lease_target = ctx.payload.get("lease_target", "workspace")
    if lease_target == "shared":
        wdir = validate_remote_shared_dir(
            ctx.root, Path(expand_remote_path(ctx.payload["workdir"], "shared_dir")), ctx.payload.get("project_id", ""),
        )
    elif lease_target == "workspace":
        wdir = Path(expand_remote_path(ctx.payload["workdir"], "workdir")).resolve()
        validate_remote_workdir(ctx.root, wdir)
    else:
        raise ValueError(f"Unsupported lease_target: {lease_target!r}")
    ensure_root_owned(ctx.root)
    _maybe_cache(ctx)
    lock_dir = ctx.root / "workspace-locks"
    private_directory(lock_dir)
    with ExitStack() as held:
        for ancestor in (*reversed(wdir.parents), wdir):
            name = sha256(os.fsencode(ancestor)).hexdigest() + ".lock"
            lock = held.enter_context(open_lock(lock_dir / name))
            mode = fcntl.LOCK_EX if ancestor == wdir else fcntl.LOCK_SH
            while True:
                try:
                    fcntl.flock(lock, mode | fcntl.LOCK_NB)
                    break
                except BlockingIOError:
                    if select.select([sys.stdin.buffer], [], [], 0.1)[0]:
                        return None
        print(reply_line({"locked": True}), flush=True)
        sys.stdin.buffer.read(1)
    return None


def _handle_check_gpu_locks(ctx: ActionContext) -> dict:
    ensure_root_owned(ctx.root, dry_run=True)
    payload = ctx.payload
    run_id = payload.get("run_id", "")
    if run_id:
        rid = identifier(run_id, "run_id")
        if (ctx.root / "runs" / rid).exists():
            return {"busy": False, "run_exists": True}
    workdir_raw = payload.get("workdir", "")
    if payload.get("check_active_workdir") and workdir_raw:
        wdir_exp = expand_remote_path(workdir_raw, "workdir")
        validate_remote_workdir(ctx.root, Path(wdir_exp))
        active_wd = [r for r in active_runs_for_workdir(ctx.root, wdir_exp, ctx.trusted_path) if r != run_id]
        if active_wd:
            return {
                "busy": True,
                "reason": "workspace_active",
                "active_workdir_runs": active_wd,
            }
    req_gpus = validate_gpu_indices(payload.get("gpus") or [], "gpus")
    if req_gpus:
        if not ctx.gpu_cfg:
            raise ValueError("Host does not declare [gpu].devices; cannot allocate GPUs")
        if ctx.locks_dir is not None:
            validate_locks_dir(
                ctx.root,
                ctx.locks_dir,
                Path(expand_remote_path(workdir_raw, "workdir")) if workdir_raw else None,
            )
        configured = validate_gpu_indices(ctx.gpu_cfg.get("devices", []), "host.gpu.devices")
        indices, uuids, _ = resolve_gpu_allocation(req_gpus, configured, ctx.trusted_path)
        live_scan = _scan_live_runs(ctx.root, ctx.locks_dir, trusted_path=ctx.trusted_path)
        busy = busy_gpu_response(
            ctx.root,
            indices,
            uuids,
            live_scan["by_lock"],
            live_scan["starting_by_lock"],
            ctx.locks_dir,
        )
        if busy is not None:
            return busy
    return {"busy": False}


def _handle_pull_shared(ctx: ActionContext) -> dict:
    payload = ctx.payload
    ensure_root_owned(ctx.root, dry_run=True)
    ws_info = payload["workspace"]
    raw_shared_paths = list(payload.get("shared_paths") or ())
    if not raw_shared_paths:
        raise ValueError("pull_shared requires at least one shared path")
    sroot, direct_shared_files = eligible_shared_pull_files(
        ctx.root,
        ws_info.get("shared_dir", ""),
        ws_info.get("project_id", ""),
        raw_shared_paths,
        locks_dir=ctx.locks_dir,
    )
    ensure_root_owned(ctx.root, dry_run=False)
    _maybe_cache(ctx)
    private_directory(ctx.root / "pull-stages", create=False)
    rsync_info = remote_rsync_info(ctx.trusted_path)
    wroot_val = Path(ws_info["workdir"]) if ws_info.get("workdir") else sroot
    stage_id, staged_files = _create_pull_stage(
        ctx.root, None, wroot_val, sroot, [], [], [], direct_shared_files=direct_shared_files,
    )
    active_warning = active_runs_for_project(ctx.root, ws_info["project_id"], ctx.trusted_path)
    out = {
        "status": "completed",
        "root": str(ctx.root),
        "stage_id": stage_id,
        "stage_dir": str(ctx.root / "pull-stages" / stage_id),
        "staged_files": staged_files,
        "job_files": [],
        "workdir_files": [],
        "shared_files": direct_shared_files,
        "shared_dir": str(sroot),
        "skipped_artifacts": [],
        "rsync": rsync_info,
    }
    if active_warning:
        out["active_runs_warning"] = active_warning
    return out


def _handle_session(ctx: ActionContext) -> dict:
    payload = ctx.payload
    sdir = ctx.root / "sessions"
    sub = payload["subaction"]
    wdir_filter = expand_remote_path(payload["workdir"], "workdir") if payload.get("workdir") else ""
    if sub == "list":
        items = []
        if sdir.is_dir():
            for p in sorted(sdir.glob("*.json")):
                try:
                    if p.is_symlink():
                        raise ValueError("Symlink session metadata")
                    data = read_json(p)
                    if not isinstance(data, dict):
                        raise ValueError("Corrupt session metadata")
                except (ValueError, KeyError, OSError) as exc:
                    items.append({"session_key": p.stem, "status": "corrupt", "error": str(exc)})
                    continue
                if wdir_filter and data.get("workdir") != wdir_filter:
                    continue
                items.append({"session_key": p.stem, **data, "env": {key: "<redacted>" for key in data.get("env", {})}})
        return {"sessions": items}
    if sub == "reset":
        sess_name = identifier(payload["name"], "session")
        key = session_key_for(wdir_filter, sess_name)
        private_directory(sdir)
        with open_lock(sdir / f"{key}.lock") as slock:
            try:
                fcntl.flock(slock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as exc:
                raise ValueError(f"Session {sess_name!r} is active. Retry after it finishes.") from exc
            target = sdir / f"{key}.json"
            if target.is_symlink():
                raise ValueError(f"Unsafe symlink session metadata: {target}")
            existed = target.is_file()
            target.unlink(missing_ok=True)
        return {"reset": True, "name": sess_name, "existed": existed, "workdir": wdir_filter}
    raise ValueError(f"Unknown session subaction: {sub}")


def _handle_status(ctx: ActionContext) -> dict:
    payload = ctx.payload
    wait_sec = float(payload.get("wait_sec", 0.0))
    if not math.isfinite(wait_sec) or wait_sec < 0:
        raise ValueError("wait_sec must be a finite non-negative number")
    raw_lwc = payload.get("return_on_lock_wait_sec")
    lock_wait_cap = None
    if raw_lwc is not None:
        if isinstance(raw_lwc, bool) or not isinstance(raw_lwc, (int, float)) or not math.isfinite(raw_lwc) or raw_lwc < 0:
            raise ValueError("return_on_lock_wait_sec must be a finite non-negative number")
        lock_wait_cap = float(raw_lwc)
    job = ctx.root / "runs" / identifier(payload["run_id"], "run_id")
    return wait_job_terminal(
        job, ctx.root, wait_sec, ctx.trusted_path,
        include_log=payload.get("include_log", True),
        offset=payload.get("offset"),
        tail_bytes=payload.get("tail_bytes", 8192),
        raw_log=payload.get("raw_log", False),
        wake_on_output=bool(payload.get("wake_on_output", False)),
        binary_log=bool(payload.get("binary_log", False)),
        return_on_lock_wait_sec=lock_wait_cap,
        log_grep=str(payload.get("log_grep") or ""),
        log_exclude=str(payload.get("log_exclude") or ""),
    )


def _handle_submit(ctx: ActionContext) -> dict:
    payload = ctx.payload
    wait_sec = float(payload.get("wait_sec", 0.0))
    if not math.isfinite(wait_sec) or wait_sec < 0:
        raise ValueError("wait_sec must be a finite non-negative number")
    job = ctx.root / "runs" / identifier(payload["run_id"], "run_id")
    with open_lock(ctx.root / "submit.lock") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        receipt = remote_submit(
            ctx.root, job, ctx.host_cfg, payload["request"], payload["script"], ctx.trusted_path, ctx.ssh_base_env,
            shared_dirs=list(payload.get("shared_dirs") or ()),
        )
    if wait_sec > 0:
        st = wait_job_terminal(
            job, ctx.root, wait_sec, ctx.trusted_path,
            include_log=True,
            tail_bytes=payload.get("tail_bytes", 8192),
            raw_log=payload.get("raw_log", False),
        )
        st["reused"] = receipt.get("reused", False)
        if receipt.get("active_runs_warning"):
            st["active_runs_warning"] = receipt["active_runs_warning"]
        return st
    return receipt


def _handle_cancel(ctx: ActionContext) -> dict:
    payload = ctx.payload
    raw_grace = payload.get("grace_sec", 1.5)
    if isinstance(raw_grace, bool) or not isinstance(raw_grace, (int, float)):
        raise ValueError("grace_sec must be a finite number between 0 and 60")
    job = ctx.root / "runs" / identifier(payload["run_id"], "run_id")
    return remote_cancel(ctx.root, job, ctx.trusted_path, grace_sec=float(raw_grace))


def _handle_probe_init(ctx: ActionContext) -> dict:
    return probe.handle_probe_init(ctx.root, ctx.payload, ctx.trusted_path)


def _handle_doctor(ctx: ActionContext) -> dict:
    return probe.handle_doctor(
        ctx.root, ctx.payload, ctx.host_cfg, ctx.trusted_path, ctx.locks_dir, ctx.ssh_base_path,
    )


def _handle_prepare_workspace(ctx: ActionContext) -> dict:
    return _prepare_workspace_action(ctx, dry_run=bool(ctx.payload.get("dry_run", False)))


def _handle_reconcile_synced(ctx: ActionContext) -> dict:
    return _reconcile_synced_action(ctx, dry_run=bool(ctx.payload.get("dry_run", False)))


def _handle_prune(ctx: ActionContext) -> dict:
    return _prune_action(ctx, apply_del=bool(ctx.payload.get("apply", False)))


def _handle_push_prepare(ctx: ActionContext) -> dict:
    return push_prepare(ctx.root, ctx.payload, trusted_path=ctx.trusted_path)


def _handle_pull_cleanup(ctx: ActionContext) -> dict:
    return _remove_pull_stage(ctx.root, ctx.payload["stage_id"])


def _handle_pull(ctx: ActionContext) -> dict:
    return pull_run_files_worker(ctx.root, ctx.payload, ctx.trusted_path, ctx.locks_dir)


def _handle_list(ctx: ActionContext) -> dict:
    return list_runs(ctx.root, ctx.payload, ctx.trusted_path)


HANDLERS = {
    "workspace_lease": _handle_workspace_lease,
    "probe_init": _handle_probe_init,
    "doctor": _handle_doctor,
    "check_gpu_locks": _handle_check_gpu_locks,
    "pull_shared": _handle_pull_shared,
    "prepare_workspace": _handle_prepare_workspace,
    "reconcile_synced": _handle_reconcile_synced,
    "prune": _handle_prune,
    "push_prepare": _handle_push_prepare,
    "pull_cleanup": _handle_pull_cleanup,
    "session": _handle_session,
    "status": _handle_status,
    "submit": _handle_submit,
    "cancel": _handle_cancel,
    "pull": _handle_pull,
    "list": _handle_list,
}

_PRE_ROOT_ACTIONS = {"workspace_lease", "probe_init", "doctor", "check_gpu_locks", "pull_shared"}
_SUBMIT_LOCK_ACTIONS = {"prepare_workspace", "reconcile_synced", "push_prepare"}


def _verify_control_subdir(path: Path) -> None:
    """Validate an immediate child under an already-verified root without re-walking root's ancestor chain."""
    try:
        fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    except FileNotFoundError:
        return
    except OSError as exc:
        raise ValueError(f"Private directory includes a symlink or non-directory: {path}") from exc
    try:
        info = os.fstat(fd)
        euid = os.geteuid()
        sticky = bool(info.st_mode & stat.S_ISVTX)
        world_writable = bool(info.st_mode & 0o002) and not sticky
        group_writable = bool(info.st_mode & 0o020) and not sticky and not is_single_user_group(info.st_gid, euid)
        if info.st_uid != euid or world_writable or group_writable:
            raise ValueError(f"Unsafe directory ownership or permissions: {path}")
    finally:
        os.close(fd)


def _acts_before_root_init(action: str, payload: dict) -> bool:
    if action in _PRE_ROOT_ACTIONS:
        return True
    if action in ("prepare_workspace", "reconcile_synced"):
        return bool(payload.get("dry_run", False))
    if action == "prune":
        return not bool(payload.get("apply", False))
    return False


def control(payload: dict) -> dict | None:
    if payload.get("protocol_version") != PROTOCOL_VERSION:
        raise ValueError(f"Unsupported protocol version: {payload.get('protocol_version')!r}")
    host_cfg = payload["host"]
    action = payload["action"]
    ssh_base_env = dict(os.environ)
    ssh_base_path = ssh_base_env.get("PATH", "")
    trusted_path = build_trusted_host_path(ssh_base_path, list(host_cfg.get("path", [])))
    root = Path(expand_remote_path(host_cfg["root"], "root"))
    gpu_cfg = host_cfg.get("gpu") or {}
    locks_dir = (
        Path(expand_remote_path(gpu_cfg.get("locks_dir") or join_remote_path(host_cfg["root"], "locks"), "gpu.locks_dir"))
        if gpu_cfg else None
    )
    ctx = ActionContext(
        payload=payload,
        host_cfg=host_cfg,
        action=action,
        ssh_base_env=ssh_base_env,
        ssh_base_path=ssh_base_path,
        trusted_path=trusted_path,
        root=root,
        gpu_cfg=gpu_cfg,
        locks_dir=locks_dir,
    )

    handler = HANDLERS.get(action)
    if _acts_before_root_init(action, payload):
        assert handler is not None
        return handler(ctx)

    read_only = is_read_only_action(action, payload)
    ensure_root_owned(root, dry_run=read_only)
    if not read_only:
        _maybe_cache(ctx)
    for control_dir in ("runs", "locks", "sessions", "cache", "workspace-locks", "pull-stages"):
        _verify_control_subdir(root / control_dir)

    if action in _SUBMIT_LOCK_ACTIONS or handler is None:
        with ExitStack() as stack:
            if not read_only:
                lock = stack.enter_context(open_lock(root / "submit.lock"))
                fcntl.flock(lock, fcntl.LOCK_EX)
            if handler is None:
                raise ValueError(f"Unknown action: {action}")
            return handler(ctx)
    return handler(ctx)


def run_payload(payload: dict) -> None:
    try:
        response = control(payload)
        if payload.get("action") != "workspace_lease":
            print(reply_line(response), flush=True)
    except (ValueError, KeyError, OSError, RuntimeError, OverflowError, subprocess.TimeoutExpired) as error:
        print(f"remote-run: {error}", file=sys.stderr)
        raise SystemExit(1)


def run_cli(argv: list[str]) -> None:
    try:
        if argv[:1] == ["_worker"] and len(argv) == 3:
            worker(Path(argv[1]), Path(argv[2]))
        else:
            raise ValueError("remote-run internal worker entrypoint")
    except (ValueError, KeyError, OSError, RuntimeError, OverflowError, subprocess.TimeoutExpired) as error:
        print(f"remote-run: {error}", file=sys.stderr)
        raise SystemExit(1)
