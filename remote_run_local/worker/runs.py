"""Remote run lifecycle: unified live-run scan, submit/idempotency, wait/stream, cancel, list."""
from __future__ import annotations

import base64
from contextlib import suppress
from datetime import datetime, timezone
import fcntl
import math
import os
from pathlib import Path
import shlex
import shutil
import signal
import stat
import subprocess
import sys
import tempfile
import time

from remote_run_local.core import (
    _valid_sha256,
    check_directory_chain,
    check_env_map,
    clean_label,
    command_preview,
    expand_remote_path,
    kill_pgid,
    MARKER_VERSION,
    now,
    open_lock,
    owns_process,
    parse_gpu_spec,
    parse_priority,
    private_directory,
    read_json,
    read_log_slice,
    rel_path,
    remote_path,
    RUN_MARKER,
    run_cmd,
    run_process_alive,
    session_name,
    SKIP_SSH_BASELINE_ENV,
    stream_event_line,
    TERMINAL,
    trusted_tool,
    validate_gpu_indices,
    worker_process_alive,
    write_json,
    write_private_text,
)
from remote_run_local.worker.gpu import resolve_gpu_allocation
from remote_run_local.worker.probe import resolve_path_layers
from remote_run_local.worker.workspace import (
    _read_workspace_marker,
    _validate_workspace_owner,
    _validated_registered_shares,
    validate_remote_shared_dir,
    validate_remote_workdir,
)


def _parse_iso_utc(raw: object) -> datetime | None:
    if not isinstance(raw, str) or not raw:
        return None
    try:
        dt = datetime.fromisoformat(raw)
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt


def _within_startup_grace(state: dict, now_dt: datetime | None = None) -> bool:
    if state.get("status") != "queued" or state.get("worker_pid") is not None:
        return False
    sub_dt = _parse_iso_utc(state.get("submitted_at"))
    if sub_dt is None:
        return False
    cur = now_dt if now_dt is not None else datetime.now(timezone.utc)
    return 0.0 <= (cur - sub_dt).total_seconds() < 5.0


def _clean_display_str(value: object, max_len: int = 64) -> str:
    if not isinstance(value, str):
        return ""
    return "".join(ch for ch in value if 32 <= ord(ch) != 127).strip()[:max_len]


def _valid_gpu_list(raw: object) -> list[int]:
    if not isinstance(raw, list):
        return []
    return [x for x in raw if type(x) is int and x >= 0]


def _valid_lock_key_list(raw: object) -> list[str]:
    if not isinstance(raw, list) or not all(isinstance(s, str) and s for s in raw):
        return []
    return list(raw)


def _resolved_locks_dir(req: dict) -> Path | None:
    raw = req.get("locks_dir")
    if not isinstance(raw, str) or not raw:
        return None
    try:
        return Path(expand_remote_path(raw, "locks_dir")).resolve()
    except (ValueError, OSError, RuntimeError):
        return None


def _int_field(mapping: dict, key: str) -> int:
    val = mapping.get(key, 0)
    return int(val) if isinstance(val, int) and not isinstance(val, bool) else 0


def _next_queue_seq(locks_dir: Path) -> int:
    private_directory(locks_dir)
    seq_p = locks_dir / "queue.seq"
    cur = 0
    with suppress(OSError, ValueError):
        if seq_p.is_file() and not seq_p.is_symlink():
            cur = max(0, int(seq_p.read_text(encoding="utf-8").strip()))
    nxt = cur + 1
    write_private_text(seq_p, f"{nxt}\n")
    return nxt


def _write_waiter_stub(locks_dir: Path, run_id: str, *, priority: int, queue_seq: int, lock_keys: list[str], submitted_at: str) -> None:
    waiters_dir = locks_dir / "waiters"
    private_directory(waiters_dir)
    with open_lock(locks_dir / "queue.lock") as qlock:
        fcntl.flock(qlock, fcntl.LOCK_EX)
        write_json(waiters_dir / f"{run_id}.json", {
            "run_id": run_id,
            "priority": int(priority),
            "queue_seq": int(queue_seq),
            "lock_keys": sorted(set(lock_keys)),
            "submitted_at": submitted_at,
            "worker_pid": None,
            "worker_identity": None,
        })


def _remove_waiter_stub(locks_dir: Path | None, run_id: str) -> None:
    if locks_dir is None:
        return
    with suppress(OSError):
        (locks_dir / "waiters" / f"{run_id}.json").unlink()


def _effective_held_gpu_locks(st: dict, *, worker_alive: bool | None = None) -> set[str]:
    if worker_alive is None:
        worker_alive = worker_process_alive(st)
    if not worker_alive:
        return set()
    raw_held = st.get("held_gpu_locks")
    if "held_gpu_locks" in st and raw_held is not None:
        return set(_valid_lock_key_list(raw_held))
    return set()


def _next_unheld_lock_key(req: dict, state: dict | None = None) -> str | None:
    wanted = _valid_lock_key_list(req.get("gpu_lock_keys"))
    if not wanted:
        return None
    held = set(_valid_lock_key_list(state.get("held_gpu_locks"))) if isinstance(state, dict) else set()
    for key in sorted(set(wanted)):
        if key not in held:
            return key
    return None


def _project_run_summary_row(
    *,
    run_id: str,
    status: str,
    project_id: str,
    project_label: str,
    workspace_id: str,
    git_branch: str,
    gpus: list[int],
    started_at: object,
    submitted_at: object,
    now_dt: datetime,
    label: str = "",
) -> dict:
    row: dict = {
        "run_id": _clean_display_str(run_id, 96) or run_id[:96],
        "status": _clean_display_str(status, 32) or "unknown",
    }
    if label:
        row["label"] = label
    if project_id:
        row["project_id"] = project_id
    if project_label and project_label != project_id:
        row["project_label"] = project_label
    if workspace_id and workspace_id != "default":
        row["workspace_id"] = workspace_id
    if git_branch:
        row["git_branch"] = git_branch
    if gpus:
        row["gpus"] = gpus
    if row["status"] == "running":
        st_dt = _parse_iso_utc(started_at)
        if st_dt is not None:
            row["elapsed_sec"] = int(max(0.0, (now_dt - st_dt).total_seconds()))
    elif row["status"] == "queued":
        sub_dt = _parse_iso_utc(submitted_at)
        if sub_dt is not None:
            row["queued_sec"] = int(max(0.0, (now_dt - sub_dt).total_seconds()))
    return row


def _iter_live_run_records(root: Path, *, trusted_path: str = "") -> list[dict]:
    """Single canonical scanner for live non-terminal runs under root/runs."""
    try:
        runs_dir = root / "runs"
        if runs_dir.is_symlink() or not runs_dir.is_dir():
            return []
        children = sorted(runs_dir.iterdir(), key=lambda p: p.name)
    except OSError:
        return []

    now_dt = datetime.now(timezone.utc)
    tmux_bin: str | None = None
    tmux_checked = False
    records: list[dict] = []

    for child in children:
        if child.name.startswith(".pending-"):
            continue
        try:
            if child.is_symlink() or not child.is_dir():
                continue
            st_p = child / "state.json"
            if st_p.is_symlink() or not st_p.is_file():
                continue
            st = read_json(st_p)
            if not isinstance(st, dict):
                continue
            status = st.get("status")
            if not isinstance(status, str) or status in TERMINAL:
                continue
            worker_alive = worker_process_alive(st)
            alive = worker_alive or run_process_alive(st) or _within_startup_grace(st, now_dt)
            if not alive and trusted_path and status == "queued" and st.get("worker_pid") is None:
                sub_tmp = _parse_iso_utc(st.get("submitted_at"))
                if sub_tmp is not None and 0.0 <= (now_dt - sub_tmp).total_seconds() < 120.0:
                    if not tmux_checked:
                        tmux_bin = shutil.which("tmux", path=trusted_path)
                        tmux_checked = True
                    if tmux_bin:
                        t_sess = session_name(root, child.name)
                        with suppress(OSError, subprocess.TimeoutExpired):
                            alive = subprocess.run(
                                [tmux_bin, "has-session", "-t", "=" + t_sess],
                                capture_output=True, timeout=5,
                            ).returncode == 0
            if not alive:
                continue
        except (ValueError, KeyError, TypeError, OverflowError, RuntimeError, OSError):
            continue

        req: dict = {}
        req_p = child / "request.json"
        with suppress(ValueError, KeyError, TypeError, OverflowError, RuntimeError, OSError):
            if not req_p.is_symlink() and req_p.is_file():
                raw_req = read_json(req_p)
                if isinstance(raw_req, dict):
                    req = raw_req

        run_locks_dir = _resolved_locks_dir(req)
        held_locks = _effective_held_gpu_locks(st, worker_alive=worker_alive)
        waiting = status == "queued" and bool(st.get("waiting_for_lock"))
        req_lock_keys = _valid_lock_key_list(req.get("gpu_lock_keys"))
        next_key = _next_unheld_lock_key(req, st) if waiting else None
        gpus = _valid_gpu_list(req.get("gpus"))
        sub_dt = _parse_iso_utc(st.get("submitted_at"))
        workdir_str = ""
        if isinstance(req.get("workdir"), str) and req["workdir"]:
            with suppress(ValueError):
                workdir_str = expand_remote_path(req["workdir"], "workdir")

        records.append({
            "run_id": child.name,
            "status": status,
            "worker_alive": worker_alive,
            "held_locks": held_locks,
            "req_lock_keys": req_lock_keys,
            "locks_dir": run_locks_dir,
            "waiting": waiting,
            "next_key": next_key,
            "gpus": gpus,
            "priority": _int_field(req, "priority"),
            "queue_seq": _int_field(req, "queue_seq"),
            "workdir": workdir_str,
            "project_id": _clean_display_str(req.get("project_id"), 64),
            "project_label": _clean_display_str(req.get("project_label"), 64),
            "workspace_id": _clean_display_str(req.get("workspace_id"), 64),
            "git_branch": _clean_display_str(req.get("git_branch"), 80),
            "label": _clean_display_str(req.get("label"), 64),
            "started_at": st.get("started_at"),
            "submitted_at": st.get("submitted_at"),
            "sub_sort": (sub_dt is None, sub_dt.timestamp() if sub_dt is not None else 0.0),
            "now_dt": now_dt,
        })
    return records


def _scan_live_runs(
    root: Path,
    locks_dir: Path | None = None,
    *,
    trusted_path: str = "",
    limit: int = 20,
) -> dict:
    records = _iter_live_run_records(root, trusted_path=trusted_path)
    target_locks: Path | None = None
    if locks_dir is not None:
        with suppress(ValueError, OSError, RuntimeError):
            target_locks = locks_dir.resolve()

    by_lock: dict[str, list[str]] = {}
    starting_by_lock: dict[str, list[str]] = {}
    active_gpu_runs: list[str] = []
    holders_by_dir_and_key: dict[tuple[Path, str], list[str]] = {}
    display_records: list[dict] = []

    for rec in records:
        rid = rec["run_id"]
        run_locks_dir = rec["locks_dir"]
        held_locks = rec["held_locks"]
        if held_locks and run_locks_dir is not None:
            for lk in sorted(held_locks):
                holders_by_dir_and_key.setdefault((run_locks_dir, lk), []).append(rid)
            if target_locks is not None and run_locks_dir == target_locks:
                active_gpu_runs.append(rid)
                for lk in sorted(held_locks):
                    by_lock.setdefault(lk, []).append(rid)

        if rec["status"] == "queued" and rec["req_lock_keys"]:
            if target_locks is not None and run_locks_dir == target_locks:
                for lk in sorted(set(rec["req_lock_keys"])):
                    starting_by_lock.setdefault(lk, []).append(rid)

        row = _project_run_summary_row(
            run_id=rid,
            status=rec["status"],
            project_id=rec["project_id"],
            project_label=rec["project_label"],
            workspace_id=rec["workspace_id"],
            git_branch=rec["git_branch"],
            gpus=rec["gpus"],
            started_at=rec["started_at"],
            submitted_at=rec["submitted_at"],
            now_dt=rec["now_dt"],
            label=rec["label"],
        )
        if rec["waiting"]:
            row["waiting_for_lock"] = True
        if rec["priority"] != 0 or rec["status"] == "queued":
            row["priority"] = rec["priority"]
        display_records.append({**rec, "row": row})

    queued_gpu_recs = [r for r in display_records if r["status"] == "queued" and r["req_lock_keys"]]
    for rec in display_records:
        if rec["status"] == "queued" and rec["req_lock_keys"]:
            my_keys = set(rec["req_lock_keys"])
            my_rank = (-rec["priority"], rec["queue_seq"], rec["run_id"])
            pos = 1 + sum(
                1 for other in queued_gpu_recs
                if other["run_id"] != rec["run_id"]
                and other["locks_dir"] == rec["locks_dir"]
                and (set(other["req_lock_keys"]) & my_keys)
                and (-other["priority"], other["queue_seq"], other["run_id"]) < my_rank
            )
            rec["row"]["queue_position"] = pos
            rec["queue_position"] = pos
        if rec["waiting"] and rec["locks_dir"] is not None and rec["next_key"]:
            blockers = [
                rid for rid in holders_by_dir_and_key.get((rec["locks_dir"], rec["next_key"]), [])
                if rid != rec["run_id"]
            ]
            if blockers:
                rec["row"]["blocked_by_runs"] = blockers

    display_records.sort(
        key=lambda rec: (
            not bool(rec["held_locks"]),
            not bool(rec["held_locks"] or rec["waiting"] or rec["gpus"] or rec["req_lock_keys"]),
            rec["status"] != "running",
            -rec["priority"] if rec["status"] == "queued" else 0,
            rec["queue_seq"] if rec["status"] == "queued" else 0,
            rec["sub_sort"],
            rec["run_id"],
        )
    )
    top_records = display_records[:limit]
    return {
        "active_runs": len(records),
        "by_lock": by_lock,
        "starting_by_lock": starting_by_lock,
        "active_gpu_runs": active_gpu_runs,
        "active_run_details": [rec["row"] for rec in top_records],
        "active_runs_truncated": len(display_records) > limit,
        "_records": records,
    }


def queue_holder_runs(root: Path, job: Path, req: dict, state: dict | None = None) -> list[str]:
    next_key = _next_unheld_lock_key(req, state)
    target_locks = _resolved_locks_dir(req)
    if not next_key or target_locks is None:
        return []
    return [
        rec["run_id"]
        for rec in _iter_live_run_records(root)
        if rec["run_id"] != job.name
        and rec["worker_alive"]
        and rec["locks_dir"] == target_locks
        and next_key in rec["held_locks"]
    ]


def state_of(
    job: Path,
    root: Path,
    trusted_path: str,
    *,
    include_blockers: bool = True,
) -> dict:
    state_path = job / "state.json"
    request_path = job / "request.json"
    if job.is_symlink() or state_path.is_symlink() or request_path.is_symlink():
        raise ValueError(f"Unsafe run metadata: {job}")
    if not state_path.is_file():
        raise ValueError(f"No such run: {job.name}")
    state = read_json(state_path)
    if not isinstance(state, dict):
        raise ValueError(f"Corrupt run metadata for {job.name}")
    t_session = session_name(root, job.name)
    if state["status"] not in TERMINAL and not run_process_alive(state):
        starting = _within_startup_grace(state)
        tmux_bin = shutil.which("tmux", path=trusted_path)
        has_tmux = starting or (
            tmux_bin is not None
            and subprocess.run([tmux_bin, "has-session", "-t", "=" + t_session], capture_output=True, timeout=5).returncode == 0
        )
        if not has_tmux:
            state = read_json(state_path)
            if not isinstance(state, dict):
                raise ValueError(f"Corrupt run metadata for {job.name}")
            if state["status"] not in TERMINAL and not run_process_alive(state):
                state["status"] = "cancelled" if (job / "cancel.request").exists() else "interrupted"
                state.setdefault("finished_at", now())
    req = read_json(request_path)
    if not isinstance(req, dict):
        raise ValueError(f"Corrupt run metadata for {job.name}")
    now_dt = datetime.now(timezone.utc)
    elapsed = None
    t0 = _parse_iso_utc(state.get("started_at"))
    if t0 is not None:
        t1 = _parse_iso_utc(state.get("finished_at")) or now_dt
        elapsed = round(max(0.0, (t1 - t0).total_seconds()), 3)
    queued_sec = None
    if state.get("status") == "queued":
        sub_dt = _parse_iso_utc(state.get("submitted_at"))
        if sub_dt is not None:
            queued_sec = round(max(0.0, (now_dt - sub_dt).total_seconds()), 3)
    out = {
        **state,
        "host": req["host"],
        "gpus": req.get("gpus", []),
        "gpu_uuids": req.get("gpu_uuids", []),
        "project_id": req.get("project_id", ""),
        "workspace_id": req.get("workspace_id", ""),
        "workdir": req["workdir"],
        "artifacts_dir": str(job / "artifacts"),
        "shared_dir": req.get("shared_dir", ""),
        "tmux_session": t_session,
        "elapsed_sec": elapsed,
        "git_commit": req.get("git_commit", ""),
        "git_branch": req.get("git_branch", ""),
        "git_dirty": req.get("git_dirty", False),
    }
    rlabel = _clean_display_str(req.get("label"), 64)
    if rlabel:
        out["label"] = rlabel
    cprev = _clean_display_str(req.get("cmd_preview"), 80) or command_preview(req.get("argv"), req.get("shell", ""))
    if cprev:
        out["cmd_preview"] = cprev
    plabel = _clean_display_str(req.get("project_label"), 64)
    if plabel:
        out["project_label"] = plabel
    req_sha = _valid_sha256(req.get("sync_manifest_sha256"))
    if req_sha:
        out["sync_manifest_sha256"] = req_sha
    req_timeout = req.get("timeout_sec")
    if isinstance(req_timeout, (int, float)) and not isinstance(req_timeout, bool) and math.isfinite(req_timeout) and req_timeout > 0:
        out["timeout_sec"] = req_timeout
    req_prio = _int_field(req, "priority")
    if req_prio != 0 or out.get("status") == "queued":
        out["priority"] = req_prio
    if queued_sec is not None:
        out["queued_sec"] = queued_sec
    if include_blockers and out.get("status") == "queued" and req.get("gpu_lock_keys"):
        live_rows = {
            row["run_id"]: row
            for row in _scan_live_runs(root, trusted_path=trusted_path, limit=200)["active_run_details"]
        }
        live_self = live_rows.get(job.name)
        if live_self:
            if live_self.get("queue_position"):
                out["queue_position"] = live_self["queue_position"]
            if live_self.get("blocked_by_runs"):
                out["blocked_by_runs"] = live_self["blocked_by_runs"]
    return out


def wait_job_terminal(
    job: Path,
    root: Path,
    wait_sec: float,
    trusted_path: str,
    *,
    include_log: bool | str = True,
    offset: int | None = None,
    tail_bytes: int = 8192,
) -> dict:
    deadline = time.monotonic() + wait_sec
    log_path = job / "run.log"
    state = state_of(job, root, trusted_path, include_blockers=False)
    poll_step = 0
    backoff_steps = (0.05, 0.1, 0.25, 0.5)
    while state["status"] not in TERMINAL and time.monotonic() < deadline:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            break
        interval = backoff_steps[min(poll_step, len(backoff_steps) - 1)]
        poll_step += 1
        time.sleep(min(interval, max(0.02, remaining)))
        state = state_of(job, root, trusted_path, include_blockers=False)
    if state.get("status") == "queued" and state.get("waiting_for_lock"):
        req_p = job / "request.json"
        with suppress(ValueError, KeyError, TypeError, OverflowError, RuntimeError, OSError):
            if not req_p.is_symlink() and req_p.is_file():
                raw_req = read_json(req_p)
                if isinstance(raw_req, dict):
                    holders = queue_holder_runs(root, job, raw_req, state=state)
                    if holders:
                        state["blocked_by_runs"] = holders
    want_log = (state["status"] in TERMINAL) if include_log == "terminal" else bool(include_log)
    if want_log:
        state["log"] = read_log_slice(
            log_path,
            offset=offset,
            tail_bytes=tail_bytes,
            active=state["status"] not in TERMINAL,
        )
    return state


def _static_request_fields(root: Path, host_cfg: dict, request: dict) -> dict:
    req = dict(request)
    req.pop("require_workdir", None)
    req.pop("reuse_only", None)
    raw_if_busy = req.get("if_busy")
    if raw_if_busy is None or raw_if_busy == "fail":
        req["if_busy"] = "fail"
    elif raw_if_busy == "queue":
        req["if_busy"] = "queue"
    else:
        raise ValueError(f"Invalid if_busy {raw_if_busy!r}; expected 'fail' or 'queue'")
    raw_timeout = req.get("timeout_sec")
    if raw_timeout is None:
        req.pop("timeout_sec", None)
    elif isinstance(raw_timeout, bool) or not isinstance(raw_timeout, (int, float)) or not math.isfinite(raw_timeout) or raw_timeout <= 0:
        raise ValueError(f"timeout_sec must be a finite positive number of seconds, got {raw_timeout!r}")
    else:
        req["timeout_sec"] = float(raw_timeout)

    raw_gpu_spec = req.get("gpu_spec") if req.get("gpu_spec") is not None else req.get("gpus")
    gpu_spec = parse_gpu_spec(raw_gpu_spec, "gpus")
    req["gpu_spec"] = gpu_spec
    gpu_disabled = (host_cfg.get("gpus") == [])
    req["gpu_managed"] = not gpu_disabled
    req["locks_dir"] = str(root / "locks") if not gpu_disabled else ""
    req.setdefault("gpus", [])
    if req.get("shared_dir"):
        req["shared_dir"] = expand_remote_path(req["shared_dir"], "shared_dir")
    req["workdir"] = expand_remote_path(req["workdir"], "workdir")
    raw_venv = req.get("venv")
    if raw_venv:
        if not isinstance(raw_venv, str):
            raise ValueError("venv must be a string path")
        req["venv"] = raw_venv.strip()
    else:
        req.pop("venv", None)
    req["priority"] = parse_priority(req.get("priority"), "priority")
    raw_label = req.get("label")
    if raw_label:
        req["label"] = clean_label(raw_label, "label")
    else:
        req.pop("label", None)
    preview = command_preview(req.get("argv"), req.get("shell", ""))
    if preview:
        req["cmd_preview"] = preview
    else:
        req.pop("cmd_preview", None)
    req["config_env"] = check_env_map(
        req.get("config_env", {}), "config_env", reject_reserved=True, gpu_managed=req["gpu_managed"],
    )
    req["invocation_env"] = check_env_map(
        req.get("invocation_env", {}), "invocation_env", reject_reserved=True, gpu_managed=req["gpu_managed"],
    )
    return req


def _canonical_idempotency_view(req: dict) -> dict:
    drop = {
        "ssh_base_env", "trusted_path", "effective_path", "gpus", "gpu_uuids", "gpu_lock_keys",
        "locks_dir", "gpu_managed", "reuse_only", "project_label", "sync_manifest_sha256",
        "cmd_preview", "queue_seq",
    }
    return {k: v for k, v in req.items() if k not in drop}


def stream_run_log(
    job: Path,
    root: Path,
    trusted_path: str,
    *,
    offset: int = 0,
    max_chunk_bytes: int = 65536,
    max_duration_sec: float = 3600.0,
) -> None:
    if isinstance(offset, bool) or not isinstance(offset, int) or offset < 0:
        raise ValueError("offset must be a non-negative integer")
    if isinstance(max_chunk_bytes, bool) or not isinstance(max_chunk_bytes, int) or not (1024 <= max_chunk_bytes <= 262144):
        raise ValueError("max_chunk_bytes must be between 1024 and 262144")
    if isinstance(max_duration_sec, bool) or not isinstance(max_duration_sec, (int, float)) or not math.isfinite(max_duration_sec) or max_duration_sec <= 0:
        raise ValueError("max_duration_sec must be a finite positive number")
    log_path = job / "run.log"
    state = state_of(job, root, trusted_path, include_blockers=False)
    cur_offset = offset
    deadline = time.monotonic() + max_duration_sec
    last_hb = time.monotonic()
    fd: int | None = None

    def _open_pinned_log() -> int | None:
        try:
            opened = os.open(log_path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        except FileNotFoundError:
            return None
        try:
            st_f = os.fstat(opened)
            if not stat.S_ISREG(st_f.st_mode):
                raise ValueError(f"Refusing non-regular run log: {log_path}")
            if st_f.st_mode & 0o002:
                raise ValueError(f"Refusing world-writable run log: {log_path}")
            return opened
        except Exception:
            os.close(opened)
            raise

    try:
        while True:
            if fd is None:
                fd = _open_pinned_log()
            if fd is not None:
                st_f = os.fstat(fd)
                if cur_offset > st_f.st_size:
                    cur_offset = st_f.st_size
                data = os.pread(fd, max_chunk_bytes, cur_offset)
                if data:
                    cur_offset += len(data)
                    sys.stdout.write(
                        stream_event_line({
                            "type": "chunk",
                            "offset": cur_offset - len(data),
                            "next_offset": cur_offset,
                            "data_b64": base64.b64encode(data).decode("ascii"),
                        }) + "\n"
                    )
                    sys.stdout.flush()
                    last_hb = time.monotonic()
                    continue

            state = state_of(job, root, trusted_path, include_blockers=False)
            if state["status"] in TERMINAL:
                if fd is None:
                    fd = _open_pinned_log()
                if fd is not None:
                    while True:
                        tail_data = os.pread(fd, max_chunk_bytes, cur_offset)
                        if not tail_data:
                            break
                        cur_offset += len(tail_data)
                        sys.stdout.write(
                            stream_event_line({
                                "type": "chunk",
                                "offset": cur_offset - len(tail_data),
                                "next_offset": cur_offset,
                                "data_b64": base64.b64encode(tail_data).decode("ascii"),
                            }) + "\n"
                        )
                sys.stdout.write(stream_event_line({"type": "done", "state": state, "next_offset": cur_offset}) + "\n")
                sys.stdout.flush()
                return

            now_m = time.monotonic()
            if now_m >= deadline:
                sys.stdout.write(
                    stream_event_line({
                        "type": "done",
                        "state": state,
                        "next_offset": cur_offset,
                        "stream_timeout": True,
                    }) + "\n"
                )
                sys.stdout.flush()
                return
            if now_m - last_hb >= 15.0:
                sys.stdout.write(
                    stream_event_line({
                        "type": "heartbeat",
                        "status": state["status"],
                        "offset": cur_offset,
                    }) + "\n"
                )
                sys.stdout.flush()
                last_hb = now_m
            time.sleep(min(0.15, max(0.02, deadline - time.monotonic())))
    finally:
        if fd is not None:
            with suppress(OSError):
                os.close(fd)


def remote_submit(
    root: Path,
    job: Path,
    host_cfg: dict,
    request: dict,
    worker_src: str,
    trusted_path: str,
    ssh_base_env: dict,
    *,
    shared_dirs: tuple[str, ...] | list[str] = (),
) -> dict:
    if job.is_symlink() or (job / "request.json").is_symlink():
        raise ValueError(f"Unsafe run metadata: {job}")

    runs_dir = root / "runs"
    private_directory(runs_dir)

    with open_lock(root / "submit.lock") as submit_lock:
        fcntl.flock(submit_lock, fcntl.LOCK_EX)

        if job.exists():
            static_req = _static_request_fields(root, host_cfg, request)
            existing = read_json(job / "request.json")
            if _canonical_idempotency_view(existing) != _canonical_idempotency_view(static_req):
                raise ValueError(f"Run ID {job.name} already belongs to a different request")
            return dict(state_of(job, root, trusted_path), reused=True)
        if request.get("reuse_only"):
            raise ValueError(
                f"Run ID {job.name} was removed while reusing an existing run; retry sync and submit"
            )

        req_to_save = _static_request_fields(root, host_cfg, request)
        workdir = Path(remote_path(req_to_save["workdir"], "workdir"))
        if request.get("require_workdir"):
            if workdir.exists() and not workdir.is_dir():
                raise ValueError(f"Remote workdir exists and is not a directory: {workdir}")
            if not workdir.is_dir():
                raise ValueError(
                    f"No remote workspace at {workdir}. Run `remote-run sync` (or `remote-run run` without `--no-sync`) first."
                )
        if request.get("adhoc_existing_dir") and not workdir.is_dir():
            raise ValueError(f"Ad-hoc --remote-dir does not exist on host: {workdir}")
        validate_remote_workdir(root, workdir)
        check_directory_chain(workdir, "Remote workdir", trusted=not bool(request.get("adhoc_existing_dir")))

        found_marker: dict | None = None
        if req_to_save.get("project_id") and req_to_save.get("workspace_id"):
            found_marker = _read_workspace_marker(workdir)
            if found_marker is None:
                raise ValueError(f"Managed workspace {workdir} is missing ownership marker; sync it first")
            _validate_workspace_owner(workdir, found_marker, {
                "project_id": req_to_save["project_id"],
                "repo_fingerprint": req_to_save.get("repo_fingerprint", ""),
                "root_commit": req_to_save.get("root_commit", ""),
                "workspace_id": req_to_save["workspace_id"],
                "managed": True,
            })
            if found_marker.get("sync_completed") is not True:
                raise ValueError(
                    f"Managed workspace {workdir} has not completed a sync (sync_completed=false); run `remote-run sync` first"
                )
            marker_sha = _valid_sha256(found_marker.get("sync_manifest_sha256"))
            if marker_sha:
                req_to_save["sync_manifest_sha256"] = marker_sha

        sdir: Path | None = None
        if req_to_save.get("shared_dir") and req_to_save.get("project_id"):
            sdir = validate_remote_shared_dir(
                root, Path(remote_path(req_to_save["shared_dir"], "shared_dir")), req_to_save["project_id"],
            )
            sdir.mkdir(parents=True, exist_ok=True)
        if request.get("require_workdir") and shared_dirs and found_marker is not None:
            if sdir is None:
                raise ValueError("Cannot mount project shared directories without a managed shared_dir")
            reg_shares = _validated_registered_shares(found_marker.get("shared_links", {}), str(sdir))
            for raw_sh in shared_dirs:
                rel_sh = rel_path(raw_sh, "sync.shared")
                link_p = workdir / rel_sh
                target_p = sdir / rel_sh
                check_directory_chain(link_p.parent, "Project shared mount parent", trusted=True)
                check_directory_chain(target_p, "Project shared directory", trusted=True)
                if link_p.is_symlink():
                    actual_t = os.readlink(link_p)
                    if reg_shares.get(rel_sh) != actual_t or link_p.resolve() != target_p.resolve():
                        raise ValueError(f"Refusing to reuse unowned or mismatched symlink at {link_p}")
                else:
                    raise ValueError(
                        f"Shared directory {rel_sh!r} is not mounted in {workdir}; run `remote-run sync` to update mounts"
                    )

        ssh_base_path = ssh_base_env.get("PATH", "")
        effective_path, _ = resolve_path_layers(req_to_save.get("path_layers", []), ssh_base_path, workdir=workdir, strict=True)
        req_to_save["effective_path"] = effective_path
        req_to_save["trusted_path"] = trusted_path
        req_to_save["ssh_base_env"] = {
            k: v for k, v in ssh_base_env.items() if k not in SKIP_SSH_BASELINE_ENV
        }

        locks_dir = Path(req_to_save["locks_dir"]) if req_to_save["locks_dir"] else None
        live = _scan_live_runs(root, locks_dir, trusted_path=trusted_path)
        active_ws = [
            rec["run_id"] for rec in live["_records"]
            if rec["workdir"] and os.path.abspath(rec["workdir"]) == os.path.abspath(str(workdir))
        ]

        gpu_spec = req_to_save["gpu_spec"]
        if gpu_spec["mode"] != "none":
            allowed_gpus = host_cfg.get("gpus")
            indices, uuids, lock_keys, busy_info = resolve_gpu_allocation(
                gpu_spec,
                validate_gpu_indices(allowed_gpus, "host.gpus") if allowed_gpus is not None else None,
                trusted_path,
                locks_dir=locks_dir,
                by_lock=live["by_lock"],
                starting_by_lock=live["starting_by_lock"],
            )
            if busy_info is not None and req_to_save["if_busy"] == "fail":
                return {
                    **busy_info,
                    "status": "busy",
                    "host": host_cfg.get("name", ""),
                }
            req_to_save["gpus"] = indices
            req_to_save["gpu_uuids"] = uuids
            req_to_save["gpu_lock_keys"] = lock_keys
            if lock_keys and locks_dir is not None:
                req_to_save["queue_seq"] = _next_queue_seq(locks_dir)
        else:
            req_to_save["gpus"] = []
            req_to_save["gpu_uuids"] = []
            req_to_save["gpu_lock_keys"] = []

        tmux_bin = trusted_tool("tmux", trusted_path)
        bash_bin = trusted_tool("bash", trusted_path)
        if not request.get("adhoc_existing_dir") and not request.get("require_workdir") and not req_to_save.get("project_id"):
            workdir.mkdir(parents=True, exist_ok=True)
        submitted_ts = now()
        pending = Path(tempfile.mkdtemp(prefix=".pending-", dir=runs_dir))
        try:
            (pending / "artifacts").mkdir()
            write_json(pending / RUN_MARKER, {"schema_version": MARKER_VERSION, "run_id": job.name})
            write_json(pending / "request.json", req_to_save)
            write_json(pending / "state.json", {
                "run_id": job.name, "status": "queued", "waiting_for_lock": False, "submitted_at": submitted_ts,
            })
            write_private_text(pending / "worker.py", worker_src)
            pending.rename(job)
        finally:
            if pending.exists():
                shutil.rmtree(pending)
        if req_to_save["gpu_lock_keys"] and locks_dir is not None:
            _write_waiter_stub(
                locks_dir,
                job.name,
                priority=req_to_save["priority"],
                queue_seq=req_to_save["queue_seq"],
                lock_keys=req_to_save["gpu_lock_keys"],
                submitted_at=submitted_ts,
            )

        t_sess = session_name(root, job.name)
        try:
            args = [os.path.realpath(sys.executable), "-I", "-B", str(job / "worker.py"), "_worker", str(root), str(job)]
            cmd = "exec " + shlex.join(args) + " > " + shlex.quote(str(job / "run.log")) + " 2>&1"
            tmux_env = {k: v for k, v in os.environ.items() if k != "BASH_ENV"}
            tmux_env["PATH"] = trusted_path
            run_cmd(
                [tmux_bin, "new-session", "-d", "-s", t_sess, "-c", str(workdir), "--", bash_bin, "--noprofile", "--norc", "-c", cmd],
                env=tmux_env,
            )
        except Exception as error:
            _remove_waiter_stub(locks_dir, job.name)
            has_tmux = subprocess.run([tmux_bin, "has-session", "-t", "=" + t_sess], capture_output=True, timeout=5).returncode == 0
            with open_lock(job / "launch.lock") as guard:
                fcntl.flock(guard, fcntl.LOCK_EX)
                cur = read_json(job / "state.json")
                if not has_tmux and cur.get("status") not in TERMINAL and not run_process_alive(cur):
                    cur.update(status="failed", error=str(error), finished_at=now())
                    write_json(job / "state.json", cur)
            raise
        res_sub = dict(state_of(job, root, trusted_path), reused=False)
        if active_ws:
            res_sub["active_runs_warning"] = active_ws
        return res_sub


def remote_cancel(root: Path, job: Path, trusted_path: str, *, grace_sec: float = 1.5) -> dict:
    if isinstance(grace_sec, bool) or not math.isfinite(grace_sec) or not (0.0 <= grace_sec <= 60.0):
        raise ValueError("grace_sec must be a finite number between 0 and 60 seconds")
    state = state_of(job, root, trusted_path, include_blockers=False)
    if state["status"] in TERMINAL:
        return state
    pgid = None
    child_id = None
    has_child = False
    with open_lock(job / "launch.lock") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        latest = read_json(job / "state.json")
        if latest["status"] in TERMINAL:
            return state_of(job, root, trusted_path, include_blockers=False)
        write_json(job / "cancel.request", {"requested_at": now(), "grace_sec": float(grace_sec)})
        pgid = latest.get("child_pgid")
        child_id = latest.get("child_identity")
        wpid = latest.get("worker_pid")
        has_child = owns_process(pgid, child_id, group=True)
        if not has_child and owns_process(wpid, latest.get("worker_identity")):
            with suppress(ProcessLookupError):
                os.kill(wpid, signal.SIGTERM)
    if has_child:
        kill_pgid(pgid, child_id, grace_sec=float(grace_sec), kill_wait_sec=5.0)
    tmux_bin = shutil.which("tmux", path=trusted_path)
    if tmux_bin:
        subprocess.run(
            [tmux_bin, "kill-session", "-t", "=" + session_name(root, job.name)],
            capture_output=True, check=False, timeout=5,
        )
    deadline = time.monotonic() + 8.0
    while time.monotonic() < deadline:
        latest = read_json(job / "state.json")
        if latest["status"] in TERMINAL or not run_process_alive(latest):
            break
        time.sleep(0.05)
    if latest["status"] not in TERMINAL and not run_process_alive(latest):
        with open_lock(job / "launch.lock") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            latest = read_json(job / "state.json")
            if latest["status"] not in TERMINAL and not run_process_alive(latest):
                latest.update(status="cancelled", waiting_for_lock=False, finished_at=now())
                latest.pop("held_gpu_locks", None)
                write_json(job / "state.json", latest)
    final_st = state_of(job, root, trusted_path, include_blockers=False)
    if final_st["status"] in TERMINAL:
        with suppress(ValueError, OSError):
            req_c = read_json(job / "request.json")
            if isinstance(req_c, dict):
                _remove_waiter_stub(_resolved_locks_dir(req_c), job.name)
    out = {**final_st, "cancellation_requested": True}
    if final_st["status"] not in TERMINAL:
        out["status"] = "cancelling"
        out["cancelling"] = True
    return out


def list_runs(root: Path, payload: dict, trusted_path: str) -> dict:
    runs_dir = root / "runs"
    items: list[dict] = []
    proj_filter = payload.get("project_id") or ""
    limit = int(payload.get("limit", 20))
    if runs_dir.is_dir():
        sortable: list[tuple[float, Path]] = []
        for c in runs_dir.iterdir():
            if c.name.startswith(".pending-"):
                continue
            try:
                if c.is_symlink() or not c.is_dir():
                    continue
                sortable.append((c.stat().st_mtime, c))
            except OSError:
                continue
        sortable.sort(key=lambda pair: pair[0], reverse=True)
        for _, child in sortable:
            st_p = child / "state.json"
            req_p = child / "request.json"
            if st_p.is_symlink() or req_p.is_symlink() or not st_p.is_file() or not req_p.is_file():
                continue
            try:
                st = state_of(child, root, trusted_path, include_blockers=False)
            except (ValueError, KeyError, OSError) as exc:
                if not proj_filter:
                    items.append({"run_id": child.name, "status": "corrupt", "error": str(exc)})
                continue
            if proj_filter and st.get("project_id") != proj_filter:
                continue
            items.append(st)
            if len(items) >= limit:
                break
    items.sort(key=lambda r: r.get("submitted_at", ""), reverse=True)
    shown = items[:limit]
    if any(r.get("status") == "queued" for r in shown):
        live_rows = {
            row["run_id"]: row
            for row in _scan_live_runs(root, trusted_path=trusted_path, limit=max(limit, 200))["active_run_details"]
        }
        for r in shown:
            if r.get("status") == "queued":
                live = live_rows.get(r["run_id"])
                if live:
                    if live.get("blocked_by_runs"):
                        r["blocked_by_runs"] = live["blocked_by_runs"]
                    if live.get("queue_position"):
                        r["queue_position"] = live["queue_position"]
    compact_rows: list[dict] = []
    for r in shown:
        if r.get("status") == "corrupt":
            compact_rows.append(r)
            continue
        row: dict = {
            "run_id": r["run_id"],
            "status": r["status"],
            "host": r.get("host", ""),
            "project_id": r.get("project_id", ""),
            "workspace_id": r.get("workspace_id", ""),
            "gpus": r.get("gpus", []),
            "submitted_at": r.get("submitted_at", ""),
        }
        for key in (
            "label", "cmd_preview", "project_label", "git_branch", "git_commit",
            "sync_manifest_sha256", "started_at", "finished_at", "error",
            "timeout_sec", "blocked_by_runs", "queue_position",
        ):
            val = r.get(key)
            if val:
                row[key] = val
        if r.get("priority"):
            row["priority"] = r["priority"]
        for key in ("elapsed_sec", "queued_sec", "exit_code"):
            if r.get(key) is not None:
                row[key] = r[key]
        if r.get("git_dirty"):
            row["git_dirty"] = True
        if r.get("waiting_for_lock"):
            row["waiting_for_lock"] = True
        compact_rows.append(row)
    return {"runs": compact_rows}
