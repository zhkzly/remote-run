"""Remote run state inspection, lock-holder attribution, submit/wait/cancel, and run listing."""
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
    RUN_MARKER,
    SCHEMA_VERSION,
    SKIP_SESSION_PREFIXES,
    SKIP_SSH_BASELINE_ENV,
    TERMINAL,
    _compile_log_filter,
    _has_other_pgid_members,
    _is_proc_entry_live,
    _read_proc_stat_fields,
    _valid_sha256,
    check_directory_chain,
    check_env_map,
    clean_label,
    command_preview,
    expand_remote_path,
    identifier,
    join_remote_path,
    kill_pgid,
    now,
    open_lock,
    owns_process,
    private_directory,
    read_json,
    read_log_slice,
    rel_path,
    remote_path,
    run_cmd,
    run_process_alive,
    session_name,
    stream_event_line,
    trusted_tool,
    validate_gpu_indices,
    worker_process_alive,
    write_json,
    write_private_text,
)
from remote_run_local.worker.gpu import resolve_gpu_allocation
from remote_run_local.worker.workspace import (
    _read_workspace_marker,
    _validate_workspace_owner,
    _validated_registered_shares,
    active_runs_for_workdir,
    validate_locks_dir,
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
    age = (cur - sub_dt).total_seconds()
    return 0.0 <= age < 5.0


def _clean_display_str(value: object, max_len: int = 64) -> str:
    if not isinstance(value, str):
        return ""
    cleaned = "".join(ch for ch in value if 32 <= ord(ch) != 127).strip()
    return cleaned[:max_len]


def _valid_gpu_list(raw: object) -> list[int]:
    if not isinstance(raw, list):
        return []
    return [x for x in raw if type(x) is int and x >= 0]


def _valid_lock_key_list(raw: object) -> list[str]:
    if not isinstance(raw, list) or not all(isinstance(s, str) and s for s in raw):
        return []
    return list(raw)


def _valid_lock_keys(raw) -> set[str]:
    return set(_valid_lock_key_list(raw))


def _resolved_locks_dir(req: dict) -> Path | None:
    raw = req.get("locks_dir")
    if not isinstance(raw, str) or not raw:
        return None
    try:
        return Path(expand_remote_path(raw, "locks_dir")).resolve()
    except (ValueError, OSError, RuntimeError):
        return None


def _effective_held_gpu_locks(st: dict, req: dict | None = None, *, worker_alive: bool | None = None) -> set[str]:
    """Return GPU lock keys actually held by a live worker process."""
    if worker_alive is None:
        worker_alive = worker_process_alive(st)
    if not worker_alive:
        return set()
    raw_held = st.get("held_gpu_locks")
    if "held_gpu_locks" in st and raw_held is not None:
        return _valid_lock_keys(raw_held)
    return set()


def _next_unheld_lock_key(req: dict, state: dict | None = None) -> str | None:
    """Return the next lock key in acquisition order that the waiter has not yet acquired."""
    wanted = _valid_lock_key_list(req.get("gpu_lock_keys"))
    if not wanted:
        return None
    held = _valid_lock_keys(state.get("held_gpu_locks")) if isinstance(state, dict) else set()
    for key in wanted:
        if key not in held:
            return key
    return None


def _count_pgid_procs(pgids: set[int]) -> dict[int, int]:
    """Single /proc pass counting live non-zombie processes for verified PGIDs."""
    if not pgids or not os.path.isdir("/proc"):
        return {}
    targets = {str(pg): pg for pg in pgids if type(pg) is int and pg > 0}
    if not targets:
        return {}
    counts: dict[int, int] = {}
    try:
        with os.scandir("/proc") as entries:
            for entry in entries:
                if not entry.name.isdigit():
                    continue
                try:
                    entry_p = Path(entry.path)
                    fields = _read_proc_stat_fields(entry_p / "stat")
                    if len(fields) < 3:
                        continue
                    pg = targets.get(fields[2])
                    if pg is None:
                        continue
                    if _is_proc_entry_live(entry_p, fields):
                        counts[pg] = counts.get(pg, 0) + 1
                except (OSError, IndexError, UnicodeError):
                    continue
    except OSError:
        return {}
    return counts


def _verified_running_pgid(state: dict) -> int | None:
    if state.get("status") != "running":
        return None
    pgid = state.get("child_pgid")
    if type(pgid) is not int or pgid <= 0:
        return None
    if owns_process(pgid, state.get("child_identity"), group=True):
        return pgid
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
    """Build a fresh allowlisted summary dict (never leaking argv/shell/env/cwd/paths)."""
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


def _scan_live_runs(
    root: Path,
    locks_dir: Path | None = None,
    *,
    trusted_path: str = "",
    limit: int = 20,
) -> dict:
    """Single-pass read-only scan of root/runs for totals, lock ownership, and bounded display rows."""
    empty = {
        "active_runs": 0,
        "by_lock": {},
        "starting_by_lock": {},
        "active_gpu_runs": [],
        "active_run_details": [],
        "active_runs_truncated": False,
    }
    try:
        runs_dir = root / "runs"
        if runs_dir.is_symlink() or not runs_dir.is_dir():
            return empty
        children = sorted(runs_dir.iterdir(), key=lambda p: p.name)
    except OSError:
        return empty

    target_locks: Path | None = None
    if locks_dir is not None:
        try:
            target_locks = locks_dir.resolve()
        except (ValueError, OSError, RuntimeError):
            target_locks = None

    now_dt = datetime.now(timezone.utc)
    active_runs = 0
    by_lock: dict[str, list[str]] = {}
    starting_by_lock: dict[str, list[str]] = {}
    active_gpu_runs: list[str] = []
    holders_by_dir_and_key: dict[tuple[Path, str], list[str]] = {}
    records: list[dict] = []
    tmux_bin: str | None = None
    tmux_checked = False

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

        # Count every live CPU/GPU run under root/runs even if request.json is missing/corrupt/symlinked.
        active_runs += 1

        req: dict | None = None
        req_p = child / "request.json"
        try:
            if not req_p.is_symlink() and req_p.is_file():
                raw_req = read_json(req_p)
                if isinstance(raw_req, dict):
                    req = raw_req
        except (ValueError, KeyError, TypeError, OverflowError, RuntimeError, OSError):
            req = None

        run_locks_dir = _resolved_locks_dir(req) if req is not None else None
        held_locks = _effective_held_gpu_locks(st, req, worker_alive=worker_alive)
        if held_locks and run_locks_dir is not None:
            sorted_held = sorted(held_locks)
            for lk in sorted_held:
                holders_by_dir_and_key.setdefault((run_locks_dir, lk), []).append(child.name)
            if target_locks is not None and run_locks_dir == target_locks:
                active_gpu_runs.append(child.name)
                for lk in sorted_held:
                    by_lock.setdefault(lk, []).append(child.name)

        waiting = (status == "queued" and bool(st.get("waiting_for_lock")))
        next_key = _next_unheld_lock_key(req, st) if (waiting and req is not None) else None
        req_lock_keys = _valid_lock_key_list(req.get("gpu_lock_keys")) if req is not None else []
        if not worker_alive and status == "queued" and req_lock_keys and target_locks is not None and run_locks_dir == target_locks:
            for lk in sorted(set(req_lock_keys)):
                starting_by_lock.setdefault(lk, []).append(child.name)
        gpus = _valid_gpu_list(req.get("gpus")) if req is not None else []
        sub_dt = _parse_iso_utc(st.get("submitted_at"))

        row = _project_run_summary_row(
            run_id=child.name,
            status=status,
            project_id=_clean_display_str(req.get("project_id"), 64) if req is not None else "",
            project_label=_clean_display_str(req.get("project_label"), 64) if req is not None else "",
            workspace_id=_clean_display_str(req.get("workspace_id"), 64) if req is not None else "",
            git_branch=_clean_display_str(req.get("git_branch"), 80) if req is not None else "",
            gpus=gpus,
            started_at=st.get("started_at"),
            submitted_at=st.get("submitted_at"),
            now_dt=now_dt,
            label=_clean_display_str(req.get("label"), 64) if req is not None else "",
        )
        if waiting:
            row["waiting_for_lock"] = True

        records.append({
            "row": row,
            "run_id": child.name,
            "status": status,
            "waiting": waiting,
            "held": bool(held_locks),
            "gpu_intent": bool(held_locks or waiting or gpus or req_lock_keys),
            "locks_dir": run_locks_dir,
            "next_key": next_key,
            "pgid": _verified_running_pgid(st),
            "sub_sort": (sub_dt is None, sub_dt.timestamp() if sub_dt is not None else 0.0),
        })

    for rec in records:
        if rec["waiting"] and rec["locks_dir"] is not None and rec["next_key"]:
            blockers = [
                rid for rid in holders_by_dir_and_key.get((rec["locks_dir"], rec["next_key"]), [])
                if rid != rec["run_id"]
            ]
            if blockers:
                rec["row"]["blocked_by_runs"] = blockers

    records.sort(
        key=lambda rec: (
            not rec["held"],
            not rec["gpu_intent"],
            rec["status"] != "running",
            rec["sub_sort"],
            rec["run_id"],
        )
    )
    top_records = records[:limit]
    target_pgids = {rec["pgid"] for rec in top_records if rec["pgid"] is not None}
    if target_pgids:
        pgid_counts = _count_pgid_procs(target_pgids)
        for rec in top_records:
            pg = rec["pgid"]
            if pg is not None:
                cnt = pgid_counts.get(pg, 0)
                if cnt > 0:
                    rec["row"]["child_procs"] = cnt
    return {
        "active_runs": active_runs,
        "by_lock": by_lock,
        "starting_by_lock": starting_by_lock,
        "active_gpu_runs": active_gpu_runs,
        "active_run_details": [rec["row"] for rec in top_records],
        "active_runs_truncated": len(records) > limit,
    }


def count_active_runs(root: Path) -> int:
    """Count live non-terminal remote-run jobs (running or queued, CPU or GPU) under root/runs."""
    return _scan_live_runs(root)["active_runs"]


def queue_holder_runs(root: Path, job: Path, req: dict, state: dict | None = None) -> list[str]:
    try:
        next_key = _next_unheld_lock_key(req, state)
        target_locks = _resolved_locks_dir(req)
        if not next_key or target_locks is None:
            return []
        runs_dir = root / "runs"
        if runs_dir.is_symlink() or not runs_dir.is_dir():
            return []
        children = sorted(runs_dir.iterdir(), key=lambda p: p.name)
    except OSError:
        return []
    holders: list[str] = []
    for child in children:
        if child.name == job.name or child.name.startswith(".pending-"):
            continue
        try:
            if child.is_symlink() or not child.is_dir():
                continue
            st_p = child / "state.json"
            if st_p.is_symlink() or not st_p.is_file():
                continue
            other_st = read_json(st_p)
            if not isinstance(other_st, dict):
                continue
            status = other_st.get("status")
            if not isinstance(status, str) or status in TERMINAL:
                continue
            if not worker_process_alive(other_st):
                continue
            req_p = child / "request.json"
            if req_p.is_symlink() or not req_p.is_file():
                continue
            other_req = read_json(req_p)
            if not isinstance(other_req, dict):
                continue
            other_locks = _resolved_locks_dir(other_req)
            if other_locks is None or other_locks != target_locks:
                continue
            held = _effective_held_gpu_locks(other_st, other_req, worker_alive=True)
            if next_key in held:
                holders.append(child.name)
        except (ValueError, KeyError, TypeError, OverflowError, RuntimeError, OSError):
            continue
    return holders


def _blocker_summary_row(root: Path, run_id: str, now_dt: datetime) -> dict | None:
    if (
        not isinstance(run_id, str)
        or not run_id
        or "/" in run_id
        or "\\" in run_id
        or run_id in (".", "..")
        or run_id.startswith(".pending-")
    ):
        return None
    child = root / "runs" / run_id
    try:
        if child.is_symlink() or not child.is_dir():
            return None
        st_p = child / "state.json"
        if st_p.is_symlink() or not st_p.is_file():
            return None
        st = read_json(st_p)
        if not isinstance(st, dict) or not isinstance(st.get("status"), str):
            return None
        req: dict = {}
        req_p = child / "request.json"
        if not req_p.is_symlink() and req_p.is_file():
            raw_req = read_json(req_p)
            if isinstance(raw_req, dict):
                req = raw_req
    except (ValueError, KeyError, TypeError, OverflowError, RuntimeError, OSError):
        return None
    return _project_run_summary_row(
        run_id=run_id,
        status=st["status"],
        project_id=_clean_display_str(req.get("project_id"), 64),
        project_label=_clean_display_str(req.get("project_label"), 64),
        workspace_id=_clean_display_str(req.get("workspace_id"), 64),
        git_branch=_clean_display_str(req.get("git_branch"), 80),
        gpus=_valid_gpu_list(req.get("gpus")),
        started_at=st.get("started_at"),
        submitted_at=st.get("submitted_at"),
        now_dt=now_dt,
        label=_clean_display_str(req.get("label"), 64),
    )


def _attach_blocker_info(root: Path, job: Path, req: dict, out: dict) -> None:
    if out.get("status") == "queued" and out.get("waiting_for_lock"):
        holders = queue_holder_runs(root, job, req, state=out)
        if holders:
            out["blocked_by_runs"] = holders
            now_dt = datetime.now(timezone.utc)
            details = [d for rid in holders if (d := _blocker_summary_row(root, rid, now_dt)) is not None]
            if details:
                out["blocked_by_details"] = details


def state_of(
    job: Path,
    root: Path,
    trusted_path: str,
    *,
    include_blockers: bool = True,
    include_child_procs: bool = False,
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
    if queued_sec is not None:
        out["queued_sec"] = queued_sec
    if include_blockers:
        _attach_blocker_info(root, job, req, out)
    if include_child_procs:
        pgid = _verified_running_pgid(out)
        if pgid is not None:
            cnt = _count_pgid_procs({pgid}).get(pgid, 0)
            if cnt > 0:
                out["child_procs"] = cnt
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
    raw_log: bool = False,
    wake_on_output: bool = False,
    binary_log: bool = False,
    return_on_lock_wait_sec: float | None = None,
    log_grep: str = "",
    log_exclude: str = "",
) -> dict:
    if log_grep or log_exclude:
        _compile_log_filter(log_grep, "log_grep")
        _compile_log_filter(log_exclude, "log_exclude")
        if raw_log or binary_log:
            raise ValueError("log_grep/log_exclude cannot be combined with raw_log or binary mode")
        if offset is not None:
            raise ValueError("log_grep/log_exclude cannot be combined with offset")
    deadline = time.monotonic() + wait_sec
    log_path = job / "run.log"
    state = state_of(job, root, trusted_path, include_blockers=False, include_child_procs=False)
    lock_wait_since = (
        time.monotonic()
        if (state.get("status") == "queued" and state.get("waiting_for_lock"))
        else None
    )
    poll_step = 0
    backoff_steps = (0.05, 0.1, 0.15) if wake_on_output else (0.05, 0.1, 0.25, 0.5)
    while state["status"] not in TERMINAL and time.monotonic() < deadline:
        if return_on_lock_wait_sec is not None and lock_wait_since is not None:
            if (time.monotonic() - lock_wait_since) >= return_on_lock_wait_sec:
                break
        if wake_on_output and offset is not None and log_path.is_file() and log_path.stat().st_size > offset:
            break
        interval = backoff_steps[min(poll_step, len(backoff_steps) - 1)]
        poll_step += 1
        remaining = deadline - time.monotonic()
        if lock_wait_since is not None and return_on_lock_wait_sec is not None:
            remaining = min(remaining, max(0.0, return_on_lock_wait_sec - (time.monotonic() - lock_wait_since)))
        if remaining <= 0:
            break
        time.sleep(min(interval, max(0.02, remaining)))
        state = state_of(job, root, trusted_path, include_blockers=False, include_child_procs=False)
        if state.get("status") == "queued" and state.get("waiting_for_lock"):
            if lock_wait_since is None:
                lock_wait_since = time.monotonic()
        else:
            lock_wait_since = None
    if state.get("status") == "queued" and state.get("waiting_for_lock"):
        req_p = job / "request.json"
        if not req_p.is_symlink() and req_p.is_file():
            try:
                raw_req = read_json(req_p)
                if isinstance(raw_req, dict):
                    _attach_blocker_info(root, job, raw_req, state)
            except (ValueError, KeyError, TypeError, OverflowError, RuntimeError, OSError):
                pass
    elif state.get("status") == "running":
        pgid = _verified_running_pgid(state)
        if pgid is not None:
            cnt = _count_pgid_procs({pgid}).get(pgid, 0)
            if cnt > 0:
                state["child_procs"] = cnt
    want_log = (
        state["status"] in TERMINAL
        if include_log == "terminal"
        else bool(include_log)
    )
    if want_log:
        state["log"] = read_log_slice(
            log_path,
            offset=offset,
            tail_bytes=tail_bytes,
            raw_log=raw_log,
            binary=binary_log,
            active=state["status"] not in TERMINAL,
            log_grep=log_grep,
            log_exclude=log_exclude,
        )
    return state


def _static_request_fields(host_cfg: dict, request: dict) -> dict:
    """Normalize deterministic request fields WITHOUT invoking live nvidia-smi or PATH resolution."""
    req = dict(request)
    req.pop("require_workdir", None)
    req.pop("reuse_only", None)
    raw_if_busy = req.get("if_busy")
    if raw_if_busy is None or raw_if_busy == "queue":
        req.pop("if_busy", None)
    elif raw_if_busy == "fail":
        req["if_busy"] = "fail"
    else:
        raise ValueError(f"Invalid if_busy {raw_if_busy!r}; expected 'queue' or 'fail'")
    raw_timeout = req.get("timeout_sec")
    if raw_timeout is None:
        req.pop("timeout_sec", None)
    elif isinstance(raw_timeout, bool) or not isinstance(raw_timeout, (int, float)) or not math.isfinite(raw_timeout) or raw_timeout <= 0:
        raise ValueError(f"timeout_sec must be a finite positive number of seconds, got {raw_timeout!r}")
    else:
        req["timeout_sec"] = float(raw_timeout)
    gpu_cfg = host_cfg.get("gpu") or {}
    req["gpu_managed"] = bool(gpu_cfg)
    req["gpus"] = validate_gpu_indices(req.get("gpus", []), "gpus")
    if gpu_cfg:
        locks_raw = gpu_cfg.get("locks_dir") or join_remote_path(host_cfg["root"], "locks")
        req["locks_dir"] = expand_remote_path(locks_raw, "gpu.locks_dir")
    else:
        req["locks_dir"] = ""
    if req.get("shared_dir"):
        req["shared_dir"] = expand_remote_path(req["shared_dir"], "shared_dir")
    req["workdir"] = expand_remote_path(req["workdir"], "workdir")
    req.pop("session", None)
    req.pop("session_key", None)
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


def normalize_request(root: Path, host_cfg: dict, request: dict, trusted_path: str, ssh_base_env: dict) -> dict:
    req = _static_request_fields(host_cfg, request)
    gpu_cfg = host_cfg.get("gpu") or {}
    configured_devices = validate_gpu_indices(gpu_cfg.get("devices", []), "host.gpu.devices") if gpu_cfg else []
    if req["gpus"]:
        indices, uuids, lock_keys = resolve_gpu_allocation(req["gpus"], configured_devices, trusted_path)
        req["gpus"] = indices
        req["gpu_uuids"] = uuids
        req["gpu_lock_keys"] = lock_keys
    else:
        req["gpu_uuids"] = []
        req["gpu_lock_keys"] = []

    workdir = Path(req["workdir"])
    ssh_base_path = ssh_base_env.get("PATH", "")
    from remote_run_local.worker.probe import resolve_path_layers
    effective_path, _ = resolve_path_layers(req.get("path_layers", []), ssh_base_path, workdir=workdir, strict=True)
    req["effective_path"] = effective_path
    req["trusted_path"] = trusted_path
    req["ssh_base_env"] = {
        k: v for k, v in ssh_base_env.items()
        if k not in SKIP_SSH_BASELINE_ENV and not k.startswith(SKIP_SESSION_PREFIXES)
    }
    return req


def _canonical_idempotency_view(req: dict) -> dict:
    """Compare semantic request fields without transient SSH baseline, retry flags, or resolved UUID churn."""
    drop = {
        "ssh_base_env", "trusted_path", "effective_path", "gpu_uuids", "gpu_lock_keys",
        "reuse_only", "project_label", "sync_manifest_sha256", "cmd_preview",
        "session", "session_key",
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
    """Single-connection framed log streamer emitting chunk/heartbeat/done events over stdout."""
    if isinstance(offset, bool) or not isinstance(offset, int) or offset < 0:
        raise ValueError("offset must be a non-negative integer")
    if isinstance(max_chunk_bytes, bool) or not isinstance(max_chunk_bytes, int) or not (1024 <= max_chunk_bytes <= 262144):
        raise ValueError("max_chunk_bytes must be between 1024 and 262144")
    if isinstance(max_duration_sec, bool) or not isinstance(max_duration_sec, (int, float)) or not math.isfinite(max_duration_sec) or max_duration_sec <= 0:
        raise ValueError("max_duration_sec must be a finite positive number")
    log_path = job / "run.log"
    state = state_of(job, root, trusted_path, include_blockers=False, include_child_procs=False)
    cur_offset = offset
    deadline = time.monotonic() + float(max_duration_sec)
    last_emit = time.monotonic()
    backoff_steps = (0.05, 0.08, 0.12, 0.15)
    poll_idx = 0

    def emit(ev: dict) -> None:
        nonlocal last_emit
        print(stream_event_line(ev), flush=True)
        last_emit = time.monotonic()

    def drain_file() -> bool:
        nonlocal cur_offset
        emitted = False
        try:
            fd = os.open(log_path, os.O_RDONLY | os.O_NOFOLLOW | getattr(os, "O_NONBLOCK", 0))
        except OSError:
            return False
        fh = None
        try:
            st_info = os.fstat(fd)
            if (
                not stat.S_ISREG(st_info.st_mode)
                or st_info.st_uid != os.geteuid()
                or (st_info.st_mode & 0o002)
                or st_info.st_nlink != 1
            ):
                return False
            fh = os.fdopen(fd, "rb")
            fd = -1
            fh.seek(cur_offset)
            while True:
                chunk = fh.read(max_chunk_bytes)
                if not chunk:
                    break
                nxt = cur_offset + len(chunk)
                emit({
                    "event": "chunk",
                    "offset": cur_offset,
                    "next_offset": nxt,
                    "data": base64.b64encode(chunk).decode("ascii"),
                })
                cur_offset = nxt
                emitted = True
        except OSError:
            return emitted
        finally:
            if fh is not None:
                fh.close()
            elif fd >= 0:
                os.close(fd)
        return emitted

    while True:
        got = drain_file()
        if state["status"] in TERMINAL:
            drain_file()
            final_st = state_of(job, root, trusted_path, include_blockers=False, include_child_procs=False)
            emit({"event": "done", "state": final_st, "log_bytes": cur_offset})
            return
        now_m = time.monotonic()
        if now_m >= deadline:
            emit({"event": "timeout", "state": state, "offset": cur_offset})
            return
        if got:
            poll_idx = 0
        else:
            if (now_m - last_emit) >= 15.0:
                emit({"event": "heartbeat", "status": state["status"], "offset": cur_offset})
            step = backoff_steps[min(poll_idx, len(backoff_steps) - 1)]
            poll_idx += 1
            time.sleep(min(step, max(0.02, deadline - time.monotonic())))
        state = state_of(job, root, trusted_path, include_blockers=False, include_child_procs=False)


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
    # Check idempotency against saved request BEFORE live GPU/PATH probes so retries succeed even if env changed.
    if job.exists():
        static_req = _static_request_fields(host_cfg, request)
        existing = read_json(job / "request.json")
        if _canonical_idempotency_view(existing) != _canonical_idempotency_view(static_req):
            raise ValueError(f"Run ID {job.name} already belongs to a different request")
        return dict(state_of(job, root, trusted_path), reused=True)
    if request.get("reuse_only"):
        raise ValueError(
            f"Run ID {job.name} was removed while reusing an existing run; retry sync and submit"
        )

    req_to_save = normalize_request(root, host_cfg, request, trusted_path, ssh_base_env)
    workdir = Path(remote_path(req_to_save["workdir"], "workdir"))
    if request.get("require_workdir"):
        if workdir.exists() and not workdir.is_dir():
            raise ValueError(f"Remote workdir exists and is not a directory: {workdir}")
        if not workdir.is_dir():
            raise ValueError(
                f"No remote workspace at {workdir}. Sync it first, or run an ad-hoc command without a workspace "
                "(CLI: --no-project --no-sync; defaults safely to "
                "<root>/adhoc — omit remote_dir unless targeting a specific subdirectory, never '/' or $HOME)."
            )
    if request.get("adhoc_existing_dir") and not workdir.is_dir():
        raise ValueError(f"Ad-hoc --remote-dir does not exist on host: {workdir}")
    validate_remote_workdir(root, workdir)
    check_directory_chain(workdir, "Remote workdir", trusted=not bool(request.get("adhoc_existing_dir")))
    found_marker: dict | None = None
    if req_to_save.get("project_id") and req_to_save.get("workspace_id"):
        # Managed project workspace MUST already own a valid matching marker with sync_completed=True.
        found_marker = _read_workspace_marker(workdir)
        if found_marker is None:
            raise ValueError(f"Managed workspace {workdir} is missing ownership marker; sync it first")
        _validate_workspace_owner(workdir, found_marker, {
            "project_id": req_to_save["project_id"],
            "workspace_id": req_to_save["workspace_id"],
            "root_commit": req_to_save.get("root_commit", ""),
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
            rel_sh = rel_path(raw_sh, "workspace.shared")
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
    if req_to_save["locks_dir"]:
        validate_locks_dir(root, Path(req_to_save["locks_dir"]), workdir)

    active_runs_warn: list[str] = []
    if request.get("require_workdir") and req_to_save.get("project_id"):
        active_runs_warn = active_runs_for_workdir(root, str(workdir), trusted_path)

    tmux_bin = trusted_tool("tmux", trusted_path)
    bash_bin = trusted_tool("bash", trusted_path)
    if not request.get("adhoc_existing_dir") and not request.get("require_workdir") and not req_to_save.get("project_id"):
        workdir.mkdir(parents=True, exist_ok=True)
    runs_dir = root / "runs"
    private_directory(runs_dir)
    pending = Path(tempfile.mkdtemp(prefix=".pending-", dir=runs_dir))
    try:
        (pending / "artifacts").mkdir()
        write_json(pending / RUN_MARKER, {"schema_version": SCHEMA_VERSION, "run_id": job.name})
        write_json(pending / "request.json", req_to_save)
        write_json(pending / "state.json", {
            "run_id": job.name, "status": "queued", "waiting_for_lock": False, "submitted_at": now(),
        })
        write_private_text(pending / "worker.py", worker_src)
        pending.rename(job)
    finally:
        if pending.exists():
            shutil.rmtree(pending)
    t_sess = session_name(root, job.name)
    try:
        # Use isolated Python (-I -B) and trusted bash (--noprofile --norc) with BASH_ENV unset.
        args = [os.path.realpath(sys.executable), "-I", "-B", str(job / "worker.py"), "_worker", str(root), str(job)]
        cmd = "exec " + shlex.join(args) + " > " + shlex.quote(str(job / "run.log")) + " 2>&1"
        tmux_env = {k: v for k, v in os.environ.items() if k != "BASH_ENV"}
        tmux_env["PATH"] = trusted_path
        run_cmd(
            [tmux_bin, "new-session", "-d", "-s", t_sess, "-c", str(workdir), "--", bash_bin, "--noprofile", "--norc", "-c", cmd],
            env=tmux_env,
        )
    except Exception as error:
        # Reconcile before marking failed: if tmux/worker actually started despite error/timeout, do NOT overwrite!
        has_tmux = subprocess.run([tmux_bin, "has-session", "-t", "=" + t_sess], capture_output=True, timeout=5).returncode == 0
        with open_lock(job / "launch.lock") as guard:
            fcntl.flock(guard, fcntl.LOCK_EX)
            cur = read_json(job / "state.json")
            if not has_tmux and cur.get("status") not in TERMINAL and not run_process_alive(cur):
                cur.update(status="failed", error=str(error), finished_at=now())
                write_json(job / "state.json", cur)
        raise
    res_sub = dict(state_of(job, root, trusted_path), reused=False)
    if active_runs_warn:
        res_sub["active_runs_warning"] = active_runs_warn
    return res_sub


def _kill_pinned_pgid(pgid: int, leader_pid: int, *, include_leader: bool = False) -> bool:
    """Signal a process group whose leader is still un-reaped (PID/PGID cannot be reused)."""
    exclude = -1 if include_leader else leader_pid
    with suppress(ProcessLookupError):
        os.killpg(pgid, signal.SIGTERM)
    deadline = time.monotonic() + 1.5
    while time.monotonic() < deadline and _has_other_pgid_members(pgid, exclude):
        time.sleep(0.05)
    if _has_other_pgid_members(pgid, exclude):
        with suppress(ProcessLookupError):
            os.killpg(pgid, signal.SIGKILL)
        kill_deadline = time.monotonic() + 1.5
        while time.monotonic() < kill_deadline and _has_other_pgid_members(pgid, exclude):
            time.sleep(0.05)
    return not _has_other_pgid_members(pgid, exclude)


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
    out = {**final_st, "cancellation_requested": True}
    if final_st["status"] not in TERMINAL:
        out["cancelling"] = True
    return out


def list_runs(root: Path, payload: dict, trusted_path: str) -> dict:
    """Read-only bounded compact listing of runs under root/runs."""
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
    if any(r.get("status") == "queued" and r.get("waiting_for_lock") for r in shown):
        live_rows = {
            row["run_id"]: row
            for row in _scan_live_runs(root, trusted_path=trusted_path, limit=max(limit, 200))["active_run_details"]
        }
        for r in shown:
            if r.get("status") == "queued" and r.get("waiting_for_lock"):
                live = live_rows.get(r["run_id"])
                if live and live.get("blocked_by_runs"):
                    r["blocked_by_runs"] = live["blocked_by_runs"]
    list_pgids = {pg for r in shown if (pg := _verified_running_pgid(r)) is not None}
    if list_pgids:
        pgid_counts = _count_pgid_procs(list_pgids)
        for r in shown:
            pg = _verified_running_pgid(r)
            if pg is not None:
                cnt = pgid_counts.get(pg, 0)
                if cnt > 0:
                    r["child_procs"] = cnt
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
            "timeout_sec", "blocked_by_runs", "child_procs",
        ):
            val = r.get(key)
            if val:
                row[key] = val
        for key in ("elapsed_sec", "queued_sec", "exit_code"):
            if r.get(key) is not None:
                row[key] = r[key]
        if r.get("git_dirty"):
            row["git_dirty"] = True
        if r.get("waiting_for_lock"):
            row["waiting_for_lock"] = True
        compact_rows.append(row)
    return {"runs": compact_rows}
