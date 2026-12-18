"""Service configuration resolution, run-host hint index, continuation hints, and error classification."""
from __future__ import annotations

from contextlib import suppress
from datetime import datetime, timezone
import fcntl
import json
import os
from pathlib import Path
import re
import shlex
import stat
import subprocess

from remote_run_local.config import default_hosts_config_path, xdg_config_root
from remote_run_local.core import open_lock, private_directory, write_private_text

_RUN_INDEX_LIMIT = 500


def _pkg():
    import remote_run_local.service as service_pkg
    return service_pkg


def resolve_config_path(explicit: str | Path | None = None) -> Path:
    if explicit is not None and str(explicit):
        return Path(explicit)
    return default_hosts_config_path()


def _canonical_config_str(cfg_path: Path) -> str:
    try:
        return str(cfg_path.expanduser().resolve())
    except OSError:
        return os.path.abspath(os.path.expanduser(str(cfg_path)))


def _record_run_host(run_id: str, host_name: str, cfg_path: Path, project_id: str = "") -> None:
    """Best-effort local hint ledger mapping run_id -> host (remote host remains authoritative)."""
    if not run_id or not host_name:
        return
    with suppress(OSError, ValueError):
        state_dir = _pkg().local_cache_dir("state")
        private_directory(state_dir)
        index_path = state_dir / "run-index.jsonl"
        cfg_str = _canonical_config_str(cfg_path)
        entry = {
            "run_id": run_id,
            "host": host_name,
            "config": cfg_str,
            "project_id": project_id,
            "recorded_at": datetime.now(timezone.utc).isoformat(),
        }
        with open_lock(state_dir / "run-index.lock") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            kept: list[str] = []
            if index_path.exists() and not index_path.is_symlink() and index_path.is_file():
                for line in index_path.read_text(encoding="utf-8", errors="replace").splitlines():
                    if not line.strip():
                        continue
                    try:
                        obj = json.loads(line)
                    except json.JSONDecodeError:
                        continue
                    if not isinstance(obj, dict):
                        continue
                    if obj.get("run_id") == run_id and obj.get("config") == cfg_str:
                        continue
                    kept.append(json.dumps(obj, ensure_ascii=False, separators=(",", ":")))
            kept.append(json.dumps(entry, ensure_ascii=False, separators=(",", ":")))
            kept = kept[-_RUN_INDEX_LIMIT:]
            write_private_text(index_path, "\n".join(kept) + "\n")


def _lookup_run_host(run_id: str, cfg_path: Path, valid_hosts: dict) -> str | None:
    """Read-only hint lookup from run-index.jsonl (never creates files or directories)."""
    if not run_id or not valid_hosts:
        return None
    with suppress(OSError, ValueError):
        state_dir = _pkg().local_cache_dir("state")
        if not private_directory(state_dir, create=False, tighten=False):
            return None
        uid = os.geteuid()
        index_path = state_dir / "run-index.jsonl"
        fd = os.open(index_path, os.O_RDONLY | os.O_NOFOLLOW | getattr(os, "O_NONBLOCK", 0))
        try:
            idx_st = os.fstat(fd)
            if not stat.S_ISREG(idx_st.st_mode) or idx_st.st_uid != uid or (idx_st.st_mode & 0o022):
                return None
        except BaseException:
            os.close(fd)
            raise
        cfg_str = _canonical_config_str(cfg_path)
        with os.fdopen(fd, "r", encoding="utf-8", errors="replace") as fh:
            lines = fh.read().splitlines()
        for line in reversed(lines):
            if not line.strip():
                continue
            try:
                obj = json.loads(line)
            except json.JSONDecodeError:
                continue
            if not isinstance(obj, dict) or obj.get("run_id") != run_id:
                continue
            if obj.get("config") != cfg_str:
                continue
            hname = obj.get("host")
            if isinstance(hname, str) and hname in valid_hosts:
                return hname
    return None


def _other_bound_hosts(resolved: dict | None, current_host: str) -> list[str]:
    if resolved is None:
        return []
    bound_hosts = (resolved.get("bindings") or {}).get("bound_hosts") or {}
    return sorted(
        h for h, info in bound_hosts.items()
        if h != current_host and info.get("in_catalog") and info.get("active", info.get("endpoint_ok"))
    )


def _annotate_active_run_details(rows: object, caller_project_id: str) -> list[dict]:
    if not isinstance(rows, list):
        return []
    out: list[dict] = []
    for item in rows:
        if not isinstance(item, dict):
            continue
        row = dict(item)
        run_pid = row.get("project_id", "")
        if caller_project_id and isinstance(run_pid, str) and run_pid:
            row["same_project"] = (run_pid == caller_project_id)
        else:
            row.pop("same_project", None)
        out.append(row)
    return out


def _clean_note_token(value: object, max_len: int = 48) -> str:
    if not isinstance(value, str):
        return ""
    return "".join(ch for ch in value if 32 <= ord(ch) != 127).strip()[:max_len]


def _format_duration_short(seconds: object) -> str:
    if isinstance(seconds, bool) or not isinstance(seconds, (int, float)) or seconds < 0:
        return ""
    sec = int(seconds)
    if sec < 60:
        return f"{sec}s"
    if sec < 3600:
        return f"{sec // 60}m"
    return f"{sec // 3600}h{(sec % 3600) // 60}m"


def _format_blocker_detail(item: dict) -> str:
    rid = _clean_note_token(item.get("run_id"), 64)
    if not rid:
        return ""
    label = _clean_note_token(item.get("project_label"), 48) or _clean_note_token(item.get("project_id"), 48)
    branch = _clean_note_token(item.get("git_branch"), 48)
    st_name = _clean_note_token(item.get("status"), 24)
    dur = _format_duration_short(item.get("elapsed_sec") if "elapsed_sec" in item else item.get("queued_sec"))
    meta_parts: list[str] = []
    if label and branch:
        meta_parts.append(f"{label}/{branch}")
    elif label:
        meta_parts.append(label)
    elif st_name:
        meta_parts.append("ad-hoc")
    if st_name and dur:
        meta_parts.append(f"{st_name} {dur}")
    elif st_name:
        meta_parts.append(st_name)
    return f"{rid} [{', '.join(meta_parts)}]" if meta_parts else rid


def _lock_holder_summary(state: dict) -> list[str]:
    details = state.get("blocked_by_details")
    holders = state.get("blocked_by_runs") or []
    formatted: list[str] = []
    if isinstance(details, list) and details:
        for item in details[:3]:
            if not isinstance(item, dict):
                continue
            entry = _format_blocker_detail(item)
            if entry:
                formatted.append(entry)
        if len(details) > 3:
            formatted.append(f"+{len(details) - 3} more")
    elif isinstance(holders, list) and holders:
        formatted = [tok for h in holders[:3] if (tok := _clean_note_token(h, 64))]
        if len(holders) > 3:
            formatted.append(f"+{len(holders) - 3} more")
    return formatted


def continuation(
    host: dict,
    run_id: str,
    config_path: Path | None = None,
    *,
    state: dict | None = None,
    other_bound_hosts: list[str] | tuple[str, ...] = (),
) -> str:
    prefix = ["remote-run"]
    if config_path is not None:
        cfg_abs = _canonical_config_str(config_path)
        if cfg_abs != _canonical_config_str(xdg_config_root() / "hosts.toml"):
            prefix.extend(["--config", cfg_abs])
    prefix.extend(["--host", host["name"]])
    status_cmd = shlex.join([*prefix, "status", run_id, "--wait", "30"])
    until_done_cmd = shlex.join([*prefix, "status", run_id, "--until-done"])
    cancel_cmd = shlex.join([*prefix, "cancel", run_id])
    base = (
        f"Check with `{status_cmd}`, wait to completion via CLI `{until_done_cmd}` "
        f"(omit --offset to return final tail; keep at most one watcher per run_id), or cancel with `{cancel_cmd}`"
    )
    if isinstance(state, dict) and state.get("status") == "queued" and state.get("waiting_for_lock"):
        holders = _lock_holder_summary(state)
        alt = (
            f" Other bound host(s) for this repo: {', '.join(other_bound_hosts)} "
            "(check availability with doctor --all / remote_doctor(all_hosts=true); cancel and re-submit there if idle and suitable)."
            if other_bound_hosts else ""
        )
        if holders:
            return f"Queued waiting for GPU lock (held by {', '.join(holders)}); starts automatically once free.{alt} {base}"
        return f"Queued waiting for GPU lock; starts automatically once free.{alt} {base}"
    return base


_PERMANENT_SSH_ERROR_MARKERS = (
    "ssh exited 1:",
    "permission denied",
    "host key verification failed",
    "remote host identification has changed",
    "bad configuration option",
    "invalid argument",
)
_TRANSIENT_SSH_ERROR_MARKERS = (
    "ssh exited 255",
    "timed out",
    "connection timed out",
    "no route to host",
    "connection reset",
    "broken pipe",
    "connection closed",
    "connection refused",
    "could not resolve",
    "temporary failure in name resolution",
    "network is unreachable",
    "control socket",
)


def _is_transient_transport_error(exc: Exception) -> bool:
    if isinstance(exc, (subprocess.TimeoutExpired, OSError)):
        return True
    if isinstance(exc, RuntimeError):
        low = str(exc).lower()
        if any(tok in low for tok in _PERMANENT_SSH_ERROR_MARKERS):
            return False
        return any(tok in low for tok in _TRANSIENT_SSH_ERROR_MARKERS)
    return False


_DOCTOR_NO_FALLBACK_MARKERS = (
    "ssh exited 255",
    "exited 255:",
    "host key verification failed",
    "remote host identification has changed",
    "bad configuration option",
    "invalid argument",
    "no route to host",
    "connection timed out",
    "connection refused",
    "could not resolve",
    "temporary failure in name resolution",
    "network is unreachable",
    "control socket",
    "exited 1: remote-run:",
)


def _doctor_fallback_eligible(exc: Exception) -> bool:
    """True only for non-transport worker bootstrap failures (never auth/255/clean worker refusal)."""
    if _is_transient_transport_error(exc):
        return False
    if isinstance(exc, (subprocess.TimeoutExpired, OSError, TimeoutError)):
        return False
    msg = str(exc).lower()
    if any(tok in msg for tok in _DOCTOR_NO_FALLBACK_MARKERS):
        return False
    if "permission denied" in msg:
        return "python3" in msg and "publickey" not in msg
    if "python 3." in msg or "syntaxerror" in msg:
        return True
    if "attributeerror" in msg and "file_digest" in msg:
        return True
    if re.search(
        r"python3[^\n]{0,160}(?:not found|command not found|no such file|is not recognized"
        r"|cannot execute|exec format error)",
        msg,
    ):
        return True
    return False
