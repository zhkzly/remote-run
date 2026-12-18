"""Optional NVIDIA GPU inventory, UUID lock allocation, and read-only lock probes."""
from __future__ import annotations

from contextlib import suppress
from datetime import datetime, timezone
import errno
import fcntl
import os
from pathlib import Path
import re
import shutil
import stat
import subprocess

from remote_run_local.core import run_cmd
def _parse_gpu_metric_int(raw: str) -> int | None:
    text = raw.strip()
    if not text or "n/a" in text.lower() or "not supported" in text.lower():
        return None
    m = re.search(r"([0-9]+)", text)
    return int(m.group(1)) if m else None


def query_nvidia_gpus(trusted_path: str, *, include_metrics: bool = False) -> list[dict]:
    smi = shutil.which("nvidia-smi", path=trusted_path)
    if not smi:
        raise ValueError("Host has [gpu] configured but 'nvidia-smi' was not found in trusted host PATH")
    fields = "index,uuid,name,memory.total,memory.used,memory.free,utilization.gpu" if include_metrics else "index,uuid,name,memory.total"
    try:
        raw = run_cmd([smi, f"--query-gpu={fields}", "--format=csv,noheader"], timeout=10)
    except subprocess.TimeoutExpired as exc:
        raise RuntimeError("nvidia-smi timed out after 10s") from exc
    except (RuntimeError, OSError) as exc:
        if not include_metrics:
            raise
        low = str(exc).lower()
        if any(tok in low for tok in (
            "failed to initialize nvml",
            "driver/library version mismatch",
            "couldn't communicate with the nvidia driver",
            "nvidia-smi has failed",
        )):
            raise
        try:
            raw = run_cmd([smi, "--query-gpu=index,uuid,name,memory.total", "--format=csv,noheader"], timeout=10)
        except subprocess.TimeoutExpired as exc2:
            raise RuntimeError("nvidia-smi timed out after 10s") from exc2
    gpus: list[dict] = []
    for line in raw.splitlines():
        line = line.strip()
        if not line:
            continue
        parts = [p.strip() for p in line.split(",")]
        if len(parts) >= 4 and parts[0].isdigit() and parts[1]:
            entry: dict = {
                "index": int(parts[0]),
                "uuid": parts[1],
                "name": parts[2],
                "memory_mib": _parse_gpu_metric_int(parts[3]),
            }
            if include_metrics:
                entry["memory_used_mib"] = _parse_gpu_metric_int(parts[4]) if len(parts) > 4 else None
                entry["memory_free_mib"] = _parse_gpu_metric_int(parts[5]) if len(parts) > 5 else None
                entry["utilization_gpu_pct"] = _parse_gpu_metric_int(parts[6]) if len(parts) > 6 else None
            gpus.append(entry)
        else:
            raise ValueError(f"Unexpected nvidia-smi output line: {line!r}")
    return gpus


def resolve_gpu_allocation(
    requested_indices: list[int],
    configured_devices: list[int],
    trusted_path: str,
) -> tuple[list[int], list[str], list[str]]:
    """Validate requested indices against host inventory and return (indices, uuids_in_order, sorted_lock_keys)."""
    if not requested_indices:
        return [], [], []
    if not configured_devices:
        raise ValueError("Host does not declare [gpu].devices; cannot allocate GPUs")
    for idx in requested_indices:
        if idx not in configured_devices:
            raise ValueError(
                f"Requested GPU index {idx} is not in host [gpu].devices {configured_devices}"
            )
    inventory = {g["index"]: g for g in query_nvidia_gpus(trusted_path)}
    uuids_in_order: list[str] = []
    for idx in requested_indices:
        if idx not in inventory:
            raise ValueError(
                f"Configured GPU index {idx} not reported by nvidia-smi (available: {sorted(inventory)})"
            )
        uuids_in_order.append(inventory[idx]["uuid"])
    lock_keys = sorted(
        f"gpu-{re.sub(r'[^A-Za-z0-9_.-]+', '_', u)}" for u in set(uuids_in_order)
    )
    return list(requested_indices), uuids_in_order, lock_keys


def _probe_gpu_lock_held(locks_dir: Path | None, lock_key: str) -> bool:
    """Strictly read-only non-blocking probe whether an existing exclusive GPU flock is held."""
    if locks_dir is None:
        return False
    try:
        if locks_dir.is_symlink() or not locks_dir.is_dir():
            return False
        lock_path = locks_dir / f"{lock_key}.lock"
        if lock_path.is_symlink() or not lock_path.exists():
            return False
        fd = os.open(lock_path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except OSError:
        return False
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode):
            return False
        try:
            fcntl.flock(fd, fcntl.LOCK_SH | fcntl.LOCK_NB)
        except OSError as exc:
            if exc.errno in (errno.EAGAIN, errno.EWOULDBLOCK, errno.EACCES):
                return True
            return False
        else:
            with suppress(OSError):
                fcntl.flock(fd, fcntl.LOCK_UN)
            return False
    except OSError:
        return False
    finally:
        with suppress(OSError):
            os.close(fd)


def _any_gpu_lock_held(locks_dir: Path | None) -> bool:
    """Return True if any GPU lock file in locks_dir currently has an active holder."""
    if locks_dir is None:
        return False
    try:
        if locks_dir.is_symlink() or not locks_dir.is_dir():
            return False
        for lock_path in sorted(locks_dir.glob("gpu-*.lock")):
            if not lock_path.is_symlink() and _probe_gpu_lock_held(locks_dir, lock_path.stem):
                return True
    except OSError:
        return False
    return False


def gpu_lock_key(uuid_str: str) -> str:
    return f"gpu-{re.sub(r'[^A-Za-z0-9_.-]+', '_', uuid_str)}"


def probe_gpu_locks(
    locks_dir: Path | None,
    observed: list[dict],
    *,
    by_lock: dict[str, list[str]] | None = None,
    starting_by_lock: dict[str, list[str]] | None = None,
) -> list[dict]:
    """Annotate observed GPU inventory with run-lock holders and external flock state (read-only)."""
    by_lock = by_lock or {}
    starting_by_lock = starting_by_lock or {}
    for gpu in observed:
        lock_key = gpu_lock_key(gpu["uuid"])
        gpu["locked_by_runs"] = by_lock.get(lock_key, [])
        starting = starting_by_lock.get(lock_key, [])
        if starting:
            gpu["starting_runs"] = starting
        flock_held = _probe_gpu_lock_held(locks_dir, lock_key)
        if flock_held and not gpu["locked_by_runs"] and not starting:
            gpu["locked_externally"] = True
        gpu["lock_free"] = not gpu["locked_by_runs"] and not starting and not flock_held
    return observed


def gpu_lock_holders(
    indices: list[int],
    uuids: list[str],
    by_lock: dict[str, list[str]],
    starting_by_lock: dict[str, list[str]],
    locks_dir: Path | None,
) -> tuple[list[int], list[str], bool]:
    """Return (busy_gpu_indices, holder_run_ids, locked_externally) for requested GPU UUIDs."""
    busy_gpus: list[int] = []
    holder_ids: list[str] = []
    locked_ext = False
    for idx, uuid_str in zip(indices, uuids):
        lock_key = gpu_lock_key(uuid_str)
        holders = list(by_lock.get(lock_key, []))
        for starting_run in starting_by_lock.get(lock_key, []):
            if starting_run not in holders:
                holders.append(starting_run)
        external = _probe_gpu_lock_held(locks_dir, lock_key)
        if holders or external:
            busy_gpus.append(idx)
            for run_id in holders:
                if run_id not in holder_ids:
                    holder_ids.append(run_id)
            if external and not holders:
                locked_ext = True
    return busy_gpus, holder_ids, locked_ext


def blocker_details(root: Path, holder_ids: list[str], now_dt: datetime | None = None) -> list[dict]:
    """Build allowlisted blocker summary rows for GPU lock holder run IDs."""
    if not holder_ids:
        return []
    from remote_run_local.worker.runs import _blocker_summary_row

    current = now_dt if now_dt is not None else datetime.now(timezone.utc)
    return [row for rid in holder_ids if (row := _blocker_summary_row(root, rid, current)) is not None]


def busy_gpu_response(
    root: Path,
    indices: list[int],
    uuids: list[str],
    by_lock: dict[str, list[str]],
    starting_by_lock: dict[str, list[str]],
    locks_dir: Path | None,
) -> dict | None:
    """Shared GPU-busy response for check_gpu_locks/doctor and runtime admission."""
    busy_gpus, holder_ids, locked_ext = gpu_lock_holders(indices, uuids, by_lock, starting_by_lock, locks_dir)
    if not busy_gpus:
        return None
    details = blocker_details(root, holder_ids)
    out: dict = {"busy": True, "reason": "gpu_busy", "busy_gpus": busy_gpus}
    if holder_ids:
        out["blocked_by_runs"] = holder_ids
    if details:
        out["blocked_by_details"] = details
    if locked_ext:
        out["locked_externally"] = True
    return out
