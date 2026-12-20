"""GPU discovery (nvidia-smi + WSL2 fallback), lock attribution, and auto/explicit allocation."""
from __future__ import annotations

from contextlib import suppress
import csv
import fcntl
import os
from pathlib import Path
import re
import shutil
import stat
import subprocess

from remote_run_local.core import (
    parse_gpu_spec,
    validate_gpu_indices,
)

WSL_NVIDIA_SMI_DIR = "/usr/lib/wsl/lib"
_LOCK_KEY_SAFE_RE = re.compile(r"[^A-Za-z0-9_.-]+")


def is_wsl2() -> bool:
    try:
        rel = Path("/proc/sys/kernel/osrelease").read_text(encoding="utf-8", errors="ignore").lower()
        return "microsoft" in rel or "wsl" in rel
    except OSError:
        return False


def find_nvidia_smi(trusted_path: str) -> tuple[str | None, bool]:
    """Locate nvidia-smi on trusted_path or WSL2 fallback; returns (binary_path, used_wsl_fallback)."""
    found = shutil.which("nvidia-smi", path=trusted_path)
    if found:
        return found, False
    if is_wsl2():
        wsl_bin = Path(WSL_NVIDIA_SMI_DIR) / "nvidia-smi"
        try:
            if wsl_bin.is_file() and os.access(wsl_bin, os.X_OK):
                return str(wsl_bin), True
        except OSError:
            pass
    return None, False


def _parse_int_metric(raw: str) -> int | None:
    text = raw.strip()
    if not text or text.upper() in ("N/A", "[N/A]", "[NOT SUPPORTED]", "UNKNOWN"):
        return None
    try:
        return int(float(text))
    except ValueError:
        return None


def gpu_lock_key(gpu: dict) -> str:
    uuid = gpu.get("uuid")
    if isinstance(uuid, str) and uuid:
        return "gpu-" + _LOCK_KEY_SAFE_RE.sub("_", uuid).strip("._-")
    return f"gpu-idx-{gpu['index']}"


def query_nvidia_gpus(trusted_path: str, *, include_metrics: bool = False) -> list[dict]:
    smi, _ = find_nvidia_smi(trusted_path)
    if not smi:
        return []
    fields = (
        "index,uuid,name,memory.total,memory.used,memory.free,utilization.gpu"
        if include_metrics
        else "index,uuid,name,memory.total"
    )
    proc = subprocess.run(
        [smi, f"--query-gpu={fields}", "--format=csv,noheader,nounits"],
        capture_output=True, text=True, check=False, timeout=10,
    )
    if proc.returncode != 0:
        msg = (proc.stderr or proc.stdout or f"exit {proc.returncode}").strip()
        raise RuntimeError(f"nvidia-smi failed: {msg}")
    gpus: list[dict] = []
    for row in csv.reader(proc.stdout.splitlines()):
        if not row or not any(cell.strip() for cell in row):
            continue
        if len(row) < 4:
            continue
        idx = _parse_int_metric(row[0])
        uuid = row[1].strip()
        name = row[2].strip()
        mem_total = _parse_int_metric(row[3])
        if idx is None or idx < 0 or not uuid:
            continue
        item: dict = {
            "index": idx,
            "uuid": uuid,
            "name": name,
            "memory_mib": mem_total,
        }
        if include_metrics and len(row) >= 7:
            item["memory_used_mib"] = _parse_int_metric(row[4])
            item["memory_free_mib"] = _parse_int_metric(row[5])
            item["utilization_gpu_pct"] = _parse_int_metric(row[6])
        gpus.append(item)
    gpus.sort(key=lambda g: g["index"])
    return gpus


def _probe_single_lock_file(lock_path: Path) -> bool:
    """Strictly read-only non-blocking flock probe; never creates missing dirs or lock files."""
    try:
        st = lock_path.lstat()
    except FileNotFoundError:
        return False
    except OSError:
        return False
    if stat.S_ISLNK(st.st_mode) or not stat.S_ISREG(st.st_mode):
        return True
    try:
        fd = os.open(lock_path, os.O_RDONLY | os.O_NOFOLLOW)
    except OSError:
        return False
    try:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return True
        except OSError:
            return False
        else:
            with suppress(OSError):
                fcntl.flock(fd, fcntl.LOCK_UN)
            return False
    finally:
        with suppress(OSError):
            os.close(fd)


def probe_gpu_locks(
    gpus: list[dict],
    locks_dir: Path | None,
    *,
    by_lock: dict[str, list[str]] | None = None,
    starting_by_lock: dict[str, list[str]] | None = None,
) -> dict[str, dict]:
    """Return lock status keyed by lock_key (read-only)."""
    by_lk = by_lock or {}
    starting_lk = starting_by_lock or {}
    dir_ok = False
    if locks_dir is not None:
        try:
            st_d = locks_dir.lstat()
            dir_ok = stat.S_ISDIR(st_d.st_mode)
        except OSError:
            dir_ok = False

    status: dict[str, dict] = {}
    for g in gpus:
        lk = gpu_lock_key(g)
        holders = list(by_lk.get(lk, ()))
        starting = [r for r in starting_lk.get(lk, ()) if r not in holders]
        all_holders = holders + starting
        flocked = _probe_single_lock_file(locks_dir / f"{lk}.lock") if dir_ok and locks_dir is not None else False
        locked_externally = bool(flocked and not holders)
        lock_free = not flocked and not all_holders
        status[lk] = {
            "lock_key": lk,
            "lock_free": lock_free,
            "locked_by_runs": all_holders,
            "locked_externally": locked_externally,
        }
    return status


def resolve_gpu_allocation(
    gpu_spec: dict | list | None,
    allowed_devices: list[int] | None,
    trusted_path: str,
    *,
    locks_dir: Path | None = None,
    by_lock: dict[str, list[str]] | None = None,
    starting_by_lock: dict[str, list[str]] | None = None,
) -> tuple[list[int], list[str], list[str], dict | None]:
    """Resolve explicit or auto GPU allocation against allowed host GPUs and live locks.

    Returns (indices, uuids, lock_keys, busy_info_or_none).
    When mode == 'none', returns ([], [], [], None).
    When busy_info is non-None, selected (indices, uuids, lock_keys) provide the
    deterministic queue target ordering if caller chooses to enqueue.
    """
    spec = parse_gpu_spec(gpu_spec, "gpus")
    mode = spec["mode"]
    if mode == "none":
        return [], [], [], None

    gpus = query_nvidia_gpus(trusted_path, include_metrics=True)
    if not gpus:
        raise ValueError("No NVIDIA GPUs detected on host via nvidia-smi")
    by_index = {g["index"]: g for g in gpus}

    allowed_set: set[int] | None = None
    if allowed_devices is not None:
        clean_allowed = validate_gpu_indices(allowed_devices, "host.gpus")
        if not clean_allowed:
            raise ValueError("Host configuration disables all GPUs (gpus = [])")
        for idx in clean_allowed:
            if idx not in by_index:
                raise ValueError(f"Configured GPU index {idx} was not found on host")
        allowed_set = set(clean_allowed)

    candidate_pool = [g for g in gpus if allowed_set is None or g["index"] in allowed_set]
    lock_map = probe_gpu_locks(
        candidate_pool, locks_dir, by_lock=by_lock, starting_by_lock=starting_by_lock,
    )
    for g in candidate_pool:
        lk = gpu_lock_key(g)
        g["_lock"] = lock_map[lk]

    free_pool = [g for g in candidate_pool if g["_lock"]["lock_free"]]
    free_indices = [g["index"] for g in free_pool]

    if mode == "explicit":
        req_indices = list(spec["indices"])
        selected_gpus: list[dict] = []
        for idx in req_indices:
            if allowed_set is not None and idx not in allowed_set:
                raise ValueError(
                    f"Requested GPU {idx} is not allowed by host configuration (allowed: {sorted(allowed_set)})"
                )
            if idx not in by_index:
                raise ValueError(f"Requested GPU {idx} does not exist on host (available: {sorted(by_index)})")
            selected_gpus.append(by_index[idx])
        blockers: list[str] = []
        busy_flag = False
        for g in selected_gpus:
            info = g["_lock"]
            if not info["lock_free"]:
                busy_flag = True
                for rid in info["locked_by_runs"]:
                    if rid not in blockers:
                        blockers.append(rid)
        busy_info = (
            {
                "busy": True,
                "reason": "gpu_busy",
                "requested_gpus": req_indices,
                "free_gpus": free_indices,
                "blocked_by_runs": blockers,
            }
            if busy_flag
            else None
        )
        return (
            [g["index"] for g in selected_gpus],
            [g["uuid"] for g in selected_gpus],
            [gpu_lock_key(g) for g in selected_gpus],
            busy_info,
        )

    # mode == "auto"
    count = int(spec["count"])
    if count > len(candidate_pool):
        raise ValueError(
            f"Requested {count} GPU(s) (--gpu auto:{count}), but only {len(candidate_pool)} eligible GPU(s) exist on host"
        )

    def _auto_sort_key(g: dict) -> tuple[int, int, int]:
        free_mib = g.get("memory_free_mib")
        util_pct = g.get("utilization_gpu_pct")
        return (
            -(free_mib if isinstance(free_mib, int) else -1),
            util_pct if isinstance(util_pct, int) else 101,
            g["index"],
        )

    free_sorted = sorted(free_pool, key=_auto_sort_key)
    if len(free_sorted) >= count:
        picked = sorted(free_sorted[:count], key=lambda g: g["index"])
        return (
            [g["index"] for g in picked],
            [g["uuid"] for g in picked],
            [gpu_lock_key(g) for g in picked],
            None,
        )

    busy_pool = [g for g in candidate_pool if not g["_lock"]["lock_free"]]
    busy_sorted = sorted(busy_pool, key=lambda g: (len(g["_lock"]["locked_by_runs"]), _auto_sort_key(g)))
    queued_pick = sorted((free_sorted + busy_sorted)[:count], key=lambda g: g["index"])
    blockers: list[str] = []
    for g in queued_pick:
        for rid in g["_lock"]["locked_by_runs"]:
            if rid not in blockers:
                blockers.append(rid)
    busy_info = {
        "busy": True,
        "reason": "gpu_busy",
        "requested_count": count,
        "free_gpus": free_indices,
        "blocked_by_runs": blockers,
    }
    return (
        [g["index"] for g in queued_pick],
        [g["uuid"] for g in queued_pick],
        [gpu_lock_key(g) for g in queued_pick],
        busy_info,
    )
