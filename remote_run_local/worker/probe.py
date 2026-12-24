"""Read-only host telemetry, tool probing, PATH resolution, and v3 host_status."""
from __future__ import annotations

from contextlib import suppress
import os
from pathlib import Path
import platform
import pwd
import shutil
import socket
import stat
import subprocess
import sys

from remote_run_local.core import (
    MARKER_VERSION,
    ROOT_MARKER,
    WORKSPACE_MARKER,
    check_directory_chain,
    expand_remote_path,
    read_json,
    rel_path,
    remote_rsync_info,
    validate_gpu_indices,
)

_DEFAULT_SYSTEM_PATH = "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"
from remote_run_local.worker.gpu import (
    WSL_NVIDIA_SMI_DIR,
    find_nvidia_smi,
    gpu_lock_key,
    is_wsl2,
    probe_gpu_locks,
    query_nvidia_gpus,
)


def build_trusted_host_path(ssh_base_path: str, path_layers: list[str] | tuple[str, ...]) -> str:
    """Assemble trusted PATH from non-workspace host layers + ssh baseline + system defaults."""
    parts: list[str] = []
    seen: set[str] = set()
    for raw in path_layers or ():
        if not isinstance(raw, str) or not raw.strip() or raw.startswith(".") or not raw.startswith(("~", "/")):
            continue
        expanded = expand_remote_path(raw, "host.path")
        if expanded not in seen:
            seen.add(expanded)
            parts.append(expanded)
    for raw in (ssh_base_path, _DEFAULT_SYSTEM_PATH):
        for seg in (raw or "").split(":"):
            if seg and seg not in seen:
                seen.add(seg)
                parts.append(seg)
    return ":".join(parts)


def resolve_path_layers(
    path_layers: list[object] | tuple[object, ...],
    ssh_base_path: str,
    *,
    workdir: Path | None = None,
    strict: bool = True,
) -> tuple[str, list[dict]]:
    """Resolve host/project PATH entries (supporting dicts from resolve_effective_config or strings)."""
    entries: list[dict] = []
    parts: list[str] = []
    seen: set[str] = set()
    for item in path_layers or ():
        if isinstance(item, dict):
            raw = item.get("entry")
            source = str(item.get("source") or "")
            allow_pending = bool(item.get("allow_pending", False))
        else:
            raw = item
            source = ""
            allow_pending = False
        if not isinstance(raw, str) or not raw.strip():
            continue
        is_abs = raw.startswith(("~", "/"))
        if is_abs:
            resolved = Path(expand_remote_path(raw, "path"))
        elif workdir is not None:
            resolved = workdir / rel_path(raw, "project path entry")
        else:
            if strict and not allow_pending:
                raise ValueError(f"Relative path entry {raw!r} requires a workdir")
            entry_row: dict = {"raw": raw, "resolved": "", "status": "pending_workdir"}
            if source:
                entry_row["source"] = source
            entries.append(entry_row)
            continue
        try:
            check_directory_chain(resolved, f"PATH entry {raw!r}", trusted=strict)
            if resolved.exists():
                status = "ok" if resolved.is_dir() else "not_dir"
            else:
                status = "missing"
        except ValueError as exc:
            if strict:
                raise
            status = f"unsafe:{exc}"
        entry_row = {"raw": raw, "resolved": str(resolved), "status": status}
        if source:
            entry_row["source"] = source
        entries.append(entry_row)
        r_str = str(resolved)
        if r_str not in seen:
            seen.add(r_str)
            parts.append(r_str)
    for raw in (ssh_base_path, _DEFAULT_SYSTEM_PATH):
        for seg in (raw or "").split(":"):
            if seg and seg not in seen:
                seen.add(seg)
                parts.append(seg)
    return ":".join(parts), entries


def probe_executable(name: str, search_path: str) -> dict:
    found = shutil.which(name, path=search_path)
    if not found:
        return {"found": False, "path": None}
    info: dict = {"found": True, "path": found}
    if name in ("tmux", "rsync"):
        flag = "-V" if name == "tmux" else "--version"
        with suppress(OSError, subprocess.TimeoutExpired):
            proc = subprocess.run([found, flag], capture_output=True, text=True, check=False, timeout=5)
            first = (proc.stdout or proc.stderr or "").strip().splitlines()
            if first:
                info["version"] = first[0].strip()
    return info


def _collect_system_metrics(root: Path) -> dict:
    user = os.environ.get("USER", "")
    if not user:
        with suppress(KeyError):
            user = pwd.getpwuid(os.geteuid()).pw_name
    wsl = is_wsl2()
    metrics: dict = {
        "hostname": socket.gethostname(),
        "user": user,
        "os": platform.system().lower(),
        "arch": platform.machine(),
        "is_wsl2": wsl,
        "cpu_count": os.cpu_count(),
        "ram_gib": None,
        "ram_available_gib": None,
        "swap_total_gib": None,
        "disk_total_gib": None,
        "disk_free_gib": None,
    }
    try:
        meminfo = Path("/proc/meminfo").read_text(encoding="utf-8", errors="ignore")
        vals: dict[str, int] = {}
        for line in meminfo.splitlines():
            if ":" not in line:
                continue
            k, rest = line.split(":", 1)
            toks = rest.strip().split()
            if toks and toks[0].isdigit():
                vals[k.strip()] = int(toks[0])
        if "MemTotal" in vals:
            metrics["ram_gib"] = round(vals["MemTotal"] / (1024 * 1024), 1)
        if "MemAvailable" in vals:
            metrics["ram_available_gib"] = round(vals["MemAvailable"] / (1024 * 1024), 1)
        if "SwapTotal" in vals:
            metrics["swap_total_gib"] = round(vals["SwapTotal"] / (1024 * 1024), 1)
    except OSError:
        pass

    probe_dir = root
    while not probe_dir.exists() and probe_dir != probe_dir.parent:
        probe_dir = probe_dir.parent
    with suppress(OSError):
        du = shutil.disk_usage(probe_dir)
        metrics["disk_total_gib"] = round(du.total / (1024 ** 3), 1)
        metrics["disk_free_gib"] = round(du.free / (1024 ** 3), 1)
    return metrics


def _inspect_root_readonly(root: Path) -> tuple[str, str]:
    try:
        st = root.lstat()
    except FileNotFoundError:
        return "missing", ""
    except OSError as exc:
        return "error", str(exc)
    if stat.S_ISLNK(st.st_mode) or not stat.S_ISDIR(st.st_mode):
        return "error", f"Remote root exists and is not a directory: {root}"
    if st.st_uid != os.geteuid():
        return "error", f"Remote root {root} is owned by uid {st.st_uid}, expected {os.geteuid()}"
    if st.st_mode & 0o022:
        return "error", f"Remote root {root} has group/world write bits ({oct(stat.S_IMODE(st.st_mode))})"
    marker = root / ROOT_MARKER
    try:
        mst = marker.lstat()
    except FileNotFoundError:
        if any(root.iterdir()):
            return "error", f"Remote root {root} exists without {ROOT_MARKER}"
        return "ready", ""
    if stat.S_ISLNK(mst.st_mode) or not stat.S_ISREG(mst.st_mode) or mst.st_uid != os.geteuid():
        return "error", f"Invalid marker {marker}"
    try:
        data = read_json(marker)
    except ValueError as exc:
        return "error", str(exc)
    if not isinstance(data, dict) or data.get("schema_version") != MARKER_VERSION:
        return "error", f"Unsupported or corrupt root marker at {marker}"
    return "ready", ""


def _inspect_workspace_readonly(ws_info: dict | None) -> tuple[str, str, str]:
    if not ws_info or not ws_info.get("workdir"):
        return "", "not_configured", ""
    try:
        wdir = Path(expand_remote_path(ws_info["workdir"], "workdir"))
    except ValueError as exc:
        return str(ws_info.get("workdir", "")), "error", str(exc)
    try:
        st = wdir.lstat()
    except FileNotFoundError:
        return str(wdir), "missing", ""
    except OSError as exc:
        return str(wdir), "error", str(exc)
    if stat.S_ISLNK(st.st_mode) or not stat.S_ISDIR(st.st_mode):
        return str(wdir), "error", f"Workdir is not a directory: {wdir}"
    if ws_info.get("project_id"):
        mp = wdir / WORKSPACE_MARKER
        try:
            mst = mp.lstat()
            if stat.S_ISLNK(mst.st_mode) or not stat.S_ISREG(mst.st_mode):
                return str(wdir), "error", "Unsafe workspace ownership marker"
            found = read_json(mp)
        except (FileNotFoundError, ValueError, OSError):
            return str(wdir), "unsynced", "Workspace missing ownership marker"
        if not isinstance(found, dict):
            return str(wdir), "error", "Corrupt workspace ownership marker"
        if found.get("schema_version") != MARKER_VERSION:
            return str(wdir), "mismatch", "Incompatible workspace marker schema_version"
        if found.get("project_id") != ws_info["project_id"] or found.get("workspace_id") != ws_info.get("workspace_id"):
            return str(wdir), "mismatch", "Workspace belongs to another project or workspace ID"
        fp_exp = ws_info.get("repo_fingerprint", "")
        if fp_exp and found.get("repo_fingerprint") != fp_exp:
            return str(wdir), "mismatch", "Project slug collision: remote workspace belongs to a different repository"
        if not found.get("sync_completed"):
            return str(wdir), "unsynced", ""
        return str(wdir), "synced", ""
    return str(wdir), "ready", ""


def _inspect_venv_readonly(venv_raw: str, wdir_str: str) -> dict | None:
    if not venv_raw:
        return None
    if venv_raw.startswith(("~", "/")):
        venv_p = Path(expand_remote_path(venv_raw, "venv"))
    elif wdir_str:
        try:
            venv_p = Path(wdir_str) / rel_path(venv_raw, "venv")
        except ValueError as exc:
            return {"configured": venv_raw, "resolved": "", "status": "invalid", "error": str(exc)}
    else:
        return {"configured": venv_raw, "resolved": "", "status": "pending_workdir"}
    if not venv_p.exists():
        status = "pending_sync" if not venv_raw.startswith(("~", "/")) else "missing"
        return {"configured": venv_raw, "resolved": str(venv_p), "exists": False, "has_python": False, "status": status}
    if venv_p.is_symlink() or not venv_p.is_dir():
        return {"configured": venv_raw, "resolved": str(venv_p), "exists": False, "has_python": False, "status": "not_dir"}
    try:
        check_directory_chain(venv_p, "Remote virtualenv", trusted=True)
        bin_dir = venv_p / "bin"
        if bin_dir.is_symlink() or not bin_dir.is_dir():
            return {"configured": venv_raw, "resolved": str(venv_p), "exists": True, "has_python": False, "status": "missing_bin"}
        check_directory_chain(bin_dir, "Remote virtualenv bin", trusted=True)
    except ValueError as exc:
        return {"configured": venv_raw, "resolved": str(venv_p), "exists": True, "has_python": False, "status": "unsafe", "error": str(exc)}
    has_py = any((bin_dir / name).is_file() for name in ("python3", "python"))
    return {
        "configured": venv_raw,
        "resolved": str(venv_p),
        "exists": True,
        "has_python": has_py,
        "status": "ok" if has_py else "no_python",
    }


def handle_host_status(
    root: Path,
    payload: dict,
    host_cfg: dict,
    trusted_path: str,
    ssh_base_path: str,
) -> dict:
    """Strictly read-only comprehensive host capability, GPU, lock, and live-run status."""
    from remote_run_local.worker.runs import _scan_live_runs

    root_state, root_error = _inspect_root_readonly(root)
    ws_info = payload.get("workspace") if isinstance(payload.get("workspace"), dict) else None
    wdir_str, ws_state, ws_error = _inspect_workspace_readonly(ws_info)
    wdir_path = Path(wdir_str) if wdir_str else None
    path_layers = list(payload.get("path_layers") or host_cfg.get("path") or ())
    effective_path, path_entries = resolve_path_layers(
        path_layers, ssh_base_path, workdir=wdir_path if wdir_str else None, strict=False,
    )

    tools = {
        name: probe_executable(name, trusted_path)
        for name in ("python3", "tmux", "bash", "flock", "rsync")
    }
    missing_tools = [name for name, info in tools.items() if not info["found"]]
    rsync_info = remote_rsync_info(trusted_path) if tools["rsync"]["found"] else {"path": None, "secluded": False}

    locks_dir = root / "locks" if root_state == "ready" and root.is_dir() else None
    live = _scan_live_runs(root, locks_dir=locks_dir, trusted_path=trusted_path, limit=20)

    raw_allowed = host_cfg.get("gpus")
    allowed_list = validate_gpu_indices(raw_allowed, "host.gpus") if raw_allowed is not None else None
    allowed_set = set(allowed_list) if allowed_list is not None else None

    _, used_wsl_fallback = find_nvidia_smi(trusted_path)
    wsl_hint = WSL_NVIDIA_SMI_DIR if used_wsl_fallback else ""

    gpu_rows: list[dict] = []
    gpu_error = ""
    try:
        raw_gpus = query_nvidia_gpus(trusted_path, include_metrics=True)
    except (RuntimeError, OSError) as exc:
        raw_gpus = []
        gpu_error = str(exc)

    if raw_gpus:
        lock_map = probe_gpu_locks(
            raw_gpus,
            locks_dir,
            by_lock=live["by_lock"],
            starting_by_lock=live["starting_by_lock"],
        )
        for g in raw_gpus:
            lk = gpu_lock_key(g)
            linfo = lock_map[lk]
            row = {
                **g,
                "lock_free": linfo["lock_free"],
                "locked_by_runs": linfo["locked_by_runs"],
                "locked_externally": linfo["locked_externally"],
                "allowed": True if allowed_set is None else (g["index"] in allowed_set),
            }
            gpu_rows.append(row)

    venv_check = _inspect_venv_readonly(str(payload.get("venv") or ""), wdir_str)
    degraded = bool(
        missing_tools
        or root_state == "error"
        or ws_state in ("error", "mismatch")
        or (gpu_error and (allowed_set is None or bool(allowed_set)))
    )

    out: dict = {
        "status": "degraded" if degraded else "ready",
        "host": host_cfg.get("name", ""),
        "python_version": ".".join(str(x) for x in sys.version_info[:3]),
        "tools": tools,
        "missing_tools": missing_tools,
        "rsync": rsync_info,
        "root": str(root),
        "root_state": root_state,
        "effective_path": effective_path,
        "path_layers": path_entries,
        "system": _collect_system_metrics(root),
        "gpus": gpu_rows,
        "allowed_gpus": allowed_list,
        "active_runs": live["active_runs"],
        "active_run_details": live["active_run_details"],
        "active_runs_truncated": live["active_runs_truncated"],
    }
    if root_error:
        out["root_error"] = root_error
    if wdir_str:
        out["workspace"] = wdir_str
        out["workspace_state"] = ws_state
    if ws_error:
        out["workspace_error"] = ws_error
    if venv_check is not None:
        out["venv_check"] = venv_check
    if gpu_error:
        out["gpu_error"] = gpu_error
    if wsl_hint:
        out["wsl_nvidia_smi_hint"] = wsl_hint
    return out
