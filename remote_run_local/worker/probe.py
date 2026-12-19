"""Read-only host capability, PATH/executable, live-resource, and doctor probes."""
from __future__ import annotations

from contextlib import suppress
from datetime import datetime, timezone
import math
import os
from pathlib import Path, PurePosixPath
import pwd
import re
import shutil
import subprocess
import sys

from remote_run_local.core import (
    WORKSPACE_MARKER,
    check_directory_chain,
    expand_remote_path,
    identifier,
    path_is_relative_to,
    private_directory,
    rel_path,
    remote_rsync_info,
    session_key_for,
    validate_gpu_indices,
)
from remote_run_local.worker.gpu import (
    _probe_gpu_lock_held,
    probe_gpu_locks,
    query_nvidia_gpus,
    resolve_gpu_allocation,
)
from remote_run_local.worker.runs import _blocker_summary_row, _scan_live_runs, count_active_runs
from remote_run_local.worker.workspace import (
    _read_workspace_marker,
    ensure_root_owned,
    validate_locks_dir,
    validate_remote_root,
    validate_remote_shared_dir,
    validate_remote_workdir,
)
def _is_searchable_dir(path: Path) -> bool:
    return path.is_dir() and os.access(path, os.X_OK)


def _is_executable_file(path: Path) -> bool:
    return path.is_file() and os.access(path, os.X_OK)


def build_trusted_host_path(ssh_base_path: str, host_paths: list[str]) -> str:
    """Trusted host PATH for control tools (bash/rsync/tmux/nvidia-smi): host.path -> ssh_base_path.
    Validates each host_paths entry's existing directory chain unconditionally and omits missing entries.
    """
    ordered: list[str] = []
    seen: set[str] = set()
    for raw in host_paths:
        exp = expand_remote_path(raw, "host.path")
        p = Path(exp)
        check_directory_chain(p, "host.path", trusted=True)
        if not p.is_dir():
            continue
        if exp not in seen:
            seen.add(exp)
            ordered.append(exp)
    for entry in ssh_base_path.split(os.pathsep):
        if os.path.isabs(entry) and entry not in seen:
            seen.add(entry)
            ordered.append(entry)
    return os.pathsep.join(ordered)


def resolve_path_layers(
    layers: list[dict],
    ssh_base_path: str,
    *,
    workdir: Path | None = None,
    strict: bool = True,
) -> tuple[str, list[dict]]:
    """Resolve layered PATH entries left-to-right (highest priority first).

    Each item in `layers` is {"source": str, "entry": str, "allow_pending": bool}.
    Explicit absolute/tilde entries must be searchable directories when strict=True.
    Project-relative entries missing on disk are reported as 'pending' and kept in PATH.
    """
    ordered: list[str] = []
    seen: set[str] = set()
    report: list[dict] = []

    for item in layers:
        source = item["source"]
        raw = item["entry"]
        allow_pending = bool(item.get("allow_pending", False))
        if raw.startswith("/") or raw.startswith("~"):
            resolved = expand_remote_path(raw, f"{source}.path")
            is_rel = False
        else:
            if workdir is None:
                raise ValueError(f"Relative path entry {raw!r} from {source} requires a project workspace")
            rel = rel_path(raw, f"{source}.path")
            resolved = str(workdir / rel)
            is_rel = True

        p = Path(resolved)
        if p.exists():
            if _is_searchable_dir(p):
                status = "ok"
            else:
                status = "unusable"
                if strict:
                    raise ValueError(
                        f"Configured PATH entry from {source} is not a searchable directory: {resolved}"
                    )
        elif allow_pending and is_rel:
            status = "pending"
        else:
            status = "missing"
            if strict:
                raise ValueError(
                    f"Configured PATH entry from {source} does not exist on host: {resolved} "
                    "(if bootstrapping a new env, create it before adding its bin dir to binding paths)"
                )

        duplicate = resolved in seen
        if not duplicate:
            seen.add(resolved)
            ordered.append(resolved)
        report.append({
            "source": source,
            "entry": raw,
            "resolved": resolved,
            "status": status,
            "duplicate": duplicate,
        })

    for entry in ssh_base_path.split(os.pathsep):
        if not os.path.isabs(entry):
            continue
        norm = str(PurePosixPath(entry))
        duplicate = norm in seen
        if not duplicate:
            seen.add(norm)
            ordered.append(norm)
        report.append({
            "source": "ssh_base",
            "entry": entry,
            "resolved": norm,
            "status": "ok" if _is_searchable_dir(Path(norm)) else "missing",
            "duplicate": duplicate,
        })

    return os.pathsep.join(ordered), report


def probe_executable(spec: str, effective_path: str, *, cwd: Path | None = None) -> dict:
    """Read-only filesystem probe for bare names (PATH lookup) or literal paths (contains '/')."""
    if not isinstance(spec, str) or not spec or any(ord(c) < 32 for c in spec):
        raise ValueError(f"Invalid command probe {spec!r}")
    if "/" in spec or spec.startswith("~"):
        if spec.startswith("~"):
            expanded = Path(expand_remote_path(spec, "command"))
            kind = "literal_path"
        elif spec.startswith("/"):
            expanded = Path(PurePosixPath(spec))
            if ".." in PurePosixPath(spec).parts:
                raise ValueError(f"Command path cannot contain '..': {spec!r}")
            kind = "literal_path"
        else:
            if cwd is None:
                return {
                    "input": spec, "kind": "relative_path", "resolved": None,
                    "ok": False, "reason": "relative_command_requires_workdir",
                }
            rel = rel_path(spec, "command")
            expanded = cwd / rel
            kind = "relative_path"
        if not expanded.exists():
            return {"input": spec, "kind": kind, "resolved": str(expanded), "ok": False, "reason": "not_found"}
        if not expanded.is_file():
            return {"input": spec, "kind": kind, "resolved": str(expanded), "ok": False, "reason": "not_regular_file"}
        if not os.access(expanded, os.X_OK):
            return {"input": spec, "kind": kind, "resolved": str(expanded), "ok": False, "reason": "not_executable"}
        return {"input": spec, "kind": kind, "resolved": str(expanded), "ok": True, "reason": "ok"}

    # Bare executable name
    for directory in effective_path.split(os.pathsep):
        if not directory:
            continue
        candidate = Path(directory) / spec
        if _is_executable_file(candidate):
            return {"input": spec, "kind": "bare_name", "resolved": str(candidate), "ok": True, "reason": "ok"}
    return {"input": spec, "kind": "bare_name", "resolved": None, "ok": False, "reason": "not_found_in_path"}


def _read_meminfo_gib() -> tuple[float | None, float | None, float | None, float | None]:
    """Read (ram_total_gib, ram_available_gib, swap_total_gib, swap_used_gib) from /proc/meminfo."""
    total_gib: float | None = None
    avail_gib: float | None = None
    swap_total_kb: int | None = None
    swap_free_kb: int | None = None
    try:
        for line in Path("/proc/meminfo").read_text(encoding="utf-8", errors="replace").splitlines():
            if line.startswith("MemTotal:"):
                parts = line.split()
                if len(parts) >= 2 and parts[1].isdigit():
                    total_gib = round(int(parts[1]) / (1024 * 1024), 1)
            elif line.startswith("MemAvailable:"):
                parts = line.split()
                if len(parts) >= 2 and parts[1].isdigit():
                    avail_gib = round(int(parts[1]) / (1024 * 1024), 1)
            elif line.startswith("SwapTotal:"):
                parts = line.split()
                if len(parts) >= 2 and parts[1].isdigit():
                    swap_total_kb = int(parts[1])
            elif line.startswith("SwapFree:"):
                parts = line.split()
                if len(parts) >= 2 and parts[1].isdigit():
                    swap_free_kb = int(parts[1])
    except OSError:
        pass
    swap_total_gib: float | None = None
    swap_used_gib: float | None = None
    if swap_total_kb is not None:
        if swap_total_kb == 0:
            swap_total_gib = 0.0
            swap_used_gib = 0.0
        else:
            swap_total_gib = round(swap_total_kb / (1024 * 1024), 1)
            if swap_free_kb is not None:
                swap_used_gib = round(max(0, swap_total_kb - swap_free_kb) / (1024 * 1024), 1)
    return total_gib, avail_gib, swap_total_gib, swap_used_gib


def _detect_is_wsl2() -> bool:
    if os.environ.get("WSL_DISTRO_NAME"):
        return True
    try:
        proc_ver = Path("/proc/version").read_text(encoding="utf-8", errors="replace").lower()
        if "microsoft" in proc_ver:
            return True
    except OSError:
        pass
    try:
        return "microsoft" in os.uname().release.lower()
    except (AttributeError, OSError):
        return False


def probe_host_system(root: Path, trusted_path: str) -> dict:
    """Pure read-only machine facts (OS/WSL2, CPU, RAM, real filesystems, base tools, GPUs)."""
    os_name = ""
    try:
        for line in Path("/etc/os-release").read_text(encoding="utf-8", errors="replace").splitlines():
            if line.startswith("PRETTY_NAME="):
                os_name = line.split("=", 1)[1].strip().strip('"').strip("'")
                break
    except OSError:
        pass
    uname = os.uname()
    if not os_name:
        os_name = f"{uname.sysname} {uname.release}"

    is_wsl2 = _detect_is_wsl2()

    ram_gib, _, _, _ = _read_meminfo_gib()

    pseudo_fs = {
        "proc", "sysfs", "tmpfs", "devtmpfs", "devpts", "cgroup", "cgroup2", "overlay", "squashfs",
        "autofs", "debugfs", "tracefs", "securityfs", "pstore", "mqueue", "hugetlbfs", "rpc_pipefs",
        "fusectl", "binfmt_misc", "configfs", "efivarfs", "nsfs", "ramfs", "bpf", "fuse.portal",
    }
    by_dev: dict[int, dict] = {}
    try:
        for line in Path("/proc/mounts").read_text(encoding="utf-8", errors="replace").splitlines():
            parts = line.split()
            if len(parts) < 3:
                continue
            mnt = parts[1].replace("\\040", " ")
            fstype = parts[2]
            if fstype in pseudo_fs or mnt.startswith(("/proc", "/sys", "/dev", "/run", "/snap")):
                continue
            try:
                st = os.stat(mnt)
                sv = os.statvfs(mnt)
            except OSError:
                continue
            total_bytes = sv.f_blocks * sv.f_frsize
            free_bytes = sv.f_bavail * sv.f_frsize
            if total_bytes <= 0:
                continue
            cand = {
                "mount": mnt,
                "fstype": fstype,
                "total_gib": round(total_bytes / (1024 ** 3), 1),
                "free_gib": round(free_bytes / (1024 ** 3), 1),
                "is_wsl_drvfs": bool(is_wsl2 and (fstype in ("9p", "drvfs") or mnt.startswith("/mnt/"))),
            }
            prev = by_dev.get(st.st_dev)
            if prev is None or len(mnt) < len(prev["mount"]):
                by_dev[st.st_dev] = cand
    except OSError:
        pass
    filesystems = sorted(by_dev.values(), key=lambda x: (-x["free_gib"], x["mount"]))[:16]

    wsl_nvidia_smi_hint = ""
    if is_wsl2 and not shutil.which("nvidia-smi", path=trusted_path) and os.access("/usr/lib/wsl/lib/nvidia-smi", os.X_OK):
        wsl_nvidia_smi_hint = "/usr/lib/wsl/lib"

    try:
        user_name = pwd.getpwuid(os.geteuid()).pw_name
    except KeyError:
        user_name = str(os.geteuid())

    root_error = ""
    try:
        root_state = ensure_root_owned(root, dry_run=True)
    except ValueError as exc:
        root_state = "invalid"
        root_error = str(exc)

    if root_state == "pending":
        check_dir = root if root.exists() else next((p for p in root.parents if p.exists()), None)
        if check_dir is not None and not os.access(check_dir, os.W_OK | os.X_OK):
            root_state = "invalid"
            root_error = (
                f"Candidate root directory/parent {check_dir} is not writable by user {user_name!r} "
                "(choose a root under your home directory or ask the host owner to create and chown a dedicated directory)"
            )

    return {
        "hostname": uname.nodename,
        "user": user_name,
        "os": os_name,
        "arch": uname.machine,
        "is_wsl2": is_wsl2,
        "cpu_count": os.cpu_count(),
        "ram_gib": ram_gib,
        "home_dir": str(Path.home()),
        "filesystems": filesystems,
        "root_state": root_state,
        "root_error": root_error,
        "wsl_nvidia_smi_hint": wsl_nvidia_smi_hint,
    }


def probe_live_resources(root: Path, *, active_runs: int | None = None) -> dict:
    """Pure read-only live CPU, RAM, swap, root disk, WSL2 flag, and active-run snapshot (<1ms, stdlib only)."""
    loadavg: list[float] | None = None
    try:
        loadavg = [round(x, 2) for x in os.getloadavg()]
    except (OSError, AttributeError):
        pass

    ram_total_gib, ram_available_gib, swap_total_gib, swap_used_gib = _read_meminfo_gib()

    disk_total_gib: float | None = None
    disk_free_gib: float | None = None
    check_dir = root if root.exists() else next((p for p in root.parents if p.exists()), None)
    if check_dir is not None:
        try:
            sv = os.statvfs(check_dir)
            total_bytes = sv.f_blocks * sv.f_frsize
            free_bytes = sv.f_bavail * sv.f_frsize
            if total_bytes > 0:
                disk_total_gib = round(total_bytes / (1024 ** 3), 1)
                disk_free_gib = round(free_bytes / (1024 ** 3), 1)
        except OSError:
            pass

    return {
        "is_wsl2": _detect_is_wsl2(),
        "cpu_count": os.cpu_count(),
        "loadavg": loadavg,
        "ram_total_gib": ram_total_gib,
        "ram_available_gib": ram_available_gib,
        "swap_total_gib": swap_total_gib,
        "swap_used_gib": swap_used_gib,
        "root_disk_total_gib": disk_total_gib,
        "root_disk_free_gib": disk_free_gib,
        "active_runs": count_active_runs(root) if active_runs is None else active_runs,
    }


def _inspect_probe_path(input_label: str, target: Path) -> dict:
    try:
        if not target.exists():
            kind = "broken_symlink" if target.is_symlink() else "missing"
            return {"input": input_label, "ok": False, "exists": False, "kind": kind, "reason": kind}
        if target.is_dir():
            try:
                non_empty = any(target.iterdir())
            except OSError:
                return {"input": input_label, "ok": False, "exists": True, "kind": "dir", "reason": "unreadable"}
            out: dict = {"input": input_label, "ok": non_empty, "exists": True, "kind": "dir", "non_empty": non_empty}
            if not non_empty:
                out["reason"] = "empty_dir"
            return out
        if target.is_file():
            readable = os.access(target, os.R_OK)
            out = {"input": input_label, "ok": readable, "exists": True, "kind": "file"}
            if not readable:
                out["reason"] = "unreadable"
            return out
        return {"input": input_label, "ok": False, "exists": True, "kind": "other", "reason": "not_file_or_dir"}
    except OSError:
        return {"input": input_label, "ok": False, "exists": False, "kind": "missing", "reason": "unreadable"}


def _probe_check_paths(
    root: Path,
    workdir: Path | None,
    shared_dir_raw: str,
    project_id: str,
    specs: list,
) -> tuple[list[dict], list[str]]:
    """Strictly read-only readiness probe for shared/workspace/env/literal data paths."""
    sroot: Path | None = None
    if project_id:
        raw_sd = shared_dir_raw or str(root / "projects" / identifier(project_id, "project_id") / "shared")
        sroot = validate_remote_shared_dir(root, Path(expand_remote_path(raw_sd, "shared_dir")), project_id)
    results: list[dict] = []
    missing: list[str] = []
    for item in specs:
        if isinstance(item, dict):
            label = str(item.get("input", ""))
            if not label:
                raise ValueError("Pre-resolved check_path dict requires 'input'")
            if item.get("error"):
                row = {"input": label, "ok": False, "exists": False, "kind": "missing", "reason": str(item["error"])}
            else:
                target = Path(expand_remote_path(item.get("resolved"), f"check_path({label})"))
                row = _inspect_probe_path(label, target)
            results.append(row)
            if not row["ok"]:
                missing.append(label)
            continue
        if not isinstance(item, str) or not item:
            raise ValueError(f"Invalid check_path entry: {item!r}")
        if item.startswith("shared:"):
            if sroot is None:
                row = {"input": item, "ok": False, "exists": False, "kind": "missing", "reason": "shared_dir_unavailable"}
            else:
                rel_raw = item[len("shared:"):]
                target = sroot if rel_raw in ("", ".") else (sroot / rel_path(rel_raw, "shared check_path"))
                try:
                    resolved = target.resolve(strict=False)
                    if not path_is_relative_to(resolved, sroot.resolve()):
                        row = {"input": item, "ok": False, "exists": False, "kind": "invalid", "reason": "escapes_shared_dir"}
                    else:
                        row = _inspect_probe_path(item, target)
                except OSError:
                    row = {"input": item, "ok": False, "exists": False, "kind": "missing", "reason": "unreadable"}
        elif item.startswith("workspace:"):
            if workdir is None:
                row = {"input": item, "ok": False, "exists": False, "kind": "missing", "reason": "workspace_unavailable"}
            else:
                rel_raw = item[len("workspace:"):]
                target = workdir if rel_raw in ("", ".") else (workdir / rel_path(rel_raw, "workspace check_path"))
                try:
                    resolved = target.resolve(strict=False)
                    allowed_root = path_is_relative_to(resolved, workdir.resolve()) or (
                        sroot is not None and path_is_relative_to(resolved, sroot.resolve())
                    )
                    if not allowed_root:
                        row = {"input": item, "ok": False, "exists": False, "kind": "invalid", "reason": "escapes_workspace"}
                    else:
                        row = _inspect_probe_path(item, target)
                except OSError:
                    row = {"input": item, "ok": False, "exists": False, "kind": "missing", "reason": "unreadable"}
        elif item.startswith("/") or item.startswith("~"):
            target = Path(expand_remote_path(item, "check_path"))
            row = _inspect_probe_path(item, target)
        else:
            raise ValueError(
                f"Invalid check_path {item!r}; use 'shared:<rel>', 'workspace:<rel>', 'env:<VAR>[/<rel>]', '/...', or '~/...'"
            )
        results.append(row)
        if not row["ok"]:
            missing.append(item)
    return results, missing


def handle_probe_init(root: Path, payload: dict, trusted_path: str) -> dict:
    """Pure read-only host probe used before a root exists."""
    validate_remote_root(root)
    tools = {t: shutil.which(t, path=trusted_path) for t in ("bash", "tmux", "rsync")}
    missing_tools = [t for t, found in tools.items() if not found]
    sys_info = probe_host_system(root, trusted_path)
    gpu_path = trusted_path
    if sys_info.get("wsl_nvidia_smi_hint"):
        gpu_path = f"{sys_info['wsl_nvidia_smi_hint']}:{trusted_path}" if trusted_path else sys_info["wsl_nvidia_smi_hint"]
    gpus = []
    if shutil.which("nvidia-smi", path=gpu_path):
        with suppress(RuntimeError, ValueError, OSError):
            gpus = query_nvidia_gpus(gpu_path, include_metrics=True)
    return {
        "status": "ok",
        "tools": tools,
        "missing_tools": missing_tools,
        "gpus": gpus,
        "resolved_root": str(root),
        "root_state": sys_info["root_state"],
        "root_error": sys_info["root_error"],
        "python_version": sys.version.split()[0],
        "system": {
            "hostname": sys_info["hostname"],
            "user": sys_info["user"],
            "os": sys_info["os"],
            "arch": sys_info["arch"],
            "is_wsl2": sys_info["is_wsl2"],
            "cpu_count": sys_info["cpu_count"],
            "ram_gib": sys_info["ram_gib"],
            "home_dir": sys_info["home_dir"],
        },
        "filesystems": sys_info["filesystems"],
        "wsl_nvidia_smi_hint": sys_info["wsl_nvidia_smi_hint"],
    }


def handle_doctor(
    root: Path,
    payload: dict,
    host_cfg: dict,
    trusted_path: str,
    locks_dir: Path | None,
    ssh_base_path: str,
) -> dict:
    """Strictly read-only, zero arbitrary code execution, zero filesystem mutations."""
    from remote_run_local.worker.runtime import load_session

    tools = {t: shutil.which(t, path=trusted_path) for t in ("bash", "tmux", "rsync")}
    missing_tools = [t for t, found in tools.items() if not found]
    root_state = ensure_root_owned(root, dry_run=True)
    workdir_raw = payload.get("workdir")
    workdir = Path(expand_remote_path(workdir_raw, "workdir")) if workdir_raw else None
    if locks_dir is not None:
        validate_locks_dir(root, locks_dir, workdir)

    workspace_state = "none"
    if workdir is not None:
        validate_remote_workdir(root, workdir)
        check_directory_chain(workdir, "Remote workdir", trusted=False)
        marker = workdir / WORKSPACE_MARKER
        if marker.exists() or marker.is_symlink():
            _read_workspace_marker(workdir)
            workspace_state = "ready"
        elif workdir.exists():
            if not workdir.is_dir():
                raise ValueError(f"Remote workdir exists and is not a directory: {workdir}")
            workspace_state = "unmanaged_nonempty" if any(workdir.iterdir()) else "pending"
        else:
            workspace_state = "pending"

    effective_path, path_report = resolve_path_layers(
        payload.get("path_layers", []), ssh_base_path, workdir=workdir, strict=False,
    )
    bad_paths = [p for p in path_report if p["source"] != "ssh_base" and p["status"] in ("missing", "unusable")]
    visible_path_layers = [
        p for p in path_report
        if p["source"] != "ssh_base" or p["status"] in ("missing", "unusable")
    ]

    cmd_cwd = None
    if workdir is not None:
        rel_sub = payload.get("rel_subdir", "")
        cand = (workdir / rel_sub) if rel_sub else workdir
        cmd_cwd = cand if cand.is_dir() else workdir
        # If an opt-in session is specified on doctor, match worker's saved session cwd!
        sess_name = payload.get("session", "")
        if sess_name:
            s_key = session_key_for(str(workdir), identifier(sess_name, "session"))
            sess_cwd, _, _ = load_session(root, s_key, str(cmd_cwd))
            cmd_cwd = Path(sess_cwd)
    cmd_results = [
        probe_executable(spec, effective_path, cwd=cmd_cwd)
        for spec in payload.get("check_cmds", [])
    ]
    failed_cmds = [r["input"] for r in cmd_results if not r["ok"]]

    live_scan = _scan_live_runs(root, locks_dir, trusted_path=trusted_path)

    gpu_report = None
    gpu_error = None
    gpu_cfg = host_cfg.get("gpu") or {}
    if gpu_cfg:
        configured = validate_gpu_indices(gpu_cfg.get("devices", []), "host.gpu.devices")
        try:
            observed = query_nvidia_gpus(trusted_path, include_metrics=True)
            by_lock = live_scan["by_lock"]
            starting_by_lock = live_scan["starting_by_lock"]
            active_gpu_runs = live_scan["active_gpu_runs"]
            probe_gpu_locks(
                locks_dir, observed, by_lock=by_lock, starting_by_lock=starting_by_lock,
            )
            by_idx = {g["index"]: g for g in observed}
            missing_idx = [i for i in configured if i not in by_idx]
            configured_obs = [by_idx[i] for i in configured if i in by_idx]
            idle_obs = [g for g in configured_obs if g.get("lock_free")]
            max_idle_vram = max(
                (
                    (g["memory_free_mib"] if g.get("memory_free_mib") is not None else g.get("memory_mib"))
                    for g in idle_obs
                    if (g.get("memory_free_mib") is not None or g.get("memory_mib") is not None)
                ),
                default=None,
            )
            gpu_report = {
                "configured_devices": configured,
                "observed": observed,
                "missing_devices": missing_idx,
                "locks_dir": str(locks_dir),
                "active_gpu_runs": active_gpu_runs,
                "idle_gpu_count": len(idle_obs),
                "gpu_idle": len(idle_obs) > 0,
                "max_idle_gpu_vram_mib": max_idle_vram,
            }
            if missing_idx:
                gpu_error = f"Configured GPU index(es) not found: {missing_idx}"
        except (ValueError, RuntimeError, OSError) as exc:
            gpu_error = str(exc)

    raw_check_paths = list(payload.get("check_paths") or ())
    path_checks: list[dict] = []
    missing_paths: list[str] = []
    if raw_check_paths:
        path_checks, missing_paths = _probe_check_paths(
            root,
            workdir,
            payload.get("shared_dir", ""),
            payload.get("project_id", ""),
            raw_check_paths,
        )

    ok = (
        not missing_tools
        and not bad_paths
        and not failed_cmds
        and not missing_paths
        and not gpu_error
        and workspace_state != "unmanaged_nonempty"
    )
    result = {
        "status": "ready" if ok else "checks_failed",
        "host": host_cfg["name"],
        "root": str(root),
        "root_state": root_state,
        "workspace": str(workdir) if workdir else "",
        "workspace_state": workspace_state,
        "tools": tools,
        "missing_tools": missing_tools,
        "rsync": remote_rsync_info(trusted_path),
        "effective_path": effective_path,
        "path_layers": visible_path_layers,
        "commands": cmd_results,
        "failed_commands": failed_cmds,
        "resources": probe_live_resources(root, active_runs=live_scan["active_runs"]),
        "active_run_details": live_scan["active_run_details"],
        "gpu": gpu_report,
    }
    if raw_check_paths:
        result["path_checks"] = path_checks
        result["missing_paths"] = missing_paths
    if live_scan["active_runs_truncated"]:
        result["active_runs_truncated"] = True
    if gpu_error:
        result["gpu_error"] = gpu_error
    if not ok:
        result["_exec_failed"] = True
    return result
