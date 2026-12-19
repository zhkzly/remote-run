"""Host catalog operations: listing, read-only probing, add/update/remove, bind/unbind, and config inspect."""
from __future__ import annotations

import fcntl
from pathlib import Path

from remote_run_local import transport
from remote_run_local.config import (
    delete_binding,
    host_endpoint_id,
    load_hosts_config,
    redact_config_view,
    render_hosts_toml,
    resolve_effective_config,
    resolve_repo_context,
    sanitize_id,
    ssh_target,
    update_binding_atomic,
)
from remote_run_local.core import (
    DEFAULT_REMOTE_ROOT,
    DEFAULT_SHELL,
    DEFAULT_SSH_MUX,
    check_directory_chain,
    check_env_map,
    identifier,
    join_remote_path,
    open_lock,
    remote_path,
    validate_gpu_indices,
    validate_host_shell,
    validate_host_ssh_mux,
    validate_path_entry,
    write_private_text,
)
from remote_run_local.service.state import resolve_config_path
from remote_run_local.shell import probe as shell_probe


def _apply_path_mutations(
    base_paths: list[str],
    *,
    paths: list[str] | None,
    add_paths: list[str] | tuple[str, ...],
    remove_paths: list[str] | tuple[str, ...],
    label: str,
    allow_relative: bool,
) -> list[str]:
    if paths is not None and (add_paths or remove_paths):
        raise ValueError("Cannot combine paths with add_paths/remove_paths")
    if paths is not None:
        return [validate_path_entry(p, label, allow_relative=allow_relative) for p in paths]
    out = list(base_paths)
    if remove_paths:
        rem = {validate_path_entry(p, label, allow_relative=allow_relative) for p in remove_paths}
        out = [p for p in out if p not in rem]
    if add_paths:
        for p in add_paths:
            norm = validate_path_entry(p, label, allow_relative=allow_relative)
            if norm not in out:
                out.append(norm)
    return out


def op_host_ls(*, config: str | Path | None = None) -> dict:
    cfg_path = resolve_config_path(config)
    if not cfg_path.is_file():
        return {"configured": False, "default_host": None, "config_path": str(cfg_path), "hosts": {}}
    default_host, hosts = load_hosts_config(cfg_path)
    redacted = {}
    for hname, h in hosts.items():
        redacted[hname] = {
            **h,
            "env": {k: "<redacted>" for k in h.get("env", {})},
        }
    return {"configured": True, "default_host": default_host, "config_path": str(cfg_path), "hosts": redacted}


def _existing_probe_matches(cfg_path: Path, clean_target: str, port: int | None) -> tuple[list[str], str | None]:
    existing_matches: list[str] = []
    matched_mux: str | None = None
    if cfg_path.is_file():
        try:
            _, existing_hosts = load_hosts_config(cfg_path)
        except ValueError:
            existing_hosts = {}
        for hname, h in existing_hosts.items():
            if h["ssh"] == clean_target and h.get("port") == port:
                existing_matches.append(hname)
                if matched_mux is None:
                    matched_mux = h.get("ssh_mux", DEFAULT_SSH_MUX)
    return existing_matches, matched_mux


def _probe_system_info(caps: dict) -> dict:
    res = caps.get("resources", {})
    return {
        "hostname": caps.get("hostname", ""),
        "user": caps.get("user", ""),
        "os": caps.get("os_name", ""),
        "arch": caps.get("arch", ""),
        "is_wsl2": caps.get("os_family") == "wsl2",
        "cpu_count": res.get("cpu_count"),
        "ram_gib": res.get("ram_total_gib"),
        "home_dir": caps.get("home", ""),
    }


def _probe_tool_map(caps: dict) -> dict:
    return {t: caps.get("tools", {}).get(t) for t in ("bash", "tmux", "rsync")}


def _shape_host_probe_result(
    *,
    clean_target: str,
    port: int | None,
    root_cfg: str,
    suggested_name: str,
    existing_matches: list[str],
    ssh_mux: str,
    caps: dict,
    platform: str,
    resolved_root: str,
    root_state: str,
    root_error: str,
    root_validation: str,
    shell_ready: bool,
    managed_ready: bool,
    tools: dict,
    missing_tools: list[str],
    gpus: list,
    python_version: str,
    system: dict,
    filesystems: list,
    wsl_nvidia_smi_hint: str,
) -> dict:
    """Single flat deduplicated probe response (no duplicate nested capabilities mirror)."""
    result: dict = {
        "ssh": clean_target,
        "port": port,
        "root": root_cfg,
        "resolved_root": resolved_root,
        "root_state": root_state,
        "root_error": root_error,
        "root_validation": root_validation,
        "suggested_name": suggested_name,
        "existing_matches": existing_matches,
        "ssh_mux": ssh_mux,
        "platform": platform,
        "os_family": caps.get("os_family", "unknown"),
        "shell_ready": shell_ready,
        "managed_ready": managed_ready,
        "worker_ok": bool(caps.get("worker_ok")),
        "tools": tools,
        "missing_tools": missing_tools,
        "gpus": gpus,
        "python_version": python_version,
        "system": system,
        "filesystems": filesystems,
        "wsl_nvidia_smi_hint": wsl_nvidia_smi_hint,
        "notes": list(caps.get("notes", [])),
    }
    missing_managed = list(caps.get("missing_managed_tools", []))
    if missing_managed:
        result["missing_managed_tools"] = missing_managed
    if platform == "windows":
        result.update({
            "windows": caps.get("windows", {}),
            "default_shell_hint": caps.get("default_shell_hint", "unknown"),
            "available_shells": caps.get("available_shells", {}),
        })
    elif caps.get("truncated"):
        result["truncated"] = True
        result["complete"] = False
        if caps.get("error"):
            result["error"] = caps["error"]
    return result


def op_host_probe(
    target: str,
    *,
    port: int | None = None,
    root: str = "",
    paths: list[str] = (),
    ssh_mux: str | None = None,
    config: str | Path | None = None,
) -> dict:
    """Strictly read-only capability-tiered probe of an SSH target (POSIX shell tier + Windows read-only detection)."""
    cfg_path = resolve_config_path(config)
    clean_target = ssh_target(target, "target")
    if port is not None and (isinstance(port, bool) or not isinstance(port, int) or not (1 <= port <= 65535)):
        raise ValueError("--port must be an integer between 1 and 65535")
    root_cfg = remote_path(root, "root") if root else DEFAULT_REMOTE_ROOT
    norm_paths = [validate_path_entry(p, "host.path", allow_relative=False) for p in paths]
    default_base = clean_target.split("@", 1)[1] if "@" in clean_target else clean_target
    suggested_name = sanitize_id(default_base, "server")
    existing_matches, matched_mux = _existing_probe_matches(cfg_path, clean_target, port)
    effective_mux = (
        validate_host_ssh_mux(ssh_mux, "ssh_mux")
        if ssh_mux is not None
        else (matched_mux or DEFAULT_SSH_MUX)
    )
    probe_host = {
        "name": suggested_name,
        "ssh": clean_target,
        "port": port,
        "root": root_cfg,
        "path": norm_paths,
        "gpu": None,
        "ssh_mux": effective_mux,
        "shell": DEFAULT_SHELL,
    }
    caps = shell_probe.probe_host_capabilities(
        probe_host, root_cfg=root_cfg, paths=norm_paths, timeout=15.0,
    )
    platform = caps.get("platform", "unknown")
    tools = _probe_tool_map(caps)
    missing_tools = [t for t, found in tools.items() if not found]
    resolved_root = caps.get("root_resolved") or root_cfg
    root_state = caps.get("root_state", "unknown")
    root_error = caps.get("root_error", "")
    root_validation = caps.get("root_validation", "shell_advisory")
    shell_ready = bool(caps.get("shell_ready"))
    managed_ready = bool(caps.get("managed_ready"))
    gpus: list = []
    python_version = "" if platform == "windows" else caps.get("python_version", "")
    system = {} if platform == "windows" else _probe_system_info(caps)
    filesystems = [] if platform == "windows" else caps.get("resources", {}).get("filesystems", [])
    wsl_hint = ""
    if platform != "windows" and caps.get("managed_ready"):
        probe = transport.ssh_call(probe_host, "probe_init", {"root": root_cfg}, timeout=30, read_only_transport=True)
        caps = {
            **caps,
            "root_resolved": probe["resolved_root"],
            "root_state": probe.get("root_state", "unknown"),
            "root_error": probe.get("root_error", ""),
            "root_validation": "worker_authoritative",
        }
        resolved_root = probe["resolved_root"]
        root_state = probe.get("root_state", "unknown")
        root_error = probe.get("root_error", "")
        root_validation = "worker_authoritative"
        tools = probe["tools"]
        missing_tools = probe["missing_tools"]
        gpus = probe.get("gpus", [])
        python_version = probe.get("python_version", "")
        system = probe.get("system", {})
        filesystems = probe.get("filesystems", [])
        wsl_hint = probe.get("wsl_nvidia_smi_hint", "")
        shell_ready = bool(caps.get("shell_ready"))
        managed_ready = True
    return _shape_host_probe_result(
        clean_target=clean_target,
        port=port,
        root_cfg=root_cfg,
        suggested_name=suggested_name,
        existing_matches=existing_matches,
        ssh_mux=effective_mux,
        caps=caps,
        platform=platform,
        resolved_root=resolved_root,
        root_state=root_state,
        root_error=root_error,
        root_validation=root_validation,
        shell_ready=shell_ready,
        managed_ready=managed_ready,
        tools=tools,
        missing_tools=missing_tools,
        gpus=gpus,
        python_version=python_version,
        system=system,
        filesystems=filesystems,
        wsl_nvidia_smi_hint=wsl_hint,
    )


def _updated_gpu_config(
    host_name: str,
    base: dict | None,
    *,
    gpus: list[int] | None,
    clear_gpus: bool,
    locks_dir: str,
    clear_locks_dir: bool,
    new_root: str,
) -> dict | None:
    if clear_gpus:
        return None
    old_gpu = base["gpu"] if base is not None else None
    old_default = join_remote_path(base["root"], "locks") if base is not None else ""
    if gpus is not None:
        dev = validate_gpu_indices(gpus, f"hosts.{host_name}.gpu.devices")
        if not dev:
            raise ValueError("gpus must be non-empty (use clear_gpus=True for CPU-only host)")
        if locks_dir:
            ldir = remote_path(locks_dir, f"hosts.{host_name}.gpu.locks_dir")
        elif clear_locks_dir:
            ldir = join_remote_path(new_root, "locks")
        elif old_gpu is not None and old_gpu.get("locks_dir") and old_gpu["locks_dir"] != old_default:
            ldir = old_gpu["locks_dir"]
        else:
            ldir = join_remote_path(new_root, "locks")
        return {"devices": dev, "locks_dir": ldir}
    if old_gpu is not None:
        if locks_dir:
            ldir = remote_path(locks_dir, f"hosts.{host_name}.gpu.locks_dir")
        elif clear_locks_dir:
            ldir = join_remote_path(new_root, "locks")
        elif old_gpu["locks_dir"] == old_default:
            ldir = join_remote_path(new_root, "locks")
        else:
            ldir = old_gpu["locks_dir"]
        return {"devices": list(old_gpu["devices"]), "locks_dir": ldir}
    if locks_dir or clear_locks_dir:
        raise ValueError("locks_dir requires a GPU-configured host (pass gpus=[...])")
    return None


def op_host_upsert(
    name: str,
    *,
    ssh: str = "",
    port: int | None = None,
    clear_port: bool = False,
    root: str = "",
    gpus: list[int] | None = None,
    clear_gpus: bool = False,
    locks_dir: str = "",
    clear_locks_dir: bool = False,
    paths: list[str] | None = None,
    add_paths: list[str] = (),
    remove_paths: list[str] = (),
    env_vars: dict[str, str] | None = None,
    unset_env: list[str] = (),
    note: str | None = None,
    default: bool = False,
    replace: bool = False,
    ssh_mux: str | None = None,
    shell: str | None = None,
    config: str | Path | None = None,
) -> dict:
    """Atomically create or merge-update a host entry in hosts.toml without clobbering unrelated fields."""
    host_name = identifier(name, "name")
    if port is not None and clear_port:
        raise ValueError("Cannot combine port and clear_port")
    if port is not None and (isinstance(port, bool) or not isinstance(port, int) or not (1 <= port <= 65535)):
        raise ValueError("port must be an integer between 1 and 65535")
    if gpus is not None and clear_gpus:
        raise ValueError("Cannot combine gpus and clear_gpus")
    if locks_dir and clear_locks_dir:
        raise ValueError("Cannot combine locks_dir and clear_locks_dir")
    if clear_gpus and (locks_dir or clear_locks_dir):
        raise ValueError("Cannot combine clear_gpus with locks_dir/clear_locks_dir")
    if ssh_mux is not None:
        validate_host_ssh_mux(ssh_mux, "ssh_mux")
    if shell is not None:
        validate_host_shell(shell, "shell")

    cfg_path = resolve_config_path(config)
    cfg_path = cfg_path.parent.resolve() / cfg_path.name
    check_directory_chain(cfg_path.parent, "Host configuration directory", trusted=True)
    cfg_path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)

    with open_lock(cfg_path.with_name(f".{cfg_path.name}.lock")) as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        if cfg_path.is_symlink():
            raise ValueError(f"Refusing to update symlink host config: {cfg_path}")
        current_default, updated_hosts = load_hosts_config(cfg_path) if cfg_path.exists() else (None, {})
        existed = host_name in updated_hosts
        base = None if (replace or not existed) else updated_hosts[host_name]

        if ssh:
            new_ssh = ssh_target(ssh, f"hosts.{host_name}.ssh")
        elif base is not None:
            new_ssh = base["ssh"]
        else:
            raise ValueError(f"Creating host {host_name!r} requires 'ssh'")

        if clear_port:
            new_port = None
        elif port is not None:
            new_port = port
        else:
            new_port = base["port"] if base is not None else None

        new_root = remote_path(root, f"hosts.{host_name}.root") if root else (base["root"] if base is not None else DEFAULT_REMOTE_ROOT)

        new_note = note if note is not None else (base.get("note", "") if base is not None else "")
        if not isinstance(new_note, str) or any(ord(c) < 32 for c in new_note):
            raise ValueError("note must be a single-line string without control chars")

        base_paths = list(base["path"]) if base is not None else []
        new_paths = _apply_path_mutations(
            base_paths, paths=paths, add_paths=add_paths, remove_paths=remove_paths,
            label=f"hosts.{host_name}.path", allow_relative=False,
        )
        new_gpu = _updated_gpu_config(
            host_name, base,
            gpus=gpus, clear_gpus=clear_gpus,
            locks_dir=locks_dir, clear_locks_dir=clear_locks_dir,
            new_root=new_root,
        )
        gpu_managed = new_gpu is not None
        new_env = dict(base["env"]) if base is not None else {}
        for k in unset_env:
            new_env.pop(k, None)
        if env_vars:
            new_env.update(check_env_map(env_vars, f"hosts.{host_name}.env", reject_reserved=True, gpu_managed=gpu_managed))
        else:
            check_env_map(new_env, f"hosts.{host_name}.env", reject_reserved=True, gpu_managed=gpu_managed)

        updated_hosts[host_name] = {
            "name": host_name,
            "ssh": new_ssh,
            "port": new_port,
            "root": new_root,
            "note": new_note,
            "path": new_paths,
            "env": new_env,
            "gpu": new_gpu,
            "ssh_mux": (
                ssh_mux if ssh_mux is not None
                else (base.get("ssh_mux", DEFAULT_SSH_MUX) if base is not None else DEFAULT_SSH_MUX)
            ),
            "shell": (
                shell if shell is not None
                else (base.get("shell", DEFAULT_SHELL) if base is not None else DEFAULT_SHELL)
            ),
        }
        chosen_default = host_name if (default or current_default is None) else current_default
        write_private_text(cfg_path, render_hosts_toml(chosen_default, updated_hosts))
        saved_entry = updated_hosts[host_name]

    return {
        "config_path": str(cfg_path),
        "created": not existed,
        "host": host_name,
        "default_host": chosen_default,
        "ssh": saved_entry["ssh"],
        "port": saved_entry["port"],
        "root": saved_entry["root"],
        "note": saved_entry["note"],
        "path": saved_entry["path"],
        "env_keys": sorted(saved_entry["env"]),
        "gpu": saved_entry["gpu"],
        "ssh_mux": saved_entry.get("ssh_mux", DEFAULT_SSH_MUX),
        "shell": saved_entry.get("shell", DEFAULT_SHELL),
    }


def op_host_add_probe(
    target: str,
    *,
    name: str = "",
    port: int | None = None,
    root: str = "",
    note: str = "",
    default: bool = False,
    replace: bool = False,
    ssh_mux: str | None = None,
    shell: str | None = None,
    config: str | Path | None = None,
) -> dict:
    """Probe an SSH target read-only and save it into hosts.toml (`remote-run host add --probe`)."""
    cfg_path = resolve_config_path(config)
    clean_target = ssh_target(target, "target")
    if port is not None and (isinstance(port, bool) or not isinstance(port, int) or not (1 <= port <= 65535)):
        raise ValueError("--port must be an integer between 1 and 65535")
    if ssh_mux is not None:
        validate_host_ssh_mux(ssh_mux, "ssh_mux")
    if shell is not None:
        validate_host_shell(shell, "shell")
    default_base = clean_target.split("@", 1)[1] if "@" in clean_target else clean_target
    host_name = identifier(name, "name") if name else sanitize_id(default_base, "server")
    root_cfg = remote_path(root, "root") if root else DEFAULT_REMOTE_ROOT

    if cfg_path.exists():
        _, existing_hosts = load_hosts_config(cfg_path)
        if host_name in existing_hosts and not replace:
            raise ValueError(f"Host {host_name!r} already exists in {cfg_path}; pass --replace to overwrite")

    probe = op_host_probe(clean_target, port=port, root=root_cfg, ssh_mux=ssh_mux, config=cfg_path)
    platform = probe.get("platform", "unknown")
    if platform == "windows":
        hint = probe.get("default_shell_hint", "unknown")
        raise ValueError(
            "Refusing host add for Windows host: managed worker and Direct Shell Plane Windows support "
            f"is planned for Phase 2 (default_shell_hint={hint}). Probe succeeded read-only; no host was written."
        )
    shell_ready = bool(probe.get("shell_ready", False))
    managed_ready = bool(probe.get("managed_ready", False))
    warnings: list[str] = []
    if not shell_ready:
        missing = probe.get("missing_tools") or probe.get("missing_managed_tools") or []
        raise ValueError(f"Compute host missing required tool(s): {', '.join(missing) if missing else 'unknown'}")
    if managed_ready and probe.get("missing_tools"):
        raise ValueError(f"Compute host missing required tool(s): {', '.join(probe['missing_tools'])}")

    observed_gpus = list(probe.get("gpus", [])) if managed_ready else []
    gpu_indices = [g["index"] for g in observed_gpus if isinstance(g.get("index"), int)]
    init_paths = [probe["wsl_nvidia_smi_hint"]] if (managed_ready and probe.get("wsl_nvidia_smi_hint")) else []
    if not managed_ready:
        missing_managed = probe.get("missing_managed_tools") or probe.get("missing_tools") or []
        warnings.append(
            "Shell-only POSIX host: managed worker tooling missing"
            + (f" ({', '.join(missing_managed)})" if missing_managed else "")
            + "; host added for direct shell usage (`remote-run ssh`) only"
        )
    up = op_host_upsert(
        host_name,
        ssh=clean_target,
        port=port,
        clear_port=(port is None and replace),
        root=root_cfg,
        gpus=gpu_indices if gpu_indices else None,
        clear_gpus=((not gpu_indices and replace) or (not managed_ready and replace)),
        paths=init_paths,
        note=note,
        default=default,
        replace=replace,
        ssh_mux=ssh_mux,
        shell=shell,
        config=cfg_path,
    )
    return {
        "config_path": up["config_path"],
        "created": up["created"],
        "host": host_name,
        "default_host": up["default_host"],
        "ssh": clean_target,
        "port": port,
        "root": root_cfg,
        "resolved_root": probe.get("resolved_root", root_cfg),
        "note": up["note"],
        "gpus": observed_gpus,
        "tools": probe.get("tools", {}),
        "python_version": probe.get("python_version", ""),
        "system": probe.get("system", {}),
        "filesystems": probe.get("filesystems", []),
        "ssh_mux": up.get("ssh_mux", ssh_mux or DEFAULT_SSH_MUX),
        "shell": up.get("shell", shell or DEFAULT_SHELL),
        "platform": platform,
        "os_family": probe.get("os_family", "unknown"),
        "shell_ready": shell_ready,
        "managed_ready": managed_ready,
        "warnings": warnings,
    }


def op_host_rm(name: str, *, config: str | Path | None = None) -> dict:
    """Atomically remove a host entry from hosts.toml (unlinks hosts.toml if the last host is removed)."""
    host_name = identifier(name, "name")
    cfg_path = resolve_config_path(config)
    cfg_path = cfg_path.parent.resolve() / cfg_path.name
    if not cfg_path.parent.is_dir():
        return {"removed": False, "existed": False, "host": host_name, "config_path": str(cfg_path), "file_deleted": False, "default_host": None}
    check_directory_chain(cfg_path.parent, "Host configuration directory", trusted=True)
    with open_lock(cfg_path.with_name(f".{cfg_path.name}.lock")) as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        if cfg_path.is_symlink():
            raise ValueError(f"Refusing to update symlink host config: {cfg_path}")
        if not cfg_path.exists():
            return {"removed": False, "existed": False, "host": host_name, "config_path": str(cfg_path), "file_deleted": False, "default_host": None}
        current_default, hosts = load_hosts_config(cfg_path)
        if host_name not in hosts:
            return {"removed": False, "existed": False, "host": host_name, "config_path": str(cfg_path), "file_deleted": False, "default_host": current_default}
        updated = {k: v for k, v in hosts.items() if k != host_name}
        if not updated:
            cfg_path.unlink(missing_ok=True)
            return {"removed": True, "existed": True, "host": host_name, "config_path": str(cfg_path), "file_deleted": True, "default_host": None}
        new_default = current_default if current_default in updated else (next(iter(updated)) if len(updated) == 1 else None)
        write_private_text(cfg_path, render_hosts_toml(new_default, updated))
        return {
            "removed": True,
            "existed": True,
            "host": host_name,
            "config_path": str(cfg_path),
            "file_deleted": False,
            "default_host": new_default,
        }


def _resolve_bind_target(
    host: str,
    loaded: dict,
    hosts: dict,
    *,
    default: bool,
    scope: str,
    workspace: str,
    replace: bool,
) -> tuple[str, str]:
    target_host = identifier(host, "host") if host else loaded["default_host"]
    if default and not target_host:
        raise ValueError("--default requires --host (or an existing default_host in this scope)")
    if target_host and target_host not in hosts:
        raise ValueError(f"Unknown host {target_host!r}; configured: {', '.join(hosts)}")
    new_ws = identifier(workspace, "workspace") if workspace else (
        "" if (replace and not target_host and scope == "checkout") else (loaded["workspace"] if scope == "checkout" else "")
    )
    return target_host, new_ws


def _build_bind_slot(
    target_host: str,
    *,
    hosts: dict,
    hosts_map: dict,
    replace: bool,
    gpus: list[int] | None,
    clear_gpus: bool,
    note: str | None,
    paths: list[str] | None,
    add_paths: list[str] | tuple[str, ...],
    remove_paths: list[str] | tuple[str, ...],
    env_vars: dict[str, str] | None,
    unset_env: list[str] | tuple[str, ...],
) -> dict:
    gpu_managed = hosts[target_host]["gpu"] is not None
    target_ep = host_endpoint_id(hosts[target_host])
    old_slot = None if replace else hosts_map.get(target_host)
    ep_changed = bool(old_slot is not None and old_slot.get("host_endpoint") != target_ep)
    if old_slot is None or ep_changed:
        base_gpus = None
        base_note = ""
        base_paths: list[str] = []
        base_env: dict[str, str] = {}
    else:
        base_gpus = old_slot["gpus"]
        base_note = old_slot["note"]
        base_paths = list(old_slot["path"])
        base_env = dict(old_slot["env"])

    if clear_gpus:
        new_gpus = None
    elif gpus is not None:
        new_gpus = validate_gpu_indices(gpus, "gpus")
    else:
        new_gpus = base_gpus

    new_note = note if note is not None else base_note
    if not isinstance(new_note, str) or any(ord(c) < 32 for c in new_note):
        raise ValueError("note must be a single-line string without control chars")
    new_paths = _apply_path_mutations(
        base_paths, paths=paths, add_paths=add_paths, remove_paths=remove_paths,
        label="binding.path", allow_relative=True,
    )
    new_env = dict(base_env)
    for k in unset_env:
        new_env.pop(k, None)
    if env_vars:
        new_env.update(check_env_map(env_vars, "binding.env", reject_reserved=True, gpu_managed=gpu_managed))
    else:
        check_env_map(new_env, "binding.env", reject_reserved=True, gpu_managed=gpu_managed)

    if new_gpus:
        if not gpu_managed:
            raise ValueError(f"Host {target_host!r} has no [gpu] configured; cannot bind gpus {new_gpus}")
        declared = hosts[target_host]["gpu"]["devices"]
        for idx in new_gpus:
            if idx not in declared:
                raise ValueError(f"GPU {idx} is not in hosts.{target_host}.gpu.devices {declared}")
    return {
        "host_endpoint": target_ep,
        "gpus": new_gpus,
        "note": new_note,
        "path": new_paths,
        "env": new_env,
    }


def _mutate_binding(
    loaded: dict,
    *,
    hosts: dict,
    scope: str,
    host: str,
    workspace: str,
    default: bool,
    replace: bool,
    gpus: list[int] | None,
    clear_gpus: bool,
    note: str | None,
    paths: list[str] | None,
    add_paths: list[str] | tuple[str, ...],
    remove_paths: list[str] | tuple[str, ...],
    env_vars: dict[str, str] | None,
    unset_env: list[str] | tuple[str, ...],
    edited_host_box: dict,
) -> dict:
    target_host, new_ws = _resolve_bind_target(
        host, loaded, hosts, default=default, scope=scope, workspace=workspace, replace=replace,
    )
    edited_host_box["host"] = target_host
    hosts_map = {h: dict(s) for h, s in loaded["hosts"].items()}
    has_host_mutation = bool(
        gpus is not None or clear_gpus or note is not None or paths is not None
        or add_paths or remove_paths or env_vars or unset_env
    )
    if has_host_mutation and not target_host:
        raise ValueError("Setting host-specific fields (gpus/path/env/note) requires --host")
    if target_host:
        hosts_map[target_host] = _build_bind_slot(
            target_host,
            hosts=hosts,
            hosts_map=hosts_map,
            replace=replace,
            gpus=gpus,
            clear_gpus=clear_gpus,
            note=note,
            paths=paths,
            add_paths=add_paths,
            remove_paths=remove_paths,
            env_vars=env_vars,
            unset_env=unset_env,
        )
    if default:
        new_default = target_host
    elif loaded["default_host"]:
        new_default = loaded["default_host"]
    elif target_host:
        new_default = target_host
    else:
        new_default = ""
    return {
        "default_host": new_default,
        "workspace": new_ws,
        "hosts": hosts_map,
    }


def op_bind(
    repo: str | Path,
    *,
    scope: str = "repo",
    host: str = "",
    workspace: str = "",
    gpus: list[int] | None = None,
    clear_gpus: bool = False,
    note: str | None = None,
    venv: str = "",
    paths: list[str] | None = None,
    add_paths: list[str] = (),
    remove_paths: list[str] = (),
    env_vars: dict[str, str] | None = None,
    unset_env: list[str] = (),
    default: bool = False,
    replace: bool = False,
    config: str | Path | None = None,
) -> dict:
    if scope not in ("repo", "checkout"):
        raise ValueError("scope must be 'repo' or 'checkout'")
    if scope == "repo" and workspace:
        raise ValueError("--workspace is only allowed for checkout-scoped bindings (not --scope repo)")
    if clear_gpus and gpus is not None:
        raise ValueError("Cannot combine --gpus and --clear-gpus")

    eff_paths = list(paths) if paths is not None else None
    eff_add_paths = list(add_paths)
    eff_env = dict(env_vars) if env_vars else None
    if venv:
        norm_venv = remote_path(venv, "venv")
        if not norm_venv.startswith("/"):
            raise ValueError("--venv requires an absolute remote path (e.g. /opt/venv); '~' is not expanded in VIRTUAL_ENV")
        venv_bin = join_remote_path(norm_venv, "bin")
        if eff_paths is not None:
            if venv_bin not in eff_paths:
                eff_paths.insert(0, venv_bin)
        elif venv_bin not in eff_add_paths:
            eff_add_paths.insert(0, venv_bin)
        eff_env = dict(eff_env or {})
        eff_env.setdefault("VIRTUAL_ENV", norm_venv)

    cfg_path = resolve_config_path(config)
    _, hosts = load_hosts_config(cfg_path)
    repo_ctx = resolve_repo_context(Path(repo))
    key = repo_ctx["repo_binding_key"] if scope == "repo" else repo_ctx["checkout_binding_key"]
    edited_host_box = {"host": ""}

    def mutate(loaded: dict) -> dict:
        return _mutate_binding(
            loaded,
            hosts=hosts,
            scope=scope,
            host=host,
            workspace=workspace,
            default=default,
            replace=replace,
            gpus=gpus,
            clear_gpus=clear_gpus,
            note=note,
            paths=eff_paths,
            add_paths=eff_add_paths,
            remove_paths=remove_paths,
            env_vars=eff_env,
            unset_env=unset_env,
            edited_host_box=edited_host_box,
        )

    saved, data = update_binding_atomic(scope, key, mutate)
    edited_host = edited_host_box["host"]
    slot = data["hosts"].get(edited_host) if edited_host else None
    return {
        "bound": True,
        "scope": scope,
        "file": str(saved),
        "repo_root": str(repo_ctx["repo_root"]),
        "host": edited_host,
        "default_host": data["default_host"],
        "bound_hosts": sorted(data["hosts"]),
        "workspace": data["workspace"],
        "gpus": slot["gpus"] if slot else None,
        "note": slot["note"] if slot else "",
        "path": slot["path"] if slot else [],
        "env_keys": sorted(slot["env"]) if slot else [],
    }


def op_bind_rm(repo: str | Path, *, scope: str = "repo", host: str = "") -> dict:
    if scope not in ("repo", "checkout"):
        raise ValueError("scope must be 'repo' or 'checkout'")
    repo_ctx = resolve_repo_context(Path(repo))
    key = repo_ctx["repo_binding_key"] if scope == "repo" else repo_ctx["checkout_binding_key"]
    path, existed, file_deleted = delete_binding(scope, key, host=host)
    return {
        "unbound": True,
        "scope": scope,
        "host": host,
        "file": str(path),
        "existed": existed,
        "file_deleted": file_deleted,
    }


def op_bind_inspect(
    *,
    repo: str | Path | None = None,
    host: str | None = None,
    workspace: str = "",
    gpus: list[int] | None = None,
    no_gpu: bool = False,
    paths: list[str] = (),
    env_vars: dict[str, str] | None = None,
    max_untracked_mib: int | None = None,
    config: str | Path | None = None,
) -> dict:
    cfg_path = resolve_config_path(config)
    resolved = resolve_effective_config(
        cfg_path,
        repo_dir=Path(repo) if repo is not None else None,
        cli_host=host,
        workspace_override=workspace,
        cli_gpus=gpus,
        cli_no_gpu=no_gpu,
        cli_paths=list(paths),
        cli_env=env_vars or {},
        max_untracked_mib=max_untracked_mib,
        inspect_dirty=False,
    )
    return redact_config_view(resolved)
