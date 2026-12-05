"""Unified typed service layer shared by both CLI (remote_run.py) and MCP (remote_run_mcp.py)."""
from __future__ import annotations

import base64
import codecs
from concurrent.futures import ThreadPoolExecutor
from contextlib import nullcontext, suppress
from datetime import datetime, timezone
import fcntl
import json
import math
import os
from pathlib import Path
import shlex
import subprocess
import sys
import time
from uuid import uuid4

from remote_worker import (
    DEFAULT_REMOTE_ROOT,
    TERMINAL,
    check_directory_chain,
    check_env_map,
    identifier,
    join_remote_path,
    open_lock,
    private_directory,
    remote_path,
    validate_gpu_indices,
    validate_path_entry,
    write_private_text,
)
from remote_run_local import placement
from remote_run_local.config import (
    default_hosts_config_path,
    delete_binding,
    derive_project_identity,
    host_endpoint_id,
    load_binding,
    load_hosts_config,
    load_project_config,
    redact_config_view,
    render_hosts_toml,
    resolve_effective_config,
    resolve_repo_context,
    resolve_workspace_info,
    sanitize_id,
    select_host_from_catalog,
    ssh_target,
    update_binding_atomic,
)
from remote_run_local.transfer import pull_run_files, push_data, sync_workspace, transfer_between_hosts
from remote_run_local.transport import evict_ssh_control, local_cache_dir, ssh_call, workspace_lease


_RUN_INDEX_LIMIT = 500


def _record_run_host(run_id: str, host_name: str, cfg_path: Path, project_id: str = "") -> None:
    """Best-effort local hint ledger mapping run_id -> host (remote host remains authoritative)."""
    if not run_id or not host_name:
        return
    with suppress(OSError, ValueError):
        state_dir = local_cache_dir("state")
        private_directory(state_dir)
        index_path = state_dir / "run-index.jsonl"
        cfg_str = str(cfg_path)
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
        index_path = local_cache_dir("state") / "run-index.jsonl"
        if not index_path.exists() or index_path.is_symlink() or not index_path.is_file():
            return None
        cfg_str = str(cfg_path)
        fallback: str | None = None
        lines = index_path.read_text(encoding="utf-8", errors="replace").splitlines()
        for line in reversed(lines):
            if not line.strip():
                continue
            try:
                obj = json.loads(line)
            except json.JSONDecodeError:
                continue
            if not isinstance(obj, dict) or obj.get("run_id") != run_id:
                continue
            hname = obj.get("host")
            if not isinstance(hname, str) or hname not in valid_hosts:
                continue
            if obj.get("config") == cfg_str:
                return hname
            if fallback is None:
                fallback = hname
        return fallback
    return None


def resolve_config_path(explicit: str | Path | None = None) -> Path:
    if explicit is not None and str(explicit):
        return Path(explicit)
    return default_hosts_config_path()


def _other_bound_hosts(resolved: dict | None, current_host: str) -> list[str]:
    if resolved is None:
        return []
    bound_hosts = (resolved.get("bindings") or {}).get("bound_hosts") or {}
    return sorted(
        h for h, info in bound_hosts.items()
        if h != current_host and info.get("in_catalog") and info.get("active", info.get("endpoint_ok"))
    )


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
        prefix.extend(["--config", str(config_path.absolute())])
    prefix.extend(["--host", host["name"]])
    status_cmd = shlex.join([*prefix, "status", run_id, "--wait", "30"])
    until_done_cmd = shlex.join([*prefix, "status", run_id, "--until-done"])
    cancel_cmd = shlex.join([*prefix, "cancel", run_id])
    base = (
        f"Check with `{status_cmd}`, wait to completion via CLI `{until_done_cmd}` "
        f"(omit --offset to return final tail; keep at most one watcher per run_id), or cancel with `{cancel_cmd}`"
    )
    if isinstance(state, dict) and state.get("status") == "queued" and state.get("waiting_for_lock"):
        details = state.get("blocked_by_details")
        holders = state.get("blocked_by_runs") or []
        alt = (
            f" Other bound host(s) for this repo: {', '.join(other_bound_hosts)} "
            "(check availability with remote_doctor all_hosts=true; cancel and re-submit there if idle and suitable)."
            if other_bound_hosts else ""
        )
        formatted_holders: list[str] = []
        if isinstance(details, list) and details:
            for item in details[:3]:
                if not isinstance(item, dict):
                    continue
                rid = _clean_note_token(item.get("run_id"), 64)
                if not rid:
                    continue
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
                formatted_holders.append(f"{rid} [{', '.join(meta_parts)}]" if meta_parts else rid)
            if len(details) > 3:
                formatted_holders.append(f"+{len(details) - 3} more")
        elif isinstance(holders, list) and holders:
            formatted_holders = [tok for h in holders[:3] if (tok := _clean_note_token(h, 64))]
            if len(holders) > 3:
                formatted_holders.append(f"+{len(holders) - 3} more")
        if formatted_holders:
            return f"Queued waiting for GPU lock (held by {', '.join(formatted_holders)}); starts automatically once free.{alt} {base}"
        return f"Queued waiting for GPU lock; starts automatically once free.{alt} {base}"
    return base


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


def op_hosts(*, config: str | Path | None = None) -> dict:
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


def op_host_probe(
    target: str,
    *,
    port: int | None = None,
    root: str = "",
    paths: list[str] = (),
    config: str | Path | None = None,
) -> dict:
    """Strictly read-only probe of an SSH target (OS/WSL2, CPU/RAM, disks, GPUs, base tools) before writing hosts.toml."""
    cfg_path = resolve_config_path(config)
    clean_target = ssh_target(target, "target")
    if port is not None and (isinstance(port, bool) or not isinstance(port, int) or not (1 <= port <= 65535)):
        raise ValueError("--port must be an integer between 1 and 65535")
    root_cfg = remote_path(root, "root") if root else DEFAULT_REMOTE_ROOT
    norm_paths = [validate_path_entry(p, "host.path", allow_relative=False) for p in paths]
    default_base = clean_target.split("@", 1)[1] if "@" in clean_target else clean_target
    suggested_name = sanitize_id(default_base, "server")

    probe_host = {"name": suggested_name, "ssh": clean_target, "port": port, "root": root_cfg, "path": norm_paths, "gpu": None}
    probe = ssh_call(probe_host, "probe_init", {"root": root_cfg}, timeout=30, read_only_transport=True)

    existing_matches: list[str] = []
    if cfg_path.is_file():
        _, existing_hosts = load_hosts_config(cfg_path)
        for hname, h in existing_hosts.items():
            if h["ssh"] == clean_target and h.get("port") == port:
                existing_matches.append(hname)

    return {
        "ssh": clean_target,
        "port": port,
        "root": root_cfg,
        "resolved_root": probe["resolved_root"],
        "root_state": probe.get("root_state", "unknown"),
        "root_error": probe.get("root_error", ""),
        "suggested_name": suggested_name,
        "existing_matches": existing_matches,
        "tools": probe["tools"],
        "missing_tools": probe["missing_tools"],
        "gpus": probe.get("gpus", []),
        "python_version": probe.get("python_version", ""),
        "system": probe.get("system", {}),
        "filesystems": probe.get("filesystems", []),
        "wsl_nvidia_smi_hint": probe.get("wsl_nvidia_smi_hint", ""),
    }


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

        old_gpu = base["gpu"] if base is not None else None
        if clear_gpus:
            new_gpu = None
        elif gpus is not None:
            dev = validate_gpu_indices(gpus, f"hosts.{host_name}.gpu.devices")
            if not dev:
                raise ValueError("gpus must be non-empty (use clear_gpus=True for CPU-only host)")
            if locks_dir:
                ldir = remote_path(locks_dir, f"hosts.{host_name}.gpu.locks_dir")
            elif clear_locks_dir:
                ldir = join_remote_path(new_root, "locks")
            elif old_gpu is not None and old_gpu.get("locks_dir") and old_gpu["locks_dir"] != join_remote_path(base["root"], "locks"):
                ldir = old_gpu["locks_dir"]
            else:
                ldir = join_remote_path(new_root, "locks")
            new_gpu = {"devices": dev, "locks_dir": ldir}
        elif old_gpu is not None:
            if locks_dir:
                ldir = remote_path(locks_dir, f"hosts.{host_name}.gpu.locks_dir")
            elif clear_locks_dir:
                ldir = join_remote_path(new_root, "locks")
            elif old_gpu["locks_dir"] == join_remote_path(base["root"], "locks"):
                ldir = join_remote_path(new_root, "locks")
            else:
                ldir = old_gpu["locks_dir"]
            new_gpu = {"devices": list(old_gpu["devices"]), "locks_dir": ldir}
        else:
            if locks_dir or clear_locks_dir:
                raise ValueError("locks_dir requires a GPU-configured host (pass gpus=[...])")
            new_gpu = None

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
    }


def op_init(
    target: str,
    *,
    name: str = "",
    port: int | None = None,
    root: str = "",
    note: str = "",
    default: bool = False,
    force: bool = False,
    config: str | Path | None = None,
) -> dict:
    cfg_path = resolve_config_path(config)
    clean_target = ssh_target(target, "target")
    if port is not None and (isinstance(port, bool) or not isinstance(port, int) or not (1 <= port <= 65535)):
        raise ValueError("--port must be an integer between 1 and 65535")
    default_base = clean_target.split("@", 1)[1] if "@" in clean_target else clean_target
    host_name = identifier(name, "name") if name else sanitize_id(default_base, "server")
    root_cfg = remote_path(root, "root") if root else DEFAULT_REMOTE_ROOT

    if cfg_path.exists():
        _, existing_hosts = load_hosts_config(cfg_path)
        if host_name in existing_hosts and not force:
            raise ValueError(f"Host {host_name!r} already exists in {cfg_path}; pass --force to update")

    probe = op_host_probe(clean_target, port=port, root=root_cfg, config=cfg_path)
    if probe["missing_tools"]:
        raise ValueError(f"Compute host missing required tool(s): {', '.join(probe['missing_tools'])}")

    observed_gpus = probe.get("gpus", [])
    gpu_indices = [g["index"] for g in observed_gpus if isinstance(g.get("index"), int)]
    init_paths = [probe["wsl_nvidia_smi_hint"]] if probe.get("wsl_nvidia_smi_hint") else []
    up = op_host_upsert(
        host_name,
        ssh=clean_target,
        port=port,
        clear_port=(port is None and force),
        root=root_cfg,
        gpus=gpu_indices if gpu_indices else None,
        clear_gpus=(not gpu_indices and force),
        paths=init_paths,
        note=note,
        default=default,
        replace=force,
        config=cfg_path,
    )
    return {
        "config_path": up["config_path"],
        "host": host_name,
        "default_host": up["default_host"],
        "ssh": clean_target,
        "port": port,
        "root": root_cfg,
        "resolved_root": probe["resolved_root"],
        "note": up["note"],
        "gpus": observed_gpus,
        "tools": probe["tools"],
        "python_version": probe.get("python_version", ""),
        "system": probe.get("system", {}),
        "filesystems": probe.get("filesystems", []),
    }


def op_bind(
    repo: str | Path,
    *,
    scope: str = "checkout",
    host: str = "",
    workspace: str = "",
    gpus: list[int] | None = None,
    clear_gpus: bool = False,
    note: str | None = None,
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

    cfg_path = resolve_config_path(config)
    _, hosts = load_hosts_config(cfg_path)
    repo_ctx = resolve_repo_context(Path(repo))
    key = repo_ctx["repo_binding_key"] if scope == "repo" else repo_ctx["checkout_binding_key"]
    edited_host_box = {"host": ""}

    def mutate(loaded: dict) -> dict:
        target_host = identifier(host, "host") if host else loaded["default_host"]
        if default and not target_host:
            raise ValueError("--default requires --host (or an existing default_host in this scope)")
        if target_host and target_host not in hosts:
            raise ValueError(f"Unknown host {target_host!r}; configured: {', '.join(hosts)}")
        edited_host_box["host"] = target_host

        hosts_map = {h: dict(s) for h, s in loaded["hosts"].items()}
        new_ws = identifier(workspace, "workspace") if workspace else (
            "" if (replace and not target_host and scope == "checkout") else (loaded["workspace"] if scope == "checkout" else "")
        )

        has_host_mutation = bool(
            gpus is not None or clear_gpus or note is not None or paths is not None
            or add_paths or remove_paths or env_vars or unset_env
        )
        if has_host_mutation and not target_host:
            raise ValueError("Setting host-specific fields (gpus/path/env/note) requires --host")

        if target_host:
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

            hosts_map[target_host] = {
                "host_endpoint": target_ep,
                "gpus": new_gpus,
                "note": new_note,
                "path": new_paths,
                "env": new_env,
            }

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


def op_unbind(repo: str | Path, *, scope: str = "checkout", host: str = "") -> dict:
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


def op_config(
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


def _doctor_ssh_call(host_cfg: dict, payload: dict, *, timeout: float = 25) -> dict:
    try:
        return ssh_call(host_cfg, "doctor", payload, timeout=timeout, read_only_transport=True)
    except Exception as exc:
        if not _is_transient_transport_error(exc):
            raise
        if not evict_ssh_control(host_cfg):
            raise
        return ssh_call(host_cfg, "doctor", payload, timeout=timeout, read_only_transport=True)


def _prepare_check_paths(specs: list[str] | tuple[str, ...], config_env: dict[str, str]) -> list[str | dict]:
    prepared: list[str | dict] = []
    for raw in specs:
        spec = placement.validate_check_path_spec(raw)
        if spec.startswith("env:"):
            body = spec[len("env:"):]
            var, _, sub = body.partition("/")
            base_val = config_env.get(var, "")
            if not base_val:
                prepared.append({"input": spec, "error": f"env_unset:{var}"})
                continue
            try:
                norm_base = remote_path(base_val, f"env.{var}")
            except ValueError:
                prepared.append({"input": spec, "error": f"env_invalid_path:{var}"})
                continue
            resolved = join_remote_path(norm_base, sub) if sub else norm_base
            prepared.append({"input": spec, "resolved": resolved})
        else:
            prepared.append(spec)
    return prepared


def _dedup_preserve(items: list[str] | tuple[str, ...]) -> list[str]:
    out: list[str] = []
    seen: set[str] = set()
    for x in items:
        if x not in seen:
            seen.add(x)
            out.append(x)
    return out


def _doctor_all_hosts(
    cfg_path: Path,
    *,
    repo: str | Path | None = None,
    workspace: str = "",
    paths: list[str] = (),
    check_cmds: list[str] = (),
    check_paths: list[str] = (),
) -> dict:
    default_host, hosts = load_hosts_config(cfg_path)
    if not hosts:
        raise ValueError(f"No hosts configured in {cfg_path}")
    repo_path = Path(repo) if repo is not None else None
    cli_paths = list(paths)
    cli_cmds = list(check_cmds)
    cli_check_paths = [placement.validate_check_path_spec(p) for p in check_paths]

    preloaded_repo = None
    repo_root_str = ""
    caller_project_id = ""
    caller_workspace_id = ""
    effective_default = default_host or (next(iter(hosts)) if len(hosts) == 1 else "")
    if repo_path is not None:
        repo_ctx = resolve_repo_context(repo_path)
        proj_cfg = load_project_config(repo_ctx["repo_root"])
        repo_bind = load_binding("repo", repo_ctx["repo_binding_key"])
        checkout_bind = load_binding("checkout", repo_ctx["checkout_binding_key"])
        preloaded_repo = (repo_ctx, proj_cfg, repo_bind, checkout_bind)
        repo_root_str = str(repo_ctx["repo_root"])
        caller_project_id, _, _ = derive_project_identity(repo_ctx, proj_cfg)
        caller_workspace_id = resolve_workspace_info(
            repo_ctx, proj_cfg, next(iter(hosts.values())),
            workspace_override=workspace, checkout_workspace=checkout_bind["workspace"],
            inspect_dirty=False, inspect_git_refs=False,
        )["workspace_id"]
        effective_default = (
            checkout_bind["default_host"]
            or repo_bind["default_host"]
            or default_host
            or (next(iter(hosts)) if len(hosts) == 1 else "")
        )

    def _static_slot_summary(hname: str, host_cfg: dict) -> tuple[bool, str]:
        if preloaded_repo is None:
            return False, ""
        _, _, r_bind, c_bind = preloaded_repo
        cat_ep = host_endpoint_id(host_cfg)
        active = False
        note = ""
        for b in (r_bind, c_bind):
            slot = (b.get("hosts") or {}).get(hname)
            if slot is None:
                continue
            has_hb = bool(slot.get("gpus") is not None or slot.get("path") or slot.get("env") or slot.get("note"))
            slot_ok = (slot.get("host_endpoint") == cat_ep) if has_hb else (
                not slot.get("host_endpoint") or slot["host_endpoint"] == cat_ep
            )
            if slot_ok:
                active = True
                if slot.get("note"):
                    note = slot["note"]
        return active, note

    def _probe_one(hname: str) -> dict:
        host_cfg = hosts[hname]
        is_default = (hname == effective_default)
        host_note = host_cfg.get("note", "")
        configured_devices = list(host_cfg["gpu"]["devices"]) if host_cfg.get("gpu") else []
        static_bound, static_note = _static_slot_summary(hname, host_cfg)
        try:
            res_h = resolve_effective_config(
                cfg_path,
                repo_dir=repo_path,
                cli_host=hname,
                workspace_override=workspace,
                cli_paths=cli_paths,
                inspect_dirty=False,
                inspect_git_refs=False,
                _preloaded_catalog=(default_host, hosts),
                _preloaded_repo=preloaded_repo,
            )
        except Exception as exc:
            return {
                "host": hname,
                "status": "config_error",
                "bound": static_bound,
                "is_default": is_default,
                "host_note": host_note,
                "binding_note": static_note,
                "configured_devices": configured_devices,
                "error": str(exc),
            }

        ws = res_h["workspace"]
        bound = bool(res_h["bindings"]["repo"]["active"] or res_h["bindings"]["checkout"]["active"])
        binding_note = res_h["note"]
        bound_gpus = list(res_h["gpus"])
        doctor_payload: dict = {
            "workdir": ws["workdir"] if ws else "",
            "shared_dir": ws["shared_dir"] if ws else "",
            "project_id": ws["project_id"] if ws else "",
            "rel_subdir": ws["rel_subdir"] if ws else "",
            "path_layers": res_h["path_layers"],
            "check_cmds": cli_cmds,
            "session": "",
        }
        if cli_check_paths:
            doctor_payload["check_paths"] = _prepare_check_paths(cli_check_paths, res_h["config_env"])
        try:
            doc = _doctor_ssh_call(res_h["host"], doctor_payload, timeout=25)
        except Exception as exc:
            out_unreach: dict = {
                "host": hname,
                "status": "unreachable",
                "bound": bound,
                "is_default": is_default,
                "host_note": host_note,
                "binding_note": binding_note,
                "configured_devices": configured_devices,
                "error": str(exc),
            }
            if bound_gpus:
                out_unreach["bound_gpus"] = bound_gpus
            return out_unreach

        res_live = doc.get("resources", {})
        gpu_items: list[dict] = []
        for g in ((doc.get("gpu") or {}).get("observed") or []):
            g_out: dict = {
                "index": g.get("index"),
                "name": g.get("name"),
                "memory_free_mib": g.get("memory_free_mib"),
                "memory_used_mib": g.get("memory_used_mib"),
                "memory_mib": g.get("memory_mib"),
                "utilization_gpu_pct": g.get("utilization_gpu_pct"),
                "locked_by_runs": g.get("locked_by_runs", []),
                "lock_free": g.get(
                    "lock_free",
                    not g.get("locked_by_runs") and not g.get("starting_runs") and not g.get("locked_externally"),
                ),
            }
            if g.get("starting_runs"):
                g_out["starting_runs"] = g["starting_runs"]
            if g.get("locked_externally"):
                g_out["locked_externally"] = True
            gpu_items.append(g_out)

        entry: dict = {
            "host": hname,
            "status": doc.get("status", "unknown"),
            "bound": bound,
            "is_default": is_default,
            "host_note": host_note,
            "binding_note": binding_note,
            "workspace_state": doc.get("workspace_state", "none"),
            "is_wsl2": bool(res_live.get("is_wsl2", False)),
            "configured_devices": configured_devices,
            "resources": res_live,
            "active_run_details": _annotate_active_run_details(doc.get("active_run_details"), caller_project_id),
            "gpus": gpu_items,
        }
        gpu_obj = doc.get("gpu")
        if isinstance(gpu_obj, dict):
            idle_cnt = gpu_obj.get("idle_gpu_count")
            if idle_cnt is None:
                idle_items = [
                    g for g in gpu_items
                    if g.get("lock_free") and (not configured_devices or g.get("index") in configured_devices)
                ]
                idle_cnt = len(idle_items)
                gpu_idle = idle_cnt > 0
                max_idle_vram = max(
                    (
                        (g["memory_free_mib"] if g.get("memory_free_mib") is not None else g.get("memory_mib"))
                        for g in idle_items
                        if (g.get("memory_free_mib") is not None or g.get("memory_mib") is not None)
                    ),
                    default=None,
                )
            else:
                gpu_idle = bool(gpu_obj.get("gpu_idle", idle_cnt > 0))
                max_idle_vram = gpu_obj.get("max_idle_gpu_vram_mib")
            entry["idle_gpu_count"] = idle_cnt
            entry["gpu_idle"] = gpu_idle
            entry["max_idle_gpu_vram_mib"] = max_idle_vram
        if bound_gpus:
            entry["bound_gpus"] = bound_gpus
        if doc.get("path_checks"):
            entry["path_checks"] = doc["path_checks"]
        if doc.get("missing_paths"):
            entry["missing_paths"] = doc["missing_paths"]
        if doc.get("active_runs_truncated"):
            entry["active_runs_truncated"] = True
        if doc.get("missing_tools"):
            entry["missing_tools"] = doc["missing_tools"]
        if doc.get("failed_commands"):
            entry["failed_commands"] = doc["failed_commands"]
        if doc.get("gpu_error"):
            entry["gpu_error"] = doc["gpu_error"]
        return entry

    host_names = list(hosts)
    with ThreadPoolExecutor(max_workers=min(8, len(host_names))) as pool:
        summaries = list(pool.map(_probe_one, host_names))

    summaries.sort(key=lambda e: (not e["bound"], not e["is_default"], e["host"]))
    out: dict = {
        "all_hosts": True,
        "repo_root": repo_root_str,
        "default_host": effective_default,
        "hosts": summaries,
    }
    if caller_project_id:
        out["project_id"] = caller_project_id
    if caller_workspace_id:
        out["workspace_id"] = caller_workspace_id
    if not any(e["status"] == "ready" for e in summaries):
        out["_exec_failed"] = True
    return out


def op_doctor(
    *,
    repo: str | Path | None = None,
    host: str | None = None,
    workspace: str = "",
    paths: list[str] = (),
    check_cmds: list[str] = (),
    check_paths: list[str] = (),
    require: dict | None = None,
    policy: str = "fit",
    prefer_hosts: list[str] = (),
    no_gpu: bool = False,
    gpus: list[int] | None = None,
    session: str = "",
    all_hosts: bool = False,
    config: str | Path | None = None,
) -> dict:
    cfg_path = resolve_config_path(config)
    if gpus is not None and no_gpu:
        raise ValueError("Cannot combine gpus with no_gpu")
    want_placement = (
        require is not None
        or policy != "fit"
        or bool(prefer_hosts)
        or no_gpu
        or (gpus is not None)
    )
    if all_hosts:
        if host:
            raise ValueError("Cannot combine all_hosts (--all) with an explicit host")
        if session:
            raise ValueError("Cannot combine all_hosts (--all) with session")
        req_norm = placement.normalize_requirements(require) if want_placement else None
        merged_cmds = _dedup_preserve([*check_cmds, *(req_norm["cmds"] if req_norm else ())])
        merged_paths = _dedup_preserve([*check_paths, *(req_norm["paths"] if req_norm else ())])
        fleet = _doctor_all_hosts(
            cfg_path,
            repo=repo,
            workspace=workspace,
            paths=paths,
            check_cmds=merged_cmds,
            check_paths=merged_paths,
        )
        if want_placement:
            assert req_norm is not None
            if no_gpu:
                want_gpu = False
            elif gpus or req_norm["min_vram_gib"] is not None:
                want_gpu = True
            else:
                want_gpu = any(bool(h.get("bound_gpus")) for h in fleet["hosts"])
            fleet["placement"] = placement.evaluate_fleet(
                fleet,
                require=req_norm,
                want_gpu=want_gpu,
                requested_gpus=gpus,
                policy=policy,
                prefer_hosts=prefer_hosts,
                checking_sync=False,
            )
        return fleet
    if want_placement:
        raise ValueError("Placement evaluation flags (require/policy/prefer_hosts/no_gpu/gpus) require all_hosts (--all) on doctor")
    resolved = resolve_effective_config(
        cfg_path,
        repo_dir=Path(repo) if repo is not None else None,
        cli_host=host,
        workspace_override=workspace,
        cli_paths=list(paths),
        inspect_dirty=False,
        inspect_git_refs=False,
    )
    ws = resolved["workspace"]
    caller_project_id = ws["project_id"] if ws else ""
    doc_payload: dict = {
        "workdir": ws["workdir"] if ws else "",
        "shared_dir": ws["shared_dir"] if ws else "",
        "project_id": caller_project_id,
        "rel_subdir": ws["rel_subdir"] if ws else "",
        "path_layers": resolved["path_layers"],
        "check_cmds": list(check_cmds),
        "session": identifier(session, "session") if session else "",
    }
    if check_paths:
        doc_payload["check_paths"] = _prepare_check_paths(list(check_paths), resolved["config_env"])
    res = _doctor_ssh_call(resolved["host"], doc_payload, timeout=25)
    res["host_origin"] = resolved["host_origin"]
    res["host_note"] = resolved["host"].get("note", "")
    res["note"] = resolved["note"]
    if caller_project_id:
        res["project_id"] = caller_project_id
    if "active_run_details" in res:
        res["active_run_details"] = _annotate_active_run_details(res["active_run_details"], caller_project_id)
    return res


def op_sync(
    repo: str | Path,
    *,
    host: str | None = None,
    workspace: str = "",
    dry_run: bool = False,
    max_untracked_mib: int | None = None,
    config: str | Path | None = None,
) -> dict:
    cfg_path = resolve_config_path(config)
    resolved = resolve_effective_config(
        cfg_path,
        repo_dir=Path(repo),
        cli_host=host,
        workspace_override=workspace,
        max_untracked_mib=max_untracked_mib,
        inspect_dirty=False,
    )
    return sync_workspace(resolved["repo_ctx"]["repo_root"], resolved, dry_run=dry_run)


def op_push(
    source: str | Path,
    *,
    dest: str = "",
    repo: str | Path | None = None,
    host: str | None = None,
    target: str = "shared",
    workspace: str = "",
    overwrite: bool = False,
    compress: bool = False,
    dry_run: bool = False,
    config: str | Path | None = None,
    emit_progress: bool = False,
) -> dict:
    if repo is None:
        raise ValueError("Controlled push requires repo (or default cwd repo)")
    if target == "shared" and workspace:
        raise ValueError("--workspace cannot be combined with --target shared")
    cfg_path = resolve_config_path(config)
    resolved = resolve_effective_config(
        cfg_path,
        repo_dir=Path(repo),
        cli_host=host,
        workspace_override=workspace,
        inspect_dirty=False,
    )
    return push_data(
        resolved["repo_ctx"]["repo_root"],
        resolved,
        Path(source),
        dest=dest,
        target=target,
        overwrite=overwrite,
        compress=compress,
        dry_run=dry_run,
        emit_progress=emit_progress,
    )


def op_transfer(
    from_host: str,
    to_host: str,
    paths: list[str] = (),
    *,
    repo: str | Path | None = None,
    scope: str = "workspace",
    from_workspace: str = "",
    to_workspace: str = "",
    overwrite: bool = False,
    dry_run: bool = False,
    config: str | Path | None = None,
    emit_progress: bool = False,
) -> dict:
    if repo is None:
        raise ValueError("Cross-host transfer requires repo")
    if scope not in ("workspace", "shared"):
        raise ValueError("scope must be 'workspace' or 'shared'")
    if scope == "shared" and (from_workspace or to_workspace):
        raise ValueError("--from-workspace / --to-workspace cannot be combined with --scope shared")
    if not paths:
        raise ValueError("transfer requires at least one relative path")
    cfg_path = resolve_config_path(config)
    from_resolved = resolve_effective_config(
        cfg_path,
        repo_dir=Path(repo),
        cli_host=identifier(from_host, "from_host"),
        workspace_override="" if scope == "shared" else from_workspace,
        inspect_dirty=False,
        inspect_git_refs=False,
    )
    to_resolved = resolve_effective_config(
        cfg_path,
        repo_dir=Path(repo),
        cli_host=identifier(to_host, "to_host"),
        workspace_override="" if scope == "shared" else to_workspace,
        inspect_dirty=False,
        inspect_git_refs=False,
    )
    return transfer_between_hosts(
        from_resolved,
        to_resolved,
        list(paths),
        scope=scope,
        overwrite=overwrite,
        dry_run=dry_run,
        emit_progress=emit_progress,
    )


def wait_for_status(
    host: dict,
    run_id: str,
    wait_sec: float,
    *,
    offset: int | None = None,
    tail_bytes: int = 8192,
    raw_log: bool = False,
    config_path: Path | None = None,
    other_bound_hosts: list[str] | tuple[str, ...] = (),
    return_on_lock_wait_sec: float | None = None,
    return_on_running: bool = False,
) -> dict:
    if not math.isfinite(wait_sec) or wait_sec < 0:
        raise ValueError("--wait must be a finite non-negative number of seconds")
    status_payload: dict = {
        "run_id": run_id,
        "include_log": True,
        "offset": offset,
        "tail_bytes": tail_bytes,
        "raw_log": raw_log,
        "wait_sec": wait_sec,
    }
    if return_on_lock_wait_sec is not None:
        status_payload["return_on_lock_wait_sec"] = return_on_lock_wait_sec
    if return_on_running:
        status_payload["return_on_running"] = True
    res = ssh_call(
        host,
        "status",
        status_payload,
        timeout=max(60, int(wait_sec) + 30),
    )
    res["detached"] = res["status"] not in TERMINAL
    if res["detached"]:
        res["next_action"] = continuation(
            host, run_id, config_path, state=res, other_bound_hosts=other_bound_hosts,
        )
    return res


def wait_until_done(
    host: dict,
    run_id: str,
    *,
    poll_sec: float = 60.0,
    max_retries: int = 20,
    retry_window: float = 600.0,
    offset: int | None = None,
    tail_bytes: int = 8192,
    raw_log: bool = False,
    config_path: Path | None = None,
) -> dict:
    """Wait across bounded chunks with transient SSH retry/backoff until the remote job reaches a terminal state."""
    if isinstance(retry_window, bool) or not isinstance(retry_window, (int, float)) or not math.isfinite(retry_window) or retry_window < 0:
        raise ValueError("--retry-window must be a finite non-negative number of seconds")
    consecutive_errors = 0
    outage_started: float | None = None
    while True:
        try:
            res = wait_for_status(
                host, run_id, poll_sec,
                offset=offset, tail_bytes=tail_bytes, raw_log=raw_log, config_path=config_path,
            )
            consecutive_errors = 0
            outage_started = None
        except Exception as exc:
            if not _is_transient_transport_error(exc):
                raise
            consecutive_errors += 1
            now_m = time.monotonic()
            if outage_started is None:
                outage_started = now_m
            elapsed_outage = now_m - outage_started
            if retry_window == 0 or consecutive_errors > max_retries or elapsed_outage >= retry_window:
                raise
            evict_ssh_control(host)
            delay = min(60.0, 2.0 * (2 ** min(consecutive_errors - 1, 5)))
            delay = min(delay, max(0.5, float(retry_window) - elapsed_outage))
            time.sleep(delay)
            continue
        if res.get("status") in TERMINAL:
            return res


def output_log_bytes(data: bytes, decoder, *, raw_log: bool, final: bool) -> None:
    if raw_log and hasattr(sys.stdout, "buffer"):
        if data:
            sys.stdout.buffer.write(data)
            sys.stdout.buffer.flush()
    else:
        text = decoder.decode(data, final=final)
        if text:
            sys.stdout.write(text)
            sys.stdout.flush()


def follow_run(host: dict, run_id: str, *, raw_log: bool = False) -> dict:
    offset = 0
    decoder = codecs.getincrementaldecoder("utf-8")(errors="replace")
    while True:
        res = ssh_call(
            host,
            "status",
            {
                "run_id": run_id,
                "include_log": True,
                "offset": offset,
                "tail_bytes": 65536,
                "binary_log": True,
                "wait_sec": 20.0,
                "wake_on_output": True,
            },
            timeout=50,
        )
        log_obj = res.get("log", {})
        data = base64.b64decode(log_obj.get("data", ""))
        terminal = res.get("status") in TERMINAL and not log_obj.get("truncated")
        output_log_bytes(data, decoder, raw_log=raw_log, final=terminal)
        offset = log_obj.get("next_offset", offset)
        if terminal:
            res.pop("log", None)
            res["log_bytes"] = log_obj.get("total_bytes")
            res["detached"] = False
            if res.get("status") in ("failed", "interrupted", "cancelled", "timed_out", "busy"):
                res["_exec_failed"] = True
            return res


def _exec_on_host(
    cfg_path: Path,
    *,
    repo: str | Path | None,
    cli_host: str | None,
    workspace: str,
    remote_dir: str,
    argv: list[str] | None,
    shell: str,
    no_sync: bool,
    no_project: bool,
    session: str,
    wait: float,
    follow: bool,
    gpus: list[int] | None,
    no_gpu: bool,
    paths: list[str],
    env_vars: dict[str, str],
    run_id: str,
    tail_bytes: int,
    raw_log: bool,
    max_untracked_mib: int | None,
    emit_banner: bool,
    effective_if_busy: str,
    timeout_sec: float | None,
    confirm_lock_fast: bool,
) -> dict:
    has_shell = bool(shell)
    resolved = resolve_effective_config(
        cfg_path,
        repo_dir=None if no_project else Path(repo),  # type: ignore[arg-type]
        cli_host=cli_host,
        workspace_override="" if no_project else workspace,
        cli_gpus=gpus,
        cli_no_gpu=no_gpu,
        cli_paths=list(paths),
        cli_env=env_vars,
        max_untracked_mib=max_untracked_mib,
        inspect_dirty=not no_project,
    )
    host_cfg = resolved["host"]

    if no_project:
        adhoc_existing = bool(remote_dir)
        workdir_raw = remote_path(remote_dir, "remote_dir") if remote_dir else join_remote_path(host_cfg["root"], "adhoc")
        ws_info = {
            "project_id": "",
            "project_label": "",
            "workspace_id": "",
            "managed": not adhoc_existing,
            "workdir": workdir_raw,
            "shared_dir": "",
            "rel_subdir": "",
            "in_git": False,
            "root_commit": "",
            "git_commit": "",
            "git_branch": "",
            "git_dirty": False,
        }
    else:
        adhoc_existing = False
        ws_info = resolved["workspace"]

    chosen_run_id = identifier(run_id, "run_id") if run_id else (
        datetime.now(timezone.utc).strftime("rr-%Y%m%dT%H%M%S-") + uuid4().hex[:8]
    )

    if effective_if_busy == "fail" and resolved["gpus"]:
        chk = ssh_call(
            host_cfg,
            "check_gpu_locks",
            {
                "gpus": resolved["gpus"],
                "workdir": ws_info["workdir"] if not no_sync else "",
                "check_active_workdir": (not no_sync and not no_project),
                "run_id": chosen_run_id,
            },
            read_only_transport=True,
        )
        if chk.get("busy"):
            out_busy: dict = {
                "host": host_cfg["name"],
                "run_id": chosen_run_id,
                "status": "busy",
                "submitted": False,
                "detached": False,
                "gpus": resolved["gpus"],
                "reason": chk.get("reason", "gpu_busy"),
                "_exec_failed": True,
            }
            for k in ("busy_gpus", "blocked_by_runs", "blocked_by_details", "active_workdir_runs", "locked_externally"):
                if chk.get(k):
                    out_busy[k] = chk[k]
            return out_busy

    sess_name = identifier(session, "session") if session else ""
    other_hosts = _other_bound_hosts(resolved, host_cfg["name"])
    resume = continuation(host_cfg, chosen_run_id, cfg_path)
    submit_state = "before_submit"
    try:
        lease_ctx = nullcontext(None) if (no_project and not adhoc_existing) else workspace_lease(host_cfg, ws_info["workdir"])
        with lease_ctx as lease:
            rpc = {"lease": lease}
            active_warning: list[str] = []
            workdir = ws_info["workdir"]
            shared_dir = ws_info["shared_dir"]
            skipped_for_existing_run = False
            if not no_sync:
                synced = sync_workspace(resolved["repo_ctx"]["repo_root"], resolved, run_id=chosen_run_id, lease=lease)
                workdir = synced.get("workdir", workdir)
                skipped_for_existing_run = bool(synced.get("skipped_for_existing_run"))
            elif not no_project:
                # Validate existing managed workspace ownership WITHOUT creating an unsynced empty workspace.
                prep = ssh_call(host_cfg, "prepare_workspace", {
                    "workspace": ws_info,
                    "shared_dirs": resolved["sync_policy"]["shared"],
                    "run_id": chosen_run_id,
                    "for_sync": False,
                    "create_if_missing": False,
                }, **rpc)
                active_warning = prep.get("active_runs_warning", [])
                workdir = prep["workdir"]
                shared_dir = prep["shared_dir"]

            request: dict = {
                "host": host_cfg["name"],
                "gpus": resolved["gpus"],
                "path_layers": resolved["path_layers"],
                "config_env": resolved["config_env"],
                "invocation_env": resolved["invocation_env"],
                "workdir": workdir,
                "shared_dir": shared_dir,
                "rel_subdir": ws_info["rel_subdir"],
                "require_workdir": bool(no_sync and not no_project),
                "reuse_only": skipped_for_existing_run,
                "adhoc_existing_dir": adhoc_existing,
                "project_id": ws_info["project_id"],
                "project_label": ws_info.get("project_label", ""),
                "workspace_id": ws_info["workspace_id"],
                "root_commit": ws_info.get("root_commit", ""),
                "git_commit": ws_info.get("git_commit", ""),
                "git_branch": ws_info.get("git_branch", ""),
                "git_dirty": bool(ws_info.get("git_dirty", False)),
                "session": sess_name,
                "session_key": "",  # Derived authoritatively on worker after expanding '~/' in workdir
                "argv": [] if has_shell else list(argv or []),
                "shell": shell if has_shell else "",
                "pull_policy": resolved["pull_policy"],
            }
            if effective_if_busy == "fail":
                request["if_busy"] = "fail"
            if timeout_sec is not None:
                request["timeout_sec"] = float(timeout_sec)

            _record_run_host(chosen_run_id, host_cfg["name"], cfg_path, ws_info["project_id"])
            submit_state = "submitting"
            try:
                receipt = ssh_call(host_cfg, "submit", {"run_id": chosen_run_id, "request": request}, **rpc)
            except Exception as exc:
                msg = str(exc)
                if "exited 1: remote-run:" in msg:
                    raise
                raise RuntimeError(
                    f"Submit of {chosen_run_id} on {host_cfg['name']!r} left unconfirmed after transport/timeout error: {exc}. "
                    f"Check status before retrying: {resume}"
                ) from exc
            submit_state = "submitted"
            if emit_banner:
                print(f"remote-run: run {chosen_run_id} on {host_cfg['name']}. {resume}", file=sys.stderr, flush=True)
        fast_confirm = bool(confirm_lock_fast and wait == 0 and not follow and resolved["gpus"])
        if follow:
            out = follow_run(host_cfg, chosen_run_id, raw_log=raw_log)
        elif wait > 0 or fast_confirm:
            wait_win = 3.0 if fast_confirm else wait
            lwc = 0.5 if fast_confirm else (3.0 if wait > 3.0 else None)
            try:
                out = wait_for_status(
                    host_cfg, chosen_run_id, wait_win, tail_bytes=tail_bytes, raw_log=raw_log,
                    config_path=cfg_path, other_bound_hosts=other_hosts,
                    return_on_lock_wait_sec=lwc,
                    return_on_running=fast_confirm,
                )
            except (subprocess.TimeoutExpired, RuntimeError, OSError) as exc:
                out = {
                    "host": host_cfg["name"],
                    **receipt,
                    "detached": True,
                    "wait_error": str(exc),
                    "next_action": continuation(
                        host_cfg, chosen_run_id, cfg_path, state=receipt, other_bound_hosts=other_hosts,
                    ),
                }
        else:
            out = receipt
    except KeyboardInterrupt:
        if emit_banner:
            if submit_state == "submitted":
                print(f"\nremote-run: stopped local wait for {chosen_run_id}. {resume}", file=sys.stderr)
            elif submit_state == "submitting":
                print(
                    f"\nremote-run: interrupted while submitting {chosen_run_id} on {host_cfg['name']}; "
                    f"remote launch status is unconfirmed. {resume}",
                    file=sys.stderr,
                )
            else:
                print("\nremote-run: interrupted before job submission completed.", file=sys.stderr)
        raise SystemExit(130)

    out["reused"] = receipt.get("reused", False)
    out["detached"] = out["status"] not in TERMINAL
    if out["detached"]:
        out["next_action"] = continuation(
            host_cfg, chosen_run_id, cfg_path, state=out, other_bound_hosts=other_hosts,
        )
    if active_warning:
        out["active_runs_warning"] = active_warning
    if resolved["bindings"]["skipped"]:
        out["skipped_bindings"] = resolved["bindings"]["skipped"]
    if out["status"] in ("failed", "interrupted", "cancelled", "timed_out", "busy"):
        out["_exec_failed"] = True
    return out


def op_exec(
    *,
    repo: str | Path | None = None,
    host: str | None = None,
    workspace: str = "",
    remote_dir: str = "",
    argv: list[str] | None = None,
    shell: str = "",
    no_sync: bool = False,
    no_project: bool = False,
    session: str = "",
    wait: float = 15.0,
    follow: bool = False,
    gpus: list[int] | None = None,
    no_gpu: bool = False,
    paths: list[str] = (),
    env_vars: dict[str, str] | None = None,
    run_id: str = "",
    tail_bytes: int = 8192,
    raw_log: bool = False,
    max_untracked_mib: int | None = None,
    if_busy: str | None = None,
    timeout_sec: float | None = None,
    auto_host: bool = False,
    require: dict | None = None,
    policy: str = "fit",
    prefer_hosts: list[str] = (),
    config: str | Path | None = None,
    emit_banner: bool = False,
) -> dict:
    # Strict mutual exclusion and element validation BEFORE any SSH/sync work.
    if argv is not None and not isinstance(argv, list):
        raise ValueError("argv must be a list of strings")
    if not isinstance(shell, str):
        raise ValueError("shell must be a string")
    has_shell = bool(shell)
    has_argv = bool(argv)
    if has_shell and has_argv:
        raise ValueError("Provide either argv (after '--' / MCP 'argv') OR shell, never both")
    if not has_shell and not has_argv:
        raise ValueError("Provide either argv (after '--' / MCP 'argv') or shell")
    if has_argv:
        if not all(isinstance(a, str) and "\0" not in a for a in argv or ()):
            raise ValueError("argv must be a list of strings without NUL bytes")
        if not argv[0] or any(ord(c) < 32 for c in argv[0]):
            raise ValueError(f"Invalid executable in argv[0]: {argv[0]!r}")
    if has_shell and "\0" in shell:
        raise ValueError("shell command cannot contain NUL bytes")
    if not math.isfinite(wait) or wait < 0:
        raise ValueError("wait must be a finite non-negative number of seconds")
    if tail_bytes < 0:
        raise ValueError("tail_bytes must be non-negative")
    if follow and (wait != 15.0 or tail_bytes != 8192):
        raise ValueError("--follow cannot be combined with custom --wait or --tail-bytes")
    if no_project and not no_sync:
        raise ValueError("--no-project requires --no-sync")
    if no_project and workspace:
        raise ValueError("--workspace cannot be used with --no-project")
    if remote_dir and not no_project:
        raise ValueError("--remote-dir is only for ad-hoc execution with --no-project --no-sync")
    if not no_project and repo is None:
        raise ValueError("Project execution requires repo (or pass --no-project --no-sync for ad-hoc execution)")
    if if_busy is not None and if_busy not in ("queue", "fail"):
        raise ValueError(f"Invalid if_busy {if_busy!r}; expected 'queue' or 'fail'")
    if timeout_sec is not None:
        if isinstance(timeout_sec, bool) or not isinstance(timeout_sec, (int, float)) or not math.isfinite(timeout_sec) or timeout_sec <= 0:
            raise ValueError("timeout_sec must be a finite positive number of seconds")
    if policy not in ("fit", "fast"):
        raise ValueError(f"Invalid placement policy {policy!r}; expected 'fit' or 'fast'")

    cfg_path = resolve_config_path(config)
    common_kwargs = {
        "repo": repo,
        "workspace": workspace,
        "remote_dir": remote_dir,
        "argv": argv,
        "shell": shell,
        "no_sync": no_sync,
        "no_project": no_project,
        "session": session,
        "wait": wait,
        "follow": follow,
        "gpus": gpus,
        "no_gpu": no_gpu,
        "paths": list(paths),
        "env_vars": env_vars or {},
        "tail_bytes": tail_bytes,
        "raw_log": raw_log,
        "max_untracked_mib": max_untracked_mib,
        "emit_banner": emit_banner,
        "timeout_sec": float(timeout_sec) if timeout_sec is not None else None,
    }

    if not auto_host:
        if require is not None or prefer_hosts or policy != "fit":
            raise ValueError("Placement options (require/prefer_hosts/policy) require auto_host=True (--auto) or `doctor --all`")
        effective_if_busy = if_busy or "queue"
        return _exec_on_host(
            cfg_path,
            cli_host=host,
            run_id=run_id,
            effective_if_busy=effective_if_busy,
            confirm_lock_fast=False,
            **common_kwargs,
        )

    if host:
        raise ValueError("Cannot combine auto_host (--auto) with explicit host")
    if run_id:
        raise ValueError("Cannot combine auto_host (--auto) with explicit run_id; pass explicit --host for idempotent retries")
    if gpus is not None and no_gpu:
        raise ValueError("Cannot combine gpus with no_gpu")

    effective_if_busy = if_busy or "fail"
    req_norm = placement.normalize_requirements(require)
    fleet = _doctor_all_hosts(
        cfg_path,
        repo=None if no_project else repo,
        workspace="" if no_project else workspace,
        paths=list(paths),
        check_cmds=req_norm["cmds"],
        check_paths=req_norm["paths"],
    )
    if no_gpu:
        want_gpu = False
    elif gpus or req_norm["min_vram_gib"] is not None:
        want_gpu = True
    else:
        want_gpu = any(bool(h.get("bound_gpus")) for h in fleet["hosts"])

    plan = placement.evaluate_fleet(
        fleet,
        require=req_norm,
        want_gpu=want_gpu,
        requested_gpus=gpus,
        policy=policy,
        prefer_hosts=prefer_hosts,
        checking_sync=(not no_sync and not no_project),
        workspace_id=fleet.get("workspace_id", "") if not no_project else "",
    )

    attempted_busy: list[str] = []
    for cand in plan["idle_candidates"]:
        res = _exec_on_host(
            cfg_path,
            cli_host=cand,
            run_id="",
            effective_if_busy="fail",
            confirm_lock_fast=(wait == 0 and not follow),
            **common_kwargs,
        )
        if res.get("status") == "busy":
            attempted_busy.append(cand)
            continue
        res["placement"] = {
            "auto_host": True,
            "selected_host": cand,
            "policy": policy,
            "attempted_busy": attempted_busy,
            "rejected": plan["rejected"],
            "warnings": plan["warnings"],
        }
        return res

    if effective_if_busy == "queue" and plan["busy_candidates"]:
        chosen = plan["busy_candidates"][0]["host"]
        res = _exec_on_host(
            cfg_path,
            cli_host=chosen,
            run_id="",
            effective_if_busy="queue",
            confirm_lock_fast=False,
            **common_kwargs,
        )
        res["placement"] = {
            "auto_host": True,
            "selected_host": chosen,
            "queued_on_busy": True,
            "policy": policy,
            "attempted_busy": attempted_busy,
            "rejected": plan["rejected"],
            "warnings": plan["warnings"],
        }
        return res

    return {
        "status": "busy",
        "submitted": False,
        "detached": False,
        "reason": "no_idle_admissible_host",
        "attempted_busy": attempted_busy,
        "placement": plan,
        "_exec_failed": True,
    }


def _select_host_for_run_op(
    config_path: Path,
    host: str | None,
    repo: str | Path | None = None,
    *,
    run_id: str | None = None,
) -> tuple[dict, dict | None]:
    if host is None and run_id:
        _, catalog_hosts = load_hosts_config(config_path)
        inferred = _lookup_run_host(run_id, config_path, catalog_hosts)
        if inferred is not None:
            host = inferred
    if repo is not None:
        resolved = resolve_effective_config(config_path, repo_dir=Path(repo), cli_host=host)
        return resolved["host"], resolved
    default_host, hosts = load_hosts_config(config_path)
    selected, _ = select_host_from_catalog(default_host, hosts, cli_host=host)
    return selected, None


def op_status(
    *,
    run_id: str | None = None,
    host: str | None = None,
    repo: str | Path | None = None,
    project: str = "",
    wait: float = 0.0,
    follow: bool = False,
    until_done: bool = False,
    retry_window: float | None = None,
    offset: int | None = None,
    tail_bytes: int = 8192,
    raw_log: bool = False,
    limit: int = 20,
    config: str | Path | None = None,
) -> dict:
    if retry_window is not None:
        if isinstance(retry_window, bool) or not isinstance(retry_window, (int, float)) or not math.isfinite(retry_window) or retry_window < 0:
            raise ValueError("--retry-window must be a finite non-negative number of seconds")
        if not until_done:
            raise ValueError("--retry-window requires --until-done")
    cfg_path = resolve_config_path(config)
    if not run_id:
        host_cfg, resolved = _select_host_for_run_op(cfg_path, host, repo)
        if follow or until_done or wait or offset is not None or tail_bytes != 8192 or raw_log:
            raise ValueError("Waiting and log options require a run_id")
        if limit < 1:
            raise ValueError("limit must be positive")
        proj_filter = project
        if not proj_filter and resolved is not None and resolved["workspace"] is not None:
            proj_filter = resolved["workspace"]["project_id"]
        return ssh_call(host_cfg, "list", {"limit": limit, "project_id": proj_filter})

    rid = identifier(run_id, "run_id")
    if project or limit != 20:
        raise ValueError("--project and --limit are for listing runs without a run_id")
    host_cfg, resolved = _select_host_for_run_op(cfg_path, host, repo, run_id=rid)
    if until_done:
        if follow or wait:
            raise ValueError("--until-done cannot be combined with --follow or --wait")
        return wait_until_done(
            host_cfg,
            rid,
            retry_window=600.0 if retry_window is None else float(retry_window),
            offset=offset,
            tail_bytes=tail_bytes,
            raw_log=raw_log,
            config_path=cfg_path,
        )
    if follow:
        if wait or offset is not None or tail_bytes != 8192:
            raise ValueError("--follow cannot be combined with --wait, --offset or --tail-bytes")
        return follow_run(host_cfg, rid, raw_log=raw_log)
    return wait_for_status(
        host_cfg, rid, wait, offset=offset, tail_bytes=tail_bytes, raw_log=raw_log,
        config_path=cfg_path, other_bound_hosts=_other_bound_hosts(resolved, host_cfg["name"]),
    )


def op_cancel(
    run_id: str,
    *,
    host: str | None = None,
    repo: str | Path | None = None,
    grace_sec: float = 1.5,
    config: str | Path | None = None,
) -> dict:
    if isinstance(grace_sec, bool) or not isinstance(grace_sec, (int, float)) or not math.isfinite(grace_sec) or not (0.0 <= grace_sec <= 60.0):
        raise ValueError("--grace-sec must be a finite number between 0 and 60")
    cfg_path = resolve_config_path(config)
    rid = identifier(run_id, "run_id")
    host_cfg, _ = _select_host_for_run_op(cfg_path, host, repo, run_id=rid)
    grace_val = float(grace_sec)
    return ssh_call(
        host_cfg,
        "cancel",
        {"run_id": rid, "grace_sec": grace_val},
        timeout=max(60.0, grace_val + 30.0),
    )


def op_pull(
    run_id: str | None = None,
    destination: str | Path = "",
    *,
    host: str | None = None,
    repo: str | Path | None = None,
    max_file_mib: int | None = None,
    artifacts: list[str] = (),
    paths: list[str] = (),
    shared_paths: list[str] = (),
    paths_only: bool = False,
    force: bool = False,
    config: str | Path | None = None,
) -> dict:
    if not destination:
        raise ValueError("pull requires destination")
    cfg_path = resolve_config_path(config)
    if run_id is None:
        if not shared_paths:
            raise ValueError("pull without run_id requires at least one --shared-path (shared_paths)")
        if repo is None:
            raise ValueError("Pulling shared_paths without run_id requires repo")
        resolved = resolve_effective_config(
            cfg_path,
            repo_dir=Path(repo),
            cli_host=host,
            inspect_dirty=False,
            inspect_git_refs=False,
        )
        return pull_run_files(
            resolved["host"],
            None,
            Path(destination),
            max_file_mib=max_file_mib,
            artifacts=list(artifacts),
            paths=list(paths),
            shared_paths=list(shared_paths),
            workspace=resolved["workspace"],
            paths_only=paths_only,
            force=force,
        )
    rid = identifier(run_id, "run_id")
    host_cfg, _ = _select_host_for_run_op(cfg_path, host, repo, run_id=rid)
    return pull_run_files(
        host_cfg,
        rid,
        Path(destination),
        max_file_mib=max_file_mib,
        artifacts=list(artifacts),
        paths=list(paths),
        shared_paths=list(shared_paths),
        paths_only=paths_only,
        force=force,
    )


def op_session(
    action: str,
    *,
    name: str = "",
    host: str | None = None,
    repo: str | Path | None = None,
    workspace: str = "",
    remote_dir: str = "",
    config: str | Path | None = None,
) -> dict:
    if action not in ("list", "reset"):
        raise ValueError(f"Unsupported session action: {action!r}")
    cfg_path = resolve_config_path(config)
    wdir = ""
    if remote_dir:
        wdir = remote_path(remote_dir, "remote_dir")
        host_cfg, _ = _select_host_for_run_op(cfg_path, host, repo)
    elif repo is not None:
        resolved = resolve_effective_config(cfg_path, repo_dir=Path(repo), cli_host=host, workspace_override=workspace)
        host_cfg = resolved["host"]
        wdir = resolved["workspace"]["workdir"]
    else:
        if action == "reset":
            raise ValueError("session reset requires repo or remote_dir")
        host_cfg, _ = _select_host_for_run_op(cfg_path, host, None)
    payload: dict = {"subaction": action, "workdir": wdir}
    if action == "reset":
        payload["name"] = identifier(name, "session")
    return ssh_call(host_cfg, "session", payload)


def op_prune(
    *,
    host: str | None = None,
    repo: str | Path | None = None,
    days: float = 14.0,
    apply: bool = False,
    verbose: bool = False,
    config: str | Path | None = None,
) -> dict:
    if not math.isfinite(days) or days < 0:
        raise ValueError("days must be a non-negative finite number")
    cfg_path = resolve_config_path(config)
    host_cfg, _ = _select_host_for_run_op(cfg_path, host, repo)
    return ssh_call(host_cfg, "prune", {"days": days, "apply": apply, "verbose": verbose})


# === Typed Service Dispatch (for cancellable MCP subprocess invocations) ===

OPERATIONS = {
    "hosts": op_hosts,
    "host_probe": op_host_probe,
    "host_upsert": op_host_upsert,
    "init": op_init,
    "bind": op_bind,
    "unbind": op_unbind,
    "config": op_config,
    "doctor": op_doctor,
    "sync": op_sync,
    "push": op_push,
    "transfer": op_transfer,
    "exec": op_exec,
    "status": op_status,
    "cancel": op_cancel,
    "pull": op_pull,
    "session": op_session,
    "prune": op_prune,
}


def dispatch_operation(op: str, params: dict) -> dict:
    if op not in OPERATIONS:
        raise ValueError(f"Unknown service operation: {op!r}")
    return OPERATIONS[op](**params)
