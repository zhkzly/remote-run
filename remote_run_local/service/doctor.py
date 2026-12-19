"""Read-only host doctor: managed worker checks plus shell-tier fallback and fleet shaping."""
from __future__ import annotations

from pathlib import Path
import time

from remote_run_local import transport
from remote_run_local.config import (
    derive_project_identity,
    host_endpoint_id,
    load_binding,
    load_hosts_config,
    load_project_config,
    resolve_effective_config,
    resolve_repo_context,
    resolve_workspace_info,
    slot_endpoint_ok,
)
from remote_run_local.core import (
    DEFAULT_REMOTE_ROOT,
    join_remote_path,
    remote_path,
    validate_check_path_spec,
)
from remote_run_local.service.state import (
    _annotate_active_run_details,
    _doctor_fallback_eligible,
    _is_transient_transport_error,
    resolve_config_path,
)
from remote_run_local.shell import probe as shell_probe


def _env_check_entry(spec: str, config_env: dict[str, str]) -> dict:
    body = spec[len("env:"):]
    var, _, sub = body.partition("/")
    base_val = config_env.get(var, "")
    if not base_val:
        return {"input": spec, "error": f"env_unset:{var}"}
    try:
        norm_base = remote_path(base_val, f"env.{var}")
    except ValueError:
        return {"input": spec, "error": f"env_invalid_path:{var}"}
    resolved = join_remote_path(norm_base, sub) if sub else norm_base
    return {"input": spec, "resolved": resolved}


def _prepare_check_paths(specs: list[str] | tuple[str, ...], config_env: dict[str, str]) -> list[str | dict]:
    prepared: list[str | dict] = []
    for raw in specs:
        spec = validate_check_path_spec(raw)
        if spec.startswith("env:"):
            prepared.append(_env_check_entry(spec, config_env))
        else:
            prepared.append(spec)
    return prepared


def _prepare_shell_check_paths(
    specs: list[str] | tuple[str, ...],
    config_env: dict[str, str],
) -> list[dict]:
    prepared: list[dict] = []
    for raw in specs:
        spec = validate_check_path_spec(raw)
        if spec.startswith("env:"):
            prepared.append(_env_check_entry(spec, config_env))
        elif spec.startswith("shared:") or spec.startswith("workspace:"):
            prepared.append({"input": spec, "error": "managed_workspace_unavailable"})
        else:
            prepared.append({"input": spec, "resolved": spec})
    return prepared


def _shell_probe_paths_for_resolved(resolved: dict) -> list[str]:
    host_cfg = resolved["host"]
    out: list[str] = []
    for entry in host_cfg.get("path", []):
        if entry not in out:
            out.append(entry)
    for item in resolved.get("path_layers", []):
        entry = item.get("entry", "")
        if isinstance(entry, str) and (entry.startswith("/") or entry.startswith("~")) and entry not in out:
            out.append(entry)
    return out


def _doctor_ssh_call(
    host_cfg: dict,
    payload: dict,
    *,
    timeout: float = 20,
    first_timeout: float | None = None,
) -> dict:
    deadline = time.monotonic() + float(timeout)
    t1 = float(first_timeout) if first_timeout is not None else float(timeout)
    try:
        return transport.ssh_call(host_cfg, "doctor", payload, timeout=t1, read_only_transport=True)
    except Exception as exc:
        if not _is_transient_transport_error(exc):
            raise
        evicted = transport.evict_ssh_control(host_cfg)
        if not evicted and not transport.has_managed_control_socket(host_cfg):
            raise
        rem = max(4.0, deadline - time.monotonic())
        return transport.ssh_call(
            host_cfg, "doctor", payload, timeout=rem, read_only_transport=True, control_mode="none",
        )


def _run_doctor_with_fallback(
    host_cfg: dict,
    resolved: dict,
    *,
    check_cmds: list[str] | tuple[str, ...],
    check_paths: list[str] | tuple[str, ...],
    timeout: float,
    first_timeout: float | None,
    fallback_timeout: float,
    propagate: bool,
) -> tuple[dict | None, Exception | None, bool]:
    """Shared single-host/fleet doctor attempt: managed worker first, POSIX shell fallback on bootstrap failure."""
    ws = resolved.get("workspace")
    config_env = resolved.get("config_env", {})
    payload: dict = {
        "workdir": ws["workdir"] if ws else "",
        "shared_dir": ws["shared_dir"] if ws else "",
        "project_id": ws["project_id"] if ws else "",
        "rel_subdir": ws["rel_subdir"] if ws else "",
        "path_layers": resolved["path_layers"],
        "check_cmds": list(check_cmds),
    }
    if check_paths:
        payload["check_paths"] = _prepare_check_paths(list(check_paths), config_env)
    try:
        return _doctor_ssh_call(host_cfg, payload, timeout=timeout, first_timeout=first_timeout), None, False
    except Exception as exc:
        if not _doctor_fallback_eligible(exc):
            if propagate:
                raise
            return None, exc, False
        try:
            shell_doc = shell_probe.shell_doctor_host(
                host_cfg,
                root_cfg=host_cfg.get("root", DEFAULT_REMOTE_ROOT),
                paths=_shell_probe_paths_for_resolved(resolved),
                check_cmds=list(check_cmds),
                check_paths=(
                    _prepare_shell_check_paths(list(check_paths), config_env)
                    if check_paths else []
                ),
                timeout=fallback_timeout,
            )
        except Exception as fallback_exc:
            if propagate:
                raise
            return None, fallback_exc, False
        return shell_doc, None, True


def _config_error_entry(
    hname: str,
    *,
    bound: bool,
    is_default: bool,
    host_note: str,
    binding_note: str,
    configured_devices: list[int],
    error: Exception,
) -> dict:
    return {
        "host": hname,
        "status": "config_error",
        "bound": bound,
        "is_default": is_default,
        "host_note": host_note,
        "binding_note": binding_note,
        "configured_devices": configured_devices,
        "error": str(error),
    }


def _unreachable_entry(
    hname: str,
    *,
    bound: bool,
    is_default: bool,
    host_note: str,
    binding_note: str,
    configured_devices: list[int],
    bound_gpus: list[int],
    error: Exception,
) -> dict:
    entry = {
        "host": hname,
        "status": "unreachable",
        "bound": bound,
        "is_default": is_default,
        "host_note": host_note,
        "binding_note": binding_note,
        "configured_devices": configured_devices,
        "error": str(error),
    }
    if bound_gpus:
        entry["bound_gpus"] = bound_gpus
    return entry


def _shape_shell_doctor_entry(
    hname: str,
    resolved: dict,
    shell_doc: dict,
    *,
    bound: bool,
    is_default: bool,
    host_note: str,
    binding_note: str,
    configured_devices: list[int],
    bound_gpus: list[int],
) -> dict:
    entry: dict = {
        "host": hname,
        "status": shell_doc.get("status", "checks_failed"),
        "bound": bound,
        "is_default": is_default,
        "host_note": host_note,
        "binding_note": binding_note,
        "workspace_state": "none",
        "is_wsl2": shell_doc.get("os_family") == "wsl2",
        "configured_devices": configured_devices,
        "resources": shell_doc.get("resources", {}),
        "active_run_details": [],
        "gpus": [],
        "platform": shell_doc.get("platform", "posix"),
        "os_family": shell_doc.get("os_family", "unknown"),
        "shell_ready": bool(shell_doc.get("shell_ready")),
        "managed_ready": bool(shell_doc.get("managed_ready")),
        "worker_ok": bool(shell_doc.get("worker_ok")),
        "shell": shell_doc.get("shell", "sh"),
        "shell_policy": shell_doc.get("shell_policy", resolved["host"].get("shell", "auto")),
        "probe_shell": shell_doc.get("probe_shell", "sh"),
        "root_validation": shell_doc.get("root_validation", "shell_advisory"),
        "missing_managed_tools": list(shell_doc.get("missing_managed_tools", [])),
        "notes": list(shell_doc.get("notes", [])),
    }
    if shell_doc.get("python_version"):
        entry["python_version"] = shell_doc["python_version"]
    if bound_gpus:
        entry["bound_gpus"] = bound_gpus
    for key in ("commands", "failed_commands", "path_checks", "missing_paths", "error"):
        if shell_doc.get(key):
            entry[key] = shell_doc[key]
    if shell_doc.get("truncated"):
        entry["truncated"] = True
        entry["complete"] = False
    if shell_doc.get("windows"):
        entry["windows"] = shell_doc["windows"]
        entry["default_shell_hint"] = shell_doc.get("default_shell_hint", "unknown")
        if shell_doc.get("available_shells"):
            entry["available_shells"] = shell_doc["available_shells"]
    return entry


def _gpu_items_from_doc(doc: dict) -> list[dict]:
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
    return gpu_items


def _summarize_gpu_idle(gpu_obj: dict, gpu_items: list[dict], configured_devices: list[int]) -> tuple[int, bool, object]:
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
        return idle_cnt, gpu_idle, max_idle_vram
    return idle_cnt, bool(gpu_obj.get("gpu_idle", idle_cnt > 0)), gpu_obj.get("max_idle_gpu_vram_mib")


def _shape_managed_doctor_entry(
    hname: str,
    doc: dict,
    *,
    bound: bool,
    is_default: bool,
    host_note: str,
    binding_note: str,
    configured_devices: list[int],
    bound_gpus: list[int],
    caller_project_id: str,
) -> dict:
    res_live = doc.get("resources", {})
    gpu_items = _gpu_items_from_doc(doc)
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
        idle_cnt, gpu_idle, max_idle_vram = _summarize_gpu_idle(gpu_obj, gpu_items, configured_devices)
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


def _static_binding_summary(preloaded_repo: tuple | None, hname: str, host_cfg: dict) -> tuple[bool, str]:
    if preloaded_repo is None:
        return False, ""
    _, _, r_bind, c_bind = preloaded_repo
    cat_ep = host_endpoint_id(host_cfg)
    active = False
    note = ""
    for binding in (r_bind, c_bind):
        slot = (binding.get("hosts") or {}).get(hname)
        if slot is None:
            continue
        if slot_endpoint_ok(slot, cat_ep):
            active = True
            if slot.get("note"):
                note = slot["note"]
    return active, note


def _preload_fleet_context(
    repo_path: Path | None,
    workspace: str,
    hosts: dict[str, dict],
    default_host: str | None,
) -> tuple[tuple | None, str, str, str, str]:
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
    return preloaded_repo, repo_root_str, caller_project_id, caller_workspace_id, effective_default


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
    cli_check_paths = [validate_check_path_spec(p) for p in check_paths]
    preloaded_repo, repo_root_str, caller_project_id, caller_workspace_id, effective_default = (
        _preload_fleet_context(repo_path, workspace, hosts, default_host)
    )

    def probe_one(hname: str) -> dict:
        host_cfg = hosts[hname]
        is_default = (hname == effective_default)
        host_note = host_cfg.get("note", "")
        configured_devices = list(host_cfg["gpu"]["devices"]) if host_cfg.get("gpu") else []
        static_bound, static_note = _static_binding_summary(preloaded_repo, hname, host_cfg)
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
            return _config_error_entry(
                hname,
                bound=static_bound,
                is_default=is_default,
                host_note=host_note,
                binding_note=static_note,
                configured_devices=configured_devices,
                error=exc,
            )
        ws = res_h["workspace"]
        bound = bool(res_h["bindings"]["repo"]["active"] or res_h["bindings"]["checkout"]["active"])
        binding_note = res_h["note"]
        bound_gpus = list(res_h["gpus"])
        doc, error, via_shell = _run_doctor_with_fallback(
            res_h["host"],
            res_h,
            check_cmds=cli_cmds,
            check_paths=cli_check_paths,
            timeout=12,
            first_timeout=9.0,
            fallback_timeout=12.0,
            propagate=False,
        )
        if doc is None:
            return _unreachable_entry(
                hname,
                bound=bound,
                is_default=is_default,
                host_note=host_note,
                binding_note=binding_note,
                configured_devices=configured_devices,
                bound_gpus=bound_gpus,
                error=error or RuntimeError("doctor failed"),
            )
        if via_shell:
            return _shape_shell_doctor_entry(
                hname,
                res_h,
                doc,
                bound=bound,
                is_default=is_default,
                host_note=host_note,
                binding_note=binding_note,
                configured_devices=configured_devices,
                bound_gpus=bound_gpus,
            )
        return _shape_managed_doctor_entry(
            hname,
            doc,
            bound=bound,
            is_default=is_default,
            host_note=host_note,
            binding_note=binding_note,
            configured_devices=configured_devices,
            bound_gpus=bound_gpus,
            caller_project_id=caller_project_id,
        )

    from concurrent.futures import ThreadPoolExecutor

    host_names = list(hosts)
    with ThreadPoolExecutor(max_workers=min(8, len(host_names))) as pool:
        summaries = list(pool.map(probe_one, host_names))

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
    if not any(e["status"] in ("ready", "shell_ready") for e in summaries):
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
    all_hosts: bool = False,
    config: str | Path | None = None,
) -> dict:
    cfg_path = resolve_config_path(config)
    if all_hosts:
        if host:
            raise ValueError("Cannot combine all_hosts (--all) with an explicit host")
        return _doctor_all_hosts(
            cfg_path,
            repo=repo,
            workspace=workspace,
            paths=paths,
            check_cmds=check_cmds,
            check_paths=check_paths,
        )
    resolved = resolve_effective_config(
        cfg_path,
        repo_dir=Path(repo) if repo is not None else None,
        cli_host=host,
        workspace_override=workspace,
        cli_paths=list(paths),
        inspect_dirty=False,
        inspect_git_refs=False,
        allow_ephemeral=True,
    )
    ws = resolved["workspace"]
    caller_project_id = ws["project_id"] if ws else ""
    res, _error, via_shell = _run_doctor_with_fallback(
        resolved["host"],
        resolved,
        check_cmds=list(check_cmds),
        check_paths=list(check_paths),
        timeout=20,
        first_timeout=15.0,
        fallback_timeout=15.0,
        propagate=True,
    )
    if not via_shell:
        res.setdefault("platform", "posix")
        res.setdefault("shell_ready", True)
        res.setdefault("managed_ready", True)
    res["host_origin"] = resolved["host_origin"]
    res["host_note"] = resolved["host"].get("note", "")
    res["note"] = resolved["note"]
    if caller_project_id:
        res["project_id"] = caller_project_id
    if "active_run_details" in res:
        res["active_run_details"] = _annotate_active_run_details(res["active_run_details"], caller_project_id)
    return res
