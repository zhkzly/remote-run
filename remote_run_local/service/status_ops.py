"""Unified single-host & fleet read-only status probing with stale-mux eviction."""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from contextlib import suppress
from pathlib import Path

from remote_run_local.config import (
    is_safe_project_dir,
    load_hosts_config_optional,
    resolve_effective_config,
    resolve_project_files,
    resolve_repo_context,
    select_host_from_catalog,
)
from remote_run_local.transport import (
    evict_ssh_control,
    has_managed_control_socket,
    ssh_call,
)


def _probe_host_rpc(
    host: dict,
    *,
    workspace: dict | None = None,
    path_layers: list | tuple = (),
    venv: str = "",
) -> dict:
    payload = {
        "workspace": workspace,
        "path_layers": list(path_layers),
        "venv": venv,
    }
    try:
        res = ssh_call(host, "host_status", payload, timeout=15, read_only_transport=True)
        res["ssh"] = host.get("ssh", "")
        return res
    except (RuntimeError, TimeoutError, ValueError, OSError) as exc:
        if has_managed_control_socket(host) and "exited 255" in str(exc).lower():
            evict_ssh_control(host)
            with suppress(RuntimeError, TimeoutError, ValueError, OSError):
                res = ssh_call(host, "host_status", payload, timeout=15, read_only_transport=True)
                res["ssh"] = host.get("ssh", "")
                return res
        msg = str(exc)
        low = msg.lower()
        is_unreach = isinstance(exc, TimeoutError) or any(
            k in low for k in (
                "could not resolve hostname",
                "connection refused",
                "connection timed out",
                "permission denied",
                "host key verification failed",
                "exited 255",
                "timed out",
            )
        )
        return {
            "status": "unreachable" if is_unreach else "degraded",
            "host": host.get("name", ""),
            "ssh": host.get("ssh", ""),
            "error": msg,
            "gpus": [],
            "active_runs": 0,
            "active_run_details": [],
        }


def _project_pinned_host(
    config_path: Path,
    repo_dir: Path | None,
    default_host: str | None,
    hosts: dict[str, dict],
) -> tuple[str | None, dict | None, str]:
    if repo_dir is None or not is_safe_project_dir(repo_dir):
        return None, None, ""
    try:
        repo_ctx = resolve_repo_context(repo_dir)
        _shared, main_local, local_cfg = resolve_project_files(repo_ctx)
    except ValueError as exc:
        return None, None, str(exc)
    project_host = (local_cfg or {}).get("host") or (main_local or {}).get("host") or None
    if not project_host and not default_host and len(hosts) != 1:
        return None, None, ""
    try:
        resolved = resolve_effective_config(
            config_path,
            repo_dir=repo_dir,
            inspect_dirty=False,
            inspect_git_refs=False,
            allow_ephemeral=True,
            validate_gpus=False,
        )
    except ValueError as exc:
        return None, None, str(exc)
    return resolved["host_origin"], resolved, ""


def op_status(
    *,
    config_path: Path,
    repo_dir: Path | None = None,
    cli_host: str | None = None,
    all_hosts: bool = False,
) -> dict:
    """Query single host (with workspace/venv) or full fleet host telemetry."""
    default_host, hosts = load_hosts_config_optional(config_path)

    if cli_host:
        config_error = ""
        if repo_dir is not None and is_safe_project_dir(repo_dir):
            try:
                res = resolve_effective_config(
                    config_path, repo_dir=repo_dir, cli_host=cli_host,
                    inspect_dirty=False, inspect_git_refs=False, allow_ephemeral=True, validate_gpus=False,
                )
            except ValueError as exc:
                config_error = str(exc)
            else:
                row = _probe_host_rpc(
                    res["host"],
                    workspace=res["workspace"],
                    path_layers=res["path_layers"],
                    venv=res["venv"],
                )
                if row.get("host") == default_host:
                    row["is_default"] = True
                return {
                    "status": row["status"],
                    "default_host": default_host or "",
                    "hosts": [row],
                }
        selected, _ = select_host_from_catalog(default_host, hosts, cli_host=cli_host, allow_ephemeral=True)
        row = _probe_host_rpc(selected, path_layers=selected.get("path", ()))
        if row.get("host") == default_host:
            row["is_default"] = True
        out = {
            "status": "degraded" if (config_error and row["status"] == "ready") else row["status"],
            "default_host": default_host or "",
            "hosts": [row],
        }
        if config_error:
            out["config_error"] = config_error
        return out

    if not hosts:
        origin, proj_resolved, config_error = _project_pinned_host(config_path, repo_dir, default_host, hosts)
        if proj_resolved is not None:
            row = _probe_host_rpc(
                proj_resolved["host"],
                workspace=proj_resolved["workspace"],
                path_layers=proj_resolved["path_layers"],
                venv=proj_resolved["venv"],
            )
            return {
                "status": row["status"],
                "default_host": default_host or "",
                "hosts": [row],
            }
        out = {
            "status": "degraded" if config_error else "ok",
            "default_host": "",
            "hosts": [],
        }
        if config_error:
            out["config_error"] = config_error
        return out

    origin, proj_resolved, config_error = _project_pinned_host(config_path, repo_dir, default_host, hosts)
    if not all_hosts and proj_resolved is not None and (origin in ("project_local", "project_local_ssh") or len(hosts) == 1):
        row = _probe_host_rpc(
            proj_resolved["host"],
            workspace=proj_resolved["workspace"],
            path_layers=proj_resolved["path_layers"],
            venv=proj_resolved["venv"],
        )
        if proj_resolved["host"]["name"] == default_host:
            row["is_default"] = True
        return {
            "status": row["status"],
            "default_host": default_host or "",
            "hosts": [row],
        }

    ordered_names = list(hosts.keys())
    if default_host and default_host in ordered_names:
        ordered_names.remove(default_host)
        ordered_names.insert(0, default_host)

    def _run_probe(name: str) -> dict:
        h = hosts[name]
        ws = None
        pl = h.get("path", ())
        venv = ""
        if proj_resolved is not None and proj_resolved["host"]["name"] == name:
            ws = proj_resolved["workspace"]
            pl = proj_resolved["path_layers"]
            venv = proj_resolved["venv"]
        row = _probe_host_rpc(h, workspace=ws, path_layers=pl, venv=venv)
        if name == default_host:
            row["is_default"] = True
        return row

    with ThreadPoolExecutor(max_workers=min(8, max(1, len(ordered_names)))) as pool:
        rows = list(pool.map(_run_probe, ordered_names))

    overall = "ready" if (not config_error and all(r.get("status") == "ready" for r in rows)) else "degraded"
    out = {
        "status": overall,
        "default_host": default_host or "",
        "hosts": rows,
    }
    if config_error:
        out["config_error"] = config_error
    return out
