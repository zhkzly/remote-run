"""Interactive/scripted initialization (`init`), redacted `config` view, and `host ls|rm`."""
from __future__ import annotations

from contextlib import suppress
from pathlib import Path
import re
import sys

from remote_run_local.config import (
    ensure_git_info_exclude,
    is_safe_project_dir,
    load_hosts_config,
    load_hosts_config_optional,
    parse_ssh_config_hosts,
    redact_config_view,
    resolve_effective_config,
    resolve_project_files,
    resolve_repo_context,
    save_hosts_config,
    save_project_local_config,
    ssh_target,
)
from remote_run_local.core import (
    DEFAULT_REMOTE_ROOT,
    DEFAULT_SSH_MUX,
    identifier,
    parse_gpu_spec,
    remote_path,
    validate_path_entry,
)
from remote_run_local.service.status_ops import _probe_host_rpc


def _derive_alias_from_ssh(ssh_target_str: str) -> str:
    host_part = ssh_target_str.rsplit("@", 1)[-1].split(":", 1)[0]
    slug = re.sub(r"[^A-Za-z0-9._-]+", "-", host_part).strip("._-")
    if not slug or not re.match(r"^[A-Za-z0-9]", slug):
        slug = "host-" + (slug or "remote")
    return identifier(slug[:64], "host name")


def _parse_init_gpus(gpus_raw: str | None) -> list[int] | None:
    if gpus_raw is None:
        return None
    clean = gpus_raw.strip().lower()
    if not clean or clean == "auto":
        return None
    if clean == "none":
        return []
    spec = parse_gpu_spec(gpus_raw, "gpus")
    if spec["mode"] != "explicit":
        raise ValueError("Host gpus allowlist accepts comma-separated indices (e.g. '0,1'), 'none', or 'auto'")
    return list(spec["indices"])


def _prompt(label: str, default: str = "") -> str:
    suffix = f" [{default}]" if default else ""
    try:
        ans = input(f"{label}{suffix}: ").strip()
    except EOFError:
        return default
    return ans or default


def _interactive_choose_host(existing_hosts: dict[str, dict]) -> tuple[str, str]:
    ssh_aliases = parse_ssh_config_hosts()
    candidates: list[tuple[str, str]] = []
    seen: set[str] = set()
    for name, entry in existing_hosts.items():
        candidates.append((name, entry.get("ssh", name)))
        seen.add(name)
    for alias in ssh_aliases:
        if alias not in seen:
            candidates.append((alias, alias))
            seen.add(alias)

    if candidates:
        print("Available SSH hosts:", file=sys.stderr)
        for idx, (name, ssh_t) in enumerate(candidates, 1):
            tag = " (configured)" if name in existing_hosts else " (from ~/.ssh/config)"
            disp = name if ssh_t == name else f"{name} -> {ssh_t}"
            print(f"  [{idx}] {disp}{tag}", file=sys.stderr)
        choice = _prompt("Select host number, alias, or user@host", "1" if candidates else "")
        if choice.isdigit() and 1 <= int(choice) <= len(candidates):
            return candidates[int(choice) - 1]
    else:
        choice = _prompt("Enter SSH target (alias from ~/.ssh/config or user@host)")

    if not choice:
        raise ValueError("Host selection cannot be empty")
    if choice in existing_hosts:
        return choice, existing_hosts[choice]["ssh"]
    if "@" in choice or ":" in choice:
        alias = _prompt("Alias for this host", _derive_alias_from_ssh(choice))
        return identifier(alias, "host name"), choice
    return identifier(choice, "host name"), choice


def _merge_project_local(
    repo_root: Path,
    common_dir: Path | None,
    *,
    host_name: str = "",
    venv: str = "",
    workspace: str = "",
) -> Path:
    _, _, cur_local = resolve_project_files({
        "repo_root": repo_root,
        "main_root": None,
        "is_linked_worktree": False,
    })
    data = dict(cur_local or {})
    if host_name:
        data["host"] = host_name
    if venv:
        data["venv"] = venv
    if workspace:
        data["workspace"] = workspace
    out = save_project_local_config(repo_root, data)
    ensure_git_info_exclude(repo_root, common_dir)
    return out


def op_init(
    *,
    config_path: Path,
    repo_dir: Path | None = None,
    host_name: str = "",
    ssh_target_str: str = "",
    port: int | None = None,
    gpus_raw: str | None = None,
    root: str = "",
    venv: str = "",
    workspace: str = "",
    probe: bool = True,
    set_default: bool = False,
    yes: bool = False,
    json_mode: bool = False,
) -> dict:
    """Register or update host in global config and optional .remote-run.local.toml."""
    default_host, hosts = load_hosts_config_optional(config_path)
    interactive = (
        (not json_mode)
        and sys.stdin.isatty()
        and sys.stdout.isatty()
        and not yes
        and not host_name
        and not ssh_target_str
    )

    repo_ctx = None
    if repo_dir is not None and is_safe_project_dir(repo_dir):
        with suppress(ValueError):
            repo_ctx = resolve_repo_context(repo_dir)
    if repo_ctx is None and (venv or workspace):
        raise ValueError("--venv and --workspace require running inside a Git repository or project directory")

    if interactive:
        host_name, chosen_ssh = _interactive_choose_host(hosts)
        if not ssh_target_str:
            ssh_target_str = chosen_ssh
        existing = hosts.get(host_name)
        if not root:
            root = _prompt("Remote state root", (existing or {}).get("root", DEFAULT_REMOTE_ROOT))
        if gpus_raw is None:
            cur_g = existing.get("gpus") if existing else None
            cur_disp = "none" if cur_g == [] else (",".join(str(x) for x in cur_g) if cur_g else "auto")
            ans_g = _prompt("Allowed GPUs ('auto', '0,1', or 'none')", cur_disp)
            gpus_raw = ans_g
        if repo_ctx is not None and not venv:
            ans_v = _prompt("Project remote virtualenv path (optional, e.g. .venv)", "")
            if ans_v:
                venv = ans_v
    else:
        if not host_name:
            if ssh_target_str:
                host_name = _derive_alias_from_ssh(ssh_target_str)
            elif default_host and default_host in hosts:
                host_name = default_host
            elif len(hosts) == 1:
                host_name = next(iter(hosts))
            else:
                raise ValueError("Pass --host <name> (e.g. `remote-run init --host gpu1`) or run interactively in a TTY")
        host_name = identifier(host_name, "host name")

    prev = hosts.get(host_name, {})
    eff_ssh = ssh_target(ssh_target_str or prev.get("ssh") or host_name, f"hosts.{host_name}.ssh")
    eff_port = port if port is not None else prev.get("port")
    if eff_port is not None:
        if isinstance(eff_port, bool) or not isinstance(eff_port, int) or not (1 <= eff_port <= 65535):
            raise ValueError(f"hosts.{host_name}.port must be an integer between 1 and 65535")
    eff_root = remote_path(root or prev.get("root") or DEFAULT_REMOTE_ROOT, f"hosts.{host_name}.root")
    eff_gpus = _parse_init_gpus(gpus_raw) if gpus_raw is not None else prev.get("gpus")
    eff_venv = validate_path_entry(venv, "project.venv", allow_relative=True) if venv else ""
    eff_ws = identifier(workspace, "project.workspace") if workspace else ""
    venv = eff_venv
    workspace = eff_ws
    entry: dict = {
        "name": host_name,
        "ssh": eff_ssh,
        "port": eff_port,
        "root": eff_root,
        "gpus": eff_gpus,
        "note": prev.get("note", ""),
        "path": list(prev.get("path", ())),
        "env": dict(prev.get("env", {})),
        "ssh_mux": prev.get("ssh_mux", DEFAULT_SSH_MUX),
    }

    probe_res: dict | None = None
    hints: list[str] = []
    if probe:
        probe_res = _probe_host_rpc(entry, venv=venv, path_layers=entry["path"])
        if probe_res.get("status") == "unreachable":
            raise RuntimeError(
                f"Could not reach SSH host {entry['ssh']!r}: {probe_res.get('error', 'unreachable')} "
                "(pass --no-probe to save offline)"
            )
        if probe_res.get("wsl_nvidia_smi_hint"):
            hints.append(f"WSL2 nvidia-smi detected at {probe_res['wsl_nvidia_smi_hint']} (auto-detected by worker)")
        if probe_res.get("missing_tools"):
            hints.append(f"Missing remote tools: {', '.join(probe_res['missing_tools'])}")

    hosts[host_name] = entry
    new_default = host_name if (set_default or not default_host or default_host not in hosts) else default_host
    save_hosts_config(config_path, new_default, hosts)

    local_cfg_path: str | None = None
    if repo_ctx is not None:
        write_local = bool(venv or workspace or host_name)
        if interactive and write_local:
            yn = _prompt(f"Bind local project ({repo_ctx['repo_root'].name}) to host {host_name!r}?", "Y")
            write_local = yn.lower().startswith("y")
        if write_local:
            saved_p = _merge_project_local(
                repo_ctx["repo_root"],
                repo_ctx.get("common_dir"),
                host_name=host_name,
                venv=venv,
                workspace=workspace,
            )
            local_cfg_path = str(saved_p)

    out: dict = {
        "status": "ok",
        "config_path": str(config_path),
        "default_host": new_default,
        "host": host_name,
        "ssh": eff_ssh,
        "root": eff_root,
        "gpus": eff_gpus,
    }
    if local_cfg_path:
        out["project_local_config"] = local_cfg_path
    if probe_res is not None:
        out["probe"] = probe_res
    if hints:
        out["hints"] = hints
    return out


def op_config(
    *,
    config_path: Path,
    repo_dir: Path | None = None,
    cli_host: str | None = None,
    workspace: str = "",
    gpu_spec: dict | None = None,
    venv: str = "",
    paths: tuple[str, ...] = (),
    env: dict[str, str] | None = None,
) -> dict:
    """Resolve and return redacted effective configuration for the current repo/host."""
    resolved = resolve_effective_config(
        config_path,
        repo_dir=repo_dir if (repo_dir is not None and is_safe_project_dir(repo_dir)) else None,
        cli_host=cli_host,
        workspace_override=workspace,
        cli_gpu_spec=gpu_spec,
        cli_venv=venv,
        cli_paths=paths,
        cli_env=env,
        inspect_dirty=False,
        inspect_git_refs=False,
        allow_ephemeral=True,
    )
    view = redact_config_view(resolved)
    view["status"] = "ok"
    return view


def op_host_ls(*, config_path: Path) -> dict:
    default_host, hosts = load_hosts_config_optional(config_path)
    rows = [
        {
            "name": name,
            "ssh": h["ssh"],
            "port": h.get("port"),
            "root": h["root"],
            "gpus": h.get("gpus"),
            "ssh_mux": h.get("ssh_mux", DEFAULT_SSH_MUX),
            "note": h.get("note", ""),
            "default": name == default_host,
        }
        for name, h in hosts.items()
    ]
    return {
        "status": "ok",
        "config_path": str(config_path),
        "default_host": default_host or "",
        "hosts": rows,
    }


def op_host_rm(name: str, *, config_path: Path) -> dict:
    clean_name = identifier(name, "host name")
    default_host, hosts = load_hosts_config(config_path)
    if clean_name not in hosts:
        known = ", ".join(sorted(hosts)) or "none"
        raise ValueError(f"Unknown host {clean_name!r}; registered: {known}")
    del hosts[clean_name]
    new_default = default_host if (default_host and default_host in hosts) else (next(iter(hosts)) if hosts else None)
    save_hosts_config(config_path, new_default, hosts)
    return {
        "status": "removed",
        "host": clean_name,
        "default_host": new_default or "",
        "remaining_hosts": sorted(hosts),
    }
