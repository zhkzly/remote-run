"""Run & interactive operations: ps, logs, cancel, pull, prune, direct ssh, and loopback tunnel."""
from __future__ import annotations

from contextlib import suppress
import math
from pathlib import Path
import shlex
import subprocess
import sys

from remote_run_local import shell as shell_plane, transfer, transport
from remote_run_local.config import (
    derive_project_identity,
    load_hosts_config,
    load_hosts_config_optional,
    load_project_config,
    resolve_effective_config,
    resolve_repo_context,
    select_host_from_catalog,
)
from remote_run_local.core import IDENT_RE, MAX_LOG_TAIL_BYTES, TERMINAL, identifier, rel_path
from remote_run_local.service.exec_ops import follow_run, wait_for_status, wait_until_done
from remote_run_local.service.state import (
    _lookup_run_hint,
    _lookup_run_host,
    _other_bound_hosts,
    _read_run_index,
    resolve_config_path,
)


def _select_host_for_run_op(
    config_path: Path,
    host: str | None,
    repo: str | Path | None = None,
    *,
    run_id: str | None = None,
) -> tuple[dict, dict | None]:
    default_host, hosts = load_hosts_config_optional(config_path)
    if not host and run_id:
        inferred = _lookup_run_host(run_id, config_path, hosts if hosts else None)
        if inferred is not None:
            # If inferred host came from a Day-0 ephemeral run, recover its original ssh target.
            if inferred not in hosts:
                for entry in _read_run_index(config_path):
                    if entry.get("run_id") == run_id and entry.get("ephemeral_ssh"):
                        inferred = entry["ephemeral_ssh"]
                        break
            host = inferred
    if not hosts and not host:
        load_hosts_config(config_path)  # raises canonical missing hosts.toml message
    if repo is not None:
        resolved = resolve_effective_config(
            config_path,
            repo_dir=Path(repo),
            cli_host=host,
            inspect_dirty=False,
            inspect_git_refs=False,
            allow_ephemeral=True,
            _preloaded_catalog=(default_host, hosts),
        )
        return resolved["host"], resolved
    selected, _ = select_host_from_catalog(default_host, hosts, cli_host=host, allow_ephemeral=True)
    return selected, None


def _derive_repo_project_id(repo: str | Path | None) -> str:
    if repo is None:
        return ""
    repo_ctx = resolve_repo_context(Path(repo))
    proj_cfg = load_project_config(repo_ctx["repo_root"])
    project_id, _, _ = derive_project_identity(repo_ctx, proj_cfg)
    return project_id


def _resolve_run_target(
    target: str,
    cfg_path: Path,
    host: str | None,
    repo: str | Path | None,
) -> tuple[dict, dict | None, str]:
    """Resolve `last | exact run_id | label | unique run_id prefix` -> (host_cfg, resolved, exact_run_id)."""
    if not isinstance(target, str) or not target or any(ord(c) < 32 for c in target):
        raise ValueError(f"Invalid run target: {target!r}")
    default_host, hosts = load_hosts_config_optional(cfg_path)
    proj_id = _derive_repo_project_id(repo) if repo is not None else ""

    # 1. Local run-index hint (handles 'last', exact run_id, and exact label with 0 extra RTT).
    hint_rid, hint_host = _lookup_run_hint(
        target,
        cfg_path,
        host_filter=host or "",
        project_id=proj_id,
        valid_hosts=hosts if hosts else None,
    )
    if hint_rid is not None:
        eff_host = host or hint_host
        if eff_host and eff_host not in hosts:
            for entry in _read_run_index(cfg_path):
                if entry.get("run_id") == hint_rid and entry.get("ephemeral_ssh"):
                    eff_host = entry["ephemeral_ssh"]
                    break
        host_cfg, resolved = _select_host_for_run_op(cfg_path, eff_host, repo, run_id=hint_rid)
        return host_cfg, resolved, hint_rid

    # 2. Fast path for full standard run IDs (rr-YYYYMMDDTHHMMSS-xxxxxxxx) not in local index.
    if target != "last" and target.startswith("rr-") and len(target) >= 24 and IDENT_RE.fullmatch(target):
        host_cfg, resolved = _select_host_for_run_op(cfg_path, host, repo, run_id=target)
        return host_cfg, resolved, target

    # 3. Query remote host list to resolve 'last', label (newest-wins), or unique prefix authoritatively.
    # When repo context is active (proj_id non-empty), stay strictly scoped to that project so
    # `cancel last` / `pull last` / `logs <label>` never operate on another project's run.
    host_cfg, resolved = _select_host_for_run_op(cfg_path, host, repo)
    listed = transport.ssh_call(
        host_cfg,
        "list",
        {"limit": 50, "project_id": proj_id},
        read_only_transport=True,
    )
    runs = [r for r in (listed.get("runs") or []) if isinstance(r, dict) and r.get("run_id")]

    if target == "last":
        if not runs:
            if proj_id:
                raise ValueError(
                    f"No runs found for project on host {host_cfg['name']!r} "
                    "(pass --no-project to search across all projects)"
                )
            raise ValueError(f"No runs found on host {host_cfg['name']!r}")
        return host_cfg, resolved, str(runs[0]["run_id"])

    for r in runs:
        if r["run_id"] == target:
            return host_cfg, resolved, target
    for r in runs:
        if r.get("label") == target:
            return host_cfg, resolved, str(r["run_id"])
    prefix_matches = [str(r["run_id"]) for r in runs if str(r["run_id"]).startswith(target)]
    if len(prefix_matches) == 1:
        return host_cfg, resolved, prefix_matches[0]
    if len(prefix_matches) > 1:
        sample = ", ".join(prefix_matches[:5])
        raise ValueError(f"Ambiguous run prefix {target!r} on host {host_cfg['name']!r}; matches: {sample}")
    if IDENT_RE.fullmatch(target):
        return host_cfg, resolved, target
    raise ValueError(f"No run matching {target!r} on host {host_cfg['name']!r}")


def op_ps(
    *,
    host: str | None = None,
    repo: str | Path | None = None,
    all_runs: bool = False,
    project: str = "",
    limit: int = 20,
    config: str | Path | None = None,
) -> dict:
    """List recent/active runs (repo-aware by default; --all scans all projects or entire fleet)."""
    if isinstance(limit, bool) or not isinstance(limit, int) or limit < 1:
        raise ValueError("limit must be a positive integer")
    cfg_path = resolve_config_path(config)
    if all_runs and not host:
        _, hosts = load_hosts_config(cfg_path)
        host_names = list(hosts)

        def fetch_one(hname: str) -> tuple[str, list[dict], str]:
            try:
                res = transport.ssh_call(
                    hosts[hname],
                    "list",
                    {"limit": limit, "project_id": project},
                    timeout=15,
                    read_only_transport=True,
                )
                rows = []
                for row in res.get("runs") or []:
                    if isinstance(row, dict):
                        item = dict(row)
                        item.setdefault("host", hname)
                        rows.append(item)
                return hname, rows, ""
            except Exception as exc:
                return hname, [], str(exc)

        from concurrent.futures import ThreadPoolExecutor

        with ThreadPoolExecutor(max_workers=min(8, max(1, len(host_names)))) as pool:
            results = list(pool.map(fetch_one, host_names))
        all_rows: list[dict] = []
        errors: dict[str, str] = {}
        for hname, rows, err in results:
            if err:
                errors[hname] = err
            else:
                all_rows.extend(rows)
        # Keep active first (non-terminal), and newest submitted_at first within each bucket.
        active = sorted(
            [r for r in all_rows if r.get("status") not in TERMINAL],
            key=lambda r: str(r.get("submitted_at") or ""),
            reverse=True,
        )
        finished = sorted(
            [r for r in all_rows if r.get("status") in TERMINAL],
            key=lambda r: str(r.get("submitted_at") or ""),
            reverse=True,
        )
        out: dict = {"all_hosts": True, "runs": (active + finished)[:limit]}
        if errors:
            out["errors"] = errors
        return out

    host_cfg, resolved = _select_host_for_run_op(cfg_path, host, repo)
    proj_filter = project
    if not proj_filter and not all_runs and resolved is not None and resolved["workspace"] is not None:
        proj_filter = resolved["workspace"]["project_id"]
    res = transport.ssh_call(
        host_cfg,
        "list",
        {"limit": limit, "project_id": proj_filter},
        read_only_transport=True,
    )
    out = {"host": host_cfg["name"], "runs": res.get("runs", [])}
    if proj_filter:
        out["project_id"] = proj_filter
    return out


def op_logs(
    target: str,
    *,
    host: str | None = None,
    repo: str | Path | None = None,
    follow: bool = False,
    wait: float | str | None = None,
    retry_window: float | None = None,
    offset: int | None = None,
    tail_bytes: int = 8192,
    raw_log: bool = False,
    log_grep: str = "",
    log_exclude: str = "",
    config: str | Path | None = None,
) -> dict:
    """Inspect, wait for, or stream logs for a run (`id | prefix | label | last`)."""
    wait_until = (wait == "done")
    if wait is not None and not wait_until:
        if isinstance(wait, bool) or not isinstance(wait, (int, float)) or not math.isfinite(wait) or wait < 0:
            raise ValueError("--wait must be a finite non-negative number of seconds (or 'done')")
    if offset is not None:
        if isinstance(offset, bool) or not isinstance(offset, int) or offset < 0:
            raise ValueError("--offset must be a non-negative integer")
    if retry_window is not None:
        if isinstance(retry_window, bool) or not isinstance(retry_window, (int, float)) or not math.isfinite(retry_window) or retry_window < 0:
            raise ValueError("--retry-window must be a finite non-negative number of seconds")
        if not wait_until and not follow:
            raise ValueError("--retry-window requires bare --wait (until done) or -f/--follow")
    if isinstance(tail_bytes, bool) or not isinstance(tail_bytes, int) or tail_bytes <= 0 or tail_bytes > MAX_LOG_TAIL_BYTES:
        raise ValueError(f"--tail-bytes must be an integer between 1 and {MAX_LOG_TAIL_BYTES}")
    if log_grep or log_exclude:
        if follow:
            raise ValueError("--grep/--exclude cannot be combined with -f/--follow")
        if raw_log:
            raise ValueError("--grep/--exclude cannot be combined with --raw-log")
        if offset is not None:
            raise ValueError("--grep/--exclude cannot be combined with --offset")
    if follow and wait is not None:
        raise ValueError("-f/--follow cannot be combined with --wait")
    if follow and (offset is not None or tail_bytes != 8192):
        raise ValueError("-f/--follow cannot be combined with --offset or --tail-bytes")

    cfg_path = resolve_config_path(config)
    host_cfg, resolved, rid = _resolve_run_target(target, cfg_path, host, repo)
    if follow:
        return follow_run(
            host_cfg,
            rid,
            raw_log=raw_log,
            retry_window=600.0 if retry_window is None else float(retry_window),
        )
    if wait_until:
        return wait_until_done(
            host_cfg,
            rid,
            retry_window=600.0 if retry_window is None else float(retry_window),
            offset=offset,
            tail_bytes=tail_bytes,
            raw_log=raw_log,
            log_grep=log_grep,
            log_exclude=log_exclude,
            config_path=cfg_path,
        )
    wait_sec = 0.0 if wait is None else float(wait)
    return wait_for_status(
        host_cfg,
        rid,
        wait_sec,
        offset=offset,
        tail_bytes=tail_bytes,
        raw_log=raw_log,
        log_grep=log_grep,
        log_exclude=log_exclude,
        config_path=cfg_path,
        other_bound_hosts=_other_bound_hosts(resolved, host_cfg["name"]),
    )


def op_cancel(
    target: str,
    *,
    host: str | None = None,
    repo: str | Path | None = None,
    grace_sec: float = 1.5,
    config: str | Path | None = None,
) -> dict:
    if isinstance(grace_sec, bool) or not isinstance(grace_sec, (int, float)) or not math.isfinite(grace_sec) or not (0.0 <= grace_sec <= 60.0):
        raise ValueError("--grace-sec must be a finite number between 0 and 60")
    cfg_path = resolve_config_path(config)
    host_cfg, _, rid = _resolve_run_target(target, cfg_path, host, repo)
    grace_val = float(grace_sec)
    return transport.ssh_call(
        host_cfg,
        "cancel",
        {"run_id": rid, "grace_sec": grace_val},
        timeout=max(60.0, grace_val + 30.0),
    )


def op_pull(
    target: str,
    destination: str | Path | None = None,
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
    if not isinstance(target, str) or not target:
        raise ValueError("pull requires a target (<run|prefix|label|last> or shared:<rel>)")
    cfg_path = resolve_config_path(config)
    if target.startswith("shared:"):
        first_shared = rel_path(target[len("shared:"):], "shared target")
        if repo is None:
            raise ValueError("Pulling shared:<rel> requires a project directory (--repo or project cwd)")
        dest_path = Path(destination) if destination else Path("shared-pull")
        all_shared = [first_shared, *[p for p in shared_paths if p != first_shared]]
        resolved = resolve_effective_config(
            cfg_path,
            repo_dir=Path(repo),
            cli_host=host,
            inspect_dirty=False,
            inspect_git_refs=False,
            allow_ephemeral=True,
        )
        return transfer.pull_run_files(
            resolved["host"],
            None,
            dest_path,
            max_file_mib=max_file_mib,
            artifacts=list(artifacts),
            paths=list(paths),
            shared_paths=all_shared,
            workspace=resolved["workspace"],
            paths_only=paths_only,
            force=force,
        )
    host_cfg, _, rid = _resolve_run_target(target, cfg_path, host, repo)
    dest_path = Path(destination) if destination else Path(rid)
    return transfer.pull_run_files(
        host_cfg,
        rid,
        dest_path,
        max_file_mib=max_file_mib,
        artifacts=list(artifacts),
        paths=list(paths),
        shared_paths=list(shared_paths),
        paths_only=paths_only,
        force=force,
    )


def op_ssh_sessions(
    action: str,
    *,
    name: str = "",
    host: str | None = None,
    config: str | Path | None = None,
) -> dict:
    """List or reset local Direct Shell Plane sessions offline."""
    if action not in ("list", "reset"):
        raise ValueError(f"Unsupported ssh session action: {action!r}")
    cfg_path = resolve_config_path(config)
    default_host, hosts = load_hosts_config_optional(cfg_path)
    if not hosts and not host:
        load_hosts_config(cfg_path)
    host_cfg, _ = select_host_from_catalog(default_host, hosts, cli_host=host, allow_ephemeral=True)
    config_id = shell_plane.shell_config_id(cfg_path)
    if action == "list":
        return shell_plane.list_shell_sessions(host_cfg, config_id, cfg_path)
    if not name:
        raise ValueError("--reset-session requires a session name")
    return shell_plane.reset_shell_session(host_cfg, config_id, name, cfg_path)


def _expand_tilde_shell_expr(raw: str) -> str:
    """Convert '~' or '~/sub' into safe shell expression \"$HOME/sub\", else shlex.quote(raw)."""
    if raw == "~":
        return '"$HOME"'
    if raw.startswith("~/"):
        return '"$HOME/"' + shlex.quote(raw[2:])
    return shlex.quote(raw)


def op_ssh_interactive(
    *,
    host: str | None = None,
    repo: str | Path | None = None,
    no_project: bool = False,
    workspace: str = "",
    config: str | Path | None = None,
    dry_run: bool = False,
) -> dict | int:
    """Attach an interactive PTY SSH shell into the synced remote workspace (or $HOME).

    Never places secret environment values onto the remote SSH command line; only
    workspace path and non-secret PATH directories are included.
    """
    cfg_path = resolve_config_path(config)
    eff_repo = None if no_project else repo
    resolved = resolve_effective_config(
        cfg_path,
        repo_dir=Path(eff_repo) if eff_repo is not None else None,
        cli_host=host,
        workspace_override="" if eff_repo is None else workspace,
        inspect_dirty=False,
        inspect_git_refs=False,
        allow_ephemeral=True,
    )
    host_cfg = resolved["host"]
    ws = resolved.get("workspace")
    workdir = ws["workdir"] if ws is not None else ""
    rel_sub = ws.get("rel_subdir", "") if ws is not None else ""
    remote_parts: list[str] = []
    if workdir:
        w_expr = _expand_tilde_shell_expr(workdir)
        target_expr = (w_expr + "/" + shlex.quote(rel_sub)) if rel_sub else w_expr
        remote_parts.append(f"if [ -d {target_expr} ]; then cd {target_expr}; elif [ -d {w_expr} ]; then cd {w_expr}; fi")
        path_exprs: list[str] = []
        for item in resolved.get("path_layers", []):
            entry = item.get("entry", "")
            if not isinstance(entry, str) or not entry:
                continue
            if entry.startswith("/") or entry.startswith("~"):
                path_exprs.append(_expand_tilde_shell_expr(entry))
            else:
                path_exprs.append(w_expr + "/" + shlex.quote(entry))
        if path_exprs:
            remote_parts.append('export PATH=' + ":".join(path_exprs) + ':"$PATH"')
        remote_parts.append('exec "${SHELL:-/bin/bash}" -l')
    remote_cmd = "; ".join(remote_parts)
    argv = transport.build_interactive_ssh_argv(
        host_cfg,
        remote_command=remote_cmd,
        control_mode="reuse" if dry_run else "auto",
    )
    if dry_run:
        return {
            "status": "dry_run",
            "host": host_cfg["name"],
            "ssh": host_cfg["ssh"],
            "workdir": workdir,
            "argv": argv,
        }
    loc = workdir or "$HOME"
    print(f"remote-run: connecting to {host_cfg['name']} ({loc})...", file=sys.stderr, flush=True)
    proc = subprocess.run(argv, check=False)
    return int(proc.returncode)


def parse_tunnel_spec(spec: str) -> tuple[int, int]:
    """Parse 'PORT' or 'LOCAL:REMOTE' into validated (local_port, remote_port) loopback pair."""
    if not isinstance(spec, str) or not spec.strip():
        raise ValueError(f"Invalid tunnel spec {spec!r}; use PORT or LOCAL:REMOTE (e.g. 6006 or 8080:6006)")
    parts = spec.strip().split(":")
    if len(parts) == 1:
        if not parts[0].isdigit():
            raise ValueError(f"Invalid tunnel port {spec!r}; expected integer 1..65535")
        p = int(parts[0])
        if not (1 <= p <= 65535):
            raise ValueError(f"Port out of range in {spec!r}; expected 1..65535")
        return p, p
    if len(parts) == 2 and parts[0].isdigit() and parts[1].isdigit():
        lp, rp = int(parts[0]), int(parts[1])
        if not (1 <= lp <= 65535 and 1 <= rp <= 65535):
            raise ValueError(f"Port out of range in {spec!r}; expected 1..65535")
        return lp, rp
    raise ValueError(
        f"Invalid tunnel spec {spec!r}; use PORT or LOCAL:REMOTE (loopback 127.0.0.1 only)"
    )


def op_tunnel(
    specs: list[str],
    *,
    host: str | None = None,
    repo: str | Path | None = None,
    dry_run: bool = False,
    config: str | Path | None = None,
) -> dict:
    """Open loopback-only SSH local port forward(s) (127.0.0.1 -> remote 127.0.0.1)."""
    if not specs:
        raise ValueError("tunnel requires at least one port (e.g. `remote-run tunnel 6006`)")
    forwards = [parse_tunnel_spec(s) for s in specs]
    seen_local: set[int] = set()
    for lp, _ in forwards:
        if lp in seen_local:
            raise ValueError(f"Duplicate local tunnel port: {lp}")
        seen_local.add(lp)
    cfg_path = resolve_config_path(config)
    host_cfg, _ = _select_host_for_run_op(cfg_path, host, repo)
    argv = transport.build_tunnel_ssh_argv(host_cfg, forwards)
    fwd_rows = [
        {
            "local_port": lp,
            "remote_port": rp,
            "local_bind": f"127.0.0.1:{lp}",
            "remote_target": f"127.0.0.1:{rp}",
            "url": f"http://127.0.0.1:{lp}",
        }
        for lp, rp in forwards
    ]
    if dry_run:
        return {
            "status": "dry_run",
            "host": host_cfg["name"],
            "ssh": host_cfg["ssh"],
            "forwards": fwd_rows,
            "argv": argv,
        }
    print(f"Tunnel open via {host_cfg['name']} (Ctrl-C to close):", file=sys.stderr, flush=True)
    for row in fwd_rows:
        print(f"  {row['url']}  ->  remote {row['remote_target']}", file=sys.stderr, flush=True)
    proc = subprocess.Popen(argv, stdin=subprocess.DEVNULL, start_new_session=True)
    try:
        rc = proc.wait()
    except KeyboardInterrupt:
        transport._terminate_process_group(proc)
        print("\nremote-run: tunnel closed.", file=sys.stderr)
        raise SystemExit(130)
    finally:
        if proc.returncode is None:
            transport._terminate_process_group(proc)
    if rc != 0:
        raise RuntimeError(f"ssh tunnel exited {rc} (check port availability or SSH connectivity)")
    return {"status": "closed", "host": host_cfg["name"], "forwards": fwd_rows}


def op_prune(
    *,
    host: str | None = None,
    repo: str | Path | None = None,
    days: float = 14.0,
    apply: bool = False,
    verbose: bool = False,
    config: str | Path | None = None,
) -> dict:
    if isinstance(days, bool) or not isinstance(days, (int, float)) or not math.isfinite(days) or days < 0:
        raise ValueError("days must be a non-negative finite number")
    cfg_path = resolve_config_path(config)
    host_cfg, _ = _select_host_for_run_op(cfg_path, host, repo)
    return transport.ssh_call(
        host_cfg, "prune", {"days": days, "apply": apply, "verbose": verbose}, read_only_transport=(not apply),
    )
