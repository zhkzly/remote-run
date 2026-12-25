"""Run monitoring/management (ps, logs, cancel, pull, clean) and interactive SSH / loopback tunnels."""
from __future__ import annotations

import base64
import codecs
from contextlib import suppress
import json
import math
from pathlib import Path
import re
import shlex
import subprocess
import sys
import time
from uuid import uuid4

from remote_run_local import transfer, transport
from remote_run_local.config import (
    derive_project_id,
    is_safe_project_dir,
    load_hosts_config,
    load_hosts_config_optional,
    resolve_effective_config,
    resolve_project_files,
    resolve_repo_context,
    select_host_from_catalog,
)
from remote_run_local.core import (
    MARKER_VERSION,
    MAX_LOG_TAIL_BYTES,
    ROOT_MARKER,
    TERMINAL,
    check_env_map,
    now,
    rel_path,
    remote_path,
    validate_path_entry,
)
from remote_run_local.service.state import (
    _LocalOutputError,
    is_transient_transport_error,
    resolve_run_target,
)

_SSH_SHELL_SNIPPET_RE = re.compile(r"[\s|&;<>()$`'\"*?~={}\[\]\n]")


def _select_host_and_resolved(
    config_path: Path,
    *,
    repo_dir: Path | None = None,
    cli_host: str | None = None,
    workspace: str = "",
    venv: str = "",
    paths: tuple[str, ...] = (),
    env: dict[str, str] | None = None,
    validate_gpus: bool = False,
    enforce_gpu_env: bool | None = None,
) -> tuple[dict, dict | None]:
    default_host, hosts = load_hosts_config_optional(config_path)
    if not hosts and not cli_host:
        load_hosts_config(config_path)
    if repo_dir is not None and is_safe_project_dir(repo_dir):
        resolved = resolve_effective_config(
            config_path,
            repo_dir=repo_dir,
            cli_host=cli_host,
            workspace_override=workspace,
            cli_venv=venv,
            cli_paths=paths,
            cli_env=env,
            inspect_dirty=False,
            inspect_git_refs=False,
            allow_ephemeral=True,
            validate_gpus=validate_gpus,
            enforce_gpu_env=enforce_gpu_env,
        )
        return resolved["host"], resolved
    selected, _ = select_host_from_catalog(default_host, hosts, cli_host=cli_host, allow_ephemeral=True)
    return selected, None


def follow_run_stream(
    host: dict,
    run_id: str,
    *,
    offset: int = 0,
    stream_raw: bool = False,
    max_tail_bytes: int = 65536,
) -> dict:
    """Stream run.log with automatic reconnects until terminal state."""
    cur_offset = max(0, int(offset))
    decoder = codecs.getincrementaldecoder("utf-8")("replace")
    tail_buf = bytearray()
    dropped_bytes = 0
    final_state: dict | None = None
    reconnects = 0
    max_reconnects = 6

    def _write_stdout_raw(data: bytes) -> None:
        if not data:
            return
        try:
            bin_out = getattr(sys.stdout, "buffer", None)
            if bin_out is not None:
                bin_out.write(data)
                bin_out.flush()
            else:
                sys.stdout.write(decoder.decode(data, final=False))
                sys.stdout.flush()
        except BrokenPipeError as exc:
            raise _LocalOutputError("stdout pipe closed") from exc

    while True:
        stream_done = False

        def on_event(ev: dict) -> None:
            nonlocal cur_offset, dropped_bytes, final_state, stream_done
            etype = ev.get("type")
            if etype == "chunk":
                raw = base64.b64decode(ev.get("data_b64", ""))
                nxt = int(ev.get("next_offset", cur_offset + len(raw)))
                if nxt > cur_offset:
                    trim = max(0, nxt - cur_offset)
                    chunk = raw[-trim:] if trim <= len(raw) else raw
                    cur_offset = nxt
                    if stream_raw:
                        _write_stdout_raw(chunk)
                    elif max_tail_bytes <= 0:
                        dropped_bytes += len(chunk)
                    else:
                        tail_buf.extend(chunk)
                        if len(tail_buf) > max_tail_bytes:
                            over = len(tail_buf) - max_tail_bytes
                            dropped_bytes += over
                            del tail_buf[:over]
                            while tail_buf and 0x80 <= tail_buf[0] <= 0xBF:
                                del tail_buf[0]
                                dropped_bytes += 1
            elif etype == "done":
                stream_done = True
                if isinstance(ev.get("next_offset"), int):
                    cur_offset = max(cur_offset, int(ev["next_offset"]))
                if isinstance(ev.get("state"), dict):
                    final_state = ev["state"]

        try:
            transport.ssh_call_stream(
                host,
                "stream_log",
                {"run_id": run_id, "offset": cur_offset},
                on_event=on_event,
                idle_timeout=45.0,
            )
            if final_state is not None and final_state.get("status") in TERMINAL:
                break
            if not stream_done:
                reconnects += 1
                if reconnects > max_reconnects:
                    raise RuntimeError(f"Log stream ended unexpectedly for run {run_id}")
                time.sleep(min(2.0, 0.5 * reconnects))
        except Exception as exc:
            if isinstance(exc, _LocalOutputError) or not is_transient_transport_error(exc):
                raise
            reconnects += 1
            if reconnects > max_reconnects:
                raise
            if transport.has_managed_control_socket(host):
                transport.evict_ssh_control(host)
            time.sleep(min(3.0, 0.5 * reconnects))

    assert final_state is not None
    if stream_raw:
        with suppress(_LocalOutputError):
            rem = decoder.decode(b"", final=True)
            if rem:
                sys.stdout.write(rem)
                sys.stdout.flush()
        final_state["streamed"] = True
    else:
        final_state["log"] = {
            "text": bytes(tail_buf).decode("utf-8", errors="replace"),
            "next_offset": cur_offset,
            "truncated": dropped_bytes > 0,
        }
    return final_state


def op_ps(
    *,
    config_path: Path,
    repo_dir: Path | None = None,
    cli_host: str | None = None,
    all_projects: bool = False,
    limit: int = 20,
) -> dict:
    if isinstance(limit, bool) or not isinstance(limit, int) or not (1 <= limit <= 200):
        raise ValueError("--limit must be an integer between 1 and 200")
    host, resolved = _select_host_and_resolved(config_path, repo_dir=repo_dir, cli_host=cli_host)
    project_id = ""
    if not all_projects and resolved is not None and resolved.get("workspace"):
        project_id = resolved["workspace"]["project_id"]
    elif not all_projects and repo_dir is not None and is_safe_project_dir(repo_dir):
        with suppress(ValueError):
            ctx = resolve_repo_context(repo_dir)
            layers = [("project", cfg) for cfg in resolve_project_files(ctx) if cfg]
            project_id, _ = derive_project_id(ctx, layers)
    res = transport.ssh_call(
        host,
        "list",
        {"project_id": project_id, "limit": limit},
        timeout=30,
        read_only_transport=True,
    )
    return {
        "status": "ok",
        "host": host["name"],
        "project_id": project_id,
        "runs": res.get("runs", []),
    }


def op_logs(
    target: str = "last",
    *,
    config_path: Path,
    repo_dir: Path | None = None,
    cli_host: str | None = None,
    all_projects: bool = False,
    follow: bool = False,
    wait: bool = False,
    wait_sec: float = 0.0,
    offset: int | None = None,
    tail_bytes: int = 8192,
    stream_raw: bool = False,
) -> dict:
    if isinstance(tail_bytes, bool) or not isinstance(tail_bytes, int) or tail_bytes < 1 or tail_bytes > MAX_LOG_TAIL_BYTES:
        raise ValueError(f"--tail must be between 1 and {MAX_LOG_TAIL_BYTES}")
    if isinstance(wait_sec, bool) or not math.isfinite(wait_sec) or wait_sec < 0:
        raise ValueError("--wait-sec must be a finite non-negative number")
    if offset is not None and (isinstance(offset, bool) or not isinstance(offset, int) or offset < 0):
        raise ValueError("--offset must be a non-negative integer")
    if follow and (wait or wait_sec > 0):
        raise ValueError("Cannot combine --follow (-f) with --wait/--wait-sec")
    host, _, run_id = resolve_run_target(
        target, config_path=config_path, repo_dir=repo_dir, cli_host=cli_host, all_projects=all_projects,
    )

    if follow:
        try:
            if stream_raw and offset is None:
                snap = transport.ssh_call(
                    host,
                    "run_status",
                    {"run_id": run_id, "wait_sec": 0.0, "tail_bytes": tail_bytes},
                    timeout=30,
                    read_only_transport=True,
                )
                log_info = snap.get("log") or {}
                if log_info.get("text"):
                    txt = log_info["text"] + ("\n" if log_info.get("ends_with_newline") else "")
                    try:
                        sys.stdout.write(txt)
                        sys.stdout.flush()
                    except BrokenPipeError as exc:
                        raise _LocalOutputError("stdout pipe closed") from exc
                if snap.get("status") in TERMINAL:
                    snap["streamed"] = True
                    return snap
                start_offset = int(log_info.get("next_offset", 0))
            else:
                start_offset = offset if offset is not None else 0
            return follow_run_stream(
                host,
                run_id,
                offset=start_offset,
                stream_raw=stream_raw,
                max_tail_bytes=tail_bytes,
            )
        except KeyboardInterrupt:
            return {
                "status": "detached",
                "run_id": run_id,
                "host": host["name"],
                "detached_by_interrupt": True,
                "streamed": stream_raw,
            }

    if wait and wait_sec == 0.0:
        try:
            return follow_run_stream(host, run_id, offset=offset or 0, stream_raw=False, max_tail_bytes=tail_bytes)
        except KeyboardInterrupt:
            return {
                "status": "detached",
                "run_id": run_id,
                "host": host["name"],
                "detached_by_interrupt": True,
                "streamed": False,
            }

    return transport.ssh_call(
        host,
        "run_status",
        {
            "run_id": run_id,
            "wait_sec": float(wait_sec),
            "offset": offset,
            "tail_bytes": tail_bytes,
        },
        timeout=max(30.0, float(wait_sec) + 15.0),
        read_only_transport=(wait_sec == 0.0),
    )


def op_cancel(
    target: str = "last",
    *,
    config_path: Path,
    repo_dir: Path | None = None,
    cli_host: str | None = None,
    all_projects: bool = False,
    grace_sec: float = 1.5,
) -> dict:
    if isinstance(grace_sec, bool) or not math.isfinite(grace_sec) or not (0.0 <= grace_sec <= 60.0):
        raise ValueError("--grace must be a finite number between 0 and 60 seconds")
    host, _, run_id = resolve_run_target(
        target, config_path=config_path, repo_dir=repo_dir, cli_host=cli_host, all_projects=all_projects,
    )
    return transport.ssh_call(
        host,
        "cancel",
        {"run_id": run_id, "grace_sec": float(grace_sec)},
        timeout=max(30.0, float(grace_sec) + 20.0),
    )


def op_clean(
    *,
    config_path: Path,
    repo_dir: Path | None = None,
    cli_host: str | None = None,
    days: float = 30.0,
    apply_del: bool = False,
    verbose: bool = False,
) -> dict:
    if isinstance(days, bool) or not math.isfinite(days) or days < 0.0:
        raise ValueError("--days must be a finite non-negative number")
    host, _ = _select_host_and_resolved(config_path, repo_dir=repo_dir, cli_host=cli_host)
    res = transport.ssh_call(
        host,
        "prune",
        {"days": float(days), "apply": apply_del, "verbose": verbose},
        timeout=120,
        read_only_transport=not apply_del,
    )
    res["status"] = "pruned" if apply_del else "dry_run"
    return res


def op_pull(
    targets: list[str],
    *,
    config_path: Path,
    repo_dir: Path | None = None,
    cli_host: str | None = None,
    workspace: str = "",
    run_target: str | None = None,
    dest: str = "",
    max_file_mib: int = 0,
    exclude: list[str] = (),
    force: bool = False,
    all_projects: bool = False,
) -> dict:
    if run_target is not None:
        if targets:
            raise ValueError("Do not pass positional paths together with --run")
        if workspace:
            raise ValueError("--workspace cannot be combined with --run pull")
        host, _, run_id = resolve_run_target(
            run_target, config_path=config_path, repo_dir=repo_dir, cli_host=cli_host, all_projects=all_projects,
        )
        base_dir = repo_dir if (repo_dir is not None and is_safe_project_dir(repo_dir)) else Path.cwd()
        if repo_dir is not None and is_safe_project_dir(repo_dir):
            with suppress(ValueError):
                base_dir = resolve_repo_context(repo_dir)["repo_root"]
        dest_path = Path(dest) if dest else (base_dir / ".remote-run-pulls" / run_id)
        return transfer.pull_files(
            host,
            dest_path,
            mode="run",
            run_id=run_id,
            max_file_mib=max_file_mib,
            exclude=list(exclude),
            force=force,
        )

    if not targets:
        raise ValueError("Specify path(s) to pull (e.g. `remote-run pull outputs/ckpt.pt`), or pass `--run [TARGET]`")
    shared_flags = [t.startswith("shared:") for t in targets]
    if any(shared_flags) and not all(shared_flags):
        raise ValueError("Cannot mix `shared:<path>` and workspace paths in a single pull command")
    if all(shared_flags) and workspace:
        raise ValueError("--workspace cannot be combined with shared: pull")
    host, resolved = _select_host_and_resolved(
        config_path, repo_dir=repo_dir, cli_host=cli_host, workspace=workspace,
    )
    ws = resolved.get("workspace") if resolved else None
    if ws is None:
        raise ValueError("Workspace/shared pull requires being inside a project repository")

    if all(shared_flags):
        clean_paths = [rel_path(t[len("shared:"):], "shared pull path") for t in targets]
        dest_path = Path(dest) if dest else (Path(resolved["repo_ctx"]["repo_root"]) / "shared-pull")
        return transfer.pull_files(
            host,
            dest_path,
            mode="shared",
            paths=clean_paths,
            workspace=ws,
            max_file_mib=max_file_mib,
            exclude=list(exclude),
            force=force,
        )

    clean_paths = [rel_path(t, "workspace pull path") for t in targets]
    dest_path = Path(dest) if dest else Path(resolved["repo_ctx"]["repo_root"])
    return transfer.pull_files(
        host,
        dest_path,
        mode="workspace",
        paths=clean_paths,
        workspace=ws,
        max_file_mib=max_file_mib,
        exclude=list(exclude),
        force=force,
    )


def _write_remote_ephemeral_env(host: dict, env_map: dict[str, str]) -> str:
    """Create a 0600 env file under O_NOFOLLOW-verified root/tmp via stdin JSON."""
    tok = uuid4().hex[:16]
    remote_tmp_py = (
        "import json,os,shlex,stat,sys\n"
        "p=json.loads(sys.stdin.read())\n"
        "r=os.path.expanduser(p['root'])\n"
        "euid=os.geteuid()\n"
        "def ensure_dir(name,parent_fd=None):\n"
        "    kw={'dir_fd':parent_fd} if parent_fd is not None else {}\n"
        "    try:\n"
        "        fd=os.open(name,os.O_RDONLY|os.O_DIRECTORY|os.O_NOFOLLOW,**kw)\n"
        "    except FileNotFoundError:\n"
        "        try:\n"
        "            os.mkdir(name,0o700,**kw)\n"
        "        except FileExistsError:\n"
        "            pass\n"
        "        fd=os.open(name,os.O_RDONLY|os.O_DIRECTORY|os.O_NOFOLLOW,**kw)\n"
        "    st=os.fstat(fd)\n"
        "    if st.st_uid!=euid or (st.st_mode&0o022):\n"
        "        os.close(fd)\n"
        "        sys.exit(1)\n"
        "    os.fchmod(fd,0o700)\n"
        "    return fd\n"
        "def verify_marker(rfd):\n"
        "    mfd=os.open(p['root_marker'],os.O_RDONLY|os.O_NOFOLLOW,dir_fd=rfd)\n"
        "    mst=os.fstat(mfd)\n"
        "    if not stat.S_ISREG(mst.st_mode) or mst.st_uid!=euid or (mst.st_mode&0o022):\n"
        "        os.close(mfd)\n"
        "        sys.exit(1)\n"
        "    with os.fdopen(mfd,'r',encoding='utf-8') as mf:\n"
        "        if json.load(mf).get('schema_version')!=p['marker_version']:\n"
        "            sys.exit(1)\n"
        "os.makedirs(os.path.dirname(r) or '/',exist_ok=True)\n"
        "rfd=ensure_dir(r)\n"
        "try:\n"
        "    verify_marker(rfd)\n"
        "except FileNotFoundError:\n"
        "    if os.listdir(rfd):\n"
        "        os.close(rfd)\n"
        "        sys.exit(1)\n"
        "    try:\n"
        "        mfd=os.open(p['root_marker'],os.O_WRONLY|os.O_CREAT|os.O_EXCL|os.O_NOFOLLOW,0o600,dir_fd=rfd)\n"
        "        with os.fdopen(mfd,'w',encoding='utf-8') as mf:\n"
        "            json.dump({'schema_version':p['marker_version'],'created_at':p['now']},mf)\n"
        "    except FileExistsError:\n"
        "        verify_marker(rfd)\n"
        "tfd=ensure_dir('tmp',parent_fd=rfd)\n"
        "os.close(rfd)\n"
        "fd=os.open(p['name'],os.O_WRONLY|os.O_CREAT|os.O_EXCL|os.O_NOFOLLOW,0o600,dir_fd=tfd)\n"
        "os.close(tfd)\n"
        "with os.fdopen(fd,'w',encoding='utf-8') as fh:\n"
        "    for k,v in p['env'].items():\n"
        "        fh.write(f'export {k}={shlex.quote(v)}\\n')\n"
        "print(os.path.join(r,'tmp',p['name']))\n"
    )
    payload = json.dumps({
        "root": host["root"],
        "name": f"env_{tok}.sh",
        "env": env_map,
        "root_marker": ROOT_MARKER,
        "marker_version": MARKER_VERSION,
        "now": now(),
    }, allow_nan=False)
    remote_cmd = shlex.join(["python3", "-I", "-B", "-c", remote_tmp_py])
    res = transport.ssh_exec_passthrough(
        host,
        remote_cmd,
        stdin_bytes=payload.encode("utf-8"),
        timeout_sec=15.0,
        capture_bounded=True,
        control_mode="auto",
    )
    if res["returncode"] != 0:
        err = res.get("stderr_text") or res.get("stdout_text") or f"exit {res['returncode']}"
        raise RuntimeError(f"Failed to stage remote ssh environment securely: {err.strip()}")
    lines = (res.get("stdout_text") or "").strip().splitlines()
    if not lines:
        raise RuntimeError("Failed to stage remote ssh environment securely: empty response")
    return lines[-1]


def _shell_path_expr(raw: str) -> str:
    if raw.startswith("~/"):
        return '"$HOME"/' + shlex.quote(raw[2:])
    if raw == "~":
        return '"$HOME"'
    return shlex.quote(raw)


def op_ssh(
    target_host: str | None = None,
    cmd: list[str] = (),
    *,
    config_path: Path,
    repo_dir: Path | None = None,
    workspace: str = "",
    remote_dir: str = "",
    venv: str = "",
    paths: tuple[str, ...] = (),
    env: dict[str, str] | None = None,
    no_cd: bool = False,
    timeout_sec: float = 60.0,
    capture_bounded: bool = False,
    json_mode: bool = False,
) -> dict:
    """Open interactive workspace PTY SSH or run passthrough command with venv/env."""
    if isinstance(timeout_sec, bool) or not math.isfinite(timeout_sec) or timeout_sec < 0.0:
        raise ValueError("--timeout must be a finite non-negative number of seconds (0 for unlimited)")
    if no_cd and remote_dir:
        raise ValueError("Cannot combine --no-cd and --remote-dir")
    if remote_dir:
        remote_dir = remote_path(remote_dir, "--remote-dir")
    interactive = not bool(cmd)
    if len(cmd) == 1 and not cmd[0].strip():
        raise ValueError("Remote ssh command cannot be empty")
    if interactive and json_mode:
        raise ValueError("Interactive `remote-run ssh` cannot be combined with JSON output mode; pass `-- <command>`")
    if interactive and not (sys.stdin.isatty() and sys.stdout.isatty()):
        raise ValueError("Interactive `remote-run ssh` requires a TTY; pass `-- <command>` to execute non-interactively")

    host, resolved = _select_host_and_resolved(
        config_path,
        repo_dir=repo_dir,
        cli_host=target_host,
        workspace=workspace,
        venv=venv,
        paths=paths,
        env=env,
        validate_gpus=False,
        enforce_gpu_env=False,
    )
    ws = resolved.get("workspace") if resolved else None
    valid_cli_env = check_env_map(
        env or {}, "invocation.env", reject_reserved=True, gpu_managed=False,
    )
    all_env: dict[str, str] = {}
    if resolved is not None:
        all_env.update(resolved.get("config_env") or {})
        all_env.update(valid_cli_env)
    else:
        all_env.update(check_env_map(host.get("env") or {}, f"hosts.{host['name']}.env", reject_reserved=True, gpu_managed=False))
        all_env.update(valid_cli_env)

    eff_venv = (resolved.get("venv") if resolved else "") or (
        validate_path_entry(venv, "invocation.venv", allow_relative=False) if venv else ""
    )
    cd_target = "" if no_cd else (remote_dir or (ws["workdir"] if ws else ""))

    env_file_remote = ""
    try:
        setup_parts: list[str] = []
        if all_env:
            env_file_remote = _write_remote_ephemeral_env(host, all_env)
            qf = shlex.quote(env_file_remote)
            setup_parts.append(f"if [ -f {qf} ]; then set -a; . {qf}; set +a; /bin/rm -f {qf} 2>/dev/null || rm -f {qf}; fi")
        if cd_target:
            cd_expr = _shell_path_expr(cd_target)
            if remote_dir:
                setup_parts.append(f"cd {cd_expr} || exit 1")
            else:
                setup_parts.append(
                    f"if [ -d {cd_expr} ]; then cd {cd_expr}; "
                    "else echo '[remote-run] workspace not synced yet; staying in $HOME' >&2; fi"
                )
        raw_paths = (
            [str(item.get("entry") or "") for item in (resolved.get("path_layers") or ())]
            if resolved is not None
            else (
                [validate_path_entry(p, "invocation.path", allow_relative=False) for p in paths]
                + [str(p) for p in (host.get("path") or ())]
            )
        )
        ordered_paths: list[str] = []
        seen_paths: set[str] = set()
        for entry in raw_paths:
            if entry and entry not in seen_paths:
                seen_paths.add(entry)
                ordered_paths.append(entry)
        ws_workdir = str(ws.get("workdir") or "") if ws else ""
        for entry in reversed(ordered_paths):
            if entry.startswith(("/", "~")):
                target_path = entry
            elif ws_workdir:
                target_path = ws_workdir if entry == "." else f"{ws_workdir.rstrip('/')}/{entry}"
            else:
                continue
            p_expr = _shell_path_expr(target_path)
            setup_parts.append(f'if [ -d {p_expr} ]; then export PATH={p_expr}:"$PATH"; fi')
        if eff_venv:
            if eff_venv.startswith(("/", "~")):
                venv_target = eff_venv
            elif ws_workdir:
                venv_target = ws_workdir if eff_venv == "." else f"{ws_workdir.rstrip('/')}/{eff_venv}"
            else:
                venv_target = ""
            if venv_target:
                v_expr = _shell_path_expr(venv_target)
                setup_parts.append(
                    f"if [ -d {v_expr}/bin ]; then export VIRTUAL_ENV={v_expr}; export PATH={v_expr}/bin:\"$PATH\"; fi"
                )

        prefix_cmd = "; ".join(setup_parts)
        if interactive:
            remote_line = (
                shlex.join(["bash", "--noprofile", "--norc", "-c", f'{prefix_cmd}; exec "${{SHELL:-/bin/bash}}" -i'])
                if prefix_cmd
                else ""
            )
            argv = transport.build_interactive_ssh_argv(host, remote_command=remote_line)
            proc = subprocess.run(argv, check=False)
            return {
                "status": "ok" if proc.returncode == 0 else "failed",
                "host": host["name"],
                "exit_code": proc.returncode,
                "interactive": True,
            }

        cmd_list = list(cmd)
        if len(cmd_list) == 1 and _SSH_SHELL_SNIPPET_RE.search(cmd_list[0]):
            exec_tail = "exec " + shlex.join(["bash", "--noprofile", "--norc", "-c", cmd_list[0]])
        else:
            exec_tail = "exec " + shlex.join(cmd_list)
        full_script = f"{prefix_cmd}; {exec_tail}" if prefix_cmd else exec_tail
        remote_cmd = shlex.join(["bash", "--noprofile", "--norc", "-c", full_script])
        t_lim = float(timeout_sec) if timeout_sec > 0 else None
        res = transport.ssh_exec_passthrough(
            host,
            remote_cmd,
            forward_stdin=True,
            timeout_sec=t_lim,
            capture_bounded=capture_bounded,
        )
        out: dict = {
            "status": "ok" if (res["returncode"] == 0 and not res["timed_out"]) else ("timed_out" if res["timed_out"] else "failed"),
            "host": host["name"],
            "exit_code": res["returncode"],
            "duration_sec": res["duration_sec"],
            "timed_out": res["timed_out"],
        }
        if capture_bounded:
            out["stdout"] = res.get("stdout_text", "")
            out["stderr"] = res.get("stderr_text", "")
            if res.get("stdout_overflow") or res.get("stdout_truncated") or res.get("stderr_truncated"):
                out["truncated"] = True
            if res.get("auth_hint"):
                out["auth_hint"] = res["auth_hint"]
                if out["status"] == "failed":
                    out["error"] = res["auth_hint"]
        return out
    finally:
        if env_file_remote:
            with suppress(Exception):
                transport.ssh_exec_passthrough(
                    host,
                    shlex.join(["rm", "-f", env_file_remote]),
                    timeout_sec=5.0,
                    capture_bounded=True,
                )


def _parse_tunnel_specs(specs: list[str]) -> list[tuple[int, int]]:
    out: list[tuple[int, int]] = []
    for raw in specs:
        s = raw.strip()
        if ":" in s:
            left, right = s.split(":", 1)
        else:
            left, right = s, s
        if not left.isdigit() or not right.isdigit():
            raise ValueError(f"Invalid tunnel spec {raw!r}; expected PORT or LOCAL:REMOTE (1..65535)")
        lp, rp = int(left), int(right)
        if not (1 <= lp <= 65535 and 1 <= rp <= 65535):
            raise ValueError(f"Tunnel ports in {raw!r} must be between 1 and 65535")
        out.append((lp, rp))
    return out


def op_tunnel(
    target_host: str | None,
    specs: list[str],
    *,
    config_path: Path,
    repo_dir: Path | None = None,
) -> dict:
    """Open loopback-only (127.0.0.1) SSH port forwards in the foreground."""
    if not specs:
        raise ValueError("Specify at least one port (e.g. `remote-run tunnel 6006`)")
    forwards = _parse_tunnel_specs(specs)
    host, _ = _select_host_and_resolved(config_path, repo_dir=repo_dir, cli_host=target_host)
    transport.verify_tunnel_ssh_config_safe(host)
    argv = transport.build_tunnel_ssh_argv(host, forwards)
    try:
        proc = subprocess.run(argv, check=False)
        rc = proc.returncode
    except KeyboardInterrupt:
        rc = 0
    return {
        "status": "ok" if rc == 0 else "failed",
        "host": host["name"],
        "tunnels": [f"127.0.0.1:{lp}->127.0.0.1:{rp}" for lp, rp in forwards],
        "exit_code": rc,
    }
