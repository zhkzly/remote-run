#!/usr/bin/env python3
"""Human + AI-agent SSH GPU/CPU compute runner, safe manifest sync, workspace ssh, and loopback tunnels."""
from __future__ import annotations

import argparse
from contextlib import suppress
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import time

from remote_run_local import __version__
from remote_run_local.core import parse_gpu_spec, parse_priority
from remote_run_local.render import render_human
from remote_run_local.service import exec_ops, init_ops, run_ops, skill_ops, status_ops
from remote_run_local.service.state import _LocalOutputError, resolve_config_path

_OK_STATUSES = {
    "ok", "ready", "completed", "queued", "running",
    "synced", "pushed", "pulled", "pruned", "dry_run", "cancelled", "cancelling",
    "installed", "removed", "detached",
}
_RUNTIME_FAIL_STATUSES = {
    "failed", "timed_out", "interrupted", "busy", "unconfirmed", "degraded", "unreachable",
}


class _CliUsageError(ValueError):
    """CLI usage error converted cleanly to exit code 2."""


class _JsonAwareParser(argparse.ArgumentParser):
    def __init__(self, *args, **kwargs) -> None:
        kwargs.setdefault("allow_abbrev", False)
        super().__init__(*args, **kwargs)

    def error(self, message: str) -> None:  # type: ignore[override]
        raise _CliUsageError(message)


def _split_double_dash(argv: list[str]) -> tuple[list[str], list[str], bool]:
    for idx, tok in enumerate(argv):
        if tok == "--":
            return argv[:idx], argv[idx + 1:], True
    return list(argv), [], False


def _envelope(
    *,
    ok: bool,
    status: str,
    data: dict | None = None,
    next_hint: str = "",
    error: str = "",
) -> dict:
    return {
        "ok": ok,
        "status": status,
        "data": data if data is not None else {},
        "next": next_hint,
        "error": error,
    }


def _compute_next_hint(subcmd: str, data: dict) -> str:
    st = str(data.get("status", ""))
    rid = data.get("run_id", "")
    if st == "busy":
        if data.get("reason") == "workspace_active":
            if subcmd == "sync":
                return "Wait for active runs to finish, or pass `--workspace <name>`."
            if subcmd == "push":
                return "Wait for active runs to finish before modifying active workspace/shared files."
            return "Pass `--no-sync` to reuse frozen code, wait for active runs, or use `--workspace <name>`."
        if data.get("free_gpus"):
            gstr = ",".join(str(x) for x in data["free_gpus"])
            return f"Use free GPU(s) `{gstr}`, pass `--gpu auto`, or add `--queue` to wait."
        return "Add `--queue` to wait for a GPU lock, or pass `--gpu none` for CPU execution."
    if st == "unconfirmed" and rid:
        host = data.get("ephemeral_ssh") or data.get("host", "")
        hflag = f" --host {host}" if host else ""
        return f"Run `remote-run logs{hflag} {rid}` to verify launch state."
    if subcmd == "run" and st in ("queued", "running", "detached") and rid:
        if not data.get("project_id"):
            return f"remote-run logs -a -f {rid}"
        return f"remote-run logs -f {rid}"
    if subcmd == "status" and data.get("config_error"):
        if not data.get("hosts"):
            return "Fix the project .remote-run*.toml config_error and run `remote-run init` to register an SSH host."
        if any(h.get("status") != "ready" for h in (data.get("hosts") or ())):
            return "Fix the project .remote-run*.toml config_error and check missing tools or unreachable hosts above."
        return "Fix the project .remote-run*.toml error shown in config_error."
    if subcmd == "status" and not data.get("hosts"):
        return "Run `remote-run init` to register an SSH host, or pass `--host user@host`."
    if subcmd == "status" and st == "degraded":
        return "Check missing tools or unreachable host details above."
    if subcmd == "ssh" and st == "timed_out":
        return "Pass `--timeout 0` for unlimited wait, or use `remote-run run` for long jobs."
    if subcmd == "clean" and st == "dry_run" and (data.get("runs_count") or 0) > 0:
        return "Re-run with `--apply` to delete pruned runs."
    return ""


def _build_parser() -> _JsonAwareParser:
    common = _JsonAwareParser(add_help=False)
    common.add_argument("--json", action="store_true", default=argparse.SUPPRESS, help="Force JSON output")
    common.add_argument("--config", default=argparse.SUPPRESS, help="Override global config path (~/.config/remote-run.toml)")
    common.add_argument("-C", "--repo", default=argparse.SUPPRESS, help="Target local repository directory (default: cwd)")

    root = _JsonAwareParser(
        prog="remote-run",
        parents=[common],
        description="Zero-remote-install SSH GPU/CPU compute runner, manifest sync, interactive ssh, and loopback tunnels.",
    )
    root.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    sub = root.add_subparsers(dest="command")

    p_init = sub.add_parser("init", parents=[common], help="Configure SSH host catalog and optional project .remote-run.local.toml")
    p_init.add_argument("--host", default="", help="Host alias to register/select")
    p_init.add_argument("--ssh", default="", help="SSH target (user@host or ~/.ssh/config alias; defaults to --host)")
    p_init.add_argument("--port", type=int, default=None, help="Optional SSH port")
    p_init.add_argument("--gpus", default=None, help="Host GPU allowlist: '0,1', 'auto', or 'none'")
    p_init.add_argument("--root", default="", help="Remote state root (default: ~/.local/share/remote-run-v3)")
    p_init.add_argument("--venv", default="", help="Default project remote virtualenv path")
    p_init.add_argument("--workspace", default="", help="Default project workspace slug")
    p_init.add_argument("--default", dest="set_default", action="store_true", help="Make this the default global host")
    p_init.add_argument("--no-probe", action="store_true", help="Save configuration without SSH probing")
    p_init.add_argument("-y", "--yes", action="store_true", help="Non-interactive mode")

    p_status = sub.add_parser("status", parents=[common], help="Show host, GPU, lock, workspace, and active run status")
    p_status.add_argument("target_host", nargs="?", default=None, help="Optional host alias or user@host")
    p_status.add_argument("--host", dest="host_flag", default=None, help="Target host alias or user@host")
    p_status.add_argument("-a", "--all", action="store_true", help="Probe all registered hosts")
    p_status.add_argument("-w", "--watch", action="store_true", help="Refresh status periodically on TTY (Ctrl-C to exit)")

    p_run = sub.add_parser("run", parents=[common], help="Sync workspace and execute a remote command")
    p_run.add_argument("--host", default=None, help="Host alias or user@host")
    p_run.add_argument("--workspace", default="", help="Override workspace slug")
    p_run.add_argument("-g", "--gpu", default=None, help="GPU selection: 'auto', 'auto:N', '0,1', or 'none'")
    p_run.add_argument("--queue", action="store_true", help="Queue for GPU lock instead of failing immediately when busy")
    p_run.add_argument("--priority", default=None, help="Queue priority with --queue: low, normal, high, or -100..100 (default: 0)")
    p_run.add_argument("-d", "--detach", action="store_true", help="Submit and return immediately without waiting for completion")
    p_run.add_argument("-f", "--follow", action="store_true", help="Stream live logs until completion")
    p_run.add_argument("--no-sync", action="store_true", help="Skip pre-run workspace sync")
    p_run.add_argument("--no-project", action="store_true", help="Run ad-hoc without syncing a local project workspace")
    p_run.add_argument("--remote-dir", default="", help="Explicit remote directory (with --no-project)")
    p_run.add_argument("--venv", default="", help="Override remote virtualenv path")
    p_run.add_argument("--path", action="append", default=[], help="Extra remote PATH entry (repeatable)")
    p_run.add_argument("-e", "--env", action="append", default=[], help="Env var KEY=VAL or KEY from local env (repeatable)")
    p_run.add_argument("--timeout", type=float, default=None, help="Hard job timeout in seconds")
    p_run.add_argument("--label", default="", help="Short run label for logs/cancel lookup")
    p_run.add_argument("--run-id", default="", help="Explicit run ID")
    p_run.add_argument("--max-untracked-mib", type=int, default=None, help="Untracked upload cap in MiB")
    p_run.add_argument("--shell", default="", help="Explicit bash command string (alternative to `-- cmd...`)")
    p_run.add_argument("cmd_args", nargs="*", help="Command when `--` is omitted")

    p_ps = sub.add_parser("ps", parents=[common], help="List recent runs on host")
    p_ps.add_argument("--host", default=None, help="Host alias or user@host")
    p_ps.add_argument("-a", "--all", action="store_true", help="Show runs from all projects")
    p_ps.add_argument("--limit", type=int, default=20, help="Max runs to return (1..200)")

    p_logs = sub.add_parser("logs", parents=[common], help="Inspect, wait for, or stream run logs")
    p_logs.add_argument("target", nargs="?", default="last", help="Run ID, prefix, label, or 'last'")
    p_logs.add_argument("--host", default=None, help="Host alias or user@host")
    p_logs.add_argument("-a", "--all", action="store_true", help="Search all projects when resolving target")
    p_logs.add_argument("-f", "--follow", action="store_true", help="Stream log chunks live until run finishes")
    p_logs.add_argument("--wait", action="store_true", help="Wait until run reaches a terminal state")
    p_logs.add_argument("--wait-sec", type=float, default=0.0, help="Wait up to N seconds for completion")
    p_logs.add_argument("--offset", type=int, default=None, help="Start reading at byte offset")
    p_logs.add_argument("--tail", type=int, default=8192, help="Tail bytes when offset omitted (default: 8192)")

    p_cancel = sub.add_parser("cancel", parents=[common], help="Cancel a queued or running job")
    p_cancel.add_argument("target", nargs="?", default="last", help="Run ID, prefix, label, or 'last'")
    p_cancel.add_argument("--host", default=None, help="Host alias or user@host")
    p_cancel.add_argument("-a", "--all", action="store_true", help="Search all projects when resolving target")
    p_cancel.add_argument("--grace", type=float, default=1.5, help="SIGTERM->SIGKILL grace seconds (default: 1.5)")

    p_sync = sub.add_parser("sync", parents=[common], help="Sync local repo to remote workspace")
    p_sync.add_argument("--host", default=None, help="Host alias or user@host")
    p_sync.add_argument("--workspace", default="", help="Override workspace slug")
    p_sync.add_argument("--max-untracked-mib", type=int, default=None, help="Untracked upload cap in MiB")
    p_sync.add_argument("-n", "--dry-run", action="store_true", help="Preview files without modifying remote")

    p_push = sub.add_parser("push", parents=[common], help="Push data file/dir into shared/ or workspace")
    p_push.add_argument("source", help="Local source file or directory")
    p_push.add_argument("dest_pos", nargs="?", default="", help="Optional destination relative path")
    p_push.add_argument("--dest", default="", help="Destination relative path")
    p_push.add_argument("--host", default=None, help="Host alias or user@host")
    p_push.add_argument("--to-workspace", action="store_true", help="Push into workspace instead of shared/")
    p_push.add_argument("--workspace", default="", help="Workspace slug (with --to-workspace)")
    p_push.add_argument("--overwrite", "--force", dest="overwrite", action="store_true", help="Overwrite existing remote files")
    p_push.add_argument("-z", "--compress", action="store_true", help="Enable rsync compression")
    p_push.add_argument("-n", "--dry-run", action="store_true", help="Preview push without transferring")

    p_pull = sub.add_parser("pull", parents=[common], help="Pull workspace files, shared:<path>, or --run bundle")
    p_pull.add_argument("paths", nargs="*", help="Relative workspace path(s) or `shared:<rel>`")
    p_pull.add_argument("--run", nargs="?", const="last", default=None, help="Pull run logs/artifacts instead of workspace paths")
    p_pull.add_argument("--dest", default="", help="Override local destination directory")
    p_pull.add_argument("--host", default=None, help="Host alias or user@host")
    p_pull.add_argument("--workspace", default="", help="Workspace slug")
    p_pull.add_argument("-a", "--all", action="store_true", help="Search all projects when resolving `--run`")
    p_pull.add_argument("--max-file-mib", type=int, default=0, help="Per-file MiB limit (0 = unlimited)")
    p_pull.add_argument("--exclude", action="append", default=[], help="Glob exclude pattern (repeatable; skips matching files)")
    p_pull.add_argument("--force", action="store_true", help="Allow overwriting existing local files")

    p_ssh = sub.add_parser("ssh", parents=[common], help="Open workspace SSH shell or run direct passthrough command")
    p_ssh.add_argument("target_host", nargs="?", default=None, help="Host alias or user@host")
    p_ssh.add_argument("--host", dest="host_flag", default=None, help="Host alias or user@host")
    p_ssh.add_argument("--workspace", default="", help="Workspace slug")
    p_ssh.add_argument("--remote-dir", default="", help="Override remote starting directory")
    p_ssh.add_argument("--venv", default="", help="Virtualenv path to activate")
    p_ssh.add_argument("--path", action="append", default=[], help="Extra remote PATH entry (repeatable)")
    p_ssh.add_argument("-e", "--env", action="append", default=[], help="Env var KEY=VAL or KEY from local env")
    p_ssh.add_argument("--no-cd", action="store_true", help="Stay in remote home instead of cd to workdir")
    p_ssh.add_argument("--timeout", type=float, default=60.0, help="Command timeout seconds (`-- cmd` mode; 0 = unlimited)")

    p_tunnel = sub.add_parser("tunnel", parents=[common], help="Open loopback (127.0.0.1) SSH port forwards")
    p_tunnel.add_argument("args", nargs="+", help="[host] PORT|LOCAL:REMOTE ...")
    p_tunnel.add_argument("--host", dest="host_flag", default=None, help="Host alias or user@host")

    p_cfg = sub.add_parser("config", parents=[common], help="Show merged redacted config (`CLI > Project > Host`)")
    p_cfg.add_argument("--host", default=None, help="Host alias or user@host")
    p_cfg.add_argument("--workspace", default="", help="Override workspace slug")
    p_cfg.add_argument("-g", "--gpu", default=None, help="Preview GPU spec")
    p_cfg.add_argument("--venv", default="", help="Preview venv")
    p_cfg.add_argument("--path", action="append", default=[], help="Preview PATH entry")
    p_cfg.add_argument("-e", "--env", action="append", default=[], help="Preview env key")

    p_clean = sub.add_parser("clean", parents=[common], help="Dry-run or delete old terminal runs under remote root")
    p_clean.add_argument("--host", default=None, help="Host alias or user@host")
    p_clean.add_argument("--days", type=float, default=30.0, help="Prune terminal runs older than N days")
    p_clean.add_argument("--apply", action="store_true", help="Actually delete eligible runs (default: dry-run)")
    p_clean.add_argument("--verbose", action="store_true", help="List all skipped entries")

    p_host = sub.add_parser("host", parents=[common], help="Manage registered global SSH hosts")
    host_sub = p_host.add_subparsers(dest="host_cmd")
    host_sub.add_parser("ls", parents=[common], help="List registered hosts")
    p_hrm = host_sub.add_parser("rm", parents=[common], help="Remove host from global config")
    p_hrm.add_argument("name", help="Registered host alias")

    p_skill = sub.add_parser("skill", parents=[common], help="Locate or install bundled SKILL.md")
    skill_sub = p_skill.add_subparsers(dest="skill_cmd")
    skill_sub.add_parser("path", parents=[common], help="Print bundled SKILL.md location")
    p_sinst = skill_sub.add_parser("install", parents=[common], help="Install SKILL.md into agent skill directory")
    p_sinst.add_argument("--target", default="all", help="Install target: all, agents, or claude")
    p_sinst.add_argument("--dir", dest="dest_dir", default=None, help="Explicit install directory")
    p_sinst.add_argument("--copy", action="store_true", help="Copy files instead of symlinking checkout")
    p_sinst.add_argument("-n", "--dry-run", action="store_true", help="Preview installation without modifying files")
    p_sinst.add_argument("--force", action="store_true", help="Replace non-empty directory")

    return root


def _is_raw_stream_invocation(ns: argparse.Namespace, has_cmd: bool) -> bool:
    cmd = getattr(ns, "command", None)
    if cmd == "logs" and getattr(ns, "follow", False):
        return True
    if cmd == "run" and getattr(ns, "follow", False) and not getattr(ns, "detach", False):
        return True
    if cmd == "ssh" and has_cmd:
        return True
    return False


def _exit_code_for_status(status: str) -> int:
    if status in _OK_STATUSES:
        return 0
    if status in _RUNTIME_FAIL_STATUSES:
        return 1
    return 1


def _dispatch(ns: argparse.Namespace, cmd_rest: list[str], *, json_mode: bool, raw_stream: bool) -> tuple[str, dict]:
    cfg_path = resolve_config_path(getattr(ns, "config", None))
    repo_arg = getattr(ns, "repo", None)
    explicit_repo = bool(repo_arg)
    if explicit_repo:
        repo_dir = Path(repo_arg).expanduser()
        if not repo_dir.is_dir():
            raise FileNotFoundError(f"-C/--repo directory does not exist: {repo_dir}")
    else:
        repo_dir = Path.cwd()
    cmd = getattr(ns, "command", None)

    if cmd == "init":
        return "init", init_ops.op_init(
            config_path=cfg_path,
            repo_dir=repo_dir,
            host_name=ns.host,
            ssh_target_str=ns.ssh,
            port=ns.port,
            gpus_raw=ns.gpus,
            root=ns.root,
            venv=ns.venv,
            workspace=ns.workspace,
            probe=not ns.no_probe,
            set_default=ns.set_default,
            yes=ns.yes,
            json_mode=json_mode,
        )

    if cmd == "status":
        if ns.host_flag and ns.target_host:
            raise _CliUsageError("Pass host either positionally or via --host, not both")
        h = ns.host_flag or ns.target_host
        if ns.watch:
            if json_mode:
                raise _CliUsageError("--watch cannot be combined with JSON output mode")
            try:
                while True:
                    res = status_ops.op_status(config_path=cfg_path, repo_dir=repo_dir, cli_host=h, all_hosts=ns.all)
                    if sys.stdout.isatty():
                        sys.stdout.write("\033[H\033[2J")
                    sys.stdout.write(render_human("status", res, next_hint=_compute_next_hint("status", res)) + "\n")
                    sys.stdout.write(f"[watch] {time.strftime('%H:%M:%S')} (Ctrl-C to exit)\n")
                    sys.stdout.flush()
                    time.sleep(2.0)
            except KeyboardInterrupt:
                return "status", {"status": "ok", "hosts": res.get("hosts", []) if "res" in locals() else []}
        return "status", status_ops.op_status(config_path=cfg_path, repo_dir=repo_dir, cli_host=h, all_hosts=ns.all)

    if cmd == "run":
        if ns.detach and ns.follow:
            raise _CliUsageError("Cannot combine --detach (-d) and --follow (-f)")
        if cmd_rest and ns.cmd_args:
            raise _CliUsageError("Pass the entire remote command after `--` (do not place positional args before `--`)")
        argv_cmd = list(cmd_rest) if cmd_rest else list(ns.cmd_args or ())
        if ns.shell and argv_cmd:
            raise _CliUsageError("Pass either `--shell ...` or command arguments, not both")
        gpu_spec = parse_gpu_spec(ns.gpu, "--gpu") if ns.gpu is not None else None
        prio = parse_priority(ns.priority, "--priority") if ns.priority is not None else None
        env_map = exec_ops.parse_env_items(ns.env) if ns.env else None
        return "run", exec_ops.op_run(
            config_path=cfg_path,
            repo_dir=repo_dir,
            cli_host=ns.host,
            workspace=ns.workspace,
            gpu_spec=gpu_spec,
            queue=ns.queue,
            priority=prio,
            detach=ns.detach,
            follow=ns.follow,
            no_sync=ns.no_sync,
            no_project=ns.no_project,
            remote_dir=ns.remote_dir,
            venv=ns.venv,
            paths=tuple(ns.path or ()),
            env=env_map,
            timeout_sec=ns.timeout,
            label=ns.label,
            run_id=ns.run_id,
            max_untracked_mib=ns.max_untracked_mib,
            argv=argv_cmd,
            shell_cmd=ns.shell,
            stream_raw=raw_stream,
            explicit_repo=explicit_repo,
        )

    if cmd == "ps":
        return "ps", run_ops.op_ps(
            config_path=cfg_path, repo_dir=repo_dir, cli_host=ns.host, all_projects=ns.all, limit=ns.limit,
        )

    if cmd == "logs":
        return "logs", run_ops.op_logs(
            ns.target,
            config_path=cfg_path,
            repo_dir=repo_dir,
            cli_host=ns.host,
            all_projects=ns.all,
            follow=ns.follow,
            wait=ns.wait,
            wait_sec=ns.wait_sec,
            offset=ns.offset,
            tail_bytes=ns.tail,
            stream_raw=raw_stream or (not json_mode and ns.follow),
        )

    if cmd == "cancel":
        return "cancel", run_ops.op_cancel(
            ns.target, config_path=cfg_path, repo_dir=repo_dir, cli_host=ns.host, all_projects=ns.all, grace_sec=ns.grace,
        )

    if cmd == "sync":
        return "sync", exec_ops.op_sync(
            config_path=cfg_path,
            repo_dir=repo_dir,
            cli_host=ns.host,
            workspace=ns.workspace,
            max_untracked_mib=ns.max_untracked_mib,
            dry_run=ns.dry_run,
        )

    if cmd == "push":
        if ns.dest and ns.dest_pos:
            raise _CliUsageError("Pass destination either positionally or via --dest, not both")
        dest = ns.dest or ns.dest_pos
        return "push", exec_ops.op_push(
            ns.source,
            config_path=cfg_path,
            repo_dir=repo_dir,
            dest=dest,
            cli_host=ns.host,
            target="workspace" if ns.to_workspace else "shared",
            workspace=ns.workspace,
            overwrite=ns.overwrite,
            compress=ns.compress,
            dry_run=ns.dry_run,
            emit_progress=not json_mode,
        )

    if cmd == "pull":
        return "pull", run_ops.op_pull(
            ns.paths,
            config_path=cfg_path,
            repo_dir=repo_dir,
            cli_host=ns.host,
            workspace=ns.workspace,
            run_target=ns.run,
            dest=ns.dest,
            max_file_mib=ns.max_file_mib,
            exclude=ns.exclude,
            force=ns.force,
            all_projects=ns.all,
        )

    if cmd == "ssh":
        if ns.host_flag and ns.target_host:
            raise _CliUsageError("Pass host either positionally or via --host, not both")
        h = ns.host_flag or ns.target_host
        env_map = exec_ops.parse_env_items(ns.env) if ns.env else None
        return "ssh", run_ops.op_ssh(
            h,
            cmd_rest,
            config_path=cfg_path,
            repo_dir=repo_dir,
            workspace=ns.workspace,
            remote_dir=ns.remote_dir,
            venv=ns.venv,
            paths=tuple(ns.path or ()),
            env=env_map,
            no_cd=ns.no_cd,
            timeout_sec=ns.timeout,
            capture_bounded=json_mode,
            json_mode=json_mode,
        )

    if cmd == "tunnel":
        args = list(ns.args)
        h = ns.host_flag
        if h is None and args:
            first = args[0]
            is_spec = first.isdigit() or (":" in first and all(p.isdigit() for p in first.split(":", 1)))
            if not is_spec:
                h = args.pop(0)
        return "tunnel", run_ops.op_tunnel(h, args, config_path=cfg_path, repo_dir=repo_dir)

    if cmd == "config":
        gpu_spec = parse_gpu_spec(ns.gpu, "--gpu") if ns.gpu is not None else None
        env_map = exec_ops.parse_env_items(ns.env) if ns.env else None
        return "config", init_ops.op_config(
            config_path=cfg_path,
            repo_dir=repo_dir,
            cli_host=ns.host,
            workspace=ns.workspace,
            gpu_spec=gpu_spec,
            venv=ns.venv,
            paths=tuple(ns.path or ()),
            env=env_map,
        )

    if cmd == "clean":
        return "clean", run_ops.op_clean(
            config_path=cfg_path, repo_dir=repo_dir, cli_host=ns.host, days=ns.days, apply_del=ns.apply, verbose=ns.verbose,
        )

    if cmd == "host":
        if ns.host_cmd == "ls":
            return "host_ls", init_ops.op_host_ls(config_path=cfg_path)
        if ns.host_cmd == "rm":
            return "host_rm", init_ops.op_host_rm(ns.name, config_path=cfg_path)
        raise _CliUsageError("Specify `remote-run host ls` or `remote-run host rm <name>`")

    if cmd == "skill":
        if ns.skill_cmd == "path":
            return "skill", skill_ops.op_skill_path()
        if ns.skill_cmd == "install":
            return "skill", skill_ops.op_skill_install(
                target=ns.target, dest_dir=ns.dest_dir, copy=ns.copy, dry_run=ns.dry_run, force=ns.force,
            )
        raise _CliUsageError("Specify `remote-run skill path` or `remote-run skill install`")

    raise _CliUsageError("Specify a subcommand (run `remote-run --help` for usage)")


def main(argv: list[str] | None = None) -> int:
    for sig_name in ("SIGTERM", "SIGHUP"):
        sig = getattr(signal, sig_name, None)
        if sig is not None:
            with suppress(ValueError, OSError):
                signal.signal(sig, signal.default_int_handler)

    raw_argv = list(sys.argv[1:] if argv is None else argv)
    cli_args, cmd_rest, has_dd = _split_double_dash(raw_argv)
    parser = _build_parser()
    fmt_env = os.environ.get("REMOTE_RUN_FORMAT", "").strip().lower()
    pre_json = ("--json" in cli_args) or (fmt_env == "json")

    def _emit_json(payload: dict) -> None:
        try:
            sys.stdout.write(json.dumps(payload, allow_nan=False, ensure_ascii=False) + "\n")
            sys.stdout.flush()
        except BrokenPipeError:
            pass

    def _emit_human(text: str) -> None:
        if not text:
            return
        try:
            sys.stdout.write(text + "\n")
            sys.stdout.flush()
        except BrokenPipeError:
            pass

    raw_stream = False
    try:
        if not raw_argv:
            if pre_json or (fmt_env != "human" and not sys.stdout.isatty()):
                _emit_json(_envelope(
                    ok=False, status="error",
                    next_hint="Run `remote-run --help` or `remote-run init`.",
                    error="No subcommand provided.",
                ))
                return 2
            parser.print_help()
            return 0

        ns = parser.parse_args(cli_args)
        if has_dd and getattr(ns, "command", None) not in ("run", "ssh"):
            cmd_name = getattr(ns, "command", None) or "(none)"
            raise _CliUsageError(f"Subcommand `{cmd_name}` does not accept `-- <command>`")
        if getattr(ns, "command", None) == "ssh" and has_dd and not cmd_rest:
            raise _CliUsageError("Pass a command after `--` for `remote-run ssh`")

        explicit_json = bool(getattr(ns, "json", False))
        raw_stream = _is_raw_stream_invocation(ns, bool(cmd_rest))
        if explicit_json or fmt_env == "json":
            raw_stream = False
            json_mode = True
        elif fmt_env == "human" or raw_stream:
            json_mode = False
        else:
            json_mode = not sys.stdout.isatty()

        label, data = _dispatch(ns, cmd_rest, json_mode=json_mode, raw_stream=raw_stream)
        status = str(data.get("status", "ok"))
        ok = status in _OK_STATUSES
        hint = _compute_next_hint(label, data)

        if ns.command == "status" and ns.watch:
            return 0

        if json_mode:
            err_msg = ""
            if not ok:
                err_msg = str(
                    data.get("error")
                    or data.get("config_error")
                    or data.get("reason")
                    or ("Command timed out" if status == "timed_out" else "")
                )
            _emit_json(_envelope(ok=ok, status=status, data=data, next_hint=hint, error=err_msg))
        elif raw_stream:
            if label == "ssh" and data.get("timed_out"):
                t_val = float(getattr(ns, "timeout", 60.0))
                print(
                    f"[remote-run] ssh command timed out after {t_val:g}s "
                    "(pass --timeout 0 for unlimited, or use `remote-run run` for long jobs)",
                    file=sys.stderr,
                )
            elif label in ("run", "logs") and (not data.get("streamed") or sys.stdout.isatty()):
                print(render_human(label, data, next_hint=hint, stream=sys.stderr).lstrip("\n"), file=sys.stderr)
        else:
            _emit_human(render_human(label, data, next_hint=hint))
        return _exit_code_for_status(status)

    except (_CliUsageError, ValueError, FileNotFoundError) as exc:
        if not raw_stream and (pre_json or (fmt_env != "human" and not sys.stdout.isatty())):
            _emit_json(_envelope(ok=False, status="error", error=str(exc)))
        else:
            print(render_human("error", {}, error=str(exc), stream=sys.stderr), file=sys.stderr)
        return 2
    except (_LocalOutputError, BrokenPipeError):
        return 0
    except KeyboardInterrupt:
        if not raw_stream and (pre_json or (fmt_env != "human" and not sys.stdout.isatty())):
            _emit_json(_envelope(ok=False, status="error", error="Interrupted"))
        else:
            print("Interrupted.", file=sys.stderr)
        return 2
    except (RuntimeError, TimeoutError, subprocess.SubprocessError, OSError) as exc:
        if not raw_stream and (pre_json or (fmt_env != "human" and not sys.stdout.isatty())):
            _emit_json(_envelope(ok=False, status="error", error=str(exc)))
        else:
            print(render_human("error", {}, error=str(exc), stream=sys.stderr), file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
