#!/usr/bin/env python3
"""Universal cross-project remote Linux execution, safe manifest sync, and persistent sessions (v2)."""
from __future__ import annotations

import argparse
import base64
import codecs
import json
from pathlib import Path
import subprocess
import sys
import tomllib

from remote_worker import DEFAULT_REMOTE_ROOT, identifier
from remote_run_local import __version__
from remote_run_local.config import default_hosts_config_path
from remote_run_local import service as svc


def parse_gpu_csv(raw: str) -> list[int]:
    if not raw or not raw.strip():
        raise ValueError("--gpus requires a comma-separated list of non-negative GPU indices (e.g. '0' or '0,1')")
    out: list[int] = []
    for part in raw.split(","):
        p = part.strip()
        if not p.isdigit():
            raise ValueError(f"Invalid GPU index {p!r} in --gpus {raw!r}; expected non-negative integers")
        out.append(int(p))
    return out


def parse_env_items(items: list[str]) -> dict[str, str]:
    out: dict[str, str] = {}
    for item in items:
        if "=" not in item:
            raise ValueError(f"--env must be KEY=VALUE, got {item!r}")
        k, v = item.split("=", 1)
        out[k] = v
    return out


def _run_service_rpc() -> int:
    """Internal typed-JSON entrypoint invoked by remote_run_mcp.py as a cancellable subprocess."""
    try:
        req = json.loads(sys.stdin.read())
    except json.JSONDecodeError as exc:
        raise ValueError(f"Invalid service RPC JSON: {exc}") from exc
    if not isinstance(req, dict):
        raise ValueError("Service RPC payload must be a JSON object")
    op = req.get("op")
    if not isinstance(op, str) or not op:
        raise ValueError("Service RPC payload requires string 'op'")
    params = req.get("params")
    if params is None:
        params = {}
    elif not isinstance(params, dict):
        raise ValueError("Service RPC 'params' must be a JSON object")
    out = svc.dispatch_operation(op, params)
    exec_failed = isinstance(out, dict) and bool(out.pop("_exec_failed", False))
    print(json.dumps(out, ensure_ascii=False))
    return 2 if exec_failed else 0


def build_parser() -> argparse.ArgumentParser:
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument(
        "--config", type=Path, default=argparse.SUPPRESS,
        help=f"Host config path (default: $REMOTE_RUN_CONFIG or {default_hosts_config_path()})",
    )
    common.add_argument(
        "--host", default=argparse.SUPPRESS,
        help="Host alias from hosts.toml (default: binding or default_host)",
    )
    common.add_argument(
        "--pretty", action="store_true", default=argparse.SUPPRESS,
        help="Pretty-print JSON output",
    )

    parser = argparse.ArgumentParser(prog="remote-run", description=__doc__, parents=[common])
    parser.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    sub = parser.add_subparsers(dest="action", required=True)

    sub.add_parser("hosts", parents=[common], help="List configured remote hosts")

    host_p = sub.add_parser("host", parents=[common], help="Probe an SSH target or incrementally upsert a host in hosts.toml")
    host_sub = host_p.add_subparsers(dest="host_action", required=True)
    hp_p = host_sub.add_parser("probe", parents=[common], help="Read-only machine probe (OS/WSL2, CPU/RAM, disks, GPUs, tools)")
    hp_p.add_argument("target", help="SSH alias from ~/.ssh/config or user@host")
    hp_p.add_argument("--port", type=int, default=None, help="Optional SSH port (1-65535)")
    hp_p.add_argument("--root", default="", help=f"Candidate remote state root to inspect (default: {DEFAULT_REMOTE_ROOT})")
    hp_p.add_argument("--path", action="append", default=[], help="Extra remote PATH entries for probing (repeatable)")

    hu_p = host_sub.add_parser("upsert", parents=[common], help="Create or merge-update a host entry in hosts.toml")
    hu_p.add_argument("name", help="Host alias in hosts.toml")
    hu_p.add_argument("--ssh", default="", help="SSH alias from ~/.ssh/config or user@host (required when creating)")
    hu_p.add_argument("--port", type=int, default=None, help="Optional SSH port (1-65535)")
    hu_p.add_argument("--clear-port", action="store_true", help="Remove explicit port override")
    hu_p.add_argument("--root", default="", help=f"Remote state root (default on create: {DEFAULT_REMOTE_ROOT})")
    hu_p.add_argument("--gpus", default="", help="Declared NVIDIA GPU indices, e.g. '0' or '0,1'")
    hu_p.add_argument("--clear-gpus", action="store_true", help="Clear [gpu] section (CPU-only host)")
    hu_p.add_argument("--locks-dir", default="", help="Custom GPU locks directory")
    hu_p.add_argument("--clear-locks-dir", action="store_true", help="Reset GPU locks directory to <root>/locks")
    hu_p.add_argument("--note", default=None, help="Short machine profile note (e.g. GPU VRAM, OS/WSL2, disk)")
    hu_p.add_argument("--path", action="append", default=None, help="Replace host-wide PATH entries (repeatable)")
    hu_p.add_argument("--add-path", action="append", default=[], help="Append a host-wide PATH entry (repeatable)")
    hu_p.add_argument("--remove-path", action="append", default=[], help="Remove a host-wide PATH entry (repeatable)")
    hu_p.add_argument("--env", action="append", default=[], help="KEY=VALUE host-wide env var (repeatable)")
    hu_p.add_argument("--unset-env", action="append", default=[], help="Remove a host-wide env key (repeatable)")
    hu_p.add_argument("--default", action="store_true", help="Set as default_host in hosts.toml")
    hu_p.add_argument("--replace", action="store_true", help="Replace existing host entry instead of merging")

    init_p = sub.add_parser("init", parents=[common], help="Probe an SSH target and add it to hosts.toml")
    init_p.add_argument("target", help="SSH alias from ~/.ssh/config or user@host")
    init_p.add_argument("--name", default="", help="Host alias in hosts.toml (default: derived from target)")
    init_p.add_argument("--port", type=int, default=None, help="Optional SSH port (1-65535)")
    init_p.add_argument("--root", default="", help=f"Remote state root (default: {DEFAULT_REMOTE_ROOT})")
    init_p.add_argument("--note", default="", help="Short machine profile note")
    init_p.add_argument("--default", action="store_true", help="Set as default_host in hosts.toml")
    init_p.add_argument("--force", action="store_true", help="Overwrite an existing host entry")

    bind_p = sub.add_parser("bind", parents=[common], help="Bind a local repo or checkout to one or more remote hosts")
    bind_p.add_argument("--repo", type=Path, default=Path.cwd(), help="Local project directory (default: cwd)")
    bind_p.add_argument("--scope", choices=("checkout", "repo"), default="checkout",
                        help="Binding scope: 'repo' (shared by all worktrees) or 'checkout' (this worktree only)")
    bind_p.add_argument("--workspace", default="", help="Pin workspace ID (checkout scope only)")
    bind_p.add_argument("--gpus", default="", help="Default GPU indices for this host slot, e.g. '0' or '0,1'")
    bind_p.add_argument("--clear-gpus", action="store_true", help="Clear bound default GPUs (back to CPU default)")
    bind_p.add_argument("--note", default=None, help="Short human/AI note about preinstalled remote tools on this host")
    bind_p.add_argument("--path", action="append", default=None, help="Replace PATH entries for this host slot (repeatable)")
    bind_p.add_argument("--add-path", action="append", default=[], help="Append PATH entry to this host slot (repeatable)")
    bind_p.add_argument("--remove-path", action="append", default=[], help="Remove PATH entry from this host slot (repeatable)")
    bind_p.add_argument("--env", action="append", default=[], help="KEY=VALUE env var for this host slot (repeatable)")
    bind_p.add_argument("--unset-env", action="append", default=[], help="Remove an env key from this host slot (repeatable)")
    bind_p.add_argument("--default", action="store_true", help="Set --host as default_host for this binding scope")
    bind_p.add_argument("--replace", action="store_true", help="Replace existing target host slot instead of merging")

    unbind_p = sub.add_parser("unbind", parents=[common], help="Remove a private repo/checkout binding (or a single --host slot)")
    unbind_p.add_argument("--repo", type=Path, default=Path.cwd(), help="Local project directory (default: cwd)")
    unbind_p.add_argument("--scope", choices=("checkout", "repo"), default="checkout")

    cfg_p = sub.add_parser("config", parents=[common], help="Validate configs and inspect effective merged settings")
    cfg_p.add_argument("--repo", type=Path, default=None, help="Local project path (default: cwd unless --no-project)")
    cfg_p.add_argument("--no-project", action="store_true", help="Inspect host-only configuration without project context")
    cfg_p.add_argument("--workspace", default="", help="Workspace ID override")
    cfg_p.add_argument("--gpus", default="", help="GPU indices override (e.g. '0,1')")
    cfg_p.add_argument("--no-gpu", action="store_true", help="Force CPU execution without GPU allocation")
    cfg_p.add_argument("--path", action="append", default=[], help="Extra PATH entry preview (repeatable)")
    cfg_p.add_argument("--env", action="append", default=[], help="Extra KEY=VALUE preview (repeatable)")
    cfg_p.add_argument("--max-untracked-mib", type=int, default=None, help="Override untracked upload budget (MiB)")

    doc_p = sub.add_parser("doctor", parents=[common], help="Read-only check of SSH, tools, PATH layers, commands and GPUs")
    doc_p.add_argument("--repo", type=Path, default=None, help="Local project path (default: cwd unless --no-project)")
    doc_p.add_argument("--no-project", action="store_true", help="Check host-only readiness without project context")
    doc_p.add_argument("--workspace", default="", help="Workspace ID override")
    doc_p.add_argument("--path", action="append", default=[], help="Extra PATH entry to include in probe (repeatable)")
    doc_p.add_argument("--check-cmd", action="append", default=[], help="Bare executable or literal path to verify (repeatable)")
    doc_p.add_argument("--check-path", action="append", default=[], help="Read-only remote path check (shared:<rel>, workspace:<rel>, env:<VAR>[/<rel>], /..., ~/...)")
    doc_p.add_argument("--min-vram-gib", type=float, default=None, help="Placement filter on --all: minimum per-GPU VRAM (GiB)")
    doc_p.add_argument("--min-ram-gib", type=float, default=None, help="Placement filter on --all: minimum available host RAM (GiB)")
    doc_p.add_argument("--min-cpus", type=int, default=None, help="Placement filter on --all: minimum CPU count")
    doc_p.add_argument("--min-disk-gib", type=float, default=None, help="Placement filter on --all: minimum root disk free space (GiB)")
    doc_p.add_argument("--exclude-wsl2", action="store_true", help="Placement filter on --all: exclude WSL2 hosts")
    doc_p.add_argument("--allow-unbound", action="store_true", help="Placement option on --all: allow unbound hosts even if repo has bindings")
    doc_p.add_argument("--no-gpu", action="store_true", help="Placement option on --all: rank for CPU-only execution")
    doc_p.add_argument("--gpus", default="", help="Placement option on --all: GPU indices to evaluate")
    doc_p.add_argument("--policy", choices=("fit", "fast"), default="fit", help="Placement ranking policy on --all: 'fit' (pack small) or 'fast' (fastest)")
    doc_p.add_argument("--prefer-host", action="append", default=[], help="Soft host preference for --all placement (repeatable)")
    doc_p.add_argument("--candidate-host", action="append", default=[], help="Restrict --all placement evaluation to listed host aliases (repeatable)")
    doc_p.add_argument("--exclude-host", action="append", default=[], help="Exclude host alias from --all placement evaluation (repeatable)")
    doc_p.add_argument("--session", default="", help="Include saved session cwd when checking relative commands")
    doc_p.add_argument("--all", action="store_true", help="Concurrently inspect live CPU/RAM/disk/GPU availability across all configured hosts")

    sync_p = sub.add_parser("sync", parents=[common], help="One-way manifest-tracked sync to remote workspace")
    sync_p.add_argument("--repo", type=Path, default=Path.cwd(), help="Local project directory (default: cwd)")
    sync_p.add_argument("--workspace", default="", help="Workspace ID override")
    sync_p.add_argument("--dry-run", action="store_true", help="Preview manifest, budget, updates and ghost cleanup")
    sync_p.add_argument("--max-untracked-mib", type=int, default=None, help="Override untracked upload budget (MiB, 0=unlimited)")

    pu_p = sub.add_parser("push", parents=[common], help="Push gitignored or external data file/dir to managed project shared/ or workspace")
    pu_p.add_argument("source", type=Path, help="Local source regular file or directory")
    pu_p.add_argument("dest", nargs="?", default="", help="Remote relative path under target root (required when source is outside repo)")
    pu_p.add_argument("--repo", type=Path, default=Path.cwd(), help="Local project directory (default: cwd)")
    pu_p.add_argument("--target", choices=("shared", "workspace"), default="shared", help="Remote destination root (default: shared)")
    pu_p.add_argument("--workspace", default="", help="Workspace ID override (when --target workspace)")
    pu_p.add_argument("--overwrite", action="store_true", help="Overwrite existing remote files with different content")
    pu_p.add_argument("--compress", action="store_true", help="Enable rsync wire compression (off by default for binary payloads)")
    pu_p.add_argument("--dry-run", action="store_true", help="Preview uploads, skips, and conflicts without mutating")

    tr_p = sub.add_parser("transfer", help="Stream project files/dirs from one remote host to another via local relay")
    tr_p.add_argument("--config", type=Path, default=None, help="Path to hosts.toml (default: $XDG_CONFIG_HOME/remote-run/hosts.toml)")
    tr_p.add_argument("--pretty", action="store_true", help="Pretty-print JSON output")
    tr_p.add_argument("--repo", type=Path, default=Path.cwd(), help="Local project directory (default: cwd)")
    tr_p.add_argument("--from-host", required=True, type=identifier, help="Source host alias")
    tr_p.add_argument("--to-host", required=True, type=identifier, help="Destination host alias")
    tr_p.add_argument("--scope", choices=("workspace", "shared"), default="workspace", help="Project root scope on both hosts (default: workspace)")
    tr_p.add_argument("--from-workspace", default="", help="Source workspace ID override (when --scope workspace)")
    tr_p.add_argument("--to-workspace", default="", help="Destination workspace ID override (when --scope workspace)")
    tr_p.add_argument("--path", action="append", required=True, help="Relative path inside target root to transfer (repeatable)")
    tr_p.add_argument("--overwrite", action="store_true", help="Overwrite differing files at destination (refused if active runs exist)")
    tr_p.add_argument("--dry-run", action="store_true", help="Preview needed files, skips, conflicts, and blocks")

    ex_p = sub.add_parser("exec", parents=[common], help="Sync (optional) and run command or shell snippet remotely")
    ex_p.add_argument("--repo", type=Path, default=None, help="Local project directory (default: cwd unless --no-project)")
    ex_p.add_argument("--workspace", default="", help="Workspace ID override")
    ex_p.add_argument("--remote-dir", default="", help="Existing remote directory (only with --no-project --no-sync)")
    ex_p.add_argument("--no-sync", action="store_true", help="Skip upload before executing")
    ex_p.add_argument("--no-project", action="store_true", help="Run ad-hoc without project context (requires --no-sync)")
    ex_p.add_argument("--session", default="", help="Opt-in persistent shell session name")
    ex_p.add_argument("--shell", default="", help="Run an explicit bash string (mutually exclusive with '-- CMD')")
    ex_p.add_argument("--wait", type=float, default=15.0, help="Seconds to wait before detaching (0=async, default 15)")
    ex_p.add_argument("--follow", action="store_true", help="Stream remote output live until completion")
    ex_p.add_argument("--gpus", default="", help="Allocate NVIDIA GPU indices, e.g. '0' or '0,1' (default: binding or CPU)")
    ex_p.add_argument("--no-gpu", action="store_true", help="Force CPU execution with no GPU locks")
    ex_p.add_argument("--path", action="append", default=[], help="Prepend remote or workspace-relative PATH dir (repeatable)")
    ex_p.add_argument("--env", action="append", default=[], help="Extra literal KEY=VALUE env var (repeatable)")
    ex_p.add_argument("--run-id", type=identifier, default=None, help="Explicit run ID for idempotent retries")
    ex_p.add_argument("--tail-bytes", type=int, default=8192, help="Max trailing log bytes to return (default 8192)")
    ex_p.add_argument("--raw-log", action="store_true", help="Disable carriage-return folding and include base64 bytes")
    ex_p.add_argument("--print-log", action="store_true", help="Print log text to stdout and metadata JSON to stderr")
    ex_p.add_argument("--max-untracked-mib", type=int, default=None, help="Override untracked upload budget (MiB)")
    ex_p.add_argument("--if-busy", choices=("queue", "fail"), default=None, help="GPU lock contention policy: 'queue' (default for explicit --host) or 'fail' (default for --auto)")
    ex_p.add_argument("--timeout", type=float, default=None, help="Max remote child runtime in seconds after lock acquisition before SIGTERM->SIGKILL")
    ex_p.add_argument("--auto", action="store_true", help="Opt-in stateless pool placement across admissible idle hosts (never falls back after unconfirmed submit)")
    ex_p.add_argument("--policy", choices=("fit", "fast"), default="fit", help="Pool placement ranking with --auto: 'fit' (default) or 'fast'")
    ex_p.add_argument("--prefer-host", action="append", default=[], help="Soft host preference order with --auto (repeatable)")
    ex_p.add_argument("--min-vram-gib", type=float, default=None, help="With --auto: minimum per-GPU VRAM (GiB)")
    ex_p.add_argument("--min-ram-gib", type=float, default=None, help="With --auto: minimum available host RAM (GiB)")
    ex_p.add_argument("--min-cpus", type=int, default=None, help="With --auto: minimum CPU count")
    ex_p.add_argument("--min-disk-gib", type=float, default=None, help="With --auto: minimum root disk free space (GiB)")
    ex_p.add_argument("--require-path", action="append", default=[], help="With --auto: required remote path (shared:<rel>, workspace:<rel>, env:<VAR>[/<rel>], /..., ~/...)")
    ex_p.add_argument("--require-cmd", action="append", default=[], help="With --auto: required remote command on PATH (repeatable)")
    ex_p.add_argument("--exclude-wsl2", action="store_true", help="With --auto: exclude WSL2 hosts")
    ex_p.add_argument("--allow-unbound", action="store_true", help="With --auto: allow unbound hosts even if repo has bindings")
    ex_p.add_argument("--candidate-host", action="append", default=[], help="With --auto: restrict candidate hosts (repeatable)")
    ex_p.add_argument("--exclude-host", action="append", default=[], help="With --auto: exclude host alias (repeatable)")
    ex_p.add_argument("command", nargs=argparse.REMAINDER, help="Command argv after '--' (e.g. -- cargo test)")

    st_p = sub.add_parser("status", parents=[common], help="Inspect run status/log, or list recent runs")
    st_p.add_argument("run_id", nargs="?", type=identifier, help="Run ID to inspect (omit to list recent runs)")
    st_p.add_argument("--repo", type=Path, default=None, help="Resolve host / filter listed runs by this local repo")
    st_p.add_argument("--project", default="", help="Filter listed runs by project_id")
    st_p.add_argument("--wait", type=float, default=0.0, help="Seconds to wait for terminal status (default 0)")
    st_p.add_argument("--follow", action="store_true", help="Stream live output until completion")
    st_p.add_argument(
        "--until-done",
        action="store_true",
        help="Wait in 60s chunks with transient SSH retry/backoff until terminal status and print final JSON (omit --offset to return final tail; run only one watcher per run_id)",
    )
    st_p.add_argument(
        "--retry-window",
        type=float,
        default=None,
        help="Consecutive transient SSH error tolerance window in seconds for --until-done (default: 600, 0 disables retries)",
    )
    st_p.add_argument("--offset", type=int, default=None, help="Byte offset to read log from")
    st_p.add_argument("--tail-bytes", type=int, default=8192, help="Max log bytes to return (default 8192)")
    st_p.add_argument("--raw-log", action="store_true", help="Disable carriage-return folding")
    st_p.add_argument("--print-log", action="store_true", help="Print decoded log text to stdout and metadata to stderr")
    st_p.add_argument("--limit", type=int, default=20, help="Max recent runs to list (default 20)")

    ca_p = sub.add_parser("cancel", parents=[common], help="Cancel a running or queued job")
    ca_p.add_argument("run_id", type=identifier, help="Run ID to cancel")
    ca_p.add_argument("--repo", type=Path, default=None, help="Optional repo to infer bound host")
    ca_p.add_argument(
        "--grace-sec",
        type=float,
        default=1.5,
        help="Seconds between SIGTERM and SIGKILL for graceful remote cleanup (default: 1.5, max: 60)",
    )

    pl_p = sub.add_parser("pull", parents=[common], help="Pull logs, metadata, eligible artifacts, workspace paths, or shared/ paths")
    pl_p.add_argument("target", help="Terminal RUN_ID to pull from (or local DEST when using --shared-path without RUN_ID)")
    pl_p.add_argument("destination", nargs="?", type=Path, default=None, help="Local destination directory (must not exist unless --force)")
    pl_p.add_argument("--repo", type=Path, default=None, help="Optional repo to infer bound host")
    pl_p.add_argument("--max-file-mib", type=int, default=None, help="Override recorded artifact max size (MiB, 0=unlimited)")
    pl_p.add_argument("--artifact", action="append", default=[], help="Exact artifact relative path to pull (bypasses filters)")
    pl_p.add_argument("--path", action="append", default=[], help="Relative workspace path to pull into DEST/workspace/")
    pl_p.add_argument("--shared-path", action="append", default=[], help="Relative path inside project $REMOTE_RUN_SHARED to pull into DEST/shared/ (works with or without RUN_ID)")
    pl_p.add_argument("--paths-only", action="store_true", help="Pull only --path and/or --shared-path files")
    pl_p.add_argument("--force", action="store_true", help="Atomically merge into existing destination directory")

    se_p = sub.add_parser("session", parents=[common], help="List or reset opt-in persistent shell sessions")
    se_sub = se_p.add_subparsers(dest="session_action", required=True)
    sl_p = se_sub.add_parser("list", parents=[common], help="List persistent sessions on the host")
    sl_p.add_argument("--repo", type=Path, default=None, help="Filter sessions to this project workspace")
    sl_p.add_argument("--remote-dir", default="", help="Filter sessions to explicit remote directory")
    sl_p.add_argument("--workspace", default="", help="Workspace ID override")
    sr_p = se_sub.add_parser("reset", parents=[common], help="Reset a named persistent session")
    sr_p.add_argument("name", type=identifier, help="Session name to reset")
    sr_p.add_argument("--repo", type=Path, default=None, help="Local project path (default: cwd unless --remote-dir)")
    sr_p.add_argument("--remote-dir", default="", help="Explicit remote directory override")
    sr_p.add_argument("--workspace", default="", help="Workspace ID override")

    pr_p = sub.add_parser("prune", parents=[common], help="Inspect or remove old terminal run directories")
    pr_p.add_argument("--repo", type=Path, default=None, help="Optional repo to infer bound host")
    pr_p.add_argument("--days", type=float, default=14.0, help="Remove terminal runs older than this many days")
    pr_p.add_argument("--apply", action="store_true", help="Actually delete old terminal runs (default dry-run)")
    pr_p.add_argument("--verbose", action="store_true", help="Show all skipped_unmanaged entries instead of capping at 20")
    return parser


def _build_require_dict(args, *, paths_attr: str = "", cmds_attr: str = "") -> dict | None:
    req: dict = {}
    if getattr(args, "min_vram_gib", None) is not None:
        req["min_vram_gib"] = args.min_vram_gib
    if getattr(args, "min_ram_gib", None) is not None:
        req["min_ram_gib"] = args.min_ram_gib
    if getattr(args, "min_cpus", None) is not None:
        req["min_cpus"] = args.min_cpus
    if getattr(args, "min_disk_gib", None) is not None:
        req["min_disk_gib"] = args.min_disk_gib
    if paths_attr:
        pvals = getattr(args, paths_attr, None) or []
        if pvals:
            req["paths"] = list(pvals)
    if cmds_attr:
        cvals = getattr(args, cmds_attr, None) or []
        if cvals:
            req["cmds"] = list(cvals)
    cand_hosts = getattr(args, "candidate_host", None) or []
    if cand_hosts:
        req["hosts"] = list(cand_hosts)
    excl_hosts = getattr(args, "exclude_host", None) or []
    if excl_hosts:
        req["exclude_hosts"] = list(excl_hosts)
    if getattr(args, "exclude_wsl2", False):
        req["exclude_wsl2"] = True
    if getattr(args, "allow_unbound", False):
        req["allow_unbound"] = True
    return req or None


def _default_repo(explicit: Path | None, no_project: bool) -> Path | None:
    if no_project:
        return None
    if explicit is not None:
        return explicit
    return Path.cwd()


def cli(argv: list[str] | None = None) -> tuple[dict, bool, bool]:
    parser = build_parser()
    args = parser.parse_args(argv)
    config_path = getattr(args, "config", None)
    cli_host = getattr(args, "host", None)
    pretty = bool(getattr(args, "pretty", False))
    act = args.action

    if act == "hosts":
        return svc.op_hosts(config=config_path), pretty, False
    if act == "host":
        if args.host_action == "probe":
            return svc.op_host_probe(
                args.target, port=args.port, root=args.root, paths=args.path, config=config_path,
            ), pretty, False
        if args.host_action == "upsert":
            return svc.op_host_upsert(
                args.name, ssh=args.ssh, port=args.port, clear_port=args.clear_port,
                root=args.root,
                gpus=parse_gpu_csv(args.gpus) if args.gpus else None,
                clear_gpus=args.clear_gpus,
                locks_dir=args.locks_dir, clear_locks_dir=args.clear_locks_dir,
                paths=args.path, add_paths=args.add_path, remove_paths=args.remove_path,
                env_vars=parse_env_items(args.env) if args.env else None,
                unset_env=args.unset_env, note=args.note,
                default=args.default, replace=args.replace, config=config_path,
            ), pretty, False
    if act == "init":
        return svc.op_init(
            args.target, name=args.name, port=args.port, root=args.root,
            note=args.note, default=args.default, force=args.force, config=config_path,
        ), pretty, False
    if act == "bind":
        return svc.op_bind(
            args.repo, scope=args.scope, host=cli_host or "", workspace=args.workspace,
            gpus=parse_gpu_csv(args.gpus) if args.gpus else None,
            clear_gpus=args.clear_gpus, note=args.note,
            paths=args.path, add_paths=args.add_path, remove_paths=args.remove_path,
            env_vars=parse_env_items(args.env) if args.env else None,
            unset_env=args.unset_env, default=args.default, replace=args.replace, config=config_path,
        ), pretty, False
    if act == "unbind":
        return svc.op_unbind(args.repo, scope=args.scope, host=cli_host or ""), pretty, False
    if act == "config":
        return svc.op_config(
            repo=_default_repo(args.repo, args.no_project), host=cli_host, workspace=args.workspace,
            gpus=parse_gpu_csv(args.gpus) if args.gpus else None, no_gpu=args.no_gpu,
            paths=args.path, env_vars=parse_env_items(args.env),
            max_untracked_mib=args.max_untracked_mib, config=config_path,
        ), pretty, False
    if act == "doctor":
        return svc.op_doctor(
            repo=_default_repo(args.repo, args.no_project), host=cli_host, workspace=args.workspace,
            paths=args.path, check_cmds=args.check_cmd, check_paths=args.check_path,
            require=_build_require_dict(args),
            policy=args.policy,
            prefer_hosts=args.prefer_host,
            no_gpu=args.no_gpu,
            gpus=parse_gpu_csv(args.gpus) if args.gpus else None,
            session=args.session, all_hosts=args.all,
            config=config_path,
        ), pretty, False
    if act == "sync":
        return svc.op_sync(
            args.repo, host=cli_host, workspace=args.workspace,
            dry_run=args.dry_run, max_untracked_mib=args.max_untracked_mib, config=config_path,
        ), pretty, False
    if act == "push":
        return svc.op_push(
            args.source, dest=args.dest, repo=args.repo, host=cli_host,
            target=args.target, workspace=args.workspace, overwrite=args.overwrite,
            compress=args.compress, dry_run=args.dry_run, config=config_path, emit_progress=True,
        ), pretty, False
    if act == "transfer":
        return svc.op_transfer(
            args.from_host, args.to_host, args.path, repo=args.repo, scope=args.scope,
            from_workspace=args.from_workspace, to_workspace=args.to_workspace,
            overwrite=args.overwrite, dry_run=args.dry_run, config=config_path, emit_progress=True,
        ), pretty, False
    if act == "exec":
        cmd = list(args.command)
        if cmd and cmd[0] == "--":
            cmd = cmd[1:]
        out = svc.op_exec(
            repo=_default_repo(args.repo, args.no_project),
            host=cli_host, workspace=args.workspace, remote_dir=args.remote_dir,
            argv=cmd if cmd else None, shell=args.shell,
            no_sync=args.no_sync, no_project=args.no_project,
            session=args.session, wait=args.wait, follow=args.follow,
            gpus=parse_gpu_csv(args.gpus) if args.gpus else None, no_gpu=args.no_gpu,
            paths=args.path, env_vars=parse_env_items(args.env),
            run_id=args.run_id or "", tail_bytes=args.tail_bytes, raw_log=args.raw_log,
            max_untracked_mib=args.max_untracked_mib,
            if_busy=args.if_busy,
            timeout_sec=args.timeout,
            auto_host=args.auto,
            require=_build_require_dict(args, paths_attr="require_path", cmds_attr="require_cmd"),
            policy=args.policy,
            prefer_hosts=args.prefer_host,
            config=config_path, emit_banner=True,
        )
        return out, pretty, bool(args.print_log or args.follow)
    if act == "status":
        if not args.run_id and args.print_log:
            raise ValueError("--print-log requires a RUN_ID")
        try:
            out = svc.op_status(
                run_id=args.run_id, host=cli_host, repo=args.repo, project=args.project,
                wait=args.wait, follow=args.follow, until_done=args.until_done,
                retry_window=args.retry_window, offset=args.offset,
                tail_bytes=args.tail_bytes, raw_log=args.raw_log, limit=args.limit,
                config=config_path,
            )
        except KeyboardInterrupt:
            print("\nremote-run: stopped local wait.", file=sys.stderr)
            raise SystemExit(130)
        return out, pretty, bool(args.print_log or args.follow)
    if act == "cancel":
        return svc.op_cancel(
            args.run_id, host=cli_host, repo=args.repo, grace_sec=args.grace_sec, config=config_path,
        ), pretty, False
    if act == "pull":
        if args.destination is not None:
            rid = identifier(args.target, "run_id")
            dest = args.destination
            repo_arg = args.repo
        else:
            if not args.shared_path:
                raise ValueError("pull requires RUN_ID and DESTINATION (or DESTINATION with --shared-path)")
            rid = None
            dest = Path(args.target)
            repo_arg = args.repo if args.repo is not None else Path.cwd()
        return svc.op_pull(
            rid, dest, host=cli_host, repo=repo_arg,
            max_file_mib=args.max_file_mib, artifacts=args.artifact,
            paths=args.path, shared_paths=args.shared_path,
            paths_only=args.paths_only, force=args.force, config=config_path,
        ), pretty, False
    if act == "session":
        repo_arg = args.repo if args.repo is not None else (
            None if (args.remote_dir or args.session_action == "list") else Path.cwd()
        )
        return svc.op_session(
            args.session_action, name=getattr(args, "name", ""),
            host=cli_host, repo=repo_arg, workspace=args.workspace,
            remote_dir=args.remote_dir, config=config_path,
        ), pretty, False
    if act == "prune":
        return svc.op_prune(
            host=cli_host, repo=args.repo, days=args.days, apply=args.apply,
            verbose=args.verbose, config=config_path,
        ), pretty, False
    raise ValueError(f"Unsupported action: {act}")


def main() -> None:
    if sys.argv[1:2] == ["_service_rpc"]:
        try:
            raise SystemExit(_run_service_rpc())
        except (ValueError, TypeError, KeyError, OSError, RuntimeError, OverflowError, subprocess.TimeoutExpired, tomllib.TOMLDecodeError) as error:
            print(f"remote-run: {error}", file=sys.stderr)
            raise SystemExit(1)

    try:
        out, pretty, print_log = cli()
        exec_failed = isinstance(out, dict) and bool(out.pop("_exec_failed", False))
        if print_log and isinstance(out, dict) and "log" in out:
            log_obj = out.pop("log")
            if "data" in log_obj:
                svc.output_log_bytes(
                    base64.b64decode(log_obj["data"]),
                    codecs.getincrementaldecoder("utf-8")(errors="replace"),
                    raw_log=True, final=True,
                )
            elif log_obj.get("text"):
                print(log_obj["text"])
            meta = {**out, "log_bytes": log_obj.get("total_bytes"), "truncated": log_obj.get("truncated")}
            print(json.dumps(meta, ensure_ascii=False, indent=2 if pretty else None), file=sys.stderr)
        elif print_log and isinstance(out, dict):
            print(json.dumps(out, ensure_ascii=False, indent=2 if pretty else None), file=sys.stderr)
        else:
            print(json.dumps(out, ensure_ascii=False, indent=2 if pretty else None))
        if exec_failed:
            raise SystemExit(2)
    except (ValueError, KeyError, OSError, RuntimeError, OverflowError, subprocess.TimeoutExpired, tomllib.TOMLDecodeError) as error:
        print(f"remote-run: {error}", file=sys.stderr)
        raise SystemExit(1)


if __name__ == "__main__":
    main()
