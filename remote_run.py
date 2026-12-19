#!/usr/bin/env python3
"""Universal cross-project remote Linux execution, safe manifest sync, and persistent sessions (v2)."""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import signal
import subprocess
import sys

from remote_run_local.core import (
    DEFAULT_MAX_OUTPUT_BYTES,
    DEFAULT_REMOTE_ROOT,
    DEFAULT_SHELL_TIMEOUT_SEC,
    HOST_SHELL_VALUES,
    HOST_SSH_MUX_VALUES,
    MAX_SHELL_COMMAND_BYTES,
    identifier,
)
from remote_run_local import __version__
from remote_run_local.config import default_hosts_config_path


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


def _decode_bounded_utf8(buf: bytes | bytearray) -> str:
    if len(buf) > MAX_SHELL_COMMAND_BYTES:
        raise ValueError(f"command exceeds maximum length of {MAX_SHELL_COMMAND_BYTES} bytes")
    try:
        return bytes(buf).decode("utf-8")
    except UnicodeDecodeError as exc:
        raise ValueError(f"stdin command must be valid UTF-8: {exc}") from exc


def _read_shell_command_stdin() -> str:
    """Read a shell command from stdin without unbounded buffering (max 64 KiB UTF-8)."""
    if sys.stdin is None:
        raise ValueError("--stdin requires readable stdin")
    limit = MAX_SHELL_COMMAND_BYTES + 1
    bin_stream = getattr(sys.stdin, "buffer", None)
    if bin_stream is not None:
        buf = bytearray()
        while len(buf) < limit:
            chunk = bin_stream.read(limit - len(buf))
            if not chunk:
                break
            if not isinstance(chunk, (bytes, bytearray)):
                raise ValueError("--stdin binary stream returned non-bytes")
            buf.extend(chunk)
        return _decode_bounded_utf8(buf)
    read_fn = getattr(sys.stdin, "read", None)
    if not callable(read_fn):
        raise ValueError("--stdin requires readable stdin")
    first = read_fn(limit)
    if not first:
        return ""
    if isinstance(first, (bytes, bytearray)):
        buf = bytearray(first)
        while len(buf) < limit:
            chunk = read_fn(limit - len(buf))
            if not chunk:
                break
            if not isinstance(chunk, (bytes, bytearray)):
                raise ValueError("--stdin stream returned mixed chunk types")
            buf.extend(chunk)
        return _decode_bounded_utf8(buf)
    if not isinstance(first, str):
        raise ValueError("--stdin requires a text or bytes stdin stream")
    chunks = [first]
    total_chars = len(first)
    while total_chars < limit:
        chunk = read_fn(limit - total_chars)
        if not chunk:
            break
        if not isinstance(chunk, str):
            raise ValueError("--stdin stream returned mixed chunk types")
        chunks.append(chunk)
        total_chars += len(chunk)
    cmd = "".join(chunks)
    try:
        encoded = cmd.encode("utf-8", "strict")
    except UnicodeEncodeError as exc:
        raise ValueError(f"stdin command must be valid UTF-8: {exc}") from exc
    if len(encoded) > MAX_SHELL_COMMAND_BYTES:
        raise ValueError(f"command exceeds maximum length of {MAX_SHELL_COMMAND_BYTES} bytes")
    return cmd


def _add_host_policy_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--ssh-mux", choices=HOST_SSH_MUX_VALUES, default=None,
        help="SSH ControlMaster policy: managed (default), config (honor ~/.ssh/config), off",
    )
    parser.add_argument(
        "--shell", choices=HOST_SHELL_VALUES, default=None,
        help="Direct shell interpreter policy: auto (default), bash, sh",
    )


def _build_host_parsers(sub, common_no_host: argparse.ArgumentParser) -> None:
    host_p = sub.add_parser("host", parents=[common_no_host], help="Probe an SSH target or incrementally upsert a host in hosts.toml")
    host_sub = host_p.add_subparsers(dest="host_action", required=True)
    hp_p = host_sub.add_parser("probe", parents=[common_no_host], help="Read-only machine probe (OS/WSL2, CPU/RAM, disks, GPUs, tools)")
    hp_p.add_argument("target", help="SSH alias from ~/.ssh/config or user@host")
    hp_p.add_argument("--port", type=int, default=None, help="Optional SSH port (1-65535)")
    hp_p.add_argument("--root", default="", help=f"Candidate remote state root to inspect (default: {DEFAULT_REMOTE_ROOT})")
    hp_p.add_argument("--path", action="append", default=[], help="Extra remote PATH entries for probing (repeatable)")
    hp_p.add_argument("--ssh-mux", choices=HOST_SSH_MUX_VALUES, default=None, help="SSH ControlMaster policy for this probe (default: matching configured host or managed)")

    hu_p = host_sub.add_parser("upsert", parents=[common_no_host], help="Create or merge-update a host entry in hosts.toml")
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
    _add_host_policy_args(hu_p)


def _build_init_parser(sub, common_no_host: argparse.ArgumentParser) -> None:
    init_p = sub.add_parser("init", parents=[common_no_host], help="Probe an SSH target and add it to hosts.toml")
    init_p.add_argument("target", help="SSH alias from ~/.ssh/config or user@host")
    init_p.add_argument("--name", default="", help="Host alias in hosts.toml (default: derived from target)")
    init_p.add_argument("--port", type=int, default=None, help="Optional SSH port (1-65535)")
    init_p.add_argument("--root", default="", help=f"Remote state root (default: {DEFAULT_REMOTE_ROOT})")
    init_p.add_argument("--note", default="", help="Short machine profile note")
    init_p.add_argument("--default", action="store_true", help="Set as default_host in hosts.toml")
    init_p.add_argument("--force", action="store_true", help="Overwrite an existing host entry")
    _add_host_policy_args(init_p)


def _add_bind_mutation_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--gpus", default="", help="Default GPU indices for this host slot, e.g. '0' or '0,1'")
    parser.add_argument("--clear-gpus", action="store_true", help="Clear bound default GPUs (back to CPU default)")
    parser.add_argument("--note", default=None, help="Short human/AI note about preinstalled remote tools on this host")
    parser.add_argument("--path", action="append", default=None, help="Replace PATH entries for this host slot (repeatable)")
    parser.add_argument("--add-path", action="append", default=[], help="Append PATH entry to this host slot (repeatable)")
    parser.add_argument("--remove-path", action="append", default=[], help="Remove PATH entry from this host slot (repeatable)")
    parser.add_argument("--env", action="append", default=[], help="KEY=VALUE env var for this host slot (repeatable)")
    parser.add_argument("--unset-env", action="append", default=[], help="Remove an env key from this host slot (repeatable)")
    parser.add_argument("--default", action="store_true", help="Set --host as default_host for this binding scope")
    parser.add_argument("--replace", action="store_true", help="Replace existing target host slot instead of merging")


def _build_bind_parsers(sub, common: argparse.ArgumentParser) -> None:
    bind_p = sub.add_parser("bind", parents=[common], help="Bind a local repo or checkout to one or more remote hosts")
    bind_p.add_argument("--scope", choices=("checkout", "repo"), default="checkout",
                        help="Binding scope: 'repo' (shared by all worktrees) or 'checkout' (this worktree only)")
    bind_p.add_argument("--workspace", default="", help="Pin workspace ID (checkout scope only)")
    _add_bind_mutation_args(bind_p)

    unbind_p = sub.add_parser("unbind", parents=[common], help="Remove a private repo/checkout binding (or a single --host slot)")
    unbind_p.add_argument("--scope", choices=("checkout", "repo"), default="checkout")

    cfg_p = sub.add_parser("config", parents=[common], help="Validate configs and inspect effective merged settings")
    cfg_p.add_argument("--no-project", action="store_true", help="Inspect host-only configuration without project context")
    cfg_p.add_argument("--workspace", default="", help="Workspace ID override")
    cfg_p.add_argument("--gpus", default="", help="GPU indices override (e.g. '0,1')")
    cfg_p.add_argument("--no-gpu", action="store_true", help="Force CPU execution without GPU allocation")
    cfg_p.add_argument("--path", action="append", default=[], help="Extra PATH entry preview (repeatable)")
    cfg_p.add_argument("--env", action="append", default=[], help="Extra KEY=VALUE preview (repeatable)")
    cfg_p.add_argument("--max-untracked-mib", type=int, default=None, help="Override untracked upload budget (MiB)")


def _build_doctor_sync_push_parsers(sub, common: argparse.ArgumentParser) -> None:
    doc_p = sub.add_parser("doctor", parents=[common], help="Read-only check of SSH, tools, PATH layers, commands and GPUs")
    doc_p.add_argument("--no-project", action="store_true", help="Check host-only readiness without project context")
    doc_p.add_argument("--workspace", default="", help="Workspace ID override")
    doc_p.add_argument("--path", action="append", default=[], help="Extra PATH entry to include in probe (repeatable)")
    doc_p.add_argument("--check-cmd", action="append", default=[], help="Bare executable or literal path to verify (repeatable)")
    doc_p.add_argument("--check-path", action="append", default=[], help="Read-only remote path check (shared:<rel>, workspace:<rel>, env:<VAR>[/<rel>], /..., ~/...)")
    doc_p.add_argument("--session", default="", help="Include saved session cwd when checking relative commands")
    doc_p.add_argument("--all", action="store_true", help="Concurrently inspect live CPU/RAM/disk/GPU availability across all configured hosts")

    sync_p = sub.add_parser("sync", parents=[common], help="One-way manifest-tracked sync to remote workspace")
    sync_p.add_argument("--workspace", default="", help="Workspace ID override")
    sync_p.add_argument("--dry-run", action="store_true", help="Preview manifest, budget, updates and ghost cleanup")
    sync_p.add_argument("--max-untracked-mib", type=int, default=None, help="Override untracked upload budget (MiB, 0=unlimited)")

    pu_p = sub.add_parser("push", parents=[common], help="Push gitignored or external data file/dir to managed project shared/ or workspace")
    pu_p.add_argument("source", type=Path, help="Local source regular file or directory")
    pu_p.add_argument("dest", nargs="?", default="", help="Remote relative path under target root (required when source is outside repo)")
    pu_p.add_argument("--target", choices=("shared", "workspace"), default="shared", help="Remote destination root (default: shared)")
    pu_p.add_argument("--workspace", default="", help="Workspace ID override (when --target workspace)")
    pu_p.add_argument("--overwrite", action="store_true", help="Overwrite existing remote files with different content")
    pu_p.add_argument("--compress", action="store_true", help="Enable rsync wire compression (off by default for binary payloads)")
    pu_p.add_argument("--dry-run", action="store_true", help="Preview uploads, skips, and conflicts without mutating")


def _build_exec_parser(sub, common: argparse.ArgumentParser) -> None:
    ex_p = sub.add_parser("exec", parents=[common], help="Sync (optional) and run command or shell snippet remotely")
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
    ex_p.add_argument("--if-busy", choices=("queue", "fail"), default="queue", help="Contention policy: 'queue' (default) or 'fail' (return status=busy without queueing)")
    ex_p.add_argument("--timeout", type=float, default=None, help="Max remote child runtime in seconds after lock acquisition before SIGTERM->SIGKILL")
    ex_p.add_argument("command", nargs=argparse.REMAINDER, help="Command argv after '--' (e.g. -- cargo test)")


def _build_shell_parser(sub, common_no_host: argparse.ArgumentParser) -> None:
    sh_p = sub.add_parser("shell", parents=[common_no_host], help="Direct host-shell command (no sync, no managed root, no remote worker)")
    sh_p.add_argument("--host", default=argparse.SUPPRESS, help="Host alias from hosts.toml (default: default_host)")
    sh_p.add_argument("--session", default="", help="Opt-in persistent shell session name")
    sh_p.add_argument("--cwd", default=None, help="Explicit remote working directory (absolute or ~/...)")
    sh_p.add_argument("--timeout", type=float, default=DEFAULT_SHELL_TIMEOUT_SEC, help="Hard wall-clock timeout in seconds (default 60)")
    sh_p.add_argument("--max-output-bytes", type=int, default=DEFAULT_MAX_OUTPUT_BYTES, help="Bounded head+tail bytes per stream (256-262144, default 32768)")
    sh_p.add_argument("--env", action="append", default=[], help="Extra literal KEY=VALUE env var for this invocation (repeatable)")
    sh_p.add_argument("--json", action="store_true", help="Print JSON envelope instead of raw stdout/stderr")
    sh_p.add_argument(
        "--stdin",
        action="store_true",
        help="Read shell command string from stdin instead of positional COMMAND (avoids local shell quoting; capped at 64 KiB UTF-8)",
    )
    sh_p.add_argument(
        "command",
        nargs="?",
        default=None,
        help="Single shell command string to evaluate (quote locally; use '--' before commands starting with '-'; mutually exclusive with --stdin)",
    )


def _build_status_cancel_parsers(sub, common: argparse.ArgumentParser) -> None:
    st_p = sub.add_parser("status", parents=[common], help="Inspect run status/log, or list recent runs")
    st_p.add_argument("run_id", nargs="?", type=identifier, help="Run ID to inspect (omit to list recent runs)")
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
    st_p.add_argument("--grep", default="", help="Regex line include filter for tail log")
    st_p.add_argument("--exclude", default="", help="Regex line exclude filter for tail log")
    st_p.add_argument("--print-log", action="store_true", help="Print decoded log text to stdout and metadata to stderr")
    st_p.add_argument("--limit", type=int, default=20, help="Max recent runs to list (default 20)")

    ca_p = sub.add_parser("cancel", parents=[common], help="Cancel a running or queued job")
    ca_p.add_argument("run_id", type=identifier, help="Run ID to cancel")
    ca_p.add_argument(
        "--grace-sec",
        type=float,
        default=1.5,
        help="Seconds between SIGTERM and SIGKILL for graceful remote cleanup (default: 1.5, max: 60)",
    )


def _build_pull_parser(sub, common: argparse.ArgumentParser) -> None:
    pl_p = sub.add_parser("pull", parents=[common], help="Pull logs, metadata, eligible artifacts, workspace paths, or shared/ paths")
    pl_p.add_argument("target", help="Terminal RUN_ID to pull from (or local DEST when using --shared-path without RUN_ID)")
    pl_p.add_argument("destination", nargs="?", type=Path, default=None, help="Local destination directory (must not exist unless --force)")
    pl_p.add_argument("--max-file-mib", type=int, default=None, help="Override recorded artifact max size (MiB, 0=unlimited)")
    pl_p.add_argument("--artifact", action="append", default=[], help="Exact artifact relative path to pull (bypasses filters)")
    pl_p.add_argument("--path", action="append", default=[], help="Relative workspace path to pull into DEST/workspace/")
    pl_p.add_argument("--shared-path", action="append", default=[], help="Relative path inside project $REMOTE_RUN_SHARED to pull into DEST/shared/ (works with or without RUN_ID)")
    pl_p.add_argument("--paths-only", action="store_true", help="Pull only --path and/or --shared-path files")
    pl_p.add_argument("--force", action="store_true", help="Atomically merge into existing destination directory")


def _build_session_parser(sub, common: argparse.ArgumentParser) -> None:
    se_p = sub.add_parser("session", parents=[common], help="List or reset opt-in persistent shell sessions")
    se_sub = se_p.add_subparsers(dest="session_action", required=True)
    sl_p = se_sub.add_parser("list", parents=[common], help="List persistent sessions on the host")
    sl_p.add_argument("--remote-dir", default="", help="Filter sessions to explicit remote directory")
    sl_p.add_argument("--workspace", default="", help="Workspace ID override")
    sl_p.add_argument("--scope", choices=("worker", "shell"), default="worker", help="Session plane: 'worker' (managed tmux sessions) or 'shell' (local direct-shell continuity)")
    sr_p = se_sub.add_parser("reset", parents=[common], help="Reset a named persistent session")
    sr_p.add_argument("name", type=identifier, help="Session name to reset")
    sr_p.add_argument("--remote-dir", default="", help="Explicit remote directory override")
    sr_p.add_argument("--workspace", default="", help="Workspace ID override")
    sr_p.add_argument("--scope", choices=("worker", "shell"), default="worker", help="Session plane: 'worker' (managed tmux sessions) or 'shell' (local direct-shell continuity)")


def _build_prune_parser(sub, common: argparse.ArgumentParser) -> None:
    pr_p = sub.add_parser("prune", parents=[common], help="Inspect or remove old terminal run directories")
    pr_p.add_argument("--days", type=float, default=14.0, help="Remove terminal runs older than this many days")
    pr_p.add_argument("--apply", action="store_true", help="Actually delete old terminal runs (default dry-run)")
    pr_p.add_argument("--verbose", action="store_true", help="Show all skipped_unmanaged entries instead of capping at 20")


def build_parser() -> argparse.ArgumentParser:
    common_no_host = argparse.ArgumentParser(add_help=False)
    common_no_host.add_argument(
        "--config", type=Path, default=argparse.SUPPRESS,
        help=f"Host config path (default: $REMOTE_RUN_CONFIG or {default_hosts_config_path()})",
    )
    common_no_host.add_argument(
        "--pretty", action="store_true", default=argparse.SUPPRESS,
        help="Pretty-print JSON output",
    )

    common_repo = argparse.ArgumentParser(add_help=False, parents=[common_no_host])
    common_repo.add_argument(
        "--repo", type=Path, default=argparse.SUPPRESS,
        help="Local project directory (default: cwd for project commands)",
    )

    common = argparse.ArgumentParser(add_help=False, parents=[common_repo])
    common.add_argument(
        "--host", default=argparse.SUPPRESS,
        help="Host alias from hosts.toml (default: binding or default_host)",
    )

    parser = argparse.ArgumentParser(prog="remote-run", description=__doc__, parents=[common])
    parser.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    sub = parser.add_subparsers(dest="action", required=True)

    sub.add_parser("hosts", parents=[common_no_host], help="List configured remote hosts")
    _build_host_parsers(sub, common_no_host)
    _build_init_parser(sub, common_no_host)
    _build_bind_parsers(sub, common)
    _build_doctor_sync_push_parsers(sub, common)
    _build_exec_parser(sub, common)
    _build_shell_parser(sub, common_no_host)
    _build_status_cancel_parsers(sub, common)
    _build_pull_parser(sub, common)
    _build_session_parser(sub, common)
    _build_prune_parser(sub, common)
    return parser


def _default_repo(explicit: Path | None, no_project: bool) -> Path | None:
    if no_project:
        return None
    if explicit is not None:
        return explicit
    return Path.cwd()


def _shell_cli_exit(out: dict) -> int:
    status = out.get("status")
    if status == "completed":
        ec = out.get("exit_code")
        if isinstance(ec, int) and not isinstance(ec, bool) and 0 <= ec <= 255:
            return ec
        return 1
    if status == "timed_out":
        return 124
    return 1


def cli(argv: list[str] | None = None) -> tuple[dict, bool, bool]:
    parser = build_parser()
    args = parser.parse_args(argv)
    config_path = getattr(args, "config", None)
    cli_host = getattr(args, "host", None)
    cli_repo = getattr(args, "repo", None)
    pretty = bool(getattr(args, "pretty", False))
    act = args.action
    if cli_host is not None and act in ("hosts", "host", "init"):
        raise ValueError(f"--host is not supported with `{act}`")
    if cli_repo is not None and act in ("hosts", "host", "init", "shell"):
        raise ValueError(f"--repo is not supported with `{act}`")

    if act == "hosts":
        from remote_run_local.service import host_ops
        return host_ops.op_hosts(config=config_path), pretty, False
    if act == "host":
        from remote_run_local.service import host_ops
        if args.host_action == "probe":
            return host_ops.op_host_probe(
                args.target, port=args.port, root=args.root, paths=args.path,
                ssh_mux=args.ssh_mux, config=config_path,
            ), pretty, False
        if args.host_action == "upsert":
            return host_ops.op_host_upsert(
                args.name, ssh=args.ssh, port=args.port, clear_port=args.clear_port,
                root=args.root,
                gpus=parse_gpu_csv(args.gpus) if args.gpus else None,
                clear_gpus=args.clear_gpus,
                locks_dir=args.locks_dir, clear_locks_dir=args.clear_locks_dir,
                paths=args.path, add_paths=args.add_path, remove_paths=args.remove_path,
                env_vars=parse_env_items(args.env) if args.env else None,
                unset_env=args.unset_env, note=args.note,
                default=args.default, replace=args.replace,
                ssh_mux=args.ssh_mux, shell=args.shell, config=config_path,
            ), pretty, False
    if act == "init":
        from remote_run_local.service import host_ops
        return host_ops.op_init(
            args.target, name=args.name, port=args.port, root=args.root,
            note=args.note, default=args.default, force=args.force,
            ssh_mux=args.ssh_mux, shell=args.shell, config=config_path,
        ), pretty, False
    if act == "bind":
        from remote_run_local.service import host_ops
        return host_ops.op_bind(
            cli_repo if cli_repo is not None else Path.cwd(), scope=args.scope, host=cli_host or "", workspace=args.workspace,
            gpus=parse_gpu_csv(args.gpus) if args.gpus else None,
            clear_gpus=args.clear_gpus, note=args.note,
            paths=args.path, add_paths=args.add_path, remove_paths=args.remove_path,
            env_vars=parse_env_items(args.env) if args.env else None,
            unset_env=args.unset_env, default=args.default, replace=args.replace, config=config_path,
        ), pretty, False
    if act == "unbind":
        from remote_run_local.service import host_ops
        return host_ops.op_unbind(cli_repo if cli_repo is not None else Path.cwd(), scope=args.scope, host=cli_host or ""), pretty, False
    if act == "config":
        from remote_run_local.service import host_ops
        return host_ops.op_config(
            repo=_default_repo(cli_repo, args.no_project), host=cli_host, workspace=args.workspace,
            gpus=parse_gpu_csv(args.gpus) if args.gpus else None, no_gpu=args.no_gpu,
            paths=args.path, env_vars=parse_env_items(args.env),
            max_untracked_mib=args.max_untracked_mib, config=config_path,
        ), pretty, False
    if act == "doctor":
        from remote_run_local.service import doctor
        return doctor.op_doctor(
            repo=_default_repo(cli_repo, args.no_project), host=cli_host, workspace=args.workspace,
            paths=args.path, check_cmds=args.check_cmd, check_paths=args.check_path,
            session=args.session, all_hosts=args.all,
            config=config_path,
        ), pretty, False
    if act == "sync":
        from remote_run_local.service import exec_ops
        return exec_ops.op_sync(
            cli_repo if cli_repo is not None else Path.cwd(), host=cli_host, workspace=args.workspace,
            dry_run=args.dry_run, max_untracked_mib=args.max_untracked_mib, config=config_path,
        ), pretty, False
    if act == "push":
        from remote_run_local.service import exec_ops
        return exec_ops.op_push(
            args.source, dest=args.dest, repo=cli_repo if cli_repo is not None else Path.cwd(), host=cli_host,
            target=args.target, workspace=args.workspace, overwrite=args.overwrite,
            compress=args.compress, dry_run=args.dry_run, config=config_path, emit_progress=True,
        ), pretty, False
    if act == "exec":
        from remote_run_local.service import exec_ops
        cmd = list(args.command)
        if cmd and cmd[0] == "--":
            cmd = cmd[1:]
        out = exec_ops.op_exec(
            repo=_default_repo(cli_repo, args.no_project),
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
            config=config_path, emit_banner=True,
        )
        return out, pretty, bool(args.print_log or args.follow)
    if act == "shell":
        from remote_run_local.shell import executor as shell_exec
        try:
            if args.stdin and args.command is not None:
                raise ValueError("Provide either COMMAND or --stdin, never both")
            if not args.stdin and args.command is None:
                raise ValueError("Provide either COMMAND or --stdin")
            command = _read_shell_command_stdin() if args.stdin else args.command
            out = shell_exec.op_shell(
                command, host=cli_host, session=args.session,
                cwd=args.cwd, timeout_sec=args.timeout,
                max_output_bytes=args.max_output_bytes,
                env_vars=parse_env_items(args.env),
                config=config_path,
                include_raw=not args.json,
            )
        except (ValueError, KeyError, OSError, RuntimeError, OverflowError) as error:
            if not args.json:
                raise
            out = {"status": "invalid_request", "error": str(error)}
            out["_cli_exit_code"] = 1
            return out, pretty, False
        raw_stdout = out.pop("_stdout_raw_b64", None)
        raw_stderr = out.pop("_stderr_raw_b64", None)
        out["_cli_exit_code"] = _shell_cli_exit(out)
        if not args.json:
            out["_shell_raw"] = True
            if raw_stdout is not None:
                out["_shell_stdout_b64"] = raw_stdout
            if raw_stderr is not None:
                out["_shell_stderr_b64"] = raw_stderr
        return out, pretty, False
    if act == "status":
        from remote_run_local.service import run_ops
        if not args.run_id and args.print_log:
            raise ValueError("--print-log requires a RUN_ID")
        try:
            out = run_ops.op_status(
                run_id=args.run_id, host=cli_host, repo=cli_repo, project=args.project,
                wait=args.wait, follow=args.follow, until_done=args.until_done,
                retry_window=args.retry_window, offset=args.offset,
                tail_bytes=args.tail_bytes, raw_log=args.raw_log,
                log_grep=args.grep, log_exclude=args.exclude, limit=args.limit,
                config=config_path,
            )
        except KeyboardInterrupt:
            print("\nremote-run: stopped local wait.", file=sys.stderr)
            raise SystemExit(130)
        return out, pretty, bool(args.print_log or args.follow)
    if act == "cancel":
        from remote_run_local.service import run_ops
        return run_ops.op_cancel(
            args.run_id, host=cli_host, repo=cli_repo, grace_sec=args.grace_sec, config=config_path,
        ), pretty, False
    if act == "pull":
        from remote_run_local.service import run_ops
        if args.destination is not None:
            rid = identifier(args.target, "run_id")
            dest = args.destination
            repo_arg = cli_repo
        else:
            if not args.shared_path:
                raise ValueError("pull requires RUN_ID and DESTINATION (or DESTINATION with --shared-path)")
            rid = None
            dest = Path(args.target)
            repo_arg = cli_repo if cli_repo is not None else Path.cwd()
        return run_ops.op_pull(
            rid, dest, host=cli_host, repo=repo_arg,
            max_file_mib=args.max_file_mib, artifacts=args.artifact,
            paths=args.path, shared_paths=args.shared_path,
            paths_only=args.paths_only, force=args.force, config=config_path,
        ), pretty, False
    if act == "session":
        from remote_run_local.service import run_ops
        scope = getattr(args, "scope", "worker")
        if scope == "shell":
            repo_arg = None
        else:
            repo_arg = cli_repo if cli_repo is not None else (
                None if (args.remote_dir or args.session_action == "list") else Path.cwd()
            )
        return run_ops.op_session(
            args.session_action, name=getattr(args, "name", ""),
            host=cli_host, repo=repo_arg, workspace=args.workspace,
            remote_dir=args.remote_dir, scope=scope, config=config_path,
        ), pretty, False
    if act == "prune":
        from remote_run_local.service import run_ops
        return run_ops.op_prune(
            host=cli_host, repo=cli_repo, days=args.days, apply=args.apply,
            verbose=args.verbose, config=config_path,
        ), pretty, False
    raise ValueError(f"Unsupported action: {act}")


def _handle_sigterm(_signum: int, _frame) -> None:
    raise SystemExit(143)


def _write_stream_bytes(stream, data: bytes) -> None:
    if hasattr(stream, "buffer"):
        stream.buffer.write(data)
        stream.buffer.flush()
    else:
        stream.write(data.decode("utf-8", "replace"))
        stream.flush()


def _emit_shell_raw(out: dict) -> None:
    import base64

    stdout_b64 = out.pop("_shell_stdout_b64", None)
    stderr_b64 = out.pop("_shell_stderr_b64", None)
    out.pop("_exec_failed", None)
    if stdout_b64 is not None:
        stdout_bytes = base64.b64decode(stdout_b64)
    else:
        stdout_bytes = str(out.get("stdout", "")).encode("utf-8", "replace")
    if stderr_b64 is not None:
        stderr_bytes = base64.b64decode(stderr_b64)
    else:
        stderr_bytes = str(out.get("stderr", "")).encode("utf-8", "replace")
    notes: list[str] = []
    for warning in out.get("warnings") or []:
        notes.append(f"remote-run: warning: {warning}")
    out_om = out.get("stdout_omitted_bytes", 0) or 0
    err_om = out.get("stderr_omitted_bytes", 0) or 0
    if out_om or err_om:
        notes.append(
            f"remote-run: output truncated to {out.get('max_output_bytes', 32768)} bytes per stream "
            f"(stdout omitted {out_om} bytes, stderr omitted {err_om} bytes)"
        )
    status = out.get("status")
    error = out.get("error")
    if status != "completed" and isinstance(error, str) and error:
        if error not in str(out.get("stderr", "")):
            notes.append(f"remote-run: {error}")
    if notes:
        if stderr_bytes and not stderr_bytes.endswith(b"\n"):
            stderr_bytes += b"\n"
        stderr_bytes += ("\n".join(notes) + "\n").encode("utf-8", "replace")
    _write_stream_bytes(sys.stdout, stdout_bytes)
    if stderr_bytes:
        _write_stream_bytes(sys.stderr, stderr_bytes)


def main() -> None:
    signal.signal(signal.SIGTERM, _handle_sigterm)

    try:
        out, pretty, print_log = cli()
        cli_exit = out.pop("_cli_exit_code", None) if isinstance(out, dict) else None
        if isinstance(out, dict) and out.pop("_shell_raw", False):
            _emit_shell_raw(out)
            raise SystemExit(cli_exit if cli_exit is not None else 1)
        if isinstance(out, dict):
            out.pop("_stdout_raw_b64", None)
            out.pop("_stderr_raw_b64", None)
        exec_failed = isinstance(out, dict) and bool(out.pop("_exec_failed", False))
        if print_log and isinstance(out, dict) and "log" in out:
            log_obj = out.pop("log")
            if "data" in log_obj:
                import base64
                import codecs
                from remote_run_local.service import exec_ops

                exec_ops.output_log_bytes(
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
        if cli_exit is not None:
            raise SystemExit(cli_exit)
        if exec_failed:
            raise SystemExit(2)
    except (ValueError, KeyError, OSError, RuntimeError, OverflowError, subprocess.TimeoutExpired) as error:
        print(f"remote-run: {error}", file=sys.stderr)
        raise SystemExit(1)


if __name__ == "__main__":
    main()
