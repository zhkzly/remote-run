#!/usr/bin/env python3
"""Human + AI-agent SSH GPU compute offload, safe manifest sync, direct shell, and tunneling (v2)."""
from __future__ import annotations

import argparse
import json
import math
import os
from pathlib import Path
import shlex
import signal
import subprocess
import sys

from remote_run_local import __version__
from remote_run_local.config import default_hosts_config_path, is_safe_project_dir
from remote_run_local.core import (
    DEFAULT_MAX_OUTPUT_BYTES,
    DEFAULT_REMOTE_ROOT,
    DEFAULT_SHELL_TIMEOUT_SEC,
    HOST_SHELL_VALUES,
    HOST_SSH_MUX_VALUES,
    MAX_SHELL_COMMAND_BYTES,
    identifier,
)


class _CliUsageError(ValueError):
    """CLI argument/usage error converted to exit 1 (or JSON invalid_request under --json)."""


class _JsonAwareParser(argparse.ArgumentParser):
    def __init__(self, *args, **kwargs) -> None:
        kwargs.setdefault("allow_abbrev", False)
        super().__init__(*args, **kwargs)

    def error(self, message: str) -> None:  # type: ignore[override]
        raise _CliUsageError(message)


def _parse_logs_wait(raw: str) -> float | str:
    if raw == "done":
        return "done"
    try:
        val = float(raw)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(
            f"Invalid --wait value {raw!r}; expected finite non-negative seconds or 'done'"
        ) from exc
    if not math.isfinite(val) or val < 0:
        raise argparse.ArgumentTypeError("--wait must be a finite non-negative number of seconds")
    return val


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


def _read_command_stdin() -> str:
    """Read a command string from stdin without unbounded buffering (max 64 KiB UTF-8)."""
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


def _env_json_default() -> bool:
    return os.environ.get("REMOTE_RUN_FORMAT", "").strip().lower() == "json"


_VALUE_OPTS = frozenset({
    "--config", "--repo", "--host", "--remote-dir", "--workspace", "--label",
    "-c", "--cmd", "--gpus", "--path", "--add-path", "--remove-path", "--env",
    "--unset-env", "--run-id", "--tail-bytes", "--max-untracked-mib", "--if-busy",
    "--timeout", "--project", "--limit", "--retry-window", "--offset", "--grep",
    "--exclude", "--grace-sec", "--session", "--reset-session", "--cwd",
    "--max-output-bytes", "--target", "--max-file-mib", "--artifact", "--shared-path",
    "--port", "--root", "--ssh-mux", "--shell", "--name", "--ssh", "--locks-dir",
    "--note", "--check-cmd", "--check-path", "--days", "--scope", "--venv", "--dir",
})
_REMAINDER_VERBS = frozenset({"run", "ssh"})


def _argv_wants_json(argv: list[str] | None) -> bool:
    if _env_json_default():
        return True
    tokens = list(sys.argv[1:] if argv is None else argv)
    verb: str | None = None
    i = 0
    while i < len(tokens):
        tok = tokens[i]
        if tok == "--":
            break
        if tok == "--json":
            return True
        if tok in _VALUE_OPTS:
            i += 2
            continue
        if tok == "--wait":
            if i + 1 < len(tokens) and not tokens[i + 1].startswith("-"):
                try:
                    float(tokens[i + 1])
                    i += 2
                    continue
                except ValueError:
                    pass
            i += 1
            continue
        if tok.startswith("-"):
            i += 1
            continue
        if verb is None:
            verb = tok
            i += 1
            continue
        if verb in _REMAINDER_VERBS:
            break
        i += 1
    return False


def _add_host_policy_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--ssh-mux", choices=HOST_SSH_MUX_VALUES, default=None,
        help="SSH ControlMaster policy: managed (default), config (honor ~/.ssh/config), off",
    )
    parser.add_argument(
        "--shell", choices=HOST_SHELL_VALUES, default=None,
        help="Direct shell interpreter policy: auto (default), bash, sh",
    )


def _build_run_parser(sub, common: argparse.ArgumentParser) -> None:
    p = sub.add_parser("run", parents=[common], help="Sync workspace and run a command or script remotely")
    p.add_argument("--sync-only", action="store_true", help="Sync workspace only without launching a job")
    p.add_argument("--dry-run", action="store_true", help="Preview sync plan (requires --sync-only)")
    p.add_argument("--no-sync", action="store_true", help="Skip workspace upload before executing")
    p.add_argument("--no-project", action="store_true", help="Run ad-hoc without project context (requires --no-sync)")
    p.add_argument("--remote-dir", default="", help="Existing remote directory (only with --no-project --no-sync)")
    p.add_argument("--workspace", default="", help="Workspace ID override")
    p.add_argument("--label", default="", help="Short run label for ps/logs/cancel/pull shorthands")
    p.add_argument("-c", "--cmd", default="", help="Run an explicit bash string (mutually exclusive with '-- CMD' and --stdin)")
    p.add_argument("--stdin", action="store_true", help="Read bash script from stdin (capped at 64 KiB UTF-8)")
    p.add_argument("-d", "--detach", action="store_true", help="Submit and return immediately without waiting")
    p.add_argument("-f", "--follow", action="store_true", help="Stream live output until completion (default in human mode)")
    p.add_argument("--wait", type=float, default=None, help="Seconds to wait before detaching (0=async; default 15 under --json)")
    p.add_argument("--gpus", default="", help="Allocate NVIDIA GPU indices, e.g. '0' or '0,1'")
    p.add_argument("--no-gpu", action="store_true", help="Force CPU execution with no GPU locks")
    p.add_argument("--path", action="append", default=[], help="Prepend remote or workspace-relative PATH dir (repeatable)")
    p.add_argument("--env", action="append", default=[], help="Extra literal KEY=VALUE env var (repeatable)")
    p.add_argument("--run-id", type=identifier, default=None, help="Explicit run ID for idempotent retries")
    p.add_argument("--tail-bytes", type=int, default=8192, help="Max trailing log bytes to return (default 8192)")
    p.add_argument("--raw-log", action="store_true", help="Disable carriage-return folding and include raw bytes")
    p.add_argument("--max-untracked-mib", type=int, default=None, help="Override untracked upload budget (MiB, 0=unlimited)")
    p.add_argument("--if-busy", choices=("queue", "fail"), default="queue", help="Contention policy: 'queue' (default) or 'fail'")
    p.add_argument("--timeout", type=float, default=None, help="Max remote child runtime in seconds after lock acquisition")
    p.add_argument("command", nargs=argparse.REMAINDER, help="Command argv after '--' (e.g. -- pytest)")


def _build_ps_logs_cancel_parsers(sub, common: argparse.ArgumentParser) -> None:
    ps_p = sub.add_parser("ps", parents=[common], help="List active and recent runs (repo-aware; --all for fleet)")
    ps_p.add_argument("-a", "--all", dest="all_runs", action="store_true", help="Show runs across all projects (and all hosts when --host is omitted)")
    ps_p.add_argument("--project", default="", help="Filter listed runs by project_id")
    ps_p.add_argument("--limit", type=int, default=20, help="Max runs to list (default 20)")

    lg_p = sub.add_parser("logs", parents=[common], help="Inspect, wait for, or stream logs for a run")
    lg_p.add_argument("target", nargs="?", default="last", help="Run target: run_id, unique prefix, label (newest-wins), or 'last' (default)")
    lg_p.add_argument("--no-project", action="store_true", help="Resolve shorthands across all projects instead of current repo")
    lg_p.add_argument("-f", "--follow", action="store_true", help="Stream live output over a single SSH connection")
    lg_p.add_argument(
        "--wait", nargs="?", const="done", default=None, type=_parse_logs_wait,
        help="Wait until completion (bare --wait retries transient SSH drops) or up to SEC seconds",
    )
    lg_p.add_argument(
        "--retry-window", type=float, default=None,
        help="Consecutive transient SSH error tolerance window in seconds for bare --wait / -f (default: 600, 0 disables)",
    )
    lg_p.add_argument("--offset", type=int, default=None, help="Byte offset to read log from")
    lg_p.add_argument("--tail-bytes", type=int, default=8192, help="Max log bytes to return (default 8192)")
    lg_p.add_argument("--raw-log", action="store_true", help="Disable carriage-return folding")
    lg_p.add_argument("--grep", default="", help="Regex line include filter for tail log")
    lg_p.add_argument("--exclude", default="", help="Regex line exclude filter for tail log")

    ca_p = sub.add_parser("cancel", parents=[common], help="Cancel a running or queued job")
    ca_p.add_argument("target", help="Run target: run_id, unique prefix, label (newest-wins), or 'last'")
    ca_p.add_argument("--no-project", action="store_true", help="Resolve shorthands across all projects instead of current repo")
    ca_p.add_argument(
        "--grace-sec", type=float, default=1.5,
        help="Seconds between SIGTERM and SIGKILL for graceful remote cleanup (default: 1.5, max: 60)",
    )


def _build_ssh_tunnel_parsers(sub, common: argparse.ArgumentParser) -> None:
    sh_p = sub.add_parser("ssh", parents=[common], help="Interactive workspace SSH or direct host-shell command")
    sh_p.add_argument("--no-project", action="store_true", help="Attach interactive SSH to $HOME instead of synced workspace")
    sh_p.add_argument("--workspace", default="", help="Workspace ID override for interactive SSH")
    sh_p.add_argument("--session", default="", help="Opt-in persistent direct-shell session name")
    sh_p.add_argument("--sessions", action="store_true", help="List local direct-shell sessions offline")
    sh_p.add_argument("--reset-session", default="", help="Reset a named local direct-shell session offline")
    sh_p.add_argument("--cwd", default=None, help="Explicit remote working directory for direct-shell command")
    sh_p.add_argument("--timeout", type=float, default=None, help=f"Hard wall-clock timeout in seconds for direct-shell command (default {int(DEFAULT_SHELL_TIMEOUT_SEC)})")
    sh_p.add_argument("--max-output-bytes", type=int, default=None, help=f"Bounded head+tail bytes per stream for direct-shell command (256-262144, default {DEFAULT_MAX_OUTPUT_BYTES})")
    sh_p.add_argument("--env", action="append", default=[], help="Extra literal KEY=VALUE env var for direct-shell command (repeatable)")
    sh_p.add_argument("-c", "--cmd", default=None, help="Direct-shell command string (mutually exclusive with --stdin and '-- CMD')")
    sh_p.add_argument("--stdin", action="store_true", help="Read direct-shell command string from stdin (capped at 64 KiB UTF-8)")
    sh_p.add_argument("--dry-run", action="store_true", help="Preview interactive SSH command without connecting")
    sh_p.add_argument("rest", nargs=argparse.REMAINDER, help="Optional [HOST] and/or '-- CMD...'")

    tu_p = sub.add_parser("tunnel", parents=[common], help="Loopback-only SSH local port forwarding (127.0.0.1)")
    tu_p.add_argument("--dry-run", action="store_true", help="Preview tunnel forwards and ssh argv without connecting")
    tu_p.add_argument("specs", nargs="+", help="[HOST] PORT [LOCAL:REMOTE ...] (e.g. `6006` or `8080:6006`)")


def _build_push_pull_parsers(sub, common: argparse.ArgumentParser) -> None:
    pu_p = sub.add_parser("push", parents=[common], help="Push gitignored or external data into project shared/ or workspace")
    pu_p.add_argument("source", type=Path, help="Local source regular file or directory")
    pu_p.add_argument("dest", nargs="?", default="", help="Remote relative path under target root (required when source is outside repo)")
    pu_p.add_argument("--target", choices=("shared", "workspace"), default="shared", help="Remote destination root (default: shared)")
    pu_p.add_argument("--workspace", default="", help="Workspace ID override (when --target workspace)")
    pu_p.add_argument("--overwrite", action="store_true", help="Overwrite existing remote files with different content")
    pu_p.add_argument("--compress", action="store_true", help="Enable rsync wire compression (off by default)")
    pu_p.add_argument("--dry-run", action="store_true", help="Preview uploads, skips, and conflicts without mutating")

    pl_p = sub.add_parser("pull", parents=[common], help="Atomically pull run artifacts/files or shared:<rel> data")
    pl_p.add_argument("target", help="Run target (<id|prefix|label|last>) or 'shared:<rel>'")
    pl_p.add_argument("destination", nargs="?", type=Path, default=None, help="Local destination dir (default: ./<run_id> or ./shared-pull)")
    pl_p.add_argument("--no-project", action="store_true", help="Resolve run shorthands across all projects instead of current repo")
    pl_p.add_argument("--max-file-mib", type=int, default=None, help="Override recorded artifact max size (MiB, 0=unlimited)")
    pl_p.add_argument("--artifact", action="append", default=[], help="Exact artifact relative path to pull (bypasses filters)")
    pl_p.add_argument("--path", action="append", default=[], help="Relative workspace path to pull into DEST/workspace/")
    pl_p.add_argument("--shared-path", action="append", default=[], help="Extra relative path inside $REMOTE_RUN_SHARED to pull into DEST/shared/")
    pl_p.add_argument("--paths-only", action="store_true", help="Pull only --path and/or --shared-path files")
    pl_p.add_argument("--force", action="store_true", help="Atomically merge into existing destination directory")


def _build_host_bind_parsers(sub, common_no_host: argparse.ArgumentParser, common: argparse.ArgumentParser) -> None:
    host_p = sub.add_parser("host", parents=[common_no_host], help="Manage remote hosts: ls, probe, add, rm, doctor, prune")
    host_sub = host_p.add_subparsers(dest="host_action")

    host_sub.add_parser("ls", parents=[common_no_host], help="List configured hosts in hosts.toml")

    hp_p = host_sub.add_parser("probe", parents=[common_no_host], help="Read-only machine probe (OS/WSL2, CPU/RAM, disks, GPUs, tools)")
    hp_p.add_argument("target", help="SSH alias from ~/.ssh/config or user@host")
    hp_p.add_argument("--port", type=int, default=None, help="Optional SSH port (1-65535)")
    hp_p.add_argument("--root", default="", help=f"Candidate remote state root to inspect (default: {DEFAULT_REMOTE_ROOT})")
    hp_p.add_argument("--path", action="append", default=[], help="Extra remote PATH entries for probing (repeatable)")
    hp_p.add_argument("--ssh-mux", choices=HOST_SSH_MUX_VALUES, default=None, help="SSH ControlMaster policy for this probe")

    ha_p = host_sub.add_parser("add", parents=[common_no_host], help="Add or merge-update a host in hosts.toml (use --probe for auto-discovery)")
    ha_p.add_argument("target_or_name", help="Host alias (with --ssh or updating) or SSH target (with --probe)")
    ha_p.add_argument("--probe", action="store_true", help="Probe target read-only and save detected settings/GPUs into hosts.toml")
    ha_p.add_argument("--name", default="", help="Host alias when using --probe (default: derived from target)")
    ha_p.add_argument("--ssh", default="", help="SSH alias from ~/.ssh/config or user@host")
    ha_p.add_argument("--port", type=int, default=None, help="Optional SSH port (1-65535)")
    ha_p.add_argument("--clear-port", action="store_true", help="Remove explicit port override")
    ha_p.add_argument("--root", default="", help=f"Remote state root (default on create: {DEFAULT_REMOTE_ROOT})")
    ha_p.add_argument("--gpus", default="", help="Declared NVIDIA GPU indices, e.g. '0' or '0,1'")
    ha_p.add_argument("--clear-gpus", action="store_true", help="Clear [gpu] section (CPU-only host)")
    ha_p.add_argument("--locks-dir", default="", help="Custom GPU locks directory")
    ha_p.add_argument("--clear-locks-dir", action="store_true", help="Reset GPU locks directory to <root>/locks")
    ha_p.add_argument("--note", default=None, help="Short machine profile note (e.g. GPU VRAM, OS/WSL2, disk)")
    ha_p.add_argument("--path", action="append", default=None, help="Replace host-wide PATH entries (repeatable)")
    ha_p.add_argument("--add-path", action="append", default=[], help="Append a host-wide PATH entry (repeatable)")
    ha_p.add_argument("--remove-path", action="append", default=[], help="Remove a host-wide PATH entry (repeatable)")
    ha_p.add_argument("--env", action="append", default=[], help="KEY=VALUE host-wide env var (repeatable)")
    ha_p.add_argument("--unset-env", action="append", default=[], help="Remove a host-wide env key (repeatable)")
    ha_p.add_argument("--default", action="store_true", help="Set as default_host in hosts.toml")
    ha_p.add_argument("--replace", action="store_true", help="Replace existing host entry instead of merging")
    _add_host_policy_args(ha_p)

    hr_p = host_sub.add_parser("rm", parents=[common_no_host], help="Remove a host entry from hosts.toml")
    hr_p.add_argument("name", help="Host alias in hosts.toml to remove")

    hd_p = host_sub.add_parser("doctor", parents=[common], help="Read-only check of SSH, tools, PATH layers, commands, and GPUs")
    hd_p.add_argument("--no-project", action="store_true", help="Check host-only readiness without project context")
    hd_p.add_argument("--workspace", default="", help="Workspace ID override")
    hd_p.add_argument("--path", action="append", default=[], help="Extra PATH entry to include in probe (repeatable)")
    hd_p.add_argument("--check-cmd", action="append", default=[], help="Bare executable or literal path to verify (repeatable)")
    hd_p.add_argument("--check-path", action="append", default=[], help="Read-only remote path check (shared:, workspace:, env:, /..., ~/...)")
    hd_p.add_argument("-a", "--all", action="store_true", help="Concurrently inspect live CPU/RAM/disk/GPU availability across all configured hosts")

    hpr_p = host_sub.add_parser("prune", parents=[common], help="Inspect or delete old terminal run directories")
    hpr_p.add_argument("--days", type=float, default=14.0, help="Remove terminal runs older than this many days")
    hpr_p.add_argument("--apply", action="store_true", help="Actually delete old terminal runs (default dry-run)")
    hpr_p.add_argument("--verbose", action="store_true", help="Show all skipped_unmanaged entries instead of capping at 20")

    bind_p = sub.add_parser("bind", parents=[common], help="Inspect merged config (no host arg) or mutate/remove private project bindings")
    bind_p.add_argument("host_arg", nargs="?", default="", help="Host alias to bind/unbind (omit for read-only config inspection)")
    bind_p.add_argument("--scope", choices=("repo", "checkout"), default=None, help="Binding scope for mutation/--rm: 'repo' (default, all worktrees) or 'checkout'")
    bind_p.add_argument("--workspace", default="", help="Pin workspace ID (checkout scope or inspect override)")
    bind_p.add_argument("--gpus", default="", help="Default GPU indices for this host slot, e.g. '0' or '0,1'")
    bind_p.add_argument("--clear-gpus", action="store_true", help="Clear bound default GPUs (back to CPU default)")
    bind_p.add_argument("--no-gpu", action="store_true", help="Preview CPU execution without GPU allocation (inspect mode)")
    bind_p.add_argument("--venv", default="", help="Remote venv root (prepends <venv>/bin to PATH and sets VIRTUAL_ENV)")
    bind_p.add_argument("--note", default=None, help="Short note about project envs/data on this host")
    bind_p.add_argument("--path", action="append", default=None, help="Replace PATH entries for this host slot (repeatable)")
    bind_p.add_argument("--add-path", action="append", default=[], help="Append PATH entry to this host slot (repeatable)")
    bind_p.add_argument("--remove-path", action="append", default=[], help="Remove PATH entry from this host slot (repeatable)")
    bind_p.add_argument("--env", action="append", default=[], help="KEY=VALUE env var (repeatable)")
    bind_p.add_argument("--unset-env", action="append", default=[], help="Remove an env key from this host slot (repeatable)")
    bind_p.add_argument("--default", action="store_true", help="Set target host as default_host for this binding scope")
    bind_p.add_argument("--replace", action="store_true", help="Replace existing target host slot instead of merging")
    bind_p.add_argument("--rm", action="store_true", help="Remove private repo/checkout binding (or one host slot)")
    bind_p.add_argument("--no-project", action="store_true", help="Inspect host-only config without project context")
    bind_p.add_argument("--max-untracked-mib", type=int, default=None, help="Preview untracked upload budget override (inspect mode)")

    sk_p = sub.add_parser("skill", parents=[common_no_host], help="Locate or explicitly install the bundled Agent Skill")
    sk_sub = sk_p.add_subparsers(dest="skill_action")
    sk_sub.add_parser("path", parents=[common_no_host], help="Show bundled Agent Skill path and files (read-only)")
    ski_p = sk_sub.add_parser("install", parents=[common_no_host], help="Install Agent Skill into ~/.agents/skills and/or ~/.claude/skills")
    ski_p.add_argument("--target", choices=("all", "agents", "claude"), default="all", help="Install target(s): all (default), agents, or claude")
    ski_p.add_argument("--dir", dest="dest_dir", type=Path, default=None, help="Install directly to a custom directory instead of --target")
    ski_p.add_argument("--copy", action="store_true", help="Copy files instead of symlinking when running from a checkout")
    ski_p.add_argument("--dry-run", action="store_true", help="Preview install targets without writing")
    ski_p.add_argument("--force", action="store_true", help="Allow replacing an existing non-skill path at destination")


def build_parser() -> argparse.ArgumentParser:
    common_no_host = _JsonAwareParser(add_help=False)
    common_no_host.add_argument(
        "--config", type=Path, default=argparse.SUPPRESS,
        help=f"Host config path (default: $REMOTE_RUN_CONFIG or {default_hosts_config_path()})",
    )
    common_no_host.add_argument(
        "--json", action="store_true", default=argparse.SUPPRESS,
        help="Emit compact structured JSON to stdout (or set REMOTE_RUN_FORMAT=json)",
    )

    common_repo = _JsonAwareParser(add_help=False, parents=[common_no_host])
    common_repo.add_argument(
        "--repo", type=Path, default=argparse.SUPPRESS,
        help="Local project directory (default: cwd when inside a project)",
    )

    common = _JsonAwareParser(add_help=False, parents=[common_repo])
    common.add_argument(
        "--host", default=argparse.SUPPRESS,
        help="Host alias from hosts.toml, ~/.ssh/config alias, or user@host",
    )

    parser = _JsonAwareParser(prog="remote-run", description=__doc__, parents=[common])
    parser.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    sub = parser.add_subparsers(dest="action", required=True)

    _build_run_parser(sub, common)
    _build_ps_logs_cancel_parsers(sub, common)
    _build_ssh_tunnel_parsers(sub, common)
    _build_push_pull_parsers(sub, common)
    _build_host_bind_parsers(sub, common_no_host, common)
    return parser


def _auto_repo(explicit: Path | None, *, no_project: bool = False) -> Path | None:
    if no_project:
        if explicit is not None:
            raise ValueError("Cannot combine --no-project with --repo")
        return None
    if explicit is not None:
        return explicit
    cwd = Path.cwd()
    return cwd if is_safe_project_dir(cwd) else None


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


def _split_ssh_rest(rest: list[str], cli_host: str | None) -> tuple[str | None, list[str]]:
    """Split `ssh` remainder `[HOST] [-- CMD...]` cleanly without ambiguity."""
    if not rest:
        return cli_host, []
    if "--" in rest:
        idx = rest.index("--")
        before = rest[:idx]
        after = rest[idx + 1:]
        if not after:
            raise ValueError("Provide a command after '--'")
        if len(before) > 1:
            raise ValueError(f"Unexpected positional arguments before '--': {' '.join(before)}")
        if before:
            if cli_host:
                raise ValueError("Specify host either positionally or with --host, not both")
            return before[0], after
        return cli_host, after
    if len(rest) == 1 and not rest[0].startswith("-"):
        if cli_host:
            raise ValueError("Specify command with '-c/--cmd', '--stdin', or after '--'")
        return rest[0], []
    raise ValueError("Pass direct-shell commands via '-c \"...\"', '--stdin', or after '--' (e.g. `remote-run ssh -- nvidia-smi`)")


def _dispatch_host(args, *, config_path: Path | None, cli_host: str | None, cli_repo: Path | None) -> tuple[str, dict]:
    hact = args.host_action or "ls"
    if hact in ("ls", "probe", "add", "rm"):
        if cli_host is not None:
            raise ValueError(f"--host is not supported with `host {hact}`")
        if cli_repo is not None:
            raise ValueError(f"--repo is not supported with `host {hact}`")
    if hact == "ls":
        from remote_run_local.service import host_ops
        return "host_ls", host_ops.op_host_ls(config=config_path)
    if hact == "probe":
        from remote_run_local.service import host_ops
        return "host_probe", host_ops.op_host_probe(
            args.target, port=args.port, root=args.root, paths=args.path,
            ssh_mux=args.ssh_mux, config=config_path,
        )
    if hact == "add":
        from remote_run_local.service import host_ops
        if args.probe:
            if args.ssh or args.clear_port or args.gpus or args.clear_gpus or args.locks_dir or args.clear_locks_dir or args.path is not None or args.add_path or args.remove_path or args.env or args.unset_env:
                raise ValueError("`host add --probe` only accepts --name, --port, --root, --note, --default, --replace, --ssh-mux, --shell")
            return "host_add", host_ops.op_host_add_probe(
                args.target_or_name,
                name=args.name,
                port=args.port,
                root=args.root,
                note=args.note or "",
                default=args.default,
                replace=args.replace,
                ssh_mux=args.ssh_mux,
                shell=args.shell,
                config=config_path,
            )
        if args.name:
            raise ValueError("--name is only used with `host add --probe`")
        return "host_add", host_ops.op_host_upsert(
            args.target_or_name,
            ssh=args.ssh,
            port=args.port,
            clear_port=args.clear_port,
            root=args.root,
            gpus=parse_gpu_csv(args.gpus) if args.gpus else None,
            clear_gpus=args.clear_gpus,
            locks_dir=args.locks_dir,
            clear_locks_dir=args.clear_locks_dir,
            paths=args.path,
            add_paths=args.add_path,
            remove_paths=args.remove_path,
            env_vars=parse_env_items(args.env) if args.env else None,
            unset_env=args.unset_env,
            note=args.note,
            default=args.default,
            replace=args.replace,
            ssh_mux=args.ssh_mux,
            shell=args.shell,
            config=config_path,
        )
    if hact == "rm":
        from remote_run_local.service import host_ops
        return "host_rm", host_ops.op_host_rm(args.name, config=config_path)
    if hact == "doctor":
        from remote_run_local.service import doctor
        repo_arg = _auto_repo(cli_repo, no_project=args.no_project)
        return "doctor", doctor.op_doctor(
            repo=repo_arg,
            host=cli_host,
            workspace=args.workspace,
            paths=args.path,
            check_cmds=args.check_cmd,
            check_paths=args.check_path,
            all_hosts=args.all,
            config=config_path,
        )
    if hact == "prune":
        from remote_run_local.service import run_ops
        repo_arg = _auto_repo(cli_repo)
        return "prune", run_ops.op_prune(
            host=cli_host, repo=repo_arg, days=args.days, apply=args.apply,
            verbose=args.verbose, config=config_path,
        )
    raise ValueError(f"Unsupported host subcommand: {hact}")


def _dispatch_bind(args, *, config_path: Path | None, cli_host: str | None, cli_repo: Path | None) -> tuple[str, dict]:
    from remote_run_local.service import host_ops

    if args.host_arg and cli_host:
        raise ValueError("Specify host either positionally or with --host, not both")
    target_host = args.host_arg or (cli_host or "")
    if args.rm:
        bad_rm: list[str] = []
        for flag, active in (
            ("--gpus", bool(args.gpus)),
            ("--clear-gpus", bool(args.clear_gpus)),
            ("--no-gpu", bool(args.no_gpu)),
            ("--venv", bool(args.venv)),
            ("--note", args.note is not None),
            ("--path", args.path is not None),
            ("--add-path", bool(args.add_path)),
            ("--remove-path", bool(args.remove_path)),
            ("--env", bool(args.env)),
            ("--unset-env", bool(args.unset_env)),
            ("--workspace", bool(args.workspace)),
            ("--default", bool(args.default)),
            ("--replace", bool(args.replace)),
            ("--no-project", bool(args.no_project)),
            ("--max-untracked-mib", args.max_untracked_mib is not None),
        ):
            if active:
                bad_rm.append(flag)
        if bad_rm:
            raise ValueError(f"`bind --rm` cannot be combined with {', '.join(bad_rm)}")
        repo_dir = cli_repo if cli_repo is not None else Path.cwd()
        return "bind_rm", host_ops.op_bind_rm(repo_dir, scope=args.scope or "repo", host=target_host)

    # Mutation requires an explicit host positional or explicit mutation-only flag (`--scope`,
    # `--venv`, `--note`, `--default`, `--replace`, `--clear-gpus`, `--add/remove-path`, `--unset-env`).
    # Bare `--gpus`/`--path`/`--env`/`--workspace` without a positional host stay read-only inspect (NO-03).
    is_mutation = bool(
        args.host_arg or args.scope is not None or args.clear_gpus or args.venv or args.note is not None
        or args.add_path or args.remove_path or args.unset_env or args.default or args.replace
    )
    if is_mutation:
        if args.no_project or args.no_gpu or args.max_untracked_mib is not None:
            raise ValueError("--no-project, --no-gpu, and --max-untracked-mib are only for read-only `bind` inspection")
        repo_dir = cli_repo if cli_repo is not None else Path.cwd()
        return "bind_set", host_ops.op_bind(
            repo_dir,
            scope=args.scope or "repo",
            host=target_host,
            workspace=args.workspace,
            gpus=parse_gpu_csv(args.gpus) if args.gpus else None,
            clear_gpus=args.clear_gpus,
            note=args.note,
            venv=args.venv,
            paths=args.path,
            add_paths=args.add_path,
            remove_paths=args.remove_path,
            env_vars=parse_env_items(args.env) if args.env else None,
            unset_env=args.unset_env,
            default=args.default,
            replace=args.replace,
            config=config_path,
        )

    repo_arg = _auto_repo(cli_repo, no_project=args.no_project)
    return "bind_inspect", host_ops.op_bind_inspect(
        repo=repo_arg,
        host=cli_host,
        workspace=args.workspace,
        gpus=parse_gpu_csv(args.gpus) if args.gpus else None,
        no_gpu=args.no_gpu,
        paths=list(args.path or []),
        env_vars=parse_env_items(args.env),
        max_untracked_mib=args.max_untracked_mib,
        config=config_path,
    )


def _dispatch_run(args, *, config_path: Path | None, cli_host: str | None, cli_repo: Path | None, json_mode: bool) -> tuple[str, dict, bool]:
    from remote_run_local.service import exec_ops

    cmd = list(args.command)
    if cmd and cmd[0] == "--":
        cmd = cmd[1:]
        if not cmd:
            raise ValueError("Provide a command after '--'")
    if args.sync_only:
        bad_sync: list[str] = []
        for flag, active in (
            ("command", bool(cmd)),
            ("-c/--cmd", bool(args.cmd)),
            ("--stdin", bool(args.stdin)),
            ("--no-sync", bool(args.no_sync)),
            ("--no-project", bool(args.no_project)),
            ("--remote-dir", bool(args.remote_dir)),
            ("--label", bool(args.label)),
            ("-d/--detach", bool(args.detach)),
            ("-f/--follow", bool(args.follow)),
            ("--wait", args.wait is not None),
            ("--gpus", bool(args.gpus)),
            ("--no-gpu", bool(args.no_gpu)),
            ("--path", bool(args.path)),
            ("--env", bool(args.env)),
            ("--run-id", args.run_id is not None),
            ("--tail-bytes", args.tail_bytes != 8192),
            ("--raw-log", bool(args.raw_log)),
            ("--if-busy", args.if_busy != "queue"),
            ("--timeout", args.timeout is not None),
        ):
            if active:
                bad_sync.append(flag)
        if bad_sync:
            raise ValueError(f"`run --sync-only` cannot be combined with {', '.join(bad_sync)}")
        repo_dir = cli_repo if cli_repo is not None else Path.cwd()
        out = exec_ops.op_run(
            repo=repo_dir,
            host=cli_host,
            workspace=args.workspace,
            sync_only=True,
            dry_run=args.dry_run,
            max_untracked_mib=args.max_untracked_mib,
            config=config_path,
        )
        return "run_sync", out, False

    if args.dry_run:
        raise ValueError("--dry-run requires --sync-only")
    if args.no_project and cli_repo is not None:
        raise ValueError("Cannot combine --no-project with --repo")
    if args.stdin and (args.cmd or cmd):
        raise ValueError("Provide either '-- CMD', '-c/--cmd', or '--stdin', never multiple")
    shell_str = _read_command_stdin() if args.stdin else args.cmd

    if args.detach and args.follow:
        raise ValueError("Cannot combine -d/--detach with -f/--follow")
    if args.detach and args.wait is not None:
        raise ValueError("Cannot combine -d/--detach with --wait")
    if args.follow and args.wait is not None:
        raise ValueError("Cannot combine -f/--follow with --wait")
    if args.follow and json_mode:
        raise ValueError("-f/--follow streams live terminal logs and cannot be combined with --json; use --wait or `remote-run logs <id> --wait --json`")

    if args.detach:
        eff_follow = False
        eff_wait = 0.0
    elif args.follow:
        eff_follow = True
        eff_wait = 0.0
    elif args.wait is not None:
        eff_follow = False
        eff_wait = float(args.wait)
    elif json_mode:
        eff_follow = False
        eff_wait = 15.0
    else:
        eff_follow = True
        eff_wait = 0.0

    no_project = bool(args.no_project)
    no_sync = bool(args.no_sync)
    ad_hoc_fallback = False
    if no_project:
        repo_dir = None
    elif cli_repo is not None:
        repo_dir = cli_repo
    elif is_safe_project_dir(Path.cwd()):
        repo_dir = Path.cwd()
    else:
        # Outside a project directory (e.g. $HOME, ~/.ssh, ~/Downloads): smoothly degrade to ad-hoc host mode.
        no_project = True
        no_sync = True
        repo_dir = None
        ad_hoc_fallback = True
        if not json_mode:
            print(
                "remote-run: not in a project directory; running in ad-hoc host mode (--no-project --no-sync).",
                file=sys.stderr,
            )

    out = exec_ops.op_run(
        repo=repo_dir,
        host=cli_host,
        workspace=args.workspace,
        remote_dir=args.remote_dir,
        argv=cmd if cmd else None,
        shell=shell_str,
        no_sync=no_sync,
        no_project=no_project,
        label=args.label,
        wait=eff_wait,
        follow=eff_follow,
        gpus=parse_gpu_csv(args.gpus) if args.gpus else None,
        no_gpu=args.no_gpu,
        paths=args.path,
        env_vars=parse_env_items(args.env),
        run_id=args.run_id or "",
        tail_bytes=args.tail_bytes,
        raw_log=args.raw_log,
        max_untracked_mib=args.max_untracked_mib,
        if_busy=args.if_busy,
        timeout_sec=args.timeout,
        config=config_path,
        emit_banner=not json_mode,
    )
    if ad_hoc_fallback:
        out["ad_hoc_fallback"] = True
    return "run", out, bool(eff_follow and out.get("status") != "busy")


def _dispatch_ssh(args, *, config_path: Path | None, cli_host: str | None, cli_repo: Path | None, json_mode: bool) -> tuple[str, dict, bool]:
    host_target, argv_cmd = _split_ssh_rest(list(args.rest), cli_host)
    if args.sessions and args.reset_session:
        raise ValueError("Cannot combine --sessions and --reset-session")
    if args.sessions or args.reset_session:
        if args.cmd is not None or args.stdin or argv_cmd:
            raise ValueError("--sessions/--reset-session cannot be combined with a remote command")
        bad_sess = [
            flag for flag, active in (
                ("--session", bool(args.session)),
                ("--cwd", args.cwd is not None),
                ("--timeout", args.timeout is not None),
                ("--max-output-bytes", args.max_output_bytes is not None),
                ("--env", bool(args.env)),
                ("--dry-run", bool(args.dry_run)),
                ("--no-project", bool(args.no_project)),
                ("--workspace", bool(args.workspace)),
            ) if active
        ]
        if bad_sess:
            raise ValueError(f"--sessions/--reset-session cannot be combined with {', '.join(bad_sess)}")
        from remote_run_local.service import run_ops
        out = run_ops.op_ssh_sessions(
            "list" if args.sessions else "reset",
            name=args.reset_session,
            host=host_target,
            config=config_path,
        )
        return "ssh_sessions", out, False

    sources = sum(bool(x) for x in (args.cmd is not None, args.stdin, bool(argv_cmd)))
    if sources > 1:
        raise ValueError("Provide only one of '-c/--cmd', '--stdin', or '-- CMD...'")
    if sources == 1:
        if args.dry_run:
            raise ValueError("--dry-run is only for interactive `ssh` without a command")
        if args.no_project or args.workspace:
            raise ValueError("--no-project and --workspace are only for interactive `ssh` without a command")
        command = _read_command_stdin() if args.stdin else (args.cmd if args.cmd is not None else shlex.join(argv_cmd))
        from remote_run_local.shell import executor as shell_exec
        out = shell_exec.op_shell(
            command,
            host=host_target,
            session=args.session,
            cwd=args.cwd,
            timeout_sec=DEFAULT_SHELL_TIMEOUT_SEC if args.timeout is None else args.timeout,
            max_output_bytes=DEFAULT_MAX_OUTPUT_BYTES if args.max_output_bytes is None else args.max_output_bytes,
            env_vars=parse_env_items(args.env),
            config=config_path,
            include_raw=not json_mode,
        )
        raw_stdout = out.pop("_stdout_raw_b64", None)
        raw_stderr = out.pop("_stderr_raw_b64", None)
        out["_cli_exit_code"] = _shell_cli_exit(out)
        if not json_mode:
            out["_shell_raw"] = True
            if raw_stdout is not None:
                out["_shell_stdout_b64"] = raw_stdout
            if raw_stderr is not None:
                out["_shell_stderr_b64"] = raw_stderr
        return "ssh_cmd", out, False

    # Interactive workspace PTY SSH
    bad_inter = [
        flag for flag, active in (
            ("--session", bool(args.session)),
            ("--cwd", args.cwd is not None),
            ("--env", bool(args.env)),
            ("--timeout", args.timeout is not None),
            ("--max-output-bytes", args.max_output_bytes is not None),
        ) if active
    ]
    if bad_inter:
        raise ValueError(f"{', '.join(bad_inter)} require a direct-shell command (-c/--stdin/-- CMD)")
    if json_mode and not args.dry_run:
        raise ValueError("Interactive `ssh` requires a terminal and cannot be used with --json; pass -c/--stdin/-- CMD or --dry-run")
    from remote_run_local.service import run_ops
    repo_arg = _auto_repo(cli_repo, no_project=args.no_project)
    if args.workspace and repo_arg is None:
        raise ValueError("--workspace requires a project directory (--repo or project cwd)")
    res = run_ops.op_ssh_interactive(
        host=host_target,
        repo=repo_arg,
        no_project=args.no_project,
        workspace=args.workspace,
        config=config_path,
        dry_run=args.dry_run,
    )
    if isinstance(res, dict):
        return "ssh_interactive", res, False
    return "ssh_interactive", {"_interactive_exit": res}, False


def _dispatch_tunnel(args, *, config_path: Path | None, cli_host: str | None, cli_repo: Path | None, json_mode: bool) -> tuple[str, dict]:
    from remote_run_local.service import run_ops

    if json_mode and not args.dry_run:
        raise ValueError("Live `tunnel` runs in the foreground and cannot be used with --json; pass --dry-run to inspect forwards")
    specs = list(args.specs)
    target_host = cli_host
    if target_host is None and len(specs) >= 2:
        try:
            run_ops.parse_tunnel_spec(specs[0])
        except ValueError:
            first = specs[0]
            if first and not first[0].isdigit() and ":" not in first:
                target_host = specs.pop(0)
    repo_arg = _auto_repo(cli_repo)
    return "tunnel", run_ops.op_tunnel(
        specs, host=target_host, repo=repo_arg, dry_run=args.dry_run, config=config_path,
    )


def cli(argv: list[str] | None = None) -> tuple[str, dict, bool, bool]:
    parser = build_parser()
    args = parser.parse_args(argv)
    config_path = getattr(args, "config", None)
    cli_host = getattr(args, "host", None)
    cli_repo = getattr(args, "repo", None)
    json_mode = bool(getattr(args, "json", False)) or _env_json_default()
    act = args.action

    if act == "host":
        rkind, out = _dispatch_host(args, config_path=config_path, cli_host=cli_host, cli_repo=cli_repo)
        return rkind, out, json_mode, False
    if act == "skill":
        if cli_host is not None:
            raise ValueError("--host is not supported with `skill`")
        if cli_repo is not None:
            raise ValueError("--repo is not supported with `skill`")
        from remote_run_local.service import skill_ops
        sact = args.skill_action or "path"
        if sact == "path":
            return "skill_path", skill_ops.op_skill_path(), json_mode, False
        if sact == "install":
            return "skill_install", skill_ops.op_skill_install(
                target=args.target,
                dest_dir=args.dest_dir,
                copy=args.copy,
                dry_run=args.dry_run,
                force=args.force,
            ), json_mode, False
        raise ValueError(f"Unsupported skill subcommand: {sact}")
    if act == "bind":
        rkind, out = _dispatch_bind(args, config_path=config_path, cli_host=cli_host, cli_repo=cli_repo)
        return rkind, out, json_mode, False
    if act == "run":
        rkind, out, streamed = _dispatch_run(args, config_path=config_path, cli_host=cli_host, cli_repo=cli_repo, json_mode=json_mode)
        return rkind, out, json_mode, streamed
    if act == "ps":
        from remote_run_local.service import run_ops
        repo_arg = _auto_repo(cli_repo)
        out = run_ops.op_ps(
            host=cli_host, repo=repo_arg, all_runs=args.all_runs, project=args.project,
            limit=args.limit, config=config_path,
        )
        return "ps", out, json_mode, False
    if act == "logs":
        from remote_run_local.service import run_ops
        if args.follow and json_mode:
            raise ValueError("-f/--follow streams live terminal logs and cannot be combined with --json; use --wait --json")
        repo_arg = _auto_repo(cli_repo, no_project=args.no_project)
        try:
            out = run_ops.op_logs(
                args.target,
                host=cli_host,
                repo=repo_arg,
                follow=args.follow,
                wait=args.wait,
                retry_window=args.retry_window,
                offset=args.offset,
                tail_bytes=args.tail_bytes,
                raw_log=args.raw_log,
                log_grep=args.grep,
                log_exclude=args.exclude,
                config=config_path,
            )
        except KeyboardInterrupt:
            print("\nremote-run: stopped local wait.", file=sys.stderr)
            raise SystemExit(130)
        return "logs", out, json_mode, bool(args.follow)
    if act == "cancel":
        from remote_run_local.service import run_ops
        repo_arg = _auto_repo(cli_repo, no_project=args.no_project)
        out = run_ops.op_cancel(
            args.target, host=cli_host, repo=repo_arg, grace_sec=args.grace_sec, config=config_path,
        )
        return "cancel", out, json_mode, False
    if act == "ssh":
        rkind, out, streamed = _dispatch_ssh(args, config_path=config_path, cli_host=cli_host, cli_repo=cli_repo, json_mode=json_mode)
        return rkind, out, json_mode, streamed
    if act == "tunnel":
        rkind, out = _dispatch_tunnel(args, config_path=config_path, cli_host=cli_host, cli_repo=cli_repo, json_mode=json_mode)
        return rkind, out, json_mode, False
    if act == "push":
        from remote_run_local.service import exec_ops
        repo_dir = cli_repo if cli_repo is not None else Path.cwd()
        out = exec_ops.op_push(
            args.source, dest=args.dest, repo=repo_dir, host=cli_host,
            target=args.target, workspace=args.workspace, overwrite=args.overwrite,
            compress=args.compress, dry_run=args.dry_run, config=config_path,
            emit_progress=not json_mode,
        )
        return "push", out, json_mode, False
    if act == "pull":
        from remote_run_local.service import run_ops
        repo_arg = _auto_repo(cli_repo, no_project=args.no_project)
        out = run_ops.op_pull(
            args.target,
            args.destination,
            host=cli_host,
            repo=repo_arg,
            max_file_mib=args.max_file_mib,
            artifacts=args.artifact,
            paths=args.path,
            shared_paths=args.shared_path,
            paths_only=args.paths_only,
            force=args.force,
            config=config_path,
        )
        return "pull", out, json_mode, False
    raise ValueError(f"Unsupported action: {act}")


def _handle_sigterm(_signum: int, _frame) -> None:
    raise SystemExit(143)


def _handle_sighup(_signum: int, _frame) -> None:
    raise SystemExit(129)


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


def main(argv: list[str] | None = None) -> None:
    signal.signal(signal.SIGTERM, _handle_sigterm)
    if hasattr(signal, "SIGHUP"):
        signal.signal(signal.SIGHUP, _handle_sighup)
    wants_json = _argv_wants_json(argv)

    try:
        rkind, out, json_mode, streamed = cli(argv)
        wants_json = json_mode
        if isinstance(out, dict) and "_interactive_exit" in out:
            raise SystemExit(int(out["_interactive_exit"]))
        cli_exit = out.pop("_cli_exit_code", None) if isinstance(out, dict) else None
        if isinstance(out, dict) and out.pop("_shell_raw", False):
            _emit_shell_raw(out)
            raise SystemExit(cli_exit if cli_exit is not None else 1)
        if isinstance(out, dict):
            out.pop("_stdout_raw_b64", None)
            out.pop("_stderr_raw_b64", None)
        exec_failed = isinstance(out, dict) and bool(out.pop("_exec_failed", False))
        if json_mode:
            print(json.dumps(out, ensure_ascii=False, separators=(",", ":")))
        else:
            from remote_run_local.render import render_human
            render_human(rkind, out, streamed=streamed)
        if cli_exit is not None:
            raise SystemExit(cli_exit)
        if exec_failed:
            raise SystemExit(2)
    except BrokenPipeError:
        try:
            if sys.stdout is sys.__stdout__:
                devnull = os.open(os.devnull, os.O_WRONLY)
                try:
                    os.dup2(devnull, sys.stdout.fileno())
                finally:
                    os.close(devnull)
        except OSError:
            pass
        raise SystemExit(0)
    except (_CliUsageError, ValueError, KeyError) as error:
        if wants_json:
            print(json.dumps({"status": "invalid_request", "error": str(error)}, ensure_ascii=False, separators=(",", ":")))
        else:
            print(f"remote-run: {error}", file=sys.stderr)
        raise SystemExit(1)
    except (OSError, RuntimeError, OverflowError, subprocess.TimeoutExpired) as error:
        if wants_json:
            print(json.dumps({"status": "error", "error": str(error)}, ensure_ascii=False, separators=(",", ":")))
        else:
            print(f"remote-run: {error}", file=sys.stderr)
        raise SystemExit(1)


if __name__ == "__main__":
    main()
