#!/usr/bin/env python3
"""Zero-dependency stdio MCP server for remote-run v2 (typed service subprocess dispatch)."""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import json
import math
import os
from pathlib import Path
import signal
import subprocess
import sys
import threading
import time

from remote_run_local import __version__, placement

CLI = str(Path(__file__).resolve().parent / "remote_run.py")
SUPPORTED_PROTOCOLS = ("2025-06-18", "2024-11-05")
STDOUT_LOCK = threading.Lock()
CONTROL_TOOLS = {"remote_hosts", "remote_cancel"}
MAX_PENDING = 32
MAX_REQUEST_BYTES = 1024 * 1024
REQUEST = threading.local()

_REQUIRE_SCHEMA = {
    "type": "object",
    "description": "Hard placement & readiness constraints evaluated across candidate hosts",
    "properties": {
        "min_vram_gib": {"type": "number", "minimum": 0, "description": "Minimum per-GPU VRAM (GiB)"},
        "min_ram_gib": {"type": "number", "minimum": 0, "description": "Minimum available host RAM (GiB)"},
        "min_cpus": {"type": "integer", "minimum": 1, "description": "Minimum CPU cores"},
        "min_disk_gib": {"type": "number", "minimum": 0, "description": "Minimum root disk free space (GiB)"},
        "paths": {
            "type": "array",
            "items": {"type": "string"},
            "description": "Required non-empty remote paths (shared:<rel>, workspace:<rel>, env:<VAR>[/<rel>], /..., ~/...)",
        },
        "cmds": {"type": "array", "items": {"type": "string"}, "description": "Required executables on remote PATH"},
        "hosts": {"type": "array", "items": {"type": "string"}, "description": "Candidate host alias allowlist"},
        "exclude_hosts": {"type": "array", "items": {"type": "string"}, "description": "Host aliases to exclude"},
        "exclude_wsl2": {"type": "boolean", "description": "Exclude WSL2 hosts"},
        "allow_unbound": {"type": "boolean", "description": "Allow unbound hosts even when repo already has bindings"},
    },
    "additionalProperties": False,
}

TOOLS = [
    {
        "name": "remote_hosts",
        "description": "List configured remote Linux hosts, roots, notes, base PATH/env keys, and optional GPU devices. Returns configured=false if hosts.toml does not exist yet.",
        "inputSchema": {
            "type": "object",
            "properties": {"config": {"type": "string", "description": "Optional path to hosts.toml"}},
            "additionalProperties": False,
        },
        "annotations": {"readOnlyHint": True, "destructiveHint": False, "idempotentHint": True, "openWorldHint": False},
    },
    {
        "name": "remote_host_probe",
        "description": "Strictly read-only probe of an SSH target (OS/WSL2, CPU/RAM, mounted disks & free GiB, GPUs, bash/tmux/rsync) before adding or updating hosts.toml.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "target": {"type": "string", "description": "SSH alias from ~/.ssh/config or user@host"},
                "port": {"type": "integer", "minimum": 1, "maximum": 65535, "description": "Optional SSH port"},
                "root": {"type": "string", "description": "Candidate remote state root to inspect (default ~/.local/share/remote-run-v2)"},
                "paths": {"type": "array", "items": {"type": "string"}, "description": "Extra remote PATH entries for probing"},
                "config": {"type": "string", "description": "Optional path to hosts.toml"},
            },
            "required": ["target"],
            "additionalProperties": False,
        },
        "annotations": {"readOnlyHint": True, "destructiveHint": False, "idempotentHint": True, "openWorldHint": True},
    },
    {
        "name": "remote_host_upsert",
        "description": "Atomically create or merge-update a host entry in hosts.toml (ssh, port, root, gpus, paths/add_paths, env_vars, note, default) without clobbering unrelated fields. Always get user approval first.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "name": {"type": "string", "description": "Host alias in hosts.toml"},
                "ssh": {"type": "string", "description": "SSH alias from ~/.ssh/config or user@host (required when creating a new host)"},
                "port": {"type": "integer", "minimum": 1, "maximum": 65535, "description": "Optional SSH port"},
                "clear_port": {"type": "boolean", "description": "Remove explicit port override"},
                "root": {"type": "string", "description": "Remote state root (e.g. /data/user/remote-run-v2)"},
                "gpus": {"type": "array", "items": {"type": "integer", "minimum": 0}, "minItems": 1, "description": "Declared NVIDIA GPU indices"},
                "clear_gpus": {"type": "boolean", "description": "Remove [gpu] declaration (CPU-only host)"},
                "locks_dir": {"type": "string", "description": "Optional custom GPU locks directory"},
                "clear_locks_dir": {"type": "boolean", "description": "Reset GPU locks directory to <root>/locks"},
                "note": {"type": "string", "description": "Short machine profile note (e.g. GPU VRAM, OS/WSL2, disk)"},
                "paths": {"type": "array", "items": {"type": "string"}, "description": "Replace host-wide PATH entries (mutually exclusive with add_paths/remove_paths)"},
                "add_paths": {"type": "array", "items": {"type": "string"}, "description": "Append host-wide PATH entries"},
                "remove_paths": {"type": "array", "items": {"type": "string"}, "description": "Remove host-wide PATH entries"},
                "env_vars": {"type": "object", "additionalProperties": {"type": "string"}, "description": "Non-secret host-wide literal env vars (never pass raw tokens/passwords)"},
                "unset_env": {"type": "array", "items": {"type": "string"}, "description": "Host-wide env keys to remove"},
                "default": {"type": "boolean", "description": "Set as default_host in hosts.toml"},
                "replace": {"type": "boolean", "description": "Replace existing host entry instead of merging"},
                "config": {"type": "string", "description": "Optional path to hosts.toml"},
            },
            "required": ["name"],
            "additionalProperties": False,
        },
        "annotations": {"readOnlyHint": False, "destructiveHint": False, "idempotentHint": True, "openWorldHint": False},
    },
    {
        "name": "remote_bind",
        "description": "Bind a local repository (all worktrees) or checkout (single worktree) to one or more isolated remote hosts (per-host slots: GPU subset, note, PATH entries, env vars) in XDG bindings. Always get user approval first.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "repo": {"type": "string", "description": "Absolute path to the local project directory"},
                "scope": {"type": "string", "enum": ["checkout", "repo"], "description": "'repo' (inherited by all worktrees) or 'checkout' (this checkout only)"},
                "host": {"type": "string", "description": "Host alias from hosts.toml (each host keeps its own isolated slot)"},
                "workspace": {"type": "string", "description": "Workspace ID pin (checkout scope only)"},
                "gpus": {"type": "array", "items": {"type": "integer", "minimum": 0}, "minItems": 1, "description": "Default GPU indices for this host slot (use clear_gpus=true to reset to CPU)"},
                "clear_gpus": {"type": "boolean", "description": "Clear bound GPUs back to CPU default"},
                "note": {"type": "string", "description": "Short note describing remote preinstalled tools/data paths on this host"},
                "paths": {"type": "array", "items": {"type": "string"}, "description": "Replace PATH entries for this host slot (mutually exclusive with add_paths/remove_paths)"},
                "add_paths": {"type": "array", "items": {"type": "string"}, "description": "Append PATH entries to this host slot"},
                "remove_paths": {"type": "array", "items": {"type": "string"}, "description": "Remove PATH entries from this host slot"},
                "env_vars": {"type": "object", "additionalProperties": {"type": "string"}, "description": "Non-secret literal env vars for this project on the bound host"},
                "unset_env": {"type": "array", "items": {"type": "string"}, "description": "Env keys to remove from this host slot"},
                "default": {"type": "boolean", "description": "Set this host as default_host for this binding scope (adding a second host preserves existing default unless true)"},
                "replace": {"type": "boolean", "description": "Replace only the target host slot instead of merging"},
                "config": {"type": "string", "description": "Optional path to hosts.toml"},
            },
            "required": ["repo"],
            "additionalProperties": False,
        },
        "annotations": {"readOnlyHint": False, "destructiveHint": False, "idempotentHint": True, "openWorldHint": False},
    },
    {
        "name": "remote_unbind",
        "description": "Remove a private repo- or checkout-scoped XDG binding, or only a single host slot when 'host' is provided.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "repo": {"type": "string", "description": "Absolute path to the local project directory"},
                "scope": {"type": "string", "enum": ["checkout", "repo"], "description": "Binding scope to remove"},
                "host": {"type": "string", "description": "Optional host alias to remove only that host slot while keeping other bound hosts"},
            },
            "required": ["repo"],
            "additionalProperties": False,
        },
        "annotations": {"readOnlyHint": False, "destructiveHint": True, "idempotentHint": True, "openWorldHint": False},
    },
    {
        "name": "remote_config",
        "description": "Validate hosts.toml, .remote-run.toml, and bindings and return the merged workspace, PATH layers, redacted env origins, GPU selection, sync and pull policies.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "repo": {"type": "string", "description": "Absolute path to local project dir (omit for host-only view)"},
                "host": {"type": "string", "description": "Optional host alias override"},
                "workspace": {"type": "string", "description": "Optional workspace ID override"},
                "gpus": {"type": "array", "items": {"type": "integer", "minimum": 0}, "minItems": 1, "description": "Optional GPU index preview (use no_gpu=true for CPU preview)"},
                "no_gpu": {"type": "boolean", "description": "Preview CPU-only execution"},
                "paths": {"type": "array", "items": {"type": "string"}, "description": "Extra PATH entries to preview"},
                "env_vars": {"type": "object", "additionalProperties": {"type": "string"}, "description": "Extra env vars to preview"},
                "max_untracked_mib": {"type": "integer", "minimum": 0, "description": "Override untracked upload budget (MiB)"},
                "config": {"type": "string", "description": "Optional path to hosts.toml"},
            },
            "additionalProperties": False,
        },
        "annotations": {"readOnlyHint": True, "destructiveHint": False, "idempotentHint": True, "openWorldHint": False},
    },
    {
        "name": "remote_doctor",
        "description": "Read-only check of SSH connectivity, remote bash/tmux/rsync, root/workspace readiness, configured PATH layers, commands, live CPU/RAM/disk/active-run resources, and optional NVIDIA GPUs. Set all_hosts=true to concurrently compare live availability across all configured hosts.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "repo": {"type": "string", "description": "Absolute path to local project dir (optional for host-only check)"},
                "host": {"type": "string", "description": "Optional host alias override"},
                "workspace": {"type": "string", "description": "Optional workspace ID override"},
                "paths": {"type": "array", "items": {"type": "string"}, "description": "Extra PATH entries to include in probe"},
                "check_cmds": {"type": "array", "items": {"type": "string"}, "description": "Bare command names or literal paths (/..., ~/..., relative) to verify"},
                "check_paths": {"type": "array", "items": {"type": "string"}, "description": "Read-only remote path checks (shared:<rel>, workspace:<rel>, env:<VAR>[/<rel>], /..., ~/...; dirs must be non-empty)"},
                "require": _REQUIRE_SCHEMA,
                "policy": {"type": "string", "enum": ["fit", "fast"], "description": "Optional placement ranking policy when all_hosts=true ('fit' or 'fast')"},
                "prefer_hosts": {"type": "array", "items": {"type": "string"}, "description": "Optional soft host preference order when all_hosts=true"},
                "no_gpu": {"type": "boolean", "description": "Evaluate placement ranking for CPU-only execution when all_hosts=true"},
                "gpus": {"type": "array", "items": {"type": "integer", "minimum": 0}, "minItems": 1, "description": "Evaluate placement ranking for specific GPU indices when all_hosts=true"},
                "session": {"type": "string", "description": "Optional session name to match saved cwd for relative probes"},
                "all_hosts": {"type": "boolean", "description": "Concurrently inspect live CPU/RAM/disk/GPU availability across all configured hosts (mutually exclusive with host)"},
                "config": {"type": "string", "description": "Optional path to hosts.toml"},
            },
            "additionalProperties": False,
        },
        "annotations": {"readOnlyHint": True, "destructiveHint": False, "idempotentHint": True, "openWorldHint": True},
    },
    {
        "name": "remote_sync",
        "description": "One-way manifest-tracked sync to a remote workspace with untracked size budget protection and verified ghost cleanup. Use dry_run=true to preview.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "repo": {"type": "string", "description": "Absolute path to the local project directory"},
                "host": {"type": "string", "description": "Optional host alias override"},
                "workspace": {"type": "string", "description": "Optional workspace ID override"},
                "dry_run": {"type": "boolean", "description": "Preview files, budget, and ghost cleanup without modifying remote"},
                "max_untracked_mib": {"type": "integer", "minimum": 0, "description": "Override untracked upload budget (MiB, 0=unlimited)"},
                "config": {"type": "string", "description": "Optional path to hosts.toml"},
            },
            "required": ["repo"],
            "additionalProperties": False,
        },
        "annotations": {"readOnlyHint": False, "destructiveHint": True, "idempotentHint": False, "openWorldHint": True},
    },
    {
        "name": "remote_push",
        "description": "Push an explicit local regular file or directory (including gitignored/external data bundles) to remote managed project shared/ (default) or workspace.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "repo": {"type": "string", "description": "Absolute path to local project dir"},
                "source": {"type": "string", "description": "Local source regular file or directory"},
                "dest": {"type": "string", "description": "Remote relative path under target root (required when source is outside repo)"},
                "host": {"type": "string", "description": "Optional host alias override"},
                "target": {"type": "string", "enum": ["shared", "workspace"], "description": "Remote target root (default shared)"},
                "workspace": {"type": "string", "description": "Optional workspace ID override when target=workspace"},
                "overwrite": {"type": "boolean", "description": "Replace existing different remote files (default false)"},
                "compress": {"type": "boolean", "description": "Enable rsync compression (default false)"},
                "dry_run": {"type": "boolean", "description": "Preview uploads, skips, and conflicts without mutating"},
                "config": {"type": "string", "description": "Optional path to hosts.toml"},
            },
            "required": ["repo", "source"],
            "additionalProperties": False,
        },
        "annotations": {"readOnlyHint": False, "destructiveHint": True, "idempotentHint": False, "openWorldHint": True},
    },
    {
        "name": "remote_transfer",
        "description": "Stream explicit project files/dirs from one configured host to another via local relay (no agent forwarding, SHA-256 verified).",
        "inputSchema": {
            "type": "object",
            "properties": {
                "repo": {"type": "string", "description": "Absolute path to local project dir"},
                "from_host": {"type": "string", "description": "Source host alias"},
                "to_host": {"type": "string", "description": "Destination host alias"},
                "paths": {"type": "array", "items": {"type": "string"}, "minItems": 1, "description": "Relative paths under target scope to transfer"},
                "scope": {"type": "string", "enum": ["workspace", "shared"], "description": "Project root scope (default workspace)"},
                "from_workspace": {"type": "string", "description": "Optional source workspace override when scope=workspace"},
                "to_workspace": {"type": "string", "description": "Optional destination workspace override when scope=workspace"},
                "overwrite": {"type": "boolean", "description": "Overwrite differing existing files on destination (default false; refused when destination has active runs)"},
                "dry_run": {"type": "boolean", "description": "Preview delta, skips, conflicts, and blocks"},
                "config": {"type": "string", "description": "Optional path to hosts.toml"},
            },
            "required": ["repo", "from_host", "to_host", "paths"],
            "additionalProperties": False,
        },
        "annotations": {"readOnlyHint": False, "destructiveHint": True, "idempotentHint": False, "openWorldHint": True},
    },
    {
        "name": "remote_exec",
        "description": "Sync local code (unless no_sync=true) and execute argv OR bash shell remotely; detaches cleanly if longer than wait. Managed project runs inject $REMOTE_RUN_WORKSPACE, $REMOTE_RUN_ARTIFACTS, and $REMOTE_RUN_SHARED (cross-worktree shared/ dir).",
        "inputSchema": {
            "type": "object",
            "properties": {
                "repo": {"type": "string", "description": "Absolute path to local project dir (required for project runs; omit with no_sync=true for ad-hoc host runs)"},
                "host": {"type": "string", "description": "Optional host alias override"},
                "workspace": {"type": "string", "description": "Optional workspace ID override (use a distinct name to isolate modified code while another run is active in the default workspace)"},
                "remote_dir": {"type": "string", "description": "Existing remote dir (only for ad-hoc runs without repo + no_sync=true; omit to run in <root>/adhoc)"},
                "argv": {"type": "array", "items": {"type": "string"}, "minItems": 1, "description": "Executable + arguments array (mutually exclusive with shell)"},
                "shell": {"type": "string", "minLength": 1, "description": "Explicit bash command string (mutually exclusive with argv)"},
                "no_sync": {"type": "boolean", "description": "Skip manifest upload before executing"},
                "session": {"type": "string", "description": "Opt-in persistent shell session name"},
                "wait": {"type": "number", "minimum": 0, "description": "Seconds to wait before detaching (0=async, default 15)"},
                "gpus": {"type": "array", "items": {"type": "integer", "minimum": 0}, "minItems": 1, "description": "Allocate NVIDIA GPU indices (use no_gpu=true for CPU)"},
                "no_gpu": {"type": "boolean", "description": "Force CPU execution without GPU locks (always set true for pure CPU jobs on GPU-bound repos)"},
                "paths": {"type": "array", "items": {"type": "string"}, "description": "Prepend remote or workspace-relative PATH directories"},
                "env_vars": {"type": "object", "additionalProperties": {"type": "string"}, "description": "Extra literal KEY=VALUE env vars"},
                "run_id": {"type": "string", "description": "Optional run ID for idempotent retries"},
                "tail_bytes": {"type": "integer", "minimum": 0, "description": "Max trailing log bytes to return (default 8192)"},
                "raw_log": {"type": "boolean", "description": "Disable carriage-return folding"},
                "max_untracked_mib": {"type": "integer", "minimum": 0, "description": "Override untracked upload budget (MiB)"},
                "if_busy": {"type": "string", "enum": ["queue", "fail"], "description": "GPU lock contention policy: 'queue' (default for explicit host) or 'fail' (default for auto_host=true)"},
                "timeout_sec": {"type": "number", "minimum": 0, "description": "Optional positive max remote child runtime in seconds after lock acquisition (SIGTERM -> SIGKILL)"},
                "auto_host": {"type": "boolean", "description": "Opt-in stateless pool placement across idle admissible hosts (mutually exclusive with host and run_id; hard-stops on unconfirmed submit)"},
                "require": _REQUIRE_SCHEMA,
                "policy": {"type": "string", "enum": ["fit", "fast"], "description": "Pool placement ranking with auto_host=true ('fit' default or 'fast')"},
                "prefer_hosts": {"type": "array", "items": {"type": "string"}, "description": "Soft host preference order with auto_host=true"},
                "config": {"type": "string", "description": "Optional path to hosts.toml"},
            },
            "oneOf": [
                {"required": ["argv"], "not": {"required": ["shell"]}},
                {"required": ["shell"], "not": {"required": ["argv"]}},
            ],
            "additionalProperties": False,
        },
        "annotations": {"readOnlyHint": False, "destructiveHint": True, "idempotentHint": False, "openWorldHint": True},
    },
    {
        "name": "remote_status",
        "description": "Inspect a remote run status and UTF-8-aligned log slice by run_id, or list recent runs when run_id is omitted.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "run_id": {"type": "string", "description": "Run ID to inspect (omit to list recent runs)"},
                "host": {"type": "string", "description": "Host alias from the submission receipt"},
                "repo": {"type": "string", "description": "Optional local project dir to infer host or filter listed runs"},
                "project": {"type": "string", "description": "Optional project_id filter when listing runs"},
                "wait": {"type": "number", "minimum": 0, "description": "Seconds to wait for terminal status (default 0; prefer <= 90s over MCP to avoid client call timeouts)"},
                "offset": {"type": "integer", "minimum": 0, "description": "Byte offset to read log from"},
                "tail_bytes": {"type": "integer", "minimum": 0, "description": "Max log bytes to return (default 8192)"},
                "raw_log": {"type": "boolean", "description": "Disable carriage-return folding"},
                "limit": {"type": "integer", "minimum": 1, "description": "Max recent runs to list (default 20)"},
                "config": {"type": "string", "description": "Optional path to hosts.toml"},
            },
            "additionalProperties": False,
        },
        "annotations": {"readOnlyHint": True, "destructiveHint": False, "idempotentHint": True, "openWorldHint": True},
    },
    {
        "name": "remote_cancel",
        "description": "Request cancellation of a running or queued remote job and return its last observed status.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "run_id": {"type": "string", "description": "Run ID to cancel"},
                "host": {"type": "string", "description": "Host alias from the submission receipt"},
                "repo": {"type": "string", "description": "Optional repo to infer bound host"},
                "grace_sec": {"type": "number", "minimum": 0, "maximum": 60, "description": "Seconds between SIGTERM and SIGKILL for graceful cleanup (default 1.5, max 60)"},
                "config": {"type": "string", "description": "Optional path to hosts.toml"},
            },
            "required": ["run_id"],
            "additionalProperties": False,
        },
        "annotations": {"readOnlyHint": False, "destructiveHint": True, "idempotentHint": True, "openWorldHint": True},
    },
    {
        "name": "remote_pull",
        "description": "Pull terminal run logs/artifacts/workspace paths, or project $REMOTE_RUN_SHARED paths (with or without run_id), atomically to a local directory.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "run_id": {"type": "string", "description": "Terminal run ID to pull from (optional when repo + shared_paths are provided to pull directly from project shared/)"},
                "destination": {"type": "string", "description": "Local destination directory (must not exist unless force=true)"},
                "host": {"type": "string", "description": "Host alias from the submission receipt"},
                "repo": {"type": "string", "description": "Optional repo to infer bound host"},
                "max_file_mib": {"type": "integer", "minimum": 0, "description": "Override recorded artifact size cap (MiB, 0=unlimited)"},
                "artifacts": {"type": "array", "items": {"type": "string"}, "description": "Exact artifact relative paths to pull (bypasses size/exclude filters)"},
                "paths": {"type": "array", "items": {"type": "string"}, "description": "Relative workspace paths pulled into <destination>/workspace/<path> (omit files already in $REMOTE_RUN_ARTIFACTS to avoid duplicate downloads)"},
                "shared_paths": {"type": "array", "items": {"type": "string"}, "description": "Relative paths inside project $REMOTE_RUN_SHARED pulled into <destination>/shared/<path> (works with or without run_id)"},
                "paths_only": {"type": "boolean", "description": "Pull only workspace paths and/or shared_paths"},
                "force": {"type": "boolean", "description": "Atomically merge into existing destination directory"},
                "config": {"type": "string", "description": "Optional path to hosts.toml"},
            },
            "required": ["destination"],
            "additionalProperties": False,
        },
        "annotations": {"readOnlyHint": False, "destructiveHint": True, "idempotentHint": False, "openWorldHint": True},
    },
    {
        "name": "remote_session",
        "description": "List or reset opt-in persistent shell sessions on a remote host.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "action": {"type": "string", "enum": ["list", "reset"], "description": "Session operation"},
                "name": {"type": "string", "description": "Session name (required for reset)"},
                "host": {"type": "string", "description": "Optional host alias override"},
                "repo": {"type": "string", "description": "Optional local project dir"},
                "workspace": {"type": "string", "description": "Optional workspace ID override"},
                "remote_dir": {"type": "string", "description": "Optional explicit remote dir"},
                "config": {"type": "string", "description": "Optional path to hosts.toml"},
            },
            "required": ["action"],
            "additionalProperties": False,
        },
        "annotations": {"readOnlyHint": False, "destructiveHint": True, "idempotentHint": True, "openWorldHint": True},
    },
    {
        "name": "remote_prune",
        "description": "Inspect (default dry-run) or remove old terminal run directories on a remote host, returning summary counts.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "host": {"type": "string", "description": "Optional host alias override"},
                "repo": {"type": "string", "description": "Optional repo to infer bound host"},
                "days": {"type": "number", "minimum": 0, "description": "Age threshold in days (default 14)"},
                "apply": {"type": "boolean", "description": "Actually delete eligible runs (default false = dry-run)"},
                "verbose": {"type": "boolean", "description": "Include full skipped_unmanaged list instead of 20-item sample"},
                "config": {"type": "string", "description": "Optional path to hosts.toml"},
            },
            "additionalProperties": False,
        },
        "annotations": {"readOnlyHint": False, "destructiveHint": True, "idempotentHint": False, "openWorldHint": True},
    },
]

TOOLS_BY_NAME = {t["name"]: t for t in TOOLS}


class RequestCancelled(Exception):
    pass


class RequestSlot:
    def __init__(self) -> None:
        self.cancelled = threading.Event()
        self.lock = threading.Lock()
        self.proc: subprocess.Popen | None = None

    def attach(self, proc: subprocess.Popen) -> None:
        with self.lock:
            self.proc = proc
            cancelled = self.cancelled.is_set()
        if cancelled:
            terminate_process(proc)

    def detach(self, proc: subprocess.Popen) -> None:
        with self.lock:
            if self.proc is proc:
                self.proc = None

    def cancel(self) -> None:
        with self.lock:
            self.cancelled.set()
            proc = self.proc
        if proc is not None:
            terminate_process(proc)


def terminate_process(proc: subprocess.Popen) -> None:
    if proc.poll() is not None:
        return
    try:
        os.killpg(proc.pid, signal.SIGTERM)
    except (ProcessLookupError, PermissionError, OSError):
        try:
            proc.terminate()
        except OSError:
            return
    deadline = time.monotonic() + 1.0
    while proc.poll() is None and time.monotonic() < deadline:
        time.sleep(0.05)
    if proc.poll() is None:
        try:
            os.killpg(proc.pid, signal.SIGKILL)
        except (ProcessLookupError, PermissionError, OSError):
            try:
                proc.kill()
            except OSError:
                pass


def send(msg: dict) -> None:
    with STDOUT_LOCK:
        sys.stdout.write(json.dumps(msg, ensure_ascii=False) + "\n")
        sys.stdout.flush()


def ok(req_id, result: dict) -> None:
    send({"jsonrpc": "2.0", "id": req_id, "result": result})


def err(req_id, code: int, message: str) -> None:
    send({"jsonrpc": "2.0", "id": req_id, "error": {"code": code, "message": message}})


def check_allowed_keys(args: dict, tool_name: str) -> None:
    if not isinstance(args, dict):
        raise ValueError("Tool arguments must be a JSON object")
    allowed = set(TOOLS_BY_NAME[tool_name]["inputSchema"]["properties"])
    unknown = set(args) - allowed
    if unknown:
        raise ValueError(f"Unknown argument(s) for {tool_name}: {', '.join(sorted(unknown))}")


def str_arg(args: dict, key: str, *, required: bool = False) -> str | None:
    if key not in args or args[key] is None:
        if required:
            raise ValueError(f"{key} is required")
        return None
    val = args[key]
    if not isinstance(val, str) or (required and not val):
        raise ValueError(f"{key} must be a non-empty string" if required else f"{key} must be a string")
    return val


def bool_arg(args: dict, key: str, default: bool = False) -> bool:
    if key not in args or args[key] is None:
        return default
    val = args[key]
    if not isinstance(val, bool):
        raise ValueError(f"{key} must be a boolean")
    return val


def int_arg(args: dict, key: str, *, minimum: int = 0) -> int | None:
    if key not in args or args[key] is None:
        return None
    val = args[key]
    if isinstance(val, bool) or not isinstance(val, int) or val < minimum:
        raise ValueError(f"{key} must be an integer >= {minimum}")
    return val


def num_arg(args: dict, key: str, default: float) -> float:
    if key not in args or args[key] is None:
        return default
    val = args[key]
    if isinstance(val, bool) or not isinstance(val, (int, float)) or not math.isfinite(val) or val < 0:
        raise ValueError(f"{key} must be a finite non-negative number")
    return float(val)


def str_list_arg(args: dict, key: str) -> list[str] | None:
    if key not in args or args[key] is None:
        return None
    val = args[key]
    if not isinstance(val, list) or not all(isinstance(x, str) for x in val):
        raise ValueError(f"{key} must be an array of strings")
    return list(val)


def int_list_arg(args: dict, key: str, *, non_empty: bool = False) -> list[int] | None:
    if key not in args or args[key] is None:
        return None
    val = args[key]
    if not isinstance(val, list) or not all(not isinstance(x, bool) and isinstance(x, int) and x >= 0 for x in val):
        raise ValueError(f"{key} must be an array of non-negative integers")
    if non_empty and not val:
        raise ValueError(f"{key} must be non-empty (use no_gpu=true or clear_gpus=true for CPU)")
    return list(val)


def env_map_arg(args: dict, key: str) -> dict[str, str] | None:
    if key not in args or args[key] is None:
        return None
    val = args[key]
    if not isinstance(val, dict) or not all(isinstance(k, str) and isinstance(v, str) for k, v in val.items()):
        raise ValueError(f"{key} must be an object mapping strings to strings")
    return dict(val)


def require_arg(args: dict) -> dict | None:
    if "require" not in args or args["require"] is None:
        return None
    return placement.normalize_requirements(args["require"])


def run_service_subprocess(op: str, params: dict, timeout: float = 180) -> tuple[int, str, str]:
    slot = getattr(REQUEST, "slot", None)
    if slot is not None and slot.cancelled.is_set():
        raise RequestCancelled("Request cancelled")
    payload = json.dumps({"op": op, "params": params}, ensure_ascii=False)
    proc = subprocess.Popen(
        [sys.executable, "-B", CLI, "_service_rpc"],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        text=True, start_new_session=True,
    )
    if slot is not None:
        slot.attach(proc)
    try:
        try:
            stdout, stderr = proc.communicate(input=payload, timeout=timeout)
        except subprocess.TimeoutExpired:
            terminate_process(proc)
            stdout, stderr = proc.communicate()
            raise RuntimeError(f"{op} timed out after {int(timeout)}s")
    finally:
        if slot is not None:
            slot.detach(proc)
    if slot is not None and slot.cancelled.is_set():
        raise RequestCancelled("Request cancelled")
    return proc.returncode, stdout.strip(), stderr.strip()


def translate_tool(name: str, args: dict) -> tuple[str, dict, float]:
    check_allowed_keys(args, name)
    timeout = 180.0
    if name == "remote_hosts":
        return "hosts", {"config": str_arg(args, "config")}, 30.0
    if name == "remote_host_probe":
        return "host_probe", {
            "target": str_arg(args, "target", required=True),
            "port": int_arg(args, "port", minimum=1),
            "root": str_arg(args, "root") or "",
            "paths": str_list_arg(args, "paths") or [],
            "config": str_arg(args, "config"),
        }, 60.0
    if name == "remote_host_upsert":
        return "host_upsert", {
            "name": str_arg(args, "name", required=True),
            "ssh": str_arg(args, "ssh") or "",
            "port": int_arg(args, "port", minimum=1),
            "clear_port": bool_arg(args, "clear_port"),
            "root": str_arg(args, "root") or "",
            "gpus": int_list_arg(args, "gpus", non_empty=True),
            "clear_gpus": bool_arg(args, "clear_gpus"),
            "locks_dir": str_arg(args, "locks_dir") or "",
            "clear_locks_dir": bool_arg(args, "clear_locks_dir"),
            "note": str_arg(args, "note"),
            "paths": str_list_arg(args, "paths"),
            "add_paths": str_list_arg(args, "add_paths") or [],
            "remove_paths": str_list_arg(args, "remove_paths") or [],
            "env_vars": env_map_arg(args, "env_vars"),
            "unset_env": str_list_arg(args, "unset_env") or [],
            "default": bool_arg(args, "default"),
            "replace": bool_arg(args, "replace"),
            "config": str_arg(args, "config"),
        }, 30.0
    if name == "remote_bind":
        return "bind", {
            "repo": str_arg(args, "repo", required=True),
            "scope": str_arg(args, "scope") or "checkout",
            "host": str_arg(args, "host") or "",
            "workspace": str_arg(args, "workspace") or "",
            "gpus": int_list_arg(args, "gpus", non_empty=True),
            "clear_gpus": bool_arg(args, "clear_gpus"),
            "note": str_arg(args, "note"),
            "paths": str_list_arg(args, "paths"),
            "add_paths": str_list_arg(args, "add_paths") or [],
            "remove_paths": str_list_arg(args, "remove_paths") or [],
            "env_vars": env_map_arg(args, "env_vars"),
            "unset_env": str_list_arg(args, "unset_env") or [],
            "default": bool_arg(args, "default"),
            "replace": bool_arg(args, "replace"),
            "config": str_arg(args, "config"),
        }, 30.0
    if name == "remote_unbind":
        return "unbind", {
            "repo": str_arg(args, "repo", required=True),
            "scope": str_arg(args, "scope") or "checkout",
            "host": str_arg(args, "host") or "",
        }, 30.0
    if name == "remote_config":
        return "config", {
            "repo": str_arg(args, "repo"),
            "host": str_arg(args, "host"),
            "workspace": str_arg(args, "workspace") or "",
            "gpus": int_list_arg(args, "gpus", non_empty=True),
            "no_gpu": bool_arg(args, "no_gpu"),
            "paths": str_list_arg(args, "paths") or [],
            "env_vars": env_map_arg(args, "env_vars"),
            "max_untracked_mib": int_arg(args, "max_untracked_mib"),
            "config": str_arg(args, "config"),
        }, 30.0
    if name == "remote_doctor":
        return "doctor", {
            "repo": str_arg(args, "repo"),
            "host": str_arg(args, "host"),
            "workspace": str_arg(args, "workspace") or "",
            "paths": str_list_arg(args, "paths") or [],
            "check_cmds": str_list_arg(args, "check_cmds") or [],
            "check_paths": str_list_arg(args, "check_paths") or [],
            "require": require_arg(args),
            "policy": str_arg(args, "policy") or "fit",
            "prefer_hosts": str_list_arg(args, "prefer_hosts") or [],
            "no_gpu": bool_arg(args, "no_gpu"),
            "gpus": int_list_arg(args, "gpus", non_empty=True),
            "session": str_arg(args, "session") or "",
            "all_hosts": bool_arg(args, "all_hosts"),
            "config": str_arg(args, "config"),
        }, 90.0
    if name == "remote_sync":
        return "sync", {
            "repo": str_arg(args, "repo", required=True),
            "host": str_arg(args, "host"),
            "workspace": str_arg(args, "workspace") or "",
            "dry_run": bool_arg(args, "dry_run"),
            "max_untracked_mib": int_arg(args, "max_untracked_mib"),
            "config": str_arg(args, "config"),
        }, 300.0
    if name == "remote_push":
        return "push", {
            "repo": str_arg(args, "repo", required=True),
            "source": str_arg(args, "source", required=True),
            "dest": str_arg(args, "dest") or "",
            "host": str_arg(args, "host"),
            "target": str_arg(args, "target") or "shared",
            "workspace": str_arg(args, "workspace") or "",
            "overwrite": bool_arg(args, "overwrite"),
            "compress": bool_arg(args, "compress"),
            "dry_run": bool_arg(args, "dry_run"),
            "config": str_arg(args, "config"),
            "emit_progress": False,
        }, 600.0
    if name == "remote_transfer":
        paths = str_list_arg(args, "paths")
        if not paths:
            raise ValueError("remote_transfer requires non-empty 'paths'")
        return "transfer", {
            "from_host": str_arg(args, "from_host", required=True),
            "to_host": str_arg(args, "to_host", required=True),
            "paths": paths,
            "repo": str_arg(args, "repo", required=True),
            "scope": str_arg(args, "scope") or "workspace",
            "from_workspace": str_arg(args, "from_workspace") or "",
            "to_workspace": str_arg(args, "to_workspace") or "",
            "overwrite": bool_arg(args, "overwrite"),
            "dry_run": bool_arg(args, "dry_run"),
            "config": str_arg(args, "config"),
            "emit_progress": False,
        }, 600.0
    if name == "remote_exec":
        repo = str_arg(args, "repo")
        no_sync = bool_arg(args, "no_sync")
        no_project = repo is None
        if no_project and not no_sync:
            raise ValueError("remote_exec requires 'repo' when no_sync is false; pass no_sync=true for ad-hoc runs")
        # Reject explicit null or simultaneous key presence (matches JSON Schema `oneOf`).
        has_argv_key = "argv" in args
        has_shell_key = "shell" in args
        if has_argv_key and has_shell_key:
            raise ValueError("Provide either 'argv' OR 'shell', never both")
        if not has_argv_key and not has_shell_key:
            raise ValueError("Provide either non-empty 'argv' or non-empty 'shell'")
        argv = str_list_arg(args, "argv") if has_argv_key else None
        shell = str_arg(args, "shell", required=True) if has_shell_key else None
        if has_argv_key and not argv:
            raise ValueError("argv must be a non-empty array of strings")
        shell_str = shell or ""
        wait = num_arg(args, "wait", 15.0)
        timeout = max(300.0, wait + 180.0)
        timeout_sec = None
        if "timeout_sec" in args and args["timeout_sec"] is not None:
            timeout_sec = num_arg(args, "timeout_sec", 0.0)
            if timeout_sec <= 0:
                raise ValueError("timeout_sec must be > 0")
        return "exec", {
            "repo": repo,
            "host": str_arg(args, "host"),
            "workspace": str_arg(args, "workspace") or "",
            "remote_dir": str_arg(args, "remote_dir") or "",
            "argv": argv,
            "shell": shell_str,
            "no_sync": no_sync,
            "no_project": no_project,
            "session": str_arg(args, "session") or "",
            "wait": wait,
            "gpus": int_list_arg(args, "gpus", non_empty=True),
            "no_gpu": bool_arg(args, "no_gpu"),
            "paths": str_list_arg(args, "paths") or [],
            "env_vars": env_map_arg(args, "env_vars"),
            "run_id": str_arg(args, "run_id") or "",
            "tail_bytes": int_arg(args, "tail_bytes") if "tail_bytes" in args else 8192,
            "raw_log": bool_arg(args, "raw_log"),
            "max_untracked_mib": int_arg(args, "max_untracked_mib"),
            "if_busy": str_arg(args, "if_busy"),
            "timeout_sec": timeout_sec,
            "auto_host": bool_arg(args, "auto_host"),
            "require": require_arg(args),
            "policy": str_arg(args, "policy") or "fit",
            "prefer_hosts": str_list_arg(args, "prefer_hosts") or [],
            "config": str_arg(args, "config"),
            "emit_banner": False,
        }, timeout
    if name == "remote_status":
        wait = num_arg(args, "wait", 0.0)
        return "status", {
            "run_id": str_arg(args, "run_id"),
            "host": str_arg(args, "host"),
            "repo": str_arg(args, "repo"),
            "project": str_arg(args, "project") or "",
            "wait": wait,
            "offset": int_arg(args, "offset"),
            "tail_bytes": int_arg(args, "tail_bytes") if "tail_bytes" in args else 8192,
            "raw_log": bool_arg(args, "raw_log"),
            "limit": int_arg(args, "limit", minimum=1) if "limit" in args else 20,
            "config": str_arg(args, "config"),
        }, max(90.0, wait + 60.0)
    if name == "remote_cancel":
        grace_sec = num_arg(args, "grace_sec", 1.5)
        if grace_sec > 60.0:
            raise ValueError("grace_sec must be between 0 and 60")
        return "cancel", {
            "run_id": str_arg(args, "run_id", required=True),
            "host": str_arg(args, "host"),
            "repo": str_arg(args, "repo"),
            "grace_sec": grace_sec,
            "config": str_arg(args, "config"),
        }, max(60.0, grace_sec + 45.0)
    if name == "remote_pull":
        run_id = str_arg(args, "run_id")
        shared_paths = str_list_arg(args, "shared_paths") or []
        if not run_id and not shared_paths:
            raise ValueError("remote_pull requires run_id (or repo + shared_paths)")
        return "pull", {
            "run_id": run_id,
            "destination": str_arg(args, "destination", required=True),
            "host": str_arg(args, "host"),
            "repo": str_arg(args, "repo"),
            "max_file_mib": int_arg(args, "max_file_mib"),
            "artifacts": str_list_arg(args, "artifacts") or [],
            "paths": str_list_arg(args, "paths") or [],
            "shared_paths": shared_paths,
            "paths_only": bool_arg(args, "paths_only"),
            "force": bool_arg(args, "force"),
            "config": str_arg(args, "config"),
        }, 600.0
    if name == "remote_session":
        action = str_arg(args, "action", required=True)
        if action not in ("list", "reset"):
            raise ValueError("action must be 'list' or 'reset'")
        return "session", {
            "action": action,
            "name": str_arg(args, "name", required=(action == "reset")) or "",
            "host": str_arg(args, "host"),
            "repo": str_arg(args, "repo"),
            "workspace": str_arg(args, "workspace") or "",
            "remote_dir": str_arg(args, "remote_dir") or "",
            "config": str_arg(args, "config"),
        }, 60.0
    if name == "remote_prune":
        return "prune", {
            "host": str_arg(args, "host"),
            "repo": str_arg(args, "repo"),
            "days": num_arg(args, "days", 14.0),
            "apply": bool_arg(args, "apply"),
            "verbose": bool_arg(args, "verbose"),
            "config": str_arg(args, "config"),
        }, 120.0
    raise KeyError(f"Unknown tool: {name}")


def call_tool(name: str, args: dict) -> dict:
    op, params, timeout = translate_tool(name, args)
    rc, stdout, stderr = run_service_subprocess(op, params, timeout=timeout)
    if rc in (0, 2) and stdout:
        try:
            parsed = json.loads(stdout)
            return {
                "content": [{"type": "text", "text": json.dumps(parsed, ensure_ascii=False, separators=(",", ":"))}],
                "structuredContent": parsed,
                "isError": rc == 2,
            }
        except json.JSONDecodeError:
            pass
    msg = stderr or stdout or f"{op} failed with exit code {rc}"
    return {"content": [{"type": "text", "text": msg}], "isError": True}


def handle_tool_call(req_id, params: dict, slot: RequestSlot, inflight: dict, lock: threading.Lock) -> None:
    REQUEST.slot = slot
    try:
        name = params.get("name")
        if not isinstance(name, str) or name not in TOOLS_BY_NAME:
            err(req_id, -32602, f"Unknown tool: {name!r}")
            return
        result = call_tool(name, params.get("arguments") or {})
        if not slot.cancelled.is_set():
            ok(req_id, result)
    except RequestCancelled:
        pass
    except (ValueError, KeyError) as exc:
        if not slot.cancelled.is_set():
            ok(req_id, {"content": [{"type": "text", "text": str(exc)}], "isError": True})
    except Exception as exc:
        if not slot.cancelled.is_set():
            ok(req_id, {"content": [{"type": "text", "text": f"remote-run MCP error: {exc}"}], "isError": True})
    finally:
        REQUEST.slot = None
        with lock:
            if inflight.get(req_id) is slot:
                inflight.pop(req_id, None)


def _read_bounded_line(stream) -> tuple[bytes | None, bool]:
    """Read one newline-delimited message bounded by MAX_REQUEST_BYTES without unbounded buffering."""
    chunk = stream.readline(MAX_REQUEST_BYTES + 1)
    if not chunk:
        return None, False
    if len(chunk) > MAX_REQUEST_BYTES and not chunk.endswith(b"\n"):
        # Drain the remainder of the oversized line without holding it in memory.
        while True:
            extra = stream.readline(65536)
            if not extra or extra.endswith(b"\n"):
                break
        return b"", True
    return chunk, len(chunk) > MAX_REQUEST_BYTES


def main() -> None:
    general_pool = ThreadPoolExecutor(max_workers=8)
    control_pool = ThreadPoolExecutor(max_workers=4)
    cancel_pool = ThreadPoolExecutor(max_workers=4)
    inflight: dict = {}
    inflight_lock = threading.Lock()
    interrupted = False
    stdin_bin = sys.stdin.buffer
    try:
        while True:
            raw_bytes, oversized = _read_bounded_line(stdin_bin)
            if raw_bytes is None:
                break
            if oversized:
                err(None, -32600, "Request too large")
                continue
            try:
                line = raw_bytes.decode("utf-8").strip()
            except UnicodeDecodeError as exc:
                err(None, -32700, f"Invalid UTF-8: {exc}")
                continue
            if not line:
                continue
            try:
                msg = json.loads(line)
            except json.JSONDecodeError as exc:
                err(None, -32700, f"Parse error: {exc}")
                continue
            if not isinstance(msg, dict):
                err(None, -32600, "Invalid Request")
                continue
            method = msg.get("method")
            req_id = msg.get("id")
            params = msg.get("params") if isinstance(msg.get("params"), dict) else {}

            if method == "notifications/initialized":
                continue
            if method == "notifications/cancelled":
                cancel_id = params.get("requestId")
                if isinstance(cancel_id, (str, int)) and not isinstance(cancel_id, bool):
                    with inflight_lock:
                        slot = inflight.get(cancel_id)
                    if slot is not None:
                        # Mark cancelled immediately and terminate subprocess asynchronously so stdin loop never blocks.
                        slot.cancelled.set()
                        cancel_pool.submit(slot.cancel)
                continue
            if method == "initialize":
                if not isinstance(req_id, (str, int)) or isinstance(req_id, bool):
                    err(None, -32600, "initialize requires a string or integer id")
                    continue
                req_ver = params.get("protocolVersion")
                proto = req_ver if req_ver in SUPPORTED_PROTOCOLS else SUPPORTED_PROTOCOLS[0]
                ok(req_id, {
                    "protocolVersion": proto,
                    "capabilities": {"tools": {"listChanged": False}},
                    "serverInfo": {"name": "remote-run", "version": __version__},
                })
                continue
            if method == "ping":
                if not isinstance(req_id, (str, int)) or isinstance(req_id, bool):
                    err(None, -32600, "ping requires a string or integer id")
                    continue
                ok(req_id, {})
                continue
            if method == "tools/list":
                if not isinstance(req_id, (str, int)) or isinstance(req_id, bool):
                    err(None, -32600, "tools/list requires a string or integer id")
                    continue
                ok(req_id, {"tools": TOOLS})
                continue
            if method == "tools/call":
                if not isinstance(req_id, (str, int)) or isinstance(req_id, bool):
                    err(None, -32600, "tools/call requires a string or integer id")
                    continue
                if "arguments" in params and not isinstance(params["arguments"], dict):
                    err(req_id, -32602, "tools/call arguments must be a JSON object")
                    continue
                tool_name = params.get("name")
                if not isinstance(tool_name, str) or tool_name not in TOOLS_BY_NAME:
                    err(req_id, -32602, f"Unknown tool: {tool_name!r}")
                    continue
                with inflight_lock:
                    if req_id in inflight:
                        err(req_id, -32600, f"Duplicate in-flight request id: {req_id!r}")
                        continue
                    if len(inflight) >= MAX_PENDING:
                        err(req_id, -32000, "Too many concurrent requests")
                        continue
                    slot = RequestSlot()
                    inflight[req_id] = slot
                pool = control_pool if tool_name in CONTROL_TOOLS else general_pool
                pool.submit(handle_tool_call, req_id, params, slot, inflight, inflight_lock)
                continue
            if req_id is not None:
                err(req_id, -32601, f"Method not found: {method}")
    except KeyboardInterrupt:
        interrupted = True
    finally:
        if interrupted:
            with inflight_lock:
                slots = list(inflight.values())
            for slot in slots:
                slot.cancel()
            general_pool.shutdown(wait=True, cancel_futures=True)
            control_pool.shutdown(wait=True, cancel_futures=True)
            cancel_pool.shutdown(wait=True, cancel_futures=True)
        else:
            general_pool.shutdown(wait=True)
            control_pool.shutdown(wait=True)
            cancel_pool.shutdown(wait=True)


if __name__ == "__main__":
    main()
