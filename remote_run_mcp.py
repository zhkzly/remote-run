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

from remote_run_local import __version__

CLI = str(Path(__file__).resolve().parent / "remote_run.py")
SUPPORTED_PROTOCOLS = ("2025-06-18", "2024-11-05")
STDOUT_LOCK = threading.Lock()
CONTROL_TOOLS = {"remote_hosts", "remote_cancel"}
MAX_PENDING = 32
MAX_REQUEST_BYTES = 1024 * 1024
MAX_SHELL_COMMAND_BYTES = 64 * 1024
REQUEST = threading.local()

TOOLS = [
    {
        "name": "remote_hosts",
        "description": "List configured hosts (`configured=false` if none).",
        "inputSchema": {
            "type": "object",
            "properties": {"config": {"type": "string", "description": "hosts.toml"}},
            "additionalProperties": False,
        },
        "annotations": {"readOnlyHint": True, "destructiveHint": False, "idempotentHint": True, "openWorldHint": False},
    },
    {
        "name": "remote_host_probe",
        "description": "Read-only SSH probe (shell tier, tools, resources, Windows).",
        "inputSchema": {
            "type": "object",
            "properties": {
                "target": {"type": "string", "description": "SSH alias or user@host"},
                "port": {"type": "integer", "minimum": 1, "maximum": 65535, "description": "SSH port"},
                "root": {"type": "string", "description": "Candidate remote root"},
                "paths": {"type": "array", "items": {"type": "string"}, "description": "Extra PATHs"},
                "ssh_mux": {"type": "string", "enum": ["managed", "config", "off"], "description": "SSH mux policy (def: matched host/managed)"},
                "config": {"type": "string", "description": "hosts.toml"},
            },
            "required": ["target"],
            "additionalProperties": False,
        },
        "annotations": {"readOnlyHint": True, "destructiveHint": False, "idempotentHint": True, "openWorldHint": True},
    },
    {
        "name": "remote_host_upsert",
        "description": "Create/update host in hosts.toml.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "name": {"type": "string", "description": "Host alias"},
                "ssh": {"type": "string", "description": "SSH target (req on create)"},
                "port": {"type": "integer", "minimum": 1, "maximum": 65535},
                "clear_port": {"type": "boolean"},
                "root": {"type": "string", "description": "Remote state root"},
                "gpus": {"type": "array", "items": {"type": "integer", "minimum": 0}, "minItems": 1, "description": "GPU indices"},
                "clear_gpus": {"type": "boolean"},
                "locks_dir": {"type": "string", "description": "GPU locks dir"},
                "clear_locks_dir": {"type": "boolean"},
                "note": {"type": "string", "description": "Machine note"},
                "paths": {"type": "array", "items": {"type": "string"}, "description": "Replace PATH"},
                "add_paths": {"type": "array", "items": {"type": "string"}, "description": "Append PATH"},
                "remove_paths": {"type": "array", "items": {"type": "string"}, "description": "Remove PATH"},
                "env_vars": {"type": "object", "additionalProperties": {"type": "string"}, "description": "Non-secret env"},
                "unset_env": {"type": "array", "items": {"type": "string"}},
                "default": {"type": "boolean"},
                "replace": {"type": "boolean"},
                "ssh_mux": {"type": "string", "enum": ["managed", "config", "off"], "description": "SSH mux policy"},
                "shell": {"type": "string", "enum": ["auto", "bash", "sh"], "description": "Shell policy"},
                "config": {"type": "string"},
            },
            "required": ["name"],
            "additionalProperties": False,
        },
        "annotations": {"readOnlyHint": False, "destructiveHint": False, "idempotentHint": True, "openWorldHint": False},
    },
    {
        "name": "remote_bind",
        "description": "Bind repo/worktree to host XDG slots.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "repo": {"type": "string", "description": "Repo abs path"},
                "scope": {"type": "string", "enum": ["checkout", "repo"], "description": "Default 'checkout'"},
                "host": {"type": "string"},
                "workspace": {"type": "string", "description": "Workspace ID (checkout only)"},
                "gpus": {"type": "array", "items": {"type": "integer", "minimum": 0}, "minItems": 1},
                "clear_gpus": {"type": "boolean"},
                "note": {"type": "string", "description": "Project env/data note"},
                "paths": {"type": "array", "items": {"type": "string"}, "description": "Replace PATH"},
                "add_paths": {"type": "array", "items": {"type": "string"}, "description": "Append PATH"},
                "remove_paths": {"type": "array", "items": {"type": "string"}, "description": "Remove PATH"},
                "env_vars": {"type": "object", "additionalProperties": {"type": "string"}, "description": "Non-secret env"},
                "unset_env": {"type": "array", "items": {"type": "string"}},
                "default": {"type": "boolean"},
                "replace": {"type": "boolean"},
                "config": {"type": "string"},
            },
            "required": ["repo"],
            "additionalProperties": False,
        },
        "annotations": {"readOnlyHint": False, "destructiveHint": False, "idempotentHint": True, "openWorldHint": False},
    },
    {
        "name": "remote_unbind",
        "description": "Remove XDG binding or single host slot.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "repo": {"type": "string", "description": "Repo abs path"},
                "scope": {"type": "string", "enum": ["checkout", "repo"], "description": "Default 'checkout'"},
                "host": {"type": "string"},
            },
            "required": ["repo"],
            "additionalProperties": False,
        },
        "annotations": {"readOnlyHint": False, "destructiveHint": True, "idempotentHint": True, "openWorldHint": False},
    },
    {
        "name": "remote_config",
        "description": "Show merged config, bindings, PATHs, env_keys, GPUs.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "repo": {"type": "string", "description": "Repo abs path"},
                "host": {"type": "string"},
                "workspace": {"type": "string"},
                "gpus": {"type": "array", "items": {"type": "integer", "minimum": 0}, "minItems": 1},
                "no_gpu": {"type": "boolean"},
                "paths": {"type": "array", "items": {"type": "string"}},
                "env_vars": {"type": "object", "additionalProperties": {"type": "string"}},
                "max_untracked_mib": {"type": "integer", "minimum": 0},
                "config": {"type": "string"},
            },
            "additionalProperties": False,
        },
        "annotations": {"readOnlyHint": True, "destructiveHint": False, "idempotentHint": True, "openWorldHint": False},
    },
    {
        "name": "remote_doctor",
        "description": "Read-only SSH/tools/checks/resources/GPU doctor (`all_hosts` fleet; shell hosts -> shell_ready).",
        "inputSchema": {
            "type": "object",
            "properties": {
                "repo": {"type": "string", "description": "Repo abs path"},
                "host": {"type": "string", "description": "Host alias"},
                "workspace": {"type": "string", "description": "Workspace ID"},
                "paths": {"type": "array", "items": {"type": "string"}, "description": "Extra PATHs"},
                "check_cmds": {"type": "array", "items": {"type": "string"}, "description": "Executables to verify"},
                "check_paths": {"type": "array", "items": {"type": "string"}, "description": "shared:, workspace:, env:, /..., ~/..."},
                "session": {"type": "string", "description": "Session (saved cwd)"},
                "all_hosts": {"type": "boolean", "description": "Probe all hosts"},
                "config": {"type": "string", "description": "hosts.toml"},
            },
            "additionalProperties": False,
        },
        "annotations": {"readOnlyHint": True, "destructiveHint": False, "idempotentHint": True, "openWorldHint": True},
    },
    {
        "name": "remote_sync",
        "description": "Manifest sync to workspace with budget/cleanup.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "repo": {"type": "string", "description": "Repo abs path"},
                "host": {"type": "string", "description": "Host alias"},
                "workspace": {"type": "string", "description": "Workspace ID"},
                "dry_run": {"type": "boolean", "description": "Preview only"},
                "max_untracked_mib": {"type": "integer", "minimum": 0, "description": "Untracked MiB cap"},
                "config": {"type": "string", "description": "hosts.toml"},
            },
            "required": ["repo"],
            "additionalProperties": False,
        },
        "annotations": {"readOnlyHint": False, "destructiveHint": True, "idempotentHint": False, "openWorldHint": True},
    },
    {
        "name": "remote_push",
        "description": "Push file/dir to shared/ or workspace.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "repo": {"type": "string", "description": "Repo abs path"},
                "source": {"type": "string", "description": "Local file/dir"},
                "dest": {"type": "string", "description": "Remote rel path (req if external)"},
                "host": {"type": "string", "description": "Host alias"},
                "target": {"type": "string", "enum": ["shared", "workspace"], "description": "Default 'shared' (workspace blocked if active)"},
                "workspace": {"type": "string", "description": "Workspace ID"},
                "overwrite": {"type": "boolean", "description": "Replace existing (blocked if active)"},
                "compress": {"type": "boolean", "description": "Rsync compression"},
                "dry_run": {"type": "boolean", "description": "Preview only"},
                "config": {"type": "string", "description": "hosts.toml"},
            },
            "required": ["repo", "source"],
            "additionalProperties": False,
        },
        "annotations": {"readOnlyHint": False, "destructiveHint": True, "idempotentHint": False, "openWorldHint": True},
    },
    {
        "name": "remote_transfer",
        "description": "Host-to-host relay (SHA-256 checks).",
        "inputSchema": {
            "type": "object",
            "properties": {
                "repo": {"type": "string", "description": "Repo abs path"},
                "from_host": {"type": "string", "description": "Source host"},
                "to_host": {"type": "string", "description": "Dest host"},
                "paths": {"type": "array", "items": {"type": "string"}, "minItems": 1, "description": "Relative paths"},
                "scope": {"type": "string", "enum": ["workspace", "shared"], "description": "Default 'workspace'"},
                "from_workspace": {"type": "string", "description": "Source workspace ID"},
                "to_workspace": {"type": "string", "description": "Dest workspace ID"},
                "overwrite": {"type": "boolean", "description": "Replace differing (blocked if active)"},
                "dry_run": {"type": "boolean", "description": "Preview only"},
                "config": {"type": "string", "description": "hosts.toml"},
            },
            "required": ["repo", "from_host", "to_host", "paths"],
            "additionalProperties": False,
        },
        "annotations": {"readOnlyHint": False, "destructiveHint": True, "idempotentHint": False, "openWorldHint": True},
    },
    {
        "name": "remote_exec",
        "description": "Run argv xor shell (isError=true if failed); injects $REMOTE_RUN_SHARED.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "repo": {"type": "string", "description": "Repo abs path (omit for ad-hoc)"},
                "host": {"type": "string", "description": "Host alias"},
                "workspace": {"type": "string", "description": "Workspace ID"},
                "remote_dir": {"type": "string", "description": "Remote dir (ad-hoc only)"},
                "argv": {"type": "array", "items": {"type": "string"}, "minItems": 1, "description": "Argv (xor shell)"},
                "shell": {"type": "string", "minLength": 1, "description": "Bash cmd (xor argv)"},
                "no_sync": {"type": "boolean", "description": "Skip sync"},
                "session": {"type": "string", "description": "Session name"},
                "wait": {"type": "number", "minimum": 0, "description": "Wait sec (0=async, def 15)"},
                "gpus": {"type": "array", "items": {"type": "integer", "minimum": 0}, "minItems": 1, "description": "GPU indices"},
                "no_gpu": {"type": "boolean", "description": "Force CPU"},
                "paths": {"type": "array", "items": {"type": "string"}, "description": "Extra PATHs"},
                "env_vars": {"type": "object", "additionalProperties": {"type": "string"}, "description": "Literal env vars"},
                "run_id": {"type": "string", "description": "Retry run_id"},
                "tail_bytes": {"type": "integer", "minimum": 0, "description": "Tail log bytes (def 8192)"},
                "raw_log": {"type": "boolean", "description": "Keep CR bytes"},
                "max_untracked_mib": {"type": "integer", "minimum": 0, "description": "Untracked MiB cap"},
                "if_busy": {"type": "string", "enum": ["queue", "fail"], "description": "Busy policy: 'queue' (def) or 'fail'"},
                "timeout_sec": {"type": "number", "exclusiveMinimum": 0, "description": "Max run seconds after lock"},
                "config": {"type": "string", "description": "hosts.toml"},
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
        "name": "remote_shell",
        "description": "Direct host-shell (no sync/worker); isError=false when completed, true on failures.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "command": {"type": "string", "minLength": 1, "maxLength": 65536, "description": "Shell command to evaluate (<=64 KiB)"},
                "host": {"type": "string", "description": "Host alias"},
                "session": {"type": "string", "description": "Session name"},
                "cwd": {"type": "string", "description": "Remote cwd (not managed root)"},
                "timeout_sec": {"type": "number", "exclusiveMinimum": 0, "description": "Seconds (def 60)"},
                "max_output_bytes": {"type": "integer", "minimum": 256, "maximum": 262144, "description": "Bytes/stream (def 32768)"},
                "env_vars": {"type": "object", "additionalProperties": {"type": "string"}, "description": "Per-call env vars"},
                "config": {"type": "string", "description": "hosts.toml"},
            },
            "required": ["command"],
            "additionalProperties": False,
        },
        "annotations": {"readOnlyHint": False, "destructiveHint": True, "idempotentHint": False, "openWorldHint": True},
    },
    {
        "name": "remote_status",
        "description": "Inspect run status/log or list runs.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "run_id": {"type": "string", "description": "Run ID (omit to list)"},
                "host": {"type": "string", "description": "Host alias (inferred if omitted)"},
                "repo": {"type": "string", "description": "Repo for host/filter"},
                "project": {"type": "string", "description": "project_id filter"},
                "wait": {"type": "number", "minimum": 0, "description": "Wait sec (<=90 over MCP)"},
                "offset": {"type": "integer", "minimum": 0, "description": "Log byte offset"},
                "tail_bytes": {"type": "integer", "minimum": 0, "description": "Max log bytes (def 8192)"},
                "raw_log": {"type": "boolean", "description": "Keep CR bytes"},
                "log_grep": {"type": "string", "description": "Regex include filter (tail)"},
                "log_exclude": {"type": "string", "description": "Regex exclude filter (tail)"},
                "limit": {"type": "integer", "minimum": 1, "description": "Max listed (def 20)"},
                "config": {"type": "string", "description": "hosts.toml"},
            },
            "additionalProperties": False,
        },
        "annotations": {"readOnlyHint": True, "destructiveHint": False, "idempotentHint": True, "openWorldHint": True},
    },
    {
        "name": "remote_cancel",
        "description": "Cancel a running or queued job.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "run_id": {"type": "string", "description": "Run ID"},
                "host": {"type": "string", "description": "Host alias (inferred if omitted)"},
                "repo": {"type": "string", "description": "Repo for host lookup"},
                "grace_sec": {"type": "number", "minimum": 0, "maximum": 60, "description": "TERM->KILL sec (def 1.5, max 60)"},
                "config": {"type": "string", "description": "hosts.toml"},
            },
            "required": ["run_id"],
            "additionalProperties": False,
        },
        "annotations": {"readOnlyHint": False, "destructiveHint": True, "idempotentHint": True, "openWorldHint": True},
    },
    {
        "name": "remote_pull",
        "description": "Pull outputs/shared paths to local dir.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "run_id": {"type": "string", "description": "Run ID (opt w/ repo+shared_paths)"},
                "destination": {"type": "string", "description": "Local dest (new unless force)"},
                "host": {"type": "string", "description": "Host alias (inferred if omitted)"},
                "repo": {"type": "string", "description": "Repo abs path (req without run_id)"},
                "max_file_mib": {"type": "integer", "minimum": 0, "description": "Artifact MiB cap"},
                "artifacts": {"type": "array", "items": {"type": "string"}, "description": "Exact artifact paths"},
                "paths": {"type": "array", "items": {"type": "string"}, "description": "Workspace paths -> DEST/workspace/"},
                "shared_paths": {"type": "array", "items": {"type": "string"}, "description": "shared/ paths -> DEST/shared/"},
                "paths_only": {"type": "boolean", "description": "Skip logs/artifacts"},
                "force": {"type": "boolean", "description": "Merge into existing dest"},
                "config": {"type": "string", "description": "hosts.toml"},
            },
            "required": ["destination"],
            "additionalProperties": False,
        },
        "annotations": {"readOnlyHint": False, "destructiveHint": True, "idempotentHint": False, "openWorldHint": True},
    },
    {
        "name": "remote_session",
        "description": "List/reset sessions (worker or shell).",
        "inputSchema": {
            "type": "object",
            "properties": {
                "action": {"type": "string", "enum": ["list", "reset"], "description": "Operation"},
                "name": {"type": "string", "description": "Session name (req for reset)"},
                "host": {"type": "string", "description": "Host alias"},
                "repo": {"type": "string", "description": "Local repo"},
                "workspace": {"type": "string", "description": "Workspace ID"},
                "remote_dir": {"type": "string", "description": "Remote dir"},
                "scope": {"type": "string", "enum": ["worker", "shell"], "description": "worker or shell (default worker)"},
                "config": {"type": "string", "description": "hosts.toml"},
            },
            "required": ["action"],
            "additionalProperties": False,
        },
        "annotations": {"readOnlyHint": False, "destructiveHint": True, "idempotentHint": True, "openWorldHint": True},
    },
    {
        "name": "remote_prune",
        "description": "Dry-run or delete old run dirs.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "host": {"type": "string", "description": "Host alias"},
                "repo": {"type": "string", "description": "Local repo"},
                "days": {"type": "number", "minimum": 0, "description": "Age days (def 14)"},
                "apply": {"type": "boolean", "description": "Actually delete (def false)"},
                "verbose": {"type": "boolean", "description": "Full skipped list"},
                "config": {"type": "string", "description": "hosts.toml"},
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


def enum_arg(
    args: dict,
    key: str,
    allowed: tuple[str, ...],
    default: str | None = None,
    *,
    required: bool = False,
) -> str | None:
    if key not in args or args[key] is None:
        if required:
            raise ValueError(f"{key} is required")
        return default
    val = args[key]
    if not isinstance(val, str) or val not in allowed:
        raise ValueError(f"{key} must be one of {', '.join(allowed)}")
    return val


def run_service_subprocess(op: str, params: dict, timeout: float = 180) -> tuple[int, str, str]:
    slot = getattr(REQUEST, "slot", None)
    if slot is not None and slot.cancelled.is_set():
        raise RequestCancelled("Request cancelled")
    payload = json.dumps({"op": op, "params": params}, ensure_ascii=False)
    cmd = (
        [sys.executable, "-B", CLI, "_service_rpc"]
        if Path(CLI).is_file()
        else [sys.executable, "-P", "-B", "-m", "remote_run", "_service_rpc"]
    )
    proc = subprocess.Popen(
        cmd,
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
            "ssh_mux": enum_arg(args, "ssh_mux", ("managed", "config", "off"), default=None),
            "config": str_arg(args, "config"),
        }, 90.0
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
            "ssh_mux": enum_arg(args, "ssh_mux", ("managed", "config", "off"), default=None),
            "shell": enum_arg(args, "shell", ("auto", "bash", "sh"), default=None),
            "config": str_arg(args, "config"),
        }, 30.0
    if name == "remote_bind":
        return "bind", {
            "repo": str_arg(args, "repo", required=True),
            "scope": enum_arg(args, "scope", ("checkout", "repo"), default="checkout"),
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
            "scope": enum_arg(args, "scope", ("checkout", "repo"), default="checkout"),
            "host": str_arg(args, "host") or "",
        }, 30.0
    if name == "remote_config":
        return "config", {
            "repo": str_arg(args, "repo") or None,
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
            "repo": str_arg(args, "repo") or None,
            "host": str_arg(args, "host"),
            "workspace": str_arg(args, "workspace") or "",
            "paths": str_list_arg(args, "paths") or [],
            "check_cmds": str_list_arg(args, "check_cmds") or [],
            "check_paths": str_list_arg(args, "check_paths") or [],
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
            "target": enum_arg(args, "target", ("shared", "workspace"), default="shared"),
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
            "scope": enum_arg(args, "scope", ("workspace", "shared"), default="workspace"),
            "from_workspace": str_arg(args, "from_workspace") or "",
            "to_workspace": str_arg(args, "to_workspace") or "",
            "overwrite": bool_arg(args, "overwrite"),
            "dry_run": bool_arg(args, "dry_run"),
            "config": str_arg(args, "config"),
            "emit_progress": False,
        }, 600.0
    if name == "remote_exec":
        repo = str_arg(args, "repo") or None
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
        raw_tail = int_arg(args, "tail_bytes")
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
            "tail_bytes": 8192 if raw_tail is None else raw_tail,
            "raw_log": bool_arg(args, "raw_log"),
            "max_untracked_mib": int_arg(args, "max_untracked_mib"),
            "if_busy": enum_arg(args, "if_busy", ("queue", "fail"), default="queue"),
            "timeout_sec": timeout_sec,
            "config": str_arg(args, "config"),
            "emit_banner": False,
        }, timeout
    if name == "remote_shell":
        command = str_arg(args, "command", required=True)
        if "\x00" in command:
            raise ValueError("command cannot contain NUL bytes")
        if len(command.encode("utf-8", "surrogateescape")) > MAX_SHELL_COMMAND_BYTES:
            raise ValueError(f"command exceeds maximum length of {MAX_SHELL_COMMAND_BYTES} bytes")
        timeout_sec = num_arg(args, "timeout_sec", 60.0)
        if "timeout_sec" in args and args["timeout_sec"] is not None and timeout_sec <= 0:
            raise ValueError("timeout_sec must be > 0")
        max_out = int_arg(args, "max_output_bytes", minimum=256)
        if max_out is not None and max_out > 262144:
            raise ValueError("max_output_bytes must be between 256 and 262144")
        return "shell", {
            "command": command,
            "host": str_arg(args, "host"),
            "session": str_arg(args, "session") or "",
            "cwd": str_arg(args, "cwd"),
            "timeout_sec": timeout_sec,
            "max_output_bytes": 32768 if max_out is None else max_out,
            "env_vars": env_map_arg(args, "env_vars"),
            "config": str_arg(args, "config"),
        }, max(120.0, float(timeout_sec) + 60.0)
    if name == "remote_status":
        wait = num_arg(args, "wait", 0.0)
        raw_tail = int_arg(args, "tail_bytes")
        raw_limit = int_arg(args, "limit", minimum=1)
        return "status", {
            "run_id": str_arg(args, "run_id") or None,
            "host": str_arg(args, "host"),
            "repo": str_arg(args, "repo") or None,
            "project": str_arg(args, "project") or "",
            "wait": wait,
            "offset": int_arg(args, "offset"),
            "tail_bytes": 8192 if raw_tail is None else raw_tail,
            "raw_log": bool_arg(args, "raw_log"),
            "log_grep": str_arg(args, "log_grep") or "",
            "log_exclude": str_arg(args, "log_exclude") or "",
            "limit": 20 if raw_limit is None else raw_limit,
            "config": str_arg(args, "config"),
        }, max(90.0, wait + 60.0)
    if name == "remote_cancel":
        grace_sec = num_arg(args, "grace_sec", 1.5)
        if grace_sec > 60.0:
            raise ValueError("grace_sec must be between 0 and 60")
        return "cancel", {
            "run_id": str_arg(args, "run_id", required=True),
            "host": str_arg(args, "host"),
            "repo": str_arg(args, "repo") or None,
            "grace_sec": grace_sec,
            "config": str_arg(args, "config"),
        }, max(60.0, grace_sec + 45.0)
    if name == "remote_pull":
        run_id = str_arg(args, "run_id") or None
        shared_paths = str_list_arg(args, "shared_paths") or []
        if not run_id and not shared_paths:
            raise ValueError("remote_pull requires run_id (or repo + shared_paths)")
        return "pull", {
            "run_id": run_id,
            "destination": str_arg(args, "destination", required=True),
            "host": str_arg(args, "host"),
            "repo": str_arg(args, "repo") or None,
            "max_file_mib": int_arg(args, "max_file_mib"),
            "artifacts": str_list_arg(args, "artifacts") or [],
            "paths": str_list_arg(args, "paths") or [],
            "shared_paths": shared_paths,
            "paths_only": bool_arg(args, "paths_only"),
            "force": bool_arg(args, "force"),
            "config": str_arg(args, "config"),
        }, 600.0
    if name == "remote_session":
        action = enum_arg(args, "action", ("list", "reset"), required=True)
        return "session", {
            "action": action,
            "name": str_arg(args, "name", required=(action == "reset")) or "",
            "host": str_arg(args, "host"),
            "repo": str_arg(args, "repo") or None,
            "workspace": str_arg(args, "workspace") or "",
            "remote_dir": str_arg(args, "remote_dir") or "",
            "scope": enum_arg(args, "scope", ("worker", "shell"), default="worker"),
            "config": str_arg(args, "config"),
        }, 60.0
    if name == "remote_prune":
        return "prune", {
            "host": str_arg(args, "host"),
            "repo": str_arg(args, "repo") or None,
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
