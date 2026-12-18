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
from remote_run_local.core import HOST_SHELL_VALUES, HOST_SSH_MUX_VALUES, MAX_SHELL_COMMAND_BYTES

CLI = str(Path(__file__).resolve().parent / "remote_run.py")
SUPPORTED_PROTOCOLS = ("2025-06-18", "2024-11-05")
STDOUT_LOCK = threading.Lock()
CONTROL_TOOLS = {"remote_hosts", "remote_cancel"}
MAX_PENDING = 32
MAX_REQUEST_BYTES = 1024 * 1024
REQUEST = threading.local()

_P_CONFIG = {"type": "string"}
_P_REPO = {"type": "string"}
_P_HOST = {"type": "string"}
_P_WS = {"type": "string"}
_P_GPUS = {"type": "array", "items": {"type": "integer", "minimum": 0}, "minItems": 1}
_P_PATHS = {"type": "array", "items": {"type": "string"}}
_P_ENV = {"type": "object", "additionalProperties": {"type": "string"}}

TOOLS = [
    {
        "name": "remote_hosts",
        "description": "List configured hosts.",
        "inputSchema": {
            "type": "object",
            "properties": {"config": _P_CONFIG},
            "additionalProperties": False,
        },
        "annotations": {"readOnlyHint": True, "destructiveHint": False, "idempotentHint": True, "openWorldHint": False},
    },
    {
        "name": "remote_host_probe",
        "description": "Read-only SSH probe.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "target": {"type": "string"},
                "port": {"type": "integer", "minimum": 1, "maximum": 65535},
                "root": {"type": "string"},
                "paths": _P_PATHS,
                "ssh_mux": {"type": "string", "enum": ["managed", "config", "off"], "description": "SSH mux policy"},
                "config": _P_CONFIG,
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
                "name": {"type": "string"},
                "ssh": {"type": "string", "description": "Req on create"},
                "port": {"type": "integer", "minimum": 1, "maximum": 65535},
                "clear_port": {"type": "boolean"},
                "root": {"type": "string"},
                "gpus": _P_GPUS,
                "clear_gpus": {"type": "boolean"},
                "locks_dir": {"type": "string"},
                "clear_locks_dir": {"type": "boolean"},
                "note": {"type": "string"},
                "paths": _P_PATHS,
                "add_paths": {**_P_PATHS, "description": "Append PATH"},
                "remove_paths": {**_P_PATHS, "description": "Remove PATH"},
                "env_vars": _P_ENV,
                "unset_env": {"type": "array", "items": {"type": "string"}},
                "default": {"type": "boolean"},
                "replace": {"type": "boolean"},
                "ssh_mux": {"type": "string", "enum": ["managed", "config", "off"], "description": "SSH mux policy"},
                "shell": {"type": "string", "enum": ["auto", "bash", "sh"], "description": "Shell policy"},
                "config": _P_CONFIG,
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
                "repo": _P_REPO,
                "scope": {"type": "string", "enum": ["checkout", "repo"], "description": "Default 'checkout'"},
                "host": _P_HOST,
                "workspace": {**_P_WS, "description": "Checkout only"},
                "gpus": _P_GPUS,
                "clear_gpus": {"type": "boolean"},
                "note": {"type": "string"},
                "paths": _P_PATHS,
                "add_paths": {**_P_PATHS, "description": "Append PATH"},
                "remove_paths": {**_P_PATHS, "description": "Remove PATH"},
                "env_vars": _P_ENV,
                "unset_env": {"type": "array", "items": {"type": "string"}},
                "default": {"type": "boolean"},
                "replace": {"type": "boolean"},
                "config": _P_CONFIG,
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
                "repo": _P_REPO,
                "scope": {"type": "string", "enum": ["checkout", "repo"], "description": "Default 'checkout'"},
                "host": _P_HOST,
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
                "repo": _P_REPO,
                "host": _P_HOST,
                "workspace": _P_WS,
                "gpus": _P_GPUS,
                "no_gpu": {"type": "boolean"},
                "paths": _P_PATHS,
                "env_vars": _P_ENV,
                "max_untracked_mib": {"type": "integer", "minimum": 0},
                "config": _P_CONFIG,
            },
            "additionalProperties": False,
        },
        "annotations": {"readOnlyHint": True, "destructiveHint": False, "idempotentHint": True, "openWorldHint": False},
    },
    {
        "name": "remote_doctor",
        "description": "Read-only SSH/tools/checks/resources/GPU doctor (`all_hosts` fleet).",
        "inputSchema": {
            "type": "object",
            "properties": {
                "repo": _P_REPO,
                "host": _P_HOST,
                "workspace": _P_WS,
                "paths": _P_PATHS,
                "check_cmds": {"type": "array", "items": {"type": "string"}, "description": "Executables to verify"},
                "check_paths": {"type": "array", "items": {"type": "string"}, "description": "shared:,workspace:,env:,/...,~/..."},
                "session": {"type": "string"},
                "all_hosts": {"type": "boolean"},
                "config": _P_CONFIG,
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
                "repo": _P_REPO,
                "host": _P_HOST,
                "workspace": _P_WS,
                "dry_run": {"type": "boolean", "description": "Preview only"},
                "max_untracked_mib": {"type": "integer", "minimum": 0},
                "config": _P_CONFIG,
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
                "repo": _P_REPO,
                "source": {"type": "string"},
                "dest": {"type": "string"},
                "host": _P_HOST,
                "target": {"type": "string", "enum": ["shared", "workspace"], "description": "Default 'shared'"},
                "workspace": _P_WS,
                "overwrite": {"type": "boolean", "description": "Replace existing"},
                "compress": {"type": "boolean"},
                "dry_run": {"type": "boolean", "description": "Preview only"},
                "config": _P_CONFIG,
            },
            "required": ["repo", "source"],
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
                "repo": {**_P_REPO, "description": "Omit for ad-hoc"},
                "host": _P_HOST,
                "workspace": _P_WS,
                "remote_dir": {"type": "string"},
                "argv": {"type": "array", "items": {"type": "string"}, "minItems": 1, "description": "Argv xor shell"},
                "shell": {"type": "string", "minLength": 1, "description": "Shell xor argv"},
                "no_sync": {"type": "boolean"},
                "session": {"type": "string"},
                "wait": {"type": "number", "minimum": 0, "description": "0=async (def 15)"},
                "gpus": _P_GPUS,
                "no_gpu": {"type": "boolean"},
                "paths": _P_PATHS,
                "env_vars": _P_ENV,
                "run_id": {"type": "string"},
                "tail_bytes": {"type": "integer", "minimum": 0},
                "raw_log": {"type": "boolean"},
                "max_untracked_mib": {"type": "integer", "minimum": 0},
                "if_busy": {"type": "string", "enum": ["queue", "fail"], "description": "queue (def) or fail"},
                "timeout_sec": {"type": "number", "exclusiveMinimum": 0, "description": "Max run seconds after lock"},
                "config": _P_CONFIG,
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
        "description": "Direct host-shell (no sync/worker); isError=false when completed.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "command": {"type": "string", "minLength": 1, "maxLength": 65536},
                "host": _P_HOST,
                "session": {"type": "string"},
                "cwd": {"type": "string", "description": "Not managed root"},
                "timeout_sec": {"type": "number", "exclusiveMinimum": 0},
                "max_output_bytes": {"type": "integer", "minimum": 256, "maximum": 262144},
                "env_vars": _P_ENV,
                "config": _P_CONFIG,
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
                "run_id": {"type": "string"},
                "host": {**_P_HOST, "description": "Inferred if omitted"},
                "repo": _P_REPO,
                "project": {"type": "string"},
                "wait": {"type": "number", "minimum": 0},
                "offset": {"type": "integer", "minimum": 0},
                "tail_bytes": {"type": "integer", "minimum": 0},
                "raw_log": {"type": "boolean"},
                "log_grep": {"type": "string"},
                "log_exclude": {"type": "string"},
                "limit": {"type": "integer", "minimum": 1},
                "config": _P_CONFIG,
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
                "run_id": {"type": "string"},
                "host": {**_P_HOST, "description": "Inferred if omitted"},
                "repo": _P_REPO,
                "grace_sec": {"type": "number", "minimum": 0, "maximum": 60},
                "config": _P_CONFIG,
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
                "run_id": {"type": "string"},
                "destination": {"type": "string", "description": "New unless force"},
                "host": {**_P_HOST, "description": "Inferred if omitted"},
                "repo": _P_REPO,
                "max_file_mib": {"type": "integer", "minimum": 0},
                "artifacts": {"type": "array", "items": {"type": "string"}},
                "paths": {**_P_PATHS, "description": "To DEST/workspace/"},
                "shared_paths": {"type": "array", "items": {"type": "string"}, "description": "To DEST/shared/"},
                "paths_only": {"type": "boolean"},
                "force": {"type": "boolean"},
                "config": _P_CONFIG,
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
                "action": {"type": "string", "enum": ["list", "reset"]},
                "name": {"type": "string", "description": "Req for reset"},
                "host": _P_HOST,
                "repo": _P_REPO,
                "workspace": _P_WS,
                "remote_dir": {"type": "string"},
                "scope": {"type": "string", "enum": ["worker", "shell"], "description": "worker|shell (def worker)"},
                "config": _P_CONFIG,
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
                "host": _P_HOST,
                "repo": _P_REPO,
                "days": {"type": "number", "minimum": 0},
                "apply": {"type": "boolean"},
                "verbose": {"type": "boolean"},
                "config": _P_CONFIG,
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


def _s(args: dict, key: str, default: str = "") -> str:
    return str_arg(args, key) or default


def _s_opt(args: dict, key: str) -> str | None:
    return str_arg(args, key) or None


def _l(args: dict, key: str) -> list[str]:
    return str_list_arg(args, key) or []


def _int_or(args: dict, key: str, default: int, *, minimum: int = 0) -> int:
    val = int_arg(args, key, minimum=minimum)
    return default if val is None else val


def _t_hosts(args: dict):
    return "hosts", {"config": str_arg(args, "config")}, 30.0


def _t_host_probe(args: dict):
    return "host_probe", {
        "target": str_arg(args, "target", required=True),
        "port": int_arg(args, "port", minimum=1),
        "root": _s(args, "root"),
        "paths": _l(args, "paths"),
        "ssh_mux": enum_arg(args, "ssh_mux", HOST_SSH_MUX_VALUES, default=None),
        "config": str_arg(args, "config"),
    }, 90.0


def _t_host_upsert(args: dict):
    return "host_upsert", {
        "name": str_arg(args, "name", required=True),
        "ssh": _s(args, "ssh"),
        "port": int_arg(args, "port", minimum=1),
        "clear_port": bool_arg(args, "clear_port"),
        "root": _s(args, "root"),
        "gpus": int_list_arg(args, "gpus", non_empty=True),
        "clear_gpus": bool_arg(args, "clear_gpus"),
        "locks_dir": _s(args, "locks_dir"),
        "clear_locks_dir": bool_arg(args, "clear_locks_dir"),
        "note": str_arg(args, "note"),
        "paths": str_list_arg(args, "paths"),
        "add_paths": _l(args, "add_paths"),
        "remove_paths": _l(args, "remove_paths"),
        "env_vars": env_map_arg(args, "env_vars"),
        "unset_env": _l(args, "unset_env"),
        "default": bool_arg(args, "default"),
        "replace": bool_arg(args, "replace"),
        "ssh_mux": enum_arg(args, "ssh_mux", HOST_SSH_MUX_VALUES, default=None),
        "shell": enum_arg(args, "shell", HOST_SHELL_VALUES, default=None),
        "config": str_arg(args, "config"),
    }, 30.0


def _t_bind(args: dict):
    return "bind", {
        "repo": str_arg(args, "repo", required=True),
        "scope": enum_arg(args, "scope", ("checkout", "repo"), default="checkout"),
        "host": _s(args, "host"),
        "workspace": _s(args, "workspace"),
        "gpus": int_list_arg(args, "gpus", non_empty=True),
        "clear_gpus": bool_arg(args, "clear_gpus"),
        "note": str_arg(args, "note"),
        "paths": str_list_arg(args, "paths"),
        "add_paths": _l(args, "add_paths"),
        "remove_paths": _l(args, "remove_paths"),
        "env_vars": env_map_arg(args, "env_vars"),
        "unset_env": _l(args, "unset_env"),
        "default": bool_arg(args, "default"),
        "replace": bool_arg(args, "replace"),
        "config": str_arg(args, "config"),
    }, 30.0


def _t_unbind(args: dict):
    return "unbind", {
        "repo": str_arg(args, "repo", required=True),
        "scope": enum_arg(args, "scope", ("checkout", "repo"), default="checkout"),
        "host": _s(args, "host"),
    }, 30.0


def _t_config(args: dict):
    return "config", {
        "repo": _s_opt(args, "repo"),
        "host": str_arg(args, "host"),
        "workspace": _s(args, "workspace"),
        "gpus": int_list_arg(args, "gpus", non_empty=True),
        "no_gpu": bool_arg(args, "no_gpu"),
        "paths": _l(args, "paths"),
        "env_vars": env_map_arg(args, "env_vars"),
        "max_untracked_mib": int_arg(args, "max_untracked_mib"),
        "config": str_arg(args, "config"),
    }, 30.0


def _t_doctor(args: dict):
    return "doctor", {
        "repo": _s_opt(args, "repo"),
        "host": str_arg(args, "host"),
        "workspace": _s(args, "workspace"),
        "paths": _l(args, "paths"),
        "check_cmds": _l(args, "check_cmds"),
        "check_paths": _l(args, "check_paths"),
        "session": _s(args, "session"),
        "all_hosts": bool_arg(args, "all_hosts"),
        "config": str_arg(args, "config"),
    }, 90.0


def _t_sync(args: dict):
    return "sync", {
        "repo": str_arg(args, "repo", required=True),
        "host": str_arg(args, "host"),
        "workspace": _s(args, "workspace"),
        "dry_run": bool_arg(args, "dry_run"),
        "max_untracked_mib": int_arg(args, "max_untracked_mib"),
        "config": str_arg(args, "config"),
    }, 300.0


def _t_push(args: dict):
    return "push", {
        "repo": str_arg(args, "repo", required=True),
        "source": str_arg(args, "source", required=True),
        "dest": _s(args, "dest"),
        "host": str_arg(args, "host"),
        "target": enum_arg(args, "target", ("shared", "workspace"), default="shared"),
        "workspace": _s(args, "workspace"),
        "overwrite": bool_arg(args, "overwrite"),
        "compress": bool_arg(args, "compress"),
        "dry_run": bool_arg(args, "dry_run"),
        "config": str_arg(args, "config"),
        "emit_progress": False,
    }, 600.0


def _t_exec(args: dict):
    repo = _s_opt(args, "repo")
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
        "workspace": _s(args, "workspace"),
        "remote_dir": _s(args, "remote_dir"),
        "argv": argv,
        "shell": shell or "",
        "no_sync": no_sync,
        "no_project": no_project,
        "session": _s(args, "session"),
        "wait": wait,
        "gpus": int_list_arg(args, "gpus", non_empty=True),
        "no_gpu": bool_arg(args, "no_gpu"),
        "paths": _l(args, "paths"),
        "env_vars": env_map_arg(args, "env_vars"),
        "run_id": _s(args, "run_id"),
        "tail_bytes": _int_or(args, "tail_bytes", 8192),
        "raw_log": bool_arg(args, "raw_log"),
        "max_untracked_mib": int_arg(args, "max_untracked_mib"),
        "if_busy": enum_arg(args, "if_busy", ("queue", "fail"), default="queue"),
        "timeout_sec": timeout_sec,
        "config": str_arg(args, "config"),
        "emit_banner": False,
    }, timeout


def _t_shell(args: dict):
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
        "session": _s(args, "session"),
        "cwd": str_arg(args, "cwd"),
        "timeout_sec": timeout_sec,
        "max_output_bytes": _int_or(args, "max_output_bytes", 32768, minimum=256),
        "env_vars": env_map_arg(args, "env_vars"),
        "config": str_arg(args, "config"),
    }, max(120.0, float(timeout_sec) + 60.0)


def _t_status(args: dict):
    wait = num_arg(args, "wait", 0.0)
    return "status", {
        "run_id": _s_opt(args, "run_id"),
        "host": str_arg(args, "host"),
        "repo": _s_opt(args, "repo"),
        "project": _s(args, "project"),
        "wait": wait,
        "offset": int_arg(args, "offset"),
        "tail_bytes": _int_or(args, "tail_bytes", 8192),
        "raw_log": bool_arg(args, "raw_log"),
        "log_grep": _s(args, "log_grep"),
        "log_exclude": _s(args, "log_exclude"),
        "limit": _int_or(args, "limit", 20, minimum=1),
        "config": str_arg(args, "config"),
    }, max(90.0, wait + 60.0)


def _t_cancel(args: dict):
    grace_sec = num_arg(args, "grace_sec", 1.5)
    if grace_sec > 60.0:
        raise ValueError("grace_sec must be between 0 and 60")
    return "cancel", {
        "run_id": str_arg(args, "run_id", required=True),
        "host": str_arg(args, "host"),
        "repo": _s_opt(args, "repo"),
        "grace_sec": grace_sec,
        "config": str_arg(args, "config"),
    }, max(60.0, grace_sec + 45.0)


def _t_pull(args: dict):
    run_id = _s_opt(args, "run_id")
    shared_paths = _l(args, "shared_paths")
    if not run_id and not shared_paths:
        raise ValueError("remote_pull requires run_id (or repo + shared_paths)")
    return "pull", {
        "run_id": run_id,
        "destination": str_arg(args, "destination", required=True),
        "host": str_arg(args, "host"),
        "repo": _s_opt(args, "repo"),
        "max_file_mib": int_arg(args, "max_file_mib"),
        "artifacts": _l(args, "artifacts"),
        "paths": _l(args, "paths"),
        "shared_paths": shared_paths,
        "paths_only": bool_arg(args, "paths_only"),
        "force": bool_arg(args, "force"),
        "config": str_arg(args, "config"),
    }, 600.0


def _t_session(args: dict):
    action = enum_arg(args, "action", ("list", "reset"), required=True)
    return "session", {
        "action": action,
        "name": str_arg(args, "name", required=(action == "reset")) or "",
        "host": str_arg(args, "host"),
        "repo": _s_opt(args, "repo"),
        "workspace": _s(args, "workspace"),
        "remote_dir": _s(args, "remote_dir"),
        "scope": enum_arg(args, "scope", ("worker", "shell"), default="worker"),
        "config": str_arg(args, "config"),
    }, 60.0


def _t_prune(args: dict):
    return "prune", {
        "host": str_arg(args, "host"),
        "repo": _s_opt(args, "repo"),
        "days": num_arg(args, "days", 14.0),
        "apply": bool_arg(args, "apply"),
        "verbose": bool_arg(args, "verbose"),
        "config": str_arg(args, "config"),
    }, 120.0


_TOOL_TRANSLATORS = {
    "remote_hosts": _t_hosts,
    "remote_host_probe": _t_host_probe,
    "remote_host_upsert": _t_host_upsert,
    "remote_bind": _t_bind,
    "remote_unbind": _t_unbind,
    "remote_config": _t_config,
    "remote_doctor": _t_doctor,
    "remote_sync": _t_sync,
    "remote_push": _t_push,
    "remote_exec": _t_exec,
    "remote_shell": _t_shell,
    "remote_status": _t_status,
    "remote_cancel": _t_cancel,
    "remote_pull": _t_pull,
    "remote_session": _t_session,
    "remote_prune": _t_prune,
}


def translate_tool(name: str, args: dict) -> tuple[str, dict, float]:
    translator = _TOOL_TRANSLATORS.get(name)
    if translator is None:
        raise KeyError(f"Unknown tool: {name}")
    check_allowed_keys(args, name)
    return translator(args)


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
