"""Direct Shell Plane execution core: validation, session locking, interpreter attempts, and result shaping."""
from __future__ import annotations

import base64
from contextlib import suppress
from datetime import datetime, timezone
import math
import os
from pathlib import Path
import re
import secrets
import time

from remote_run_local import config as config_mod, transport
from remote_run_local.core import (
    DEFAULT_MAX_OUTPUT_BYTES,
    DEFAULT_SHELL,
    DEFAULT_SHELL_TIMEOUT_SEC,
    HOST_SHELL_VALUES,
    MAX_SHELL_COMMAND_BYTES,
    check_env_map,
    identifier,
    merge_env_delta,
    parse_env0,
    validate_host_shell,
)
from remote_run_local.shell.protocol import (
    SHELL_COMMAND_BASH,
    SHELL_COMMAND_SH,
    ShellProtocolParser,
    _as_bytes,
    _decode_stderr,
    _decode_stdout,
    _json_safe_text,
    _transport_error_message,
)
from remote_run_local.shell.sessions import (
    CorruptSessionState,
    SessionStateTooLarge,
    _acquire_session_lock,
    _empty_session_state,
    _ensure_private_dir,
    _read_session_file,
    _sanitize_state,
    _write_session_file,
    host_endpoint_pin,
    session_file_path,
    shell_config_id,
    shell_state_dir,
)
from remote_run_local.shell.wrapper import (
    _build_wrapper_script,
    _effective_cwd_guard,
    _managed_cwd_refusal_message,
)
from remote_run_local.shell.windows import _probe_windows, windows_capabilities


def _transport_error_with_hint(res: dict, parser: ShellProtocolParser) -> str:
    msg = _transport_error_message(res, parser)
    if res.get("returncode") == 255:
        with suppress(Exception):
            hint = transport._ssh_auth_hint(
                res.get("argv") or ["ssh"], 255, _decode_stderr(res),
            )
            if hint:
                return msg + hint
    return msg


def _validate_shell_request(
    command: str,
    *,
    session: str,
    timeout_sec: float,
    max_output_bytes: int,
    env_vars: dict[str, str] | None,
) -> dict:
    if not isinstance(command, str) or "\0" in command:
        raise ValueError("command must be a string without NUL bytes")
    if not command:
        raise ValueError("command must be non-empty")
    if len(command.encode("utf-8", "surrogateescape")) > MAX_SHELL_COMMAND_BYTES:
        raise ValueError(f"command exceeds maximum length of {MAX_SHELL_COMMAND_BYTES} bytes")
    if session and not isinstance(session, str):
        raise ValueError("session must be a string")
    session_name = identifier(session, "session") if session else ""
    if (
        isinstance(timeout_sec, bool) or not isinstance(timeout_sec, (int, float))
        or not math.isfinite(timeout_sec) or timeout_sec <= 0
    ):
        raise ValueError("timeout_sec must be a finite positive number of seconds")
    if (
        isinstance(max_output_bytes, bool) or not isinstance(max_output_bytes, int)
        or not (256 <= max_output_bytes <= 262144)
    ):
        raise ValueError("max_output_bytes must be an integer between 256 and 262144")
    invocation_env = check_env_map(
        env_vars or {}, "invocation.env", reject_reserved=True, gpu_managed=False,
    )
    return {
        "session_name": session_name,
        "timeout_sec": float(timeout_sec),
        "max_output_bytes": int(max_output_bytes),
        "invocation_env": invocation_env,
    }


def _prepare_session_context(
    *,
    config_id: str,
    host_name: str,
    endpoint: str,
    session_name: str,
    deadline: float,
    out: dict,
    started: float,
) -> dict:
    ctx = {
        "busy": False,
        "lock_file": None,
        "state_path": None,
        "prev_state": _empty_session_state(endpoint, session_name, host_name),
        "reset_reason": "",
    }
    if not session_name:
        return ctx
    sdir = shell_state_dir(config_id, host_name)
    lock_path = sdir / f"{session_name}.lock"
    lock_file, acquired = _acquire_session_lock(lock_path, max(0.0, deadline - time.monotonic()))
    if not acquired:
        if lock_file is not None:
            with suppress(OSError):
                lock_file.close()
        out["status"] = "timed_out"
        out["timed_out"] = True
        out["error"] = "session_busy"
        out["state_updated"] = False
        out["state_reason"] = "session_busy"
        out["duration_sec"] = round(time.monotonic() - started, 4)
        out["_exec_failed"] = True
        ctx["busy"] = True
        return ctx
    ctx["lock_file"] = lock_file
    state_path = session_file_path(config_id, host_name, session_name)
    ctx["state_path"] = state_path
    raw_state = None
    try:
        if state_path.exists() or state_path.is_symlink():
            raw_state = _read_session_file(state_path)
    except CorruptSessionState:
        ctx["reset_reason"] = "corrupt_state"
        raw_state = None
    except BaseException:
        if lock_file is not None:
            with suppress(OSError):
                lock_file.close()
        raise
    if raw_state is not None:
        if raw_state.get("host_endpoint") != endpoint:
            ctx["reset_reason"] = "endpoint_changed"
            ctx["prev_state"] = _empty_session_state(endpoint, session_name, host_name)
        else:
            try:
                ctx["prev_state"] = _sanitize_state(raw_state, endpoint, session_name, host_name)
            except Exception:
                ctx["reset_reason"] = "corrupt_state"
                ctx["prev_state"] = _empty_session_state(endpoint, session_name, host_name)
    if ctx["reset_reason"]:
        out["reset_reason"] = ctx["reset_reason"]
    return ctx


def _select_interpreter_attempts(policy: str) -> list[tuple[str, str]]:
    if policy not in HOST_SHELL_VALUES:
        raise ValueError(f"Invalid host shell policy: {policy!r}")
    if policy == "bash":
        return [("bash", SHELL_COMMAND_BASH)]
    if policy == "sh":
        return [("sh", SHELL_COMMAND_SH)]
    return [("bash", SHELL_COMMAND_BASH), ("sh", SHELL_COMMAND_SH)]


def _command_not_found(result: dict) -> bool:
    rc = result.get("returncode")
    if rc == 255:
        return False
    if rc == 127:
        return True
    stderr_text = (result.get("stderr") or b"").decode("utf-8", "replace").lower()
    return "not found" in stderr_text or "command not found" in stderr_text


def _run_shell_attempt(
    host_cfg: dict,
    interpreter_label: str,
    remote_command: str,
    script: bytes,
    *,
    nonce: str,
    timeout_sec: float,
    max_output_bytes: int,
) -> tuple[dict, ShellProtocolParser]:
    parser = ShellProtocolParser(nonce)
    res = transport.ssh_run_stream(
        host_cfg,
        remote_command,
        stdin_bytes=script,
        timeout_sec=timeout_sec,
        max_output_bytes=max_output_bytes,
        on_stdout=parser,
    )
    return res, parser


def _run_interpreter_attempts(
    host_cfg: dict,
    policy: str,
    script: bytes,
    *,
    nonce: str,
    deadline: float,
    max_output_bytes: int,
) -> tuple[dict, ShellProtocolParser, str] | None:
    attempts = _select_interpreter_attempts(policy)
    chosen: tuple[dict, ShellProtocolParser, str] | None = None
    for label, remote_command in attempts:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return None
        res, parser = _run_shell_attempt(
            host_cfg, label, remote_command, script, nonce=nonce,
            timeout_sec=remaining, max_output_bytes=max_output_bytes,
        )
        chosen = (res, parser, label)
        # Transport timeout/auth failure: never retry / fallback.
        if res.get("timed_out") or parser.preamble_seen or parser.trailer:
            return chosen
        if res.get("returncode") == 255:
            return chosen
        can_retry = policy == "auto" and label == "bash" and _command_not_found(res)
        if can_retry:
            continue
        return chosen
    return chosen


def _build_result_skeleton(host_cfg: dict, session: str) -> dict:
    return {
        "host": host_cfg["name"],
        "ssh": host_cfg["ssh"],
        "port": host_cfg.get("port"),
        "session": session,
        "shell": "",
        "status": "transport_error",
        "exit_code": None,
        "stdout": "",
        "stderr": "",
        "stdout_bytes": 0,
        "stderr_bytes": 0,
        "stdout_omitted_bytes": 0,
        "stderr_omitted_bytes": 0,
        "stdout_truncated": False,
        "stderr_truncated": False,
        "timed_out": False,
        "duration_sec": 0.0,
        "cwd": "",
        "cwd_fallback": False,
        "umask": "",
        "env_capture": "disabled",
        "env_keys": [],
        "unset_keys": [],
        "state_updated": False,
        "state_reason": "",
        "warnings": [],
    }


def _apply_transport_output(out: dict, res: dict, parser: ShellProtocolParser, *, include_raw: bool = False) -> None:
    raw_out = _as_bytes(res.get("stdout") or b"")
    raw_err = _as_bytes(res.get("stderr") or b"")
    out["stdout"] = _decode_stdout(res)
    out["stderr"] = _decode_stderr(res)
    out["stdout_bytes"] = int(res.get("stdout_bytes", len(raw_out)))
    out["stderr_bytes"] = int(res.get("stderr_bytes", len(raw_err)))
    out["stdout_omitted_bytes"] = int(res.get("stdout_omitted_bytes", 0))
    out["stderr_omitted_bytes"] = int(res.get("stderr_omitted_bytes", 0))
    out["stdout_truncated"] = bool(res.get("stdout_truncated", False))
    out["stderr_truncated"] = bool(res.get("stderr_truncated", False))
    out["timed_out"] = bool(res.get("timed_out", False))
    out["duration_sec"] = float(res.get("duration_sec", 0.0))
    if include_raw:
        out["_stdout_raw_b64"] = base64.b64encode(raw_out).decode("ascii")
        out["_stderr_raw_b64"] = base64.b64encode(raw_err).decode("ascii")


def _mark_timed_out(out: dict, *, error: str = "timed_out", reason: str = "timed_out", started: float | None = None) -> None:
    out["status"] = "timed_out"
    out["timed_out"] = True
    out["exit_code"] = None
    out["state_updated"] = False
    out["state_reason"] = reason
    out["error"] = error
    out["_exec_failed"] = True
    if started is not None:
        out["duration_sec"] = round(time.monotonic() - started, 4)


def _mark_failed(out: dict, *, status: str, reason: str, error: str | None = None, exit_code: int | None = None) -> dict:
    out["status"] = status
    if error is not None:
        out["error"] = error
    out["exit_code"] = exit_code
    out["state_updated"] = False
    out["state_reason"] = reason
    out["_exec_failed"] = True
    return out


def _mark_windows_result(
    out: dict,
    *,
    error: str,
    windows: dict,
    default_shell_hint: str,
    notes: list[str],
    capabilities: dict | None = None,
    available_shells: dict | None = None,
) -> dict:
    out["status"] = "unsupported_platform"
    out["platform"] = "windows"
    out["shell_ready"] = False
    out["managed_ready"] = False
    out["error"] = error
    out["windows"] = windows
    out["default_shell_hint"] = default_shell_hint
    out["notes"] = notes
    if capabilities is not None:
        out["capabilities"] = capabilities
    if available_shells is not None:
        out["available_shells"] = available_shells
    out["exit_code"] = None
    out["state_updated"] = False
    out["state_reason"] = "unsupported_platform"
    out["_exec_failed"] = True
    return out


def _apply_missing_trailer(out: dict, res: dict, parser: ShellProtocolParser, session_name: str, prev_state: dict) -> dict:
    rc = res.get("returncode")
    if rc == 255 or parser.protocol_tail_incomplete:
        return _mark_failed(
            out, status="transport_error", reason="transport_error",
            error=_transport_error_with_hint(res, parser), exit_code=None,
        )
    exit_code = int(rc) if isinstance(rc, int) and 0 <= rc <= 255 else 1
    out["status"] = "completed"
    out["exit_code"] = exit_code
    out["state_updated"] = False
    out["state_reason"] = "trailer_missing"
    if session_name:
        out["env_keys"] = sorted(prev_state.get("env", {}).keys())
        out["unset_keys"] = sorted(prev_state.get("unset", []))
        out["umask"] = prev_state.get("umask", "")
    out["warnings"].append("trailer missing (command may have exec'd or removed the EXIT trap); session state not updated")
    return out


def _commit_shell_session(
    out: dict,
    *,
    parser: ShellProtocolParser,
    trailer: dict,
    prev_state: dict,
    state_path,
    session_name: str,
    host_name: str,
    endpoint: str,
) -> None:
    new_env = dict(prev_state.get("env", {}))
    new_unset = list(prev_state.get("unset", []))
    baseline_state = str(parser.preamble.get("env_state", "disabled"))
    after_state = str(trailer.get("env_state", "disabled"))
    env_capture = baseline_state
    if baseline_state == "ok" and after_state == "ok":
        baseline_map = parse_env0(parser.baseline_env)
        after_map = parse_env0(parser.after_env)
        new_env, new_unset = merge_env_delta(new_env, new_unset, baseline_map, after_map)
    elif baseline_state == "ok" and after_state != "ok":
        env_capture = after_state
    out["env_capture"] = env_capture
    new_cwd = os.fsdecode(parser.cwd_bytes) if parser.cwd_bytes else prev_state.get("cwd", "")
    new_umask = out["umask"] if re.fullmatch(r"[0-7]{3,4}", out["umask"] or "") else prev_state.get("umask", "")
    new_state = {
        "version": 1,
        "session": session_name,
        "host": host_name,
        "host_endpoint": endpoint,
        "cwd": new_cwd,
        "umask": new_umask,
        "env": new_env,
        "unset": sorted(new_unset),
        "updated_at": datetime.now(timezone.utc).isoformat(),
    }
    try:
        _write_session_file(state_path, new_state)
    except SessionStateTooLarge as exc:
        out["cwd"] = _json_safe_text(new_cwd) if new_cwd else out["cwd"]
        out["umask"] = prev_state.get("umask", "")
        out["env_keys"] = sorted(prev_state.get("env", {}).keys())
        out["unset_keys"] = sorted(prev_state.get("unset", []))
        out["state_updated"] = False
        out["state_reason"] = "session_state_too_large"
        out["warnings"].append(f"session state not persisted: {exc}")
        return
    out["cwd"] = _json_safe_text(new_cwd) if new_cwd else out["cwd"]
    out["umask"] = new_umask
    out["env_keys"] = sorted(new_env.keys())
    out["unset_keys"] = sorted(new_unset)
    out["state_updated"] = True
    out["state_reason"] = ""


def _classify_shell_result(
    out: dict,
    *,
    host_cfg: dict,
    res: dict,
    parser: ShellProtocolParser,
    session_name: str,
    explicit_cwd: str | None,
    deadline: float,
    started: float,
    prev_state: dict,
    state_path,
    endpoint: str,
) -> dict:
    if res.get("timed_out"):
        out["timed_out"] = True
        return _mark_failed(out, status="timed_out", reason="timed_out", exit_code=None)
    if parser.protocol_error:
        return _mark_failed(
            out, status="transport_error", reason="protocol_error",
            error="protocol_error: " + parser.protocol_error, exit_code=None,
        )
    preamble_seen = bool(parser.preamble_seen)
    trailer = parser.trailer if parser.done and parser.trailer else None
    preamble_platform_error = parser.preamble.get("platform_error") if preamble_seen else None
    preamble_uname_s = parser.preamble.get("uname_s", "") if preamble_seen else ""
    if preamble_platform_error == "windows_msys" or (
        isinstance(preamble_uname_s, str)
        and preamble_uname_s.lower().startswith(("mingw", "msys", "cygwin"))
    ):
        return _mark_windows_result(
            out,
            error="Windows (Git Bash/MSYS/CYGWIN) host detected; Direct Shell Plane Windows support is planned for Phase 2",
            windows={"default_shell_hint": "gitbash", "source": "wrapper-uname"},
            default_shell_hint="gitbash",
            notes=["Windows (MSYS/MINGW/CYGWIN) host detected; Phase 2 support pending"],
        )
    if not preamble_seen:
        rc = res.get("returncode")
        if rc == 255:
            return _mark_failed(
                out, status="transport_error", reason="transport_error",
                error=_transport_error_with_hint(res, parser), exit_code=None,
            )
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            _mark_timed_out(out, error="timeout budget exhausted", started=started)
            return out
        try:
            win = _probe_windows(host_cfg, timeout=remaining)
        except Exception:
            win = {}
        if win.get("detected"):
            caps = windows_capabilities(win)
            caps["root_cfg"] = host_cfg.get("root", "")
            return _mark_windows_result(
                out,
                error="Windows host detected; Direct Shell Plane Windows support is planned for Phase 2",
                windows=caps.get("windows", {}),
                default_shell_hint=caps.get("default_shell_hint", "unknown"),
                notes=caps.get("notes", []),
                capabilities=caps,
                available_shells=caps.get("available_shells", {}),
            )
        if win.get("timed_out") or deadline - time.monotonic() <= 0:
            _mark_timed_out(out, error="timeout budget exhausted", started=started)
            return out
        return _mark_failed(
            out, status="shell_unavailable", reason="shell_unavailable",
            error=_transport_error_message(res, parser), exit_code=None,
        )
    if trailer is None:
        return _apply_missing_trailer(out, res, parser, session_name, prev_state)

    # Trailer captured: derive exit/cwd/env/umask.
    exit_code = int(trailer.get("exit", 1))
    cwd_display = _json_safe_text(os.fsdecode(parser.cwd_bytes))
    out["exit_code"] = exit_code
    out["cwd_fallback"] = bool(trailer.get("cwd_fallback", False))
    out["umask"] = str(trailer.get("umask", ""))
    out["env_capture"] = str(parser.preamble.get("env_state", "disabled")) if session_name else "disabled"
    if out["cwd_fallback"]:
        out["warnings"].append("saved session cwd is missing; fell back to $HOME")
    cwd_error = trailer.get("cwd_error")
    if cwd_error:
        if cwd_error == "managed_root_refused":
            raise ValueError(
                _managed_cwd_refusal_message(explicit_cwd or "", host_cfg["root"], resolved=True)
            )
        out["error"] = str(cwd_error)
        out["exit_code"] = 1
        out["cwd"] = cwd_display
        out["state_updated"] = False
        out["state_reason"] = str(cwd_error)
        out["_exec_failed"] = True
        out["status"] = "cwd_not_found"
        return out
    out["status"] = "completed"
    out["cwd"] = cwd_display
    if session_name and state_path is not None:
        _commit_shell_session(
            out,
            parser=parser,
            trailer=trailer,
            prev_state=prev_state,
            state_path=state_path,
            session_name=session_name,
            host_name=host_cfg["name"],
            endpoint=endpoint,
        )
    return out


def op_shell(
    command: str,
    *,
    host: str | None = None,
    session: str = "",
    cwd: str | None = None,
    timeout_sec: float = DEFAULT_SHELL_TIMEOUT_SEC,
    max_output_bytes: int = DEFAULT_MAX_OUTPUT_BYTES,
    env_vars: dict[str, str] | None = None,
    config: str | Path | None = None,
    include_raw: bool = False,
) -> dict:
    started = time.monotonic()
    req = _validate_shell_request(
        command,
        session=session,
        timeout_sec=timeout_sec,
        max_output_bytes=max_output_bytes,
        env_vars=env_vars,
    )
    deadline = started + req["timeout_sec"]
    cfg_path = Path(config) if config else config_mod.default_hosts_config_path()
    default_host, hosts = config_mod.load_hosts_config(cfg_path)
    host_cfg, host_origin = config_mod.select_host_from_catalog(default_host, hosts, cli_host=host)
    explicit_cwd = _effective_cwd_guard(host_cfg, cwd)
    config_id = shell_config_id(cfg_path)
    endpoint = host_endpoint_pin(host_cfg)
    host_name = host_cfg["name"]
    shell_policy = host_cfg.get("shell", DEFAULT_SHELL)
    validate_host_shell(shell_policy, f"hosts.{host_name}.shell")

    out = _build_result_skeleton(host_cfg, req["session_name"])
    out["host_origin"] = host_origin
    out["config_id"] = config_id
    out["max_output_bytes"] = req["max_output_bytes"]
    ctx = _prepare_session_context(
        config_id=config_id,
        host_name=host_name,
        endpoint=endpoint,
        session_name=req["session_name"],
        deadline=deadline,
        out=out,
        started=started,
    )
    if ctx["busy"]:
        return out
    try:
        if req["session_name"] and ctx["state_path"] is not None:
            _ensure_private_dir(ctx["state_path"].parent)
        nonce = secrets.token_hex(16)
        prev_state = ctx["prev_state"]
        script = _build_wrapper_script(
            nonce=nonce,
            command=command,
            session_enabled=bool(req["session_name"]),
            explicit_cwd=explicit_cwd,
            managed_root=host_cfg["root"],
            saved_cwd=prev_state.get("cwd", "") if req["session_name"] else "",
            host_env=dict(host_cfg.get("env", {})),
            host_paths=list(host_cfg.get("path", [])),
            session_env=dict(prev_state.get("env", {})),
            session_unset=list(prev_state.get("unset", [])),
            session_umask=prev_state.get("umask", ""),
            invocation_env=req["invocation_env"],
        )
        chosen = _run_interpreter_attempts(
            host_cfg,
            shell_policy,
            script,
            nonce=nonce,
            deadline=deadline,
            max_output_bytes=req["max_output_bytes"],
        )
        if chosen is None:
            _mark_timed_out(out, error="timeout budget exhausted", started=started)
            return out
        res, parser, chosen_label = chosen
        out["shell"] = chosen_label
        _apply_transport_output(out, res, parser, include_raw=include_raw)
        out["duration_sec"] = round(time.monotonic() - started, 4)
        return _classify_shell_result(
            out,
            host_cfg=host_cfg,
            res=res,
            parser=parser,
            session_name=req["session_name"],
            explicit_cwd=explicit_cwd,
            deadline=deadline,
            started=started,
            prev_state=prev_state,
            state_path=ctx["state_path"],
            endpoint=endpoint,
        )
    finally:
        if ctx["lock_file"] is not None:
            with suppress(OSError):
                ctx["lock_file"].close()
