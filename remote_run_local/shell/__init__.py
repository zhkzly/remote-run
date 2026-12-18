"""Direct Shell Plane: zero-footprint POSIX shell channel, sessions, probing, and Windows detection."""
from __future__ import annotations

import os

from remote_run_local import transport
from remote_run_local.core import MAX_SHELL_COMMAND_BYTES
from remote_run_local.shell.executor import op_shell
from remote_run_local.shell.probe import (
    _build_posix_capabilities,
    _build_probe_script,
    _filesystems_from_df,
    _parse_probe_output,
    build_capabilities,
    probe_host_capabilities,
    shell_doctor_host,
)
from remote_run_local.shell.protocol import (
    MAX_ENV_CAPTURE_BYTES,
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
    MAX_SESSION_FILE_BYTES,
    CorruptSessionState,
    _read_session_file,
    _sanitize_state,
    _write_session_file,
    host_endpoint_pin,
    list_shell_sessions,
    reset_shell_session,
    session_file_path,
    session_lock_path,
    shell_config_id,
    shell_state_dir,
)
from remote_run_local.shell.wrapper import (
    _build_wrapper_script,
    _check_managed_root_cwd,
    _effective_cwd_guard,
    _remote_path_expr,
    _shell_quote,
)
from remote_run_local.shell.windows import windows_capabilities


def ssh_run_stream(*args, **kwargs):
    """Indirection so tests can patch either shell.ssh_run_stream or transport.ssh_run_stream."""
    return transport.ssh_run_stream(*args, **kwargs)


__all__ = [
    "CorruptSessionState",
    "MAX_ENV_CAPTURE_BYTES",
    "MAX_SESSION_FILE_BYTES",
    "MAX_SHELL_COMMAND_BYTES",
    "SHELL_COMMAND_BASH",
    "SHELL_COMMAND_SH",
    "ShellProtocolParser",
    "build_capabilities",
    "host_endpoint_pin",
    "list_shell_sessions",
    "op_shell",
    "probe_host_capabilities",
    "reset_shell_session",
    "session_file_path",
    "session_lock_path",
    "shell_config_id",
    "shell_doctor_host",
    "shell_state_dir",
    "ssh_run_stream",
    "windows_capabilities",
]
