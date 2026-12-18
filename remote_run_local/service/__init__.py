"""Unified typed service layer shared by both CLI (remote_run.py) and MCP (remote_run_mcp.py)."""
from __future__ import annotations

import time

from remote_run_local import shell as shell_plane
from remote_run_local.config import load_hosts_config
from remote_run_local.service.doctor import (
    _doctor_all_hosts,
    _doctor_ssh_call,
    _prepare_check_paths,
    _prepare_shell_check_paths,
    _run_doctor_with_fallback,
    _shell_probe_paths_for_resolved,
    op_doctor,
)
from remote_run_local.service.exec_ops import (
    follow_run,
    op_exec,
    op_push,
    op_sync,
    output_log_bytes,
    wait_for_status,
    wait_until_done,
)
from remote_run_local.service.host_ops import (
    _apply_path_mutations,
    op_bind,
    op_config,
    op_host_probe,
    op_host_upsert,
    op_hosts,
    op_init,
    op_unbind,
)
from remote_run_local.service.run_ops import (
    _select_host_for_run_op,
    op_cancel,
    op_prune,
    op_pull,
    op_session,
    op_status,
)
from remote_run_local.service.state import (
    _annotate_active_run_details,
    _canonical_config_str,
    _clean_note_token,
    _doctor_fallback_eligible,
    _format_duration_short,
    _is_transient_transport_error,
    _lookup_run_host,
    _other_bound_hosts,
    _record_run_host,
    continuation,
    resolve_config_path,
)
from remote_run_local.transfer import pull_run_files, push_data, sync_workspace
from remote_run_local.transport import (
    _ssh_auth_hint,
    evict_ssh_control,
    local_cache_dir,
    local_state_dir,
    ssh_call,
    workspace_lease,
)


def probe_host_capabilities(*args, **kwargs):
    return shell_plane.probe_host_capabilities(*args, **kwargs)


def shell_doctor_host(*args, **kwargs):
    return shell_plane.shell_doctor_host(*args, **kwargs)


def op_shell(*args, **kwargs):
    return shell_plane.op_shell(*args, **kwargs)


# === Typed Service Dispatch (for cancellable MCP subprocess invocations) ===

OPERATIONS = {
    "hosts": op_hosts,
    "host_probe": op_host_probe,
    "host_upsert": op_host_upsert,
    "init": op_init,
    "bind": op_bind,
    "unbind": op_unbind,
    "config": op_config,
    "doctor": op_doctor,
    "sync": op_sync,
    "push": op_push,
    "exec": op_exec,
    "shell": op_shell,
    "status": op_status,
    "cancel": op_cancel,
    "pull": op_pull,
    "session": op_session,
    "prune": op_prune,
}


def dispatch_operation(op: str, params: dict) -> dict:
    if op not in OPERATIONS:
        raise ValueError(f"Unknown service operation: {op!r}")
    return OPERATIONS[op](**params)
