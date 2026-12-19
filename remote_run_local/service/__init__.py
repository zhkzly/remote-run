"""Unified typed service layer for remote-run CLI (remote_run.py)."""
from __future__ import annotations

from remote_run_local.service.doctor import (
    _doctor_ssh_call,
    _prepare_shell_check_paths,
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
    _doctor_fallback_eligible,
    _is_transient_transport_error,
    _lookup_run_host,
    _other_bound_hosts,
    _record_run_host,
    continuation,
    resolve_config_path,
)
from remote_run_local.shell.executor import op_shell
from remote_run_local.shell.probe import probe_host_capabilities, shell_doctor_host

__all__ = [
    "continuation",
    "follow_run",
    "op_bind",
    "op_cancel",
    "op_config",
    "op_doctor",
    "op_exec",
    "op_host_probe",
    "op_host_upsert",
    "op_hosts",
    "op_init",
    "op_prune",
    "op_pull",
    "op_push",
    "op_session",
    "op_shell",
    "op_status",
    "op_sync",
    "op_unbind",
    "output_log_bytes",
    "probe_host_capabilities",
    "resolve_config_path",
    "shell_doctor_host",
    "wait_for_status",
    "wait_until_done",
]
