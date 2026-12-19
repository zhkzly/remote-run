"""Unified typed service layer for remote-run CLI (remote_run.py)."""
from __future__ import annotations

from remote_run_local.service.doctor import (
    _doctor_ssh_call,
    _prepare_shell_check_paths,
    op_doctor,
)
from remote_run_local.service.exec_ops import (
    follow_run,
    op_push,
    op_run,
    op_sync,
    output_log_bytes,
    wait_for_status,
    wait_until_done,
)
from remote_run_local.service.host_ops import (
    op_bind,
    op_bind_inspect,
    op_bind_rm,
    op_host_add_probe,
    op_host_ls,
    op_host_probe,
    op_host_rm,
    op_host_upsert,
)
from remote_run_local.service.run_ops import (
    _resolve_run_target,
    _select_host_for_run_op,
    op_cancel,
    op_logs,
    op_prune,
    op_ps,
    op_pull,
    op_ssh_interactive,
    op_ssh_sessions,
    op_tunnel,
    parse_tunnel_spec,
)
from remote_run_local.service.skill_ops import (
    locate_skill_source,
    op_skill_install,
    op_skill_path,
)
from remote_run_local.service.state import (
    _annotate_active_run_details,
    _doctor_fallback_eligible,
    _is_transient_transport_error,
    _lookup_run_hint,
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
    "locate_skill_source",
    "op_bind",
    "op_bind_inspect",
    "op_bind_rm",
    "op_cancel",
    "op_doctor",
    "op_host_add_probe",
    "op_host_ls",
    "op_host_probe",
    "op_host_rm",
    "op_host_upsert",
    "op_logs",
    "op_prune",
    "op_ps",
    "op_pull",
    "op_push",
    "op_run",
    "op_shell",
    "op_skill_install",
    "op_skill_path",
    "op_ssh_interactive",
    "op_ssh_sessions",
    "op_sync",
    "op_tunnel",
    "output_log_bytes",
    "parse_tunnel_spec",
    "probe_host_capabilities",
    "resolve_config_path",
    "shell_doctor_host",
    "wait_for_status",
    "wait_until_done",
]
