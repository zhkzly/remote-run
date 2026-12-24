"""Local run-index persistence, target resolution, config path lookup, and transient error classification."""
from __future__ import annotations

from contextlib import suppress
import fcntl
import json
import os
from pathlib import Path

from remote_run_local.config import (
    default_hosts_config_path,
    derive_project_id,
    ephemeral_host_entry,
    is_safe_project_dir,
    load_hosts_config,
    load_hosts_config_optional,
    resolve_effective_config,
    resolve_project_files,
    resolve_repo_context,
    select_host_from_catalog,
)
from remote_run_local.core import RemoteProtocolError, identifier, private_directory


class _LocalOutputError(RuntimeError):
    """Raised when local stdout pipe closes or output writing fails (never retry remote submit)."""


def resolve_config_path(config: str | Path | None = None) -> Path:
    if config:
        return Path(config).expanduser()
    return default_hosts_config_path()


def state_dir() -> Path:
    raw = os.environ.get("XDG_STATE_HOME", "").strip()
    base = Path(raw) if (raw and os.path.isabs(raw)) else (Path.home() / ".local" / "state")
    return base / "remote-run"


def run_index_path() -> Path:
    return state_dir() / "run-index.jsonl"


def append_run_index(record: dict) -> None:
    """Append a confirmed run submission entry to XDG local run-index.jsonl (0600)."""
    sdir = state_dir()
    private_directory(sdir)
    idx_path = sdir / "run-index.jsonl"
    fd = os.open(idx_path, os.O_WRONLY | os.O_CREAT | os.O_APPEND | os.O_NOFOLLOW, 0o600)
    try:
        os.fchmod(fd, 0o600)
        fcntl.flock(fd, fcntl.LOCK_EX)
        line = json.dumps(record, allow_nan=False, separators=(",", ":")) + "\n"
        data = line.encode("utf-8")
        view = memoryview(data)
        while view:
            written = os.write(fd, view)
            view = view[written:]
    finally:
        with suppress(OSError):
            fcntl.flock(fd, fcntl.LOCK_UN)
        os.close(fd)


def read_run_index() -> list[dict]:
    """Return local run-index entries ordered newest-first, ignoring malformed lines."""
    idx_path = run_index_path()
    try:
        if idx_path.is_symlink() or not idx_path.is_file():
            return []
        lines = idx_path.read_text(encoding="utf-8", errors="replace").splitlines()
    except OSError:
        return []
    entries: list[dict] = []
    for raw in reversed(lines):
        if not raw.strip():
            continue
        with suppress(json.JSONDecodeError, TypeError, ValueError):
            obj = json.loads(raw)
            if isinstance(obj, dict) and isinstance(obj.get("run_id"), str):
                entries.append(obj)
    return entries


def _safe_repo_project_id(repo_dir: Path | None) -> str:
    if repo_dir is None or not is_safe_project_dir(repo_dir):
        return ""
    try:
        repo_ctx = resolve_repo_context(repo_dir)
        layers = [("project", cfg) for cfg in resolve_project_files(repo_ctx) if cfg]
        pid, _ = derive_project_id(repo_ctx, layers)
        return pid
    except ValueError:
        return ""


def resolve_run_target(
    target: str,
    *,
    config_path: Path,
    repo_dir: Path | None = None,
    cli_host: str | None = None,
    all_projects: bool = False,
) -> tuple[dict, dict | None, str]:
    """Resolve `last | run_id | label | unique prefix` to `(host_cfg, resolved_or_none, exact_run_id)`."""
    if not isinstance(target, str) or not target or any(ord(c) < 32 for c in target):
        raise ValueError(f"Invalid run target: {target!r}")
    default_host, hosts = load_hosts_config_optional(config_path)
    proj_id = "" if all_projects else _safe_repo_project_id(repo_dir)
    entries = read_run_index()

    scoped = entries
    if proj_id and not all_projects:
        scoped = [e for e in scoped if e.get("project_id") == proj_id]
    if cli_host:
        scoped = [e for e in scoped if e.get("host") == cli_host or e.get("ephemeral_ssh") == cli_host]

    matched: dict | None = None
    if target == "last":
        if not scoped:
            scope_msg = "this project" if (proj_id and not all_projects) else "any project"
            raise ValueError(f"No recent run found in local run index for {scope_msg}")
        matched = scoped[0]
    else:
        exact_id = [e for e in scoped if e.get("run_id") == target]
        if exact_id:
            matched = exact_id[0]
        else:
            label_hits = [e for e in scoped if e.get("label") == target]
            if label_hits:
                matched = label_hits[0]
            else:
                pref_hits: dict[str, dict] = {}
                for e in scoped:
                    rid = e.get("run_id", "")
                    if rid.startswith(target) and rid not in pref_hits:
                        pref_hits[rid] = e
                if len(pref_hits) > 1:
                    cands = ", ".join(list(pref_hits)[:5])
                    raise ValueError(f"Ambiguous run target {target!r}; matches: {cands}")
                if len(pref_hits) == 1:
                    matched = next(iter(pref_hits.values()))

    if matched is not None:
        exact_rid = identifier(matched["run_id"], "run_id")
        matched_eph = matched.get("ephemeral_ssh") or ""
        if cli_host and matched_eph and cli_host == matched.get("host"):
            eff_host_name = matched_eph
        else:
            eff_host_name = cli_host or matched_eph or matched.get("host") or ""
        if eff_host_name and eff_host_name in hosts:
            if repo_dir is not None and proj_id:
                with suppress(ValueError):
                    res = resolve_effective_config(
                        config_path, repo_dir=repo_dir, cli_host=eff_host_name,
                        inspect_git_refs=False, allow_ephemeral=True, validate_gpus=False,
                    )
                    return res["host"], res, exact_rid
            return hosts[eff_host_name], None, exact_rid
        if cli_host or matched.get("ephemeral_ssh") or (eff_host_name and "@" in eff_host_name):
            return ephemeral_host_entry(eff_host_name), None, exact_rid
        if eff_host_name:
            raise ValueError(
                f"Run {exact_rid} belongs to unavailable host {eff_host_name!r}; re-add it or pass --host"
            )

    if target == "last":
        raise ValueError("No recent run found in local run index")

    # Fallback: explicit run_id not present in local run-index.jsonl.
    exact_rid = identifier(target, "run_id")
    if repo_dir is not None and proj_id and (hosts or cli_host):
        res = resolve_effective_config(
            config_path, repo_dir=repo_dir, cli_host=cli_host,
            inspect_git_refs=False, allow_ephemeral=True, validate_gpus=False,
        )
        return res["host"], res, exact_rid
    if not hosts and not cli_host:
        load_hosts_config(config_path)
    selected, _ = select_host_from_catalog(default_host, hosts, cli_host=cli_host, allow_ephemeral=True)
    return selected, None, exact_rid


_NON_TRANSIENT_MARKERS = (
    "permission denied",
    "host key verification failed",
    "too many authentication failures",
    "could not resolve hostname",
    "unsupported protocol version",
    "belongs to a different request",
    "invalid",
    "no such run",
)
_TRANSIENT_MARKERS = (
    "exited 255",
    "connection reset",
    "connection closed",
    "connection timed out",
    "broken pipe",
    "mux",
    "timed out",
    "could not read the remote worker reply",
)


def is_transient_transport_error(exc: Exception) -> bool:
    if isinstance(exc, (_LocalOutputError, BrokenPipeError, ValueError, KeyboardInterrupt)):
        return False
    if isinstance(exc, (TimeoutError, RemoteProtocolError)):
        return True
    msg = str(exc).lower()
    if any(m in msg for m in _NON_TRANSIENT_MARKERS):
        return False
    return any(m in msg for m in _TRANSIENT_MARKERS)
