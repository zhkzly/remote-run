"""Persistent local Direct Shell Plane session store (0700 dirs, 0600 files, endpoint-pinned)."""
from __future__ import annotations

import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import stat
import time

from remote_run_local import transport
from remote_run_local.core import (
    check_directory_chain,
    identifier,
    ignored_env_key,
    open_lock,
    valid_env_key,
    write_private_text,
)
from remote_run_local.shell.protocol import _json_safe_text

MAX_SESSION_FILE_BYTES = 256 * 1024


class CorruptSessionState(ValueError):
    """Structural session JSON corruption (self-healing), distinct from security refusals."""


class SessionStateTooLarge(ValueError):
    """Serialized session JSON exceeds MAX_SESSION_FILE_BYTES (non-fatal after command completion)."""


def host_endpoint_pin(host: dict) -> str:
    return f"{host['ssh']}|{host.get('port') or ''}"


def shell_config_id(config_path: str | Path) -> str:
    """Stable id for one hosts.toml config file (canonical resolved path, not content)."""
    try:
        canonical = str(Path(config_path).expanduser().resolve())
    except OSError:
        canonical = os.path.abspath(os.path.expanduser(str(config_path)))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:16]


def _ensure_private_dir(path: Path) -> None:
    check_directory_chain(path, "Shell state directory", trusted=True)
    owned_base = transport.local_state_dir("shell").parent
    try:
        rel = path.relative_to(owned_base)
    except ValueError:
        chain = [path]
    else:
        chain = [owned_base]
        cursor = owned_base
        for part in rel.parts:
            cursor = cursor / part
            chain.append(cursor)
    missing_parents: list[Path] = []
    cursor = chain[0].parent
    while not cursor.exists() and cursor.parent != cursor:
        missing_parents.append(cursor)
        cursor = cursor.parent
    for item in reversed(missing_parents):
        try:
            os.mkdir(item, 0o700)
        except FileExistsError:
            pass
    for item in chain:
        if not item.exists():
            try:
                os.mkdir(item, 0o700)
            except FileExistsError:
                pass
        try:
            fd = os.open(item, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        except OSError as exc:
            raise ValueError(f"Unsafe shell state directory: {item} ({exc})") from exc
        try:
            info = os.fstat(fd)
            if info.st_uid != os.geteuid():
                raise ValueError(f"Unsafe shell state directory ownership: {item}")
            if info.st_mode & 0o077:
                os.fchmod(fd, 0o700)
        finally:
            os.close(fd)


def _verify_private_dir_readonly(path: Path) -> None:
    """Strictly read-only verification of an existing shell state directory (zero mkdir/chmod)."""
    check_directory_chain(path, "Shell state directory", trusted=True)
    try:
        fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    except OSError as exc:
        raise ValueError(f"Unsafe shell state directory: {path} ({exc})") from exc
    try:
        info = os.fstat(fd)
        if info.st_uid != os.geteuid():
            raise ValueError(f"Unsafe shell state directory ownership: {path}")
        if info.st_mode & 0o077:
            raise ValueError(f"Unsafe shell state directory permissions (must be 0700): {path}")
    finally:
        os.close(fd)


def shell_state_dir(config_id: str, host_name: str) -> Path:
    return transport.local_state_dir("shell") / config_id / host_name


def session_file_path(config_id: str, host_name: str, session: str) -> Path:
    return shell_state_dir(config_id, host_name) / f"{session}.json"


def session_lock_path(config_id: str, host_name: str, session: str) -> Path:
    return shell_state_dir(config_id, host_name) / f"{session}.lock"


def _read_session_file(path: Path) -> dict:
    try:
        st = path.lstat()
    except FileNotFoundError:
        raise
    if stat.S_ISLNK(st.st_mode):
        raise ValueError(f"Refusing symlink session state file: {path}")
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | getattr(os, "O_NONBLOCK", 0))
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode):
            raise ValueError(f"Session state must be a regular file: {path}")
        if info.st_uid != os.geteuid():
            raise ValueError(f"Unsafe session state file ownership: {path}")
        if info.st_size > MAX_SESSION_FILE_BYTES:
            raise ValueError(f"Session state file is oversize (>{MAX_SESSION_FILE_BYTES} bytes): {path}")
        if info.st_mode & 0o077:
            raise ValueError(f"Unsafe session state file permissions (must be 0600): {path}")
    except BaseException:
        os.close(fd)
        raise
    with os.fdopen(fd, "rb") as fh:
        raw = fh.read(MAX_SESSION_FILE_BYTES + 1)
    if len(raw) > MAX_SESSION_FILE_BYTES:
        raise ValueError(f"Session state file is oversize (>{MAX_SESSION_FILE_BYTES} bytes): {path}")
    try:
        obj = json.loads(raw.decode("utf-8"))
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        raise CorruptSessionState(str(exc)) from exc
    if not isinstance(obj, dict):
        raise CorruptSessionState("Session state must be a JSON object")
    return obj


def _write_session_file(path: Path, data: dict) -> None:
    _ensure_private_dir(path.parent)
    if path.is_symlink():
        raise ValueError(f"Refusing symlink session state file: {path}")
    text = json.dumps(data, ensure_ascii=True, allow_nan=False, indent=2) + "\n"
    if len(text.encode("utf-8")) > MAX_SESSION_FILE_BYTES:
        raise SessionStateTooLarge(f"Session state would exceed {MAX_SESSION_FILE_BYTES} bytes: {path}")
    write_private_text(path, text)
    st = path.lstat()
    if stat.S_ISLNK(st.st_mode) or not stat.S_ISREG(st.st_mode):
        raise ValueError(f"Unsafe session state file after write: {path}")
    if st.st_mode & 0o077:
        os.chmod(path, 0o600)


def _open_session_lock(lock_path: Path):
    if lock_path.is_symlink():
        raise ValueError(f"Refusing symlink session lock file: {lock_path}")
    try:
        return open_lock(lock_path)
    except OSError as exc:
        raise ValueError(f"Unsafe session lock file: {lock_path} ({exc})") from exc


def _acquire_session_lock(lock_path: Path, timeout_sec: float):
    """Return (lock_file, acquired). Caller must close lock_file."""
    _ensure_private_dir(lock_path.parent)
    lock_file = _open_session_lock(lock_path)
    deadline = time.monotonic() + float(timeout_sec)
    try:
        while True:
            try:
                fcntl.flock(lock_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
                return lock_file, True
            except BlockingIOError:
                if time.monotonic() >= deadline:
                    return lock_file, False
                time.sleep(0.02)
    except BaseException:
        try:
            lock_file.close()
        except OSError:
            pass
        raise


def _sanitize_state(raw: dict, endpoint: str, session: str, host_name: str) -> dict:
    """Validate and normalize a loaded state dict (only endpoint-matched state is used)."""
    env: dict[str, str] = {}
    raw_env = raw.get("env")
    if isinstance(raw_env, dict):
        for k, v in raw_env.items():
            if (
                isinstance(k, str)
                and isinstance(v, str)
                and "\0" not in v
                and valid_env_key(k)
                and not ignored_env_key(k)
            ):
                env[k] = v
    unset = []
    raw_unset = raw.get("unset")
    if isinstance(raw_unset, list):
        for k in raw_unset:
            if isinstance(k, str) and valid_env_key(k) and not ignored_env_key(k) and k not in unset:
                unset.append(k)
    for k in list(env):
        if k in unset:
            unset.remove(k)
    raw_cwd = raw.get("cwd")
    cwd = raw_cwd if (isinstance(raw_cwd, str) and "\0" not in raw_cwd) else ""
    umask = raw.get("umask") if isinstance(raw.get("umask"), str) else ""
    if umask and not re.fullmatch(r"[0-7]{3,4}", umask):
        umask = ""
    return {
        "version": 1,
        "session": session,
        "host": host_name,
        "host_endpoint": endpoint,
        "cwd": cwd,
        "umask": umask,
        "env": env,
        "unset": sorted(unset),
        "updated_at": raw.get("updated_at") if isinstance(raw.get("updated_at"), str) else "",
    }


def _empty_session_state(endpoint: str, session: str, host_name: str) -> dict:
    return {
        "version": 1,
        "session": session,
        "host": host_name,
        "host_endpoint": endpoint,
        "cwd": "",
        "umask": "",
        "env": {},
        "unset": [],
        "updated_at": "",
    }


def _corrupt_session_row(name: str, error: object) -> dict:
    return {
        "name": name,
        "session": name,
        "status": "corrupt",
        "error": str(error),
        "endpoint_matches": False,
    }


def _session_row(state: dict, *, name: str, endpoint_matches: bool, reset_reason: str = "") -> dict:
    row = {
        "name": name,
        "session": name,
        "cwd": _json_safe_text(state["cwd"]),
        "umask": state["umask"],
        "env_keys": sorted(state["env"].keys()),
        "unset": list(state["unset"]),
        "endpoint_matches": endpoint_matches,
        "updated_at": state["updated_at"],
    }
    if reset_reason:
        row["reset_reason"] = reset_reason
    return row


def list_shell_sessions(host_cfg: dict, config_id: str, config_path: Path) -> dict:
    endpoint = host_endpoint_pin(host_cfg)
    sdir = shell_state_dir(config_id, host_cfg["name"])
    sessions: list[dict] = []
    if sdir.is_symlink():
        raise ValueError(f"Refusing symlink shell state directory: {sdir}")
    if sdir.exists() and not sdir.is_dir():
        raise ValueError(f"Shell state path is not a directory: {sdir}")
    if sdir.is_dir():
        _verify_private_dir_readonly(sdir)
        for path in sorted(sdir.glob("*.json")):
            name = path.stem
            try:
                raw = _read_session_file(path)
            except FileNotFoundError:
                continue
            except CorruptSessionState as exc:
                sessions.append(_corrupt_session_row(name, exc))
                continue
            except ValueError:
                raise
            except (json.JSONDecodeError, UnicodeDecodeError, OSError) as exc:
                sessions.append(_corrupt_session_row(name, exc))
                continue
            if raw.get("host_endpoint") != endpoint:
                state = _sanitize_state(raw, endpoint, name, host_cfg["name"])
                sessions.append(_session_row(
                    state, name=name, endpoint_matches=False, reset_reason="endpoint_changed",
                ))
                continue
            state = _sanitize_state(raw, endpoint, name, host_cfg["name"])
            sessions.append(_session_row(state, name=name, endpoint_matches=True))
    return {
        "scope": "shell",
        "config_path": str(config_path),
        "config_id": config_id,
        "host": host_cfg["name"],
        "sessions": sessions,
        "count": len(sessions),
    }


def _reset_result(host_cfg: dict, config_path: Path, session: str, *, existed: bool) -> dict:
    return {
        "scope": "shell",
        "reset": True,
        "name": session,
        "session": session,
        "host": host_cfg["name"],
        "config_path": str(config_path),
        "existed": existed,
    }


def reset_shell_session(host_cfg: dict, config_id: str, name: str, config_path: Path) -> dict:
    session = identifier(name, "session")
    sdir = shell_state_dir(config_id, host_cfg["name"])
    if sdir.is_symlink():
        raise ValueError(f"Refusing symlink shell state directory: {sdir}")
    if not sdir.exists():
        return _reset_result(host_cfg, config_path, session, existed=False)
    if not sdir.is_dir():
        raise ValueError(f"Shell state path is not a directory: {sdir}")
    check_directory_chain(sdir, "Shell state directory", trusted=True)
    _ensure_private_dir(sdir)
    lock_path = sdir / f"{session}.lock"
    target = sdir / f"{session}.json"
    lock_file = None
    try:
        lock_file = _open_session_lock(lock_path)
        try:
            fcntl.flock(lock_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise ValueError(
                f"session_busy: Session {session!r} is active on host {host_cfg['name']!r}; retry after it finishes."
            ) from exc
        if target.is_symlink():
            raise ValueError(f"Refusing symlink session state file: {target}")
        existed = target.is_file()
        target.unlink(missing_ok=True)
        return _reset_result(host_cfg, config_path, session, existed=existed)
    finally:
        if lock_file is not None:
            try:
                lock_file.close()
            except OSError:
                pass
