"""Shared zero-dependency primitives, validators, and protocol constants for remote-run v3 (Py3.8+ safe)."""
from __future__ import annotations

from contextlib import ExitStack, contextmanager, suppress
from datetime import datetime, timezone
import errno
from fnmatch import fnmatchcase
import functools
import grp
import hashlib
from hashlib import sha256
import json
import os
from pathlib import Path, PurePosixPath
import pwd
import re
import shutil
import signal
import stat
import subprocess
import tempfile
import time

PROTOCOL_VERSION = 3
MARKER_VERSION = 3
CONTROL_REPLY = "__REMOTE_RUN_REPLY__:"
STREAM_EVENT_PREFIX = "__REMOTE_RUN_STREAM__:"
DEFAULT_REMOTE_ROOT = "~/.local/share/remote-run-v3"

ROOT_MARKER = ".remote-run-root.json"
WORKSPACE_MARKER = ".remote-run-workspace.json"
SYNCED_MANIFEST = ".remote-run-synced.json"
RUN_MARKER = ".remote-run-job.json"
PULL_STAGE_MARKER = ".remote-run-pull-stage.json"
CONTROL_ROOT_FILES = {ROOT_MARKER, WORKSPACE_MARKER, SYNCED_MANIFEST, RUN_MARKER}

HARD_EXCLUDED_COMPONENTS = {
    ".git", ".ssh", ".aws", ".gnupg", ".kube", ".docker",
    ".netrc", ".pypirc", ".npmrc", ".pki", ".env", ".env.local",
    ".remote-run-pulls",
}
HARD_EXCLUDED_ROOT_FILES = {".remote-run.toml", ".remote-run.local.toml"}
ENV_TEMPLATE_ALLOWLIST = {".env.example", ".env.sample", ".env.template"}
_SHA256_HEX_RE = re.compile(r"^[0-9a-f]{64}$")


class RemoteProtocolError(RuntimeError):
    """Raised when remote worker framing/reply fails (eligible for transient transport retry)."""

TERMINAL = {"completed", "failed", "interrupted", "cancelled", "timed_out", "busy"}
POSIX_ENV_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
IDENT_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$")
RESERVED_ENV_KEYS = {"PATH", "BASH_ENV", "VIRTUAL_ENV"}
SKIP_SSH_BASELINE_ENV = {"_", "PWD", "OLDPWD", "SHLVL", "BASH_EXECUTION_STRING", "PPID", "PATH", "BASH_ENV"}

MAX_LOG_TAIL_BYTES = 4 * 1024 * 1024

HOST_SSH_MUX_VALUES = ("managed", "config", "off")
DEFAULT_SSH_MUX = "managed"


# === Pure Validators & Pathname Matching ===

def now() -> str:
    return datetime.now(timezone.utc).isoformat()


def identifier(value: object, label: str = "name") -> str:
    if not isinstance(value, str) or not IDENT_RE.fullmatch(value):
        raise ValueError(
            f"Invalid {label} {value!r}; use 1-64 letters, numbers, dots, hyphens or underscores"
        )
    return value


def clean_label(value: object, label: str = "label") -> str:
    val = identifier(value, label)
    if val == "last":
        raise ValueError("label cannot be 'last' (reserved for the most recent run shorthand)")
    return val


def command_preview(argv: list[str] | None, shell: str = "", *, max_len: int = 80) -> str:
    """Compact single-line sanitized preview of a run's command for ps/status display."""
    raw = ""
    if argv:
        raw = " ".join(a for a in argv if isinstance(a, str) and a)
    elif isinstance(shell, str) and shell:
        fallback_line = ""
        for line in shell.splitlines():
            stripped = line.strip()
            if not stripped or stripped.startswith("#"):
                continue
            if not fallback_line:
                fallback_line = stripped
            if re.fullmatch(r"set\s+[-+][A-Za-z0-9\s-]+", stripped):
                continue
            raw = stripped
            break
        if not raw:
            raw = fallback_line or shell.strip()
    cleaned = " ".join("".join(ch if 32 <= ord(ch) != 127 else " " for ch in raw).split())
    if len(cleaned) > max_len:
        return cleaned[: max(1, max_len - 1)] + "…"
    return cleaned


def posix_env_name(value: object, label: str = "environment variable") -> str:
    if not isinstance(value, str) or not POSIX_ENV_RE.fullmatch(value):
        raise ValueError(f"Invalid {label} name {value!r}; must match [A-Za-z_][A-Za-z0-9_]*")
    return value


def _valid_sha256(value: object) -> str:
    return value if isinstance(value, str) and bool(_SHA256_HEX_RE.fullmatch(value)) else ""


def is_hard_excluded(
    rel: str,
    *,
    extra_blocked: set[str] = frozenset(),
    extra_blocked_prefixes: tuple[str, ...] = (),
) -> bool:
    norm = rel.strip("/")
    if not norm or norm in extra_blocked or norm in CONTROL_ROOT_FILES or norm in HARD_EXCLUDED_ROOT_FILES:
        return True
    if any(norm == p or norm.startswith(p + "/") for p in extra_blocked_prefixes):
        return True
    parts = norm.split("/")
    if parts[0].startswith(".remote-run-gc-"):
        return True
    for part in parts:
        if (
            part in HARD_EXCLUDED_COMPONENTS
            or (part.startswith(".env.") and part not in ENV_TEMPLATE_ALLOWLIST)
        ):
            return True
    return False


def check_env_map(
    mapping: object,
    label: str,
    *,
    reject_reserved: bool = True,
    gpu_managed: bool = False,
) -> dict[str, str]:
    if not isinstance(mapping, dict):
        raise ValueError(f"{label} must be a mapping of environment variable names to strings")
    out: dict[str, str] = {}
    for k, v in mapping.items():
        name = posix_env_name(k, label)
        if not isinstance(v, str) or "\0" in v:
            raise ValueError(f"{label}.{name} must be a string without NUL")
        if reject_reserved:
            if name in RESERVED_ENV_KEYS or name.startswith(("REMOTE_RUN_", "__RR_", "__rr_")):
                raise ValueError(
                    f"{label} cannot set reserved variable {name!r} "
                    "(use 'path'/'venv' instead; REMOTE_RUN_*, BASH_ENV, PATH, and VIRTUAL_ENV are managed)"
                )
            if gpu_managed and name == "CUDA_VISIBLE_DEVICES":
                raise ValueError(
                    f"{label} cannot set CUDA_VISIBLE_DEVICES on a GPU-managed run; use --gpu"
                )
        out[name] = v
    return out


def remote_path(value: object, label: str = "path") -> str:
    if not isinstance(value, str) or not value or any(ord(c) < 32 for c in value):
        raise ValueError(f"Expected remote {label} starting with '/' or '~/': {value!r}")
    if ":" in value and (label in ("path", "path entry", "root") or label.endswith(".root")):
        raise ValueError(f"Remote {label} cannot contain ':': {value!r}")
    if value.startswith("~/"):
        sub = value[2:]
        p = PurePosixPath(sub)
        if not sub or p.is_absolute() or ".." in p.parts:
            raise ValueError(f"Expected safe remote {label} under '~/': {value!r}")
        norm = p.as_posix().strip("/")
        if not norm or norm == ".":
            raise ValueError(f"Refusing bare home directory '~/' as remote {label}")
        return f"~/{norm}"
    if value.startswith("~"):
        raise ValueError(
            f"Use '~/subdir' (not bare {value!r}) or an absolute path like '/opt/bin' for remote {label}"
        )
    if not value.startswith("/") or value.startswith("//") or ".." in PurePosixPath(value).parts:
        raise ValueError(f"Expected absolute remote {label} (or '~/subdir') without '..': {value!r}")
    norm = str(PurePosixPath(value))
    if norm == "/":
        raise ValueError(f"Refusing filesystem root '/' as remote {label}")
    return norm


def expand_remote_path(value: str, label: str = "path") -> str:
    norm = remote_path(value, label)
    if norm.startswith("~/"):
        return str(Path.home() / norm[2:])
    return norm


def join_remote_path(base: str, *parts: str) -> str:
    clean_base = remote_path(base, "path").rstrip("/")
    tail = "/".join(p.strip("/") for p in parts if p.strip("/"))
    return f"{clean_base}/{tail}" if tail else clean_base


def rel_path(value: object, label: str = "relative path") -> str:
    if not isinstance(value, str) or not value or any(ord(c) < 32 for c in value):
        raise ValueError(f"Invalid {label}: {value!r}")
    if "\\" in value:
        raise ValueError(f"Expected POSIX relative {label} without backslashes: {value!r}")
    p = PurePosixPath(value)
    if p.is_absolute() or ".." in p.parts or value in (".", "./"):
        raise ValueError(f"Expected safe relative {label}: {value!r}")
    norm = p.as_posix().strip("/")
    if not norm or norm == ".":
        raise ValueError(f"Invalid {label}: {value!r}")
    return norm


def validate_path_entry(value: object, label: str, *, allow_relative: bool = False) -> str:
    if not isinstance(value, str) or not value or any(ord(c) < 32 for c in value) or ":" in value:
        raise ValueError(f"Invalid {label} {value!r}; must be non-empty without ':' or control chars")
    if value.startswith("/") or value.startswith("~"):
        return remote_path(value, label)
    if allow_relative:
        return rel_path(value, label)
    raise ValueError(f"Expected absolute or '~/...' {label}: {value!r}")


def validate_pattern(value: object, label: str = "pattern") -> str:
    if not isinstance(value, str) or not value or any(ord(c) < 32 for c in value):
        raise ValueError(f"Invalid {label}: {value!r}")
    if value.startswith("/") or value.startswith("!") or "\\" in value:
        raise ValueError(
            f"Invalid {label} {value!r}; use root-relative POSIX patterns without leading '/', '!' or '\\'"
        )
    dir_only = value.endswith("/")
    body = value.rstrip("/")
    if not body:
        raise ValueError(f"Invalid {label}: {value!r}")
    parts = body.split("/")
    if any(part in ("", ".", "..") for part in parts):
        raise ValueError(f"Invalid {label} {value!r}; empty segments, '.' and '..' are not allowed")
    for part in parts:
        if "**" in part and part != "**":
            raise ValueError(f"Invalid {label} {value!r}; '**' must be a complete path segment")
    return body + ("/" if dir_only else "")


def _match_segments(path_parts: tuple[str, ...], pat_parts: tuple[str, ...]) -> bool:
    memo: dict[tuple[int, int], bool] = {}

    def dp(i: int, j: int) -> bool:
        key = (i, j)
        if key in memo:
            return memo[key]
        if j == len(pat_parts):
            res = i == len(path_parts)
        elif pat_parts[j] == "**":
            res = dp(i, j + 1) or (i < len(path_parts) and dp(i + 1, j))
        elif i < len(path_parts) and fnmatchcase(path_parts[i], pat_parts[j]):
            res = dp(i + 1, j + 1)
        else:
            res = False
        memo[key] = res
        return res

    return dp(0, 0)


def match_pattern(rel: str, pattern: str) -> bool:
    """Match root-relative POSIX path against validated glob pattern."""
    dir_only = pattern.endswith("/")
    pat_parts = tuple(pattern.rstrip("/").split("/"))
    path_parts = tuple(rel.strip("/").split("/"))
    if not path_parts or path_parts == ("",):
        return False
    if dir_only:
        for end in range(1, len(path_parts) + 1):
            if _match_segments(path_parts[:end], pat_parts):
                return True
        return False
    return _match_segments(path_parts, pat_parts)


def validate_gpu_indices(values: object, label: str = "gpus") -> list[int]:
    if not isinstance(values, list):
        raise ValueError(f"{label} must be a list of non-negative integers")
    out: list[int] = []
    seen: set[int] = set()
    for item in values:
        if isinstance(item, bool) or not isinstance(item, int) or item < 0:
            raise ValueError(f"{label} must contain non-negative integers, got {item!r}")
        if item in seen:
            raise ValueError(f"{label} contains duplicate GPU index: {item}")
        seen.add(item)
        out.append(item)
    return out


def parse_gpu_spec(raw: object, label: str = "gpus") -> dict:
    """Parse None | dict | 'auto' | 'auto:N' | 'none' | '0,1' | [0, 1] into canonical GPU spec."""
    if raw is None:
        return {"mode": "none", "indices": [], "count": 0}
    if isinstance(raw, dict):
        mode = raw.get("mode")
        if mode == "none":
            return {"mode": "none", "indices": [], "count": 0}
        if mode == "auto":
            cnt = raw.get("count", 1)
            if type(cnt) is not int or cnt < 1:
                raise ValueError(f"Invalid {label} count: {cnt!r}")
            return {"mode": "auto", "indices": [], "count": cnt}
        if mode == "explicit":
            idxs = validate_gpu_indices(raw.get("indices", []), label)
            if not idxs:
                raise ValueError(f"Explicit {label} cannot be empty")
            return {"mode": "explicit", "indices": idxs, "count": len(idxs)}
        raise ValueError(f"Invalid {label} dict mode: {raw!r}")
    if isinstance(raw, list):
        if not raw:
            return {"mode": "none", "indices": [], "count": 0}
        idxs = validate_gpu_indices(raw, label)
        return {"mode": "explicit", "indices": idxs, "count": len(idxs)}
    if isinstance(raw, str):
        text = raw.strip()
        low = text.lower()
        if not text:
            raise ValueError(f"{label} cannot be empty; use 'auto', 'auto:N', 'none', or '0,1'")
        if low == "none":
            return {"mode": "none", "indices": [], "count": 0}
        if low == "auto":
            return {"mode": "auto", "indices": [], "count": 1}
        if low.startswith("auto:"):
            cnt_s = low[len("auto:"):]
            if not cnt_s.isdigit() or int(cnt_s) < 1:
                raise ValueError(f"Invalid {label} {raw!r}; expected 'auto:<positive int>' (e.g. 'auto:2')")
            return {"mode": "auto", "indices": [], "count": int(cnt_s)}
        parts: list[int] = []
        for tok in text.split(","):
            p = tok.strip()
            if not p.isdigit():
                raise ValueError(
                    f"Invalid {label} {raw!r}; expected 'auto', 'auto:N', 'none', or GPU indices like '0,1'"
                )
            parts.append(int(p))
        idxs = validate_gpu_indices(parts, label)
        return {"mode": "explicit", "indices": idxs, "count": len(idxs)}
    raise ValueError(f"{label} must be 'auto', 'auto:N', 'none', or a list of GPU indices (got {raw!r})")


def format_gpu_spec(spec: dict | None) -> str:
    if not isinstance(spec, dict) or spec.get("mode") == "none":
        return "none"
    if spec.get("mode") == "auto":
        cnt = int(spec.get("count", 1))
        return "auto" if cnt == 1 else f"auto:{cnt}"
    idxs = spec.get("indices") or []
    return ",".join(str(int(x)) for x in idxs) if idxs else "none"


_PRIORITY_NAMES = {"low": -10, "normal": 0, "high": 10}


def parse_priority(raw: object, label: str = "priority") -> int:
    if raw is None:
        return 0
    if isinstance(raw, bool):
        raise ValueError(f"{label} must be 'low', 'normal', 'high', or an integer in -100..100")
    if isinstance(raw, int):
        val = raw
    elif isinstance(raw, str):
        low = raw.strip().lower()
        if low in _PRIORITY_NAMES:
            return _PRIORITY_NAMES[low]
        try:
            val = int(low, 10)
        except ValueError as exc:
            raise ValueError(
                f"Invalid {label} {raw!r}; expected 'low', 'normal', 'high', or integer in -100..100"
            ) from exc
    else:
        raise ValueError(f"{label} must be 'low', 'normal', 'high', or an integer in -100..100")
    if not (-100 <= val <= 100):
        raise ValueError(f"{label} must be between -100 and 100 (got {val})")
    return val


def validate_host_ssh_mux(value: object, label: str = "ssh_mux") -> str:
    if not isinstance(value, str) or value not in HOST_SSH_MUX_VALUES:
        raise ValueError(f"{label} must be one of {', '.join(HOST_SSH_MUX_VALUES)} (got {value!r})")
    return value


# === Logging & UTF-8-Safe Slicing ===

def fold_cr(text: str) -> str:
    out = []
    for line in text.replace("\r\n", "\n").split("\n"):
        if "\r" in line:
            parts = [p for p in line.split("\r") if p != ""]
            out.append(parts[-1] if parts else "")
        else:
            out.append(line)
    if text.endswith("\n") and out and out[-1] == "":
        out.pop()
    return "\n".join(out)


def _utf8_expected_len(lead_byte: int) -> int:
    if lead_byte < 0x80:
        return 1
    if 0xC2 <= lead_byte <= 0xDF:
        return 2
    if 0xE0 <= lead_byte <= 0xEF:
        return 3
    if 0xF0 <= lead_byte <= 0xF4:
        return 4
    return 0


def _trailing_incomplete_utf8_len(data: bytes) -> int:
    """Return count (1..3) of trailing bytes that form a valid incomplete UTF-8 sequence."""
    n = len(data)
    if n == 0:
        return 0
    for back in range(1, min(3, n) + 1):
        b = data[n - back]
        if b < 0x80:
            return 0
        if 0x80 <= b <= 0xBF:
            continue
        expected = _utf8_expected_len(b)
        if expected > back:
            tail = data[n - back:]
            if all(0x80 <= c <= 0xBF for c in tail[1:]):
                if expected == 3 and len(tail) >= 2:
                    if (b == 0xE0 and tail[1] < 0xA0) or (b == 0xED and tail[1] >= 0xA0):
                        return 0
                if expected == 4 and len(tail) >= 2:
                    if (b == 0xF0 and tail[1] < 0x90) or (b == 0xF4 and tail[1] >= 0x90):
                        return 0
                return back
        return 0
    return 0


def read_log_slice(
    log_path: Path,
    *,
    offset: int | None = None,
    tail_bytes: int = 8192,
    active: bool = False,
) -> dict:
    if isinstance(tail_bytes, bool) or not isinstance(tail_bytes, int) or tail_bytes <= 0 or tail_bytes > MAX_LOG_TAIL_BYTES:
        raise ValueError(f"--tail must be between 1 and {MAX_LOG_TAIL_BYTES}")
    if offset is not None and (isinstance(offset, bool) or not isinstance(offset, int) or offset < 0):
        raise ValueError("offset must be non-negative")
    try:
        fd = os.open(log_path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except FileNotFoundError:
        return {"total_bytes": 0, "offset": 0, "next_offset": 0, "truncated": False, "ends_with_newline": False, "text": ""}
    with os.fdopen(fd, "rb") as f:
        info = os.fstat(f.fileno())
        if not stat.S_ISREG(info.st_mode):
            raise ValueError(f"Run log is not a regular file: {log_path}")
        if info.st_mode & 0o002:
            raise ValueError(f"Refusing world-writable run log: {log_path}")
        size = info.st_size
        if offset is not None:
            start = max(0, min(offset, size))
            f.seek(start)
            chunk = f.read(tail_bytes)
        elif size > tail_bytes:
            start = size - tail_bytes
            f.seek(start)
            chunk = f.read(tail_bytes)
            skip = 0
            while skip < min(3, len(chunk)) and (0x80 <= chunk[skip] <= 0xBF):
                skip += 1
            if skip:
                start += skip
                chunk = chunk[skip:]
            nl = chunk.find(b"\n")
            if nl != -1 and nl + 1 < len(chunk):
                start += nl + 1
                chunk = chunk[nl + 1:]
        else:
            start = 0
            chunk = f.read(tail_bytes)

        more_in_file = (start + len(chunk)) < size
        if more_in_file or active:
            incomplete = _trailing_incomplete_utf8_len(chunk)
            if incomplete:
                if incomplete < len(chunk):
                    chunk = chunk[:-incomplete]
                elif more_in_file:
                    needed = _utf8_expected_len(chunk[0]) - len(chunk)
                    if needed > 0:
                        extra = f.read(needed)
                        cand = chunk + extra
                        valid_len = len(chunk)
                        for idx in range(len(chunk), len(cand)):
                            b = cand[idx]
                            if not (0x80 <= b <= 0xBF):
                                break
                            if idx == 1:
                                b0 = cand[0]
                                if (b0 == 0xE0 and b < 0xA0) or (b0 == 0xED and b >= 0xA0):
                                    break
                                if (b0 == 0xF0 and b < 0x90) or (b0 == 0xF4 and b >= 0x90):
                                    break
                            valid_len = idx + 1
                        chunk = cand[:valid_len]
                elif active:
                    chunk = b""

    next_offset = start + len(chunk)
    truncated = next_offset < size if offset is not None else (start > 0 or next_offset < size)
    decoded = chunk.decode("utf-8", errors="replace")
    return {
        "total_bytes": size,
        "offset": start,
        "next_offset": next_offset,
        "truncated": truncated,
        "ends_with_newline": decoded.endswith("\n"),
        "text": fold_cr(decoded),
    }


# === Security, Filesystem & Process Primitives ===

def read_json(path: Path):
    return json.loads(path.read_text(encoding="utf-8"))


def write_private_text(path: Path, value: str) -> None:
    fd, name = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=path.parent)
    temp = Path(name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            stream.write(value)
        temp.replace(path)
    finally:
        temp.unlink(missing_ok=True)


def write_json(path: Path, value) -> None:
    write_private_text(path, json.dumps(value, ensure_ascii=True, allow_nan=False, indent=2) + "\n")


def _has_other_local_passwd_gid(gid: int, euid: int) -> bool:
    """Bounded local /etc/passwd scan (zero NSS/LDAP calls) to detect shared primary GIDs."""
    gid_s = str(gid)
    uid_s = str(euid)
    try:
        with open("/etc/passwd", "rb") as fh:
            raw = fh.read(256 * 1024)
    except OSError:
        return False
    for line in raw.decode("utf-8", errors="replace").splitlines():
        if not line or line.startswith("#"):
            continue
        parts = line.split(":")
        if len(parts) >= 4 and parts[3] == gid_s and parts[2] != uid_s:
            return True
    return False


@functools.lru_cache(maxsize=16)
def is_single_user_group(gid: int, euid: int) -> bool:
    """O(1) User Private Group check without enumerating NSS/LDAP via pwd.getpwall()."""
    try:
        pw = pwd.getpwuid(euid)
        gr = grp.getgrgid(gid)
    except (KeyError, OSError):
        return False
    if pw.pw_gid != gid or gr.gr_name != pw.pw_name:
        return False
    if any(member != pw.pw_name for member in gr.gr_mem):
        return False
    return not _has_other_local_passwd_gid(gid, euid)


def path_is_relative_to(path: Path, base: Path) -> bool:
    """Python 3.8+ compatible Path.is_relative_to."""
    try:
        path.relative_to(base)
        return True
    except ValueError:
        return False


def sha256_stream(stream) -> str:
    """Python 3.8+ compatible streaming SHA-256 hex digest."""
    hasher = hashlib.sha256()
    while True:
        chunk = stream.read(65536)
        if not chunk:
            break
        hasher.update(chunk)
    return hasher.hexdigest()


def check_directory_chain(path: Path, label: str, *, trusted: bool = False) -> None:
    euid = os.geteuid()
    admin_uid = Path(path.anchor).stat().st_uid if trusted else None
    private_parent = False
    for part in (*reversed(path.parents), path):
        try:
            info = part.lstat()
        except FileNotFoundError:
            continue
        if not stat.S_ISDIR(info.st_mode):
            raise ValueError(f"{label} includes a symlink or non-directory: {part}")
        if trusted and not private_parent:
            sticky = bool(info.st_mode & stat.S_ISVTX)
            bad_owner = info.st_uid not in (0, admin_uid, euid)
            world_writable = bool(info.st_mode & 0o002) and not sticky
            group_writable = bool(info.st_mode & 0o020) and not sticky and not (
                info.st_uid == euid and is_single_user_group(info.st_gid, euid)
            )
            if bad_owner or world_writable or group_writable:
                raise ValueError(
                    f"{label} includes a directory writable by another user: {part} "
                    "(fix permissions or choose a root under your home directory)"
                )
        private_parent |= (
            info.st_uid == euid
            and not (info.st_mode & 0o001)
            and (not (info.st_mode & 0o010) or is_single_user_group(info.st_gid, euid))
        )


def private_directory(path: Path, *, create: bool = True, tighten: bool = True) -> bool:
    check_directory_chain(path, "Private directory", trusted=True)
    if create:
        path.mkdir(mode=0o700, parents=True, exist_ok=True)
    try:
        fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    except FileNotFoundError:
        if create:
            raise
        return False
    try:
        info = os.fstat(fd)
        if info.st_uid != os.geteuid():
            raise ValueError(f"Unsafe directory ownership or permissions: {path}")
        if info.st_mode & 0o077:
            if create and tighten:
                os.fchmod(fd, 0o700)
            elif not tighten:
                raise ValueError(f"Directory must be private (0700): {path}")
        return True
    finally:
        os.close(fd)


def open_lock(path: Path):
    fd = os.open(path, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600)
    info = os.fstat(fd)
    if (
        not stat.S_ISREG(info.st_mode)
        or info.st_uid != os.geteuid()
        or info.st_mode & 0o022
        or info.st_nlink != 1
    ):
        os.close(fd)
        raise ValueError(f"Unsafe lock file: {path}")
    return os.fdopen(fd, "r+b")


def run_cmd(argv: list[str], *, cwd=None, env=None, stdin=None, timeout: float = 30, trim: bool = True) -> str:
    completed = subprocess.run(
        argv, cwd=cwd, env=env, input=stdin, capture_output=True, text=True, timeout=timeout
    )
    if completed.returncode:
        detail = completed.stderr.strip() or completed.stdout.strip()
        raise RuntimeError(f"{argv[0]} exited {completed.returncode}: {detail[-1500:]}")
    return completed.stdout.strip() if trim else completed.stdout


def session_name(root: Path, run_id: str) -> str:
    return "rr-" + sha256((str(root) + "/" + run_id).encode()).hexdigest()[:20]


def pid_alive(pgid) -> bool:
    if type(pgid) is not int or pgid <= 0:
        return False
    try:
        os.killpg(pgid, 0)
        return True
    except (ProcessLookupError, OverflowError):
        return False
    except PermissionError:
        return True


def single_pid_alive(pid) -> bool:
    if type(pid) is not int or pid <= 0:
        return False
    try:
        os.kill(pid, 0)
        return True
    except (ProcessLookupError, OverflowError):
        return False
    except PermissionError:
        return True


@functools.lru_cache(maxsize=1)
def boot_id() -> str:
    try:
        return Path("/proc/sys/kernel/random/boot_id").read_text().strip()
    except OSError:
        return ""


def _read_proc_stat_fields(stat_path: Path) -> list[str]:
    """Parse fields after '(comm) ' from Linux /proc/*/stat using raw bytes."""
    raw = stat_path.read_bytes()
    tail = raw.rpartition(b") ")[2]
    if not tail:
        return []
    return tail.decode("ascii", errors="strict").split()


def process_identity(pid) -> list[str] | None:
    if type(pid) is not int or pid < 1 or not boot_id():
        return None
    try:
        fields = _read_proc_stat_fields(Path(f"/proc/{pid}/stat"))
        return [boot_id(), fields[19], fields[2], fields[3]]
    except (IndexError, OSError, UnicodeError):
        return None


def owns_process(pid, expected, *, group: bool = False) -> bool:
    if expected is None:
        if boot_id() or type(pid) is not int or pid < 1:
            return False
        if group:
            if not pid_alive(pid):
                return False
            try:
                return os.getpgid(pid) == pid
            except OSError:
                return True
        return single_pid_alive(pid)
    identity = process_identity(pid)
    return (
        identity is not None
        and identity == expected
        and (not group or identity[2:] == [str(pid), str(pid)])
    )


def worker_process_alive(state: dict) -> bool:
    return owns_process(state.get("worker_pid"), state.get("worker_identity"))


def run_process_alive(state: dict) -> bool:
    return worker_process_alive(state) or owns_process(
        state.get("child_pgid"), state.get("child_identity"), group=True
    )


# === Workspace File Traversal & Process-Group Helpers ===

@contextmanager
def workspace_file(workdir: Path, rel: str):
    parts = PurePosixPath(rel).parts
    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    with ExitStack() as stack:
        directory = os.open(workdir, flags)
        stack.callback(os.close, directory)
        for part in parts[:-1]:
            try:
                directory = os.open(part, flags, dir_fd=directory)
            except OSError as exc:
                if exc.errno == errno.ELOOP:
                    raise ValueError(f"Symlink parent in workspace path: {rel}") from exc
                raise
            stack.callback(os.close, directory)
        yield directory, parts[-1]


def file_version(info: os.stat_result) -> list[int]:
    return [info.st_dev, info.st_ino, info.st_mtime_ns, info.st_ctime_ns, info.st_size]


def file_snapshot(directory: int, name: str) -> dict:
    try:
        fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory)
    except OSError as exc:
        if exc.errno == errno.ELOOP:
            raise ValueError(f"Refusing a symlink in the sync manifest: {name}") from exc
        raise
    with os.fdopen(fd, "rb") as stream:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode):
            raise ValueError(f"Sync manifest path is not a regular file: {name}")
        digest = sha256_stream(stream)
        version = file_version(info)
        if version != file_version(os.fstat(fd)):
            raise ValueError(f"File changed while checking sync ownership: {name}")
    return {"version": version, "sha256": digest}


def _is_proc_entry_live(entry: Path, fields: list[str]) -> bool:
    if fields[0] not in ("Z", "X", "x"):
        return True
    task_dir = entry / "task"
    if task_dir.is_dir():
        for tid_entry in task_dir.iterdir():
            if not tid_entry.name.isdigit():
                continue
            try:
                t_fields = _read_proc_stat_fields(tid_entry / "stat")
                if t_fields and t_fields[0] not in ("Z", "X", "x"):
                    return True
            except (OSError, IndexError, UnicodeError):
                continue
    return False


def _has_other_pgid_members(pgid: int, exclude_pid: int) -> bool:
    if not os.path.isdir("/proc"):
        return False
    target = str(pgid)
    try:
        with os.scandir("/proc") as entries:
            for entry in entries:
                if not entry.name.isdigit() or int(entry.name) == exclude_pid:
                    continue
                try:
                    p = Path(entry.path)
                    fields = _read_proc_stat_fields(p / "stat")
                    if len(fields) >= 3 and fields[2] == target and _is_proc_entry_live(p, fields):
                        return True
                except (OSError, IndexError, UnicodeError):
                    continue
    except OSError:
        return False
    return False


def _pgid_any_alive(pgid: int) -> bool:
    if type(pgid) is not int or pgid <= 0:
        return False
    try:
        os.killpg(pgid, 0)
    except (ProcessLookupError, OverflowError):
        return False
    except PermissionError:
        return True
    if Path("/proc").is_dir():
        return _has_other_pgid_members(pgid, -1)
    return True


def kill_pgid(
    pgid: int,
    expected,
    *,
    grace_sec: float = 1.5,
    kill_wait_sec: float = 5.0,
) -> bool:
    """Signal verified process group and return True once no members remain alive."""
    if not owns_process(pgid, expected, group=True):
        return not _pgid_any_alive(pgid)
    try:
        os.killpg(pgid, signal.SIGTERM)
    except ProcessLookupError:
        return True
    grace = max(0.0, float(grace_sec))
    if grace > 0:
        deadline = time.monotonic() + grace
        poll_interval = 0.05 if grace < 1.0 else 0.1
        while time.monotonic() < deadline and _pgid_any_alive(pgid):
            time.sleep(min(poll_interval, max(0.01, deadline - time.monotonic())))
    if _pgid_any_alive(pgid) and owns_process(pgid, expected, group=True):
        with suppress(ProcessLookupError):
            os.killpg(pgid, signal.SIGKILL)
        kill_deadline = time.monotonic() + max(0.0, float(kill_wait_sec))
        while time.monotonic() < kill_deadline and _pgid_any_alive(pgid):
            time.sleep(0.05)
    return not _pgid_any_alive(pgid)


# === Trusted Tools, Rsync Capability & RPC Framing ===

@functools.lru_cache(maxsize=1)
def rsync_supports_protect_args(rsync_bin: str = "rsync") -> bool:
    completed = subprocess.run([rsync_bin, "--help"], capture_output=True, text=True)
    help_text = completed.stdout + completed.stderr
    return "--protect-args" in help_text or "--secluded-args" in help_text


def remote_rsync_info(trusted_path: str) -> dict | None:
    path = shutil.which("rsync", path=trusted_path)
    return {"path": path, "secluded": rsync_supports_protect_args(path)} if path else None


def trusted_tool(name: str, trusted_path: str) -> str:
    found = shutil.which(name, path=trusted_path)
    if not found:
        raise ValueError(f"Required tool {name!r} not found in trusted host PATH")
    return found


def reply_line(value: dict) -> str:
    envelope = {"protocol_version": PROTOCOL_VERSION, "data": value}
    return CONTROL_REPLY + json.dumps(envelope, allow_nan=False)


def stream_event_line(event: dict) -> str:
    envelope = {"protocol_version": PROTOCOL_VERSION, "event": event}
    return STREAM_EVENT_PREFIX + json.dumps(envelope, allow_nan=False, separators=(",", ":"))


def parse_stream_event(line: str) -> dict | None:
    if not line.startswith(STREAM_EVENT_PREFIX):
        return None
    try:
        envelope = json.loads(line[len(STREAM_EVENT_PREFIX):])
    except ValueError as exc:
        raise RemoteProtocolError(f"Malformed remote worker stream event JSON: {exc}") from exc
    if not isinstance(envelope, dict) or envelope.get("protocol_version") != PROTOCOL_VERSION or "event" not in envelope:
        raise RemoteProtocolError("Incompatible remote worker stream event")
    ev = envelope["event"]
    if not isinstance(ev, dict):
        raise RemoteProtocolError("Malformed remote worker stream event")
    return ev


def parse_reply(output: str) -> dict:
    replies = [line[len(CONTROL_REPLY):] for line in output.splitlines() if line.startswith(CONTROL_REPLY)]
    if len(replies) != 1:
        raise RemoteProtocolError(
            "Could not read the remote worker reply. Check SSH shell startup output and remote Python 3.8+."
        )
    try:
        envelope = json.loads(replies[0])
    except ValueError as exc:
        raise RemoteProtocolError(f"Malformed remote worker protocol reply JSON: {exc}") from exc
    if not isinstance(envelope, dict) or envelope.get("protocol_version") != PROTOCOL_VERSION or "data" not in envelope:
        raise RemoteProtocolError("Incompatible remote worker protocol reply")
    return envelope["data"]
