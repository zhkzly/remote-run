#!/usr/bin/env python3
"""Standalone zero-dependency remote worker and shared protocol primitives for remote-run v2."""
from __future__ import annotations

import base64
from contextlib import ExitStack, contextmanager, suppress
from datetime import datetime, timezone
import errno
import fcntl
from fnmatch import fnmatchcase
import functools
import grp
import hashlib
from hashlib import sha256
import json
import math
import os
from pathlib import Path, PurePosixPath
import pwd
import re
import select
import shlex
import shutil
import signal
import stat
import struct
import subprocess
import sys
import tempfile
import time
from uuid import uuid4

PROTOCOL_VERSION = 2
SCHEMA_VERSION = 2
CONTROL_REPLY = "__REMOTE_RUN_REPLY__:"
DEFAULT_REMOTE_ROOT = "~/.local/share/remote-run-v2"

ROOT_MARKER = ".remote-run-root.json"
WORKSPACE_MARKER = ".remote-run-workspace.json"
SYNCED_MANIFEST = ".remote-run-synced.json"
RUN_MARKER = ".remote-run-job.json"
PULL_STAGE_MARKER = ".remote-run-pull-stage.json"
TRANSFER_STAGE_MARKER = ".remote-run-transfer-stage.json"
CONTROL_ROOT_FILES = {ROOT_MARKER, WORKSPACE_MARKER, SYNCED_MANIFEST, RUN_MARKER}

STREAM_SENTINEL_PREFIX = b"__REMOTE_RUN_STREAM_V2__:"
FRAME_FILE_START = 1
FRAME_DATA = 2
FRAME_FILE_END = 3
FRAME_STREAM_END = 4
FRAME_ABORT = 5
MAX_STREAM_CHUNK = 262144
MAX_META_FRAME = 1048576

HARD_EXCLUDED_COMPONENTS = {".git", ".ssh", ".aws", ".env", ".env.local"}
ENV_LOCAL_RE = re.compile(r"^\.env\.[^/]+\.local$")
_PRIVATE_BINDING_FILE_RE = re.compile(r"^(?:repo|checkout)-[0-9a-f]{64}\.toml(?:\.lock)?$")

TERMINAL = {"completed", "failed", "interrupted", "cancelled", "timed_out", "busy"}
POSIX_ENV_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
IDENT_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$")
RESERVED_ENV_KEYS = {"PATH", "BASH_ENV"}
SKIP_SSH_BASELINE_ENV = {
    "_", "PWD", "OLDPWD", "SHLVL", "BASH_EXECUTION_STRING", "PPID",
    "PATH", "BASH_ENV",
}
SKIP_SESSION_ENV = SKIP_SSH_BASELINE_ENV | {"CUDA_VISIBLE_DEVICES"}
SKIP_SESSION_PREFIXES = ("TMUX", "REMOTE_RUN_", "__RR_")


# === Shared Pure Validators & Pathname Matching ===

def now() -> str:
    return datetime.now(timezone.utc).isoformat()


def identifier(value: object, label: str = "name") -> str:
    if not isinstance(value, str) or not IDENT_RE.fullmatch(value):
        raise ValueError(
            f"Invalid {label} {value!r}; use 1-64 letters, numbers, dots, hyphens or underscores"
        )
    return value


def posix_env_name(value: object, label: str = "environment variable") -> str:
    if not isinstance(value, str) or not POSIX_ENV_RE.fullmatch(value):
        raise ValueError(f"Invalid {label} name {value!r}; must match [A-Za-z_][A-Za-z0-9_]*")
    return value


_SHA256_HEX_RE = re.compile(r"^[0-9a-f]{64}$")


def _valid_sha256(value: object) -> str:
    return value if isinstance(value, str) and bool(_SHA256_HEX_RE.fullmatch(value)) else ""


def is_hard_excluded(
    rel: str,
    *,
    extra_blocked: set[str] = frozenset(),
    extra_blocked_prefixes: tuple[str, ...] = (),
) -> bool:
    norm = rel.strip("/")
    if not norm:
        return True
    if norm in extra_blocked or norm in CONTROL_ROOT_FILES:
        return True
    if any(norm == p or norm.startswith(p + "/") for p in extra_blocked_prefixes):
        return True
    parts = norm.split("/")
    if parts[0].startswith(".remote-run-gc-"):
        return True
    if norm == ".remote-run.toml":
        return True
    for part in parts:
        if part in HARD_EXCLUDED_COMPONENTS or ENV_LOCAL_RE.fullmatch(part):
            return True
    return False


def _is_private_remote_run_state(rel: str) -> bool:
    """Catch private remote-run XDG binding/catalog files anywhere in a repo across XDG contexts."""
    parts = rel.strip("/").split("/")
    for i, part in enumerate(parts):
        if _PRIVATE_BINDING_FILE_RE.fullmatch(part) or (part.startswith(".") and _PRIVATE_BINDING_FILE_RE.fullmatch(part[1:])):
            return True
        if part == "remote-run" and i + 1 < len(parts) and parts[i + 1] in ("hosts.toml", "bindings"):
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
            if name in RESERVED_ENV_KEYS or name.startswith("REMOTE_RUN_"):
                raise ValueError(
                    f"{label} cannot set reserved variable {name!r} "
                    f"(use 'path' for PATH; REMOTE_RUN_* and BASH_ENV are reserved)"
                )
            if gpu_managed and name == "CUDA_VISIBLE_DEVICES":
                raise ValueError(
                    f"{label} cannot set CUDA_VISIBLE_DEVICES on a GPU-managed host; use --gpus / --no-gpu"
                )
        out[name] = v
    return out


def remote_path(value: object, label: str = "path") -> str:
    if not isinstance(value, str) or not value or any(ord(c) < 32 for c in value):
        raise ValueError(f"Expected remote {label} starting with '/' or '~/': {value!r}")
    if ":" in value and label in ("path", "path entry"):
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


def validate_check_path_spec(value: object) -> str:
    """Validate read-only doctor path check syntax without touching the remote host."""
    if not isinstance(value, str) or not value or any(ord(c) < 32 for c in value):
        raise ValueError(f"Invalid path check spec {value!r}")
    if value.startswith("shared:"):
        sub = value[len("shared:"):]
        if sub not in ("", "."):
            rel_path(sub, "shared check_path")
        return value
    if value.startswith("workspace:"):
        sub = value[len("workspace:"):]
        if sub not in ("", "."):
            rel_path(sub, "workspace check_path")
        return value
    if value.startswith("env:"):
        body = value[len("env:"):]
        if "/" in body:
            var, sub = body.split("/", 1)
            posix_env_name(var, "env check_path variable")
            if sub:
                rel_path(sub, "env check_path subpath")
        else:
            posix_env_name(body, "env check_path variable")
        return value
    if value.startswith("/") or value.startswith("~"):
        return remote_path(value, "check_path")
    raise ValueError(
        f"Invalid path check {value!r}; expected 'shared:<rel>', 'workspace:<rel>', 'env:<VAR>[/<rel>]', '/...', or '~/...'"
    )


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
    """Match root-relative POSIX path against validated v2 glob pattern."""
    dir_only = pattern.endswith("/")
    pat_parts = tuple(pattern.rstrip("/").split("/"))
    path_parts = tuple(rel.strip("/").split("/"))
    if not path_parts or path_parts == ("",):
        return False
    if dir_only:
        # Matches the directory itself or any path beneath a matching directory prefix.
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
    max_lookback = min(3, n)
    for back in range(1, max_lookback + 1):
        b = data[n - back]
        if b < 0x80:
            return 0
        if 0x80 <= b <= 0xBF:
            continue
        expected = _utf8_expected_len(b)
        if expected > back:
            # Verify all following bytes are valid continuation bytes and prefix is legal.
            tail = data[n - back:]
            if all(0x80 <= c <= 0xBF for c in tail[1:]):
                if expected == 3 and len(tail) >= 2:
                    if b == 0xE0 and tail[1] < 0xA0:
                        return 0
                    if b == 0xED and tail[1] >= 0xA0:
                        return 0
                if expected == 4 and len(tail) >= 2:
                    if b == 0xF0 and tail[1] < 0x90:
                        return 0
                    if b == 0xF4 and tail[1] >= 0x90:
                        return 0
                return back
        return 0
    return 0


def _compile_log_filter(pattern: object, label: str) -> re.Pattern[str] | None:
    if not pattern:
        return None
    if not isinstance(pattern, str):
        raise ValueError(f"{label} must be a string")
    if len(pattern) > 256:
        raise ValueError(f"{label} exceeds 256 characters")
    try:
        return re.compile(pattern)
    except re.error as exc:
        raise ValueError(f"Invalid {label} regex {pattern!r}: {exc}") from exc


def read_log_slice(
    log_path: Path,
    *,
    offset: int | None = None,
    tail_bytes: int = 8192,
    raw_log: bool = False,
    binary: bool = False,
    active: bool = False,
    log_grep: str = "",
    log_exclude: str = "",
) -> dict:
    if tail_bytes < 0:
        raise ValueError("--tail-bytes must be non-negative")
    if offset is not None and offset < 0:
        raise ValueError("--offset must be non-negative")
    grep_re = _compile_log_filter(log_grep, "log_grep")
    excl_re = _compile_log_filter(log_exclude, "log_exclude")
    has_filter = grep_re is not None or excl_re is not None
    if has_filter:
        if raw_log or binary:
            raise ValueError("log_grep/log_exclude cannot be combined with raw_log or binary mode")
        if offset is not None:
            raise ValueError("log_grep/log_exclude cannot be combined with offset")
    try:
        fd = os.open(log_path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except FileNotFoundError:
        result: dict = {"total_bytes": 0, "offset": 0, "next_offset": 0, "truncated": False}
        if has_filter:
            result.update(text="", filtered=True, matched_lines=0, scanned_bytes=0)
            return result
        if not binary:
            result["text"] = ""
        if raw_log or binary:
            result["data"] = ""
        return result
    with os.fdopen(fd, "rb") as f:
        info = os.fstat(f.fileno())
        if not stat.S_ISREG(info.st_mode):
            raise ValueError(f"Run log is not a regular file: {log_path}")
        size = info.st_size
        if has_filter:
            max_scan = max(tail_bytes * 64, 4 * 1024 * 1024)
            scan_start = max(0, size - max_scan) if size > max_scan else 0
            f.seek(scan_start)
            raw_chunk = f.read()
            if scan_start > 0:
                skip = 0
                while skip < min(3, len(raw_chunk)) and (0x80 <= raw_chunk[skip] <= 0xBF):
                    skip += 1
                if skip:
                    scan_start += skip
                    raw_chunk = raw_chunk[skip:]
                nl = raw_chunk.find(b"\n")
                if nl != -1 and nl + 1 < len(raw_chunk):
                    scan_start += nl + 1
                    raw_chunk = raw_chunk[nl + 1:]
            scanned_bytes = len(raw_chunk)
            decoded = fold_cr(raw_chunk.decode("utf-8", errors="replace"))
            matched: list[str] = []
            for line in decoded.splitlines(keepends=True):
                probe = line.rstrip("\r\n")
                if grep_re is not None and not grep_re.search(probe):
                    continue
                if excl_re is not None and excl_re.search(probe):
                    continue
                matched.append(line)
            total_matched = len(matched)
            dropped = False
            if tail_bytes > 0:
                kept: list[str] = []
                used = 0
                for line in reversed(matched):
                    lb = len(line.encode("utf-8"))
                    if used + lb > tail_bytes:
                        if not kept:
                            enc = line.encode("utf-8")[-tail_bytes:]
                            skip_u = 0
                            while skip_u < min(3, len(enc)) and (0x80 <= enc[skip_u] <= 0xBF):
                                skip_u += 1
                            kept.append(enc[skip_u:].decode("utf-8", errors="replace"))
                        dropped = True
                        break
                    kept.append(line)
                    used += lb
                kept.reverse()
                filtered_text = "".join(kept)
            else:
                filtered_text = "".join(matched)
            return {
                "total_bytes": size,
                "offset": scan_start,
                "next_offset": size,
                "truncated": scan_start > 0 or dropped,
                "text": filtered_text,
                "filtered": True,
                "matched_lines": total_matched,
                "scanned_bytes": scanned_bytes,
            }
        if offset is not None:
            start = max(0, min(offset, size))
            f.seek(start)
            chunk = f.read(tail_bytes) if tail_bytes > 0 else f.read()
        elif tail_bytes > 0 and size > tail_bytes:
            start = size - tail_bytes
            f.seek(start)
            chunk = f.read(tail_bytes)
            if not binary:
                skip = 0
                while skip < min(3, len(chunk)) and (0x80 <= chunk[skip] <= 0xBF):
                    skip += 1
                if skip:
                    start += skip
                    chunk = chunk[skip:]
                if not raw_log:
                    nl = chunk.find(b"\n")
                    if nl != -1 and nl + 1 < len(chunk):
                        start += nl + 1
                        chunk = chunk[nl + 1:]
        else:
            start = 0
            chunk = f.read()

        if not binary:
            more_in_file = (start + len(chunk)) < size
            if more_in_file or active:
                incomplete = _trailing_incomplete_utf8_len(chunk)
                if incomplete:
                    if incomplete < len(chunk):
                        chunk = chunk[:-incomplete]
                    elif more_in_file:
                        # Single multi-byte char exceeds tiny requested page: peek ahead safely and
                        # only consume valid continuation bytes so invalid bytes aren't eaten.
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
                        # Only incomplete sequence at active EOF: hold back until writer finishes codepoint.
                        chunk = b""

    next_offset = start + len(chunk)
    truncated = next_offset < size if offset is not None else (start > 0 or next_offset < size)
    result: dict = {
        "total_bytes": size,
        "offset": start,
        "next_offset": next_offset,
        "truncated": truncated,
    }
    if not binary:
        decoded = chunk.decode("utf-8", errors="replace")
        result["text"] = decoded if raw_log else fold_cr(decoded)
    if raw_log or binary:
        result["data"] = base64.b64encode(chunk).decode("ascii")
    return result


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


@functools.lru_cache(maxsize=16)
def is_single_user_group(gid: int, euid: int) -> bool:
    try:
        pw = pwd.getpwuid(euid)
        gr = grp.getgrgid(gid)
    except (KeyError, OSError):
        return False
    if pw.pw_gid != gid or gr.gr_name != pw.pw_name:
        return False
    if any(member != pw.pw_name for member in gr.gr_mem):
        return False
    try:
        entries = pwd.getpwall()
    except OSError:
        return False
    return all(entry.pw_uid == euid for entry in entries if entry.pw_gid == gid)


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
                    f"(fix permissions or choose a root under your home directory)"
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


def session_key_for(workdir: str, name: str) -> str:
    return sha256(f"{workdir}::{name}".encode()).hexdigest()[:20]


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
def boot_identity() -> str:
    try:
        return Path("/proc/sys/kernel/random/boot_id").read_text().strip()
    except OSError:
        return ""


def _read_proc_stat_fields(stat_path: Path) -> list[str]:
    """Parse fields after '(comm) ' from Linux /proc/*/stat using raw bytes (comm may be truncated mid-UTF-8)."""
    raw = stat_path.read_bytes()
    tail = raw.rpartition(b") ")[2]
    if not tail:
        return []
    return tail.decode("ascii", errors="strict").split()


def process_identity(pid) -> list[str] | None:
    if type(pid) is not int or pid < 1 or not boot_identity():
        return None
    try:
        fields = _read_proc_stat_fields(Path(f"/proc/{pid}/stat"))
        return [boot_identity(), fields[19], fields[2], fields[3]]
    except (IndexError, OSError, UnicodeError):
        return None


def owns_process(pid, expected, *, group: bool = False) -> bool:
    identity = process_identity(pid)
    return (
        identity is not None
        and identity == expected
        and (not group or identity[2:] == [str(pid), str(pid)])
    )


def worker_process_alive(state: dict) -> bool:
    worker_pid = state.get("worker_pid")
    return (
        owns_process(worker_pid, state["worker_identity"])
        if "worker_identity" in state
        else single_pid_alive(worker_pid)
    )


def run_process_alive(state: dict) -> bool:
    pgid = state.get("child_pgid")
    group = (
        owns_process(pgid, state["child_identity"], group=True)
        if "child_identity" in state
        else pid_alive(pgid)
    )
    return worker_process_alive(state) or group


# === Component 2: Remote Path & Workspace Safety ===

def validate_remote_root(root: Path) -> Path:
    r = root.resolve()
    home = Path.home().resolve()
    if r == Path("/") or r == home or home.is_relative_to(r):
        raise ValueError(
            f"Refusing unsafe remote root {r} (cannot be '/', remote $HOME, or an ancestor of $HOME)"
        )
    return r


def validate_remote_workdir(root: Path, wdir: Path) -> Path:
    r = validate_remote_root(root)
    w = wdir.resolve()
    home = Path.home().resolve()
    if w == Path("/") or w == home or home.is_relative_to(w):
        raise ValueError(
            f"Refusing unsafe remote workdir {w} (cannot be '/', remote $HOME, or an ancestor of $HOME)"
        )
    if w == r or r.is_relative_to(w):
        raise ValueError(
            f"Refusing remote workdir {w}: cannot equal or contain remote root {r}. "
            "For ad-hoc host probes, omit remote_dir (runs in <root>/adhoc) and pass absolute paths to your command."
        )
    for reserved in ("runs", "locks", "sessions", "workspace-locks", "retired-runs", "pull-stages", "transfer-stages", "cache"):
        if w.is_relative_to(r / reserved) or w.is_relative_to((r / reserved).resolve()):
            raise ValueError(f"Refusing remote workdir {w}: inside reserved control dir {r / reserved}")
    proj_base = r / "projects"
    if w.is_relative_to(proj_base):
        rel_parts = w.relative_to(proj_base).parts
        if len(rel_parts) >= 2 and rel_parts[1] == "shared":
            raise ValueError(f"Refusing remote workdir {w}: inside project shared dir")
        if len(rel_parts) != 3 or rel_parts[1] != "workspaces":
            raise ValueError(
                f"Refusing remote workdir {w}: paths under projects/ must be projects/<project>/workspaces/<workspace>. "
                "To inspect a synced workspace subpath, pass repo with no_sync=true instead of remote_dir."
            )
    return w


def validate_remote_shared_dir(root: Path, sdir: Path, project_id: str) -> Path:
    r = validate_remote_root(root)
    pid = identifier(project_id, "project_id")
    check_directory_chain(sdir, "Project shared directory", trusted=True)
    expected = (r / "projects" / pid / "shared").resolve()
    resolved = sdir.resolve()
    if resolved != expected:
        raise ValueError(f"Refusing invalid project shared dir {sdir}: expected {expected}")
    if sdir.exists() or sdir.is_symlink():
        try:
            fd = os.open(sdir, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        except OSError as exc:
            raise ValueError(f"Unsafe project shared directory {sdir}: {exc}") from exc
        try:
            st = os.fstat(fd)
            if st.st_uid != os.geteuid():
                raise ValueError(f"Project shared directory {sdir} is not owned by current user")
        finally:
            os.close(fd)
    return resolved


def validate_locks_dir(root: Path, locks_dir: Path, workdir: Path | None = None) -> None:
    if locks_dir == root / "locks":
        check_directory_chain(locks_dir, "GPU locks directory", trusted=True)
        return
    validate_remote_root(locks_dir)
    path = locks_dir.resolve()
    reserved = (
        root / name
        for name in ("runs", "sessions", "projects", "workspace-locks", "retired-runs", "pull-stages", "transfer-stages", "adhoc", "cache")
    )
    if root.resolve().is_relative_to(path) or any(path.is_relative_to(d.resolve()) for d in reserved):
        raise ValueError(f"GPU locks directory overlaps remote state: {locks_dir}")
    if workdir and (path.is_relative_to(workdir.resolve()) or workdir.resolve().is_relative_to(path)):
        raise ValueError(f"GPU locks directory overlaps the workdir: {locks_dir}")
    private_directory(locks_dir, create=False, tighten=False)


def ensure_root_owned(root: Path, *, dry_run: bool = False) -> str:
    """Validate ownership of root. Returns 'ready' or 'pending' (when dry_run and not yet initialized)."""
    validate_remote_root(root)
    check_directory_chain(root, "Remote root", trusted=True)
    marker = root / ROOT_MARKER
    if marker.exists() or marker.is_symlink():
        info = marker.lstat()
        if (
            not stat.S_ISREG(info.st_mode)
            or info.st_uid != os.geteuid()
            or info.st_mode & 0o022
            or info.st_nlink != 1
            or not isinstance(data := read_json(marker), dict)
            or type(data.get("schema_version")) is not int
            or data["schema_version"] != SCHEMA_VERSION
            or not isinstance(data.get("created_at"), str)
        ):
            raise ValueError(f"Invalid v2 ownership marker: {marker}")
        return "ready"
    if root.exists():
        if not root.is_dir():
            raise ValueError(f"Configured remote root is not a directory: {root}")
        if any(root.iterdir()):
            raise ValueError(
                f"Refusing to use non-empty unmanaged remote root {root}; "
                f"choose a clean v2 root directory (default: {DEFAULT_REMOTE_ROOT})"
            )
    if dry_run:
        return "pending"
    root.mkdir(mode=0o700, parents=True, exist_ok=True)
    write_json(marker, {"schema_version": SCHEMA_VERSION, "created_at": now()})
    return "ready"


# === Component 3: Trusted Tools, Layered PATH & Executable Probes ===

def _is_searchable_dir(path: Path) -> bool:
    return path.is_dir() and os.access(path, os.X_OK)


def _is_executable_file(path: Path) -> bool:
    return path.is_file() and os.access(path, os.X_OK)


def build_trusted_host_path(ssh_base_path: str, host_paths: list[str]) -> str:
    """Trusted host PATH for control tools (bash/rsync/tmux/nvidia-smi): host.path -> ssh_base_path.
    Validates each host_paths entry is a trusted non-symlink directory chain before using it.
    """
    ordered: list[str] = []
    seen: set[str] = set()
    for raw in host_paths:
        exp = expand_remote_path(raw, "host.path")
        p = Path(exp)
        if p.exists():
            check_directory_chain(p, "host.path", trusted=True)
        if exp not in seen:
            seen.add(exp)
            ordered.append(exp)
    for entry in ssh_base_path.split(os.pathsep):
        if os.path.isabs(entry) and entry not in seen:
            seen.add(entry)
            ordered.append(entry)
    return os.pathsep.join(ordered)


def resolve_path_layers(
    layers: list[dict],
    ssh_base_path: str,
    *,
    workdir: Path | None = None,
    strict: bool = True,
) -> tuple[str, list[dict]]:
    """Resolve layered PATH entries left-to-right (highest priority first).

    Each item in `layers` is {"source": str, "entry": str, "allow_pending": bool}.
    Explicit absolute/tilde entries must be searchable directories when strict=True.
    Project-relative entries missing on disk are reported as 'pending' and kept in PATH.
    """
    ordered: list[str] = []
    seen: set[str] = set()
    report: list[dict] = []

    for item in layers:
        source = item["source"]
        raw = item["entry"]
        allow_pending = bool(item.get("allow_pending", False))
        if raw.startswith("/") or raw.startswith("~"):
            resolved = expand_remote_path(raw, f"{source}.path")
            is_rel = False
        else:
            if workdir is None:
                raise ValueError(f"Relative path entry {raw!r} from {source} requires a project workspace")
            rel = rel_path(raw, f"{source}.path")
            resolved = str(workdir / rel)
            is_rel = True

        p = Path(resolved)
        if p.exists():
            if _is_searchable_dir(p):
                status = "ok"
            else:
                status = "unusable"
                if strict:
                    raise ValueError(
                        f"Configured PATH entry from {source} is not a searchable directory: {resolved}"
                    )
        elif allow_pending and is_rel:
            status = "pending"
        else:
            status = "missing"
            if strict:
                raise ValueError(
                    f"Configured PATH entry from {source} does not exist on host: {resolved} "
                    "(if bootstrapping a new env, create it before adding its bin dir to binding paths)"
                )

        duplicate = resolved in seen
        if not duplicate:
            seen.add(resolved)
            ordered.append(resolved)
        report.append({
            "source": source,
            "entry": raw,
            "resolved": resolved,
            "status": status,
            "duplicate": duplicate,
        })

    for entry in ssh_base_path.split(os.pathsep):
        if not os.path.isabs(entry):
            continue
        norm = str(PurePosixPath(entry))
        duplicate = norm in seen
        if not duplicate:
            seen.add(norm)
            ordered.append(norm)
        report.append({
            "source": "ssh_base",
            "entry": entry,
            "resolved": norm,
            "status": "ok" if _is_searchable_dir(Path(norm)) else "missing",
            "duplicate": duplicate,
        })

    return os.pathsep.join(ordered), report


def probe_executable(spec: str, effective_path: str, *, cwd: Path | None = None) -> dict:
    """Read-only filesystem probe for bare names (PATH lookup) or literal paths (contains '/')."""
    if not isinstance(spec, str) or not spec or any(ord(c) < 32 for c in spec):
        raise ValueError(f"Invalid command probe {spec!r}")
    if "/" in spec or spec.startswith("~"):
        if spec.startswith("~"):
            expanded = Path(expand_remote_path(spec, "command"))
            kind = "literal_path"
        elif spec.startswith("/"):
            expanded = Path(PurePosixPath(spec))
            if ".." in PurePosixPath(spec).parts:
                raise ValueError(f"Command path cannot contain '..': {spec!r}")
            kind = "literal_path"
        else:
            if cwd is None:
                return {
                    "input": spec, "kind": "relative_path", "resolved": None,
                    "ok": False, "reason": "relative_command_requires_workdir",
                }
            rel = rel_path(spec, "command")
            expanded = cwd / rel
            kind = "relative_path"
        if not expanded.exists():
            return {"input": spec, "kind": kind, "resolved": str(expanded), "ok": False, "reason": "not_found"}
        if not expanded.is_file():
            return {"input": spec, "kind": kind, "resolved": str(expanded), "ok": False, "reason": "not_regular_file"}
        if not os.access(expanded, os.X_OK):
            return {"input": spec, "kind": kind, "resolved": str(expanded), "ok": False, "reason": "not_executable"}
        return {"input": spec, "kind": kind, "resolved": str(expanded), "ok": True, "reason": "ok"}

    # Bare executable name
    for directory in effective_path.split(os.pathsep):
        if not directory:
            continue
        candidate = Path(directory) / spec
        if _is_executable_file(candidate):
            return {"input": spec, "kind": "bare_name", "resolved": str(candidate), "ok": True, "reason": "ok"}
    return {"input": spec, "kind": "bare_name", "resolved": None, "ok": False, "reason": "not_found_in_path"}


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


# === Component 4: Optional NVIDIA GPU Inventory & UUID-Ordered Locking ===

def _parse_gpu_metric_int(raw: str) -> int | None:
    text = raw.strip()
    if not text or "n/a" in text.lower() or "not supported" in text.lower():
        return None
    m = re.search(r"([0-9]+)", text)
    return int(m.group(1)) if m else None


def query_nvidia_gpus(trusted_path: str, *, include_metrics: bool = False) -> list[dict]:
    smi = shutil.which("nvidia-smi", path=trusted_path)
    if not smi:
        raise ValueError("Host has [gpu] configured but 'nvidia-smi' was not found in trusted host PATH")
    fields = "index,uuid,name,memory.total,memory.used,memory.free,utilization.gpu" if include_metrics else "index,uuid,name,memory.total"
    try:
        raw = run_cmd([smi, f"--query-gpu={fields}", "--format=csv,noheader"], timeout=10)
    except subprocess.TimeoutExpired as exc:
        raise RuntimeError("nvidia-smi timed out after 10s") from exc
    except (RuntimeError, OSError) as exc:
        if not include_metrics:
            raise
        low = str(exc).lower()
        if any(tok in low for tok in (
            "failed to initialize nvml",
            "driver/library version mismatch",
            "couldn't communicate with the nvidia driver",
            "nvidia-smi has failed",
        )):
            raise
        try:
            raw = run_cmd([smi, "--query-gpu=index,uuid,name,memory.total", "--format=csv,noheader"], timeout=10)
        except subprocess.TimeoutExpired as exc2:
            raise RuntimeError("nvidia-smi timed out after 10s") from exc2
    gpus: list[dict] = []
    for line in raw.splitlines():
        line = line.strip()
        if not line:
            continue
        parts = [p.strip() for p in line.split(",")]
        if len(parts) >= 4 and parts[0].isdigit() and parts[1]:
            entry: dict = {
                "index": int(parts[0]),
                "uuid": parts[1],
                "name": parts[2],
                "memory_mib": _parse_gpu_metric_int(parts[3]),
            }
            if include_metrics:
                entry["memory_used_mib"] = _parse_gpu_metric_int(parts[4]) if len(parts) > 4 else None
                entry["memory_free_mib"] = _parse_gpu_metric_int(parts[5]) if len(parts) > 5 else None
                entry["utilization_gpu_pct"] = _parse_gpu_metric_int(parts[6]) if len(parts) > 6 else None
            gpus.append(entry)
        else:
            raise ValueError(f"Unexpected nvidia-smi output line: {line!r}")
    return gpus


def _read_meminfo_gib() -> tuple[float | None, float | None, float | None, float | None]:
    """Read (ram_total_gib, ram_available_gib, swap_total_gib, swap_used_gib) from /proc/meminfo."""
    total_gib: float | None = None
    avail_gib: float | None = None
    swap_total_kb: int | None = None
    swap_free_kb: int | None = None
    try:
        for line in Path("/proc/meminfo").read_text(encoding="utf-8", errors="replace").splitlines():
            if line.startswith("MemTotal:"):
                parts = line.split()
                if len(parts) >= 2 and parts[1].isdigit():
                    total_gib = round(int(parts[1]) / (1024 * 1024), 1)
            elif line.startswith("MemAvailable:"):
                parts = line.split()
                if len(parts) >= 2 and parts[1].isdigit():
                    avail_gib = round(int(parts[1]) / (1024 * 1024), 1)
            elif line.startswith("SwapTotal:"):
                parts = line.split()
                if len(parts) >= 2 and parts[1].isdigit():
                    swap_total_kb = int(parts[1])
            elif line.startswith("SwapFree:"):
                parts = line.split()
                if len(parts) >= 2 and parts[1].isdigit():
                    swap_free_kb = int(parts[1])
    except OSError:
        pass
    swap_total_gib: float | None = None
    swap_used_gib: float | None = None
    if swap_total_kb is not None:
        if swap_total_kb == 0:
            swap_total_gib = 0.0
            swap_used_gib = 0.0
        else:
            swap_total_gib = round(swap_total_kb / (1024 * 1024), 1)
            if swap_free_kb is not None:
                swap_used_gib = round(max(0, swap_total_kb - swap_free_kb) / (1024 * 1024), 1)
    return total_gib, avail_gib, swap_total_gib, swap_used_gib


def _detect_is_wsl2() -> bool:
    if os.environ.get("WSL_DISTRO_NAME"):
        return True
    try:
        proc_ver = Path("/proc/version").read_text(encoding="utf-8", errors="replace").lower()
        if "microsoft" in proc_ver:
            return True
    except OSError:
        pass
    try:
        return "microsoft" in os.uname().release.lower()
    except (AttributeError, OSError):
        return False


def probe_host_system(root: Path, trusted_path: str) -> dict:
    """Pure read-only machine facts (OS/WSL2, CPU, RAM, real filesystems, base tools, GPUs)."""
    os_name = ""
    try:
        for line in Path("/etc/os-release").read_text(encoding="utf-8", errors="replace").splitlines():
            if line.startswith("PRETTY_NAME="):
                os_name = line.split("=", 1)[1].strip().strip('"').strip("'")
                break
    except OSError:
        pass
    uname = os.uname()
    if not os_name:
        os_name = f"{uname.sysname} {uname.release}"

    is_wsl2 = _detect_is_wsl2()

    ram_gib, _, _, _ = _read_meminfo_gib()

    pseudo_fs = {
        "proc", "sysfs", "tmpfs", "devtmpfs", "devpts", "cgroup", "cgroup2", "overlay", "squashfs",
        "autofs", "debugfs", "tracefs", "securityfs", "pstore", "mqueue", "hugetlbfs", "rpc_pipefs",
        "fusectl", "binfmt_misc", "configfs", "efivarfs", "nsfs", "ramfs", "bpf", "fuse.portal",
    }
    by_dev: dict[int, dict] = {}
    try:
        for line in Path("/proc/mounts").read_text(encoding="utf-8", errors="replace").splitlines():
            parts = line.split()
            if len(parts) < 3:
                continue
            mnt = parts[1].replace("\\040", " ")
            fstype = parts[2]
            if fstype in pseudo_fs or mnt.startswith(("/proc", "/sys", "/dev", "/run", "/snap")):
                continue
            try:
                st = os.stat(mnt)
                sv = os.statvfs(mnt)
            except OSError:
                continue
            total_bytes = sv.f_blocks * sv.f_frsize
            free_bytes = sv.f_bavail * sv.f_frsize
            if total_bytes <= 0:
                continue
            cand = {
                "mount": mnt,
                "fstype": fstype,
                "total_gib": round(total_bytes / (1024 ** 3), 1),
                "free_gib": round(free_bytes / (1024 ** 3), 1),
                "is_wsl_drvfs": bool(is_wsl2 and (fstype in ("9p", "drvfs") or mnt.startswith("/mnt/"))),
            }
            prev = by_dev.get(st.st_dev)
            if prev is None or len(mnt) < len(prev["mount"]):
                by_dev[st.st_dev] = cand
    except OSError:
        pass
    filesystems = sorted(by_dev.values(), key=lambda x: (-x["free_gib"], x["mount"]))[:16]

    wsl_nvidia_smi_hint = ""
    if is_wsl2 and not shutil.which("nvidia-smi", path=trusted_path) and os.access("/usr/lib/wsl/lib/nvidia-smi", os.X_OK):
        wsl_nvidia_smi_hint = "/usr/lib/wsl/lib"

    try:
        user_name = pwd.getpwuid(os.geteuid()).pw_name
    except KeyError:
        user_name = str(os.geteuid())

    root_error = ""
    try:
        root_state = ensure_root_owned(root, dry_run=True)
    except ValueError as exc:
        root_state = "invalid"
        root_error = str(exc)

    if root_state == "pending":
        check_dir = root if root.exists() else next((p for p in root.parents if p.exists()), None)
        if check_dir is not None and not os.access(check_dir, os.W_OK | os.X_OK):
            root_state = "invalid"
            root_error = (
                f"Candidate root directory/parent {check_dir} is not writable by user {user_name!r} "
                "(choose a root under your home directory or ask the host owner to create and chown a dedicated directory)"
            )

    return {
        "hostname": uname.nodename,
        "user": user_name,
        "os": os_name,
        "arch": uname.machine,
        "is_wsl2": is_wsl2,
        "cpu_count": os.cpu_count(),
        "ram_gib": ram_gib,
        "home_dir": str(Path.home()),
        "filesystems": filesystems,
        "root_state": root_state,
        "root_error": root_error,
        "wsl_nvidia_smi_hint": wsl_nvidia_smi_hint,
    }


def resolve_gpu_allocation(
    requested_indices: list[int],
    configured_devices: list[int],
    trusted_path: str,
) -> tuple[list[int], list[str], list[str]]:
    """Validate requested indices against host inventory and return (indices, uuids_in_order, sorted_lock_keys)."""
    if not requested_indices:
        return [], [], []
    if not configured_devices:
        raise ValueError("Host does not declare [gpu].devices; cannot allocate GPUs")
    for idx in requested_indices:
        if idx not in configured_devices:
            raise ValueError(
                f"Requested GPU index {idx} is not in host [gpu].devices {configured_devices}"
            )
    inventory = {g["index"]: g for g in query_nvidia_gpus(trusted_path)}
    uuids_in_order: list[str] = []
    for idx in requested_indices:
        if idx not in inventory:
            raise ValueError(
                f"Configured GPU index {idx} not reported by nvidia-smi (available: {sorted(inventory)})"
            )
        uuids_in_order.append(inventory[idx]["uuid"])
    lock_keys = sorted(
        f"gpu-{re.sub(r'[^A-Za-z0-9_.-]+', '_', u)}" for u in set(uuids_in_order)
    )
    return list(requested_indices), uuids_in_order, lock_keys


# === Component 2 (Remote): Workspace Prep, Shared Links & Manifest Reconciliation ===

def read_synced_manifest(wdir: Path) -> dict:
    mpath = wdir / SYNCED_MANIFEST
    if mpath.is_symlink() or not mpath.is_file():
        return {}
    try:
        data = read_json(mpath)
        files = data.get("files") if isinstance(data, dict) and data.get("schema_version") == SCHEMA_VERSION else None
        return files if isinstance(files, dict) else {}
    except (ValueError, OSError):
        return {}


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
        digest = hashlib.file_digest(stream, "sha256").hexdigest()
        version = file_version(info)
        if version != file_version(os.fstat(fd)):
            raise ValueError(f"File changed while checking sync ownership: {name}")
    return {"version": version, "sha256": digest}


def _open_or_create_dir_nofollow(base: Path, rel_parent: str) -> int:
    """Open base[/rel_parent] step-by-step with O_NOFOLLOW, creating missing subdirs safely."""
    cur_fd = os.open(base, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        if not rel_parent or rel_parent == ".":
            return cur_fd
        norm = rel_path(rel_parent, "parent directory")
        for part in norm.split("/"):
            try:
                nxt_fd = os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=cur_fd)
            except FileNotFoundError:
                try:
                    os.mkdir(part, mode=0o755, dir_fd=cur_fd)
                except FileExistsError:
                    pass
                nxt_fd = os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=cur_fd)
            except OSError as exc:
                if exc.errno in (errno.ELOOP, errno.ENOTDIR):
                    raise ValueError(f"Refusing symlink or non-directory component {part!r} under {base}") from exc
                raise
            os.close(cur_fd)
            cur_fd = nxt_fd
        return cur_fd
    except BaseException:
        os.close(cur_fd)
        raise


def _check_existing_path_containment(base: Path, rel: str, *, label: str) -> dict | None:
    """Verify no symlink or type conflict along existing prefix of base/rel; return snapshot if regular file exists."""
    cur = base
    parts = PurePosixPath(rel).parts
    for part in parts[:-1]:
        cur = cur / part
        try:
            st_p = cur.lstat()
        except FileNotFoundError:
            return None
        if not stat.S_ISDIR(st_p.st_mode):
            raise ValueError(f"Refusing {label}: remote parent path {cur} is a symlink or non-directory")
    leaf = cur / parts[-1]
    try:
        st_l = leaf.lstat()
    except FileNotFoundError:
        return None
    if not stat.S_ISREG(st_l.st_mode):
        raise ValueError(f"Refusing {label}: remote target {leaf} is a symlink, directory, or special file")
    with workspace_file(base, rel) as (d_fd, name):
        snap = file_snapshot(d_fd, name)
    return {"size": st_l.st_size, "sha256": snap["sha256"]}


def push_prepare(
    root: Path,
    payload: dict,
    *,
    trusted_path: str,
) -> dict:
    target = payload.get("target")
    if target not in ("shared", "workspace"):
        raise ValueError(f"Push target must be 'shared' or 'workspace', got {target!r}")
    dry_run = bool(payload.get("dry_run", False))
    overwrite = bool(payload.get("overwrite", False))
    ws_info = payload["workspace"]
    dest = rel_path(payload["dest"], "dest")
    shared_dirs = list(payload.get("shared_dirs") or ())
    create_parents = [rel_path(p, "parent dir") for p in (payload.get("create_parents") or ())]
    raw_files = [rel_path(r, "push file") for r in (payload.get("files") or ())]

    ensure_root_owned(root, dry_run=dry_run)
    project_id = ws_info.get("project_id", "")
    if not project_id:
        raise ValueError("Controlled push requires a managed project")

    synced_owned: set[str] = set()
    shared_prefixes: list[str] = []
    if target == "shared":
        if not ws_info.get("shared_dir"):
            raise ValueError("Missing managed shared_dir for push target='shared'")
        base = validate_remote_shared_dir(
            root, Path(expand_remote_path(ws_info["shared_dir"], "shared_dir")), project_id,
        )
        active_warning = active_runs_for_project(root, project_id, trusted_path)
        if overwrite and not dry_run and active_warning:
            raise ValueError(
                f"Cannot overwrite project shared files while active runs exist: {', '.join(active_warning)}"
            )
    else:
        if not ws_info.get("workdir") or not ws_info.get("workspace_id"):
            raise ValueError("Missing managed workdir/workspace_id for push target='workspace'")
        wdir = Path(expand_remote_path(ws_info["workdir"], "workdir"))
        validate_remote_workdir(root, wdir)
        check_directory_chain(wdir, "Remote workdir", trusted=True)
        found = _read_workspace_marker(wdir)
        if found is None:
            raise ValueError(f"Managed workspace {wdir} does not exist or is missing ownership marker; sync it first")
        _validate_workspace_owner(wdir, found, {
            "project_id": project_id,
            "workspace_id": ws_info["workspace_id"],
            "root_commit": ws_info.get("root_commit", ""),
            "managed": bool(ws_info.get("managed", True)),
        })
        if found.get("sync_completed") is not True:
            raise ValueError(
                f"Managed workspace {wdir} has not completed a sync (sync_completed=false); run `remote-run sync` first"
            )
        active_warning = active_runs_for_workdir(root, str(wdir), trusted_path)
        if not dry_run and active_warning:
            raise ValueError(
                f"Cannot push into workspace used by active runs: {', '.join(active_warning)}. "
                "Push to shared (`--target shared`) or use an isolated `--workspace`."
            )
        synced_owned = set(read_synced_manifest(wdir))
        reg_shares = _validated_registered_shares(found.get("shared_links", {}), ws_info.get("shared_dir", ""))
        shared_prefixes = sorted({rel_path(s, "workspace.shared") for s in shared_dirs} | set(reg_shares))
        base = wdir

    for p in create_parents:
        if p != dest and not p.startswith(dest + "/") and not dest.startswith(p + "/"):
            raise ValueError(f"Push parent {p!r} is unrelated to dest {dest!r}")
        if is_hard_excluded(p) or _is_private_remote_run_state(p):
            raise ValueError(f"Refusing security-excluded push parent: {p!r}")
        if target == "workspace":
            for sp in shared_prefixes:
                if p == sp or p.startswith(sp + "/") or sp.startswith(p + "/"):
                    raise ValueError(
                        f"Refusing push parent inside [workspace].shared mount path {p!r}; use --target shared (target='shared')"
                    )

    existing_files: dict[str, dict] = {}
    for rel in raw_files:
        if rel != dest and not rel.startswith(dest + "/"):
            raise ValueError(f"Push path {rel!r} escapes dest {dest!r}")
        if is_hard_excluded(rel) or _is_private_remote_run_state(rel):
            raise ValueError(f"Refusing security-excluded push path: {rel!r}")
        if target == "workspace":
            for sp in shared_prefixes:
                if rel == sp or rel.startswith(sp + "/") or sp.startswith(rel + "/"):
                    raise ValueError(
                        f"Refusing push into [workspace].shared mount path {rel!r}; use --target shared (target='shared')"
                    )
            if rel in synced_owned:
                raise ValueError(
                    f"Refusing to overwrite synced code file {rel!r}; edit locally and use `remote-run sync`"
                )
        if base.is_dir():
            snap = _check_existing_path_containment(base, rel, label="push")
            if snap is not None:
                existing_files[rel] = snap

    create_now = (not dry_run) and (overwrite or not existing_files or not raw_files)
    if create_now:
        if target == "shared":
            base.mkdir(parents=True, exist_ok=True)
            validate_remote_shared_dir(root, base, project_id)
        else:
            validate_remote_workdir(root, base)
        for p in create_parents:
            fd = _open_or_create_dir_nofollow(base, p)
            os.close(fd)

    return {
        "target": target,
        "target_dir": str(base),
        "existing_files": existing_files,
        "parents_created": create_now,
        "rsync": remote_rsync_info(trusted_path),
        "active_runs_warning": active_warning,
    }


def _write_stream_frame(stream, ftype: int, data: bytes) -> None:
    stream.write(struct.pack("!BI", ftype, len(data)))
    if data:
        stream.write(data)


def _read_exact(stream, n: int) -> bytes:
    buf = bytearray()
    while len(buf) < n:
        chunk = stream.read(n - len(buf))
        if not chunk:
            raise ValueError("Unexpected EOF while reading transfer stream frame")
        buf.extend(chunk)
    return bytes(buf)


def _read_stream_frame(stream) -> tuple[int, bytes]:
    header = stream.read(5)
    if not header:
        raise ValueError("Unexpected EOF in transfer stream (missing STREAM_END)")
    if len(header) < 5:
        header += _read_exact(stream, 5 - len(header))
    ftype, length = struct.unpack("!BI", header)
    limit = MAX_STREAM_CHUNK if ftype == FRAME_DATA else MAX_META_FRAME
    if length > limit:
        raise ValueError(f"Transfer frame {ftype} size {length} exceeds safety limit {limit}")
    data = _read_exact(stream, length) if length else b""
    return ftype, data


def _resolve_transfer_base(
    root: Path,
    scope: str,
    ws_info: dict,
    *,
    require_existing_workspace: bool,
    require_synced: bool,
    create_shared: bool,
) -> tuple[Path, dict | None, dict[str, str]]:
    if scope not in ("workspace", "shared"):
        raise ValueError(f"Transfer scope must be 'workspace' or 'shared', got {scope!r}")
    project_id = ws_info.get("project_id", "")
    if not project_id:
        raise ValueError("Cross-host transfer requires a managed project")
    if scope == "shared":
        if not ws_info.get("shared_dir"):
            raise ValueError("Missing managed shared_dir for scope='shared'")
        base = validate_remote_shared_dir(
            root, Path(expand_remote_path(ws_info["shared_dir"], "shared_dir")), project_id,
        )
        if create_shared:
            base.mkdir(parents=True, exist_ok=True)
        return base, None, {}
    if not ws_info.get("workdir") or not ws_info.get("workspace_id"):
        raise ValueError("Missing managed workdir/workspace_id for scope='workspace'")
    wdir = Path(expand_remote_path(ws_info["workdir"], "workdir"))
    validate_remote_workdir(root, wdir)
    if require_existing_workspace or wdir.exists() or wdir.is_symlink():
        check_directory_chain(wdir, "Remote workdir", trusted=True)
        found = _read_workspace_marker(wdir)
        if found is None:
            raise ValueError(f"Managed workspace {wdir} does not exist or is missing ownership marker; sync it first")
        _validate_workspace_owner(wdir, found, {
            "project_id": project_id,
            "workspace_id": ws_info["workspace_id"],
            "root_commit": ws_info.get("root_commit", ""),
            "managed": bool(ws_info.get("managed", True)),
        })
        if require_synced and found.get("sync_completed") is not True:
            raise ValueError(
                f"Managed workspace {wdir} has not completed a sync (sync_completed=false); run `remote-run sync` first"
            )
        reg_shares = _validated_registered_shares(found.get("shared_links", {}), ws_info.get("shared_dir", ""))
        return wdir, found, reg_shares
    return wdir, None, {}


def _shared_overlap_reason(rel: str, shared_prefixes: list[str]) -> str:
    for sp in shared_prefixes:
        if rel == sp or rel.startswith(sp + "/"):
            return f"Path {rel!r} is under [workspace].shared ({sp!r}); use --scope shared (scope='shared')"
        if sp.startswith(rel + "/"):
            return f"Directory {rel!r} contains [workspace].shared mount ({sp!r}); select subpaths or use --scope shared"
    return ""


def _stat_transfer_leaf(base: Path, rel: str, *, include_version: bool = True) -> dict:
    with workspace_file(base, rel) as (parent_fd, name):
        fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=parent_fd)
        with os.fdopen(fd, "rb") as stream:
            st = os.fstat(fd)
            if not stat.S_ISREG(st.st_mode):
                raise ValueError(f"Transfer path is not a regular file: {rel!r}")
            digest = hashlib.file_digest(stream, "sha256").hexdigest()
            ver = file_version(st)
            if ver != file_version(os.fstat(fd)):
                raise ValueError(f"File changed while reading transfer metadata: {rel!r}")
    out = {
        "rel": rel,
        "size": st.st_size,
        "sha256": digest,
        "mode": stat.S_IMODE(st.st_mode) & 0o755,
        "mtime_ns": st.st_mtime_ns,
    }
    if include_version:
        out["version"] = ver
    return out


def transfer_inspect(root: Path, payload: dict, *, trusted_path: str) -> dict:
    scope = payload["scope"]
    ws_info = payload["workspace"]
    raw_paths = payload.get("paths") or ()
    if not raw_paths:
        raise ValueError("Transfer requires at least one relative path")
    req_paths = [rel_path(p, "transfer path") for p in raw_paths]
    shared_dirs = [rel_path(s, "workspace.shared") for s in (payload.get("shared_dirs") or ())]

    ensure_root_owned(root, dry_run=True)
    base, _, reg_shares = _resolve_transfer_base(
        root, scope, ws_info, require_existing_workspace=(scope == "workspace"), require_synced=False, create_shared=False,
    )
    if not base.is_dir():
        raise ValueError(f"Source {scope} directory does not exist on host: {base}")

    shared_prefixes = sorted(set(shared_dirs) | set(reg_shares)) if scope == "workspace" else []
    active_warning = (
        active_runs_for_workdir(root, str(base), trusted_path)
        if scope == "workspace"
        else active_runs_for_project(root, ws_info["project_id"], trusted_path)
    )

    seen: set[str] = set()
    files: list[dict] = []
    for req_rel in req_paths:
        overlap = _shared_overlap_reason(req_rel, shared_prefixes)
        if overlap:
            raise ValueError(overlap)
        if is_hard_excluded(req_rel) or _is_private_remote_run_state(req_rel):
            raise ValueError(f"Refusing security-excluded transfer path: {req_rel!r}")

        # Walk req_rel cleanly without following any symlinks.
        cur_fd = os.open(base, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            parts = PurePosixPath(req_rel).parts
            for part in parts[:-1]:
                try:
                    nxt = os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=cur_fd)
                except FileNotFoundError as exc:
                    raise ValueError(f"Transfer source path does not exist on host: {req_rel!r}") from exc
                except OSError as exc:
                    if exc.errno in (errno.ELOOP, errno.ENOTDIR):
                        raise ValueError(f"Refusing symlink or non-directory along source path {req_rel!r}") from exc
                    raise
                os.close(cur_fd)
                cur_fd = nxt
            leaf_name = parts[-1]
            try:
                lst = os.stat(leaf_name, dir_fd=cur_fd, follow_symlinks=False)
            except FileNotFoundError as exc:
                raise ValueError(f"Transfer source path does not exist on host: {req_rel!r}") from exc
            if stat.S_ISLNK(lst.st_mode):
                raise ValueError(f"Refusing symlink transfer source path: {req_rel!r}")
            if stat.S_ISREG(lst.st_mode):
                if req_rel not in seen:
                    seen.add(req_rel)
                    files.append(_stat_transfer_leaf(base, req_rel, include_version=True))
                continue
            if not stat.S_ISDIR(lst.st_mode):
                raise ValueError(f"Transfer source path is not a regular file or directory: {req_rel!r}")

            start_fd = os.open(leaf_name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=cur_fd)
        finally:
            os.close(cur_fd)

        dir_stack: list[tuple[int, str]] = [(start_fd, req_rel)]
        try:
            while dir_stack:
                dfd, drel = dir_stack.pop()
                sub_dirs: list[tuple[int, str]] = []
                try:
                    entries = sorted(os.listdir(dfd))
                    for entry in entries:
                        crel = f"{drel}/{entry}"
                        ov = _shared_overlap_reason(crel, shared_prefixes)
                        if ov:
                            raise ValueError(ov)
                        if is_hard_excluded(crel) or _is_private_remote_run_state(crel):
                            continue
                        est = os.stat(entry, dir_fd=dfd, follow_symlinks=False)
                        if stat.S_ISLNK(est.st_mode):
                            raise ValueError(f"Refusing symlink inside transfer directory: {crel!r}")
                        if stat.S_ISDIR(est.st_mode):
                            sfd = os.open(entry, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=dfd)
                            sub_dirs.append((sfd, crel))
                        elif stat.S_ISREG(est.st_mode) and crel not in seen:
                            seen.add(crel)
                            files.append(_stat_transfer_leaf(base, crel, include_version=True))
                    for item in reversed(sub_dirs):
                        dir_stack.append(item)
                except BaseException:
                    for sfd, _ in sub_dirs:
                        with suppress(OSError):
                            os.close(sfd)
                    raise
                finally:
                    os.close(dfd)
        except BaseException:
            for rem_fd, _ in dir_stack:
                with suppress(OSError):
                    os.close(rem_fd)
            raise

    if not files:
        raise ValueError(f"No transferable regular files found under {req_paths!r}")
    return {
        "base": str(base),
        "files": files,
        "active_runs_warning": active_warning,
    }


def _statvfs_free_bytes(path: Path) -> int | None:
    check = path if path.exists() else next((p for p in path.parents if p.exists()), None)
    if check is None:
        return None
    try:
        sv = os.statvfs(check)
        return sv.f_bavail * sv.f_frsize
    except OSError:
        return None


def transfer_plan(root: Path, payload: dict, *, trusted_path: str) -> dict:
    scope = payload["scope"]
    ws_info = payload["workspace"]
    overwrite = bool(payload.get("overwrite", False))
    dry_run = bool(payload.get("dry_run", False))
    shared_dirs = [rel_path(s, "workspace.shared") for s in (payload.get("shared_dirs") or ())]
    incoming = list(payload.get("files") or ())

    ensure_root_owned(root, dry_run=dry_run)
    base, _, reg_shares = _resolve_transfer_base(
        root, scope, ws_info, require_existing_workspace=(scope == "workspace"), require_synced=(scope == "workspace"),
        create_shared=(scope == "shared" and not dry_run),
    )

    active_warning = (
        active_runs_for_workdir(root, str(base), trusted_path)
        if scope == "workspace"
        else active_runs_for_project(root, ws_info["project_id"], trusted_path)
    )
    if overwrite and not dry_run and active_warning:
        raise ValueError(
            f"Cannot overwrite destination {scope} files while active runs exist: {', '.join(active_warning)}"
        )

    synced_owned = set(read_synced_manifest(base)) if scope == "workspace" else set()
    shared_prefixes = sorted(set(shared_dirs) | set(reg_shares)) if scope == "workspace" else []

    needed: list[dict] = []
    skipped_unchanged: list[str] = []
    conflicts: list[str] = []
    hard_blocked: list[dict] = []

    for item in incoming:
        rel = rel_path(item["rel"], "transfer file")
        size = int(item["size"])
        sha = str(item["sha256"])
        mode = int(item.get("mode", 0o644)) & 0o755
        mtime_ns = int(item.get("mtime_ns", 0))
        if is_hard_excluded(rel) or _is_private_remote_run_state(rel) or rel in CONTROL_ROOT_FILES:
            hard_blocked.append({"rel": rel, "reason": "security_excluded_or_control_file"})
            continue
        if scope == "workspace":
            ov = _shared_overlap_reason(rel, shared_prefixes)
            if ov:
                hard_blocked.append({"rel": rel, "reason": ov})
                continue
            if rel in synced_owned:
                hard_blocked.append({"rel": rel, "reason": "synced_code_file"})
                continue

        if base.is_dir():
            try:
                cur = base
                parts = PurePosixPath(rel).parts
                existing_snap = None
                for part in parts[:-1]:
                    cur = cur / part
                    try:
                        stp = cur.lstat()
                    except FileNotFoundError:
                        cur = None
                        break
                    if not stat.S_ISDIR(stp.st_mode):
                        raise ValueError("symlink_or_nondir_parent")
                if cur is not None:
                    leaf = cur / parts[-1]
                    try:
                        stl = leaf.lstat()
                        if not stat.S_ISREG(stl.st_mode):
                            raise ValueError("symlink_or_nondir_target")
                        if stl.st_size == size:
                            with workspace_file(base, rel) as (d_fd, nm):
                                snap = file_snapshot(d_fd, nm)
                            existing_snap = {"size": stl.st_size, "sha256": snap["sha256"]}
                        else:
                            existing_snap = {"size": stl.st_size, "sha256": ""}
                    except FileNotFoundError:
                        existing_snap = None
            except ValueError as exc:
                hard_blocked.append({"rel": rel, "reason": str(exc)})
                continue
        else:
            existing_snap = None

        if existing_snap is not None:
            if existing_snap["size"] == size and existing_snap["sha256"] == sha:
                skipped_unchanged.append(rel)
                continue
            if not overwrite:
                conflicts.append(rel)
                continue
        needed.append({
            "rel": rel,
            "size": size,
            "sha256": sha,
            "mode": mode,
            "mtime_ns": mtime_ns,
            **({"version": item["version"]} if "version" in item else {}),
        })

    total_needed_bytes = sum(int(x["size"]) for x in needed)
    if needed and not hard_blocked and (overwrite or not conflicts):
        free_bytes = _statvfs_free_bytes(base)
        if free_bytes is not None and total_needed_bytes > free_bytes:
            raise ValueError(
                f"Insufficient disk space on destination host: need {total_needed_bytes} bytes, only {free_bytes} bytes free"
            )
    if not dry_run:
        _cleanup_stale_transfer_stages(root)

    return {
        "base": str(base),
        "needed": needed,
        "skipped_unchanged": skipped_unchanged,
        "conflicts": conflicts,
        "hard_blocked": hard_blocked,
        "total_needed_bytes": total_needed_bytes,
        "active_runs_warning": active_warning,
    }


def transfer_stream(root: Path, payload: dict) -> None:
    scope = payload["scope"]
    ws_info = payload["workspace"]
    token = identifier(payload["token"], "token")
    needed = list(payload.get("needed") or ())
    ensure_root_owned(root, dry_run=True)
    base, _, _ = _resolve_transfer_base(
        root, scope, ws_info, require_existing_workspace=(scope == "workspace"), require_synced=False, create_shared=False,
    )

    out = sys.stdout.buffer
    out.write(STREAM_SENTINEL_PREFIX + token.encode("ascii") + b"\n")
    out.flush()
    files_sent = 0
    total_bytes = 0
    try:
        for item in needed:
            rel = rel_path(item["rel"], "transfer file")
            if is_hard_excluded(rel) or _is_private_remote_run_state(rel):
                raise ValueError(f"Refusing security-excluded transfer file: {rel!r}")
            expected_size = int(item["size"])
            expected_sha = str(item["sha256"])
            expected_ver = item.get("version")
            mode = int(item.get("mode", 0o644)) & 0o755
            mtime_ns = int(item.get("mtime_ns", 0))

            with workspace_file(base, rel) as (parent_fd, name):
                fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=parent_fd)
                with os.fdopen(fd, "rb") as fobj:
                    st = os.fstat(fd)
                    if not stat.S_ISREG(st.st_mode):
                        raise ValueError(f"Transfer file is not a regular file: {rel!r}")
                    if st.st_size != expected_size:
                        raise ValueError(f"Source file {rel!r} size changed before streaming")
                    if expected_ver is not None and file_version(st) != expected_ver:
                        raise ValueError(f"Source file {rel!r} changed before streaming")

                    start_meta = json.dumps({
                        "rel": rel, "size": expected_size, "mode": mode,
                        "mtime_ns": mtime_ns, "sha256": expected_sha,
                    }, allow_nan=False).encode("utf-8")
                    _write_stream_frame(out, FRAME_FILE_START, start_meta)

                    hasher = hashlib.sha256()
                    sent = 0
                    while True:
                        chunk = fobj.read(MAX_STREAM_CHUNK)
                        if not chunk:
                            break
                        hasher.update(chunk)
                        sent += len(chunk)
                        _write_stream_frame(out, FRAME_DATA, chunk)

                    if sent != expected_size or hasher.hexdigest() != expected_sha or (
                        expected_ver is not None and file_version(os.fstat(fd)) != expected_ver
                    ):
                        raise ValueError(f"Source file {rel!r} mutated mid-stream")

                    end_meta = json.dumps({
                        "rel": rel, "bytes_sent": sent, "sha256": expected_sha,
                    }, allow_nan=False).encode("utf-8")
                    _write_stream_frame(out, FRAME_FILE_END, end_meta)
                    files_sent += 1
                    total_bytes += sent

        stream_end = json.dumps({
            "token": token, "files_sent": files_sent, "total_bytes": total_bytes,
        }, allow_nan=False).encode("utf-8")
        _write_stream_frame(out, FRAME_STREAM_END, stream_end)
        out.flush()
    except Exception as exc:
        with suppress(OSError):
            _write_stream_frame(out, FRAME_ABORT, json.dumps({"error": str(exc)}, allow_nan=False).encode("utf-8"))
            out.flush()
        raise


def transfer_receive(root: Path, payload: dict, *, trusted_path: str) -> dict:
    scope = payload["scope"]
    ws_info = payload["workspace"]
    token = identifier(payload["token"], "token")
    overwrite = bool(payload.get("overwrite", False))
    shared_dirs = [rel_path(s, "workspace.shared") for s in (payload.get("shared_dirs") or ())]
    needed = list(payload.get("needed") or ())
    needed_map: dict[str, dict] = {}
    for item in needed:
        rel = rel_path(item["rel"], "transfer file")
        needed_map[rel] = {
            "size": int(item["size"]),
            "sha256": str(item["sha256"]),
            "mode": int(item.get("mode", 0o644)) & 0o755,
            "mtime_ns": int(item.get("mtime_ns", 0)),
        }

    ensure_root_owned(root, dry_run=False)
    base, _, reg_shares = _resolve_transfer_base(
        root, scope, ws_info, require_existing_workspace=(scope == "workspace"), require_synced=(scope == "workspace"),
        create_shared=(scope == "shared"),
    )
    active_warning = (
        active_runs_for_workdir(root, str(base), trusted_path)
        if scope == "workspace"
        else active_runs_for_project(root, ws_info["project_id"], trusted_path)
    )
    if overwrite and active_warning:
        raise ValueError(
            f"Cannot overwrite destination {scope} files while active runs exist: {', '.join(active_warning)}"
        )

    synced_owned = set(read_synced_manifest(base)) if scope == "workspace" else set()
    shared_prefixes = sorted(set(shared_dirs) | set(reg_shares)) if scope == "workspace" else []
    for rel in needed_map:
        if is_hard_excluded(rel) or _is_private_remote_run_state(rel) or rel in CONTROL_ROOT_FILES:
            raise ValueError(f"Refusing security-excluded transfer target: {rel!r}")
        if scope == "workspace":
            ov = _shared_overlap_reason(rel, shared_prefixes)
            if ov:
                raise ValueError(ov)
            if rel in synced_owned:
                raise ValueError(f"Refusing overwrite of synced code file: {rel!r}")

    stage_root = root / "transfer-stages"
    private_directory(stage_root)
    _cleanup_stale_transfer_stages(root)
    xfer_id = f"xfer-{uuid4().hex[:12]}"
    stage_dir = stage_root / xfer_id
    stage_dir.mkdir(mode=0o700)
    write_json(stage_dir / TRANSFER_STAGE_MARKER, {"schema_version": SCHEMA_VERSION, "transfer_id": xfer_id})

    inp = sys.stdin.buffer
    expected_sentinel = STREAM_SENTINEL_PREFIX + token.encode("ascii") + b"\n"
    line = inp.readline(len(expected_sentinel) + 128)
    if line != expected_sentinel:
        shutil.rmtree(stage_dir, ignore_errors=True)
        raise ValueError(f"Transfer stream sentinel mismatch on receiver (got {line[:80]!r})")

    if os.lstat(stage_dir).st_dev != os.lstat(base).st_dev:
        shutil.rmtree(stage_dir, ignore_errors=True)
        raise ValueError(f"Destination {base} is not on same filesystem as {stage_dir}; cannot publish atomically")

    seen_done: set[str] = set()
    total_bytes = 0
    stage_fd = os.open(stage_dir, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        while True:
            ftype, data = _read_stream_frame(inp)
            if ftype == FRAME_ABORT:
                msg = json.loads(data.decode("utf-8")).get("error", "aborted") if data else "aborted"
                raise RuntimeError(f"Remote sender aborted transfer: {msg}")
            if ftype == FRAME_STREAM_END:
                end_info = json.loads(data.decode("utf-8"))
                if end_info.get("token") != token:
                    raise ValueError("Transfer stream token mismatch on STREAM_END")
                break
            if ftype != FRAME_FILE_START:
                raise ValueError(f"Unexpected transfer frame type {ftype}; expected FILE_START")

            fmeta = json.loads(data.decode("utf-8"))
            rel = rel_path(fmeta.get("rel"), "transfer file")
            if rel not in needed_map:
                raise ValueError(f"Unauthorized transfer file path received: {rel!r}")
            if rel in seen_done:
                raise ValueError(f"Duplicate transfer file received: {rel!r}")
            exp = needed_map[rel]
            if int(fmeta.get("size", -1)) != exp["size"] or str(fmeta.get("sha256", "")) != exp["sha256"]:
                raise ValueError(f"Metadata mismatch on FILE_START for {rel!r}")

            part_name = "part.tmp"
            hasher = hashlib.sha256()
            received = 0
            wfd = os.open(part_name, os.O_WRONLY | os.O_CREAT | os.O_TRUNC | os.O_NOFOLLOW, mode=0o600, dir_fd=stage_fd)
            try:
                with os.fdopen(wfd, "wb") as wstream:
                    while True:
                        df_type, df_data = _read_stream_frame(inp)
                        if df_type == FRAME_ABORT:
                            msg = json.loads(df_data.decode("utf-8")).get("error", "aborted") if df_data else "aborted"
                            raise RuntimeError(f"Remote sender aborted transfer mid-file ({rel}): {msg}")
                        if df_type == FRAME_FILE_END:
                            end_meta = json.loads(df_data.decode("utf-8"))
                            if end_meta.get("rel") != rel:
                                raise ValueError(f"Mismatched FILE_END for {rel!r}")
                            break
                        if df_type != FRAME_DATA:
                            raise ValueError(f"Unexpected frame {df_type} inside file stream for {rel!r}")
                        received += len(df_data)
                        if received > exp["size"]:
                            raise ValueError(f"Received bytes exceed planned size for {rel!r}")
                        hasher.update(df_data)
                        wstream.write(df_data)
            except BaseException:
                with suppress(OSError):
                    os.unlink(part_name, dir_fd=stage_fd)
                raise

            if received != exp["size"] or hasher.hexdigest() != exp["sha256"]:
                with suppress(OSError):
                    os.unlink(part_name, dir_fd=stage_fd)
                raise ValueError(f"Transfer verification failed for {rel!r} (size/sha256 mismatch)")

            part_path = stage_dir / part_name
            with suppress(OSError):
                os.chmod(part_path, exp["mode"])
                if exp["mtime_ns"] > 0:
                    os.utime(part_path, ns=(exp["mtime_ns"], exp["mtime_ns"]))

            posix_rel = PurePosixPath(rel)
            parent_rel = posix_rel.parent.as_posix()
            parent_rel = "" if parent_rel == "." else parent_rel
            leaf = posix_rel.name
            parent_fd = _open_or_create_dir_nofollow(base, parent_rel)
            try:
                if not overwrite:
                    try:
                        os.link(part_name, leaf, src_dir_fd=stage_fd, dst_dir_fd=parent_fd, follow_symlinks=False)
                    except FileExistsError as exc:
                        raise ValueError(
                            f"Refusing overwrite of concurrently created file {rel!r} while overwrite=False"
                        ) from exc
                    os.unlink(part_name, dir_fd=stage_fd)
                else:
                    try:
                        lst = os.stat(leaf, dir_fd=parent_fd, follow_symlinks=False)
                        if not stat.S_ISREG(lst.st_mode):
                            raise ValueError(f"Refusing overwrite of symlink or non-regular target {rel!r}")
                    except FileNotFoundError:
                        pass
                    os.replace(part_name, leaf, src_dir_fd=stage_fd, dst_dir_fd=parent_fd)
            finally:
                os.close(parent_fd)

            seen_done.add(rel)
            total_bytes += received

        if len(seen_done) != len(needed_map):
            missing = sorted(set(needed_map) - seen_done)[:5]
            raise ValueError(f"Incomplete transfer stream; missing file(s): {', '.join(missing)}")
    finally:
        with suppress(OSError):
            os.close(stage_fd)
        shutil.rmtree(stage_dir, ignore_errors=True)

    return {
        "base": str(base),
        "transferred_files": sorted(seen_done),
        "transferred_bytes": total_bytes,
    }


def remove_verified_file(directory: int, name: str, expected: dict, path: Path) -> bool:
    holding = ".remote-run-gc-" + uuid4().hex
    os.mkdir(holding, mode=0o700, dir_fd=directory)
    try:
        fd = os.open(holding, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=directory)
        try:
            os.rename(name, "file", src_dir_fd=directory, dst_dir_fd=fd)
            try:
                actual = file_snapshot(fd, "file")
            except (OSError, ValueError):
                actual = None
            matched = actual and actual["sha256"] == expected["sha256"] and (
                actual["version"][:3] + actual["version"][4:]
                == expected["version"][:3] + expected["version"][4:]
            )
            if not matched:
                try:
                    os.link("file", name, src_dir_fd=fd, dst_dir_fd=directory, follow_symlinks=False)
                except OSError as exc:
                    recovery = path.parent / holding / "file"
                    raise RuntimeError(f"File changed during cleanup. Recover it from {recovery}") from exc
            os.unlink("file", dir_fd=fd)
            return bool(matched)
        finally:
            os.close(fd)
    finally:
        with suppress(OSError):
            os.rmdir(holding, dir_fd=directory)


def active_runs_for_workdir(root: Path, workdir: str, trusted_path: str) -> list[str]:
    runs_dir = root / "runs"
    if not private_directory(runs_dir, create=False):
        return []
    active = []
    target = Path(workdir).resolve()
    for child in runs_dir.iterdir():
        st_path = child / "state.json"
        if not child.is_dir() or not st_path.is_file() or not (child / "request.json").is_file():
            continue
        try:
            raw_st = read_json(st_path)
            raw_status = raw_st.get("status") if isinstance(raw_st, dict) else None
            if not isinstance(raw_status, str) or raw_status in TERMINAL:
                continue
            st = state_of(child, root, trusted_path, include_blockers=False)
        except (ValueError, KeyError, TypeError, OSError):
            continue
        other = Path(st["workdir"]).resolve()
        if st["status"] not in TERMINAL and (other.is_relative_to(target) or target.is_relative_to(other)):
            active.append(st["run_id"])
    return active


def active_runs_for_project(root: Path, project_id: str, trusted_path: str) -> list[str]:
    if not project_id:
        return []
    runs_dir = root / "runs"
    if not private_directory(runs_dir, create=False):
        return []
    active: list[str] = []
    for child in runs_dir.iterdir():
        if child.name.startswith(".pending-") or child.is_symlink() or not child.is_dir():
            continue
        st_p = child / "state.json"
        req_p = child / "request.json"
        if st_p.is_symlink() or req_p.is_symlink() or not st_p.is_file() or not req_p.is_file():
            continue
        try:
            raw_st = read_json(st_p)
            raw_status = raw_st.get("status") if isinstance(raw_st, dict) else None
            if not isinstance(raw_status, str) or raw_status in TERMINAL:
                continue
            raw_req = read_json(req_p)
            if not isinstance(raw_req, dict) or raw_req.get("project_id") != project_id:
                continue
            st = state_of(child, root, trusted_path, include_blockers=False)
        except (ValueError, KeyError, TypeError, OSError):
            continue
        if st["status"] not in TERMINAL:
            active.append(st["run_id"])
    return active


def _read_workspace_marker(wdir: Path) -> dict | None:
    """Read and strictly validate .remote-run-workspace.json anchored to wdir."""
    marker = wdir / WORKSPACE_MARKER
    if not (marker.exists() or marker.is_symlink()):
        return None
    info = marker.lstat()
    if (
        not stat.S_ISREG(info.st_mode)
        or info.st_uid != os.geteuid()
        or info.st_mode & 0o022
        or info.st_nlink != 1
    ):
        raise ValueError(f"Unsafe workspace marker: {marker}")
    found = read_json(marker)
    if not isinstance(found, dict) or found.get("schema_version") != SCHEMA_VERSION:
        raise ValueError(f"Corrupt or incompatible workspace marker at {marker}")
    return found


def _validate_workspace_owner(wdir: Path, found: dict, expected: dict) -> None:
    managed = bool(expected.get("managed", True))
    mismatch = (
        found.get("project_id") != expected["project_id"]
        or (
            found.get("root_commit", "")
            and expected["root_commit"]
            and found["root_commit"] != expected["root_commit"]
        )
        or (managed and found.get("workspace_id") != expected["workspace_id"])
    )
    if mismatch:
        raise ValueError(
            f"Refusing workspace access: {wdir} belongs to a different project/workspace "
            f"({found.get('project_id')}/{found.get('workspace_id')}), expected "
            f"({expected['project_id']}/{expected['workspace_id']})"
        )


def _validated_registered_shares(raw_reg: object, sdir_raw: str) -> dict[str, str]:
    if not isinstance(raw_reg, dict):
        return {}
    out: dict[str, str] = {}
    sdir = Path(sdir_raw) if sdir_raw else None
    for k, v in raw_reg.items():
        if not isinstance(k, str) or not isinstance(v, str):
            continue
        try:
            rel = rel_path(k, "registered shared_link")
            target = remote_path(v, "registered shared_link target")
        except ValueError:
            continue
        if sdir is not None and str(sdir / rel) == target:
            out[rel] = target
    return out


def prepare_remote_workspace(
    root: Path,
    ws_info: dict,
    shared_dirs: list[str],
    *,
    trusted_path: str,
    check_run_id: str = "",
    dry_run: bool = False,
    for_sync: bool = True,
    create_if_missing: bool = True,
    manifest_parents: list[str] = (),
    locks_dir: Path | None = None,
) -> dict:
    wdir = Path(expand_remote_path(ws_info["workdir"], "workdir"))
    validate_remote_workdir(root, wdir)
    if locks_dir is not None:
        validate_locks_dir(root, locks_dir, wdir)
    check_directory_chain(wdir, "Remote workdir", trusted=for_sync)
    ensure_root_owned(root, dry_run=dry_run)
    sdir_raw = expand_remote_path(ws_info["shared_dir"], "shared_dir") if ws_info.get("shared_dir") else ""

    run_exists = bool(check_run_id and (root / "runs" / identifier(check_run_id, "run_id")).exists())
    if run_exists:
        return {
            "root": str(root),
            "workdir": str(wdir),
            "shared_dir": sdir_raw,
            "shared_mounted": list(shared_dirs),
            "run_exists": True,
            "workspace_exists": wdir.is_dir(),
            "active_runs_warning": [],
            "prev_synced_files": [],
        }

    # Check active runs BEFORE any filesystem mutation so a rejected sync never touches mounts or markers.
    active_runs = active_runs_for_workdir(root, str(wdir), trusted_path)
    if for_sync and not dry_run and active_runs:
        raise ValueError(
            f"Cannot sync a workspace used by active runs: {', '.join(active_runs)}. "
            "Wait for them to finish, pass --no-sync (no_sync=true) if remote code is unchanged, "
            "or pass an isolated --workspace <name> (workspace='<name>') / separate git worktree for modified code."
        )

    managed = bool(ws_info.get("managed", True))
    expected = {
        "project_id": ws_info["project_id"],
        "root_commit": ws_info.get("root_commit", ""),
        "managed": managed,
        "workspace_id": ws_info["workspace_id"] if managed else "",
    }
    marker = wdir / WORKSPACE_MARKER
    found = _read_workspace_marker(wdir)
    registered_shares: dict[str, str] = {}
    if found is not None:
        _validate_workspace_owner(wdir, found, expected)
        registered_shares = _validated_registered_shares(found.get("shared_links", {}), sdir_raw)
        if not for_sync and managed:
            # Project --no-sync strictly requires a completed sync flag (a pre-existing manifest alone is insufficient).
            if found.get("sync_completed") is not True:
                raise ValueError(
                    f"Managed workspace {wdir} has not completed an initial sync; run `remote-run sync` first"
                )
        elif for_sync and not dry_run and found.get("sync_completed") is True:
            # Mark sync in-progress until reconcile_synced_manifest completes cleanly!
            cur = dict(found)
            cur["sync_completed"] = False
            write_json(marker, cur)
    elif for_sync or (managed and create_if_missing):
        if wdir.exists():
            if not wdir.is_dir():
                raise ValueError(f"Remote workdir exists and is not a directory: {wdir}")
            if any(wdir.iterdir()):
                raise ValueError(
                    f"Refusing to use non-empty unmanaged remote directory {wdir}; "
                    "choose a fresh workspace ID or clean v2 root"
                )
        if not dry_run:
            wdir.mkdir(parents=True, exist_ok=True)
            write_json(marker, {
                "schema_version": SCHEMA_VERSION, "created_at": now(),
                **expected, "shared_links": {}, "sync_completed": False,
            })
    else:
        if managed and not wdir.exists():
            raise ValueError(
                f"No remote workspace at {wdir}. Sync it first, or run an ad-hoc command without a workspace "
                "(MCP: omit 'repo' with no_sync=true; CLI: --no-project --no-sync; defaults safely to "
                "<root>/adhoc — omit remote_dir unless targeting a specific subdirectory, never '/' or $HOME)."
            )
        if managed and found is None:
            raise ValueError(f"Refusing unowned managed workspace without marker: {wdir}")
        if wdir.exists() and not wdir.is_dir():
            raise ValueError(f"Remote workdir exists and is not a directory: {wdir}")

    # Verify receiver containment for all incoming manifest parent directories BEFORE rsync runs.
    if for_sync and manifest_parents and wdir.is_dir():
        for raw_parent in manifest_parents:
            p_rel = rel_path(raw_parent, "manifest parent")
            cur = wdir
            for part in PurePosixPath(p_rel).parts:
                cur = cur / part
                try:
                    st_p = cur.lstat()
                except FileNotFoundError:
                    break
                if not stat.S_ISDIR(st_p.st_mode):
                    raise ValueError(
                        f"Refusing sync: receiver parent path {cur} is a symlink or non-directory"
                    )

    desired_shares: dict[str, str] = {}
    if sdir_raw and managed:
        validate_remote_shared_dir(root, Path(sdir_raw), ws_info["project_id"])
        if for_sync and not dry_run:
            Path(sdir_raw).mkdir(parents=True, exist_ok=True)
    if shared_dirs:
        if not sdir_raw:
            raise ValueError("Cannot mount project shared directories without a managed shared_dir")
        sdir = validate_remote_shared_dir(root, Path(sdir_raw), ws_info["project_id"]) if managed else Path(sdir_raw)
        # Validate all shared_dirs upfront before any mutation (prevents partial mounts).
        planned: list[tuple[str, Path, Path]] = []
        for name in shared_dirs:
            rel = rel_path(name, "workspace.shared")
            link_path = wdir / rel
            target_path = sdir / rel
            check_directory_chain(link_path.parent, "Project shared mount parent", trusted=True)
            check_directory_chain(target_path, "Project shared directory", trusted=True)
            expected_target = str(target_path)
            desired_shares[rel] = expected_target
            if link_path.is_symlink():
                actual_target = os.readlink(link_path)
                is_owned = registered_shares.get(rel) == actual_target
                if not is_owned or link_path.resolve() != target_path.resolve():
                    raise ValueError(f"Refusing to reuse unowned or mismatched symlink at {link_path}")
            elif not for_sync:
                raise ValueError(
                    f"Shared directory {rel!r} is not mounted in {wdir}; run `remote-run sync` to update mounts"
                )
            elif link_path.exists():
                if link_path.is_dir():
                    if any(link_path.iterdir()):
                        raise ValueError(
                            f"Cannot mount shared dir {rel!r}: non-empty directory exists at {link_path}"
                        )
                else:
                    raise ValueError(f"Cannot mount shared dir {rel!r}: file exists at {link_path}")
            planned.append((rel, link_path, target_path))

        # Only mutate shared mounts during sync (never during --no-sync while active runs may read workspace).
        if for_sync and not dry_run:
            sdir.mkdir(parents=True, exist_ok=True)
            if marker.is_file():
                cur = _read_workspace_marker(wdir) or {}
                cur["shared_links"] = {**registered_shares, **desired_shares}
                write_json(marker, cur)
            for rel, link_path, target_path in planned:
                target_path.mkdir(parents=True, exist_ok=True)
                link_path.parent.mkdir(parents=True, exist_ok=True)
                with workspace_file(wdir, rel) as (parent_fd, leaf):
                    try:
                        st_leaf = os.stat(leaf, dir_fd=parent_fd, follow_symlinks=False)
                    except FileNotFoundError:
                        os.symlink(str(target_path), leaf, dir_fd=parent_fd)
                    else:
                        if stat.S_ISLNK(st_leaf.st_mode):
                            if os.readlink(leaf, dir_fd=parent_fd) != str(target_path):
                                raise ValueError(f"Refusing to replace changed symlink at {link_path}")
                        elif stat.S_ISDIR(st_leaf.st_mode):
                            os.rmdir(leaf, dir_fd=parent_fd)
                            os.symlink(str(target_path), leaf, dir_fd=parent_fd)
                        else:
                            raise ValueError(f"Cannot mount shared dir {rel!r}: file exists at {link_path}")

    # Unlink previously registered workspace shares removed from config (only when syncing, descriptor-anchored).
    if for_sync and not dry_run and marker.is_file():
        for old_rel, old_target in list(registered_shares.items()):
            if old_rel not in desired_shares:
                try:
                    with workspace_file(wdir, old_rel) as (parent_fd, leaf):
                        st_leaf = os.stat(leaf, dir_fd=parent_fd, follow_symlinks=False)
                        if stat.S_ISLNK(st_leaf.st_mode) and os.readlink(leaf, dir_fd=parent_fd) == old_target:
                            os.unlink(leaf, dir_fd=parent_fd)
                except (ValueError, FileNotFoundError, NotADirectoryError):
                    pass
        cur = _read_workspace_marker(wdir) or {}
        if cur.get("shared_links") != desired_shares:
            cur["shared_links"] = desired_shares
            write_json(marker, cur)

    prev_synced = sorted(read_synced_manifest(wdir)) if (for_sync and wdir.is_dir()) else []
    return {
        "root": str(root),
        "workdir": str(wdir),
        "shared_dir": sdir_raw,
        "shared_mounted": list(desired_shares),
        "run_exists": False,
        "workspace_exists": wdir.is_dir(),
        "active_runs_warning": active_runs,
        "prev_synced_files": prev_synced,
    }


def reconcile_synced_manifest(
    root: Path,
    workdir_raw: str,
    uploaded_files: dict[str, str],
    prune_candidates: list[str],
    protected_prefixes: list[str],
    *,
    uploaded_symlinks: dict[str, str] | None = None,
    dry_run: bool = False,
    sync_manifest_sha256: str = "",
) -> dict:
    wdir = Path(expand_remote_path(workdir_raw, "workdir"))
    validate_remote_workdir(root, wdir)
    check_directory_chain(wdir, "Remote workdir", trusted=True)
    if _read_workspace_marker(wdir) is None:
        return {"pruned_ghost_files": []}
    owned = read_synced_manifest(wdir)
    prot = {p.strip("/") for p in protected_prefixes if isinstance(p, str) and p.strip("/")}
    markers = set(CONTROL_ROOT_FILES)
    up_links = uploaded_symlinks or {}

    def unprotected(rel: str) -> bool:
        return rel not in markers and not any(rel == p or rel.startswith(p + "/") for p in prot)

    pruned: list[str] = []
    for raw in sorted(set(prune_candidates) & owned.keys() - set(uploaded_files) - set(up_links)):
        try:
            rel = rel_path(raw, "stale file")
            if not unprotected(rel):
                continue
            with workspace_file(wdir, rel) as (directory, name):
                info = os.stat(name, dir_fd=directory, follow_symlinks=False)
                expected = owned[raw]
                if isinstance(expected, dict) and isinstance(expected.get("symlink"), str):
                    ver_ok = (
                        isinstance(expected.get("version"), list)
                        and file_version(info) == expected["version"]
                    )
                    if stat.S_ISLNK(info.st_mode) and ver_ok and os.readlink(name, dir_fd=directory) == expected["symlink"]:
                        if dry_run:
                            pruned.append(rel)
                        else:
                            os.unlink(name, dir_fd=directory)
                            pruned.append(rel)
                elif (
                    stat.S_ISREG(info.st_mode)
                    and isinstance(expected, dict)
                    and isinstance(expected.get("sha256"), str)
                    and file_version(info) == expected.get("version")
                ):
                    if dry_run:
                        snap = file_snapshot(directory, name)
                        if snap["sha256"] == expected["sha256"]:
                            pruned.append(rel)
                    elif remove_verified_file(directory, name, expected, wdir / rel):
                        pruned.append(rel)
            owned.pop(raw, None)
        except (ValueError, FileNotFoundError, NotADirectoryError):
            owned.pop(raw, None)
            continue

    if not dry_run:
        for raw, digest in uploaded_files.items():
            try:
                rel = rel_path(raw, "synced file")
                if unprotected(rel):
                    with workspace_file(wdir, rel) as (directory, name):
                        snapshot = file_snapshot(directory, name)
                        if snapshot["sha256"] == digest:
                            owned[rel] = snapshot
            except (ValueError, FileNotFoundError, NotADirectoryError):
                continue
        for raw, target in up_links.items():
            try:
                rel = rel_path(raw, "synced symlink")
                if unprotected(rel):
                    with workspace_file(wdir, rel) as (directory, name):
                        st_l = os.stat(name, dir_fd=directory, follow_symlinks=False)
                        if stat.S_ISLNK(st_l.st_mode) and os.readlink(name, dir_fd=directory) == target:
                            owned[rel] = {"symlink": target, "version": file_version(st_l)}
            except (ValueError, FileNotFoundError, NotADirectoryError):
                continue
        write_json(wdir / SYNCED_MANIFEST, {
            "schema_version": SCHEMA_VERSION,
            "updated_at": now(),
            "files": owned,
        })
        cur_marker = _read_workspace_marker(wdir)
        if cur_marker is not None:
            marker_changed = False
            if not cur_marker.get("sync_completed"):
                cur_marker["sync_completed"] = True
                marker_changed = True
            clean_sha = _valid_sha256(sync_manifest_sha256)
            if clean_sha and cur_marker.get("sync_manifest_sha256") != clean_sha:
                cur_marker["sync_manifest_sha256"] = clean_sha
                marker_changed = True
            if marker_changed:
                write_json(wdir / WORKSPACE_MARKER, cur_marker)
    return {"pruned_ghost_files": pruned}


# === Component 3 & 4 (Remote): Run State, Queue Inspection, Submit, Cancel ===

def _parse_iso_utc(raw: object) -> datetime | None:
    if not isinstance(raw, str) or not raw:
        return None
    try:
        dt = datetime.fromisoformat(raw)
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt


def _within_startup_grace(state: dict, now_dt: datetime | None = None) -> bool:
    if state.get("status") != "queued" or state.get("worker_pid") is not None:
        return False
    sub_dt = _parse_iso_utc(state.get("submitted_at"))
    if sub_dt is None:
        return False
    cur = now_dt if now_dt is not None else datetime.now(timezone.utc)
    age = (cur - sub_dt).total_seconds()
    return 0.0 <= age < 5.0


def _clean_display_str(value: object, max_len: int = 64) -> str:
    if not isinstance(value, str):
        return ""
    cleaned = "".join(ch for ch in value if 32 <= ord(ch) != 127).strip()
    return cleaned[:max_len]


def _valid_gpu_list(raw: object) -> list[int]:
    if not isinstance(raw, list):
        return []
    return [x for x in raw if type(x) is int and x >= 0]


def _valid_lock_key_list(raw: object) -> list[str]:
    if not isinstance(raw, list) or not all(isinstance(s, str) and s for s in raw):
        return []
    return list(raw)


def _valid_lock_keys(raw) -> set[str]:
    return set(_valid_lock_key_list(raw))


def _resolved_locks_dir(req: dict) -> Path | None:
    raw = req.get("locks_dir")
    if not isinstance(raw, str) or not raw:
        return None
    try:
        return Path(expand_remote_path(raw, "locks_dir")).resolve()
    except (ValueError, OSError, RuntimeError):
        return None


def _effective_held_gpu_locks(st: dict, req: dict | None, *, worker_alive: bool | None = None) -> set[str]:
    """Return GPU lock keys actually held by a live worker process."""
    if worker_alive is None:
        worker_alive = worker_process_alive(st)
    if not worker_alive:
        return set()
    raw_held = st.get("held_gpu_locks")
    if "held_gpu_locks" in st and raw_held is not None:
        return _valid_lock_keys(raw_held)
    if st.get("status") == "running" and req is not None:
        return _valid_lock_keys(req.get("gpu_lock_keys"))
    return set()


def _next_unheld_lock_key(req: dict, state: dict | None = None) -> str | None:
    """Return the next lock key in acquisition order that the waiter has not yet acquired."""
    wanted = _valid_lock_key_list(req.get("gpu_lock_keys"))
    if not wanted:
        return None
    held = _valid_lock_keys(state.get("held_gpu_locks")) if isinstance(state, dict) else set()
    for key in wanted:
        if key not in held:
            return key
    return None


def _is_proc_entry_live(entry: Path, fields: list[str]) -> bool:
    """Return True if process entry is non-zombie or has a live sibling thread in /proc/<pid>/task."""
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


def _count_pgid_procs(pgids: set[int]) -> dict[int, int]:
    """Single /proc pass counting live non-zombie processes for verified PGIDs."""
    if not pgids:
        return {}
    proc_root = Path("/proc")
    if not proc_root.is_dir():
        return {}
    targets = {str(pg): pg for pg in pgids if type(pg) is int and pg > 0}
    if not targets:
        return {}
    counts: dict[int, int] = {}
    try:
        entries = list(proc_root.iterdir())
    except OSError:
        return {}
    for entry in entries:
        if not entry.name.isdigit():
            continue
        try:
            fields = _read_proc_stat_fields(entry / "stat")
            if len(fields) < 3:
                continue
            pg = targets.get(fields[2])
            if pg is None:
                continue
            if _is_proc_entry_live(entry, fields):
                counts[pg] = counts.get(pg, 0) + 1
        except (OSError, IndexError, UnicodeError):
            continue
    return counts


def _verified_running_pgid(state: dict) -> int | None:
    if state.get("status") != "running":
        return None
    pgid = state.get("child_pgid")
    if type(pgid) is not int or pgid <= 0:
        return None
    if owns_process(pgid, state.get("child_identity"), group=True):
        return pgid
    return None


def _project_run_summary_row(
    *,
    run_id: str,
    status: str,
    project_id: str,
    project_label: str,
    workspace_id: str,
    git_branch: str,
    gpus: list[int],
    started_at: object,
    submitted_at: object,
    now_dt: datetime,
) -> dict:
    """Build a fresh allowlisted summary dict (never leaking argv/shell/env/cwd/paths)."""
    row: dict = {
        "run_id": _clean_display_str(run_id, 96) or run_id[:96],
        "status": _clean_display_str(status, 32) or "unknown",
    }
    if project_id:
        row["project_id"] = project_id
    if project_label and project_label != project_id:
        row["project_label"] = project_label
    if workspace_id and workspace_id != "default":
        row["workspace_id"] = workspace_id
    if git_branch:
        row["git_branch"] = git_branch
    if gpus:
        row["gpus"] = gpus
    if row["status"] == "running":
        st_dt = _parse_iso_utc(started_at)
        if st_dt is not None:
            row["elapsed_sec"] = int(max(0.0, (now_dt - st_dt).total_seconds()))
    elif row["status"] == "queued":
        sub_dt = _parse_iso_utc(submitted_at)
        if sub_dt is not None:
            row["queued_sec"] = int(max(0.0, (now_dt - sub_dt).total_seconds()))
    return row


def _probe_gpu_lock_held(locks_dir: Path | None, lock_key: str) -> bool:
    """Strictly read-only non-blocking probe whether an existing exclusive GPU flock is held."""
    if locks_dir is None:
        return False
    try:
        if locks_dir.is_symlink() or not locks_dir.is_dir():
            return False
        lock_path = locks_dir / f"{lock_key}.lock"
        if lock_path.is_symlink() or not lock_path.exists():
            return False
        fd = os.open(lock_path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except OSError:
        return False
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode):
            return False
        try:
            fcntl.flock(fd, fcntl.LOCK_SH | fcntl.LOCK_NB)
        except OSError as exc:
            if exc.errno in (errno.EAGAIN, errno.EWOULDBLOCK, errno.EACCES):
                return True
            return False
        else:
            with suppress(OSError):
                fcntl.flock(fd, fcntl.LOCK_UN)
            return False
    except OSError:
        return False
    finally:
        with suppress(OSError):
            os.close(fd)


def _any_gpu_lock_held(locks_dir: Path | None) -> bool:
    """Return True if any GPU lock file in locks_dir currently has an active holder."""
    if locks_dir is None:
        return False
    try:
        if locks_dir.is_symlink() or not locks_dir.is_dir():
            return False
        for lock_path in sorted(locks_dir.glob("gpu-*.lock")):
            if not lock_path.is_symlink() and _probe_gpu_lock_held(locks_dir, lock_path.stem):
                return True
    except OSError:
        return False
    return False


def _scan_live_runs(
    root: Path,
    locks_dir: Path | None = None,
    *,
    trusted_path: str = "",
    limit: int = 20,
) -> dict:
    """Single-pass read-only scan of root/runs for totals, lock ownership, and bounded display rows."""
    empty = {
        "active_runs": 0,
        "by_lock": {},
        "starting_by_lock": {},
        "active_gpu_runs": [],
        "active_run_details": [],
        "active_runs_truncated": False,
    }
    try:
        runs_dir = root / "runs"
        if runs_dir.is_symlink() or not runs_dir.is_dir():
            return empty
        children = sorted(runs_dir.iterdir(), key=lambda p: p.name)
    except OSError:
        return empty

    target_locks: Path | None = None
    if locks_dir is not None:
        try:
            target_locks = locks_dir.resolve()
        except (ValueError, OSError, RuntimeError):
            target_locks = None

    now_dt = datetime.now(timezone.utc)
    active_runs = 0
    by_lock: dict[str, list[str]] = {}
    starting_by_lock: dict[str, list[str]] = {}
    active_gpu_runs: list[str] = []
    holders_by_dir_and_key: dict[tuple[Path, str], list[str]] = {}
    records: list[dict] = []
    tmux_bin: str | None = None
    tmux_checked = False

    for child in children:
        if child.name.startswith(".pending-"):
            continue
        try:
            if child.is_symlink() or not child.is_dir():
                continue
            st_p = child / "state.json"
            if st_p.is_symlink() or not st_p.is_file():
                continue
            st = read_json(st_p)
            if not isinstance(st, dict):
                continue
            status = st.get("status")
            if not isinstance(status, str) or status in TERMINAL:
                continue
            worker_alive = worker_process_alive(st)
            alive = worker_alive or run_process_alive(st) or _within_startup_grace(st, now_dt)
            if not alive and trusted_path and status == "queued" and st.get("worker_pid") is None:
                sub_tmp = _parse_iso_utc(st.get("submitted_at"))
                if sub_tmp is not None and 0.0 <= (now_dt - sub_tmp).total_seconds() < 120.0:
                    if not tmux_checked:
                        tmux_bin = shutil.which("tmux", path=trusted_path)
                        tmux_checked = True
                    if tmux_bin:
                        t_sess = session_name(root, child.name)
                        with suppress(OSError, subprocess.TimeoutExpired):
                            alive = subprocess.run(
                                [tmux_bin, "has-session", "-t", "=" + t_sess],
                                capture_output=True, timeout=5,
                            ).returncode == 0
            if not alive:
                continue
        except (ValueError, KeyError, TypeError, OverflowError, RuntimeError, OSError):
            continue

        # Count every live CPU/GPU run under root/runs even if request.json is missing/corrupt/symlinked.
        active_runs += 1

        req: dict | None = None
        req_p = child / "request.json"
        try:
            if not req_p.is_symlink() and req_p.is_file():
                raw_req = read_json(req_p)
                if isinstance(raw_req, dict):
                    req = raw_req
        except (ValueError, KeyError, TypeError, OverflowError, RuntimeError, OSError):
            req = None

        run_locks_dir = _resolved_locks_dir(req) if req is not None else None
        held_locks = _effective_held_gpu_locks(st, req, worker_alive=worker_alive)
        if held_locks and run_locks_dir is not None:
            sorted_held = sorted(held_locks)
            for lk in sorted_held:
                holders_by_dir_and_key.setdefault((run_locks_dir, lk), []).append(child.name)
            if target_locks is not None and run_locks_dir == target_locks:
                active_gpu_runs.append(child.name)
                for lk in sorted_held:
                    by_lock.setdefault(lk, []).append(child.name)

        waiting = (status == "queued" and bool(st.get("waiting_for_lock")))
        next_key = _next_unheld_lock_key(req, st) if (waiting and req is not None) else None
        req_lock_keys = _valid_lock_key_list(req.get("gpu_lock_keys")) if req is not None else []
        if not worker_alive and status == "queued" and req_lock_keys and target_locks is not None and run_locks_dir == target_locks:
            for lk in sorted(set(req_lock_keys)):
                starting_by_lock.setdefault(lk, []).append(child.name)
        gpus = _valid_gpu_list(req.get("gpus")) if req is not None else []
        sub_dt = _parse_iso_utc(st.get("submitted_at"))

        row = _project_run_summary_row(
            run_id=child.name,
            status=status,
            project_id=_clean_display_str(req.get("project_id"), 64) if req is not None else "",
            project_label=_clean_display_str(req.get("project_label"), 64) if req is not None else "",
            workspace_id=_clean_display_str(req.get("workspace_id"), 64) if req is not None else "",
            git_branch=_clean_display_str(req.get("git_branch"), 80) if req is not None else "",
            gpus=gpus,
            started_at=st.get("started_at"),
            submitted_at=st.get("submitted_at"),
            now_dt=now_dt,
        )
        if waiting:
            row["waiting_for_lock"] = True

        records.append({
            "row": row,
            "run_id": child.name,
            "status": status,
            "waiting": waiting,
            "held": bool(held_locks),
            "gpu_intent": bool(held_locks or waiting or gpus or req_lock_keys),
            "locks_dir": run_locks_dir,
            "next_key": next_key,
            "pgid": _verified_running_pgid(st),
            "sub_sort": (sub_dt is None, sub_dt.timestamp() if sub_dt is not None else 0.0),
        })

    for rec in records:
        if rec["waiting"] and rec["locks_dir"] is not None and rec["next_key"]:
            blockers = [
                rid for rid in holders_by_dir_and_key.get((rec["locks_dir"], rec["next_key"]), [])
                if rid != rec["run_id"]
            ]
            if blockers:
                rec["row"]["blocked_by_runs"] = blockers

    records.sort(
        key=lambda rec: (
            not rec["held"],
            not rec["gpu_intent"],
            rec["status"] != "running",
            rec["sub_sort"],
            rec["run_id"],
        )
    )
    top_records = records[:limit]
    target_pgids = {rec["pgid"] for rec in top_records if rec["pgid"] is not None}
    if target_pgids:
        pgid_counts = _count_pgid_procs(target_pgids)
        for rec in top_records:
            pg = rec["pgid"]
            if pg is not None:
                cnt = pgid_counts.get(pg, 0)
                if cnt > 0:
                    rec["row"]["child_procs"] = cnt
    return {
        "active_runs": active_runs,
        "by_lock": by_lock,
        "starting_by_lock": starting_by_lock,
        "active_gpu_runs": active_gpu_runs,
        "active_run_details": [rec["row"] for rec in top_records],
        "active_runs_truncated": len(records) > limit,
    }


def count_active_runs(root: Path) -> int:
    """Count live non-terminal remote-run jobs (running or queued, CPU or GPU) under root/runs."""
    return _scan_live_runs(root)["active_runs"]


def probe_live_resources(root: Path, *, active_runs: int | None = None) -> dict:
    """Pure read-only live CPU, RAM, swap, root disk, WSL2 flag, and active-run snapshot (<1ms, stdlib only)."""
    loadavg: list[float] | None = None
    try:
        loadavg = [round(x, 2) for x in os.getloadavg()]
    except (OSError, AttributeError):
        pass

    ram_total_gib, ram_available_gib, swap_total_gib, swap_used_gib = _read_meminfo_gib()

    disk_total_gib: float | None = None
    disk_free_gib: float | None = None
    check_dir = root if root.exists() else next((p for p in root.parents if p.exists()), None)
    if check_dir is not None:
        try:
            sv = os.statvfs(check_dir)
            total_bytes = sv.f_blocks * sv.f_frsize
            free_bytes = sv.f_bavail * sv.f_frsize
            if total_bytes > 0:
                disk_total_gib = round(total_bytes / (1024 ** 3), 1)
                disk_free_gib = round(free_bytes / (1024 ** 3), 1)
        except OSError:
            pass

    return {
        "is_wsl2": _detect_is_wsl2(),
        "cpu_count": os.cpu_count(),
        "loadavg": loadavg,
        "ram_total_gib": ram_total_gib,
        "ram_available_gib": ram_available_gib,
        "swap_total_gib": swap_total_gib,
        "swap_used_gib": swap_used_gib,
        "root_disk_total_gib": disk_total_gib,
        "root_disk_free_gib": disk_free_gib,
        "active_runs": count_active_runs(root) if active_runs is None else active_runs,
    }


def active_gpu_runs_by_lock(root: Path, locks_dir: Path | None) -> tuple[dict[str, list[str]], list[str]]:
    """Read-only scan of runs/*/state.json to report live remote-run jobs holding GPU locks."""
    scan = _scan_live_runs(root, locks_dir)
    return scan["by_lock"], scan["active_gpu_runs"]


def queue_holder_runs(root: Path, job: Path, req: dict, state: dict | None = None) -> list[str]:
    try:
        next_key = _next_unheld_lock_key(req, state)
        target_locks = _resolved_locks_dir(req)
        if not next_key or target_locks is None:
            return []
        runs_dir = root / "runs"
        if runs_dir.is_symlink() or not runs_dir.is_dir():
            return []
        children = sorted(runs_dir.iterdir(), key=lambda p: p.name)
    except OSError:
        return []
    holders: list[str] = []
    for child in children:
        if child.name == job.name or child.name.startswith(".pending-"):
            continue
        try:
            if child.is_symlink() or not child.is_dir():
                continue
            st_p = child / "state.json"
            if st_p.is_symlink() or not st_p.is_file():
                continue
            other_st = read_json(st_p)
            if not isinstance(other_st, dict):
                continue
            status = other_st.get("status")
            if not isinstance(status, str) or status in TERMINAL:
                continue
            if not worker_process_alive(other_st):
                continue
            req_p = child / "request.json"
            if req_p.is_symlink() or not req_p.is_file():
                continue
            other_req = read_json(req_p)
            if not isinstance(other_req, dict):
                continue
            other_locks = _resolved_locks_dir(other_req)
            if other_locks is None or other_locks != target_locks:
                continue
            held = _effective_held_gpu_locks(other_st, other_req, worker_alive=True)
            if next_key in held:
                holders.append(child.name)
        except (ValueError, KeyError, TypeError, OverflowError, RuntimeError, OSError):
            continue
    return holders


def _blocker_summary_row(root: Path, run_id: str, now_dt: datetime) -> dict | None:
    if (
        not isinstance(run_id, str)
        or not run_id
        or "/" in run_id
        or "\\" in run_id
        or run_id in (".", "..")
        or run_id.startswith(".pending-")
    ):
        return None
    child = root / "runs" / run_id
    try:
        if child.is_symlink() or not child.is_dir():
            return None
        st_p = child / "state.json"
        if st_p.is_symlink() or not st_p.is_file():
            return None
        st = read_json(st_p)
        if not isinstance(st, dict) or not isinstance(st.get("status"), str):
            return None
        req: dict = {}
        req_p = child / "request.json"
        if not req_p.is_symlink() and req_p.is_file():
            raw_req = read_json(req_p)
            if isinstance(raw_req, dict):
                req = raw_req
    except (ValueError, KeyError, TypeError, OverflowError, RuntimeError, OSError):
        return None
    return _project_run_summary_row(
        run_id=run_id,
        status=st["status"],
        project_id=_clean_display_str(req.get("project_id"), 64),
        project_label=_clean_display_str(req.get("project_label"), 64),
        workspace_id=_clean_display_str(req.get("workspace_id"), 64),
        git_branch=_clean_display_str(req.get("git_branch"), 80),
        gpus=_valid_gpu_list(req.get("gpus")),
        started_at=st.get("started_at"),
        submitted_at=st.get("submitted_at"),
        now_dt=now_dt,
    )


def _attach_blocker_info(root: Path, job: Path, req: dict, out: dict) -> None:
    if out.get("status") == "queued" and out.get("waiting_for_lock"):
        holders = queue_holder_runs(root, job, req, state=out)
        if holders:
            out["blocked_by_runs"] = holders
            now_dt = datetime.now(timezone.utc)
            details = [d for rid in holders if (d := _blocker_summary_row(root, rid, now_dt)) is not None]
            if details:
                out["blocked_by_details"] = details


def state_of(
    job: Path,
    root: Path,
    trusted_path: str,
    *,
    include_blockers: bool = True,
    include_child_procs: bool = False,
) -> dict:
    state_path = job / "state.json"
    request_path = job / "request.json"
    if job.is_symlink() or state_path.is_symlink() or request_path.is_symlink():
        raise ValueError(f"Unsafe run metadata: {job}")
    if not state_path.is_file():
        raise ValueError(f"No such run: {job.name}")
    state = read_json(state_path)
    if not isinstance(state, dict):
        raise ValueError(f"Corrupt run metadata for {job.name}")
    t_session = session_name(root, job.name)
    if state["status"] not in TERMINAL and not run_process_alive(state):
        starting = _within_startup_grace(state)
        tmux_bin = shutil.which("tmux", path=trusted_path)
        has_tmux = starting or (
            tmux_bin is not None
            and subprocess.run([tmux_bin, "has-session", "-t", "=" + t_session], capture_output=True, timeout=5).returncode == 0
        )
        if not has_tmux:
            state = read_json(state_path)
            if not isinstance(state, dict):
                raise ValueError(f"Corrupt run metadata for {job.name}")
            if state["status"] not in TERMINAL and not run_process_alive(state):
                state["status"] = "cancelled" if (job / "cancel.request").exists() else "interrupted"
                state.setdefault("finished_at", now())
    req = read_json(request_path)
    if not isinstance(req, dict):
        raise ValueError(f"Corrupt run metadata for {job.name}")
    now_dt = datetime.now(timezone.utc)
    elapsed = None
    t0 = _parse_iso_utc(state.get("started_at"))
    if t0 is not None:
        t1 = _parse_iso_utc(state.get("finished_at")) or now_dt
        elapsed = round(max(0.0, (t1 - t0).total_seconds()), 3)
    queued_sec = None
    if state.get("status") == "queued":
        sub_dt = _parse_iso_utc(state.get("submitted_at"))
        if sub_dt is not None:
            queued_sec = round(max(0.0, (now_dt - sub_dt).total_seconds()), 3)
    out = {
        **state,
        "host": req["host"],
        "gpus": req.get("gpus", []),
        "gpu_uuids": req.get("gpu_uuids", []),
        "project_id": req.get("project_id", ""),
        "workspace_id": req.get("workspace_id", ""),
        "workdir": req["workdir"],
        "artifacts_dir": str(job / "artifacts"),
        "shared_dir": req.get("shared_dir", ""),
        "session": req.get("session", ""),
        "tmux_session": t_session,
        "elapsed_sec": elapsed,
        "git_commit": req.get("git_commit", ""),
        "git_branch": req.get("git_branch", ""),
        "git_dirty": req.get("git_dirty", False),
    }
    plabel = _clean_display_str(req.get("project_label"), 64)
    if plabel:
        out["project_label"] = plabel
    req_sha = _valid_sha256(req.get("sync_manifest_sha256"))
    if req_sha:
        out["sync_manifest_sha256"] = req_sha
    req_timeout = req.get("timeout_sec")
    if isinstance(req_timeout, (int, float)) and not isinstance(req_timeout, bool) and math.isfinite(req_timeout) and req_timeout > 0:
        out["timeout_sec"] = req_timeout
    if queued_sec is not None:
        out["queued_sec"] = queued_sec
    if include_blockers:
        _attach_blocker_info(root, job, req, out)
    if include_child_procs:
        pgid = _verified_running_pgid(out)
        if pgid is not None:
            cnt = _count_pgid_procs({pgid}).get(pgid, 0)
            if cnt > 0:
                out["child_procs"] = cnt
    return out


def wait_job_terminal(
    job: Path,
    root: Path,
    wait_sec: float,
    trusted_path: str,
    *,
    include_log: bool = True,
    offset: int | None = None,
    tail_bytes: int = 8192,
    raw_log: bool = False,
    wake_on_output: bool = False,
    binary_log: bool = False,
    return_on_lock_wait_sec: float | None = None,
    log_grep: str = "",
    log_exclude: str = "",
) -> dict:
    if log_grep or log_exclude:
        _compile_log_filter(log_grep, "log_grep")
        _compile_log_filter(log_exclude, "log_exclude")
        if raw_log or binary_log:
            raise ValueError("log_grep/log_exclude cannot be combined with raw_log or binary mode")
        if offset is not None:
            raise ValueError("log_grep/log_exclude cannot be combined with offset")
    deadline = time.monotonic() + wait_sec
    log_path = job / "run.log"
    state = state_of(job, root, trusted_path, include_blockers=False, include_child_procs=False)
    lock_wait_since = (
        time.monotonic()
        if (state.get("status") == "queued" and state.get("waiting_for_lock"))
        else None
    )
    while state["status"] not in TERMINAL and time.monotonic() < deadline:
        if return_on_lock_wait_sec is not None and lock_wait_since is not None:
            if (time.monotonic() - lock_wait_since) >= return_on_lock_wait_sec:
                break
        if wake_on_output and offset is not None and log_path.is_file() and log_path.stat().st_size > offset:
            break
        interval = 0.15 if wake_on_output else 0.5
        remaining = deadline - time.monotonic()
        if lock_wait_since is not None and return_on_lock_wait_sec is not None:
            remaining = min(remaining, max(0.0, return_on_lock_wait_sec - (time.monotonic() - lock_wait_since)))
        if remaining <= 0:
            break
        time.sleep(min(interval, max(0.05, remaining)))
        state = state_of(job, root, trusted_path, include_blockers=False, include_child_procs=False)
        if state.get("status") == "queued" and state.get("waiting_for_lock"):
            if lock_wait_since is None:
                lock_wait_since = time.monotonic()
        else:
            lock_wait_since = None
    if state.get("status") == "queued" and state.get("waiting_for_lock"):
        req_p = job / "request.json"
        if not req_p.is_symlink() and req_p.is_file():
            try:
                raw_req = read_json(req_p)
                if isinstance(raw_req, dict):
                    _attach_blocker_info(root, job, raw_req, state)
            except (ValueError, KeyError, TypeError, OverflowError, RuntimeError, OSError):
                pass
    elif state.get("status") == "running":
        pgid = _verified_running_pgid(state)
        if pgid is not None:
            cnt = _count_pgid_procs({pgid}).get(pgid, 0)
            if cnt > 0:
                state["child_procs"] = cnt
    if include_log:
        state["log"] = read_log_slice(
            log_path,
            offset=offset,
            tail_bytes=tail_bytes,
            raw_log=raw_log,
            binary=binary_log,
            active=state["status"] not in TERMINAL,
            log_grep=log_grep,
            log_exclude=log_exclude,
        )
    return state


def _static_request_fields(host_cfg: dict, request: dict) -> dict:
    """Normalize deterministic request fields WITHOUT invoking live nvidia-smi or PATH resolution."""
    req = dict(request)
    req.pop("require_workdir", None)
    req.pop("reuse_only", None)
    raw_if_busy = req.get("if_busy")
    if raw_if_busy is None or raw_if_busy == "queue":
        req.pop("if_busy", None)
    elif raw_if_busy == "fail":
        req["if_busy"] = "fail"
    else:
        raise ValueError(f"Invalid if_busy {raw_if_busy!r}; expected 'queue' or 'fail'")
    raw_timeout = req.get("timeout_sec")
    if raw_timeout is None:
        req.pop("timeout_sec", None)
    elif isinstance(raw_timeout, bool) or not isinstance(raw_timeout, (int, float)) or not math.isfinite(raw_timeout) or raw_timeout <= 0:
        raise ValueError(f"timeout_sec must be a finite positive number of seconds, got {raw_timeout!r}")
    else:
        req["timeout_sec"] = float(raw_timeout)
    gpu_cfg = host_cfg.get("gpu") or {}
    req["gpu_managed"] = bool(gpu_cfg)
    req["gpus"] = validate_gpu_indices(req.get("gpus", []), "gpus")
    if gpu_cfg:
        locks_raw = gpu_cfg.get("locks_dir") or join_remote_path(host_cfg["root"], "locks")
        req["locks_dir"] = expand_remote_path(locks_raw, "gpu.locks_dir")
    else:
        req["locks_dir"] = ""
    if req.get("shared_dir"):
        req["shared_dir"] = expand_remote_path(req["shared_dir"], "shared_dir")
    req["workdir"] = expand_remote_path(req["workdir"], "workdir")
    # Compute session_key AFTER expanding workdir so '~/' and absolute paths always hash identically!
    sess_name = req.get("session", "")
    req["session_key"] = session_key_for(req["workdir"], identifier(sess_name, "session")) if sess_name else ""
    req["config_env"] = check_env_map(
        req.get("config_env", {}), "config_env", reject_reserved=True, gpu_managed=req["gpu_managed"],
    )
    req["invocation_env"] = check_env_map(
        req.get("invocation_env", {}), "invocation_env", reject_reserved=True, gpu_managed=req["gpu_managed"],
    )
    return req


def normalize_request(root: Path, host_cfg: dict, request: dict, trusted_path: str, ssh_base_env: dict) -> dict:
    req = _static_request_fields(host_cfg, request)
    gpu_cfg = host_cfg.get("gpu") or {}
    configured_devices = validate_gpu_indices(gpu_cfg.get("devices", []), "host.gpu.devices") if gpu_cfg else []
    if req["gpus"]:
        indices, uuids, lock_keys = resolve_gpu_allocation(req["gpus"], configured_devices, trusted_path)
        req["gpus"] = indices
        req["gpu_uuids"] = uuids
        req["gpu_lock_keys"] = lock_keys
    else:
        req["gpu_uuids"] = []
        req["gpu_lock_keys"] = []

    workdir = Path(req["workdir"])
    ssh_base_path = ssh_base_env.get("PATH", "")
    effective_path, _ = resolve_path_layers(req.get("path_layers", []), ssh_base_path, workdir=workdir, strict=True)
    req["effective_path"] = effective_path
    req["trusted_path"] = trusted_path
    req["ssh_base_env"] = {
        k: v for k, v in ssh_base_env.items()
        if k not in SKIP_SSH_BASELINE_ENV and not k.startswith(SKIP_SESSION_PREFIXES)
    }
    return req


def _canonical_idempotency_view(req: dict) -> dict:
    """Compare semantic request fields without transient SSH baseline, retry flags, or resolved UUID churn."""
    drop = {
        "ssh_base_env", "trusted_path", "effective_path", "gpu_uuids", "gpu_lock_keys",
        "reuse_only", "project_label", "sync_manifest_sha256",
    }
    return {k: v for k, v in req.items() if k not in drop}


def remote_submit(
    root: Path,
    job: Path,
    host_cfg: dict,
    request: dict,
    worker_src: str,
    trusted_path: str,
    ssh_base_env: dict,
    *,
    shared_dirs: tuple[str, ...] | list[str] = (),
) -> dict:
    if job.is_symlink() or (job / "request.json").is_symlink():
        raise ValueError(f"Unsafe run metadata: {job}")
    # Check idempotency against saved request BEFORE live GPU/PATH probes so retries succeed even if env changed.
    if job.exists():
        static_req = _static_request_fields(host_cfg, request)
        existing = read_json(job / "request.json")
        if _canonical_idempotency_view(existing) != _canonical_idempotency_view(static_req):
            raise ValueError(f"Run ID {job.name} already belongs to a different request")
        return dict(state_of(job, root, trusted_path), reused=True)
    if request.get("reuse_only"):
        raise ValueError(
            f"Run ID {job.name} was removed while reusing an existing run; retry sync and submit"
        )

    req_to_save = normalize_request(root, host_cfg, request, trusted_path, ssh_base_env)
    workdir = Path(remote_path(req_to_save["workdir"], "workdir"))
    if request.get("require_workdir"):
        if workdir.exists() and not workdir.is_dir():
            raise ValueError(f"Remote workdir exists and is not a directory: {workdir}")
        if not workdir.is_dir():
            raise ValueError(
                f"No remote workspace at {workdir}. Sync it first, or run an ad-hoc command without a workspace "
                "(MCP: omit 'repo' with no_sync=true; CLI: --no-project --no-sync; defaults safely to "
                "<root>/adhoc — omit remote_dir unless targeting a specific subdirectory, never '/' or $HOME)."
            )
    if request.get("adhoc_existing_dir") and not workdir.is_dir():
        raise ValueError(f"Ad-hoc --remote-dir does not exist on host: {workdir}")
    validate_remote_workdir(root, workdir)
    check_directory_chain(workdir, "Remote workdir", trusted=not bool(request.get("adhoc_existing_dir")))
    found_marker: dict | None = None
    if req_to_save.get("project_id") and req_to_save.get("workspace_id"):
        # Managed project workspace MUST already own a valid matching marker with sync_completed=True.
        found_marker = _read_workspace_marker(workdir)
        if found_marker is None:
            raise ValueError(f"Managed workspace {workdir} is missing ownership marker; sync it first")
        _validate_workspace_owner(workdir, found_marker, {
            "project_id": req_to_save["project_id"],
            "workspace_id": req_to_save["workspace_id"],
            "root_commit": req_to_save.get("root_commit", ""),
            "managed": True,
        })
        if found_marker.get("sync_completed") is not True:
            raise ValueError(
                f"Managed workspace {workdir} has not completed a sync (sync_completed=false); run `remote-run sync` first"
            )
        marker_sha = _valid_sha256(found_marker.get("sync_manifest_sha256"))
        if marker_sha:
            req_to_save["sync_manifest_sha256"] = marker_sha
    sdir: Path | None = None
    if req_to_save.get("shared_dir") and req_to_save.get("project_id"):
        sdir = validate_remote_shared_dir(
            root, Path(remote_path(req_to_save["shared_dir"], "shared_dir")), req_to_save["project_id"],
        )
        sdir.mkdir(parents=True, exist_ok=True)
    if request.get("require_workdir") and shared_dirs and found_marker is not None:
        if sdir is None:
            raise ValueError("Cannot mount project shared directories without a managed shared_dir")
        reg_shares = _validated_registered_shares(found_marker.get("shared_links", {}), str(sdir))
        for raw_sh in shared_dirs:
            rel_sh = rel_path(raw_sh, "workspace.shared")
            link_p = workdir / rel_sh
            target_p = sdir / rel_sh
            check_directory_chain(link_p.parent, "Project shared mount parent", trusted=True)
            check_directory_chain(target_p, "Project shared directory", trusted=True)
            if link_p.is_symlink():
                actual_t = os.readlink(link_p)
                if reg_shares.get(rel_sh) != actual_t or link_p.resolve() != target_p.resolve():
                    raise ValueError(f"Refusing to reuse unowned or mismatched symlink at {link_p}")
            else:
                raise ValueError(
                    f"Shared directory {rel_sh!r} is not mounted in {workdir}; run `remote-run sync` to update mounts"
                )
    if req_to_save["locks_dir"]:
        validate_locks_dir(root, Path(req_to_save["locks_dir"]), workdir)

    active_runs_warn: list[str] = []
    if request.get("require_workdir") and req_to_save.get("project_id"):
        active_runs_warn = active_runs_for_workdir(root, str(workdir), trusted_path)

    tmux_bin = trusted_tool("tmux", trusted_path)
    bash_bin = trusted_tool("bash", trusted_path)
    if not request.get("adhoc_existing_dir") and not request.get("require_workdir") and not req_to_save.get("project_id"):
        workdir.mkdir(parents=True, exist_ok=True)
    runs_dir = root / "runs"
    private_directory(runs_dir)
    pending = Path(tempfile.mkdtemp(prefix=".pending-", dir=runs_dir))
    try:
        (pending / "artifacts").mkdir()
        write_json(pending / RUN_MARKER, {"schema_version": SCHEMA_VERSION, "run_id": job.name})
        write_json(pending / "request.json", req_to_save)
        write_json(pending / "state.json", {
            "run_id": job.name, "status": "queued", "waiting_for_lock": False, "submitted_at": now(),
        })
        write_private_text(pending / "worker.py", worker_src)
        pending.rename(job)
    finally:
        if pending.exists():
            shutil.rmtree(pending)
    t_sess = session_name(root, job.name)
    try:
        # Use isolated Python (-I -B) and trusted bash (--noprofile --norc) with BASH_ENV unset.
        args = [os.path.realpath(sys.executable), "-I", "-B", str(job / "worker.py"), "_worker", str(root), str(job)]
        cmd = "exec " + shlex.join(args) + " > " + shlex.quote(str(job / "run.log")) + " 2>&1"
        tmux_env = {k: v for k, v in os.environ.items() if k != "BASH_ENV"}
        tmux_env["PATH"] = trusted_path
        run_cmd(
            [tmux_bin, "new-session", "-d", "-s", t_sess, "-c", str(workdir), "--", bash_bin, "--noprofile", "--norc", "-c", cmd],
            env=tmux_env,
        )
    except Exception as error:
        # Reconcile before marking failed: if tmux/worker actually started despite error/timeout, do NOT overwrite!
        has_tmux = subprocess.run([tmux_bin, "has-session", "-t", "=" + t_sess], capture_output=True, timeout=5).returncode == 0
        with open_lock(job / "launch.lock") as guard:
            fcntl.flock(guard, fcntl.LOCK_EX)
            cur = read_json(job / "state.json")
            if not has_tmux and cur.get("status") not in TERMINAL and not run_process_alive(cur):
                cur.update(status="failed", error=str(error), finished_at=now())
                write_json(job / "state.json", cur)
        raise
    res_sub = dict(state_of(job, root, trusted_path), reused=False)
    if active_runs_warn:
        res_sub["active_runs_warning"] = active_runs_warn
    return res_sub


def _has_other_pgid_members(pgid: int, exclude_pid: int) -> bool:
    """Return True if any live (non-zombie) process OR thread other than exclude_pid belongs to process group pgid."""
    proc_root = Path("/proc")
    if not proc_root.is_dir():
        return False
    target = str(pgid)
    for entry in proc_root.iterdir():
        name = entry.name
        if not name.isdigit():
            continue
        pid = int(name)
        if pid == exclude_pid:
            continue
        try:
            fields = _read_proc_stat_fields(entry / "stat")
            # fields[0] is state ('Z' = zombie, 'X'/'x' = dead), fields[2] is pgrp
            if len(fields) < 3 or fields[2] != target:
                continue
            if _is_proc_entry_live(entry, fields):
                return True
        except (OSError, IndexError, UnicodeError):
            continue
    return False


def _kill_pinned_pgid(pgid: int, leader_pid: int, *, include_leader: bool = False) -> bool:
    """Signal a process group whose leader is still un-reaped (PID/PGID cannot be reused)."""
    exclude = -1 if include_leader else leader_pid
    with suppress(ProcessLookupError):
        os.killpg(pgid, signal.SIGTERM)
    deadline = time.monotonic() + 1.5
    while time.monotonic() < deadline and _has_other_pgid_members(pgid, exclude):
        time.sleep(0.05)
    if _has_other_pgid_members(pgid, exclude):
        with suppress(ProcessLookupError):
            os.killpg(pgid, signal.SIGKILL)
        kill_deadline = time.monotonic() + 1.5
        while time.monotonic() < kill_deadline and _has_other_pgid_members(pgid, exclude):
            time.sleep(0.05)
    return not _has_other_pgid_members(pgid, exclude)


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


def remote_cancel(root: Path, job: Path, trusted_path: str, *, grace_sec: float = 1.5) -> dict:
    if isinstance(grace_sec, bool) or not math.isfinite(grace_sec) or not (0.0 <= grace_sec <= 60.0):
        raise ValueError("grace_sec must be a finite number between 0 and 60 seconds")
    state = state_of(job, root, trusted_path, include_blockers=False)
    if state["status"] in TERMINAL:
        return state
    pgid = None
    child_id = None
    has_child = False
    with open_lock(job / "launch.lock") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        latest = read_json(job / "state.json")
        if latest["status"] in TERMINAL:
            return state_of(job, root, trusted_path, include_blockers=False)
        write_json(job / "cancel.request", {"requested_at": now()})
        pgid = latest.get("child_pgid")
        child_id = latest.get("child_identity")
        wpid = latest.get("worker_pid")
        has_child = owns_process(pgid, child_id, group=True)
        if not has_child and owns_process(wpid, latest.get("worker_identity")):
            with suppress(ProcessLookupError):
                os.kill(wpid, signal.SIGTERM)
    if has_child:
        kill_pgid(pgid, child_id, grace_sec=float(grace_sec), kill_wait_sec=5.0)
    tmux_bin = shutil.which("tmux", path=trusted_path)
    if tmux_bin:
        subprocess.run(
            [tmux_bin, "kill-session", "-t", "=" + session_name(root, job.name)],
            capture_output=True, check=False, timeout=5,
        )
    deadline = time.monotonic() + 8.0
    while time.monotonic() < deadline:
        latest = read_json(job / "state.json")
        if latest["status"] in TERMINAL or not run_process_alive(latest):
            break
        time.sleep(0.05)
    if latest["status"] not in TERMINAL and not run_process_alive(latest):
        latest.update(status="cancelled", waiting_for_lock=False, finished_at=now())
        latest.pop("held_gpu_locks", None)
        write_json(job / "state.json", latest)
    final_st = state_of(job, root, trusted_path, include_blockers=False)
    out = {**final_st, "cancellation_requested": True}
    if final_st["status"] not in TERMINAL:
        out["cancelling"] = True
    return out


# === Component 2 (Remote): Type-Neutral Pull Selection & Prune ===

def eligible_pull_files(
    job: Path,
    workdir: str,
    *,
    shared_dir: str = "",
    max_file_mib: int = 10,
    exclude_patterns: list[str] = (),
    explicit_artifacts: list[str] = (),
    extra_paths: list[str] = (),
    has_shared_paths: bool = False,
    paths_only: bool = False,
    remote_root: Path | None = None,
    locks_dir: Path | None = None,
) -> tuple[list[str], list[str], list[dict]]:
    if isinstance(max_file_mib, bool) or not isinstance(max_file_mib, int) or max_file_mib < 0:
        raise ValueError("max_file_mib must be a non-negative integer")
    if paths_only and not (extra_paths or has_shared_paths):
        raise ValueError("--paths-only requires at least one --path or --shared-path")
    if paths_only and explicit_artifacts:
        raise ValueError("--paths-only cannot be combined with --artifact")
    validated_excludes = [validate_pattern(p, "pull.exclude") for p in exclude_patterns]

    job_files: list[str] = []
    skipped: list[dict] = []
    if not paths_only:
        job_files = [n for n in ("state.json", "run.log") if not (job / n).is_symlink() and (job / n).is_file()]
        art_root = job / "artifacts"
        if explicit_artifacts:
            if not art_root.is_dir() or art_root.is_symlink():
                raise ValueError(f"Run has no artifacts directory: {job.name}")
            art_resolved = art_root.resolve()
            seen_art: set[str] = set()
            for raw_art in explicit_artifacts:
                rel_art = rel_path(raw_art, "artifact")
                target = art_root / rel_art
                if target.is_symlink() or not target.is_file():
                    raise ValueError(f"Requested artifact missing or not a regular file: {raw_art!r}")
                if not target.resolve().is_relative_to(art_resolved):
                    raise ValueError(f"Requested artifact escapes artifacts directory: {raw_art!r}")
                rel_job = f"artifacts/{rel_art}"
                if rel_job not in seen_art:
                    seen_art.add(rel_job)
                    job_files.append(rel_job)
        elif art_root.is_dir() and not art_root.is_symlink():
            art_resolved = art_root.resolve()
            limit_bytes = max_file_mib * 1024 * 1024
            for item in sorted(art_root.rglob("*")):
                if item.is_symlink() or not item.is_file():
                    continue
                if not item.resolve().is_relative_to(art_resolved):
                    continue
                rel_art = item.relative_to(art_root).as_posix()
                rel_job = f"artifacts/{rel_art}"
                size = item.stat().st_size
                matched_pat = next((pat for pat in validated_excludes if match_pattern(rel_art, pat)), None)
                if matched_pat is not None:
                    skipped.append({"path": rel_job, "size_bytes": size, "reason": f"excluded:{matched_pat}"})
                    continue
                if limit_bytes > 0 and size > limit_bytes:
                    skipped.append({"path": rel_job, "size_bytes": size, "reason": f"exceeds_{max_file_mib}mib"})
                    continue
                job_files.append(rel_job)

    workdir_files: list[str] = []
    if extra_paths:
        wroot_raw = Path(workdir)
        check_directory_chain(wroot_raw, "Pull workspace root", trusted=False)
        wroot = wroot_raw.resolve()
        sroot = None
        if shared_dir:
            sroot_raw = Path(shared_dir)
            if sroot_raw.exists() or sroot_raw.is_symlink():
                check_directory_chain(sroot_raw, "Pull shared root", trusted=False)
                sroot = sroot_raw.resolve()
        registered_shares: dict[str, str] = {}
        marker_data = _read_workspace_marker(wroot)
        if marker_data is not None:
            registered_shares = _validated_registered_shares(marker_data.get("shared_links", {}), str(sroot) if sroot else "")

        remote_controls = [
            (remote_root / name).resolve()
            for name in ("runs", "sessions", "locks", "cache", "retired-runs", "workspace-locks", "pull-stages", "transfer-stages", "submit.lock", ROOT_MARKER)
        ] if remote_root else []
        if locks_dir is not None:
            remote_controls.append(locks_dir.resolve())

        def private_path(path: Path) -> bool:
            return any(path.is_relative_to(control_path) for control_path in remote_controls)

        def walk_pinned_dir(base_dir: Path, rel_prefix: str, allowed_root: Path) -> None:
            dir_fd = os.open(base_dir, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
            try:
                stack_dirs: list[tuple[int, str]] = [(dir_fd, rel_prefix)]
                while stack_dirs:
                    cur_fd, cur_rel = stack_dirs.pop()
                    try:
                        entries = sorted(os.listdir(cur_fd))
                        sub_dirs: list[tuple[int, str]] = []
                        for name in entries:
                            st_ent = os.stat(name, dir_fd=cur_fd, follow_symlinks=False)
                            child_rel = f"{cur_rel}/{name}" if cur_rel else name
                            if stat.S_ISLNK(st_ent.st_mode):
                                continue
                            if stat.S_ISDIR(st_ent.st_mode):
                                sub_fd = os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=cur_fd)
                                sub_dirs.append((sub_fd, child_rel))
                            elif stat.S_ISREG(st_ent.st_mode):
                                candidate_res = (allowed_root / child_rel).resolve() if allowed_root == wroot else (base_dir / Path(child_rel).relative_to(rel_prefix)).resolve()
                                if not private_path(candidate_res) and candidate_res.is_relative_to(allowed_root):
                                    workdir_files.append(child_rel)
                        for pair in reversed(sub_dirs):
                            stack_dirs.append(pair)
                    finally:
                        os.close(cur_fd)
            except BaseException:
                raise

        for raw_rel in extra_paths:
            rel = rel_path(raw_rel, "pull path")
            # Check if rel enters a registered workspace share link (pinning to shared root without following arbitrary symlinks).
            matched_share = next(
                (s_rel for s_rel in registered_shares if rel == s_rel or rel.startswith(s_rel + "/")),
                None,
            )
            if matched_share is not None and sroot is not None:
                # Verify the share link itself is still the registered symlink.
                with workspace_file(wroot, matched_share) as (p_fd, leaf):
                    st_lnk = os.stat(leaf, dir_fd=p_fd, follow_symlinks=False)
                    if not stat.S_ISLNK(st_lnk.st_mode) or os.readlink(leaf, dir_fd=p_fd) != registered_shares[matched_share]:
                        raise ValueError(f"Unowned or modified shared link for pull path: {raw_rel!r}")
                sub_rel = rel[len(matched_share):].lstrip("/")
                base_target = (sroot / matched_share / sub_rel) if sub_rel else (sroot / matched_share)
                # Ensure no symlink hops under sroot.
                with workspace_file(sroot, f"{matched_share}/{sub_rel}" if sub_rel else matched_share) as (s_fd, s_leaf):
                    st_t = os.stat(s_leaf, dir_fd=s_fd, follow_symlinks=False)
                    if stat.S_ISLNK(st_t.st_mode):
                        raise ValueError(f"Requested workspace path cannot be a symlink: {raw_rel!r}")
                if not base_target.exists():
                    raise ValueError(f"Requested workspace path missing: {raw_rel!r}")
                resolved = base_target.resolve()
                if private_path(resolved) or not resolved.is_relative_to(sroot):
                    raise ValueError(f"Path escapes workspace shared root: {raw_rel!r}")
                if stat.S_ISDIR(st_t.st_mode):
                    walk_pinned_dir(base_target, rel, sroot)
                elif stat.S_ISREG(st_t.st_mode):
                    workdir_files.append(rel)
            else:
                try:
                    with workspace_file(wroot, rel) as (p_fd, leaf):
                        st_t = os.stat(leaf, dir_fd=p_fd, follow_symlinks=False)
                except FileNotFoundError as exc:
                    raise ValueError(f"Requested workspace path missing: {raw_rel!r}") from exc
                if stat.S_ISLNK(st_t.st_mode):
                    raise ValueError(f"Requested workspace path cannot be an arbitrary symlink: {raw_rel!r}")
                target = wroot / rel
                resolved = target.resolve()
                if private_path(resolved) or not resolved.is_relative_to(wroot):
                    raise ValueError(f"Path escapes workspace: {raw_rel!r}")
                if stat.S_ISDIR(st_t.st_mode):
                    walk_pinned_dir(target, rel, wroot)
                elif stat.S_ISREG(st_t.st_mode):
                    workdir_files.append(rel)
    return job_files, workdir_files, skipped


def eligible_shared_pull_files(
    root: Path,
    shared_dir_raw: str,
    project_id: str,
    shared_paths: list[str],
    *,
    locks_dir: Path | None = None,
) -> tuple[Path, list[str]]:
    """Resolve and validate explicit regular files/dirs inside project shared/ without following symlinks."""
    if not project_id or not shared_dir_raw:
        raise ValueError("Pulling shared_paths requires a managed project with shared_dir")
    sroot = validate_remote_shared_dir(
        root, Path(expand_remote_path(shared_dir_raw, "shared_dir")), project_id,
    )
    if not sroot.is_dir():
        raise ValueError(f"Project shared directory does not exist on host: {sroot}")
    check_directory_chain(sroot, "Pull shared root", trusted=False)

    remote_controls = [
        (root / name).resolve()
        for name in ("runs", "sessions", "locks", "cache", "retired-runs", "workspace-locks", "pull-stages", "transfer-stages", "submit.lock", ROOT_MARKER)
    ]
    if locks_dir is not None:
        remote_controls.append(locks_dir.resolve())

    def private_path(path: Path) -> bool:
        return any(path.is_relative_to(control_path) for control_path in remote_controls)

    files: list[str] = []
    seen: set[str] = set()
    for raw_rel in shared_paths:
        rel = rel_path(raw_rel, "shared pull path")
        if is_hard_excluded(rel) or _is_private_remote_run_state(rel):
            raise ValueError(f"Refusing security-excluded shared pull path: {raw_rel!r}")
        try:
            with workspace_file(sroot, rel) as (p_fd, leaf):
                st_t = os.stat(leaf, dir_fd=p_fd, follow_symlinks=False)
                if stat.S_ISLNK(st_t.st_mode):
                    raise ValueError(f"Requested shared path cannot be a symlink: {raw_rel!r}")
                target = sroot / rel
                resolved = target.resolve()
                if private_path(resolved) or not resolved.is_relative_to(sroot):
                    raise ValueError(f"Path escapes shared root: {raw_rel!r}")
                if stat.S_ISREG(st_t.st_mode):
                    if rel not in seen:
                        seen.add(rel)
                        files.append(rel)
                    continue
                if not stat.S_ISDIR(st_t.st_mode):
                    raise ValueError(f"Requested shared path is not a regular file or directory: {raw_rel!r}")
                start_fd = os.open(leaf, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=p_fd)
        except FileNotFoundError as exc:
            raise ValueError(f"Requested shared path missing: {raw_rel!r}") from exc
        except NotADirectoryError as exc:
            raise ValueError(f"Symlink or non-directory parent in shared pull path: {raw_rel!r}") from exc

        found_under_dir = 0
        stack_dirs: list[tuple[int, str]] = [(start_fd, rel)]
        try:
            while stack_dirs:
                cur_fd, cur_rel = stack_dirs.pop()
                sub_dirs: list[tuple[int, str]] = []
                try:
                    for name in sorted(os.listdir(cur_fd)):
                        child_rel = f"{cur_rel}/{name}"
                        if is_hard_excluded(child_rel) or _is_private_remote_run_state(child_rel):
                            continue
                        st_ent = os.stat(name, dir_fd=cur_fd, follow_symlinks=False)
                        if stat.S_ISLNK(st_ent.st_mode):
                            continue
                        if stat.S_ISDIR(st_ent.st_mode):
                            sub_fd = os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=cur_fd)
                            sub_dirs.append((sub_fd, child_rel))
                        elif stat.S_ISREG(st_ent.st_mode):
                            candidate_res = (sroot / child_rel).resolve()
                            if not private_path(candidate_res) and candidate_res.is_relative_to(sroot):
                                found_under_dir += 1
                                if child_rel not in seen:
                                    seen.add(child_rel)
                                    files.append(child_rel)
                    for pair in reversed(sub_dirs):
                        stack_dirs.append(pair)
                except BaseException:
                    for sfd, _ in sub_dirs:
                        with suppress(OSError):
                            os.close(sfd)
                    raise
                finally:
                    os.close(cur_fd)
        except BaseException:
            for rem_fd, _ in stack_dirs:
                with suppress(OSError):
                    os.close(rem_fd)
            raise
        if found_under_dir == 0:
            raise ValueError(f"No pullable regular files found under shared path: {raw_rel!r}")

    return sroot, files


def dir_size_bytes(path: Path) -> int:
    total = 0
    if not path.exists():
        return 0
    for item in path.rglob("*"):
        if item.is_file() and not item.is_symlink():
            with suppress(OSError):
                total += item.stat().st_size
    return total


def prune_runs(root: Path, host_name: str, days: float, apply_del: bool, trusted_path: str, *, verbose: bool = False) -> dict:
    cutoff = time.time() - max(0.0, days) * 86400.0
    runs_dir = root / "runs"
    pruned: list[dict] = []
    skipped_unmanaged: list[dict] = []
    skipped_by_reason: dict[str, int] = {}
    reclaimed_bytes = 0

    def record_skip(path: Path, reason: str) -> None:
        skipped_unmanaged.append({"path": str(path), "reason": reason})
        skipped_by_reason[reason] = skipped_by_reason.get(reason, 0) + 1

    if private_directory(runs_dir, create=False):
        tmux_bin = shutil.which("tmux", path=trusted_path)
        live_sessions: set[str] = set()
        if tmux_bin:
            tsess_proc = subprocess.run(
                [tmux_bin, "list-sessions", "-F", "#{session_name}"],
                capture_output=True, text=True, timeout=5,
            )
            if tsess_proc.returncode == 0 and isinstance(tsess_proc.stdout, str):
                live_sessions = set(tsess_proc.stdout.splitlines())
        for child in sorted(runs_dir.iterdir()):
            try:
                original = child.lstat()
            except FileNotFoundError:
                continue
            if not stat.S_ISDIR(original.st_mode) or original.st_uid != os.geteuid():
                record_skip(child, "symlink_or_non_dir")
                continue
            mark_p = child / RUN_MARKER
            try:
                mark_info = mark_p.lstat()
                marked = (
                    stat.S_ISREG(mark_info.st_mode)
                    and mark_info.st_uid == os.geteuid()
                    and mark_info.st_nlink == 1
                    and not (mark_info.st_mode & 0o022)
                    and read_json(mark_p) == {"schema_version": SCHEMA_VERSION, "run_id": child.name}
                )
            except (ValueError, OSError):
                marked = False
            if not marked:
                record_skip(child, "unrecognized_metadata")
                continue
            req_p, st_p = child / "request.json", child / "state.json"
            if req_p.is_symlink() or st_p.is_symlink() or not (req_p.is_file() and st_p.is_file()):
                record_skip(child, "missing_metadata")
                continue
            if session_name(root, child.name) in live_sessions:
                continue
            raw_st, raw_req = {}, {}
            with suppress(ValueError, KeyError, OSError):
                loaded_st = read_json(st_p)
                if isinstance(loaded_st, dict):
                    raw_st = loaded_st
            with suppress(ValueError, KeyError, OSError):
                loaded_req = read_json(req_p)
                if isinstance(loaded_req, dict):
                    raw_req = loaded_req
            if raw_st.get("run_id") != child.name or not isinstance(raw_req.get("host"), str) or not raw_req["host"]:
                record_skip(child, "unrecognized_metadata")
                continue
            if single_pid_alive(raw_st.get("worker_pid")) or pid_alive(raw_st.get("child_pgid")):
                continue
            mtime = original.st_mtime
            if mtime > cutoff:
                continue
            raw_status = raw_st.get("status")
            if isinstance(raw_status, str) and raw_status in TERMINAL:
                status_label = raw_status
            elif isinstance(raw_status, str) and raw_status:
                if (time.time() - mtime) < 5.0:
                    continue
                try:
                    st = state_of(child, root, trusted_path, include_blockers=False)
                    status_label = st["status"]
                    if not isinstance(status_label, str) or status_label not in TERMINAL:
                        continue
                except (ValueError, KeyError, TypeError, OSError):
                    record_skip(child, "unconfirmed_state")
                    continue
            else:
                record_skip(child, "unrecognized_metadata")
                continue
            sz = dir_size_bytes(child)
            if apply_del:
                retired = root / "retired-runs"
                with open_lock(root / "submit.lock") as lock:
                    try:
                        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                        fresh = child.lstat()
                    except (BlockingIOError, FileNotFoundError):
                        record_skip(child, "busy_or_missing")
                        continue
                    if (fresh.st_dev, fresh.st_ino, fresh.st_ctime_ns) != (
                        original.st_dev, original.st_ino, original.st_ctime_ns,
                    ):
                        record_skip(child, "changed_during_prune")
                        continue
                    if raw_st.get("status") not in TERMINAL:
                        try:
                            if state_of(child, root, trusted_path, include_blockers=False)["status"] not in TERMINAL:
                                continue
                        except (ValueError, KeyError, OSError):
                            continue
                    try:
                        jlock_ctx = open_lock(child / "launch.lock")
                    except (ValueError, OSError):
                        record_skip(child, "busy_or_missing")
                        continue
                    with jlock_ctx as jlock:
                        try:
                            fcntl.flock(jlock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                        except (BlockingIOError, FileNotFoundError, OSError):
                            record_skip(child, "busy_or_missing")
                            continue
                        private_directory(retired)
                        removed = retired / uuid4().hex
                        child.rename(removed)
                shutil.rmtree(removed)
            pruned.append({"run_id": child.name, "status": status_label, "bytes": sz})
            reclaimed_bytes += sz

    workspaces = []
    proj_dir = root / "projects"
    if proj_dir.is_dir():
        for ws in sorted(proj_dir.glob("*/workspaces/*")):
            if ws.is_dir() and not ws.is_symlink():
                workspaces.append({"path": str(ws)})

    sample_limit = len(skipped_unmanaged) if verbose else 20
    return {
        "host": host_name,
        "days": days,
        "applied": apply_del,
        "runs_count": len(pruned),
        "reclaimed_bytes": reclaimed_bytes,
        "runs": pruned,
        "skipped_unmanaged_count": len(skipped_unmanaged),
        "skipped_by_reason": skipped_by_reason,
        "skipped_unmanaged": skipped_unmanaged[:sample_limit],
        "skipped_unmanaged_truncated": len(skipped_unmanaged) > sample_limit,
        "workspaces": workspaces,
    }


# === Component 3 (Remote): Opt-In Persistent Session & Worker Runtime ===

def session_file(root: Path, session_key: str) -> Path:
    return root / "sessions" / f"{session_key}.json"


def load_session(root: Path, session_key: str, fallback_cwd: str) -> tuple[str, dict[str, str], set[str]]:
    if not session_key:
        return fallback_cwd, {}, set()
    path = session_file(root, session_key)
    if path.is_symlink():
        raise ValueError("Symlink session metadata")
    if not path.is_file():
        return fallback_cwd, {}, set()
    data = read_json(path)
    cwd = data.get("cwd", fallback_cwd)
    if not Path(cwd).is_dir():
        cwd = fallback_cwd
    raw_env = {
        k: v for k, v in dict(data.get("env", {})).items()
        if k not in SKIP_SESSION_ENV and not k.startswith(SKIP_SESSION_PREFIXES)
    }
    raw_unset = {
        k for k in set(data.get("unset", []))
        if k not in SKIP_SESSION_ENV and not k.startswith(SKIP_SESSION_PREFIXES)
    }
    return cwd, raw_env, raw_unset


def update_session(
    root: Path,
    session_key: str,
    session_name_user: str,
    workdir: str,
    cwd_out: Path,
    env_out: Path,
    baseline_env: dict[str, str],
    prev_session_env: dict[str, str],
    prev_unset: set[str],
) -> str | None:
    if not session_key or not cwd_out.is_file() or not env_out.is_file():
        return None
    new_cwd = os.fsdecode(cwd_out.read_bytes().removesuffix(b"\n"))
    if not new_cwd or not Path(new_cwd).is_dir():
        new_cwd = None
    env_bytes = env_out.read_bytes()
    after_env: dict[str, str] = {}
    for entry in env_bytes.split(b"\x00"):
        if b"=" in entry:
            k, v = entry.split(b"=", 1)
            after_env[os.fsdecode(k)] = os.fsdecode(v)
    if not after_env:
        return None
    meaningful = lambda key: key not in SKIP_SESSION_ENV and not key.startswith(SKIP_SESSION_PREFIXES)
    changed = {k: v for k, v in after_env.items() if meaningful(k) and baseline_env.get(k) != v}
    removed = {k for k in baseline_env.keys() - after_env.keys() if meaningful(k)}
    merged = {k: v for k, v in prev_session_env.items() if k not in removed}
    merged.update(changed)
    write_json(session_file(root, session_key), {
        "name": session_name_user,
        "workdir": workdir,
        "cwd": new_cwd or workdir,
        "env": merged,
        "unset": sorted((prev_unset | removed) - changed.keys()),
        "updated_at": now(),
    })
    return new_cwd


def _make_child_preexec(raise_oom_adj: bool):
    if not raise_oom_adj:
        return None

    def _preexec() -> None:
        with suppress(OSError, ValueError):
            with open("/proc/self/oom_score_adj", "rb") as rfh:
                raw = rfh.read().strip()
            cur = int(raw) if raw else 0
            if cur < 500:
                with open("/proc/self/oom_score_adj", "wb") as wfh:
                    wfh.write(b"500")

    return _preexec


def worker(root: Path, job: Path) -> None:
    request = read_json(job / "request.json")
    state_path = job / "state.json"
    state = read_json(state_path)
    gpu_managed = bool(request.get("gpu_managed", False))
    lock_keys = list(request.get("gpu_lock_keys") or [])
    locks_dir = Path(request["locks_dir"]) if request.get("locks_dir") else None
    if lock_keys:
        if locks_dir is None:
            raise ValueError("GPU locks_dir missing for GPU job")
        private_directory(locks_dir, tighten=locks_dir == root / "locks")
    proc = None
    leader_reaped = False

    def forward_sig(signum, _frame):
        # Never reap inside signal handler, and verify identity before signaling so we never signal a reaped/reused PGID.
        if proc is not None and not leader_reaped and owns_process(proc.pid, state.get("child_identity"), group=True):
            with suppress(ProcessLookupError):
                os.killpg(proc.pid, signal.SIGTERM)
        elif proc is None:
            raise SystemExit(143)

    signal.signal(signal.SIGTERM, forward_sig)
    signal.signal(signal.SIGHUP, forward_sig)

    try:
        with open_lock(job / "launch.lock") as guard:
            fcntl.flock(guard, fcntl.LOCK_EX)
            if (job / "cancel.request").exists():
                state.update(status="cancelled", waiting_for_lock=False)
                return
            state["worker_pid"] = os.getpid()
            state["worker_identity"] = process_identity(os.getpid())
            write_json(state_path, state)

        with ExitStack() as stack:
            # Acquire GPU locks FIRST, session_lock SECOND (total order gpu-* < session-* -> deadlock-free,
            # and GPU-queued jobs never stall CPU jobs sharing the same session name).
            held_locks: list[str] = []
            if_busy = request.get("if_busy", "queue")
            if lock_keys:
                state.update(waiting_for_lock=True, held_gpu_locks=[])
                write_json(state_path, state)
            for key in lock_keys:
                assert locks_dir is not None
                handle = stack.enter_context(open_lock(locks_dir / f"{key}.lock"))
                if if_busy == "fail":
                    try:
                        fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    except BlockingIOError:
                        # Retry once after brief yield so a microsecond LOCK_SH doctor probe cannot cause spurious busy.
                        time.sleep(0.02)
                        try:
                            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
                        except BlockingIOError:
                            holders = queue_holder_runs(root, job, request, state=state)
                            state.update(
                                status="busy",
                                waiting_for_lock=False,
                                error=f"GPU lock {key} is busy",
                            )
                            if holders:
                                state["blocked_by_runs"] = holders
                                now_dt = datetime.now(timezone.utc)
                                details = [d for rid in holders if (d := _blocker_summary_row(root, rid, now_dt)) is not None]
                                if details:
                                    state["blocked_by_details"] = details
                            else:
                                state["locked_externally"] = True
                            return
                else:
                    fcntl.flock(handle, fcntl.LOCK_EX)
                held_locks.append(key)
                state.update(held_gpu_locks=list(held_locks))
                write_json(state_path, state)
            if lock_keys:
                state.update(waiting_for_lock=False)
                write_json(state_path, state)
            session_key = request.get("session_key", "")
            if session_key:
                identifier(session_key, "session key")
                session_dir = root / "sessions"
                private_directory(session_dir)
                session_lock = stack.enter_context(open_lock(session_dir / f"{session_key}.lock"))
                fcntl.flock(session_lock, fcntl.LOCK_EX)
            if (job / "cancel.request").exists():
                state.update(waiting_for_lock=False, status="cancelled")
                write_json(state_path, state)
                return
            state.update(waiting_for_lock=False)
            write_json(state_path, state)

            workdir = Path(request["workdir"])
            default_cwd = (
                str(workdir / request["rel_subdir"])
                if (request.get("rel_subdir") and (workdir / request["rel_subdir"]).is_dir())
                else str(workdir)
            )
            cwd, session_env, session_unset = load_session(root, session_key, default_cwd)

            # Strict literal env assembly with reserved-key enforcement at worker boundary too:
            # SSH baseline -> config layers -> saved session deltas -> invocation --env -> tool-owned metadata & GPU mask
            config_env = check_env_map(
                request.get("config_env", {}), "config_env", reject_reserved=True, gpu_managed=gpu_managed,
            )
            invocation_env = check_env_map(
                request.get("invocation_env", {}), "invocation_env", reject_reserved=True, gpu_managed=gpu_managed,
            )
            env: dict[str, str] = {
                k: v for k, v in dict(request.get("ssh_base_env", {})).items()
                if k not in RESERVED_ENV_KEYS and not k.startswith("REMOTE_RUN_")
            }
            env.update(config_env)
            env.update(session_env)
            for key in session_unset:
                env.pop(key, None)
            env.update(invocation_env)
            env.pop("BASH_ENV", None)

            env["PATH"] = request["effective_path"]
            env["REMOTE_RUN_ID"] = job.name
            env["REMOTE_RUN_HOST"] = request["host"]
            env["REMOTE_RUN_WORKSPACE"] = str(workdir)
            env["REMOTE_RUN_ARTIFACTS"] = str(job / "artifacts")
            if request.get("shared_dir") and request.get("project_id"):
                sdir_w = validate_remote_shared_dir(
                    root, Path(expand_remote_path(request["shared_dir"], "shared_dir")), request["project_id"],
                )
                sdir_w.mkdir(parents=True, exist_ok=True)
                validate_remote_shared_dir(root, sdir_w, request["project_id"])
                env["REMOTE_RUN_SHARED"] = str(sdir_w)
            if gpu_managed:
                if request.get("gpu_uuids"):
                    env["CUDA_VISIBLE_DEVICES"] = ",".join(request["gpu_uuids"])
                else:
                    env["CUDA_VISIBLE_DEVICES"] = ""

            trusted_path = request.get("trusted_path", "")
            bash_bin = trusted_tool("bash", trusted_path)
            cwd_out = job / ".session_cwd"
            env_out = job / ".session_env"
            if session_key:
                wrapper = (
                    "__rr_finish() { local rc=$?; pwd -P > \"$__RR_CWD_FILE\" 2>/dev/null || true; "
                    "(/usr/bin/env -0 || env -0) > \"$__RR_ENV_FILE\" 2>/dev/null || true; exit \"$rc\"; }; "
                    "trap __rr_finish EXIT; "
                )
                env["__RR_CWD_FILE"] = str(cwd_out)
                env["__RR_ENV_FILE"] = str(env_out)
            else:
                wrapper = ""

            if request.get("shell"):
                launch_argv = [bash_bin, "--noprofile", "--norc", "-c", wrapper + request["shell"]]
            else:
                cmd_args = list(request["argv"])
                if not cmd_args:
                    raise ValueError("Request has neither 'shell' nor non-empty 'argv'")
                probe = probe_executable(cmd_args[0], env["PATH"], cwd=Path(cwd))
                if not probe["ok"] or not probe["resolved"]:
                    raise ValueError(
                        f"Executable {cmd_args[0]!r} not found or not executable ({probe['reason']})"
                    )
                # Preserve exact resolved executable path & original argv[1:] without mutating args.
                resolved_argv = [probe["resolved"], *cmd_args[1:]]
                if session_key:
                    launch_argv = [bash_bin, "--noprofile", "--norc", "-c", wrapper + '"$@"', "remote-run", *resolved_argv]
                else:
                    launch_argv = resolved_argv

            baseline_env = dict(env)
            # Keep launch + wait + PGID drain inside one try/finally INSIDE the ExitStack so even a
            # post-launch state-write error kills/drains the entire process group BEFORE releasing GPU locks!
            rc = None
            timed_out = False
            timeout_sec = request.get("timeout_sec")
            child_preexec = _make_child_preexec(
                gpu_managed and not lock_keys and sys.platform.startswith("linux") and _any_gpu_lock_held(locks_dir)
            )
            try:
                with open_lock(job / "launch.lock") as guard:
                    fcntl.flock(guard, fcntl.LOCK_EX)
                    if (job / "cancel.request").exists():
                        state.update(status="cancelled")
                        return
                    proc = subprocess.Popen(
                        launch_argv, cwd=cwd, env=env, stdin=subprocess.DEVNULL,
                        start_new_session=True, preexec_fn=child_preexec,
                    )
                    state.update(
                        status="running", started_at=now(), child_pgid=proc.pid,
                        child_identity=process_identity(proc.pid), cwd=cwd,
                    )
                    write_json(state_path, state)
                has_waitid = hasattr(os, "waitid") and hasattr(os, "P_PID") and hasattr(os, "WNOWAIT") and hasattr(os, "WNOHANG")
                has_proc = Path("/proc").is_dir()
                if timeout_sec is not None:
                    run_deadline = time.monotonic() + float(timeout_sec)
                    while True:
                        exited = False
                        if has_waitid:
                            try:
                                res = os.waitid(os.P_PID, proc.pid, os.WEXITED | os.WNOWAIT | os.WNOHANG)
                                exited = res is not None
                            except ChildProcessError:
                                exited = True
                            except InterruptedError:
                                continue
                        else:
                            if proc.poll() is not None:
                                leader_reaped = True
                                exited = True
                        if exited:
                            break
                        if (job / "cancel.request").exists():
                            break
                        remaining = run_deadline - time.monotonic()
                        if remaining <= 0:
                            timed_out = True
                            with suppress(ProcessLookupError):
                                os.killpg(proc.pid, signal.SIGTERM)
                            grace_deadline = time.monotonic() + 5.0
                            while time.monotonic() < grace_deadline:
                                if has_waitid:
                                    try:
                                        res = os.waitid(os.P_PID, proc.pid, os.WEXITED | os.WNOWAIT | os.WNOHANG)
                                        leader_done = res is not None
                                    except ChildProcessError:
                                        leader_done = True
                                    except InterruptedError:
                                        continue
                                    if leader_done and not _has_other_pgid_members(proc.pid, proc.pid):
                                        break
                                elif has_proc:
                                    if not _has_other_pgid_members(proc.pid, -1):
                                        break
                                elif proc.poll() is not None:
                                    leader_reaped = True
                                    break
                                time.sleep(min(0.1, max(0.02, grace_deadline - time.monotonic())))
                            else:
                                if not leader_reaped:
                                    with suppress(ProcessLookupError):
                                        os.killpg(proc.pid, signal.SIGKILL)
                                    kill_deadline = time.monotonic() + 1.0
                                    excl = proc.pid if has_waitid else -1
                                    while time.monotonic() < kill_deadline and _has_other_pgid_members(proc.pid, excl):
                                        with suppress(ProcessLookupError):
                                            os.killpg(proc.pid, signal.SIGKILL)
                                        time.sleep(0.05)
                            break
                        time.sleep(min(0.2, max(0.02, remaining)))
                if has_waitid and not leader_reaped:
                    while True:
                        try:
                            os.waitid(os.P_PID, proc.pid, os.WEXITED | os.WNOWAIT)
                            break
                        except ChildProcessError:
                            break
                        except InterruptedError:
                            continue
                    if _has_other_pgid_members(proc.pid, proc.pid):
                        if timed_out:
                            drain_deadline = time.monotonic() + 1.0
                            while time.monotonic() < drain_deadline and _has_other_pgid_members(proc.pid, proc.pid):
                                with suppress(ProcessLookupError):
                                    os.killpg(proc.pid, signal.SIGKILL)
                                time.sleep(0.05)
                        elif (job / "cancel.request").exists():
                            _kill_pinned_pgid(proc.pid, proc.pid)
                        else:
                            drain_deadline = time.monotonic() + 2.0
                            while time.monotonic() < drain_deadline and _has_other_pgid_members(proc.pid, proc.pid):
                                time.sleep(0.05)
                            if _has_other_pgid_members(proc.pid, proc.pid) and lock_keys:
                                _kill_pinned_pgid(proc.pid, proc.pid)
                    if lock_keys:
                        while _has_other_pgid_members(proc.pid, proc.pid):
                            with suppress(ProcessLookupError):
                                os.killpg(proc.pid, signal.SIGKILL)
                            time.sleep(0.1)
                leader_reaped = True
                rc = proc.wait()
            finally:
                if proc is not None and not leader_reaped:
                    # Leader (or a sibling thread inside leader) may still be alive and SIGTERM-resistant.
                    # Keep the leader UN-REAPED via waitid(WNOWAIT) while killing/draining the PGID so the
                    # kernel CANNOT recycle proc.pid as a new PGID before every member & thread is gone!
                    _kill_pinned_pgid(proc.pid, proc.pid, include_leader=True)
                    if lock_keys:
                        has_waitid = hasattr(os, "waitid") and hasattr(os, "P_PID") and hasattr(os, "WNOWAIT") and hasattr(os, "WNOHANG")
                        leader_exited = False
                        while True:
                            with suppress(ProcessLookupError):
                                os.killpg(proc.pid, signal.SIGKILL)
                            if has_waitid and not leader_exited:
                                try:
                                    res = os.waitid(os.P_PID, proc.pid, os.WEXITED | os.WNOWAIT | os.WNOHANG)
                                    leader_exited = res is not None
                                except ChildProcessError:
                                    leader_exited = True
                                except InterruptedError:
                                    continue
                            elif not has_waitid:
                                leader_exited = not _has_other_pgid_members(proc.pid, -1)
                            if leader_exited and not _has_other_pgid_members(proc.pid, proc.pid):
                                break
                            time.sleep(0.05)
                        leader_reaped = True
                        with suppress(OSError):
                            proc.wait(timeout=5)
                    else:
                        with suppress(ProcessLookupError):
                            os.killpg(proc.pid, signal.SIGKILL)
                        leader_reaped = True
                        with suppress(OSError):
                            proc.wait(timeout=5)
            if (job / "cancel.request").exists():
                state.update(exit_code=rc, status="cancelled")
            elif timed_out:
                state.update(exit_code=rc, status="timed_out", error=f"Job timed out after {float(timeout_sec):g}s")
            else:
                state.update(exit_code=rc, status="completed" if rc == 0 else "failed")
                if rc == 0 and session_key:
                    new_cwd = update_session(
                        root, session_key, request.get("session", ""), str(workdir),
                        cwd_out, env_out, baseline_env, session_env, session_unset,
                    )
                    if new_cwd:
                        state["cwd"] = new_cwd
    except SystemExit:
        if proc is not None:
            kill_pgid(proc.pid, state.get("child_identity"))
        state.update(waiting_for_lock=False, status="cancelled" if (job / "cancel.request").exists() else "interrupted")
    except Exception as error:
        if proc is not None:
            kill_pgid(proc.pid, state.get("child_identity"))
        state.update(waiting_for_lock=False, status="failed", error=str(error))
        raise
    finally:
        for tmp in (job / ".session_cwd", job / ".session_env"):
            tmp.unlink(missing_ok=True)
        state.pop("held_gpu_locks", None)
        state["finished_at"] = now()
        write_json(state_path, state)
        with suppress(OSError):
            (job / "worker.py").unlink(missing_ok=True)


# === RPC Control Plane (Versioned Envelope, Read-Only Doctor) ===

def reply_line(value: dict) -> str:
    envelope = {"protocol_version": PROTOCOL_VERSION, "data": value}
    return CONTROL_REPLY + json.dumps(envelope, allow_nan=False)


def parse_reply(output: str) -> dict:
    replies = [line[len(CONTROL_REPLY):] for line in output.splitlines() if line.startswith(CONTROL_REPLY)]
    if len(replies) != 1:
        raise ValueError(
            "Could not read the remote worker reply. Check SSH shell startup output and remote Python 3.11+."
        )
    envelope = json.loads(replies[0])
    if not isinstance(envelope, dict) or envelope.get("protocol_version") != PROTOCOL_VERSION or "data" not in envelope:
        raise ValueError("Incompatible remote worker protocol reply")
    return envelope["data"]


def _stage_pinned_regular_file(src_root: Path, rel: str, dst_root: Path, *, max_bytes: int = 0) -> None:
    """Copy a verified regular file using O_NOFOLLOW descriptor traversal into a private pull stage.
    If max_bytes > 0, enforce the byte cap directly on the pinned file descriptor (preventing post-stat growth).
    """
    with workspace_file(src_root, rel) as (parent_fd, leaf):
        fd = os.open(leaf, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=parent_fd)
        with os.fdopen(fd, "rb") as src_stream:
            info = os.fstat(fd)
            if not stat.S_ISREG(info.st_mode):
                raise ValueError(f"Pull path changed to non-regular file: {rel!r}")
            if max_bytes > 0 and info.st_size > max_bytes:
                raise ValueError(f"Artifact {rel!r} grew beyond max_file_mib cap ({max_bytes} bytes)")
            dst = dst_root / rel
            dst.parent.mkdir(parents=True, exist_ok=True)
            copied = 0
            with dst.open("wb") as out_stream:
                while True:
                    chunk = src_stream.read(1024 * 1024)
                    if not chunk:
                        break
                    copied += len(chunk)
                    if max_bytes > 0 and copied > max_bytes:
                        raise ValueError(f"Artifact {rel!r} exceeded max_file_mib cap during staging")
                    out_stream.write(chunk)
            with suppress(OSError):
                os.chmod(dst, stat.S_IMODE(info.st_mode))
                os.utime(dst, ns=(info.st_atime_ns, info.st_mtime_ns))


def _is_owned_stage_dir(child: Path, *, prefix: str, marker_name: str, key: str) -> bool:
    if not child.name.startswith(prefix):
        return False
    try:
        st = child.lstat()
        if not stat.S_ISDIR(st.st_mode) or st.st_uid != os.geteuid():
            return False
        mp = child / marker_name
        mst = mp.lstat()
        if not stat.S_ISREG(mst.st_mode) or mst.st_uid != os.geteuid() or mst.st_mode & 0o022 or mst.st_nlink != 1:
            return False
        return read_json(mp) == {"schema_version": SCHEMA_VERSION, key: child.name}
    except (ValueError, OSError):
        return False


def _cleanup_stale_stages(stage_root: Path, *, prefix: str, marker_name: str, key: str, max_age_sec: float = 3600.0) -> None:
    if not stage_root.is_dir() or stage_root.is_symlink():
        return
    cutoff = time.time() - max_age_sec
    for child in list(stage_root.iterdir()):
        if not _is_owned_stage_dir(child, prefix=prefix, marker_name=marker_name, key=key):
            continue
        with suppress(OSError):
            if child.lstat().st_mtime < cutoff:
                shutil.rmtree(child)


def _is_owned_pull_stage(child: Path) -> bool:
    return _is_owned_stage_dir(child, prefix="stage-", marker_name=PULL_STAGE_MARKER, key="stage_id")


def _cleanup_stale_pull_stages(root: Path, max_age_sec: float = 3600.0) -> None:
    _cleanup_stale_stages(
        root / "pull-stages", prefix="stage-", marker_name=PULL_STAGE_MARKER, key="stage_id", max_age_sec=max_age_sec,
    )


def _cleanup_stale_transfer_stages(root: Path, max_age_sec: float = 3600.0) -> None:
    _cleanup_stale_stages(
        root / "transfer-stages", prefix="xfer-", marker_name=TRANSFER_STAGE_MARKER, key="transfer_id", max_age_sec=max_age_sec,
    )


def _create_pull_stage(
    root: Path,
    job: Path | None,
    wroot: Path,
    sroot: Path | None,
    job_files: list[str],
    ws_regular_files: list[str],
    shared_files: list[str],
    *,
    direct_shared_files: list[str] = (),
    artifact_max_bytes: int = 0,
    explicit_artifacts: bool = False,
) -> tuple[str, list[str]]:
    """Stage all validated regular files from pinned descriptors into a private 0700 stage dir."""
    stage_root = root / "pull-stages"
    private_directory(stage_root)
    _cleanup_stale_pull_stages(root)
    stage_dir = Path(tempfile.mkdtemp(prefix="stage-", dir=stage_root))
    staged_rels: list[str] = []
    try:
        os.chmod(stage_dir, 0o700)
        write_json(stage_dir / PULL_STAGE_MARKER, {"schema_version": SCHEMA_VERSION, "stage_id": stage_dir.name})
        if job_files:
            if job is None:
                raise ValueError("Missing job directory for staged job files")
            for rel in job_files:
                cap = artifact_max_bytes if (rel.startswith("artifacts/") and not explicit_artifacts) else 0
                _stage_pinned_regular_file(job, rel, stage_dir, max_bytes=cap)
                staged_rels.append(rel)
        ws_dst = stage_dir / "workspace"
        for rel in ws_regular_files:
            _stage_pinned_regular_file(wroot, rel, ws_dst)
            staged_rels.append(f"workspace/{rel}")
        if shared_files:
            if sroot is None:
                raise ValueError("Missing shared_dir for staged shared pull")
            for rel in shared_files:
                _stage_pinned_regular_file(sroot, rel, ws_dst)
                staged_rels.append(f"workspace/{rel}")
        if direct_shared_files:
            if sroot is None:
                raise ValueError("Missing shared_dir for staged shared pull")
            sh_dst = stage_dir / "shared"
            for rel in direct_shared_files:
                _stage_pinned_regular_file(sroot, rel, sh_dst)
                staged_rels.append(f"shared/{rel}")
    except BaseException:
        shutil.rmtree(stage_dir, ignore_errors=True)
        raise
    return stage_dir.name, staged_rels


def _remove_pull_stage(root: Path, stage_id: str) -> dict:
    if not isinstance(stage_id, str) or not re.fullmatch(r"stage-[A-Za-z0-9_.-]+", stage_id):
        raise ValueError(f"Invalid pull stage_id: {stage_id!r}")
    stage_root = root / "pull-stages"
    if not private_directory(stage_root, create=False):
        return {"cleaned": False}
    target = stage_root / stage_id
    if not _is_owned_pull_stage(target):
        return {"cleaned": False}
    shutil.rmtree(target)
    return {"cleaned": True}


def _inspect_probe_path(input_label: str, target: Path) -> dict:
    try:
        if not target.exists():
            kind = "broken_symlink" if target.is_symlink() else "missing"
            return {"input": input_label, "ok": False, "exists": False, "kind": kind, "reason": kind}
        if target.is_dir():
            try:
                non_empty = any(target.iterdir())
            except OSError:
                return {"input": input_label, "ok": False, "exists": True, "kind": "dir", "reason": "unreadable"}
            out: dict = {"input": input_label, "ok": non_empty, "exists": True, "kind": "dir", "non_empty": non_empty}
            if not non_empty:
                out["reason"] = "empty_dir"
            return out
        if target.is_file():
            readable = os.access(target, os.R_OK)
            out = {"input": input_label, "ok": readable, "exists": True, "kind": "file"}
            if not readable:
                out["reason"] = "unreadable"
            return out
        return {"input": input_label, "ok": False, "exists": True, "kind": "other", "reason": "not_file_or_dir"}
    except OSError:
        return {"input": input_label, "ok": False, "exists": False, "kind": "missing", "reason": "unreadable"}


def _probe_check_paths(
    root: Path,
    workdir: Path | None,
    shared_dir_raw: str,
    project_id: str,
    specs: list,
) -> tuple[list[dict], list[str]]:
    """Strictly read-only readiness probe for shared/workspace/env/literal data paths."""
    sroot: Path | None = None
    if project_id:
        raw_sd = shared_dir_raw or str(root / "projects" / identifier(project_id, "project_id") / "shared")
        sroot = validate_remote_shared_dir(root, Path(expand_remote_path(raw_sd, "shared_dir")), project_id)
    results: list[dict] = []
    missing: list[str] = []
    for item in specs:
        if isinstance(item, dict):
            label = str(item.get("input", ""))
            if not label:
                raise ValueError("Pre-resolved check_path dict requires 'input'")
            if item.get("error"):
                row = {"input": label, "ok": False, "exists": False, "kind": "missing", "reason": str(item["error"])}
            else:
                target = Path(expand_remote_path(item.get("resolved"), f"check_path({label})"))
                row = _inspect_probe_path(label, target)
            results.append(row)
            if not row["ok"]:
                missing.append(label)
            continue
        if not isinstance(item, str) or not item:
            raise ValueError(f"Invalid check_path entry: {item!r}")
        if item.startswith("shared:"):
            if sroot is None:
                row = {"input": item, "ok": False, "exists": False, "kind": "missing", "reason": "shared_dir_unavailable"}
            else:
                rel_raw = item[len("shared:"):]
                target = sroot if rel_raw in ("", ".") else (sroot / rel_path(rel_raw, "shared check_path"))
                try:
                    resolved = target.resolve(strict=False)
                    if not resolved.is_relative_to(sroot.resolve()):
                        row = {"input": item, "ok": False, "exists": False, "kind": "invalid", "reason": "escapes_shared_dir"}
                    else:
                        row = _inspect_probe_path(item, target)
                except OSError:
                    row = {"input": item, "ok": False, "exists": False, "kind": "missing", "reason": "unreadable"}
        elif item.startswith("workspace:"):
            if workdir is None:
                row = {"input": item, "ok": False, "exists": False, "kind": "missing", "reason": "workspace_unavailable"}
            else:
                rel_raw = item[len("workspace:"):]
                target = workdir if rel_raw in ("", ".") else (workdir / rel_path(rel_raw, "workspace check_path"))
                try:
                    resolved = target.resolve(strict=False)
                    allowed_root = resolved.is_relative_to(workdir.resolve()) or (
                        sroot is not None and resolved.is_relative_to(sroot.resolve())
                    )
                    if not allowed_root:
                        row = {"input": item, "ok": False, "exists": False, "kind": "invalid", "reason": "escapes_workspace"}
                    else:
                        row = _inspect_probe_path(item, target)
                except OSError:
                    row = {"input": item, "ok": False, "exists": False, "kind": "missing", "reason": "unreadable"}
        elif item.startswith("/") or item.startswith("~"):
            target = Path(expand_remote_path(item, "check_path"))
            row = _inspect_probe_path(item, target)
        else:
            raise ValueError(
                f"Invalid check_path {item!r}; use 'shared:<rel>', 'workspace:<rel>', 'env:<VAR>[/<rel>]', '/...', or '~/...'"
            )
        results.append(row)
        if not row["ok"]:
            missing.append(item)
    return results, missing


def _maybe_populate_worker_cache(root: Path, script_src: str) -> None:
    """Best-effort atomic population of <root>/cache/worker-<sha256[:16]>.py on initialized roots only."""
    if not isinstance(script_src, str) or not script_src:
        return
    with suppress(OSError, ValueError):
        if ensure_root_owned(root, dry_run=True) != "ready":
            return
        full_digest = sha256(script_src.encode("utf-8")).hexdigest()
        cache_dir = root / "cache"
        private_directory(cache_dir)
        target = cache_dir / f"worker-{full_digest[:16]}.py"
        need_write = True
        if target.exists() and not target.is_symlink() and target.is_file():
            try:
                info = target.lstat()
                if (
                    stat.S_ISREG(info.st_mode)
                    and info.st_uid == os.geteuid()
                    and not (info.st_mode & 0o022)
                    and info.st_nlink == 1
                    and sha256(target.read_bytes()).hexdigest() == full_digest
                ):
                    need_write = False
                    os.utime(target, None)
            except OSError:
                need_write = True
        if need_write:
            write_private_text(target, script_src)
        entries: list[tuple[float, Path]] = []
        for item in cache_dir.iterdir():
            if item.name.startswith("worker-") and item.name.endswith(".py") and not item.is_symlink() and item.is_file():
                with suppress(OSError):
                    entries.append((item.stat().st_mtime, item))
        entries.sort(key=lambda pair: pair[0], reverse=True)
        for _, old_path in entries[3:]:
            with suppress(OSError):
                old_path.unlink(missing_ok=True)


def control(payload: dict) -> dict | None:
    if payload.get("protocol_version") != PROTOCOL_VERSION:
        raise ValueError(f"Unsupported protocol version: {payload.get('protocol_version')!r}")
    host_cfg = payload["host"]
    action = payload["action"]
    ssh_base_env = dict(os.environ)
    ssh_base_path = ssh_base_env.get("PATH", "")
    trusted_path = build_trusted_host_path(ssh_base_path, list(host_cfg.get("path", [])))
    root = Path(expand_remote_path(host_cfg["root"], "root"))
    gpu_cfg = host_cfg.get("gpu") or {}
    locks_dir = (
        Path(expand_remote_path(gpu_cfg.get("locks_dir") or join_remote_path(host_cfg["root"], "locks"), "gpu.locks_dir"))
        if gpu_cfg else None
    )
    is_read_only_action = (
        action in ("probe_init", "doctor", "check_gpu_locks", "status", "list", "transfer_inspect", "transfer_stream")
        or (action == "session" and payload.get("subaction") == "list")
        or (action == "prune" and not bool(payload.get("apply", False)))
        or (action in ("prepare_workspace", "reconcile_synced", "push_prepare", "transfer_plan") and bool(payload.get("dry_run", False)))
    )

    def _maybe_cache() -> None:
        if payload.get("populate_worker_cache") and not is_read_only_action:
            _maybe_populate_worker_cache(root, payload.get("script", ""))

    if action == "workspace_lease":
        ensure_root_owned(root)
        _maybe_cache()
        lease_target = payload.get("lease_target", "workspace")
        if lease_target == "shared":
            wdir = validate_remote_shared_dir(
                root, Path(expand_remote_path(payload["workdir"], "shared_dir")), payload.get("project_id", ""),
            )
        elif lease_target == "workspace":
            wdir = Path(expand_remote_path(payload["workdir"], "workdir")).resolve()
            validate_remote_workdir(root, wdir)
        else:
            raise ValueError(f"Unsupported lease_target: {lease_target!r}")
        lock_dir = root / "workspace-locks"
        private_directory(lock_dir)
        with ExitStack() as held:
            for ancestor in (*reversed(wdir.parents), wdir):
                name = sha256(os.fsencode(ancestor)).hexdigest() + ".lock"
                lock = held.enter_context(open_lock(lock_dir / name))
                mode = fcntl.LOCK_EX if ancestor == wdir else fcntl.LOCK_SH
                while True:
                    try:
                        fcntl.flock(lock, mode | fcntl.LOCK_NB)
                        break
                    except BlockingIOError:
                        if select.select([sys.stdin.buffer], [], [], 0.1)[0]:
                            return None
            print(reply_line({"locked": True}), flush=True)
            sys.stdin.buffer.read(1)
        return None

    if action == "probe_init":
        validate_remote_root(root)
        tools = {t: shutil.which(t, path=trusted_path) for t in ("bash", "tmux", "rsync")}
        missing_tools = [t for t, found in tools.items() if not found]
        sys_info = probe_host_system(root, trusted_path)
        gpu_path = trusted_path
        if sys_info.get("wsl_nvidia_smi_hint"):
            gpu_path = f"{sys_info['wsl_nvidia_smi_hint']}:{trusted_path}" if trusted_path else sys_info["wsl_nvidia_smi_hint"]
        gpus = []
        if shutil.which("nvidia-smi", path=gpu_path):
            with suppress(RuntimeError, ValueError, OSError):
                gpus = query_nvidia_gpus(gpu_path, include_metrics=True)
        return {
            "status": "ok",
            "tools": tools,
            "missing_tools": missing_tools,
            "gpus": gpus,
            "resolved_root": str(root),
            "root_state": sys_info["root_state"],
            "root_error": sys_info["root_error"],
            "python_version": sys.version.split()[0],
            "system": {
                "hostname": sys_info["hostname"],
                "user": sys_info["user"],
                "os": sys_info["os"],
                "arch": sys_info["arch"],
                "is_wsl2": sys_info["is_wsl2"],
                "cpu_count": sys_info["cpu_count"],
                "ram_gib": sys_info["ram_gib"],
                "home_dir": sys_info["home_dir"],
            },
            "filesystems": sys_info["filesystems"],
            "wsl_nvidia_smi_hint": sys_info["wsl_nvidia_smi_hint"],
        }

    if action == "doctor":
        # Strictly read-only, zero arbitrary code execution, zero filesystem mutations.
        tools = {t: shutil.which(t, path=trusted_path) for t in ("bash", "tmux", "rsync")}
        missing_tools = [t for t, found in tools.items() if not found]
        root_state = ensure_root_owned(root, dry_run=True)
        workdir_raw = payload.get("workdir")
        workdir = Path(expand_remote_path(workdir_raw, "workdir")) if workdir_raw else None
        if locks_dir is not None:
            validate_locks_dir(root, locks_dir, workdir)

        workspace_state = "none"
        if workdir is not None:
            validate_remote_workdir(root, workdir)
            check_directory_chain(workdir, "Remote workdir", trusted=False)
            marker = workdir / WORKSPACE_MARKER
            if marker.exists() or marker.is_symlink():
                _read_workspace_marker(workdir)
                workspace_state = "ready"
            elif workdir.exists():
                if not workdir.is_dir():
                    raise ValueError(f"Remote workdir exists and is not a directory: {workdir}")
                workspace_state = "unmanaged_nonempty" if any(workdir.iterdir()) else "pending"
            else:
                workspace_state = "pending"

        effective_path, path_report = resolve_path_layers(
            payload.get("path_layers", []), ssh_base_path, workdir=workdir, strict=False,
        )
        bad_paths = [p for p in path_report if p["source"] != "ssh_base" and p["status"] in ("missing", "unusable")]
        visible_path_layers = [
            p for p in path_report
            if p["source"] != "ssh_base" or p["status"] in ("missing", "unusable")
        ]

        cmd_cwd = None
        if workdir is not None:
            rel_sub = payload.get("rel_subdir", "")
            cand = (workdir / rel_sub) if rel_sub else workdir
            cmd_cwd = cand if cand.is_dir() else workdir
            # If an opt-in session is specified on doctor, match worker's saved session cwd!
            sess_name = payload.get("session", "")
            if sess_name:
                s_key = session_key_for(str(workdir), identifier(sess_name, "session"))
                sess_cwd, _, _ = load_session(root, s_key, str(cmd_cwd))
                cmd_cwd = Path(sess_cwd)
        cmd_results = [
            probe_executable(spec, effective_path, cwd=cmd_cwd)
            for spec in payload.get("check_cmds", [])
        ]
        failed_cmds = [r["input"] for r in cmd_results if not r["ok"]]

        live_scan = _scan_live_runs(root, locks_dir, trusted_path=trusted_path)

        gpu_report = None
        gpu_error = None
        if gpu_cfg:
            configured = validate_gpu_indices(gpu_cfg.get("devices", []), "host.gpu.devices")
            try:
                observed = query_nvidia_gpus(trusted_path, include_metrics=True)
                by_lock = live_scan["by_lock"]
                starting_by_lock = live_scan["starting_by_lock"]
                active_gpu_runs = live_scan["active_gpu_runs"]
                for g in observed:
                    lk = f"gpu-{re.sub(r'[^A-Za-z0-9_.-]+', '_', g['uuid'])}"
                    g["locked_by_runs"] = by_lock.get(lk, [])
                    starting = starting_by_lock.get(lk, [])
                    if starting:
                        g["starting_runs"] = starting
                    flock_held = _probe_gpu_lock_held(locks_dir, lk)
                    if flock_held and not g["locked_by_runs"] and not starting:
                        g["locked_externally"] = True
                    g["lock_free"] = (not g["locked_by_runs"] and not starting and not flock_held)
                by_idx = {g["index"]: g for g in observed}
                missing_idx = [i for i in configured if i not in by_idx]
                configured_obs = [by_idx[i] for i in configured if i in by_idx]
                idle_obs = [g for g in configured_obs if g.get("lock_free")]
                max_idle_vram = max(
                    (
                        (g["memory_free_mib"] if g.get("memory_free_mib") is not None else g.get("memory_mib"))
                        for g in idle_obs
                        if (g.get("memory_free_mib") is not None or g.get("memory_mib") is not None)
                    ),
                    default=None,
                )
                gpu_report = {
                    "configured_devices": configured,
                    "observed": observed,
                    "missing_devices": missing_idx,
                    "locks_dir": str(locks_dir),
                    "active_gpu_runs": active_gpu_runs,
                    "idle_gpu_count": len(idle_obs),
                    "gpu_idle": len(idle_obs) > 0,
                    "max_idle_gpu_vram_mib": max_idle_vram,
                }
                if missing_idx:
                    gpu_error = f"Configured GPU index(es) not found: {missing_idx}"
            except (ValueError, RuntimeError, OSError) as exc:
                gpu_error = str(exc)

        raw_check_paths = list(payload.get("check_paths") or ())
        path_checks: list[dict] = []
        missing_paths: list[str] = []
        if raw_check_paths:
            path_checks, missing_paths = _probe_check_paths(
                root,
                workdir,
                payload.get("shared_dir", ""),
                payload.get("project_id", ""),
                raw_check_paths,
            )

        ok = (
            not missing_tools
            and not bad_paths
            and not failed_cmds
            and not missing_paths
            and not gpu_error
            and workspace_state != "unmanaged_nonempty"
        )
        result = {
            "status": "ready" if ok else "checks_failed",
            "host": host_cfg["name"],
            "root": str(root),
            "root_state": root_state,
            "workspace": str(workdir) if workdir else "",
            "workspace_state": workspace_state,
            "tools": tools,
            "missing_tools": missing_tools,
            "rsync": remote_rsync_info(trusted_path),
            "effective_path": effective_path,
            "path_layers": visible_path_layers,
            "commands": cmd_results,
            "failed_commands": failed_cmds,
            "resources": probe_live_resources(root, active_runs=live_scan["active_runs"]),
            "active_run_details": live_scan["active_run_details"],
            "gpu": gpu_report,
        }
        if raw_check_paths:
            result["path_checks"] = path_checks
            result["missing_paths"] = missing_paths
        if live_scan["active_runs_truncated"]:
            result["active_runs_truncated"] = True
        if gpu_error:
            result["gpu_error"] = gpu_error
        if not ok:
            result["_exec_failed"] = True
        return result

    if action == "check_gpu_locks":
        ensure_root_owned(root, dry_run=True)
        run_id = payload.get("run_id", "")
        if run_id:
            rid = identifier(run_id, "run_id")
            if (root / "runs" / rid).exists():
                return {"busy": False, "run_exists": True}
        workdir_raw = payload.get("workdir", "")
        if payload.get("check_active_workdir") and workdir_raw:
            wdir_exp = expand_remote_path(workdir_raw, "workdir")
            validate_remote_workdir(root, Path(wdir_exp))
            active_wd = [r for r in active_runs_for_workdir(root, wdir_exp, trusted_path) if r != run_id]
            if active_wd:
                return {
                    "busy": True,
                    "reason": "workspace_active",
                    "active_workdir_runs": active_wd,
                }
        req_gpus = validate_gpu_indices(payload.get("gpus") or [], "gpus")
        if req_gpus:
            if not gpu_cfg:
                raise ValueError("Host does not declare [gpu].devices; cannot allocate GPUs")
            if locks_dir is not None:
                validate_locks_dir(root, locks_dir, Path(expand_remote_path(workdir_raw, "workdir")) if workdir_raw else None)
            configured = validate_gpu_indices(gpu_cfg.get("devices", []), "host.gpu.devices")
            indices, uuids, _ = resolve_gpu_allocation(req_gpus, configured, trusted_path)
            live_scan = _scan_live_runs(root, locks_dir, trusted_path=trusted_path)
            by_lock = live_scan["by_lock"]
            starting_by_lock = live_scan["starting_by_lock"]
            busy_gpus: list[int] = []
            holder_ids: list[str] = []
            locked_ext = False
            for idx, uuid_str in zip(indices, uuids):
                lk = f"gpu-{re.sub(r'[^A-Za-z0-9_.-]+', '_', uuid_str)}"
                holders = list(by_lock.get(lk, []))
                for sr in starting_by_lock.get(lk, []):
                    if sr not in holders:
                        holders.append(sr)
                ext = _probe_gpu_lock_held(locks_dir, lk)
                if holders or ext:
                    busy_gpus.append(idx)
                    for rid in holders:
                        if rid not in holder_ids:
                            holder_ids.append(rid)
                    if ext and not holders:
                        locked_ext = True
            if busy_gpus:
                now_dt = datetime.now(timezone.utc)
                details = [d for rid in holder_ids if (d := _blocker_summary_row(root, rid, now_dt)) is not None]
                out_busy: dict = {
                    "busy": True,
                    "reason": "gpu_busy",
                    "busy_gpus": busy_gpus,
                }
                if holder_ids:
                    out_busy["blocked_by_runs"] = holder_ids
                if details:
                    out_busy["blocked_by_details"] = details
                if locked_ext:
                    out_busy["locked_externally"] = True
                return out_busy
        return {"busy": False}

    if action == "prepare_workspace" and payload.get("dry_run"):
        info = prepare_remote_workspace(
            root, payload["workspace"], payload.get("shared_dirs", []),
            trusted_path=trusted_path, check_run_id=payload.get("run_id", ""),
            dry_run=True, for_sync=bool(payload.get("for_sync", True)),
            create_if_missing=bool(payload.get("create_if_missing", True)),
            manifest_parents=list(payload.get("manifest_parents") or ()),
            locks_dir=locks_dir,
        )
        info["rsync"] = remote_rsync_info(trusted_path)
        return info

    if action == "reconcile_synced" and payload.get("dry_run"):
        ensure_root_owned(root, dry_run=True)
        return reconcile_synced_manifest(
            root, payload["workdir"], {}, payload["prune_candidates"],
            payload["protected_prefixes"], dry_run=True,
        )

    if action == "prune" and not payload.get("apply", False):
        ensure_root_owned(root, dry_run=True)
        return prune_runs(
            root, host_cfg["name"], float(payload.get("days", 14.0)), False,
            trusted_path, verbose=bool(payload.get("verbose", False)),
        )

    if action == "pull_shared":
        ensure_root_owned(root, dry_run=True)
        ws_info = payload["workspace"]
        raw_shared_paths = list(payload.get("shared_paths") or ())
        if not raw_shared_paths:
            raise ValueError("pull_shared requires at least one shared path")
        sroot, direct_shared_files = eligible_shared_pull_files(
            root, ws_info.get("shared_dir", ""), ws_info.get("project_id", ""), raw_shared_paths, locks_dir=locks_dir,
        )
        ensure_root_owned(root, dry_run=False)
        _maybe_cache()
        private_directory(root / "pull-stages", create=False)
        rsync_info = remote_rsync_info(trusted_path)
        wroot_val = Path(ws_info["workdir"]) if ws_info.get("workdir") else sroot
        stage_id, staged_files = _create_pull_stage(
            root, None, wroot_val, sroot, [], [], [], direct_shared_files=direct_shared_files,
        )
        active_warning = active_runs_for_project(root, ws_info["project_id"], trusted_path)
        out = {
            "status": "completed",
            "root": str(root),
            "stage_id": stage_id,
            "stage_dir": str(root / "pull-stages" / stage_id),
            "staged_files": staged_files,
            "job_files": [],
            "workdir_files": [],
            "shared_files": direct_shared_files,
            "shared_dir": str(sroot),
            "skipped_artifacts": [],
            "rsync": rsync_info,
        }
        if active_warning:
            out["active_runs_warning"] = active_warning
        return out

    read_only = is_read_only_action
    ensure_root_owned(root, dry_run=read_only)
    if not read_only:
        _maybe_cache()
    for control_dir in ("runs", "locks", "sessions", "cache", "workspace-locks", "pull-stages", "transfer-stages"):
        private_directory(root / control_dir, create=False)

    if action == "push_prepare":
        return push_prepare(root, payload, trusted_path=trusted_path)
    if action == "transfer_inspect":
        return transfer_inspect(root, payload, trusted_path=trusted_path)
    if action == "transfer_plan":
        return transfer_plan(root, payload, trusted_path=trusted_path)
    if action == "transfer_stream":
        transfer_stream(root, payload)
        return None
    if action == "transfer_receive":
        return transfer_receive(root, payload, trusted_path=trusted_path)

    if action == "pull_cleanup":
        return _remove_pull_stage(root, payload["stage_id"])

    if action == "prune":
        return prune_runs(
            root, host_cfg["name"], float(payload.get("days", 14.0)), True,
            trusted_path, verbose=bool(payload.get("verbose", False)),
        )

    if action == "session":
        sdir = root / "sessions"
        sub = payload["subaction"]
        wdir_filter = expand_remote_path(payload["workdir"], "workdir") if payload.get("workdir") else ""
        if sub == "list":
            items = []
            if sdir.is_dir():
                for p in sorted(sdir.glob("*.json")):
                    try:
                        if p.is_symlink():
                            raise ValueError("Symlink session metadata")
                        data = read_json(p)
                        if not isinstance(data, dict):
                            raise ValueError("Corrupt session metadata")
                    except (ValueError, KeyError, OSError) as exc:
                        items.append({"session_key": p.stem, "status": "corrupt", "error": str(exc)})
                        continue
                    if wdir_filter and data.get("workdir") != wdir_filter:
                        continue
                    items.append({"session_key": p.stem, **data, "env": {key: "<redacted>" for key in data.get("env", {})}})
            return {"sessions": items}
        if sub == "reset":
            key = session_key_for(wdir_filter, payload["name"])
            private_directory(sdir)
            with open_lock(sdir / f"{key}.lock") as slock:
                try:
                    fcntl.flock(slock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError as exc:
                    raise ValueError(f"Session {payload['name']!r} is active. Retry after it finishes.") from exc
                target = sdir / f"{key}.json"
                existed = target.is_file()
                target.unlink(missing_ok=True)
            return {"reset": True, "name": payload["name"], "existed": existed, "workdir": wdir_filter}
        raise ValueError(f"Unknown session subaction: {sub}")

    if action == "status":
        wait_sec = float(payload.get("wait_sec", 0.0))
        if not math.isfinite(wait_sec) or wait_sec < 0:
            raise ValueError("wait_sec must be a finite non-negative number")
        raw_lwc = payload.get("return_on_lock_wait_sec")
        lock_wait_cap = None
        if raw_lwc is not None:
            if isinstance(raw_lwc, bool) or not isinstance(raw_lwc, (int, float)) or not math.isfinite(raw_lwc) or raw_lwc < 0:
                raise ValueError("return_on_lock_wait_sec must be a finite non-negative number")
            lock_wait_cap = float(raw_lwc)
        job = root / "runs" / identifier(payload["run_id"], "run_id")
        return wait_job_terminal(
            job, root, wait_sec, trusted_path,
            include_log=payload.get("include_log", True),
            offset=payload.get("offset"),
            tail_bytes=payload.get("tail_bytes", 8192),
            raw_log=payload.get("raw_log", False),
            wake_on_output=bool(payload.get("wake_on_output", False)),
            binary_log=bool(payload.get("binary_log", False)),
            return_on_lock_wait_sec=lock_wait_cap,
            log_grep=str(payload.get("log_grep") or ""),
            log_exclude=str(payload.get("log_exclude") or ""),
        )

    if action == "submit":
        wait_sec = float(payload.get("wait_sec", 0.0))
        if not math.isfinite(wait_sec) or wait_sec < 0:
            raise ValueError("wait_sec must be a finite non-negative number")
        job = root / "runs" / identifier(payload["run_id"], "run_id")
        with open_lock(root / "submit.lock") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            receipt = remote_submit(
                root, job, host_cfg, payload["request"], payload["script"], trusted_path, ssh_base_env,
                shared_dirs=list(payload.get("shared_dirs") or ()),
            )
        if wait_sec > 0:
            st = wait_job_terminal(
                job, root, wait_sec, trusted_path,
                include_log=True,
                tail_bytes=payload.get("tail_bytes", 8192),
                raw_log=payload.get("raw_log", False),
            )
            st["reused"] = receipt.get("reused", False)
            if receipt.get("active_runs_warning"):
                st["active_runs_warning"] = receipt["active_runs_warning"]
            return st
        return receipt

    if action == "cancel":
        raw_grace = payload.get("grace_sec", 1.5)
        if isinstance(raw_grace, bool) or not isinstance(raw_grace, (int, float)):
            raise ValueError("grace_sec must be a finite number between 0 and 60")
        job = root / "runs" / identifier(payload["run_id"], "run_id")
        return remote_cancel(root, job, trusted_path, grace_sec=float(raw_grace))

    if action == "pull":
        job = root / "runs" / identifier(payload["run_id"], "run_id")
        pre_state = state_of(job, root, trusted_path, include_blockers=False)
        if pre_state["status"] not in TERMINAL:
            raise ValueError(f"Run {job.name} is still {pre_state['status']}; wait or cancel before pulling")
        with open_lock(job / "launch.lock") as jlock:
            fcntl.flock(jlock, fcntl.LOCK_SH)
            state = state_of(job, root, trusted_path, include_blockers=False)
            if state["status"] not in TERMINAL:
                raise ValueError(f"Run {job.name} is still {state['status']}; wait or cancel before pulling")
            req = read_json(job / "request.json")
            pull_policy = req.get("pull_policy") or {}
            eff_max_mib = payload["max_file_mib"] if payload.get("max_file_mib") is not None else pull_policy.get("max_file_mib", 10)
            eff_excludes = list(pull_policy.get("exclude", []))
            raw_shared_paths = list(payload.get("shared_paths") or ())
            job_files, workdir_files, skipped = eligible_pull_files(
                job, state["workdir"],
                shared_dir=state.get("shared_dir", ""),
                max_file_mib=eff_max_mib,
                exclude_patterns=eff_excludes,
                explicit_artifacts=list(payload.get("artifacts") or ()),
                extra_paths=list(payload.get("paths") or ()),
                has_shared_paths=bool(raw_shared_paths),
                paths_only=bool(payload.get("paths_only", False)),
                remote_root=root,
                locks_dir=locks_dir,
            )
            direct_shared_files = (
                eligible_shared_pull_files(
                    root, state.get("shared_dir", ""), req.get("project_id", ""), raw_shared_paths, locks_dir=locks_dir,
                )[1]
                if raw_shared_paths else []
            )
            # Split workdir_files into pinned regular workspace files vs registered shared-dir files
            # so rsync NEVER needs -k (--copy-dirlinks) and cannot follow replacement symlinks!
            ws_regular_files: list[str] = []
            shared_files: list[str] = []
            wroot = Path(state["workdir"])
            sroot_str = state.get("shared_dir", "")
            marker_data = _read_workspace_marker(wroot) if wroot.is_dir() else None
            reg_shares = _validated_registered_shares(marker_data.get("shared_links", {}), sroot_str) if marker_data else {}
            for wf in workdir_files:
                if any(wf == s or wf.startswith(s + "/") for s in reg_shares):
                    shared_files.append(wf)
                else:
                    ws_regular_files.append(wf)
            # Probe remote rsync BEFORE creating pull stage so a failing probe never orphans a stage.
            rsync_info = remote_rsync_info(trusted_path)
            explicit_arts = list(payload.get("artifacts") or ())
            stage_id, staged_files = _create_pull_stage(
                root, job, wroot, Path(sroot_str) if sroot_str else None,
                job_files, ws_regular_files, shared_files,
                direct_shared_files=direct_shared_files,
                artifact_max_bytes=eff_max_mib * 1024 * 1024 if eff_max_mib > 0 else 0,
                explicit_artifacts=bool(explicit_arts),
            )
            out = {
                "status": state["status"],
                "root": str(root),
                "stage_id": stage_id,
                "stage_dir": str(root / "pull-stages" / stage_id),
                "staged_files": staged_files,
                "job_files": job_files,
                "workdir_files": workdir_files,
                "workdir": state["workdir"],
                "skipped_artifacts": skipped,
                "rsync": rsync_info,
            }
            if direct_shared_files:
                out["shared_files"] = direct_shared_files
            return out

    with ExitStack() as stack:
        if not read_only:
            lock = stack.enter_context(open_lock(root / "submit.lock"))
            fcntl.flock(lock, fcntl.LOCK_EX)
        if action == "prepare_workspace":
            info = prepare_remote_workspace(
                root, payload["workspace"], payload.get("shared_dirs", []),
                trusted_path=trusted_path, check_run_id=payload.get("run_id", ""),
                for_sync=bool(payload.get("for_sync", True)),
                create_if_missing=bool(payload.get("create_if_missing", True)),
                manifest_parents=list(payload.get("manifest_parents") or ()),
                locks_dir=locks_dir,
            )
            if payload.get("for_sync", True):
                info["rsync"] = remote_rsync_info(trusted_path)
            return info
        if action == "reconcile_synced":
            return reconcile_synced_manifest(
                root,
                payload["workdir"],
                payload.get("uploaded_files", {}),
                payload.get("prune_candidates", []),
                payload.get("protected_prefixes", []),
                uploaded_symlinks=payload.get("uploaded_symlinks"),
                sync_manifest_sha256=str(payload.get("sync_manifest_sha256") or ""),
            )
        if action == "list":
            runs_dir = root / "runs"
            items = []
            proj_filter = payload.get("project_id") or ""
            limit = int(payload.get("limit", 20))
            if runs_dir.is_dir():
                candidates = [c for c in runs_dir.iterdir() if c.is_dir()]
                candidates.sort(key=lambda c: c.stat().st_mtime, reverse=True)
                for child in candidates:
                    if not (child / "state.json").is_file() or not (child / "request.json").is_file():
                        continue
                    try:
                        st = state_of(child, root, trusted_path)
                    except (ValueError, KeyError, OSError) as exc:
                        if not proj_filter:
                            items.append({"run_id": child.name, "status": "corrupt", "error": str(exc)})
                        continue
                    if proj_filter and st.get("project_id") != proj_filter:
                        continue
                    items.append(st)
                    if len(items) >= limit:
                        break
            items.sort(key=lambda r: r.get("submitted_at", ""), reverse=True)
            shown = items[:limit]
            list_pgids = {pg for r in shown if (pg := _verified_running_pgid(r)) is not None}
            if list_pgids:
                pgid_counts = _count_pgid_procs(list_pgids)
                for r in shown:
                    pg = _verified_running_pgid(r)
                    if pg is not None:
                        cnt = pgid_counts.get(pg, 0)
                        if cnt > 0:
                            r["child_procs"] = cnt
            compact_rows: list[dict] = []
            for r in shown:
                if r.get("status") == "corrupt":
                    compact_rows.append(r)
                    continue
                row: dict = {
                    "run_id": r["run_id"],
                    "status": r["status"],
                    "host": r.get("host", ""),
                    "project_id": r.get("project_id", ""),
                    "workspace_id": r.get("workspace_id", ""),
                    "gpus": r.get("gpus", []),
                    "submitted_at": r.get("submitted_at", ""),
                }
                for key in (
                    "project_label", "git_branch", "git_commit", "sync_manifest_sha256",
                    "started_at", "finished_at", "error", "timeout_sec", "blocked_by_runs",
                    "child_procs", "session",
                ):
                    val = r.get(key)
                    if val:
                        row[key] = val
                for key in ("elapsed_sec", "queued_sec", "exit_code"):
                    if r.get(key) is not None:
                        row[key] = r[key]
                if r.get("git_dirty"):
                    row["git_dirty"] = True
                if r.get("waiting_for_lock"):
                    row["waiting_for_lock"] = True
                compact_rows.append(row)
            return {"runs": compact_rows}

        raise ValueError(f"Unknown action: {action}")


if "PAYLOAD" in globals():
    try:
        response = control(PAYLOAD)
        if PAYLOAD.get("action") not in ("workspace_lease", "transfer_stream"):
            print(reply_line(response), flush=True)
    except (ValueError, KeyError, OSError, RuntimeError, OverflowError, subprocess.TimeoutExpired) as error:
        print(f"remote-run: {error}", file=sys.stderr)
        raise SystemExit(1)
elif __name__ == "__main__":
    try:
        if sys.argv[1:2] == ["_worker"] and len(sys.argv) == 4:
            worker(Path(sys.argv[2]), Path(sys.argv[3]))
        else:
            raise ValueError("remote_worker.py is an internal remote runtime entrypoint")
    except (ValueError, KeyError, OSError, RuntimeError, OverflowError, subprocess.TimeoutExpired) as error:
        print(f"remote-run: {error}", file=sys.stderr)
        raise SystemExit(1)
