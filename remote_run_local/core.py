"""Shared zero-dependency primitives, validators, and protocol constants for remote-run v2."""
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
import os
from pathlib import Path, PurePosixPath
import pwd
import re
import signal
import shutil
import stat
import subprocess
import tempfile
import time

PROTOCOL_VERSION = 2
SCHEMA_VERSION = 2
CONTROL_REPLY = "__REMOTE_RUN_REPLY__:"
STREAM_EVENT_PREFIX = "__REMOTE_RUN_STREAM__:"
DEFAULT_REMOTE_ROOT = "~/.local/share/remote-run-v2"

ROOT_MARKER = ".remote-run-root.json"
WORKSPACE_MARKER = ".remote-run-workspace.json"
SYNCED_MANIFEST = ".remote-run-synced.json"
RUN_MARKER = ".remote-run-job.json"
PULL_STAGE_MARKER = ".remote-run-pull-stage.json"
CONTROL_ROOT_FILES = {ROOT_MARKER, WORKSPACE_MARKER, SYNCED_MANIFEST, RUN_MARKER}

HARD_EXCLUDED_COMPONENTS = {".git", ".ssh", ".aws", ".env", ".env.local"}
ENV_LOCAL_RE = re.compile(r"^\.env\.[^/]+\.local$")
_PRIVATE_BINDING_FILE_RE = re.compile(r"^(?:repo|checkout)-[0-9a-f]{64}\.toml(?:\.lock)?$")
_SHA256_HEX_RE = re.compile(r"^[0-9a-f]{64}$")

TERMINAL = {"completed", "failed", "interrupted", "cancelled", "timed_out", "busy"}
POSIX_ENV_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
IDENT_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$")
RESERVED_ENV_KEYS = {"PATH", "BASH_ENV"}
SKIP_SSH_BASELINE_ENV = {
    "_", "PWD", "OLDPWD", "SHLVL", "BASH_EXECUTION_STRING", "PPID",
    "PATH", "BASH_ENV",
}
SKIP_SESSION_PREFIXES = ("TMUX", "REMOTE_RUN_", "__RR_", "__rr_")

ENV_IGNORED_EXACT = {"PWD", "OLDPWD", "SHLVL", "_", "IFS", "ENV", "BASH_ENV"}
ENV_IGNORED_PREFIXES = ("TMUX", "SSH_", "REMOTE_RUN_", "__RR_", "__rr_")

MAX_LOG_TAIL_BYTES = 4 * 1024 * 1024
MAX_LOG_SCAN_BYTES = 16 * 1024 * 1024
MAX_LOG_FILTER_LINE_CHARS = 16384

HOST_SSH_MUX_VALUES = ("managed", "config", "off")
HOST_SHELL_VALUES = ("auto", "bash", "sh")
DEFAULT_SSH_MUX = "managed"
DEFAULT_SHELL = "auto"
MAX_SHELL_COMMAND_BYTES = 64 * 1024
DEFAULT_SHELL_TIMEOUT_SEC = 60.0
DEFAULT_MAX_OUTPUT_BYTES = 32768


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
    """Compact single-line sanitized preview of a run's command for ps/logs display."""
    raw = ""
    if argv:
        parts = []
        for a in argv:
            if isinstance(a, str) and a:
                parts.append(a)
        raw = " ".join(parts)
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
            if name in RESERVED_ENV_KEYS or name.startswith(("REMOTE_RUN_", "__RR_", "__rr_")):
                raise ValueError(
                    f"{label} cannot set reserved variable {name!r} "
                    f"(use 'path' for PATH; REMOTE_RUN_*, __RR_*, __rr_*, and BASH_ENV are reserved)"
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


def validate_host_ssh_mux(value: object, label: str = "ssh_mux") -> str:
    if not isinstance(value, str) or value not in HOST_SSH_MUX_VALUES:
        raise ValueError(f"{label} must be one of {', '.join(HOST_SSH_MUX_VALUES)} (got {value!r})")
    return value


def validate_host_shell(value: object, label: str = "shell") -> str:
    if not isinstance(value, str) or value not in HOST_SHELL_VALUES:
        raise ValueError(f"{label} must be one of {', '.join(HOST_SHELL_VALUES)} (got {value!r})")
    return value


def valid_env_key(key: str) -> bool:
    return isinstance(key, str) and bool(POSIX_ENV_RE.fullmatch(key))


def ignored_env_key(
    key: str,
    *,
    ignored_exact: set[str] | frozenset[str] = ENV_IGNORED_EXACT,
    ignored_prefixes: tuple[str, ...] = ENV_IGNORED_PREFIXES,
) -> bool:
    return key in ignored_exact or any(key.startswith(prefix) for prefix in ignored_prefixes)


def parse_env0(data: bytes) -> dict[str, str]:
    out: dict[str, str] = {}
    for item in data.split(b"\0"):
        if not item or b"=" not in item:
            continue
        raw_key, raw_val = item.split(b"=", 1)
        if not raw_key:
            continue
        out[os.fsdecode(raw_key)] = os.fsdecode(raw_val)
    return out


def merge_env_delta(
    prev_env: dict[str, str],
    prev_unset: list[str],
    baseline: dict[str, str],
    after: dict[str, str],
    *,
    ignored_exact: set[str] | frozenset[str] = ENV_IGNORED_EXACT,
    ignored_prefixes: tuple[str, ...] = ENV_IGNORED_PREFIXES,
) -> tuple[dict[str, str], list[str]]:
    new_env = dict(prev_env)
    new_unset = set(prev_unset)
    changed = [
        k for k, v in after.items()
        if baseline.get(k) != v and valid_env_key(k)
        and not ignored_env_key(k, ignored_exact=ignored_exact, ignored_prefixes=ignored_prefixes)
    ]
    removed = [
        k for k in baseline
        if k not in after and valid_env_key(k)
        and not ignored_env_key(k, ignored_exact=ignored_exact, ignored_prefixes=ignored_prefixes)
    ]
    for k in changed:
        new_env[k] = after[k]
        new_unset.discard(k)
    for k in removed:
        new_env.pop(k, None)
        new_unset.add(k)
    return new_env, sorted(new_unset)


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
    if isinstance(tail_bytes, bool) or not isinstance(tail_bytes, int) or tail_bytes <= 0 or tail_bytes > MAX_LOG_TAIL_BYTES:
        raise ValueError(f"--tail-bytes must be between 1 and {MAX_LOG_TAIL_BYTES}")
    if offset is not None and (isinstance(offset, bool) or not isinstance(offset, int) or offset < 0):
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
            max_scan = min(max(tail_bytes * 64, 4 * 1024 * 1024), MAX_LOG_SCAN_BYTES)
            scan_start = max(0, size - max_scan) if size > max_scan else 0
            f.seek(scan_start)
            raw_chunk = f.read(max_scan)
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
            filter_line_truncated = False
            for line in decoded.splitlines(keepends=True):
                raw_line = line.rstrip("\r\n")
                if len(raw_line) > MAX_LOG_FILTER_LINE_CHARS:
                    filter_line_truncated = True
                    probe = raw_line[:MAX_LOG_FILTER_LINE_CHARS]
                else:
                    probe = raw_line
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
            res_f = {
                "total_bytes": size,
                "offset": scan_start,
                "next_offset": size,
                "truncated": scan_start > 0 or dropped,
                "text": filtered_text,
                "filtered": True,
                "matched_lines": total_matched,
                "scanned_bytes": scanned_bytes,
            }
            if filter_line_truncated:
                res_f["filter_line_truncated"] = True
            return res_f
        if offset is not None:
            start = max(0, min(offset, size))
            f.seek(start)
            chunk = f.read(tail_bytes)
        elif size > tail_bytes:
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
            chunk = f.read(tail_bytes)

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
    """Parse fields after '(comm) ' from Linux /proc/*/stat using raw bytes (comm may be truncated mid-UTF-8)."""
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
        if boot_id():
            return False
        if type(pid) is not int or pid < 1:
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


def _has_other_pgid_members(pgid: int, exclude_pid: int) -> bool:
    """Return True if any live (non-zombie) process OR thread other than exclude_pid belongs to process group pgid."""
    if not os.path.isdir("/proc"):
        return False
    target = str(pgid)
    try:
        with os.scandir("/proc") as entries:
            for entry in entries:
                name = entry.name
                if not name.isdigit():
                    continue
                pid = int(name)
                if pid == exclude_pid:
                    continue
                try:
                    fields = _read_proc_stat_fields(Path(entry.path) / "stat")
                    # fields[0] is state ('Z' = zombie, 'X'/'x' = dead), fields[2] is pgrp
                    if len(fields) < 3 or fields[2] != target:
                        continue
                    if _is_proc_entry_live(Path(entry.path), fields):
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
    envelope = json.loads(line[len(STREAM_EVENT_PREFIX):])
    if not isinstance(envelope, dict) or envelope.get("protocol_version") != PROTOCOL_VERSION or "event" not in envelope:
        raise ValueError("Incompatible remote worker stream event")
    ev = envelope["event"]
    if not isinstance(ev, dict):
        raise ValueError("Malformed remote worker stream event")
    return ev


def parse_reply(output: str) -> dict:
    replies = [line[len(CONTROL_REPLY):] for line in output.splitlines() if line.startswith(CONTROL_REPLY)]
    if len(replies) != 1:
        raise ValueError(
            "Could not read the remote worker reply. Check SSH shell startup output and remote Python 3.8+."
        )
    envelope = json.loads(replies[0])
    if not isinstance(envelope, dict) or envelope.get("protocol_version") != PROTOCOL_VERSION or "data" not in envelope:
        raise ValueError("Incompatible remote worker protocol reply")
    return envelope["data"]
