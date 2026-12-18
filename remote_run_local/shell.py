"""Direct Shell Plane: zero-footprint POSIX shell channel, persistent local sessions, and host capability probing."""
from __future__ import annotations

import base64
from datetime import datetime, timezone
import fcntl
import json
import math
import os
from pathlib import Path
import re
import secrets
import stat
import time

from remote_worker import (
    check_directory_chain,
    check_env_map,
    identifier,
    join_remote_path,
    open_lock,
    remote_path,
    validate_check_path_spec,
    validate_path_entry,
    write_private_text,
)
from remote_run_local import transport
from remote_run_local.config import (
    HOST_SHELL_VALUES,
    HOST_SSH_MUX_VALUES,
    DEFAULT_SHELL,
    DEFAULT_SSH_MUX,
    default_hosts_config_path,
    load_hosts_config,
    render_hosts_toml,
    select_host_from_catalog,
    ssh_target,
    validate_host_shell,
    validate_host_ssh_mux,
)

SHELL_COMMAND_BASH = "bash --noprofile --norc"
SHELL_COMMAND_SH = "/bin/sh"
MAX_ENV_CAPTURE_BYTES = 131072
MAX_SESSION_FILE_BYTES = 256 * 1024
MAX_SHELL_COMMAND_BYTES = 64 * 1024
DEFAULT_TIMEOUT_SEC = 60.0
DEFAULT_MAX_OUTPUT_BYTES = 32768


def ssh_run_stream(*args, **kwargs):
    """Indirection so tests can patch either shell.ssh_run_stream or transport.ssh_run_stream."""
    return transport.ssh_run_stream(*args, **kwargs)

_ENV_NAME_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]*\Z")
_IGNORED_ENV_EXACT = {
    "PWD", "OLDPWD", "SHLVL", "_", "IFS", "ENV", "BASH_ENV",
}
_IGNORED_ENV_PREFIXES = ("TMUX", "SSH_", "REMOTE_RUN_", "__RR_")
_MANAGED_ROOT_SUBDIRS = ("projects", "runs", "locks", "sessions", "cache")


def _ignored_env_key(key: str) -> bool:
    return key in _IGNORED_ENV_EXACT or any(key.startswith(p) for p in _IGNORED_ENV_PREFIXES)


def _valid_env_key(key: str) -> bool:
    return isinstance(key, str) and bool(_ENV_NAME_RE.fullmatch(key))


def _json_safe_text(value: str) -> str:
    """Return a UTF-8 clean display string without lone surrogate code points."""
    if any(0xD800 <= ord(ch) <= 0xDFFF for ch in value):
        return value.encode("utf-8", "surrogateescape").decode("utf-8", "replace")
    return value


def _shell_quote(value: str) -> str:
    return "'" + value.replace("'", "'\\''") + "'"


def _remote_path_expr(value: str) -> str:
    """Render a validated remote path as a shell word expression (supports ~/...)."""
    if value.startswith("~/"):
        suffix = value[2:]
        return '"$HOME"/' + _shell_quote(suffix)
    return _shell_quote(value)


def host_endpoint_pin(host: dict) -> str:
    return f"{host['ssh']}|{host.get('port') or ''}"


def shell_config_id(config_path: str | Path) -> str:
    """Stable id for one hosts.toml config file (canonical resolved path, not content).

    A content hash would invalidate all sessions whenever an unrelated note/env changes;
    endpoint pinning (ssh|port) inside the state file handles machine changes explicitly.
    """
    import hashlib
    try:
        canonical = str(Path(config_path).expanduser().resolve())
    except OSError:
        canonical = os.path.abspath(os.path.expanduser(str(config_path)))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:16]


def _parse_env0(data: bytes) -> dict[str, str]:
    out: dict[str, str] = {}
    for item in data.split(b"\0"):
        if not item or b"=" not in item:
            continue
        raw_key, raw_val = item.split(b"=", 1)
        if not raw_key:
            continue
        out[os.fsdecode(raw_key)] = os.fsdecode(raw_val)
    return out


def _managed_cwd_refusal_message(cwd_display: str, managed_display: str, *, resolved: bool = False) -> str:
    where = "it resolves inside managed remote root subtree" if resolved else "it lies inside managed remote root subtree"
    return (
        f"Refusing shell --cwd {cwd_display!r}: {where} "
        f"{managed_display!r}. Use remote_exec for managed project/workspace execution; remote_shell is "
        "host-scoped and leaves managed state untouched (advisory routing guard, not a sandbox)."
    )


def _home_expanded_variant(path: str) -> list[str]:
    variants = [path]
    if path.startswith("~/"):
        try:
            home = os.path.expanduser("~")
        except Exception:
            home = ""
        if home and home != "~":
            variants.append(os.path.join(home, path[2:]))
    return variants


def _check_managed_root_cwd(host_cfg: dict, cwd: str) -> None:
    """Advisory routing guard: reject explicit cwd inside managed <root>/... subtrees.

    This is an advisory guard, not a sandbox: a command itself may still cd anywhere.
    Local comparison normalizes ~ / absolute aliases conservatively; the remote wrapper
    also re-checks after resolving remote $HOME and physical paths before running user code.
    """
    norm_cwd = remote_path(cwd, "cwd")
    root = host_cfg["root"]
    cwd_forms = _home_expanded_variant(norm_cwd)
    root_forms = _home_expanded_variant(root)
    for sub in _MANAGED_ROOT_SUBDIRS:
        for root_form in root_forms:
            managed = join_remote_path(root_form, sub)
            for cwd_form in cwd_forms:
                if cwd_form == managed or cwd_form.startswith(managed + "/"):
                    raise ValueError(_managed_cwd_refusal_message(norm_cwd, managed))
    root_parts = [p for p in root.removeprefix("~/").split("/") if p]
    cwd_parts = [p for p in norm_cwd.removeprefix("~/").split("/") if p]
    if root.startswith("~/") and norm_cwd.startswith("/") and root_parts:
        for sub in _MANAGED_ROOT_SUBDIRS:
            suffix = root_parts + [sub]
            for idx in range(1, len(cwd_parts) - len(suffix) + 1):
                if cwd_parts[idx:idx + len(suffix)] == suffix:
                    raise ValueError(_managed_cwd_refusal_message(norm_cwd, f"{root}/{sub}"))
    if norm_cwd.startswith("~/") and root.startswith("/"):
        root_abs_parts = [p for p in root.split("/") if p]
        if root_abs_parts:
            min_depth = 1 if len(root_abs_parts) <= 2 else 2
            for sub in _MANAGED_ROOT_SUBDIRS:
                for depth in range(min_depth, len(root_abs_parts) + 1):
                    suffix = root_abs_parts[-depth:] + [sub]
                    if len(cwd_parts) >= len(suffix) and cwd_parts[:len(suffix)] == suffix:
                        raise ValueError(_managed_cwd_refusal_message(norm_cwd, f"{root}/{sub}"))


# === Protocol Parser ===

class ShellProtocolParser:
    """Streaming parser for the fd 9 PRE/BASELINE/END wire protocol."""

    def __init__(self, nonce: str) -> None:
        self.nonce = nonce
        self.pre_marker = f"__RRv1:P:{nonce}\n".encode("ascii")
        self.end_marker = f"__RRv1:E:{nonce}\n".encode("ascii")
        self.state = "pre"
        self._marker_buf = b""
        self._header_buf = bytearray()
        self._remaining = 0
        self._capture = bytearray()
        self.preamble_seen = False
        self.end_marker_seen = False
        self.done = False
        self.protocol_error = ""
        self.preamble: dict = {}
        self.trailer: dict = {}
        self.baseline_env = b""
        self.after_env = b""
        self.cwd_bytes = b""
        self.protocol_tail_incomplete = False

    def _scan_marker(self, data: bytes, marker: bytes) -> tuple[bytes, bytes, bool]:
        buf = self._marker_buf + data
        idx = buf.find(marker)
        if idx >= 0:
            pre = buf[:idx]
            rest = buf[idx + len(marker):]
            self._marker_buf = b""
            return pre, rest, True
        keep = len(marker) - 1
        if len(buf) > keep:
            pre = buf[:-keep]
            self._marker_buf = buf[-keep:]
        else:
            pre = b""
            self._marker_buf = buf
        return pre, b"", False

    def _protocol_fail(self, message: str) -> None:
        self.protocol_error = message
        self.done = True

    def _parse_header_line(self, line: bytes) -> dict | None:
        try:
            text = line.decode("ascii")
            obj = json.loads(text)
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            self._protocol_fail(f"invalid protocol header: {exc}")
            return None
        if not isinstance(obj, dict):
            self._protocol_fail("protocol header must be a JSON object")
            return None
        return obj

    def _enter_pre_header(self, data: bytes, out: bytearray) -> bytes:
        self.state = "pre_header"
        self._header_buf = bytearray()
        return data

    def _handle_pre_header_line(self, line: bytes, data: bytes) -> bytes:
        obj = self._parse_header_line(line)
        if obj is None:
            return b""
        if type(obj.get("v")) is not int or obj.get("v") != 1:
            self._protocol_fail("unsupported protocol version")
            return b""
        env_len = obj.get("baseline_env_len")
        env_state = obj.get("env_state")
        if type(env_len) is not int or env_len < 0 or env_len > MAX_ENV_CAPTURE_BYTES:
            self._protocol_fail("invalid baseline_env_len")
            return b""
        if env_state not in ("ok", "unsupported", "too_large", "disabled"):
            self._protocol_fail("invalid env_state")
            return b""
        if env_state != "ok" and env_len != 0:
            self._protocol_fail("baseline_env_len must be 0 unless env_state is ok")
            return b""
        self.preamble = obj
        if env_len:
            self._remaining = env_len
            self._capture = bytearray()
            self.state = "baseline"
        else:
            self.state = "user"
        return data

    def _handle_end_header_line(self, line: bytes, data: bytes) -> bytes:
        obj = self._parse_header_line(line)
        if obj is None:
            return b""
        if type(obj.get("v")) is not int or obj.get("v") != 1:
            self._protocol_fail("unsupported trailer protocol version")
            return b""
        rc = obj.get("exit")
        cwd_len = obj.get("cwd_len")
        after_len = obj.get("after_env_len")
        umask = obj.get("umask")
        cwd_fb = obj.get("cwd_fallback")
        cwd_err = obj.get("cwd_error")
        env_state = obj.get("env_state")
        if type(rc) is not int or not (0 <= rc <= 255):
            self._protocol_fail("invalid trailer exit")
            return b""
        if type(cwd_len) is not int or cwd_len < 0 or cwd_len > MAX_ENV_CAPTURE_BYTES:
            self._protocol_fail("invalid trailer cwd_len")
            return b""
        if type(after_len) is not int or after_len < 0 or after_len > MAX_ENV_CAPTURE_BYTES:
            self._protocol_fail("invalid trailer after_env_len")
            return b""
        if not isinstance(umask, str) or len(umask) > 16 or any(ord(c) < 32 for c in umask):
            self._protocol_fail("invalid trailer umask")
            return b""
        if type(cwd_fb) is not bool:
            self._protocol_fail("invalid trailer cwd_fallback")
            return b""
        if cwd_err is not None and (not isinstance(cwd_err, str) or len(cwd_err) > 256):
            self._protocol_fail("invalid trailer cwd_error")
            return b""
        if env_state not in ("ok", "unsupported", "too_large", "disabled"):
            self._protocol_fail("invalid trailer env_state")
            return b""
        if env_state != "ok" and after_len != 0:
            self._protocol_fail("after_env_len must be 0 unless env_state is ok")
            return b""
        self.trailer = obj
        self._remaining = cwd_len
        self._capture = bytearray()
        if cwd_len:
            self.state = "cwd"
        else:
            self.cwd_bytes = b""
            self._remaining = after_len
            self._capture = bytearray()
            if after_len:
                self.state = "after"
            else:
                self.state = "done"
                self.done = True
        return data

    def feed(self, chunk: bytes) -> bytes:
        if not chunk or self.done:
            return b""
        data = bytes(chunk)
        out = bytearray()
        while data and not self.done:
            st = self.state
            if st == "pre":
                pre, rest, found = self._scan_marker(data, self.pre_marker)
                out.extend(pre)
                if not found:
                    data = b""
                    break
                self.preamble_seen = True
                self._enter_pre_header(rest, out)
                data = rest
                continue
            if st == "pre_header":
                nl = data.find(b"\n")
                if nl < 0:
                    self._header_buf.extend(data)
                    if len(self._header_buf) > 8192:
                        self._protocol_fail("preamble header too long")
                    data = b""
                    break
                self._header_buf.extend(data[:nl])
                line = bytes(self._header_buf)
                self._header_buf = bytearray()
                data = data[nl + 1:]
                data = self._handle_pre_header_line(line, data)
                continue
            if st == "baseline":
                take = min(self._remaining, len(data))
                self._capture.extend(data[:take])
                self._remaining -= take
                data = data[take:]
                if self._remaining == 0:
                    self.baseline_env = bytes(self._capture)
                    self._capture = bytearray()
                    self.state = "user"
                continue
            if st == "user":
                pre, rest, found = self._scan_marker(data, self.end_marker)
                out.extend(pre)
                if not found:
                    data = b""
                    break
                self.end_marker_seen = True
                self.state = "end_header"
                self._header_buf = bytearray()
                data = rest
                continue
            if st == "end_header":
                nl = data.find(b"\n")
                if nl < 0:
                    self._header_buf.extend(data)
                    if len(self._header_buf) > 8192:
                        self._protocol_fail("trailer header too long")
                    data = b""
                    break
                self._header_buf.extend(data[:nl])
                line = bytes(self._header_buf)
                self._header_buf = bytearray()
                data = data[nl + 1:]
                data = self._handle_end_header_line(line, data)
                continue
            if st in ("cwd", "after"):
                take = min(self._remaining, len(data))
                self._capture.extend(data[:take])
                self._remaining -= take
                data = data[take:]
                if self._remaining:
                    continue
                if st == "cwd":
                    self.cwd_bytes = bytes(self._capture)
                    self._capture = bytearray()
                    after_len = int(self.trailer.get("after_env_len", 0))
                    self._remaining = after_len
                    if after_len:
                        self.state = "after"
                    else:
                        self.state = "done"
                        self.done = True
                else:
                    self.after_env = bytes(self._capture)
                    self._capture = bytearray()
                    self.state = "done"
                    self.done = True
                continue
            if st == "done":
                self.done = True
                break
            # Unknown state: fail closed.
            self._protocol_fail(f"unexpected parser state {st!r}")
            break
        return bytes(out)

    def finish(self) -> bytes:
        """Flush withheld user bytes when stdout reached EOF without a trailer."""
        if self.done:
            return b""
        if self.state == "user":
            tail = self._marker_buf
            self._marker_buf = b""
            return tail
        if self.state == "pre":
            tail = self._marker_buf
            self._marker_buf = b""
            return tail
        self.protocol_tail_incomplete = True
        self._marker_buf = b""
        return b""


# === Wrapper Script ===

def _build_wrapper_script(
    *,
    nonce: str,
    command: str,
    session_enabled: bool,
    explicit_cwd: str | None,
    managed_root: str,
    saved_cwd: str,
    host_env: dict[str, str],
    host_paths: list[str],
    session_env: dict[str, str],
    session_unset: list[str],
    session_umask: str,
    invocation_env: dict[str, str],
) -> bytes:
    lines: list[str] = []
    add = lines.append
    add("# remote-run direct shell plane v1 (zero remote footprint)")
    add("__RR_ENV_BIN=$(command -v env 2>/dev/null) || __RR_ENV_BIN=")
    add("case \"$__RR_ENV_BIN\" in /*) ;; *) __RR_ENV_BIN=/usr/bin/env; [ -x \"$__RR_ENV_BIN\" ] || __RR_ENV_BIN=/bin/env ;; esac")
    add("__RR_WC_BIN=$(command -v wc 2>/dev/null) || __RR_WC_BIN=")
    add("case \"$__RR_WC_BIN\" in /*) ;; *) __RR_WC_BIN=/usr/bin/wc; [ -x \"$__RR_WC_BIN\" ] || __RR_WC_BIN=/bin/wc ;; esac")
    add("exec 9>&1")
    add("IFS=' \t\n'")
    add("__rr_uname_s=$(uname -s 2>/dev/null)")
    add("case \"$__rr_uname_s\" in")
    add("  MINGW*|MSYS*|CYGWIN*|mingw*|msys*|cygwin*)")
    add("    printf '%s' \"" + f"__RRv1:P:{nonce}" + "\n{\\\"v\\\":1,\\\"baseline_env_len\\\":0,\\\"env_state\\\":\\\"disabled\\\",\\\"platform_error\\\":\\\"windows_msys\\\"}\n" + "\" >&9")
    add("    printf '%s' \"" + f"__RRv1:E:{nonce}" + "\n{\\\"v\\\":1,\\\"exit\\\":1,\\\"cwd_len\\\":0,\\\"after_env_len\\\":0,\\\"umask\\\":\\\"\\\",\\\"cwd_fallback\\\":false,\\\"cwd_error\\\":null,\\\"env_state\\\":\\\"disabled\\\",\\\"platform_error\\\":\\\"windows_msys\\\"}\n" + "\" >&9")
    add("    exit 1")
    add("    ;;")
    add("esac")
    add(f"__RR_SESSION_ON={'1' if session_enabled else '0'}")
    add(f"__RR_CMD={_shell_quote(command)}")
    add("__rr_rc=0")
    add("__rr_finished=0")
    add("__rr_cwd_error=''")
    add("__rr_cwd_fallback=0")
    add("__rr_env_state=disabled")
    add("__rr_env_len=0")
    add("__rr_cap_state=disabled")
    add("__rr_cap_len=0")
    add("__rr_capture_env() {")
    add("  __rr_cap_state=disabled")
    add("  __rr_cap_len=0")
    add("  if [ \"$__RR_SESSION_ON\" = \"1\" ]; then")
    add("    __rr_cap_state=unsupported")
    add("    if [ -n \"$__RR_ENV_BIN\" ] && [ -x \"$__RR_ENV_BIN\" ]; then")
    add("      if \"$__RR_ENV_BIN\" -0 >/dev/null 2>&1; then")
    add("        __rr_cap_len=$(\"$__RR_ENV_BIN\" -0 2>/dev/null | \"$__RR_WC_BIN\" -c 2>/dev/null | { read -r __rr_wcline || true; printf '%s' \"$__rr_wcline\"; })")
    add("        case \"$__rr_cap_len\" in")
    add("          ''|*[!0-9]*) __rr_cap_state=unsupported; __rr_cap_len=0 ;;")
    add("          *)")
    add(f"            if [ \"$__rr_cap_len\" -le {MAX_ENV_CAPTURE_BYTES} ]; then __rr_cap_state=ok; else __rr_cap_state=too_large; __rr_cap_len=0; fi")
    add("            ;;")
    add("        esac")
    add("      fi")
    add("    fi")
    add("  fi")
    add("}")
    add("__rr_emit_pre() {")
    add("  printf '%s' \"" + f"__RRv1:P:{nonce}" + "\n{\\\"v\\\":1,\\\"baseline_env_len\\\":$__rr_env_len,\\\"env_state\\\":\\\"$__rr_env_state\\\"}\n" + "\" >&9")
    add("  if [ \"$__rr_env_state\" = \"ok\" ]; then \"$__RR_ENV_BIN\" -0 >&9 2>/dev/null; fi")
    add("}")
    add("__rr_finish() {")
    add("  __rr_rc=$?")
    add("  trap - EXIT")
    add("  set +e +u")
    add("  IFS=' \t\n'")
    add("  if [ \"$__rr_finished\" = \"1\" ]; then exit \"$__rr_rc\"; fi")
    add("  __rr_finished=1")
    add("  __rr_cwd=$({ pwd -P 2>/dev/null || printf '%s\\n' \"$PWD\"; printf x; })")
    add("  __rr_cwd=${__rr_cwd%\nx}")
    add("  __rr_cwd_len=$(printf '%s' \"$__rr_cwd\" | \"$__RR_WC_BIN\" -c 2>/dev/null | { read -r __rr_cl || true; printf '%s' \"$__rr_cl\"; })")
    add("  case \"$__rr_cwd_len\" in ''|*[!0-9]*) __rr_cwd_len=0 ;; esac")
    add("  __rr_umask=$(umask 2>/dev/null)")
    add("  __rr_capture_env")
    add("  __rr_after_state=$__rr_cap_state")
    add("  __rr_after_len=$__rr_cap_len")
    add("  __rr_cwd_fb=false")
    add("  if [ \"$__rr_cwd_fallback\" = \"1\" ]; then __rr_cwd_fb=true; fi")
    add("  __rr_cwd_err_json=null")
    add("  if [ -n \"$__rr_cwd_error\" ]; then __rr_cwd_err_json=\\\"$__rr_cwd_error\\\"; fi")
    add("  printf '%s' \"" + f"__RRv1:E:{nonce}" + "\n{\\\"v\\\":1,\\\"exit\\\":$__rr_rc,\\\"cwd_len\\\":$__rr_cwd_len,\\\"after_env_len\\\":$__rr_after_len,\\\"umask\\\":\\\"$__rr_umask\\\",\\\"cwd_fallback\\\":$__rr_cwd_fb,\\\"cwd_error\\\":$__rr_cwd_err_json,\\\"env_state\\\":\\\"$__rr_after_state\\\"}\n" + "\" >&9")
    add("  printf '%s' \"$__rr_cwd\" >&9")
    add("  if [ \"$__rr_after_state\" = \"ok\" ]; then \"$__RR_ENV_BIN\" -0 >&9 2>/dev/null; fi")
    add("  exit \"$__rr_rc\"")
    add("}")
    add("trap '__rr_finish' EXIT")

    # Host env (lowest layer).
    for key, value in host_env.items():
        add(f"export {key}={_shell_quote(value)}")
    # Host PATH prepended before restored session PATH so session can override it.
    if host_paths:
        expr_parts = [_remote_path_expr(p) for p in host_paths]
        add("PATH=" + ":".join(expr_parts) + ':"$PATH"')
        add("export PATH")
    # Restored session unset/env/umask.
    clean_unset = [k for k in session_unset if _valid_env_key(k)]
    if clean_unset:
        add("unset " + " ".join(clean_unset))
    for key, value in session_env.items():
        if _valid_env_key(key):
            add(f"export {key}={_shell_quote(value)}")
    if session_umask and re.fullmatch(r"[0-7]{3,4}", session_umask):
        add(f"umask {session_umask}")
    # Invocation env (highest layer).
    for key, value in invocation_env.items():
        add(f"export {key}={_shell_quote(value)}")

    # Working directory.
    if explicit_cwd is not None:
        add(f"if ! cd -P -- {_remote_path_expr(explicit_cwd)} 2>/dev/null; then __rr_cwd_error=cwd_not_found; fi")
        add("if [ -z \"$__rr_cwd_error\" ]; then")
        add("  __rr_phys_path() {")
        add("    __rr_pp=$1")
        add("    __rr_pr=''")
        add("    while [ ! -d \"$__rr_pp\" ] && [ \"$__rr_pp\" != \"/\" ]; do")
        add("      __rr_pb=${__rr_pp##*/}")
        add("      __rr_pr=\"/$__rr_pb$__rr_pr\"")
        add("      __rr_pp=${__rr_pp%/*}")
        add("      [ -n \"$__rr_pp\" ] || __rr_pp=/")
        add("    done")
        add("    __rr_pp=$(cd -P -- \"$__rr_pp\" 2>/dev/null && pwd -P) || { printf '%s' ''; return 1; }")
        add("    if [ \"$__rr_pp\" = \"/\" ]; then printf '%s%s' '' \"$__rr_pr\"; else printf '%s%s' \"$__rr_pp\" \"$__rr_pr\"; fi")
        add("  }")
        add(f"  __rr_mr=$(__rr_phys_path {_remote_path_expr(managed_root)})")
        add("  if [ -n \"$__rr_mr\" ]; then")
        add("    __rr_cwd_p=$( { pwd -P 2>/dev/null || printf '%s' \"$PWD\"; } )")
        add("    for __rr_sub in projects runs locks sessions cache; do")
        add("      __rr_guard=\"$__rr_mr/$__rr_sub\"")
        add("      case \"$__rr_cwd_p/\" in")
        add("        \"$__rr_guard\"/*) __rr_cwd_error=managed_root_refused; break ;;")
        add("      esac")
        add("    done")
        add("  fi")
        add("fi")
        add("if [ -n \"$__rr_cwd_error\" ]; then")
        add("  __rr_env_state=disabled")
        add("  __rr_env_len=0")
        add("  __rr_emit_pre")
        add("  exit 1")
        add("fi")
    elif saved_cwd:
        add(f"if ! cd -P -- {_remote_path_expr(saved_cwd)} 2>/dev/null; then cd -P -- \"$HOME\" 2>/dev/null || true; __rr_cwd_fallback=1; fi")
    else:
        add("cd -P -- \"$HOME\" 2>/dev/null || true")

    add("__rr_capture_env")
    add("__rr_env_state=$__rr_cap_state")
    add("__rr_env_len=$__rr_cap_len")
    add("__rr_emit_pre")
    add("__rr_run() { eval \"$1\"; }")
    add("__rr_run \"$__RR_CMD\" </dev/null")
    script = "\n".join(lines) + "\n"
    return script.encode("utf-8", "surrogateescape")


# === Local persistent session store ===

class CorruptSessionState(ValueError):
    """Structural session JSON corruption (self-healing), distinct from security refusals."""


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
        raise ValueError(f"Session state would exceed {MAX_SESSION_FILE_BYTES} bytes: {path}")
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
    while True:
        try:
            fcntl.flock(lock_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
            return lock_file, True
        except BlockingIOError:
            if time.monotonic() >= deadline:
                return lock_file, False
            time.sleep(0.02)


def _sanitize_state(raw: dict, endpoint: str, session: str, host_name: str) -> dict:
    """Validate and normalize a loaded state dict (only endpoint-matched state is used)."""
    env: dict[str, str] = {}
    raw_env = raw.get("env")
    if isinstance(raw_env, dict):
        for k, v in raw_env.items():
            if isinstance(k, str) and isinstance(v, str) and _valid_env_key(k) and not _ignored_env_key(k):
                env[k] = v
    unset = []
    raw_unset = raw.get("unset")
    if isinstance(raw_unset, list):
        for k in raw_unset:
            if isinstance(k, str) and _valid_env_key(k) and not _ignored_env_key(k) and k not in unset:
                unset.append(k)
    for k in list(env):
        if k in unset:
            unset.remove(k)
    cwd = raw.get("cwd") if isinstance(raw.get("cwd"), str) else ""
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


def _merge_env_delta(
    prev_env: dict[str, str],
    prev_unset: list[str],
    baseline: dict[str, str],
    after: dict[str, str],
) -> tuple[dict[str, str], list[str]]:
    new_env = dict(prev_env)
    new_unset = set(prev_unset)
    changed = [
        k for k, v in after.items()
        if baseline.get(k) != v and _valid_env_key(k) and not _ignored_env_key(k)
    ]
    removed = [
        k for k in baseline
        if k not in after and _valid_env_key(k) and not _ignored_env_key(k)
    ]
    for k in changed:
        new_env[k] = after[k]
        new_unset.discard(k)
    for k in removed:
        new_env.pop(k, None)
        new_unset.add(k)
    return new_env, sorted(new_unset)


def list_shell_sessions(host_cfg: dict, config_id: str, config_path: Path) -> dict:
    endpoint = host_endpoint_pin(host_cfg)
    sdir = shell_state_dir(config_id, host_cfg["name"])
    sessions: list[dict] = []
    if sdir.is_symlink():
        raise ValueError(f"Refusing symlink shell state directory: {sdir}")
    if sdir.exists() and not sdir.is_dir():
        raise ValueError(f"Shell state path is not a directory: {sdir}")
    if sdir.is_dir():
        _ensure_private_dir(sdir)
        for path in sorted(sdir.glob("*.json")):
            name = path.stem
            try:
                raw = _read_session_file(path)
            except CorruptSessionState as exc:
                sessions.append({
                    "name": name,
                    "session": name,
                    "status": "corrupt",
                    "error": str(exc),
                    "endpoint_matches": False,
                })
                continue
            except ValueError:
                raise
            except (json.JSONDecodeError, UnicodeDecodeError, OSError) as exc:
                sessions.append({
                    "name": name,
                    "session": name,
                    "status": "corrupt",
                    "error": str(exc),
                    "endpoint_matches": False,
                })
                continue
            if raw.get("host_endpoint") != endpoint:
                state = _sanitize_state(raw, endpoint, name, host_cfg["name"])
                sessions.append({
                    "name": name,
                    "session": name,
                    "cwd": _json_safe_text(state["cwd"]),
                    "umask": state["umask"],
                    "env_keys": sorted(state["env"].keys()),
                    "unset": list(state["unset"]),
                    "endpoint_matches": False,
                    "updated_at": state["updated_at"],
                    "reset_reason": "endpoint_changed",
                })
                continue
            state = _sanitize_state(raw, endpoint, name, host_cfg["name"])
            sessions.append({
                "name": name,
                "session": name,
                "cwd": _json_safe_text(state["cwd"]),
                "umask": state["umask"],
                "env_keys": sorted(state["env"].keys()),
                "unset": list(state["unset"]),
                "endpoint_matches": True,
                "updated_at": state["updated_at"],
            })
    return {
        "scope": "shell",
        "config_path": str(config_path),
        "config_id": config_id,
        "host": host_cfg["name"],
        "sessions": sessions,
        "count": len(sessions),
    }


def reset_shell_session(host_cfg: dict, config_id: str, name: str, config_path: Path) -> dict:
    session = identifier(name, "session")
    sdir = shell_state_dir(config_id, host_cfg["name"])
    if sdir.is_symlink():
        raise ValueError(f"Refusing symlink shell state directory: {sdir}")
    if not sdir.exists():
        return {
            "scope": "shell",
            "reset": True,
            "name": session,
            "session": session,
            "host": host_cfg["name"],
            "config_path": str(config_path),
            "existed": False,
        }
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
        return {
            "scope": "shell",
            "reset": True,
            "name": session,
            "session": session,
            "host": host_cfg["name"],
            "config_path": str(config_path),
            "existed": existed,
        }
    finally:
        if lock_file is not None:
            try:
                lock_file.close()
            except OSError:
                pass


# === Shell execution core ===

def _effective_cwd_guard(host_cfg: dict, cwd: str | None) -> str | None:
    if cwd is None:
        return None
    if not isinstance(cwd, str) or not cwd or "\0" in cwd:
        raise ValueError("cwd must be a non-empty remote path without NUL")
    norm = remote_path(cwd, "cwd")
    _check_managed_root_cwd(host_cfg, norm)
    return norm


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
    res = ssh_run_stream(
        host_cfg,
        remote_command,
        stdin_bytes=script,
        timeout_sec=timeout_sec,
        max_output_bytes=max_output_bytes,
        on_stdout=parser,
    )
    return res, parser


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


def _decode_stdout(res: dict) -> str:
    raw = res.get("stdout") or b""
    if isinstance(raw, str):
        return raw
    return bytes(raw).decode("utf-8", "replace")


def _decode_stderr(res: dict) -> str:
    raw = res.get("stderr") or b""
    if isinstance(raw, str):
        return raw
    return bytes(raw).decode("utf-8", "replace")


def _as_bytes(value: object) -> bytes:
    if isinstance(value, str):
        return value.encode("utf-8", "replace")
    if isinstance(value, (bytes, bytearray)):
        return bytes(value)
    return b""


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


def _transport_error_message(res: dict, parser: ShellProtocolParser) -> str:
    stderr_text = _decode_stderr(res).strip()
    if stderr_text:
        return stderr_text[-1500:]
    if parser.protocol_error:
        return parser.protocol_error
    if parser.protocol_tail_incomplete:
        return f"incomplete protocol trailer before EOF (ssh exited {res.get('returncode')})"
    return f"ssh exited {res.get('returncode')}"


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


def _windows_unsupported_result(host_cfg: dict, caps: dict) -> dict:
    hint = caps.get("default_shell_hint") or caps.get("windows", {}).get("default_shell_hint", "unknown")
    return {
        "platform": "windows",
        "shell_ready": False,
        "managed_ready": False,
        "windows": caps.get("windows", {}),
        "default_shell_hint": hint,
        "notes": caps.get("notes", []),
        "capabilities": caps,
    }


def op_shell(
    command: str,
    *,
    host: str | None = None,
    session: str = "",
    cwd: str | None = None,
    timeout_sec: float = DEFAULT_TIMEOUT_SEC,
    max_output_bytes: int = DEFAULT_MAX_OUTPUT_BYTES,
    env_vars: dict[str, str] | None = None,
    config: str | Path | None = None,
    include_raw: bool = False,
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
    started = time.monotonic()
    deadline = started + float(timeout_sec)
    if (
        isinstance(max_output_bytes, bool) or not isinstance(max_output_bytes, int)
        or not (256 <= max_output_bytes <= 262144)
    ):
        raise ValueError("max_output_bytes must be an integer between 256 and 262144")
    invocation_env = check_env_map(
        env_vars or {}, "invocation.env", reject_reserved=True, gpu_managed=False,
    )
    cfg_path = Path(config) if config else default_hosts_config_path()
    default_host, hosts = load_hosts_config(cfg_path)
    host_cfg, host_origin = select_host_from_catalog(default_host, hosts, cli_host=host)
    explicit_cwd = _effective_cwd_guard(host_cfg, cwd)
    config_id = shell_config_id(cfg_path)
    endpoint = host_endpoint_pin(host_cfg)
    host_name = host_cfg["name"]
    shell_policy = host_cfg.get("shell", DEFAULT_SHELL)
    validate_host_shell(shell_policy, f"hosts.{host_name}.shell")

    out = _build_result_skeleton(host_cfg, session_name)
    out["host_origin"] = host_origin
    out["config_id"] = config_id
    out["max_output_bytes"] = int(max_output_bytes)

    lock_file = None
    state_path = None
    prev_state = _empty_session_state(endpoint, session_name, host_name)
    reset_reason = ""

    if session_name:
        sdir = shell_state_dir(config_id, host_name)
        lock_path = sdir / f"{session_name}.lock"
        lock_file, acquired = _acquire_session_lock(lock_path, max(0.0, deadline - time.monotonic()))
        if not acquired:
            if lock_file is not None:
                with suppress_oserror():
                    lock_file.close()
            out["status"] = "timed_out"
            out["timed_out"] = True
            out["error"] = "session_busy"
            out["state_updated"] = False
            out["state_reason"] = "session_busy"
            out["duration_sec"] = round(time.monotonic() - started, 4)
            out["_exec_failed"] = True
            return out
        state_path = session_file_path(config_id, host_name, session_name)
        raw_state = None
        try:
            if state_path.exists() or state_path.is_symlink():
                raw_state = _read_session_file(state_path)
        except CorruptSessionState:
            reset_reason = "corrupt_state"
            raw_state = None
        except BaseException:
            if lock_file is not None:
                with suppress_oserror():
                    lock_file.close()
            raise
        if raw_state is not None:
            if raw_state.get("host_endpoint") != endpoint:
                reset_reason = "endpoint_changed"
                prev_state = _empty_session_state(endpoint, session_name, host_name)
            else:
                try:
                    prev_state = _sanitize_state(raw_state, endpoint, session_name, host_name)
                except Exception:
                    reset_reason = "corrupt_state"
                    prev_state = _empty_session_state(endpoint, session_name, host_name)
        if reset_reason:
            out["reset_reason"] = reset_reason

    try:
        # Make sure state dir exists with 0700 when a session is used.
        if session_name and state_path is not None:
            _ensure_private_dir(state_path.parent)

        nonce = secrets.token_hex(16)
        script = _build_wrapper_script(
            nonce=nonce,
            command=command,
            session_enabled=bool(session_name),
            explicit_cwd=explicit_cwd,
            managed_root=host_cfg["root"],
            saved_cwd=prev_state.get("cwd", "") if session_name else "",
            host_env=dict(host_cfg.get("env", {})),
            host_paths=list(host_cfg.get("path", [])),
            session_env=dict(prev_state.get("env", {})),
            session_unset=list(prev_state.get("unset", [])),
            session_umask=prev_state.get("umask", ""),
            invocation_env=invocation_env,
        )

        policy = host_cfg.get("shell", DEFAULT_SHELL)
        attempts = _select_interpreter_attempts(policy)
        chosen_res: dict | None = None
        chosen_parser: ShellProtocolParser | None = None
        chosen_label = attempts[0][0]
        for label, remote_command in attempts:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                _mark_timed_out(out, error="timeout budget exhausted", started=started)
                return out
            res, parser = _run_shell_attempt(
                host_cfg, label, remote_command, script, nonce=nonce,
                timeout_sec=remaining, max_output_bytes=int(max_output_bytes),
            )
            # Transport timeout/auth failure: never retry / fallback.
            if res.get("timed_out"):
                chosen_res, chosen_parser, chosen_label = res, parser, label
                break
            if parser.preamble_seen or parser.trailer:
                chosen_res, chosen_parser, chosen_label = res, parser, label
                break
            if res.get("returncode") == 255:
                chosen_res, chosen_parser, chosen_label = res, parser, label
                break
            can_retry = policy == "auto" and label == "bash" and _command_not_found(res)
            if can_retry:
                continue
            chosen_res, chosen_parser, chosen_label = res, parser, label
            break

        assert chosen_res is not None and chosen_parser is not None
        res = chosen_res
        parser = chosen_parser
        out["shell"] = chosen_label
        _apply_transport_output(out, res, parser, include_raw=include_raw)
        out["duration_sec"] = round(time.monotonic() - started, 4)

        if res.get("timed_out"):
            out["status"] = "timed_out"
            out["timed_out"] = True
            out["exit_code"] = None
            out["state_updated"] = False
            out["state_reason"] = "timed_out"
            out["_exec_failed"] = True
            return out

        if parser.protocol_error:
            out["status"] = "transport_error"
            out["error"] = "protocol_error: " + parser.protocol_error
            out["exit_code"] = None
            out["state_updated"] = False
            out["state_reason"] = "protocol_error"
            out["_exec_failed"] = True
            return out

        preamble_seen = bool(parser.preamble_seen)
        trailer = parser.trailer if parser.done and parser.trailer else None

        preamble_platform_error = parser.preamble.get("platform_error") if preamble_seen else None
        preamble_uname_s = parser.preamble.get("uname_s", "") if preamble_seen else ""
        if preamble_platform_error == "windows_msys" or (
            isinstance(preamble_uname_s, str)
            and preamble_uname_s.lower().startswith(("mingw", "msys", "cygwin"))
        ):
            out["status"] = "unsupported_platform"
            out["platform"] = "windows"
            out["shell_ready"] = False
            out["managed_ready"] = False
            out["error"] = "Windows (Git Bash/MSYS/CYGWIN) host detected; Direct Shell Plane Windows support is planned for Phase 2"
            out["windows"] = {"default_shell_hint": "gitbash", "source": "wrapper-uname"}
            out["default_shell_hint"] = "gitbash"
            out["notes"] = ["Windows (MSYS/MINGW/CYGWIN) host detected; Phase 2 support pending"]
            out["exit_code"] = None
            out["state_updated"] = False
            out["state_reason"] = "unsupported_platform"
            out["_exec_failed"] = True
            return out

        if not preamble_seen:
            rc = res.get("returncode")
            if rc == 255:
                out["status"] = "transport_error"
                out["error"] = _transport_error_message(res, parser)
                out["exit_code"] = None
                out["state_updated"] = False
                out["state_reason"] = "transport_error"
                out["_exec_failed"] = True
                return out
            # Stage 2: bounded Windows detection using the shared wall-clock deadline.
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                _mark_timed_out(out, error="timeout budget exhausted", started=started)
                return out
            win: dict = {}
            try:
                win = _probe_windows(host_cfg, timeout=remaining)
            except Exception:
                win = {}
            if win.get("detected"):
                caps = _windows_capabilities(win)
                caps["root_cfg"] = host_cfg.get("root", "")
                out["status"] = "unsupported_platform"
                out["platform"] = "windows"
                out["shell_ready"] = False
                out["managed_ready"] = False
                out["error"] = "Windows host detected; Direct Shell Plane Windows support is planned for Phase 2"
                out["windows"] = caps.get("windows", {})
                out["capabilities"] = caps
                out["available_shells"] = caps.get("available_shells", {})
                out["default_shell_hint"] = caps.get("default_shell_hint", "unknown")
                out["notes"] = caps.get("notes", [])
                out["exit_code"] = None
                out["state_updated"] = False
                out["state_reason"] = "unsupported_platform"
                out["_exec_failed"] = True
                return out
            if win.get("timed_out") or deadline - time.monotonic() <= 0:
                _mark_timed_out(out, error="timeout budget exhausted", started=started)
                return out
            out["status"] = "shell_unavailable"
            out["error"] = _transport_error_message(res, parser)
            out["exit_code"] = None
            out["state_updated"] = False
            out["state_reason"] = "shell_unavailable"
            out["_exec_failed"] = True
            return out

        if trailer is None:
            rc = res.get("returncode")
            if rc == 255 or parser.protocol_tail_incomplete:
                out["status"] = "transport_error"
                out["error"] = _transport_error_message(res, parser)
                out["exit_code"] = None
                out["state_updated"] = False
                out["state_reason"] = "transport_error"
                out["_exec_failed"] = True
                return out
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
            out["status"] = "cwd_not_found"
            out["error"] = str(cwd_error)
            out["exit_code"] = 1
            out["cwd"] = cwd_display
            out["state_updated"] = False
            out["state_reason"] = str(cwd_error)
            out["_exec_failed"] = True
            return out

        out["status"] = "completed"
        out["cwd"] = cwd_display

        if session_name and state_path is not None:
            new_env = dict(prev_state.get("env", {}))
            new_unset = list(prev_state.get("unset", []))
            baseline_state = str(parser.preamble.get("env_state", "disabled"))
            after_state = str(trailer.get("env_state", "disabled"))
            env_capture = baseline_state
            if baseline_state == "ok" and after_state == "ok":
                baseline_map = _parse_env0(parser.baseline_env)
                after_map = _parse_env0(parser.after_env)
                new_env, new_unset = _merge_env_delta(new_env, new_unset, baseline_map, after_map)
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
            _write_session_file(state_path, new_state)
            out["cwd"] = _json_safe_text(new_cwd) if new_cwd else out["cwd"]
            out["umask"] = new_umask
            out["env_keys"] = sorted(new_env.keys())
            out["unset_keys"] = sorted(new_unset)
            out["state_updated"] = True
            out["state_reason"] = ""
        return out
    finally:
        if lock_file is not None:
            with suppress_oserror():
                lock_file.close()


class suppress_oserror:
    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return exc_type is not None and issubclass(exc_type, OSError)


# === Capability probe ===

def _build_probe_script(
    root_cfg: str,
    paths: list[str],
    check_cmds: list[str] | tuple[str, ...] = (),
    check_paths: list | tuple = (),
) -> bytes:
    lines: list[str] = []
    add = lines.append
    add("IFS=' \t\n'")
    if paths:
        expr_parts = [_remote_path_expr(p) for p in paths]
        add("PATH=" + ":".join(expr_parts) + ':"$PATH"')
        add("export PATH")
    add("__rr_emit() { printf 'RR\\t%s\\t%s\\n' \"$1\" \"$2\"; }")
    add("__rr_clean() { printf '%s' \"$1\" | tr '\\t\\r\\n' '   ' 2>/dev/null || printf '%s' \"$1\"; }")
    add("__rr_emit begin 1")
    add("__rr_u=$(uname -s 2>/dev/null)")
    add("__rr_r=$(uname -r 2>/dev/null)")
    add("__rr_m=$(uname -m 2>/dev/null)")
    add("__rr_host=$(uname -n 2>/dev/null)")
    add("__rr_user=$(id -un 2>/dev/null)")
    add("__rr_emit uname_s \"$(__rr_clean \"$__rr_u\")\"")
    add("__rr_emit uname_r \"$(__rr_clean \"$__rr_r\")\"")
    add("__rr_emit arch \"$(__rr_clean \"$__rr_m\")\"")
    add("__rr_emit hostname \"$(__rr_clean \"$__rr_host\")\"")
    add("__rr_emit user \"$(__rr_clean \"$__rr_user\")\"")
    add("__rr_emit home \"$(__rr_clean \"$HOME\")\"")
    add("__rr_os=''")
    add("if [ -r /etc/os-release ]; then")
    add("  while IFS='=' read -r __k __v; do")
    add("    if [ \"$__k\" = 'PRETTY_NAME' ]; then")
    add("      __rr_os=$__v")
    add("      __rr_os=${__rr_os#\\\"}; __rr_os=${__rr_os%\\\"}")
    add("      __rr_os=${__rr_os#\\'}; __rr_os=${__rr_os%\\'}")
    add("      break")
    add("    fi")
    add("  done < /etc/os-release")
    add("fi")
    add("[ -n \"$__rr_os\" ] || __rr_os=\"$__rr_u $__rr_r\"")
    add("__rr_emit os_name \"$(__rr_clean \"$__rr_os\")\"")
    add("__rr_wsl=0")
    add("if [ -r /proc/version ]; then")
    add("  __rr_pv=$(cat /proc/version 2>/dev/null)")
    add("  case \"$__rr_pv\" in *Microsoft*|*microsoft*|*WSL*) __rr_wsl=1 ;; esac")
    add("fi")
    add("__rr_emit is_wsl \"$__rr_wsl\"")
    # tools
    add("__rr_envp=$(command -v env 2>/dev/null)")
    add("case \"$__rr_envp\" in /*) ;; *) __rr_envp='' ;; esac")
    add("__rr_emit tool.env \"$__rr_envp\"")
    add("__rr_wcp=$(command -v wc 2>/dev/null)")
    add("case \"$__rr_wcp\" in /*) ;; *) __rr_wcp='' ;; esac")
    add("__rr_emit tool.wc \"$__rr_wcp\"")
    add("for __rr_t in sh bash tmux rsync python3 timeout nvidia-smi; do")
    add("  __rr_p=$(command -v \"$__rr_t\" 2>/dev/null)")
    add("  case \"$__rr_p\" in /*) ;; *) __rr_p='' ;; esac")
    add("  __rr_emit \"tool.$__rr_t\" \"$(__rr_clean \"$__rr_p\")\"")
    add("done")
    add("__rr_env0=unsupported")
    add("if [ -n \"$__rr_envp\" ] && [ -x \"$__rr_envp\" ]; then")
    add("  if \"$__rr_envp\" -0 >/dev/null 2>&1; then __rr_env0=ok; fi")
    add("fi")
    add("__rr_emit env0 \"$__rr_env0\"")
    add("__rr_py=$(command -v python3 2>/dev/null)")
    add("__rr_py_ver=''")
    add("if [ -n \"$__rr_py\" ]; then")
    add("  __rr_py_ver=$(\"$__rr_py\" -c 'import sys;print(\"%d.%d.%d\"%sys.version_info[:3])' 2>/dev/null)")
    add("fi")
    add("__rr_emit python_version \"$(__rr_clean \"$__rr_py_ver\")\"")
    add("__rr_n=''")
    add("if command -v nproc >/dev/null 2>&1; then __rr_n=$(nproc 2>/dev/null); fi")
    add("if [ -z \"$__rr_n\" ]; then __rr_n=$(getconf _NPROCESSORS_ONLN 2>/dev/null); fi")
    add("if [ -z \"$__rr_n\" ]; then case \"$__rr_u\" in Darwin) __rr_n=$(sysctl -n hw.ncpu 2>/dev/null) ;; esac; fi")
    add("__rr_emit cpu_count \"$(__rr_clean \"$__rr_n\")\"")
    add("__rr_mt=0; __rr_ma=0")
    add("if [ -r /proc/meminfo ]; then")
    add("  while read -r __k __v __rest; do")
    add("    case \"$__k\" in MemTotal:) __rr_mt=$__v ;; MemAvailable:) __rr_ma=$__v ;; esac")
    add("  done < /proc/meminfo")
    add("elif [ \"$__rr_u\" = 'Darwin' ]; then")
    add("  __rr_mt=$(sysctl -n hw.memsize 2>/dev/null)")
    add("fi")
    add("__rr_emit mem_total_kb \"$__rr_mt\"")
    add("__rr_emit mem_avail_kb \"$__rr_ma\"")
    add("__rr_load=''")
    add("if [ -r /proc/loadavg ]; then read -r __l1 __l2 __l3 __rest < /proc/loadavg 2>/dev/null; __rr_load=\"$__l1 $__l2 $__l3\"; fi")
    add("if [ -z \"$__rr_load\" ]; then __rr_load=$(sysctl -n vm.loadavg 2>/dev/null); fi")
    add("__rr_emit loadavg \"$(__rr_clean \"$__rr_load\")\"")
    add("if command -v df >/dev/null 2>&1; then")
    add("  df -Pk 2>/dev/null | while IFS= read -r __line; do __rr_emit fs \"$(__rr_clean \"$__line\")\"; done")
    add("fi")
    # Root inspection (read-only).
    add(f"__rr_root={_remote_path_expr(root_cfg)}")
    add("__rr_root_norm=$__rr_root")
    add("while [ \"$__rr_root_norm\" != \"/\" ] && [ \"${__rr_root_norm%/}\" != \"$__rr_root_norm\" ]; do __rr_root_norm=${__rr_root_norm%/}; done")
    add("__rr_home_norm=$HOME")
    add("while [ \"$__rr_home_norm\" != \"/\" ] && [ \"${__rr_home_norm%/}\" != \"$__rr_home_norm\" ]; do __rr_home_norm=${__rr_home_norm%/}; done")
    add("__rr_emit root_resolved \"$(__rr_clean \"$__rr_root_norm\")\"")
    add("__rr_root_state=unknown")
    add("__rr_root_error=''")
    add("__rr_root_unsafe=0")
    add("if [ -z \"$__rr_root_norm\" ] || [ \"$__rr_root_norm\" = \"/\" ] || [ \"$__rr_root_norm\" = \"$__rr_home_norm\" ]; then __rr_root_unsafe=1; fi")
    add("if [ \"$__rr_root_unsafe\" = \"0\" ]; then")
    add("  case \"$__rr_home_norm/\" in")
    add("    \"$__rr_root_norm\"/?*) __rr_root_unsafe=1 ;;")
    add("  esac")
    add("fi")
    add("__rr_root_symlink=0")
    add("__rr_root_walk=$__rr_root_norm")
    add("while [ -n \"$__rr_root_walk\" ] && [ \"$__rr_root_walk\" != \"/\" ]; do")
    add("  if [ -L \"$__rr_root_walk\" ]; then __rr_root_symlink=1; break; fi")
    add("  __rr_root_next=${__rr_root_walk%/*}")
    add("  [ \"$__rr_root_next\" = \"$__rr_root_walk\" ] && break")
    add("  __rr_root_walk=$__rr_root_next")
    add("  [ -n \"$__rr_root_walk\" ] || __rr_root_walk=/")
    add("done")
    add("__rr_marker=\"$__rr_root_norm/.remote-run-root.json\"")
    add("if [ \"$__rr_root_unsafe\" = \"1\" ]; then")
    add("  __rr_root_state=invalid")
    add("  __rr_root_error='refusing unsafe remote root (cannot be /, remote $HOME, or an ancestor of $HOME)'")
    add("elif [ \"$__rr_root_symlink\" = \"1\" ]; then")
    add("  __rr_root_state=invalid; __rr_root_error='remote root path contains a symlink'")
    add("elif [ -L \"$__rr_marker\" ]; then")
    add("  __rr_root_state=invalid; __rr_root_error='invalid v2 ownership marker: symlink'")
    add("elif [ -e \"$__rr_marker\" ]; then")
    add("  if [ -f \"$__rr_marker\" ] && [ -O \"$__rr_marker\" ] && [ -s \"$__rr_marker\" ]; then")
    add("    __rr_marker_text=$(cat \"$__rr_marker\" 2>/dev/null)")
    add("    case \"$__rr_marker_text\" in")
    add('      *"schema_version"*2*"created_at"*|*"created_at"*"schema_version"*2*) __rr_root_state=ready ;;')
    add("      *) __rr_root_state=invalid; __rr_root_error='invalid v2 ownership marker: schema' ;;")
    add("    esac")
    add("  else")
    add("    __rr_root_state=invalid; __rr_root_error='invalid v2 ownership marker: not a regular user-owned file'")
    add("  fi")
    add("elif [ -e \"$__rr_root_norm\" ]; then")
    add("  if [ -d \"$__rr_root_norm\" ]; then")
    add("    if [ -n \"$(ls -A \"$__rr_root_norm\" 2>/dev/null)\" ]; then __rr_root_state=invalid; __rr_root_error='non-empty unmanaged remote root'; else __rr_root_state=pending; fi")
    add("  else __rr_root_state=invalid; __rr_root_error='configured root is not a directory'; fi")
    add("else")
    add("  __rr_root_state=pending")
    add("fi")
    add("if [ \"$__rr_root_state\" = \"pending\" ]; then")
    add("  __rr_anc=$__rr_root_norm")
    add("  while [ ! -e \"$__rr_anc\" ] && [ \"$__rr_anc\" != \"/\" ]; do")
    add("    __rr_anc_next=${__rr_anc%/*}")
    add("    [ \"$__rr_anc_next\" = \"$__rr_anc\" ] && break")
    add("    __rr_anc=$__rr_anc_next")
    add("    [ -n \"$__rr_anc\" ] || __rr_anc=/")
    add("  done")
    add("  if [ ! -d \"$__rr_anc\" ] || [ ! -w \"$__rr_anc\" ] || [ ! -x \"$__rr_anc\" ]; then")
    add("    __rr_root_state=invalid")
    add("    __rr_root_error=\"candidate root directory/parent $__rr_anc is not writable\"")
    add("  fi")
    add("fi")
    add("__rr_emit root_state \"$__rr_root_state\"")
    add("__rr_emit root_error \"$(__rr_clean \"$__rr_root_error\")\"")
    # check_cmds
    add("__rr_check_cmd() {")
    add("  __s=$1")
    add("  __kind=bare_name; __res=''; __ok=0; __reason=not_found_in_path")
    add("  case \"$__s\" in")
    add("    */*|~*)")
    add("      __kind=literal_path")
    add("      case \"$__s\" in ~*) __res=\"$HOME/${__s#\\~/}\" ;; *) __res=$__s ;; esac")
    add("      if [ -e \"$__res\" ]; then")
    add("        if [ -f \"$__res\" ]; then")
    add("          if [ -x \"$__res\" ]; then __ok=1; __reason=ok; else __reason=not_executable; fi")
    add("        else __reason=not_regular_file; fi")
    add("      else __reason=not_found; fi")
    add("      ;;")
    add("    *)")
    add("      __p=$(command -v \"$__s\" 2>/dev/null)")
    add("      case \"$__p\" in /*) __ok=1; __reason=ok; __res=$__p ;; *) __res=''; __ok=0; __reason=not_found_in_path ;; esac")
    add("      ;;")
    add("  esac")
    add("  printf 'RR\\tcmd\\t%s\\t%s\\t%s\\t%s\\t%s\\n' \"$(__rr_clean \"$__s\")\" \"$__ok\" \"$(__rr_clean \"$__res\")\" \"$__reason\" \"$__kind\"")
    add("}")
    for spec in check_cmds:
        if not isinstance(spec, str) or not spec or any(ord(c) < 32 for c in spec):
            raise ValueError(f"Invalid command probe {spec!r}")
        add(f"__rr_check_cmd {_shell_quote(spec)}")
    # check_paths
    add("__rr_check_path() {")
    add("  __inp=$1; __target=$2")
    add("  __ok=0; __exists=0; __kind=missing; __reason=missing; __nonempty=0")
    add("  if [ -L \"$__target\" ] && [ ! -e \"$__target\" ]; then")
    add("    __kind=broken_symlink; __reason=broken_symlink")
    add("  elif [ -e \"$__target\" ]; then")
    add("    __exists=1")
    add("    if [ -d \"$__target\" ]; then")
    add("      __kind=dir")
    add("      if [ -r \"$__target\" ] && [ -x \"$__target\" ]; then")
    add("        if [ -n \"$(ls -A \"$__target\" 2>/dev/null)\" ]; then __ok=1; __nonempty=1; __reason=ok; else __reason=empty_dir; fi")
    add("      else __reason=unreadable; fi")
    add("    elif [ -f \"$__target\" ]; then")
    add("      __kind=file")
    add("      if [ -r \"$__target\" ]; then __ok=1; __reason=ok; else __reason=unreadable; fi")
    add("    else __kind=other; __reason=not_file_or_dir; fi")
    add("  fi")
    add("  printf 'RR\\tpath\\t%s\\t%s\\t%s\\t%s\\t%s\\t%s\\n' \"$(__rr_clean \"$__inp\")\" \"$__ok\" \"$__exists\" \"$__kind\" \"$__reason\" \"$__nonempty\"")
    add("}")
    for item in check_paths:
        if isinstance(item, dict):
            label = str(item.get("input", ""))
            if item.get("error"):
                reason = str(item["error"])
                add("printf 'RR\\tpath\\t%s\\t0\\t0\\tmissing\\t%s\\t0\\n' " + _shell_quote(label) + " " + _shell_quote(reason))
                continue
            resolved = str(item.get("resolved") or item.get("path") or "")
            if not resolved:
                add("printf 'RR\\tpath\\t%s\\t0\\t0\\tmissing\\tmissing\\t0\\n' " + _shell_quote(label))
                continue
            add(f"__rr_check_path {_shell_quote(label)} {_remote_path_expr(resolved)}")
        elif isinstance(item, str):
            validate_check_path_spec(item)
            if item.startswith("shared:") or item.startswith("workspace:"):
                add("printf 'RR\\tpath\\t%s\\t0\\t0\\tmissing\\tmanaged_workspace_unavailable\\t0\\n' " + _shell_quote(item))
            elif item.startswith("env:"):
                add("printf 'RR\\tpath\\t%s\\t0\\t0\\tmissing\\tenv_unresolved\\t0\\n' " + _shell_quote(item))
            else:
                add(f"__rr_check_path {_shell_quote(item)} {_remote_path_expr(item)}")
        else:
            raise ValueError(f"Invalid check_path entry: {item!r}")
    add("__rr_emit end 1")
    return ("\n".join(lines) + "\n").encode("utf-8", "surrogateescape")


def _parse_int(value: str, default: int = 0) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def _parse_float(value: str, default: float = 0.0) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def _parse_probe_output(stdout_text: str) -> dict:
    records: list[tuple[str, list[str]]] = []
    keyvals: dict[str, str] = {}
    fs_lines: list[str] = []
    cmd_rows: list[dict] = []
    path_rows: list[dict] = []
    seen_begin = False
    seen_end = False
    for line in stdout_text.splitlines():
        if not line.startswith("RR\t"):
            continue
        parts = line.split("\t")
        tag = parts[1] if len(parts) > 1 else ""
        if tag == "begin":
            seen_begin = True
        elif tag == "end":
            seen_end = True
        elif tag == "fs":
            if len(parts) > 2:
                fs_lines.append(parts[2])
        elif tag == "cmd" and len(parts) >= 7:
            cmd_rows.append({
                "input": parts[2],
                "ok": parts[3] == "1",
                "resolved": parts[4] or None,
                "reason": parts[5],
                "kind": parts[6],
            })
        elif tag == "path" and len(parts) >= 8:
            row = {
                "input": parts[2],
                "ok": parts[3] == "1",
                "exists": parts[4] == "1",
                "kind": parts[5],
                "reason": parts[6],
                "non_empty": parts[7] == "1",
            }
            if row["kind"] == "dir":
                row["non_empty"] = parts[7] == "1"
            else:
                row.pop("non_empty", None)
            path_rows.append(row)
        else:
            if len(parts) >= 3:
                keyvals[tag] = parts[2]
    return {
        "complete": seen_begin and seen_end,
        "keyvals": keyvals,
        "fs_lines": fs_lines,
        "cmd_rows": cmd_rows,
        "path_rows": path_rows,
    }


def _filesystems_from_df(lines: list[str], *, is_wsl: bool = False) -> list[dict]:
    seen: set[str] = set()
    out: list[dict] = []
    for line in lines:
        parts = line.split()
        if len(parts) < 6 or parts[0] == "Filesystem":
            continue
        device, blocks, used, avail, capacity = parts[:5]
        mount = " ".join(parts[5:])
        if mount.startswith(("/proc", "/sys", "/dev", "/run", "/snap")):
            continue
        if mount in seen:
            continue
        seen.add(mount)
        total_blocks = _parse_int(blocks)
        free_blocks = _parse_int(avail)
        if total_blocks <= 0:
            continue
        out.append({
            "mount": mount,
            "fstype": "",
            "device": device,
            "total_gib": round(total_blocks / (1024.0 * 1024.0), 1),
            "free_gib": round(free_blocks / (1024.0 * 1024.0), 1),
            "is_wsl_drvfs": bool(is_wsl and mount.startswith("/mnt/")),
        })
    out.sort(key=lambda x: (-x["free_gib"], x["mount"]))
    return out[:16]


def _build_posix_capabilities(parsed: dict, root_cfg: str) -> dict:
    kv = parsed["keyvals"]
    uname_s = kv.get("uname_s", "")
    uname_l = uname_s.lower()
    is_wsl = kv.get("is_wsl", "0") == "1"
    if any(uname_l.startswith(p) for p in ("mingw", "msys", "cygwin")):
        os_family = "windows"
    elif uname_s == "Darwin" or uname_l == "darwin":
        os_family = "darwin"
    elif uname_s == "Linux" or uname_l == "linux":
        os_family = "wsl2" if is_wsl else "linux"
    else:
        os_family = "unknown"
    platform = "windows" if os_family == "windows" else "posix"
    os_name = kv.get("os_name", "") or (f"{uname_s} {kv.get('uname_r', '')}".strip() if uname_s else "")
    raw_tools = {
        "sh": kv.get("tool.sh") or None,
        "bash": kv.get("tool.bash") or None,
        "tmux": kv.get("tool.tmux") or None,
        "rsync": kv.get("tool.rsync") or None,
        "python3": kv.get("tool.python3") or None,
        "env": kv.get("tool.env") or None,
        "wc": kv.get("tool.wc") or None,
        "timeout": kv.get("tool.timeout") or None,
        "nvidia_smi": kv.get("tool.nvidia-smi") or None,
    }
    env0_ok = kv.get("env0", "unsupported") == "ok"
    tools = {
        **raw_tools,
        "env0": env0_ok,
        "env -0": env0_ok,
        "nvidia-smi": raw_tools.get("nvidia_smi"),
    }
    py_ver = kv.get("python_version", "")
    py_tuple: tuple[int, ...] = ()
    if py_ver:
        try:
            py_tuple = tuple(int(x) for x in py_ver.split(".")[:2])
        except ValueError:
            py_tuple = ()
    worker_ok = bool(py_ver) and py_tuple >= (3, 11)
    shell_ready = platform == "posix" and parsed["complete"]
    missing_managed = [t for t in ("bash", "tmux", "rsync") if not raw_tools.get(t)]
    if not worker_ok:
        missing_managed.append("python3>=3.11")
    managed_ready = bool(shell_ready and not missing_managed)
    cpu_count = _parse_int(kv.get("cpu_count", "0")) or None
    loadavg_raw = kv.get("loadavg", "").strip()
    loadavg: list[float] = []
    for tok in loadavg_raw.replace("{", " ").replace("}", " ").split():
        try:
            loadavg.append(float(tok))
        except ValueError:
            pass
        if len(loadavg) >= 3:
            break
    mem_total_kb = _parse_int(kv.get("mem_total_kb", "0"))
    mem_avail_kb = _parse_int(kv.get("mem_avail_kb", "0"))
    if uname_s == "Darwin" and mem_total_kb > 0:
        # hw.memsize is bytes on Darwin
        mem_total_kb = mem_total_kb // 1024
    ram_total_gib = round(mem_total_kb / (1024.0 * 1024.0), 1) if mem_total_kb > 0 else None
    ram_available_gib = round(mem_avail_kb / (1024.0 * 1024.0), 1) if mem_avail_kb > 0 else None
    resources = {
        "cpu_count": cpu_count,
        "loadavg": loadavg,
        "ram_total_gib": ram_total_gib,
        "ram_available_gib": ram_available_gib,
        "filesystems": _filesystems_from_df(parsed["fs_lines"], is_wsl=is_wsl),
    }
    root_resolved = kv.get("root_resolved", root_cfg)
    root_state = kv.get("root_state", "unknown")
    root_error = kv.get("root_error", "")
    notes: list[str] = []
    if platform == "posix" and not managed_ready:
        if missing_managed:
            notes.append("shell-only POSIX host: missing managed tooling: " + ", ".join(missing_managed))
    if os_family == "wsl2":
        notes.append("WSL2 detected")
    caps = {
        "platform": platform,
        "os_family": os_family,
        "os_name": os_name,
        "arch": kv.get("arch", ""),
        "hostname": kv.get("hostname", ""),
        "user": kv.get("user", ""),
        "home": kv.get("home", ""),
        "shell_ready": shell_ready,
        "managed_ready": managed_ready,
        "worker_ok": worker_ok,
        "tools": tools,
        "missing_managed_tools": missing_managed,
        "python_version": py_ver,
        "resources": resources,
        "root_state": root_state,
        "root_error": root_error,
        "root_resolved": _json_safe_text(root_resolved),
        "root_cfg": root_cfg,
        "root_validation": "shell_advisory",
        "complete": bool(parsed["complete"]),
        "truncated": False,
        "notes": notes,
        "default_shell_hint": "gitbash" if os_family == "windows" else "",
    }
    if parsed["cmd_rows"]:
        caps["commands"] = parsed["cmd_rows"]
        caps["failed_commands"] = [r["input"] for r in parsed["cmd_rows"] if not r["ok"]]
    if parsed["path_rows"]:
        caps["path_checks"] = parsed["path_rows"]
        caps["missing_paths"] = [r["input"] for r in parsed["path_rows"] if not r["ok"]]
    if platform == "windows":
        caps["shell_ready"] = False
        caps["managed_ready"] = False
        caps["windows"] = {
            "os_env": "",
            "ver": f"{uname_s} {kv.get('uname_r', '')}".strip(),
            "powershell_version": None,
            "pwsh_version": None,
            "default_shell_hint": "gitbash",
            "source": "posix-msys",
            "uname": uname_s,
        }
        caps["notes"] = ["Windows (MSYS/MINGW/CYGWIN) host detected; Phase 2 support pending"]
    return caps


def _ps_encoded(script: str) -> str:
    return base64.b64encode(script.encode("utf-16-le")).decode("ascii")


def _extract_version(text: str) -> str | None:
    for token in text.replace("\r", " ").replace("\n", " ").split():
        m = re.search(r"\b(\d+\.\d+(?:\.\d+)*)\b", token)
        if m:
            return m.group(1)
    m = re.search(r"\b(\d+\.\d+(?:\.\d+)*)\b", text)
    return m.group(1) if m else None


def _registry_default_shell(text: str) -> str | None:
    value = None
    for line in text.splitlines():
        if "defaultshell" not in line.lower():
            continue
        m = re.search(r"(?i)defaultshell\s+reg_\w+\s+(.+?)\s*$", line)
        if m:
            value = m.group(1).strip().strip('"')
        else:
            tokens = line.split()
            if tokens:
                value = tokens[-1].strip('"')
        break
    if not value:
        return None
    low = value.lower()
    if "pwsh" in low:
        return "pwsh"
    if "powershell" in low:
        return "powershell"
    if "cmd.exe" in low or low.endswith("\\cmd") or low.endswith("/cmd"):
        return "cmd"
    if any(token in low for token in ("git", "bash", "msys", "cygwin")):
        return "gitbash"
    return None


def _probe_windows(host_cfg: dict, timeout: float) -> dict:
    deadline = time.monotonic() + float(timeout)
    ps_b64 = _ps_encoded("$PSVersionTable.PSVersion.ToString()")
    specs = [
        ("default_os_env", "echo %OS%"),
        ("os_env", "cmd /c echo %OS%"),
        ("ver", "cmd /c ver"),
        ("default_shell_reg", r"reg query HKLM\SOFTWARE\OpenSSH /v DefaultShell"),
        ("powershell", f"powershell -NoProfile -NonInteractive -EncodedCommand {ps_b64}"),
        ("pwsh", f"pwsh -NoProfile -NonInteractive -EncodedCommand {ps_b64}"),
    ]
    outputs: dict[str, str] = {}
    rcs: dict[str, int | None] = {}
    timed_out = False
    for key, command in specs:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            timed_out = True
            break
        try:
            res = ssh_run_stream(
                host_cfg,
                command,
                timeout_sec=remaining,
                max_output_bytes=4096,
                control_mode="reuse",
            )
        except OSError:
            timed_out = timed_out or (deadline - time.monotonic() <= 0)
            break
        rcs[key] = res.get("returncode")
        outputs[key] = (_decode_stdout(res) + "\n" + _decode_stderr(res)).strip()
        if res.get("timed_out"):
            timed_out = True
            break
    default_os_env = outputs.get("default_os_env", "")
    os_env = outputs.get("os_env", "")
    ver = outputs.get("ver", "")
    reg_out = outputs.get("default_shell_reg", "")
    ps_rc = rcs.get("powershell")
    pwsh_rc = rcs.get("pwsh")
    ps_ver = _extract_version(outputs.get("powershell", "")) if (ps_rc is None or ps_rc == 0) else None
    pwsh_ver = _extract_version(outputs.get("pwsh", "")) if (pwsh_rc is None or pwsh_rc == 0) else None
    registry_hint = _registry_default_shell(reg_out)
    if registry_hint:
        hint = registry_hint
    elif "windows_nt" in default_os_env.lower():
        hint = "cmd"
    else:
        hint = "unknown"
    windows_marker = (
        "windows_nt" in os_env.lower()
        or "windows_nt" in default_os_env.lower()
        or "microsoft windows" in ver.lower()
        or bool(ps_ver)
        or bool(pwsh_ver)
    )
    platform = "windows" if windows_marker else "unknown"
    available_shells = {
        "powershell_version": ps_ver,
        "pwsh_version": pwsh_ver,
    }
    windows = {
        "os_env": os_env,
        "default_os_env": default_os_env,
        "ver": ver,
        "default_shell_registry": reg_out,
        "powershell_version": ps_ver,
        "pwsh_version": pwsh_ver,
        "available_shells": available_shells,
        "default_shell_hint": hint,
        "source": "stage2",
        "returncodes": rcs,
    }
    return {
        "platform": platform,
        "os_family": "windows" if platform == "windows" else "unknown",
        "windows": windows,
        "available_shells": available_shells,
        "default_shell_hint": hint,
        "detected": platform == "windows",
        "timed_out": timed_out,
    }


def _windows_capabilities(win: dict) -> dict:
    windows = win.get("windows", {})
    hint = win.get("default_shell_hint", windows.get("default_shell_hint", "unknown"))
    available_shells = win.get(
        "available_shells",
        windows.get("available_shells", {
            "powershell_version": windows.get("powershell_version"),
            "pwsh_version": windows.get("pwsh_version"),
        }),
    )
    return {
        "platform": "windows",
        "os_family": "windows",
        "os_name": windows.get("ver") or windows.get("os_env") or "Windows",
        "arch": "",
        "hostname": "",
        "user": "",
        "home": "",
        "shell_ready": False,
        "managed_ready": False,
        "worker_ok": False,
        "tools": {
            "sh": None, "bash": None, "tmux": None, "rsync": None, "python3": None,
            "env": None, "wc": None, "timeout": None, "nvidia_smi": None, "env0": False,
            "env -0": False, "nvidia-smi": None,
        },
        "missing_managed_tools": ["bash", "tmux", "rsync", "python3>=3.11"],
        "python_version": "",
        "resources": {},
        "root_state": "unknown",
        "root_error": "",
        "root_resolved": "",
        "root_cfg": "",
        "root_validation": "shell_advisory",
        "complete": False,
        "truncated": False,
        "notes": [
            "Windows host detected (Phase 2 planned); direct shell and managed worker are unsupported",
            f"default_shell_hint={hint}",
        ],
        "default_shell_hint": hint,
        "available_shells": available_shells,
        "windows": windows,
    }


def _empty_tools() -> dict:
    return {
        "sh": None, "bash": None, "tmux": None, "rsync": None, "python3": None,
        "env": None, "wc": None, "timeout": None, "nvidia_smi": None, "env0": False,
        "env -0": False, "nvidia-smi": None,
    }


def _probe_incomplete_capabilities(root_cfg: str, *, truncated: bool, notes: list[str], error: str = "") -> dict:
    caps = {
        "platform": "unknown",
        "os_family": "unknown",
        "os_name": "",
        "arch": "",
        "hostname": "",
        "user": "",
        "home": "",
        "shell_ready": False,
        "managed_ready": False,
        "worker_ok": False,
        "complete": False,
        "truncated": truncated,
        "tools": _empty_tools(),
        "missing_managed_tools": ["bash", "tmux", "rsync", "python3>=3.11"],
        "python_version": "",
        "resources": {},
        "root_state": "unknown",
        "root_error": "",
        "root_resolved": _json_safe_text(root_cfg),
        "root_cfg": root_cfg,
        "root_validation": "shell_advisory",
        "notes": notes,
        "default_shell_hint": "unknown",
        "windows": {},
    }
    if error:
        caps["error"] = error
    return caps


def probe_host_capabilities(
    host_cfg: dict,
    *,
    root_cfg: str,
    paths: list[str] | tuple[str, ...] = (),
    timeout: float = 15.0,
    check_cmds: list[str] | tuple[str, ...] = (),
    check_paths: list | tuple = (),
) -> dict:
    if (
        isinstance(timeout, bool) or not isinstance(timeout, (int, float))
        or not math.isfinite(timeout) or timeout <= 0
    ):
        raise ValueError("timeout must be a finite positive number of seconds")
    deadline = time.monotonic() + float(timeout)
    norm_paths = [validate_path_entry(p, "host.path", allow_relative=False) for p in paths]
    script = _build_probe_script(root_cfg, norm_paths, check_cmds, check_paths)
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError(f"shell capability probe timed out after {timeout:g}s")
    res = ssh_run_stream(
        host_cfg,
        SHELL_COMMAND_SH,
        stdin_bytes=script,
        timeout_sec=remaining,
        max_output_bytes=262144,
        control_mode="reuse",
    )
    if res.get("timed_out"):
        raise TimeoutError(f"shell capability probe timed out after {timeout:g}s")
    if res.get("stdout_truncated"):
        return _probe_incomplete_capabilities(
            root_cfg,
            truncated=True,
            error="probe_output_truncated",
            notes=["probe output was truncated beyond 262144 bytes; checks incomplete (probe_output_truncated)"],
        )
    stdout_text = _decode_stdout(res)
    parsed = _parse_probe_output(stdout_text)
    rc = res.get("returncode")
    if parsed["complete"]:
        return _build_posix_capabilities(parsed, root_cfg)
    stderr_text = _decode_stderr(res).strip()
    if rc == 255:
        try:
            hint = transport._ssh_auth_hint(res.get("argv") or ["ssh"], 255, stderr_text)
        except Exception:
            hint = ""
        raise RuntimeError(f"ssh exited 255: {stderr_text[-1500:]}{hint}")
    # Stage 2: Windows read-only detection (command-level failure, not transport).
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError(f"shell capability probe timed out after {timeout:g}s")
    win = _probe_windows(host_cfg, timeout=remaining)
    if win.get("detected"):
        caps = _windows_capabilities(win)
        caps["root_cfg"] = root_cfg
        return caps
    if win.get("timed_out") or deadline - time.monotonic() <= 0:
        raise TimeoutError(f"shell capability probe timed out after {timeout:g}s")
    return _probe_incomplete_capabilities(
        root_cfg,
        truncated=False,
        notes=["shell capability probe failed" + (f": {stderr_text[-300:]}" if stderr_text else f" (exit {rc})")],
    )


def shell_doctor_host(
    host_cfg: dict,
    *,
    root_cfg: str | None = None,
    paths: list[str] | tuple[str, ...] | None = None,
    check_cmds: list[str] | tuple[str, ...] = (),
    check_paths: list | tuple = (),
    timeout: float = 15.0,
) -> dict:
    root_val = root_cfg if root_cfg is not None else host_cfg.get("root", "~/.local/share/remote-run-v2")
    path_list = list(host_cfg.get("path", [])) if paths is None else list(paths)
    caps = probe_host_capabilities(
        host_cfg,
        root_cfg=root_val,
        paths=path_list,
        timeout=timeout,
        check_cmds=check_cmds,
        check_paths=check_paths,
    )
    platform = caps.get("platform", "unknown")
    if platform == "windows":
        return {
            "status": "windows_detected",
            "platform": "windows",
            "shell_ready": False,
            "managed_ready": False,
            "capabilities": caps,
            "root_validation": caps.get("root_validation", "shell_advisory"),
            "available_shells": caps.get("available_shells", {}),
            "missing_managed_tools": list(caps.get("missing_managed_tools", [])),
            "notes": list(caps.get("notes", [])),
            "windows": caps.get("windows", {}),
            "default_shell_hint": caps.get("default_shell_hint", "unknown"),
            "resources": caps.get("resources", {}),
            "host": host_cfg.get("name", ""),
            "_exec_failed": True,
        }
    failed_cmds = list(caps.get("failed_commands", []))
    missing_paths = list(caps.get("missing_paths", []))
    ok = bool(caps.get("shell_ready")) and not failed_cmds and not missing_paths
    shell_policy = host_cfg.get("shell", "auto")
    tools = caps.get("tools", {})
    doctor_shell = "bash" if (shell_policy != "sh" and tools.get("bash")) else "sh"
    result = {
        "status": "shell_ready" if ok else "checks_failed",
        "platform": platform,
        "shell": doctor_shell,
        "shell_policy": shell_policy,
        "probe_shell": "sh",
        "shell_ready": bool(caps.get("shell_ready")),
        "managed_ready": bool(caps.get("managed_ready")),
        "capabilities": caps,
        "missing_managed_tools": list(caps.get("missing_managed_tools", [])),
        "resources": caps.get("resources", {}),
        "tools": tools,
        "notes": list(caps.get("notes", [])),
        "host": host_cfg.get("name", ""),
        "root": caps.get("root_resolved", root_val),
        "root_state": caps.get("root_state", "unknown"),
        "root_validation": caps.get("root_validation", "shell_advisory"),
    }
    if caps.get("truncated"):
        result["truncated"] = True
        result["complete"] = False
        if caps.get("error"):
            result["error"] = caps["error"]
    if "commands" in caps:
        result["commands"] = caps["commands"]
        result["failed_commands"] = failed_cmds
    if "path_checks" in caps:
        result["path_checks"] = caps["path_checks"]
        result["missing_paths"] = missing_paths
    if not ok:
        result["_exec_failed"] = True
    return result
