"""Streaming fd-9 shell protocol parser and safe output decoding helpers."""
from __future__ import annotations

import json

MAX_ENV_CAPTURE_BYTES = 131072
SHELL_COMMAND_BASH = "bash --noprofile --norc"
SHELL_COMMAND_SH = "/bin/sh"


def _json_safe_text(value: str) -> str:
    """Return a UTF-8 clean display string without lone surrogate code points."""
    if any(0xD800 <= ord(ch) <= 0xDFFF for ch in value):
        return value.encode("utf-8", "surrogateescape").decode("utf-8", "replace")
    return value


class ShellProtocolParser:
    """Streaming parser for the fd 9 PRE/BASELINE/END trailer protocol."""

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
        if self.state in ("user", "pre"):
            tail = self._marker_buf
            self._marker_buf = b""
            return tail
        self.protocol_tail_incomplete = True
        self._marker_buf = b""
        return b""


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


def _transport_error_message(res: dict, parser: ShellProtocolParser) -> str:
    stderr_text = _decode_stderr(res).strip()
    if stderr_text:
        return stderr_text[-1500:]
    if parser.protocol_error:
        return parser.protocol_error
    if parser.protocol_tail_incomplete:
        return f"incomplete protocol trailer before EOF (ssh exited {res.get('returncode')})"
    return f"ssh exited {res.get('returncode')}"
