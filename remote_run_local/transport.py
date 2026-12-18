"""Component 1: OpenSSH transport, ControlMaster multiplexing, auth diagnostics, and worker RPC."""
from __future__ import annotations

from contextlib import contextmanager, suppress
import base64
from collections import deque
import functools
import hashlib
import json
import math
import os
from pathlib import Path
import select
import selectors
import shlex
import signal
import socket
import stat
import subprocess
import tempfile
import threading
import time
import zlib

from remote_run_local.core import CONTROL_REPLY, PROTOCOL_VERSION, parse_reply, private_directory, reply_line

CACHE_MISS_PREFIX = "__REMOTE_RUN_CACHE_MISS__:"

SSH_BASE = [
    "ssh", "-T", "-o", "BatchMode=yes", "-o", "ConnectTimeout=7",
    "-o", "ConnectionAttempts=1", "-o", "ForwardAgent=no", "-o", "ClearAllForwardings=yes",
    "-o", "StrictHostKeyChecking=yes", "-o", "UpdateHostKeys=no",
    "-o", "ServerAliveInterval=15", "-o", "ServerAliveCountMax=2",
]


def local_cache_dir(name: str) -> Path:
    raw = os.environ.get("XDG_CACHE_HOME", "")
    base = Path(raw).resolve() if (raw and os.path.isabs(raw)) else (Path.home().resolve() / ".cache")
    return base / "remote-run" / name


def local_state_dir(name: str) -> Path:
    raw = os.environ.get("XDG_STATE_HOME", "")
    base = Path(raw).resolve() if (raw and os.path.isabs(raw)) else (Path.home().resolve() / ".local" / "state")
    return base / "remote-run" / name


def _existing_private_ctl_dir(ctl_dir: Path) -> bool:
    """Strictly read-only check that an existing SSH control directory is owned cleanly."""
    try:
        st = ctl_dir.lstat()
    except OSError:
        return False
    return stat.S_ISDIR(st.st_mode) and st.st_uid == os.geteuid() and not (st.st_mode & 0o022)


def _escaped_ctl_path(ctl_dir: Path) -> str | None:
    if len(os.fsencode(ctl_dir)) + 61 >= 104:
        return None
    ctl_path = str(ctl_dir).replace("%", "%%").replace("\\", "\\\\").replace('"', '\\"')
    return f'"{ctl_path}/cm-%C"'


def build_ssh_argv(
    host: dict,
    *,
    allow_control_create: bool | None = None,
    control_mode: str = "auto",
) -> list[str]:
    if allow_control_create is not None:
        control_mode = "auto" if allow_control_create else "none"
    if control_mode not in ("auto", "reuse", "none"):
        raise ValueError(f"Invalid control_mode: {control_mode!r}")
    argv = list(SSH_BASE)
    used_control = False
    ssh_mux = host.get("ssh_mux", "managed")
    if ssh_mux not in ("managed", "config", "off"):
        raise ValueError(f"Invalid host ssh_mux: {ssh_mux!r}")
    if os.environ.get("REMOTE_RUN_SSH_CONTROL", "1") == "0" or ssh_mux == "off":
        argv.extend(["-o", "ControlMaster=no", "-o", "ControlPath=none"])
        used_control = True
    elif ssh_mux == "config":
        # Honor the user's ~/.ssh/config completely (2FA/HPC user-managed ControlMaster).
        used_control = True
    elif control_mode != "none":
        ctl_dir = local_cache_dir("ssh")
        ctl_spec = _escaped_ctl_path(ctl_dir)
        if ctl_spec is not None:
            if control_mode == "auto":
                private_directory(ctl_dir)
                argv.extend([
                    "-o", "ControlMaster=auto",
                    "-o", "ControlPersist=60",
                    "-o", f"ControlPath={ctl_spec}",
                ])
                used_control = True
            elif _existing_private_ctl_dir(ctl_dir):
                # Read-only callers may reuse an existing healthy ControlMaster without creating dirs/masters.
                argv.extend([
                    "-o", "ControlMaster=no",
                    "-o", f"ControlPath={ctl_spec}",
                ])
                used_control = True
    if not used_control:
        argv.extend(["-o", "ControlMaster=no", "-o", "ControlPath=none"])
    if host.get("port"):
        argv.extend(["-p", str(int(host["port"]))])
    return argv


def evict_ssh_control(host: dict) -> bool:
    """Best-effort eviction of a potentially stale SSH ControlMaster socket for this host."""
    if host.get("ssh_mux", "managed") != "managed":
        return False
    if os.environ.get("REMOTE_RUN_SSH_CONTROL", "1") == "0":
        return False
    target = host.get("ssh")
    if not isinstance(target, str) or not target:
        return False
    ctl_dir = local_cache_dir("ssh")
    if not _existing_private_ctl_dir(ctl_dir):
        return False
    ctl_spec = _escaped_ctl_path(ctl_dir)
    if ctl_spec is None:
        return False
    argv = [
        "ssh", "-T", "-o", "BatchMode=yes",
        "-o", "ControlMaster=no", "-o", f"ControlPath={ctl_spec}",
    ]
    if host.get("port"):
        argv.extend(["-p", str(int(host["port"]))])
    argv.extend(["-O", "exit", target])
    try:
        proc = subprocess.run(argv, capture_output=True, timeout=2, check=False)
        return proc.returncode == 0
    except (OSError, subprocess.TimeoutExpired):
        return False


def _unix_socket_connectable(sock_path: str) -> bool:
    try:
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as s:
            s.settimeout(0.5)
            s.connect(sock_path)
        return True
    except OSError:
        return False


def _ssh_auth_hint(argv: list[str], returncode: int, detail: str) -> str:
    if not argv or Path(argv[0]).name != "ssh" or returncode != 255:
        return ""
    lower = detail.lower()
    if "permission denied" not in lower or "publickey" not in lower:
        return ""
    mux_hint = (
        ' If this host uses 2FA/HPC login, set ssh_mux = "config" in hosts.toml and '
        "pre-establish your own ControlMaster (for example `ssh -M -S ... -fN <target>`), "
        "then let OpenSSH reuse it from ~/.ssh/config."
    )
    sock = os.environ.get("SSH_AUTH_SOCK", "")
    if not sock:
        return (
            " [Hint: SSH_AUTH_SOCK is unset in this process. If running via an MCP client such as Codex, "
            "add `env_vars = [\"SSH_AUTH_SOCK\"]` to `[mcp_servers.remote-run]` in ~/.codex/config.toml, "
            "or configure an unencrypted IdentityFile in ~/.ssh/config." + mux_hint + "]"
        )
    if not os.path.exists(sock) or not _unix_socket_connectable(sock):
        return (
            " [Hint: SSH_AUTH_SOCK points to a missing or unreachable socket. Refresh your ssh-agent or "
            "configure IdentityFile in ~/.ssh/config." + mux_hint + "]"
        )
    return f" [Hint:{mux_hint}]"


def run_local(
    argv: list[str],
    *,
    cwd: Path | None = None,
    env: dict[str, str] | None = None,
    stdin: str | bytes | None = None,
    timeout: float = 30,
    trim: bool = True,
    lease=None,
) -> str:
    text_mode = not isinstance(stdin, bytes)
    if lease is None:
        with subprocess.Popen(
            argv, cwd=cwd, env=env, text=text_mode,
            stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            stdin=subprocess.PIPE if stdin is not None else subprocess.DEVNULL,
        ) as proc:
            try:
                out, errors = proc.communicate(input=stdin, timeout=timeout)
            except BrokenPipeError:
                out, errors = proc.communicate(timeout=timeout)
            except subprocess.TimeoutExpired:
                proc.kill()
                try:
                    proc.communicate(timeout=2)
                except subprocess.TimeoutExpired:
                    for pipe in (proc.stdin, proc.stdout, proc.stderr):
                        if pipe is not None:
                            with suppress(OSError):
                                pipe.close()
                    with suppress(subprocess.TimeoutExpired):
                        proc.wait(timeout=2)
                raise
            finally:
                if proc.poll() is None:
                    proc.kill()
                    for pipe in (proc.stdin, proc.stdout, proc.stderr):
                        if pipe is not None:
                            with suppress(OSError):
                                pipe.close()
                    with suppress(subprocess.TimeoutExpired):
                        proc.wait(timeout=2)
            completed = subprocess.CompletedProcess(argv, proc.returncode, out, errors)
    else:
        lease()
        deadline = None if timeout is None else (time.monotonic() + timeout)
        with subprocess.Popen(
            argv, cwd=cwd, env=env, text=text_mode,
            stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            stdin=subprocess.PIPE if stdin is not None else subprocess.DEVNULL,
        ) as proc:
            try:
                while True:
                    lease()
                    step_timeout = 0.2
                    if deadline is not None:
                        remaining = deadline - time.monotonic()
                        if remaining <= 0:
                            raise subprocess.TimeoutExpired(argv, timeout)
                        step_timeout = min(remaining, 0.2)
                    try:
                        out, errors = proc.communicate(input=stdin, timeout=step_timeout)
                        break
                    except BrokenPipeError:
                        stdin = None
                        rem = None if deadline is None else max(0.1, deadline - time.monotonic())
                        out, errors = proc.communicate(timeout=rem)
                        break
                    except subprocess.TimeoutExpired:
                        stdin = None
                lease()
            finally:
                if proc.poll() is None:
                    proc.kill()
                    for pipe in (proc.stdin, proc.stdout, proc.stderr):
                        if pipe is not None:
                            with suppress(OSError):
                                pipe.close()
                    with suppress(subprocess.TimeoutExpired):
                        proc.wait(timeout=2)
            completed = subprocess.CompletedProcess(argv, proc.returncode, out, errors)
    if completed.returncode:
        err_s = completed.stderr if isinstance(completed.stderr, str) else completed.stderr.decode(errors="replace")
        out_s = completed.stdout if isinstance(completed.stdout, str) else completed.stdout.decode(errors="replace")
        detail = err_s.strip() or out_s.strip()
        hint = _ssh_auth_hint(argv, completed.returncode, detail)
        raise RuntimeError(f"{argv[0]} exited {completed.returncode}: {detail[-1500:]}{hint}")
    out_text = completed.stdout if isinstance(completed.stdout, str) else completed.stdout.decode(errors="replace")
    return out_text.strip() if trim else out_text


def _elision_marker(omitted: int) -> bytes:
    return f"\n... [remote-run: omitted {omitted} bytes] ...\n".encode("ascii")


def _utf8_head_trim(data: bytes) -> bytes:
    """Drop a trailing incomplete UTF-8 sequence so middle elision never splits a code point."""
    n = len(data)
    if not n:
        return data
    i = n
    while i > 0 and n - i < 3 and (data[i - 1] & 0xC0) == 0x80:
        i -= 1
    if i == 0:
        return data
    lead = data[i - 1]
    if lead < 0x80:
        return data
    if 0xC0 <= lead < 0xE0:
        need = 2
    elif 0xE0 <= lead < 0xF0:
        need = 3
    elif 0xF0 <= lead < 0xF8:
        need = 4
    else:
        return data
    if n - (i - 1) < need:
        return data[:i - 1]
    return data


def _utf8_tail_trim(data: bytes) -> bytes:
    """Drop leading orphan continuation bytes left at the start of an elided tail."""
    i = 0
    n = len(data)
    while i < n and i < 3 and (data[i] & 0xC0) == 0x80:
        i += 1
    return data[i:]


class _BoundedStream:
    """Head+tail byte collector with exact byte totals and bounded memory."""

    def __init__(self, max_bytes: int) -> None:
        self.max = max_bytes
        self.head_cap = max_bytes // 2
        self.tail_cap = max_bytes - self.head_cap
        self.head = bytearray()
        self.tail: deque[bytes] = deque()
        self.tail_bytes = 0
        self.total = 0

    def feed(self, data: bytes) -> None:
        if not data:
            return
        self.total += len(data)
        if len(self.head) < self.head_cap:
            take = self.head_cap - len(self.head)
            self.head.extend(data[:take])
            data = data[take:]
        if not data:
            return
        if len(data) >= self.tail_cap:
            self.tail.clear()
            self.tail.append(bytes(data[-self.tail_cap:]))
            self.tail_bytes = self.tail_cap
            return
        self.tail.append(bytes(data))
        self.tail_bytes += len(data)
        while self.tail_bytes > self.tail_cap:
            excess = self.tail_bytes - self.tail_cap
            first = self.tail[0]
            if len(first) <= excess:
                self.tail.popleft()
                self.tail_bytes -= len(first)
            else:
                self.tail[0] = first[excess:]
                self.tail_bytes -= excess

    def render(self) -> tuple[bytes, int, bool]:
        tail = b"".join(self.tail)
        if self.total <= self.max:
            return bytes(self.head) + tail, 0, False
        head_b = _utf8_head_trim(bytes(self.head))
        tail_b = _utf8_tail_trim(tail)
        omitted = max(0, self.total - len(head_b) - len(tail_b))
        marker = _elision_marker(omitted)
        while len(head_b) + len(marker) + len(tail_b) > self.max and head_b:
            over = len(head_b) + len(marker) + len(tail_b) - self.max
            cut = min(over, len(head_b))
            head_b = _utf8_head_trim(head_b[:len(head_b) - cut])
            omitted = max(0, self.total - len(head_b) - len(tail_b))
            marker = _elision_marker(omitted)
        while len(head_b) + len(marker) + len(tail_b) > self.max and tail_b:
            over = len(head_b) + len(marker) + len(tail_b) - self.max
            tail_b = _utf8_tail_trim(tail_b[min(over, len(tail_b)):])
            omitted = max(0, self.total - len(head_b) - len(tail_b))
            marker = _elision_marker(omitted)
        return head_b + marker + tail_b, omitted, True


def _terminate_process_group(proc: subprocess.Popen, *, grace: float = 0.25) -> None:
    """Kill the local SSH client process group only while the child is unreaped.

    This targets the local ``ssh`` process group (and any local proxy children); it does
    not reach remote process groups. Once ``proc.poll()`` reports exit the PID has been
    reaped and may be recycled, so signals are never sent after that point.
    """
    if proc.poll() is None:
        with suppress(ProcessLookupError, PermissionError, OSError):
            os.killpg(proc.pid, signal.SIGTERM)
        deadline = time.monotonic() + grace
        while proc.poll() is None and time.monotonic() < deadline:
            time.sleep(0.02)
    if proc.poll() is None:
        with suppress(ProcessLookupError, PermissionError, OSError):
            os.killpg(proc.pid, signal.SIGKILL)
    with suppress(subprocess.TimeoutExpired):
        proc.wait(timeout=1.0)


def _validate_stream_args(remote_command: object, stdin_bytes: object, timeout_sec: object, max_output_bytes: object) -> None:
    if not isinstance(remote_command, str) or not remote_command or any(ord(c) < 32 for c in remote_command):
        raise ValueError("remote_command must be a non-empty single-line string")
    if not isinstance(stdin_bytes, (bytes, bytearray)):
        raise ValueError("stdin_bytes must be bytes")
    if (
        isinstance(timeout_sec, bool) or not isinstance(timeout_sec, (int, float))
        or not math.isfinite(timeout_sec) or timeout_sec <= 0
    ):
        raise ValueError("timeout_sec must be a finite positive number of seconds")
    if (
        isinstance(max_output_bytes, bool) or not isinstance(max_output_bytes, int)
        or not (256 <= max_output_bytes <= 262144)
    ):
        raise ValueError("max_output_bytes must be an integer between 256 and 262144")


def _write_stdin_and_close(proc: subprocess.Popen, payload: bytes, stdin_fd: int | None) -> None:
    """Writer-thread sole owner of proc.stdin: stream payload then close the pipe."""
    try:
        view = memoryview(payload)
        while view and stdin_fd is not None:
            try:
                written = os.write(stdin_fd, view)
            except (BrokenPipeError, OSError, ValueError):
                break
            if written <= 0:
                break
            view = view[written:]
    except (BrokenPipeError, OSError, ValueError):
        pass
    finally:
        if proc.stdin is not None:
            with suppress(BrokenPipeError, OSError, ValueError):
                proc.stdin.close()


def _drain_fd(fd: int, on_chunk, *, max_reads: int = 16) -> bool:
    """Read at most max_reads nonblocking 64 KiB chunks; return True on EOF."""
    for _ in range(max_reads):
        try:
            chunk = os.read(fd, 65536)
        except BlockingIOError:
            return False
        except OSError:
            chunk = b""
        if not chunk:
            return True
        if on_chunk(chunk):
            return False
    return False


def _feed_stdout_chunk(on_stdout, out_collector: _BoundedStream, data: bytes) -> bool:
    """Feed one stdout chunk to the optional callback/parser; return True when trailer-complete."""
    if on_stdout is None:
        out_collector.feed(data)
        return False
    result = on_stdout.feed(data) if hasattr(on_stdout, "feed") else on_stdout(data)
    stopped = result is True
    if isinstance(result, (bytes, bytearray)):
        out_collector.feed(bytes(result))
    elif result is False or result is None or result is True:
        out_collector.feed(data)
    return stopped or bool(getattr(on_stdout, "done", False))


def _cleanup_stream_proc(
    proc: subprocess.Popen,
    *,
    selector,
    open_streams: dict[str, bool],
    timed_out: bool,
    stopped_early: bool,
    lease_error: BaseException | None,
    err_collector: _BoundedStream,
    writer: threading.Thread,
) -> None:
    with suppress(Exception):
        selector.close()
    if timed_out or lease_error is not None:
        _terminate_process_group(proc)
    elif stopped_early:
        if proc.poll() is None:
            with suppress(subprocess.TimeoutExpired):
                proc.wait(timeout=0.05)
        for tag, stream in (("stdout", proc.stdout), ("stderr", proc.stderr)):
            if stream is None or not open_streams.get(tag, False):
                continue
            for _ in range(16):
                try:
                    chunk = os.read(stream.fileno(), 65536)
                except (BlockingIOError, OSError):
                    break
                if not chunk:
                    open_streams[tag] = False
                    break
                if tag == "stderr":
                    err_collector.feed(chunk)
        if proc.poll() is None:
            _terminate_process_group(proc)
    else:
        if proc.poll() is None:
            with suppress(subprocess.TimeoutExpired):
                proc.wait(timeout=1.0)
        if proc.poll() is None:
            _terminate_process_group(proc)
    writer.join(timeout=1.0)
    if not writer.is_alive() and proc.stdin is not None:
        with suppress(BrokenPipeError, OSError, ValueError):
            proc.stdin.close()
    for stream in (proc.stdout, proc.stderr):
        with suppress(OSError):
            if stream is not None:
                stream.close()


def _stream_result(
    *,
    argv: list[str],
    proc: subprocess.Popen,
    out_collector: _BoundedStream,
    err_collector: _BoundedStream,
    started: float,
    timed_out: bool,
    stopped_early: bool,
    lease_error: BaseException | None,
) -> dict:
    stdout_b, stdout_omitted, stdout_truncated = out_collector.render()
    stderr_b, stderr_omitted, stderr_truncated = err_collector.render()
    result = {
        "argv": argv,
        "returncode": proc.returncode,
        "stdout": stdout_b,
        "stderr": stderr_b,
        "stdout_bytes": out_collector.total,
        "stderr_bytes": err_collector.total,
        "stdout_omitted_bytes": stdout_omitted,
        "stderr_omitted_bytes": stderr_omitted,
        "stdout_truncated": stdout_truncated,
        "stderr_truncated": stderr_truncated,
        "timed_out": timed_out,
        "stopped_early": stopped_early,
        "duration_sec": round(time.monotonic() - started, 4),
    }
    if lease_error is not None:
        result["lease_error"] = lease_error
    return result


def _flush_parser_output(on_stdout, out_collector: _BoundedStream) -> None:
    if on_stdout is None or not hasattr(on_stdout, "finish"):
        return
    try:
        extra = on_stdout.finish()
    except Exception:  # noqa: BLE001 - parser must not turn a transport result into a crash
        extra = b""
    if isinstance(extra, (bytes, bytearray)):
        out_collector.feed(bytes(extra))


def ssh_run_stream(
    host: dict,
    remote_command: str,
    *,
    stdin_bytes: bytes = b"",
    timeout_sec: float = 60.0,
    max_output_bytes: int = 32768,
    on_stdout=None,
    lease=None,
    control_mode: str = "auto",
) -> dict:
    """Bounded raw-SSH streaming runner that never raises on non-zero remote exit.

    The optional ``on_stdout`` callback/parser receives every raw stdout chunk. It
    may return transformed bytes for user output collection, or ``True`` (or set
    ``.done = True``) to signal trailer-complete: user stdout collection stops and
    stderr continues to drain for a short grace period (bounded by
    ``min(0.15, remaining_deadline)``) while waiting for natural ``ssh`` exit. Only
    if the local ``ssh`` client is still alive after that grace (for example a
    background ``sleep 30 &`` holding pipes open), or on timeout/lease error, is
    the local SSH client process group terminated. Timeout guarantees only a hard
    local wall-clock deadline and termination of the local SSH client group:
    channel close gives a best-effort remote SIGHUP, and detached/nohup remote
    processes may survive. Use managed ``remote_exec --timeout`` when enforced
    remote PGID cleanup is required.

    The writer thread has sole ownership of ``proc.stdin`` (including closing it);
    the main thread reaps the child before joining the writer so a blocked write
    unblocks with EPIPE.
    """
    _validate_stream_args(remote_command, stdin_bytes, timeout_sec, max_output_bytes)
    argv = [*build_ssh_argv(host, control_mode=control_mode), host["ssh"], remote_command]
    out_collector = _BoundedStream(max_output_bytes)
    err_collector = _BoundedStream(max_output_bytes)
    started = time.monotonic()
    deadline = started + float(timeout_sec)
    proc = subprocess.Popen(
        argv,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        start_new_session=True,
        bufsize=0,
    )
    stdin_payload = bytes(stdin_bytes)
    stdin_fd = proc.stdin.fileno() if proc.stdin is not None else None
    writer = threading.Thread(target=_write_stdin_and_close, args=(proc, stdin_payload, stdin_fd), daemon=True)
    writer.start()

    selector = selectors.DefaultSelector()
    assert proc.stdout is not None and proc.stderr is not None
    os.set_blocking(proc.stdout.fileno(), False)
    os.set_blocking(proc.stderr.fileno(), False)
    selector.register(proc.stdout, selectors.EVENT_READ, "stdout")
    selector.register(proc.stderr, selectors.EVENT_READ, "stderr")
    open_streams = {"stdout": True, "stderr": True}
    timed_out = False
    stopped_early = False
    grace_deadline: float | None = None
    lease_error: BaseException | None = None

    def on_stdout_chunk(chunk: bytes) -> bool:
        nonlocal stopped_early, grace_deadline
        if stopped_early:
            return False
        if _feed_stdout_chunk(on_stdout, out_collector, chunk):
            stopped_early = True
            grace_deadline = min(deadline, time.monotonic() + 0.15)
            return True
        return False

    try:
        while True:
            if lease is not None:
                try:
                    lease()
                except BaseException as exc:  # noqa: BLE001 - cleanup must still run
                    lease_error = exc
                    break
            now = time.monotonic()
            effective_deadline = deadline
            if stopped_early and grace_deadline is not None:
                effective_deadline = min(deadline, grace_deadline)
            if now >= effective_deadline:
                if not stopped_early:
                    timed_out = True
                break
            events = selector.select(min(0.2, effective_deadline - now))
            for key, _mask in events:
                stream = key.fileobj
                tag = key.data
                if tag == "stdout":
                    eof = _drain_fd(stream.fileno(), on_stdout_chunk)
                else:
                    eof = _drain_fd(stream.fileno(), err_collector.feed)
                if eof:
                    with suppress(Exception):
                        selector.unregister(stream)
                    open_streams[tag] = False
            if not open_streams["stdout"] and not open_streams["stderr"]:
                break
        if not timed_out and not stopped_early and lease_error is None:
            remaining = max(0.0, deadline - time.monotonic())
            try:
                proc.wait(timeout=remaining)
            except subprocess.TimeoutExpired:
                timed_out = True
    finally:
        _cleanup_stream_proc(
            proc,
            selector=selector,
            open_streams=open_streams,
            timed_out=timed_out,
            stopped_early=stopped_early,
            lease_error=lease_error,
            err_collector=err_collector,
            writer=writer,
        )

    _flush_parser_output(on_stdout, out_collector)
    return _stream_result(
        argv=argv,
        proc=proc,
        out_collector=out_collector,
        err_collector=err_collector,
        started=started,
        timed_out=timed_out,
        stopped_early=stopped_early,
        lease_error=lease_error,
    )


@functools.lru_cache(maxsize=1)
def worker_source() -> str:
    """Assemble one self-contained stdlib-only remote worker source stream in memory."""
    pkg_dir = Path(__file__).resolve().parent
    mods: dict[str, str] = {
        "remote_run_local": "",
        "remote_run_local.core": (pkg_dir / "core.py").read_text(encoding="utf-8"),
        "remote_run_local.worker": (pkg_dir / "worker" / "__init__.py").read_text(encoding="utf-8"),
    }
    for module_path in sorted((pkg_dir / "worker").glob("*.py")):
        if module_path.name == "__init__.py":
            continue
        mods[f"remote_run_local.worker.{module_path.stem}"] = module_path.read_text(encoding="utf-8")
    blob = json.dumps(mods, ensure_ascii=True, separators=(",", ":"), sort_keys=True)
    packed = base64.b64encode(zlib.compress(blob.encode("utf-8"), 6)).decode("ascii")
    loader = f"""import base64, importlib.abc, importlib.util, json, sys, types, zlib
_MODS = json.loads(zlib.decompress(base64.b64decode({json.dumps(packed, ensure_ascii=True)})).decode("utf-8"))
_PKGS = {{"remote_run_local", "remote_run_local.worker"}}
class _Loader(importlib.abc.Loader):
    def __init__(self, fullname):
        self.fullname = fullname
    def create_module(self, spec):
        is_pkg = self.fullname in _PKGS
        mod = types.ModuleType(self.fullname)
        mod.__file__ = f"<remote:{{self.fullname}}>"
        mod.__package__ = self.fullname if is_pkg else self.fullname.rpartition(".")[0]
        if is_pkg:
            mod.__path__ = []
        return mod
    def exec_module(self, module):
        exec(compile(_MODS[self.fullname], module.__file__, "exec"), module.__dict__)
class _Finder(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname not in _MODS:
            return None
        return importlib.util.spec_from_loader(fullname, _Loader(fullname), is_package=fullname in _PKGS)
sys.meta_path.insert(0, _Finder())
import remote_run_local.worker.control as _ctrl
if "PAYLOAD" in globals():
    _ctrl.run_payload(PAYLOAD)
elif __name__ == "__main__":
    _ctrl.run_cli(sys.argv[1:])
"""
    return loader


@functools.lru_cache(maxsize=1)
def worker_digest() -> str:
    return hashlib.sha256(worker_source().encode("utf-8")).hexdigest()


_CACHE_BOOT_B64 = base64.b64encode(
    (
        "import hashlib,json,os,stat,sys\n"
        "p=json.loads(sys.stdin.buffer.readline().decode('utf-8'))\n"
        "d=p['worker_digest']\n"
        "if not(isinstance(d,str) and len(d)==64 and all(ch in '0123456789abcdef' for ch in d)):raise ValueError('invalid worker_digest')\n"
        "r=os.path.expanduser(p['host'].get('root') or '')\n"
        "c=os.path.join(r,'cache')\n"
        "f=os.path.join(c,f'worker-{d[:16]}.py')\n"
        "u=os.geteuid()\n"
        "try:\n"
        " if not r or os.path.islink(r) or os.path.islink(c):raise OSError\n"
        " sr=os.lstat(r);sc=os.lstat(c)\n"
        " if not(stat.S_ISDIR(sr.st_mode) and sr.st_uid==u and not(sr.st_mode&0o002)):raise OSError\n"
        " if not(stat.S_ISDIR(sc.st_mode) and sc.st_uid==u and not(sc.st_mode&0o022)):raise OSError\n"
        " fd=os.open(f,os.O_RDONLY|os.O_NOFOLLOW|os.O_NONBLOCK)\n"
        " with os.fdopen(fd,'r',encoding='utf-8') as fh:\n"
        "  st=os.fstat(fd)\n"
        "  if not(stat.S_ISREG(st.st_mode) and st.st_uid==u and not(st.st_mode&0o022) and st.st_nlink==1):raise OSError\n"
        "  t=fh.read()\n"
        " if hashlib.sha256(t.encode('utf-8')).hexdigest()!=d:raise ValueError\n"
        " p['script']=t\n"
        "except Exception:\n"
        " print(f'__REMOTE_RUN_CACHE_MISS__:{d}',flush=True);sys.exit(0)\n"
        "exec(compile(p['script'],'<remote:remote_run_local.worker.bundle>','exec'),{'PAYLOAD':p})\n"
    ).encode("utf-8")
).decode("ascii")


def control_command(
    host: dict,
    action: str,
    data: dict,
    *,
    allow_control_create: bool | None = None,
    control_mode: str = "auto",
    include_script: bool = True,
    populate_cache: bool = False,
) -> tuple[list[str], str]:
    host_wire = {key: host[key] for key in ("name", "root", "path", "gpu") if key in host}
    if include_script:
        src = worker_source()
        payload = {
            "protocol_version": PROTOCOL_VERSION,
            "action": action,
            "script": src,
            "host": host_wire,
            **data,
        }
        if populate_cache:
            payload["populate_worker_cache"] = True
        boot = (
            "import json,sys;"
            "p=json.loads(sys.stdin.buffer.readline().decode('utf-8'));"
            "exec(compile(p['script'],'<remote:remote_run_local.worker.bundle>','exec'),{'PAYLOAD':p})"
        )
    else:
        digest = worker_digest()
        payload = {
            "protocol_version": PROTOCOL_VERSION,
            "action": action,
            "worker_digest": digest,
            "host": host_wire,
            **data,
        }
        boot = f'import base64;exec(base64.b64decode("{_CACHE_BOOT_B64}").decode())'
    # Use isolated Python (-I -B) on remote host so remote user site/PYTHONPATH cannot hijack bootstrap.
    cmd = shlex.join(["python3", "-I", "-B", "-c", boot])
    ssh_argv = build_ssh_argv(host, allow_control_create=allow_control_create, control_mode=control_mode)
    return [*ssh_argv, host["ssh"], cmd], json.dumps(payload, allow_nan=False) + "\n"


def _run_ssh_command(host: dict, action: str, argv: list[str], payload: str, timeout: float, lease) -> str:
    try:
        return run_local(argv, stdin=payload, timeout=timeout, lease=lease)
    except subprocess.TimeoutExpired as exc:
        target = host.get("ssh", "")
        hname = host.get("name", target)
        port_s = f":{host['port']}" if host.get("port") else ""
        raise TimeoutError(
            f"ssh to {hname!r} ({target}{port_s}) timed out after {timeout:g}s (action={action})"
        ) from exc


def ssh_call(
    host: dict,
    action: str,
    data: dict,
    timeout: float = 60,
    *,
    lease=None,
    read_only_transport: bool = False,
    control_mode: str | None = None,
) -> dict:
    ctl_mode = control_mode if control_mode is not None else ("reuse" if read_only_transport else "auto")
    cache_enabled = os.environ.get("REMOTE_RUN_WORKER_CACHE", "1") != "0"
    use_cache = cache_enabled and action != "probe_init" and bool(host.get("root"))
    if use_cache:
        argv, payload = control_command(host, action, data, control_mode=ctl_mode, include_script=False)
        raw = _run_ssh_command(host, action, argv, payload, timeout, lease)
        miss_line = f"{CACHE_MISS_PREFIX}{worker_digest()}"
        lines = raw.splitlines()
        if not any(line.startswith(CONTROL_REPLY) for line in lines) and any(line.strip() == miss_line for line in lines):
            argv, payload = control_command(
                host, action, data,
                control_mode=ctl_mode,
                include_script=True,
                populate_cache=not read_only_transport,
            )
            raw = _run_ssh_command(host, action, argv, payload, timeout, lease)
    else:
        argv, payload = control_command(
            host, action, data,
            control_mode=ctl_mode,
            include_script=True,
            populate_cache=cache_enabled and action != "probe_init" and not read_only_transport,
        )
        raw = _run_ssh_command(host, action, argv, payload, timeout, lease)
    return parse_reply(raw)


@contextmanager
def workspace_lease(
    host: dict,
    workdir: str,
    *,
    lease_target: str = "workspace",
    project_id: str = "",
):
    data = {"workdir": workdir}
    if lease_target != "workspace":
        data["lease_target"] = lease_target
        data["project_id"] = project_id
    argv, payload = control_command(host, "workspace_lease", data)
    with tempfile.TemporaryFile() as stderr, subprocess.Popen(
        argv, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=stderr,
    ) as process:
        try:
            assert process.stdin is not None and process.stdout is not None
            with suppress(BrokenPipeError):
                process.stdin.write(payload.encode("utf-8"))
                process.stdin.flush()
            pending = b""
            deadline = time.monotonic() + 60
            expected = reply_line({"locked": True}).encode("utf-8")
            while True:
                remaining = deadline - time.monotonic()
                if remaining <= 0 or not select.select([process.stdout], [], [], remaining)[0]:
                    raise ValueError(f"Timed out waiting for remote workspace lock: {workdir}")
                data = os.read(process.stdout.fileno(), 8192)
                if not data:
                    stderr.seek(0, os.SEEK_END)
                    stderr.seek(max(0, stderr.tell() - 1500))
                    detail = stderr.read().decode(errors="replace").strip()
                    rc = process.poll()
                    hint = _ssh_auth_hint(argv, rc if rc is not None else 255, detail)
                    raise ValueError(f"Could not lock remote workspace: {detail}{hint}")
                pending += data
                if len(pending) > 1024 * 1024:
                    raise ValueError("Unexpected output while locking remote workspace")
                lines = pending.split(b"\n")
                pending = lines.pop()
                if any(line == expected for line in lines):
                    def verify_lease() -> None:
                        if process.poll() is not None:
                            raise RuntimeError(f"Remote workspace lock connection lost: {workdir}")

                    yield verify_lease
                    return
        finally:
            if process.stdin is not None:
                with suppress(BrokenPipeError):
                    process.stdin.close()
            try:
                process.wait(timeout=2)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
