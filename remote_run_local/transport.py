"""OpenSSH transport, ControlMaster multiplexing, auth diagnostics, worker RPC, and passthrough runner."""
from __future__ import annotations

import ast
import base64
from collections import deque
from contextlib import contextmanager, suppress
import functools
import hashlib
import io
import json
import os
from pathlib import Path
import select
import selectors
import shlex
import signal
import socket
import stat
import subprocess
import sys
import tempfile
import threading
import time
import tokenize
import zlib

from remote_run_local.core import (
    _has_other_pgid_members,
    PROTOCOL_VERSION,
    parse_reply,
    parse_stream_event,
    pid_alive,
    private_directory,
    reply_line,
)

MAX_LOCAL_STDOUT_BYTES = 32 * 1024 * 1024
MAX_LOCAL_STDERR_BYTES = 1024 * 1024

SSH_COMMON_OPTS = [
    "-o", "ConnectTimeout=7",
    "-o", "ConnectionAttempts=1",
    "-o", "ForwardAgent=no",
    "-o", "ForwardX11=no",
    "-o", "ClearAllForwardings=yes",
    "-o", "StrictHostKeyChecking=yes",
    "-o", "UpdateHostKeys=no",
    "-o", "ServerAliveInterval=15",
    "-o", "ServerAliveCountMax=2",
]


def local_cache_dir(name: str) -> Path:
    raw = os.environ.get("XDG_CACHE_HOME", "")
    base = Path(raw).resolve() if (raw and os.path.isabs(raw)) else (Path.home().resolve() / ".cache")
    return base / "remote-run" / name


def _existing_private_ctl_dir(ctl_dir: Path) -> bool:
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
    control_mode: str = "auto",
    batch_mode: bool = True,
    tty: bool = False,
) -> list[str]:
    if control_mode not in ("auto", "reuse", "none"):
        raise ValueError(f"Invalid control_mode: {control_mode!r}")
    argv = ["ssh", "-t" if tty else "-T"]
    if batch_mode:
        argv.extend(["-o", "BatchMode=yes"])
    argv.extend(SSH_COMMON_OPTS)
    used_control = False
    ssh_mux = host.get("ssh_mux", "managed")
    if ssh_mux not in ("managed", "config", "off"):
        raise ValueError(f"Invalid host ssh_mux: {ssh_mux!r}")
    if os.environ.get("REMOTE_RUN_SSH_CONTROL", "1") == "0" or ssh_mux == "off":
        argv.extend(["-o", "ControlMaster=no", "-o", "ControlPath=none"])
        used_control = True
    elif ssh_mux == "config":
        used_control = True
    elif control_mode != "none":
        ctl_dir = local_cache_dir("ssh")
        ctl_spec = _escaped_ctl_path(ctl_dir)
        if ctl_spec is not None:
            if control_mode == "auto":
                private_directory(ctl_dir)
                argv.extend(["-o", "ControlMaster=auto", "-o", "ControlPersist=60", "-o", f"ControlPath={ctl_spec}"])
                used_control = True
            elif _existing_private_ctl_dir(ctl_dir):
                argv.extend(["-o", "ControlMaster=no", "-o", f"ControlPath={ctl_spec}"])
                used_control = True
    if not used_control:
        argv.extend(["-o", "ControlMaster=no", "-o", "ControlPath=none"])
    if host.get("port"):
        argv.extend(["-p", str(int(host["port"]))])
    return argv


def build_interactive_ssh_argv(host: dict, *, remote_command: str = "", control_mode: str = "auto") -> list[str]:
    """Interactive PTY ssh argv (-t, allows passphrase/2FA, keeps ForwardAgent=no & host-key checks)."""
    argv = [*build_ssh_argv(host, control_mode=control_mode, batch_mode=False, tty=True), host["ssh"]]
    if remote_command:
        argv.append(remote_command)
    return argv


def build_tunnel_ssh_argv(host: dict, forwards: list[tuple[int, int]]) -> list[str]:
    """Hardened loopback-only local port-forwarding ssh argv (127.0.0.1 only)."""
    if not forwards:
        raise ValueError("tunnel requires at least one port forward specification")
    argv = [
        "ssh", "-N", "-T", "-o", "BatchMode=yes", "-o", "ConnectTimeout=7",
        "-o", "ConnectionAttempts=1", "-o", "ForwardAgent=no", "-o", "ForwardX11=no",
        "-o", "ExitOnForwardFailure=yes",
        "-o", "StrictHostKeyChecking=yes", "-o", "UpdateHostKeys=no",
        "-o", "ServerAliveInterval=15", "-o", "ServerAliveCountMax=2",
    ]
    ssh_mux = host.get("ssh_mux", "managed")
    if ssh_mux not in ("managed", "config", "off"):
        raise ValueError(f"Invalid host ssh_mux: {ssh_mux!r}")
    if os.environ.get("REMOTE_RUN_SSH_CONTROL", "1") == "0" or ssh_mux != "config":
        argv.extend(["-o", "ControlMaster=no", "-o", "ControlPath=none"])
    if host.get("port"):
        argv.extend(["-p", str(int(host["port"]))])
    for local_port, remote_port in forwards:
        if (
            isinstance(local_port, bool) or not isinstance(local_port, int) or not (1 <= local_port <= 65535)
            or isinstance(remote_port, bool) or not isinstance(remote_port, int) or not (1 <= remote_port <= 65535)
        ):
            raise ValueError(f"Invalid tunnel port pair ({local_port}, {remote_port}); ports must be 1..65535")
        argv.extend(["-L", f"127.0.0.1:{local_port}:127.0.0.1:{remote_port}"])
    argv.append(host["ssh"])
    return argv


def verify_tunnel_ssh_config_safe(host: dict) -> None:
    """Fail closed if ~/.ssh/config injects LocalForward/RemoteForward/DynamicForward for host."""
    argv = ["ssh", "-G"]
    if host.get("port"):
        argv.extend(["-p", str(int(host["port"]))])
    argv.append(host["ssh"])
    try:
        proc = subprocess.run(argv, capture_output=True, text=True, check=False, timeout=5)
    except (OSError, subprocess.SubprocessError) as exc:
        raise ValueError(
            f"Refusing tunnel: could not verify ~/.ssh/config forwarding directives via `ssh -G` for {host['ssh']!r}: {exc}"
        ) from exc
    if proc.returncode != 0 or not isinstance(proc.stdout, str):
        raise ValueError(
            f"Refusing tunnel: `ssh -G` failed (exit {proc.returncode}) while verifying forwarding directives for {host['ssh']!r}"
        )
    for line in proc.stdout.splitlines():
        low = line.strip().lower()
        if low.startswith(("localforward ", "remoteforward ", "dynamicforward ")):
            raise ValueError(
                f"Refusing tunnel: ~/.ssh/config defines forwarding directive ({low.split()[0]}) for {host['ssh']!r}; "
                "remove it from ~/.ssh/config or use a clean host alias"
            )


def _unix_socket_connectable(sock_path: str) -> bool:
    try:
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as s:
            s.settimeout(0.5)
            s.connect(sock_path)
        return True
    except OSError:
        return False


def _resolve_control_socket_path(host: dict, ctl_dir: Path, ctl_spec: str, target: str) -> Path | None:
    probe_argv = ["ssh", "-G", "-o", f"ControlPath={ctl_spec}"]
    if host.get("port"):
        probe_argv.extend(["-p", str(int(host["port"]))])
    probe_argv.append(target)
    try:
        proc = subprocess.run(probe_argv, capture_output=True, text=True, timeout=2, check=False)
    except (OSError, subprocess.TimeoutExpired):
        return None
    if proc.returncode != 0:
        return None
    sock_raw = ""
    for line in (proc.stdout or "").splitlines():
        if line.startswith("controlpath "):
            sock_raw = line.split(" ", 1)[1].strip()
            break
    if not sock_raw or sock_raw == "none":
        return None
    sock_path = Path(os.path.expanduser(sock_raw))
    try:
        if sock_path.parent.resolve() != ctl_dir.resolve() or sock_path.name in ("", ".", ".."):
            return None
        return sock_path
    except OSError:
        return None


def _mux_socket_target(host: dict) -> tuple[Path, str, str] | None:
    if host.get("ssh_mux", "managed") != "managed" or os.environ.get("REMOTE_RUN_SSH_CONTROL", "1") == "0":
        return None
    target = host.get("ssh")
    if not isinstance(target, str) or not target:
        return None
    ctl_dir = local_cache_dir("ssh")
    if not _existing_private_ctl_dir(ctl_dir):
        return None
    ctl_spec = _escaped_ctl_path(ctl_dir)
    if ctl_spec is None:
        return None
    return ctl_dir, ctl_spec, target


def has_managed_control_socket(host: dict) -> bool:
    info = _mux_socket_target(host)
    if info is None:
        return False
    ctl_dir, ctl_spec, target = info
    sock_path = _resolve_control_socket_path(host, ctl_dir, ctl_spec, target)
    if sock_path is None:
        return False
    try:
        st = sock_path.lstat()
        return stat.S_ISSOCK(st.st_mode) and st.st_uid == os.geteuid()
    except OSError:
        return False


def evict_ssh_control(host: dict) -> bool:
    """Best-effort eviction of a stale SSH ControlMaster socket for this host."""
    info = _mux_socket_target(host)
    if info is None:
        return False
    ctl_dir, ctl_spec, target = info
    argv = ["ssh", "-T", "-o", "BatchMode=yes", "-o", "ControlMaster=no", "-o", f"ControlPath={ctl_spec}"]
    if host.get("port"):
        argv.extend(["-p", str(int(host["port"]))])
    argv.extend(["-O", "exit", target])
    try:
        if subprocess.run(argv, capture_output=True, timeout=2, check=False).returncode == 0:
            return True
    except (OSError, subprocess.TimeoutExpired):
        pass
    sock_path = _resolve_control_socket_path(host, ctl_dir, ctl_spec, target)
    if sock_path is None:
        return False
    try:
        st = sock_path.lstat()
        if not stat.S_ISSOCK(st.st_mode) or st.st_uid != os.geteuid() or _unix_socket_connectable(str(sock_path)):
            return False
        sock_path.unlink(missing_ok=True)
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
        ' If this host uses 2FA/HPC login, set ssh_mux = "config" in ~/.config/remote-run.toml '
        "and pre-establish your own ControlMaster (`ssh -M -S ... -fN <target>`)."
    )
    sock = os.environ.get("SSH_AUTH_SOCK", "")
    if not sock:
        return (
            " [Hint: SSH_AUTH_SOCK is unset. Forward ssh-agent or configure IdentityFile in ~/.ssh/config."
            + mux_hint + "]"
        )
    if not os.path.exists(sock) or not _unix_socket_connectable(sock):
        return (
            " [Hint: SSH_AUTH_SOCK points to an unreachable socket. Refresh ssh-agent or configure IdentityFile."
            + mux_hint + "]"
        )
    return f" [Hint:{mux_hint}]"


def _elision_marker(omitted: int) -> bytes:
    return f"\n... [remote-run: omitted {omitted} bytes] ...\n".encode("ascii")


def _utf8_head_trim(data: bytes) -> bytes:
    n = len(data)
    if not n:
        return data
    i = n
    while i > 0 and n - i < 3 and (data[i - 1] & 0xC0) == 0x80:
        i -= 1
    if i == 0:
        return data
    lead = data[i - 1]
    need = 2 if 0xC0 <= lead < 0xE0 else (3 if 0xE0 <= lead < 0xF0 else (4 if 0xF0 <= lead < 0xF8 else 1))
    return data[:i - 1] if (n - (i - 1) < need) else data


def _utf8_tail_trim(data: bytes) -> bytes:
    i = 0
    while i < len(data) and i < 3 and (data[i] & 0xC0) == 0x80:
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
            head_b = _utf8_head_trim(head_b[:len(head_b) - min(over, len(head_b))])
            omitted = max(0, self.total - len(head_b) - len(tail_b))
            marker = _elision_marker(omitted)
        while len(head_b) + len(marker) + len(tail_b) > self.max and tail_b:
            over = len(head_b) + len(marker) + len(tail_b) - self.max
            tail_b = _utf8_tail_trim(tail_b[min(over, len(tail_b)):])
            omitted = max(0, self.total - len(head_b) - len(tail_b))
            marker = _elision_marker(omitted)
        return head_b + marker + tail_b, omitted, True


def _terminate_process_group(proc: subprocess.Popen, *, grace: float = 0.25) -> None:
    """Kill the local child process group (leader + descendants) before reaping the leader PID."""
    if proc.returncode is not None:
        return
    has_waitid = hasattr(os, "waitid") and hasattr(os, "P_PID") and hasattr(os, "WNOWAIT") and hasattr(os, "WNOHANG")
    has_proc = os.path.isdir("/proc")

    def group_still_active() -> bool:
        if has_waitid:
            try:
                leader_exited = os.waitid(os.P_PID, proc.pid, os.WEXITED | os.WNOWAIT | os.WNOHANG) is not None
            except ChildProcessError:
                leader_exited = True
            except InterruptedError:
                return True
            if not leader_exited:
                return True
            return _has_other_pgid_members(proc.pid, proc.pid) if has_proc else pid_alive(proc.pid)
        if has_proc:
            return _has_other_pgid_members(proc.pid, -1)
        return proc.poll() is None or pid_alive(proc.pid)

    with suppress(ProcessLookupError, PermissionError, OSError):
        os.killpg(proc.pid, signal.SIGTERM)
    deadline = time.monotonic() + grace
    while group_still_active() and time.monotonic() < deadline:
        time.sleep(0.02)
    if group_still_active():
        with suppress(ProcessLookupError, PermissionError, OSError):
            os.killpg(proc.pid, signal.SIGKILL)
        kill_deadline = time.monotonic() + 0.5
        while group_still_active() and time.monotonic() < kill_deadline:
            time.sleep(0.02)
    with suppress(subprocess.TimeoutExpired):
        proc.wait(timeout=1.0)


def _write_stdin_and_close(proc: subprocess.Popen, payload: bytes, stdin_fd: int | None) -> None:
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


def _can_inherit_local_stdin() -> bool:
    try:
        return (not sys.stdin.isatty()) and (sys.stdin.fileno() >= 0)
    except (OSError, ValueError, AttributeError):
        return False


def _run_subprocess(
    argv: list[str],
    *,
    cwd: Path | None = None,
    env: dict[str, str] | None = None,
    stdin_bytes: bytes | None = None,
    inherit_stdin: bool = False,
    timeout: float | None = None,
    idle_timeout: float | None = None,
    lease=None,
    on_stdout=None,
    max_stdout_bytes: int | None = None,
    max_stderr_bytes: int = MAX_LOCAL_STDERR_BYTES,
) -> dict:
    """Unified nonblocking Popen/selector runner with PGID drain and optional lease/idle monitoring."""
    if lease is not None:
        lease()
    started = time.monotonic()
    deadline = None if timeout is None else (started + float(timeout))
    last_activity = started
    stdin_arg = (
        subprocess.PIPE
        if stdin_bytes is not None
        else (None if inherit_stdin else subprocess.DEVNULL)
    )
    proc = subprocess.Popen(
        argv,
        cwd=cwd,
        env=env,
        stdin=stdin_arg,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        start_new_session=True,
        bufsize=0,
    )
    writer: threading.Thread | None = None
    if stdin_bytes is not None:
        stdin_fd = proc.stdin.fileno() if proc.stdin is not None else None
        writer = threading.Thread(target=_write_stdin_and_close, args=(proc, stdin_bytes, stdin_fd), daemon=True)
        writer.start()

    selector = selectors.DefaultSelector()
    assert proc.stdout is not None and proc.stderr is not None
    os.set_blocking(proc.stdout.fileno(), False)
    os.set_blocking(proc.stderr.fileno(), False)
    selector.register(proc.stdout, selectors.EVENT_READ, "stdout")
    selector.register(proc.stderr, selectors.EVENT_READ, "stderr")
    open_streams = {"stdout": True, "stderr": True}
    out_raw = bytearray() if (on_stdout is None and max_stdout_bytes is None) else None
    out_bounded = _BoundedStream(max_stdout_bytes) if (on_stdout is None and max_stdout_bytes is not None) else None
    err_bounded = _BoundedStream(max_stderr_bytes)
    timed_out = False
    stdout_overflow = False

    def handle_stdout(chunk: bytes) -> bool:
        nonlocal stdout_overflow, last_activity
        last_activity = time.monotonic()
        if on_stdout is not None:
            return bool(on_stdout(chunk))
        if out_bounded is not None:
            out_bounded.feed(chunk)
            return False
        assert out_raw is not None
        out_raw.extend(chunk)
        if len(out_raw) > MAX_LOCAL_STDOUT_BYTES:
            stdout_overflow = True
            return True
        return False

    def handle_stderr(chunk: bytes) -> bool:
        nonlocal last_activity
        last_activity = time.monotonic()
        err_bounded.feed(chunk)
        return False

    try:
        while open_streams["stdout"] or open_streams["stderr"]:
            if lease is not None:
                lease()
            now_m = time.monotonic()
            waits = [0.2 if lease is not None else 0.25]
            if deadline is not None:
                rem = deadline - now_m
                if rem <= 0:
                    timed_out = True
                    break
                waits.append(rem)
            if idle_timeout is not None and idle_timeout > 0:
                idle_rem = idle_timeout - (now_m - last_activity)
                if idle_rem <= 0:
                    timed_out = True
                    break
                waits.append(idle_rem)
            for key, _mask in selector.select(max(0.02, min(waits))):
                stream = key.fileobj
                tag = key.data
                eof = _drain_fd(stream.fileno(), handle_stdout if tag == "stdout" else handle_stderr)
                if stdout_overflow:
                    break
                if eof:
                    with suppress(Exception):
                        selector.unregister(stream)
                    open_streams[tag] = False
            if stdout_overflow:
                break

        if not timed_out and not stdout_overflow:
            while proc.returncode is None:
                if lease is not None:
                    lease()
                now_m = time.monotonic()
                step = 0.2 if lease is not None else 0.5
                if deadline is not None:
                    rem = deadline - now_m
                    if rem <= 0:
                        timed_out = True
                        break
                    step = min(step, rem) if lease is not None else rem
                if idle_timeout is not None and idle_timeout > 0:
                    idle_rem = idle_timeout - (now_m - last_activity)
                    if idle_rem <= 0:
                        timed_out = True
                        break
                    step = min(step, idle_rem)
                with suppress(subprocess.TimeoutExpired):
                    proc.wait(timeout=max(0.02, step))
            if not timed_out and lease is not None:
                lease()
    finally:
        with suppress(Exception):
            selector.close()
        if timed_out or stdout_overflow or proc.returncode is None:
            _terminate_process_group(proc)
        if writer is not None:
            writer.join(timeout=1.0)
            if not writer.is_alive() and proc.stdin is not None:
                with suppress(BrokenPipeError, OSError, ValueError):
                    proc.stdin.close()
        for stream in (proc.stdout, proc.stderr):
            with suppress(OSError):
                if stream is not None:
                    stream.close()

    err_b, err_omitted, err_trunc = err_bounded.render()
    if out_bounded is not None:
        out_b, out_omitted, out_trunc = out_bounded.render()
        out_total = out_bounded.total
    elif out_raw is not None:
        out_b, out_omitted, out_trunc, out_total = bytes(out_raw), 0, False, len(out_raw)
    else:
        out_b, out_omitted, out_trunc, out_total = b"", 0, False, 0

    return {
        "argv": argv,
        "returncode": proc.returncode,
        "stdout": out_b,
        "stderr": err_b,
        "stdout_bytes": out_total,
        "stderr_bytes": err_bounded.total,
        "stdout_omitted_bytes": out_omitted,
        "stderr_omitted_bytes": err_omitted,
        "stdout_truncated": out_trunc,
        "stderr_truncated": err_trunc,
        "timed_out": timed_out,
        "stdout_overflow": stdout_overflow,
        "duration_sec": round(time.monotonic() - started, 4),
    }


def run_local(
    argv: list[str],
    *,
    cwd: Path | None = None,
    env: dict[str, str] | None = None,
    stdin: str | bytes | None = None,
    timeout: float | None = 30,
    trim: bool = True,
    lease=None,
) -> str:
    stdin_bytes = None if stdin is None else (bytes(stdin) if isinstance(stdin, (bytes, bytearray)) else stdin.encode("utf-8"))
    res = _run_subprocess(argv, cwd=cwd, env=env, stdin_bytes=stdin_bytes, timeout=timeout, lease=lease)
    if res["timed_out"]:
        raise subprocess.TimeoutExpired(argv, timeout)
    if res["stdout_overflow"]:
        raise RuntimeError(f"{argv[0]} stdout exceeded {MAX_LOCAL_STDOUT_BYTES} byte limit")
    out_text = res["stdout"].decode("utf-8", errors="replace")
    if res["returncode"]:
        err_s = res["stderr"].decode("utf-8", errors="replace")
        detail = err_s.strip() or out_text.strip()
        hint = _ssh_auth_hint(argv, res["returncode"], detail)
        raise RuntimeError(f"{argv[0]} exited {res['returncode']}: {detail[-1500:]}{hint}")
    return out_text.strip() if trim else out_text


def ssh_exec_passthrough(
    host: dict,
    remote_command: str,
    *,
    stdin_bytes: bytes | None = None,
    forward_stdin: bool = False,
    timeout_sec: float = 60.0,
    capture_bounded: bool = False,
    max_output_bytes: int = 32768,
    control_mode: str = "auto",
) -> dict:
    """Execute one remote command directly over OpenSSH (raw passthrough or bounded JSON capture)."""
    argv = [*build_ssh_argv(host, control_mode=control_mode), host["ssh"], remote_command]
    use_local_stdin = bool(forward_stdin and stdin_bytes is None and _can_inherit_local_stdin())
    if capture_bounded:
        res = _run_subprocess(
            argv,
            stdin_bytes=stdin_bytes,
            inherit_stdin=use_local_stdin,
            timeout=timeout_sec,
            max_stdout_bytes=max_output_bytes,
            max_stderr_bytes=max_output_bytes,
        )
        res["stdout_text"] = res["stdout"].decode("utf-8", errors="replace")
        res["stderr_text"] = res["stderr"].decode("utf-8", errors="replace")
        if not res["timed_out"] and res["returncode"] == 255:
            res["auth_hint"] = _ssh_auth_hint(argv, 255, res["stderr_text"] or res["stdout_text"])
        return res

    # Human raw streaming: inherit stdout/stderr directly with local PGID timeout cleanup.
    started = time.monotonic()
    stdin_arg = (
        subprocess.PIPE
        if stdin_bytes is not None
        else (None if use_local_stdin else subprocess.DEVNULL)
    )
    proc = subprocess.Popen(
        argv,
        stdin=stdin_arg,
        start_new_session=True,
    )
    writer = None
    if stdin_bytes is not None and proc.stdin is not None:
        writer = threading.Thread(target=_write_stdin_and_close, args=(proc, stdin_bytes, proc.stdin.fileno()), daemon=True)
        writer.start()
    timed_out = False
    try:
        try:
            proc.wait(timeout=timeout_sec)
        except subprocess.TimeoutExpired:
            timed_out = True
    finally:
        if timed_out or proc.returncode is None:
            _terminate_process_group(proc)
        if writer is not None:
            writer.join(timeout=1.0)
    return {
        "argv": argv,
        "returncode": proc.returncode,
        "timed_out": timed_out,
        "duration_sec": round(time.monotonic() - started, 4),
    }


def _worker_source_files(pkg_dir: Path) -> list[tuple[str, Path]]:
    files: list[tuple[str, Path]] = [
        ("remote_run_local.core", pkg_dir / "core.py"),
        ("remote_run_local.worker", pkg_dir / "worker" / "__init__.py"),
    ]
    for module_path in sorted((pkg_dir / "worker").glob("*.py")):
        if module_path.name != "__init__.py":
            files.append((f"remote_run_local.worker.{module_path.stem}", module_path))
    return files


def _compact_worker_module(src: str) -> str:
    """Strip comments and AST-verified docstrings before bundling, preserving line numbers and semantics."""
    tree = ast.parse(src)
    doc_spans: list[tuple[tuple[int, int], tuple[int, int]]] = []
    for node in ast.walk(tree):
        if isinstance(node, (ast.Module, ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)) and node.body:
            first = node.body[0]
            if (
                isinstance(first, ast.Expr)
                and isinstance(first.value, ast.Constant)
                and isinstance(first.value.value, str)
                and first.value.end_lineno is not None
                and first.value.end_col_offset is not None
            ):
                doc_spans.append((
                    (first.value.lineno, first.value.col_offset),
                    (first.value.end_lineno, first.value.end_col_offset),
                ))
    out: list[tuple[int, str, tuple[int, int], tuple[int, int], str]] = []
    seen_doc_starts: set[tuple[int, int]] = set()
    for tok in tokenize.generate_tokens(io.StringIO(src).readline):
        if tok.type == tokenize.COMMENT:
            continue
        if tok.type == tokenize.STRING:
            matched_span = next((sp for sp in doc_spans if sp[0] <= tok.start and tok.end <= sp[1]), None)
            if matched_span is not None:
                if matched_span[0] not in seen_doc_starts:
                    seen_doc_starts.add(matched_span[0])
                    out.append((tokenize.STRING, '""', tok.start, tok.start, tok.line))
                continue
        out.append(tok)
    return tokenize.untokenize(out)


@functools.lru_cache(maxsize=1)
def _worker_bundle_pair() -> tuple[str, str]:
    """Assemble (source, sha256) for the self-contained stdlib-only Py3.8+ remote worker bundle."""
    pkg_dir = Path(__file__).resolve().parent
    mods: dict[str, str] = {"remote_run_local": ""}
    for mod_name, module_path in _worker_source_files(pkg_dir):
        mods[mod_name] = _compact_worker_module(module_path.read_text(encoding="utf-8"))
    blob = json.dumps(mods, ensure_ascii=True, separators=(",", ":"), sort_keys=True)
    packed = base64.b85encode(zlib.compress(blob.encode("utf-8"), 9)).decode("ascii")
    loader = f"""import base64, importlib.abc, importlib.util, json, sys, types, zlib
_MODS = json.loads(zlib.decompress(base64.b85decode({json.dumps(packed, ensure_ascii=True)})).decode("utf-8"))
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
    digest = hashlib.sha256(loader.encode("utf-8")).hexdigest()
    return loader, digest


def worker_source() -> str:
    return _worker_bundle_pair()[0]


def control_command(
    host: dict,
    action: str,
    data: dict,
    *,
    control_mode: str = "auto",
) -> tuple[list[str], str]:
    host_wire = {key: host[key] for key in ("name", "root", "path", "gpus") if key in host}
    payload = {
        "protocol_version": PROTOCOL_VERSION,
        "action": action,
        "script": worker_source(),
        "host": host_wire,
        **data,
    }
    boot = (
        "import json,sys;"
        "p=json.loads(sys.stdin.buffer.readline().decode('utf-8'));"
        "exec(compile(p['script'],'<remote:remote_run_local.worker.bundle>','exec'),{'PAYLOAD':p})"
    )
    cmd = shlex.join(["python3", "-I", "-B", "-c", boot])
    return [*build_ssh_argv(host, control_mode=control_mode), host["ssh"], cmd], json.dumps(payload, allow_nan=False) + "\n"


def _ssh_timeout_error(host: dict, action: str, timeout: float) -> TimeoutError:
    target = host.get("ssh", "")
    hname = host.get("name", target)
    port_s = f":{host['port']}" if host.get("port") else ""
    return TimeoutError(f"ssh to {hname!r} ({target}{port_s}) timed out after {timeout:g}s (action={action})")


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
    argv, payload = control_command(host, action, data, control_mode=ctl_mode)
    try:
        raw = run_local(argv, stdin=payload, timeout=timeout, lease=lease)
    except subprocess.TimeoutExpired as exc:
        raise _ssh_timeout_error(host, action, timeout) from exc
    return parse_reply(raw)


def ssh_call_stream(
    host: dict,
    action: str,
    data: dict,
    *,
    on_event,
    read_only_transport: bool = True,
    control_mode: str | None = None,
    idle_timeout: float = 45.0,
) -> None:
    """Single-connection streaming worker RPC invoking on_event(dict) per framed stream line."""
    ctl_mode = control_mode if control_mode is not None else ("reuse" if read_only_transport else "auto")
    argv, payload = control_command(host, action, data, control_mode=ctl_mode)
    line_buf = bytearray()
    max_line_bytes = 2 * 1024 * 1024

    def handle_line(raw_line: bytes) -> None:
        ev = parse_stream_event(raw_line.decode("utf-8", errors="replace").rstrip("\r\n"))
        if ev is not None:
            on_event(ev)

    def on_stdout(chunk: bytes) -> bool:
        line_buf.extend(chunk)
        if len(line_buf) > max_line_bytes:
            raise RuntimeError("Remote stream line exceeded 2 MiB limit")
        while True:
            nl = line_buf.find(b"\n")
            if nl < 0:
                break
            raw_line = bytes(line_buf[:nl + 1])
            del line_buf[:nl + 1]
            handle_line(raw_line)
        return False

    res = _run_subprocess(
        argv,
        stdin_bytes=payload.encode("utf-8"),
        idle_timeout=idle_timeout,
        on_stdout=on_stdout,
    )
    if not res["timed_out"] and line_buf:
        handle_line(bytes(line_buf))
        line_buf.clear()
    if res["timed_out"]:
        raise _ssh_timeout_error(host, action, idle_timeout)
    if res["returncode"]:
        detail = res["stderr"].decode("utf-8", errors="replace").strip()
        hint = _ssh_auth_hint(argv, res["returncode"], detail)
        raise RuntimeError(f"{argv[0]} exited {res['returncode']}: {detail[-1500:]}{hint}")


def _close_lease_process(process: subprocess.Popen) -> None:
    if process.stdin is not None:
        with suppress(BrokenPipeError, OSError):
            process.stdin.close()
    if process.returncode is None:
        with suppress(subprocess.TimeoutExpired):
            process.wait(timeout=2)
    if process.returncode is None:
        _terminate_process_group(process)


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
    expected = reply_line({"locked": True}).encode("utf-8")
    deadline = time.monotonic() + 60.0
    argv, payload = control_command(host, "workspace_lease", data)
    with tempfile.TemporaryFile() as stderr, subprocess.Popen(
        argv, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=stderr, start_new_session=True,
    ) as process:
        try:
            assert process.stdin is not None and process.stdout is not None
            with suppress(BrokenPipeError):
                process.stdin.write(payload.encode("utf-8"))
                process.stdin.flush()
            pending = b""
            while True:
                remaining = deadline - time.monotonic()
                if remaining <= 0 or not select.select([process.stdout], [], [], remaining)[0]:
                    raise ValueError(f"Timed out waiting for remote workspace lock: {workdir}")
                chunk = os.read(process.stdout.fileno(), 8192)
                if not chunk:
                    stderr.seek(0, os.SEEK_END)
                    stderr.seek(max(0, stderr.tell() - 1500))
                    detail = stderr.read().decode(errors="replace").strip()
                    rc = process.poll()
                    hint = _ssh_auth_hint(argv, rc if rc is not None else 255, detail)
                    raise ValueError(f"Could not lock remote workspace: {detail}{hint}")
                pending += chunk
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
            _close_lease_process(process)
