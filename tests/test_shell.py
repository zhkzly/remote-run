"""Direct Shell Plane (Phase 1) tests: transport streaming, persistent shell continuity, sessions, probe, CLI/MCP."""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import base64
import json
import os
from pathlib import Path
import shutil
import stat
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest import mock

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

import remote_run_mcp as mcp
from remote_run_local import config as cfg
from remote_run_local import service as svc
from remote_run_local import shell
from remote_run_local import transport
from remote_worker import open_lock

CLI = [sys.executable, "-B", str(ROOT / "remote_run.py")]

FAKE_SSH_BODY = r'''#!/usr/bin/env python3
import json, os, re, subprocess, sys
args = sys.argv[1:]
i = 0
while i < len(args):
    a = args[i]
    if a in ("-o", "-p", "-l", "-i"):
        i += 2
    elif a.startswith("-"):
        i += 1
    else:
        break
if i >= len(args):
    sys.exit(2)
host = args[i]
remote_cmd = " ".join(args[i + 1:])
log = os.environ.get("FAKE_SSH_LOG")
if log:
    fd = os.open(log, os.O_CREAT | os.O_WRONLY | os.O_APPEND, 0o600)
    try:
        os.write(fd, (json.dumps({"host": host, "cmd": remote_cmd}) + "\n").encode("utf-8"))
    finally:
        os.close(fd)
def hset(name):
    return {x for x in os.environ.get(name, "").split(",") if x}
env = dict(os.environ)
if host in hset("FAKE_SSH_DEAD_HOSTS"):
    sys.stderr.write("ssh: connect to host %s port 22: Connection timed out\n" % host)
    sys.exit(255)
if host in hset("FAKE_SSH_WINDOWS_HOSTS"):
    if remote_cmd in ("/bin/sh", "bash --noprofile --norc") or remote_cmd.startswith("bash "):
        if os.environ.get("FAKE_SSH_WINDOWS_NOTFOUND") == "1":
            sys.stderr.write("%s: not found\n" % remote_cmd.split()[0])
            sys.exit(127)
        sys.stderr.write("'%s' is not recognized as an internal or external command\n" % remote_cmd.split()[0])
        sys.exit(1)
    if remote_cmd == "echo %OS%":
        if os.environ.get("FAKE_WINDOWS_DEFAULT_SHELL", "cmd") == "cmd":
            sys.stdout.write("Windows_NT\r\n")
        else:
            sys.stdout.write("%OS%\r\n")
        sys.exit(0)
    if remote_cmd == "cmd /c echo %OS%":
        if os.environ.get("FAKE_SSH_WINDOWS_NO_CMD") == "1":
            sys.stderr.write("'cmd' is not recognized as an internal or external command\n")
            sys.exit(1)
        sys.stdout.write("Windows_NT\r\n")
        sys.exit(0)
    if remote_cmd == "cmd /c ver":
        if os.environ.get("FAKE_SSH_WINDOWS_NO_CMD") == "1":
            sys.stderr.write("'cmd' is not recognized as an internal or external command\n")
            sys.exit(1)
        sys.stdout.write("\r\nMicrosoft Windows [Version 10.0.19045.0]\r\n")
        sys.exit(0)
    if remote_cmd == r"reg query HKLM\SOFTWARE\OpenSSH /v DefaultShell":
        reg = os.environ.get("FAKE_WINDOWS_DEFAULT_SHELL_REG", "")
        if reg:
            paths = {
                "powershell": r"C:\Windows\System32\WindowsPowerShell\v1.0\powershell.exe",
                "pwsh": r"C:\Program Files\PowerShell\7\pwsh.exe",
                "cmd": r"C:\Windows\System32\cmd.exe",
                "gitbash": r"C:\Program Files\Git\bin\bash.exe",
            }
            sys.stdout.write("HKEY_LOCAL_MACHINE\\SOFTWARE\\OpenSSH\r\n    DefaultShell    REG_SZ    %s\r\n" % paths.get(reg, reg))
            sys.exit(0)
        sys.stderr.write("ERROR: The system was unable to find the specified registry key or value.\r\n")
        sys.exit(1)
    if remote_cmd.startswith("powershell "):
        if os.environ.get("FAKE_WINDOWS_POWERSHELL", "1") == "0":
            sys.stderr.write("'powershell' is not recognized\n")
            sys.exit(1)
        sys.stdout.write("5.1.19041.0\r\n")
        sys.exit(0)
    if remote_cmd.startswith("pwsh "):
        if os.environ.get("FAKE_WINDOWS_PWSH", "0") == "1":
            sys.stdout.write("7.4.1\r\n")
            sys.exit(0)
        sys.stderr.write("'pwsh' is not recognized\n")
        sys.exit(1)
    sys.stderr.write("unexpected windows command: %s\n" % remote_cmd)
    sys.exit(2)
if host in hset("FAKE_SSH_NO_BASH_HOSTS") and remote_cmd == "bash --noprofile --norc":
    sys.stderr.write("/bin/sh: 1: bash: not found\n")
    sys.exit(127)
if host in hset("FAKE_SSH_MINIMAL_HOSTS"):
    env["PATH"] = os.environ.get("FAKE_SSH_MINIMAL_PATH", "")
if host in hset("FAKE_SSH_MSYS_HOSTS"):
    env["PATH"] = os.environ.get("FAKE_SSH_MSYS_BIN", "") + os.pathsep + env.get("PATH", "")
if os.environ.get("FAKE_SSH_HOME"):
    env["HOME"] = os.environ["FAKE_SSH_HOME"]
if host in hset("FAKE_SSH_MID_DROP_HOSTS"):
    data = sys.stdin.buffer.read()
    m = re.search(rb"__RRv1:P:([0-9a-f]{32})", data)
    if m:
        sys.stdout.buffer.write(
            b"__RRv1:P:" + m.group(1) + b"\n"
            + b'{"v":1,"baseline_env_len":0,"env_state":"disabled"}\n'
        )
        sys.stdout.buffer.flush()
    sys.stderr.write("Connection reset by peer\n")
    sys.exit(255)
if host in hset("FAKE_SSH_PARTIAL_TRAILER_HOSTS"):
    data = sys.stdin.buffer.read()
    m = re.search(rb"__RRv1:P:([0-9a-f]{32})", data)
    if m:
        sys.stdout.buffer.write(
            b"__RRv1:P:" + m.group(1) + b"\n"
            + b'{"v":1,"baseline_env_len":0,"env_state":"disabled"}\n'
            + b"__RRv1:E:" + m.group(1) + b"\n"
            + b'{"v":1,"exit":0'
        )
        sys.stdout.buffer.flush()
    sys.exit(0)
if os.environ.get("FAKE_SSH_ENV0_FAIL") == "1":
    env["PATH"] = os.environ.get("FAKE_SSH_ENV0_PATH", "") + os.pathsep + env.get("PATH", "")
cwd = os.environ.get("FAKE_SSH_CWD") or None
p = subprocess.run(["/bin/sh", "-c", remote_cmd], env=env, cwd=cwd)
sys.exit(p.returncode)
'''


def make_exec(path: Path, body: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(body, encoding="utf-8")
    path.chmod(0o755)
    return path


class ShellTestBase(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = Path(tempfile.mkdtemp(prefix="rr-shell-test-"))
        self.addCleanup(shutil.rmtree, self.tmp, ignore_errors=True)
        self.bin = self.tmp / "bin"
        self.bin.mkdir()
        make_exec(self.bin / "ssh", FAKE_SSH_BODY)
        self.home = self.tmp / "home"
        self.home.mkdir()
        self.state_home = self.tmp / "state"
        self.xdg_config = self.tmp / "xdg_config"
        self.config = self.xdg_config / "remote-run" / "hosts.toml"
        self.config.parent.mkdir(parents=True)
        self.log = self.tmp / "ssh.log"
        self.shim = self.tmp / "minimal_bin"
        self.shim.mkdir()
        for name in ("sh", "bash", "env", "wc", "uname", "id", "cat", "ls", "df", "tr", "nproc", "getconf", "timeout", "sleep"):
            target = shutil.which(name)
            if target:
                (self.shim / name).symlink_to(target)
        self.env0_bin = self.tmp / "env0_bin"
        self.env0_bin.mkdir()
        real_env = shutil.which("env") or "/usr/bin/env"
        make_exec(
            self.env0_bin / "env",
            "#!/bin/sh\n"
            "case \"$1\" in -0) echo \"env: invalid option -- '0'\" >&2; exit 1;; esac\n"
            f"exec {real_env} \"$@\"\n",
        )
        self.env = {
            **os.environ,
            "PATH": str(self.bin) + os.pathsep + os.environ.get("PATH", ""),
            "HOME": str(self.home),
            "XDG_STATE_HOME": str(self.state_home),
            "XDG_CONFIG_HOME": str(self.xdg_config),
            "XDG_CACHE_HOME": str(self.tmp / "cache"),
            "REMOTE_RUN_CONFIG": str(self.config),
            "REMOTE_RUN_SSH_CONTROL": "0",
            "FAKE_SSH_LOG": str(self.log),
            "FAKE_SSH_MINIMAL_PATH": str(self.shim),
            "FAKE_SSH_ENV0_PATH": str(self.env0_bin),
        }
        self.write_hosts("schema_version = 2\ndefault_host = \"box\"\n[hosts.box]\nssh = \"sim-box\"\n")
        self._env_patch = mock.patch.dict(os.environ, self.env, clear=False)
        self._env_patch.start()
        self.addCleanup(self._env_patch.stop)

    def write_hosts(self, text: str) -> None:
        self.config.write_text(text, encoding="utf-8")

    def ssh_calls(self) -> list[dict]:
        if not self.log.is_file():
            return []
        return [json.loads(line) for line in self.log.read_text(encoding="utf-8").splitlines() if line.strip()]

    def clear_ssh_log(self) -> None:
        self.log.unlink(missing_ok=True)

    def cli(self, *args: str, env: dict | None = None, cwd: Path | None = None, text: bool = True):
        return subprocess.run(
            [*CLI, *args], env={**self.env, **(env or {})}, cwd=str(cwd) if cwd else None,
            capture_output=True, text=text,
        )


class ShellTransportTests(ShellTestBase):
    def test_ssh_mux_argv_matrix_evict_noop_and_auth_hint(self):
        host_base = {"name": "box", "ssh": "sim-box", "port": 2222}
        ctl_dir = self.tmp / "ctl"
        with mock.patch.object(transport, "local_cache_dir", return_value=ctl_dir):
            # managed x auto (creates private ctl dir and enables master)
            with mock.patch.dict(os.environ, {"REMOTE_RUN_SSH_CONTROL": "1"}):
                argv = transport.build_ssh_argv({**host_base, "ssh_mux": "managed"}, control_mode="auto")
                self.assertIn("ControlMaster=auto", argv)
                self.assertIn("ControlPersist=60", argv)
                self.assertTrue(any(a.startswith("ControlPath=") and a != "ControlPath=none" for a in argv))
            # managed reuse with existing private dir: reuse without create
            with mock.patch.dict(os.environ, {"REMOTE_RUN_SSH_CONTROL": "1"}):
                argv = transport.build_ssh_argv({**host_base, "ssh_mux": "managed"}, control_mode="reuse")
                self.assertIn("ControlMaster=no", argv)
                self.assertTrue(any(a.startswith("ControlPath=") and a != "ControlPath=none" for a in argv))
                self.assertFalse(any(a.startswith("ControlPersist=") for a in argv))
            # managed none
            with mock.patch.dict(os.environ, {"REMOTE_RUN_SSH_CONTROL": "1"}):
                argv = transport.build_ssh_argv({**host_base, "ssh_mux": "managed"}, control_mode="none")
                self.assertIn("ControlMaster=no", argv)
                self.assertIn("ControlPath=none", argv)
            # config: omit ControlMaster/ControlPath completely for every mode
            with mock.patch.dict(os.environ, {"REMOTE_RUN_SSH_CONTROL": "1"}):
                for mode in ("auto", "reuse", "none"):
                    argv = transport.build_ssh_argv({**host_base, "ssh_mux": "config"}, control_mode=mode)
                    self.assertFalse(any(a.startswith("ControlMaster=") for a in argv), (mode, argv))
                    self.assertFalse(any(a.startswith("ControlPath=") for a in argv), (mode, argv))
            # off: always no/none
            with mock.patch.dict(os.environ, {"REMOTE_RUN_SSH_CONTROL": "1"}):
                for mode in ("auto", "reuse", "none"):
                    argv = transport.build_ssh_argv({**host_base, "ssh_mux": "off"}, control_mode=mode)
                    self.assertIn("ControlMaster=no", argv)
                    self.assertIn("ControlPath=none", argv)
            # env disable overrides even config mux
            with mock.patch.dict(os.environ, {"REMOTE_RUN_SSH_CONTROL": "0"}):
                argv = transport.build_ssh_argv({**host_base, "ssh_mux": "config"}, control_mode="auto")
                self.assertIn("ControlMaster=no", argv)
                self.assertIn("ControlPath=none", argv)
            # evict no-op for config/off, never invokes ssh -O exit
            with mock.patch.object(transport.subprocess, "run") as mrun:
                self.assertFalse(transport.evict_ssh_control({**host_base, "ssh_mux": "config"}))
                self.assertFalse(transport.evict_ssh_control({**host_base, "ssh_mux": "off"}))
                mrun.assert_not_called()
            with mock.patch.dict(os.environ, {"REMOTE_RUN_SSH_CONTROL": "1"}), \
                 mock.patch.object(transport.subprocess, "run", return_value=subprocess.CompletedProcess(["ssh"], 0)) as mrun:
                self.assertTrue(transport.evict_ssh_control({**host_base, "ssh_mux": "managed"}))
                self.assertIn("-O", mrun.call_args.args[0])

        with mock.patch.dict(os.environ, {}, clear=True):
            hint = transport._ssh_auth_hint(["ssh", "box"], 255, "Permission denied (publickey,password).")
            self.assertIn('ssh_mux = "config"', hint)
            self.assertIn("ControlMaster", hint)

    def test_ssh_run_stream_bounded_head_tail_utf8_and_broken_pipe(self):
        host = {"name": "box", "ssh": "sim-box", "port": None, "ssh_mux": "off"}
        payload = ("你好世界-" * 400).encode("utf-8")
        cmd = (
            "python3 -c "
            + repr_shell(
                "import sys; sys.stdout.write(" + repr(payload.decode("utf-8")) + "); "
                "sys.stderr.write('e'*3000); raise SystemExit(5)"
            )
        )
        res = transport.ssh_run_stream(host, cmd, timeout_sec=10, max_output_bytes=512)
        self.assertEqual(res["returncode"], 5)
        self.assertEqual(res["stdout_bytes"], len(payload))
        self.assertTrue(res["stdout_truncated"])
        self.assertLessEqual(len(res["stdout"]), 512)
        self.assertIn(f"... [remote-run: omitted {res['stdout_omitted_bytes']} bytes] ...".encode(), res["stdout"])
        self.assertTrue(res["stdout"].startswith(payload[:2]))
        self.assertTrue(res["stdout"].endswith("世界-".encode("utf-8")))
        res["stdout"].decode("utf-8")  # UTF-8 boundary-safe (no invalid bytes)
        self.assertEqual(res["stderr_bytes"], 3000)
        self.assertLessEqual(len(res["stderr"]), 512)
        self.assertEqual(res["stderr_omitted_bytes"] + len(res["stderr"]) - len(
            f"\n... [remote-run: omitted {res['stderr_omitted_bytes']} bytes] ...\n"
        ), 3000)
        # max_output_bytes bounds + validation
        with self.assertRaises(ValueError):
            transport.ssh_run_stream(host, "true", max_output_bytes=255)
        with self.assertRaises(ValueError):
            transport.ssh_run_stream(host, "true", max_output_bytes=262145)
        with self.assertRaises(ValueError):
            transport.ssh_run_stream(host, "true", timeout_sec=0)
        res_min = transport.ssh_run_stream(host, "python3 -c " + repr_shell("print('x'*1000)"), timeout_sec=5, max_output_bytes=256)
        self.assertLessEqual(len(res_min["stdout"]), 256)
        self.assertEqual(res_min["stdout_bytes"], 1001)
        # BrokenPipeError tolerance when remote exits before consuming large stdin
        big = b"z" * (2 * 1024 * 1024)
        started = time.monotonic()
        res_pipe = transport.ssh_run_stream(host, "sh -c 'exit 0'", stdin_bytes=big, timeout_sec=5)
        self.assertLess(time.monotonic() - started, 3.0)
        self.assertEqual(res_pipe["returncode"], 0)

    def test_ssh_run_stream_local_timeout_kill_and_trailer_callback(self):
        # Timeout enforces a hard local deadline and kills only the local SSH client
        # process group here (the fake ssh runs its child locally in that group). Real
        # detached/nohup remote processes may survive channel close; remote_exec
        # --timeout is the enforced remote PGID cleanup path.
        host = {"name": "box", "ssh": "sim-box", "port": None, "ssh_mux": "off"}
        pidfile = self.tmp / "child.pid"
        cmd = "sh -c " + repr_shell(f"echo $$ > {pidfile}; exec sleep 30")
        res = transport.ssh_run_stream(host, cmd, timeout_sec=0.35, max_output_bytes=4096)
        self.assertTrue(res["timed_out"])
        self.assertLess(res["duration_sec"], 2.5)
        self.assertTrue(pidfile.is_file(), "timeout test command did not record its PID before deadline")
        pid = int(pidfile.read_text().strip())
        deadline = time.monotonic() + 2.0
        alive = True
        while time.monotonic() < deadline:
            try:
                os.kill(pid, 0)
            except ProcessLookupError:
                alive = False
                break
            time.sleep(0.05)
        self.assertFalse(alive, "timed-out local fake-ssh process group child survived")

        class Parser:
            done = False
            def __init__(self):
                self.seen = bytearray()
            def feed(self, chunk):
                self.seen.extend(chunk)
                if b"__STOP__" in self.seen:
                    self.done = True
                    return bytes(chunk)
                return bytes(chunk)
        parser = Parser()
        started = time.monotonic()
        res2 = transport.ssh_run_stream(
            host, "sh -c 'printf hello; printf __STOP__; sleep 30'",
            timeout_sec=5, max_output_bytes=4096, on_stdout=parser,
        )
        self.assertLess(time.monotonic() - started, 2.5)
        self.assertTrue(res2["stopped_early"])
        self.assertIsNotNone(res2["returncode"])
        self.assertIn(b"hello", res2["stdout"])

    def test_ssh_run_stream_trailer_grace_drains_stderr_and_fast_exit_code(self):
        host = {"name": "box", "ssh": "sim-box", "port": None, "ssh_mux": "off"}

        class StopParser:
            def __init__(self):
                self.done = False
                self.seen = bytearray()

            def feed(self, chunk):
                if not self.done:
                    self.seen.extend(chunk)
                if not self.done and b"__STOP__" in self.seen:
                    self.done = True
                return b"" if self.done else bytes(chunk)

        # Immediate and delayed stderr after the trailer marker must both be drained.
        for delay in (0.0, 0.05):
            with self.subTest(delay=delay):
                script = (
                    "import sys,time; "
                    "sys.stdout.write('hello__STOP__'); sys.stdout.flush(); "
                    f"time.sleep({delay}); "
                    "sys.stderr.write('late-stderr'); sys.stderr.flush()"
                )
                res = transport.ssh_run_stream(
                    host, "python3 -c " + repr_shell(script),
                    timeout_sec=5, max_output_bytes=4096, on_stdout=StopParser(),
                )
                self.assertTrue(res["stopped_early"])
                self.assertEqual(res["stderr"], b"late-stderr")
                self.assertEqual(res["returncode"], 0, "healthy fast command must exit naturally, not via SIGTERM")
                self.assertEqual(res["stdout"], b"")

        # Normal fast command whose callback stops on completion keeps natural return code.
        class FastParser:
            def __init__(self):
                self.done = False

            def feed(self, chunk):
                if b"ok" in chunk:
                    self.done = True
                return bytes(chunk)

        res_fast = transport.ssh_run_stream(
            host, "printf ok", timeout_sec=5, max_output_bytes=4096, on_stdout=FastParser(),
        )
        self.assertTrue(res_fast["stopped_early"])
        self.assertEqual(res_fast["returncode"], 0)
        self.assertEqual(res_fast["stdout"], b"ok")

        # Bytes after trailer-complete are not appended to user stdout.
        script_after = (
            "import sys,time; sys.stdout.write('before__STOP__'); sys.stdout.flush(); "
            "time.sleep(0.02); sys.stdout.write('AFTER'); sys.stdout.flush()"
        )
        res_after = transport.ssh_run_stream(
            host, "python3 -c " + repr_shell(script_after),
            timeout_sec=5, max_output_bytes=4096, on_stdout=StopParser(),
        )
        self.assertNotIn(b"AFTER", res_after["stdout"])

        # Continuous stderr flood after trailer-complete must not stall finally before killpg.
        flood_pidfile = self.tmp / "stderr-flood.pid"
        flood_script = (
            "import os; "
            f"open({str(flood_pidfile)!r}, 'w').write(str(os.getpid())); "
            "os.write(1, b'head__STOP__'); "
            "buf = b'E' * 65536; "
            "exec('while True:\\n try: os.write(2, buf)\\n except BrokenPipeError: break')"
        )
        t0 = time.monotonic()
        res_flood = transport.ssh_run_stream(
            host, "python3 -c " + repr_shell(flood_script),
            timeout_sec=1.5, max_output_bytes=4096, on_stdout=StopParser(),
        )
        elapsed_flood = time.monotonic() - t0
        self.assertLess(elapsed_flood, 2.0)
        self.assertTrue(res_flood["stopped_early"])
        self.assertTrue(res_flood["stderr_truncated"])
        self.assertTrue(flood_pidfile.is_file())
        flood_pid = int(flood_pidfile.read_text().strip())
        deadline_kill = time.monotonic() + 2.0
        still_alive = True
        while time.monotonic() < deadline_kill:
            try:
                os.kill(flood_pid, 0)
            except ProcessLookupError:
                still_alive = False
                break
            time.sleep(0.05)
        self.assertFalse(still_alive)

    def test_ssh_run_stream_writer_thread_immediate_exit_stress(self):
        host = {"name": "box", "ssh": "sim-box", "port": None, "ssh_mux": "off"}
        fast_bin = self.tmp / "fast-ssh-bin"
        fast_bin.mkdir()
        make_exec(fast_bin / "ssh", "#!/bin/sh\nexit 0\n")
        exceptions: list[threading.ExceptHookArgs] = []
        old_hook = threading.excepthook
        threading.excepthook = exceptions.append
        payload = b"z" * (1024 * 1024)
        try:
            with mock.patch.dict(os.environ, {"PATH": str(fast_bin) + os.pathsep + os.environ.get("PATH", "")}):
                for _ in range(100):
                    res = transport.ssh_run_stream(host, "true", stdin_bytes=payload, timeout_sec=5)
                    self.assertEqual(res["returncode"], 0)
                    self.assertFalse(res["timed_out"])
        finally:
            threading.excepthook = old_hook
        self.assertEqual(exceptions, [], f"writer thread raised: {[e.exc_value for e in exceptions]}")


def repr_shell(text: str) -> str:
    import shlex
    return shlex.quote(text)


class ShellPlaneTests(ShellTestBase):
    def test_shell_bash_and_dash_persistence_matrix(self):
        self.write_hosts(
            'schema_version = 2\n'
            'default_host = "bashbox"\n'
            '[hosts.bashbox]\nssh = "sim-bash"\nshell = "bash"\n'
            '[hosts.dashbox]\nssh = "sim-dash"\nshell = "sh"\n'
        )
        for idx, (host, expected_shell) in enumerate((("bashbox", "bash"), ("dashbox", "sh"))):
            with self.subTest(shell=expected_shell):
                sess = f"persist{idx}"
                outfile = self.tmp / f"redirect-{idx}.out"
                r = shell.op_shell(
                    'cd /tmp && export FOO=bar && export PATH="/custom:$PATH" && umask 027 && echo ok',
                    host=host, session=sess, config=self.config,
                )
                self.assertEqual((r["status"], r["shell"], r["exit_code"]), ("completed", expected_shell, 0))
                self.assertEqual(r["cwd"], "/tmp")
                self.assertEqual(r["umask"], "0027")
                self.assertIn("FOO", r["env_keys"])
                self.assertIn("PATH", r["env_keys"])
                self.assertTrue(r["state_updated"])
                self.assertEqual(r["env_capture"], "ok")
                r = shell.op_shell(
                    'pwd; echo "$FOO"; umask; case "$PATH" in /custom:*) echo path-ok;; *) echo path-bad;; esac',
                    host=host, session=sess, config=self.config,
                )
                self.assertEqual(r["stdout"], "/tmp\nbar\n0027\npath-ok\n")
                # non-zero exit commits state (including unset)
                r = shell.op_shell("unset FOO; false", host=host, session=sess, config=self.config)
                self.assertEqual((r["status"], r["exit_code"]), ("completed", 1))
                self.assertTrue(r["state_updated"])
                self.assertNotIn("FOO", r["env_keys"])
                self.assertIn("FOO", r["unset_keys"])
                r = shell.op_shell('echo "${FOO-unset}"', host=host, session=sess, config=self.config)
                self.assertEqual(r["stdout"], "unset\n")
                # exit N / set -e commit exact exit code
                r = shell.op_shell("exit 7", host=host, session=sess, config=self.config)
                self.assertEqual((r["status"], r["exit_code"], r["state_updated"]), ("completed", 7, True))
                r = shell.op_shell("set -e; false", host=host, session=sess, config=self.config)
                self.assertEqual((r["status"], r["exit_code"], r["state_updated"]), ("completed", 1, True))
                # IFS mutation is restored
                r = shell.op_shell("IFS=:", host=host, session=sess, config=self.config)
                self.assertEqual(r["status"], "completed")
                r = shell.op_shell("echo next-ok", host=host, session=sess, config=self.config)
                self.assertEqual(r["stdout"], "next-ok\n")
                # exec >/tmp/o leaves fd 9 protocol intact
                r = shell.op_shell(f"exec >{outfile}; echo file-out", host=host, session=sess, config=self.config)
                self.assertEqual((r["status"], r["stdout"], r["state_updated"]), ("completed", "", True))
                self.assertEqual(outfile.read_text(), "file-out\n")
                # trailer-less cases keep prev state and report explicit state_reason
                r = shell.op_shell("trap - EXIT; echo no-trap", host=host, session=sess, config=self.config)
                self.assertEqual((r["status"], r["exit_code"], r["state_updated"], r["state_reason"]), ("completed", 0, False, "trailer_missing"))
                self.assertEqual(r["stdout"], "no-trap\n")
                r = shell.op_shell("exec true", host=host, session=sess, config=self.config)
                self.assertEqual((r["status"], r["exit_code"], r["state_updated"], r["state_reason"]), ("completed", 0, False, "trailer_missing"))
                r = shell.op_shell("exec 9>&-; echo closed", host=host, session=sess, config=self.config)
                self.assertEqual((r["status"], r["exit_code"], r["state_updated"], r["state_reason"]), ("completed", 0, False, "trailer_missing"))
                self.assertEqual(r["stdout"], "closed\n")
                # stdin isolation: cat receives EOF from /dev/null
                r = shell.op_shell("cat", host=host, session=sess, config=self.config, timeout_sec=5)
                self.assertEqual((r["status"], r["exit_code"], r["stdout"]), ("completed", 0, ""))
                # background child holding stdout does not hang: trailer-first close
                t0 = time.monotonic()
                r = shell.op_shell("sleep 30 & echo bg", host=host, session=sess, config=self.config, timeout_sec=6)
                self.assertLess(time.monotonic() - t0, 2.5)
                self.assertEqual((r["status"], r["exit_code"], r["stdout"]), ("completed", 0, "bg\n"))
                # last state still /tmp (separate from earlier exec > file; previous state preserved through trap-less runs)
                r = shell.op_shell("pwd", host=host, session=sess, config=self.config)
                self.assertEqual(r["stdout"], "/tmp\n")

    def test_shell_auto_bash_first_fallback_and_no_retry_after_preamble(self):
        self.write_hosts(
            'schema_version = 2\ndefault_host = "box"\n'
            '[hosts.box]\nssh = "sim-box"\nshell = "auto"\n'
            '[hosts.nobash]\nssh = "sim-nobash"\nshell = "auto"\n'
        )
        self.clear_ssh_log()
        r = shell.op_shell("echo hi", host="box", config=self.config)
        self.assertEqual((r["status"], r["shell"], r["stdout"]), ("completed", "bash", "hi\n"))
        self.assertEqual(len(self.ssh_calls()), 1)
        self.clear_ssh_log()
        with mock.patch.dict(os.environ, {"FAKE_SSH_NO_BASH_HOSTS": "sim-nobash"}):
            r = shell.op_shell("echo hi", host="nobash", config=self.config)
        self.assertEqual((r["status"], r["shell"], r["stdout"]), ("completed", "sh", "hi\n"))
        cmds = [c["cmd"] for c in self.ssh_calls()]
        self.assertEqual(cmds, ["bash --noprofile --norc", "/bin/sh"])
        # Preamble received -> never fallback even if user exits 127 (normal host).
        self.clear_ssh_log()
        r = shell.op_shell("exit 127", host="box", config=self.config)
        self.assertEqual((r["status"], r["shell"], r["exit_code"]), ("completed", "bash", 127))
        self.assertEqual([c["cmd"] for c in self.ssh_calls()], ["bash --noprofile --norc"])

    def test_shell_auto_fallback_reports_final_sh_error_and_env_ssh_prefix_excluded(self):
        self.write_hosts(
            'schema_version = 2\ndefault_host = "auto"\n'
            '[hosts.auto]\nssh = "sim-auto"\nshell = "auto"\n'
            '[hosts.box]\nssh = "sim-box"\nshell = "bash"\n'
        )

        def fake_attempts(host_cfg, remote_command, **kwargs):
            if remote_command.startswith("bash "):
                time.sleep(0.02)
                return {
                    "returncode": 127, "stdout": b"", "stderr": b"bash: bash: command not found\n",
                    "timed_out": False, "stdout_bytes": 0, "stderr_bytes": 32,
                    "stdout_omitted_bytes": 0, "stderr_omitted_bytes": 0,
                }
            if remote_command == "/bin/sh":
                return {
                    "returncode": 1, "stdout": b"", "stderr": b"/bin/sh: 1: sh-boom: fatal\n",
                    "timed_out": False, "stdout_bytes": 0, "stderr_bytes": 29,
                    "stdout_omitted_bytes": 0, "stderr_omitted_bytes": 0,
                }
            return {
                "returncode": 1, "stdout": b"", "stderr": b"",
                "timed_out": False, "stdout_bytes": 0, "stderr_bytes": 0,
                "stdout_omitted_bytes": 0, "stderr_omitted_bytes": 0,
            }

        with mock.patch.object(shell, "ssh_run_stream", side_effect=fake_attempts):
            r = shell.op_shell("echo hi", host="auto", config=self.config)
        self.assertEqual((r["status"], r["state_reason"]), ("shell_unavailable", "shell_unavailable"))
        self.assertIn("sh-boom", r["error"])
        self.assertNotIn("bash: command not found", r["error"])
        self.assertTrue(r.get("_exec_failed"))
        # Env capture excludes the whole SSH_* prefix, not just three legacy variables.
        r = shell.op_shell(
            "export SSH_AUTH_SOCK=/tmp/fake-agent; export SSH_CONNECTION='1 2 3 4'; "
            "export SSH_CUSTOM=yes; export KEEP=1",
            host="box", session="envexclude", config=self.config,
        )
        self.assertEqual(r["status"], "completed")
        self.assertEqual(r["env_keys"], ["KEEP"])
        self.assertFalse(any(k.startswith("SSH_") for k in r["env_keys"]))
        self.assertEqual(r["unset_keys"], [])

    def test_shell_env_capture_unsupported_graceful_degradation(self):
        self.write_hosts('schema_version = 2\ndefault_host = "box"\n[hosts.box]\nssh = "sim-box"\nshell = "bash"\n')
        with mock.patch.dict(os.environ, {"FAKE_SSH_ENV0_FAIL": "1"}):
            r = shell.op_shell("cd /tmp && export FOO=bar && umask 027", session="e0", config=self.config)
            self.assertEqual((r["status"], r["env_capture"], r["state_updated"]), ("completed", "unsupported", True))
            self.assertEqual((r["cwd"], r["umask"], r["env_keys"]), ("/tmp", "0027", []))
            r = shell.op_shell('pwd; echo "${FOO-unset}"; umask', session="e0", config=self.config)
            self.assertEqual(r["status"], "completed")
            self.assertEqual(r["stdout"], "/tmp\nunset\n0027\n")
            self.assertEqual(r["env_capture"], "unsupported")

    def test_shell_quoting_injection_non_utf8_env_and_fake_markers(self):
        self.write_hosts('schema_version = 2\ndefault_host = "box"\n[hosts.box]\nssh = "sim-box"\nshell = "bash"\n')
        sentinel = self.tmp / "pwned"
        cmd = (
            "printf '%s\\n' \"a'b\\\"c\"; "
            f"echo '$(touch {sentinel})'; "
            "printf 'line1\\nline2\\n'"
        )
        r = shell.op_shell(cmd, session="q1", config=self.config)
        self.assertEqual((r["status"], r["exit_code"]), ("completed", 0))
        self.assertFalse(sentinel.exists(), "shell quoting allowed command injection")
        self.assertIn("a'b\"c\n", r["stdout"])
        self.assertIn(f"$(touch {sentinel})\n", r["stdout"])
        self.assertIn("line1\nline2\n", r["stdout"])
        # Non-UTF-8 env value survives baseline-delta storage and round-trip byte-exact.
        raw_val = b"a\xffb\n'q"
        r = shell.op_shell(
            "export PERSIST=\"$BIN\"; printf '%s' \"$BIN\" >/dev/null",
            session="bin1", env_vars={"BIN": os.fsdecode(raw_val)}, config=self.config,
        )
        self.assertEqual(r["status"], "completed")
        self.assertIn("PERSIST", r["env_keys"])
        r = shell.op_shell("printf '%s' \"$PERSIST\" | od -An -tx1", session="bin1", config=self.config)
        self.assertEqual(r["status"], "completed")
        self.assertEqual(r["stdout"].split(), ["61", "ff", "62", "0a", "27", "71"])
        # Fake protocol marker lines in stdout are treated as user output.
        fake = "0123456789abcdef0123456789abcdef"
        cmd = (
            f"printf '__RRv1:P:{fake}\\n'; printf '__RRv1:E:{fake}\\n'; echo real"
        )
        r = shell.op_shell(cmd, session="q1", config=self.config)
        self.assertEqual((r["status"], r["exit_code"], r["state_updated"]), ("completed", 0, True))
        self.assertIn(f"__RRv1:P:{fake}\n__RRv1:E:{fake}\nreal\n", r["stdout"])
        # Invalid platform shell policy validation
        with self.assertRaises(ValueError):
            shell.op_shell("", config=self.config)
        with self.assertRaises(ValueError):
            shell.op_shell("echo hi", cwd="relative/path", config=self.config)

    def test_shell_10mib_head_tail_truncation_exact_totals(self):
        self.write_hosts('schema_version = 2\ndefault_host = "box"\n[hosts.box]\nssh = "sim-box"\nshell = "bash"\n')
        cmd = "python3 -c " + repr_shell("import sys; sys.stdout.write('A' * 10485760)")
        r = shell.op_shell(cmd, session="bigout", max_output_bytes=4096, timeout_sec=30, config=self.config)
        self.assertEqual((r["status"], r["exit_code"]), ("completed", 0))
        self.assertEqual(r["stdout_bytes"], 10485760)
        self.assertTrue(r["stdout_truncated"])
        self.assertGreater(r["stdout_omitted_bytes"], 0)
        self.assertLessEqual(len(r["stdout"].encode("utf-8")), 4096)
        self.assertIn(f"... [remote-run: omitted {r['stdout_omitted_bytes']} bytes] ...", r["stdout"])
        self.assertTrue(r["stdout"].startswith("AAAA"))
        self.assertTrue(r["stdout"].endswith("AAAA"))
        self.assertTrue(r["state_updated"])

    def test_shell_timeout_local_deadline_and_transport_vs_remote_255(self):
        # op_shell timeout enforces a hard local wall-clock deadline and kills the
        # local SSH client group (fake ssh executes the remote command locally in
        # that group). Detached/nohup remote processes may survive channel close;
        # managed remote_exec --timeout is the enforced remote PGID cleanup path.
        self.write_hosts(
            'schema_version = 2\ndefault_host = "box"\n'
            '[hosts.box]\nssh = "sim-box"\nshell = "bash"\n'
            '[hosts.dead]\nssh = "sim-dead"\nshell = "bash"\n'
        )
        pidfile = self.tmp / "shell-child.pid"
        with mock.patch.dict(os.environ, {"FAKE_SSH_CWD": str(self.tmp)}):
            r = shell.op_shell(f"echo $$ > {pidfile}; sleep 30", timeout_sec=0.4, config=self.config)
        self.assertEqual((r["status"], r["timed_out"], r["state_updated"], r["state_reason"]), ("timed_out", True, False, "timed_out"))
        self.assertTrue(r.get("_exec_failed"))
        self.assertLess(r["duration_sec"], 2.5)
        self.assertTrue(pidfile.is_file(), "shell timeout test command did not record its PID")
        pid = int(pidfile.read_text().strip())
        deadline = time.monotonic() + 2.0
        alive = True
        while time.monotonic() < deadline:
            try:
                os.kill(pid, 0)
            except ProcessLookupError:
                alive = False
                break
            time.sleep(0.05)
        self.assertFalse(alive)
        with mock.patch.dict(os.environ, {"FAKE_SSH_DEAD_HOSTS": "sim-dead"}):
            r = shell.op_shell("echo hi", host="dead", config=self.config)
        self.assertEqual((r["status"], r["exit_code"], r["state_updated"], r["state_reason"]), ("transport_error", None, False, "transport_error"))
        self.assertTrue(r.get("_exec_failed"))
        self.assertIn("Connection timed out", r["error"])
        r = shell.op_shell("exit 255", config=self.config)
        self.assertEqual((r["status"], r["exit_code"]), ("completed", 255))
        self.assertNotIn("_exec_failed", r)

    def test_shell_managed_root_cwd_guard_and_zero_footprint(self):
        remote_root = self.tmp / "managed-root"
        self.write_hosts(
            'schema_version = 2\ndefault_host = "box"\n'
            f'[hosts.box]\nssh = "sim-box"\nshell = "bash"\nroot = "{remote_root}"\n'
        )
        self.clear_ssh_log()
        r = shell.op_shell("echo hi", session="clean", config=self.config)
        self.assertEqual(r["status"], "completed")
        self.assertFalse(remote_root.exists(), "direct shell plane must not create remote root files/dirs")
        self.clear_ssh_log()
        for sub in ("projects", "runs", "locks", "sessions", "cache"):
            for cwd in (f"{remote_root}/{sub}", f"{remote_root}/{sub}/nested"):
                with self.assertRaisesRegex(ValueError, "remote_exec") as ctx:
                    shell.op_shell("pwd", cwd=str(cwd), config=self.config)
                self.assertIn("advisory", str(ctx.exception).lower())
        self.assertEqual(self.ssh_calls(), [], "managed-root guard must reject before any SSH call")
        allowed = self.tmp / "allowed-cwd"
        allowed.mkdir()
        r = shell.op_shell("pwd", cwd=str(allowed), config=self.config)
        self.assertEqual((r["status"], r["cwd"]), ("completed", str(allowed)))

    def test_shell_session_store_permissions_symlink_oversize_redaction_endpoint_pin(self):
        self.write_hosts('schema_version = 2\ndefault_host = "box"\n[hosts.box]\nssh = "sim-a"\nshell = "bash"\n')
        secret = "supersecretvalue-xyz"
        r = shell.op_shell(f"cd /tmp && export SECRET={secret}", session="s1", config=self.config)
        self.assertEqual(r["status"], "completed")
        config_id = shell.shell_config_id(self.config)
        sdir = forward_state = shell.shell_state_dir(config_id, "box")
        self.assertTrue(sdir.is_dir())
        for p in (sdir, sdir.parent, sdir.parent.parent, sdir.parent.parent.parent):
            self.assertEqual(stat.S_IMODE(p.stat().st_mode), 0o700, str(p))
        state_file = sdir / "s1.json"
        self.assertEqual(stat.S_IMODE(state_file.stat().st_mode), 0o600)
        self.assertEqual(stat.S_IMODE((sdir / "s1.lock").stat().st_mode), 0o600)
        self.assertNotIn(secret, json.dumps(r))
        self.assertNotIn(secret, json.dumps(shell.list_shell_sessions(
            {"name": "box", "ssh": "sim-a", "port": None, "root": cfg.DEFAULT_REMOTE_ROOT},
            config_id, self.config,
        )))
        # list via service offline without ssh_call
        with mock.patch.object(svc, "ssh_call", side_effect=AssertionError("list must be offline")):
            listing = svc.op_session("list", scope="shell", host="box", config=self.config)
        self.assertEqual(listing["scope"], "shell")
        row = listing["sessions"][0]
        self.assertEqual(row["env_keys"], ["SECRET"])
        self.assertNotIn(secret, json.dumps(listing))
        self.assertTrue(row["endpoint_matches"])
        # symlink and oversize refusal
        bad = sdir / "bad.json"
        target = self.tmp / "outside.json"
        target.write_text('{"host_endpoint":"sim-a|"}')
        bad.symlink_to(target)
        with self.assertRaisesRegex(ValueError, "symlink"):
            shell.op_shell("echo hi", session="bad", config=self.config)
        big = sdir / "big.json"
        big.write_text("{" + " " * (300 * 1024) + "}")
        with self.assertRaisesRegex(ValueError, "oversize"):
            shell.op_shell("echo hi", session="big", config=self.config)
        with self.assertRaisesRegex(ValueError, "symlink"):
            shell.list_shell_sessions(
                {"name": "box", "ssh": "sim-a", "port": None, "root": cfg.DEFAULT_REMOTE_ROOT}, config_id, self.config,
            )
        bad.unlink()
        big.unlink()
        # endpoint pinning: ssh change keeps config_id (stable path hash) but ignores old env/cwd
        self.write_hosts('schema_version = 2\ndefault_host = "box"\n[hosts.box]\nssh = "sim-b"\nshell = "bash"\n')
        with mock.patch.object(svc, "ssh_call", side_effect=AssertionError("offline")):
            listing2 = svc.op_session("list", scope="shell", host="box", config=self.config)
        self.assertFalse(listing2["sessions"][0]["endpoint_matches"])
        self.assertEqual(listing2["sessions"][0]["reset_reason"], "endpoint_changed")
        r = shell.op_shell('pwd; echo "SECRET=${SECRET-unset}"', session="s1", config=self.config)
        self.assertEqual(r["status"], "completed")
        self.assertEqual(r["reset_reason"], "endpoint_changed")
        self.assertEqual(r["stdout"], f"{self.home}\nSECRET=unset\n")
        self.assertEqual(r["env_keys"], [])

    def test_shell_concurrent_flock_serialization_and_session_reset(self):
        self.write_hosts('schema_version = 2\ndefault_host = "box"\n[hosts.box]\nssh = "sim-box"\nshell = "bash"\n')
        config_id = shell.shell_config_id(self.config)
        # Simulate busy session lock
        lock_path = shell.session_lock_path(config_id, "box", "busy")
        lock_path.parent.mkdir(parents=True, exist_ok=True)
        lock_path.parent.chmod(0o700)
        held = open_lock(lock_path)
        try:
            import fcntl
            fcntl.flock(held, fcntl.LOCK_EX | fcntl.LOCK_NB)
            t0 = time.monotonic()
            r = shell.op_shell("echo hi", session="busy", timeout_sec=0.25, config=self.config)
            self.assertGreaterEqual(time.monotonic() - t0, 0.2)
            self.assertEqual((r["status"], r["timed_out"], r["error"], r["state_reason"]), ("timed_out", True, "session_busy", "session_busy"))
            self.assertTrue(r.get("_exec_failed"))
            with self.assertRaisesRegex(ValueError, "session_busy"):
                svc.op_session("reset", name="busy", scope="shell", host="box", config=self.config)
        finally:
            held.close()
        # Concurrent same-session invocations serialize; second sees first's committed state.
        marker = self.tmp / "first-started"
        cmd1 = f"touch {marker}; sleep 0.4; export X=one; echo one"
        with ThreadPoolExecutor(max_workers=2) as pool:
            fut1 = pool.submit(shell.op_shell, cmd1, host="box", session="conc", config=self.config)
            deadline = time.monotonic() + 3.0
            while not marker.exists() and time.monotonic() < deadline:
                time.sleep(0.02)
            fut2 = pool.submit(shell.op_shell, 'echo "X=$X"', host="box", session="conc", config=self.config)
            r1, r2 = fut1.result(), fut2.result()
        self.assertEqual(r1["stdout"], "one\n")
        self.assertEqual(r2["stdout"], "X=one\n")
        # unified session list/reset offline
        with mock.patch.object(svc, "ssh_call", side_effect=AssertionError("offline")):
            listing = svc.op_session("list", scope="shell", host="box", config=self.config)
            self.assertIn("conc", [s["name"] for s in listing["sessions"]])
            reset = svc.op_session("reset", name="conc", scope="shell", host="box", config=self.config)
            self.assertTrue(reset["reset"])
            self.assertTrue(reset["existed"])
            after = svc.op_session("list", scope="shell", host="box", config=self.config)
            self.assertEqual([s["name"] for s in after["sessions"]], [])

    def test_shell_timeout_budget_shared_across_lock_retry_and_stage2(self):
        self.write_hosts(
            'schema_version = 2\ndefault_host = "box"\n'
            '[hosts.box]\nssh = "sim-box"\nshell = "bash"\n'
            '[hosts.auto]\nssh = "sim-auto"\nshell = "auto"\n'
        )
        import fcntl
        config_id = shell.shell_config_id(self.config)
        lock_path = shell.session_lock_path(config_id, "box", "budget")
        lock_path.parent.mkdir(parents=True, exist_ok=True)
        lock_path.parent.chmod(0o700)
        held = open_lock(lock_path)
        try:
            fcntl.flock(held, fcntl.LOCK_EX | fcntl.LOCK_NB)

            def release_soon():
                time.sleep(0.35)
                try:
                    fcntl.flock(held, fcntl.LOCK_UN)
                    held.close()
                except OSError:
                    pass

            releaser = threading.Thread(target=release_soon, daemon=True)
            releaser.start()
            seen: list[float] = []

            def spy(*args, **kwargs):
                seen.append(float(kwargs["timeout_sec"]))
                return transport.ssh_run_stream(*args, **kwargs)

            with mock.patch.object(shell, "ssh_run_stream", side_effect=spy):
                t0 = time.monotonic()
                r = shell.op_shell("echo hi", session="budget", timeout_sec=1.0, config=self.config)
                elapsed = time.monotonic() - t0
            releaser.join(timeout=1.0)
            self.assertEqual((r["status"], r["stdout"]), ("completed", "hi\n"))
            self.assertEqual(len(seen), 1)
            self.assertLess(seen[0], 0.8, f"lock wait was not subtracted from SSH budget: {seen}")
            self.assertGreater(seen[0], 0.2)
            self.assertLess(elapsed, 0.95)
        finally:
            try:
                held.close()
            except OSError:
                pass

        # auto bash -> /bin/sh retry shares one wall-clock deadline
        calls: list[tuple[str, float]] = []

        def fallback_budget(*args, **kwargs):
            host_cfg, remote_command = args[0], args[1]
            timeout_sec = float(kwargs["timeout_sec"])
            calls.append((remote_command, timeout_sec))
            if remote_command.startswith("bash "):
                time.sleep(0.3)
                return {
                    "returncode": 127, "stdout": b"", "stderr": b"bash: bash: command not found\n",
                    "timed_out": False, "stdout_bytes": 0, "stderr_bytes": 29,
                    "stdout_omitted_bytes": 0, "stderr_omitted_bytes": 0,
                }
            time.sleep(timeout_sec)
            return {
                "returncode": None, "stdout": b"", "stderr": b"",
                "timed_out": True, "stdout_bytes": 0, "stderr_bytes": 0,
                "stdout_omitted_bytes": 0, "stderr_omitted_bytes": 0,
                "duration_sec": timeout_sec,
            }

        with mock.patch.object(shell, "ssh_run_stream", side_effect=fallback_budget):
            t0 = time.monotonic()
            r2 = shell.op_shell("echo hi", host="auto", timeout_sec=1.0, config=self.config)
            elapsed2 = time.monotonic() - t0
        self.assertEqual([c[0] for c in calls], ["bash --noprofile --norc", "/bin/sh"])
        self.assertLessEqual(calls[0][1], 1.0)
        self.assertLess(calls[1][1], 0.8, f"retry received full instead of remaining budget: {calls}")
        self.assertLess(elapsed2, 1.3)
        self.assertEqual((r2["status"], r2["timed_out"], r2["exit_code"]), ("timed_out", True, None))
        self.assertEqual((r2["state_updated"], r2["state_reason"]), (False, "timed_out"))
        self.assertTrue(r2.get("_exec_failed"))

    def test_shell_trailer_missing_transport_errors_and_protocol_parser(self):
        self.write_hosts(
            'schema_version = 2\ndefault_host = "drop"\n'
            '[hosts.drop]\nssh = "sim-drop"\nshell = "bash"\n'
            '[hosts.partial]\nssh = "sim-partial"\nshell = "bash"\n'
        )
        with mock.patch.dict(os.environ, {"FAKE_SSH_MID_DROP_HOSTS": "sim-drop"}):
            r = shell.op_shell("echo hi", host="drop", session="drop1", config=self.config)
        self.assertEqual(r["status"], "transport_error")
        self.assertIsNone(r["exit_code"])
        self.assertFalse(r["state_updated"])
        self.assertEqual(r["state_reason"], "transport_error")
        self.assertTrue(r.get("_exec_failed"))
        self.assertIn("Connection reset", r["error"])
        state_path = shell.session_file_path(
            shell.shell_config_id(self.config), "drop", "drop1",
        )
        self.assertFalse(state_path.exists(), "transport error must not commit session state")
        # CLI JSON + raw propagation (exit 1, structured envelope)
        env = {"FAKE_SSH_MID_DROP_HOSTS": "sim-drop"}
        js = self.cli("shell", "--host", "drop", "--json", "echo hi", env=env)
        self.assertEqual(js.returncode, 1)
        self.assertEqual(json.loads(js.stdout)["status"], "transport_error")
        raw = self.cli("shell", "--host", "drop", "echo hi", env=env)
        self.assertEqual(raw.returncode, 1)
        self.assertIn("Connection reset", raw.stderr)

        with mock.patch.dict(os.environ, {"FAKE_SSH_PARTIAL_TRAILER_HOSTS": "sim-partial"}):
            rp = shell.op_shell("echo hi", host="partial", config=self.config)
        self.assertEqual((rp["status"], rp["exit_code"], rp["state_reason"]), ("transport_error", None, "transport_error"))
        self.assertTrue(rp.get("_exec_failed"))
        self.assertIn("incomplete protocol trailer", rp["error"])

        # Direct parser validation: malformed headers/versions/lengths fail closed.
        nonce = "a" * 32
        p_bad_json = shell.ShellProtocolParser(nonce)
        p_bad_json.feed(f"__RRv1:P:{nonce}\n{{bad json\n".encode())
        self.assertTrue(p_bad_json.done)
        self.assertIn("invalid protocol header", p_bad_json.protocol_error)
        p_version = shell.ShellProtocolParser(nonce)
        p_version.feed(
            f"__RRv1:P:{nonce}\n".encode()
            + b'{"v":2,"baseline_env_len":0,"env_state":"disabled"}\n'
        )
        self.assertIn("unsupported protocol version", p_version.protocol_error)
        p_len = shell.ShellProtocolParser(nonce)
        p_len.feed(
            f"__RRv1:P:{nonce}\n".encode()
            + b'{"v":1,"baseline_env_len":999999999,"env_state":"ok"}\n'
        )
        self.assertIn("invalid baseline_env_len", p_len.protocol_error)
        p_trailer = shell.ShellProtocolParser(nonce)
        p_trailer.feed(
            f"__RRv1:P:{nonce}\n".encode()
            + b'{"v":1,"baseline_env_len":0,"env_state":"disabled"}\n'
            + b"user"
            + f"__RRv1:E:{nonce}\n".encode()
            + b'{"v":1,"exit":256,"cwd_len":0,"after_env_len":0,"umask":"0022","cwd_fallback":false,"cwd_error":null,"env_state":"disabled"}\n'
        )
        self.assertIn("invalid trailer exit", p_trailer.protocol_error)
        p_partial = shell.ShellProtocolParser(nonce)
        user_out = p_partial.feed(
            f"__RRv1:P:{nonce}\n".encode()
            + b'{"v":1,"baseline_env_len":0,"env_state":"disabled"}\n'
            + b"hi"
            + f"__RRv1:E:{nonce}\n".encode()
            + b'{"v":1,"exit":0'
        )
        self.assertEqual(user_out, b"hi")
        self.assertEqual(p_partial.finish(), b"")
        self.assertTrue(p_partial.protocol_tail_incomplete)
        self.assertFalse(p_partial.done)

    def test_shell_command_size_cap_service_cli_mcp(self):
        self.write_hosts('schema_version = 2\ndefault_host = "box"\n[hosts.box]\nssh = "sim-box"\nshell = "bash"\n')
        exact = "true" + " " * (shell.MAX_SHELL_COMMAND_BYTES - 4)
        self.assertEqual(len(exact.encode("utf-8")), shell.MAX_SHELL_COMMAND_BYTES)
        r = shell.op_shell(exact, config=self.config)
        self.assertEqual((r["status"], r["exit_code"]), ("completed", 0))
        too_long = "true" + " " * (shell.MAX_SHELL_COMMAND_BYTES - 3)
        self.clear_ssh_log()
        with self.assertRaisesRegex(ValueError, "65536"):
            shell.op_shell(too_long, config=self.config)
        self.assertEqual(self.ssh_calls(), [], "oversize command must be rejected before SSH")
        with self.assertRaisesRegex(ValueError, "NUL"):
            shell.op_shell("a\0b", config=self.config)
        with self.assertRaisesRegex(ValueError, "BAD-KEY"):
            shell.op_shell("true", env_vars={"BAD-KEY": "x"}, config=self.config)
        # CLI honors the same cap; validation errors under --json are structured envelopes.
        js_ok = self.cli("shell", "--host", "box", "--json", exact)
        self.assertEqual(js_ok.returncode, 0, js_ok.stderr)
        self.assertEqual(json.loads(js_ok.stdout)["status"], "completed")
        js_bad = self.cli("shell", "--host", "box", "--json", too_long)
        self.assertEqual(js_bad.returncode, 1)
        bad_payload = json.loads(js_bad.stdout)
        self.assertEqual(bad_payload["status"], "invalid_request")
        self.assertIn("65536", bad_payload["error"])
        # Other validation/config failures emit JSON invalid_request too.
        for argv, needle in (
            (["shell", "--host", "box", "--json", "--max-output-bytes", "10", "echo hi"], "max_output_bytes"),
            (["shell", "--host", "box", "--json", "--env", "BADENV", "echo hi"], "--env"),
            (["shell", "--host", "box", "--json", "--cwd", "/definitely/missing/cwd", "pwd"], "cwd_not_found"),
        ):
            proc = self.cli(*argv)
            if needle == "cwd_not_found":
                # cwd_not_found is a completed-envelope runtime refusal, not validation.
                self.assertEqual(proc.returncode, 1)
                self.assertEqual(json.loads(proc.stdout)["status"], "cwd_not_found")
            else:
                self.assertEqual(proc.returncode, 1, (argv, proc.stdout, proc.stderr))
                self.assertEqual(json.loads(proc.stdout)["status"], "invalid_request")
                self.assertIn(needle, json.loads(proc.stdout)["error"])
        # Raw mode validation failure remains plain stderr, exit 1.
        raw_bad = self.cli("shell", "--host", "box", "--max-output-bytes", "10", "echo hi")
        self.assertEqual(raw_bad.returncode, 1)
        self.assertEqual(raw_bad.stdout, "")
        self.assertIn("remote-run:", raw_bad.stderr)

    def test_shell_managed_root_cwd_wrapper_and_local_alias_parity(self):
        # Local guard catches tilde/absolute aliases in both directions without false positives.
        for root, cwd in (
            ("/srv/rr-root", "~/rr-root/projects"),
            ("~/rr-root", "/srv/rr-root/projects"),
            ("/srv/rr-root", "~/rr-root/projects/nested"),
        ):
            with self.subTest(root=root, cwd=cwd):
                with self.assertRaisesRegex(ValueError, "remote_exec"):
                    shell._effective_cwd_guard({"root": root}, cwd)
        shell._effective_cwd_guard({"root": "/srv/rr-root"}, "/tmp/allowed-cwd")
        shell._effective_cwd_guard({"root": "~/.local/share/remote-run-v2"}, "/opt/other/remote-run-v2/projects")
        shell._effective_cwd_guard({"root": "/srv/remote-run/v2"}, "~/v2/projects")
        with self.assertRaisesRegex(ValueError, "remote_exec"):
            shell._effective_cwd_guard({"root": "~/.local/share/remote-run-v2"}, "/home/bob/.local/share/remote-run-v2/projects")
        self.write_hosts(
            'schema_version = 2\ndefault_host = "box"\n'
            '[hosts.box]\nssh = "sim-box"\nshell = "bash"\nroot = "~/managed-root"\n'
        )
        managed = self.home / "managed-root"
        target = managed / "projects" / "p1"
        target.mkdir(parents=True)
        alias = self.tmp / "cwd-alias"
        alias.symlink_to(target)
        sentinel = self.tmp / "wrapper-guard-ran"
        with self.assertRaisesRegex(ValueError, "remote_exec"):
            shell.op_shell(f"touch {sentinel}", cwd=str(alias), config=self.config)
        self.assertFalse(sentinel.exists(), "wrapper managed-root refusal must run before user command")
        # Surface the wrapper refusal to MCP/CLI as an error (invalid_request under --json).
        proc = self.cli("shell", "--host", "box", "--json", "--cwd", str(alias), f"touch {sentinel}")
        self.assertEqual(proc.returncode, 1)
        self.assertEqual(json.loads(proc.stdout)["status"], "invalid_request")
        self.assertIn("remote_exec", json.loads(proc.stdout)["error"])
        self.assertFalse(sentinel.exists())
        # Non-managed physical cwd works and special characters quote safely.
        special = self.tmp / "sp ace'q$x`b`^z"
        special.mkdir()
        r = shell.op_shell("pwd", cwd=str(special), config=self.config)
        self.assertEqual((r["status"], r["exit_code"]), ("completed", 0))
        self.assertEqual(r["cwd"], str(special))
        self.assertEqual(r["stdout"], str(special) + "\n")

    def test_shell_session_corruption_permissions_tightening_and_broken_symlink(self):
        self.write_hosts('schema_version = 2\ndefault_host = "box"\n[hosts.box]\nssh = "sim-box"\nshell = "bash"\n')
        config_id = shell.shell_config_id(self.config)
        # Pre-existing permissive intermediates are tightened to 0700 all the way up.
        owned_chain = [
            transport.local_state_dir("shell").parent,
            transport.local_state_dir("shell"),
            transport.local_state_dir("shell") / config_id,
            shell.shell_state_dir(config_id, "box"),
        ]
        for path in owned_chain:
            path.mkdir(parents=True, exist_ok=True)
            path.chmod(0o755)
        r = shell.op_shell("export A=1", session="perm", config=self.config)
        self.assertEqual(r["status"], "completed")
        for path in owned_chain:
            self.assertEqual(stat.S_IMODE(path.stat().st_mode), 0o700, str(path))
        sdir = shell.shell_state_dir(config_id, "box")
        state_file = sdir / "perm.json"
        self.assertEqual(stat.S_IMODE(state_file.stat().st_mode), 0o600)
        # Permissive state file (group/world bits) is a security refusal, not self-healing.
        state_file.chmod(0o644)
        with self.assertRaisesRegex(ValueError, "permissions"):
            shell.op_shell("echo hi", session="perm", config=self.config)
        with self.assertRaisesRegex(ValueError, "permissions"):
            shell.list_shell_sessions(
                {"name": "box", "ssh": "sim-box", "port": None, "root": cfg.DEFAULT_REMOTE_ROOT},
                config_id, self.config,
            )
        state_file.chmod(0o600)
        # Ownership refusal is distinct from structural corruption.
        with mock.patch.object(shell.os, "geteuid", return_value=os.geteuid() + 1):
            with self.assertRaisesRegex(ValueError, "ownership"):
                shell._read_session_file(state_file)
        # Invalid JSON, non-object JSON, and invalid UTF-8 all self-heal with reset_reason corrupt_state.
        for raw_bytes in (b"{not json", b"[]", b"\xff\xfe"):
            state_file.write_bytes(raw_bytes)
            state_file.chmod(0o600)
            listing = shell.list_shell_sessions(
                {"name": "box", "ssh": "sim-box", "port": None, "root": cfg.DEFAULT_REMOTE_ROOT},
                config_id, self.config,
            )
            row = next(s for s in listing["sessions"] if s["name"] == "perm")
            self.assertEqual(row["status"], "corrupt", raw_bytes)
            self.assertIn("error", row)
            healed = shell.op_shell("echo healed", session="perm", config=self.config)
            self.assertEqual((healed["status"], healed["stdout"]), ("completed", "healed\n"))
            self.assertEqual(healed["reset_reason"], "corrupt_state")
            self.assertEqual(healed["env_keys"], [])
            persisted = json.loads(state_file.read_text(encoding="utf-8"))
            self.assertIsInstance(persisted, dict)
        # Broken-symlink state directory is refused consistently by reset/list/shell.
        self.write_hosts('schema_version = 2\ndefault_host = "lbox"\n[hosts.lbox]\nssh = "sim-box"\nshell = "bash"\n')
        ldir = shell.shell_state_dir(config_id, "lbox")
        ldir.symlink_to(self.tmp / "missing-state-target")
        with self.assertRaisesRegex(ValueError, "symlink"):
            svc.op_session("reset", name="x", scope="shell", host="lbox", config=self.config)
        with self.assertRaisesRegex(ValueError, "symlink"):
            svc.op_session("list", scope="shell", host="lbox", config=self.config)
        with self.assertRaisesRegex(ValueError, "symlink"):
            shell.op_shell("echo hi", session="x", host="lbox", config=self.config)

    def test_shell_session_cwd_fallback_explicit_missing_and_host_path_precedence(self):
        self.write_hosts(
            'schema_version = 2\ndefault_host = "box"\n'
            '[hosts.box]\nssh = "sim-box"\nshell = "bash"\npath = ["/opt/first"]\n'
        )
        gone = self.tmp / "gone-cwd"
        gone.mkdir()
        r = shell.op_shell(f"cd {gone} && export X=1", session="cwdtest", config=self.config)
        self.assertEqual((r["status"], r["cwd"]), ("completed", str(gone)))
        gone.rmdir()
        r = shell.op_shell("pwd", session="cwdtest", config=self.config)
        self.assertEqual(r["status"], "completed")
        self.assertTrue(r["cwd_fallback"])
        self.assertTrue(any("fell back" in w for w in r["warnings"]))
        self.assertEqual(r["cwd"], str(self.home))
        self.assertEqual(r["stdout"], str(self.home) + "\n")
        state_path = shell.session_file_path(shell.shell_config_id(self.config), "box", "cwdtest")
        before = state_path.read_text(encoding="utf-8")
        r_missing = shell.op_shell("pwd", session="cwdtest", cwd="/definitely/missing/cwd", config=self.config)
        self.assertEqual((r_missing["status"], r_missing["exit_code"], r_missing["state_updated"]), ("cwd_not_found", 1, False))
        self.assertTrue(r_missing.get("_exec_failed"))
        self.assertEqual(state_path.read_text(encoding="utf-8"), before)
        # Saved session PATH wins over a later host.path change (documented env precedence).
        r = shell.op_shell('export PATH="/custom:$PATH"', session="pathtest", config=self.config)
        self.assertEqual(r["status"], "completed")
        self.assertIn("PATH", r["env_keys"])
        self.write_hosts(
            'schema_version = 2\ndefault_host = "box"\n'
            '[hosts.box]\nssh = "sim-box"\nshell = "bash"\npath = ["/opt/second"]\n'
        )
        r = shell.op_shell('printf "%s" "$PATH"', session="pathtest", config=self.config)
        self.assertEqual(r["status"], "completed")
        self.assertTrue(r["stdout"].startswith("/custom:"), r["stdout"])
        self.assertIn("/opt/first", r["stdout"])
        self.assertNotIn("/opt/second", r["stdout"])
        r_new = shell.op_shell('printf "%s" "$PATH"', config=self.config)
        self.assertTrue(r_new["stdout"].startswith("/opt/second:"), r_new["stdout"])


class ShellProbeDoctorTests(ShellTestBase):
    def test_shell_only_posix_probe_init_doctor_and_mixed_fleet(self):
        self.write_hosts(
            'schema_version = 2\ndefault_host = "shellbox"\n'
            '[hosts.shellbox]\nssh = "sim-shell"\n'
            '[hosts.managedbox]\nssh = "sim-managed"\n'
        )
        with mock.patch.dict(os.environ, {"FAKE_SSH_MINIMAL_HOSTS": "sim-shell"}):
            probe = svc.op_host_probe("sim-shell", config=self.config)
            self.assertEqual(probe["platform"], "posix")
            self.assertTrue(probe["shell_ready"])
            self.assertFalse(probe["managed_ready"])
            self.assertIn("tmux", probe["missing_tools"])
            self.assertIn("rsync", probe["missing_tools"])
            caps = probe["capabilities"]
            self.assertIsNone(caps["tools"]["python3"])
            self.assertFalse(caps["worker_ok"])
            self.assertTrue(caps["tools"]["env0"])
            self.assertFalse((self.home / ".local" / "share" / "remote-run-v2").exists())
            created = svc.op_init("sim-shell", name="shellnew", config=self.config)
            self.assertEqual(created["platform"], "posix")
            self.assertTrue(created["shell_ready"])
            self.assertFalse(created["managed_ready"])
            self.assertTrue(created["warnings"])
            self.assertIn("tmux", " ".join(created["warnings"]))
            self.assertIn("python3", " ".join(created["warnings"]))
            dh, hosts = cfg.load_hosts_config(self.config)
            self.assertIsNone(hosts["shellnew"]["gpu"])
            # doctor falls back after python3 bootstrap failure -> shell_ready (1 fallback probe)
            self.clear_ssh_log()
            doc = svc.op_doctor(host="shellnew", config=self.config)
            self.assertEqual((doc["status"], doc["platform"]), ("shell_ready", "posix"))
            self.assertNotIn("_exec_failed", doc)
            self.assertTrue(doc["missing_managed_tools"])
            self.assertTrue(doc["capabilities"]["shell_ready"])
            cmds = [c["cmd"] for c in self.ssh_calls()]
            self.assertGreaterEqual(sum(1 for c in cmds if "python3 -I -B" in c or c.startswith("import base64")), 1)
            self.assertEqual(sum(1 for c in cmds if c == "/bin/sh"), 1)
            # check failures -> checks_failed
            doc_bad = svc.op_doctor(
                host="shellnew", check_cmds=["sh", "definitely_missing_tool_xyz"],
                check_paths=["/tmp", "/definitely-missing-path-xyz"], config=self.config,
            )
            self.assertEqual(doc_bad["status"], "checks_failed")
            self.assertTrue(doc_bad.get("_exec_failed"))
            self.assertIn("definitely_missing_tool_xyz", doc_bad["failed_commands"])
            self.assertIn("/definitely-missing-path-xyz", doc_bad["missing_paths"])
            self.assertFalse((self.home / ".local" / "share" / "remote-run-v2").exists())

        # mixed doctor --all: managed ready + shell-only fallback => no top-level _exec_failed
        def fake_doctor_ssh(host_cfg, payload, **kwargs):
            if host_cfg["name"] == "managedbox":
                return {
                    "status": "ready",
                    "workspace_state": "none",
                    "resources": {"cpu_count": 8, "loadavg": [0.1, 0.2, 0.3], "ram_total_gib": 16.0, "ram_available_gib": 8.0},
                    "active_run_details": [],
                    "gpu": {"observed": [], "idle_gpu_count": 0, "gpu_idle": False, "max_idle_gpu_vram_mib": None},
                    "missing_tools": [], "failed_commands": [],
                }
            raise RuntimeError("ssh exited 127: /bin/sh: 1: python3: not found")

        with mock.patch.dict(os.environ, {"FAKE_SSH_MINIMAL_HOSTS": "sim-shell"}), \
             mock.patch.object(svc, "_doctor_ssh_call", side_effect=fake_doctor_ssh):
            fleet = svc.op_doctor(all_hosts=True, config=self.config)
        self.assertNotIn("_exec_failed", fleet)
        by = {h["host"]: h for h in fleet["hosts"]}
        self.assertEqual(by["managedbox"]["status"], "ready")
        self.assertEqual(by["shellbox"]["status"], "shell_ready")
        self.assertEqual(by["shellbox"]["platform"], "posix")

    def test_windows_readonly_probe_init_refusal_shell_and_doctor(self):
        def windows_dispatch(commands):
            calls = []
            def _run(host, cmd, **kwargs):
                calls.append(cmd)
                if cmd in ("/bin/sh", "bash --noprofile --norc") or cmd.startswith("bash "):
                    return {"returncode": 1, "stdout": b"", "stderr": b"'x' is not recognized as an internal or external command\n", "timed_out": False, "stdout_bytes": 0, "stderr_bytes": 60, "stdout_omitted_bytes": 0, "stderr_omitted_bytes": 0}
                return commands(cmd)
            return _run, calls

        ps_cmd = "powershell -NoProfile -NonInteractive -EncodedCommand "
        win_base = {
            "returncode": 0, "stderr": b"", "timed_out": False,
            "stdout_bytes": 10, "stderr_bytes": 0, "stdout_omitted_bytes": 0, "stderr_omitted_bytes": 0,
        }
        def make_res(stdout: bytes, rc: int = 0):
            return {**win_base, "returncode": rc, "stdout": stdout, "stdout_bytes": len(stdout)}
        def cmds_with(ps=True, pwsh=False, default_shell="cmd", reg="", cmd_ok=True):
            def _c(cmd):
                if cmd == "echo %OS%":
                    return make_res(b"Windows_NT\r\n" if default_shell == "cmd" else b"%OS%\r\n")
                if cmd == "cmd /c echo %OS%":
                    if not cmd_ok:
                        return make_res(b"'cmd' is not recognized\r\n", 1)
                    return make_res(b"Windows_NT\r\n")
                if cmd == "cmd /c ver":
                    if not cmd_ok:
                        return make_res(b"'cmd' is not recognized\r\n", 1)
                    return make_res(b"Microsoft Windows [Version 10.0.19045.0]\r\n")
                if cmd == r"reg query HKLM\SOFTWARE\OpenSSH /v DefaultShell":
                    if reg:
                        paths = {
                            "powershell": r"C:\Windows\System32\WindowsPowerShell\v1.0\powershell.exe",
                            "pwsh": r"C:\Program Files\PowerShell\7\pwsh.exe",
                            "cmd": r"C:\Windows\System32\cmd.exe",
                            "gitbash": r"C:\Program Files\Git\bin\bash.exe",
                        }
                        return make_res(
                            ("HKEY_LOCAL_MACHINE\\SOFTWARE\\OpenSSH\r\n"
                             "    DefaultShell    REG_SZ    " + paths[reg] + "\r\n").encode()
                        )
                    return make_res(b"ERROR: The system was unable to find the specified registry key or value.\r\n", 1)
                if cmd.startswith("powershell "):
                    return make_res(b"5.1.19041.0\r\n", 0) if ps else make_res(b"'powershell' is not recognized\r\n", 1)
                if cmd.startswith("pwsh "):
                    return make_res(b"7.4.1\r\n", 0) if pwsh else make_res(b"'pwsh' is not recognized\r\n", 1)
                return make_res(b"", 1)
            return _c

        host_cfg = {"name": "win", "ssh": "sim-win", "port": None, "root": cfg.DEFAULT_REMOTE_ROOT, "path": [], "gpu": None}
        dispatch, calls = windows_dispatch(cmds_with(ps=True, pwsh=False))
        with mock.patch.object(shell, "ssh_run_stream", side_effect=dispatch):
            caps = shell.probe_host_capabilities(host_cfg, root_cfg=cfg.DEFAULT_REMOTE_ROOT, paths=[])
        self.assertEqual(caps["platform"], "windows")
        self.assertFalse(caps["shell_ready"])
        self.assertFalse(caps["managed_ready"])
        self.assertEqual(caps["default_shell_hint"], "cmd")
        self.assertEqual(caps["windows"]["os_env"].strip(), "Windows_NT")
        self.assertEqual(caps["windows"]["powershell_version"], "5.1.19041.0")
        self.assertIsNone(caps["windows"]["pwsh_version"])
        self.assertEqual(caps["windows"]["available_shells"], {
            "powershell_version": "5.1.19041.0", "pwsh_version": None,
        })
        self.assertTrue(any("cmd /c echo %OS%" == c for c in calls))
        self.assertTrue(any("echo %OS%" == c for c in calls))
        self.assertTrue(any(c.startswith("reg query ") for c in calls))
        # cmd default is never overwritten by installed PowerShell/pwsh
        dispatch, _ = windows_dispatch(cmds_with(ps=True, pwsh=True, default_shell="cmd"))
        with mock.patch.object(shell, "ssh_run_stream", side_effect=dispatch):
            caps_both = shell.probe_host_capabilities(host_cfg, root_cfg=cfg.DEFAULT_REMOTE_ROOT, paths=[])
        self.assertEqual(caps_both["default_shell_hint"], "cmd")
        self.assertEqual(caps_both["windows"]["available_shells"]["pwsh_version"], "7.4.1")
        # Registry DefaultShell is authoritative (powershell / pwsh / gitbash)
        for reg, expect in (("powershell", "powershell"), ("pwsh", "pwsh"), ("gitbash", "gitbash")):
            dispatch, _ = windows_dispatch(cmds_with(ps=True, pwsh=True, default_shell="unknown", reg=reg))
            with mock.patch.object(shell, "ssh_run_stream", side_effect=dispatch):
                caps2 = shell.probe_host_capabilities(host_cfg, root_cfg=cfg.DEFAULT_REMOTE_ROOT, paths=[])
            self.assertEqual(caps2["default_shell_hint"], expect)
        # PowerShell/pwsh responding still detects Windows when cmd /c fails under a nonstandard shell
        dispatch, _ = windows_dispatch(cmds_with(ps=True, pwsh=False, default_shell="unknown", cmd_ok=False))
        with mock.patch.object(shell, "ssh_run_stream", side_effect=dispatch):
            caps_ps_only = shell.probe_host_capabilities(host_cfg, root_cfg=cfg.DEFAULT_REMOTE_ROOT, paths=[])
        self.assertEqual(caps_ps_only["platform"], "windows")
        self.assertEqual(caps_ps_only["default_shell_hint"], "unknown")
        self.assertEqual(caps_ps_only["windows"]["available_shells"]["powershell_version"], "5.1.19041.0")
        # MSYS/MINGW classification from Stage 1
        msys_out = (
            "RR\tbegin\t1\nRR\tuname_s\tMINGW64_NT-10.0-22621\nRR\tuname_r\t3.4.10\n"
            "RR\tarch\tx86_64\nRR\tos_name\tWindows Git Bash\nRR\tis_wsl\t0\n"
            "RR\ttool.sh\t/usr/bin/sh\nRR\ttool.bash\t/usr/bin/bash\nRR\troot_state\tpending\nRR\tend\t1\n"
        ).encode()
        def msys_run(host, cmd, **kwargs):
            return {**win_base, "returncode": 0, "stdout": msys_out, "stdout_bytes": len(msys_out)}
        with mock.patch.object(shell, "ssh_run_stream", side_effect=msys_run):
            caps_msys = shell.probe_host_capabilities(host_cfg, root_cfg=cfg.DEFAULT_REMOTE_ROOT, paths=[])
        self.assertEqual((caps_msys["platform"], caps_msys["os_family"]), ("windows", "windows"))
        self.assertEqual(caps_msys["default_shell_hint"], "gitbash")
        self.assertFalse(caps_msys["shell_ready"])
        # Stage 2 must NOT run on SSH 255 transport/auth failures
        def auth_fail(host, cmd, **kwargs):
            return {**win_base, "returncode": 255, "stdout": b"", "stderr": b"Permission denied (publickey)."}
        calls255 = []
        def auth_run(host, cmd, **kwargs):
            calls255.append(cmd)
            return auth_fail(host, cmd, **kwargs)
        with mock.patch.object(shell, "ssh_run_stream", side_effect=auth_run):
            with self.assertRaisesRegex(RuntimeError, "exited 255"):
                shell.probe_host_capabilities(host_cfg, root_cfg=cfg.DEFAULT_REMOTE_ROOT, paths=[])
        self.assertEqual(calls255, ["/bin/sh"])
        # init refusal on Windows
        self.write_hosts('schema_version = 2\ndefault_host = "win"\n[hosts.win]\nssh = "sim-win"\n')
        win_caps = caps
        with mock.patch.object(svc, "probe_host_capabilities", return_value=win_caps):
            with self.assertRaisesRegex(ValueError, "Phase 2"):
                svc.op_init("sim-win", name="winnew", config=self.config)
        dh, hosts = cfg.load_hosts_config(self.config)
        self.assertNotIn("winnew", hosts)
        # remote_shell -> unsupported_platform
        dispatch, _ = windows_dispatch(cmds_with(ps=True, pwsh=False))
        with mock.patch.object(shell, "ssh_run_stream", side_effect=dispatch):
            r = shell.op_shell("echo hi", host="win", config=self.config)
        self.assertEqual(r["status"], "unsupported_platform")
        self.assertEqual(r["platform"], "windows")
        self.assertEqual(r["default_shell_hint"], "cmd")
        self.assertTrue(r.get("_exec_failed"))
        # doctor -> windows_detected (single + all_hosts _exec_failed)
        with mock.patch.object(svc, "ssh_call", side_effect=RuntimeError("ssh exited 127: python3: not found")), \
             mock.patch.object(shell, "ssh_run_stream", side_effect=dispatch):
            doc = svc.op_doctor(host="win", config=self.config)
        self.assertEqual((doc["status"], doc["platform"]), ("windows_detected", "windows"))
        self.assertTrue(doc.get("_exec_failed"))
        self.assertIn("Windows", " ".join(doc.get("notes", [])))
        with mock.patch.object(svc, "ssh_call", side_effect=RuntimeError("ssh exited 127: python3: not found")), \
             mock.patch.object(shell, "ssh_run_stream", side_effect=dispatch):
            fleet = svc.op_doctor(all_hosts=True, config=self.config)
        self.assertTrue(fleet.get("_exec_failed"))
        self.assertEqual(fleet["hosts"][0]["status"], "windows_detected")

    def test_doctor_fallback_error_classification(self):
        self.assertFalse(svc._doctor_fallback_eligible(TimeoutError("timed out")))
        self.assertFalse(svc._doctor_fallback_eligible(RuntimeError("ssh exited 255: Permission denied (publickey).")))
        self.assertFalse(svc._doctor_fallback_eligible(RuntimeError("ssh exited 1: remote-run: clean worker refusal")))
        self.assertFalse(svc._doctor_fallback_eligible(RuntimeError("offline")))
        self.assertTrue(svc._doctor_fallback_eligible(RuntimeError("ssh exited 127: /bin/sh: 1: python3: not found")))
        self.assertTrue(svc._doctor_fallback_eligible(RuntimeError("ssh exited 1: python3: command not found")))
        # Narrowed classification: worker runtime tracebacks are never bootstrap fallbacks.
        worker_traceback = RuntimeError(
            'ssh exited 1: Traceback (most recent call last):\n'
            '  File "remote_worker.py", line 42, in <module>\n'
            'KeyError: "worker config not found"\n'
        )
        self.assertFalse(svc._doctor_fallback_eligible(worker_traceback))
        self.assertFalse(svc._doctor_fallback_eligible(
            RuntimeError("ssh exited 1: remote-run: Incompatible remote worker protocol reply")
        ))
        self.assertFalse(svc._doctor_fallback_eligible(
            RuntimeError('ssh exited 1: File "remote_worker.py", permission denied opening /tmp/x')
        ))
        # Genuine python3 bootstrap/version/permission failures still fall back.
        self.assertTrue(svc._doctor_fallback_eligible(
            RuntimeError("ssh exited 126: /bin/sh: 1: python3: Permission denied")
        ))
        self.assertTrue(svc._doctor_fallback_eligible(
            RuntimeError("ssh exited 1: 'python3' is not recognized as an internal or external command")
        ))
        self.assertTrue(svc._doctor_fallback_eligible(
            RuntimeError("ssh exited 1: python3 : The term 'python3' is not recognized")
        ))
        self.assertTrue(svc._doctor_fallback_eligible(
            RuntimeError("ssh exited 1:   File \"remote_worker.py\", line 10\nSyntaxError: invalid syntax")
        ))
        self.assertTrue(svc._doctor_fallback_eligible(
            RuntimeError("ssh exited 1: AttributeError: module 'hashlib' has no attribute 'file_digest'")
        ))
        self.assertTrue(svc._doctor_fallback_eligible(
            RuntimeError("ssh exited 1: remote-run requires Python 3.11+")
        ))

    def test_darwin_probe_memory_bytes_converted_for_normal_macs(self):
        for byte_value, expected_gib in (
            (16 * 1024 ** 3, 16.0),
            (8 * 1024 ** 3, 8.0),
            (512 * 1024 ** 2, 0.5),
        ):
            with self.subTest(bytes=byte_value):
                parsed = {
                    "complete": True,
                    "keyvals": {
                        "uname_s": "Darwin",
                        "uname_r": "23.5.0",
                        "os_name": "macOS",
                        "mem_total_kb": str(byte_value),
                        "mem_avail_kb": "0",
                    },
                    "fs_lines": [],
                    "cmd_rows": [],
                    "path_rows": [],
                }
                caps = shell._build_posix_capabilities(parsed, "~/remote-run")
                self.assertEqual(caps["os_family"], "darwin")
                self.assertEqual(caps["resources"]["ram_total_gib"], expected_gib)
        parsed_linux = {
            "complete": True,
            "keyvals": {
                "uname_s": "Linux", "uname_r": "6.0", "os_name": "Linux",
                "mem_total_kb": str(16 * 1024 * 1024),
            },
            "fs_lines": [], "cmd_rows": [], "path_rows": [],
        }
        caps_linux = shell._build_posix_capabilities(parsed_linux, "~/remote-run")
        self.assertEqual(caps_linux["resources"]["ram_total_gib"], 16.0)
        # /mnt/... mount points are marked is_wsl_drvfs=True only when is_wsl=1.
        df_line = "/dev/sdb1 104857600 10485760 94371840 10% /mnt/ext_ssd"
        caps_non_wsl = shell._build_posix_capabilities({
            "complete": True,
            "keyvals": {"uname_s": "Linux", "uname_r": "6.8", "os_name": "Ubuntu", "is_wsl": "0"},
            "fs_lines": [df_line], "cmd_rows": [], "path_rows": [],
        }, "~/remote-run")
        self.assertEqual(caps_non_wsl["resources"]["filesystems"][0]["is_wsl_drvfs"], False)
        caps_wsl = shell._build_posix_capabilities({
            "complete": True,
            "keyvals": {"uname_s": "Linux", "uname_r": "5.15-WSL2", "os_name": "Ubuntu", "is_wsl": "1"},
            "fs_lines": [df_line], "cmd_rows": [], "path_rows": [],
        }, "~/remote-run")
        self.assertEqual(caps_wsl["resources"]["filesystems"][0]["is_wsl_drvfs"], True)

    def test_windows_stage2_runs_for_pinned_bash_and_sh_on_not_found(self):
        self.write_hosts(
            'schema_version = 2\ndefault_host = "winbash"\n'
            '[hosts.winbash]\nssh = "sim-win"\nshell = "bash"\n'
            '[hosts.winsh]\nssh = "sim-win"\nshell = "sh"\n'
        )
        env = {"FAKE_SSH_WINDOWS_HOSTS": "sim-win", "FAKE_SSH_WINDOWS_NOTFOUND": "1"}
        for host in ("winbash", "winsh"):
            with self.subTest(policy=host), mock.patch.dict(os.environ, env):
                r = shell.op_shell("echo hi", host=host, config=self.config)
                self.assertEqual((r["status"], r["platform"]), ("unsupported_platform", "windows"))
                self.assertEqual(r["default_shell_hint"], "cmd")
                self.assertIsNone(r["exit_code"])
                self.assertTrue(r.get("_exec_failed"))

    def test_shell_git_bash_msys_wrapper_refusal_before_user_command(self):
        msys_bin = self.tmp / "msys-bin"
        msys_bin.mkdir()
        make_exec(msys_bin / "uname", "#!/bin/sh\necho MINGW64_NT-10.0-22621\n")
        self.write_hosts(
            'schema_version = 2\ndefault_host = "msys"\n'
            '[hosts.msys]\nssh = "sim-msys"\nshell = "bash"\n'
        )
        sentinel = self.tmp / "msys-user-command-ran"
        env = {"FAKE_SSH_MSYS_HOSTS": "sim-msys", "FAKE_SSH_MSYS_BIN": str(msys_bin)}
        with mock.patch.dict(os.environ, env):
            r = shell.op_shell(f"touch {sentinel}", host="msys", config=self.config)
        self.assertEqual((r["status"], r["platform"]), ("unsupported_platform", "windows"))
        self.assertEqual(r["default_shell_hint"], "gitbash")
        self.assertIsNone(r["exit_code"])
        self.assertTrue(r.get("_exec_failed"))
        self.assertFalse(sentinel.exists(), "user command must not execute on MSYS/Git Bash host")

    def test_shell_probe_root_validation_advisory_cases(self):
        host_cfg = {
            "name": "box", "ssh": "sim-box", "port": None, "root": cfg.DEFAULT_REMOTE_ROOT,
            "path": [], "gpu": None, "ssh_mux": "off", "shell": "auto",
        }

        def probe(root: str) -> dict:
            return shell.probe_host_capabilities(host_cfg, root_cfg=root, paths=[])

        # Ready valid marker.
        ready_root = self.tmp / "ready-root"
        ready_root.mkdir()
        marker = ready_root / ".remote-run-root.json"
        marker.write_text('{"schema_version": 2, "created_at": "2024-01-01T00:00:00Z"}', encoding="utf-8")
        caps = probe(str(ready_root))
        self.assertEqual((caps["root_state"], caps["root_error"]), ("ready", ""))
        self.assertEqual(caps["root_validation"], "shell_advisory")
        # Root equal to / ancestor of HOME is invalid.
        for unsafe in (str(self.home), str(self.tmp)):
            caps_unsafe = probe(unsafe)
            self.assertEqual(caps_unsafe["root_state"], "invalid", unsafe)
            self.assertIn("unsafe remote root", caps_unsafe["root_error"])
        # Symlink root and symlink marker are invalid.
        real_root = self.tmp / "real-root"
        real_root.mkdir()
        link_root = self.tmp / "link-root"
        link_root.symlink_to(real_root)
        caps_link = probe(str(link_root))
        self.assertEqual(caps_link["root_state"], "invalid")
        self.assertIn("symlink", caps_link["root_error"])
        marker_root = self.tmp / "marker-root"
        marker_root.mkdir()
        outside_marker = self.tmp / "outside-marker.json"
        outside_marker.write_text('{"schema_version": 2, "created_at": "x"}', encoding="utf-8")
        (marker_root / ".remote-run-root.json").symlink_to(outside_marker)
        caps_marker_link = probe(str(marker_root))
        self.assertEqual(caps_marker_link["root_state"], "invalid")
        self.assertIn("symlink", caps_marker_link["root_error"])
        # Invalid markers: non-JSON file, directory, empty file.
        bad_root = self.tmp / "bad-marker-root"
        bad_root.mkdir()
        bad_marker = bad_root / ".remote-run-root.json"
        bad_marker.write_text("not json", encoding="utf-8")
        caps_bad = probe(str(bad_root))
        self.assertEqual(caps_bad["root_state"], "invalid")
        self.assertIn("marker", caps_bad["root_error"])
        bad_marker.unlink()
        bad_marker.mkdir()
        caps_marker_dir = probe(str(bad_root))
        self.assertEqual(caps_marker_dir["root_state"], "invalid")
        bad_marker.rmdir()
        bad_marker.write_text("", encoding="utf-8")
        self.assertEqual(probe(str(bad_root))["root_state"], "invalid")
        # Pending with writable parent vs unwritable parent.
        pending_root = self.home / "pending-root"
        caps_pending = probe(str(pending_root))
        self.assertEqual(caps_pending["root_state"], "pending")
        self.assertEqual(caps_pending["root_error"], "")
        if os.geteuid() != 0:
            ro_parent = self.tmp / "ro-parent"
            ro_parent.mkdir()
            ro_parent.chmod(0o555)
            try:
                caps_ro = probe(str(ro_parent / "new-root"))
                self.assertEqual(caps_ro["root_state"], "invalid")
                self.assertIn("not writable", caps_ro["root_error"])
            finally:
                ro_parent.chmod(0o755)
        # Non-empty unmanaged dir and file root are invalid.
        nonempty = self.tmp / "nonempty-root"
        nonempty.mkdir()
        (nonempty / "stray").write_text("x")
        caps_ne = probe(str(nonempty))
        self.assertEqual(caps_ne["root_state"], "invalid")
        self.assertIn("non-empty", caps_ne["root_error"])
        file_root = self.tmp / "file-root"
        file_root.write_text("x")
        caps_file = probe(str(file_root))
        self.assertEqual(caps_file["root_state"], "invalid")
        self.assertIn("not a directory", caps_file["root_error"])
        # Managed worker enrichment overrides shell-advisory root validation.
        self.write_hosts('schema_version = 2\ndefault_host = "box"\n[hosts.box]\nssh = "sim-managed"\n')
        shell_caps = {
            "platform": "posix", "os_family": "linux", "shell_ready": True, "managed_ready": True,
            "tools": {"bash": "/bin/bash", "tmux": "/usr/bin/tmux", "rsync": "/usr/bin/rsync"},
            "resources": {}, "notes": [], "root_state": "invalid", "root_error": "shell says bad",
            "root_resolved": "/shell/root", "root_validation": "shell_advisory",
        }
        worker_probe = {
            "resolved_root": "/worker/root", "root_state": "ready", "root_error": "",
            "tools": {"bash": "/bin/bash", "tmux": "/usr/bin/tmux", "rsync": "/usr/bin/rsync"},
            "missing_tools": [], "gpus": [], "python_version": "3.12.0", "system": {},
            "filesystems": [], "wsl_nvidia_smi_hint": "",
        }
        with mock.patch.object(svc, "probe_host_capabilities", return_value=shell_caps), \
             mock.patch.object(svc, "ssh_call", return_value=worker_probe):
            res = svc.op_host_probe("sim-managed", config=self.config)
        self.assertEqual(res["root_validation"], "worker_authoritative")
        self.assertEqual(res["capabilities"]["root_validation"], "worker_authoritative")
        self.assertEqual(res["root_state"], "ready")
        self.assertEqual(res["resolved_root"], "/worker/root")

    def test_probe_doctor_readonly_transport_no_cache_dir_or_controlmaster(self):
        blocked = self.tmp / "blocked-file"
        blocked.write_text("not a directory")
        cache_home = blocked / "cache"
        calls: list[str | None] = []
        orig = transport.ssh_run_stream

        def spy(*args, **kwargs):
            calls.append(kwargs.get("control_mode"))
            return orig(*args, **kwargs)

        probe_host = {
            "name": "box", "ssh": "sim-box", "port": None, "root": cfg.DEFAULT_REMOTE_ROOT,
            "path": [], "gpu": None, "ssh_mux": "managed", "shell": "auto",
        }
        with mock.patch.object(shell, "ssh_run_stream", side_effect=spy), \
             mock.patch.dict(os.environ, {"REMOTE_RUN_SSH_CONTROL": "1", "XDG_CACHE_HOME": str(cache_home)}):
            caps = shell.probe_host_capabilities(probe_host, root_cfg=cfg.DEFAULT_REMOTE_ROOT, paths=[])
            self.assertEqual(caps["platform"], "posix")
            self.assertTrue(caps["shell_ready"])
            doc = shell.shell_doctor_host(probe_host, root_cfg=cfg.DEFAULT_REMOTE_ROOT, paths=[])
            self.assertEqual(doc["status"], "shell_ready")
            self.assertTrue(all(mode == "reuse" for mode in calls), calls)
            calls.clear()
            win_host = {**probe_host, "ssh": "sim-win"}
            with mock.patch.dict(os.environ, {"FAKE_SSH_WINDOWS_HOSTS": "sim-win"}):
                win_caps = shell.probe_host_capabilities(win_host, root_cfg=cfg.DEFAULT_REMOTE_ROOT, paths=[])
            self.assertEqual(win_caps["platform"], "windows")
            self.assertGreater(len(calls), 1)
            self.assertTrue(all(mode == "reuse" for mode in calls), calls)
        self.assertFalse(cache_home.exists())

    def test_probe_truncation_fails_explicitly_and_stage2_budget_clamped(self):
        host_cfg = {
            "name": "box", "ssh": "sim-box", "port": None, "root": cfg.DEFAULT_REMOTE_ROOT,
            "path": [], "gpu": None, "ssh_mux": "off", "shell": "auto",
        }
        truncated_result = {
            "returncode": 0, "stdout": b"RR\tbegin\t1\nRR\tend\t1\n", "stderr": b"",
            "timed_out": False, "stdout_bytes": 262145, "stderr_bytes": 0,
            "stdout_omitted_bytes": 100, "stderr_omitted_bytes": 0,
            "stdout_truncated": True, "stderr_truncated": False, "duration_sec": 0.1,
        }
        with mock.patch.object(shell, "ssh_run_stream", return_value=truncated_result):
            caps = shell.probe_host_capabilities(host_cfg, root_cfg=cfg.DEFAULT_REMOTE_ROOT, paths=[])
            doc = shell.shell_doctor_host(host_cfg, root_cfg=cfg.DEFAULT_REMOTE_ROOT, paths=[])
        self.assertFalse(caps["shell_ready"])
        self.assertFalse(caps["complete"])
        self.assertTrue(caps["truncated"])
        self.assertEqual(caps["error"], "probe_output_truncated")
        self.assertNotIn("commands", caps)
        self.assertEqual(doc["status"], "checks_failed")
        self.assertTrue(doc.get("_exec_failed"))
        self.assertTrue(doc.get("truncated"))
        self.assertEqual(doc.get("error"), "probe_output_truncated")
        # Real probe whose check list overflows the 256 KiB output cap fails explicitly too.
        long_label = "x" * 400
        big_checks = [long_label for _ in range(720)]
        caps_big = shell.probe_host_capabilities(
            host_cfg, root_cfg=cfg.DEFAULT_REMOTE_ROOT, paths=[], check_cmds=big_checks,
        )
        self.assertTrue(caps_big["truncated"])
        self.assertEqual(caps_big["error"], "probe_output_truncated")
        self.assertFalse(caps_big["shell_ready"])
        # Stage-2 Windows probing strictly receives remaining budget (never max(1.0, remaining)).
        calls: list[tuple[str, float]] = []

        def slow_stage1(host, cmd, **kwargs):
            timeout_sec = float(kwargs.get("timeout_sec"))
            calls.append((cmd, timeout_sec))
            if cmd == "/bin/sh":
                time.sleep(0.85)
                return {
                    "returncode": 1, "stdout": b"", "stderr": b"'x' is not recognized\n",
                    "timed_out": False, "stdout_bytes": 0, "stderr_bytes": 17,
                    "stdout_omitted_bytes": 0, "stderr_omitted_bytes": 0,
                }
            return {
                "returncode": None, "stdout": b"", "stderr": b"", "timed_out": True,
                "stdout_bytes": 0, "stderr_bytes": 0, "stdout_omitted_bytes": 0,
                "stderr_omitted_bytes": 0,
            }

        with mock.patch.object(shell, "ssh_run_stream", side_effect=slow_stage1):
            with self.assertRaises(TimeoutError):
                shell.probe_host_capabilities(
                    host_cfg, root_cfg=cfg.DEFAULT_REMOTE_ROOT, paths=[], timeout=1.0,
                )
        self.assertEqual(calls[0][0], "/bin/sh")
        self.assertGreaterEqual(len(calls), 2)
        self.assertTrue(all(t <= 0.25 for _, t in calls[1:]), calls)
        self.assertTrue(all(t > 0 for _, t in calls[1:]), calls)

    def test_shell_doctor_shell_field_and_shared_workspace_parity(self):
        self.write_hosts(
            'schema_version = 2\ndefault_host = "shellbox"\n'
            '[hosts.shellbox]\nssh = "sim-shell"\nshell = "auto"\n'
            '[hosts.shellbox.env]\nDATA_ROOT = "/tmp"\n'
            '[hosts.shbox]\nssh = "sim-shell"\nshell = "sh"\n'
        )
        shared_dir = self.home / "shared-ok"
        shared_dir.mkdir()
        (shared_dir / "file.txt").write_text("x")
        with mock.patch.dict(os.environ, {"FAKE_SSH_MINIMAL_HOSTS": "sim-shell"}):
            doc = svc.op_doctor(
                host="shellbox",
                check_cmds=["sh"],
                check_paths=["/tmp", "~/shared-ok", "env:DATA_ROOT", "shared:link", "workspace:link"],
                config=self.config,
            )
        self.assertEqual(doc["status"], "checks_failed")
        self.assertTrue(doc.get("_exec_failed"))
        self.assertEqual(doc["shell"], "bash")
        self.assertEqual(doc["shell_policy"], "auto")
        self.assertEqual(doc["probe_shell"], "sh")
        self.assertEqual(doc["root_validation"], "shell_advisory")
        by_input = {row["input"]: row for row in doc["path_checks"]}
        self.assertTrue(by_input["/tmp"]["ok"])
        self.assertTrue(by_input["~/shared-ok"]["ok"])
        self.assertTrue(by_input["env:DATA_ROOT"]["ok"])
        for spec in ("shared:link", "workspace:link"):
            self.assertFalse(by_input[spec]["ok"])
            self.assertEqual(by_input[spec]["reason"], "managed_workspace_unavailable")
        self.assertEqual(set(doc["missing_paths"]), {"shared:link", "workspace:link"})
        # Direct preparation never blindly resolves shared:/workspace: outside managed validation.
        prepared = svc._prepare_shell_check_paths(
            ["shared:escape", "workspace:escape", "/tmp", "env:DATA_ROOT/sub"],
            {"DATA_ROOT": "/tmp/data"},
            {"shared_dir": str(self.home), "workdir": str(self.tmp)},
        )
        by_prep = {p["input"]: p for p in prepared}
        self.assertEqual(by_prep["shared:escape"]["error"], "managed_workspace_unavailable")
        self.assertEqual(by_prep["workspace:escape"]["error"], "managed_workspace_unavailable")
        self.assertEqual(by_prep["/tmp"]["resolved"], "/tmp")
        self.assertEqual(by_prep["env:DATA_ROOT/sub"]["resolved"], "/tmp/data/sub")
        # shell="sh" policy reports shell/policy/probe_shell accurately.
        sh_host = {
            "name": "shbox", "ssh": "sim-shell", "port": None, "root": cfg.DEFAULT_REMOTE_ROOT,
            "path": [], "gpu": None, "ssh_mux": "off", "shell": "sh",
        }
        doc_sh = shell.shell_doctor_host(sh_host, root_cfg=cfg.DEFAULT_REMOTE_ROOT, paths=[])
        self.assertEqual((doc_sh["shell"], doc_sh["shell_policy"], doc_sh["probe_shell"]), ("sh", "sh", "sh"))


class ShellCliMcpTests(ShellTestBase):
    def test_cli_shell_raw_json_exit_codes_broken_repo_and_shell_session_scope(self):
        self.write_hosts(
            'schema_version = 2\ndefault_host = "box"\n'
            '[hosts.box]\nssh = "sim-box"\nshell = "bash"\n'
            '[hosts.dead]\nssh = "sim-dead"\nshell = "bash"\n'
        )
        # raw success
        p = self.cli("shell", "--host", "box", "printf 'hello'")
        self.assertEqual((p.returncode, p.stdout, p.stderr), (0, "hello", ""))
        # raw binary passthrough
        p = self.cli("shell", "--host", "box", "printf '\\377'", text=False)
        self.assertEqual((p.returncode, p.stdout), (0, b"\xff"))
        # raw/json exit propagation: 0, 1, 42
        for cmd, code in (("exit 0", 0), ("exit 1", 1), ("exit 42", 42)):
            raw = self.cli("shell", "--host", "box", cmd)
            js = self.cli("shell", "--host", "box", "--json", cmd)
            self.assertEqual(raw.returncode, code, (cmd, raw.stderr))
            self.assertEqual(js.returncode, code)
            data = json.loads(js.stdout)
            self.assertEqual((data["status"], data["exit_code"]), ("completed", code))
        # timeout exit 124 both modes
        raw_to = self.cli("shell", "--host", "box", "--timeout", "0.25", "sleep 3")
        self.assertEqual(raw_to.returncode, 124)
        js_to = self.cli("shell", "--host", "box", "--json", "--timeout", "0.25", "sleep 3")
        self.assertEqual(js_to.returncode, 124)
        self.assertEqual(json.loads(js_to.stdout)["status"], "timed_out")
        # cwd_not_found -> exit 1
        js_cwd = self.cli("shell", "--host", "box", "--json", "--cwd", "/definitely/missing/cwd", "pwd")
        self.assertEqual(js_cwd.returncode, 1)
        self.assertEqual(json.loads(js_cwd.stdout)["status"], "cwd_not_found")
        raw_cwd = self.cli("shell", "--host", "box", "--cwd", "/definitely/missing/cwd", "pwd")
        self.assertEqual(raw_cwd.returncode, 1)
        self.assertIn("cwd_not_found", raw_cwd.stderr)
        # transport 255 -> exit 1 transport_error
        js_dead = self.cli("shell", "--host", "dead", "--json", "echo hi", env={"FAKE_SSH_DEAD_HOSTS": "sim-dead"})
        self.assertEqual(js_dead.returncode, 1)
        self.assertEqual(json.loads(js_dead.stdout)["status"], "transport_error")
        raw_dead = self.cli("shell", "--host", "dead", "echo hi", env={"FAKE_SSH_DEAD_HOSTS": "sim-dead"})
        self.assertEqual(raw_dead.returncode, 1)
        self.assertIn("Connection timed out", raw_dead.stderr)
        # truncation note/warnings go to stderr in raw mode
        raw_om = self.cli("shell", "--host", "box", "--max-output-bytes", "256", "python3 -c " + repr_shell("print('y'*1000)"))
        self.assertEqual(raw_om.returncode, 0)
        self.assertIn("output truncated", raw_om.stderr)
        self.assertIn("omitted", raw_om.stdout)
        # shell never loads project .remote-run.toml (host-scoped even inside broken repo)
        broken = self.tmp / "broken-repo"
        broken.mkdir()
        (broken / ".remote-run.toml").write_text("this is not valid toml [[[")
        p = self.cli("shell", "--host", "box", "echo ok", cwd=broken)
        self.assertEqual((p.returncode, p.stdout.strip()), (0, "ok"))
        # session --scope shell list/reset never requires repo/remote-dir
        r = self.cli("shell", "--host", "box", "--session", "csess", "cd /tmp && export A=1")
        self.assertEqual(r.returncode, 0)
        p = self.cli("session", "list", "--scope", "shell", "--host", "box", cwd=broken)
        self.assertEqual(p.returncode, 0, p.stderr)
        listing = json.loads(p.stdout)
        self.assertEqual([s["name"] for s in listing["sessions"]], ["csess"])
        self.assertEqual(listing["sessions"][0]["env_keys"], ["A"])
        p = self.cli("session", "reset", "csess", "--scope", "shell", "--host", "box", cwd=broken)
        self.assertEqual(p.returncode, 0, p.stderr)
        self.assertTrue(json.loads(p.stdout)["reset"])
        p = self.cli("session", "list", "--scope", "shell", "--host", "box", cwd=broken)
        self.assertEqual(json.loads(p.stdout)["sessions"], [])
        # CLI host upsert flags persist new host fields (defaults omitted)
        p = self.cli("host", "upsert", "newh", "--ssh", "sim-new", "--ssh-mux", "config", "--shell", "sh")
        self.assertEqual(p.returncode, 0, p.stderr)
        data = json.loads(p.stdout)
        self.assertEqual((data["ssh_mux"], data["shell"]), ("config", "sh"))
        text = self.config.read_text()
        self.assertIn('ssh_mux = "config"', text)
        self.assertIn('shell = "sh"', text)
        p = self.cli("hosts")
        host_data = json.loads(p.stdout)["hosts"]["newh"]
        self.assertEqual((host_data["ssh_mux"], host_data["shell"]), ("config", "sh"))

    def test_mcp_stdio_remote_shell_iserror_and_extended_tools(self):
        remote_root = self.tmp / "managed-root"
        self.write_hosts(
            'schema_version = 2\ndefault_host = "box"\n'
            f'[hosts.box]\nssh = "sim-box"\nshell = "bash"\nroot = "{remote_root}"\n'
            '[hosts.dead]\nssh = "sim-dead"\nshell = "bash"\n'
            '[hosts.win]\nssh = "sim-win"\nshell = "bash"\n'
            '[hosts.dropmid]\nssh = "sim-drop"\nshell = "bash"\n'
        )
        env = {
            **self.env,
            "FAKE_SSH_DEAD_HOSTS": "sim-dead",
            "FAKE_SSH_WINDOWS_HOSTS": "sim-win",
            "FAKE_SSH_MID_DROP_HOSTS": "sim-drop",
        }
        requests = [
            {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2025-06-18"}},
            {"jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": {
                "name": "remote_shell", "arguments": {"host": "box", "command": "exit 42"},
            }},
            {"jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": {
                "name": "remote_shell", "arguments": {"host": "box", "command": "echo hi", "session": "m1"},
            }},
            {"jsonrpc": "2.0", "id": 4, "method": "tools/call", "params": {
                "name": "remote_shell", "arguments": {"host": "box", "command": "sleep 5", "timeout_sec": 0.25},
            }},
            {"jsonrpc": "2.0", "id": 5, "method": "tools/call", "params": {
                "name": "remote_shell", "arguments": {"host": "dead", "command": "echo hi"},
            }},
            {"jsonrpc": "2.0", "id": 6, "method": "tools/call", "params": {
                "name": "remote_shell", "arguments": {"host": "win", "command": "echo hi"},
            }},
            {"jsonrpc": "2.0", "id": 7, "method": "tools/call", "params": {
                "name": "remote_shell", "arguments": {"host": "box", "command": "pwd", "cwd": f"{remote_root}/projects/p1"},
            }},
            {"jsonrpc": "2.0", "id": 10, "method": "tools/call", "params": {
                "name": "remote_shell", "arguments": {"host": "dropmid", "command": "echo hi"},
            }},
        ]
        payload = "\n".join(json.dumps(r) for r in requests) + "\n"
        proc = subprocess.run(
            [sys.executable, "-B", str(ROOT / "remote_run_mcp.py")],
            input=payload, env=env, cwd=str(ROOT), capture_output=True, text=True, timeout=90,
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        responses = {json.loads(line)["id"]: json.loads(line) for line in proc.stdout.splitlines() if line.strip()}
        r2 = responses[2]["result"]
        self.assertFalse(r2["isError"])
        self.assertEqual(r2["structuredContent"]["status"], "completed")
        self.assertEqual(r2["structuredContent"]["exit_code"], 42)
        r3 = responses[3]["result"]
        self.assertFalse(r3["isError"])
        self.assertEqual(r3["structuredContent"]["stdout"], "hi\n")
        self.assertTrue(r3["structuredContent"]["state_updated"])
        r4 = responses[4]["result"]
        self.assertTrue(r4["isError"])
        self.assertEqual(r4["structuredContent"]["status"], "timed_out")
        r5 = responses[5]["result"]
        self.assertTrue(r5["isError"])
        self.assertEqual(r5["structuredContent"]["status"], "transport_error")
        r6 = responses[6]["result"]
        self.assertTrue(r6["isError"])
        self.assertEqual(r6["structuredContent"]["status"], "unsupported_platform")
        self.assertEqual(r6["structuredContent"]["default_shell_hint"], "cmd")
        r7 = responses[7]["result"]
        self.assertTrue(r7["isError"])
        self.assertIn("remote_exec", r7["content"][0]["text"])
        r10 = responses[10]["result"]
        self.assertTrue(r10["isError"])
        self.assertEqual(r10["structuredContent"]["status"], "transport_error")
        self.assertIsNone(r10["structuredContent"]["exit_code"])
        self.assertEqual(r10["structuredContent"]["state_reason"], "transport_error")
        # Follow-up MCP process for offline shell-session list/reset (state written by r3).
        second_reqs = [
            {"jsonrpc": "2.0", "id": 8, "method": "tools/call", "params": {
                "name": "remote_session", "arguments": {"action": "list", "scope": "shell", "host": "box"},
            }},
        ]
        proc2 = subprocess.run(
            [sys.executable, "-B", str(ROOT / "remote_run_mcp.py")],
            input="\n".join(json.dumps(r) for r in second_reqs) + "\n",
            env=env, cwd=str(ROOT), capture_output=True, text=True, timeout=60,
        )
        self.assertEqual(proc2.returncode, 0, proc2.stderr)
        resp2 = {json.loads(line)["id"]: json.loads(line) for line in proc2.stdout.splitlines() if line.strip()}
        r8 = resp2[8]["result"]
        self.assertFalse(r8["isError"])
        self.assertEqual(r8["structuredContent"]["scope"], "shell")
        self.assertEqual([s["name"] for s in r8["structuredContent"]["sessions"]], ["m1"])
        third_reqs = [
            {"jsonrpc": "2.0", "id": 9, "method": "tools/call", "params": {
                "name": "remote_session", "arguments": {"action": "reset", "scope": "shell", "host": "box", "name": "m1"},
            }},
        ]
        proc3 = subprocess.run(
            [sys.executable, "-B", str(ROOT / "remote_run_mcp.py")],
            input="\n".join(json.dumps(r) for r in third_reqs) + "\n",
            env=env, cwd=str(ROOT), capture_output=True, text=True, timeout=60,
        )
        self.assertEqual(proc3.returncode, 0, proc3.stderr)
        resp3 = {json.loads(line)["id"]: json.loads(line) for line in proc3.stdout.splitlines() if line.strip()}
        r9 = resp3[9]["result"]
        self.assertFalse(r9["isError"])
        self.assertTrue(r9["structuredContent"]["reset"])
        self.assertEqual(len(mcp.TOOLS), 17)
        compact = json.dumps(mcp.TOOLS, separators=(",", ":"))
        self.assertLessEqual(len(compact.encode("utf-8")), 16000)
        self.assertEqual(
            mcp.TOOLS_BY_NAME["remote_shell"]["inputSchema"]["properties"]["command"]["maxLength"],
            65536,
        )
        # translator coverage
        _, args, _ = mcp.translate_tool("remote_shell", {"command": "echo hi"})
        self.assertEqual((args["command"], args["timeout_sec"], args["max_output_bytes"]), ("echo hi", 60.0, 32768))
        _, sargs, _ = mcp.translate_tool("remote_session", {"action": "list", "scope": "shell"})
        self.assertEqual(sargs["scope"], "shell")
        _, pargs, _ = mcp.translate_tool("remote_host_probe", {"target": "sim", "ssh_mux": "config"})
        self.assertEqual(pargs["ssh_mux"], "config")
        _, uargs, _ = mcp.translate_tool("remote_host_upsert", {
            "name": "n", "ssh": "sim", "ssh_mux": "off", "shell": "sh",
        })
        self.assertEqual((uargs["ssh_mux"], uargs["shell"]), ("off", "sh"))
        with self.assertRaisesRegex(ValueError, "max_output_bytes"):
            mcp.translate_tool("remote_shell", {"command": "echo hi", "max_output_bytes": 10})
        with self.assertRaisesRegex(ValueError, "must be one of"):
            mcp.translate_tool("remote_session", {"action": "list", "scope": "bogus"})

    def test_cli_shell_single_command_quoting_dash_and_mcp_validation(self):
        self.write_hosts(
            'schema_version = 2\ndefault_host = "box"\n'
            '[hosts.box]\nssh = "sim-box"\nshell = "bash"\n'
            '[hosts.other]\nssh = "sim-other"\nshell = "bash"\n'
        )
        # Single quoted command string preserves quotes/metacharacters (no REMAINDER joining).
        p = self.cli("shell", "--host", "box", "echo 'a;b'")
        self.assertEqual((p.returncode, p.stdout), (0, "a;b\n"))
        p = self.cli("shell", "--host", "box", "printf '%s\\n' 'a b'")
        self.assertEqual((p.returncode, p.stdout), (0, "a b\n"))
        # Multiple positional tokens are rejected instead of silently joined/reinterpreted.
        self.clear_ssh_log()
        p = self.cli("shell", "--host", "box", "echo", "a b")
        self.assertNotEqual(p.returncode, 0)
        self.assertEqual(self.ssh_calls(), [])
        # Options after the command are never swallowed into command text.
        p = self.cli("shell", "--host", "box", "echo", "x", "--json")
        self.assertNotEqual(p.returncode, 0)
        self.assertEqual(self.ssh_calls(), [])
        # Leading-dash command requires '--' and reaches the remote shell unchanged.
        p = self.cli("shell", "--host", "box", "-v")
        self.assertNotEqual(p.returncode, 0)
        p = self.cli("shell", "--host", "box", "--", "-v")
        self.assertEqual(p.returncode, 2)
        self.assertIn("-v", p.stderr)
        # MCP translator validation for command/timeout/output bounds and byte cap.
        with self.assertRaisesRegex(ValueError, "command"):
            mcp.translate_tool("remote_shell", {})
        with self.assertRaisesRegex(ValueError, "non-empty"):
            mcp.translate_tool("remote_shell", {"command": ""})
        with self.assertRaisesRegex(ValueError, "NUL"):
            mcp.translate_tool("remote_shell", {"command": "a\x00b"})
        with self.assertRaisesRegex(ValueError, "65536"):
            mcp.translate_tool("remote_shell", {"command": "a" * 65537})
        with self.assertRaisesRegex(ValueError, "timeout_sec"):
            mcp.translate_tool("remote_shell", {"command": "true", "timeout_sec": -1})
        with self.assertRaisesRegex(ValueError, "timeout_sec"):
            mcp.translate_tool("remote_shell", {"command": "true", "timeout_sec": 0})
        for bad in (10, 255, 262145, "big", True):
            with self.assertRaisesRegex(ValueError, "max_output_bytes"):
                mcp.translate_tool("remote_shell", {"command": "true", "max_output_bytes": bad})
        _, args_ok, _ = mcp.translate_tool("remote_shell", {"command": "a" * 65536})
        self.assertEqual(len(args_ok["command"]), 65536)
        _, _, shell_timeout = mcp.translate_tool("remote_shell", {"command": "true", "timeout_sec": 300})
        self.assertEqual(shell_timeout, 360.0)
        _, _, shell_timeout_floor = mcp.translate_tool("remote_shell", {"command": "true", "timeout_sec": 5})
        self.assertEqual(shell_timeout_floor, 120.0)
        _, _, probe_timeout = mcp.translate_tool("remote_host_probe", {"target": "sim"})
        self.assertEqual(probe_timeout, 90.0)
        # Shell session scope list/reset works with multiple hosts and no default_host when --host given.
        self.write_hosts(
            'schema_version = 2\n'
            '[hosts.box]\nssh = "sim-box"\nshell = "bash"\n'
            '[hosts.other]\nssh = "sim-other"\nshell = "bash"\n'
        )
        r = shell.op_shell("export A=1", host="box", session="multi", config=self.config)
        self.assertEqual(r["status"], "completed")
        with mock.patch.object(svc, "ssh_call", side_effect=AssertionError("offline")):
            listing = svc.op_session("list", scope="shell", host="box", config=self.config)
            self.assertEqual([s["name"] for s in listing["sessions"]], ["multi"])
            with self.assertRaises(ValueError):
                svc.op_session("list", scope="shell", config=self.config)
            reset = svc.op_session("reset", name="multi", scope="shell", host="box", config=self.config)
            self.assertTrue(reset["reset"])
        self.write_hosts('schema_version = 2\n[hosts.box]\nssh = "sim-box"\nshell = "bash"\n')
        with mock.patch.object(svc, "ssh_call", side_effect=AssertionError("offline")):
            sole = svc.op_session("list", scope="shell", config=self.config)
        self.assertEqual(sole["host"], "box")


if __name__ == "__main__":
    unittest.main()
