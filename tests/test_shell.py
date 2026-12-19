"""Direct Shell Plane (Phase 1) tests: transport streaming, persistent shell continuity, sessions, probe, CLI."""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import fcntl
import io
import json
import os
from pathlib import Path
import shutil
import signal
import stat
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from tests._helpers import CLI_PY, install_fake_ssh, make_exec, repr_shell
import remote_run as rr_cli
from remote_run_local import config as cfg
from remote_run_local import service as svc
from remote_run_local.service import doctor as svc_doctor
from remote_run_local import shell
from remote_run_local.shell import probe as shell_probe
from remote_run_local import transport
from remote_run_local.core import open_lock


class ShellTestBase(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = Path(tempfile.mkdtemp(prefix="rr-shell-test-"))
        self.addCleanup(shutil.rmtree, self.tmp, ignore_errors=True)
        self.bin = self.tmp / "bin"
        self.bin.mkdir()
        install_fake_ssh(self.bin)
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
            "#!/bin/sh\ncase \"$1\" in -0) echo \"env: invalid option -- '0'\" >&2; exit 1;; esac\n"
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
        self.write_hosts('schema_version = 2\ndefault_host = "box"\n[hosts.box]\nssh = "sim-box"\n')
        self._env_patch = mock.patch.dict(os.environ, self.env, clear=False)
        self._env_patch.start()
        self.addCleanup(self._env_patch.stop)

    def write_hosts(self, text: str) -> None:
        self.config.write_text(text, encoding="utf-8")

    def host_cfg(self, *, name: str = "box", ssh: str = "sim-box", **extra) -> dict:
        base = {
            "name": name, "ssh": ssh, "port": None, "root": cfg.DEFAULT_REMOTE_ROOT,
            "path": [], "gpu": None, "ssh_mux": "off", "shell": "auto",
        }
        base.update(extra)
        return base

    def ssh_calls(self) -> list[dict]:
        if not self.log.is_file():
            return []
        return [json.loads(line) for line in self.log.read_text(encoding="utf-8").splitlines() if line.strip()]

    def clear_ssh_log(self) -> None:
        self.log.unlink(missing_ok=True)

    def cli(self, *args: str, env: dict | None = None, cwd: Path | None = None, text: bool = True, input: str | bytes | None = None):
        return subprocess.run(
            [*CLI_PY, *args], env={**self.env, **(env or {})}, cwd=str(cwd) if cwd else None,
            input=input, capture_output=True, text=text,
        )

    def cli_inproc(self, argv: list[str], *, stdin_bytes: bytes | None = None) -> tuple[int, dict | None, str]:
        """Fast in-process main() check preserving real raw/JSON rendering & SystemExit handling."""
        fake_in = io.BytesIO(stdin_bytes) if stdin_bytes is not None else io.BytesIO(b"")
        out_buf, err_buf = io.StringIO(), io.StringIO()
        prev_sigterm = signal.getsignal(signal.SIGTERM)
        try:
            with mock.patch.object(sys, "argv", ["remote-run", *argv]), \
                 mock.patch.object(sys, "stdin", fake_in), \
                 mock.patch.object(sys, "stdout", out_buf), \
                 mock.patch.object(sys, "stderr", err_buf):
                try:
                    rr_cli.main()
                    rc = 0
                except SystemExit as exc:
                    rc = int(exc.code) if isinstance(exc.code, int) else 1
        finally:
            signal.signal(signal.SIGTERM, prev_sigterm)
        out_text = out_buf.getvalue()
        return rc, (json.loads(out_text) if out_text.strip().startswith("{") else None), err_buf.getvalue()


class ShellTransportTests(ShellTestBase):
    def test_ssh_mux_argv_matrix_evict_noop_and_auth_hint(self):
        host_base = {"name": "box", "ssh": "sim-box", "port": 2222}
        ctl_dir = self.tmp / "ctl"
        with mock.patch.object(transport, "local_cache_dir", return_value=ctl_dir):
            with mock.patch.dict(os.environ, {"REMOTE_RUN_SSH_CONTROL": "1"}):
                argv = transport.build_ssh_argv({**host_base, "ssh_mux": "managed"}, control_mode="auto")
                self.assertIn("ControlMaster=auto", argv)
                self.assertIn("ControlPersist=60", argv)
                self.assertTrue(any(a.startswith("ControlPath=") and a != "ControlPath=none" for a in argv))
                argv_reuse = transport.build_ssh_argv({**host_base, "ssh_mux": "managed"}, control_mode="reuse")
                self.assertIn("ControlMaster=no", argv_reuse)
                self.assertFalse(any(a.startswith("ControlPersist=") for a in argv_reuse))
                argv_none = transport.build_ssh_argv({**host_base, "ssh_mux": "managed"}, control_mode="none")
                self.assertTrue({"ControlMaster=no", "ControlPath=none"}.issubset(set(argv_none)))
                for mode in ("auto", "reuse", "none"):
                    argv_cfg = transport.build_ssh_argv({**host_base, "ssh_mux": "config"}, control_mode=mode)
                    self.assertFalse(any(a.startswith(("ControlMaster=", "ControlPath=")) for a in argv_cfg), (mode, argv_cfg))
                    argv_off = transport.build_ssh_argv({**host_base, "ssh_mux": "off"}, control_mode=mode)
                    self.assertTrue({"ControlMaster=no", "ControlPath=none"}.issubset(set(argv_off)))
            with mock.patch.dict(os.environ, {"REMOTE_RUN_SSH_CONTROL": "0"}):
                self.assertTrue({"ControlMaster=no", "ControlPath=none"}.issubset(set(transport.build_ssh_argv({**host_base, "ssh_mux": "config"}, control_mode="auto"))))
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
            self.assertTrue(all(tok in hint for tok in ('ssh_mux = "config"', "ControlMaster")))

    def test_ssh_run_stream_bounded_head_tail_utf8_and_broken_pipe(self):
        host = self.host_cfg()
        payload = ("你好世界-" * 400).encode("utf-8")
        cmd = "python3 -c " + repr_shell(
            f"import sys; sys.stdout.write({payload.decode('utf-8')!r}); sys.stderr.write('e'*3000); raise SystemExit(5)"
        )
        res = transport.ssh_run_stream(host, cmd, timeout_sec=10, max_output_bytes=512)
        self.assertEqual((res["returncode"], res["stdout_bytes"], res["stdout_truncated"]), (5, len(payload), True))
        self.assertLessEqual(len(res["stdout"]), 512)
        self.assertIn(f"... [remote-run: omitted {res['stdout_omitted_bytes']} bytes] ...".encode(), res["stdout"])
        self.assertTrue(res["stdout"].startswith(payload[:2]) and res["stdout"].endswith("世界-".encode("utf-8")))
        res["stdout"].decode("utf-8")
        self.assertEqual(res["stderr_bytes"], 3000)
        self.assertLessEqual(len(res["stderr"]), 512)
        self.assertEqual(res["stderr_omitted_bytes"] + len(res["stderr"]) - len(f"\n... [remote-run: omitted {res['stderr_omitted_bytes']} bytes] ...\n"), 3000)
        for bad_kw in ({"max_output_bytes": 255}, {"max_output_bytes": 262145}, {"timeout_sec": 0}):
            with self.assertRaises(ValueError):
                transport.ssh_run_stream(host, "true", **bad_kw)
        res_min = transport.ssh_run_stream(host, "python3 -c " + repr_shell("print('x'*1000)"), timeout_sec=5, max_output_bytes=256)
        self.assertLessEqual(len(res_min["stdout"]), 256)
        self.assertEqual(res_min["stdout_bytes"], 1001)
        t_pipe = time.monotonic()
        res_pipe = transport.ssh_run_stream(host, "sh -c 'exit 0'", stdin_bytes=b"z" * (2 * 1024 * 1024), timeout_sec=5)
        self.assertTrue(res_pipe["returncode"] == 0 and time.monotonic() - t_pipe < 3.0)

    def test_ssh_run_stream_timeout_kill_trailer_grace_and_stderr_flood(self):
        host = self.host_cfg()
        pidfile = self.tmp / "child.pid"
        res = transport.ssh_run_stream(host, "sh -c " + repr_shell(f"echo $$ > {pidfile}; exec sleep 30"), timeout_sec=0.4, max_output_bytes=4096)
        self.assertTrue(res["timed_out"] and res["duration_sec"] < 2.0 and pidfile.is_file())
        pid = int(pidfile.read_text().strip())
        deadline = time.monotonic() + 2.0
        while time.monotonic() < deadline:
            try:
                os.kill(pid, 0)
            except ProcessLookupError:
                break
            time.sleep(0.03)
        else:
            self.fail("timed-out local fake-ssh process group child survived")

        class StopParser:
            def __init__(self, drop_after: bool = True):
                self.done = False
                self.seen = bytearray()
                self.drop_after = drop_after
            def feed(self, chunk):
                if not self.done:
                    self.seen.extend(chunk)
                    if b"__STOP__" in self.seen:
                        self.done = True
                return (b"" if self.drop_after else bytes(chunk)) if self.done else bytes(chunk)

        started = time.monotonic()
        res2 = transport.ssh_run_stream(host, "sh -c 'printf hello; printf __STOP__; sleep 30'", timeout_sec=5, max_output_bytes=4096, on_stdout=StopParser(drop_after=False))
        self.assertTrue(res2["stopped_early"] and res2["returncode"] is not None and b"hello" in res2["stdout"] and time.monotonic() - started < 2.0)

        class FastParser:
            def __init__(self):
                self.done = False
            def feed(self, chunk):
                if b"ok" in chunk:
                    self.done = True
                return bytes(chunk)

        r_fast_cb = transport.ssh_run_stream(host, "sh -c 'printf ok'", timeout_sec=5, max_output_bytes=4096, on_stdout=FastParser())
        self.assertEqual((r_fast_cb["stopped_early"], r_fast_cb["returncode"], r_fast_cb["stdout"]), (True, 0, b"ok"))

        for delay in (0.0, 0.04):
            script = f"import sys,time; sys.stdout.write('hello__STOP__'); sys.stdout.flush(); time.sleep({delay}); sys.stderr.write('late-stderr'); sys.stderr.flush()"
            rd = transport.ssh_run_stream(host, "python3 -c " + repr_shell(script), timeout_sec=5, max_output_bytes=4096, on_stdout=StopParser())
            self.assertEqual((rd["stopped_early"], rd["stderr"], rd["returncode"], rd["stdout"]), (True, b"late-stderr", 0, b""))

        script_after = "import sys,time; sys.stdout.write('before__STOP__'); sys.stdout.flush(); time.sleep(0.02); sys.stdout.write('AFTER'); sys.stdout.flush()"
        self.assertNotIn(b"AFTER", transport.ssh_run_stream(host, "python3 -c " + repr_shell(script_after), timeout_sec=5, max_output_bytes=4096, on_stdout=StopParser())["stdout"])

        flood_pidfile = self.tmp / "stderr-flood.pid"
        flood_script = f"import os; open({str(flood_pidfile)!r}, 'w').write(str(os.getpid())); os.write(1, b'head__STOP__'); buf = b'E' * 65536; exec('while True:\\n try: os.write(2, buf)\\n except BrokenPipeError: break')"
        t0 = time.monotonic()
        res_flood = transport.ssh_run_stream(host, "python3 -c " + repr_shell(flood_script), timeout_sec=1.5, max_output_bytes=4096, on_stdout=StopParser())
        self.assertTrue(res_flood["stopped_early"] and res_flood["stderr_truncated"] and time.monotonic() - t0 < 2.0)
        flood_pid = int(flood_pidfile.read_text().strip())
        deadline_kill = time.monotonic() + 2.0
        while time.monotonic() < deadline_kill:
            try:
                os.kill(flood_pid, 0)
            except ProcessLookupError:
                break
            time.sleep(0.03)
        else:
            self.fail("flooding child survived killpg")

        # Writer-thread stress on immediate remote exit.
        fast_bin = self.tmp / "fast-ssh-bin"
        fast_bin.mkdir()
        make_exec(fast_bin / "ssh", "#!/bin/sh\nexit 0\n")
        exceptions: list[threading.ExceptHookArgs] = []
        old_hook, threading.excepthook = threading.excepthook, exceptions.append
        try:
            with mock.patch.dict(os.environ, {"PATH": str(fast_bin) + os.pathsep + os.environ.get("PATH", "")}):
                for _ in range(50):
                    r_fast = transport.ssh_run_stream(host, "true", stdin_bytes=b"z" * (512 * 1024), timeout_sec=5)
                    self.assertEqual((r_fast["returncode"], r_fast["timed_out"]), (0, False))
        finally:
            threading.excepthook = old_hook
        self.assertEqual(exceptions, [])


class ShellPlaneTests(ShellTestBase):
    def test_shell_bash_and_dash_persistence_matrix(self):
        self.write_hosts(
            'schema_version = 2\ndefault_host = "bashbox"\n'
            '[hosts.bashbox]\nssh = "sim-bash"\nshell = "bash"\n'
            '[hosts.dashbox]\nssh = "sim-dash"\nshell = "sh"\n'
        )
        for idx, (host, expected_shell) in enumerate((("bashbox", "bash"), ("dashbox", "sh"))):
            with self.subTest(shell=expected_shell):
                sess, outfile = f"persist{idx}", self.tmp / f"redirect-{idx}.out"
                r = shell.op_shell('cd /tmp && export FOO=bar && export PATH="/custom:$PATH" && umask 027 && echo ok', host=host, session=sess, config=self.config)
                self.assertEqual((r["status"], r["shell"], r["exit_code"], r["cwd"], r["umask"], r["state_updated"], r["env_capture"]), ("completed", expected_shell, 0, "/tmp", "0027", True, "ok"))
                self.assertTrue({"FOO", "PATH"}.issubset(set(r["env_keys"])))
                r = shell.op_shell('pwd; echo "$FOO"; umask; case "$PATH" in /custom:*) echo path-ok;; *) echo path-bad;; esac', host=host, session=sess, config=self.config)
                self.assertEqual(r["stdout"], "/tmp\nbar\n0027\npath-ok\n")
                # Non-zero exit commits state (including unset); exit N / set -e commit exact exit codes.
                r = shell.op_shell("unset FOO; false", host=host, session=sess, config=self.config)
                self.assertEqual((r["status"], r["exit_code"], r["state_updated"]), ("completed", 1, True))
                self.assertNotIn("FOO", r["env_keys"])
                self.assertIn("FOO", r["unset_keys"])
                self.assertEqual(shell.op_shell('echo "${FOO-unset}"', host=host, session=sess, config=self.config)["stdout"], "unset\n")
                self.assertEqual((shell.op_shell("exit 7", host=host, session=sess, config=self.config)["exit_code"], shell.op_shell("set -e; false", host=host, session=sess, config=self.config)["exit_code"]), (7, 1))
                # IFS restoration, fd 9 intact across stdout redirect, stdin EOF isolation, trailer-less preservation, bg child non-hang.
                shell.op_shell("IFS=:", host=host, session=sess, config=self.config)
                self.assertEqual(shell.op_shell("echo next-ok", host=host, session=sess, config=self.config)["stdout"], "next-ok\n")
                r = shell.op_shell(f"exec >{outfile}; echo file-out", host=host, session=sess, config=self.config)
                self.assertEqual((r["status"], r["stdout"], r["state_updated"], outfile.read_text()), ("completed", "", True, "file-out\n"))
                for bypass_cmd, expect_out in (("trap - EXIT; echo no-trap", "no-trap\n"), ("exec true", ""), ("exec 9>&-; echo closed", "closed\n")):
                    rb = shell.op_shell(bypass_cmd, host=host, session=sess, config=self.config)
                    self.assertEqual((rb["status"], rb["exit_code"], rb["state_updated"], rb["state_reason"], rb["stdout"]), ("completed", 0, False, "trailer_missing", expect_out))
                self.assertEqual(shell.op_shell("cat", host=host, session=sess, config=self.config, timeout_sec=5)["stdout"], "")
                t0 = time.monotonic()
                rbg = shell.op_shell("sleep 30 & echo bg", host=host, session=sess, config=self.config, timeout_sec=5)
                self.assertTrue(rbg["stdout"] == "bg\n" and time.monotonic() - t0 < 2.0)
                self.assertEqual(shell.op_shell("pwd", host=host, session=sess, config=self.config)["stdout"], "/tmp\n")

    def test_shell_auto_fallback_env_capture_and_ssh_prefix_exclusion(self):
        self.write_hosts(
            'schema_version = 2\ndefault_host = "box"\n'
            '[hosts.box]\nssh = "sim-box"\nshell = "auto"\n'
            '[hosts.nobash]\nssh = "sim-nobash"\nshell = "auto"\n'
        )
        self.clear_ssh_log()
        r = shell.op_shell("echo hi", host="box", config=self.config)
        self.assertEqual((r["status"], r["shell"], r["stdout"], len(self.ssh_calls())), ("completed", "bash", "hi\n", 1))
        self.clear_ssh_log()
        with mock.patch.dict(os.environ, {"FAKE_SSH_NO_BASH_HOSTS": "sim-nobash"}):
            r = shell.op_shell("echo hi", host="nobash", config=self.config)
        self.assertEqual((r["status"], r["shell"], r["stdout"], [c["cmd"] for c in self.ssh_calls()]), ("completed", "sh", "hi\n", ["bash --noprofile --norc", "/bin/sh"]))
        # Preamble received -> never retry on user exit 127.
        self.clear_ssh_log()
        r127 = shell.op_shell("exit 127", host="box", config=self.config)
        self.assertEqual((r127["status"], r127["shell"], r127["exit_code"], [c["cmd"] for c in self.ssh_calls()]), ("completed", "bash", 127, ["bash --noprofile --norc"]))

        # Final /bin/sh error is reported when both fail.
        def both_fail(_host, cmd, **kwargs):
            if cmd.startswith("bash "):
                return {"returncode": 127, "stdout": b"", "stderr": b"bash: command not found\n", "timed_out": False, "stdout_bytes": 0, "stderr_bytes": 24, "stdout_omitted_bytes": 0, "stderr_omitted_bytes": 0}
            return {"returncode": 1, "stdout": b"", "stderr": b"/bin/sh: 1: sh-boom: fatal\n", "timed_out": False, "stdout_bytes": 0, "stderr_bytes": 27, "stdout_omitted_bytes": 0, "stderr_omitted_bytes": 0}
        with mock.patch.object(transport, "ssh_run_stream", side_effect=both_fail):
            rf = shell.op_shell("echo hi", host="box", config=self.config)
        self.assertEqual((rf["status"], rf["state_reason"], rf.get("_exec_failed")), ("shell_unavailable", "shell_unavailable", True))
        self.assertIn("sh-boom", rf["error"])
        self.assertNotIn("bash: command not found", rf["error"])

        # SSH_* prefix excluded from session env delta; env -0 unsupported degrades gracefully.
        r_ssh = shell.op_shell("export SSH_AUTH_SOCK=/tmp/a; export SSH_CONNECTION='1 2'; export SSH_CUSTOM=y; export KEEP=1", host="box", session="envex", config=self.config)
        self.assertEqual((r_ssh["env_keys"], r_ssh["unset_keys"]), (["KEEP"], []))
        with mock.patch.dict(os.environ, {"FAKE_SSH_ENV0_FAIL": "1"}):
            re0 = shell.op_shell("cd /tmp && export FOO=bar && umask 027", session="e0", config=self.config)
            self.assertEqual((re0["status"], re0["env_capture"], re0["cwd"], re0["umask"], re0["env_keys"]), ("completed", "unsupported", "/tmp", "0027", []))
            re0_2 = shell.op_shell('pwd; echo "${FOO-unset}"; umask', session="e0", config=self.config)
            self.assertEqual((re0_2["stdout"], re0_2["env_capture"]), ("/tmp\nunset\n0027\n", "unsupported"))

    def test_shell_quoting_non_utf8_env_fake_markers_and_10mib_truncation(self):
        self.write_hosts('schema_version = 2\ndefault_host = "box"\n[hosts.box]\nssh = "sim-box"\nshell = "bash"\n')
        sentinel = self.tmp / "pwned"
        r = shell.op_shell(f"printf '%s\\n' \"a'b\\\"c\"; echo '$(touch {sentinel})'; printf 'line1\\nline2\\n'", session="q1", config=self.config)
        self.assertEqual((r["status"], r["exit_code"], sentinel.exists()), ("completed", 0, False))
        self.assertIn("a'b\"c\n", r["stdout"])
        self.assertIn(f"$(touch {sentinel})\n", r["stdout"])

        raw_val = b"a\xffb\n'q"
        r_bin = shell.op_shell("export PERSIST=\"$BIN\"; printf '%s' \"$BIN\" >/dev/null", session="bin1", env_vars={"BIN": os.fsdecode(raw_val)}, config=self.config)
        self.assertIn("PERSIST", r_bin["env_keys"])
        self.assertEqual(shell.op_shell("printf '%s' \"$PERSIST\" | od -An -tx1", session="bin1", config=self.config)["stdout"].split(), ["61", "ff", "62", "0a", "27", "71"])

        fake = "0123456789abcdef0123456789abcdef"
        rfake = shell.op_shell(f"printf '__RRv1:P:{fake}\\n'; printf '__RRv1:E:{fake}\\n'; echo real", session="q1", config=self.config)
        self.assertEqual((rfake["status"], rfake["state_updated"]), ("completed", True))
        self.assertIn(f"__RRv1:P:{fake}\n__RRv1:E:{fake}\nreal\n", rfake["stdout"])

        # 10 MiB stdout head+tail truncation with exact byte accounting.
        r10 = shell.op_shell("python3 -c " + repr_shell("import sys; sys.stdout.write('A' * 10485760)"), session="bigout", max_output_bytes=4096, timeout_sec=30, config=self.config)
        self.assertEqual((r10["status"], r10["exit_code"], r10["stdout_bytes"], r10["stdout_truncated"], r10["state_updated"]), ("completed", 0, 10485760, True, True))
        self.assertGreater(r10["stdout_omitted_bytes"], 0)
        self.assertLessEqual(len(r10["stdout"].encode("utf-8")), 4096)
        self.assertTrue(r10["stdout"].startswith("AAAA") and r10["stdout"].endswith("AAAA"))
        self.assertIn(f"... [remote-run: omitted {r10['stdout_omitted_bytes']} bytes] ...", r10["stdout"])

        # Service-level command cap / NUL / env-key / relative-cwd validation before SSH.
        exact = "true" + " " * (shell.MAX_SHELL_COMMAND_BYTES - 4)
        self.assertEqual(shell.op_shell(exact, config=self.config)["exit_code"], 0)
        self.clear_ssh_log()
        for bad_cmd, kw, needle in (
            ("true" + " " * (shell.MAX_SHELL_COMMAND_BYTES - 3), {}, "65536"),
            ("", {}, "non-empty"),
            ("a\0b", {}, "NUL"),
            ("true", {"env_vars": {"BAD-KEY": "x"}}, "BAD-KEY"),
            ("echo hi", {"cwd": "relative/path"}, "absolute"),
        ):
            with self.assertRaisesRegex(ValueError, needle):
                shell.op_shell(bad_cmd, config=self.config, **kw)
        self.assertEqual(self.ssh_calls(), [])

    def test_shell_timeout_transport_255_and_protocol_parser_fail_closed(self):
        self.write_hosts(
            'schema_version = 2\ndefault_host = "box"\n'
            '[hosts.box]\nssh = "sim-box"\nshell = "bash"\n'
            '[hosts.dead]\nssh = "sim-dead"\nshell = "bash"\n'
            '[hosts.drop]\nssh = "sim-drop"\nshell = "bash"\n'
            '[hosts.partial]\nssh = "sim-partial"\nshell = "bash"\n'
        )
        # Hard local wall-clock deadline kills fake-ssh client group (managed remote-run exec --timeout owns remote PGID cleanup).
        pidfile = self.tmp / "shell-child.pid"
        with mock.patch.dict(os.environ, {"FAKE_SSH_CWD": str(self.tmp)}):
            r = shell.op_shell(f"echo $$ > {pidfile}; sleep 30", timeout_sec=0.4, config=self.config)
        self.assertEqual((r["status"], r["timed_out"], r["state_updated"], r["state_reason"], r.get("_exec_failed")), ("timed_out", True, False, "timed_out", True))
        self.assertTrue(pidfile.is_file())
        pid = int(pidfile.read_text().strip())
        deadline = time.monotonic() + 2.0
        while time.monotonic() < deadline:
            try:
                os.kill(pid, 0)
            except ProcessLookupError:
                break
            time.sleep(0.03)
        else:
            self.fail("shell timeout child survived")

        with mock.patch.dict(os.environ, {"FAKE_SSH_DEAD_HOSTS": "sim-dead"}):
            rd = shell.op_shell("echo hi", host="dead", config=self.config)
        self.assertEqual((rd["status"], rd["exit_code"], rd["state_updated"], rd["state_reason"], rd.get("_exec_failed")), ("transport_error", None, False, "transport_error", True))
        self.assertIn("Connection timed out", rd["error"])
        r255 = shell.op_shell("exit 255", config=self.config)
        self.assertEqual((r255["status"], r255["exit_code"], "_exec_failed" in r255), ("completed", 255, False))

        with mock.patch.dict(os.environ, {"FAKE_SSH_MID_DROP_HOSTS": "sim-drop"}):
            rmid = shell.op_shell("echo hi", host="drop", session="drop1", config=self.config)
        self.assertEqual((rmid["status"], rmid["exit_code"], rmid["state_updated"], rmid["state_reason"]), ("transport_error", None, False, "transport_error"))
        self.assertFalse(shell.session_file_path(shell.shell_config_id(self.config), "drop", "drop1").exists())
        with mock.patch.dict(os.environ, {"FAKE_SSH_PARTIAL_TRAILER_HOSTS": "sim-partial"}):
            rp = shell.op_shell("echo hi", host="partial", config=self.config)
        self.assertEqual((rp["status"], rp["exit_code"], rp.get("_exec_failed")), ("transport_error", None, True))
        self.assertIn("incomplete protocol trailer", rp["error"])

        # Direct ShellProtocolParser fail-closed matrix.
        nonce = "a" * 32
        for raw_stream, needle in (
            (f"__RRv1:P:{nonce}\n{{bad json\n".encode(), "invalid protocol header"),
            (f"__RRv1:P:{nonce}\n".encode() + b'{"v":2,"baseline_env_len":0,"env_state":"disabled"}\n', "unsupported protocol version"),
            (f"__RRv1:P:{nonce}\n".encode() + b'{"v":1,"baseline_env_len":999999999,"env_state":"ok"}\n', "invalid baseline_env_len"),
            (f"__RRv1:P:{nonce}\n".encode() + b'{"v":1,"baseline_env_len":0,"env_state":"disabled"}\nuser' + f"__RRv1:E:{nonce}\n".encode() + b'{"v":1,"exit":256,"cwd_len":0,"after_env_len":0,"umask":"0022","cwd_fallback":false,"cwd_error":null,"env_state":"disabled"}\n', "invalid trailer exit"),
        ):
            p = shell.ShellProtocolParser(nonce)
            p.feed(raw_stream)
            self.assertIn(needle, p.protocol_error)
        p_part = shell.ShellProtocolParser(nonce)
        self.assertEqual(p_part.feed(f"__RRv1:P:{nonce}\n".encode() + b'{"v":1,"baseline_env_len":0,"env_state":"disabled"}\nhi' + f"__RRv1:E:{nonce}\n".encode() + b'{"v":1,"exit":0'), b"hi")
        self.assertEqual((p_part.finish(), p_part.protocol_tail_incomplete, p_part.done), (b"", True, False))

    def test_shell_managed_root_cwd_guard_local_and_remote(self):
        remote_root = self.tmp / "managed-root"
        self.write_hosts(f'schema_version = 2\ndefault_host = "box"\n[hosts.box]\nssh = "sim-box"\nshell = "bash"\nroot = "{remote_root}"\n')
        self.clear_ssh_log()
        self.assertEqual(shell.op_shell("echo hi", session="clean", config=self.config)["status"], "completed")
        self.assertFalse(remote_root.exists())
        self.clear_ssh_log()
        for sub in ("projects", "runs", "locks", "sessions", "cache"):
            for cwd in (f"{remote_root}/{sub}", f"{remote_root}/{sub}/nested"):
                with self.assertRaisesRegex(ValueError, "remote-run exec") as ctx:
                    shell.op_shell("pwd", cwd=cwd, config=self.config)
                self.assertIn("advisory", str(ctx.exception).lower())
        self.assertEqual(self.ssh_calls(), [])

        for root, cwd in (("/srv/rr-root", "~/rr-root/projects"), ("~/rr-root", "/srv/rr-root/projects"), ("~/.local/share/remote-run-v2", "/home/bob/.local/share/remote-run-v2/projects")):
            with self.assertRaisesRegex(ValueError, "remote-run exec"):
                shell._effective_cwd_guard({"root": root}, cwd)
        for root, cwd in (("/srv/rr-root", "/tmp/allowed-cwd"), ("~/.local/share/remote-run-v2", "/opt/other/remote-run-v2/projects"), ("/srv/remote-run/v2", "~/v2/projects")):
            shell._effective_cwd_guard({"root": root}, cwd)

        # Remote wrapper physical symlink resolution guard + special-char allowed cwd.
        self.write_hosts('schema_version = 2\ndefault_host = "box"\n[hosts.box]\nssh = "sim-box"\nshell = "bash"\nroot = "~/managed-root"\n')
        target = self.home / "managed-root" / "projects" / "p1"
        target.mkdir(parents=True)
        alias, sentinel = self.tmp / "cwd-alias", self.tmp / "wrapper-guard-ran"
        alias.symlink_to(target)
        with self.assertRaisesRegex(ValueError, "remote-run exec"):
            shell.op_shell(f"touch {sentinel}", cwd=str(alias), config=self.config)
        self.assertFalse(sentinel.exists())
        rc, out, _ = self.cli_inproc(["shell", "--host", "box", "--json", "--cwd", str(alias), f"touch {sentinel}"])
        self.assertEqual((rc, out["status"], sentinel.exists()), (1, "invalid_request", False))
        self.assertIn("remote-run exec", out["error"])

        special = self.tmp / "sp ace'q$x`b`^z"
        special.mkdir()
        r_sp = shell.op_shell("pwd", cwd=str(special), config=self.config)
        self.assertEqual((r_sp["status"], r_sp["cwd"], r_sp["stdout"]), ("completed", str(special), str(special) + "\n"))

    def test_shell_session_security_permissions_pinning_corrupt_heal_and_cwd_precedence(self):
        self.write_hosts('schema_version = 2\ndefault_host = "box"\n[hosts.box]\nssh = "sim-a"\nshell = "bash"\npath = ["/opt/first"]\n')
        config_id = shell.shell_config_id(self.config)
        owned_chain = [
            transport.local_state_dir("shell").parent, transport.local_state_dir("shell"),
            transport.local_state_dir("shell") / config_id, shell.shell_state_dir(config_id, "box"),
        ]
        for path in owned_chain:
            path.mkdir(parents=True, exist_ok=True)
            path.chmod(0o755)
        secret = "supersecretvalue-xyz"
        r = shell.op_shell(f"cd /tmp && export SECRET={secret}", session="s1", config=self.config)
        self.assertEqual(r["status"], "completed")
        for path in owned_chain:
            self.assertEqual(stat.S_IMODE(path.stat().st_mode), 0o700, str(path))
        sdir = shell.shell_state_dir(config_id, "box")
        state_file = sdir / "s1.json"
        self.assertEqual((stat.S_IMODE(state_file.stat().st_mode), stat.S_IMODE((sdir / "s1.lock").stat().st_mode)), (0o600, 0o600))
        self.assertNotIn(secret, json.dumps(r))
        with mock.patch.object(transport, "ssh_call", side_effect=AssertionError("offline")):
            listing = svc.op_session("list", scope="shell", host="box", config=self.config)
        self.assertEqual((listing["scope"], listing["sessions"][0]["env_keys"], listing["sessions"][0]["endpoint_matches"]), ("shell", ["SECRET"], True))
        self.assertNotIn(secret, json.dumps(listing))

        # Security refusals: permissive file (op_shell & list), wrong owner, symlink state file, oversize file, broken-symlink dir.
        state_file.chmod(0o644)
        with self.assertRaisesRegex(ValueError, "permissions"):
            shell.op_shell("echo hi", session="s1", config=self.config)
        with self.assertRaisesRegex(ValueError, "permissions"):
            shell.list_shell_sessions(self.host_cfg(ssh="sim-a"), config_id, self.config)
        state_file.chmod(0o600)
        with mock.patch.object(os, "geteuid", return_value=os.geteuid() + 1):
            with self.assertRaisesRegex(ValueError, "ownership"):
                shell._read_session_file(state_file)
        bad, outside = sdir / "bad.json", self.tmp / "outside.json"
        outside.write_text('{"host_endpoint":"sim-a|"}')
        bad.symlink_to(outside)
        big = sdir / "big.json"
        big.write_text("{" + " " * (300 * 1024) + "}")
        with self.assertRaisesRegex(ValueError, "symlink"):
            shell.op_shell("echo hi", session="bad", config=self.config)
        with self.assertRaisesRegex(ValueError, "oversize"):
            shell.op_shell("echo hi", session="big", config=self.config)
        with self.assertRaisesRegex(ValueError, "symlink"):
            shell.list_shell_sessions(self.host_cfg(ssh="sim-a"), config_id, self.config)
        bad.unlink()
        big.unlink()

        # Structural corruption self-heals cleanly.
        for raw_bytes in (b"{not json", b"[]", b"\xff\xfe"):
            state_file.write_bytes(raw_bytes)
            state_file.chmod(0o600)
            row = next(s for s in shell.list_shell_sessions(self.host_cfg(ssh="sim-a"), config_id, self.config)["sessions"] if s["name"] == "s1")
            self.assertEqual(row["status"], "corrupt")
            healed = shell.op_shell("echo healed", session="s1", config=self.config)
            self.assertEqual((healed["status"], healed["reset_reason"], healed["env_keys"]), ("completed", "corrupt_state", []))

        # Endpoint pinning: ssh change ignores old env/cwd with reset_reason="endpoint_changed".
        shell.op_shell(f"cd /tmp && export SECRET={secret}", session="s1", config=self.config)
        self.write_hosts('schema_version = 2\ndefault_host = "box"\n[hosts.box]\nssh = "sim-b"\nshell = "bash"\npath = ["/opt/first"]\n')
        with mock.patch.object(transport, "ssh_call", side_effect=AssertionError("offline")):
            l2 = svc.op_session("list", scope="shell", host="box", config=self.config)
        self.assertEqual((l2["sessions"][0]["endpoint_matches"], l2["sessions"][0]["reset_reason"]), (False, "endpoint_changed"))
        r_ep = shell.op_shell('pwd; echo "SECRET=${SECRET-unset}"', session="s1", config=self.config)
        self.assertEqual((r_ep["reset_reason"], r_ep["stdout"], r_ep["env_keys"]), ("endpoint_changed", f"{self.home}\nSECRET=unset\n", []))

        # Broken-symlink state dir refused consistently; cwd fallback, missing explicit cwd, and PATH precedence.
        self.write_hosts('schema_version = 2\ndefault_host = "lbox"\n[hosts.lbox]\nssh = "sim-box"\nshell = "bash"\n[hosts.box]\nssh = "sim-b"\nshell = "bash"\npath = ["/opt/first"]\n')
        shell.shell_state_dir(config_id, "lbox").symlink_to(self.tmp / "missing-state-target")
        for fn in (
            lambda: svc.op_session("reset", name="x", scope="shell", host="lbox", config=self.config),
            lambda: svc.op_session("list", scope="shell", host="lbox", config=self.config),
            lambda: shell.op_shell("echo hi", session="x", host="lbox", config=self.config),
        ):
            with self.assertRaisesRegex(ValueError, "symlink"):
                fn()

        gone = self.tmp / "gone-cwd"
        gone.mkdir()
        self.assertEqual(shell.op_shell(f"cd {gone} && export PATH=\"/custom:$PATH\"", host="box", session="cwdtest", config=self.config)["cwd"], str(gone))
        gone.rmdir()
        rfb = shell.op_shell("pwd", host="box", session="cwdtest", config=self.config)
        self.assertEqual((rfb["cwd_fallback"], rfb["cwd"], rfb["stdout"]), (True, str(self.home), f"{self.home}\n"))
        self.assertTrue(any("fell back" in w for w in rfb["warnings"]))
        before = shell.session_file_path(config_id, "box", "cwdtest").read_text(encoding="utf-8")
        rmis = shell.op_shell("pwd", host="box", session="cwdtest", cwd="/definitely/missing/cwd", config=self.config)
        self.assertEqual((rmis["status"], rmis["exit_code"], rmis["state_updated"], rmis.get("_exec_failed")), ("cwd_not_found", 1, False, True))
        self.assertEqual(shell.session_file_path(config_id, "box", "cwdtest").read_text(encoding="utf-8"), before)
        self.write_hosts('schema_version = 2\ndefault_host = "box"\n[hosts.box]\nssh = "sim-b"\nshell = "bash"\npath = ["/opt/second"]\n')
        r_path = shell.op_shell('printf "%s" "$PATH"', host="box", session="cwdtest", config=self.config)["stdout"]
        self.assertTrue(r_path.startswith("/custom:") and "/opt/first" in r_path and "/opt/second" not in r_path)
        self.assertTrue(shell.op_shell('printf "%s" "$PATH"', host="box", config=self.config)["stdout"].startswith("/opt/second:"))

    def test_shell_flock_serialization_shared_timeout_budget_and_session_reset(self):
        self.write_hosts(
            'schema_version = 2\ndefault_host = "box"\n'
            '[hosts.box]\nssh = "sim-box"\nshell = "bash"\n'
            '[hosts.auto]\nssh = "sim-auto"\nshell = "auto"\n'
        )
        config_id = shell.shell_config_id(self.config)
        lock_path = shell.session_lock_path(config_id, "box", "busy")
        lock_path.parent.mkdir(parents=True, exist_ok=True)
        lock_path.parent.chmod(0o700)
        held = open_lock(lock_path)
        try:
            fcntl.flock(held, fcntl.LOCK_EX | fcntl.LOCK_NB)
            r = shell.op_shell("echo hi", session="busy", timeout_sec=0.15, config=self.config)
            self.assertEqual((r["status"], r["timed_out"], r["error"], r.get("_exec_failed")), ("timed_out", True, "session_busy", True))
            with self.assertRaisesRegex(ValueError, "session_busy"):
                svc.op_session("reset", name="busy", scope="shell", host="box", config=self.config)
        finally:
            held.close()

        # Lock wait subtracts from shared SSH timeout budget; auto fallback shares one wall-clock deadline.
        b_lock = shell.session_lock_path(config_id, "box", "budget")
        held2 = open_lock(b_lock)
        try:
            fcntl.flock(held2, fcntl.LOCK_EX | fcntl.LOCK_NB)
            def release_soon():
                time.sleep(0.25)
                try:
                    fcntl.flock(held2, fcntl.LOCK_UN)
                    held2.close()
                except OSError:
                    pass
            t_rel = threading.Thread(target=release_soon, daemon=True)
            t_rel.start()
            seen: list[float] = []
            orig_stream = transport.ssh_run_stream
            with mock.patch.object(transport, "ssh_run_stream", side_effect=lambda *a, **kw: (seen.append(float(kw["timeout_sec"])), orig_stream(*a, **kw))[1]):
                rb = shell.op_shell("echo hi", session="budget", timeout_sec=1.0, config=self.config)
            t_rel.join(timeout=1.5)
            self.assertEqual((rb["status"], rb["stdout"], len(seen)), ("completed", "hi\n", 1))
            self.assertTrue(0.2 < seen[0] < 0.85, seen)
        finally:
            try:
                held2.close()
            except OSError:
                pass

        calls: list[tuple[str, float]] = []
        def fallback_budget(_host, cmd, **kwargs):
            ts = float(kwargs["timeout_sec"])
            calls.append((cmd, ts))
            if cmd.startswith("bash "):
                time.sleep(0.25)
                return {"returncode": 127, "stdout": b"", "stderr": b"bash: command not found\n", "timed_out": False, "stdout_bytes": 0, "stderr_bytes": 24, "stdout_omitted_bytes": 0, "stderr_omitted_bytes": 0}
            time.sleep(ts)
            return {"returncode": None, "stdout": b"", "stderr": b"", "timed_out": True, "stdout_bytes": 0, "stderr_bytes": 0, "stdout_omitted_bytes": 0, "stderr_omitted_bytes": 0, "duration_sec": ts}
        with mock.patch.object(transport, "ssh_run_stream", side_effect=fallback_budget):
            r2 = shell.op_shell("echo hi", host="auto", timeout_sec=0.8, config=self.config)
        self.assertEqual(([c[0] for c in calls], r2["status"], r2["timed_out"], r2["exit_code"], r2.get("_exec_failed")), (["bash --noprofile --norc", "/bin/sh"], "timed_out", True, None, True))
        self.assertLess(calls[1][1], 0.65, calls)

        # Concurrent same-session invocations serialize and reset offline.
        marker = self.tmp / "first-started"
        with ThreadPoolExecutor(max_workers=2) as pool:
            fut1 = pool.submit(shell.op_shell, f"touch {marker}; sleep 0.35; export X=one; echo one", host="box", session="conc", config=self.config)
            deadline = time.monotonic() + 3.0
            while not marker.exists() and time.monotonic() < deadline:
                time.sleep(0.02)
            fut2 = pool.submit(shell.op_shell, 'echo "X=$X"', host="box", session="conc", config=self.config)
            r_c1, r_c2 = fut1.result(), fut2.result()
        self.assertEqual((r_c1["stdout"], r_c2["stdout"]), ("one\n", "X=one\n"))
        with mock.patch.object(transport, "ssh_call", side_effect=AssertionError("offline")):
            self.assertIn("conc", [s["name"] for s in svc.op_session("list", scope="shell", host="box", config=self.config)["sessions"]])
            reset = svc.op_session("reset", name="conc", scope="shell", host="box", config=self.config)
            self.assertEqual((reset["reset"], reset["existed"]), (True, True))
            self.assertNotIn("conc", [s["name"] for s in svc.op_session("list", scope="shell", host="box", config=self.config)["sessions"]])


class ShellProbeDoctorTests(ShellTestBase):
    def test_shell_only_posix_probe_init_doctor_and_mixed_fleet(self):
        self.write_hosts(
            'schema_version = 2\ndefault_host = "shellbox"\n'
            '[hosts.shellbox]\nssh = "sim-shell"\nshell = "auto"\n'
            '[hosts.shellbox.env]\nDATA_ROOT = "/tmp"\n'
            '[hosts.managedbox]\nssh = "sim-managed"\n'
        )
        shared_ok = self.home / "shared-ok"
        shared_ok.mkdir()
        (shared_ok / "file.txt").write_text("x")
        with mock.patch.dict(os.environ, {"FAKE_SSH_MINIMAL_HOSTS": "sim-shell"}):
            probe = svc.op_host_probe("sim-shell", config=self.config)
            self.assertEqual((probe["platform"], probe["shell_ready"], probe["managed_ready"], probe["capabilities"]["worker_ok"], probe["capabilities"]["tools"]["env0"]), ("posix", True, False, False, True))
            self.assertTrue({"tmux", "rsync"}.issubset(set(probe["missing_tools"])))
            self.assertFalse((self.home / ".local" / "share" / "remote-run-v2").exists())

            created = svc.op_init("sim-shell", name="shellnew", config=self.config)
            self.assertEqual((created["platform"], created["shell_ready"], created["managed_ready"]), ("posix", True, False))
            self.assertTrue("tmux" in " ".join(created["warnings"]) and "python3" in " ".join(created["warnings"]))
            self.assertIsNone(cfg.load_hosts_config(self.config)[1]["shellnew"]["gpu"])

            self.clear_ssh_log()
            doc = svc.op_doctor(host="shellnew", config=self.config)
            self.assertEqual((doc["status"], doc["platform"], "_exec_failed" in doc), ("shell_ready", "posix", False))
            doc_cmds = [c["cmd"] for c in self.ssh_calls()]
            self.assertTrue(any("python3 -I -B" in cmd or "import base64" in cmd for cmd in doc_cmds), doc_cmds)
            self.assertEqual(sum(1 for cmd in doc_cmds if cmd == "/bin/sh"), 1)

            doc_bad = svc.op_doctor(
                host="shellbox", check_cmds=["sh", "definitely_missing_tool_xyz"],
                check_paths=["/tmp", "~/shared-ok", "env:DATA_ROOT", "shared:link", "workspace:link", "/definitely-missing-path-xyz"],
                config=self.config,
            )
        self.assertEqual((doc_bad["status"], doc_bad.get("_exec_failed"), doc_bad["shell"], doc_bad["shell_policy"], doc_bad["probe_shell"], doc_bad["root_validation"]), ("checks_failed", True, "bash", "auto", "sh", "shell_advisory"))
        self.assertIn("definitely_missing_tool_xyz", doc_bad["failed_commands"])
        by_input = {row["input"]: row for row in doc_bad["path_checks"]}
        self.assertTrue(all(by_input[k]["ok"] for k in ("/tmp", "~/shared-ok", "env:DATA_ROOT")))
        for spec in ("shared:link", "workspace:link"):
            self.assertEqual((by_input[spec]["ok"], by_input[spec]["reason"]), (False, "managed_workspace_unavailable"))
        self.assertEqual(set(doc_bad["missing_paths"]), {"shared:link", "workspace:link", "/definitely-missing-path-xyz"})

        # shell="sh" policy + _prepare_shell_check_paths parity + mixed doctor --all.
        with mock.patch.dict(os.environ, {"FAKE_SSH_MINIMAL_HOSTS": "sim-shell"}):
            doc_sh = shell.shell_doctor_host(self.host_cfg(name="shbox", ssh="sim-shell", shell="sh"), root_cfg=cfg.DEFAULT_REMOTE_ROOT, paths=[])
        self.assertEqual((doc_sh["shell"], doc_sh["shell_policy"], doc_sh["probe_shell"]), ("sh", "sh", "sh"))
        prep = {p["input"]: p for p in svc._prepare_shell_check_paths(["shared:escape", "workspace:escape", "/tmp", "env:DATA_ROOT/sub"], {"DATA_ROOT": "/tmp/data"})}
        self.assertEqual((prep["shared:escape"]["error"], prep["workspace:escape"]["error"], prep["env:DATA_ROOT/sub"]["resolved"]), ("managed_workspace_unavailable", "managed_workspace_unavailable", "/tmp/data/sub"))

        def fake_doctor_ssh(host_cfg, payload, **kwargs):
            if host_cfg["name"] == "managedbox":
                return {"status": "ready", "workspace_state": "none", "resources": {"cpu_count": 8}, "active_run_details": [], "gpu": {"observed": [], "idle_gpu_count": 0, "gpu_idle": False}, "missing_tools": [], "failed_commands": []}
            raise RuntimeError("ssh exited 127: /bin/sh: 1: python3: not found")
        with mock.patch.dict(os.environ, {"FAKE_SSH_MINIMAL_HOSTS": "sim-shell"}), mock.patch.object(svc_doctor, "_doctor_ssh_call", side_effect=fake_doctor_ssh):
            fleet = svc.op_doctor(all_hosts=True, config=self.config)
        self.assertNotIn("_exec_failed", fleet)
        by = {h["host"]: h for h in fleet["hosts"]}
        self.assertEqual((by["managedbox"]["status"], by["shellbox"]["status"]), ("ready", "shell_ready"))

    def test_windows_readonly_probe_init_refusal_shell_doctor_and_msys_guard(self):
        win_base = {"returncode": 0, "stderr": b"", "timed_out": False, "stdout_bytes": 10, "stderr_bytes": 0, "stdout_omitted_bytes": 0, "stderr_omitted_bytes": 0}
        def make_res(stdout: bytes, rc: int = 0):
            return {**win_base, "returncode": rc, "stdout": stdout, "stdout_bytes": len(stdout)}
        def windows_dispatch(ps=True, pwsh=False, default_shell="cmd", reg="", cmd_ok=True):
            calls = []
            def _run(_host, cmd, **kwargs):
                calls.append(cmd)
                if cmd in ("/bin/sh", "bash --noprofile --norc") or cmd.startswith("bash "):
                    return make_res(b"", 1) | {"stderr": b"'x' is not recognized as an internal or external command\n", "stderr_bytes": 60}
                if cmd == "echo %OS%":
                    return make_res(b"Windows_NT\r\n" if default_shell == "cmd" else b"%OS%\r\n")
                if cmd == "cmd /c echo %OS%":
                    return make_res(b"Windows_NT\r\n") if cmd_ok else make_res(b"'cmd' is not recognized\r\n", 1)
                if cmd == "cmd /c ver":
                    return make_res(b"Microsoft Windows [Version 10.0.19045.0]\r\n") if cmd_ok else make_res(b"", 1)
                if cmd == r"reg query HKLM\SOFTWARE\OpenSSH /v DefaultShell":
                    if reg:
                        paths = {"powershell": r"C:\Windows\System32\WindowsPowerShell\v1.0\powershell.exe", "pwsh": r"C:\Program Files\PowerShell\7\pwsh.exe", "cmd": r"C:\Windows\System32\cmd.exe", "gitbash": r"C:\Program Files\Git\bin\bash.exe"}
                        return make_res(("HKEY_LOCAL_MACHINE\\SOFTWARE\\OpenSSH\r\n    DefaultShell    REG_SZ    " + paths[reg] + "\r\n").encode())
                    return make_res(b"ERROR: not found\r\n", 1)
                if cmd.startswith("powershell "):
                    return make_res(b"WIN:5.1.19041.0\r\n", 0) if ps else make_res(b"", 1)
                if cmd.startswith("pwsh "):
                    return make_res(b"WIN:7.4.1\r\n", 0) if pwsh else make_res(b"", 1)
                return make_res(b"", 1)
            return _run, calls

        host_cfg = self.host_cfg(name="win", ssh="sim-win")
        dispatch, calls = windows_dispatch(ps=True, pwsh=False)
        with mock.patch.object(transport, "ssh_run_stream", side_effect=dispatch):
            caps = shell.probe_host_capabilities(host_cfg, root_cfg=cfg.DEFAULT_REMOTE_ROOT, paths=[])
        self.assertEqual((caps["platform"], caps["shell_ready"], caps["managed_ready"], caps["default_shell_hint"], caps["windows"]["powershell_version"], caps["windows"]["os_env"]), ("windows", False, False, "cmd", "5.1.19041.0", "Windows_NT"))
        self.assertEqual((caps["available_shells"], caps["windows"]["available_shells"]), ({"powershell_version": "5.1.19041.0", "pwsh_version": None}, {"powershell_version": "5.1.19041.0", "pwsh_version": None}))
        self.assertTrue({"echo %OS%", "cmd /c echo %OS%", r"reg query HKLM\SOFTWARE\OpenSSH /v DefaultShell"}.issubset(set(calls)))

        # cmd default not overwritten by pwsh; registry DefaultShell authoritative; PowerShell-only fallback still classifies Windows.
        with mock.patch.object(transport, "ssh_run_stream", side_effect=windows_dispatch(ps=True, pwsh=True, default_shell="cmd")[0]):
            c_both = shell.probe_host_capabilities(host_cfg, root_cfg=cfg.DEFAULT_REMOTE_ROOT, paths=[])
        self.assertEqual((c_both["default_shell_hint"], c_both["windows"]["available_shells"]["pwsh_version"]), ("cmd", "7.4.1"))
        for reg, expect in (("powershell", "powershell"), ("pwsh", "pwsh"), ("gitbash", "gitbash")):
            with mock.patch.object(transport, "ssh_run_stream", side_effect=windows_dispatch(ps=True, pwsh=True, default_shell="unknown", reg=reg)[0]):
                self.assertEqual(shell.probe_host_capabilities(host_cfg, root_cfg=cfg.DEFAULT_REMOTE_ROOT, paths=[])["default_shell_hint"], expect)
        with mock.patch.object(transport, "ssh_run_stream", side_effect=windows_dispatch(ps=True, pwsh=False, default_shell="unknown", cmd_ok=False)[0]):
            c_ps = shell.probe_host_capabilities(host_cfg, root_cfg=cfg.DEFAULT_REMOTE_ROOT, paths=[])
        self.assertEqual((c_ps["platform"], c_ps["default_shell_hint"]), ("windows", "unknown"))

        # Stage-1 MSYS detection + SSH 255 never triggers Stage 2.
        msys_out = b"RR\tbegin\t1\nRR\tuname_s\tMINGW64_NT-10.0-22621\nRR\tuname_r\t3.4.10\nRR\tarch\tx86_64\nRR\tos_name\tWindows Git Bash\nRR\tis_wsl\t0\nRR\ttool.sh\t/usr/bin/sh\nRR\troot_state\tpending\nRR\tend\t1\n"
        with mock.patch.object(transport, "ssh_run_stream", return_value=make_res(msys_out)):
            c_msys = shell.probe_host_capabilities(host_cfg, root_cfg=cfg.DEFAULT_REMOTE_ROOT, paths=[])
        self.assertEqual((c_msys["platform"], c_msys["default_shell_hint"], c_msys["shell_ready"]), ("windows", "gitbash", False))
        calls255 = []
        with mock.patch.object(transport, "ssh_run_stream", side_effect=lambda _h, c, **kw: (calls255.append(c), {**win_base, "returncode": 255, "stdout": b"", "stderr": b"Permission denied"})[1]):
            with self.assertRaisesRegex(RuntimeError, "exited 255"):
                shell.probe_host_capabilities(host_cfg, root_cfg=cfg.DEFAULT_REMOTE_ROOT, paths=[])
        self.assertEqual(calls255, ["/bin/sh"])

        # init refusal, remote-run shell unsupported_platform (incl. pinned bash/sh and MSYS wrapper guard), doctor windows_detected.
        self.write_hosts(
            'schema_version = 2\ndefault_host = "win"\n[hosts.win]\nssh = "sim-win"\n'
            '[hosts.winbash]\nssh = "sim-win"\nshell = "bash"\n[hosts.winsh]\nssh = "sim-win"\nshell = "sh"\n'
            '[hosts.msys]\nssh = "sim-msys"\nshell = "bash"\n'
        )
        with mock.patch.object(shell_probe, "probe_host_capabilities", return_value=caps):
            with self.assertRaisesRegex(ValueError, "Phase 2"):
                svc.op_init("sim-win", name="winnew", config=self.config)
        self.assertNotIn("winnew", cfg.load_hosts_config(self.config)[1])

        with mock.patch.object(transport, "ssh_run_stream", side_effect=dispatch):
            rw_sh = shell.op_shell("echo hi", host="win", config=self.config)
        self.assertEqual((rw_sh["status"], rw_sh["platform"], rw_sh["default_shell_hint"], rw_sh.get("_exec_failed")), ("unsupported_platform", "windows", "cmd", True))
        with mock.patch.object(transport, "ssh_call", side_effect=RuntimeError("ssh exited 127: python3: not found")), \
             mock.patch.object(transport, "ssh_run_stream", side_effect=dispatch):
            doc = svc.op_doctor(host="win", config=self.config)
            fleet = svc.op_doctor(all_hosts=True, config=self.config)
        self.assertEqual((doc["status"], doc.get("_exec_failed"), fleet.get("_exec_failed"), fleet["hosts"][0]["status"]), ("windows_detected", True, True, "windows_detected"))

        for h in ("winbash", "winsh"):
            with mock.patch.dict(os.environ, {"FAKE_SSH_WINDOWS_HOSTS": "sim-win", "FAKE_SSH_WINDOWS_NOTFOUND": "1"}):
                rp = shell.op_shell("echo hi", host=h, config=self.config)
            self.assertEqual((rp["status"], rp["platform"], rp["default_shell_hint"], rp["exit_code"], rp.get("_exec_failed")), ("unsupported_platform", "windows", "cmd", None, True))

        msys_bin = self.tmp / "msys-bin"
        make_exec(msys_bin / "uname", "#!/bin/sh\necho MINGW64_NT-10.0-22621\n")
        sentinel = self.tmp / "msys-user-command-ran"
        with mock.patch.dict(os.environ, {"FAKE_SSH_MSYS_HOSTS": "sim-msys", "FAKE_SSH_MSYS_BIN": str(msys_bin)}):
            rm = shell.op_shell(f"touch {sentinel}", host="msys", config=self.config)
        self.assertEqual((rm["status"], rm["platform"], rm["default_shell_hint"], rm["exit_code"], rm.get("_exec_failed"), sentinel.exists()), ("unsupported_platform", "windows", "gitbash", None, True, False))

    def test_doctor_fallback_classification_darwin_ram_and_wsl_drvfs(self):
        for exc in (
            TimeoutError("timed out"),
            RuntimeError("ssh exited 255: Permission denied (publickey)."),
            RuntimeError("ssh exited 1: remote-run: clean worker refusal"),
            RuntimeError("offline"),
            RuntimeError('ssh exited 1: Traceback (most recent call last):\n  File "<remote:remote_run_local.worker.bundle>", line 42\nKeyError: "x"\n'),
            RuntimeError("ssh exited 1: remote-run: Incompatible remote worker protocol reply"),
            RuntimeError('ssh exited 1: File "remote_run_local/worker/control.py", permission denied opening /tmp/x'),
        ):
            self.assertFalse(svc._doctor_fallback_eligible(exc), str(exc))
        for exc in (
            RuntimeError("ssh exited 127: /bin/sh: 1: python3: not found"),
            RuntimeError("ssh exited 1: python3: command not found"),
            RuntimeError("ssh exited 126: /bin/sh: 1: python3: Permission denied"),
            RuntimeError("ssh exited 1: 'python3' is not recognized as an internal or external command"),
            RuntimeError("ssh exited 1: python3 : The term 'python3' is not recognized"),
            RuntimeError('ssh exited 1:   File "<remote:remote_run_local.worker.bundle>", line 10\nSyntaxError: invalid syntax'),
            RuntimeError("ssh exited 1: AttributeError: module 'hashlib' has no attribute 'file_digest'"),
            RuntimeError("ssh exited 1: remote-run requires Python 3.11+"),
        ):
            self.assertTrue(svc._doctor_fallback_eligible(exc), str(exc))

        for bval, expect in ((16 * 1024**3, 16.0), (8 * 1024**3, 8.0), (512 * 1024**2, 0.5)):
            caps = shell._build_posix_capabilities({"complete": True, "keyvals": {"uname_s": "Darwin", "uname_r": "23.5.0", "os_name": "macOS", "mem_total_kb": str(bval), "mem_avail_kb": "0"}, "fs_lines": [], "cmd_rows": [], "path_rows": []}, "~/remote-run")
            self.assertEqual((caps["os_family"], caps["resources"]["ram_total_gib"]), ("darwin", expect))
        df_line = "/dev/sdb1 104857600 10485760 94371840 10% /mnt/ext_ssd"
        for is_wsl, expect_drvfs in (("0", False), ("1", True)):
            caps_l = shell._build_posix_capabilities({"complete": True, "keyvals": {"uname_s": "Linux", "uname_r": "6.8", "os_name": "Ubuntu", "is_wsl": is_wsl, "mem_total_kb": str(16 * 1024 * 1024)}, "fs_lines": [df_line], "cmd_rows": [], "path_rows": []}, "~/remote-run")
            self.assertEqual((caps_l["resources"]["ram_total_gib"], caps_l["resources"]["filesystems"][0]["is_wsl_drvfs"]), (16.0, expect_drvfs))

    def test_probe_root_validation_readonly_transport_truncation_and_budget_clamping(self):
        host_cfg = self.host_cfg()
        probe = lambda root: shell.probe_host_capabilities(host_cfg, root_cfg=root, paths=[])

        ready_root = self.tmp / "ready-root"
        ready_root.mkdir()
        (ready_root / ".remote-run-root.json").write_text('{"schema_version": 2, "created_at": "2024-01-01T00:00:00Z"}', encoding="utf-8")
        c_ok = probe(str(ready_root))
        self.assertEqual((c_ok["root_state"], c_ok["root_error"], c_ok["root_validation"]), ("ready", "", "shell_advisory"))
        for unsafe in (str(self.home), str(self.tmp)):
            c_u = probe(unsafe)
            self.assertEqual(c_u["root_state"], "invalid")
            self.assertIn("unsafe remote root", c_u["root_error"])

        real_root, link_root = self.tmp / "real-root", self.tmp / "link-root"
        real_root.mkdir()
        link_root.symlink_to(real_root)
        c_lnk = probe(str(link_root))
        self.assertEqual(c_lnk["root_state"], "invalid")
        self.assertIn("symlink", c_lnk["root_error"])

        marker_root, out_m = self.tmp / "marker-root", self.tmp / "outside-marker.json"
        marker_root.mkdir()
        out_m.write_text('{"schema_version": 2, "created_at": "x"}')
        (marker_root / ".remote-run-root.json").symlink_to(out_m)
        c_mk = probe(str(marker_root))
        self.assertEqual(c_mk["root_state"], "invalid")
        self.assertIn("symlink", c_mk["root_error"])

        bad_root = self.tmp / "bad-marker-root"
        bad_root.mkdir()
        bm = bad_root / ".remote-run-root.json"
        bm.write_text("not json")
        c_bm = probe(str(bad_root))
        self.assertEqual(c_bm["root_state"], "invalid")
        self.assertIn("marker", c_bm["root_error"])
        bm.unlink()
        bm.mkdir()
        self.assertEqual(probe(str(bad_root))["root_state"], "invalid")
        bm.rmdir()
        bm.write_text("")
        self.assertEqual(probe(str(bad_root))["root_state"], "invalid")

        c_pend = probe(str(self.home / "pending-root"))
        self.assertEqual((c_pend["root_state"], c_pend["root_error"]), ("pending", ""))
        if os.geteuid() != 0:
            ro_parent = self.tmp / "ro-parent"
            ro_parent.mkdir()
            ro_parent.chmod(0o555)
            try:
                c_ro = probe(str(ro_parent / "new-root"))
                self.assertEqual(c_ro["root_state"], "invalid")
                self.assertIn("not writable", c_ro["root_error"])
            finally:
                ro_parent.chmod(0o755)

        nonempty = self.tmp / "nonempty-root"
        nonempty.mkdir()
        (nonempty / "stray").write_text("x")
        c_ne = probe(str(nonempty))
        self.assertEqual(c_ne["root_state"], "invalid")
        self.assertIn("non-empty", c_ne["root_error"])
        file_root = self.tmp / "file-root"
        file_root.write_text("x")
        c_fr = probe(str(file_root))
        self.assertEqual(c_fr["root_state"], "invalid")
        self.assertIn("not a directory", c_fr["root_error"])

        # Worker enrichment overrides shell_advisory -> worker_authoritative.
        self.write_hosts('schema_version = 2\ndefault_host = "box"\n[hosts.box]\nssh = "sim-managed"\n')
        shell_caps = {"platform": "posix", "os_family": "linux", "shell_ready": True, "managed_ready": True, "tools": {"bash": "/bin/bash", "tmux": "/usr/bin/tmux", "rsync": "/usr/bin/rsync"}, "resources": {}, "notes": [], "root_state": "invalid", "root_error": "shell says bad", "root_resolved": "/shell/root", "root_validation": "shell_advisory"}
        worker_probe = {"resolved_root": "/worker/root", "root_state": "ready", "root_error": "", "tools": shell_caps["tools"], "missing_tools": [], "gpus": [], "python_version": "3.12.0", "system": {}, "filesystems": [], "wsl_nvidia_smi_hint": ""}
        with mock.patch.object(shell_probe, "probe_host_capabilities", return_value=shell_caps), mock.patch.object(transport, "ssh_call", return_value=worker_probe):
            res_w = svc.op_host_probe("sim-managed", config=self.config)
        self.assertEqual((res_w["root_validation"], res_w["capabilities"]["root_validation"], res_w["root_state"], res_w["resolved_root"], res_w["capabilities"]["root_resolved"]), ("worker_authoritative", "worker_authoritative", "ready", "/worker/root", "/worker/root"))

        # Strictly read-only transport (control_mode="reuse") never creates cache dir.
        blocked = self.tmp / "blocked-file"
        blocked.write_text("not a dir")
        cache_home, modes = blocked / "cache", []
        orig = transport.ssh_run_stream
        with mock.patch.object(transport, "ssh_run_stream", side_effect=lambda *a, **kw: (modes.append(kw.get("control_mode")), orig(*a, **kw))[1]), \
             mock.patch.dict(os.environ, {"REMOTE_RUN_SSH_CONTROL": "1", "XDG_CACHE_HOME": str(cache_home), "FAKE_SSH_WINDOWS_HOSTS": "sim-win"}):
            self.assertTrue(shell.probe_host_capabilities(self.host_cfg(ssh_mux="managed"), root_cfg=cfg.DEFAULT_REMOTE_ROOT, paths=[])["shell_ready"])
            self.assertEqual(shell.shell_doctor_host(self.host_cfg(ssh_mux="managed"), root_cfg=cfg.DEFAULT_REMOTE_ROOT, paths=[])["status"], "shell_ready")
            self.assertEqual(shell.probe_host_capabilities(self.host_cfg(ssh="sim-win", ssh_mux="managed"), root_cfg=cfg.DEFAULT_REMOTE_ROOT, paths=[])["platform"], "windows")
        self.assertTrue(modes and all(m == "reuse" for m in modes) and not cache_home.exists())

        # Truncated probe output fails explicitly (mock + real 256 KiB overflow), and Stage-2 clamps remaining budget.
        trunc_res = {"returncode": 0, "stdout": b"RR\tbegin\t1\nRR\tend\t1\n", "stderr": b"", "timed_out": False, "stdout_bytes": 262145, "stderr_bytes": 0, "stdout_omitted_bytes": 100, "stderr_omitted_bytes": 0, "stdout_truncated": True, "stderr_truncated": False, "duration_sec": 0.1}
        with mock.patch.object(transport, "ssh_run_stream", return_value=trunc_res):
            c_tr = shell.probe_host_capabilities(host_cfg, root_cfg=cfg.DEFAULT_REMOTE_ROOT, paths=[])
            d_tr = shell.shell_doctor_host(host_cfg, root_cfg=cfg.DEFAULT_REMOTE_ROOT, paths=[])
        self.assertEqual((c_tr["shell_ready"], c_tr["truncated"], c_tr["error"], d_tr["status"], d_tr["truncated"], d_tr["error"], d_tr.get("_exec_failed")), (False, True, "probe_output_truncated", "checks_failed", True, "probe_output_truncated", True))
        self.assertNotIn("commands", c_tr)
        caps_big = shell.probe_host_capabilities(host_cfg, root_cfg=cfg.DEFAULT_REMOTE_ROOT, paths=[], check_cmds=["x" * 24000 for _ in range(12)])
        self.assertEqual((caps_big["truncated"], caps_big["error"], caps_big["shell_ready"]), (True, "probe_output_truncated", False))

        stage_calls: list[tuple[str, float]] = []
        def slow_stage1(_h, cmd, **kwargs):
            stage_calls.append((cmd, float(kwargs["timeout_sec"])))
            if cmd == "/bin/sh":
                time.sleep(0.15)
                return {"returncode": 1, "stdout": b"", "stderr": b"'x' is not recognized\n", "timed_out": False, "stdout_bytes": 0, "stderr_bytes": 17, "stdout_omitted_bytes": 0, "stderr_omitted_bytes": 0}
            return {"returncode": None, "stdout": b"", "stderr": b"", "timed_out": True, "stdout_bytes": 0, "stderr_bytes": 0, "stdout_omitted_bytes": 0, "stderr_omitted_bytes": 0}
        with mock.patch.object(transport, "ssh_run_stream", side_effect=slow_stage1):
            with self.assertRaises(TimeoutError):
                shell.probe_host_capabilities(host_cfg, root_cfg=cfg.DEFAULT_REMOTE_ROOT, paths=[], timeout=0.3)
        self.assertTrue(len(stage_calls) >= 2 and all(0 < t <= 0.22 for _, t in stage_calls[1:]), stage_calls)


class ShellCliTests(ShellTestBase):
    def test_cli_shell_raw_json_exit_codes_quoting_broken_repo_and_sessions(self):
        self.write_hosts(
            'schema_version = 2\ndefault_host = "box"\n'
            '[hosts.box]\nssh = "sim-box"\nshell = "bash"\n'
            '[hosts.dead]\nssh = "sim-dead"\nshell = "bash"\n'
        )
        # Raw stdout + binary passthrough + exit propagation (0, 42, 124 timeout, 1 cwd_not_found/transport_error).
        self.assertEqual((self.cli("shell", "--host", "box", "printf 'hello'").stdout, self.cli("shell", "--host", "box", "printf '\\377'", text=False).stdout), ("hello", b"\xff"))
        for cmd, code in (("exit 0", 0), ("exit 42", 42)):
            raw, js = self.cli("shell", "--host", "box", cmd), self.cli("shell", "--host", "box", "--json", cmd)
            self.assertEqual((raw.returncode, js.returncode, json.loads(js.stdout)["exit_code"]), (code, code, code))
        raw_to, js_to = self.cli("shell", "--host", "box", "--timeout", "0.2", "sleep 3"), self.cli("shell", "--host", "box", "--json", "--timeout", "0.2", "sleep 3")
        self.assertEqual((raw_to.returncode, js_to.returncode, json.loads(js_to.stdout)["status"]), (124, 124, "timed_out"))
        js_cwd, raw_cwd = self.cli("shell", "--host", "box", "--json", "--cwd", "/definitely/missing/cwd", "pwd"), self.cli("shell", "--host", "box", "--cwd", "/definitely/missing/cwd", "pwd")
        self.assertEqual((js_cwd.returncode, json.loads(js_cwd.stdout)["status"], raw_cwd.returncode), (1, "cwd_not_found", 1))
        self.assertIn("cwd_not_found", raw_cwd.stderr)
        js_dead = self.cli("shell", "--host", "dead", "--json", "echo hi", env={"FAKE_SSH_DEAD_HOSTS": "sim-dead"})
        raw_dead = self.cli("shell", "--host", "dead", "echo hi", env={"FAKE_SSH_DEAD_HOSTS": "sim-dead"})
        self.assertEqual((js_dead.returncode, json.loads(js_dead.stdout)["status"], raw_dead.returncode), (1, "transport_error", 1))
        self.assertIn("Connection timed out", raw_dead.stderr)

        # Truncation stderr note, single-string quoting & leading-dash '--', broken repo isolation, offline session scope, host upsert policies.
        raw_om = self.cli("shell", "--host", "box", "--max-output-bytes", "256", "python3 -c " + repr_shell("print('y'*1000)"))
        self.assertTrue(raw_om.returncode == 0 and "output truncated" in raw_om.stderr and "omitted" in raw_om.stdout)
        self.assertEqual(self.cli("shell", "--host", "box", "echo 'a;b'").stdout, "a;b\n")
        self.clear_ssh_log()
        for bad_argv in (["shell", "--host", "box", "echo", "a b"], ["shell", "--host", "box", "echo", "x", "--json"], ["shell", "--host", "box", "-v"]):
            self.assertNotEqual(self.cli(*bad_argv).returncode, 0)
        self.assertEqual(self.ssh_calls(), [])
        p_dash = self.cli("shell", "--host", "box", "--", "-v")
        self.assertTrue(p_dash.returncode == 2 and "-v" in p_dash.stderr)

        broken = self.tmp / "broken-repo"
        broken.mkdir()
        (broken / ".remote-run.toml").write_text("this is not valid toml [[[")
        self.assertEqual(self.cli("shell", "--host", "box", "--session", "csess", "cd /tmp && export A=1", cwd=broken).returncode, 0)
        lst = json.loads(self.cli("session", "list", "--scope", "shell", "--host", "box", cwd=broken).stdout)
        self.assertEqual(([s["name"] for s in lst["sessions"]], lst["sessions"][0]["env_keys"]), (["csess"], ["A"]))
        self.assertTrue(json.loads(self.cli("session", "reset", "csess", "--scope", "shell", "--host", "box", cwd=broken).stdout)["reset"])
        self.assertEqual(json.loads(self.cli("session", "list", "--scope", "shell", "--host", "box", cwd=broken).stdout)["sessions"], [])

        up = json.loads(self.cli("host", "upsert", "newh", "--ssh", "sim-new", "--ssh-mux", "config", "--shell", "sh").stdout)
        self.assertEqual((up["ssh_mux"], up["shell"]), ("config", "sh"))
        self.assertEqual((json.loads(self.cli("hosts").stdout)["hosts"]["newh"]["ssh_mux"], json.loads(self.cli("hosts").stdout)["hosts"]["newh"]["shell"]), ("config", "sh"))
        hosts_text = self.config.read_text(encoding="utf-8")
        self.assertTrue('ssh_mux = "config"' in hosts_text and 'shell = "sh"' in hosts_text)
        # Multi-host offline session list requires --host when default_host omitted; sole host succeeds.
        self.write_hosts('schema_version = 2\n[hosts.box]\nssh = "sim-box"\nshell = "bash"\n[hosts.other]\nssh = "sim-other"\nshell = "bash"\n')
        shell.op_shell("export A=1", host="box", session="multi", config=self.config)
        with mock.patch.object(transport, "ssh_call", side_effect=AssertionError("offline")):
            self.assertEqual([s["name"] for s in svc.op_session("list", scope="shell", host="box", config=self.config)["sessions"]], ["multi"])
            with self.assertRaises(ValueError):
                svc.op_session("list", scope="shell", config=self.config)
            self.assertTrue(svc.op_session("reset", name="multi", scope="shell", host="box", config=self.config)["reset"])
        self.write_hosts('schema_version = 2\n[hosts.box]\nssh = "sim-box"\nshell = "bash"\n')
        with mock.patch.object(transport, "ssh_call", side_effect=AssertionError("offline")):
            self.assertEqual(svc.op_session("list", scope="shell", config=self.config)["host"], "box")

    def test_cli_shell_stdin_multiline_session_bounds_and_validation(self):
        self.write_hosts('schema_version = 2\ndefault_host = "box"\n[hosts.box]\nssh = "sim-box"\nshell = "bash"\n')
        multiline = "X='sq \"dq\" `bt`'\nprintf '%s\\n' \"$X\"\n"
        p_raw = self.cli("shell", "--host", "box", "--stdin", input=multiline)
        p_json = self.cli("shell", "--host", "box", "--stdin", "--json", input=multiline)
        self.assertEqual((p_raw.returncode, p_raw.stdout), (0, 'sq "dq" `bt`\n'))
        self.assertEqual((p_json.returncode, json.loads(p_json.stdout)["stdout"]), (0, 'sq "dq" `bt`\n'))

        work_dir = self.tmp / "stdin_work"
        work_dir.mkdir()
        p_s1 = self.cli("shell", "--host", "box", "--session", "st1", "--cwd", str(work_dir), "--stdin", "--json", input="export STDIN_KEY='hello world'\npwd\n")
        self.assertEqual((p_s1.returncode, json.loads(p_s1.stdout)["state_updated"], json.loads(p_s1.stdout)["cwd"]), (0, True, str(work_dir)))
        p_s2 = self.cli("shell", "--host", "box", "--session", "st1", "--stdin", "--json", input="printf '%s|%s\\n' \"$PWD\" \"$STDIN_KEY\"\n")
        self.assertEqual(json.loads(p_s2.stdout)["stdout"].strip(), f"{work_dir}|hello world")

        # Exact 65536-byte command over --stdin succeeds.
        exact_stdin = ("true" + " " * (shell.MAX_SHELL_COMMAND_BYTES - 5) + "\n").encode("utf-8")
        self.assertEqual(json.loads(self.cli("shell", "--host", "box", "--stdin", "--json", text=False, input=exact_stdin).stdout.decode())["status"], "completed")

        # Fast in-process validation matrix for both positional and --stdin (raw + --json) BEFORE SSH.
        self.clear_ssh_log()
        for argv, stdin_bytes, needle in (
            (["shell", "--host", "box", "--stdin", "echo hi"], b"echo two", "never both"),
            (["shell", "--host", "box", "--stdin", ""], b"echo two", "never both"),
            (["shell", "--host", "box"], None, "COMMAND or --stdin"),
            (["shell", "--host", "box", "--stdin"], b"", "non-empty"),
            (["shell", "--host", "box", "--stdin"], b"echo " + b"x" * 65532, "65536"),
            (["shell", "--host", "box", "--stdin"], b"echo a\x00b", "NUL"),
            (["shell", "--host", "box", "--stdin"], b"\xff\xfe", "UTF-8"),
            (["shell", "--host", "box", ""], None, "non-empty"),
            (["shell", "--host", "box", "true" + " " * (shell.MAX_SHELL_COMMAND_BYTES - 3)], None, "65536"),
            (["shell", "--host", "box", "--timeout", "0", "true"], None, "timeout_sec"),
            (["shell", "--host", "box", "--max-output-bytes", "255", "true"], None, "max_output_bytes"),
            (["shell", "--host", "box", "--max-output-bytes", "262145", "true"], None, "max_output_bytes"),
            (["shell", "--host", "box", "--env", "BADENV", "true"], None, "--env"),
        ):
            rc_raw, _, err_raw = self.cli_inproc(argv, stdin_bytes=stdin_bytes)
            self.assertEqual(rc_raw, 1, argv)
            self.assertIn("remote-run:", err_raw)
            self.assertIn(needle, err_raw)
            rc_js, out_js, _ = self.cli_inproc([argv[0], "--json", *argv[1:]], stdin_bytes=stdin_bytes)
            self.assertEqual((rc_js, out_js["status"]), (1, "invalid_request"))
            self.assertIn(needle, out_js["error"])
        # Representative real-subprocess raw + --json validation checks for --stdin pipe errors.
        for inp, needle in ((b"", "non-empty"), (b"echo " + b"x" * 65532, "65536"), (b"\xff\xfe", "UTF-8")):
            pr = self.cli("shell", "--host", "box", "--stdin", text=False, input=inp)
            pj = self.cli("shell", "--host", "box", "--stdin", "--json", text=False, input=inp)
            self.assertTrue(pr.returncode == 1 and b"remote-run:" in pr.stderr and needle.encode() in pr.stderr)
            self.assertEqual((pj.returncode, json.loads(pj.stdout.decode())["status"]), (1, "invalid_request"))
        self.assertEqual(self.ssh_calls(), [])

        # Direct bounded read unit checks: stops at 65537 bytes on 1 MiB stream; StringIO/BytesIO/None fallback.
        class _CountingStream:
            def __init__(self, total: int) -> None:
                self.remaining, self.read_bytes, self.buffer = total, 0, self
            def read(self, n: int = -1) -> bytes:
                take = self.remaining if (n is None or n < 0) else min(self.remaining, n)
                self.remaining -= take
                self.read_bytes += take
                return b"a" * take

        big = _CountingStream(1024 * 1024)
        with mock.patch.object(sys, "stdin", big), self.assertRaisesRegex(ValueError, "65536"):
            rr_cli._read_shell_command_stdin()
        self.assertEqual(big.read_bytes, shell.MAX_SHELL_COMMAND_BYTES + 1)
        with mock.patch.object(sys, "stdin", io.StringIO("line1\n  line2 \n")):
            self.assertEqual(rr_cli._read_shell_command_stdin(), "line1\n  line2 \n")
        with mock.patch.object(sys, "stdin", io.StringIO("\udcff")), self.assertRaisesRegex(ValueError, "UTF-8"):
            rr_cli._read_shell_command_stdin()
        with mock.patch.object(sys, "stdin", None), self.assertRaisesRegex(ValueError, "readable stdin"):
            rr_cli._read_shell_command_stdin()
        with mock.patch.object(sys, "stdin", io.BytesIO(b"echo ok\n")):
            self.assertEqual(rr_cli._read_shell_command_stdin(), "echo ok\n")
        with mock.patch.object(sys, "stdin", io.BytesIO(b"\xff\xfe")), self.assertRaisesRegex(ValueError, "UTF-8"):
            rr_cli._read_shell_command_stdin()
        with mock.patch.object(sys, "stdin", io.BytesIO(b"a" * (shell.MAX_SHELL_COMMAND_BYTES + 1))), self.assertRaisesRegex(ValueError, "65536"):
            rr_cli._read_shell_command_stdin()

        # Closed fd 0 (<&-) sets sys.stdin = None in CPython: raw stderr (no traceback) & --json invalid_request.
        raw_closed = subprocess.run(["/bin/sh", "-c", '"$@" <&-', "--", *CLI_PY, "shell", "--host", "box", "--stdin"], env=self.env, capture_output=True, text=True)
        js_closed = subprocess.run(["/bin/sh", "-c", '"$@" <&-', "--", *CLI_PY, "shell", "--host", "box", "--json", "--stdin"], env=self.env, capture_output=True, text=True)
        self.assertTrue(raw_closed.returncode == 1 and "Traceback" not in raw_closed.stderr and "readable stdin" in raw_closed.stderr)
        js_closed_obj = json.loads(js_closed.stdout)
        self.assertTrue(js_closed.returncode == 1 and "Traceback" not in js_closed.stderr and js_closed_obj["status"] == "invalid_request" and "readable stdin" in js_closed_obj["error"])

    def test_s3_wrapper_framing_pwsh_nonwindows_probe_and_session_safety(self):
        self.write_hosts(
            'schema_version = 2\ndefault_host = "box"\n'
            '[hosts.box]\nssh = "sim-box"\nshell = "bash"\n'
            '[hosts.shbox]\nssh = "sim-box"\nshell = "sh"\n'
        )
        # H2: set -a in session does not export internal __rr_* variables or brick session; __RR_*/__rr_* env rejected.
        cjk_dir = self.tmp / "中文目录"
        cjk_dir.mkdir()
        r1 = shell.op_shell(f"cd {repr_shell(str(cjk_dir))} && set -a && FOO=bar_s3", host="box", session="seta", config=self.config)
        self.assertEqual((r1["status"], r1["exit_code"], r1["state_updated"], r1["cwd"]), ("completed", 0, True, str(cjk_dir)))
        self.assertIn("FOO", r1["env_keys"])
        self.assertFalse(any(k.startswith(("__rr_", "__RR_")) for k in r1["env_keys"]))
        r2 = shell.op_shell('printf "%s|%s" "$PWD" "$FOO"', host="box", session="seta", config=self.config)
        self.assertEqual((r2["status"], r2["stdout"]), ("completed", f"{cjk_dir}|bar_s3"))
        for bad_k in ("__RR_N1", "__rr_finished", "REMOTE_RUN_FOO"):
            with self.assertRaisesRegex(ValueError, "reserved"):
                shell.op_shell("true", host="box", env_vars={bad_k: "1"}, config=self.config)

        # H3: bash `set` / `declare -f` and sh `set -x; exec 2>&1` never forge or corrupt framing.
        r_set = shell.op_shell("set; declare -f; echo AFTER_SET", host="box", session="seta", config=self.config)
        self.assertEqual((r_set["status"], r_set["exit_code"], r_set["state_updated"]), ("completed", 0, True))
        self.assertIn("AFTER_SET", r_set["stdout"])
        r_x = shell.op_shell("set -x; exec 2>&1; echo TRACED_SH", host="shbox", session="shx", config=self.config)
        self.assertEqual((r_x["status"], r_x["exit_code"], r_x["state_updated"]), ("completed", 0, True))
        self.assertIn("TRACED_SH", r_x["stdout"])

        # M8 + L4: Linux/macOS host with pwsh or powershell returning NONWIN is NOT classified as Windows.
        win_base = {"returncode": 0, "stderr": b"", "timed_out": False, "stdout_bytes": 10, "stderr_bytes": 0, "stdout_omitted_bytes": 0, "stderr_omitted_bytes": 0}
        def linux_pwsh_dispatch(_h, cmd, **kw):
            if cmd.startswith(("pwsh ", "powershell ")):
                return {**win_base, "returncode": 0, "stdout": b"NONWIN\n"}
            return {**win_base, "returncode": 1, "stdout": b"", "stderr": b"not found\n"}
        host_cfg = self.host_cfg(name="linpwsh", ssh="sim-linpwsh")
        with mock.patch.object(transport, "ssh_run_stream", side_effect=linux_pwsh_dispatch):
            c_nonwin = shell.probe_host_capabilities(host_cfg, root_cfg=cfg.DEFAULT_REMOTE_ROOT, paths=[])
        self.assertEqual(c_nonwin["platform"], "unknown")

        def win_pwsh_only_dispatch(_h, cmd, **kw):
            if cmd.startswith("pwsh "):
                return {**win_base, "returncode": 0, "stdout": b"WIN:7.4.1\r\n"}
            return {**win_base, "returncode": 1, "stdout": b"", "stderr": b"not found\n"}
        with mock.patch.object(transport, "ssh_run_stream", side_effect=win_pwsh_only_dispatch):
            c_win = shell.probe_host_capabilities(host_cfg, root_cfg=cfg.DEFAULT_REMOTE_ROOT, paths=[])
        self.assertEqual((c_win["platform"], c_win["available_shells"]["pwsh_version"]), ("windows", "7.4.1"))

        # M9 + Py3.8+: tilde-user check, strict schema_version=2 marker, and Python 3.8 worker threshold.
        bad_root = self.tmp / "bad_marker_root"
        bad_root.mkdir()
        (bad_root / ".remote-run-root.json").write_text('{"schema_version": 20, "created_at": "2026-01-01"}\n')
        c_m = shell.probe_host_capabilities(self.host_cfg(), root_cfg=str(bad_root), paths=[], check_cmds=["~other/bin/foo"])
        self.assertEqual((c_m["root_state"], c_m["commands"][0]["reason"]), ("invalid", "unsupported_tilde_user"))
        c_38 = shell._build_posix_capabilities({"complete": True, "keyvals": {"uname_s": "Linux", "python_version": "3.8.18", "tool.bash": "/bin/bash", "tool.tmux": "/usr/bin/tmux", "tool.rsync": "/usr/bin/rsync"}, "fs_lines": [], "cmd_rows": [], "path_rows": []}, "~/rr")
        c_37 = shell._build_posix_capabilities({"complete": True, "keyvals": {"uname_s": "Linux", "python_version": "3.7.17", "tool.bash": "/bin/bash", "tool.tmux": "/usr/bin/tmux", "tool.rsync": "/usr/bin/rsync"}, "fs_lines": [], "cmd_rows": [], "path_rows": []}, "~/rr")
        self.assertTrue(c_38["worker_ok"] and c_38["managed_ready"])
        self.assertFalse(c_37["worker_ok"] or c_37["managed_ready"])
        self.assertIn("python3>=3.8", c_37["missing_managed_tools"])

        # L1: list_shell_sessions is strictly read-only (refuses 0755 dir without chmodding), oversize state degrades cleanly.
        cfg_id = shell.shell_config_id(self.config)
        sdir = shell.shell_state_dir(cfg_id, "box")
        sdir.chmod(0o755)
        try:
            with self.assertRaisesRegex(ValueError, "permissions"):
                shell.list_shell_sessions(self.host_cfg(name="box", ssh="sim-box"), cfg_id, self.config)
            self.assertEqual(stat.S_IMODE(sdir.stat().st_mode), 0o755)
        finally:
            sdir.chmod(0o700)
        with mock.patch.object(shell.sessions, "MAX_SESSION_FILE_BYTES", 64):
            r_big = shell.op_shell("export BIGVAR=1234567890", host="box", session="toobig", config=self.config)
        self.assertEqual((r_big["status"], r_big["exit_code"], r_big["state_updated"], r_big["state_reason"]), ("completed", 0, False, "session_state_too_large"))


if __name__ == "__main__":
    unittest.main()
