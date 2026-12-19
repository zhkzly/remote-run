"""Unit tests for the zero-dependency remote_run_local.worker package and in-memory bundle (v2)."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
import fcntl
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
import types
import unittest
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from tests._helpers import NVIDIA_SMI_STUB, ROOT, make_exec
from remote_run_local import core, transport
from remote_run_local.worker import control as control_mod
from remote_run_local.worker import gpu as gpu_mod
from remote_run_local.worker import probe as probe_mod
from remote_run_local.worker import pull_prune as pull_prune_mod
from remote_run_local.worker import runs as runs_mod
from remote_run_local.worker import runtime as runtime_mod
from remote_run_local.worker import workspace as workspace_mod

rw = types.SimpleNamespace()
for _module in (core, workspace_mod, gpu_mod, runs_mod, probe_mod, pull_prune_mod, runtime_mod, control_mod):
    vars(rw).update(vars(_module))


def worker_bundle(directory: Path) -> Path:
    path = directory / "worker_bundle.py"
    path.write_text(transport.worker_source(), encoding="utf-8")
    return path


def _pool_env(base: Path) -> tuple[Path, Path, str]:
    root = base / "remote_root"
    rw.ensure_root_owned(root)
    bin_dir = base / "bin"
    bin_dir.mkdir(parents=True, exist_ok=True)
    for tool in ("tmux", "rsync"):
        make_exec(bin_dir / tool)
    (bin_dir / "bash").symlink_to(shutil.which("bash") or "/bin/bash")
    make_exec(bin_dir / "nvidia-smi", NVIDIA_SMI_STUB)
    return root, bin_dir, rw.build_trusted_host_path(os.environ.get("PATH", ""), [str(bin_dir)])


def _demo_workspace(root: Path) -> tuple[Path, Path]:
    wdir = root / "projects" / "demo" / "workspaces" / "default"
    sdir = root / "projects" / "demo" / "shared"
    (wdir / "ckpt").mkdir(parents=True, exist_ok=True)
    (sdir / "data").mkdir(parents=True, exist_ok=True)
    (sdir / "data" / "train.bin").write_text("x\n")
    (sdir / "empty_dir").mkdir(exist_ok=True)
    rw.write_json(wdir / rw.WORKSPACE_MARKER, {
        "schema_version": rw.SCHEMA_VERSION, "project_id": "demo", "workspace_id": "default", "managed": True,
    })
    return wdir, sdir


def _worker_request(trusted: str, wdir: Path, sdir: Path | str = "", **overrides) -> dict:
    req = {
        "host": "box", "gpu_managed": False, "gpus": [], "gpu_uuids": [], "gpu_lock_keys": [],
        "locks_dir": "", "workdir": str(wdir), "shared_dir": str(sdir), "rel_subdir": "",
        "project_id": "demo", "workspace_id": "default", "session": "", "session_key": "",
        "config_env": {}, "invocation_env": {}, "ssh_base_env": {"PATH": trusted},
        "effective_path": trusted, "trusted_path": trusted, "argv": ["true"], "shell": "",
    }
    req.update(overrides)
    return req


def _seed_worker_run(root: Path, name: str, request: dict | None, *, state: dict | None = None, marker: bool = True) -> Path:
    job = root / "runs" / name
    (job / "artifacts").mkdir(parents=True, exist_ok=True)
    if marker:
        rw.write_json(job / rw.RUN_MARKER, {"schema_version": rw.SCHEMA_VERSION, "run_id": name})
    if request is not None:
        rw.write_json(job / "request.json", request)
    rw.write_json(job / "state.json", state or {
        "run_id": name, "status": "queued", "waiting_for_lock": False, "submitted_at": rw.now(),
    })
    return job


def _spawn_holding_lock(lock_path: Path, mode: str, ready: str) -> subprocess.Popen:
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    open_flags = "os.O_RDONLY|os.O_CREAT" if mode == "LOCK_SH" else "os.O_RDWR|os.O_CREAT"
    proc = subprocess.Popen([
        sys.executable, "-c",
        f"import fcntl,os,time; fd=os.open({str(lock_path)!r},{open_flags},0o600); "
        f"fcntl.flock(fd,fcntl.{mode}); print({ready!r},flush=True); time.sleep(20)",
    ], stdout=subprocess.PIPE, text=True)
    if proc.stdout is None or proc.stdout.readline().strip() != ready:
        _stop_proc(proc)
        raise RuntimeError(f"lock holder failed to become ready for {lock_path}")
    return proc


def _stop_proc(proc: subprocess.Popen) -> None:
    if proc.stdout is not None:
        proc.stdout.close()
    if proc.poll() is None:
        proc.kill()
    proc.wait(timeout=5)


def _live_scan_fixture(base: Path, *, child_pgid: int, child_identity) -> types.SimpleNamespace:
    root = base / "rr-v2"
    rw.ensure_root_owned(root)
    runs = root / "runs"
    rw.private_directory(runs)
    locks_a, locks_b = root / "locks", root / "other-locks"
    locks_a.mkdir(exist_ok=True)
    locks_b.mkdir(exist_ok=True)
    trusted = os.environ.get("PATH", "/usr/bin:/bin")
    ident = rw.process_identity(os.getpid())
    now_dt = datetime.now(timezone.utc)

    holder_ab = _seed_worker_run(root, "run-holder-ab", {
        "host": "box", "locks_dir": str(locks_a), "gpu_lock_keys": ["gpu-A", "gpu-B"], "gpus": [0, 1],
        "project_id": "proj-holder", "project_label": "holder-proj", "workspace_id": "default", "git_branch": "main",
        "workdir": "/secret/workdir/ab", "shared_dir": "/secret/shared/ab", "session": "secret-session-ab",
        "argv": ["python", "SECRET_ARGV"], "shell": "", "config_env": {"TOKEN": "SECRET_CENV"}, "invocation_env": {"KEY": "SECRET_IENV"},
    }, state={
        "run_id": "run-holder-ab", "status": "queued", "waiting_for_lock": True, "held_gpu_locks": ["gpu-A"],
        "worker_pid": os.getpid(), "worker_identity": ident,
        "submitted_at": (now_dt - timedelta(minutes=2)).isoformat(), "cwd": "/secret/cwd/path",
    }, marker=False)
    other_locks = _seed_worker_run(root, "run-other-locks", {
        "host": "box", "locks_dir": str(locks_b), "gpu_lock_keys": ["gpu-B"], "gpus": [1],
    }, state={
        "run_id": "run-other-locks", "status": "running", "held_gpu_locks": ["gpu-B"],
        "worker_pid": os.getpid(), "worker_identity": ident, "started_at": now_dt.isoformat(),
    }, marker=False)
    dead_worker = _seed_worker_run(root, "run-dead-worker", {
        "host": "box", "locks_dir": str(locks_a), "gpu_lock_keys": ["gpu-B"], "gpus": [1], "shell": "SECRET_SHELL",
    }, state={
        "run_id": "run-dead-worker", "status": "running", "held_gpu_locks": ["gpu-B"],
        "worker_pid": 999999999, "child_pgid": child_pgid, "child_identity": child_identity, "started_at": now_dt.isoformat(),
    }, marker=False)
    no_held_locks = _seed_worker_run(root, "run-no-held-locks", {
        "host": "box", "locks_dir": str(locks_a), "gpu_lock_keys": ["gpu-C"], "gpus": [2], "project_id": "p-noheld1234",
    }, state={
        "run_id": "run-no-held-locks", "status": "running", "worker_pid": os.getpid(), "worker_identity": ident,
        "started_at": (now_dt - timedelta(seconds=30)).isoformat(),
    }, marker=False)
    term_run = _seed_worker_run(root, "run-terminal-old", {"host": "box", "project_id": "term"}, state={"run_id": "run-terminal-old", "status": "completed"}, marker=False)
    waiter_a = _seed_worker_run(root, "run-waiter-a", {
        "host": "box", "workdir": str(root / "adhoc"), "locks_dir": str(locks_a), "gpu_lock_keys": ["gpu-A"], "gpus": [0],
    }, state={
        "run_id": "run-waiter-a", "status": "queued", "waiting_for_lock": True,
        "worker_pid": os.getpid(), "worker_identity": ident, "submitted_at": (now_dt - timedelta(seconds=12)).isoformat(),
    }, marker=False)
    grace_ok = _seed_worker_run(root, "run-grace-ok", {"host": "box", "workdir": str(root / "adhoc")}, state={
        "run_id": "run-grace-ok", "status": "queued", "waiting_for_lock": False,
        "submitted_at": (now_dt - timedelta(seconds=1)).isoformat(),
    }, marker=False)
    return types.SimpleNamespace(
        root=root, runs=runs, locks_a=locks_a, locks_b=locks_b, trusted=trusted, ident=ident, now_dt=now_dt,
        holder_ab=holder_ab, other_locks_holder=other_locks, dead_worker_live_child=dead_worker,
        no_held_locks_run=no_held_locks, term_run=term_run, waiter_a=waiter_a, grace_ok=grace_ok,
    )


class RemoteWorkerTests(unittest.TestCase):
    def test_standalone_bundle_zero_local_imports(self):
        """transport.worker_source() runs isolated under -I -B outside the repo for PAYLOAD and _worker modes."""
        with tempfile.TemporaryDirectory() as tmp:
            t = Path(tmp)
            self.assertFalse(t.resolve().is_relative_to(ROOT.resolve()))
            empty_cwd = t / "empty_cwd"
            empty_cwd.mkdir()
            bundle = worker_bundle(t)
            source = transport.worker_source()
            self.assertNotIn("from remote_worker", source)
            self.assertNotIn(str(ROOT), source)
            env = {"PATH": os.environ.get("PATH", ""), "HOME": os.environ.get("HOME", "/tmp")}

            # PAYLOAD mode + sys.modules isolation check.
            payload_root = t / "payload_root"
            payload = {"protocol_version": 2, "action": "list", "script": source, "host": {"name": "box", "root": str(payload_root), "path": []}, "limit": 5}
            check_mods = (
                "bad=[(m.__name__,getattr(m,'__file__',None)) for m in list(sys.modules.values()) "
                f"if getattr(m,'__file__',None) and str(m.__file__).startswith({str(ROOT)!r})]\n"
                "remote=[(m.__name__,getattr(m,'__file__',None)) for m in list(sys.modules.values()) "
                "if getattr(m,'__name__','').startswith('remote_run_local')]\n"
                "assert remote and all(str(f).startswith('<remote:') for _,f in remote), remote\n"
                "assert not bad, bad\n"
            )
            inspect_boot = (
                "import json,sys\np=json.loads(sys.stdin.buffer.readline().decode('utf-8'))\n"
                "exec(compile(p['script'],'<remote:remote_run_local.worker.bundle>','exec'),{'PAYLOAD':p})\n"
                + check_mods + "print('ISOLATED_PAYLOAD_OK')\n"
            )
            proc = subprocess.run([sys.executable, "-I", "-B", "-c", inspect_boot], cwd=empty_cwd, env=env, input=json.dumps(payload) + "\n", capture_output=True, text=True, check=True)
            self.assertIn("ISOLATED_PAYLOAD_OK", proc.stdout)
            self.assertEqual(core.parse_reply(proc.stdout), {"runs": []})
            self.assertFalse(payload_root.exists())

            # _worker mode via file execution and exec(compile) dispatch isolation.
            trusted = rw.build_trusted_host_path(os.environ.get("PATH", ""), [])
            root = t / "worker_root"
            workspace_mod.ensure_root_owned(root)
            wdir = root / "adhoc"
            wdir.mkdir(parents=True)
            out1, out2 = t / "worker_out.txt", t / "worker_out2.txt"
            job = _seed_worker_run(root, "run-isolated", _worker_request(
                trusted, wdir, "", project_id="", workspace_id="",
                argv=[sys.executable, "-c", f"import pathlib; pathlib.Path({str(out1)!r}).write_text('isolated-ok')"],
            ), marker=False)
            proc_w = subprocess.run([sys.executable, "-I", "-B", str(bundle), "_worker", str(root), str(job)], cwd=empty_cwd, env=env, capture_output=True, text=True, check=True)
            self.assertEqual((out1.read_text(encoding="utf-8"), core.read_json(job / "state.json")["status"], (job / "worker.py").exists()), ("isolated-ok", "completed", False))
            self.assertNotIn(str(ROOT), proc_w.stdout + proc_w.stderr)

            job2 = _seed_worker_run(root, "run-isolated-inspect", _worker_request(
                trusted, wdir, "", project_id="", workspace_id="",
                argv=[sys.executable, "-c", f"import pathlib; pathlib.Path({str(out2)!r}).write_text('isolated-ok-2')"],
            ), marker=False)
            inspect_worker = (
                "import sys\nsrc=open(sys.argv[1], encoding='utf-8').read()\n"
                "sys.argv=[sys.argv[1],'_worker',sys.argv[2],sys.argv[3]]\n"
                "exec(compile(src, sys.argv[1], 'exec'), {'__name__':'__main__'})\n"
                + check_mods + "print('ISOLATED_WORKER_OK')\n"
            )
            proc_i = subprocess.run([sys.executable, "-I", "-B", "-c", inspect_worker, str(bundle), str(root), str(job2)], cwd=empty_cwd, env=env, capture_output=True, text=True, check=True)
            self.assertIn("ISOLATED_WORKER_OK", proc_i.stdout)
            self.assertEqual(out2.read_text(encoding="utf-8"), "isolated-ok-2")

    def test_patterns_utf8_log_slicing_and_filters(self):
        self.assertEqual((rw.validate_pattern("docs/generated/"), rw.validate_pattern("**/*.trace")), ("docs/generated/", "**/*.trace"))
        for bad in ("/abs", "!negate", "a/../b", "foo**bar"):
            with self.assertRaises(ValueError):
                rw.validate_pattern(bad)
        self.assertTrue(rw.match_pattern("docs/generated/a.html", "docs/generated/"))
        self.assertTrue(rw.match_pattern("docs/generated", "docs/generated/"))
        self.assertFalse(rw.match_pattern("docs/generated2/a.html", "docs/generated/"))
        self.assertTrue(rw.match_pattern("a.trace", "**/*.trace") and rw.match_pattern("sub/dir/b.trace", "**/*.trace"))
        self.assertFalse(rw.match_pattern("sub/dir/b.txt", "**/*.trace"))

        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            log = base / "run.log"
            text = "ab中文字🚀xy"
            raw = text.encode("utf-8")
            log.write_bytes(raw)
            p1 = rw.read_log_slice(log, offset=0, tail_bytes=4)
            p2 = rw.read_log_slice(log, offset=2, tail_bytes=2)
            self.assertEqual((p1["text"], p1["next_offset"], p1["truncated"], p2["text"], p2["next_offset"]), ("ab", 2, True, "中", 5))
            chunks, off = [p1["text"], p2["text"]], p2["next_offset"]
            while off < len(raw):
                page = rw.read_log_slice(log, offset=off, tail_bytes=3)
                self.assertGreater(page["next_offset"], off)
                chunks.append(page["text"])
                off = page["next_offset"]
            self.assertEqual("".join(chunks), text)
            self.assertNotIn("\ufffd", "".join(chunks))

            # Active partial sequence, tail continuation skip, missing/binary/raw log, corrupt lead, pure continuation tail.
            partial = base / "partial.log"
            partial.write_bytes(b"ok" + "中".encode("utf-8")[:2])
            pa = rw.read_log_slice(partial, offset=0, tail_bytes=16, active=True)
            pa2 = rw.read_log_slice(partial, offset=2, tail_bytes=16, active=True)
            self.assertEqual((pa["text"], pa["next_offset"], pa2["text"], pa2["next_offset"]), ("ok", 2, "", 2))
            ptail = rw.read_log_slice(log, offset=None, tail_bytes=5)
            self.assertEqual(ptail["text"], "xy")

            missing = base / "nope.log"
            r_bin, r_raw = rw.read_log_slice(missing, binary=True), rw.read_log_slice(missing, raw_log=True)
            self.assertEqual((r_bin["data"], "text" in r_bin, r_raw["text"], r_raw["data"]), ("", False, "", ""))

            corrupt = base / "corrupt.log"
            corrupt.write_bytes(b"\xe4Xok")
            self.assertEqual((rw.read_log_slice(corrupt, offset=0, tail_bytes=1)["next_offset"], rw.read_log_slice(corrupt, offset=1, tail_bytes=10)["text"]), (1, "Xok"))
            cont = base / "cont.log"
            cont.write_bytes(b"aaaa\x80\x80\x80")
            pt = rw.read_log_slice(cont, offset=None, tail_bytes=3)
            self.assertEqual((pt["text"], pt["next_offset"]), ("", 7))

            # Line alignment and bounded log_grep / log_exclude filters.
            noisy = base / "noisy.log"
            noisy.write_text("step=001 loss=1.0\n" + "".join(f"UserWarning: noisy spam line {i:03d}\n" for i in range(150)) + "step=002 loss=0.5\nUserWarning: more spam\nstep=003 loss=0.2\n", encoding="utf-8")
            aligned = rw.read_log_slice(noisy, offset=None, tail_bytes=80)
            self.assertTrue(aligned["truncated"] and aligned["text"].startswith(("UserWarning:", "step=")))
            filtered = rw.read_log_slice(noisy, tail_bytes=256, log_exclude="UserWarning")
            self.assertEqual((filtered["filtered"], filtered["matched_lines"]), (True, 3))
            self.assertNotIn("UserWarning", filtered["text"])
            self.assertTrue("step=001" in filtered["text"] and "step=003" in filtered["text"])
            grepped = rw.read_log_slice(noisy, tail_bytes=32, log_grep=r"step=00[23]", log_exclude="UserWarning")
            self.assertEqual((grepped["filtered"], grepped["matched_lines"], grepped["truncated"], grepped["text"]), (True, 2, True, "step=003 loss=0.2"))
            for kw, pat in (({"log_grep": "[unclosed"}, "Invalid log_grep regex"), ({"offset": 0, "log_grep": "step"}, "cannot be combined with offset"), ({"raw_log": True, "log_exclude": "UserWarning"}, "cannot be combined with raw_log")):
                with self.assertRaisesRegex(ValueError, pat):
                    rw.read_log_slice(noisy, **kw)

    def test_path_layers_and_probe_executable(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            workdir, d_inv, d_host, d_ssh = base / "ws", base / "inv_bin", base / "host_bin", base / "ssh_bin"
            for d in (workdir, d_inv, d_host, d_ssh):
                d.mkdir()
            for d, out in ((d_inv, "inv"), (d_host, "host"), (d_ssh, "ssh")):
                make_exec(d / "tool", f"#!/bin/sh\necho {out}\n")
            make_exec(d_host / "only_host")
            non_exec = base / "not_exec"
            non_exec.write_text("hi")
            non_exec.chmod(0o644)
            eff, rep = rw.resolve_path_layers([
                {"source": "invocation", "entry": str(d_inv), "allow_pending": False},
                {"source": "project", "entry": "build/bin", "allow_pending": True},
                {"source": "host", "entry": str(d_host), "allow_pending": False},
            ], str(d_ssh), workdir=workdir, strict=True)
            self.assertEqual((eff.split(os.pathsep), rep[1]["status"]), ([str(d_inv), str(workdir / "build" / "bin"), str(d_host), str(d_ssh)], "pending"))
            self.assertEqual(rw.probe_executable("tool", eff, cwd=workdir)["resolved"], str(d_inv / "tool"))
            p_abs = rw.probe_executable(str(d_host / "only_host"), eff, cwd=workdir)
            self.assertEqual((p_abs["ok"], p_abs["kind"]), (True, "literal_path"))
            p_noexec = rw.probe_executable(str(non_exec), eff, cwd=workdir)
            self.assertEqual((p_noexec["ok"], p_noexec["reason"]), (False, "not_executable"))
            make_exec(workdir / "scripts" / "run.sh")
            self.assertEqual(rw.probe_executable("scripts/run.sh", eff, cwd=workdir)["resolved"], str(workdir / "scripts" / "run.sh"))
            with self.assertRaisesRegex(ValueError, r"does not exist on host:.*bootstrapping a new env"):
                rw.resolve_path_layers([{"source": "host", "entry": str(base / "does-not-exist"), "allow_pending": False}], str(d_ssh), workdir=workdir, strict=True)

    def test_doctor_readonly_gpu_metrics_probe_init_and_live_resources(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            root, bin_dir, ssh_bin, missing_ssh = base / "rr-v2", base / "bin", base / "ssh_bin", base / "missing_ssh"
            ssh_bin.mkdir()
            for tool in ("bash", "tmux", "rsync", "cargo"):
                make_exec(bin_dir / tool)
            make_exec(bin_dir / "nvidia-smi", "#!/bin/sh\nprintf '0, GPU-aaaa, RTX 4090, 24564 MiB\\n1, GPU-bbbb, RTX 4090, 24564 MiB\\n'\n")

            with mock.patch.dict(os.environ, {"PATH": f"{ssh_bin}{os.pathsep}{missing_ssh}"}):
                res = rw.control({
                    "protocol_version": 2, "action": "doctor",
                    "host": {"name": "box", "root": str(root), "path": [str(bin_dir)], "gpu": {"devices": [0, 1]}},
                    "path_layers": [{"source": "host", "entry": str(bin_dir), "allow_pending": False}],
                    "check_cmds": ["cargo", str(bin_dir / "cargo"), "missing_tool"],
                })
            self.assertFalse(root.exists())
            self.assertEqual((res["root_state"], res["status"], res["_exec_failed"], res["failed_commands"]), ("pending", "checks_failed", True, ["missing_tool"]))
            self.assertEqual((len(res["gpu"]["observed"]), res["gpu"]["observed"][0]["uuid"], res["gpu"]["observed"][0]["locked_by_runs"]), (2, "GPU-aaaa", []))
            r = res["resources"]
            self.assertTrue(r["cpu_count"] >= 1 and len(r["loadavg"]) == 3 and r["ram_total_gib"] > 0 and r["ram_available_gib"] > 0 and r["root_disk_total_gib"] > 0 and r["root_disk_free_gib"] >= 0 and r["active_runs"] == 0)
            layer_entries = {(p["source"], p["entry"], p["status"]) for p in res["path_layers"]}
            self.assertIn(("host", str(bin_dir), "ok"), layer_entries)
            self.assertNotIn(("ssh_base", str(ssh_bin), "ok"), layer_entries)
            self.assertIn(("ssh_base", str(missing_ssh), "missing"), layer_entries)
            self.assertIn(str(ssh_bin), res["effective_path"].split(os.pathsep))

            # WSL2 [N/A] GPU metrics, active GPU/CPU run counting, probe_init (including read-only parent), 4-field fallback, NVML fast-fail, timeout.
            make_exec(bin_dir / "nvidia-smi", "#!/bin/sh\nprintf '0, GPU-wsl0, RTX 4090, 24564 MiB, [N/A], [Not Supported], [N/A]\\n1, GPU-nat1, RTX 4090, 24564 MiB, 1024 MiB, 23540 MiB, 17 %%\\n'\n")
            rw.ensure_root_owned(root)
            ident = rw.process_identity(os.getpid())
            _seed_worker_run(root, "run-live", {"locks_dir": str(root / "locks"), "gpu_lock_keys": ["gpu-GPU-nat1"]}, state={"status": "running", "worker_pid": os.getpid(), "worker_identity": ident, "held_gpu_locks": ["gpu-GPU-nat1"]}, marker=False)
            _seed_worker_run(root, "run-cpu-live", None, state={"status": "running", "worker_pid": os.getpid(), "worker_identity": ident}, marker=False)
            _seed_worker_run(root, "run-done", None, state={"status": "completed", "worker_pid": os.getpid(), "worker_identity": ident}, marker=False)
            doc = rw.control({"protocol_version": 2, "action": "doctor", "host": {"name": "box", "root": str(root), "path": [str(bin_dir)], "gpu": {"devices": [0, 1]}}, "path_layers": [{"source": "host", "entry": str(bin_dir), "allow_pending": False}], "check_cmds": []})
            obs = doc["gpu"]["observed"]
            self.assertEqual((obs[0]["memory_used_mib"], obs[0]["memory_free_mib"], obs[0]["utilization_gpu_pct"], obs[0]["locked_by_runs"]), (None, None, None, []))
            self.assertEqual((obs[1]["memory_used_mib"], obs[1]["memory_free_mib"], obs[1]["utilization_gpu_pct"], obs[1]["locked_by_runs"], doc["gpu"]["active_gpu_runs"], doc["resources"]["active_runs"]), (1024, 23540, 17, ["run-live"], ["run-live"], 2))

            pr = rw.control({"protocol_version": 2, "action": "probe_init", "host": {"name": "box", "root": str(base / "new-root"), "path": [str(bin_dir)]}})
            self.assertFalse((base / "new-root").exists())
            self.assertEqual((pr["root_state"], bool(pr["system"].get("user")), "os" in pr["system"], isinstance(pr["filesystems"], list), len(pr["gpus"])), ("pending", True, True, True, 2))
            if os.geteuid() != 0:
                ro_parent = base / "ro_data"
                ro_parent.mkdir()
                ro_parent.chmod(0o555)
                try:
                    pr_ro = rw.control({"protocol_version": 2, "action": "probe_init", "host": {"name": "box", "root": str(ro_parent / "user" / "rr-v2"), "path": [str(bin_dir)]}})
                    self.assertEqual(pr_ro["root_state"], "invalid")
                    self.assertIn("not writable", pr_ro["root_error"])
                finally:
                    ro_parent.chmod(0o755)

            make_exec(bin_dir / "nvidia-smi", '#!/bin/sh\ncase "$*" in *utilization.gpu*) exit 2 ;; *) printf \'0, GPU-fb0, OldGPU, 8192 MiB\\n\' ;; esac\n')
            doc_fb = rw.control({"protocol_version": 2, "action": "doctor", "host": {"name": "box", "root": str(root), "path": [str(bin_dir)], "gpu": {"devices": [0]}}, "path_layers": [{"source": "host", "entry": str(bin_dir), "allow_pending": False}], "check_cmds": []})
            self.assertEqual((doc_fb["gpu"]["observed"][0]["uuid"], doc_fb["gpu"]["observed"][0]["utilization_gpu_pct"]), ("GPU-fb0", None))

            count_file = base / "nvidia_calls.txt"
            make_exec(bin_dir / "nvidia-smi", f"#!/bin/sh\necho x >> {count_file}\necho 'Failed to initialize NVML: Driver/library version mismatch' >&2\nexit 18\n")
            with self.assertRaisesRegex(RuntimeError, "Failed to initialize NVML"):
                rw.query_nvidia_gpus(str(bin_dir), include_metrics=True)
            self.assertEqual(len(count_file.read_text().splitlines()), 1)

            with mock.patch.object(gpu_mod, "run_cmd", side_effect=subprocess.TimeoutExpired(["nvidia-smi"], 10)) as mcmd:
                doc_to = rw.control({"protocol_version": rw.PROTOCOL_VERSION, "action": "doctor", "host": {"name": "box", "root": str(root), "path": [str(bin_dir)], "gpu": {"devices": [0]}}, "path_layers": [{"source": "host", "entry": str(bin_dir), "allow_pending": False}], "check_cmds": []})
            self.assertEqual((doc_to["status"], doc_to["gpu_error"], doc_to["gpu"], mcmd.call_count), ("checks_failed", "nvidia-smi timed out after 10s", None, 1))
            self.assertTrue(doc_to["resources"]["active_runs"] >= 1 and len(doc_to["active_run_details"]) >= 1)

            # /proc/meminfo swap parsing matrix.
            orig_read_text = Path.read_text
            for content, expected in (
                ("MemTotal: 33554432 kB\nMemAvailable: 16777216 kB\nSwapCached: 1048576 kB\nSwapTotal: 16777216 kB\nSwapFree: 15204352 kB\n", (32.0, 16.0, 16.0, 1.5)),
                ("MemTotal: 8388608 kB\nMemAvailable: 4194304 kB\nSwapTotal: 0 kB\n", (8.0, 4.0, 0.0, 0.0)),
                ("MemTotal: 8388608 kB\nMemAvailable: 4194304 kB\nSwapTotal: 16777216 kB\n", (8.0, 4.0, 16.0, None)),
                ("MemTotal: 8388608 kB\nMemAvailable: 4194304 kB\nSwapCached: 2097152 kB\nSwapTotal: 4194304 kB\nSwapFree: 5000000 kB\n", (8.0, 4.0, 4.0, 0.0)),
            ):
                with mock.patch.object(Path, "read_text", autospec=True, side_effect=lambda p, *a, _c=content, **kw: _c if p == Path("/proc/meminfo") else orig_read_text(p, *a, **kw)):
                    self.assertEqual(rw._read_meminfo_gib(), expected)
                    if expected == (32.0, 16.0, 16.0, 1.5):
                        res_mem = rw.probe_live_resources(base, active_runs=0)
                        self.assertEqual((res_mem["swap_total_gib"], res_mem["swap_used_gib"]), (16.0, 1.5))

    def test_gpu_allocation_locks_check_paths_and_if_busy_fail(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            alloc_bin = base / "alloc_bin"
            make_exec(alloc_bin / "nvidia-smi", "#!/bin/sh\nprintf '0, GPU-zzzz, Card0, 16000 MiB\\n1, GPU-aaaa, Card1, 16000 MiB\\n'\n")
            indices, uuids, lock_keys = rw.resolve_gpu_allocation([1, 0], [0, 1], str(alloc_bin))
            _, uuids_rev, lock_keys_rev = rw.resolve_gpu_allocation([0, 1], [0, 1], str(alloc_bin))
            self.assertEqual((indices, uuids, uuids_rev, lock_keys, lock_keys_rev), ([1, 0], ["GPU-aaaa", "GPU-zzzz"], ["GPU-zzzz", "GPU-aaaa"], ["gpu-GPU-aaaa", "gpu-GPU-zzzz"], ["gpu-GPU-aaaa", "gpu-GPU-zzzz"]))

            root, bin_dir, trusted = _pool_env(base)
            locks_dir = root / "locks"
            self.assertFalse(rw._probe_gpu_lock_held(locks_dir, "gpu-GPU-0"))
            self.assertFalse(locks_dir.exists())
            wdir, sdir = _demo_workspace(root)
            (base / "secret_dir").mkdir()
            (base / "secret_dir" / "ok.txt").write_text("s\n")

            doc_idle = rw.control({
                "protocol_version": rw.PROTOCOL_VERSION, "action": "doctor",
                "host": {"name": "box", "root": str(root), "path": [str(bin_dir)], "gpu": {"devices": [0]}},
                "workdir": str(wdir), "shared_dir": str(sdir), "project_id": "demo", "path_layers": [], "check_cmds": [],
                "check_paths": ["shared:data", "shared:empty_dir", {"input": "env:SECRET_DATA/ok.txt", "resolved": str(base / "secret_dir" / "ok.txt")}, {"input": "env:MISSING_VAR", "error": "env_unset:MISSING_VAR"}],
            })
            self.assertEqual((doc_idle["status"], sorted(doc_idle["missing_paths"]), "is_wsl2" in doc_idle["resources"], doc_idle["gpu"]["idle_gpu_count"], doc_idle["gpu"]["gpu_idle"], doc_idle["gpu"]["observed"][0]["lock_free"]), ("checks_failed", ["env:MISSING_VAR", "shared:empty_dir"], True, 1, True, True))
            self.assertNotIn("secret_dir", json.dumps(doc_idle))

            ext_proc = _spawn_holding_lock(locks_dir / "gpu-GPU-0.lock", "LOCK_EX", "locked")
            try:
                self.assertTrue(rw._probe_gpu_lock_held(locks_dir, "gpu-GPU-0"))
                sh_proc = _spawn_holding_lock(locks_dir / "gpu-GPU-SH.lock", "LOCK_SH", "sh_locked")
                try:
                    self.assertFalse(rw._probe_gpu_lock_held(locks_dir, "gpu-GPU-SH"))
                finally:
                    _stop_proc(sh_proc)
                doc_ext = rw.control({"protocol_version": rw.PROTOCOL_VERSION, "action": "doctor", "host": {"name": "box", "root": str(root), "path": [str(bin_dir)], "gpu": {"devices": [0]}}, "path_layers": [], "check_cmds": []})
                obs0 = doc_ext["gpu"]["observed"][0]
                self.assertEqual((obs0["locked_externally"], obs0["lock_free"], doc_ext["gpu"]["idle_gpu_count"], doc_ext["gpu"]["gpu_idle"]), (True, False, 0, False))
                chk = rw.control({"protocol_version": rw.PROTOCOL_VERSION, "action": "check_gpu_locks", "host": {"name": "box", "root": str(root), "path": [str(bin_dir)], "gpu": {"devices": [0]}}, "gpus": [0]})
                self.assertEqual((chk["busy"], chk["busy_gpus"], chk["locked_externally"]), (True, [0], True))

                j_busy = _seed_worker_run(root, "run-busy-fail", _worker_request(trusted, wdir, sdir, gpu_managed=True, gpus=[0], gpu_uuids=["GPU-0"], gpu_lock_keys=["gpu-GPU-0"], locks_dir=str(locks_dir), if_busy="fail"))
                t0 = time.monotonic()
                rw.worker(root, j_busy)
                st_busy = rw.state_of(j_busy, root, trusted)
                self.assertTrue(time.monotonic() - t0 < 2.0 and st_busy["status"] == "busy" and st_busy["locked_externally"])
            finally:
                _stop_proc(ext_proc)

    def test_worker_env_precedence_session_shared_env_and_cleanup(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            root = base / "rr-v2"
            rw.ensure_root_owned(root)
            trusted = os.environ.get("PATH", "/usr/bin:/bin")
            expected_shared = (root / "projects" / "demo" / "shared").resolve()
            self.assertEqual(rw.validate_remote_shared_dir(root, root / "projects" / "demo" / "shared", "demo"), expected_shared)
            with self.assertRaisesRegex(ValueError, "expected"):
                rw.validate_remote_shared_dir(root, root / "projects" / "other" / "shared", "demo")
            sym_shared = root / "projects" / "symp" / "shared"
            sym_shared.parent.mkdir(parents=True)
            sym_shared.symlink_to(base)
            with self.assertRaisesRegex(ValueError, "symlink"):
                rw.validate_remote_shared_dir(root, sym_shared, "symp")

            wdir = root / "projects" / "demo" / "workspaces" / "default"
            ws_info = {"project_id": "demo", "workspace_id": "default", "workdir": str(wdir), "shared_dir": str(expected_shared), "managed": True}
            rw.prepare_remote_workspace(root, ws_info, [], trusted_path=trusted, dry_run=True, for_sync=True)
            self.assertFalse(expected_shared.exists())
            rw.prepare_remote_workspace(root, ws_info, [], trusted_path=trusted, dry_run=False, for_sync=True)
            self.assertTrue(expected_shared.is_dir())
            rw.reconcile_synced_manifest(root, str(wdir), {}, [], [])
            shutil.rmtree(expected_shared)
            fake_bin = base / "fake_bin"
            make_exec(fake_bin / "tmux", "#!/bin/sh\nexit 0\n")
            sub_trusted = f"{fake_bin}:{trusted}"
            rw.remote_submit(root, root / "runs" / "run-nosync-mkshared", {"name": "box", "root": str(root)}, {
                "host": "box", "gpus": [], "path_layers": [], "config_env": {}, "invocation_env": {},
                "workdir": str(wdir), "shared_dir": str(expected_shared), "rel_subdir": "", "project_id": "demo", "workspace_id": "default",
                "root_commit": "", "session": "", "argv": ["true"], "shell": "", "pull_policy": {"max_file_mib": 10, "exclude": []},
            }, "", sub_trusted, {"PATH": sub_trusted})
            self.assertTrue(expected_shared.is_dir())

            # Env precedence, no PYTHONUNBUFFERED magic, GPU-managed CPU run hides CUDA, REMOTE_RUN_SHARED, worker.py cleanup, session persistence.
            (wdir / "sub").mkdir(parents=True, exist_ok=True)
            out1 = root / "runs" / "run-1" / "artifacts" / "out.json"
            req1 = _worker_request(
                trusted, wdir, expected_shared, gpu_managed=True, locks_dir=str(root / "locks"),
                ssh_base_env={"PATH": trusted, "SSH_VAR": "base", "OVERRIDE": "ssh"},
                config_env={"OVERRIDE": "cfg", "CFG_VAR": "1"}, invocation_env={"OVERRIDE": "inv"},
                session="dev", session_key=rw.session_key_for(str(wdir), "dev"), argv=[],
                shell=f'cd sub && export PERSISTED=hello && {sys.executable} -c "import json,os; open({str(out1)!r}, \'w\').write(json.dumps(dict(os.environ)))"',
            )
            job1 = _seed_worker_run(root, "run-1", req1)
            (job1 / "worker.py").write_text("# large worker copy\n")
            rw.worker(root, job1)
            st1 = rw.state_of(job1, root, trusted)
            env1 = json.loads(out1.read_text())
            self.assertEqual((st1["status"], st1["exit_code"], (job1 / "worker.py").exists(), st1["artifacts_dir"]), ("completed", 0, False, str(job1 / "artifacts")))
            self.assertNotIn("PYTHONUNBUFFERED", env1)
            self.assertEqual((env1["OVERRIDE"], env1["CFG_VAR"], env1["SSH_VAR"], env1["CUDA_VISIBLE_DEVICES"], env1["REMOTE_RUN_ID"], env1["REMOTE_RUN_WORKSPACE"], env1["REMOTE_RUN_SHARED"]), ("inv", "1", "base", "", "run-1", str(wdir), str(expected_shared)))

            out2 = root / "runs" / "run-2" / "artifacts" / "out2.json"
            job2 = _seed_worker_run(root, "run-2", dict(req1, invocation_env={"PERSISTED": "from_inv"}, shell="", argv=[
                sys.executable, "-c", f"import json,os; open({str(out2)!r}, 'w').write(json.dumps({{'cwd': os.getcwd(), 'p': os.environ.get('PERSISTED')}}))"
            ]))
            rw.worker(root, job2)
            self.assertEqual((rw.read_json(job2 / "state.json")["status"], json.loads(out2.read_text())), ("completed", {"cwd": str((wdir / "sub").resolve()), "p": "from_inv"}))

            # Ad-hoc worker omits REMOTE_RUN_SHARED.
            adhoc_dir = root / "adhoc"
            adhoc_dir.mkdir(exist_ok=True)
            out_adhoc = base / "env_adhoc.json"
            job_adhoc = _seed_worker_run(root, "run-adhoc-noshared", _worker_request(
                trusted, adhoc_dir, "", project_id="", workspace_id="",
                argv=[sys.executable, "-c", f"import json,os; open({str(out_adhoc)!r},'w').write(json.dumps(dict(os.environ)))"],
            ), marker=False)
            rw.worker(root, job_adhoc)
            self.assertNotIn("REMOTE_RUN_SHARED", json.loads(out_adhoc.read_text()))

    def test_workspace_shared_links_reconcile_active_guard_and_digest(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            root, bin_dir, trusted = _pool_env(base)
            wdir = root / "projects" / "demo" / "workspaces" / "default"
            sdir = root / "projects" / "demo" / "shared"
            ws_info = {"project_id": "demo", "workspace_id": "default", "managed": True, "workdir": str(wdir), "shared_dir": str(sdir), "root_commit": "abc12345"}

            p1 = rw.prepare_remote_workspace(root, ws_info, ["cache"], trusted_path=trusted)
            link = Path(p1["workdir"]) / "cache"
            self.assertTrue(link.is_symlink() and link.resolve() == (sdir / "cache").resolve())
            (sdir / "cache" / "keep.txt").write_text("data")
            rw.prepare_remote_workspace(root, ws_info, [], trusted_path=trusted)
            self.assertTrue(not (link.exists() or link.is_symlink()) and (sdir / "cache" / "keep.txt").is_file())

            # dry-run mismatched sha256 does not prune; receiver parent symlink refused; missing managed workspace hint.
            (wdir / "a.txt").write_text("v1")
            rw.write_json(wdir / rw.SYNCED_MANIFEST, {"schema_version": 2, "updated_at": rw.now(), "files": {"a.txt": {"version": rw.file_version((wdir / "a.txt").stat()), "sha256": "0" * 64}}})
            self.assertEqual(rw.reconcile_synced_manifest(root, str(wdir), {}, ["a.txt"], [], dry_run=True)["pruned_ghost_files"], [])
            outside_dir = base / "outside_dir"
            outside_dir.mkdir()
            (wdir / "sub").symlink_to(outside_dir)
            with self.assertRaisesRegex(ValueError, "receiver parent path.*symlink"):
                rw.prepare_remote_workspace(root, ws_info, [], trusted_path=trusted, manifest_parents=["sub"])
            (wdir / "sub").unlink()
            with self.assertRaisesRegex(ValueError, "<root>/adhoc.*omit remote_dir"):
                rw.prepare_remote_workspace(root, {"project_id": "demo", "workspace_id": "wt-missing", "managed": True, "workdir": str(root / "projects" / "demo" / "workspaces" / "wt-missing")}, [], trusted_path=trusted, for_sync=False, create_if_missing=False)

            # sync_manifest_sha256 validation, propagation, require_workdir shared_dirs check, active_runs guard/warning, compact list.
            (sdir / "data").mkdir(parents=True, exist_ok=True)
            rw.prepare_remote_workspace(root, ws_info, ["data"], trusted_path=trusted, for_sync=True)
            digest_val = "a" * 64
            rw.reconcile_synced_manifest(root, str(wdir), {}, [], [], sync_manifest_sha256="not-a-sha")
            self.assertNotIn("sync_manifest_sha256", rw._read_workspace_marker(wdir))
            rw.reconcile_synced_manifest(root, str(wdir), {}, [], [], sync_manifest_sha256=digest_val)
            self.assertEqual(rw._read_workspace_marker(wdir)["sync_manifest_sha256"], digest_val)

            ident = rw.process_identity(os.getpid())
            j_live = _seed_worker_run(root, "run-live-1", {
                "host": "box", "workdir": str(wdir), "project_id": "demo", "workspace_id": "default",
                "gpus": [], "timeout_sec": 3600.0, "sync_manifest_sha256": digest_val,
            }, state={"run_id": "run-live-1", "status": "running", "submitted_at": rw.now(), "started_at": rw.now(), "worker_pid": os.getpid(), "worker_identity": ident, "child_pgid": os.getpid(), "child_identity": ident})
            self.assertEqual(rw.state_of(j_live, root, trusted)["timeout_sec"], 3600.0)
            with self.assertRaisesRegex(ValueError, "--no-sync.*--workspace"):
                rw.prepare_remote_workspace(root, ws_info, [], trusted_path=trusted, for_sync=True)

            sub_req = {"host": "box", "gpus": [], "path_layers": [], "config_env": {}, "invocation_env": {}, "workdir": str(wdir), "shared_dir": str(sdir), "rel_subdir": "", "require_workdir": True, "project_id": "demo", "workspace_id": "default", "session": "", "session_key": "", "argv": ["true"], "shell": "", "timeout_sec": 90.0}
            with self.assertRaisesRegex(ValueError, "is not mounted"):
                rw.remote_submit(root, root / "runs" / "run-bad-share", {"name": "box", "root": str(root), "path": [str(bin_dir)]}, sub_req, "# worker\n", trusted, {"PATH": trusted}, shared_dirs=["missing_share"])
            j_ok = root / "runs" / "run-ok-share"
            rec_ok = rw.remote_submit(root, j_ok, {"name": "box", "root": str(root), "path": [str(bin_dir)]}, sub_req, "# worker\n", trusted, {"PATH": trusted}, shared_dirs=["data"])
            self.assertEqual((rec_ok["timeout_sec"], rec_ok["sync_manifest_sha256"], rec_ok["active_runs_warning"]), (90.0, digest_val, [j_live.name]))
            self.assertEqual(rw.state_of(j_ok, root, trusted)["sync_manifest_sha256"], digest_val)
            rw.write_json(j_ok / "request.json", {**rw.read_json(j_ok / "request.json"), "sync_manifest_sha256": "bad-digest"})
            self.assertNotIn("sync_manifest_sha256", rw.state_of(j_ok, root, trusted))

            listed = rw.control({"protocol_version": rw.PROTOCOL_VERSION, "action": "list", "host": {"name": "box", "root": str(root), "path": [str(bin_dir)]}, "limit": 10})
            row_live = next(r for r in listed["runs"] if r["run_id"] == j_live.name)
            self.assertEqual((row_live["timeout_sec"], row_live["sync_manifest_sha256"]), (3600.0, digest_val))
            for dropped in ("worker_identity", "child_identity", "artifacts_dir", "shared_dir", "gpu_uuids", "tmux_session", "workdir", "cwd"):
                self.assertNotIn(dropped, row_live)

    def test_push_prepare_security_and_conflict_no_mkdir(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            root = base / "rr-v2"
            rw.ensure_root_owned(root)
            trusted = os.environ.get("PATH", "/usr/bin:/bin")
            wdir = root / "projects" / "demo" / "workspaces" / "default"
            sdir = root / "projects" / "demo" / "shared"
            ws_info = {"project_id": "demo", "workspace_id": "default", "workdir": str(wdir), "shared_dir": str(sdir), "managed": True, "root_commit": ""}
            wdir.mkdir(parents=True)
            rw.write_json(wdir / rw.WORKSPACE_MARKER, {"schema_version": rw.SCHEMA_VERSION, "project_id": "demo", "workspace_id": "default", "root_commit": "", "sync_completed": False, "shared_links": {}})
            with self.assertRaisesRegex(ValueError, "sync_completed=false"):
                rw.push_prepare(root, {"target": "workspace", "workspace": ws_info, "dest": "data/a.bin", "files": ["data/a.bin"], "create_parents": ["data"]}, trusted_path=trusted)

            rw.write_json(wdir / rw.WORKSPACE_MARKER, {"schema_version": rw.SCHEMA_VERSION, "project_id": "demo", "workspace_id": "default", "root_commit": "", "sync_completed": True, "shared_links": {"shared-cache": str(sdir / "shared-cache")}})
            rw.write_json(wdir / rw.SYNCED_MANIFEST, {"schema_version": rw.SCHEMA_VERSION, "files": {"src/app.py": {"sha256": "0" * 64, "version": [0, 0, 0, 0, 0]}}})
            (wdir / "sym_dir").symlink_to(base)
            for payload, pat in (
                ({"dest": "src/app.py", "files": ["src/app.py"], "create_parents": ["src"]}, "synced code file"),
                ({"dest": "shared-cache/x.bin", "files": ["shared-cache/x.bin"], "shared_dirs": ["shared-cache"], "create_parents": ["shared-cache"]}, r"\[workspace\]\.shared"),
                ({"dest": "sub/.env.local", "files": ["sub/.env.local"], "create_parents": ["sub"]}, "security-excluded"),
                ({"dest": "sub", "files": ["sub/ok.txt"], "create_parents": ["sub/.git"]}, "security-excluded push parent"),
                ({"dest": "shared-cache", "files": [], "shared_dirs": ["shared-cache"], "create_parents": ["shared-cache/sub"]}, "mount path"),
                ({"dest": "sym_dir/x.bin", "files": ["sym_dir/x.bin"], "create_parents": ["sym_dir"]}, "symlink"),
            ):
                with self.assertRaisesRegex(ValueError, pat):
                    rw.push_prepare(root, {"target": "workspace", "workspace": ws_info, **payload}, trusted_path=trusted)

            _seed_worker_run(root, "run-ws-busy", {"host": "box", "workdir": str(wdir), "project_id": "demo", "workspace_id": "default"}, state={"run_id": "run-ws-busy", "status": "running", "worker_pid": os.getpid(), "worker_identity": rw.process_identity(os.getpid())}, marker=False)
            with self.assertRaisesRegex(ValueError, "active runs"):
                rw.push_prepare(root, {"target": "workspace", "workspace": ws_info, "dest": "extra/x.bin", "files": ["extra/x.bin"], "create_parents": ["extra"]}, trusted_path=trusted)

            res_dry = rw.push_prepare(root, {"target": "shared", "workspace": ws_info, "dest": "bundle", "files": ["bundle/a.bin"], "create_parents": ["bundle"], "dry_run": True}, trusted_path=trusted)
            self.assertEqual((sdir.exists(), res_dry["parents_created"]), (False, False))
            (sdir / "bundle").mkdir(parents=True)
            (sdir / "bundle" / "a.bin").write_bytes(b"existing")
            res_no_mk = rw.push_prepare(root, {"target": "shared", "workspace": ws_info, "dest": "bundle", "files": ["bundle/a.bin", "bundle/new_sub/b.bin"], "create_parents": ["bundle", "bundle/new_sub"], "overwrite": False, "dry_run": False}, trusted_path=trusted)
            self.assertEqual((res_no_mk["active_runs_warning"], res_no_mk["parents_created"], (sdir / "bundle" / "new_sub").exists()), (["run-ws-busy"], False, False))
            with self.assertRaisesRegex(ValueError, "Cannot overwrite project shared files"):
                rw.push_prepare(root, {"target": "shared", "workspace": ws_info, "dest": "bundle", "files": ["bundle/a.bin"], "create_parents": ["bundle"], "overwrite": True, "dry_run": False}, trusted_path=trusted)
            res_mk = rw.push_prepare(root, {"target": "shared", "workspace": ws_info, "dest": "bundle", "files": [], "create_parents": ["bundle", "bundle/new_sub/deep"], "overwrite": False, "dry_run": False}, trusted_path=trusted)
            self.assertTrue(res_mk["parents_created"] and (sdir / "bundle" / "new_sub" / "deep").is_dir())

    def test_pull_eligible_shared_security_and_stage_sweep(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            root = base / "rr-v2"
            ws_info = {"project_id": "demo", "workspace_id": "default", "workdir": str(root / "projects" / "demo" / "workspaces" / "default"), "shared_dir": str(root / "projects" / "demo" / "shared")}
            with self.assertRaisesRegex(ValueError, "does not exist"):
                rw.control({"protocol_version": rw.PROTOCOL_VERSION, "action": "pull_shared", "host": {"name": "box", "root": str(root)}, "workspace": ws_info, "shared_paths": ["report.json"]})
            self.assertFalse(root.exists())

            rw.ensure_root_owned(root)
            # Stale pull stage sweep removes owned old stages but never unmanaged dirs.
            stages = root / "pull-stages"
            rw.private_directory(stages)
            unmanaged, owned = stages / "stage-foreign", stages / "stage-owned"
            unmanaged.mkdir()
            (unmanaged / "keep.txt").write_text("do-not-delete")
            owned.mkdir()
            rw.write_json(owned / rw.PULL_STAGE_MARKER, {"schema_version": 2, "stage_id": "stage-owned"})
            old = time.time() - 7200
            os.utime(unmanaged, (old, old))
            os.utime(owned, (old, old))
            rw._cleanup_stale_pull_stages(root)
            self.assertTrue((unmanaged / "keep.txt").is_file() and not owned.exists())

            # eligible_pull_files: type-neutral .pt, size/exclude, explicit --artifact override, arbitrary symlink reject.
            wdir, sdir = Path(ws_info["workdir"]), Path(ws_info["shared_dir"])
            wdir.mkdir(parents=True)
            job = _seed_worker_run(root, "run-pull-1", None, state={"status": "completed"}, marker=False)
            (job / "run.log").write_text("hi\n")
            (job / "artifacts" / "weights.pt").write_bytes(b"small")
            (job / "artifacts" / "debug.trace").write_bytes(b"trace")
            (job / "artifacts" / "huge.bin").write_bytes(b"x" * (2 * 1024 * 1024))
            jfiles, _, skipped = rw.eligible_pull_files(job, str(wdir), max_file_mib=1, exclude_patterns=["**/*.trace"])
            reasons = {s["path"]: s["reason"] for s in skipped}
            self.assertIn("artifacts/weights.pt", jfiles)
            self.assertNotIn("artifacts/debug.trace", jfiles)
            self.assertNotIn("artifacts/huge.bin", jfiles)
            self.assertEqual((reasons["artifacts/debug.trace"], reasons["artifacts/huge.bin"]), ("excluded:**/*.trace", "exceeds_1mib"))
            jfiles2, _, skipped2 = rw.eligible_pull_files(job, str(wdir), max_file_mib=1, exclude_patterns=["**/*.trace"], explicit_artifacts=["huge.bin"])
            self.assertEqual((jfiles2, skipped2), (["state.json", "run.log", "artifacts/huge.bin"], []))
            outside = base / "secret.txt"
            outside.write_text("secret")
            (wdir / "evil_link").symlink_to(outside)
            with self.assertRaisesRegex(ValueError, "arbitrary symlink"):
                rw.eligible_pull_files(job, str(wdir), extra_paths=["evil_link"], remote_root=root)

            # eligible_shared_pull_files + pull_shared + run pull(paths_only=True, shared_paths=...).
            (sdir / "bundle" / "sub").mkdir(parents=True)
            (sdir / "bundle" / "a.json").write_text('{"ok": true}\n')
            (sdir / "bundle" / "sub" / "b.txt").write_text("nested\n")
            (sdir / "bundle" / ".env.local").write_text("SECRET=skip\n")
            (sdir / "empty_dir").mkdir()
            (sdir / "sym_leaf").symlink_to(sdir / "bundle" / "a.json")
            (sdir / "sym_parent").symlink_to(base)
            resolved_s, files = rw.eligible_shared_pull_files(root, str(sdir), "demo", ["bundle"])
            self.assertEqual((resolved_s, files), (sdir.resolve(), ["bundle/a.json", "bundle/sub/b.txt"]))
            for proj, paths, pat in (
                ("other-proj", ["bundle"], "expected"), ("demo", ["bundle/.env.local"], "security-excluded"),
                ("demo", ["sym_leaf"], "symlink"), ("demo", ["sym_parent/anything"], "Symlink"),
                ("demo", ["does_not_exist"], "missing"), ("demo", ["empty_dir"], "No pullable regular files"),
            ):
                with self.assertRaisesRegex(ValueError, pat):
                    rw.eligible_shared_pull_files(root, str(sdir), proj, paths)

            _seed_worker_run(root, "run-active-sh", {"host": "box", "workdir": str(wdir), "project_id": "demo", "workspace_id": "default"}, state={"run_id": "run-active-sh", "status": "running", "worker_pid": os.getpid(), "worker_identity": rw.process_identity(os.getpid())}, marker=False)
            ps = rw.control({"protocol_version": rw.PROTOCOL_VERSION, "action": "pull_shared", "host": {"name": "box", "root": str(root)}, "workspace": ws_info, "shared_paths": ["bundle"]})
            self.assertEqual((ps["shared_files"], ps["staged_files"], ps["active_runs_warning"]), (["bundle/a.json", "bundle/sub/b.txt"], ["shared/bundle/a.json", "shared/bundle/sub/b.txt"], ["run-active-sh"]))
            self.assertTrue((Path(ps["stage_dir"]) / "shared" / "bundle" / "sub" / "b.txt").is_file())
            self.assertEqual(rw.control({"protocol_version": rw.PROTOCOL_VERSION, "action": "pull_cleanup", "host": {"name": "box", "root": str(root)}, "stage_id": ps["stage_id"]}), {"cleaned": True})

            done_run = _seed_worker_run(root, "run-done-sh", {"host": "box", "workdir": str(wdir), "shared_dir": str(sdir), "project_id": "demo", "workspace_id": "default", "pull_policy": {"max_file_mib": 10, "exclude": []}}, state={"run_id": "run-done-sh", "status": "completed"}, marker=False)
            (done_run / "run.log").write_text("log\n")
            pr = rw.control({"protocol_version": rw.PROTOCOL_VERSION, "action": "pull", "host": {"name": "box", "root": str(root)}, "run_id": "run-done-sh", "shared_paths": ["bundle/a.json"], "paths_only": True})
            self.assertEqual((pr["job_files"], pr["workdir_files"], pr["shared_files"], pr["staged_files"]), ([], [], ["bundle/a.json"], ["shared/bundle/a.json"]))
            self.assertTrue((Path(pr["stage_dir"]) / "shared" / "bundle" / "a.json").is_file())
            rw._remove_pull_stage(root, pr["stage_id"])

    def test_submit_retry_cancel_prune_locks_and_graceful_cleanup(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            root = base / "rr-v2"
            rw.ensure_root_owned(root)
            wdir = root / "projects" / "demo" / "workspaces" / "default"
            ws_info = {"project_id": "demo", "workspace_id": "default", "managed": True, "workdir": str(wdir), "shared_dir": "", "root_commit": "abc12345"}
            rw.prepare_remote_workspace(root, ws_info, [], trusted_path=os.environ.get("PATH", ""), for_sync=True)
            with self.assertRaisesRegex(ValueError, "sync_completed=false"):
                rw.remote_submit(root, root / "runs" / "run-unsynced", {"name": "box", "root": str(root)}, {"host": "box", "workdir": str(wdir), "shared_dir": "", "project_id": "demo", "workspace_id": "default", "root_commit": "abc12345", "argv": ["true"], "shell": ""}, "", os.environ.get("PATH", ""), {})
            with self.assertRaisesRegex(ValueError, "removed while reusing"):
                rw.remote_submit(root, root / "runs" / "run-pruned-mid-retry", {"name": "box", "root": str(root)}, {"host": "box", "workdir": str(wdir), "shared_dir": "", "project_id": "demo", "workspace_id": "default", "root_commit": "abc12345", "reuse_only": True, "argv": ["true"], "shell": ""}, "", os.environ.get("PATH", ""), {})

            rw.reconcile_synced_manifest(root, str(wdir), {}, [], [])
            bin_dir = base / "bin"
            pid_file = base / "fake_tmux.pid"
            make_exec(bin_dir / "tmux", f'#!/bin/sh\nif [ "$1" = "new-session" ]; then shift 6; [ "$1" = "--" ] && shift; "$@" </dev/null >/dev/null 2>&1 & echo $! > {pid_file}; exit 0\nelif [ "$1" = "has-session" ]; then [ -f {pid_file} ] && kill -0 $(cat {pid_file}) 2>/dev/null; exit $?\nfi\nexit 0\n')
            make_exec(bin_dir / "bash", '#!/bin/sh\nexec /bin/bash "$@"\n')
            make_exec(bin_dir / "nvidia-smi", "#!/bin/sh\nprintf '0, GPU-1111, Card0, 8000 MiB\\n'\n")
            host_cfg = {"name": "box", "root": str(root), "path": [str(bin_dir)], "gpu": {"devices": [0]}}
            trusted = rw.build_trusted_host_path(os.environ.get("PATH", ""), [str(bin_dir)])
            worker_src = transport.worker_source()
            req = {"host": "box", "workdir": str(wdir), "shared_dir": "", "rel_subdir": "", "project_id": "demo", "workspace_id": "default", "gpus": [0], "path_layers": [{"source": "host", "entry": str(bin_dir), "allow_pending": False}], "config_env": {}, "invocation_env": {}, "session": "", "session_key": "", "argv": [sys.executable, "-c", "import time; time.sleep(30)"], "shell": ""}
            job = root / "runs" / "run-live-1"
            self.assertFalse(rw.remote_submit(root, job, host_cfg, req, worker_src, trusted, {"PATH": os.environ.get("PATH", "")})["reused"])
            make_exec(bin_dir / "nvidia-smi", "#!/bin/sh\nexit 1\n")
            self.assertTrue(rw.remote_submit(root, job, host_cfg, dict(req, reuse_only=True), worker_src, trusted, {"PATH": os.environ.get("PATH", "")})["reused"])
            deadline = time.monotonic() + 5.0
            while time.monotonic() < deadline and rw.state_of(job, root, trusted)["status"] != "running":
                time.sleep(0.05)
            cancelled = rw.remote_cancel(root, job, trusted)
            self.assertEqual((cancelled["status"], cancelled["cancellation_requested"]), ("cancelled", True))

            # pull & cancel bypass global submit.lock; prune respects launch.lock LOCK_SH, handles corrupt status & 20-entry cap.
            make_exec(bin_dir / "tmux")
            done_job = _seed_worker_run(root, "run-done-pull", {"host": "box", "workdir": str(wdir), "shared_dir": "", "project_id": "demo", "workspace_id": "default", "pull_policy": {"max_file_mib": 10, "exclude": []}}, state={"run_id": "run-done-pull", "status": "completed"})
            (done_job / "run.log").write_text("done\n")
            (done_job / "artifacts" / "out.txt").write_text("result\n")
            dead_job = _seed_worker_run(root, "run-dead-cancel", {"host": "box", "workdir": str(wdir), "project_id": "demo", "workspace_id": "default", "gpus": [0], "gpu_lock_keys": ["gpu-GPU-0"]}, state={"run_id": "run-dead-cancel", "status": "queued", "waiting_for_lock": True, "held_gpu_locks": ["gpu-GPU-0"], "worker_pid": None, "child_pgid": None})
            with rw.open_lock(root / "submit.lock") as slock:
                fcntl.flock(slock, fcntl.LOCK_EX)
                pulled = rw.control({"protocol_version": rw.PROTOCOL_VERSION, "action": "pull", "host": host_cfg, "run_id": done_job.name})
                self.assertEqual((pulled["status"], "artifacts/out.txt" in pulled["job_files"]), ("completed", True))
                rw._remove_pull_stage(root, pulled["stage_id"])
                c_dead = rw.control({"protocol_version": rw.PROTOCOL_VERSION, "action": "cancel", "host": host_cfg, "run_id": dead_job.name, "grace_sec": 0.2})
                self.assertEqual((c_dead["status"], c_dead["cancellation_requested"], c_dead["waiting_for_lock"], "held_gpu_locks" in c_dead), ("cancelled", True, False, False))

            old = time.time() - 86400 * 30
            for bname, bstatus in (("run-bad-int", 123), ("run-bad-list", ["bad"])):
                bdir = _seed_worker_run(root, bname, {"host": "box"}, state={"run_id": bname, "status": bstatus})
                os.utime(bdir, (old, old))
            for i in range(25):
                (root / "runs" / f"unmanaged-{i:02d}").mkdir()
            with rw.open_lock(done_job / "launch.lock") as jlock:
                fcntl.flock(jlock, fcntl.LOCK_SH)
                pr_busy = rw.prune_runs(root, "box", 0.0, True, trusted, verbose=False)
            self.assertEqual(pr_busy["skipped_by_reason"], {"unrecognized_metadata": 27, "busy_or_missing": 1})
            self.assertEqual((pr_busy["skipped_unmanaged_count"], len(pr_busy["skipped_unmanaged"]), pr_busy["skipped_unmanaged_truncated"]), (28, 20, True))
            self.assertEqual(sorted(r["run_id"] for r in pr_busy["runs"]), sorted([job.name, dead_job.name]))
            self.assertTrue(done_job.exists() and not dead_job.exists())
            pr_v = rw.prune_runs(root, "box", 0.0, True, trusted, verbose=True)
            self.assertEqual(([r["run_id"] for r in pr_v["runs"]], pr_v["skipped_by_reason"], len(pr_v["skipped_unmanaged"]), pr_v["skipped_unmanaged_truncated"], done_job.exists()), ([done_job.name], {"unrecognized_metadata": 27}, 27, False, False))
            self.assertTrue(all(e["reason"] == "unrecognized_metadata" for e in pr_v["skipped_unmanaged"] if e["path"].endswith(("run-bad-int", "run-bad-list"))))

            # Graceful cancel honors custom grace_sec and cleans worker.py; grace_sec=61 rejected.
            ready_file = base / "grace_ready.txt"
            grace_job = _seed_worker_run(root, "run-graceful", _worker_request(trusted, wdir, "", argv=[sys.executable, "-c", ""]))
            marker_out = grace_job / "artifacts" / "graceful.txt"
            child_code = (
                "import pathlib, signal, sys, time\ndone = False\ndef h(_s, _f):\n    global done\n    time.sleep(0.25)\n"
                f"    pathlib.Path({str(marker_out)!r}).write_text('saved\\n')\n    done = True\n    sys.exit(0)\n"
                f"signal.signal(signal.SIGTERM, h)\npathlib.Path({str(ready_file)!r}).write_text('ready\\n')\nwhile not done: time.sleep(0.05)\n"
            )
            rw.write_json(grace_job / "request.json", _worker_request(trusted, wdir, "", argv=[sys.executable, "-c", child_code]))
            (grace_job / "worker.py").write_text("# worker copy\n")
            wproc = subprocess.Popen([sys.executable, "-I", "-B", str(worker_bundle(base)), "_worker", str(root), str(grace_job)], start_new_session=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            try:
                dl = time.monotonic() + 5.0
                while time.monotonic() < dl and not (ready_file.is_file() and rw.read_json(grace_job / "state.json").get("status") == "running" and rw.read_json(grace_job / "state.json").get("child_pgid")):
                    time.sleep(0.02)
                self.assertTrue(ready_file.is_file())
                t0 = time.monotonic()
                res = rw.remote_cancel(root, grace_job, trusted, grace_sec=3.0)
                wproc.wait(timeout=3)
                self.assertTrue(time.monotonic() - t0 < 2.5 and marker_out.read_text() == "saved\n")
                self.assertEqual((res["status"], res["cancellation_requested"], "cancelling" in res, (grace_job / "worker.py").exists()), ("cancelled", True, False, False))
            finally:
                _stop_proc(wproc)
            with self.assertRaisesRegex(ValueError, "between 0 and 60"):
                rw.remote_cancel(root, grace_job, trusted, grace_sec=61.0)

    def test_live_scan_holders_grace_truncation_privacy_and_wait(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            live_child = subprocess.Popen(
                [sys.executable, "-c", "import time; time.sleep(30)"],
                start_new_session=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            )
            try:
                fx = _live_scan_fixture(base, child_pgid=live_child.pid, child_identity=rw.process_identity(live_child.pid))
                orig_read_json, read_paths = rw.read_json, []

                def spy_read_json(path: Path):
                    read_paths.append(path)
                    return orig_read_json(path)

                with mock.patch.object(runs_mod, "read_json", side_effect=spy_read_json):
                    self.assertEqual(rw.queue_holder_runs(fx.root, fx.waiter_a, {"locks_dir": str(fx.locks_a), "gpu_lock_keys": ["gpu-A"]}), ["run-holder-ab"])
                    self.assertEqual(rw.queue_holder_runs(fx.root, fx.runs / "run-waiter-b", {"locks_dir": str(fx.locks_a), "gpu_lock_keys": ["gpu-B"]}), [])
                    self.assertEqual(rw.queue_holder_runs(fx.root, fx.runs / "run-waiter-ab", {"locks_dir": str(fx.locks_a), "gpu_lock_keys": ["gpu-A", "gpu-B"]}, state={"held_gpu_locks": ["gpu-A"], "waiting_for_lock": True}), [])
                    self.assertEqual(rw.queue_holder_runs(fx.root, fx.runs / "run-waiter-c", {"locks_dir": str(fx.locks_a), "gpu_lock_keys": ["gpu-C"]}), [])
                    st_a = rw.state_of(fx.waiter_a, fx.root, fx.trusted)
                self.assertNotIn(fx.term_run / "request.json", read_paths)
                self.assertEqual((st_a["blocked_by_runs"], st_a["blocked_by_details"][0]["project_label"], st_a["blocked_by_details"][0]["git_branch"]), (["run-holder-ab"], "holder-proj", "main"))
                self.assertTrue(isinstance(st_a["queued_sec"], float) and st_a["queued_sec"] >= 10.0)
                st_a_dump = json.dumps(st_a)
                for secret in ("SECRET_ARGV", "SECRET_SHELL", "SECRET_CENV", "SECRET_IENV", "/secret/cwd/path", "/secret/workdir/ab", "/secret/shared/ab", "secret-session-ab"):
                    self.assertNotIn(secret, st_a_dump)

                # Startup grace, future timestamp, .pending-* ignored, starting_by_lock within 15s grace.
                grace_future = _seed_worker_run(fx.root, "run-grace-future", {"host": "box", "workdir": str(fx.root / "adhoc")}, state={"run_id": "run-grace-future", "status": "queued", "waiting_for_lock": False, "submitted_at": (fx.now_dt + timedelta(days=1)).isoformat()}, marker=False)
                pending_dir = _seed_worker_run(fx.root, ".pending-staging", None, state={"run_id": ".pending-staging", "status": "queued", "worker_pid": os.getpid(), "worker_identity": fx.ident}, marker=False)
                with mock.patch("subprocess.run", return_value=mock.Mock(returncode=1)):
                    self.assertEqual((rw.state_of(fx.grace_ok, fx.root, fx.trusted)["status"], rw.state_of(grace_future, fx.root, fx.trusted)["status"], rw._scan_live_runs(fx.root)["active_runs"]), ("queued", "interrupted", 6))
                shutil.rmtree(grace_future)
                shutil.rmtree(pending_dir)

                bin_dir = base / "bin"
                for tool in ("bash", "tmux", "rsync"):
                    make_exec(bin_dir / tool)
                make_exec(bin_dir / "nvidia-smi", "#!/bin/sh\nexit 1\n")
                boot_trusted = rw.build_trusted_host_path(fx.trusted, [str(bin_dir)])
                j_boot = _seed_worker_run(fx.root, "run-boot-slow", {"host": "box", "gpu_lock_keys": ["gpu-GPU-0"], "locks_dir": str(fx.locks_a), "gpus": [0]}, state={"run_id": "run-boot-slow", "status": "queued", "waiting_for_lock": False, "submitted_at": (fx.now_dt - timedelta(seconds=15)).isoformat()}, marker=False)
                with mock.patch("subprocess.run", return_value=mock.Mock(returncode=0)):
                    self.assertEqual(rw._scan_live_runs(fx.root, fx.locks_a, trusted_path=boot_trusted)["starting_by_lock"], {"gpu-GPU-0": [j_boot.name]})
                shutil.rmtree(j_boot)

                # Truncation at 20, GPU-first sort, symlinked request.json ignored, privacy preserved.
                _seed_worker_run(fx.root, "run-no-request", None, state={"run_id": "run-no-request", "status": "running", "worker_pid": os.getpid(), "worker_identity": fx.ident, "started_at": "not-a-timestamp"}, marker=False)
                sym_req = _seed_worker_run(fx.root, "run-sym-req", None, state={"run_id": "run-sym-req", "status": "running", "worker_pid": os.getpid(), "worker_identity": fx.ident}, marker=False)
                secret_out = base / "outside.json"
                rw.write_json(secret_out, {"project_id": "LEAK_SYMLINK"})
                (sym_req / "request.json").symlink_to(secret_out)
                for i in range(21):
                    _seed_worker_run(fx.root, f"run-cpu-{i:02d}", {"host": "box", "project_id": "cpu-proj", "gpus": []}, state={"run_id": f"run-cpu-{i:02d}", "status": "running", "worker_pid": os.getpid(), "worker_identity": fx.ident, "started_at": fx.now_dt.isoformat()}, marker=False)
                _seed_worker_run(fx.root, "zz-foreign-waiter", {"host": "box", "locks_dir": str(fx.locks_a), "gpu_lock_keys": ["gpu-A"], "gpus": [0], "project_id": "foreign-proj", "project_label": "foreign-proj"}, state={"run_id": "zz-foreign-waiter", "status": "queued", "waiting_for_lock": True, "worker_pid": os.getpid(), "worker_identity": fx.ident, "submitted_at": fx.now_dt.isoformat()}, marker=False)
                read_paths.clear()
                with mock.patch.object(runs_mod, "read_json", side_effect=spy_read_json), mock.patch.dict(os.environ, {"PATH": str(bin_dir)}):
                    doc = rw.control({"protocol_version": 2, "action": "doctor", "host": {"name": "box", "root": str(fx.root), "path": [], "gpu": {"devices": [0], "locks_dir": str(fx.locks_a)}}, "path_layers": [], "check_cmds": []})
                self.assertNotIn(fx.term_run / "request.json", read_paths)
                self.assertEqual((doc["resources"]["active_runs"], doc.get("active_runs_truncated"), len(doc["active_run_details"])), (30, True, 20))
                detail_ids = {r["run_id"] for r in doc["active_run_details"]}
                self.assertTrue({"run-holder-ab", "zz-foreign-waiter"}.issubset(detail_ids))
                self.assertEqual(next(r for r in doc["active_run_details"] if r["run_id"] == "zz-foreign-waiter")["blocked_by_runs"], ["run-holder-ab"])
                capped = rw._scan_live_runs(fx.root, fx.locks_a, limit=1)
                self.assertEqual((capped["active_runs"], capped["active_runs_truncated"], len(capped["active_run_details"]), capped["active_gpu_runs"], capped["by_lock"]), (30, True, 1, ["run-holder-ab"], {"gpu-A": ["run-holder-ab"]}))
                doc_dump = json.dumps(doc)
                for secret in ("LEAK_SYMLINK", "SECRET_ARGV", "SECRET_SHELL", "SECRET_CENV", "SECRET_IENV", "/secret/cwd/path", "/secret/workdir/ab", "/secret/shared/ab", "secret-session-ab"):
                    self.assertNotIn(secret, doc_dump)

                # project_label retry idempotency, wait_job_terminal blocker optimization, return_on_lock_wait_sec fast cutoff.
                saved_old = _worker_request(fx.trusted, fx.root / "adhoc", "", project_id="p-old", adhoc_existing_dir=False, root_commit="", git_commit="", git_branch="", git_dirty=False, pull_policy={"max_file_mib": 10, "exclude": []}, path_layers=[], ssh_base_env={})
                retry_job = _seed_worker_run(fx.root, "run-idemp-label", saved_old, state={"run_id": "run-idemp-label", "status": "completed"}, marker=False)
                self.assertTrue(rw.remote_submit(fx.root, retry_job, {"name": "box", "root": str(fx.root)}, dict(saved_old, project_label="new-label", reuse_only=True), "", fx.trusted, {})["reused"])

                with mock.patch.object(runs_mod, "_attach_blocker_info") as mock_attach, mock.patch.object(runs_mod, "state_of", return_value={"run_id": "run-waiter-a", "status": "queued", "waiting_for_lock": True}) as mock_st:
                    rw.wait_job_terminal(fx.waiter_a, fx.root, 0.2, fx.trusted, include_log=False)
                self.assertTrue(mock_st.call_count >= 2 and all(not c.kwargs.get("include_blockers", True) for c in mock_st.call_args_list) and mock_attach.call_count == 1)

                t0 = time.monotonic()
                q_fast = rw.wait_job_terminal(fx.waiter_a, fx.root, 4.0, fx.trusted, return_on_lock_wait_sec=0.15)
                self.assertTrue(time.monotonic() - t0 < 1.5 and q_fast["status"] == "queued" and q_fast["waiting_for_lock"] and q_fast["blocked_by_runs"] == ["run-holder-ab"] and q_fast["blocked_by_details"][0]["project_label"] == "holder-proj")
            finally:
                _stop_proc(live_child)

    def test_pgid_verification_batch_scan_and_metadata_failure_kill(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            root = base / "rr-v2"
            rw.ensure_root_owned(root)
            trusted = os.environ.get("PATH", "/usr/bin:/bin")

            # Non-UTF-8 kernel comm bytes + zombie vs live sibling thread.
            fake_stat = base / "fake_stat"
            fake_stat.write_bytes(b"1234 (model-loaderX-\xce) S 1 1234 1234 0 -1 0 0 0 0 0 0 0 0 0 20 0 1 0 999\n")
            fields = rw._read_proc_stat_fields(fake_stat)
            self.assertEqual((fields[0], fields[2], fields[19]), ("S", "1234", "999"))
            fake_proc = base / "fake_proc"
            fake_proc.mkdir()
            (fake_proc / "stat").write_bytes(b"123 (sh) Z 1 1 1 0 0 0\n")
            self.assertFalse(rw._is_proc_entry_live(fake_proc, rw._read_proc_stat_fields(fake_proc / "stat")))
            (fake_proc / "task" / "124").mkdir(parents=True)
            (fake_proc / "task" / "124" / "stat").write_bytes(b"124 (worker) S 1 1 1 0 0 0\n")
            self.assertTrue(rw._is_proc_entry_live(fake_proc, rw._read_proc_stat_fields(fake_proc / "stat")))

            # Real PGID batch scanning + skip /proc when 0 live runs + wait_job_terminal child_procs deferral.
            p = subprocess.Popen(["/bin/sh", "-c", "sleep 30 & sleep 30 & wait"], start_new_session=True, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            try:
                ident = rw.process_identity(p.pid)
                self.assertIsNotNone(ident)
                count, deadline = 0, time.monotonic() + 2.0
                while time.monotonic() < deadline and (count := rw._count_pgid_procs({p.pid}).get(p.pid, 0)) < 2:
                    time.sleep(0.05)
                self.assertGreaterEqual(count, 2)
                self.assertEqual(rw._verified_running_pgid({"status": "running", "child_pgid": p.pid, "child_identity": ident}), p.pid)
                self.assertIsNone(rw._verified_running_pgid({"status": "running", "child_pgid": p.pid}))
                self.assertIsNone(rw._verified_running_pgid({"status": "running", "child_pgid": p.pid, "child_identity": ["bad"]}))
                with mock.patch.object(runs_mod, "_count_pgid_procs", side_effect=AssertionError("should not scan /proc")):
                    self.assertEqual(rw._scan_live_runs(root)["active_runs"], 0)

                wdir = root / "projects" / "demo" / "workspaces" / "default"
                wdir.mkdir(parents=True)
                job = _seed_worker_run(root, "run-pgid-live", {"host": "box", "workdir": str(wdir), "project_id": "demo", "workspace_id": "default", "gpus": [], "gpu_uuids": []}, state={
                    "run_id": "run-pgid-live", "status": "running", "worker_pid": os.getpid(), "worker_identity": rw.process_identity(os.getpid()),
                    "child_pgid": p.pid, "child_identity": ident, "started_at": rw.now(), "submitted_at": rw.now(),
                }, marker=False)
                with mock.patch.object(runs_mod, "_count_pgid_procs", wraps=runs_mod._count_pgid_procs) as spy_count:
                    listed = rw.control({"protocol_version": rw.PROTOCOL_VERSION, "action": "list", "host": {"name": "box", "root": str(root)}, "limit": 10})
                self.assertEqual((spy_count.call_count, spy_count.call_args.args[0]), (1, {p.pid}))
                self.assertGreaterEqual(listed["runs"][0]["child_procs"], 2)

                running_row = {"run_id": "run-pgid-live", "status": "running", "child_pgid": p.pid, "child_identity": ident, "host": "box", "workdir": str(wdir), "gpus": [], "gpu_uuids": []}
                with mock.patch.object(runs_mod, "state_of", return_value=dict(running_row)) as mock_st:
                    waited = rw.wait_job_terminal(job, root, 0.12, trusted, include_log=False)
                self.assertTrue(mock_st.call_count >= 2 and all(not c.kwargs.get("include_child_procs", True) for c in mock_st.call_args_list) and waited["child_procs"] >= 2)
            finally:
                try:
                    os.killpg(p.pid, 9)
                except OSError:
                    pass
                p.wait()

            # SIGTERM-ignoring leader must be killed before GPU lock is released on state.json write failure.
            pid_file = base / "child.pid"
            j_fail = _seed_worker_run(root, "run-sigterm-ignore", _worker_request(
                trusted, wdir, "", gpu_managed=True, gpus=[0], gpu_uuids=["GPU-aaaa"], gpu_lock_keys=["gpu-GPU-aaaa"], locks_dir=str(root / "locks"), ssh_base_env={},
                argv=[sys.executable, "-c", f"import os, signal, time; signal.signal(signal.SIGTERM, signal.SIG_IGN); open({str(pid_file)!r}, 'w').write(str(os.getpid())); time.sleep(30)"],
            ), marker=False)
            orig_write_json = rw.write_json

            def fail_on_running_write(path, data):
                if path == j_fail / "state.json" and isinstance(data, dict) and data.get("status") == "running":
                    dl = time.monotonic() + 3.0
                    while not pid_file.exists() and time.monotonic() < dl:
                        time.sleep(0.02)
                    raise OSError("simulated disk full on state.json write")
                return orig_write_json(path, data)

            with mock.patch.object(runtime_mod, "write_json", side_effect=fail_on_running_write):
                with self.assertRaisesRegex(OSError, "simulated disk full"):
                    rw.worker(root, j_fail)
            self.assertTrue(pid_file.exists())
            with self.assertRaises(ProcessLookupError):
                os.kill(int(pid_file.read_text().strip()), 0)

    def test_workspace_lease_shared_vs_workspace(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "rr-v2"
            rw.ensure_root_owned(root)
            wdir, sdir = root / "projects" / "demo" / "workspaces" / "default", root / "projects" / "demo" / "shared"
            wdir.mkdir(parents=True)
            sdir.mkdir(parents=True)
            with self.assertRaisesRegex(ValueError, "Unsupported lease_target"):
                rw.control({"protocol_version": rw.PROTOCOL_VERSION, "action": "workspace_lease", "host": {"name": "box", "root": str(root)}, "lease_target": "bogus", "workdir": str(wdir)})
            with self.assertRaisesRegex(ValueError, "expected"):
                rw.control({"protocol_version": rw.PROTOCOL_VERSION, "action": "workspace_lease", "host": {"name": "box", "root": str(root)}, "lease_target": "shared", "project_id": "other", "workdir": str(sdir)})

            boot = "import json, sys; sys.path.insert(0, sys.argv[1]); from remote_run_local.worker import control as wc; wc.control(json.loads(sys.stdin.buffer.readline().decode('utf-8')))"
            shared_payload = json.dumps({"protocol_version": rw.PROTOCOL_VERSION, "action": "workspace_lease", "host": {"name": "box", "root": str(root)}, "lease_target": "shared", "project_id": "demo", "workdir": str(sdir)}) + "\n"
            ws_payload = json.dumps({"protocol_version": rw.PROTOCOL_VERSION, "action": "workspace_lease", "host": {"name": "box", "root": str(root)}, "lease_target": "workspace", "workdir": str(wdir)}) + "\n"
            p_shared = subprocess.Popen([sys.executable, "-c", boot, str(ROOT)], stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
            p_ws = None
            try:
                assert p_shared.stdin is not None and p_shared.stdout is not None
                p_shared.stdin.write(shared_payload.encode("utf-8"))
                p_shared.stdin.flush()
                self.assertEqual(rw.parse_reply(p_shared.stdout.readline().decode("utf-8")), {"locked": True})
                lock_name = rw.sha256(os.fsencode(sdir.resolve())).hexdigest() + ".lock"
                with open(root / "workspace-locks" / lock_name, "r+b") as probe_f, self.assertRaises(BlockingIOError):
                    fcntl.flock(probe_f, fcntl.LOCK_EX | fcntl.LOCK_NB)
                p_ws = subprocess.Popen([sys.executable, "-c", boot, str(ROOT)], stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
                assert p_ws.stdin is not None and p_ws.stdout is not None
                p_ws.stdin.write(ws_payload.encode("utf-8"))
                p_ws.stdin.flush()
                self.assertEqual(rw.parse_reply(p_ws.stdout.readline().decode("utf-8")), {"locked": True})
            finally:
                for proc in (p_ws, p_shared):
                    if proc is not None:
                        for stream in (proc.stdin, proc.stdout, proc.stderr):
                            if stream is not None:
                                try:
                                    stream.close()
                                except OSError:
                                    pass
                        self.assertEqual(proc.wait(timeout=5), 0)

    def test_worker_cache_population_eviction_and_fail_closed(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            root, bad_root = base / "remote_root", base / "bad_root"
            rw._maybe_populate_worker_cache(root, "# worker v0")
            self.assertFalse(root.exists())
            bad_root.mkdir()
            (bad_root / rw.ROOT_MARKER).write_text('{"schema_version": 1}\n', encoding="utf-8")
            rw._maybe_populate_worker_cache(bad_root, "# worker bad\n")
            self.assertFalse((bad_root / "cache").exists())
            rw.ensure_root_owned(root)
            for i in range(4):
                rw._maybe_populate_worker_cache(root, f"# worker body {i}\n")
                time.sleep(0.01)
            cached = sorted((root / "cache").glob("worker-*.py"))
            self.assertEqual((len(cached), cached[0].stat().st_mode & 0o777), (3, 0o600))
            names = [p.name for p in cached]
            rw._maybe_populate_worker_cache(root, "")
            self.assertEqual(sorted(p.name for p in (root / "cache").glob("worker-*.py")), names)

    def test_oom_score_adj_and_gpu_then_session_lock_ordering(self):
        oom_writer = "import os; open(os.path.join(os.environ['REMOTE_RUN_ARTIFACTS'], 'oom.txt'), 'w').write(open('/proc/self/oom_score_adj').read().strip())"
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            root, _, trusted = _pool_env(base)
            wdir, sdir = _demo_workspace(root)
            locks_dir = root / "locks"
            bundle = worker_bundle(base)

            # 1. oom_score_adj raised ONLY for CPU job while a GPU lock is held; restored/untouched otherwise.
            ext_proc = _spawn_holding_lock(locks_dir / "gpu-GPU-0.lock", "LOCK_EX", "locked")
            gpu_proc = None
            j_gpu = _seed_worker_run(root, "run-gpu-sess", _worker_request(trusted, wdir, sdir, gpu_managed=True, gpus=[0], gpu_uuids=["GPU-0"], gpu_lock_keys=["gpu-GPU-0"], locks_dir=str(locks_dir), session="s1", session_key=rw.session_key_for(str(wdir), "s1")))
            try:
                gpu_proc = subprocess.Popen([sys.executable, "-B", str(bundle), "_worker", str(root), str(j_gpu)], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
                dl = time.monotonic() + 5.0
                while time.monotonic() < dl and not rw.read_json(j_gpu / "state.json").get("waiting_for_lock"):
                    time.sleep(0.05)
                self.assertTrue(rw.read_json(j_gpu / "state.json").get("waiting_for_lock"))
                j_cpu = _seed_worker_run(root, "run-cpu-sess", _worker_request(trusted, wdir, sdir, gpu_managed=True, locks_dir=str(locks_dir), session="s1", session_key=rw.session_key_for(str(wdir), "s1"), argv=[sys.executable, "-c", oom_writer]))
                parent_oom_before = int(Path("/proc/self/oom_score_adj").read_text().strip()) if sys.platform.startswith("linux") else 0
                rw.worker(root, j_cpu)
                self.assertEqual(rw.state_of(j_cpu, root, trusted)["status"], "completed")
                if sys.platform.startswith("linux"):
                    self.assertEqual(int(Path("/proc/self/oom_score_adj").read_text().strip()), parent_oom_before)
                    child_oom = int((j_cpu / "artifacts" / "oom.txt").read_text().strip())
                    self.assertGreaterEqual(child_oom, 500)
                    if parent_oom_before < 500:
                        self.assertGreater(child_oom, parent_oom_before)
            finally:
                if gpu_proc is not None:
                    rw.write_json(j_gpu / "cancel.request", {"requested_at": rw.now()})
                    gpu_proc.terminate()
                    gpu_proc.wait(timeout=5)
                _stop_proc(ext_proc)

            if sys.platform.startswith("linux"):
                parent_oom = int(Path("/proc/self/oom_score_adj").read_text().strip())
                for rname, lgpus, luuids, lkeys in (("run-cpu-idle", [], [], []), ("run-gpu-oom", [0], ["GPU-0"], ["gpu-GPU-0"])):
                    jr = _seed_worker_run(root, rname, _worker_request(trusted, wdir, sdir, gpu_managed=True, gpus=lgpus, gpu_uuids=luuids, gpu_lock_keys=lkeys, locks_dir=str(locks_dir), argv=[sys.executable, "-c", oom_writer]))
                    rw.worker(root, jr)
                    self.assertEqual((rw.state_of(jr, root, trusted)["status"], int((jr / "artifacts" / "oom.txt").read_text().strip())), ("completed", parent_oom))

            # 2. GPU-then-session lock ordering clears waiting_for_lock once GPU locks acquired.
            sess_dir = root / "sessions"
            rw.private_directory(sess_dir)
            skey = rw.session_key_for(str(wdir), "sess-wait")
            sess_holder = _spawn_holding_lock(sess_dir / f"{skey}.lock", "LOCK_EX", "held")
            sess_worker = None
            j_sw = _seed_worker_run(root, "run-gpu-sess-wait", _worker_request(trusted, wdir, sdir, gpu_managed=True, gpus=[0], gpu_uuids=["GPU-0"], gpu_lock_keys=["gpu-GPU-0"], locks_dir=str(locks_dir), session="sess-wait", session_key=skey))
            try:
                sess_worker = subprocess.Popen([sys.executable, "-B", str(bundle), "_worker", str(root), str(j_sw)], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
                dl, obs = time.monotonic() + 5.0, {}
                while time.monotonic() < dl:
                    obs = rw.read_json(j_sw / "state.json")
                    if obs.get("held_gpu_locks") == ["gpu-GPU-0"] and not obs.get("waiting_for_lock"):
                        break
                    time.sleep(0.05)
                self.assertEqual((obs.get("status"), obs.get("held_gpu_locks"), obs.get("waiting_for_lock")), ("queued", ["gpu-GPU-0"], False))
            finally:
                _stop_proc(sess_holder)
                if sess_worker is not None:
                    try:
                        sess_worker.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        _stop_proc(sess_worker)
            self.assertEqual(rw.state_of(j_sw, root, trusted)["status"], "completed")

    def test_worker_timeout_pgid_reclaim_noboot_and_cancel_race(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            root, _, trusted = _pool_env(base)
            wdir, sdir = _demo_workspace(root)
            locks_dir = root / "locks"

            # 1. SIGTERM-ignoring leader + grandchild reclaimed via SIGKILL and GPU lock released.
            pids_file = base / "timeout_pids.json"
            leader = (
                "import json, os, signal, subprocess, sys, time\nsignal.signal(signal.SIGTERM, signal.SIG_IGN)\n"
                "gc = subprocess.Popen([sys.executable, '-c', 'import signal, time; signal.signal(signal.SIGTERM, signal.SIG_IGN); time.sleep(30)'])\n"
                f"open({str(pids_file)!r}, 'w').write(json.dumps({{'leader': os.getpid(), 'grandchild': gc.pid}}))\ntime.sleep(30)\n"
            )
            j_to = _seed_worker_run(root, "run-timeout-1", _worker_request(trusted, wdir, sdir, gpu_managed=True, gpus=[0], gpu_uuids=["GPU-0"], gpu_lock_keys=["gpu-GPU-0"], locks_dir=str(locks_dir), timeout_sec=0.6, argv=[sys.executable, "-c", leader]))
            t0 = time.monotonic()
            rw.worker(root, j_to)
            st_to = rw.state_of(j_to, root, trusted)
            self.assertTrue(time.monotonic() - t0 < 8.0 and st_to["status"] == "timed_out" and st_to["exit_code"] == -signal.SIGKILL and "timed out" in st_to["error"])
            self.assertFalse(rw._probe_gpu_lock_held(locks_dir, "gpu-GPU-0"))
            pids = json.loads(pids_file.read_text())
            for pname in ("leader", "grandchild"):
                dl = time.monotonic() + 0.5
                while True:
                    try:
                        os.kill(pids[pname], 0)
                    except ProcessLookupError:
                        break
                    if time.monotonic() >= dl:
                        self.fail(f"{pname} pid {pids[pname]} still alive after timeout kill")
                    time.sleep(0.02)

            # 2. Empty boot_id still enforces timeout cleanly.
            j_nb = _seed_worker_run(root, "run-timeout-noboot", _worker_request(trusted, wdir, sdir, timeout_sec=0.2, argv=[sys.executable, "-c", "import time; time.sleep(20)"]))
            t0 = time.monotonic()
            with mock.patch.object(core, "boot_id", return_value=""):
                rw.worker(root, j_nb)
            st_nb = rw.state_of(j_nb, root, trusted)
            self.assertTrue(time.monotonic() - t0 < 5.0 and st_nb["status"] == "timed_out" and st_nb["exit_code"] < 0)

            # 3. Cancel racing with timeout finishes with status='cancelled'.
            cancel_ready = base / "cancel_ready.flag"
            cancel_writer = f"import pathlib, signal, sys, time\nsignal.signal(signal.SIGTERM, lambda *_: (time.sleep(0.6), sys.exit(143)))\npathlib.Path({str(cancel_ready)!r}).write_text('ready')\ntime.sleep(20)\n"
            j_tc = _seed_worker_run(root, "run-timeout-cancel", _worker_request(trusted, wdir, sdir, timeout_sec=0.5, argv=[sys.executable, "-c", cancel_writer]))
            cproc = subprocess.Popen([sys.executable, "-B", str(worker_bundle(base)), "_worker", str(root), str(j_tc)], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            try:
                dl, st = time.monotonic() + 5.0, {}
                while time.monotonic() < dl:
                    st = rw.read_json(j_tc / "state.json")
                    if st.get("status") == "running" and cancel_ready.exists():
                        break
                    time.sleep(0.02)
                self.assertTrue(st.get("status") == "running" and cancel_ready.exists())
                rw.remote_cancel(root, j_tc, trusted, grace_sec=2.0)
                cproc.wait(timeout=5)
            finally:
                _stop_proc(cproc)
            self.assertEqual(rw.state_of(j_tc, root, trusted)["status"], "cancelled")

    def test_s3_hardening_identity_bounds_prune_and_py38_worker_compat(self):
        import ast
        import pwd

        # Py3.8+ compatibility gate across core.py and all worker/*.py sources.
        pkg_root = Path(__file__).resolve().parent.parent / "remote_run_local"
        worker_files = [pkg_root / "core.py", *sorted((pkg_root / "worker").glob("*.py"))]
        for path in worker_files:
            src = path.read_text(encoding="utf-8")
            ast.parse(src, filename=str(path), feature_version=(3, 8))
            for forbidden in ("file_digest", ".is_relative_to(", ".removesuffix(", ".removeprefix("):
                self.assertNotIn(forbidden, src, f"{path.name} uses Python 3.9+ API {forbidden}")

        # H1 + M4: owns_process AND alive wrappers refuse None identity on Linux (boot_id present), fall back when empty.
        self.assertFalse(core.owns_process(os.getpid(), None, group=False))
        self.assertFalse(core.owns_process(os.getpgrp(), None, group=True))
        self.assertFalse(core.worker_process_alive({"worker_pid": os.getpid()}))
        self.assertFalse(core.run_process_alive({"worker_pid": os.getpid(), "child_pgid": os.getpgrp()}))
        with mock.patch.object(core, "boot_id", return_value=""):
            self.assertTrue(core.owns_process(os.getpid(), None, group=False))
            self.assertTrue(core.worker_process_alive({"worker_pid": os.getpid()}))
            self.assertIsNone(core.process_identity(os.getpid()))

        # M1: is_single_user_group never invokes pwd.getpwall() and rejects shared local primary GIDs.
        core.is_single_user_group.cache_clear()
        with mock.patch.object(pwd, "getpwall", side_effect=AssertionError("must not call getpwall")):
            _ = core.is_single_user_group(os.getegid(), os.geteuid())
        core.is_single_user_group.cache_clear()
        with mock.patch.object(core, "_has_other_local_passwd_gid", return_value=True):
            self.assertFalse(core.is_single_user_group(os.getegid(), os.geteuid()))
        core.is_single_user_group.cache_clear()

        # H7 + L3: read_log_slice enforces positive bounded tail_bytes and flags >16 KiB filter lines.
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            log_p = base / "run.log"
            log_p.write_text("alpha\n" + ("x" * (core.MAX_LOG_FILTER_LINE_CHARS + 50)) + "\nerror: boom\n", encoding="utf-8")
            for bad_tb in (0, -1, core.MAX_LOG_TAIL_BYTES + 1, True):
                with self.assertRaisesRegex(ValueError, "tail[-_]bytes"):
                    core.read_log_slice(log_p, tail_bytes=bad_tb)
            filtered = core.read_log_slice(log_p, tail_bytes=1024, log_grep="error")
            self.assertIn("error: boom", filtered["text"])
            self.assertTrue(filtered.get("filter_line_truncated"))

            # M10: build_trusted_host_path omits missing dirs and checks ancestor symlinks unconditionally.
            root, _, trusted = _pool_env(base)
            missing_dir = base / "does-not-exist" / "bin"
            self.assertNotIn(str(missing_dir), rw.build_trusted_host_path("", [str(missing_dir)]))
            sym_parent = base / "sym_parent"
            sym_parent.symlink_to(base)
            with self.assertRaisesRegex(ValueError, "symlink"):
                rw.build_trusted_host_path("", [str(sym_parent / "nonexistent")])

            # L2: workspace_lease validates target/workdir BEFORE creating uninitialized root.
            fresh_root = base / "uninit_root"
            with self.assertRaises(ValueError):
                rw.control({
                    "protocol_version": rw.PROTOCOL_VERSION,
                    "action": "workspace_lease",
                    "host": {"name": "box", "root": str(fresh_root)},
                    "lease_target": "bogus",
                    "workdir": str(fresh_root / "projects" / "p" / "workspaces" / "default"),
                })
            self.assertFalse(fresh_root.exists())

            # M7: eligible_pull_files rejects sensitive paths and deduplicates overlapping dirs.
            wdir, sdir = _demo_workspace(root)
            (wdir / "out").mkdir()
            (wdir / "out" / "m.txt").write_text("ok")
            (wdir / "out" / ".env").write_text("SECRET=1")
            job = _seed_worker_run(root, "run-pull-s3", _worker_request(trusted, wdir, sdir), state={"run_id": "run-pull-s3", "status": "completed"})
            with self.assertRaisesRegex(ValueError, "security-excluded"):
                rw.eligible_pull_files(job, str(wdir), extra_paths=["out/.env"], remote_root=root)
            _, wf, _ = rw.eligible_pull_files(job, str(wdir), extra_paths=["out", "out/m.txt"], remote_root=root)
            self.assertEqual(wf, ["out/m.txt"])

            # M6: prune_runs sweeps stale owned retired-runs directories on apply=True.
            retired = root / "retired-runs"
            retired.mkdir(mode=0o700, exist_ok=True)
            stale_ret = retired / ("a" * 32)
            stale_ret.mkdir()
            (stale_ret / "junk.bin").write_bytes(b"x" * 1024)
            old_ts = time.time() - 7200
            os.utime(stale_ret, (old_ts, old_ts))
            pr = rw.prune_runs(root, "box", 14.0, True, trusted)
            self.assertFalse(stale_ret.exists())
            self.assertGreaterEqual(pr["reclaimed_bytes"], 1024)

            # M3 + M5 + H1: real main-thread subprocess worker on non-Linux (boot_id=="") with NO timeout_sec
            # honors cancel.request + grace_sec and kills the live child process cleanly.
            ready_nb = base / "cancel_nb.flag"
            j_nb = _seed_worker_run(root, "run-cancel-noboot", _worker_request(
                trusted, wdir, sdir,
                argv=[sys.executable, "-c", f"import pathlib, signal, time; signal.signal(signal.SIGTERM, signal.SIG_IGN); pathlib.Path({str(ready_nb)!r}).write_text('1'); time.sleep(20)"],
            ))
            shim = (
                f"import pathlib, sys; sys.path.insert(0, {str(ROOT)!r}); "
                "from remote_run_local import core; core.boot_id = lambda: ''; "
                "from remote_run_local.worker.runtime import worker; "
                f"worker(pathlib.Path({str(root)!r}), pathlib.Path({str(j_nb)!r}))"
            )
            with subprocess.Popen([sys.executable, "-B", "-c", shim], stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True) as wproc:
                try:
                    dl = time.monotonic() + 5.0
                    while time.monotonic() < dl and not (ready_nb.is_file() and rw.read_json(j_nb / "state.json").get("child_pgid")):
                        time.sleep(0.02)
                    st_live = rw.read_json(j_nb / "state.json")
                    self.assertEqual(st_live.get("status"), "running")
                    child_pgid = st_live.get("child_pgid")
                    self.assertIsInstance(child_pgid, int)
                    self.assertNotIn("worker_identity", st_live)
                    self.assertNotIn("child_identity", st_live)
                    # Write cancel.request directly (simulating remote_cancel whose SSH dropped after writing cancel.request)
                    # to prove no-timeout worker observes cancel.request and escalates SIGTERM -> SIGKILL!
                    rw.write_json(j_nb / "cancel.request", {"requested_at": rw.now(), "grace_sec": 0.1})
                    wproc.wait(timeout=5.0)
                    self.assertEqual(wproc.returncode, 0, wproc.stderr.read() if wproc.stderr else "")
                    with self.assertRaises(ProcessLookupError):
                        os.killpg(child_pgid, 0)
                    self.assertEqual(rw.read_json(j_nb / "state.json")["status"], "cancelled")
                finally:
                    _stop_proc(wproc)


if __name__ == "__main__":
    unittest.main()
