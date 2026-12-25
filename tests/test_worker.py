"""Unit tests for v3 worker bundle, GPU auto allocation/locking, PGID drain, pull staging, and SSH safety."""
from __future__ import annotations

import ast
import fcntl
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import types
import unittest
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from remote_run_local import core, transport
from remote_run_local.worker import control, gpu, probe, pull_prune, runs, runtime, workspace
from tests._helpers import NVIDIA_SMI_MULTI_STUB, make_exec

rw = types.SimpleNamespace()
for mod in (core, gpu, probe, workspace, runs, runtime, pull_prune, control):
    vars(rw).update(vars(mod))


def _setup_env(base: Path) -> tuple[Path, Path, str]:
    root = base / "remote_root"
    rw.ensure_root_owned(root)
    bin_dir = base / "bin"
    bin_dir.mkdir(parents=True, exist_ok=True)
    for t in ("tmux", "rsync"):
        make_exec(bin_dir / t)
    (bin_dir / "bash").symlink_to(__import__("shutil").which("bash") or "/bin/bash")
    make_exec(bin_dir / "nvidia-smi", NVIDIA_SMI_MULTI_STUB)
    return root, bin_dir, rw.build_trusted_host_path(os.environ.get("PATH", ""), [str(bin_dir)])


class WorkerTests(unittest.TestCase):
    def test_worker_bundle_ast_py38_and_stdin_boot(self) -> None:
        import base64
        import zlib
        src = transport.worker_source()
        self.assertLessEqual(len(src), 55000)
        tree = ast.parse(src, feature_version=(3, 8))
        # Verify EVERY bundled inner module parses cleanly under Python 3.8
        b85_lit = next(
            node.args[0].value
            for node in ast.walk(tree)
            if isinstance(node, ast.Call)
            and isinstance(node.func, ast.Attribute)
            and node.func.attr == "b85decode"
            and node.args
            and isinstance(node.args[0], ast.Constant)
            and isinstance(node.args[0].value, str)
        )
        mods = json.loads(zlib.decompress(base64.b85decode(b85_lit)).decode("utf-8"))
        self.assertGreaterEqual(len(mods), 9)
        for mod_name, mod_code in mods.items():
            ast.parse(mod_code, filename=mod_name, feature_version=(3, 8))
        boot = (
            "import json,sys;"
            "p=json.loads(sys.stdin.buffer.readline().decode('utf-8'));"
            "exec(compile(p['script'],'<remote:remote_run_local.worker.bundle>','exec'),{'PAYLOAD':p})"
        )
        with tempfile.TemporaryDirectory() as td:
            root_path = Path(td) / "uncreated_root"
            payload = {
                "protocol_version": core.PROTOCOL_VERSION,
                "action": "host_status",
                "script": src,
                "host": {"name": "box", "root": str(root_path), "path": [], "gpus": None},
                "path_layers": [{"source": "host", "entry": "~/bin", "allow_pending": False}],
            }
            proc = subprocess.run(
                [sys.executable, "-I", "-B", "-c", boot],
                input=json.dumps(payload) + "\n",
                text=True, capture_output=True, check=True, timeout=15,
            )
            reply = core.parse_reply(proc.stdout)
            self.assertEqual(reply["root_state"], "missing")
            # Strictly read-only status probe must NEVER create missing remote root
            self.assertFalse(root_path.exists())

    def test_gpu_auto_picks_highest_free_vram_and_skips_locked(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root, _, trusted = _setup_env(Path(td))
            locks_dir = root / "locks"
            locks_dir.mkdir(parents=True, exist_ok=True)
            # GPU 1 has 24000 free vs GPU 0 11800 free -> auto picks GPU 1 when both free
            idxs, uuids, keys, busy = rw.resolve_gpu_allocation(
                {"mode": "auto", "count": 1, "indices": []}, None, trusted, locks_dir=locks_dir,
            )
            self.assertEqual(idxs, [1])
            self.assertIsNone(busy)

            # Hold exclusive flock on GPU 1 -> auto picks GPU 0
            lk_p = locks_dir / f"{keys[0]}.lock"
            with open(lk_p, "w+b") as fh:
                fcntl.flock(fh, fcntl.LOCK_EX)
                idxs2, _, _, busy2 = rw.resolve_gpu_allocation(
                    {"mode": "auto", "count": 1, "indices": []}, None, trusted, locks_dir=locks_dir,
                )
                self.assertEqual(idxs2, [0])
                self.assertIsNone(busy2)

                # Request 2 GPUs when only 1 free -> returns busy_info
                _, _, _, busy3 = rw.resolve_gpu_allocation(
                    {"mode": "auto", "count": 2, "indices": []}, None, trusted, locks_dir=locks_dir,
                )
                self.assertIsNotNone(busy3)
                self.assertEqual(busy3["reason"], "gpu_busy")
                self.assertEqual(busy3["free_gpus"], [0])

    def test_wsl2_nvidia_smi_fallback(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            wsl_bin = make_exec(Path(td) / "wsl_lib" / "nvidia-smi", NVIDIA_SMI_MULTI_STUB)
            with mock.patch.object(gpu, "is_wsl2", return_value=True), \
                 mock.patch.object(gpu, "WSL_NVIDIA_SMI_DIR", str(wsl_bin.parent)), \
                 mock.patch("shutil.which", return_value=None):
                found, used_fb = gpu.find_nvidia_smi("/usr/bin")
                self.assertTrue(used_fb)
                self.assertEqual(found, str(wsl_bin))

    def test_workspace_fingerprint_prevents_slug_collision(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root, _, trusted = _setup_env(Path(td))
            wdir = root / "projects" / "app" / "workspaces" / "main"
            ws_a = {"project_id": "app", "workspace_id": "main", "workdir": str(wdir), "shared_dir": "", "repo_fingerprint": "aaaa1111"}
            ws_b = {"project_id": "app", "workspace_id": "main", "workdir": str(wdir), "shared_dir": "", "repo_fingerprint": "bbbb2222"}
            rw.prepare_remote_workspace(root, ws_a, [], trusted_path=trusted, for_sync=True)
            rw.reconcile_synced_manifest(root, str(wdir), {}, [], [])
            with self.assertRaisesRegex(ValueError, "different project/workspace"):
                rw.prepare_remote_workspace(root, ws_b, [], trusted_path=trusted, for_sync=True)

    def test_runtime_venv_cuda_isolation_and_pgid_drain(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            base = Path(td)
            root, bin_dir, trusted = _setup_env(base)
            wdir = root / "adhoc"
            wdir.mkdir(parents=True, exist_ok=True)
            # Create fake relative .venv with python stub tool
            venv_bin = wdir / ".venv" / "bin"
            venv_bin.mkdir(parents=True)
            make_exec(venv_bin / "mytool", "#!/bin/sh\necho VENV_TOOL_OK\n")

            job = root / "runs" / "r-runtime-test"
            (job / "artifacts").mkdir(parents=True)
            rw.write_json(job / rw.RUN_MARKER, {"schema_version": rw.MARKER_VERSION, "run_id": job.name})
            rw.write_json(job / "state.json", {"run_id": job.name, "status": "queued", "waiting_for_lock": False, "submitted_at": rw.now()})
            out_flag = wdir / "env_seen.json"
            pid_file = wdir / "bg_child.pid"
            script = (
                "import json, os, subprocess, sys, time\n"
                "p = subprocess.Popen(['sleep', '30'])\n"
                f"open({str(pid_file)!r}, 'w').write(str(p.pid))\n"
                "tool = subprocess.check_output(['mytool'], text=True).strip()\n"
                "data = {'cuda': os.environ.get('CUDA_VISIBLE_DEVICES'), 'venv': os.environ.get('VIRTUAL_ENV'), 'tool': tool}\n"
                f"open({str(out_flag)!r}, 'w').write(json.dumps(data))\n"
            )
            rw.write_json(job / "request.json", {
                "host": "box",
                "workdir": str(wdir),
                "venv": ".venv",
                "trusted_path": trusted,
                "effective_path": trusted,
                "ssh_base_env": {},
                "config_env": {},
                "invocation_env": {},
                "gpu_managed": True,
                "gpus": [],
                "gpu_lock_keys": [],
                "locks_dir": str(root / "locks"),
                "argv": [sys.executable, "-c", script],
            })
            rc = rw.run_job_worker(root, job)
            self.assertEqual(rc, 0)
            seen = json.loads(out_flag.read_text())
            self.assertEqual(seen["cuda"], "")
            self.assertEqual(seen["tool"], "VENV_TOOL_OK")
            self.assertTrue(seen["venv"].endswith("/.venv"))
            # Background child in PGID must be drained before worker exit
            bg_pid = int(pid_file.read_text().strip())
            time.sleep(0.05)
            self.assertFalse(rw.single_pid_alive(bg_pid))

    def test_submit_busy_fail_vs_queue_and_idempotency(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            base = Path(td)
            root, bin_dir, trusted = _setup_env(base)
            # Use fake tmux whose new-session just writes a state marker
            wdir = root / "adhoc"
            wdir.mkdir(parents=True)
            locks_dir = root / "locks"
            locks_dir.mkdir()
            with open(locks_dir / "gpu-GPU-BBB1.lock", "w+b") as fh1, \
                 open(locks_dir / "gpu-GPU-AAA0.lock", "w+b") as fh0:
                fcntl.flock(fh1, fcntl.LOCK_EX)
                fcntl.flock(fh0, fcntl.LOCK_EX)
                host_cfg = {"name": "box", "root": str(root), "path": [str(bin_dir)], "gpus": None}
                req = {
                    "host": "box", "workdir": str(wdir), "gpu_spec": {"mode": "auto", "indices": [], "count": 1},
                    "if_busy": "fail", "argv": ["echo", "hi"],
                }
                res = rw.remote_submit(
                    root, root / "runs" / "r-busy-1", host_cfg, req, transport.worker_source(), trusted, {"PATH": trusted},
                )
                self.assertEqual(res["status"], "busy")
                self.assertEqual(res["reason"], "gpu_busy")
                self.assertFalse((root / "runs" / "r-busy-1").exists())

            # When free, submit succeeds and idempotent resubmit returns reused=True
            req_ok = {
                "host": "box", "workdir": str(wdir), "gpu_spec": {"mode": "auto", "indices": [], "count": 1},
                "if_busy": "fail", "argv": ["echo", "hi"],
            }
            sub1 = rw.remote_submit(
                root, root / "runs" / "r-idem-1", host_cfg, req_ok, transport.worker_source(), trusted, {"PATH": trusted},
            )
            self.assertFalse(sub1["reused"])
            self.assertEqual(sub1["gpus"], [1])
            sub2 = rw.remote_submit(
                root, root / "runs" / "r-idem-1", host_cfg, req_ok, transport.worker_source(), trusted, {"PATH": trusted},
            )
            self.assertTrue(sub2["reused"])

    def test_stream_log_rejects_world_writable_and_ssh_security_flags(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root, _, trusted = _setup_env(Path(td))
            wdir = root / "adhoc"
            wdir.mkdir(parents=True)
            job = root / "runs" / "r-badlog"
            (job / "artifacts").mkdir(parents=True)
            rw.write_json(job / rw.RUN_MARKER, {"schema_version": rw.MARKER_VERSION, "run_id": job.name})
            rw.write_json(job / "request.json", {"host": "box", "workdir": str(wdir), "argv": ["true"]})
            rw.write_json(job / "state.json", {"run_id": job.name, "status": "completed", "submitted_at": rw.now()})
            log_p = job / "run.log"
            log_p.write_text("hi\n")
            os.chmod(log_p, 0o666)
            with self.assertRaisesRegex(ValueError, "world-writable"):
                rw.stream_run_log(job, root, trusted)
            with self.assertRaisesRegex(ValueError, "world-writable"):
                rw.read_log_slice(log_p)
            with self.assertRaisesRegex(ValueError, "world-writable"):
                rw.pull_stage_worker(root, {"mode": "run", "run_id": job.name}, trusted)

            # Negative days rejected by prune_runs
            with self.assertRaisesRegex(ValueError, "non-negative"):
                rw.prune_runs(root, "box", -1.0, False, trusted)

            # RemoteProtocolError raised on missing reply
            with self.assertRaises(core.RemoteProtocolError):
                core.parse_reply("garbage stdout without reply")

        # Workspace marker missing schema_version or repo_fingerprint must fail collision check
        with tempfile.TemporaryDirectory() as td:
            root2, _, trusted2 = _setup_env(Path(td))
            wdir2 = root2 / "projects" / "app" / "workspaces" / "default"
            wdir2.mkdir(parents=True)
            rw.write_json(wdir2 / rw.WORKSPACE_MARKER, {"project_id": "app", "workspace_id": "default", "managed": True})
            with self.assertRaisesRegex(ValueError, "schema_version"):
                rw._read_workspace_marker(wdir2)

        h = {"name": "box", "ssh": "box", "root": "~/rr3", "ssh_mux": "off"}
        rpc_argv = transport.build_ssh_argv(h)
        self.assertIn("BatchMode=yes", rpc_argv)
        self.assertIn("ForwardAgent=no", rpc_argv)
        self.assertIn("StrictHostKeyChecking=yes", rpc_argv)
        pty_argv = transport.build_interactive_ssh_argv(h)
        self.assertNotIn("BatchMode=yes", pty_argv)
        self.assertIn("-t", pty_argv)
        tun_argv = transport.build_tunnel_ssh_argv(h, [(6006, 6006)])
        self.assertIn("127.0.0.1:6006:127.0.0.1:6006", tun_argv)
        self.assertIn("BatchMode=yes", tun_argv)
        fake_g = subprocess.CompletedProcess(["ssh", "-G", "box"], 0, "hostname example.invalid\nlocalforward 8888 127.0.0.1:80\n", "")
        with mock.patch("subprocess.run", return_value=fake_g):
            with self.assertRaisesRegex(ValueError, "forwarding directive"):
                transport.verify_tunnel_ssh_config_safe(h)
        # verify_tunnel_ssh_config_safe fails closed on nonzero exit or OSError
        with mock.patch("subprocess.run", return_value=subprocess.CompletedProcess(["ssh", "-G", "box"], 255, "", "err")):
            with self.assertRaisesRegex(ValueError, "ssh -G"):
                transport.verify_tunnel_ssh_config_safe(h)
        with mock.patch("subprocess.run", side_effect=OSError("no ssh")):
            with self.assertRaisesRegex(ValueError, "ssh -G"):
                transport.verify_tunnel_ssh_config_safe(h)

        # Consistency checks: lock order, dangling PATH symlink, unified secrets, adhoc_existing_dir error capture
        self.assertEqual(
            rw._next_unheld_lock_key({"gpu_lock_keys": ["gpu-z", "gpu-a"]}),
            "gpu-a",
        )
        for secret_rel in (".kube/config", ".docker/config.json", ".netrc", ".pypirc", ".npmrc", ".pki/nssdb"):
            self.assertTrue(core.is_hard_excluded(secret_rel), secret_rel)
        with tempfile.TemporaryDirectory() as td3:
            b3 = Path(td3)
            dangle = b3 / "dangling_bin"
            dangle.symlink_to(b3 / "nowhere")
            with self.assertRaisesRegex(ValueError, "symlink"):
                rw.resolve_path_layers([{"entry": str(dangle), "source": "host"}], "/usr/bin", strict=True)
            root3, _, trusted3 = _setup_env(b3)
            job3 = root3 / "runs" / "r-bad-wdir"
            (job3 / "artifacts").mkdir(parents=True)
            rw.write_json(job3 / "request.json", {
                "host": "box", "workdir": str(root3 / "tmp"), "argv": ["true"], "trusted_path": trusted3,
            })
            rw.write_json(job3 / "state.json", {"run_id": job3.name, "status": "queued", "submitted_at": rw.now()})
            rc3 = rw.run_job_worker(root3, job3)
            self.assertEqual(rc3, 1)
            st3 = rw.read_json(job3 / "state.json")
            self.assertEqual(st3["status"], "failed")
            self.assertTrue(st3.get("error"))

            # Priority parser & stale dead waiter auto-cleanup
            self.assertEqual(core.parse_priority(None), 0)
            self.assertEqual(core.parse_priority("low"), -10)
            self.assertEqual(core.parse_priority("normal"), 0)
            self.assertEqual(core.parse_priority("high"), 10)
            self.assertEqual(core.parse_priority("-25"), -25)
            for bad_p in (True, "urgent", 101, -101, "1.5"):
                with self.assertRaises(ValueError):
                    core.parse_priority(bad_p)

            locks3 = root3 / "locks"
            waiters3 = locks3 / "waiters"
            waiters3.mkdir(parents=True, exist_ok=True)
            ghost_job = root3 / "runs" / "r-dead-ghost"
            ghost_job.mkdir(parents=True)
            rw.write_json(ghost_job / "state.json", {"run_id": "r-dead-ghost", "status": "completed"})
            ghost_w = waiters3 / "r-dead-ghost.json"
            rw.write_json(ghost_w, {
                "run_id": "r-dead-ghost", "priority": 100, "queue_seq": 1,
                "lock_keys": ["gpu-GPU-AAA0"], "submitted_at": rw.now(), "worker_pid": 999999,
            })
            live_job = root3 / "runs" / "r-live-low"
            live_job.mkdir(parents=True)
            rw.write_json(live_job / "state.json", {"run_id": "r-live-low", "status": "queued", "submitted_at": rw.now()})
            from contextlib import ExitStack
            with ExitStack() as st_lk:
                ok_lk, held_lk = rw._acquire_gpu_locks(
                    st_lk, root3, live_job, locks3, ["gpu-GPU-AAA0"],
                    priority=-10, queue_seq=2, worker_pid=os.getpid(), worker_id=rw.process_identity(os.getpid()),
                )
                self.assertTrue(ok_lk)
                self.assertEqual(held_lk, ["gpu-GPU-AAA0"])
            self.assertFalse(ghost_w.exists())
            self.assertFalse((waiters3 / "r-live-low.json").exists())


if __name__ == "__main__":
    unittest.main()
