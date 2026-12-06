"""Unit tests for standalone zero-dependency remote_worker.py (v2)."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
import fcntl
import io
import json
import os
from pathlib import Path
import shutil
import signal
import stat
import struct
import subprocess
import sys
import tempfile
import time
import unittest
from unittest import mock

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

import remote_worker as rw


def make_exec(path: Path, body: str = "#!/bin/sh\necho ok\n") -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(body, encoding="utf-8")
    path.chmod(0o755)
    return path


class RemoteWorkerTests(unittest.TestCase):
    def test_standalone_zero_local_imports(self):
        """remote_worker.py must be executable in isolation with only stdlib."""
        with tempfile.TemporaryDirectory() as tmp:
            isolated = Path(tmp) / "worker.py"
            isolated.write_text((ROOT / "remote_worker.py").read_text(encoding="utf-8"), encoding="utf-8")
            proc = subprocess.run(
                [sys.executable, "-I", "-c",
                 "import importlib.util, sys; spec=importlib.util.spec_from_file_location('w', sys.argv[1]); "
                 "m=importlib.util.module_from_spec(spec); spec.loader.exec_module(m); print(m.PROTOCOL_VERSION)",
                 str(isolated)],
                capture_output=True, text=True, check=True,
            )
            self.assertEqual(proc.stdout.strip(), "2")

    def test_pattern_matching_semantics(self):
        self.assertEqual(rw.validate_pattern("docs/generated/"), "docs/generated/")
        self.assertEqual(rw.validate_pattern("**/*.trace"), "**/*.trace")
        with self.assertRaises(ValueError):
            rw.validate_pattern("/abs")
        with self.assertRaises(ValueError):
            rw.validate_pattern("!negate")
        with self.assertRaises(ValueError):
            rw.validate_pattern("a/../b")
        with self.assertRaises(ValueError):
            rw.validate_pattern("foo**bar")

        self.assertTrue(rw.match_pattern("docs/generated/a.html", "docs/generated/"))
        self.assertTrue(rw.match_pattern("docs/generated", "docs/generated/"))
        self.assertFalse(rw.match_pattern("docs/generated2/a.html", "docs/generated/"))
        self.assertTrue(rw.match_pattern("a.trace", "**/*.trace"))
        self.assertTrue(rw.match_pattern("sub/dir/b.trace", "**/*.trace"))
        self.assertFalse(rw.match_pattern("sub/dir/b.txt", "**/*.trace"))

    def test_utf8_log_slicing_boundaries_and_tiny_page(self):
        with tempfile.TemporaryDirectory() as tmp:
            log = Path(tmp) / "run.log"
            # Each CJK char is 3 bytes in UTF-8; emoji is 4 bytes.
            text = "ab中文字🚀xy"
            raw = text.encode("utf-8")
            log.write_bytes(raw)

            # Page size 4 splits '中' (bytes 2..4); should return 'ab' and next_offset=2.
            p1 = rw.read_log_slice(log, offset=0, tail_bytes=4)
            self.assertEqual(p1["text"], "ab")
            self.assertEqual(p1["next_offset"], 2)
            self.assertTrue(p1["truncated"])

            # Tiny page size 2 starting at 3-byte char '中' must advance by completing codepoint.
            p2 = rw.read_log_slice(log, offset=2, tail_bytes=2)
            self.assertEqual(p2["text"], "中")
            self.assertEqual(p2["next_offset"], 5)

            # Collect remaining pages sequentially and verify exact round-trip without U+FFFD.
            chunks = [p1["text"], p2["text"]]
            off = p2["next_offset"]
            while off < len(raw):
                page = rw.read_log_slice(log, offset=off, tail_bytes=3)
                self.assertGreater(page["next_offset"], off)
                chunks.append(page["text"])
                off = page["next_offset"]
            self.assertEqual("".join(chunks), text)
            self.assertNotIn("\ufffd", "".join(chunks))

            # Active run ending mid-sequence holds back trailing incomplete bytes.
            partial_log = Path(tmp) / "partial.log"
            partial_log.write_bytes(b"ok" + "中".encode("utf-8")[:2])
            pa = rw.read_log_slice(partial_log, offset=0, tail_bytes=16, active=True)
            self.assertEqual(pa["text"], "ok")
            self.assertEqual(pa["next_offset"], 2)
            # When active run has ONLY an incomplete byte sequence at EOF, wait without advancing.
            pa2 = rw.read_log_slice(partial_log, offset=2, tail_bytes=16, active=True)
            self.assertEqual(pa2["text"], "")
            self.assertEqual(pa2["next_offset"], 2)

            # Tail mode skips leading continuation bytes instead of emitting replacement char.
            ptail = rw.read_log_slice(log, offset=None, tail_bytes=5)
            self.assertNotIn("\ufffd", ptail["text"])
            self.assertEqual(ptail["text"], "xy")

    def test_path_layers_and_probe_executable_bare_and_literal(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            workdir = base / "ws"
            workdir.mkdir()
            d_inv = base / "inv_bin"
            d_proj = workdir / "build" / "bin"
            d_host = base / "host_bin"
            d_ssh = base / "ssh_bin"
            for d in (d_inv, d_host, d_ssh):
                d.mkdir()
            make_exec(d_inv / "tool", "#!/bin/sh\necho inv\n")
            make_exec(d_host / "tool", "#!/bin/sh\necho host\n")
            make_exec(d_ssh / "tool", "#!/bin/sh\necho ssh\n")
            make_exec(d_host / "only_host")
            non_exec = base / "not_exec"
            non_exec.write_text("hi")
            non_exec.chmod(0o644)

            layers = [
                {"source": "invocation", "entry": str(d_inv), "allow_pending": False},
                {"source": "project", "entry": "build/bin", "allow_pending": True},
                {"source": "host", "entry": str(d_host), "allow_pending": False},
            ]
            eff, rep = rw.resolve_path_layers(layers, str(d_ssh), workdir=workdir, strict=True)
            parts = eff.split(os.pathsep)
            self.assertEqual(parts, [str(d_inv), str(d_proj), str(d_host), str(d_ssh)])
            self.assertEqual(rep[1]["status"], "pending")

            # Bare name resolves to highest priority (invocation).
            p_bare = rw.probe_executable("tool", eff, cwd=workdir)
            self.assertTrue(p_bare["ok"])
            self.assertEqual(p_bare["resolved"], str(d_inv / "tool"))

            # Literal absolute executable succeeds; non-executable fails cleanly.
            p_abs = rw.probe_executable(str(d_host / "only_host"), eff, cwd=workdir)
            self.assertTrue(p_abs["ok"])
            self.assertEqual(p_abs["kind"], "literal_path")

            p_noexec = rw.probe_executable(str(non_exec), eff, cwd=workdir)
            self.assertFalse(p_noexec["ok"])
            self.assertEqual(p_noexec["reason"], "not_executable")

            # Relative path works when cwd is provided.
            make_exec(workdir / "scripts" / "run.sh")
            p_rel = rw.probe_executable("scripts/run.sh", eff, cwd=workdir)
            self.assertTrue(p_rel["ok"])
            self.assertEqual(p_rel["resolved"], str(workdir / "scripts" / "run.sh"))

            # Strict mode rejects missing explicit host/invocation dirs with an actionable bootstrap hint.
            with self.assertRaisesRegex(ValueError, r"does not exist on host:.*bootstrapping a new env"):
                rw.resolve_path_layers(
                    [{"source": "host", "entry": str(base / "does-not-exist"), "allow_pending": False}],
                    str(d_ssh), workdir=workdir, strict=True,
                )

    def test_doctor_is_read_only_and_checks_commands_and_gpu(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            root = base / "rr-v2"
            bin_dir = base / "bin"
            for tool in ("bash", "tmux", "rsync"):
                make_exec(bin_dir / tool)
            make_exec(
                bin_dir / "nvidia-smi",
                "#!/bin/sh\nprintf '0, GPU-aaaa, RTX 4090, 24564 MiB\\n1, GPU-bbbb, RTX 4090, 24564 MiB\\n'\n",
            )
            make_exec(bin_dir / "cargo")
            payload = {
                "protocol_version": 2,
                "action": "doctor",
                "host": {"name": "box", "root": str(root), "path": [str(bin_dir)], "gpu": {"devices": [0, 1]}},
                "path_layers": [{"source": "host", "entry": str(bin_dir), "allow_pending": False}],
                "check_cmds": ["cargo", str(bin_dir / "cargo"), "missing_tool"],
            }
            res = rw.control(payload)
            # Must NOT create root directory (strictly read-only).
            self.assertFalse(root.exists())
            self.assertEqual(res["root_state"], "pending")
            self.assertEqual(res["status"], "checks_failed")
            self.assertTrue(res["_exec_failed"])
            self.assertEqual(res["failed_commands"], ["missing_tool"])
            self.assertEqual(len(res["gpu"]["observed"]), 2)
            self.assertEqual(res["gpu"]["observed"][0]["uuid"], "GPU-aaaa")
            self.assertEqual(res["gpu"]["observed"][0]["locked_by_runs"], [])

    def test_doctor_gpu_metrics_wsl2_na_fallback_and_probe_init_facts(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            root = base / "rr-v2"
            bin_dir = base / "bin"
            for tool in ("bash", "tmux", "rsync"):
                make_exec(bin_dir / tool)
            # Fake nvidia-smi returning WSL2-style [N/A] / [Not Supported] for utilization/free on GPU 0
            # and numeric values on GPU 1.
            make_exec(
                bin_dir / "nvidia-smi",
                "#!/bin/sh\n"
                "printf '0, GPU-wsl0, RTX 4090, 24564 MiB, [N/A], [Not Supported], [N/A]\\n'\n"
                "printf '1, GPU-nat1, RTX 4090, 24564 MiB, 1024 MiB, 23540 MiB, 17 %%\\n'\n",
            )
            # Simulate a live running job holding GPU-nat1 lock in runs/run-live/
            rw.ensure_root_owned(root)
            run_dir = root / "runs" / "run-live"
            run_dir.mkdir(parents=True)
            locks_dir = root / "locks"
            (run_dir / "request.json").write_text(json.dumps({
                "locks_dir": str(locks_dir),
                "gpu_lock_keys": ["gpu-GPU-nat1"],
            }))
            (run_dir / "state.json").write_text(json.dumps({
                "status": "running",
                "worker_pid": os.getpid(),
                "worker_identity": rw.process_identity(os.getpid()),
                "held_gpu_locks": ["gpu-GPU-nat1"],
            }))

            doc = rw.control({
                "protocol_version": 2,
                "action": "doctor",
                "host": {"name": "box", "root": str(root), "path": [str(bin_dir)], "gpu": {"devices": [0, 1]}},
                "path_layers": [{"source": "host", "entry": str(bin_dir), "allow_pending": False}],
                "check_cmds": [],
            })
            obs = doc["gpu"]["observed"]
            self.assertIsNone(obs[0]["memory_used_mib"])
            self.assertIsNone(obs[0]["memory_free_mib"])
            self.assertIsNone(obs[0]["utilization_gpu_pct"])
            self.assertEqual(obs[0]["locked_by_runs"], [])
            self.assertEqual(obs[1]["memory_used_mib"], 1024)
            self.assertEqual(obs[1]["memory_free_mib"], 23540)
            self.assertEqual(obs[1]["utilization_gpu_pct"], 17)
            self.assertEqual(obs[1]["locked_by_runs"], ["run-live"])
            self.assertEqual(doc["gpu"]["active_gpu_runs"], ["run-live"])

            # probe_init returns pure machine facts (system + filesystems + gpus) read-only.
            pr = rw.control({
                "protocol_version": 2,
                "action": "probe_init",
                "host": {"name": "box", "root": str(base / "new-root"), "path": [str(bin_dir)]},
            })
            self.assertFalse((base / "new-root").exists())
            self.assertEqual(pr["root_state"], "pending")
            self.assertTrue(pr["system"].get("user"))
            self.assertIn("os", pr["system"])
            self.assertIsInstance(pr["filesystems"], list)
            self.assertEqual(len(pr["gpus"]), 2)

            if os.geteuid() != 0:
                ro_parent = base / "ro_data"
                ro_parent.mkdir()
                ro_parent.chmod(0o555)
                try:
                    pr_ro = rw.control({
                        "protocol_version": 2,
                        "action": "probe_init",
                        "host": {"name": "box", "root": str(ro_parent / "user" / "rr-v2"), "path": [str(bin_dir)]},
                    })
                    self.assertEqual(pr_ro["root_state"], "invalid")
                    self.assertIn("not writable", pr_ro["root_error"])
                finally:
                    ro_parent.chmod(0o755)

            # If 7-field nvidia-smi fails (driver rejects metric field), doctor falls back to 4-field query!
            make_exec(
                bin_dir / "nvidia-smi",
                "#!/bin/sh\n"
                "case \"$*\" in\n"
                "  *utilization.gpu*) exit 2 ;;\n"
                "  *) printf '0, GPU-fb0, OldGPU, 8192 MiB\\n' ;;\n"
                "esac\n",
            )
            doc_fb = rw.control({
                "protocol_version": 2,
                "action": "doctor",
                "host": {"name": "box", "root": str(root), "path": [str(bin_dir)], "gpu": {"devices": [0]}},
                "path_layers": [{"source": "host", "entry": str(bin_dir), "allow_pending": False}],
                "check_cmds": [],
            })
            self.assertEqual(doc_fb["gpu"]["observed"][0]["uuid"], "GPU-fb0")
            self.assertIsNone(doc_fb["gpu"]["observed"][0]["utilization_gpu_pct"])

    def test_doctor_live_resources_and_compact_path_layers(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            root = base / "pending-root"
            bin_dir = base / "bin"
            ssh_bin = base / "ssh_bin"
            ssh_bin.mkdir()
            missing_ssh = base / "missing_ssh"
            for tool in ("bash", "tmux", "rsync"):
                make_exec(bin_dir / tool)

            with mock.patch.dict(os.environ, {"PATH": f"{ssh_bin}{os.pathsep}{missing_ssh}"}):
                doc = rw.control({
                    "protocol_version": 2,
                    "action": "doctor",
                    "host": {"name": "box", "root": str(root), "path": [str(bin_dir)]},
                    "path_layers": [{"source": "host", "entry": str(bin_dir), "allow_pending": False}],
                    "check_cmds": [],
                })

            self.assertFalse(root.exists())
            self.assertEqual(doc["root_state"], "pending")
            res = doc["resources"]
            self.assertGreaterEqual(res["cpu_count"], 1)
            self.assertEqual(len(res["loadavg"]), 3)
            self.assertGreater(res["ram_total_gib"], 0)
            self.assertGreater(res["ram_available_gib"], 0)
            self.assertGreater(res["root_disk_total_gib"], 0)
            self.assertGreaterEqual(res["root_disk_free_gib"], 0)
            self.assertEqual(res["active_runs"], 0)

            layer_entries = {(p["source"], p["entry"], p["status"]) for p in doc["path_layers"]}
            self.assertIn(("host", str(bin_dir), "ok"), layer_entries)
            self.assertNotIn(("ssh_base", str(ssh_bin), "ok"), layer_entries)
            self.assertIn(("ssh_base", str(missing_ssh), "missing"), layer_entries)
            self.assertIn(str(ssh_bin), doc["effective_path"].split(os.pathsep))

            # Active runs counts live CPU and GPU non-terminal runs while ignoring completed ones.
            rw.ensure_root_owned(root)
            ident = rw.process_identity(os.getpid())
            for rname, st in (
                ("run-cpu-live", {"status": "running", "worker_pid": os.getpid(), "worker_identity": ident}),
                ("run-gpu-queued", {"status": "queued", "waiting_for_lock": True, "worker_pid": os.getpid(), "worker_identity": ident}),
                ("run-done", {"status": "completed", "worker_pid": os.getpid(), "worker_identity": ident}),
            ):
                rdir = root / "runs" / rname
                rdir.mkdir(parents=True)
                (rdir / "state.json").write_text(json.dumps(st))

            doc2 = rw.control({
                "protocol_version": 2,
                "action": "doctor",
                "host": {"name": "box", "root": str(root), "path": [str(bin_dir)]},
                "path_layers": [{"source": "host", "entry": str(bin_dir), "allow_pending": False}],
                "check_cmds": [],
            })
            self.assertEqual(doc2["resources"]["active_runs"], 2)

    def test_gpu_allocation_sorted_uuid_locks_and_requested_order(self):
        with tempfile.TemporaryDirectory() as tmp:
            bin_dir = Path(tmp) / "bin"
            make_exec(
                bin_dir / "nvidia-smi",
                "#!/bin/sh\nprintf '0, GPU-zzzz, Card0, 16000 MiB\\n1, GPU-aaaa, Card1, 16000 MiB\\n'\n",
            )
            indices, uuids, lock_keys = rw.resolve_gpu_allocation([1, 0], [0, 1], str(bin_dir))
            self.assertEqual(indices, [1, 0])
            # CUDA_VISIBLE_DEVICES preserves requested order (1 then 0 -> GPU-aaaa,GPU-zzzz).
            self.assertEqual(uuids, ["GPU-aaaa", "GPU-zzzz"])
            # Lock acquisition order is sorted by UUID regardless of request order.
            _, uuids_rev, lock_keys_rev = rw.resolve_gpu_allocation([0, 1], [0, 1], str(bin_dir))
            self.assertEqual(uuids_rev, ["GPU-zzzz", "GPU-aaaa"])
            self.assertEqual(lock_keys, lock_keys_rev)
            self.assertEqual(lock_keys, ["gpu-GPU-aaaa", "gpu-GPU-zzzz"])

    def test_pull_type_neutral_size_exclude_and_explicit_artifact(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            job = base / "run1"
            art = job / "artifacts"
            art.mkdir(parents=True)
            (job / "state.json").write_text("{}")
            (job / "run.log").write_text("hi\n")
            # .pt file under size limit must be INCLUDED (no CHECKPOINT_SUFFIXES hardcoding!).
            (art / "weights.pt").write_bytes(b"small")
            (art / "debug.trace").write_bytes(b"trace")
            (art / "huge.bin").write_bytes(b"x" * (2 * 1024 * 1024))
            wdir = base / "ws"
            wdir.mkdir()

            jfiles, wfiles, skipped = rw.eligible_pull_files(
                job, str(wdir), max_file_mib=1, exclude_patterns=["**/*.trace"],
            )
            self.assertIn("artifacts/weights.pt", jfiles)
            self.assertNotIn("artifacts/debug.trace", jfiles)
            self.assertNotIn("artifacts/huge.bin", jfiles)
            reasons = {s["path"]: s["reason"] for s in skipped}
            self.assertEqual(reasons["artifacts/debug.trace"], "excluded:**/*.trace")
            self.assertEqual(reasons["artifacts/huge.bin"], "exceeds_1mib")

            # Explicit --artifact bypasses size and exclude filters for that file only.
            jfiles2, _, skipped2 = rw.eligible_pull_files(
                job, str(wdir), max_file_mib=1, exclude_patterns=["**/*.trace"],
                explicit_artifacts=["huge.bin"],
            )
            self.assertEqual(jfiles2, ["state.json", "run.log", "artifacts/huge.bin"])
            self.assertEqual(skipped2, [])

    def test_prune_unmanaged_summary_and_cap(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "rr-v2"
            rw.ensure_root_owned(root)
            runs = root / "runs"
            rw.private_directory(runs)
            for i in range(25):
                (runs / f"legacy-{i:02d}").mkdir()
            res = rw.prune_runs(root, "box", 14.0, False, os.environ.get("PATH", ""), verbose=False)
            self.assertEqual(res["skipped_unmanaged_count"], 25)
            self.assertEqual(res["skipped_by_reason"], {"unrecognized_metadata": 25})
            self.assertEqual(len(res["skipped_unmanaged"]), 20)
            self.assertTrue(res["skipped_unmanaged_truncated"])

            res_v = rw.prune_runs(root, "box", 14.0, False, os.environ.get("PATH", ""), verbose=True)
            self.assertEqual(len(res_v["skipped_unmanaged"]), 25)
            self.assertFalse(res_v["skipped_unmanaged_truncated"])

    def test_worker_execution_env_precedence_no_python_magic_and_session(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            root = base / "rr-v2"
            rw.ensure_root_owned(root)
            wdir = root / "projects" / "demo" / "workspaces" / "default"
            (wdir / "sub").mkdir(parents=True)
            job = root / "runs" / "run-1"
            (job / "artifacts").mkdir(parents=True)
            out_file = job / "artifacts" / "out.json"

            # Verify: no implicit PYTHONUNBUFFERED=1, literal env precedence, GPU-managed CPU run hides CUDA.
            req = {
                "host": "box",
                "workdir": str(wdir),
                "shared_dir": "",
                "rel_subdir": "",
                "project_id": "demo",
                "workspace_id": "default",
                "gpu_managed": True,
                "gpus": [],
                "gpu_uuids": [],
                "gpu_lock_keys": [],
                "locks_dir": str(root / "locks"),
                "effective_path": os.environ.get("PATH", "/usr/bin:/bin"),
                "trusted_path": os.environ.get("PATH", "/usr/bin:/bin"),
                "ssh_base_env": {"SSH_VAR": "base", "OVERRIDE": "ssh"},
                "config_env": {"OVERRIDE": "cfg", "CFG_VAR": "1"},
                "invocation_env": {"OVERRIDE": "inv"},
                "session": "dev",
                "session_key": rw.session_key_for(str(wdir), "dev"),
                "argv": [],
                "shell": (
                    f'cd sub && export PERSISTED=hello && '
                    f'{sys.executable} -c "import json,os; '
                    f'open({str(out_file)!r}, \'w\').write(json.dumps(dict(os.environ)))"'
                ),
            }
            rw.write_json(job / "request.json", req)
            rw.write_json(job / "state.json", {"run_id": "run-1", "status": "queued", "waiting_for_lock": False})
            rw.worker(root, job)

            st = rw.read_json(job / "state.json")
            self.assertEqual(st["status"], "completed")
            self.assertEqual(st["exit_code"], 0)
            env_seen = json.loads(out_file.read_text())
            self.assertNotIn("PYTHONUNBUFFERED", env_seen)
            self.assertEqual(env_seen["OVERRIDE"], "inv")
            self.assertEqual(env_seen["CFG_VAR"], "1")
            self.assertEqual(env_seen["SSH_VAR"], "base")
            self.assertEqual(env_seen["CUDA_VISIBLE_DEVICES"], "")
            self.assertEqual(env_seen["REMOTE_RUN_ID"], "run-1")
            self.assertEqual(env_seen["REMOTE_RUN_WORKSPACE"], str(wdir))

            # Second job in same session inherits cwd ('sub') and PERSISTED, while invocation_env overrides session.
            job2 = root / "runs" / "run-2"
            (job2 / "artifacts").mkdir(parents=True)
            out2 = job2 / "artifacts" / "out2.json"
            req2 = dict(req, invocation_env={"PERSISTED": "from_inv"}, shell="", argv=[
                sys.executable, "-c",
                f"import json,os; open({str(out2)!r}, 'w').write(json.dumps({{'cwd': os.getcwd(), 'p': os.environ.get('PERSISTED')}}))"
            ])
            rw.write_json(job2 / "request.json", req2)
            rw.write_json(job2 / "state.json", {"run_id": "run-2", "status": "queued", "waiting_for_lock": False})
            rw.worker(root, job2)
            st2 = rw.read_json(job2 / "state.json")
            self.assertEqual(st2["status"], "completed")
            d2 = json.loads(out2.read_text())
            self.assertEqual(d2["cwd"], str((wdir / "sub").resolve()))
            self.assertEqual(d2["p"], "from_inv")

    def test_shared_links_registration_and_safe_unlink(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "rr-v2"
            rw.ensure_root_owned(root)
            ws_info = {
                "project_id": "demo",
                "workspace_id": "default",
                "managed": True,
                "workdir": str(root / "projects" / "demo" / "workspaces" / "default"),
                "shared_dir": str(root / "projects" / "demo" / "shared"),
                "root_commit": "abc12345",
            }
            p1 = rw.prepare_remote_workspace(root, ws_info, ["cache"], trusted_path=os.environ.get("PATH", ""))
            wdir = Path(p1["workdir"])
            sdir = Path(p1["shared_dir"])
            link = wdir / "cache"
            self.assertTrue(link.is_symlink())
            self.assertEqual(link.resolve(), (sdir / "cache").resolve())
            (sdir / "cache" / "keep.txt").write_text("data")

            # Removing 'cache' from shared_dirs unlinks the registered symlink but retains backing data.
            rw.prepare_remote_workspace(root, ws_info, [], trusted_path=os.environ.get("PATH", ""))
            self.assertFalse(link.exists() or link.is_symlink())
            self.assertTrue((sdir / "cache" / "keep.txt").is_file())

    def test_regressions_utf8_binary_missing_log_and_invalid_continuation(self):
        with tempfile.TemporaryDirectory() as tmp:
            missing = Path(tmp) / "nope.log"
            r_bin = rw.read_log_slice(missing, binary=True)
            self.assertEqual(r_bin["data"], "")
            self.assertNotIn("text", r_bin)
            r_raw = rw.read_log_slice(missing, raw_log=True)
            self.assertEqual(r_raw["text"], "")
            self.assertEqual(r_raw["data"], "")

            # Invalid byte following a 3-byte lead must NOT eat the next valid ASCII char.
            corrupt = Path(tmp) / "corrupt.log"
            corrupt.write_bytes(b"\xe4Xok")
            p1 = rw.read_log_slice(corrupt, offset=0, tail_bytes=1)
            self.assertEqual(p1["next_offset"], 1)
            p2 = rw.read_log_slice(corrupt, offset=1, tail_bytes=10)
            self.assertEqual(p2["text"], "Xok")

            # Tail slice of 3 pure continuation bytes strips all 3 cleanly instead of leaving replacement.
            cont = Path(tmp) / "cont.log"
            cont.write_bytes(b"aaaa\x80\x80\x80")
            pt = rw.read_log_slice(cont, offset=None, tail_bytes=3)
            self.assertEqual(pt["text"], "")
            self.assertEqual(pt["next_offset"], 7)

    def test_regressions_idempotent_retry_and_detached_submit_cancel(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            root = base / "rr-v2"
            rw.ensure_root_owned(root)
            wdir = root / "projects" / "demo" / "workspaces" / "default"
            rw.prepare_remote_workspace(
                root,
                {"project_id": "demo", "workspace_id": "default", "managed": True, "workdir": str(wdir), "shared_dir": ""},
                [], trusted_path=os.environ.get("PATH", ""),
            )
            rw.reconcile_synced_manifest(root, str(wdir), {}, [], [])
            bin_dir = base / "bin"
            # Fake tmux that starts the command in background in a new session & tracks pid.
            pid_file = base / "fake_tmux.pid"
            make_exec(
                bin_dir / "tmux",
                f"#!/bin/sh\n"
                f"if [ \"$1\" = \"new-session\" ]; then\n"
                f"  shift 6\n"
                f"  if [ \"$1\" = \"--\" ]; then shift; fi\n"
                f"  \"$@\" </dev/null >/dev/null 2>&1 &\n"
                f"  echo $! > {pid_file}\n"
                f"  exit 0\n"
                f"elif [ \"$1\" = \"has-session\" ]; then\n"
                f"  [ -f {pid_file} ] && kill -0 $(cat {pid_file}) 2>/dev/null\n"
                f"  exit $?\n"
                f"elif [ \"$1\" = \"kill-session\" ]; then\n"
                f"  exit 0\n"
                f"fi\n"
                f"exit 0\n",
            )
            make_exec(bin_dir / "bash", "#!/bin/sh\nexec /bin/bash \"$@\"\n")
            make_exec(bin_dir / "nvidia-smi", "#!/bin/sh\nprintf '0, GPU-1111, Card0, 8000 MiB\\n'\n")
            host_cfg = {
                "name": "box",
                "root": str(root),
                "path": [str(bin_dir)],
                "gpu": {"devices": [0]},
            }
            worker_src = (ROOT / "remote_worker.py").read_text(encoding="utf-8")
            req = {
                "host": "box",
                "workdir": str(wdir),
                "shared_dir": "",
                "rel_subdir": "",
                "project_id": "demo",
                "workspace_id": "default",
                "gpus": [0],
                "path_layers": [{"source": "host", "entry": str(bin_dir), "allow_pending": False}],
                "config_env": {},
                "invocation_env": {},
                "session": "",
                "session_key": "",
                "argv": [sys.executable, "-c", "import time; time.sleep(30)"],
                "shell": "",
            }
            job = root / "runs" / "run-live-1"
            trusted = rw.build_trusted_host_path(os.environ.get("PATH", ""), [str(bin_dir)])
            r1 = rw.remote_submit(root, job, host_cfg, req, worker_src, trusted, {"PATH": os.environ.get("PATH", "")})
            self.assertFalse(r1["reused"])

            # Idempotent retry MUST succeed even if nvidia-smi is broken now AND reuse_only=True is passed!
            make_exec(bin_dir / "nvidia-smi", "#!/bin/sh\nexit 1\n")
            retry_req = dict(req, reuse_only=True)
            r2 = rw.remote_submit(root, job, host_cfg, retry_req, worker_src, trusted, {"PATH": os.environ.get("PATH", "")})
            self.assertTrue(r2["reused"])

            # Wait briefly for worker to start running, then cancel cleanly.
            deadline = time.monotonic() + 5.0
            while time.monotonic() < deadline:
                st = rw.state_of(job, root, trusted)
                if st["status"] == "running":
                    break
                time.sleep(0.05)
            cancelled = rw.remote_cancel(root, job, trusted)
            self.assertEqual(cancelled["status"], "cancelled")
            self.assertTrue(cancelled["cancellation_requested"])

    def test_regressions_dry_run_digest_and_pinned_pull_symlink_reject(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "rr-v2"
            rw.ensure_root_owned(root)
            ws_info = {
                "project_id": "demo", "workspace_id": "default", "managed": True,
                "workdir": str(root / "projects" / "demo" / "workspaces" / "default"),
                "shared_dir": str(root / "projects" / "demo" / "shared"),
                "root_commit": "abc12345",
            }
            prep = rw.prepare_remote_workspace(root, ws_info, [], trusted_path=os.environ.get("PATH", ""))
            wdir = Path(prep["workdir"])
            f = wdir / "a.txt"
            f.write_text("v1")
            st = f.stat()
            # Record manifest with mismatched sha256 but matching stat version -> dry-run MUST NOT claim it would prune!
            rw.write_json(wdir / rw.SYNCED_MANIFEST, {
                "schema_version": 2,
                "updated_at": rw.now(),
                "files": {"a.txt": {"version": rw.file_version(st), "sha256": "0" * 64}},
            })
            dry = rw.reconcile_synced_manifest(root, str(wdir), {}, ["a.txt"], [], dry_run=True)
            self.assertEqual(dry["pruned_ghost_files"], [])

            # Arbitrary symlink inside workspace must be rejected by pull.
            outside = Path(tmp) / "secret.txt"
            outside.write_text("secret")
            (wdir / "evil_link").symlink_to(outside)
            job = root / "runs" / "r-pull"
            job.mkdir(parents=True)
            (job / "state.json").write_text('{"status": "completed"}')
            (job / "run.log").write_text("")
            with self.assertRaisesRegex(ValueError, "arbitrary symlink"):
                rw.eligible_pull_files(job, str(wdir), extra_paths=["evil_link"], remote_root=root)

    def test_regressions_partial_gpu_holder_and_corrupt_prune_state(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "rr-v2"
            rw.ensure_root_owned(root)
            runs = root / "runs"
            rw.private_directory(runs)
            # Partial GPU holder (still queued waiting on 2nd lock, already holding 1st lock)
            holder = runs / "run-holder"
            holder.mkdir()
            rw.write_json(holder / "request.json", {
                "host": "box", "locks_dir": str(root / "locks"), "gpu_lock_keys": ["gpu-A", "gpu-B"],
            })
            rw.write_json(holder / "state.json", {
                "run_id": "run-holder", "status": "queued", "waiting_for_lock": True,
                "held_gpu_locks": ["gpu-A"], "worker_pid": os.getpid(),
                "worker_identity": rw.process_identity(os.getpid()),
            })
            waiter = runs / "run-waiter"
            waiter.mkdir()
            holders = rw.queue_holder_runs(root, waiter, {
                "locks_dir": str(root / "locks"), "gpu_lock_keys": ["gpu-A"],
            })
            self.assertEqual(holders, ["run-holder"])

            # Corrupt run with non-string status is skipped cleanly in prune_runs without crashing.
            bad = runs / "run-bad"
            bad.mkdir()
            rw.write_json(bad / rw.RUN_MARKER, {"schema_version": 2, "run_id": "run-bad"})
            rw.write_json(bad / "request.json", {"host": "box"})
            rw.write_json(bad / "state.json", {"run_id": "run-bad", "status": 123})
            old = time.time() - 86400 * 30
            os.utime(bad, (old, old))
            res = rw.prune_runs(root, "box", 14.0, False, os.environ.get("PATH", ""))
            self.assertEqual(res["runs_count"], 0)
            bad_entry = next(e for e in res["skipped_unmanaged"] if e["path"] == str(bad))
            self.assertEqual(bad_entry["reason"], "unrecognized_metadata")

            # Unhashable status (list) must not crash prune_runs.
            bad2 = runs / "run-bad-list"
            bad2.mkdir()
            rw.write_json(bad2 / rw.RUN_MARKER, {"schema_version": 2, "run_id": "run-bad-list"})
            rw.write_json(bad2 / "request.json", {"host": "box"})
            rw.write_json(bad2 / "state.json", {"run_id": "run-bad-list", "status": ["bad"]})
            os.utime(bad2, (old, old))
            res2 = rw.prune_runs(root, "box", 14.0, False, os.environ.get("PATH", ""))
            bad2_entry = next(e for e in res2["skipped_unmanaged"] if e["path"] == str(bad2))
            self.assertEqual(bad2_entry["reason"], "unrecognized_metadata")

            # Receiver parent symlink check rejects symlinks before rsync can write through them.
            ws_info = {
                "project_id": "demo", "workspace_id": "ws-lnk", "managed": True,
                "workdir": str(root / "projects" / "demo" / "workspaces" / "ws-lnk"),
                "shared_dir": str(root / "projects" / "demo" / "shared"),
                "root_commit": "abc12345",
            }
            prep = rw.prepare_remote_workspace(root, ws_info, [], trusted_path=os.environ.get("PATH", ""))
            wdir = Path(prep["workdir"])
            outside_dir = Path(tmp) / "outside_dir"
            outside_dir.mkdir()
            (wdir / "sub").symlink_to(outside_dir)
            with self.assertRaisesRegex(ValueError, "receiver parent path.*symlink"):
                rw.prepare_remote_workspace(
                    root, ws_info, [], trusted_path=os.environ.get("PATH", ""), manifest_parents=["sub"],
                )

    def test_pull_stage_sweep_ignores_unmanaged_and_submit_blocks_unsynced_workspace(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "rr-v2"
            rw.ensure_root_owned(root)
            # 1. Stale pull stage sweep must NEVER delete unmanaged stage-* dirs without PULL_STAGE_MARKER.
            stages = root / "pull-stages"
            rw.private_directory(stages)
            unmanaged = stages / "stage-foreign"
            unmanaged.mkdir()
            (unmanaged / "keep.txt").write_text("do-not-delete")
            old = time.time() - 7200
            os.utime(unmanaged, (old, old))
            owned = stages / "stage-owned"
            owned.mkdir()
            rw.write_json(owned / rw.PULL_STAGE_MARKER, {"schema_version": 2, "stage_id": "stage-owned"})
            os.utime(owned, (old, old))
            rw._cleanup_stale_pull_stages(root)
            self.assertTrue((unmanaged / "keep.txt").is_file())
            self.assertFalse(owned.exists())

            # 2. remote_submit MUST refuse a managed workspace with sync_completed=False (e.g. interrupted sync).
            ws_info = {
                "project_id": "demo", "workspace_id": "ws-unsynced", "managed": True,
                "workdir": str(root / "projects" / "demo" / "workspaces" / "ws-unsynced"),
                "shared_dir": str(root / "projects" / "demo" / "shared"),
                "root_commit": "abc12345",
            }
            rw.prepare_remote_workspace(root, ws_info, [], trusted_path=os.environ.get("PATH", ""), for_sync=True)
            with self.assertRaisesRegex(ValueError, "sync_completed=false"):
                rw.remote_submit(
                    root,
                    root / "runs" / "run-unsynced",
                    {"name": "box", "root": str(root)},
                    {
                        "host": "box",
                        "workdir": ws_info["workdir"],
                        "shared_dir": ws_info["shared_dir"],
                        "project_id": "demo",
                        "workspace_id": "ws-unsynced",
                        "root_commit": "abc12345",
                        "argv": ["true"],
                        "shell": "",
                    },
                    worker_src="",
                    trusted_path=os.environ.get("PATH", ""),
                    ssh_base_env={},
                )

            # 3. reuse_only=True MUST refuse launching a new run if an existing run was pruned concurrently.
            with self.assertRaisesRegex(ValueError, "removed while reusing"):
                rw.remote_submit(
                    root,
                    root / "runs" / "run-pruned-mid-retry",
                    {"name": "box", "root": str(root)},
                    {
                        "host": "box",
                        "workdir": ws_info["workdir"],
                        "shared_dir": ws_info["shared_dir"],
                        "project_id": "demo",
                        "workspace_id": "ws-unsynced",
                        "root_commit": "abc12345",
                        "reuse_only": True,
                        "argv": ["true"],
                        "shell": "",
                    },
                    worker_src="",
                    trusted_path=os.environ.get("PATH", ""),
                    ssh_base_env={},
                )

    def test_worker_kills_sigterm_resistant_leader_on_metadata_failure_before_releasing_gpu_lock(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            root = base / "rr-v2"
            rw.ensure_root_owned(root)
            wdir = root / "projects" / "demo" / "workspaces" / "default"
            wdir.mkdir(parents=True)
            job = root / "runs" / "run-sigterm-ignore"
            (job / "artifacts").mkdir(parents=True)
            pid_file = base / "child.pid"
            req = {
                "host": "box",
                "workdir": str(wdir),
                "shared_dir": "",
                "rel_subdir": "",
                "project_id": "demo",
                "workspace_id": "default",
                "gpu_managed": True,
                "gpus": [0],
                "gpu_uuids": ["GPU-aaaa"],
                "gpu_lock_keys": ["gpu-GPU-aaaa"],
                "locks_dir": str(root / "locks"),
                "effective_path": os.environ.get("PATH", "/usr/bin:/bin"),
                "trusted_path": os.environ.get("PATH", "/usr/bin:/bin"),
                "ssh_base_env": {},
                "config_env": {},
                "invocation_env": {},
                "session": "",
                "session_key": "",
                "argv": [
                    sys.executable, "-c",
                    f"import os, signal, time; signal.signal(signal.SIGTERM, signal.SIG_IGN); "
                    f"open({str(pid_file)!r}, 'w').write(str(os.getpid())); time.sleep(30)",
                ],
                "shell": "",
            }
            rw.write_json(job / "request.json", req)
            rw.write_json(job / "state.json", {"run_id": "run-sigterm-ignore", "status": "queued", "waiting_for_lock": False})
            orig_write_json = rw.write_json

            def fail_on_running_write(path, data):
                if path == job / "state.json" and isinstance(data, dict) and data.get("status") == "running":
                    # Wait briefly until the SIGTERM-ignoring child writes its pid file, then fail state write.
                    deadline = time.monotonic() + 3.0
                    while not pid_file.exists() and time.monotonic() < deadline:
                        time.sleep(0.02)
                    raise OSError("simulated disk full on state.json write")
                return orig_write_json(path, data)

            with mock.patch.object(rw, "write_json", side_effect=fail_on_running_write):
                with self.assertRaisesRegex(OSError, "simulated disk full"):
                    rw.worker(root, job)

            # Leader MUST already be dead before worker() exited and released GPU locks!
            self.assertTrue(pid_file.exists())
            child_pid = int(pid_file.read_text().strip())
            with self.assertRaises(ProcessLookupError):
                os.kill(child_pid, 0)

            # _read_proc_stat_fields handles non-UTF-8 truncated kernel comm bytes cleanly.
            fake_stat = base / "fake_stat"
            fake_stat.write_bytes(b"1234 (model-loaderX-\xce) S 1 1234 1234 0 -1 0 0 0 0 0 0 0 0 0 20 0 1 0 999\n")
            fields = rw._read_proc_stat_fields(fake_stat)
            self.assertEqual(fields[0], "S")
            self.assertEqual(fields[2], "1234")
            self.assertEqual(fields[19], "999")

    def test_live_scan_lock_attribution_startup_grace_truncation_and_privacy(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            root = base / "rr-v2"
            rw.ensure_root_owned(root)
            runs = root / "runs"
            rw.private_directory(runs)
            locks_a = root / "locks"
            locks_b = root / "other-locks"
            locks_a.mkdir(exist_ok=True)
            locks_b.mkdir(exist_ok=True)
            trusted = os.environ.get("PATH", "/usr/bin:/bin")
            ident = rw.process_identity(os.getpid())
            now_dt = datetime.now(timezone.utc)

            # 1. Partial holder AB holding only gpu-A (with secrets in request.json).
            holder_ab = runs / "run-holder-ab"
            holder_ab.mkdir()
            rw.write_json(holder_ab / "request.json", {
                "host": "box",
                "locks_dir": str(locks_a),
                "gpu_lock_keys": ["gpu-A", "gpu-B"],
                "gpus": [0, 1],
                "project_id": "proj-holder",
                "project_label": "holder-proj",
                "workspace_id": "default",
                "git_branch": "main",
                "workdir": "/secret/workdir/ab",
                "shared_dir": "/secret/shared/ab",
                "session": "secret-session-ab",
                "argv": ["python", "SECRET_ARGV"],
                "shell": "",
                "config_env": {"TOKEN": "SECRET_CENV"},
                "invocation_env": {"KEY": "SECRET_IENV"},
            })
            rw.write_json(holder_ab / "state.json", {
                "run_id": "run-holder-ab",
                "status": "queued",
                "waiting_for_lock": True,
                "held_gpu_locks": ["gpu-A"],
                "worker_pid": os.getpid(),
                "worker_identity": ident,
                "submitted_at": (now_dt - timedelta(minutes=2)).isoformat(),
                "cwd": "/secret/cwd/path",
            })

            # 2. Separate holder for gpu-B in DIFFERENT locks_dir (must never cross locks_dir).
            other_locks_holder = runs / "run-other-locks"
            other_locks_holder.mkdir()
            rw.write_json(other_locks_holder / "request.json", {
                "host": "box", "locks_dir": str(locks_b), "gpu_lock_keys": ["gpu-B"], "gpus": [1],
            })
            rw.write_json(other_locks_holder / "state.json", {
                "run_id": "run-other-locks", "status": "running",
                "held_gpu_locks": ["gpu-B"], "worker_pid": os.getpid(), "worker_identity": ident,
                "started_at": now_dt.isoformat(),
            })

            # 3. Dead worker with surviving child_pgid (cannot hold flock locks!).
            dead_worker_live_child = runs / "run-dead-worker"
            dead_worker_live_child.mkdir()
            rw.write_json(dead_worker_live_child / "request.json", {
                "host": "box", "locks_dir": str(locks_a), "gpu_lock_keys": ["gpu-B"], "gpus": [1],
                "shell": "SECRET_SHELL",
            })
            rw.write_json(dead_worker_live_child / "state.json", {
                "run_id": "run-dead-worker", "status": "running",
                "held_gpu_locks": ["gpu-B"], "worker_pid": 999999999, "child_pgid": os.getpgrp(),
                "started_at": now_dt.isoformat(),
            })

            # 4. Legacy running job without held_gpu_locks holding gpu-C (worker alive).
            legacy_holder = runs / "run-legacy-c"
            legacy_holder.mkdir()
            rw.write_json(legacy_holder / "request.json", {
                "host": "box", "locks_dir": str(locks_a), "gpu_lock_keys": ["gpu-C"], "gpus": [2],
                "project_id": "p-legacy1234",
            })
            rw.write_json(legacy_holder / "state.json", {
                "run_id": "run-legacy-c", "status": "running",
                "worker_pid": os.getpid(), "worker_identity": ident,
                "started_at": (now_dt - timedelta(seconds=30)).isoformat(),
            })

            # 5. Terminal run (must trigger ZERO request.json reads!).
            term_run = runs / "run-terminal-old"
            term_run.mkdir()
            rw.write_json(term_run / "request.json", {"host": "box", "project_id": "term"})
            rw.write_json(term_run / "state.json", {"run_id": "run-terminal-old", "status": "completed"})

            # 6. Waiter tests against partial holder AB, dead worker, legacy holder, and other locks_dir.
            waiter_a = runs / "run-waiter-a"
            waiter_a.mkdir()
            rw.write_json(waiter_a / "request.json", {
                "host": "box", "workdir": str(root / "adhoc"),
                "locks_dir": str(locks_a), "gpu_lock_keys": ["gpu-A"], "gpus": [0],
            })
            rw.write_json(waiter_a / "state.json", {
                "run_id": "run-waiter-a", "status": "queued", "waiting_for_lock": True,
                "worker_pid": os.getpid(), "worker_identity": ident,
                "submitted_at": (now_dt - timedelta(seconds=12)).isoformat(),
            })
            waiter_b_req = {"locks_dir": str(locks_a), "gpu_lock_keys": ["gpu-B"]}
            waiter_ab_holding_a_state = {"held_gpu_locks": ["gpu-A"], "waiting_for_lock": True}
            waiter_c_req = {"locks_dir": str(locks_a), "gpu_lock_keys": ["gpu-C"]}

            orig_read_json = rw.read_json
            read_paths: list[Path] = []

            def spy_read_json(path: Path):
                read_paths.append(path)
                return orig_read_json(path)

            with mock.patch.object(rw, "read_json", side_effect=spy_read_json):
                self.assertEqual(rw.queue_holder_runs(root, waiter_a, {"locks_dir": str(locks_a), "gpu_lock_keys": ["gpu-A"]}), ["run-holder-ab"])
                self.assertEqual(rw.queue_holder_runs(root, runs / "run-waiter-b", waiter_b_req), [])
                self.assertEqual(
                    rw.queue_holder_runs(root, runs / "run-waiter-ab", {"locks_dir": str(locks_a), "gpu_lock_keys": ["gpu-A", "gpu-B"]}, state=waiter_ab_holding_a_state),
                    [],
                )
                self.assertEqual(rw.queue_holder_runs(root, runs / "run-waiter-c", waiter_c_req), ["run-legacy-c"])
                st_a = rw.state_of(waiter_a, root, trusted)

            self.assertNotIn(term_run / "request.json", read_paths)
            self.assertEqual(st_a["blocked_by_runs"], ["run-holder-ab"])
            self.assertIsInstance(st_a["queued_sec"], float)
            self.assertGreaterEqual(st_a["queued_sec"], 10.0)
            self.assertEqual(st_a["blocked_by_details"][0]["project_label"], "holder-proj")
            self.assertEqual(st_a["blocked_by_details"][0]["git_branch"], "main")
            st_a_dump = json.dumps(st_a)
            for secret in ("SECRET_ARGV", "SECRET_SHELL", "SECRET_CENV", "SECRET_IENV", "/secret/cwd/path", "/secret/workdir/ab", "/secret/shared/ab", "secret-session-ab"):
                self.assertNotIn(secret, st_a_dump)

            # 7. Startup grace window (1s valid vs +1 day future rejected) and .pending-* skip.
            grace_ok = runs / "run-grace-ok"
            grace_ok.mkdir()
            rw.write_json(grace_ok / "request.json", {"host": "box", "workdir": str(root / "adhoc")})
            rw.write_json(grace_ok / "state.json", {
                "run_id": "run-grace-ok", "status": "queued", "waiting_for_lock": False,
                "submitted_at": (now_dt - timedelta(seconds=1)).isoformat(),
            })
            grace_future = runs / "run-grace-future"
            grace_future.mkdir()
            rw.write_json(grace_future / "request.json", {"host": "box", "workdir": str(root / "adhoc")})
            rw.write_json(grace_future / "state.json", {
                "run_id": "run-grace-future", "status": "queued", "waiting_for_lock": False,
                "submitted_at": (now_dt + timedelta(days=1)).isoformat(),
            })
            pending_dir = runs / ".pending-staging"
            pending_dir.mkdir()
            rw.write_json(pending_dir / "state.json", {
                "run_id": ".pending-staging", "status": "queued", "worker_pid": os.getpid(), "worker_identity": ident,
            })

            with mock.patch("subprocess.run", return_value=mock.Mock(returncode=1)):
                self.assertEqual(rw.state_of(grace_ok, root, trusted)["status"], "queued")
                self.assertEqual(rw.state_of(grace_future, root, trusted)["status"], "interrupted")
                self.assertEqual(rw._scan_live_runs(root)["active_runs"], 6)

            # 8. Missing request.json, bad timestamp, symlinked request.json, >20 runs truncation + GPU-first sort.
            no_req = runs / "run-no-request"
            no_req.mkdir()
            rw.write_json(no_req / "state.json", {
                "run_id": "run-no-request", "status": "running", "worker_pid": os.getpid(), "worker_identity": ident,
                "started_at": "not-a-timestamp",
            })
            sym_req_run = runs / "run-sym-req"
            sym_req_run.mkdir()
            secret_outside = base / "outside.json"
            rw.write_json(secret_outside, {"project_id": "LEAK_SYMLINK"})
            (sym_req_run / "request.json").symlink_to(secret_outside)
            rw.write_json(sym_req_run / "state.json", {
                "run_id": "run-sym-req", "status": "running", "worker_pid": os.getpid(), "worker_identity": ident,
            })
            for i in range(21):
                cdir = runs / f"run-cpu-{i:02d}"
                cdir.mkdir()
                rw.write_json(cdir / "request.json", {"host": "box", "project_id": "cpu-proj", "gpus": []})
                rw.write_json(cdir / "state.json", {
                    "run_id": f"run-cpu-{i:02d}", "status": "running", "worker_pid": os.getpid(), "worker_identity": ident,
                    "started_at": now_dt.isoformat(),
                })
            # Foreign waiter sorts after run-cpu-* alphabetically yet must stay inside top 20.
            foreign_waiter = runs / "zz-foreign-waiter"
            foreign_waiter.mkdir()
            rw.write_json(foreign_waiter / "request.json", {
                "host": "box", "locks_dir": str(locks_a), "gpu_lock_keys": ["gpu-A"], "gpus": [0],
                "project_id": "foreign-proj", "project_label": "foreign-proj",
            })
            rw.write_json(foreign_waiter / "state.json", {
                "run_id": "zz-foreign-waiter", "status": "queued", "waiting_for_lock": True,
                "worker_pid": os.getpid(), "worker_identity": ident,
                "submitted_at": now_dt.isoformat(),
            })

            bin_dir = base / "bin"
            make_exec(bin_dir / "bash")
            make_exec(bin_dir / "tmux")
            make_exec(bin_dir / "rsync")
            make_exec(bin_dir / "nvidia-smi", "#!/bin/sh\nexit 1\n")

            read_paths.clear()
            with mock.patch.object(rw, "read_json", side_effect=spy_read_json), mock.patch.dict(os.environ, {"PATH": str(bin_dir)}):
                doc = rw.control({
                    "protocol_version": 2,
                    "action": "doctor",
                    "host": {"name": "box", "root": str(root), "path": [], "gpu": {"devices": [0], "locks_dir": str(locks_a)}},
                    "path_layers": [],
                    "check_cmds": [],
                })
            self.assertNotIn(term_run / "request.json", read_paths)
            # 1(holder_ab)+1(other_locks)+1(dead_worker)+1(legacy_c)+1(waiter_a)+1(grace_ok)+1(no_req)+1(sym_req)+21(cpu)+1(zz-foreign) = 30
            self.assertEqual(doc["resources"]["active_runs"], 30)
            self.assertTrue(doc.get("active_runs_truncated"))
            self.assertEqual(len(doc["active_run_details"]), 20)
            detail_ids = {r["run_id"] for r in doc["active_run_details"]}
            self.assertIn("run-holder-ab", detail_ids)
            self.assertIn("zz-foreign-waiter", detail_ids)
            zz_row = next(r for r in doc["active_run_details"] if r["run_id"] == "zz-foreign-waiter")
            self.assertEqual(zz_row["blocked_by_runs"], ["run-holder-ab"])
            capped = rw._scan_live_runs(root, locks_a, limit=1)
            self.assertEqual(capped["active_runs"], 30)
            self.assertTrue(capped["active_runs_truncated"])
            self.assertEqual(len(capped["active_run_details"]), 1)
            self.assertEqual(capped["active_gpu_runs"], ["run-holder-ab", "run-legacy-c"])
            self.assertEqual(capped["by_lock"], {"gpu-A": ["run-holder-ab"], "gpu-C": ["run-legacy-c"]})
            doc_dump = json.dumps(doc)
            self.assertNotIn("LEAK_SYMLINK", doc_dump)
            for secret in ("SECRET_ARGV", "SECRET_SHELL", "SECRET_CENV", "SECRET_IENV", "/secret/cwd/path", "/secret/workdir/ab", "/secret/shared/ab", "secret-session-ab"):
                self.assertNotIn(secret, doc_dump)

            # 9. Older request without project_label and label-only retry idempotency match.
            saved_old = {
                "host": "box", "gpus": [], "gpu_managed": False, "path_layers": [], "config_env": {},
                "invocation_env": {}, "workdir": str(root / "adhoc"), "shared_dir": "", "rel_subdir": "",
                "adhoc_existing_dir": False, "project_id": "p-old", "workspace_id": "default",
                "root_commit": "", "git_commit": "", "git_branch": "", "git_dirty": False,
                "session": "", "session_key": "", "argv": ["true"], "shell": "",
                "pull_policy": {"max_file_mib": 10, "exclude": []},
                "locks_dir": "", "ssh_base_env": {}, "trusted_path": trusted, "effective_path": trusted,
                "gpu_uuids": [], "gpu_lock_keys": [],
            }
            retry_job = runs / "run-idemp-label"
            retry_job.mkdir()
            rw.write_json(retry_job / "request.json", saved_old)
            rw.write_json(retry_job / "state.json", {"run_id": "run-idemp-label", "status": "completed"})
            retry_req = dict(saved_old, project_label="new-label", reuse_only=True)
            reused = rw.remote_submit(
                root, retry_job, {"name": "box", "root": str(root)}, retry_req, "", trusted, {},
            )
            self.assertTrue(reused["reused"])

            # 10. wait_job_terminal polls with include_blockers=False and attaches blocker info at most once.
            with mock.patch.object(rw, "_attach_blocker_info") as mock_attach:
                with mock.patch.object(rw, "state_of", return_value={
                    "run_id": "run-waiter-a", "status": "queued", "waiting_for_lock": True,
                }) as mock_st:
                    rw.wait_job_terminal(waiter_a, root, 0.2, trusted, include_log=False)
                self.assertGreaterEqual(mock_st.call_count, 2)
                for c in mock_st.call_args_list:
                    self.assertFalse(c.kwargs.get("include_blockers", True))
                self.assertEqual(mock_attach.call_count, 1)

            # 11. Active-run workspace refusal from prepare_remote_workspace mentions --no-sync and --workspace.
            ws_live_dir = root / "projects" / "demo" / "workspaces" / "default"
            ws_live_dir.mkdir(parents=True)
            live_ws_run = runs / "run-ws-active"
            live_ws_run.mkdir()
            rw.write_json(live_ws_run / "request.json", {"host": "box", "workdir": str(ws_live_dir)})
            rw.write_json(live_ws_run / "state.json", {
                "run_id": "run-ws-active", "status": "running", "worker_pid": os.getpid(), "worker_identity": ident,
            })
            with self.assertRaisesRegex(ValueError, "--no-sync.*--workspace"):
                rw.prepare_remote_workspace(
                    root,
                    {"project_id": "demo", "workspace_id": "default", "workdir": str(ws_live_dir), "shared_dir": "", "managed": True},
                    [], trusted_path=trusted, for_sync=True,
                )

    def test_swap_meminfo_and_live_resources(self):
        orig_read_text = Path.read_text

        def with_meminfo(content: str):
            def _fake(path_self: Path, *args, **kwargs):
                if path_self == Path("/proc/meminfo"):
                    return content
                return orig_read_text(path_self, *args, **kwargs)

            return mock.patch.object(Path, "read_text", autospec=True, side_effect=_fake)

        # (a) Normal RAM + Swap (16.0 GiB total, 1.5 GiB used)
        normal = (
            "MemTotal:       33554432 kB\n"
            "MemAvailable:   16777216 kB\n"
            "SwapCached:      1048576 kB\n"
            "SwapTotal:      16777216 kB\n"
            "SwapFree:       15204352 kB\n"
        )
        with with_meminfo(normal):
            self.assertEqual(rw._read_meminfo_gib(), (32.0, 16.0, 16.0, 1.5))
            with tempfile.TemporaryDirectory() as tmp:
                res = rw.probe_live_resources(Path(tmp), active_runs=0)
            self.assertEqual(res["swap_total_gib"], 16.0)
            self.assertEqual(res["swap_used_gib"], 1.5)

        # (b) SwapTotal: 0 kB without SwapFree -> (0.0, 0.0)
        no_swap = "MemTotal: 8388608 kB\nMemAvailable: 4194304 kB\nSwapTotal: 0 kB\n"
        with with_meminfo(no_swap):
            self.assertEqual(rw._read_meminfo_gib(), (8.0, 4.0, 0.0, 0.0))

        # (c) SwapTotal > 0 without SwapFree -> (total, None)
        missing_free = "MemTotal: 8388608 kB\nMemAvailable: 4194304 kB\nSwapTotal: 16777216 kB\n"
        with with_meminfo(missing_free):
            self.assertEqual(rw._read_meminfo_gib(), (8.0, 4.0, 16.0, None))

        # (d) SwapFree > SwapTotal clamped to 0.0, SwapCached ignored
        clamped = (
            "MemTotal: 8388608 kB\nMemAvailable: 4194304 kB\n"
            "SwapCached: 2097152 kB\nSwapTotal: 4194304 kB\nSwapFree: 5000000 kB\n"
        )
        with with_meminfo(clamped):
            self.assertEqual(rw._read_meminfo_gib(), (8.0, 4.0, 4.0, 0.0))

    def test_shared_dir_validation_and_remote_run_shared_env(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            root = base / "rr-v2"
            rw.ensure_root_owned(root)
            trusted = os.environ.get("PATH", "/usr/bin:/bin")

            expected_shared = (root / "projects" / "demo" / "shared").resolve()
            self.assertEqual(
                rw.validate_remote_shared_dir(root, root / "projects" / "demo" / "shared", "demo"),
                expected_shared,
            )
            with self.assertRaisesRegex(ValueError, "expected"):
                rw.validate_remote_shared_dir(root, root / "projects" / "other" / "shared", "demo")

            sym_shared = root / "projects" / "symp" / "shared"
            sym_shared.parent.mkdir(parents=True)
            sym_shared.symlink_to(base)
            with self.assertRaisesRegex(ValueError, "symlink"):
                rw.validate_remote_shared_dir(root, sym_shared, "symp")

            wdir = root / "projects" / "demo" / "workspaces" / "default"
            # dry_run=True must not mkdir shared/
            rw.prepare_remote_workspace(
                root,
                {"project_id": "demo", "workspace_id": "default", "workdir": str(wdir), "shared_dir": str(expected_shared), "managed": True},
                [], trusted_path=trusted, dry_run=True, for_sync=True,
            )
            self.assertFalse(expected_shared.exists())

            # for_sync=True creates shared/ even with shared_dirs=[]
            rw.prepare_remote_workspace(
                root,
                {"project_id": "demo", "workspace_id": "default", "workdir": str(wdir), "shared_dir": str(expected_shared), "managed": True},
                [], trusted_path=trusted, dry_run=False, for_sync=True,
            )
            self.assertTrue(expected_shared.is_dir())
            rw.reconcile_synced_manifest(root, str(wdir), {}, [], [])

            # Even if shared/ is removed before a --no-sync submit, remote_submit recreates it safely.
            shutil.rmtree(expected_shared)
            self.assertFalse(expected_shared.exists())
            host_cfg = {"name": "box", "root": str(root)}
            submit_req = {
                "host": "box", "gpus": [], "path_layers": [], "config_env": {}, "invocation_env": {},
                "workdir": str(wdir), "shared_dir": str(expected_shared), "rel_subdir": "",
                "project_id": "demo", "workspace_id": "default", "root_commit": "",
                "session": "", "argv": [sys.executable, "-c", "import os; print(os.environ.get('REMOTE_RUN_SHARED', ''))"],
                "shell": "", "pull_policy": {"max_file_mib": 10, "exclude": []},
            }
            fake_bin = base / "fake_bin"
            make_exec(fake_bin / "tmux", "#!/bin/sh\nexit 0\n")
            submit_trusted = f"{fake_bin}:{trusted}"
            rw.remote_submit(root, root / "runs" / "run-nosync-mkshared", host_cfg, submit_req, "", submit_trusted, {"PATH": submit_trusted})
            self.assertTrue(expected_shared.is_dir())

            # Managed project worker exports REMOTE_RUN_SHARED; ad-hoc worker omits it.
            out_proj = base / "env_proj.json"
            job_proj = root / "runs" / "run-shared-env"
            (job_proj / "artifacts").mkdir(parents=True)
            req_proj = {
                "host": "box", "workdir": str(wdir), "shared_dir": str(expected_shared), "rel_subdir": "",
                "project_id": "demo", "workspace_id": "default", "gpu_managed": False,
                "gpus": [], "gpu_uuids": [], "gpu_lock_keys": [], "locks_dir": "",
                "effective_path": trusted, "trusted_path": trusted, "ssh_base_env": {},
                "config_env": {}, "invocation_env": {}, "session": "", "session_key": "",
                "argv": [sys.executable, "-c", f"import json,os; open({str(out_proj)!r},'w').write(json.dumps(dict(os.environ)))"],
                "shell": "",
            }
            rw.write_json(job_proj / "request.json", req_proj)
            rw.write_json(job_proj / "state.json", {"run_id": "run-shared-env", "status": "queued", "waiting_for_lock": False})
            rw.worker(root, job_proj)
            self.assertEqual(json.loads(out_proj.read_text())["REMOTE_RUN_SHARED"], str(expected_shared))

            adhoc_dir = root / "adhoc"
            adhoc_dir.mkdir(exist_ok=True)
            out_adhoc = base / "env_adhoc.json"
            job_adhoc = root / "runs" / "run-adhoc-noshared"
            (job_adhoc / "artifacts").mkdir(parents=True)
            req_adhoc = dict(
                req_proj,
                workdir=str(adhoc_dir), shared_dir="", project_id="", workspace_id="",
                argv=[sys.executable, "-c", f"import json,os; open({str(out_adhoc)!r},'w').write(json.dumps(dict(os.environ)))"],
            )
            rw.write_json(job_adhoc / "request.json", req_adhoc)
            rw.write_json(job_adhoc / "state.json", {"run_id": "run-adhoc-noshared", "status": "queued", "waiting_for_lock": False})
            rw.worker(root, job_adhoc)
            self.assertNotIn("REMOTE_RUN_SHARED", json.loads(out_adhoc.read_text()))

    def test_child_procs_verified_pgid_and_batch_scanning(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            root = base / "rr-v2"
            rw.ensure_root_owned(root)
            trusted = os.environ.get("PATH", "/usr/bin:/bin")

            # _is_proc_entry_live detects zombie vs zombie with live sibling thread
            fake_proc = base / "fake_proc"
            fake_proc.mkdir()
            (fake_proc / "stat").write_bytes(b"123 (sh) Z 1 1 1 0 0 0\n")
            self.assertFalse(rw._is_proc_entry_live(fake_proc, rw._read_proc_stat_fields(fake_proc / "stat")))
            (fake_proc / "task" / "124").mkdir(parents=True)
            (fake_proc / "task" / "124" / "stat").write_bytes(b"124 (worker) S 1 1 1 0 0 0\n")
            self.assertTrue(rw._is_proc_entry_live(fake_proc, rw._read_proc_stat_fields(fake_proc / "stat")))

            # Real PGID process group with two background children
            p = subprocess.Popen(
                ["/bin/sh", "-c", "sleep 30 & sleep 30 & wait"],
                start_new_session=True, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            )
            try:
                ident = rw.process_identity(p.pid)
                self.assertIsNotNone(ident)
                count = 0
                deadline = time.monotonic() + 2.0
                while time.monotonic() < deadline:
                    count = rw._count_pgid_procs({p.pid}).get(p.pid, 0)
                    if count >= 2:
                        break
                    time.sleep(0.05)
                self.assertGreaterEqual(count, 2)

                self.assertEqual(
                    rw._verified_running_pgid({"status": "running", "child_pgid": p.pid, "child_identity": ident}),
                    p.pid,
                )
                self.assertIsNone(rw._verified_running_pgid({"status": "running", "child_pgid": p.pid}))
                self.assertIsNone(
                    rw._verified_running_pgid({"status": "running", "child_pgid": p.pid, "child_identity": ["bad"]})
                )

                # _scan_live_runs must skip /proc when 0 running jobs exist
                with mock.patch.object(rw, "_count_pgid_procs", side_effect=AssertionError("should not scan /proc")) as _:
                    scan_empty = rw._scan_live_runs(root)
                self.assertEqual(scan_empty["active_runs"], 0)

                wdir = root / "projects" / "demo" / "workspaces" / "default"
                wdir.mkdir(parents=True)
                job = root / "runs" / "run-pgid-live"
                job.mkdir(parents=True)
                rw.write_json(job / "request.json", {
                    "host": "box", "workdir": str(wdir), "project_id": "demo",
                    "workspace_id": "default", "gpus": [], "gpu_uuids": [],
                })
                rw.write_json(job / "state.json", {
                    "run_id": "run-pgid-live", "status": "running",
                    "worker_pid": os.getpid(), "worker_identity": rw.process_identity(os.getpid()),
                    "child_pgid": p.pid, "child_identity": ident,
                    "started_at": datetime.now(timezone.utc).isoformat(),
                    "submitted_at": datetime.now(timezone.utc).isoformat(),
                })

                # control("list") attaches child_procs in a single batch scan
                with mock.patch.object(rw, "_count_pgid_procs", wraps=rw._count_pgid_procs) as spy_count:
                    listed = rw.control({
                        "protocol_version": rw.PROTOCOL_VERSION,
                        "action": "list",
                        "host": {"name": "box", "root": str(root)},
                        "limit": 10,
                    })
                self.assertEqual(spy_count.call_count, 1)
                self.assertEqual(spy_count.call_args.args[0], {p.pid})
                self.assertGreaterEqual(listed["runs"][0]["child_procs"], 2)

                # wait_job_terminal polls with include_child_procs=False and attaches child_procs once on exit
                running_row = {
                    "run_id": "run-pgid-live", "status": "running",
                    "child_pgid": p.pid, "child_identity": ident,
                    "host": "box", "workdir": str(wdir), "gpus": [], "gpu_uuids": [],
                }
                with mock.patch.object(rw, "state_of", return_value=dict(running_row)) as mock_st:
                    waited = rw.wait_job_terminal(job, root, 0.12, trusted, include_log=False)
                self.assertGreaterEqual(mock_st.call_count, 2)
                for call in mock_st.call_args_list:
                    self.assertFalse(call.kwargs.get("include_child_procs", True))
                self.assertGreaterEqual(waited["child_procs"], 2)
            finally:
                try:
                    os.killpg(p.pid, 9)
                except OSError:
                    pass
                p.wait()

    def test_workspace_lease_shared_vs_workspace(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            root = base / "rr-v2"
            rw.ensure_root_owned(root)
            wdir = root / "projects" / "demo" / "workspaces" / "default"
            sdir = root / "projects" / "demo" / "shared"
            wdir.mkdir(parents=True)
            sdir.mkdir(parents=True)

            with self.assertRaisesRegex(ValueError, "Unsupported lease_target"):
                rw.control({
                    "protocol_version": rw.PROTOCOL_VERSION,
                    "action": "workspace_lease",
                    "host": {"name": "box", "root": str(root)},
                    "lease_target": "bogus",
                    "workdir": str(wdir),
                })
            with self.assertRaisesRegex(ValueError, "expected"):
                rw.control({
                    "protocol_version": rw.PROTOCOL_VERSION,
                    "action": "workspace_lease",
                    "host": {"name": "box", "root": str(root)},
                    "lease_target": "shared",
                    "project_id": "other",
                    "workdir": str(sdir),
                })

            boot = (
                "import json, sys;"
                "sys.path.insert(0, sys.argv[1]);"
                "import remote_worker as rw;"
                "p = json.loads(sys.stdin.buffer.readline().decode('utf-8'));"
                "rw.control(p)"
            )
            shared_payload = json.dumps({
                "protocol_version": rw.PROTOCOL_VERSION,
                "action": "workspace_lease",
                "host": {"name": "box", "root": str(root)},
                "lease_target": "shared",
                "project_id": "demo",
                "workdir": str(sdir),
            }) + "\n"
            ws_payload = json.dumps({
                "protocol_version": rw.PROTOCOL_VERSION,
                "action": "workspace_lease",
                "host": {"name": "box", "root": str(root)},
                "lease_target": "workspace",
                "workdir": str(wdir),
            }) + "\n"

            p_shared = subprocess.Popen(
                [sys.executable, "-c", boot, str(ROOT)],
                stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            )
            p_ws = None
            try:
                assert p_shared.stdin is not None and p_shared.stdout is not None
                p_shared.stdin.write(shared_payload.encode("utf-8"))
                p_shared.stdin.flush()
                self.assertEqual(rw.parse_reply(p_shared.stdout.readline().decode("utf-8")), {"locked": True})

                # Lock file for shared/ must be held exclusively now.
                lock_name = rw.sha256(os.fsencode(sdir.resolve())).hexdigest() + ".lock"
                with open(root / "workspace-locks" / lock_name, "r+b") as probe_f:
                    with self.assertRaises(BlockingIOError):
                        fcntl.flock(probe_f, fcntl.LOCK_EX | fcntl.LOCK_NB)

                # Sibling workspace lease on workspaces/default must acquire immediately without blocking.
                p_ws = subprocess.Popen(
                    [sys.executable, "-c", boot, str(ROOT)],
                    stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                )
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
                        proc.wait(timeout=5)
                        self.assertEqual(proc.returncode, 0)

    def test_push_prepare_security_and_conflict_no_mkdir(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            root = base / "rr-v2"
            rw.ensure_root_owned(root)
            trusted = os.environ.get("PATH", "/usr/bin:/bin")
            wdir = root / "projects" / "demo" / "workspaces" / "default"
            sdir = root / "projects" / "demo" / "shared"
            ws_info = {
                "project_id": "demo", "workspace_id": "default", "workdir": str(wdir),
                "shared_dir": str(sdir), "managed": True, "root_commit": "",
            }

            # 1. workspace target refuses unsynced workspace (sync_completed=False)
            wdir.mkdir(parents=True)
            rw.write_json(wdir / rw.WORKSPACE_MARKER, {
                "schema_version": rw.SCHEMA_VERSION, "project_id": "demo",
                "workspace_id": "default", "root_commit": "", "sync_completed": False, "shared_links": {},
            })
            with self.assertRaisesRegex(ValueError, "sync_completed=false"):
                rw.push_prepare(root, {
                    "target": "workspace", "workspace": ws_info, "dest": "data/a.bin",
                    "files": ["data/a.bin"], "create_parents": ["data"],
                }, trusted_path=trusted)

            # Complete sync and mark tracked file
            rw.write_json(wdir / rw.WORKSPACE_MARKER, {
                "schema_version": rw.SCHEMA_VERSION, "project_id": "demo",
                "workspace_id": "default", "root_commit": "", "sync_completed": True,
                "shared_links": {"shared-cache": str(sdir / "shared-cache")},
            })
            rw.write_json(wdir / rw.SYNCED_MANIFEST, {
                "schema_version": rw.SCHEMA_VERSION,
                "files": {"src/app.py": {"sha256": "0" * 64, "version": [0, 0, 0, 0, 0]}},
            })

            with self.assertRaisesRegex(ValueError, "synced code file"):
                rw.push_prepare(root, {
                    "target": "workspace", "workspace": ws_info, "dest": "src/app.py",
                    "files": ["src/app.py"], "create_parents": ["src"],
                }, trusted_path=trusted)
            with self.assertRaisesRegex(ValueError, r"\[workspace\]\.shared"):
                rw.push_prepare(root, {
                    "target": "workspace", "workspace": ws_info, "dest": "shared-cache/x.bin",
                    "files": ["shared-cache/x.bin"], "shared_dirs": ["shared-cache"],
                    "create_parents": ["shared-cache"],
                }, trusted_path=trusted)
            with self.assertRaisesRegex(ValueError, "security-excluded"):
                rw.push_prepare(root, {
                    "target": "workspace", "workspace": ws_info, "dest": "sub/.env.local",
                    "files": ["sub/.env.local"], "create_parents": ["sub"],
                }, trusted_path=trusted)
            with self.assertRaisesRegex(ValueError, "security-excluded push parent"):
                rw.push_prepare(root, {
                    "target": "workspace", "workspace": ws_info, "dest": "sub",
                    "files": ["sub/ok.txt"], "create_parents": ["sub/.git"],
                }, trusted_path=trusted)
            with self.assertRaisesRegex(ValueError, "mount path"):
                rw.push_prepare(root, {
                    "target": "workspace", "workspace": ws_info, "dest": "shared-cache",
                    "files": [], "shared_dirs": ["shared-cache"], "create_parents": ["shared-cache/sub"],
                }, trusted_path=trusted)

            (wdir / "sym_dir").symlink_to(base)
            with self.assertRaisesRegex(ValueError, "symlink"):
                rw.push_prepare(root, {
                    "target": "workspace", "workspace": ws_info, "dest": "sym_dir/x.bin",
                    "files": ["sym_dir/x.bin"], "create_parents": ["sym_dir"],
                }, trusted_path=trusted)

            # Active run on workspace refuses non-dry push
            active_run = root / "runs" / "run-ws-busy"
            active_run.mkdir(parents=True)
            rw.write_json(active_run / "request.json", {
                "host": "box", "workdir": str(wdir), "project_id": "demo", "workspace_id": "default",
            })
            rw.write_json(active_run / "state.json", {
                "run_id": "run-ws-busy", "status": "running",
                "worker_pid": os.getpid(), "worker_identity": rw.process_identity(os.getpid()),
            })
            with self.assertRaisesRegex(ValueError, "active runs"):
                rw.push_prepare(root, {
                    "target": "workspace", "workspace": ws_info, "dest": "extra/x.bin",
                    "files": ["extra/x.bin"], "create_parents": ["extra"],
                }, trusted_path=trusted)

            # 2. shared target: dry_run=True does not mkdir shared/
            res_dry = rw.push_prepare(root, {
                "target": "shared", "workspace": ws_info, "dest": "bundle",
                "files": ["bundle/a.bin"], "create_parents": ["bundle"], "dry_run": True,
            }, trusted_path=trusted)
            self.assertFalse(sdir.exists())
            self.assertFalse(res_dry["parents_created"])

            # shared allows overwrite=False with active project runs (with warning), refuses overwrite=True
            (sdir / "bundle").mkdir(parents=True)
            (sdir / "bundle" / "a.bin").write_bytes(b"existing")
            res_no_mkdir = rw.push_prepare(root, {
                "target": "shared", "workspace": ws_info, "dest": "bundle",
                "files": ["bundle/a.bin", "bundle/new_sub/b.bin"],
                "create_parents": ["bundle", "bundle/new_sub"],
                "overwrite": False, "dry_run": False,
            }, trusted_path=trusted)
            self.assertEqual(res_no_mkdir["active_runs_warning"], ["run-ws-busy"])
            self.assertFalse(res_no_mkdir["parents_created"])
            self.assertFalse((sdir / "bundle" / "new_sub").exists())

            with self.assertRaisesRegex(ValueError, "Cannot overwrite project shared files"):
                rw.push_prepare(root, {
                    "target": "shared", "workspace": ws_info, "dest": "bundle",
                    "files": ["bundle/a.bin"], "create_parents": ["bundle"],
                    "overwrite": True, "dry_run": False,
                }, trusted_path=trusted)

            # Explicit create_parents with files=[] creates sub/deep safely
            res_mk = rw.push_prepare(root, {
                "target": "shared", "workspace": ws_info, "dest": "bundle",
                "files": [], "create_parents": ["bundle", "bundle/new_sub/deep"],
                "overwrite": False, "dry_run": False,
            }, trusted_path=trusted)
            self.assertTrue(res_mk["parents_created"])
            self.assertTrue((sdir / "bundle" / "new_sub" / "deep").is_dir())

    def test_transfer_worker_security_protocol_and_gc(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            root_src = base / "root_src"
            root_dst = base / "root_dst"
            rw.ensure_root_owned(root_src)
            rw.ensure_root_owned(root_dst)
            trusted = os.environ.get("PATH", "/usr/bin:/bin")

            w_src = root_src / "projects" / "demo" / "workspaces" / "default"
            s_src = root_src / "projects" / "demo" / "shared"
            w_dst = root_dst / "projects" / "demo" / "workspaces" / "default"
            s_dst = root_dst / "projects" / "demo" / "shared"
            w_src.mkdir(parents=True)
            s_src.mkdir(parents=True)
            w_dst.mkdir(parents=True)
            rw.write_json(w_src / rw.WORKSPACE_MARKER, {
                "schema_version": rw.SCHEMA_VERSION, "project_id": "demo",
                "workspace_id": "default", "root_commit": "", "sync_completed": True,
                "shared_links": {"shared-cache": str(s_src / "shared-cache")},
            })
            rw.write_json(w_dst / rw.WORKSPACE_MARKER, {
                "schema_version": rw.SCHEMA_VERSION, "project_id": "demo",
                "workspace_id": "default", "root_commit": "", "sync_completed": True, "shared_links": {},
            })
            rw.write_json(w_dst / rw.SYNCED_MANIFEST, {
                "schema_version": rw.SCHEMA_VERSION,
                "files": {"src/main.py": {"sha256": "a" * 64, "version": [0, 0, 0, 0, 0]}},
            })

            ws_src = {"project_id": "demo", "workspace_id": "default", "workdir": str(w_src), "shared_dir": str(s_src), "managed": True, "root_commit": ""}
            ws_dst = {"project_id": "demo", "workspace_id": "default", "workdir": str(w_dst), "shared_dir": str(s_dst), "managed": True, "root_commit": ""}

            # 1. transfer_inspect rejects [workspace].shared under scope="workspace", skips .env.local, strips SUID
            with self.assertRaisesRegex(ValueError, "--scope shared"):
                rw.transfer_inspect(root_src, {
                    "scope": "workspace", "workspace": ws_src, "paths": ["shared-cache/x"], "shared_dirs": ["shared-cache"],
                }, trusted_path=trusted)

            out_dir = w_src / "outputs"
            out_dir.mkdir()
            (out_dir / ".env.local").write_text("SECRET=1\n")
            tool = out_dir / "tool.sh"
            tool.write_bytes(b"#!/bin/sh\necho hi\n")
            os.chmod(tool, 0o4755)
            insp = rw.transfer_inspect(root_src, {
                "scope": "workspace", "workspace": ws_src, "paths": ["outputs"], "shared_dirs": ["shared-cache"],
            }, trusted_path=trusted)
            self.assertEqual([f["rel"] for f in insp["files"]], ["outputs/tool.sh"])
            self.assertEqual(insp["files"][0]["mode"], 0o755)

            (out_dir / "bad_sym").symlink_to(base)
            with self.assertRaisesRegex(ValueError, "symlink"):
                rw.transfer_inspect(root_src, {
                    "scope": "workspace", "workspace": ws_src, "paths": ["outputs"], "shared_dirs": [],
                }, trusted_path=trusted)
            (out_dir / "bad_sym").unlink()

            # 2. transfer_plan hard-blocks synced files & shared mounts, detects conflicts, checks active runs
            plan_block = rw.transfer_plan(root_dst, {
                "scope": "workspace", "workspace": ws_dst, "shared_dirs": ["shared-cache"], "overwrite": True, "dry_run": True,
                "files": [
                    {"rel": "src/main.py", "size": 3, "sha256": "b" * 64, "mode": 0o644, "mtime_ns": 0},
                    {"rel": "shared-cache/x.bin", "size": 3, "sha256": "b" * 64, "mode": 0o644, "mtime_ns": 0},
                    insp["files"][0],
                ],
            }, trusted_path=trusted)
            blocked_rels = {b["rel"]: b["reason"] for b in plan_block["hard_blocked"]}
            self.assertEqual(blocked_rels["src/main.py"], "synced_code_file")
            self.assertIn("shared-cache/x.bin", blocked_rels)
            self.assertEqual([f["rel"] for f in plan_block["needed"]], ["outputs/tool.sh"])

            # 3. Binary framing safety & truncated/aborted/race handling in transfer_stream + transfer_receive
            bad_frame = io.BytesIO(struct.pack("!BI", rw.FRAME_DATA, rw.MAX_STREAM_CHUNK + 1))
            with self.assertRaisesRegex(ValueError, "exceeds safety limit"):
                rw._read_stream_frame(bad_frame)

            trunc_payload = rw.STREAM_SENTINEL_PREFIX + b"tok_trunc\n"
            with mock.patch.object(sys, "stdin", type("S", (), {"buffer": io.BytesIO(trunc_payload)})()):
                with self.assertRaisesRegex(ValueError, "Unexpected EOF"):
                    rw.transfer_receive(root_dst, {
                        "scope": "workspace", "workspace": ws_dst, "token": "tok_trunc",
                        "overwrite": False, "needed": insp["files"],
                    }, trusted_path=trusted)
            self.assertEqual(list((root_dst / "transfer-stages").iterdir()), [])

            # Concurrent creation race with overwrite=False preserves existing file via atomic os.link
            stream_buf = io.BytesIO()
            with mock.patch.object(sys, "stdout", type("S", (), {"buffer": stream_buf})()):
                rw.transfer_stream(root_src, {
                    "scope": "workspace", "workspace": ws_src, "token": "tok_ok", "needed": insp["files"],
                })
            # Pre-create differing file at destination before transfer_receive
            (w_dst / "outputs").mkdir()
            (w_dst / "outputs" / "tool.sh").write_bytes(b"preexisting-winner")
            with mock.patch.object(sys, "stdin", type("S", (), {"buffer": io.BytesIO(stream_buf.getvalue())})()):
                with self.assertRaisesRegex(ValueError, "concurrently created file"):
                    rw.transfer_receive(root_dst, {
                        "scope": "workspace", "workspace": ws_dst, "token": "tok_ok",
                        "overwrite": False, "needed": insp["files"],
                    }, trusted_path=trusted)
            self.assertEqual((w_dst / "outputs" / "tool.sh").read_bytes(), b"preexisting-winner")
            self.assertEqual(list((root_dst / "transfer-stages").iterdir()), [])

            # Mid-stream file mutation aborts cleanly
            mut_file = w_src / "outputs" / "mut.bin"
            mut_file.write_bytes(b"1234567890")
            stale_meta = {"rel": "outputs/mut.bin", "size": 10, "sha256": "0" * 64, "mode": 0o644, "mtime_ns": 0}
            abort_buf = io.BytesIO()
            with mock.patch.object(sys, "stdout", type("S", (), {"buffer": abort_buf})()):
                with self.assertRaisesRegex(ValueError, "mutated mid-stream"):
                    rw.transfer_stream(root_src, {
                        "scope": "workspace", "workspace": ws_src, "token": "tok_mut", "needed": [stale_meta],
                    })
            with mock.patch.object(sys, "stdin", type("S", (), {"buffer": io.BytesIO(abort_buf.getvalue())})()):
                with self.assertRaisesRegex(RuntimeError, "Remote sender aborted"):
                    rw.transfer_receive(root_dst, {
                        "scope": "workspace", "workspace": ws_dst, "token": "tok_mut",
                        "overwrite": False, "needed": [stale_meta],
                    }, trusted_path=trusted)

            # Stale transfer-stages GC cleans owned old xfer-* and ignores unmanaged dirs
            troot = root_dst / "transfer-stages"
            owned_old = troot / "xfer-old123"
            owned_old.mkdir(parents=True)
            rw.write_json(owned_old / rw.TRANSFER_STAGE_MARKER, {
                "schema_version": rw.SCHEMA_VERSION, "transfer_id": "xfer-old123",
            })
            old_t = time.time() - 7200
            os.utime(owned_old, (old_t, old_t))
            unmanaged = troot / "xfer-foreign"
            unmanaged.mkdir()
            os.utime(unmanaged, (old_t, old_t))
            rw._cleanup_stale_transfer_stages(root_dst)
            self.assertFalse(owned_old.exists())
            self.assertTrue(unmanaged.exists())

    def test_pull_shared_security_and_run_shared_paths(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            root = base / "rr-v2"
            trusted = os.environ.get("PATH", "/usr/bin:/bin")

            # Uninitialized root: control("pull_shared") must fail cleanly without creating root or pull-stages.
            ws_info = {
                "project_id": "demo", "workspace_id": "default",
                "workdir": str(root / "projects" / "demo" / "workspaces" / "default"),
                "shared_dir": str(root / "projects" / "demo" / "shared"),
            }
            with self.assertRaisesRegex(ValueError, "does not exist"):
                rw.control({
                    "protocol_version": rw.PROTOCOL_VERSION,
                    "action": "pull_shared",
                    "host": {"name": "box", "root": str(root)},
                    "workspace": ws_info,
                    "shared_paths": ["report.json"],
                })
            self.assertFalse(root.exists())

            rw.ensure_root_owned(root)
            sdir = Path(ws_info["shared_dir"])
            (sdir / "bundle" / "sub").mkdir(parents=True)
            (sdir / "bundle" / "a.json").write_text('{"ok": true}\n')
            (sdir / "bundle" / "sub" / "b.txt").write_text("nested\n")
            (sdir / "bundle" / ".env.local").write_text("SECRET=skip\n")
            (sdir / "empty_dir").mkdir()
            (sdir / "sym_leaf").symlink_to(sdir / "bundle" / "a.json")
            (sdir / "sym_parent").symlink_to(base)

            # eligible_shared_pull_files validates files/dirs and rejects security/symlink/empty cases.
            resolved_s, files = rw.eligible_shared_pull_files(root, str(sdir), "demo", ["bundle"])
            self.assertEqual(resolved_s, sdir.resolve())
            self.assertEqual(files, ["bundle/a.json", "bundle/sub/b.txt"])

            with self.assertRaisesRegex(ValueError, "expected"):
                rw.eligible_shared_pull_files(root, str(sdir), "other-proj", ["bundle"])
            with self.assertRaisesRegex(ValueError, "security-excluded"):
                rw.eligible_shared_pull_files(root, str(sdir), "demo", ["bundle/.env.local"])
            with self.assertRaisesRegex(ValueError, "symlink"):
                rw.eligible_shared_pull_files(root, str(sdir), "demo", ["sym_leaf"])
            with self.assertRaisesRegex(ValueError, "Symlink"):
                rw.eligible_shared_pull_files(root, str(sdir), "demo", ["sym_parent/anything"])
            with self.assertRaisesRegex(ValueError, "missing"):
                rw.eligible_shared_pull_files(root, str(sdir), "demo", ["does_not_exist"])
            with self.assertRaisesRegex(ValueError, "No pullable regular files"):
                rw.eligible_shared_pull_files(root, str(sdir), "demo", ["empty_dir"])

            # Active project run populates active_runs_warning while still staging cleanly.
            wdir = Path(ws_info["workdir"])
            wdir.mkdir(parents=True)
            active_run = root / "runs" / "run-active-sh"
            active_run.mkdir(parents=True)
            rw.write_json(active_run / "request.json", {
                "host": "box", "workdir": str(wdir), "project_id": "demo", "workspace_id": "default",
            })
            rw.write_json(active_run / "state.json", {
                "run_id": "run-active-sh", "status": "running",
                "worker_pid": os.getpid(), "worker_identity": rw.process_identity(os.getpid()),
            })

            ps = rw.control({
                "protocol_version": rw.PROTOCOL_VERSION,
                "action": "pull_shared",
                "host": {"name": "box", "root": str(root)},
                "workspace": ws_info,
                "shared_paths": ["bundle"],
            })
            self.assertEqual(ps["shared_files"], ["bundle/a.json", "bundle/sub/b.txt"])
            self.assertEqual(ps["staged_files"], ["shared/bundle/a.json", "shared/bundle/sub/b.txt"])
            self.assertEqual(ps["active_runs_warning"], ["run-active-sh"])
            self.assertTrue((Path(ps["stage_dir"]) / "shared" / "bundle" / "sub" / "b.txt").is_file())
            self.assertEqual(
                rw.control({
                    "protocol_version": rw.PROTOCOL_VERSION,
                    "action": "pull_cleanup",
                    "host": {"name": "box", "root": str(root)},
                    "stage_id": ps["stage_id"],
                }),
                {"cleaned": True},
            )

            # Terminal run pull with shared_paths + paths_only=True skips state/log/workdir and stages shared/.
            done_run = root / "runs" / "run-done-sh"
            done_run.mkdir(parents=True)
            rw.write_json(done_run / "request.json", {
                "host": "box", "workdir": str(wdir), "shared_dir": str(sdir),
                "project_id": "demo", "workspace_id": "default", "pull_policy": {"max_file_mib": 10, "exclude": []},
            })
            rw.write_json(done_run / "state.json", {"run_id": "run-done-sh", "status": "completed"})
            (done_run / "run.log").write_text("log\n")
            pr = rw.control({
                "protocol_version": rw.PROTOCOL_VERSION,
                "action": "pull",
                "host": {"name": "box", "root": str(root)},
                "run_id": "run-done-sh",
                "shared_paths": ["bundle/a.json"],
                "paths_only": True,
            })
            self.assertEqual(pr["job_files"], [])
            self.assertEqual(pr["workdir_files"], [])
            self.assertEqual(pr["shared_files"], ["bundle/a.json"])
            self.assertEqual(pr["staged_files"], ["shared/bundle/a.json"])
            self.assertTrue((Path(pr["stage_dir"]) / "shared" / "bundle" / "a.json").is_file())
            rw._remove_pull_stage(root, pr["stage_id"])

    def test_cancel_and_pull_bypass_submit_lock_graceful_cleanup_and_prune_lock_guard(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            root = base / "rr-v2"
            rw.ensure_root_owned(root)
            wdir = root / "projects" / "demo" / "workspaces" / "default"
            wdir.mkdir(parents=True)
            bin_dir = base / "bin"
            for tool in ("bash", "tmux", "rsync"):
                make_exec(bin_dir / tool)
            trusted = rw.build_trusted_host_path(os.environ.get("PATH", ""), [str(bin_dir)])
            host_cfg = {"name": "box", "root": str(root), "path": [str(bin_dir)]}

            done_job = root / "runs" / "run-done-pull"
            (done_job / "artifacts").mkdir(parents=True)
            rw.write_json(done_job / rw.RUN_MARKER, {"schema_version": rw.SCHEMA_VERSION, "run_id": done_job.name})
            rw.write_json(done_job / "request.json", {
                "host": "box", "workdir": str(wdir), "shared_dir": "", "project_id": "demo",
                "workspace_id": "default", "pull_policy": {"max_file_mib": 10, "exclude": []},
            })
            rw.write_json(done_job / "state.json", {"run_id": done_job.name, "status": "completed"})
            (done_job / "run.log").write_text("done\n")
            (done_job / "artifacts" / "out.txt").write_text("result\n")

            dead_job = root / "runs" / "run-dead-cancel"
            (dead_job / "artifacts").mkdir(parents=True)
            rw.write_json(dead_job / rw.RUN_MARKER, {"schema_version": rw.SCHEMA_VERSION, "run_id": dead_job.name})
            rw.write_json(dead_job / "request.json", {
                "host": "box", "workdir": str(wdir), "project_id": "demo",
                "workspace_id": "default", "gpus": [0], "gpu_lock_keys": ["gpu-GPU-0"],
            })
            rw.write_json(dead_job / "state.json", {
                "run_id": dead_job.name, "status": "queued", "waiting_for_lock": True,
                "held_gpu_locks": ["gpu-GPU-0"], "worker_pid": None, "child_pgid": None,
            })

            # Hold global root/submit.lock EXCLUSIVELY: both pull and cancel must still succeed without blocking!
            with rw.open_lock(root / "submit.lock") as slock:
                fcntl.flock(slock, fcntl.LOCK_EX)
                pulled = rw.control({
                    "protocol_version": rw.PROTOCOL_VERSION,
                    "action": "pull",
                    "host": host_cfg,
                    "run_id": done_job.name,
                })
                self.assertEqual(pulled["status"], "completed")
                self.assertIn("artifacts/out.txt", pulled["job_files"])
                rw._remove_pull_stage(root, pulled["stage_id"])

                cancelled_dead = rw.control({
                    "protocol_version": rw.PROTOCOL_VERSION,
                    "action": "cancel",
                    "host": host_cfg,
                    "run_id": dead_job.name,
                    "grace_sec": 0.2,
                })
                self.assertEqual(cancelled_dead["status"], "cancelled")
                self.assertTrue(cancelled_dead["cancellation_requested"])
                self.assertFalse(cancelled_dead["waiting_for_lock"])
                self.assertNotIn("held_gpu_locks", cancelled_dead)

            # Prune --apply must skip a run whose job/launch.lock is held LOCK_SH (simulating active pull).
            with rw.open_lock(done_job / "launch.lock") as jlock:
                fcntl.flock(jlock, fcntl.LOCK_SH)
                pr_busy = rw.prune_runs(root, "box", 0.0, True, trusted)
            self.assertEqual(pr_busy["skipped_by_reason"].get("busy_or_missing"), 1)
            self.assertEqual([r["run_id"] for r in pr_busy["runs"]], [dead_job.name])
            self.assertTrue(done_job.exists())
            self.assertFalse(dead_job.exists())

            pr_clean = rw.prune_runs(root, "box", 0.0, True, trusted)
            self.assertEqual([r["run_id"] for r in pr_clean["runs"]], [done_job.name])
            self.assertFalse(done_job.exists())

            # Graceful cancel honors custom grace_sec for SIGTERM cleanup handlers in a real worker process.
            grace_job = root / "runs" / "run-graceful"
            (grace_job / "artifacts").mkdir(parents=True)
            (grace_job / "worker.py").write_text("# worker copy\n")
            ready_file = base / "grace_ready.txt"
            marker_out = grace_job / "artifacts" / "graceful.txt"
            child_code = (
                "import pathlib, signal, sys, time\n"
                "done = False\n"
                "def h(_s, _f):\n"
                "    global done\n"
                "    time.sleep(0.25)\n"
                f"    pathlib.Path({str(marker_out)!r}).write_text('saved\\n')\n"
                "    done = True\n"
                "    sys.exit(0)\n"
                "signal.signal(signal.SIGTERM, h)\n"
                f"pathlib.Path({str(ready_file)!r}).write_text('ready\\n')\n"
                "while not done: time.sleep(0.05)\n"
            )
            rw.write_json(grace_job / rw.RUN_MARKER, {"schema_version": rw.SCHEMA_VERSION, "run_id": grace_job.name})
            rw.write_json(grace_job / "request.json", {
                "host": "box", "gpu_managed": False, "gpus": [], "gpu_uuids": [], "gpu_lock_keys": [],
                "locks_dir": "", "workdir": str(wdir), "shared_dir": "", "rel_subdir": "",
                "project_id": "demo", "workspace_id": "default", "session": "", "session_key": "",
                "config_env": {}, "invocation_env": {}, "ssh_base_env": {"PATH": trusted},
                "effective_path": trusted, "trusted_path": trusted,
                "argv": [sys.executable, "-c", child_code], "shell": "",
            })
            rw.write_json(grace_job / "state.json", {
                "run_id": grace_job.name, "status": "queued", "waiting_for_lock": False, "submitted_at": rw.now(),
            })
            wproc = subprocess.Popen(
                [sys.executable, "-I", "-B", str(ROOT / "remote_worker.py"), "_worker", str(root), str(grace_job)],
                start_new_session=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            )
            try:
                dl = time.monotonic() + 5.0
                while time.monotonic() < dl:
                    st_g = rw.read_json(grace_job / "state.json")
                    if ready_file.is_file() and st_g.get("status") == "running" and st_g.get("child_pgid"):
                        break
                    time.sleep(0.02)
                self.assertTrue(ready_file.is_file())
                t0 = time.monotonic()
                res = rw.remote_cancel(root, grace_job, trusted, grace_sec=3.0)
                elapsed = time.monotonic() - t0
                wproc.wait(timeout=3)
                self.assertLess(elapsed, 2.5)
                self.assertEqual(marker_out.read_text(), "saved\n")
                self.assertEqual(res["status"], "cancelled")
                self.assertTrue(res["cancellation_requested"])
                self.assertNotIn("cancelling", res)
                self.assertFalse((grace_job / "worker.py").exists())
            finally:
                if wproc.poll() is None:
                    wproc.kill()
                    wproc.wait()

            with self.assertRaisesRegex(ValueError, "between 0 and 60"):
                rw.remote_cancel(root, grace_job, trusted, grace_sec=61.0)

    def test_worker_cleans_up_worker_py_wait_lock_cutoff_artifacts_dir_and_nvml_fast_fail(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            root = base / "rr-v2"
            rw.ensure_root_owned(root)
            wdir = root / "projects" / "demo" / "workspaces" / "default"
            wdir.mkdir(parents=True)
            bin_dir = base / "bin"
            for tool in ("bash", "tmux", "rsync"):
                make_exec(bin_dir / tool)
            trusted = rw.build_trusted_host_path(os.environ.get("PATH", ""), [str(bin_dir)])

            # 1. Completed worker() cleans up job/worker.py while keeping artifacts_dir and state.
            job = root / "runs" / "run-cleanup-1"
            (job / "artifacts").mkdir(parents=True)
            (job / "worker.py").write_text("# large worker copy\n")
            rw.write_json(job / rw.RUN_MARKER, {"schema_version": rw.SCHEMA_VERSION, "run_id": job.name})
            rw.write_json(job / "request.json", {
                "host": "box", "gpu_managed": False, "gpus": [], "gpu_uuids": [], "gpu_lock_keys": [],
                "locks_dir": "", "workdir": str(wdir), "shared_dir": "", "rel_subdir": "",
                "project_id": "demo", "workspace_id": "default", "session": "", "session_key": "",
                "config_env": {}, "invocation_env": {}, "ssh_base_env": {"PATH": trusted},
                "effective_path": trusted, "trusted_path": trusted,
                "argv": [
                    sys.executable, "-c",
                    "import os, pathlib; pathlib.Path(os.environ['REMOTE_RUN_ARTIFACTS']).joinpath('clean.txt').write_text('clean-ok\\n')",
                ],
                "shell": "",
            })
            rw.write_json(job / "state.json", {
                "run_id": job.name, "status": "queued", "waiting_for_lock": False, "submitted_at": rw.now(),
            })
            rw.worker(root, job)
            self.assertFalse((job / "worker.py").exists())
            st = rw.state_of(job, root, trusted)
            self.assertEqual(st["status"], "completed")
            self.assertEqual(st["artifacts_dir"], str(job / "artifacts"))
            self.assertEqual((job / "artifacts" / "clean.txt").read_text(), "clean-ok\n")

            # 2. wait_job_terminal returns early on sustained GPU lock wait when return_on_lock_wait_sec is set.
            locks_dir = root / "locks"
            blocker = root / "runs" / "run-blocker-1"
            blocker.mkdir(parents=True)
            rw.write_json(blocker / "request.json", {
                "host": "box", "workdir": str(wdir), "project_id": "demo", "project_label": "demo-label",
                "git_branch": "main", "gpus": [0], "gpu_lock_keys": ["gpu-GPU-0"], "locks_dir": str(locks_dir),
            })
            rw.write_json(blocker / "state.json", {
                "run_id": blocker.name, "status": "running", "waiting_for_lock": False,
                "started_at": rw.now(), "worker_pid": os.getpid(), "worker_identity": rw.process_identity(os.getpid()),
                "held_gpu_locks": ["gpu-GPU-0"],
            })
            queued = root / "runs" / "run-queued-1"
            queued.mkdir(parents=True)
            rw.write_json(queued / "request.json", {
                "host": "box", "workdir": str(wdir), "project_id": "demo",
                "gpus": [0], "gpu_lock_keys": ["gpu-GPU-0"], "locks_dir": str(locks_dir),
            })
            rw.write_json(queued / "state.json", {
                "run_id": queued.name, "status": "queued", "waiting_for_lock": True,
                "submitted_at": rw.now(), "worker_pid": os.getpid(), "worker_identity": rw.process_identity(os.getpid()),
                "held_gpu_locks": [],
            })
            t0 = time.monotonic()
            q_fast = rw.wait_job_terminal(queued, root, 4.0, trusted, return_on_lock_wait_sec=0.15)
            fast_elapsed = time.monotonic() - t0
            self.assertLess(fast_elapsed, 1.5)
            self.assertEqual(q_fast["status"], "queued")
            self.assertTrue(q_fast["waiting_for_lock"])
            self.assertEqual(q_fast["blocked_by_runs"], [blocker.name])
            self.assertEqual(q_fast["blocked_by_details"][0]["project_label"], "demo-label")

            # 3. Missing managed workspace error explains safe ad-hoc default (<root>/adhoc) without unsafe remote_dir.
            missing_wdir = root / "projects" / "demo" / "workspaces" / "wt-missing"
            with self.assertRaisesRegex(ValueError, "<root>/adhoc.*omit remote_dir"):
                rw.prepare_remote_workspace(
                    root,
                    {"project_id": "demo", "workspace_id": "wt-missing", "managed": True, "workdir": str(missing_wdir)},
                    [],
                    trusted_path=trusted,
                    for_sync=False,
                    create_if_missing=False,
                )

            # 4. NVML driver/library mismatch must NOT perform a futile second nvidia-smi fallback query.
            count_file = base / "nvidia_calls.txt"
            make_exec(
                bin_dir / "nvidia-smi",
                f"#!/bin/sh\necho x >> {count_file}\n"
                "echo 'Failed to initialize NVML: Driver/library version mismatch' >&2\nexit 18\n",
            )
            with self.assertRaisesRegex(RuntimeError, "Failed to initialize NVML"):
                rw.query_nvidia_gpus(trusted, include_metrics=True)
            self.assertEqual(len(count_file.read_text().splitlines()), 1)

            # 5. nvidia-smi TimeoutExpired converts cleanly into gpu_error without crashing doctor or losing resources/active runs.
            with mock.patch.object(rw, "run_cmd", side_effect=subprocess.TimeoutExpired(["nvidia-smi"], 10)) as mcmd:
                doc_to = rw.control({
                    "protocol_version": rw.PROTOCOL_VERSION,
                    "action": "doctor",
                    "host": {"name": "box", "root": str(root), "path": [str(bin_dir)], "gpu": {"devices": [0]}},
                    "path_layers": [{"source": "host", "entry": str(bin_dir), "allow_pending": False}],
                    "check_cmds": [],
                })
            self.assertEqual(doc_to["status"], "checks_failed")
            self.assertEqual(doc_to["gpu_error"], "nvidia-smi timed out after 10s")
            self.assertIsNone(doc_to["gpu"])
            self.assertGreaterEqual(doc_to["resources"]["active_runs"], 1)
            self.assertGreaterEqual(len(doc_to["active_run_details"]), 1)
            self.assertEqual(mcmd.call_count, 1)

    def test_pool_primitives_timeout_oom_lock_order_and_cache(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            root = base / "remote_root"
            bin_dir = base / "bin"
            bin_dir.mkdir(parents=True)
            for tool in ("tmux", "rsync"):
                make_exec(bin_dir / tool)
            real_bash = shutil.which("bash") or "/bin/bash"
            (bin_dir / "bash").symlink_to(real_bash)
            make_exec(
                bin_dir / "nvidia-smi",
                "#!/bin/sh\n"
                "case \"$1\" in\n"
                "  --query-gpu=index,uuid,name,memory.total,memory.used,memory.free,utilization.gpu*)\n"
                "    echo \"0, GPU-0, Fake RTX, 12288 MiB, 100 MiB, 11800 MiB, 0 %\" ;;\n"
                "  *) echo \"0, GPU-0, Fake RTX, 12288 MiB\" ;;\n"
                "esac\n",
            )
            trusted = rw.build_trusted_host_path(os.environ.get("PATH", ""), [str(bin_dir)])

            # 1. Worker cache must NOT create an uninitialized root, then caches/prunes cleanly on ready root.
            rw._maybe_populate_worker_cache(root, "# worker v0")
            self.assertFalse(root.exists())
            rw.ensure_root_owned(root)
            for i in range(4):
                rw._maybe_populate_worker_cache(root, f"# worker body {i}\n")
                time.sleep(0.01)
            cached_files = sorted((root / "cache").glob("worker-*.py"))
            self.assertEqual(len(cached_files), 3)
            self.assertEqual(cached_files[0].stat().st_mode & 0o777, 0o600)

            # 2. _probe_gpu_lock_held + check_paths + starting_runs + lock_free in doctor.
            locks_dir = root / "locks"
            self.assertFalse(rw._probe_gpu_lock_held(locks_dir, "gpu-GPU-0"))
            self.assertFalse(locks_dir.exists())  # strictly read-only

            wdir = root / "projects" / "demo" / "workspaces" / "default"
            sdir = root / "projects" / "demo" / "shared"
            (wdir / "ckpt").mkdir(parents=True)
            (sdir / "data").mkdir(parents=True)
            (sdir / "data" / "train.bin").write_text("x\n")
            (sdir / "empty_dir").mkdir()
            (base / "secret_dir").mkdir()
            (base / "secret_dir" / "ok.txt").write_text("s\n")
            rw.write_json(wdir / rw.WORKSPACE_MARKER, {
                "schema_version": rw.SCHEMA_VERSION, "project_id": "demo", "workspace_id": "default", "managed": True,
            })

            doc_idle = rw.control({
                "protocol_version": rw.PROTOCOL_VERSION,
                "action": "doctor",
                "host": {"name": "box", "root": str(root), "path": [str(bin_dir)], "gpu": {"devices": [0]}},
                "workdir": str(wdir),
                "shared_dir": str(sdir),
                "project_id": "demo",
                "path_layers": [],
                "check_cmds": [],
                "check_paths": [
                    "shared:data",
                    "shared:empty_dir",
                    {"input": "env:SECRET_DATA/ok.txt", "resolved": str(base / "secret_dir" / "ok.txt")},
                    {"input": "env:MISSING_VAR", "error": "env_unset:MISSING_VAR"},
                ],
            })
            self.assertEqual(doc_idle["status"], "checks_failed")
            self.assertEqual(sorted(doc_idle["missing_paths"]), ["env:MISSING_VAR", "shared:empty_dir"])
            self.assertIn("is_wsl2", doc_idle["resources"])
            self.assertEqual(doc_idle["gpu"]["idle_gpu_count"], 1)
            self.assertTrue(doc_idle["gpu"]["gpu_idle"])
            self.assertTrue(doc_idle["gpu"]["observed"][0]["lock_free"])
            self.assertNotIn("secret_dir", json.dumps(doc_idle))

            # Hold external lock from a forked child so flock(LOCK_EX | LOCK_NB) fails cleanly.
            locks_dir.mkdir(parents=True, exist_ok=True)
            ext_lock = locks_dir / "gpu-GPU-0.lock"
            ext_proc = subprocess.Popen([
                sys.executable, "-c",
                f"import fcntl,os,time; fd=os.open({str(ext_lock)!r},os.O_RDWR|os.O_CREAT,0o600); fcntl.flock(fd,fcntl.LOCK_EX); print('locked',flush=True); time.sleep(20)",
            ], stdout=subprocess.PIPE, text=True)
            try:
                self.assertIsNotNone(ext_proc.stdout)
                self.assertEqual(ext_proc.stdout.readline().strip(), "locked")
                self.assertTrue(rw._probe_gpu_lock_held(locks_dir, "gpu-GPU-0"))
                # Concurrent LOCK_SH holder must NOT cause _probe_gpu_lock_held to report busy.
                sh_lock = locks_dir / "gpu-GPU-SH.lock"
                sh_proc = subprocess.Popen([
                    sys.executable, "-c",
                    f"import fcntl,os,time; fd=os.open({str(sh_lock)!r},os.O_RDONLY|os.O_CREAT,0o600); fcntl.flock(fd,fcntl.LOCK_SH); print('sh_locked',flush=True); time.sleep(20)",
                ], stdout=subprocess.PIPE, text=True)
                try:
                    self.assertIsNotNone(sh_proc.stdout)
                    self.assertEqual(sh_proc.stdout.readline().strip(), "sh_locked")
                    self.assertFalse(rw._probe_gpu_lock_held(locks_dir, "gpu-GPU-SH"))
                finally:
                    if sh_proc.stdout is not None:
                        sh_proc.stdout.close()
                    sh_proc.kill()
                    sh_proc.wait(timeout=5)
                doc_ext = rw.control({
                    "protocol_version": rw.PROTOCOL_VERSION,
                    "action": "doctor",
                    "host": {"name": "box", "root": str(root), "path": [str(bin_dir)], "gpu": {"devices": [0]}},
                    "path_layers": [],
                    "check_cmds": [],
                })
                obs0 = doc_ext["gpu"]["observed"][0]
                self.assertTrue(obs0["locked_externally"])
                self.assertFalse(obs0["lock_free"])
                self.assertEqual(doc_ext["gpu"]["idle_gpu_count"], 0)
                self.assertFalse(doc_ext["gpu"]["gpu_idle"])

                # check_gpu_locks sees external busy lock without mutating runs/.
                chk = rw.control({
                    "protocol_version": rw.PROTOCOL_VERSION,
                    "action": "check_gpu_locks",
                    "host": {"name": "box", "root": str(root), "path": [str(bin_dir)], "gpu": {"devices": [0]}},
                    "gpus": [0],
                })
                self.assertTrue(chk["busy"])
                self.assertEqual(chk["busy_gpus"], [0])
                self.assertTrue(chk["locked_externally"])

                # 3. worker(if_busy="fail") fails immediately with status="busy" instead of blocking.
                j_busy = root / "runs" / "run-busy-fail"
                (j_busy / "artifacts").mkdir(parents=True)
                rw.write_json(j_busy / rw.RUN_MARKER, {"schema_version": rw.SCHEMA_VERSION, "run_id": j_busy.name})
                rw.write_json(j_busy / "request.json", {
                    "host": "box", "gpu_managed": True, "gpus": [0], "gpu_uuids": ["GPU-0"],
                    "gpu_lock_keys": ["gpu-GPU-0"], "locks_dir": str(locks_dir), "if_busy": "fail",
                    "workdir": str(wdir), "shared_dir": str(sdir), "rel_subdir": "",
                    "project_id": "demo", "workspace_id": "default", "session": "", "session_key": "",
                    "config_env": {}, "invocation_env": {}, "ssh_base_env": {"PATH": trusted},
                    "effective_path": trusted, "trusted_path": trusted, "argv": ["true"], "shell": "",
                })
                rw.write_json(j_busy / "state.json", {
                    "run_id": j_busy.name, "status": "queued", "waiting_for_lock": False, "submitted_at": rw.now(),
                })
                t0 = time.monotonic()
                rw.worker(root, j_busy)
                self.assertLess(time.monotonic() - t0, 2.0)
                st_busy = rw.state_of(j_busy, root, trusted)
                self.assertEqual(st_busy["status"], "busy")
                self.assertTrue(st_busy["locked_externally"])

                # 4. Lock ordering: queued GPU job in session 's1' MUST NOT block CPU job in same session 's1'!
                j_gpu_sess = root / "runs" / "run-gpu-sess"
                (j_gpu_sess / "artifacts").mkdir(parents=True)
                rw.write_json(j_gpu_sess / rw.RUN_MARKER, {"schema_version": rw.SCHEMA_VERSION, "run_id": j_gpu_sess.name})
                rw.write_json(j_gpu_sess / "request.json", {
                    "host": "box", "gpu_managed": True, "gpus": [0], "gpu_uuids": ["GPU-0"],
                    "gpu_lock_keys": ["gpu-GPU-0"], "locks_dir": str(locks_dir),
                    "workdir": str(wdir), "shared_dir": str(sdir), "rel_subdir": "",
                    "project_id": "demo", "workspace_id": "default", "session": "s1",
                    "session_key": rw.session_key_for(str(wdir), "s1"),
                    "config_env": {}, "invocation_env": {}, "ssh_base_env": {"PATH": trusted},
                    "effective_path": trusted, "trusted_path": trusted, "argv": ["true"], "shell": "",
                })
                rw.write_json(j_gpu_sess / "state.json", {
                    "run_id": j_gpu_sess.name, "status": "queued", "waiting_for_lock": False, "submitted_at": rw.now(),
                })
                gpu_worker_proc = subprocess.Popen(
                    [sys.executable, "-B", rw.__file__, "_worker", str(root), str(j_gpu_sess)],
                    stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                )
                try:
                    # Wait until gpu worker sets waiting_for_lock=True
                    wait_d = time.monotonic() + 5.0
                    while time.monotonic() < wait_d:
                        if rw.read_json(j_gpu_sess / "state.json").get("waiting_for_lock"):
                            break
                        time.sleep(0.05)
                    self.assertTrue(rw.read_json(j_gpu_sess / "state.json").get("waiting_for_lock"))

                    # CPU job using SAME session s1 finishes immediately and gets oom_score_adj >= 500 ONLY while GPU lock is held!
                    j_cpu_sess = root / "runs" / "run-cpu-sess"
                    (j_cpu_sess / "artifacts").mkdir(parents=True)
                    rw.write_json(j_cpu_sess / rw.RUN_MARKER, {"schema_version": rw.SCHEMA_VERSION, "run_id": j_cpu_sess.name})
                    rw.write_json(j_cpu_sess / "request.json", {
                        "host": "box", "gpu_managed": True, "gpus": [], "gpu_uuids": [], "gpu_lock_keys": [],
                        "locks_dir": str(locks_dir), "workdir": str(wdir), "shared_dir": str(sdir), "rel_subdir": "",
                        "project_id": "demo", "workspace_id": "default", "session": "s1",
                        "session_key": rw.session_key_for(str(wdir), "s1"),
                        "config_env": {}, "invocation_env": {}, "ssh_base_env": {"PATH": trusted},
                        "effective_path": trusted, "trusted_path": trusted,
                        "argv": [
                            sys.executable, "-c",
                            "import os; open(os.path.join(os.environ['REMOTE_RUN_ARTIFACTS'], 'oom.txt'), 'w')"
                            ".write(open('/proc/self/oom_score_adj').read().strip())",
                        ],
                        "shell": "",
                    })
                    rw.write_json(j_cpu_sess / "state.json", {
                        "run_id": j_cpu_sess.name, "status": "queued", "waiting_for_lock": False, "submitted_at": rw.now(),
                    })
                    parent_oom_before = int(Path("/proc/self/oom_score_adj").read_text().strip()) if sys.platform.startswith("linux") else 0
                    rw.worker(root, j_cpu_sess)
                    st_cpu = rw.state_of(j_cpu_sess, root, trusted)
                    self.assertEqual(st_cpu["status"], "completed")
                    if sys.platform.startswith("linux"):
                        parent_oom_after = int(Path("/proc/self/oom_score_adj").read_text().strip())
                        child_oom = int((j_cpu_sess / "artifacts" / "oom.txt").read_text().strip())
                        self.assertEqual(parent_oom_after, parent_oom_before)
                        self.assertGreaterEqual(child_oom, 500)
                        if parent_oom_before < 500:
                            self.assertGreater(child_oom, parent_oom_before)
                finally:
                    rw.write_json(j_gpu_sess / "cancel.request", {"requested_at": rw.now()})
                    gpu_worker_proc.terminate()
                    gpu_worker_proc.wait(timeout=5)
            finally:
                if ext_proc.stdout is not None:
                    ext_proc.stdout.close()
                ext_proc.kill()
                ext_proc.wait(timeout=5)

            # 4b. With zero active GPU locks on GPU-managed host, CPU child & GPU child keep baseline oom_score_adj.
            if sys.platform.startswith("linux"):
                parent_oom = int(Path("/proc/self/oom_score_adj").read_text().strip())
                for run_name, lgpus, luuids, lkeys in (
                    ("run-cpu-idle", [], [], []),
                    ("run-gpu-oom", [0], ["GPU-0"], ["gpu-GPU-0"]),
                ):
                    jr = root / "runs" / run_name
                    (jr / "artifacts").mkdir(parents=True)
                    rw.write_json(jr / rw.RUN_MARKER, {"schema_version": rw.SCHEMA_VERSION, "run_id": jr.name})
                    rw.write_json(jr / "request.json", {
                        "host": "box", "gpu_managed": True, "gpus": lgpus, "gpu_uuids": luuids, "gpu_lock_keys": lkeys,
                        "locks_dir": str(locks_dir), "workdir": str(wdir), "shared_dir": str(sdir), "rel_subdir": "",
                        "project_id": "demo", "workspace_id": "default", "session": "", "session_key": "",
                        "config_env": {}, "invocation_env": {}, "ssh_base_env": {"PATH": trusted},
                        "effective_path": trusted, "trusted_path": trusted,
                        "argv": [
                            sys.executable, "-c",
                            "import os; open(os.path.join(os.environ['REMOTE_RUN_ARTIFACTS'], 'oom.txt'), 'w')"
                            ".write(open('/proc/self/oom_score_adj').read().strip())",
                        ],
                        "shell": "",
                    })
                    rw.write_json(jr / "state.json", {
                        "run_id": jr.name, "status": "queued", "waiting_for_lock": False, "submitted_at": rw.now(),
                    })
                    rw.worker(root, jr)
                    self.assertEqual(rw.state_of(jr, root, trusted)["status"], "completed")
                    child_oom = int((jr / "artifacts" / "oom.txt").read_text().strip())
                    self.assertEqual(child_oom, parent_oom)

            # 4c. After acquiring GPU locks, waiting on session_lock MUST clear waiting_for_lock=False.
            sess_wait_dir = root / "sessions"
            rw.private_directory(sess_wait_dir)
            sess_wait_key = rw.session_key_for(str(wdir), "sess-wait")
            sess_wait_lock = sess_wait_dir / f"{sess_wait_key}.lock"
            sess_holder = subprocess.Popen([
                sys.executable, "-c",
                f"import fcntl,os,time; fd=os.open({str(sess_wait_lock)!r},os.O_RDWR|os.O_CREAT,0o600); "
                "fcntl.flock(fd,fcntl.LOCK_EX); print('held',flush=True); time.sleep(20)",
            ], stdout=subprocess.PIPE, text=True)
            j_sess_wait = root / "runs" / "run-gpu-sess-wait"
            (j_sess_wait / "artifacts").mkdir(parents=True)
            rw.write_json(j_sess_wait / rw.RUN_MARKER, {"schema_version": rw.SCHEMA_VERSION, "run_id": j_sess_wait.name})
            rw.write_json(j_sess_wait / "request.json", {
                "host": "box", "gpu_managed": True, "gpus": [0], "gpu_uuids": ["GPU-0"],
                "gpu_lock_keys": ["gpu-GPU-0"], "locks_dir": str(locks_dir),
                "workdir": str(wdir), "shared_dir": str(sdir), "rel_subdir": "",
                "project_id": "demo", "workspace_id": "default", "session": "sess-wait",
                "session_key": sess_wait_key,
                "config_env": {}, "invocation_env": {}, "ssh_base_env": {"PATH": trusted},
                "effective_path": trusted, "trusted_path": trusted, "argv": ["true"], "shell": "",
            })
            rw.write_json(j_sess_wait / "state.json", {
                "run_id": j_sess_wait.name, "status": "queued", "waiting_for_lock": False, "submitted_at": rw.now(),
            })
            sess_worker = None
            try:
                self.assertIsNotNone(sess_holder.stdout)
                self.assertEqual(sess_holder.stdout.readline().strip(), "held")
                sess_worker = subprocess.Popen(
                    [sys.executable, "-B", rw.__file__, "_worker", str(root), str(j_sess_wait)],
                    stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                )
                w_end = time.monotonic() + 5.0
                observed_state = {}
                while time.monotonic() < w_end:
                    observed_state = rw.read_json(j_sess_wait / "state.json")
                    if observed_state.get("held_gpu_locks") == ["gpu-GPU-0"] and not observed_state.get("waiting_for_lock"):
                        break
                    time.sleep(0.05)
                self.assertEqual(observed_state.get("status"), "queued")
                self.assertEqual(observed_state.get("held_gpu_locks"), ["gpu-GPU-0"])
                self.assertFalse(observed_state.get("waiting_for_lock"))
            finally:
                if sess_holder.stdout is not None:
                    sess_holder.stdout.close()
                sess_holder.kill()
                sess_holder.wait(timeout=5)
                if sess_worker is not None:
                    try:
                        sess_worker.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        sess_worker.kill()
                        sess_worker.wait(timeout=5)
            self.assertEqual(rw.state_of(j_sess_wait, root, trusted)["status"], "completed")

            # 5. worker(timeout_sec=...) escalates SIGTERM-ignoring leader + grandchild cleanly (without redundant delay or empty boot_id hang).
            pids_file = base / "timeout_pids.json"
            j_to = root / "runs" / "run-timeout-1"
            (j_to / "artifacts").mkdir(parents=True)
            rw.write_json(j_to / rw.RUN_MARKER, {"schema_version": rw.SCHEMA_VERSION, "run_id": j_to.name})
            rw.write_json(j_to / "request.json", {
                "host": "box", "gpu_managed": True, "gpus": [0], "gpu_uuids": ["GPU-0"],
                "gpu_lock_keys": ["gpu-GPU-0"], "locks_dir": str(locks_dir), "timeout_sec": 0.6,
                "workdir": str(wdir), "shared_dir": str(sdir), "rel_subdir": "",
                "project_id": "demo", "workspace_id": "default", "session": "", "session_key": "",
                "config_env": {}, "invocation_env": {}, "ssh_base_env": {"PATH": trusted},
                "effective_path": trusted, "trusted_path": trusted,
                "argv": [
                    sys.executable, "-c",
                    "import json, os, signal, subprocess, sys, time\n"
                    "signal.signal(signal.SIGTERM, signal.SIG_IGN)\n"
                    "gc = subprocess.Popen([sys.executable, '-c', 'import signal, time; signal.signal(signal.SIGTERM, signal.SIG_IGN); time.sleep(30)'])\n"
                    f"open({str(pids_file)!r}, 'w').write(json.dumps({{'leader': os.getpid(), 'grandchild': gc.pid}}))\n"
                    "time.sleep(30)\n",
                ],
                "shell": "",
            })
            rw.write_json(j_to / "state.json", {
                "run_id": j_to.name, "status": "queued", "waiting_for_lock": False, "submitted_at": rw.now(),
            })
            t_to0 = time.monotonic()
            rw.worker(root, j_to)
            to_elapsed = time.monotonic() - t_to0
            st_to = rw.state_of(j_to, root, trusted)
            self.assertEqual(st_to["status"], "timed_out")
            self.assertEqual(st_to["exit_code"], -signal.SIGKILL)
            self.assertIn("timed out", st_to["error"])
            self.assertLess(to_elapsed, 8.0)
            self.assertFalse(rw._probe_gpu_lock_held(locks_dir, "gpu-GPU-0"))
            pids = json.loads(pids_file.read_text())
            for pname in ("leader", "grandchild"):
                reap_deadline = time.monotonic() + 0.5
                while True:
                    try:
                        os.kill(pids[pname], 0)
                    except ProcessLookupError:
                        break
                    if time.monotonic() >= reap_deadline:
                        self.fail(f"{pname} pid {pids[pname]} still alive after timeout kill")
                    time.sleep(0.02)

            # 5b. Empty boot_identity() must NOT prevent timeout kill; concurrent cancel stops timeout cleanly.
            j_to_nb = root / "runs" / "run-timeout-noboot"
            (j_to_nb / "artifacts").mkdir(parents=True)
            rw.write_json(j_to_nb / rw.RUN_MARKER, {"schema_version": rw.SCHEMA_VERSION, "run_id": j_to_nb.name})
            rw.write_json(j_to_nb / "request.json", {
                "host": "box", "gpu_managed": False, "gpus": [], "gpu_uuids": [], "gpu_lock_keys": [],
                "locks_dir": "", "timeout_sec": 0.2,
                "workdir": str(wdir), "shared_dir": str(sdir), "rel_subdir": "",
                "project_id": "demo", "workspace_id": "default", "session": "", "session_key": "",
                "config_env": {}, "invocation_env": {}, "ssh_base_env": {"PATH": trusted},
                "effective_path": trusted, "trusted_path": trusted,
                "argv": [sys.executable, "-c", "import time; time.sleep(20)"], "shell": "",
            })
            rw.write_json(j_to_nb / "state.json", {
                "run_id": j_to_nb.name, "status": "queued", "waiting_for_lock": False, "submitted_at": rw.now(),
            })
            t_nb0 = time.monotonic()
            with mock.patch.object(rw, "boot_identity", return_value=""):
                rw.worker(root, j_to_nb)
            nb_elapsed = time.monotonic() - t_nb0
            st_nb = rw.state_of(j_to_nb, root, trusted)
            self.assertLess(nb_elapsed, 5.0)
            self.assertEqual(st_nb["status"], "timed_out")
            self.assertLess(st_nb["exit_code"], 0)

            cancel_ready = base / "cancel_ready.flag"
            j_to_cancel = root / "runs" / "run-timeout-cancel"
            (j_to_cancel / "artifacts").mkdir(parents=True)
            rw.write_json(j_to_cancel / rw.RUN_MARKER, {"schema_version": rw.SCHEMA_VERSION, "run_id": j_to_cancel.name})
            rw.write_json(j_to_cancel / "request.json", {
                "host": "box", "gpu_managed": False, "gpus": [], "gpu_uuids": [], "gpu_lock_keys": [],
                "locks_dir": "", "timeout_sec": 0.5,
                "workdir": str(wdir), "shared_dir": str(sdir), "rel_subdir": "",
                "project_id": "demo", "workspace_id": "default", "session": "", "session_key": "",
                "config_env": {}, "invocation_env": {}, "ssh_base_env": {"PATH": trusted},
                "effective_path": trusted, "trusted_path": trusted,
                "argv": [
                    sys.executable, "-c",
                    "import pathlib, signal, sys, time\n"
                    "signal.signal(signal.SIGTERM, lambda *_: (time.sleep(0.6), sys.exit(143)))\n"
                    f"pathlib.Path({str(cancel_ready)!r}).write_text('ready')\n"
                    "time.sleep(20)\n",
                ],
                "shell": "",
            })
            rw.write_json(j_to_cancel / "state.json", {
                "run_id": j_to_cancel.name, "status": "queued", "waiting_for_lock": False, "submitted_at": rw.now(),
            })
            cancel_proc = subprocess.Popen(
                [sys.executable, "-B", rw.__file__, "_worker", str(root), str(j_to_cancel)],
                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            )
            try:
                c_deadline = time.monotonic() + 5.0
                c_state = {}
                while time.monotonic() < c_deadline:
                    c_state = rw.read_json(j_to_cancel / "state.json")
                    if c_state.get("status") == "running" and cancel_ready.exists():
                        break
                    time.sleep(0.02)
                self.assertEqual(c_state.get("status"), "running")
                self.assertTrue(cancel_ready.exists())
                rw.remote_cancel(root, j_to_cancel, trusted, grace_sec=2.0)
                cancel_proc.wait(timeout=5)
            finally:
                if cancel_proc.poll() is None:
                    cancel_proc.kill()
                    cancel_proc.wait(timeout=5)
            self.assertEqual(rw.state_of(j_to_cancel, root, trusted)["status"], "cancelled")

            # 5c. sync_manifest_sha256 persisted by reconcile_synced_manifest and validated/propagated by remote_submit & state_of.
            digest_val = "a" * 64
            rw.reconcile_synced_manifest(root, str(wdir), {}, [], [], sync_manifest_sha256="not-a-sha")
            self.assertNotIn("sync_manifest_sha256", rw._read_workspace_marker(wdir))
            rw.reconcile_synced_manifest(root, str(wdir), {}, [], [], sync_manifest_sha256=digest_val)
            self.assertEqual(rw._read_workspace_marker(wdir)["sync_manifest_sha256"], digest_val)
            j_sub_dig = root / "runs" / "run-submit-digest"
            rec_dig = rw.remote_submit(
                root,
                j_sub_dig,
                {"name": "box", "root": str(root), "path": [str(bin_dir)]},
                {
                    "host": "box", "gpus": [], "path_layers": [], "config_env": {}, "invocation_env": {},
                    "workdir": str(wdir), "shared_dir": str(sdir), "rel_subdir": "",
                    "project_id": "demo", "workspace_id": "default", "session": "", "session_key": "",
                    "argv": ["true"], "shell": "",
                },
                "# worker\n",
                trusted,
                {"PATH": trusted},
            )
            self.assertEqual(rec_dig["sync_manifest_sha256"], digest_val)
            self.assertEqual(rw.state_of(j_sub_dig, root, trusted)["sync_manifest_sha256"], digest_val)
            rw.write_json(j_sub_dig / "request.json", {**rw.read_json(j_sub_dig / "request.json"), "sync_manifest_sha256": "bad-digest"})
            self.assertNotIn("sync_manifest_sha256", rw.state_of(j_sub_dig, root, trusted))

            # 6. Queued startup-grace run beyond 5s (<120s) stays visible in starting_runs via tmux has-session.
            j_boot = root / "runs" / "run-boot-slow"
            (j_boot / "artifacts").mkdir(parents=True)
            rw.write_json(j_boot / "request.json", {
                "host": "box", "gpu_lock_keys": ["gpu-GPU-0"], "locks_dir": str(locks_dir), "gpus": [0],
            })
            rw.write_json(j_boot / "state.json", {
                "run_id": j_boot.name, "status": "queued", "waiting_for_lock": False,
                "submitted_at": (datetime.now(timezone.utc) - timedelta(seconds=15)).isoformat(),
            })
            with mock.patch("subprocess.run", return_value=mock.Mock(returncode=0)):
                scan_boot = rw._scan_live_runs(root, locks_dir, trusted_path=trusted)
            self.assertEqual(scan_boot["starting_by_lock"], {"gpu-GPU-0": [j_boot.name]})

    def test_status_timeout_compact_list_log_filters_and_submit_nosync(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            root = base / "rr-v2"
            rw.ensure_root_owned(root)
            bin_dir = base / "bin"
            for tool in ("bash", "tmux", "rsync"):
                make_exec(bin_dir / tool)
            trusted = rw.build_trusted_host_path(os.environ.get("PATH", ""), [str(bin_dir)])
            wdir = root / "projects" / "demo" / "workspaces" / "default"
            sdir = root / "projects" / "demo" / "shared"
            (sdir / "data").mkdir(parents=True)
            rw.prepare_remote_workspace(
                root,
                {"workdir": str(wdir), "shared_dir": str(sdir), "project_id": "demo", "workspace_id": "default", "managed": True},
                ["data"],
                trusted_path=trusted,
                for_sync=True,
            )
            digest_val = "b" * 64
            rw.reconcile_synced_manifest(root, str(wdir), {}, [], [], sync_manifest_sha256=digest_val)

            # 1. remote_submit(require_workdir=True) validates shared_dirs mounts & reports active_runs_warning.
            j_live = root / "runs" / "run-live-1"
            (j_live / "artifacts").mkdir(parents=True)
            rw.write_json(j_live / rw.RUN_MARKER, {"schema_version": rw.SCHEMA_VERSION, "run_id": j_live.name})
            rw.write_json(j_live / "request.json", {
                "host": "box", "workdir": str(wdir), "project_id": "demo", "workspace_id": "default",
                "gpus": [], "timeout_sec": 3600.0, "sync_manifest_sha256": digest_val,
            })
            rw.write_json(j_live / "state.json", {
                "run_id": j_live.name, "status": "running", "submitted_at": rw.now(),
                "started_at": rw.now(), "worker_pid": os.getpid(), "worker_identity": rw.process_identity(os.getpid()),
                "child_pgid": os.getpid(), "child_identity": rw.process_identity(os.getpid()),
            })
            st_live = rw.state_of(j_live, root, trusted)
            self.assertEqual(st_live["timeout_sec"], 3600.0)

            base_req = {
                "host": "box", "gpus": [], "path_layers": [], "config_env": {}, "invocation_env": {},
                "workdir": str(wdir), "shared_dir": str(sdir), "rel_subdir": "",
                "require_workdir": True, "project_id": "demo", "workspace_id": "default",
                "session": "", "session_key": "", "argv": ["true"], "shell": "", "timeout_sec": 90.0,
            }
            with self.assertRaisesRegex(ValueError, "is not mounted"):
                rw.remote_submit(
                    root, root / "runs" / "run-bad-share",
                    {"name": "box", "root": str(root), "path": [str(bin_dir)]},
                    base_req, "# worker\n", trusted, {"PATH": trusted}, shared_dirs=["missing_share"],
                )
            rec_ok = rw.remote_submit(
                root, root / "runs" / "run-ok-share",
                {"name": "box", "root": str(root), "path": [str(bin_dir)]},
                base_req, "# worker\n", trusted, {"PATH": trusted}, shared_dirs=["data"],
            )
            self.assertEqual(rec_ok["timeout_sec"], 90.0)
            self.assertEqual(rec_ok["sync_manifest_sha256"], digest_val)
            self.assertEqual(rec_ok["active_runs_warning"], [j_live.name])

            # 2. action="list" returns compact summary rows without internal plumbing fields.
            listed = rw.control({
                "protocol_version": rw.PROTOCOL_VERSION,
                "action": "list",
                "host": {"name": "box", "root": str(root), "path": [str(bin_dir)]},
                "limit": 10,
            })
            row_live = next(r for r in listed["runs"] if r["run_id"] == j_live.name)
            self.assertEqual(row_live["timeout_sec"], 3600.0)
            self.assertEqual(row_live["sync_manifest_sha256"], digest_val)
            for dropped in ("worker_identity", "child_identity", "artifacts_dir", "shared_dir", "gpu_uuids", "tmux_session", "workdir", "cwd"):
                self.assertNotIn(dropped, row_live)

            # 3. read_log_slice aligns multi-line tails to full lines and supports bounded log_grep/log_exclude.
            log = base / "noisy.log"
            lines = ["step=001 loss=1.0\n"] + [f"UserWarning: noisy spam line {i:03d}\n" for i in range(150)] + [
                "step=002 loss=0.5\n",
                "UserWarning: more spam\n",
                "step=003 loss=0.2\n",
            ]
            log.write_text("".join(lines), encoding="utf-8")

            aligned = rw.read_log_slice(log, offset=None, tail_bytes=80)
            self.assertTrue(aligned["text"].startswith(("UserWarning:", "step=")))
            self.assertTrue(aligned["truncated"])

            filtered = rw.read_log_slice(log, tail_bytes=256, log_exclude="UserWarning")
            self.assertTrue(filtered["filtered"])
            self.assertEqual(filtered["matched_lines"], 3)
            self.assertNotIn("UserWarning", filtered["text"])
            self.assertIn("step=001", filtered["text"])
            self.assertIn("step=003", filtered["text"])

            grepped = rw.read_log_slice(log, tail_bytes=32, log_grep=r"step=00[23]", log_exclude="UserWarning")
            self.assertTrue(grepped["filtered"])
            self.assertEqual(grepped["matched_lines"], 2)
            self.assertTrue(grepped["truncated"])
            self.assertEqual(grepped["text"], "step=003 loss=0.2")

            with self.assertRaisesRegex(ValueError, "Invalid log_grep regex"):
                rw.read_log_slice(log, log_grep="[unclosed")
            with self.assertRaisesRegex(ValueError, "cannot be combined with offset"):
                rw.read_log_slice(log, offset=0, log_grep="step")
            with self.assertRaisesRegex(ValueError, "cannot be combined with raw_log"):
                rw.read_log_slice(log, raw_log=True, log_exclude="UserWarning")


if __name__ == "__main__":
    unittest.main()
