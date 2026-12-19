"""CLI, Skill contract, and standalone-worker end-to-end tests for remote-run v2."""
from __future__ import annotations

import importlib.metadata
import importlib.util
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
import tomllib
import time
import types
import unittest
import zipfile

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import remote_run as rr_cli
from remote_run_local import service as svc
from tests._helpers import CLI_PY, NVIDIA_SMI_STUB, ROOT, git, install_fake_ssh_tmux, make_e2e_env, make_exec


def _e2e_fixture(t: Path, *, multi_host: bool = False, with_gpu: bool = False) -> types.SimpleNamespace:
    xdg = t / "xdg"
    fake_bin = t / "fake_bin"
    root_a = t / "root_a"
    root_b = t / "root_b"
    repo = t / "demo_repo"
    install_fake_ssh_tmux(fake_bin, t / "remote_cwd", t / "tmux_pids")
    if with_gpu:
        make_exec(fake_bin / "nvidia-smi", NVIDIA_SMI_STUB)
    cfg_file = xdg / "remote-run" / "hosts.toml"
    cfg_file.parent.mkdir(parents=True)
    custom_cfg = t / "custom_hosts.toml"
    if multi_host:
        hosts_text = (
            f'schema_version = 2\ndefault_host = "host_a"\n'
            f'[hosts.host_a]\nssh = "sim-a"\nroot = "{root_a}"\npath = ["{fake_bin}"]\n'
            + ('[hosts.host_a.gpu]\ndevices = [0]\n' if with_gpu else '')
            + f'[hosts.host_b]\nssh = "sim-b"\nroot = "{root_b}"\npath = ["{fake_bin}"]\n'
        )
        if with_gpu:
            cfg_file.write_text('schema_version = 2\n[hosts.other]\nssh = "bad-ssh"\n')
            custom_cfg.write_text(hosts_text)
        else:
            cfg_file.write_text(hosts_text)
    else:
        cfg_file.write_text(
            f'schema_version = 2\ndefault_host = "local-sim"\n'
            f'[hosts.local-sim]\nssh = "sim-host"\nroot = "{root_a}"\npath = ["{fake_bin}"]\n'
        )

    repo.mkdir()
    git(repo, "init", "-q", "-b", "main")
    (repo / ".gitignore").write_text("local_ignored.bin\nbundle/\n")
    (repo / ".remote-run.toml").write_text(
        'schema_version = 2\nproject = "e2e-demo"\npath = ["scripts"]\n'
        '[env]\nDEMO_MODE = "e2e"\n'
        '[workspace]\nshared = ["shared-cache"]\n'
        '[sync]\npreserve = ["build"]\nmax_untracked_mib = 16\n'
        '[pull]\nmax_file_mib = 5\nexclude = ["**/*.trace"]\n'
    )
    (repo / "results").mkdir()
    (repo / "results" / "input.txt").write_text("tracked-result-input\n")
    (repo / "app.txt").write_text("v1\n")
    make_exec(
        repo / "scripts" / "run_demo",
        "#!/bin/sh\nset -eu\necho \"mode=$DEMO_MODE msg=$1\"\ncat results/input.txt\n"
        "echo 'keep' > \"$REMOTE_RUN_ARTIFACTS/report.txt\"\n"
        "echo 'skip' > \"$REMOTE_RUN_ARTIFACTS/debug.trace\"\n"
        "echo 'shared-val' > shared-cache/item.txt\n",
    )
    git(repo, "add", ".gitignore", ".remote-run.toml", "results/input.txt", "app.txt", "scripts/run_demo")
    git(repo, "-c", "user.name=T", "-c", "user.email=t@t", "commit", "-qm", "init")
    if multi_host and not with_gpu:
        (repo / "local_ignored.bin").write_bytes(b"payload-v1\n")
        bundle = repo / "bundle"
        (bundle / "sub").mkdir(parents=True)
        (bundle / "sub" / "deep.txt").write_text("deep-data\n")
        make_exec(bundle / "tool.sh", "#!/bin/sh\necho tool-ok\n")
        (bundle / ".env.local").write_text("SECRET=must_not_upload\n")

    return types.SimpleNamespace(
        t=t, xdg=xdg, fake_bin=fake_bin, root_a=root_a, root_b=root_b, repo=repo,
        custom_cfg=custom_cfg, env=make_e2e_env(t, fake_bin, xdg), cli=CLI_PY,
    )


def _run_json(cmd: list[str], *, env: dict[str, str], cwd: Path | None = None) -> dict:
    proc = subprocess.run(cmd, cwd=cwd, env=env, capture_output=True, text=True, check=True)
    return json.loads(proc.stdout)


class CliAndE2ETests(unittest.TestCase):
    def test_bin_launcher_global_flags_and_contract_budget(self):
        self.assertFalse((ROOT / "remote_run_mcp.py").exists())
        self.assertFalse((ROOT / "bin" / "remote-run-mcp").exists())
        self.assertFalse(hasattr(svc, "dispatch_operation"))
        self.assertFalse(hasattr(svc, "OPERATIONS"))
        self.assertFalse(hasattr(rr_cli, "_run_service_rpc"))

        with tempfile.TemporaryDirectory() as tmp:
            t = Path(tmp)
            xdg = t / "xdg"
            cfg_file = xdg / "remote-run" / "hosts.toml"
            cfg_file.parent.mkdir(parents=True)
            cfg_file.write_text('schema_version = 2\ndefault_host = "b"\n[hosts.b]\nssh = "s"\n')
            fake_ssh_bin = t / "fake_ssh_bin"
            make_exec(fake_ssh_bin / "ssh", "#!/bin/sh\necho 'ssh: mock unreachable' >&2\nexit 255\n")
            env = make_e2e_env(t, fake_ssh_bin, xdg)

            # Verify real bin/remote-run bash symlink entrypoint once.
            cli_link = t / "remote-run-link"
            cli_link.symlink_to(ROOT / "bin" / "remote-run")
            ver = subprocess.run([str(cli_link), "--version"], env=env, capture_output=True, text=True, check=True)
            self.assertIn("2.0.0", ver.stdout)
            hosts = _run_json([str(cli_link), "hosts"], env=env)
            self.assertEqual((hosts["default_host"], hosts["hosts"]["b"]["gpu"]), ("b", None))

            doc_err = subprocess.run([str(cli_link), "doctor", "--all", "--no-project"], env=env, capture_output=True, text=True)
            self.assertEqual(doc_err.returncode, 2)
            self.assertEqual(json.loads(doc_err.stdout)["hosts"][0]["status"], "unreachable")
            sh_err = subprocess.run([str(cli_link), "shell", "--host", "b", "--json", "echo hi"], env=env, capture_output=True, text=True)
            self.assertEqual((sh_err.returncode, json.loads(sh_err.stdout)["status"]), (1, "transport_error"))

            # Removed _service_rpc, global --host/--repo guards, and CLI validation errors.
            bad_rpc = subprocess.run([*CLI_PY, "_service_rpc"], env=env, capture_output=True, text=True)
            self.assertNotEqual(bad_rpc.returncode, 0)
            for argv, expected in (
                (["--host", "b", "hosts"], "--host is not supported"),
                (["--repo", str(t), "hosts"], "--repo is not supported"),
                (["status", "--print-log"], "--print-log requires a RUN_ID"),
                (["exec", "--repo", str(t), "--shell", "echo hi", "--", "echo", "hi"], "never both"),
                (["exec", "--repo", str(t), "--no-sync"], "Provide either argv"),
                (["exec", "--repo", str(t), "--gpus", "abc", "--", "true"], "Invalid GPU index"),
                (["exec", "--repo", str(t), "--gpus", " ", "--", "true"], "--gpus"),
                (["bind", "--repo", str(t), "--gpus", "bad"], "--gpus"),
                (["exec", "--repo", str(t), "--wait", "-1", "--", "true"], "non-negative"),
                (["exec", "--repo", str(t), "--timeout", "0", "--", "true"], "positive"),
                (["cancel", "rr-c1", "--grace-sec", "61"], "between 0 and 60"),
            ):
                bad = subprocess.run([*CLI_PY, *argv], env=env, capture_output=True, text=True)
                self.assertEqual(bad.returncode, 1, (argv, bad.stdout, bad.stderr))
                self.assertIn(expected, bad.stderr)

            bad_sh = subprocess.run([*CLI_PY, "shell", "--json"], env=env, input="", capture_output=True, text=True)
            self.assertEqual(bad_sh.returncode, 1)
            self.assertEqual(json.loads(bad_sh.stdout)["status"], "invalid_request")

        # Skill budget, zero stale MCP tokens, and zero broken relative links across docs & skills.
        skill_md = ROOT / "skills" / "remote-run" / "SKILL.md"
        self.assertLessEqual(skill_md.stat().st_size, 8000)
        stale_tokens = (
            "remote-run-mcp", "remote_run_mcp", "structuredContent", "isError", "mcp_servers",
            "remote_host_upsert", "remote_host_probe", "remote_doctor", "remote_exec",
            "remote_shell", "remote_hosts", "remote_bind", "remote_unbind", "remote_config",
            "remote_sync", "remote_push", "remote_status", "remote_cancel", "remote_pull",
            "remote_session", "remote_prune",
        )
        doc_paths = [
            ROOT / "README.md", ROOT / "README.zh-CN.md", ROOT / "docs" / "usage.md",
            ROOT / "CONSTRAINTS.md", ROOT / "AGENTS.md", skill_md,
            ROOT / "skills" / "remote-run" / "references" / "onboarding.md",
            ROOT / "skills" / "remote-run" / "references" / "schema-and-setup.md",
        ]
        link_re = re.compile(r"!?\[[^\]]*\]\(([^)]+)\)")
        for path in doc_paths:
            text = path.read_text(encoding="utf-8")
            for token in stale_tokens:
                self.assertNotIn(token, text, f"stale MCP token {token!r} in {path}")
            for raw_target in link_re.findall(text):
                if raw_target.startswith(("http://", "https://", "#")):
                    continue
                rel = raw_target.split("#", 1)[0]
                if rel:
                    self.assertTrue((path.parent / rel).exists(), f"broken link {raw_target!r} in {path}")

    def test_e2e_cold_start_exec_pull_force_symlink_and_prune(self):
        with tempfile.TemporaryDirectory() as tmp:
            fx = _e2e_fixture(Path(tmp))
            t, cli, env, repo, root = fx.t, fx.cli, fx.env, fx.repo, fx.root_a

            pr_host = _run_json([*cli, "host", "probe", "sim-host", "--root", str(root), "--path", str(fx.fake_bin)], env=env)
            self.assertEqual(pr_host["root_state"], "pending")
            self.assertFalse(root.exists())
            self.assertIn("os", pr_host["system"])

            up_host = _run_json([*cli, "host", "upsert", "local-sim", "--note", "Local simulated host"], env=env)
            self.assertEqual(up_host["note"], "Local simulated host")

            doc = _run_json([*cli, "doctor", "--repo", str(repo), "--check-cmd", "sh"], env=env)
            self.assertEqual((doc["status"], doc["root_state"]), ("ready", "pending"))
            self.assertFalse(root.exists())

            ex = _run_json([*cli, "exec", "--repo", str(repo), "--wait", "15", "--", "run_demo", "hello world"], env=env)
            run_id = ex["run_id"]
            self.assertEqual((ex["status"], ex["exit_code"]), ("completed", 0))
            self.assertIn("mode=e2e msg=hello world", ex["log"]["text"])
            self.assertIn("tracked-result-input", ex["log"]["text"])
            self.assertEqual(ex["artifacts_dir"], str(root / "runs" / run_id / "artifacts"))
            self.assertFalse((root / "runs" / run_id / "worker.py").exists())

            ca_done = _run_json([*cli, "cancel", run_id, "--grace-sec", "2"], env=env)
            self.assertEqual(ca_done["status"], "completed")
            st_missing = subprocess.run([*cli, "status", "rr-does-not-exist", "--until-done", "--retry-window", "120"], env=env, capture_output=True, text=True)
            self.assertEqual(st_missing.returncode, 1)
            self.assertIn("No such run", st_missing.stderr)

            # Atomic pull + RENAME_NOREPLACE + --force preserving preexisting & mode + symlink refusal.
            pull_dest = t / "pulled_out"
            pulled = _run_json([*cli, "pull", run_id, str(pull_dest), "--path", "shared-cache/item.txt"], env=env)
            self.assertEqual(pulled["status"], "completed")
            self.assertTrue((pull_dest / "artifacts" / "report.txt").is_file())
            self.assertFalse((pull_dest / "artifacts" / "debug.trace").exists())
            self.assertEqual((pull_dest / "workspace" / "shared-cache" / "item.txt").read_text().strip(), "shared-val")
            stages_dir = root / "pull-stages"
            self.assertEqual(list(stages_dir.iterdir()) if stages_dir.is_dir() else [], [])

            empty_dest = t / "already_exists_empty"
            empty_dest.mkdir()
            refused = subprocess.run([*cli, "pull", run_id, str(empty_dest)], env=env, capture_output=True, text=True)
            self.assertEqual(refused.returncode, 1)
            self.assertIn("already exists", refused.stderr)

            (empty_dest / "preexisting.txt").write_text("keep-me\n")
            empty_dest.chmod(0o755)
            _run_json([*cli, "pull", run_id, str(empty_dest), "--force"], env=env)
            self.assertEqual((empty_dest / "preexisting.txt").read_text(), "keep-me\n")
            self.assertEqual(empty_dest.stat().st_mode & 0o777, 0o755)
            self.assertTrue((empty_dest / "artifacts" / "report.txt").is_file())

            outside_target = t / "outside_dir"
            outside_target.mkdir()
            sym_dest = t / "dest_with_sym"
            sym_dest.mkdir()
            (sym_dest / "artifacts").symlink_to(outside_target)
            sym_refused = subprocess.run([*cli, "pull", run_id, str(sym_dest), "--force"], env=env, capture_output=True, text=True)
            self.assertEqual(sym_refused.returncode, 1)
            self.assertIn("existing symlink", sym_refused.stderr)
            self.assertEqual(list(outside_target.iterdir()), [])

            pr = _run_json([*cli, "prune", "--days", "0"], env=env)
            self.assertEqual((pr["runs_count"], pr["skipped_unmanaged_count"]), (1, 0))

    def test_e2e_multi_host_sync_push_shared_pull_and_manifest_sha(self):
        with tempfile.TemporaryDirectory() as tmp:
            fx = _e2e_fixture(Path(tmp), multi_host=True)
            t, cli, env, repo, root_a = fx.t, fx.cli, fx.env, fx.repo, fx.root_a

            # Cross-host sync_manifest_sha256 parity + dirty tracking.
            (repo / "dirty.txt").write_text("dirty-a")
            r_a = _run_json([*cli, "exec", "--repo", str(repo), "--host", "host_a", "--", "true"], env=env)
            r_b = _run_json([*cli, "exec", "--repo", str(repo), "--host", "host_b", "--", "true"], env=env)
            sha1 = r_a["sync_manifest_sha256"]
            self.assertEqual((len(sha1), r_b["sync_manifest_sha256"]), (64, sha1))
            r_nosync = _run_json([*cli, "exec", "--repo", str(repo), "--host", "host_a", "--no-sync", "--", "true"], env=env)
            self.assertEqual(r_nosync["sync_manifest_sha256"], sha1)
            (repo / "dirty.txt").write_text("dirty-b")
            r_edited = _run_json([*cli, "exec", "--repo", str(repo), "--host", "host_a", "--", "true"], env=env)
            self.assertNotEqual(r_edited["sync_manifest_sha256"], sha1)

            # Push gitignored file & dir (skips .env.local), idempotency, conflict & --overwrite.
            p1 = _run_json([*cli, "push", "--repo", str(repo), "--host", "host_a", "local_ignored.bin", "renamed/data.bin"], cwd=repo, env=env)
            self.assertEqual(p1["files_uploaded"], 1)
            p2 = _run_json([*cli, "push", "--repo", str(repo), "--host", "host_a", "bundle", "bundle_out"], cwd=repo, env=env)
            self.assertEqual(p2["files_uploaded"], 2)
            self.assertIn(".env.local", p2["skipped_excluded"])
            shared_a = root_a / "projects" / "e2e-demo" / "shared"
            self.assertFalse((shared_a / "bundle_out" / ".env.local").exists())
            self.assertNotEqual((shared_a / "bundle_out" / "tool.sh").stat().st_mode & 0o111, 0)

            p2_again = _run_json([*cli, "push", "--repo", str(repo), "--host", "host_a", "bundle", "bundle_out"], cwd=repo, env=env)
            self.assertEqual(p2_again["files_uploaded"], 0)
            self.assertEqual(sorted(p2_again["skipped_unchanged"]), ["bundle_out/sub/deep.txt", "bundle_out/tool.sh"])

            (repo / "local_ignored.bin").write_bytes(b"payload-v2\n")
            conflict = subprocess.run([*cli, "push", "--repo", str(repo), "--host", "host_a", "local_ignored.bin", "renamed/data.bin"], cwd=repo, env=env, capture_output=True, text=True)
            self.assertEqual(conflict.returncode, 1)
            self.assertIn("already contains different", conflict.stderr)
            self.assertEqual(_run_json([*cli, "push", "--repo", str(repo), "--host", "host_a", "--overwrite", "local_ignored.bin", "renamed/data.bin"], cwd=repo, env=env)["files_uploaded"], 1)

            # Managed exec sees $REMOTE_RUN_SHARED; ad-hoc omits it; doctor --all --check-path sees shared file.
            ex_proj = _run_json([
                *cli, "exec", "--repo", str(repo), "--host", "host_a", "--no-sync", "--wait", "15",
                "--shell", 'cat "$REMOTE_RUN_SHARED/renamed/data.bin" && cat "$REMOTE_RUN_SHARED/bundle_out/sub/deep.txt"',
            ], env=env)
            self.assertIn("payload-v2", ex_proj["log"]["text"])
            self.assertIn("deep-data", ex_proj["log"]["text"])
            ex_adhoc = _run_json([*cli, "exec", "--host", "host_a", "--no-project", "--no-sync", "--wait", "15", "--shell", 'test -z "${REMOTE_RUN_SHARED:-}" && echo NO_SHARED'], env=env)
            self.assertIn("NO_SHARED", ex_adhoc["log"]["text"])
            doc_pool = _run_json([*cli, "doctor", "--repo", str(repo), "--all", "--check-path", "shared:renamed/data.bin"], env=env)
            self.assertTrue(next(h for h in doc_pool["hosts"] if h["host"] == "host_a")["path_checks"][0]["ok"])

            # Direct shared pull (no run_id) + run-scoped --shared-path --paths-only.
            dest_shared = t / "pulled_shared_direct"
            ps_direct = _run_json([*cli, "pull", str(dest_shared), "--repo", str(repo), "--host", "host_a", "--shared-path", "renamed/data.bin", "--shared-path", "bundle_out"], env=env)
            self.assertEqual(ps_direct["shared_destination"], str(dest_shared / "shared"))
            self.assertEqual(sorted(ps_direct["shared_files"]), ["bundle_out/sub/deep.txt", "bundle_out/tool.sh", "renamed/data.bin"])
            self.assertEqual((dest_shared / "shared" / "renamed" / "data.bin").read_bytes(), b"payload-v2\n")
            self.assertEqual((dest_shared / "shared" / "bundle_out" / "sub" / "deep.txt").read_text(), "deep-data\n")
            self.assertNotEqual((dest_shared / "shared" / "bundle_out" / "tool.sh").stat().st_mode & 0o111, 0)
            self.assertFalse((dest_shared / "shared" / "bundle_out" / ".env.local").exists())
            self.assertEqual(list((root_a / "pull-stages").iterdir()) if (root_a / "pull-stages").is_dir() else [], [])

            dest_run_sh = t / "pulled_run_shared_only"
            ps_run = _run_json([*cli, "pull", ex_proj["run_id"], str(dest_run_sh), "--host", "host_a", "--shared-path", "renamed/data.bin", "--paths-only"], env=env)
            self.assertEqual((ps_run["shared_files"], ps_run["shared_destination"]), (["renamed/data.bin"], str(dest_run_sh / "shared")))
            self.assertEqual((dest_run_sh / "shared" / "renamed" / "data.bin").read_bytes(), b"payload-v2\n")
            self.assertFalse((dest_run_sh / "state.json").exists())
            self.assertFalse((dest_run_sh / "run.log").exists())

    def test_e2e_run_index_log_filters_until_done_sigterm_and_hostless_pull(self):
        with tempfile.TemporaryDirectory() as tmp:
            fx = _e2e_fixture(Path(tmp), multi_host=True)
            t, cli, env, repo, root_b = fx.t, fx.cli, fx.env, fx.repo, fx.root_b
            for h in ("host_a", "host_b"):
                _run_json([*cli, "sync", "--host", h, "--repo", str(repo)], env=env)

            to_proc = subprocess.run(
                [*cli, "exec", "--repo", str(repo), "--host", "host_b", "--no-sync", "--timeout", "0.2", "--wait", "5", "--shell", "sleep 20"],
                env=env, capture_output=True, text=True,
            )
            self.assertEqual(to_proc.returncode, 2)
            to_res = json.loads(to_proc.stdout)
            self.assertEqual(to_res["status"], "timed_out")

            st_inferred = _run_json([*cli, "status", to_res["run_id"]], env=env)
            self.assertEqual((st_inferred["host"], st_inferred["status"], st_inferred["timeout_sec"]), ("host_b", "timed_out", 0.2))
            self.assertEqual(_run_json([*cli, "--host", "host_b", "--repo", str(repo), "status", to_res["run_id"]], env=env)["run_id"], to_res["run_id"])

            noisy_ex = _run_json([
                *cli, "exec", "--repo", str(repo), "--host", "host_a", "--no-sync", "--wait", "5", "--shell",
                "echo 'step=1 ok'; for i in $(seq 1 40); do echo \"UserWarning: spam $i\"; done; echo 'step=2 done'",
            ], env=env)
            st_filt = _run_json([*cli, "status", noisy_ex["run_id"], "--host", "host_a", "--exclude", "UserWarning", "--grep", "step="], env=env)
            self.assertEqual((st_filt["log"]["filtered"], st_filt["log"]["matched_lines"]), (True, 2))
            self.assertNotIn("UserWarning", st_filt["log"]["text"])
            self.assertIn("step=2 done", st_filt["log"]["text"])

            to_row = next(r for r in _run_json([*cli, "status", "--host", "host_b", "--limit", "5"], env=env)["runs"] if r["run_id"] == to_res["run_id"])
            self.assertEqual(to_row["timeout_sec"], 0.2)
            self.assertNotIn("worker_identity", to_row)
            self.assertNotIn("artifacts_dir", to_row)

            long_ex = _run_json([*cli, "exec", "--repo", str(repo), "--host", "host_a", "--no-sync", "--wait", "0", "--shell", "sleep 20"], env=env)
            try:
                watch_p = subprocess.Popen([*cli, "--host", "host_a", "status", long_ex["run_id"], "--until-done"], env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
                try:
                    time.sleep(0.5)
                    t_sig = time.monotonic()
                    watch_p.terminate()
                    watch_p.wait(timeout=3.0)
                    self.assertLess(time.monotonic() - t_sig, 2.5)
                    self.assertEqual(watch_p.returncode, 143)
                finally:
                    if watch_p.poll() is None:
                        watch_p.kill()
                        watch_p.wait(timeout=3.0)
                    if watch_p.stdout:
                        watch_p.stdout.close()
                    if watch_p.stderr:
                        watch_p.stderr.close()
            finally:
                _run_json([*cli, "cancel", long_ex["run_id"], "--host", "host_a"], env=env)

            self.assertTrue(any((root_b / "cache").glob("worker-*.py")))
            dest_hostless = t / "pulled_hostless"
            pulled_hl = _run_json([*cli, "pull", to_res["run_id"], str(dest_hostless)], env=env)
            self.assertEqual(pulled_hl["run_id"], to_res["run_id"])
            self.assertTrue(pulled_hl["workdir"].startswith(str(root_b)))
            self.assertEqual(json.loads((dest_hostless / "state.json").read_text())["status"], "timed_out")
            self.assertTrue((dest_hostless / "run.log").is_file())

    def test_e2e_doctor_all_env_secrecy_and_gpu_if_busy_fail(self):
        with tempfile.TemporaryDirectory() as tmp:
            fx = _e2e_fixture(Path(tmp), multi_host=True, with_gpu=True)
            t, cli, env, repo, custom_cfg, root_a = fx.t, fx.cli, fx.env, fx.repo, fx.custom_cfg, fx.root_a
            cfg_cli = [*cli, "--config", str(custom_cfg)]
            for h in ("host_a", "host_b"):
                _run_json([*cfg_cli, "sync", "--repo", str(repo), "--host", h], env=env)

            secret_dir = t / "very_secret_data_root"
            (secret_dir / "v1").mkdir(parents=True)
            (secret_dir / "v1" / "sample.bin").write_bytes(b"ok")
            _run_json([*cfg_cli, "bind", "--repo", str(repo), "--scope", "repo", "--host", "host_a", "--gpus", "0", "--env", f"DATA_SECRET={secret_dir}"], env=env)

            doc_env = subprocess.run([*cfg_cli, "doctor", "--repo", str(repo), "--all", "--check-path", "env:DATA_SECRET/v1"], env=env, capture_output=True, text=True)
            self.assertEqual(doc_env.returncode, 0)
            self.assertNotIn(str(secret_dir), doc_env.stdout)
            hosts_map = {h["host"]: h for h in json.loads(doc_env.stdout)["hosts"]}
            self.assertEqual((hosts_map["host_a"]["status"], hosts_map["host_b"]["status"]), ("ready", "checks_failed"))
            self.assertTrue(hosts_map["host_a"]["path_checks"][0]["ok"])
            self.assertEqual(hosts_map["host_b"]["path_checks"][0]["reason"], "env_unset:DATA_SECRET")

            doc_none = subprocess.run([*cfg_cli, "doctor", "--repo", str(repo), "--all", "--check-path", "env:TOTALLY_MISSING"], env=env, capture_output=True, text=True)
            self.assertEqual(doc_none.returncode, 2)

            gpu_live = _run_json([*cfg_cli, "exec", "--repo", str(repo), "--host", "host_a", "--gpus", "0", "--no-sync", "--wait", "0", "--", "sleep", "15"], env=env)
            live_rid = gpu_live["run_id"]
            try:
                deadline = time.monotonic() + 5.0
                st_live = {}
                while time.monotonic() < deadline:
                    st_live = _run_json([*cfg_cli, "status", live_rid, "--host", "host_a"], env=env)
                    if st_live.get("status") == "running":
                        break
                    time.sleep(0.05)
                self.assertEqual(st_live.get("status"), "running")
                (repo / "app.txt").write_text("MUST_NOT_SYNC_WHEN_BUSY\n")

                busy_ws = subprocess.run([*cfg_cli, "exec", "--repo", str(repo), "--host", "host_a", "--no-gpu", "--if-busy", "fail", "--", "true"], env=env, capture_output=True, text=True)
                self.assertEqual(busy_ws.returncode, 2)
                bws = json.loads(busy_ws.stdout)
                self.assertEqual((bws["status"], bws["reason"]), ("busy", "workspace_active"))
                self.assertIn(live_rid, bws.get("active_workdir_runs", []))

                busy_gpu = subprocess.run([*cfg_cli, "exec", "--repo", str(repo), "--workspace", "ws2", "--host", "host_a", "--gpus", "0", "--if-busy", "fail", "--", "true"], env=env, capture_output=True, text=True)
                self.assertEqual(busy_gpu.returncode, 2)
                bg = json.loads(busy_gpu.stdout)
                self.assertEqual((bg["status"], bg["reason"], bg["submitted"]), ("busy", "gpu_busy", False))
                self.assertIn(live_rid, bg.get("blocked_by_runs", []))
                self.assertFalse((root_a / "projects" / "e2e-demo" / "workspaces" / "ws2").exists())
                self.assertEqual((root_a / "projects" / "e2e-demo" / "workspaces" / "default" / "app.txt").read_text(), "v1\n")
            finally:
                _run_json([*cfg_cli, "cancel", live_rid, "--host", "host_a"], env=env)

    def test_wheel_build_and_isolated_install(self):
        with tempfile.TemporaryDirectory() as tmp:
            fx = _e2e_fixture(Path(tmp), multi_host=True, with_gpu=True)
            t, env, custom_cfg = fx.t, fx.env, fx.custom_cfg
            pyproject_data = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))
            self.assertEqual(pyproject_data["build-system"]["requires"], ["setuptools>=77"])
            self.assertEqual(pyproject_data["project"]["license"], "MIT")
            self.assertEqual(pyproject_data["project"]["license-files"], ["LICENSE"])
            self.assertEqual(pyproject_data["project"]["dependencies"], [])
            self.assertEqual(pyproject_data["project"]["scripts"], {"remote-run": "remote_run:main"})

            st_ver = ()
            if importlib.util.find_spec("setuptools") is not None and importlib.util.find_spec("setuptools.build_meta") is not None:
                try:
                    raw_ver = importlib.metadata.version("setuptools")
                    st_ver = tuple(int("".join(c for c in p if c.isdigit()) or "0") for p in raw_ver.split(".")[:2])
                except (importlib.metadata.PackageNotFoundError, ValueError):
                    st_ver = ()

            site_dir = t / "installed_site"
            if st_ver >= (77, 0):
                pkg_src = t / "pkg_src"
                pkg_src.mkdir()
                for fname in ("pyproject.toml", "LICENSE", "README.md", "remote_run.py"):
                    shutil.copy2(ROOT / fname, pkg_src / fname)
                shutil.copytree(ROOT / "remote_run_local", pkg_src / "remote_run_local", ignore=shutil.ignore_patterns("__pycache__"))
                whl_dir = t / "wheelhouse"
                whl_dir.mkdir()
                whl_res = subprocess.run(
                    [sys.executable, "-B", "-c", "import setuptools.build_meta as b, sys; print(b.build_wheel(sys.argv[1]))", str(whl_dir)],
                    cwd=pkg_src, capture_output=True, text=True, check=True,
                )
                whl_name = whl_res.stdout.strip().splitlines()[-1]
                with zipfile.ZipFile(whl_dir / whl_name) as zf:
                    names = zf.namelist()
                    self.assertIn("remote_run_local/core.py", names)
                    self.assertIn("remote_run_local/worker/control.py", names)
                    self.assertIn("remote_run_local/worker/workspace.py", names)
                    self.assertNotIn("remote_worker.py", names)
                    self.assertNotIn("remote_run_mcp.py", names)
                    ep_name = next((n for n in names if n.endswith(".dist-info/entry_points.txt")), "")
                    self.assertTrue(ep_name)
                    ep_text = zf.read(ep_name).decode("utf-8")
                    self.assertIn("remote-run = remote_run:main", ep_text)
                    self.assertNotIn("remote-run-mcp", ep_text)
                    self.assertTrue(any(n.endswith("LICENSE") and ".dist-info/" in n for n in names))
                    zf.extractall(site_dir)
            else:
                site_dir.mkdir()
                for mod in pyproject_data["tool"]["setuptools"]["py-modules"]:
                    shutil.copy2(ROOT / f"{mod}.py", site_dir / f"{mod}.py")
                for pkg in pyproject_data["tool"]["setuptools"]["packages"]:
                    rel_pkg = Path(*pkg.split("."))
                    shutil.copytree(ROOT / rel_pkg, site_dir / rel_pkg, ignore=shutil.ignore_patterns("__pycache__"), dirs_exist_ok=True)

            pkg_env = {**env, "PYTHONPATH": str(site_dir), "REMOTE_RUN_CONFIG": str(custom_cfg)}
            ver_installed = subprocess.run(
                [sys.executable, "-B", "-c",
                 "import sys, remote_run, remote_run_local.transport as tr; "
                 "(None if (len(tr.worker_digest()) == 64 and '_MODS' in tr.worker_source() and 'zlib.decompress(base64.b64decode' in tr.worker_source()) else (_ for _ in ()).throw(AssertionError('worker load failed'))); "
                 "sys.argv=['remote-run','--version']; remote_run.main()"],
                cwd=t, env=pkg_env, capture_output=True, text=True, check=True,
            )
            self.assertIn("2.0.0", ver_installed.stdout)
            hosts_installed = subprocess.run(
                [sys.executable, "-B", "-c", "import sys, remote_run; sys.argv=['remote-run','hosts']; remote_run.main()"],
                cwd=t, env=pkg_env, capture_output=True, text=True, check=True,
            )
            self.assertEqual(json.loads(hosts_installed.stdout)["default_host"], "host_a")


if __name__ == "__main__":
    unittest.main()
