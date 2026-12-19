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
    full = list(cmd)
    if "--json" not in full:
        if "--" in full:
            idx = full.index("--")
            full.insert(idx, "--json")
        else:
            full.append("--json")
    proc = subprocess.run(full, cwd=cwd, env=env, capture_output=True, text=True, check=True)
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

            # Verify real bin/remote-run sh symlink entrypoint + Dual-Mode human vs --json vs REMOTE_RUN_FORMAT=json.
            cli_link = t / "remote-run-link"
            cli_link.symlink_to(ROOT / "bin" / "remote-run")
            ver = subprocess.run([str(cli_link), "--version"], env=env, capture_output=True, text=True, check=True)
            self.assertIn("2.0.0", ver.stdout)
            hosts_human = subprocess.run([str(cli_link), "host", "ls"], env=env, capture_output=True, text=True, check=True)
            self.assertTrue("HOST" in hosts_human.stdout and "b" in hosts_human.stdout and not hosts_human.stdout.lstrip().startswith("{"))
            hosts = _run_json([str(cli_link), "host", "ls"], env=env)
            self.assertEqual((hosts["default_host"], hosts["hosts"]["b"]["gpu"]), ("b", None))
            env_json = {**env, "REMOTE_RUN_FORMAT": "json"}
            hosts_env = json.loads(subprocess.run([str(cli_link), "host", "ls"], env=env_json, capture_output=True, text=True, check=True).stdout)
            self.assertEqual(hosts_env["default_host"], "b")

            doc_err = subprocess.run([str(cli_link), "host", "doctor", "--all", "--no-project", "--json"], env=env, capture_output=True, text=True)
            self.assertEqual(doc_err.returncode, 2)
            self.assertEqual(json.loads(doc_err.stdout)["hosts"][0]["status"], "unreachable")
            sh_err = subprocess.run([str(cli_link), "ssh", "--host", "b", "--json", "-c", "echo hi"], env=env, capture_output=True, text=True)
            self.assertEqual((sh_err.returncode, json.loads(sh_err.stdout)["status"]), (1, "transport_error"))

            # Removed retired verbs/flags, global --host/--repo guards, and unified JSON error envelope on exit 1.
            for retired in ("_service_rpc", "exec", "status", "init", "hosts", "unbind", "config", "shell", "session", "sync", "doctor", "prune"):
                bad_ret = subprocess.run([*CLI_PY, "--json", retired], env=env, capture_output=True, text=True)
                self.assertEqual(bad_ret.returncode, 1, retired)
                self.assertEqual(json.loads(bad_ret.stdout)["status"], "invalid_request")
            for argv, expected in (
                (["--host", "b", "host", "ls"], "--host is not supported"),
                (["--repo", str(t), "host", "ls"], "--repo is not supported"),
                (["run", "--repo", str(t), "-c", "echo hi", "--", "echo", "hi"], "never both"),
                (["run", "--repo", str(t), "--no-sync"], "Provide a command"),
                (["run", "--repo", str(t), "--gpus", "abc", "--", "true"], "Invalid GPU index"),
                (["run", "--repo", str(t), "--gpus", " ", "--", "true"], "--gpus"),
                (["bind", "--repo", str(t), "--gpus", "bad"], "--gpus"),
                (["run", "--repo", str(t), "--wait", "-1", "--", "true"], "non-negative"),
                (["run", "--repo", str(t), "--timeout", "0", "--", "true"], "positive"),
                (["run", "--repo", str(t), "-f", "--json", "--", "true"], "cannot be combined"),
                (["cancel", "rr-c1", "--grace-sec", "61"], "between 0 and 60"),
            ):
                bad = subprocess.run([*CLI_PY, *argv], env=env, capture_output=True, text=True)
                self.assertEqual(bad.returncode, 1, (argv, bad.stdout, bad.stderr))
                if "--json" in argv:
                    self.assertEqual(json.loads(bad.stdout)["status"], "invalid_request")
                    self.assertIn(expected, json.loads(bad.stdout)["error"])
                else:
                    self.assertIn(expected, bad.stderr)
                    bad_js = subprocess.run([*CLI_PY, "--json", *argv], env=env, capture_output=True, text=True)
                    self.assertEqual(bad_js.returncode, 1, argv)
                    self.assertEqual(json.loads(bad_js.stdout)["status"], "invalid_request")

            bad_sh = subprocess.run([*CLI_PY, "ssh", "--json"], env=env, input="", capture_output=True, text=True)
            self.assertEqual(bad_sh.returncode, 1)
            self.assertEqual(json.loads(bad_sh.stdout)["status"], "invalid_request")

        # Skill budget (<= 5 KB), zero stale MCP/pre-S4 tokens, zero broken relative links, and valid Claude plugin manifest.
        skill_md = ROOT / "skills" / "remote-run" / "SKILL.md"
        self.assertLessEqual(skill_md.stat().st_size, 5000)
        plugin_json = json.loads((ROOT / ".claude-plugin" / "plugin.json").read_text(encoding="utf-8"))
        self.assertEqual((plugin_json["name"], plugin_json["version"], plugin_json["license"]), ("remote-run", "2.0.0", "MIT"))
        stale_tokens = (
            "remote-run-mcp", "remote_run_mcp", "structuredContent", "isError", "mcp_servers",
            "remote_host_upsert", "remote_host_probe", "remote_doctor", "remote_exec",
            "remote_shell", "remote_hosts", "remote_bind", "remote_unbind", "remote_config",
            "remote_sync", "remote_push", "remote_status", "remote_cancel", "remote_pull",
            "remote_session", "remote_prune",
            "<repository-url>", "--until-done", "--pretty", "--print-log", "host upsert",
            "remote-run exec", "remote-run status", "remote-run init", "remote-run hosts",
            "remote-run unbind", "remote-run config", "remote-run shell", "remote-run session",
            "remote-run sync", "remote-run doctor", "remote-run prune",
        )
        doc_paths = [
            ROOT / "README.md", ROOT / "README.zh-CN.md", ROOT / "docs" / "usage.md",
            ROOT / "docs" / "architecture.md",
            ROOT / "CONSTRAINTS.md", ROOT / "AGENTS.md", skill_md,
            ROOT / "skills" / "remote-run" / "references" / "onboarding.md",
            ROOT / "skills" / "remote-run" / "references" / "schema-and-setup.md",
        ]
        link_re = re.compile(r"!?\[[^\]]*\]\(([^)]+)\)")
        for path in doc_paths:
            text = path.read_text(encoding="utf-8")
            for token in stale_tokens:
                if path.name in ("CONSTRAINTS.md", "AGENTS.md") and token in ("--pretty", "--until-done", "remote-run exec"):
                    continue
                self.assertNotIn(token, text, f"stale token {token!r} in {path}")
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
            self.assertNotIn("capabilities", pr_host)
            self.assertFalse(root.exists())
            self.assertIn("os", pr_host["system"])

            up_host = _run_json([*cli, "host", "add", "local-sim", "--note", "Local simulated host"], env=env)
            self.assertEqual(up_host["note"], "Local simulated host")

            doc = _run_json([*cli, "host", "doctor", "--repo", str(repo), "--check-cmd", "sh"], env=env)
            self.assertEqual((doc["status"], doc["root_state"]), ("ready", "pending"))
            self.assertFalse(root.exists())

            # Human mode default streams live output over single SSH connection!
            human_run = subprocess.run(
                [*cli, "run", "--repo", str(repo), "--label", "demo-live", "--", "run_demo", "hello world"],
                env=env, capture_output=True, text=True, check=True,
            )
            self.assertIn("mode=e2e msg=hello world", human_run.stdout)
            self.assertIn("tracked-result-input", human_run.stdout)

            # ps lists label & command preview in both human table and JSON modes.
            ps_human = subprocess.run([*cli, "ps", "--repo", str(repo)], env=env, capture_output=True, text=True, check=True)
            self.assertIn("demo-live", ps_human.stdout)
            self.assertIn("run_demo", ps_human.stdout)
            ps_json = _run_json([*cli, "ps", "--repo", str(repo)], env=env)
            run_id = ps_json["runs"][0]["run_id"]
            self.assertEqual(ps_json["runs"][0]["label"], "demo-live")
            self.assertFalse((root / "runs" / run_id / "worker.py").exists())

            # Shorthands work: logs last, logs <label>, logs <unique-prefix>, cancel <label>.
            lg_lbl = _run_json([*cli, "logs", "demo-live", "--repo", str(repo)], env=env)
            self.assertEqual((lg_lbl["run_id"], lg_lbl["status"], lg_lbl["exit_code"]), (run_id, "completed", 0))
            self.assertEqual(lg_lbl["artifacts_dir"], str(root / "runs" / run_id / "artifacts"))
            lg_last = _run_json([*cli, "logs", "last", "--repo", str(repo)], env=env)
            self.assertEqual(lg_last["run_id"], run_id)
            lg_pref = _run_json([*cli, "logs", run_id[:16], "--repo", str(repo)], env=env)
            self.assertEqual(lg_pref["run_id"], run_id)

            # Cross-project label isolation: without --repo/--no-project from another repo, label must NOT match.
            ca_cross = subprocess.run([*cli, "cancel", "demo-live", "--grace-sec", "2", "--json"], env=env, capture_output=True, text=True)
            self.assertEqual(ca_cross.returncode, 1)
            ca_done = _run_json([*cli, "cancel", "demo-live", "--repo", str(repo), "--grace-sec", "2"], env=env)
            self.assertEqual(ca_done["status"], "completed")
            st_missing = subprocess.run([*cli, "logs", "rr-does-not-exist", "--wait", "--retry-window", "120"], env=env, capture_output=True, text=True)
            self.assertEqual(st_missing.returncode, 1)
            self.assertIn("No such run", st_missing.stderr)

            # Atomic pull (including label shorthand + RENAME_NOREPLACE + --force + symlink refusal).
            pull_dest = t / "pulled_out"
            pulled = _run_json([*cli, "pull", "demo-live", str(pull_dest), "--repo", str(repo), "--path", "shared-cache/item.txt"], env=env)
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

            pr = _run_json([*cli, "host", "prune", "--days", "0"], env=env)
            self.assertEqual((pr["runs_count"], pr["skipped_unmanaged_count"]), (1, 0))

            # Interactive ssh --dry-run and tunnel --dry-run + Day-0 zero-config with NO hosts.toml.
            ssh_dry = _run_json([*cli, "ssh", "--repo", str(repo), "--dry-run"], env=env)
            self.assertIn("-t", ssh_dry["argv"])
            self.assertIn("e2e-demo", ssh_dry["workdir"])
            tun_dry = _run_json([*cli, "tunnel", "--repo", str(repo), "--dry-run", "6006"], env=env)
            self.assertEqual(tun_dry["forwards"][0]["url"], "http://127.0.0.1:6006")

            day0_cfg = t / "day0_missing" / "hosts.toml"
            day0_run = _run_json([*cli, "--config", str(day0_cfg), "run", "--host", "sim-host", "--no-project", "--no-sync", "--", "echo", "day0-ok"], env=env)
            self.assertEqual((day0_run["status"], day0_run["exit_code"]), ("completed", 0))
            self.assertIn("day0-ok", day0_run["log"]["text"])
            self.assertFalse(day0_cfg.exists())
            day0_last = _run_json([*cli, "--config", str(day0_cfg), "logs", "last", "--no-project"], env=env)
            self.assertEqual(day0_last["run_id"], day0_run["run_id"])
            day0_last_cwd = _run_json([*cli, "--config", str(day0_cfg), "logs", "last"], cwd=t, env=env)
            self.assertEqual(day0_last_cwd["run_id"], day0_run["run_id"])

    def test_e2e_multi_host_sync_push_shared_pull_and_manifest_sha(self):
        with tempfile.TemporaryDirectory() as tmp:
            fx = _e2e_fixture(Path(tmp), multi_host=True)
            t, cli, env, repo, root_a = fx.t, fx.cli, fx.env, fx.repo, fx.root_a

            # Cross-host sync_manifest_sha256 parity + dirty tracking.
            (repo / "dirty.txt").write_text("dirty-a")
            r_a = _run_json([*cli, "run", "--repo", str(repo), "--host", "host_a", "--", "true"], env=env)
            r_b = _run_json([*cli, "run", "--repo", str(repo), "--host", "host_b", "--", "true"], env=env)
            sha1 = r_a["sync_manifest_sha256"]
            self.assertEqual((len(sha1), r_b["sync_manifest_sha256"]), (64, sha1))
            r_nosync = _run_json([*cli, "run", "--repo", str(repo), "--host", "host_a", "--no-sync", "--", "true"], env=env)
            self.assertEqual(r_nosync["sync_manifest_sha256"], sha1)
            (repo / "dirty.txt").write_text("dirty-b")
            r_edited = _run_json([*cli, "run", "--repo", str(repo), "--host", "host_a", "--", "true"], env=env)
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

            # Managed run sees $REMOTE_RUN_SHARED; ad-hoc omits it; host doctor --all --check-path sees shared file.
            ex_proj = _run_json([
                *cli, "run", "--repo", str(repo), "--host", "host_a", "--no-sync", "--wait", "15",
                "-c", 'cat "$REMOTE_RUN_SHARED/renamed/data.bin" && cat "$REMOTE_RUN_SHARED/bundle_out/sub/deep.txt"',
            ], env=env)
            self.assertIn("payload-v2", ex_proj["log"]["text"])
            self.assertIn("deep-data", ex_proj["log"]["text"])
            ex_adhoc = _run_json([*cli, "run", "--host", "host_a", "--no-project", "--no-sync", "--wait", "15", "-c", 'test -z "${REMOTE_RUN_SHARED:-}" && echo NO_SHARED'], env=env)
            self.assertIn("NO_SHARED", ex_adhoc["log"]["text"])
            doc_pool = _run_json([*cli, "host", "doctor", "--repo", str(repo), "--all", "--check-path", "shared:renamed/data.bin"], env=env)
            self.assertTrue(next(h for h in doc_pool["hosts"] if h["host"] == "host_a")["path_checks"][0]["ok"])

            # Direct shared pull via shared:<rel> + run-scoped --shared-path --paths-only.
            dest_shared = t / "pulled_shared_direct"
            ps_direct = _run_json([*cli, "pull", "shared:renamed/data.bin", str(dest_shared), "--repo", str(repo), "--host", "host_a", "--shared-path", "bundle_out"], env=env)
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

    def test_e2e_run_index_log_filters_wait_done_sigterm_and_hostless_pull(self):
        with tempfile.TemporaryDirectory() as tmp:
            fx = _e2e_fixture(Path(tmp), multi_host=True)
            t, cli, env, repo, root_b = fx.t, fx.cli, fx.env, fx.repo, fx.root_b
            for h in ("host_a", "host_b"):
                _run_json([*cli, "run", "--sync-only", "--host", h, "--repo", str(repo)], env=env)

            to_proc = subprocess.run(
                [*cli, "run", "--repo", str(repo), "--host", "host_b", "--no-sync", "--timeout", "0.2", "--wait", "5", "--json", "-c", "sleep 20"],
                env=env, capture_output=True, text=True,
            )
            self.assertEqual(to_proc.returncode, 2)
            to_res = json.loads(to_proc.stdout)
            self.assertEqual(to_res["status"], "timed_out")

            st_inferred = _run_json([*cli, "logs", to_res["run_id"]], env=env)
            self.assertEqual((st_inferred["host"], st_inferred["status"], st_inferred["timeout_sec"]), ("host_b", "timed_out", 0.2))
            self.assertEqual(_run_json([*cli, "--host", "host_b", "--repo", str(repo), "logs", to_res["run_id"]], env=env)["run_id"], to_res["run_id"])

            noisy_ex = _run_json([
                *cli, "run", "--repo", str(repo), "--host", "host_a", "--no-sync", "--wait", "5", "-c",
                "echo 'step=1 ok'; for i in $(seq 1 40); do echo \"UserWarning: spam $i\"; done; echo 'step=2 done'",
            ], env=env)
            st_filt = _run_json([*cli, "logs", noisy_ex["run_id"], "--host", "host_a", "--exclude", "UserWarning", "--grep", "step="], env=env)
            self.assertEqual((st_filt["log"]["filtered"], st_filt["log"]["matched_lines"]), (True, 2))
            self.assertNotIn("UserWarning", st_filt["log"]["text"])
            self.assertIn("step=2 done", st_filt["log"]["text"])

            # ps --all scans across both host_a and host_b concurrently; ps --repo filters to e2e-demo.
            ps_fleet = _run_json([*cli, "ps", "--all", "--limit", "10"], env=env)
            self.assertTrue(ps_fleet["all_hosts"])
            fleet_ids = {r["run_id"] for r in ps_fleet["runs"]}
            self.assertTrue({to_res["run_id"], noisy_ex["run_id"]}.issubset(fleet_ids))
            to_row = next(r for r in _run_json([*cli, "ps", "--repo", str(repo), "--host", "host_b", "--limit", "5"], env=env)["runs"] if r["run_id"] == to_res["run_id"])
            self.assertEqual(to_row["timeout_sec"], 0.2)
            self.assertNotIn("worker_identity", to_row)
            self.assertNotIn("artifacts_dir", to_row)
            to_row_all = next(r for r in _run_json([*cli, "ps", "--host", "host_b", "--all", "--limit", "5"], env=env)["runs"] if r["run_id"] == to_res["run_id"])
            self.assertEqual(to_row_all["run_id"], to_res["run_id"])

            long_ex = _run_json([*cli, "run", "--repo", str(repo), "--host", "host_a", "--no-sync", "-d", "-c", "sleep 20"], env=env)
            try:
                watch_p = subprocess.Popen([*cli, "--host", "host_a", "logs", long_ex["run_id"], "--wait", "--json"], env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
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
                _run_json([*cfg_cli, "run", "--sync-only", "--repo", str(repo), "--host", h], env=env)

            secret_dir = t / "very_secret_data_root"
            (secret_dir / "v1").mkdir(parents=True)
            (secret_dir / "v1" / "sample.bin").write_bytes(b"ok")
            _run_json([*cfg_cli, "bind", "host_a", "--repo", str(repo), "--gpus", "0", "--env", f"DATA_SECRET={secret_dir}"], env=env)

            doc_env = subprocess.run([*cfg_cli, "host", "doctor", "--repo", str(repo), "--all", "--check-path", "env:DATA_SECRET/v1", "--json"], env=env, capture_output=True, text=True)
            self.assertEqual(doc_env.returncode, 0)
            self.assertNotIn(str(secret_dir), doc_env.stdout)
            hosts_map = {h["host"]: h for h in json.loads(doc_env.stdout)["hosts"]}
            self.assertEqual((hosts_map["host_a"]["status"], hosts_map["host_b"]["status"]), ("ready", "checks_failed"))
            self.assertTrue(hosts_map["host_a"]["path_checks"][0]["ok"])
            self.assertEqual(hosts_map["host_b"]["path_checks"][0]["reason"], "env_unset:DATA_SECRET")

            doc_none = subprocess.run([*cfg_cli, "host", "doctor", "--repo", str(repo), "--all", "--check-path", "env:TOTALLY_MISSING", "--json"], env=env, capture_output=True, text=True)
            self.assertEqual(doc_none.returncode, 2)

            gpu_live = _run_json([*cfg_cli, "run", "--repo", str(repo), "--host", "host_a", "--gpus", "0", "--no-sync", "-d", "--", "sleep", "15"], env=env)
            live_rid = gpu_live["run_id"]
            try:
                deadline = time.monotonic() + 5.0
                st_live = {}
                while time.monotonic() < deadline:
                    st_live = _run_json([*cfg_cli, "logs", live_rid, "--host", "host_a"], env=env)
                    if st_live.get("status") == "running":
                        break
                    time.sleep(0.05)
                self.assertEqual(st_live.get("status"), "running")
                (repo / "app.txt").write_text("MUST_NOT_SYNC_WHEN_BUSY\n")

                busy_ws = subprocess.run([*cfg_cli, "run", "--repo", str(repo), "--host", "host_a", "--no-gpu", "--if-busy", "fail", "--json", "--", "true"], env=env, capture_output=True, text=True)
                self.assertEqual(busy_ws.returncode, 2)
                bws = json.loads(busy_ws.stdout)
                self.assertEqual((bws["status"], bws["reason"]), ("busy", "workspace_active"))
                self.assertIn(live_rid, bws.get("active_workdir_runs", []))

                busy_gpu = subprocess.run([*cfg_cli, "run", "--repo", str(repo), "--workspace", "ws2", "--host", "host_a", "--gpus", "0", "--if-busy", "fail", "--json", "--", "true"], env=env, capture_output=True, text=True)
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
                shutil.copytree(ROOT / "skills", pkg_src / "skills")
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
                    self.assertIn("remote_run_local/render.py", names)
                    self.assertIn("remote_run_local/worker/control.py", names)
                    self.assertIn("remote_run_local/worker/workspace.py", names)
                    self.assertIn("remote_run_local/_bundled_skill/SKILL.md", names)
                    self.assertIn("remote_run_local/_bundled_skill/references/onboarding.md", names)
                    self.assertIn("remote_run_local/_bundled_skill/references/schema-and-setup.md", names)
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
                pkg_dirs = pyproject_data["tool"]["setuptools"].get("package-dir", {})
                for pkg in pyproject_data["tool"]["setuptools"]["packages"]:
                    src_rel = Path(pkg_dirs[pkg]) if pkg in pkg_dirs else Path(*pkg.split("."))
                    dst_rel = Path(*pkg.split("."))
                    shutil.copytree(ROOT / src_rel, site_dir / dst_rel, ignore=shutil.ignore_patterns("__pycache__"), dirs_exist_ok=True)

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
                [sys.executable, "-B", "-c", "import sys, remote_run; sys.argv=['remote-run','host','ls','--json']; remote_run.main()"],
                cwd=t, env=pkg_env, capture_output=True, text=True, check=True,
            )
            self.assertEqual(json.loads(hosts_installed.stdout)["default_host"], "host_a")

            # Verify bundled skill path & explicit `skill install` work cleanly from isolated wheel site_dir.
            sk_path = subprocess.run(
                [sys.executable, "-B", "-c", "import sys, remote_run; sys.argv=['remote-run','skill','path','--json']; remote_run.main()"],
                cwd=t, env=pkg_env, capture_output=True, text=True, check=True,
            )
            sk_obj = json.loads(sk_path.stdout)
            self.assertEqual((sk_obj["origin"], "SKILL.md" in sk_obj["files"]), ("bundled", True))
            dry_dest = t / "skill_dry_target"
            sk_dry = subprocess.run(
                [sys.executable, "-B", "-c", "import sys, remote_run; sys.argv=['remote-run','skill','install','--dir',sys.argv[1],'--dry-run','--json']; remote_run.main()", str(dry_dest)],
                cwd=t, env=pkg_env, capture_output=True, text=True, check=True,
            )
            self.assertEqual((json.loads(sk_dry.stdout)["status"], dry_dest.exists()), ("dry_run", False))
            inst_dest = t / "skill_installed_custom"
            sk_inst = subprocess.run(
                [sys.executable, "-B", "-c", "import sys, remote_run; sys.argv=['remote-run','skill','install','--dir',sys.argv[1],'--json']; remote_run.main()", str(inst_dest)],
                cwd=t, env=pkg_env, capture_output=True, text=True, check=True,
            )
            sk_inst_obj = json.loads(sk_inst.stdout)
            self.assertEqual((sk_inst_obj["status"], sk_inst_obj["mode"]), ("installed", "copy"))
            self.assertTrue((inst_dest / "SKILL.md").is_file())
            self.assertTrue((inst_dest / "references" / "onboarding.md").is_file())
            # Refuses overwriting unrelated non-empty directory without --force.
            unrelated = t / "unrelated_dir"
            unrelated.mkdir()
            (unrelated / "keep.txt").write_text("important\n")
            sk_ref = subprocess.run(
                [sys.executable, "-B", "-c", "import sys, remote_run; sys.argv=['remote-run','skill','install','--dir',sys.argv[1],'--json']; remote_run.main()", str(unrelated)],
                cwd=t, env=pkg_env, capture_output=True, text=True,
            )
            self.assertEqual((sk_ref.returncode, json.loads(sk_ref.stdout)["status"], (unrelated / "keep.txt").is_file()), (1, "invalid_request", True))

    def test_s4_human_render_ambiguous_prefix_run_stdin_and_home_adhoc_fallback(self):
        with tempfile.TemporaryDirectory() as tmp:
            fx = _e2e_fixture(Path(tmp))
            t, cli, env, repo = fx.t, fx.cli, fx.env, fx.repo

            # run --stdin works and --label + human-mode rendering across verbs stays clean (NO_COLOR).
            h_env = {**env, "NO_COLOR": "1"}
            r_stdin = subprocess.run(
                [*cli, "run", "--repo", str(repo), "--label", "stdin-job", "--stdin", "--json"],
                env=h_env, input="echo STDIN_RUN_OK\n", capture_output=True, text=True, check=True,
            )
            r_obj = json.loads(r_stdin.stdout)
            self.assertEqual((r_obj["status"], r_obj["label"]), ("completed", "stdin-job"))
            self.assertIn("STDIN_RUN_OK", r_obj["log"]["text"])

            # Ambiguous prefix refusal when two runs share prefix 'rr-dup-'.
            _run_json([*cli, "run", "--repo", str(repo), "--no-sync", "--run-id", "rr-dup-one", "--", "true"], env=h_env)
            _run_json([*cli, "run", "--repo", str(repo), "--no-sync", "--run-id", "rr-dup-two", "--", "true"], env=h_env)
            amb = subprocess.run([*cli, "logs", "rr-dup-", "--repo", str(repo), "--json"], env=h_env, capture_output=True, text=True)
            self.assertEqual(amb.returncode, 1)
            amb_obj = json.loads(amb.stdout)
            self.assertEqual(amb_obj["status"], "invalid_request")
            self.assertIn("Ambiguous run prefix", amb_obj["error"])

            # Running `run` from $HOME or $HOME/.ssh smoothly degrades to ad-hoc host mode instead of syncing secrets.
            home_dir = Path(h_env["HOME"])
            ssh_dir = home_dir / ".ssh"
            ssh_dir.mkdir(parents=True, exist_ok=True)
            (ssh_dir / "id_ed25519").write_text("SECRET_KEY_NEVER_UPLOAD\n")
            r_home = _run_json([*cli, "run", "--", "echo", "from-home-ok"], cwd=home_dir, env=h_env)
            self.assertTrue(r_home.get("ad_hoc_fallback"))
            self.assertIn("from-home-ok", r_home["log"]["text"])
            r_ssh = _run_json([*cli, "run", "--", "echo", "from-ssh-adhoc"], cwd=ssh_dir, env=h_env)
            self.assertTrue(r_ssh.get("ad_hoc_fallback"))
            self.assertIn("from-ssh-adhoc", r_ssh["log"]["text"])

            # Human-mode rendering smoke across key verbs (no ANSI codes under NO_COLOR, clean tables/cards).
            for argv, expected in (
                (["host", "ls"], "local-sim"),
                (["host", "probe", "sim-host", "--path", str(fx.fake_bin)], "Target:"),
                (["host", "doctor", "--repo", str(repo)], "Host:"),
                (["host", "doctor", "--all", "--repo", str(repo)], "STATUS"),
                (["bind", "--repo", str(repo)], "Workspace:"),
                (["ps", "--repo", str(repo)], "stdin-job"),
                (["logs", "stdin-job", "--repo", str(repo)], "STDIN_RUN_OK"),
                (["tunnel", "--repo", str(repo), "--dry-run", "6006"], "http://127.0.0.1:6006"),
                (["ssh", "--repo", str(repo), "--dry-run"], "SSH dry-run"),
                (["skill", "path"], "SKILL.md"),
                (["skill", "install", "--dry-run"], "Skill install dry-run"),
            ):
                p = subprocess.run([*cli, *argv], env=h_env, capture_output=True, text=True, check=True)
                self.assertIn(expected, p.stdout, (argv, p.stdout, p.stderr))
                self.assertNotIn("\033[", p.stdout)

            # Checkout-mode `skill install` symlinks into isolated HOME, supports idempotent reinstall, and `--copy` materializes files.
            sk_link = _run_json([*cli, "skill", "install", "--target", "agents"], env=h_env)
            agents_link = home_dir / ".agents" / "skills" / "remote-run"
            self.assertEqual((sk_link["status"], sk_link["mode"], agents_link.is_symlink()), ("installed", "symlink", True))
            self.assertTrue((agents_link / "SKILL.md").is_file())
            sk_reinstall = _run_json([*cli, "skill", "install", "--target", "agents"], env=h_env)
            self.assertEqual((sk_reinstall["status"], sk_reinstall["mode"], agents_link.is_symlink()), ("installed", "symlink", True))
            sk_copy = _run_json([*cli, "skill", "install", "--target", "claude", "--copy"], env=h_env)
            claude_dir = home_dir / ".claude" / "skills" / "remote-run"
            self.assertEqual((sk_copy["status"], sk_copy["mode"], claude_dir.is_symlink(), (claude_dir / "SKILL.md").is_file()), ("installed", "copy", False, True))

            # pull last defaults destination to ./<run_id> when destination is omitted!
            pull_cwd = t / "pull_default_cwd"
            pull_cwd.mkdir()
            p_def = _run_json([*cli, "pull", "stdin-job", "--repo", str(repo)], cwd=pull_cwd, env=h_env)
            self.assertTrue((pull_cwd / r_obj["run_id"] / "run.log").is_file())
            self.assertEqual(p_def["run_id"], r_obj["run_id"])


if __name__ == "__main__":
    unittest.main()
