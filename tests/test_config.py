"""Unit tests for v2 three-layer configuration, bindings, hierarchy, and provenance."""
from __future__ import annotations

from contextlib import nullcontext, suppress
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from unittest import mock

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from remote_run_local import config as cfg
from remote_run_local import service as svc
from remote_run_local import transport


def git(repo: Path, *args: str) -> str:
    env = {
        **os.environ,
        "GIT_CONFIG_GLOBAL": os.devnull,
        "GIT_CONFIG_NOSYSTEM": "1",
        "GIT_TEMPLATE_DIR": "",
    }
    res = subprocess.run(["git", *args], cwd=repo, env=env, capture_output=True, text=True, check=True)
    return res.stdout.strip()


def init_git_repo(repo: Path) -> None:
    repo.mkdir(parents=True, exist_ok=True)
    git(repo, "init", "-q", "-b", "main")
    (repo / "main.rs").write_text("fn main() {}\n")
    git(repo, "add", "main.rs")
    git(repo, "-c", "user.name=Test", "-c", "user.email=test@localhost", "commit", "-qm", "init")


class ConfigAndBindingsTests(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.xdg = self.tmp / "xdg"
        self.xdg.mkdir()
        self.xdg_cache = self.tmp / "xdg_cache"
        self.xdg_cache.mkdir()
        self.enterContext(mock.patch.dict(os.environ, {
            "XDG_CONFIG_HOME": str(self.xdg),
            "XDG_CACHE_HOME": str(self.xdg_cache),
            "REMOTE_RUN_SSH_CONTROL": "0",
        }))
        self.hosts_file = self.xdg / "remote-run" / "hosts.toml"
        self.hosts_file.parent.mkdir(parents=True)

    def test_v1_rejected_and_minimal_cpu_host_accepted(self):
        self.hosts_file.write_text('schema_version = 1\n[hosts.box]\nssh = "box"\n')
        with self.assertRaisesRegex(ValueError, "schema_version must be integer 2.*Migrate"):
            cfg.load_hosts_config(self.hosts_file)

        # Legacy v1 .remote-run.toml with v1-only keys MUST report schema_version v1 migration hint FIRST (not Unknown keys).
        v1_repo = self.tmp / "v1-proj"
        v1_repo.mkdir()
        (v1_repo / ".remote-run.toml").write_text('schema_version = 1\nhost = "box"\n[share]\nhost = ["d=x"]\n')
        with self.assertRaisesRegex(ValueError, "schema_version must be integer 2.*remote-run bind"):
            cfg.load_project_config(v1_repo)

        # Minimal 3-line CPU host with only ssh configured.
        self.hosts_file.write_text('schema_version = 2\n[hosts.cpu-box]\nssh = "user@cpu-box"\n')
        default_host, hosts = cfg.load_hosts_config(self.hosts_file)
        self.assertIsNone(default_host)
        self.assertIn("cpu-box", hosts)
        self.assertIsNone(hosts["cpu-box"]["gpu"])
        self.assertEqual(hosts["cpu-box"]["root"], "~/.local/share/remote-run-v2")
        selected, origin = cfg.select_host_from_catalog(default_host, hosts)
        self.assertEqual(selected["name"], "cpu-box")
        self.assertEqual(origin, "sole_host")

        # Unknown keys in hosts.toml or project config fail fast.
        self.hosts_file.write_text('schema_version = 2\n[hosts.box]\nssh = "box"\ntoolsets = {}\n')
        with self.assertRaisesRegex(ValueError, "Unknown key.*toolsets"):
            cfg.load_hosts_config(self.hosts_file)

    def test_four_level_hierarchy_repo_and_checkout_bindings_and_worktree_inheritance(self):
        self.hosts_file.write_text(
            'schema_version = 2\n'
            'default_host = "cpu-box"\n'
            '[hosts.cpu-box]\n'
            'ssh = "cpu-ssh"\n'
            'path = ["/opt/cpu/bin"]\n'
            '[hosts.cpu-box.env]\n'
            'SHARED_KEY = "from-host"\n'
            'HOST_ONLY = "1"\n'
            '[hosts.gpu-box]\n'
            'ssh = "gpu-ssh"\n'
            'root = "/srv/rr-v2"\n'
            'path = ["/opt/gpu-global/bin"]\n'
            '[hosts.gpu-box.env]\n'
            'SHARED_KEY = "from-gpu-host"\n'
            '[hosts.gpu-box.gpu]\n'
            'devices = [0, 1]\n'
        )
        main_repo = self.tmp / "repo-main"
        init_git_repo(main_repo)
        (main_repo / ".remote-run.toml").write_text(
            'schema_version = 2\n'
            'project = "demo-proj"\n'
            'path = ["build/bin", "node_modules/.bin"]\n'
            '[env]\n'
            'SHARED_KEY = "from-project"\n'
            'PROJ_KEY = "p"\n'
            '[workspace]\n'
            'shared = ["tool-cache"]\n'
            '[sync]\n'
            'exclude = ["docs/generated/"]\n'
            'preserve = ["build", "target"]\n'
            'max_untracked_mib = 128\n'
            '[pull]\n'
            'max_file_mib = 5\n'
            'exclude = ["**/*.trace"]\n'
        )
        # Commit .remote-run.toml so linked worktrees receive the tracked project config!
        git(main_repo, "add", ".remote-run.toml")
        git(main_repo, "-c", "user.name=Test", "-c", "user.email=test@localhost", "commit", "-qm", "add config")
        # Create a linked Git worktree.
        wt_dir = self.tmp / "repo-wt-a"
        git(main_repo, "worktree", "add", "-q", "-b", "feat-a", str(wt_dir))

        # Bind repo scope -> ALL worktrees inherit host, gpus, note, path, env.
        svc.op_bind(
            main_repo, scope="repo", host="gpu-box", gpus=[0],
            note="Prebuilt toolchain ready",
            paths=["/opt/proj/bin"], env_vars={"SHARED_KEY": "from-repo-bind", "DATA_DIR": "/srv/data"},
            config=self.hosts_file,
        )
        # Bind checkout scope on linked worktree ONLY -> overrides workspace and gpus.
        svc.op_bind(
            wt_dir, scope="checkout", host="gpu-box", workspace="exp-a", gpus=[1],
            paths=["/opt/exp-a/bin"], env_vars={"SHARED_KEY": "from-co-bind"},
            config=self.hosts_file,
        )

        # Repo scope must reject workspace!
        with self.assertRaisesRegex(ValueError, "checkout-scoped"):
            svc.op_bind(main_repo, scope="repo", host="gpu-box", workspace="bad", config=self.hosts_file)

        # Resolve main checkout: workspace=default, gpus=[0], path order: cli > repo_bind > project > host
        res_main = cfg.resolve_effective_config(
            self.hosts_file, repo_dir=main_repo, cli_paths=["/opt/cli/bin"], cli_env={"CLI_KEY": "c"},
        )
        self.assertEqual(res_main["host"]["name"], "gpu-box")
        self.assertEqual(res_main["workspace"]["project_id"], "demo-proj")
        self.assertEqual(res_main["workspace"]["workspace_id"], "default")
        self.assertEqual(res_main["workspace"]["workdir"], "/srv/rr-v2/projects/demo-proj/workspaces/default")
        self.assertEqual(res_main["workspace"]["shared_dir"], "/srv/rr-v2/projects/demo-proj/shared")
        self.assertEqual(res_main["gpus"], [0])
        self.assertEqual(res_main["note"], "Prebuilt toolchain ready")
        self.assertEqual(
            [p["entry"] for p in res_main["path_layers"]],
            ["/opt/cli/bin", "/opt/proj/bin", "build/bin", "node_modules/.bin", "/opt/gpu-global/bin"],
        )
        self.assertEqual(res_main["config_env"]["SHARED_KEY"], "from-repo-bind")
        self.assertEqual(res_main["config_env"]["DATA_DIR"], "/srv/data")

        # Resolve linked worktree: inherits repo binding + overlays checkout binding.
        res_wt = cfg.resolve_effective_config(self.hosts_file, repo_dir=wt_dir)
        self.assertEqual(res_wt["workspace"]["workspace_id"], "exp-a")
        self.assertEqual(res_wt["gpus"], [1])
        self.assertEqual(res_wt["note"], "Prebuilt toolchain ready")
        self.assertEqual(res_wt["config_env"]["SHARED_KEY"], "from-co-bind")
        self.assertEqual(res_wt["config_env"]["DATA_DIR"], "/srv/data")
        self.assertEqual(
            [p["entry"] for p in res_wt["path_layers"]],
            ["/opt/exp-a/bin", "/opt/proj/bin", "build/bin", "node_modules/.bin", "/opt/gpu-global/bin"],
        )

        # Switching --host cpu-box MUST skip gpu-box host-bound fields (gpus/note/path/env),
        # while checkout workspace ID remains portable across hosts!
        res_other = cfg.resolve_effective_config(self.hosts_file, repo_dir=wt_dir, cli_host="cpu-box")
        self.assertEqual(res_other["host"]["name"], "cpu-box")
        self.assertEqual(res_other["gpus"], [])
        self.assertEqual(res_other["note"], "")
        self.assertNotIn("DATA_DIR", res_other["config_env"])
        self.assertEqual(res_other["config_env"]["SHARED_KEY"], "from-project")
        self.assertEqual(len(res_other["bindings"]["skipped"]), 2)
        self.assertEqual(res_other["workspace"]["workspace_id"], "exp-a")

        # Rebinding checkout to a different host resets old host-bound fields (gpus/path/env/note)
        # while preserving portable checkout workspace ID.
        rebound = svc.op_bind(wt_dir, scope="checkout", host="cpu-box", config=self.hosts_file)
        self.assertEqual(rebound["host"], "cpu-box")
        self.assertEqual(rebound["workspace"], "exp-a")
        self.assertIsNone(rebound["gpus"])
        self.assertEqual(rebound["path"], [])
        self.assertEqual(rebound["env_keys"], [])
        self.assertEqual(rebound["note"], "")

        # Changing host endpoint in hosts.toml invalidates old repo binding's host-bound fields!
        self.hosts_file.write_text(
            'schema_version = 2\n'
            'default_host = "gpu-box"\n'
            '[hosts.gpu-box]\n'
            'ssh = "different-ssh-endpoint"\n'
            'root = "/srv/rr-v2"\n'
            '[hosts.gpu-box.gpu]\n'
            'devices = [0, 1]\n'
        )
        res_changed_ep = cfg.resolve_effective_config(self.hosts_file, repo_dir=main_repo)
        self.assertNotIn("DATA_DIR", res_changed_ep["config_env"])
        self.assertEqual(res_changed_ep["gpus"], [])
        self.assertEqual(len(res_changed_ep["bindings"]["skipped"]), 1)
        self.assertIn("endpoint", res_changed_ep["bindings"]["skipped"][0]["reason"])

        # Redacted config view hides env values while exposing origins, note, and path layers.
        view = cfg.redact_config_view(res_wt)
        self.assertEqual(view["environment"]["env_keys"]["SHARED_KEY"]["value"], "<redacted>")
        self.assertEqual(view["environment"]["env_keys"]["SHARED_KEY"]["origin"], "checkout_binding")
        self.assertEqual(view["environment"]["note"], "Prebuilt toolchain ready")

    def test_ssh_auth_sock_missing_hint_on_255(self):
        with mock.patch.dict(os.environ, {}, clear=True):
            hint = transport._ssh_auth_hint(["ssh", "box"], 255, "Permission denied (publickey,password).")
            self.assertIn("SSH_AUTH_SOCK", hint)
            self.assertIn("env_vars", hint)
        with mock.patch.dict(os.environ, {"SSH_AUTH_SOCK": str(self.tmp / "missing.sock")}, clear=True):
            hint2 = transport._ssh_auth_hint(["ssh", "box"], 255, "Permission denied (publickey).")
            self.assertIn("missing or unreachable socket", hint2)
        self.assertEqual(transport._ssh_auth_hint(["rsync", "a", "b"], 255, "Permission denied (publickey)."), "")

    def test_load_binding_requires_host_endpoint_for_host_bound_fields(self):
        bfile = cfg.binding_path("repo", "manual-check")
        bfile.parent.mkdir(parents=True, exist_ok=True)
        bfile.write_text('schema_version = 2\nhost = "gpu-box"\ngpus = [0]\n')
        with self.assertRaisesRegex(ValueError, "host_endpoint"):
            cfg.load_binding("repo", "manual-check")
        # Even empty host-specific keys (path = [], env = {}, note = "") require host + host_endpoint.
        bfile.write_text('schema_version = 2\npath = []\n')
        with self.assertRaisesRegex(ValueError, "host_endpoint"):
            cfg.load_binding("repo", "manual-check")

    def test_op_exec_rejects_workspace_with_no_project(self):
        with self.assertRaisesRegex(ValueError, "--workspace cannot be used with --no-project"):
            svc.op_exec(
                repo=None,
                no_project=True,
                no_sync=True,
                workspace="exp-a",
                argv=["true"],
                config=self.hosts_file,
            )

    def test_cold_start_hosts_and_incremental_host_upsert_with_note(self):
        # Missing hosts.toml returns configured=False rather than raising.
        cold = svc.op_hosts(config=self.hosts_file)
        self.assertFalse(cold["configured"])
        self.assertEqual(cold["hosts"], {})
        self.assertIsNone(cold["default_host"])

        # Create first host via host_upsert (auto-becomes default_host).
        h1 = svc.op_host_upsert(
            "desktop",
            ssh="linux_desktop",
            root="/srv/rr-v2",
            gpus=[0],
            paths=["~/.local/bin"],
            env_vars={"HF_HOME": "/srv/hf"},
            note="12GB RTX 3060, local Linux",
            config=self.hosts_file,
        )
        self.assertTrue(h1["created"])
        self.assertEqual(h1["default_host"], "desktop")
        self.assertEqual(h1["note"], "12GB RTX 3060, local Linux")

        # Merge-update desktop: add_paths and update note without losing ssh/gpus/env!
        h1_upd = svc.op_host_upsert(
            "desktop",
            add_paths=["/opt/tools/bin"],
            note="12GB RTX 3060, /srv 1TB",
            config=self.hosts_file,
        )
        self.assertFalse(h1_upd["created"])
        self.assertEqual(h1_upd["path"], ["~/.local/bin", "/opt/tools/bin"])
        self.assertEqual(h1_upd["gpu"]["devices"], [0])
        self.assertEqual(h1_upd["env_keys"], ["HF_HOME"])

        # Add second host without --default: preserves desktop as default_host.
        h2 = svc.op_host_upsert(
            "desktop2",
            ssh="win_wsl2",
            root="/data/rr-v2",
            gpus=[0, 1],
            note="2x24GB WSL2",
            config=self.hosts_file,
        )
        self.assertEqual(h2["default_host"], "desktop")
        listed = svc.op_hosts(config=self.hosts_file)
        self.assertTrue(listed["configured"])
        self.assertEqual(listed["hosts"]["desktop"]["note"], "12GB RTX 3060, /srv 1TB")
        self.assertEqual(listed["hosts"]["desktop2"]["note"], "2x24GB WSL2")
        self.assertEqual(listed["hosts"]["desktop"]["env"]["HF_HOME"], "<redacted>")

    def test_multi_host_per_slot_bindings_legacy_upgrade_and_scoped_unbind(self):
        svc.op_host_upsert(
            "desktop", ssh="desk1", root="/data/rr", gpus=[0], note="12GB light host", config=self.hosts_file,
        )
        svc.op_host_upsert(
            "desktop2", ssh="desk2", root="/mnt/d/rr", gpus=[0, 1], note="24GB heavy host", config=self.hosts_file,
        )
        repo = self.tmp / "multi-host-repo"
        init_git_repo(repo)
        repo_ctx = cfg.resolve_repo_context(repo)

        # Write a legacy flat v2 binding file first and verify seamless read + upgrade on next bind!
        bfile = cfg.binding_path("repo", repo_ctx["repo_binding_key"])
        bfile.parent.mkdir(parents=True, exist_ok=True)
        bfile.write_text(
            'schema_version = 2\n'
            'host = "desktop"\n'
            'host_endpoint = "desk1||/data/rr"\n'
            'gpus = [0]\n'
            'note = "12GB venv ready"\n'
            'path = ["/data/venv/bin"]\n'
            '[env]\n'
            'DATA_DIR = "/data/ds1"\n'
        )
        # Adding a second isolated host keeps desktop slot AND keeps desktop as default_host!
        b2 = svc.op_bind(
            repo, scope="repo", host="desktop2", gpus=[0, 1],
            note="24GB heavy venv ready",
            paths=["/opt/heavy/bin"], env_vars={"DATA_DIR": "/mnt/d/ds2"},
            config=self.hosts_file,
        )
        self.assertEqual(b2["host"], "desktop2")
        self.assertEqual(b2["default_host"], "desktop")
        self.assertEqual(b2["bound_hosts"], ["desktop", "desktop2"])

        # Default resolution hits desktop with desktop's env/path/gpus, and exposes BOTH in bound_hosts!
        view1 = svc.op_config(repo=repo, config=self.hosts_file)
        self.assertEqual(view1["host"]["name"], "desktop")
        self.assertEqual(view1["host"]["note"], "12GB light host")
        self.assertEqual(view1["environment"]["note"], "12GB venv ready")
        self.assertEqual(view1["resources"]["gpus"], [0])
        self.assertEqual(view1["files_loaded"]["skipped_bindings"], [])
        self.assertTrue(view1["bound_hosts"]["desktop"]["is_default"])
        self.assertTrue(view1["bound_hosts"]["desktop"]["is_selected"])
        self.assertFalse(view1["bound_hosts"]["desktop2"]["is_selected"])
        self.assertEqual(view1["bound_hosts"]["desktop2"]["gpus"], [0, 1])
        self.assertEqual(view1["bound_hosts"]["desktop2"]["note"], "24GB heavy venv ready")
        self.assertEqual(view1["bound_hosts"]["desktop2"]["env_keys"], ["DATA_DIR"])

        # Explicit --host desktop2 resolves desktop2's isolated slot cleanly with ZERO skipped_bindings!
        res2 = cfg.resolve_effective_config(self.hosts_file, repo_dir=repo, cli_host="desktop2")
        self.assertEqual(res2["host"]["name"], "desktop2")
        self.assertEqual(res2["gpus"], [0, 1])
        self.assertEqual(res2["note"], "24GB heavy venv ready")
        self.assertEqual(res2["config_env"]["DATA_DIR"], "/mnt/d/ds2")
        self.assertEqual([p["entry"] for p in res2["path_layers"]], ["/opt/heavy/bin"])
        self.assertEqual(res2["bindings"]["skipped"], [])

        # --add-path / --remove-path mutate only target slot; --replace replaces only target slot!
        svc.op_bind(repo, scope="repo", host="desktop2", add_paths=["/opt/extra/bin"], config=self.hosts_file)
        res2_add = cfg.resolve_effective_config(self.hosts_file, repo_dir=repo, cli_host="desktop2")
        self.assertEqual([p["entry"] for p in res2_add["path_layers"]], ["/opt/heavy/bin", "/opt/extra/bin"])
        svc.op_bind(repo, scope="repo", host="desktop2", replace=True, note="clean slot", config=self.hosts_file)
        res2_rep = cfg.resolve_effective_config(self.hosts_file, repo_dir=repo, cli_host="desktop2")
        self.assertEqual(res2_rep["note"], "clean slot")
        self.assertEqual(res2_rep["gpus"], [])
        self.assertNotIn("DATA_DIR", res2_rep["config_env"])
        # desktop slot must be completely untouched by desktop2 --replace!
        res1_still = cfg.resolve_effective_config(self.hosts_file, repo_dir=repo)
        self.assertEqual(res1_still["config_env"]["DATA_DIR"], "/data/ds1")

        # Switching default_host via --default works cleanly.
        b_def = svc.op_bind(repo, scope="repo", host="desktop2", default=True, config=self.hosts_file)
        self.assertEqual(b_def["default_host"], "desktop2")
        self.assertEqual(cfg.resolve_effective_config(self.hosts_file, repo_dir=repo)["host"]["name"], "desktop2")

        # Scoped unbind --host desktop2 removes only desktop2 and clears default_host without deleting desktop!
        ub = svc.op_unbind(repo, scope="repo", host="desktop2")
        self.assertTrue(ub["existed"])
        self.assertFalse(ub["file_deleted"])
        loaded = cfg.load_binding("repo", repo_ctx["repo_binding_key"])
        self.assertEqual(loaded["default_host"], "")
        self.assertEqual(list(loaded["hosts"]), ["desktop"])

        # Mixed legacy + canonical keys in a hand-edited binding file are rejected cleanly.
        bfile.write_text('schema_version = 2\nhost = "desktop"\ndefault_host = "desktop"\n')
        with self.assertRaisesRegex(ValueError, "mixes legacy"):
            cfg.load_binding("repo", repo_ctx["repo_binding_key"])

    def test_run_local_timeout_does_not_hang_on_grandchild_pipe(self):
        pid_file = self.tmp / "grandchild.pid"
        script = (
            "import pathlib, subprocess, sys, time; "
            "p = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(20)'], "
            "stdout=sys.stdout, stderr=sys.stderr, start_new_session=True); "
            f"pathlib.Path({str(pid_file)!r}).write_text(str(p.pid)); "
            "time.sleep(20)"
        )
        t0 = time.monotonic()
        try:
            with self.assertRaises(subprocess.TimeoutExpired):
                transport.run_local([sys.executable, "-c", script], timeout=0.4)
            self.assertLess(time.monotonic() - t0, 5.0)
        finally:
            if pid_file.is_file():
                with suppress(ValueError, OSError):
                    os.kill(int(pid_file.read_text().strip()), signal.SIGKILL)

    def test_op_exec_preserves_run_id_when_post_submit_wait_times_out(self):
        self.hosts_file.write_text('schema_version = 2\n[hosts.box]\nssh = "sim-host"\n')
        receipt = {
            "run_id": "rr-test-1",
            "host": "box",
            "status": "queued",
            "waiting_for_lock": False,
            "reused": False,
        }
        with (
            mock.patch.object(svc, "workspace_lease", return_value=nullcontext(lambda: None)),
            mock.patch.object(svc, "ssh_call", return_value=receipt),
            mock.patch.object(svc, "wait_for_status", side_effect=subprocess.TimeoutExpired(["ssh"], 75)),
        ):
            out = svc.op_exec(
                repo=None,
                no_project=True,
                no_sync=True,
                argv=["true"],
                run_id="rr-test-1",
                wait=15.0,
                config=self.hosts_file,
            )
        self.assertEqual(out["run_id"], "rr-test-1")
        self.assertEqual(out["host"], "box")
        self.assertTrue(out["detached"])
        self.assertIn("timed out", out["wait_error"])
        self.assertIn("rr-test-1", out["next_action"])

    def test_op_status_until_done_retries_transient_errors_and_validates_flags(self):
        self.hosts_file.write_text('schema_version = 2\n[hosts.box]\nssh = "sim-host"\n')
        with self.assertRaisesRegex(ValueError, "require a run_id"):
            svc.op_status(until_done=True, config=self.hosts_file)
        with self.assertRaisesRegex(ValueError, "--until-done cannot be combined"):
            svc.op_status(run_id="rr-u1", until_done=True, wait=5, config=self.hosts_file)
        with self.assertRaisesRegex(ValueError, "--until-done cannot be combined"):
            svc.op_status(run_id="rr-u1", until_done=True, follow=True, config=self.hosts_file)

        responses = [
            subprocess.TimeoutExpired(["ssh"], 60),
            RuntimeError("ssh exited 255"),
            {"run_id": "rr-u1", "status": "running", "detached": True},
            {"run_id": "rr-u1", "status": "completed", "exit_code": 0, "detached": False},
        ]
        with (
            mock.patch.object(svc, "wait_for_status", side_effect=responses) as mock_wait,
            mock.patch.object(svc.time, "sleep") as mock_sleep,
        ):
            out = svc.op_status(run_id="rr-u1", until_done=True, config=self.hosts_file)
        self.assertEqual(out["status"], "completed")
        self.assertEqual(out["exit_code"], 0)
        self.assertEqual(mock_wait.call_count, 4)
        self.assertEqual(mock_sleep.call_count, 2)

    def test_continuation_includes_valid_until_done_and_wait_commands(self):
        msg = svc.continuation({"name": "box"}, "rr-c1")
        self.assertIn("status rr-c1 --wait 30", msg)
        self.assertIn("status rr-c1 --until-done", msg)
        self.assertIn("omit --offset", msg)
        self.assertIn("one watcher", msg)
        self.assertIn("cancel rr-c1", msg)
        self.assertNotIn("--wait 30 --until-done", msg)
        self.assertNotIn("--until-done --wait", msg)

        queued = svc.continuation(
            {"name": "box"},
            "rr-c1",
            state={"status": "queued", "waiting_for_lock": True, "blocked_by_runs": ["rr-prev"]},
        )
        self.assertIn("rr-prev", queued)
        self.assertIn("status rr-c1 --until-done", queued)

    def test_op_exec_skips_workspace_lease_only_for_managed_adhoc(self):
        self.hosts_file.write_text('schema_version = 2\n[hosts.box]\nssh = "sim-host"\n')
        receipt = {
            "run_id": "rr-adhoc-1",
            "host": "box",
            "status": "completed",
            "exit_code": 0,
            "waiting_for_lock": False,
            "reused": False,
        }
        with (
            mock.patch.object(svc, "workspace_lease", return_value=nullcontext(lambda: None)) as mock_lease,
            mock.patch.object(svc, "ssh_call", return_value=dict(receipt)),
        ):
            svc.op_exec(
                repo=None,
                no_project=True,
                no_sync=True,
                argv=["true"],
                run_id="rr-adhoc-1",
                wait=0.0,
                config=self.hosts_file,
            )
            mock_lease.assert_not_called()

            svc.op_exec(
                repo=None,
                no_project=True,
                no_sync=True,
                remote_dir="/tmp/existing",
                argv=["true"],
                run_id="rr-adhoc-2",
                wait=0.0,
                config=self.hosts_file,
            )
            mock_lease.assert_called_once_with(mock.ANY, "/tmp/existing")

    def test_op_doctor_all_hosts_sorts_bound_and_isolates_unreachable(self):
        svc.op_host_upsert("alpha", ssh="ssh-alpha", gpus=[0], note="Alpha 12GB", default=True, config=self.hosts_file)
        svc.op_host_upsert("beta", ssh="ssh-beta", gpus=[0], note="Beta 32GB", config=self.hosts_file)
        repo = self.tmp / "all-hosts-repo"
        init_git_repo(repo)
        svc.op_bind(repo, scope="repo", host="beta", default=True, note="Beta env", config=self.hosts_file)

        with self.assertRaisesRegex(ValueError, "explicit host"):
            svc.op_doctor(all_hosts=True, host="alpha", config=self.hosts_file)
        with self.assertRaisesRegex(ValueError, "session"):
            svc.op_doctor(all_hosts=True, session="s1", config=self.hosts_file)

        def fake_doctor(host_cfg, action, payload, **kwargs):
            self.assertEqual(action, "doctor")
            if host_cfg["name"] == "alpha":
                raise RuntimeError("ssh exited 255")
            return {
                "status": "ready",
                "resources": {
                    "cpu_count": 8,
                    "loadavg": [0.1, 0.2, 0.3],
                    "ram_total_gib": 16.0,
                    "ram_available_gib": 12.0,
                    "root_disk_total_gib": 100.0,
                    "root_disk_free_gib": 80.0,
                    "active_runs": 1,
                },
                "gpu": {
                    "observed": [{
                        "index": 0,
                        "name": "GPU Beta",
                        "memory_free_mib": 24000,
                        "memory_used_mib": 8000,
                        "memory_mib": 32000,
                        "utilization_gpu_pct": 10,
                        "locked_by_runs": ["rr-1"],
                    }],
                },
                "missing_tools": [],
                "failed_commands": [],
            }

        with mock.patch.object(svc, "ssh_call", side_effect=fake_doctor):
            out = svc.op_doctor(repo=repo, all_hosts=True, config=self.hosts_file)

        self.assertTrue(out["all_hosts"])
        self.assertEqual(out["default_host"], "beta")
        self.assertNotIn("_exec_failed", out)
        self.assertEqual([h["host"] for h in out["hosts"]], ["beta", "alpha"])

        beta, alpha = out["hosts"]
        self.assertEqual(beta["status"], "ready")
        self.assertTrue(beta["bound"])
        self.assertTrue(beta["is_default"])
        self.assertEqual(beta["host_note"], "Beta 32GB")
        self.assertEqual(beta["binding_note"], "Beta env")
        self.assertEqual(beta["gpus"][0]["locked_by_runs"], ["rr-1"])
        self.assertNotIn("missing_tools", beta)

        self.assertEqual(alpha["status"], "unreachable")
        self.assertFalse(alpha["bound"])
        self.assertFalse(alpha["is_default"])
        self.assertIn("ssh exited 255", alpha["error"])

        with mock.patch.object(svc, "ssh_call", side_effect=RuntimeError("offline")):
            out_fail = svc.op_doctor(repo=repo, all_hosts=True, config=self.hosts_file)
        self.assertTrue(out_fail["_exec_failed"])

    def test_continuation_lists_other_bound_hosts_when_queued(self):
        queued = svc.continuation(
            {"name": "gpu-b"},
            "rr-q1",
            state={"status": "queued", "waiting_for_lock": True, "blocked_by_runs": ["rr-prev"]},
            other_bound_hosts=["gpu-a"],
        )
        self.assertIn("Queued waiting for GPU lock (held by rr-prev)", queued)
        self.assertIn("Other bound host(s) for this repo: gpu-a", queued)
        self.assertIn("all_hosts=true", queued)

        single = svc.continuation(
            {"name": "gpu-b"},
            "rr-q1",
            state={"status": "queued", "waiting_for_lock": True, "blocked_by_runs": ["rr-prev"]},
            other_bound_hosts=(),
        )
        self.assertNotIn("Other bound host", single)

        rich = svc.continuation(
            {"name": "gpu-b"},
            "rr-q1",
            state={
                "status": "queued",
                "waiting_for_lock": True,
                "blocked_by_runs": ["rr-b1"],
                "blocked_by_details": [{
                    "run_id": "rr-b1",
                    "status": "running",
                    "project_id": "p-abc",
                    "project_label": "other\x1b-proj",
                    "git_branch": "feat/x\nline2",
                    "elapsed_sec": 305,
                    "argv": ["SECRET_SHOULD_NOT_SHOW"],
                }],
            },
            other_bound_hosts=["gpu-a"],
        )
        self.assertIn("rr-b1 [other-proj/feat/xline2, running 5m]", rich)
        self.assertNotIn("SECRET_SHOULD_NOT_SHOW", rich)
        self.assertNotIn("\x1b", rich)

        custom_cfg = self.tmp / "custom_env_hosts.toml"
        xdg_dir = self.tmp / "xdg_cont"
        with mock.patch.dict(os.environ, {"REMOTE_RUN_CONFIG": str(custom_cfg), "XDG_CONFIG_HOME": str(xdg_dir)}):
            cont_custom = svc.continuation({"name": "gpu-a"}, "rr-c1", config_path=custom_cfg)
        self.assertIn("--config", cont_custom)
        self.assertIn(str(custom_cfg), cont_custom)

    def test_project_label_variants_submodule_and_separate_git_dir(self):
        # 1. Normal repo and linked worktree share main repo basename.
        main_repo = self.tmp / "alpha-main"
        init_git_repo(main_repo)
        wt_repo = self.tmp / "alpha-wt-custom"
        git(main_repo, "worktree", "add", "-q", "-b", "exp", str(wt_repo))
        main_ws = cfg.resolve_workspace_info(
            cfg.resolve_repo_context(main_repo), cfg.empty_project_config(), {"root": "~/.local/share/rr"},
        )
        wt_ws = cfg.resolve_workspace_info(
            cfg.resolve_repo_context(wt_repo), cfg.empty_project_config(), {"root": "~/.local/share/rr"},
        )
        self.assertEqual(main_ws["project_id"], wt_ws["project_id"])
        self.assertEqual(main_ws["project_label"], "alpha-main")
        self.assertEqual(wt_ws["project_label"], "alpha-main")

        # 2. Explicit .remote-run.toml project wins.
        (main_repo / ".remote-run.toml").write_text('schema_version = 2\nproject = "named-proj"\n')
        cfg_ws = cfg.resolve_workspace_info(
            cfg.resolve_repo_context(main_repo), cfg.load_project_config(main_repo), {"root": "~/.local/share/rr"},
        )
        self.assertEqual(cfg_ws["project_label"], "named-proj")

        # 3. Git submodule (common_dir ends with .git/modules/submod, not .git) uses checkout basename.
        submod_dir = self.tmp / "parent" / "submod"
        submod_dir.mkdir(parents=True)
        modules_git = self.tmp / "parent" / ".git" / "modules" / "submod"
        modules_git.mkdir(parents=True)
        sub_ctx = {
            "repo_root": submod_dir, "rel_subdir": "", "in_git": True,
            "git_dir": modules_git, "common_dir": modules_git, "is_linked_worktree": False,
        }
        _, _, sub_label = cfg.derive_project_identity(sub_ctx, cfg.empty_project_config())
        self.assertEqual(sub_label, "submod")

        # 4. Separate --git-dir uses checkout basename, not parent of external gitdir.
        ext_dir = self.tmp / "ext-checkout"
        ext_dir.mkdir()
        ext_git = self.tmp / "external-meta" / "gitdata"
        ext_git.mkdir(parents=True)
        ext_ctx = {
            "repo_root": ext_dir, "rel_subdir": "", "in_git": True,
            "git_dir": ext_git, "common_dir": ext_git, "is_linked_worktree": False,
        }
        _, _, ext_label = cfg.derive_project_identity(ext_ctx, cfg.empty_project_config())
        self.assertEqual(ext_label, "ext-checkout")

    def test_single_vs_fleet_doctor_agreement_config_error_wsl_same_project_and_git_calls(self):
        svc.op_host_upsert("alpha", ssh="ssh-alpha", gpus=[0, 1], note="WSL2 host", config=self.hosts_file)
        svc.op_host_upsert("beta", ssh="ssh-beta", gpus=[0], note="Desktop 12GB", config=self.hosts_file)
        svc.op_host_upsert("broken", ssh="ssh-broken", gpus=[0], note="Broken cfg", config=self.hosts_file)
        repo = self.tmp / "fleet-repo"
        init_git_repo(repo)
        svc.op_bind(repo, scope="repo", host="alpha", gpus=[0], note="Valid Repo Note", config=self.hosts_file)
        svc.op_bind(repo, scope="repo", host="beta", gpus=[0], default=True, note="Beta Note", config=self.hosts_file)
        # Stale checkout binding endpoint on alpha must NOT shadow valid repo binding in single OR fleet doctor.
        ctx = cfg.resolve_repo_context(repo)
        co_path = cfg.binding_path("checkout", ctx["checkout_binding_key"])
        cfg.write_private_text(co_path, (
            'schema_version = 2\n'
            '[hosts.alpha]\n'
            'host_endpoint = "ssh-old|22|/old"\n'
            'note = "STALE CHECKOUT NOTE"\n'
            'gpus = [1]\n'
            # Also misconfigure broken host slot requesting undeclared GPU 1!
            '[hosts.broken]\n'
            'host_endpoint = "ssh-broken||~/.local/share/remote-run-v2"\n'
            'gpus = [1]\n'
        ))

        caller_ws = cfg.resolve_effective_config(self.hosts_file, repo_dir=repo, cli_host="beta")["workspace"]
        caller_pid = caller_ws["project_id"]

        def fake_doctor(host_cfg, action, payload, **kwargs):
            if host_cfg["name"] == "alpha":
                return {
                    "status": "ready",
                    "resources": {"cpu_count": 16, "loadavg": [0.2, 0.1, 0.1], "ram_total_gib": 32.0, "ram_available_gib": 20.0, "root_disk_total_gib": 200.0, "root_disk_free_gib": 100.0, "active_runs": 1},
                    "active_run_details": [
                        {"run_id": "rr-foreign", "status": "running", "project_id": "p-other999", "elapsed_sec": 60},
                        {"run_id": "rr-adhoc", "status": "running"},
                    ],
                    "gpu": {"configured_devices": [0, 1], "observed": [
                        {"index": 0, "name": "RTX 5090", "memory_free_mib": None, "memory_used_mib": None, "memory_mib": 32607, "utilization_gpu_pct": None, "locked_by_runs": []},
                        {"index": 1, "name": "GPU 1", "memory_free_mib": None, "memory_used_mib": None, "memory_mib": 8000, "utilization_gpu_pct": None, "locked_by_runs": []},
                    ]},
                }
            return {
                "status": "ready",
                "resources": {"cpu_count": 8, "loadavg": [0.5, 0.4, 0.3], "ram_total_gib": 16.0, "ram_available_gib": 10.0, "root_disk_total_gib": 100.0, "root_disk_free_gib": 50.0, "active_runs": 2},
                "active_run_details": [
                    {"run_id": "rr-same", "status": "running", "project_id": caller_pid, "elapsed_sec": 120},
                ],
                "gpu": {"configured_devices": [0], "observed": [
                    {"index": 0, "name": "RTX 3060", "memory_free_mib": 2000, "memory_used_mib": 10000, "memory_mib": 12288, "utilization_gpu_pct": 85, "locked_by_runs": ["rr-same"]},
                ]},
            }

        orig_git_query = cfg.git_query
        git_calls = 0

        def count_git(*args, **kwargs):
            nonlocal git_calls
            git_calls += 1
            return orig_git_query(*args, **kwargs)

        with mock.patch.object(svc, "ssh_call", side_effect=fake_doctor), mock.patch.object(cfg, "git_query", side_effect=count_git):
            fleet = svc.op_doctor(repo=repo, all_hosts=True, config=self.hosts_file)
            git_count = git_calls
            single_alpha = svc.op_doctor(repo=repo, host="alpha", config=self.hosts_file)

        self.assertLessEqual(git_count, 3)
        self.assertNotIn("advisory", fleet)
        self.assertEqual(fleet["project_id"], caller_pid)
        self.assertEqual(single_alpha["project_id"], caller_pid)
        self.assertEqual(single_alpha["note"], "Valid Repo Note")

        by_host = {h["host"]: h for h in fleet["hosts"]}
        self.assertEqual(by_host["alpha"]["status"], "ready")
        self.assertTrue(by_host["alpha"]["bound"])
        self.assertEqual(by_host["alpha"]["binding_note"], "Valid Repo Note")
        self.assertEqual(by_host["alpha"]["configured_devices"], [0, 1])
        self.assertEqual(by_host["alpha"]["bound_gpus"], [0])
        self.assertIsNone(by_host["alpha"]["gpus"][0]["memory_used_mib"])
        self.assertIsNone(by_host["alpha"]["gpus"][0]["utilization_gpu_pct"])
        self.assertIs(by_host["alpha"]["active_run_details"][0]["same_project"], False)
        self.assertNotIn("same_project", by_host["alpha"]["active_run_details"][1])

        self.assertEqual(by_host["beta"]["status"], "ready")
        self.assertIs(by_host["beta"]["active_run_details"][0]["same_project"], True)

        self.assertEqual(by_host["broken"]["status"], "config_error")
        self.assertEqual(by_host["broken"]["configured_devices"], [0])
        self.assertIn("not in hosts.broken.gpu.devices", by_host["broken"]["error"])

        # Host-only fleet doctor omits project_id and same_project.
        with mock.patch.object(svc, "ssh_call", side_effect=fake_doctor):
            host_only = svc.op_doctor(all_hosts=True, config=self.hosts_file)
        self.assertNotIn("project_id", host_only)
        for h in host_only["hosts"]:
            for r in h.get("active_run_details", []):
                self.assertNotIn("same_project", r)

    def test_op_exec_submit_transport_failure_reports_unconfirmed_run(self):
        svc.op_host_upsert("alpha", ssh="ssh-alpha", default=True, config=self.hosts_file)
        with mock.patch.object(svc, "ssh_call", side_effect=RuntimeError("ssh exited 255: connection dropped")):
            with self.assertRaises(RuntimeError) as ctx:
                svc.op_exec(
                    host="alpha", no_project=True, no_sync=True, argv=["true"],
                    run_id="rr-unconfirmed-test", config=self.hosts_file,
                )
        msg = str(ctx.exception)
        self.assertIn("rr-unconfirmed-test", msg)
        self.assertIn("alpha", msg)
        self.assertIn("unconfirmed", msg)

        with mock.patch.object(svc, "ssh_call", side_effect=RuntimeError("ssh exited 1: remote-run: clean worker refusal")):
            with self.assertRaises(RuntimeError) as ctx2:
                svc.op_exec(
                    host="alpha", no_project=True, no_sync=True, argv=["true"],
                    run_id="rr-refused-test", config=self.hosts_file,
                )
        self.assertEqual(str(ctx2.exception), "ssh exited 1: remote-run: clean worker refusal")

    def test_op_pull_shared_paths_validation(self):
        self.hosts_file.write_text('schema_version = 2\ndefault_host = "box"\n[hosts.box]\nssh = "sim-host"\n')
        repo = self.tmp / "repo_pull_sh"
        repo.mkdir()
        dest = self.tmp / "out_pull_sh"
        with self.assertRaisesRegex(ValueError, "--shared-path"):
            svc.op_pull(None, dest, repo=repo, config=self.hosts_file)
        with self.assertRaisesRegex(ValueError, "requires repo"):
            svc.op_pull(None, dest, shared_paths=["metrics.json"], config=self.hosts_file)
        with self.assertRaisesRegex(ValueError, "require a run_id"):
            svc.op_pull(None, dest, repo=repo, shared_paths=["metrics.json"], artifacts=["a.txt"], config=self.hosts_file)
        with self.assertRaisesRegex(ValueError, "require a run_id"):
            svc.op_pull(None, dest, repo=repo, shared_paths=["metrics.json"], paths=["out.txt"], config=self.hosts_file)
        with self.assertRaisesRegex(ValueError, "require a run_id"):
            svc.op_pull(None, dest, repo=repo, shared_paths=["metrics.json"], max_file_mib=5, config=self.hosts_file)

    def test_ssh_control_reuse_mode_evict_and_clean_timeout_error(self):
        ctl_dir = self.tmp / "s"
        host = {"name": "box", "ssh": "sim-host", "port": 2222}
        with (
            mock.patch.dict(os.environ, {"REMOTE_RUN_SSH_CONTROL": "1"}),
            mock.patch.object(transport, "local_cache_dir", return_value=ctl_dir),
        ):
            # When control dir does not exist, reuse mode must remain strictly read-only and NOT create it.
            argv_missing = transport.build_ssh_argv(host, control_mode="reuse")
            self.assertFalse(ctl_dir.exists())
            self.assertIn("ControlMaster=no", argv_missing)
            self.assertIn("ControlPath=none", argv_missing)
            self.assertFalse(transport.evict_ssh_control(host))

            # Once private 0700 ctl_dir exists, reuse mode reuses ControlPath without ControlPersist=60.
            ctl_dir.mkdir(parents=True)
            ctl_dir.chmod(0o700)
            argv_reuse = transport.build_ssh_argv(host, control_mode="reuse")
            self.assertIn("ControlMaster=no", argv_reuse)
            self.assertFalse(any(a.startswith("ControlPersist=") for a in argv_reuse))
            self.assertTrue(any(a.startswith("ControlPath=") and a != "ControlPath=none" for a in argv_reuse))

            # Bulk streams passing allow_control_create=False still disable ControlMaster entirely.
            argv_bulk = transport.build_ssh_argv(host, allow_control_create=False)
            self.assertIn("ControlPath=none", argv_bulk)

            # evict_ssh_control issues `ssh -O exit` cleanly.
            with mock.patch.object(transport.subprocess, "run", return_value=subprocess.CompletedProcess(["ssh"], 0)) as mrun:
                self.assertTrue(transport.evict_ssh_control(host))
            called_argv = mrun.call_args.args[0]
            self.assertIn("-O", called_argv)
            self.assertIn("exit", called_argv)
            self.assertIn("sim-host", called_argv)

            # ssh_call wraps subprocess.TimeoutExpired into concise TimeoutError without leaking python3 -I -B -c.
            with mock.patch.object(transport, "run_local", side_effect=subprocess.TimeoutExpired(["ssh"], 25)):
                with self.assertRaises(TimeoutError) as ctx:
                    transport.ssh_call(host, "doctor", {}, timeout=25, read_only_transport=True)
            msg = str(ctx.exception)
            self.assertIn("timed out after 25s", msg)
            self.assertIn("action=doctor", msg)
            self.assertNotIn("python3 -I -B", msg)

    def test_wait_until_done_error_classification_backoff_and_retry_window(self):
        self.hosts_file.write_text('schema_version = 2\n[hosts.box]\nssh = "sim-host"\n')
        # Permanent errors must fail immediately without retries or sleeps.
        for perm_err in (
            RuntimeError("ssh exited 1: remote-run: No such run: rr-missing"),
            RuntimeError("ssh exited 255: Permission denied (publickey)."),
        ):
            with (
                mock.patch.object(svc, "wait_for_status", side_effect=perm_err) as mwait,
                mock.patch.object(svc, "evict_ssh_control") as mevict,
                mock.patch.object(svc.time, "sleep") as msleep,
            ):
                with self.assertRaises(RuntimeError):
                    svc.op_status(run_id="rr-perm", until_done=True, config=self.hosts_file)
            self.assertEqual(mwait.call_count, 1)
            mevict.assert_not_called()
            msleep.assert_not_called()

        # Transient errors trigger ControlMaster eviction, exponential backoff, and eventual recovery.
        seq = [
            TimeoutError("ssh to 'box' timed out after 60s"),
            RuntimeError("ssh exited 255: Connection timed out"),
            OSError("No route to host"),
            {"run_id": "rr-ok", "status": "completed", "exit_code": 0, "detached": False},
        ]
        with (
            mock.patch.object(svc, "wait_for_status", side_effect=seq) as mwait,
            mock.patch.object(svc, "evict_ssh_control") as mevict,
            mock.patch.object(svc.time, "sleep") as msleep,
        ):
            out = svc.op_status(run_id="rr-ok", until_done=True, retry_window=600, config=self.hosts_file)
        self.assertEqual(out["status"], "completed")
        self.assertEqual(mwait.call_count, 4)
        self.assertEqual(mevict.call_count, 3)
        self.assertEqual([c.args[0] for c in msleep.call_args_list], [2.0, 4.0, 8.0])

        # Exceeding retry_window aborts retries instead of retrying indefinitely.
        with (
            mock.patch.object(svc, "wait_for_status", side_effect=TimeoutError("still down")) as mwait,
            mock.patch.object(svc, "evict_ssh_control"),
            mock.patch.object(svc.time, "sleep") as msleep,
            mock.patch.object(svc.time, "monotonic", side_effect=[100.0, 105.0, 125.0]),
        ):
            with self.assertRaises(TimeoutError):
                svc.op_status(run_id="rr-drop", until_done=True, retry_window=20, config=self.hosts_file)
        self.assertEqual(mwait.call_count, 3)
        self.assertEqual(msleep.call_count, 2)

        with self.assertRaisesRegex(ValueError, "requires --until-done"):
            svc.op_status(run_id="rr-u", retry_window=30, config=self.hosts_file)
        with self.assertRaisesRegex(ValueError, "finite non-negative"):
            svc.op_status(run_id="rr-u", until_done=True, retry_window=-1, config=self.hosts_file)

    def test_op_exec_lock_wait_fast_return_and_op_cancel_grace_sec(self):
        self.hosts_file.write_text('schema_version = 2\n[hosts.box]\nssh = "sim-host"\n')
        receipt = {"run_id": "rr-q1", "host": "box", "status": "queued", "waiting_for_lock": True, "reused": False}
        with (
            mock.patch.object(svc, "workspace_lease", return_value=nullcontext(lambda: None)),
            mock.patch.object(svc, "ssh_call", return_value=receipt),
            mock.patch.object(svc, "wait_for_status", return_value=receipt) as mwait,
        ):
            svc.op_exec(repo=None, no_project=True, no_sync=True, argv=["true"], wait=15.0, config=self.hosts_file)
            self.assertEqual(mwait.call_args.kwargs["return_on_lock_wait_sec"], 3.0)
            svc.op_exec(repo=None, no_project=True, no_sync=True, argv=["true"], wait=2.0, config=self.hosts_file)
            self.assertIsNone(mwait.call_args.kwargs["return_on_lock_wait_sec"])

        with mock.patch.object(svc, "ssh_call", return_value={"run_id": "rr-c1", "status": "cancelled"}) as mssh:
            svc.op_cancel("rr-c1", grace_sec=25.0, config=self.hosts_file)
            self.assertEqual(mssh.call_args.args[2], {"run_id": "rr-c1", "grace_sec": 25.0})
            self.assertEqual(mssh.call_args.kwargs["timeout"], 60.0)
            svc.op_cancel("rr-c1", grace_sec=45.0, config=self.hosts_file)
            self.assertEqual(mssh.call_args.kwargs["timeout"], 75.0)

        for bad_grace in (-0.5, 61.0, True):
            with self.assertRaisesRegex(ValueError, "between 0 and 60"):
                svc.op_cancel("rr-c1", grace_sec=bad_grace, config=self.hosts_file)

    def test_doctor_eviction_retry_preserved_fields_and_check_paths(self):
        self.hosts_file.write_text(
            'schema_version = 2\n'
            'default_host = "alpha"\n'
            '[hosts.alpha]\nssh = "ssh-a"\n[hosts.alpha.gpu]\ndevices = [0]\n'
            '[hosts.beta]\nssh = "ssh-b"\n[hosts.beta.gpu]\ndevices = [0]\n'
        )
        # _doctor_ssh_call retries ONCE with control_mode="none" only when evict_ssh_control returns True.
        with (
            mock.patch.object(svc, "ssh_call", side_effect=[TimeoutError("timed out"), {"status": "ready"}]) as mssh,
            mock.patch.object(svc, "evict_ssh_control", return_value=True) as mevict,
        ):
            res = svc._doctor_ssh_call({"name": "alpha", "ssh": "ssh-a"}, {"check_cmds": []}, timeout=12, first_timeout=9.0)
        self.assertEqual(res["status"], "ready")
        self.assertEqual(mssh.call_count, 2)
        self.assertEqual(mssh.call_args_list[0].kwargs.get("timeout"), 9.0)
        self.assertEqual(mssh.call_args_list[1].kwargs.get("control_mode"), "none")
        self.assertLessEqual(mssh.call_args_list[1].kwargs.get("timeout"), 12.1)
        mevict.assert_called_once()

        with (
            mock.patch.object(svc, "ssh_call", side_effect=TimeoutError("timed out")) as mssh,
            mock.patch.object(svc, "evict_ssh_control", return_value=False) as mevict,
        ):
            with self.assertRaises(TimeoutError):
                svc._doctor_ssh_call({"name": "alpha", "ssh": "ssh-a"}, {"check_cmds": []})
        self.assertEqual(mssh.call_count, 1)
        mevict.assert_called_once()

        # _doctor_all_hosts pre-resolves env: check_paths (redacted) and preserves live fields.
        repo = self.tmp / "repo_doc_pool"
        repo.mkdir()
        svc.op_bind(
            repo, scope="repo", host="alpha", gpus=[0],
            env_vars={"DATA_SECRET": "/secret/p", "BAD_REL": "relative/path"},
            default=True, config=self.hosts_file,
        )
        svc.op_bind(repo, scope="repo", host="beta", gpus=[0], env_vars={"DATA_SECRET": "/secret/p2"}, config=self.hosts_file)

        seen_payloads: dict[str, list] = {}

        def fake_doc(host_cfg, action, payload, **kwargs):
            self.assertEqual(action, "doctor")
            seen_payloads[host_cfg["name"]] = payload.get("check_paths", [])
            if host_cfg["name"] == "alpha":
                return {
                    "status": "ready", "workspace_state": "ready",
                    "resources": {"is_wsl2": True, "cpu_count": 8, "ram_available_gib": 14.0, "swap_used_gib": 0.0},
                    "active_run_details": [],
                    "gpu": {"observed": [{"index": 0, "name": "5090", "memory_mib": 32607, "memory_free_mib": None, "locked_by_runs": [], "lock_free": True}], "idle_gpu_count": 1, "gpu_idle": True, "max_idle_gpu_vram_mib": 32607},
                    "path_checks": [{"input": "env:DATA_SECRET/v1", "ok": True, "exists": True, "kind": "dir", "non_empty": True}],
                }
            return {
                "status": "ready", "workspace_state": "pending",
                "resources": {"is_wsl2": False, "cpu_count": 16, "ram_available_gib": 28.0, "swap_used_gib": 0.0},
                "active_run_details": [],
                "gpu": {"observed": [{"index": 0, "name": "3060", "memory_mib": 12288, "memory_free_mib": 11881, "locked_by_runs": [], "lock_free": True}], "idle_gpu_count": 1, "gpu_idle": True, "max_idle_gpu_vram_mib": 11881},
                "path_checks": [{"input": "env:DATA_SECRET/v1", "ok": True, "exists": True, "kind": "dir", "non_empty": True}],
            }

        with mock.patch.object(svc, "ssh_call", side_effect=fake_doc):
            out = svc.op_doctor(
                repo=repo, all_hosts=True,
                check_paths=["env:DATA_SECRET/v1", "env:DATA_SECRET", "env:MISSING_VAR", "env:BAD_REL"],
                config=self.hosts_file,
            )
        self.assertNotIn("/secret/p", json.dumps(out))
        self.assertEqual(seen_payloads["alpha"], [
            {"input": "env:DATA_SECRET/v1", "resolved": "/secret/p/v1"},
            {"input": "env:DATA_SECRET", "resolved": "/secret/p"},
            {"input": "env:MISSING_VAR", "error": "env_unset:MISSING_VAR"},
            {"input": "env:BAD_REL", "error": "env_invalid_path:BAD_REL"},
        ])
        self.assertEqual(seen_payloads["beta"], [
            {"input": "env:DATA_SECRET/v1", "resolved": "/secret/p2/v1"},
            {"input": "env:DATA_SECRET", "resolved": "/secret/p2"},
            {"input": "env:MISSING_VAR", "error": "env_unset:MISSING_VAR"},
            {"input": "env:BAD_REL", "error": "env_unset:BAD_REL"},
        ])
        alpha_entry = next(h for h in out["hosts"] if h["host"] == "alpha")
        self.assertEqual(alpha_entry["workspace_state"], "ready")
        self.assertTrue(alpha_entry["is_wsl2"])
        self.assertEqual(alpha_entry["idle_gpu_count"], 1)

    def test_run_index_lookup_and_if_busy_fail(self):
        self.hosts_file.write_text(
            'schema_version = 2\n'
            'default_host = "box-a"\n'
            '[hosts.box-a]\nssh = "ssh-a"\n[hosts.box-a.gpu]\ndevices = [0]\n'
            '[hosts.box-b]\nssh = "ssh-b"\n[hosts.box-b.gpu]\ndevices = [0]\n'
        )
        other_hosts = self.tmp / "other_hosts.toml"
        other_hosts.write_text(self.hosts_file.read_text())
        repo = self.tmp / "repo_pool"
        repo.mkdir()
        svc.op_bind(repo, scope="repo", host="box-a", gpus=[0], default=True, config=self.hosts_file)
        svc.op_bind(repo, scope="repo", host="box-b", gpus=[0], config=self.hosts_file)
        state_dir = self.tmp / "state_idx"

        # 1. Local run_id -> host lookup (relative vs abs config canonical match, no cross-config fallback, host="" lookup, 500-ring, symlink guard).
        with mock.patch.object(svc, "local_cache_dir", return_value=state_dir):
            old_cwd = Path.cwd()
            try:
                os.chdir(self.hosts_file.parent)
                svc._record_run_host("rr-on-b", "box-b", Path(self.hosts_file.name), "p-demo")
            finally:
                os.chdir(old_cwd)
            with mock.patch.object(svc, "ssh_call", return_value={"run_id": "rr-on-b", "status": "completed"}) as mssh:
                svc.op_status(run_id="rr-on-b", repo=repo, config=self.hosts_file)
                self.assertEqual(mssh.call_args.args[0]["name"], "box-b")
                svc.op_cancel("rr-on-b", repo=repo, config=self.hosts_file)
                self.assertEqual(mssh.call_args.args[0]["name"], "box-b")
                svc.op_status(run_id="rr-on-b", host="box-a", repo=repo, config=self.hosts_file)
                self.assertEqual(mssh.call_args.args[0]["name"], "box-a")

            # Empty host="" still looks up via run-index.jsonl.
            selected_b, _ = svc._select_host_for_run_op(self.hosts_file, "", repo, run_id="rr-on-b")
            self.assertEqual(selected_b["name"], "box-b")

            # Zero cross-config fallback for another hosts.toml with same alias + run_id.
            _, other_cat = svc.load_hosts_config(other_hosts)
            self.assertIsNone(svc._lookup_run_host("rr-on-b", other_hosts, other_cat))

            # Ring buffer eviction (>500 runs) and deduplication to tail.
            for idx in range(505):
                svc._record_run_host(f"r-{idx:03d}", "box-b", self.hosts_file, "p-demo")
            svc._record_run_host("r-010", "box-a", self.hosts_file, "p-demo")
            idx_lines = (state_dir / "run-index.jsonl").read_text().splitlines()
            self.assertEqual(len(idx_lines), 500)
            self.assertEqual(json.loads(idx_lines[-1])["run_id"], "r-010")
            _, cat_hosts = svc.load_hosts_config(self.hosts_file)
            self.assertIsNone(svc._lookup_run_host("r-000", self.hosts_file, cat_hosts))
            self.assertEqual(svc._lookup_run_host("r-005", self.hosts_file, cat_hosts), "box-b")
            self.assertEqual(svc._lookup_run_host("r-010", self.hosts_file, cat_hosts), "box-a")

        # Symlinked state dir safely returns None.
        sym_state = self.tmp / "sym_state"
        sym_state.symlink_to(state_dir)
        with mock.patch.object(svc, "local_cache_dir", return_value=sym_state):
            _, cat_hosts = svc.load_hosts_config(self.hosts_file)
            self.assertIsNone(svc._lookup_run_host("r-010", self.hosts_file, cat_hosts))

        # 2. Explicit if_busy="fail" performs pre-sync check_gpu_locks on BOTH GPU and CPU project jobs without syncing.
        with (
            mock.patch.object(svc, "ssh_call", return_value={"busy": True, "reason": "gpu_busy", "busy_gpus": [0]}) as mchk,
            mock.patch.object(svc, "sync_workspace", side_effect=AssertionError("must not sync when busy")),
        ):
            busy_res = svc.op_exec(repo=repo, host="box-a", argv=["true"], if_busy="fail", config=self.hosts_file)
        self.assertEqual(busy_res["status"], "busy")
        self.assertTrue(busy_res["_exec_failed"])
        self.assertEqual(mchk.call_args.args[1], "check_gpu_locks")

        with (
            mock.patch.object(svc, "ssh_call", return_value={"busy": True, "reason": "workspace_active", "active_workdir_runs": ["rr-live"]}) as mchk_cpu,
            mock.patch.object(svc, "sync_workspace", side_effect=AssertionError("must not sync when workspace active")),
        ):
            busy_cpu = svc.op_exec(repo=repo, host="box-a", no_gpu=True, argv=["true"], if_busy="fail", config=self.hosts_file)
        self.assertEqual(busy_cpu["status"], "busy")
        self.assertEqual(busy_cpu["reason"], "workspace_active")
        self.assertTrue(busy_cpu["_exec_failed"])
        self.assertEqual(mchk_cpu.call_args.args[1], "check_gpu_locks")
        self.assertTrue(mchk_cpu.call_args.args[2]["check_active_workdir"])

    def test_worker_cache_fast_path_tamper_fallback_and_read_only_safety(self):
        root = self.tmp / "wcache_root"
        fake_bin = self.tmp / "wcache_bin"
        fake_bin.mkdir(parents=True)
        for tool in ("bash", "tmux", "rsync"):
            tp = fake_bin / tool
            tp.write_text("#!/bin/sh\nexit 0\n")
            tp.chmod(0o755)
        host = {"name": "box", "ssh": "sim-host", "root": str(root), "path": [str(fake_bin)]}

        def sim_run_local(argv, *, stdin=None, **kwargs):
            # Execute the local python3 -I -B -c bootstrap generated by control_command.
            idx = argv.index("sim-host")
            cmd_str = argv[idx + 1]
            p = subprocess.run(["/bin/sh", "-c", cmd_str], input=stdin, capture_output=True, text=True, check=False)
            if p.returncode:
                raise RuntimeError(f"ssh exited {p.returncode}: {p.stderr}")
            return p.stdout.strip()

        with mock.patch.object(transport, "run_local", side_effect=sim_run_local) as mrun:
            # 1. Read-only probe before cache exists falls back inline and NEVER creates root/cache.
            doc = transport.ssh_call(host, "doctor", {"path_layers": [], "check_cmds": []}, read_only_transport=True)
            self.assertEqual(doc["root_state"], "pending")
            self.assertFalse(root.exists())
            self.assertEqual(mrun.call_count, 2)  # cache miss + inline fallback

            # 2. Even on an initialized root, read-only calls MUST NOT populate <root>/cache.
            import remote_worker as rw
            rw.ensure_root_owned(root)
            mrun.reset_mock()
            lst_ro = transport.ssh_call(host, "list", {"limit": 5, "project_id": ""}, read_only_transport=True)
            self.assertEqual(lst_ro["runs"], [])
            sess_ro = transport.ssh_call(host, "session", {"subaction": "list", "workdir": ""}, read_only_transport=True)
            self.assertEqual(sess_ro["sessions"], [])
            prune_ro = transport.ssh_call(host, "prune", {"days": 14.0, "apply": False}, read_only_transport=True)
            self.assertFalse(prune_ro["applied"])
            # Also verify worker itself blocks cache population on read-only actions even if populate_worker_cache=True.
            transport.ssh_call(host, "list", {"limit": 5, "project_id": ""}, read_only_transport=False)
            self.assertFalse((root / "cache").exists())

            # 3. Mutating call populates cache with full 64-char digest; subsequent read-only calls hit cache in 1 call!
            mrun.reset_mock()
            prune_mut = transport.ssh_call(host, "prune", {"days": 14.0, "apply": True})
            self.assertTrue(prune_mut["applied"])
            cached = list((root / "cache").glob("worker-*.py"))
            self.assertEqual(len(cached), 1)
            self.assertEqual(len(transport.worker_digest()), 64)

            # Standard Linux UPG 0o775 root directory (with 0o700 cache/) hits cache in 1 call!
            root.chmod(0o775)
            mrun.reset_mock()
            doc2 = transport.ssh_call(host, "doctor", {"path_layers": [], "check_cmds": []}, read_only_transport=True)
            self.assertEqual(doc2["status"], "ready")
            self.assertEqual(mrun.call_count, 1)  # pure cache hit!
            sent_payload = json.loads(mrun.call_args.kwargs["stdin"])
            self.assertEqual(len(sent_payload["worker_digest"]), 64)
            self.assertNotIn("script", sent_payload)

            # 4. Tampered cached worker fails SHA-256 verification and falls back cleanly (doctor remains read-only; mutating repairs).
            cached[0].write_text("# tampered\n")
            mrun.reset_mock()
            doc3 = transport.ssh_call(host, "doctor", {"path_layers": [], "check_cmds": []}, read_only_transport=True)
            self.assertEqual(doc3["status"], "ready")
            self.assertEqual(mrun.call_count, 2)
            self.assertEqual(cached[0].read_text(), "# tampered\n")

            mrun.reset_mock()
            prune_rep = transport.ssh_call(host, "prune", {"days": 14.0, "apply": True})
            self.assertTrue(prune_rep["applied"])
            self.assertEqual(mrun.call_count, 2)
            mrun.reset_mock()
            lst2 = transport.ssh_call(host, "list", {"limit": 5, "project_id": ""}, read_only_transport=True)
            self.assertEqual(lst2["runs"], [])
            self.assertEqual(mrun.call_count, 1)

            # 5. REMOTE_RUN_WORKER_CACHE=0 bypasses cache in 1 inline call.
            mrun.reset_mock()
            with mock.patch.dict(os.environ, {"REMOTE_RUN_WORKER_CACHE": "0"}):
                doc4 = transport.ssh_call(host, "doctor", {"path_layers": [], "check_cmds": []}, read_only_transport=True)
            self.assertEqual(doc4["status"], "ready")
            self.assertEqual(mrun.call_count, 1)
            self.assertIn("script", json.loads(mrun.call_args.kwargs["stdin"]))

    def test_sync_dry_run_uses_reuse_control_mode_on_existing_workspace(self):
        from remote_run_local import transfer

        repo = self.tmp / "repo_dry_ro"
        init_git_repo(repo)
        resolved = {
            "host": {"name": "box", "ssh": "sim-host", "root": "/tmp/rr"},
            "repo_root": str(repo),
            "config_path": str(repo / ".remote-run.toml"),
            "workspace": {
                "workdir": "/tmp/rr/projects/p/workspaces/default",
                "project_id": "p",
                "workspace_id": "default",
                "in_git": True,
                "shared_dir": "/tmp/rr/projects/p/shared",
                "rel_subdir": "",
                "root_commit": "",
            },
            "sync_policy": {"exclude": [], "preserve": [], "shared": [], "max_untracked_mib": 256},
        }
        with (
            mock.patch.object(transfer, "ssh_call", side_effect=[
                {"workdir": "/tmp/rr/projects/p/workspaces/default", "workspace_exists": True, "rsync": {}, "prev_synced_files": ["ghost.txt"]},
                {"pruned_ghost_files": ["ghost.txt"]},
            ]) as mssh,
            mock.patch.object(transfer, "build_ssh_argv", return_value=["ssh", "sim-host"]) as margv,
            mock.patch.object(transfer, "run_local", return_value=""),
        ):
            out = transfer.sync_workspace(repo, resolved, dry_run=True)
        self.assertEqual(out["would_prune_ghost"], ["ghost.txt"])
        self.assertEqual(mssh.call_count, 2)
        self.assertTrue(all(call.kwargs.get("read_only_transport") is True for call in mssh.call_args_list))
        margv.assert_called_once()
        self.assertEqual(margv.call_args.kwargs.get("control_mode"), "reuse")

    def test_no_sync_skips_prepare_workspace_and_run_local_kills_child_on_exit(self):
        self.hosts_file.write_text('schema_version = 2\ndefault_host = "box"\n[hosts.box]\nssh = "sim-host"\n')
        repo = self.tmp / "repo_nosync"
        init_git_repo(repo)
        (repo / ".remote-run.toml").write_text('schema_version = 2\nproject = "demo"\n[workspace]\nshared = ["data"]\n')
        receipt = {
            "run_id": "rr-ns-1", "status": "completed", "host": "box", "exit_code": 0,
            "reused": False, "active_runs_warning": ["rr-prev"],
        }
        with (
            mock.patch.object(svc, "workspace_lease", return_value=nullcontext(lambda: None)),
            mock.patch.object(svc, "ssh_call", return_value=dict(receipt)) as mssh,
        ):
            out = svc.op_exec(
                repo=repo, host="box", no_sync=True, argv=["true"], wait=0.0,
                run_id="rr-ns-1", config=self.hosts_file,
            )
        self.assertEqual(mssh.call_count, 1)
        self.assertEqual(mssh.call_args.args[1], "submit")
        self.assertEqual(mssh.call_args.args[2]["shared_dirs"], ["data"])
        self.assertEqual(out["active_runs_warning"], ["rr-prev"])

        # run_local (lease=None) must immediately kill its child on SystemExit/KeyboardInterrupt without hanging.
        pid_file = self.tmp / "child_pid.txt"
        t0 = time.monotonic()
        with self.assertRaises(SystemExit):
            def _raise_on_sigalrm(_sig, _frame):
                raise SystemExit(143)
            old_handler = signal.signal(signal.SIGALRM, _raise_on_sigalrm)
            try:
                signal.setitimer(signal.ITIMER_REAL, 0.25)
                transport.run_local([
                    sys.executable, "-c",
                    f"import os, time; open({str(pid_file)!r}, 'w').write(str(os.getpid())); time.sleep(30)",
                ], timeout=30)
            finally:
                signal.setitimer(signal.ITIMER_REAL, 0.0)
                signal.signal(signal.SIGALRM, old_handler)
        self.assertLess(time.monotonic() - t0, 2.5)
        if pid_file.exists():
            cpid = int(pid_file.read_text().strip())
            with self.assertRaises(ProcessLookupError):
                os.kill(cpid, 0)


if __name__ == "__main__":
    unittest.main()
