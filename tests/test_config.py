"""Unit tests for v2 three-layer configuration, bindings, service routing, and transport controls."""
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

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from tests._helpers import git, init_git_repo
from remote_run_local import config as cfg
from remote_run_local import service as svc
from remote_run_local.service import exec_ops as svc_exec
from remote_run_local import transfer, transport
from remote_run_local.worker import workspace as worker_ws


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

    def _write_single_box(self) -> None:
        self.hosts_file.write_text('schema_version = 2\ndefault_host = "box"\n[hosts.box]\nssh = "sim-host"\n')

    def test_v1_rejected_minimal_cpu_host_and_binding_endpoint_required(self):
        self.hosts_file.write_text('schema_version = 1\n[hosts.box]\nssh = "box"\n')
        with self.assertRaisesRegex(ValueError, "schema_version must be integer 2"):
            cfg.load_hosts_config(self.hosts_file)

        v1_repo = self.tmp / "v1-proj"
        v1_repo.mkdir()
        (v1_repo / ".remote-run.toml").write_text('schema_version = 1\nhost = "box"\n[share]\nhost = ["d=x"]\n')
        with self.assertRaisesRegex(ValueError, "schema_version must be integer 2"):
            cfg.load_project_config(v1_repo)

        self.hosts_file.write_text('schema_version = 2\n[hosts.cpu-box]\nssh = "user@cpu-box"\n')
        default_host, hosts = cfg.load_hosts_config(self.hosts_file)
        self.assertIsNone(default_host)
        self.assertIsNone(hosts["cpu-box"]["gpu"])
        self.assertEqual(hosts["cpu-box"]["root"], "~/.local/share/remote-run-v2")
        selected, origin = cfg.select_host_from_catalog(default_host, hosts)
        self.assertEqual((selected["name"], origin), ("cpu-box", "sole_host"))

        self.hosts_file.write_text('schema_version = 2\n[hosts.box]\nssh = "box"\ntoolsets = {}\n')
        with self.assertRaisesRegex(ValueError, "Unknown key.*toolsets"):
            cfg.load_hosts_config(self.hosts_file)

        bfile = cfg.binding_path("repo", "manual-check")
        bfile.parent.mkdir(parents=True, exist_ok=True)
        for bad_toml in (
            'schema_version = 2\n[hosts.gpu-box]\ngpus = [0]\n',
            'schema_version = 2\n[hosts.gpu-box]\npath = []\n',
        ):
            bfile.write_text(bad_toml)
            with self.assertRaisesRegex(ValueError, "host_endpoint"):
                cfg.load_binding("repo", "manual-check")

    def test_four_level_hierarchy_worktree_inheritance_and_endpoint_invalidation(self):
        self.hosts_file.write_text(
            'schema_version = 2\ndefault_host = "cpu-box"\n'
            '[hosts.cpu-box]\nssh = "cpu-ssh"\npath = ["/opt/cpu/bin"]\n'
            '[hosts.cpu-box.env]\nSHARED_KEY = "from-host"\nHOST_ONLY = "1"\n'
            '[hosts.gpu-box]\nssh = "gpu-ssh"\nroot = "/srv/rr-v2"\npath = ["/opt/gpu-global/bin"]\n'
            '[hosts.gpu-box.env]\nSHARED_KEY = "from-gpu-host"\n'
            '[hosts.gpu-box.gpu]\ndevices = [0, 1]\n'
        )
        main_repo = self.tmp / "repo-main"
        init_git_repo(main_repo)
        (main_repo / ".remote-run.toml").write_text(
            'schema_version = 2\nproject = "demo-proj"\npath = ["build/bin", "node_modules/.bin"]\n'
            '[env]\nSHARED_KEY = "from-project"\nPROJ_KEY = "p"\n'
            '[workspace]\nshared = ["tool-cache"]\n'
            '[sync]\nexclude = ["docs/generated/"]\npreserve = ["build", "target"]\nmax_untracked_mib = 128\n'
            '[pull]\nmax_file_mib = 5\nexclude = ["**/*.trace"]\n'
        )
        git(main_repo, "add", ".remote-run.toml")
        git(main_repo, "-c", "user.name=Test", "-c", "user.email=test@localhost", "commit", "-qm", "add config")
        wt_dir = self.tmp / "repo-wt-a"
        git(main_repo, "worktree", "add", "-q", "-b", "feat-a", str(wt_dir))

        svc.op_bind(
            main_repo, scope="repo", host="gpu-box", gpus=[0], note="Prebuilt toolchain ready",
            paths=["/opt/proj/bin"], env_vars={"SHARED_KEY": "from-repo-bind", "DATA_DIR": "/srv/data"},
            config=self.hosts_file,
        )
        svc.op_bind(
            wt_dir, scope="checkout", host="gpu-box", workspace="exp-a", gpus=[1],
            paths=["/opt/exp-a/bin"], env_vars={"SHARED_KEY": "from-co-bind"}, config=self.hosts_file,
        )
        with self.assertRaisesRegex(ValueError, "checkout-scoped"):
            svc.op_bind(main_repo, scope="repo", host="gpu-box", workspace="bad", config=self.hosts_file)

        res_main = cfg.resolve_effective_config(
            self.hosts_file, repo_dir=main_repo, cli_paths=["/opt/cli/bin"], cli_env={"CLI_KEY": "c"},
        )
        self.assertEqual((res_main["host"]["name"], res_main["workspace"]["project_id"], res_main["workspace"]["workspace_id"]), ("gpu-box", "demo-proj", "default"))
        self.assertEqual(res_main["workspace"]["workdir"], "/srv/rr-v2/projects/demo-proj/workspaces/default")
        self.assertEqual(res_main["workspace"]["shared_dir"], "/srv/rr-v2/projects/demo-proj/shared")
        self.assertEqual((res_main["gpus"], res_main["note"]), ([0], "Prebuilt toolchain ready"))
        self.assertEqual([p["entry"] for p in res_main["path_layers"]], ["/opt/cli/bin", "/opt/proj/bin", "build/bin", "node_modules/.bin", "/opt/gpu-global/bin"])
        self.assertEqual((res_main["config_env"]["SHARED_KEY"], res_main["config_env"]["DATA_DIR"]), ("from-repo-bind", "/srv/data"))

        res_wt = cfg.resolve_effective_config(self.hosts_file, repo_dir=wt_dir)
        self.assertEqual((res_wt["workspace"]["workspace_id"], res_wt["gpus"], res_wt["note"]), ("exp-a", [1], "Prebuilt toolchain ready"))
        self.assertEqual((res_wt["config_env"]["SHARED_KEY"], res_wt["config_env"]["DATA_DIR"]), ("from-co-bind", "/srv/data"))
        self.assertEqual([p["entry"] for p in res_wt["path_layers"]], ["/opt/exp-a/bin", "/opt/proj/bin", "build/bin", "node_modules/.bin", "/opt/gpu-global/bin"])

        # Switching host skips gpu-box host-bound fields while keeping portable checkout workspace.
        res_other = cfg.resolve_effective_config(self.hosts_file, repo_dir=wt_dir, cli_host="cpu-box")
        self.assertEqual((res_other["host"]["name"], res_other["gpus"], res_other["note"], res_other["workspace"]["workspace_id"]), ("cpu-box", [], "", "exp-a"))
        self.assertNotIn("DATA_DIR", res_other["config_env"])
        self.assertEqual((res_other["config_env"]["SHARED_KEY"], len(res_other["bindings"]["skipped"])), ("from-project", 2))

        rebound = svc.op_bind(wt_dir, scope="checkout", host="cpu-box", config=self.hosts_file)
        self.assertEqual((rebound["host"], rebound["workspace"], rebound["gpus"], rebound["path"], rebound["env_keys"], rebound["note"]), ("cpu-box", "exp-a", None, [], [], ""))

        # Endpoint change invalidates repo binding host-bound fields.
        self.hosts_file.write_text('schema_version = 2\ndefault_host = "gpu-box"\n[hosts.gpu-box]\nssh = "different-ssh-endpoint"\nroot = "/srv/rr-v2"\n[hosts.gpu-box.gpu]\ndevices = [0, 1]\n')
        res_ep = cfg.resolve_effective_config(self.hosts_file, repo_dir=main_repo)
        self.assertNotIn("DATA_DIR", res_ep["config_env"])
        self.assertEqual((res_ep["gpus"], len(res_ep["bindings"]["skipped"])), ([], 1))
        self.assertIn("endpoint", res_ep["bindings"]["skipped"][0]["reason"])

        view = cfg.redact_config_view(res_wt)
        self.assertEqual(view["environment"]["env_keys"]["SHARED_KEY"], {"value": "<redacted>", "origin": "checkout_binding"})
        self.assertEqual(view["environment"]["note"], "Prebuilt toolchain ready")

    def test_hosts_upsert_rm_multi_host_slot_bindings_venv_and_scoped_unbind(self):
        cold = svc.op_host_ls(config=self.hosts_file)
        self.assertEqual((cold["configured"], cold["hosts"], cold["default_host"]), (False, {}, None))

        h1 = svc.op_host_upsert("box1", ssh="ssh-box1", root="/srv/rr-v2", gpus=[0], paths=["~/.local/bin"], env_vars={"HF_HOME": "/srv/hf"}, note="12GB host", config=self.hosts_file)
        self.assertEqual((h1["created"], h1["default_host"], h1["note"]), (True, "box1", "12GB host"))
        h1_upd = svc.op_host_upsert("box1", add_paths=["/opt/tools/bin"], note="12GB host updated", config=self.hosts_file)
        self.assertEqual((h1_upd["created"], h1_upd["path"], h1_upd["gpu"]["devices"], h1_upd["env_keys"]), (False, ["~/.local/bin", "/opt/tools/bin"], [0], ["HF_HOME"]))

        h2 = svc.op_host_upsert("box2", ssh="ssh-box2", root="/data/rr-v2", gpus=[0, 1], note="24GB host", config=self.hosts_file)
        self.assertEqual(h2["default_host"], "box1")
        listed = svc.op_host_ls(config=self.hosts_file)
        self.assertEqual((listed["configured"], listed["hosts"]["box1"]["env"]["HF_HOME"], listed["hosts"]["box1"]["note"], listed["hosts"]["box2"]["note"]), (True, "<redacted>", "12GB host updated", "24GB host"))

        repo = self.tmp / "multi-host-repo"
        init_git_repo(repo)
        repo_ctx = cfg.resolve_repo_context(repo)
        # Default scope is 'repo' and --venv expands to <venv>/bin + VIRTUAL_ENV.
        b1 = svc.op_bind(repo, host="box1", gpus=[0], note="12GB venv", venv="/data/venv", env_vars={"DATA_DIR": "/data/ds1"}, config=self.hosts_file)
        self.assertEqual((b1["scope"], b1["path"]), ("repo", ["/data/venv/bin"]))
        self.assertIn("VIRTUAL_ENV", b1["env_keys"])
        b2 = svc.op_bind(repo, scope="repo", host="box2", gpus=[0, 1], note="24GB venv", paths=["/opt/heavy/bin"], env_vars={"DATA_DIR": "/srv/ds2"}, config=self.hosts_file)
        self.assertEqual((b2["host"], b2["default_host"], b2["bound_hosts"]), ("box2", "box1", ["box1", "box2"]))

        view1 = svc.op_bind_inspect(repo=repo, config=self.hosts_file)
        self.assertEqual((view1["host"]["name"], view1["host"]["note"], view1["environment"]["note"], view1["resources"]["gpus"]), ("box1", "12GB host updated", "12GB venv", [0]))
        self.assertEqual((view1["bound_hosts"]["box1"]["is_default"], view1["bound_hosts"]["box1"]["is_selected"], view1["bound_hosts"]["box2"]["is_selected"]), (True, True, False))
        self.assertEqual(view1["bound_hosts"]["box2"]["env_keys"], ["DATA_DIR"])

        res2 = cfg.resolve_effective_config(self.hosts_file, repo_dir=repo, cli_host="box2")
        self.assertEqual((res2["host"]["name"], res2["gpus"], res2["config_env"]["DATA_DIR"], res2["bindings"]["skipped"]), ("box2", [0, 1], "/srv/ds2", []))
        svc.op_bind(repo, scope="repo", host="box2", add_paths=["/opt/extra/bin"], config=self.hosts_file)
        self.assertEqual([p["entry"] for p in cfg.resolve_effective_config(self.hosts_file, repo_dir=repo, cli_host="box2")["path_layers"]], ["/opt/heavy/bin", "/opt/extra/bin"])
        svc.op_bind(repo, scope="repo", host="box2", replace=True, note="clean slot", config=self.hosts_file)
        res2_rep = cfg.resolve_effective_config(self.hosts_file, repo_dir=repo, cli_host="box2")
        self.assertEqual((res2_rep["note"], res2_rep["gpus"]), ("clean slot", []))
        self.assertNotIn("DATA_DIR", res2_rep["config_env"])
        self.assertEqual(cfg.resolve_effective_config(self.hosts_file, repo_dir=repo)["config_env"]["DATA_DIR"], "/data/ds1")

        b_def = svc.op_bind(repo, scope="repo", host="box2", default=True, config=self.hosts_file)
        self.assertEqual((b_def["default_host"], cfg.resolve_effective_config(self.hosts_file, repo_dir=repo)["host"]["name"]), ("box2", "box2"))
        ub = svc.op_bind_rm(repo, scope="repo", host="box2")
        self.assertEqual((ub["existed"], ub["file_deleted"]), (True, False))
        loaded = cfg.load_binding("repo", repo_ctx["repo_binding_key"])
        self.assertEqual((loaded["default_host"], list(loaded["hosts"])), ("", ["box1"]))

        # host rm removes entries cleanly and unlinks hosts.toml when last host is deleted.
        rm_miss = svc.op_host_rm("nonexistent", config=self.hosts_file)
        self.assertFalse(rm_miss["removed"])
        rm2 = svc.op_host_rm("box2", config=self.hosts_file)
        self.assertEqual((rm2["removed"], rm2["file_deleted"], rm2["default_host"]), (True, False, "box1"))
        rm1 = svc.op_host_rm("box1", config=self.hosts_file)
        self.assertEqual((rm1["removed"], rm1["file_deleted"], self.hosts_file.exists()), (True, True, False))

    def test_project_label_variants_submodule_and_separate_git_dir(self):
        main_repo = self.tmp / "alpha-main"
        init_git_repo(main_repo)
        wt_repo = self.tmp / "alpha-wt-custom"
        git(main_repo, "worktree", "add", "-q", "-b", "exp", str(wt_repo))
        main_ws = cfg.resolve_workspace_info(cfg.resolve_repo_context(main_repo), cfg.empty_project_config(), {"root": "~/.local/share/rr"})
        wt_ws = cfg.resolve_workspace_info(cfg.resolve_repo_context(wt_repo), cfg.empty_project_config(), {"root": "~/.local/share/rr"})
        self.assertEqual((main_ws["project_id"], main_ws["project_label"], wt_ws["project_label"]), (wt_ws["project_id"], "alpha-main", "alpha-main"))

        (main_repo / ".remote-run.toml").write_text('schema_version = 2\nproject = "named-proj"\n')
        self.assertEqual(cfg.resolve_workspace_info(cfg.resolve_repo_context(main_repo), cfg.load_project_config(main_repo), {"root": "~/.local/share/rr"})["project_label"], "named-proj")

        for checkout, git_dir, expected in (
            (self.tmp / "parent" / "submod", self.tmp / "parent" / ".git" / "modules" / "submod", "submod"),
            (self.tmp / "ext-checkout", self.tmp / "external-meta" / "gitdata", "ext-checkout"),
        ):
            checkout.mkdir(parents=True)
            git_dir.mkdir(parents=True)
            ctx = {"repo_root": checkout, "rel_subdir": "", "in_git": True, "git_dir": git_dir, "common_dir": git_dir, "is_linked_worktree": False}
            self.assertEqual(cfg.derive_project_identity(ctx, cfg.empty_project_config())[2], expected)

    def test_ssh_auth_hint_control_modes_evict_and_timeout_errors(self):
        with mock.patch.dict(os.environ, {}, clear=True):
            hint = transport._ssh_auth_hint(["ssh", "box"], 255, "Permission denied (publickey,password).")
            self.assertIn("SSH_AUTH_SOCK", hint)
            self.assertIn("IdentityFile", hint)
            self.assertNotIn("mcp", hint.lower())
        with mock.patch.dict(os.environ, {"SSH_AUTH_SOCK": str(self.tmp / "missing.sock")}, clear=True):
            self.assertIn("missing or unreachable socket", transport._ssh_auth_hint(["ssh", "box"], 255, "Permission denied (publickey)."))
        self.assertEqual(transport._ssh_auth_hint(["rsync", "a", "b"], 255, "Permission denied (publickey)."), "")

        ctl_dir = self.tmp / "s"
        host = {"name": "box", "ssh": "sim-host", "port": 2222}
        with mock.patch.dict(os.environ, {"REMOTE_RUN_SSH_CONTROL": "1"}), mock.patch.object(transport, "local_cache_dir", return_value=ctl_dir):
            argv_missing = transport.build_ssh_argv(host, control_mode="reuse")
            self.assertFalse(ctl_dir.exists())
            self.assertIn("ControlMaster=no", argv_missing)
            self.assertIn("ControlPath=none", argv_missing)
            self.assertFalse(transport.evict_ssh_control(host))

            ctl_dir.mkdir(parents=True)
            ctl_dir.chmod(0o700)
            argv_reuse = transport.build_ssh_argv(host, control_mode="reuse")
            self.assertIn("ControlMaster=no", argv_reuse)
            self.assertFalse(any(a.startswith("ControlPersist=") for a in argv_reuse))
            self.assertTrue(any(a.startswith("ControlPath=") and a != "ControlPath=none" for a in argv_reuse))
            self.assertIn("ControlPath=none", transport.build_ssh_argv(host, control_mode="none"))

            with mock.patch.object(transport.subprocess, "run", return_value=subprocess.CompletedProcess(["ssh"], 0)) as mrun:
                self.assertTrue(transport.evict_ssh_control(host))
            self.assertTrue({"-O", "exit", "sim-host"}.issubset(set(mrun.call_args.args[0])))

            with mock.patch.object(transport, "run_local", side_effect=subprocess.TimeoutExpired(["ssh"], 25)):
                with self.assertRaises(TimeoutError) as ctx:
                    transport.ssh_call(host, "doctor", {}, timeout=25, read_only_transport=True)
            self.assertIn("timed out after 25s", str(ctx.exception))
            self.assertIn("action=doctor", str(ctx.exception))
            self.assertNotIn("python3 -I -B", str(ctx.exception))

    def test_run_local_timeout_grandchild_pipe_and_signal_cleanup(self):
        pid_file = self.tmp / "grandchild.pid"
        script = (
            "import pathlib, subprocess, sys, time; "
            "p = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(20)'], "
            "stdout=sys.stdout, stderr=sys.stderr, start_new_session=True); "
            f"pathlib.Path({str(pid_file)!r}).write_text(str(p.pid)); time.sleep(20)"
        )
        t0 = time.monotonic()
        try:
            with self.assertRaises(subprocess.TimeoutExpired):
                transport.run_local([sys.executable, "-c", script], timeout=0.4)
            self.assertLess(time.monotonic() - t0, 4.0)
            self.assertTrue(pid_file.is_file())
        finally:
            if pid_file.is_file():
                with suppress(ValueError, OSError):
                    os.kill(int(pid_file.read_text().strip()), signal.SIGKILL)

        child_pid_file = self.tmp / "child_pid.txt"
        t1 = time.monotonic()
        with self.assertRaises(SystemExit):
            old_handler = signal.signal(signal.SIGALRM, lambda *_: (_ for _ in ()).throw(SystemExit(143)))
            try:
                signal.setitimer(signal.ITIMER_REAL, 0.25)
                transport.run_local([sys.executable, "-c", f"import os, time; open({str(child_pid_file)!r}, 'w').write(str(os.getpid())); time.sleep(20)"], timeout=20)
            finally:
                signal.setitimer(signal.ITIMER_REAL, 0.0)
                signal.signal(signal.SIGALRM, old_handler)
        self.assertLess(time.monotonic() - t1, 2.0)
        self.assertTrue(child_pid_file.is_file())
        with self.assertRaises(ProcessLookupError):
            os.kill(int(child_pid_file.read_text().strip()), 0)

    def test_op_run_lifecycle_leases_no_sync_unconfirmed_and_cancel_pull_guards(self):
        self._write_single_box()
        with self.assertRaisesRegex(ValueError, "--workspace cannot be used with --no-project"):
            svc.op_run(repo=None, no_project=True, no_sync=True, workspace="exp-a", argv=["true"], config=self.hosts_file)

        # Post-submit wait timeout preserves run_id + detached; lock_wait fast-return threshold.
        receipt = {"run_id": "rr-test-1", "host": "box", "status": "queued", "waiting_for_lock": True, "reused": False}
        with mock.patch.object(transport, "workspace_lease", return_value=nullcontext(lambda: None)) as mlease, \
             mock.patch.object(transport, "ssh_call", return_value=dict(receipt)), \
             mock.patch.object(svc_exec, "wait_for_status", side_effect=subprocess.TimeoutExpired(["ssh"], 75)):
            out = svc.op_run(repo=None, no_project=True, no_sync=True, argv=["true"], run_id="rr-test-1", wait=15.0, config=self.hosts_file)
        self.assertEqual((out["run_id"], out["host"], out["detached"]), ("rr-test-1", "box", True))
        self.assertIn("timed out", out["wait_error"])
        self.assertIn("rr-test-1", out["next_action"])
        mlease.assert_not_called()

        with mock.patch.object(transport, "workspace_lease", return_value=nullcontext(lambda: None)) as mlease, \
             mock.patch.object(transport, "ssh_call", return_value=dict(receipt)), \
             mock.patch.object(svc_exec, "wait_for_status", return_value=dict(receipt)) as mwait:
            svc.op_run(repo=None, no_project=True, no_sync=True, remote_dir="/tmp/existing", argv=["true"], run_id="rr-adhoc-2", wait=0.0, config=self.hosts_file)
            mlease.assert_called_once_with(mock.ANY, "/tmp/existing")
            svc.op_run(repo=None, no_project=True, no_sync=True, argv=["true"], wait=15.0, config=self.hosts_file)
            self.assertEqual(mwait.call_args.kwargs["return_on_lock_wait_sec"], 3.0)
            svc.op_run(repo=None, no_project=True, no_sync=True, argv=["true"], wait=2.0, config=self.hosts_file)
            self.assertIsNone(mwait.call_args.kwargs["return_on_lock_wait_sec"])

        # Submit transport failure reports unconfirmed; clean worker refusal passes through verbatim.
        with mock.patch.object(transport, "ssh_call", side_effect=RuntimeError("ssh exited 255: connection dropped")):
            with self.assertRaises(RuntimeError) as ctx:
                svc.op_run(host="box", no_project=True, no_sync=True, argv=["true"], run_id="rr-unconf", config=self.hosts_file)
        self.assertTrue(all(tok in str(ctx.exception) for tok in ("rr-unconf", "box", "unconfirmed")))
        with mock.patch.object(transport, "ssh_call", side_effect=RuntimeError("ssh exited 1: remote-run: clean worker refusal")):
            with self.assertRaises(RuntimeError) as ctx2:
                svc.op_run(host="box", no_project=True, no_sync=True, argv=["true"], run_id="rr-ref", config=self.hosts_file)
        self.assertEqual(str(ctx2.exception), "ssh exited 1: remote-run: clean worker refusal")

        # --no-sync skips prepare_workspace and passes shared_dirs directly to submit.
        repo = self.tmp / "repo_nosync"
        init_git_repo(repo)
        (repo / ".remote-run.toml").write_text('schema_version = 2\nproject = "demo"\n[workspace]\nshared = ["data"]\n')
        with mock.patch.object(transport, "workspace_lease", return_value=nullcontext(lambda: None)), \
             mock.patch.object(transport, "ssh_call", return_value={"run_id": "rr-ns", "status": "completed", "host": "box", "exit_code": 0, "reused": False, "active_runs_warning": ["rr-prev"]}) as mssh:
            ns_out = svc.op_run(repo=repo, host="box", no_sync=True, argv=["true"], wait=0.0, run_id="rr-ns", config=self.hosts_file)
        self.assertEqual((mssh.call_count, mssh.call_args.args[1], mssh.call_args.args[2]["shared_dirs"], ns_out["active_runs_warning"]), (1, "submit", ["data"], ["rr-prev"]))

        # op_cancel grace_sec & op_pull shared:<rel> validation.
        with mock.patch.object(transport, "ssh_call", side_effect=[
            {"runs": []},
            {"run_id": "rr-c1", "status": "cancelled"},
            {"runs": []},
            {"run_id": "rr-c1", "status": "cancelled"},
        ]) as mssh:
            svc.op_cancel("rr-c1", grace_sec=25.0, config=self.hosts_file)
            self.assertEqual((mssh.call_args.args[2], mssh.call_args.kwargs["timeout"]), ({"run_id": "rr-c1", "grace_sec": 25.0}, 60.0))
            svc.op_cancel("rr-c1", grace_sec=45.0, config=self.hosts_file)
            self.assertEqual(mssh.call_args.kwargs["timeout"], 75.0)
        for bad_grace in (-0.5, 61.0, True):
            with self.assertRaisesRegex(ValueError, "between 0 and 60"):
                svc.op_cancel("rr-c1", grace_sec=bad_grace, config=self.hosts_file)
        dest = self.tmp / "out_pull_sh"
        for target_arg, kwargs, needle in (
            ("shared:m.json", {}, "requires a project"),
            ("shared:m.json", {"repo": repo, "artifacts": ["a.txt"]}, "require a run_id"),
            ("shared:m.json", {"repo": repo, "paths": ["out.txt"]}, "require a run_id"),
            ("shared:m.json", {"repo": repo, "max_file_mib": 5}, "require a run_id"),
        ):
            with self.assertRaisesRegex(ValueError, needle):
                svc.op_pull(target_arg, dest, config=self.hosts_file, **kwargs)

    def test_op_logs_wait_retry_continuation_and_day0_ephemeral_ssh(self):
        self._write_single_box()
        for kwargs, needle in (
            ({"wait": "done", "follow": True}, "cannot be combined"),
            ({"retry_window": 30}, "requires bare --wait"),
            ({"wait": 5.0, "retry_window": 10}, "requires bare --wait"),
            ({"wait": "done", "retry_window": -1}, "finite non-negative"),
            ({"wait": -2.0}, "finite non-negative"),
            ({"offset": -1}, "non-negative integer"),
        ):
            with self.assertRaisesRegex(ValueError, needle):
                svc.op_logs("rr-u1", config=self.hosts_file, **kwargs)

        # Permanent errors fail immediately without eviction/sleep.
        for perm_err in (
            RuntimeError("ssh exited 1: remote-run: No such run: rr-missing"),
            RuntimeError("ssh exited 255: Permission denied (publickey)."),
        ):
            with mock.patch.object(svc_exec, "wait_for_status", side_effect=perm_err) as mwait, \
                 mock.patch.object(transport, "evict_ssh_control") as mevict, \
                 mock.patch.object(svc_exec.time, "sleep") as msleep:
                with self.assertRaises(RuntimeError):
                    svc.op_logs("rr-20261220T000000-perm0001", wait="done", config=self.hosts_file)
            self.assertEqual((mwait.call_count, mevict.call_count, msleep.call_count), (1, 0, 0))

        # Transient errors evict, back off exponentially (2, 4, 8), and recover; retry_window caps retries.
        seq = [
            TimeoutError("ssh to 'box' timed out after 60s"),
            RuntimeError("ssh exited 255: Connection timed out"),
            OSError("No route to host"),
            {"run_id": "rr-20261220T000000-ok000001", "status": "completed", "exit_code": 0, "detached": False},
        ]
        with mock.patch.object(svc_exec, "wait_for_status", side_effect=seq) as mwait, \
             mock.patch.object(transport, "evict_ssh_control") as mevict, \
             mock.patch.object(svc_exec.time, "sleep") as msleep:
            out = svc.op_logs("rr-20261220T000000-ok000001", wait="done", retry_window=600, config=self.hosts_file)
        self.assertEqual((out["status"], mwait.call_count, mevict.call_count), ("completed", 4, 3))
        self.assertEqual([c.args[0] for c in msleep.call_args_list], [2.0, 4.0, 8.0])

        with mock.patch.object(svc_exec, "wait_for_status", side_effect=TimeoutError("still down")) as mwait, \
             mock.patch.object(transport, "evict_ssh_control"), \
             mock.patch.object(svc_exec.time, "sleep") as msleep, \
             mock.patch.object(svc_exec.time, "monotonic", side_effect=[100.0, 105.0, 125.0]):
            with self.assertRaises(TimeoutError):
                svc.op_logs("rr-20261220T000000-drop0001", wait="done", retry_window=20, config=self.hosts_file)
        self.assertEqual((mwait.call_count, msleep.call_count), (3, 2))

        # Continuation command hygiene, queued details, control-char stripping, and --config propagation.
        msg = svc.continuation({"name": "box"}, "rr-c1")
        for tok in ("logs rr-c1 -f", "logs rr-c1 --wait --json", "cancel rr-c1"):
            self.assertIn(tok, msg)
        queued = svc.continuation({"name": "gpu-b"}, "rr-q1", state={"status": "queued", "waiting_for_lock": True, "blocked_by_runs": ["rr-prev"]}, other_bound_hosts=["gpu-a"])
        self.assertTrue(all(tok in queued for tok in ("Queued waiting for GPU lock (held by rr-prev)", "Other bound host(s) for this repo: gpu-a", "remote-run host doctor --all")))
        self.assertNotIn("Other bound host", svc.continuation({"name": "gpu-b"}, "rr-q1", state={"status": "queued", "waiting_for_lock": True, "blocked_by_runs": ["rr-prev"]}, other_bound_hosts=()))
        rich = svc.continuation(
            {"name": "gpu-b"}, "rr-q1",
            state={"status": "queued", "waiting_for_lock": True, "blocked_by_runs": ["rr-b1"], "blocked_by_details": [
                {"run_id": "rr-b1", "status": "running", "project_id": "p-abc", "project_label": "other\x1b-proj", "git_branch": "feat/x\nline2", "elapsed_sec": 305, "argv": ["SECRET_SHOULD_NOT_SHOW"]}
            ]},
            other_bound_hosts=["gpu-a"],
        )
        self.assertIn("rr-b1 [other-proj/feat/xline2, running 5m]", rich)
        self.assertNotIn("SECRET_SHOULD_NOT_SHOW", rich)
        self.assertNotIn("\x1b", rich)
        custom_cfg = self.tmp / "custom_env_hosts.toml"
        with mock.patch.dict(os.environ, {"REMOTE_RUN_CONFIG": str(custom_cfg), "XDG_CONFIG_HOME": str(self.tmp / "xdg_cont")}):
            cont_custom = svc.continuation({"name": "gpu-a"}, "rr-c1", config_path=custom_cfg)
        self.assertIn("--config", cont_custom)
        self.assertIn(str(custom_cfg), cont_custom)

        # Day-0 zero-config ~/.ssh/config passthrough works with NO hosts.toml (and never writes hosts.toml).
        missing_cfg = self.tmp / "day0" / "hosts.toml"
        res_day0 = cfg.resolve_effective_config(missing_cfg, cli_host="alice@gpu-box")
        self.assertEqual((res_day0["host"]["ssh"], res_day0["host"]["name"], res_day0["host_origin"], res_day0["host"]["ephemeral"]), ("alice@gpu-box", "gpu-box", "ephemeral_ssh", True))
        self.assertFalse(missing_cfg.exists())
        with self.assertRaisesRegex(ValueError, "host add --probe alice@gpu-box"):
            cfg.resolve_effective_config(missing_cfg, cli_host="alice@gpu-box", cli_gpus=[0])

        # Tunnel spec validation enforces loopback-only 127.0.0.1 forwards.
        self.assertEqual(svc.parse_tunnel_spec("6006"), (6006, 6006))
        self.assertEqual(svc.parse_tunnel_spec("8080:6006"), (8080, 6006))
        for bad_spec in ("", "0", "70000", "0.0.0.0:6006:6006", "abc"):
            with self.assertRaises(ValueError):
                svc.parse_tunnel_spec(bad_spec)
        t_dry = svc.op_tunnel(["6006", "8888:8889"], host="alice@gpu-box", dry_run=True, config=missing_cfg)
        self.assertEqual(t_dry["status"], "dry_run")
        self.assertIn("127.0.0.1:6006:127.0.0.1:6006", t_dry["argv"])
        self.assertIn("127.0.0.1:8888:127.0.0.1:8889", t_dry["argv"])
        self.assertNotIn("ClearAllForwardings=yes", t_dry["argv"])

    def test_op_doctor_fleet_sorting_isolation_agreement_check_paths_and_eviction(self):
        svc.op_host_upsert("alpha", ssh="ssh-alpha", gpus=[0, 1], note="WSL2 host", default=True, config=self.hosts_file)
        svc.op_host_upsert("beta", ssh="ssh-beta", gpus=[0], note="Beta 32GB", config=self.hosts_file)
        svc.op_host_upsert("broken", ssh="ssh-broken", gpus=[0], note="Broken cfg", config=self.hosts_file)
        svc.op_host_upsert("dead", ssh="ssh-dead", gpus=[0], note="Dead host", config=self.hosts_file)
        repo = self.tmp / "fleet-repo"
        init_git_repo(repo)
        svc.op_bind(repo, scope="repo", host="alpha", gpus=[0], note="Valid Repo Note", env_vars={"DATA_SECRET": "/secret/p", "BAD_REL": "relative/path"}, config=self.hosts_file)
        svc.op_bind(repo, scope="repo", host="beta", gpus=[0], default=True, note="Beta Note", env_vars={"DATA_SECRET": "/secret/p2"}, config=self.hosts_file)

        with self.assertRaisesRegex(ValueError, "explicit host"):
            svc.op_doctor(all_hosts=True, host="alpha", config=self.hosts_file)

        ctx = cfg.resolve_repo_context(repo)
        cfg.write_private_text(cfg.binding_path("checkout", ctx["checkout_binding_key"]), (
            'schema_version = 2\n'
            '[hosts.alpha]\nhost_endpoint = "ssh-old|22|/old"\nnote = "STALE CHECKOUT NOTE"\ngpus = [1]\n'
            '[hosts.broken]\nhost_endpoint = "ssh-broken||~/.local/share/remote-run-v2"\ngpus = [1]\n'
        ))
        caller_pid = cfg.resolve_effective_config(self.hosts_file, repo_dir=repo, cli_host="beta")["workspace"]["project_id"]
        seen_payloads: dict[str, list] = {}

        def fake_doctor(host_cfg, action, payload, **kwargs):
            self.assertEqual(action, "doctor")
            seen_payloads[host_cfg["name"]] = payload.get("check_paths", [])
            if host_cfg["name"] == "dead":
                raise RuntimeError("ssh exited 255")
            if host_cfg["name"] == "alpha":
                return {
                    "status": "ready", "workspace_state": "ready",
                    "resources": {"is_wsl2": True, "cpu_count": 16, "ram_available_gib": 20.0, "active_runs": 1},
                    "active_run_details": [{"run_id": "rr-foreign", "status": "running", "project_id": "p-other999", "elapsed_sec": 60}, {"run_id": "rr-adhoc", "status": "running"}],
                    "gpu": {"configured_devices": [0, 1], "idle_gpu_count": 1, "gpu_idle": True, "observed": [
                        {"index": 0, "name": "GPU-A", "memory_free_mib": None, "memory_used_mib": None, "memory_mib": 32607, "utilization_gpu_pct": None, "locked_by_runs": [], "lock_free": True},
                    ]},
                    "path_checks": [{"input": "env:DATA_SECRET/v1", "ok": True, "exists": True, "kind": "dir", "non_empty": True}],
                }
            return {
                "status": "ready", "workspace_state": "pending",
                "resources": {"is_wsl2": False, "cpu_count": 8, "ram_available_gib": 10.0, "active_runs": 2},
                "active_run_details": [{"run_id": "rr-same", "status": "running", "project_id": caller_pid, "elapsed_sec": 120}],
                "gpu": {"configured_devices": [0], "idle_gpu_count": 0, "gpu_idle": False, "observed": [
                    {"index": 0, "name": "GPU-B", "memory_free_mib": 2000, "memory_used_mib": 10000, "memory_mib": 12288, "utilization_gpu_pct": 85, "locked_by_runs": ["rr-same"]},
                ]},
                "path_checks": [{"input": "env:DATA_SECRET/v1", "ok": True, "exists": True, "kind": "dir", "non_empty": True}],
            }

        orig_git = cfg.git_query
        git_calls = 0

        def count_git(*a, **kw):
            nonlocal git_calls
            git_calls += 1
            return orig_git(*a, **kw)

        with mock.patch.object(transport, "ssh_call", side_effect=fake_doctor), mock.patch.object(cfg, "git_query", side_effect=count_git):
            fleet = svc.op_doctor(repo=repo, all_hosts=True, check_paths=["env:DATA_SECRET/v1", "env:DATA_SECRET", "env:MISSING_VAR", "env:BAD_REL"], config=self.hosts_file)
            fleet_payloads = dict(seen_payloads)
            git_count = git_calls
            single_alpha = svc.op_doctor(repo=repo, host="alpha", config=self.hosts_file)

        self.assertLessEqual(git_count, 3)
        self.assertNotIn("_exec_failed", fleet)
        self.assertNotIn("advisory", fleet)
        self.assertNotIn("/secret/p", json.dumps(fleet))
        self.assertEqual((fleet["default_host"], fleet["project_id"], single_alpha["project_id"], single_alpha["note"]), ("beta", caller_pid, caller_pid, "Valid Repo Note"))
        self.assertEqual([h["host"] for h in fleet["hosts"][:2]], ["beta", "alpha"])  # default bound first, then bound
        by_host = {h["host"]: h for h in fleet["hosts"]}
        self.assertEqual((by_host["alpha"]["binding_note"], by_host["alpha"]["bound_gpus"], by_host["alpha"]["configured_devices"], by_host["alpha"]["is_wsl2"], by_host["alpha"]["workspace_state"], by_host["alpha"]["idle_gpu_count"]), ("Valid Repo Note", [0], [0, 1], True, "ready", 1))
        self.assertEqual((by_host["alpha"]["gpus"][0]["memory_used_mib"], by_host["alpha"]["gpus"][0]["utilization_gpu_pct"]), (None, None))
        self.assertIs(by_host["alpha"]["active_run_details"][0]["same_project"], False)
        self.assertNotIn("same_project", by_host["alpha"]["active_run_details"][1])
        self.assertIs(by_host["beta"]["active_run_details"][0]["same_project"], True)
        self.assertEqual((by_host["broken"]["status"], by_host["broken"]["configured_devices"]), ("config_error", [0]))
        self.assertIn("not in hosts.broken.gpu.devices", by_host["broken"]["error"])
        self.assertEqual((by_host["dead"]["status"], by_host["dead"]["bound"]), ("unreachable", False))
        self.assertEqual(fleet_payloads["alpha"], [
            {"input": "env:DATA_SECRET/v1", "resolved": "/secret/p/v1"},
            {"input": "env:DATA_SECRET", "resolved": "/secret/p"},
            {"input": "env:MISSING_VAR", "error": "env_unset:MISSING_VAR"},
            {"input": "env:BAD_REL", "error": "env_invalid_path:BAD_REL"},
        ])
        self.assertEqual(fleet_payloads["beta"][-1], {"input": "env:BAD_REL", "error": "env_unset:BAD_REL"})

        with mock.patch.object(transport, "ssh_call", side_effect=fake_doctor):
            host_only = svc.op_doctor(all_hosts=True, config=self.hosts_file)
        self.assertNotIn("project_id", host_only)
        for h_entry in host_only["hosts"]:
            for run_row in h_entry.get("active_run_details") or []:
                self.assertNotIn("same_project", run_row)
        with mock.patch.object(transport, "ssh_call", side_effect=RuntimeError("offline")):
            self.assertTrue(svc.op_doctor(repo=repo, all_hosts=True, config=self.hosts_file)["_exec_failed"])

        # _doctor_ssh_call retries ONCE with control_mode="none" when eviction succeeds or mux socket persists.
        with mock.patch.object(transport, "ssh_call", side_effect=[TimeoutError("timed out"), {"status": "ready"}]) as mssh, \
             mock.patch.object(transport, "evict_ssh_control", return_value=True) as mevict:
            res = svc._doctor_ssh_call({"name": "alpha", "ssh": "ssh-alpha"}, {"check_cmds": []}, timeout=12, first_timeout=9.0)
        self.assertEqual((res["status"], mssh.call_count, mssh.call_args_list[0].kwargs["timeout"], mssh.call_args_list[1].kwargs["control_mode"]), ("ready", 2, 9.0, "none"))
        self.assertLessEqual(mssh.call_args_list[1].kwargs["timeout"], 12.1)
        mevict.assert_called_once()
        with mock.patch.object(transport, "ssh_call", side_effect=TimeoutError("timed out")) as mssh, \
             mock.patch.object(transport, "evict_ssh_control", return_value=False) as mevict2:
            with self.assertRaises(TimeoutError):
                svc._doctor_ssh_call({"name": "alpha", "ssh": "ssh-alpha"}, {"check_cmds": []})
        self.assertEqual(mssh.call_count, 1)
        mevict2.assert_called_once()

    def test_run_index_lookup_and_if_busy_fail(self):
        self.hosts_file.write_text(
            'schema_version = 2\ndefault_host = "box-a"\n'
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

        with mock.patch.object(transport, "local_cache_dir", return_value=state_dir):
            old_cwd = Path.cwd()
            try:
                os.chdir(self.hosts_file.parent)
                svc._record_run_host("rr-on-b", "box-b", Path(self.hosts_file.name), "p-demo")
            finally:
                os.chdir(old_cwd)
            with mock.patch.object(transport, "ssh_call", return_value={"run_id": "rr-on-b", "status": "completed"}) as mssh:
                svc.op_logs("rr-on-b", repo=repo, config=self.hosts_file)
                self.assertEqual(mssh.call_args.args[0]["name"], "box-b")
                svc.op_cancel("rr-on-b", repo=repo, config=self.hosts_file)
                self.assertEqual(mssh.call_args.args[0]["name"], "box-b")
                svc.op_logs("rr-on-b", host="box-a", repo=repo, config=self.hosts_file)
                self.assertEqual(mssh.call_args.args[0]["name"], "box-a")

            self.assertEqual(svc._select_host_for_run_op(self.hosts_file, "", repo, run_id="rr-on-b")[0]["name"], "box-b")
            _, other_cat = cfg.load_hosts_config(other_hosts)
            self.assertIsNone(svc._lookup_run_host("rr-on-b", other_hosts, other_cat))

            for idx in range(505):
                svc._record_run_host(f"r-{idx:03d}", "box-b", self.hosts_file, "p-demo")
            svc._record_run_host("r-010", "box-a", self.hosts_file, "p-demo")
            idx_lines = (state_dir / "run-index.jsonl").read_text().splitlines()
            self.assertEqual((len(idx_lines), json.loads(idx_lines[-1])["run_id"]), (500, "r-010"))
            _, cat_hosts = cfg.load_hosts_config(self.hosts_file)
            self.assertIsNone(svc._lookup_run_host("r-000", self.hosts_file, cat_hosts))
            self.assertEqual((svc._lookup_run_host("r-005", self.hosts_file, cat_hosts), svc._lookup_run_host("r-010", self.hosts_file, cat_hosts)), ("box-b", "box-a"))

        sym_state = self.tmp / "sym_state"
        sym_state.symlink_to(state_dir)
        with mock.patch.object(transport, "local_cache_dir", return_value=sym_state):
            self.assertIsNone(svc._lookup_run_host("r-010", self.hosts_file, cfg.load_hosts_config(self.hosts_file)[1]))

        with mock.patch.object(transport, "ssh_call", return_value={"busy": True, "reason": "gpu_busy", "busy_gpus": [0]}) as mchk, \
             mock.patch.object(transfer, "sync_workspace", side_effect=AssertionError("must not sync when busy")):
            busy_res = svc.op_run(repo=repo, host="box-a", argv=["true"], if_busy="fail", config=self.hosts_file)
        self.assertEqual((busy_res["status"], busy_res["_exec_failed"], mchk.call_args.args[1]), ("busy", True, "check_gpu_locks"))

        with mock.patch.object(transport, "ssh_call", return_value={"busy": True, "reason": "workspace_active", "active_workdir_runs": ["rr-live"]}) as mchk_cpu, \
             mock.patch.object(transfer, "sync_workspace", side_effect=AssertionError("must not sync when workspace active")):
            busy_cpu = svc.op_run(repo=repo, host="box-a", no_gpu=True, argv=["true"], if_busy="fail", config=self.hosts_file)
        self.assertEqual((busy_cpu["status"], busy_cpu["reason"], busy_cpu["_exec_failed"], mchk_cpu.call_args.args[1], mchk_cpu.call_args.args[2]["check_active_workdir"]), ("busy", "workspace_active", True, "check_gpu_locks", True))

    def test_worker_cache_fast_path_tamper_fallback_and_readonly_sync_dry_run(self):
        root = self.tmp / "wcache_root"
        fake_bin = self.tmp / "wcache_bin"
        fake_bin.mkdir(parents=True)
        for tool in ("bash", "tmux", "rsync"):
            tp = fake_bin / tool
            tp.write_text("#!/bin/sh\nexit 0\n")
            tp.chmod(0o755)
        host = {"name": "box", "ssh": "sim-host", "root": str(root), "path": [str(fake_bin)]}

        def sim_run_local(argv, *, stdin=None, **kwargs):
            p = subprocess.run(["/bin/sh", "-c", argv[argv.index("sim-host") + 1]], input=stdin, capture_output=True, text=True, check=False)
            if p.returncode:
                raise RuntimeError(f"ssh exited {p.returncode}: {p.stderr}")
            return p.stdout.strip()

        with mock.patch.object(transport, "run_local", side_effect=sim_run_local) as mrun:
            doc = transport.ssh_call(host, "doctor", {"path_layers": [], "check_cmds": []}, read_only_transport=True)
            self.assertEqual((doc["root_state"], root.exists(), mrun.call_count), ("pending", False, 2))

            worker_ws.ensure_root_owned(root)
            mrun.reset_mock()
            self.assertEqual(transport.ssh_call(host, "list", {"limit": 5, "project_id": ""}, read_only_transport=True)["runs"], [])
            self.assertFalse(transport.ssh_call(host, "prune", {"days": 14.0, "apply": False}, read_only_transport=True)["applied"])
            transport.ssh_call(host, "list", {"limit": 5, "project_id": ""}, read_only_transport=False)
            self.assertFalse((root / "cache").exists())

            mrun.reset_mock()
            self.assertTrue(transport.ssh_call(host, "prune", {"days": 14.0, "apply": True})["applied"])
            cached = list((root / "cache").glob("worker-*.py"))
            self.assertEqual((len(cached), len(transport.worker_digest())), (1, 64))

            root.chmod(0o775)
            mrun.reset_mock()
            self.assertEqual(transport.ssh_call(host, "doctor", {"path_layers": [], "check_cmds": []}, read_only_transport=True)["status"], "ready")
            self.assertEqual(mrun.call_count, 1)
            sent_payload = json.loads(mrun.call_args.kwargs["stdin"])
            self.assertEqual(len(sent_payload["worker_digest"]), 64)
            self.assertNotIn("script", sent_payload)

            cached[0].write_text("# tampered\n")
            mrun.reset_mock()
            self.assertEqual(transport.ssh_call(host, "doctor", {"path_layers": [], "check_cmds": []}, read_only_transport=True)["status"], "ready")
            self.assertEqual((mrun.call_count, cached[0].read_text()), (2, "# tampered\n"))

            mrun.reset_mock()
            self.assertTrue(transport.ssh_call(host, "prune", {"days": 14.0, "apply": True})["applied"])
            self.assertEqual(mrun.call_count, 2)
            mrun.reset_mock()
            self.assertEqual(transport.ssh_call(host, "list", {"limit": 5, "project_id": ""}, read_only_transport=True)["runs"], [])
            self.assertEqual(mrun.call_count, 1)

            mrun.reset_mock()
            with mock.patch.dict(os.environ, {"REMOTE_RUN_WORKER_CACHE": "0"}):
                self.assertEqual(transport.ssh_call(host, "doctor", {"path_layers": [], "check_cmds": []}, read_only_transport=True)["status"], "ready")
            self.assertEqual(mrun.call_count, 1)
            self.assertIn("script", json.loads(mrun.call_args.kwargs["stdin"]))

        # sync_workspace --dry-run stays strictly read-only with control_mode="reuse".
        repo = self.tmp / "repo_dry_ro"
        init_git_repo(repo)
        resolved = {
            "host": {"name": "box", "ssh": "sim-host", "root": "/tmp/rr"},
            "repo_root": str(repo), "config_path": str(repo / ".remote-run.toml"),
            "workspace": {"workdir": "/tmp/rr/projects/p/workspaces/default", "project_id": "p", "workspace_id": "default", "in_git": True, "shared_dir": "/tmp/rr/projects/p/shared", "rel_subdir": "", "root_commit": ""},
            "sync_policy": {"exclude": [], "preserve": [], "shared": [], "max_untracked_mib": 256},
        }
        with mock.patch.object(transfer, "ssh_call", side_effect=[
            {"workdir": "/tmp/rr/projects/p/workspaces/default", "workspace_exists": True, "rsync": {}, "prev_synced_files": ["ghost.txt"]},
            {"pruned_ghost_files": ["ghost.txt"]},
        ]) as mssh, mock.patch.object(transfer, "build_ssh_argv", return_value=["ssh", "sim-host"]) as margv, mock.patch.object(transfer, "run_local", return_value=""):
            out = transfer.sync_workspace(repo, resolved, dry_run=True)
        margv.assert_called_once()
        self.assertEqual((out["would_prune_ghost"], mssh.call_count, margv.call_args.kwargs["control_mode"]), (["ghost.txt"], 2, "reuse"))
        self.assertTrue(all(call.kwargs.get("read_only_transport") is True for call in mssh.call_args_list))

    def test_s3_transport_hardening_evict_stale_sock_and_tail_bytes_bounds(self):
        import socket as sock_mod

        # L4: ForwardX11=no in SSH_BASE.
        self.assertIn("ForwardX11=no", transport.SSH_BASE)

        # H6: run_local keeps polling lease after BrokenPipeError on stdin and supports binary UTF-8.
        polls = 0
        def tick():
            nonlocal polls
            polls += 1
        out = transport.run_local(
            [sys.executable, "-c", "import sys, time; sys.stdin.close(); time.sleep(0.35); print('ok-utf8-中文')"],
            stdin="x" * (256 * 1024),
            timeout=5,
            lease=tick,
        )
        self.assertEqual(out, "ok-utf8-中文")
        self.assertGreaterEqual(polls, 3)

        # M2: evict_ssh_control unlinks stale non-connectable socket via ssh -G, refuses live socket.
        ctl_dir = self.tmp / "ctl_s3"
        ctl_dir.mkdir(mode=0o700)
        stale_sock = ctl_dir / "cm-stale"
        live_sock = ctl_dir / "cm-live"
        with sock_mod.socket(sock_mod.AF_UNIX, sock_mod.SOCK_STREAM) as s_stale:
            s_stale.bind(str(stale_sock))
        s_live = sock_mod.socket(sock_mod.AF_UNIX, sock_mod.SOCK_STREAM)
        s_live.bind(str(live_sock))
        s_live.listen(1)
        try:
            host = {"name": "box", "ssh": "sim-host"}
            with mock.patch.dict(os.environ, {"REMOTE_RUN_SSH_CONTROL": "1"}), \
                 mock.patch.object(transport, "local_cache_dir", return_value=ctl_dir):
                def fake_subproc_stale(argv, **kw):
                    if "-O" in argv:
                        return subprocess.CompletedProcess(argv, 255, b"", b"mux dead")
                    return subprocess.CompletedProcess(argv, 0, f"controlpath {stale_sock}\n", "")
                with mock.patch.object(transport.subprocess, "run", side_effect=fake_subproc_stale):
                    self.assertTrue(transport.evict_ssh_control(host))
                self.assertFalse(stale_sock.exists())

                def fake_subproc_live(argv, **kw):
                    if "-O" in argv:
                        return subprocess.CompletedProcess(argv, 255, b"", b"timeout")
                    return subprocess.CompletedProcess(argv, 0, f"controlpath {live_sock}\n", "")
                with mock.patch.object(transport.subprocess, "run", side_effect=fake_subproc_live):
                    self.assertFalse(transport.evict_ssh_control(host))
                self.assertTrue(live_sock.exists())
        finally:
            s_live.close()

        # H6 + M2: run_local PGID timeout cleanup kills background descendants even after leader exits.
        bg_pid_file = self.tmp / "bg_desc.pid"
        bg_cmd = (
            "import pathlib, signal, subprocess, sys; "
            "c = subprocess.Popen([sys.executable, '-c', 'import signal, time; signal.signal(signal.SIGTERM, signal.SIG_IGN); time.sleep(20)'], "
            "stdout=sys.stdout, stderr=sys.stderr); "
            f"pathlib.Path({str(bg_pid_file)!r}).write_text(str(c.pid))"
        )
        with self.assertRaises(subprocess.TimeoutExpired):
            transport.run_local([sys.executable, "-c", bg_cmd], timeout=0.4)
        self.assertTrue(bg_pid_file.is_file())
        with self.assertRaises(ProcessLookupError):
            os.kill(int(bg_pid_file.read_text().strip()), 0)

        # H7: service logs/run reject tail_bytes <= 0 and > MAX_LOG_TAIL_BYTES.
        self._write_single_box()
        for bad_tb in (0, -5, 5 * 1024 * 1024):
            with self.assertRaisesRegex(ValueError, "tail_bytes|--tail-bytes"):
                svc.op_logs("rr-tb", tail_bytes=bad_tb, config=self.hosts_file)
            with self.assertRaisesRegex(ValueError, "tail_bytes"):
                svc.op_run(host="box", no_project=True, no_sync=True, argv=["true"], tail_bytes=bad_tb, config=self.hosts_file)

    def test_s4_audit_regressions_pipe_safety_scoping_ephemeral_and_render(self):
        import io
        import remote_run as rr
        from remote_run_local import render
        from remote_run_local.service import run_ops, state as svc_state

        self._write_single_box()
        host = {"name": "box", "ssh": "sim-box"}

        # H1: BrokenPipeError in follow_run never retries or evicts ControlMaster; main --json exits cleanly.
        def emit_chunk_then_pipe(host_cfg, action, payload, *, on_event, **kw):
            on_event({"event": "chunk", "offset": 0, "next_offset": 3, "data": "aGkK"})
        with mock.patch.object(transport, "ssh_call_stream", side_effect=emit_chunk_then_pipe) as mstream, \
             mock.patch.object(svc_exec, "output_log_bytes", side_effect=BrokenPipeError("pipe closed")), \
             mock.patch.object(transport, "evict_ssh_control") as mevict, \
             mock.patch.object(svc_exec.time, "sleep") as msleep:
            with self.assertRaises(BrokenPipeError):
                svc_exec.follow_run(host, "rr-bp1")
        self.assertEqual((mstream.call_count, mevict.call_count, msleep.call_count), (1, 0, 0))
        self.assertFalse(svc_state._is_transient_transport_error(BrokenPipeError("pipe")))

        class _BrokenStdout:
            def write(self, _s):
                raise BrokenPipeError("broken stdout")
            def flush(self):
                pass
        with mock.patch.object(sys, "stdout", _BrokenStdout()):
            with self.assertRaises(SystemExit) as cm:
                rr.main(["--config", str(self.hosts_file), "--json", "host", "ls"])
        self.assertEqual(cm.exception.code, 0)

        # L2: follow_run clean-EOF without events stops after bounded retries instead of hot-looping.
        with mock.patch.object(transport, "ssh_call_stream", return_value=None) as mempty, \
             mock.patch.object(svc_exec.time, "sleep") as msleep_eof:
            with self.assertRaisesRegex(RuntimeError, "without emitting events"):
                svc_exec.follow_run(host, "rr-empty")
        self.assertEqual((mempty.call_count, msleep_eof.call_count), (4, 3))

        # H2: credential/config dirs under $HOME and plain non-project dirs are excluded from auto-detection.
        fake_home = self.tmp / "fake_home"
        ssh_dir = fake_home / ".ssh"
        rr_cfg_dir = fake_home / ".config" / "remote-run"
        downloads = fake_home / "Downloads"
        toml_proj = fake_home / "toml_proj"
        git_proj = fake_home / "git_proj"
        for d in (ssh_dir, rr_cfg_dir, downloads, toml_proj, git_proj):
            d.mkdir(parents=True, exist_ok=True)
        (toml_proj / ".remote-run.toml").write_text("schema_version = 2\n")
        init_git_repo(git_proj)
        with mock.patch.dict(os.environ, {"HOME": str(fake_home)}):
            self.assertFalse(cfg.is_safe_project_dir(fake_home))
            self.assertFalse(cfg.is_safe_project_dir(ssh_dir))
            self.assertFalse(cfg.is_safe_project_dir(rr_cfg_dir))
            self.assertFalse(cfg.is_safe_project_dir(downloads))
            self.assertTrue(cfg.is_safe_project_dir(toml_proj))
            self.assertTrue(cfg.is_safe_project_dir(git_proj))
            for bad_d in (ssh_dir, rr_cfg_dir):
                with self.assertRaisesRegex(ValueError, "Refusing unsafe local project directory"):
                    cfg.resolve_repo_context(bad_d)

        # H3 + M1: repo-scoped last/label never cross projects; Day-0 ephemeral entries stay discoverable alongside hosts.toml.
        state_dir = self.tmp / "state_h3_m1"
        _, cat_hosts = cfg.load_hosts_config(self.hosts_file)
        with mock.patch.object(transport, "local_cache_dir", return_value=state_dir):
            svc._record_run_host("rr-b1", "box", self.hosts_file, "projB", label="train")
            svc._record_run_host("rr-b2", "box", self.hosts_file, "projB", label="train")
            svc._record_run_host("rr-eph1", "gpu05", self.hosts_file, "", label="debug", ephemeral_ssh="alice@gpu05")
            self.assertEqual(svc_state._lookup_run_hint("last", self.hosts_file, project_id="projA", valid_hosts=cat_hosts), (None, None))
            self.assertEqual(svc_state._lookup_run_hint("train", self.hosts_file, project_id="projA", valid_hosts=cat_hosts), (None, None))
            self.assertEqual(svc_state._lookup_run_hint("train", self.hosts_file, project_id="projB", valid_hosts=cat_hosts), ("rr-b2", "box"))
            self.assertEqual(svc_state._lookup_run_hint("last", self.hosts_file, valid_hosts=cat_hosts), ("rr-eph1", "gpu05"))
            self.assertEqual(svc_state._lookup_run_hint("debug", self.hosts_file, valid_hosts=cat_hosts), ("rr-eph1", "gpu05"))
            self.assertEqual(svc._lookup_run_host("rr-eph1", self.hosts_file, cat_hosts), "gpu05")
            h_eph, _, rid_eph = run_ops._resolve_run_target("debug", self.hosts_file, None, None)
            self.assertEqual((h_eph["ssh"], rid_eph), ("alice@gpu05", "rr-eph1"))
            with mock.patch.object(transport, "ssh_call", return_value={"runs": []}) as mlist:
                with self.assertRaisesRegex(ValueError, "--no-project"):
                    run_ops._resolve_run_target("last", self.hosts_file, "box", git_proj)
            self.assertEqual(mlist.call_count, 1)

            # M5: failed submit does not overwrite existing run-index host/label mapping.
            svc._record_run_host("rr-keep", "box", self.hosts_file, "", label="orig-lbl")
            with mock.patch.object(transport, "ssh_call", side_effect=RuntimeError("ssh exited 255: timeout")):
                with self.assertRaises(RuntimeError):
                    svc.op_run(host="alice@other", no_project=True, no_sync=True, argv=["true"], run_id="rr-keep", label="bad-lbl", config=self.hosts_file)
            self.assertEqual(svc_state._lookup_run_hint("orig-lbl", self.hosts_file, valid_hosts=cat_hosts), ("rr-keep", "box"))
            self.assertEqual(svc_state._lookup_run_hint("bad-lbl", self.hosts_file, valid_hosts=cat_hosts), (None, None))

        # M4: ssh --dry-run does not create XDG_CACHE_HOME/remote-run/ssh ControlMaster dir.
        dry_cache = self.tmp / "dry_xdg_cache"
        with mock.patch.dict(os.environ, {"XDG_CACHE_HOME": str(dry_cache), "REMOTE_RUN_SSH_CONTROL": "1"}):
            res_dry = svc.op_ssh_interactive(host="box", no_project=True, dry_run=True, config=self.hosts_file)
        self.assertEqual(res_dry["status"], "dry_run")
        self.assertFalse((dry_cache / "remote-run" / "ssh").exists())

        # M3 + L3: human renderer matches sync/push schemas, prints busy reason even if streamed=True, includes tunnel argv.
        buf = io.StringIO()
        with mock.patch.object(sys, "stdout", buf), mock.patch.dict(os.environ, {"NO_COLOR": "1"}):
            render.render_human("run_sync", {"host": "h", "workdir": "/w", "manifest_files": 5, "sync_manifest_sha256": "abcdef1234567890", "dry_run": True, "would_update": ["a.py", "b.py"]})
            render.render_human("push", {"host": "h", "target": "shared", "target_dir": "/r/shared", "dest": "ds", "dry_run": True, "files_to_upload": 2, "bytes_to_upload": 2048, "skipped_unchanged": ["u1", "u2"]})
            render.render_human("run", {"host": "h", "status": "busy", "reason": "gpu_busy", "blocked_by_runs": ["rr-other"], "next_action": "Retry later"}, streamed=True)
            render.render_human("tunnel", {"status": "dry_run", "host": "h", "forwards": [{"url": "http://127.0.0.1:6006", "remote_target": "127.0.0.1:6006"}], "argv": ["ssh", "-N", "sim-box"]})
        rendered = buf.getvalue()
        for tok in ("5 manifest file(s) (2 to update)", "2 file(s) (2.0 KiB, skipped 2 unchanged) -> h:/r/shared/ds", "Busy on h: gpu_busy (blocked by: rr-other)", "argv: ssh -N sim-box"):
            self.assertIn(tok, rendered)

        # M2, L1, L3, L4, L5, L6, L7, L10: CLI dispatch validation & --json boundary hygiene.
        self.assertFalse(rr._argv_wants_json(["run", "--repo", "/nonexistent", "echo", "--json"]))
        self.assertFalse(rr._argv_wants_json(["ssh", "-c", "--json"]))
        self.assertTrue(rr._argv_wants_json(["--json", "host", "ls"]))
        with self.assertRaises(rr._CliUsageError):
            rr.build_parser().parse_args(["--js", "host", "ls"])
        with self.assertRaisesRegex(ValueError, "absolute remote path"):
            svc.op_bind(git_proj, host="box", venv="~/venvs/ml", config=self.hosts_file)
        with self.assertRaisesRegex(ValueError, "reserved shorthand"):
            svc.op_run(host="box", no_project=True, no_sync=True, argv=["true"], run_id="last", config=self.hosts_file)

        # Bare bind --path/--gpus/--env stay read-only inspect; invalid combinations rejected.
        rkind_ro, _, _, _ = rr.cli(["--config", str(self.hosts_file), "bind", "--repo", str(git_proj), "--path", "/opt/bin"])
        self.assertEqual(rkind_ro, "bind_inspect")
        for bad_cli, needle in (
            (["--config", str(self.hosts_file), "bind", "--repo", str(git_proj), "--scope", "repo", "--workspace", "ws1"], "checkout-scoped"),
            (["--config", str(self.hosts_file), "bind", "box", "--repo", str(git_proj), "--rm", "--gpus", "0"], "cannot be combined"),
            (["--config", str(self.hosts_file), "run", "--sync-only", "--repo", str(git_proj), "--gpus", "0"], "cannot be combined"),
            (["--config", str(self.hosts_file), "ssh", "--sessions", "--host", "box", "--cwd", "/tmp"], "cannot be combined"),
            (["--config", str(self.hosts_file), "ssh", "--host", "box", "--no-project", "--workspace", "ws1", "--dry-run"], "requires a project"),
            (["--config", str(self.hosts_file), "tunnel", "--json", "6006"], "cannot be used with --json"),
            (["--config", str(self.hosts_file), "tunnel", "--dry-run", "6006x", "8080"], "Invalid tunnel"),
            (["--config", str(self.hosts_file), "logs", "last", "--wait", "-1"], "finite non-negative"),
            (["--config", str(self.hosts_file), "host", "doctor", "--no-project", "--repo", str(git_proj)], "Cannot combine --no-project with --repo"),
        ):
            with self.assertRaisesRegex(ValueError, needle, msg=bad_cli):
                rr.cli(bad_cli)
        with mock.patch.dict(os.environ, {"HOME": str(fake_home)}), mock.patch.object(Path, "cwd", return_value=fake_home):
            with self.assertRaisesRegex(ValueError, "requires a project directory"):
                rr.cli(["--config", str(self.hosts_file), "pull", "shared:data.bin"])


if __name__ == "__main__":
    unittest.main()
