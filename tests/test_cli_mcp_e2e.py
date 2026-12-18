"""CLI, MCP stdio protocol, and standalone-worker end-to-end tests for remote-run v2."""
from __future__ import annotations

import importlib.metadata
import importlib.util
import json
import os
from pathlib import Path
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

from tests._helpers import ROOT, git, install_fake_ssh_tmux, make_exec
import remote_run_mcp as mcp


def _local_e2e_fixture(t: Path) -> types.SimpleNamespace:
    xdg = t / "xdg"
    fake_bin = t / "fake_bin"
    remote_root = t / "remote_root"
    repo = t / "demo_repo"
    pull_dest = t / "pulled_out"
    install_fake_ssh_tmux(fake_bin, t / "remote_empty_cwd", t / "tmux_pids")
    cfg_file = xdg / "remote-run" / "hosts.toml"
    cfg_file.parent.mkdir(parents=True)
    cfg_file.write_text(
        f'schema_version = 2\n'
        f'default_host = "local-sim"\n'
        f'[hosts.local-sim]\n'
        f'ssh = "sim-host"\n'
        f'root = "{remote_root}"\n'
        f'path = ["{fake_bin}"]\n'
    )
    repo.mkdir()
    git(repo, "init", "-q", "-b", "main")
    (repo / ".remote-run.toml").write_text(
        'schema_version = 2\n'
        'project = "e2e-demo"\n'
        'path = ["scripts"]\n'
        '[env]\n'
        'DEMO_MODE = "e2e"\n'
        '[workspace]\n'
        'shared = ["shared-cache"]\n'
        '[sync]\n'
        'preserve = ["build"]\n'
        'max_untracked_mib = 16\n'
        '[pull]\n'
        'max_file_mib = 5\n'
        'exclude = ["**/*.trace"]\n'
    )
    (repo / "results").mkdir()
    (repo / "results" / "input.txt").write_text("tracked-result-input\n")
    make_exec(
        repo / "scripts" / "run_demo",
        "#!/bin/sh\n"
        "set -eu\n"
        "echo \"mode=$DEMO_MODE msg=$1\"\n"
        "cat results/input.txt\n"
        "echo 'keep' > \"$REMOTE_RUN_ARTIFACTS/report.txt\"\n"
        "echo 'skip' > \"$REMOTE_RUN_ARTIFACTS/debug.trace\"\n"
        "echo 'shared-val' > shared-cache/item.txt\n",
    )
    git(repo, "add", ".remote-run.toml", "results/input.txt", "scripts/run_demo")
    git(repo, "-c", "user.name=T", "-c", "user.email=t@t", "commit", "-qm", "init")
    env = {
        **os.environ,
        "PATH": str(fake_bin) + os.pathsep + os.environ.get("PATH", ""),
        "XDG_CONFIG_HOME": str(xdg),
        "XDG_CACHE_HOME": str(t / "xdg_cache"),
        "REMOTE_RUN_SSH_CONTROL": "0",
    }
    return types.SimpleNamespace(
        t=t, xdg=xdg, fake_bin=fake_bin, remote_root=remote_root, repo=repo,
        pull_dest=pull_dest, env=env, cli=[str(ROOT / "bin" / "remote-run")],
    )


def _push_e2e_fixture(t: Path) -> types.SimpleNamespace:
    xdg = t / "xdg"
    fake_bin = t / "fake_bin"
    root_a = t / "root_a"
    root_b = t / "root_b"
    repo = t / "multi_repo"
    install_fake_ssh_tmux(fake_bin, t / "remote_cwd", t / "tmux_pids")
    cfg_file = xdg / "remote-run" / "hosts.toml"
    cfg_file.parent.mkdir(parents=True)
    cfg_file.write_text(
        f'schema_version = 2\n'
        f'default_host = "host_a"\n'
        f'[hosts.host_a]\n'
        f'ssh = "sim-a"\n'
        f'root = "{root_a}"\n'
        f'path = ["{fake_bin}"]\n'
        f'[hosts.host_b]\n'
        f'ssh = "sim-b"\n'
        f'root = "{root_b}"\n'
        f'path = ["{fake_bin}"]\n'
    )
    repo.mkdir()
    git(repo, "init", "-q", "-b", "main")
    (repo / ".gitignore").write_text("local_ignored.bin\nbundle/\n")
    (repo / ".remote-run.toml").write_text(
        'schema_version = 2\n'
        'project = "xfer-e2e"\n'
        '[workspace]\n'
        'shared = ["shared-cache"]\n'
    )
    (repo / "app.txt").write_text("hello-repo\n")
    git(repo, "add", ".gitignore", ".remote-run.toml", "app.txt")
    git(repo, "-c", "user.name=T", "-c", "user.email=t@t", "commit", "-qm", "init")
    (repo / "local_ignored.bin").write_bytes(b"payload-v1\n")
    bundle = repo / "bundle"
    (bundle / "sub").mkdir(parents=True)
    (bundle / "sub" / "deep.txt").write_text("deep-data\n")
    make_exec(bundle / "tool.sh", "#!/bin/sh\necho tool-ok\n")
    (bundle / ".env.local").write_text("SECRET=must_not_upload\n")
    env = {
        **os.environ,
        "PATH": str(fake_bin) + os.pathsep + os.environ.get("PATH", ""),
        "XDG_CONFIG_HOME": str(xdg),
        "XDG_CACHE_HOME": str(t / "xdg_cache"),
        "REMOTE_RUN_SSH_CONTROL": "0",
    }
    return types.SimpleNamespace(
        t=t, xdg=xdg, fake_bin=fake_bin, root_a=root_a, root_b=root_b, repo=repo,
        bundle=bundle, env=env, cli=[str(ROOT / "bin" / "remote-run")],
    )


def _gpu_e2e_fixture(t: Path) -> types.SimpleNamespace:
    xdg = t / "xdg"
    fake_bin = t / "fake_bin"
    root_a = t / "root_a"
    root_b = t / "root_b"
    repo = t / "gpu_repo"
    install_fake_ssh_tmux(fake_bin, t / "remote_cwd", t / "tmux_pids")
    make_exec(
        fake_bin / "nvidia-smi",
        "#!/bin/sh\n"
        "case \"$1\" in\n"
        "  --query-gpu=index,uuid,name,memory.total,memory.used,memory.free,utilization.gpu*)\n"
        "    echo \"0, GPU-E2E-0, Test RTX, 12288 MiB, 50 MiB, 12000 MiB, 0 %\" ;;\n"
        "  *) echo \"0, GPU-E2E-0, Test RTX, 12288 MiB\" ;;\n"
        "esac\n",
    )
    default_cfg = xdg / "remote-run" / "hosts.toml"
    default_cfg.parent.mkdir(parents=True)
    default_cfg.write_text('schema_version = 2\n[hosts.other]\nssh = "bad-ssh"\n')
    custom_cfg = t / "custom_hosts.toml"
    custom_cfg.write_text(
        f'schema_version = 2\n'
        f'default_host = "host_a"\n'
        f'[hosts.host_a]\nssh = "sim-a"\nroot = "{root_a}"\npath = ["{fake_bin}"]\n'
        f'[hosts.host_a.gpu]\ndevices = [0]\n'
        f'[hosts.host_b]\nssh = "sim-b"\nroot = "{root_b}"\npath = ["{fake_bin}"]\n'
    )
    repo.mkdir()
    git(repo, "init", "-q", "-b", "main")
    (repo / ".remote-run.toml").write_text('schema_version = 2\nproject = "e2e-cons"\n[workspace]\nshared = ["s"]\n')
    (repo / "app.txt").write_text("v1\n")
    git(repo, "add", ".remote-run.toml", "app.txt")
    git(repo, "-c", "user.name=T", "-c", "user.email=t@t", "commit", "-qm", "init")
    env = {
        **os.environ,
        "PATH": str(fake_bin) + os.pathsep + os.environ.get("PATH", ""),
        "XDG_CONFIG_HOME": str(xdg),
        "XDG_CACHE_HOME": str(t / "xdg_cache"),
        "REMOTE_RUN_SSH_CONTROL": "0",
    }
    return types.SimpleNamespace(
        t=t, xdg=xdg, fake_bin=fake_bin, root_a=root_a, root_b=root_b, repo=repo,
        default_cfg=default_cfg, custom_cfg=custom_cfg, env=env,
        cli=[str(ROOT / "bin" / "remote-run")],
    )


class CliMcpAndE2ETests(unittest.TestCase):
    def test_bin_launchers_and_mcp_protocol_schemas(self):
        with tempfile.TemporaryDirectory() as tmp:
            t = Path(tmp)
            xdg = t / "xdg"
            cfg_file = xdg / "remote-run" / "hosts.toml"
            cfg_file.parent.mkdir(parents=True)
            cfg_file.write_text('schema_version = 2\ndefault_host = "b"\n[hosts.b]\nssh = "s"\n')

            fake_ssh_bin = t / "fake_ssh_bin"
            make_exec(
                fake_ssh_bin / "ssh",
                "#!/bin/sh\necho 'ssh: mock unreachable' >&2\nexit 255\n",
            )
            env = {
                **os.environ,
                "PATH": str(fake_ssh_bin) + os.pathsep + os.environ.get("PATH", ""),
                "XDG_CONFIG_HOME": str(xdg),
                "XDG_CACHE_HOME": str(t / "xdg_cache"),
                "REMOTE_RUN_SSH_CONTROL": "0",
            }
            cli_link = t / "remote-run-link"
            cli_link.symlink_to(ROOT / "bin" / "remote-run")
            ver = subprocess.run([str(cli_link), "--version"], env=env, capture_output=True, text=True, check=True)
            self.assertIn("2.0.0", ver.stdout)
            res = subprocess.run([str(cli_link), "hosts"], env=env, capture_output=True, text=True, check=True)
            data = json.loads(res.stdout)
            self.assertEqual(data["default_host"], "b")
            self.assertIsNone(data["hosts"]["b"]["gpu"])

            mcp_link = t / "remote-run-mcp-link"
            mcp_link.symlink_to(ROOT / "bin" / "remote-run-mcp")
            reqs = "\n".join([
                json.dumps({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2025-06-18"}}),
                json.dumps({"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}}),
                json.dumps({
                    "jsonrpc": "2.0", "id": 3, "method": "tools/call",
                    "params": {"name": "remote_hosts", "arguments": {}},
                }),
                json.dumps({
                    "jsonrpc": "2.0", "id": 4, "method": "tools/call",
                    "params": {
                        "name": "remote_exec",
                        "arguments": {"repo": str(t), "argv": ["echo", "hi"], "shell": "echo hi"},
                    },
                }),
                json.dumps({
                    "jsonrpc": "2.0", "id": 5, "method": "tools/call",
                    "params": {
                        "name": "remote_exec",
                        "arguments": {"repo": str(t), "argv": [], "shell": "echo hi"},
                    },
                }),
            ]) + "\n"
            mres = subprocess.run([str(mcp_link)], input=reqs, env=env, capture_output=True, text=True, check=True)
            responses = {json.loads(line)["id"]: json.loads(line) for line in mres.stdout.splitlines() if line.strip()}
            self.assertEqual(responses[1]["result"]["protocolVersion"], "2025-06-18")
            self.assertEqual(responses[1]["result"]["serverInfo"]["version"], "2.0.0")

            tools = {tool["name"]: tool for tool in responses[2]["result"]["tools"]}
            self.assertTrue(tools["remote_doctor"]["annotations"]["readOnlyHint"])
            self.assertTrue(tools["remote_doctor"]["annotations"]["idempotentHint"])
            self.assertTrue(tools["remote_host_probe"]["annotations"]["readOnlyHint"])
            self.assertFalse(tools["remote_host_upsert"]["annotations"]["readOnlyHint"])
            self.assertIn("default", tools["remote_bind"]["inputSchema"]["properties"])
            self.assertIn("add_paths", tools["remote_bind"]["inputSchema"]["properties"])
            self.assertIn("host", tools["remote_unbind"]["inputSchema"]["properties"])
            self.assertNotIn("check_imports", tools["remote_doctor"]["inputSchema"]["properties"])
            self.assertNotIn("check_cuda", tools["remote_doctor"]["inputSchema"]["properties"])
            self.assertIn("oneOf", tools["remote_exec"]["inputSchema"])
            self.assertIn("REMOTE_RUN_SHARED", tools["remote_exec"]["description"])
            self.assertIn("shared_paths", tools["remote_pull"]["inputSchema"]["properties"])
            self.assertEqual(tools["remote_pull"]["inputSchema"]["required"], ["destination"])
            self.assertEqual(tools["remote_push"]["inputSchema"]["required"], ["repo", "source"])
            self.assertFalse(tools["remote_push"]["annotations"]["readOnlyHint"])
            self.assertTrue(tools["remote_push"]["annotations"]["destructiveHint"])
            self.assertIn("grace_sec", tools["remote_cancel"]["inputSchema"]["properties"])
            self.assertEqual(tools["remote_cancel"]["inputSchema"]["properties"]["grace_sec"]["maximum"], 60)

            import remote_run_mcp as mcp
            op_cancel, params_cancel, timeout_cancel = mcp.translate_tool(
                "remote_cancel", {"run_id": "rr-c1", "grace_sec": 25},
            )
            self.assertEqual(op_cancel, "cancel")
            self.assertEqual(params_cancel["grace_sec"], 25.0)
            self.assertEqual(timeout_cancel, 70.0)
            with self.assertRaisesRegex(ValueError, "between 0 and 60"):
                mcp.translate_tool("remote_cancel", {"run_id": "rr-c1", "grace_sec": 61})

            self.assertFalse(responses[3]["result"]["isError"])
            self.assertTrue(responses[3]["result"]["structuredContent"]["configured"])
            self.assertEqual(responses[3]["result"]["structuredContent"]["default_host"], "b")
            txt3 = responses[3]["result"]["content"][0]["text"]
            self.assertNotIn("\n  ", txt3)
            self.assertEqual(json.loads(txt3), responses[3]["result"]["structuredContent"])
            # Structured rc=2 error (e.g. doctor all_hosts with unreachable hosts) returns compact equal JSON + isError=True.
            reqs_err = json.dumps({
                "jsonrpc": "2.0", "id": 6, "method": "tools/call",
                "params": {"name": "remote_doctor", "arguments": {"all_hosts": True}},
            }) + "\n"
            merr = subprocess.run([str(mcp_link)], input=reqs_err, env=env, capture_output=True, text=True, check=True)
            resp6 = json.loads(merr.stdout.splitlines()[0])["result"]
            self.assertTrue(resp6["isError"])
            self.assertNotIn("\n  ", resp6["content"][0]["text"])
            self.assertEqual(json.loads(resp6["content"][0]["text"]), resp6["structuredContent"])
            # Mutual exclusion error for passing both argv and shell (even when argv is empty).
            self.assertTrue(responses[4]["result"]["isError"])
            self.assertIn("never both", responses[4]["result"]["content"][0]["text"])
            self.assertTrue(responses[5]["result"]["isError"])
            self.assertIn("never both", responses[5]["result"]["content"][0]["text"])

            # status --print-log without RUN_ID fails cleanly.
            bad_st = subprocess.run([str(cli_link), "status", "--print-log"], env=env, capture_output=True, text=True)
            self.assertEqual(bad_st.returncode, 1)
            self.assertIn("--print-log requires a RUN_ID", bad_st.stderr)

            # _service_rpc validates malformed JSON cleanly without traceback.
            bad_rpc = subprocess.run(
                [sys.executable, "-B", str(ROOT / "remote_run.py"), "_service_rpc"],
                input="not-json", env=env, capture_output=True, text=True,
            )
            self.assertEqual(bad_rpc.returncode, 1)
            self.assertIn("Invalid service RPC JSON", bad_rpc.stderr)

    def test_local_e2e_cold_start_probe_doctor_sync_exec_and_status(self):
        with tempfile.TemporaryDirectory() as tmp:
            fx = _local_e2e_fixture(Path(tmp))
            cli, env, repo = fx.cli, fx.env, fx.repo
            remote_root, fake_bin = fx.remote_root, fx.fake_bin

            # 0. Cold-start read-only host probe + host upsert over CLI before any sync.
            pr_host = json.loads(subprocess.run(
                [*cli, "host", "probe", "sim-host", "--root", str(remote_root), "--path", str(fake_bin)],
                env=env, capture_output=True, text=True, check=True,
            ).stdout)
            self.assertEqual(pr_host["root_state"], "pending")
            self.assertFalse(remote_root.exists())
            self.assertIn("os", pr_host["system"])
            up_host = json.loads(subprocess.run(
                [*cli, "host", "upsert", "local-sim", "--note", "Local simulated host"],
                env=env, capture_output=True, text=True, check=True,
            ).stdout)
            self.assertEqual(up_host["note"], "Local simulated host")

            # 1. Read-only doctor BEFORE any sync: must NOT create remote_root.
            doc = json.loads(subprocess.run(
                [*cli, "doctor", "--repo", str(repo), "--check-cmd", "sh"],
                env=env, capture_output=True, text=True, check=True,
            ).stdout)
            self.assertEqual(doc["status"], "ready")
            self.assertEqual(doc["root_state"], "pending")
            self.assertFalse(remote_root.exists())

            # 2. Exec (auto-sync + run script from project relative path `scripts/` with argument containing spaces).
            ex_proc = subprocess.run(
                [*cli, "exec", "--repo", str(repo), "--wait", "15", "--", "run_demo", "hello world"],
                env=env, capture_output=True, text=True,
            )
            self.assertEqual(ex_proc.returncode, 0, f"stdout={ex_proc.stdout}\nstderr={ex_proc.stderr}")
            ex = json.loads(ex_proc.stdout)
            self.assertEqual(ex["status"], "completed")
            self.assertEqual(ex["exit_code"], 0)
            self.assertIn("mode=e2e msg=hello world", ex["log"]["text"])
            self.assertIn("tracked-result-input", ex["log"]["text"])
            run_id = ex["run_id"]
            self.assertEqual(ex["artifacts_dir"], str(remote_root / "runs" / run_id / "artifacts"))
            self.assertFalse((remote_root / "runs" / run_id / "worker.py").exists())

            # CLI cancel --grace-sec and status --until-done --retry-window fail fast on missing/terminal runs cleanly.
            ca_done = json.loads(subprocess.run(
                [*cli, "cancel", run_id, "--grace-sec", "2"],
                env=env, capture_output=True, text=True, check=True,
            ).stdout)
            self.assertEqual(ca_done["status"], "completed")
            st_missing = subprocess.run(
                [*cli, "status", "rr-does-not-exist", "--until-done", "--retry-window", "120"],
                env=env, capture_output=True, text=True,
            )
            self.assertEqual(st_missing.returncode, 1)
            self.assertIn("No such run", st_missing.stderr)

    def test_local_e2e_pull_force_symlink_prune_and_mcp_validation(self):
        with tempfile.TemporaryDirectory() as tmp:
            fx = _local_e2e_fixture(Path(tmp))
            t, cli, env, repo = fx.t, fx.cli, fx.env, fx.repo
            remote_root, pull_dest = fx.remote_root, fx.pull_dest
            ex = json.loads(subprocess.run(
                [*cli, "exec", "--repo", str(repo), "--wait", "15", "--", "run_demo", "hello world"],
                env=env, capture_output=True, text=True, check=True,
            ).stdout)
            run_id = ex["run_id"]

            # 3. Pull artifacts + registered shared-dir file atomically (staged from pinned descriptors).
            pulled = json.loads(subprocess.run(
                [*cli, "pull", run_id, str(pull_dest), "--path", "shared-cache/item.txt"],
                env=env, capture_output=True, text=True, check=True,
            ).stdout)
            self.assertEqual(pulled["status"], "completed")
            self.assertTrue((pull_dest / "artifacts" / "report.txt").is_file())
            self.assertFalse((pull_dest / "artifacts" / "debug.trace").exists())
            self.assertEqual((pull_dest / "workspace" / "shared-cache" / "item.txt").read_text().strip(), "shared-val")
            stages_dir = remote_root / "pull-stages"
            self.assertEqual(list(stages_dir.iterdir()) if stages_dir.is_dir() else [], [])

            # Non-force pull MUST refuse an existing empty directory (RENAME_NOREPLACE protection).
            empty_dest = t / "already_exists_empty"
            empty_dest.mkdir()
            refused = subprocess.run(
                [*cli, "pull", run_id, str(empty_dest)],
                env=env, capture_output=True, text=True,
            )
            self.assertEqual(refused.returncode, 1)
            self.assertIn("already exists", refused.stderr)

            # --force pull atomically exchanges merged tree preserving pre-existing files AND directory mode.
            (empty_dest / "preexisting.txt").write_text("keep-me\n")
            empty_dest.chmod(0o755)
            subprocess.run(
                [*cli, "pull", run_id, str(empty_dest), "--force"],
                env=env, capture_output=True, text=True, check=True,
            )
            self.assertEqual((empty_dest / "preexisting.txt").read_text(), "keep-me\n")
            self.assertEqual(empty_dest.stat().st_mode & 0o777, 0o755)
            self.assertTrue((empty_dest / "artifacts" / "report.txt").is_file())

            # --force pull MUST refuse writing through an existing symlink inside destination.
            outside_target = t / "outside_dir"
            outside_target.mkdir()
            sym_dest = t / "dest_with_sym"
            sym_dest.mkdir()
            (sym_dest / "artifacts").symlink_to(outside_target)
            sym_refused = subprocess.run(
                [*cli, "pull", run_id, str(sym_dest), "--force"],
                env=env, capture_output=True, text=True,
            )
            self.assertEqual(sym_refused.returncode, 1)
            self.assertIn("existing symlink", sym_refused.stderr)
            self.assertEqual(list(outside_target.iterdir()), [])

            # 4. Prune dry-run with days=0 sees our completed run cleanly.
            pr = json.loads(subprocess.run(
                [*cli, "prune", "--days", "0"],
                env=env, capture_output=True, text=True, check=True,
            ).stdout)
            self.assertEqual(pr["runs_count"], 1)
            self.assertEqual(pr["skipped_unmanaged_count"], 0)

            # 5. MCP rejects empty gpus=[] cleanly (caller must use no_gpu=true / clear_gpus=true).
            with self.assertRaisesRegex(ValueError, "non-empty"):
                mcp.translate_tool("remote_exec", {"argv": ["true"], "no_sync": True, "gpus": []})
            with self.assertRaisesRegex(ValueError, "non-empty"):
                mcp.translate_tool("remote_bind", {"repo": str(repo), "gpus": []})

    def test_e2e_sync_push_shared_exec_and_doctor_check_path(self):
        with tempfile.TemporaryDirectory() as tmp:
            fx = _push_e2e_fixture(Path(tmp))
            t, cli, env, repo = fx.t, fx.cli, fx.env, fx.repo
            root_a, bundle = fx.root_a, fx.bundle

            # 1. Sync repo to both host_a and host_b
            for h in ("host_a", "host_b"):
                subprocess.run(
                    [*cli, "sync", "--host", h, "--repo", str(repo)],
                    env=env, capture_output=True, text=True, check=True,
                )

            # 2. Push gitignored file (rename) and nested dir (skips embedded .env.local)
            p1 = json.loads(subprocess.run(
                [*cli, "push", "--repo", str(repo), "--host", "host_a", "local_ignored.bin", "renamed/data.bin"],
                cwd=repo, env=env, capture_output=True, text=True, check=True,
            ).stdout)
            self.assertEqual(p1["files_uploaded"], 1)

            p2 = json.loads(subprocess.run(
                [*cli, "push", "--repo", str(repo), "--host", "host_a", "bundle", "bundle_out"],
                cwd=repo, env=env, capture_output=True, text=True, check=True,
            ).stdout)
            self.assertEqual(p2["files_uploaded"], 2)
            self.assertIn(".env.local", p2["skipped_excluded"])
            shared_a = root_a / "projects" / "xfer-e2e" / "shared"
            self.assertFalse((shared_a / "bundle_out" / ".env.local").exists())
            self.assertNotEqual((shared_a / "bundle_out" / "tool.sh").stat().st_mode & 0o111, 0)

            # Idempotent re-push skips unchanged
            p2_again = json.loads(subprocess.run(
                [*cli, "push", "--repo", str(repo), "--host", "host_a", "bundle", "bundle_out"],
                cwd=repo, env=env, capture_output=True, text=True, check=True,
            ).stdout)
            self.assertEqual(p2_again["files_uploaded"], 0)
            self.assertEqual(sorted(p2_again["skipped_unchanged"]), ["bundle_out/sub/deep.txt", "bundle_out/tool.sh"])

            # Modified local file refuses without --overwrite, succeeds with --overwrite
            (repo / "local_ignored.bin").write_bytes(b"payload-v2\n")
            conflict_res = subprocess.run(
                [*cli, "push", "--repo", str(repo), "--host", "host_a", "local_ignored.bin", "renamed/data.bin"],
                cwd=repo, env=env, capture_output=True, text=True,
            )
            self.assertEqual(conflict_res.returncode, 1)
            self.assertIn("already contains different", conflict_res.stderr)

            p1_ov = json.loads(subprocess.run(
                [*cli, "push", "--repo", str(repo), "--host", "host_a", "--overwrite", "local_ignored.bin", "renamed/data.bin"],
                cwd=repo, env=env, capture_output=True, text=True, check=True,
            ).stdout)
            self.assertEqual(p1_ov["files_uploaded"], 1)

            # 3. Managed exec reads pushed payloads via $REMOTE_RUN_SHARED; ad-hoc exec omits REMOTE_RUN_SHARED
            ex_proj = json.loads(subprocess.run(
                [*cli, "exec", "--repo", str(repo), "--host", "host_a", "--no-sync", "--wait", "15",
                 "--shell", 'cat "$REMOTE_RUN_SHARED/renamed/data.bin" && cat "$REMOTE_RUN_SHARED/bundle_out/sub/deep.txt"'],
                env=env, capture_output=True, text=True, check=True,
            ).stdout)
            self.assertEqual(ex_proj["status"], "completed")
            self.assertIn("payload-v2", ex_proj["log"]["text"])
            self.assertIn("deep-data", ex_proj["log"]["text"])

            ex_adhoc = json.loads(subprocess.run(
                [*cli, "exec", "--host", "host_a", "--no-project", "--no-sync", "--wait", "15",
                 "--shell", 'test -z "${REMOTE_RUN_SHARED:-}" && echo NO_SHARED'],
                env=env, capture_output=True, text=True, check=True,
            ).stdout)
            self.assertEqual(ex_adhoc["status"], "completed")
            self.assertIn("NO_SHARED", ex_adhoc["log"]["text"])

            # Read-only doctor --all --check-path checks shared path & reports structured path_checks.
            doc_pool = json.loads(subprocess.run(
                [*cli, "doctor", "--repo", str(repo), "--all", "--check-path", "shared:renamed/data.bin"],
                env=env, capture_output=True, text=True, check=True,
            ).stdout)
            host_a_doc = next(h for h in doc_pool["hosts"] if h["host"] == "host_a")
            self.assertTrue(host_a_doc["path_checks"][0]["ok"])

    def test_e2e_pull_shared_direct_and_run_scoped_paths_only(self):
        with tempfile.TemporaryDirectory() as tmp:
            fx = _push_e2e_fixture(Path(tmp))
            t, cli, env, repo = fx.t, fx.cli, fx.env, fx.repo
            root_a = fx.root_a
            (repo / "local_ignored.bin").write_bytes(b"payload-v2\n")
            subprocess.run(
                [*cli, "sync", "--host", "host_a", "--repo", str(repo)],
                env=env, capture_output=True, text=True, check=True,
            )
            subprocess.run(
                [*cli, "push", "--repo", str(repo), "--host", "host_a", "local_ignored.bin", "renamed/data.bin"],
                cwd=repo, env=env, capture_output=True, text=True, check=True,
            )
            subprocess.run(
                [*cli, "push", "--repo", str(repo), "--host", "host_a", "bundle", "bundle_out"],
                cwd=repo, env=env, capture_output=True, text=True, check=True,
            )
            ex_proj = json.loads(subprocess.run(
                [*cli, "exec", "--repo", str(repo), "--host", "host_a", "--no-sync", "--wait", "15", "--", "true"],
                env=env, capture_output=True, text=True, check=True,
            ).stdout)
            self.assertEqual(ex_proj["status"], "completed")

            # 4. Direct pull from $REMOTE_RUN_SHARED without run_id AND run-scoped pull with --shared-path --paths-only
            dest_shared = t / "pulled_shared_direct"
            ps_direct = json.loads(subprocess.run(
                [*cli, "pull", str(dest_shared), "--repo", str(repo), "--host", "host_a",
                 "--shared-path", "renamed/data.bin", "--shared-path", "bundle_out"],
                env=env, capture_output=True, text=True, check=True,
            ).stdout)
            self.assertEqual(ps_direct["shared_destination"], str(dest_shared / "shared"))
            self.assertEqual(
                sorted(ps_direct["shared_files"]),
                ["bundle_out/sub/deep.txt", "bundle_out/tool.sh", "renamed/data.bin"],
            )
            self.assertEqual((dest_shared / "shared" / "renamed" / "data.bin").read_bytes(), b"payload-v2\n")
            self.assertEqual((dest_shared / "shared" / "bundle_out" / "sub" / "deep.txt").read_text(), "deep-data\n")
            self.assertNotEqual((dest_shared / "shared" / "bundle_out" / "tool.sh").stat().st_mode & 0o111, 0)
            self.assertFalse((dest_shared / "shared" / "bundle_out" / ".env.local").exists())
            self.assertEqual(list((root_a / "pull-stages").iterdir()) if (root_a / "pull-stages").is_dir() else [], [])

            dest_run_sh = t / "pulled_run_shared_only"
            ps_run = json.loads(subprocess.run(
                [*cli, "pull", ex_proj["run_id"], str(dest_run_sh), "--host", "host_a",
                 "--shared-path", "renamed/data.bin", "--paths-only"],
                env=env, capture_output=True, text=True, check=True,
            ).stdout)
            self.assertEqual(ps_run["shared_files"], ["renamed/data.bin"])
            self.assertEqual((dest_run_sh / "shared" / "renamed" / "data.bin").read_bytes(), b"payload-v2\n")
            self.assertFalse((dest_run_sh / "state.json").exists())
            self.assertFalse((dest_run_sh / "run.log").exists())

    def test_e2e_run_index_inference_log_filters_until_done_signal_and_hostless_pull(self):
        with tempfile.TemporaryDirectory() as tmp:
            fx = _push_e2e_fixture(Path(tmp))
            t, cli, env, repo = fx.t, fx.cli, fx.env, fx.repo
            root_b = fx.root_b
            for h in ("host_a", "host_b"):
                subprocess.run(
                    [*cli, "sync", "--host", h, "--repo", str(repo)],
                    env=env, capture_output=True, text=True, check=True,
                )

            to_proc = subprocess.run(
                [*cli, "exec", "--repo", str(repo), "--host", "host_b", "--no-sync", "--timeout", "0.25", "--wait", "5", "--shell", "sleep 20"],
                env=env, capture_output=True, text=True,
            )
            self.assertEqual(to_proc.returncode, 2)
            to_res = json.loads(to_proc.stdout)
            self.assertEqual(to_res["status"], "timed_out")
            st_inferred = json.loads(subprocess.run(
                [*cli, "status", to_res["run_id"]],
                env=env, capture_output=True, text=True, check=True,
            ).stdout)
            self.assertEqual(st_inferred["host"], "host_b")
            self.assertEqual(st_inferred["status"], "timed_out")
            self.assertEqual(st_inferred["timeout_sec"], 0.25)
            st_pre_repo = json.loads(subprocess.run(
                [*cli, "--host", "host_b", "--repo", str(repo), "status", to_res["run_id"]],
                env=env, capture_output=True, text=True, check=True,
            ).stdout)
            self.assertEqual(st_pre_repo["run_id"], to_res["run_id"])

            noisy_ex = json.loads(subprocess.run(
                [*cli, "exec", "--repo", str(repo), "--host", "host_a", "--no-sync", "--wait", "5", "--shell",
                 "echo 'step=1 ok'; for i in $(seq 1 40); do echo \"UserWarning: spam $i\"; done; echo 'step=2 done'"],
                env=env, capture_output=True, text=True, check=True,
            ).stdout)
            st_filt = json.loads(subprocess.run(
                [*cli, "status", noisy_ex["run_id"], "--host", "host_a", "--exclude", "UserWarning", "--grep", "step="],
                env=env, capture_output=True, text=True, check=True,
            ).stdout)
            self.assertTrue(st_filt["log"]["filtered"])
            self.assertEqual(st_filt["log"]["matched_lines"], 2)
            self.assertNotIn("UserWarning", st_filt["log"]["text"])
            self.assertIn("step=2 done", st_filt["log"]["text"])
            _, mcp_st_filt, _ = mcp.translate_tool("remote_status", {
                "run_id": noisy_ex["run_id"], "log_grep": "step=", "log_exclude": "UserWarning",
            })
            self.assertEqual((mcp_st_filt["log_grep"], mcp_st_filt["log_exclude"]), ("step=", "UserWarning"))
            lst_compact = json.loads(subprocess.run(
                [*cli, "status", "--host", "host_b", "--limit", "5"],
                env=env, capture_output=True, text=True, check=True,
            ).stdout)
            to_row = next(r for r in lst_compact["runs"] if r["run_id"] == to_res["run_id"])
            self.assertEqual(to_row["timeout_sec"], 0.25)
            self.assertNotIn("worker_identity", to_row)
            self.assertNotIn("artifacts_dir", to_row)

            long_ex = json.loads(subprocess.run(
                [*cli, "exec", "--repo", str(repo), "--host", "host_a", "--no-sync", "--wait", "0", "--shell", "sleep 20"],
                env=env, capture_output=True, text=True, check=True,
            ).stdout)
            try:
                watch_p = subprocess.Popen(
                    [*cli, "--host", "host_a", "status", long_ex["run_id"], "--until-done"],
                    env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
                )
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
                    if watch_p.stdout is not None:
                        watch_p.stdout.close()
                    if watch_p.stderr is not None:
                        watch_p.stderr.close()
            finally:
                subprocess.run([*cli, "cancel", long_ex["run_id"], "--host", "host_a"], env=env, capture_output=True, text=True, check=True)
            self.assertTrue(any((root_b / "cache").glob("worker-*.py")))
            dest_hostless = t / "pulled_hostless"
            pulled_hl = json.loads(subprocess.run(
                [*cli, "pull", to_res["run_id"], str(dest_hostless)],
                env=env, capture_output=True, text=True, check=True,
            ).stdout)
            self.assertEqual(pulled_hl["run_id"], to_res["run_id"])
            self.assertTrue(pulled_hl["workdir"].startswith(str(root_b)))
            self.assertEqual(json.loads((dest_hostless / "state.json").read_text())["status"], "timed_out")
            self.assertTrue((dest_hostless / "run.log").is_file())

    def test_mcp_schema_budget_and_tool_count(self):
        self.assertEqual(len(mcp.TOOLS), 16)
        compact_tools = json.dumps(mcp.TOOLS, separators=(",", ":"))
        self.assertLessEqual(len(compact_tools.encode("utf-8")), 13500)
        self.assertNotIn("isError=true", mcp.TOOLS_BY_NAME["remote_status"]["description"])
        self.assertIn("isError=true", mcp.TOOLS_BY_NAME["remote_exec"]["description"])
        cc_desc = mcp.TOOLS_BY_NAME["remote_doctor"]["inputSchema"]["properties"]["check_cmds"]["description"]
        self.assertIn("Executables", cc_desc)
        self.assertNotIn("paths", cc_desc.lower())
        with self.assertRaisesRegex(ValueError, "requires 'repo'"):
            mcp.translate_tool("remote_exec", {"repo": "", "argv": ["ls"]})
        _, ex_empty_repo, _ = mcp.translate_tool("remote_exec", {"repo": "", "no_sync": True, "argv": ["ls"]})
        self.assertIsNone(ex_empty_repo["repo"])
        self.assertTrue(ex_empty_repo["no_project"])
        tools_map_ex = mcp.TOOLS_BY_NAME["remote_exec"]["inputSchema"]["properties"]["timeout_sec"]
        self.assertEqual(
            tools_map_ex,
            {"type": "number", "exclusiveMinimum": 0, "description": tools_map_ex["description"]},
        )
        with self.assertRaisesRegex(ValueError, "Unknown argument"):
            mcp.translate_tool("remote_exec", {"repo": str(ROOT), "auto_host": True, "argv": ["true"]})
        with self.assertRaisesRegex(ValueError, "timeout_sec"):
            mcp.translate_tool("remote_exec", {"repo": str(ROOT), "argv": ["true"], "timeout_sec": 0})
        _, ex_null, _ = mcp.translate_tool("remote_exec", {"repo": str(ROOT), "argv": ["true"], "tail_bytes": None})
        self.assertEqual(ex_null["tail_bytes"], 8192)
        _, st_null, _ = mcp.translate_tool("remote_status", {"run_id": "rr-1", "tail_bytes": None, "limit": None})
        self.assertEqual((st_null["tail_bytes"], st_null["limit"]), (8192, 20))
        with tempfile.TemporaryDirectory() as tmp:
            t = Path(tmp)
            repo = t / "repo"
            repo.mkdir()
            _, pull_empty_rid, _ = mcp.translate_tool("remote_pull", {
                "run_id": "", "repo": str(repo), "shared_paths": ["x"], "destination": str(t / "out"),
            })
            self.assertIsNone(pull_empty_rid["run_id"])
            for bad_tool, bad_args in (
                ("remote_bind", {"repo": str(repo), "scope": ""}),
                ("remote_push", {"repo": str(repo), "source": "a", "target": ""}),
                ("remote_exec", {"repo": str(repo), "argv": ["true"], "if_busy": ""}),
            ):
                with self.assertRaisesRegex(ValueError, "must be one of"):
                    mcp.translate_tool(bad_tool, bad_args)
            _, ex_args, _ = mcp.translate_tool("remote_exec", {
                "repo": str(repo), "timeout_sec": 30, "if_busy": "fail", "argv": ["true"],
            })
            self.assertEqual(ex_args["if_busy"], "fail")
            self.assertEqual(ex_args["timeout_sec"], 30.0)

    def test_cli_rejects_global_host_repo_flags(self):
        with tempfile.TemporaryDirectory() as tmp:
            t = Path(tmp)
            env = {
                **os.environ,
                "PATH": str(t) + os.pathsep + os.environ.get("PATH", ""),
                "XDG_CONFIG_HOME": str(t / "xdg"),
                "XDG_CACHE_HOME": str(t / "cache"),
                "REMOTE_RUN_SSH_CONTROL": "0",
            }
            cli = [str(ROOT / "bin" / "remote-run")]
            for bad_cli, expected in (
                ([*cli, "--host", "host_a", "hosts"], "--host is not supported"),
                ([*cli, "--repo", str(t), "hosts"], "--repo is not supported"),
            ):
                bad_proc = subprocess.run(bad_cli, env=env, capture_output=True, text=True)
                self.assertNotEqual(bad_proc.returncode, 0)
                self.assertIn(expected, bad_proc.stderr)

    def test_e2e_sync_manifest_sha_across_hosts_and_dirty_state(self):
        with tempfile.TemporaryDirectory() as tmp:
            fx = _gpu_e2e_fixture(Path(tmp))
            cli, env, repo, custom_cfg = fx.cli, fx.env, fx.repo, fx.custom_cfg
            (repo / "dirty.txt").write_text("dirty-a")
            r_a = json.loads(subprocess.run(
                [*cli, "--config", str(custom_cfg), "exec", "--repo", str(repo), "--host", "host_a", "--", "true"],
                env=env, capture_output=True, text=True, check=True,
            ).stdout)
            r_b = json.loads(subprocess.run(
                [*cli, "--config", str(custom_cfg), "exec", "--repo", str(repo), "--host", "host_b", "--", "true"],
                env=env, capture_output=True, text=True, check=True,
            ).stdout)
            sha1 = r_a["sync_manifest_sha256"]
            self.assertEqual(len(sha1), 64)
            self.assertEqual(r_b["sync_manifest_sha256"], sha1)
            r_nosync = json.loads(subprocess.run(
                [*cli, "--config", str(custom_cfg), "exec", "--repo", str(repo), "--host", "host_a", "--no-sync", "--", "true"],
                env=env, capture_output=True, text=True, check=True,
            ).stdout)
            self.assertEqual(r_nosync["sync_manifest_sha256"], sha1)
            (repo / "dirty.txt").write_text("dirty-b")
            r_edited = json.loads(subprocess.run(
                [*cli, "--config", str(custom_cfg), "exec", "--repo", str(repo), "--host", "host_a", "--", "true"],
                env=env, capture_output=True, text=True, check=True,
            ).stdout)
            self.assertNotEqual(r_edited["sync_manifest_sha256"], sha1)

    def test_e2e_doctor_all_check_path_env_secrecy_and_exit_codes(self):
        with tempfile.TemporaryDirectory() as tmp:
            fx = _gpu_e2e_fixture(Path(tmp))
            t, cli, env, repo, custom_cfg = fx.t, fx.cli, fx.env, fx.repo, fx.custom_cfg
            for h in ("host_a", "host_b"):
                subprocess.run(
                    [*cli, "--config", str(custom_cfg), "sync", "--repo", str(repo), "--host", h],
                    env=env, capture_output=True, text=True, check=True,
                )
            secret_dir = t / "very_secret_data_root"
            (secret_dir / "v1").mkdir(parents=True)
            (secret_dir / "v1" / "sample.bin").write_bytes(b"ok")
            subprocess.run(
                [*cli, "--config", str(custom_cfg), "bind", "--repo", str(repo), "--scope", "repo", "--host", "host_a", "--gpus", "0", "--env", f"DATA_SECRET={secret_dir}"],
                env=env, capture_output=True, text=True, check=True,
            )
            doc_env = subprocess.run(
                [*cli, "--config", str(custom_cfg), "doctor", "--repo", str(repo), "--all", "--check-path", "env:DATA_SECRET/v1"],
                env=env, capture_output=True, text=True,
            )
            self.assertEqual(doc_env.returncode, 0)  # host_a is ready while host_b lacks DATA_SECRET
            self.assertNotIn(str(secret_dir), doc_env.stdout)
            doc_env_json = json.loads(doc_env.stdout)
            ha = next(h for h in doc_env_json["hosts"] if h["host"] == "host_a")
            hb = next(h for h in doc_env_json["hosts"] if h["host"] == "host_b")
            self.assertEqual(ha["status"], "ready")
            self.assertEqual(hb["status"], "checks_failed")
            self.assertTrue(ha["path_checks"][0]["ok"])
            self.assertEqual(hb["path_checks"][0]["reason"], "env_unset:DATA_SECRET")

            doc_none_ready = subprocess.run(
                [*cli, "--config", str(custom_cfg), "doctor", "--repo", str(repo), "--all", "--check-path", "env:TOTALLY_MISSING"],
                env=env, capture_output=True, text=True,
            )
            self.assertEqual(doc_none_ready.returncode, 2)  # zero ready hosts -> exit 2

    def test_e2e_gpu_if_busy_fail_skips_sync_and_reports_blockers(self):
        with tempfile.TemporaryDirectory() as tmp:
            fx = _gpu_e2e_fixture(Path(tmp))
            cli, env, repo, custom_cfg = fx.cli, fx.env, fx.repo, fx.custom_cfg
            root_a = fx.root_a
            subprocess.run(
                [*cli, "--config", str(custom_cfg), "sync", "--repo", str(repo), "--host", "host_a"],
                env=env, capture_output=True, text=True, check=True,
            )
            gpu_live = json.loads(subprocess.run(
                [*cli, "--config", str(custom_cfg), "exec", "--repo", str(repo), "--host", "host_a", "--gpus", "0", "--no-sync", "--wait", "0", "--", "sleep", "15"],
                env=env, capture_output=True, text=True, check=True,
            ).stdout)
            live_rid = gpu_live["run_id"]
            try:
                deadline = time.monotonic() + 5.0
                st_live = {}
                while time.monotonic() < deadline:
                    st_live = json.loads(subprocess.run(
                        [*cli, "--config", str(custom_cfg), "status", live_rid, "--host", "host_a"],
                        env=env, capture_output=True, text=True, check=True,
                    ).stdout)
                    if st_live.get("status") == "running":
                        break
                    time.sleep(0.05)
                self.assertEqual(st_live.get("status"), "running")
                (repo / "app.txt").write_text("MUST_NOT_SYNC_WHEN_BUSY\n")
                busy_ws_proc = subprocess.run(
                    [*cli, "--config", str(custom_cfg), "exec", "--repo", str(repo), "--host", "host_a", "--no-gpu", "--if-busy", "fail", "--", "true"],
                    env=env, capture_output=True, text=True,
                )
                self.assertEqual(busy_ws_proc.returncode, 2)
                busy_ws_out = json.loads(busy_ws_proc.stdout)
                self.assertEqual(busy_ws_out["status"], "busy")
                self.assertEqual(busy_ws_out["reason"], "workspace_active")
                self.assertIn(live_rid, busy_ws_out.get("active_workdir_runs", []))

                busy_proc = subprocess.run(
                    [*cli, "--config", str(custom_cfg), "exec", "--repo", str(repo), "--workspace", "ws2", "--host", "host_a", "--gpus", "0", "--if-busy", "fail", "--", "true"],
                    env=env, capture_output=True, text=True,
                )
                self.assertEqual(busy_proc.returncode, 2)
                busy_out = json.loads(busy_proc.stdout)
                self.assertEqual(busy_out["status"], "busy")
                self.assertEqual(busy_out["reason"], "gpu_busy")
                self.assertFalse(busy_out["submitted"])
                self.assertIn(live_rid, busy_out.get("blocked_by_runs", []))
                self.assertFalse((root_a / "projects" / "e2e-cons" / "workspaces" / "ws2").exists())
                remote_app = root_a / "projects" / "e2e-cons" / "workspaces" / "default" / "app.txt"
                self.assertEqual(remote_app.read_text(), "v1\n")
            finally:
                subprocess.run(
                    [*cli, "--config", str(custom_cfg), "cancel", live_rid, "--host", "host_a"],
                    env=env, capture_output=True, text=True, check=True,
                )

    def test_wheel_build_and_isolated_install(self):
        with tempfile.TemporaryDirectory() as tmp:
            fx = _gpu_e2e_fixture(Path(tmp))
            t, env, custom_cfg = fx.t, fx.env, fx.custom_cfg
            pyproject_data = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))
            self.assertEqual(pyproject_data["build-system"]["requires"], ["setuptools>=77"])
            self.assertEqual(pyproject_data["project"]["license"], "MIT")
            self.assertEqual(pyproject_data["project"]["license-files"], ["LICENSE"])
            self.assertEqual(pyproject_data["project"]["dependencies"], [])
            self.assertEqual(pyproject_data["project"]["scripts"], {
                "remote-run": "remote_run:main",
                "remote-run-mcp": "remote_run_mcp:main",
            })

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
                for fname in ("pyproject.toml", "LICENSE", "README.md", "remote_run.py", "remote_run_mcp.py"):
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
                    ep_name = next((n for n in names if n.endswith(".dist-info/entry_points.txt")), "")
                    self.assertTrue(ep_name)
                    ep_text = zf.read(ep_name).decode("utf-8")
                    self.assertIn("remote-run = remote_run:main", ep_text)
                    self.assertIn("remote-run-mcp = remote_run_mcp:main", ep_text)
                    self.assertTrue(any(n.endswith("LICENSE") and ".dist-info/" in n for n in names))
                    zf.extractall(site_dir)
            else:
                site_dir.mkdir()
                for mod in pyproject_data["tool"]["setuptools"]["py-modules"]:
                    shutil.copy2(ROOT / f"{mod}.py", site_dir / f"{mod}.py")
                for pkg in pyproject_data["tool"]["setuptools"]["packages"]:
                    rel_pkg = Path(*pkg.split("."))
                    shutil.copytree(
                        ROOT / rel_pkg, site_dir / rel_pkg,
                        ignore=shutil.ignore_patterns("__pycache__"), dirs_exist_ok=True,
                    )
            pkg_env = {**env, "PYTHONPATH": str(site_dir)}
            ver_installed = subprocess.run(
                [sys.executable, "-B", "-c",
                 "import sys, remote_run, remote_run_local.transport as tr; "
                 "(None if (len(tr.worker_digest()) == 64 and '_MODS' in tr.worker_source() and 'zlib.decompress(base64.b64decode' in tr.worker_source()) else (_ for _ in ()).throw(AssertionError('worker load failed'))); "
                 "sys.argv=['remote-run','--version']; remote_run.main()"],
                cwd=t, env=pkg_env, capture_output=True, text=True, check=True,
            )
            self.assertIn("2.0.0", ver_installed.stdout)
            mcp_reqs = "\n".join([
                json.dumps({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2025-06-18"}}),
                json.dumps({"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}}),
                json.dumps({"jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": {"name": "remote_hosts", "arguments": {"config": str(custom_cfg)}}}),
            ]) + "\n"
            mcp_installed = subprocess.run(
                [sys.executable, "-B", "-c", "import remote_run_mcp; remote_run_mcp.main()"],
                cwd=t, input=mcp_reqs, env=pkg_env, capture_output=True, text=True, check=True,
            )
            mres = {json.loads(line)["id"]: json.loads(line) for line in mcp_installed.stdout.splitlines() if line.strip()}
            self.assertEqual(len(mres[2]["result"]["tools"]), 16)
            self.assertEqual(mres[3]["result"]["structuredContent"]["default_host"], "host_a")


if __name__ == "__main__":
    unittest.main()
