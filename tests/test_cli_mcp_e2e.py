"""CLI, MCP stdio protocol, and standalone-worker end-to-end tests for remote-run v2."""
from __future__ import annotations

import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

import remote_run_mcp as mcp


def make_exec(path: Path, body: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(body, encoding="utf-8")
    path.chmod(0o755)
    return path


def git(repo: Path, *args: str) -> str:
    env = {
        **os.environ,
        "GIT_CONFIG_GLOBAL": os.devnull,
        "GIT_CONFIG_NOSYSTEM": "1",
        "GIT_TEMPLATE_DIR": "",
    }
    res = subprocess.run(["git", *args], cwd=repo, env=env, capture_output=True, text=True, check=True)
    return res.stdout.strip()


def install_fake_ssh_tmux(fake_bin: Path, remote_cwd: Path, tmux_state: Path) -> None:
    remote_cwd.mkdir(parents=True, exist_ok=True)
    tmux_state.mkdir(parents=True, exist_ok=True)
    make_exec(
        fake_bin / "ssh",
        f"#!/usr/bin/env python3\n"
        f"import os, subprocess, sys\n"
        f"args = sys.argv[1:]\n"
        f"i = 0\n"
        f"while i < len(args):\n"
        f"    a = args[i]\n"
        f"    if a in ('-o', '-p', '-l', '-i'):\n"
        f"        i += 2\n"
        f"    elif a.startswith('-'):\n"
        f"        i += 1\n"
        f"    else:\n"
        f"        break\n"
        f"remote_cmd = ' '.join(args[i+1:])\n"
        f"env = dict(os.environ)\n"
        f"env.pop('PYTHONPATH', None)\n"
        f"p = subprocess.run(['/bin/sh', '-c', remote_cmd], cwd={str(remote_cwd)!r}, env=env)\n"
        f"sys.exit(p.returncode)\n",
    )
    make_exec(
        fake_bin / "tmux",
        f"#!/usr/bin/env python3\n"
        f"import os, pathlib, subprocess, sys\n"
        f"args = sys.argv[1:]\n"
        f"state = pathlib.Path({str(tmux_state)!r})\n"
        f"if args[:1] == ['new-session']:\n"
        f"    sess = args[args.index('-s') + 1]\n"
        f"    cwd = args[args.index('-c') + 1]\n"
        f"    cmd = args[args.index('--') + 1:]\n"
        f"    p = subprocess.Popen(cmd, cwd=cwd, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True)\n"
        f"    (state / sess).write_text(str(p.pid))\n"
        f"    sys.exit(0)\n"
        f"if args[:1] == ['has-session']:\n"
        f"    sess = args[args.index('-t') + 1].lstrip('=')\n"
        f"    pf = state / sess\n"
        f"    if not pf.is_file(): sys.exit(1)\n"
        f"    try:\n"
        f"        os.kill(int(pf.read_text().strip()), 0)\n"
        f"        sys.exit(0)\n"
        f"    except OSError:\n"
        f"        sys.exit(1)\n"
        f"if args[:1] == ['list-sessions']:\n"
        f"    for f in state.iterdir():\n"
        f"        try:\n"
        f"            os.kill(int(f.read_text().strip()), 0)\n"
        f"            print(f.name)\n"
        f"        except OSError:\n"
        f"            pass\n"
        f"    sys.exit(0)\n"
        f"sys.exit(0)\n",
    )


class CliMcpAndE2ETests(unittest.TestCase):
    def test_bin_launchers_and_mcp_protocol_schemas(self):
        with tempfile.TemporaryDirectory() as tmp:
            t = Path(tmp)
            xdg = t / "xdg"
            cfg_file = xdg / "remote-run" / "hosts.toml"
            cfg_file.parent.mkdir(parents=True)
            cfg_file.write_text('schema_version = 2\ndefault_host = "b"\n[hosts.b]\nssh = "s"\n')

            env = {
                **os.environ,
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
            self.assertEqual(tools["remote_transfer"]["inputSchema"]["required"], ["repo", "from_host", "to_host", "paths"])
            self.assertFalse(tools["remote_transfer"]["annotations"]["readOnlyHint"])
            self.assertTrue(tools["remote_transfer"]["annotations"]["destructiveHint"])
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

    def test_full_local_e2e_standalone_worker_sync_exec_status_pull_prune(self):
        """End-to-end test over a local fake SSH shim that runs the shipped remote_worker.py in isolation."""
        with tempfile.TemporaryDirectory() as tmp:
            t = Path(tmp)
            xdg = t / "xdg"
            fake_bin = t / "fake_bin"
            remote_root = t / "remote_root"
            repo = t / "demo_repo"
            pull_dest = t / "pulled_out"

            # Fake SSH + tmux shims execute remote_worker.py locally in isolated dirs.
            install_fake_ssh_tmux(fake_bin, t / "remote_empty_cwd", t / "tmux_pids")

            # Configure hosts.toml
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

            # Create a polyglot Git repo with tracked results/ and a custom script.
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
            cli = [str(ROOT / "bin" / "remote-run")]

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

            # 3. Pull artifacts + registered shared-dir file atomically (staged from pinned descriptors).
            pulled = json.loads(subprocess.run(
                [*cli, "pull", run_id, str(pull_dest), "--path", "shared-cache/item.txt"],
                env=env, capture_output=True, text=True, check=True,
            ).stdout)
            self.assertEqual(pulled["status"], "completed")
            self.assertTrue((pull_dest / "artifacts" / "report.txt").is_file())
            self.assertFalse((pull_dest / "artifacts" / "debug.trace").exists())
            self.assertEqual((pull_dest / "workspace" / "shared-cache" / "item.txt").read_text().strip(), "shared-val")
            # Remote pull stage must be cleaned up automatically.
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
            import remote_run_mcp as mcp
            with self.assertRaisesRegex(ValueError, "non-empty"):
                mcp.translate_tool("remote_exec", {"argv": ["true"], "no_sync": True, "gpus": []})
            with self.assertRaisesRegex(ValueError, "non-empty"):
                mcp.translate_tool("remote_bind", {"repo": str(repo), "gpus": []})

    def test_e2e_push_remote_run_shared_and_cross_host_transfer(self):
        with tempfile.TemporaryDirectory() as tmp:
            t = Path(tmp)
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

            # Gitignored local payloads to push into $REMOTE_RUN_SHARED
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
            cli = [str(ROOT / "bin" / "remote-run")]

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

            # 4. Cross-host shared transfer host_a -> host_b via real binary relay
            x1 = json.loads(subprocess.run(
                [*cli, "transfer", "--repo", str(repo), "--from-host", "host_a", "--to-host", "host_b",
                 "--scope", "shared", "--path", "renamed/data.bin", "--path", "bundle_out"],
                env=env, capture_output=True, text=True, check=True,
            ).stdout)
            self.assertEqual(
                x1["transferred_files"],
                ["bundle_out/sub/deep.txt", "bundle_out/tool.sh", "renamed/data.bin"],
            )
            shared_b = root_b / "projects" / "xfer-e2e" / "shared"
            self.assertEqual((shared_b / "renamed" / "data.bin").read_bytes(), b"payload-v2\n")
            self.assertEqual((shared_b / "bundle_out" / "sub" / "deep.txt").read_text(), "deep-data\n")
            self.assertNotEqual((shared_b / "bundle_out" / "tool.sh").stat().st_mode & 0o111, 0)
            self.assertEqual(list((root_b / "transfer-stages").iterdir()) if (root_b / "transfer-stages").is_dir() else [], [])

            # Second identical transfer skips all
            x2 = json.loads(subprocess.run(
                [*cli, "transfer", "--repo", str(repo), "--from-host", "host_a", "--to-host", "host_b",
                 "--scope", "shared", "--path", "renamed/data.bin", "--path", "bundle_out"],
                env=env, capture_output=True, text=True, check=True,
            ).stdout)
            self.assertEqual(x2["transferred_files"], [])
            self.assertEqual(
                sorted(x2["skipped_unchanged"]),
                ["bundle_out/sub/deep.txt", "bundle_out/tool.sh", "renamed/data.bin"],
            )

            # 5. Workspace transfer alongside active run on host_b (overwrite=False allowed, overwrite=True refused)
            ws_a = root_a / "projects" / "xfer-e2e" / "workspaces" / "default"
            ws_b = root_b / "projects" / "xfer-e2e" / "workspaces" / "default"
            (ws_a / "outputs" / "fold_0").mkdir(parents=True)
            (ws_a / "outputs" / "fold_0" / "weights.bin").write_bytes(b"weights-v1")

            run_b = json.loads(subprocess.run(
                [*cli, "exec", "--repo", str(repo), "--host", "host_b", "--no-sync", "--wait", "0", "--", "sleep", "15"],
                env=env, capture_output=True, text=True, check=True,
            ).stdout)
            run_id_b = run_b["run_id"]
            try:
                xw = json.loads(subprocess.run(
                    [*cli, "transfer", "--repo", str(repo), "--from-host", "host_a", "--to-host", "host_b",
                     "--scope", "workspace", "--path", "outputs/fold_0"],
                    env=env, capture_output=True, text=True, check=True,
                ).stdout)
                self.assertEqual(xw["transferred_files"], ["outputs/fold_0/weights.bin"])
                self.assertIn(run_id_b, xw["to_active_runs_warning"])
                self.assertEqual((ws_b / "outputs" / "fold_0" / "weights.bin").read_bytes(), b"weights-v1")

                # Modify weights on host_a and attempt --overwrite while active run is live -> MUST fail
                (ws_a / "outputs" / "fold_0" / "weights.bin").write_bytes(b"weights-v2")
                xw_refused = subprocess.run(
                    [*cli, "transfer", "--repo", str(repo), "--from-host", "host_a", "--to-host", "host_b",
                     "--scope", "workspace", "--path", "outputs/fold_0", "--overwrite"],
                    env=env, capture_output=True, text=True,
                )
                self.assertEqual(xw_refused.returncode, 1)
                self.assertIn("active runs", xw_refused.stderr)
            finally:
                subprocess.run(
                    [*cli, "cancel", run_id_b, "--host", "host_b"],
                    env=env, capture_output=True, text=True, check=True,
                )

            # After canceling active run, --overwrite succeeds cleanly
            xw_ov = json.loads(subprocess.run(
                [*cli, "transfer", "--repo", str(repo), "--from-host", "host_a", "--to-host", "host_b",
                 "--scope", "workspace", "--path", "outputs/fold_0", "--overwrite"],
                env=env, capture_output=True, text=True, check=True,
            ).stdout)
            self.assertEqual(xw_ov["transferred_files"], ["outputs/fold_0/weights.bin"])
            self.assertEqual((ws_b / "outputs" / "fold_0" / "weights.bin").read_bytes(), b"weights-v2")

            # [workspace].shared under --scope workspace rejects with --scope shared hint
            sh_refused = subprocess.run(
                [*cli, "transfer", "--repo", str(repo), "--from-host", "host_a", "--to-host", "host_b",
                 "--scope", "workspace", "--path", "shared-cache"],
                env=env, capture_output=True, text=True,
            )
            self.assertEqual(sh_refused.returncode, 1)
            self.assertIn("--scope shared", sh_refused.stderr)

            # 6. Direct pull from $REMOTE_RUN_SHARED without run_id AND run-scoped pull with --shared-path --paths-only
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

            # 7. MCP schema count stays at 16, new require/timeout validation works, and E2E --timeout / hostless lookup / cache hit work.
            self.assertEqual(len(mcp.TOOLS), 16)
            with self.assertRaisesRegex(ValueError, "Unknown key"):
                mcp.translate_tool("remote_exec", {"repo": str(repo), "auto_host": True, "argv": ["true"], "require": {"bad": 1}})
            with self.assertRaisesRegex(ValueError, "timeout_sec"):
                mcp.translate_tool("remote_exec", {"repo": str(repo), "argv": ["true"], "timeout_sec": 0})
            _, ex_args, _ = mcp.translate_tool("remote_exec", {
                "repo": str(repo), "auto_host": True, "policy": "fast", "timeout_sec": 30,
                "require": {"min_cpus": 1}, "argv": ["true"],
            })
            self.assertTrue(ex_args["auto_host"])
            self.assertEqual(ex_args["timeout_sec"], 30.0)

            to_proc = subprocess.run(
                [*cli, "exec", "--repo", str(repo), "--host", "host_b", "--no-sync", "--timeout", "0.25", "--wait", "5", "--shell", "sleep 20"],
                env=env, capture_output=True, text=True,
            )
            self.assertEqual(to_proc.returncode, 2)
            to_res = json.loads(to_proc.stdout)
            self.assertEqual(to_res["status"], "timed_out")
            # Status WITHOUT --host (and WITHOUT --repo!) resolves non-default host_b from run-index.jsonl.
            st_inferred = json.loads(subprocess.run(
                [*cli, "status", to_res["run_id"]],
                env=env, capture_output=True, text=True, check=True,
            ).stdout)
            self.assertEqual(st_inferred["host"], "host_b")
            self.assertEqual(st_inferred["status"], "timed_out")
            self.assertTrue(any((root_b / "cache").glob("worker-*.py")))

            # Read-only doctor --all --check-path checks shared path & evaluates placement cleanly.
            doc_pool = json.loads(subprocess.run(
                [*cli, "doctor", "--repo", str(repo), "--all", "--check-path", "shared:renamed/data.bin", "--min-cpus", "1"],
                env=env, capture_output=True, text=True, check=True,
            ).stdout)
            self.assertIn("placement", doc_pool)
            self.assertEqual(doc_pool["placement"]["recommended_host"], "host_a")


if __name__ == "__main__":
    unittest.main()
