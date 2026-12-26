"""End-to-end CLI tests covering v3 init, status, --gpu auto/busy/queue, logs, pull, ssh, skill, and exit codes."""
from __future__ import annotations

import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from tests._helpers import CLI_PY, ROOT, init_git_repo, install_fake_ssh_tmux, make_e2e_env, make_exec


def _run_cli(args: list[str], *, cwd: Path, env: dict[str, str], check_json: bool = True, input_text: str | None = None):
    proc = subprocess.run([*CLI_PY, *args], cwd=cwd, env=env, input=input_text, capture_output=True, text=True, timeout=45)
    data = json.loads(proc.stdout) if check_json and proc.stdout.strip().startswith("{") else None
    return proc, data


class CliE2ETests(unittest.TestCase):
    def _setup(self, td: str):
        base = Path(td)
        fake_bin = base / "bin"
        remote_home = base / "remote_home"
        tmux_state = base / "tmux_state"
        xdg = base / "xdg_cfg"
        repo = base / "myproj"
        install_fake_ssh_tmux(fake_bin, base, tmux_state)
        init_git_repo(repo)
        env = make_e2e_env(base, fake_bin, xdg)
        env["FAKE_SSH_HOME"] = str(remote_home)
        cfg_file = xdg / "remote-run.toml"
        return base, repo, env, cfg_file, remote_home

    def test_init_status_config_host_rm_and_human_mode(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            base, repo, env, cfg_file, remote_home = self._setup(td)
            # Day-0 zero-config trial: status works with no global or repo config files
            p_d0, env_d0 = _run_cli(["status", "gpu1"], cwd=repo, env=env)
            self.assertEqual(p_d0.returncode, 0, p_d0.stderr)
            self.assertEqual(env_d0["status"], "ready")
            self.assertFalse(cfg_file.exists())

            p_init, env_init = _run_cli(
                ["init", "--host", "gpu1", "--root", str(remote_home / "rr3"), "--venv", ".venv", "-y"],
                cwd=repo, env=env,
            )
            self.assertEqual(p_init.returncode, 0, p_init.stderr)
            self.assertTrue(env_init["ok"])
            self.assertTrue(cfg_file.is_file())
            self.assertTrue((repo / ".remote-run.local.toml").is_file())
            # Must never create/touch user .ssh/config
            self.assertFalse((Path(env["HOME"]) / ".ssh" / "config").exists())

            p_st, env_st = _run_cli(["status"], cwd=repo, env=env)
            self.assertEqual(p_st.returncode, 0)
            self.assertEqual(env_st["status"], "ready")
            self.assertEqual(len(env_st["data"]["hosts"][0]["gpus"]), 2)

            # Force human output on non-TTY via REMOTE_RUN_FORMAT=human
            env_h = {**env, "REMOTE_RUN_FORMAT": "human"}
            p_h, _ = _run_cli(["status"], cwd=repo, env=env_h, check_json=False)
            self.assertEqual(p_h.returncode, 0)
            self.assertIn("Fake RTX 4090", p_h.stdout)

            p_cfg, env_cfg = _run_cli(["config"], cwd=repo, env=env)
            self.assertEqual(p_cfg.returncode, 0)
            self.assertEqual(env_cfg["data"]["host"]["name"], "gpu1")

            p_hls, env_hls = _run_cli(["host", "ls"], cwd=repo, env=env)
            self.assertEqual(p_hls.returncode, 0)
            self.assertEqual(env_hls["data"]["hosts"][0]["name"], "gpu1")

            p_hrm, env_hrm = _run_cli(["host", "rm", "gpu1"], cwd=repo, env=env)
            self.assertEqual(p_hrm.returncode, 0)
            self.assertEqual(env_hrm["status"], "removed")

    def test_run_gpu_auto_logs_wait_env_secret_and_ssh_splitter(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            base, repo, env, cfg_file, remote_home = self._setup(td)
            ssh_log = base / "ssh.log"
            env["FAKE_SSH_LOG"] = str(ssh_log)
            env["MY_LOCAL_TOKEN"] = "super_secret_token_value"

            _run_cli(
                ["init", "--host", "gpu1", "--root", str(remote_home / "rr3"), "--no-probe", "-y"],
                cwd=repo, env=env,
            )

            # Detached run with --gpu auto and -e MY_LOCAL_TOKEN (no =value leak)
            p_sub, d_sub = _run_cli([
                "run", "-d", "--gpu", "auto", "-e", "MY_LOCAL_TOKEN", "--label", "toktest", "--",
                sys.executable, "-c",
                "import os, pathlib; print('CUDA=' + os.environ['CUDA_VISIBLE_DEVICES']); "
                "print('TOK=' + os.environ['MY_LOCAL_TOKEN']); "
                "pathlib.Path('out.txt').write_text('artifact_ok')",
            ], cwd=repo, env=env)
            self.assertEqual(p_sub.returncode, 0, p_sub.stdout + p_sub.stderr)
            self.assertTrue(d_sub["ok"])
            rid = d_sub["data"]["run_id"]

            # `logs --wait last` must NOT treat `last` as value of `--wait`
            p_log, d_log = _run_cli(["logs", "--wait", "last"], cwd=repo, env=env)
            self.assertEqual(p_log.returncode, 0, p_log.stdout + p_log.stderr)
            self.assertEqual(d_log["status"], "completed")
            self.assertIn("CUDA=1", d_log["data"]["log"]["text"])
            self.assertIn("TOK=super_secret_token_value", d_log["data"]["log"]["text"])

            # `ps`, `push`, and `clean`
            p_ps, d_ps = _run_cli(["ps"], cwd=repo, env=env)
            self.assertEqual(p_ps.returncode, 0)
            self.assertTrue(any(r["run_id"] == rid for r in d_ps["data"]["runs"]))

            data_dir = base / "local_data"
            data_dir.mkdir()
            (data_dir / "sample.bin").write_bytes(b"PAYLOAD")
            p_push, d_push = _run_cli(["push", str(data_dir), "ds"], cwd=repo, env=env)
            self.assertEqual(p_push.returncode, 0, p_push.stdout + p_push.stderr)
            self.assertEqual(d_push["status"], "pushed")

            # Pull workspace file generated remotely right back into repo & pull run bundle
            p_pull, d_pull = _run_cli(["pull", "out.txt"], cwd=repo, env=env)
            self.assertEqual(p_pull.returncode, 0, p_pull.stdout + p_pull.stderr)
            self.assertEqual((repo / "out.txt").read_text(), "artifact_ok")
            p_rp, d_rp = _run_cli(["pull", "--run", rid], cwd=repo, env=env)
            self.assertEqual(p_rp.returncode, 0, p_rp.stdout + p_rp.stderr)
            self.assertTrue((Path(d_rp["data"]["destination"]) / "run.log").is_file())

            # Reject bad tunnel spec cleanly with exit 2
            p_tun, _ = _run_cli(["tunnel", "gpu1", "0"], cwd=repo, env=env)
            self.assertEqual(p_tun.returncode, 2)

            # Launch long run then test busy fail (exit 1) vs --queue (exit 0) and cancel
            p_long, d_long = _run_cli([
                "run", "-d", "--gpu", "1", "--no-sync", "--", sys.executable, "-c", "import time; time.sleep(20)",
            ], cwd=repo, env=env)
            self.assertEqual(p_long.returncode, 0)
            long_rid = d_long["data"]["run_id"]
            p_busy, d_busy = _run_cli([
                "run", "-d", "--gpu", "1", "--no-sync", "--", "echo", "wont_run",
            ], cwd=repo, env=env)
            self.assertEqual(p_busy.returncode, 1)
            self.assertEqual(d_busy["status"], "busy")
            p_busy_raw, _ = _run_cli([
                "run", "-f", "--gpu", "1", "--no-sync", "--", "echo", "wont_run",
            ], cwd=repo, env=env, check_json=False)
            self.assertEqual(p_busy_raw.returncode, 1)
            self.assertEqual(p_busy_raw.stdout, "")
            self.assertIn("busy", p_busy_raw.stderr)
            self.assertIn("--queue", p_busy_raw.stderr)

            p_q, d_q = _run_cli([
                "run", "-d", "--gpu", "1", "--queue", "--no-sync", "--", "echo", "queued_ok",
            ], cwd=repo, env=env)
            self.assertEqual(p_q.returncode, 0)
            q_rid = d_q["data"]["run_id"]

            _run_cli(["cancel", q_rid], cwd=repo, env=env)
            p_can, d_can = _run_cli(["cancel", long_rid], cwd=repo, env=env)
            self.assertEqual(p_can.returncode, 0)
            self.assertEqual(d_can["status"], "cancelled")

            # Pre-'--' splitter with `ssh --json -- ...` and raw stream `ssh -- ...`
            p_ssh_j, d_ssh_j = _run_cli(
                ["ssh", "gpu1", "-e", "MY_LOCAL_TOKEN", "--json", "--", "sh", "-c", "printf %s \"$MY_LOCAL_TOKEN\""],
                cwd=repo, env=env,
            )
            self.assertEqual(p_ssh_j.returncode, 0, p_ssh_j.stdout + p_ssh_j.stderr)
            self.assertEqual(d_ssh_j["data"]["stdout"], "super_secret_token_value")

            p_ssh_raw, _ = _run_cli(["ssh", "gpu1", "--", "echo", "RAW_OK"], cwd=repo, env=env, check_json=False)
            self.assertEqual(p_ssh_raw.returncode, 0)
            self.assertEqual(p_ssh_raw.stdout.strip(), "RAW_OK")

            # Single-arg OpenSSH-style shell string runs in bash; multi-arg stays argv-safe
            p_ssh_sh, d_ssh_sh = _run_cli(
                ["ssh", "gpu1", "-e", "MY_LOCAL_TOKEN", "--json", "--", "printf '%s' \"$MY_LOCAL_TOKEN\" | tr a-z A-Z; printf ':OK'"],
                cwd=repo, env=env,
            )
            self.assertEqual(p_ssh_sh.returncode, 0, p_ssh_sh.stdout + p_ssh_sh.stderr)
            self.assertEqual(d_ssh_sh["data"]["stdout"], "SUPER_SECRET_TOKEN_VALUE:OK")

            p_ssh_argv, d_ssh_argv = _run_cli(
                ["ssh", "gpu1", "--json", "--", "printf", "%s", "safe;echo INJECTED"],
                cwd=repo, env=env,
            )
            self.assertEqual(p_ssh_argv.returncode, 0, p_ssh_argv.stdout + p_ssh_argv.stderr)
            self.assertEqual(d_ssh_argv["data"]["stdout"], "safe;echo INJECTED")

            p_ssh_empty, _ = _run_cli(["ssh", "gpu1", "--", "   "], cwd=repo, env=env)
            self.assertEqual(p_ssh_empty.returncode, 2)

            # Secret token value must NEVER appear anywhere in SSH argv log
            self.assertNotIn("super_secret_token_value", ssh_log.read_text())

            # Audit regressions:
            # 1) run -f --json emits strictly one JSON object (no raw log prefix)
            p_fj, d_fj = _run_cli(["run", "-f", "--json", "--no-sync", "--gpu", "none", "--", sys.executable, "-c", "print('JSON_F_OK')"], cwd=repo, env=env)
            self.assertEqual(p_fj.returncode, 0, p_fj.stdout + p_fj.stderr)
            self.assertIn("JSON_F_OK", d_fj["data"]["log"]["text"])

            # 2) -d -f together is rejected (exit 2)
            p_df, _ = _run_cli(["run", "-d", "-f", "--gpu", "none", "--", "echo", "no"], cwd=repo, env=env)
            self.assertEqual(p_df.returncode, 2)

            # 3) logs -f raw stream emits no status banner on stdout
            p_lf, _ = _run_cli(["logs", "-f", rid], cwd=repo, env=env, check_json=False)
            self.assertEqual(p_lf.returncode, 0)
            self.assertNotIn(rid, p_lf.stdout)
            self.assertIn("CUDA=1", p_lf.stdout)

            # 4) logs -f --json includes early lines (no lost snapshot text)
            p_lfj, d_lfj = _run_cli(["logs", "-f", "--json", rid], cwd=repo, env=env)
            self.assertEqual(p_lfj.returncode, 0)
            self.assertIn("CUDA=1", d_lfj["data"]["log"]["text"])

            # 5) label/prefix stays scoped to current project unless -a
            other_repo = base / "other_repo"
            init_git_repo(other_repo)
            _run_cli(["init", "--host", "gpu1", "--root", str(remote_home / "rr3"), "--no-probe", "-y"], cwd=other_repo, env=env)
            p_cross, _ = _run_cli(["logs", "toktest"], cwd=other_repo, env=env)
            self.assertEqual(p_cross.returncode, 2)
            p_cross_all, d_cross_all = _run_cli(["logs", "-a", "toktest"], cwd=other_repo, env=env)
            self.assertEqual(p_cross_all.returncode, 0)
            self.assertEqual(d_cross_all["data"]["run_id"], rid)

            p_clean, d_clean = _run_cli(["clean", "--days", "0", "--apply"], cwd=repo, env=env)
            self.assertEqual(p_clean.returncode, 0)
            self.assertGreaterEqual(d_clean["data"]["runs_count"], 1)

    def test_unreachable_degraded_and_usage_exit_codes(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            base, repo, env, cfg_file, remote_home = self._setup(td)
            # COR-01: init rejects SSH option injection and invalid ports/roots before probe/save
            p_inj, _ = _run_cli(["init", "--host", "bad", "--ssh=-oProxyCommand=true", "--no-probe", "-y"], cwd=repo, env=env)
            self.assertEqual(p_inj.returncode, 2)
            self.assertFalse(cfg_file.exists())

            p_badp, _ = _run_cli(["init", "--host", "bad", "--port", "99999", "--no-probe", "-y"], cwd=repo, env=env)
            self.assertEqual(p_badp.returncode, 2)

            # COR-02: sync/push refused in non-project directory
            plain_dir = base / "plain_downloads"
            plain_dir.mkdir()
            _run_cli(
                ["init", "--host", "deadbox", "--root", str(remote_home / "rr3"), "--no-probe", "-y"],
                cwd=repo, env=env,
            )
            p_sync_plain, _ = _run_cli(["sync", "-n"], cwd=plain_dir, env=env)
            self.assertEqual(p_sync_plain.returncode, 2)

            # SEC-04: ssh outside repo still blocks reserved env keys (PATH, BASH_ENV)
            p_ssh_path, _ = _run_cli(["ssh", "deadbox", "-e", "PATH=/tmp/evil", "--json", "--", "echo", "x"], cwd=plain_dir, env=env)
            self.assertEqual(p_ssh_path.returncode, 2)

            # COR-12 / COR-13: invalid -C/--repo & pre-'--' run args exit 2
            p_crepo, _ = _run_cli(["-C", str(base / "missing_repo"), "run", "--gpu", "none", "--", "echo", "x"], cwd=base, env=env)
            self.assertEqual(p_crepo.returncode, 2)
            p_dd, _ = _run_cli(["run", "--gpu", "none", "python3", "--", "script.py"], cwd=repo, env=env)
            self.assertEqual(p_dd.returncode, 2)

            env_dead = {**env, "FAKE_SSH_DEAD_HOSTS": "deadbox"}
            p_st, d_st = _run_cli(["status"], cwd=repo, env=env_dead)
            self.assertEqual(p_st.returncode, 1)
            self.assertEqual(d_st["status"], "unreachable")

            # Broken project .remote-run.toml surfaces config_error in status (JSON & human)
            bad_proj = base / "bad_v2_repo"
            init_git_repo(bad_proj)
            (bad_proj / ".remote-run.toml").write_text('schema_version = 2\nproject = "bad"\n', encoding="utf-8")
            p_st_cli, d_st_cli = _run_cli(["status", "--host", "deadbox"], cwd=bad_proj, env=env)
            self.assertEqual(p_st_cli.returncode, 1)
            self.assertEqual(d_st_cli["status"], "degraded")
            self.assertIn("schema_version", d_st_cli["data"]["config_error"])
            self.assertEqual(d_st_cli["data"]["hosts"][0]["status"], "ready")

            p_st_bad, d_st_bad = _run_cli(["status"], cwd=bad_proj, env=env)
            self.assertEqual(p_st_bad.returncode, 1)
            self.assertEqual(d_st_bad["status"], "degraded")
            self.assertIn("schema_version", d_st_bad["data"]["config_error"])
            self.assertEqual(d_st_bad["data"]["hosts"][0]["status"], "ready")
            self.assertIn("config_error", d_st_bad["next"])
            self.assertNotIn("missing tools", d_st_bad["next"])

            p_st_bad_dead, d_st_bad_dead = _run_cli(["status"], cwd=bad_proj, env=env_dead)
            self.assertEqual(p_st_bad_dead.returncode, 1)
            self.assertIn("config_error", d_st_bad_dead["next"])
            self.assertIn("unreachable", d_st_bad_dead["next"])

            env_tty = {**env, "REMOTE_RUN_FORMAT": "human"}
            p_st_hum, _ = _run_cli(["status"], cwd=bad_proj, env=env_tty, check_json=False)
            self.assertEqual(p_st_hum.returncode, 1)
            self.assertIn("config error:", p_st_hum.stdout)
            self.assertIn("schema_version", p_st_hum.stdout)

            p_bad, d_bad = _run_cli(["run", "--bogus-flag"], cwd=repo, env=env)
            self.assertEqual(p_bad.returncode, 2)
            self.assertFalse(d_bad["ok"])

    def test_ssh_path_precedence_and_timeout_hint(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            base, repo, env, cfg_file, remote_home = self._setup(td)
            p_init, _ = _run_cli(
                ["init", "--host", "gpu1", "--root", str(remote_home / "rr3"), "--no-probe", "-y"],
                cwd=repo, env=env,
            )
            self.assertEqual(p_init.returncode, 0, p_init.stderr)

            cfg_txt = re.sub(
                r"(?m)^(\[hosts\.gpu1\]\n)",
                r'\1path = ["~/custom_bin"]\n',
                cfg_file.read_text(encoding="utf-8"),
                count=1,
            )
            cfg_file.write_text(cfg_txt, encoding="utf-8")
            make_exec(remote_home / "custom_bin" / "fake_uv", "#!/bin/sh\necho HOST_UV\n")

            # Host path works in repo (multi-arg exec and single-arg shell snippet) and outside repo
            p_exec, _ = _run_cli(["ssh", "gpu1", "--", "fake_uv"], cwd=repo, env=env, check_json=False)
            self.assertEqual(p_exec.returncode, 0, p_exec.stderr)
            self.assertEqual(p_exec.stdout.strip(), "HOST_UV")

            p_snip, _ = _run_cli(
                ["ssh", "gpu1", "--", "command -v fake_uv >/dev/null && fake_uv"],
                cwd=repo, env=env, check_json=False,
            )
            self.assertEqual(p_snip.returncode, 0, p_snip.stderr)
            self.assertEqual(p_snip.stdout.strip(), "HOST_UV")

            plain_dir = base / "plain_dir"
            plain_dir.mkdir()
            p_plain, _ = _run_cli(["ssh", "gpu1", "--", "fake_uv"], cwd=plain_dir, env=env, check_json=False)
            self.assertEqual(p_plain.returncode, 0, p_plain.stderr)
            self.assertEqual(p_plain.stdout.strip(), "HOST_UV")

            # Project relative path overrides host path; venv/bin overrides both
            (repo / ".remote-run.toml").write_text(
                'project = "myproj"\npath = ["proj_bin"]\n', encoding="utf-8",
            )
            make_exec(repo / "proj_bin" / "fake_uv", "#!/bin/sh\necho PROJ_UV\n")
            p_sync, _ = _run_cli(["sync"], cwd=repo, env=env)
            self.assertEqual(p_sync.returncode, 0, p_sync.stderr)
            p_proj, _ = _run_cli(["ssh", "gpu1", "--", "fake_uv"], cwd=repo, env=env, check_json=False)
            self.assertEqual(p_proj.returncode, 0, p_proj.stderr)
            self.assertEqual(p_proj.stdout.strip(), "PROJ_UV")

            make_exec(remote_home / "my_venv" / "bin" / "fake_uv", "#!/bin/sh\necho VENV_UV\n")
            p_venv, _ = _run_cli(
                ["ssh", "gpu1", "--venv", "~/my_venv", "--", "fake_uv"],
                cwd=repo, env=env, check_json=False,
            )
            self.assertEqual(p_venv.returncode, 0, p_venv.stderr)
            self.assertEqual(p_venv.stdout.strip(), "VENV_UV")

            # Raw-stream ssh timeout surfaces actionable hint to stderr while keeping stdout empty
            p_to_raw, _ = _run_cli(
                ["ssh", "gpu1", "--timeout", "0.3", "--", "sleep 5"],
                cwd=repo, env=env, check_json=False,
            )
            self.assertEqual(p_to_raw.returncode, 1)
            self.assertEqual(p_to_raw.stdout, "")
            self.assertIn("timed out", p_to_raw.stderr)
            self.assertIn("--timeout 0", p_to_raw.stderr)

            p_to_j, d_to_j = _run_cli(
                ["ssh", "gpu1", "--json", "--timeout", "0.3", "--", "sleep 5"],
                cwd=repo, env=env,
            )
            self.assertEqual(p_to_j.returncode, 1)
            self.assertEqual(d_to_j["status"], "timed_out")
            self.assertIn("--timeout 0", d_to_j["next"])

    def test_consistency_regressions(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            base, repo, env, cfg_file, remote_home = self._setup(td)
            p_init, _ = _run_cli(
                ["init", "--host", "gpu1", "--root", str(remote_home / "rr3"), "--no-probe", "-y"],
                cwd=repo, env=env,
            )
            self.assertEqual(p_init.returncode, 0, p_init.stderr)

            # 1) Active-workspace sync and run return status="busy" / exit 1 (not exit 2 RuntimeError)
            p_hold, d_hold = _run_cli([
                "run", "-d", "--gpu", "none", "--label", "ws_hold", "--", sys.executable, "-c", "import time; time.sleep(20)",
            ], cwd=repo, env=env)
            self.assertEqual(p_hold.returncode, 0, p_hold.stdout + p_hold.stderr)
            hold_rid = d_hold["data"]["run_id"]
            p_sb, d_sb = _run_cli(["sync"], cwd=repo, env=env)
            self.assertEqual(p_sb.returncode, 1, p_sb.stdout + p_sb.stderr)
            self.assertEqual(d_sb["status"], "busy")
            self.assertEqual(d_sb["data"]["reason"], "workspace_active")
            self.assertNotIn("--no-sync", d_sb["next"])
            p_rb, d_rb = _run_cli(["run", "--gpu", "none", "--", "echo", "no"], cwd=repo, env=env)
            self.assertEqual(p_rb.returncode, 1, p_rb.stdout + p_rb.stderr)
            self.assertEqual(d_rb["status"], "busy")
            self.assertEqual(d_rb["data"]["reason"], "workspace_active")
            _run_cli(["cancel", hold_rid], cwd=repo, env=env)

            # 2) Non-repo plain directory: run -d then logs last & cancel last resolve cleanly
            plain_dir = base / "scratch_dir"
            plain_dir.mkdir()
            p_ad, d_ad = _run_cli([
                "run", "-d", "--gpu", "none", "--", sys.executable, "-c", "print('ADHOC_OK')",
            ], cwd=plain_dir, env=env)
            self.assertEqual(p_ad.returncode, 0, p_ad.stdout + p_ad.stderr)
            self.assertIn("-a -f", d_ad["next"])
            p_al, d_al = _run_cli(["logs", "--wait", "last"], cwd=plain_dir, env=env)
            self.assertEqual(p_al.returncode, 0, p_al.stdout + p_al.stderr)
            self.assertIn("ADHOC_OK", d_al["data"]["log"]["text"])

            # 3) ssh --remote-dir fails closed when directory does not exist (never runs in $HOME)
            p_cd, _ = _run_cli(
                ["ssh", "gpu1", "--remote-dir", "/nonexistent-rr-dir-xyz", "--", "echo", "MUST_NOT_RUN"],
                cwd=repo, env=env, check_json=False,
            )
            self.assertEqual(p_cd.returncode, 1)
            self.assertEqual(p_cd.stdout, "")

            # 4) ssh --json reports truncated=True on >32 KiB output; --path, outside-repo host.env & -e CUDA_VISIBLE_DEVICES
            p_tr, d_tr = _run_cli(
                ["ssh", "gpu1", "--json", "--", sys.executable, "-c", "print('X' * 40000)"],
                cwd=repo, env=env,
            )
            self.assertEqual(p_tr.returncode, 0, p_tr.stderr)
            self.assertTrue(d_tr["data"].get("truncated"))

            cfg_txt = re.sub(
                r"(?m)^(\[hosts\.gpu1\]\n)",
                r'\1env = {HOST_ONLY_ENV = "HOST_ENV_OK"}\n',
                cfg_file.read_text(encoding="utf-8"),
                count=1,
            )
            cfg_file.write_text(cfg_txt, encoding="utf-8")
            p_he, d_he = _run_cli(
                ["ssh", "gpu1", "--json", "-e", "CUDA_VISIBLE_DEVICES=0", "--", "printf '%s:%s' \"$HOST_ONLY_ENV\" \"$CUDA_VISIBLE_DEVICES\""],
                cwd=plain_dir, env=env,
            )
            self.assertEqual(p_he.returncode, 0, p_he.stdout + p_he.stderr)
            self.assertEqual(d_he["data"]["stdout"], "HOST_ENV_OK:0")

            extra_bin = remote_home / "cli_extra_bin"
            make_exec(extra_bin / "cli_tool", "#!/bin/sh\necho CLI_PATH_OK\n")
            p_sp, _ = _run_cli(
                ["ssh", "gpu1", "--path", str(extra_bin), "--", "cli_tool"],
                cwd=repo, env=env, check_json=False,
            )
            self.assertEqual(p_sp.returncode, 0, p_sp.stderr)
            self.assertEqual(p_sp.stdout.strip(), "CLI_PATH_OK")

            # Relative venv works with ssh --no-cd
            make_exec(repo / ".venv" / "bin" / "rel_tool", "#!/bin/sh\necho REL_VENV_OK\n")
            (repo / ".remote-run.local.toml").write_text('host = "gpu1"\nvenv = ".venv"\ngpus = "auto"\n', encoding="utf-8")
            p_sy, _ = _run_cli(["sync"], cwd=repo, env=env)
            self.assertEqual(p_sy.returncode, 0, p_sy.stderr)
            p_rv, _ = _run_cli(["ssh", "gpu1", "--no-cd", "--", "rel_tool"], cwd=repo, env=env, check_json=False)
            self.assertEqual(p_rv.returncode, 0, p_rv.stderr)
            self.assertEqual(p_rv.stdout.strip(), "REL_VENV_OK")

            # 5) logs --tail 0 fails locally mentioning --tail; raw logs -f preserves newline between snapshot & stream
            p_t0, d_t0 = _run_cli(["logs", "--tail", "0", hold_rid], cwd=repo, env=env)
            self.assertEqual(p_t0.returncode, 2)
            self.assertIn("--tail", d_t0["error"])
            self.assertNotIn("--tail-bytes", d_t0["error"])

            p_nl_sub, d_nl_sub = _run_cli([
                "run", "-d", "--gpu", "none", "--no-sync", "--",
                sys.executable, "-c", "print('LINE1', flush=True); print('LINE2', flush=True)",
            ], cwd=repo, env=env)
            self.assertEqual(p_nl_sub.returncode, 0, p_nl_sub.stdout + p_nl_sub.stderr)
            nl_rid = d_nl_sub["data"]["run_id"]
            _run_cli(["logs", "--wait", nl_rid], cwd=repo, env=env)
            p_nlf, _ = _run_cli(["logs", "-f", nl_rid], cwd=repo, env=env, check_json=False)
            self.assertEqual(p_nlf.returncode, 0)
            self.assertIn("LINE1\nLINE2\n", p_nlf.stdout)

            # 6) Non-GPU commands work against CPU-only host even when project pins gpus = "auto"
            cfg_file.write_text(
                cfg_file.read_text(encoding="utf-8") + '\n[hosts.cpubox]\nssh = "cpubox"\nroot = "' + str(remote_home / "rr_cpu") + '"\ngpus = []\n',
                encoding="utf-8",
            )
            for cmd_args in (
                ["status", "cpubox"],
                ["ps", "--host", "cpubox"],
                ["ssh", "cpubox", "--", "echo", "CPU_OK"],
                ["sync", "-n", "--host", "cpubox"],
            ):
                p_c, _ = _run_cli(cmd_args, cwd=repo, env=env, check_json=False)
                self.assertEqual(p_c.returncode, 0, f"{cmd_args} failed: {p_c.stdout} {p_c.stderr}")

            # 7) status single-host sets is_default; ephemeral host in .remote-run.local.toml works; human config/skill show path/targets
            p_st1, d_st1 = _run_cli(["status"], cwd=repo, env=env)
            self.assertEqual(p_st1.returncode, 0, p_st1.stdout + p_st1.stderr)
            self.assertTrue(d_st1["data"]["hosts"][0].get("is_default"))

            eph_repo = base / "eph_repo"
            init_git_repo(eph_repo)
            (eph_repo / ".remote-run.local.toml").write_text('host = "alice@gpu1"\n', encoding="utf-8")
            p_eph, d_eph = _run_cli(["status"], cwd=eph_repo, env=env)
            self.assertEqual(p_eph.returncode, 0, p_eph.stdout + p_eph.stderr)
            self.assertEqual(d_eph["data"]["hosts"][0]["ssh"], "alice@gpu1")

            env_h = {**env, "REMOTE_RUN_FORMAT": "human"}
            p_bare, _ = _run_cli([], cwd=repo, env=env_h, check_json=False)
            self.assertEqual(p_bare.returncode, 0)
            self.assertIn("usage:", p_bare.stdout.lower())

            p_cfgh, _ = _run_cli(["config", "--path", "/opt/bin", "-g", "auto"], cwd=repo, env=env_h, check_json=False)
            self.assertEqual(p_cfgh.returncode, 0)
            self.assertIn("/opt/bin", p_cfgh.stdout)

            sk_dest = base / "sk_hum"
            p_skh, _ = _run_cli(["skill", "install", "--dir", str(sk_dest), "--copy"], cwd=repo, env=env_h, check_json=False)
            self.assertEqual(p_skh.returncode, 0)
            self.assertIn(str(sk_dest), p_skh.stdout)

            # 8) status_ops stale-mux recovery has `suppress` imported (no NameError)
            from unittest import mock
            from remote_run_local.service import status_ops
            with mock.patch.object(status_ops, "ssh_call", side_effect=[RuntimeError("ssh exited 255"), {"status": "ready", "host": "gpu1"}]), \
                 mock.patch.object(status_ops, "has_managed_control_socket", return_value=True), \
                 mock.patch.object(status_ops, "evict_ssh_control") as mock_evict:
                rec = status_ops._probe_host_rpc({"name": "gpu1", "ssh": "gpu1"})
                self.assertEqual(rec["status"], "ready")
                mock_evict.assert_called_once()

            # 9) Duplicate positional/--host and --dest errors, and bad bare `--` message
            p_dup_h, _ = _run_cli(["ssh", "gpu1", "--host", "cpubox", "--", "echo", "x"], cwd=repo, env=env)
            self.assertEqual(p_dup_h.returncode, 2)
            p_bad_dd, d_bad_dd = _run_cli(["--", "echo", "hi"], cwd=repo, env=env)
            self.assertEqual(p_bad_dd.returncode, 2)
            self.assertNotIn("`None`", d_bad_dd["error"])

            # 10) ssh forwards non-TTY local stdin in both raw & --json modes (even with -e staging)
            p_in_raw, _ = _run_cli(
                ["ssh", "gpu1", "-e", "STDIN_TAG=TAG42", "--", sys.executable, "-"],
                cwd=repo, env=env, check_json=False,
                input_text="import os; print('RAW_STDIN:' + os.environ['STDIN_TAG'])\n",
            )
            self.assertEqual(p_in_raw.returncode, 0, p_in_raw.stderr)
            self.assertEqual(p_in_raw.stdout.strip(), "RAW_STDIN:TAG42")

            p_in_json, d_in_json = _run_cli(
                ["ssh", "gpu1", "--json", "--", sys.executable, "-"],
                cwd=repo, env=env,
                input_text="print('JSON_STDIN_OK')\n",
            )
            self.assertEqual(p_in_json.returncode, 0, p_in_json.stdout + p_in_json.stderr)
            self.assertEqual(d_in_json["data"]["stdout"].strip(), "JSON_STDIN_OK")

            # 11) pull --exclude skips nested weights/dirs in workspace and shared modes
            p_mk, _ = _run_cli(
                [
                    "ssh", "gpu1", "--",
                    "mkdir -p exp_out/arms/a1 exp_out/logs && "
                    "printf '{\"ok\":1}' > exp_out/arms/a1/report.json && "
                    "printf 'WEIGHTS' > exp_out/arms/a1/best.pt && "
                    "printf 'DBG' > exp_out/logs/debug.txt",
                ],
                cwd=repo, env=env, check_json=False,
            )
            self.assertEqual(p_mk.returncode, 0, p_mk.stderr)
            p_pex, d_pex = _run_cli(
                ["pull", "--force", "--exclude", "*.pt", "--exclude", "logs/", "exp_out"],
                cwd=repo, env=env,
            )
            self.assertEqual(p_pex.returncode, 0, p_pex.stdout + p_pex.stderr)
            self.assertEqual(d_pex["data"]["pulled_count"], 1)
            self.assertTrue((repo / "exp_out" / "arms" / "a1" / "report.json").is_file())
            self.assertFalse((repo / "exp_out" / "arms" / "a1" / "best.pt").exists())
            self.assertFalse((repo / "exp_out" / "logs" / "debug.txt").exists())
            self.assertIn("exp_out/arms/a1/best.pt", d_pex["data"]["skipped_excluded"])
            self.assertIn("exp_out/logs/debug.txt", d_pex["data"]["skipped_excluded"])

            sh_src = base / "sh_src"
            sh_src.mkdir()
            (sh_src / "meta.json").write_text('{"s":1}\n', encoding="utf-8")
            (sh_src / "huge.bin").write_bytes(b"BIG")
            p_pshd, _ = _run_cli(["push", str(sh_src), "bundle"], cwd=repo, env=env)
            self.assertEqual(p_pshd.returncode, 0, p_pshd.stdout + p_pshd.stderr)
            sh_dst = base / "sh_pulled"
            p_sh_ex, d_sh_ex = _run_cli(
                ["pull", "--force", "--exclude", "*.bin", "--dest", str(sh_dst), "shared:bundle"],
                cwd=repo, env=env,
            )
            self.assertEqual(p_sh_ex.returncode, 0, p_sh_ex.stdout + p_sh_ex.stderr)
            self.assertEqual(d_sh_ex["data"]["pulled_count"], 1)
            self.assertTrue((sh_dst / "bundle" / "meta.json").is_file())
            self.assertFalse((sh_dst / "bundle" / "huge.bin").exists())
            self.assertIn("bundle/huge.bin", d_sh_ex["data"]["skipped_excluded"])

    def test_queue_strict_fifo_and_priority_order(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            base, repo, env, cfg_file, remote_home = self._setup(td)
            p_init, _ = _run_cli(
                ["init", "--host", "gpu1", "--root", str(remote_home / "rr3"), "--no-probe", "-y"],
                cwd=repo, env=env,
            )
            self.assertEqual(p_init.returncode, 0, p_init.stderr)

            # --priority without --queue is rejected locally (exit 2)
            p_badp, _ = _run_cli(
                ["run", "-d", "--gpu", "1", "--priority", "high", "--", "echo", "no"],
                cwd=repo, env=env,
            )
            self.assertEqual(p_badp.returncode, 2)

            gate = base / "gate.go"
            order_log = base / "order.log"
            holder_py = (
                f"import pathlib, time; p = pathlib.Path({str(gate)!r}); "
                "deadline = time.monotonic() + 25.0\n"
                "while not p.exists() and time.monotonic() < deadline: time.sleep(0.05)\n"
            )
            p_a, d_a = _run_cli(
                ["run", "-d", "--gpu", "1", "--label", "jobA", "--", sys.executable, "-c", holder_py],
                cwd=repo, env=env,
            )
            self.assertEqual(p_a.returncode, 0, p_a.stdout + p_a.stderr)
            rid_a = d_a["data"]["run_id"]

            # Wait until holder job A actually holds GPU 1 (status == running)
            import time as _time
            for _ in range(80):
                _, st_a = _run_cli(["logs", rid_a], cwd=repo, env=env)
                if st_a and st_a["status"] == "running":
                    break
                _time.sleep(0.05)
            self.assertEqual(st_a["status"], "running")

            def _submit_queued(tag: str, prio: str | None = None) -> str:
                body = (
                    f"import pathlib, time; "
                    f"open({str(order_log)!r}, 'a').write({tag!r} + '\\n'); "
                    "time.sleep(0.15)"
                )
                cmd = ["run", "-d", "--gpu", "1", "--queue", "--no-sync", "--label", f"job{tag}"]
                if prio is not None:
                    cmd.extend(["--priority", prio])
                cmd.extend(["--", sys.executable, "-c", body])
                p, d = _run_cli(cmd, cwd=repo, env=env)
                self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
                return d["data"]["run_id"]

            # Submit B (normal), C (low), D (normal), E (high) -> expected order: E, B, D, C
            rid_b = _submit_queued("B")
            rid_c = _submit_queued("C", "low")
            rid_d = _submit_queued("D")
            rid_e = _submit_queued("E", "high")

            # Verify status & ps report exact queue positions and priorities
            p_st, d_st = _run_cli(["status"], cwd=repo, env=env)
            self.assertEqual(p_st.returncode, 0, p_st.stdout + p_st.stderr)
            by_id = {r["run_id"]: r for r in d_st["data"]["hosts"][0]["active_run_details"]}
            self.assertEqual(by_id[rid_e]["queue_position"], 1)
            self.assertEqual(by_id[rid_e]["priority"], 10)
            self.assertEqual(by_id[rid_b]["queue_position"], 2)
            self.assertEqual(by_id[rid_d]["queue_position"], 3)
            self.assertEqual(by_id[rid_c]["queue_position"], 4)
            self.assertEqual(by_id[rid_c]["priority"], -10)

            env_h = {**env, "REMOTE_RUN_FORMAT": "human"}
            p_sth, _ = _run_cli(["status"], cwd=repo, env=env_h, check_json=False)
            self.assertIn("#1(high)", p_sth.stdout)
            self.assertIn("#4(low)", p_sth.stdout)

            p_ps, d_ps = _run_cli(["ps", "--limit", "10"], cwd=repo, env=env)
            self.assertEqual(p_ps.returncode, 0)
            ps_by_id = {r["run_id"]: r for r in d_ps["data"]["runs"]}
            self.assertEqual(ps_by_id[rid_e]["queue_position"], 1)
            self.assertEqual(ps_by_id[rid_b]["queue_position"], 2)

            # Release holder A and verify strict (-priority, queue_seq) execution order: E, B, D, C
            gate.write_text("go\n", encoding="utf-8")
            for rid in (rid_a, rid_e, rid_b, rid_d, rid_c):
                p_w, d_w = _run_cli(["logs", "--wait", rid], cwd=repo, env=env)
                self.assertEqual(p_w.returncode, 0, f"{rid} wait failed: {p_w.stdout} {p_w.stderr}")
                self.assertEqual(d_w["status"], "completed")
            self.assertEqual(order_log.read_text(encoding="utf-8").splitlines(), ["E", "B", "D", "C"])

    def test_skill_contract_budget_and_zero_pii(self) -> None:
        skill_md = ROOT / "skills" / "remote-run" / "SKILL.md"
        self.assertLessEqual(skill_md.stat().st_size, 2560)
        self.assertFalse((ROOT / "skills" / "remote-run" / "references").exists())
        pats = [
            re.compile(r"\b192\.168\.\d+\.\d+\b"),
            re.compile(r"\b10\.\d+\.\d+\.\d+\b"),
            re.compile(r"\b172\.(?:1[6-9]|2\d|3[01])\.\d+\.\d+\b"),
            re.compile(r"/(?:home|Users)/[A-Za-z0-9_.-]+/"),
            re.compile(r"@gmail\.com\b", re.IGNORECASE),
        ]
        for path in sorted(ROOT.rglob("*")):
            if not path.is_file():
                continue
            rel = path.relative_to(ROOT).as_posix()
            if rel.startswith(".git/") or "__pycache__" in path.parts:
                continue
            try:
                txt = path.read_text(encoding="utf-8")
            except UnicodeDecodeError:
                continue
            for pat in pats:
                self.assertIsNone(pat.search(txt), f"NO-04 PII pattern {pat.pattern} matched in {rel}")
        with tempfile.TemporaryDirectory() as td:
            env = {**os.environ, "HOME": td, "XDG_CONFIG_HOME": f"{td}/cfg"}
            dest = Path(td) / "installed_skill"
            p, d = _run_cli(["skill", "install", "--dir", str(dest), "--copy"], cwd=Path(td), env=env)
            self.assertEqual(p.returncode, 0)
            self.assertEqual(d["status"], "installed")
            self.assertEqual(d["data"]["files"], ["SKILL.md"])
            self.assertTrue((dest / "SKILL.md").is_file())


if __name__ == "__main__":
    unittest.main()
