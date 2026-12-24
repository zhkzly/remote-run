"""Tests for Model 1A 2-file config, SSH config parsing, precedence, slugs, and worktree inheritance."""
from __future__ import annotations

from pathlib import Path
import stat
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from remote_run_local import config, core
from tests._helpers import git, init_git_repo


class ConfigTests(unittest.TestCase):
    def test_save_and_load_global_hosts_optional_ssh_and_gpus(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            cfg_path = Path(td) / "remote-run.toml"
            hosts = {
                "gpu1": {
                    "name": "gpu1",
                    "ssh": "gpu1",
                    "root": "~/.local/share/remote-run-v3",
                    "gpus": None,
                    "path": ["~/.local/bin"],
                    "env": {"FOO": "bar"},
                    "ssh_mux": "managed",
                },
                "cpu": {
                    "name": "cpu",
                    "ssh": "dev@cpu.example",
                    "port": 2222,
                    "root": "~/.local/share/remote-run-v3",
                    "gpus": [],
                    "path": [],
                    "env": {},
                    "ssh_mux": "off",
                },
            }
            config.save_hosts_config(cfg_path, "gpu1", hosts)
            self.assertEqual(stat.S_IMODE(cfg_path.stat().st_mode), 0o600)
            raw_text = cfg_path.read_text(encoding="utf-8")
            self.assertNotIn("schema_version", raw_text)
            default_h, loaded = config.load_hosts_config(cfg_path)
            self.assertEqual(default_h, "gpu1")
            self.assertIsNone(loaded["gpu1"]["gpus"])
            self.assertEqual(loaded["cpu"]["gpus"], [])
            self.assertEqual(loaded["cpu"]["port"], 2222)
            self.assertEqual(loaded["cpu"]["ssh_mux"], "off")

    def test_parse_ssh_config_hosts_filters_wildcards(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            ssh_dir = Path(td) / ".ssh"
            ssh_dir.mkdir(mode=0o700)
            (ssh_dir / "config").write_text(
                "# comment\nHost gpu1 gpu-alias *.internal !bad\n  HostName 192.0.2.1\n\n"
                "Match host *\n  ForwardAgent no\n\n"
                "Host cpu-box\n  User runner\n",
                encoding="utf-8",
            )
            found = config.parse_ssh_config_hosts(ssh_dir)
            self.assertEqual(found, ["gpu1", "gpu-alias", "cpu-box"])

    def test_precedence_cli_over_project_local_over_project_over_host(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            base = Path(td)
            cfg_path = base / "remote-run.toml"
            config.save_hosts_config(cfg_path, "gpu1", {
                "gpu1": {
                    "name": "gpu1", "ssh": "gpu1", "root": "~/rr3",
                    "gpus": [0, 1], "path": ["/host/bin"], "env": {"A": "host", "B": "host"},
                    "ssh_mux": "managed",
                },
                "gpu2": {
                    "name": "gpu2", "ssh": "gpu2", "root": "~/rr3",
                    "gpus": None, "path": [], "env": {"A": "host2"},
                    "ssh_mux": "managed",
                },
            })
            repo = base / "my-proj"
            init_git_repo(repo)
            (repo / ".remote-run.toml").write_text(
                'project = "demo"\npath = ["scripts/bin"]\n[env]\nB = "team"\nC = "team"\n[sync]\nshared = ["datasets"]\n',
                encoding="utf-8",
            )
            config.save_project_local_config(repo, {
                "host": "gpu2",
                "venv": ".venv-local",
                "workspace": "team-ws",
                "env": {"C": "local", "SECRET": "s3cr3t"},
                "hosts": {"gpu1": {"venv": ".venv-gpu1", "gpus": [1]}},
            })
            res = config.resolve_effective_config(
                cfg_path,
                repo_dir=repo,
                cli_gpu_spec=core.parse_gpu_spec("auto:2"),
                cli_env={"D": "cli"},
                inspect_dirty=False,
            )
            self.assertEqual(res["host"]["name"], "gpu2")
            self.assertEqual(res["venv"], ".venv-local")
            self.assertEqual(res["workspace"]["project_id"], "demo")
            self.assertEqual(res["workspace"]["workspace_id"], "team-ws")
            self.assertEqual(res["gpu_spec"], {"mode": "auto", "indices": [], "count": 2})
            self.assertEqual(res["config_env"], {"A": "host2", "B": "team", "C": "local", "SECRET": "s3cr3t"})
            self.assertEqual(res["invocation_env"], {"D": "cli"})
            red = config.redact_config_view(res)
            self.assertEqual(red["env_keys"]["SECRET"]["value"], "<redacted>")
            self.assertEqual(red["env_keys"]["SECRET"]["origin"], "project_local")

            # Per-host override activates when --host gpu1 is passed
            res_g1 = config.resolve_effective_config(cfg_path, repo_dir=repo, cli_host="gpu1", inspect_dirty=False)
            self.assertEqual(res_g1["venv"], ".venv-gpu1")
            self.assertEqual(res_g1["gpu_spec"], {"mode": "explicit", "indices": [1], "count": 1})

            # Committable .remote-run.toml must reject personal keys (host/gpus/venv/workspace)
            bad_repo = base / "bad-proj"
            init_git_repo(bad_repo)
            (bad_repo / ".remote-run.toml").write_text('host = "gpu1"\ngpus = "auto"\n', encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "personal keys"):
                config.resolve_effective_config(cfg_path, repo_dir=bad_repo, inspect_dirty=False)

    def test_linked_worktree_inherits_main_local_and_excludes(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            base = Path(td)
            cfg_path = base / "remote-run.toml"
            config.save_hosts_config(cfg_path, "gpu1", {
                "gpu1": {"name": "gpu1", "ssh": "gpu1", "root": "~/rr3", "gpus": None, "path": [], "env": {}, "ssh_mux": "managed"},
            })
            main_repo = base / "main-repo"
            init_git_repo(main_repo)
            config.save_project_local_config(main_repo, {"host": "gpu1", "venv": ".venv-main"})
            wt = base / "wt-feat"
            git(main_repo, "worktree", "add", "-q", "-b", "feat/x", str(wt))

            ctx = config.resolve_repo_context(wt)
            self.assertTrue(ctx["is_linked_worktree"])
            # Linked worktree IDs cannot collide with 'default' or slash-vs-dash variants
            wt_def = base / "wt-def"
            git(main_repo, "worktree", "add", "-q", "-b", "Default", str(wt_def))
            res_def = config.resolve_effective_config(cfg_path, repo_dir=wt_def, inspect_dirty=False)
            self.assertNotEqual(res_def["workspace"]["workspace_id"], "default")

            res = config.resolve_effective_config(cfg_path, repo_dir=wt, inspect_dirty=False)
            self.assertEqual(res["venv"], ".venv-main")
            self.assertTrue(res["workspace"]["workspace_id"].startswith("wt-feat-x-"))

            # Linked worktree ignores main checkout's explicit workspace so branches stay isolated
            config.save_project_local_config(main_repo, {
                "host": "gpu1",
                "venv": ".venv-main",
                "workspace": "exp-main",
                "sync": {"preserve": [], "shared": []},
            })
            saved_local_txt = (main_repo / ".remote-run.local.toml").read_text(encoding="utf-8")
            self.assertIn("preserve = []", saved_local_txt)
            self.assertIn("shared = []", saved_local_txt)
            res_wt_iso = config.resolve_effective_config(cfg_path, repo_dir=wt, inspect_dirty=False)
            self.assertTrue(res_wt_iso["workspace"]["workspace_id"].startswith("wt-feat-x-"))
            self.assertNotEqual(res_wt_iso["workspace"]["workspace_id"], "exp-main")

            # hosts.<name>.root rejects ':' at load time
            bad_root_cfg = base / "bad-root.toml"
            bad_root_cfg.write_text('[hosts.gpu1]\nssh = "gpu1"\nroot = "/tmp/a:b"\n', encoding="utf-8")
            with self.assertRaisesRegex(ValueError, ":"):
                config.load_hosts_config(bad_root_cfg)

            # Host with gpus=None is still GPU-managed and forbids CUDA_VISIBLE_DEVICES in env
            with self.assertRaisesRegex(ValueError, "CUDA_VISIBLE_DEVICES"):
                config.resolve_effective_config(
                    cfg_path, repo_dir=main_repo, cli_env={"CUDA_VISIBLE_DEVICES": "0"}, inspect_dirty=False,
                )

            # --gpu none + -e CUDA_VISIBLE_DEVICES="" gives a targeted message
            with self.assertRaisesRegex(ValueError, r"--gpu none.*CUDA_VISIBLE_DEVICES"):
                config.resolve_effective_config(
                    cfg_path,
                    repo_dir=main_repo,
                    cli_gpu_spec=core.parse_gpu_spec("none"),
                    cli_env={"CUDA_VISIBLE_DEVICES": ""},
                    inspect_dirty=False,
                )

            # Legacy v2 schema_version key gives a migration hint
            v2_repo = base / "v2-proj"
            init_git_repo(v2_repo)
            (v2_repo / ".remote-run.toml").write_text('schema_version = 2\nproject = "old"\n', encoding="utf-8")
            with self.assertRaisesRegex(ValueError, r"schema_version.*v2"):
                config.resolve_effective_config(cfg_path, repo_dir=v2_repo, inspect_dirty=False)

            changed = config.ensure_git_info_exclude(wt, ctx["common_dir"])
            self.assertTrue(changed)
            self.assertFalse(config.ensure_git_info_exclude(wt, ctx["common_dir"]))
            excl_text = (ctx["common_dir"] / "info" / "exclude").read_text(encoding="utf-8")
            self.assertIn(".remote-run.local.toml", excl_text)
            self.assertIn(".remote-run-pulls/", excl_text)

    def test_gpu_spec_parser_edge_cases(self) -> None:
        self.assertEqual(core.parse_gpu_spec("auto"), {"mode": "auto", "indices": [], "count": 1})
        self.assertEqual(core.parse_gpu_spec("auto:2"), {"mode": "auto", "indices": [], "count": 2})
        self.assertEqual(core.parse_gpu_spec("0,1"), {"mode": "explicit", "indices": [0, 1], "count": 2})
        self.assertEqual(core.parse_gpu_spec("none"), {"mode": "none", "indices": [], "count": 0})
        self.assertEqual(core.parse_gpu_spec(None), {"mode": "none", "indices": [], "count": 0})
        for bad in ("auto:0", "-1", "0,0", ""):
            with self.assertRaises(ValueError):
                core.parse_gpu_spec(bad)


if __name__ == "__main__":
    unittest.main()
