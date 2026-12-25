"""Tests for safe Git/plain manifest sync, ghost-only pruning, slim push, and atomic pull."""
from __future__ import annotations

import os
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from remote_run_local import config, transfer
from tests._helpers import git, init_git_repo, install_fake_ssh_tmux


class TransferTests(unittest.TestCase):
    def _prep_repo_and_resolved(self, base: Path):
        fake_bin = base / "bin"
        tmux_state = base / "tmux_state"
        remote_root = base / "remote_root"
        install_fake_ssh_tmux(fake_bin, base, tmux_state)

        cfg_path = base / "remote-run.toml"
        config.save_hosts_config(cfg_path, "box", {
            "box": {"name": "box", "ssh": "box", "root": str(remote_root), "gpus": None, "path": [], "env": {}, "ssh_mux": "off"},
        })
        repo = base / "proj"
        init_git_repo(repo)
        (repo / ".remote-run.toml").write_text('[sync]\nshared = ["datasets"]\npreserve = ["outputs"]\n', encoding="utf-8")
        git(repo, "add", ".remote-run.toml")
        git(repo, "-c", "user.name=T", "-c", "user.email=t@localhost", "commit", "-qm", "add cfg")
        config.save_project_local_config(repo, {"host": "box"})

        old_path = os.environ.get("PATH", "")
        old_ctrl = os.environ.get("REMOTE_RUN_SSH_CONTROL")
        os.environ["PATH"] = f"{fake_bin}{os.pathsep}{old_path}"
        os.environ["REMOTE_RUN_SSH_CONTROL"] = "0"
        self.addCleanup(lambda: os.environ.__setitem__("PATH", old_path))
        self.addCleanup(
            lambda: os.environ.pop("REMOTE_RUN_SSH_CONTROL", None) if old_ctrl is None else os.environ.__setitem__("REMOTE_RUN_SSH_CONTROL", old_ctrl)
        )

        resolved = config.resolve_effective_config(cfg_path, repo_dir=repo, inspect_dirty=False)
        return repo, resolved, remote_root

    def test_manifest_excludes_secrets_and_escaping_symlinks(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            repo = Path(td) / "repo"
            init_git_repo(repo)
            (repo / ".env").write_text("TOKEN=abc\n")
            (repo / ".env.local").write_text("TOKEN=loc\n")
            (repo / ".env.prod").write_text("TOKEN=xyz\n")
            (repo / ".env.production").write_text("TOKEN=xyz2\n")
            (repo / ".env.example").write_text("TOKEN=placeholder\n")
            (repo / ".remote-run.local.toml").write_text('host = "box"\n')
            man = transfer.build_sync_manifest(
                repo, in_git=True, sync_policy={"exclude": [], "preserve": [], "shared": [], "max_untracked_mib": 10},
            )
            self.assertIn("train.py", man["files"])
            self.assertIn(".env.example", man["files"])
            self.assertNotIn(".env", man["files"])
            self.assertNotIn(".env.local", man["files"])
            self.assertNotIn(".env.prod", man["files"])
            self.assertNotIn(".env.production", man["files"])
            self.assertNotIn(".remote-run.local.toml", man["files"])

            # max_untracked_mib = 0 strictly means zero untracked bytes allowed
            (repo / "big_untracked.bin").write_bytes(b"X" * 1024)
            with self.assertRaisesRegex(ValueError, "max_untracked_mib=0"):
                transfer.build_sync_manifest(
                    repo, in_git=True, sync_policy={"exclude": [], "preserve": [], "shared": [], "max_untracked_mib": 0},
                )
            (repo / "big_untracked.bin").unlink()

            (repo / "badlink").symlink_to("/etc/passwd")
            with self.assertRaisesRegex(ValueError, "absolute symlink"):
                transfer.build_sync_manifest(
                    repo, in_git=True, sync_policy={"exclude": [], "preserve": [], "shared": [], "max_untracked_mib": 10},
                )
            (repo / "badlink").unlink()

            # Tracked file under [sync].preserve fails with [sync].exclude hint unless excluded; [sync].shared stays strict
            (repo / "runs" / "exp1").mkdir(parents=True)
            (repo / "runs" / "exp1" / "report.md").write_text("# ok\n", encoding="utf-8")
            git(repo, "add", "runs/exp1/report.md")
            git(repo, "-c", "user.name=T", "-c", "user.email=t@localhost", "commit", "-qm", "track report")
            with self.assertRaisesRegex(ValueError, r"\[sync\]\.exclude"):
                transfer.build_sync_manifest(
                    repo, in_git=True, sync_policy={"exclude": [], "preserve": ["runs"], "shared": [], "max_untracked_mib": 10},
                )
            man_ok = transfer.build_sync_manifest(
                repo, in_git=True, sync_policy={"exclude": ["runs/"], "preserve": ["runs"], "shared": [], "max_untracked_mib": 10},
            )
            self.assertNotIn("runs/exp1/report.md", man_ok["files"])
            self.assertIn("runs/exp1/report.md", man_ok["excluded_tracked"])
            with self.assertRaisesRegex(ValueError, r"\[sync\]\.shared"):
                transfer.build_sync_manifest(
                    repo, in_git=True, sync_policy={"exclude": ["runs/"], "preserve": [], "shared": ["runs"], "max_untracked_mib": 10},
                )

    def test_sync_ghost_prune_push_and_unlimited_pull(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            base = Path(td)
            repo, resolved, _ = self._prep_repo_and_resolved(base)
            (repo / "old.py").write_text("x = 1\n")
            git(repo, "add", "old.py")
            git(repo, "-c", "user.name=T", "-c", "user.email=t@localhost", "commit", "-qm", "add old")

            res1 = transfer.sync_workspace(repo, resolved)
            self.assertEqual(res1["status"], "synced")
            wdir = Path(res1["workdir"])
            self.assertTrue((wdir / "old.py").is_file())
            self.assertTrue((wdir / "datasets").is_symlink())

            # Ghost prune removes deleted file, keeps preserved/generated outputs & newly gitignored files
            (wdir / "outputs").mkdir(exist_ok=True)
            (wdir / "outputs" / "big.bin").write_bytes(b"Z" * (11 * 1024 * 1024))
            (repo / "old.py").unlink()
            git(repo, "rm", "-q", "old.py")
            git(repo, "-c", "user.name=T", "-c", "user.email=t@localhost", "commit", "-qm", "rm old")
            res2 = transfer.sync_workspace(repo, resolved)
            self.assertFalse((wdir / "old.py").exists())
            self.assertIn("old.py", res2.get("pruned_ghost_files", []))
            self.assertTrue((wdir / "outputs" / "big.bin").is_file())

            # Push into shared/ succeeds and skips secrets while allowing .env.example
            src_data = base / "ext_data"
            src_data.mkdir()
            (src_data / "batch.bin").write_bytes(b"DATA1")
            (src_data / ".env").write_text("SECRET=1\n")
            (src_data / ".env.production").write_text("SECRET=2\n")
            (src_data / ".env.example").write_text("TOKEN=example\n")
            p_res = transfer.push_data(repo, resolved, src_data, dest="raw", target="shared")
            self.assertEqual(p_res["status"], "pushed")
            self.assertIn(".env", p_res["skipped_excluded"])
            self.assertIn(".env.production", p_res["skipped_excluded"])
            sdir = Path(resolved["workspace"]["shared_dir"])
            self.assertEqual((sdir / "raw" / "batch.bin").read_bytes(), b"DATA1")
            self.assertEqual((sdir / "raw" / ".env.example").read_text(), "TOKEN=example\n")
            self.assertFalse((sdir / "raw" / ".env").exists())
            self.assertFalse((sdir / "raw" / ".env.production").exists())

            # Pull refuses symlinked destination parents (SEC-01)
            outside = base / "outside"
            outside.mkdir()
            (repo / "linkparent").symlink_to(outside)
            with self.assertRaisesRegex(ValueError, "symlink"):
                transfer.pull_files(
                    resolved["host"], repo / "linkparent" / "sub",
                    mode="workspace", paths=["outputs/big.bin"], workspace=resolved["workspace"],
                )
            self.assertFalse((outside / "sub").exists())

            # Push refuses synced code overwrite in workspace
            (src_data / "single.bin").write_bytes(b"123")
            with self.assertRaisesRegex((ValueError, RuntimeError), "synced code"):
                transfer.push_data(repo, resolved, src_data / "single.bin", dest="train.py", target="workspace")

            # Pull >10 MiB file natively into repo without --max-file-mib cap!
            pull_res = transfer.pull_files(
                resolved["host"], repo, mode="workspace", paths=["outputs/big.bin"], workspace=resolved["workspace"],
            )
            self.assertEqual(pull_res["pulled_count"], 1)
            self.assertEqual((repo / "outputs" / "big.bin").stat().st_size, 11 * 1024 * 1024)

            # Second pull refuses overwriting without --force, succeeds with --force
            with self.assertRaisesRegex(ValueError, "already exists"):
                transfer.pull_files(
                    resolved["host"], repo, mode="workspace", paths=["outputs/big.bin"], workspace=resolved["workspace"],
                )
            pull_force = transfer.pull_files(
                resolved["host"], repo, mode="workspace", paths=["outputs/big.bin"], workspace=resolved["workspace"], force=True,
            )
            self.assertEqual(pull_force["pulled_count"], 1)

            # Pull stages are always cleaned up
            stage_root = Path(resolved["host"]["root"]) / "pull-stages"
            self.assertEqual(list(stage_root.iterdir()), [])


if __name__ == "__main__":
    unittest.main()
