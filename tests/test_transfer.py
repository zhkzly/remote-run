"""Unit tests for v2 single-manifest transfer, budget guard, ghost cleanup, and pull."""
from __future__ import annotations

from contextlib import nullcontext
import hashlib
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from remote_run_local import service, transfer


def git(repo: Path, *args: str) -> str:
    env = {
        **os.environ,
        "GIT_CONFIG_GLOBAL": os.devnull,
        "GIT_CONFIG_NOSYSTEM": "1",
        "GIT_TEMPLATE_DIR": "",
    }
    res = subprocess.run(["git", *args], cwd=repo, env=env, capture_output=True, text=True, check=True)
    return res.stdout.strip()


class TransferManifestTests(unittest.TestCase):
    def test_tracked_results_and_outputs_are_never_silently_dropped(self):
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp) / "repo"
            repo.mkdir()
            git(repo, "init", "-q", "-b", "main")
            # Even if .gitignore mentions results/, tracked files in results/ and outputs/ MUST be included!
            (repo / ".gitignore").write_text("results/\n*.log\n")
            (repo / "results").mkdir()
            (repo / "results" / "golden.json").write_text('{"ok": true}\n')
            (repo / "outputs").mkdir()
            (repo / "outputs" / "fixture.txt").write_text("fixture\n")
            (repo / "results" / "ignored_untracked.tmp").write_text("skip me\n")
            (repo / "untracked.log").write_text("skip log\n")
            (repo / "new_src.rs").write_text("pub fn f() {}\n")
            (repo / ".env").write_text("SECRET=1\n")
            git(repo, "add", "-f", ".gitignore", "results/golden.json", "outputs/fixture.txt")
            git(repo, "-c", "user.name=T", "-c", "user.email=t@t", "commit", "-qm", "init")

            m = transfer.build_sync_manifest(
                repo, in_git=True,
                sync_policy={"exclude": [], "preserve": [], "shared": [], "max_untracked_mib": 256},
            )
            self.assertIn("results/golden.json", m["files"])
            self.assertIn("outputs/fixture.txt", m["files"])
            self.assertIn("new_src.rs", m["files"])
            self.assertNotIn("results/ignored_untracked.tmp", m["files"])
            self.assertNotIn("untracked.log", m["files"])
            self.assertNotIn(".env", m["files"])

    def test_untracked_budget_blocks_large_plain_dir_cache_without_language_rules(self):
        with tempfile.TemporaryDirectory() as tmp:
            plain = Path(tmp) / "plain-proj"
            plain.mkdir()
            (plain / "main.go").write_text("package main\n")
            cache = plain / "huge_cache"
            cache.mkdir()
            (cache / "blob.dat").write_bytes(b"0" * (2 * 1024 * 1024))

            # Budget of 1 MiB blocks transfer with dominant directory reported.
            with self.assertRaisesRegex(ValueError, r"exceeds max_untracked_mib=1 MiB.*huge_cache"):
                transfer.build_sync_manifest(
                    plain, in_git=False,
                    sync_policy={"exclude": [], "preserve": [], "shared": [], "max_untracked_mib": 1},
                )

            # Adding huge_cache/ to exclude allows transfer cleanly.
            m = transfer.build_sync_manifest(
                plain, in_git=False,
                sync_policy={"exclude": ["huge_cache/"], "preserve": [], "shared": [], "max_untracked_mib": 1},
            )
            self.assertEqual(m["files"], ["main.go"])

    def test_tracked_conflict_with_preserve_or_shared_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp) / "repo"
            repo.mkdir()
            git(repo, "init", "-q", "-b", "main")
            (repo / "build").mkdir()
            (repo / "build" / "file.txt").write_text("tracked")
            git(repo, "add", "build/file.txt")
            git(repo, "-c", "user.name=T", "-c", "user.email=t@t", "commit", "-qm", "init")

            with self.assertRaisesRegex(ValueError, "conflicts with reserved remote directory"):
                transfer.build_sync_manifest(
                    repo, in_git=True,
                    sync_policy={"exclude": [], "preserve": ["build"], "shared": [], "max_untracked_mib": 256},
                )

    def test_ghost_cleanup_never_deletes_newly_excluded_existing_local_files(self):
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp) / "repo"
            repo.mkdir()
            (repo / "kept.py").write_text("1")
            (repo / "newly_excluded.txt").write_text("still local")
            # deleted.py is absent locally -> eligible ghost candidate.
            cands = transfer.prune_ghost_candidates(
                repo,
                manifest_files={"kept.py"},
                previous_owned=["kept.py", "newly_excluded.txt", "deleted.py", "build/gen.o"],
                sync_policy={"exclude": ["*.txt"], "preserve": ["build"], "shared": []},
            )
            self.assertEqual(cands, ["deleted.py"])

    def test_escaping_symlink_rejected_in_manifest(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            outside = base / "outside.txt"
            outside.write_text("nope")
            plain = base / "proj"
            plain.mkdir()
            (plain / "bad_link").symlink_to("../outside.txt")
            with self.assertRaisesRegex(ValueError, "escaping symlink"):
                transfer.build_sync_manifest(
                    plain, in_git=False,
                    sync_policy={"exclude": [], "preserve": [], "shared": [], "max_untracked_mib": 256},
                )

    def test_in_repo_xdg_bindings_excluded_and_leading_space_git_paths_preserved(self):
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp) / "repo"
            repo.mkdir()
            git(repo, "init", "-q", "-b", "main")
            # File with leading space must NOT be stripped by git_query!
            (repo / " leading.txt").write_text("hi\n")
            git(repo, "add", " leading.txt")
            git(repo, "-c", "user.name=T", "-c", "user.email=t@t", "commit", "-qm", "init")
            # Private XDG config dir placed inside repo must NEVER be uploaded.
            xdg = repo / ".local-xdg"
            bind_file = xdg / "remote-run" / "bindings" / "repo-abc.toml"
            bind_file.parent.mkdir(parents=True)
            bind_file.write_text('schema_version = 2\nhost = "box"\n')
            old = os.environ.get("XDG_CONFIG_HOME")
            os.environ["XDG_CONFIG_HOME"] = str(xdg)
            try:
                m = transfer.build_sync_manifest(
                    repo, in_git=True,
                    sync_policy={"exclude": [], "preserve": [], "shared": [], "max_untracked_mib": 256},
                )
            finally:
                if old is None:
                    os.environ.pop("XDG_CONFIG_HOME", None)
                else:
                    os.environ["XDG_CONFIG_HOME"] = old
            self.assertIn(" leading.txt", m["files"])
            self.assertFalse(any("bindings" in f for f in m["files"]))

    def test_sync_workspace_blocks_active_runs_with_actionable_hint(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            repo = base / "repo"
            repo.mkdir()
            (repo / "app.py").write_text("print('ok')\n")
            resolved = {
                "host": {"name": "box", "ssh": "sim-host", "root": "/tmp/rr"},
                "workspace": {
                    "project_id": "proj",
                    "workspace_id": "default",
                    "workdir": "/tmp/rr/projects/proj/workspaces/default",
                    "shared_dir": "/tmp/rr/projects/proj/shared",
                    "in_git": False,
                },
                "sync_policy": {"exclude": [], "preserve": [], "shared": [], "max_untracked_mib": 256},
                "config_path": str(base / "hosts.toml"),
            }
            prep = {
                "workdir": resolved["workspace"]["workdir"],
                "workspace_exists": False,
                "active_runs_warning": ["rr-active-1"],
            }
            with mock.patch.object(transfer, "ssh_call", return_value=prep):
                with self.assertRaisesRegex(
                    ValueError,
                    r"Cannot sync a workspace used by active runs: rr-active-1.*--no-sync.*--workspace",
                ):
                    transfer.sync_workspace(repo, resolved, dry_run=False, lease=lambda: None)

                with mock.patch.object(transfer, "run_local", return_value=""):
                    preview = transfer.sync_workspace(repo, resolved, dry_run=True)
            self.assertEqual(preview["active_runs_warning"], ["rr-active-1"])


class PushAndTransferTests(unittest.TestCase):
    def test_push_source_and_dest_security_rejections(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            repo = base / "repo"
            repo.mkdir()
            (repo / "ok.txt").write_text("hi\n")
            ext_file = base / "external.bin"
            ext_file.write_bytes(b"abc")

            home = Path.home()
            for unsafe in (Path("/"), Path("/etc/passwd"), home):
                with self.assertRaisesRegex(ValueError, "Refusing"):
                    transfer._validate_push_source(unsafe)

            ssh_key = base / ".ssh" / "id_ed25519"
            ssh_key.parent.mkdir()
            ssh_key.write_text("key")
            aws_cred = base / ".aws" / "credentials"
            aws_cred.parent.mkdir()
            aws_cred.write_text("cred")
            netrc = base / ".netrc"
            netrc.write_text("machine x")
            env_prod = base / ".env.production"
            env_prod.write_text("SECRET=1")
            xdg_cfg = base / "xdg" / "remote-run" / "hosts.toml"
            xdg_cfg.parent.mkdir(parents=True)
            xdg_cfg.write_text("schema_version = 2\n")
            sym_src = base / "sym_ext"
            sym_src.symlink_to(ext_file)

            with mock.patch.dict(os.environ, {"XDG_CONFIG_HOME": str(base / "xdg")}):
                for sensitive in (ssh_key, aws_cred, netrc, env_prod, xdg_cfg, sym_src):
                    with self.assertRaisesRegex(ValueError, "Refusing"):
                        transfer._validate_push_source(sensitive)

            # Directory containing an internal symlink is refused cleanly
            bad_dir = base / "bad_bundle"
            bad_dir.mkdir()
            (bad_dir / "link").symlink_to(ext_file)

            resolved = {
                "host": {"name": "box", "ssh": "sim-host", "root": "/tmp/rr"},
                "workspace": {
                    "project_id": "proj", "workspace_id": "default",
                    "workdir": "/tmp/rr/projects/proj/workspaces/default",
                    "shared_dir": "/tmp/rr/projects/proj/shared",
                },
                "sync_policy": {"exclude": [], "preserve": [], "shared": [], "max_untracked_mib": 256},
            }

            with self.assertRaisesRegex(ValueError, "Explicit dest"):
                transfer.push_data(repo, resolved, ext_file)
            with self.assertRaisesRegex(ValueError, "Refusing symlink inside push source"):
                transfer.push_data(repo, resolved, bad_dir, dest="bundle")
            for bad_dest in (".env.production", ".remote-run-synced.json", "sub/.ssh/key"):
                with self.assertRaisesRegex(ValueError, "Refusing"):
                    transfer.push_data(repo, resolved, ext_file, dest=bad_dest)

    def test_push_data_conflict_and_incremental_parents(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            repo = base / "repo"
            bundle = repo / "bundle"
            (bundle / "sub").mkdir(parents=True)
            unchanged = bundle / "same.bin"
            unchanged.write_bytes(b"same-bytes")
            new_file = bundle / "sub" / "new.bin"
            new_file.write_bytes(b"new-bytes")
            same_sha = hashlib.sha256(b"same-bytes").hexdigest()

            resolved = {
                "host": {"name": "box", "ssh": "sim-host", "root": "/tmp/rr"},
                "workspace": {
                    "project_id": "proj", "workspace_id": "default",
                    "workdir": "/tmp/rr/projects/proj/workspaces/default",
                    "shared_dir": "/tmp/rr/projects/proj/shared",
                },
                "sync_policy": {"exclude": [], "preserve": [], "shared": [], "max_untracked_mib": 256},
            }

            # 1. Conflict raises before rsync or second push_prepare
            conflict_prep = {
                "target": "shared",
                "target_dir": resolved["workspace"]["shared_dir"],
                "existing_files": {"bundle/same.bin": {"size": 10, "sha256": "f" * 64}},
                "parents_created": False,
                "rsync": {"secluded": True},
                "active_runs_warning": [],
            }
            with mock.patch.object(transfer, "workspace_lease", return_value=nullcontext(lambda: None)):
                with mock.patch.object(transfer, "ssh_call", return_value=conflict_prep) as mock_ssh:
                    with mock.patch.object(transfer, "run_local") as mock_run:
                        with self.assertRaisesRegex(ValueError, "already contains different"):
                            transfer.push_data(repo, resolved, bundle, dest="bundle", overwrite=False)
                self.assertEqual(mock_ssh.call_count, 1)
                self.assertEqual(mock_run.call_count, 0)

            # 2. Incremental push (parents_created=False): invokes second push_prepare(files=[]) then rsyncs only new.bin
            inc_prep_1 = {
                "target": "shared",
                "target_dir": resolved["workspace"]["shared_dir"],
                "existing_files": {"bundle/same.bin": {"size": 10, "sha256": same_sha}},
                "parents_created": False,
                "rsync": {"secluded": True},
                "active_runs_warning": [],
            }
            inc_prep_2 = {
                "target": "shared",
                "target_dir": resolved["workspace"]["shared_dir"],
                "existing_files": {},
                "parents_created": True,
                "rsync": {"secluded": True},
                "active_runs_warning": [],
            }
            with mock.patch.object(transfer, "workspace_lease", return_value=nullcontext(lambda: None)):
                with mock.patch.object(transfer, "ssh_call", side_effect=[inc_prep_1, inc_prep_2]) as mock_ssh:
                    with mock.patch.object(transfer, "run_local", return_value="") as mock_run:
                        res = transfer.push_data(repo, resolved, bundle, dest="bundle", overwrite=False)
            self.assertEqual(res["skipped_unchanged"], ["bundle/same.bin"])
            self.assertEqual(res["files_uploaded"], 1)
            self.assertEqual(mock_ssh.call_count, 2)
            second_call_data = mock_ssh.call_args_list[1].args[2]
            self.assertEqual(second_call_data["files"], [])
            self.assertEqual(second_call_data["create_parents"], ["bundle", "bundle/sub"])
            self.assertEqual(mock_run.call_count, 1)
            self.assertEqual(mock_run.call_args.kwargs["stdin"], b"sub/new.bin\x00")

    def test_transfer_manifest_validation_and_self_transfer_guard(self):
        valid_sha = "a" * 64
        with self.assertRaisesRegex(ValueError, "unrequested"):
            transfer._validate_inspect_manifest(
                [{"rel": "other/x.bin", "size": 1, "sha256": valid_sha, "mode": 0o644}],
                ["outputs/fold_0"],
            )
        with self.assertRaisesRegex(ValueError, "security-excluded"):
            transfer._validate_inspect_manifest(
                [{"rel": "outputs/.env.local", "size": 1, "sha256": valid_sha, "mode": 0o644}],
                ["outputs"],
            )
        with self.assertRaisesRegex(ValueError, "Invalid sha256"):
            transfer._validate_inspect_manifest(
                [{"rel": "outputs/a.bin", "size": 1, "sha256": "not-hex", "mode": 0o644}],
                ["outputs"],
            )
        with self.assertRaisesRegex(ValueError, "Invalid size"):
            transfer._validate_inspect_manifest(
                [{"rel": "outputs/a.bin", "size": -5, "sha256": valid_sha, "mode": 0o644}],
                ["outputs"],
            )
        norm = transfer._validate_inspect_manifest(
            [{"rel": "outputs/tool.sh", "size": 12, "sha256": valid_sha, "mode": 0o4755, "mtime_ns": 100}],
            ["outputs"],
        )
        self.assertEqual(norm[0]["mode"], 0o755)

        same_resolved = {
            "host": {"name": "a", "ssh": "same-host", "port": 2222, "root": "/tmp/rr"},
            "workspace": {
                "project_id": "proj", "workspace_id": "default",
                "workdir": "/tmp/rr/projects/proj/workspaces/default",
                "shared_dir": "/tmp/rr/projects/proj/shared",
            },
            "sync_policy": {"shared": []},
        }
        with self.assertRaisesRegex(ValueError, "same location"):
            transfer.transfer_between_hosts(same_resolved, same_resolved, ["outputs"])

        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp) / "repo"
            repo.mkdir()
            with self.assertRaisesRegex(ValueError, "--scope shared"):
                service.op_transfer("a", "b", ["outputs"], repo=repo, scope="shared", from_workspace="ws1")
            with self.assertRaisesRegex(ValueError, "--scope shared"):
                service.op_transfer("a", "b", ["outputs"], repo=repo, scope="shared", to_workspace="ws2")


if __name__ == "__main__":
    unittest.main()
