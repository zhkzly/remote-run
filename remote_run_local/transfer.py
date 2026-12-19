"""Component 2: Single-manifest Git/plain sync, untracked budget preflight, rsync driver, staged pull."""
from __future__ import annotations

from collections import defaultdict
from contextlib import ExitStack, suppress
import functools
import hashlib
import os
from pathlib import Path, PurePosixPath
import re
import shlex
import stat
import subprocess
import sys
import tempfile

from remote_run_local.core import (
    _PRIVATE_BINDING_FILE_RE,
    _is_private_remote_run_state,
    is_hard_excluded,
    match_pattern,
    rel_path,
    rsync_supports_protect_args,
    workspace_file,
)
from remote_run_local.config import bindings_dir, git_query, xdg_config_root
from remote_run_local.transport import build_ssh_argv, run_local, ssh_call, workspace_lease

MAX_RESULT_LIST_ITEMS = 200


def _assign_bounded_list(target: dict, key: str, items: list[str], *, limit: int = MAX_RESULT_LIST_ITEMS) -> None:
    if len(items) > limit:
        target[key] = items[:limit]
        target[f"{key}_total"] = len(items)
        target[f"{key}_truncated"] = True
    else:
        target[key] = items


def _matches_prefix_tree(rel: str, prefixes: list[str]) -> bool:
    return any(rel == p or rel.startswith(p + "/") for p in prefixes)


def rsync_protect_args(peer: dict | None = None) -> list[str]:
    if rsync_supports_protect_args() and (peer is None or peer.get("secluded")):
        return ["-s"]
    if peer is not None and not peer.get("secluded") and _rsync_has_modern_default_protection():
        return ["--old-args"]
    return []


@functools.lru_cache(maxsize=1)
def _rsync_has_modern_default_protection() -> bool:
    try:
        res = subprocess.run(
            ["rsync", "--help"], capture_output=True, text=True, timeout=5, check=False,
        )
    except (OSError, subprocess.SubprocessError):
        return False
    return "--old-args" in ((res.stdout or "") + "\n" + (res.stderr or ""))


def rsync_remote_path(ssh_host: str, remote_path_str: str, peer: dict | None = None) -> str:
    pargs = rsync_protect_args(peer)
    if "-s" in pargs:
        return f"{ssh_host}:{remote_path_str}"
    if "--old-args" in pargs:
        return f"{ssh_host}:{shlex.quote(remote_path_str)}"
    if _rsync_has_modern_default_protection():
        return f"{ssh_host}:{remote_path_str}"
    return f"{ssh_host}:{shlex.quote(remote_path_str)}"


def rsync_remote_spec(ssh_host: str, remote_dir: str, peer: dict | None = None) -> str:
    return rsync_remote_path(ssh_host, f"{remote_dir.rstrip('/')}/", peer)


def rsync_path_flag(peer: dict | None) -> list[str]:
    return ["--rsync-path", shlex.quote(peer["path"])] if (peer and peer.get("path")) else []


def iter_rsync_itemize(stdout: str):
    for line in stdout.split("\n"):
        if line[11:12] == " " and len(line) > 12:
            raw = os.fsencode(line[12:])
            path = re.sub(rb"\\#([0-7]{3})", lambda match: bytes([int(match[1], 8)]), raw)
            yield line[:11], os.fsdecode(path)


def parse_rsync_itemize(stdout: str) -> tuple[list[str], list[str]]:
    updated, deleted = [], []
    for code, path in iter_rsync_itemize(stdout):
        if code.startswith("*deleting"):
            deleted.append(path)
        elif code[0] in "<>ch":
            updated.append(path)
    return updated, deleted


def _git_collect_tree(repo_root: Path, checkout: Path) -> tuple[list[str], list[str], list[str]]:
    """Collect (tracked, untracked, uninitialized_submodules) relative to repo_root."""
    base = checkout.relative_to(repo_root).as_posix()
    prefix = "" if base == "." else base + "/"

    ok_t, out_t = git_query(["ls-files", "-z", "--stage"], cwd=checkout, strip=False)
    if not ok_t:
        raise ValueError(f"Could not read Git index for {checkout}")

    tracked: list[str] = []
    submodules: list[Path] = []
    uninit_submodules: list[str] = []
    seen_t: set[str] = set()
    for rec in out_t.split("\0"):
        if not rec or "\t" not in rec:
            continue
        meta, raw_rel = rec.split("\t", 1)
        rel_in_co = rel_path(raw_rel, "Git tracked path")
        full_rel = prefix + rel_in_co
        if meta.startswith("160000 "):
            sub_dir = checkout / rel_in_co
            if sub_dir.is_dir() and (sub_dir / ".git").exists():
                ok_top, top = git_query(["rev-parse", "--show-toplevel"], cwd=sub_dir)
                if not ok_top or Path(top).resolve() != sub_dir.resolve():
                    raise ValueError(f"Invalid Git submodule checkout: {sub_dir}")
                submodules.append(sub_dir)
            else:
                uninit_submodules.append(full_rel)
            continue
        if full_rel not in seen_t:
            seen_t.add(full_rel)
            tracked.append(full_rel)

    ok_u, out_u = git_query(["ls-files", "-z", "--others", "--exclude-standard"], cwd=checkout, strip=False)
    if not ok_u:
        raise ValueError(f"Could not enumerate untracked files for {checkout}")
    untracked: list[str] = []
    for raw_rel in filter(None, out_u.split("\0")):
        rel_in_co = rel_path(raw_rel, "Git untracked path")
        untracked.append(prefix + rel_in_co)

    for sub in submodules:
        st, su, sunit = _git_collect_tree(repo_root, sub)
        tracked.extend(st)
        untracked.extend(su)
        uninit_submodules.extend(sunit)

    return tracked, untracked, uninit_submodules


def _plain_collect_tree(repo_root: Path) -> list[str]:
    candidates: list[str] = []
    for dirpath, dirnames, filenames in os.walk(repo_root, followlinks=False):
        dp = Path(dirpath)
        rel_dir = "" if dp == repo_root else dp.relative_to(repo_root).as_posix()
        # Prune hard-excluded directories before descending.
        kept_dirs: list[str] = []
        for d in sorted(dirnames):
            cand_rel = f"{rel_dir}/{d}" if rel_dir else d
            full = dp / d
            if full.is_symlink():
                candidates.append(cand_rel)
                continue
            if not is_hard_excluded(cand_rel):
                kept_dirs.append(d)
        dirnames[:] = kept_dirs
        for name in sorted(filenames):
            cand_rel = f"{rel_dir}/{name}" if rel_dir else name
            candidates.append(cand_rel)
    return candidates


def _validate_safe_relative_symlink(repo_root: Path, rel: str, target_raw: str) -> None:
    if os.path.isabs(target_raw):
        raise ValueError(f"Refusing absolute symlink in sync manifest: {rel!r} -> {target_raw!r}")
    seen_non_parent = False
    for part in PurePosixPath(target_raw).parts:
        if part == ".":
            continue
        if part == "..":
            if seen_non_parent:
                raise ValueError(
                    f"Refusing symlink traversing '..' after path component in sync manifest: {rel!r} -> {target_raw!r}"
                )
        else:
            seen_non_parent = True
    parent = PurePosixPath(rel).parent
    combined = PurePosixPath(os.path.normpath((parent / target_raw).as_posix()))
    if combined.is_absolute() or ".." in combined.parts:
        raise ValueError(f"Refusing escaping symlink in sync manifest: {rel!r} -> {target_raw!r}")
    try:
        resolved = (repo_root / rel).resolve(strict=False)
    except (OSError, RuntimeError) as exc:
        raise ValueError(f"Refusing cyclic or unresolvable symlink in sync manifest: {rel!r} -> {target_raw!r}") from exc
    if not resolved.is_relative_to(repo_root):
        raise ValueError(f"Refusing escaping symlink chain in sync manifest: {rel!r} -> {target_raw!r}")


def _in_repo_private_prefixes(repo_root: Path) -> tuple[str, ...]:
    """Return relative prefixes for any XDG/bindings state directories or remote-run private state inside repo_root."""
    prefixes: list[str] = []
    candidates = [xdg_config_root(), bindings_dir(), Path.home() / ".config" / "remote-run"]
    for candidate in candidates:
        try:
            res = candidate.resolve()
        except OSError:
            continue
        if res.is_relative_to(repo_root) and res != repo_root:
            rel = res.relative_to(repo_root).as_posix().strip("/")
            if rel and rel not in prefixes:
                prefixes.append(rel)
    return tuple(prefixes)


def _hash_manifest(repo_root: Path, files_to_send: list[str]) -> tuple[str, dict[str, str], dict[str, str]]:
    """Single-pass SHA-256 of the outgoing sync manifest, also returning per-file digests and symlink targets."""
    hasher = hashlib.sha256()
    file_digests: dict[str, str] = {}
    symlink_targets: dict[str, str] = {}
    for rel in sorted(files_to_send):
        rel_b = rel.encode("utf-8", "surrogateescape")
        with workspace_file(repo_root, rel) as (directory, name):
            st_l = os.stat(name, dir_fd=directory, follow_symlinks=False)
            if stat.S_ISLNK(st_l.st_mode):
                target = os.readlink(name, dir_fd=directory)
                symlink_targets[rel] = target
                hasher.update(b"L\0" + rel_b + b"\0" + os.fsencode(target) + b"\0")
                continue
            fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory)
            with os.fdopen(fd, "rb") as fh:
                st_f = os.fstat(fd)
                if not stat.S_ISREG(st_f.st_mode):
                    raise ValueError(f"Expected regular file in sync manifest: {rel!r}")
                fhex = hashlib.file_digest(fh, "sha256").hexdigest()
            file_digests[rel] = fhex
            exec_flag = b"1" if (st_f.st_mode & 0o111) else b"0"
            hasher.update(b"F\0" + rel_b + b"\0" + exec_flag + b"\0" + fhex.encode("ascii") + b"\0")
    return hasher.hexdigest(), file_digests, symlink_targets


def build_sync_manifest(
    repo_root: Path,
    *,
    in_git: bool,
    sync_policy: dict,
    config_files_in_repo: set[str] = frozenset(),
) -> dict:
    """Build single explicit sender manifest + preflight untracked byte budget.

    Rules:
    - ZERO language-specific BUILTIN_IGNORE or BUILTIN_PRESERVE.
    - Hard-excluded security paths (including in-repo XDG config/bindings) are always omitted.
    - Tracked files colliding with preserve/shared raise immediately (protects remote-owned trees).
    - Sync exclude patterns apply uniformly on the sender (and report omitted tracked files).
    - Untracked regular files are summed against sync.max_untracked_mib before any transfer.
    """
    repo_root = repo_root.resolve()
    private_prefixes = _in_repo_private_prefixes(repo_root)
    excludes: list[str] = list(sync_policy.get("exclude", []))
    preserves: list[str] = list(sync_policy.get("preserve", []))
    shared_dirs: list[str] = list(sync_policy.get("shared", []))
    reserved_dirs = list(dict.fromkeys([*preserves, *shared_dirs]))
    max_untracked_mib = int(sync_policy.get("max_untracked_mib", 256))

    uninit_submodules: list[str] = []
    if in_git:
        tracked_raw, untracked_raw, uninit_submodules = _git_collect_tree(repo_root, repo_root)
    else:
        tracked_raw = []
        untracked_raw = _plain_collect_tree(repo_root)

    # Reject tracked paths at, below, or obstructing any reserved (preserve/shared) directory.
    for rel in tracked_raw:
        for rdir in reserved_dirs:
            if rel == rdir or rel.startswith(rdir + "/") or rdir.startswith(rel + "/"):
                raise ValueError(
                    f"Tracked path {rel!r} conflicts with reserved remote directory {rdir!r} "
                    "(remove it from Git or from [sync].preserve / [workspace].shared)"
                )

    files_to_send: list[str] = []
    blocked_tracked: list[str] = []
    excluded_tracked: list[str] = []
    untracked_bytes = 0
    untracked_dir_bytes: dict[str, int] = defaultdict(int)
    seen_send: set[str] = set()
    checked_parent_dirs: set[str] = set()

    def check_no_symlink_parents(rel: str) -> None:
        parts = PurePosixPath(rel).parts[:-1]
        if not parts:
            return
        cur = repo_root
        prefix = ""
        for part in parts:
            prefix = f"{prefix}/{part}" if prefix else part
            cur = cur / part
            if prefix in checked_parent_dirs:
                continue
            if cur.is_symlink():
                raise ValueError(f"Refusing path under symlink directory in sync manifest: {rel!r}")
            checked_parent_dirs.add(prefix)

    def process_candidate(rel: str, *, is_tracked: bool) -> None:
        nonlocal untracked_bytes
        if rel in seen_send:
            return
        if is_hard_excluded(rel, extra_blocked=config_files_in_repo, extra_blocked_prefixes=private_prefixes) or _is_private_remote_run_state(rel):
            if is_tracked:
                blocked_tracked.append(rel)
            return
        if _matches_prefix_tree(rel, reserved_dirs):
            return
        if any(match_pattern(rel, pat) for pat in excludes):
            if is_tracked:
                excluded_tracked.append(rel)
            return

        # Reject any symlink parent directory BEFORE inspecting the leaf (including symlinks).
        check_no_symlink_parents(rel)

        full = repo_root / rel
        try:
            st = full.lstat()
        except FileNotFoundError:
            return
        if stat.S_ISDIR(st.st_mode):
            return
        if stat.S_ISLNK(st.st_mode):
            _validate_safe_relative_symlink(repo_root, rel, os.readlink(full))
            seen_send.add(rel)
            files_to_send.append(rel)
            return
        if not stat.S_ISREG(st.st_mode):
            return

        seen_send.add(rel)
        files_to_send.append(rel)
        if not is_tracked:
            untracked_bytes += st.st_size
            top = rel.split("/", 1)[0] if "/" in rel else "."
            untracked_dir_bytes[top] += st.st_size

    for rel in sorted(tracked_raw):
        process_candidate(rel, is_tracked=True)
    for rel in sorted(untracked_raw):
        process_candidate(rel, is_tracked=False)

    budget_bytes = max_untracked_mib * 1024 * 1024
    budget_exceeded = budget_bytes > 0 and untracked_bytes > budget_bytes
    top_dirs = [
        {"dir": d, "bytes": b}
        for d, b in sorted(untracked_dir_bytes.items(), key=lambda kv: (-kv[1], kv[0]))[:8]
    ]
    if budget_exceeded:
        summary = ", ".join(f"{x['dir']} ({x['bytes'] / (1024 * 1024):.1f} MiB)" for x in top_dirs[:5])
        raise ValueError(
            f"Untracked upload size {untracked_bytes / (1024 * 1024):.1f} MiB exceeds "
            f"max_untracked_mib={max_untracked_mib} MiB (largest dirs: {summary}). "
            "Add build/cache dirs to [sync].exclude or [sync].preserve, or pass --max-untracked-mib."
        )

    manifest_sha256, file_digests, symlink_targets = _hash_manifest(repo_root, files_to_send)
    return {
        "files": files_to_send,
        "file_count": len(files_to_send),
        "manifest_sha256": manifest_sha256,
        "_file_digests": file_digests,
        "_symlink_targets": symlink_targets,
        "untracked_bytes": untracked_bytes,
        "max_untracked_mib": max_untracked_mib,
        "top_untracked_dirs": top_dirs,
        "blocked_tracked": blocked_tracked,
        "excluded_tracked": excluded_tracked,
        "uninitialized_submodules": uninit_submodules,
        "protected_prefixes": reserved_dirs,
    }


def prune_ghost_candidates(
    repo_root: Path,
    manifest_files: set[str],
    previous_owned: list[str],
    sync_policy: dict,
    *,
    config_files_in_repo: set[str] = frozenset(),
) -> list[str]:
    """Only schedule remote deletion for previously uploaded files that no longer exist locally.
    If a file still exists locally (e.g. newly excluded or newly gitignored), NEVER delete its remote copy.
    """
    reserved_dirs = list(dict.fromkeys([*sync_policy.get("preserve", []), *sync_policy.get("shared", [])]))
    excludes = list(sync_policy.get("exclude", []))
    candidates: list[str] = []
    for raw in previous_owned:
        try:
            rel = rel_path(raw, "synced file")
        except ValueError:
            continue
        if rel in manifest_files:
            continue
        if is_hard_excluded(rel, extra_blocked=config_files_in_repo):
            continue
        if _matches_prefix_tree(rel, reserved_dirs):
            continue
        if any(match_pattern(rel, pat) for pat in excludes):
            continue
        try:
            (repo_root / rel).lstat()
            # File still exists locally -> do NOT delete remotely.
            continue
        except FileNotFoundError:
            candidates.append(rel)
        except NotADirectoryError:
            candidates.append(rel)
    return sorted(candidates)


def sync_workspace(
    repo_root: Path,
    resolved: dict,
    *,
    run_id: str = "",
    dry_run: bool = False,
    lease=None,
) -> dict:
    host = resolved["host"]
    ws_info = resolved["workspace"]
    sync_policy = resolved["sync_policy"]
    repo_root = repo_root.resolve()

    cfg_files: set[str] = set()
    cfg_p = Path(resolved["config_path"]).resolve()
    if cfg_p.is_relative_to(repo_root):
        cfg_files.add(cfg_p.relative_to(repo_root).as_posix())

    manifest = build_sync_manifest(
        repo_root,
        in_git=bool(ws_info.get("in_git", False)),
        sync_policy=sync_policy,
        config_files_in_repo=cfg_files,
    )

    manifest_parents = sorted({
        PurePosixPath(p).parent.as_posix()
        for p in manifest["files"]
        if "/" in p
    })

    with ExitStack() as stack:
        if not dry_run and lease is None:
            lease = stack.enter_context(workspace_lease(host, ws_info["workdir"]))
        rpc = {"lease": lease} if lease is not None else {}
        prep = ssh_call(host, "prepare_workspace", {
            "workspace": ws_info,
            "shared_dirs": sync_policy["shared"],
            "run_id": run_id,
            "dry_run": dry_run,
            "for_sync": True,
            "manifest_parents": manifest_parents,
        }, read_only_transport=dry_run, **rpc)
        if prep.get("run_exists"):
            return {
                "host": host["name"],
                "workdir": prep["workdir"],
                "project_id": ws_info["project_id"],
                "workspace_id": ws_info["workspace_id"],
                "skipped_for_existing_run": True,
            }
        if prep.get("active_runs_warning") and not dry_run:
            runs = ", ".join(prep["active_runs_warning"])
            raise ValueError(
                f"Cannot sync a workspace used by active runs: {runs}. "
                "Wait for them to finish, pass --no-sync if remote code is unchanged, "
                "or pass an isolated --workspace <name> / separate git worktree for modified code."
            )

        remote_workdir = prep["workdir"]
        peer = prep.get("rsync")
        pargs = rsync_protect_args(peer)
        file_list_bytes = b"\0".join(os.fsencode(p) for p in manifest["files"])
        if manifest["files"]:
            file_list_bytes += b"\0"

        # Exact NUL-delimited manifest transfer: NO implicit recursion (-r omitted), NO --delete, NO dereference (-l).
        # Use standard size+mtime (-ltz) so large repos sync fast without hashing every unchanged file on both hosts.
        # Parent symlink containment on receiver was verified by prepare_workspace under the workspace lease.
        rsync_opts = [
            "-ltz", "--executability", "--no-implied-dirs", "--relative",
            "--files-from=-", "--from0", *pargs,
            "--itemize-changes", "--out-format=%i %n",
        ]
        if dry_run and not prep.get("workspace_exists", True):
            with tempfile.TemporaryDirectory() as empty_dst:
                dry_cmd = ["rsync", *rsync_opts, "-n", f"{repo_root}/", f"{empty_dst}/"]
                out = run_local(dry_cmd, stdin=file_list_bytes, timeout=120, trim=False)
        else:
            dest = rsync_remote_spec(host["ssh"], remote_workdir, peer)
            rsync_cmd = ["rsync", *rsync_opts]
            if dry_run:
                rsync_cmd.append("-n")
            rsync_cmd.extend([
                "-e", shlex.join(build_ssh_argv(host, control_mode="reuse" if dry_run else "auto")), *rsync_path_flag(peer),
                f"{repo_root}/", dest,
            ])
            out = run_local(rsync_cmd, stdin=file_list_bytes, timeout=120, trim=False, lease=lease)

        prune_candidates = prune_ghost_candidates(
            repo_root,
            set(manifest["files"]),
            prep.get("prev_synced_files", []),
            sync_policy,
            config_files_in_repo=cfg_files,
        )
        protected_prefixes = manifest["protected_prefixes"]

        res = {
            "host": host["name"],
            "workdir": remote_workdir,
            "project_id": ws_info["project_id"],
            "workspace_id": ws_info["workspace_id"],
            "dry_run": dry_run,
            "manifest_files": manifest["file_count"],
            "sync_manifest_sha256": manifest["manifest_sha256"],
            "untracked_bytes": manifest["untracked_bytes"],
            "max_untracked_mib": manifest["max_untracked_mib"],
        }
        _assign_bounded_list(res, "uninitialized_submodules", manifest["uninitialized_submodules"])
        _assign_bounded_list(res, "active_runs_warning", prep.get("active_runs_warning", []))
        _assign_bounded_list(res, "blocked_tracked", manifest["blocked_tracked"])
        _assign_bounded_list(res, "excluded_tracked", manifest["excluded_tracked"])

        if dry_run:
            upd, _ = parse_rsync_itemize(out)
            _assign_bounded_list(res, "would_update", upd)
            if prune_candidates:
                would_prune = ssh_call(host, "reconcile_synced", {
                    "workdir": remote_workdir,
                    "prune_candidates": prune_candidates,
                    "protected_prefixes": protected_prefixes,
                    "dry_run": True,
                }, read_only_transport=True).get("pruned_ghost_files", [])
                if would_prune:
                    _assign_bounded_list(res, "would_prune_ghost", sorted(would_prune))
            return res

        file_digests: dict[str, str] = manifest.get("_file_digests", {})
        symlink_targets: dict[str, str] = manifest.get("_symlink_targets", {})
        prev_synced_set = set(prep.get("prev_synced_files", []))
        uploaded_files: dict[str, str] = {}
        uploaded_symlinks: dict[str, str] = {}
        for code, path in iter_rsync_itemize(out):
            if code[:2] in (">f", "<f", ".f", "cf"):
                try:
                    rel = rel_path(path, "transferred file")
                except ValueError:
                    continue
                if rel in file_digests:
                    uploaded_files[rel] = file_digests[rel]
            elif code[:2] in (">L", "<L", ".L", "cL"):
                try:
                    rel = rel_path(path, "transferred symlink")
                except ValueError:
                    continue
                if rel in symlink_targets:
                    uploaded_symlinks[rel] = symlink_targets[rel]
        # Register any manifest entries absent from remote .remote-run-synced.json
        # (for example after an interrupted prior sync where rsync already landed the bytes).
        for rel in manifest["files"]:
            if rel in prev_synced_set:
                continue
            if rel in file_digests and rel not in uploaded_files:
                uploaded_files[rel] = file_digests[rel]
            elif rel in symlink_targets and rel not in uploaded_symlinks:
                uploaded_symlinks[rel] = symlink_targets[rel]
        rec = ssh_call(host, "reconcile_synced", {
            "workdir": remote_workdir,
            "uploaded_files": uploaded_files,
            "uploaded_symlinks": uploaded_symlinks,
            "prune_candidates": prune_candidates,
            "protected_prefixes": protected_prefixes,
            "sync_manifest_sha256": manifest["manifest_sha256"],
        }, **rpc)
        if rec.get("pruned_ghost_files"):
            _assign_bounded_list(res, "pruned_ghost_files", rec["pruned_ghost_files"])
        return res


_RENAME_NOREPLACE = 1
_RENAME_EXCHANGE = 2
_DARWIN_RENAME_SWAP = 0x00000002
_DARWIN_RENAME_EXCL = 0x00000004


def _atomic_rename(src: Path, dst: Path, *, exchange: bool = False) -> bool:
    """Atomic non-replacing rename or in-place directory swap on Linux (renameat2) and macOS (renamex_np)."""
    import ctypes

    s_b, d_b = os.fsencode(src), os.fsencode(dst)
    if sys.platform.startswith("linux"):
        try:
            libc = ctypes.CDLL(None, use_errno=True)
            fn = libc.renameat2
        except (OSError, AttributeError):
            return False
        fn.argtypes = [ctypes.c_int, ctypes.c_char_p, ctypes.c_int, ctypes.c_char_p, ctypes.c_uint]
        fn.restype = ctypes.c_int
        rc = fn(-100, s_b, -100, d_b, _RENAME_EXCHANGE if exchange else _RENAME_NOREPLACE)
        if rc == 0:
            return True
        err = ctypes.get_errno()
        if err in (38, 95, 22):  # ENOSYS, EOPNOTSUPP, EINVAL
            return False
        raise OSError(err, os.strerror(err), str(src), None, str(dst))
    if sys.platform == "darwin":
        try:
            libc = ctypes.CDLL("/usr/lib/libSystem.B.dylib", use_errno=True)
            fn = libc.renamex_np
        except (OSError, AttributeError):
            return False
        fn.argtypes = [ctypes.c_char_p, ctypes.c_char_p, ctypes.c_uint]
        fn.restype = ctypes.c_int
        rc = fn(s_b, d_b, _DARWIN_RENAME_SWAP if exchange else _DARWIN_RENAME_EXCL)
        if rc == 0:
            return True
        err = ctypes.get_errno()
        if err in (45, 78, 22):  # ENOTSUP, ENOSYS, EINVAL
            return False
        raise OSError(err, os.strerror(err), str(src), None, str(dst))
    return False


def pull_run_files(
    host: dict,
    run_id: str | None,
    destination: Path,
    *,
    max_file_mib: int | None = None,
    artifacts: list[str] = (),
    paths: list[str] = (),
    shared_paths: list[str] = (),
    workspace: dict | None = None,
    paths_only: bool = False,
    force: bool = False,
) -> dict:
    dest = Path(os.path.abspath(destination))
    if dest.is_symlink():
        raise ValueError(f"Refusing a symlink pull destination: {dest}")
    dest = dest.parent.resolve() / dest.name
    if Path.home().resolve().is_relative_to(dest):
        raise ValueError(f"Refusing dangerous pull destination: {dest}")
    cwd_res = Path.cwd().resolve()
    dest_check = dest.resolve() if dest.exists() else dest
    if cwd_res == dest_check or cwd_res.is_relative_to(dest_check):
        raise ValueError(f"Refusing to pull into or above current working directory: {dest}")
    if (dest.exists() or dest.is_symlink()) and not force:
        raise ValueError(f"Destination already exists (use a new directory or --force): {dest}")
    if max_file_mib is not None and (isinstance(max_file_mib, bool) or not isinstance(max_file_mib, int) or max_file_mib < 0):
        raise ValueError("max_file_mib must be a non-negative integer")
    if paths_only and not (paths or shared_paths):
        raise ValueError("--paths-only requires at least one --path or --shared-path")
    if paths_only and artifacts:
        raise ValueError("--paths-only cannot be combined with --artifact")

    if run_id is None:
        if not shared_paths:
            raise ValueError("pull without run_id requires at least one --shared-path")
        if artifacts or paths or max_file_mib is not None:
            raise ValueError("--artifact, --path, and --max-file-mib require a run_id")
        if not workspace or not workspace.get("project_id") or not workspace.get("shared_dir"):
            raise ValueError("Pulling shared_paths without run_id requires a managed project repo")
        meta = ssh_call(host, "pull_shared", {
            "workspace": workspace,
            "shared_paths": list(shared_paths),
        })
    else:
        meta = ssh_call(host, "pull", {
            "run_id": run_id,
            "max_file_mib": max_file_mib,
            "artifacts": list(artifacts),
            "paths": list(paths),
            "shared_paths": list(shared_paths),
            "paths_only": paths_only,
        })
    stage_id = meta.get("stage_id", "")
    stage_dir = meta.get("stage_dir", "")
    staged_files = list(meta.get("staged_files") or ())
    peer = meta.get("rsync")
    try:
        pargs = rsync_protect_args(peer)
        ssh_cmd = shlex.join(build_ssh_argv(host))
        dest.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(prefix=".remote-run-pull-", dir=dest.parent) as stage:
            contents = Path(stage) / "contents"
            contents.mkdir(mode=0o755)
            # Pull ONLY from the worker's pinned 0700 stage_dir (rsync never reopens live workspace/run paths).
            staged_list_bytes = (
                b"\0".join(os.fsencode(p) for p in staged_files) + b"\0"
                if staged_files else b""
            )
            if staged_files and stage_dir:
                run_local([
                    "rsync", "-aR", "--no-links", *pargs, "--files-from=-", "--from0", "-e", ssh_cmd,
                    *rsync_path_flag(peer),
                    rsync_remote_spec(host["ssh"], stage_dir, peer), str(contents),
                ], stdin=staged_list_bytes, timeout=300)

            if dest.exists() or dest.is_symlink():
                if not force:
                    raise ValueError(f"Destination already exists (use a new directory or --force): {dest}")
                if dest.is_symlink() or not dest.is_dir():
                    raise ValueError(f"Refusing --force into non-directory destination: {dest}")
                merged = Path(stage) / "merged"
                merged.mkdir(mode=0o700)
                run_local(["rsync", "-a", f"{dest}/", f"{merged}/"], timeout=120)
                if staged_files:
                    # Refuse writing through any existing symlink along a pulled path inside merged.
                    for rel in staged_files:
                        cur_p = merged
                        for part in rel.split("/"):
                            cur_p = cur_p / part
                            if cur_p.is_symlink():
                                raise ValueError(
                                    f"Refusing --force pull overwrite through existing symlink: {dest / rel}"
                                )
                    run_local([
                        "rsync", "-aIR", "--no-implied-dirs", "--files-from=-", "--from0",
                        f"{contents}/", f"{merged}/",
                    ], stdin=staged_list_bytes, timeout=120)
                if not _atomic_rename(merged, dest, exchange=True):
                    raise RuntimeError(
                        f"Filesystem does not support atomic directory exchange for --force pull into {dest}; "
                        "pull into a new destination directory instead"
                    )
            else:
                try:
                    if not _atomic_rename(contents, dest, exchange=False):
                        raise RuntimeError(
                            f"Filesystem does not support atomic non-replacing rename for pull publication at {dest}"
                        )
                except FileExistsError as exc:
                    raise ValueError(f"Destination already exists (use a new directory or --force): {dest}") from exc
                except OSError as exc:
                    raise ValueError(f"Destination already exists or could not be published atomically: {dest}") from exc
    finally:
        if stage_id:
            with suppress(Exception):
                ssh_call(host, "pull_cleanup", {"stage_id": stage_id}, timeout=30)

    clean_meta = {k: v for k, v in meta.items() if k not in ("stage_id", "stage_dir", "staged_files")}
    base_info = {"run_id": run_id} if run_id is not None else {"host": host["name"]}
    result = {**base_info, "destination": str(dest), **clean_meta}
    for list_key in ("job_files", "workdir_files", "shared_files", "skipped_artifacts"):
        if isinstance(result.get(list_key), list):
            _assign_bounded_list(result, list_key, result[list_key])
    if meta.get("workdir_files"):
        result["workdir_destination"] = str(dest / "workspace")
    if meta.get("shared_files"):
        result["shared_destination"] = str(dest / "shared")
    return result


_SENSITIVE_PUSH_COMPONENTS = {
    ".git", ".ssh", ".gnupg", ".aws", ".kube", ".docker",
    ".netrc", ".pypirc", ".npmrc", ".env",
}
_SYSTEM_FORBIDDEN_ROOTS = (
    Path("/etc"), Path("/proc"), Path("/sys"), Path("/dev"),
    Path("/run"), Path("/boot"), Path("/root"), Path("/var/run"),
)


def _has_sensitive_push_component(p: Path) -> bool:
    if _is_private_remote_run_state(p.as_posix()):
        return True
    for part in p.parts:
        if (
            part in _SENSITIVE_PUSH_COMPONENTS
            or part.startswith(".env.")
            or _PRIVATE_BINDING_FILE_RE.fullmatch(part)
        ):
            return True
    return False


def _validate_push_source(source: Path) -> Path:
    raw_str = str(source)
    if not raw_str or any(ord(c) < 32 for c in raw_str) or "\0" in raw_str:
        raise ValueError(f"Invalid push source path: {source!r}")
    expanded = Path(os.path.expanduser(raw_str))
    raw_abs = Path(os.path.abspath(expanded))
    try:
        lst = os.lstat(raw_abs)
    except FileNotFoundError as exc:
        raise ValueError(f"Push source does not exist: {source}") from exc
    if stat.S_ISLNK(lst.st_mode):
        raise ValueError(f"Refusing symlink push source: {source}")
    src_res = raw_abs.resolve()
    home_raw = Path(os.path.abspath(Path.home()))
    home_res = Path.home().resolve()
    cfg_roots: list[Path] = []
    for c in (xdg_config_root(), bindings_dir(), Path.home() / ".config" / "remote-run"):
        cfg_roots.append(Path(os.path.abspath(c)))
        with suppress(OSError):
            cfg_roots.append(c.resolve())

    for cand in (raw_abs, src_res):
        if cand == Path("/") or home_raw.is_relative_to(cand) or home_res.is_relative_to(cand):
            raise ValueError(f"Refusing unsafe push source {source}: cannot be '/', '$HOME', or its ancestor")
        for sys_root in _SYSTEM_FORBIDDEN_ROOTS:
            if cand == sys_root or cand.is_relative_to(sys_root):
                raise ValueError(f"Refusing system path as push source: {source}")
        if _has_sensitive_push_component(cand):
            raise ValueError(f"Refusing sensitive credential/config path as push source: {source}")
        for cfg_dir in cfg_roots:
            if cand == cfg_dir or cand.is_relative_to(cfg_dir) or cfg_dir.is_relative_to(cand):
                raise ValueError(f"Refusing remote-run private config path as push source: {source}")

    if not (stat.S_ISREG(lst.st_mode) or stat.S_ISDIR(lst.st_mode)):
        raise ValueError(f"Push source must be a regular file or directory: {source}")
    return src_res


def _sha256_regular_file(path: Path) -> str:
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, "rb") as stream:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode):
            raise ValueError(f"Push path is not a regular file: {path}")
        return hashlib.file_digest(stream, "sha256").hexdigest()


def _plan_push_files(source: Path, src_res: Path, dest_rel: str) -> dict:
    is_single_file = src_res.is_file()
    local_items: list[tuple[str, str, int, Path]] = []  # (local_rel_from_src, remote_rel_under_target, size, abs_path)
    skipped_excluded: list[str] = []
    if is_single_file:
        st = src_res.lstat()
        local_items.append(("", dest_rel, st.st_size, src_res))
        create_parents = [PurePosixPath(dest_rel).parent.as_posix()] if "/" in dest_rel else []
    else:
        for dirpath, dirnames, filenames in os.walk(src_res, followlinks=False):
            dp = Path(dirpath)
            rel_dir = "" if dp == src_res else dp.relative_to(src_res).as_posix()
            kept_dirs: list[str] = []
            for d in sorted(dirnames):
                full_d = dp / d
                if full_d.is_symlink():
                    raise ValueError(f"Refusing symlink inside push source directory: {full_d}")
                sub_rel = f"{rel_dir}/{d}" if rel_dir else d
                if (
                    d in _SENSITIVE_PUSH_COMPONENTS
                    or d.startswith(".env.")
                    or is_hard_excluded(sub_rel)
                    or _is_private_remote_run_state(sub_rel)
                ):
                    skipped_excluded.append(sub_rel + "/")
                    continue
                kept_dirs.append(d)
            dirnames[:] = kept_dirs
            for fname in sorted(filenames):
                full_f = dp / fname
                fst = full_f.lstat()
                if stat.S_ISLNK(fst.st_mode):
                    raise ValueError(f"Refusing symlink inside push source directory: {full_f}")
                if not stat.S_ISREG(fst.st_mode):
                    continue
                sub_rel = f"{rel_dir}/{fname}" if rel_dir else fname
                remote_rel = f"{dest_rel}/{sub_rel}"
                if (
                    fname in _SENSITIVE_PUSH_COMPONENTS
                    or fname.startswith(".env.")
                    or is_hard_excluded(sub_rel)
                    or _is_private_remote_run_state(sub_rel)
                    or is_hard_excluded(remote_rel)
                    or _is_private_remote_run_state(remote_rel)
                ):
                    skipped_excluded.append(sub_rel)
                    continue
                local_items.append((sub_rel, remote_rel, fst.st_size, full_f))
        if not local_items:
            raise ValueError(f"No pushable regular files found under {source}")
        create_parents = sorted({dest_rel} | {
            PurePosixPath(item[1]).parent.as_posix()
            for item in local_items
            if "/" in item[1]
        })
    return {
        "is_single_file": is_single_file,
        "local_items": local_items,
        "skipped_excluded": skipped_excluded,
        "create_parents": create_parents,
    }


def _ensure_push_upload_parents(
    host: dict,
    *,
    target: str,
    target_dir: str,
    dest_rel: str,
    ws_info: dict,
    sync_policy: dict,
    overwrite: bool,
    to_upload: list[tuple[str, str, int]],
    is_single_file: bool,
    rpc: dict,
) -> None:
    upload_parents = (
        ([PurePosixPath(dest_rel).parent.as_posix()] if "/" in dest_rel else [])
        if is_single_file
        else sorted({dest_rel} | {
            PurePosixPath(item[1]).parent.as_posix()
            for item in to_upload
            if "/" in item[1]
        })
    )
    ssh_call(host, "push_prepare", {
        "target": target,
        "workspace": ws_info,
        "dest": dest_rel,
        "files": [],
        "shared_dirs": sync_policy["shared"],
        "overwrite": overwrite,
        "dry_run": False,
        "create_parents": upload_parents,
    }, timeout=300, **rpc)


def _run_push_rsync(
    host: dict,
    *,
    target: str,
    target_dir: str,
    dest_rel: str,
    ws_info: dict,
    sync_policy: dict,
    prep: dict,
    rpc: dict,
    overwrite: bool,
    compress: bool,
    emit_progress: bool,
    lease,
    to_upload: list[tuple[str, str, int]],
    total_upload_bytes: int,
    is_single_file: bool,
    src_res: Path,
) -> None:
    if not prep.get("parents_created", True):
        _ensure_push_upload_parents(
            host,
            target=target,
            target_dir=target_dir,
            dest_rel=dest_rel,
            ws_info=ws_info,
            sync_policy=sync_policy,
            overwrite=overwrite,
            to_upload=to_upload,
            is_single_file=is_single_file,
            rpc=rpc,
        )
    if emit_progress:
        print(
            f"remote-run: pushing {len(to_upload)} file(s) ({total_upload_bytes / (1024 * 1024):.1f} MiB) "
            f"to {host['name']}:{target}/{dest_rel}...",
            file=sys.stderr, flush=True,
        )
    peer = prep.get("rsync")
    pargs = rsync_protect_args(peer)
    ssh_cmd = shlex.join(build_ssh_argv(host, control_mode="none"))
    opts = [
        "-t", "--executability", "--no-links", "--no-devices", "--no-specials",
        "--no-implied-dirs", "--timeout=120",
    ]
    if compress:
        opts.append("-z")
    if not overwrite:
        opts.append("--ignore-existing")
    if is_single_file:
        dest_spec = rsync_remote_path(host["ssh"], f"{target_dir.rstrip('/')}/{dest_rel}", peer)
        run_local([
            "rsync", *opts, *pargs, "-e", ssh_cmd, *rsync_path_flag(peer), str(src_res), dest_spec,
        ], timeout=None, lease=lease)
    else:
        dest_spec = rsync_remote_spec(host["ssh"], f"{target_dir.rstrip('/')}/{dest_rel}", peer)
        file_list_bytes = b"\0".join(os.fsencode(item[0]) for item in to_upload) + b"\0"
        run_local([
            "rsync", *opts, "--relative", "--files-from=-", "--from0", *pargs,
            "-e", ssh_cmd, *rsync_path_flag(peer), f"{src_res}/", dest_spec,
        ], stdin=file_list_bytes, timeout=None, lease=lease)


def _classify_push_delta(
    local_items: list[tuple[str, str, int, Path]],
    existing: dict,
    *,
    overwrite: bool,
) -> tuple[list[str], list[str], list[tuple[str, str, int]]]:
    skipped_unchanged: list[str] = []
    conflicts: list[str] = []
    to_upload: list[tuple[str, str, int]] = []
    for local_rel, remote_rel, size, abs_p in local_items:
        ex = existing.get(remote_rel)
        if ex is not None:
            same = False
            if ex.get("size") == size:
                local_sha = _sha256_regular_file(abs_p)
                same = (local_sha == ex.get("sha256"))
            if same:
                skipped_unchanged.append(remote_rel)
                continue
            if not overwrite:
                conflicts.append(remote_rel)
                continue
        to_upload.append((local_rel, remote_rel, size))
    return skipped_unchanged, conflicts, to_upload


def push_data(
    repo_root: Path,
    resolved: dict,
    source: Path,
    *,
    dest: str = "",
    target: str = "shared",
    overwrite: bool = False,
    compress: bool = False,
    dry_run: bool = False,
    emit_progress: bool = False,
) -> dict:
    """Push explicit local file or directory (including gitignored/external data) into managed shared/ or workspace."""
    if target not in ("shared", "workspace"):
        raise ValueError(f"target must be 'shared' or 'workspace', got {target!r}")
    ws_info = resolved.get("workspace")
    if not ws_info or not ws_info.get("project_id"):
        raise ValueError("Controlled push requires a project repository")
    host = resolved["host"]
    sync_policy = resolved["sync_policy"]
    repo_res = repo_root.resolve()
    src_res = _validate_push_source(source)

    if dest:
        dest_rel = rel_path(dest, "dest")
    elif src_res.is_relative_to(repo_res) and src_res != repo_res:
        dest_rel = rel_path(src_res.relative_to(repo_res).as_posix(), "dest")
    else:
        raise ValueError("Explicit dest relative path is required when pushing a source outside the repository")
    if _has_sensitive_push_component(Path(dest_rel)) or is_hard_excluded(dest_rel) or _is_private_remote_run_state(dest_rel):
        raise ValueError(f"Refusing sensitive or control-file push destination: {dest_rel!r}")

    plan = _plan_push_files(source, src_res, dest_rel)
    is_single_file = plan["is_single_file"]
    local_items = plan["local_items"]
    skipped_excluded = plan["skipped_excluded"]
    create_parents = plan["create_parents"]
    remote_files = [item[1] for item in local_items]
    lease_dir = ws_info["shared_dir"] if target == "shared" else ws_info["workdir"]
    lease_ctx = (
        workspace_lease(host, lease_dir, lease_target=target, project_id=ws_info["project_id"])
        if not dry_run else None
    )

    with ExitStack() as stack:
        lease = stack.enter_context(lease_ctx) if lease_ctx is not None else None
        rpc = {"lease": lease} if lease is not None else {}
        prep = ssh_call(host, "push_prepare", {
            "target": target,
            "workspace": ws_info,
            "dest": dest_rel,
            "files": remote_files,
            "file_sizes": {item[1]: item[2] for item in local_items},
            "shared_dirs": sync_policy["shared"],
            "overwrite": overwrite,
            "dry_run": dry_run,
            "create_parents": create_parents,
        }, timeout=300, read_only_transport=dry_run, **rpc)

        existing = prep.get("existing_files") or {}
        skipped_unchanged, conflicts, to_upload = _classify_push_delta(
            local_items, existing, overwrite=overwrite,
        )

        if conflicts and not dry_run:
            preview = ", ".join(conflicts[:5]) + (f" (+{len(conflicts) - 5} more)" if len(conflicts) > 5 else "")
            raise ValueError(
                f"Destination already contains different file(s): {preview}. Pass --overwrite to replace."
            )

        target_dir = prep["target_dir"]
        total_upload_bytes = sum(item[2] for item in to_upload)
        result: dict = {
            "host": host["name"],
            "target": target,
            "target_dir": target_dir,
            "dest": dest_rel,
            "dry_run": dry_run,
            "active_runs_warning": prep.get("active_runs_warning", []),
        }
        _assign_bounded_list(result, "skipped_unchanged", skipped_unchanged)
        _assign_bounded_list(result, "conflicts", conflicts)
        if skipped_excluded:
            _assign_bounded_list(result, "skipped_excluded", skipped_excluded)
        if dry_run:
            result["files_to_upload"] = len(to_upload)
            result["bytes_to_upload"] = total_upload_bytes
            return result

        if to_upload:
            _run_push_rsync(
                host,
                target=target,
                target_dir=target_dir,
                dest_rel=dest_rel,
                ws_info=ws_info,
                sync_policy=sync_policy,
                prep=prep,
                rpc=rpc,
                overwrite=overwrite,
                compress=compress,
                emit_progress=emit_progress,
                lease=lease,
                to_upload=to_upload,
                total_upload_bytes=total_upload_bytes,
                is_single_file=is_single_file,
                src_res=src_res,
            )
        result["files_uploaded"] = len(to_upload)
        result["bytes_uploaded"] = total_upload_bytes
        return result
