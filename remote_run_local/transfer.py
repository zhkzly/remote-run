"""Single-manifest Git/plain sync, untracked budget preflight, rsync push, and staged pull."""
from __future__ import annotations

from collections import defaultdict
from contextlib import ExitStack, suppress
import errno
import functools
import hashlib
import os
from pathlib import Path, PurePosixPath
import re
import shlex
import shutil
import stat
import subprocess
import sys
import tempfile
from uuid import uuid4

from remote_run_local.config import default_hosts_config_path, git_query, xdg_config_root
from remote_run_local.core import (
    check_directory_chain,
    ENV_TEMPLATE_ALLOWLIST,
    is_hard_excluded,
    match_pattern,
    rel_path,
    rsync_supports_protect_args,
    workspace_file,
)
from remote_run_local.transport import build_ssh_argv, run_local, ssh_call, workspace_lease

MAX_RESULT_LIST_ITEMS = 200

_SENSITIVE_COMPONENTS = {
    ".git", ".ssh", ".gnupg", ".aws", ".kube", ".docker",
    ".netrc", ".pypirc", ".npmrc", ".env",
}
_SYSTEM_FORBIDDEN_ROOTS = (
    Path("/etc"), Path("/proc"), Path("/sys"), Path("/dev"),
    Path("/run"), Path("/boot"), Path("/root"), Path("/var/run"),
)


def _is_control_state_rel(rel: str) -> bool:
    clean = rel.strip("/")
    if not clean:
        return False
    return any(
        part == ".remote-run.local.toml" or part.startswith(".remote-run-")
        for part in PurePosixPath(clean).parts
    )


def _assign_bounded_list(target: dict, key: str, items: list[str], *, limit: int = MAX_RESULT_LIST_ITEMS) -> None:
    if len(items) > limit:
        target[key] = items[:limit]
        target[f"{key}_total"] = len(items)
        target[f"{key}_truncated"] = True
    else:
        target[key] = items


def _matches_prefix_tree(rel: str, prefixes: list[str]) -> bool:
    return any(rel == p or rel.startswith(p + "/") for p in prefixes)


@functools.lru_cache(maxsize=1)
def _rsync_has_modern_default_protection() -> bool:
    try:
        res = subprocess.run(["rsync", "--help"], capture_output=True, text=True, timeout=5, check=False)
    except (OSError, subprocess.SubprocessError):
        return False
    return "--old-args" in ((res.stdout or "") + "\n" + (res.stderr or ""))


@functools.lru_cache(maxsize=1)
def _rsync_supports_progress2() -> bool:
    try:
        res = subprocess.run(["rsync", "--help"], capture_output=True, text=True, timeout=5, check=False)
    except (OSError, subprocess.SubprocessError):
        return False
    return "--info=" in ((res.stdout or "") + "\n" + (res.stderr or ""))


def rsync_protect_args(peer: dict | None = None) -> list[str]:
    if rsync_supports_protect_args() and (peer is None or peer.get("secluded")):
        return ["-s"]
    if peer is not None and not peer.get("secluded") and _rsync_has_modern_default_protection():
        return ["--old-args"]
    return []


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
        untracked.append(prefix + rel_path(raw_rel, "Git untracked path"))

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
            candidates.append(f"{rel_dir}/{name}" if rel_dir else name)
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
    prefixes: list[str] = []
    candidates = [xdg_config_root(), default_hosts_config_path().parent, Path.home() / ".config" / "remote-run"]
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

    for rel in tracked_raw:
        for rdir in reserved_dirs:
            if rel == rdir or rel.startswith(rdir + "/") or rdir.startswith(rel + "/"):
                raise ValueError(
                    f"Tracked path {rel!r} conflicts with reserved remote directory {rdir!r} "
                    "(remove it from Git or from [sync].preserve / [sync].shared)"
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
        if (
            is_hard_excluded(rel, extra_blocked=config_files_in_repo, extra_blocked_prefixes=private_prefixes)
            or _is_control_state_rel(rel)
        ):
            if is_tracked:
                blocked_tracked.append(rel)
            return
        if _matches_prefix_tree(rel, reserved_dirs):
            return
        if any(match_pattern(rel, pat) for pat in excludes):
            if is_tracked:
                excluded_tracked.append(rel)
            return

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
    if untracked_bytes > budget_bytes:
        top_dirs = [
            {"dir": d, "bytes": b}
            for d, b in sorted(untracked_dir_bytes.items(), key=lambda kv: (-kv[1], kv[0]))[:8]
        ]
        summary = ", ".join(f"{x['dir']} ({x['bytes'] / (1024 * 1024):.1f} MiB)" for x in top_dirs[:5])
        raise ValueError(
            f"Untracked upload size {untracked_bytes / (1024 * 1024):.1f} MiB exceeds "
            f"max_untracked_mib={max_untracked_mib} MiB (largest dirs: {summary}). "
            "Add build/cache dirs to [sync].exclude or [sync].preserve, or pass --max-untracked-mib."
        )

    top_dirs = [
        {"dir": d, "bytes": b}
        for d, b in sorted(untracked_dir_bytes.items(), key=lambda kv: (-kv[1], kv[0]))[:8]
    ]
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
    reserved_dirs = list(dict.fromkeys([*sync_policy.get("preserve", []), *sync_policy.get("shared", [])]))
    excludes = list(sync_policy.get("exclude", []))
    candidates: list[str] = []
    for raw in previous_owned:
        try:
            rel = rel_path(raw, "synced file")
        except ValueError:
            continue
        if rel in manifest_files or is_hard_excluded(rel, extra_blocked=config_files_in_repo):
            continue
        if _matches_prefix_tree(rel, reserved_dirs) or any(match_pattern(rel, pat) for pat in excludes):
            continue
        try:
            (repo_root / rel).lstat()
            continue
        except (FileNotFoundError, NotADirectoryError):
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
                "or pass an isolated --workspace <name>."
            )

        remote_workdir = prep["workdir"]
        peer = prep.get("rsync")
        pargs = rsync_protect_args(peer)
        file_list_bytes = (
            b"\0".join(os.fsencode(p) for p in manifest["files"]) + b"\0"
            if manifest["files"] else b""
        )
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
            ssh_cmd = shlex.join(build_ssh_argv(host, control_mode="none"))
            rsync_cmd.extend(["-e", ssh_cmd, *rsync_path_flag(peer), f"{repo_root}/", dest])
            out = run_local(rsync_cmd, stdin=file_list_bytes, timeout=300, trim=False, lease=lease)

        updated, _ = parse_rsync_itemize(out)
        prune_candidates = prune_ghost_candidates(
            repo_root, set(manifest["files"]), prep.get("prev_synced_files", []), sync_policy, config_files_in_repo=cfg_files,
        )
        res = {
            "status": "dry_run" if dry_run else "synced",
            "host": host["name"],
            "workdir": remote_workdir,
            "project_id": ws_info["project_id"],
            "workspace_id": ws_info["workspace_id"],
            "manifest_sha256": manifest["manifest_sha256"],
            "files_considered": manifest["file_count"],
            "updated": updated[:MAX_RESULT_LIST_ITEMS],
            "updated_count": len(updated),
            "dry_run": dry_run,
        }
        if manifest["blocked_tracked"]:
            res["blocked_tracked"] = manifest["blocked_tracked"]
        if manifest["uninitialized_submodules"]:
            res["uninitialized_submodules"] = manifest["uninitialized_submodules"]
        if dry_run:
            if prune_candidates and prep.get("workspace_exists", True):
                would_prune = ssh_call(host, "reconcile_synced", {
                    "workdir": remote_workdir,
                    "prune_candidates": prune_candidates,
                    "protected_prefixes": manifest["protected_prefixes"],
                    "dry_run": True,
                }, read_only_transport=True).get("pruned_ghost_files", [])
                if would_prune:
                    _assign_bounded_list(res, "would_prune_ghost", sorted(would_prune))
            return res

        file_digests: dict[str, str] = manifest["_file_digests"]
        symlink_targets: dict[str, str] = manifest["_symlink_targets"]
        prev_synced_set = set(prep.get("prev_synced_files", []))
        uploaded_files: dict[str, str] = {}
        uploaded_symlinks: dict[str, str] = {}
        for code, path in iter_rsync_itemize(out):
            if code[:2] in (">f", "<f", ".f", "cf"):
                with suppress(ValueError):
                    rel = rel_path(path, "transferred file")
                    if rel in file_digests:
                        uploaded_files[rel] = file_digests[rel]
            elif code[:2] in (">L", "<L", ".L", "cL"):
                with suppress(ValueError):
                    rel = rel_path(path, "transferred symlink")
                    if rel in symlink_targets:
                        uploaded_symlinks[rel] = symlink_targets[rel]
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
            "protected_prefixes": manifest["protected_prefixes"],
            "sync_manifest_sha256": manifest["manifest_sha256"],
        }, **rpc)
        if rec.get("pruned_ghost_files"):
            _assign_bounded_list(res, "pruned_ghost_files", rec["pruned_ghost_files"])
        return res


def _is_env_secret_name(part: str) -> bool:
    return part.startswith(".env.") and part not in ENV_TEMPLATE_ALLOWLIST


def _has_sensitive_push_component(p: Path) -> bool:
    if _is_control_state_rel(p.as_posix()):
        return True
    return any(
        part in _SENSITIVE_COMPONENTS or _is_env_secret_name(part)
        for part in p.parts
    )


def _validate_push_source(source: Path) -> Path:
    raw_str = str(source)
    if not raw_str or any(ord(c) < 32 for c in raw_str) or "\0" in raw_str:
        raise ValueError(f"Invalid push source path: {source!r}")
    raw_abs = Path(os.path.abspath(os.path.expanduser(raw_str)))
    try:
        lst = os.lstat(raw_abs)
    except FileNotFoundError as exc:
        raise ValueError(f"Push source does not exist: {source}") from exc
    if stat.S_ISLNK(lst.st_mode):
        raise ValueError(f"Refusing symlink push source: {source}")
    src_res = raw_abs.resolve()
    home_raw = Path(os.path.abspath(Path.home()))
    home_res = Path.home().resolve()
    cfg_roots = [
        Path(os.path.abspath(c))
        for c in (xdg_config_root(), default_hosts_config_path(), default_hosts_config_path().parent, Path.home() / ".config" / "remote-run")
    ]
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


def _plan_push_files(source: Path, src_res: Path, dest_rel: str) -> dict:
    is_single_file = src_res.is_file()
    local_items: list[tuple[str, str, int]] = []  # (local_rel_from_src, remote_rel, size)
    skipped_excluded: list[str] = []
    if is_single_file:
        st = src_res.lstat()
        local_items.append(("", dest_rel, st.st_size))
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
                if d in _SENSITIVE_COMPONENTS or _is_env_secret_name(d) or is_hard_excluded(sub_rel) or _is_control_state_rel(sub_rel):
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
                    fname in _SENSITIVE_COMPONENTS
                    or _is_env_secret_name(fname)
                    or is_hard_excluded(sub_rel)
                    or _is_control_state_rel(sub_rel)
                    or is_hard_excluded(remote_rel)
                    or _is_control_state_rel(remote_rel)
                ):
                    skipped_excluded.append(sub_rel)
                    continue
                local_items.append((sub_rel, remote_rel, fst.st_size))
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
    """Push explicit local file/directory into managed shared/ or workspace using rsync."""
    if target not in ("shared", "workspace"):
        raise ValueError(f"target must be 'shared' or 'workspace', got {target!r}")
    ws_info = resolved.get("workspace")
    if not ws_info or not ws_info.get("project_id"):
        raise ValueError("push requires a project repository")
    host = resolved["host"]
    sync_policy = resolved["sync_policy"]
    repo_res = repo_root.resolve()
    src_res = _validate_push_source(source)

    if dest:
        dest_rel = rel_path(dest, "dest")
    elif src_res.is_relative_to(repo_res) and src_res != repo_res:
        dest_rel = rel_path(src_res.relative_to(repo_res).as_posix(), "dest")
    else:
        raise ValueError("Explicit --dest relative path is required when pushing a source outside the repository")
    if _has_sensitive_push_component(Path(dest_rel)) or is_hard_excluded(dest_rel):
        raise ValueError(f"Refusing sensitive or internal push destination: {dest_rel!r}")

    plan = _plan_push_files(source, src_res, dest_rel)
    is_single_file = plan["is_single_file"]
    local_items = plan["local_items"]
    total_bytes = sum(item[2] for item in local_items)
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
            "files": [item[1] for item in local_items],
            "shared_dirs": sync_policy["shared"],
            "overwrite": overwrite,
            "dry_run": dry_run,
            "create_parents": plan["create_parents"],
        }, timeout=300, read_only_transport=dry_run, **rpc)

        target_dir = prep["target_dir"]
        if dry_run:
            return {
                "status": "dry_run",
                "host": host["name"],
                "target": target,
                "dest": dest_rel,
                "target_dir": target_dir,
                "planned_files": len(local_items),
                "total_bytes": total_bytes,
                "existing_count": prep.get("existing_count", 0),
                "skipped_excluded": plan["skipped_excluded"],
                "dry_run": True,
            }

        if emit_progress and sys.stderr.isatty():
            print(
                f"remote-run: pushing {len(local_items)} file(s) ({total_bytes / (1024 * 1024):.1f} MiB) "
                f"to {host['name']}:{target}/{dest_rel}...",
                file=sys.stderr, flush=True,
            )

        peer = prep.get("rsync")
        pargs = rsync_protect_args(peer)
        ssh_cmd = shlex.join(build_ssh_argv(host, control_mode="none"))
        opts = [
            "-t", "--executability", "--no-links", "--no-devices", "--no-specials",
            "--no-implied-dirs", "--itemize-changes", "--out-format=%i %n", "--timeout=120",
        ]
        if compress:
            opts.append("-z")
        if not overwrite:
            opts.append("--ignore-existing")
        if emit_progress and sys.stderr.isatty() and _rsync_supports_progress2():
            opts.append("--info=progress2")

        if is_single_file:
            dest_spec = rsync_remote_path(host["ssh"], f"{target_dir.rstrip('/')}/{dest_rel}", peer)
            out = run_local([
                "rsync", *opts, *pargs, "-e", ssh_cmd, *rsync_path_flag(peer), str(src_res), dest_spec,
            ], timeout=None, trim=False, lease=lease)
        else:
            dest_spec = rsync_remote_spec(host["ssh"], f"{target_dir.rstrip('/')}/{dest_rel}", peer)
            file_list_bytes = b"\0".join(os.fsencode(item[0]) for item in local_items) + b"\0"
            out = run_local([
                "rsync", *opts, "--relative", "--files-from=-", "--from0", *pargs,
                "-e", ssh_cmd, *rsync_path_flag(peer), f"{src_res}/", dest_spec,
            ], stdin=file_list_bytes, timeout=None, trim=False, lease=lease)

        uploaded, _ = parse_rsync_itemize(out)
        return {
            "status": "pushed",
            "host": host["name"],
            "target": target,
            "dest": dest_rel,
            "target_dir": target_dir,
            "files_considered": len(local_items),
            "uploaded_count": len(uploaded),
            "uploaded": uploaded[:MAX_RESULT_LIST_ITEMS],
            "skipped_excluded": plan["skipped_excluded"],
            "total_bytes": total_bytes,
            "dry_run": False,
        }


def _atomic_install_file(src: Path, dst: Path) -> None:
    dst.parent.mkdir(parents=True, exist_ok=True)
    try:
        os.replace(src, dst)
        return
    except OSError as exc:
        if exc.errno != errno.EXDEV:
            raise
    tmp_dst = dst.parent / f".remote-run-tmp-{uuid4().hex[:8]}"
    try:
        shutil.copy2(src, tmp_dst)
        os.replace(tmp_dst, dst)
    finally:
        with suppress(OSError):
            if tmp_dst.exists() or tmp_dst.is_symlink():
                tmp_dst.unlink()


def pull_files(
    host: dict,
    destination: Path,
    *,
    mode: str = "workspace",
    paths: list[str] = (),
    run_id: str | None = None,
    workspace: dict | None = None,
    max_file_mib: int = 0,
    exclude: list[str] = (),
    force: bool = False,
) -> dict:
    """Pull regular files/dirs from remote workspace, project shared/, or a terminal run."""
    if mode not in ("workspace", "shared", "run"):
        raise ValueError(f"Unsupported pull mode: {mode!r}")
    dest = Path(os.path.abspath(os.path.expanduser(str(destination))))
    if dest.is_symlink():
        raise ValueError(f"Refusing a symlink pull destination: {dest}")
    check_directory_chain(dest, "Pull destination", trusted=False)
    if Path.home().resolve().is_relative_to(dest):
        raise ValueError(f"Refusing dangerous pull destination: {dest}")
    if mode == "run":
        cwd_res = Path.cwd().resolve()
        dest_check = dest.resolve() if dest.exists() else dest
        if cwd_res == dest_check or cwd_res.is_relative_to(dest_check):
            raise ValueError(f"Refusing to pull run bundle into or above current working directory: {dest}")
        if (dest.exists() or dest.is_symlink()) and not force:
            raise ValueError(f"Destination already exists (pass --force or choose another path): {dest}")

    if isinstance(max_file_mib, bool) or not isinstance(max_file_mib, int) or max_file_mib < 0:
        raise ValueError("max_file_mib must be a non-negative integer")

    payload: dict = {"mode": mode, "max_file_mib": max_file_mib}
    if mode in ("workspace", "shared"):
        if not paths:
            raise ValueError(f"{mode} pull requires at least one relative path")
        if not workspace:
            raise ValueError(f"{mode} pull requires a workspace context")
        payload["workspace"] = workspace
        payload["paths"] = list(paths)
    else:
        if not run_id:
            raise ValueError("run pull requires a run_id")
        payload["run_id"] = run_id
        if exclude:
            payload["exclude"] = list(exclude)

    meta = ssh_call(host, "pull_stage", payload, timeout=180)
    stage_id = meta.get("stage_id", "")
    stage_dir = meta.get("stage_dir", "")
    staged_files = list(meta.get("staged_files") or ())
    peer = meta.get("rsync")
    try:
        dest.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(prefix=".remote-run-pull-", dir=dest.parent) as stage:
            contents = Path(stage) / "contents"
            contents.mkdir(mode=0o755)
            if staged_files and stage_dir:
                pargs = rsync_protect_args(peer)
                ssh_cmd = shlex.join(build_ssh_argv(host))
                staged_bytes = b"\0".join(os.fsencode(p) for p in staged_files) + b"\0"
                run_local([
                    "rsync", "-aR", "--no-links", *pargs, "--files-from=-", "--from0", "-e", ssh_cmd,
                    *rsync_path_flag(peer),
                    rsync_remote_spec(host["ssh"], stage_dir, peer), str(contents),
                ], stdin=staged_bytes, timeout=300)

            dest.mkdir(parents=True, exist_ok=True)
            for raw_rel in staged_files:
                rel = rel_path(raw_rel, "pulled file")
                cur = dest
                for part in PurePosixPath(rel).parts[:-1]:
                    cur = cur / part
                    try:
                        st_p = cur.lstat()
                    except FileNotFoundError:
                        break
                    if stat.S_ISLNK(st_p.st_mode) or not stat.S_ISDIR(st_p.st_mode):
                        raise ValueError(f"Refusing pull through existing symlink or non-directory: {cur}")
                target = dest / rel
                try:
                    st_t = target.lstat()
                except FileNotFoundError:
                    continue
                if stat.S_ISLNK(st_t.st_mode) or stat.S_ISDIR(st_t.st_mode):
                    raise ValueError(f"Refusing pull over symlink or directory: {target}")
                if not force:
                    raise ValueError(f"Local file already exists (pass --force to overwrite): {target}")

            for raw_rel in staged_files:
                rel = rel_path(raw_rel, "pulled file")
                _atomic_install_file(contents / rel, dest / rel)
    finally:
        if stage_id:
            with suppress(Exception):
                ssh_call(host, "pull_cleanup", {"stage_id": stage_id}, timeout=30)

    result: dict = {
        "status": "pulled",
        "mode": mode,
        "host": host["name"],
        "destination": str(dest),
        "pulled_count": len(staged_files),
    }
    _assign_bounded_list(result, "pulled_files", staged_files)
    if run_id is not None:
        result["run_id"] = run_id
    if meta.get("workdir"):
        result["workdir"] = meta["workdir"]
    if meta.get("skipped_artifacts"):
        _assign_bounded_list(result, "skipped_artifacts", meta["skipped_artifacts"])
    return result
