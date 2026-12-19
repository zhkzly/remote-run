"""Type-neutral pull selection/staging, stale pull-stage cleanup, and run pruning."""
from __future__ import annotations

from contextlib import suppress
import errno
import fcntl
import os
from pathlib import Path
import re
import shutil
import stat
import subprocess
import tempfile
import time
from uuid import uuid4

from remote_run_local.core import (
    PULL_STAGE_MARKER,
    ROOT_MARKER,
    RUN_MARKER,
    SCHEMA_VERSION,
    TERMINAL,
    _is_private_remote_run_state,
    check_directory_chain,
    expand_remote_path,
    identifier,
    is_hard_excluded,
    match_pattern,
    open_lock,
    path_is_relative_to,
    private_directory,
    read_json,
    rel_path,
    remote_rsync_info,
    run_process_alive,
    session_name,
    validate_pattern,
    workspace_file,
    write_json,
)
from remote_run_local.worker.runs import state_of
from remote_run_local.worker.workspace import (
    _read_workspace_marker,
    _validated_registered_shares,
    active_runs_for_project,
    validate_remote_shared_dir,
)
def _walk_pinned_dir(
    start_fd: int,
    rel_prefix: str,
    *,
    base_dir: Path,
    allowed_root: Path,
    private_path,
    seen: set[str],
    out_files: list[str],
    resolve_relative_to_base: bool = False,
) -> int:
    """FD-safe O_NOFOLLOW walk of a pinned directory with consistent sensitive-file filtering and dedup."""
    found = 0
    stack_dirs: list[tuple[int, str]] = [(start_fd, rel_prefix)]
    try:
        while stack_dirs:
            cur_fd, cur_rel = stack_dirs.pop()
            sub_dirs: list[tuple[int, str]] = []
            try:
                for name in sorted(os.listdir(cur_fd)):
                    child_rel = f"{cur_rel}/{name}" if cur_rel else name
                    if is_hard_excluded(child_rel) or _is_private_remote_run_state(child_rel):
                        continue
                    st_ent = os.stat(name, dir_fd=cur_fd, follow_symlinks=False)
                    if stat.S_ISLNK(st_ent.st_mode):
                        continue
                    if stat.S_ISDIR(st_ent.st_mode):
                        sub_fd = os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=cur_fd)
                        sub_dirs.append((sub_fd, child_rel))
                    elif stat.S_ISREG(st_ent.st_mode):
                        if resolve_relative_to_base:
                            candidate_res = (base_dir / Path(child_rel).relative_to(rel_prefix)).resolve()
                        else:
                            candidate_res = (allowed_root / child_rel).resolve()
                        if not private_path(candidate_res) and path_is_relative_to(candidate_res, allowed_root):
                            found += 1
                            if child_rel not in seen:
                                seen.add(child_rel)
                                out_files.append(child_rel)
                for pair in reversed(sub_dirs):
                    stack_dirs.append(pair)
            except BaseException:
                for sfd, _ in sub_dirs:
                    with suppress(OSError):
                        os.close(sfd)
                raise
            finally:
                os.close(cur_fd)
    except BaseException:
        for rem_fd, _ in stack_dirs:
            with suppress(OSError):
                os.close(rem_fd)
        raise
    return found


def eligible_pull_files(
    job: Path,
    workdir: str,
    *,
    shared_dir: str = "",
    max_file_mib: int = 10,
    exclude_patterns: list[str] = (),
    explicit_artifacts: list[str] = (),
    extra_paths: list[str] = (),
    has_shared_paths: bool = False,
    paths_only: bool = False,
    remote_root: Path | None = None,
    locks_dir: Path | None = None,
) -> tuple[list[str], list[str], list[dict]]:
    if isinstance(max_file_mib, bool) or not isinstance(max_file_mib, int) or max_file_mib < 0:
        raise ValueError("max_file_mib must be a non-negative integer")
    if paths_only and not (extra_paths or has_shared_paths):
        raise ValueError("--paths-only requires at least one --path or --shared-path")
    if paths_only and explicit_artifacts:
        raise ValueError("--paths-only cannot be combined with --artifact")
    validated_excludes = [validate_pattern(p, "pull.exclude") for p in exclude_patterns]

    job_files: list[str] = []
    skipped: list[dict] = []
    if not paths_only:
        job_files = [n for n in ("state.json", "run.log") if not (job / n).is_symlink() and (job / n).is_file()]
        art_root = job / "artifacts"
        if explicit_artifacts:
            if not art_root.is_dir() or art_root.is_symlink():
                raise ValueError(f"Run has no artifacts directory: {job.name}")
            art_resolved = art_root.resolve()
            seen_art: set[str] = set()
            for raw_art in explicit_artifacts:
                rel_art = rel_path(raw_art, "artifact")
                target = art_root / rel_art
                if target.is_symlink() or not target.is_file():
                    raise ValueError(f"Requested artifact missing or not a regular file: {raw_art!r}")
                if not path_is_relative_to(target.resolve(), art_resolved):
                    raise ValueError(f"Requested artifact escapes artifacts directory: {raw_art!r}")
                rel_job = f"artifacts/{rel_art}"
                if rel_job not in seen_art:
                    seen_art.add(rel_job)
                    job_files.append(rel_job)
        elif art_root.is_dir() and not art_root.is_symlink():
            art_resolved = art_root.resolve()
            limit_bytes = max_file_mib * 1024 * 1024
            for item in sorted(art_root.rglob("*")):
                if item.is_symlink() or not item.is_file():
                    continue
                if not path_is_relative_to(item.resolve(), art_resolved):
                    continue
                rel_art = item.relative_to(art_root).as_posix()
                rel_job = f"artifacts/{rel_art}"
                size = item.stat().st_size
                matched_pat = next((pat for pat in validated_excludes if match_pattern(rel_art, pat)), None)
                if matched_pat is not None:
                    skipped.append({"path": rel_job, "size_bytes": size, "reason": f"excluded:{matched_pat}"})
                    continue
                if limit_bytes > 0 and size > limit_bytes:
                    skipped.append({"path": rel_job, "size_bytes": size, "reason": f"exceeds_{max_file_mib}mib"})
                    continue
                job_files.append(rel_job)

    workdir_files: list[str] = []
    if extra_paths:
        wroot_raw = Path(workdir)
        check_directory_chain(wroot_raw, "Pull workspace root", trusted=False)
        wroot = wroot_raw.resolve()
        sroot = None
        if shared_dir:
            sroot_raw = Path(shared_dir)
            if sroot_raw.exists() or sroot_raw.is_symlink():
                check_directory_chain(sroot_raw, "Pull shared root", trusted=False)
                sroot = sroot_raw.resolve()
        registered_shares: dict[str, str] = {}
        marker_data = _read_workspace_marker(wroot)
        if marker_data is not None:
            registered_shares = _validated_registered_shares(marker_data.get("shared_links", {}), str(sroot) if sroot else "")

        remote_controls = [
            (remote_root / name).resolve()
            for name in ("runs", "sessions", "locks", "cache", "retired-runs", "workspace-locks", "pull-stages", "submit.lock", ROOT_MARKER)
        ] if remote_root else []
        if locks_dir is not None:
            remote_controls.append(locks_dir.resolve())

        def private_path(path: Path) -> bool:
            return any(path_is_relative_to(path, control_path) for control_path in remote_controls)

        seen_wd: set[str] = set()
        for raw_rel in extra_paths:
            rel = rel_path(raw_rel, "pull path")
            if is_hard_excluded(rel) or _is_private_remote_run_state(rel):
                raise ValueError(f"Refusing security-excluded pull path: {raw_rel!r}")
            # Check if rel enters a registered workspace share link (pinning to shared root without following arbitrary symlinks).
            matched_share = next(
                (s_rel for s_rel in registered_shares if rel == s_rel or rel.startswith(s_rel + "/")),
                None,
            )
            if matched_share is not None and sroot is not None:
                # Verify the share link itself is still the registered symlink.
                with workspace_file(wroot, matched_share) as (p_fd, leaf):
                    st_lnk = os.stat(leaf, dir_fd=p_fd, follow_symlinks=False)
                    if not stat.S_ISLNK(st_lnk.st_mode) or os.readlink(leaf, dir_fd=p_fd) != registered_shares[matched_share]:
                        raise ValueError(f"Unowned or modified shared link for pull path: {raw_rel!r}")
                sub_rel = rel[len(matched_share):].lstrip("/")
                base_target = (sroot / matched_share / sub_rel) if sub_rel else (sroot / matched_share)
                # Ensure no symlink hops under sroot.
                start_fd: int | None = None
                try:
                    with workspace_file(sroot, f"{matched_share}/{sub_rel}" if sub_rel else matched_share) as (s_fd, s_leaf):
                        st_t = os.stat(s_leaf, dir_fd=s_fd, follow_symlinks=False)
                        if stat.S_ISLNK(st_t.st_mode):
                            raise ValueError(f"Requested workspace path cannot be a symlink: {raw_rel!r}")
                        resolved = base_target.resolve()
                        if private_path(resolved) or not path_is_relative_to(resolved, sroot):
                            raise ValueError(f"Path escapes workspace shared root: {raw_rel!r}")
                        if stat.S_ISDIR(st_t.st_mode):
                            start_fd = os.open(s_leaf, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=s_fd)
                        elif stat.S_ISREG(st_t.st_mode):
                            if rel not in seen_wd:
                                seen_wd.add(rel)
                                workdir_files.append(rel)
                except FileNotFoundError as exc:
                    raise ValueError(f"Requested workspace path missing: {raw_rel!r}") from exc
                if start_fd is not None:
                    _walk_pinned_dir(
                        start_fd, rel,
                        base_dir=base_target, allowed_root=sroot,
                        private_path=private_path, seen=seen_wd, out_files=workdir_files,
                        resolve_relative_to_base=True,
                    )
            else:
                start_fd = None
                try:
                    with workspace_file(wroot, rel) as (p_fd, leaf):
                        st_t = os.stat(leaf, dir_fd=p_fd, follow_symlinks=False)
                        if stat.S_ISLNK(st_t.st_mode):
                            raise ValueError(f"Requested workspace path cannot be an arbitrary symlink: {raw_rel!r}")
                        target = wroot / rel
                        resolved = target.resolve()
                        if private_path(resolved) or not path_is_relative_to(resolved, wroot):
                            raise ValueError(f"Path escapes workspace: {raw_rel!r}")
                        if stat.S_ISDIR(st_t.st_mode):
                            start_fd = os.open(leaf, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=p_fd)
                        elif stat.S_ISREG(st_t.st_mode):
                            if rel not in seen_wd:
                                seen_wd.add(rel)
                                workdir_files.append(rel)
                except FileNotFoundError as exc:
                    raise ValueError(f"Requested workspace path missing: {raw_rel!r}") from exc
                if start_fd is not None:
                    _walk_pinned_dir(
                        start_fd, rel,
                        base_dir=wroot / rel, allowed_root=wroot,
                        private_path=private_path, seen=seen_wd, out_files=workdir_files,
                    )
    return job_files, workdir_files, skipped


def eligible_shared_pull_files(
    root: Path,
    shared_dir_raw: str,
    project_id: str,
    shared_paths: list[str],
    *,
    locks_dir: Path | None = None,
) -> tuple[Path, list[str]]:
    """Resolve and validate explicit regular files/dirs inside project shared/ without following symlinks."""
    if not project_id or not shared_dir_raw:
        raise ValueError("Pulling shared_paths requires a managed project with shared_dir")
    sroot = validate_remote_shared_dir(
        root, Path(expand_remote_path(shared_dir_raw, "shared_dir")), project_id,
    )
    if not sroot.is_dir():
        raise ValueError(f"Project shared directory does not exist on host: {sroot}")
    check_directory_chain(sroot, "Pull shared root", trusted=False)

    remote_controls = [
        (root / name).resolve()
        for name in ("runs", "sessions", "locks", "cache", "retired-runs", "workspace-locks", "pull-stages", "submit.lock", ROOT_MARKER)
    ]
    if locks_dir is not None:
        remote_controls.append(locks_dir.resolve())

    def private_path(path: Path) -> bool:
        return any(path_is_relative_to(path, control_path) for control_path in remote_controls)

    files: list[str] = []
    seen: set[str] = set()
    for raw_rel in shared_paths:
        rel = rel_path(raw_rel, "shared pull path")
        if is_hard_excluded(rel) or _is_private_remote_run_state(rel):
            raise ValueError(f"Refusing security-excluded shared pull path: {raw_rel!r}")
        try:
            with workspace_file(sroot, rel) as (p_fd, leaf):
                st_t = os.stat(leaf, dir_fd=p_fd, follow_symlinks=False)
                if stat.S_ISLNK(st_t.st_mode):
                    raise ValueError(f"Requested shared path cannot be a symlink: {raw_rel!r}")
                target = sroot / rel
                resolved = target.resolve()
                if private_path(resolved) or not path_is_relative_to(resolved, sroot):
                    raise ValueError(f"Path escapes shared root: {raw_rel!r}")
                if stat.S_ISREG(st_t.st_mode):
                    if rel not in seen:
                        seen.add(rel)
                        files.append(rel)
                    continue
                if not stat.S_ISDIR(st_t.st_mode):
                    raise ValueError(f"Requested shared path is not a regular file or directory: {raw_rel!r}")
                start_fd = os.open(leaf, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=p_fd)
        except FileNotFoundError as exc:
            raise ValueError(f"Requested shared path missing: {raw_rel!r}") from exc
        except NotADirectoryError as exc:
            raise ValueError(f"Symlink or non-directory parent in shared pull path: {raw_rel!r}") from exc

        found_under_dir = _walk_pinned_dir(
            start_fd, rel,
            base_dir=sroot / rel, allowed_root=sroot,
            private_path=private_path, seen=seen, out_files=files,
        )
        if found_under_dir == 0:
            raise ValueError(f"No pullable regular files found under shared path: {raw_rel!r}")

    return sroot, files


def dir_size_bytes(path: Path) -> int:
    total = 0
    if not path.exists():
        return 0
    for item in path.rglob("*"):
        if item.is_file() and not item.is_symlink():
            with suppress(OSError):
                total += item.stat().st_size
    return total


def prune_runs(root: Path, host_name: str, days: float, apply_del: bool, trusted_path: str, *, verbose: bool = False) -> dict:
    cutoff = time.time() - max(0.0, days) * 86400.0
    runs_dir = root / "runs"
    pruned: list[dict] = []
    skipped_unmanaged: list[dict] = []
    skipped_by_reason: dict[str, int] = {}
    reclaimed_bytes = 0

    def record_skip(path: Path, reason: str) -> None:
        skipped_unmanaged.append({"path": str(path), "reason": reason})
        skipped_by_reason[reason] = skipped_by_reason.get(reason, 0) + 1

    if private_directory(runs_dir, create=False):
        tmux_bin = shutil.which("tmux", path=trusted_path)
        live_sessions: set[str] = set()
        if tmux_bin:
            tsess_proc = subprocess.run(
                [tmux_bin, "list-sessions", "-F", "#{session_name}"],
                capture_output=True, text=True, timeout=5,
            )
            if tsess_proc.returncode == 0 and isinstance(tsess_proc.stdout, str):
                live_sessions = set(tsess_proc.stdout.splitlines())
        for child in sorted(runs_dir.iterdir()):
            try:
                original = child.lstat()
            except FileNotFoundError:
                continue
            if not stat.S_ISDIR(original.st_mode) or original.st_uid != os.geteuid():
                record_skip(child, "symlink_or_non_dir")
                continue
            mark_p = child / RUN_MARKER
            try:
                mark_info = mark_p.lstat()
                marked = (
                    stat.S_ISREG(mark_info.st_mode)
                    and mark_info.st_uid == os.geteuid()
                    and mark_info.st_nlink == 1
                    and not (mark_info.st_mode & 0o022)
                    and read_json(mark_p) == {"schema_version": SCHEMA_VERSION, "run_id": child.name}
                )
            except (ValueError, OSError):
                marked = False
            if not marked:
                record_skip(child, "unrecognized_metadata")
                continue
            req_p, st_p = child / "request.json", child / "state.json"
            if req_p.is_symlink() or st_p.is_symlink() or not (req_p.is_file() and st_p.is_file()):
                record_skip(child, "missing_metadata")
                continue
            if session_name(root, child.name) in live_sessions:
                continue
            raw_st, raw_req = {}, {}
            with suppress(ValueError, KeyError, OSError):
                loaded_st = read_json(st_p)
                if isinstance(loaded_st, dict):
                    raw_st = loaded_st
            with suppress(ValueError, KeyError, OSError):
                loaded_req = read_json(req_p)
                if isinstance(loaded_req, dict):
                    raw_req = loaded_req
            if raw_st.get("run_id") != child.name or not isinstance(raw_req.get("host"), str) or not raw_req["host"]:
                record_skip(child, "unrecognized_metadata")
                continue
            if run_process_alive(raw_st):
                continue
            mtime = original.st_mtime
            if mtime > cutoff:
                continue
            raw_status = raw_st.get("status")
            if isinstance(raw_status, str) and raw_status in TERMINAL:
                status_label = raw_status
            elif isinstance(raw_status, str) and raw_status:
                if (time.time() - mtime) < 5.0:
                    continue
                try:
                    st = state_of(child, root, trusted_path, include_blockers=False)
                    status_label = st["status"]
                    if not isinstance(status_label, str) or status_label not in TERMINAL:
                        continue
                except (ValueError, KeyError, TypeError, OSError):
                    record_skip(child, "unconfirmed_state")
                    continue
            else:
                record_skip(child, "unrecognized_metadata")
                continue
            sz = dir_size_bytes(child)
            if apply_del:
                retired = root / "retired-runs"
                with open_lock(root / "submit.lock") as lock:
                    try:
                        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                        fresh = child.lstat()
                    except (BlockingIOError, FileNotFoundError):
                        record_skip(child, "busy_or_missing")
                        continue
                    if (fresh.st_dev, fresh.st_ino, fresh.st_ctime_ns) != (
                        original.st_dev, original.st_ino, original.st_ctime_ns,
                    ):
                        record_skip(child, "changed_during_prune")
                        continue
                    if raw_st.get("status") not in TERMINAL:
                        try:
                            if state_of(child, root, trusted_path, include_blockers=False)["status"] not in TERMINAL:
                                continue
                        except (ValueError, KeyError, OSError):
                            continue
                    try:
                        jlock_ctx = open_lock(child / "launch.lock")
                    except (ValueError, OSError):
                        record_skip(child, "busy_or_missing")
                        continue
                    with jlock_ctx as jlock:
                        try:
                            fcntl.flock(jlock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                        except (BlockingIOError, FileNotFoundError, OSError):
                            record_skip(child, "busy_or_missing")
                            continue
                        private_directory(retired)
                        removed = retired / uuid4().hex
                        child.rename(removed)
                shutil.rmtree(removed)
            pruned.append({"run_id": child.name, "status": status_label, "bytes": sz})
            reclaimed_bytes += sz

    if apply_del:
        retired_root = root / "retired-runs"
        if private_directory(retired_root, create=False):
            stale_cutoff = time.time() - 3600.0
            for item in list(retired_root.iterdir()):
                if not re.fullmatch(r"[0-9a-f]{32}", item.name):
                    continue
                try:
                    st_r = item.lstat()
                    if (
                        stat.S_ISDIR(st_r.st_mode)
                        and st_r.st_uid == os.geteuid()
                        and st_r.st_mtime < stale_cutoff
                    ):
                        reclaimed_bytes += dir_size_bytes(item)
                        shutil.rmtree(item)
                except OSError:
                    continue

    workspaces = []
    proj_dir = root / "projects"
    if proj_dir.is_dir():
        for ws in sorted(proj_dir.glob("*/workspaces/*")):
            if ws.is_dir() and not ws.is_symlink():
                workspaces.append({"path": str(ws)})

    sample_limit = len(skipped_unmanaged) if verbose else 20
    return {
        "host": host_name,
        "days": days,
        "applied": apply_del,
        "runs_count": len(pruned),
        "reclaimed_bytes": reclaimed_bytes,
        "runs": pruned,
        "skipped_unmanaged_count": len(skipped_unmanaged),
        "skipped_by_reason": skipped_by_reason,
        "skipped_unmanaged": skipped_unmanaged[:sample_limit],
        "skipped_unmanaged_truncated": len(skipped_unmanaged) > sample_limit,
        "workspaces": workspaces,
    }


def _stage_pinned_regular_file(src_root: Path, rel: str, dst_root: Path, *, max_bytes: int = 0) -> None:
    """Copy a verified regular file using O_NOFOLLOW descriptor traversal into a private pull stage.
    If max_bytes > 0, enforce the byte cap directly on the pinned file descriptor (preventing post-stat growth).
    """
    with workspace_file(src_root, rel) as (parent_fd, leaf):
        fd = os.open(leaf, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=parent_fd)
        try:
            info = os.fstat(fd)
            if not stat.S_ISREG(info.st_mode):
                raise ValueError(f"Pull path changed to non-regular file: {rel!r}")
            if max_bytes > 0 and info.st_size > max_bytes:
                raise ValueError(f"Artifact {rel!r} grew beyond max_file_mib cap ({max_bytes} bytes)")
            dst = dst_root / rel
            dst.parent.mkdir(parents=True, exist_ok=True)
            out_fd = os.open(dst, os.O_WRONLY | os.O_CREAT | os.O_TRUNC | os.O_NOFOLLOW, 0o600)
            try:
                copied = 0
                use_cfr = hasattr(os, "copy_file_range")
                while True:
                    chunk_cap = min(16 * 1024 * 1024, max_bytes - copied + 1) if max_bytes > 0 else 16 * 1024 * 1024
                    if use_cfr:
                        try:
                            n = os.copy_file_range(fd, out_fd, chunk_cap)
                        except OSError as exc:
                            if exc.errno in (errno.EXDEV, errno.EINVAL, errno.ENOSYS, errno.EOPNOTSUPP, errno.EPERM):
                                use_cfr = False
                                continue
                            raise
                        if n == 0:
                            break
                        copied += n
                        if max_bytes > 0 and copied > max_bytes:
                            raise ValueError(f"Artifact {rel!r} exceeded max_file_mib cap during staging")
                        continue
                    data = os.read(fd, min(1024 * 1024, chunk_cap))
                    if not data:
                        break
                    copied += len(data)
                    if max_bytes > 0 and copied > max_bytes:
                        raise ValueError(f"Artifact {rel!r} exceeded max_file_mib cap during staging")
                    view = memoryview(data)
                    while view:
                        written = os.write(out_fd, view)
                        view = view[written:]
            finally:
                os.close(out_fd)
            with suppress(OSError):
                os.chmod(dst, stat.S_IMODE(info.st_mode))
                os.utime(dst, ns=(info.st_atime_ns, info.st_mtime_ns))
        finally:
            os.close(fd)


def _is_owned_stage_dir(child: Path, *, prefix: str, marker_name: str, key: str) -> bool:
    if not child.name.startswith(prefix):
        return False
    try:
        st = child.lstat()
        if not stat.S_ISDIR(st.st_mode) or st.st_uid != os.geteuid():
            return False
        mp = child / marker_name
        mst = mp.lstat()
        if not stat.S_ISREG(mst.st_mode) or mst.st_uid != os.geteuid() or mst.st_mode & 0o022 or mst.st_nlink != 1:
            return False
        return read_json(mp) == {"schema_version": SCHEMA_VERSION, key: child.name}
    except (ValueError, OSError):
        return False


def _cleanup_stale_stages(stage_root: Path, *, prefix: str, marker_name: str, key: str, max_age_sec: float = 3600.0) -> None:
    if not stage_root.is_dir() or stage_root.is_symlink():
        return
    cutoff = time.time() - max_age_sec
    for child in list(stage_root.iterdir()):
        if not _is_owned_stage_dir(child, prefix=prefix, marker_name=marker_name, key=key):
            continue
        with suppress(OSError):
            if child.lstat().st_mtime < cutoff:
                shutil.rmtree(child)


def _is_owned_pull_stage(child: Path) -> bool:
    return _is_owned_stage_dir(child, prefix="stage-", marker_name=PULL_STAGE_MARKER, key="stage_id")


def _cleanup_stale_pull_stages(root: Path, max_age_sec: float = 3600.0) -> None:
    _cleanup_stale_stages(
        root / "pull-stages", prefix="stage-", marker_name=PULL_STAGE_MARKER, key="stage_id", max_age_sec=max_age_sec,
    )


def _create_pull_stage(
    root: Path,
    job: Path | None,
    wroot: Path,
    sroot: Path | None,
    job_files: list[str],
    ws_regular_files: list[str],
    shared_files: list[str],
    *,
    direct_shared_files: list[str] = (),
    artifact_max_bytes: int = 0,
    explicit_artifacts: bool = False,
) -> tuple[str, list[str]]:
    """Stage all validated regular files from pinned descriptors into a private 0700 stage dir."""
    stage_root = root / "pull-stages"
    private_directory(stage_root)
    _cleanup_stale_pull_stages(root)
    stage_dir = Path(tempfile.mkdtemp(prefix="stage-", dir=stage_root))
    staged_rels: list[str] = []
    try:
        os.chmod(stage_dir, 0o700)
        write_json(stage_dir / PULL_STAGE_MARKER, {"schema_version": SCHEMA_VERSION, "stage_id": stage_dir.name})
        if job_files:
            if job is None:
                raise ValueError("Missing job directory for staged job files")
            for rel in job_files:
                cap = artifact_max_bytes if (rel.startswith("artifacts/") and not explicit_artifacts) else 0
                _stage_pinned_regular_file(job, rel, stage_dir, max_bytes=cap)
                staged_rels.append(rel)
        ws_dst = stage_dir / "workspace"
        for rel in ws_regular_files:
            _stage_pinned_regular_file(wroot, rel, ws_dst)
            staged_rels.append(f"workspace/{rel}")
        if shared_files:
            if sroot is None:
                raise ValueError("Missing shared_dir for staged shared pull")
            for rel in shared_files:
                _stage_pinned_regular_file(sroot, rel, ws_dst)
                staged_rels.append(f"workspace/{rel}")
        if direct_shared_files:
            if sroot is None:
                raise ValueError("Missing shared_dir for staged shared pull")
            sh_dst = stage_dir / "shared"
            for rel in direct_shared_files:
                _stage_pinned_regular_file(sroot, rel, sh_dst)
                staged_rels.append(f"shared/{rel}")
    except BaseException:
        shutil.rmtree(stage_dir, ignore_errors=True)
        raise
    return stage_dir.name, staged_rels


def _remove_pull_stage(root: Path, stage_id: str) -> dict:
    if not isinstance(stage_id, str) or not re.fullmatch(r"stage-[A-Za-z0-9_.-]+", stage_id):
        raise ValueError(f"Invalid pull stage_id: {stage_id!r}")
    stage_root = root / "pull-stages"
    if not private_directory(stage_root, create=False):
        return {"cleaned": False}
    target = stage_root / stage_id
    if not _is_owned_pull_stage(target):
        return {"cleaned": False}
    shutil.rmtree(target)
    return {"cleaned": True}


def pull_run_files_worker(root: Path, payload: dict, trusted_path: str, locks_dir: Path | None) -> dict:
    """Stage eligible job/workspace/shared files for a terminal run pull."""
    job = root / "runs" / identifier(payload["run_id"], "run_id")
    pre_state = state_of(job, root, trusted_path, include_blockers=False)
    if pre_state["status"] not in TERMINAL:
        raise ValueError(f"Run {job.name} is still {pre_state['status']}; wait or cancel before pulling")
    with open_lock(job / "launch.lock") as jlock:
        fcntl.flock(jlock, fcntl.LOCK_SH)
        state = state_of(job, root, trusted_path, include_blockers=False)
        if state["status"] not in TERMINAL:
            raise ValueError(f"Run {job.name} is still {state['status']}; wait or cancel before pulling")
        req = read_json(job / "request.json")
        pull_policy = req.get("pull_policy") or {}
        eff_max_mib = payload["max_file_mib"] if payload.get("max_file_mib") is not None else pull_policy.get("max_file_mib", 10)
        eff_excludes = list(pull_policy.get("exclude", []))
        raw_shared_paths = list(payload.get("shared_paths") or ())
        job_files, workdir_files, skipped = eligible_pull_files(
            job, state["workdir"],
            shared_dir=state.get("shared_dir", ""),
            max_file_mib=eff_max_mib,
            exclude_patterns=eff_excludes,
            explicit_artifacts=list(payload.get("artifacts") or ()),
            extra_paths=list(payload.get("paths") or ()),
            has_shared_paths=bool(raw_shared_paths),
            paths_only=bool(payload.get("paths_only", False)),
            remote_root=root,
            locks_dir=locks_dir,
        )
        direct_shared_files = (
            eligible_shared_pull_files(
                root, state.get("shared_dir", ""), req.get("project_id", ""), raw_shared_paths, locks_dir=locks_dir,
            )[1]
            if raw_shared_paths else []
        )
        # Split workdir_files into pinned regular workspace files vs registered shared-dir files
        # so rsync NEVER needs -k (--copy-dirlinks) and cannot follow replacement symlinks!
        ws_regular_files: list[str] = []
        shared_files: list[str] = []
        wroot = Path(state["workdir"])
        sroot_str = state.get("shared_dir", "")
        marker_data = _read_workspace_marker(wroot) if wroot.is_dir() else None
        reg_shares = _validated_registered_shares(marker_data.get("shared_links", {}), sroot_str) if marker_data else {}
        for wf in workdir_files:
            if any(wf == s or wf.startswith(s + "/") for s in reg_shares):
                shared_files.append(wf)
            else:
                ws_regular_files.append(wf)
        # Probe remote rsync BEFORE creating pull stage so a failing probe never orphans a stage.
        rsync_info = remote_rsync_info(trusted_path)
        explicit_arts = list(payload.get("artifacts") or ())
        stage_id, staged_files = _create_pull_stage(
            root, job, wroot, Path(sroot_str) if sroot_str else None,
            job_files, ws_regular_files, shared_files,
            direct_shared_files=direct_shared_files,
            artifact_max_bytes=eff_max_mib * 1024 * 1024 if eff_max_mib > 0 else 0,
            explicit_artifacts=bool(explicit_arts),
        )
        out = {
            "status": state["status"],
            "root": str(root),
            "stage_id": stage_id,
            "stage_dir": str(root / "pull-stages" / stage_id),
            "staged_files": staged_files,
            "job_files": job_files,
            "workdir_files": workdir_files,
            "workdir": state["workdir"],
            "skipped_artifacts": skipped,
            "rsync": rsync_info,
        }
        if direct_shared_files:
            out["shared_files"] = direct_shared_files
        return out
