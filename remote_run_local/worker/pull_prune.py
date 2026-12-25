"""Type-neutral pinned pull staging (workspace/shared/run), stage cleanup, and run pruning."""
from __future__ import annotations

from contextlib import suppress
import errno
import fcntl
import math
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
    check_directory_chain,
    expand_remote_path,
    identifier,
    is_hard_excluded,
    MARKER_VERSION,
    match_pattern,
    open_lock,
    path_is_relative_to,
    private_directory,
    PULL_STAGE_MARKER,
    read_json,
    rel_path,
    remote_rsync_info,
    ROOT_MARKER,
    RUN_MARKER,
    run_process_alive,
    session_name,
    TERMINAL,
    validate_pattern,
    workspace_file,
    write_json,
)
from remote_run_local.worker.runs import state_of
from remote_run_local.worker.workspace import (
    _read_workspace_marker,
    _validated_registered_shares,
    is_control_state_rel,
    validate_remote_shared_dir,
    validate_remote_workdir,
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
    """FD-safe O_NOFOLLOW walk of a pinned directory with consistent sensitive-file filtering."""
    found = 0
    stack_dirs: list[tuple[int, str]] = [(start_fd, rel_prefix)]
    try:
        while stack_dirs:
            cur_fd, cur_rel = stack_dirs.pop()
            sub_dirs: list[tuple[int, str]] = []
            try:
                for name in sorted(os.listdir(cur_fd)):
                    child_rel = f"{cur_rel}/{name}" if cur_rel else name
                    if is_hard_excluded(child_rel) or is_control_state_rel(child_rel):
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


def _control_paths_for_root(root: Path | None) -> list[Path]:
    if not root:
        return []
    return [
        (root / name).resolve()
        for name in ("runs", "locks", "retired-runs", "workspace-locks", "pull-stages", "submit.lock", "tmp", ROOT_MARKER)
    ]


def _collect_pinned_tree(
    base_root: Path,
    raw_paths: list[str],
    *,
    remote_root: Path | None,
    shared_root: Path | None = None,
    registered_shares: dict[str, str] | None = None,
    require_non_empty_dir: bool = False,
) -> list[tuple[str, str]]:
    """Collect [(source_kind, rel_path)] without following untrusted symlinks.

    source_kind is 'base' (under base_root) or 'shared' (under shared_root, following registered mount only).
    """
    base_res = base_root.resolve()
    sroot_res = shared_root.resolve() if shared_root is not None else None
    reg = registered_shares or {}
    controls = _control_paths_for_root(remote_root)

    def private_path(path: Path) -> bool:
        return any(path_is_relative_to(path, cp) for cp in controls)

    results: list[tuple[str, str]] = []
    seen: set[str] = set()

    for raw_rel in raw_paths:
        rel = rel_path(raw_rel, "pull path")
        if is_hard_excluded(rel) or is_control_state_rel(rel):
            raise ValueError(f"Refusing security-excluded pull path: {raw_rel!r}")

        matched_share = next(
            (s_rel for s_rel in reg if rel == s_rel or rel.startswith(s_rel + "/")),
            None,
        )
        if matched_share is not None and sroot_res is not None:
            with workspace_file(base_res, matched_share) as (p_fd, leaf):
                st_lnk = os.stat(leaf, dir_fd=p_fd, follow_symlinks=False)
                if not stat.S_ISLNK(st_lnk.st_mode) or os.readlink(leaf, dir_fd=p_fd) != reg[matched_share]:
                    raise ValueError(f"Unowned or modified shared link for pull path: {raw_rel!r}")
            sub_rel = rel[len(matched_share):].lstrip("/")
            share_rel = f"{matched_share}/{sub_rel}" if sub_rel else matched_share
            target_root = sroot_res
            target_rel = share_rel
            source_kind = "shared"
            base_dir = (sroot_res / matched_share / sub_rel) if sub_rel else (sroot_res / matched_share)
            resolve_rel = True
        else:
            target_root = base_res
            target_rel = rel
            source_kind = "base"
            base_dir = base_res / rel
            resolve_rel = False

        collected: list[str] = []
        seen_local: set[str] = set()
        start_fd: int | None = None
        try:
            with workspace_file(target_root, target_rel) as (p_fd, leaf):
                st_t = os.stat(leaf, dir_fd=p_fd, follow_symlinks=False)
                if stat.S_ISLNK(st_t.st_mode):
                    raise ValueError(f"Requested pull path cannot be a symlink: {raw_rel!r}")
                resolved = (target_root / target_rel).resolve()
                if private_path(resolved) or not path_is_relative_to(resolved, target_root):
                    raise ValueError(f"Path escapes allowed root: {raw_rel!r}")
                if stat.S_ISDIR(st_t.st_mode):
                    start_fd = os.open(leaf, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=p_fd)
                elif stat.S_ISREG(st_t.st_mode):
                    if rel not in seen:
                        seen.add(rel)
                        results.append((source_kind, rel))
                    continue
                else:
                    raise ValueError(f"Requested path is not a regular file or directory: {raw_rel!r}")
        except FileNotFoundError as exc:
            raise ValueError(f"Requested pull path missing: {raw_rel!r}") from exc
        except NotADirectoryError as exc:
            raise ValueError(f"Symlink or non-directory parent in pull path: {raw_rel!r}") from exc

        found = _walk_pinned_dir(
            start_fd,
            rel,
            base_dir=base_dir,
            allowed_root=target_root,
            private_path=private_path,
            seen=seen_local,
            out_files=collected,
            resolve_relative_to_base=resolve_rel,
        )
        if require_non_empty_dir and found == 0:
            raise ValueError(f"No pullable regular files found under path: {raw_rel!r}")
        for item_rel in collected:
            if item_rel not in seen:
                seen.add(item_rel)
                results.append((source_kind, item_rel))
    return results


def _stage_pinned_regular_file(src_root: Path, rel: str, dst_root: Path, *, max_bytes: int = 0) -> None:
    with workspace_file(src_root, rel) as (parent_fd, leaf):
        fd = os.open(leaf, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=parent_fd)
        try:
            info = os.fstat(fd)
            if not stat.S_ISREG(info.st_mode):
                raise ValueError(f"Pull path changed to non-regular file: {rel!r}")
            if max_bytes > 0 and info.st_size > max_bytes:
                raise ValueError(f"File {rel!r} exceeded max_file_mib cap ({max_bytes} bytes)")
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
                            raise ValueError(f"File {rel!r} exceeded max_file_mib cap during staging")
                        continue
                    data = os.read(fd, min(1024 * 1024, chunk_cap))
                    if not data:
                        break
                    copied += len(data)
                    if max_bytes > 0 and copied > max_bytes:
                        raise ValueError(f"File {rel!r} exceeded max_file_mib cap during staging")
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


def _is_owned_pull_stage(child: Path) -> bool:
    if not child.name.startswith("stage-"):
        return False
    try:
        st = child.lstat()
        if not stat.S_ISDIR(st.st_mode) or st.st_uid != os.geteuid():
            return False
        mp = child / PULL_STAGE_MARKER
        mst = mp.lstat()
        if not stat.S_ISREG(mst.st_mode) or mst.st_uid != os.geteuid() or (mst.st_mode & 0o022) or mst.st_nlink != 1:
            return False
        return read_json(mp) == {"schema_version": MARKER_VERSION, "stage_id": child.name}
    except (ValueError, OSError):
        return False


def _cleanup_stale_pull_stages(root: Path, max_age_sec: float = 3600.0) -> None:
    stage_root = root / "pull-stages"
    if not stage_root.is_dir() or stage_root.is_symlink():
        return
    cutoff = time.time() - max_age_sec
    for child in list(stage_root.iterdir()):
        if not _is_owned_pull_stage(child):
            continue
        with suppress(OSError):
            if child.lstat().st_mtime < cutoff:
                shutil.rmtree(child)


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


def _match_pull_exclude(rel: str, rel_sub: str, validated_excludes: list[str]) -> str | None:
    if not validated_excludes:
        return None
    name = rel.rsplit("/", 1)[-1]
    for pat in validated_excludes:
        if match_pattern(rel, pat) or (rel_sub and match_pattern(rel_sub, pat)):
            return pat
        if "/" not in pat and match_pattern(name, pat):
            return pat
    return None


def _filter_pull_items(
    items: list[tuple[str, str]],
    raw_paths: list[str],
    validated_excludes: list[str],
) -> tuple[list[tuple[str, str]], list[str]]:
    if not validated_excludes:
        return items, []
    norm_roots = [rel_path(p, "pull path") for p in raw_paths]
    kept: list[tuple[str, str]] = []
    skipped: list[str] = []
    for src_kind, rel in items:
        rel_sub = ""
        for root_p in norm_roots:
            if rel.startswith(root_p + "/"):
                rel_sub = rel[len(root_p) + 1:]
                break
        if _match_pull_exclude(rel, rel_sub, validated_excludes) is not None:
            skipped.append(rel)
        else:
            kept.append((src_kind, rel))
    return kept, skipped


def _collect_run_job_files(
    job: Path,
    *,
    max_file_mib: int,
    exclude_patterns: list[str],
) -> tuple[list[str], list[dict]]:
    job_files: list[str] = []
    for n in ("state.json", "run.log"):
        p = job / n
        try:
            st = p.lstat()
        except FileNotFoundError:
            continue
        if stat.S_ISLNK(st.st_mode) or not stat.S_ISREG(st.st_mode):
            continue
        if n == "run.log" and (st.st_mode & 0o002):
            raise ValueError(f"Refusing world-writable run log: {p}")
        job_files.append(n)
    skipped: list[dict] = []
    art_root = job / "artifacts"
    validated_excludes = [validate_pattern(p, "pull.exclude") for p in exclude_patterns]
    if art_root.is_dir() and not art_root.is_symlink():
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
            matched_pat = _match_pull_exclude(rel_art, "", validated_excludes)
            if matched_pat is not None:
                skipped.append({"path": rel_job, "size_bytes": size, "reason": f"excluded:{matched_pat}"})
                continue
            if limit_bytes > 0 and size > limit_bytes:
                skipped.append({"path": rel_job, "size_bytes": size, "reason": f"exceeds_{max_file_mib}mib"})
                continue
            job_files.append(rel_job)
    return job_files, skipped


def pull_stage_worker(root: Path, payload: dict, trusted_path: str) -> dict:
    """Unified O_NOFOLLOW pull staging across 'workspace', 'shared', and 'run' modes."""
    mode = payload.get("mode", "workspace")
    if mode not in ("workspace", "shared", "run"):
        raise ValueError(f"Unsupported pull mode: {mode!r}")

    max_mib = int(payload.get("max_file_mib") or 0)
    if max_mib < 0:
        raise ValueError("max_file_mib must be a non-negative integer")
    max_bytes = max_mib * 1024 * 1024
    validated_excludes = [validate_pattern(p, "pull.exclude") for p in (payload.get("exclude") or ())]

    stage_root = root / "pull-stages"
    private_directory(stage_root)
    _cleanup_stale_pull_stages(root)

    if mode == "shared":
        ws_info = payload.get("workspace") or {}
        project_id = ws_info.get("project_id", "")
        sdir_raw = ws_info.get("shared_dir", "")
        if not project_id or not sdir_raw:
            raise ValueError("Pulling shared files requires a project repository")
        sroot = validate_remote_shared_dir(root, Path(expand_remote_path(sdir_raw, "shared_dir")), project_id)
        if not sroot.is_dir():
            raise ValueError(f"Project shared directory does not exist on host: {sroot}")
        check_directory_chain(sroot, "Pull shared root", trusted=False)
        raw_paths = list(payload.get("paths") or ())
        if not raw_paths:
            raise ValueError("Shared pull requires at least one relative path")
        items = _collect_pinned_tree(sroot, raw_paths, remote_root=root, require_non_empty_dir=True)
        items, skipped_excluded = _filter_pull_items(items, raw_paths, validated_excludes)
        rsync_info = remote_rsync_info(trusted_path)
        stage_dir = Path(tempfile.mkdtemp(prefix="stage-", dir=stage_root))
        staged: list[str] = []
        try:
            os.chmod(stage_dir, 0o700)
            write_json(stage_dir / PULL_STAGE_MARKER, {"schema_version": MARKER_VERSION, "stage_id": stage_dir.name})
            for _, rel in items:
                _stage_pinned_regular_file(sroot, rel, stage_dir, max_bytes=max_bytes)
                staged.append(rel)
        except BaseException:
            shutil.rmtree(stage_dir, ignore_errors=True)
            raise
        out_shared: dict = {
            "mode": "shared",
            "host": payload.get("host", {}).get("name", ""),
            "stage_id": stage_dir.name,
            "stage_dir": str(stage_dir),
            "staged_files": staged,
            "rsync": rsync_info,
        }
        if skipped_excluded:
            out_shared["skipped_excluded"] = skipped_excluded
        return out_shared

    if mode == "workspace":
        ws_info = payload.get("workspace") or {}
        wdir_raw = ws_info.get("workdir", "")
        if not wdir_raw:
            raise ValueError("Workspace pull requires a workdir")
        wroot = Path(expand_remote_path(wdir_raw, "workdir"))
        validate_remote_workdir(root, wroot)
        if not wroot.is_dir():
            raise ValueError(f"Remote workspace does not exist on host: {wroot}")
        check_directory_chain(wroot, "Pull workspace root", trusted=False)
        sdir_raw = ws_info.get("shared_dir", "")
        sroot: Path | None = None
        if sdir_raw and ws_info.get("project_id"):
            cand = validate_remote_shared_dir(
                root, Path(expand_remote_path(sdir_raw, "shared_dir")), ws_info["project_id"],
            )
            if cand.exists() or cand.is_symlink():
                check_directory_chain(cand, "Pull shared root", trusted=False)
                sroot = cand
        marker_data = _read_workspace_marker(wroot)
        reg_shares = _validated_registered_shares(marker_data.get("shared_links", {}), str(sroot) if sroot else "") if marker_data else {}
        raw_paths = list(payload.get("paths") or ())
        if not raw_paths:
            raise ValueError("Workspace pull requires at least one relative path")
        items = _collect_pinned_tree(
            wroot, raw_paths, remote_root=root, shared_root=sroot, registered_shares=reg_shares,
        )
        items, skipped_excluded = _filter_pull_items(items, raw_paths, validated_excludes)
        rsync_info = remote_rsync_info(trusted_path)
        stage_dir = Path(tempfile.mkdtemp(prefix="stage-", dir=stage_root))
        staged = []
        try:
            os.chmod(stage_dir, 0o700)
            write_json(stage_dir / PULL_STAGE_MARKER, {"schema_version": MARKER_VERSION, "stage_id": stage_dir.name})
            for src_kind, rel in items:
                if src_kind == "shared" and sroot is not None:
                    matched = next(s for s in reg_shares if rel == s or rel.startswith(s + "/"))
                    sub = rel[len(matched):].lstrip("/")
                    s_rel = f"{matched}/{sub}" if sub else matched
                    _stage_pinned_regular_file(sroot, s_rel, stage_dir, max_bytes=max_bytes)
                    staged.append(s_rel if s_rel == rel else rel)
                else:
                    _stage_pinned_regular_file(wroot, rel, stage_dir, max_bytes=max_bytes)
                    staged.append(rel)
        except BaseException:
            shutil.rmtree(stage_dir, ignore_errors=True)
            raise
        out_ws: dict = {
            "mode": "workspace",
            "workdir": str(wroot),
            "stage_id": stage_dir.name,
            "stage_dir": str(stage_dir),
            "staged_files": staged,
            "rsync": rsync_info,
        }
        if skipped_excluded:
            out_ws["skipped_excluded"] = skipped_excluded
        return out_ws

    # mode == "run"
    job = root / "runs" / identifier(payload["run_id"], "run_id")
    pre_state = state_of(job, root, trusted_path, include_blockers=False)
    if pre_state["status"] not in TERMINAL:
        raise ValueError(f"Run {job.name} is still {pre_state['status']}; wait or cancel before pulling")
    with open_lock(job / "launch.lock") as jlock:
        fcntl.flock(jlock, fcntl.LOCK_SH)
        state = state_of(job, root, trusted_path, include_blockers=False)
        if state["status"] not in TERMINAL:
            raise ValueError(f"Run {job.name} is still {state['status']}; wait or cancel before pulling")
        job_files, skipped = _collect_run_job_files(
            job, max_file_mib=max_mib, exclude_patterns=list(payload.get("exclude") or ()),
        )
        rsync_info = remote_rsync_info(trusted_path)
        stage_dir = Path(tempfile.mkdtemp(prefix="stage-", dir=stage_root))
        staged = []
        try:
            os.chmod(stage_dir, 0o700)
            write_json(stage_dir / PULL_STAGE_MARKER, {"schema_version": MARKER_VERSION, "stage_id": stage_dir.name})
            for rel in job_files:
                cap = max_bytes if rel.startswith("artifacts/") else 0
                _stage_pinned_regular_file(job, rel, stage_dir, max_bytes=cap)
                staged.append(rel)
        except BaseException:
            shutil.rmtree(stage_dir, ignore_errors=True)
            raise
        return {
            "mode": "run",
            "run_id": job.name,
            "status": state["status"],
            "stage_id": stage_dir.name,
            "stage_dir": str(stage_dir),
            "staged_files": staged,
            "job_files": job_files,
            "workdir": state["workdir"],
            "skipped_artifacts": skipped,
            "rsync": rsync_info,
        }


def _dir_size_bytes(path: Path) -> int:
    total = 0
    if not path.exists():
        return 0
    for item in path.rglob("*"):
        if item.is_file() and not item.is_symlink():
            with suppress(OSError):
                total += item.stat().st_size
    return total


def prune_runs(root: Path, host_name: str, days: float, apply_del: bool, trusted_path: str, *, verbose: bool = False) -> dict:
    if isinstance(days, bool) or not isinstance(days, (int, float)) or not math.isfinite(days) or days < 0:
        raise ValueError(f"days must be a finite non-negative number, got {days!r}")
    cutoff = time.time() - float(days) * 86400.0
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
            proc = subprocess.run([tmux_bin, "list-sessions", "-F", "#{session_name}"], capture_output=True, text=True, timeout=5)
            if proc.returncode == 0 and isinstance(proc.stdout, str):
                live_sessions = set(proc.stdout.splitlines())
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
                    and read_json(mark_p) == {"schema_version": MARKER_VERSION, "run_id": child.name}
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
            sz = _dir_size_bytes(child)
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
                with suppress(OSError):
                    st_r = item.lstat()
                    if stat.S_ISDIR(st_r.st_mode) and st_r.st_uid == os.geteuid() and st_r.st_mtime < stale_cutoff:
                        reclaimed_bytes += _dir_size_bytes(item)
                        shutil.rmtree(item)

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
