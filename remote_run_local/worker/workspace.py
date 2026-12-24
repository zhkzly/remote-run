"""Remote workspace ownership markers, synced manifest reconciliation, and push preparation."""
from __future__ import annotations

from contextlib import suppress
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import stat

from remote_run_local.core import (
    _valid_sha256,
    check_directory_chain,
    CONTROL_ROOT_FILES,
    expand_remote_path,
    file_snapshot,
    file_version,
    identifier,
    is_hard_excluded,
    MARKER_VERSION,
    now,
    path_is_relative_to,
    private_directory,
    read_json,
    rel_path,
    remote_rsync_info,
    ROOT_MARKER,
    SYNCED_MANIFEST,
    WORKSPACE_MARKER,
    workspace_file,
    write_json,
)

_FORBIDDEN_WORKDIR_ROOTS = (
    Path("/etc"), Path("/proc"), Path("/sys"), Path("/dev"),
    Path("/run"), Path("/boot"), Path("/root"), Path("/var/run"),
    Path("/usr"), Path("/bin"), Path("/sbin"), Path("/lib"), Path("/lib64"),
)
_ROOT_CONTROL_NAMES = (
    "runs", "locks", "pull-stages", "retired-runs", "workspace-locks",
    "submit.lock", "tmp", ".remote-run-root.json",
)


def ensure_root_owned(root: Path, *, dry_run: bool = False) -> None:
    """Verify (or create) an owned 0700 remote-run state root with ROOT_MARKER."""
    if root.exists() or root.is_symlink():
        st = root.lstat()
        if stat.S_ISLNK(st.st_mode) or not stat.S_ISDIR(st.st_mode):
            raise ValueError(f"Remote root exists and is not a directory: {root}")
        if st.st_uid != os.geteuid():
            raise ValueError(f"Remote root {root} is owned by uid {st.st_uid}, expected {os.geteuid()}")
        if st.st_mode & 0o022:
            raise ValueError(f"Remote root {root} has group/world write bits")
        check_directory_chain(root, "Remote root", trusted=not dry_run)
        marker = root / ROOT_MARKER
        if marker.exists() or marker.is_symlink():
            mst = marker.lstat()
            if stat.S_ISLNK(mst.st_mode) or not stat.S_ISREG(mst.st_mode) or mst.st_uid != os.geteuid():
                raise ValueError(f"Unsafe root marker: {marker}")
            data = read_json(marker)
            if not isinstance(data, dict) or data.get("schema_version") != MARKER_VERSION:
                raise ValueError(f"Unsupported or corrupt root marker schema at {root}")
            return
        if any(root.iterdir()):
            raise ValueError(f"Refusing to adopt non-empty remote root without {ROOT_MARKER}: {root}")
        if not dry_run:
            write_json(marker, {"schema_version": MARKER_VERSION, "created_at": now()})
        return
    if not dry_run:
        private_directory(root)
        check_directory_chain(root, "Remote root", trusted=True)
        write_json(root / ROOT_MARKER, {"schema_version": MARKER_VERSION, "created_at": now()})


def is_control_state_rel(rel: str) -> bool:
    """True if relative path targets any internal remote-run marker or local override file."""
    clean = rel.strip("/")
    if not clean:
        return False
    for part in PurePosixPath(clean).parts:
        if part == ".remote-run.local.toml" or part.startswith(".remote-run-"):
            return True
    return clean in CONTROL_ROOT_FILES


def validate_remote_workdir(root: Path, wdir: Path) -> None:
    root_abs = Path(os.path.abspath(root))
    home_abs = Path(os.path.abspath(Path.home()))
    w_abs = Path(os.path.abspath(wdir))
    if w_abs == Path("/") or path_is_relative_to(home_abs, w_abs) or w_abs == home_abs or w_abs == root_abs:
        raise ValueError(f"Refusing unsafe remote workdir {wdir}: cannot be '/', '$HOME', ancestor, or root")
    for sys_root in _FORBIDDEN_WORKDIR_ROOTS:
        if w_abs == sys_root or path_is_relative_to(w_abs, sys_root):
            raise ValueError(f"Refusing system directory as remote workdir: {wdir}")
    for cname in _ROOT_CONTROL_NAMES:
        cpath = root_abs / cname
        if w_abs == cpath or path_is_relative_to(w_abs, cpath):
            raise ValueError(f"Refusing internal remote-run control directory as workdir: {wdir}")
    proj_root = root_abs / "projects"
    if path_is_relative_to(w_abs, proj_root):
        rel = w_abs.relative_to(proj_root).parts
        if len(rel) < 2 or rel[1] not in ("workspaces", "shared"):
            raise ValueError(f"Unsafe workspace layout under projects root: {wdir}")


def validate_remote_shared_dir(root: Path, sdir: Path, project_id: str) -> Path:
    pid = identifier(project_id, "project_id")
    expected = Path(os.path.abspath(root / "projects" / pid / "shared"))
    actual = Path(os.path.abspath(sdir))
    if actual != expected:
        raise ValueError(f"Unsafe shared_dir {sdir}: expected {expected}")
    check_directory_chain(actual, "Project shared directory", trusted=True)
    return actual


def _read_owned_json(path: Path, label: str) -> dict | None:
    """Atomically read JSON metadata via O_NOFOLLOW fd after verifying regular file, owner, mode, nlink."""
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except FileNotFoundError:
        return None
    except OSError as exc:
        raise ValueError(f"Unsafe {label}: {path}") from exc
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode) or st.st_uid != os.geteuid() or (st.st_mode & 0o022) or st.st_nlink != 1:
            raise ValueError(f"Unsafe {label}: {path}")
        with os.fdopen(fd, "r", encoding="utf-8") as fh:
            fd = -1
            data = json.load(fh)
    except ValueError:
        raise
    except Exception as exc:
        raise ValueError(f"Corrupt {label}: {path}") from exc
    finally:
        if fd >= 0:
            with suppress(OSError):
                os.close(fd)
    if not isinstance(data, dict):
        raise ValueError(f"Corrupt {label}: {path}")
    return data


def _read_workspace_marker(wdir: Path) -> dict | None:
    marker = wdir / WORKSPACE_MARKER
    data = _read_owned_json(marker, "workspace marker")
    if data is None:
        return None
    ver = data.get("schema_version")
    if ver != MARKER_VERSION:
        raise ValueError(
            f"Unsupported workspace marker schema_version={ver!r} at {wdir} (expected v3 schema {MARKER_VERSION})"
        )
    return data


def _validate_workspace_owner(wdir: Path, found: dict, expected: dict) -> None:
    managed = bool(expected.get("managed", True))
    fp_exp = expected.get("repo_fingerprint", "")
    rc_exp = expected.get("root_commit", "")
    mismatch = (
        found.get("project_id") != expected["project_id"]
        or (fp_exp and found.get("repo_fingerprint") != fp_exp)
        or (rc_exp and found.get("root_commit") != rc_exp)
        or (managed and found.get("workspace_id") != expected["workspace_id"])
    )
    if mismatch:
        raise ValueError(
            f"Refusing workspace access: {wdir} belongs to a different project/workspace "
            f"({found.get('project_id')}/{found.get('workspace_id')}), expected "
            f"({expected['project_id']}/{expected['workspace_id']})"
        )


def _validated_registered_shares(raw_reg: object, sdir_raw: str) -> dict[str, str]:
    if not isinstance(raw_reg, dict):
        return {}
    out: dict[str, str] = {}
    sdir = Path(sdir_raw) if sdir_raw else None
    for k, v in raw_reg.items():
        if not isinstance(k, str) or not isinstance(v, str):
            continue
        try:
            rel = rel_path(k, "registered shared_link")
            target = expand_remote_path(v, "registered shared_link target")
        except ValueError:
            continue
        if sdir is not None and str(sdir / rel) == target:
            out[rel] = target
    return out


def read_synced_manifest(wdir: Path) -> dict[str, dict]:
    manifest = wdir / SYNCED_MANIFEST
    data = _read_owned_json(manifest, "synced manifest")
    if data is None:
        return {}
    files = data.get("files")
    return dict(files) if isinstance(files, dict) else {}


def remove_verified_file(dir_fd: int, name: str, expected: dict, full_path: Path) -> bool:
    """Atomically verify size+mtime+sha256 on an O_NOFOLLOW descriptor before unlinking."""
    try:
        fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=dir_fd)
    except (FileNotFoundError, NotADirectoryError, OSError):
        return False
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or file_version(info) != expected.get("version"):
            return False
        hasher = hashlib.sha256()
        while True:
            chunk = os.read(fd, 1024 * 1024)
            if not chunk:
                break
            hasher.update(chunk)
        if hasher.hexdigest() != expected.get("sha256"):
            return False
        os.unlink(name, dir_fd=dir_fd)
        return True
    except OSError:
        return False
    finally:
        with suppress(OSError):
            os.close(fd)


def active_runs_for_workdir(root: Path, workdir_str: str, trusted_path: str) -> list[str]:
    from remote_run_local.worker.runs import _iter_live_run_records

    target = os.path.abspath(expand_remote_path(workdir_str, "workdir"))
    return [
        rec["run_id"]
        for rec in _iter_live_run_records(root, trusted_path=trusted_path)
        if rec["workdir"] and os.path.abspath(rec["workdir"]) == target
    ]


def active_runs_for_project(root: Path, project_id: str, trusted_path: str) -> list[str]:
    from remote_run_local.worker.runs import _iter_live_run_records

    return [
        rec["run_id"]
        for rec in _iter_live_run_records(root, trusted_path=trusted_path)
        if rec["project_id"] == project_id
    ]


def prepare_remote_workspace(
    root: Path,
    ws_info: dict,
    shared_dirs: list[str],
    *,
    trusted_path: str,
    check_run_id: str = "",
    dry_run: bool = False,
    for_sync: bool = True,
    create_if_missing: bool = True,
    manifest_parents: list[str] = (),
) -> dict:
    wdir = Path(expand_remote_path(ws_info["workdir"], "workdir"))
    validate_remote_workdir(root, wdir)
    check_directory_chain(wdir, "Remote workdir", trusted=for_sync)
    ensure_root_owned(root, dry_run=dry_run)
    sdir_raw = expand_remote_path(ws_info["shared_dir"], "shared_dir") if ws_info.get("shared_dir") else ""

    run_exists = bool(check_run_id and (root / "runs" / identifier(check_run_id, "run_id")).exists())
    if run_exists:
        return {
            "root": str(root),
            "workdir": str(wdir),
            "shared_dir": sdir_raw,
            "shared_mounted": list(shared_dirs),
            "run_exists": True,
            "workspace_exists": wdir.is_dir(),
            "active_runs_warning": [],
            "prev_synced_files": [],
        }

    active_runs = active_runs_for_workdir(root, str(wdir), trusted_path)
    if for_sync and not dry_run and active_runs:
        raise ValueError(
            f"Cannot sync a workspace used by active runs: {', '.join(active_runs)}. "
            "Wait for them to finish, pass --no-sync if remote code is unchanged, "
            "or pass an isolated --workspace <name> / separate git worktree for modified code."
        )

    managed = bool(ws_info.get("managed", True))
    expected = {
        "project_id": ws_info["project_id"],
        "repo_fingerprint": ws_info.get("repo_fingerprint", ""),
        "root_commit": ws_info.get("root_commit", ""),
        "managed": managed,
        "workspace_id": ws_info["workspace_id"] if managed else "",
    }
    marker = wdir / WORKSPACE_MARKER
    found = _read_workspace_marker(wdir)
    registered_shares: dict[str, str] = {}
    if found is not None:
        _validate_workspace_owner(wdir, found, expected)
        registered_shares = _validated_registered_shares(found.get("shared_links", {}), sdir_raw)
        if not for_sync and managed:
            if found.get("sync_completed") is not True:
                raise ValueError(
                    f"Managed workspace {wdir} has not completed an initial sync; run `remote-run sync` first"
                )
        elif for_sync and not dry_run and found.get("sync_completed") is True:
            cur = dict(found)
            cur["sync_completed"] = False
            write_json(marker, cur)
    elif for_sync or (managed and create_if_missing):
        if wdir.exists():
            if not wdir.is_dir():
                raise ValueError(f"Remote workdir exists and is not a directory: {wdir}")
            if any(wdir.iterdir()):
                raise ValueError(
                    f"Refusing to use non-empty unmanaged remote directory {wdir}; "
                    "choose a fresh workspace ID or clean v3 root"
                )
        if not dry_run:
            wdir.mkdir(parents=True, exist_ok=True)
            write_json(marker, {
                "schema_version": MARKER_VERSION,
                "created_at": now(),
                **expected,
                "shared_links": {},
                "sync_completed": False,
            })
    else:
        if managed and not wdir.exists():
            raise ValueError(
                f"No remote workspace at {wdir}. Run `remote-run sync` (or `remote-run run` without `--no-sync`) first."
            )
        if managed and found is None:
            raise ValueError(f"Refusing unowned managed workspace without marker: {wdir}")
        if wdir.exists() and not wdir.is_dir():
            raise ValueError(f"Remote workdir exists and is not a directory: {wdir}")

    if for_sync and manifest_parents and wdir.is_dir():
        for raw_parent in manifest_parents:
            p_rel = rel_path(raw_parent, "manifest parent")
            cur = wdir
            for part in PurePosixPath(p_rel).parts:
                cur = cur / part
                try:
                    st_p = cur.lstat()
                except FileNotFoundError:
                    break
                if not stat.S_ISDIR(st_p.st_mode):
                    raise ValueError(
                        f"Refusing sync: receiver parent path {cur} is a symlink or non-directory"
                    )

    desired_shares: dict[str, str] = {}
    if sdir_raw and managed:
        validate_remote_shared_dir(root, Path(sdir_raw), ws_info["project_id"])
        if for_sync and not dry_run:
            Path(sdir_raw).mkdir(parents=True, exist_ok=True)
    if shared_dirs:
        if not sdir_raw:
            raise ValueError("Cannot mount project shared directories without a managed shared_dir")
        sdir = validate_remote_shared_dir(root, Path(sdir_raw), ws_info["project_id"]) if managed else Path(sdir_raw)
        planned: list[tuple[str, Path, Path]] = []
        for name in shared_dirs:
            rel = rel_path(name, "sync.shared")
            link_path = wdir / rel
            target_path = sdir / rel
            check_directory_chain(link_path.parent, "Project shared mount parent", trusted=True)
            check_directory_chain(target_path, "Project shared directory", trusted=True)
            desired_shares[rel] = str(target_path)
            if link_path.is_symlink():
                actual_target = os.readlink(link_path)
                if registered_shares.get(rel) != actual_target or link_path.resolve() != target_path.resolve():
                    raise ValueError(f"Refusing to reuse unowned or mismatched symlink at {link_path}")
            elif not for_sync:
                raise ValueError(
                    f"Shared directory {rel!r} is not mounted in {wdir}; run `remote-run sync` to update mounts"
                )
            elif link_path.exists():
                if link_path.is_dir():
                    if any(link_path.iterdir()):
                        raise ValueError(
                            f"Cannot mount shared dir {rel!r}: non-empty directory exists at {link_path}"
                        )
                else:
                    raise ValueError(f"Cannot mount shared dir {rel!r}: file exists at {link_path}")
            planned.append((rel, link_path, target_path))

        if for_sync and not dry_run:
            sdir.mkdir(parents=True, exist_ok=True)
            if marker.is_file():
                cur = _read_workspace_marker(wdir) or {}
                cur["shared_links"] = {**registered_shares, **desired_shares}
                write_json(marker, cur)
            for rel, link_path, target_path in planned:
                target_path.mkdir(parents=True, exist_ok=True)
                link_path.parent.mkdir(parents=True, exist_ok=True)
                with workspace_file(wdir, rel) as (parent_fd, leaf):
                    try:
                        st_leaf = os.stat(leaf, dir_fd=parent_fd, follow_symlinks=False)
                    except FileNotFoundError:
                        os.symlink(str(target_path), leaf, dir_fd=parent_fd)
                    else:
                        if stat.S_ISLNK(st_leaf.st_mode):
                            if os.readlink(leaf, dir_fd=parent_fd) != str(target_path):
                                raise ValueError(f"Refusing to replace changed symlink at {link_path}")
                        elif stat.S_ISDIR(st_leaf.st_mode):
                            os.rmdir(leaf, dir_fd=parent_fd)
                            os.symlink(str(target_path), leaf, dir_fd=parent_fd)
                        else:
                            raise ValueError(f"Cannot mount shared dir {rel!r}: file exists at {link_path}")

    if for_sync and not dry_run and marker.is_file():
        for old_rel, old_target in list(registered_shares.items()):
            if old_rel not in desired_shares:
                try:
                    with workspace_file(wdir, old_rel) as (parent_fd, leaf):
                        st_leaf = os.stat(leaf, dir_fd=parent_fd, follow_symlinks=False)
                        if stat.S_ISLNK(st_leaf.st_mode) and os.readlink(leaf, dir_fd=parent_fd) == old_target:
                            os.unlink(leaf, dir_fd=parent_fd)
                except (ValueError, FileNotFoundError, NotADirectoryError):
                    pass
        cur = _read_workspace_marker(wdir) or {}
        if cur.get("shared_links") != desired_shares:
            cur["shared_links"] = desired_shares
            write_json(marker, cur)

    prev_synced = sorted(read_synced_manifest(wdir)) if (for_sync and wdir.is_dir()) else []
    return {
        "root": str(root),
        "workdir": str(wdir),
        "shared_dir": sdir_raw,
        "shared_mounted": list(desired_shares),
        "run_exists": False,
        "workspace_exists": wdir.is_dir(),
        "active_runs_warning": active_runs,
        "prev_synced_files": prev_synced,
    }


def reconcile_synced_manifest(
    root: Path,
    workdir_raw: str,
    uploaded_files: dict[str, str],
    prune_candidates: list[str],
    protected_prefixes: list[str],
    *,
    uploaded_symlinks: dict[str, str] | None = None,
    dry_run: bool = False,
    sync_manifest_sha256: str = "",
) -> dict:
    wdir = Path(expand_remote_path(workdir_raw, "workdir"))
    validate_remote_workdir(root, wdir)
    check_directory_chain(wdir, "Remote workdir", trusted=True)
    if _read_workspace_marker(wdir) is None:
        return {"pruned_ghost_files": []}
    owned = read_synced_manifest(wdir)
    prot = {p.strip("/") for p in protected_prefixes if isinstance(p, str) and p.strip("/")}
    markers = set(CONTROL_ROOT_FILES)
    up_links = uploaded_symlinks or {}

    def unprotected(rel: str) -> bool:
        return rel not in markers and not any(rel == p or rel.startswith(p + "/") for p in prot)

    pruned: list[str] = []
    for raw in sorted(set(prune_candidates) & set(owned.keys()) - set(uploaded_files) - set(up_links)):
        try:
            rel = rel_path(raw, "stale file")
            if not unprotected(rel):
                continue
            with workspace_file(wdir, rel) as (directory, name):
                info = os.stat(name, dir_fd=directory, follow_symlinks=False)
                expected = owned[raw]
                if isinstance(expected, dict) and isinstance(expected.get("symlink"), str):
                    ver_ok = (
                        isinstance(expected.get("version"), list)
                        and file_version(info) == expected["version"]
                    )
                    if stat.S_ISLNK(info.st_mode) and ver_ok and os.readlink(name, dir_fd=directory) == expected["symlink"]:
                        if not dry_run:
                            os.unlink(name, dir_fd=directory)
                        pruned.append(rel)
                elif (
                    stat.S_ISREG(info.st_mode)
                    and isinstance(expected, dict)
                    and isinstance(expected.get("sha256"), str)
                    and file_version(info) == expected.get("version")
                ):
                    if dry_run:
                        snap = file_snapshot(directory, name)
                        if snap["sha256"] == expected["sha256"]:
                            pruned.append(rel)
                    elif remove_verified_file(directory, name, expected, wdir / rel):
                        pruned.append(rel)
            owned.pop(raw, None)
        except (ValueError, FileNotFoundError, NotADirectoryError):
            owned.pop(raw, None)
            continue

    if not dry_run:
        for raw, digest in uploaded_files.items():
            try:
                rel = rel_path(raw, "synced file")
                if unprotected(rel):
                    with workspace_file(wdir, rel) as (directory, name):
                        snapshot = file_snapshot(directory, name)
                        if snapshot["sha256"] == digest:
                            owned[rel] = snapshot
            except (ValueError, FileNotFoundError, NotADirectoryError):
                continue
        for raw, target in up_links.items():
            try:
                rel = rel_path(raw, "synced symlink")
                if unprotected(rel):
                    with workspace_file(wdir, rel) as (directory, name):
                        st_l = os.stat(name, dir_fd=directory, follow_symlinks=False)
                        if stat.S_ISLNK(st_l.st_mode) and os.readlink(name, dir_fd=directory) == target:
                            owned[rel] = {"symlink": target, "version": file_version(st_l)}
            except (ValueError, FileNotFoundError, NotADirectoryError):
                continue
        write_json(wdir / SYNCED_MANIFEST, {
            "schema_version": MARKER_VERSION,
            "updated_at": now(),
            "files": owned,
        })
        cur_marker = _read_workspace_marker(wdir)
        if cur_marker is not None:
            marker_changed = False
            if not cur_marker.get("sync_completed"):
                cur_marker["sync_completed"] = True
                marker_changed = True
            clean_sha = _valid_sha256(sync_manifest_sha256)
            if clean_sha and cur_marker.get("sync_manifest_sha256") != clean_sha:
                cur_marker["sync_manifest_sha256"] = clean_sha
                marker_changed = True
            if marker_changed:
                write_json(wdir / WORKSPACE_MARKER, cur_marker)
    return {"pruned_ghost_files": pruned}


def push_prepare(root: Path, payload: dict, trusted_path: str) -> dict:
    """Validate target directory, guards, parent chains, and create missing dirs before push rsync."""
    ensure_root_owned(root, dry_run=bool(payload.get("dry_run", False)))
    target = payload.get("target", "shared")
    if target not in ("shared", "workspace"):
        raise ValueError(f"target must be 'shared' or 'workspace', got {target!r}")
    ws_info = payload.get("workspace") or {}
    project_id = ws_info.get("project_id", "")
    if not project_id:
        raise ValueError("Controlled push requires a project repository")
    dest_rel = rel_path(payload["dest"], "dest")
    shared_dirs = [rel_path(s, "sync.shared") for s in (payload.get("shared_dirs") or ())]
    files = [rel_path(f, "push file") for f in (payload.get("files") or ())]
    overwrite = bool(payload.get("overwrite", False))
    dry_run = bool(payload.get("dry_run", False))
    create_parents = [rel_path(p, "push parent") for p in (payload.get("create_parents") or ())]

    if target == "shared":
        sdir = validate_remote_shared_dir(
            root, Path(expand_remote_path(ws_info["shared_dir"], "shared_dir")), project_id,
        )
        base_dir = sdir
        if not dry_run and overwrite:
            active_proj = active_runs_for_project(root, project_id, trusted_path)
            if active_proj:
                raise ValueError(
                    f"Cannot overwrite project shared files while runs are active: {', '.join(active_proj)}"
                )
    else:
        wdir = Path(expand_remote_path(ws_info["workdir"], "workdir"))
        validate_remote_workdir(root, wdir)
        check_directory_chain(wdir, "Remote workdir", trusted=not dry_run)
        found = _read_workspace_marker(wdir)
        if found is None:
            raise ValueError(f"Managed workspace {wdir} does not exist yet; run `remote-run sync` first")
        _validate_workspace_owner(wdir, found, {
            "project_id": project_id,
            "repo_fingerprint": ws_info.get("repo_fingerprint", ""),
            "root_commit": ws_info.get("root_commit", ""),
            "managed": True,
            "workspace_id": ws_info.get("workspace_id", ""),
        })
        if any(dest_rel == s or dest_rel.startswith(s + "/") or s.startswith(dest_rel + "/") for s in shared_dirs):
            raise ValueError(
                f"Destination {dest_rel!r} falls inside shared directory; omit --to-workspace to push into shared/"
            )
        active_ws = active_runs_for_workdir(root, str(wdir), trusted_path)
        if not dry_run and active_ws:
            raise ValueError(f"Cannot push to workspace used by active runs: {', '.join(active_ws)}")
        synced_owned = read_synced_manifest(wdir)
        colliding = [f for f in files if f in synced_owned]
        if colliding:
            raise ValueError(
                f"Refusing to push into synced code path(s): {', '.join(colliding[:5])}; "
                "use shared/ or commit code and run `remote-run sync`"
            )
        base_dir = wdir

    if is_control_state_rel(dest_rel) or is_hard_excluded(dest_rel):
        raise ValueError(f"Refusing internal/excluded push destination path: {dest_rel!r}")
    for rel in files:
        if is_control_state_rel(rel) or is_hard_excluded(rel):
            raise ValueError(f"Refusing internal/excluded push file path: {rel!r}")

    existing_count = 0
    if base_dir.exists():
        check_directory_chain(base_dir, "Push target root", trusted=not dry_run)
        for rel in create_parents:
            cur = base_dir
            for part in PurePosixPath(rel).parts:
                cur = cur / part
                try:
                    st_p = cur.lstat()
                except FileNotFoundError:
                    break
                if not stat.S_ISDIR(st_p.st_mode):
                    raise ValueError(f"Refusing push: remote path component {cur} is a symlink or non-directory")
        for rel in files:
            try:
                with workspace_file(base_dir, rel) as (parent_fd, leaf):
                    st_t = os.stat(leaf, dir_fd=parent_fd, follow_symlinks=False)
                    if stat.S_ISLNK(st_t.st_mode):
                        raise ValueError(f"Refusing push over symlink at remote path: {base_dir / rel}")
                    if not stat.S_ISREG(st_t.st_mode):
                        raise ValueError(f"Refusing push over non-regular file: {base_dir / rel}")
                    existing_count += 1
            except FileNotFoundError:
                continue

    if not dry_run:
        base_dir.mkdir(parents=True, exist_ok=True)
        for rel in create_parents:
            (base_dir / rel).mkdir(parents=True, exist_ok=True)

    return {
        "target": target,
        "target_dir": str(base_dir),
        "existing_count": existing_count,
        "parents_created": not dry_run,
        "rsync": remote_rsync_info(trusted_path),
    }
