"""Remote workspace ownership, safe no-follow traversal, push preparation, and manifest reconciliation."""
from __future__ import annotations

from contextlib import suppress
import errno
import os
from pathlib import Path, PurePosixPath
import stat
from uuid import uuid4

from remote_run_local.core import (
    CONTROL_ROOT_FILES,
    DEFAULT_REMOTE_ROOT,
    ROOT_MARKER,
    SCHEMA_VERSION,
    SYNCED_MANIFEST,
    TERMINAL,
    WORKSPACE_MARKER,
    _is_private_remote_run_state,
    _valid_sha256,
    check_directory_chain,
    expand_remote_path,
    file_snapshot,
    file_version,
    identifier,
    is_hard_excluded,
    now,
    path_is_relative_to,
    private_directory,
    read_json,
    rel_path,
    remote_path,
    remote_rsync_info,
    workspace_file,
    write_json,
)
def validate_remote_root(root: Path) -> Path:
    r = root.resolve()
    home = Path.home().resolve()
    if r == Path("/") or r == home or path_is_relative_to(home, r):
        raise ValueError(
            f"Refusing unsafe remote root {r} (cannot be '/', remote $HOME, or an ancestor of $HOME)"
        )
    return r


def validate_remote_workdir(root: Path, wdir: Path) -> Path:
    r = validate_remote_root(root)
    w = wdir.resolve()
    home = Path.home().resolve()
    if w == Path("/") or w == home or path_is_relative_to(home, w):
        raise ValueError(
            f"Refusing unsafe remote workdir {w} (cannot be '/', remote $HOME, or an ancestor of $HOME)"
        )
    if w == r or path_is_relative_to(r, w):
        raise ValueError(
            f"Refusing remote workdir {w}: cannot equal or contain remote root {r}. "
            "For ad-hoc host probes, omit remote_dir (runs in <root>/adhoc) and pass absolute paths to your command."
        )
    for reserved in ("runs", "locks", "sessions", "workspace-locks", "retired-runs", "pull-stages", "cache"):
        if path_is_relative_to(w, r / reserved) or path_is_relative_to(w, (r / reserved).resolve()):
            raise ValueError(f"Refusing remote workdir {w}: inside reserved control dir {r / reserved}")
    proj_base = r / "projects"
    if path_is_relative_to(w, proj_base):
        rel_parts = w.relative_to(proj_base).parts
        if len(rel_parts) >= 2 and rel_parts[1] == "shared":
            raise ValueError(f"Refusing remote workdir {w}: inside project shared dir")
        if len(rel_parts) != 3 or rel_parts[1] != "workspaces":
            raise ValueError(
                f"Refusing remote workdir {w}: paths under projects/ must be projects/<project>/workspaces/<workspace>. "
                "To inspect a synced workspace subpath, pass --repo with --no-sync instead of --remote-dir."
            )
    return w


def validate_remote_shared_dir(root: Path, sdir: Path, project_id: str) -> Path:
    r = validate_remote_root(root)
    pid = identifier(project_id, "project_id")
    check_directory_chain(sdir, "Project shared directory", trusted=True)
    expected = (r / "projects" / pid / "shared").resolve()
    resolved = sdir.resolve()
    if resolved != expected:
        raise ValueError(f"Refusing invalid project shared dir {sdir}: expected {expected}")
    if sdir.exists() or sdir.is_symlink():
        try:
            fd = os.open(sdir, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        except OSError as exc:
            raise ValueError(f"Unsafe project shared directory {sdir}: {exc}") from exc
        try:
            st = os.fstat(fd)
            if st.st_uid != os.geteuid():
                raise ValueError(f"Project shared directory {sdir} is not owned by current user")
        finally:
            os.close(fd)
    return resolved


def validate_locks_dir(root: Path, locks_dir: Path, workdir: Path | None = None) -> None:
    if locks_dir == root / "locks":
        check_directory_chain(locks_dir, "GPU locks directory", trusted=True)
        return
    validate_remote_root(locks_dir)
    path = locks_dir.resolve()
    reserved = (
        root / name
        for name in ("runs", "sessions", "projects", "workspace-locks", "retired-runs", "pull-stages", "adhoc", "cache")
    )
    if path_is_relative_to(root.resolve(), path) or any(path_is_relative_to(path, d.resolve()) for d in reserved):
        raise ValueError(f"GPU locks directory overlaps remote state: {locks_dir}")
    if workdir and (path_is_relative_to(path, workdir.resolve()) or path_is_relative_to(workdir.resolve(), path)):
        raise ValueError(f"GPU locks directory overlaps the workdir: {locks_dir}")
    private_directory(locks_dir, create=False, tighten=False)


def ensure_root_owned(root: Path, *, dry_run: bool = False) -> str:
    """Validate ownership of root. Returns 'ready' or 'pending' (when dry_run and not yet initialized)."""
    validate_remote_root(root)
    check_directory_chain(root, "Remote root", trusted=True)
    marker = root / ROOT_MARKER
    if marker.exists() or marker.is_symlink():
        info = marker.lstat()
        if (
            not stat.S_ISREG(info.st_mode)
            or info.st_uid != os.geteuid()
            or info.st_mode & 0o022
            or info.st_nlink != 1
            or not isinstance(data := read_json(marker), dict)
            or type(data.get("schema_version")) is not int
            or data["schema_version"] != SCHEMA_VERSION
            or not isinstance(data.get("created_at"), str)
        ):
            raise ValueError(f"Invalid v2 ownership marker: {marker}")
        return "ready"
    if root.exists():
        if not root.is_dir():
            raise ValueError(f"Configured remote root is not a directory: {root}")
        if any(root.iterdir()):
            raise ValueError(
                f"Refusing to use non-empty unmanaged remote root {root}; "
                f"choose a clean v2 root directory (default: {DEFAULT_REMOTE_ROOT})"
            )
    if dry_run:
        return "pending"
    root.mkdir(mode=0o700, parents=True, exist_ok=True)
    write_json(marker, {"schema_version": SCHEMA_VERSION, "created_at": now()})
    return "ready"


def read_synced_manifest(wdir: Path) -> dict:
    mpath = wdir / SYNCED_MANIFEST
    if mpath.is_symlink() or not mpath.is_file():
        return {}
    try:
        data = read_json(mpath)
        files = data.get("files") if isinstance(data, dict) and data.get("schema_version") == SCHEMA_VERSION else None
        return files if isinstance(files, dict) else {}
    except (ValueError, OSError):
        return {}


def _open_or_create_dir_nofollow(base: Path, rel_parent: str) -> int:
    """Open base[/rel_parent] step-by-step with O_NOFOLLOW, creating missing subdirs safely."""
    cur_fd = os.open(base, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        if not rel_parent or rel_parent == ".":
            return cur_fd
        norm = rel_path(rel_parent, "parent directory")
        for part in norm.split("/"):
            try:
                nxt_fd = os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=cur_fd)
            except FileNotFoundError:
                try:
                    os.mkdir(part, mode=0o755, dir_fd=cur_fd)
                except FileExistsError:
                    pass
                nxt_fd = os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=cur_fd)
            except OSError as exc:
                if exc.errno in (errno.ELOOP, errno.ENOTDIR):
                    raise ValueError(f"Refusing symlink or non-directory component {part!r} under {base}") from exc
                raise
            os.close(cur_fd)
            cur_fd = nxt_fd
        return cur_fd
    except BaseException:
        os.close(cur_fd)
        raise


def _check_existing_path_containment(
    base: Path,
    rel: str,
    *,
    label: str,
    expected_size: int | None = None,
) -> dict | None:
    """Verify no symlink or type conflict along existing prefix of base/rel; return snapshot if regular file exists."""
    cur = base
    parts = PurePosixPath(rel).parts
    for part in parts[:-1]:
        cur = cur / part
        try:
            st_p = cur.lstat()
        except FileNotFoundError:
            return None
        if not stat.S_ISDIR(st_p.st_mode):
            raise ValueError(f"Refusing {label}: remote parent path {cur} is a symlink or non-directory")
    leaf = cur / parts[-1]
    try:
        st_l = leaf.lstat()
    except FileNotFoundError:
        return None
    if not stat.S_ISREG(st_l.st_mode):
        raise ValueError(f"Refusing {label}: remote target {leaf} is a symlink, directory, or special file")
    if expected_size is not None and st_l.st_size != expected_size:
        return {"size": st_l.st_size, "sha256": None}
    with workspace_file(base, rel) as (d_fd, name):
        snap = file_snapshot(d_fd, name)
    return {"size": st_l.st_size, "sha256": snap["sha256"]}


def push_prepare(
    root: Path,
    payload: dict,
    *,
    trusted_path: str,
) -> dict:
    target = payload.get("target")
    if target not in ("shared", "workspace"):
        raise ValueError(f"Push target must be 'shared' or 'workspace', got {target!r}")
    dry_run = bool(payload.get("dry_run", False))
    overwrite = bool(payload.get("overwrite", False))
    ws_info = payload["workspace"]
    dest = rel_path(payload["dest"], "dest")
    shared_dirs = list(payload.get("shared_dirs") or ())
    create_parents = [rel_path(p, "parent dir") for p in (payload.get("create_parents") or ())]
    raw_files = [rel_path(r, "push file") for r in (payload.get("files") or ())]

    ensure_root_owned(root, dry_run=dry_run)
    project_id = ws_info.get("project_id", "")
    if not project_id:
        raise ValueError("Controlled push requires a managed project")

    synced_owned: set[str] = set()
    shared_prefixes: list[str] = []
    if target == "shared":
        if not ws_info.get("shared_dir"):
            raise ValueError("Missing managed shared_dir for push target='shared'")
        base = validate_remote_shared_dir(
            root, Path(expand_remote_path(ws_info["shared_dir"], "shared_dir")), project_id,
        )
        active_warning = active_runs_for_project(root, project_id, trusted_path)
        if overwrite and not dry_run and active_warning:
            raise ValueError(
                f"Cannot overwrite project shared files while active runs exist: {', '.join(active_warning)}"
            )
    else:
        if not ws_info.get("workdir") or not ws_info.get("workspace_id"):
            raise ValueError("Missing managed workdir/workspace_id for push target='workspace'")
        wdir = Path(expand_remote_path(ws_info["workdir"], "workdir"))
        validate_remote_workdir(root, wdir)
        check_directory_chain(wdir, "Remote workdir", trusted=True)
        found = _read_workspace_marker(wdir)
        if found is None:
            raise ValueError(f"Managed workspace {wdir} does not exist or is missing ownership marker; sync it first")
        _validate_workspace_owner(wdir, found, {
            "project_id": project_id,
            "workspace_id": ws_info["workspace_id"],
            "root_commit": ws_info.get("root_commit", ""),
            "managed": bool(ws_info.get("managed", True)),
        })
        if found.get("sync_completed") is not True:
            raise ValueError(
                f"Managed workspace {wdir} has not completed a sync (sync_completed=false); run `remote-run sync` first"
            )
        active_warning = active_runs_for_workdir(root, str(wdir), trusted_path)
        if not dry_run and active_warning:
            raise ValueError(
                f"Cannot push into workspace used by active runs: {', '.join(active_warning)}. "
                "Push to shared (`--target shared`) or use an isolated `--workspace`."
            )
        synced_owned = set(read_synced_manifest(wdir))
        reg_shares = _validated_registered_shares(found.get("shared_links", {}), ws_info.get("shared_dir", ""))
        shared_prefixes = sorted({rel_path(s, "workspace.shared") for s in shared_dirs} | set(reg_shares))
        base = wdir

    for p in create_parents:
        if p != dest and not p.startswith(dest + "/") and not dest.startswith(p + "/"):
            raise ValueError(f"Push parent {p!r} is unrelated to dest {dest!r}")
        if is_hard_excluded(p) or _is_private_remote_run_state(p):
            raise ValueError(f"Refusing security-excluded push parent: {p!r}")
        if target == "workspace":
            for sp in shared_prefixes:
                if p == sp or p.startswith(sp + "/") or sp.startswith(p + "/"):
                    raise ValueError(
                        f"Refusing push parent inside [workspace].shared mount path {p!r}; use --target shared"
                    )

    raw_file_sizes = payload.get("file_sizes")
    file_sizes = raw_file_sizes if isinstance(raw_file_sizes, dict) else {}
    existing_files: dict[str, dict] = {}
    for rel in raw_files:
        if rel != dest and not rel.startswith(dest + "/"):
            raise ValueError(f"Push path {rel!r} escapes dest {dest!r}")
        if is_hard_excluded(rel) or _is_private_remote_run_state(rel):
            raise ValueError(f"Refusing security-excluded push path: {rel!r}")
        if target == "workspace":
            for sp in shared_prefixes:
                if rel == sp or rel.startswith(sp + "/") or sp.startswith(rel + "/"):
                    raise ValueError(
                        f"Refusing push into [workspace].shared mount path {rel!r}; use --target shared"
                    )
            if rel in synced_owned:
                raise ValueError(
                    f"Refusing to overwrite synced code file {rel!r}; edit locally and use `remote-run sync`"
                )
        if base.is_dir():
            exp_sz = file_sizes.get(rel)
            expected_size = exp_sz if (type(exp_sz) is int and exp_sz >= 0) else None
            snap = _check_existing_path_containment(base, rel, label="push", expected_size=expected_size)
            if snap is not None:
                existing_files[rel] = snap

    create_now = (not dry_run) and (overwrite or not existing_files or not raw_files)
    if create_now:
        if target == "shared":
            base.mkdir(parents=True, exist_ok=True)
            validate_remote_shared_dir(root, base, project_id)
        else:
            validate_remote_workdir(root, base)
        for p in create_parents:
            fd = _open_or_create_dir_nofollow(base, p)
            os.close(fd)

    return {
        "target": target,
        "target_dir": str(base),
        "existing_files": existing_files,
        "parents_created": create_now,
        "rsync": remote_rsync_info(trusted_path),
        "active_runs_warning": active_warning,
    }


def remove_verified_file(directory: int, name: str, expected: dict, path: Path) -> bool:
    holding = ".remote-run-gc-" + uuid4().hex
    os.mkdir(holding, mode=0o700, dir_fd=directory)
    try:
        fd = os.open(holding, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=directory)
        try:
            os.rename(name, "file", src_dir_fd=directory, dst_dir_fd=fd)
            try:
                actual = file_snapshot(fd, "file")
            except (OSError, ValueError):
                actual = None
            matched = actual and actual["sha256"] == expected["sha256"] and (
                actual["version"][:3] + actual["version"][4:]
                == expected["version"][:3] + expected["version"][4:]
            )
            if not matched:
                try:
                    os.link("file", name, src_dir_fd=fd, dst_dir_fd=directory, follow_symlinks=False)
                except OSError as exc:
                    recovery = path.parent / holding / "file"
                    raise RuntimeError(f"File changed during cleanup. Recover it from {recovery}") from exc
            os.unlink("file", dir_fd=fd)
            return bool(matched)
        finally:
            os.close(fd)
    finally:
        with suppress(OSError):
            os.rmdir(holding, dir_fd=directory)


def active_runs_for_workdir(root: Path, workdir: str, trusted_path: str) -> list[str]:
    from remote_run_local.worker.runs import state_of
    runs_dir = root / "runs"
    if not private_directory(runs_dir, create=False):
        return []
    active = []
    target = Path(workdir).resolve()
    for child in runs_dir.iterdir():
        st_path = child / "state.json"
        if not child.is_dir() or not st_path.is_file() or not (child / "request.json").is_file():
            continue
        try:
            raw_st = read_json(st_path)
            raw_status = raw_st.get("status") if isinstance(raw_st, dict) else None
            if not isinstance(raw_status, str) or raw_status in TERMINAL:
                continue
            st = state_of(child, root, trusted_path, include_blockers=False)
        except (ValueError, KeyError, TypeError, OSError):
            continue
        other = Path(st["workdir"]).resolve()
        if st["status"] not in TERMINAL and (path_is_relative_to(other, target) or path_is_relative_to(target, other)):
            active.append(st["run_id"])
    return active


def active_runs_for_project(root: Path, project_id: str, trusted_path: str) -> list[str]:
    from remote_run_local.worker.runs import state_of
    if not project_id:
        return []
    runs_dir = root / "runs"
    if not private_directory(runs_dir, create=False):
        return []
    active: list[str] = []
    for child in runs_dir.iterdir():
        if child.name.startswith(".pending-") or child.is_symlink() or not child.is_dir():
            continue
        st_p = child / "state.json"
        req_p = child / "request.json"
        if st_p.is_symlink() or req_p.is_symlink() or not st_p.is_file() or not req_p.is_file():
            continue
        try:
            raw_st = read_json(st_p)
            raw_status = raw_st.get("status") if isinstance(raw_st, dict) else None
            if not isinstance(raw_status, str) or raw_status in TERMINAL:
                continue
            raw_req = read_json(req_p)
            if not isinstance(raw_req, dict) or raw_req.get("project_id") != project_id:
                continue
            st = state_of(child, root, trusted_path, include_blockers=False)
        except (ValueError, KeyError, TypeError, OSError):
            continue
        if st["status"] not in TERMINAL:
            active.append(st["run_id"])
    return active


def _read_workspace_marker(wdir: Path) -> dict | None:
    """Read and strictly validate .remote-run-workspace.json anchored to wdir."""
    marker = wdir / WORKSPACE_MARKER
    if not (marker.exists() or marker.is_symlink()):
        return None
    info = marker.lstat()
    if (
        not stat.S_ISREG(info.st_mode)
        or info.st_uid != os.geteuid()
        or info.st_mode & 0o022
        or info.st_nlink != 1
    ):
        raise ValueError(f"Unsafe workspace marker: {marker}")
    found = read_json(marker)
    if not isinstance(found, dict) or found.get("schema_version") != SCHEMA_VERSION:
        raise ValueError(f"Corrupt or incompatible workspace marker at {marker}")
    return found


def _validate_workspace_owner(wdir: Path, found: dict, expected: dict) -> None:
    managed = bool(expected.get("managed", True))
    mismatch = (
        found.get("project_id") != expected["project_id"]
        or (
            found.get("root_commit", "")
            and expected["root_commit"]
            and found["root_commit"] != expected["root_commit"]
        )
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
            target = remote_path(v, "registered shared_link target")
        except ValueError:
            continue
        if sdir is not None and str(sdir / rel) == target:
            out[rel] = target
    return out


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
    locks_dir: Path | None = None,
) -> dict:
    wdir = Path(expand_remote_path(ws_info["workdir"], "workdir"))
    validate_remote_workdir(root, wdir)
    if locks_dir is not None:
        validate_locks_dir(root, locks_dir, wdir)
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

    # Check active runs BEFORE any filesystem mutation so a rejected sync never touches mounts or markers.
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
            # Project --no-sync strictly requires a completed sync flag (a pre-existing manifest alone is insufficient).
            if found.get("sync_completed") is not True:
                raise ValueError(
                    f"Managed workspace {wdir} has not completed an initial sync; run `remote-run sync` first"
                )
        elif for_sync and not dry_run and found.get("sync_completed") is True:
            # Mark sync in-progress until reconcile_synced_manifest completes cleanly!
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
                    "choose a fresh workspace ID or clean v2 root"
                )
        if not dry_run:
            wdir.mkdir(parents=True, exist_ok=True)
            write_json(marker, {
                "schema_version": SCHEMA_VERSION, "created_at": now(),
                **expected, "shared_links": {}, "sync_completed": False,
            })
    else:
        if managed and not wdir.exists():
            raise ValueError(
                f"No remote workspace at {wdir}. Sync it first, or run an ad-hoc command without a workspace "
                "(CLI: --no-project --no-sync; defaults safely to "
                "<root>/adhoc — omit remote_dir unless targeting a specific subdirectory, never '/' or $HOME)."
            )
        if managed and found is None:
            raise ValueError(f"Refusing unowned managed workspace without marker: {wdir}")
        if wdir.exists() and not wdir.is_dir():
            raise ValueError(f"Remote workdir exists and is not a directory: {wdir}")

    # Verify receiver containment for all incoming manifest parent directories BEFORE rsync runs.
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
        # Validate all shared_dirs upfront before any mutation (prevents partial mounts).
        planned: list[tuple[str, Path, Path]] = []
        for name in shared_dirs:
            rel = rel_path(name, "workspace.shared")
            link_path = wdir / rel
            target_path = sdir / rel
            check_directory_chain(link_path.parent, "Project shared mount parent", trusted=True)
            check_directory_chain(target_path, "Project shared directory", trusted=True)
            expected_target = str(target_path)
            desired_shares[rel] = expected_target
            if link_path.is_symlink():
                actual_target = os.readlink(link_path)
                is_owned = registered_shares.get(rel) == actual_target
                if not is_owned or link_path.resolve() != target_path.resolve():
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

        # Only mutate shared mounts during sync (never during --no-sync while active runs may read workspace).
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

    # Unlink previously registered workspace shares removed from config (only when syncing, descriptor-anchored).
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
    for raw in sorted(set(prune_candidates) & owned.keys() - set(uploaded_files) - set(up_links)):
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
                        if dry_run:
                            pruned.append(rel)
                        else:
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
            "schema_version": SCHEMA_VERSION,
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
