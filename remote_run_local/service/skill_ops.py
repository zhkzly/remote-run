"""Agent Skill discovery and single-file SKILL.md installation."""
from __future__ import annotations

import os
from pathlib import Path
import shutil
import stat
from uuid import uuid4

_SKILL_TARGETS = ("agents", "claude")


def _skill_files(src: Path) -> list[str]:
    skill_md = src / "SKILL.md"
    if not skill_md.is_file() or skill_md.is_symlink():
        raise FileNotFoundError(f"Bundled SKILL.md not found under {src}")
    return ["SKILL.md"]


def locate_skill_source() -> tuple[Path, str]:
    pkg_dir = Path(__file__).resolve().parent.parent
    checkout_src = pkg_dir.parent / "skills" / "remote-run"
    if (checkout_src / "SKILL.md").is_file() and not (checkout_src / "SKILL.md").is_symlink():
        return checkout_src, "checkout"
    bundled_src = pkg_dir / "_bundled_skill"
    if (bundled_src / "SKILL.md").is_file() and not (bundled_src / "SKILL.md").is_symlink():
        return bundled_src, "bundled"
    raise FileNotFoundError("Could not locate bundled remote-run skill")


def op_skill_path() -> dict:
    src, origin = locate_skill_source()
    return {
        "status": "ok",
        "origin": origin,
        "source": str(src),
        "files": _skill_files(src),
    }


def _resolve_install_targets(target: str, dest_dir: str | Path | None) -> list[tuple[str, Path]]:
    if dest_dir is not None:
        if target != "all":
            raise ValueError("Specify either --dir or --target, not both")
        raw = Path(dest_dir).expanduser()
        if not str(raw).strip():
            raise ValueError("--dir must be a non-empty path")
        resolved = raw.resolve()
        if resolved == Path("/") or Path.home().resolve().is_relative_to(resolved):
            raise ValueError(f"Refusing unsafe skill install directory: {resolved}")
        return [("custom", resolved)]
    if target not in ("all", *_SKILL_TARGETS):
        raise ValueError(f"Unsupported --target {target!r}; expected one of: all, agents, claude")
    home = Path.home()
    selected = list(_SKILL_TARGETS) if target == "all" else [target]
    mapping = {
        "agents": home / ".agents" / "skills" / "remote-run",
        "claude": home / ".claude" / "skills" / "remote-run",
    }
    return [(name, mapping[name]) for name in selected]


def _check_existing_dest(dest: Path, *, force: bool) -> str:
    if dest.is_symlink():
        return "symlink"
    if not dest.exists():
        return "absent"
    if not dest.is_dir():
        if not force:
            raise ValueError(f"Destination exists and is not a directory: {dest} (pass --force)")
        return "file"
    if (dest / "SKILL.md").is_file() or not any(dest.iterdir()):
        return "managed_dir"
    if not force:
        raise ValueError(f"Destination exists and is not a remote-run skill directory: {dest} (pass --force)")
    return "managed_dir"


def _copy_skill_tree(src: Path, files: list[str], dest: Path, existing_kind: str) -> None:
    dest.parent.mkdir(parents=True, exist_ok=True)
    stage = dest.parent / f".remote-run-skill-stage-{uuid4().hex[:8]}"
    backup: Path | None = None
    try:
        stage.mkdir(mode=0o755)
        for rel in files:
            src_file = src / rel
            if not stat.S_ISREG(os.lstat(src_file).st_mode):
                raise ValueError(f"Refusing non-regular skill source file: {src_file}")
            out_file = stage / rel
            shutil.copyfile(src_file, out_file)
            os.chmod(out_file, 0o644)
        if existing_kind in ("symlink", "file"):
            dest.unlink()
            os.replace(stage, dest)
        elif existing_kind == "managed_dir":
            backup = dest.parent / f".remote-run-skill-old-{uuid4().hex[:8]}"
            os.replace(dest, backup)
            try:
                os.replace(stage, dest)
            except BaseException:
                os.replace(backup, dest)
                backup = None
                raise
            shutil.rmtree(backup, ignore_errors=True)
            backup = None
        else:
            os.replace(stage, dest)
    finally:
        if stage.exists():
            shutil.rmtree(stage, ignore_errors=True)
        if backup is not None and backup.exists():
            shutil.rmtree(backup, ignore_errors=True)


def _symlink_skill(src: Path, dest: Path, existing_kind: str) -> None:
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp_link = dest.parent / f".remote-run-skill-link-{uuid4().hex[:8]}"
    try:
        os.symlink(str(src), tmp_link)
        if existing_kind == "managed_dir":
            shutil.rmtree(dest)
        os.replace(tmp_link, dest)
    finally:
        if tmp_link.is_symlink():
            tmp_link.unlink(missing_ok=True)


def op_skill_install(
    *,
    target: str = "all",
    dest_dir: str | Path | None = None,
    copy: bool = False,
    dry_run: bool = False,
    force: bool = False,
) -> dict:
    src, origin = locate_skill_source()
    files = _skill_files(src)
    targets = _resolve_install_targets(target, dest_dir)
    mode = "copy" if (copy or origin != "checkout") else "symlink"

    checked: list[tuple[str, Path, str]] = []
    for tname, dest in targets:
        if not dest.is_symlink() and dest.resolve() == src.resolve():
            raise ValueError(f"Destination {dest} resolves to the skill source directory itself")
        checked.append((tname, dest, _check_existing_dest(dest, force=force)))

    rows: list[dict] = []
    for tname, dest, existing_kind in checked:
        if not dry_run:
            if mode == "symlink":
                _symlink_skill(src, dest, existing_kind)
            else:
                _copy_skill_tree(src, files, dest, existing_kind)
        rows.append({
            "target": tname,
            "path": str(dest),
            "action": "would_install" if dry_run else "installed",
        })
    return {
        "status": "dry_run" if dry_run else "installed",
        "mode": mode,
        "origin": origin,
        "source": str(src),
        "files": files,
        "targets": rows,
    }
