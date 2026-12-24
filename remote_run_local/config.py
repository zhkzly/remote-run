"""Two-file human-readable configuration (Model 1A) and single-rule resolution (CLI > Project > Host)."""
from __future__ import annotations

import fcntl
from glob import glob
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import subprocess
import tomllib

from remote_run_local.core import (
    DEFAULT_REMOTE_ROOT,
    DEFAULT_SSH_MUX,
    check_directory_chain,
    check_env_map,
    format_gpu_spec,
    identifier,
    join_remote_path,
    open_lock,
    parse_gpu_spec,
    rel_path,
    remote_path,
    validate_gpu_indices,
    validate_host_ssh_mux,
    validate_path_entry,
    validate_pattern,
    write_private_text,
)

HOST_TOP_KEYS = {"default_host", "hosts"}
HOST_ENTRY_KEYS = {"ssh", "port", "root", "gpus", "note", "path", "env", "ssh_mux"}

PROJECT_SHARED_KEYS = {"project", "path", "env", "sync"}
PROJECT_LOCAL_KEYS = {"project", "host", "gpus", "venv", "workspace", "path", "env", "sync", "hosts"}
PROJECT_SYNC_KEYS = {"exclude", "preserve", "shared", "max_untracked_mib"}
PROJECT_HOST_OVERRIDE_KEYS = {"gpus", "venv", "workspace", "path", "env"}

_SENSITIVE_DIR_NAMES = frozenset({".ssh", ".gnupg", ".aws", ".kube", ".docker", ".pki"})


def xdg_config_root() -> Path:
    raw = os.environ.get("XDG_CONFIG_HOME", "")
    if raw and os.path.isabs(raw):
        return Path(raw)
    return Path.home() / ".config"


def default_hosts_config_path() -> Path:
    env_cfg = os.environ.get("REMOTE_RUN_CONFIG", "").strip()
    if env_cfg:
        return Path(env_cfg).expanduser()
    return xdg_config_root() / "remote-run.toml"


def toml_string(value: str) -> str:
    return json.dumps(value, ensure_ascii=False).replace("\x7f", "\\u007f")


def toml_key(key: str) -> str:
    return key if re.fullmatch(r"[A-Za-z0-9_-]+", key) else toml_string(key)


def toml_str_list(items: list[str]) -> str:
    return "[" + ", ".join(toml_string(x) for x in items) + "]"


def toml_int_list(items: list[int]) -> str:
    return "[" + ", ".join(str(int(x)) for x in items) + "]"


def check_keys(mapping: object, allowed: set[str], section: str) -> None:
    if not isinstance(mapping, dict):
        raise ValueError(f"{section} must be a TOML table")
    unknown = set(mapping) - allowed
    if unknown:
        hint = " (schema_version is a v2 key; remove it for v3)" if "schema_version" in unknown else ""
        raise ValueError(
            f"Unknown key(s) in {section}: {', '.join(sorted(unknown))}; allowed: {', '.join(sorted(allowed))}{hint}"
        )


def ssh_target(value: object, label: str = "ssh") -> str:
    if not isinstance(value, str) or not value or any(ord(c) < 32 for c in value) or value.startswith("-"):
        raise ValueError(f"Invalid {label} {value!r}; use a ~/.ssh/config alias or 'user@host'")
    if ":" in value:
        raise ValueError(f"Invalid {label} {value!r}: ':' not allowed; set 'port = <number>' or ~/.ssh/config")
    if "@" in value:
        user, _, hostname = value.partition("@")
        if not re.fullmatch(r"[a-zA-Z0-9_][a-zA-Z0-9_.-]{0,63}", user) or not re.fullmatch(
            r"[a-zA-Z0-9][a-zA-Z0-9_.-]{0,127}", hostname
        ):
            raise ValueError(f"Invalid {label} {value!r}; expected 'user@host' with safe characters")
        return value
    return identifier(value, label)


def sanitize_slug(value: str, fallback: str = "item") -> str:
    cleaned = re.sub(r"[^a-z0-9_.-]+", "-", str(value).lower()).strip(".-_")
    if not cleaned or cleaned in (".", ".."):
        cleaned = fallback
    if not cleaned[0].isalnum():
        cleaned = "p" + cleaned
    return cleaned[:64]


def _check_no_overlaps(dirs: list[str], label: str) -> list[str]:
    normed: list[str] = []
    seen: set[str] = set()
    for raw in dirs:
        r = rel_path(raw, label)
        if r in seen:
            raise ValueError(f"{label} contains duplicate entry {r!r}")
        for prev in normed:
            if r.startswith(prev + "/") or prev.startswith(r + "/"):
                raise ValueError(f"{label} contains overlapping directories {prev!r} and {r!r}")
        seen.add(r)
        normed.append(r)
    return normed


def git_query(
    argv: list[str],
    *,
    cwd: Path,
    stdin: str | None = None,
    accepted: tuple[int, ...] = (0,),
    strip: bool = True,
) -> tuple[bool, str]:
    try:
        completed = subprocess.run(
            ["git", "--no-optional-locks", "-c", "core.fsmonitor=false", *argv],
            cwd=cwd, input=stdin, capture_output=True, text=True, errors="surrogateescape", timeout=15,
        )
    except FileNotFoundError:
        return False, ""
    out = completed.stdout.strip() if strip else completed.stdout
    return completed.returncode in accepted, out


# === Read-Only ~/.ssh/config Discovery & Host Catalog (~/.config/remote-run.toml) ===

def parse_ssh_config_hosts(ssh_dir: Path | None = None) -> list[str]:
    """Return sorted unique non-wildcard Host aliases from ~/.ssh/config (read-only)."""
    base = ssh_dir if ssh_dir is not None else (Path.home() / ".ssh")
    cfg = base / "config"
    if not cfg.is_file():
        return []
    visited: set[Path] = set()
    aliases: list[str] = []

    def scan(path: Path, depth: int = 0) -> None:
        if depth > 4:
            return
        try:
            real = path.resolve()
            if real in visited or not real.is_file():
                return
            visited.add(real)
            text = real.read_text(encoding="utf-8", errors="replace")
        except OSError:
            return
        for raw_line in text.splitlines():
            line = raw_line.split("#", 1)[0].strip()
            if not line:
                continue
            parts = line.split(None, 1)
            if len(parts) != 2:
                continue
            key, val = parts[0].lower(), parts[1].strip()
            if key == "include":
                for pat in val.split():
                    p_str = os.path.expanduser(pat)
                    if not os.path.isabs(p_str):
                        p_str = str(base / p_str)
                    for hit in sorted(glob(p_str)):
                        scan(Path(hit), depth + 1)
            elif key == "host":
                for tok in val.split():
                    if any(ch in tok for ch in ("*", "?", "!", "[", "]")):
                        continue
                    if tok not in aliases:
                        aliases.append(tok)

    scan(cfg)
    return aliases


def ephemeral_host_entry(target: str) -> dict:
    """Build an in-memory Day-0 host entry from an ~/.ssh/config alias or user@host (never writes disk)."""
    clean_target = ssh_target(target, "host")
    name = clean_target if "@" not in clean_target else sanitize_slug(clean_target.split("@", 1)[1], "host")
    return {
        "name": name,
        "ssh": clean_target,
        "port": None,
        "root": DEFAULT_REMOTE_ROOT,
        "gpus": None,
        "note": "",
        "path": [],
        "env": {},
        "ssh_mux": DEFAULT_SSH_MUX,
        "ephemeral": True,
    }


def load_hosts_config_optional(path: Path) -> tuple[str | None, dict[str, dict]]:
    if not path.is_file():
        return None, {}
    return load_hosts_config(path)


def load_hosts_config(path: Path) -> tuple[str | None, dict[str, dict]]:
    if not path.is_file():
        raise ValueError(
            f"Host config not found: {path}. Pass --host <ssh-target> for Day-0 use, or run `remote-run init`"
        )
    with path.open("rb") as f:
        cfg = tomllib.load(f)
    check_keys(cfg, HOST_TOP_KEYS, str(path))
    hosts = cfg.get("hosts")
    if not isinstance(hosts, dict) or not hosts:
        raise ValueError(f"{path} must define at least one [hosts.<name>] entry")

    parsed: dict[str, dict] = {}
    for hname, raw in hosts.items():
        identifier(hname, "host")
        check_keys(raw, HOST_ENTRY_KEYS, f"{path} [hosts.{hname}]")
        ssh = ssh_target(raw.get("ssh", hname), f"hosts.{hname}.ssh")
        port = None
        if "port" in raw:
            port = raw["port"]
            if isinstance(port, bool) or not isinstance(port, int) or not (1 <= port <= 65535):
                raise ValueError(f"hosts.{hname}.port must be an integer between 1 and 65535")
        root = remote_path(raw["root"], f"hosts.{hname}.root") if "root" in raw else DEFAULT_REMOTE_ROOT
        gpus = validate_gpu_indices(raw["gpus"], f"hosts.{hname}.gpus") if "gpus" in raw else None

        raw_path = raw.get("path", [])
        if not isinstance(raw_path, list):
            raise ValueError(f"hosts.{hname}.path must be a list of paths")
        host_path = [validate_path_entry(x, f"hosts.{hname}.path", allow_relative=False) for x in raw_path]

        host_env = check_env_map(
            raw.get("env", {}), f"hosts.{hname}.env", reject_reserved=True, gpu_managed=(gpus != []),
        )
        host_note = raw.get("note", "")
        if not isinstance(host_note, str) or any(ord(c) < 32 for c in host_note):
            raise ValueError(f"hosts.{hname}.note must be a single-line string without control chars")
        ssh_mux = validate_host_ssh_mux(raw.get("ssh_mux", DEFAULT_SSH_MUX), f"hosts.{hname}.ssh_mux")
        parsed[hname] = {
            "name": hname,
            "ssh": ssh,
            "port": port,
            "root": root,
            "gpus": gpus,
            "note": host_note,
            "path": host_path,
            "env": host_env,
            "ssh_mux": ssh_mux,
        }

    default_host = cfg.get("default_host")
    if default_host is not None:
        identifier(default_host, "default_host")
        if default_host not in parsed:
            raise ValueError(f"default_host {default_host!r} not found in {path}")
    return default_host, parsed


def render_hosts_toml(default_host: str | None, hosts: dict[str, dict]) -> str:
    lines: list[str] = []
    if default_host:
        lines.append(f"default_host = {toml_string(default_host)}")
        lines.append("")
    for hname, h in hosts.items():
        hk = toml_key(hname)
        lines.append(f"[hosts.{hk}]")
        if h.get("ssh") and h["ssh"] != hname:
            lines.append(f"ssh = {toml_string(h['ssh'])}")
        if h.get("port"):
            lines.append(f"port = {int(h['port'])}")
        if h.get("root") and h["root"] != DEFAULT_REMOTE_ROOT:
            lines.append(f"root = {toml_string(h['root'])}")
        if h.get("gpus") is not None:
            lines.append(f"gpus = {toml_int_list(h['gpus'])}")
        if h.get("note"):
            lines.append(f"note = {toml_string(h['note'])}")
        if h.get("path"):
            lines.append(f"path = {toml_str_list(h['path'])}")
        if h.get("ssh_mux", DEFAULT_SSH_MUX) != DEFAULT_SSH_MUX:
            lines.append(f"ssh_mux = {toml_string(h['ssh_mux'])}")
        if h.get("env"):
            lines.append("")
            lines.append(f"[hosts.{hk}.env]")
            for k, v in h["env"].items():
                lines.append(f"{toml_key(k)} = {toml_string(v)}")
        lines.append("")
    return "\n".join(lines).rstrip() + "\n"


def save_hosts_config(cfg_path: Path, default_host: str | None, hosts: dict[str, dict]) -> None:
    """Atomically write hosts catalog under exclusive lock with private 0600 permissions."""
    if not hosts:
        if cfg_path.is_symlink():
            raise ValueError(f"Refusing symlink host config path: {cfg_path}")
        cfg_path.unlink(missing_ok=True)
        return
    check_directory_chain(cfg_path.parent, "Config directory", trusted=True)
    cfg_path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    with open_lock(cfg_path.parent / f".{cfg_path.name}.lock") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        if cfg_path.is_symlink():
            raise ValueError(f"Refusing symlink host config path: {cfg_path}")
        write_private_text(cfg_path, render_hosts_toml(default_host, hosts))


def select_host_from_catalog(
    default_host: str | None,
    hosts: dict[str, dict],
    *,
    cli_host: str | None = None,
    project_host: str | None = None,
    allow_ephemeral: bool = True,
) -> tuple[dict, str]:
    """Precedence: CLI --host > .remote-run.local.toml host > global default_host > sole host."""
    if cli_host:
        if cli_host in hosts:
            return hosts[cli_host], "cli"
        if allow_ephemeral:
            return ephemeral_host_entry(cli_host), "ephemeral_ssh"
        name = identifier(cli_host, "host")
        raise ValueError(f"Unknown host {name!r} (from cli); configured: {', '.join(hosts)}")
    if project_host:
        if project_host in hosts:
            return hosts[project_host], "project_local"
        if allow_ephemeral:
            return ephemeral_host_entry(project_host), "project_local_ssh"
        raise ValueError(f"Unknown host {project_host!r} (from .remote-run.local.toml); configured: {', '.join(hosts)}")
    if default_host:
        name = identifier(default_host, "default_host")
        if name not in hosts:
            raise ValueError(f"Unknown default_host {name!r}; configured: {', '.join(hosts)}")
        return hosts[name], "default_host"
    if len(hosts) == 1:
        return next(iter(hosts.values())), "sole_host"
    if not hosts:
        raise ValueError(
            "No hosts configured and no --host given; pass --host <ssh-alias> for Day-0 use or run `remote-run init`"
        )
    raise ValueError(
        f"Multiple hosts configured ({', '.join(hosts)}) and no default_host; pass --host or set default_host"
    )


# === Unified Project Config (.remote-run.toml + .remote-run.local.toml) ===

def _parse_sync_table(sync_raw: object, label: str) -> dict:
    check_keys(sync_raw, PROJECT_SYNC_KEYS, f"{label} [sync]")
    assert isinstance(sync_raw, dict)
    out: dict = {}
    if "exclude" in sync_raw:
        ex_raw = sync_raw["exclude"]
        if not isinstance(ex_raw, list):
            raise ValueError(f"{label} [sync].exclude must be a list of patterns")
        out["exclude"] = [validate_pattern(p, f"{label} [sync].exclude") for p in ex_raw]
    if "preserve" in sync_raw:
        pr_raw = sync_raw["preserve"]
        if not isinstance(pr_raw, list):
            raise ValueError(f"{label} [sync].preserve must be a list of relative directories")
        out["preserve"] = _check_no_overlaps(pr_raw, f"{label} [sync].preserve")
    if "shared" in sync_raw:
        sh_raw = sync_raw["shared"]
        if not isinstance(sh_raw, list):
            raise ValueError(f"{label} [sync].shared must be a list of relative directories")
        out["shared"] = _check_no_overlaps(sh_raw, f"{label} [sync].shared")
    if "max_untracked_mib" in sync_raw:
        mu = sync_raw["max_untracked_mib"]
        if isinstance(mu, bool) or not isinstance(mu, int) or mu < 0:
            raise ValueError(f"{label} [sync].max_untracked_mib must be a non-negative integer")
        out["max_untracked_mib"] = mu
    if out.get("shared") and out.get("preserve"):
        _check_no_overlaps(out["shared"] + out["preserve"], f"{label} [sync].shared and preserve")
    return out


def _load_project_toml(cfg_path: Path, *, local: bool) -> dict | None:
    if not cfg_path.is_file():
        return None
    if cfg_path.is_symlink():
        raise ValueError(f"Refusing symlink project config: {cfg_path}")
    with cfg_path.open("rb") as f:
        raw = tomllib.load(f)
    label = str(cfg_path)
    if not local:
        personal_hit = sorted(set(raw) & {"host", "gpus", "venv", "workspace", "hosts"})
        if personal_hit:
            raise ValueError(
                f"{label} is committable and cannot contain personal keys ({', '.join(personal_hit)}); "
                "move them to .remote-run.local.toml"
            )
    check_keys(raw, PROJECT_LOCAL_KEYS if local else PROJECT_SHARED_KEYS, label)

    def parse_layer(tbl: dict, sec: str, *, allow_project_sync: bool) -> dict:
        layer: dict = {}
        if allow_project_sync and "project" in tbl:
            layer["project"] = identifier(tbl["project"], f"{sec}.project")
        if local and allow_project_sync and "host" in tbl:
            layer["host"] = ssh_target(tbl["host"], f"{sec}.host")
        if local and "gpus" in tbl:
            layer["gpu_spec"] = parse_gpu_spec(tbl["gpus"], f"{sec}.gpus")
        if local and "venv" in tbl:
            layer["venv"] = validate_path_entry(tbl["venv"], f"{sec}.venv", allow_relative=True)
        if local and "workspace" in tbl:
            layer["workspace"] = identifier(tbl["workspace"], f"{sec}.workspace")
        if "path" in tbl:
            rp = tbl["path"]
            if not isinstance(rp, list):
                raise ValueError(f"{sec}.path must be a list of directories")
            if local:
                layer["path"] = [validate_path_entry(x, f"{sec}.path", allow_relative=True) for x in rp]
            else:
                layer["path"] = [rel_path(x, f"{sec}.path") for x in rp]
            for p in layer["path"]:
                if ":" in p and not local:
                    raise ValueError(f"{sec}.path entry cannot contain ':'")
        if "env" in tbl:
            layer["env"] = check_env_map(tbl["env"], f"{sec}.env", reject_reserved=True, gpu_managed=False)
        if allow_project_sync and "sync" in tbl:
            layer["sync"] = _parse_sync_table(tbl["sync"], sec)
        return layer

    parsed = parse_layer(raw, label, allow_project_sync=True)
    parsed["file"] = label
    if local and "hosts" in raw:
        hosts_raw = raw["hosts"]
        if not isinstance(hosts_raw, dict):
            raise ValueError(f"{label} [hosts] must be a TOML table")
        parsed_hosts: dict[str, dict] = {}
        for hname, hraw in hosts_raw.items():
            identifier(hname, f"{label} hosts key")
            check_keys(hraw, PROJECT_HOST_OVERRIDE_KEYS, f"{label} [hosts.{hname}]")
            parsed_hosts[hname] = parse_layer(hraw, f"{label} [hosts.{hname}]", allow_project_sync=False)
        parsed["hosts"] = parsed_hosts
    return parsed


def _format_gpus_toml_line(raw_g: object) -> str:
    if isinstance(raw_g, dict):
        if raw_g.get("mode") == "explicit":
            return f"gpus = {toml_int_list(raw_g['indices'])}"
        return f"gpus = {toml_string(format_gpu_spec(raw_g))}"
    if isinstance(raw_g, list):
        return f"gpus = {toml_int_list(raw_g)}"
    return f"gpus = {toml_string(str(raw_g))}"


def save_project_local_config(repo_root: Path, data: dict) -> Path:
    """Write human-readable gitignored <repo>/.remote-run.local.toml atomically."""
    cfg_path = repo_root / ".remote-run.local.toml"
    if cfg_path.is_symlink():
        raise ValueError(f"Refusing symlink config path: {cfg_path}")
    lines: list[str] = []
    if data.get("project"):
        lines.append(f"project = {toml_string(str(data['project']))}")
    if data.get("host"):
        lines.append(f"host = {toml_string(str(data['host']))}")
    raw_g = data.get("gpus") if data.get("gpus") is not None else data.get("gpu_spec")
    if raw_g is not None:
        lines.append(_format_gpus_toml_line(raw_g))
    if data.get("venv"):
        lines.append(f"venv = {toml_string(str(data['venv']))}")
    if data.get("workspace"):
        lines.append(f"workspace = {toml_string(str(data['workspace']))}")
    if data.get("path"):
        lines.append(f"path = {toml_str_list(list(data['path']))}")
    if data.get("env"):
        lines.append("")
        lines.append("[env]")
        for k, v in data["env"].items():
            lines.append(f"{toml_key(k)} = {toml_string(v)}")
    if data.get("sync"):
        lines.append("")
        lines.append("[sync]")
        for sk in ("preserve", "exclude", "shared"):
            if sk in data["sync"] and data["sync"][sk] is not None:
                lines.append(f"{sk} = {toml_str_list(list(data['sync'][sk]))}")
        if "max_untracked_mib" in data["sync"]:
            lines.append(f"max_untracked_mib = {int(data['sync']['max_untracked_mib'])}")
    for hname, htbl in (data.get("hosts") or {}).items():
        hk = toml_key(hname)
        lines.append("")
        lines.append(f"[hosts.{hk}]")
        raw_hg = htbl.get("gpus") if htbl.get("gpus") is not None else htbl.get("gpu_spec")
        if raw_hg is not None:
            lines.append(_format_gpus_toml_line(raw_hg))
        if htbl.get("venv"):
            lines.append(f"venv = {toml_string(str(htbl['venv']))}")
        if htbl.get("workspace"):
            lines.append(f"workspace = {toml_string(str(htbl['workspace']))}")
        if htbl.get("path"):
            lines.append(f"path = {toml_str_list(list(htbl['path']))}")
        if htbl.get("env"):
            lines.append(f"[hosts.{hk}.env]")
            for k, v in htbl["env"].items():
                lines.append(f"{toml_key(k)} = {toml_string(v)}")
    write_private_text(cfg_path, "\n".join(lines).rstrip() + "\n")
    return cfg_path


def ensure_git_info_exclude(repo_root: Path, common_dir: Path | None, patterns: tuple[str, ...] = (".remote-run.local.toml", ".remote-run-pulls/")) -> bool:
    """Ensure patterns exist in .git/info/exclude (shared across worktrees, zero .gitignore diff)."""
    info_dir = (common_dir / "info") if common_dir is not None else (repo_root / ".git" / "info")
    if not info_dir.parent.is_dir():
        return False
    info_dir.mkdir(parents=True, exist_ok=True)
    excl = info_dir / "exclude"
    existing_text = excl.read_text(encoding="utf-8", errors="replace") if excl.is_file() else ""
    existing_lines = {ln.strip() for ln in existing_text.splitlines()}
    missing = [p for p in patterns if p not in existing_lines]
    if not missing:
        return False
    prefix = "" if (not existing_text or existing_text.endswith("\n")) else "\n"
    write_private_text(excl, existing_text + prefix + "\n".join(missing) + "\n")
    return True


# === Repository Context & Safety Guards ===

def _is_sensitive_project_dir(target: Path) -> bool:
    if any(part in _SENSITIVE_DIR_NAMES for part in target.parts):
        return True
    try:
        home = Path.home().resolve()
    except OSError:
        home = None
    if home is not None and target != home and target.is_relative_to(home):
        rel_parts = target.relative_to(home).parts
        if rel_parts and rel_parts[0].startswith("."):
            return True
    for env_key, fallback_rel in (
        ("XDG_CONFIG_HOME", ".config"),
        ("XDG_STATE_HOME", ".local/state"),
        ("XDG_CACHE_HOME", ".cache"),
    ):
        raw = os.environ.get(env_key, "")
        base = Path(raw) if (raw and os.path.isabs(raw)) else (home / fallback_rel if home is not None else None)
        if base is None:
            continue
        try:
            rr_dir = (base / "remote-run").resolve()
            rr_toml = (base / "remote-run.toml").resolve()
        except OSError:
            continue
        if target.is_relative_to(rr_dir) or target == rr_toml:
            return True
    return False


def is_safe_project_dir(path: Path) -> bool:
    """Return True if path is a valid Git worktree or contains .remote-run[.local].toml."""
    try:
        target = path.resolve()
        if not target.is_dir():
            return False
        if target == Path("/") or Path.home().resolve().is_relative_to(target):
            return False
        if _is_sensitive_project_dir(target):
            return False
        if ".git" in target.parts or (
            (target / "HEAD").is_file() and (target / "objects").is_dir() and (target / "config").is_file()
        ):
            return False
        ok, rev_out = git_query(["rev-parse", "--show-toplevel"], cwd=target)
        if ok and rev_out:
            root = Path(rev_out.splitlines()[0]).resolve()
            if root == Path("/") or Path.home().resolve().is_relative_to(root) or _is_sensitive_project_dir(root):
                return False
            return True
        _, bare = git_query(["rev-parse", "--is-bare-repository"], cwd=target)
        if bare == "true":
            return False
        return (target / ".remote-run.toml").is_file() or (target / ".remote-run.local.toml").is_file()
    except OSError:
        return False


def resolve_repo_context(repo_dir: Path) -> dict:
    target = repo_dir.resolve()
    if not target.is_dir():
        raise ValueError(f"Directory does not exist: {target}")
    if target == Path("/") or Path.home().resolve().is_relative_to(target) or _is_sensitive_project_dir(target):
        raise ValueError(f"Refusing unsafe local project directory: {target}")
    if ".git" in target.parts or (
        (target / "HEAD").is_file() and (target / "objects").is_dir() and (target / "config").is_file()
    ):
        raise ValueError(f"Refusing to use Git metadata directory as a project: {target}")

    ok, rev_out = git_query(["rev-parse", "--show-toplevel", "--git-dir", "--git-common-dir"], cwd=target)
    common_dir: Path | None = None
    git_dir: Path | None = None
    main_root: Path | None = None
    is_linked_worktree = False
    rev_lines = rev_out.splitlines() if (ok and rev_out) else []
    if len(rev_lines) >= 3 and rev_lines[0]:
        root = Path(rev_lines[0]).resolve()
        try:
            rel = target.relative_to(root).as_posix()
        except ValueError:
            rel = ""
        in_git = True
        gp, cp = Path(rev_lines[1]), Path(rev_lines[2])
        git_dir = (target / gp).resolve() if not gp.is_absolute() else gp.resolve()
        common_dir = (target / cp).resolve() if not cp.is_absolute() else cp.resolve()
        is_linked_worktree = git_dir != common_dir
        if common_dir.name == ".git" and common_dir.parent.is_dir():
            main_root = common_dir.parent.resolve()
    else:
        _, bare = git_query(["rev-parse", "--is-bare-repository"], cwd=target)
        if bare == "true":
            raise ValueError(f"Refusing to use a bare Git repository as a project: {target}")
        root, rel, in_git = target, "", False

    if Path.home().resolve().is_relative_to(root):
        raise ValueError(f"Refusing filesystem root or local home directory as project root: {root}")

    repo_key_source = common_dir if (in_git and common_dir is not None) else root
    fingerprint = sha256(os.fsencode(repo_key_source)).hexdigest()[:16]
    return {
        "repo_root": root,
        "main_root": main_root,
        "rel_subdir": "" if rel == "." else rel,
        "in_git": in_git,
        "git_dir": git_dir,
        "common_dir": common_dir,
        "is_linked_worktree": is_linked_worktree,
        "repo_fingerprint": fingerprint,
    }


def resolve_project_files(repo_ctx: dict) -> tuple[dict | None, dict | None, dict | None]:
    """Load (.remote-run.toml, main .remote-run.local.toml if linked, checkout .remote-run.local.toml)."""
    root: Path = repo_ctx["repo_root"]
    main_root: Path | None = repo_ctx.get("main_root")
    shared_cfg = _load_project_toml(root / ".remote-run.toml", local=False)
    main_local: dict | None = None
    if repo_ctx["is_linked_worktree"] and main_root is not None and main_root != root:
        main_local = _load_project_toml(main_root / ".remote-run.local.toml", local=True)
    local_cfg = _load_project_toml(root / ".remote-run.local.toml", local=True)
    return shared_cfg, main_local, local_cfg


def derive_project_id(repo_ctx: dict, project_layers: list[tuple[str, dict]]) -> tuple[str, str]:
    for origin, layer in reversed(project_layers):
        if layer.get("project"):
            return layer["project"], origin
    main_root = repo_ctx.get("main_root")
    base_name = main_root.name if main_root is not None else repo_ctx["repo_root"].name
    fallback = "p-" + repo_ctx["repo_fingerprint"][:8]
    return sanitize_slug(base_name, fallback=fallback), "repo_dir"


def _resolve_workspace_info(
    repo_ctx: dict,
    host: dict,
    project_layers: list[tuple[str, dict]],
    *,
    workspace_override: str = "",
    inspect_dirty: bool = False,
    inspect_git_refs: bool = True,
) -> dict:
    repo_root: Path = repo_ctx["repo_root"]
    in_git: bool = repo_ctx["in_git"]
    is_linked: bool = repo_ctx["is_linked_worktree"]
    git_dir: Path | None = repo_ctx["git_dir"]
    common_dir: Path | None = repo_ctx["common_dir"]

    root_commit = ""
    git_commit = ""
    git_branch = ""
    git_dirty = False
    if in_git and inspect_git_refs:
        ok_rc, rc_out = git_query(["rev-list", "--max-parents=0", "HEAD"], cwd=repo_root)
        if ok_rc and rc_out:
            root_commit = sorted(rc_out.splitlines())[0][:8]
        ok_hd, hd_out = git_query(["rev-parse", "HEAD"], cwd=repo_root)
        if ok_hd and hd_out:
            git_commit = hd_out
        if inspect_dirty:
            ok_st, st_out = git_query(["status", "--porcelain"], cwd=repo_root)
            if ok_st:
                git_dirty = bool(st_out.strip())
        ok_br, br_out = git_query(["symbolic-ref", "--short", "HEAD"], cwd=repo_root)
        if ok_br and br_out:
            git_branch = br_out
        elif git_commit:
            git_branch = f"detached-{git_commit[:8]}"
        else:
            git_branch = "unborn"

    project_id, project_origin = derive_project_id(repo_ctx, project_layers)

    workspace_id = "default"
    ws_origin = "default"
    if workspace_override:
        workspace_id = identifier(workspace_override, "workspace")
        ws_origin = "cli"
    else:
        for origin, layer in reversed(project_layers):
            if in_git and is_linked and origin.startswith("main_local"):
                continue
            if layer.get("workspace"):
                workspace_id, ws_origin = layer["workspace"], origin
                break
        else:
            if in_git and is_linked and git_dir is not None and common_dir is not None:
                if not git_branch:
                    ok_br, br_out = git_query(["symbolic-ref", "--short", "HEAD"], cwd=repo_root)
                    git_branch = br_out if (ok_br and br_out) else ""
                wt_hash = sha256(os.fsencode(git_dir)).hexdigest()[:6]
                if git_branch and not git_branch.startswith("detached-") and git_branch != "unborn":
                    branch_slug = sanitize_slug(git_branch, fallback="branch")[:48]
                    workspace_id = f"wt-{branch_slug}-{wt_hash}"
                else:
                    workspace_id = f"wt-{wt_hash}"
                ws_origin = "worktree_branch"

    workdir = join_remote_path(host["root"], "projects", project_id, "workspaces", workspace_id)
    shared_dir = join_remote_path(host["root"], "projects", project_id, "shared")
    return {
        "project_id": project_id,
        "project_origin": project_origin,
        "project_label": project_id,
        "repo_fingerprint": repo_ctx["repo_fingerprint"],
        "workspace_id": workspace_id,
        "workspace_origin": ws_origin,
        "managed": True,
        "workdir": workdir,
        "shared_dir": shared_dir,
        "rel_subdir": repo_ctx["rel_subdir"],
        "in_git": in_git,
        "is_linked_worktree": is_linked,
        "root_commit": root_commit,
        "git_commit": git_commit,
        "git_branch": git_branch,
        "git_dirty": git_dirty,
    }


def _collect_project_layers(
    shared_cfg: dict | None,
    main_local: dict | None,
    local_cfg: dict | None,
    host_name: str,
) -> tuple[list[tuple[str, dict]], list[str]]:
    """Order project layers lowest -> highest so later layers cleanly override earlier ones."""
    layers: list[tuple[str, dict]] = []
    files: list[str] = []
    if shared_cfg is not None:
        files.append(shared_cfg["file"])
        layers.append(("project_toml", shared_cfg))
    for origin_prefix, cfg in (("main_local", main_local), ("project_local", local_cfg)):
        if cfg is None:
            continue
        files.append(cfg["file"])
        layers.append((origin_prefix, cfg))
        host_tbl = (cfg.get("hosts") or {}).get(host_name)
        if host_tbl:
            layers.append((f"{origin_prefix}.hosts.{host_name}", host_tbl))
    return layers, files


def resolve_effective_config(
    config_path: Path,
    *,
    repo_dir: Path | None = None,
    cli_host: str | None = None,
    workspace_override: str = "",
    cli_gpu_spec: dict | None = None,
    cli_venv: str = "",
    cli_paths: list[str] = (),
    cli_env: dict[str, str] | None = None,
    max_untracked_mib: int | None = None,
    inspect_dirty: bool = False,
    inspect_git_refs: bool = True,
    allow_ephemeral: bool = True,
    validate_gpus: bool = True,
    enforce_gpu_env: bool | None = None,
) -> dict:
    """Resolve 2-file config with single precedence rule: CLI > Project > Host."""
    default_host, hosts = load_hosts_config_optional(config_path)
    repo_ctx = resolve_repo_context(repo_dir) if repo_dir is not None else None
    shared_cfg, main_local, local_cfg = (
        resolve_project_files(repo_ctx) if repo_ctx is not None else (None, None, None)
    )
    project_host = (local_cfg or {}).get("host") or (main_local or {}).get("host") or None
    host, host_origin = select_host_from_catalog(
        default_host,
        hosts,
        cli_host=cli_host,
        project_host=project_host,
        allow_ephemeral=allow_ephemeral,
    )

    project_layers, project_files = _collect_project_layers(shared_cfg, main_local, local_cfg, host["name"])
    files_loaded = ([str(config_path)] if config_path.is_file() else []) + project_files

    ws_info = (
        _resolve_workspace_info(
            repo_ctx,
            host,
            project_layers,
            workspace_override=workspace_override,
            inspect_dirty=inspect_dirty,
            inspect_git_refs=inspect_git_refs,
        )
        if repo_ctx is not None
        else None
    )

    # GPU selection: CLI > Project > default none
    gpu_spec = {"mode": "none", "indices": [], "count": 0}
    gpu_origin = "default_cpu"
    if cli_gpu_spec is not None:
        gpu_spec, gpu_origin = dict(cli_gpu_spec), "cli"
    else:
        for origin, layer in reversed(project_layers):
            if "gpu_spec" in layer:
                gpu_spec, gpu_origin = dict(layer["gpu_spec"]), origin
                break
    declared_gpus = host.get("gpus")
    if validate_gpus and declared_gpus is not None:
        if gpu_spec["mode"] == "explicit":
            for idx in gpu_spec["indices"]:
                if idx not in declared_gpus:
                    raise ValueError(
                        f"Requested GPU {idx} (from {gpu_origin}) is not in hosts.{host['name']}.gpus {declared_gpus}"
                    )
        elif gpu_spec["mode"] == "auto":
            if not declared_gpus:
                raise ValueError(f"Host {host['name']!r} is configured as CPU-only (gpus = [])")
            if gpu_spec["count"] > len(declared_gpus):
                raise ValueError(
                    f"Requested {gpu_spec['count']} GPUs on {host['name']!r}, but only {len(declared_gpus)} declared"
                )

    gpu_managed = declared_gpus != [] or gpu_spec["mode"] in ("explicit", "auto")
    check_gpu_env = gpu_managed if enforce_gpu_env is None else bool(enforce_gpu_env)

    # Venv selection: CLI > Project
    venv = ""
    venv_origin = ""
    if cli_venv:
        venv = validate_path_entry(cli_venv, "invocation.venv", allow_relative=repo_ctx is not None)
        venv_origin = "cli"
    else:
        for origin, layer in reversed(project_layers):
            if layer.get("venv"):
                venv, venv_origin = layer["venv"], origin
                break

    # PATH layers highest -> lowest: CLI > project layers (top to bottom) > host (venv prepended on worker)
    norm_cli_paths = [
        validate_path_entry(p, "invocation.path", allow_relative=repo_ctx is not None)
        for p in cli_paths
    ]
    path_layers: list[dict] = [{"source": "invocation", "entry": p, "allow_pending": False} for p in norm_cli_paths]
    for origin, layer in reversed(project_layers):
        allow_rel = origin == "project_toml"
        for entry in layer.get("path") or ():
            path_layers.append({
                "source": origin,
                "entry": entry,
                "allow_pending": allow_rel or not (entry.startswith("/") or entry.startswith("~")),
            })
    for entry in host["path"]:
        path_layers.append({"source": "host", "entry": entry, "allow_pending": False})

    # Env merge lowest -> highest: host < project layers < CLI
    if check_gpu_env and gpu_spec["mode"] == "none" and isinstance(cli_env, dict) and "CUDA_VISIBLE_DEVICES" in cli_env:
        raise ValueError(
            'invocation.env cannot set CUDA_VISIBLE_DEVICES; --gpu none already isolates '
            'CUDA_VISIBLE_DEVICES="" on this GPU host (remove -e CUDA_VISIBLE_DEVICES)'
        )
    norm_cli_env = check_env_map(cli_env or {}, "invocation.env", reject_reserved=True, gpu_managed=check_gpu_env)
    config_env: dict[str, str] = {}
    env_origins: dict[str, str] = {}
    for k, v in host["env"].items():
        if check_gpu_env and k == "CUDA_VISIBLE_DEVICES":
            raise ValueError(f"hosts.{host['name']}.env cannot set CUDA_VISIBLE_DEVICES on a GPU-managed host; use --gpu")
        config_env[k] = v
        env_origins[k] = "host"
    for origin, layer in project_layers:
        env_map = layer.get("env") or {}
        if check_gpu_env and "CUDA_VISIBLE_DEVICES" in env_map:
            raise ValueError(f"{origin}.env cannot set CUDA_VISIBLE_DEVICES on a GPU-managed run; use --gpu")
        for k, v in env_map.items():
            config_env[k] = v
            env_origins[k] = origin
    for k in norm_cli_env:
        env_origins[k] = "invocation"

    # Sync policy merge (lowest -> highest across project layers)
    sync_exclude: list[str] = []
    sync_preserve: list[str] = []
    sync_shared: list[str] = []
    sync_max_untracked = 256
    for _, layer in project_layers:
        sync_tbl = layer.get("sync") or {}
        if "exclude" in sync_tbl:
            for pat in sync_tbl["exclude"]:
                if pat not in sync_exclude:
                    sync_exclude.append(pat)
        if "preserve" in sync_tbl:
            sync_preserve = list(sync_tbl["preserve"])
        if "shared" in sync_tbl:
            sync_shared = list(sync_tbl["shared"])
        if "max_untracked_mib" in sync_tbl:
            sync_max_untracked = sync_tbl["max_untracked_mib"]
    if sync_shared and sync_preserve:
        _check_no_overlaps(sync_shared + sync_preserve, "merged [sync].shared and [sync].preserve")
    eff_max_untracked = max_untracked_mib if max_untracked_mib is not None else sync_max_untracked
    if isinstance(eff_max_untracked, bool) or not isinstance(eff_max_untracked, int) or eff_max_untracked < 0:
        raise ValueError("max_untracked_mib must be a non-negative integer")

    return {
        "config_path": str(config_path),
        "config_present": config_path.is_file(),
        "files_loaded": files_loaded,
        "host": host,
        "host_origin": host_origin,
        "repo_ctx": repo_ctx,
        "workspace": ws_info,
        "gpu_spec": gpu_spec,
        "gpu_origin": gpu_origin,
        "venv": venv,
        "venv_origin": venv_origin,
        "path_layers": path_layers,
        "config_env": config_env,
        "invocation_env": norm_cli_env,
        "env_origins": env_origins,
        "sync_policy": {
            "exclude": sync_exclude,
            "preserve": sync_preserve,
            "shared": sync_shared,
            "max_untracked_mib": eff_max_untracked,
        },
    }


def redact_config_view(resolved: dict) -> dict:
    """Public redacted representation returned by `remote-run config`."""
    host = resolved["host"]
    ws = resolved["workspace"]
    return {
        "config_path": resolved["config_path"],
        "config_present": resolved["config_present"],
        "files_loaded": resolved["files_loaded"],
        "repo_root": str(resolved["repo_ctx"]["repo_root"]) if resolved["repo_ctx"] else None,
        "host": {
            "name": host["name"],
            "origin": resolved["host_origin"],
            "ssh": host["ssh"],
            "port": host["port"],
            "root": host["root"],
            "ssh_mux": host.get("ssh_mux", DEFAULT_SSH_MUX),
            "gpus": host.get("gpus"),
            "note": host.get("note", ""),
            "ephemeral": bool(host.get("ephemeral")),
        },
        "workspace": ws,
        "gpus": format_gpu_spec(resolved["gpu_spec"]),
        "gpu_spec": resolved["gpu_spec"],
        "gpu_origin": resolved["gpu_origin"],
        "venv": resolved["venv"] or None,
        "venv_origin": resolved["venv_origin"] or None,
        "path_layers": [
            *(
                [{"source": f"{resolved['venv_origin']}.venv", "entry": f"{resolved['venv'].rstrip('/')}/bin"}]
                if resolved["venv"] else []
            ),
            *[{"source": item["source"], "entry": item["entry"]} for item in resolved["path_layers"]],
            {"source": "ssh_base", "entry": "<remote noninteractive SSH PATH>"},
        ],
        "env_keys": {k: {"origin": o, "value": "<redacted>"} for k, o in sorted(resolved["env_origins"].items())},
        "sync": resolved["sync_policy"],
    }
