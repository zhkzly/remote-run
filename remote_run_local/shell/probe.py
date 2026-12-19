"""Zero-footprint POSIX capability probe, unified capability schema, and shell doctor shaping."""
from __future__ import annotations

import math
import time

from remote_run_local import transport
from remote_run_local.core import validate_check_path_spec, validate_path_entry
from remote_run_local.shell.protocol import (
    SHELL_COMMAND_SH,
    _decode_stderr,
    _decode_stdout,
    _json_safe_text,
)
from remote_run_local.shell.wrapper import _remote_path_expr, _shell_quote
from remote_run_local.shell.windows import _probe_windows, windows_capabilities


def _empty_tools() -> dict:
    return {
        "sh": None, "bash": None, "tmux": None, "rsync": None, "python3": None,
        "env": None, "wc": None, "timeout": None, "nvidia_smi": None, "env0": False,
        "env -0": False, "nvidia-smi": None,
    }


def _emit_probe_header(add, paths: list[str]) -> None:
    add("LC_ALL=C; export LC_ALL")
    add("IFS=' \t\n'")
    if paths:
        expr_parts = [_remote_path_expr(p) for p in paths]
        add("PATH=" + ":".join(expr_parts) + ':"$PATH"')
        add("export PATH")
    add("__rr_tab='\t'")
    add("__rr_nl='\n'")
    add("__rr_sanitize() {")
    add("  case \"$1\" in")
    add("    *\"$__rr_tab\"*|*\"$__rr_nl\"*)")
    add("      __rr_v=$(printf '%s' \"$1\" | tr '\\t\\r\\n' '   ' 2>/dev/null || printf '%s' \"$1\")")
    add("      ;;")
    add("    *) __rr_v=$1 ;;")
    add("  esac")
    add("}")
    add("__rr_emit() { __rr_sanitize \"$2\"; printf 'RR\\t%s\\t%s\\n' \"$1\" \"$__rr_v\"; }")
    add("__rr_emit begin 1")


def _emit_probe_identity(add) -> None:
    add("__rr_un=$(uname -snrm 2>/dev/null)")
    add("set -f; set -- $__rr_un; set +f")
    add("if [ \"$#\" -ge 4 ]; then")
    add("  __rr_u=$1; __rr_host=$2; __rr_r=$3; __rr_m=$4")
    add("else")
    add("  __rr_u=$(uname -s 2>/dev/null)")
    add("  __rr_r=$(uname -r 2>/dev/null)")
    add("  __rr_m=$(uname -m 2>/dev/null)")
    add("  __rr_host=$(uname -n 2>/dev/null)")
    add("fi")
    add("__rr_user=$(id -un 2>/dev/null)")
    add("__rr_emit uname_s \"$__rr_u\"")
    add("__rr_emit uname_r \"$__rr_r\"")
    add("__rr_emit arch \"$__rr_m\"")
    add("__rr_emit hostname \"$__rr_host\"")
    add("__rr_emit user \"$__rr_user\"")
    add("__rr_emit home \"$HOME\"")
    add("__rr_os=''")
    add("if [ -r /etc/os-release ]; then")
    add("  while IFS='=' read -r __k __v; do")
    add("    if [ \"$__k\" = 'PRETTY_NAME' ]; then")
    add("      __rr_os=$__v")
    add("      __rr_os=${__rr_os#\\\"}; __rr_os=${__rr_os%\\\"}")
    add("      __rr_os=${__rr_os#\\'}; __rr_os=${__rr_os%\\'}")
    add("      break")
    add("    fi")
    add("  done < /etc/os-release")
    add("fi")
    add("[ -n \"$__rr_os\" ] || __rr_os=\"$__rr_u $__rr_r\"")
    add("__rr_emit os_name \"$__rr_os\"")
    add("__rr_wsl=0")
    add("if [ -r /proc/version ]; then")
    add("  __rr_pv=''")
    add("  IFS= read -r __rr_pv < /proc/version 2>/dev/null")
    add("  case \"$__rr_pv\" in *Microsoft*|*microsoft*|*WSL*) __rr_wsl=1 ;; esac")
    add("fi")
    add("__rr_emit is_wsl \"$__rr_wsl\"")


def _emit_probe_tools(add) -> None:
    add("__rr_envp=$(command -v env 2>/dev/null)")
    add("case \"$__rr_envp\" in /*) ;; *) __rr_envp='' ;; esac")
    add("__rr_emit tool.env \"$__rr_envp\"")
    add("__rr_wcp=$(command -v wc 2>/dev/null)")
    add("case \"$__rr_wcp\" in /*) ;; *) __rr_wcp='' ;; esac")
    add("__rr_emit tool.wc \"$__rr_wcp\"")
    add("__rr_py=''")
    add("for __rr_t in sh bash tmux rsync python3 timeout nvidia-smi; do")
    add("  __rr_p=$(command -v \"$__rr_t\" 2>/dev/null)")
    add("  case \"$__rr_p\" in /*) ;; *) __rr_p='' ;; esac")
    add("  [ \"$__rr_t\" = python3 ] && __rr_py=$__rr_p")
    add("  __rr_emit \"tool.$__rr_t\" \"$__rr_p\"")
    add("done")
    add("__rr_env0=unsupported")
    add("if [ -n \"$__rr_envp\" ] && [ -x \"$__rr_envp\" ]; then")
    add("  if \"$__rr_envp\" -0 >/dev/null 2>&1; then __rr_env0=ok; fi")
    add("fi")
    add("__rr_emit env0 \"$__rr_env0\"")
    add("__rr_py_ver=''")
    add("if [ -n \"$__rr_py\" ]; then")
    add("  __rr_py_ver=$(\"$__rr_py\" -I -B -V 2>&1)")
    add("  __rr_py_ver=${__rr_py_ver#Python }")
    add("  __rr_py_ver=${__rr_py_ver%% *}")
    add("fi")
    add("__rr_emit python_version \"$__rr_py_ver\"")
    add("__rr_n=''")
    add("if command -v nproc >/dev/null 2>&1; then __rr_n=$(nproc 2>/dev/null); fi")
    add("if [ -z \"$__rr_n\" ]; then __rr_n=$(getconf _NPROCESSORS_ONLN 2>/dev/null); fi")
    add("if [ -z \"$__rr_n\" ]; then case \"$__rr_u\" in Darwin) __rr_n=$(sysctl -n hw.ncpu 2>/dev/null) ;; esac; fi")
    add("__rr_emit cpu_count \"$__rr_n\"")
    add("__rr_mt=0; __rr_ma=0")
    add("if [ -r /proc/meminfo ]; then")
    add("  while read -r __k __v __rest; do")
    add("    case \"$__k\" in MemTotal:) __rr_mt=$__v ;; MemAvailable:) __rr_ma=$__v ;; esac")
    add("  done < /proc/meminfo")
    add("elif [ \"$__rr_u\" = 'Darwin' ]; then")
    add("  __rr_mt=$(sysctl -n hw.memsize 2>/dev/null)")
    add("fi")
    add("__rr_emit mem_total_kb \"$__rr_mt\"")
    add("__rr_emit mem_avail_kb \"$__rr_ma\"")
    add("__rr_load=''")
    add("if [ -r /proc/loadavg ]; then read -r __l1 __l2 __l3 __rest < /proc/loadavg 2>/dev/null; __rr_load=\"$__l1 $__l2 $__l3\"; fi")
    add("if [ -z \"$__rr_load\" ]; then __rr_load=$(sysctl -n vm.loadavg 2>/dev/null); fi")
    add("__rr_emit loadavg \"$__rr_load\"")
    add("if command -v df >/dev/null 2>&1; then")
    add("  __rr_dfc=0")
    add("  df -Pk 2>/dev/null | while IFS= read -r __line; do")
    add("    __rr_emit fs \"$__line\"")
    add("    __rr_dfc=$((__rr_dfc + 1))")
    add("    [ \"$__rr_dfc\" -ge 128 ] && break")
    add("  done")
    add("fi")


def _emit_probe_root_inspection(add, root_cfg: str) -> None:
    add(f"__rr_root={_remote_path_expr(root_cfg)}")
    add("__rr_root_norm=$__rr_root")
    add("while [ \"$__rr_root_norm\" != \"/\" ] && [ \"${__rr_root_norm%/}\" != \"$__rr_root_norm\" ]; do __rr_root_norm=${__rr_root_norm%/}; done")
    add("__rr_home_norm=$HOME")
    add("while [ \"$__rr_home_norm\" != \"/\" ] && [ \"${__rr_home_norm%/}\" != \"$__rr_home_norm\" ]; do __rr_home_norm=${__rr_home_norm%/}; done")
    add("__rr_emit root_resolved \"$__rr_root_norm\"")
    add("__rr_root_state=unknown")
    add("__rr_root_error=''")
    add("__rr_root_unsafe=0")
    add("if [ -z \"$__rr_root_norm\" ] || [ \"$__rr_root_norm\" = \"/\" ] || [ \"$__rr_root_norm\" = \"$__rr_home_norm\" ]; then __rr_root_unsafe=1; fi")
    add("if [ \"$__rr_root_unsafe\" = \"0\" ]; then")
    add("  case \"$__rr_home_norm/\" in")
    add("    \"$__rr_root_norm\"/?*) __rr_root_unsafe=1 ;;")
    add("  esac")
    add("fi")
    add("__rr_root_symlink=0")
    add("__rr_root_walk=$__rr_root_norm")
    add("while [ -n \"$__rr_root_walk\" ] && [ \"$__rr_root_walk\" != \"/\" ]; do")
    add("  if [ -L \"$__rr_root_walk\" ]; then __rr_root_symlink=1; break; fi")
    add("  __rr_root_next=${__rr_root_walk%/*}")
    add("  [ \"$__rr_root_next\" = \"$__rr_root_walk\" ] && break")
    add("  __rr_root_walk=$__rr_root_next")
    add("  [ -n \"$__rr_root_walk\" ] || __rr_root_walk=/")
    add("done")
    add("__rr_marker=\"$__rr_root_norm/.remote-run-root.json\"")
    add("if [ \"$__rr_root_unsafe\" = \"1\" ]; then")
    add("  __rr_root_state=invalid")
    add("  __rr_root_error='refusing unsafe remote root (cannot be /, remote $HOME, or an ancestor of $HOME)'")
    add("elif [ \"$__rr_root_symlink\" = \"1\" ]; then")
    add("  __rr_root_state=invalid; __rr_root_error='remote root path contains a symlink'")
    add("elif [ -L \"$__rr_marker\" ]; then")
    add("  __rr_root_state=invalid; __rr_root_error='invalid v2 ownership marker: symlink'")
    add("elif [ -e \"$__rr_marker\" ]; then")
    add("  if [ -f \"$__rr_marker\" ] && [ -O \"$__rr_marker\" ] && [ -s \"$__rr_marker\" ]; then")
    add("    __rr_marker_text=''; __rr_ml=0")
    add("    while IFS= read -r __rr_mline || [ -n \"$__rr_mline\" ]; do")
    add("      __rr_marker_text=\"$__rr_marker_text$__rr_mline \"")
    add("      __rr_ml=$((__rr_ml + 1))")
    add("      [ \"$__rr_ml\" -ge 32 ] && break")
    add("    done < \"$__rr_marker\"")
    add("    __rr_m_ok=0")
    add("    case \"$__rr_marker_text\" in")
    add('      *"\\"schema_version\\": 2"[!0-9]*|*"\\"schema_version\\":2"[!0-9]*)')
    add('        case "$__rr_marker_text" in *"\\"created_at\\":"*) __rr_m_ok=1 ;; esac ;;')
    add("    esac")
    add("    if [ \"$__rr_m_ok\" = \"1\" ]; then __rr_root_state=ready; else __rr_root_state=invalid; __rr_root_error='invalid v2 ownership marker: schema'; fi")
    add("  else")
    add("    __rr_root_state=invalid; __rr_root_error='invalid v2 ownership marker: not a regular user-owned file'")
    add("  fi")
    add("elif [ -e \"$__rr_root_norm\" ]; then")
    add("  if [ -d \"$__rr_root_norm\" ]; then")
    add("    if ls -A \"$__rr_root_norm\" 2>/dev/null | { IFS= read -r __rr_first; [ -n \"$__rr_first\" ]; }; then __rr_root_state=invalid; __rr_root_error='non-empty unmanaged remote root'; else __rr_root_state=pending; fi")
    add("  else __rr_root_state=invalid; __rr_root_error='configured root is not a directory'; fi")
    add("else")
    add("  __rr_root_state=pending")
    add("fi")
    add("if [ \"$__rr_root_state\" = \"pending\" ]; then")
    add("  __rr_anc=$__rr_root_norm")
    add("  while [ ! -e \"$__rr_anc\" ] && [ \"$__rr_anc\" != \"/\" ]; do")
    add("    __rr_anc_next=${__rr_anc%/*}")
    add("    [ \"$__rr_anc_next\" = \"$__rr_anc\" ] && break")
    add("    __rr_anc=$__rr_anc_next")
    add("    [ -n \"$__rr_anc\" ] || __rr_anc=/")
    add("  done")
    add("  if [ ! -d \"$__rr_anc\" ] || [ ! -w \"$__rr_anc\" ] || [ ! -x \"$__rr_anc\" ]; then")
    add("    __rr_root_state=invalid")
    add("    __rr_root_error=\"candidate root directory/parent $__rr_anc is not writable\"")
    add("  fi")
    add("fi")
    add("__rr_emit root_state \"$__rr_root_state\"")
    add("__rr_emit root_error \"$__rr_root_error\"")


def _emit_probe_check_cmd_script(add, check_cmds: list[str] | tuple[str, ...]) -> None:
    add("__rr_check_cmd() {")
    add("  __s=$1")
    add("  __kind=bare_name; __res=''; __ok=0; __reason=not_found_in_path")
    add("  case \"$__s\" in")
    add("    */*|~*)")
    add("      __kind=literal_path")
    add("      case \"$__s\" in")
    add("        '~') __res=$HOME ;;")
    add("        '~/'*) __res=\"$HOME/${__s#~/}\" ;;")
    add("        '~'*) __res=''; __reason=unsupported_tilde_user ;;")
    add("        *) __res=$__s ;;")
    add("      esac")
    add("      if [ -n \"$__res\" ]; then")
    add("        if [ -e \"$__res\" ]; then")
    add("          if [ -f \"$__res\" ]; then")
    add("            if [ -x \"$__res\" ]; then __ok=1; __reason=ok; else __reason=not_executable; fi")
    add("          else __reason=not_regular_file; fi")
    add("        else __reason=not_found; fi")
    add("      fi")
    add("      ;;")
    add("    *)")
    add("      __p=$(command -v \"$__s\" 2>/dev/null)")
    add("      case \"$__p\" in /*) __ok=1; __reason=ok; __res=$__p ;; *) __res=''; __ok=0; __reason=not_found_in_path ;; esac")
    add("      ;;")
    add("  esac")
    add("  __rr_sanitize \"$__s\"; __cs=$__rr_v")
    add("  __rr_sanitize \"$__res\"; __cr=$__rr_v")
    add("  printf 'RR\\tcmd\\t%s\\t%s\\t%s\\t%s\\t%s\\n' \"$__cs\" \"$__ok\" \"$__cr\" \"$__reason\" \"$__kind\"")
    add("}")
    for spec in check_cmds:
        if not isinstance(spec, str) or not spec or any(ord(c) < 32 for c in spec):
            raise ValueError(f"Invalid command probe {spec!r}")
        add(f"__rr_check_cmd {_shell_quote(spec)}")


def _emit_probe_check_path_script(add, check_paths: list | tuple) -> None:
    add("__rr_check_path() {")
    add("  __inp=$1; __target=$2")
    add("  __ok=0; __exists=0; __kind=missing; __reason=missing; __nonempty=0")
    add("  if [ -L \"$__target\" ] && [ ! -e \"$__target\" ]; then")
    add("    __kind=broken_symlink; __reason=broken_symlink")
    add("  elif [ -e \"$__target\" ]; then")
    add("    __exists=1")
    add("    if [ -d \"$__target\" ]; then")
    add("      __kind=dir")
    add("      if [ -r \"$__target\" ] && [ -x \"$__target\" ]; then")
    add("        if ls -A \"$__target\" 2>/dev/null | { IFS= read -r __rr_first; [ -n \"$__rr_first\" ]; }; then __ok=1; __nonempty=1; __reason=ok; else __reason=empty_dir; fi")
    add("      else __reason=unreadable; fi")
    add("    elif [ -f \"$__target\" ]; then")
    add("      __kind=file")
    add("      if [ -r \"$__target\" ]; then __ok=1; __reason=ok; else __reason=unreadable; fi")
    add("    else __kind=other; __reason=not_file_or_dir; fi")
    add("  fi")
    add("  __rr_sanitize \"$__inp\"")
    add("  printf 'RR\\tpath\\t%s\\t%s\\t%s\\t%s\\t%s\\t%s\\n' \"$__rr_v\" \"$__ok\" \"$__exists\" \"$__kind\" \"$__reason\" \"$__nonempty\"")
    add("}")
    for item in check_paths:
        if isinstance(item, dict):
            label = str(item.get("input", ""))
            if item.get("error"):
                reason = str(item["error"])
                add("printf 'RR\\tpath\\t%s\\t0\\t0\\tmissing\\t%s\\t0\\n' " + _shell_quote(label) + " " + _shell_quote(reason))
                continue
            resolved = str(item.get("resolved") or item.get("path") or "")
            if not resolved:
                add("printf 'RR\\tpath\\t%s\\t0\\t0\\tmissing\\tmissing\\t0\\n' " + _shell_quote(label))
                continue
            add(f"__rr_check_path {_shell_quote(label)} {_remote_path_expr(resolved)}")
        elif isinstance(item, str):
            validate_check_path_spec(item)
            if item.startswith("shared:") or item.startswith("workspace:"):
                add("printf 'RR\\tpath\\t%s\\t0\\t0\\tmissing\\tmanaged_workspace_unavailable\\t0\\n' " + _shell_quote(item))
            elif item.startswith("env:"):
                add("printf 'RR\\tpath\\t%s\\t0\\t0\\tmissing\\tenv_unresolved\\t0\\n' " + _shell_quote(item))
            else:
                add(f"__rr_check_path {_shell_quote(item)} {_remote_path_expr(item)}")
        else:
            raise ValueError(f"Invalid check_path entry: {item!r}")


def _build_probe_script(
    root_cfg: str,
    paths: list[str],
    check_cmds: list[str] | tuple[str, ...] = (),
    check_paths: list | tuple = (),
) -> bytes:
    lines: list[str] = []
    add = lines.append
    _emit_probe_header(add, paths)
    _emit_probe_identity(add)
    _emit_probe_tools(add)
    _emit_probe_root_inspection(add, root_cfg)
    _emit_probe_check_cmd_script(add, check_cmds)
    _emit_probe_check_path_script(add, check_paths)
    add("__rr_emit end 1")
    return ("\n".join(lines) + "\n").encode("utf-8", "surrogateescape")


def _parse_int(value: str, default: int = 0) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def _parse_probe_output(stdout_text: str) -> dict:
    keyvals: dict[str, str] = {}
    fs_lines: list[str] = []
    cmd_rows: list[dict] = []
    path_rows: list[dict] = []
    seen_begin = False
    seen_end = False
    for raw_line in stdout_text.split("\n"):
        line = raw_line.rstrip("\r")
        if not line.startswith("RR\t"):
            continue
        parts = [p.replace("\r", " ") for p in line.split("\t")]
        tag = parts[1] if len(parts) > 1 else ""
        if tag == "begin":
            seen_begin = True
        elif tag == "end":
            seen_end = True
        elif tag == "fs":
            if len(parts) > 2:
                fs_lines.append(parts[2])
        elif tag == "cmd" and len(parts) >= 7:
            cmd_rows.append({
                "input": parts[2],
                "ok": parts[3] == "1",
                "resolved": parts[4] or None,
                "reason": parts[5],
                "kind": parts[6],
            })
        elif tag == "path" and len(parts) >= 8:
            row = {
                "input": parts[2],
                "ok": parts[3] == "1",
                "exists": parts[4] == "1",
                "kind": parts[5],
                "reason": parts[6],
                "non_empty": parts[7] == "1",
            }
            if row["kind"] != "dir":
                row.pop("non_empty", None)
            path_rows.append(row)
        else:
            if len(parts) >= 3:
                keyvals[tag] = parts[2]
    return {
        "complete": seen_begin and seen_end,
        "keyvals": keyvals,
        "fs_lines": fs_lines,
        "cmd_rows": cmd_rows,
        "path_rows": path_rows,
    }


def _filesystems_from_df(lines: list[str], *, is_wsl: bool = False) -> list[dict]:
    seen: set[str] = set()
    out: list[dict] = []
    for line in lines:
        parts = line.split()
        if len(parts) < 6 or parts[0] == "Filesystem":
            continue
        device, blocks, used, avail, capacity = parts[:5]
        mount = " ".join(parts[5:])
        if mount.startswith(("/proc", "/sys", "/dev", "/run", "/snap")):
            continue
        if mount in seen:
            continue
        seen.add(mount)
        total_blocks = _parse_int(blocks)
        free_blocks = _parse_int(avail)
        if total_blocks <= 0:
            continue
        out.append({
            "mount": mount,
            "fstype": "",
            "device": device,
            "total_gib": round(total_blocks / (1024.0 * 1024.0), 1),
            "free_gib": round(free_blocks / (1024.0 * 1024.0), 1),
            "is_wsl_drvfs": bool(is_wsl and mount.startswith("/mnt/")),
        })
    out.sort(key=lambda x: (-x["free_gib"], x["mount"]))
    return out[:16]


def build_capabilities(
    *,
    platform: str = "unknown",
    os_family: str = "unknown",
    os_name: str = "",
    arch: str = "",
    hostname: str = "",
    user: str = "",
    home: str = "",
    shell_ready: bool = False,
    managed_ready: bool = False,
    worker_ok: bool = False,
    tools: dict | None = None,
    missing_managed_tools: list[str] | tuple[str, ...] | None = None,
    python_version: str = "",
    resources: dict | None = None,
    root_state: str = "unknown",
    root_error: str = "",
    root_resolved: str = "",
    root_cfg: str = "",
    root_validation: str = "shell_advisory",
    complete: bool = False,
    truncated: bool = False,
    notes: list[str] | None = None,
    default_shell_hint: str = "",
    commands: list[dict] | None = None,
    path_checks: list[dict] | None = None,
    available_shells: dict | None = None,
    windows: dict | None = None,
    error: str = "",
) -> dict:
    """Build the single canonical host capability/health skeleton used by every probe tier."""
    caps: dict = {
        "platform": platform,
        "os_family": os_family,
        "os_name": os_name,
        "arch": arch,
        "hostname": hostname,
        "user": user,
        "home": home,
        "shell_ready": bool(shell_ready),
        "managed_ready": bool(managed_ready),
        "worker_ok": bool(worker_ok),
        "tools": dict(tools) if tools is not None else _empty_tools(),
        "missing_managed_tools": list(missing_managed_tools or []),
        "python_version": python_version,
        "resources": dict(resources) if resources is not None else {},
        "root_state": root_state,
        "root_error": root_error,
        "root_resolved": root_resolved,
        "root_cfg": root_cfg,
        "root_validation": root_validation,
        "complete": bool(complete),
        "truncated": bool(truncated),
        "notes": list(notes or []),
        "default_shell_hint": default_shell_hint,
    }
    if commands:
        caps["commands"] = list(commands)
        caps["failed_commands"] = [r["input"] for r in commands if not r["ok"]]
    if path_checks:
        caps["path_checks"] = list(path_checks)
        caps["missing_paths"] = [r["input"] for r in path_checks if not r["ok"]]
    if available_shells is not None:
        caps["available_shells"] = available_shells
    if windows is not None:
        caps["windows"] = windows
    if error:
        caps["error"] = error
    return caps


def _build_posix_capabilities(parsed: dict, root_cfg: str) -> dict:
    kv = parsed["keyvals"]
    uname_s = kv.get("uname_s", "")
    uname_l = uname_s.lower()
    is_wsl = kv.get("is_wsl", "0") == "1"
    if any(uname_l.startswith(p) for p in ("mingw", "msys", "cygwin")):
        os_family = "windows"
    elif uname_s == "Darwin" or uname_l == "darwin":
        os_family = "darwin"
    elif uname_s == "Linux" or uname_l == "linux":
        os_family = "wsl2" if is_wsl else "linux"
    else:
        os_family = "unknown"
    platform = "windows" if os_family == "windows" else "posix"
    os_name = kv.get("os_name", "") or (f"{uname_s} {kv.get('uname_r', '')}".strip() if uname_s else "")
    raw_tools = {
        "sh": kv.get("tool.sh") or None,
        "bash": kv.get("tool.bash") or None,
        "tmux": kv.get("tool.tmux") or None,
        "rsync": kv.get("tool.rsync") or None,
        "python3": kv.get("tool.python3") or None,
        "env": kv.get("tool.env") or None,
        "wc": kv.get("tool.wc") or None,
        "timeout": kv.get("tool.timeout") or None,
        "nvidia_smi": kv.get("tool.nvidia-smi") or None,
    }
    env0_ok = kv.get("env0", "unsupported") == "ok"
    tools = {
        **raw_tools,
        "env0": env0_ok,
        "env -0": env0_ok,
        "nvidia-smi": raw_tools.get("nvidia_smi"),
    }
    py_ver = kv.get("python_version", "").strip()
    if py_ver.startswith("Python "):
        py_ver = py_ver[len("Python "):].split()[0]
    py_tuple: tuple[int, ...] = ()
    if py_ver:
        try:
            py_tuple = tuple(int(x) for x in py_ver.split(".")[:2])
        except ValueError:
            py_tuple = ()
    worker_ok = bool(py_ver) and py_tuple >= (3, 8)
    shell_ready = platform == "posix" and parsed["complete"]
    missing_managed = [t for t in ("bash", "tmux", "rsync") if not raw_tools.get(t)]
    if not worker_ok:
        missing_managed.append("python3>=3.8")
    managed_ready = bool(shell_ready and not missing_managed)
    resources = _probe_resources(kv, parsed["fs_lines"], uname_s, is_wsl)
    notes: list[str] = []
    if platform == "posix" and not managed_ready:
        if missing_managed:
            notes.append("shell-only POSIX host: missing managed tooling: " + ", ".join(missing_managed))
    if os_family == "wsl2":
        notes.append("WSL2 detected")
    windows = None
    default_shell_hint = "gitbash" if os_family == "windows" else ""
    if platform == "windows":
        shell_ready = False
        managed_ready = False
        notes = ["Windows (MSYS/MINGW/CYGWIN) host detected; Phase 2 support pending"]
        windows = {
            "os_env": "",
            "ver": f"{uname_s} {kv.get('uname_r', '')}".strip(),
            "powershell_version": None,
            "pwsh_version": None,
            "default_shell_hint": "gitbash",
            "source": "posix-msys",
            "uname": uname_s,
        }
    root_resolved = kv.get("root_resolved", root_cfg)
    return build_capabilities(
        platform=platform,
        os_family=os_family,
        os_name=os_name,
        arch=kv.get("arch", ""),
        hostname=kv.get("hostname", ""),
        user=kv.get("user", ""),
        home=kv.get("home", ""),
        shell_ready=shell_ready,
        managed_ready=managed_ready,
        worker_ok=worker_ok,
        tools=tools,
        missing_managed_tools=missing_managed,
        python_version=py_ver,
        resources=resources,
        root_state=kv.get("root_state", "unknown"),
        root_error=kv.get("root_error", ""),
        root_resolved=_json_safe_text(root_resolved),
        root_cfg=root_cfg,
        root_validation="shell_advisory",
        complete=bool(parsed["complete"]),
        truncated=False,
        notes=notes,
        default_shell_hint=default_shell_hint,
        commands=parsed["cmd_rows"],
        path_checks=parsed["path_rows"],
        windows=windows,
    )


def _probe_resources(kv: dict, fs_lines: list[str], uname_s: str, is_wsl: bool) -> dict:
    cpu_count = _parse_int(kv.get("cpu_count", "0")) or None
    loadavg_raw = kv.get("loadavg", "").strip()
    loadavg: list[float] = []
    for tok in loadavg_raw.replace("{", " ").replace("}", " ").split():
        try:
            loadavg.append(float(tok))
        except ValueError:
            pass
        if len(loadavg) >= 3:
            break
    mem_total_kb = _parse_int(kv.get("mem_total_kb", "0"))
    mem_avail_kb = _parse_int(kv.get("mem_avail_kb", "0"))
    if uname_s == "Darwin" and mem_total_kb > 0:
        # hw.memsize is bytes on Darwin
        mem_total_kb = mem_total_kb // 1024
    ram_total_gib = round(mem_total_kb / (1024.0 * 1024.0), 1) if mem_total_kb > 0 else None
    ram_available_gib = round(mem_avail_kb / (1024.0 * 1024.0), 1) if mem_avail_kb > 0 else None
    return {
        "cpu_count": cpu_count,
        "loadavg": loadavg,
        "ram_total_gib": ram_total_gib,
        "ram_available_gib": ram_available_gib,
        "filesystems": _filesystems_from_df(fs_lines, is_wsl=is_wsl),
    }


def _probe_incomplete_capabilities(root_cfg: str, *, truncated: bool, notes: list[str], error: str = "") -> dict:
    return build_capabilities(
        platform="unknown",
        os_family="unknown",
        os_name="",
        arch="",
        hostname="",
        user="",
        home="",
        shell_ready=False,
        managed_ready=False,
        worker_ok=False,
        complete=False,
        truncated=truncated,
        tools=_empty_tools(),
        missing_managed_tools=["bash", "tmux", "rsync", "python3>=3.8"],
        python_version="",
        resources={},
        root_state="unknown",
        root_error="",
        root_resolved=_json_safe_text(root_cfg),
        root_cfg=root_cfg,
        root_validation="shell_advisory",
        notes=notes,
        default_shell_hint="unknown",
        windows={},
        error=error,
    )


def probe_host_capabilities(
    host_cfg: dict,
    *,
    root_cfg: str,
    paths: list[str] | tuple[str, ...] = (),
    timeout: float = 15.0,
    check_cmds: list[str] | tuple[str, ...] = (),
    check_paths: list | tuple = (),
) -> dict:
    if (
        isinstance(timeout, bool) or not isinstance(timeout, (int, float))
        or not math.isfinite(timeout) or timeout <= 0
    ):
        raise ValueError("timeout must be a finite positive number of seconds")
    deadline = time.monotonic() + float(timeout)
    norm_paths = [validate_path_entry(p, "host.path", allow_relative=False) for p in paths]
    script = _build_probe_script(root_cfg, norm_paths, check_cmds, check_paths)
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError(f"shell capability probe timed out after {timeout:g}s")
    res = transport.ssh_run_stream(
        host_cfg,
        SHELL_COMMAND_SH,
        stdin_bytes=script,
        timeout_sec=remaining,
        max_output_bytes=262144,
        control_mode="reuse",
    )
    if res.get("timed_out"):
        raise TimeoutError(f"shell capability probe timed out after {timeout:g}s")
    if res.get("stdout_truncated"):
        return _probe_incomplete_capabilities(
            root_cfg,
            truncated=True,
            error="probe_output_truncated",
            notes=["probe output was truncated beyond 262144 bytes; checks incomplete (probe_output_truncated)"],
        )
    stdout_text = _decode_stdout(res)
    parsed = _parse_probe_output(stdout_text)
    rc = res.get("returncode")
    if parsed["complete"]:
        return _build_posix_capabilities(parsed, root_cfg)
    stderr_text = _decode_stderr(res).strip()
    if rc == 255:
        try:
            hint = transport._ssh_auth_hint(res.get("argv") or ["ssh"], 255, stderr_text)
        except Exception:
            hint = ""
        raise RuntimeError(f"ssh exited 255: {stderr_text[-1500:]}{hint}")
    # Stage 2: Windows read-only detection (command-level failure, not transport).
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError(f"shell capability probe timed out after {timeout:g}s")
    win = _probe_windows(host_cfg, timeout=remaining)
    if win.get("detected"):
        caps = windows_capabilities(win)
        caps["root_cfg"] = root_cfg
        return caps
    if win.get("timed_out") or deadline - time.monotonic() <= 0:
        raise TimeoutError(f"shell capability probe timed out after {timeout:g}s")
    return _probe_incomplete_capabilities(
        root_cfg,
        truncated=False,
        notes=["shell capability probe failed" + (f": {stderr_text[-300:]}" if stderr_text else f" (exit {rc})")],
    )


def _doctor_base_result(host_cfg: dict, caps: dict, *, status: str, platform: str) -> dict:
    out: dict = {
        "status": status,
        "host": host_cfg.get("name", ""),
        "platform": platform,
        "os_family": caps.get("os_family", "unknown"),
        "shell_ready": bool(caps.get("shell_ready")),
        "managed_ready": bool(caps.get("managed_ready")),
        "worker_ok": bool(caps.get("worker_ok")),
        "root_validation": caps.get("root_validation", "shell_advisory"),
        "missing_managed_tools": list(caps.get("missing_managed_tools", [])),
        "notes": list(caps.get("notes", [])),
        "resources": caps.get("resources", {}),
    }
    if caps.get("python_version"):
        out["python_version"] = caps["python_version"]
    return out


def shell_doctor_host(
    host_cfg: dict,
    *,
    root_cfg: str | None = None,
    paths: list[str] | tuple[str, ...] | None = None,
    check_cmds: list[str] | tuple[str, ...] = (),
    check_paths: list | tuple = (),
    timeout: float = 15.0,
) -> dict:
    root_val = root_cfg if root_cfg is not None else host_cfg.get("root", "~/.local/share/remote-run-v2")
    path_list = list(host_cfg.get("path", [])) if paths is None else list(paths)
    caps = probe_host_capabilities(
        host_cfg,
        root_cfg=root_val,
        paths=path_list,
        timeout=timeout,
        check_cmds=check_cmds,
        check_paths=check_paths,
    )
    platform = caps.get("platform", "unknown")
    if platform == "windows":
        result = _doctor_base_result(host_cfg, caps, status="windows_detected", platform="windows")
        result.update({
            "available_shells": caps.get("available_shells", {}),
            "windows": caps.get("windows", {}),
            "default_shell_hint": caps.get("default_shell_hint", "unknown"),
            "_exec_failed": True,
        })
        return result
    failed_cmds = list(caps.get("failed_commands", []))
    missing_paths = list(caps.get("missing_paths", []))
    ok = bool(caps.get("shell_ready")) and not failed_cmds and not missing_paths
    shell_policy = host_cfg.get("shell", "auto")
    tools = caps.get("tools", {})
    doctor_shell = "bash" if (shell_policy != "sh" and tools.get("bash")) else "sh"
    result = _doctor_base_result(
        host_cfg, caps, status="shell_ready" if ok else "checks_failed", platform=platform,
    )
    result.update({
        "shell": doctor_shell,
        "shell_policy": shell_policy,
        "probe_shell": "sh",
        "tools": tools,
        "root": caps.get("root_resolved", root_val),
        "root_state": caps.get("root_state", "unknown"),
    })
    if caps.get("truncated"):
        result["truncated"] = True
        result["complete"] = False
        if caps.get("error"):
            result["error"] = caps["error"]
    if "commands" in caps:
        result["commands"] = caps["commands"]
        result["failed_commands"] = failed_cmds
    if "path_checks" in caps:
        result["path_checks"] = caps["path_checks"]
        result["missing_paths"] = missing_paths
    if not ok:
        result["_exec_failed"] = True
    return result
