"""Shell word quoting, managed-root cwd guard, and remote wrapper script assembly."""
from __future__ import annotations

import os
import re

from remote_run_local.core import join_remote_path, remote_path, valid_env_key
from remote_run_local.shell.protocol import MAX_ENV_CAPTURE_BYTES

_MANAGED_ROOT_SUBDIRS = ("projects", "runs", "locks", "sessions", "cache", "workspace-locks", "retired-runs", "pull-stages")


def _shell_quote(value: str) -> str:
    return "'" + value.replace("'", "'\\''") + "'"


def _remote_path_expr(value: str) -> str:
    """Render a validated remote path as a shell word expression (supports ~/...)."""
    if value.startswith("~/"):
        suffix = value[2:]
        return '"$HOME"/' + _shell_quote(suffix)
    return _shell_quote(value)


def _managed_cwd_refusal_message(cwd_display: str, managed_display: str, *, resolved: bool = False) -> str:
    where = "it resolves inside managed remote root subtree" if resolved else "it lies inside managed remote root subtree"
    return (
        f"Refusing shell --cwd {cwd_display!r}: {where} "
        f"{managed_display!r}. Use `remote-run run` for managed project/workspace execution; `remote-run ssh` direct-shell is "
        "host-scoped and leaves managed state untouched (advisory routing guard, not a sandbox)."
    )


def _home_expanded_variant(path: str) -> list[str]:
    variants = [path]
    if path.startswith("~/"):
        try:
            home = os.path.expanduser("~")
        except Exception:
            home = ""
        if home and home != "~":
            variants.append(os.path.join(home, path[2:]))
    return variants


def _check_managed_root_cwd(host_cfg: dict, cwd: str) -> None:
    """Advisory routing guard: reject explicit cwd inside managed <root>/... subtrees.

    This is an advisory guard, not a sandbox: a command itself may still cd anywhere.
    Local comparison normalizes ~ / absolute aliases conservatively; the remote wrapper
    also re-checks after resolving remote $HOME and physical paths before running user code.
    """
    norm_cwd = remote_path(cwd, "cwd")
    root = host_cfg["root"]
    cwd_forms = _home_expanded_variant(norm_cwd)
    root_forms = _home_expanded_variant(root)
    for sub in _MANAGED_ROOT_SUBDIRS:
        for root_form in root_forms:
            managed = join_remote_path(root_form, sub)
            for cwd_form in cwd_forms:
                if cwd_form == managed or cwd_form.startswith(managed + "/"):
                    raise ValueError(_managed_cwd_refusal_message(norm_cwd, managed))
    root_parts = [p for p in root.removeprefix("~/").split("/") if p]
    cwd_parts = [p for p in norm_cwd.removeprefix("~/").split("/") if p]
    if root.startswith("~/") and norm_cwd.startswith("/") and root_parts:
        for sub in _MANAGED_ROOT_SUBDIRS:
            suffix = root_parts + [sub]
            for idx in range(1, len(cwd_parts) - len(suffix) + 1):
                if cwd_parts[idx:idx + len(suffix)] == suffix:
                    raise ValueError(_managed_cwd_refusal_message(norm_cwd, f"{root}/{sub}"))
    if norm_cwd.startswith("~/") and root.startswith("/"):
        root_abs_parts = [p for p in root.split("/") if p]
        if root_abs_parts:
            min_depth = 1 if len(root_abs_parts) <= 2 else 2
            for sub in _MANAGED_ROOT_SUBDIRS:
                for depth in range(min_depth, len(root_abs_parts) + 1):
                    suffix = root_abs_parts[-depth:] + [sub]
                    if len(cwd_parts) >= len(suffix) and cwd_parts[:len(suffix)] == suffix:
                        raise ValueError(_managed_cwd_refusal_message(norm_cwd, f"{root}/{sub}"))


def _effective_cwd_guard(host_cfg: dict, cwd: str | None) -> str | None:
    if cwd is None:
        return None
    if not isinstance(cwd, str) or not cwd or "\0" in cwd:
        raise ValueError("cwd must be a non-empty remote path without NUL")
    norm = remote_path(cwd, "cwd")
    _check_managed_root_cwd(host_cfg, norm)
    return norm


def _wrapper_bootstrap(add, nonce: str, command: str, session_enabled: bool) -> None:
    n1, n2 = nonce[:16], nonce[16:]
    add("# remote-run direct shell plane v1 (zero remote footprint)")
    if session_enabled:
        add("__RR_ENV_BIN=$(command -v env 2>/dev/null) || __RR_ENV_BIN=")
        add("case \"$__RR_ENV_BIN\" in /*) ;; *) __RR_ENV_BIN=/usr/bin/env; [ -x \"$__RR_ENV_BIN\" ] || __RR_ENV_BIN=/bin/env ;; esac")
        add("__RR_WC_BIN=$(command -v wc 2>/dev/null) || __RR_WC_BIN=")
        add("case \"$__RR_WC_BIN\" in /*) ;; *) __RR_WC_BIN=/usr/bin/wc; [ -x \"$__RR_WC_BIN\" ] || __RR_WC_BIN=/bin/wc ;; esac")
    else:
        add("__RR_ENV_BIN=''")
        add("__RR_WC_BIN=''")
    add("exec 9>&1")
    add("IFS=' \t\n'")
    add(f"__RR_N1={_shell_quote(n1)}")
    add(f"__RR_N2={_shell_quote(n2)}")
    add("__rr_uname_s=$(uname -s 2>/dev/null)")
    add("case \"$__rr_uname_s\" in")
    add("  MINGW*|MSYS*|CYGWIN*|mingw*|msys*|cygwin*)")
    add("    command printf '%s%s%s\\n{\"v\":1,\"baseline_env_len\":0,\"env_state\":\"disabled\",\"platform_error\":\"windows_msys\"}\\n' '__RRv1' ':P:' \"$__RR_N1$__RR_N2\" >&9")
    add("    command printf '%s%s%s\\n{\"v\":1,\"exit\":1,\"cwd_len\":0,\"after_env_len\":0,\"umask\":\"\",\"cwd_fallback\":false,\"cwd_error\":null,\"env_state\":\"disabled\",\"platform_error\":\"windows_msys\"}\\n' '__RRv1' ':E:' \"$__RR_N1$__RR_N2\" >&9")
    add("    exit 1")
    add("    ;;")
    add("esac")
    add(f"__RR_SESSION_ON={'1' if session_enabled else '0'}")
    add(f"__RR_CMD={_shell_quote(command)}")
    add("__rr_rc=0")
    add("__rr_finished=0")
    add("__rr_cwd_error=''")
    add("__rr_cwd_fallback=0")
    add("__rr_env_state=disabled")
    add("__rr_env_len=0")
    add("__rr_cap_state=disabled")
    add("__rr_cap_len=0")
    add("__rr_env0_checked=0")
    add("__rr_env0_ok=0")
    add("__rr_capture_env() {")
    add("  __rr_cap_state=disabled")
    add("  __rr_cap_len=0")
    add("  if [ \"$__RR_SESSION_ON\" = \"1\" ]; then")
    add("    __rr_cap_state=unsupported")
    add("    if [ \"$__rr_env0_checked\" = \"0\" ]; then")
    add("      __rr_env0_checked=1")
    add("      if [ -n \"$__RR_ENV_BIN\" ] && [ -x \"$__RR_ENV_BIN\" ] && \"$__RR_ENV_BIN\" -0 >/dev/null 2>&1; then __rr_env0_ok=1; fi")
    add("    fi")
    add("    if [ \"$__rr_env0_ok\" = \"1\" ]; then")
    add("      __rr_cap_len=$(\"$__RR_ENV_BIN\" -0 2>/dev/null | \"$__RR_WC_BIN\" -c 2>/dev/null | { read -r __rr_wcline || true; command printf '%s' \"$__rr_wcline\"; })")
    add("      case \"$__rr_cap_len\" in")
    add("        ''|*[!0-9]*) __rr_cap_state=unsupported; __rr_cap_len=0 ;;")
    add("        *)")
    add(f"          if [ \"$__rr_cap_len\" -le {MAX_ENV_CAPTURE_BYTES} ]; then __rr_cap_state=ok; else __rr_cap_state=too_large; __rr_cap_len=0; fi")
    add("          ;;")
    add("      esac")
    add("    fi")
    add("  fi")
    add("}")
    add("__rr_emit_pre() {")
    add("  command printf '%s%s%s\\n{\"v\":1,\"baseline_env_len\":%s,\"env_state\":\"%s\"}\\n' '__RRv1' ':P:' \"$__RR_N1$__RR_N2\" \"$__rr_env_len\" \"$__rr_env_state\" >&9")
    add("  if [ \"$__rr_env_state\" = \"ok\" ]; then \"$__RR_ENV_BIN\" -0 >&9 2>/dev/null; fi")
    add("}")
    add("__rr_finish() {")
    add("  __rr_rc=$?")
    add("  trap - EXIT")
    add("  set +e +u +a +x +f")
    add("  IFS=' \t\n'")
    add("  if [ \"$__rr_finished\" = \"1\" ]; then exit \"$__rr_rc\"; fi")
    add("  __rr_finished=1")
    add("  __rr_cwd=$({ pwd -P 2>/dev/null || command printf '%s\\n' \"$PWD\"; command printf x; })")
    add("  __rr_cwd=${__rr_cwd%\nx}")
    add("  __rr_cwd_len=$(LC_ALL=C; command printf '%d' \"${#__rr_cwd}\")")
    add("  case \"$__rr_cwd_len\" in ''|*[!0-9]*) __rr_cwd_len=0 ;; esac")
    add("  __rr_umask=$(umask 2>/dev/null)")
    add("  __rr_capture_env")
    add("  __rr_after_state=$__rr_cap_state")
    add("  __rr_after_len=$__rr_cap_len")
    add("  __rr_cwd_fb=false")
    add("  if [ \"$__rr_cwd_fallback\" = \"1\" ]; then __rr_cwd_fb=true; fi")
    add("  __rr_cwd_err_json=null")
    add("  if [ -n \"$__rr_cwd_error\" ]; then __rr_cwd_err_json=\\\"$__rr_cwd_error\\\"; fi")
    add("  command printf '%s%s%s\\n{\"v\":1,\"exit\":%s,\"cwd_len\":%s,\"after_env_len\":%s,\"umask\":\"%s\",\"cwd_fallback\":%s,\"cwd_error\":%s,\"env_state\":\"%s\"}\\n' '__RRv1' ':E:' \"$__RR_N1$__RR_N2\" \"$__rr_rc\" \"$__rr_cwd_len\" \"$__rr_after_len\" \"$__rr_umask\" \"$__rr_cwd_fb\" \"$__rr_cwd_err_json\" \"$__rr_after_state\" >&9")
    add("  if [ \"$__rr_cwd_len\" -gt 0 ]; then command printf '%s' \"$__rr_cwd\" >&9; fi")
    add("  if [ \"$__rr_after_state\" = \"ok\" ]; then \"$__RR_ENV_BIN\" -0 >&9 2>/dev/null; fi")
    add("  exit \"$__rr_rc\"")
    add("}")
    add("trap '__rr_finish' EXIT")


def _wrapper_env_exports(
    add,
    *,
    host_env: dict[str, str],
    host_paths: list[str],
    session_env: dict[str, str],
    session_unset: list[str],
    session_umask: str,
    invocation_env: dict[str, str],
) -> None:
    # Host env (lowest layer).
    for key, value in host_env.items():
        if not key.startswith(("__RR_", "__rr_")):
            add(f"export {key}={_shell_quote(value)}")
    # Host PATH prepended before restored session PATH so session can override it.
    if host_paths:
        expr_parts = [_remote_path_expr(p) for p in host_paths]
        add("PATH=" + ":".join(expr_parts) + ':"$PATH"')
        add("export PATH")
    # Restored session unset/env/umask.
    clean_unset = [k for k in session_unset if valid_env_key(k) and not k.startswith(("__RR_", "__rr_"))]
    if clean_unset:
        add("unset " + " ".join(clean_unset))
    for key, value in session_env.items():
        if valid_env_key(key) and not key.startswith(("__RR_", "__rr_")):
            add(f"export {key}={_shell_quote(value)}")
    if session_umask and re.fullmatch(r"[0-7]{3,4}", session_umask):
        add(f"umask {session_umask}")
    # Invocation env (highest layer).
    for key, value in invocation_env.items():
        if not key.startswith(("__RR_", "__rr_")):
            add(f"export {key}={_shell_quote(value)}")


def _wrapper_cwd_block(add, *, explicit_cwd: str | None, managed_root: str, saved_cwd: str) -> None:
    if explicit_cwd is not None:
        add(f"if ! cd -P -- {_remote_path_expr(explicit_cwd)} 2>/dev/null; then __rr_cwd_error=cwd_not_found; fi")
        add("if [ -z \"$__rr_cwd_error\" ]; then")
        add("  __rr_phys_path() {")
        add("    __rr_pp=$1")
        add("    __rr_pr=''")
        add("    while [ ! -d \"$__rr_pp\" ] && [ \"$__rr_pp\" != \"/\" ]; do")
        add("      __rr_pb=${__rr_pp##*/}")
        add("      __rr_pr=\"/$__rr_pb$__rr_pr\"")
        add("      __rr_pp=${__rr_pp%/*}")
        add("      [ -n \"$__rr_pp\" ] || __rr_pp=/")
        add("    done")
        add("    __rr_pp=$(cd -P -- \"$__rr_pp\" 2>/dev/null && pwd -P) || { printf '%s' ''; return 1; }")
        add("    if [ \"$__rr_pp\" = \"/\" ]; then printf '%s%s' '' \"$__rr_pr\"; else printf '%s%s' \"$__rr_pp\" \"$__rr_pr\"; fi")
        add("  }")
        add(f"  __rr_mr=$(__rr_phys_path {_remote_path_expr(managed_root)})")
        add("  if [ -n \"$__rr_mr\" ]; then")
        add("    __rr_cwd_p=$( { pwd -P 2>/dev/null || printf '%s' \"$PWD\"; } )")
        add("    for __rr_sub in projects runs locks sessions cache workspace-locks retired-runs pull-stages; do")
        add("      __rr_guard=\"$__rr_mr/$__rr_sub\"")
        add("      case \"$__rr_cwd_p/\" in")
        add("        \"$__rr_guard\"/*) __rr_cwd_error=managed_root_refused; break ;;")
        add("      esac")
        add("    done")
        add("  fi")
        add("fi")
        add("if [ -n \"$__rr_cwd_error\" ]; then")
        add("  __rr_env_state=disabled")
        add("  __rr_env_len=0")
        add("  __rr_emit_pre")
        add("  exit 1")
        add("fi")
    elif saved_cwd:
        add(f"if ! cd -P -- {_remote_path_expr(saved_cwd)} 2>/dev/null; then cd -P -- \"$HOME\" 2>/dev/null || true; __rr_cwd_fallback=1; fi")
    else:
        add("cd -P -- \"$HOME\" 2>/dev/null || true")


def _build_wrapper_script(
    *,
    nonce: str,
    command: str,
    session_enabled: bool,
    explicit_cwd: str | None,
    managed_root: str,
    saved_cwd: str,
    host_env: dict[str, str],
    host_paths: list[str],
    session_env: dict[str, str],
    session_unset: list[str],
    session_umask: str,
    invocation_env: dict[str, str],
) -> bytes:
    lines: list[str] = []
    add = lines.append
    _wrapper_bootstrap(add, nonce, command, session_enabled)
    _wrapper_env_exports(
        add,
        host_env=host_env,
        host_paths=host_paths,
        session_env=session_env,
        session_unset=session_unset,
        session_umask=session_umask,
        invocation_env=invocation_env,
    )
    add("__rr_finished=0; __rr_cwd_error=''; __rr_cwd_fallback=0")
    _wrapper_cwd_block(add, explicit_cwd=explicit_cwd, managed_root=managed_root, saved_cwd=saved_cwd)
    add("__rr_capture_env")
    add("__rr_env_state=$__rr_cap_state")
    add("__rr_env_len=$__rr_cap_len")
    add("__rr_emit_pre")
    add("__rr_run() { eval \"$1\"; }")
    add("__rr_run \"$__RR_CMD\" </dev/null")
    script = "\n".join(lines) + "\n"
    return script.encode("utf-8", "surrogateescape")
