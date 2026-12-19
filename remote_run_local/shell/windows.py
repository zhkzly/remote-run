"""Read-only Windows OpenSSH detection (Phase 2 preparation; no remote writes)."""
from __future__ import annotations

import base64
import re
import time

from remote_run_local import transport
from remote_run_local.shell.protocol import _decode_stderr, _decode_stdout


def _ps_encoded(script: str) -> str:
    return base64.b64encode(script.encode("utf-16-le")).decode("ascii")


def _extract_version(text: str) -> str | None:
    for token in text.replace("\r", " ").replace("\n", " ").split():
        m = re.search(r"\b(\d+\.\d+(?:\.\d+)*)\b", token)
        if m:
            return m.group(1)
    m = re.search(r"\b(\d+\.\d+(?:\.\d+)*)\b", text)
    return m.group(1) if m else None


def _registry_default_shell(text: str) -> str | None:
    value = None
    for line in text.splitlines():
        if "defaultshell" not in line.lower():
            continue
        m = re.search(r"(?i)defaultshell\s+reg_\w+\s+(.+?)\s*$", line)
        if m:
            value = m.group(1).strip().strip('"')
        else:
            tokens = line.split()
            if tokens:
                value = tokens[-1].strip('"')
        break
    if not value:
        return None
    low = value.lower()
    if "pwsh" in low:
        return "pwsh"
    if "powershell" in low:
        return "powershell"
    if "cmd.exe" in low or low.endswith("\\cmd") or low.endswith("/cmd"):
        return "cmd"
    if any(token in low for token in ("git", "bash", "msys", "cygwin")):
        return "gitbash"
    return None


def _windows_probe_specs() -> list[tuple[str, str]]:
    win_ps_script = "if ([System.Environment]::OSVersion.Platform -eq 'Win32NT') { 'WIN:' + $PSVersionTable.PSVersion.ToString() } else { 'NONWIN' }"
    ps_b64 = _ps_encoded(win_ps_script)
    pwsh_b64 = _ps_encoded("if ($IsWindows) { 'WIN:' + $PSVersionTable.PSVersion.ToString() } else { 'NONWIN' }")
    return [
        ("default_os_env", "echo %OS%"),
        ("os_env", "cmd /c echo %OS%"),
        ("ver", "cmd /c ver"),
        ("default_shell_reg", r"reg query HKLM\SOFTWARE\OpenSSH /v DefaultShell"),
        ("powershell", f"powershell -NoProfile -NonInteractive -EncodedCommand {ps_b64}"),
        ("pwsh", f"pwsh -NoProfile -NonInteractive -EncodedCommand {pwsh_b64}"),
    ]


def _probe_windows(host_cfg: dict, timeout: float) -> dict:
    deadline = time.monotonic() + float(timeout)
    outputs: dict[str, str] = {}
    stdouts: dict[str, str] = {}
    rcs: dict[str, int | None] = {}
    timed_out = False
    for key, command in _windows_probe_specs():
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            timed_out = True
            break
        try:
            res = transport.ssh_run_stream(
                host_cfg,
                command,
                timeout_sec=remaining,
                max_output_bytes=4096,
                control_mode="reuse",
            )
        except OSError:
            timed_out = timed_out or (deadline - time.monotonic() <= 0)
            break
        rc = res.get("returncode")
        rcs[key] = rc
        out_s = _decode_stdout(res).strip()
        stdouts[key] = out_s
        outputs[key] = (out_s + "\n" + _decode_stderr(res)).strip()
        if res.get("timed_out"):
            timed_out = True
            break
        if rc == 255:
            break
    default_os_env = stdouts.get("default_os_env", "")
    os_env = stdouts.get("os_env", "")
    ver = stdouts.get("ver", "")
    reg_out = outputs.get("default_shell_reg", "")
    ps_rc = rcs.get("powershell")
    pwsh_rc = rcs.get("pwsh")
    ps_raw = stdouts.get("powershell", "")
    ps_confirmed_windows = False
    ps_ver: str | None = None
    if ps_rc == 0 and "NONWIN" not in ps_raw:
        if ps_raw.startswith("WIN:"):
            ps_confirmed_windows = True
            ps_ver = _extract_version(ps_raw[4:])
        else:
            ps_ver = _extract_version(ps_raw)
    pwsh_raw = stdouts.get("pwsh", "")
    pwsh_confirmed_windows = False
    pwsh_ver: str | None = None
    if pwsh_rc == 0 and "NONWIN" not in pwsh_raw:
        if pwsh_raw.startswith("WIN:"):
            pwsh_confirmed_windows = True
            pwsh_ver = _extract_version(pwsh_raw[4:])
        else:
            pwsh_ver = _extract_version(pwsh_raw)
    registry_hint = _registry_default_shell(reg_out)
    if registry_hint:
        hint = registry_hint
    elif "windows_nt" in default_os_env.lower():
        hint = "cmd"
    else:
        hint = "unknown"
    windows_marker = (
        (rcs.get("os_env") == 0 and "windows_nt" in os_env.lower())
        or (rcs.get("default_os_env") == 0 and "windows_nt" in default_os_env.lower())
        or (rcs.get("ver") == 0 and "microsoft windows" in ver.lower())
        or (ps_confirmed_windows and bool(ps_ver))
        or (pwsh_confirmed_windows and bool(pwsh_ver))
    )
    platform = "windows" if windows_marker else "unknown"
    if not windows_marker:
        ps_ver = None
        pwsh_ver = None
    available_shells = {
        "powershell_version": ps_ver,
        "pwsh_version": pwsh_ver,
    }
    windows = {
        "os_env": os_env,
        "default_os_env": default_os_env,
        "ver": ver,
        "default_shell_registry": reg_out,
        "powershell_version": ps_ver,
        "pwsh_version": pwsh_ver,
        "available_shells": available_shells,
        "default_shell_hint": hint,
        "source": "stage2",
        "returncodes": rcs,
    }
    return {
        "platform": platform,
        "os_family": "windows" if platform == "windows" else "unknown",
        "windows": windows,
        "available_shells": available_shells,
        "default_shell_hint": hint,
        "detected": platform == "windows",
        "timed_out": timed_out,
    }


def windows_capabilities(win: dict) -> dict:
    from remote_run_local.shell.probe import build_capabilities

    windows = win.get("windows", {})
    hint = win.get("default_shell_hint", windows.get("default_shell_hint", "unknown"))
    available_shells = win.get(
        "available_shells",
        windows.get("available_shells", {
            "powershell_version": windows.get("powershell_version"),
            "pwsh_version": windows.get("pwsh_version"),
        }),
    )
    return build_capabilities(
        platform="windows",
        os_family="windows",
        os_name=windows.get("ver") or windows.get("os_env") or "Windows",
        arch="",
        hostname="",
        user="",
        home="",
        shell_ready=False,
        managed_ready=False,
        worker_ok=False,
        missing_managed_tools=["bash", "tmux", "rsync", "python3>=3.8"],
        python_version="",
        resources={},
        root_state="unknown",
        root_error="",
        root_resolved="",
        root_cfg="",
        root_validation="shell_advisory",
        complete=False,
        truncated=False,
        notes=[
            "Windows host detected (Phase 2 planned); direct shell and managed worker are unsupported",
            f"default_shell_hint={hint}",
        ],
        default_shell_hint=hint,
        available_shells=available_shells,
        windows=windows,
    )
