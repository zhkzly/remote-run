"""Human-readable terminal renderers for remote-run (TTY-aware, NO_COLOR/TERM=dumb compliant)."""
from __future__ import annotations

import base64
import codecs
import os
import shlex
import shutil
import sys


def _color_enabled(stream=None) -> bool:
    st = sys.stdout if stream is None else stream
    if os.environ.get("NO_COLOR") is not None:
        return False
    if os.environ.get("TERM", "") == "dumb":
        return False
    return bool(getattr(st, "isatty", lambda: False)())


def _c(text: str, code: str, *, color: bool) -> str:
    return f"\033[{code}m{text}\033[0m" if color else text


def _status_badge(status: str, *, color: bool) -> str:
    st = status or "unknown"
    if st in ("completed", "ready", "shell_ready", "ok"):
        return _c(st, "32", color=color)
    if st in ("running",):
        return _c(st, "36;1", color=color)
    if st in ("queued", "pending"):
        return _c(st, "33", color=color)
    if st in ("cancelled",):
        return _c(st, "35", color=color)
    if st in ("failed", "timed_out", "interrupted", "checks_failed", "unreachable", "config_error", "busy", "windows_detected", "invalid", "corrupt"):
        return _c(st, "31;1", color=color)
    return st


def _fmt_dur(seconds: object) -> str:
    if isinstance(seconds, bool) or not isinstance(seconds, (int, float)) or seconds < 0:
        return "-"
    sec = int(seconds)
    if sec < 60:
        return f"{sec}s"
    if sec < 3600:
        return f"{sec // 60}m{sec % 60:02d}s"
    return f"{sec // 3600}h{(sec % 3600) // 60:02d}m"


def _fmt_bytes(n: object) -> str:
    if isinstance(n, bool) or not isinstance(n, (int, float)) or n < 0:
        return "-"
    val = float(n)
    for unit in ("B", "KiB", "MiB", "GiB", "TiB"):
        if val < 1024.0 or unit == "TiB":
            return f"{int(val)} {unit}" if unit == "B" else f"{val:.1f} {unit}"
        val /= 1024.0
    return f"{val:.1f} TiB"


def _clip(text: str, width: int) -> str:
    if width <= 0 or len(text) <= width:
        return text
    return text[: max(1, width - 1)] + "…"


def _strip_ansi_len(s: str) -> int:
    out = 0
    in_esc = False
    for ch in s:
        if in_esc:
            if ch == "m":
                in_esc = False
        elif ch == "\033":
            in_esc = True
        else:
            out += 1
    return out


def _pad(s: str, width: int) -> str:
    pad = width - _strip_ansi_len(s)
    return s + (" " * pad if pad > 0 else "")


def _render_table(headers: list[str], rows: list[list[str]], *, color: bool) -> str:
    term_w = shutil.get_terminal_size((120, 24)).columns
    ncols = len(headers)
    widths = [len(h) for h in headers]
    for row in rows:
        for i in range(min(ncols, len(row))):
            widths[i] = max(widths[i], _strip_ansi_len(row[i]))
    # Cap final column to fit terminal width neatly.
    prefix_w = sum(widths[:-1]) + 2 * max(0, ncols - 1)
    last_max = max(20, term_w - prefix_w)
    lines = ["  ".join(_c(_pad(h, widths[i]), "1", color=color) for i, h in enumerate(headers))]
    for row in rows:
        cells = []
        for i in range(ncols):
            cell = row[i] if i < len(row) else ""
            if i == ncols - 1 and "\033" not in cell:
                cell = _clip(cell, last_max)
            cells.append(_pad(cell, widths[i]) if i < ncols - 1 else cell)
        lines.append("  ".join(cells).rstrip())
    return "\n".join(lines)


def _fmt_gpu_list(gpus: object) -> str:
    if not isinstance(gpus, list) or not gpus:
        return "cpu"
    return ",".join(str(g) for g in gpus)


def _render_host_ls(out: dict, *, color: bool) -> str:
    if not out.get("configured") or not out.get("hosts"):
        return (
            f"No hosts configured ({out.get('config_path', '')}).\n"
            "Use `--host <ssh-target>` for zero-config Day-0 runs, or run `remote-run host add --probe <ssh-target>`."
        )
    default_h = out.get("default_host")
    rows: list[list[str]] = []
    for hname, h in out["hosts"].items():
        mark = "*" if hname == default_h else " "
        ssh_s = h.get("ssh", "") + (f":{h['port']}" if h.get("port") else "")
        gpu_cfg = h.get("gpu")
        gpu_s = ",".join(str(d) for d in gpu_cfg.get("devices", [])) if isinstance(gpu_cfg, dict) else "-"
        pol_s = f"{h.get('ssh_mux', 'managed')}/{h.get('shell', 'auto')}"
        rows.append([f"{mark} {hname}", ssh_s, gpu_s, h.get("root", ""), pol_s, h.get("note", "")])
    return _render_table(["HOST", "SSH", "GPUS", "ROOT", "MUX/SHELL", "NOTE"], rows, color=color)


def _render_host_probe(out: dict, *, color: bool) -> str:
    sys_info = out.get("system") or {}
    os_s = sys_info.get("os") or out.get("platform", "unknown")
    if sys_info.get("is_wsl2"):
        os_s += " (WSL2)"
    cpu = sys_info.get("cpu_count")
    ram = sys_info.get("ram_gib")
    hw = ", ".join(p for p in (f"{cpu} CPU" if cpu else "", f"{ram} GiB RAM" if ram is not None else "") if p)
    lines = [
        f"{_c('Target:', '1', color=color)} {out.get('ssh', '')}"
        + (f":{out['port']}" if out.get("port") else "")
        + f"  (suggested alias: {out.get('suggested_name', '')})",
        f"{_c('System:', '1', color=color)} {os_s}" + (f"  |  {hw}" if hw else ""),
        f"{_c('Ready:', '1', color=color)} shell={out.get('shell_ready')}  managed={out.get('managed_ready')}"
        + (f"  python={out['python_version']}" if out.get("python_version") else ""),
        f"{_c('Root:', '1', color=color)} {out.get('resolved_root', out.get('root', ''))} "
        f"[{_status_badge(str(out.get('root_state', 'unknown')), color=color)}, {out.get('root_validation', '')}]",
    ]
    if out.get("root_error"):
        lines.append(f"{_c('Root Error:', '31;1', color=color)} {out['root_error']}")
    tools = out.get("tools") or {}
    t_summary = "  ".join(
        f"{k}:{'ok' if tools.get(k) else 'missing'}"
        for k in ("bash", "tmux", "rsync")
        if k in tools
    )
    if t_summary:
        lines.append(f"{_c('Tools:', '1', color=color)} {t_summary}")
    gpus = out.get("gpus") or []
    if gpus:
        g_rows = []
        for g in gpus:
            free_m = g.get("memory_free_mib")
            tot_m = g.get("memory_mib")
            vram = f"{free_m}/{tot_m} MiB" if (free_m is not None and tot_m is not None) else (f"{tot_m} MiB" if tot_m is not None else "-")
            util = f"{g['utilization_gpu_pct']}%" if g.get("utilization_gpu_pct") is not None else "-"
            g_rows.append([str(g.get("index", "?")), str(g.get("name", "")), vram, util])
        lines.append("")
        lines.append(_render_table(["GPU", "MODEL", "VRAM FREE/TOTAL", "UTIL"], g_rows, color=color))
    fs = out.get("filesystems") or []
    if fs:
        f_rows = [
            [
                str(f.get("mount", "")),
                str(f.get("fstype", "")),
                f"{f.get('free_gib', '?')} / {f.get('total_gib', '?')} GiB"
                + (" (WSL DrvFs)" if f.get("is_wsl_drvfs") else ""),
            ]
            for f in fs[:6]
        ]
        lines.append("")
        lines.append(_render_table(["MOUNT", "FS", "FREE / TOTAL"], f_rows, color=color))
    if out.get("platform") == "windows":
        lines.append(f"{_c('Windows:', '33;1', color=color)} default_shell_hint={out.get('default_shell_hint', 'unknown')}")
    for note in out.get("notes") or []:
        lines.append(f"  note: {note}")
    return "\n".join(lines)


def _render_host_add(out: dict, *, color: bool) -> str:
    verb = "Added" if out.get("created") else "Updated"
    gpu_val = out.get("gpu") or out.get("gpus")
    if isinstance(gpu_val, dict):
        gpu_s = ",".join(str(x) for x in gpu_val.get("devices", []))
    elif isinstance(gpu_val, list) and gpu_val:
        gpu_s = ",".join(str(g.get("index", g)) if isinstance(g, dict) else str(g) for g in gpu_val)
    else:
        gpu_s = "cpu"
    lines = [
        f"{_c(verb, '32;1', color=color)} host {out.get('host', '')} "
        f"(ssh={out.get('ssh', '')}, gpus={gpu_s}, default={out.get('default_host') == out.get('host')})",
        f"  config: {out.get('config_path', '')}",
    ]
    for w in out.get("warnings") or []:
        lines.append(f"  {_c('warning:', '33', color=color)} {w}")
    return "\n".join(lines)


def _render_host_rm(out: dict, *, color: bool) -> str:
    if not out.get("removed"):
        return f"Host {out.get('host', '')!r} not found in {out.get('config_path', '')}."
    extra = " (removed empty hosts.toml)" if out.get("file_deleted") else f" (default_host={out.get('default_host') or 'none'})"
    return f"{_c('Removed', '32;1', color=color)} host {out.get('host', '')}{extra}"


def _render_doctor_fleet(out: dict, *, color: bool) -> str:
    rows: list[list[str]] = []
    notes: list[str] = []
    for h in out.get("hosts") or []:
        hname = ("* " if h.get("is_default") else "  ") + str(h.get("host", ""))
        st = _status_badge(str(h.get("status", "unknown")), color=color)
        gpus = h.get("gpus") or []
        if gpus:
            idle_cnt = h.get("idle_gpu_count", sum(1 for g in gpus if g.get("lock_free")))
            gpu_s = f"{idle_cnt}/{len(gpus)} free"
            max_v = h.get("max_idle_gpu_vram_mib")
            vram_s = f"{max_v} MiB" if max_v is not None else "-"
        else:
            gpu_s = "cpu"
            vram_s = "-"
        res = h.get("resources") or {}
        ram_s = f"{res['ram_available_gib']}/{res['ram_total_gib']} GiB" if res.get("ram_available_gib") is not None else "-"
        disk_s = f"{res['root_disk_free_gib']} GiB" if res.get("root_disk_free_gib") is not None else "-"
        act = len(h.get("active_run_details") or [])
        note = h.get("error") or h.get("binding_note") or h.get("host_note") or ""
        rows.append([hname, st, gpu_s, vram_s, ram_s, disk_s, str(act), str(note)])
        if h.get("missing_paths"):
            notes.append(f"  {h['host']}: missing paths: {', '.join(h['missing_paths'])}")
        if h.get("failed_commands"):
            notes.append(f"  {h['host']}: failed cmds: {', '.join(h['failed_commands'])}")
    text = _render_table(["HOST", "STATUS", "GPUS", "IDLE VRAM", "RAM FREE", "DISK FREE", "ACTIVE", "NOTE"], rows, color=color)
    if notes:
        text += "\n" + "\n".join(notes)
    return text


def _render_doctor_single(out: dict, *, color: bool) -> str:
    res = out.get("resources") or {}
    ram_s = f"{res['ram_available_gib']}/{res['ram_total_gib']} GiB free" if res.get("ram_available_gib") is not None else "-"
    disk_s = f"{res['root_disk_free_gib']}/{res['root_disk_total_gib']} GiB free" if res.get("root_disk_free_gib") is not None else "-"
    lines = [
        f"{_c('Host:', '1', color=color)} {out.get('host', '')} ({out.get('host_origin', '')})  "
        f"{_status_badge(str(out.get('status', 'unknown')), color=color)}",
        f"{_c('Root:', '1', color=color)} {out.get('root', '')} [{out.get('root_state', 'unknown')}]  "
        + (f"workspace={out.get('workspace_state', 'none')}" if out.get("workspace") else ""),
        f"{_c('Resources:', '1', color=color)} CPU={res.get('cpu_count', '-')}  RAM={ram_s}  Disk={disk_s}  Active={res.get('active_runs', 0)}",
    ]
    gpu_obj = out.get("gpu")
    if isinstance(gpu_obj, dict) and gpu_obj.get("observed"):
        g_rows = []
        for g in gpu_obj["observed"]:
            free_m, tot_m = g.get("memory_free_mib"), g.get("memory_mib")
            vram = f"{free_m}/{tot_m} MiB" if free_m is not None else f"{tot_m} MiB"
            util = f"{g['utilization_gpu_pct']}%" if g.get("utilization_gpu_pct") is not None else "-"
            lock = "free" if g.get("lock_free") else ("locked:" + ",".join(g.get("locked_by_runs") or ["ext"]))
            g_rows.append([str(g.get("index")), str(g.get("name", "")), vram, util, lock])
        lines.append("")
        lines.append(_render_table(["GPU", "MODEL", "VRAM FREE/TOTAL", "UTIL", "LOCK"], g_rows, color=color))
    if out.get("gpu_error"):
        lines.append(f"{_c('GPU Error:', '31;1', color=color)} {out['gpu_error']}")
    if out.get("missing_tools"):
        lines.append(f"{_c('Missing tools:', '31;1', color=color)} {', '.join(out['missing_tools'])}")
    if out.get("failed_commands"):
        lines.append(f"{_c('Failed commands:', '31;1', color=color)} {', '.join(out['failed_commands'])}")
    if out.get("missing_paths"):
        lines.append(f"{_c('Missing paths:', '31;1', color=color)} {', '.join(out['missing_paths'])}")
    for n in out.get("notes") or []:
        lines.append(f"  note: {n}")
    return "\n".join(lines)


def _render_ps(out: dict, *, color: bool) -> str:
    runs = out.get("runs") or []
    lines: list[str] = []
    if not runs:
        scope = "all hosts" if out.get("all_hosts") else f"host {out.get('host', '')}"
        lines.append(f"No runs found on {scope}.")
    else:
        rows: list[list[str]] = []
        for r in runs:
            rid = str(r.get("run_id", ""))
            lbl = str(r.get("label") or "-")
            st = _status_badge(str(r.get("status", "unknown")), color=color)
            host = str(r.get("host") or out.get("host") or "-")
            gpu = _fmt_gpu_list(r.get("gpus"))
            dur = _fmt_dur(r.get("elapsed_sec") if r.get("elapsed_sec") is not None else r.get("queued_sec"))
            cmd = str(r.get("cmd_preview") or r.get("project_label") or r.get("project_id") or "")
            rows.append([rid, lbl, st, host, gpu, dur, cmd])
        lines.append(_render_table(["RUN ID", "LABEL", "STATUS", "HOST", "GPU", "TIME", "COMMAND"], rows, color=color))
    for hname, err in (out.get("errors") or {}).items():
        lines.append(f"  {_c('unreachable:', '31', color=color)} {hname}: {err}")
    return "\n".join(lines)


def _render_bind_inspect(out: dict, *, color: bool) -> str:
    h = out.get("host") or {}
    ws = out.get("workspace") or {}
    res = out.get("resources") or {}
    env = out.get("environment") or {}
    lines = [
        f"{_c('Host:', '1', color=color)} {h.get('name', '')} ({h.get('origin', '')})  ssh={h.get('ssh', '')}"
        + (f":{h['port']}" if h.get("port") else "")
        + f"  gpus={_fmt_gpu_list(res.get('gpus'))} ({res.get('gpus_origin', '')})",
    ]
    if ws:
        lines.append(f"{_c('Workspace:', '1', color=color)} {ws.get('workdir', '')} (project={ws.get('project_id', '')}, ws={ws.get('workspace_id', '')})")
    if out.get("bound_hosts"):
        bh_s = ", ".join(
            f"{k}{'*' if v.get('is_default') else ''}(gpus={_fmt_gpu_list(v.get('gpus'))})"
            for k, v in out["bound_hosts"].items()
        )
        lines.append(f"{_c('Bound hosts:', '1', color=color)} {bh_s}")
    if env.get("note"):
        lines.append(f"{_c('Note:', '1', color=color)} {env['note']} ({env.get('note_origin', '')})")
    p_entries = [p["entry"] for p in (env.get("path_layers") or []) if p.get("source") != "ssh_base"]
    if p_entries:
        lines.append(f"{_c('PATH:', '1', color=color)} {', '.join(p_entries)}")
    ek = sorted((env.get("env_keys") or {}).keys())
    if ek:
        lines.append(f"{_c('Env keys:', '1', color=color)} {', '.join(ek)}")
    return "\n".join(lines)


def _render_bind_mutation(out: dict, *, color: bool) -> str:
    if out.get("unbound"):
        if not out.get("existed"):
            return f"No {out.get('scope')} binding existed" + (f" for host {out['host']}" if out.get("host") else "") + "."
        return f"{_c('Unbound', '32;1', color=color)} {out.get('scope')} binding" + (f" for host {out['host']}" if out.get("host") else "")
    lbl = f"{out.get('repo_root', '')} @ {out.get('host', '')}"
    return (
        f"{_c('Bound', '32;1', color=color)} ({out.get('scope')}) {lbl}  "
        f"gpus={_fmt_gpu_list(out.get('gpus'))}  default_host={out.get('default_host') or '-'}"
    )


def _render_sync(out: dict, *, color: bool) -> str:
    dry = bool(out.get("dry_run"))
    tag = "Sync dry-run" if dry else "Synced"
    sha = str(out.get("sync_manifest_sha256") or "")[:12]
    n_files = out.get("manifest_files", 0)
    extra = ""
    if dry and isinstance(out.get("would_update"), list):
        n_upd = out.get("would_update_total", len(out["would_update"]))
        extra = f" ({n_upd} to update)"
    return (
        f"{_c(tag, '32;1', color=color)} {n_files} manifest file(s){extra} "
        f"-> {out.get('host', '')}:{out.get('workdir', '')}"
        + (f" [manifest {sha}]" if sha else "")
    )


def _render_push(out: dict, *, color: bool) -> str:
    dry = bool(out.get("dry_run"))
    tag = "Push dry-run" if dry else "Pushed"
    n_files = out.get("files_to_upload", 0) if dry else out.get("files_uploaded", 0)
    n_bytes = out.get("bytes_to_upload", 0) if dry else out.get("bytes_uploaded", 0)
    skipped_raw = out.get("skipped_unchanged")
    n_skipped = out.get(
        "skipped_unchanged_total",
        len(skipped_raw) if isinstance(skipped_raw, list) else (skipped_raw or 0),
    )
    target_loc = out.get("target_dir") or out.get("target") or ""
    dest = out.get("dest") or ""
    remote_dest = f"{target_loc}/{dest}" if (target_loc and dest) else (target_loc or dest)
    return (
        f"{_c(tag, '32;1', color=color)} {n_files} file(s) "
        f"({_fmt_bytes(n_bytes)}, skipped {n_skipped} unchanged) "
        f"-> {out.get('host', '')}:{remote_dest}"
    )


def _render_pull(out: dict, *, color: bool) -> str:
    n_files = len(out.get("job_files") or []) + len(out.get("workdir_files") or []) + len(out.get("shared_files") or [])
    dest = out.get("destination") or out.get("shared_destination") or ""
    return f"{_c('Pulled', '32;1', color=color)} {n_files} item(s) -> {dest}"


def _render_cancel(out: dict, *, color: bool) -> str:
    st = _status_badge(str(out.get("status", "unknown")), color=color)
    return f"Cancel {out.get('run_id', '')} on {out.get('host', '')}: {st}"


def _render_prune(out: dict, *, color: bool) -> str:
    tag = "Pruned" if out.get("applied") else "Prune dry-run"
    return (
        f"{_c(tag, '32;1', color=color)} on {out.get('host', '')}: "
        f"{out.get('runs_count', 0)} run(s), {_fmt_bytes(out.get('reclaimed_bytes', out.get('reclaimable_bytes', 0)))}"
    )


def _render_ssh_sessions(out: dict, *, color: bool) -> str:
    if out.get("reset"):
        return f"Reset direct-shell session {out.get('name', '')!r} on {out.get('host', '')} (existed={out.get('existed')})"
    items = out.get("sessions") or []
    if not items:
        return f"No direct-shell sessions for host {out.get('host', '')}."
    rows = [
        [
            str(s.get("name", "")),
            str(s.get("cwd", "-")),
            str(len(s.get("env_keys") or [])),
            str(s.get("updated_at", "-"))[:19],
            str(s.get("status") or ("ok" if s.get("endpoint_matches", True) else s.get("reset_reason", "stale"))),
        ]
        for s in items
    ]
    return _render_table(["SESSION", "CWD", "ENV", "UPDATED", "STATUS"], rows, color=color)


def _render_tunnel(out: dict, *, color: bool) -> str:
    lines = [f"{_c('Tunnel', '1', color=color)} ({out.get('status', '')}) via {out.get('host', '')}:"]
    for f in out.get("forwards") or []:
        lines.append(f"  {f['url']}  ->  remote {f['remote_target']}")
    if out.get("status") == "dry_run" and out.get("argv"):
        lines.append(f"  argv: {shlex.join(out['argv'])}")
    return "\n".join(lines)


def _render_skill_path(out: dict, *, color: bool) -> str:
    files = ", ".join(out.get("files") or [])
    return f"{_c('Skill', '1', color=color)} ({out.get('origin', '')}): {out.get('source', '')}\n  files: {files}"


def _render_skill_install(out: dict, *, color: bool) -> str:
    tag = "Skill install dry-run" if out.get("status") == "dry_run" else "Installed skill"
    lines = [f"{_c(tag, '32;1', color=color)} ({out.get('mode', '')}, from {out.get('origin', '')}):"]
    for row in out.get("targets") or []:
        lines.append(f"  [{row.get('target', '')}] {row.get('path', '')}")
    return "\n".join(lines)


def _emit_log_payload(out: dict, *, color: bool) -> None:
    log_obj = out.get("log")
    if isinstance(log_obj, dict):
        if "data" in log_obj:
            from remote_run_local.service import exec_ops

            exec_ops.output_log_bytes(
                base64.b64decode(log_obj["data"]),
                codecs.getincrementaldecoder("utf-8")(errors="replace"),
                raw_log=True, final=True,
            )
        elif log_obj.get("text"):
            text = str(log_obj["text"])
            sys.stdout.write(text if text.endswith("\n") else text + "\n")
            sys.stdout.flush()
    st = _status_badge(str(out.get("status", "unknown")), color=_color_enabled(sys.stderr))
    rid = out.get("run_id", "")
    lbl = f" [{out['label']}]" if out.get("label") else ""
    ec = out.get("exit_code")
    ec_s = f" exit={ec}" if ec is not None else ""
    dur = _fmt_dur(out.get("elapsed_sec"))
    trunc = ""
    if isinstance(log_obj, dict) and log_obj.get("truncated"):
        trunc = f" (showing tail of {_fmt_bytes(log_obj.get('total_bytes', 0))})"
    print(f"remote-run: {rid}{lbl} on {out.get('host', '')} — {st}{ec_s} ({dur}){trunc}", file=sys.stderr)
    if out.get("error"):
        print(f"remote-run: error: {out['error']}", file=sys.stderr)


def render_human(action: str, out: dict, *, streamed: bool = False) -> None:
    """Render any service result cleanly for a human terminal."""
    color = _color_enabled(sys.stdout)
    if action == "host_ls":
        print(_render_host_ls(out, color=color))
        return
    if action == "host_probe":
        print(_render_host_probe(out, color=color))
        return
    if action == "host_add":
        print(_render_host_add(out, color=color))
        return
    if action == "host_rm":
        print(_render_host_rm(out, color=color))
        return
    if action == "doctor":
        print(_render_doctor_fleet(out, color=color) if out.get("all_hosts") else _render_doctor_single(out, color=color))
        return
    if action == "prune":
        print(_render_prune(out, color=color))
        return
    if action == "bind_inspect":
        print(_render_bind_inspect(out, color=color))
        return
    if action in ("bind_set", "bind_rm"):
        print(_render_bind_mutation(out, color=color))
        return
    if action == "ps":
        print(_render_ps(out, color=color))
        return
    if action == "cancel":
        print(_render_cancel(out, color=color))
        return
    if action == "push":
        print(_render_push(out, color=color))
        return
    if action == "pull":
        print(_render_pull(out, color=color))
        return
    if action == "ssh_sessions":
        print(_render_ssh_sessions(out, color=color))
        return
    if action == "tunnel":
        print(_render_tunnel(out, color=color))
        return
    if action == "skill_path":
        print(_render_skill_path(out, color=color))
        return
    if action == "skill_install":
        print(_render_skill_install(out, color=color))
        return
    if action == "ssh_interactive":
        print(f"SSH dry-run -> {out.get('host', '')} ({out.get('workdir') or '$HOME'}): {' '.join(out.get('argv') or [])}")
        return
    if action == "run_sync":
        print(_render_sync(out, color=color))
        return
    if action in ("run", "logs"):
        if out.get("status") == "busy":
            blockers = ", ".join(out.get("blocked_by_runs") or out.get("active_workdir_runs") or [])
            print(
                f"{_c('Busy', '31;1', color=color)} on {out.get('host', '')}: {out.get('reason', 'busy')}"
                + (f" (blocked by: {blockers})" if blockers else "")
            )
            if out.get("next_action"):
                print(f"  {out['next_action']}")
            return
        if streamed:
            _emit_log_payload({**out, "log": None}, color=color)
            return
        if out.get("detached") and "log" not in out:
            lbl = f" [{out['label']}]" if out.get("label") else ""
            print(
                f"{_c('Submitted', '32;1', color=color)} {out.get('run_id', '')}{lbl} on {out.get('host', '')} "
                f"[{_status_badge(str(out.get('status', 'queued')), color=color)}]"
            )
            if out.get("next_action"):
                print(f"  {out['next_action']}")
            return
        _emit_log_payload(out, color=color)
        return
    print(str(out))
