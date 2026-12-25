"""Clean TTY-aware human renderers (`NO_COLOR`/`TERM=dumb` compliant)."""
from __future__ import annotations

import os
import shutil
import sys


def _color_enabled(stream=None) -> bool:
    st = sys.stdout if stream is None else stream
    if os.environ.get("NO_COLOR") is not None or os.environ.get("TERM", "") == "dumb":
        return False
    return bool(getattr(st, "isatty", lambda: False)())


def _c(text: str, code: str, *, color: bool) -> str:
    return f"\033[{code}m{text}\033[0m" if color else text


def _badge(status: str, *, color: bool) -> str:
    st = status or "unknown"
    if st in ("ready", "ok", "completed", "synced", "pushed", "pulled", "pruned", "installed"):
        return _c(st, "32", color=color)
    if st in ("running",):
        return _c(st, "36;1", color=color)
    if st in ("queued", "dry_run", "cancelled", "cancelling", "detached", "removed"):
        return _c(st, "33", color=color)
    if st in ("failed", "timed_out", "interrupted", "busy", "unconfirmed", "degraded", "unreachable", "corrupt"):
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


def _vis_len(s: str) -> int:
    out, esc = 0, False
    for ch in s:
        if esc:
            esc = (ch != "m")
        elif ch == "\033":
            esc = True
        else:
            out += 1
    return out


def _pad(s: str, width: int) -> str:
    return s + (" " * max(0, width - _vis_len(s)))


def _render_table(headers: list[str], rows: list[list[str]], *, color: bool) -> str:
    term_w = shutil.get_terminal_size((120, 24)).columns
    ncols = len(headers)
    widths = [len(h) for h in headers]
    for row in rows:
        for i in range(min(ncols, len(row))):
            widths[i] = max(widths[i], _vis_len(row[i]))
    prefix_w = sum(widths[:-1]) + 2 * max(0, ncols - 1)
    last_max = max(20, term_w - prefix_w)
    lines = ["  ".join(_c(_pad(h, widths[i]), "1", color=color) for i, h in enumerate(headers))]
    for row in rows:
        cells = [
            _pad(row[i], widths[i]) if i < ncols - 1 else _clip(row[i], last_max)
            for i in range(ncols)
        ]
        lines.append("  ".join(cells))
    return "\n".join(lines)


def _render_kv(pairs: list[tuple[str, str]], *, color: bool) -> str:
    if not pairs:
        return ""
    w = max(len(k) for k, _ in pairs)
    return "\n".join(f"  {_c(k.ljust(w), '2', color=color)}  {v}" for k, v in pairs)


def _fmt_vram(g: dict) -> str:
    free_m = g.get("memory_free_mib")
    tot_m = g.get("memory_mib")
    if isinstance(free_m, int) and isinstance(tot_m, int) and tot_m > 0:
        if tot_m >= 1024:
            return f"{free_m / 1024:.1f}/{tot_m / 1024:.1f} GiB"
        return f"{free_m}/{tot_m} MiB"
    if isinstance(tot_m, int) and tot_m > 0:
        return f"{tot_m / 1024:.1f} GiB" if tot_m >= 1024 else f"{tot_m} MiB"
    return "-"


def _fmt_prio(val: object) -> str:
    if isinstance(val, bool) or not isinstance(val, int) or val == 0:
        return ""
    if val == 10:
        return "high"
    if val == -10:
        return "low"
    return f"p={val}"


def _fmt_status_cell(row: dict, *, color: bool) -> str:
    st = str(row.get("status", "?"))
    cell = _badge(st, color=color)
    if st == "queued" and row.get("queue_position"):
        prio_s = _fmt_prio(row.get("priority"))
        tag = f"#{row['queue_position']}({prio_s})" if prio_s else f"#{row['queue_position']}"
        cell = f"{cell} {tag}"
    return cell


def _render_status(data: dict, *, color: bool) -> str:
    cfg_err = data.get("config_error")
    err_line = f"{_c('config error:', '31;1', color=color)} {cfg_err}" if cfg_err else ""
    hosts = data.get("hosts") or []
    if not hosts:
        msg = "No SSH hosts registered. Run `remote-run init` to configure one, or pass `--host user@host`."
        return f"{err_line}\n{msg}" if err_line else msg
    blocks: list[str] = [err_line] if err_line else []
    for h in hosts:
        name = h.get("host", "?")
        default_tag = " *" if h.get("is_default") else ""
        st = _badge(h.get("status", "unknown"), color=color)
        ssh_s = h.get("ssh", "")
        sys_m = h.get("system") or {}
        hw_bits: list[str] = []
        if sys_m.get("cpu_count"):
            hw_bits.append(f"CPU:{sys_m['cpu_count']}")
        if sys_m.get("ram_available_gib") is not None and sys_m.get("ram_gib") is not None:
            hw_bits.append(f"RAM:{sys_m['ram_available_gib']}/{sys_m['ram_gib']}G")
        if sys_m.get("disk_free_gib") is not None:
            hw_bits.append(f"Disk:{sys_m['disk_free_gib']}G free")
        hw = f"  [{', '.join(hw_bits)}]" if hw_bits else ""
        lines = [f"{_c(name + default_tag, '1', color=color)} ({ssh_s})  {st}{hw}"]
        if h.get("error"):
            lines.append(f"  error: {h['error']}")
        if h.get("root_error"):
            lines.append(f"  root error: {h['root_error']}")
        if h.get("workspace"):
            wline = f"  workspace: {h['workspace']} ({h.get('workspace_state', '?')})"
            if h.get("venv_check"):
                vc = h["venv_check"]
                wline += f"  venv:{vc.get('configured', '')} [{vc.get('status', '?')}]"
            lines.append(wline)
        elif h.get("venv_check"):
            vc = h["venv_check"]
            lines.append(f"  venv: {vc.get('configured', '')} [{vc.get('status', '?')}]")
        if h.get("workspace_error"):
            lines.append(f"  workspace error: {h['workspace_error']}")
        if h.get("missing_tools"):
            lines.append(f"  missing tools: {', '.join(h['missing_tools'])}")
        if h.get("wsl_nvidia_smi_hint"):
            lines.append(f"  hint: WSL2 nvidia-smi found at {h['wsl_nvidia_smi_hint']}")
        if h.get("gpu_error"):
            lines.append(f"  gpu probe: {h['gpu_error']}")
        gpus = h.get("gpus") or []
        if gpus:
            rows = []
            for g in gpus:
                if not g.get("allowed", True):
                    lock_s = "disabled"
                elif g.get("lock_free"):
                    lock_s = _c("free", "32", color=color)
                elif g.get("locked_externally"):
                    lock_s = _c("locked(ext)", "33", color=color)
                else:
                    lock_s = _c("locked", "33", color=color)
                util = f"{g['utilization_gpu_pct']}%" if isinstance(g.get("utilization_gpu_pct"), int) else "-"
                runs_s = ", ".join(g.get("locked_by_runs") or ()) or "-"
                rows.append([str(g["index"]), _clip(g.get("name", ""), 26), _fmt_vram(g), util, lock_s, runs_s])
            lines.append(_render_table(["GPU", "Model", "VRAM Free", "Util", "Lock", "Runs"], rows, color=color))
        active = h.get("active_run_details") or []
        if active:
            arows = []
            for r in active:
                gs = ",".join(str(x) for x in r.get("gpus") or ()) or "cpu"
                dur = _fmt_dur(r.get("elapsed_sec") if r.get("status") == "running" else r.get("queued_sec"))
                note = f"wait:{','.join(r['blocked_by_runs'])}" if r.get("blocked_by_runs") else (r.get("label") or "-")
                arows.append([r["run_id"], _fmt_status_cell(r, color=color), gs, dur, note])
            lines.append(_render_table(["Active Run", "Status", "GPUs", "Time", "Note"], arows, color=color))
        blocks.append("\n".join(lines))
    return "\n\n".join(blocks)


def _render_ps(data: dict, *, color: bool) -> str:
    runs = data.get("runs") or []
    if not runs:
        return f"No runs recorded on {data.get('host', 'host')}."
    rows: list[list[str]] = []
    for r in runs:
        gs = ",".join(str(x) for x in r.get("gpus") or ()) or "cpu"
        dur = _fmt_dur(r.get("elapsed_sec") if r.get("elapsed_sec") is not None else r.get("queued_sec"))
        cmd = r.get("label") or r.get("cmd_preview") or r.get("error") or "-"
        rows.append([r["run_id"], _fmt_status_cell(r, color=color), r.get("host", "-"), gs, dur, _clip(cmd, 60)])
    return _render_table(["Run ID", "Status", "Host", "GPUs", "Time", "Command"], rows, color=color)


def _render_run_or_logs(data: dict, *, color: bool) -> str:
    st = data.get("status", "unknown")
    if data.get("streamed"):
        return f"\n[{data.get('run_id', '')}] {_badge(st, color=color)} (exit={data.get('exit_code')}, elapsed={_fmt_dur(data.get('elapsed_sec'))})"
    if st == "busy":
        lines = [f"{_badge('busy', color=color)}: {data.get('reason', 'resource_busy')}"]
        if data.get("blocked_by_runs"):
            lines.append(f"  blocked_by: {', '.join(data['blocked_by_runs'])}")
        if data.get("free_gpus") is not None:
            lines.append(f"  free_gpus: {data['free_gpus'] or 'none'}")
        return "\n".join(lines)
    if st == "unconfirmed":
        return f"{_badge('unconfirmed', color=color)}: run {data.get('run_id')} on {data.get('host')} ({data.get('error', '')})"
    rid = data.get("run_id", "")
    gpus = ",".join(str(x) for x in data.get("gpus") or ()) or "cpu"
    hdr = f"[{rid}] {_badge(st, color=color)}  host={data.get('host', '-')}  gpus={gpus}"
    if st == "queued" and data.get("queue_position"):
        hdr += f"  queue=#{data['queue_position']}"
    prio_s = _fmt_prio(data.get("priority"))
    if prio_s:
        hdr += f"  priority={prio_s}"
    if data.get("exit_code") is not None:
        hdr += f"  exit={data['exit_code']}"
    if data.get("elapsed_sec") is not None:
        hdr += f"  elapsed={_fmt_dur(data['elapsed_sec'])}"
    if data.get("cancelling") and st != "cancelling":
        hdr += "  [cancelling]"
    lines = [hdr]
    if data.get("blocked_by_runs"):
        lines.append(f"  waiting_for: {', '.join(data['blocked_by_runs'])}")
    if data.get("error"):
        lines.append(f"  error: {data['error']}")
    log_text = (data.get("log") or {}).get("text") or ""
    if log_text:
        lines.append(log_text.rstrip("\n"))
    return "\n".join(lines)


def _render_config(data: dict, *, color: bool) -> str:
    h = data.get("host") or {}
    ws = data.get("workspace")
    path_entries = [p.get("entry", "") for p in (data.get("path_layers") or ()) if p.get("entry")]
    pairs: list[tuple[str, str]] = [
        ("host", f"{h.get('name')} ({h.get('ssh')}) [{h.get('origin')}]"),
        ("remote_root", str(h.get("root", ""))),
        ("ssh_mux", str(h.get("ssh_mux", ""))),
        ("workspace", f"{ws['workdir']} [{ws['project_id']}/{ws['workspace_id']}]" if ws else "(none / ad-hoc)"),
        ("gpus", f"{data.get('gpus', 'none')} [{data.get('gpu_origin', 'default')}]"),
        ("venv", f"{data.get('venv') or '(none)'} [{data.get('venv_origin') or '-'}]"),
        ("path", ", ".join(path_entries) or "(none)"),
        ("env_keys", ", ".join((data.get("env_keys") or {}).keys()) or "(none)"),
        ("files", ", ".join(data.get("files_loaded") or ()) or "(defaults)"),
    ]
    if h.get("note"):
        pairs.append(("note", str(h["note"])))
    return _render_kv(pairs, color=color)


def _render_host_ls(data: dict, *, color: bool) -> str:
    hosts = data.get("hosts") or []
    if not hosts:
        return f"No hosts in {data.get('config_path')}."
    has_note = any(h.get("note") for h in hosts)
    headers = ["Host", "SSH", "GPUs", "Port", "Root"] + (["Note"] if has_note else [])
    rows = []
    for h in hosts:
        mark = "*" if h.get("default") else ""
        gs = "auto" if h.get("gpus") is None else ("none" if h["gpus"] == [] else ",".join(str(x) for x in h["gpus"]))
        row = [h["name"] + mark, h["ssh"], gs, str(h.get("port") or "-"), h["root"]]
        if has_note:
            row.append(str(h.get("note") or "-"))
        rows.append(row)
    return _render_table(headers, rows, color=color)


def render_human(subcmd: str, data: dict, *, next_hint: str = "", error: str = "", stream=None) -> str:
    color = _color_enabled(stream)
    if error:
        msg = f"{_c('error:', '31;1', color=color)} {error}"
        return f"{msg}\nNext: {next_hint}" if next_hint else msg

    out = ""
    if subcmd == "status":
        out = _render_status(data, color=color)
    elif subcmd == "ps":
        out = _render_ps(data, color=color)
    elif subcmd in ("run", "logs", "cancel"):
        out = _render_run_or_logs(data, color=color)
    elif subcmd == "config":
        out = _render_config(data, color=color)
    elif subcmd == "host_ls":
        out = _render_host_ls(data, color=color)
    elif subcmd == "sync":
        st = _badge(data.get("status", "ok"), color=color)
        if data.get("status") == "busy":
            out = _render_run_or_logs(data, color=color)
        else:
            out = (
                f"{st} {data.get('host', '')}:{data.get('workdir', '')} "
                f"({data.get('updated_count', 0)} updated / {data.get('files_considered', 0)} considered)"
            )
    elif subcmd == "push":
        st = _badge(data.get("status", "ok"), color=color)
        cnt = data.get("planned_files") if data.get("dry_run") else data.get("uploaded_count", 0)
        out = f"{st} {data.get('host', '')}:{data.get('target', '')}/{data.get('dest', '')} ({cnt} file(s), {_fmt_bytes(data.get('total_bytes', 0))})"
    elif subcmd == "pull":
        st = _badge(data.get("status", "ok"), color=color)
        out = f"{st} {data.get('pulled_count', 0)} file(s) -> {data.get('destination', '')}"
    elif subcmd == "clean":
        st = _badge(data.get("status", "ok"), color=color)
        out = f"{st} runs={data.get('runs_count', 0)} reclaimed={_fmt_bytes(data.get('reclaimed_bytes', 0))}"
        skipped = data.get("skipped_unmanaged") or []
        if skipped:
            out += "\n" + "\n".join(f"  skipped: {item}" for item in skipped)
    elif subcmd == "init":
        pairs = [
            ("status", _badge(data.get("status", "ok"), color=color)),
            ("host", f"{data.get('host', '')} ({data.get('ssh', '')})"),
            ("config", str(data.get("config_path", ""))),
        ]
        if data.get("project_local_config"):
            pairs.append(("project_local", str(data["project_local_config"])))
        out = _render_kv(pairs, color=color)
        if data.get("hints"):
            out += "\n" + "\n".join(f"  hint: {h}" for h in data["hints"])
    elif subcmd in ("ssh", "tunnel"):
        out = f"[{data.get('host', '')}] {_badge(data.get('status', 'ok'), color=color)} (exit={data.get('exit_code', 0)})"
    else:
        pairs = [(str(k), str(v)) for k, v in data.items() if not isinstance(v, (dict, list)) or k in ("files", "remaining_hosts", "targets")]
        out = _render_kv(pairs, color=color) if pairs else _badge(str(data.get("status", "ok")), color=color)

    if next_hint and not data.get("streamed"):
        out = f"{out}\nNext: {next_hint}" if out else f"Next: {next_hint}"
    return out
