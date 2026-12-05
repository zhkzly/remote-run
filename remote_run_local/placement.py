"""Pure-stdlib, zero-SSH compute-pool requirement validation and candidate host placement."""
from __future__ import annotations

import math

from remote_run_local.config import check_keys
from remote_worker import identifier, posix_env_name, rel_path, remote_path

REQUIRE_KEYS = {
    "min_vram_gib",
    "min_ram_gib",
    "min_cpus",
    "min_disk_gib",
    "paths",
    "cmds",
    "hosts",
    "exclude_hosts",
    "exclude_wsl2",
    "allow_unbound",
}


def validate_check_path_spec(value: object) -> str:
    """Validate read-only doctor/placement path check syntax without touching the remote host."""
    if not isinstance(value, str) or not value or any(ord(c) < 32 for c in value):
        raise ValueError(f"Invalid path check spec {value!r}")
    if value.startswith("shared:"):
        sub = value[len("shared:"):]
        if sub not in ("", "."):
            rel_path(sub, "shared check_path")
        return value
    if value.startswith("workspace:"):
        sub = value[len("workspace:"):]
        if sub not in ("", "."):
            rel_path(sub, "workspace check_path")
        return value
    if value.startswith("env:"):
        body = value[len("env:"):]
        if "/" in body:
            var, sub = body.split("/", 1)
            posix_env_name(var, "env check_path variable")
            if sub:
                rel_path(sub, "env check_path subpath")
        else:
            posix_env_name(body, "env check_path variable")
        return value
    if value.startswith("/") or value.startswith("~"):
        return remote_path(value, "check_path")
    raise ValueError(
        f"Invalid path check {value!r}; expected 'shared:<rel>', 'workspace:<rel>', 'env:<VAR>[/<rel>]', '/...', or '~/...'"
    )


def _non_neg_float(value: object, label: str) -> float | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value < 0:
        raise ValueError(f"{label} must be a finite non-negative number, got {value!r}")
    return float(value)


def _str_list(value: object, label: str) -> list[str]:
    if value is None:
        return []
    if not isinstance(value, list) or not all(isinstance(x, str) and x and all(ord(c) >= 32 for c in x) for x in value):
        raise ValueError(f"{label} must be a list of non-empty strings")
    return list(value)


def normalize_requirements(require: dict | None) -> dict:
    """Validate and canonicalize flat task placement requirements."""
    if require is None:
        raw: dict = {}
    else:
        if not isinstance(require, dict):
            raise ValueError("require must be a mapping/object")
        check_keys(require, REQUIRE_KEYS, "require")
        raw = require

    min_cpus_raw = raw.get("min_cpus")
    min_cpus: int | None = None
    if min_cpus_raw is not None:
        if isinstance(min_cpus_raw, bool) or not isinstance(min_cpus_raw, int) or min_cpus_raw < 1:
            raise ValueError(f"require.min_cpus must be an integer >= 1, got {min_cpus_raw!r}")
        min_cpus = min_cpus_raw

    for flag in ("exclude_wsl2", "allow_unbound"):
        if flag in raw and raw[flag] is not None and not isinstance(raw[flag], bool):
            raise ValueError(f"require.{flag} must be a boolean")

    paths = [validate_check_path_spec(p) for p in _str_list(raw.get("paths"), "require.paths")]
    cmds = _str_list(raw.get("cmds"), "require.cmds")
    hosts = [identifier(h, "require.hosts") for h in _str_list(raw.get("hosts"), "require.hosts")]
    exclude_hosts = [identifier(h, "require.exclude_hosts") for h in _str_list(raw.get("exclude_hosts"), "require.exclude_hosts")]

    return {
        "min_vram_gib": _non_neg_float(raw.get("min_vram_gib"), "require.min_vram_gib"),
        "min_ram_gib": _non_neg_float(raw.get("min_ram_gib"), "require.min_ram_gib"),
        "min_cpus": min_cpus,
        "min_disk_gib": _non_neg_float(raw.get("min_disk_gib"), "require.min_disk_gib"),
        "paths": paths,
        "cmds": cmds,
        "hosts": hosts,
        "exclude_hosts": exclude_hosts,
        "exclude_wsl2": bool(raw.get("exclude_wsl2", False)),
        "allow_unbound": bool(raw.get("allow_unbound", False)),
    }


def _active_workspace_blockers(host_entry: dict, workspace_id: str) -> list[str]:
    target_ws = workspace_id or "default"
    blockers: list[str] = []
    for row in host_entry.get("active_run_details") or ():
        if not row.get("same_project"):
            continue
        row_ws = row.get("workspace_id") or "default"
        if row_ws == target_ws and row.get("run_id"):
            blockers.append(str(row["run_id"]))
    return blockers


def evaluate_fleet(
    fleet_doctor: dict,
    *,
    require: dict | None = None,
    want_gpu: bool = True,
    requested_gpus: list[int] | None = None,
    policy: str = "fit",
    prefer_hosts: list[str] | tuple[str, ...] = (),
    checking_sync: bool = False,
    workspace_id: str = "",
) -> dict:
    """Filter admissible hosts from `doctor --all` output and rank idle vs busy candidates."""
    if policy not in ("fit", "fast"):
        raise ValueError(f"Invalid placement policy {policy!r}; expected 'fit' or 'fast'")
    req = normalize_requirements(require)
    prefer_list = [identifier(h, "prefer_hosts") for h in prefer_hosts]
    prefer_idx = {h: i for i, h in enumerate(prefer_list)}

    hosts = list(fleet_doctor.get("hosts") or ())
    any_bound = any(bool(h.get("bound")) for h in hosts)
    require_bound = any_bound and not req["allow_unbound"]
    allowed_set = set(req["hosts"])
    excluded_set = set(req["exclude_hosts"])

    idle_items: list[tuple[tuple, str]] = []
    busy_items: list[tuple[tuple, dict]] = []
    rejected: list[dict] = []
    warnings: list[str] = []

    for h in hosts:
        hname = str(h.get("host", ""))
        reasons: list[str] = []
        status = str(h.get("status", "unknown"))

        if allowed_set and hname not in allowed_set:
            reasons.append("not_in_candidate_hosts")
        if hname in excluded_set:
            reasons.append("excluded_host")
        if require_bound and not h.get("bound"):
            reasons.append("unbound")

        if status != "ready":
            err_msg = h.get("error") or h.get("gpu_error") or ""
            detail_parts = []
            if h.get("missing_tools"):
                detail_parts.append(f"missing_tools={h['missing_tools']}")
            if h.get("failed_commands"):
                detail_parts.append(f"failed_commands={h['failed_commands']}")
            if h.get("missing_paths"):
                detail_parts.append(f"missing_paths={h['missing_paths']}")
            if err_msg:
                detail_parts.append(str(err_msg))
            suffix = f" ({'; '.join(detail_parts)})" if detail_parts else ""
            reasons.append(f"status={status}{suffix}")
        else:
            if h.get("missing_paths"):
                reasons.append(f"missing_paths={h['missing_paths']}")
            if h.get("failed_commands"):
                reasons.append(f"failed_commands={h['failed_commands']}")
            if h.get("missing_tools"):
                reasons.append(f"missing_tools={h['missing_tools']}")

        res = h.get("resources") or {}
        is_wsl2 = bool(h.get("is_wsl2", res.get("is_wsl2", False)))
        if status in ("ready", "checks_failed"):
            if req["exclude_wsl2"] and is_wsl2:
                reasons.append("wsl2_excluded")
            ram_avail = res.get("ram_available_gib")
            if req["min_ram_gib"] is not None and (ram_avail is None or ram_avail < req["min_ram_gib"]):
                reasons.append(f"ram_insufficient({ram_avail}<{req['min_ram_gib']})")
            cpu_count = res.get("cpu_count")
            if req["min_cpus"] is not None and (cpu_count is None or cpu_count < req["min_cpus"]):
                reasons.append(f"cpus_insufficient({cpu_count}<{req['min_cpus']})")
            disk_free = res.get("root_disk_free_gib")
            if req["min_disk_gib"] is not None and (disk_free is None or disk_free < req["min_disk_gib"]):
                reasons.append(f"disk_insufficient({disk_free}<{req['min_disk_gib']})")
            if checking_sync and h.get("workspace_state") == "unmanaged_nonempty":
                reasons.append("workspace_unmanaged_nonempty")

        target_obs: list[dict] = []
        if want_gpu and status in ("ready", "checks_failed"):
            if requested_gpus:
                target_idx = list(requested_gpus)
            elif h.get("bound_gpus"):
                target_idx = list(h["bound_gpus"])
            elif h.get("configured_devices"):
                target_idx = [h["configured_devices"][0]]
            else:
                target_idx = []

            if not target_idx:
                reasons.append("no_gpu_configured")
            else:
                obs_by_idx = {g.get("index"): g for g in (h.get("gpus") or ())}
                missing_gpu = [idx for idx in target_idx if idx not in obs_by_idx]
                if missing_gpu:
                    reasons.append(f"gpu_not_observed={missing_gpu}")
                else:
                    target_obs = [obs_by_idx[idx] for idx in target_idx]
                    if req["min_vram_gib"] is not None:
                        min_vram_mib = round(req["min_vram_gib"] * 1024)
                        for g in target_obs:
                            total_mib = g.get("memory_mib")
                            free_mib = g.get("memory_free_mib")
                            g_free = bool(
                                g.get(
                                    "lock_free",
                                    not g.get("locked_by_runs")
                                    and not g.get("starting_runs")
                                    and not g.get("locked_externally"),
                                )
                            )
                            if total_mib is not None and total_mib < min_vram_mib:
                                reasons.append(f"vram_total_insufficient(gpu={g.get('index')},{total_mib}<{min_vram_mib})")
                            elif g_free:
                                if free_mib is not None and free_mib < min_vram_mib:
                                    reasons.append(f"vram_free_insufficient(gpu={g.get('index')},{free_mib}<{min_vram_mib})")
                                elif free_mib is None and (total_mib is None or total_mib >= min_vram_mib):
                                    warnings.append(
                                        f"{hname}: gpu {g.get('index')} memory_free_mib unavailable (WSL2); relied on total VRAM + GPU lock"
                                    )

        if reasons:
            rejected.append({"host": hname, "reasons": reasons})
            continue

        ws_blockers = _active_workspace_blockers(h, workspace_id) if checking_sync else []
        if want_gpu:
            gpus_free = all(
                bool(g.get("lock_free", not g.get("locked_by_runs") and not g.get("starting_runs") and not g.get("locked_externally")))
                for g in target_obs
            )
        else:
            gpus_free = True
        is_idle = gpus_free and not ws_blockers

        pref_rank = prefer_idx.get(hname, len(prefer_list))
        swap_hot = (res.get("swap_used_gib") or 0.0) >= 1.0
        ram_avail_val = float(res.get("ram_available_gib") or 0.0)
        cpu_count_val = int(res.get("cpu_count") or 0)
        loadavg = res.get("loadavg")
        load_ratio = (float(loadavg[0]) / cpu_count_val) if (loadavg and cpu_count_val > 0) else 0.0
        not_default = not bool(h.get("is_default", False))

        if is_idle:
            if want_gpu:
                vrams = [int(g.get("memory_mib") or 0) for g in target_obs]
                if policy == "fit":
                    key: tuple = (pref_rank, min(vrams) if vrams else 0, swap_hot, is_wsl2, -ram_avail_val, not_default, hname)
                else:
                    key = (pref_rank, -(max(vrams) if vrams else 0), swap_hot, is_wsl2, -cpu_count_val, not_default, hname)
            else:
                has_gpu_dev = bool(h.get("configured_devices"))
                if policy == "fit":
                    key = (pref_rank, has_gpu_dev, swap_hot, is_wsl2, -ram_avail_val, load_ratio, not_default, hname)
                else:
                    key = (pref_rank, -cpu_count_val, swap_hot, is_wsl2, -ram_avail_val, not_default, hname)
            idle_items.append((key, hname))
        else:
            blockers: list[str] = []
            locked_ext = False
            for g in target_obs:
                for rid in (*g.get("locked_by_runs", ()), *g.get("starting_runs", ())):
                    if rid not in blockers:
                        blockers.append(rid)
                if g.get("locked_externally"):
                    locked_ext = True
            for rid in ws_blockers:
                if rid not in blockers:
                    blockers.append(rid)
            queue_depth = sum(
                1
                for row in (h.get("active_run_details") or ())
                if row.get("gpus") or row.get("waiting_for_lock")
            )
            entry: dict = {"host": hname, "queue_depth": queue_depth, "blocked_by_runs": blockers}
            if ws_blockers and gpus_free:
                entry["reason"] = "workspace_active"
            elif locked_ext and not blockers:
                entry["locked_externally"] = True
            busy_items.append(((pref_rank, queue_depth, not_default, hname), entry))

    idle_items.sort(key=lambda item: item[0])
    busy_items.sort(key=lambda item: item[0])
    idle_names = [name for _, name in idle_items]
    busy_candidates = [entry for _, entry in busy_items]

    return {
        "policy": policy,
        "want_gpu": want_gpu,
        "recommended_host": idle_names[0] if idle_names else None,
        "idle_candidates": idle_names,
        "busy_candidates": busy_candidates,
        "rejected": rejected,
        "warnings": warnings,
    }
