---
name: remote-run
description: Offload arbitrary commands, builds, tests, scripts, and GPU training from a local laptop workspace to any configured remote Linux host, sync code safely without ghost files, push data bundles, transfer files between hosts, manage opt-in persistent sessions, and pull results back. Use when the user asks to run, test, build, debug, monitor, train, transfer, or configure remote Linux/WSL2 hosts or projects.
---

# remote-run (v2)

Run CPU or multi-GPU commands on isolated remote Linux/WSL2 hosts (zero remote install) while keeping editing local.

## Dispatch Reporting (Mandatory)

> After each dispatch decision, tell the user whether the job was submitted, queued, deferred before submission, or left unconfirmed. Give the host and run ID when known, the observed constraint or reason for deferring, and the next action.

- A `ready` doctor check does **not** mean GPUs are unlocked; sync refusals happen before submit (**deferred**); receipt + `wait_error` confirms launch; submit transport/timeout errors leave status **unconfirmed** (check `remote_status` with the error's `host` and `run_id` before retrying).

## Onboarding & Configuration Gate

- Follow [references/onboarding.md](references/onboarding.md) for any new host, new project, or added host (**Detect -> Probe -> Approval Card & Hard STOP -> Apply -> Verify**).
- Present human-readable targets (e.g. `<repo-name> @ <host>`, or `hosts.<H>`) rather than 64-char binding SHA filenames when proposing config edits. Put hardware specs and machine-wide env workarounds in `hosts.toml`; keep project `binding.note` scoped to project envs/data only.
- Never mutate `hosts.toml` (`remote_host_upsert`), XDG bindings (`remote_bind`/`remote_unbind`), `.remote-run.toml`, or `~/.ssh/config` without explicit user approval, and never pass secrets via tool params.
- If `remote_hosts` shows `configured: false`, run `remote_host_probe` and propose `hosts.toml`. If you build a durable remote venv, propose a `remote_bind` update.

## Host Placement & Shared Compute Pool

1. **Observe fleet via `remote_doctor` (never spawn ad-hoc `remote_exec` resource probes)**:
   - Always pass explicit absolute `repo` on project-scoped MCP calls.
   - Call `remote_doctor(repo=<abs_path>, all_hosts=true)` before GPU placement, switching hosts, or sizing batches (add `check_paths` / `require` to verify data & resource readiness in the same read-only call; use `remote_config` for `path_layers`, `bound_hosts`, and sync/pull policy).
   - `remote_doctor` already reports `cpu_count`, `ram_available_gib`, `swap_*`, `is_wsl2`, `workspace_state`, `gpu_idle` / `idle_gpu_count` / `lock_free` (including external `flock` holds and startup-grace runs), `active_run_details`, `host_note`, and `binding_note`.
   - An `unreachable`/`config_error` host or `active_runs_truncated: true` cannot prove the fleet is idle.
2. **Project-agnostic shared compute pool (not project-fenced)**:
   - Projects isolate workspaces, shared data, and audit trails — **never** machines. Route any job to any healthy bound host satisfying compute, environment, and data prerequisites, regardless of project. Cross-project red line: never preempt or cancel another project's GPU lock.
   - **Four universal task classes**:
     1. *Portable (default)*: pick any idle admissible host; when multiple GPU hosts are idle, pack smaller/longer GPU jobs onto smaller sufficient GPUs (`policy="fit"`) so larger GPUs remain open, and spill over freely when smaller GPUs are busy. Always pass `no_gpu: true` (`--no-gpu`) for pure CPU jobs on GPU-bound repos.
     2. *Homogeneous comparison cohort* (benchmarks/ablations requiring identical hardware/numerics): anchor on the first run's explicit `host`, pass explicit `host` for all remaining runs in the cohort, and record hardware metadata inside job outputs.
     3. *Independent parallel fan-out*: independent jobs (including across linked worktrees of one repo) may run concurrently on separate idle hosts — describe them explicitly as *independent per-host jobs (no shared FS or cross-host training comms)*.
     4. *Data-local / hardware-pinned*: specify explicit `host` or `check_paths`/`require.paths`; stage missing data explicitly with `remote_push`/`remote_transfer` instead of assuming shared disks.
3. **Non-blocking admission & unattended guardrails**:
   - Prefer `if_busy: "fail"` when probing or dispatching so contention returns `status="busy"` instead of silently queueing behind long foreign runs; opt into `auto_host: true` (`--auto`) only for portable jobs without explicit `run_id` retries (`auto_host` hard-stops without fallback if a submit times out unconfirmed).
   - Set `timeout_sec` (`--timeout`) on unattended runs so hung processes exit via `SIGTERM -> SIGKILL` and release GPU locks automatically. If queued (`waiting_for_lock: true`), inspect `blocked_by_details` and cancel/move only when blocked by a non-cohort run and data/VRAM permit.

## Execute, Monitor, Push, Transfer & Pull

- **Execute** (`remote_exec` / `remote-run exec`): pass `argv` (preferred) OR bash `shell` (pipes/`&&`/session `cd`). In MCP, omit `repo` + set `no_sync: true` for ad-hoc commands (CLI: `--no-project --no-sync`). Use `$REMOTE_RUN_SHARED` (`projects/<id>/shared`) for cross-worktree shared datasets/bundles instead of hardcoding remote root paths.
- **Workspaces & in-job concurrency**: default `P=1`; when running bounded multi-process jobs (`P>1`) within observed RAM/Swap/VRAM limits, mirror compact prefixed progress lines to stdout so `remote_status` sees sub-job progress without extra SSH probes, and write outputs under `$REMOTE_RUN_ARTIFACTS/<exp>/`. Sync refuses active workspaces: use `no_sync: true` if code is unchanged, or `--workspace <name>` (`workspace`) / another worktree (shares `shared/`).
- **Push & Cross-host transfer** (`remote_push`, `remote_transfer`):
  - Use `remote_push` to upload local gitignored/external data files or bundles to `shared/` (default) or an existing workspace (`dry_run: true` first for external or large paths).
  - Use `remote_transfer` to stream explicit project `paths` between configured hosts via local relay (`scope: "workspace"|"shared"`, SHA-256 verified, safe `overwrite=false` even during non-colliding active runs) instead of hand-crafting `ssh -A` + `rsync` commands. Prefer CLI `remote-run push` / `remote-run transfer` for multi-GB transfers to avoid MCP timeouts.
- **Monitor, cancel & pull**: pass the receipt's `host` (or rely on `repo`/local run-index fallback for recent runs) to `remote_status`/`remote_cancel`/`remote_pull`. In MCP `remote_status`, pass `offset` with backoff and `wait` 30–90s. For long CLI waits, keep **at most one** `--until-done` watcher per `run_id` (uses exponential backoff across transient SSH drops, configurable with `--retry-window`; on a `"still running"` notification, inspect progress via `remote_status(wait=0)` and let or replace the existing watcher — never stack duplicate `--until-done` jobs) and **omit `--offset` on `--until-done`** so completion returns the final tail (`--tail-bytes`, avoid `| tail`). Pass `grace_sec` (`--grace-sec`, up to 60s) on `remote_cancel` when stopping jobs with `SIGTERM` checkpoint handlers. Pull small outputs once via `remote_pull` (use `shared_paths=[...]` with or without `run_id` to pull `$REMOTE_RUN_SHARED` directly instead of copying via `$REMOTE_RUN_ARTIFACTS`; use CLI for huge dirs). Restart long-lived MCP clients after upgrades.

## References

- [references/onboarding.md](references/onboarding.md) — Host/project onboarding & Approval Cards.
- [references/schema-and-setup.md](references/schema-and-setup.md) — v2 3-layer schema, `SSH_AUTH_SOCK`, v1->v2 migration.
