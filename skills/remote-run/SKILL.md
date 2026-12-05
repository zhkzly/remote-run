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

## Host Placement & Multi-Host Affinity

1. **Observe fleet via `remote_doctor` (do NOT spawn `remote_exec` resource probes)**:
   - Always pass explicit absolute `repo` on project-scoped MCP calls.
   - Call `remote_doctor(repo=<abs_path>, all_hosts=true)` before first GPU placement, switching hosts, sizing batches, or user-requested multi-host use (use `remote_config` for `path_layers`, `bound_hosts`, and sync/pull policy).
   - **Never** launch ad-hoc `remote_exec("free -h && nproc")` just to read CPU/RAM/Swap/GPU/active counts — `remote_doctor` already reports `cpu_count` (unaffected by `OMP_NUM_THREADS`), `ram_available_gib`, `swap_total_gib`/`swap_used_gib`, `active_run_details` (including `child_procs`, `same_project`, `waiting_for_lock`, `blocked_by_runs`), `host_note`, and `binding_note`. (Use `remote_host_probe` only when inspecting a separate non-root mount.)
   - An `unreachable`/`config_error` host or `active_runs_truncated: true` cannot prove the fleet is idle.
2. **Project-wide single-GPU-host affinity (default)**:
   - Keep one project's active GPU work on **one** suitable host: prefer a suitable bound host already running `same_project: true` jobs, and route lighter GPU work to smaller idle bound hosts instead of crowding the largest card.
   - *"You can use both machines"* grants fleet access across sessions/projects, **not** unsolicited dual-host fan-out for one project. Use two GPU hosts concurrently for one project **only** when the user explicitly asks for independent per-host jobs across hosts and complete fleet observation shows no competing demand. Avoid ambiguous *"dual-host parallel / 双机并行"* phrasing that sounds like distributed TP/DDP training — state *"independent per-host jobs (no shared FS or cross-host training comms)"*.
   - Pass `no_gpu: true` (`--no-gpu`) for pure CPU work on GPU-bound repos. Invoke prebuilt binaries from `environment.note`/`path_layers` directly instead of downloading duplicate environments.
3. **Queued GPU locks**:
   - When `queued` + `waiting_for_lock: true`, check `blocked_by_details`/`blocked_by_runs` and `doctor --all`. Keep waiting if blocked by `same_project: true` or if moving splits one project across GPU hosts; cancel and move only when blocked by a foreign project and VRAM/checkpoints permit.

## Execute, Monitor, Push, Transfer & Pull

- **Execute** (`remote_exec` / `remote-run exec`): pass `argv` (preferred) OR bash `shell` (pipes/`&&`/session `cd`). In MCP, omit `repo` + set `no_sync: true` for ad-hoc commands (CLI: `--no-project --no-sync`). Use `$REMOTE_RUN_SHARED` (`projects/<id>/shared`) for cross-worktree shared datasets/bundles instead of hardcoding remote root paths.
- **Workspaces & in-job concurrency**: default `P=1`; when running bounded multi-process jobs (`P>1`) within observed RAM/Swap/VRAM limits, mirror compact prefixed progress lines to stdout so `remote_status` sees sub-job progress without extra SSH probes, and write outputs under `$REMOTE_RUN_ARTIFACTS/<exp>/`. Sync refuses active workspaces: use `no_sync: true` if code is unchanged, or `--workspace <name>` (`workspace`) / another worktree (shares `shared/`).
- **Push & Cross-host transfer** (`remote_push`, `remote_transfer`):
  - Use `remote_push` to upload local gitignored/external data files or bundles to `shared/` (default) or an existing workspace (`dry_run: true` first for external or large paths).
  - Use `remote_transfer` to stream explicit project `paths` between configured hosts via local relay (`scope: "workspace"|"shared"`, SHA-256 verified, safe `overwrite=false` even during non-colliding active runs) instead of hand-crafting `ssh -A` + `rsync` commands. Prefer CLI `remote-run push` / `remote-run transfer` for multi-GB transfers to avoid MCP timeouts.
- **Monitor, cancel & pull**: pass the receipt's `host` to `remote_status`/`remote_cancel`/`remote_pull`. In MCP `remote_status`, pass `offset` with backoff and `wait` 30–90s. For long CLI waits, keep **at most one** `--until-done` watcher per `run_id` (uses exponential backoff across transient SSH drops, configurable with `--retry-window`; on a `"still running"` notification, inspect progress via `remote_status(wait=0)` and let or replace the existing watcher — never stack duplicate `--until-done` jobs) and **omit `--offset` on `--until-done`** so completion returns the final tail (`--tail-bytes`, avoid `| tail`). Pass `grace_sec` (`--grace-sec`, up to 60s) on `remote_cancel` when stopping jobs with `SIGTERM` checkpoint handlers. Pull small outputs once via `remote_pull` (use `shared_paths=[...]` with or without `run_id` to pull `$REMOTE_RUN_SHARED` directly instead of copying via `$REMOTE_RUN_ARTIFACTS`; use CLI for huge dirs). Restart long-lived MCP clients after upgrades.

## References

- [references/onboarding.md](references/onboarding.md) — Host/project onboarding & Approval Cards.
- [references/schema-and-setup.md](references/schema-and-setup.md) — v2 3-layer schema, `SSH_AUTH_SOCK`, v1->v2 migration.
