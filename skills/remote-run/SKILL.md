---
name: remote-run
description: Offload arbitrary commands, builds, tests, scripts, and GPU training from a local laptop workspace to any configured remote Linux host, sync code safely without ghost files, manage opt-in persistent sessions, and pull results back. Use when the user asks to run, test, build, debug, monitor, train, or configure remote Linux/WSL2 hosts or projects.
---

# remote-run (v2)

Run CPU or multi-GPU commands on isolated remote Linux/WSL2 hosts (zero remote install) while keeping editing local.

## Dispatch Reporting (Mandatory)

> After each dispatch decision, tell the user whether the job was submitted, queued, deferred before submission, or left unconfirmed. Give the host and run ID when known, the observed constraint or reason for deferring, and the next action.

- A `ready` doctor check does **not** mean GPUs are unlocked; sync refusals happen before submit (**deferred**); receipt + `wait_error` confirms launch; submit transport/timeout errors leave status **unconfirmed** (check `remote_status` with the error's `host` and `run_id` before retrying).

## Onboarding & Configuration Gate

- Follow [references/onboarding.md](references/onboarding.md) for any new host, new project, or added host (**Detect -> Probe -> Approval Card & Hard STOP -> Apply -> Verify**).
- Never mutate `hosts.toml` (`remote_host_upsert`), XDG bindings (`remote_bind`/`remote_unbind`), `.remote-run.toml`, or `~/.ssh/config` without explicit user approval, and never pass secrets via tool params.
- If `remote_hosts` shows `configured: false`, run `remote_host_probe` and propose `hosts.toml`. If you build a durable remote venv, propose a `remote_bind` update.

## Host Placement & Multi-Host Affinity

1. **Observe fleet before GPU placement**:
   - Always pass explicit absolute `repo` on project-scoped MCP calls.
   - Call `remote_doctor(repo=<abs_path>, all_hosts=true)` before first GPU placement, before switching hosts, before parallel batches, or before a multi-host burst (use `remote_config` when inspecting `path_layers`, `bound_hosts`, or sync/pull policy).
   - Check `configured_devices` vs `bound_gpus`, GPU telemetry (`locked_by_runs`, VRAM, WSL `[N/A]` metrics), `resources`, `active_run_details` (`same_project`, `waiting_for_lock`, `blocked_by_runs`, `active_runs_truncated`), `host_note`, and `binding_note`. An `unreachable`/`config_error` host or `active_runs_truncated: true` cannot prove the fleet is idle.
2. **Project-wide single-GPU-host affinity (default)**:
   - Keep one project's active GPU work on **one** suitable host: prefer a suitable bound host already running `same_project: true` jobs, and route lighter GPU work to smaller idle bound hosts instead of crowding the largest card.
   - *"You can use both machines"* grants fleet access, **not** unsolicited dual-host fan-out for one project. Use two GPU hosts concurrently for one project **only** when the user explicitly requests a multi-host burst and complete fleet observation shows no competing demand (isolated hosts do not share workspaces, datasets, or checkpoints).
   - Pass `no_gpu: true` (`--no-gpu`) for pure CPU data prep, checks, or probes on GPU-bound repos. Invoke prebuilt venv/toolchain binaries from `environment.note`/`path_layers` directly instead of downloading duplicate environments.
3. **Queued GPU locks**:
   - When `queued` + `waiting_for_lock: true`, check `blocked_by_details`/`blocked_by_runs` and `doctor --all`. Keep waiting if blocked by `same_project: true` or if moving splits one project across GPU hosts; cancel and re-submit to an idle bound host only when blocked by a foreign project and VRAM/local checkpoints allow moving.

## Execute, Monitor & Pull

- **Execute** (`remote_exec` / `remote-run exec`): pass `argv` (preferred) OR bash `shell` (pipes/`&&`/session `cd`). In MCP, omit `repo` + set `no_sync: true` for ad-hoc commands (CLI: `--no-project --no-sync`). Batch remote inspections into one script; long jobs detach cleanly in `tmux`.
- **Workspaces**: default `P=1`; for multi-run batches sharing one snapshot within observed VRAM/RAM limits, launch one bounded `remote_exec` writing under `$REMOTE_RUN_ARTIFACTS/<exp>/`. Sync rejects active workspaces: use `no_sync: true` (`--no-sync`) if code is unchanged, or `--workspace <name>` (`workspace`) / another worktree (shares `shared/`).
- **Monitor & pull**: pass the receipt's `host` to `remote_status`/`remote_cancel`/`remote_pull`. In MCP `remote_status`, pass `offset` with backoff and `wait` 30–90s; in CLI use `--until-done` for long waits (`--tail-bytes`, avoid `| tail`). Pull small outputs once via `remote_pull` (CLI for huge dirs). Restart long-lived MCP clients after upgrades.

## References

- [references/onboarding.md](references/onboarding.md) — Host/project onboarding & Approval Cards.
- [references/schema-and-setup.md](references/schema-and-setup.md) — v2 3-layer schema, `SSH_AUTH_SOCK`, v1->v2 migration.
