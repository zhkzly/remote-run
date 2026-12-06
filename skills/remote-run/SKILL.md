---
name: remote-run
description: Offload builds, tests, scripts, and GPU workloads from local workspaces to remote Linux/WSL2 hosts over SSH with safe manifest sync, push/transfer/pull, and sessions. Use when the user asks to run, build, test, debug, monitor, transfer, or configure remote hosts or projects.
---

# remote-run (v2)

Run CPU or GPU commands on isolated remote Linux/WSL2 hosts (zero remote install) while keeping editing, VCS, and credentials local.

## Dispatch Reporting (Mandatory)

> After every dispatch, state whether the job was **submitted**, **queued**, **busy (not queued)**, **deferred before submit**, or **unconfirmed**. Include **host**, **run_id**, observed reason, and **next action**.

- `doctor` `ready` proves reachability, not idle GPUs; sync failures defer before submit; `submit` transport/timeout errors leave status **unconfirmed** — check `remote_status(host=..., run_id=...)` before retrying.

## Onboarding & Configuration Gate

- Follow [references/onboarding.md](references/onboarding.md) for any new host, project, or added host slot (**Detect -> Probe -> Approval Card & STOP -> Apply -> Verify**).
- Never mutate `hosts.toml`, XDG bindings, `.remote-run.toml`, or `~/.ssh/config` without explicit approval, and never pass secrets via tool params.
- Keep hardware specs and host-wide defaults in `hosts.toml`; keep `binding.note` scoped to project envs/data only. Show `<repo-name> @ <host>` in proposals (never 64-char binding SHA filenames).

## Fleet Placement & Shared Compute Pool

1. **Observe fleet first via `remote_doctor(repo=<abs_path>, all_hosts=true)`** (never run ad-hoc `remote_exec` resource probes; pass `check_paths` / `check_cmds` for read-only readiness checks and `remote_config` for `bound_hosts`, `path_layers`, and policies):
   - Always pass explicit absolute `repo` on project MCP calls.
   - Single-host `remote_doctor` reports `note`, `resources.is_wsl2`, and `gpu.idle_gpu_count`; `all_hosts=true` promotes `binding_note`, `is_wsl2`, `gpu_idle`, `idle_gpu_count`, `gpus[].lock_free`, `workspace_state`, and `active_run_details`.
   - `unreachable` / `config_error` hosts or `active_runs_truncated: true` cannot prove fleet idleness.
2. **Project-agnostic pool & explicit selection**:
   - Projects isolate workspaces, `shared/`, and runs — never machines. Route portable jobs to any healthy host meeting requirements; never preempt another project's GPU lock.
   - Pick `host` explicitly from `doctor --all`: set `no_gpu=true` (`--no-gpu`) for pure CPU jobs (`cargo test`, `cmake`, `go test`, `pytest`) on GPU-bound repos; prefer smaller idle GPUs for small runs so high-VRAM hosts stay free, or pin explicit `host` when homogeneous hardware is required across a comparison batch.
   - Use `if_busy="fail"` for non-blocking admission (`status="busy"`) and `timeout_sec` (`--timeout`) on unattended jobs (`SIGTERM -> SIGKILL` releases locks on hang).

## Execute, Consistency, Push, Transfer & Pull

- **Execute (`remote_exec` / `remote-run exec`)**: Pass `argv` (`["cargo", "test"]`, `["node", "--test"]`, `["pytest"]`) xor bash `shell`. For quick probes in a synced workspace use `no_sync=true` (`gpus=[0], if_busy="fail"` for GPU) rather than raw `ssh`. Ad-hoc host commands omit `repo` with `no_sync=true` (CLI: `--no-project --no-sync`).
- **Multi-host consistency**: Freeze/commit code before fanning out across hosts and verify matching `git_commit` + `sync_manifest_sha256` in receipts. Isolate concurrent runs via linked worktrees or `--workspace <name>` sharing immutable datasets in `$REMOTE_RUN_SHARED`. Write per-shard outputs under `$REMOTE_RUN_ARTIFACTS/<shard>/` (never append concurrently to one shared file) and pull small metrics/manifests before large binaries.
- **Push & Relay (`remote_push`, `remote_transfer`)**: Use `remote_push` for gitignored/external data to `shared/` or an existing `workspace` (`dry_run=true` first). Use `remote_transfer` for SHA-256 host-to-host project copies (`scope="workspace"|"shared"`). Prefer CLI (`remote-run push` / `transfer` / huge `pull`) for multi-GB data, or LAN object storage/NAS directly between compute hosts.
- **Monitor, Cancel & Pull**: Infer or pass `host` (`run-index.jsonl` / `repo`) on `remote_status` / `remote_cancel` / `remote_pull`. Use `log_grep` / `log_exclude` (`--grep` / `--exclude`) on `remote_status` when repetitive warnings crowd the log tail; page raw logs with `offset` (`wait <= 90` over MCP). In CLI, keep **one** `--until-done` watcher per `run_id` without `--offset` (its stdout stays silent until exit — check `remote_status` on timer wakeups). Pass `grace_sec` (<= 60s) on `remote_cancel`; pull atomically once via `remote_pull` (or `--shared-path` without `run_id`).

## References

- [references/onboarding.md](references/onboarding.md) — Host/project onboarding & Approval Cards.
- [references/schema-and-setup.md](references/schema-and-setup.md) — v2 3-layer schema, `SSH_AUTH_SOCK`, v1->v2 migration.
