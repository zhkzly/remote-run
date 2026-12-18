---
name: remote-run
description: Offload builds, tests, scripts, and GPU workloads from local workspaces to remote Linux/WSL2 hosts over SSH with safe manifest sync, push/transfer/pull, direct host shells, and sessions. Use when the user asks to run, build, test, debug, monitor, transfer, query shell state, or configure remote hosts or projects.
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

- **Route `remote_shell` vs `remote_exec`**: use `remote_shell` (`remote-run shell`) for host-level ad-hoc/read-only shell commands (normally one SSH call on the POSIX success path, with bounded extra probes only for `auto` bash→`/bin/sh` fallback or Windows detection; no sync, no worker/tmux/remote Python, zero remote files/dirs, optional local persistent `cwd`/`env`/`umask` session; commands capped at 64 KiB UTF-8; CLI `COMMAND` is one quoted string with `--` before leading-dash commands). It never loads project `.remote-run.toml` and refuses explicit `cwd` under managed `<root>/{projects,runs,locks,sessions,cache}` locally and again in the remote wrapper after resolving remote `$HOME`/physical paths (`managed_root_refused`; advisory routing guard, not a sandbox). Timeout enforces one hard local wall-clock deadline across lock wait/retries/drain/Windows detection and kills only the local SSH client group (best-effort remote SIGHUP; detached/nohup remote processes may survive — use `remote_exec --timeout` for enforced remote PGID cleanup). Use `remote_exec` for managed project workspaces, sync, GPU/workspace locks, artifacts, and durable runs. `remote_shell` returns `isError=false` when `status=="completed"` even if `exit_code!=0`; failures (`timed_out`, `transport_error`, `unsupported_platform`, `shell_unavailable`, `cwd_not_found`) set `isError=true` with full `structuredContent`; mid-command SSH rc 255 or incomplete protocol trailer is `transport_error`, while intentional trailer bypasses with non-255 complete exit remain `completed`/`trailer_missing`.
- **Execute (`remote_exec` / `remote-run exec`)**: Pass `argv` (`["cargo", "test"]`, `["node", "--test"]`, `["pytest"]`) xor bash `shell`. For quick probes in a synced workspace use `no_sync=true` (`gpus=[0], if_busy="fail"` for GPU) rather than raw `ssh`. Ad-hoc host commands omit `repo` with `no_sync=true` (CLI: `--no-project --no-sync`).
- **Shell continuity & OS tiers**: `remote_shell` sessions use `session` names and report `env_keys` only (never values); `cwd`/`env`/`umask` persist across non-zero exits, and state is endpoint-pinned (`ssh|port`) so changing hosts ignores old state with `reset_reason="endpoint_changed"`. State dirs are tightened to `0700`/files `0600`; symlink/permissive/oversize files are refused, corrupt JSON or non-object JSON roots self-heal with `reset_reason="corrupt_state"` (`remote_session list` reports a `status:"corrupt"` row); baseline env excludes the `SSH_*` prefix; missing explicit `cwd` preserves state; missing saved cwd falls back to `$HOME` with a warning. `remote_session(action="list"|"reset", scope="shell")` works offline locally. `host probe`/`doctor` are strictly read-only locally (`control_mode="reuse"`: never create `$XDG_CACHE_HOME/remote-run/ssh` or a new ControlMaster), truncated probe output fails with `probe_output_truncated`, and shell-tier `root_state` is advisory (`root_validation="shell_advisory"`) vs managed enrichment `"worker_authoritative"`. Shell fallback doctor reports `shared:`/`workspace:` checks as `managed_workspace_unavailable` and reports `shell`/`shell_policy`/`probe_shell`. `host probe`/`doctor` return `shell_ready` for bare POSIX hosts (no Python/tmux/rsync) and `windows_detected`/`unsupported_platform` for Windows (Phase 2, including Git Bash/MSYS/CYGWIN refused by the `remote_shell` wrapper before user code); `default_shell_hint` reflects actual OpenSSH `DefaultShell`/`%OS%` evidence (`cmd|powershell|pwsh|gitbash|unknown`) while installed PowerShell/`pwsh` versions are recorded under `available_shells`. For 2FA/HPC hosts set `ssh_mux = "config"` and pre-establish a user ControlMaster so OpenSSH honors `~/.ssh/config`; the tool never evicts user-owned sockets under `config`/`off`.
- **Multi-host consistency**: Freeze/commit code before fanning out across hosts and verify matching `git_commit` + `sync_manifest_sha256` in receipts. Isolate concurrent runs via linked worktrees or `--workspace <name>` sharing immutable datasets in `$REMOTE_RUN_SHARED`. Write per-shard outputs under `$REMOTE_RUN_ARTIFACTS/<shard>/` (never append concurrently to one shared file) and pull small metrics/manifests before large binaries.
- **Push & Relay (`remote_push`, `remote_transfer`)**: Use `remote_push` for gitignored/external data to `shared/` or an existing `workspace` (`dry_run=true` first). Use `remote_transfer` for SHA-256 host-to-host project copies (`scope="workspace"|"shared"`). Prefer CLI (`remote-run push` / `transfer` / huge `pull`) for multi-GB data, or LAN object storage/NAS directly between compute hosts.
- **Monitor, Cancel & Pull**: Infer or pass `host` (`run-index.jsonl` / `repo`) on `remote_status` / `remote_cancel` / `remote_pull`. Use `log_grep` / `log_exclude` (`--grep` / `--exclude`) on `remote_status` when repetitive warnings crowd the log tail; page raw logs with `offset` (`wait <= 90` over MCP). In CLI, keep **one** `--until-done` watcher per `run_id` without `--offset` (its stdout stays silent until exit — check `remote_status` on timer wakeups). Pass `grace_sec` (<= 60s) on `remote_cancel`; pull atomically once via `remote_pull` (or `--shared-path` without `run_id`).

## References

- [references/onboarding.md](references/onboarding.md) — Host/project onboarding & Approval Cards.
- [references/schema-and-setup.md](references/schema-and-setup.md) — v2 3-layer schema, `ssh_mux`/`shell` host keys, `SSH_AUTH_SOCK`, direct shell sessions, v1->v2 migration.
