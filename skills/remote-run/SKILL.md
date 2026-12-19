---
name: remote-run
description: Offload builds, tests, scripts, and GPU workloads from local workspaces to remote Linux/WSL2 hosts over SSH with safe manifest sync, push/pull, direct host shells, and sessions via the remote-run CLI. Use when the user asks to run, build, test, debug, monitor, sync files, query shell state, or configure remote hosts or projects.
---

# remote-run (v2)

Run CPU or GPU commands on isolated remote Linux/WSL2 hosts (zero remote install) while keeping editing, VCS, and credentials local. Invoke the `remote-run` CLI directly (structured JSON on stdout by default; pass `--json` on `shell` for JSON envelopes).

## Dispatch Reporting (Mandatory)

> After every `remote-run exec` dispatch, state whether the job was **submitted**, **queued**, **busy (not queued)**, **deferred before submit**, or **unconfirmed**. Include **host**, **run_id**, observed reason, and **next action**.

- `doctor` `ready` proves reachability, not idle GPUs; sync failures defer before submit; `submit` transport/timeout errors leave status **unconfirmed** — check `remote-run status --host <H> <run_id>` before retrying.

## Onboarding & Configuration Gate

- Follow [references/onboarding.md](references/onboarding.md) for any new host, project, or added host slot (**Detect -> Probe -> Approval Card & STOP -> Apply -> Verify**).
- Never mutate `hosts.toml`, XDG bindings, `.remote-run.toml`, or `~/.ssh/config` without explicit approval, and never pass raw secrets/tokens in CLI arguments.
- Keep hardware specs and host-wide defaults in `hosts.toml`; keep binding `--note` scoped to project envs/data only. Show `<repo-name> @ <host>` in proposals (never 64-char binding SHA filenames).

## Fleet Placement & Shared Compute Pool

1. **Observe fleet first via `remote-run doctor --repo <abs_path> --all`** (never run ad-hoc `exec` resource probes; pass `--check-path` / `--check-cmd` for read-only readiness checks and `remote-run config --repo <abs_path>` for `bound_hosts`, `path_layers`, and policies):
   - Pass explicit `--repo <abs_path>` when scripting outside the project root; otherwise CLI defaults `--repo` to cwd.
   - Single-host `doctor` reports `note`, `resources.is_wsl2`, and `gpu.idle_gpu_count`; `--all` promotes `binding_note`, `is_wsl2`, `gpu_idle`, `idle_gpu_count`, `gpus[].lock_free`, `workspace_state`, and `active_run_details`.
   - `unreachable` / `config_error` hosts or `active_runs_truncated: true` cannot prove fleet idleness.
2. **Project-agnostic pool & explicit selection**:
   - Projects isolate workspaces, `shared/`, and runs — never machines. Route portable jobs to any healthy host meeting requirements; never preempt another project's GPU lock.
   - Pick `--host` explicitly from `doctor --all`: set `--no-gpu` for pure CPU jobs (`cargo test`, `cmake`, `go test`, `pytest`) on GPU-bound repos; prefer smaller idle GPUs for small runs so high-VRAM hosts stay free, or pin explicit `--host` when homogeneous hardware is required across a batch.
   - Use `--if-busy fail` for non-blocking admission (`status="busy"`, exit 2) and `--timeout SEC` on unattended jobs (`SIGTERM -> SIGKILL` releases locks on hang).

## Execute, Continuity, Push & Pull

- **Route `shell` vs `exec`**: use `remote-run shell` for host-level ad-hoc/read-only shell commands (normally one SSH call on the POSIX success path, bounded extra probes only for `auto` bash->`/bin/sh` fallback or Windows detection; no sync, no worker/tmux/remote Python, zero remote files/dirs, optional local persistent `cwd`/`env`/`umask` session; 64 KiB UTF-8 cap). Pass one quoted `COMMAND` string (`--` before leading `-`) OR `--stdin` (prefer `remote-run shell --host <H> --stdin --json <<'EOF'` for multiline/quoted scripts to avoid local shell escaping). It never loads `.remote-run.toml` and refuses explicit `--cwd` under `<root>/{projects,runs,locks,sessions,cache}` locally and again remotely after resolving `$HOME`/physical paths (`managed_root_refused`; advisory routing guard, not a sandbox). Timeout is a hard local wall-clock deadline killing only the local SSH client group (detached/nohup remote processes may survive — use `remote-run exec --timeout` for enforced remote PGID cleanup). Default raw mode streams bytes (exit `0-255`, `124` on timeout, `1` on config/validation/transport/platform/`cwd_not_found`); `--json` emits JSON (local validation errors return `status="invalid_request"` + exit `1`; mid-command SSH 255 or incomplete trailers return `transport_error` + exit `1`, while intentional trailer bypasses with non-255 exit stay `completed`/`trailer_missing`).
- **Managed `remote-run exec`**: Pass `-- argv...` (`-- cargo test`, `-- pytest`) xor `--shell "..."`. For quick probes in a synced workspace use `--no-sync` (`--gpus 0 --if-busy fail` for GPU) rather than raw `ssh`. Ad-hoc host runs use `--no-project --no-sync`.
- **Shell continuity & OS tiers**: `remote-run shell --session NAME` exposes `env_keys` only (never values); `cwd`/`env`/`umask` persist across non-zero exits, and state pins `ssh|port` (`reset_reason="endpoint_changed"`). Owned dirs/files are tightened to `0700`/`0600`; symlinks/permissive/oversize files are refused; corrupt JSON self-heals (`reset_reason="corrupt_state"`, `session list` shows `status="corrupt"`); baseline excludes `SSH_*`; missing explicit `--cwd` preserves state (`cwd_not_found`), missing saved cwd falls back to `$HOME` with warning. `remote-run session list|reset --scope shell` runs offline locally. `host probe`/`doctor` are strictly read-only (`control_mode="reuse"`), fail truncated output with `probe_output_truncated`, tag shell-tier `root_state` as `root_validation="shell_advisory"` vs `"worker_authoritative"`, mark shell-fallback `shared:`/`workspace:` checks as `managed_workspace_unavailable`, report `shell`/`shell_policy`/`probe_shell`, return `shell_ready` for bare POSIX hosts, and report `windows_detected`/`unsupported_platform` on Windows (including Git Bash/MSYS/CYGWIN refused before user code) with `default_shell_hint` (`cmd|powershell|pwsh|gitbash|unknown`) and `available_shells`. Use `ssh_mux = "config"` with a user ControlMaster for 2FA/HPC hosts.
- **Multi-host consistency**: Freeze/commit code before fanning out and verify matching `git_commit` + `sync_manifest_sha256` across receipts. Isolate concurrent runs via linked worktrees or `--workspace <name>` sharing `$REMOTE_RUN_SHARED`. Write per-shard outputs under `$REMOTE_RUN_ARTIFACTS/<shard>/` and pull small metrics before large binaries.
- **Push & Pull**: Use `remote-run push` for gitignored/external data to `shared/` or an existing workspace (`--dry-run` first). For cross-host data use `pull` then `push`, or direct `rsync` / `remote-run shell` between hosts. Pull atomically once via `remote-run pull <run_id> <dest>` (or `remote-run pull <dest> --shared-path ...` without `run_id`).
- **Monitor & Cancel**: Infer or pass `--host` on `status` / `cancel` / `pull`. Use `--grep` / `--exclude` on `remote-run status` when repetitive lines crowd tails; page raw logs with `--offset` or use **one** `--until-done` watcher per `run_id` (omit `--offset`; prints final JSON on terminal state). Pass `--grace-sec` (<= 60) on `cancel`.

## References

- [references/onboarding.md](references/onboarding.md) — Host/project onboarding & Approval Cards.
- [references/schema-and-setup.md](references/schema-and-setup.md) — v2 3-layer schema, `ssh_mux`/`shell` host keys, `SSH_AUTH_SOCK`, direct shell sessions, v1->v2 migration.
