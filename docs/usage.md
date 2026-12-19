# `remote-run` v2 Usage & Reference

All persisted v2 configuration files require integer `schema_version = 2` and reject unknown keys immediately. For architecture and remote directory layout, see [architecture.md](architecture.md).

## 1. Dual-Mode Output & Exit Codes

- **Human mode (default)**: Compact aligned tables, status cards, and live single-connection streaming logs (`run` defaults to `-f/--follow` in human mode). ANSI colors respect `NO_COLOR`, `TERM=dumb`, and TTY detection.
- **Machine / Agent mode (`--json` or `REMOTE_RUN_FORMAT=json`)**: Every command emits compact single-line JSON on stdout. Validation/config/usage errors emit `{"status":"invalid_request","error":"..."}` (exit `1`); transport/runtime errors emit `{"status":"error","error":"..."}` (exit `1`).
- **Exit codes**:
  - `0` = success (also returned cleanly on local `BrokenPipeError`, e.g. `remote-run logs last -f | head -n 5`).
  - `1` = local CLI usage, config, validation, or SSH transport error.
  - `2` = remote semantic failure (non-`completed` terminal state on `run` / `logs -f`, `busy` admission refusal, or `host doctor` returning `checks_failed` / no ready host).
  - `remote-run ssh` direct command mode exits with the remote command's exit code (`0-255`) on `completed`, `124` on `timed_out`, and `1` on config/validation/`transport_error`/`cwd_not_found`/`unsupported_platform`/`shell_unavailable`.
- **Terminal statuses (`TERMINAL`)**: `completed`, `failed`, `interrupted`, `cancelled`, `timed_out`, `busy`.

---

## 2. Zero-Config Day-0 & Three-Layer Configuration

### Day-0 Zero-Config Passthrough
When `--host <alias-or-user@host>` is not present in `hosts.toml` (or `hosts.toml` does not exist yet), `remote-run` resolves it as an ephemeral SSH target without writing `hosts.toml`. Works across `run`, `ps`, `logs`, `cancel`, `ssh`, `tunnel`, `push`, and `pull`. Ephemeral hosts do not declare a GPU lock catalog; save the host with `remote-run host add <target> --probe` to enable `--gpus` locking.

### Layer 1: Host Catalog (`$XDG_CONFIG_HOME/remote-run/hosts.toml`, or `$REMOTE_RUN_CONFIG`)
Describes **machines only** (no project bindings or language-specific keys).

| Key | Type | Default | Meaning |
| --- | --- | --- | --- |
| `schema_version` | int (`2`) | required | Strict v2 schema marker |
| `default_host` | identifier | none | Optional default host alias (omittable when only 1 host exists) |
| `[hosts.<name>].ssh` | string | required | OpenSSH alias from `~/.ssh/config` or `user@host` |
| `[hosts.<name>].port` | int `1..65535` | OpenSSH default | Optional SSH port |
| `[hosts.<name>].root` | remote path | `~/.local/share/remote-run-v2` | Level 1 remote state root |
| `[hosts.<name>].note` | string (1-line) | `""` | Machine profile note (GPU VRAM, OS/WSL2, disks) |
| `[hosts.<name>].path` | list[abs/`~/`] | `[]` | Machine-wide shared `PATH` prepends |
| `[hosts.<name>].ssh_mux` | `managed` \| `config` \| `off` | `managed` (omitted) | SSH ControlMaster policy (`config` honors `~/.ssh/config` for 2FA/HPC) |
| `[hosts.<name>].shell` | `auto` \| `bash` \| `sh` | `auto` (omitted) | Direct Shell Plane interpreter policy (`auto`: bash then `/bin/sh` fallback) |
| `[hosts.<name>.env]` | map[str, str] | `{}` | Machine-wide shared literal env vars |
| `[hosts.<name>.gpu].devices` | list[int] | omitted (CPU-only) | Declared NVIDIA GPU indices |
| `[hosts.<name>.gpu].locks_dir` | remote path | `<root>/locks` | Trusted `0700` lock directory |

### Layer 2: Project Policy (`<repo>/.remote-run.toml`, Optional, Committable)
Machine-agnostic policy shared across all developers and Git worktrees.

| Key | Type | Default | Meaning |
| --- | --- | --- | --- |
| `schema_version` | int (`2`) | required | Strict v2 schema marker |
| `project` | identifier | derived `p-<hash>` | Level 2 remote project directory (`projects/<project>`) |
| `path` | list[rel dir] | `[]` | Workspace-relative executable dirs (e.g. `build/bin`, `node_modules/.bin`, `.venv/bin`) |
| `[env]` | map[str, str] | `{}` | Machine-agnostic literal env vars |
| `[workspace].shared` | list[rel dir] | `[]` | Cross-worktree symlinked dirs under `projects/<project>/shared/<rel>` |
| `[sync].exclude` | list[glob] | `[]` | Root-relative POSIX sender exclusions (`*`, `?`, `**`, trailing `/` for dirs) |
| `[sync].preserve` | list[rel dir] | `[]` | Remote-owned trees: never uploaded, never ghost-cleaned |
| `[sync].max_untracked_mib` | int >= 0 | `256` | Language-neutral untracked upload guard (`0` disables) |
| `[pull].max_file_mib` | int >= 0 | `10` | Automatic artifact size cap in MiB (`0` disables) |
| `[pull].exclude` | list[glob] | `[]` | Artifact-relative globs skipped unless selected via `--artifact` |

### Layer 3: Private XDG Bindings (`$XDG_CONFIG_HOME/remote-run/bindings/<scope>-<sha256>.toml`)
Managed via `remote-run bind` (zero repo modifications). Each binding stores an optional `default_host` and per-host `[hosts.<name>]` slots pinned by `host_endpoint = ssh|port|root`:
- **Read-only inspect**: `remote-run bind` (or `remote-run bind --host H --json`). Bare `--gpus`/`--path`/`--env` without a positional host or mutation-only flag stay strictly read-only.
- **Mutate (`--scope repo`, default)**: Keyed by canonical `git-common-dir`, inherited by **all linked Git worktrees**. `--venv /abs/remote/venv` requires an absolute remote path (never `~/`), prepends `<venv>/bin` to `PATH`, and sets `VIRTUAL_ENV`.
- **Checkout override (`--scope checkout`)**: Keyed by worktree root; also allows `--workspace <id>`.
- **Remove**: `remote-run bind <host> --rm` removes one host slot; `remote-run bind --rm` removes the binding file for that scope.

### Unified Precedence
- **Host**: `--host` > checkout binding > repo binding > `default_host` > sole configured host.
- **PATH** (leftmost = highest priority): `invocation --path` > `checkout binding` > `repo binding` > `project path` > `host path` > `remote noninteractive SSH PATH`.
- **Env** (later wins, literal strings only): `SSH baseline` < `host env` < `project env` < `repo binding env` < `checkout binding env` < `invocation --env` < `tool-owned` (`PATH`, `REMOTE_RUN_ID`, `REMOTE_RUN_HOST`, `REMOTE_RUN_WORKSPACE`, `REMOTE_RUN_ARTIFACTS`, `REMOTE_RUN_SHARED`, `CUDA_VISIBLE_DEVICES`).
- **GPUs**: `--no-gpu` / `--gpus` > `checkout binding` > `repo binding` > `[]` (CPU default).

---

## 3. Sync, Push, Pull & Direct Shell Guarantees

- **Safe auto-detection & hard exclusions**: Automatic cwd project detection requires a Git worktree or `.remote-run.toml` and blocks `/`, `$HOME`, `$HOME/.*` (`~/.ssh`, `~/.config/remote-run`, `~/.aws`, `~/.gnupg`, etc.), and `$XDG_*_HOME/remote-run`. Outside a project directory, `remote-run run` smoothly falls back to ad-hoc host mode (`--no-project --no-sync`) instead of uploading files. Sync hard-excludes `.git`, `.ssh`, `.aws`, `.env`, `.env.local`, `.env.*.local`, `.remote-run.toml`, and control markers.
- **Single sender manifest (`run` / `run --sync-only`)**: Uses `git ls-files` + exact NUL-delimited `rsync` (no `-r`, no `--delete`), records content-deterministic `sync_manifest_sha256` on receipts, and removes ghost files only when absent locally and still matching their recorded remote snapshot. Refuses overwriting a workspace with active running/queued jobs.
- **Controlled `push`**: Uploads explicit regular files/dirs (including gitignored/external data) into project `shared/` (default) or `workspace`, skipping unchanged files via SHA-256 and enforcing active-run guards.
- **Atomic `pull`**: Pulls run artifacts/logs/`--path`/`--shared-path` (or `shared:<rel>` directly without a run ID) into `DEST` (default `./<run_id>` or `./shared-pull`) via atomic rename.
- **Direct Shell Plane (`remote-run ssh`)**:
  - **Command mode** (`ssh [HOST] (-c STR | --stdin | -- CMD)`): Zero remote files, zero worker/tmux/remote Python, bounded 64 KiB UTF-8 command and head+tail output (256 B–256 KiB). Refuses explicit `--cwd` under managed `<root>/{projects,runs,locks,sessions,cache,workspace-locks,retired-runs,pull-stages}` locally and remotely (`managed_root_refused`). Timeout kills only the local SSH client group (use `remote-run run --timeout` for enforced remote PGID cleanup).
  - **Local persistent sessions** (`ssh --session NAME`): Persists `cwd`, `umask`, and baseline-delta env (filtering `SSH_*`, `REMOTE_RUN_*`, `__RR_*`, `__rr_*`) under `$XDG_STATE_HOME/remote-run/shell/<config_id>/<host>/<NAME>.json` (`0700`/`0600`, endpoint-pinned `ssh|port`, corrupt self-heal, `env_keys` only exposed). Manage offline with `ssh --sessions` / `ssh --reset-session NAME`.
  - **Interactive PTY mode** (`ssh [HOST]`): Attaches an interactive PTY in the synced workspace (or `$HOME` with `--no-project`) with non-secret `PATH` prepended (never puts secret env values on SSH argv); `--dry-run` is strictly read-only (`control_mode="reuse"`).
- **Capability-tiered `host probe` / `host doctor`**: Flat top-level JSON (no nested `capabilities` mirror), strictly read-only (`control_mode="reuse"`), Python **3.8+** remote worker (`bash`, `tmux`, `rsync`), POSIX `/bin/sh` shell-only fallback (`shell_ready`, `managed_workspace_unavailable` for `shared:`/`workspace:` checks), and bounded read-only Windows detection (`windows_detected` / `unsupported_platform`).

---

## 4. CLI Command Reference

| Command | Purpose |
| --- | --- |
| `remote-run run [OPTS] (-- CMD \| -c STR \| --stdin)` | Sync workspace and execute remotely (`-f` streaming default in human mode, `--wait 15` default under `--json`, `-d` detach, `--label NAME`, `--sync-only [--dry-run]`, `--no-sync`, `--no-project --no-sync`, `--gpus 0,1`, `--no-gpu`, `--if-busy queue\|fail`, `--timeout SEC`) |
| `remote-run ps [-a\|--all] [--host H] [--project ID] [--limit N]` | List recent/active runs with command preview & labels (repo-aware by default; `--all` scans all projects or entire fleet concurrently) |
| `remote-run logs [TARGET] [-f] [--wait [SEC]] [--no-project] [--grep RE] [--exclude RE]` | Inspect log tail, wait until done (bare `--wait` retries transient SSH drops up to `--retry-window`), or stream live over a single SSH connection (`-f`). `TARGET`: `run_id`, unique prefix, label (newest-wins), or `last` (default). Repo-scoped unless `--no-project` |
| `remote-run cancel TARGET [--no-project] [--grace-sec N]` | Cancel running/queued job and wait for remote PGID exit (`--grace-sec` <= 60; repo-scoped shorthands unless `--no-project`) |
| `remote-run ssh [HOST] [-c STR \| --stdin \| -- CMD]` | Direct host-shell command (zero remote files, optional local `--session NAME`), offline `--sessions` / `--reset-session NAME`, or interactive workspace PTY SSH when no command is given (`--dry-run` previews argv) |
| `remote-run tunnel [--host H] [--dry-run] [HOST] PORT [LOCAL:REMOTE ...]` | Loopback-only (`127.0.0.1`) SSH local port forwarding (cleans up child PGID on `SIGINT`/`SIGTERM`/`SIGHUP`; `--dry-run` previews forwards and argv) |
| `remote-run push SRC [DEST] [--target shared\|workspace] [--overwrite] [--dry-run]` | Controlled upload of gitignored/external data into project `shared/` or workspace |
| `remote-run pull TARGET [DEST] [--no-project] [--artifact ...] [--path ...] [--shared-path ...] [--force]` | Atomically pull run artifacts/files (`id\|prefix\|label\|last`) or `shared:<rel>` (default `DEST`: `./<run_id>` or `./shared-pull`) |
| `remote-run host ls\|probe\|add\|rm\|doctor\|prune` | Manage `hosts.toml` (`add <target> --probe` auto-discovers GPUs/tools; `rm <name>` removes atomically), inspect single host or concurrent fleet health (`host doctor --all --check-cmd ... --check-path ...`), or prune old terminal runs (`host prune [--apply]`) |
| `remote-run bind [HOST] [--venv /abs/path] [--gpus 0] [--scope repo\|checkout] [--rm]` | Inspect merged config (no host/mutation flags) or create/update/remove private XDG bindings |
| `remote-run skill path\|install [--target all\|agents\|claude] [--dir PATH] [--copy] [--dry-run]` | Locate or explicitly install the bundled Agent Skill into `~/.agents/skills` and/or `~/.claude/skills` |

---

## 5. Caching, Environment Variables & Multi-Host Consistency

- **Worker cache (`<root>/cache/worker-<sha256[:16]>.py`)**: Read-only and `--dry-run` calls never create or update `<root>/cache`; mutating calls populate it on initialized roots. Set `REMOTE_RUN_WORKER_CACHE=0` to disable.
- **Run-index hint**: `$XDG_CACHE_HOME/remote-run/state/run-index.jsonl` (500-entry ring matched on canonical `--config` path, written only after `submit` succeeds) caches `run_id`/`label`/`ephemeral_ssh` -> `host` for zero-RTT shorthand resolution; remote `<root>/runs/` remains authoritative.
- **Environment variables**: `REMOTE_RUN_FORMAT=json`, `NO_COLOR`, `REMOTE_RUN_CONFIG`, `XDG_CONFIG_HOME`, `XDG_CACHE_HOME`, `XDG_STATE_HOME`, `REMOTE_RUN_WORKER_CACHE=0`, `REMOTE_RUN_SSH_CONTROL=0`.
- **Multi-host consistency (hub-and-spoke)**:
  1. Commit/freeze code before fanning out and compare `git_commit` + `sync_manifest_sha256` across run receipts.
  2. Version immutable read-only inputs under `$REMOTE_RUN_SHARED/<dataset>-<version>/` and verify with `host doctor --all --check-path shared:...`.
  3. Partition shard outputs under `$REMOTE_RUN_ARTIFACTS/<shard>/`, pull small summaries first, and move multi-GB cross-host transfers directly between hosts (`rsync` / `rclone` / object storage).
