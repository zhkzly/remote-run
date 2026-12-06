# `remote-run` v2 Usage & Reference

All v2 configuration files require integer `schema_version = 2` and reject unknown keys immediately.

## 1. Three-Layer Configuration & 4-Level Hierarchy

### Layer 1: Host Catalog (`$XDG_CONFIG_HOME/remote-run/hosts.toml`, or `$REMOTE_RUN_CONFIG`)
Describes **machines only** (no project bindings or language-specific keys).

| Key | Type | Default | Meaning |
| --- | --- | --- | --- |
| `schema_version` | int (`2`) | required | Strict v2 schema marker |
| `default_host` | identifier | none | Optional default host alias (omittable when only 1 host exists) |
| `[hosts.<name>].ssh` | string | required | OpenSSH alias from `~/.ssh/config` or `user@host` |
| `[hosts.<name>].port` | int `1..65535` | OpenSSH default | Optional SSH port |
| `[hosts.<name>].root` | remote path | `~/.local/share/remote-run-v2` | Level 1 remote state root |
| `[hosts.<name>].note` | string (1-line) | `""` | Machine profile note (e.g. GPU VRAM, OS/WSL2, disk) |
| `[hosts.<name>].path` | list[abs/`~/`] | `[]` | Machine-wide shared `PATH` prepends |
| `[hosts.<name>.env]` | map[str, str] | `{}` | Machine-wide shared literal env vars |
| `[hosts.<name>.gpu].devices` | list[int] | omitted (CPU-only) | Declared NVIDIA GPU indices |
| `[hosts.<name>.gpu].locks_dir` | remote path | `<root>/locks` | Trusted `0700` lock directory |

### Layer 2: Project Policy (`<repo>/.remote-run.toml`, Optional, Committable)
Machine-agnostic policy shared across all developers and worktrees.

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
Managed via `remote-run bind` / `remote-run unbind` (zero modifications to the target repo). Bindings support **per-host slots** (`[hosts.<name>]`) so the same project can store isolated `gpus`, `note`, `path`, `env`, and `host_endpoint` for multiple machines simultaneously (e.g. a light desktop host and a high-VRAM host):
- **`--scope repo`** (keyed by canonical `git-common-dir`): inherited automatically by **every linked Git worktree**. Top-level keys: `schema_version`, `default_host`, `[hosts.<name>]` (`host_endpoint`, `gpus`, `note`, `path`, `[hosts.<name>.env]`). Keep hardware specs in Layer 1 `host.note`; use Layer 3 `binding.note` only for project-specific envs/data paths.
- **`--scope checkout`** (keyed by canonical checkout root): applies to **this checkout/worktree only**, and also allows portable top-level `workspace` (Level 3 directory `workspaces/<workspace>`).
- **Multi-host default & safety**: Adding a second host via `bind --host other-box ...` preserves the existing `default_host` unless `--default` is passed; `--replace` replaces only the target host slot; `unbind --host other-box` removes only that slot (clearing `default_host` if it matched). Host-bound fields require a matching `host_endpoint` (`ssh|port|root`); stale or missing slots are reported under `skipped_bindings` while `remote_config` exposes a redacted `bound_hosts` summary.

### Unified Precedence
- **Host**: `--host` > checkout binding > repo binding > `default_host` > sole configured host.
- **PATH** (leftmost = highest priority): `invocation --path` > `checkout binding` > `repo binding` > `project path` > `host path` > `remote noninteractive SSH PATH`.
- **Env** (later wins, literal strings only): `SSH baseline` < `host env` < `project env` < `repo binding env` < `checkout binding env` < `saved session deltas` < `invocation --env` < `tool-owned` (`PATH`, `REMOTE_RUN_ID`, `REMOTE_RUN_HOST`, `REMOTE_RUN_WORKSPACE`, `REMOTE_RUN_ARTIFACTS`, `REMOTE_RUN_SHARED` for managed projects, and `CUDA_VISIBLE_DEVICES` on GPU hosts).
- **GPUs**: `--no-gpu` / `--gpus` > `checkout binding` > `repo binding` > `[]` (CPU default).

---

## 2. Sync, Push, Transfer & Pull Guarantees

- **Zero language-specific `BUILTIN_IGNORE` or `BUILTIN_PRESERVE`**: Tracked files in `results/`, `outputs/`, etc. are synced normally unless explicitly excluded.
- **Hard exclusions only**: `.git`, `.ssh`, `.aws`, `.env`, `.env.local`, `.env.*.local`, `.remote-run.toml`, control markers, and any in-repo XDG config/bindings directories.
- **Single sender manifest (`sync`)**: Git checkouts use `git ls-files` (tracked + non-ignored untracked + initialized submodules) and send exact NUL-delimited paths to `rsync` without `-r` or `--delete`. Non-dry-run sync records a content-deterministic `sync_manifest_sha256` on `.remote-run-workspace.json` and propagates it onto run receipts/status for cross-host snapshot verification.
- **Controlled `push` (`push` / `remote_push`)**: Pushes an explicit local regular file or directory (including gitignored/external data bundles) into managed project `shared/` (default) or a synced `workspace`. Blocks `.ssh`/`.aws`/`.gnupg`/`.env`/`.env.*`/XDG config/`/`/`$HOME`/system trees, rejects symlinks, refuses overwriting `.remote-run-synced.json` code or `[workspace].shared` mounts, skips unchanged files via SHA-256, and enforces active-run guards (`target="shared"` blocks `--overwrite` during active runs; `target="workspace"` blocks all non-dry-run pushes during active runs).
- **Cross-host `transfer` (`transfer` / `remote_transfer`)**: Streams explicit project paths between two configured hosts through a local memory relay (`ForwardAgent=no`, SHA-256 verified frames, atomic per-file stage publish, no `.remote-run-synced.json` overwrites). Under `--scope workspace`, `overwrite=false` uses atomic non-replacing linking so safe non-colliding sibling transfers can run alongside active jobs, while `[workspace].shared` paths use `--scope shared`.
- **Ghost cleanup (`sync`)**: Previously uploaded files/symlinks are removed only when absent locally and still matching their recorded remote snapshot; newly excluded or newly gitignored files still present locally are never deleted remotely.
- **Type-neutral atomic `pull`**: No suffix blacklist. `[pull].max_file_mib` and `[pull].exclude` filter auto-pulled `artifacts/` only; `--artifact REL` fetches an exact artifact bypassing filters; `--path REL` recursively fetches workspace or registered shared-dir paths (without artifact filters or symlink traversal); `--shared-path REL` fetches `$REMOTE_RUN_SHARED` paths directly into `DEST/shared/REL` (works with or without `RUN_ID`; CLI defaults `--repo` to `cwd`, while MCP `remote_pull` requires `repo`); publication is atomic.
- **Active-run workspace guard**: `sync` refuses to overwrite a remote workspace with live running/queued jobs; wait, pass `--no-sync` (`no_sync=true`) when code is unchanged, or isolate modified code via `--workspace <name>` or a separate Git worktree (still sharing project `shared/` dirs).

---

## 3. CLI & MCP Command Reference

| CLI Subcommand | MCP Tool | Purpose |
| --- | --- | --- |
| `remote-run hosts` | `remote_hosts` | List configured hosts (`configured=false` if `hosts.toml` is absent; env values redacted) |
| `remote-run host probe <target>` | `remote_host_probe` | Read-only probe (OS/WSL2, user, CPU/RAM, disks, GPUs, `bash/tmux/rsync`, candidate `root` writability) |
| `remote-run host upsert <name> ...` | `remote_host_upsert` | Atomically create or merge-update a host entry in `hosts.toml` |
| `remote-run init <target>` | — | Convenience CLI shortcut: probe SSH target and write `hosts.toml` entry |
| `remote-run bind --scope repo\|checkout ...` | `remote_bind` | Create/merge a per-host slot in private XDG binding |
| `remote-run unbind --scope repo\|checkout [--host H]` | `remote_unbind` | Remove entire private XDG binding or a single `--host` slot |
| `remote-run config` | `remote_config` | Inspect merged workspace, `host.note`, `bound_hosts`, `skipped_bindings`, PATH layers, env origins, GPUs, policies |
| `remote-run doctor [--all] [--check-cmd ...] [--check-path ...]` | `remote_doctor` | Strictly read-only check of SSH, tools, PATH layers, executables (`--check-cmd`), files/dirs (`--check-path`: `shared:`, `workspace:`, `env:`, `/...`, `~/...`), live resources, `active_run_details`, and `flock` GPU availability; `--all` compares all hosts concurrently with a tight 12s per-host budget (evicting stale ControlMasters once and retrying direct on transient errors) |
| `remote-run sync [--dry-run]` | `remote_sync` | Manifest sync with untracked budget guard, ghost cleanup, and `sync_manifest_sha256` |
| `remote-run push SRC [DEST]` | `remote_push` | Controlled upload of gitignored or external files/dirs into `shared/` (default) or `workspace` |
| `remote-run transfer --from-host A --to-host B --path REL` | `remote_transfer` | SHA-256 verified host-to-host relay across configured aliases (`--scope workspace\|shared`) |
| `remote-run exec [-- CMD \| --shell STR]` | `remote_exec` | Sync (unless `--no-sync`) and run `argv` xor `shell` (`--if-busy queue\|fail`; `--timeout SEC` after lock acquisition; ad-hoc uses `--no-project --no-sync` in CLI or omits `repo` + `no_sync=true` in MCP; on Linux GPU hosts, CPU jobs raise `oom_score_adj=500` only while a GPU lock is actively held) |
| `remote-run status [RUN_ID]` | `remote_status` | List compact recent run summaries or inspect full status (`timeout_sec`, `sync_manifest_sha256`, `child_procs`) + line-aligned UTF-8 log tail (`--grep` / `--exclude` / MCP `log_grep` / `log_exclude` filter noisy tails; CLI `--until-done` retries transient SSH drops up to `--retry-window`, default 600s, and exits cleanly on `SIGTERM`; `--repo` works before or after subcommands; infers `host` from `--host`, `--repo`, or `run-index.jsonl`) |
| `remote-run cancel RUN_ID` | `remote_cancel` | Cancel running/queued job and wait for process group exit (`--grace-sec` up to 60s; infers `host`) |
| `remote-run pull [RUN_ID] DEST` | `remote_pull` | Atomically pull logs/artifacts/`--path`/`--shared-path` (`RUN_ID` optional with `--shared-path`; infers `host`) |
| `remote-run session list\|reset` | `remote_session` | Inspect or reset opt-in persistent shell sessions |
| `remote-run prune [--days N] [--apply] [--verbose]` | `remote_prune` | Dry-run or delete old terminal runs (uses `--host`, `--repo`, `default_host`, or sole host) |

---

## 4. Terminal States, Exit Codes, Caching & Env Vars

- **Terminal statuses (`TERMINAL`)**: `completed`, `failed`, `interrupted`, `cancelled`, `timed_out`, `busy`.
- **CLI exit codes & MCP errors**: `0` = success; `1` = invocation, config, validation, or transport error; `2` = remote command reached a non-`completed` terminal state on `exec` / `status --follow`, or `doctor` returned `checks_failed` / no ready host (`status`, `status --until-done`, and MCP `remote_status` return `0` / `isError: false` with the terminal `status` field in JSON). Over MCP, exit code `2` returns `isError: true` together with the full JSON `structuredContent`.
- **Worker cache (`<root>/cache/worker-<sha256[:16]>.py`)**: Read-only and `--dry-run` operations (`doctor`, `check_gpu_locks`, `status`, `list`, `session list`, dry-run `sync`/`push`/`transfer`/`prune`) read the cache when present and **never** create or update remote `<root>/cache`. Mutating operations populate `<root>/cache` on initialized roots. Set `REMOTE_RUN_WORKER_CACHE=0` to disable caching.
- **Run-index hint**: `$XDG_CACHE_HOME/remote-run/state/run-index.jsonl` (default `~/.cache/...`, 500-entry ring matched on canonical `--config` path) hints `run_id -> host` for `status`/`cancel`/`pull`; remote `<root>/runs/` remains authoritative.
- **Environment variables**: `XDG_CONFIG_HOME`, `REMOTE_RUN_CONFIG` (hosts catalog path), `XDG_CACHE_HOME` (SSH ControlMaster sockets under `ssh/` and `run-index.jsonl` under `state/`), `REMOTE_RUN_WORKER_CACHE=0` (disable worker script cache), `REMOTE_RUN_SSH_CONTROL=0` (disable ControlMaster multiplexing).

---

## 5. Multi-Host Consistency & Data Flow Model

`remote-run` uses a **hub-and-spoke (shared-nothing workers)** model: remote hosts share no filesystem by default, and your laptop holds the canonical source code while each compute host holds an independent `workspace/` + `shared/` + `runs/` state tree. For reliable multi-host parallel batches without traffic bloat:

1. **Freeze code before fan-out**: Commit (or use a fixed checkout) before fanning shards across hosts, and cross-check `git_commit` + `sync_manifest_sha256` across run receipts so every shard ran identical code.
2. **Version read-only inputs in `shared/`**: Stage large datasets under `$REMOTE_RUN_SHARED/<dataset>-<version>/` as immutable directories instead of mutating in place, and verify availability read-only via `doctor --check-path shared:...` or `env:...`.
3. **Partition outputs by shard**: Write each job's outputs and manifest into an isolated path such as `$REMOTE_RUN_ARTIFACTS/<shard>/` rather than appending to a shared summary file across hosts.
4. **Pull metadata first; bypass laptop relay for multi-GB transfers**: Pull small logs/metrics first to reconcile batch completeness locally; use `push`/`transfer` for small-to-medium bundles, and use a LAN NAS/object store (`rclone`/MinIO/S3) directly from compute hosts for frequent multi-GB cross-host data exchange.
