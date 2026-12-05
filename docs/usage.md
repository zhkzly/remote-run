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
Managed via `remote-run bind` / `remote-run unbind` (zero modifications to the target repo). Bindings support **per-host slots** (`[hosts.<name>]`) so the same project can store isolated `gpus`, `note`, `path`, `env`, and `host_endpoint` for multiple machines simultaneously (e.g. a 12 GB desktop for light tasks and a 24 GB host for heavy tasks):
- **`--scope repo`** (keyed by canonical `git-common-dir`): inherited automatically by **every linked Git worktree**. Top-level keys: `schema_version`, `default_host`, `[hosts.<name>]` (`host_endpoint`, `gpus`, `note`, `path`, `[hosts.<name>.env]`).
- **`--scope checkout`** (keyed by canonical checkout root): applies to **this checkout/worktree only**, and also allows portable top-level `workspace` (Level 3 directory `workspaces/<workspace>`).
- **Multi-host default & safety**: Adding a second host via `bind --host other-box ...` preserves the existing `default_host` unless `--default` is passed; `--replace` replaces only the target host slot; `unbind --host other-box` removes only that slot (clearing `default_host` if it matched). Host-bound fields require a matching `host_endpoint` (`ssh|port|root`); stale or missing slots are reported under `skipped_bindings` while `remote_config` exposes a redacted `bound_hosts` summary. Legacy v2 single-host flat bindings are upgraded automatically on next write.

### Unified Precedence
- **Host**: `--host` > checkout binding > repo binding > `default_host` > sole configured host.
- **PATH** (leftmost = highest priority): `invocation --path` > `checkout binding` > `repo binding` > `project path` > `host path` > `remote noninteractive SSH PATH`.
- **Env** (later wins, literal strings only): `SSH baseline` < `host env` < `project env` < `repo binding env` < `checkout binding env` < `saved session deltas` < `invocation --env` < `tool-owned` (`PATH`, `REMOTE_RUN_ID`, `REMOTE_RUN_HOST`, `REMOTE_RUN_WORKSPACE`, `REMOTE_RUN_ARTIFACTS`, `REMOTE_RUN_SHARED` for managed projects, and `CUDA_VISIBLE_DEVICES` on GPU hosts).
- **GPUs**: `--no-gpu` / `--gpus` > `checkout binding` > `repo binding` > `[]` (CPU default).

---

## 2. Sync, Push, Transfer & Pull Guarantees

- **Zero language-specific `BUILTIN_IGNORE` or `BUILTIN_PRESERVE`**: Tracked files in `results/`, `outputs/`, etc. are synced normally unless explicitly excluded.
- **Hard exclusions only**: `.git`, `.ssh`, `.aws`, `.env`, `.env.local`, `.env.*.local`, `.remote-run.toml`, control markers, and any in-repo XDG config/bindings directories.
- **Single sender manifest (`sync`)**: Git checkouts use `git ls-files` (tracked + non-ignored untracked + initialized submodules) and send exact NUL-delimited paths to `rsync` without `-r` or `--delete`.
- **Controlled `push` (`push` / `remote_push`)**: Pushes an explicit local file or directory (including gitignored/external datasets or tool bundles) into managed project `shared/` (default) or a synced `workspace`. Enforces full-ancestor credential checks (blocks `.ssh`/`.aws`/`.gnupg`/`.env*`/XDG config/`/`/`$HOME`/system trees), rejects symlinks, refuses overwriting `.remote-run-synced.json` code or `[workspace].shared` mounts, skips unchanged files via SHA-256, and requires `--overwrite` to replace differing files (blocked while active runs exist).
- **Cross-host `transfer` (`transfer` / `remote_transfer`)**: Streams explicit project paths between two configured hosts through a local memory relay (`ForwardAgent=no`, SHA-256 verified frames, atomic per-file stage publish, no `.remote-run-synced.json` overwrites). Under `--scope workspace`, `--overwrite=false` uses atomic non-replacing linking so safe non-colliding sibling transfers can run alongside active jobs, while `[workspace].shared` paths are routed cleanly via `--scope shared`.
- **Ghost cleanup (`sync`)**: Previously uploaded files/symlinks are removed only when absent locally and still matching their recorded remote snapshot; newly excluded or newly gitignored files still present locally are never deleted remotely.
- **Type-neutral atomic `pull`**: No `.pt`/`.ckpt` suffix blacklist. `[pull].max_file_mib` and `[pull].exclude` filter auto-pulled `artifacts/` only; `--artifact REL` fetches an exact artifact bypassing filters; `--path REL` recursively fetches workspace or registered shared-dir paths (without artifact size/exclude filtering and without `rsync -k` symlink traversal); `--shared-path REL` fetches managed project `$REMOTE_RUN_SHARED` files directly into `DEST/shared/REL` (works with or without `RUN_ID`); publication is atomic.
- **Active-run workspace guard**: `sync` refuses to overwrite a remote workspace with live running/queued jobs; wait, pass `--no-sync` (`no_sync=true`) when code is unchanged, or isolate modified code via `--workspace <name>` or a separate Git worktree (still sharing project `shared/` dirs).

---

## 3. CLI & MCP Command Reference

| CLI Subcommand | MCP Tool | Purpose |
| --- | --- | --- |
| `remote-run hosts` | `remote_hosts` | List configured hosts (`configured=false` if `hosts.toml` does not exist yet; env values redacted) |
| `remote-run host probe <target>` | `remote_host_probe` | Read-only machine probe (OS/WSL2, login user, CPU/RAM, disks, GPUs, `bash/tmux/rsync`, candidate `root` writability) before writing `hosts.toml` |
| `remote-run host upsert <name> ...` | `remote_host_upsert` | Atomically create or merge-update a host entry in `hosts.toml` (`--note`, `--root`, `--gpus`, `--add-path`, `--env`, `--default`) |
| `remote-run init <target>` | — | Convenience CLI shortcut: probe SSH target and write `hosts.toml` entry |
| `remote-run bind --scope repo\|checkout ...` | `remote_bind` | Create/merge a per-host slot in private XDG binding (`--host`, `--default`, `--add-path`/`--remove-path`, `--replace`) |
| `remote-run unbind --scope repo\|checkout [--host H]` | `remote_unbind` | Remove entire private XDG binding or only a single `--host` slot |
| `remote-run config` | `remote_config` | Inspect merged workspace, `host.note`, `bound_hosts` summary, PATH layers, env origins, note, GPUs, sync/pull policies |
| `remote-run doctor [--all] [--check-cmd ...] [--check-path ...]` | `remote_doctor` | Strictly read-only check of SSH, tools, compact PATH layers, commands, caller `project_id`, `workspace_state`, `is_wsl2`, live `resources`, bounded `active_run_details`, non-blocking `flock` GPU idle summary (`idle_gpu_count`, `gpu_idle`, `lock_free`), and optional `check_paths` (`shared:`, `workspace:`, `env:`, `/...`, `~/...`); `--all` compares all hosts concurrently (evicting stale ControlMasters once on timeout) and optionally previews `placement` (`--min-vram-gib`, `--min-ram-gib`, `--policy fit\|fast`) |
| `remote-run sync [--dry-run]` | `remote_sync` | Manifest sync with untracked budget guard and ghost cleanup |
| `remote-run push SRC [DEST]` | `remote_push` | Controlled upload of gitignored or external files/dirs into managed project `shared/` (default) or `workspace` |
| `remote-run transfer --from-host A --to-host B --path REL` | `remote_transfer` | SHA-256 verified host-to-host transfer via local relay across configured aliases (`--scope workspace\|shared`) |
| `remote-run exec [-- CMD \| --shell STR]` | `remote_exec` | Sync (optional) and run `argv` xor `shell` (CPU default; `--gpus` opt-in; `--no-gpu` on GPU repos with Linux child `oom_score_adj=500`; `--if-busy fail` for non-blocking GPU admission; `--timeout SEC` after lock acquisition; opt-in `--auto` stateless pool placement with `--policy fit\|fast` and unconfirmed-submit hard-stop; ad-hoc uses `--no-project --no-sync` in CLI or omits `repo` + `no_sync=true` in MCP) |
| `remote-run status [RUN_ID]` | `remote_status` | List recent runs or inspect status + UTF-8-aligned log slice + verified `child_procs` when running (CLI `--until-done` waits in 60s chunks with transient SSH retry/backoff up to `--retry-window`, default 600s — omit `--offset` to receive the final tail and keep one watcher per `run_id`; infers `host` from `--host`, `--repo`, or local `run-index.jsonl`) |
| `remote-run cancel RUN_ID` | `remote_cancel` | Cancel running/queued job and wait for process group termination (`--grace-sec` / `grace_sec` up to 60s between `SIGTERM` and `SIGKILL`; infers `host` from `--host`, `--repo`, or local `run-index.jsonl`) |
| `remote-run pull [RUN_ID] DEST` | `remote_pull` | Atomically pull logs, eligible artifacts, `--artifact`, `--path`, or `$REMOTE_RUN_SHARED` via `--shared-path` (without `RUN_ID` requires `--repo`/`--shared-path`; infers `host` from `--host`, `--repo`, or local `run-index.jsonl`) |
| `remote-run session list\|reset` | `remote_session` | Inspect or reset opt-in persistent shell sessions |
| `remote-run prune [--days N] [--apply] [--verbose]` | `remote_prune` | Dry-run or delete old terminal runs with `skipped_unmanaged_count` summary (pass `--host` or `--repo`) |

Worker scripts are content-hash cached (`<root>/cache/worker-<sha256[:16]>.py`) on initialized hosts for fast steady-state RPCs (`REMOTE_RUN_WORKER_CACHE=0` disables caching; read-only calls never populate cache). Local `run-index.jsonl` under `~/.cache/remote-run/state/` acts strictly as a best-effort `run_id -> host` lookup hint; remote `<root>/runs/` remains authoritative. Run `remote-run --version` to print the installed CLI version (`remote-run <version>`).
