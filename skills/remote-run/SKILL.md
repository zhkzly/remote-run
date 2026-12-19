---
name: remote-run
description: Offload builds, tests, scripts, and GPU workloads from local workspaces to remote Linux/WSL2 hosts over SSH with safe manifest sync, push/pull, direct host shells, interactive ssh, and loopback tunneling via the remote-run CLI. Use when the user asks to run, build, test, debug, monitor, sync files, tunnel ports, query host state, or configure remote hosts or projects.
---

# remote-run (v2)

Run CPU/GPU workloads on remote Linux/WSL2 hosts with zero remote installation while keeping editing, Git, and credentials local.

## Agent Output & Dispatch Rules (Mandatory)

- **Always pass `--json` (or `REMOTE_RUN_FORMAT=json`)**: emits compact JSON on stdout and `{"status":"invalid_request"|"error","error":"..."}` on exit `1`; exit `2` is strictly remote semantic failure (`failed`/`busy`/`checks_failed`). Never combine `-f/--follow`, interactive `ssh`, or live `tunnel` with `--json` (use `--wait [SEC]`, `ssh -c/--stdin/-- CMD`, or `--dry-run`).
- **After every `remote-run run`**, report whether the job was **submitted**, **queued**, **busy (not queued)**, **deferred before submit**, or **unconfirmed**, with **host**, **run_id**, reason, and **next action**.
- `host doctor` `ready` proves reachability, not idle GPUs; sync errors defer before submit; `submit` transport errors leave status **unconfirmed** — verify via `remote-run logs <run_id> --host <H> --json` before retrying.

## Day-0 Fast Path & Onboarding Gate

- **Day-0 (zero config)**: Any `~/.ssh/config` alias or `user@host` works immediately via `--host <target>` (`remote-run ssh <target> --json -- uname -a` or `remote-run run --host <target> --no-project --no-sync --json -- ...`), without writing `hosts.toml`.
- **Saved hosts/projects**: Follow [references/onboarding.md](references/onboarding.md) (**Detect -> Probe -> Approval Card & STOP -> Apply -> Verify**) before mutating `hosts.toml`, XDG bindings, or `.remote-run.toml`. Never pass raw secrets in CLI args or edit `~/.ssh/config`.

## 9-Verb CLI Cheat Sheet (add `--json`)

| Command | Purpose |
| --- | --- |
| `remote-run run [--host H] [--gpus 0] [--label L] (-- CMD \| -c STR \| --stdin)` | Sync & run (`--wait 15` under `--json`, `-d`, `--no-sync`, `--no-project --no-sync`, `--sync-only [--dry-run]`, `--if-busy fail\|queue`, `--timeout SEC`) |
| `remote-run ps [--all] [--host H]` | Recent/active runs (repo-scoped; `--all` scans all projects/fleet) |
| `remote-run logs [id\|prefix\|label\|last] [--wait [SEC]] [--grep RE]` | Tail logs or wait (`--wait` retries SSH drops; `--no-project` global; `-f` human TTY) |
| `remote-run cancel <id\|prefix\|label\|last> [--grace-sec N]` | Cancel & wait for remote PGID cleanup (`--grace-sec` <= 60; `--no-project` global) |
| `remote-run ssh [HOST] (-c STR \| --stdin \| -- CMD)` | Direct host shell (zero remote files/worker, local `--session NAME`, 64 KiB cap; offline `--sessions`/`--reset-session`). No cmd: human PTY |
| `remote-run tunnel [--host H] PORT [LOCAL:REMOTE ...]` | Loopback `127.0.0.1` port forward (human; `--dry-run --json`) |
| `remote-run push SRC [DEST] [--target shared\|workspace] [--dry-run]` | Upload gitignored/external data into `shared/` or workspace |
| `remote-run pull <target\|shared:REL> [DEST]` | Atomic pull of run artifacts/`--path`/`--shared-path` (default `./<run_id>`) |
| `remote-run host ls\|probe\|add\|rm\|doctor\|prune` | Host catalog & fleet health (`host doctor --all --json`; `host add <t> --probe`) |
| `remote-run bind [HOST] [--venv /abs/venv] [--gpus 0] [--rm]` | No host/mutation flags: read-only inspect. With `<HOST>`/`--rm`: mutate XDG binding (default `--scope repo`) |

## Fleet & Routing Discipline

1. **Observe fleet first**: `remote-run host doctor --repo <abs_path> --all --json` (`--check-path`/`--check-cmd` read-only; `remote-run bind --repo <abs_path> --json` for merged config).
2. **Explicit placement**: Pick `--host` explicitly; pass `--no-gpu` for CPU jobs on GPU-bound repos; use `--if-busy fail` and `--timeout SEC` on unattended jobs; never preempt another project's GPU lock.
3. **Route `ssh` vs `run`**: `ssh` for host-level ad-hoc/read-only commands (zero remote files; refuses managed `<root>` `--cwd`; timeout kills local SSH only); `run` for synced workspaces, GPU/workspace locks, artifacts, and remote PGID timeouts.
4. **Multi-host parity**: Commit code before fan-out and match `git_commit` + `sync_manifest_sha256`.

## References

- [references/onboarding.md](references/onboarding.md) — Day-0 fast path, host/project onboarding & Approval Cards.
- [references/schema-and-setup.md](references/schema-and-setup.md) — v2 schema, `ssh_mux`/`shell`, Direct Shell sessions, Skill install & v1->v2 migration.
