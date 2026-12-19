# `remote-run` v2 Schema, CLI & Skill Setup & v1 Migration

## 1. Three-Layer Schema (`schema_version = 2`)

### A. `~/.config/remote-run/hosts.toml` (Machines Only)
```toml
schema_version = 2
default_host = "builder"

[hosts.builder]
ssh = "linux-builder"                   # ~/.ssh/config alias or "user@host"
# port = 22
# root = "~/.local/share/remote-run-v2"
# note = "2x RTX 4090 24GB, native Linux, /data NVMe"
# path = ["~/.local/bin", "~/.cargo/bin"]
# ssh_mux = "managed"   # managed | config (honor ~/.ssh/config for 2FA/HPC) | off
# shell = "auto"        # auto (bash -> /bin/sh fallback) | bash | sh

# [hosts.builder.env]
# CARGO_HOME = "/srv/cache/cargo"

# Optional: omit on pure CPU machines
[hosts.builder.gpu]
devices = [0, 1]
# locks_dir = "~/.local/share/remote-run-v2/locks"
```

### B. `<repo>/.remote-run.toml` (Committable Project Policy, Optional)
```toml
schema_version = 2
project = "my-project"
path = ["build/bin", "node_modules/.bin"]

[env]
RUST_BACKTRACE = "1"

[workspace]
shared = ["tool-cache"]

[sync]
exclude = ["docs/generated/"]
preserve = ["build", "target"]
max_untracked_mib = 256

[pull]
max_file_mib = 10
exclude = ["**/*.trace"]
```

### C. Private XDG Bindings (`~/.config/remote-run/bindings/`)
Managed via `remote-run bind` / `remote-run unbind` (never dirties the Git repo). Each binding file stores an optional `default_host` and per-host `[hosts.<name>]` slots (each recording `host_endpoint = ssh|port|root`), so the same project can keep isolated envs/paths/GPUs for multiple independent machines without overwriting each other:
- `--scope repo`: keyed by `git-common-dir`, inherited by **all linked Git worktrees**.
  ```bash
  remote-run bind --scope repo --host builder --gpus 0 \
    --note "Prebuilt Python env ready; invoke python directly" \
    --path /opt/envs/proj/bin \
    --env VIRTUAL_ENV=/opt/envs/proj \
    --env PYTHONUNBUFFERED=1 \
    --env DATA_ROOT=/srv/data/v2

  # Add a second isolated host to the SAME repo (keeps existing default_host unless --default is passed)
  remote-run bind --scope repo --host big-gpu --gpus 0,1 \
    --note "Prebuilt project env at /data/envs/proj, datasets at /data/datasets/v2" \
    --path /data/envs/proj/bin \
    --env DATA_ROOT=/data/datasets/v2
  ```
- `--scope checkout`: keyed by worktree root, overrides `workspace` and/or per-host settings for one worktree.
  ```bash
  remote-run bind --scope checkout --host builder --workspace exp-a --gpus 1
  ```
- Remove one host slot without affecting others: `remote-run unbind --scope repo --host big-gpu`.

### Optional Host Keys (`ssh_mux`, `shell`)
- `ssh_mux = "managed"` (default, omitted when rendering): tool-owned OpenSSH ControlMaster under `$XDG_CACHE_HOME/remote-run/ssh` with stale-socket eviction. Strictly read-only probes/doctors use `control_mode="reuse"` and only reuse an existing healthy ControlMaster; they never create this cache dir or spawn a new master.
- `ssh_mux = "config"`: omit `-o ControlMaster`/`-o ControlPath` completely so OpenSSH honors `~/.ssh/config`. Use on 2FA/HPC hosts with a user-managed ControlMaster; `evict_ssh_control` never sends `-O exit` to user-owned sockets, and `doctor` never retries with `control_mode="none"`.
- `ssh_mux = "off"`: always pass `-o ControlMaster=no -o ControlPath=none`. `REMOTE_RUN_SSH_CONTROL=0` forces this for all hosts.
- `shell = "auto"` (default, omitted when rendering): Direct Shell Plane tries `bash --noprofile --norc`, retrying `/bin/sh` once only if NO preamble was seen and failure was command-not-found/exit 127 (never SSH 255); if both fail, the final attempt's error is reported. `"bash"`/`"sh"` pin one interpreter (zero quotes/metacharacters in remote argv; safe under fish/csh/tcsh/zsh/dash/bash login shells). The wrapper checks `uname -s` before user code and refuses MINGW/MSYS/CYGWIN (Git Bash) hosts with `unsupported_platform`/`platform: "windows"`/`default_shell_hint: "gitbash"`; commands are capped at 64 KiB UTF-8 bytes; timeout is one shared hard local wall-clock deadline that kills only the local SSH client group (detached/nohup remote processes may survive; use `remote-run exec --timeout` for enforced remote PGID cleanup).

### Direct Shell Sessions (Local State)
`remote-run shell --session NAME` persists `cwd`, `umask`, and baseline-delta env (`env` + `unset`, including `PATH`) at `$XDG_STATE_HOME/remote-run/shell/<config_id>/<host>/<NAME>.json` + `.lock` (fallback `~/.local/state` when `XDG_STATE_HOME` is unset; `config_id = sha256(canonical hosts.toml path)[:16]`). Every owned directory from `$XDG_STATE_HOME/remote-run` down to the host leaf is tightened to `0700`, files to `0600`; symlinks, non-regular files, wrong owners, group/world-readable state files (`mode & 0o077`), and files `>256 KiB` are refused; broken-symlink state dirs are refused by list/reset/shell. Structural corruption (invalid JSON, invalid UTF-8, or non-object JSON root) self-heals with `reset_reason: "corrupt_state"` (`session list` reports `status: "corrupt"`). State pins `host_endpoint = "ssh|port"` (root ignored); a changed endpoint ignores old state with `reset_reason: "endpoint_changed"`. Non-zero exits still commit state; intentional trailer bypasses (`exec`, `trap - EXIT`, `exec 9>&-`) with a non-255 complete exit and no partial protocol header stay `completed`/`trailer_missing`, while mid-command SSH `rc == 255` or an incomplete protocol trailer is `transport_error` (`exit_code: null`, `state_updated: false`) and keeps prior state. Baseline env deltas exclude the `SSH_*` prefix; missing explicit `--cwd` preserves state (`status: cwd_not_found`), missing saved cwd falls back to `$HOME` with `cwd_fallback: true` + warning. CLI `remote-run shell` accepts either one quoted `COMMAND` string (`--` before leading `-`) or `--stdin` (bounded 64 KiB UTF-8, mutually exclusive); validation/config errors under `--json` emit `{"status":"invalid_request","error":"..."}`. Responses and `remote-run session list --scope shell` expose `env_keys` only, never values. Probe and doctor share the unified host-health capability model (`capabilities`): shell-tier `root_state` is advisory (`root_validation: "shell_advisory"`) while managed worker enrichment is `"worker_authoritative"`; truncated probe output fails `probe_output_truncated`; shell fallback doctor reports `shared:`/`workspace:` as `managed_workspace_unavailable` and reports `shell`/`shell_policy`/`probe_shell`. Windows hosts (including Git Bash/MSYS/CYGWIN refused by the wrapper) are read-only detected (Phase 2) with `default_shell_hint` from the actual OpenSSH `DefaultShell`/`%OS%` evidence and installed PowerShell/`pwsh` versions under `available_shells`; refused by `init`/`shell`.

---

## 2. Multi-Harness CLI & Skill Setup (Claude Code / Codex / Antigravity)

```bash
mkdir -p ~/.local/bin ~/.agents/skills ~/.claude/skills
ln -sf ~/remote-run/bin/remote-run ~/.local/bin/remote-run
ln -sfn ~/remote-run/skills/remote-run ~/.agents/skills/remote-run
ln -sfn ~/remote-run/skills/remote-run ~/.claude/skills/remote-run
```

### 2FA/HPC ControlMaster (User-Managed)
If the host requires interactive 2FA or an HPC login node with its own multiplexing policy, set `ssh_mux = "config"` and pre-establish a ControlMaster in your own `~/.ssh/config`:

```sshconfig
Host my-hpc
  ControlMaster auto
  ControlPath ~/.ssh/cm-%r@%h:%p
  ControlPersist 10m
```

Then connect once interactively (`ssh my-hpc true`) before running `remote-run`; `remote-run` detects auth failure and hints at this setup.

### `SSH_AUTH_SOCK` Forwarding in Agent Terminals
If an agent executes `remote-run` inside a clean subshell without `ssh-agent` environment forwarding, ensure `SSH_AUTH_SOCK` is exported (or configure an unencrypted `IdentityFile` in `~/.ssh/config`).

---

## 3. Manual Migration Guide (v1 -> v2)

v2 uses a separate default remote root (`~/.local/share/remote-run-v2`) so in-flight v1 runs are never disturbed.

| v1 Setting | v2 Replacement |
| --- | --- |
| `schema_version = 1` | `schema_version = 2` |
| `hosts.<h>.device = "cuda:0"` + `gpu_slot` + `locks_dir` | `[hosts.<h>.gpu]` with `devices = [0]` and optional `locks_dir` |
| `hosts.<h>.path_prepend` | `hosts.<h>.path` |
| `hosts.<h>.envs.<name>` (`python`, `path_prepend`, `env`) | `remote-run bind --scope repo --host <h> --path ... --env ... --note ...` |
| `hosts.<h>.shared.<name>` + `.remote-run.toml [share].host` | Ordinary `--env KEY=/remote/path` in repo binding (or `hosts.<h>.env` if truly machine-wide) |
| `.remote-run.toml` `host` / `env` / `workspace` | `remote-run bind --scope repo` (host/env/path/gpus) and `--scope checkout --workspace ...` |
| `.remote-run.toml [env_vars]` | `.remote-run.toml [env]` (machine-agnostic) or `remote-run bind --scope repo --env KEY=VAL` (host-specific) |
| `.remote-run.toml [share].project` | `.remote-run.toml [workspace].shared` |
| `.remote-run.toml [sync].ignore` | `.remote-run.toml [sync].exclude` (plus `max_untracked_mib`) |
| `exec --device cuda:0,1` / `--env ...` | `exec --gpus 0,1` / `--path` / `--env KEY=VAL` |
| `exec` freeform command | `remote-run exec -- ARGV...` (strictly mutually exclusive with `--shell`) |
| `pull --all-artifacts` / `--max-file-mb` | `pull --max-file-mib 0` or `--artifact REL_PATH` |
| `doctor --check-import` / `--check-cuda` | `doctor --check-cmd ...` (read-only) or explicit `exec --no-sync -- ...` |
