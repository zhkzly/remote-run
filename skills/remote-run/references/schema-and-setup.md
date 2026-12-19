# `remote-run` v2 Schema, Packaging, Direct Shell & v1 Migration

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
Manage with `remote-run host ls`, `remote-run host probe <target>`, `remote-run host add <target> --probe` (or `host add <name> --ssh ...`), and `remote-run host rm <name>`.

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
Managed via `remote-run bind` (zero repo pollution). Each binding file stores an optional `default_host` and per-host `[hosts.<name>]` slots (each recording `host_endpoint = ssh|port|root`), isolating envs/paths/GPUs across multiple hosts:
- **Inspect (read-only)**: `remote-run bind` (or `remote-run bind --host builder --json`). Bare `--gpus`/`--path`/`--env` without a positional host remain read-only previews.
- **Mutate (`--scope repo`, default)**: keyed by `git-common-dir`, inherited by **all linked Git worktrees**.
  ```bash
  remote-run bind builder --gpus 0 \
    --venv /opt/envs/proj \
    --note "Prebuilt Python env ready; invoke python directly" \
    --env PYTHONUNBUFFERED=1 \
    --env DATA_ROOT=/srv/data/v2

  # Add a second isolated host slot (preserves default_host unless --default is passed)
  remote-run bind big-gpu --gpus 0,1 \
    --venv /data/envs/proj \
    --note "Project env at /data/envs/proj, datasets at /data/datasets/v2" \
    --env DATA_ROOT=/data/datasets/v2
  ```
  `--venv` requires an absolute remote path (`/…`, never `~/`), prepends `<venv>/bin` to `PATH`, and sets `VIRTUAL_ENV`.
- **Checkout override (`--scope checkout`)**: keyed by worktree root; also supports `--workspace <id>`:
  ```bash
  remote-run bind builder --scope checkout --workspace exp-a --gpus 1
  ```
- **Remove**: `remote-run bind big-gpu --rm` (single host slot) or `remote-run bind --rm` (entire binding file for that scope).

### Optional Host Keys (`ssh_mux`, `shell`)
- `ssh_mux = "managed"` (default, omitted when rendering): tool-owned OpenSSH ControlMaster under `$XDG_CACHE_HOME/remote-run/ssh` with stale-socket eviction. Strictly read-only probes/doctors and `ssh --dry-run` use `control_mode="reuse"` and never create this cache dir or spawn a new master.
- `ssh_mux = "config"`: omit `-o ControlMaster`/`-o ControlPath` completely so OpenSSH honors `~/.ssh/config`. Use on 2FA/HPC hosts with a user-managed ControlMaster; `evict_ssh_control` never sends `-O exit` to user-owned sockets, and `host doctor` never retries with `control_mode="none"`.
- `ssh_mux = "off"`: always pass `-o ControlMaster=no -o ControlPath=none`. `REMOTE_RUN_SSH_CONTROL=0` forces this for all hosts.
- `shell = "auto"` (default, omitted when rendering): Direct Shell Plane tries `bash --noprofile --norc`, retrying `/bin/sh` once only if NO preamble was seen and failure was command-not-found/exit 127 (never SSH 255). `"bash"`/`"sh"` pin one interpreter. Commands are capped at 64 KiB UTF-8; timeout kills only the local SSH client group (use `remote-run run --timeout` for enforced remote PGID cleanup).

### Direct Shell Plane & Local Sessions (`remote-run ssh`)
- **Direct command mode**: `remote-run ssh [HOST] (-c STR | --stdin | -- CMD)` runs directly over POSIX shell (zero worker, zero remote files, zero remote Python). Never loads `.remote-run.toml`; refuses explicit `--cwd` under managed `<root>/{projects,runs,locks,sessions,cache,workspace-locks,retired-runs,pull-stages}` locally and remotely (`managed_root_refused`, advisory routing guard). Reserves `__rr_*` internal wrapper variables alongside `SSH_*`/`REMOTE_RUN_*`/`__RR_*` during baseline-delta filtering.
- **Persistent local sessions**: `--session NAME` stores `cwd`, `umask`, and baseline-delta env (`env` + `unset`, including `PATH`) at `$XDG_STATE_HOME/remote-run/shell/<config_id>/<host>/<NAME>.json` + `.lock` (`0700`/`0600` tightened, `>256 KiB` / symlinks / permissive files refused, corrupt JSON self-heals with `reset_reason="corrupt_state"`, pins `ssh|port` with `reset_reason="endpoint_changed"`). Responses and `remote-run ssh --sessions` expose `env_keys` only (never values); reset offline with `remote-run ssh --reset-session NAME`.
- **Interactive PTY mode**: `remote-run ssh [HOST]` (without `-c`/`--stdin`/`-- CMD`) opens an interactive PTY shell in the synced remote workspace (or `$HOME` with `--no-project`) with non-secret `PATH` prepended (never puts secret env values on SSH argv).
- **Worker sessions retired**: Worker-side `exec --session` is removed; remote runs are stateless per invocation, while host-level stateful exploration uses `remote-run ssh --session NAME`.
- **Runtime compatibility & flat probe/doctor JSON**: Local CLI requires **Python 3.11+** (stdlib-only); remote managed worker bundle supports **Python 3.8+** (`bash`, `tmux`, `rsync`). `host probe` and `host doctor` return flat top-level capability fields (no redundant nested `capabilities` mirror).

---

## 2. Multi-Harness CLI & Skill Packaging (Claude Code / Codex / Antigravity)

Install via `uv tool install` / `pipx` (wheel bundles `skills/remote-run/` automatically) or from a local checkout:

```bash
# Option A: PEP 621 / uv tool install (zero dependencies)
uv tool install git+https://github.com/zhkzly/remote-run.git
remote-run skill install              # explicitly installs into ~/.agents/skills and ~/.claude/skills

# Option B: local checkout
git clone https://github.com/zhkzly/remote-run.git ~/remote-run
mkdir -p ~/.local/bin
ln -sf ~/remote-run/bin/remote-run ~/.local/bin/remote-run
remote-run skill install              # symlinks from checkout (or pass --copy / --target claude|agents / --dir PATH)

# Option C: Claude Code plugin directory (.claude-plugin/plugin.json included)
# Validate locally with: claude plugin validate ~/remote-run
```

`remote-run skill path` prints the bundled skill path read-only; `remote-run skill install --dry-run` previews targets without writing.

### 2FA/HPC ControlMaster & `SSH_AUTH_SOCK`
For 2FA/HPC hosts, set `ssh_mux = "config"` and pre-establish your own ControlMaster in `~/.ssh/config` (`ControlMaster auto`, `ControlPath ~/.ssh/cm-%r@%h:%p`, `ControlPersist 10m`), then connect once interactively (`ssh <target> true`). In clean agent subshells, ensure `SSH_AUTH_SOCK` is exported (or configure an unencrypted `IdentityFile`).

---

## 3. Manual Migration Guide (v1 -> v2)

v2 uses a separate default remote root (`~/.local/share/remote-run-v2`) so in-flight v1 runs are never disturbed.

| v1 Setting / Command | v2 Replacement |
| --- | --- |
| `schema_version = 1` | `schema_version = 2` |
| `hosts.<h>.device = "cuda:0"` + `gpu_slot` + `locks_dir` | `[hosts.<h>.gpu]` with `devices = [0]` and optional `locks_dir` |
| `hosts.<h>.path_prepend` | `hosts.<h>.path` |
| `hosts.<h>.envs.<name>` | `remote-run bind <h> --venv /abs/venv --env ... --note ...` |
| `hosts.<h>.shared.<name>` + `.remote-run.toml [share].host` | Ordinary `--env KEY=/remote/path` in repo binding (or `hosts.<h>.env` if machine-wide) |
| `.remote-run.toml` `host` / `env` / `workspace` | `remote-run bind <h>` (default repo scope) and `remote-run bind <h> --scope checkout --workspace ...` |
| `.remote-run.toml [env_vars]` | `.remote-run.toml [env]` (machine-agnostic) or `remote-run bind <h> --env KEY=VAL` |
| `.remote-run.toml [share].project` | `.remote-run.toml [workspace].shared` |
| `.remote-run.toml [sync].ignore` | `.remote-run.toml [sync].exclude` (plus `max_untracked_mib`) |
| `exec --device cuda:0,1` / freeform command | `remote-run run --gpus 0,1 -- ARGV...` (or `-c STR` / `--stdin`) |
| `status` | `remote-run ps` / `remote-run logs <target> [--wait \| -f]` |
| `pull --all-artifacts` / `--max-file-mb` | `remote-run pull <target> --max-file-mib 0` or `--artifact REL_PATH` |
| `doctor --check-import` / `--check-cuda` | `remote-run host doctor --check-cmd ...` or explicit `remote-run run --no-sync -- ...` |
