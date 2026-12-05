# remote-run

**English** | [简体中文](README.zh-CN.md)

[![Python 3.11+](https://img.shields.io/badge/python-3.11%2B-blue.svg)](https://www.python.org/downloads/)
[![Zero Dependencies](https://img.shields.io/badge/dependencies-zero%20(stdlib)-brightgreen.svg)](remote_worker.py)
[![MCP Server](https://img.shields.io/badge/MCP-stdio%20server-purple.svg)](remote_run_mcp.py)
[![Agent Skill](https://img.shields.io/badge/Agent%20Skill-SKILL.md-orange.svg)](skills/remote-run/SKILL.md)
[![License: MIT](https://img.shields.io/badge/license-MIT-lightgrey.svg)](LICENSE)

> **Edit locally with Claude Code, Codex, or Antigravity (`agy`). Execute transparently on any remote Linux host — language-universal, GPU-optional, zero remote installation.**

Keep your editor, AI agents, and credentials on your laptop. Ship a single stdlib-only worker on demand over SSH, transfer an explicit verified manifest, and run any toolchain (Rust, Go, C++, Node/TS, Python, ...) cleanly on a remote Linux host.

---

## Architecture (4 Orthogonal Components + Unified Interaction Layer)

```text
                ┌──────────────────────────────────────────────────────┐
                │   Interaction Layer: CLI / MCP / Agent Skill         │
                └──────────────────────────┬───────────────────────────┘
                                           │ Typed Service (remote_run_local/service.py)
                  3-Layer Config: hosts.toml + .remote-run.toml + XDG bindings/
        ┌────────────────┬─────────────────┼─────────────────┬────────────────┐
        ▼                ▼                 ▼                 ▼                │
  1. Transport     2. Space & Transfer  3. Execution & Env  4. Resources      │ Security Invariants
  - OpenSSH mux    - 4-level hierarchy  - Pure PATH + env   - CPU by default  │ - 0700 state dirs
  - Standalone     - Single manifest    - $REMOTE_RUN_SHARED - Optional [gpu]  │ - Ownership markers
    remote_worker  - Untracked budget   - tmux / --session  - UUID-sorted     │ - Pinned pull/sync
  - Auth hints     - Push/relay/pull    - Read-only doctor    flock + mask    │ - Strict schema v2
```

### Remote 4-Level Hierarchy

```text
<host.root>/                                    # Level 1: host root (default ~/.local/share/remote-run-v2)
├── projects/<project_id>/                      # Level 2: multi-project isolation
│   ├── shared/<rel_dir>/                       #   cross-worktree shared dirs ([workspace].shared)
│   └── workspaces/                             # Level 3: worktree isolation
│       ├── default/                            #   single checkout (reused across branch switches)
│       └── wt-<hash>/ (or bound workspace ID)  #   each linked Git worktree isolated automatically
├── runs/<run_id>/                              # Level 4: 0700 run receipt, logs, artifacts
├── locks/                                      # Optional 0700 GPU lock directory
└── sessions/                                   # Optional 0700 persistent shell sessions
```

---

## Quickstart

### Prerequisites
- **Laptop**: Linux or macOS, Python 3.11+, `ssh`, `rsync` (Git for repo identity and ignore rules).
- **Remote Linux host**: Python 3.11+ (worker infrastructure), `bash`, `tmux`, `rsync`, working batch-mode SSH auth (`ssh -o BatchMode=yes <target> true`). No `sudo`, no remote package install, no remote AI setup.

### 1. Install or link CLI & MCP launchers

```bash
git clone <repository-url> ~/remote-run
# Option A: symlinks directly from checkout
mkdir -p ~/.local/bin
ln -sf ~/remote-run/bin/remote-run ~/.local/bin/remote-run
ln -sf ~/remote-run/bin/remote-run-mcp ~/.local/bin/remote-run-mcp
# Option B: PEP 621 / uv tool install (pyproject.toml included, zero third-party deps)
# uv tool install ~/remote-run
```

### 2. Configure `~/.config/remote-run/hosts.toml` (Machines Only)

With SSH configured in `~/.ssh/config`, you can let your AI agent probe and configure hosts for your sign-off (`remote_host_probe` → Approval Card → `remote_host_upsert`; see [skills/remote-run/references/onboarding.md](skills/remote-run/references/onboarding.md)), or run CLI commands directly:

```bash
# Read-only machine probe (OS/WSL2, login user, CPU/RAM, disks, candidate root writability, GPUs, bash/tmux/rsync)
remote-run host probe linux-builder --pretty
# Register or merge-update hosts.toml (or use `remote-run init <target>`)
remote-run host upsert builder --ssh linux-builder --note "CPU-only Linux builder" --default
```

Minimal `hosts.toml` format:

```toml
schema_version = 2
default_host = "builder"

[hosts.builder]
ssh = "linux-builder"                   # ~/.ssh/config alias or "user@host"
# port = 22
# root = "~/.local/share/remote-run-v2"
# note = "CPU-only Linux builder"
# path = ["~/.local/bin", "~/.cargo/bin"]

# Optional: declare GPUs only on CUDA hosts; omit on pure CPU machines
# [hosts.gpu-workstation]
# ssh = "workstation"
# note = "2x RTX 4090 24GB, /data NVMe"
# [hosts.gpu-workstation.gpu]
# devices = [0, 1]
```

### 3. Bind a Project to One or More Isolated Hosts (Optional, Zero Repo Pollution)

Keep personal host names, remote prebuilt paths, dataset paths, and optional GPU picks out of Git using per-host XDG bindings (`~/.config/remote-run/bindings/`). The same repo can bind multiple isolated machines (e.g. a light host and a heavy GPU host) without overwriting each other:

```bash
# Repo-scoped binding on a CPU host: automatically inherited by ALL Git worktrees
remote-run bind --scope repo --host builder \
  --note "Prebuilt toolchain ready; invoke cargo/pytest directly" \
  --path /opt/envs/proj/bin \
  --env DATASET_DIR=/srv/datasets/v2

# Add a second isolated host to the SAME repo (keeps existing default_host unless --default is passed)
remote-run bind --scope repo --host gpu-workstation --gpus 0,1 \
  --note "2x24GB heavy training venv at /srv/envs/proj" \
  --path /srv/envs/proj/bin \
  --env DATASET_DIR=/srv/datasets/v2

# Checkout-scoped binding: pin a readable workspace name
remote-run bind --scope checkout --host builder --workspace exp-a
```

Inspect the merged result anytime (redacts env values while showing `host.note`, `bound_hosts`, origins, compact PATH layers, plus live CPU/RAM/Swap/disk `resources`, `child_procs`, and GPU VRAM/lock status in `doctor`; add `--all` to compare all configured hosts at once):

```bash
remote-run config --pretty
remote-run doctor --all --pretty
remote-run doctor --check-cmd cargo --check-cmd /opt/envs/proj/bin/python --pretty
```

### 4. Connect Claude Code, Codex, or Antigravity (`agy`)

```bash
mkdir -p ~/.agents/skills ~/.claude/skills
ln -sfn ~/remote-run/skills/remote-run ~/.agents/skills/remote-run
ln -sfn ~/remote-run/skills/remote-run ~/.claude/skills/remote-run

claude mcp add -s user remote-run -- ~/.local/bin/remote-run-mcp
codex mcp add remote-run -- ~/.local/bin/remote-run-mcp
agy mcp add remote-run ~/.local/bin/remote-run-mcp
```

> **Codex SSH Agent Note**: Codex strips environment variables for stdio MCP servers by default. If your SSH login uses `ssh-agent`, add `env_vars = ["SSH_AUTH_SOCK"]` under `[mcp_servers.remote-run]` in `~/.codex/config.toml` (or configure `IdentityFile` in `~/.ssh/config`).

```toml
[mcp_servers.remote-run]
command = "/path/to/remote-run-mcp"
env_vars = ["SSH_AUTH_SOCK"]
```

### 5. Execute Any Language Remotely

```bash
remote-run exec --follow -- cargo test
remote-run exec --follow -- go test ./...
remote-run exec --follow -- node --test
remote-run exec --follow -- cmake --build build
remote-run exec --host gpu-workstation --gpus 0,1 --wait 15 -- python -u train.py  # on a GPU-configured host
remote-run exec --auto --if-busy fail --timeout 3600 -- python -u train.py          # opt-in pool placement + guardrails
remote-run exec --no-gpu -- pytest -q                                             # pure CPU on GPU-bound repo
remote-run push ./dataset.tar.gz datasets/v1.tar.gz                               # push data to $REMOTE_RUN_SHARED
remote-run transfer --from-host gpu-a --to-host gpu-b --path outputs/fold_0       # SHA-256 verified cross-host relay
remote-run pull ./shared-out --repo . --shared-path datasets/v1.tar.gz            # pull directly from $REMOTE_RUN_SHARED
remote-run pull <run_id> ./pulled-run --path build/summary.json
```

See [docs/usage.md](docs/usage.md) for the complete v2 CLI, MCP, and schema reference, and [skills/remote-run/references/onboarding.md](skills/remote-run/references/onboarding.md) for the agent-led host/project onboarding playbook.
