# remote-run

**English** | [简体中文](README.zh-CN.md)

[![Python 3.11+](https://img.shields.io/badge/python-3.11%2B-blue.svg)](https://www.python.org/downloads/)
[![Zero Dependencies](https://img.shields.io/badge/dependencies-zero%20(stdlib)-brightgreen.svg)](remote_run_local/worker/)
[![MCP Server](https://img.shields.io/badge/MCP-stdio%20server-purple.svg)](remote_run_mcp.py)
[![Agent Skill](https://img.shields.io/badge/Agent%20Skill-SKILL.md-orange.svg)](skills/remote-run/SKILL.md)
[![License: MIT](https://img.shields.io/badge/license-MIT-lightgrey.svg)](LICENSE)

> **Edit locally with Claude Code, Codex, or Antigravity (`agy`). Execute transparently on any remote Linux host — language-universal, GPU-optional, zero remote installation.**

Keep your editor, AI agents, Git history, and credentials on your laptop. Ship a single stdlib-only worker on demand over OpenSSH, sync an explicit verified manifest, and run any toolchain (Rust, Go, C++, Node/TS, Python, ...) cleanly on remote Linux/WSL2 hosts.

---

## Architecture (5 Orthogonal Modules + Shared Core + Unified Interaction Layer)

- **Interaction Layer**: [remote_run.py](remote_run.py) CLI, [remote_run_mcp.py](remote_run_mcp.py) stdio MCP server (`16` tools), [SKILL.md](skills/remote-run/SKILL.md), and typed [remote_run_local/service/](remote_run_local/service/) package.
- **Shared Core ([remote_run_local/core.py](remote_run_local/core.py))**: Single stdlib-only shared primitives module used by every local service and the in-memory remote worker (validated path/JSON/receipt helpers, private atomic writes, locks, process identity, env parsing, streaming markers, and reply framing).
- **1. Transport & Cache ([transport.py](remote_run_local/transport.py))**: OpenSSH ControlMaster mux (evicting stale sockets on transient errors; per-host `ssh_mux = "managed" | "config" | "off"`), `SSH_AUTH_SOCK` diagnostics, content-hashed worker cache (`<root>/cache/`, never written by read-only calls), workspace leases, and `ssh_run_stream` (bounded head+tail streaming; timeout enforces a hard local wall-clock deadline and kills only the local SSH client group — best-effort remote SIGHUP on channel close, detached/nohup remote processes may survive; use `remote_exec --timeout` for enforced remote PGID cleanup).
- **2. Space, Sync & Data ([transfer.py](remote_run_local/transfer.py))**: Strict 4-level remote isolation, single-manifest `sync` (`sync_manifest_sha256` snapshot hash) with ghost cleanup, controlled `push`, and atomic `pull` (`renameat2` / direct `$REMOTE_RUN_SHARED`). Cross-host data: use `pull` then `push`, or direct `rsync` / `remote_shell` between hosts.
- **3. Direct Shell Plane ([remote_run_local/shell/](remote_run_local/shell/))**: Host-scoped `remote-run shell` / `remote_shell` with zero remote files, zero worker/tmux/remote Python, persistent local session continuity (`<config_id>/<host>/<session>.json`, endpoint-pinned `ssh|port`), 64 KiB command cap, and capability-tiered probe/doctor. It normally uses one SSH call on the POSIX success path, with bounded extra probes only for `auto` bash→`/bin/sh` fallback or Windows detection. **Route host-level shell commands here; use `remote_exec` for managed project workspaces, locks, artifacts, and synced code.**
- **4. Worker Execution & Observability ([remote_run_local/worker/](remote_run_local/worker/))**: Pure `PATH` + literal `env` (`$REMOTE_RUN_WORKSPACE`, `$REMOTE_RUN_ARTIFACTS`, `$REMOTE_RUN_SHARED`), `tmux` detachment, `--timeout` PGID reclaim, `--if-busy fail|queue` + UUID-ordered `flock`, dynamic `oom_score_adj=500` on CPU jobs while a GPU lock is held, opt-in `--session`, and strictly read-only `doctor` (`--all`, `--check-cmd`, `--check-path`). The worker package is bundled dynamically in memory via a stdlib `MetaPathFinder` with deterministic `zlib` compression — ~70 KiB wire payload, zero remote install, zero generated build files in the repo.
- **5. Config & Bindings ([config.py](remote_run_local/config.py))**: Strict `schema_version = 2` 3-layer separation (`hosts.toml`, optional `.remote-run.toml`, private per-host XDG `bindings/` with `host_endpoint` pinning); optional host keys `ssh_mux` and `shell` default to omitted `managed`/`auto`.

### Remote 4-Level Hierarchy

```text
<host.root>/                                    # Level 1: state root (default ~/.local/share/remote-run-v2)
├── projects/<project_id>/                      # Level 2: cross-project isolation
│   ├── shared/<rel_dir>/                       #   cross-worktree shared dirs ($REMOTE_RUN_SHARED)
│   └── workspaces/                             # Level 3: Git worktree isolation
│       ├── default/                            #   main checkout
│       └── wt-<hash>/ (or --workspace <id>)    #   isolated worktree / ad-hoc workspace
├── runs/<run_id>/                              # Level 4: 0700 run receipt, logs, artifacts
├── adhoc/                                      # Default dir for --no-project --no-sync runs
├── cache/                                      # Content-hashed in-memory worker cache
├── locks/                                      # Optional 0700 GPU flock directory
└── sessions/                                   # Optional 0700 persistent shell sessions
```

---

## Quickstart

### Prerequisites
- **Laptop**: Linux or macOS, Python 3.11+, `ssh`, `rsync` (Git for repo identity and ignore rules).
- **Remote Linux/WSL2 host**: Python 3.11+, `bash`, `tmux`, `rsync`, working batch-mode SSH (`ssh -o BatchMode=yes <target> true`) for managed `remote_exec`; a bare POSIX `/bin/sh` host is enough for `remote_shell` (zero remote install). 2FA/HPC hosts: set `ssh_mux = "config"` and pre-establish your own ControlMaster. Windows hosts are read-only detected and refused with a Phase-2 message.

### 1. Install or Link CLI & MCP Launchers

```bash
git clone <repository-url> ~/remote-run
# Option A: symlinks directly from checkout
mkdir -p ~/.local/bin
ln -sf ~/remote-run/bin/remote-run ~/.local/bin/remote-run
ln -sf ~/remote-run/bin/remote-run-mcp ~/.local/bin/remote-run-mcp
# Option B: PEP 621 / uv tool install (pyproject.toml included, zero deps)
# uv tool install ~/remote-run
```

### 2. Configure `~/.config/remote-run/hosts.toml` (Machines Only)

```bash
remote-run host probe linux-builder --pretty
remote-run host upsert builder --ssh linux-builder --note "CPU-only Linux builder" --default
```

Minimal `hosts.toml` (see [examples/hosts.example.toml](examples/hosts.example.toml)):

```toml
schema_version = 2
default_host = "builder"

[hosts.builder]
ssh = "linux-builder"
# root = "~/.local/share/remote-run-v2"
# note = "8 CPU, 32 GiB RAM, NVMe"
# path = ["~/.local/bin", "~/.cargo/bin"]
# ssh_mux = "managed"   # managed | config (honor ~/.ssh/config for 2FA/HPC) | off
# shell = "auto"        # auto (bash -> /bin/sh fallback) | bash | sh

# [hosts.gpu-workstation]
# ssh = "workstation"
# note = "2x RTX 4090 24GB, /data NVMe"
# [hosts.gpu-workstation.gpu]
# devices = [0, 1]
```

### 3. Bind a Project to One or More Isolated Hosts (Optional, Zero Repo Pollution)

```bash
# Repo-scoped binding: inherited automatically by ALL linked Git worktrees
remote-run bind --scope repo --host builder \
  --note "Prebuilt project toolchain & data root" \
  --path /opt/envs/proj/bin \
  --env DATASET_DIR=/srv/datasets/v2

# Add a second host slot to the SAME repo (preserves default_host unless --default is passed)
remote-run bind --scope repo --host gpu-workstation --gpus 0,1 \
  --note "Project env at /srv/envs/proj, datasets at /srv/datasets/v2" \
  --path /srv/envs/proj/bin \
  --env DATASET_DIR=/srv/datasets/v2

# Inspect merged config & read-only fleet health
remote-run config --pretty
remote-run doctor --all --check-path env:DATASET_DIR --pretty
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

> **Codex SSH Agent Note**: Codex filters parent env vars for stdio MCP servers. If your SSH auth uses `ssh-agent`, add `env_vars = ["SSH_AUTH_SOCK"]` under `[mcp_servers.remote-run]` in `~/.codex/config.toml`.

### 5. Execute Any Language, Run Direct Shell Commands & Transfer Data

```bash
remote-run exec --follow -- cargo test
remote-run exec --follow -- go test ./...
remote-run exec --follow -- cmake --build build
remote-run exec --host gpu-workstation --gpus 0,1 --if-busy fail --timeout 3600 -- python -u run.py
remote-run exec --no-gpu -- pytest -q
remote-run push ./bundle.tar.gz datasets/v1.tar.gz
remote-run pull ./shared-out --repo . --shared-path datasets/v1.tar.gz
remote-run pull <run_id> ./pulled-run --path build/summary.json

# Direct host shell plane: no sync, no worker, no managed root writes
remote-run shell --host builder "cd /var/log && grep -h error app.log | tail"
remote-run shell --host builder --session ops --json "export MODE=debug; cd /srv && pwd"
remote-run shell --host builder --cwd /tmp --timeout 30 "uname -a"
remote-run session list --scope shell --host builder
remote-run session reset ops --scope shell --host builder
```

Cross-host data: use `pull` then `push`, or direct `rsync` / `remote_shell` between hosts.

**Routing rule**: `remote_shell` / `remote-run shell` is for host-level, read-only-or-ad-hoc shell work (normally one SSH call on the POSIX success path, with bounded extra probes only for `auto` bash→`/bin/sh` fallback or Windows detection; zero remote files; optional local persistent `cwd`/`env`/`umask`). `remote_exec` / `remote-run exec` owns managed project workspaces, sync, GPU/workspace locks, artifacts, and durable runs; explicit `shell --cwd` under `<root>/{projects,runs,locks,sessions,cache}` is refused locally (including `~/` vs absolute aliases) and re-checked in the remote wrapper after resolving remote `$HOME`/physical paths as an advisory routing guard (not a sandbox). `remote_shell` timeout is a hard local wall-clock deadline that kills only the local SSH client group (best-effort remote SIGHUP; detached/nohup remote processes may survive — use `remote_exec --timeout` for enforced remote PGID cleanup).

See [docs/usage.md](docs/usage.md) for the complete CLI, MCP, schema, exit-code, and multi-host consistency reference, and [skills/remote-run/references/onboarding.md](skills/remote-run/references/onboarding.md) for the agent-led onboarding playbook.
