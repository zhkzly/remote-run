# remote-run

**English** | [简体中文](README.zh-CN.md)

[![Python 3.11+ Local / 3.8+ Remote](https://img.shields.io/badge/python-3.11%2B%20local%20%7C%203.8%2B%20remote-blue.svg)](https://www.python.org/downloads/)
[![Zero Dependencies](https://img.shields.io/badge/dependencies-zero%20(stdlib)-brightgreen.svg)](pyproject.toml)
[![Agent Skill](https://img.shields.io/badge/Agent%20Skill-SKILL.md-orange.svg)](skills/remote-run/SKILL.md)
[![License: MIT](https://img.shields.io/badge/license-MIT-lightgrey.svg)](LICENSE)

> **Edit locally with Claude Code, Codex, or Antigravity (`agy`). Execute transparently on your remote Linux/WSL2 GPU box — zero remote installation, zero third-party dependencies.**

Your laptop already has your editor, coding agents, Git credentials, and SSH keys — while your GPU workstation or Linux server sits across SSH. `remote-run` bridges the two with a **9-verb Dual-Mode CLI** (clean human tables & live streaming logs on TTY; universal `--json` / `REMOTE_RUN_FORMAT=json` for AI agents) and a **bundled Agent Skill** (zero idle MCP schema overhead).

---

## Why `remote-run`?

| Capability | `remote-run` | Raw `ssh` + `rsync` | VS Code Remote-SSH | SkyPilot / Modal / Slurm |
| --- | --- | --- | --- | --- |
| Remote install required | **None** (ephemeral Py3.8+ worker in RAM) | None | Remote server (~300 MB) | Cloud daemon / cluster scheduler |
| Local AI Agent & Git stay local | **Yes** (secrets never leave laptop) | Yes | Editor/extensions move remote | Varies |
| Safe manifest sync + ghost cleanup | **Yes** (`sync_manifest_sha256`, active-run guard) | Manual (`--delete` hazards) | Live remote FS | Job-level upload |
| Detached jobs, live logs & GPU `flock` | **Yes** (`tmux` + UUID-ordered locks + PGID timeout) | Manual | Manual | Yes (cloud/cluster) |
| Zero-config Day-0 on `~/.ssh/config` | **Yes** (`--host <alias>`) | Yes | Yes | No |
| Direct shell + interactive PTY + tunnel | **Yes** (`ssh` & loopback `tunnel`) | Separate commands | Built-in | Partial |

---

## Install

**Prerequisites**
- **Laptop**: Linux or macOS, Python 3.11+, `ssh`, `rsync` (Git recommended).
- **Remote Linux/WSL2 host**: Batch-mode SSH (`ssh -o BatchMode=yes <target> true`). Managed `run` uses Python 3.8+, `bash`, `tmux`, `rsync`; bare POSIX `/bin/sh` is enough for direct `remote-run ssh` commands.

```bash
# Option A: uv tool / pipx (stdlib-only, bundles Agent Skill inside wheel)
uv tool install git+https://github.com/zhkzly/remote-run.git

# Option B: local checkout
git clone https://github.com/zhkzly/remote-run.git ~/remote-run
mkdir -p ~/.local/bin
ln -sf ~/remote-run/bin/remote-run ~/.local/bin/remote-run

# Explicitly connect the Agent Skill for Claude Code, Codex & Antigravity
remote-run skill install
```

*(Also ships [.claude-plugin/plugin.json](.claude-plugin/plugin.json) for Claude Code plugin discovery.)*

---

## Progressive Quickstart (Tier 0 → Tier 3)

### Tier 0 — Day-0 Zero-Config (30 seconds, no config files written)

Use any alias from `~/.ssh/config` (or `user@host`) immediately:

```bash
# Run a direct shell command (zero remote files, zero worker)
remote-run ssh my-gpu-box -- nvidia-smi

# Sync current project & stream live output on a remote host
remote-run run --host my-gpu-box -- pytest -q

# Open a loopback-only TensorBoard / Jupyter tunnel (127.0.0.1 only)
remote-run tunnel my-gpu-box 6006
```

### Tier 1 — Save a Host Once (Enables GPU Locking & Fleet Health)

```bash
# Read-only probe, then save detected GPUs, disks, and tools into ~/.config/remote-run/hosts.toml
remote-run host probe my-gpu-box
remote-run host add my-gpu-box --probe --name gpu01 --default

# Verify readiness across all configured hosts
remote-run host doctor --all
```

### Tier 2 — Bind a Project (Zero Repo Pollution)

```bash
# Bind this repo (inherited by ALL Git worktrees) to gpu01 with GPU 0 and a remote venv
remote-run bind gpu01 --gpus 0 --venv /opt/envs/myproj --env DATA_DIR=/data/v2

# Run with live streaming logs, labels, detachment, shorthands, and atomic artifact pull
remote-run run --label train-v1 --timeout 3600 -- python -u train.py
remote-run ps                                # repo-scoped recent/active runs (--all for whole fleet)
remote-run logs train-v1 -f                  # single-connection live log stream (or `logs last`)
remote-run cancel last                       # graceful SIGTERM -> SIGKILL remote PGID cleanup
remote-run pull train-v1                     # atomically pulls into ./<run_id>/
remote-run ssh                               # interactive PTY directly inside the synced workspace
```

### Tier 3 — Multi-Host Fleet, Shared Data & Agent Automation

```bash
# Stage gitignored datasets into cross-worktree $REMOTE_RUN_SHARED
remote-run push ./dataset.tar.gz datasets/v2.tar.gz
remote-run pull shared:datasets/v2.tar.gz ./local-copy

# Add a second host slot to the same repo & compare fleet resources before dispatching
remote-run bind gpu02 --gpus 0,1 --venv /srv/envs/myproj
remote-run host doctor --all --check-path env:DATA_DIR
remote-run run --host gpu02 --if-busy fail -d -- python -u train.py

# Machine-readable mode for AI coding agents (every command supports --json / REMOTE_RUN_FORMAT=json)
remote-run host doctor --all --json
remote-run run --host gpu01 --wait 15 --json -- pytest -q
remote-run logs last --wait --json
```

---

## Documentation

- [docs/usage.md](docs/usage.md) — Complete 9-verb CLI, Dual-Mode output, exit codes, 3-layer config, Direct Shell Plane, and multi-host consistency reference.
- [docs/architecture.md](docs/architecture.md) — Module architecture and remote 4-level directory hierarchy.
- [skills/remote-run/SKILL.md](skills/remote-run/SKILL.md) — Compact Agent Skill cheat sheet (plus [onboarding.md](skills/remote-run/references/onboarding.md) and [schema-and-setup.md](skills/remote-run/references/schema-and-setup.md)).
- [examples/hosts.example.toml](examples/hosts.example.toml) & [examples/project.example.toml](examples/project.example.toml) — Annotated v2 config examples.
