# remote-run (v3)

**Zero-remote-install SSH compute offload for developers and AI coding agents.**

Edit, commit, and keep credentials strictly on your local machine while running GPU/CPU workloads cleanly on remote Linux/WSL2 servers over OpenSSH.

> **Breaking Change in v3.0.0**: v3 simplifies configuration to a 2-file human-readable TOML model (`~/.config/remote-run.toml` + `.remote-run.toml` / `.remote-run.local.toml`) and replaces legacy v2 session/binding state with native workspace `ssh`, `tunnel`, `--gpu auto`, `status [-w]`, and auto-JSON agent output. See [v3 Migration Guide](docs/v3-migration.md).

## Key Features

- **Zero Remote Install**: No remote daemon or pip install required; executes a self-contained Python 3.8+ standard-library bundle ephemerally over SSH + `tmux` + `flock`.
- **Simple 2-File Config (`CLI > Project > Host`)**:
  - Global catalog: `~/.config/remote-run.toml`
  - Repo defaults: `<repo>/.remote-run.toml` (checked in) & gitignored `.remote-run.local.toml` (multi-host `[hosts.<H>]` overrides supported; worktrees inherit main checkout config).
- **Per-GPU Auto & Explicit Locking**: `--gpu auto` or `--gpu auto:N` selects idle GPUs by free VRAM; `--gpu 0,1` targets explicit GPUs; exclusive sorted `flock` + `CUDA_VISIBLE_DEVICES` isolation prevents collisions and CPU jobs are shielded (`CUDA_VISIBLE_DEVICES=""`). Default fails fast on busy GPUs (`--queue` waits).
- **Safe Manifest Sync, Push & Native Pull**: Exact Git-index + tracked-exclusion rsync sync with active-run guards and ghost-only pruning; `remote-run pull outputs/ckpt.pt` pulls workspace/shared/run files atomically with `O_NOFOLLOW` containment and zero silent MiB cap.
- **Native Workspace SSH & Loopback Tunnels**: `remote-run ssh` drops you directly into the synced remote workspace with `venv` and ephemeral stdin-staged env active; `remote-run tunnel 6006` forwards `127.0.0.1`-only loopback ports safely.
- **Agent-First Auto-JSON**: Interactive terminals get colored `NO_COLOR`-aware tables/logs; non-TTY stdout (or `--json` / `REMOTE_RUN_FORMAT=json`) returns uniform `{"ok","status","data","next","error"}` envelopes with strict `0/1/2` exits.

## Requirements

- **Local**: Python 3.11+, OpenSSH `ssh`, `rsync` (stdlib-only — zero third-party Python dependencies).
- **Remote**: Linux or WSL2 with Python 3.8+, `tmux`, `bash`, `flock`, `rsync` (`nvidia-smi` for GPU hosts).

## Quick Start

```bash
# 1. Interactive onboarding (reads ~/.ssh/config aliases read-only, probes GPUs)
remote-run init

# Or non-interactive onboarding
remote-run init --host gpu1 --venv .venv

# 2. Check hosts, GPUs, locks, RAM/Disk, and workspace sync state
remote-run status          # or `remote-run status -w` to watch live
remote-run status --all    # probe every registered host concurrently

# 3. Run on a free GPU with automatic workspace sync
remote-run run --gpu auto -- python train.py

# 4. Run detached in background and stream logs later
remote-run run -d --gpu auto --label exp1 -- python train.py
remote-run logs -f exp1

# 5. Pull outputs back into your local repo
remote-run pull outputs/checkpoint.pt

# 6. Open an interactive workspace shell or forward TensorBoard
remote-run ssh
remote-run tunnel 6006
```

## Documentation

- [CLI Usage & Config Reference](docs/usage.md)
- [Architecture & Security Guarantees](docs/architecture.md)
- [v2 -> v3 Migration Guide](docs/v3-migration.md)
- [Agent Skill](skills/remote-run/SKILL.md) (install with `remote-run skill install`)
- [Examples](examples/remote-run.global.example.toml)
