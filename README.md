English | [简体中文](README.zh-CN.md)

# remote-run

**Zero-remote-install SSH GPU/CPU compute offload for developers and AI coding agents (Claude Code, Codex, OpenCode).**

Keep your editor, Git history, worktrees, and secrets strictly on your laptop — offload training, evals, and tests to any Linux or WSL2 GPU box over plain OpenSSH.

![Python 3.11+ local](https://img.shields.io/badge/local-Python%203.11%2B-3776AB?logo=python&logoColor=white)
![Remote Python 3.8+](https://img.shields.io/badge/remote-Python%203.8%2B-4B8BBE)
![Zero dependencies](https://img.shields.io/badge/deps-zero%20(stdlib)-2ea44f)
![License: MIT](https://img.shields.io/badge/license-MIT-blue)
![Release v3.1.0](https://img.shields.io/badge/release-v3.1.0-orange)

> **v3.0.0**: Clean-break 2-file TOML config (`~/.config/remote-run.toml` + `.remote-run[.local].toml`), atomic `--gpu auto[:N]` locking, native workspace `ssh` & `tunnel`, unlimited `pull`, and auto-JSON agent output. Upgrading from v2? See the [v3 Migration Guide](docs/v3-migration.md).

## See It in 10 Seconds

```text
$ remote-run status
gpu1 * (gpu1)  ready  [CPU:16, RAM:58.2/64.0G, Disk:412.5G free]
  workspace: ~/.local/share/remote-run-v3/projects/my-llm/workspaces/default (synced)  venv:.venv [ok]
GPU  Model                      VRAM Free      Util  Lock  Runs
0    NVIDIA GeForce RTX 4090    23.4/24.0 GiB  0%    free  -
1    NVIDIA GeForce RTX 4090    23.1/24.0 GiB  3%    free  -

$ remote-run run --gpu auto --label sft-v2 -- python train.py --epochs 3
[r-20261220-101500-a1b2c3] completed  host=gpu1  gpus=0  exit=0  elapsed=12m08s

$ remote-run pull outputs/best.pt        # atomic pull back into your local repo (no 10 MiB cap)
$ remote-run ssh                         # drop into synced workspace with venv active
$ remote-run tunnel 6006                 # 127.0.0.1-only loopback forward (TensorBoard / Jupyter)
```

## Why `remote-run` Instead of Raw `ssh` / `scp` / `tmux`?

| Pain point | Raw `ssh` / `scp` / `tmux` | `remote-run` v3 |
| :--- | :--- | :--- |
| **Code sync & secrets** | Hand-rolled `rsync`/`scp`; easy to leak `.env` or overwrite remote data | Git-manifest incremental sync; `.env*`/symlinks hard-excluded; active-run guard & ghost-only prune |
| **Multi-worktree experiments** | Manual remote paths; parallel branches stomp each other | Automatic per-worktree remote isolation with shared config inheritance |
| **GPU contention** | Guess from `nvidia-smi` and hit OOM mid-run | Atomic `flock` GPU locking + `--gpu auto[:N]` (ordered by free VRAM) + busy fail-fast / `--queue` |
| **Disconnects & cleanup** | Dropped SSH kills runs; leaked child processes hold VRAM | Detached `tmux` sessions; `cancel` drains the full PGID tree before releasing GPU locks |
| **Venvs & secret injection** | Fragile inline shell strings; secrets exposed in `ps` / argv | Auto-activated `venv`; `-e VAR` sent over stdin (never in argv/`ps`) — unlinked `0600` file for `ssh`, mode-`0600` `request.json` for `run` |
| **Human & AI agent UX** | Unstructured stdout mixed with banners/warnings | Colored TTY tables (`NO_COLOR`-aware) + auto-JSON `{"ok","status","data","next","error"}` on non-TTY |

## How It Works

```mermaid
flowchart LR
    L["Laptop (Editor / Git / Secrets / Claude Code & Codex)"] -->|"OpenSSH ControlMaster + rsync"| R["Remote Linux / WSL2 (Ephemeral 52 KB Py3.8+ bundle · flock GPU locks · tmux · Isolated Workspaces)"]
```

Nothing is installed or daemonized on the server. Every RPC ships an in-memory, stdlib-only Python 3.8+ bundle executed under `python3 -I -B`, and detached jobs run cleanly inside `tmux` with per-GPU `flock` isolation.

## Install (30 Seconds)

```bash
# Recommended (uv)
uv tool install git+https://github.com/zhkzly/remote-run.git

# Or pipx
pipx install git+https://github.com/zhkzly/remote-run.git

# Or clone and symlink (zero install overhead)
git clone https://github.com/zhkzly/remote-run.git
ln -sf "$PWD/remote-run/bin/remote-run" ~/.local/bin/remote-run
```

**Use with AI coding agents (Claude Code, Codex, OpenCode):**

```bash
remote-run skill install
```

Installs a single **2.4 KB** [SKILL.md](skills/remote-run/SKILL.md) with zero context bloat. Non-TTY invocations automatically return strict JSON envelopes with deterministic `0/1/2` exit codes.

## Quick Start

```bash
# 1. Onboarding wizard (reads ~/.ssh/config read-only and probes GPUs)
remote-run init
# Or non-interactive:
remote-run init --host gpu1 --venv .venv

# 2. Check hosts, GPUs, VRAM, locks, RAM/disk, and workspace state
remote-run status              # or `remote-run status -w` / `remote-run status -a`

# 3. Sync and run (foreground or detached)
remote-run run --gpu auto -- python train.py
remote-run run -d --gpu auto --label exp1 -- python train.py
remote-run logs -f exp1

# 4. Pull outputs, open a workspace shell, or forward a loopback port
remote-run pull outputs/best.pt
remote-run ssh
remote-run tunnel 6006
```

## Simple 2-File Config (`CLI > Project > Host`)

No SHA bindings, no hidden caches, zero `.gitignore` churn.

**Global host catalog** (`~/.config/remote-run.toml`, mode `0600`):

```toml
default_host = "gpu1"

[hosts.gpu1]
ssh = "gpu1"                         # optional; defaults to host key
gpus = [0, 1]                        # optional; omit to auto-discover, [] for CPU-only
path = ["~/.local/bin"]
```

**Developer-local repo override** (`<repo>/.remote-run.local.toml`, added to `.git/info/exclude` by `remote-run init`, inherited by linked worktrees):

```toml
host = "gpu1"
venv = ".venv"

[hosts.gpu1]
gpus = "auto"
```

Team-shared sync rules and non-secret env vars live separately in committable `<repo>/.remote-run.toml` (personal keys like `host`, `gpus`, `venv`, and `workspace` are rejected there). See [examples/](examples/).

## Security by Design

- **Zero persistent remote agent**: RPCs execute an ephemeral bundle via `python3 -I -B`; no remote daemon, pip install, or user site-packages code is loaded.
- **Secret isolation**: `.env`, `.env.local`, `.env.*` (except `.env.example`/`.env.sample`/`.env.template`), `.ssh/`, `.gnupg/`, `.aws/`, `.kube/`, `.docker/`, `.netrc`, `.pypirc`, `.npmrc`, `.pki/`, and `.remote-run.local.toml` are excluded from sync and blocked from `push`/`pull`. Pass `-e VARNAME` (without `=VALUE`) to forward local env vars over SSH stdin without entering argv/`ps` (`ssh` stages them in an immediately unlinked `0600` file; `run` stores them in mode-`0600` `<root>/runs/<run_id>/request.json` until `clean --apply`).
- **Symlink & traversal defense**: Repo-fingerprint ownership markers, `O_NOFOLLOW` FD checks, and world-writable log rejection protect sync, `pull`, and log streaming.
- **Loopback-only tunnels & hardened SSH**: Non-interactive RPCs enforce `BatchMode=yes`, `ForwardAgent=no`, `ClearAllForwardings=yes`, and `StrictHostKeyChecking=yes`; `tunnel` verifies via `ssh -G` that no extra forwards sneak in from `~/.ssh/config` and binds strictly to `127.0.0.1`.

## Requirements

- **Local**: Python 3.11+, OpenSSH `ssh`, `rsync` (zero third-party Python packages).
- **Remote**: Linux or WSL2 with Python 3.8+, `tmux`, `bash`, `flock`, `rsync` (`nvidia-smi` for GPU hosts).

## Documentation

- [CLI Usage, Workflows & Config Reference](docs/usage.md)
- [Architecture & Security Guarantees](docs/architecture.md)
- [v2 -> v3 Migration Guide](docs/v3-migration.md)
- [Agent Skill (`SKILL.md`, 2.4 KB)](skills/remote-run/SKILL.md)
- [Config Examples](examples/remote-run.global.example.toml)

## License

[MIT](LICENSE)
