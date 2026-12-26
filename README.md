English | [简体中文](README.zh-CN.md)

# remote-run

**Zero-remote-install SSH GPU runner & deterministic priority queue for developers and AI coding agents (Claude Code, Codex, OpenCode).**

Think of it as a zero-daemon mini-Slurm + manifest `rsync` + `tmux` over plain OpenSSH — keep your editor, Git history, worktrees, and secrets strictly on your laptop while offloading training, evals, and overnight experiments to any Linux or WSL2 GPU box.

![Local Python 3.11+](https://img.shields.io/badge/local-Python%203.11%2B-3776AB?logo=python&logoColor=white)
![Remote Python 3.8+](https://img.shields.io/badge/remote-Python%203.8%2B-4B8BBE)
![Zero dependencies](https://img.shields.io/badge/deps-zero%20(stdlib)-2ea44f)
![Platforms](https://img.shields.io/badge/platforms-macOS%20%C2%B7%20Linux%20%C2%B7%20WSL2%20%E2%86%92%20Linux%20%C2%B7%20WSL2-6e7681)
![License: MIT](https://img.shields.io/badge/license-MIT-blue)
![Release v3.1.0](https://img.shields.io/badge/release-v3.1.0-orange)

## See It in 10 Seconds

![remote-run v3.1 terminal demo](assets/demo.gif)

Runs stay alive inside remote `tmux` after your laptop sleeps or shuts down, queued jobs automatically take over in strict `(-priority, queue_seq)` order, and `remote-run logs` / `remote-run pull` reconnect cleanly when you come back.

## Why `remote-run` vs. Raw `ssh` or Remote-SSH / Built-in Agent Remotes?

| Dimension | Raw `ssh` / `rsync` / `tmux` | Remote-SSH / Running Claude Code or Codex on the GPU Box / Cloud Sandboxes | `remote-run` v3.1 (Local Agent + Remote Compute) |
| :--- | :--- | :--- | :--- |
| **Where code, Git, API keys & MCP live** | Local, but hand-rolled `rsync` easily leaks `.env` or stomps remote checkpoints | **On the remote box (or vendor cloud)** — requires installing the agent, OAuth/API keys, Git keys, proxies, and MCP tools on every GPU host; cloud sandboxes can't access your own GPUs/datasets | **Strictly on your laptop** — zero agent or package install on GPU hosts; `.env*`/keys never leave local disk; `-e VAR` forwarded via stdin only |
| **Multi-host & multi-worktree experiments** | Manual remote paths; parallel branches overwrite each other | Bound to one remote machine per session; switching across desktop / lab / WSL2 / rented GPUs means duplicating repos & agent sessions | **One local repo + worktrees → any host** (`--host gpu1\|gpu2`); linked worktrees inherit config and auto-isolate remotely while sharing `shared/` data |
| **GPU contention & overnight queues** | Guess from `nvidia-smi`, hit OOM mid-run, or manually babysit sequential runs | No GPU lock or queue — parallel agent sessions or worktrees on the same box silently grab `cuda:0` and OOM-crash each other | **Atomic `flock` GPU locks + `--gpu auto[:N]`** (by free VRAM) + fail-fast by default, or **`--queue [--priority low\|normal\|high\|N]`** for zero-daemon deterministic queuing |
| **Disconnects & leaked VRAM** | Dropped SSH kills jobs; orphan child processes hold VRAM | Closing your laptop or flaky SSH breaks the remote session unless manually wrapped in `tmux`; stuck child procs leak VRAM | **Detached `tmux` + PGID-tree `cancel`** — submit, close your laptop, and reconnect with `ps`/`logs`/`pull` anytime; `cancel` drains the full process tree before releasing locks |
| **Agent reliability & token cost** | Agents burn turns quoting fragile `ssh`/`rsync` bash strings and parsing noisy banners | Full remote shell, but blocked on firewalled/air-gapped lab GPUs and duplicates agent state across machines | **Auto-JSON (`{"ok","status","data","next","error"}`) + `0/1/2` exits + single 2.4 KB `SKILL.md`** — deterministic 1-line check/queue/wait/pull; `ssh -- <cmd>` forwards stdin/heredocs; atomic `pull --exclude PAT` |

**When to pick what:**
- **Use `remote-run`** if your editor, Git, proxies, MCP servers, and AI agent (Claude Code / Codex / OpenCode) live on your laptop and you treat 1+ personal, lab, WSL2, or rented Linux GPU boxes as **zero-install compute engines** with real GPU locking and queuing.
- **Use VS Code Remote-SSH / running the agent directly on the server** if you work exclusively on one persistent server that already has full internet/API access and you don't mind keeping your code, Git keys, and agent credentials there.
- **Use Slurm / Kubernetes** for multi-tenant shared clusters with formal quotas and job preemption (`remote-run` stays deliberately zero-daemon).

## How It Works

```mermaid
flowchart LR
    L["Laptop (Editor · Git · Secrets · Claude Code / Codex / OpenCode)"] -->|"OpenSSH ControlMaster + rsync"| R["Remote Linux / WSL2 (Ephemeral 53.5 KB Py3.8+ bundle · flock GPU locks · Priority Queue · tmux · Isolated Workspaces)"]
```

Nothing is installed or daemonized on the server. Every RPC ships an in-memory, stdlib-only Python 3.8+ bundle executed under `python3 -I -B`, and detached jobs run inside native `tmux` with per-GPU `flock` locks and a crash-safe waiter turn gate.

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

Installs a single **2.4 KB** [SKILL.md](skills/remote-run/SKILL.md) (also packaged with [.claude-plugin/plugin.json](.claude-plugin/plugin.json)) with zero idle schema bloat. Non-TTY invocations automatically return strict JSON envelopes with deterministic `0/1/2` exit codes.

## Quick Start

**Zero-config trial** — no config files required; reuse any `~/.ssh/config` alias or `user@host` immediately:

```bash
remote-run status gpu1
remote-run run --host gpu1 --gpu auto -- python train.py
```

**Save defaults in 10 seconds** (so you don't type `--host` or activate `venv` manually):

```bash
# 1. Pick a host from ~/.ssh/config and press Enter (writes ~/.config/remote-run.toml + gitignored .remote-run.local.toml)
remote-run init
# Or scripted: remote-run init --host gpu1 --venv .venv

# 2. Check GPUs, VRAM, locks, and active/queued runs
remote-run status              # or `remote-run status -w` / `remote-run status -a`

# 3. Sync and run (foreground, detached, or priority-queued on busy GPUs)
remote-run run -d --gpu auto --label sft-v2 -- python train.py
remote-run run -d --gpu 0 --queue --priority high --label eval -- python eval.py
remote-run ps                  # shows `queued #1(high)`, `queued #2`, `running`
remote-run logs -f sft-v2

# 4. Pull artifacts (with glob excludes), open a workspace shell, or forward a loopback port
remote-run pull --exclude '*.tmp' outputs/best.pt
remote-run ssh                 # or pipe scripts via `remote-run ssh -- python - <<'PY'`
remote-run tunnel 6006
```

## Configuration (Optional)

Configuration is completely optional on day 0 (`--host <ssh-alias>`). When you run `remote-run init`, it generates two clean, human-readable TOML files following one precedence rule (`CLI > Project > Host`, inspectable anytime via `remote-run config`):

- **`~/.config/remote-run.toml`** (`0600`): your global host catalog (`default_host`, optional `gpus` allowlist, `path`, `env`).
- **`<repo>/.remote-run.local.toml`** (auto-added to `.git/info/exclude`, inherited by linked Git worktrees): your per-repo `host`, `venv`, and `gpus` override.

<details>
<summary>View optional TOML examples &amp; team-shared sync rules (<code>.remote-run.toml</code>)</summary>

**Global host catalog** (`~/.config/remote-run.toml`):

```toml
default_host = "gpu1"

[hosts.gpu1]
ssh = "gpu1"                         # optional; defaults to host key
gpus = [0, 1]                        # optional; omit to auto-discover, [] for CPU-only
path = ["~/.local/bin"]
```

**Developer-local repo override** (`<repo>/.remote-run.local.toml`, gitignored):

```toml
host = "gpu1"
venv = ".venv"

[hosts.gpu1]
gpus = "auto"
```

Team-shared sync rules (`[sync].exclude`, `preserve`, `shared`) and non-secret env vars can optionally live in committable `<repo>/.remote-run.toml` (personal keys like `host`, `gpus`, `venv`, and `workspace` are rejected there). See [examples/](examples/) and [docs/usage.md](docs/usage.md).

</details>

## Security by Design

- **Zero persistent remote agent**: RPCs execute an ephemeral bundle via `python3 -I -B`; no remote daemon, pip install, or user site-packages code is loaded.
- **Secret isolation**: `.env`, `.env.local`, `.env.*` (except `.env.example`/`.env.sample`/`.env.template`), `.ssh/`, `.gnupg/`, `.aws/`, `.kube/`, `.docker/`, `.netrc`, `.pypirc`, `.npmrc`, `.pki/`, and `.remote-run.local.toml` are excluded from sync and blocked from `push`/`pull`. Pass `-e VARNAME` (without `=VALUE`) to forward local env vars over SSH stdin without entering argv/`ps` (`ssh` stages them in an immediately unlinked `0600` file; `run` stores them in mode-`0600` `<root>/runs/<run_id>/request.json` until `clean --apply`).
- **Symlink & traversal defense**: Repo-fingerprint ownership markers, `O_NOFOLLOW` FD checks, and world-writable log rejection protect sync, `pull`, and log streaming.
- **Loopback-only tunnels & hardened SSH**: Non-interactive RPCs enforce `BatchMode=yes`, `ForwardAgent=no`, `ClearAllForwardings=yes`, and `StrictHostKeyChecking=yes`; `tunnel` verifies via `ssh -G` that no extra forwards sneak in from `~/.ssh/config` and binds strictly to `127.0.0.1`.

## Requirements

- **Local**: macOS, Linux, or WSL2 with Python 3.11+, OpenSSH `ssh`, and `rsync` (zero third-party Python packages; native Windows local client is not yet supported).
- **Remote**: Linux or WSL2 with Python 3.8+, `tmux`, `bash`, `flock`, and `rsync` (`nvidia-smi` for GPU hosts).

## Documentation

- [CLI Usage, Workflows & Config Reference](docs/usage.md)
- [Architecture & Security Guarantees](docs/architecture.md)
- [Agent Skill (`SKILL.md`, 2.4 KB)](skills/remote-run/SKILL.md)
- [Config Examples](examples/remote-run.global.example.toml)
- [Upgrading from v2? v3 Migration Guide](docs/v3-migration.md)
- [Contributing](CONTRIBUTING.md)

## License

[MIT](LICENSE)
