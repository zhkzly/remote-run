# Usage & Configuration Reference (v3)

## Precedence Rule

Every setting resolves using one deterministic precedence chain:

`CLI flags > Repo overrides (.remote-run.local.toml > .remote-run.toml) > Global host (~/.config/remote-run.toml)`

Linked Git worktrees automatically inherit the main checkout's `.remote-run.local.toml` before applying worktree-local overrides. Inspect merged redacted configuration at any time:

```bash
remote-run config
```

## Configuration Files

### 1. Global Host Catalog: `~/.config/remote-run.toml`

Optional `ssh` field defaults to the `[hosts.<name>]` key name in `~/.ssh/config`. Optional `gpus` omits allowlist filtering so `--gpu auto` discovers all visible NVIDIA GPUs dynamically (`gpus = []` marks a CPU-only host). Optional `ssh_mux` selects SSH ControlMaster mode: `"managed"` (default; `ControlMaster=auto` + `ControlPersist=60` under `~/.cache/remote-run/ssh/` — raw `ssh` does not share this mux, so prefer `remote-run ssh HOST -- <cmd>`), `"config"` (defer to `~/.ssh/config`), or `"off"`. Legacy v2 `~/.config/remote-run/hosts.toml` and `schema_version` keys are ignored/rejected in v3.

```toml
default_host = "gpu1"

[hosts.gpu1]
ssh = "gpu1"
root = "~/.local/share/remote-run-v3"
gpus = [0, 1]
path = ["~/.local/bin"]
ssh_mux = "managed"

[hosts.gpu1.env]
PYTHONUNBUFFERED = "1"
```

### 2. Project Config: `.remote-run.toml` & `.remote-run.local.toml`

- `.remote-run.toml`: team-shared settings (`project`, relative `path`, `[env]`, `[sync]`). Safe to commit (personal keys like `host`/`gpus`/`venv`/`workspace` are rejected). Under `[sync]`, Git-tracked files inside `preserve` directories are allowed when explicitly excluded via `[sync].exclude` (e.g. `exclude = ["experiments/runs/"]`).
- `.remote-run.local.toml`: developer-local overrides (`host`, `gpus`, `venv`, `workspace`, `path`, `[env]`, `[sync]`, automatically added to `.git/info/exclude` when created via `remote-run init`; manual creation does not edit `.git/info/exclude`). Also supports `[hosts.<name>]` per-host subtables (`gpus`, `venv`, `workspace`, `path`, `[hosts.<name>.env]`).

See [examples/](../examples/).

## Common Workflows

### 1. Detached Multi-GPU Training (`--gpu auto:2`)

```bash
remote-run run -d --gpu auto:2 --label ddp-exp -- torchrun --nproc_per_node=2 train.py
remote-run ps
remote-run logs -f ddp-exp
remote-run pull outputs/best.pt
```

### 2. Unattended Overnight Queue (`--queue --priority`)

Queue multiple experiments onto busy GPUs without a daemon or open laptop connection. Waiters advance automatically inside `tmux` in strict `(-priority, queue_seq)` order without preempting active runs:

```bash
remote-run run -d -g 0 --label sft-base -- python train.py --lr 1e-4
remote-run run -d -g 0 --queue --label sft-ablation -- python train.py --lr 3e-4
remote-run run -d -g 0 --queue --priority high --label eval-urgent -- python eval.py
remote-run ps                     # eval-urgent is queued #1(high), ahead of sft-ablation (#2)
```

### 3. Parallel Git Worktrees (Zero Collision)

Each linked Git worktree automatically inherits the main checkout's `.remote-run.local.toml` and maps to its own isolated remote workspace (`wt-<branch>-<hash>`), while sharing large datasets under `shared/`:

```bash
git worktree add ../exp-ablation feat/ablation
cd ../exp-ablation
remote-run run -d --gpu auto --label ablation -- python train.py --lr 3e-4
```

### 4. Passing Secrets Safely Without Leaving Your Laptop

Export tokens locally and pass `-e VARNAME` without `=VALUE` so values never enter argv, shell history, or TOML files:

```bash
export HF_TOKEN=... WANDB_API_KEY=...
remote-run run -d --gpu auto -e HF_TOKEN -e WANDB_API_KEY -- python train.py
```

### 5. Loopback TensorBoard / Jupyter Forwarding

```bash
remote-run tunnel 6006            # forwards 127.0.0.1:6006 -> remote 127.0.0.1:6006
remote-run tunnel 8889:8888       # custom local:remote loopback port mapping
```

### 6. AI Coding Agent Loop (Claude Code / Codex / OpenCode)

```bash
remote-run skill install          # installs single 2.4 KB SKILL.md
# In non-TTY agent shells, stdout is automatically a strict JSON envelope:
remote-run status --json
remote-run run -d --gpu auto --label eval -- pytest tests/
remote-run logs --wait eval
```

## Commands

| Command | Purpose |
| :--- | :--- |
| `remote-run init [opts]` | Interactive wizard or scripted `--host` / `--venv` setup |
| `remote-run status [HOST] [-a] [-w]` | Read-only host, GPU, VRAM/util, flock, and active run summary (`-a` includes all hosts even inside a pinned repo) |
| `remote-run run [opts] [--queue [--priority ...]] [--shell CMD \| -- <cmd...>]` | Sync + submit detached (`-d`) or foreground (`-f`/default) remote job, with optional deterministic GPU queuing (does not forward local stdin; use `--shell` or a script file for inline snippets) |
| `remote-run ps [--host H] [-a]` | List runs on host (filtered to current repo unless `-a`) |
| `remote-run logs [TARGET] [-f\|--wait\|--tail BYTES]` | Fetch tail (`--tail BYTES`, default `8192` bytes, not lines), block cleanly (`--wait` / `--wait-sec`), or live stream (`-f`) |
| `remote-run cancel [TARGET]` | Graceful `SIGTERM` -> `SIGKILL` cancellation of PGID & lock release |
| `remote-run sync [-n]` | Explicit workspace sync (manifest hash, ghost pruning, active-run guard) |
| `remote-run push <src> [<dest>] [--to-workspace] [--overwrite\|--force]` | Push dataset/weights into `shared/` or workspace via rsync |
| `remote-run pull [--exclude PAT] <rel>... \| shared:<rel>... \| --run [TARGET]` | Atomically pull workspace/shared files or run bundle (`O_NOFOLLOW` safe; `--exclude PAT` skips matching files across all modes, e.g. `--exclude '*.pt'`; `--max-file-mib` skips oversized artifacts under `--run`, errors on explicit file pull) |
| `remote-run ssh [HOST] [--path P] [-- <cmd...>]` | Interactive TTY shell or passthrough command in workspace + `venv` with configured `path` layers (e.g., `~/.local/bin` for `uv`) honored in `venv/bin > path > $PATH` order; forwards non-TTY local stdin (pipes / `<<'PY'` heredocs) (`--timeout SEC`, `0` = unlimited, default `60`, printing a stderr hint on expiry; a single quoted shell string runs in `bash` like OpenSSH, while multi-arg `-- cmd arg1 arg2` runs via `exec`) |
| `remote-run tunnel [HOST] <PORT\|L:R>...` | Foreground `127.0.0.1`-only SSH port forwarding |
| `remote-run config [-g SPEC]` | Inspect effective redacted config and precedence sources |
| `remote-run clean [--days N] [--apply]` | Dry-run or prune terminal runs older than N days |
| `remote-run host ls \| rm <name>` | Inspect or remove entries from `~/.config/remote-run.toml` |
| `remote-run skill path \| install` | Locate or install bundled `SKILL.md` |

## GPU Flags & Busy Semantics

- `--gpu auto` (1 free GPU), `--gpu auto:N` (N free GPUs ordered by free VRAM, lowest utilization, lowest index).
- `--gpu 0,1` (explicit indices) or `--gpu none` (CPU-only, isolates `CUDA_VISIBLE_DEVICES=""`).
- Default on busy GPUs or active sync workspace is **immediate fail** (`status = "busy"`, exit `1`, listing blockers & free GPUs). Pass `--queue` on `run` to wait for exclusive `flock` locks inside `tmux` in strict deterministic `(-priority, queue_seq)` order (FIFO by default; pass `--priority low|normal|high|-100..100` to jump ahead of lower-priority queued jobs without preempting running jobs; dead/cancelled waiters are auto-cleaned).

## Forwarding Local Secrets Safely

Pass `-e VARNAME` without `=VALUE` to forward a local environment variable from `os.environ` over SSH stdin without placing secrets in shell arguments or TOML files. For `remote-run ssh`, values are staged into an ephemeral `0600` file and immediately unlinked; for `remote-run run`, they are stored in mode-`0600` `<root>/runs/<run_id>/request.json` for the lifetime of the run until `clean --apply`.

## Agent / Script Automation Contract

When stdout is not a TTY (or `--json` / `REMOTE_RUN_FORMAT=json` is active), commands (except raw streaming modes `logs -f`, `run -f`, `ssh -- <cmd>` unless `--json` or `REMOTE_RUN_FORMAT=json` is active) emit a single JSON envelope:

```json
{"ok": true, "status": "ready", "data": {}, "next": "", "error": ""}
```

- Exit `0`: `ok`, `ready`, `completed`, `queued`, `running`, `synced`, `pushed`, `pulled`, `pruned`, `dry_run`, `cancelled`, `cancelling`, `installed`, `removed`, `detached`.
- Exit `1`: `busy`, `failed`, `timed_out`, `interrupted`, `unconfirmed`, `degraded`, `unreachable`, or remote command nonzero exit.
- Exit `2`: CLI usage, config validation, missing local path, or unrecovered SSH/transport failure.
