# Architecture & Security Boundaries (v3)

`remote-run` keeps local files, Git repositories, and secrets strictly on the user workstation while shipping an inline, dependency-free Python 3.8+ worker bundle per RPC over OpenSSH.

## Execution Flow

```mermaid
sequenceDiagram
    participant CLI as Local CLI
    participant SSH as Remote Worker (python3 -I -B)
    participant RS as rsync
    participant TMUX as tmux + flock GPU lock

    CLI->>SSH: Send RPC + ephemeral Py3.8+ bundle (stdin)
    SSH-->>CLI: Workspace prep, repo fingerprint & rsync info
    CLI->>RS: Manifest incremental sync (excludes secrets)
    CLI->>SSH: Submit job under submit.lock (--gpu auto[:N])
    SSH->>TMUX: Launch detached job & acquire sorted GPU flock
    CLI->>SSH: logs -f / wait / pull outputs (O_NOFOLLOW)
    SSH-->>CLI: Stream logs, status JSON envelope, or files
```

## Package Layout

```text
remote_run.py                 # Pre-'--' CLI splitter, auto-JSON envelope, strict 0/1/2 exit
remote_run_local/
├── core.py                   # Py3.8+ shared validation, GPU spec parser, log slice, O_NOFOLLOW/PGID
├── config.py                 # Model 1A 2-file TOML loader/writer (`CLI > Project > Host`), slugs
├── transport.py              # OpenSSH ControlMaster mux, passthrough runner, compressed Py3.8+ loader
├── transfer.py               # Git/plain manifest sync, slim rsync push, safe atomic pull
├── render.py                 # Color-respecting human tables & status badges
├── service/
│   ├── state.py              # XDG run-index.jsonl target resolution & transient error classification
│   ├── status_ops.py         # Read-only single/fleet host_status RPC + stale mux eviction
│   ├── init_ops.py           # Interactive & scripted onboarding + redacted config view
│   ├── exec_ops.py           # sync, push, idempotent submit + foreground stream
│   ├── run_ops.py            # ps, logs, cancel, pull, clean, workspace ssh, loopback tunnel
│   └── skill_ops.py          # Single-file SKILL.md locator/installer
└── worker/                   # Bundled in-memory via base85+zlib, executed with `python3 -I -B`
    ├── gpu.py                # nvidia-smi (+ WSL2 /usr/lib/wsl/lib fallback) + flock ownership
    ├── probe.py              # Strictly read-only host_status telemetry (zero root/lock mutation)
    ├── workspace.py          # Repo fingerprint collision guard, shared mounts, push_prepare
    ├── runs.py               # Single live-run scanner, submit.lock atomic GPU assignment, cancel/list
    ├── runtime.py            # Detached tmux runner, sorted GPU flock, venv activation, PGID drain
    ├── pull_prune.py         # O_NOFOLLOW 3-mode pull staging (workspace/shared/run) & ghost-safe prune
    └── control.py            # Protocol v3 RPC & `_worker` dispatcher
```

## Core Security Invariants

1. **Zero Persistent Remote Worker**: The worker bundle runs under `python3 -I -B` directly from stdin JSON for RPCs and inside `<root>/runs/<run_id>/worker.py` (mode `0600`) for detached jobs; no remote disk cache or user site-packages code is loaded.
2. **Hardened OpenSSH Transport**: Non-interactive RPCs enforce `BatchMode=yes`, `ForwardAgent=no`, `ForwardX11=no`, `ClearAllForwardings=yes`, and `StrictHostKeyChecking=yes`; loopback tunnels verify via `ssh -G` that `~/.ssh/config` injects no extra `LocalForward`/`RemoteForward`/`DynamicForward` directives and bind `-L 127.0.0.1:<local>:127.0.0.1:<remote>` with `ExitOnForwardFailure=yes`.
3. **Secret Isolation**: Hard-excluded patterns (`.env`, `.env.local`, `.env.*` except `.env.example`/`.env.sample`/`.env.template`, `.ssh/`, `.gnupg/`, `.aws/`, `.kube/`, `.docker/`, `.netrc`, `.pypirc`, `.npmrc`, `.pki/`, `.remote-run.local.toml`) are omitted from sync and blocked from `push`/`pull`. Secrets passed to `remote-run ssh` via `-e VAR` use an ephemeral mode-`0600` file populated over SSH stdin into an `O_NOFOLLOW`-verified dir, sourced cleanly, and immediately unlinked; for `remote-run run`, `invocation_env` travels over SSH stdin and persists in mode-`0600` `<root>/runs/<run_id>/request.json` until `clean --apply`.
4. **Symlink & Traversal Defense**: Workspace ownership requires matching v3 `schema_version` + `repo_fingerprint` collision protection across human-readable project slugs (`O_NOFOLLOW` + owner/mode fd reads). Sync, pull staging, pull destinations, marker/manifest reads, and log reads (`read_log_slice`, `stream_run_log`, `pull`) use `O_NOFOLLOW` checks and reject world-writable (`st_mode & 0o002`) logs; `state.json`/`request.json` reads check `is_symlink()` before reading.
5. **Process Group & GPU Lock Discipline**: Jobs start in a dedicated session (`start_new_session=True`), catch `SIGTERM`/`SIGHUP`/`SIGINT`, drain lingering descendants using `waitid(P_PID, ..., WNOWAIT)` inside `try/finally` before reaping the leader PID and releasing sorted exclusive GPU locks, and update `state.json` atomically under `launch.lock`.
6. **Concurrency Safety**: Workspace leases serialize `sync` + `submit`, `submit.lock` serializes atomic `--gpu auto` selection, active runs block destructive workspace re-syncs, and `clean --apply` only deletes runs carrying verified v3 `.remote-run-job.json` markers.
