# `remote-run` Architecture

`remote-run` keeps your editor, AI coding agents, Git history, and SSH credentials on your laptop while executing transparently across remote Linux/WSL2 hosts over OpenSSH with **zero remote installation** and **zero third-party runtime dependencies** (local CLI: Python 3.11+ stdlib; remote worker bundle: Python 3.8+ stdlib).

## Module Layout

- **Dual-Mode CLI & Terminal Renderer ([remote_run.py](../remote_run.py), [render.py](../remote_run_local/render.py))**:
  - 9 operational verbs (`run`, `ps`, `logs`, `cancel`, `ssh`, `tunnel`, `push`, `pull`, `host`/`bind`) plus explicit `skill path|install`.
  - Human-friendly tables, status cards, and live single-connection log streaming on TTY by default (`NO_COLOR`/`TERM=dumb` respected); universal `--json` or `REMOTE_RUN_FORMAT=json` across every command with a unified `{"status":"invalid_request"|"error","error":"..."}` error envelope on exit `1` and exit `2` strictly for remote semantic failures.
  - Typed orchestration layer lives in [remote_run_local/service/](../remote_run_local/service/) (`host_ops.py`, `doctor.py`, `exec_ops.py`, `run_ops.py`, `skill_ops.py`, `state.py`).
- **Shared Core ([remote_run_local/core.py](../remote_run_local/core.py))**:
  - Single stdlib-only primitives module shared by local services and the in-memory remote worker (validated path/JSON/receipt helpers, private atomic writes, locks, process identity, env parsing, streaming markers, and reply framing).
- **1. Transport & Cache ([transport.py](../remote_run_local/transport.py))**:
  - OpenSSH ControlMaster mux (`ssh_mux = "managed" | "config" | "off"`) with stale-socket eviction (`-O check` + `ssh -G` socket cleanup; read-only calls use `control_mode="reuse"` and never create cache dirs or masters).
  - Content-hashed remote worker cache (`<root>/cache/worker-<sha256[:16]>.py`, never written by read-only calls), workspace leases, single-connection `ssh_call_stream` (for `logs -f` / `run -f`), interactive PTY `build_interactive_ssh_argv`, loopback-only `build_tunnel_ssh_argv`, and bounded head+tail `ssh_run_stream`.
- **2. Space, Sync & Data ([transfer.py](../remote_run_local/transfer.py))**:
  - Strict 4-level remote isolation, single-manifest `rsync` (`sync_manifest_sha256` snapshot hash) with ghost cleanup, controlled `push`, and atomic `pull` (`renameat2` / `shared:<rel>`).
- **3. Direct Shell Plane ([remote_run_local/shell/](../remote_run_local/shell/))**:
  - Host-scoped `remote-run ssh [HOST] (-c STR | --stdin | -- CMD)` with zero remote files, zero worker/tmux/remote Python, bounded 64 KiB UTF-8 commands, local persistent `cwd`/`env`/`umask` sessions (`<config_id>/<host>/<session>.json`, endpoint-pinned `ssh|port`, `0700`/`0600`), `__rr_*` reserved variable filtering, managed-root advisory guard, and capability-tiered POSIX/Windows read-only detection.
- **4. Worker Execution & Observability ([remote_run_local/worker/](../remote_run_local/worker/))**:
  - Pure `PATH` + literal `env` (`$REMOTE_RUN_WORKSPACE`, `$REMOTE_RUN_ARTIFACTS`, `$REMOTE_RUN_SHARED`), `tmux` detachment, `--timeout` PGID reclaim, `--if-busy fail|queue` + UUID-ordered `flock`, dynamic Linux `oom_score_adj=500` on CPU jobs while a GPU lock is actively held, FD-pinned single-connection `stream_log`, and strictly read-only `doctor` (`--all`, `--check-cmd`, `--check-path`).
  - Bundled dynamically in memory via a stdlib `MetaPathFinder` with deterministic `zlib` compression (~70 KiB wire payload, Python 3.8+ compatible, zero generated build files in the repo).
- **5. Config & Bindings ([config.py](../remote_run_local/config.py))**:
  - Day-0 zero-config `~/.ssh/config` passthrough (`ephemeral_host_entry`, never writes `hosts.toml`) plus optional `schema_version = 2` 3-layer separation (`hosts.toml`, optional `.remote-run.toml`, private per-host XDG `bindings/` with `host_endpoint` pinning).

## Remote 4-Level Hierarchy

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
├── workspace-locks/                            # Per-workspace lease/sync locks
├── pull-stages/                                # Temporary staging dirs for atomic pull
└── retired-runs/                               # Safe staging for pruned runs
```

See [usage.md](usage.md) for the complete CLI, schema, exit-code, and multi-host consistency reference.
