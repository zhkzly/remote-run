---
name: remote-run
description: Offload arbitrary commands, builds, tests, scripts, and GPU training from a local laptop workspace to any configured remote Linux host, sync code safely without ghost files, manage opt-in persistent sessions, and pull results back. Use when the user asks to run, test, build, debug, monitor, train, or configure remote Linux/WSL2 hosts or projects.
---

# remote-run (v2)

Use `remote-run` to keep editing and AI collaboration on the laptop while executing commands cleanly on one or more isolated remote Linux/WSL2 hosts (CPU or multi-GPU, any language, zero remote installation).

## Onboarding & Configuration Gate

- **First-time host setup, new project setup, or adding a second host to a project**: follow [references/onboarding.md](references/onboarding.md) (**Detect → Read-Only Probe → Present Approval Card & Hard STOP → Apply → Verify**).
- **Never mutate `hosts.toml` (`remote_host_upsert`), XDG bindings (`remote_bind` / `remote_unbind`), or `.remote-run.toml` without explicit user sign-off.** Never edit `~/.ssh/config` or pass raw tokens/passwords through MCP parameters.
- If `remote_hosts` returns `configured: false`, run `remote_host_probe` on the user's SSH target and propose a `hosts.toml` entry rather than failing.
- If you create a durable reusable remote venv/environment during a task and the project has no binding for that host yet, propose the exact `remote_bind` update (with `note`, `paths`/`add_paths`, non-secret `env_vars`) for user approval instead of hardcoding paths repeatedly across future sessions.

## Core Execution Workflow

1. **Inspect merged config & choose host** (`remote_config` / `remote_hosts`):
   - Always pass explicit absolute `repo` when calling project-scoped MCP tools.
   - Check `host` (including `host.note`), `bound_hosts` (all isolated hosts configured for this repo with their `gpus`, `note`, `endpoint_ok`), `environment.note`, `environment.path_layers`, `environment.env_keys`, `workspace`, and `resources.gpus`.
   - When multiple hosts exist (a **shared compute pool**, e.g. a high-RAM 12 GB host and a 32 GB GPU host), call `remote_doctor(repo=<abs_path>, all_hosts=true)` before heavy runs to compare live idle GPUs, VRAM, RAM, and CPU across every machine in one call. Match workloads to hosts rather than piling everything onto the largest GPU (route lighter GPU jobs, high-RAM/CPU jobs, or overflow runs to idle secondary hosts; split independent ablations across idle hosts when helpful, remembering isolated hosts do **not** share workspaces, datasets, or checkpoints).
   - **Important**: If `environment.note` or `path_layers` shows a prebuilt toolchain/environment on the chosen host, invoke its executables directly (e.g. `["python", "-u", ...]`, `["cargo", "test"]`, `["pytest", "-q"]`) instead of running package-manager wrappers that download duplicate multi-GB environments into the remote workspace.
2. **Verify readiness & live resources** (`remote_doctor` / `remote-run doctor [--all] --repo <abs_path> --check-cmd ...`):
   - Strictly read-only. Returns compact `path_layers` (configured/failing layers only), command checks, `resources` (`cpu_count`, `loadavg`, `ram_available_gib`, `root_disk_free_gib`, `active_runs`), and GPU telemetry (`memory_used_mib`/`memory_free_mib`/`utilization_gpu_pct`/`locked_by_runs`, WSL2 `[N/A]`-safe). Pass `all_hosts=true` (`--all`) to compare all configured hosts concurrently in ~1 summary table.
   - Call `remote_doctor` selectively (not before every routine run): on first use of a host in a session, before sizing parallel batches or worker threads, on shared/multi-user hosts before claiming GPUs (since GPU locks coordinate only your own `remote-run` jobs), or when debugging. Always respect any concurrency/VRAM caps set by the user or `host.note`.
   - For framework-specific probes (e.g. `torch.cuda.is_available()` or `nvcc --version`), run an explicit `remote_exec` with `no_sync: true` (pass `repo` only if already synced, or omit `repo` for host-only probes).
3. **Execute remotely** (`remote_exec` / `remote-run exec`):
   - Provide **exactly one** of `argv` (array of strings, e.g. `["cargo", "test"]`) OR `shell` (explicit bash string, e.g. `"cmake --build build && ctest"`). Never pass both, and never pass a boolean for `shell`.
   - For ad-hoc host commands without a local project: in CLI pass `--no-project --no-sync`; in MCP `remote_exec` simply **omit `repo`** and pass `no_sync: true` (MCP has no `no_project` parameter). Omit `remote_dir` to run in `<root>/adhoc` and pass absolute paths to your command; to inspect a synced workspace subpath, pass `repo` + `no_sync: true`.
   - Prefer `argv` for simple commands; use `shell` only for pipes, redirections, `&&`, or `cd` in a persistent `session`.
   - Prefer MCP `remote_exec` (`argv` or `shell`) over CLI bash quoting to avoid nested shell escaping errors; when inspecting large remote-only data (e.g. `.npz`/`.parquet`), batch checks into a **single** `remote_exec` script rather than firing multiple micro-calls.
   - On GPU hosts, CPU execution is the default unless `gpus` is bound or passed explicitly (`gpus: [0]` / `--gpus 0,1`). **Always** pass `no_gpu: true` (`--no-gpu`) for pure CPU data prep, checks, or probes on GPU-bound projects so they run immediately in parallel without queueing behind GPU locks.
   - **Execution ladder (`P=1` → bounded in-job `P` → isolated `workspace`/worktree)**: default to single/serial (`P=1`); for batches sharing one repo snapshot — **same script (different recipes/folds/members) OR multiple scripts** — when `remote_doctor` shows VRAM/CPU headroom, run **one** `remote_exec` with explicit cap `P` (respecting user/`host.note` limits, tightened per-process `num_workers`/`OMP_NUM_THREADS`, isolated outputs under `$REMOTE_RUN_ARTIFACTS/<exp>/`). Because `sync` blocks overwriting a workspace with an active run, when another job is already running in this worktree, pass `no_sync: true` (`--no-sync`) if code is unchanged, or isolate modified/new code with `--workspace <name>` (`workspace`) or a separate git worktree (keeps project `shared/`).
   - Use `wait` (default `15`s). Long jobs detach cleanly in remote `tmux` and return `detached: true` with `run_id`, `host`, and `next_action`.
   - If `status == "queued"` and `waiting_for_lock == true`, check `blocked_by_runs`; if the job does not strictly require this host's VRAM or local checkpoints and `next_action` lists other bound hosts, inspect `remote_doctor(repo=..., all_hosts=true)` and consider cancelling (`remote_cancel`) and re-submitting to an idle bound host instead of sitting in the queue.
4. **Monitor & pull** (`remote_status`, `remote_cancel`, `remote_pull`):
   - Always pass the exact `host` from the submission receipt to `remote_status`, `remote_cancel`, and `remote_pull`.
   - For MCP `remote_status`, use backoff between polls and pass `offset` (from previous `log.next_offset`) rather than repeatedly polling `wait=0` with no offset; keep `wait` short (e.g. `30–90`s) over MCP to stay within client call timeouts. For long multi-hour background waits via CLI, use `remote-run status <run_id> --host <H> --until-done` (chunked wait + transient SSH retry, prints final JSON only) instead of hand-writing bash `while` loops, and avoid piping `remote-run exec ... | tail` (it truncates JSON/`run_id`) — use `--tail-bytes`.
   - After a run finishes, pull small summaries, metrics, and JSON/text reports back **once** via `remote_pull` (`$REMOTE_RUN_ARTIFACTS` or `paths` / `--path`) and run iterative analysis locally — **do not** launch repeated `remote_exec` jobs just to read small remote JSON/text files.
   - Write small summaries/reports to `$REMOTE_RUN_ARTIFACTS` (or workspace-relative paths) instead of hardcoding internal `projects/<id>/shared` paths, so `remote_pull` fetches them atomically without raw `scp`. Pull writes atomically into a new destination directory (`artifacts` / `--artifact REL` bypasses size/exclude filters for a specific artifact; `paths` / `--path REL` lands under `<destination>/workspace/<REL>`, reported in `workdir_destination`). For large multi-hundred-MiB directories, prefer CLI `remote-run pull` (not MCP `remote_pull`) to avoid MCP client 180s tool timeouts.
   - Note: after upgrading `remote-run`, restart long-lived MCP client sessions so the updated `remote-run-mcp` schema is loaded.

## References

- [references/onboarding.md](references/onboarding.md) — Agent-led host & project onboarding protocol and Approval Cards.
- [references/schema-and-setup.md](references/schema-and-setup.md) — Exact v2 3-layer schema (`hosts.toml`, `.remote-run.toml`, per-host XDG `bindings/`), Codex `SSH_AUTH_SOCK` setup, and v1→v2 migration map.
