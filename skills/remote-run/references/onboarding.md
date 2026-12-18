# Agent-Led Onboarding Playbook (`remote-run` v2)

Use this playbook when adding a **new compute host**, onboarding a **new project**, or adding a **second isolated host** to an existing project.

**Division of Responsibility**
- **Human owns SSH & secrets**: `~/.ssh/config`, keys/`ssh-agent` (plus Codex `SSH_AUTH_SOCK`), raw tokens/passwords, and final Git commits of `.remote-run.toml`. Never edit `~/.ssh/config` or pass raw secrets/tokens into `remote_host_upsert` / `remote_bind` (MCP args are logged in transcripts).
  - **First-time SSH host key**: Because `remote-run` enforces `BatchMode=yes` and `StrictHostKeyChecking=yes`, for any brand-new host ask the user to verify `ssh -o BatchMode=yes <target> true` works (or run `ssh <target> true` once interactively to record its host key in `~/.ssh/known_hosts`).
  - **2FA/HPC hosts**: `BatchMode=yes` cannot answer interactive prompts. Propose `ssh_mux = "config"` in the host entry and ask the user to pre-establish their own ControlMaster (e.g. `ssh -M -S ~/.ssh/cm-<host> -fN <target>`) plus matching `ControlPath` in `~/.ssh/config`; the tool then omits its own `ControlMaster`/`ControlPath` flags and never runs `ssh -O exit` against user-owned sockets.
- **Agent owns read-only discovery, proposal, apply (after approval), and verification**.
- **Hard Approval Gate (Cross-Harness)**: Do NOT rely on client tool-permission popups (harness behavior varies across Claude Code, Codex, and Antigravity). Always present a compact **Approval Card** and **STOP for explicit user sign-off** ("OK / 可以") before mutating `hosts.toml`, `bindings/*.toml`, `.remote-run.toml`, or installing large remote environments.

---

## Journey A: Onboarding a New Host

1. **Detect state & SSH prerequisite**: Call `remote_hosts` first (do NOT call `remote_config` before `hosts.toml` exists). If `configured: false` or the target host is missing, ask the user only for their configured SSH alias/target (and remind them to confirm `ssh <target> true` has succeeded once if it is a brand-new host).
2. **Read-only probe**: Call `remote_host_probe(target=<ssh-target>)` (optionally with `port` / candidate `root`).
   - Inspect the unified host-health `capabilities` object (`platform`, `os_family`, `tools`, `env0`, `worker_ok`, `shell_ready`, `managed_ready`, `missing_managed_tools`, `resources`, `root_state`, `root_validation`, `complete`/`truncated`, `notes`) plus top-level `gpus`, `system`, `filesystems`, and `missing_tools`. Managed `remote_exec` requires `bash`, `tmux`, `rsync`, and Python >=3.11; a bare POSIX host with only `/bin/sh` still yields `shell_ready: true` / `managed_ready: false` and can be added for `remote_shell` (with explicit warnings). If `tmux`/`rsync`/Python are missing and the user has no `sudo`, note that user-local binaries work when added to host `path`, or propose shell-only onboarding. Platform `windows` (including MSYS/MINGW/CYGWIN, which `remote_shell` refuses in its wrapper before running user code) is read-only detected with `default_shell_hint` derived from the actual OpenSSH `DefaultShell`/`%OS%` evidence (`cmd|powershell|pwsh|gitbash|unknown`; installed PowerShell/`pwsh` versions are under `available_shells`, not the default hint); refuse init with the Phase-2 message. Probes/doctors are strictly read-only locally (`control_mode="reuse"`, never create the SSH cache/control dir), and truncated probe output fails with `probe_output_truncated` instead of partial parsing. If the user needs `shell = "bash" | "sh" | "auto"` (default `auto`: bash then `/bin/sh` fallback), include it in the proposal.
   - Inspect `system` (`user`, `os`, `is_wsl2`, `cpu_count`, `ram_gib`), `filesystems` (prefer a large non-DrvFs disk like `/data` over a small `/`, avoid WSL2 `/mnt/*` for workspaces), `gpus` (model + VRAM), and `wsl_nvidia_smi_hint` (if set on WSL2, include `/usr/lib/wsl/lib` in host `path`). Default `root` (`~/.local/share/remote-run-v2`) follows XDG so `$HOME` stays tidy; if the user prefers a visible directory or dedicated big disk, propose e.g. `~/remote-run` or `/data/<user>/remote-run-v2` in the Approval Card.
   - **Shared / borrowed host or shared account**: When connecting to another person's machine or sharing a Linux account, always propose a **dedicated `root` subdirectory** (e.g. `~/<myname>-remote-run-v2` or `/data/<myname>/remote-run-v2`) and dedicated cache dirs (`CARGO_HOME`, `PIP_CACHE_DIR`, `UV_CACHE_DIR`, etc.) so you never mix into or overwrite another user's files, and mark the host as shared in `note` (e.g. `"shared host, check doctor resources before runs"`).
   - **Validate non-default `root` before Approval Card**: Whenever proposing a non-default `root` (e.g. under `/data`), call `remote_host_probe(target=<ssh-target>, root=<candidate>)` first and verify `root_state != "invalid"` (`root_error == ""`). Shell-tier probe results are advisory and explicitly carry `root_validation: "shell_advisory"` (they check unsafe `/`/`$HOME`/ancestor roots, symlinks in the root path or marker, marker regular/user-owned/schema, non-empty unmanaged dirs, and writable nearest existing ancestor when pending); managed worker enrichment carries `root_validation: "worker_authoritative"` with the full worker validation (non-writable parents, multi-user writable ancestors, another user's parent directory, marker mode/nlink/schema). Do not treat `shell_advisory` as worker-authoritative for managed onboarding; if rejected, use `realpath` for symlinks, fall back to a subdirectory under `$HOME`, or ask the host owner to `mkdir` + `chown` + `chmod 700` a dedicated directory. On shell-only fallback hosts, `shared:`/`workspace:` doctor checks report `managed_workspace_unavailable` rather than resolving symlinks outside managed validation.
   - **Layer 1 vs Layer 3 hygiene**: Keep non-secret **machine-wide** caches and runtime defaults in Layer 1 `[hosts.<H>.env]` (e.g. `CARGO_HOME=/data/cargo_home`, `PIP_CACHE_DIR=/data/pip_cache`, `UV_CACHE_DIR=/data/uv_cache`), rather than duplicating them in every project binding. Keep `host.note` strictly for **machine hardware specs and host-wide limits** (CPU, RAM, Swap, GPU VRAM, main disks, shared-host flag), and do **not** repeat CPU/RAM/Swap/GPU hardware specs in Layer 3 `binding.note` (avoids drift when RAM/Swap changes).
3. **Present Host Approval Card and STOP**:
   ```text
   Host Probe: <target> (<os>, WSL2=<yes/no>, <cpu> CPU, <ram> GiB RAM, <gpus or CPU-only>)
   Tools: bash/tmux/rsync ready | Disks: / (<free> GiB), /data (<free> GiB)

   Proposed hosts.toml entry (reply OK or tweak):
   - alias: <name>  (default_host: keep <current> / set as default)
   - ssh: <target>  (port: <port or default>)
   - ssh_mux: managed | config | off   # config = honor ~/.ssh/config for 2FA/HPC
   - shell: auto | bash | sh          # Direct Shell Plane policy
   - root: <chosen root path>
   - gpus: <indices or CPU-only>
   - path: <[...] if needed, e.g. ~/.local/bin or /usr/lib/wsl/lib>
   - env: <machine-wide caches / runtime defaults, e.g. CARGO_HOME=/data/cargo_home, UV_CACHE_DIR=/data/uv_cache>
   - note: "<hardware specs & host-wide limits only, e.g. 24GB RTX 4090, 32 GiB RAM, /data NVMe>"
   ```
4. **Apply & Verify (only after sign-off)**:
   - Call `remote_host_upsert(...)` with the approved settings (preserves existing entries/`ssh_mux`/`shell` and merges safely).
   - Call `remote_doctor(host=<name>)` to confirm `status: "ready"` for managed hosts or `status: "shell_ready"` for shell-only POSIX hosts (or explain `checks_failed`/`windows_detected` and missing paths/tools).

---

## Journey B: Onboarding a New Project (or Adding a Second Isolated Host)

1. **Read-only discovery**:
   - Inspect local repo: `git status`, `.gitignore`, build/dependency manifests (`pyproject.toml`, `Cargo.toml`, `package.json`, `CMakeLists.txt`, etc.), existing `.remote-run.toml`, and large untracked/ignored data directories.
   - Call `remote_hosts` and `remote_config(repo=<abs_path>)` (note `bound_hosts` if already bound to another host).
   - If the target host already exists, verify known remote toolchains/paths strictly read-only via `remote_doctor(repo=<abs_path>, host=<H>, check_cmds=[...], check_paths=[...])` first. Only use a combined ad-hoc `remote_exec(host=<H>, no_sync=true, no_gpu=true, shell=...)` (omit `repo`) for open-ended discovery of unknown paths (note: `remote_exec` creates `<root>/adhoc` and a run record).
   - Run `remote_sync(repo=<abs_path>, host=<H>, dry_run=true)` if helpful to preview tracked/untracked upload size against the `256 MiB` untracked budget.
2. **Separate Layer 2 vs Layer 3 cleanly**:
   - **Layer 2 (`<repo>/.remote-run.toml`, optional, committable, machine-agnostic)**: `project`, workspace-relative `path` (e.g. `.venv/bin`, `build/bin`), `[workspace].shared` (cross-worktree dirs), `[sync].preserve` (remote-owned build/output/venv trees), `[sync].exclude` / `max_untracked_mib`, `[pull].max_file_mib` / `exclude`. Omit `.remote-run.toml` if defaults suffice.
   - **Layer 3 (Private XDG binding, per-host slot)**: `scope="repo"` (inherited by all Git worktrees) or `scope="checkout"` (single worktree + optional `workspace` pin), `host`, `gpus` (or CPU default), host-specific `paths`/`add_paths` (e.g. `/data/envs/proj/bin`), non-secret `env_vars` (e.g. `DATA_ROOT`), and a concise **project-only** `note` summarizing the prebuilt project venv, key project data paths, and project role (since `remote_config` redacts all `env` values). Do **not** repeat host CPU/RAM/Swap/GPU hardware specs in `binding.note` (those belong in Layer 1 `host.note`), keep machine-wide caches/workarounds in Layer 1 `[hosts.<H>.env]` and machine-wide tool bins (`~/.local/bin`) in Layer 1 `hosts.<H>.path`, and place reusable cross-worktree project envs and datasets outside `<host.root>` in tidy subdirectories (e.g. `~/envs/<project>` and `~/data/<project>`, or `/data/<user>/envs/<project>` on big-disk hosts) rather than scattering top-level folders in `$HOME`.
   - Adding a second host to the same repo keeps existing host slots intact and keeps the current `default_host` unless `default: true` is approved. In all user-facing proposals and Approval Cards, refer to the target as `<repo-name> @ <host>` (never print raw 64-char binding SHA filenames).
3. **Present Project Approval Card and STOP**:
   ```text
   Project Onboarding: <repo-name> @ <host> (keeps existing bound hosts: <list or none>)
   Local repo: <language/manifest>, <sync preview>, gitignored data dirs: <list>

   1) .remote-run.toml (optional, committable — create/skip):
      - project = "<id>"
      - [sync] preserve = [...], exclude = [...]
      - [workspace] shared = [...]
      - [pull] max_file_mib = <N>

   2) Private XDG binding for <repo-name> @ <host> (scope=repo, default_host: keep <old> / switch to <host>):
      - gpus: <[0]> or CPU default
      - path: <[project venv/toolchain bin]>
      - env (non-secret project vars): <KEY=VALUE list>
      - note: "<project prebuilt env + key project data/cache paths + project role>"

   3) Optional one-time remote bootstrap (if no venv exists yet): <exact command or none>
   ```
4. **Apply & Verify (only after sign-off)**:
   - Write `.remote-run.toml` if approved (never auto-commit to Git).
   - If an approved one-time bootstrap will **create** a new remote venv/toolchain directory, run `remote_sync` (if needed) + that bootstrap **before** adding the not-yet-existing `<venv>/bin` dir to `remote_bind` paths (because `remote_exec` strictly rejects missing absolute or `~/...` PATH entries).
   - Call `remote_bind(...)` (including the created `<venv>/bin` path once it exists; inspect `remote_config` first when updating an existing slot, pass non-secret `env_vars`, and use `add_paths`/`remove_paths` instead of overwriting `paths` accidentally).
   - Verify with `remote_config(repo=..., host=<H>)` and `remote_doctor(repo=..., host=<H>, check_cmds=[...], check_paths=[...])`.
