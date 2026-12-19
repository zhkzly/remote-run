# Agent-Led Onboarding Playbook (`remote-run` v2)

Use this playbook when using a machine for the first time (**Day-0**), adding a **saved compute host**, onboarding a **new project**, or adding a **second isolated host** to an existing project. Pass `--json` (or `REMOTE_RUN_FORMAT=json`) on all agent CLI calls.

**Division of Responsibility**
- **Human owns SSH & secrets**: `~/.ssh/config`, keys/`ssh-agent`, raw tokens/passwords, and final Git commits of `.remote-run.toml`. Never edit `~/.ssh/config` or pass raw secrets/tokens into `remote-run host add` / `remote-run bind` (CLI args are logged in shell history and transcripts).
  - **First-time SSH host key**: Because `remote-run` enforces `BatchMode=yes` and `StrictHostKeyChecking=yes`, ask the user to verify `ssh -o BatchMode=yes <target> true` works (or run `ssh <target> true` once interactively to record its host key in `~/.ssh/known_hosts`).
  - **2FA/HPC hosts**: `BatchMode=yes` cannot answer interactive prompts. Propose `ssh_mux = "config"` in the host entry and ask the user to pre-establish their own ControlMaster (e.g. `ssh -M -S ~/.ssh/cm-<host> -fN <target>`) plus matching `ControlPath` in `~/.ssh/config`; `remote-run` then omits its own `ControlMaster`/`ControlPath` flags and never runs `ssh -O exit` against user-owned sockets.
- **Agent owns read-only discovery, proposal, apply (after approval), and verification**.
- **Hard Approval Gate (Cross-Harness)**: Do NOT rely on client tool-permission popups. Always present a compact **Approval Card** and **STOP for explicit user sign-off** ("OK / 可以") before mutating `hosts.toml`, `bindings/*.toml`, `.remote-run.toml`, or installing large remote environments.

---

## Tier 0: Day-0 Zero-Config Fast Path (No `hosts.toml` Mutation)

When the user just wants to run a quick command or test on an SSH host without saving config:
- Any `~/.ssh/config` alias or `user@host` works directly via `--host <target>` (never creates or edits `hosts.toml`):
  - `remote-run ssh <target> --json -- uname -a`
  - `remote-run run --host <target> --no-project --no-sync --json -- nvidia-smi`
  - `remote-run run --host <target> --repo <abs_path> --json -- pytest -q`
- Day-0 ephemeral hosts have no declared GPU lock catalog; if the user requests `--gpus`, follow Journey A (`host add <target> --probe`) to save the host first.

---

## Journey A: Onboarding a Saved Host (`hosts.toml`)

1. **Detect state & SSH prerequisite**: Run `remote-run host ls --json` first (do NOT run `remote-run bind --json` before `hosts.toml` exists). If `configured: false` or the target host is missing, ask only for the SSH alias/target (and confirm `ssh <target> true` succeeded once if brand-new).
2. **Read-only probe**: Run `remote-run host probe <ssh-target> --json` (optionally `--port` / `--root` / `--path`).
   - Inspect flat top-level fields (`platform`, `os_family`, `tools`, `worker_ok`, `shell_ready`, `managed_ready`, `missing_managed_tools`, `python_version`, `resources`, `root_state`, `root_validation`, `complete`/`truncated`, `notes`, `gpus`, `system`, `filesystems`). Managed `remote-run run` requires `bash`, `tmux`, `rsync`, and **Python >= 3.8** on the remote host (local CLI requires Python >= 3.11); a bare POSIX host with only `/bin/sh` yields `shell_ready: true` / `managed_ready: false` and can still be added for direct `remote-run ssh`. Platform `windows` (including Git Bash/MSYS/CYGWIN refused before user code) is read-only detected with `default_shell_hint` (`cmd|powershell|pwsh|gitbash|unknown`) and `available_shells`; `host add --probe` refuses Windows with a Phase-2 message. Probes/doctors are strictly read-only locally (`control_mode="reuse"`, never create the SSH cache dir) and fail truncated output with `probe_output_truncated`.
   - Inspect `system` (`user`, `os`, `is_wsl2`, `cpu_count`, `ram_gib`), `filesystems` (prefer a large non-DrvFs disk like `/data` over a small `/`, avoid WSL2 `/mnt/*` for workspaces), `gpus` (model + VRAM), and `wsl_nvidia_smi_hint` (include `/usr/lib/wsl/lib` in host `path` if set).
   - **Shared / borrowed host or shared account**: Always propose a dedicated `root` subdirectory (e.g. `~/<alias>-remote-run-v2` or `/data/<alias>/remote-run-v2`) and dedicated cache dirs (`CARGO_HOME`, `PIP_CACHE_DIR`, `UV_CACHE_DIR`), and mark the host as shared in `--note`.
   - **Validate non-default `root` before Approval Card**: Run `remote-run host probe <ssh-target> --root <candidate> --json` and verify `root_state != "invalid"` (`root_error == ""`). Shell-tier results carry `root_validation: "shell_advisory"`; managed worker enrichment carries `root_validation: "worker_authoritative"`. Do not treat `shell_advisory` as worker-authoritative for managed onboarding. On shell-only fallback hosts, `shared:`/`workspace:` doctor checks report `managed_workspace_unavailable`.
   - **Layer 1 vs Layer 3 hygiene**: Keep non-secret machine-wide caches and defaults in Layer 1 `[hosts.<H>.env]`; keep `host.note` strictly for hardware specs & host-wide limits; do not repeat hardware specs in Layer 3 `binding.note`.
3. **Present Host Approval Card and STOP**:
   ```text
   Host Probe: <target> (<os>, WSL2=<yes/no>, <cpu> CPU, <ram> GiB RAM, <gpus or CPU-only>)
   Tools: bash/tmux/rsync/python <ver> | Disks: / (<free> GiB), /data (<free> GiB)

   Proposed hosts.toml entry (reply OK or tweak):
   - alias: <name>  (default_host: keep <current> / set as default)
   - ssh: <target>  (port: <port or default>)
   - ssh_mux: managed | config | off   # config = honor ~/.ssh/config for 2FA/HPC
   - shell: auto | bash | sh          # Direct Shell Plane policy
   - root: <chosen root path>
   - gpus: <indices or CPU-only>
   - path: <[...] if needed, e.g. ~/.local/bin or /usr/lib/wsl/lib>
   - env: <machine-wide caches, e.g. CARGO_HOME=/data/cargo_home, UV_CACHE_DIR=/data/uv_cache>
   - note: "<hardware specs & host-wide limits only>"
   ```
4. **Apply & Verify (only after sign-off)**:
   - Run `remote-run host add <target> --probe --name <alias> --json ...` (auto-saves detected root/GPUs/note) or `remote-run host add <alias> --ssh <target> --json ...` (atomic create/merge-update; preserves existing `ssh_mux`/`shell`).
   - Run `remote-run host doctor --host <alias> --no-project --json` to confirm `status: "ready"` (or `"shell_ready"` for shell-only POSIX hosts).

---

## Journey B: Onboarding a Project (or Adding a Second Isolated Host)

1. **Read-only discovery**:
   - Inspect local repo: `git status`, `.gitignore`, dependency manifests (`pyproject.toml`, `Cargo.toml`, `package.json`, `CMakeLists.txt`, etc.), existing `.remote-run.toml`, and large gitignored data dirs.
   - Run `remote-run host ls --json` and `remote-run bind --repo <abs_path> --json` (read-only merged config inspect; note existing `bound_hosts`).
   - Check known remote toolchains/paths read-only via `remote-run host doctor --repo <abs_path> --host <H> --check-cmd ... --check-path ... --json`. Use `remote-run ssh --host <H> --stdin --json` for open-ended read-only host inspection (zero remote files).
   - Run `remote-run run --sync-only --dry-run --repo <abs_path> --host <H> --json` to preview upload size against the `256 MiB` untracked budget.
2. **Separate Layer 2 vs Layer 3 cleanly**:
   - **Layer 2 (`<repo>/.remote-run.toml`, optional, committable, machine-agnostic)**: `project`, workspace-relative `path`, `[workspace].shared`, `[sync].preserve`/`exclude`/`max_untracked_mib`, `[pull].max_file_mib`/`exclude`. Omit if defaults suffice.
   - **Layer 3 (Private XDG binding, per-host slot)**: Default `--scope repo` (inherited by all Git worktrees) or `--scope checkout` (single worktree + optional `--workspace` pin). Supports `--venv /abs/remote/venv` (must be an absolute path starting with `/`; prepends `<venv>/bin` to `PATH` and sets `VIRTUAL_ENV`), `--gpus`, `--path`/`--add-path`, non-secret `--env KEY=VAL`, and a project-only `--note` (never repeat host hardware specs). Show `<repo-name> @ <host>` in proposals (never 64-char binding SHA filenames).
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
      - venv / path: </abs/remote/venv or extra PATH dirs>
      - env (non-secret project vars): <KEY=VALUE list>
      - note: "<project prebuilt env + key project data/cache paths + project role>"

   3) Optional one-time remote bootstrap (if no venv exists yet): <exact command or none>
   ```
4. **Apply & Verify (only after sign-off)**:
   - Write `.remote-run.toml` if approved (never auto-commit to Git).
   - If an approved bootstrap creates a new remote venv/toolchain directory, run `remote-run run --sync-only` + that bootstrap **before** binding `--venv` / `--path` (because `remote-run run` rejects missing absolute `PATH` entries).
   - Run `remote-run bind <host> --repo <abs_path> --json ...` (default `--scope repo`; use `--add-path`/`--remove-path` instead of overwriting `--path` accidentally; remove a slot with `remote-run bind <host> --rm --repo <abs_path> --json`).
   - Verify with `remote-run bind --repo <abs_path> --host <H> --json` and `remote-run host doctor --repo <abs_path> --host <H> --check-cmd ... --check-path ... --json`.
