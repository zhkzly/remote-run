# Migrating from v2 to v3

v3.0.0 is a clean-break simplification designed around everyday human ergonomics and smaller agent context overhead.

## What Changed

| Area | v2 | v3 |
| :--- | :--- | :--- |
| Global config | `~/.config/remote-run/hosts.toml` + `bindings/*.toml` | `~/.config/remote-run.toml` |
| Project config | `.remote-run.toml` + `~/.config/.../bindings/<sha>.toml` | `.remote-run.toml` + gitignored `.remote-run.local.toml` |
| Setup | Manual TOML editing + `remote-run bind` + `host probe` | `remote-run init` (interactive or scripted) |
| Remote state root | `~/.local/share/remote-run-v2` | `~/.local/share/remote-run-v3` (clean isolation) |
| Diagnostics | Separate `host probe` + `doctor` + `host list` | Unified `remote-run status [-a] [-w]` |
| GPU selection | Explicit `--gpus 0` only, queues by default | `--gpu auto[:N]`, fails fast when busy (`--queue` opt-in) |
| Interactive shell | Managed PTY wrapper (`shell/` package) | Native OpenSSH `remote-run ssh` + `remote-run tunnel` |
| File pull | Run-only `.remote-run-pulls/` + 10 MiB artifact cap | Workspace-native `pull <path>`, `shared:<path>`, `--run`; no silent cap |
| Output mode | Explicit `--json` everywhere | Auto-JSON when stdout is non-TTY + human TTY tables |

## Migrating Your Configuration

1. Run `remote-run init` to generate `~/.config/remote-run.toml` from your existing `~/.ssh/config` aliases (or write `~/.config/remote-run.toml` using `examples/remote-run.global.example.toml`).
2. Remove `schema_version`, `[hosts.*.gpu]`, `locks_dir`, and `shell` keys if copying host definitions by hand — in v3, use flat `gpus = [0, 1]` (or omit `gpus` to auto-discover all host GPUs).
3. Inside each project repo, move machine-local overrides from old `bindings/*.toml` into `.remote-run.local.toml` (and add it to `.git/info/exclude`), or simply run `remote-run init --host <alias> --venv .venv` (which updates `.git/info/exclude` automatically).
4. Note the updated subcommands: `remote-run ps`, `remote-run clean`, `remote-run run -- ...` (singular `--gpu`), and native `remote-run ssh` / `remote-run tunnel`.

## Quick Upgrade

```bash
# Installed via uv
uv tool upgrade remote-run

# Or source symlink install
git -C /path/to/remote-run pull --ff-only

# Refresh host/project config and agent skill
remote-run init
remote-run skill install
```
