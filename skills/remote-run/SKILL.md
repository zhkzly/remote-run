---
name: remote-run
description: Offload GPU/CPU jobs to remote Linux/WSL2 hosts over OpenSSH with safe manifest sync, auto/explicit GPU locking, workspace ssh, loopback tunnels, and JSON envelopes.
---

# remote-run (v3)

Zero-remote-install SSH compute offload (`CLI > Project > Host`). Keeps code, Git, and credentials local.

## Configuration (2 Files)

- `~/.config/remote-run.toml` (`default_host`, `[hosts.<name>]`: `ssh`, `port`, `root`, `gpus`, `path`, `env`, `ssh_mux` (`managed|config|off`))
- `<repo>/.remote-run.toml` (team-shared: `project`, relative `path`, `[env]`, `[sync]`)
- `<repo>/.remote-run.local.toml` (gitignored overrides: `host`, `gpus`, `venv`, `workspace`, `path`, `env`, `sync`, `[hosts.<H>]`; linked worktrees inherit main checkout first)

## Commands

- `remote-run init [--host NAME] [--ssh TARGET] [--venv PATH] [-y]`
- `remote-run status [HOST] [-a] [-w]` (`-a` probes all hosts even when repo pins a host)
- `remote-run run [-g auto[:N]|0,1|none] [--queue [--priority low|normal|high|N]] [-d|-f] [--no-sync] [--no-project] [-e KEY[=VAL]] [--shell CMD | -- <cmd...>]` (no stdin pipe; `-g none` isolates `CUDA_VISIBLE_DEVICES=""`, omit from `-e`)
- `remote-run ps [--host H] [-a]`
- `remote-run logs [last|run_id|label] [-f|--wait|--wait-sec N|--tail BYTES]`
- `remote-run cancel [TARGET] [--grace SEC]`
- `remote-run sync [-n]`, `remote-run push <src> [<dest>] [--to-workspace]`
- `remote-run pull [--force] [--exclude PAT] <rel>... | shared:<rel>... | --run [TARGET]`
- `remote-run ssh [HOST] [--timeout SEC] [--path P] [-- <cmd...>]` (forwards non-TTY stdin; batch probes for mux, cwd, path, venv & env), `remote-run tunnel [HOST] <PORT|L:R>...`
- `remote-run config`, `remote-run clean [--days N] [--apply]`, `remote-run host ls|rm <H>`

## Automation Rules

- Non-TTY stdout, `--json`, or `REMOTE_RUN_FORMAT=json` emits `{"ok":bool,"status":str,"data":{},"next":str,"error":str}` (except raw streams: `logs -f`, `run -f`, `ssh -- <cmd>` unless `--json` or `REMOTE_RUN_FORMAT=json`).
- Exits `0`: `ok`, `ready`, `completed`, `queued`, `running`, `synced`, `pushed`, `pulled`, `pruned`, `dry_run`, `cancelled`, `cancelling`, `installed`, `removed`, `detached`.
- Exits `1`: `busy`, `failed`, `timed_out`, `interrupted`, `unconfirmed`, `degraded`, `unreachable`, nonzero remote `ssh`.
- Exits `2`: usage, validation, config, or transport error. Pass `-e VAR` (never inline secrets) and never edit `~/.ssh/config`.
