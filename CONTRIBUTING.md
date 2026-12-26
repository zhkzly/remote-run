# Contributing to `remote-run`

Thanks for your interest in contributing to `remote-run`!

## Core Engineering Principles

- **Zero third-party runtime dependencies**: Local CLI runs on Python 3.11+ standard library only; the bundled remote worker runs on Python 3.8+ standard library only (`python3 -I -B`).
- **Zero remote installation / zero daemon**: Do not require installing packages or running persistent daemons on remote hosts.
- **Security first**: Preserve strict secret exclusion (`.env*`, credentials, `.remote-run.local.toml`), `O_NOFOLLOW` path/symlink checks, loopback-only tunnels, and hardened non-interactive SSH flags.
- **Keep CLI, docs, and `SKILL.md` in sync**: Any CLI flag, exit code, or behavior change must update `docs/usage.md`, `docs/architecture.md` (when applicable), and `skills/remote-run/SKILL.md` (strictly `<= 2,560 B`).
- **No personal identifiers**: Never commit real hostnames, private IPs, usernames, or unrelated project names.

## Local Development & Verification

```bash
git clone https://github.com/zhkzly/remote-run.git
cd remote-run

# Run full test suite (standard + optimized bytecode mode)
python3 -m unittest discover -s tests -v
python3 -O -m unittest discover -s tests -v
```

The test suite verifies:
- CLI end-to-end flows, exit codes (`0/1/2`), JSON envelope contract, and `--queue --priority` ordering
- Remote worker Python 3.8+ AST compatibility and `<= 55,000 B` bundle budget
- `skills/remote-run/SKILL.md` `<= 2,560 B` budget and zero-PII repository scan

## Pull Requests

1. Open an issue first for major design changes so we can align on scope and constraints (`CONSTRAINTS.md`).
2. Keep PRs focused with regression tests for bug fixes and new behavior.
3. Confirm both `unittest` runs pass cleanly before submitting.
