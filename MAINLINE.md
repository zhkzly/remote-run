# remote-run — Mainline

**Plan Epoch**: `v3`
**Constraint Anchor**: `CONSTRAINTS.md`
**Active**: *(v3.0.2 released on main; consistency hardening in progress)*
**Active Detour**: *(none)*

### Roadmap (v3 Clean-Break Complete Refactor)
- `[x]` **v3-P0 — Freeze v2 & Update Anchors**: Tag `v2-final` at `98d0dda`, bump version to `3.0.0`, amend `CONSTRAINTS.md` & `MAINLINE.md`.
- `[x]` **v3-P1 — Core Primitives & Config 1A**: Slim `core.py` (~550–600L, Py3.8+) and rewrite `config.py` (~400–450L) to 2-file Model 1A (`~/.config/remote-run.toml` + `.remote-run[.local].toml`), single `CLI > Project > Host` precedence, human-readable project/workspace slugs, `--gpu auto[:N]`, zero SHA bindings/`host_endpoint`.
- `[x]` **v3-P2 — Delete `shell/`, Slim `transport.py`, `worker/` & `transfer.py`**: Remove 2,638L `shell/` package & `test_shell.py`, unify `transport.py` onto one subprocess engine with thin `ssh` passthrough & remove dual worker caches, upgrade `worker/` (`handle_status`, atomic `--gpu auto`, runtime `venv` expansion, unified `_iter_runs`, 3-mode `pull_stage`), upgrade `transfer.py` (workspace-native pull, live rsync progress, zero 10 MiB silent cap).
- `[x]` **v3-P3 — Thin Services, Unified CLI & Clean Renderer**: Replace `service/` bloat (`doctor.py` -> `status_ops.py`, `host_ops.py` -> `init_ops.py`), interactive/scripted `remote-run init`, unified `status`, `config`, clean `render.py`, pre-`argparse` `"--"` splitter & uniform JSON envelope `{"ok","status","data","next","error"}` in `remote_run.py`.
- `[x]` **v3-P4 — Single-File `<= 2.5 KB` Skill, Concise Docs & Examples**: Collapse `skills/remote-run/` to single `SKILL.md <= 2.5 KB` (delete `references/`), rewrite `README.md`, `README.zh-CN.md`, `docs/usage.md`, `docs/architecture.md`, `docs/v3-migration.md`, and `examples/`.
- `[x]` **v3-P5 — Focused Tests, 3-Python + Live Verification & DeepSeek `max` Audit**: Slim focused test suite, run 3.14 / 3.14`-O` / 3.12 / 3.10 bundle / 3.8 AST / PII / `claude plugin validate` / live `desktop` smoke, run DeepSeek `max` audit, fix findings, and commit v3 locally.

### Completed (Folded — 1 Line per Era / Stage)
- `[x] v2 (S0–S5, tag v2-final @ 98d0dda): Converged 3-layer schema, Direct Shell Plane, Skill+CLI consolidation (retired MCP), reliability/hot-path hardening (probe 36.2ms, Py3.8+ worker), 9-verb Dual-Mode CLI, bundled skill + Claude plugin (2026-12-06..2026-12-20; archived at v2-final prior to v3 clean-break surgery).`

### Superseded / Cancelled (Lessons & Reasons Only)
- `2026-12-05: Automatic cross-host placement engine (placement.py); reason: opaque heuristics caused drift and bloat; avoid: keep fleet status observation and explicit --host selection separate.`
- `2026-12-07: Multi-tenant Slurm cluster scheduling; reason: conflicts with batch queue immutability and 2FA; avoid: keep Slurm external.`
- `2026-12-18: Cross-host binary relay; reason: ~1,000L bespoke framing for a rare workflow; avoid: compose pull/push or direct rsync.`
- `2026-12-19: Stdio MCP server (remote_run_mcp.py); reason: ~1,060L duplication and eager schema bloat; avoid: maintaining JSON-RPC over a bash CLI.`
- `2026-12-20: v2 5-layer/SHA-binding config (`bindings/*.toml`, `host_endpoint`, `bind`) + Direct Shell Plane (`shell/` fake local sessions, duplicate sh probe, speculative Windows detector); reason: ~10.5k LOC of accidental complexity, silent GPU/venv drop on host root edit, broken stale SHA bindings, and split execution UX; avoid: opaque hash config files or parallel non-SSH shell protocols.`
