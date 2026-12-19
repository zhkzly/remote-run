# remote-run — Mainline

**Plan Epoch**: `v1`
**Constraint Anchor**: `CONSTRAINTS.md`
**Active**: `None — v1 roadmap complete; awaiting post-S5 product & config-refactor Swarm decision`
**Active Detour**: *(none)*

### Roadmap
*(v1 roadmap complete — all S0–S5 stages committed locally. Next epoch pending post-S5 product & config-refactor Swarm review.)*

### Inbox (Unscheduled / Parked Ideas)
- `2026-12-17 | Native Windows local client support (non-WSL2 laptop) | none | Park`
- `2026-12-19 | Direct Shell Plane Phase 2 (Windows OpenSSH / PowerShell execution, former S3) | parked after 8-role swarm review: Windows GPU desktops already run WSL2; prioritize Linux/WSL2 reliability, hot-path latency, and Human+Agent dual-mode usability first | Park`

### Completed (Folded — 1 Line per Stage)
- `[x] S0: v2 architecture convergence, pool/cache/timeout hardening, sync digests, and 8 production friction fixes (2026-12-06, 839db10)`
- `[x] S1: Direct Shell Plane Phase 1 — POSIX zero-footprint remote_shell, endpoint-pinned persistent sessions, ssh_mux/shell host policies, capability-tiered probe/doctor, Windows read-only detection, R1 review + audit fixes (2026-12-18, d92b3cb; 104 tests x3 Python 3.14/3.14-O/3.12, 17 MCP tools 15642 B)`
- `[x] S2: Architecture slim-down & module consolidation — deleted transfer/legacy/dead code, extracted core.py, modularized worker/ (70 KiB zlib MetaPathFinder bundle), shell/, and service/ on unified host-health schema, split mega-tests, synced docs, resolved R1 review findings (2026-12-18, 3578522; 123 tests x3 Python 3.14/3.14-O/3.12, 16 MCP tools 11243 B)`
- `[x] S2b: Pure Skill + CLI consolidation — retired stdio MCP server (remote_run_mcp.py / bin/remote-run-mcp / _service_rpc), added bounded remote-run shell --stdin (64 KiB UTF-8), rewrote Skill (7,510 B) & docs CLI-first, amended CONSTRAINTS.md, resolved DeepSeek R1 review (3 Low) (2026-12-19, 57eae8f; 123 tests x3 Python 3.14/3.14-O/3.12)`
- `[x] S2c: Test suite slim-down & speedup — consolidated fixtures & grab-bag tests across tests/ (7,132 -> 3,969L, -44.4%), /bin/sh fake_ssh & tighter probe overflow (67.05s -> 51.15s), scrubbed stale naming, resolved DeepSeek max R1 audit (7 Medium + 8 Low), zero prod drift (2026-12-19, a6d2236; 59 tests x3 Python 3.14/3.14-O/3.12)`
- `[x] S3: Reliability, security, performance & structural hardening — fixed H1-H7 + M1-M11 + host_ops root_resolved, lossless hot-path speedups (probe 152.8->36.2ms / 111->16 forks, CLI --version 83.0->55.6ms, bundle disk cache 5.3->0.18ms, 7->1 git, single-pass sync/push hash; intentionally kept rsync verify rather than lossy manifest-only skip), removed _pkg()/_ssh_stream()/dead shims, capped result arrays, lowered remote worker to Python 3.8+ (live 3.10.20 smoke OK), resolved DeepSeek max R1 audit (6 Medium + actionable Low; doc sync deferred to S5) (2026-12-20, 35556a6; 63 tests x3 Python 3.14/3.14-O/3.12 zero warnings)`
- `[x] S4: Human+Agent 9-verb Dual-Mode CLI — amended CONSTRAINTS.md, consolidated 16->9 verbs (run/ps/logs/cancel/ssh/tunnel/push/pull/host/bind), added render.py TTY tables/cards + universal --json/REMOTE_RUN_FORMAT=json + unified JSON error envelope, Day-0 zero-config ~/.ssh/config passthrough, interactive workspace ssh, loopback tunnel, repo-aware ps & shorthands (id|prefix|label|last), single-connection streaming logs -f, retired worker exec --session/init/--pretty/--until-done, deduplicated probe/doctor JSON (-48%), resolved DeepSeek max R1 audit (3 High + 6 Medium + 10 Low) (2026-12-20, 38dd106; 65 tests x3 Python 3.14/3.14-O/3.12 zero warnings + 3.10.20 bundle + Py3.8 AST + live desktop smoke)`
- `[x] S5: Packaging, Skill & README overhaul — slimmed SKILL.md to 4,718 B cheat-sheet + mandatory --json rule, added Tier 0 Day-0 fast path in onboarding.md, synced schema-and-setup.md / docs/usage.md / new docs/architecture.md (Py3.8+ worker, flat probe/doctor JSON, __rr_*, managed dirs), rewrote README.md & README.zh-CN.md with comparison table & Tier 0->3 Quickstart, bundled skills/ into wheel via pyproject.toml package-dir + explicit remote-run skill path|install + validated .claude-plugin/plugin.json, isolated HOME/XDG_STATE_HOME in test harness (2026-12-20; 65 tests x3 Python 3.14/3.14-O/3.12 zero warnings + isolated wheel install + NO-04 clean)`

### Superseded / Cancelled (Lessons & Reasons Only)
- `2026-12-05: Automatic placement engine (placement.py / exec --auto); reason: opaque scheduling heuristics caused drift and bloat; avoid: keep read-only fleet observation and explicit host selection separate.`
- `2026-12-07: Integrating multi-tenant Slurm cluster scheduling into remote-run; reason: conflicts with batch queue immutability, login-node constraints, and 2FA; avoid: keep Slurm as a separate lightweight workflow.`
- `2026-12-18: Cross-host binary relay (transfer / remote_transfer); reason: ~1,000L prod + ~700L test bespoke framing protocol for a rare workflow; avoid: compose pull + push or direct rsync / remote_shell instead.`
- `2026-12-19: Stdio MCP server (remote_run_mcp.py / bin/remote-run-mcp / _service_rpc); reason: ~1,060L prod duplication, eager-client schema overhead (~11.2 KB), and cached tool-list drift while CLI structured JSON + Skill already covers 100% of coding-agent workflows with zero idle context cost; avoid: maintaining a parallel JSON-RPC tool surface over a bash-capable CLI.`
