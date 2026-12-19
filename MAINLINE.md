# remote-run — Mainline

**Plan Epoch**: `v1`  
**Constraint Anchor**: `CONSTRAINTS.md`  
**Active**: `Idle` (next: `S3`)  
**Active Detour**: *(none)*

### Roadmap
- `[ ]` **S3 — Direct Shell Plane Phase 2 (Windows OpenSSH / PowerShell Execution)**:
  Implement per-`DefaultShell` constant bootstrap + UTF-8 stdin-JSON PowerShell
  adapter reusing the refactored `shell/windows.py` and Phase 1 substrate. Exit
  check: verified end-to-end on a real Windows OpenSSH host
  (`cmd`/`powershell`/`pwsh`) plus unit regression suite.

### Inbox (Unscheduled / Parked Ideas)
- `2026-12-17 | Native Windows local client support (non-WSL2 laptop) | none | Park`

### Completed (Folded — 1 Line per Stage)
- `[x] S0: v2 architecture convergence, pool/cache/timeout hardening, sync digests, and 8 production friction fixes (2026-12-06, 839db10)`
- `[x] S1: Direct Shell Plane Phase 1 — POSIX zero-footprint remote_shell, endpoint-pinned persistent sessions, ssh_mux/shell host policies, capability-tiered probe/doctor, Windows read-only detection, R1 review + audit fixes (2026-12-18, d92b3cb; 104 tests x3 Python 3.14/3.14-O/3.12, 17 MCP tools 15642 B)`
- `[x] S2: Architecture slim-down & module consolidation — deleted transfer/legacy/dead code, extracted core.py, modularized worker/ (70 KiB zlib MetaPathFinder bundle), shell/, and service/ on unified host-health schema, split mega-tests, synced docs, resolved R1 review findings (2026-12-18, 3578522; 123 tests x3 Python 3.14/3.14-O/3.12, 16 MCP tools 11243 B)`
- `[x] S2b: Pure Skill + CLI consolidation — retired stdio MCP server (remote_run_mcp.py / bin/remote-run-mcp / _service_rpc), added bounded remote-run shell --stdin (64 KiB UTF-8), rewrote Skill (7,510 B) & docs CLI-first, amended CONSTRAINTS.md, resolved DeepSeek R1 review (3 Low) (2026-12-19, 57eae8f; 123 tests x3 Python 3.14/3.14-O/3.12)`
- `[x] S2c: Test suite slim-down & speedup — consolidated fixtures & grab-bag tests across tests/ (7,132 -> 3,969L, -44.4%), /bin/sh fake_ssh & tighter probe overflow (67.05s -> 51.15s), scrubbed stale naming, resolved DeepSeek max R1 audit (7 Medium + 8 Low), zero prod drift (2026-12-19; 59 tests x3 Python 3.14/3.14-O/3.12)`

### Superseded / Cancelled (Lessons & Reasons Only)
- `2026-12-05: Automatic placement engine (placement.py / exec --auto); reason: opaque scheduling heuristics caused drift and bloat; avoid: keep read-only fleet observation and explicit host selection separate.`
- `2026-12-07: Integrating multi-tenant Slurm cluster scheduling into remote-run; reason: conflicts with batch queue immutability, login-node constraints, and 2FA; avoid: keep Slurm as a separate lightweight workflow.`
- `2026-12-18: Cross-host binary relay (transfer / remote_transfer); reason: ~1,000L prod + ~700L test bespoke framing protocol for a rare workflow; avoid: compose pull + push or direct rsync / remote_shell instead.`
- `2026-12-19: Stdio MCP server (remote_run_mcp.py / bin/remote-run-mcp / _service_rpc); reason: ~1,060L prod duplication, eager-client schema overhead (~11.2 KB), and cached tool-list drift while CLI structured JSON + Skill already covers 100% of coding-agent workflows with zero idle context cost; avoid: maintaining a parallel JSON-RPC tool surface over a bash-capable CLI.`
