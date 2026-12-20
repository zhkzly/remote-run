# remote-run — Constraints & Done Bar

> Highest-authority anchor. Any change conflicting with `C-*` or `NO-*` must
> cite the exact ID alongside its plain-language rule and receive explicit user
> approval before updating code or waiving rules.

- **Mission**: Enable developers and AI coding agents to keep editing, Git
  history, and credentials on their local machine while running jobs
  transparently, safely, and observably on remote Linux/WSL2 machines over
  OpenSSH — with zero remote installation, 2-file human-readable configuration,
  safe manifest sync, per-GPU locking, and deterministic JSON output.
- **Done & Quality Bar**:
  - **Good**: Clean, lean orthogonal modules (target <= 7.2k prod LOC), 2-file
    human-readable configuration (`~/.config/remote-run.toml` + optional
    `<repo>/.remote-run.toml` / gitignored `.remote-run.local.toml`) governed by
    one universal precedence rule (`CLI > Project > Host`), clean human TTY
    tables/cards/live streams by default alongside auto-JSON on non-TTY and
    universal `--json` / `REMOTE_RUN_FORMAT=json` with one uniform JSON envelope
    (`{"ok","status","data","next","error"}`) and strict exit codes `0/1/2`,
    single-file `SKILL.md` (`<= 2.5 KB`), single managed worker + thin OpenSSH
    passthrough, and clean deletion of superseded code or tests. (amended 2026-12-20)
  - **Bad / Avoid**: Stacked opaque config/binding layers, shadow CLI TOML
    editors, duplicate probing engines or bespoke fake-session wrappers over
    plain OpenSSH, compatibility shims over broken designs, unbounded output
    buffering, or claiming cross-OS support without verification. (amended 2026-12-20)
  - **Verification**: Full `unittest` regression (standard, `-O`, and supported
    Python versions), Python 3.8+ worker AST & isolated smoke check, CLI/Skill
    contract & `<= 2.5 KB` budget test, zero-PII scan, live host smoke, and
    independent code/security review before closing a stage. (amended 2026-12-20)
- **Hard Invariants (`C-*`)**:
  - `C-01` **Local Authority & Zero Remote Install**: Source editing, VCS, and
    credentials remain local; remote hosts require zero preinstalled
    `remote-run` packages or resident daemons, and local secrets are never
    leaked to remote hosts.
  - `C-02` **Clean-Break Refactoring (No Legacy Baggage)**: Favor clean
    re-architecture over incremental patchwork; once a better design is verified,
    remove obsolete code, compatibility layers, dead fallbacks, and outdated
    tests outright instead of accumulating technical debt.
  - `C-03` **Security & Isolation by Default**: Enforce hardened non-interactive
    SSH on RPC/batch/tunnel paths (`BatchMode=yes`, `ForwardAgent=no`, explicit
    host-key verification), strict path/symlink/ownership checks, private state
    files (`0700`/`0600`), isolated managed workspaces/locks, and strictly
    read-only status/config inspection. (amended 2026-12-20)
  - `C-04` **Appropriate Transparency**: Keep host registration, transport,
    timeouts, output capping, and result envelopes uniform across targets, while
    surfacing genuine capability differences explicitly rather than hiding them
    behind leaky abstractions or silent degradation. (amended 2026-12-20)
  - `C-05` **Human Usability & Agent-First Determinism**: Default to concise,
    color-respecting (`NO_COLOR`/`TERM=dumb`) human output on terminals while
    automatically emitting compact JSON (`{"ok","status","data","next","error"}`)
    on non-TTY stdout (or explicit `--json` / `REMOTE_RUN_FORMAT=json`), with
    strict exit `0/1/2` semantics and a single-file `SKILL.md` (`<= 2.5 KB`)
    with zero idle schema bloat. (amended 2026-12-20)
  - `C-06` **Honest Capability Boundaries**: Discover and expose host
    capabilities dynamically; never advertise cross-platform execution as
    production-ready until verified against real target environments.
- **Negative Space (`NO-*`)**:
  - `NO-01`: Do not turn `remote-run` into a multi-tenant cluster scheduler
    (e.g., Slurm/Kubernetes) or an opaque cross-host automatic placement
    engine. Single-host explicit `--gpu auto[:N]` free-GPU lock selection is
    permitted; cross-host placement stays explicit. (amended 2026-12-20)
  - `NO-02`: Do not add third-party runtime dependencies; keep runtime strictly
    Python 3.11+ standard library locally and Python 3.8+ standard library for
    remote workers. (amended 2026-12-20)
  - `NO-03`: Do not silently mutate a user's `~/.ssh/config`,
    `~/.config/remote-run.toml`, or `.remote-run.local.toml` without explicit
    user approval. (amended 2026-12-20)
  - `NO-04`: Do not commit personal identifiers, real private hostnames/IPs, or
    one-off temporary scripts into this public repository.
<!-- Repo-wide permanent engineering rules live in AGENTS.md (referenced here rather than copied).
     Approved rule changes: edit in place and append `(amended YYYY-MM-DD)`, or remove retired items. -->
