# remote-run — Constraints & Done Bar

> Highest-authority anchor. Any change conflicting with `C-*` or `NO-*` must
> cite the exact ID alongside its plain-language rule and receive explicit user
> approval before updating code or waiving rules.

- **Mission**: Enable AI coding agents and developers to keep editing, Git
  history, and credentials on their local machine while executing transparently,
  safely, and observably across heterogeneous remote hosts over OpenSSH —
  spanning both lightweight direct shell workflows and managed sync/long/GPU
  execution with zero remote installation.
- **Done & Quality Bar**:
  - **Good**: Clean orthogonal modules, universal Dual-Mode CLI output (human-friendly
    compact tables, cards, and live streaming logs on TTY by default; universal
    `--json` or `REMOTE_RUN_FORMAT=json` across every command with a unified JSON
    error envelope on exit `1`, reserving exit `2` strictly for remote semantic
    failures), CLI/Skill parity, explicit structured status/error/truncation
    contracts, bounded memory and timeouts, and clean deletion of superseded code
    or tests after refactoring. (amended 2026-12-20)
  - **Bad / Avoid**: Stacking compatibility shims or dead fallbacks over flawed
    abstractions, retaining stale tests that lock in obsolete behavior,
    unbounded output buffering, silent config loss, or claiming cross-OS
    support without real verification.
  - **Verification**: Full `unittest` regression (standard, `-O`, and supported
    Python versions), CLI/Skill contract & budget test, zero-PII scan, measured
    performance check on streaming/hot paths, and independent code/security
    review before closing a stage. (amended 2026-12-19)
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
    SSH (`BatchMode=yes`, `ForwardAgent=no`, explicit host-key verification),
    strict path/symlink/ownership checks, private state files (`0700`/`0600`),
    isolated managed workspaces/locks, and strictly read-only probes/doctors.
  - `C-04` **Appropriate Transparency**: Keep host registration, transport,
    timeouts, output capping, and result envelopes uniform across targets, while
    surfacing genuine OS/shell/capability differences explicitly rather than
    hiding them behind leaky abstractions or fake command translation.
  - `C-05` **Human Usability & Agent-First Determinism**: Default to concise,
    color-respecting (`NO_COLOR`/`TERM=dumb`) human output on terminals while
    supporting universal `--json` / `REMOTE_RUN_FORMAT=json` across every command
    with deduplicated machine-checkable envelopes (`status`, `exit_code`,
    truncation counts, explicit error reasons), bounded streaming buffers, and
    compact Skill guidance with zero idle schema bloat. (amended 2026-12-20)
  - `C-06` **Honest Capability Boundaries**: Discover and expose host
    capabilities dynamically; never advertise cross-platform execution as
    production-ready until verified against real target environments.
- **Negative Space (`NO-*`)**:
  - `NO-01`: Do not turn `remote-run` into a multi-tenant cluster scheduler
    (e.g., Slurm/Kubernetes) or an opaque automatic host-placement engine.
  - `NO-02`: Do not add third-party runtime dependencies; keep runtime strictly
    Python 3.11+ standard library.
  - `NO-03`: Do not silently mutate a user's `~/.ssh/config`, `hosts.toml`, or
    private bindings without explicit user approval.
  - `NO-04`: Do not commit personal identifiers, real private hostnames/IPs, or
    one-off temporary scripts into this public repository.
<!-- Repo-wide permanent engineering rules live in AGENTS.md (referenced here rather than copied).
     Approved rule changes: edit in place and append `(amended YYYY-MM-DD)`, or remove retired items. -->
