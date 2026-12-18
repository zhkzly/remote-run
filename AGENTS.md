# remote-run Repository Guidelines

<!-- MAINLINE-WORKFLOW:START -->
## Mainline Alignment (Lightweight Anti-Drift)

- **Anchors**: Constraint = `CONSTRAINTS.md`, Mainline = `MAINLINE.md`.
- **Discussion is not execution**: On exploratory or design-only turns, edit zero files and plans; end with 1–2 plain lines in the user's language noting no files/plans were changed, naming the bound mainline doc (or current focus), and stating that confirmed changes will be synced before editing.
- **Intent precedence**: The latest explicit user intent outranks any stale active task or injected workflow phase.
- **Re-anchor after reset/compaction**: At the start of a new session or after context compaction, re-read both bound anchors before editing work files.
- **No silent waivers or parallel plans**: Before changing scope/principles, closing/cancelling a task, or pivoting mid-way, use the `mainline-workflow` skill to update the bound anchor in place; speak to the user in plain language and cite constraint IDs only when a conflict or waiver occurs.
<!-- MAINLINE-WORKFLOW:END -->

## Permanent Engineering Rules

- Runtime uses Python 3.11+ standard library only (zero third-party dependencies in `pyproject.toml`).
- Keep CLI (`remote_run.py`), MCP (`remote_run_mcp.py`), docs, and Skill (`skills/remote-run/`) synchronized on every contract change.
- Public repository privacy gate: never introduce personal usernames, private hostnames/aliases, internal IPs, or unrelated project names anywhere in code, tests, docs, or examples.
- Verify edits with `python3 -m unittest discover -s tests`, `python3 -O -m unittest discover -s tests`, and the MCP schema budget assertion before claiming completion.
