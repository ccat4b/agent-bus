# CLAUDE.md

Follow all rules, architectural invariants, non-goals, and verification gates defined in [`AGENTS.md`](./AGENTS.md).

Key reminders:
- Project language is **English only**.
- Keep all business logic in the Rust Hub (`src/`) and keep `client/abus.mjs` a tiny, zero-dependency proxy (<16 KiB).
- **Never** touch global Claude configuration (`~/.claude/`, `~/.claude.json`) or global install dirs during tests; always use isolated temporary directories.
- Run `cargo fmt --check && cargo clippy --all-targets -- -D warnings && cargo test` before finishing any change.
