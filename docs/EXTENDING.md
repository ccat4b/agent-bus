# Extending `agent-bus` (`docs/EXTENDING.md`)

This guide explains how to extend `agent-bus` cleanly when new requirements arise, without breaking its Unix philosophy or thin-client invariants.

## Where New Logic Belongs

- **Always add new business logic to the Rust Hub (`src/`) first.**
- Keep `client/abus.mjs` a thin transport/CLI proxy (<20 KiB, zero third-party dependencies). Because `abus mcp` forwards `POST /mcp` directly to the Hub, **adding a new MCP tool on the Hub automatically works for all existing clients with zero client changes**.

## Common Extension Recipes

### 1. Adding a New MCP Tool
1. Add the flat JSON schema in `src/mcp/tools.rs` (`tool_definitions()` — no `oneOf`/`anyOf`/`allOf`/`$ref`).
2. Add the dispatch branch in `src/mcp/tools.rs` (`dispatch_tool()`).
3. Add an integration test in `tests/mcp_http_tests.rs`.
4. Document the tool in `docs/PROTOCOL.md`.

### 2. Adding a New Harness Hook Adapter
1. Add a Hub handler in `src/hub/hooks.rs` (e.g. `POST /v1/hooks/<harness>/{agent}`) that uses `model::fence_message` and enforces anti-loop checks.
2. Wire the route in `src/hub/mod.rs` using Axum 0.8 `/{agent}` syntax.
3. Add a thin fail-open branch in `client/abus.mjs` (`hook` command) with a short `AbortSignal.timeout`.
4. Add both Hub HTTP tests (`tests/http_api_tests.rs`) and real subprocess tests (`tests/client_e2e_tests.rs`).

### 3. Releasing a New Version (Hub + Client Lockstep)
1. Bump `version` in `Cargo.toml`.
2. Bump `CLIENT_VERSION` in `client/abus.mjs` to match identically (verified by `config::tests::embedded_client_version_matches_hub_and_stays_tiny`).
3. If introducing a breaking client change, bump `MIN_CLIENT_VERSION` in `src/config.rs` (older clients will automatically receive `426 Upgrade Required` and instructions to run `abus self-update`).
4. Rebuild `abus-hub` (`cargo build --release`) and restart the server. Connected agents will detect the new version and self-update non-interactively via `abus self-update` or `--auto-update`.

### 4. SQLite Schema Migrations
1. Update `src/store/schema.sql` for fresh databases.
2. Increment `SCHEMA_VERSION` in `src/store/mod.rs` and add an incremental `if version < N { ... }` migration block inside `Store::init_connection`.
3. Add a migration test in `tests/store_tests.rs`.

## Verification Checklist

Every change must pass:
```bash
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test
```
