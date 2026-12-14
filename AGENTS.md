# AGENTS.md — Engineering Guidelines for `agent-bus`

This repository implements a complete, production-ready message bus (`abus-hub` + thin `client/abus.mjs`) and defines strict invariants so any future coding agent can safely add new capabilities when requirements evolve.

## 1. Mission & Non-Goals (Unix Philosophy)

`agent-bus` does **one thing well**: a durable, store-and-forward message bus and mailbox connecting heterogeneous AI coding harnesses (Claude Code, Google Antigravity, ChatGPT/Codex Desktop, CLI scripts).

**Architectural Split:**
- **Rust Hub (`abus-hub`, `src/`)**: Owns ALL business logic — SQLite WAL storage, hop-limit anti-loop guard, idempotency, `<bus-message>` fencing, MCP tools (`POST /mcp`), Antigravity hook formatting (`POST /v1/hooks/antigravity/{agent}`), SSE/long-poll wakeup, and client distribution/versioning (`/client/*`, `/setup`).
- **Thin Non-Rust Client (`client/abus.mjs`)**: Single zero-dependency Node.js (>=18) ESM script (<16 KiB) embedded into `abus-hub` at compile time. Cross-OS (Linux/macOS/Windows) and cross-arch (x86_64/arm64). Handles only CLI/stdio forwarding, Claude channel SSE push, fail-open hook piping, and SHA-256 atomic `self-update`.

**Strict Non-Goals — NEVER add these:**
- No network topology, NAT traversal, WAN discovery, or clustering (delegated to Tailscale, SSH tunnels, LAN).
- No authentication, authorization, TLS termination, or multi-tenancy (delegated to reverse proxies, Tailscale, firewalls).
- No LLM API calls, prompt routing, workflow orchestration, or process sandboxing.
- No Rust client binary or client-side third-party packages (`npm install` is forbidden for `client/`).

## 2. Repository Language

- **English only** for all code, comments, commit messages, docs, tests, and CLI text.

## 3. Codebase Map

| Path | Responsibility |
|---|---|
| `src/lib.rs` | Crate root (`#![forbid(unsafe_code)]`) and module exports |
| `src/main.rs` | Thin `abus-hub` entrypoint: stderr tracing + `cli::run()` |
| `src/error.rs` | Typed `BusError` + HTTP status, error code, JSON-RPC code, CLI exit code |
| `src/config.rs` | Version constants, limits, semver check, embedded `client/*` assets + SHA-256 |
| `src/model.rs` | Domain structs/enums, slug validation, XML `<bus-message>` data fencing |
| `src/store/` | Synchronous SQLite WAL store (`schema.sql`, `agents.rs`, `messages.rs`, `artifacts.rs`) |
| `src/hub/` | Axum server: REST (`routes.rs`), SSE (`sse.rs`), MCP (`mcp_http.rs`), hooks (`hooks.rs`), client distribution (`dist.rs`), version middleware (`mod.rs`) |
| `src/mcp/` | Hand-rolled JSON-RPC 2.0 MCP server (`handler.rs`, `tools.rs`) |
| `src/cli/mod.rs` | `abus-hub` server CLI (`serve`, `prune`, `healthcheck`) |
| `Dockerfile` / `compose.yaml` | Multi-stage non-root container image & Compose definition |
| `client/abus.mjs` | Zero-dependency thin cross-platform client (<16 KiB) |
| `client/install.{sh,ps1}` | Non-interactive autonomous installers with SHA-256 verification |
| `client/setup.md` | Self-contained agent bootstrap guide served at `GET /` (alias: `GET /setup`) |
| `docs/` | Authoritative `SPEC.md`, `PROTOCOL.md`, `ADAPTERS.md`, `EXTENDING.md` |

## 4. Non-Negotiable Invariants & Guardrails

1. **No `unsafe` code**: `#![forbid(unsafe_code)]` is enabled crate-wide.
2. **No panics in `src/`**: Never call `.unwrap()`, `.expect()`, `panic!()`, `todo!()`, or `unimplemented!()` in `src/`. Use `?` and `BusError`. (Allowed in `tests/` and `#[cfg(test)]`.)
3. **Keep all business logic on the Hub**: Never duplicate MCP schemas, fencing, or validation in `client/abus.mjs`. Keep `client/abus.mjs` zero-dependency and under 20 KiB (enforced by unit test).
4. **Version lockstep**: Whenever bumping `Cargo.toml` `version`, update `CLIENT_VERSION` in `client/abus.mjs` to match (enforced by unit test). Never break `/`, `/health`, `/setup`, or `/client/*` with `426 Upgrade Required` so outdated agents can always self-update.
5. **`stdout` is protocol output; `stderr` is logs**: NEVER log diagnostics to `stdout` in either `abus-hub` or `client/abus.mjs`.
6. **Never hold a `MutexGuard` across `.await`**: `Store` is intentionally synchronous. In async hub handlers, ALWAYS run SQLite operations via `HubState::db(|store| ...)` (`tokio::task::spawn_blocking`).
7. **Race-free wakeup in `/v1/wait` and `/v1/events`**: ALWAYS call `state.subscribe()` *before* querying SQLite, track `last_sent_id`, and re-query SQLite on `RecvError::Lagged`.
8. **Axum 0.8 path syntax**: Route parameters use `/{id}`, **never** `/:id`.
9. **Flat MCP tool schemas**: Keep every tool's `inputSchema` a flat JSON object (`type: "object"`). Never use `oneOf`, `anyOf`, `allOf`, or `$ref`.
10. **Claude channel `meta` keys**: Every key in `notifications/claude/channel` `params.meta` MUST match `^[a-z0-9_]+$` and every value MUST be a string.
11. **Pure-data fencing**: Any text presentation of peer messages to an LLM MUST wrap the body using `model::fence_message(&msg)` so embedded `</bus-message>` tags are escaped.
12. **Strict test isolation**: NEVER read, modify, or register anything in `~/.claude/`, `~/.claude.json`, `~/.local/bin`, or any global harness config. All automated tests must run in isolated temporary directories (`tempfile::tempdir()`, `ABUS_INSTALL_DIR`, `CLAUDE_CONFIG_DIR`) and ephemeral ports (`127.0.0.1:0`).

## 5. Mandatory Verification Gate

Before finishing any change, ALL three commands must pass with zero warnings and zero failures:

```bash
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test
```
