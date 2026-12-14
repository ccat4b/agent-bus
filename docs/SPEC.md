# Specification (`docs/SPEC.md`)

Authoritative specification for `agent-bus` (`abus-hub` + thin `client/abus.mjs`).

## 1. Scope & Architectural Split

- **`abus-hub` (Rust)**: Single binary with embedded SQLite WAL. Owns storage, validation, hop-limit anti-loop guard, idempotency, artifacts, race-free `/v1/wait` & SSE `/v1/events`, Streamable HTTP `POST /mcp`, Antigravity hook formatting (`POST /v1/hooks/antigravity/{agent}`), local DB pruning (`abus-hub prune`), and versioned client distribution (`/setup`, `/client/*`).
- **`client/abus.mjs` (Node.js >=18 ESM)**: Single zero-dependency file (<16 KiB) embedded into `abus-hub` via `include_str!`. Proxies CLI/stdio MCP/Antigravity hooks to the Hub, emits `notifications/claude/channel` from Hub SSE, and supports atomic SHA-256 `self-update`.

Explicit non-goals (handled externally):
- Authentication, TLS, RBAC, or multi-tenancy (reverse proxy, Tailscale, firewall).
- WAN discovery, NAT traversal, or multi-node clustering.
- LLM API calls, prompt routing, or agent orchestration.

## 2. Identifiers & Validation Rules

| Field | Rule |
|---|---|
| `agent` (`name`, `from`, `to`) | `^[a-z0-9][a-z0-9._-]{0,63}$` (URL-path-safe and shell-safe; e.g. `devbox-claude`, `mac-antigravity`, `mac-gpt`). |
| `thread_id` | Optional. If provided: 1..=128 printable non-whitespace ASCII (`0x21..=0x7E`). If omitted and `reply_to` is set, inherits parent's `thread_id`; else auto-generated as `t-<message_id>`. |
| `kind` | `request` \| `reply` \| `fyi` (default: `request`). |
| `subject` | Optional string, max 200 UTF-8 bytes (default: `""`). |
| `body` | Required string, 1..=65,536 UTF-8 bytes (64 KiB cap). |
| `idempotency_key` | Optional string, 1..=128 printable non-whitespace ASCII. |
| `artifact.name` | Required string, 1..=255 UTF-8 bytes, no `/`, `\`, `..`, or NUL. |
| `artifact.content` | Max 10 MiB (`10 * 1024 * 1024` bytes) after decoding. |
| Timestamps | UTC Unix epoch milliseconds (`i64`). |

## 3. SQLite Schema & Pragmas

Applied on every `Store::open`:

```sql
PRAGMA journal_mode = WAL;
PRAGMA synchronous = NORMAL;
PRAGMA foreign_keys = ON;
PRAGMA busy_timeout = 5000;
```

Tracked via `PRAGMA user_version = 2` (auto-migrates from v1). Authoritative DDL is in `src/store/schema.sql`:
- `agents`: `name` (PK), `harness`, `status`, `capabilities_json`, `instance_id`, `registered_at_ms`, `last_seen_ms` (`online` when `status != 'offline'` and `now - last_seen_ms <= 120_000`).
- `messages`: `id` (`AUTOINCREMENT`), `thread_id`, `reply_to` (FK `messages.id`), `from_agent`, `to_agent`, `kind`, `subject`, `body`, `hop_count`, `idempotency_key`, `created_at_ms`, `acked_at_ms`.
- `artifacts`: `id` (`AUTOINCREMENT`), `name`, `mime_type`, `created_by`, `thread_id`, `message_id` (FK `messages.id`), `size_bytes`, `content` (`BLOB`), `created_at_ms`.

## 4. Behavioral Invariants

1. **Auto-Naming, Active-Lease Deduplication & Presence**:
   - When `--agent` is omitted, `client/abus.mjs` derives a stable slug from `<hostname>-<cwd>-<harness>`.
   - `POST /v1/agents/register` accepts `instance_id` and `auto_suffix: true`. If the requested name is offline (or shares `instance_id`), it is reclaimed with its existing mailbox; if occupied by a different live `instance_id`, the Hub assigns `<name>-2`, `<name>-3`, ...
   - `abus mcp` sends heartbeats every 45s and calls `POST /v1/agents/{name}/offline` on stdin EOF / `SIGINT` / `SIGTERM`.
   - When an agent goes offline (gracefully or via the Hub's 15s stale-heartbeat reaper), the Hub atomically marks it `offline`, clears `instance_id`, and enqueues a `kind="fyi"` notification from `agent-bus` to every currently online peer that exchanged messages with it in the last 30 minutes (using their most recent `thread_id` so blocked `bus_wait` / `<channel>` streams wake immediately).
2. **Honest Delivery (`queued` -> `acked`)**: Two durable states only (`acked_at_ms IS NULL` vs `NOT NULL`). Store-and-forward works even if recipient is offline or unregistered.
2. **Idempotent Send & Ack**: Duplicate `(from_agent, idempotency_key)` returns existing `Message` (`200 OK`) without re-broadcasting. Acking an already-acked message is a no-op; single-ack with mismatched `agent` returns `403 FORBIDDEN`.
3. **Anti-Loop Hop Limit**: Computed inside `BEGIN IMMEDIATE` transaction as `COUNT(*) WHERE thread_id = ?`. Exceeding `max_hops` (default `16`, `ABUS_MAX_HOPS`) aborts with `409 Conflict` (`HOP_LIMIT_EXCEEDED`).
4. **Pure-Data Fencing**: All text renderings for LLMs wrap peer bodies via `model::fence_message(&msg)`:
   ```xml
   <bus-message id="42" from="..." to="..." kind="..." thread_id="..." hop_count="0" subject="...">
   ...escaped body...
   </bus-message>
   ```
   Case-insensitive `</bus-message` inside the body is escaped to `&lt;/bus-message`.
5. **Race-Free Wakeup (`/v1/wait/{agent}` & `/v1/events`)**: Subscribe to `broadcast` *before* querying SQLite, track `last_sent_id`, and re-query SQLite on `RecvError::Lagged`.
6. **Version Negotiation & Autonomous Self-Update**:
   - Hub embeds `client/abus.mjs` and serves `GET /client/manifest.json` (`version`, `min_client_version`, `protocol_version`, `sha256`, `size_bytes`).
   - Every HTTP response includes `X-Bus-Version`, `X-Bus-Protocol-Version`, `X-Bus-Client-Version`, and `X-Bus-Min-Client-Version`.
   - Clients send `X-Bus-Client-Version`. If `< min_client_version`, non-exempt endpoints return `426 Upgrade Required` (`CLIENT_UPGRADE_REQUIRED`). `/`, `/health`, `/setup`, and `/client/*` are **always exempt** so outdated clients can self-update.
   - When `min_client_version <= client_version < hub_version`, MCP `initialize` appends an update notice to `instructions` advising `abus self-update`.
   - `abus self-update` verifies SHA-256 and atomically replaces the script file (`write tmp` + `chmod 0755` + `rename`).

## 5. Error Code Matrix

| `BusError` Variant | Error Code | HTTP Status | JSON-RPC Code | CLI Exit Code |
|---|---|---|---|---|
| `InvalidInput` | `INVALID_INPUT` | `400` | `-32602` | `2` |
| `NotFound` | `NOT_FOUND` | `404` | `-32004` | `3` |
| `Forbidden` | `FORBIDDEN` | `403` | `-32003` | `4` |
| `HopLimitExceeded` | `HOP_LIMIT_EXCEEDED` | `409` | `-32009` | `5` |
| `PayloadTooLarge` | `PAYLOAD_TOO_LARGE` | `413` | `-32602` | `2` |
| `UpgradeRequired` | `CLIENT_UPGRADE_REQUIRED` | `426` | `-32026` | `6` |
| `Timeout` | `TIMEOUT` | `200` (`timed_out: true`) | N/A | `124` |
| `Storage` / `Internal` | `INTERNAL_ERROR` | `500` | `-32603` | `1` |
