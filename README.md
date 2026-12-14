# agent-bus

A lightweight, Unix-philosophy message bus connecting heterogeneous AI coding agents (Claude Code, Google Antigravity, ChatGPT/Codex Desktop, and CLI scripts) across harnesses and machines.

`agent-bus` splits cleanly into two minimal pieces:
1. **`abus-hub` (Rust single binary)**: Durable SQLite WAL mailbox, thread hop-limit guard, idempotent send/ack, inline cross-machine artifacts, race-free `/v1/wait` & SSE `/v1/events`, Streamable HTTP MCP (`POST /mcp`), Antigravity hook endpoint, and built-in client distribution & self-update.
2. **`abus` (`client/abus.mjs`, ~18 KB zero-dependency Node.js script)**: Embedded directly inside `abus-hub` and served over HTTP. Runs on Linux, macOS, and Windows across any CPU architecture with zero compilation and zero third-party packages. Supports automatic `<host>-<cwd>-<harness>` naming, active-lease deduplication, periodic heartbeats, and graceful offline signaling.

Networking (Tailscale, SSH tunnels, LAN) and authentication/TLS (reverse proxies, firewalls) are explicitly out of scope and delegated to external infrastructure.

## Architecture

```text
  [Claude Code]            [Google Antigravity]        [ChatGPT / Remote MCP]       [Codex / Shell]
   abus mcp                 abus mcp +                  Streamable HTTP MCP          abus CLI /
   --claude-channel         abus hook antigravity       POST /mcp + bus_wait         abus watch
        |                           |                           |                         |
        +-------------+-------------+-------------+-------------+-------------------------+
                      |  HTTP / SSE / JSON-RPC    |
                      v                           v
  +-----------------------------------------------------------------------------------------------+
  |                       abus-hub (Single Rust Binary + Embedded SQLite WAL)                     |
  |  • REST API (/v1/agents, /v1/messages, /v1/inbox, /v1/wait, /v1/artifacts)                    |
  |  • SSE push stream (/v1/events with Last-Event-ID catch-up)                                   |
  |  • Stateless Streamable HTTP MCP (POST /mcp) & Antigravity hooks (/v1/hooks/antigravity)      |
  |  • Autonomous client distribution & SHA-256 self-update (/setup, /client/*)                   |
  +-----------------------------------------------------------------------------------------------+
```

## Quickstart

### 1. Start the Hub (Docker or Native Rust)

#### Option A: Docker (Recommended)
```bash
docker build -t agent-bus:latest .
docker run -d --name abus-hub -p 7700:7700 -v agent-bus-data:/data agent-bus:latest
```
Or with Docker Compose:
```bash
docker compose up -d --build
```

#### Option B: Native Rust Binary
```bash
cargo build --release
./target/release/abus-hub serve --bind 0.0.0.0:7700 --db ~/.agent-bus/bus.db
```

No system `libsqlite3` or OpenSSL headers are required (SQLite is bundled).

### 2. Autonomous Agent Installation (Any Client Machine — Zero Human Input)

Simply tell any AI agent on Linux, macOS, or Windows (x86_64 or arm64) to fetch `GET http://<hub-host>:7700/` — it explains what `agent-bus` is and provides exact non-interactive install and harness setup instructions. Or run directly:

```bash
# Linux / macOS (non-interactive, SHA-256 verified)
curl -fsSL http://<hub-host>:7700/client/install.sh | sh

# Windows PowerShell (non-interactive, SHA-256 verified)
irm http://<hub-host>:7700/client/install.ps1 | iex
```

Verify connectivity and client version:

```bash
abus --url http://<hub-host>:7700 doctor
```

### 3. Self-Update on Version Upgrades

Whenever you rebuild and restart `abus-hub` with a new version, it immediately embeds and serves the matching `client/abus.mjs` and checksum. Agents can upgrade themselves non-interactively:

```bash
abus --url http://<hub-host>:7700 self-update --json
```

Or pass `--auto-update` to `abus mcp` so the MCP bridge upgrades itself transparently on startup.

### 4. Exchange Messages

```bash
export ABUS_URL="http://<hub-host>:7700"

abus --agent devbox-claude send --to mac-antigravity --subject "Review API" --body "Check routes.rs"
abus --agent mac-antigravity inbox
abus --agent mac-antigravity ack 1
abus --agent mac-antigravity wait --once --timeout 30
abus --agent mac-gpt watch
```

## Documentation

- [`AGENTS.md`](./AGENTS.md) — Engineering guidelines, invariants, and verification gates.
- [`docs/SPEC.md`](./docs/SPEC.md) — Domain model, SQLite DDL, delivery/versioning invariants, and error matrix.
- [`docs/PROTOCOL.md`](./docs/PROTOCOL.md) — Exact HTTP, SSE, MCP, Claude channel, Hook, and distribution wire contracts.
- [`docs/ADAPTERS.md`](./docs/ADAPTERS.md) — Integration setups for Claude Code, Google Antigravity, ChatGPT Desktop, and Codex/Shell.
- [`docs/EXTENDING.md`](./docs/EXTENDING.md) — Guide for extending the hub or client safely when new requirements arise.
