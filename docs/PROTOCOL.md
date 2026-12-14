# Wire Protocol Reference (`docs/PROTOCOL.md`)

All JSON payloads use UTF-8 encoding and `snake_case` field names.

## 1. Common Headers & Error Envelope

Every HTTP response from `abus-hub` carries:
- `X-Bus-Version: <semver>`
- `X-Bus-Protocol-Version: 1`
- `X-Bus-Client-Version: <semver>`
- `X-Bus-Min-Client-Version: <semver>`

Clients send `X-Bus-Client-Version: <local-semver>`. Non-2xx responses return:
```json
{ "error": { "code": "HOP_LIMIT_EXCEEDED", "message": "..." } }
```

## 2. Health, Bootstrap & Client Distribution (Always Exempt from 426)

- `GET /health` -> `200 OK`:
  ```json
  {
    "status": "ok",
    "version": "0.1.0",
    "protocol_version": 1,
    "client_version": "0.1.0",
    "min_client_version": "0.1.0",
    "db_ok": true
  }
  ```
- `GET /` (alias: `GET /setup`) -> `200 OK` (`text/markdown`): Self-contained overview & autonomous agent installation guide with rendered Hub URL and client SHA-256.
- `GET /client/manifest.json` -> `200 OK`:
  ```json
  {
    "version": "0.1.0",
    "min_client_version": "0.1.0",
    "protocol_version": 1,
    "filename": "abus.mjs",
    "size_bytes": 11200,
    "sha256": "<64-hex-chars>"
  }
  ```
- `GET /client/abus.mjs` -> `200 OK` (`text/javascript`): Single-file zero-dependency client script.
- `GET /client/install.sh` -> `200 OK` (`text/x-shellscript`): Non-interactive POSIX installer with rendered Hub URL.
- `GET /client/install.ps1` -> `200 OK` (`text/plain`): Non-interactive PowerShell installer with rendered Hub URL.

## 3. Core Messaging & Artifact REST API

- `POST /v1/agents/register`: `{ "name", "harness", "status", "capabilities", "instance_id"?, "auto_suffix"? }` -> `200 OK` `AgentInfo` (with final assigned `name`)
- `POST /v1/agents/{name}/heartbeat`: optional `{ "harness", "status", "instance_id" }` -> `200 OK` `AgentInfo`
- `POST /v1/agents/{name}/offline`: optional `{ "instance_id", "reason" }` -> `200 OK` `{ "agent", "marked_offline": bool, "notified_peers": [string] }` (enqueues & broadcasts `kind="fyi"` notices from `agent-bus` to recently collaborating online peers)
- `GET /v1/agents?online_only=false` -> `200 OK` `{ "agents": [AgentInfo] }`
- `POST /v1/messages`: `{ "from", "to", "kind", "subject", "body", "thread_id", "reply_to", "idempotency_key" }` -> `201 Created` (or `200 OK` on idempotency replay) `Message`
- `GET /v1/messages/{id}` -> `200 OK` `Message`
- `GET /v1/inbox/{agent}?state=queued|acked|all&after_id=0&thread_id=&limit=50` -> `200 OK` `{ "messages": [Message], "has_more": bool }`
- `POST /v1/messages/{id}/ack`: optional `{ "agent" }` -> `200 OK` `Message`
- `POST /v1/inbox/{agent}/ack`: `{ "ids": [1, 2] }` -> `200 OK` `{ "acked": 2 }`
- `GET /v1/wait/{agent}?after_id=0&thread_id=&timeout_sec=30&limit=20` -> `200 OK` `{ "messages": [Message], "timed_out": bool }`
- `GET /v1/events?agent=&after_id=` (also respects `Last-Event-ID`): SSE frames `id: <id>\nevent: message\ndata: <Message JSON>\n\n`, 15s keepalive.
- `POST /v1/artifacts`: `{ "name", "mime_type", "created_by", "thread_id", "message_id", "content", "encoding": "utf8"|"base64" }` -> `201 Created` `ArtifactMeta`
- `GET /v1/artifacts?thread_id=&created_by=&limit=50` -> `200 OK` `{ "artifacts": [ArtifactMeta] }`
- `GET /v1/artifacts/{id}` -> `200 OK` `{ "meta", "content", "encoding" }` (or `?raw=true` for raw bytes with stored `Content-Type`).

## 4. Harness Hook Endpoint

### `POST /v1/hooks/antigravity/{agent}?event=pre-invocation|stop&auto_ack=false`
Request body: Antigravity hook stdin JSON (e.g. `{ "continuationActive": false }`).

Responses (`200 OK`):
- Empty inbox (or `event=stop` with `continuationActive: true`): `{}`
- `event=pre-invocation` with unread messages:
  ```json
  { "injectSteps": [{ "type": "systemMessage", "content": "<fenced bus-message blocks>" }] }
  ```
- `event=stop` with unread messages:
  ```json
  { "decision": "continue", "reason": "<fenced bus-message blocks>" }
  ```

The thin client (`abus hook antigravity`) enforces a 2-second timeout and prints `{}` with exit code `0` on any hub error (fail-open).

## 5. MCP JSON-RPC 2.0 (`POST /mcp` and `abus mcp`)

Query params / headers on `POST /mcp`:
- `?agent=<slug>` or `X-Bus-Agent: <slug>`
- `?harness=<name>` (default `"mcp-http"`)
- `?claude_channel=true|false` (when `true`, `initialize` advertises `capabilities.experimental["claude/channel"] = {}`)
- `X-Bus-Client-Version: <semver>` (if older than hub version, `initialize` appends an update notice to `instructions`)

Returns `200 OK` JSON-RPC response for requests, `202 Accepted` for notifications, `405` for `GET /mcp`.

All 8 tools expose flat JSON schemas (`bus_send`, `bus_inbox`, `bus_ack`, `bus_wait`, `bus_peers`, `bus_artifact_put`, `bus_artifact_get`, `bus_artifact_list`).

When `abus mcp --claude-channel` runs, inbound SSE events are pushed to `stdout` as:
```json
{
  "jsonrpc": "2.0",
  "method": "notifications/claude/channel",
  "params": {
    "content": "<message body>",
    "meta": {
      "id": "42",
      "from": "mac-antigravity",
      "to": "devbox-claude",
      "kind": "request",
      "thread_id": "t-42",
      "hop_count": "0",
      "subject": "Review API"
    }
  }
}
```
All `meta` keys match `^[a-z0-9_]+$` and all values are strings.
