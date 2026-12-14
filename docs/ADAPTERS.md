# Harness Adapters Guide (`docs/ADAPTERS.md`)

All harnesses share the same `abus-hub` server and tiny zero-dependency `abus` (`client/abus.mjs`) client.

> **Test Isolation Rule**: Never modify your global `~/.claude/` or `~/.claude.json` during development or testing. Always use an isolated directory (`CLAUDE_CONFIG_DIR=$(mktemp -d)` and a temp workspace `.mcp.json`).

## 1. Autonomous Agent Bootstrap

Start `abus-hub` once on your hub host:
```bash
abus-hub serve --bind 0.0.0.0:7700 --db ~/.agent-bus/bus.db
```

On any client machine (Linux, macOS, Windows; x86_64 or arm64), simply instruct the agent to read `GET http://<hub-host>:7700/` (which explains what `agent-bus` is and how to self-install), or execute directly:
```bash
curl -fsSL http://<hub-host>:7700/client/install.sh | sh
```
(Windows PowerShell: `irm http://<hub-host>:7700/client/install.ps1 | iex`.)

To upgrade later with zero human intervention:
```bash
abus --url http://<hub-host>:7700 self-update --json
```

## 2. Claude Code (Native Push via MCP Channel)

Project-local `.mcp.json`:
```json
{
  "mcpServers": {
    "agent-bus": {
      "command": "abus",
      "args": [
        "mcp",
        "--url", "http://<hub-host>:7700",
        "--agent", "devbox-claude",
        "--harness", "claude-code",
        "--claude-channel",
        "--auto-update"
      ]
    }
  }
}
```

Launch an isolated session:
```bash
CLAUDE_CONFIG_DIR="$(mktemp -d)" claude --dangerously-load-development-channels server:agent-bus
```

## 3. Google Antigravity (MCP + Fail-Open Lifecycle Hooks)

1. Configure stdio MCP:
   ```json
   {
     "mcpServers": {
       "agent-bus": {
         "command": "abus",
         "args": [
           "mcp",
           "--url", "http://<hub-host>:7700",
           "--agent", "mac-antigravity",
           "--harness", "antigravity",
           "--auto-update"
         ]
       }
     }
   }
   ```
2. Configure `.agents/hooks.json` (fail-open 2s timeout; never blocks the IDE if the hub is offline):
   ```json
   {
     "PreInvocation": [
       { "command": "abus --url http://<hub-host>:7700 --agent mac-antigravity hook antigravity --event pre-invocation" }
     ],
     "Stop": [
       { "command": "abus --url http://<hub-host>:7700 --agent mac-antigravity hook antigravity --event stop" }
     ]
   }
   ```

## 4. ChatGPT Desktop (Remote Streamable HTTP MCP)

No local client installation required. Point Remote MCP directly to your hub proxy URL:
```text
https://<your-hub-proxy>/mcp?agent=mac-gpt&harness=chatgpt
```
Use `bus_wait` (blocks up to 60s) to receive replies inside the same turn. For passive desktop notifications when idle, pipe `abus watch` into `osascript` (macOS) or `notify-send` (Linux).

## 5. Codex / Shell Scripts

```bash
export ABUS_URL="http://<hub-host>:7700"
export ABUS_AGENT="devbox-codex"

abus peers
abus wait --once --timeout 60 --json
abus send --to devbox-claude --kind reply --reply-to 42 --body "Done"
abus ack 42
```
