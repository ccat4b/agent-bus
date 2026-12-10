use std::str::FromStr;

use serde_json::{json, Value};

use crate::error::{BusError, BusResult};
use crate::hub::HubState;
use crate::mcp::McpContext;
use crate::model::{
    fence_message, ArtifactEncoding, BatchAckResponse, InboxQuery, InboxState, ListArtifactsQuery,
    MessageKind, PutArtifactRequest, SendMessageRequest, WaitQuery,
};

/// Returns the flat JSON-schema definitions for all 8 MCP tools.
pub fn tool_definitions() -> Value {
    json!([
        {
            "name": "bus_send",
            "description": "Send a durable message to another agent on the bus. Works even if the recipient is currently offline.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "to": { "type": "string", "description": "Recipient agent slug (e.g. mac-antigravity)" },
                    "body": { "type": "string", "description": "Message body (max 64 KiB; use bus_artifact_put for larger payloads)" },
                    "kind": { "type": "string", "enum": ["request", "reply", "fyi"], "description": "Message intent (default: request). Never auto-reply to fyi." },
                    "subject": { "type": "string", "description": "Short subject line (max 200 bytes)" },
                    "thread_id": { "type": "string", "description": "Existing thread ID to continue" },
                    "reply_to": { "type": "integer", "description": "Message ID being replied to (inherits thread_id if omitted)" },
                    "idempotency_key": { "type": "string", "description": "Optional deduplication key" }
                },
                "required": ["to", "body"]
            }
        },
        {
            "name": "bus_inbox",
            "description": "Read messages addressed to this agent. Returns messages fenced in <bus-message> tags.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "state": { "type": "string", "enum": ["queued", "acked", "all"], "description": "Filter by delivery state (default: queued)" },
                    "after_id": { "type": "integer", "description": "Only return messages with id > after_id" },
                    "thread_id": { "type": "string", "description": "Filter by thread ID" },
                    "limit": { "type": "integer", "description": "Maximum messages to return (1..=200, default 50)" }
                }
            }
        },
        {
            "name": "bus_ack",
            "description": "Acknowledge one or more message IDs addressed to this agent.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "ids": {
                        "type": "array",
                        "items": { "type": "integer" },
                        "description": "Message IDs to acknowledge"
                    }
                },
                "required": ["ids"]
            }
        },
        {
            "name": "bus_wait",
            "description": "Long-poll for new queued messages addressed to this agent (blocks up to timeout_sec, max 60s).",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "after_id": { "type": "integer", "description": "Only match messages with id > after_id" },
                    "thread_id": { "type": "string", "description": "Optional thread ID to wait on" },
                    "timeout_sec": { "type": "integer", "description": "Seconds to wait (1..=60, default 30)" }
                }
            }
        },
        {
            "name": "bus_peers",
            "description": "List agents registered on the bus with online status and unread counts.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "online_only": { "type": "boolean", "description": "Only show recently active agents (default: false)" }
                }
            }
        },
        {
            "name": "bus_artifact_put",
            "description": "Upload a cross-machine artifact (diff, log, plan, binary blob up to 10 MiB) to the hub.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "name": { "type": "string", "description": "Filename label (e.g. review.diff)" },
                    "content": { "type": "string", "description": "Artifact payload (UTF-8 text or base64)" },
                    "mime_type": { "type": "string", "description": "MIME type (default: text/plain)" },
                    "thread_id": { "type": "string", "description": "Optional thread ID association" },
                    "message_id": { "type": "integer", "description": "Optional message ID association" },
                    "encoding": { "type": "string", "enum": ["utf8", "base64"], "description": "Content encoding (default: utf8)" }
                },
                "required": ["name", "content"]
            }
        },
        {
            "name": "bus_artifact_get",
            "description": "Fetch an artifact by ID (returns metadata and UTF-8 or base64 content).",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "id": { "type": "integer", "description": "Artifact ID" }
                },
                "required": ["id"]
            }
        },
        {
            "name": "bus_artifact_list",
            "description": "List artifact metadata, optionally filtered by thread_id.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "thread_id": { "type": "string", "description": "Optional thread ID filter" },
                    "limit": { "type": "integer", "description": "Maximum rows to return (1..=200)" }
                }
            }
        }
    ])
}

fn tool_ok(text: String) -> Value {
    json!({
        "content": [{ "type": "text", "text": text }],
        "isError": false
    })
}

fn tool_err(err: BusError) -> Value {
    json!({
        "content": [{ "type": "text", "text": format!("[{}] {}", err.code(), err) }],
        "isError": true
    })
}

fn require_agent(ctx: &McpContext) -> BusResult<String> {
    ctx.agent.clone().ok_or_else(|| {
        BusError::InvalidInput(
            "agent identity is required (pass ?agent=<name> or X-Bus-Agent header)".to_string(),
        )
    })
}

fn req_str<'a>(args: &'a Value, key: &str) -> BusResult<&'a str> {
    args.get(key)
        .and_then(|v| v.as_str())
        .ok_or_else(|| BusError::InvalidInput(format!("missing required string field '{key}'")))
}

fn opt_str<'a>(args: &'a Value, key: &str) -> Option<&'a str> {
    args.get(key).and_then(|v| v.as_str())
}

fn opt_i64(args: &Value, key: &str) -> Option<i64> {
    args.get(key).and_then(|v| v.as_i64())
}

pub async fn call_tool(state: &HubState, ctx: &McpContext, name: &str, args: Value) -> Value {
    match dispatch_tool(state, ctx, name, args).await {
        Ok(text) => tool_ok(text),
        Err(err) => tool_err(err),
    }
}

async fn dispatch_tool(
    state: &HubState,
    ctx: &McpContext,
    name: &str,
    args: Value,
) -> BusResult<String> {
    match name {
        "bus_send" => {
            let from = require_agent(ctx)?;
            let to = req_str(&args, "to")?.to_string();
            let body = req_str(&args, "body")?.to_string();
            let kind = match opt_str(&args, "kind") {
                Some(k) => MessageKind::from_str(k)?,
                None => MessageKind::Request,
            };
            let req = SendMessageRequest {
                from,
                to,
                kind,
                subject: opt_str(&args, "subject").unwrap_or("").to_string(),
                body,
                thread_id: opt_str(&args, "thread_id").map(|s| s.to_string()),
                reply_to: opt_i64(&args, "reply_to"),
                idempotency_key: opt_str(&args, "idempotency_key").map(|s| s.to_string()),
            };
            let res = state.send_and_publish(req).await?;
            Ok(serde_json::to_string_pretty(&res.message)?)
        }
        "bus_inbox" => {
            let agent = require_agent(ctx)?;
            let state_filter = match opt_str(&args, "state") {
                Some(s) => InboxState::from_str(s)?,
                None => InboxState::Queued,
            };
            let query = InboxQuery {
                state: state_filter,
                after_id: opt_i64(&args, "after_id").unwrap_or(0),
                thread_id: opt_str(&args, "thread_id").map(|s| s.to_string()),
                limit: opt_i64(&args, "limit").map(|v| v.max(1) as usize),
            };
            let res = state
                .db(move |s| {
                    s.touch_agent(&agent)?;
                    s.inbox(&agent, &query)
                })
                .await?;
            if res.messages.is_empty() {
                return Ok("No messages.".to_string());
            }
            let mut out = format!(
                "Messages: {} (has_more: {})\n\n",
                res.messages.len(),
                res.has_more
            );
            for (i, msg) in res.messages.iter().enumerate() {
                if i > 0 {
                    out.push_str("\n\n");
                }
                out.push_str(&fence_message(msg));
            }
            Ok(out)
        }
        "bus_ack" => {
            let agent = require_agent(ctx)?;
            let arr = args.get("ids").and_then(|v| v.as_array()).ok_or_else(|| {
                BusError::InvalidInput("missing required array 'ids'".to_string())
            })?;
            let mut ids = Vec::with_capacity(arr.len());
            for item in arr {
                let id = item.as_i64().ok_or_else(|| {
                    BusError::InvalidInput("each element of 'ids' must be an integer".to_string())
                })?;
                ids.push(id);
            }
            let acked = state.db(move |s| s.batch_ack(&agent, &ids)).await?;
            Ok(serde_json::to_string(&BatchAckResponse { acked })?)
        }
        "bus_wait" => {
            let agent = require_agent(ctx)?;
            let query = WaitQuery {
                after_id: opt_i64(&args, "after_id").unwrap_or(0),
                thread_id: opt_str(&args, "thread_id").map(|s| s.to_string()),
                timeout_sec: opt_i64(&args, "timeout_sec").map(|v| v.max(1) as u64),
                limit: None,
            };
            let res = state.wait_for_messages(agent, query).await?;
            if res.messages.is_empty() {
                return Ok(format!("No new messages (timed_out: {}).", res.timed_out));
            }
            let mut out = format!(
                "Received {} message(s) (timed_out: false):\n\n",
                res.messages.len()
            );
            for (i, msg) in res.messages.iter().enumerate() {
                if i > 0 {
                    out.push_str("\n\n");
                }
                out.push_str(&fence_message(msg));
            }
            Ok(out)
        }
        "bus_peers" => {
            let online_only = args
                .get("online_only")
                .and_then(|v| v.as_bool())
                .unwrap_or(false);
            let agents = state.db(move |s| s.list_agents(online_only)).await?;
            Ok(serde_json::to_string_pretty(&json!({ "agents": agents }))?)
        }
        "bus_artifact_put" => {
            let created_by = require_agent(ctx)?;
            let name = req_str(&args, "name")?.to_string();
            let content = req_str(&args, "content")?.to_string();
            let encoding = match opt_str(&args, "encoding") {
                Some(e) => ArtifactEncoding::from_str(e)?,
                None => ArtifactEncoding::Utf8,
            };
            let req = PutArtifactRequest {
                name,
                mime_type: opt_str(&args, "mime_type")
                    .unwrap_or("text/plain")
                    .to_string(),
                created_by,
                thread_id: opt_str(&args, "thread_id").map(|s| s.to_string()),
                message_id: opt_i64(&args, "message_id"),
                content,
                encoding,
            };
            let meta = state.db(move |s| s.put_artifact(&req)).await?;
            Ok(serde_json::to_string_pretty(&meta)?)
        }
        "bus_artifact_get" => {
            let id = opt_i64(&args, "id").ok_or_else(|| {
                BusError::InvalidInput("missing required integer 'id'".to_string())
            })?;
            let detail = state.db(move |s| s.get_artifact(id)).await?;
            Ok(serde_json::to_string_pretty(&detail)?)
        }
        "bus_artifact_list" => {
            let query = ListArtifactsQuery {
                thread_id: opt_str(&args, "thread_id").map(|s| s.to_string()),
                created_by: None,
                limit: opt_i64(&args, "limit").map(|v| v.max(1) as usize),
            };
            let artifacts = state.db(move |s| s.list_artifacts(&query)).await?;
            Ok(serde_json::to_string_pretty(
                &json!({ "artifacts": artifacts }),
            )?)
        }
        other => Err(BusError::InvalidInput(format!("unknown tool '{other}'"))),
    }
}
