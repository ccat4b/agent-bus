use axum::extract::{Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde::Deserialize;
use serde_json::Value;

use crate::hub::HubState;
use crate::mcp::handler::handle_jsonrpc;
use crate::mcp::McpContext;

#[derive(Debug, Default, Deserialize)]
pub struct McpQuery {
    #[serde(default)]
    pub agent: Option<String>,
    #[serde(default)]
    pub harness: Option<String>,
    #[serde(default)]
    pub claude_channel: bool,
    #[serde(default)]
    pub instance_id: Option<String>,
}

pub async fn handle_post(
    State(state): State<HubState>,
    headers: HeaderMap,
    Query(query): Query<McpQuery>,
    Json(payload): Json<Value>,
) -> Response {
    let header_agent = headers
        .get("x-bus-agent")
        .and_then(|v| v.to_str().ok())
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());

    let client_version = headers
        .get("x-bus-client-version")
        .and_then(|v| v.to_str().ok())
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());

    let ctx = McpContext {
        agent: query.agent.or(header_agent),
        harness: query.harness.unwrap_or_else(|| "mcp-http".to_string()),
        claude_channel: query.claude_channel,
        client_version,
        instance_id: query.instance_id,
    };

    match handle_jsonrpc(&state, &ctx, payload).await {
        Some(resp) => (StatusCode::OK, Json(resp)).into_response(),
        None => StatusCode::ACCEPTED.into_response(),
    }
}

pub async fn handle_get() -> StatusCode {
    StatusCode::METHOD_NOT_ALLOWED
}
