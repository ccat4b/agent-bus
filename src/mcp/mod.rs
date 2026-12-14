pub mod handler;
pub mod tools;

use serde_json::{json, Value};

#[derive(Debug, Clone)]
pub struct McpContext {
    pub agent: Option<String>,
    pub harness: String,
    pub claude_channel: bool,
    pub client_version: Option<String>,
    pub instance_id: Option<String>,
}

pub fn ok_response(id: Value, result: Value) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "result": result
    })
}

pub fn error_response(id: Value, code: i64, message: impl Into<String>) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "error": {
            "code": code,
            "message": message.into()
        }
    })
}
