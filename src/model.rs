use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::config::{MAX_ARTIFACT_BYTES, MAX_BODY_BYTES, MAX_SUBJECT_BYTES};
use crate::error::{BusError, BusResult};

/// Validates an agent slug: `^[a-z0-9][a-z0-9._-]{0,63}$`.
pub fn validate_agent_name(name: &str) -> BusResult<()> {
    let bytes = name.as_bytes();
    if bytes.is_empty() || bytes.len() > 64 {
        return Err(BusError::InvalidInput(format!(
            "agent name '{name}' must be 1..=64 ASCII characters"
        )));
    }
    if !matches!(bytes[0], b'a'..=b'z' | b'0'..=b'9') {
        return Err(BusError::InvalidInput(format!(
            "agent name '{name}' must start with [a-z0-9]"
        )));
    }
    for &b in bytes {
        if !matches!(b, b'a'..=b'z' | b'0'..=b'9' | b'.' | b'_' | b'-') {
            return Err(BusError::InvalidInput(format!(
                "agent name '{name}' may only contain [a-z0-9._-]"
            )));
        }
    }
    Ok(())
}

/// Validates a thread ID: 1..=128 printable non-whitespace ASCII characters.
pub fn validate_thread_id(thread_id: &str) -> BusResult<()> {
    let bytes = thread_id.as_bytes();
    if bytes.is_empty() || bytes.len() > 128 {
        return Err(BusError::InvalidInput(
            "thread_id must be 1..=128 ASCII characters".to_string(),
        ));
    }
    if bytes.iter().any(|&b| !(0x21..=0x7E).contains(&b)) {
        return Err(BusError::InvalidInput(
            "thread_id must contain only printable non-whitespace ASCII".to_string(),
        ));
    }
    Ok(())
}

/// Validates an idempotency key: 1..=128 printable non-whitespace ASCII characters.
pub fn validate_idempotency_key(key: &str) -> BusResult<()> {
    let bytes = key.as_bytes();
    if bytes.is_empty() || bytes.len() > 128 {
        return Err(BusError::InvalidInput(
            "idempotency_key must be 1..=128 ASCII characters".to_string(),
        ));
    }
    if bytes.iter().any(|&b| !(0x21..=0x7E).contains(&b)) {
        return Err(BusError::InvalidInput(
            "idempotency_key must contain only printable non-whitespace ASCII".to_string(),
        ));
    }
    Ok(())
}

/// Validates a message subject (<= 200 UTF-8 bytes).
pub fn validate_subject(subject: &str) -> BusResult<()> {
    if subject.len() > MAX_SUBJECT_BYTES {
        return Err(BusError::PayloadTooLarge(format!(
            "subject exceeds {MAX_SUBJECT_BYTES} bytes"
        )));
    }
    Ok(())
}

/// Validates a message body (1..=65536 UTF-8 bytes).
pub fn validate_body(body: &str) -> BusResult<()> {
    if body.is_empty() {
        return Err(BusError::InvalidInput(
            "message body cannot be empty".to_string(),
        ));
    }
    if body.len() > MAX_BODY_BYTES {
        return Err(BusError::PayloadTooLarge(format!(
            "message body exceeds {MAX_BODY_BYTES} bytes (use an artifact instead)"
        )));
    }
    Ok(())
}

/// Validates an artifact name (1..=255 bytes, no path separators or NUL).
pub fn validate_artifact_name(name: &str) -> BusResult<()> {
    if name.is_empty() || name.len() > 255 {
        return Err(BusError::InvalidInput(
            "artifact name must be 1..=255 bytes".to_string(),
        ));
    }
    if name.contains('/') || name.contains('\\') || name.contains('\0') || name.contains("..") {
        return Err(BusError::InvalidInput(
            "artifact name must not contain path separators, '..', or NUL".to_string(),
        ));
    }
    Ok(())
}

/// Validates decoded artifact byte size (<= 10 MiB).
pub fn validate_artifact_size(len: usize) -> BusResult<()> {
    if len > MAX_ARTIFACT_BYTES {
        return Err(BusError::PayloadTooLarge(format!(
            "artifact content exceeds {MAX_ARTIFACT_BYTES} bytes"
        )));
    }
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MessageKind {
    #[default]
    Request,
    Reply,
    Fyi,
}

impl MessageKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Request => "request",
            Self::Reply => "reply",
            Self::Fyi => "fyi",
        }
    }
}

impl fmt::Display for MessageKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for MessageKind {
    type Err = BusError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "request" => Ok(Self::Request),
            "reply" => Ok(Self::Reply),
            "fyi" => Ok(Self::Fyi),
            other => Err(BusError::InvalidInput(format!(
                "invalid message kind '{other}' (expected request|reply|fyi)"
            ))),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum InboxState {
    #[default]
    Queued,
    Acked,
    All,
}

impl InboxState {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::Acked => "acked",
            Self::All => "all",
        }
    }
}

impl fmt::Display for InboxState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for InboxState {
    type Err = BusError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "queued" => Ok(Self::Queued),
            "acked" => Ok(Self::Acked),
            "all" => Ok(Self::All),
            other => Err(BusError::InvalidInput(format!(
                "invalid inbox state '{other}' (expected queued|acked|all)"
            ))),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ArtifactEncoding {
    #[default]
    Utf8,
    Base64,
}

impl ArtifactEncoding {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Utf8 => "utf8",
            Self::Base64 => "base64",
        }
    }
}

impl FromStr for ArtifactEncoding {
    type Err = BusError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "utf8" => Ok(Self::Utf8),
            "base64" => Ok(Self::Base64),
            other => Err(BusError::InvalidInput(format!(
                "invalid encoding '{other}' (expected utf8|base64)"
            ))),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HealthResponse {
    pub status: String,
    pub version: String,
    pub protocol_version: u32,
    pub client_version: String,
    pub min_client_version: String,
    pub db_ok: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClientManifest {
    pub version: String,
    pub min_client_version: String,
    pub protocol_version: u32,
    pub filename: String,
    pub size_bytes: usize,
    pub sha256: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PruneStats {
    pub deleted_messages: usize,
    pub deleted_artifacts: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentInfo {
    pub name: String,
    pub harness: String,
    pub status: String,
    pub capabilities: Value,
    pub registered_at_ms: i64,
    pub last_seen_ms: i64,
    pub online: bool,
    pub unread_count: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RegisterAgentRequest {
    pub name: String,
    #[serde(default = "default_harness")]
    pub harness: String,
    #[serde(default = "default_status")]
    pub status: String,
    #[serde(default = "default_capabilities")]
    pub capabilities: Value,
    #[serde(default)]
    pub instance_id: Option<String>,
    #[serde(default)]
    pub auto_suffix: bool,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct HeartbeatRequest {
    #[serde(default)]
    pub harness: Option<String>,
    #[serde(default)]
    pub status: Option<String>,
    #[serde(default)]
    pub instance_id: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct OfflineRequest {
    #[serde(default)]
    pub instance_id: Option<String>,
    #[serde(default)]
    pub reason: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OfflineResponse {
    pub agent: String,
    pub marked_offline: bool,
    pub notified_peers: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentsResponse {
    pub agents: Vec<AgentInfo>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Message {
    pub id: i64,
    pub thread_id: String,
    pub reply_to: Option<i64>,
    pub from: String,
    pub to: String,
    pub kind: MessageKind,
    pub subject: String,
    pub body: String,
    pub hop_count: i64,
    pub idempotency_key: Option<String>,
    pub created_at_ms: i64,
    pub acked_at_ms: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SendMessageRequest {
    pub from: String,
    pub to: String,
    #[serde(default)]
    pub kind: MessageKind,
    #[serde(default)]
    pub subject: String,
    pub body: String,
    #[serde(default)]
    pub thread_id: Option<String>,
    #[serde(default)]
    pub reply_to: Option<i64>,
    #[serde(default)]
    pub idempotency_key: Option<String>,
}

#[derive(Debug, Clone)]
pub struct SendResult {
    pub message: Message,
    pub created: bool,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct InboxQuery {
    #[serde(default)]
    pub state: InboxState,
    #[serde(default)]
    pub after_id: i64,
    #[serde(default)]
    pub thread_id: Option<String>,
    #[serde(default)]
    pub limit: Option<usize>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InboxResponse {
    pub messages: Vec<Message>,
    pub has_more: bool,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct AckMessageRequest {
    #[serde(default)]
    pub agent: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BatchAckRequest {
    pub ids: Vec<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BatchAckResponse {
    pub acked: usize,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct WaitQuery {
    #[serde(default)]
    pub after_id: i64,
    #[serde(default)]
    pub thread_id: Option<String>,
    #[serde(default)]
    pub timeout_sec: Option<u64>,
    #[serde(default)]
    pub limit: Option<usize>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WaitResponse {
    pub messages: Vec<Message>,
    pub timed_out: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ArtifactMeta {
    pub id: i64,
    pub name: String,
    pub mime_type: String,
    pub created_by: String,
    pub thread_id: Option<String>,
    pub message_id: Option<i64>,
    pub size_bytes: i64,
    pub created_at_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PutArtifactRequest {
    pub name: String,
    #[serde(default = "default_mime_type")]
    pub mime_type: String,
    pub created_by: String,
    #[serde(default)]
    pub thread_id: Option<String>,
    #[serde(default)]
    pub message_id: Option<i64>,
    pub content: String,
    #[serde(default)]
    pub encoding: ArtifactEncoding,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ArtifactDetail {
    pub meta: ArtifactMeta,
    pub content: String,
    pub encoding: ArtifactEncoding,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ArtifactsResponse {
    pub artifacts: Vec<ArtifactMeta>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ListArtifactsQuery {
    #[serde(default)]
    pub thread_id: Option<String>,
    #[serde(default)]
    pub created_by: Option<String>,
    #[serde(default)]
    pub limit: Option<usize>,
}

fn default_harness() -> String {
    "unknown".to_string()
}

fn default_status() -> String {
    "online".to_string()
}

fn default_capabilities() -> Value {
    Value::Object(serde_json::Map::new())
}

fn default_mime_type() -> String {
    "text/plain".to_string()
}

fn escape_xml_attr(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '"' => out.push_str("&quot;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '\n' | '\r' => out.push(' '),
            other => out.push(other),
        }
    }
    out
}

/// Escapes any case-insensitive `</bus-message` occurrence inside body text so
/// peer content cannot break out of its `<bus-message>` data fence.
fn escape_closing_fence(body: &str) -> String {
    const NEEDLE: &str = "</bus-message";
    let lower = body.to_ascii_lowercase();
    if !lower.contains(NEEDLE) {
        return body.to_string();
    }
    let mut out = String::with_capacity(body.len() + 16);
    let mut cursor = 0;
    while let Some(rel) = lower[cursor..].find(NEEDLE) {
        let idx = cursor + rel;
        out.push_str(&body[cursor..idx]);
        out.push_str("&lt;");
        // Copy `/bus-message` preserving original casing after `<`
        out.push_str(&body[idx + 1..idx + NEEDLE.len()]);
        cursor = idx + NEEDLE.len();
    }
    out.push_str(&body[cursor..]);
    out
}

/// Wraps a message in a pure-data XML fence for LLM consumption.
pub fn fence_message(msg: &Message) -> String {
    let subject = escape_xml_attr(&msg.subject);
    let safe_body = escape_closing_fence(&msg.body);
    format!(
        "<bus-message id=\"{}\" from=\"{}\" to=\"{}\" kind=\"{}\" thread_id=\"{}\" hop_count=\"{}\" subject=\"{}\">\n{}\n</bus-message>",
        msg.id, msg.from, msg.to, msg.kind, msg.thread_id, msg.hop_count, subject, safe_body
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn agent_slug_validation() {
        assert!(validate_agent_name("devbox-claude").is_ok());
        assert!(validate_agent_name("mac.antigravity_1").is_ok());
        assert!(validate_agent_name("a").is_ok());
        assert!(validate_agent_name("").is_err());
        assert!(validate_agent_name("DevBox").is_err());
        assert!(validate_agent_name("-bad").is_err());
        assert!(validate_agent_name("mac/claude").is_err());
        assert!(validate_agent_name(&"a".repeat(65)).is_err());
    }

    #[test]
    fn fence_escapes_closing_tag_case_insensitively() {
        let msg = Message {
            id: 7,
            thread_id: "t-7".to_string(),
            reply_to: None,
            from: "peer-a".to_string(),
            to: "peer-b".to_string(),
            kind: MessageKind::Request,
            subject: "Quote \"<test>\"".to_string(),
            body: "hello </BuS-MeSsAgE> inject </bus-message>".to_string(),
            hop_count: 0,
            idempotency_key: None,
            created_at_ms: 1,
            acked_at_ms: None,
        };
        let fenced = fence_message(&msg);
        assert!(fenced.contains("subject=\"Quote &quot;&lt;test&gt;&quot;\""));
        assert!(fenced.contains("&lt;/BuS-MeSsAgE>"));
        assert!(fenced.contains("&lt;/bus-message>"));
        assert_eq!(fenced.matches("</bus-message>").count(), 1);
    }
}
