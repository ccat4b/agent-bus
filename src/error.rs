use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Unified error type for `agent-bus`.
#[derive(Debug, Error)]
pub enum BusError {
    #[error("invalid input: {0}")]
    InvalidInput(String),

    #[error("not found: {0}")]
    NotFound(String),

    #[error("forbidden: {0}")]
    Forbidden(String),

    #[error("hop limit exceeded: {0}")]
    HopLimitExceeded(String),

    #[error("payload too large: {0}")]
    PayloadTooLarge(String),

    #[error("client upgrade required: {0}")]
    UpgradeRequired(String),

    #[error("timeout: {0}")]
    Timeout(String),

    #[error("storage error: {0}")]
    Storage(String),

    #[error("internal error: {0}")]
    Internal(String),
}

pub type BusResult<T> = Result<T, BusError>;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ErrorBody {
    pub code: String,
    pub message: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ErrorEnvelope {
    pub error: ErrorBody,
}

impl BusError {
    pub fn code(&self) -> &'static str {
        match self {
            Self::InvalidInput(_) => "INVALID_INPUT",
            Self::NotFound(_) => "NOT_FOUND",
            Self::Forbidden(_) => "FORBIDDEN",
            Self::HopLimitExceeded(_) => "HOP_LIMIT_EXCEEDED",
            Self::PayloadTooLarge(_) => "PAYLOAD_TOO_LARGE",
            Self::UpgradeRequired(_) => "CLIENT_UPGRADE_REQUIRED",
            Self::Timeout(_) => "TIMEOUT",
            Self::Storage(_) | Self::Internal(_) => "INTERNAL_ERROR",
        }
    }

    pub fn http_status(&self) -> StatusCode {
        match self {
            Self::InvalidInput(_) => StatusCode::BAD_REQUEST,
            Self::NotFound(_) => StatusCode::NOT_FOUND,
            Self::Forbidden(_) => StatusCode::FORBIDDEN,
            Self::HopLimitExceeded(_) => StatusCode::CONFLICT,
            Self::PayloadTooLarge(_) => StatusCode::PAYLOAD_TOO_LARGE,
            Self::UpgradeRequired(_) => StatusCode::UPGRADE_REQUIRED,
            Self::Timeout(_) => StatusCode::REQUEST_TIMEOUT,
            Self::Storage(_) | Self::Internal(_) => StatusCode::INTERNAL_SERVER_ERROR,
        }
    }

    pub fn jsonrpc_code(&self) -> i64 {
        match self {
            Self::InvalidInput(_) | Self::PayloadTooLarge(_) => -32602,
            Self::NotFound(_) => -32004,
            Self::Forbidden(_) => -32003,
            Self::HopLimitExceeded(_) => -32009,
            Self::UpgradeRequired(_) => -32026,
            Self::Timeout(_) => -32000,
            Self::Storage(_) | Self::Internal(_) => -32603,
        }
    }

    pub fn cli_exit_code(&self) -> u8 {
        match self {
            Self::InvalidInput(_) | Self::PayloadTooLarge(_) => 2,
            Self::NotFound(_) => 3,
            Self::Forbidden(_) => 4,
            Self::HopLimitExceeded(_) => 5,
            Self::UpgradeRequired(_) => 6,
            Self::Timeout(_) => 124,
            Self::Storage(_) | Self::Internal(_) => 1,
        }
    }
}

impl IntoResponse for BusError {
    fn into_response(self) -> Response {
        let status = self.http_status();
        let envelope = ErrorEnvelope {
            error: ErrorBody {
                code: self.code().to_string(),
                message: self.to_string(),
            },
        };
        (status, Json(envelope)).into_response()
    }
}

impl From<rusqlite::Error> for BusError {
    fn from(err: rusqlite::Error) -> Self {
        Self::Storage(err.to_string())
    }
}

impl From<std::io::Error> for BusError {
    fn from(err: std::io::Error) -> Self {
        Self::Internal(err.to_string())
    }
}

impl From<serde_json::Error> for BusError {
    fn from(err: serde_json::Error) -> Self {
        Self::InvalidInput(format!("JSON error: {err}"))
    }
}
