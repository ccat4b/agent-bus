use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::response::IntoResponse;
use axum::Json;

use crate::config::{
    client_js_sha256, CLIENT_JS, DEFAULT_BIND, INSTALL_PS1_TEMPLATE, INSTALL_SH_TEMPLATE,
    MIN_CLIENT_VERSION, PROTOCOL_VERSION, SETUP_MD_TEMPLATE, VERSION,
};
use crate::model::ClientManifest;

fn infer_hub_url(headers: &HeaderMap) -> String {
    let proto = headers
        .get("x-forwarded-proto")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.split(',').next())
        .map(str::trim)
        .filter(|s| *s == "http" || *s == "https")
        .unwrap_or("http");

    let host = headers
        .get("x-forwarded-host")
        .or_else(|| headers.get(header::HOST))
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(DEFAULT_BIND);

    format!("{proto}://{host}")
}

pub async fn manifest() -> Json<ClientManifest> {
    Json(ClientManifest {
        version: VERSION.to_string(),
        min_client_version: MIN_CLIENT_VERSION.to_string(),
        protocol_version: PROTOCOL_VERSION,
        filename: "abus.mjs".to_string(),
        size_bytes: CLIENT_JS.len(),
        sha256: client_js_sha256(),
    })
}

pub async fn client_js() -> impl IntoResponse {
    (
        StatusCode::OK,
        [(
            header::CONTENT_TYPE,
            HeaderValue::from_static("text/javascript; charset=utf-8"),
        )],
        CLIENT_JS,
    )
}

pub async fn install_sh(headers: HeaderMap) -> impl IntoResponse {
    let hub_url = infer_hub_url(&headers);
    let body = INSTALL_SH_TEMPLATE.replace("__HUB_URL__", &hub_url);
    (
        StatusCode::OK,
        [(
            header::CONTENT_TYPE,
            HeaderValue::from_static("text/x-shellscript; charset=utf-8"),
        )],
        body,
    )
}

pub async fn install_ps1(headers: HeaderMap) -> impl IntoResponse {
    let hub_url = infer_hub_url(&headers);
    let body = INSTALL_PS1_TEMPLATE.replace("__HUB_URL__", &hub_url);
    (
        StatusCode::OK,
        [(
            header::CONTENT_TYPE,
            HeaderValue::from_static("text/plain; charset=utf-8"),
        )],
        body,
    )
}

pub async fn setup_md(headers: HeaderMap) -> impl IntoResponse {
    let hub_url = infer_hub_url(&headers);
    let body = SETUP_MD_TEMPLATE
        .replace("__HUB_URL__", &hub_url)
        .replace("__VERSION__", VERSION)
        .replace("__SHA256__", &client_js_sha256());
    (
        StatusCode::OK,
        [(
            header::CONTENT_TYPE,
            HeaderValue::from_static("text/markdown; charset=utf-8"),
        )],
        body,
    )
}
