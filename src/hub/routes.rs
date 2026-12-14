use axum::extract::{Path, Query, State};
use axum::http::{header, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde::Deserialize;

use crate::config::{MIN_CLIENT_VERSION, PROTOCOL_VERSION, VERSION};
use crate::error::BusResult;
use crate::hub::HubState;
use crate::model::{
    AckMessageRequest, AgentsResponse, ArtifactsResponse, BatchAckRequest, BatchAckResponse,
    HealthResponse, HeartbeatRequest, InboxQuery, ListArtifactsQuery, OfflineRequest,
    PutArtifactRequest, RegisterAgentRequest, SendMessageRequest, WaitQuery,
};

#[derive(Debug, Default, Deserialize)]
pub struct ListAgentsQuery {
    #[serde(default)]
    pub online_only: bool,
}

#[derive(Debug, Default, Deserialize)]
pub struct GetArtifactQuery {
    #[serde(default)]
    pub raw: bool,
}

pub async fn health(State(state): State<HubState>) -> BusResult<Json<HealthResponse>> {
    let db_ok = state.db(|s| s.health_check()).await?;
    Ok(Json(HealthResponse {
        status: if db_ok { "ok" } else { "degraded" }.to_string(),
        version: VERSION.to_string(),
        protocol_version: PROTOCOL_VERSION,
        client_version: VERSION.to_string(),
        min_client_version: MIN_CLIENT_VERSION.to_string(),
        db_ok,
    }))
}

pub async fn register_agent(
    State(state): State<HubState>,
    Json(req): Json<RegisterAgentRequest>,
) -> BusResult<impl IntoResponse> {
    let info = state.db(move |s| s.register_agent(&req)).await?;
    Ok((StatusCode::OK, Json(info)))
}

pub async fn heartbeat(
    State(state): State<HubState>,
    Path(name): Path<String>,
    body: Option<Json<HeartbeatRequest>>,
) -> BusResult<impl IntoResponse> {
    let req = body.map(|Json(b)| b).unwrap_or_default();
    let info = state.db(move |s| s.heartbeat(&name, &req)).await?;
    Ok((StatusCode::OK, Json(info)))
}

pub async fn offline(
    State(state): State<HubState>,
    Path(name): Path<String>,
    body: Option<Json<OfflineRequest>>,
) -> BusResult<impl IntoResponse> {
    let req = body.map(|Json(b)| b).unwrap_or_default();
    let reason = req.reason.unwrap_or_else(|| "graceful exit".to_string());
    let resp = state
        .mark_offline_and_notify(name, req.instance_id, reason)
        .await?;
    Ok((StatusCode::OK, Json(resp)))
}

pub async fn list_agents(
    State(state): State<HubState>,
    Query(query): Query<ListAgentsQuery>,
) -> BusResult<Json<AgentsResponse>> {
    let agents = state.db(move |s| s.list_agents(query.online_only)).await?;
    Ok(Json(AgentsResponse { agents }))
}

pub async fn send_message(
    State(state): State<HubState>,
    Json(req): Json<SendMessageRequest>,
) -> BusResult<impl IntoResponse> {
    let res = state.send_and_publish(req).await?;
    let status = if res.created {
        StatusCode::CREATED
    } else {
        StatusCode::OK
    };
    Ok((status, Json(res.message)))
}

pub async fn get_message(
    State(state): State<HubState>,
    Path(id): Path<i64>,
) -> BusResult<impl IntoResponse> {
    let msg = state.db(move |s| s.get_message(id)).await?;
    Ok((StatusCode::OK, Json(msg)))
}

pub async fn inbox(
    State(state): State<HubState>,
    Path(agent): Path<String>,
    Query(query): Query<InboxQuery>,
) -> BusResult<impl IntoResponse> {
    let res = state
        .db(move |s| {
            s.touch_agent(&agent)?;
            s.inbox(&agent, &query)
        })
        .await?;
    Ok((StatusCode::OK, Json(res)))
}

pub async fn ack_message(
    State(state): State<HubState>,
    Path(id): Path<i64>,
    body: Option<Json<AckMessageRequest>>,
) -> BusResult<impl IntoResponse> {
    let agent = body.and_then(|Json(b)| b.agent);
    let msg = state
        .db(move |s| s.ack_message(id, agent.as_deref()))
        .await?;
    Ok((StatusCode::OK, Json(msg)))
}

pub async fn batch_ack(
    State(state): State<HubState>,
    Path(agent): Path<String>,
    Json(req): Json<BatchAckRequest>,
) -> BusResult<Json<BatchAckResponse>> {
    let acked = state.db(move |s| s.batch_ack(&agent, &req.ids)).await?;
    Ok(Json(BatchAckResponse { acked }))
}

pub async fn wait(
    State(state): State<HubState>,
    Path(agent): Path<String>,
    Query(query): Query<WaitQuery>,
) -> BusResult<impl IntoResponse> {
    let res = state.wait_for_messages(agent, query).await?;
    Ok((StatusCode::OK, Json(res)))
}

pub async fn put_artifact(
    State(state): State<HubState>,
    Json(req): Json<PutArtifactRequest>,
) -> BusResult<impl IntoResponse> {
    let meta = state.db(move |s| s.put_artifact(&req)).await?;
    Ok((StatusCode::CREATED, Json(meta)))
}

pub async fn list_artifacts(
    State(state): State<HubState>,
    Query(query): Query<ListArtifactsQuery>,
) -> BusResult<Json<ArtifactsResponse>> {
    let artifacts = state.db(move |s| s.list_artifacts(&query)).await?;
    Ok(Json(ArtifactsResponse { artifacts }))
}

pub async fn get_artifact(
    State(state): State<HubState>,
    Path(id): Path<i64>,
    Query(query): Query<GetArtifactQuery>,
) -> BusResult<Response> {
    if query.raw {
        let (meta, bytes) = state.db(move |s| s.get_artifact_raw(id)).await?;
        let content_type = HeaderValue::from_str(&meta.mime_type)
            .unwrap_or_else(|_| HeaderValue::from_static("application/octet-stream"));
        Ok((
            StatusCode::OK,
            [(header::CONTENT_TYPE, content_type)],
            bytes,
        )
            .into_response())
    } else {
        let detail = state.db(move |s| s.get_artifact(id)).await?;
        Ok((StatusCode::OK, Json(detail)).into_response())
    }
}
