pub mod dist;
pub mod hooks;
pub mod mcp_http;
pub mod routes;
pub mod sse;

use std::time::Duration;

use axum::extract::{DefaultBodyLimit, Request};
use axum::http::HeaderValue;
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::Router;
use tokio::sync::broadcast;
use tokio::time::Instant;

use crate::config::{
    is_version_older, BROADCAST_CAPACITY, DEFAULT_WAIT_LIMIT, DEFAULT_WAIT_TIMEOUT_SEC,
    MAX_INBOX_LIMIT, MAX_WAIT_TIMEOUT_SEC, MIN_CLIENT_VERSION, PROTOCOL_VERSION,
    REAPER_INTERVAL_SEC, VERSION,
};
use crate::error::{BusError, BusResult};
use crate::model::{
    validate_agent_name, validate_thread_id, InboxQuery, InboxState, Message, OfflineResponse,
    SendMessageRequest, SendResult, WaitQuery, WaitResponse,
};
use crate::store::Store;

/// Shared state for the HTTP/SSE/MCP hub.
#[derive(Clone)]
pub struct HubState {
    store: Store,
    tx: broadcast::Sender<Message>,
}

impl HubState {
    pub fn new(store: Store) -> Self {
        let (tx, _) = broadcast::channel(BROADCAST_CAPACITY);
        Self { store, tx }
    }

    pub fn subscribe(&self) -> broadcast::Receiver<Message> {
        self.tx.subscribe()
    }

    pub fn publish(&self, msg: Message) {
        let _ = self.tx.send(msg);
    }

    /// Runs a synchronous SQLite closure on Tokio's blocking pool.
    pub async fn db<F, T>(&self, f: F) -> BusResult<T>
    where
        F: FnOnce(Store) -> BusResult<T> + Send + 'static,
        T: Send + 'static,
    {
        let store = self.store.clone();
        tokio::task::spawn_blocking(move || f(store))
            .await
            .map_err(|e| BusError::Internal(format!("blocking task join error: {e}")))?
    }

    /// Persists a message and broadcasts it if newly created (not an idempotent replay).
    pub async fn send_and_publish(&self, req: SendMessageRequest) -> BusResult<SendResult> {
        let res = self.db(move |s| s.send_message(&req)).await?;
        if res.created {
            self.publish(res.message.clone());
        }
        Ok(res)
    }

    /// Marks `agent` offline and broadcasts system FYI notices to recently collaborating peers.
    pub async fn mark_offline_and_notify(
        &self,
        agent: String,
        instance_id: Option<String>,
        reason: String,
    ) -> BusResult<OfflineResponse> {
        let agent_for_db = agent.clone();
        let (marked_offline, notifications) = self
            .db(move |s| s.mark_offline(&agent_for_db, instance_id.as_deref(), &reason))
            .await?;
        let mut notified_peers = Vec::with_capacity(notifications.len());
        for msg in notifications {
            notified_peers.push(msg.to.clone());
            self.publish(msg);
        }
        Ok(OfflineResponse {
            agent,
            marked_offline,
            notified_peers,
        })
    }

    /// Reaps agents whose heartbeats have expired and publishes offline notices.
    pub async fn reap_stale_and_notify(&self) -> BusResult<usize> {
        let notifications = self.db(|s| s.reap_stale_agents()).await?;
        let count = notifications.len();
        for msg in notifications {
            self.publish(msg);
        }
        Ok(count)
    }

    /// Spawns the periodic stale-agent reaper task.
    pub fn spawn_reaper(&self) -> tokio::task::JoinHandle<()> {
        let state = self.clone();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(REAPER_INTERVAL_SEC));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                interval.tick().await;
                match state.reap_stale_and_notify().await {
                    Ok(n) if n > 0 => {
                        tracing::info!(notifications = n, "reaped stale agents and notified peers");
                    }
                    Err(err) => {
                        tracing::warn!(error = %err, "stale-agent reaper failed");
                    }
                    _ => {}
                }
            }
        })
    }

    /// Race-free long-poll for queued messages addressed to `agent`.
    pub async fn wait_for_messages(
        &self,
        agent: String,
        query: WaitQuery,
    ) -> BusResult<WaitResponse> {
        validate_agent_name(&agent)?;
        if let Some(ref tid) = query.thread_id {
            validate_thread_id(tid)?;
        }

        let timeout_sec = query
            .timeout_sec
            .unwrap_or(DEFAULT_WAIT_TIMEOUT_SEC)
            .clamp(1, MAX_WAIT_TIMEOUT_SEC);
        let limit = query
            .limit
            .unwrap_or(DEFAULT_WAIT_LIMIT)
            .clamp(1, MAX_INBOX_LIMIT);
        let after_id = query.after_id;
        let thread_id = query.thread_id.clone();

        // Invariant: subscribe BEFORE querying SQLite so no message can slip through.
        let mut rx = self.subscribe();

        let agent_for_db = agent.clone();
        let thread_for_db = thread_id.clone();
        let initial = self
            .db(move |s| {
                s.touch_agent(&agent_for_db)?;
                s.inbox(
                    &agent_for_db,
                    &InboxQuery {
                        state: InboxState::Queued,
                        after_id,
                        thread_id: thread_for_db,
                        limit: Some(limit),
                    },
                )
            })
            .await?;

        if !initial.messages.is_empty() {
            return Ok(WaitResponse {
                messages: initial.messages,
                timed_out: false,
            });
        }

        let deadline = Instant::now() + Duration::from_secs(timeout_sec);
        loop {
            match tokio::time::timeout_at(deadline, rx.recv()).await {
                Err(_) => {
                    return Ok(WaitResponse {
                        messages: Vec::new(),
                        timed_out: true,
                    });
                }
                Ok(Ok(msg)) => {
                    let matches_agent = msg.to == agent;
                    let matches_after = msg.id > after_id;
                    let matches_thread = thread_id
                        .as_deref()
                        .map(|t| msg.thread_id == t)
                        .unwrap_or(true);
                    if !matches_agent || !matches_after || !matches_thread {
                        continue;
                    }
                    let agent_for_db = agent.clone();
                    let thread_for_db = thread_id.clone();
                    let fetched = self
                        .db(move |s| {
                            s.inbox(
                                &agent_for_db,
                                &InboxQuery {
                                    state: InboxState::Queued,
                                    after_id,
                                    thread_id: thread_for_db,
                                    limit: Some(limit),
                                },
                            )
                        })
                        .await?;
                    if !fetched.messages.is_empty() {
                        return Ok(WaitResponse {
                            messages: fetched.messages,
                            timed_out: false,
                        });
                    }
                }
                Ok(Err(broadcast::error::RecvError::Lagged(_))) => {
                    let agent_for_db = agent.clone();
                    let thread_for_db = thread_id.clone();
                    let fetched = self
                        .db(move |s| {
                            s.inbox(
                                &agent_for_db,
                                &InboxQuery {
                                    state: InboxState::Queued,
                                    after_id,
                                    thread_id: thread_for_db,
                                    limit: Some(limit),
                                },
                            )
                        })
                        .await?;
                    if !fetched.messages.is_empty() {
                        return Ok(WaitResponse {
                            messages: fetched.messages,
                            timed_out: false,
                        });
                    }
                }
                Ok(Err(broadcast::error::RecvError::Closed)) => {
                    return Ok(WaitResponse {
                        messages: Vec::new(),
                        timed_out: true,
                    });
                }
            }
        }
    }
}

async fn version_middleware(req: Request, next: Next) -> Response {
    let path = req.uri().path();
    let exempt =
        path == "/" || path == "/health" || path == "/setup" || path.starts_with("/client/");

    if !exempt {
        if let Some(cv) = req
            .headers()
            .get("x-bus-client-version")
            .and_then(|v| v.to_str().ok())
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            if is_version_older(cv, MIN_CLIENT_VERSION) {
                let mut resp = BusError::UpgradeRequired(format!(
                    "client version {cv} is below minimum supported {MIN_CLIENT_VERSION}"
                ))
                .into_response();
                attach_version_headers(&mut resp);
                return resp;
            }
        }
    }

    let mut resp = next.run(req).await;
    attach_version_headers(&mut resp);
    resp
}

fn attach_version_headers(resp: &mut Response) {
    let headers = resp.headers_mut();
    headers.insert("x-bus-version", HeaderValue::from_static(VERSION));
    headers.insert("x-bus-client-version", HeaderValue::from_static(VERSION));
    headers.insert(
        "x-bus-min-client-version",
        HeaderValue::from_static(MIN_CLIENT_VERSION),
    );
    if let Ok(pv) = HeaderValue::from_str(&PROTOCOL_VERSION.to_string()) {
        headers.insert("x-bus-protocol-version", pv);
    }
}

/// Builds the complete Axum router for `abus-hub serve`.
pub fn router(state: HubState) -> Router {
    let artifact_routes = Router::new()
        .route(
            "/v1/artifacts",
            post(routes::put_artifact).get(routes::list_artifacts),
        )
        .layer(DefaultBodyLimit::max(16 * 1024 * 1024));

    Router::new()
        .route("/", get(dist::setup_md))
        .route("/health", get(routes::health))
        .route("/setup", get(dist::setup_md))
        .route("/client/manifest.json", get(dist::manifest))
        .route("/client/abus.mjs", get(dist::client_js))
        .route("/client/install.sh", get(dist::install_sh))
        .route("/client/install.ps1", get(dist::install_ps1))
        .route("/v1/agents/register", post(routes::register_agent))
        .route("/v1/agents/{name}/heartbeat", post(routes::heartbeat))
        .route("/v1/agents/{name}/offline", post(routes::offline))
        .route("/v1/agents", get(routes::list_agents))
        .route("/v1/messages", post(routes::send_message))
        .route("/v1/messages/{id}", get(routes::get_message))
        .route("/v1/messages/{id}/ack", post(routes::ack_message))
        .route("/v1/inbox/{agent}", get(routes::inbox))
        .route("/v1/inbox/{agent}/ack", post(routes::batch_ack))
        .route("/v1/wait/{agent}", get(routes::wait))
        .route("/v1/events", get(sse::events))
        .route(
            "/v1/hooks/antigravity/{agent}",
            post(hooks::antigravity_hook),
        )
        .route("/v1/artifacts/{id}", get(routes::get_artifact))
        .route(
            "/mcp",
            post(mcp_http::handle_post).get(mcp_http::handle_get),
        )
        .merge(artifact_routes)
        .layer(middleware::from_fn(version_middleware))
        .with_state(state)
}
