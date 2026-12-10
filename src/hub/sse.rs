use std::convert::Infallible;
use std::time::Duration;

use axum::extract::{Query, State};
use axum::http::HeaderMap;
use axum::response::sse::{Event, KeepAlive, Sse};
use serde::Deserialize;
use tokio::sync::{broadcast, mpsc};
use tokio_stream::wrappers::ReceiverStream;
use tokio_stream::Stream;

use crate::config::{MAX_INBOX_LIMIT, SSE_KEEPALIVE_SEC};
use crate::error::BusResult;
use crate::hub::HubState;
use crate::model::{validate_agent_name, InboxQuery, InboxState, Message};

#[derive(Debug, Default, Deserialize)]
pub struct EventsQuery {
    #[serde(default)]
    pub agent: Option<String>,
    #[serde(default)]
    pub after_id: Option<i64>,
}

fn format_sse_event(msg: &Message) -> Option<Event> {
    let data = serde_json::to_string(msg).ok()?;
    Some(
        Event::default()
            .id(msg.id.to_string())
            .event("message")
            .data(data),
    )
}

pub async fn events(
    State(state): State<HubState>,
    headers: HeaderMap,
    Query(query): Query<EventsQuery>,
) -> BusResult<Sse<impl Stream<Item = Result<Event, Infallible>>>> {
    if let Some(ref agent) = query.agent {
        validate_agent_name(agent)?;
    }

    let header_after = headers
        .get("last-event-id")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<i64>().ok());

    let explicit_after = match (query.after_id, header_after) {
        (Some(a), Some(b)) => Some(a.max(b)),
        (Some(a), None) => Some(a),
        (None, Some(b)) => Some(b),
        (None, None) => None,
    };

    // Invariant: subscribe to broadcast BEFORE catching up from SQLite.
    let mut rx = state.subscribe();
    let (tx, out_rx) = mpsc::channel::<Result<Event, Infallible>>(128);
    let agent = query.agent;

    tokio::spawn(async move {
        let mut last_sent_id: i64 = explicit_after.unwrap_or(0);

        if let Some(start_after) = explicit_after {
            let mut cursor = start_after;
            loop {
                let agent_db = agent.clone();
                let batch = state
                    .db(move |s| s.list_events_after(agent_db.as_deref(), cursor, MAX_INBOX_LIMIT))
                    .await;
                let Ok(messages) = batch else {
                    break;
                };
                if messages.is_empty() {
                    break;
                }
                let count = messages.len();
                for msg in messages {
                    if msg.id > last_sent_id {
                        last_sent_id = msg.id;
                        cursor = msg.id;
                        if let Some(ev) = format_sse_event(&msg) {
                            if tx.send(Ok(ev)).await.is_err() {
                                return;
                            }
                        }
                    }
                }
                if count < MAX_INBOX_LIMIT {
                    break;
                }
            }
        } else if let Some(ref agent_name) = agent {
            let mut cursor = 0i64;
            loop {
                let agent_db = agent_name.clone();
                let batch = state
                    .db(move |s| {
                        s.touch_agent(&agent_db)?;
                        s.inbox(
                            &agent_db,
                            &InboxQuery {
                                state: InboxState::Queued,
                                after_id: cursor,
                                thread_id: None,
                                limit: Some(MAX_INBOX_LIMIT),
                            },
                        )
                    })
                    .await;
                let Ok(res) = batch else {
                    break;
                };
                if res.messages.is_empty() {
                    break;
                }
                for msg in res.messages {
                    if msg.id > last_sent_id {
                        last_sent_id = msg.id;
                        cursor = msg.id;
                        if let Some(ev) = format_sse_event(&msg) {
                            if tx.send(Ok(ev)).await.is_err() {
                                return;
                            }
                        }
                    }
                }
                if !res.has_more {
                    break;
                }
            }
        }

        loop {
            match rx.recv().await {
                Ok(msg) => {
                    let matches_agent = agent.as_deref().map(|a| msg.to == a).unwrap_or(true);
                    if !matches_agent || msg.id <= last_sent_id {
                        continue;
                    }
                    last_sent_id = msg.id;
                    if let Some(ev) = format_sse_event(&msg) {
                        if tx.send(Ok(ev)).await.is_err() {
                            return;
                        }
                    }
                }
                Err(broadcast::error::RecvError::Lagged(_)) => loop {
                    let agent_db = agent.clone();
                    let cursor = last_sent_id;
                    let batch = state
                        .db(move |s| {
                            s.list_events_after(agent_db.as_deref(), cursor, MAX_INBOX_LIMIT)
                        })
                        .await;
                    let Ok(messages) = batch else {
                        break;
                    };
                    if messages.is_empty() {
                        break;
                    }
                    let count = messages.len();
                    for msg in messages {
                        if msg.id > last_sent_id {
                            last_sent_id = msg.id;
                            if let Some(ev) = format_sse_event(&msg) {
                                if tx.send(Ok(ev)).await.is_err() {
                                    return;
                                }
                            }
                        }
                    }
                    if count < MAX_INBOX_LIMIT {
                        break;
                    }
                },
                Err(broadcast::error::RecvError::Closed) => break,
            }
        }
    });

    Ok(Sse::new(ReceiverStream::new(out_rx))
        .keep_alive(KeepAlive::new().interval(Duration::from_secs(SSE_KEEPALIVE_SEC))))
}
