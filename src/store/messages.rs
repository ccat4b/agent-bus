use std::str::FromStr;

use rusqlite::{params, OptionalExtension, Row, TransactionBehavior};

use crate::config::{now_ms, DEFAULT_INBOX_LIMIT, MAX_INBOX_LIMIT};
use crate::error::{BusError, BusResult};
use crate::model::{
    validate_agent_name, validate_body, validate_idempotency_key, validate_subject,
    validate_thread_id, InboxQuery, InboxResponse, InboxState, Message, MessageKind, PruneStats,
    SendMessageRequest, SendResult,
};
use crate::store::Store;

const MESSAGE_SELECT_COLS: &str =
    "id, thread_id, reply_to, from_agent, to_agent, kind, subject, body, hop_count, idempotency_key, created_at_ms, acked_at_ms";

fn row_to_message(row: &Row<'_>) -> rusqlite::Result<Message> {
    let kind_raw: String = row.get(5)?;
    let kind = MessageKind::from_str(&kind_raw).unwrap_or(MessageKind::Request);
    Ok(Message {
        id: row.get(0)?,
        thread_id: row.get(1)?,
        reply_to: row.get(2)?,
        from: row.get(3)?,
        to: row.get(4)?,
        kind,
        subject: row.get(6)?,
        body: row.get(7)?,
        hop_count: row.get(8)?,
        idempotency_key: row.get(9)?,
        created_at_ms: row.get(10)?,
        acked_at_ms: row.get(11)?,
    })
}

impl Store {
    pub fn send_message(&self, req: &SendMessageRequest) -> BusResult<SendResult> {
        validate_agent_name(&req.from)?;
        validate_agent_name(&req.to)?;
        validate_subject(&req.subject)?;
        validate_body(&req.body)?;
        if let Some(ref tid) = req.thread_id {
            validate_thread_id(tid)?;
        }
        if let Some(ref key) = req.idempotency_key {
            validate_idempotency_key(key)?;
        }

        let now = now_ms();
        let mut conn = self.lock_conn()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;

        // Idempotency check
        if let Some(ref key) = req.idempotency_key {
            let existing: Option<Message> = tx
                .query_row(
                    &format!(
                        "SELECT {MESSAGE_SELECT_COLS} FROM messages WHERE from_agent = ?1 AND idempotency_key = ?2"
                    ),
                    params![req.from, key],
                    row_to_message,
                )
                .optional()?;
            if let Some(message) = existing {
                tx.commit()?;
                return Ok(SendResult {
                    message,
                    created: false,
                });
            }
        }

        // Resolve parent thread if reply_to is set
        let mut effective_thread = req.thread_id.clone();
        if let Some(parent_id) = req.reply_to {
            let parent_thread: Option<String> = tx
                .query_row(
                    "SELECT thread_id FROM messages WHERE id = ?1",
                    params![parent_id],
                    |row| row.get(0),
                )
                .optional()?;
            let parent_thread = parent_thread.ok_or_else(|| {
                BusError::NotFound(format!("reply_to message {parent_id} not found"))
            })?;
            if effective_thread.is_none() {
                effective_thread = Some(parent_thread);
            }
        }

        // Compute hop_count and enforce anti-loop limit
        let hop_count: i64 = if let Some(ref tid) = effective_thread {
            let count: i64 = tx.query_row(
                "SELECT COUNT(*) FROM messages WHERE thread_id = ?1",
                params![tid],
                |row| row.get(0),
            )?;
            if count > self.max_hops {
                return Err(BusError::HopLimitExceeded(format!(
                    "thread '{tid}' exceeded max_hops ({})",
                    self.max_hops
                )));
            }
            count
        } else {
            0
        };

        let initial_thread = effective_thread.as_deref().unwrap_or("");
        tx.execute(
            "INSERT INTO messages
                (thread_id, reply_to, from_agent, to_agent, kind, subject, body, hop_count, idempotency_key, created_at_ms, acked_at_ms)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, NULL)",
            params![
                initial_thread,
                req.reply_to,
                req.from,
                req.to,
                req.kind.as_str(),
                req.subject,
                req.body,
                hop_count,
                req.idempotency_key,
                now,
            ],
        )?;
        let id = tx.last_insert_rowid();

        let thread_id = match effective_thread {
            Some(tid) => tid,
            None => {
                let generated = format!("t-{id}");
                tx.execute(
                    "UPDATE messages SET thread_id = ?1 WHERE id = ?2",
                    params![generated, id],
                )?;
                generated
            }
        };

        // Touch sender presence
        tx.execute(
            "INSERT INTO agents (name, harness, status, capabilities_json, instance_id, registered_at_ms, last_seen_ms)
             VALUES (?1, 'unknown', 'online', '{}', NULL, ?2, ?2)
             ON CONFLICT(name) DO UPDATE SET
                 status = 'online',
                 last_seen_ms = ?2",
            params![req.from, now],
        )?;

        tx.commit()?;

        let message = Message {
            id,
            thread_id,
            reply_to: req.reply_to,
            from: req.from.clone(),
            to: req.to.clone(),
            kind: req.kind,
            subject: req.subject.clone(),
            body: req.body.clone(),
            hop_count,
            idempotency_key: req.idempotency_key.clone(),
            created_at_ms: now,
            acked_at_ms: None,
        };

        Ok(SendResult {
            message,
            created: true,
        })
    }

    pub fn get_message(&self, id: i64) -> BusResult<Message> {
        let conn = self.lock_conn()?;
        conn.query_row(
            &format!("SELECT {MESSAGE_SELECT_COLS} FROM messages WHERE id = ?1"),
            params![id],
            row_to_message,
        )
        .optional()?
        .ok_or_else(|| BusError::NotFound(format!("message {id} not found")))
    }

    pub fn inbox(&self, agent: &str, query: &InboxQuery) -> BusResult<InboxResponse> {
        validate_agent_name(agent)?;
        if let Some(ref tid) = query.thread_id {
            validate_thread_id(tid)?;
        }
        let limit = query
            .limit
            .unwrap_or(DEFAULT_INBOX_LIMIT)
            .clamp(1, MAX_INBOX_LIMIT);
        let fetch_limit = (limit + 1) as i64;

        let state_clause = match query.state {
            InboxState::Queued => "AND acked_at_ms IS NULL",
            InboxState::Acked => "AND acked_at_ms IS NOT NULL",
            InboxState::All => "",
        };

        let sql = format!(
            "SELECT {MESSAGE_SELECT_COLS}
             FROM messages
             WHERE to_agent = ?1
               AND id > ?2
               AND (?3 IS NULL OR thread_id = ?3)
               {state_clause}
             ORDER BY id ASC
             LIMIT ?4"
        );

        let conn = self.lock_conn()?;
        let mut stmt = conn.prepare(&sql)?;
        let rows = stmt.query_map(
            params![agent, query.after_id, query.thread_id, fetch_limit],
            row_to_message,
        )?;

        let mut messages = Vec::with_capacity(limit + 1);
        for row in rows {
            messages.push(row?);
        }

        let has_more = messages.len() > limit;
        if has_more {
            messages.truncate(limit);
        }

        Ok(InboxResponse { messages, has_more })
    }

    pub fn ack_message(&self, id: i64, agent: Option<&str>) -> BusResult<Message> {
        if let Some(a) = agent {
            validate_agent_name(a)?;
        }
        let now = now_ms();
        let mut conn = self.lock_conn()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;

        let existing: Option<Message> = tx
            .query_row(
                &format!("SELECT {MESSAGE_SELECT_COLS} FROM messages WHERE id = ?1"),
                params![id],
                row_to_message,
            )
            .optional()?;
        let mut msg =
            existing.ok_or_else(|| BusError::NotFound(format!("message {id} not found")))?;

        if let Some(a) = agent {
            if msg.to != a {
                return Err(BusError::Forbidden(format!(
                    "message {id} belongs to '{}', not '{a}'",
                    msg.to
                )));
            }
        }

        if msg.acked_at_ms.is_none() {
            tx.execute(
                "UPDATE messages SET acked_at_ms = ?1 WHERE id = ?2 AND acked_at_ms IS NULL",
                params![now, id],
            )?;
            msg.acked_at_ms = Some(now);
        }

        tx.commit()?;
        Ok(msg)
    }

    pub fn batch_ack(&self, agent: &str, ids: &[i64]) -> BusResult<usize> {
        validate_agent_name(agent)?;
        if ids.is_empty() {
            return Ok(0);
        }
        let now = now_ms();
        let mut conn = self.lock_conn()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let mut acked = 0usize;
        {
            let mut stmt = tx.prepare(
                "UPDATE messages SET acked_at_ms = ?1
                 WHERE id = ?2 AND to_agent = ?3 AND acked_at_ms IS NULL",
            )?;
            for &id in ids {
                acked += stmt.execute(params![now, id, agent])?;
            }
        }
        tx.commit()?;
        Ok(acked)
    }

    /// Returns messages with `id > after_id` (optionally filtered by recipient) in ascending ID order.
    pub fn list_events_after(
        &self,
        agent: Option<&str>,
        after_id: i64,
        limit: usize,
    ) -> BusResult<Vec<Message>> {
        if let Some(a) = agent {
            validate_agent_name(a)?;
        }
        let limit = limit.clamp(1, MAX_INBOX_LIMIT) as i64;
        let conn = self.lock_conn()?;
        let sql = format!(
            "SELECT {MESSAGE_SELECT_COLS}
             FROM messages
             WHERE id > ?1
               AND (?2 IS NULL OR to_agent = ?2)
             ORDER BY id ASC
             LIMIT ?3"
        );
        let mut stmt = conn.prepare(&sql)?;
        let rows = stmt.query_map(params![after_id, agent, limit], row_to_message)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    }

    /// Prunes old messages (acked only by default, or all if `include_queued` is true)
    /// and associated/old artifacts older than `cutoff_ms`.
    pub fn prune_before(&self, cutoff_ms: i64, include_queued: bool) -> BusResult<PruneStats> {
        let mut conn = self.lock_conn()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;

        let target_cond = if include_queued {
            "created_at_ms < ?1"
        } else {
            "acked_at_ms IS NOT NULL AND acked_at_ms < ?1"
        };

        // Detach reply_to references on surviving messages before deleting old messages
        tx.execute(
            &format!(
                "UPDATE messages SET reply_to = NULL
                 WHERE reply_to IN (SELECT id FROM messages WHERE {target_cond})"
            ),
            params![cutoff_ms],
        )?;

        // Delete artifacts referencing pruned messages OR older than cutoff_ms
        let deleted_artifacts = tx.execute(
            &format!(
                "DELETE FROM artifacts
                 WHERE created_at_ms < ?1
                    OR message_id IN (SELECT id FROM messages WHERE {target_cond})"
            ),
            params![cutoff_ms],
        )?;

        let deleted_messages = tx.execute(
            &format!("DELETE FROM messages WHERE {target_cond}"),
            params![cutoff_ms],
        )?;

        tx.commit()?;
        Ok(PruneStats {
            deleted_messages,
            deleted_artifacts,
        })
    }
}
