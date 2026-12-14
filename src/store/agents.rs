use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};
use serde_json::Value;

use crate::config::{now_ms, COLLAB_WINDOW_MS, ONLINE_TTL_MS, SYSTEM_AGENT};
use crate::error::{BusError, BusResult};
use crate::model::{
    validate_agent_name, AgentInfo, HeartbeatRequest, Message, MessageKind, RegisterAgentRequest,
};
use crate::store::Store;

fn is_online(status: &str, last_seen_ms: i64, now: i64) -> bool {
    status != "offline" && (now - last_seen_ms) <= ONLINE_TTL_MS
}

fn candidate_name(base: &str, n: usize) -> String {
    let suffix = format!("-{n}");
    let max_prefix = 64 - suffix.len();
    let prefix = if base.len() > max_prefix {
        base[..max_prefix].trim_end_matches(['-', '.', '_'])
    } else {
        base
    };
    let prefix = if prefix.is_empty() { "agent" } else { prefix };
    format!("{prefix}{suffix}")
}

fn is_active_conflict(
    conn: &Connection,
    name: &str,
    incoming_instance: Option<&str>,
    now: i64,
) -> BusResult<bool> {
    let Some(incoming) = incoming_instance else {
        return Ok(false);
    };
    let existing: Option<(String, Option<String>, i64)> = conn
        .query_row(
            "SELECT status, instance_id, last_seen_ms FROM agents WHERE name = ?1",
            params![name],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()?;
    let Some((status, existing_inst, last_seen_ms)) = existing else {
        return Ok(false);
    };
    if !is_online(&status, last_seen_ms, now) {
        return Ok(false);
    }
    Ok(existing_inst
        .as_deref()
        .map(|cur| cur != incoming)
        .unwrap_or(false))
}

impl Store {
    pub fn register_agent(&self, req: &RegisterAgentRequest) -> BusResult<AgentInfo> {
        validate_agent_name(&req.name)?;
        let now = now_ms();
        let cap_json = serde_json::to_string(&req.capabilities)?;
        let mut conn = self.lock_conn()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;

        let mut assigned = req.name.clone();
        if req.auto_suffix && is_active_conflict(&tx, &assigned, req.instance_id.as_deref(), now)? {
            let mut picked = None;
            for n in 2..=99 {
                let cand = candidate_name(&req.name, n);
                if !is_active_conflict(&tx, &cand, req.instance_id.as_deref(), now)? {
                    picked = Some(cand);
                    break;
                }
            }
            assigned = picked.ok_or_else(|| {
                BusError::Internal(format!(
                    "could not allocate unique suffix for agent '{}'",
                    req.name
                ))
            })?;
        }

        tx.execute(
            "INSERT INTO agents (name, harness, status, capabilities_json, instance_id, registered_at_ms, last_seen_ms)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?6)
             ON CONFLICT(name) DO UPDATE SET
                 harness = excluded.harness,
                 status = excluded.status,
                 capabilities_json = excluded.capabilities_json,
                 instance_id = COALESCE(excluded.instance_id, agents.instance_id),
                 last_seen_ms = excluded.last_seen_ms",
            params![assigned, req.harness, req.status, cap_json, req.instance_id, now],
        )?;

        let info = fetch_agent(&tx, &assigned, now)?
            .ok_or_else(|| BusError::Storage(format!("agent '{assigned}' missing after upsert")))?;
        tx.commit()?;
        Ok(info)
    }

    pub fn heartbeat(&self, name: &str, req: &HeartbeatRequest) -> BusResult<AgentInfo> {
        validate_agent_name(name)?;
        let now = now_ms();
        let harness = req.harness.as_deref().unwrap_or("unknown");
        let status = req.status.as_deref().unwrap_or("online");
        let conn = self.lock_conn()?;
        conn.execute(
            "INSERT INTO agents (name, harness, status, capabilities_json, instance_id, registered_at_ms, last_seen_ms)
             VALUES (?1, ?2, ?3, '{}', ?4, ?5, ?5)
             ON CONFLICT(name) DO UPDATE SET
                 harness = COALESCE(?6, agents.harness),
                 status = COALESCE(?7, 'online'),
                 instance_id = COALESCE(?4, agents.instance_id),
                 last_seen_ms = ?5",
            params![name, harness, status, req.instance_id, now, req.harness, req.status],
        )?;
        fetch_agent(&conn, name, now)?
            .ok_or_else(|| BusError::Storage(format!("agent '{name}' missing after heartbeat")))
    }

    /// Touches `last_seen_ms` and sets `status = 'online'` without overwriting existing metadata.
    pub fn touch_agent(&self, name: &str) -> BusResult<()> {
        validate_agent_name(name)?;
        let now = now_ms();
        let conn = self.lock_conn()?;
        conn.execute(
            "INSERT INTO agents (name, harness, status, capabilities_json, instance_id, registered_at_ms, last_seen_ms)
             VALUES (?1, 'unknown', 'online', '{}', NULL, ?2, ?2)
             ON CONFLICT(name) DO UPDATE SET
                 status = 'online',
                 last_seen_ms = ?2",
            params![name, now],
        )?;
        Ok(())
    }

    /// Atomically marks `name` offline (if currently online and `instance_id` matches)
    /// and enqueues `kind=fyi` system notifications for all currently online peers
    /// that recently collaborated with `name`.
    pub fn mark_offline(
        &self,
        name: &str,
        instance_id: Option<&str>,
        reason: &str,
    ) -> BusResult<(bool, Vec<Message>)> {
        validate_agent_name(name)?;
        let now = now_ms();
        let mut conn = self.lock_conn()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let result = mark_offline_tx(&tx, name, instance_id, reason, now)?;
        tx.commit()?;
        Ok(result)
    }

    /// Marks all agents whose heartbeat has expired (`now - last_seen_ms > ONLINE_TTL_MS`)
    /// as offline and returns the system FYI notifications created for their collaborating peers.
    pub fn reap_stale_agents(&self) -> BusResult<Vec<Message>> {
        let now = now_ms();
        let cutoff = now - ONLINE_TTL_MS;
        let mut conn = self.lock_conn()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;

        let stale_names: Vec<String> = {
            let mut stmt = tx.prepare(
                "SELECT name FROM agents
                 WHERE status != 'offline'
                   AND last_seen_ms < ?1",
            )?;
            let rows = stmt.query_map(params![cutoff], |row| row.get(0))?;
            let mut names = Vec::new();
            for row in rows {
                names.push(row?);
            }
            names
        };

        let mut all_notifications = Vec::new();
        for name in stale_names {
            let (_marked, mut notes) = mark_offline_tx(&tx, &name, None, "heartbeat timeout", now)?;
            all_notifications.append(&mut notes);
        }

        tx.commit()?;
        Ok(all_notifications)
    }

    /// Test helper: overrides `last_seen_ms` for deterministic heartbeat-timeout tests.
    pub fn set_last_seen_ms(&self, name: &str, last_seen_ms: i64) -> BusResult<()> {
        validate_agent_name(name)?;
        let conn = self.lock_conn()?;
        conn.execute(
            "UPDATE agents SET last_seen_ms = ?1 WHERE name = ?2",
            params![last_seen_ms, name],
        )?;
        Ok(())
    }

    pub fn list_agents(&self, online_only: bool) -> BusResult<Vec<AgentInfo>> {
        let now = now_ms();
        let conn = self.lock_conn()?;
        let mut stmt = conn.prepare(
            "SELECT
                a.name,
                a.harness,
                a.status,
                a.capabilities_json,
                a.registered_at_ms,
                a.last_seen_ms,
                (SELECT COUNT(*) FROM messages m WHERE m.to_agent = a.name AND m.acked_at_ms IS NULL) AS unread_count
             FROM agents a
             ORDER BY a.name ASC",
        )?;

        let rows = stmt.query_map([], |row| {
            let cap_raw: String = row.get(3)?;
            let status: String = row.get(2)?;
            let last_seen_ms: i64 = row.get(5)?;
            Ok(AgentInfo {
                name: row.get(0)?,
                harness: row.get(1)?,
                online: is_online(&status, last_seen_ms, now),
                status,
                capabilities: serde_json::from_str(&cap_raw)
                    .unwrap_or_else(|_| Value::Object(serde_json::Map::new())),
                registered_at_ms: row.get(4)?,
                last_seen_ms,
                unread_count: row.get(6)?,
            })
        })?;

        let mut agents = Vec::new();
        for row in rows {
            let info = row?;
            if !online_only || info.online {
                agents.push(info);
            }
        }
        Ok(agents)
    }
}

fn mark_offline_tx(
    tx: &rusqlite::Transaction<'_>,
    name: &str,
    instance_id: Option<&str>,
    reason: &str,
    now: i64,
) -> BusResult<(bool, Vec<Message>)> {
    let existing: Option<(String, Option<String>)> = tx
        .query_row(
            "SELECT status, instance_id FROM agents WHERE name = ?1",
            params![name],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;

    let Some((status, cur_inst)) = existing else {
        return Ok((false, Vec::new()));
    };
    if status == "offline" {
        return Ok((false, Vec::new()));
    }
    if let (Some(req_id), Some(cur_id)) = (instance_id, cur_inst.as_deref()) {
        if req_id != cur_id {
            // Ignore stale disconnect from an already-replaced instance.
            return Ok((false, Vec::new()));
        }
    }

    tx.execute(
        "UPDATE agents SET status = 'offline', instance_id = NULL WHERE name = ?1",
        params![name],
    )?;

    let collab_since = now - COLLAB_WINDOW_MS;
    let online_cutoff = now - ONLINE_TTL_MS;

    // Find every currently online peer that recently exchanged messages with `name`,
    // along with the most recent thread_id between them so blocked `bus_wait(thread_id)` wakes immediately.
    let peers: Vec<(String, String)> = {
        let mut stmt = tx.prepare(
            "SELECT c.peer, m.thread_id
             FROM (
                 SELECT
                     CASE WHEN from_agent = ?1 THEN to_agent ELSE from_agent END AS peer,
                     MAX(id) AS last_msg_id
                 FROM messages
                 WHERE (from_agent = ?1 OR to_agent = ?1)
                   AND created_at_ms >= ?2
                 GROUP BY peer
             ) c
             JOIN messages m ON m.id = c.last_msg_id
             JOIN agents a ON a.name = c.peer
             WHERE c.peer != ?1
               AND c.peer != ?3
               AND a.status != 'offline'
               AND a.last_seen_ms >= ?4
             ORDER BY c.peer ASC",
        )?;
        let rows = stmt.query_map(
            params![name, collab_since, SYSTEM_AGENT, online_cutoff],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        out
    };

    let subject = format!("Peer offline: {name}");
    let body = format!(
        "Peer '{name}' went offline ({reason}). Do not wait for replies from '{name}' until it comes back online."
    );

    let mut notifications = Vec::with_capacity(peers.len());
    for (peer, thread_id) in peers {
        tx.execute(
            "INSERT INTO messages
                (thread_id, reply_to, from_agent, to_agent, kind, subject, body, hop_count, idempotency_key, created_at_ms, acked_at_ms)
             VALUES (?1, NULL, ?2, ?3, 'fyi', ?4, ?5, 0, NULL, ?6, NULL)",
            params![thread_id, SYSTEM_AGENT, peer, subject, body, now],
        )?;
        let id = tx.last_insert_rowid();
        notifications.push(Message {
            id,
            thread_id,
            reply_to: None,
            from: SYSTEM_AGENT.to_string(),
            to: peer,
            kind: MessageKind::Fyi,
            subject: subject.clone(),
            body: body.clone(),
            hop_count: 0,
            idempotency_key: None,
            created_at_ms: now,
            acked_at_ms: None,
        });
    }

    Ok((true, notifications))
}

fn fetch_agent(conn: &Connection, name: &str, now: i64) -> BusResult<Option<AgentInfo>> {
    conn.query_row(
        "SELECT
            a.name,
            a.harness,
            a.status,
            a.capabilities_json,
            a.registered_at_ms,
            a.last_seen_ms,
            (SELECT COUNT(*) FROM messages m WHERE m.to_agent = a.name AND m.acked_at_ms IS NULL) AS unread_count
         FROM agents a
         WHERE a.name = ?1",
        params![name],
        |row| {
            let cap_raw: String = row.get(3)?;
            let status: String = row.get(2)?;
            let last_seen_ms: i64 = row.get(5)?;
            Ok(AgentInfo {
                name: row.get(0)?,
                harness: row.get(1)?,
                online: is_online(&status, last_seen_ms, now),
                status,
                capabilities: serde_json::from_str(&cap_raw)
                    .unwrap_or_else(|_| Value::Object(serde_json::Map::new())),
                registered_at_ms: row.get(4)?,
                last_seen_ms,
                unread_count: row.get(6)?,
            })
        },
    )
    .optional()
    .map_err(BusError::from)
}
