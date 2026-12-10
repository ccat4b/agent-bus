use rusqlite::{params, Connection, OptionalExtension};
use serde_json::Value;

use crate::config::{now_ms, ONLINE_TTL_MS};
use crate::error::{BusError, BusResult};
use crate::model::{validate_agent_name, AgentInfo, HeartbeatRequest, RegisterAgentRequest};
use crate::store::Store;

impl Store {
    pub fn register_agent(&self, req: &RegisterAgentRequest) -> BusResult<AgentInfo> {
        validate_agent_name(&req.name)?;
        let now = now_ms();
        let cap_json = serde_json::to_string(&req.capabilities)?;
        let conn = self.lock_conn()?;
        conn.execute(
            "INSERT INTO agents (name, harness, status, capabilities_json, registered_at_ms, last_seen_ms)
             VALUES (?1, ?2, ?3, ?4, ?5, ?5)
             ON CONFLICT(name) DO UPDATE SET
                 harness = excluded.harness,
                 status = excluded.status,
                 capabilities_json = excluded.capabilities_json,
                 last_seen_ms = excluded.last_seen_ms",
            params![req.name, req.harness, req.status, cap_json, now],
        )?;
        fetch_agent(&conn, &req.name, now)?
            .ok_or_else(|| BusError::Storage(format!("agent '{}' missing after upsert", req.name)))
    }

    pub fn heartbeat(&self, name: &str, req: &HeartbeatRequest) -> BusResult<AgentInfo> {
        validate_agent_name(name)?;
        let now = now_ms();
        let harness = req.harness.as_deref().unwrap_or("unknown");
        let status = req.status.as_deref().unwrap_or("online");
        let conn = self.lock_conn()?;
        conn.execute(
            "INSERT INTO agents (name, harness, status, capabilities_json, registered_at_ms, last_seen_ms)
             VALUES (?1, ?2, ?3, '{}', ?4, ?4)
             ON CONFLICT(name) DO UPDATE SET
                 harness = COALESCE(?5, agents.harness),
                 status = COALESCE(?6, agents.status),
                 last_seen_ms = ?4",
            params![name, harness, status, now, req.harness, req.status],
        )?;
        fetch_agent(&conn, name, now)?
            .ok_or_else(|| BusError::Storage(format!("agent '{name}' missing after heartbeat")))
    }

    /// Touches `last_seen_ms` without overwriting existing metadata.
    pub fn touch_agent(&self, name: &str) -> BusResult<()> {
        validate_agent_name(name)?;
        let now = now_ms();
        let conn = self.lock_conn()?;
        conn.execute(
            "INSERT INTO agents (name, harness, status, capabilities_json, registered_at_ms, last_seen_ms)
             VALUES (?1, 'unknown', 'online', '{}', ?2, ?2)
             ON CONFLICT(name) DO UPDATE SET last_seen_ms = ?2",
            params![name, now],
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
            let last_seen_ms: i64 = row.get(5)?;
            Ok(AgentInfo {
                name: row.get(0)?,
                harness: row.get(1)?,
                status: row.get(2)?,
                capabilities: serde_json::from_str(&cap_raw)
                    .unwrap_or_else(|_| Value::Object(serde_json::Map::new())),
                registered_at_ms: row.get(4)?,
                last_seen_ms,
                online: (now - last_seen_ms) <= ONLINE_TTL_MS,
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
            let last_seen_ms: i64 = row.get(5)?;
            Ok(AgentInfo {
                name: row.get(0)?,
                harness: row.get(1)?,
                status: row.get(2)?,
                capabilities: serde_json::from_str(&cap_raw)
                    .unwrap_or_else(|_| Value::Object(serde_json::Map::new())),
                registered_at_ms: row.get(4)?,
                last_seen_ms,
                online: (now - last_seen_ms) <= ONLINE_TTL_MS,
                unread_count: row.get(6)?,
            })
        },
    )
    .optional()
    .map_err(BusError::from)
}
