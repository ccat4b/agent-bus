use base64::engine::general_purpose::STANDARD as BASE64;
use base64::Engine;
use rusqlite::{params, OptionalExtension, Row};

use crate::config::{now_ms, DEFAULT_INBOX_LIMIT, MAX_INBOX_LIMIT};
use crate::error::{BusError, BusResult};
use crate::model::{
    validate_agent_name, validate_artifact_name, validate_artifact_size, validate_thread_id,
    ArtifactDetail, ArtifactEncoding, ArtifactMeta, ListArtifactsQuery, PutArtifactRequest,
};
use crate::store::Store;

fn row_to_meta(row: &Row<'_>) -> rusqlite::Result<ArtifactMeta> {
    Ok(ArtifactMeta {
        id: row.get(0)?,
        name: row.get(1)?,
        mime_type: row.get(2)?,
        created_by: row.get(3)?,
        thread_id: row.get(4)?,
        message_id: row.get(5)?,
        size_bytes: row.get(6)?,
        created_at_ms: row.get(7)?,
    })
}

impl Store {
    pub fn put_artifact(&self, req: &PutArtifactRequest) -> BusResult<ArtifactMeta> {
        validate_artifact_name(&req.name)?;
        validate_agent_name(&req.created_by)?;
        if let Some(ref tid) = req.thread_id {
            validate_thread_id(tid)?;
        }

        let bytes = match req.encoding {
            ArtifactEncoding::Utf8 => req.content.as_bytes().to_vec(),
            ArtifactEncoding::Base64 => BASE64
                .decode(req.content.as_bytes())
                .map_err(|e| BusError::InvalidInput(format!("invalid base64 content: {e}")))?,
        };
        validate_artifact_size(bytes.len())?;

        let now = now_ms();
        let size_bytes = bytes.len() as i64;
        let conn = self.lock_conn()?;

        if let Some(mid) = req.message_id {
            let exists: Option<i64> = conn
                .query_row(
                    "SELECT id FROM messages WHERE id = ?1",
                    params![mid],
                    |row| row.get(0),
                )
                .optional()?;
            if exists.is_none() {
                return Err(BusError::NotFound(format!("message {mid} not found")));
            }
        }

        conn.execute(
            "INSERT INTO artifacts (name, mime_type, created_by, thread_id, message_id, size_bytes, content, created_at_ms)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
            params![
                req.name,
                req.mime_type,
                req.created_by,
                req.thread_id,
                req.message_id,
                size_bytes,
                bytes,
                now,
            ],
        )?;
        let id = conn.last_insert_rowid();

        Ok(ArtifactMeta {
            id,
            name: req.name.clone(),
            mime_type: req.mime_type.clone(),
            created_by: req.created_by.clone(),
            thread_id: req.thread_id.clone(),
            message_id: req.message_id,
            size_bytes,
            created_at_ms: now,
        })
    }

    pub fn get_artifact_raw(&self, id: i64) -> BusResult<(ArtifactMeta, Vec<u8>)> {
        let conn = self.lock_conn()?;
        conn.query_row(
            "SELECT id, name, mime_type, created_by, thread_id, message_id, size_bytes, created_at_ms, content
             FROM artifacts
             WHERE id = ?1",
            params![id],
            |row| {
                let meta = row_to_meta(row)?;
                let bytes: Vec<u8> = row.get(8)?;
                Ok((meta, bytes))
            },
        )
        .optional()?
        .ok_or_else(|| BusError::NotFound(format!("artifact {id} not found")))
    }

    pub fn get_artifact(&self, id: i64) -> BusResult<ArtifactDetail> {
        let (meta, bytes) = self.get_artifact_raw(id)?;
        match String::from_utf8(bytes) {
            Ok(text) => Ok(ArtifactDetail {
                meta,
                content: text,
                encoding: ArtifactEncoding::Utf8,
            }),
            Err(err) => {
                let encoded = BASE64.encode(err.into_bytes());
                Ok(ArtifactDetail {
                    meta,
                    content: encoded,
                    encoding: ArtifactEncoding::Base64,
                })
            }
        }
    }

    pub fn list_artifacts(&self, query: &ListArtifactsQuery) -> BusResult<Vec<ArtifactMeta>> {
        if let Some(ref tid) = query.thread_id {
            validate_thread_id(tid)?;
        }
        if let Some(ref author) = query.created_by {
            validate_agent_name(author)?;
        }
        let limit = query
            .limit
            .unwrap_or(DEFAULT_INBOX_LIMIT)
            .clamp(1, MAX_INBOX_LIMIT) as i64;

        let conn = self.lock_conn()?;
        let mut stmt = conn.prepare(
            "SELECT id, name, mime_type, created_by, thread_id, message_id, size_bytes, created_at_ms
             FROM artifacts
             WHERE (?1 IS NULL OR thread_id = ?1)
               AND (?2 IS NULL OR created_by = ?2)
             ORDER BY id ASC
             LIMIT ?3",
        )?;
        let rows = stmt.query_map(
            params![query.thread_id, query.created_by, limit],
            row_to_meta,
        )?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    }
}
