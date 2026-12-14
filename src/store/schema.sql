CREATE TABLE IF NOT EXISTS agents (
    name              TEXT PRIMARY KEY,
    harness           TEXT NOT NULL DEFAULT 'unknown',
    status            TEXT NOT NULL DEFAULT 'online',
    capabilities_json TEXT NOT NULL DEFAULT '{}',
    instance_id       TEXT NULL,
    registered_at_ms  INTEGER NOT NULL,
    last_seen_ms      INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS messages (
    id                INTEGER PRIMARY KEY AUTOINCREMENT,
    thread_id         TEXT NOT NULL,
    reply_to          INTEGER NULL REFERENCES messages(id),
    from_agent        TEXT NOT NULL,
    to_agent          TEXT NOT NULL,
    kind              TEXT NOT NULL CHECK (kind IN ('request', 'reply', 'fyi')),
    subject           TEXT NOT NULL DEFAULT '',
    body              TEXT NOT NULL,
    hop_count         INTEGER NOT NULL DEFAULT 0,
    idempotency_key   TEXT NULL,
    created_at_ms     INTEGER NOT NULL,
    acked_at_ms       INTEGER NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_messages_idempotency
    ON messages(from_agent, idempotency_key)
    WHERE idempotency_key IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_messages_inbox
    ON messages(to_agent, acked_at_ms, id);

CREATE INDEX IF NOT EXISTS idx_messages_thread
    ON messages(thread_id, id);

CREATE TABLE IF NOT EXISTS artifacts (
    id                INTEGER PRIMARY KEY AUTOINCREMENT,
    name              TEXT NOT NULL,
    mime_type         TEXT NOT NULL DEFAULT 'text/plain',
    created_by        TEXT NOT NULL,
    thread_id         TEXT NULL,
    message_id        INTEGER NULL REFERENCES messages(id),
    size_bytes        INTEGER NOT NULL,
    content           BLOB NOT NULL,
    created_at_ms     INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_artifacts_thread
    ON artifacts(thread_id, id);
