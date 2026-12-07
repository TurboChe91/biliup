CREATE TABLE r2_upload_tasks (
    id TEXT NOT NULL PRIMARY KEY,
    source_path TEXT NOT NULL,
    source_bytes INTEGER NOT NULL CHECK (source_bytes >= 0),
    source_modified_ns TEXT NOT NULL,
    source_version TEXT NOT NULL,
    endpoint TEXT NOT NULL,
    bucket TEXT NOT NULL,
    object_key TEXT NOT NULL,
    session_id INTEGER,
    state TEXT NOT NULL CHECK (state IN (
        'pending', 'uploading', 'retry_wait', 'blocked', 'succeeded', 'cancelled'
    )),
    attempts INTEGER NOT NULL DEFAULT 0,
    next_attempt_at INTEGER NOT NULL,
    upload_id TEXT,
    lease_token TEXT,
    lease_until INTEGER,
    last_error TEXT,
    etag TEXT,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    UNIQUE (source_path, source_version, endpoint, bucket, object_key),
    CHECK (
        (state = 'uploading' AND lease_token IS NOT NULL AND lease_until IS NOT NULL)
        OR (state <> 'uploading' AND lease_token IS NULL AND lease_until IS NULL)
    )
);

CREATE INDEX r2_upload_tasks_claimable ON r2_upload_tasks (created_at)
    WHERE state IN ('pending', 'retry_wait', 'uploading');
CREATE INDEX r2_upload_tasks_protected ON r2_upload_tasks (source_path)
    WHERE state NOT IN ('succeeded', 'cancelled');
CREATE INDEX r2_upload_tasks_created ON r2_upload_tasks (created_at);
