-- Intent exists before recording begins, so losing an in-memory segment event
-- cannot lose the obligation to process and upload that completed recording.
CREATE TABLE r2_recording_intents (
    session_id INTEGER PRIMARY KEY,
    snapshot TEXT NOT NULL,
    working_dir TEXT NOT NULL,
    created_at INTEGER NOT NULL
);
CREATE TABLE r2_segment_handovers (
    segment_id INTEGER PRIMARY KEY,
    session_id INTEGER NOT NULL,
    original_path TEXT NOT NULL,
    source_bytes INTEGER NOT NULL DEFAULT 0,
    state TEXT NOT NULL CHECK(state IN ('preparing','waiting_batch','prepared','enqueued','ignored','blocked')),
    prepared_paths TEXT,
    last_error TEXT,
    updated_at INTEGER NOT NULL
);
CREATE INDEX idx_r2_handover_session ON r2_segment_handovers(session_id);
CREATE TABLE r2_handover_tasks (
    segment_id INTEGER NOT NULL,
    task_id TEXT NOT NULL,
    PRIMARY KEY(segment_id, task_id)
);
