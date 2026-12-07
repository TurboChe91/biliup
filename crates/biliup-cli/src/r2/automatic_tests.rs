use super::*;

async fn database() -> sqlx::SqlitePool {
    let pool = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await
        .unwrap();
    sqlx::raw_sql("CREATE TABLE segments(id INTEGER PRIMARY KEY,session_id INTEGER,path TEXT,state TEXT,bytes INTEGER,danmaku_path TEXT,start_ms INTEGER,end_ms INTEGER,recorded_at_ms INTEGER); CREATE TABLE stream_sessions(id INTEGER PRIMARY KEY);")
        .execute(&pool).await.unwrap();
    sqlx::raw_sql(include_str!("../../migrations/20_r2_uploads.sql"))
        .execute(&pool)
        .await
        .unwrap();
    sqlx::raw_sql(include_str!("../../migrations/21_r2_recording_intents.sql"))
        .execute(&pool)
        .await
        .unwrap();
    pool
}

#[tokio::test]
async fn durable_intent_protects_completed_segment_before_any_queue_notification() {
    let pool = database().await;
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("video.mp4");
    tokio::fs::write(&file, b"complete-video").await.unwrap();
    let path = file.to_string_lossy().into_owned();
    let snapshot = Snapshot {
        target: Target::new("https://example.com", "videos", "old").unwrap(),
        steps: vec![],
        deferred: false,
        minimum_bytes: 0,
    };
    insert_intent(&pool, 7, &snapshot).await.unwrap();
    sqlx::query("INSERT INTO segments VALUES(1,7,?,'finished',14,NULL,0,1000,NULL)")
        .bind(&path)
        .execute(&pool)
        .await
        .unwrap();
    assert!(super::super::protected(&pool, &file).await.unwrap());
    // No runtime event is sent. Reconciliation must find the durable obligation.
    recover(&pool).await.unwrap();
    let tasks = queue::list(&pool, 10).await.unwrap();
    assert_eq!(tasks.len(), 1);
    assert_eq!(tasks[0].source_path, path);
    assert!(tasks[0].object_key.starts_with("old/sessions/7/"));
    recover(&pool).await.unwrap();
    assert_eq!(queue::list(&pool, 10).await.unwrap().len(), 1);
}

#[tokio::test]
async fn interrupted_arbitrary_processing_is_visible_and_cannot_upload_raw() {
    let pool = database().await;
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("video.mp4");
    tokio::fs::write(&file, b"raw-video").await.unwrap();
    let snapshot = Snapshot {
        target: Target::new("https://example.com", "videos", "").unwrap(),
        steps: vec![HookStep::Run {
            run: "user-custom-hook".into(),
            json: false,
        }],
        deferred: false,
        minimum_bytes: 0,
    };
    insert_intent(&pool, 7, &snapshot).await.unwrap();
    sqlx::query("INSERT INTO segments VALUES(1,7,?,'finished',9,NULL,0,1000,NULL)")
        .bind(file.to_string_lossy().as_ref())
        .execute(&pool)
        .await
        .unwrap();
    recover(&pool).await.unwrap();
    assert!(queue::list(&pool, 10).await.unwrap().is_empty());
    let state: String =
        sqlx::query_scalar("SELECT state FROM r2_segment_handovers WHERE segment_id=1")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(state, "blocked");
    assert!(super::super::protected(&pool, &file).await.unwrap());
}

#[tokio::test]
async fn closed_webm_outbox_recovers_without_a_workbench_segment_row() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("queue.sqlite3");
    let pool = crate::server::infrastructure::connection_pool::ConnectionManager::new_pool(
        db.to_str().unwrap(),
    )
    .await
    .unwrap();
    let file = dir.path().join("video.webm");
    tokio::fs::write(&file, b"closed-video").await.unwrap();
    let snapshot = Snapshot {
        target: Target::new("https://example.com", "videos", "closed").unwrap(),
        steps: vec![],
        deferred: false,
        minimum_bytes: 0,
    };
    insert_intent(&pool, 77, &snapshot).await.unwrap();
    journal::record(&pool, 77, &file, None, false).unwrap();
    assert!(super::super::protected(&pool, &file).await.unwrap());
    pool.close().await;
    let pool = crate::server::infrastructure::connection_pool::ConnectionManager::new_pool(
        db.to_str().unwrap(),
    )
    .await
    .unwrap();
    recover(&pool).await.unwrap();
    let tasks = queue::list(&pool, 10).await.unwrap();
    assert_eq!(tasks.len(), 1);
    assert_eq!(tasks[0].source_path, file.to_string_lossy());
    assert!(journal::read(&pool).unwrap().is_empty());
    assert!(super::super::protected(&pool, &file).await.unwrap());
}

#[tokio::test]
async fn recovery_keeps_original_eligibility_when_published_output_is_smaller() {
    let pool = database().await;
    let dir = tempfile::tempdir().unwrap();
    let original = dir.path().join("before.mp4");
    let final_path = dir.path().join("after.mp4");
    tokio::fs::write(&final_path, b"small").await.unwrap();
    let snapshot = Snapshot {
        target: Target::new("https://example.com", "videos", "").unwrap(),
        steps: vec![],
        deferred: false,
        minimum_bytes: 10,
    };
    insert_intent(&pool, 7, &snapshot).await.unwrap();
    sqlx::query("INSERT INTO segments VALUES(1,7,?,'finished',5,NULL,0,1000,NULL)")
        .bind(final_path.to_string_lossy().as_ref())
        .execute(&pool)
        .await
        .unwrap();
    begin(&pool, 1, 7, &original, 20).await.unwrap();
    recover(&pool).await.unwrap();
    let tasks = queue::list(&pool, 10).await.unwrap();
    assert_eq!(
        tasks.len(),
        1,
        "processed output must retain the original size eligibility"
    );
    assert_eq!(tasks[0].source_bytes, 5);
}
