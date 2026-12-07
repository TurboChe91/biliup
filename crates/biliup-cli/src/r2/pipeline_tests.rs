use super::*;
use crate::server::config::Config;
use crate::server::infrastructure::context::{Context, Worker};
use std::sync::{Arc, RwLock};

async fn context(template: bool) -> (tempfile::TempDir, Context) {
    let dir = tempfile::tempdir().unwrap();
    let pool = crate::server::infrastructure::connection_pool::ConnectionManager::new_pool(
        dir.path().join("db.sqlite3").to_str().unwrap(),
    )
    .await
    .unwrap();
    sqlx::query("INSERT INTO stream_sessions(id,name,url,title,date,live_cover_path) VALUES(7,'test','https://example.test','test','2026-12-07','')").execute(&pool).await.unwrap();
    let room = serde_json::from_value(
        serde_json::json!({"id":1,"url":"https://example.test","remark":"test"}),
    )
    .unwrap();
    let template=template.then(||serde_json::from_value(serde_json::json!({"id":1,"template_name":"test","tags":[],"user_cookie":dir.path().join("missing-cookies.json")})).unwrap());
    let config = Config {
        r2_enabled: true,
        r2_endpoint: Some("https://example.com".into()),
        r2_bucket: Some("videos".into()),
        filtering_threshold: 0,
        ..Default::default()
    };
    let worker = Arc::new(Worker::new(
        room,
        template,
        Arc::new(RwLock::new(config)),
        Default::default(),
    ));
    let live=serde_json::from_value(serde_json::json!({"name":"test","url":"https://example.test","title":"test","date":chrono::Utc::now(),"live_cover_url":"","raw_stream_url":"","platform":"test","stream_headers":{},"suffix":"mp4","danmaku":null,"downloader_hint":"StreamGears","runtime_options":null})).unwrap();
    (dir, Context::new(7, worker, pool, live))
}

async fn segment(ctx: &Context, path: &std::path::Path) {
    tokio::fs::write(path, b"finished-video").await.unwrap();
    sqlx::query("INSERT INTO segments(session_id,path,container,state,start_ms,end_ms,bytes) VALUES(7,?,'mp4','finished',0,1000,14)").bind(path.to_string_lossy().as_ref()).execute(ctx.pool()).await.unwrap();
}

#[tokio::test]
async fn failed_batch_input_never_inherits_another_segments_successful_output() {
    let (dir, ctx) = context(false).await;
    automatic::register(&ctx).await.unwrap();
    let first = dir.path().join("first.mp4");
    let failed = dir.path().join("failed.mp4");
    segment(&ctx, &first).await;
    segment(&ctx, &failed).await;
    automatic::begin_segment(&ctx, &first).await.unwrap();
    automatic::begin_segment(&ctx, &failed).await.unwrap();
    automatic::accepted(&ctx, &first, &[first.clone()])
        .await
        .unwrap();
    // The second processor failed, so it never joins the accepted batch.
    automatic::prepared_batch(&ctx, &[first.clone()])
        .await
        .unwrap();
    let states: Vec<(String, String)> =
        sqlx::query_as("SELECT original_path,state FROM r2_segment_handovers ORDER BY segment_id")
            .fetch_all(ctx.pool())
            .await
            .unwrap();
    assert_eq!(states[0].1, "enqueued");
    assert_eq!(states[1].1, "preparing");
    let tasks = queue::list(ctx.pool(), 10).await.unwrap();
    assert_eq!(tasks.len(), 1);
    assert_eq!(tasks[0].source_path, first.to_string_lossy());
    assert!(protected(ctx.pool(), &failed).await.unwrap());
}

#[tokio::test]
async fn r2_enqueue_precedes_bilibili_login_and_keeps_the_recording_on_login_failure() {
    use futures::StreamExt;
    let (dir, ctx) = context(true).await;
    automatic::register(&ctx).await.unwrap();
    let file = dir.path().join("recording.mp4");
    segment(&ctx, &file).await;
    let (tx, rx) = async_channel::unbounded();
    tx.send(crate::server::core::downloader::SegmentInfo::new(
        file.clone(),
        None,
        None,
        0,
    ))
    .await
    .unwrap();
    drop(tx);
    let result = crate::server::common::upload::process_with_upload(
        rx.inspect(|_| {}),
        &ctx,
        ctx.upload_config().as_ref().unwrap(),
    )
    .await;
    // The Bilibili cookie file does not exist; R2 must still have a durable job.
    let tasks = queue::list(ctx.pool(), 10).await.unwrap();
    assert_eq!(tasks.len(), 1);
    assert_eq!(tasks[0].state, "pending");
    assert!(file.exists());
    drop(result);
}
