use super::*;

#[tokio::test]
async fn manual_enqueue_lock_fails_promptly_during_cleanup_instead_of_deadlocking() {
    let dir = tempfile::tempdir().unwrap();
    let pool = crate::server::infrastructure::connection_pool::ConnectionManager::new_pool(
        dir.path().join("db.sqlite3").to_str().unwrap(),
    )
    .await
    .unwrap();
    let first = lifecycle_lock(&pool).await.unwrap();
    assert!(first.is_some());
    assert!(
        tokio::time::timeout(std::time::Duration::from_secs(2), lifecycle_try_lock(&pool))
            .await
            .unwrap()
            .is_err()
    );
    drop(first);
    assert!(lifecycle_try_lock(&pool).await.unwrap().is_some());
}

#[tokio::test]
async fn a_postprocessor_script_cannot_run_on_a_persistently_protected_source() {
    use crate::server::infrastructure::models::hook_step::HookStep;
    use crate::server::workbench::retention::Retention;
    let dir = tempfile::tempdir().unwrap();
    let pool = crate::server::infrastructure::connection_pool::ConnectionManager::new_pool(
        dir.path().join("db.sqlite3").to_str().unwrap(),
    )
    .await
    .unwrap();
    let file = dir.path().join("video.mp4");
    tokio::fs::write(&file, b"video").await.unwrap();
    let target = Target::new("https://example.com", "videos", "").unwrap();
    queue::enqueue(
        &pool,
        &new_task(&target, &file, None).await.unwrap(),
        now_ms(),
    )
    .await
    .unwrap();
    let step = HookStep::Run {
        run: "echo checked".into(),
        json: false,
    };
    let error = step
        .execute_with_retention(&[&file], Some(&Retention::without_delay(pool)))
        .await
        .unwrap_err();
    assert!(error.to_string().contains("R2"));
    assert_eq!(tokio::fs::read(file).await.unwrap(), b"video");
}
