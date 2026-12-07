use super::*;
use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};
use std::path::Path;
use tempfile::TempDir;

async fn open_pool(dir: &TempDir) -> SqlitePool {
    SqlitePoolOptions::new()
        .max_connections(4)
        .connect_with(
            SqliteConnectOptions::new()
                .filename(dir.path().join("queue.sqlite"))
                .create_if_missing(true),
        )
        .await
        .unwrap()
}

async fn queue_db() -> (TempDir, SqlitePool) {
    let dir = tempfile::tempdir().unwrap();
    let pool = open_pool(&dir).await;
    sqlx::raw_sql(include_str!("../../migrations/20_r2_uploads.sql"))
        .execute(&pool)
        .await
        .unwrap();
    (dir, pool)
}

fn upload(path: &Path) -> NewTask {
    NewTask {
        source_path: path.to_str().unwrap().to_owned(),
        source_bytes: 1234,
        source_modified_ns: "1767225600000000000".to_owned(),
        source_version: "original".to_owned(),
        endpoint: "https://example.r2.cloudflarestorage.com".to_owned(),
        bucket: "recordings".to_owned(),
        object_key: "2026/recording.flv".to_owned(),
        session_id: Some(101),
    }
}

#[tokio::test]
async fn enqueue_rejects_relative_source_path() {
    let (_dir, pool) = queue_db().await;
    assert!(
        enqueue(&pool, &upload(Path::new("relative.flv")), 100)
            .await
            .is_err()
    );
    assert!(list(&pool, 1).await.unwrap().is_empty());
}

#[tokio::test]
async fn committed_tasks_survive_reopen_and_claim_oldest_due() {
    let (dir, pool) = queue_db().await;
    let first = enqueue(&pool, &upload(&dir.path().join("first.flv")), 100)
        .await
        .unwrap();
    let second = enqueue(&pool, &upload(&dir.path().join("second.flv")), 101)
        .await
        .unwrap();
    pool.close().await;

    let pool = open_pool(&dir).await;
    assert!(claim(&pool, 99, 50).await.unwrap().is_none());
    let claimed = claim(&pool, 101, 50).await.unwrap().unwrap();
    assert_eq!(claimed.id, first.id);
    assert_eq!(claimed.state, "uploading");
    assert_eq!(claimed.attempts, 1);
    assert_eq!(claimed.lease_until, Some(151));
    assert!(claimed.lease_token.is_some());
    assert_eq!(claim(&pool, 101, 50).await.unwrap().unwrap().id, second.id);
    assert_eq!(list(&pool, 1).await.unwrap()[0].id, second.id);
    assert!(list(&pool, 0).await.unwrap().is_empty());
}

#[tokio::test]
async fn concurrent_claims_across_pools_grant_one_owner() {
    let (dir, pool) = queue_db().await;
    let queued = enqueue(&pool, &upload(&dir.path().join("live.flv")), 100)
        .await
        .unwrap();
    let other_pool = open_pool(&dir).await;

    let (left, right) = tokio::join!(claim(&pool, 100, 50), claim(&other_pool, 100, 50));
    let owners: Vec<_> = [left.unwrap(), right.unwrap()]
        .into_iter()
        .flatten()
        .collect();
    assert_eq!(owners.len(), 1);
    assert_eq!(owners[0].id, queued.id);
    assert_eq!(owners[0].attempts, 1);
}

#[tokio::test]
async fn claim_ids_picks_oldest_selected_due_task() {
    let (dir, pool) = queue_db().await;
    let paused = enqueue(&pool, &upload(&dir.path().join("paused.flv")), 100)
        .await
        .unwrap();
    let selected = enqueue(&pool, &upload(&dir.path().join("selected.flv")), 101)
        .await
        .unwrap();
    let later = enqueue(&pool, &upload(&dir.path().join("later.flv")), 103)
        .await
        .unwrap();
    let ids = [later.id.clone(), selected.id.clone()];

    let task = claim_ids(&pool, &ids, 101, 50).await.unwrap().unwrap();
    assert_eq!(task.id, selected.id);
    assert!(claim_ids(&pool, &ids, 102, 50).await.unwrap().is_none());
    let task = claim_ids(&pool, &ids, 103, 50).await.unwrap().unwrap();
    assert_eq!(task.id, later.id);
    assert_eq!(
        get(&pool, &paused.id).await.unwrap().unwrap().state,
        "pending"
    );
}

#[tokio::test]
async fn claim_ids_preserves_live_lease_and_fences_stale_owner() {
    let (dir, pool) = queue_db().await;
    let selected = enqueue(&pool, &upload(&dir.path().join("selected.flv")), 100)
        .await
        .unwrap();
    let ids = [selected.id.clone()];
    let other_pool = open_pool(&dir).await;
    let owner = claim(&pool, 100, 50).await.unwrap().unwrap();

    assert!(
        claim_ids(&other_pool, &ids, 149, 50)
            .await
            .unwrap()
            .is_none()
    );
    let renewed = claim_ids(&other_pool, &ids, 150, 50)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(renewed.id, selected.id);
    assert_eq!(renewed.attempts, 2);
    assert_eq!(renewed.lease_until, Some(200));
    assert_ne!(renewed.lease_token, owner.lease_token);
    assert!(
        !succeed(
            &pool,
            &selected.id,
            owner.lease_token.as_deref().unwrap(),
            151
        )
        .await
        .unwrap()
    );
}

#[tokio::test]
async fn claim_ids_with_empty_selection_leaves_pending_tasks_unclaimed() {
    let (dir, pool) = queue_db().await;
    let paused = enqueue(&pool, &upload(&dir.path().join("paused.flv")), 100)
        .await
        .unwrap();

    assert!(claim_ids(&pool, &[], 101, 50).await.unwrap().is_none());
    assert_eq!(claim(&pool, 101, 50).await.unwrap().unwrap().id, paused.id);
}

#[tokio::test]
async fn renewed_lease_prevents_takeover_and_stale_owner_mutation() {
    let (dir, pool) = queue_db().await;
    let queued = enqueue(&pool, &upload(&dir.path().join("lease.flv")), 100)
        .await
        .unwrap();
    let first = claim(&pool, 100, 20).await.unwrap().unwrap();
    let token = first.lease_token.as_deref().unwrap();
    assert!(
        set_upload_id(&pool, &queued.id, token, Some("multipart-1"), 110)
            .await
            .unwrap()
    );
    assert!(heartbeat(&pool, &queued.id, token, 115, 20).await.unwrap());
    assert!(claim(&pool, 134, 20).await.unwrap().is_none());
    assert!(!heartbeat(&pool, &queued.id, token, 135, 20).await.unwrap());
    assert!(!succeed(&pool, &queued.id, token, 135).await.unwrap());

    let second = claim(&pool, 135, 20).await.unwrap().unwrap();
    assert_eq!(second.id, queued.id);
    assert_eq!(second.attempts, 2);
    assert_eq!(second.upload_id.as_deref(), Some("multipart-1"));
    assert_ne!(second.lease_token, first.lease_token);
    assert!(
        !set_upload_id(&pool, &queued.id, token, None, 136)
            .await
            .unwrap()
    );
    assert!(!heartbeat(&pool, &queued.id, token, 136, 20).await.unwrap());
    assert!(!succeed(&pool, &queued.id, token, 136).await.unwrap());
    assert!(
        !fail(&pool, &queued.id, token, "stale worker", None, 136)
            .await
            .unwrap()
    );
    assert!(
        set_upload_id(
            &pool,
            &queued.id,
            second.lease_token.as_deref().unwrap(),
            None,
            136
        )
        .await
        .unwrap()
    );
}

#[tokio::test]
async fn retry_time_and_bounded_error_survive_reopen() {
    let (dir, pool) = queue_db().await;
    let queued = enqueue(&pool, &upload(&dir.path().join("retry.flv")), 100)
        .await
        .unwrap();
    let owner = claim(&pool, 100, 50).await.unwrap().unwrap();
    let token = owner.lease_token.as_deref().unwrap();
    assert!(
        set_upload_id(&pool, &queued.id, token, Some("old-multipart"), 101)
            .await
            .unwrap()
    );
    let error = "重".repeat(1100);
    assert!(
        fail(&pool, &queued.id, token, &error, Some(200), 102)
            .await
            .unwrap()
    );
    pool.close().await;

    let pool = open_pool(&dir).await;
    let waiting = get(&pool, &queued.id).await.unwrap().unwrap();
    assert_eq!(waiting.state, "retry_wait");
    assert_eq!(waiting.next_attempt_at, 200);
    assert_eq!(
        waiting.last_error.as_deref(),
        Some("重".repeat(1024).as_str())
    );
    assert_eq!(waiting.upload_id.as_deref(), Some("old-multipart"));
    assert!(waiting.lease_token.is_none());
    assert!(waiting.lease_until.is_none());
    assert!(protected(&pool, &waiting.source_path).await.unwrap());
    assert!(claim(&pool, 199, 50).await.unwrap().is_none());
    let owner = claim(&pool, 200, 50).await.unwrap().unwrap();
    assert_eq!(owner.attempts, 2);
    assert_eq!(owner.upload_id.as_deref(), Some("old-multipart"));
}

#[tokio::test]
async fn duplicate_enqueue_keeps_first_snapshot_and_success() {
    let (dir, pool) = queue_db().await;
    let mut input = upload(&dir.path().join("duplicate.flv"));
    let queued = enqueue(&pool, &input, 100).await.unwrap();
    input.source_bytes = 1;
    input.source_modified_ns = "20".to_owned();
    input.session_id = Some(900);
    let duplicate = enqueue(&pool, &input, 101).await.unwrap();
    assert_eq!(duplicate.id, queued.id);
    assert_eq!(duplicate.source_bytes, 1234);
    assert_eq!(duplicate.source_modified_ns, "1767225600000000000");
    assert_eq!(duplicate.session_id, Some(101));
    assert_eq!(duplicate.created_at, 100);
    assert_eq!(duplicate.updated_at, 100);

    assert!(protected(&pool, &input.source_path).await.unwrap());
    let owner = claim(&pool, 101, 100).await.unwrap().unwrap();
    let token = owner.lease_token.as_deref().unwrap();
    assert!(
        set_upload_id(&pool, &queued.id, token, Some("multipart"), 102)
            .await
            .unwrap()
    );
    assert!(succeed(&pool, &queued.id, token, 103).await.unwrap());
    let duplicate = enqueue(&pool, &input, 104).await.unwrap();
    assert_eq!(duplicate.id, queued.id);
    assert_eq!(duplicate.state, "succeeded");
    assert!(duplicate.upload_id.is_none());
    assert!(duplicate.lease_token.is_none());
    assert!(duplicate.lease_until.is_none());
    assert!(duplicate.last_error.is_none());
    assert!(!protected(&pool, &input.source_path).await.unwrap());
    assert!(!retry(&pool, &queued.id, 105).await.unwrap());
    assert!(!cancel(&pool, &queued.id, 105).await.unwrap());
    assert!(claim(&pool, 105, 50).await.unwrap().is_none());

    input.object_key = "2026/second-target.flv".to_owned();
    let other_target = enqueue(&pool, &input, 106).await.unwrap();
    assert_ne!(other_target.id, queued.id);
    assert_eq!(other_target.object_key, "2026/second-target.flv");
    assert_eq!(
        get(&pool, &queued.id).await.unwrap().unwrap().object_key,
        "2026/recording.flv"
    );
}

#[tokio::test]
async fn blocked_and_live_paths_stay_protected_until_cancelled() {
    let (dir, pool) = queue_db().await;
    let blocked = enqueue(&pool, &upload(&dir.path().join("blocked.flv")), 100)
        .await
        .unwrap();
    let live = enqueue(&pool, &upload(&dir.path().join("live.flv")), 101)
        .await
        .unwrap();
    let owner = claim(&pool, 101, 100).await.unwrap().unwrap();
    assert!(
        fail(
            &pool,
            &blocked.id,
            owner.lease_token.as_deref().unwrap(),
            "error",
            None,
            102
        )
        .await
        .unwrap()
    );
    let owner = claim(&pool, 102, 100).await.unwrap().unwrap();
    assert!(
        set_upload_id(
            &pool,
            &live.id,
            owner.lease_token.as_deref().unwrap(),
            Some("old-multipart"),
            102
        )
        .await
        .unwrap()
    );
    pool.close().await;

    let pool = open_pool(&dir).await;
    assert!(protected(&pool, &blocked.source_path).await.unwrap());
    assert!(protected(&pool, &live.source_path).await.unwrap());
    assert!(!protected(&pool, "live.flv").await.unwrap());
    assert!(!retry(&pool, &live.id, 103).await.unwrap());
    assert!(!cancel(&pool, &live.id, 201).await.unwrap());
    assert!(cancel(&pool, &blocked.id, 201).await.unwrap());
    assert!(!protected(&pool, &blocked.source_path).await.unwrap());
    assert!(protected(&pool, &live.source_path).await.unwrap());
    assert!(cancel(&pool, &live.id, 202).await.unwrap());
    assert!(!protected(&pool, &live.source_path).await.unwrap());
    let cancelled = get(&pool, &live.id).await.unwrap().unwrap();
    assert_eq!(cancelled.state, "cancelled");
    assert_eq!(cancelled.upload_id.as_deref(), Some("old-multipart"));
    assert!(cancelled.lease_token.is_none());
    assert!(cancelled.lease_until.is_none());
    assert!(claim(&pool, 203, 100).await.unwrap().is_none());
    pool.close().await;
    assert!(protected(&pool, &live.source_path).await.is_err());
}

#[tokio::test]
async fn explicit_retry_restarts_blocked_task_with_frozen_target() {
    let (dir, pool) = queue_db().await;
    let input = upload(&dir.path().join("blocked.flv"));
    let queued = enqueue(&pool, &input, 100).await.unwrap();
    let owner = claim(&pool, 100, 100).await.unwrap().unwrap();
    let token = owner.lease_token.as_deref().unwrap();
    assert!(
        set_upload_id(&pool, &queued.id, token, Some("old-multipart"), 101)
            .await
            .unwrap()
    );
    assert!(
        fail(&pool, &queued.id, token, "credentials", None, 102)
            .await
            .unwrap()
    );
    assert!(claim(&pool, 500, 100).await.unwrap().is_none());
    assert!(retry(&pool, &queued.id, 501).await.unwrap());

    let pending = get(&pool, &queued.id).await.unwrap().unwrap();
    assert_eq!(pending.state, "pending");
    assert_eq!(pending.attempts, 0);
    assert_eq!(pending.endpoint, "https://example.r2.cloudflarestorage.com");
    assert_eq!(pending.bucket, "recordings");
    assert_eq!(pending.object_key, "2026/recording.flv");
    assert_eq!(pending.upload_id.as_deref(), Some("old-multipart"));
    let owner = claim(&pool, 501, 100).await.unwrap().unwrap();
    assert_eq!(owner.id, queued.id);
    assert_eq!(owner.attempts, 1);
    assert!(
        succeed(
            &pool,
            &queued.id,
            owner.lease_token.as_deref().unwrap(),
            502
        )
        .await
        .unwrap()
    );
    assert!(
        get(&pool, &queued.id)
            .await
            .unwrap()
            .unwrap()
            .last_error
            .is_none()
    );
}
