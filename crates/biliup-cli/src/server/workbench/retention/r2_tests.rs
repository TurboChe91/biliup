use super::*;
use crate::server::infrastructure::connection_pool::ConnectionManager;
use crate::server::infrastructure::models::hook_step::HookStep;
use tempfile::TempDir;

async fn open(dir: &Path) -> ConnectionPool {
    ConnectionManager::new_pool(dir.join("data.sqlite3").to_str().unwrap())
        .await
        .unwrap()
}

async fn setup() -> (TempDir, ConnectionPool) {
    let dir = tempfile::tempdir().unwrap();
    let pool = open(dir.path()).await;
    (dir, pool)
}

fn file(dir: &Path, name: &str) -> PathBuf {
    let path = dir.join(name);
    std::fs::write(&path, name).unwrap();
    path
}

async fn task(pool: &ConnectionPool, path: &Path, state: &str) {
    let path = std::fs::canonicalize(path).unwrap();
    let file_name = path.file_name().unwrap().to_str().unwrap();
    sqlx::query(
        "INSERT INTO r2_upload_tasks
         (id, source_path, source_bytes, source_modified_ns, source_version,
          endpoint, bucket, object_key, state, lease_token, lease_until,
          next_attempt_at, created_at, updated_at)
         VALUES (?1, ?2, ?3, '0', '1', 'https://example.test', 'test', ?1, ?4, ?5, ?6, 0, 0, 0)",
    )
    .bind(file_name)
    .bind(path.to_str().unwrap())
    .bind(std::fs::metadata(&path).unwrap().len() as i64)
    .bind(state)
    .bind((state == "uploading").then_some("test-lease"))
    .bind((state == "uploading").then_some(i64::MAX))
    .execute(pool)
    .await
    .unwrap();
}

async fn segment(pool: &ConnectionPool, video: &Path, danmaku: &Path, state: &str) -> i64 {
    let session: i64 = sqlx::query_scalar(
        "INSERT INTO stream_sessions (name, url, title, date, live_cover_path)
         VALUES ('name', 'https://example.test', 'title', '2026-10-01', '') RETURNING id",
    )
    .fetch_one(pool)
    .await
    .unwrap();
    sqlx::query_scalar(
        "INSERT INTO segments (session_id, path, danmaku_path, container, start_ms, end_ms, state)
         VALUES (?, ?, ?, 'flv', 0, 1000, ?) RETURNING id",
    )
    .bind(session)
    .bind(path_string(video))
    .bind(path_string(danmaku))
    .bind(state)
    .fetch_one(pool)
    .await
    .unwrap()
}

async fn segment_status(pool: &ConnectionPool, id: i64) -> (String, i64) {
    sqlx::query_as("SELECT state, pin_count FROM segments WHERE id = ?")
        .bind(id)
        .fetch_one(pool)
        .await
        .unwrap()
}

#[tokio::test]
async fn untracked_remove_defers_each_nonterminal_source_and_its_danmaku() {
    let (dir, pool) = setup().await;
    for state in ["pending", "uploading", "retry_wait", "blocked"] {
        let video = file(dir.path(), &format!("{state}.mkv"));
        let xml = file(dir.path(), &format!("{state}.xml"));
        task(&pool, &video, state).await;

        let result = remove(&Retention::without_delay(pool.clone()), &[&xml, &video])
            .await
            .unwrap();

        assert_eq!(result, [Disposal::Deferred; 2], "{state}");
        assert!(video.exists() && xml.exists(), "{state}");
    }
}

#[tokio::test]
async fn tracked_remove_defers_video_and_explicit_danmaku_without_pins() {
    let (dir, pool) = setup().await;
    let video = file(dir.path(), "recording.flv");
    let xml = file(dir.path(), "commentary.xml");
    let id = segment(&pool, &video, &xml, "finished").await;
    task(&pool, &video, "pending").await;

    let result = remove(&Retention::without_delay(pool.clone()), &[&xml, &video])
        .await
        .unwrap();

    assert_eq!(result, [Disposal::Deferred; 2]);
    assert_eq!(
        segment_status(&pool, id).await,
        ("pending_delete".into(), 0)
    );
    assert!(video.exists() && xml.exists());
}

#[tokio::test]
async fn remove_keeps_registered_danmaku_requested_without_its_video() {
    let (dir, pool) = setup().await;
    let video = file(dir.path(), "recording.flv");
    let xml = file(dir.path(), "commentary.xml");
    segment(&pool, &video, &xml, "finished").await;
    task(&pool, &video, "pending").await;

    let result = remove(&Retention::without_delay(pool), &[&xml])
        .await
        .unwrap();

    assert_eq!(result, [Disposal::Deferred]);
    assert!(xml.exists());
}

#[tokio::test]
async fn sweep_skips_blocked_video_after_reopen_and_removes_unprotected_segment() {
    let (dir, pool) = setup().await;
    let video = file(dir.path(), "recording.flv");
    let xml = file(dir.path(), "commentary.xml");
    let id = segment(&pool, &video, &xml, "pending_delete").await;
    task(&pool, &video, "blocked").await;
    let other = file(dir.path(), "other.flv");
    let other_xml = file(dir.path(), "other.xml");
    segment(&pool, &other, &other_xml, "pending_delete").await;
    pool.close().await;

    let pool = open(dir.path()).await;
    assert_eq!(sweep_pending(&pool, now_ms()).await.unwrap(), 1);
    assert_eq!(
        segment_status(&pool, id).await,
        ("pending_delete".into(), 0)
    );
    assert!(video.exists() && xml.exists());
    assert!(!other.exists() && !other_xml.exists());
}

#[tokio::test]
async fn pressure_skips_protected_oldest_source_with_zero_pins() {
    let (dir, pool) = setup().await;
    let video = file(dir.path(), "recording.flv");
    let xml = file(dir.path(), "commentary.xml");
    let id = segment(&pool, &video, &xml, "finished").await;
    task(&pool, &video, "uploading").await;
    let other = file(dir.path(), "other.flv");
    let other_xml = file(dir.path(), "other.xml");
    segment(&pool, &other, &other_xml, "finished").await;

    assert_eq!(
        enforce_free_space(&pool, 1, now_ms(), |_| Ok(0))
            .await
            .unwrap(),
        1
    );
    assert_eq!(segment_status(&pool, id).await, ("finished".into(), 0));
    assert!(video.exists() && xml.exists());
    assert!(!other.exists() && !other_xml.exists());
}

#[tokio::test]
async fn pressure_preserves_source_before_r2_task_is_created() {
    let (dir, pool) = setup().await;
    let video = file(dir.path(), "recording.flv");
    let xml = file(dir.path(), "commentary.xml");
    let id = segment(&pool, &video, &xml, "finished").await;
    sqlx::query(
        "INSERT INTO r2_recording_intents (session_id, snapshot, working_dir, created_at)
         SELECT session_id, ?, ?, 0 FROM segments WHERE id = ?",
    )
    .bind(r#"{"target":{"endpoint":"https://example.test","bucket":"test","prefix":""},"steps":[],"deferred":false,"minimum_bytes":0}"#)
    .bind(dir.path().to_str().unwrap())
    .bind(id)
    .execute(&pool)
    .await
    .unwrap();

    assert_eq!(
        enforce_free_space(&pool, 1, now_ms(), |_| Ok(0))
            .await
            .unwrap(),
        0
    );
    assert_eq!(segment_status(&pool, id).await, ("finished".into(), 0));
    assert!(video.exists() && xml.exists());
}

#[tokio::test]
async fn completed_task_allows_pending_retention_cleanup() {
    let (dir, pool) = setup().await;
    let video = file(dir.path(), "recording.flv");
    let xml = file(dir.path(), "commentary.xml");
    let id = segment(&pool, &video, &xml, "pending_delete").await;
    task(&pool, &video, "retry_wait").await;
    assert_eq!(sweep_pending(&pool, now_ms()).await.unwrap(), 0);

    sqlx::query("UPDATE r2_upload_tasks SET state = 'succeeded'")
        .execute(&pool)
        .await
        .unwrap();

    assert_eq!(sweep_pending(&pool, now_ms()).await.unwrap(), 1);
    assert_eq!(segment_status(&pool, id).await, ("deleted".into(), 0));
    assert!(!video.exists() && !xml.exists());
}

#[tokio::test]
async fn removing_an_output_preserves_its_r2_source() {
    let (dir, pool) = setup().await;
    let source = file(dir.path(), "source.flv");
    let output = file(dir.path(), "output.mp4");
    task(&pool, &source, "pending").await;
    let mut tx = pool.begin().await.unwrap();
    record_processed_sources(&mut tx, &output, &[source.clone()])
        .await
        .unwrap();
    tx.commit().await.unwrap();

    assert_eq!(
        remove(&Retention::without_delay(pool), &[&output])
            .await
            .unwrap(),
        [Disposal::Untracked],
    );
    assert_eq!(std::fs::read(&source).unwrap(), b"source.flv");
    assert!(!output.exists());
}

#[tokio::test]
async fn moving_a_protected_source_returns_an_error_and_preserves_it() {
    let (dir, pool) = setup().await;
    let video = file(dir.path(), "source.flv");
    let xml = file(dir.path(), "source.xml");
    let target = dir.path().join("moved");
    task(&pool, &video, "pending").await;
    let step = HookStep::Move {
        mv: target.display().to_string(),
    };

    let err = step
        .execute_with_retention(&[&xml, &video], Some(&Retention::without_delay(pool)))
        .await
        .unwrap_err();

    assert!(err.to_string().contains("R2"));
    assert_eq!(std::fs::read(&video).unwrap(), b"source.flv");
    assert!(xml.exists());
    assert!(!target.join("source.flv").exists());
}

#[tokio::test]
async fn moving_onto_a_protected_destination_preserves_its_version() {
    let (dir, pool) = setup().await;
    let target = tempfile::tempdir_in(dir.path()).unwrap();
    let destination = file(target.path(), "source.flv");
    let input = file(dir.path(), "source.flv");
    std::fs::write(&input, b"replacement").unwrap();
    task(&pool, &destination, "pending").await;
    let step = HookStep::Move {
        mv: target.path().display().to_string(),
    };

    assert!(
        step.execute_with_retention(&[&input], Some(&Retention::without_delay(pool)))
            .await
            .is_err()
    );
    assert_eq!(std::fs::read(&destination).unwrap(), b"source.flv");
    assert_eq!(std::fs::read(&input).unwrap(), b"replacement");
}

#[tokio::test]
async fn cannot_delete_a_file_when_r2_protection_lookup_fails() {
    let (dir, pool) = setup().await;
    let video = file(dir.path(), "recording.flv");
    sqlx::query("DROP TABLE r2_upload_tasks")
        .execute(&pool)
        .await
        .unwrap();

    assert!(
        remove(&Retention::without_delay(pool), &[&video])
            .await
            .is_err()
    );
    assert!(video.exists());
}

#[tokio::test]
async fn removal_waits_for_another_process_holding_the_lifecycle_lock() {
    let (dir, pool) = setup().await;
    let video = file(dir.path(), "recording.flv");
    let (_, module) = module_path!().split_once("::").unwrap();
    let helper = format!("{module}::lifecycle_lock_helper");
    let mut child = tokio::process::Command::new(std::env::current_exe().unwrap())
        .args(["--ignored", "--exact", &helper])
        .env("BILIUP_R2_TEST_LOCK_DIR", dir.path())
        .stdin(std::process::Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let ready = dir.path().join("lock-ready");
    tokio::time::timeout(Duration::from_secs(10), async {
        while !ready.exists() {
            assert!(child.try_wait().unwrap().is_none());
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("child must acquire the database lifecycle lock");

    let source = video.clone();
    let mut removal =
        tokio::spawn(async move { remove(&Retention::without_delay(pool), &[&source]).await });
    assert!(
        tokio::time::timeout(Duration::from_millis(300), &mut removal)
            .await
            .is_err()
    );
    assert!(video.exists());

    drop(child.stdin.take());
    assert!(child.wait().await.unwrap().success());
    let outcome = tokio::time::timeout(Duration::from_secs(10), removal)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(outcome, [Disposal::Untracked]);
    assert!(!video.exists());
}

#[tokio::test]
#[ignore = "child process for removal_waits_for_another_process_holding_the_lifecycle_lock"]
async fn lifecycle_lock_helper() {
    use std::io::Read;

    let Some(dir) = std::env::var_os("BILIUP_R2_TEST_LOCK_DIR").map(PathBuf::from) else {
        return;
    };
    let pool = open(&dir).await;
    let lock = crate::r2::lifecycle_lock(&pool).await.unwrap();
    assert!(lock.is_some());
    std::fs::write(dir.join("lock-ready"), b"").unwrap();
    std::io::stdin().read_exact(&mut [0]).unwrap_err();
}
