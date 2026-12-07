use super::{now_ms, queue, transport};
use crate::server::config::Config;
use crate::server::workbench::retention::MEDIA_LIFECYCLE;
use bytes::Bytes;
use sha2::{Digest, Sha256};
use sqlx::SqlitePool;
use std::sync::{Arc, RwLock};
use std::time::{Duration, UNIX_EPOCH};
use tokio::io::AsyncReadExt;
use tokio_util::sync::CancellationToken;

const LEASE_MS: i64 = 60_000;
const PART_BYTES: usize = 16 * 1024 * 1024;
const MAX_ATTEMPTS: i64 = 6;

#[derive(Debug)]
struct Failure {
    message: String,
    retryable: bool,
}
impl Failure {
    fn local(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            retryable: false,
        }
    }

    fn changed_source() -> Self {
        Self::local("R2 源文件版本已变化，已阻止上传；请确认文件后创建新任务")
    }
}
impl From<transport::TransferError> for Failure {
    fn from(error: transport::TransferError) -> Self {
        Self {
            retryable: error.is_retryable(),
            message: error.to_string(),
        }
    }
}

pub(crate) struct Worker {
    stop: CancellationToken,
    task: tokio::task::JoinHandle<()>,
}
impl Worker {
    pub(crate) fn spawn(pool: SqlitePool, config: Arc<RwLock<Config>>) -> Arc<Self> {
        let stop = CancellationToken::new();
        let cancellation = stop.clone();
        let task = tokio::spawn(async move {
            loop {
                if cancellation.is_cancelled() {
                    break;
                }
                if config.read().unwrap().r2_enabled {
                    match run_one(&pool, &cancellation).await {
                        Ok(true) => continue,
                        Ok(false) => (),
                        Err(error) => tracing::error!(%error,"R2 持久化队列执行失败，稍后重试"),
                    }
                }
                tokio::select! { _=cancellation.cancelled()=>break, _=tokio::time::sleep(Duration::from_secs(2))=>() }
            }
        });
        Arc::new(Self { stop, task })
    }
    pub(crate) fn stop(&self) {
        self.stop.cancel();
    }
}
impl Drop for Worker {
    fn drop(&mut self) {
        self.stop.cancel();
        self.task.abort();
    }
}

/// Shared by CLI and service. Claim/heartbeat/result writes all fence ownership.
pub(crate) async fn run_one(pool: &SqlitePool, stop: &CancellationToken) -> sqlx::Result<bool> {
    run_one_selected(pool, stop, None).await
}
pub(crate) async fn run_one_ids(
    pool: &SqlitePool,
    stop: &CancellationToken,
    ids: &[String],
) -> sqlx::Result<bool> {
    run_one_selected(pool, stop, Some(ids)).await
}
async fn run_one_selected(
    pool: &SqlitePool,
    stop: &CancellationToken,
    ids: Option<&[String]>,
) -> sqlx::Result<bool> {
    let claimed = match ids {
        Some(ids) => queue::claim_ids(pool, ids, now_ms(), LEASE_MS).await?,
        None => queue::claim(pool, now_ms(), LEASE_MS).await?,
    };
    let Some(task) = claimed else {
        return Ok(false);
    };
    let token = task
        .lease_token
        .as_deref()
        .expect("claimed task has a token");
    let transfer = async { transfer(pool, &task, transport::Credentials::from_env()?).await };
    tokio::pin!(transfer);
    let mut heartbeat = tokio::time::interval(Duration::from_secs(10));
    let result = loop {
        tokio::select! {
            biased;
            _=stop.cancelled()=>return Ok(true),
            _=heartbeat.tick()=> {
                if !queue::heartbeat(pool,&task.id,token,now_ms(),LEASE_MS).await? {
                    tracing::warn!(task_id=task.id,"R2 任务租约失效，已中止本 worker 的传输");
                    return Ok(true);
                }
            },
            result=&mut transfer=>break result,
        }
    };
    match result {
        Ok(()) => {
            let _lifecycle = MEDIA_LIFECYCLE.write().await;
            if queue::succeed(pool, &task.id, token, now_ms()).await? {
                tracing::info!(
                    task_id = task.id,
                    bucket = task.bucket,
                    object_key = task.object_key,
                    "R2 完整对象已确认，上传任务已持久化成功"
                );
            }
        }
        Err(error) => {
            let retry_at = (error.retryable && task.attempts < MAX_ATTEMPTS).then(|| {
                now_ms()
                    + 30_000_i64
                        .saturating_mul(1_i64 << task.attempts.saturating_sub(1).min(4) as u32)
                        .min(300_000)
            });
            queue::fail(pool, &task.id, token, &error.message, retry_at, now_ms()).await?;
            tracing::warn!(task_id=task.id,error=%error.message,?retry_at,"R2 上传未完成，任务和本地文件继续保留");
        }
    }
    Ok(true)
}

async fn validate_source(task: &queue::Task) -> Result<tokio::fs::File, Failure> {
    let file = tokio::fs::File::open(&task.source_path)
        .await
        .map_err(|_| Failure::local("R2 源文件不存在或不可读取"))?;
    let meta = file
        .metadata()
        .await
        .map_err(|_| Failure::local("R2 无法读取源文件属性"))?;
    let modified = meta
        .modified()
        .ok()
        .and_then(|v| v.duration_since(UNIX_EPOCH).ok())
        .map(|v| v.as_nanos().to_string());
    if !meta.is_file()
        || meta.len() != task.source_bytes as u64
        || modified.as_deref() != Some(task.source_modified_ns.as_str())
    {
        return Err(Failure::changed_source());
    }
    Ok(file)
}

fn validate_digest(task: &queue::Task, digest: Sha256) -> Result<(), Failure> {
    if format!("{:x}", digest.finalize()) != task.source_version {
        return Err(Failure::changed_source());
    }
    Ok(())
}

async fn transfer(
    pool: &SqlitePool,
    task: &queue::Task,
    credentials: transport::Credentials,
) -> Result<(), Failure> {
    let client = transport::Client::new(&task.endpoint, &task.bucket, credentials)?;
    let identity = transport::ObjectIdentity {
        task_id: task.id.clone(),
        source_version: task.source_version.clone(),
    };
    // Resolves complete-acknowledgement loss after a process crash, including
    // when the source was removed externally after the remote commit.
    if client
        .head(&task.object_key, &identity, task.source_bytes as u64)
        .await?
    {
        return Ok(());
    }
    let mut file = validate_source(task).await?;
    let token = task.lease_token.as_deref().expect("claim token");
    if let Some(old) = &task.upload_id {
        client.abort_multipart(&task.object_key, old).await?;
        if !queue::set_upload_id(pool, &task.id, token, None, now_ms())
            .await
            .map_err(|_| Failure::local("R2 无法持久化旧分片清理状态"))?
        {
            return Err(Failure::local("R2 租约失效"));
        }
    }
    let mime = mime_guess::from_path(&task.source_path).first_or_octet_stream();
    let mut digest = Sha256::new();
    if task.source_bytes == 0 {
        validate_source(task).await?;
        validate_digest(task, digest)?;
        client
            .put_empty(&task.object_key, &identity, mime.as_ref())
            .await?;
    } else {
        let upload_id = client
            .create_multipart(&task.object_key, &identity, mime.as_ref())
            .await?;
        if !queue::set_upload_id(pool, &task.id, token, Some(&upload_id), now_ms())
            .await
            .map_err(|_| Failure::local("R2 无法持久化分片会话"))?
        {
            let _ = client.abort_multipart(&task.object_key, &upload_id).await;
            return Err(Failure::local("R2 租约失效"));
        }
        let mut etags = Vec::new();
        let mut remaining = task.source_bytes as u64;
        // R2 supports at most 10,000 parts. Round up to MiB and keep memory
        // bounded by one chunk rather than reading a multi-GB file into RAM.
        let minimum = (remaining.div_ceil(10_000)).div_ceil(1024 * 1024) * (1024 * 1024);
        let part_size = (PART_BYTES as u64).max(minimum);
        if part_size > 512 * 1024 * 1024 {
            return Err(Failure::local("R2 文件过大，分片需要超过 512 MiB 内存上限"));
        }
        let mut number = 1;
        while remaining > 0 {
            let size = remaining.min(part_size) as usize;
            let mut part = vec![0u8; size];
            file.read_exact(&mut part)
                .await
                .map_err(|_| Failure::local("R2 读取源文件分片失败，已保留任务"))?;
            digest.update(&part);
            let etag = client
                .upload_part(&task.object_key, &upload_id, number, Bytes::from(part))
                .await?;
            etags.push((number, etag));
            remaining -= size as u64;
            number += 1;
        }
        // A changing source must never become a successful object.
        validate_source(task).await?;
        validate_digest(task, digest)?;
        client
            .complete_multipart(&task.object_key, &upload_id, &etags)
            .await?;
    }
    if !client
        .head(&task.object_key, &identity, task.source_bytes as u64)
        .await?
    {
        return Err(Failure {
            message: "R2 完成响应后对象身份或长度校验未通过".into(),
            retryable: true,
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::to_bytes;
    use axum::extract::Request;
    use axum::http::{Method, StatusCode, header::ETAG};
    use axum::response::IntoResponse;
    use std::sync::atomic::{AtomicBool, Ordering};

    #[tokio::test]
    async fn four_gib_interrupted_task_reopens_and_restarts_at_part_one() {
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("four-gib.mp4");
        let file = std::fs::File::create(&source).unwrap();
        file.set_len(4 * 1024 * 1024 * 1024).unwrap();
        drop(file);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let db = dir.path().join("queue.sqlite3");
        let pool = crate::server::infrastructure::connection_pool::ConnectionManager::new_pool(
            db.to_str().unwrap(),
        )
        .await
        .unwrap();
        let modified = std::fs::metadata(&source)
            .unwrap()
            .modified()
            .unwrap()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
            .to_string();
        let new = queue::NewTask {
            source_path: source.to_string_lossy().into_owned(),
            source_bytes: 4 * 1024 * 1024 * 1024,
            source_modified_ns: modified,
            source_version: "persisted-content-digest".into(),
            endpoint,
            bucket: "videos".into(),
            object_key: "session/four-gib.mp4".into(),
            session_id: None,
        };
        let then = now_ms() - 70_000;
        let original = queue::enqueue(&pool, &new, then).await.unwrap();
        let old = queue::claim(&pool, then, 1000).await.unwrap().unwrap();
        queue::set_upload_id(
            &pool,
            &old.id,
            old.lease_token.as_deref().unwrap(),
            Some("interrupted"),
            then + 1,
        )
        .await
        .unwrap();
        pool.close().await;
        let pool = crate::server::infrastructure::connection_pool::ConnectionManager::new_pool(
            db.to_str().unwrap(),
        )
        .await
        .unwrap();
        let resumed = queue::claim(&pool, now_ms(), LEASE_MS)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(resumed.id, original.id);
        assert_eq!(resumed.object_key, original.object_key);
        assert_eq!(resumed.attempts, 2);
        let aborted = Arc::new(AtomicBool::new(false));
        let restarted = Arc::new(AtomicBool::new(false));
        let a = aborted.clone();
        let r = restarted.clone();
        let app=axum::Router::new().fallback(move|request:Request| {let a=a.clone();let r=r.clone();async move {
            match (request.method(),request.uri().query()) {
                (&Method::HEAD,_)=>StatusCode::NOT_FOUND.into_response(),
                (&Method::DELETE,Some("uploadId=interrupted"))=>{a.store(true,Ordering::Relaxed);StatusCode::NO_CONTENT.into_response()},
                (&Method::POST,Some("uploads="))=>{assert!(a.load(Ordering::Relaxed));"<InitiateMultipartUploadResult><UploadId>fresh</UploadId></InitiateMultipartUploadResult>".into_response()},
                (&Method::PUT,Some("partNumber=1&uploadId=fresh"))=>{let bytes=to_bytes(request.into_body(),PART_BYTES).await.unwrap();assert_eq!(bytes.len(),PART_BYTES);assert!(bytes.iter().all(|b|*b==0));r.store(true,Ordering::Relaxed);StatusCode::BAD_GATEWAY.into_response()},
                _=>StatusCode::BAD_REQUEST.into_response(),
            }
        }});
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let error = transfer(
            &pool,
            &resumed,
            transport::Credentials::new("key".into(), "secret".into()),
        )
        .await
        .unwrap_err();
        server.abort();
        assert!(error.retryable);
        assert!(restarted.load(Ordering::Relaxed));
        assert!(
            queue::fail(
                &pool,
                &resumed.id,
                resumed.lease_token.as_deref().unwrap(),
                &error.message,
                Some(now_ms() + 30_000),
                now_ms()
            )
            .await
            .unwrap()
        );
        pool.close().await;
        let pool = crate::server::infrastructure::connection_pool::ConnectionManager::new_pool(
            db.to_str().unwrap(),
        )
        .await
        .unwrap();
        let saved = queue::get(&pool, &original.id).await.unwrap().unwrap();
        assert_eq!(saved.state, "retry_wait");
        assert!(source.exists());
        assert_eq!(
            std::fs::metadata(source).unwrap().len(),
            4 * 1024 * 1024 * 1024
        );
    }

    #[tokio::test]
    async fn acknowledged_remote_object_recovers_without_reupload_after_db_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("done.mp4");
        tokio::fs::write(&source, b"done").await.unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let target = super::super::Target::new(&endpoint, "videos", "").unwrap();
        let new = super::super::new_task(&target, &source, None)
            .await
            .unwrap();
        let db = dir.path().join("queue.sqlite3");
        let pool = crate::server::infrastructure::connection_pool::ConnectionManager::new_pool(
            db.to_str().unwrap(),
        )
        .await
        .unwrap();
        let then = now_ms() - 70_000;
        let task = queue::enqueue(&pool, &new, then).await.unwrap();
        queue::claim(&pool, then, 1000).await.unwrap().unwrap();
        pool.close().await;
        let pool = crate::server::infrastructure::connection_pool::ConnectionManager::new_pool(
            db.to_str().unwrap(),
        )
        .await
        .unwrap();
        let resumed = queue::claim(&pool, now_ms(), LEASE_MS)
            .await
            .unwrap()
            .unwrap();
        let other = Arc::new(AtomicBool::new(false));
        let flag = other.clone();
        let id = task.id.clone();
        let version = task.source_version.clone();
        let app = axum::Router::new().fallback(move |request: Request| {
            let id = id.clone();
            let version = version.clone();
            let flag = flag.clone();
            async move {
                if request.method() == Method::HEAD {
                    (
                        [
                            ("content-length", "4".to_string()),
                            ("x-amz-meta-task-id", id),
                            ("x-amz-meta-source-version", version),
                        ],
                        "",
                    )
                        .into_response()
                } else {
                    flag.store(true, Ordering::Relaxed);
                    StatusCode::BAD_REQUEST.into_response()
                }
            }
        });
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        transfer(
            &pool,
            &resumed,
            transport::Credentials::new("key".into(), "secret".into()),
        )
        .await
        .unwrap();
        server.abort();
        assert!(!other.load(Ordering::Relaxed));
        assert!(
            queue::succeed(
                &pool,
                &resumed.id,
                resumed.lease_token.as_deref().unwrap(),
                now_ms()
            )
            .await
            .unwrap()
        );
        assert_eq!(
            queue::get(&pool, &task.id).await.unwrap().unwrap().state,
            "succeeded"
        );
    }

    #[tokio::test]
    async fn changed_content_with_same_metadata_never_completes_multipart() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("recording.mp4");
        tokio::fs::write(&path, b"first").await.unwrap();
        let mtime = std::fs::metadata(&path).unwrap().modified().unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let target = super::super::Target::new(&endpoint, "videos", "").unwrap();
        let new = super::super::new_task(&target, &path, None).await.unwrap();
        tokio::fs::write(&path, b"other").await.unwrap();
        std::fs::OpenOptions::new()
            .write(true)
            .open(&path)
            .unwrap()
            .set_times(std::fs::FileTimes::new().set_modified(mtime))
            .unwrap();

        let pool = SqlitePool::connect("sqlite::memory:").await.unwrap();
        sqlx::raw_sql(include_str!("../../migrations/20_r2_uploads.sql"))
            .execute(&pool)
            .await
            .unwrap();
        queue::enqueue(&pool, &new, now_ms()).await.unwrap();
        let task = queue::claim(&pool, now_ms(), LEASE_MS)
            .await
            .unwrap()
            .unwrap();

        let part_received = Arc::new(AtomicBool::new(false));
        let complete_received = Arc::new(AtomicBool::new(false));
        let part = part_received.clone();
        let complete = complete_received.clone();
        let app = axum::Router::new().fallback(move |request: Request| {
            let part = part.clone();
            let complete = complete.clone();
            async move {
                match (request.method(), request.uri().query()) {
                    (&Method::HEAD, _) => StatusCode::NOT_FOUND.into_response(),
                    (&Method::POST, Some("uploads=")) => {
                        "<InitiateMultipartUploadResult><UploadId>test</UploadId></InitiateMultipartUploadResult>".into_response()
                    }
                    (&Method::PUT, Some("partNumber=1&uploadId=test")) => {
                        let bytes = to_bytes(request.into_body(), 5).await.unwrap();
                        assert_eq!(bytes.as_ref(), b"other");
                        part.store(true, Ordering::Relaxed);
                        ([(ETAG, "\"part-1\"")], "").into_response()
                    }
                    (&Method::POST, Some("uploadId=test")) => {
                        complete.store(true, Ordering::Relaxed);
                        StatusCode::BAD_REQUEST.into_response()
                    }
                    _ => StatusCode::BAD_REQUEST.into_response(),
                }
            }
        });
        let remote = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let credentials = transport::Credentials::new("test-key".into(), "test-secret".into());
        let result = transfer(&pool, &task, credentials).await;
        remote.abort();

        assert!(part_received.load(Ordering::Relaxed));
        assert!(!complete_received.load(Ordering::Relaxed));
        let failure = result.unwrap_err();
        assert!(!failure.retryable);
        assert!(failure.message.contains("源文件版本已变化"));
    }
}
