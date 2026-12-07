//! Durable R2 uploads. SQLite is the source of truth; workers are disposable.
pub(crate) mod automatic;
pub mod cli;
pub(crate) mod journal;
pub(crate) mod queue;
pub(crate) mod transport;
pub(crate) mod worker;

use crate::server::errors::{AppError, AppResult};
use error_stack::ResultExt;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};
use std::time::UNIX_EPOCH;
use tokio::io::AsyncReadExt;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct Target {
    pub endpoint: String,
    pub bucket: String,
    pub prefix: String,
}

impl Target {
    pub fn new(endpoint: &str, bucket: &str, prefix: &str) -> Result<Self, String> {
        let url = url::Url::parse(endpoint.trim()).map_err(|_| "R2 endpoint 必须是 HTTPS 地址")?;
        let loopback =
            cfg!(test) && matches!(url.host_str(), Some("localhost" | "127.0.0.1" | "[::1]"));
        if (url.scheme() != "https" && !(loopback && url.scheme() == "http"))
            || !url.has_host()
            || !url.username().is_empty()
            || url.password().is_some()
            || url.path() != "/"
            || url.query().is_some()
            || url.fragment().is_some()
        {
            return Err("R2 endpoint 只能包含 HTTPS 主机地址，不能含路径、凭据或查询参数".into());
        }
        if !(3..=63).contains(&bucket.len())
            || bucket.starts_with('-')
            || bucket.ends_with('-')
            || !bucket
                .bytes()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'-')
        {
            return Err("R2 bucket 应为 3–63 位小写字母、数字或连字符".into());
        }
        let prefix = prefix.trim_matches('/');
        if prefix.chars().any(char::is_control)
            || prefix.split('/').any(|s| matches!(s, "." | ".."))
        {
            return Err("R2 前缀不能包含控制字符".into());
        }
        Ok(Self {
            endpoint: url.origin().ascii_serialization(),
            bucket: bucket.into(),
            prefix: prefix.into(),
        })
    }

    pub fn configured(config: &crate::server::config::Config) -> Result<Option<Self>, String> {
        if !config.r2_enabled {
            return Ok(None);
        }
        Self::new(
            config.r2_endpoint.as_deref().unwrap_or(""),
            config.r2_bucket.as_deref().unwrap_or(""),
            config.r2_prefix.as_deref().unwrap_or(""),
        )
        .map(Some)
    }
}

pub(crate) fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

pub(crate) fn is_memory(pool: &sqlx::SqlitePool) -> bool {
    let options = pool.connect_options();
    let name = options.get_filename().to_string_lossy();
    name == ":memory:" || name.starts_with("file:sqlx-in-memory-")
}

pub(crate) fn absolute(path: &Path) -> std::io::Result<PathBuf> {
    // Do not require existence: retention also checks missing files and siblings.
    std::path::absolute(path).map(|p| {
        p.components()
            .filter(|c| !matches!(c, std::path::Component::CurDir))
            .collect()
    })
}

fn ensure_recording_path(path: &Path) -> AppResult<()> {
    if path.extension().is_some_and(|e| e == "part")
        || crate::server::common::processing::masking::is_unmasked(path)
    {
        return Err(AppError::Custom(
            "R2 只能上传已完成处理的文件，不能上传 .part 或未遮挡原片".into(),
        )
        .into());
    }
    if !path.extension().and_then(|e| e.to_str()).is_some_and(|e| {
        ["mp4", "flv", "ts", "mkv", "webm", "m4v", "mov", "m4s"]
            .iter()
            .any(|v| e.eq_ignore_ascii_case(v))
    }) {
        return Err(AppError::Custom(
            "R2 上传只接受本地视频文件，不能提交索引、数据库或仍在变化的缓存".into(),
        )
        .into());
    }
    Ok(())
}

pub(crate) async fn new_task(
    target: &Target,
    path: &Path,
    session_id: Option<i64>,
) -> AppResult<queue::NewTask> {
    ensure_recording_path(path)?;
    let path = tokio::fs::canonicalize(path)
        .await
        .change_context(AppError::Unknown)?;
    ensure_recording_path(&path)?;
    let meta = tokio::fs::metadata(&path)
        .await
        .change_context(AppError::Unknown)?;
    if !meta.is_file() {
        return Err(AppError::Custom("R2 源路径必须是普通文件".into()).into());
    }
    let modified = meta.modified().change_context(AppError::Unknown)?;
    let modified_ns = modified
        .duration_since(UNIX_EPOCH)
        .change_context(AppError::Unknown)?
        .as_nanos()
        .to_string();
    let source_path = path
        .to_str()
        .ok_or_else(|| AppError::Custom("R2 源路径必须是 UTF-8".into()))?
        .to_owned();
    let bytes = i64::try_from(meta.len()).change_context(AppError::Unknown)?;
    let name = path
        .file_name()
        .and_then(|s| s.to_str())
        .ok_or_else(|| AppError::Custom("R2 文件名无效".into()))?;
    // Read one byte beyond the snapshot to detect growth without following an
    // actively appended file. Capture attributes again on the open file and path.
    let read_limit = meta.len() + 1;
    let mut file = tokio::fs::File::open(&path)
        .await
        .change_context(AppError::Unknown)?
        .take(read_limit);
    let mut digest = Sha256::new();
    let mut chunk = vec![0; 1024 * 1024];
    loop {
        let read = file
            .read(&mut chunk)
            .await
            .change_context(AppError::Unknown)?;
        if read == 0 {
            break;
        }
        digest.update(&chunk[..read]);
    }
    let read_bytes = read_limit - file.limit();
    let opened = file
        .into_inner()
        .metadata()
        .await
        .change_context(AppError::Unknown)?;
    let at_path = tokio::fs::metadata(&path)
        .await
        .change_context(AppError::Unknown)?;
    for after in [opened, at_path] {
        if read_bytes != meta.len()
            || !after.is_file()
            || after.len() != meta.len()
            || after.modified().change_context(AppError::Unknown)? != modified
        {
            return Err(AppError::Custom(
                "R2 源文件在读取时发生变化，请确认文件已处理完成后重试".into(),
            )
            .into());
        }
    }
    let source_version = format!("{:x}", digest.finalize());
    let suffix = session_id
        .map(|id| format!("sessions/{id}/{}/{name}", &source_version[..16]))
        .unwrap_or_else(|| name.to_string());
    let object_key = if target.prefix.is_empty() {
        suffix
    } else {
        format!("{}/{suffix}", target.prefix)
    };
    Ok(queue::NewTask {
        source_path,
        source_bytes: bytes,
        source_modified_ns: modified_ns,
        source_version,
        endpoint: target.endpoint.clone(),
        bucket: target.bucket.clone(),
        object_key,
        session_id,
    })
}

/// Caller serializes acquiring/releasing references with MEDIA_LIFECYCLE.
pub(crate) async fn protected(pool: &sqlx::SqlitePool, path: &Path) -> sqlx::Result<bool> {
    let path = absolute(path).map_err(sqlx::Error::Io)?;
    let path = path.to_string_lossy();
    if queue::protected(pool, &path).await? || automatic::protected(pool, &path).await? {
        return Ok(true);
    }
    match tokio::fs::canonicalize(path.as_ref()).await {
        Ok(canonical) => {
            let canonical = canonical.to_string_lossy();
            Ok(queue::protected(pool, &canonical).await?
                || automatic::protected(pool, &canonical).await?)
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(sqlx::Error::Io(e)),
    }
}

/// Cross-process companion to MEDIA_LIFECYCLE. Every enqueue takes this same
/// lock before inspecting its file, and cleanup holds it across check+delete.
/// No SQLite transaction is held over a network request.
pub(crate) async fn lifecycle_lock(
    pool: &sqlx::SqlitePool,
) -> std::io::Result<Option<std::fs::File>> {
    lifecycle_lock_mode(pool, false).await
}
pub(crate) async fn lifecycle_try_lock(
    pool: &sqlx::SqlitePool,
) -> std::io::Result<Option<std::fs::File>> {
    lifecycle_lock_mode(pool, true).await
}
async fn lifecycle_lock_mode(
    pool: &sqlx::SqlitePool,
    nonblocking: bool,
) -> std::io::Result<Option<std::fs::File>> {
    let database: String =
        sqlx::query_scalar("SELECT file FROM pragma_database_list WHERE name='main'")
            .fetch_one(pool)
            .await
            .map_err(std::io::Error::other)?;
    if database.is_empty() {
        return Ok(None);
    }
    let filename = tokio::fs::canonicalize(database).await?;
    let mut sidecar = filename.as_os_str().to_os_string();
    sidecar.push(".media.lock");
    tokio::task::spawn_blocking(move || {
        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(PathBuf::from(sidecar))?;
        if nonblocking {
            file.try_lock().map_err(std::io::Error::other)?;
        } else {
            file.lock()?;
        }
        Ok(Some(file))
    })
    .await
    .map_err(std::io::Error::other)?
}

#[cfg(test)]
mod mod_tests;

#[cfg(test)]
mod lock_tests;

#[cfg(test)]
mod pipeline_tests;
