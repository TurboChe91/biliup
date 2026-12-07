use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use ring::rand::{SecureRandom, SystemRandom};
use serde::{Deserialize, Serialize};
use sqlx::{QueryBuilder, Sqlite, SqlitePool, types::Json};
use std::path::Path;

#[derive(Debug, Clone, Serialize, Deserialize, sqlx::FromRow)]
pub(crate) struct Task {
    pub(crate) id: String,
    pub(crate) source_path: String,
    pub(crate) source_bytes: i64,
    pub(crate) source_modified_ns: String,
    pub(crate) source_version: String,
    pub(crate) endpoint: String,
    pub(crate) bucket: String,
    pub(crate) object_key: String,
    pub(crate) session_id: Option<i64>,
    pub(crate) state: String,
    pub(crate) attempts: i64,
    pub(crate) next_attempt_at: i64,
    pub(crate) upload_id: Option<String>,
    pub(crate) lease_token: Option<String>,
    pub(crate) lease_until: Option<i64>,
    pub(crate) last_error: Option<String>,
    pub(crate) etag: Option<String>,
    pub(crate) created_at: i64,
    pub(crate) updated_at: i64,
}

pub(crate) struct NewTask {
    /// Use the same normalized absolute path for enqueue and retention checks.
    pub(crate) source_path: String,
    pub(crate) source_bytes: i64,
    pub(crate) source_modified_ns: String,
    pub(crate) source_version: String,
    pub(crate) endpoint: String,
    pub(crate) bucket: String,
    pub(crate) object_key: String,
    pub(crate) session_id: Option<i64>,
}

fn opaque_token() -> sqlx::Result<String> {
    let mut bytes = [0; 24];
    SystemRandom::new()
        .fill(&mut bytes)
        .map_err(|_| sqlx::Error::Io(std::io::Error::other("cannot generate R2 queue token")))?;
    Ok(URL_SAFE_NO_PAD.encode(bytes))
}

pub(crate) async fn enqueue(pool: &SqlitePool, new: &NewTask, now: i64) -> sqlx::Result<Task> {
    if !Path::new(&new.source_path).is_absolute() {
        return Err(sqlx::Error::Protocol(
            "R2 upload source path must be absolute".into(),
        ));
    }

    let id = opaque_token()?;
    let mut tx = pool.begin().await?;
    let inserted = sqlx::query_as(
        "INSERT INTO r2_upload_tasks (
             id, source_path, source_bytes, source_modified_ns, source_version,
             endpoint, bucket, object_key, session_id, state, next_attempt_at,
             created_at, updated_at
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, 'pending', ?10, ?10, ?10)
         ON CONFLICT (source_path, source_version, endpoint, bucket, object_key) DO NOTHING
         RETURNING *",
    )
    .bind(id)
    .bind(&new.source_path)
    .bind(new.source_bytes)
    .bind(&new.source_modified_ns)
    .bind(&new.source_version)
    .bind(&new.endpoint)
    .bind(&new.bucket)
    .bind(&new.object_key)
    .bind(new.session_id)
    .bind(now)
    .fetch_optional(&mut *tx)
    .await?;

    let task = match inserted {
        Some(task) => task,
        None => {
            sqlx::query_as(
                "SELECT * FROM r2_upload_tasks WHERE source_path = ? AND source_version = ?
                 AND endpoint = ? AND bucket = ? AND object_key = ?",
            )
            .bind(&new.source_path)
            .bind(&new.source_version)
            .bind(&new.endpoint)
            .bind(&new.bucket)
            .bind(&new.object_key)
            .fetch_one(&mut *tx)
            .await?
        }
    };
    tx.commit().await?;
    Ok(task)
}

pub(crate) async fn claim(
    pool: &SqlitePool,
    now: i64,
    lease_ms: i64,
) -> sqlx::Result<Option<Task>> {
    claim_next(pool, None, now, lease_ms).await
}

pub(crate) async fn claim_ids(
    pool: &SqlitePool,
    ids: &[String],
    now: i64,
    lease_ms: i64,
) -> sqlx::Result<Option<Task>> {
    if ids.is_empty() {
        return Ok(None);
    }
    claim_next(pool, Some(ids), now, lease_ms).await
}

async fn claim_next(
    pool: &SqlitePool,
    ids: Option<&[String]>,
    now: i64,
    lease_ms: i64,
) -> sqlx::Result<Option<Task>> {
    let token = opaque_token()?;
    let mut tx = pool.begin().await?;
    let mut query = QueryBuilder::<Sqlite>::new(
        "UPDATE r2_upload_tasks
         SET state = 'uploading', attempts = attempts + 1, lease_token = ",
    );
    query
        .push_bind(token)
        .push(", lease_until = ")
        .push_bind(now.saturating_add(lease_ms))
        .push(", updated_at = ")
        .push_bind(now)
        .push(
            " WHERE rowid = (
              SELECT rowid FROM r2_upload_tasks
              WHERE ((state IN ('pending', 'retry_wait') AND next_attempt_at <= ",
        )
        .push_bind(now)
        .push(") OR (state = 'uploading' AND lease_until <= ")
        .push_bind(now)
        .push("))");
    if let Some(ids) = ids {
        query
            .push(" AND id IN (SELECT value FROM json_each(")
            .push_bind(Json(ids))
            .push("))");
    }
    query.push(" ORDER BY created_at, rowid LIMIT 1) RETURNING *");
    let task = query.build_query_as().fetch_optional(&mut *tx).await?;
    tx.commit().await?;
    Ok(task)
}

pub(crate) async fn heartbeat(
    pool: &SqlitePool,
    id: &str,
    token: &str,
    now: i64,
    lease_ms: i64,
) -> sqlx::Result<bool> {
    let changed = sqlx::query(
        "UPDATE r2_upload_tasks SET lease_until = MAX(lease_until, ?4), updated_at = ?3
         WHERE id = ?1 AND state = 'uploading' AND lease_token = ?2 AND lease_until > ?3",
    )
    .bind(id)
    .bind(token)
    .bind(now)
    .bind(now.saturating_add(lease_ms))
    .execute(pool)
    .await?;
    Ok(changed.rows_affected() == 1)
}

pub(crate) async fn set_upload_id(
    pool: &SqlitePool,
    id: &str,
    token: &str,
    upload_id: Option<&str>,
    now: i64,
) -> sqlx::Result<bool> {
    let changed = sqlx::query(
        "UPDATE r2_upload_tasks SET upload_id = ?4, updated_at = ?3
         WHERE id = ?1 AND state = 'uploading' AND lease_token = ?2 AND lease_until > ?3",
    )
    .bind(id)
    .bind(token)
    .bind(now)
    .bind(upload_id)
    .execute(pool)
    .await?;
    Ok(changed.rows_affected() == 1)
}

pub(crate) async fn succeed(
    pool: &SqlitePool,
    id: &str,
    token: &str,
    now: i64,
) -> sqlx::Result<bool> {
    let changed = sqlx::query(
        "UPDATE r2_upload_tasks
         SET state = 'succeeded', upload_id = NULL, last_error = NULL,
             lease_token = NULL, lease_until = NULL, updated_at = ?3
         WHERE id = ?1 AND state = 'uploading' AND lease_token = ?2 AND lease_until > ?3",
    )
    .bind(id)
    .bind(token)
    .bind(now)
    .execute(pool)
    .await?;
    Ok(changed.rows_affected() == 1)
}

pub(crate) async fn fail(
    pool: &SqlitePool,
    id: &str,
    token: &str,
    error: &str,
    retry_at: Option<i64>,
    now: i64,
) -> sqlx::Result<bool> {
    let error: String = error.chars().take(1024).collect();
    let state = if retry_at.is_some() {
        "retry_wait"
    } else {
        "blocked"
    };
    let changed = sqlx::query(
        "UPDATE r2_upload_tasks
         SET state = ?4, last_error = ?5, next_attempt_at = ?6,
             lease_token = NULL, lease_until = NULL, updated_at = ?3
         WHERE id = ?1 AND state = 'uploading' AND lease_token = ?2 AND lease_until > ?3",
    )
    .bind(id)
    .bind(token)
    .bind(now)
    .bind(state)
    .bind(error)
    .bind(retry_at.unwrap_or(now))
    .execute(pool)
    .await?;
    Ok(changed.rows_affected() == 1)
}

pub(crate) async fn retry(pool: &SqlitePool, id: &str, now: i64) -> sqlx::Result<bool> {
    let changed = sqlx::query(
        "UPDATE r2_upload_tasks SET state = 'pending', attempts = 0,
             next_attempt_at = ?2, updated_at = ?2
         WHERE id = ?1 AND state = 'blocked'",
    )
    .bind(id)
    .bind(now)
    .execute(pool)
    .await?;
    Ok(changed.rows_affected() == 1)
}

pub(crate) async fn cancel(pool: &SqlitePool, id: &str, now: i64) -> sqlx::Result<bool> {
    let changed = sqlx::query(
        "UPDATE r2_upload_tasks SET state = 'cancelled', lease_token = NULL,
             lease_until = NULL, updated_at = ?2
         WHERE id = ?1 AND (
             state IN ('pending', 'retry_wait', 'blocked')
             OR (state = 'uploading' AND lease_until <= ?2)
         )",
    )
    .bind(id)
    .bind(now)
    .execute(pool)
    .await?;
    Ok(changed.rows_affected() == 1)
}

pub(crate) async fn get(pool: &SqlitePool, id: &str) -> sqlx::Result<Option<Task>> {
    sqlx::query_as("SELECT * FROM r2_upload_tasks WHERE id = ?")
        .bind(id)
        .fetch_optional(pool)
        .await
}

pub(crate) async fn list(pool: &SqlitePool, limit: i64) -> sqlx::Result<Vec<Task>> {
    sqlx::query_as("SELECT * FROM r2_upload_tasks ORDER BY created_at DESC, rowid DESC LIMIT ?")
        .bind(limit.clamp(0, 200))
        .fetch_all(pool)
        .await
}

pub(crate) async fn protected(pool: &SqlitePool, path: &str) -> sqlx::Result<bool> {
    sqlx::query_scalar(
        "SELECT EXISTS (
             SELECT 1 FROM r2_upload_tasks WHERE source_path = ?
             AND state NOT IN ('succeeded', 'cancelled')
         )",
    )
    .bind(path)
    .fetch_one(pool)
    .await
}

#[cfg(test)]
#[path = "queue_tests.rs"]
mod tests;
