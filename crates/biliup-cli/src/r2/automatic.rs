//! Durable recording intent and processing-to-upload handoff.
use super::{Target, absolute, journal, new_task, now_ms, queue};
use crate::server::common::processing;
use crate::server::errors::{AppError, AppResult};
use crate::server::infrastructure::context::Context;
use crate::server::infrastructure::models::hook_step::{HookStep, process_video_paths_with_source};
use crate::server::workbench::retention::MEDIA_LIFECYCLE;
use error_stack::ResultExt;
use serde::{Deserialize, Serialize};
use sqlx::SqlitePool;
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct Snapshot {
    pub target: Target,
    pub steps: Vec<HookStep>,
    pub deferred: bool,
    pub minimum_bytes: u64,
}

pub(crate) async fn insert_intent(
    pool: &SqlitePool,
    session: i64,
    snapshot: &Snapshot,
) -> AppResult<()> {
    let _guard = MEDIA_LIFECYCLE.write().await;
    let _disk = super::lifecycle_lock(pool)
        .await
        .change_context(AppError::Unknown)?;
    sqlx::query("INSERT INTO r2_recording_intents(session_id,snapshot,working_dir,created_at) VALUES(?,?,?,?) ON CONFLICT(session_id) DO NOTHING")
        .bind(session).bind(serde_json::to_string(snapshot).change_context(AppError::Unknown)?)
        .bind(std::env::current_dir().change_context(AppError::Unknown)?.to_string_lossy().as_ref()).bind(now_ms())
        .execute(pool).await.change_context(AppError::Unknown)?;
    let frozen = snapshot_for(pool, session)
        .await?
        .expect("committed intent");
    journal::cache(pool, session, frozen).change_context(AppError::Unknown)?;
    Ok(())
}

pub(crate) async fn register(ctx: &Context) -> AppResult<()> {
    let config = ctx.config();
    let Some(target) = Target::configured(&config).map_err(AppError::Custom)? else {
        return Ok(());
    };
    if crate::server::fleet::ha::upload_plan(ctx).await.is_some() {
        return Err(AppError::Custom(
            "首版 R2 自动上传不支持一主一备 HA 房间，请使用普通本地录制或手动补传".into(),
        )
        .into());
    }
    let steps = processing::steps(
        &config,
        &ctx.live_streamer().override_cfg,
        ctx.live_streamer()
            .segment_processor
            .as_deref()
            .unwrap_or_default(),
    )
    .map_err(AppError::Custom)?;
    insert_intent(
        ctx.pool(),
        ctx.id(),
        &Snapshot {
            target,
            steps,
            deferred: crate::server::common::downloaded::configured(ctx),
            minimum_bytes: config.filtering_threshold.saturating_mul(1_000_000),
        },
    )
    .await
}
async fn snapshot_for(pool: &SqlitePool, session: i64) -> AppResult<Option<Snapshot>> {
    let raw: Option<String> =
        sqlx::query_scalar("SELECT snapshot FROM r2_recording_intents WHERE session_id=?")
            .bind(session)
            .fetch_optional(pool)
            .await
            .change_context(AppError::Unknown)?;
    raw.map(|s| serde_json::from_str(&s).change_context(AppError::Unknown))
        .transpose()
}
async fn locate(pool: &SqlitePool, session: i64, path: &Path) -> AppResult<i64> {
    let full = absolute(path).change_context(AppError::Unknown)?;
    let existing: Option<i64> = sqlx::query_scalar(
        "SELECT segment_id FROM r2_segment_handovers WHERE session_id=? AND original_path=?",
    )
    .bind(session)
    .bind(full.to_string_lossy().as_ref())
    .fetch_optional(pool)
    .await
    .change_context(AppError::Unknown)?;
    if let Some(id) = existing {
        return Ok(id);
    }
    let rows: Vec<(i64, String)> =
        sqlx::query_as("SELECT id,path FROM segments WHERE session_id=?")
            .bind(session)
            .fetch_all(pool)
            .await
            .change_context(AppError::Unknown)?;
    for (id, source) in rows {
        if absolute(Path::new(&source)).change_context(AppError::Unknown)? == full {
            return Ok(id);
        }
    }
    let entry = journal::Entry {
        session_id: session,
        path: full,
        danmaku_path: None,
        source_bytes: 0,
        snapshot: snapshot_for(pool, session)
            .await?
            .ok_or_else(|| AppError::Custom("R2 会话意图不存在".into()))?,
    };
    Ok(journal::synthetic_id(&entry))
}
async fn begin(pool: &SqlitePool, id: i64, session: i64, path: &Path, bytes: u64) -> AppResult<()> {
    sqlx::query("INSERT INTO r2_segment_handovers(segment_id,session_id,original_path,source_bytes,state,updated_at) VALUES(?,?,?,?,'preparing',?) ON CONFLICT(segment_id) DO NOTHING")
        .bind(id).bind(session).bind(absolute(path).change_context(AppError::Unknown)?.to_string_lossy().as_ref()).bind(bytes.min(i64::MAX as u64) as i64).bind(now_ms())
        .execute(pool).await.change_context(AppError::Unknown)?;
    Ok(())
}
pub(crate) async fn begin_segment(ctx: &Context, path: &Path) -> AppResult<()> {
    if !ctx.config().r2_enabled && !journal::has_cached(ctx.pool(), ctx.id()) {
        return Ok(());
    }
    if snapshot_for(ctx.pool(), ctx.id()).await?.is_none() {
        if !ctx.config().r2_enabled {
            return Ok(());
        }
        register(ctx).await?;
    }
    journal::record(ctx.pool(), ctx.id(), path, None, false).change_context(AppError::Unknown)?;
    let id = locate(ctx.pool(), ctx.id(), path).await?;
    let bytes = journal::read(ctx.pool())
        .change_context(AppError::Unknown)?
        .into_iter()
        .find(|e| e.session_id == ctx.id() && absolute(path).ok().as_ref() == Some(&e.path))
        .map(|e| e.source_bytes)
        .unwrap_or_else(|| std::fs::metadata(path).map_or(0, |m| m.len()));
    begin(ctx.pool(), id, ctx.id(), path, bytes).await
}
async fn source_id(ctx: &Context, path: &Path) -> AppResult<Option<i64>> {
    sqlx::query_scalar(
        "SELECT segment_id FROM r2_segment_handovers WHERE session_id=? AND original_path=?",
    )
    .bind(ctx.id())
    .bind(
        absolute(path)
            .change_context(AppError::Unknown)?
            .to_string_lossy()
            .as_ref(),
    )
    .fetch_optional(ctx.pool())
    .await
    .change_context(AppError::Unknown)
}
async fn publish(pool: &SqlitePool, id: i64, paths: &[PathBuf], state: &str) -> AppResult<()> {
    sqlx::query("UPDATE r2_segment_handovers SET prepared_paths=?,state=?,last_error=NULL,updated_at=? WHERE segment_id=? AND state!='ignored'")
        .bind(serde_json::to_string(paths).change_context(AppError::Unknown)?).bind(state).bind(now_ms()).bind(id).execute(pool).await.change_context(AppError::Unknown)?;
    Ok(())
}
async fn enqueue_paths(
    pool: &SqlitePool,
    session: i64,
    ids: &[i64],
    target: &Target,
    paths: &[PathBuf],
) -> AppResult<()> {
    let _guard = MEDIA_LIFECYCLE.write().await;
    let _disk = super::lifecycle_lock(pool)
        .await
        .change_context(AppError::Unknown)?;
    let mut tasks = Vec::new();
    for path in paths {
        tasks.push(
            queue::enqueue(
                pool,
                &new_task(target, path, Some(session)).await?,
                now_ms(),
            )
            .await
            .change_context(AppError::Unknown)?
            .id,
        );
    }
    let mut tx = pool.begin().await.change_context(AppError::Unknown)?;
    for id in ids {
        for task in &tasks {
            sqlx::query("INSERT OR IGNORE INTO r2_handover_tasks(segment_id,task_id) VALUES(?,?)")
                .bind(id)
                .bind(task)
                .execute(&mut *tx)
                .await
                .change_context(AppError::Unknown)?;
        }
        sqlx::query("UPDATE r2_segment_handovers SET state='enqueued',last_error=NULL,updated_at=? WHERE segment_id=?").bind(now_ms()).bind(id).execute(&mut *tx).await.change_context(AppError::Unknown)?;
    }
    tx.commit().await.change_context(AppError::Unknown)?;
    for entry in journal::read(pool).change_context(AppError::Unknown)? {
        if entry.session_id == session && ids.contains(&locate(pool, session, &entry.path).await?) {
            journal::remove(pool, &entry).change_context(AppError::Unknown)?;
        }
    }
    Ok(())
}
pub(crate) async fn prepared(ctx: &Context, original: &Path, paths: &[PathBuf]) -> AppResult<()> {
    if !ctx.config().r2_enabled && !journal::has_cached(ctx.pool(), ctx.id()) {
        return Ok(());
    }
    let Some(snapshot) = snapshot_for(ctx.pool(), ctx.id()).await? else {
        return Ok(());
    };
    let Some(path) = paths.first() else {
        return Ok(());
    };
    let id = source_id(ctx, original)
        .await?
        .ok_or_else(|| AppError::Custom("R2 缺少处理前的持久化文件记录".into()))?;
    let safe = vec![absolute(path).change_context(AppError::Unknown)?];
    publish(ctx.pool(), id, &safe, "prepared").await?;
    enqueue_paths(ctx.pool(), ctx.id(), &[id], &snapshot.target, &safe).await
}
pub(crate) async fn accepted(ctx: &Context, original: &Path, paths: &[PathBuf]) -> AppResult<()> {
    if !ctx.config().r2_enabled && !journal::has_cached(ctx.pool(), ctx.id()) {
        return Ok(());
    }
    if let Some(id) = source_id(ctx, original).await? {
        publish(ctx.pool(), id, paths, "waiting_batch").await?;
    }
    Ok(())
}
pub(crate) async fn prepared_batch(ctx: &Context, paths: &[PathBuf]) -> AppResult<()> {
    if !ctx.config().r2_enabled && !journal::has_cached(ctx.pool(), ctx.id()) {
        return Ok(());
    }
    let Some(snapshot) = snapshot_for(ctx.pool(), ctx.id()).await? else {
        return Ok(());
    };
    let ids: Vec<i64> = sqlx::query_scalar(
        "SELECT segment_id FROM r2_segment_handovers WHERE session_id=? AND state='waiting_batch'",
    )
    .bind(ctx.id())
    .fetch_all(ctx.pool())
    .await
    .change_context(AppError::Unknown)?;
    if ids.is_empty() {
        return Ok(());
    }
    let safe: Vec<PathBuf> = paths
        .iter()
        .map(|p| absolute(p))
        .collect::<std::io::Result<_>>()
        .change_context(AppError::Unknown)?;
    if safe.is_empty() {
        return Err(AppError::Custom("R2 批处理未返回视频，已保留准备任务".into()).into());
    }
    let mut tx = ctx.pool().begin().await.change_context(AppError::Unknown)?;
    let raw = serde_json::to_string(&safe).change_context(AppError::Unknown)?;
    for id in &ids {
        sqlx::query("UPDATE r2_segment_handovers SET prepared_paths=?,state='prepared',updated_at=? WHERE segment_id=?").bind(&raw).bind(now_ms()).bind(id).execute(&mut *tx).await.change_context(AppError::Unknown)?;
    }
    tx.commit().await.change_context(AppError::Unknown)?;
    enqueue_paths(ctx.pool(), ctx.id(), &ids, &snapshot.target, &safe).await
}
pub(crate) async fn ignore_segment(ctx: &Context, path: &Path) -> AppResult<()> {
    if !ctx.config().r2_enabled && !journal::has_cached(ctx.pool(), ctx.id()) {
        return Ok(());
    }
    if let Some(id) = source_id(ctx, path).await? {
        ignore(ctx.pool(), id).await?;
    }
    Ok(())
}
async fn ignore(pool: &SqlitePool, id: i64) -> AppResult<()> {
    sqlx::query("UPDATE r2_segment_handovers SET state='ignored',updated_at=? WHERE segment_id=?")
        .bind(now_ms())
        .bind(id)
        .execute(pool)
        .await
        .change_context(AppError::Unknown)?;
    Ok(())
}
fn matches_path(path: &Path, wanted: &str) -> std::io::Result<bool> {
    let absolute = absolute(path)?;
    if absolute.to_string_lossy() == wanted {
        return Ok(true);
    }
    match std::fs::canonicalize(absolute) {
        Ok(p) => Ok(p.to_string_lossy() == wanted),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e),
    }
}
pub(crate) async fn protected(pool: &SqlitePool, wanted: &str) -> sqlx::Result<bool> {
    for entry in journal::read(pool).map_err(sqlx::Error::Io)? {
        let terminal:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM r2_segment_handovers WHERE session_id=? AND original_path=? AND state IN ('enqueued','ignored'))")
            .bind(entry.session_id).bind(entry.path.to_string_lossy().as_ref()).fetch_one(pool).await?;
        if !terminal
            && (matches_path(&entry.path, wanted).map_err(sqlx::Error::Io)?
                || matches_path(&entry.path.with_extension("xml"), wanted)
                    .map_err(sqlx::Error::Io)?)
        {
            return Ok(true);
        }
    }
    let rows:Vec<(String,Option<String>)>=sqlx::query_as("SELECT original_path,prepared_paths FROM r2_segment_handovers WHERE state NOT IN ('enqueued','ignored')").fetch_all(pool).await?;
    for (original, prepared) in rows {
        let mut raw = std::ffi::OsString::from(&original);
        raw.push(".unmasked");
        let mut paths = vec![PathBuf::from(original), PathBuf::from(raw)];
        if let Some(raw) = prepared {
            paths.extend(
                serde_json::from_str::<Vec<PathBuf>>(&raw)
                    .map_err(|e| sqlx::Error::Decode(Box::new(e)))?,
            );
        }
        for path in paths {
            if matches_path(&path, wanted).map_err(sqlx::Error::Io)?
                || matches_path(&path.with_extension("xml"), wanted).map_err(sqlx::Error::Io)?
            {
                return Ok(true);
            }
        }
    }
    let rows:Vec<(String,String)>=sqlx::query_as("SELECT g.path,i.working_dir FROM segments g JOIN r2_recording_intents i ON i.session_id=g.session_id LEFT JOIN r2_segment_handovers h ON h.segment_id=g.id WHERE g.state!='deleted' AND h.segment_id IS NULL").fetch_all(pool).await?;
    for (path, root) in rows {
        let path = if Path::new(&path).is_absolute() {
            PathBuf::from(path)
        } else {
            Path::new(&root).join(path)
        };
        if matches_path(&path, wanted).map_err(sqlx::Error::Io)?
            || matches_path(&path.with_extension("xml"), wanted).map_err(sqlx::Error::Io)?
        {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Only called during service startup, before recording starts. Execution can
/// be paused independently; an outstanding obligation never disappears.
pub(crate) async fn recover(pool: &SqlitePool) -> AppResult<()> {
    for entry in journal::read(pool).change_context(AppError::Unknown)? {
        insert_intent(pool, entry.session_id, &entry.snapshot).await?;
        let id = locate(pool, entry.session_id, &entry.path).await?;
        begin(pool, id, entry.session_id, &entry.path, entry.source_bytes).await?;
    }
    let rows:Vec<(i64,i64,String,Option<i64>,String)>=sqlx::query_as("SELECT g.id,g.session_id,g.path,g.bytes,i.working_dir FROM segments g JOIN r2_recording_intents i ON i.session_id=g.session_id LEFT JOIN r2_segment_handovers h ON h.segment_id=g.id WHERE g.state IN ('finished','pending_delete','missing') AND h.segment_id IS NULL")
        .fetch_all(pool).await.change_context(AppError::Unknown)?;
    for (id, session, path, bytes, root) in rows {
        let path = if Path::new(&path).is_absolute() {
            PathBuf::from(path)
        } else {
            Path::new(&root).join(path)
        };
        begin(pool, id, session, &path, bytes.unwrap_or(0).max(0) as u64).await?;
    }
    let rows:Vec<(i64,i64,String,i64,String,Option<String>)>=sqlx::query_as("SELECT segment_id,session_id,original_path,source_bytes,state,prepared_paths FROM r2_segment_handovers WHERE state IN ('preparing','waiting_batch','prepared') ORDER BY segment_id")
        .fetch_all(pool).await.change_context(AppError::Unknown)?;
    for (id, session, original, bytes, state, prepared) in rows {
        let Some(snapshot) = snapshot_for(pool, session).await? else {
            continue;
        };
        let result = if state == "prepared" {
            match prepared
                .map(|s| serde_json::from_str::<Vec<PathBuf>>(&s))
                .transpose()
                .change_context(AppError::Unknown)
            {
                Ok(Some(paths)) => {
                    enqueue_paths(pool, session, &[id], &snapshot.target, &paths).await
                }
                Ok(None) => Err(AppError::Custom("R2 处理完成记录缺少路径".into()).into()),
                Err(e) => Err(e),
            }
        } else {
            recover_input(
                pool,
                id,
                session,
                PathBuf::from(original),
                bytes as u64,
                &snapshot,
            )
            .await
        };
        if let Err(error) = result {
            let message = error.to_string();
            sqlx::query("UPDATE r2_segment_handovers SET state='blocked',last_error=?,updated_at=? WHERE segment_id=?").bind(&message).bind(now_ms()).bind(id).execute(pool).await.change_context(AppError::Unknown)?;
            tracing::error!(segment_id=id,error=%message,"R2 准备任务受阻，保留源文件，详情见 r2-upload --status");
        }
    }
    Ok(())
}
async fn recover_input(
    pool: &SqlitePool,
    id: i64,
    session: i64,
    original: PathBuf,
    original_bytes: u64,
    snapshot: &Snapshot,
) -> AppResult<()> {
    if snapshot.deferred
        || snapshot
            .steps
            .iter()
            .any(|s| !matches!(s, HookStep::Render { .. } | HookStep::Remux { .. }))
    {
        return Err(AppError::Custom(
            "自定义处理脚本中断，禁止自动重放脚本或上传原片；请确认处理完成的视频后手动补传".into(),
        )
        .into());
    }
    let row: Option<(String, Option<String>, i64, Option<i64>, Option<i64>)> = sqlx::query_as(
        "SELECT path,danmaku_path,start_ms,end_ms,recorded_at_ms FROM segments WHERE id=?",
    )
    .bind(id)
    .fetch_optional(pool)
    .await
    .change_context(AppError::Unknown)?;
    let (stored, danmaku, source) = if let Some((path, xml, start, end, origin)) = row {
        let full = absolute(Path::new(&path)).change_context(AppError::Unknown)?;
        let source = end
            .filter(|e| *e > start)
            .map(|end| processing::model::RenderSource {
                segment_id: id,
                source_session_id: session,
                path: full.clone(),
                danmaku_path: xml.as_ref().map(PathBuf::from),
                start_ms: start,
                end_ms: end,
                source_origin_ms: origin,
                trim_start_ms: 0,
                trim_end_ms: end - start,
            });
        (Some(path), xml.map(PathBuf::from), source)
    } else {
        (None, None, None)
    };
    let mut actual = stored
        .as_ref()
        .map(PathBuf::from)
        .unwrap_or_else(|| original.clone());
    if !actual.exists() {
        let mut name = actual.as_os_str().to_os_string();
        name.push(".unmasked");
        actual = PathBuf::from(name);
    }
    let mut source = source;
    if source.is_none()
        && snapshot
            .steps
            .iter()
            .any(|step| matches!(step, HookStep::Render { .. }))
    {
        let duration =
            processing::engine::probe(&actual, &tokio_util::sync::CancellationToken::new())
                .await
                .map_err(AppError::Custom)?
                .duration_ms
                .ok_or_else(|| AppError::Custom("R2 恢复无法读取视频时长".into()))?;
        source = Some(processing::model::RenderSource {
            segment_id: id,
            source_session_id: session,
            path: actual.clone(),
            danmaku_path: danmaku.clone(),
            start_ms: 0,
            end_ms: duration,
            source_origin_ms: None,
            trim_start_ms: 0,
            trim_end_ms: duration,
        });
    }
    tokio::fs::metadata(&actual)
        .await
        .change_context(AppError::Unknown)?;
    let already_published = absolute(&actual).change_context(AppError::Unknown)? != original
        && !processing::masking::is_unmasked(&actual);
    if processing::masking::is_unmasked(&actual) && !processing::requires_masking(&snapshot.steps) {
        return Err(AppError::Custom("未遮挡源文件缺少遮挡配置，禁止上传".into()).into());
    }
    let mut paths = vec![actual.clone()];
    if let Some(xml) = danmaku {
        paths.push(xml);
    }
    let mut replaced = Vec::new();
    if !already_published {
        processing::audio::repair_file_if_needed(&actual).await?;
        replaced =
            process_video_paths_with_source(&mut paths, &snapshot.steps, source.as_ref()).await?;
    }
    let safe = paths
        .first()
        .ok_or_else(|| AppError::Custom("R2 处理未返回视频".into()))?;
    if processing::masking::is_unmasked(safe) {
        return Err(AppError::Custom("R2 恢复未完成遮挡".into()).into());
    }
    if let Some(stored) = stored.as_ref() {
        if Path::new(stored) != safe {
            crate::server::common::upload::commit_processed_file(
                pool,
                session,
                Path::new(stored),
                safe,
                &replaced,
                paths.get(1).map(PathBuf::as_path),
            )
            .await?;
        }
    }
    let safe = vec![absolute(safe).change_context(AppError::Unknown)?];
    publish(pool, id, &safe, "prepared").await?;
    // Eligibility belongs to the pre-processing version; compressed output size
    // must never silently turn an eligible recording into an ignored task.
    if original_bytes < snapshot.minimum_bytes {
        ignore(pool, id).await?;
        return Ok(());
    }
    enqueue_paths(pool, session, &[id], &snapshot.target, &safe).await
}

#[cfg(test)]
#[path = "automatic_tests.rs"]
mod automatic_tests;
