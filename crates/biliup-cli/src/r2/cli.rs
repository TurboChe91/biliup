use super::{Target, lifecycle_try_lock as lifecycle_lock, new_task, now_ms, queue, worker};
use crate::server::errors::{AppError, AppResult};
use crate::server::infrastructure::connection_pool::ConnectionManager;
use crate::server::workbench::retention::MEDIA_LIFECYCLE;
use clap::Args;
use error_stack::ResultExt;
use std::path::PathBuf;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

/// 手动上传/补传与服务共用持久化任务数据库。
#[derive(Debug, Args)]
pub struct R2Args {
    /// 要上传的本地视频；默认入队后等待完成
    pub files: Vec<PathBuf>,
    #[arg(long)]
    pub endpoint: Option<String>,
    #[arg(long)]
    pub bucket: Option<String>,
    #[arg(long)]
    pub prefix: Option<String>,
    /// 必须与服务使用同一个数据库；Docker 中需持久化挂载 data/
    #[arg(long, default_value = "data/data.sqlite3")]
    pub database: PathBuf,
    /// 显示持久化队列（最近 200 项）及中断的处理准备任务
    #[arg(long,conflicts_with_all=["resume","retry","cancel","cancel_segment"])]
    pub status: bool,
    /// 自动执行所有待上传及已到重试时间的任务，等待队列处理完毕
    #[arg(long,conflicts_with_all=["retry","cancel","cancel_segment"])]
    pub resume: bool,
    /// 将受阻的任务重新排队
    #[arg(long,conflicts_with_all=["cancel","cancel_segment"])]
    pub retry: Option<String>,
    /// 取消任务；必须同时明确放弃该任务的本地文件保护
    #[arg(
        long,
        requires = "release_protection",
        conflicts_with = "cancel_segment"
    )]
    pub cancel: Option<String>,
    /// 放弃一个中断的处理准备任务（分段 ID）
    #[arg(long, requires = "release_protection", allow_negative_numbers = true)]
    pub cancel_segment: Option<i64>,
    #[arg(long)]
    pub release_protection: bool,
    /// 仅持久化入队，稍后由启用 R2 的服务或 --resume 执行
    #[arg(long)]
    pub enqueue_only: bool,
}

pub async fn run(args: R2Args) -> AppResult<()> {
    let pool = ConnectionManager::new_pool(
        args.database
            .to_str()
            .ok_or_else(|| AppError::Custom("数据库路径必须是 UTF-8".into()))?,
    )
    .await?;
    if args.status {
        for task in queue::list(&pool, 200)
            .await
            .change_context(AppError::Unknown)?
        {
            println!(
                "{}",
                serde_json::json!({"id":task.id,"state":task.state,"source":task.source_path,"bucket":task.bucket,"key":task.object_key,"attempts":task.attempts,"next_attempt_at":task.next_attempt_at,"last_error":task.last_error})
            );
        }
        let preparations:Vec<(i64,String,Option<String>)>=sqlx::query_as("SELECT segment_id,state,last_error FROM r2_segment_handovers WHERE state NOT IN ('enqueued','ignored') ORDER BY segment_id DESC LIMIT 200").fetch_all(&pool).await.change_context(AppError::Unknown)?;
        for (segment, state, error) in preparations {
            println!(
                "{}",
                serde_json::json!({"segment_id":segment,"preparation_state":state,"last_error":error})
            );
        }
        return Ok(());
    }
    if let Some(id) = args.cancel {
        let _guard = MEDIA_LIFECYCLE.write().await;
        let _disk = lifecycle_lock(&pool)
            .await
            .change_context(AppError::Unknown)?;
        if !queue::cancel(&pool, &id, now_ms())
            .await
            .change_context(AppError::Unknown)?
        {
            return Err(AppError::Custom(
                "无法取消：任务不存在、已完成或仍被其他 worker 持有，请等待租约到期".into(),
            )
            .into());
        }
        println!("已取消 {id}，已解除本地文件保护；未删除本地文件。");
        return Ok(());
    }
    if let Some(id) = args.cancel_segment {
        let _guard = MEDIA_LIFECYCLE.write().await;
        let _disk = lifecycle_lock(&pool)
            .await
            .change_context(AppError::Unknown)?;
        let changed=sqlx::query("UPDATE r2_segment_handovers SET state='ignored',updated_at=? WHERE segment_id=? AND state='blocked'").bind(now_ms()).bind(id).execute(&pool).await.change_context(AppError::Unknown)?.rows_affected();
        if changed != 1 {
            return Err(AppError::Custom("只能取消受阻的处理准备任务".into()).into());
        }
        println!("已放弃分段 {id} 的 R2 上传并解除保护。");
        return Ok(());
    }
    let mut ids = Vec::new();
    if let Some(id) = args.retry {
        if !queue::retry(&pool, &id, now_ms())
            .await
            .change_context(AppError::Unknown)?
        {
            return Err(AppError::Custom("只能重试受阻的 R2 任务".into()).into());
        }
        ids.push(id);
    }
    if !args.files.is_empty() {
        let endpoint = args
            .endpoint
            .or_else(|| std::env::var("R2_ENDPOINT").ok())
            .unwrap_or_default();
        let bucket = args
            .bucket
            .or_else(|| std::env::var("R2_BUCKET").ok())
            .unwrap_or_default();
        let prefix = args
            .prefix
            .or_else(|| std::env::var("R2_PREFIX").ok())
            .unwrap_or_default();
        let target = Target::new(&endpoint, &bucket, &prefix).map_err(AppError::Custom)?;
        for path in args.files {
            let _guard = MEDIA_LIFECYCLE.write().await;
            let _disk = lifecycle_lock(&pool)
                .await
                .change_context(AppError::Unknown)?;
            let task = queue::enqueue(
                &pool,
                &new_task(&target, &crate::cli::expand_path(path), None).await?,
                now_ms(),
            )
            .await
            .change_context(AppError::Unknown)?;
            println!("R2 task {}: {} / {}", task.id, task.bucket, task.object_key);
            ids.push(task.id);
        }
    }
    if ids.is_empty() && !args.resume {
        return Err(AppError::Custom(
            "请指定视频文件、--status、--resume 或 --retry TASK_ID".into(),
        )
        .into());
    }
    if args.enqueue_only {
        return Ok(());
    }
    // Recovery of native processing runs in the server, where it is serialized
    // before recording startup; a CLI never replays an active server's hooks.
    let stop = CancellationToken::new();
    let signal = stop.clone();
    let signal_task = tokio::spawn(async move {
        let _ = tokio::signal::ctrl_c().await;
        signal.cancel();
    });
    let result=async {
        loop {
            if stop.is_cancelled() {return Err(AppError::Custom("R2 上传已停止，任务保留；稍后执行 --resume 恢复".into()).into());}
            let remaining:i64=if args.resume {
                sqlx::query_scalar("SELECT COUNT(*) FROM r2_upload_tasks WHERE state IN ('pending','retry_wait','uploading')").fetch_one(&pool).await.change_context(AppError::Unknown)?
            } else {
                let mut remaining=0;
                for id in &ids {
                    if let Some(task)=queue::get(&pool,id).await.change_context(AppError::Unknown)? {
                        if task.state=="blocked" || task.state=="cancelled" {return Err(AppError::Custom(format!("R2 任务 {} 未完成：{}",id,task.last_error.as_deref().unwrap_or(&task.state))).into());}
                        if task.state!="succeeded" {remaining+=1;}
                    }
                }
                remaining
            };
            if remaining==0 {break;}
            let worked = if args.resume {
                worker::run_one(&pool, &stop).await
            } else {
                worker::run_one_ids(&pool, &stop, &ids).await
            }.change_context(AppError::Unknown)?;
            if !worked {
                tokio::select!{_=stop.cancelled()=>(),_=tokio::time::sleep(Duration::from_secs(1))=>()}
            }
        }
        if args.resume {
            let blocked:i64=sqlx::query_scalar("SELECT COUNT(*) FROM r2_upload_tasks WHERE state='blocked'").fetch_one(&pool).await.change_context(AppError::Unknown)?;
            if blocked>0 {return Err(AppError::Custom(format!("{blocked} 个 R2 任务受阻，详情见 --status；文件继续保留")).into());}
        }
        Ok(())
    }.await;
    signal_task.abort();
    result
}
