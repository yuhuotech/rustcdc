use crate::crypto::CryptoService;
use crate::db::{iso_after_secs, iso_before_secs, now_iso, DbRow, MetaDb};
use crate::domain::cron_sched::{
    compute_next_run_at, shanghai_biz_date_for, shanghai_today_biz_date,
};
use crate::error::{ApiError, ApiResult};
use crate::services::alerting::{emit_alert, AlertEmitInput};
use crate::services::catalog::load_data_source_spec;
use chrono::Utc;
use rustcdc_protocol::{
    CheckpointState, OfflineTaskConfig, RealtimeTaskConfig, SyncMode, TaskRuntimeSpec,
    WorkerBootstrapPayload,
};
use serde_json::{json, Value};
use tokio::sync::watch;

pub const TASK_LEASE_TTL_SECS: i64 = 75;
pub const NODE_HEARTBEAT_TIMEOUT_SECS: i64 = 45;
pub const NODE_FAILOVER_TIMEOUT_SECS: i64 = 90;
pub const TASK_LOCK_TTL_SECS: i64 = 1800;

pub const ACTIVE_REALTIME_STATUSES: &[&str] = &[
    "starting",
    "running_snapshot",
    "running_incremental",
    "running",
];

pub fn is_active_realtime_status(s: &str) -> bool {
    ACTIVE_REALTIME_STATUSES.contains(&s)
}

pub fn is_node_reachable_row(status: &str, last_heartbeat_at: Option<&str>) -> bool {
    if matches!(status, "disabled" | "offline") {
        return false;
    }
    let Some(hb) = last_heartbeat_at else {
        return false;
    };
    hb >= iso_before_secs(NODE_HEARTBEAT_TIMEOUT_SECS).as_str()
}

const NON_RETRYABLE_REALTIME_ERROR_MARKERS: &[&str] = &[
    "FATAL_POLICY_ERROR",
    "exceeded max_restart_attempts",
    "ERROR 42000 (1227)",
    "ERROR 42000 (1044)",
    "ERROR 42000 (1142)",
    "ERROR 28000 (1045)",
    "log_bin may be OFF",
];

/// Returns true for deterministic policy/privilege/exhausted-retry errors that must not auto-restart.
pub fn is_non_retryable_realtime_error(err_txt: Option<&str>) -> bool {
    let Some(txt) = err_txt else {
        return false;
    };
    NON_RETRYABLE_REALTIME_ERROR_MARKERS
        .iter()
        .any(|marker| txt.contains(marker))
}

/// Returns true when a failed realtime run is still within Manager's short in-place crash restart window.
pub fn is_realtime_in_crash_restart_window(task: &DbRow, run: &DbRow) -> bool {
    if task.get_str("sync_mode").unwrap_or_default() != "realtime" {
        return false;
    }
    let task_status = task.get_str("status").unwrap_or_default();
    let run_status = run.get_str("status").unwrap_or_default();
    if task_status != "failed" && run_status != "failed" {
        return false;
    }
    let task_node = task.get_opt_i64("assigned_node_id").ok().flatten();
    let run_node = run.get_opt_i64("node_id").ok().flatten();
    if run_node.is_none() || run_node != task_node {
        return false;
    }
    if run.get_i64("fencing_token").unwrap_or(0) != task.get_i64("fencing_token").unwrap_or(0) {
        return false;
    }
    let Some(fin_str) = run.get_opt_str("finished_at").ok().flatten() else {
        return false;
    };
    let Ok(fin_dt) = chrono::DateTime::parse_from_rfc3339(&fin_str) else {
        return false;
    };
    if (Utc::now() - fin_dt.with_timezone(&Utc)).num_seconds() > 120 {
        return false;
    }
    let err_txt = run
        .get_opt_str("error_summary")
        .ok()
        .flatten()
        .or_else(|| task.get_opt_str("last_error").ok().flatten());
    if is_non_retryable_realtime_error(err_txt.as_deref()) {
        return false;
    }
    let cfg_val = run
        .get_opt_str("config_snapshot_json")
        .ok()
        .flatten()
        .and_then(|s| serde_json::from_str::<Value>(&s).ok())
        .or_else(|| {
            task.get_opt_str("published_config_json")
                .ok()
                .flatten()
                .and_then(|s| serde_json::from_str::<Value>(&s).ok())
        })
        .unwrap_or_else(|| task.get_json("config_json"));
    let max_restarts = cfg_val
        .get("runtime")
        .and_then(|rt| rt.get("max_restart_attempts"))
        .and_then(|v| v.as_i64())
        .unwrap_or(-1);
    let restart_count = run.get_i64("restart_count").unwrap_or(0);
    if max_restarts >= 0 && restart_count >= max_restarts {
        return false;
    }
    true
}

/// Checks whether an offline task config is a non-idempotent append write (forbids blind auto-retry after partial write).
pub fn is_non_idempotent_append_offline(cfg: &Value) -> bool {
    let target = cfg.get("target").unwrap_or(&Value::Null);
    let write_mode = target
        .get("write_mode")
        .and_then(|v| v.as_str())
        .unwrap_or("append");
    if write_mode != "append" {
        return false;
    }
    if target
        .get("truncate_before_write")
        .and_then(|v| v.as_bool())
        .unwrap_or(false)
    {
        return false;
    }
    if let Some(pre) = target.get("pre_sql").and_then(|v| v.as_str()) {
        let upper = pre.to_ascii_uppercase();
        if upper.contains("DELETE FROM") || upper.contains("TRUNCATE") {
            return false;
        }
    }
    true
}

/// Selects the healthiest online node with spare slots in the given resource group
/// (or any public / project-owned group accessible to `project_id` if `resource_group_id` is None).
pub async fn select_best_node(
    db: &MetaDb,
    project_id: Option<i64>,
    resource_group_id: Option<i64>,
    exclude_node_id: Option<i64>,
) -> ApiResult<Option<i64>> {
    let cutoff = iso_before_secs(NODE_HEARTBEAT_TIMEOUT_SECS);
    let rows = match (resource_group_id, project_id) {
        (Some(rg_id), Some(pid)) => {
            db.fetch_all(
                "SELECT n.id, n.max_slots, n.used_slots, n.cpu_usage \
                 FROM agent_nodes n \
                 JOIN resource_groups rg ON rg.id = n.resource_group_id \
                 WHERE n.resource_group_id = ? \
                   AND (rg.project_id IS NULL OR rg.project_id = ?) \
                   AND n.status = 'online' AND n.last_heartbeat_at >= ? \
                 ORDER BY n.used_slots ASC, n.cpu_usage ASC, n.id ASC",
                vec![rg_id.into(), pid.into(), cutoff.into()],
            )
            .await?
        }
        (Some(rg_id), None) => {
            db.fetch_all(
                "SELECT n.id, n.max_slots, n.used_slots, n.cpu_usage \
                 FROM agent_nodes n \
                 JOIN resource_groups rg ON rg.id = n.resource_group_id \
                 WHERE n.resource_group_id = ? \
                   AND rg.project_id IS NULL \
                   AND n.status = 'online' AND n.last_heartbeat_at >= ? \
                 ORDER BY n.used_slots ASC, n.cpu_usage ASC, n.id ASC",
                vec![rg_id.into(), cutoff.into()],
            )
            .await?
        }
        (None, Some(pid)) => {
            db.fetch_all(
                "SELECT n.id, n.max_slots, n.used_slots, n.cpu_usage \
                 FROM agent_nodes n \
                 JOIN resource_groups rg ON rg.id = n.resource_group_id \
                 WHERE (rg.project_id IS NULL OR rg.project_id = ?) \
                   AND n.status = 'online' AND n.last_heartbeat_at >= ? \
                 ORDER BY n.used_slots ASC, n.cpu_usage ASC, n.id ASC",
                vec![pid.into(), cutoff.into()],
            )
            .await?
        }
        (None, None) => {
            db.fetch_all(
                "SELECT n.id, n.max_slots, n.used_slots, n.cpu_usage \
                 FROM agent_nodes n \
                 JOIN resource_groups rg ON rg.id = n.resource_group_id \
                 WHERE rg.project_id IS NULL \
                   AND n.status = 'online' AND n.last_heartbeat_at >= ? \
                 ORDER BY n.used_slots ASC, n.cpu_usage ASC, n.id ASC",
                vec![cutoff.into()],
            )
            .await?
        }
    };

    for row in rows {
        let nid = row.get_i64("id")?;
        if exclude_node_id == Some(nid) {
            continue;
        }
        let max_slots = row.get_i64("max_slots")?;
        let used_slots = row.get_i64("used_slots")?;
        if used_slots < max_slots {
            return Ok(Some(nid));
        }
    }
    Ok(None)
}

pub async fn enqueue_command(
    db: &MetaDb,
    node_id: i64,
    task_id: Option<i64>,
    run_id: Option<i64>,
    command_type: &str,
    payload: Value,
    created_by: Option<i64>,
) -> ApiResult<i64> {
    let now = now_iso();
    let id = db
        .insert_returning_id(
            "INSERT INTO agent_commands (node_id, task_id, run_id, command_type, payload_json, status, delivery_attempts, created_by, created_at, updated_at) \
             VALUES (?, ?, ?, ?, ?, 'pending', 0, ?, ?, ?)",
            vec![
                node_id.into(),
                task_id.into(),
                run_id.into(),
                command_type.into(),
                serde_json::to_string(&payload).unwrap_or_else(|_| "{}".into()).into(),
                created_by.into(),
                now.clone().into(),
                now.into(),
            ],
        )
        .await?;
    Ok(id)
}

pub async fn close_open_realtime_runs(
    db: &MetaDb,
    task_id: i64,
    final_status: &str,
    reason: &str,
) -> ApiResult<()> {
    let now = now_iso();
    db.execute(
        "UPDATE sync_runs SET status = ?, error_summary = COALESCE(error_summary, ?), finished_at = ?, updated_at = ? \
         WHERE task_id = ? AND status IN ('pending', 'starting', 'running', 'running_snapshot', 'running_incremental')",
        vec![
            final_status.into(),
            reason.into(),
            now.clone().into(),
            now.into(),
            task_id.into(),
        ],
    )
    .await?;
    Ok(())
}

/// Starts or resumes a realtime task: increments fencing_token, selects best node, creates run, enqueues start/resume cmd.
pub async fn start_realtime_task(
    db: &MetaDb,
    task_id: i64,
    command_type: &str, // "start" | "resume" | "restart"
    run_type: &str,
    actor_id: Option<i64>,
    exclude_node_id: Option<i64>,
) -> ApiResult<(i64, i64)> {
    let row = db
        .fetch_optional("SELECT * FROM sync_tasks WHERE id = ?", vec![task_id.into()])
        .await?
        .ok_or_else(|| ApiError::not_found(format!("任务 #{} 不存在", task_id)))?;

    if row.get_str("sync_mode")? != "realtime" {
        return Err(ApiError::bad_request("仅实时同步任务支持启停/恢复操作"));
    }
    if !row.get_bool("is_submitted")? {
        return Err(ApiError::bad_request("请先提交发布任务版本后再启动"));
    }
    let task_project_id = row.get_i64("project_id")?;
    let rg_id = row.get_opt_i64("resource_group_id")?;
    let node_id = select_best_node(db, Some(task_project_id), rg_id, exclude_node_id)
        .await?
        .ok_or_else(|| {
            ApiError::conflict("所属资源组内暂无可用在线执行节点或槽位已满，请检查集群节点状态")
        })?;

    let prev_token = row.get_i64("fencing_token")?;
    let prev_node_id = row.get_opt_i64("assigned_node_id")?;
    let prev_status = row.get_str("status")?;
    let new_token = prev_token + 1;
    let pub_ver = row
        .get_opt_i64("published_version")?
        .unwrap_or(row.get_i64("current_version")?);
    let pub_cfg = row
        .get_opt_str("published_config_json")?
        .unwrap_or(row.get_str("config_json")?);
    let now = now_iso();
    let lease_exp = iso_after_secs(TASK_LEASE_TTL_SECS);

    // Atomically claim the next fencing_token before inserting sync_runs or dispatching commands.
    let claimed = db
        .execute(
            "UPDATE sync_tasks \
             SET status = 'starting', fencing_token = fencing_token + 1, assigned_node_id = ?, lease_expires_at = ?, last_run_at = ?, last_error = NULL, updated_at = ? \
             WHERE id = ? AND fencing_token = ?",
            vec![
                Some(node_id).into(),
                Some(lease_exp).into(),
                Some(now.clone()).into(),
                now.clone().into(),
                task_id.into(),
                prev_token.into(),
            ],
        )
        .await?;
    if claimed != 1 {
        return Err(ApiError::conflict(
            "任务状态已被其他并发操作更新，请刷新后重试",
        ));
    }

    // If migrating an active/recovering task off another node, instruct the old node to stop its old worker.
    if let Some(old_nid) = prev_node_id {
        if old_nid != node_id
            && (is_active_realtime_status(&prev_status)
                || matches!(prev_status.as_str(), "pausing" | "failed" | "recovering"))
        {
            let _ = enqueue_command(
                db,
                old_nid,
                Some(task_id),
                None,
                "stop",
                json!({ "fencing_token": prev_token }),
                actor_id,
            )
            .await;
        }
    }

    close_open_realtime_runs(db, task_id, "stopped", "新会话启动替换").await?;

    let run_id = db
        .insert_returning_id(
            "INSERT INTO sync_runs (task_id, node_id, run_type, task_version, config_snapshot_json, fencing_token, status, started_at, created_at, updated_at) \
             VALUES (?, ?, ?, ?, ?, ?, 'starting', ?, ?, ?)",
            vec![
                task_id.into(),
                Some(node_id).into(),
                run_type.into(),
                Some(pub_ver).into(),
                Some(pub_cfg).into(),
                new_token.into(),
                now.clone().into(),
                now.clone().into(),
                now.into(),
            ],
        )
        .await?;

    let cmd_id = enqueue_command(
        db,
        node_id,
        Some(task_id),
        Some(run_id),
        command_type,
        json!({ "fencing_token": new_token, "run_id": run_id }),
        actor_id,
    )
    .await?;

    Ok((run_id, cmd_id))
}

/// Triggers an offline sync run (manual, scheduled, backfill, or retry).
#[allow(clippy::too_many_arguments)]
pub async fn trigger_offline_run(
    db: &MetaDb,
    task_id: i64,
    run_type: &str,
    biz_date: &str,
    scheduled_for: Option<String>,
    retry_count: i64,
    override_config_snapshot: Option<String>,
    actor_id: Option<i64>,
) -> ApiResult<(i64, Option<i64>)> {
    trigger_offline_run_on_node(
        db,
        task_id,
        run_type,
        biz_date,
        scheduled_for,
        retry_count,
        override_config_snapshot,
        actor_id,
        None,
    )
    .await
}

/// Triggers an offline sync run on a specific node (or auto-selects the healthiest node when `pinned_node_id` is None).
#[allow(clippy::too_many_arguments)]
pub async fn trigger_offline_run_on_node(
    db: &MetaDb,
    task_id: i64,
    run_type: &str,
    biz_date: &str,
    scheduled_for: Option<String>,
    retry_count: i64,
    override_config_snapshot: Option<String>,
    actor_id: Option<i64>,
    pinned_node_id: Option<i64>,
) -> ApiResult<(i64, Option<i64>)> {
    let row = db
        .fetch_optional("SELECT * FROM sync_tasks WHERE id = ?", vec![task_id.into()])
        .await?
        .ok_or_else(|| ApiError::not_found(format!("任务 #{} 不存在", task_id)))?;

    if row.get_str("sync_mode")? != "offline" {
        return Err(ApiError::bad_request("仅离线同步任务支持触发离线实例"));
    }
    if !row.get_bool("is_submitted")? && run_type != "manual" {
        return Err(ApiError::bad_request("任务尚未提交发布"));
    }

    let task_project_id = row.get_i64("project_id")?;
    let rg_id = row.get_opt_i64("resource_group_id")?;
    let node_id = match pinned_node_id {
        Some(nid) => nid,
        None => select_best_node(db, Some(task_project_id), rg_id, None)
            .await?
            .ok_or_else(|| ApiError::conflict("所属资源组内暂无可用在线执行节点或槽位已满"))?,
    };

    let prev_token = row.get_i64("fencing_token")?;
    let new_token = prev_token + 1;
    let pub_ver = row
        .get_opt_i64("published_version")?
        .unwrap_or(row.get_i64("current_version")?);
    let snapshot = override_config_snapshot.unwrap_or_else(|| {
        row.get_opt_str("published_config_json")
            .ok()
            .flatten()
            .unwrap_or_else(|| row.get_str("config_json").unwrap_or_else(|_| "{}".into()))
    });
    let now = now_iso();

    let claimed = db
        .execute(
            "UPDATE sync_tasks SET fencing_token = fencing_token + 1, last_run_at = ?, updated_at = ? WHERE id = ? AND fencing_token = ?",
            vec![
                Some(now.clone()).into(),
                now.clone().into(),
                task_id.into(),
                prev_token.into(),
            ],
        )
        .await?;
    if claimed != 1 {
        return Err(ApiError::conflict("任务正在并发触发中，请稍后重试"));
    }

    let run_id = db
        .insert_returning_id(
            "INSERT INTO sync_runs (task_id, node_id, run_type, biz_date, scheduled_for, task_version, config_snapshot_json, fencing_token, status, retry_count, created_at, updated_at) \
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'starting', ?, ?, ?)",
            vec![
                task_id.into(),
                Some(node_id).into(),
                run_type.into(),
                Some(biz_date.to_string()).into(),
                scheduled_for.into(),
                Some(pub_ver).into(),
                Some(snapshot).into(),
                new_token.into(),
                retry_count.into(),
                now.clone().into(),
                now.into(),
            ],
        )
        .await?;

    let cmd_id = enqueue_command(
        db,
        node_id,
        Some(task_id),
        Some(run_id),
        "run_offline",
        json!({ "fencing_token": new_token, "run_id": run_id, "biz_date": biz_date }),
        actor_id,
    )
    .await?;

    Ok((run_id, Some(cmd_id)))
}

/// Inserts a queued (`pending`) offline run (e.g. paced backfill) to be dispatched by the orchestrator.
pub async fn enqueue_pending_offline_run(
    db: &MetaDb,
    task: &DbRow,
    run_type: &str,
    biz_date: &str,
    scheduled_for: Option<String>,
) -> ApiResult<i64> {
    let task_id = task.get_i64("id")?;
    let pub_ver = task
        .get_opt_i64("published_version")?
        .unwrap_or(task.get_i64("current_version")?);
    let snapshot = task
        .get_opt_str("published_config_json")
        .ok()
        .flatten()
        .unwrap_or_else(|| task.get_str("config_json").unwrap_or_else(|_| "{}".into()));
    let now = now_iso();
    let run_id = db
        .insert_returning_id(
            "INSERT INTO sync_runs (task_id, node_id, run_type, biz_date, scheduled_for, task_version, config_snapshot_json, fencing_token, status, retry_count, created_at, updated_at) \
             VALUES (?, NULL, ?, ?, ?, ?, ?, 0, 'pending', 0, ?, ?)",
            vec![
                task_id.into(),
                run_type.into(),
                Some(biz_date.to_string()).into(),
                scheduled_for.into(),
                Some(pub_ver).into(),
                Some(snapshot).into(),
                now.clone().into(),
                now.into(),
            ],
        )
        .await?;
    Ok(run_id)
}

/// Builds a strongly-typed `WorkerBootstrapPayload` for `rustcdc-agent` to pipe over stdin into an isolated Worker.
#[allow(clippy::too_many_arguments)]
pub async fn build_worker_bootstrap_payload(
    db: &MetaDb,
    crypto: &CryptoService,
    api_base_url: &str,
    node_id: i64,
    node_key: &str,
    node_secret: &str,
    wal_dir: &str,
    task_id: i64,
    run_id: Option<i64>,
) -> ApiResult<WorkerBootstrapPayload> {
    let task = db
        .fetch_optional("SELECT * FROM sync_tasks WHERE id = ?", vec![task_id.into()])
        .await?
        .ok_or_else(|| ApiError::not_found("任务不存在"))?;

    let sync_mode_str = task.get_str("sync_mode")?;
    let sync_mode = if sync_mode_str == "realtime" {
        SyncMode::Realtime
    } else {
        SyncMode::Offline
    };

    let run_opt = match run_id {
        Some(rid) if rid > 0 => {
            let run = db
                .fetch_optional(
                    "SELECT * FROM sync_runs WHERE id = ? AND task_id = ?",
                    vec![rid.into(), task_id.into()],
                )
                .await?
                .ok_or_else(|| ApiError::not_found("运行实例不存在"))?;
            if run.get_opt_i64("node_id")? != Some(node_id) {
                return Err(ApiError::forbidden("Run is not assigned to this node"));
            }
            let task_status = task.get_str("status")?;
            let run_status = run.get_str("status")?;
            if sync_mode == SyncMode::Offline {
                if !matches!(run_status.as_str(), "pending" | "starting" | "running") {
                    return Err(ApiError::conflict(format!(
                        "Offline run #{} is not runnable ({})",
                        rid, run_status
                    )));
                }
            } else {
                if matches!(
                    task_status.as_str(),
                    "draft" | "stopped" | "paused" | "pausing" | "recovering"
                ) || matches!(
                    run_status.as_str(),
                    "stopped" | "paused" | "success" | "retried"
                ) {
                    return Err(ApiError::conflict(format!(
                        "Realtime task #{} / run #{} is not runnable (task={}, run={})",
                        task_id, rid, task_status, run_status
                    )));
                }
                if task.get_i64("fencing_token")? != run.get_i64("fencing_token")? {
                    return Err(ApiError::conflict(format!(
                        "Realtime task #{} / run #{} fencing_token mismatch",
                        task_id, rid
                    )));
                }
                if (task_status == "failed" || run_status == "failed")
                    && !is_realtime_in_crash_restart_window(&task, &run)
                {
                    return Err(ApiError::conflict(format!(
                        "Realtime task #{} / run #{} is failed and not eligible for bootstrap",
                        task_id, rid
                    )));
                }
            }
            Some(run)
        }
        _ => {
            // Without an active run_id (e.g. reconcile), node must either own the task or hold an active reconcile command.
            let owns_task = task.get_opt_i64("assigned_node_id")? == Some(node_id);
            if !owns_task {
                let has_reconcile_cmd = db
                    .fetch_optional(
                        "SELECT id FROM agent_commands \
                         WHERE node_id = ? AND task_id = ? AND command_type = 'reconcile' \
                           AND status IN ('pending', 'dispatched', 'acked') LIMIT 1",
                        vec![node_id.into(), task_id.into()],
                    )
                    .await?
                    .is_some();
                if !has_reconcile_cmd {
                    return Err(ApiError::forbidden("Task is not assigned to this node"));
                }
            }
            None
        }
    };

    let fencing_token = run_opt
        .as_ref()
        .and_then(|r| r.get_i64("fencing_token").ok())
        .unwrap_or(task.get_i64("fencing_token")?);

    let cfg_str = run_opt
        .as_ref()
        .and_then(|r| r.get_opt_str("config_snapshot_json").ok().flatten())
        .or_else(|| task.get_opt_str("published_config_json").ok().flatten())
        .unwrap_or_else(|| task.get_str("config_json").unwrap_or_else(|_| "{}".into()));

    let task_project_id = task.get_i64("project_id")?;
    let cfg_val_raw: Option<Value> = serde_json::from_str(&cfg_str).ok();
    let cfg_src_ds_id = cfg_val_raw
        .as_ref()
        .and_then(|v| v.get("source"))
        .and_then(|s| s.get("data_source_id"))
        .and_then(|v| v.as_i64())
        .filter(|&id| id > 0);
    let cfg_tgt_ds_id = cfg_val_raw
        .as_ref()
        .and_then(|v| v.get("target"))
        .and_then(|t| t.get("data_source_id"))
        .and_then(|v| v.as_i64())
        .filter(|&id| id > 0);
    let src_ds_id = cfg_src_ds_id
        .or(task.get_opt_i64("published_source_ds_id")?)
        .unwrap_or(task.get_i64("source_ds_id")?);
    let tgt_ds_id = cfg_tgt_ds_id
        .or(task.get_opt_i64("published_target_ds_id")?)
        .unwrap_or(task.get_i64("target_ds_id")?);

    let (source_ds, _) =
        load_data_source_spec(db, crypto, src_ds_id, Some(task_project_id)).await?;
    let (target_ds, _) =
        load_data_source_spec(db, crypto, tgt_ds_id, Some(task_project_id)).await?;

    let mut extra_source_ds = Vec::new();
    let spec = match sync_mode {
        SyncMode::Realtime => {
            let rt_cfg: RealtimeTaskConfig = serde_json::from_str(&cfg_str).map_err(|e| {
                ApiError::unprocessable(format!("实时任务配置解析失败: {}", e))
            })?;
            for extra_id in &rt_cfg.source.extra_data_source_ids {
                let (eds, _) =
                    load_data_source_spec(db, crypto, *extra_id, Some(task_project_id)).await?;
                extra_source_ds.push(eds);
            }
            let cp_row = db
                .fetch_optional(
                    "SELECT checkpoint_json FROM sync_checkpoints WHERE task_id = ?",
                    vec![task_id.into()],
                )
                .await?;
            let initial_checkpoint: Option<CheckpointState> = match cp_row
                .and_then(|r| r.get_opt_str("checkpoint_json").ok().flatten())
                .filter(|s| !s.trim().is_empty())
            {
                Some(raw_cp) => {
                    let parsed = serde_json::from_str::<CheckpointState>(&raw_cp).map_err(|e| {
                        tracing::error!(
                            "Corrupted sync_checkpoints JSON for task #{}: {}",
                            task_id,
                            e
                        );
                        ApiError::internal(format!(
                            "任务 #{} 持久化断点 JSON 损坏，已拒绝启动以防止全量重灌或丢数: {}",
                            task_id, e
                        ))
                    })?;
                    Some(parsed)
                }
                None => None,
            };
            TaskRuntimeSpec::Realtime {
                config: rt_cfg,
                initial_checkpoint,
            }
        }
        SyncMode::Offline => {
            let off_cfg: OfflineTaskConfig = serde_json::from_str(&cfg_str).map_err(|e| {
                ApiError::unprocessable(format!("离线任务配置解析失败: {}", e))
            })?;
            let biz_date = run_opt
                .as_ref()
                .and_then(|r| r.get_opt_str("biz_date").ok().flatten())
                .unwrap_or_else(shanghai_today_biz_date);
            let scheduled_for = run_opt
                .as_ref()
                .and_then(|r| r.get_opt_str("scheduled_for").ok().flatten());
            TaskRuntimeSpec::Offline {
                config: off_cfg,
                biz_date,
                scheduled_for,
            }
        }
    };

    Ok(WorkerBootstrapPayload {
        api_base_url: api_base_url.to_string(),
        node_key: node_key.to_string(),
        node_secret: node_secret.to_string(),
        task_id,
        task_name: task.get_str("name")?,
        run_id: run_id.unwrap_or(0),
        fencing_token,
        lease_ttl_secs: TASK_LEASE_TTL_SECS as u64,
        sync_mode,
        wal_dir: wal_dir.to_string(),
        source_ds,
        extra_source_ds,
        target_ds,
        spec,
    })
}

/// Background Leader-elected orchestrator loop: failover, draining migration, offline cron, retries, cleanup.
pub async fn run_orchestrator_loop(
    db: MetaDb,
    crypto: CryptoService,
    instance_id: String,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    tracing::info!("Orchestrator background loop started (instance={})", instance_id);
    let mut tick_count: u64 = 0;

    loop {
        if *shutdown_rx.borrow() {
            tracing::info!("Orchestrator loop exiting cleanly.");
            return;
        }
        tick_count += 1;

        match db
            .try_acquire_leader_lease("rustcdc_orchestrator", &instance_id, 25)
            .await
        {
            Ok(true) => {
                if let Err(e) = orchestrator_tick(&db, &crypto, tick_count).await {
                    tracing::error!("Orchestrator tick error: {}", e);
                }
            }
            Ok(false) => {
                // Standby server instance; skip leader-only ticks
            }
            Err(e) => {
                tracing::warn!("Orchestrator leader lease check failed: {}", e);
            }
        }

        tokio::select! {
            _ = tokio::time::sleep(std::time::Duration::from_secs(5)) => {}
            _ = shutdown_rx.changed() => {}
        }
    }
}

/// Reconciles task / run / reconcile-job states when an agent command fails or expires,
/// preventing tasks/runs/jobs from staying stuck in `starting`, `pausing`, or `running`.
pub async fn cleanup_failed_command_side_effects(
    db: &MetaDb,
    cmd_type: &str,
    task_id: Option<i64>,
    run_id: Option<i64>,
    payload: &Value,
    reason: &str,
    now: &str,
) {
    match cmd_type {
        "run_offline" => {
            if let Some(rid) = run_id.filter(|&r| r > 0) {
                let _ = db
                    .execute(
                        "UPDATE sync_runs SET status = 'failed', error_summary = COALESCE(error_summary, ?), finished_at = ?, updated_at = ? \
                         WHERE id = ? AND status IN ('pending', 'starting')",
                        vec![reason.into(), now.into(), now.into(), rid.into()],
                    )
                    .await;
            }
        }
        "start" | "resume" | "restart" => {
            if let Some(tid) = task_id {
                let _ = db
                    .execute(
                        "UPDATE sync_tasks SET status = 'failed', last_error = ?, updated_at = ? \
                         WHERE id = ? AND status = 'starting'",
                        vec![reason.into(), now.into(), tid.into()],
                    )
                    .await;
            }
            if let Some(rid) = run_id.filter(|&r| r > 0) {
                let _ = db
                    .execute(
                        "UPDATE sync_runs SET status = 'failed', error_summary = COALESCE(error_summary, ?), finished_at = ?, updated_at = ? \
                         WHERE id = ? AND status IN ('pending', 'starting')",
                        vec![reason.into(), now.into(), now.into(), rid.into()],
                    )
                    .await;
            }
        }
        "pause" => {
            if let Some(tid) = task_id {
                let is_drain =
                    payload.get("reason").and_then(|v| v.as_str()) == Some("node_drain");
                let next_st = if is_drain { "recovering" } else { "paused" };
                if let Ok(updated) = db
                    .execute(
                        "UPDATE sync_tasks SET status = ?, lease_expires_at = NULL, last_error = ?, updated_at = ? \
                         WHERE id = ? AND status = 'pausing'",
                        vec![next_st.into(), reason.into(), now.into(), tid.into()],
                    )
                    .await
                {
                    if updated == 1 {
                        let _ = close_open_realtime_runs(db, tid, "paused", reason).await;
                    }
                }
            }
        }
        "reconcile" => {
            if let Some(jid) = payload.get("reconcile_job_id").and_then(|v| v.as_i64()) {
                let _ = db
                    .execute(
                        "UPDATE sync_reconcile_jobs SET status = 'failed', finished_at = ? \
                         WHERE id = ? AND status = 'running'",
                        vec![now.into(), jid.into()],
                    )
                    .await;
            }
        }
        _ => {}
    }
}

pub async fn orchestrator_tick(db: &MetaDb, crypto: &CryptoService, tick_count: u64) -> anyhow::Result<()> {
    let now = now_iso();

    // 1. Mark stale online/draining/expired-restarting nodes offline and failover their realtime tasks
    let failover_cutoff = iso_before_secs(NODE_FAILOVER_TIMEOUT_SECS);
    let stale_nodes = db
        .fetch_all(
            "SELECT n.id, n.name, n.host_ip, n.hostname, n.status, rg.project_id AS rg_project_id \
             FROM agent_nodes n \
             LEFT JOIN resource_groups rg ON rg.id = n.resource_group_id \
             WHERE (n.status IN ('online', 'draining') AND (n.last_heartbeat_at IS NULL OR n.last_heartbeat_at < ?)) \
                OR (n.status = 'restarting' AND (n.maintenance_until IS NULL OR n.maintenance_until < ?))",
            vec![failover_cutoff.into(), now.clone().into()],
        )
        .await?;

    for n in stale_nodes {
        let nid = n.get_i64("id")?;
        let nname = n.get_str("name")?;
        let rg_project_id = n.get_opt_i64("rg_project_id").ok().flatten();
        db.execute(
            "UPDATE agent_nodes SET status = 'offline', used_slots = 0, maintenance_until = NULL, updated_at = ? WHERE id = ?",
            vec![now.clone().into(), nid.into()],
        )
        .await?;

        // Collect orphaned active realtime tasks (including `starting`) BEFORE cleaning dead commands
        // so start/resume/restart command cleanup never flips a failover-eligible `starting` task to `failed`.
        let orphaned = db
            .fetch_all(
                "SELECT id, project_id, name, resource_group_id FROM sync_tasks \
                 WHERE sync_mode = 'realtime' AND assigned_node_id = ? \
                   AND status IN ('starting', 'running', 'running_snapshot', 'running_incremental')",
                vec![nid.into()],
            )
            .await?;
        let orphaned_ids: std::collections::HashSet<i64> = orphaned
            .iter()
            .filter_map(|t| t.get_i64("id").ok())
            .collect();

        // Fail stale pending/dispatched commands on dead node and reconcile linked runs/jobs/tasks
        let dead_cmds = db
            .fetch_all(
                "SELECT id, task_id, run_id, command_type, payload_json FROM agent_commands \
                 WHERE node_id = ? AND status IN ('pending', 'dispatched', 'acked')",
                vec![nid.into()],
            )
            .await
            .unwrap_or_default();
        db.execute(
            "UPDATE agent_commands SET status = 'failed', message = '节点心跳超时失联，指令作废', updated_at = ? \
             WHERE node_id = ? AND status IN ('pending', 'dispatched', 'acked')",
            vec![now.clone().into(), nid.into()],
        )
        .await?;
        for cmd in dead_cmds {
            let ctype = cmd.get_str("command_type").unwrap_or_default();
            let ctid = cmd.get_opt_i64("task_id").ok().flatten();
            let crid = cmd.get_opt_i64("run_id").ok().flatten();
            let cpayload = cmd.get_json("payload_json");
            if matches!(ctype.as_str(), "start" | "resume" | "restart")
                && ctid.is_some_and(|tid| orphaned_ids.contains(&tid))
            {
                // Close the orphaned run attempt, but preserve the task for immediate failover below.
                if let Some(rid) = crid {
                    let _ = db
                        .execute(
                            "UPDATE sync_runs SET status = 'failed', error_summary = '节点心跳超时失联，触发故障漂移', finished_at = ?, updated_at = ? \
                             WHERE id = ? AND status IN ('pending', 'starting', 'running')",
                            vec![now.clone().into(), now.clone().into(), rid.into()],
                        )
                        .await;
                }
                continue;
            }
            cleanup_failed_command_side_effects(
                db,
                &ctype,
                ctid,
                crid,
                &cpayload,
                "节点心跳超时失联，指令作废",
                &now,
            )
            .await;
        }

        // Unblock any realtime tasks stuck in 'pausing' on the dead node
        let stuck_pausing = db
            .fetch_all(
                "SELECT id FROM sync_tasks WHERE sync_mode = 'realtime' AND assigned_node_id = ? AND status = 'pausing'",
                vec![nid.into()],
            )
            .await
            .unwrap_or_default();
        for pt in stuck_pausing {
            if let Ok(ptid) = pt.get_i64("id") {
                let _ = db
                    .execute(
                        "UPDATE sync_tasks SET status = 'paused', lease_expires_at = NULL, updated_at = ? WHERE id = ? AND status = 'pausing'",
                        vec![now.clone().into(), ptid.into()],
                    )
                    .await;
                let _ = close_open_realtime_runs(db, ptid, "paused", "执行节点失联，暂停完成").await;
            }
        }

        // Fail open offline runs pinned to the dead node so serial_on_success tasks never deadlock
        db.execute(
            "UPDATE sync_runs SET status = 'failed', error_summary = COALESCE(error_summary, '执行节点失联'), finished_at = ?, updated_at = ? \
             WHERE node_id = ? AND status IN ('pending', 'starting', 'running') \
               AND task_id IN (SELECT id FROM sync_tasks WHERE sync_mode = 'offline')",
            vec![now.clone().into(), now.clone().into(), nid.into()],
        )
        .await?;

        let _ = emit_alert(
            db,
            crypto,
            AlertEmitInput {
                project_id: rg_project_id,
                task_id: None,
                node_id: Some(nid),
                scope: "realtime".into(),
                event_type: "node_offline".into(),
                severity: "critical".into(),
                title: format!("执行节点心跳超时失联: {}", nname),
                message: format!(
                    "节点 {} 超过 {}s 未上报心跳，已标记为 offline 并尝试将实时任务漂移至其他健康节点。",
                    nname, NODE_FAILOVER_TIMEOUT_SECS
                ),
                payload: json!({ "node_id": nid, "node_name": nname }),
                cooldown_secs: 600,
            },
        )
        .await;

        // Failover realtime tasks collected above (including `starting` tasks)
        for t in orphaned {
            let tid = t.get_i64("id")?;
            let pid = t.get_i64("project_id")?;
            let tname = t.get_str("name")?;
            let _ = close_open_realtime_runs(db, tid, "failed", "执行节点失联，触发自动漂移").await;
            match start_realtime_task(db, tid, "start", "failover_session", None, Some(nid)).await {
                Ok(_) => {
                    tracing::info!("Failed over realtime task #{} ({}) from offline node #{}", tid, tname, nid);
                }
                Err(e) => {
                    db.execute(
                        "UPDATE sync_tasks SET status = 'recovering', last_error = ?, updated_at = ? WHERE id = ?",
                        vec![e.to_string().into(), now.clone().into(), tid.into()],
                    )
                    .await?;
                    let _ = emit_alert(
                        db,
                        crypto,
                        AlertEmitInput {
                            project_id: Some(pid),
                            task_id: Some(tid),
                            node_id: Some(nid),
                            scope: "realtime".into(),
                            event_type: "schedule_no_resource".into(),
                            severity: "critical".into(),
                            title: format!("实时任务故障漂移等待可用节点: {}", tname),
                            message: e.to_string(),
                            payload: json!({ "task_id": tid, "failed_node_id": nid }),
                            cooldown_secs: 300,
                        },
                    )
                    .await;
                }
            }
        }
    }

    // 1b. Recover active realtime tasks whose worker lease has expired even though the node stayed online
    // (e.g. silent worker disappearance, fast process restart, or dropped final status report).
    let lease_expired_tasks = db
        .fetch_all(
            "SELECT t.id, t.project_id, t.name, t.assigned_node_id \
             FROM sync_tasks t \
             LEFT JOIN agent_nodes n ON n.id = t.assigned_node_id \
             WHERE t.sync_mode = 'realtime' \
               AND t.status IN ('starting', 'running', 'running_snapshot', 'running_incremental') \
               AND t.lease_expires_at IS NOT NULL AND t.lease_expires_at < ? \
               AND (n.id IS NULL OR n.status != 'restarting' OR n.maintenance_until IS NULL OR n.maintenance_until < ?)",
            vec![now.clone().into(), now.clone().into()],
        )
        .await?;
    for t in lease_expired_tasks {
        let tid = t.get_i64("id")?;
        let pid = t.get_i64("project_id")?;
        let tname = t.get_str("name")?;
        let prev_nid = t.get_opt_i64("assigned_node_id")?;
        let reason = "任务租约已过期且未收到 Worker 续约心跳，触发自动恢复";
        let _ = close_open_realtime_runs(db, tid, "failed", reason).await;
        match start_realtime_task(db, tid, "start", "failover_session", None, None).await {
            Ok(_) => {
                tracing::warn!(
                    "Recovered lease-expired realtime task #{} ({}) (prev_node={:?})",
                    tid,
                    tname,
                    prev_nid
                );
            }
            Err(e) => {
                db.execute(
                    "UPDATE sync_tasks SET status = 'recovering', lease_expires_at = NULL, last_error = ?, updated_at = ? WHERE id = ?",
                    vec![e.to_string().into(), now.clone().into(), tid.into()],
                )
                .await?;
                let _ = emit_alert(
                    db,
                    crypto,
                    AlertEmitInput {
                        project_id: Some(pid),
                        task_id: Some(tid),
                        node_id: prev_nid,
                        scope: "realtime".into(),
                        event_type: "schedule_no_resource".into(),
                        severity: "critical".into(),
                        title: format!("实时任务租约过期等待可用节点恢复: {}", tname),
                        message: e.to_string(),
                        payload: json!({ "task_id": tid, "prev_node_id": prev_nid }),
                        cooldown_secs: 300,
                    },
                )
                .await;
            }
        }
    }

    // 2. Migrate realtime tasks off draining nodes
    let draining_tasks = db
        .fetch_all(
            "SELECT t.id, t.assigned_node_id, t.fencing_token FROM sync_tasks t \
             JOIN agent_nodes n ON n.id = t.assigned_node_id \
             WHERE t.sync_mode = 'realtime' AND n.status = 'draining' \
               AND t.status IN ('running', 'running_snapshot', 'running_incremental')",
            vec![],
        )
        .await?;
    for t in draining_tasks {
        let tid = t.get_i64("id")?;
        let nid = t.get_i64("assigned_node_id")?;
        let tok = t.get_i64("fencing_token")?;
        db.execute(
            "UPDATE sync_tasks SET status = 'pausing', updated_at = ? WHERE id = ?",
            vec![now.clone().into(), tid.into()],
        )
        .await?;
        let _ = enqueue_command(
            db,
            nid,
            Some(tid),
            None,
            "pause",
            json!({ "fencing_token": tok, "reason": "node_drain" }),
            None,
        )
        .await;
    }

    // 3. Retry recovering realtime tasks whenever healthy capacity becomes available
    let recovering = db
        .fetch_all(
            "SELECT id FROM sync_tasks WHERE sync_mode = 'realtime' AND status = 'recovering'",
            vec![],
        )
        .await?;
    for r in recovering {
        let tid = r.get_i64("id")?;
        let _ = start_realtime_task(db, tid, "start", "failover_session", None, None).await;
    }

    // 4. Schedule due offline periodic tasks
    let due_offline = db
        .fetch_all(
            "SELECT id, published_schedule_json, schedule_json, next_run_at FROM sync_tasks \
             WHERE sync_mode = 'offline' AND is_submitted = 1 AND status != 'stopped' \
               AND next_run_at IS NOT NULL AND next_run_at <= ?",
            vec![now.clone().into()],
        )
        .await?;
    for t in due_offline {
        let tid = t.get_i64("id")?;
        let sched_str = t
            .get_opt_str("published_schedule_json")?
            .or(t.get_opt_str("schedule_json")?)
            .unwrap_or_else(|| "{}".into());
        let sched: Value = serde_json::from_str(&sched_str).unwrap_or(json!({}));

        // Self-dependency check
        let self_dep = sched
            .get("self_dependency")
            .and_then(|v| v.as_str())
            .unwrap_or("serial_on_success");
        if self_dep != "parallel" {
            let active_cnt = db
                .fetch_count(
                    "SELECT COUNT(*) AS cnt FROM sync_runs WHERE task_id = ? AND status IN ('pending', 'starting', 'running', 'retry_waiting')",
                    vec![tid.into()],
                )
                .await?;
            if active_cnt > 0 {
                continue;
            }
            if self_dep == "serial_on_success" {
                let last_run = db
                    .fetch_optional(
                        "SELECT status FROM sync_runs WHERE task_id = ? AND status != 'retried' ORDER BY id DESC LIMIT 1",
                        vec![tid.into()],
                    )
                    .await?;
                if let Some(lr) = last_run {
                    if lr.get_str("status")? == "failed" {
                        continue;
                    }
                }
            }
        }

        let scheduled_for = t.get_opt_str("next_run_at")?;
        let biz_date = shanghai_biz_date_for(scheduled_for.as_deref());
        match compute_next_run_at(&sched, Utc::now()) {
            Ok(next_opt) => {
                match trigger_offline_run(
                    db,
                    tid,
                    "scheduled",
                    &biz_date,
                    scheduled_for,
                    0,
                    None,
                    None,
                )
                .await
                {
                    Ok(_) => {
                        let next_str = next_opt
                            .map(|d| d.to_rfc3339_opts(chrono::SecondsFormat::Millis, true));
                        db.execute(
                            "UPDATE sync_tasks SET next_run_at = ?, updated_at = ? WHERE id = ?",
                            vec![next_str.into(), now.clone().into(), tid.into()],
                        )
                        .await?;
                    }
                    Err(e) => {
                        tracing::warn!(
                            "Scheduled offline task #{} trigger deferred (will retry next tick): {}",
                            tid,
                            e
                        );
                    }
                }
            }
            Err(e) => {
                tracing::error!(
                    "Invalid cron schedule for offline task #{}, clearing next_run_at: {}",
                    tid,
                    e
                );
                db.execute(
                    "UPDATE sync_tasks SET next_run_at = NULL, last_error = ?, updated_at = ? WHERE id = ?",
                    vec![
                        format!("调度 Cron 表达式无效: {}", e).into(),
                        now.clone().into(),
                        tid.into(),
                    ],
                )
                .await?;
            }
        }
    }

    // 4b. Re-queue unacknowledged 'dispatched' commands older than 60s (< 3 attempts), fail after max attempts
    let stale_cmd_cutoff = iso_before_secs(60);
    db.execute(
        "UPDATE agent_commands SET status = 'pending', updated_at = ? \
         WHERE status = 'dispatched' AND dispatched_at IS NOT NULL AND dispatched_at < ? AND delivery_attempts < 3",
        vec![now.clone().into(), stale_cmd_cutoff.clone().into()],
    )
    .await?;
    let expired_cmds = db
        .fetch_all(
            "SELECT id, task_id, run_id, command_type, payload_json FROM agent_commands \
             WHERE status = 'dispatched' AND dispatched_at IS NOT NULL AND dispatched_at < ? AND delivery_attempts >= 3",
            vec![stale_cmd_cutoff.clone().into()],
        )
        .await
        .unwrap_or_default();
    let expired_msg = "指令派发超时且超过最大重试次数 (3)";
    db.execute(
        "UPDATE agent_commands SET status = 'failed', message = ?, updated_at = ? \
         WHERE status = 'dispatched' AND dispatched_at IS NOT NULL AND dispatched_at < ? AND delivery_attempts >= 3",
        vec![expired_msg.into(), now.clone().into(), stale_cmd_cutoff.into()],
    )
    .await?;
    for cmd in expired_cmds {
        let ctype = cmd.get_str("command_type").unwrap_or_default();
        let ctid = cmd.get_opt_i64("task_id").ok().flatten();
        let crid = cmd.get_opt_i64("run_id").ok().flatten();
        let cpayload = cmd.get_json("payload_json");
        cleanup_failed_command_side_effects(db, &ctype, ctid, crid, &cpayload, expired_msg, &now)
            .await;
    }

    // 5. Execute due offline retries (skip stopped tasks and atomically claim old run as 'retried' first)
    let due_retries = db
        .fetch_all(
            "SELECT r.id, r.task_id, r.biz_date, r.scheduled_for, r.retry_count, r.config_snapshot_json, r.next_retry_at \
             FROM sync_runs r JOIN sync_tasks t ON t.id = r.task_id \
             WHERE r.status = 'retry_waiting' AND r.next_retry_at IS NOT NULL AND r.next_retry_at <= ? \
               AND t.status != 'stopped'",
            vec![now.clone().into()],
        )
        .await?;
    for r in due_retries {
        let old_run_id = r.get_i64("id")?;
        let tid = r.get_i64("task_id")?;
        let biz = r
            .get_opt_str("biz_date")?
            .unwrap_or_else(shanghai_today_biz_date);
        let sched_for = r.get_opt_str("scheduled_for")?;
        let old_next_retry_at = r.get_opt_str("next_retry_at")?;
        let retry_n = r.get_i64("retry_count")? + 1;
        let snap = r.get_opt_str("config_snapshot_json")?;
        let claimed = db
            .execute(
                "UPDATE sync_runs SET status = 'retried', next_retry_at = NULL, updated_at = ? \
                 WHERE id = ? AND status = 'retry_waiting'",
                vec![now.clone().into(), old_run_id.into()],
            )
            .await?;
        if claimed != 1 {
            continue;
        }
        if let Err(e) = trigger_offline_run(db, tid, "auto_retry", &biz, sched_for, retry_n, snap, None).await {
            tracing::warn!("Auto-retry for run #{} (task #{}) deferred: {}", old_run_id, tid, e);
            let _ = db
                .execute(
                    "UPDATE sync_runs SET status = 'retry_waiting', next_retry_at = ?, updated_at = ? \
                     WHERE id = ? AND status = 'retried'",
                    vec![old_next_retry_at.into(), now_iso().into(), old_run_id.into()],
                )
                .await;
        }
    }

    // 5b. Dispatch queued ('pending') offline runs (e.g. paced backfill) respecting self_dependency and node capacity
    dispatch_pending_offline_runs(db, &now).await?;

    // 6. Scheduled reconciliation (reconcile.schedule_cron OR reconcile.schedule_interval_mins) for active realtime tasks
    if tick_count.is_multiple_of(6) {
        let rt_tasks = db
            .fetch_all(
                "SELECT id, assigned_node_id, published_config_json, config_json FROM sync_tasks \
                 WHERE sync_mode = 'realtime' AND status IN ('running_incremental', 'running') AND assigned_node_id IS NOT NULL",
                vec![],
            )
            .await
            .unwrap_or_default();
        for t in rt_tasks {
            let tid = t.get_i64("id")?;
            let nid = t.get_i64("assigned_node_id")?;
            let cfg_str = t
                .get_opt_str("published_config_json")?
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| t.get_str("config_json").unwrap_or_else(|_| "{}".into()));
            let cfg: Value = serde_json::from_str(&cfg_str).unwrap_or(Value::Null);
            let rec = cfg.get("reconcile").unwrap_or(&Value::Null);
            let enabled = rec.get("enabled").and_then(|v| v.as_bool()).unwrap_or(false);
            if !enabled {
                continue;
            }
            let cron_expr = rec
                .get("schedule_cron")
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty());
            let interval_mins = rec
                .get("schedule_interval_mins")
                .and_then(|v| v.as_u64())
                .filter(|&m| (5..=10_080).contains(&m));
            if cron_expr.is_none() && interval_mins.is_none() {
                continue;
            }
            // Skip if a reconcile job is already running
            let running_rec = db
                .fetch_count(
                    "SELECT COUNT(*) AS cnt FROM sync_reconcile_jobs WHERE task_id = ? AND status = 'running'",
                    vec![tid.into()],
                )
                .await
                .unwrap_or(0);
            if running_rec > 0 {
                continue;
            }
            let last_started = db
                .fetch_optional(
                    "SELECT started_at FROM sync_reconcile_jobs WHERE task_id = ? ORDER BY id DESC LIMIT 1",
                    vec![tid.into()],
                )
                .await
                .ok()
                .flatten()
                .and_then(|r| r.get_opt_str("started_at").ok().flatten())
                .and_then(|s| chrono::DateTime::parse_from_rfc3339(&s).ok())
                .map(|d| d.with_timezone(&Utc));

            let is_due = if let Some(expr) = cron_expr {
                let base = last_started.unwrap_or_else(|| Utc::now() - chrono::Duration::hours(24));
                let sched_val = json!({ "schedule_type": "periodic", "cron_expression": expr });
                matches!(compute_next_run_at(&sched_val, base), Ok(Some(due_at)) if due_at <= Utc::now())
            } else if let Some(mins) = interval_mins {
                match last_started {
                    None => true,
                    Some(ts) => ts + chrono::Duration::minutes(mins as i64) <= Utc::now(),
                }
            } else {
                false
            };

            if is_due {
                let mode = rec
                    .get("mode")
                    .and_then(|v| v.as_str())
                    .unwrap_or("row_count");
                if let Ok(jid) = db
                    .insert_returning_id(
                        "INSERT INTO sync_reconcile_jobs (task_id, trigger_type, mode, status, details_json, started_at) VALUES (?, 'scheduled', ?, 'running', '[]', ?)",
                        vec![tid.into(), mode.into(), now.clone().into()],
                    )
                    .await
                {
                    let _ = enqueue_command(
                        db,
                        nid,
                        Some(tid),
                        None,
                        "reconcile",
                        json!({ "reconcile_job_id": jid, "mode": mode }),
                        None,
                    )
                    .await;
                }
            }
        }
    }

    // 7. Periodic bounded retention cleanup (every 120 ticks ~= 10 min; capped per tick so
    //    large tables never stall the 25s HA leader lease renewal).
    if tick_count.is_multiple_of(120) {
        let log_cutoff = iso_before_secs(60 * 60 * 24 * 14); // 14 days
        delete_expired_rows_batched(db, "sync_run_logs", "logged_at", &log_cutoff, 2000, 5).await;
        let metric_cutoff = iso_before_secs(60 * 60 * 24 * 7); // 7 days
        delete_expired_rows_batched(db, "metric_samples", "ts", &metric_cutoff, 2000, 5).await;
    }

    Ok(())
}

/// Deletes expired rows in bounded primary-key range batches so retention cleanup never
/// locks large tables or outruns the HA leader lease.
async fn delete_expired_rows_batched(
    db: &MetaDb,
    table: &str,
    ts_col: &str,
    cutoff: &str,
    batch_size: i64,
    max_batches: usize,
) {
    let select_sql = format!(
        "SELECT id FROM {} WHERE {} < ? ORDER BY id ASC LIMIT {}",
        table, ts_col, batch_size
    );
    let delete_sql = format!(
        "DELETE FROM {} WHERE id >= ? AND id <= ? AND {} < ?",
        table, ts_col
    );
    for _ in 0..max_batches {
        let Ok(rows) = db.fetch_all(&select_sql, vec![cutoff.into()]).await else {
            break;
        };
        if rows.is_empty() {
            break;
        }
        let Some(min_id) = rows.first().and_then(|r| r.get_i64("id").ok()) else {
            break;
        };
        let Some(max_id) = rows.last().and_then(|r| r.get_i64("id").ok()) else {
            break;
        };
        match db
            .execute(
                &delete_sql,
                vec![min_id.into(), max_id.into(), cutoff.into()],
            )
            .await
        {
            Ok(deleted) if deleted > 0 && (rows.len() as i64) >= batch_size => continue,
            _ => break,
        }
    }
}

/// Dispatches queued (`pending`) offline runs with optimistic per-node slot accounting and self-dependency checks.
async fn dispatch_pending_offline_runs(db: &MetaDb, now: &str) -> anyhow::Result<()> {
    let pending = db
        .fetch_all(
            "SELECT r.id, r.task_id, r.biz_date, t.project_id, t.resource_group_id, t.published_schedule_json, t.schedule_json, t.status AS task_status \
             FROM sync_runs r JOIN sync_tasks t ON t.id = r.task_id \
             WHERE r.status = 'pending' AND t.sync_mode = 'offline' \
             ORDER BY r.id ASC LIMIT 100",
            vec![],
        )
        .await?;
    if pending.is_empty() {
        return Ok(());
    }

    let cutoff = iso_before_secs(NODE_HEARTBEAT_TIMEOUT_SECS);
    let node_rows = db
        .fetch_all(
            "SELECT n.id, n.resource_group_id, rg.project_id AS rg_project_id, n.max_slots, n.used_slots, n.cpu_usage \
             FROM agent_nodes n \
             JOIN resource_groups rg ON rg.id = n.resource_group_id \
             WHERE n.status = 'online' AND n.last_heartbeat_at >= ? \
             ORDER BY n.used_slots ASC, n.cpu_usage ASC, n.id ASC",
            vec![cutoff.into()],
        )
        .await?;
    let mut node_slots: Vec<(i64, i64, Option<i64>, i64)> = node_rows
        .into_iter()
        .filter_map(|r| {
            let id = r.get_i64("id").ok()?;
            let rg = r.get_i64("resource_group_id").ok()?;
            let rg_pid = r.get_opt_i64("rg_project_id").ok().flatten();
            let spare = r.get_i64("max_slots").ok()? - r.get_i64("used_slots").ok()?;
            if spare > 0 {
                Some((id, rg, rg_pid, spare))
            } else {
                None
            }
        })
        .collect();
    if node_slots.is_empty() {
        return Ok(());
    }

    let mut serial_dispatched_tasks = std::collections::HashSet::<i64>::new();
    for r in pending {
        let run_id = r.get_i64("id")?;
        let tid = r.get_i64("task_id")?;
        if r.get_str("task_status")? == "stopped" {
            continue;
        }
        let sched_str = r
            .get_opt_str("published_schedule_json")?
            .filter(|s| !s.trim().is_empty())
            .or(r.get_opt_str("schedule_json")?)
            .unwrap_or_else(|| "{}".into());
        let sched: Value = serde_json::from_str(&sched_str).unwrap_or(json!({}));
        let self_dep = sched
            .get("self_dependency")
            .and_then(|v| v.as_str())
            .unwrap_or("serial_on_success");

        if self_dep != "parallel" {
            if serial_dispatched_tasks.contains(&tid) {
                continue;
            }
            let active_cnt = db
                .fetch_count(
                    "SELECT COUNT(*) AS cnt FROM sync_runs WHERE task_id = ? AND status IN ('starting', 'running', 'retry_waiting')",
                    vec![tid.into()],
                )
                .await?;
            if active_cnt > 0 {
                serial_dispatched_tasks.insert(tid);
                continue;
            }
            if self_dep == "serial_on_success" {
                let prev = db
                    .fetch_optional(
                        "SELECT status FROM sync_runs WHERE task_id = ? AND id < ? AND status != 'retried' ORDER BY id DESC LIMIT 1",
                        vec![tid.into(), run_id.into()],
                    )
                    .await?;
                if matches!(
                    prev.as_ref().and_then(|p| p.get_str("status").ok()).as_deref(),
                    Some("failed" | "pending" | "starting" | "running" | "retry_waiting")
                ) {
                    serial_dispatched_tasks.insert(tid);
                    continue;
                }
            } else {
                let earlier_unfinished = db
                    .fetch_count(
                        "SELECT COUNT(*) AS cnt FROM sync_runs WHERE task_id = ? AND id < ? AND status IN ('pending', 'starting', 'running', 'retry_waiting')",
                        vec![tid.into(), run_id.into()],
                    )
                    .await?;
                if earlier_unfinished > 0 {
                    serial_dispatched_tasks.insert(tid);
                    continue;
                }
            }
        }

        let task_pid = r.get_i64("project_id")?;
        let rg_id = r.get_opt_i64("resource_group_id")?;
        // Choose node with highest spare slots (balanced across nodes) strictly within project-accessible groups
        let chosen_idx = node_slots
            .iter()
            .enumerate()
            .filter(|(_, (_, nrg, nrg_pid, spare))| {
                *spare > 0
                    && nrg_pid.is_none_or(|p| p == task_pid)
                    && rg_id.is_none_or(|want| *nrg == want)
            })
            .max_by_key(|(_, (_, _, _, spare))| *spare)
            .map(|(i, _)| i);
        let Some(idx) = chosen_idx else {
            if self_dep != "parallel" {
                serial_dispatched_tasks.insert(tid);
            }
            continue;
        };
        let node_id = node_slots[idx].0;

        let Some(trow) = db
            .fetch_optional(
                "SELECT fencing_token FROM sync_tasks WHERE id = ?",
                vec![tid.into()],
            )
            .await?
        else {
            if self_dep != "parallel" {
                serial_dispatched_tasks.insert(tid);
            }
            continue;
        };
        let prev_tok = trow.get_i64("fencing_token")?;
        let new_tok = prev_tok + 1;
        let bumped = db
            .execute(
                "UPDATE sync_tasks SET fencing_token = fencing_token + 1, last_run_at = ?, updated_at = ? WHERE id = ? AND fencing_token = ?",
                vec![Some(now).into(), now.into(), tid.into(), prev_tok.into()],
            )
            .await?;
        if bumped != 1 {
            if self_dep != "parallel" {
                serial_dispatched_tasks.insert(tid);
            }
            continue;
        }

        let claimed_run = db
            .execute(
                "UPDATE sync_runs SET node_id = ?, fencing_token = ?, status = 'starting', updated_at = ? WHERE id = ? AND status = 'pending'",
                vec![Some(node_id).into(), new_tok.into(), now.into(), run_id.into()],
            )
            .await?;
        if claimed_run != 1 {
            if self_dep != "parallel" {
                serial_dispatched_tasks.insert(tid);
            }
            continue;
        }
        node_slots[idx].3 -= 1;
        if self_dep != "parallel" {
            serial_dispatched_tasks.insert(tid);
        }
        let biz = r
            .get_opt_str("biz_date")?
            .unwrap_or_else(shanghai_today_biz_date);
        let _ = enqueue_command(
            db,
            node_id,
            Some(tid),
            Some(run_id),
            "run_offline",
            json!({ "fencing_token": new_tok, "run_id": run_id, "biz_date": biz }),
            None,
        )
        .await;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crypto::CryptoService;
    use crate::domain::rbac::seed_defaults;

    #[tokio::test]
    async fn offline_scheduler_enforces_fifo_no_stopped_retry_and_scheduled_biz_date() {
        let db = MetaDb::connect("sqlite::memory:").await.unwrap();
        db.run_migrations().await.unwrap();
        let crypto = CryptoService::from_master_key("orch-test-key");
        seed_defaults(&db, &crypto, None, None).await.unwrap();
        let now = now_iso();

        let proj_id = db
            .fetch_optional("SELECT id FROM projects LIMIT 1", vec![])
            .await
            .unwrap()
            .unwrap()
            .get_i64("id")
            .unwrap();
        let rg_id = db
            .fetch_optional("SELECT id FROM resource_groups LIMIT 1", vec![])
            .await
            .unwrap()
            .unwrap()
            .get_i64("id")
            .unwrap();
        let ds_id = db
            .insert_returning_id(
                "INSERT INTO data_sources (project_id, name, engine_type, host, port, database_name, username, password_encrypted, extra_config_encrypted, created_at, updated_at) \
                 VALUES (?, 'ds1', 'mysql', '127.0.0.1', 3306, 'app', 'u', 'p', '{}', ?, ?)",
                vec![proj_id.into(), now.clone().into(), now.clone().into()],
            )
            .await
            .unwrap();
        let node_id = db
            .insert_returning_id(
                "INSERT INTO agent_nodes (resource_group_id, name, node_key, node_secret_encrypted, status, max_slots, used_slots, last_heartbeat_at, created_at, updated_at) \
                 VALUES (?, 'n1', 'nk1', 'sec', 'online', 8, 0, ?, ?, ?)",
                vec![rg_id.into(), now.clone().into(), now.clone().into(), now.clone().into()],
            )
            .await
            .unwrap();

        let sched_json = json!({
            "schedule_type": "periodic",
            "cycle": "day",
            "execution_time": "23:59",
            "self_dependency": "serial_on_success"
        })
        .to_string();

        // 1. FIFO violation check: run #1 failed, run #2 pending, run #3 pending -> neither #2 nor #3 may dispatch
        let tid_fifo = db
            .insert_returning_id(
                "INSERT INTO sync_tasks (project_id, task_uid, name, sync_mode, task_type, source_engine, target_engine, source_ds_id, target_ds_id, status, is_submitted, resource_group_id, config_json, published_config_json, schedule_json, published_schedule_json, created_at, updated_at) \
                 VALUES (?, 'uid-fifo', 'fifo-task', 'offline', 'single_table', 'mysql', 'mysql', ?, ?, 'idle', 1, ?, '{}', '{}', ?, ?, ?, ?)",
                vec![
                    proj_id.into(),
                    ds_id.into(),
                    ds_id.into(),
                    rg_id.into(),
                    sched_json.clone().into(),
                    sched_json.clone().into(),
                    now.clone().into(),
                    now.clone().into(),
                ],
            )
            .await
            .unwrap();
        let _r1 = db
            .insert_returning_id(
                "INSERT INTO sync_runs (task_id, node_id, run_type, task_version, config_snapshot_json, fencing_token, status, created_at, updated_at) \
                 VALUES (?, ?, 'scheduled', 1, '{}', 1, 'failed', ?, ?)",
                vec![tid_fifo.into(), node_id.into(), now.clone().into(), now.clone().into()],
            )
            .await
            .unwrap();
        let r2 = db
            .insert_returning_id(
                "INSERT INTO sync_runs (task_id, run_type, task_version, config_snapshot_json, fencing_token, status, created_at, updated_at) \
                 VALUES (?, 'backfill', 1, '{}', 0, 'pending', ?, ?)",
                vec![tid_fifo.into(), now.clone().into(), now.clone().into()],
            )
            .await
            .unwrap();
        let r3 = db
            .insert_returning_id(
                "INSERT INTO sync_runs (task_id, run_type, task_version, config_snapshot_json, fencing_token, status, created_at, updated_at) \
                 VALUES (?, 'backfill', 1, '{}', 0, 'pending', ?, ?)",
                vec![tid_fifo.into(), now.clone().into(), now.clone().into()],
            )
            .await
            .unwrap();

        dispatch_pending_offline_runs(&db, &now).await.unwrap();
        let s2 = db
            .fetch_optional("SELECT status FROM sync_runs WHERE id = ?", vec![r2.into()])
            .await
            .unwrap()
            .unwrap()
            .get_str("status")
            .unwrap();
        let s3 = db
            .fetch_optional("SELECT status FROM sync_runs WHERE id = ?", vec![r3.into()])
            .await
            .unwrap()
            .unwrap()
            .get_str("status")
            .unwrap();
        assert_eq!(s2, "pending", "run #2 must stay blocked by failed run #1");
        assert_eq!(s3, "pending", "run #3 must NOT jump ahead of blocked run #2");

        // 2. Stopped offline task must NOT execute due auto-retry
        let tid_stopped = db
            .insert_returning_id(
                "INSERT INTO sync_tasks (project_id, task_uid, name, sync_mode, task_type, source_engine, target_engine, source_ds_id, target_ds_id, status, is_submitted, resource_group_id, config_json, published_config_json, schedule_json, published_schedule_json, created_at, updated_at) \
                 VALUES (?, 'uid-stopped', 'stopped-task', 'offline', 'single_table', 'mysql', 'mysql', ?, ?, 'stopped', 1, ?, '{}', '{}', ?, ?, ?, ?)",
                vec![
                    proj_id.into(),
                    ds_id.into(),
                    ds_id.into(),
                    rg_id.into(),
                    sched_json.clone().into(),
                    sched_json.clone().into(),
                    now.clone().into(),
                    now.clone().into(),
                ],
            )
            .await
            .unwrap();
        let past = iso_before_secs(60);
        db.execute(
            "INSERT INTO sync_runs (task_id, run_type, task_version, config_snapshot_json, fencing_token, status, next_retry_at, created_at, updated_at) \
             VALUES (?, 'scheduled', 1, '{}', 1, 'retry_waiting', ?, ?, ?)",
            vec![tid_stopped.into(), past.clone().into(), now.clone().into(), now.clone().into()],
        )
        .await
        .unwrap();

        // 3. Scheduled offline task derives biz_date from scheduled_for (Asia/Shanghai), not Utc::now()
        let tid_biz = db
            .insert_returning_id(
                "INSERT INTO sync_tasks (project_id, task_uid, name, sync_mode, task_type, source_engine, target_engine, source_ds_id, target_ds_id, status, is_submitted, resource_group_id, config_json, published_config_json, schedule_json, published_schedule_json, next_run_at, created_at, updated_at) \
                 VALUES (?, 'uid-biz', 'biz-date-task', 'offline', 'single_table', 'mysql', 'mysql', ?, ?, 'idle', 1, ?, '{}', '{}', ?, ?, '2025-05-01T15:59:55.000Z', ?, ?)",
                vec![
                    proj_id.into(),
                    ds_id.into(),
                    ds_id.into(),
                    rg_id.into(),
                    sched_json.clone().into(),
                    sched_json.into(),
                    now.clone().into(),
                    now.clone().into(),
                ],
            )
            .await
            .unwrap();

        orchestrator_tick(&db, &crypto, 1).await.unwrap();

        let stopped_runs = db
            .fetch_count("SELECT COUNT(*) AS cnt FROM sync_runs WHERE task_id = ?", vec![tid_stopped.into()])
            .await
            .unwrap();
        assert_eq!(stopped_runs, 1, "stopped task must not spawn auto-retry runs");

        let biz_row = db
            .fetch_optional(
                "SELECT biz_date FROM sync_runs WHERE task_id = ? ORDER BY id DESC LIMIT 1",
                vec![tid_biz.into()],
            )
            .await
            .unwrap()
            .expect("scheduled run must be created");
        assert_eq!(
            biz_row.get_str("biz_date").unwrap(),
            "2025-05-01",
            "scheduled biz_date must derive from scheduled_for in Asia/Shanghai"
        );
    }
}
