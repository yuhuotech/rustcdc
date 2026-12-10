use crate::crypto::CryptoService;
use crate::db::{iso_after_secs, iso_before_secs, now_iso, DbRow, MetaDb};
use crate::domain::cron_sched::compute_next_run_at;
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

/// Selects the healthiest online node with spare slots in the given resource group (or any active group if None).
pub async fn select_best_node(
    db: &MetaDb,
    resource_group_id: Option<i64>,
    exclude_node_id: Option<i64>,
) -> ApiResult<Option<i64>> {
    let cutoff = iso_before_secs(NODE_HEARTBEAT_TIMEOUT_SECS);
    let rows = match resource_group_id {
        Some(rg_id) => {
            db.fetch_all(
                "SELECT id, max_slots, used_slots, cpu_usage FROM agent_nodes \
                 WHERE resource_group_id = ? AND status = 'online' AND last_heartbeat_at >= ? \
                 ORDER BY used_slots ASC, cpu_usage ASC, id ASC",
                vec![rg_id.into(), cutoff.into()],
            )
            .await?
        }
        None => {
            db.fetch_all(
                "SELECT id, max_slots, used_slots, cpu_usage FROM agent_nodes \
                 WHERE status = 'online' AND last_heartbeat_at >= ? \
                 ORDER BY used_slots ASC, cpu_usage ASC, id ASC",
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
    let rg_id = row.get_opt_i64("resource_group_id")?;
    let node_id = select_best_node(db, rg_id, exclude_node_id)
        .await?
        .ok_or_else(|| {
            ApiError::conflict("所属资源组内暂无可用在线执行节点或槽位已满，请检查集群节点状态")
        })?;

    let new_token = row.get_i64("fencing_token")? + 1;
    let pub_ver = row
        .get_opt_i64("published_version")?
        .unwrap_or(row.get_i64("current_version")?);
    let pub_cfg = row
        .get_opt_str("published_config_json")?
        .unwrap_or(row.get_str("config_json")?);
    let now = now_iso();
    let lease_exp = iso_after_secs(TASK_LEASE_TTL_SECS);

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
                now.clone().into(),
            ],
        )
        .await?;

    db.execute(
        "UPDATE sync_tasks SET status = 'starting', fencing_token = ?, assigned_node_id = ?, lease_expires_at = ?, last_run_at = ?, last_error = NULL, updated_at = ? WHERE id = ?",
        vec![
            new_token.into(),
            Some(node_id).into(),
            Some(lease_exp).into(),
            Some(now.clone()).into(),
            now.into(),
            task_id.into(),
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

    let rg_id = row.get_opt_i64("resource_group_id")?;
    let node_opt = select_best_node(db, rg_id, None).await?;
    let node_id = node_opt.ok_or_else(|| {
        ApiError::conflict("所属资源组内暂无可用在线执行节点或槽位已满")
    })?;

    let new_token = row.get_i64("fencing_token")? + 1;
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
                now.clone().into(),
            ],
        )
        .await?;

    db.execute(
        "UPDATE sync_tasks SET fencing_token = ?, last_run_at = ?, updated_at = ? WHERE id = ?",
        vec![new_token.into(), Some(now.clone()).into(), now.into(), task_id.into()],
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
                if task_status == "failed" || run_status == "failed" {
                    if !is_realtime_in_crash_restart_window(&task, &run) {
                        return Err(ApiError::conflict(format!(
                            "Realtime task #{} / run #{} is failed and not eligible for bootstrap",
                            task_id, rid
                        )));
                    }
                }
            }
            Some(run)
        }
        _ => None,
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

    let src_ds_id = task
        .get_opt_i64("published_source_ds_id")?
        .unwrap_or(task.get_i64("source_ds_id")?);
    let tgt_ds_id = task
        .get_opt_i64("published_target_ds_id")?
        .unwrap_or(task.get_i64("target_ds_id")?);

    let (source_ds, _) = load_data_source_spec(db, crypto, src_ds_id, None).await?;
    let (target_ds, _) = load_data_source_spec(db, crypto, tgt_ds_id, None).await?;

    let mut extra_source_ds = Vec::new();
    let spec = match sync_mode {
        SyncMode::Realtime => {
            let rt_cfg: RealtimeTaskConfig = serde_json::from_str(&cfg_str).map_err(|e| {
                ApiError::unprocessable(format!("实时任务配置解析失败: {}", e))
            })?;
            for extra_id in &rt_cfg.source.extra_data_source_ids {
                if let Ok((eds, _)) = load_data_source_spec(db, crypto, *extra_id, None).await {
                    extra_source_ds.push(eds);
                }
            }
            let cp_row = db
                .fetch_optional(
                    "SELECT checkpoint_json FROM sync_checkpoints WHERE task_id = ?",
                    vec![task_id.into()],
                )
                .await?;
            let initial_checkpoint: Option<CheckpointState> = cp_row
                .and_then(|r| r.get_opt_str("checkpoint_json").ok().flatten())
                .and_then(|s| serde_json::from_str::<CheckpointState>(&s).ok());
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
                .unwrap_or_else(|| Utc::now().format("%Y-%m-%d").to_string());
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

async fn orchestrator_tick(db: &MetaDb, crypto: &CryptoService, tick_count: u64) -> anyhow::Result<()> {
    let now = now_iso();

    // 1. Mark stale online/draining/expired-restarting nodes offline and failover their realtime tasks
    let failover_cutoff = iso_before_secs(NODE_FAILOVER_TIMEOUT_SECS);
    let stale_nodes = db
        .fetch_all(
            "SELECT id, name, host_ip, hostname, status FROM agent_nodes \
             WHERE (status IN ('online', 'draining') AND (last_heartbeat_at IS NULL OR last_heartbeat_at < ?)) \
                OR (status = 'restarting' AND (maintenance_until IS NULL OR maintenance_until < ?))",
            vec![failover_cutoff.into(), now.clone().into()],
        )
        .await?;

    for n in stale_nodes {
        let nid = n.get_i64("id")?;
        let nname = n.get_str("name")?;
        db.execute(
            "UPDATE agent_nodes SET status = 'offline', used_slots = 0, maintenance_until = NULL, updated_at = ? WHERE id = ?",
            vec![now.clone().into(), nid.into()],
        )
        .await?;

        // Fail stale pending/dispatched commands on dead node
        db.execute(
            "UPDATE agent_commands SET status = 'failed', message = '节点心跳超时失联，指令作废', updated_at = ? \
             WHERE node_id = ? AND status IN ('pending', 'dispatched', 'acked')",
            vec![now.clone().into(), nid.into()],
        )
        .await?;

        let _ = emit_alert(
            db,
            crypto,
            AlertEmitInput {
                project_id: None,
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

        // Failover realtime tasks pinned to dead node
        let orphaned = db
            .fetch_all(
                "SELECT id, project_id, name, resource_group_id FROM sync_tasks \
                 WHERE sync_mode = 'realtime' AND assigned_node_id = ? \
                   AND status IN ('starting', 'running', 'running_snapshot', 'running_incremental')",
                vec![nid.into()],
            )
            .await?;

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
                        "SELECT status FROM sync_runs WHERE task_id = ? ORDER BY id DESC LIMIT 1",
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
        let biz_date = Utc::now().format("%Y-%m-%d").to_string();
        if let Ok(next_opt) = compute_next_run_at(&sched, Utc::now()) {
            let next_str = next_opt.map(|d| d.to_rfc3339_opts(chrono::SecondsFormat::Millis, true));
            db.execute(
                "UPDATE sync_tasks SET next_run_at = ?, updated_at = ? WHERE id = ?",
                vec![next_str.into(), now.clone().into(), tid.into()],
            )
            .await?;
        }
        let _ = trigger_offline_run(db, tid, "scheduled", &biz_date, scheduled_for, 0, None, None).await;
    }

    // 5. Execute due offline retries
    let due_retries = db
        .fetch_all(
            "SELECT id, task_id, biz_date, scheduled_for, retry_count, config_snapshot_json FROM sync_runs \
             WHERE status = 'retry_waiting' AND next_retry_at IS NOT NULL AND next_retry_at <= ?",
            vec![now.clone().into()],
        )
        .await?;
    for r in due_retries {
        let old_run_id = r.get_i64("id")?;
        let tid = r.get_i64("task_id")?;
        let biz = r
            .get_opt_str("biz_date")?
            .unwrap_or_else(|| Utc::now().format("%Y-%m-%d").to_string());
        let sched_for = r.get_opt_str("scheduled_for")?;
        let retry_n = r.get_i64("retry_count")? + 1;
        let snap = r.get_opt_str("config_snapshot_json")?;
        if trigger_offline_run(db, tid, "auto_retry", &biz, sched_for, retry_n, snap, None)
            .await
            .is_ok()
        {
            db.execute(
                "UPDATE sync_runs SET status = 'retried', updated_at = ? WHERE id = ?",
                vec![now.clone().into(), old_run_id.into()],
            )
            .await?;
        }
    }

    // 6. Scheduled reconciliation (reconcile.schedule_cron OR reconcile.schedule_interval_mins) for active realtime tasks
    if tick_count % 6 == 0 {
        let rt_tasks = db
            .fetch_all(
                "SELECT id, assigned_node_id, config_json FROM sync_tasks \
                 WHERE sync_mode = 'realtime' AND status IN ('running_incremental', 'running') AND assigned_node_id IS NOT NULL",
                vec![],
            )
            .await
            .unwrap_or_default();
        for t in rt_tasks {
            let tid = t.get_i64("id")?;
            let nid = t.get_i64("assigned_node_id")?;
            let cfg = t.get_json("config_json");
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
                        "INSERT INTO sync_reconcile_jobs (task_id, trigger_type, mode, status, started_at) VALUES (?, 'scheduled', ?, 'running', ?)",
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

    // 7. Periodic lightweight retention cleanup (every 120 ticks ~= 10 min)
    if tick_count % 120 == 0 {
        let log_cutoff = iso_before_secs(60 * 60 * 24 * 14); // 14 days
        let _ = db
            .execute("DELETE FROM sync_run_logs WHERE logged_at < ?", vec![log_cutoff.into()])
            .await;
        let metric_cutoff = iso_before_secs(60 * 60 * 24 * 7); // 7 days
        let _ = db
            .execute("DELETE FROM metric_samples WHERE ts < ?", vec![metric_cutoff.into()])
            .await;
    }

    Ok(())
}
