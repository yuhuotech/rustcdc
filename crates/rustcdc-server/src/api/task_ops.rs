use crate::api::middleware::{extract_client_ip, require_resource_perm};
use crate::db::now_iso;
use crate::domain::cron_sched::expand_backfill_occurrences;
use crate::domain::rbac::AuthUser;
use crate::error::{ApiError, ApiResult};
use crate::services::audit::record_audit;
use crate::services::orchestrator::{
    close_open_realtime_runs, enqueue_command, is_active_realtime_status, is_node_reachable_row,
    select_best_node, start_realtime_task, trigger_offline_run,
};
use crate::AppState;
use axum::{
    extract::{Path, State},
    http::HeaderMap,
    routing::post,
    Json, Router,
};
use chrono::Utc;
use serde::Deserialize;
use serde_json::{json, Value};

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/projects/{pid}/tasks/{id}/start", post(start_task))
        .route("/projects/{pid}/tasks/{id}/pause", post(pause_task))
        .route("/projects/{pid}/tasks/{id}/resume", post(resume_task))
        .route("/projects/{pid}/tasks/{id}/stop", post(stop_task))
        .route("/projects/{pid}/tasks/{id}/restart", post(restart_task))
        .route("/projects/{pid}/tasks/{id}/add-tables", post(add_tables))
        .route(
            "/projects/{pid}/tasks/{id}/reset-checkpoint",
            post(reset_checkpoint),
        )
        .route(
            "/projects/{pid}/tasks/{id}/tables/recover",
            post(recover_table),
        )
        .route(
            "/projects/{pid}/tasks/{id}/tables/resnapshot",
            post(resnapshot_table),
        )
        .route(
            "/projects/{pid}/tasks/{id}/reconcile",
            post(trigger_reconcile),
        )
        .route(
            "/projects/{pid}/tasks/{id}/reconcile/repair",
            post(repair_reconcile_diff),
        )
        .route("/projects/{pid}/tasks/{id}/run-now", post(run_offline_now))
        .route(
            "/projects/{pid}/tasks/{id}/backfill",
            post(backfill_offline),
        )
}

async fn verify_task_in_project(state: &AppState, pid: i64, id: i64) -> ApiResult<crate::db::DbRow> {
    state
        .db
        .fetch_optional(
            "SELECT * FROM sync_tasks WHERE id = ? AND project_id = ?",
            vec![id.into(), pid.into()],
        )
        .await?
        .ok_or_else(|| ApiError::not_found("任务不存在"))
}

async fn start_task(
    State(state): State<AppState>,
    user: AuthUser,
    Path((pid, id)): Path<(i64, i64)>,
    headers: HeaderMap,
) -> ApiResult<Json<Value>> {
    require_resource_perm(&state.db, &user, pid, "task", id, "operate", "task:operate").await?;
    let _ = verify_task_in_project(&state, pid, id).await?;
    let (run_id, cmd_id) =
        start_realtime_task(&state.db, id, "start", "realtime_session", Some(user.id), None)
            .await?;
    record_audit(
        &state.db,
        Some(pid),
        Some(user.id),
        Some(&user.username),
        extract_client_ip(&headers).as_deref(),
        "task.start",
        "task",
        Some(id),
        json!({ "run_id": run_id }),
    )
    .await;
    Ok(Json(json!({ "ok": true, "run_id": run_id, "command_id": cmd_id })))
}

async fn pause_task(
    State(state): State<AppState>,
    user: AuthUser,
    Path((pid, id)): Path<(i64, i64)>,
    headers: HeaderMap,
) -> ApiResult<Json<Value>> {
    require_resource_perm(&state.db, &user, pid, "task", id, "operate", "task:operate").await?;
    let task = verify_task_in_project(&state, pid, id).await?;
    if task.get_str("sync_mode")? != "realtime" {
        return Err(ApiError::bad_request("仅实时同步任务支持暂停操作"));
    }
    let task_status = task.get_str("status")?;
    let node_id = task.get_opt_i64("assigned_node_id")?;
    let tok = task.get_i64("fencing_token")?;
    let now = now_iso();

    let reachable_node_id = if let Some(nid) = node_id {
        if let Some(nrow) = state
            .db
            .fetch_optional(
                "SELECT status, last_heartbeat_at FROM agent_nodes WHERE id = ?",
                vec![nid.into()],
            )
            .await?
        {
            let nst = nrow.get_str("status").unwrap_or_default();
            let hb = nrow.get_opt_str("last_heartbeat_at").ok().flatten();
            if is_node_reachable_row(&nst, hb.as_deref()) {
                Some(nid)
            } else {
                None
            }
        } else {
            None
        }
    } else {
        None
    };

    let is_running_or_pausing = is_active_realtime_status(&task_status) || task_status == "pausing";
    if !is_running_or_pausing || reachable_node_id.is_none() {
        // Cancel pending un-dispatched commands and also instruct reachable nodes to evict
        // any backoff-restarting worker for failed/recovering tasks so slots & alerts stop immediately.
        state
            .db
            .execute(
                "UPDATE agent_commands SET status = 'failed', message = '用户暂停任务，取消待执行指令', updated_at = ? \
                 WHERE task_id = ? AND status = 'pending' AND command_type NOT IN ('pause', 'stop')",
                vec![now.clone().into(), id.into()],
            )
            .await?;

        let mut cmd_id: Option<i64> = None;
        if matches!(task_status.as_str(), "failed" | "recovering") {
            if let Some(nid) = reachable_node_id {
                cmd_id = Some(
                    enqueue_command(
                        &state.db,
                        nid,
                        Some(id),
                        None,
                        "pause",
                        json!({ "fencing_token": tok, "reason": "user_pause" }),
                        Some(user.id),
                    )
                    .await?,
                );
            }
        }

        close_open_realtime_runs(&state.db, id, "paused", "用户暂停任务").await?;
        let new_tok = tok + 1;
        state
            .db
            .execute(
                "UPDATE sync_tasks SET status = 'paused', fencing_token = ?, lease_expires_at = NULL, updated_at = ? WHERE id = ?",
                vec![new_tok.into(), now.into(), id.into()],
            )
            .await?;
        record_audit(
            &state.db,
            Some(pid),
            Some(user.id),
            Some(&user.username),
            extract_client_ip(&headers).as_deref(),
            "task.pause",
            "task",
            Some(id),
            json!({ "immediate": true, "command_id": cmd_id }),
        )
        .await;
        return Ok(Json(json!({ "ok": true, "status": "paused", "command_id": cmd_id })));
    }

    let nid = reachable_node_id.unwrap();
    state
        .db
        .execute(
            "UPDATE sync_tasks SET status = 'pausing', updated_at = ? WHERE id = ?",
            vec![now.into(), id.into()],
        )
        .await?;
    let cmd_id = enqueue_command(
        &state.db,
        nid,
        Some(id),
        None,
        "pause",
        json!({ "fencing_token": tok, "reason": "user_pause" }),
        Some(user.id),
    )
    .await?;
    record_audit(
        &state.db,
        Some(pid),
        Some(user.id),
        Some(&user.username),
        extract_client_ip(&headers).as_deref(),
        "task.pause",
        "task",
        Some(id),
        json!({ "command_id": cmd_id }),
    )
    .await;
    Ok(Json(json!({ "ok": true, "status": "pausing", "command_id": cmd_id })))
}

async fn resume_task(
    State(state): State<AppState>,
    user: AuthUser,
    Path((pid, id)): Path<(i64, i64)>,
    headers: HeaderMap,
) -> ApiResult<Json<Value>> {
    require_resource_perm(&state.db, &user, pid, "task", id, "operate", "task:operate").await?;
    let _ = verify_task_in_project(&state, pid, id).await?;
    let (run_id, cmd_id) =
        start_realtime_task(&state.db, id, "resume", "realtime_session", Some(user.id), None)
            .await?;
    record_audit(
        &state.db,
        Some(pid),
        Some(user.id),
        Some(&user.username),
        extract_client_ip(&headers).as_deref(),
        "task.resume",
        "task",
        Some(id),
        json!({ "run_id": run_id }),
    )
    .await;
    Ok(Json(json!({ "ok": true, "run_id": run_id, "command_id": cmd_id })))
}

async fn stop_task(
    State(state): State<AppState>,
    user: AuthUser,
    Path((pid, id)): Path<(i64, i64)>,
    headers: HeaderMap,
) -> ApiResult<Json<Value>> {
    require_resource_perm(&state.db, &user, pid, "task", id, "operate", "task:operate").await?;
    let task = verify_task_in_project(&state, pid, id).await?;
    let old_tok = task.get_i64("fencing_token")?;
    let new_tok = old_tok + 1;
    let node_id = task.get_opt_i64("assigned_node_id")?;
    let now = now_iso();

    state
        .db
        .execute(
            "UPDATE agent_commands SET status = 'failed', message = '用户停止任务，取消待执行指令', updated_at = ? \
             WHERE task_id = ? AND status = 'pending' AND command_type != 'stop'",
            vec![now.clone().into(), id.into()],
        )
        .await?;

    close_open_realtime_runs(&state.db, id, "stopped", "用户手动停止").await?;
    state
        .db
        .execute(
            "UPDATE sync_tasks SET status = 'stopped', fencing_token = ?, lease_expires_at = NULL, updated_at = ? WHERE id = ?",
            vec![new_tok.into(), now.into(), id.into()],
        )
        .await?;

    let mut cmd_id: Option<i64> = None;
    if let Some(nid) = node_id {
        if let Ok(cid) = enqueue_command(
            &state.db,
            nid,
            Some(id),
            None,
            "stop",
            json!({ "fencing_token": old_tok }),
            Some(user.id),
        )
        .await
        {
            cmd_id = Some(cid);
        }
    }

    record_audit(
        &state.db,
        Some(pid),
        Some(user.id),
        Some(&user.username),
        extract_client_ip(&headers).as_deref(),
        "task.stop",
        "task",
        Some(id),
        json!({ "command_id": cmd_id }),
    )
    .await;
    Ok(Json(json!({ "ok": true, "status": "stopped", "command_id": cmd_id })))
}

async fn restart_task(
    State(state): State<AppState>,
    user: AuthUser,
    Path((pid, id)): Path<(i64, i64)>,
    headers: HeaderMap,
) -> ApiResult<Json<Value>> {
    require_resource_perm(&state.db, &user, pid, "task", id, "operate", "task:operate").await?;
    let _ = verify_task_in_project(&state, pid, id).await?;
    let (run_id, cmd_id) =
        start_realtime_task(&state.db, id, "restart", "realtime_session", Some(user.id), None)
            .await?;
    record_audit(
        &state.db,
        Some(pid),
        Some(user.id),
        Some(&user.username),
        extract_client_ip(&headers).as_deref(),
        "task.restart",
        "task",
        Some(id),
        json!({ "run_id": run_id }),
    )
    .await;
    Ok(Json(json!({ "ok": true, "run_id": run_id, "command_id": cmd_id })))
}

#[derive(Deserialize)]
struct AddTablesIn {
    tables: Vec<Value>,
}

async fn add_tables(
    State(state): State<AppState>,
    user: AuthUser,
    Path((pid, id)): Path<(i64, i64)>,
    headers: HeaderMap,
    Json(body): Json<AddTablesIn>,
) -> ApiResult<Json<Value>> {
    require_resource_perm(&state.db, &user, pid, "task", id, "operate", "task:operate").await?;
    let task = verify_task_in_project(&state, pid, id).await?;
    if task.get_str("source_engine")? != "mysql" {
        return Err(ApiError::unprocessable(
            "当前仅 MySQL 实时同步源支持运行中在线动态加表",
        ));
    }
    let node_id = task
        .get_opt_i64("assigned_node_id")?
        .ok_or_else(|| ApiError::conflict("任务未在运行中，请直接在任务配置中添加表后重启"))?;
    let cmd_id = enqueue_command(
        &state.db,
        node_id,
        Some(id),
        None,
        "reload_tables",
        json!({ "action": "add_tables", "tables": body.tables }),
        Some(user.id),
    )
    .await?;
    record_audit(
        &state.db,
        Some(pid),
        Some(user.id),
        Some(&user.username),
        extract_client_ip(&headers).as_deref(),
        "task.add_tables",
        "task",
        Some(id),
        json!({ "count": body.tables.len(), "command_id": cmd_id }),
    )
    .await;
    Ok(Json(json!({ "ok": true, "command_id": cmd_id })))
}

#[derive(Deserialize)]
struct TableActionIn {
    source_db: String,
    source_table: String,
}

async fn recover_table(
    State(state): State<AppState>,
    user: AuthUser,
    Path((pid, id)): Path<(i64, i64)>,
    Json(body): Json<TableActionIn>,
) -> ApiResult<Json<Value>> {
    require_resource_perm(&state.db, &user, pid, "task", id, "operate", "task:operate").await?;
    let task = verify_task_in_project(&state, pid, id).await?;
    let node_id = task
        .get_opt_i64("assigned_node_id")?
        .ok_or_else(|| ApiError::conflict("任务未分配运行节点"))?;
    let cmd_id = enqueue_command(
        &state.db,
        node_id,
        Some(id),
        None,
        "reload_tables",
        json!({
            "action": "recover_table",
            "source_db": body.source_db,
            "source_table": body.source_table,
        }),
        Some(user.id),
    )
    .await?;
    Ok(Json(json!({ "ok": true, "command_id": cmd_id })))
}

async fn resnapshot_table(
    State(state): State<AppState>,
    user: AuthUser,
    Path((pid, id)): Path<(i64, i64)>,
    Json(body): Json<TableActionIn>,
) -> ApiResult<Json<Value>> {
    require_resource_perm(&state.db, &user, pid, "task", id, "operate", "task:operate").await?;
    let task = verify_task_in_project(&state, pid, id).await?;
    let node_id = task
        .get_opt_i64("assigned_node_id")?
        .ok_or_else(|| ApiError::conflict("任务未分配运行节点"))?;
    let cmd_id = enqueue_command(
        &state.db,
        node_id,
        Some(id),
        None,
        "reload_tables",
        json!({
            "action": "resnapshot_table",
            "source_db": body.source_db,
            "source_table": body.source_table,
        }),
        Some(user.id),
    )
    .await?;
    Ok(Json(json!({ "ok": true, "command_id": cmd_id })))
}

#[derive(Deserialize, Default)]
struct ResetCheckpointIn {
    mode: Option<String>,
    timestamp_ms: Option<i64>,
    binlog_file: Option<String>,
    binlog_pos: Option<i64>,
    gtid_set: Option<String>,
    phase: Option<String>,
}

async fn reset_checkpoint(
    State(state): State<AppState>,
    user: AuthUser,
    Path((pid, id)): Path<(i64, i64)>,
    headers: HeaderMap,
    Json(body): Json<Option<ResetCheckpointIn>>,
) -> ApiResult<Json<Value>> {
    require_resource_perm(&state.db, &user, pid, "task", id, "operate", "task:operate").await?;
    let task = verify_task_in_project(&state, pid, id).await?;
    let st = task.get_str("status")?;
    if crate::services::orchestrator::is_active_realtime_status(&st)
        || st == "pausing"
        || st == "recovering"
    {
        return Err(ApiError::conflict("请先暂停或停止实时任务再重置断点位点"));
    }
    let body = body.unwrap_or_default();
    let src_engine = task.get_str("source_engine").unwrap_or_default();

    let (mode, phase, binlog_file, binlog_pos, gtid_set, timestamp_ms) =
        if let Some(m) = body.mode.as_deref() {
            match m {
                "initial" => ("initial".to_string(), "reset".to_string(), None, None, None, None),
                "latest_offset" => (
                    "latest_offset".to_string(),
                    "incremental".to_string(),
                    None,
                    None,
                    None,
                    None,
                ),
                "timestamp" => {
                    let ts = body.timestamp_ms.filter(|v| *v > 0).ok_or_else(|| {
                        ApiError::unprocessable("请输入有效的毫秒时间戳（> 0 的整数）")
                    })?;
                    (
                        "timestamp".to_string(),
                        "incremental".to_string(),
                        None,
                        None,
                        None,
                        Some(ts),
                    )
                }
                "specific_offset" => {
                    if src_engine != "mysql" {
                        return Err(ApiError::unprocessable(
                            "仅 MySQL 源引擎支持按 Binlog File + Position 重置位点",
                        ));
                    }
                    let file = body
                        .binlog_file
                        .map(|s| s.trim().to_string())
                        .filter(|s| !s.is_empty())
                        .ok_or_else(|| ApiError::unprocessable("请输入 Binlog 文件名"))?;
                    let pos = body.binlog_pos.filter(|v| *v >= 4).ok_or_else(|| {
                        ApiError::unprocessable("请输入有效的 Binlog Position（>= 4 的整数）")
                    })?;
                    (
                        "specific_offset".to_string(),
                        "incremental".to_string(),
                        Some(file),
                        Some(pos),
                        None,
                        None,
                    )
                }
                "gtid" => {
                    if src_engine != "mysql" {
                        return Err(ApiError::unprocessable(
                            "仅 MySQL 源引擎支持按 GTID 集合重置位点",
                        ));
                    }
                    let gtid = body
                        .gtid_set
                        .map(|s| s.trim().to_string())
                        .filter(|s| !s.is_empty())
                        .ok_or_else(|| ApiError::unprocessable("请输入 GTID 集合"))?;
                    (
                        "gtid".to_string(),
                        "incremental".to_string(),
                        None,
                        None,
                        Some(gtid),
                        None,
                    )
                }
                other => {
                    return Err(ApiError::unprocessable(format!(
                        "不支持的位点重置模式: {}",
                        other
                    )));
                }
            }
        } else {
            let phase = body.phase.unwrap_or_else(|| "reset".into());
            let inferred_mode = if phase == "reset" {
                "initial"
            } else if body.gtid_set.as_deref().is_some_and(|s| !s.trim().is_empty()) {
                "gtid"
            } else if body.binlog_file.as_deref().is_some_and(|s| !s.trim().is_empty()) {
                "specific_offset"
            } else if body.timestamp_ms.is_some_and(|v| v > 0) {
                "timestamp"
            } else {
                "latest_offset"
            };
            (
                inferred_mode.to_string(),
                phase,
                body.binlog_file,
                body.binlog_pos,
                body.gtid_set,
                body.timestamp_ms,
            )
        };

    let new_tok = task.get_i64("fencing_token")? + 1;
    let now = now_iso();
    let cp_json = json!({
        "task_id": id,
        "fencing_token": new_tok,
        "mode": mode,
        "phase": phase,
        "reset": phase == "reset",
        "reset_at": now,
        "timestamp_ms": timestamp_ms,
        "binlog": {
            "file": binlog_file,
            "pos": binlog_pos,
            "gtid_set": gtid_set,
        },
        "tables": {},
        "updated_at": now,
    });

    state
        .db
        .execute(
            "UPDATE sync_tasks SET fencing_token = ?, updated_at = ? WHERE id = ?",
            vec![new_tok.into(), now.clone().into(), id.into()],
        )
        .await?;

    let exists = state
        .db
        .fetch_optional(
            "SELECT id FROM sync_checkpoints WHERE task_id = ?",
            vec![id.into()],
        )
        .await?;
    if exists.is_some() {
        state
            .db
            .execute(
                "UPDATE sync_checkpoints SET fencing_token = ?, phase = ?, binlog_file = ?, binlog_pos = ?, gtid_set = ?, checkpoint_json = ?, updated_at = ? WHERE task_id = ?",
                vec![
                    new_tok.into(),
                    phase.clone().into(),
                    binlog_file.into(),
                    binlog_pos.into(),
                    gtid_set.into(),
                    serde_json::to_string(&cp_json)?.into(),
                    now.into(),
                    id.into(),
                ],
            )
            .await?;
    } else {
        state
            .db
            .execute(
                "INSERT INTO sync_checkpoints (task_id, fencing_token, phase, binlog_file, binlog_pos, gtid_set, checkpoint_json, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                vec![
                    id.into(),
                    new_tok.into(),
                    phase.clone().into(),
                    binlog_file.into(),
                    binlog_pos.into(),
                    gtid_set.into(),
                    serde_json::to_string(&cp_json)?.into(),
                    now.into(),
                ],
            )
            .await?;
    }

    let _ = state
        .db
        .execute(
            "DELETE FROM sync_table_statuses WHERE task_id = ?",
            vec![id.into()],
        )
        .await;

    record_audit(
        &state.db,
        Some(pid),
        Some(user.id),
        Some(&user.username),
        extract_client_ip(&headers).as_deref(),
        "task.reset_checkpoint",
        "task",
        Some(id),
        json!({ "mode": mode, "phase": phase }),
    )
    .await;

    Ok(Json(json!({ "ok": true, "fencing_token": new_tok, "mode": mode })))
}

#[derive(Deserialize, Default)]
struct ReconcileIn {
    mode: Option<String>,
}

async fn trigger_reconcile(
    State(state): State<AppState>,
    user: AuthUser,
    Path((pid, id)): Path<(i64, i64)>,
    Json(body): Json<Option<ReconcileIn>>,
) -> ApiResult<Json<Value>> {
    require_resource_perm(&state.db, &user, pid, "task", id, "operate", "task:operate").await?;
    let task = verify_task_in_project(&state, pid, id).await?;
    let rg_id = task.get_opt_i64("resource_group_id")?;
    let node_id = match task.get_opt_i64("assigned_node_id")? {
        Some(nid) => nid,
        None => select_best_node(&state.db, rg_id, None)
            .await?
            .ok_or_else(|| ApiError::conflict("暂无在线执行节点可用于执行对账"))?,
    };
    let mode = body
        .and_then(|b| b.mode)
        .unwrap_or_else(|| "row_count".into());
    let now = now_iso();
    let job_id = state
        .db
        .insert_returning_id(
            "INSERT INTO sync_reconcile_jobs (task_id, trigger_type, mode, status, started_at) VALUES (?, 'manual', ?, 'running', ?)",
            vec![id.into(), mode.clone().into(), now.into()],
        )
        .await?;
    let cmd_id = enqueue_command(
        &state.db,
        node_id,
        Some(id),
        None,
        "reconcile",
        json!({ "reconcile_job_id": job_id, "mode": mode }),
        Some(user.id),
    )
    .await?;
    Ok(Json(json!({
        "ok": true,
        "reconcile_job_id": job_id,
        "command_id": cmd_id,
    })))
}

#[derive(Deserialize)]
struct RepairDiffIn {
    source_db: String,
    source_table: String,
    target_db: String,
    target_table: String,
    pk_columns: Vec<String>,
    diff_keys: Vec<String>,
}

async fn repair_reconcile_diff(
    State(state): State<AppState>,
    user: AuthUser,
    Path((pid, id)): Path<(i64, i64)>,
    headers: HeaderMap,
    Json(body): Json<RepairDiffIn>,
) -> ApiResult<Json<Value>> {
    require_resource_perm(&state.db, &user, pid, "task", id, "operate", "task:operate").await?;
    let task = verify_task_in_project(&state, pid, id).await?;
    let (src_spec, _) = crate::services::catalog::load_data_source_spec(
        &state.db,
        &state.crypto,
        task.get_i64("source_ds_id")?,
        Some(pid),
    )
    .await?;
    let (tgt_spec, _) = crate::services::catalog::load_data_source_spec(
        &state.db,
        &state.crypto,
        task.get_i64("target_ds_id")?,
        Some(pid),
    )
    .await?;
    let outcome = rustcdc_engine::run_diff_repair(
        &src_spec,
        &tgt_spec,
        &body.source_db,
        &body.source_table,
        &body.target_db,
        &body.target_table,
        &body.pk_columns,
        &body.diff_keys,
        &rustcdc_protocol::EffectiveAdvancedParams::default(),
    )
    .await
    .map_err(|e| ApiError::bad_request(format!("差异数据修复失败: {}", e)))?;

    record_audit(
        &state.db,
        Some(pid),
        Some(user.id),
        Some(&user.username),
        extract_client_ip(&headers).as_deref(),
        "task.reconcile.repair",
        "task",
        Some(id),
        serde_json::to_value(&outcome)?,
    )
    .await;
    Ok(Json(serde_json::to_value(outcome)?))
}

#[derive(Deserialize, Default)]
struct RunNowIn {
    biz_date: Option<String>,
}

async fn run_offline_now(
    State(state): State<AppState>,
    user: AuthUser,
    Path((pid, id)): Path<(i64, i64)>,
    headers: HeaderMap,
    Json(body): Json<Option<RunNowIn>>,
) -> ApiResult<Json<Value>> {
    require_resource_perm(&state.db, &user, pid, "task", id, "operate", "task:operate").await?;
    let _ = verify_task_in_project(&state, pid, id).await?;
    let biz_date = body
        .and_then(|b| b.biz_date)
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| Utc::now().format("%Y-%m-%d").to_string());
    let (run_id, cmd_id) = trigger_offline_run(
        &state.db,
        id,
        "manual",
        &biz_date,
        Some(now_iso()),
        0,
        None,
        Some(user.id),
    )
    .await?;
    record_audit(
        &state.db,
        Some(pid),
        Some(user.id),
        Some(&user.username),
        extract_client_ip(&headers).as_deref(),
        "task.run_now",
        "task",
        Some(id),
        json!({ "run_id": run_id, "biz_date": biz_date }),
    )
    .await;
    Ok(Json(json!({ "ok": true, "run_id": run_id, "command_id": cmd_id })))
}

#[derive(Deserialize)]
struct BackfillIn {
    start_date: String,
    end_date: String,
}

async fn backfill_offline(
    State(state): State<AppState>,
    user: AuthUser,
    Path((pid, id)): Path<(i64, i64)>,
    headers: HeaderMap,
    Json(body): Json<BackfillIn>,
) -> ApiResult<Json<Value>> {
    require_resource_perm(&state.db, &user, pid, "task", id, "operate", "task:operate").await?;
    let task = verify_task_in_project(&state, pid, id).await?;
    let sched = task.get_json("schedule_json");
    let occurrences = expand_backfill_occurrences(&sched, &body.start_date, &body.end_date, 200)
        .map_err(|e| ApiError::unprocessable(e.to_string()))?;
    let mut run_ids = Vec::with_capacity(occurrences.len());
    for (biz_date, dt) in occurrences {
        let sf = dt.to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
        let (rid, _) = trigger_offline_run(
            &state.db,
            id,
            "backfill",
            &biz_date,
            Some(sf),
            0,
            None,
            Some(user.id),
        )
        .await?;
        run_ids.push(rid);
    }
    record_audit(
        &state.db,
        Some(pid),
        Some(user.id),
        Some(&user.username),
        extract_client_ip(&headers).as_deref(),
        "task.backfill",
        "task",
        Some(id),
        json!({ "start_date": body.start_date, "end_date": body.end_date, "run_count": run_ids.len() }),
    )
    .await;
    Ok(Json(json!({ "ok": true, "run_ids": run_ids, "count": run_ids.len() })))
}
