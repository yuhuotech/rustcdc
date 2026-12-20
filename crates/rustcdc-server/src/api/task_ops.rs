use crate::api::middleware::{extract_client_ip, require_resource_perm};
use crate::db::{iso_before_secs, now_iso};
use crate::domain::cron_sched::{expand_backfill_occurrences, shanghai_today_biz_date};
use crate::domain::rbac::AuthUser;
use crate::error::{ApiError, ApiResult};
use crate::services::audit::record_audit;
use crate::services::orchestrator::{
    close_open_realtime_runs, enqueue_command, enqueue_pending_offline_run,
    is_active_realtime_status, is_node_reachable_row, select_best_node, start_realtime_task,
    trigger_offline_run, trigger_offline_run_on_node, NODE_HEARTBEAT_TIMEOUT_SECS,
};
use crate::AppState;
use axum::{
    extract::{Path, State},
    http::HeaderMap,
    routing::post,
    Json, Router,
};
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
            "/projects/{pid}/tasks/{id}/reconcile/diff-detail",
            post(inspect_reconcile_diff_detail),
        )
        .route(
            "/projects/{pid}/tasks/{id}/reconcile/repair",
            post(repair_reconcile_diff),
        )
        .route(
            "/projects/{pid}/tasks/{id}/precheck",
            post(precheck_task),
        )
        .route(
            "/projects/{pid}/tasks/{id}/dirty-records/{dirty_id}/replay",
            post(replay_dirty_record),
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

fn effective_task_config_json(task: &crate::db::DbRow) -> Value {
    task.get_opt_str("published_config_json")
        .ok()
        .flatten()
        .and_then(|s| serde_json::from_str::<Value>(&s).ok())
        .unwrap_or_else(|| task.get_json("config_json"))
}

fn effective_task_schedule_json(task: &crate::db::DbRow) -> Value {
    task.get_opt_str("published_schedule_json")
        .ok()
        .flatten()
        .and_then(|s| serde_json::from_str::<Value>(&s).ok())
        .unwrap_or_else(|| task.get_json("schedule_json"))
}

fn require_active_realtime_node(task: &crate::db::DbRow, err_msg: &str) -> ApiResult<i64> {
    if task.get_str("sync_mode")? != "realtime" {
        return Err(ApiError::bad_request("仅实时同步任务支持该操作"));
    }
    let status = task.get_str("status")?;
    if !is_active_realtime_status(&status) && status != "recovering" {
        return Err(ApiError::conflict(err_msg));
    }
    task.get_opt_i64("assigned_node_id")?
        .ok_or_else(|| ApiError::conflict("任务未分配运行节点"))
}

fn matches_realtime_source_scope_any_ds(
    source_cfg: &rustcdc_protocol::RealtimeSourceConfig,
    source_db: &str,
    source_table: &str,
    include_extra_ds: bool,
) -> ApiResult<bool> {
    let primary_matcher = rustcdc_schema::CompiledScopeMatcher::try_from_config(source_cfg)
        .map_err(|e| ApiError::bad_request(format!("任务源表匹配规则无效: {}", e)))?;
    if primary_matcher.matches(source_db, source_table) {
        return Ok(true);
    }
    if include_extra_ds {
        for extra_ds_id in &source_cfg.extra_data_source_ids {
            let mut cloned = source_cfg.clone();
            cloned.data_source_id = *extra_ds_id;
            let m = rustcdc_schema::CompiledScopeMatcher::try_from_config(&cloned)
                .map_err(|e| ApiError::bad_request(format!("任务源表匹配规则无效: {}", e)))?;
            if m.matches(source_db, source_table) {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

/// Validates that `(source_db, source_table)` belongs to the task's configured scope
/// and that `(target_db, target_table)` matches the authoritative target mapping.
fn validate_task_reconcile_table_pair(
    task: &crate::db::DbRow,
    source_db: &str,
    source_table: &str,
    target_db: &str,
    target_table: &str,
) -> ApiResult<()> {
    let sdb = source_db.trim();
    let stbl = source_table.trim();
    let tdb = target_db.trim();
    let ttbl = target_table.trim();
    if sdb.is_empty() || stbl.is_empty() || tdb.is_empty() || ttbl.is_empty() {
        return Err(ApiError::bad_request("源表和目标表名均不能为空"));
    }

    let sync_mode = task.get_str("sync_mode")?;
    let cfg_val = effective_task_config_json(task);
    let (expected_tdb, expected_ttbl) = if sync_mode == "realtime" {
        let rt_cfg: rustcdc_protocol::RealtimeTaskConfig = serde_json::from_value(cfg_val)
            .map_err(|e| ApiError::bad_request(format!("解析实时任务配置失败: {}", e)))?;
        if !matches_realtime_source_scope_any_ds(&rt_cfg.source, sdb, stbl, false)? {
            return Err(ApiError::forbidden(format!(
                "源表 {}.{} 不在该任务的同步范围配置内",
                sdb, stbl
            )));
        }
        rustcdc_schema::resolve_target_names(sdb, stbl, &rt_cfg.target)
    } else {
        let off_cfg: rustcdc_protocol::OfflineTaskConfig = serde_json::from_value(cfg_val)
            .map_err(|e| ApiError::bad_request(format!("解析离线任务配置失败: {}", e)))?;
        if off_cfg
            .source
            .custom_sql
            .as_deref()
            .is_some_and(|s| !s.trim().is_empty())
        {
            return Err(ApiError::forbidden(
                "自定义 SQL 离线任务不支持按任意源表执行对账或修复",
            ));
        }
        let pairs = rustcdc_connector_api::split_util::expand_db_table_patterns(
            &off_cfg.source.database,
            &off_cfg.source.table,
        )
        .map_err(|e| ApiError::bad_request(format!("解析离线源表范围失败: {}", e)))?;
        let matched = pairs
            .iter()
            .any(|(d, t)| d.eq_ignore_ascii_case(sdb) && t.eq_ignore_ascii_case(stbl));
        if !matched {
            return Err(ApiError::forbidden(format!(
                "源表 {}.{} 不在该任务的同步范围配置内",
                sdb, stbl
            )));
        }
        (off_cfg.target.database, off_cfg.target.table)
    };

    if tdb != expected_tdb || ttbl != expected_ttbl {
        return Err(ApiError::forbidden(format!(
            "目标表 {}.{} 与任务映射目标 {}.{} 不一致",
            tdb, ttbl, expected_tdb, expected_ttbl
        )));
    }
    Ok(())
}

/// Resolves the authoritative target table for dirty record replay from the task config
/// and rejects any client-supplied override that does not match.
fn resolve_and_validate_dirty_replay_target(
    task: &crate::db::DbRow,
    source_db: &str,
    source_table: &str,
    req_target_db: Option<&str>,
    req_target_table: Option<&str>,
) -> ApiResult<(String, String)> {
    let sync_mode = task.get_str("sync_mode")?;
    let cfg_val = effective_task_config_json(task);

    let (expected_tdb, expected_ttbl) = if sync_mode == "realtime" {
        let sdb = source_db.trim();
        let stbl = source_table.trim();
        if sdb.is_empty() || stbl.is_empty() {
            return Err(ApiError::forbidden("脏数据记录缺少合法的源库或源表标识"));
        }
        let rt_cfg: rustcdc_protocol::RealtimeTaskConfig = serde_json::from_value(cfg_val)
            .map_err(|e| ApiError::bad_request(format!("解析实时任务配置失败: {}", e)))?;
        if !matches_realtime_source_scope_any_ds(&rt_cfg.source, sdb, stbl, true)? {
            return Err(ApiError::forbidden(format!(
                "脏数据记录源表 {}.{} 不在该任务的同步范围配置内",
                sdb, stbl
            )));
        }
        rustcdc_schema::resolve_target_names(sdb, stbl, &rt_cfg.target)
    } else {
        let off_cfg: rustcdc_protocol::OfflineTaskConfig = serde_json::from_value(cfg_val)
            .map_err(|e| ApiError::bad_request(format!("解析离线任务配置失败: {}", e)))?;
        if !off_cfg
            .source
            .custom_sql
            .as_deref()
            .is_some_and(|s| !s.trim().is_empty())
        {
            let sdb = source_db.trim();
            let stbl = source_table.trim();
            let pairs = rustcdc_connector_api::split_util::expand_db_table_patterns(
                &off_cfg.source.database,
                &off_cfg.source.table,
            )
            .map_err(|e| ApiError::bad_request(format!("解析离线源表范围失败: {}", e)))?;
            let matched = pairs
                .iter()
                .any(|(d, t)| d.eq_ignore_ascii_case(sdb) && t.eq_ignore_ascii_case(stbl));
            if !matched {
                return Err(ApiError::forbidden(format!(
                    "脏数据记录源表 {}.{} 不在该任务的同步范围配置内",
                    sdb, stbl
                )));
            }
        }
        (off_cfg.target.database, off_cfg.target.table)
    };

    if let Some(tdb) = req_target_db.map(str::trim).filter(|s| !s.is_empty()) {
        if tdb != expected_tdb {
            return Err(ApiError::forbidden(format!(
                "禁止重放写入任务配置之外的目标库: {}",
                tdb
            )));
        }
    }
    if let Some(ttbl) = req_target_table.map(str::trim).filter(|s| !s.is_empty()) {
        if ttbl != expected_ttbl {
            return Err(ApiError::forbidden(format!(
                "禁止重放写入任务配置之外的目标表: {}",
                ttbl
            )));
        }
    }

    Ok((expected_tdb, expected_ttbl))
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
        state
            .db
            .execute(
                "UPDATE sync_tasks SET status = 'paused', fencing_token = fencing_token + 1, lease_expires_at = NULL, updated_at = ? WHERE id = ?",
                vec![now.into(), id.into()],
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
    let node_id = task.get_opt_i64("assigned_node_id")?;
    let now = now_iso();

    let active_runs = state
        .db
        .fetch_all(
            "SELECT id, node_id, fencing_token FROM sync_runs \
             WHERE task_id = ? AND status IN ('pending', 'starting', 'running', 'running_snapshot', 'running_incremental')",
            vec![id.into()],
        )
        .await?;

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
            "UPDATE sync_runs SET status = 'stopped', error_summary = COALESCE(error_summary, '用户手动停止'), finished_at = ?, updated_at = ? \
             WHERE task_id = ? AND status = 'retry_waiting'",
            vec![now.clone().into(), now.clone().into(), id.into()],
        )
        .await?;
    state
        .db
        .execute(
            "UPDATE sync_tasks SET status = 'stopped', fencing_token = fencing_token + 1, lease_expires_at = NULL, next_run_at = NULL, updated_at = ? WHERE id = ?",
            vec![now.into(), id.into()],
        )
        .await?;

    let mut cmd_id: Option<i64> = None;
    let mut signaled_assigned_node = false;
    for r in &active_runs {
        if let Some(rnid) = r.get_opt_i64("node_id")? {
            let rid = r.get_i64("id")?;
            let rtok = r.get_i64("fencing_token").unwrap_or(old_tok);
            if node_id == Some(rnid) && rtok == old_tok {
                signaled_assigned_node = true;
            }
            if let Ok(cid) = enqueue_command(
                &state.db,
                rnid,
                Some(id),
                Some(rid),
                "stop",
                json!({ "fencing_token": rtok, "run_id": rid }),
                Some(user.id),
            )
            .await
            {
                if cmd_id.is_none() {
                    cmd_id = Some(cid);
                }
            }
        }
    }
    if let Some(nid) = node_id {
        if !signaled_assigned_node {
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
                if cmd_id.is_none() {
                    cmd_id = Some(cid);
                }
            }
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
    let src_eng = task.get_str("source_engine")?;
    if src_eng != "mysql" && src_eng != "oceanbase" {
        return Err(ApiError::unprocessable(
            "当前仅 MySQL / OceanBase 实时同步源支持运行中在线动态加表",
        ));
    }
    let node_id = require_active_realtime_node(
        &task,
        "任务未在运行中，请直接在任务配置中添加表后重启",
    )?;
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
    let node_id = require_active_realtime_node(&task, "任务未在运行中，无法执行在线单表恢复")?;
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
    let node_id = require_active_realtime_node(&task, "任务未在运行中，无法执行在线单表重采")?;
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
                    if src_engine != "mysql" && src_engine != "oceanbase" {
                        return Err(ApiError::unprocessable(
                            "仅 MySQL / OceanBase 源引擎支持按 Binlog File + Position 重置位点",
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
                    if src_engine != "mysql" && src_engine != "oceanbase" {
                        return Err(ApiError::unprocessable(
                            "仅 MySQL / OceanBase 源引擎支持按 GTID 集合重置位点",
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

    let old_tok = task.get_i64("fencing_token")?;
    let new_tok = old_tok + 1;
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

    let bumped = state
        .db
        .execute(
            "UPDATE sync_tasks SET fencing_token = fencing_token + 1, updated_at = ? \
             WHERE id = ? AND fencing_token = ? \
               AND status NOT IN ('starting', 'running', 'running_snapshot', 'running_incremental', 'pausing', 'recovering')",
            vec![now.clone().into(), id.into(), old_tok.into()],
        )
        .await?;
    if bumped != 1 {
        return Err(ApiError::conflict("任务状态或位点已变更，请确认任务已停止/暂停后重试"));
    }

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
    let assigned_online_node = if let Some(nid) = task.get_opt_i64("assigned_node_id")? {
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
    let node_id = match assigned_online_node {
        Some(nid) => nid,
        None => select_best_node(&state.db, Some(pid), rg_id, None)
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
            "INSERT INTO sync_reconcile_jobs (task_id, trigger_type, mode, status, details_json, started_at) VALUES (?, 'manual', ?, 'running', '[]', ?)",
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
struct DiffDetailIn {
    source_db: String,
    source_table: String,
    target_db: String,
    target_table: String,
    #[serde(default)]
    pk_columns: Vec<String>,
    diff_keys: Vec<String>,
}

async fn resolve_effective_reconcile_pks(
    task: &crate::db::DbRow,
    src_spec: &rustcdc_protocol::DataSourceSpec,
    source_db: &str,
    source_table: &str,
    requested_pks: &[String],
    adv: &rustcdc_protocol::EffectiveAdvancedParams,
) -> Vec<String> {
    let cleaned: Vec<String> = requested_pks
        .iter()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect();
    if !cleaned.is_empty() {
        return cleaned;
    }
    let cfg_str = task
        .get_opt_str("published_config_json")
        .ok()
        .flatten()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| task.get_str("config_json").unwrap_or_else(|_| "{}".into()));
    if let Ok(cfg) = serde_json::from_str::<Value>(&cfg_str) {
        if let Some(arr) = cfg.pointer("/reconcile/table_overrides").and_then(|v| v.as_array()) {
            for ov in arr {
                let sdb = ov.get("source_db").and_then(|v| v.as_str()).unwrap_or("");
                let stbl = ov.get("source_table").and_then(|v| v.as_str()).unwrap_or("");
                if sdb.eq_ignore_ascii_case(source_db) && stbl.eq_ignore_ascii_case(source_table) {
                    if let Some(pks) = ov.get("sync_primary_keys").and_then(|v| v.as_array()) {
                        let out: Vec<String> = pks
                            .iter()
                            .filter_map(|v| v.as_str().map(str::trim).filter(|s| !s.is_empty()).map(String::from))
                            .collect();
                        if !out.is_empty() {
                            return out;
                        }
                    }
                }
            }
        }
        if let Some(arr) = cfg.pointer("/target/table_overrides").and_then(|v| v.as_array()) {
            for ov in arr {
                let sdb = ov.get("source_db").and_then(|v| v.as_str()).unwrap_or("");
                let stbl = ov.get("source_table").and_then(|v| v.as_str()).unwrap_or("");
                if sdb.eq_ignore_ascii_case(source_db) && stbl.eq_ignore_ascii_case(source_table) {
                    if let Some(pks) = ov.get("custom_primary_keys").and_then(|v| v.as_array()) {
                        let out: Vec<String> = pks
                            .iter()
                            .filter_map(|v| v.as_str().map(str::trim).filter(|s| !s.is_empty()).map(String::from))
                            .collect();
                        if !out.is_empty() {
                            return out;
                        }
                    }
                }
            }
        }
    }
    let reg = rustcdc_engine::build_default_registry();
    if let Ok(factory) = reg.get(src_spec.engine_type) {
        if let Ok(cat) = factory.create_catalog(src_spec, adv) {
            if let Ok(schema) = cat
                .introspect_schema(&rustcdc_protocol::ResourceId::new(source_db, source_table))
                .await
            {
                if !schema.primary_keys.is_empty() {
                    return schema.primary_keys;
                }
            }
        }
    }
    Vec::new()
}

fn build_diff_repair_transform_context(
    task: &crate::db::DbRow,
    src_ds_id: i64,
    source_db: &str,
    source_table: &str,
) -> Option<rustcdc_engine::DiffRepairTransformContext> {
    let cfg_str = task
        .get_opt_str("published_config_json")
        .ok()
        .flatten()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| task.get_str("config_json").unwrap_or_else(|_| "{}".into()));
    let sync_mode = task.get_str("sync_mode").unwrap_or_default();
    if sync_mode == "realtime" {
        let rt: rustcdc_protocol::RealtimeTaskConfig = serde_json::from_str(&cfg_str).ok()?;
        let ov = rt.target.table_overrides.iter().find(|o| {
            o.source_db.eq_ignore_ascii_case(source_db)
                && o.source_table.eq_ignore_ascii_case(source_table)
        });
        let field_mappings = ov
            .filter(|o| !o.field_mappings.is_empty())
            .map(|o| o.field_mappings.clone())
            .unwrap_or_else(|| rt.target.field_mappings.clone());
        let excluded_columns = ov.map(|o| o.excluded_columns.clone()).unwrap_or_default();
        let where_filter = ov.and_then(|o| o.where_filter.clone());
        return Some(rustcdc_engine::DiffRepairTransformContext {
            source_ds_id: Some(src_ds_id),
            case_strategy: rt.target.case_strategy,
            excluded_columns,
            field_mappings,
            system_metadata: rt.target.system_metadata,
            where_filter,
            timezone: rt.source.timezone,
        });
    }
    if sync_mode == "offline" {
        let off: rustcdc_protocol::OfflineTaskConfig = serde_json::from_str(&cfg_str).ok()?;
        let tz = off
            .source
            .advanced_params
            .get("timezone")
            .or_else(|| off.source.advanced_params.get("server-time-zone"))
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "Asia/Shanghai".to_string());
        return Some(rustcdc_engine::DiffRepairTransformContext {
            source_ds_id: Some(src_ds_id),
            case_strategy: rustcdc_protocol::CaseStrategy::KeepSource,
            excluded_columns: Vec::new(),
            field_mappings: off.field_mappings,
            system_metadata: rustcdc_protocol::SystemMetadataConfig::default(),
            where_filter: off.source.row_filter,
            timezone: tz,
        });
    }
    None
}

async fn inspect_reconcile_diff_detail(
    State(state): State<AppState>,
    user: AuthUser,
    Path((pid, id)): Path<(i64, i64)>,
    Json(body): Json<DiffDetailIn>,
) -> ApiResult<Json<Value>> {
    require_resource_perm(&state.db, &user, pid, "task", id, "read", "task:read").await?;
    let task = verify_task_in_project(&state, pid, id).await?;
    validate_task_reconcile_table_pair(
        &task,
        &body.source_db,
        &body.source_table,
        &body.target_db,
        &body.target_table,
    )?;
    let src_ds_id = task
        .get_opt_i64("published_source_ds_id")?
        .unwrap_or(task.get_i64("source_ds_id")?);
    let tgt_ds_id = task
        .get_opt_i64("published_target_ds_id")?
        .unwrap_or(task.get_i64("target_ds_id")?);
    require_resource_perm(
        &state.db,
        &user,
        pid,
        "datasource",
        src_ds_id,
        "read",
        "datasource:read",
    )
    .await?;
    require_resource_perm(
        &state.db,
        &user,
        pid,
        "datasource",
        tgt_ds_id,
        "read",
        "datasource:read",
    )
    .await?;
    let (src_spec, _) = crate::services::catalog::load_data_source_spec(
        &state.db,
        &state.crypto,
        src_ds_id,
        Some(pid),
    )
    .await?;
    let (tgt_spec, _) = crate::services::catalog::load_data_source_spec(
        &state.db,
        &state.crypto,
        tgt_ds_id,
        Some(pid),
    )
    .await?;
    crate::api::datasources::validate_loaded_file_spec_access(&state, &user, &src_spec)?;
    crate::api::datasources::validate_loaded_file_spec_access(&state, &user, &tgt_spec)?;
    let adv = rustcdc_protocol::EffectiveAdvancedParams::default();
    let eff_pks = resolve_effective_reconcile_pks(
        &task,
        &src_spec,
        &body.source_db,
        &body.source_table,
        &body.pk_columns,
        &adv,
    )
    .await;
    let items = rustcdc_engine::inspect_reconcile_key_diff(
        &src_spec,
        &tgt_spec,
        &body.source_db,
        &body.source_table,
        &body.target_db,
        &body.target_table,
        &eff_pks,
        &body.diff_keys,
        &adv,
    )
    .await
    .map_err(|e| ApiError::bad_request(format!("读取差异字段明细失败: {}", e)))?;
    Ok(Json(json!({ "items": items, "pk_columns": eff_pks })))
}

#[derive(Deserialize)]
struct RepairDiffIn {
    source_db: String,
    source_table: String,
    target_db: String,
    target_table: String,
    #[serde(default)]
    pk_columns: Vec<String>,
    diff_keys: Vec<String>,
    #[serde(default)]
    allow_reverse_delete: bool,
    max_rows: Option<usize>,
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
    validate_task_reconcile_table_pair(
        &task,
        &body.source_db,
        &body.source_table,
        &body.target_db,
        &body.target_table,
    )?;
    let src_ds_id = task
        .get_opt_i64("published_source_ds_id")?
        .unwrap_or(task.get_i64("source_ds_id")?);
    let tgt_ds_id = task
        .get_opt_i64("published_target_ds_id")?
        .unwrap_or(task.get_i64("target_ds_id")?);
    require_resource_perm(
        &state.db,
        &user,
        pid,
        "datasource",
        src_ds_id,
        "read",
        "datasource:read",
    )
    .await?;
    require_resource_perm(
        &state.db,
        &user,
        pid,
        "datasource",
        tgt_ds_id,
        "read",
        "datasource:read",
    )
    .await?;
    let (src_spec, _) = crate::services::catalog::load_data_source_spec(
        &state.db,
        &state.crypto,
        src_ds_id,
        Some(pid),
    )
    .await?;
    let (tgt_spec, _) = crate::services::catalog::load_data_source_spec(
        &state.db,
        &state.crypto,
        tgt_ds_id,
        Some(pid),
    )
    .await?;
    crate::api::datasources::validate_loaded_file_spec_access(&state, &user, &src_spec)?;
    crate::api::datasources::validate_loaded_file_spec_access(&state, &user, &tgt_spec)?;
    let adv = rustcdc_protocol::EffectiveAdvancedParams::default();
    let eff_pks = resolve_effective_reconcile_pks(
        &task,
        &src_spec,
        &body.source_db,
        &body.source_table,
        &body.pk_columns,
        &adv,
    )
    .await;
    let transform_ctx =
        build_diff_repair_transform_context(&task, src_ds_id, &body.source_db, &body.source_table);
    let max_rows = body.max_rows.unwrap_or(100).clamp(1, 500);
    let outcome = rustcdc_engine::run_diff_repair_with_context(
        &src_spec,
        &tgt_spec,
        &body.source_db,
        &body.source_table,
        &body.target_db,
        &body.target_table,
        &eff_pks,
        &body.diff_keys,
        &adv,
        body.allow_reverse_delete,
        max_rows,
        transform_ctx.as_ref(),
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
        json!({
            "outcome": &outcome,
            "allow_reverse_delete": body.allow_reverse_delete,
            "max_rows": max_rows,
        }),
    )
    .await;
    Ok(Json(serde_json::to_value(outcome)?))
}

async fn precheck_task(
    State(state): State<AppState>,
    user: AuthUser,
    Path((pid, id)): Path<(i64, i64)>,
) -> ApiResult<Json<Value>> {
    require_resource_perm(&state.db, &user, pid, "task", id, "read", "task:read").await?;
    let task = verify_task_in_project(&state, pid, id).await?;
    let sync_mode = task.get_str("sync_mode")?;
    let src_ds_id = task.get_i64("source_ds_id")?;
    let tgt_ds_id = task.get_i64("target_ds_id")?;
    require_resource_perm(
        &state.db,
        &user,
        pid,
        "datasource",
        src_ds_id,
        "read",
        "datasource:read",
    )
    .await?;
    require_resource_perm(
        &state.db,
        &user,
        pid,
        "datasource",
        tgt_ds_id,
        "read",
        "datasource:read",
    )
    .await?;
    let (src_spec, _) = crate::services::catalog::load_data_source_spec(
        &state.db,
        &state.crypto,
        src_ds_id,
        Some(pid),
    )
    .await?;
    let (tgt_spec, _) = crate::services::catalog::load_data_source_spec(
        &state.db,
        &state.crypto,
        tgt_ds_id,
        Some(pid),
    )
    .await?;
    crate::api::datasources::validate_loaded_file_spec_access(&state, &user, &src_spec)?;
    crate::api::datasources::validate_loaded_file_spec_access(&state, &user, &tgt_spec)?;

    let reg = rustcdc_engine::build_default_registry();
    let adv = rustcdc_protocol::EffectiveAdvancedParams::default();
    let src_cat = reg
        .get(src_spec.engine_type)
        .map_err(|e| ApiError::bad_request(format!("源连接器不可用: {}", e)))?
        .create_catalog(&src_spec, &adv)
        .map_err(|e| ApiError::bad_request(format!("初始化源目录客户端失败: {}", e)))?;
    let tgt_cat = reg
        .get(tgt_spec.engine_type)
        .map_err(|e| ApiError::bad_request(format!("目标连接器不可用: {}", e)))?
        .create_catalog(&tgt_spec, &adv)
        .map_err(|e| ApiError::bad_request(format!("初始化目标目录客户端失败: {}", e)))?;

    struct PrecheckEntry {
        label: String,
        src_schema: rustcdc_schema::TableSchema,
        tgt_schema: Option<rustcdc_schema::TableSchema>,
        field_mappings: Vec<rustcdc_protocol::FieldMappingItem>,
        excluded_columns: Vec<String>,
        case_strategy: rustcdc_protocol::CaseStrategy,
        is_realtime: bool,
        allow_update_or_delete: bool,
    }

    let mut extra_items: Vec<rustcdc_protocol::TaskPrecheckItem> = Vec::new();
    let mut table_entries: Vec<PrecheckEntry> = Vec::new();

    if sync_mode == "realtime" {
        let rt_cfg: rustcdc_protocol::RealtimeTaskConfig =
            serde_json::from_value(task.get_json("config_json"))
                .map_err(|e| ApiError::bad_request(format!("解析实时任务配置失败: {}", e)))?;
        let mut pairs: Vec<(String, String)> = rt_cfg
            .source
            .selected_tables
            .iter()
            .map(|t| (t.database.clone(), t.table.clone()))
            .collect();
        if pairs.is_empty() && !rt_cfg.source.database_rules.is_empty() {
            for rule in &rt_cfg.source.database_rules {
                if pairs.len() >= 50 {
                    break;
                }
                if let Ok(tbls) = src_cat.list_resources(&rule.database).await {
                    for tbl in tbls {
                        if pairs.len() >= 50 {
                            break;
                        }
                        pairs.push((rule.database.clone(), tbl));
                    }
                }
            }
        }
        let allow_upd_del = !rt_cfg
            .source
            .filtered_ops
            .contains(&rustcdc_protocol::DmlOp::Update)
            || !rt_cfg
                .source
                .filtered_ops
                .contains(&rustcdc_protocol::DmlOp::Delete);
        for (sdb, stbl) in pairs.into_iter().take(50) {
            let ov = rt_cfg
                .target
                .table_overrides
                .iter()
                .find(|o| o.source_db == sdb && o.source_table == stbl);
            if let Some(csql) = ov.and_then(|o| o.custom_sql.as_deref()).filter(|s| !s.trim().is_empty()) {
                if let Err(err) =
                    rustcdc_engine::validate_readonly_custom_sql(csql, src_spec.engine_type)
                {
                    extra_items.push(rustcdc_protocol::TaskPrecheckItem {
                        code: "PC101".into(),
                        severity: rustcdc_protocol::TaskPrecheckSeverity::Error,
                        table: format!("{}.{}", sdb, stbl),
                        column: None,
                        message: format!("自定义 SQL 校验失败: {}", err),
                        suggestion: Some("仅允许单条只读 SELECT / WITH 查询语句，禁止包含 DML/DDL".into()),
                    });
                }
            }
            let (tdb, ttbl) = rustcdc_schema::resolve_target_names(&sdb, &stbl, &rt_cfg.target);
            let src_schema = match src_cat
                .introspect_schema(&rustcdc_protocol::ResourceId::new(&sdb, &stbl))
                .await
            {
                Ok(s) => s,
                Err(e) => {
                    extra_items.push(rustcdc_protocol::TaskPrecheckItem {
                        code: "PC104".into(),
                        severity: rustcdc_protocol::TaskPrecheckSeverity::Error,
                        table: format!("{}.{}", sdb, stbl),
                        column: None,
                        message: format!("无法探测源表结构: {}", e),
                        suggestion: Some("请检查数据源连通性与表名是否正确".into()),
                    });
                    continue;
                }
            };
            let tgt_schema = tgt_cat
                .introspect_schema(&rustcdc_protocol::ResourceId::new(&tdb, &ttbl))
                .await
                .ok();
            table_entries.push(PrecheckEntry {
                label: format!("{}.{} -> {}.{}", sdb, stbl, tdb, ttbl),
                src_schema,
                tgt_schema,
                field_mappings: ov.map(|o| o.field_mappings.clone()).unwrap_or_default(),
                excluded_columns: ov.map(|o| o.excluded_columns.clone()).unwrap_or_default(),
                case_strategy: rt_cfg.target.case_strategy,
                is_realtime: true,
                allow_update_or_delete: allow_upd_del,
            });
        }
    } else {
        let off_cfg: rustcdc_protocol::OfflineTaskConfig =
            serde_json::from_value(task.get_json("config_json"))
                .map_err(|e| ApiError::bad_request(format!("解析离线任务配置失败: {}", e)))?;
        let table_label = if off_cfg.source.custom_sql.as_deref().is_some_and(|s| !s.trim().is_empty()) {
            format!("(custom_sql) -> {}.{}", off_cfg.target.database, off_cfg.target.table)
        } else {
            format!(
                "{}.{} -> {}.{}",
                off_cfg.source.database,
                off_cfg.source.table,
                off_cfg.target.database,
                off_cfg.target.table
            )
        };
        // P0-5: Pre-flight AST syntax validation for pre_sql and post_sql (rendering date macros safely)
        if tgt_spec.engine_type.is_relational_sql() {
            for (label, raw_hook) in [
                ("pre_sql", off_cfg.target.pre_sql.as_deref()),
                ("post_sql", off_cfg.target.post_sql.as_deref()),
            ] {
                if let Some(sql) = raw_hook.map(str::trim).filter(|s| !s.is_empty()) {
                    let rendered = rustcdc_engine::render_schedule_macros(
                        sql,
                        "20260101",
                        &off_cfg.schedule_params,
                    );
                    if let Err(err) = rustcdc_connector_api::split_util::validate_hook_sql_ast(
                        &rendered,
                        tgt_spec.engine_type,
                        label,
                    ) {
                        extra_items.push(rustcdc_protocol::TaskPrecheckItem {
                            code: "PC106".into(),
                            severity: rustcdc_protocol::TaskPrecheckSeverity::Error,
                            table: table_label.clone(),
                            column: None,
                            message: format!("目标端 {} 语法预检未通过: {}", label, err),
                            suggestion: Some("请检查 SQL 语法；支持使用 @table 自动绑定目标表名与 ${yyyyMMdd} 业务日期宏".into()),
                        });
                    }
                }
            }
        }
        // P0-3: Validate offline RowFilterExpr syntax before start
        if let Some(rf) = off_cfg.source.row_filter.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
            let rendered_rf = rustcdc_engine::render_schedule_macros(
                rf,
                "20260101",
                &off_cfg.schedule_params,
            );
            if let Err(err) = rustcdc_engine::RowFilterExpr::parse(&rendered_rf) {
                extra_items.push(rustcdc_protocol::TaskPrecheckItem {
                    code: "PC107".into(),
                    severity: rustcdc_protocol::TaskPrecheckSeverity::Error,
                    table: table_label.clone(),
                    column: None,
                    message: format!("离线行过滤条件 row_filter 语法错误: {}", err),
                    suggestion: Some("示例：status = 'PAID' AND amount > 0 AND deleted_at IS NULL".into()),
                });
            }
        }
        if let Some(csql) = off_cfg.source.custom_sql.as_deref().filter(|s| !s.trim().is_empty()) {
            match rustcdc_engine::validate_readonly_custom_sql(csql, src_spec.engine_type) {
                Ok(_) => {
                    extra_items.push(rustcdc_protocol::TaskPrecheckItem {
                        code: "PC105".into(),
                        severity: rustcdc_protocol::TaskPrecheckSeverity::Info,
                        table: table_label,
                        column: None,
                        message: "自定义 SQL 静态只读安全检查已通过（执行时将动态探测投影列结构）".into(),
                        suggestion: None,
                    });
                }
                Err(err) => {
                    extra_items.push(rustcdc_protocol::TaskPrecheckItem {
                        code: "PC101".into(),
                        severity: rustcdc_protocol::TaskPrecheckSeverity::Error,
                        table: table_label,
                        column: None,
                        message: format!("自定义 SQL 安全检查未通过: {}", err),
                        suggestion: Some("仅允许单条只读 SELECT / WITH 查询语句，禁止分号多语句及写操作".into()),
                    });
                }
            }
        } else {
            // P1-2: Expand sharded source patterns (`orders_[00-63]`) and introspect the first concrete shard
            let (probe_db, probe_tbl) = match rustcdc_connector_api::split_util::expand_db_table_patterns(
                &off_cfg.source.database,
                &off_cfg.source.table,
            ) {
                Ok(pairs) if pairs.len() > 1 => {
                    extra_items.push(rustcdc_protocol::TaskPrecheckItem {
                        code: "PC108".into(),
                        severity: rustcdc_protocol::TaskPrecheckSeverity::Info,
                        table: table_label.clone(),
                        column: None,
                        message: format!(
                            "分库分表模式已展开为 {} 张源表（将按源库轮询打散并发抽取并归并写入目标表）",
                            pairs.len()
                        ),
                        suggestion: None,
                    });
                    pairs[0].clone()
                }
                Ok(pairs) if !pairs.is_empty() => pairs[0].clone(),
                Ok(_) => (off_cfg.source.database.clone(), off_cfg.source.table.clone()),
                Err(err) => {
                    extra_items.push(rustcdc_protocol::TaskPrecheckItem {
                        code: "PC108".into(),
                        severity: rustcdc_protocol::TaskPrecheckSeverity::Error,
                        table: table_label.clone(),
                        column: None,
                        message: format!("分库分表模式语法错误: {}", err),
                        suggestion: Some("请检查区间格式，例如 orders_[00-63] 或 db_[0-3]".into()),
                    });
                    (off_cfg.source.database.clone(), off_cfg.source.table.clone())
                }
            };
            let src_schema = src_cat
                .introspect_schema(&rustcdc_protocol::ResourceId::new(
                    &probe_db,
                    &probe_tbl,
                ))
                .await
                .map_err(|e| ApiError::bad_request(format!("探测源表结构失败: {}", e)))?;
            let tgt_schema = tgt_cat
                .introspect_schema(&rustcdc_protocol::ResourceId::new(
                    &off_cfg.target.database,
                    &off_cfg.target.table,
                ))
                .await
                .ok();
            table_entries.push(PrecheckEntry {
                label: table_label,
                src_schema,
                tgt_schema,
                field_mappings: off_cfg.field_mappings,
                excluded_columns: vec![],
                case_strategy: rustcdc_protocol::CaseStrategy::KeepSource,
                is_realtime: false,
                allow_update_or_delete: false,
            });
        }
    }

    let inputs: Vec<rustcdc_schema::PrecheckTableInput<'_>> = table_entries
        .iter()
        .map(|entry| rustcdc_schema::PrecheckTableInput {
            table_label: entry.label.clone(),
            source_engine: src_spec.engine_type,
            target_engine: tgt_spec.engine_type,
            source_schema: &entry.src_schema,
            target_schema: entry.tgt_schema.as_ref(),
            field_mappings: &entry.field_mappings,
            excluded_columns: &entry.excluded_columns,
            case_strategy: entry.case_strategy,
            is_realtime: entry.is_realtime,
            allow_update_or_delete: entry.allow_update_or_delete,
        })
        .collect();

    let mut report = rustcdc_schema::run_schema_precheck(&inputs);
    if !extra_items.is_empty() {
        for item in extra_items {
            if item.severity == rustcdc_protocol::TaskPrecheckSeverity::Error {
                report.blocking_count += 1;
            } else if item.severity == rustcdc_protocol::TaskPrecheckSeverity::Warn {
                report.warning_count += 1;
            }
            report.items.push(item);
        }
        report.ok = report.blocking_count == 0;
    }

    Ok(Json(serde_json::to_value(report)?))
}

#[derive(Deserialize)]
struct ReplayDirtyRecordIn {
    target_db: Option<String>,
    target_table: Option<String>,
    edited_row: serde_json::Map<String, Value>,
    op: Option<String>,
}

async fn replay_dirty_record(
    State(state): State<AppState>,
    user: AuthUser,
    Path((pid, id, dirty_id)): Path<(i64, i64, i64)>,
    headers: HeaderMap,
    Json(body): Json<ReplayDirtyRecordIn>,
) -> ApiResult<Json<Value>> {
    require_resource_perm(&state.db, &user, pid, "task", id, "operate", "task:operate").await?;
    let task = verify_task_in_project(&state, pid, id).await?;
    let dirty_row = state
        .db
        .fetch_optional(
            "SELECT * FROM sync_dirty_records WHERE id = ? AND task_id = ?",
            vec![dirty_id.into(), id.into()],
        )
        .await?
        .ok_or_else(|| ApiError::not_found("脏数据记录不存在"))?;

    if body.edited_row.is_empty() {
        return Err(ApiError::bad_request("重放记录 edited_row 不能为空"));
    }

    let source_db = dirty_row.get_str("source_db").unwrap_or_default();
    let source_table = dirty_row.get_str("source_table").unwrap_or_default();
    let (target_db, target_table) = resolve_and_validate_dirty_replay_target(
        &task,
        &source_db,
        &source_table,
        body.target_db.as_deref(),
        body.target_table.as_deref(),
    )?;

    let tgt_ds_id = task
        .get_opt_i64("published_target_ds_id")?
        .unwrap_or(task.get_i64("target_ds_id")?);
    require_resource_perm(
        &state.db,
        &user,
        pid,
        "datasource",
        tgt_ds_id,
        "read",
        "datasource:read",
    )
    .await?;
    let (tgt_spec, _) = crate::services::catalog::load_data_source_spec(
        &state.db,
        &state.crypto,
        tgt_ds_id,
        Some(pid),
    )
    .await?;
    crate::api::datasources::validate_loaded_file_spec_access(&state, &user, &tgt_spec)?;

    let mut cols = Vec::with_capacity(body.edited_row.len());
    let mut vals = Vec::with_capacity(body.edited_row.len());
    for (k, v) in body.edited_row {
        cols.push(k);
        vals.push(rustcdc_protocol::CellValue::from_json_value(v));
    }
    let record = rustcdc_protocol::RowRecord {
        columns: cols,
        values: vals,
    };
    let dml_op = match body.op.as_deref().map(str::trim) {
        Some("delete") | Some("DELETE") => rustcdc_protocol::DmlOp::Delete,
        Some("update") | Some("UPDATE") => rustcdc_protocol::DmlOp::Update,
        _ => rustcdc_protocol::DmlOp::Insert,
    };

    let reg = rustcdc_engine::build_default_registry();
    let adv = rustcdc_protocol::EffectiveAdvancedParams::default();
    let tgt_factory = reg
        .get(tgt_spec.engine_type)
        .map_err(|e| ApiError::bad_request(format!("目标连接器不可用: {}", e)))?;
    let tgt_cat = tgt_factory
        .create_catalog(&tgt_spec, &adv)
        .map_err(|e| ApiError::bad_request(format!("初始化目标目录失败: {}", e)))?;
    let tgt_sink = tgt_factory
        .create_batch_sink(&tgt_spec, &adv)
        .map_err(|e| ApiError::bad_request(format!("初始化目标写入器失败: {}", e)))?;
    let tgt_res = rustcdc_protocol::ResourceId::new(&target_db, &target_table);
    let tgt_schema = tgt_cat.introspect_schema(&tgt_res).await.ok();

    let outcome = tgt_sink
        .write_batch(
            &tgt_res,
            &[(dml_op, record)],
            rustcdc_protocol::WriteMode::Upsert,
            tgt_schema.as_ref(),
            false,
        )
        .await
        .map_err(|e| ApiError::bad_request(format!("单行重放写入目标表失败: {}", e)))?;

    if !outcome.dirty_rows.is_empty() {
        let reasons: Vec<String> = outcome
            .dirty_rows
            .iter()
            .map(|(_, reason)| reason.clone())
            .collect();
        return Err(ApiError::bad_request(format!(
            "单行重放被目标表拒绝: {}",
            reasons.join("; ")
        )));
    }

    let now = now_iso();
    state
        .db
        .execute(
            "UPDATE sync_dirty_records SET replay_status = 'replayed', replayed_at = ? WHERE id = ?",
            vec![now.clone().into(), dirty_id.into()],
        )
        .await?;

    record_audit(
        &state.db,
        Some(pid),
        Some(user.id),
        Some(&user.username),
        extract_client_ip(&headers).as_deref(),
        "task.dirty_record.replay",
        "task",
        Some(id),
        json!({
            "dirty_record_id": dirty_id,
            "target_db": target_db,
            "target_table": target_table,
            "written_rows": outcome.written_rows,
        }),
    )
    .await;

    Ok(Json(json!({
        "ok": true,
        "written_rows": outcome.written_rows,
        "target_db": target_db,
        "target_table": target_table,
        "replay_status": "replayed",
        "replayed_at": now,
    })))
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
        .unwrap_or_else(shanghai_today_biz_date);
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
    if task.get_str("sync_mode")? != "offline" {
        return Err(ApiError::bad_request("仅离线同步任务支持触发离线回填"));
    }
    if !task.get_bool("is_submitted")? {
        return Err(ApiError::bad_request("任务尚未提交发布"));
    }
    if task.get_str("status")? == "stopped" {
        return Err(ApiError::conflict(
            "离线任务当前已停止，请先重新提交发布后再执行回填",
        ));
    }
    let sched = effective_task_schedule_json(&task);
    let occurrences = expand_backfill_occurrences(&sched, &body.start_date, &body.end_date, 200)
        .map_err(|e| ApiError::unprocessable(e.to_string()))?;

    let rg_id = task.get_opt_i64("resource_group_id")?;
    let cutoff = iso_before_secs(NODE_HEARTBEAT_TIMEOUT_SECS);
    let node_rows = match rg_id {
        Some(rg) => {
            state
                .db
                .fetch_all(
                    "SELECT n.id, n.max_slots, n.used_slots \
                     FROM agent_nodes n \
                     JOIN resource_groups rg ON rg.id = n.resource_group_id \
                     WHERE n.resource_group_id = ? \
                       AND (rg.project_id IS NULL OR rg.project_id = ?) \
                       AND n.status = 'online' AND n.last_heartbeat_at >= ? \
                     ORDER BY n.used_slots ASC, n.cpu_usage ASC, n.id ASC",
                    vec![rg.into(), pid.into(), cutoff.into()],
                )
                .await?
        }
        None => {
            state
                .db
                .fetch_all(
                    "SELECT n.id, n.max_slots, n.used_slots \
                     FROM agent_nodes n \
                     JOIN resource_groups rg ON rg.id = n.resource_group_id \
                     WHERE (rg.project_id IS NULL OR rg.project_id = ?) \
                       AND n.status = 'online' AND n.last_heartbeat_at >= ? \
                     ORDER BY n.used_slots ASC, n.cpu_usage ASC, n.id ASC",
                    vec![pid.into(), cutoff.into()],
                )
                .await?
        }
    };
    if node_rows.is_empty() && !occurrences.is_empty() {
        return Err(ApiError::conflict(
            "所属资源组内暂无可用在线执行节点或槽位已满",
        ));
    }

    let mut node_slots: Vec<(i64, i64, i64)> = node_rows
        .iter()
        .map(|r| {
            Ok((
                r.get_i64("id")?,
                r.get_i64("used_slots")?,
                r.get_i64("max_slots")?,
            ))
        })
        .collect::<ApiResult<Vec<_>>>()?;

    let self_dep = sched
        .get("self_dependency")
        .and_then(|v| v.as_str())
        .unwrap_or("serial_on_success");
    let has_active_run = state
        .db
        .fetch_optional(
            "SELECT id FROM sync_runs WHERE task_id = ? AND status IN ('pending', 'starting', 'running') LIMIT 1",
            vec![id.into()],
        )
        .await?
        .is_some();

    let mut run_ids = Vec::with_capacity(occurrences.len());
    let mut dispatched_count = 0usize;
    let mut queued_count = 0usize;
    let mut serial_dispatched = has_active_run;

    for (biz_date, dt) in occurrences {
        let sf = dt.to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
        let chosen_node = if self_dep != "parallel" {
            if serial_dispatched {
                None
            } else {
                node_slots
                    .iter_mut()
                    .filter(|(_, used, max)| *used < *max)
                    .min_by_key(|(nid, used, _)| (*used, *nid))
                    .map(|(nid, used, _)| {
                        *used += 1;
                        serial_dispatched = true;
                        *nid
                    })
            }
        } else {
            node_slots
                .iter_mut()
                .filter(|(_, used, max)| *used < *max)
                .min_by_key(|(nid, used, _)| (*used, *nid))
                .map(|(nid, used, _)| {
                    *used += 1;
                    *nid
                })
        };

        if let Some(nid) = chosen_node {
            let (rid, _) = trigger_offline_run_on_node(
                &state.db,
                id,
                "backfill",
                &biz_date,
                Some(sf),
                0,
                None,
                Some(user.id),
                Some(nid),
            )
            .await?;
            dispatched_count += 1;
            run_ids.push(rid);
        } else {
            let rid = enqueue_pending_offline_run(
                &state.db,
                &task,
                "backfill",
                &biz_date,
                Some(sf),
            )
            .await?;
            queued_count += 1;
            run_ids.push(rid);
        }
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
        json!({
            "start_date": body.start_date,
            "end_date": body.end_date,
            "run_count": run_ids.len(),
            "dispatched_count": dispatched_count,
            "queued_count": queued_count,
        }),
    )
    .await;
    Ok(Json(json!({
        "ok": true,
        "run_ids": run_ids,
        "count": run_ids.len(),
        "dispatched_count": dispatched_count,
        "queued_count": queued_count,
    })))
}
