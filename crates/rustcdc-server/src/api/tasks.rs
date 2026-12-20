use crate::api::middleware::{extract_client_ip, require_project_perm, require_resource_perm};
use crate::crypto::{mask_json_secrets, merge_masked_json_secrets};
use crate::db::{iso_after_secs, now_iso, DbDialect, DbRow};
use crate::domain::cron_sched::{compute_next_run_at, shanghai_today_biz_date};
use crate::domain::rbac::AuthUser;
use crate::error::{ApiError, ApiResult};
use crate::services::audit::record_audit;
use crate::services::orchestrator::{
    is_active_realtime_status, is_node_reachable_row, is_realtime_in_crash_restart_window,
    TASK_LOCK_TTL_SECS,
};
use crate::AppState;
use axum::{
    extract::{Path, Query, State},
    http::HeaderMap,
    routing::{get, post},
    Json, Router,
};
use chrono::Utc;
use serde::Deserialize;
use serde_json::{json, Value};

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/projects/{pid}/tasks", get(list_tasks).post(create_task))
        .route(
            "/projects/{pid}/tasks/{id}",
            get(get_task).put(update_task).delete(delete_task),
        )
        .route("/projects/{pid}/tasks/{id}/copy", post(copy_task))
        .route(
            "/projects/{pid}/tasks/{id}/promote-realtime",
            post(promote_offline_to_realtime),
        )
        .route("/projects/{pid}/tasks/{id}/submit", post(submit_task))
        .route("/projects/{pid}/tasks/{id}/lock", post(lock_task))
        .route("/projects/{pid}/tasks/{id}/unlock", post(unlock_task))
        .route("/projects/{pid}/tasks/{id}/versions", get(list_versions))
        .route(
            "/projects/{pid}/tasks/{id}/versions/diff",
            get(diff_versions),
        )
        .route(
            "/projects/{pid}/tasks/{id}/versions/{ver}/rollback",
            post(rollback_version),
        )
        .route(
            "/projects/{pid}/tasks/batch-create-offline",
            post(batch_create_offline),
        )
        .route(
            "/projects/{pid}/batch-create-jobs",
            get(list_batch_create_jobs),
        )
        .route("/projects/{pid}/tasks/import", post(import_task))
        .route("/projects/{pid}/tasks/{id}/export", get(export_task))
        .route("/projects/{pid}/transform/preview", post(preview_transform))
        .route(
            "/projects/{pid}/parse-json-schema",
            post(parse_json_schema_api),
        )
}

pub fn serialize_task(r: &DbRow) -> Value {
    json!({
        "id": r.get_i64("id").unwrap_or(0),
        "task_uid": r.get_str("task_uid").unwrap_or_default(),
        "project_id": r.get_i64("project_id").unwrap_or(0),
        "name": r.get_str("name").unwrap_or_default(),
        "description": r.get_opt_str("description").ok().flatten(),
        "sync_mode": r.get_str("sync_mode").unwrap_or_default(),
        "task_type": r.get_str("task_type").unwrap_or_default(),
        "config_mode": r.get_str("config_mode").unwrap_or_else(|_| "form".into()),
        "source_engine": r.get_str("source_engine").unwrap_or_default(),
        "target_engine": r.get_str("target_engine").unwrap_or_default(),
        "source_ds_id": r.get_i64("source_ds_id").unwrap_or(0),
        "target_ds_id": r.get_i64("target_ds_id").unwrap_or(0),
        "resource_group_id": r.get_opt_i64("resource_group_id").ok().flatten(),
        "status": r.get_str("status").unwrap_or_else(|_| "draft".into()),
        "is_submitted": r.get_bool("is_submitted").unwrap_or(false),
        "current_version": r.get_i64("current_version").unwrap_or(1),
        "published_version": r.get_opt_i64("published_version").ok().flatten(),
        "lock_user_id": r.get_opt_i64("lock_user_id").ok().flatten(),
        "lock_username": r.get_opt_str("lock_username").ok().flatten(),
        "lock_expires_at": r.get_opt_str("lock_expires_at").ok().flatten(),
        "owner_ids": r.get_json("owner_ids_json"),
        "config": mask_json_secrets(&r.get_json("config_json")),
        "schedule": mask_json_secrets(&r.get_json("schedule_json")),
        "alert_rule_ids": r.get_json("alert_rule_ids_json"),
        "fencing_token": r.get_i64("fencing_token").unwrap_or(0),
        "assigned_node_id": r.get_opt_i64("assigned_node_id").ok().flatten(),
        "next_run_at": r.get_opt_str("next_run_at").ok().flatten(),
        "last_run_at": r.get_opt_str("last_run_at").ok().flatten(),
        "last_error": r.get_opt_str("last_error").ok().flatten(),
        "creator_id": r.get_opt_i64("creator_id").ok().flatten(),
        "creator_name": r.get_opt_str("creator_name").ok().flatten(),
        "created_at": r.get_str("created_at").unwrap_or_default(),
        "updated_at": r.get_str("updated_at").unwrap_or_default(),
    })
}

fn ensure_not_locked_by_other(r: &DbRow, user_id: i64) -> ApiResult<()> {
    let lock_uid = r.get_opt_i64("lock_user_id")?;
    let lock_exp = r.get_opt_str("lock_expires_at")?;
    if let (Some(luid), Some(exp)) = (lock_uid, lock_exp) {
        if luid != user_id && exp > now_iso() {
            let who = r
                .get_opt_str("lock_username")?
                .unwrap_or_else(|| format!("用户 #{}", luid));
            return Err(ApiError::conflict(format!(
                "任务当前正被 {} 锁定编辑（过期时间 {}）",
                who, exp
            )));
        }
    }
    Ok(())
}

#[derive(Deserialize)]
struct ListTaskQuery {
    sync_mode: Option<String>,
    status: Option<String>,
    keyword: Option<String>,
}

async fn enrich_tasks_batch(
    db: &crate::db::MetaDb,
    rows: &[DbRow],
    objs: &mut [Value],
) -> ApiResult<()> {
    if rows.is_empty() {
        return Ok(());
    }
    use std::collections::{HashMap, HashSet};

    let task_ids: Vec<i64> = rows
        .iter()
        .map(|r| r.get_i64("id"))
        .collect::<Result<Vec<_>, _>>()?;
    let node_ids: Vec<i64> = rows
        .iter()
        .filter_map(|r| r.get_opt_i64("assigned_node_id").ok().flatten())
        .collect::<HashSet<_>>()
        .into_iter()
        .collect();

    // 1. Batch-load assigned agent nodes
    let mut node_map: HashMap<i64, DbRow> = HashMap::with_capacity(node_ids.len());
    for chunk in node_ids.chunks(200) {
        let ph = vec!["?"; chunk.len()].join(", ");
        let sql = format!(
            "SELECT id, name, status, last_heartbeat_at FROM agent_nodes WHERE id IN ({})",
            ph
        );
        let params: Vec<crate::db::DbParam> = chunk.iter().copied().map(Into::into).collect();
        for nrow in db.fetch_all(&sql, params).await? {
            if let Ok(nid) = nrow.get_i64("id") {
                node_map.insert(nid, nrow);
            }
        }
    }

    // 2. Batch-load checkpoint reset timestamps
    let mut reset_at_map: HashMap<i64, String> = HashMap::new();
    for chunk in task_ids.chunks(200) {
        let ph = vec!["?"; chunk.len()].join(", ");
        let sql = format!(
            "SELECT task_id, checkpoint_json FROM sync_checkpoints WHERE task_id IN ({})",
            ph
        );
        let params: Vec<crate::db::DbParam> = chunk.iter().copied().map(Into::into).collect();
        for cp in db.fetch_all(&sql, params).await? {
            if let Ok(tid) = cp.get_i64("task_id") {
                if let Some(ra) = cp
                    .get_json("checkpoint_json")
                    .get("reset_at")
                    .and_then(|v| v.as_str())
                    .map(str::to_string)
                {
                    reset_at_map.insert(tid, ra);
                }
            }
        }
    }

    // 3. Batch-load latest sync_run per task
    let mut latest_run_map: HashMap<i64, DbRow> = HashMap::with_capacity(task_ids.len());
    for chunk in task_ids.chunks(200) {
        let ph = vec!["?"; chunk.len()].join(", ");
        let sql = format!(
            "SELECT r.id, r.task_id, r.node_id, r.fencing_token, r.status, r.worker_pid, \
             r.rows_read, r.rows_written, r.bytes_written, r.dirty_rows, r.business_lag_ms, \
             r.transport_lag_ms, r.backpressure_pct, r.rss_mb, r.restart_count, r.error_summary, \
             r.config_snapshot_json, r.telemetry_json, r.started_at, r.finished_at, r.updated_at \
             FROM sync_runs r \
             INNER JOIN (SELECT task_id, MAX(id) AS max_id FROM sync_runs WHERE task_id IN ({}) GROUP BY task_id) latest \
             ON r.id = latest.max_id",
            ph
        );
        let params: Vec<crate::db::DbParam> = chunk.iter().copied().map(Into::into).collect();
        for lr in db.fetch_all(&sql, params).await? {
            if let Ok(tid) = lr.get_i64("task_id") {
                latest_run_map.insert(tid, lr);
            }
        }
    }

    // 4. Batch-load cumulative metrics for all tasks without a checkpoint reset_at,
    // and query only the rare reset tasks with their specific `created_at >= reset_at` filter.
    let cast_type = match db.dialect() {
        DbDialect::MySql => "SIGNED",
        DbDialect::Sqlite | DbDialect::Postgres => "BIGINT",
    };
    let mut agg_map: HashMap<i64, (i64, i64, i64, i64, i64)> = HashMap::with_capacity(task_ids.len());
    let non_reset_ids: Vec<i64> = task_ids
        .iter()
        .copied()
        .filter(|tid| !reset_at_map.contains_key(tid))
        .collect();
    for chunk in non_reset_ids.chunks(200) {
        let ph = vec!["?"; chunk.len()].join(", ");
        let sql = format!(
            "SELECT task_id, COUNT(*) AS run_count, \
             CAST(COALESCE(SUM(rows_read), 0) AS {t}) AS sum_read, \
             CAST(COALESCE(SUM(rows_written), 0) AS {t}) AS sum_written, \
             CAST(COALESCE(SUM(bytes_written), 0) AS {t}) AS sum_bytes, \
             CAST(COALESCE(SUM(dirty_rows), 0) AS {t}) AS sum_dirty \
             FROM sync_runs WHERE task_id IN ({ph}) GROUP BY task_id",
            t = cast_type,
            ph = ph
        );
        let params: Vec<crate::db::DbParam> = chunk.iter().copied().map(Into::into).collect();
        for a in db.fetch_all(&sql, params).await? {
            if let Ok(tid) = a.get_i64("task_id") {
                agg_map.insert(
                    tid,
                    (
                        a.get_i64("run_count").unwrap_or(0),
                        a.get_i64("sum_read").unwrap_or(0),
                        a.get_i64("sum_written").unwrap_or(0),
                        a.get_i64("sum_bytes").unwrap_or(0),
                        a.get_i64("sum_dirty").unwrap_or(0),
                    ),
                );
            }
        }
    }
    for (&tid, ra) in &reset_at_map {
        let sql = format!(
            "SELECT COUNT(*) AS run_count, \
             CAST(COALESCE(SUM(rows_read), 0) AS {t}) AS sum_read, \
             CAST(COALESCE(SUM(rows_written), 0) AS {t}) AS sum_written, \
             CAST(COALESCE(SUM(bytes_written), 0) AS {t}) AS sum_bytes, \
             CAST(COALESCE(SUM(dirty_rows), 0) AS {t}) AS sum_dirty \
             FROM sync_runs WHERE task_id = ? AND created_at >= ?",
            t = cast_type
        );
        if let Some(a) = db
            .fetch_optional(&sql, vec![tid.into(), ra.clone().into()])
            .await?
        {
            agg_map.insert(
                tid,
                (
                    a.get_i64("run_count").unwrap_or(0),
                    a.get_i64("sum_read").unwrap_or(0),
                    a.get_i64("sum_written").unwrap_or(0),
                    a.get_i64("sum_bytes").unwrap_or(0),
                    a.get_i64("sum_dirty").unwrap_or(0),
                ),
            );
        }
    }

    let now_utc = Utc::now();
    for (r, obj) in rows.iter().zip(objs.iter_mut()) {
        let tid = r.get_i64("id")?;
        let status = r.get_str("status").unwrap_or_default();
        let current_ver = r.get_i64("current_version").unwrap_or(1);
        let published_ver = r.get_opt_i64("published_version").ok().flatten();
        let has_unpublished = published_ver.is_some_and(|pv| current_ver > pv);
        let cfg = r.get_json("config_json");
        let lag_threshold_secs = cfg
            .get("runtime")
            .and_then(|rt| rt.get("lag_alert_threshold_secs"))
            .and_then(|v| v.as_i64())
            .unwrap_or(600);

        obj["has_unpublished_changes"] = json!(has_unpublished);
        obj["lag_alert_threshold_secs"] = json!(lag_threshold_secs);

        let mut node_reachable = false;
        if let Some(nid) = r.get_opt_i64("assigned_node_id").ok().flatten() {
            if let Some(nrow) = node_map.get(&nid) {
                obj["assigned_node_name"] = json!(nrow.get_str("name").unwrap_or_default());
                let nst = nrow.get_str("status").unwrap_or_default();
                let hb = nrow.get_opt_str("last_heartbeat_at").ok().flatten();
                node_reachable = is_node_reachable_row(&nst, hb.as_deref());
            }
        }

        let mut session_read = 0i64;
        let mut session_written = 0i64;
        let mut session_dirty = 0i64;
        let mut auto_restarting = false;

        if let Some(latest_run) = latest_run_map.get(&tid) {
            auto_restarting = r.get_str("sync_mode").unwrap_or_default() == "realtime"
                && status == "failed"
                && node_reachable
                && is_realtime_in_crash_restart_window(r, latest_run);
            session_read = latest_run.get_i64("rows_read").unwrap_or(0);
            session_written = latest_run.get_i64("rows_written").unwrap_or(0);
            session_dirty = latest_run.get_i64("dirty_rows").unwrap_or(0);
            let base_lag_ms = latest_run.get_i64("business_lag_ms").unwrap_or(0);
            let mut eff_lag_ms = base_lag_ms;
            let mut lag_extrapolated = false;

            if status == "paused" || status == "recovering" {
                let ref_ts = latest_run
                    .get_opt_str("finished_at")
                    .ok()
                    .flatten()
                    .or_else(|| latest_run.get_opt_str("updated_at").ok().flatten());
                if let Some(ts_str) = ref_ts {
                    if let Ok(dt) = chrono::DateTime::parse_from_rfc3339(&ts_str) {
                        let delta = (now_utc - dt.with_timezone(&Utc)).num_milliseconds();
                        if delta > 0 {
                            eff_lag_ms = base_lag_ms.saturating_add(delta);
                            lag_extrapolated = true;
                        }
                    }
                }
            }

            obj["latest_run"] = json!({
                "id": latest_run.get_i64("id").unwrap_or(0),
                "status": latest_run.get_str("status").unwrap_or_default(),
                "worker_pid": latest_run.get_opt_i64("worker_pid").ok().flatten(),
                "rows_read": session_read,
                "rows_written": session_written,
                "bytes_written": latest_run.get_i64("bytes_written").unwrap_or(0),
                "dirty_rows": session_dirty,
                "business_lag_ms": base_lag_ms,
                "effective_business_lag_ms": eff_lag_ms,
                "lag_extrapolated": lag_extrapolated,
                "transport_lag_ms": latest_run.get_i64("transport_lag_ms").unwrap_or(0),
                "backpressure_pct": latest_run.get_f64("backpressure_pct").unwrap_or(0.0),
                "rss_mb": latest_run.get_f64("rss_mb").unwrap_or(0.0),
                "restart_count": latest_run.get_i64("restart_count").unwrap_or(0),
                "telemetry": latest_run.get_json("telemetry_json"),
                "started_at": latest_run.get_opt_str("started_at").ok().flatten(),
                "finished_at": latest_run.get_opt_str("finished_at").ok().flatten(),
            });
        }
        obj["auto_restarting"] = json!(auto_restarting);

        let (run_count, sum_read, sum_written, sum_bytes, sum_dirty) =
            agg_map.get(&tid).copied().unwrap_or((0, 0, 0, 0, 0));
        let (s_read, s_written, s_dirty) =
            if run_count == 0 && reset_at_map.contains_key(&tid) {
                (0, 0, 0)
            } else {
                (session_read, session_written, session_dirty)
            };

        obj["cumulative_metrics"] = json!({
            "rows_read": sum_read,
            "rows_written": sum_written,
            "bytes_written": sum_bytes,
            "dirty_rows": sum_dirty,
            "run_count": run_count,
            "session_rows_read": s_read,
            "session_rows_written": s_written,
            "session_dirty_rows": s_dirty,
        });
    }
    Ok(())
}

async fn list_tasks(
    State(state): State<AppState>,
    user: AuthUser,
    Path(pid): Path<i64>,
    Query(q): Query<ListTaskQuery>,
) -> ApiResult<Json<Value>> {
    require_project_perm(&state.db, &user, pid, "task:read").await?;
    let denied_tasks =
        crate::api::middleware::load_denied_resource_ids(&state.db, &user, pid, "task", "read")
            .await?;
    let rows = state
        .db
        .fetch_all(
            "SELECT * FROM sync_tasks WHERE project_id = ? ORDER BY id DESC",
            vec![pid.into()],
        )
        .await?;

    let mut filtered_rows = Vec::with_capacity(rows.len());
    let mut items = Vec::with_capacity(rows.len());
    for r in rows {
        if denied_tasks.contains(&r.get_i64("id").unwrap_or(0)) {
            continue;
        }
        if let Some(ref m) = q.sync_mode {
            if !m.is_empty() && r.get_str("sync_mode").unwrap_or_default() != *m {
                continue;
            }
        }
        if let Some(ref st) = q.status {
            if !st.is_empty() && r.get_str("status").unwrap_or_default() != *st {
                continue;
            }
        }
        if let Some(ref kw) = q.keyword {
            let k = kw.trim().to_ascii_lowercase();
            if !k.is_empty()
                && !r
                    .get_str("name")
                    .unwrap_or_default()
                    .to_ascii_lowercase()
                    .contains(&k)
                && !r
                    .get_str("task_uid")
                    .unwrap_or_default()
                    .to_ascii_lowercase()
                    .contains(&k)
            {
                continue;
            }
        }
        items.push(serialize_task(&r));
        filtered_rows.push(r);
    }
    enrich_tasks_batch(&state.db, &filtered_rows, &mut items).await?;
    Ok(Json(json!({ "items": items })))
}

async fn get_task(
    State(state): State<AppState>,
    user: AuthUser,
    Path((pid, id)): Path<(i64, i64)>,
) -> ApiResult<Json<Value>> {
    require_resource_perm(&state.db, &user, pid, "task", id, "read", "task:read").await?;
    let row = state
        .db
        .fetch_optional(
            "SELECT * FROM sync_tasks WHERE id = ? AND project_id = ?",
            vec![id.into(), pid.into()],
        )
        .await?
        .ok_or_else(|| ApiError::not_found("任务不存在"))?;
    let mut objs = vec![serialize_task(&row)];
    enrich_tasks_batch(&state.db, &[row], &mut objs).await?;
    Ok(Json(objs.into_iter().next().unwrap()))
}

#[derive(Deserialize)]
struct TaskCreateIn {
    name: String,
    description: Option<String>,
    sync_mode: String, // "realtime" | "offline"
    task_type: Option<String>,
    config_mode: Option<String>,
    source_ds_id: i64,
    target_ds_id: i64,
    resource_group_id: Option<i64>,
    config: Value,
    schedule: Option<Value>,
    alert_rule_ids: Option<Vec<i64>>,
    owner_ids: Option<Vec<i64>>,
}

/// Inspects parsed JSON parameters to detect conflicting Doris 2PC (`exactly_once`) + active `group_commit`.
pub(crate) fn has_doris_2pc_group_commit_conflict(config: &Value) -> bool {
    let is_exactly_once = config
        .get("source")
        .and_then(|s| s.get("consistency"))
        .and_then(|v| v.as_str())
        .is_some_and(|s| s.trim().eq_ignore_ascii_case("exactly_once"));
    if !is_exactly_once {
        return false;
    }
    let check_map = |m: &serde_json::Map<String, Value>| -> bool {
        for (k, v) in m {
            let kl = k.trim().to_ascii_lowercase();
            let is_gc_key = kl == "group_commit" || kl.ends_with(".group_commit");
            if is_gc_key {
                let active = match v {
                    Value::String(s) => {
                        let t = s.trim();
                        !t.is_empty()
                            && !t.eq_ignore_ascii_case("off_mode")
                            && !t.eq_ignore_ascii_case("false")
                            && !t.eq_ignore_ascii_case("off")
                    }
                    Value::Bool(b) => *b,
                    _ => false,
                };
                if active {
                    return true;
                }
            }
        }
        false
    };
    for (sec, field) in [
        ("target", "advanced_params"),
        ("target", "stream_load_props"),
        ("source", "advanced_params"),
        ("runtime", "advanced_params"),
    ] {
        if let Some(map) = config
            .get(sec)
            .and_then(|s| s.get(field))
            .and_then(|v| v.as_object())
        {
            if check_map(map) {
                return true;
            }
        }
    }
    false
}

pub(crate) fn validate_config_sql_type_overrides(config: &Value) -> Result<(), String> {
    let check_mappings = |arr: &[Value], scope_label: &str| -> Result<(), String> {
        for (idx, m) in arr.iter().enumerate() {
            let tcol = m
                .get("target_column")
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToString::to_string)
                .unwrap_or_else(|| format!("#{}", idx + 1));
            if let Some(sc) = m
                .get("source_column")
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| s.starts_with('$'))
            {
                crate::services::json_schema_mapper::validate_json_path(sc, true).map_err(
                    |e| format!("{} 目标列 `{}` 的源路径非法: {}", scope_label, tcol, e),
                )?;
            }
            if let Some(ty) = m
                .get("target_type")
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                rustcdc_schema::validate_sql_type_override(ty)?;
            }
        }
        Ok(())
    };
    if let Some(arr) = config.get("field_mappings").and_then(|v| v.as_array()) {
        check_mappings(arr, "离线字段映射")?;
    }
    if let Some(target) = config.get("target") {
        if let Some(arr) = target.get("field_mappings").and_then(|v| v.as_array()) {
            check_mappings(arr, "目标字段映射")?;
        }
        if let Some(ovs) = target.get("table_overrides").and_then(|v| v.as_array()) {
            for ov in ovs {
                if let Some(map) = ov.get("column_type_overrides").and_then(|v| v.as_object()) {
                    for (_, v) in map {
                        if let Some(raw) = v.as_str() {
                            rustcdc_schema::validate_sql_type_override(raw)?;
                        }
                    }
                }
                if let Some(arr) = ov.get("field_mappings").and_then(|v| v.as_array()) {
                    check_mappings(arr, "表级字段映射")?;
                }
            }
        }
    }
    for (sec, scope_label) in [
        ("source", "source.advanced_params"),
        ("target", "target.advanced_params"),
        ("runtime", "runtime.advanced_params"),
    ] {
        if let Some(adv_map) = config
            .get(sec)
            .and_then(|s| s.get("advanced_params"))
            .and_then(|v| v.as_object())
        {
            if adv_map
                .keys()
                .any(|k| k.trim().eq_ignore_ascii_case("doris.redirect.host"))
            {
                return Err(format!(
                    "{}.doris.redirect.host 禁止在任务级覆写；如需覆盖 BE 跳转地址，请由管理员在目标数据源扩展配置中设置 doris_redirect_host",
                    scope_label
                ));
            }
            crate::services::json_schema_mapper::validate_kafka_advanced_params(
                adv_map,
                scope_label,
            )?;
            crate::services::json_schema_mapper::validate_rustsql_advanced_params(
                adv_map,
                scope_label,
            )?;
        }
    }
    Ok(())
}

fn validate_task_config(sync_mode: &str, config: &Value) -> ApiResult<()> {
    if sync_mode != "realtime" && sync_mode != "offline" {
        return Err(ApiError::bad_request("sync_mode 必须是 realtime 或 offline"));
    }
    validate_config_sql_type_overrides(config).map_err(ApiError::bad_request)?;
    // Enforce Doris exactly_once + group_commit mutual exclusion
    if sync_mode == "realtime" && has_doris_2pc_group_commit_conflict(config) {
        return Err(ApiError::unprocessable(
            "Doris 2PC (exactly_once) 与 group_commit 不可同时启用",
        ));
    }
    Ok(())
}

/// Keeps embedded `config.source` and `config.target` endpoint IDs and engine types aligned
/// with the task's validated top-level `source_ds_id` / `target_ds_id` columns.
fn normalize_task_config_endpoints(
    config: &mut Value,
    source_ds_id: i64,
    source_engine: &str,
    target_ds_id: i64,
    target_engine: &str,
) {
    let Some(root) = config.as_object_mut() else {
        return;
    };
    if let Some(src) = root.get_mut("source").and_then(|v| v.as_object_mut()) {
        src.insert("data_source_id".into(), json!(source_ds_id));
        src.insert("engine_type".into(), json!(source_engine));
    }
    if let Some(tgt) = root.get_mut("target").and_then(|v| v.as_object_mut()) {
        tgt.insert("data_source_id".into(), json!(target_ds_id));
        tgt.insert("engine_type".into(), json!(target_engine));
    }
}

fn deserialize_double_option<'de, T, D>(deserializer: D) -> Result<Option<Option<T>>, D::Error>
where
    T: Deserialize<'de>,
    D: serde::Deserializer<'de>,
{
    Deserialize::deserialize(deserializer).map(Some)
}

fn normalize_opt_description(raw: Option<String>) -> Option<String> {
    raw.and_then(|s| {
        let trimmed = s.trim();
        if trimmed.is_empty() {
            None
        } else {
            Some(trimmed.to_string())
        }
    })
}

async fn validate_extra_source_data_sources(
    state: &AppState,
    user: &AuthUser,
    pid: i64,
    config: &Value,
) -> ApiResult<()> {
    let Some(extra_arr) = config
        .get("source")
        .and_then(|s| s.get("extra_data_source_ids"))
        .and_then(|v| v.as_array())
    else {
        return Ok(());
    };
    for item in extra_arr {
        let extra_id = item
            .as_i64()
            .filter(|&id| id > 0)
            .ok_or_else(|| ApiError::bad_request("extra_data_source_ids 包含无效的数据源 ID"))?;
        let ds_row = state
            .db
            .fetch_optional(
                "SELECT name, engine_type, allowed_role FROM data_sources WHERE id = ? AND project_id = ?",
                vec![extra_id.into(), pid.into()],
            )
            .await?
            .ok_or_else(|| {
                ApiError::bad_request(format!("附加源数据源 #{} 不存在或不属于当前项目", extra_id))
            })?;
        enforce_ds_allowed_role(&ds_row, true)?;
        require_resource_perm(
            &state.db,
            user,
            pid,
            "datasource",
            extra_id,
            "read",
            "datasource:read",
        )
        .await?;
        let extra_eng = ds_row.get_str("engine_type")?;
        crate::api::datasources::validate_file_data_source_access_by_id(
            state, user, pid, extra_id, &extra_eng,
        )
        .await?;
    }
    Ok(())
}

fn enforce_ds_allowed_role(row: &DbRow, is_source: bool) -> ApiResult<()> {
    let raw = row
        .get_opt_str("allowed_role")
        .ok()
        .flatten()
        .unwrap_or_else(|| "both".into());
    let role = rustcdc_protocol::DataSourceRole::parse_str(&raw);
    let ds_name = row.get_str("name").unwrap_or_default();
    if is_source && !role.can_be_source() {
        return Err(ApiError::bad_request(format!(
            "数据源 '{}' 已限制为「仅目标端 (target_only)」，不允许作为同步源端使用",
            ds_name
        )));
    }
    if !is_source && !role.can_be_target() {
        return Err(ApiError::bad_request(format!(
            "数据源 '{}' 已限制为「仅源端 (source_only)」，不允许作为同步目标端写入",
            ds_name
        )));
    }
    Ok(())
}

async fn create_task(
    State(state): State<AppState>,
    user: AuthUser,
    Path(pid): Path<i64>,
    headers: HeaderMap,
    Json(body): Json<TaskCreateIn>,
) -> ApiResult<Json<Value>> {
    require_project_perm(&state.db, &user, pid, "task:write").await?;
    validate_task_config(&body.sync_mode, &body.config)?;

    let src = state
        .db
        .fetch_optional(
            "SELECT name, engine_type, allowed_role FROM data_sources WHERE id = ? AND project_id = ?",
            vec![body.source_ds_id.into(), pid.into()],
        )
        .await?
        .ok_or_else(|| ApiError::bad_request("源数据源不存在或不属于当前项目"))?;
    let tgt = state
        .db
        .fetch_optional(
            "SELECT name, engine_type, allowed_role FROM data_sources WHERE id = ? AND project_id = ?",
            vec![body.target_ds_id.into(), pid.into()],
        )
        .await?
        .ok_or_else(|| ApiError::bad_request("目标数据源不存在或不属于当前项目"))?;
    enforce_ds_allowed_role(&src, true)?;
    enforce_ds_allowed_role(&tgt, false)?;
    require_resource_perm(
        &state.db,
        &user,
        pid,
        "datasource",
        body.source_ds_id,
        "read",
        "datasource:read",
    )
    .await?;
    require_resource_perm(
        &state.db,
        &user,
        pid,
        "datasource",
        body.target_ds_id,
        "read",
        "datasource:read",
    )
    .await?;
    validate_extra_source_data_sources(&state, &user, pid, &body.config).await?;

    let src_eng = src.get_str("engine_type")?;
    let tgt_eng = tgt.get_str("engine_type")?;
    crate::api::datasources::validate_file_data_source_access_by_id(
        &state,
        &user,
        pid,
        body.source_ds_id,
        &src_eng,
    )
    .await?;
    crate::api::datasources::validate_file_data_source_access_by_id(
        &state,
        &user,
        pid,
        body.target_ds_id,
        &tgt_eng,
    )
    .await?;
    let rg_id = match body.resource_group_id {
        Some(id) => {
            crate::api::middleware::verify_resource_group_accessible(&state.db, pid, id).await?;
            Some(id)
        }
        None => state
            .db
            .fetch_optional("SELECT id FROM resource_groups WHERE name = 'default'", vec![])
            .await?
            .and_then(|r| r.get_i64("id").ok()),
    };

    let task_uid = format!("rcdc-{}", &uuid::Uuid::new_v4().simple().to_string()[..12]);
    let task_type = body.task_type.unwrap_or_else(|| {
        if body.sync_mode == "realtime" {
            "whole_db".into()
        } else {
            "single_table".into()
        }
    });
    let mut normalized_cfg = body.config;
    normalize_task_config_endpoints(
        &mut normalized_cfg,
        body.source_ds_id,
        &src_eng,
        body.target_ds_id,
        &tgt_eng,
    );
    let cfg_json = serde_json::to_string(&normalized_cfg)?;
    let sched_json = body
        .schedule
        .as_ref()
        .map(serde_json::to_string)
        .transpose()?;
    let owners_json = serde_json::to_string(&body.owner_ids.unwrap_or_else(|| vec![user.id]))?;
    let alerts_json = serde_json::to_string(&body.alert_rule_ids.unwrap_or_default())?;
    let description = normalize_opt_description(body.description);
    let now = now_iso();

    let id = state
        .db
        .insert_returning_id(
            "INSERT INTO sync_tasks \
             (task_uid, project_id, name, description, sync_mode, task_type, config_mode, source_engine, target_engine, source_ds_id, target_ds_id, resource_group_id, status, is_submitted, current_version, owner_ids_json, config_json, schedule_json, alert_rule_ids_json, creator_id, creator_name, created_at, updated_at) \
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'draft', 0, 1, ?, ?, ?, ?, ?, ?, ?, ?)",
            vec![
                task_uid.clone().into(),
                pid.into(),
                body.name.trim().into(),
                description.into(),
                body.sync_mode.clone().into(),
                task_type.into(),
                body.config_mode.unwrap_or_else(|| "form".into()).into(),
                src_eng.into(),
                tgt_eng.into(),
                body.source_ds_id.into(),
                body.target_ds_id.into(),
                rg_id.into(),
                owners_json.into(),
                cfg_json.clone().into(),
                sched_json.clone().into(),
                alerts_json.into(),
                Some(user.id).into(),
                Some(user.display_name.clone()).into(),
                now.clone().into(),
                now.clone().into(),
            ],
        )
        .await?;

    // Save version 1 snapshot
    state
        .db
        .execute(
            "INSERT INTO sync_task_versions (task_id, version, source_ds_id, target_ds_id, config_json, schedule_json, commit_message, is_submitted, created_by, created_by_name, created_at) \
             VALUES (?, 1, ?, ?, ?, ?, '初始创建', 0, ?, ?, ?)",
            vec![
                id.into(),
                Some(body.source_ds_id).into(),
                Some(body.target_ds_id).into(),
                cfg_json.into(),
                sched_json.into(),
                Some(user.id).into(),
                Some(user.display_name.clone()).into(),
                now.into(),
            ],
        )
        .await?;

    record_audit(
        &state.db,
        Some(pid),
        Some(user.id),
        Some(&user.username),
        extract_client_ip(&headers).as_deref(),
        "task.create",
        "task",
        Some(id),
        json!({ "name": body.name.trim(), "sync_mode": body.sync_mode }),
    )
    .await;

    let row = state
        .db
        .fetch_optional("SELECT * FROM sync_tasks WHERE id = ?", vec![id.into()])
        .await?
        .ok_or_else(|| ApiError::internal("failed to reload task"))?;
    Ok(Json(serialize_task(&row)))
}

#[derive(Deserialize)]
struct TaskUpdateIn {
    name: Option<String>,
    #[serde(default, deserialize_with = "deserialize_double_option")]
    description: Option<Option<String>>,
    task_type: Option<String>,
    config_mode: Option<String>,
    source_ds_id: Option<i64>,
    target_ds_id: Option<i64>,
    resource_group_id: Option<i64>,
    config: Option<Value>,
    schedule: Option<Value>,
    alert_rule_ids: Option<Vec<i64>>,
    owner_ids: Option<Vec<i64>>,
    commit_message: Option<String>,
}

async fn update_task(
    State(state): State<AppState>,
    user: AuthUser,
    Path((pid, id)): Path<(i64, i64)>,
    headers: HeaderMap,
    Json(body): Json<TaskUpdateIn>,
) -> ApiResult<Json<Value>> {
    require_resource_perm(&state.db, &user, pid, "task", id, "write", "task:write").await?;
    let existing = state
        .db
        .fetch_optional(
            "SELECT * FROM sync_tasks WHERE id = ? AND project_id = ?",
            vec![id.into(), pid.into()],
        )
        .await?
        .ok_or_else(|| ApiError::not_found("任务不存在"))?;
    ensure_not_locked_by_other(&existing, user.id)?;

    let sync_mode = existing.get_str("sync_mode")?;
    let status = existing.get_str("status")?;
    if sync_mode == "realtime" && (is_active_realtime_status(&status) || status == "pausing") {
        return Err(ApiError::conflict("实时任务正在运行或暂停中，请等待完全暂停或停止后再编辑配置"));
    }

    let new_src_id = body.source_ds_id.unwrap_or(existing.get_i64("source_ds_id")?);
    let new_tgt_id = body.target_ds_id.unwrap_or(existing.get_i64("target_ds_id")?);
    let src_row = state
        .db
        .fetch_optional(
            "SELECT name, engine_type, allowed_role FROM data_sources WHERE id = ? AND project_id = ?",
            vec![new_src_id.into(), pid.into()],
        )
        .await?
        .ok_or_else(|| ApiError::bad_request("源数据源不存在"))?;
    let tgt_row = state
        .db
        .fetch_optional(
            "SELECT name, engine_type, allowed_role FROM data_sources WHERE id = ? AND project_id = ?",
            vec![new_tgt_id.into(), pid.into()],
        )
        .await?
        .ok_or_else(|| ApiError::bad_request("目标数据源不存在"))?;
    enforce_ds_allowed_role(&src_row, true)?;
    enforce_ds_allowed_role(&tgt_row, false)?;
    if let Some(rg_id) = body.resource_group_id {
        crate::api::middleware::verify_resource_group_accessible(&state.db, pid, rg_id).await?;
    }
    require_resource_perm(
        &state.db,
        &user,
        pid,
        "datasource",
        new_src_id,
        "read",
        "datasource:read",
    )
    .await?;
    require_resource_perm(
        &state.db,
        &user,
        pid,
        "datasource",
        new_tgt_id,
        "read",
        "datasource:read",
    )
    .await?;
    let src_eng = src_row.get_str("engine_type")?;
    let tgt_eng = tgt_row.get_str("engine_type")?;
    crate::api::datasources::validate_file_data_source_access_by_id(
        &state, &user, pid, new_src_id, &src_eng,
    )
    .await?;
    crate::api::datasources::validate_file_data_source_access_by_id(
        &state, &user, pid, new_tgt_id, &tgt_eng,
    )
    .await?;

    let prev_cfg_val = existing.get_json("config_json");
    let mut new_cfg_val = match body.config {
        Some(inc) => merge_masked_json_secrets(&inc, &prev_cfg_val),
        None => prev_cfg_val,
    };
    normalize_task_config_endpoints(&mut new_cfg_val, new_src_id, &src_eng, new_tgt_id, &tgt_eng);
    validate_task_config(&sync_mode, &new_cfg_val)?;
    validate_extra_source_data_sources(&state, &user, pid, &new_cfg_val).await?;
    let cfg_json = serde_json::to_string(&new_cfg_val)?;
    let next_description = match body.description {
        Some(opt) => normalize_opt_description(opt),
        None => existing.get_opt_str("description")?,
    };
    let prev_sched_val = existing.get_json("schedule_json");
    let sched_json = match body.schedule {
        Some(inc) => Some(serde_json::to_string(&merge_masked_json_secrets(&inc, &prev_sched_val))?),
        None => existing.get_opt_str("schedule_json")?,
    };
    let owners_json = match body.owner_ids {
        Some(v) => serde_json::to_string(&v)?,
        None => existing.get_str("owner_ids_json")?,
    };
    let alerts_json = match body.alert_rule_ids {
        Some(v) => serde_json::to_string(&v)?,
        None => existing.get_str("alert_rule_ids_json")?,
    };

    let next_rg_id = match body.resource_group_id {
        Some(rg) => {
            crate::api::middleware::verify_resource_group_accessible(&state.db, pid, rg).await?;
            Some(rg)
        }
        None => existing.get_opt_i64("resource_group_id")?,
    };
    let cur_ver = existing.get_i64("current_version")?;
    let next_ver = cur_ver + 1;
    let now = now_iso();
    let updated = state
        .db
        .execute(
            "UPDATE sync_tasks SET name = ?, description = ?, task_type = ?, config_mode = ?, source_engine = ?, target_engine = ?, source_ds_id = ?, target_ds_id = ?, resource_group_id = ?, current_version = ?, owner_ids_json = ?, config_json = ?, schedule_json = ?, alert_rule_ids_json = ?, updated_at = ? \
             WHERE id = ? AND current_version = ?",
            vec![
                body.name.unwrap_or(existing.get_str("name")?).trim().into(),
                next_description.into(),
                body.task_type.unwrap_or(existing.get_str("task_type")?).into(),
                body.config_mode.unwrap_or(existing.get_str("config_mode")?).into(),
                src_eng.into(),
                tgt_eng.into(),
                new_src_id.into(),
                new_tgt_id.into(),
                next_rg_id.into(),
                next_ver.into(),
                owners_json.into(),
                cfg_json.clone().into(),
                sched_json.clone().into(),
                alerts_json.into(),
                now.clone().into(),
                id.into(),
                cur_ver.into(),
            ],
        )
        .await?;
    if updated != 1 {
        return Err(ApiError::conflict("任务版本已被并发修改，请刷新后重试"));
    }

    state
        .db
        .execute(
            "INSERT INTO sync_task_versions (task_id, version, source_ds_id, target_ds_id, config_json, schedule_json, commit_message, is_submitted, created_by, created_by_name, created_at) \
             VALUES (?, ?, ?, ?, ?, ?, ?, 0, ?, ?, ?)",
            vec![
                id.into(),
                next_ver.into(),
                Some(new_src_id).into(),
                Some(new_tgt_id).into(),
                cfg_json.into(),
                sched_json.into(),
                body.commit_message.unwrap_or_else(|| format!("保存草稿 v{}", next_ver)).into(),
                Some(user.id).into(),
                Some(user.display_name.clone()).into(),
                now.into(),
            ],
        )
        .await?;

    record_audit(
        &state.db,
        Some(pid),
        Some(user.id),
        Some(&user.username),
        extract_client_ip(&headers).as_deref(),
        "task.update",
        "task",
        Some(id),
        json!({ "version": next_ver }),
    )
    .await;

    let row = state
        .db
        .fetch_optional("SELECT * FROM sync_tasks WHERE id = ?", vec![id.into()])
        .await?
        .ok_or_else(|| ApiError::internal("failed to reload task"))?;
    Ok(Json(serialize_task(&row)))
}

async fn delete_task(
    State(state): State<AppState>,
    user: AuthUser,
    Path((pid, id)): Path<(i64, i64)>,
    headers: HeaderMap,
) -> ApiResult<Json<Value>> {
    require_resource_perm(&state.db, &user, pid, "task", id, "write", "task:write").await?;
    let existing = state
        .db
        .fetch_optional(
            "SELECT * FROM sync_tasks WHERE id = ? AND project_id = ?",
            vec![id.into(), pid.into()],
        )
        .await?
        .ok_or_else(|| ApiError::not_found("任务不存在"))?;
    ensure_not_locked_by_other(&existing, user.id)?;
    let status = existing.get_str("status")?;
    if is_active_realtime_status(&status) || matches!(status.as_str(), "pausing" | "recovering") {
        return Err(ApiError::conflict("任务正在运行、暂停或恢复中，请先彻底停止后再删除"));
    }
    let active_runs = state
        .db
        .fetch_count(
            "SELECT COUNT(*) AS cnt FROM sync_runs WHERE task_id = ? AND status IN ('pending', 'starting', 'running', 'running_snapshot', 'running_incremental', 'retry_waiting')",
            vec![id.into()],
        )
        .await?;
    if active_runs > 0 {
        return Err(ApiError::conflict("任务仍有活跃的运行实例，请先停止后再删除"));
    }
    state
        .db
        .execute("DELETE FROM sync_tasks WHERE id = ?", vec![id.into()])
        .await?;
    record_audit(
        &state.db,
        Some(pid),
        Some(user.id),
        Some(&user.username),
        extract_client_ip(&headers).as_deref(),
        "task.delete",
        "task",
        Some(id),
        json!({ "name": existing.get_str("name")? }),
    )
    .await;
    Ok(Json(json!({ "ok": true })))
}

async fn copy_task(
    State(state): State<AppState>,
    user: AuthUser,
    Path((pid, id)): Path<(i64, i64)>,
) -> ApiResult<Json<Value>> {
    require_resource_perm(&state.db, &user, pid, "task", id, "read", "task:read").await?;
    require_project_perm(&state.db, &user, pid, "task:write").await?;
    let src = state
        .db
        .fetch_optional(
            "SELECT * FROM sync_tasks WHERE id = ? AND project_id = ?",
            vec![id.into(), pid.into()],
        )
        .await?
        .ok_or_else(|| ApiError::not_found("任务不存在"))?;

    let new_uid = format!("rcdc-{}", &uuid::Uuid::new_v4().simple().to_string()[..12]);
    let new_name = format!("{}_copy", src.get_str("name")?);
    let src_ds_id = src.get_i64("source_ds_id")?;
    let tgt_ds_id = src.get_i64("target_ds_id")?;
    let cfg_json = src.get_str("config_json")?;
    let cfg_val: Value = serde_json::from_str(&cfg_json).unwrap_or(json!({}));
    let src_ds_row = state
        .db
        .fetch_optional(
            "SELECT name, engine_type, allowed_role FROM data_sources WHERE id = ? AND project_id = ?",
            vec![src_ds_id.into(), pid.into()],
        )
        .await?
        .ok_or_else(|| ApiError::bad_request("原任务关联的源数据源不存在或不属于当前项目"))?;
    let tgt_ds_row = state
        .db
        .fetch_optional(
            "SELECT name, engine_type, allowed_role FROM data_sources WHERE id = ? AND project_id = ?",
            vec![tgt_ds_id.into(), pid.into()],
        )
        .await?
        .ok_or_else(|| ApiError::bad_request("原任务关联的目标数据源不存在或不属于当前项目"))?;
    enforce_ds_allowed_role(&src_ds_row, true)?;
    enforce_ds_allowed_role(&tgt_ds_row, false)?;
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
    crate::api::datasources::validate_file_data_source_access_by_id(
        &state,
        &user,
        pid,
        src_ds_id,
        &src_ds_row.get_str("engine_type")?,
    )
    .await?;
    crate::api::datasources::validate_file_data_source_access_by_id(
        &state,
        &user,
        pid,
        tgt_ds_id,
        &tgt_ds_row.get_str("engine_type")?,
    )
    .await?;
    validate_extra_source_data_sources(&state, &user, pid, &cfg_val).await?;
    let sched_json = src.get_opt_str("schedule_json")?;
    let now = now_iso();
    let new_id = state
        .db
        .insert_returning_id(
            "INSERT INTO sync_tasks \
             (task_uid, project_id, name, description, sync_mode, task_type, config_mode, source_engine, target_engine, source_ds_id, target_ds_id, resource_group_id, status, is_submitted, current_version, owner_ids_json, config_json, schedule_json, alert_rule_ids_json, creator_id, creator_name, created_at, updated_at) \
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'draft', 0, 1, ?, ?, ?, ?, ?, ?, ?, ?)",
            vec![
                new_uid.into(),
                pid.into(),
                new_name.into(),
                src.get_opt_str("description")?.into(),
                src.get_str("sync_mode")?.into(),
                src.get_str("task_type")?.into(),
                src.get_str("config_mode")?.into(),
                src.get_str("source_engine")?.into(),
                src.get_str("target_engine")?.into(),
                src_ds_id.into(),
                tgt_ds_id.into(),
                src.get_opt_i64("resource_group_id")?.into(),
                serde_json::to_string(&vec![user.id])?.into(),
                cfg_json.clone().into(),
                sched_json.clone().into(),
                src.get_str("alert_rule_ids_json")?.into(),
                Some(user.id).into(),
                Some(user.display_name.clone()).into(),
                now.clone().into(),
                now.clone().into(),
            ],
        )
        .await?;
    state
        .db
        .execute(
            "INSERT INTO sync_task_versions (task_id, version, source_ds_id, target_ds_id, config_json, schedule_json, commit_message, is_submitted, created_by, created_by_name, created_at) \
             VALUES (?, 1, ?, ?, ?, ?, ?, 0, ?, ?, ?)",
            vec![
                new_id.into(),
                Some(src_ds_id).into(),
                Some(tgt_ds_id).into(),
                cfg_json.into(),
                sched_json.into(),
                format!("复制自任务 #{}", id).into(),
                Some(user.id).into(),
                Some(user.display_name.clone()).into(),
                now.into(),
            ],
        )
        .await?;
    Ok(Json(json!({ "id": new_id, "ok": true })))
}

#[derive(Deserialize, Default)]
struct SubmitIn {
    commit_message: Option<String>,
}

async fn submit_task(
    State(state): State<AppState>,
    user: AuthUser,
    Path((pid, id)): Path<(i64, i64)>,
    headers: HeaderMap,
    Json(body): Json<Option<SubmitIn>>,
) -> ApiResult<Json<Value>> {
    require_resource_perm(&state.db, &user, pid, "task", id, "write", "task:write").await?;
    let row = state
        .db
        .fetch_optional(
            "SELECT * FROM sync_tasks WHERE id = ? AND project_id = ?",
            vec![id.into(), pid.into()],
        )
        .await?
        .ok_or_else(|| ApiError::not_found("任务不存在"))?;
    ensure_not_locked_by_other(&row, user.id)?;

    let cur_ver = row.get_i64("current_version")?;
    let src_ds_id = row.get_i64("source_ds_id")?;
    let tgt_ds_id = row.get_i64("target_ds_id")?;
    let sync_mode = row.get_str("sync_mode")?;
    let cfg_json = row.get_str("config_json")?;
    let sched_opt = row.get_opt_str("schedule_json")?;

    // Re-verify datasource allowed_role, ACL, and local-file gate at publish time
    let src_ds_row = state
        .db
        .fetch_optional(
            "SELECT name, engine_type, allowed_role FROM data_sources WHERE id = ? AND project_id = ?",
            vec![src_ds_id.into(), pid.into()],
        )
        .await?
        .ok_or_else(|| ApiError::bad_request("源数据源不存在"))?;
    let tgt_ds_row = state
        .db
        .fetch_optional(
            "SELECT name, engine_type, allowed_role FROM data_sources WHERE id = ? AND project_id = ?",
            vec![tgt_ds_id.into(), pid.into()],
        )
        .await?
        .ok_or_else(|| ApiError::bad_request("目标数据源不存在"))?;
    enforce_ds_allowed_role(&src_ds_row, true)?;
    enforce_ds_allowed_role(&tgt_ds_row, false)?;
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
    crate::api::datasources::validate_file_data_source_access_by_id(
        &state,
        &user,
        pid,
        src_ds_id,
        &src_ds_row.get_str("engine_type")?,
    )
    .await?;
    crate::api::datasources::validate_file_data_source_access_by_id(
        &state,
        &user,
        pid,
        tgt_ds_id,
        &tgt_ds_row.get_str("engine_type")?,
    )
    .await?;
    let cfg_val: Value = serde_json::from_str(&cfg_json).unwrap_or(json!({}));
    validate_extra_source_data_sources(&state, &user, pid, &cfg_val).await?;

    let next_run_at = if sync_mode == "offline" {
        if let Some(ref s) = sched_opt {
            let val: Value = serde_json::from_str(s).unwrap_or(json!({}));
            compute_next_run_at(&val, Utc::now())
                .map_err(|e| ApiError::unprocessable(e.to_string()))?
                .map(|dt| dt.to_rfc3339_opts(chrono::SecondsFormat::Millis, true))
        } else {
            None
        }
    } else {
        None
    };

    let cur_status = row.get_str("status")?;
    let new_status = if cur_status == "draft" || (sync_mode == "offline" && cur_status == "stopped")
    {
        "submitted"
    } else {
        &cur_status
    };
    let now = now_iso();

    let updated = state
        .db
        .execute(
            "UPDATE sync_tasks \
             SET status = ?, is_submitted = 1, published_version = ?, published_source_ds_id = ?, \
                 published_target_ds_id = ?, published_config_json = ?, published_schedule_json = ?, \
                 next_run_at = ?, updated_at = ? \
             WHERE id = ? AND current_version = ?",
            vec![
                new_status.into(),
                cur_ver.into(),
                src_ds_id.into(),
                tgt_ds_id.into(),
                cfg_json.into(),
                sched_opt.into(),
                next_run_at.clone().into(),
                now.into(),
                id.into(),
                cur_ver.into(),
            ],
        )
        .await?;
    if updated != 1 {
        return Err(ApiError::conflict(
            "任务配置已被并发修改，请刷新后重新提交发布",
        ));
    }

    let msg = body
        .and_then(|b| b.commit_message)
        .unwrap_or_else(|| format!("提交发布 v{}", cur_ver));
    let _ = state
        .db
        .execute(
            "UPDATE sync_task_versions SET is_submitted = 1, commit_message = ? WHERE task_id = ? AND version = ?",
            vec![msg.into(), id.into(), cur_ver.into()],
        )
        .await;

    record_audit(
        &state.db,
        Some(pid),
        Some(user.id),
        Some(&user.username),
        extract_client_ip(&headers).as_deref(),
        "task.submit",
        "task",
        Some(id),
        json!({ "published_version": cur_ver, "next_run_at": next_run_at }),
    )
    .await;

    Ok(Json(json!({
        "ok": true,
        "published_version": cur_ver,
        "next_run_at": next_run_at,
    })))
}

async fn lock_task(
    State(state): State<AppState>,
    user: AuthUser,
    Path((pid, id)): Path<(i64, i64)>,
) -> ApiResult<Json<Value>> {
    require_resource_perm(&state.db, &user, pid, "task", id, "write", "task:write").await?;
    let row = state
        .db
        .fetch_optional(
            "SELECT * FROM sync_tasks WHERE id = ? AND project_id = ?",
            vec![id.into(), pid.into()],
        )
        .await?
        .ok_or_else(|| ApiError::not_found("任务不存在"))?;
    ensure_not_locked_by_other(&row, user.id)?;
    let exp = iso_after_secs(TASK_LOCK_TTL_SECS);
    state
        .db
        .execute(
            "UPDATE sync_tasks SET lock_user_id = ?, lock_username = ?, lock_expires_at = ?, updated_at = ? WHERE id = ?",
            vec![
                Some(user.id).into(),
                Some(user.username.clone()).into(),
                Some(exp.clone()).into(),
                now_iso().into(),
                id.into(),
            ],
        )
        .await?;
    Ok(Json(json!({ "ok": true, "lock_expires_at": exp })))
}

async fn unlock_task(
    State(state): State<AppState>,
    user: AuthUser,
    Path((pid, id)): Path<(i64, i64)>,
) -> ApiResult<Json<Value>> {
    require_resource_perm(&state.db, &user, pid, "task", id, "write", "task:write").await?;
    let row = state
        .db
        .fetch_optional(
            "SELECT * FROM sync_tasks WHERE id = ? AND project_id = ?",
            vec![id.into(), pid.into()],
        )
        .await?
        .ok_or_else(|| ApiError::not_found("任务不存在"))?;
    if !user.is_effective_super_admin() {
        ensure_not_locked_by_other(&row, user.id)?;
    }
    state
        .db
        .execute(
            "UPDATE sync_tasks SET lock_user_id = NULL, lock_username = NULL, lock_expires_at = NULL, updated_at = ? WHERE id = ?",
            vec![now_iso().into(), id.into()],
        )
        .await?;
    Ok(Json(json!({ "ok": true })))
}

async fn list_versions(
    State(state): State<AppState>,
    user: AuthUser,
    Path((pid, id)): Path<(i64, i64)>,
) -> ApiResult<Json<Value>> {
    require_resource_perm(&state.db, &user, pid, "task", id, "read", "task:read").await?;
    state
        .db
        .fetch_optional(
            "SELECT id FROM sync_tasks WHERE id = ? AND project_id = ?",
            vec![id.into(), pid.into()],
        )
        .await?
        .ok_or_else(|| ApiError::not_found("任务不存在"))?;
    let rows = state
        .db
        .fetch_all(
            "SELECT * FROM sync_task_versions WHERE task_id = ? ORDER BY version DESC",
            vec![id.into()],
        )
        .await?;
    let items: Vec<Value> = rows
        .into_iter()
        .map(|r| {
            json!({
                "id": r.get_i64("id").unwrap_or(0),
                "version": r.get_i64("version").unwrap_or(1),
                "source_ds_id": r.get_opt_i64("source_ds_id").ok().flatten(),
                "target_ds_id": r.get_opt_i64("target_ds_id").ok().flatten(),
                "config": mask_json_secrets(&r.get_json("config_json")),
                "schedule": mask_json_secrets(&r.get_json("schedule_json")),
                "commit_message": r.get_opt_str("commit_message").ok().flatten(),
                "is_submitted": r.get_bool("is_submitted").unwrap_or(false),
                "created_by_name": r.get_opt_str("created_by_name").ok().flatten(),
                "created_at": r.get_str("created_at").unwrap_or_default(),
            })
        })
        .collect();
    Ok(Json(json!({ "items": items })))
}

#[derive(Deserialize)]
struct VersionDiffQuery {
    from: i64,
    to: i64,
}

fn collect_json_diffs(prefix: &str, left: &Value, right: &Value, out: &mut Vec<Value>) {
    if left == right {
        return;
    }
    match (left, right) {
        (Value::Object(lm), Value::Object(rm)) => {
            let mut keys: Vec<&String> = lm.keys().chain(rm.keys()).collect();
            keys.sort();
            keys.dedup();
            for k in keys {
                let path = if prefix.is_empty() {
                    k.clone()
                } else {
                    format!("{}.{}", prefix, k)
                };
                match (lm.get(k), rm.get(k)) {
                    (Some(lv), Some(rv)) => collect_json_diffs(&path, lv, rv, out),
                    (Some(lv), None) => out.push(json!({ "path": path, "kind": "removed", "before": lv, "after": Value::Null })),
                    (None, Some(rv)) => out.push(json!({ "path": path, "kind": "added", "before": Value::Null, "after": rv })),
                    (None, None) => {}
                }
            }
        }
        _ => out.push(json!({ "path": prefix, "kind": "changed", "before": left, "after": right })),
    }
}

async fn diff_versions(
    State(state): State<AppState>,
    user: AuthUser,
    Path((pid, id)): Path<(i64, i64)>,
    Query(q): Query<VersionDiffQuery>,
) -> ApiResult<Json<Value>> {
    require_resource_perm(&state.db, &user, pid, "task", id, "read", "task:read").await?;
    state
        .db
        .fetch_optional(
            "SELECT id FROM sync_tasks WHERE id = ? AND project_id = ?",
            vec![id.into(), pid.into()],
        )
        .await?
        .ok_or_else(|| ApiError::not_found("任务不存在"))?;
    let v_from = state
        .db
        .fetch_optional(
            "SELECT config_json, schedule_json FROM sync_task_versions WHERE task_id = ? AND version = ?",
            vec![id.into(), q.from.into()],
        )
        .await?
        .ok_or_else(|| ApiError::not_found(format!("版本 v{} 不存在", q.from)))?;
    let v_to = state
        .db
        .fetch_optional(
            "SELECT config_json, schedule_json FROM sync_task_versions WHERE task_id = ? AND version = ?",
            vec![id.into(), q.to.into()],
        )
        .await?
        .ok_or_else(|| ApiError::not_found(format!("版本 v{} 不存在", q.to)))?;
    let left = json!({
        "config": mask_json_secrets(&v_from.get_json("config_json")),
        "schedule": mask_json_secrets(&v_from.get_json("schedule_json")),
    });
    let right = json!({
        "config": mask_json_secrets(&v_to.get_json("config_json")),
        "schedule": mask_json_secrets(&v_to.get_json("schedule_json")),
    });
    let mut diffs = Vec::new();
    collect_json_diffs("", &left, &right, &mut diffs);
    Ok(Json(json!({
        "from_version": q.from,
        "to_version": q.to,
        "diff_count": diffs.len(),
        "diffs": diffs,
        "left": left,
        "right": right,
    })))
}

async fn rollback_version(
    State(state): State<AppState>,
    user: AuthUser,
    Path((pid, id, ver)): Path<(i64, i64, i64)>,
    headers: HeaderMap,
) -> ApiResult<Json<Value>> {
    require_resource_perm(&state.db, &user, pid, "task", id, "write", "task:write").await?;
    let task = state
        .db
        .fetch_optional(
            "SELECT * FROM sync_tasks WHERE id = ? AND project_id = ?",
            vec![id.into(), pid.into()],
        )
        .await?
        .ok_or_else(|| ApiError::not_found("任务不存在"))?;
    ensure_not_locked_by_other(&task, user.id)?;
    let sync_mode = task.get_str("sync_mode")?;
    let status = task.get_str("status")?;
    if sync_mode == "realtime" && (is_active_realtime_status(&status) || status == "pausing") {
        return Err(ApiError::conflict("实时任务正在运行中，请先暂停或停止后再回滚版本"));
    }

    let target_v = state
        .db
        .fetch_optional(
            "SELECT * FROM sync_task_versions WHERE task_id = ? AND version = ?",
            vec![id.into(), ver.into()],
        )
        .await?
        .ok_or_else(|| ApiError::not_found(format!("版本 v{} 不存在", ver)))?;

    let restored_src_id = target_v
        .get_opt_i64("source_ds_id")?
        .unwrap_or(task.get_i64("source_ds_id")?);
    let restored_tgt_id = target_v
        .get_opt_i64("target_ds_id")?
        .unwrap_or(task.get_i64("target_ds_id")?);
    let src_row = state
        .db
        .fetch_optional(
            "SELECT name, engine_type, allowed_role FROM data_sources WHERE id = ? AND project_id = ?",
            vec![restored_src_id.into(), pid.into()],
        )
        .await?
        .ok_or_else(|| ApiError::bad_request("历史版本引用的源数据源已不存在"))?;
    let tgt_row = state
        .db
        .fetch_optional(
            "SELECT name, engine_type, allowed_role FROM data_sources WHERE id = ? AND project_id = ?",
            vec![restored_tgt_id.into(), pid.into()],
        )
        .await?
        .ok_or_else(|| ApiError::bad_request("历史版本引用的目标数据源已不存在"))?;
    enforce_ds_allowed_role(&src_row, true)?;
    enforce_ds_allowed_role(&tgt_row, false)?;
    require_resource_perm(
        &state.db,
        &user,
        pid,
        "datasource",
        restored_src_id,
        "read",
        "datasource:read",
    )
    .await?;
    require_resource_perm(
        &state.db,
        &user,
        pid,
        "datasource",
        restored_tgt_id,
        "read",
        "datasource:read",
    )
    .await?;

    let cfg_json = target_v.get_str("config_json")?;
    let cfg_val: Value = serde_json::from_str(&cfg_json).unwrap_or(json!({}));
    validate_task_config(&sync_mode, &cfg_val)?;
    let sched_json = target_v.get_opt_str("schedule_json")?;
    let src_eng = src_row.get_str("engine_type")?;
    let tgt_eng = tgt_row.get_str("engine_type")?;
    crate::api::datasources::validate_file_data_source_access_by_id(
        &state,
        &user,
        pid,
        restored_src_id,
        &src_eng,
    )
    .await?;
    crate::api::datasources::validate_file_data_source_access_by_id(
        &state,
        &user,
        pid,
        restored_tgt_id,
        &tgt_eng,
    )
    .await?;
    validate_extra_source_data_sources(&state, &user, pid, &cfg_val).await?;
    let cur_ver = task.get_i64("current_version")?;
    let next_ver = cur_ver + 1;
    let now = now_iso();

    let updated = state
        .db
        .execute(
            "UPDATE sync_tasks SET source_ds_id = ?, target_ds_id = ?, source_engine = ?, target_engine = ?, current_version = ?, config_json = ?, schedule_json = ?, updated_at = ? WHERE id = ? AND current_version = ?",
            vec![
                restored_src_id.into(),
                restored_tgt_id.into(),
                src_eng.into(),
                tgt_eng.into(),
                next_ver.into(),
                cfg_json.clone().into(),
                sched_json.clone().into(),
                now.clone().into(),
                id.into(),
                cur_ver.into(),
            ],
        )
        .await?;
    if updated != 1 {
        return Err(ApiError::conflict("任务版本已被并发修改，请刷新后重试"));
    }
    state
        .db
        .execute(
            "INSERT INTO sync_task_versions (task_id, version, source_ds_id, target_ds_id, config_json, schedule_json, commit_message, is_submitted, created_by, created_by_name, created_at) \
             VALUES (?, ?, ?, ?, ?, ?, ?, 0, ?, ?, ?)",
            vec![
                id.into(),
                next_ver.into(),
                Some(restored_src_id).into(),
                Some(restored_tgt_id).into(),
                cfg_json.into(),
                sched_json.into(),
                format!("从 v{} 回滚生成 v{}", ver, next_ver).into(),
                Some(user.id).into(),
                Some(user.display_name.clone()).into(),
                now.into(),
            ],
        )
        .await?;

    record_audit(
        &state.db,
        Some(pid),
        Some(user.id),
        Some(&user.username),
        extract_client_ip(&headers).as_deref(),
        "task.rollback",
        "task",
        Some(id),
        json!({ "from_version": ver, "new_version": next_ver }),
    )
    .await;

    Ok(Json(json!({ "ok": true, "new_version": next_ver })))
}

#[derive(Deserialize)]
struct BatchOfflineTableItem {
    source_db: String,
    source_table: String,
    target_db: String,
    target_table: String,
    split_pk: Option<String>,
}

#[derive(Deserialize)]
struct BatchCreateOfflineIn {
    batch_name: String,
    source_ds_id: i64,
    target_ds_id: i64,
    resource_group_id: Option<i64>,
    name_prefix: Option<String>,
    write_mode: Option<String>,
    truncate_before_write: Option<bool>,
    auto_create_table: Option<bool>,
    schedule: Option<Value>,
    tables: Vec<BatchOfflineTableItem>,
}

async fn batch_create_offline(
    State(state): State<AppState>,
    user: AuthUser,
    Path(pid): Path<i64>,
    Json(body): Json<BatchCreateOfflineIn>,
) -> ApiResult<Json<Value>> {
    require_project_perm(&state.db, &user, pid, "task:write").await?;
    let src_row = state
        .db
        .fetch_optional(
            "SELECT name, engine_type, allowed_role FROM data_sources WHERE id = ? AND project_id = ?",
            vec![body.source_ds_id.into(), pid.into()],
        )
        .await?
        .ok_or_else(|| ApiError::bad_request("源数据源不存在"))?;
    let tgt_row = state
        .db
        .fetch_optional(
            "SELECT name, engine_type, allowed_role FROM data_sources WHERE id = ? AND project_id = ?",
            vec![body.target_ds_id.into(), pid.into()],
        )
        .await?
        .ok_or_else(|| ApiError::bad_request("目标数据源不存在"))?;
    enforce_ds_allowed_role(&src_row, true)?;
    enforce_ds_allowed_role(&tgt_row, false)?;
    let effective_rg_id = match body.resource_group_id {
        Some(rg_id) => {
            crate::api::middleware::verify_resource_group_accessible(&state.db, pid, rg_id).await?;
            Some(rg_id)
        }
        None => state
            .db
            .fetch_optional(
                "SELECT id FROM resource_groups WHERE name = 'default' AND project_id IS NULL",
                vec![],
            )
            .await?
            .and_then(|r| r.get_i64("id").ok()),
    };
    require_resource_perm(
        &state.db,
        &user,
        pid,
        "datasource",
        body.source_ds_id,
        "read",
        "datasource:read",
    )
    .await?;
    require_resource_perm(
        &state.db,
        &user,
        pid,
        "datasource",
        body.target_ds_id,
        "read",
        "datasource:read",
    )
    .await?;
    let src_eng = src_row.get_str("engine_type")?;
    let tgt_eng = tgt_row.get_str("engine_type")?;
    crate::api::datasources::validate_file_data_source_access_by_id(
        &state,
        &user,
        pid,
        body.source_ds_id,
        &src_eng,
    )
    .await?;
    crate::api::datasources::validate_file_data_source_access_by_id(
        &state,
        &user,
        pid,
        body.target_ds_id,
        &tgt_eng,
    )
    .await?;

    let prefix = body.name_prefix.unwrap_or_else(|| "offline".into());
    let write_mode = body.write_mode.unwrap_or_else(|| "upsert".into());
    let sched_str = body.schedule.as_ref().map(serde_json::to_string).transpose()?;
    let now = now_iso();
    let mut details = Vec::new();
    let mut success_count = 0i64;
    let mut failed_count = 0i64;

    for tbl in &body.tables {
        let task_name = format!("{}_{}_{}", prefix, tbl.source_db, tbl.source_table);
        let task_uid = format!("rcdc-{}", &uuid::Uuid::new_v4().simple().to_string()[..12]);
        let cfg = json!({
            "source": {
                "engine_type": src_eng,
                "data_source_id": body.source_ds_id,
                "database": tbl.source_db,
                "table": tbl.source_table,
                "split_pk": tbl.split_pk,
            },
            "target": {
                "engine_type": tgt_eng,
                "data_source_id": body.target_ds_id,
                "database": tbl.target_db,
                "table": tbl.target_table,
                "write_mode": write_mode,
                "truncate_before_write": body.truncate_before_write.unwrap_or(false),
                "auto_create_table": body.auto_create_table.unwrap_or(true),
            },
            "field_mappings": [],
            "channel": { "concurrency": 2, "dirty_threshold": 0, "rate_limit": -1 }
        });
        let cfg_str = serde_json::to_string(&cfg)?;
        match state
            .db
            .insert_returning_id(
                "INSERT INTO sync_tasks \
                 (task_uid, project_id, name, sync_mode, task_type, config_mode, source_engine, target_engine, source_ds_id, target_ds_id, resource_group_id, status, is_submitted, current_version, owner_ids_json, config_json, schedule_json, alert_rule_ids_json, creator_id, creator_name, created_at, updated_at) \
                 VALUES (?, ?, ?, 'offline', 'single_table', 'form', ?, ?, ?, ?, ?, 'draft', 0, 1, ?, ?, ?, '[]', ?, ?, ?, ?)",
                vec![
                    task_uid.into(),
                    pid.into(),
                    task_name.clone().into(),
                    src_eng.clone().into(),
                    tgt_eng.clone().into(),
                    body.source_ds_id.into(),
                    body.target_ds_id.into(),
                    effective_rg_id.into(),
                    serde_json::to_string(&vec![user.id])?.into(),
                    cfg_str.clone().into(),
                    sched_str.clone().into(),
                    Some(user.id).into(),
                    Some(user.display_name.clone()).into(),
                    now.clone().into(),
                    now.clone().into(),
                ],
            )
            .await
        {
            Ok(tid) => {
                let _ = state
                    .db
                    .execute(
                        "INSERT INTO sync_task_versions (task_id, version, source_ds_id, target_ds_id, config_json, schedule_json, commit_message, is_submitted, created_by, created_by_name, created_at) \
                         VALUES (?, 1, ?, ?, ?, ?, '批量离线任务初始创建', 0, ?, ?, ?)",
                        vec![
                            tid.into(),
                            Some(body.source_ds_id).into(),
                            Some(body.target_ds_id).into(),
                            cfg_str.into(),
                            sched_str.clone().into(),
                            Some(user.id).into(),
                            Some(user.display_name.clone()).into(),
                            now.clone().into(),
                        ],
                    )
                    .await;
                success_count += 1;
                details.push(json!({
                    "task_id": tid,
                    "name": task_name,
                    "source_table": format!("{}.{}", tbl.source_db, tbl.source_table),
                    "target_table": format!("{}.{}", tbl.target_db, tbl.target_table),
                    "status": "success",
                }));
            }
            Err(e) => {
                failed_count += 1;
                details.push(json!({
                    "name": task_name,
                    "source_table": format!("{}.{}", tbl.source_db, tbl.source_table),
                    "status": "failed",
                    "error": e.to_string(),
                }));
            }
        }
    }

    let job_id = state
        .db
        .insert_returning_id(
            "INSERT INTO sync_batch_create_jobs (project_id, name, source_ds_id, target_ds_id, total_count, success_count, failed_count, status, details_json, created_by, created_by_name, created_at) \
             VALUES (?, ?, ?, ?, ?, ?, ?, 'completed', ?, ?, ?, ?)",
            vec![
                pid.into(),
                body.batch_name.into(),
                Some(body.source_ds_id).into(),
                Some(body.target_ds_id).into(),
                (body.tables.len() as i64).into(),
                success_count.into(),
                failed_count.into(),
                serde_json::to_string(&details)?.into(),
                Some(user.id).into(),
                Some(user.display_name.clone()).into(),
                now.into(),
            ],
        )
        .await?;

    Ok(Json(json!({
        "job_id": job_id,
        "total_count": body.tables.len(),
        "success_count": success_count,
        "failed_count": failed_count,
        "details": details,
    })))
}

async fn list_batch_create_jobs(
    State(state): State<AppState>,
    user: AuthUser,
    Path(pid): Path<i64>,
) -> ApiResult<Json<Value>> {
    require_project_perm(&state.db, &user, pid, "task:read").await?;
    let rows = state
        .db
        .fetch_all(
            "SELECT * FROM sync_batch_create_jobs WHERE project_id = ? ORDER BY id DESC LIMIT 50",
            vec![pid.into()],
        )
        .await?;
    let items: Vec<Value> = rows
        .into_iter()
        .map(|r| {
            json!({
                "id": r.get_i64("id").unwrap_or(0),
                "name": r.get_str("name").unwrap_or_default(),
                "total_count": r.get_i64("total_count").unwrap_or(0),
                "success_count": r.get_i64("success_count").unwrap_or(0),
                "failed_count": r.get_i64("failed_count").unwrap_or(0),
                "status": r.get_str("status").unwrap_or_default(),
                "details": r.get_json("details_json"),
                "created_by_name": r.get_opt_str("created_by_name").ok().flatten(),
                "created_at": r.get_str("created_at").unwrap_or_default(),
            })
        })
        .collect();
    Ok(Json(json!({ "items": items })))
}

async fn export_task(
    State(state): State<AppState>,
    user: AuthUser,
    Path((pid, id)): Path<(i64, i64)>,
) -> ApiResult<Json<Value>> {
    require_resource_perm(&state.db, &user, pid, "task", id, "read", "task:read").await?;
    let row = state
        .db
        .fetch_optional(
            "SELECT * FROM sync_tasks WHERE id = ? AND project_id = ?",
            vec![id.into(), pid.into()],
        )
        .await?
        .ok_or_else(|| ApiError::not_found("任务不存在"))?;
    Ok(Json(json!({
        "format": "rustcdc-task-v1",
        "exported_at": now_iso(),
        "name": row.get_str("name")?,
        "description": row.get_opt_str("description")?,
        "sync_mode": row.get_str("sync_mode")?,
        "task_type": row.get_str("task_type")?,
        "source_engine": row.get_str("source_engine")?,
        "target_engine": row.get_str("target_engine")?,
        "config": mask_json_secrets(&row.get_json("config_json")),
        "schedule": mask_json_secrets(&row.get_json("schedule_json")),
    })))
}

#[derive(Deserialize, Default)]
struct PromoteRealtimeIn {
    name: Option<String>,
    read_mode: Option<String>,
    startup_mode: Option<String>,
}

async fn promote_offline_to_realtime(
    State(state): State<AppState>,
    user: AuthUser,
    Path((pid, id)): Path<(i64, i64)>,
    headers: HeaderMap,
    body: Option<Json<PromoteRealtimeIn>>,
) -> ApiResult<Json<Value>> {
    require_resource_perm(&state.db, &user, pid, "task", id, "read", "task:read").await?;
    require_project_perm(&state.db, &user, pid, "task:write").await?;
    let existing = state
        .db
        .fetch_optional(
            "SELECT * FROM sync_tasks WHERE id = ? AND project_id = ?",
            vec![id.into(), pid.into()],
        )
        .await?
        .ok_or_else(|| ApiError::not_found("任务不存在"))?;

    if existing.get_str("sync_mode")? != "offline" {
        return Err(ApiError::bad_request("仅离线任务支持升级转换为实时同步任务"));
    }
    let src_eng = existing.get_str("source_engine")?;
    let tgt_eng = existing.get_str("target_engine")?;
    let caps = crate::domain::engines::engine_capabilities();
    let src_supports_rt = caps
        .iter()
        .find(|c| c.engine == src_eng)
        .is_some_and(|c| c.realtime_source);
    let tgt_supports_rt = caps
        .iter()
        .find(|c| c.engine == tgt_eng)
        .is_some_and(|c| c.realtime_target);
    if !src_supports_rt {
        return Err(ApiError::unprocessable(format!(
            "源引擎 '{}' 不支持实时 CDC 增量采集，无法转为实时任务",
            src_eng
        )));
    }
    if !tgt_supports_rt {
        return Err(ApiError::unprocessable(format!(
            "目标引擎 '{}' 不支持实时同步写入，无法转为实时任务",
            tgt_eng
        )));
    }

    let source_ds_id = existing.get_i64("source_ds_id")?;
    let target_ds_id = existing.get_i64("target_ds_id")?;
    let src_ds_row = state
        .db
        .fetch_optional(
            "SELECT name, engine_type, allowed_role FROM data_sources WHERE id = ? AND project_id = ?",
            vec![source_ds_id.into(), pid.into()],
        )
        .await?
        .ok_or_else(|| ApiError::bad_request("原任务关联的源数据源不存在或不属于当前项目"))?;
    let tgt_ds_row = state
        .db
        .fetch_optional(
            "SELECT name, engine_type, allowed_role FROM data_sources WHERE id = ? AND project_id = ?",
            vec![target_ds_id.into(), pid.into()],
        )
        .await?
        .ok_or_else(|| ApiError::bad_request("原任务关联的目标数据源不存在或不属于当前项目"))?;
    enforce_ds_allowed_role(&src_ds_row, true)?;
    enforce_ds_allowed_role(&tgt_ds_row, false)?;
    require_resource_perm(
        &state.db,
        &user,
        pid,
        "datasource",
        source_ds_id,
        "read",
        "datasource:read",
    )
    .await?;
    require_resource_perm(
        &state.db,
        &user,
        pid,
        "datasource",
        target_ds_id,
        "read",
        "datasource:read",
    )
    .await?;
    crate::api::datasources::validate_file_data_source_access_by_id(
        &state,
        &user,
        pid,
        source_ds_id,
        &src_ds_row.get_str("engine_type")?,
    )
    .await?;
    crate::api::datasources::validate_file_data_source_access_by_id(
        &state,
        &user,
        pid,
        target_ds_id,
        &tgt_ds_row.get_str("engine_type")?,
    )
    .await?;
    let off_cfg: rustcdc_protocol::OfflineTaskConfig =
        serde_json::from_value(existing.get_json("config_json")).map_err(|e| {
            ApiError::bad_request(format!("解析离线任务配置失败，无法自动转换: {}", e))
        })?;

    let req = body.map(|Json(b)| b).unwrap_or_default();
    let read_mode = req
        .read_mode
        .as_deref()
        .filter(|s| matches!(*s, "full_and_incremental" | "incremental_only"))
        .unwrap_or("full_and_incremental");
    // Default to `initial` so rustcdc captures a consistent pre-snapshot CDC anchor/slot
    // before streaming incremental changes (zero lost-transaction gap).
    let startup_mode = req
        .startup_mode
        .as_deref()
        .filter(|s| matches!(*s, "initial" | "latest_offset"))
        .unwrap_or("initial");

    let new_name = req
        .name
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| format!("{} (实时)", existing.get_str("name").unwrap_or_default()));

    let mut table_override = json!({
        "source_db": off_cfg.source.database,
        "source_table": off_cfg.source.table,
        "target_db": off_cfg.target.database,
        "target_table": off_cfg.target.table,
        "field_mappings": off_cfg.field_mappings,
    });
    if let Some(ref wf) = off_cfg.source.where_clause {
        if !wf.trim().is_empty() {
            table_override["where_filter"] = json!(wf);
        }
    }
    if let Some(ref csql) = off_cfg.source.custom_sql {
        if !csql.trim().is_empty() {
            table_override["custom_sql"] = json!(csql);
            if let Some(ref pk) = off_cfg.source.split_pk {
                if !pk.trim().is_empty() {
                    table_override["custom_sql_pk_column"] = json!(pk);
                }
            }
        }
    }

    let rt_config = json!({
        "task_type": "single_table",
        "source": {
            "engine_type": src_eng,
            "data_source_id": source_ds_id,
            "scope_mode": "selected_tables",
            "read_mode": read_mode,
            "startup_position": {
                "mode": startup_mode,
            },
            "selected_tables": [{
                "database": off_cfg.source.database,
                "table": off_cfg.source.table,
            }],
            "database_rules": [],
            "advanced_params": off_cfg.source.advanced_params,
        },
        "target": {
            "engine_type": tgt_eng,
            "data_source_id": target_ds_id,
            "case_strategy": "keep_source",
            "auto_create_table": off_cfg.target.auto_create_table,
            "table_overrides": [table_override],
            "advanced_params": off_cfg.target.advanced_params,
        },
        "runtime": {
            "snapshot_concurrency": off_cfg.channel.concurrency.clamp(1, 16),
        }
    });
    validate_task_config("realtime", &rt_config)?;

    let task_uid = format!("rcdc-{}", &uuid::Uuid::new_v4().simple().to_string()[..12]);
    let cfg_json = serde_json::to_string(&rt_config)?;
    let now = now_iso();
    let new_id = state
        .db
        .insert_returning_id(
            "INSERT INTO sync_tasks \
             (task_uid, project_id, name, description, sync_mode, task_type, config_mode, source_engine, target_engine, source_ds_id, target_ds_id, resource_group_id, status, is_submitted, current_version, owner_ids_json, config_json, schedule_json, alert_rule_ids_json, creator_id, creator_name, created_at, updated_at) \
             VALUES (?, ?, ?, ?, 'realtime', 'single_table', 'form', ?, ?, ?, ?, ?, 'draft', 0, 1, ?, ?, NULL, ?, ?, ?, ?, ?)",
            vec![
                task_uid.into(),
                pid.into(),
                new_name.clone().into(),
                Some(format!("由离线任务 #{} 升级转换（全量+无损锚点增量）", id)).into(),
                src_eng.into(),
                tgt_eng.into(),
                source_ds_id.into(),
                target_ds_id.into(),
                existing.get_opt_i64("resource_group_id")?.into(),
                existing.get_str("owner_ids_json")?.into(),
                cfg_json.clone().into(),
                existing.get_str("alert_rule_ids_json")?.into(),
                Some(user.id).into(),
                Some(user.display_name.clone()).into(),
                now.clone().into(),
                now.clone().into(),
            ],
        )
        .await?;

    state
        .db
        .execute(
            "INSERT INTO sync_task_versions (task_id, version, source_ds_id, target_ds_id, config_json, schedule_json, commit_message, is_submitted, created_by, created_by_name, created_at) \
             VALUES (?, 1, ?, ?, ?, NULL, ?, 0, ?, ?, ?)",
            vec![
                new_id.into(),
                Some(source_ds_id).into(),
                Some(target_ds_id).into(),
                cfg_json.into(),
                format!("由离线任务 #{} 升级为实时同步任务", id).into(),
                Some(user.id).into(),
                Some(user.display_name.clone()).into(),
                now.into(),
            ],
        )
        .await?;

    record_audit(
        &state.db,
        Some(pid),
        Some(user.id),
        Some(&user.username),
        extract_client_ip(&headers).as_deref(),
        "task.promote_realtime",
        "task",
        Some(new_id),
        json!({ "from_offline_task_id": id, "name": new_name, "read_mode": read_mode, "startup_mode": startup_mode }),
    )
    .await;

    let row = state
        .db
        .fetch_optional("SELECT * FROM sync_tasks WHERE id = ?", vec![new_id.into()])
        .await?
        .ok_or_else(|| ApiError::internal("failed to reload promoted realtime task"))?;
    Ok(Json(serialize_task(&row)))
}

async fn import_task(
    State(state): State<AppState>,
    user: AuthUser,
    Path(pid): Path<i64>,
    headers: HeaderMap,
    Json(body): Json<TaskCreateIn>,
) -> ApiResult<Json<Value>> {
    create_task(State(state), user, Path(pid), headers, Json(body)).await
}

#[derive(Deserialize)]
struct TransformPreviewIn {
    sample_row: serde_json::Map<String, Value>,
    field_mappings: Vec<rustcdc_protocol::FieldMappingItem>,
    biz_date: Option<String>,
    where_filter: Option<String>,
}

async fn preview_transform(
    State(state): State<AppState>,
    user: AuthUser,
    Path(pid): Path<i64>,
    Json(body): Json<TransformPreviewIn>,
) -> ApiResult<Json<Value>> {
    require_project_perm(&state.db, &user, pid, "task:read").await?;
    let mut cols = Vec::with_capacity(body.sample_row.len());
    let mut vals = Vec::with_capacity(body.sample_row.len());
    for (k, v) in body.sample_row {
        cols.push(k);
        vals.push(rustcdc_protocol::CellValue::from_json_value(v));
    }
    let input_row = rustcdc_protocol::RowRecord {
        columns: cols,
        values: vals,
    };

    let matched_filter = match body.where_filter.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        Some(expr) => {
            let filter = rustcdc_engine::RowFilterExpr::parse(expr)
                .map_err(|e| ApiError::unprocessable(format!("行过滤 WHERE 语法错误: {}", e)))?;
            filter.eval(&input_row).unwrap_or(false)
        }
        None => true,
    };

    let biz = body
        .biz_date
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(shanghai_today_biz_date);
    let mapped = if body.field_mappings.is_empty() {
        input_row
    } else {
        rustcdc_engine::apply_field_mappings(
            &input_row,
            &body.field_mappings,
            &biz,
            &std::collections::BTreeMap::new(),
        )
        .map_err(|e| ApiError::unprocessable(format!("字段映射转换失败: {}", e)))?
    };

    fn cell_to_json(v: rustcdc_protocol::CellValue) -> Value {
        match v {
            rustcdc_protocol::CellValue::Null => Value::Null,
            rustcdc_protocol::CellValue::Bool(b) => Value::Bool(b),
            rustcdc_protocol::CellValue::Int(i) => json!(i),
            rustcdc_protocol::CellValue::UInt(u) => json!(u),
            rustcdc_protocol::CellValue::Float(f) => json!(f),
            rustcdc_protocol::CellValue::Decimal(d) => Value::String(d),
            rustcdc_protocol::CellValue::String(s) => Value::String(s),
            rustcdc_protocol::CellValue::Bytes(b) => Value::String(hex::encode(b)),
            rustcdc_protocol::CellValue::Json(j) => j,
            rustcdc_protocol::CellValue::Array(arr) => {
                Value::Array(arr.into_iter().map(cell_to_json).collect())
            }
            rustcdc_protocol::CellValue::Map(map) => {
                let mut m = serde_json::Map::new();
                for (k, val) in map {
                    m.insert(k, cell_to_json(val));
                }
                Value::Object(m)
            }
        }
    }

    let mut out_obj = serde_json::Map::new();
    for (c, v) in mapped.columns.into_iter().zip(mapped.values) {
        out_obj.insert(c, cell_to_json(v));
    }

    Ok(Json(json!({
        "matched_filter": matched_filter,
        "output_row": Value::Object(out_obj),
        "biz_date": biz,
    })))
}

#[derive(Deserialize)]
struct ParseJsonSchemaIn {
    input_text: String,
    #[serde(default = "default_parse_mode")]
    mode: String,
    records_path: Option<String>,
    #[serde(default = "default_parse_max_depth")]
    max_depth: usize,
    #[serde(default = "default_parse_case")]
    case_strategy: String,
    #[serde(default = "default_parse_target_engine")]
    target_engine: String,
}

fn default_parse_mode() -> String {
    "auto".to_string()
}

fn default_parse_max_depth() -> usize {
    8
}

fn default_parse_case() -> String {
    "keep_source".to_string()
}

fn default_parse_target_engine() -> String {
    "doris".to_string()
}

async fn parse_json_schema_api(
    State(state): State<AppState>,
    user: AuthUser,
    Path(pid): Path<i64>,
    Json(body): Json<ParseJsonSchemaIn>,
) -> ApiResult<Json<Value>> {
    require_project_perm(&state.db, &user, pid, "task:read").await?;
    let res = crate::services::json_schema_mapper::parse_json_or_schema(
        &body.input_text,
        &body.mode,
        body.records_path.as_deref(),
        body.max_depth,
        &body.case_strategy,
        &body.target_engine,
    )
    .map_err(ApiError::unprocessable)?;
    Ok(Json(serde_json::to_value(res).unwrap_or_else(|_| json!({}))))
}
