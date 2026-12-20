use crate::api::middleware::{
    load_denied_resource_ids, require_cluster_read_perm, require_project_perm,
    require_resource_perm, require_system_perm,
};
use crate::db::{now_iso, DbParam};
use crate::domain::cron_sched::shanghai_today_biz_date;
use crate::domain::engines::{advanced_param_catalog, engine_capabilities};
use crate::domain::rbac::AuthUser;
use crate::error::{ApiError, ApiResult};
use crate::services::orchestrator::{enqueue_command, trigger_offline_run};
use crate::AppState;
use axum::{
    extract::{Path, Query, State},
    response::sse::{Event, KeepAlive, Sse},
    routing::{get, post},
    Json, Router,
};
use futures::stream::Stream;
use serde::Deserialize;
use serde_json::{json, Value};
use std::convert::Infallible;
use std::time::Duration;

fn escape_sql_like(input: &str) -> String {
    input
        .replace('!', "!!")
        .replace('%', "!%")
        .replace('_', "!_")
}

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/engines", get(get_engines))
        .route("/advanced-param-catalog", get(get_param_catalog))
        .route("/audit-logs", get(list_audit_logs))
        .route("/nodes/{id}/metrics", get(get_node_metrics))
        .route("/projects/{pid}/overview", get(project_overview))
        .route("/projects/{pid}/metrics/overview", get(project_overview_metrics))
        .route("/projects/{pid}/reconcile-jobs", get(list_project_reconcile_jobs))
        .route("/projects/{pid}/runs", get(list_runs))
        .route("/projects/{pid}/runs/{run_id}/logs", get(get_run_logs))
        .route("/projects/{pid}/runs/{run_id}/logs/stream", get(stream_run_logs))
        .route("/projects/{pid}/runs/{run_id}/stop", post(stop_run))
        .route("/projects/{pid}/runs/{run_id}/retry", post(retry_run))
        .route(
            "/projects/{pid}/tasks/{id}/checkpoint",
            get(get_task_checkpoint),
        )
        .route(
            "/projects/{pid}/tasks/{id}/table-statuses",
            get(get_task_table_statuses),
        )
        .route(
            "/projects/{pid}/tasks/{id}/ddl-logs",
            get(get_task_ddl_logs),
        )
        .route(
            "/projects/{pid}/tasks/{id}/dirty-records",
            get(get_task_dirty_records),
        )
        .route(
            "/projects/{pid}/tasks/{id}/reconcile-jobs",
            get(get_task_reconcile_jobs),
        )
        .route(
            "/projects/{pid}/tasks/{id}/metrics",
            get(get_task_metrics),
        )
}

async fn get_engines(_user: AuthUser) -> ApiResult<Json<Value>> {
    Ok(Json(json!({ "items": engine_capabilities() })))
}

async fn get_param_catalog(_user: AuthUser) -> ApiResult<Json<Value>> {
    Ok(Json(json!({ "items": advanced_param_catalog() })))
}

async fn project_overview(
    State(state): State<AppState>,
    user: AuthUser,
    Path(pid): Path<i64>,
) -> ApiResult<Json<Value>> {
    require_project_perm(&state.db, &user, pid, "project:read").await?;

    let denied_ds = load_denied_resource_ids(&state.db, &user, pid, "datasource", "read").await?;
    let denied_tasks = load_denied_resource_ids(&state.db, &user, pid, "task", "read").await?;

    let ds_rows = state
        .db
        .fetch_all(
            "SELECT id FROM data_sources WHERE project_id = ?",
            vec![pid.into()],
        )
        .await?;
    let ds_total = ds_rows
        .iter()
        .filter(|r| !denied_ds.contains(&r.get_i64("id").unwrap_or(0)))
        .count() as i64;

    let all_tasks = state
        .db
        .fetch_all(
            "SELECT id, name, sync_mode, status, source_engine, target_engine FROM sync_tasks \
             WHERE project_id = ? ORDER BY id DESC",
            vec![pid.into()],
        )
        .await?;
    let mut rt_total = 0i64;
    let mut rt_running = 0i64;
    let mut rt_failed = 0i64;
    let mut off_total = 0i64;
    let mut visible_rt = Vec::new();
    for t in all_tasks {
        let tid = t.get_i64("id")?;
        if denied_tasks.contains(&tid) {
            continue;
        }
        let mode = t.get_str("sync_mode").unwrap_or_default();
        let st = t.get_str("status").unwrap_or_default();
        if mode == "realtime" {
            rt_total += 1;
            if matches!(
                st.as_str(),
                "starting" | "running" | "running_snapshot" | "running_incremental"
            ) {
                rt_running += 1;
            } else if st == "failed" {
                rt_failed += 1;
            }
            if visible_rt.len() < 10 {
                visible_rt.push(t);
            }
        } else if mode == "offline" {
            off_total += 1;
        }
    }
    let nodes_total = state
        .db
        .fetch_count("SELECT COUNT(*) AS cnt FROM agent_nodes", vec![])
        .await?;
    let nodes_online = state
        .db
        .fetch_count(
            "SELECT COUNT(*) AS cnt FROM agent_nodes WHERE status = 'online'",
            vec![],
        )
        .await?;
    let firing_alerts = state
        .db
        .fetch_count(
            "SELECT COUNT(*) AS cnt FROM alert_incidents WHERE status = 'firing' AND (project_id = ? OR project_id IS NULL)",
            vec![pid.into()],
        )
        .await?;

    // Aggregate live RPS/BPS across visible realtime tasks in project
    let mut total_rps = 0.0f64;
    let mut total_bps = 0.0f64;
    let mut active_task_cards = Vec::new();
    for t in visible_rt {
        let tid = t.get_i64("id")?;
        let mut rps = 0.0;
        let mut bps = 0.0;
        let mut lag_ms = 0i64;
        if let Some(lr) = state
            .db
            .fetch_optional(
                "SELECT business_lag_ms, telemetry_json, rows_written FROM sync_runs WHERE task_id = ? ORDER BY id DESC LIMIT 1",
                vec![tid.into()],
            )
            .await?
        {
            lag_ms = lr.get_i64("business_lag_ms").unwrap_or(0);
            let telem = lr.get_json("telemetry_json");
            rps = telem.get("rows_per_sec").and_then(|v| v.as_f64()).unwrap_or(0.0);
            bps = telem.get("bytes_per_sec").and_then(|v| v.as_f64()).unwrap_or(0.0);
            total_rps += rps;
            total_bps += bps;
        }
        active_task_cards.push(json!({
            "id": tid,
            "name": t.get_str("name")?,
            "status": t.get_str("status")?,
            "direction": format!("{} -> {}", t.get_str("source_engine")?, t.get_str("target_engine")?),
            "rps": rps,
            "bps": bps,
            "business_lag_ms": lag_ms,
        }));
    }

    Ok(Json(json!({
        "datasource_total": ds_total,
        "realtime_total": rt_total,
        "realtime_running": rt_running,
        "realtime_failed": rt_failed,
        "offline_total": off_total,
        "nodes_total": nodes_total,
        "nodes_online": nodes_online,
        "firing_alerts": firing_alerts,
        "total_rps": total_rps,
        "total_bps": total_bps,
        "realtime_tasks": active_task_cards,
    })))
}

#[derive(Deserialize)]
struct RunsQuery {
    task_id: Option<i64>,
    status: Option<String>,
    limit: Option<i64>,
}

async fn list_runs(
    State(state): State<AppState>,
    user: AuthUser,
    Path(pid): Path<i64>,
    Query(q): Query<RunsQuery>,
) -> ApiResult<Json<Value>> {
    if let Some(tid) = q.task_id {
        require_resource_perm(&state.db, &user, pid, "task", tid, "read", "task:read").await?;
    } else {
        require_project_perm(&state.db, &user, pid, "task:read").await?;
    }
    let lim = q.limit.unwrap_or(50).clamp(1, 200);
    let status_filter = q
        .status
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string);
    let mut sql = String::from(
        "SELECT r.*, t.name AS task_name, t.sync_mode FROM sync_runs r \
         JOIN sync_tasks t ON t.id = r.task_id \
         WHERE t.project_id = ?",
    );
    let mut params: Vec<DbParam> = vec![pid.into()];
    if let Some(tid) = q.task_id {
        sql.push_str(" AND r.task_id = ?");
        params.push(tid.into());
    }
    if let Some(st) = status_filter {
        sql.push_str(" AND r.status = ?");
        params.push(st.into());
    }
    sql.push_str(" ORDER BY r.id DESC LIMIT ?");
    params.push(lim.into());
    let denied_tasks = if q.task_id.is_some() {
        std::collections::HashSet::new()
    } else {
        crate::api::middleware::load_denied_resource_ids(&state.db, &user, pid, "task", "read")
            .await?
    };
    let rows = state.db.fetch_all(&sql, params).await?;
    let items: Vec<Value> = rows
        .into_iter()
        .filter(|r| !denied_tasks.contains(&r.get_i64("task_id").unwrap_or(0)))
        .map(|r| {
            json!({
                "id": r.get_i64("id").unwrap_or(0),
                "task_id": r.get_i64("task_id").unwrap_or(0),
                "task_name": r.get_str("task_name").unwrap_or_default(),
                "sync_mode": r.get_str("sync_mode").unwrap_or_default(),
                "node_id": r.get_opt_i64("node_id").ok().flatten(),
                "worker_pid": r.get_opt_i64("worker_pid").ok().flatten(),
                "run_type": r.get_str("run_type").unwrap_or_default(),
                "biz_date": r.get_opt_str("biz_date").ok().flatten(),
                "status": r.get_str("status").unwrap_or_default(),
                "retry_count": r.get_i64("retry_count").unwrap_or(0),
                "rows_read": r.get_i64("rows_read").unwrap_or(0),
                "rows_written": r.get_i64("rows_written").unwrap_or(0),
                "bytes_written": r.get_i64("bytes_written").unwrap_or(0),
                "dirty_rows": r.get_i64("dirty_rows").unwrap_or(0),
                "business_lag_ms": r.get_i64("business_lag_ms").unwrap_or(0),
                "transport_lag_ms": r.get_i64("transport_lag_ms").unwrap_or(0),
                "backpressure_pct": r.get_f64("backpressure_pct").unwrap_or(0.0),
                "rss_mb": r.get_f64("rss_mb").unwrap_or(0.0),
                "telemetry": r.get_json("telemetry_json"),
                "error_summary": r.get_opt_str("error_summary").ok().flatten(),
                "started_at": r.get_opt_str("started_at").ok().flatten(),
                "finished_at": r.get_opt_str("finished_at").ok().flatten(),
                "created_at": r.get_str("created_at").unwrap_or_default(),
            })
        })
        .collect();
    Ok(Json(json!({ "items": items })))
}

#[derive(Deserialize)]
struct LogQuery {
    level: Option<String>,
    keyword: Option<String>,
    after_id: Option<i64>,
    tail: Option<bool>,
    limit: Option<i64>,
}

async fn get_run_logs(
    State(state): State<AppState>,
    user: AuthUser,
    Path((pid, run_id)): Path<(i64, i64)>,
    Query(q): Query<LogQuery>,
) -> ApiResult<Json<Value>> {
    if let Some(run_row) = state
        .db
        .fetch_optional(
            "SELECT r.task_id FROM sync_runs r JOIN sync_tasks t ON t.id = r.task_id WHERE r.id = ? AND t.project_id = ?",
            vec![run_id.into(), pid.into()],
        )
        .await?
    {
        let task_id = run_row.get_i64("task_id")?;
        require_resource_perm(&state.db, &user, pid, "task", task_id, "read", "task:read").await?;
    } else {
        require_project_perm(&state.db, &user, pid, "task:read").await?;
    }
    let lim = q.limit.unwrap_or(200).clamp(1, 1000);
    let after_id = q.after_id.unwrap_or(0);
    let use_tail = q.tail.unwrap_or(false) && after_id == 0;
    let lvl_filter = q
        .level
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| s.to_ascii_uppercase());
    let kw_filter = q
        .keyword
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| format!("%{}%", escape_sql_like(&s.to_ascii_lowercase())));

    let mut sql = String::from(
        "SELECT l.* FROM sync_run_logs l JOIN sync_tasks t ON t.id = l.task_id \
         WHERE t.project_id = ? AND l.run_id = ?",
    );
    let mut params: Vec<DbParam> = vec![pid.into(), run_id.into()];
    if !use_tail {
        sql.push_str(" AND l.id > ?");
        params.push(after_id.into());
    }
    if let Some(lv) = lvl_filter {
        sql.push_str(" AND UPPER(l.level) = ?");
        params.push(lv.into());
    }
    if let Some(kw) = kw_filter {
        sql.push_str(" AND LOWER(l.message) LIKE ? ESCAPE '!'");
        params.push(kw.into());
    }
    if use_tail {
        sql.push_str(" ORDER BY l.id DESC LIMIT ?");
    } else {
        sql.push_str(" ORDER BY l.id ASC LIMIT ?");
    }
    params.push(lim.into());

    let mut rows = state.db.fetch_all(&sql, params).await?;
    if use_tail {
        rows.reverse();
    }
    let items: Vec<Value> = rows
        .into_iter()
        .map(|r| {
            json!({
                "id": r.get_i64("id").unwrap_or(0),
                "level": r.get_str("level").unwrap_or_default(),
                "message": r.get_str("message").unwrap_or_default(),
                "fields": r.get_json("fields_json"),
                "logged_at": r.get_str("logged_at").unwrap_or_default(),
            })
        })
        .collect();
    Ok(Json(json!({ "items": items })))
}

async fn stream_run_logs(
    State(state): State<AppState>,
    user: AuthUser,
    Path((pid, run_id)): Path<(i64, i64)>,
    Query(q): Query<LogQuery>,
) -> ApiResult<Sse<impl Stream<Item = Result<Event, Infallible>>>> {
    if let Some(run_row) = state
        .db
        .fetch_optional(
            "SELECT r.task_id FROM sync_runs r JOIN sync_tasks t ON t.id = r.task_id WHERE r.id = ? AND t.project_id = ?",
            vec![run_id.into(), pid.into()],
        )
        .await?
    {
        let task_id = run_row.get_i64("task_id")?;
        require_resource_perm(&state.db, &user, pid, "task", task_id, "read", "task:read").await?;
    } else {
        require_project_perm(&state.db, &user, pid, "task:read").await?;
    }
    let db = state.db.clone();
    let cursor_id = q.after_id.unwrap_or(0);
    let level_filter = q.level.map(|s| s.to_ascii_uppercase());
    let kw_filter = q.keyword.map(|s| s.to_ascii_lowercase());

    let stream = futures::stream::unfold(
        (db, cursor_id, 0u32, level_filter, kw_filter),
        move |(db, mut last_id, mut ticks, level_filter, kw_filter)| async move {
            if ticks >= 200 {
                return None;
            }
            if ticks > 0 {
                tokio::time::sleep(Duration::from_millis(1500)).await;
            }
            ticks += 1;
            let rows = db
                .fetch_all(
                    "SELECT l.id, l.level, l.message, l.logged_at FROM sync_run_logs l \
                     JOIN sync_tasks t ON t.id = l.task_id \
                     WHERE t.project_id = ? AND l.run_id = ? AND l.id > ? ORDER BY l.id ASC LIMIT 200",
                    vec![pid.into(), run_id.into(), last_id.into()],
                )
                .await
                .unwrap_or_default();
            let mut batch = Vec::new();
            for r in rows {
                let id = r.get_i64("id").unwrap_or(0);
                if id > last_id {
                    last_id = id;
                }
                let lvl = r.get_str("level").unwrap_or_default();
                let msg = r.get_str("message").unwrap_or_default();
                if let Some(ref lf) = level_filter {
                    if !lf.is_empty() && lvl.to_ascii_uppercase() != *lf {
                        continue;
                    }
                }
                if let Some(ref kf) = kw_filter {
                    if !kf.is_empty() && !msg.to_ascii_lowercase().contains(kf) {
                        continue;
                    }
                }
                batch.push(json!({
                    "id": id,
                    "level": lvl,
                    "message": msg,
                    "logged_at": r.get_str("logged_at").unwrap_or_default(),
                }));
            }
            let payload = serde_json::to_string(&json!({ "items": batch, "last_id": last_id }))
                .unwrap_or_else(|_| "{\"items\":[]}".into());
            Some((
                Ok(Event::default().event("logs").data(payload)),
                (db, last_id, ticks, level_filter, kw_filter),
            ))
        },
    );

    Ok(Sse::new(stream).keep_alive(KeepAlive::new().interval(Duration::from_secs(15))))
}

async fn project_overview_metrics(
    State(state): State<AppState>,
    user: AuthUser,
    Path(pid): Path<i64>,
) -> ApiResult<Json<Value>> {
    require_project_perm(&state.db, &user, pid, "project:read").await?;
    let denied_tasks =
        load_denied_resource_ids(&state.db, &user, pid, "task", "read").await?;
    let mut sql = String::from(
        "SELECT m.ts, m.rps, m.bps, m.business_lag_ms, m.transport_lag_ms, m.backpressure_pct \
         FROM metric_samples m JOIN sync_tasks t ON t.id = m.scope_id \
         WHERE m.scope_type = 'task' AND t.project_id = ?",
    );
    let mut params = vec![pid.into()];
    if !denied_tasks.is_empty() {
        let mut denied_ids: Vec<i64> = denied_tasks.into_iter().collect();
        denied_ids.sort_unstable();
        let placeholders = vec!["?"; denied_ids.len()].join(", ");
        sql.push_str(&format!(" AND m.scope_id NOT IN ({})", placeholders));
        for tid in denied_ids {
            params.push(tid.into());
        }
    }
    sql.push_str(" ORDER BY m.id DESC LIMIT 120");
    let rows = state.db.fetch_all(&sql, params).await?;
    let mut items: Vec<Value> = rows
        .into_iter()
        .map(|r| {
            json!({
                "ts": r.get_str("ts").unwrap_or_default(),
                "rps": r.get_f64("rps").unwrap_or(0.0),
                "bps": r.get_f64("bps").unwrap_or(0.0),
                "business_lag_ms": r.get_i64("business_lag_ms").unwrap_or(0),
                "transport_lag_ms": r.get_i64("transport_lag_ms").unwrap_or(0),
                "backpressure_pct": r.get_f64("backpressure_pct").unwrap_or(0.0),
            })
        })
        .collect();
    items.reverse();
    Ok(Json(json!({ "items": items })))
}

async fn get_node_metrics(
    State(state): State<AppState>,
    user: AuthUser,
    Path(node_id): Path<i64>,
) -> ApiResult<Json<Value>> {
    require_cluster_read_perm(&state.db, &user).await?;
    if let Some(allowed_rgs) =
        crate::api::middleware::accessible_resource_group_ids(&state.db, &user).await?
    {
        let nrow = state
            .db
            .fetch_optional(
                "SELECT resource_group_id FROM agent_nodes WHERE id = ?",
                vec![node_id.into()],
            )
            .await?
            .ok_or_else(|| ApiError::not_found("节点不存在"))?;
        let rg_id = nrow.get_i64("resource_group_id")?;
        if !allowed_rgs.contains(&rg_id) {
            return Err(ApiError::forbidden("无权查看其他项目专属节点的监控指标"));
        }
    }
    let rows = state
        .db
        .fetch_all(
            "SELECT ts, cpu_pct, rss_mb FROM metric_samples WHERE scope_type = 'node' AND scope_id = ? ORDER BY id DESC LIMIT 120",
            vec![node_id.into()],
        )
        .await?;
    let mut items: Vec<Value> = rows
        .into_iter()
        .map(|r| {
            json!({
                "ts": r.get_str("ts").unwrap_or_default(),
                "cpu_pct": r.get_f64("cpu_pct").unwrap_or(0.0),
                "rss_mb": r.get_f64("rss_mb").unwrap_or(0.0),
            })
        })
        .collect();
    items.reverse();
    Ok(Json(json!({ "items": items })))
}

async fn list_project_reconcile_jobs(
    State(state): State<AppState>,
    user: AuthUser,
    Path(pid): Path<i64>,
) -> ApiResult<Json<Value>> {
    require_project_perm(&state.db, &user, pid, "task:read").await?;
    let denied_tasks =
        crate::api::middleware::load_denied_resource_ids(&state.db, &user, pid, "task", "read")
            .await?;
    let rows = state
        .db
        .fetch_all(
            "SELECT j.*, t.name AS task_name, t.source_engine, t.target_engine \
             FROM sync_reconcile_jobs j JOIN sync_tasks t ON t.id = j.task_id \
             WHERE t.project_id = ? ORDER BY j.id DESC LIMIT 100",
            vec![pid.into()],
        )
        .await?;
    let items: Vec<Value> = rows
        .into_iter()
        .filter(|r| !denied_tasks.contains(&r.get_i64("task_id").unwrap_or(0)))
        .map(|r| {
            json!({
                "id": r.get_i64("id").unwrap_or(0),
                "task_id": r.get_i64("task_id").unwrap_or(0),
                "task_name": r.get_str("task_name").unwrap_or_default(),
                "direction": format!("{} -> {}", r.get_str("source_engine").unwrap_or_default(), r.get_str("target_engine").unwrap_or_default()),
                "trigger_type": r.get_str("trigger_type").unwrap_or_default(),
                "mode": r.get_str("mode").unwrap_or_default(),
                "status": r.get_str("status").unwrap_or_default(),
                "total_tables": r.get_i64("total_tables").unwrap_or(0),
                "matched_tables": r.get_i64("matched_tables").unwrap_or(0),
                "diff_tables": r.get_i64("diff_tables").unwrap_or(0),
                "details": r.get_json("details_json"),
                "started_at": r.get_str("started_at").unwrap_or_default(),
                "finished_at": r.get_opt_str("finished_at").ok().flatten(),
            })
        })
        .collect();
    Ok(Json(json!({ "items": items })))
}

async fn stop_run(
    State(state): State<AppState>,
    user: AuthUser,
    Path((pid, run_id)): Path<(i64, i64)>,
) -> ApiResult<Json<Value>> {
    let row = match state
        .db
        .fetch_optional(
            "SELECT r.task_id, r.node_id, r.fencing_token, r.status, t.sync_mode, t.fencing_token AS task_fencing_token \
             FROM sync_runs r JOIN sync_tasks t ON t.id = r.task_id WHERE r.id = ? AND t.project_id = ?",
            vec![run_id.into(), pid.into()],
        )
        .await?
    {
        Some(r) => {
            let tid = r.get_i64("task_id")?;
            require_resource_perm(&state.db, &user, pid, "task", tid, "operate", "task:operate")
                .await?;
            r
        }
        None => {
            require_project_perm(&state.db, &user, pid, "task:operate").await?;
            return Err(ApiError::not_found("运行实例不存在"));
        }
    };
    let status = row.get_str("status")?;
    if matches!(
        status.as_str(),
        "success" | "failed" | "stopped" | "paused" | "retried"
    ) {
        return Err(ApiError::conflict(format!(
            "运行实例已处于终态（{}），无法执行停止操作",
            status
        )));
    }
    let now = now_iso();
    let updated = state
        .db
        .execute(
            "UPDATE sync_runs SET status = 'stopped', finished_at = ?, updated_at = ? \
             WHERE id = ? AND status NOT IN ('success', 'failed', 'stopped', 'paused', 'retried')",
            vec![now.clone().into(), now.clone().into(), run_id.into()],
        )
        .await?;
    if updated == 0 {
        return Err(ApiError::conflict("运行实例状态已变更，无法执行停止操作"));
    }

    let task_id = row.get_i64("task_id")?;
    let run_tok = row.get_i64("fencing_token")?;
    if row.get_str("sync_mode")? == "realtime" && row.get_i64("task_fencing_token")? == run_tok {
        state
            .db
            .execute(
                "UPDATE sync_tasks SET status = 'stopped', fencing_token = fencing_token + 1, lease_expires_at = NULL, updated_at = ? \
                 WHERE id = ? AND fencing_token = ?",
                vec![now.into(), task_id.into(), run_tok.into()],
            )
            .await?;
    }
    if let Some(nid) = row.get_opt_i64("node_id")? {
        let _ = enqueue_command(
            &state.db,
            nid,
            Some(task_id),
            Some(run_id),
            "stop",
            json!({ "fencing_token": run_tok, "run_id": run_id }),
            Some(user.id),
        )
        .await;
    }
    Ok(Json(json!({ "ok": true })))
}

async fn retry_run(
    State(state): State<AppState>,
    user: AuthUser,
    Path((pid, run_id)): Path<(i64, i64)>,
) -> ApiResult<Json<Value>> {
    let row = match state
        .db
        .fetch_optional(
            "SELECT r.*, t.sync_mode, t.status AS task_status FROM sync_runs r JOIN sync_tasks t ON t.id = r.task_id WHERE r.id = ? AND t.project_id = ?",
            vec![run_id.into(), pid.into()],
        )
        .await?
    {
        Some(r) => {
            let tid = r.get_i64("task_id")?;
            require_resource_perm(&state.db, &user, pid, "task", tid, "operate", "task:operate")
                .await?;
            r
        }
        None => {
            require_project_perm(&state.db, &user, pid, "task:operate").await?;
            return Err(ApiError::not_found("运行实例不存在"));
        }
    };
    if row.get_str("sync_mode")? != "offline" {
        return Err(ApiError::conflict("仅离线同步实例支持重试，实时任务请使用启动/恢复操作"));
    }
    if row.get_str("task_status")? == "stopped" {
        return Err(ApiError::conflict("所属离线任务已停止，请先重新提交后再重试"));
    }
    let tid = row.get_i64("task_id")?;
    let old_status = row.get_str("status")?;
    if !matches!(old_status.as_str(), "failed" | "stopped" | "retry_waiting") {
        return Err(ApiError::conflict(format!(
            "当前运行实例状态 '{}' 不允许重试（仅 failed / stopped / retry_waiting 可重试）",
            old_status
        )));
    }
    let old_next_retry_at = row.get_opt_str("next_retry_at")?;
    let claimed = state
        .db
        .execute(
            "UPDATE sync_runs SET status = 'retried', next_retry_at = NULL, updated_at = ? \
             WHERE id = ? AND status = ?",
            vec![now_iso().into(), run_id.into(), old_status.clone().into()],
        )
        .await?;
    if claimed != 1 {
        return Err(ApiError::conflict("运行实例状态已变更或已被其他请求重试"));
    }
    let biz = row
        .get_opt_str("biz_date")?
        .unwrap_or_else(shanghai_today_biz_date);
    let sched_for = row.get_opt_str("scheduled_for")?;
    let snap = row.get_opt_str("config_snapshot_json")?;
    let (new_rid, cmd_id) = match trigger_offline_run(
        &state.db,
        tid,
        "manual_retry",
        &biz,
        sched_for,
        row.get_i64("retry_count")? + 1,
        snap,
        Some(user.id),
    )
    .await
    {
        Ok(res) => res,
        Err(e) => {
            let _ = state
                .db
                .execute(
                    "UPDATE sync_runs SET status = ?, next_retry_at = ?, updated_at = ? \
                     WHERE id = ? AND status = 'retried'",
                    vec![
                        old_status.into(),
                        old_next_retry_at.into(),
                        now_iso().into(),
                        run_id.into(),
                    ],
                )
                .await;
            return Err(e);
        }
    };
    Ok(Json(json!({ "ok": true, "run_id": new_rid, "command_id": cmd_id })))
}

#[derive(Deserialize, Default)]
struct CheckpointQuery {
    detail: Option<String>,
    table_key: Option<String>,
    shard_id: Option<String>,
}

fn compact_table_checkpoint_val(tbl: &Value) -> Value {
    let Some(obj) = tbl.as_object() else {
        return tbl.clone();
    };
    let mut out = serde_json::Map::with_capacity(obj.len());
    for (k, v) in obj {
        if k == "source_columns" {
            let cnt = v.as_array().map(|a| a.len()).unwrap_or(0);
            out.insert("source_columns_count".to_string(), json!(cnt));
        } else if k == "completed_chunks" {
            let cnt = v.as_array().map(|a| a.len()).unwrap_or(0);
            out.insert("completed_chunks_count".to_string(), json!(cnt));
        } else if k == "snapshot_plan" {
            if let Some(plan) = v.as_object() {
                let mut pout = serde_json::Map::with_capacity(plan.len());
                for (pk, pv) in plan {
                    if pk == "split_points" {
                        pout.insert(
                            "split_points_count".to_string(),
                            json!(pv.as_array().map(|a| a.len()).unwrap_or(0)),
                        );
                    } else if pk == "keyset_split_points" {
                        pout.insert(
                            "keyset_split_points_count".to_string(),
                            json!(pv.as_array().map(|a| a.len()).unwrap_or(0)),
                        );
                    } else {
                        pout.insert(pk.clone(), pv.clone());
                    }
                }
                out.insert(k.clone(), Value::Object(pout));
            } else {
                out.insert(k.clone(), v.clone());
            }
        } else {
            out.insert(k.clone(), v.clone());
        }
    }
    Value::Object(out)
}

fn compact_checkpoint_json(raw: &Value) -> (Value, Value) {
    let mut stage_counts: std::collections::BTreeMap<String, usize> = std::collections::BTreeMap::new();
    let mut total_tables = 0usize;
    let mut total_columns_omitted = 0usize;
    let mut total_chunks_omitted = 0usize;
    let mut shard_count = 0usize;
    let mut pending_2pc_count = 0usize;

    fn compact_node(
        node: &Value,
        stage_counts: &mut std::collections::BTreeMap<String, usize>,
        total_tables: &mut usize,
        total_columns_omitted: &mut usize,
        total_chunks_omitted: &mut usize,
        shard_count: &mut usize,
        pending_2pc_count: &mut usize,
    ) -> Value {
        let Some(obj) = node.as_object() else {
            return node.clone();
        };
        let mut out = serde_json::Map::with_capacity(obj.len());
        for (k, v) in obj {
            if k == "tables" {
                if let Some(tmap) = v.as_object() {
                    let mut compact_tables = serde_json::Map::with_capacity(tmap.len());
                    for (tkey, tval) in tmap {
                        *total_tables += 1;
                        if let Some(tobj) = tval.as_object() {
                            let st = tobj
                                .get("stage")
                                .and_then(|s| s.as_str())
                                .unwrap_or("unknown")
                                .to_string();
                            *stage_counts.entry(st).or_insert(0) += 1;
                            if let Some(cols) = tobj.get("source_columns").and_then(|c| c.as_array()) {
                                *total_columns_omitted += cols.len();
                            }
                            if let Some(chunks) = tobj.get("completed_chunks").and_then(|c| c.as_array()) {
                                *total_chunks_omitted += chunks.len();
                            }
                        }
                        compact_tables.insert(tkey.clone(), compact_table_checkpoint_val(tval));
                    }
                    out.insert("tables".to_string(), Value::Object(compact_tables));
                } else {
                    out.insert(k.clone(), v.clone());
                }
            } else if k == "shards" {
                if let Some(smap) = v.as_object() {
                    *shard_count += smap.len();
                    let mut compact_shards = serde_json::Map::with_capacity(smap.len());
                    for (skey, sval) in smap {
                        compact_shards.insert(
                            skey.clone(),
                            compact_node(
                                sval,
                                stage_counts,
                                total_tables,
                                total_columns_omitted,
                                total_chunks_omitted,
                                shard_count,
                                pending_2pc_count,
                            ),
                        );
                    }
                    out.insert("shards".to_string(), Value::Object(compact_shards));
                } else {
                    out.insert(k.clone(), v.clone());
                }
            } else if k == "pending_2pc_txns"
                || k == "pending_2pc_abort_txns"
                || k == "snapshot_pending_2pc_txns"
            {
                if let Some(arr) = v.as_array() {
                    *pending_2pc_count += arr.len();
                }
                out.insert(k.clone(), v.clone());
            } else {
                out.insert(k.clone(), v.clone());
            }
        }
        Value::Object(out)
    }

    let compacted = compact_node(
        raw,
        &mut stage_counts,
        &mut total_tables,
        &mut total_columns_omitted,
        &mut total_chunks_omitted,
        &mut shard_count,
        &mut pending_2pc_count,
    );
    let summary = json!({
        "total_tables": total_tables,
        "stage_counts": stage_counts,
        "shard_count": shard_count,
        "pending_2pc_count": pending_2pc_count,
        "omitted_columns_total": total_columns_omitted,
        "omitted_chunks_total": total_chunks_omitted,
    });
    (compacted, summary)
}

async fn get_task_checkpoint(
    State(state): State<AppState>,
    user: AuthUser,
    Path((pid, id)): Path<(i64, i64)>,
    Query(q): Query<CheckpointQuery>,
) -> ApiResult<Json<Value>> {
    require_resource_perm(&state.db, &user, pid, "task", id, "read", "task:read").await?;
    let row = state
        .db
        .fetch_optional(
            "SELECT cp.* FROM sync_checkpoints cp JOIN sync_tasks t ON t.id = cp.task_id WHERE cp.task_id = ? AND t.project_id = ?",
            vec![id.into(), pid.into()],
        )
        .await?;
    match row {
        Some(r) => {
            let raw_cp = r.get_json("checkpoint_json");
            let updated_at = r.get_str("updated_at")?;
            if let Some(tkey) = q.table_key.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
                let target_node = if let Some(sid) = q.shard_id.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
                    raw_cp.get("shards").and_then(|s| s.get(sid))
                } else {
                    Some(&raw_cp)
                };
                let tbl_state = target_node
                    .and_then(|n| n.get("tables"))
                    .and_then(|t| t.get(tkey));
                let Some(ts) = tbl_state else {
                    return Err(ApiError::not_found(format!("未在 Checkpoint 中找到表 `{}`", tkey)));
                };
                return Ok(Json(json!({
                    "exists": true,
                    "task_id": id,
                    "table_key": tkey,
                    "shard_id": q.shard_id,
                    "table_checkpoint": ts,
                    "updated_at": updated_at,
                })));
            }

            let detail_mode = q.detail.as_deref().unwrap_or("summary");
            if detail_mode.eq_ignore_ascii_case("full") {
                return Ok(Json(json!({
                    "exists": true,
                    "task_id": id,
                    "fencing_token": r.get_i64("fencing_token")?,
                    "phase": r.get_str("phase")?,
                    "binlog_file": r.get_opt_str("binlog_file")?,
                    "binlog_pos": r.get_opt_i64("binlog_pos")?,
                    "gtid_set": r.get_opt_str("gtid_set")?,
                    "detail_mode": "full",
                    "checkpoint": raw_cp,
                    "updated_at": updated_at,
                })));
            }

            let (compact_cp, summary) = compact_checkpoint_json(&raw_cp);
            Ok(Json(json!({
                "exists": true,
                "task_id": id,
                "fencing_token": r.get_i64("fencing_token")?,
                "phase": r.get_str("phase")?,
                "binlog_file": r.get_opt_str("binlog_file")?,
                "binlog_pos": r.get_opt_i64("binlog_pos")?,
                "gtid_set": r.get_opt_str("gtid_set")?,
                "detail_mode": "summary",
                "summary": summary,
                "checkpoint": compact_cp,
                "updated_at": updated_at,
            })))
        }
        None => Ok(Json(json!({ "exists": false }))),
    }
}

async fn get_task_table_statuses(
    State(state): State<AppState>,
    user: AuthUser,
    Path((pid, id)): Path<(i64, i64)>,
) -> ApiResult<Json<Value>> {
    require_resource_perm(&state.db, &user, pid, "task", id, "read", "task:read").await?;
    let rows = state
        .db
        .fetch_all(
            "SELECT ts.* FROM sync_table_statuses ts JOIN sync_tasks t ON t.id = ts.task_id WHERE ts.task_id = ? AND t.project_id = ? ORDER BY ts.source_db ASC, ts.source_table ASC",
            vec![id.into(), pid.into()],
        )
        .await?;
    let items: Vec<Value> = rows
        .into_iter()
        .map(|r| {
            let stage = r.get_str("stage").unwrap_or_default();
            let total_rows = r.get_i64("snapshot_total_rows").unwrap_or(0);
            let done_rows = r.get_i64("snapshot_done_rows").unwrap_or(0);
            let snapshot_pct = if total_rows > 0 {
                ((done_rows.saturating_mul(100) + total_rows / 2) / total_rows).clamp(0, 100)
            } else if stage == "streaming" || stage == "incremental" {
                100
            } else {
                0
            };
            json!({
                "id": r.get_i64("id").unwrap_or(0),
                "source_db": r.get_str("source_db").unwrap_or_default(),
                "source_table": r.get_str("source_table").unwrap_or_default(),
                "target_db": r.get_str("target_db").unwrap_or_default(),
                "target_table": r.get_str("target_table").unwrap_or_default(),
                "stage": stage,
                "snapshot_total_rows": total_rows,
                "snapshot_done_rows": done_rows,
                "snapshot_pct": snapshot_pct,
                "snapshot_total_bytes": r.get_i64("snapshot_total_bytes").unwrap_or(0),
                "snapshot_done_bytes": r.get_i64("snapshot_done_bytes").unwrap_or(0),
                "snapshot_eta_secs": r.get_opt_i64("snapshot_eta_secs").ok().flatten(),
                "inc_rows": r.get_i64("inc_rows").unwrap_or(0),
                "last_event_at": r.get_opt_str("last_event_at").ok().flatten(),
                "last_error": r.get_opt_str("last_error").ok().flatten(),
                "updated_at": r.get_str("updated_at").unwrap_or_default(),
            })
        })
        .collect();
    Ok(Json(json!({ "items": items })))
}

async fn get_task_ddl_logs(
    State(state): State<AppState>,
    user: AuthUser,
    Path((pid, id)): Path<(i64, i64)>,
) -> ApiResult<Json<Value>> {
    require_resource_perm(&state.db, &user, pid, "task", id, "read", "task:read").await?;
    let rows = state
        .db
        .fetch_all(
            "SELECT d.* FROM sync_ddl_logs d JOIN sync_tasks t ON t.id = d.task_id WHERE d.task_id = ? AND t.project_id = ? ORDER BY d.id DESC LIMIT 200",
            vec![id.into(), pid.into()],
        )
        .await?;
    let items: Vec<Value> = rows
        .into_iter()
        .map(|r| {
            json!({
                "id": r.get_i64("id").unwrap_or(0),
                "source_db": r.get_str("source_db").unwrap_or_default(),
                "source_table": r.get_str("source_table").unwrap_or_default(),
                "ddl_type": r.get_str("ddl_type").unwrap_or_default(),
                "source_ddl": r.get_str("source_ddl").unwrap_or_default(),
                "target_ddl": r.get_opt_str("target_ddl").ok().flatten(),
                "policy_applied": r.get_str("policy_applied").unwrap_or_default(),
                "status": r.get_str("status").unwrap_or_default(),
                "error_message": r.get_opt_str("error_message").ok().flatten(),
                "created_at": r.get_str("created_at").unwrap_or_default(),
            })
        })
        .collect();
    Ok(Json(json!({ "items": items })))
}

async fn get_task_dirty_records(
    State(state): State<AppState>,
    user: AuthUser,
    Path((pid, id)): Path<(i64, i64)>,
) -> ApiResult<Json<Value>> {
    require_resource_perm(&state.db, &user, pid, "task", id, "read", "task:read").await?;
    let rows = state
        .db
        .fetch_all(
            "SELECT d.* FROM sync_dirty_records d JOIN sync_tasks t ON t.id = d.task_id WHERE d.task_id = ? AND t.project_id = ? ORDER BY d.id DESC LIMIT 200",
            vec![id.into(), pid.into()],
        )
        .await?;
    let items: Vec<Value> = rows
        .into_iter()
        .map(|r| {
            json!({
                "id": r.get_i64("id").unwrap_or(0),
                "run_id": r.get_opt_i64("run_id").ok().flatten(),
                "source_db": r.get_str("source_db").unwrap_or_default(),
                "source_table": r.get_str("source_table").unwrap_or_default(),
                "reason": r.get_str("reason").unwrap_or_default(),
                "raw_sample": r.get_json("raw_sample_json"),
                "external_error_url": r.get_opt_str("external_error_url").ok().flatten(),
                "replay_status": r
                    .get_opt_str("replay_status")
                    .ok()
                    .flatten()
                    .filter(|s| !s.is_empty())
                    .unwrap_or_else(|| "pending".into()),
                "replayed_at": r.get_opt_str("replayed_at").ok().flatten(),
                "created_at": r.get_str("created_at").unwrap_or_default(),
            })
        })
        .collect();
    Ok(Json(json!({ "items": items })))
}

async fn get_task_reconcile_jobs(
    State(state): State<AppState>,
    user: AuthUser,
    Path((pid, id)): Path<(i64, i64)>,
) -> ApiResult<Json<Value>> {
    require_resource_perm(&state.db, &user, pid, "task", id, "read", "task:read").await?;
    let rows = state
        .db
        .fetch_all(
            "SELECT j.* FROM sync_reconcile_jobs j JOIN sync_tasks t ON t.id = j.task_id WHERE j.task_id = ? AND t.project_id = ? ORDER BY j.id DESC LIMIT 50",
            vec![id.into(), pid.into()],
        )
        .await?;
    let items: Vec<Value> = rows
        .into_iter()
        .map(|r| {
            json!({
                "id": r.get_i64("id").unwrap_or(0),
                "trigger_type": r.get_str("trigger_type").unwrap_or_default(),
                "mode": r.get_str("mode").unwrap_or_default(),
                "status": r.get_str("status").unwrap_or_default(),
                "total_tables": r.get_i64("total_tables").unwrap_or(0),
                "matched_tables": r.get_i64("matched_tables").unwrap_or(0),
                "diff_tables": r.get_i64("diff_tables").unwrap_or(0),
                "details": r.get_json("details_json"),
                "started_at": r.get_str("started_at").unwrap_or_default(),
                "finished_at": r.get_opt_str("finished_at").ok().flatten(),
            })
        })
        .collect();
    Ok(Json(json!({ "items": items })))
}

async fn get_task_metrics(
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
            "SELECT ts, rps, bps, business_lag_ms, transport_lag_ms, backpressure_pct, rss_mb \
             FROM metric_samples WHERE scope_type = 'task' AND scope_id = ? ORDER BY id DESC LIMIT 120",
            vec![id.into()],
        )
        .await?;
    let mut items: Vec<Value> = rows
        .into_iter()
        .map(|r| {
            json!({
                "ts": r.get_str("ts").unwrap_or_default(),
                "rps": r.get_f64("rps").unwrap_or(0.0),
                "bps": r.get_f64("bps").unwrap_or(0.0),
                "business_lag_ms": r.get_i64("business_lag_ms").unwrap_or(0),
                "transport_lag_ms": r.get_i64("transport_lag_ms").unwrap_or(0),
                "backpressure_pct": r.get_f64("backpressure_pct").unwrap_or(0.0),
                "rss_mb": r.get_f64("rss_mb").unwrap_or(0.0),
            })
        })
        .collect();
    items.reverse();
    Ok(Json(json!({ "items": items })))
}

#[derive(Deserialize)]
struct AuditQuery {
    project_id: Option<i64>,
    action: Option<String>,
    limit: Option<i64>,
}

async fn list_audit_logs(
    State(state): State<AppState>,
    user: AuthUser,
    Query(q): Query<AuditQuery>,
) -> ApiResult<Json<Value>> {
    if let Some(pid) = q.project_id {
        require_project_perm(&state.db, &user, pid, "audit:read").await?;
    } else {
        require_system_perm(&user, "audit:read")?;
    }
    let lim = q.limit.unwrap_or(100).clamp(1, 500);
    let action_filter = q
        .action
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| format!("%{}%", escape_sql_like(s)));
    let mut sql = String::from("SELECT * FROM audit_logs WHERE 1=1");
    let mut params: Vec<DbParam> = Vec::new();
    if let Some(pid) = q.project_id {
        sql.push_str(" AND project_id = ?");
        params.push(pid.into());
    }
    if let Some(act) = action_filter {
        sql.push_str(" AND action LIKE ? ESCAPE '!'");
        params.push(act.into());
    }
    sql.push_str(" ORDER BY id DESC LIMIT ?");
    params.push(lim.into());
    let rows = state.db.fetch_all(&sql, params).await?;
    let items: Vec<Value> = rows
        .into_iter()
        .map(|r| {
            json!({
                "id": r.get_i64("id").unwrap_or(0),
                "project_id": r.get_opt_i64("project_id").ok().flatten(),
                "actor_id": r.get_opt_i64("actor_id").ok().flatten(),
                "actor_name": r.get_opt_str("actor_name").ok().flatten(),
                "actor_ip": r.get_opt_str("actor_ip").ok().flatten(),
                "action": r.get_str("action").unwrap_or_default(),
                "resource_type": r.get_str("resource_type").unwrap_or_default(),
                "resource_id": r.get_opt_i64("resource_id").ok().flatten(),
                "detail": r.get_json("detail_json"),
                "created_at": r.get_str("created_at").unwrap_or_default(),
            })
        })
        .collect();
    Ok(Json(json!({ "items": items })))
}
