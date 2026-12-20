use crate::api::middleware::{parse_json_body, verify_agent_request};
use crate::db::{iso_after_secs, now_iso, DbRow, MetaDb};
use crate::error::{ApiError, ApiResult};
use crate::services::alerting::{
    emit_alert, emit_table_isolated_alert, resolve_alert_if_firing,
    resolve_alert_if_firing_with_payload, resolve_rule_threshold, AlertEmitInput,
};
use crate::services::catalog::load_data_source_spec;
use crate::services::http_guard::{notify_semaphore, shared_http_client, validate_outbound_url};
use crate::services::orchestrator::{
    build_worker_bootstrap_payload, close_open_realtime_runs, is_non_idempotent_append_offline,
    TASK_LEASE_TTL_SECS,
};
use crate::AppState;

const MAX_AGENT_LOG_BATCH_ENTRIES: usize = 2_000;

fn truncate_chars(s: &str, max_chars: usize) -> String {
    s.chars().take(max_chars).collect()
}

fn effective_task_schedule_json(task: &DbRow) -> Value {
    task.get_opt_str("published_schedule_json")
        .ok()
        .flatten()
        .and_then(|s| serde_json::from_str::<Value>(&s).ok())
        .unwrap_or_else(|| task.get_json("schedule_json"))
}

fn effective_task_config_json(task: &DbRow) -> Value {
    task.get_opt_str("published_config_json")
        .ok()
        .flatten()
        .and_then(|s| serde_json::from_str::<Value>(&s).ok())
        .unwrap_or_else(|| task.get_json("config_json"))
}

fn json_references_extra_ds(raw: Option<&str>, ds_id: i64) -> bool {
    let Some(s) = raw else {
        return false;
    };
    let Ok(val) = serde_json::from_str::<Value>(s) else {
        return false;
    };
    val.get("source")
        .and_then(|src| src.get("extra_data_source_ids"))
        .and_then(|v| v.as_array())
        .is_some_and(|arr| arr.iter().any(|x| x.as_i64() == Some(ds_id)))
}

fn task_row_references_ds(row: &DbRow, ds_id: i64) -> bool {
    if row.get_opt_i64("source_ds_id").ok().flatten() == Some(ds_id)
        || row.get_opt_i64("target_ds_id").ok().flatten() == Some(ds_id)
        || row.get_opt_i64("published_source_ds_id").ok().flatten() == Some(ds_id)
        || row.get_opt_i64("published_target_ds_id").ok().flatten() == Some(ds_id)
    {
        return true;
    }
    let pub_cfg = row.get_opt_str("published_config_json").ok().flatten();
    let cfg = row.get_opt_str("config_json").ok().flatten();
    let snap_cfg = row.get_opt_str("config_snapshot_json").ok().flatten();
    json_references_extra_ds(pub_cfg.as_deref(), ds_id)
        || json_references_extra_ds(cfg.as_deref(), ds_id)
        || json_references_extra_ds(snap_cfg.as_deref(), ds_id)
}

async fn verify_node_authorized_for_datasource(
    db: &MetaDb,
    node_id: i64,
    ds_id: i64,
) -> ApiResult<()> {
    let test_cmds = db
        .fetch_all(
            "SELECT payload_json FROM agent_commands \
             WHERE node_id = ? AND command_type = 'test_connection' AND status IN ('pending', 'dispatched', 'acked')",
            vec![node_id.into()],
        )
        .await?;
    for cmd in test_cmds {
        if cmd
            .get_json("payload_json")
            .get("data_source_id")
            .and_then(|v| v.as_i64())
            == Some(ds_id)
        {
            return Ok(());
        }
    }

    let active_tasks = db
        .fetch_all(
            "SELECT source_ds_id, target_ds_id, published_source_ds_id, published_target_ds_id, config_json, published_config_json \
             FROM sync_tasks \
             WHERE assigned_node_id = ? AND status IN ('starting', 'running', 'running_snapshot', 'running_incremental', 'pausing', 'recovering')",
            vec![node_id.into()],
        )
        .await?;
    if active_tasks.iter().any(|r| task_row_references_ds(r, ds_id)) {
        return Ok(());
    }

    let active_runs = db
        .fetch_all(
            "SELECT t.source_ds_id, t.target_ds_id, t.published_source_ds_id, t.published_target_ds_id, t.config_json, t.published_config_json, r.config_snapshot_json \
             FROM sync_runs r JOIN sync_tasks t ON t.id = r.task_id \
             WHERE r.node_id = ? AND r.status IN ('pending', 'starting', 'running', 'running_snapshot', 'running_incremental')",
            vec![node_id.into()],
        )
        .await?;
    if active_runs.iter().any(|r| task_row_references_ds(r, ds_id)) {
        return Ok(());
    }

    let reconcile_cmds = db
        .fetch_all(
            "SELECT t.source_ds_id, t.target_ds_id, t.published_source_ds_id, t.published_target_ds_id, t.config_json, t.published_config_json \
             FROM agent_commands c JOIN sync_tasks t ON t.id = c.task_id \
             WHERE c.node_id = ? AND c.command_type = 'reconcile' AND c.status IN ('pending', 'dispatched', 'acked')",
            vec![node_id.into()],
        )
        .await?;
    if reconcile_cmds.iter().any(|r| task_row_references_ds(r, ds_id)) {
        return Ok(());
    }

    Err(ApiError::forbidden(
        "Node is not authorized to access this data source",
    ))
}

async fn verify_node_owns_task_or_run(
    db: &MetaDb,
    node_id: i64,
    task_id: i64,
    run_id: Option<i64>,
    allow_reconcile_cmd: bool,
) -> ApiResult<()> {
    if let Some(rid) = run_id.filter(|&r| r > 0) {
        let owns_run = db
            .fetch_optional(
                "SELECT id FROM sync_runs WHERE id = ? AND task_id = ? AND node_id = ?",
                vec![rid.into(), task_id.into(), node_id.into()],
            )
            .await?
            .is_some();
        if owns_run {
            return Ok(());
        }
        return Err(ApiError::forbidden("Run is not assigned to this node"));
    }

    let task = db
        .fetch_optional(
            "SELECT assigned_node_id FROM sync_tasks WHERE id = ?",
            vec![task_id.into()],
        )
        .await?
        .ok_or_else(|| ApiError::not_found("Task not found"))?;
    if task.get_opt_i64("assigned_node_id")? == Some(node_id) {
        return Ok(());
    }

    let has_active_run = db
        .fetch_optional(
            "SELECT id FROM sync_runs WHERE task_id = ? AND node_id = ? \
             AND status IN ('pending', 'starting', 'running', 'running_snapshot', 'running_incremental') LIMIT 1",
            vec![task_id.into(), node_id.into()],
        )
        .await?
        .is_some();
    if has_active_run {
        return Ok(());
    }

    if allow_reconcile_cmd {
        let has_rec = db
            .fetch_optional(
                "SELECT id FROM agent_commands WHERE node_id = ? AND task_id = ? \
                 AND command_type = 'reconcile' AND status IN ('pending', 'dispatched', 'acked') LIMIT 1",
                vec![node_id.into(), task_id.into()],
            )
            .await?
            .is_some();
        if has_rec {
            return Ok(());
        }
    }

    Err(ApiError::forbidden("Task is not assigned to this node"))
}
use axum::{
    extract::{Path, Query, Request, State},
    routing::{get, post},
    Json, Router,
};
use chrono::Utc;
use rustcdc_protocol::{
    CommandAckRequest, CommandType, DdlAuditReport, DirtyRecordReport, HeartbeatRequest,
    HeartbeatResponse, LogBatchRequest, NodeCommand, NodeMaintenanceRequest,
    NodeMaintenanceResponse, PingResponse, ReconcileReportRequest, TaskStatusReport,
};
use serde::Deserialize;
use serde_json::{json, Value};

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/ping", get(agent_ping))
        .route("/maintenance", post(agent_maintenance))
        .route("/heartbeat", post(agent_heartbeat))
        .route("/commands/{command_id}/ack", post(agent_command_ack))
        .route("/tasks/{task_id}/bootstrap", get(agent_task_bootstrap))
        .route("/data-sources/{ds_id}", get(agent_get_datasource))
        .route("/checkpoint", post(agent_report_checkpoint))
        .route("/status", post(agent_report_status))
        .route("/ddl-audit", post(agent_report_ddl))
        .route("/dirty-records", post(agent_report_dirty))
        .route("/reconcile-report", post(agent_report_reconcile))
        .route("/logs", post(agent_report_logs))
}

async fn agent_ping(State(state): State<AppState>, req: Request) -> ApiResult<Json<PingResponse>> {
    let (node, _) = verify_agent_request(&state, req).await?;
    Ok(Json(PingResponse {
        ok: true,
        server_time: Utc::now(),
        lease_ttl_secs: TASK_LEASE_TTL_SECS as u64,
        node_name: Some(node.name),
    }))
}

async fn agent_maintenance(
    State(state): State<AppState>,
    req: Request,
) -> ApiResult<Json<NodeMaintenanceResponse>> {
    let (node, body) = verify_agent_request(&state, req).await?;
    let payload: NodeMaintenanceRequest = parse_json_body(&body)?;
    let now = now_iso();
    let mut new_status = node.status.clone();
    let mut maint_until: Option<String> = None;

    match payload.action.as_str() {
        "enter_restart" => {
            if payload.respect_rolling_lock {
                let busy = state
                    .db
                    .fetch_optional(
                        "SELECT name, maintenance_until FROM agent_nodes \
                         WHERE resource_group_id = ? AND id != ? AND status = 'restarting' AND maintenance_until > ?",
                        vec![
                            node.resource_group_id.into(),
                            node.id.into(),
                            now.clone().into(),
                        ],
                    )
                    .await?;
                if let Some(peer) = busy {
                    return Err(ApiError::conflict(format!(
                        "Sibling node {} is currently restarting",
                        peer.get_str("name").unwrap_or_default()
                    )));
                }
            }
            if new_status != "draining" {
                new_status = "restarting".into();
                let ttl = payload.ttl_secs.unwrap_or(180).clamp(30, 1800) as i64;
                maint_until = Some(iso_after_secs(ttl));
            }
        }
        "exit_restart" | "resume" => {
            new_status = "online".into();
            maint_until = None;
        }
        "drain" => {
            new_status = "draining".into();
            maint_until = None;
        }
        other => {
            return Err(ApiError::bad_request(format!(
                "unsupported maintenance action: {}",
                other
            )));
        }
    }

    state
        .db
        .execute(
            "UPDATE agent_nodes SET status = ?, maintenance_until = ?, last_heartbeat_at = ?, updated_at = ? WHERE id = ?",
            vec![
                new_status.clone().into(),
                maint_until.clone().into(),
                now.clone().into(),
                now.into(),
                node.id.into(),
            ],
        )
        .await?;

    let active_workers = state
        .db
        .fetch_count(
            "SELECT COUNT(*) AS cnt FROM sync_tasks WHERE assigned_node_id = ? AND status IN ('starting', 'running', 'running_snapshot', 'running_incremental')",
            vec![node.id.into()],
        )
        .await? as u32;

    Ok(Json(NodeMaintenanceResponse {
        ok: true,
        status: new_status,
        maintenance_until: maint_until,
        active_workers: Some(active_workers),
    }))
}

async fn agent_heartbeat(
    State(state): State<AppState>,
    req: Request,
) -> ApiResult<Json<HeartbeatResponse>> {
    let (node, body) = verify_agent_request(&state, req).await?;
    let payload: HeartbeatRequest = parse_json_body(&body)?;
    let now = now_iso();

    let cur_row = state
        .db
        .fetch_optional(
            "SELECT status, boot_id, maintenance_until FROM agent_nodes WHERE id = ?",
            vec![node.id.into()],
        )
        .await?
        .ok_or_else(|| ApiError::unauthorized("Unknown node"))?;
    let cur_status = cur_row.get_str("status")?;
    let prev_boot = cur_row.get_opt_str("boot_id")?;
    let maint_until = cur_row.get_opt_str("maintenance_until")?;

    let boot_changed = payload.boot_id.is_some()
        && prev_boot.is_some()
        && payload.boot_id != prev_boot;
    let mut next_status = cur_status.clone();
    let mut next_maint = maint_until.clone();
    if cur_status == "restarting" {
        let expired = maint_until.as_deref().is_none_or(|m| m < now.as_str());
        if boot_changed || expired {
            next_status = "online".into();
            next_maint = None;
        }
    } else if cur_status != "draining" {
        next_status = "online".into();
        next_maint = None;
    }

    let max_slots = (payload.max_slots as i64).clamp(1, 256);
    state
        .db
        .execute(
            "UPDATE agent_nodes SET status = ?, maintenance_until = ?, boot_id = COALESCE(?, boot_id), hostname = ?, host_ip = ?, version = ?, max_slots = ?, used_slots = ?, cpu_usage = ?, mem_usage_mb = ?, mem_total_mb = ?, last_heartbeat_at = ?, updated_at = ? WHERE id = ?",
            vec![
                next_status.into(),
                next_maint.into(),
                payload.boot_id.clone().into(),
                payload.hostname.into(),
                payload.host_ip.into(),
                payload.version.into(),
                max_slots.into(),
                (payload.used_slots as i64).into(),
                payload.cpu_usage.into(),
                (payload.mem_usage_mb as i64).into(),
                (payload.mem_total_mb as i64).into(),
                now.clone().into(),
                now.clone().into(),
                node.id.into(),
            ],
        )
        .await?;

    let node_project_id = state
        .db
        .fetch_optional(
            "SELECT project_id FROM resource_groups WHERE id = ?",
            vec![node.resource_group_id.into()],
        )
        .await
        .ok()
        .flatten()
        .and_then(|r| r.get_opt_i64("project_id").ok().flatten());

    // Resolve any offline alert on this node
    if cur_status == "offline" {
        let _ = resolve_alert_if_firing(
            &state.db,
            &state.crypto,
            node_project_id,
            "realtime",
            "node_recovery",
            node.id,
            &format!("执行节点已恢复上线: {}", node.name),
            &format!("节点 {} 已重新上报心跳并恢复在线状态。", node.name),
        )
        .await;
    }

    // Record lightweight node metric sample
    let _ = state
        .db
        .execute(
            "INSERT INTO metric_samples (scope_type, scope_id, ts, cpu_pct, rss_mb) VALUES ('node', ?, ?, ?, ?)",
            vec![
                node.id.into(),
                now.clone().into(),
                payload.cpu_usage.into(),
                (payload.mem_usage_mb as f64).into(),
            ],
        )
        .await;

    // Sustained Node CPU high-load alert & recovery (suppresses transient spikes)
    let (cpu_enabled, cpu_thresh, cpu_cd) = resolve_rule_threshold(
        &state.db,
        node_project_id,
        "realtime",
        "node_cpu_high",
        90.0,
    )
    .await;
    if cpu_enabled {
        let (should_fire, dur_secs, samples) =
            state.cpu_tracker.record(node.id, payload.cpu_usage, cpu_thresh, 180, 6);
        if should_fire {
            let _ = emit_alert(
                &state.db,
                &state.crypto,
                AlertEmitInput {
                    project_id: node_project_id,
                    task_id: None,
                    node_id: Some(node.id),
                    scope: "realtime".into(),
                    event_type: "node_cpu_high".into(),
                    severity: "warning".into(),
                    title: format!("执行节点 CPU 持续高负载: {}", node.name),
                    message: format!(
                        "节点 {} CPU 当前 {:.1}%（持续 {}s / {} 次采样均 >= {:.0}%）",
                        node.name, payload.cpu_usage, dur_secs, samples, cpu_thresh
                    ),
                    payload: json!({ "cpu_usage": payload.cpu_usage, "sustained_secs": dur_secs }),
                    cooldown_secs: cpu_cd.max(600),
                },
            )
            .await;
        } else if payload.cpu_usage < (cpu_thresh - 10.0).max(50.0) {
            let _ = resolve_alert_if_firing(
                &state.db,
                &state.crypto,
                node_project_id,
                "realtime",
                "node_cpu_recovery",
                node.id,
                &format!("执行节点 CPU 负载恢复正常: {}", node.name),
                &format!("节点 {} CPU 已降至 {:.1}%。", node.name, payload.cpu_usage),
            )
            .await;
        }
    }

    // Renew leases for active workers reported in heartbeat
    let lease_exp = iso_after_secs(TASK_LEASE_TTL_SECS);
    for w in &payload.workers {
        let _ = state
            .db
            .execute(
                "UPDATE sync_tasks SET lease_expires_at = ?, updated_at = ? WHERE id = ? AND assigned_node_id = ? AND fencing_token = ?",
                vec![
                    lease_exp.clone().into(),
                    now.clone().into(),
                    w.task_id.into(),
                    node.id.into(),
                    w.fencing_token.into(),
                ],
            )
            .await;
        if w.run_id > 0 {
            let _ = state
                .db
                .execute(
                    "UPDATE sync_runs SET worker_pid = ?, rss_mb = ?, updated_at = ? WHERE id = ? AND task_id = ? AND fencing_token = ?",
                    vec![
                        (w.pid as i64).into(),
                        w.rss_mb.into(),
                        now.clone().into(),
                        w.run_id.into(),
                        w.task_id.into(),
                        w.fencing_token.into(),
                    ],
                )
                .await;
        }
    }

    // Reconcile orphaned tasks/runs immediately when a node restarts with a fresh boot_id
    // (e.g. crash/SIGKILL + systemd RestartSec=5 or embedded-agent restart within < 90s).
    if boot_changed {
        let reported_task_ids: std::collections::HashSet<i64> =
            payload.workers.iter().map(|w| w.task_id).collect();
        let reported_run_ids: std::collections::HashSet<i64> = payload
            .workers
            .iter()
            .filter(|w| w.run_id > 0)
            .map(|w| w.run_id)
            .collect();

        // Any commands already dispatched/acked by the old process instance are gone;
        // clean up their linked runs/reconcile/pausing side effects so none remain stuck.
        let lost_cmds = state
            .db
            .fetch_all(
                "SELECT id, command_type, task_id, run_id, payload_json FROM agent_commands \
                 WHERE node_id = ? AND status IN ('dispatched', 'acked')",
                vec![node.id.into()],
            )
            .await
            .unwrap_or_default();
        let boot_cmd_reason = "执行节点已重启 (boot_id 变更)，旧实例指令作废";
        let _ = state
            .db
            .execute(
                "UPDATE agent_commands SET status = 'failed', message = ?, updated_at = ? \
                 WHERE node_id = ? AND status IN ('dispatched', 'acked')",
                vec![boot_cmd_reason.into(), now.clone().into(), node.id.into()],
            )
            .await;
        for c in lost_cmds {
            let ctype = c.get_str("command_type").unwrap_or_default();
            let tid = c.get_opt_i64("task_id").ok().flatten();
            let rid = c.get_opt_i64("run_id").ok().flatten();
            let payload_val = c.get_json("payload_json");
            crate::services::orchestrator::cleanup_failed_command_side_effects(
                &state.db,
                &ctype,
                tid,
                rid,
                &payload_val,
                boot_cmd_reason,
                &now,
            )
            .await;
        }

        // Collect task_ids/run_ids that have a freshly queued pending launch command about to be delivered
        let pending_launch_rows = state
            .db
            .fetch_all(
                "SELECT task_id, run_id, command_type FROM agent_commands \
                 WHERE node_id = ? AND status = 'pending' \
                   AND command_type IN ('start', 'resume', 'restart', 'run_offline')",
                vec![node.id.into()],
            )
            .await
            .unwrap_or_default();
        let mut pending_rt_tasks = std::collections::HashSet::new();
        let mut pending_off_runs = std::collections::HashSet::new();
        for pr in pending_launch_rows {
            let ctype = pr.get_str("command_type").unwrap_or_default();
            if ctype == "run_offline" {
                if let Ok(Some(rid)) = pr.get_opt_i64("run_id") {
                    pending_off_runs.insert(rid);
                }
            } else if let Ok(Some(tid)) = pr.get_opt_i64("task_id") {
                pending_rt_tasks.insert(tid);
            }
        }

        // Transition any remaining orphaned 'pausing' tasks on this restarted node to 'paused'
        let orphan_pausing = state
            .db
            .fetch_all(
                "SELECT id FROM sync_tasks \
                 WHERE sync_mode = 'realtime' AND assigned_node_id = ? AND status = 'pausing'",
                vec![node.id.into()],
            )
            .await
            .unwrap_or_default();
        for r in orphan_pausing {
            if let Ok(tid) = r.get_i64("id") {
                if reported_task_ids.contains(&tid) || pending_rt_tasks.contains(&tid) {
                    continue;
                }
                let reason = "执行节点重启 (boot_id 变更)，原暂停中 Worker 已退出，置为已暂停";
                let _ = close_open_realtime_runs(&state.db, tid, "paused", reason).await;
                let _ = state
                    .db
                    .execute(
                        "UPDATE sync_tasks SET status = 'paused', lease_expires_at = NULL, last_error = ?, updated_at = ? \
                         WHERE id = ? AND assigned_node_id = ? AND status = 'pausing'",
                        vec![reason.into(), now.clone().into(), tid.into(), node.id.into()],
                    )
                    .await;
            }
        }

        // Transition orphaned active realtime tasks on this node to 'recovering'
        let orphan_rt = state
            .db
            .fetch_all(
                "SELECT id FROM sync_tasks \
                 WHERE sync_mode = 'realtime' AND assigned_node_id = ? \
                   AND status IN ('starting', 'running', 'running_snapshot', 'running_incremental')",
                vec![node.id.into()],
            )
            .await
            .unwrap_or_default();
        for r in orphan_rt {
            if let Ok(tid) = r.get_i64("id") {
                if reported_task_ids.contains(&tid) || pending_rt_tasks.contains(&tid) {
                    continue;
                }
                let reason = "执行节点重启 (boot_id 变更)，原 Worker 进程已消失，触发自动恢复";
                let _ = close_open_realtime_runs(&state.db, tid, "failed", reason).await;
                let _ = state
                    .db
                    .execute(
                        "UPDATE sync_tasks SET status = 'recovering', lease_expires_at = NULL, last_error = ?, updated_at = ? \
                         WHERE id = ? AND assigned_node_id = ? \
                           AND status IN ('starting', 'running', 'running_snapshot', 'running_incremental')",
                        vec![
                            reason.into(),
                            now.clone().into(),
                            tid.into(),
                            node.id.into(),
                        ],
                    )
                    .await;
            }
        }

        // Fail orphaned active offline runs on this node so serial/serial_on_success queues never deadlock
        let orphan_off = state
            .db
            .fetch_all(
                "SELECT r.id FROM sync_runs r \
                 JOIN sync_tasks t ON t.id = r.task_id \
                 WHERE t.sync_mode = 'offline' AND r.node_id = ? AND r.status IN ('starting', 'running')",
                vec![node.id.into()],
            )
            .await
            .unwrap_or_default();
        for r in orphan_off {
            if let Ok(rid) = r.get_i64("id") {
                if reported_run_ids.contains(&rid) || pending_off_runs.contains(&rid) {
                    continue;
                }
                let _ = state
                    .db
                    .execute(
                        "UPDATE sync_runs SET status = 'failed', error_summary = COALESCE(error_summary, '执行节点重启 (boot_id 变更)，运行中断'), finished_at = ?, updated_at = ? \
                         WHERE id = ? AND status IN ('starting', 'running')",
                        vec![now.clone().into(), now.clone().into(), rid.into()],
                    )
                    .await;
            }
        }
    }

    // Fetch pending commands for this node and mark them dispatched
    let cmd_rows = state
        .db
        .fetch_all(
            "SELECT * FROM agent_commands WHERE node_id = ? AND status = 'pending' ORDER BY id ASC LIMIT 20",
            vec![node.id.into()],
        )
        .await?;
    let mut commands = Vec::with_capacity(cmd_rows.len());
    for cr in cmd_rows {
        let cid = cr.get_i64("id")?;
        let ctype_str = cr.get_str("command_type")?;
        let ctype = parse_command_type(&ctype_str);
        if let Some(ct) = ctype {
            let payload_val = cr.get_json("payload_json");
            let created_dt = chrono::DateTime::parse_from_rfc3339(&cr.get_str("created_at")?)
                .map(|d| d.with_timezone(&Utc))
                .unwrap_or_else(|_| Utc::now());
            let claimed = state
                .db
                .execute(
                    "UPDATE agent_commands SET status = 'dispatched', dispatched_at = ?, delivery_attempts = delivery_attempts + 1, updated_at = ? \
                     WHERE id = ? AND status = 'pending'",
                    vec![now.clone().into(), now.clone().into(), cid.into()],
                )
                .await?;
            if claimed == 1 {
                commands.push(NodeCommand {
                    command_id: cid,
                    task_id: cr.get_opt_i64("task_id")?,
                    run_id: cr.get_opt_i64("run_id")?,
                    command_type: ct,
                    payload: payload_val,
                    created_at: created_dt,
                });
            }
        }
    }

    Ok(Json(HeartbeatResponse {
        server_time: Utc::now(),
        lease_ttl_secs: TASK_LEASE_TTL_SECS as u64,
        commands,
    }))
}

fn parse_command_type(s: &str) -> Option<CommandType> {
    match s {
        "start" => Some(CommandType::Start),
        "pause" => Some(CommandType::Pause),
        "resume" => Some(CommandType::Resume),
        "stop" => Some(CommandType::Stop),
        "restart" => Some(CommandType::Restart),
        "reload_tables" => Some(CommandType::ReloadTables),
        "reconcile" => Some(CommandType::Reconcile),
        "run_offline" => Some(CommandType::RunOffline),
        "test_connection" => Some(CommandType::TestConnection),
        _ => None,
    }
}

async fn agent_command_ack(
    State(state): State<AppState>,
    Path(command_id): Path<i64>,
    req: Request,
) -> ApiResult<Json<Value>> {
    let (node, body) = verify_agent_request(&state, req).await?;
    let payload: CommandAckRequest = parse_json_body(&body)?;
    let row = state
        .db
        .fetch_optional(
            "SELECT * FROM agent_commands WHERE id = ? AND node_id = ?",
            vec![command_id.into(), node.id.into()],
        )
        .await?
        .ok_or_else(|| ApiError::not_found("Command not found"))?;

    let prev_status = row.get_str("status")?;
    if prev_status == "done" || prev_status == "failed" {
        return Ok(Json(json!({ "ok": true })));
    }
    let now = now_iso();
    let res_json = payload
        .result
        .as_ref()
        .map(serde_json::to_string)
        .transpose()?;
    state
        .db
        .execute(
            "UPDATE agent_commands SET status = ?, message = ?, result_json = ?, updated_at = ? WHERE id = ?",
            vec![
                payload.status.clone().into(),
                payload.message.clone().into(),
                res_json.into(),
                now.clone().into(),
                command_id.into(),
            ],
        )
        .await?;

    let cmd_type = row.get_str("command_type")?;
    let cmd_payload = row.get_json("payload_json");
    let cmd_task_id = row.get_opt_i64("task_id")?;
    let cmd_run_id = row.get_opt_i64("run_id")?;
    if cmd_type == "pause" && payload.status == "done" {
        if let Some(tid) = cmd_task_id {
            let is_drain = cmd_payload.get("reason").and_then(|v| v.as_str()) == Some("node_drain");
            let next_st = if is_drain { "recovering" } else { "paused" };
            let updated = state
                .db
                .execute(
                    "UPDATE sync_tasks SET status = ?, updated_at = ? WHERE id = ? AND status = 'pausing'",
                    vec![next_st.into(), now.clone().into(), tid.into()],
                )
                .await?;
            if updated == 1 {
                let _ = close_open_realtime_runs(&state.db, tid, "paused", "任务已暂停").await;
            }
        }
    } else if payload.status == "failed" {
        let msg = payload.message.unwrap_or_else(|| "指令执行失败".into());
        crate::services::orchestrator::cleanup_failed_command_side_effects(
            &state.db,
            &cmd_type,
            cmd_task_id,
            cmd_run_id,
            &cmd_payload,
            &msg,
            &now,
        )
        .await;
    }
    Ok(Json(json!({ "ok": true })))
}

#[derive(Deserialize)]
struct BootstrapQuery {
    run_id: Option<i64>,
}

async fn agent_task_bootstrap(
    State(state): State<AppState>,
    Path(task_id): Path<i64>,
    Query(q): Query<BootstrapQuery>,
    req: Request,
) -> ApiResult<Json<Value>> {
    let (node, _) = verify_agent_request(&state, req).await?;
    let payload = build_worker_bootstrap_payload(
        &state.db,
        &state.crypto,
        &state.public_api_url,
        node.id,
        &node.node_key,
        &node.node_secret,
        &state.default_wal_dir,
        task_id,
        q.run_id,
    )
    .await?;
    Ok(Json(serde_json::to_value(payload)?))
}

async fn agent_get_datasource(
    State(state): State<AppState>,
    Path(ds_id): Path<i64>,
    req: Request,
) -> ApiResult<Json<Value>> {
    let (node, _) = verify_agent_request(&state, req).await?;
    verify_node_authorized_for_datasource(&state.db, node.id, ds_id).await?;
    let (spec, _) = load_data_source_spec(&state.db, &state.crypto, ds_id, None).await?;
    Ok(Json(serde_json::to_value(spec)?))
}

/// Recursive schema merge helper: restores `source_columns` / `source_primary_keys` omitted during compact uploads.
fn merge_omitted_schemas(incoming: &mut Value, existing: &Value, missing: &mut bool) {
    let Some(inc_obj) = incoming.as_object_mut() else {
        return;
    };
    let prev_tables = existing.get("tables").and_then(|v| v.as_object());
    if let Some(inc_tables) = inc_obj.get_mut("tables").and_then(|v| v.as_object_mut()) {
        for (tkey, tval) in inc_tables.iter_mut() {
            let Some(tobj) = tval.as_object_mut() else {
                continue;
            };
            let omitted = tobj
                .remove("schema_omitted")
                .and_then(|v| v.as_bool())
                .unwrap_or(false);
            let has_cols = tobj
                .get("source_columns")
                .and_then(|v| v.as_array())
                .is_some_and(|a| !a.is_empty());
            if !has_cols {
                if let Some(prev_t) = prev_tables.and_then(|pt| pt.get(tkey)).and_then(|v| v.as_object()) {
                    let same_ver = tobj.get("schema_version").is_some()
                        && tobj.get("schema_version") == prev_t.get("schema_version");
                    if omitted || same_ver {
                        if let Some(cols) = prev_t.get("source_columns") {
                            tobj.insert("source_columns".into(), cols.clone());
                        }
                        if !tobj.contains_key("source_primary_keys") {
                            if let Some(pks) = prev_t.get("source_primary_keys") {
                                tobj.insert("source_primary_keys".into(), pks.clone());
                            }
                        }
                    }
                }
            }
            let still_empty = tobj
                .get("source_columns")
                .and_then(|v| v.as_array())
                .is_none_or(|a| a.is_empty());
            if omitted && still_empty {
                *missing = true;
            }
        }
    }
    let prev_shards = existing.get("shards").and_then(|v| v.as_object());
    if let Some(inc_shards) = inc_obj.get_mut("shards").and_then(|v| v.as_object_mut()) {
        for (skey, sval) in inc_shards.iter_mut() {
            let empty_val = json!({});
            let prev_s = prev_shards.and_then(|ps| ps.get(skey)).unwrap_or(&empty_val);
            merge_omitted_schemas(sval, prev_s, missing);
        }
    }
}

async fn agent_report_checkpoint(
    State(state): State<AppState>,
    req: Request,
) -> ApiResult<Json<Value>> {
    let (node, body) = verify_agent_request(&state, req).await?;
    let mut payload: Value = parse_json_body(&body)?;
    let task_id = payload
        .get("task_id")
        .and_then(|v| v.as_i64())
        .ok_or_else(|| ApiError::bad_request("missing task_id"))?;
    let fencing_token = payload
        .get("fencing_token")
        .and_then(|v| v.as_i64())
        .unwrap_or(0);

    let task = state
        .db
        .fetch_optional(
            "SELECT fencing_token, assigned_node_id, status FROM sync_tasks WHERE id = ?",
            vec![task_id.into()],
        )
        .await?
        .ok_or_else(|| ApiError::not_found("Task not found"))?;
    if task.get_i64("fencing_token")? != fencing_token
        || task.get_opt_i64("assigned_node_id")? != Some(node.id)
    {
        return Err(ApiError::conflict(format!(
            "Stale fencing_token={} rejected (current={})",
            fencing_token,
            task.get_i64("fencing_token")?
        )));
    }
    let status = task.get_str("status")?;
    if matches!(status.as_str(), "draft" | "stopped" | "paused" | "recovering") {
        return Err(ApiError::conflict(format!(
            "Task #{} is {}, stale checkpoint rejected",
            task_id, status
        )));
    }

    let existing_cp = state
        .db
        .fetch_optional(
            "SELECT fencing_token, phase, checkpoint_json FROM sync_checkpoints WHERE task_id = ?",
            vec![task_id.into()],
        )
        .await?;
    let mut missing_omitted = false;
    if let Some(ref cp) = existing_cp {
        if cp.get_str("phase")? == "reset" && cp.get_i64("fencing_token")? >= fencing_token {
            return Err(ApiError::conflict("Checkpoint was reset; stale upload rejected"));
        }
        let prev_val = cp.get_json("checkpoint_json");
        merge_omitted_schemas(&mut payload, &prev_val, &mut missing_omitted);
    } else {
        merge_omitted_schemas(&mut payload, &json!({}), &mut missing_omitted);
    }

    let phase = payload
        .get("phase")
        .and_then(|v| v.as_str())
        .unwrap_or("snapshot")
        .to_string();
    let binlog = payload.get("binlog");
    let binlog_file = binlog.and_then(|b| b.get("file")).and_then(|v| v.as_str()).map(str::to_string);
    let binlog_pos = binlog.and_then(|b| b.get("pos")).and_then(|v| v.as_i64());
    let gtid_set = binlog.and_then(|b| b.get("gtid_set")).and_then(|v| v.as_str()).map(str::to_string);
    let now = now_iso();
    let dump_str = serde_json::to_string(&payload)?;

    if existing_cp.is_some() {
        let updated = state
            .db
            .execute(
                "UPDATE sync_checkpoints \
                 SET fencing_token = ?, phase = ?, binlog_file = ?, binlog_pos = ?, gtid_set = ?, checkpoint_json = ?, updated_at = ? \
                 WHERE task_id = ? \
                   AND NOT (phase = 'reset' AND fencing_token >= ?) \
                   AND fencing_token <= ? \
                   AND EXISTS ( \
                       SELECT 1 FROM sync_tasks t \
                       WHERE t.id = sync_checkpoints.task_id \
                         AND t.fencing_token = ? \
                         AND t.assigned_node_id = ? \
                         AND t.status NOT IN ('draft', 'stopped', 'paused', 'recovering') \
                   )",
                vec![
                    fencing_token.into(),
                    phase.into(),
                    binlog_file.into(),
                    binlog_pos.into(),
                    gtid_set.into(),
                    dump_str.into(),
                    now.into(),
                    task_id.into(),
                    fencing_token.into(),
                    fencing_token.into(),
                    fencing_token.into(),
                    node.id.into(),
                ],
            )
            .await?;
        if updated != 1 {
            return Err(ApiError::conflict(
                "Stale checkpoint or fencing_token rejected",
            ));
        }
    } else {
        // Re-check task lease/token before initial insert; unique constraint on task_id prevents clobbering concurrent reset.
        let still_owner = state
            .db
            .fetch_optional(
                "SELECT id FROM sync_tasks WHERE id = ? AND fencing_token = ? AND assigned_node_id = ? \
                 AND status NOT IN ('draft', 'stopped', 'paused', 'recovering')",
                vec![task_id.into(), fencing_token.into(), node.id.into()],
            )
            .await?
            .is_some();
        if !still_owner {
            return Err(ApiError::conflict(
                "Stale fencing_token rejected during checkpoint insert",
            ));
        }
        state
            .db
            .execute(
                "INSERT INTO sync_checkpoints (task_id, fencing_token, phase, binlog_file, binlog_pos, gtid_set, checkpoint_json, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                vec![
                    task_id.into(),
                    fencing_token.into(),
                    phase.into(),
                    binlog_file.into(),
                    binlog_pos.into(),
                    gtid_set.into(),
                    dump_str.into(),
                    now.into(),
                ],
            )
            .await?;
    }

    Ok(Json(json!({
        "ok": true,
        "schema_merge_supported": true,
        "schema_resync_required": missing_omitted,
    })))
}

async fn agent_report_status(
    State(state): State<AppState>,
    req: Request,
) -> ApiResult<Json<Value>> {
    let (node, body) = verify_agent_request(&state, req).await?;
    let report: TaskStatusReport = parse_json_body(&body)?;
    let now = now_iso();

    let task = state
        .db
        .fetch_optional("SELECT * FROM sync_tasks WHERE id = ?", vec![report.task_id.into()])
        .await?
        .ok_or_else(|| ApiError::not_found("Task not found"))?;
    let sync_mode = task.get_str("sync_mode")?;
    let project_id = task.get_i64("project_id")?;
    let task_name = task.get_str("name")?;

    if sync_mode == "realtime" {
        if task.get_opt_i64("assigned_node_id")? != Some(node.id) {
            return Err(ApiError::forbidden("Task is not assigned to this node"));
        }
        if task.get_i64("fencing_token")? != report.fencing_token {
            return Err(ApiError::conflict("Stale fencing_token rejected"));
        }
    } else if report.run_id <= 0 {
        return Err(ApiError::bad_request("Offline status report requires run_id"));
    }

    let is_crash_event = matches!(report.status.as_str(), "worker_crash" | "restart_burst");
    let norm_status = if is_crash_event {
        "failed"
    } else if report.status == "running" && sync_mode == "realtime" {
        "running_incremental"
    } else {
        report.status.as_str()
    };

    let task_status = task.get_str("status").unwrap_or_default();
    let is_active_report = matches!(
        norm_status,
        "starting" | "running" | "running_snapshot" | "running_incremental"
    );
    if sync_mode == "realtime"
        && matches!(task_status.as_str(), "draft" | "stopped" | "paused" | "recovering")
    {
        if is_active_report {
            return Err(ApiError::conflict(format!(
                "Realtime task #{} is {}; active status '{}' rejected",
                report.task_id, task_status, report.status
            )));
        }
        return Ok(Json(json!({ "ok": true })));
    }

    let prev_run = if report.run_id > 0 {
        let run = state
            .db
            .fetch_optional(
                "SELECT node_id, fencing_token, status, retry_count, restart_count, rows_read, rows_written, bytes_written, dirty_rows, error_summary, finished_at, config_snapshot_json \
                 FROM sync_runs WHERE id = ? AND task_id = ?",
                vec![report.run_id.into(), report.task_id.into()],
            )
            .await?
            .ok_or_else(|| ApiError::not_found("Run not found"))?;
        if run.get_opt_i64("node_id")? != Some(node.id) {
            return Err(ApiError::forbidden("Run is not assigned to this node"));
        }
        if run.get_i64("fencing_token")? != report.fencing_token {
            return Err(ApiError::conflict("Stale run fencing_token rejected"));
        }
        Some(run)
    } else {
        None
    };

    let existing_err = prev_run
        .as_ref()
        .and_then(|r| r.get_opt_str("error_summary").ok().flatten())
        .or_else(|| task.get_opt_str("last_error").ok().flatten());
    let effective_error = if is_crash_event
        && existing_err
            .as_deref()
            .is_some_and(|e| !e.is_empty() && !e.starts_with("Worker pid="))
    {
        existing_err.clone()
    } else {
        report.error_summary.clone()
    };

    let telem_str = report
        .telemetry
        .as_ref()
        .map(serde_json::to_string)
        .transpose()?;

    // Update run record
    if report.run_id > 0 {
        let is_terminal = matches!(norm_status, "success" | "failed" | "stopped" | "paused");
        let prev_finished = prev_run
            .as_ref()
            .and_then(|r| r.get_opt_str("finished_at").ok().flatten());
        let resumed_after_crash = !is_crash_event
            && prev_finished.is_some()
            && matches!(norm_status, "starting" | "running_snapshot" | "running_incremental");
        let next_restart_count = prev_run
            .as_ref()
            .and_then(|r| r.get_i64("restart_count").ok())
            .unwrap_or(0)
            + if resumed_after_crash { 1 } else { 0 };
        let next_finished_at = if is_terminal {
            Some(now.clone())
        } else if resumed_after_crash {
            None
        } else {
            prev_finished
        };
        let next_rows_read = if is_crash_event {
            prev_run.as_ref().and_then(|r| r.get_i64("rows_read").ok()).unwrap_or(0)
        } else {
            prev_run
                .as_ref()
                .and_then(|r| r.get_i64("rows_read").ok())
                .unwrap_or(0)
                .max(report.rows_read as i64)
        };
        let next_rows_written = if is_crash_event {
            prev_run.as_ref().and_then(|r| r.get_i64("rows_written").ok()).unwrap_or(0)
        } else {
            prev_run
                .as_ref()
                .and_then(|r| r.get_i64("rows_written").ok())
                .unwrap_or(0)
                .max(report.rows_written as i64)
        };
        let next_bytes_written = if is_crash_event {
            prev_run.as_ref().and_then(|r| r.get_i64("bytes_written").ok()).unwrap_or(0)
        } else {
            prev_run
                .as_ref()
                .and_then(|r| r.get_i64("bytes_written").ok())
                .unwrap_or(0)
                .max(report.bytes_written as i64)
        };
        let next_dirty_rows = if is_crash_event {
            prev_run.as_ref().and_then(|r| r.get_i64("dirty_rows").ok()).unwrap_or(0)
        } else {
            prev_run
                .as_ref()
                .and_then(|r| r.get_i64("dirty_rows").ok())
                .unwrap_or(0)
                .max(report.dirty_rows as i64)
        };
        let mut final_run_status = norm_status.to_string();
        let mut next_retry_at: Option<String> = None;

        // Offline auto-retry with non-idempotent append guard
        if sync_mode == "offline" && norm_status == "failed" {
            if let Some(ref run_row) = prev_run {
                let sched_val = effective_task_schedule_json(&task);
                let max_retries = sched_val
                    .get("max_retries")
                    .and_then(|v| v.as_i64())
                    .unwrap_or(0);
                let retry_wait = sched_val
                    .get("retry_wait_minutes")
                    .and_then(|v| v.as_i64())
                    .unwrap_or(5);
                let cur_retries = run_row.get_i64("retry_count")?;
                let cfg_snap = run_row.get_json("config_snapshot_json");
                // Check accumulated next_rows_written (not raw report.rows_written which is 0 on crash)
                let non_idem = is_non_idempotent_append_offline(&cfg_snap) && next_rows_written > 0;
                if cur_retries < max_retries && !non_idem {
                    final_run_status = "retry_waiting".into();
                    next_retry_at = Some(iso_after_secs(retry_wait * 60));
                }
            }
        }

        let run_update_sql = if sync_mode == "offline" {
            "UPDATE sync_runs \
             SET status = ?, worker_pid = COALESCE(?, worker_pid), rows_read = ?, rows_written = ?, bytes_written = ?, dirty_rows = ?, business_lag_ms = ?, transport_lag_ms = ?, backpressure_pct = ?, rss_mb = ?, restart_count = ?, telemetry_json = COALESCE(?, telemetry_json), error_summary = ?, next_retry_at = ?, finished_at = ?, updated_at = ? \
             WHERE id = ? AND task_id = ? AND node_id = ? AND fencing_token = ? \
               AND status NOT IN ('stopped', 'success', 'retried')"
        } else {
            "UPDATE sync_runs \
             SET status = ?, worker_pid = COALESCE(?, worker_pid), rows_read = ?, rows_written = ?, bytes_written = ?, dirty_rows = ?, business_lag_ms = ?, transport_lag_ms = ?, backpressure_pct = ?, rss_mb = ?, restart_count = ?, telemetry_json = COALESCE(?, telemetry_json), error_summary = ?, next_retry_at = ?, finished_at = ?, updated_at = ? \
             WHERE id = ? AND task_id = ? AND node_id = ? AND fencing_token = ?"
        };
        let updated_run = state
            .db
            .execute(
                run_update_sql,
                vec![
                    final_run_status.clone().into(),
                    report.worker_pid.map(|p| p as i64).into(),
                    next_rows_read.into(),
                    next_rows_written.into(),
                    next_bytes_written.into(),
                    next_dirty_rows.into(),
                    report.business_lag_ms.into(),
                    report.transport_lag_ms.into(),
                    report.backpressure_pct.into(),
                    report.rss_mb.into(),
                    next_restart_count.into(),
                    telem_str.clone().into(),
                    effective_error.clone().into(),
                    next_retry_at.into(),
                    next_finished_at.into(),
                    now.clone().into(),
                    report.run_id.into(),
                    report.task_id.into(),
                    node.id.into(),
                    report.fencing_token.into(),
                ],
            )
            .await?;
        if updated_run != 1 {
            return Err(ApiError::conflict("Stale run status update rejected"));
        }

        // Fire optional external scheduler completion webhook callback for terminal offline runs
        if sync_mode == "offline" && matches!(final_run_status.as_str(), "success" | "failed") {
            let sched_val = effective_task_schedule_json(&task);
            let cfg_val = prev_run
                .as_ref()
                .map(|r| r.get_json("config_snapshot_json"))
                .filter(|v| v.is_object())
                .unwrap_or_else(|| effective_task_config_json(&task));
            let cb_url = sched_val
                .get("callback_webhook_url")
                .or_else(|| cfg_val.get("callback_webhook_url"))
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| s.starts_with("http://") || s.starts_with("https://"))
                .map(String::from);
            if let Some(url) = cb_url {
                let cb_secret = sched_val
                    .get("callback_webhook_secret")
                    .or_else(|| cfg_val.get("callback_webhook_secret"))
                    .and_then(|v| v.as_str())
                    .map(String::from);
                let payload = json!({
                    "event": "offline_run.completed",
                    "project_id": project_id,
                    "task_id": report.task_id,
                    "task_name": task_name,
                    "run_id": report.run_id,
                    "status": final_run_status,
                    "rows_read": report.rows_read,
                    "rows_written": report.rows_written,
                    "bytes_written": report.bytes_written,
                    "dirty_rows": report.dirty_rows,
                    "error_summary": report.error_summary,
                    "finished_at": now,
                });
                tokio::spawn(async move {
                    let _permit = match notify_semaphore().acquire().await {
                        Ok(p) => p,
                        Err(_) => return,
                    };
                    if let Err(e) = validate_outbound_url(&url).await {
                        tracing::warn!("Blocked unsafe offline completion webhook URL {}: {}", url, e);
                        return;
                    }
                    let mut req = shared_http_client()
                        .post(&url)
                        .header("X-RustCDC-Event", "offline_run.completed")
                        .json(&payload);
                    if let Some(sec) = cb_secret.filter(|s| !s.is_empty()) {
                        req = req.header("X-RustCDC-Webhook-Secret", sec);
                    }
                    if let Err(e) = req.send().await {
                        tracing::warn!("Offline completion webhook to {} failed: {}", url, e);
                    }
                });
            }
        }
    }

    // Update task status & lease for realtime tasks
    if sync_mode == "realtime" {
        let lease_exp = if matches!(
            norm_status,
            "starting" | "running_snapshot" | "running_incremental"
        ) {
            Some(iso_after_secs(TASK_LEASE_TTL_SECS))
        } else {
            None
        };
        let task_last_error = if matches!(
            norm_status,
            "running_snapshot" | "running_incremental" | "paused" | "stopped" | "recovering"
        ) {
            report.error_summary.clone()
        } else {
            effective_error.clone()
        };
        let is_running_status = matches!(
            norm_status,
            "starting" | "running" | "running_snapshot" | "running_incremental"
        );
        // Preserve `pausing` when an in-flight running heartbeat arrives before the Agent completes
        // `pause` and sends `agent_command_ack`; terminal reports (`paused`/`stopped`/`failed`) may still transition out of `pausing`.
        let update_sql = if is_running_status {
            "UPDATE sync_tasks \
             SET status = CASE WHEN status = 'pausing' THEN 'pausing' ELSE ? END, \
                 lease_expires_at = COALESCE(?, lease_expires_at), last_error = ?, updated_at = ? \
             WHERE id = ? AND fencing_token = ? AND assigned_node_id = ? \
               AND status NOT IN ('draft', 'stopped', 'paused', 'recovering')"
        } else {
            "UPDATE sync_tasks \
             SET status = ?, lease_expires_at = COALESCE(?, lease_expires_at), last_error = ?, updated_at = ? \
             WHERE id = ? AND fencing_token = ? AND assigned_node_id = ? \
               AND status NOT IN ('draft', 'stopped', 'paused', 'recovering')"
        };
        let updated_task = state
            .db
            .execute(
                update_sql,
                vec![
                    norm_status.into(),
                    lease_exp.into(),
                    task_last_error.into(),
                    now.clone().into(),
                    report.task_id.into(),
                    report.fencing_token.into(),
                    node.id.into(),
                ],
            )
            .await?;
        if updated_task != 1 {
            return Err(ApiError::conflict(
                "Stale task status update rejected (fencing_token or state changed)",
            ));
        }
    }

    // Batch-upsert table-level progress in one transaction (avoiding N+1 per table) and detect
    // per-table isolation / recovery transitions.
    let mut newly_paused_tables: Vec<(String, String, Option<String>)> = Vec::new();
    let mut recovered_tables: Vec<(String, String)> = Vec::new();
    if !report.table_statuses.is_empty() {
        // Deduplicate incoming statuses by (source_db, source_table) keeping the latest entry.
        let mut dedup_idx: std::collections::HashMap<(&str, &str), usize> =
            std::collections::HashMap::with_capacity(report.table_statuses.len());
        for (idx, ts) in report.table_statuses.iter().enumerate() {
            dedup_idx.insert((ts.source_db.as_str(), ts.source_table.as_str()), idx);
        }
        let mut ordered_indices: Vec<usize> = dedup_idx.into_values().collect();
        ordered_indices.sort_unstable();

        let mut last_err: Option<anyhow::Error> = None;
        for attempt in 0..2 {
            let existing_rows = state
                .db
                .fetch_all(
                    "SELECT id, source_db, source_table, stage FROM sync_table_statuses WHERE task_id = ?",
                    vec![report.task_id.into()],
                )
                .await?;
            let mut existing_map: std::collections::HashMap<(String, String), (i64, String)> =
                std::collections::HashMap::with_capacity(existing_rows.len());
            for r in existing_rows {
                if let (Ok(id), Ok(sdb), Ok(stbl), Ok(stg)) = (
                    r.get_i64("id"),
                    r.get_str("source_db"),
                    r.get_str("source_table"),
                    r.get_str("stage"),
                ) {
                    existing_map.insert((sdb, stbl), (id, stg));
                }
            }

            let mut stmts: Vec<(String, Vec<crate::db::DbParam>)> =
                Vec::with_capacity(ordered_indices.len());
            let mut batch_paused: Vec<(String, String, Option<String>)> = Vec::new();
            let mut batch_recovered: Vec<(String, String)> = Vec::new();

            for &idx in &ordered_indices {
                let ts = &report.table_statuses[idx];
                let last_ev = ts
                    .last_event_at
                    .map(|d| d.to_rfc3339_opts(chrono::SecondsFormat::Millis, true));
                let existing = existing_map.get(&(ts.source_db.clone(), ts.source_table.clone()));
                let prev_stage = existing.map(|(_, s)| s.as_str());
                if let Some((row_id, _)) = existing {
                    stmts.push((
                        "UPDATE sync_table_statuses SET target_db = ?, target_table = ?, stage = ?, snapshot_total_rows = ?, snapshot_done_rows = ?, snapshot_total_bytes = ?, snapshot_done_bytes = ?, snapshot_eta_secs = ?, inc_rows = ?, last_event_at = COALESCE(?, last_event_at), last_error = ?, updated_at = ? WHERE id = ?".to_string(),
                        vec![
                            ts.target_db.clone().into(),
                            ts.target_table.clone().into(),
                            ts.stage.clone().into(),
                            (ts.snapshot_total_rows as i64).into(),
                            (ts.snapshot_done_rows as i64).into(),
                            (ts.snapshot_total_bytes as i64).into(),
                            (ts.snapshot_done_bytes as i64).into(),
                            ts.snapshot_eta_secs.map(|v| v as i64).into(),
                            (ts.inc_rows as i64).into(),
                            last_ev.into(),
                            ts.last_error.clone().into(),
                            now.clone().into(),
                            (*row_id).into(),
                        ],
                    ));
                } else {
                    stmts.push((
                        "INSERT INTO sync_table_statuses (task_id, source_db, source_table, target_db, target_table, stage, snapshot_total_rows, snapshot_done_rows, snapshot_total_bytes, snapshot_done_bytes, snapshot_eta_secs, inc_rows, last_event_at, last_error, updated_at) \
                         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)".to_string(),
                        vec![
                            report.task_id.into(),
                            ts.source_db.clone().into(),
                            ts.source_table.clone().into(),
                            ts.target_db.clone().into(),
                            ts.target_table.clone().into(),
                            ts.stage.clone().into(),
                            (ts.snapshot_total_rows as i64).into(),
                            (ts.snapshot_done_rows as i64).into(),
                            (ts.snapshot_total_bytes as i64).into(),
                            (ts.snapshot_done_bytes as i64).into(),
                            ts.snapshot_eta_secs.map(|v| v as i64).into(),
                            (ts.inc_rows as i64).into(),
                            last_ev.into(),
                            ts.last_error.clone().into(),
                            now.clone().into(),
                        ],
                    ));
                }
                if !ts.source_db.trim().is_empty() && !ts.source_table.trim().is_empty() {
                    if ts.stage == "paused_error" && prev_stage != Some("paused_error") {
                        batch_paused.push((
                            ts.source_db.clone(),
                            ts.source_table.clone(),
                            ts.last_error.clone(),
                        ));
                    } else if ts.stage == "streaming"
                        && matches!(
                            prev_stage,
                            Some("paused_error" | "recovering" | "snapshotting")
                        )
                    {
                        batch_recovered.push((ts.source_db.clone(), ts.source_table.clone()));
                    }
                }
            }

            match state.db.execute_batch_in_tx(stmts).await {
                Ok(()) => {
                    newly_paused_tables = batch_paused;
                    recovered_tables = batch_recovered;
                    last_err = None;
                    break;
                }
                Err(e) if attempt == 0 => {
                    let msg = e.to_string().to_ascii_lowercase();
                    if msg.contains("unique") || msg.contains("duplicate") {
                        // Concurrent status report raced on initial INSERT; re-fetch and retry once.
                        last_err = Some(e);
                        continue;
                    }
                    return Err(e.into());
                }
                Err(e) => {
                    return Err(e.into());
                }
            }
        }
        if let Some(e) = last_err {
            return Err(e.into());
        }
    }

    if sync_mode == "realtime" {
        for (s_db, s_tbl, ts_err) in newly_paused_tables {
            let msg = match ts_err.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
                Some(err) => truncate_chars(err, 800),
                None => format!(
                    "表 {}.{} 同步异常已自动隔离（其余表继续同步），请在「同步表进度」排查并点击「重跑全量」重建恢复",
                    s_db, s_tbl
                ),
            };
            let _ = emit_table_isolated_alert(
                &state.db,
                &state.crypto,
                Some(project_id),
                report.task_id,
                Some(node.id),
                "realtime",
                &s_db,
                &s_tbl,
                format!("单表异常已自动隔离: {} ({}.{})", task_name, s_db, s_tbl),
                msg,
                Some(json!({ "task_id": report.task_id, "run_id": report.run_id })),
                60,
            )
            .await;
        }
        for (s_db, s_tbl) in recovered_tables {
            let tbl_key = format!("{}.{}", s_db, s_tbl).trim().to_ascii_lowercase();
            let _ = resolve_alert_if_firing_with_payload(
                &state.db,
                &state.crypto,
                Some(project_id),
                "realtime",
                "table_recovery",
                report.task_id,
                Some(&json!({
                    "isolated_table": tbl_key,
                    "source_db": s_db,
                    "source_table": s_tbl,
                })),
                &format!("隔离单表已恢复同步: {} ({}.{})", task_name, s_db, s_tbl),
                &format!("表 {}.{} 已重新进入实时增量同步状态", s_db, s_tbl),
            )
            .await;
        }
    }

    // Record task telemetry metric sample
    let rps = report.telemetry.as_ref().map(|t| t.rows_per_sec).unwrap_or(0.0);
    let bps = report.telemetry.as_ref().map(|t| t.bytes_per_sec).unwrap_or(0.0);
    let _ = state
        .db
        .execute(
            "INSERT INTO metric_samples (scope_type, scope_id, ts, rps, bps, business_lag_ms, transport_lag_ms, backpressure_pct, rss_mb) \
             VALUES ('task', ?, ?, ?, ?, ?, ?, ?, ?)",
            vec![
                report.task_id.into(),
                now.into(),
                rps.into(),
                bps.into(),
                report.business_lag_ms.into(),
                report.transport_lag_ms.into(),
                report.backpressure_pct.into(),
                report.rss_mb.into(),
            ],
        )
        .await;

    // Standalone Alerting Evaluation (all 12 realtime + 4 offline metrics with dynamic rule thresholds)
    if norm_status == "failed" {
        let err_msg = effective_error
            .clone()
            .or_else(|| report.error_summary.clone())
            .unwrap_or_else(|| "Worker 异常退出".into());
        let ev_type = if report.status == "restart_burst" {
            "restart_burst"
        } else if report.status == "worker_crash"
            || err_msg.contains("崩溃")
            || err_msg.to_ascii_lowercase().contains("crash")
        {
            "worker_crash"
        } else if err_msg.contains("脏数据") || err_msg.to_ascii_lowercase().contains("dirty") {
            "dirty_threshold_exceeded"
        } else {
            "task_failed"
        };
        let alert_title = if ev_type == "restart_burst" {
            format!("实时任务频繁重启: {}", task_name)
        } else {
            format!("同步任务运行失败: {}", task_name)
        };
        let _ = emit_alert(
            &state.db,
            &state.crypto,
            AlertEmitInput {
                project_id: Some(project_id),
                task_id: Some(report.task_id),
                node_id: Some(node.id),
                scope: sync_mode.clone(),
                event_type: ev_type.into(),
                severity: "critical".into(),
                title: alert_title,
                message: err_msg,
                payload: json!({ "task_id": report.task_id, "run_id": report.run_id }),
                cooldown_secs: 300,
            },
        )
        .await;
    } else if matches!(norm_status, "running_incremental" | "running_snapshot" | "success") {
        let _ = resolve_alert_if_firing(
            &state.db,
            &state.crypto,
            Some(project_id),
            &sync_mode,
            "task_failed",
            report.task_id,
            &format!("同步任务已恢复正常: {}", task_name),
            &format!("任务 {} 当前状态为 {}。", task_name, norm_status),
        )
        .await;
        let _ = resolve_alert_if_firing(
            &state.db,
            &state.crypto,
            Some(project_id),
            &sync_mode,
            "dirty_recovery",
            report.task_id,
            &format!("同步任务脏数据告警已恢复: {}", task_name),
            &format!("任务 {} 已恢复正常运行 ({})。", task_name, norm_status),
        )
        .await;
    }

    if sync_mode == "realtime" && norm_status == "running_incremental" {
        let cfg_val = effective_task_config_json(&task);
        let (biz_en, biz_rule_secs, biz_cd) =
            resolve_rule_threshold(&state.db, Some(project_id), "realtime", "business_lag", 600.0).await;
        let lag_threshold_secs = cfg_val
            .get("runtime")
            .and_then(|r| r.get("lag_alert_threshold_secs"))
            .and_then(|v| v.as_i64())
            .unwrap_or(biz_rule_secs as i64);
        if biz_en && lag_threshold_secs > 0 && report.business_lag_ms > lag_threshold_secs * 1000 {
            let _ = emit_alert(
                &state.db,
                &state.crypto,
                AlertEmitInput {
                    project_id: Some(project_id),
                    task_id: Some(report.task_id),
                    node_id: Some(node.id),
                    scope: "realtime".into(),
                    event_type: "business_lag".into(),
                    severity: "warning".into(),
                    title: format!("实时任务业务延迟超限: {}", task_name),
                    message: format!(
                        "当前业务延迟 {} 秒（阈值 {} 秒）",
                        report.business_lag_ms / 1000,
                        lag_threshold_secs
                    ),
                    payload: json!({ "business_lag_ms": report.business_lag_ms }),
                    cooldown_secs: biz_cd,
                },
            )
            .await;
        } else if lag_threshold_secs > 0 && report.business_lag_ms <= lag_threshold_secs * 500 {
            let _ = resolve_alert_if_firing(
                &state.db,
                &state.crypto,
                Some(project_id),
                "realtime",
                "lag_recovery",
                report.task_id,
                &format!("实时任务延迟已收敛恢复: {}", task_name),
                &format!("当前业务延迟已降至 {} 秒。", report.business_lag_ms / 1000),
            )
            .await;
        }

        // Transport lag alert & independent recovery (isolated group_key from business_lag)
        let (tr_en, tr_thresh, tr_cd) =
            resolve_rule_threshold(&state.db, Some(project_id), "realtime", "transport_lag", 600.0).await;
        if tr_en && tr_thresh > 0.0 && report.transport_lag_ms > (tr_thresh as i64) * 1000 {
            let _ = emit_alert(
                &state.db,
                &state.crypto,
                AlertEmitInput {
                    project_id: Some(project_id),
                    task_id: Some(report.task_id),
                    node_id: Some(node.id),
                    scope: "realtime".into(),
                    event_type: "transport_lag".into(),
                    severity: "warning".into(),
                    title: format!("实时任务传输延迟超限: {}", task_name),
                    message: format!(
                        "当前传输延迟 {} 秒（阈值 {:.0} 秒）",
                        report.transport_lag_ms / 1000,
                        tr_thresh
                    ),
                    payload: json!({ "transport_lag_ms": report.transport_lag_ms }),
                    cooldown_secs: tr_cd,
                },
            )
            .await;
        } else if tr_thresh > 0.0 && report.transport_lag_ms <= (tr_thresh as i64) * 500 {
            let _ = resolve_alert_if_firing(
                &state.db,
                &state.crypto,
                Some(project_id),
                "realtime",
                "transport_lag_recovery",
                report.task_id,
                &format!("实时任务传输延迟已恢复: {}", task_name),
                &format!("当前传输延迟已降至 {} 秒。", report.transport_lag_ms / 1000),
            )
            .await;
        }
    }

    // Sustained backpressure debounce alert & recovery (tracks running_snapshot / running_incremental,
    // resets immediately on non-running states or drop < 40%)
    if sync_mode == "realtime" {
        let is_running_rt = matches!(norm_status, "running_snapshot" | "running_incremental");
        let (bp_hi_en, bp_hi_thresh, bp_hi_cd) =
            resolve_rule_threshold(&state.db, Some(project_id), "realtime", "backpressure_high", 85.0).await;
        let (bp_warn_en, bp_warn_thresh, bp_warn_cd) =
            resolve_rule_threshold(&state.db, Some(project_id), "realtime", "backpressure_warn", 60.0).await;
        let (bp_level, bp_secs, bp_samples) = state.backpressure_tracker.record(
            report.task_id,
            report.backpressure_pct,
            is_running_rt,
            bp_warn_thresh,
            bp_hi_thresh,
        );
        match bp_level {
            Some(crate::services::alerting::BackpressureAlertLevel::High) if bp_hi_en => {
                let _ = emit_alert(
                    &state.db,
                    &state.crypto,
                    AlertEmitInput {
                        project_id: Some(project_id),
                        task_id: Some(report.task_id),
                        node_id: Some(node.id),
                        scope: "realtime".into(),
                        event_type: "backpressure_high".into(),
                        severity: "critical".into(),
                        title: format!("Worker 背压严重: {}", task_name),
                        message: format!(
                            "当前通道背压 {:.1}% >= {:.0}%（已持续 {} 秒，连续 {} 次采样）",
                            report.backpressure_pct,
                            bp_hi_thresh,
                            bp_secs as u64,
                            bp_samples
                        ),
                        payload: json!({
                            "backpressure_pct": (report.backpressure_pct * 10.0).round() / 10.0,
                            "level": "high",
                            "sustained_secs": bp_secs as u64,
                            "samples": bp_samples,
                        }),
                        cooldown_secs: bp_hi_cd,
                    },
                )
                .await;
            }
            Some(crate::services::alerting::BackpressureAlertLevel::Warn) if bp_warn_en => {
                let _ = emit_alert(
                    &state.db,
                    &state.crypto,
                    AlertEmitInput {
                        project_id: Some(project_id),
                        task_id: Some(report.task_id),
                        node_id: Some(node.id),
                        scope: "realtime".into(),
                        event_type: "backpressure_warn".into(),
                        severity: "warning".into(),
                        title: format!("Worker 背压偏高预警: {}", task_name),
                        message: format!(
                            "当前通道背压 {:.1}% >= {:.0}%（已持续 {} 秒，连续 {} 次采样）",
                            report.backpressure_pct,
                            bp_warn_thresh,
                            bp_secs as u64,
                            bp_samples
                        ),
                        payload: json!({
                            "backpressure_pct": (report.backpressure_pct * 10.0).round() / 10.0,
                            "level": "warn",
                            "sustained_secs": bp_secs as u64,
                            "samples": bp_samples,
                        }),
                        cooldown_secs: bp_warn_cd,
                    },
                )
                .await;
            }
            _ if is_running_rt
                && report.backpressure_pct
                    < (bp_warn_thresh - 15.0)
                        .clamp(10.0, crate::services::alerting::BACKPRESSURE_RECOVERY_PCT) =>
            {
                let rec_thresh = (bp_warn_thresh - 15.0)
                    .clamp(10.0, crate::services::alerting::BACKPRESSURE_RECOVERY_PCT);
                let _ = resolve_alert_if_firing(
                    &state.db,
                    &state.crypto,
                    Some(project_id),
                    "realtime",
                    "backpressure_recovery",
                    report.task_id,
                    &format!("Worker 背压已恢复正常: {}", task_name),
                    &format!(
                        "当前通道背压已回落至 {:.1}%（< {:.0}%）。",
                        report.backpressure_pct, rec_thresh
                    ),
                )
                .await;
            }
            _ if matches!(norm_status, "paused" | "stopped") => {
                let _ = resolve_alert_if_firing(
                    &state.db,
                    &state.crypto,
                    Some(project_id),
                    "realtime",
                    "backpressure_recovery",
                    report.task_id,
                    &format!("Worker 背压告警已关闭（任务已{}）: {}", norm_status, task_name),
                    &format!("任务 {} 已进入 {} 状态。", task_name, norm_status),
                )
                .await;
            }
            _ => {}
        }

        // Worker memory usage evaluation (`worker_memory_high` percentage of node total RAM)
        if is_running_rt && report.rss_mb > 0.0 {
            let node_mem_total_mb = state
                .db
                .fetch_optional(
                    "SELECT mem_total_mb FROM agent_nodes WHERE id = ?",
                    vec![node.id.into()],
                )
                .await
                .ok()
                .flatten()
                .and_then(|r| r.get_i64("mem_total_mb").ok())
                .unwrap_or(0);
            if node_mem_total_mb > 0 {
                let mem_pct = (report.rss_mb / node_mem_total_mb as f64) * 100.0;
                let (mem_en, mem_thresh, mem_cd) = resolve_rule_threshold(
                    &state.db,
                    Some(project_id),
                    "realtime",
                    "worker_memory_high",
                    90.0,
                )
                .await;
                if mem_en && mem_thresh > 0.0 && mem_pct >= mem_thresh {
                    let _ = emit_alert(
                        &state.db,
                        &state.crypto,
                        AlertEmitInput {
                            project_id: Some(project_id),
                            task_id: Some(report.task_id),
                            node_id: Some(node.id),
                            scope: "realtime".into(),
                            event_type: "worker_memory_high".into(),
                            severity: "warning".into(),
                            title: format!("Worker 内存占用过高: {}", task_name),
                            message: format!(
                                "当前 Worker RSS {:.1} MB（占节点总内存 {:.1}% >= 阈值 {:.0}%）",
                                report.rss_mb, mem_pct, mem_thresh
                            ),
                            payload: json!({
                                "rss_mb": report.rss_mb,
                                "node_mem_total_mb": node_mem_total_mb,
                                "mem_pct": (mem_pct * 10.0).round() / 10.0,
                            }),
                            cooldown_secs: mem_cd,
                        },
                    )
                    .await;
                } else if mem_thresh > 0.0 && mem_pct < mem_thresh * 0.75 {
                    let _ = resolve_alert_if_firing(
                        &state.db,
                        &state.crypto,
                        Some(project_id),
                        "realtime",
                        "worker_memory_recovery",
                        report.task_id,
                        &format!("Worker 内存占用已恢复正常: {}", task_name),
                        &format!(
                            "当前 Worker RSS {:.1} MB（占节点总内存 {:.1}%）。",
                            report.rss_mb, mem_pct
                        ),
                    )
                    .await;
                }
            }
        }
    }

    Ok(Json(json!({ "ok": true })))
}

async fn agent_report_ddl(
    State(state): State<AppState>,
    req: Request,
) -> ApiResult<Json<Value>> {
    let (node, body) = verify_agent_request(&state, req).await?;
    let report: DdlAuditReport = parse_json_body(&body)?;
    verify_node_owns_task_or_run(&state.db, node.id, report.task_id, None, false).await?;
    let is_isolated = report.status == "paused_isolated"
        && !report.source_db.trim().is_empty()
        && !report.source_table.trim().is_empty();
    let iso_db = report.source_db.clone();
    let iso_tbl = report.source_table.clone();
    let iso_ddl_type = report.ddl_type.clone();
    let iso_err = report.error_message.clone();
    state
        .db
        .execute(
            "INSERT INTO sync_ddl_logs (task_id, source_db, source_table, ddl_type, source_ddl, target_ddl, policy_applied, status, error_message, created_at) \
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            vec![
                report.task_id.into(),
                report.source_db.into(),
                report.source_table.into(),
                report.ddl_type.into(),
                report.source_ddl.into(),
                report.target_ddl.into(),
                report.policy_applied.into(),
                report.status.into(),
                report.error_message.into(),
                now_iso().into(),
            ],
        )
        .await?;
    if is_isolated {
        if let Ok(Some(t)) = state
            .db
            .fetch_optional(
                "SELECT project_id, name, sync_mode FROM sync_tasks WHERE id = ?",
                vec![report.task_id.into()],
            )
            .await
        {
            let task_name = t.get_str("name").unwrap_or_default();
            let scope = t.get_str("sync_mode").unwrap_or_else(|_| "realtime".into());
            let err_body = iso_err
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or("目标端执行 DDL 失败，已隔离该单表");
            let ddl_label = if iso_ddl_type.trim().is_empty() {
                "-"
            } else {
                iso_ddl_type.as_str()
            };
            let _ = emit_table_isolated_alert(
                &state.db,
                &state.crypto,
                t.get_opt_i64("project_id").ok().flatten(),
                report.task_id,
                Some(node.id),
                &scope,
                &iso_db,
                &iso_tbl,
                format!(
                    "单表 DDL 失败已自动隔离: {} ({}.{})",
                    task_name, iso_db, iso_tbl
                ),
                format!("DDL 类型：{}\n{}", ddl_label, truncate_chars(err_body, 800)),
                Some(json!({ "ddl_type": iso_ddl_type })),
                0,
            )
            .await;
        }
    }
    Ok(Json(json!({ "ok": true })))
}

async fn agent_report_dirty(
    State(state): State<AppState>,
    req: Request,
) -> ApiResult<Json<Value>> {
    let (node, body) = verify_agent_request(&state, req).await?;
    let report: DirtyRecordReport = parse_json_body(&body)?;
    verify_node_owns_task_or_run(
        &state.db,
        node.id,
        report.task_id,
        (report.run_id > 0).then_some(report.run_id),
        false,
    )
    .await?;
    let sample_str = report
        .raw_sample
        .as_ref()
        .map(serde_json::to_string)
        .transpose()?;
    state
        .db
        .execute(
            "INSERT INTO sync_dirty_records (task_id, run_id, source_db, source_table, reason, raw_sample_json, external_error_url, created_at) \
             VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            vec![
                report.task_id.into(),
                (if report.run_id > 0 { Some(report.run_id) } else { None }).into(),
                report.source_db.clone().into(),
                report.source_table.clone().into(),
                report.reason.clone().into(),
                sample_str.into(),
                report.doris_error_url.into(),
                now_iso().into(),
            ],
        )
        .await?;
    if let Ok(Some(t)) = state
        .db
        .fetch_optional(
            "SELECT project_id, name, sync_mode FROM sync_tasks WHERE id = ?",
            vec![report.task_id.into()],
        )
        .await
    {
        let _ = emit_alert(
            &state.db,
            &state.crypto,
            AlertEmitInput {
                project_id: t.get_opt_i64("project_id").ok().flatten(),
                task_id: Some(report.task_id),
                node_id: Some(node.id),
                scope: t.get_str("sync_mode").unwrap_or_else(|_| "realtime".into()),
                event_type: "write_error".into(),
                severity: "warning".into(),
                title: format!(
                    "同步写入异常/脏数据: {} ({}.{})",
                    t.get_str("name").unwrap_or_default(),
                    report.source_db,
                    report.source_table
                ),
                message: report.reason.clone(),
                payload: json!({ "source_table": format!("{}.{}", report.source_db, report.source_table) }),
                cooldown_secs: 60,
            },
        )
        .await;
    }
    Ok(Json(json!({ "ok": true })))
}

async fn agent_report_reconcile(
    State(state): State<AppState>,
    req: Request,
) -> ApiResult<Json<Value>> {
    let (node, body) = verify_agent_request(&state, req).await?;
    let report: ReconcileReportRequest = parse_json_body(&body)?;
    verify_node_owns_task_or_run(
        &state.db,
        node.id,
        report.task_id,
        report.run_id.filter(|&r| r > 0),
        true,
    )
    .await?;
    let now = now_iso();
    let details_str = serde_json::to_string(&report.details)?;

    if let Some(jid) = report.reconcile_job_id {
        let updated = state
            .db
            .execute(
                "UPDATE sync_reconcile_jobs SET status = ?, total_tables = ?, matched_tables = ?, diff_tables = ?, details_json = ?, finished_at = ? \
                 WHERE id = ? AND task_id = ?",
                vec![
                    report.status.clone().into(),
                    (report.total_tables as i64).into(),
                    (report.matched_tables as i64).into(),
                    (report.diff_tables as i64).into(),
                    details_str.into(),
                    now.into(),
                    jid.into(),
                    report.task_id.into(),
                ],
            )
            .await?;
        if updated != 1 {
            return Err(ApiError::not_found("Reconcile job not found for task"));
        }
    } else {
        state
            .db
            .execute(
                "INSERT INTO sync_reconcile_jobs (task_id, run_id, trigger_type, mode, status, total_tables, matched_tables, diff_tables, details_json, started_at, finished_at) \
                 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                vec![
                    report.task_id.into(),
                    report.run_id.filter(|&r| r > 0).into(),
                    report.trigger_type.into(),
                    report.mode.into(),
                    report.status.clone().into(),
                    (report.total_tables as i64).into(),
                    (report.matched_tables as i64).into(),
                    (report.diff_tables as i64).into(),
                    details_str.into(),
                    now.clone().into(),
                    now.into(),
                ],
            )
            .await?;
    }

    if report.diff_tables > 0 {
        if let Ok(Some(t)) = state
            .db
            .fetch_optional(
                "SELECT project_id, name, sync_mode FROM sync_tasks WHERE id = ?",
                vec![report.task_id.into()],
            )
            .await
        {
            let _ = emit_alert(
                &state.db,
                &state.crypto,
                AlertEmitInput {
                    project_id: t.get_opt_i64("project_id").ok().flatten(),
                    task_id: Some(report.task_id),
                    node_id: Some(node.id),
                    scope: t.get_str("sync_mode").unwrap_or_else(|_| "realtime".into()),
                    event_type: "reconcile_diff".into(),
                    severity: "warning".into(),
                    title: format!("数据对账发现差异: {}", t.get_str("name").unwrap_or_default()),
                    message: format!(
                        "共对账 {} 张表，一致 {} 张，存在差异 {} 张。",
                        report.total_tables, report.matched_tables, report.diff_tables
                    ),
                    payload: json!({ "diff_tables": report.diff_tables }),
                    cooldown_secs: 60,
                },
            )
            .await;
        }
    }

    Ok(Json(json!({ "ok": true })))
}

async fn agent_report_logs(
    State(state): State<AppState>,
    req: Request,
) -> ApiResult<Json<Value>> {
    let (node, body) = verify_agent_request(&state, req).await?;
    let batch: LogBatchRequest = parse_json_body(&body)?;
    if batch.entries.len() > MAX_AGENT_LOG_BATCH_ENTRIES {
        return Err(ApiError::bad_request(format!(
            "单批日志上报条数不能超过 {} 条",
            MAX_AGENT_LOG_BATCH_ENTRIES
        )));
    }
    verify_node_owns_task_or_run(
        &state.db,
        node.id,
        batch.task_id,
        (batch.run_id > 0).then_some(batch.run_id),
        true,
    )
    .await?;
    if batch.run_id <= 0 {
        return Ok(Json(json!({ "ok": true, "skipped": batch.entries.len() })));
    }
    if batch.entries.is_empty() {
        return Ok(Json(json!({ "ok": true })));
    }
    const LOG_INSERT_CHUNK_SIZE: usize = 100;
    let mut statements: Vec<(String, Vec<crate::db::DbParam>)> =
        Vec::with_capacity(batch.entries.len().div_ceil(LOG_INSERT_CHUNK_SIZE));
    for chunk in batch.entries.chunks(LOG_INSERT_CHUNK_SIZE) {
        let mut placeholders = Vec::with_capacity(chunk.len());
        let mut params: Vec<crate::db::DbParam> = Vec::with_capacity(chunk.len() * 6);
        for entry in chunk {
            let fields_str = if entry.fields.is_empty() {
                None
            } else {
                serde_json::to_string(&entry.fields).ok()
            };
            let ts = entry
                .timestamp
                .to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
            placeholders.push("(?, ?, ?, ?, ?, ?)");
            params.push(batch.task_id.into());
            params.push(batch.run_id.into());
            params.push(entry.level.clone().into());
            params.push(entry.message.clone().into());
            params.push(fields_str.into());
            params.push(ts.into());
        }
        let sql = format!(
            "INSERT INTO sync_run_logs (task_id, run_id, level, message, fields_json, logged_at) VALUES {}",
            placeholders.join(", ")
        );
        statements.push((sql, params));
    }
    let _ = state.db.execute_batch_in_tx(statements).await;
    Ok(Json(json!({ "ok": true })))
}
