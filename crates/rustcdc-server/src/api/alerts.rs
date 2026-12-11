use crate::api::middleware::{extract_client_ip, require_project_perm};
use crate::crypto::{mask_json_secrets, merge_masked_json_secrets, REDACTED_MASK};
use crate::db::{iso_after_secs, now_iso};
use crate::domain::rbac::AuthUser;
use crate::error::{ApiError, ApiResult};
use crate::services::alerting::send_channel_notification;
use crate::services::audit::record_audit;
use crate::services::http_guard::validate_url_syntax_and_literal_host;
use crate::AppState;
use axum::{
    extract::{Path, Query, State},
    http::HeaderMap,
    routing::{get, post, put},
    Json, Router,
};
use serde::Deserialize;
use serde_json::{json, Value};

pub fn router() -> Router<AppState> {
    Router::new()
        .route(
            "/projects/{pid}/alert-channels",
            get(list_channels).post(create_channel),
        )
        .route(
            "/projects/{pid}/alert-channels/{id}",
            put(update_channel).delete(delete_channel),
        )
        .route(
            "/projects/{pid}/alert-channels/{id}/test",
            post(test_channel),
        )
        .route(
            "/projects/{pid}/alert-rules",
            get(list_rules).post(create_rule),
        )
        .route(
            "/projects/{pid}/alert-rules/{id}",
            put(update_rule).delete(delete_rule),
        )
        .route("/projects/{pid}/alert-incidents", get(list_incidents))
        .route(
            "/projects/{pid}/alert-incidents/{id}/silence",
            post(silence_incident),
        )
        .route(
            "/projects/{pid}/alert-incidents/{id}/resolve",
            post(resolve_incident),
        )
}

async fn list_channels(
    State(state): State<AppState>,
    user: AuthUser,
    Path(pid): Path<i64>,
) -> ApiResult<Json<Value>> {
    require_project_perm(&state.db, &user, pid, "alert:read").await?;
    let rows = state
        .db
        .fetch_all(
            "SELECT * FROM alert_channels WHERE project_id = ? OR project_id IS NULL ORDER BY id DESC",
            vec![pid.into()],
        )
        .await?;
    let items: Vec<Value> = rows
        .into_iter()
        .map(|r| {
            let raw = r.get_str("config_encrypted").unwrap_or_else(|_| "{}".into());
            let plain = if raw.starts_with("v1:") {
                state
                    .crypto
                    .decrypt_secret(&raw)
                    .unwrap_or_else(|_| "{}".into())
            } else {
                raw
            };
            let cfg: Value = serde_json::from_str(&plain).unwrap_or(json!({}));
            let ch_type = r.get_str("channel_type").unwrap_or_default();
            json!({
                "id": r.get_i64("id").unwrap_or(0),
                "project_id": r.get_opt_i64("project_id").ok().flatten(),
                "name": r.get_str("name").unwrap_or_default(),
                "channel_type": ch_type,
                "config": mask_alert_channel_config(&ch_type, &cfg),
                "enabled": r.get_bool("enabled").unwrap_or(true),
                "created_at": r.get_str("created_at").unwrap_or_default(),
            })
        })
        .collect();
    Ok(Json(json!({ "items": items })))
}

fn mask_alert_channel_config(channel_type: &str, cfg: &Value) -> Value {
    let mut masked = mask_json_secrets(cfg);
    if !channel_type.eq_ignore_ascii_case("email") {
        if let Some(obj) = masked.as_object_mut() {
            if let Some(url_val) = obj.get_mut("url") {
                if url_val.as_str().is_some_and(|s| !s.trim().is_empty()) {
                    *url_val = Value::String(REDACTED_MASK.to_string());
                }
            }
        }
    }
    masked
}

#[derive(Deserialize)]
struct ChannelUpsertIn {
    name: String,
    channel_type: String, // feishu | dingtalk | wecom | slack | webhook | email
    config: Value,
    enabled: Option<bool>,
}

fn validate_channel_config_urls(channel_type: &str, cfg: &Value) -> ApiResult<()> {
    if channel_type.eq_ignore_ascii_case("email") {
        return Ok(());
    }
    if let Some(raw_url) = cfg
        .get("webhook_url")
        .or_else(|| cfg.get("url"))
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty() && *s != REDACTED_MASK)
    {
        validate_url_syntax_and_literal_host(raw_url)
            .map_err(|e| ApiError::bad_request(format!("告警 Webhook URL 非法: {}", e)))?;
    }
    Ok(())
}

async fn validate_rule_channel_ids(
    db: &crate::db::MetaDb,
    pid: i64,
    channel_ids: &[i64],
) -> ApiResult<()> {
    for &cid in channel_ids {
        let ok = db
            .fetch_optional(
                "SELECT id FROM alert_channels WHERE id = ? AND (project_id = ? OR project_id IS NULL)",
                vec![cid.into(), pid.into()],
            )
            .await?
            .is_some();
        if !ok {
            return Err(ApiError::bad_request(format!(
                "告警渠道 #{} 不存在或不属于当前项目",
                cid
            )));
        }
    }
    Ok(())
}

async fn create_channel(
    State(state): State<AppState>,
    user: AuthUser,
    Path(pid): Path<i64>,
    headers: HeaderMap,
    Json(body): Json<ChannelUpsertIn>,
) -> ApiResult<Json<Value>> {
    require_project_perm(&state.db, &user, pid, "alert:write").await?;
    let ch_type = body.channel_type.trim().to_ascii_lowercase();
    if !matches!(
        ch_type.as_str(),
        "feishu" | "dingtalk" | "wecom" | "slack" | "webhook" | "email"
    ) {
        return Err(ApiError::bad_request(format!(
            "不支持的告警渠道类型: {}",
            ch_type
        )));
    }
    validate_channel_config_urls(&ch_type, &body.config)?;
    let cfg_enc = state
        .crypto
        .encrypt_secret(&serde_json::to_string(&body.config)?)?;
    let now = now_iso();
    let id = state
        .db
        .insert_returning_id(
            "INSERT INTO alert_channels (project_id, name, channel_type, config_encrypted, enabled, created_by, created_at, updated_at) \
             VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            vec![
                Some(pid).into(),
                body.name.trim().into(),
                ch_type.clone().into(),
                cfg_enc.into(),
                body.enabled.unwrap_or(true).into(),
                Some(user.id).into(),
                now.clone().into(),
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
        "alert.channel.create",
        "alert_channel",
        Some(id),
        json!({ "name": body.name.trim(), "type": ch_type }),
    )
    .await;
    Ok(Json(json!({ "id": id, "ok": true })))
}

async fn update_channel(
    State(state): State<AppState>,
    user: AuthUser,
    Path((pid, id)): Path<(i64, i64)>,
    Json(body): Json<ChannelUpsertIn>,
) -> ApiResult<Json<Value>> {
    require_project_perm(&state.db, &user, pid, "alert:write").await?;
    let can_modify_global = user.has_system_perm("alert:write");
    let existing = if can_modify_global {
        state
            .db
            .fetch_optional(
                "SELECT * FROM alert_channels WHERE id = ? AND (project_id = ? OR project_id IS NULL)",
                vec![id.into(), pid.into()],
            )
            .await?
    } else {
        state
            .db
            .fetch_optional(
                "SELECT * FROM alert_channels WHERE id = ? AND project_id = ?",
                vec![id.into(), pid.into()],
            )
            .await?
    }
    .ok_or_else(|| ApiError::not_found("告警渠道不存在或无权修改全局渠道"))?;
    let ch_type = body.channel_type.trim().to_ascii_lowercase();
    if !matches!(
        ch_type.as_str(),
        "feishu" | "dingtalk" | "wecom" | "slack" | "webhook" | "email"
    ) {
        return Err(ApiError::bad_request(format!(
            "不支持的告警渠道类型: {}",
            ch_type
        )));
    }
    let prev_raw = existing.get_str("config_encrypted")?;
    let prev_plain = if prev_raw.starts_with("v1:") {
        state
            .crypto
            .decrypt_secret(&prev_raw)
            .unwrap_or_else(|_| "{}".into())
    } else {
        prev_raw
    };
    let prev_val: Value = serde_json::from_str(&prev_plain).unwrap_or(json!({}));
    let merged = merge_masked_json_secrets(&body.config, &prev_val);
    validate_channel_config_urls(&ch_type, &merged)?;
    let enc = state.crypto.encrypt_secret(&serde_json::to_string(&merged)?)?;

    let update_sql = if can_modify_global {
        "UPDATE alert_channels SET name = ?, channel_type = ?, config_encrypted = ?, enabled = ?, updated_at = ? WHERE id = ? AND (project_id = ? OR project_id IS NULL)"
    } else {
        "UPDATE alert_channels SET name = ?, channel_type = ?, config_encrypted = ?, enabled = ?, updated_at = ? WHERE id = ? AND project_id = ?"
    };
    state
        .db
        .execute(
            update_sql,
            vec![
                body.name.trim().into(),
                ch_type.into(),
                enc.into(),
                body.enabled.unwrap_or(true).into(),
                now_iso().into(),
                id.into(),
                pid.into(),
            ],
        )
        .await?;
    Ok(Json(json!({ "ok": true })))
}

async fn delete_channel(
    State(state): State<AppState>,
    user: AuthUser,
    Path((pid, id)): Path<(i64, i64)>,
) -> ApiResult<Json<Value>> {
    require_project_perm(&state.db, &user, pid, "alert:write").await?;
    let sql = if user.has_system_perm("alert:write") {
        "DELETE FROM alert_channels WHERE id = ? AND (project_id = ? OR project_id IS NULL)"
    } else {
        "DELETE FROM alert_channels WHERE id = ? AND project_id = ?"
    };
    let deleted = state.db.execute(sql, vec![id.into(), pid.into()]).await?;
    if deleted == 0 {
        return Err(ApiError::not_found("告警渠道不存在或无权删除全局渠道"));
    }
    Ok(Json(json!({ "ok": true })))
}

async fn test_channel(
    State(state): State<AppState>,
    user: AuthUser,
    Path((pid, id)): Path<(i64, i64)>,
) -> ApiResult<Json<Value>> {
    require_project_perm(&state.db, &user, pid, "alert:write").await?;
    let row = state
        .db
        .fetch_optional(
            "SELECT * FROM alert_channels WHERE id = ? AND (project_id = ? OR project_id IS NULL)",
            vec![id.into(), pid.into()],
        )
        .await?
        .ok_or_else(|| ApiError::not_found("告警渠道不存在"))?;
    let ch_type = row.get_str("channel_type")?;
    let enc = row.get_str("config_encrypted")?;
    let plain = if enc.starts_with("v1:") {
        state.crypto.decrypt_secret(&enc)?
    } else {
        enc
    };
    let cfg: Value = serde_json::from_str(&plain).unwrap_or(json!({}));
    match send_channel_notification(
        &ch_type,
        &cfg,
        "info",
        "RustCDC 告警渠道连通性测试",
        &format!(
            "这是一条由 {} 发起的 RustCDC 测试通知，渠道名称：{}。",
            user.username,
            row.get_str("name")?
        ),
        false,
    )
    .await
    {
        Ok(()) => Ok(Json(json!({ "ok": true, "message": "测试通知发送成功" }))),
        Err(e) => Ok(Json(json!({ "ok": false, "message": e.to_string() }))),
    }
}

async fn list_rules(
    State(state): State<AppState>,
    user: AuthUser,
    Path(pid): Path<i64>,
) -> ApiResult<Json<Value>> {
    require_project_perm(&state.db, &user, pid, "alert:read").await?;
    let rows = state
        .db
        .fetch_all(
            "SELECT * FROM alert_rules WHERE project_id = ? OR project_id IS NULL ORDER BY is_default DESC, id DESC",
            vec![pid.into()],
        )
        .await?;
    let items: Vec<Value> = rows
        .into_iter()
        .map(|r| {
            json!({
                "id": r.get_i64("id").unwrap_or(0),
                "project_id": r.get_opt_i64("project_id").ok().flatten(),
                "name": r.get_str("name").unwrap_or_default(),
                "scope": r.get_str("scope").unwrap_or_default(),
                "enabled": r.get_bool("enabled").unwrap_or(true),
                "metrics_config": r.get_json("metrics_config_json"),
                "channel_ids": r.get_json("channel_ids_json"),
                "cooldown_secs": r.get_i64("cooldown_secs").unwrap_or(300),
                "notify_on_recovery": r.get_bool("notify_on_recovery").unwrap_or(true),
                "is_default": r.get_bool("is_default").unwrap_or(false),
                "created_at": r.get_str("created_at").unwrap_or_default(),
            })
        })
        .collect();
    Ok(Json(json!({ "items": items })))
}

#[derive(Deserialize)]
struct RuleUpsertIn {
    name: String,
    scope: Option<String>,
    enabled: Option<bool>,
    metrics_config: Value,
    channel_ids: Vec<i64>,
    cooldown_secs: Option<i64>,
    notify_on_recovery: Option<bool>,
}

async fn create_rule(
    State(state): State<AppState>,
    user: AuthUser,
    Path(pid): Path<i64>,
    Json(body): Json<RuleUpsertIn>,
) -> ApiResult<Json<Value>> {
    require_project_perm(&state.db, &user, pid, "alert:write").await?;
    validate_rule_channel_ids(&state.db, pid, &body.channel_ids).await?;
    let now = now_iso();
    let id = state
        .db
        .insert_returning_id(
            "INSERT INTO alert_rules (project_id, name, scope, enabled, metrics_config_json, channel_ids_json, cooldown_secs, notify_on_recovery, is_default, created_by, created_at, updated_at) \
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?, ?)",
            vec![
                Some(pid).into(),
                body.name.trim().into(),
                body.scope.unwrap_or_else(|| "realtime".into()).into(),
                body.enabled.unwrap_or(true).into(),
                serde_json::to_string(&body.metrics_config)?.into(),
                serde_json::to_string(&body.channel_ids)?.into(),
                body.cooldown_secs.unwrap_or(300).max(0).into(),
                body.notify_on_recovery.unwrap_or(true).into(),
                Some(user.id).into(),
                now.clone().into(),
                now.into(),
            ],
        )
        .await?;
    Ok(Json(json!({ "id": id, "ok": true })))
}

async fn update_rule(
    State(state): State<AppState>,
    user: AuthUser,
    Path((pid, id)): Path<(i64, i64)>,
    Json(body): Json<RuleUpsertIn>,
) -> ApiResult<Json<Value>> {
    require_project_perm(&state.db, &user, pid, "alert:write").await?;
    validate_rule_channel_ids(&state.db, pid, &body.channel_ids).await?;
    let sql = if user.has_system_perm("alert:write") {
        "UPDATE alert_rules SET name = ?, scope = ?, enabled = ?, metrics_config_json = ?, channel_ids_json = ?, cooldown_secs = ?, notify_on_recovery = ?, updated_at = ? \
         WHERE id = ? AND (project_id = ? OR project_id IS NULL)"
    } else {
        "UPDATE alert_rules SET name = ?, scope = ?, enabled = ?, metrics_config_json = ?, channel_ids_json = ?, cooldown_secs = ?, notify_on_recovery = ?, updated_at = ? \
         WHERE id = ? AND project_id = ?"
    };
    let updated = state
        .db
        .execute(
            sql,
            vec![
                body.name.trim().into(),
                body.scope.unwrap_or_else(|| "realtime".into()).into(),
                body.enabled.unwrap_or(true).into(),
                serde_json::to_string(&body.metrics_config)?.into(),
                serde_json::to_string(&body.channel_ids)?.into(),
                body.cooldown_secs.unwrap_or(300).max(0).into(),
                body.notify_on_recovery.unwrap_or(true).into(),
                now_iso().into(),
                id.into(),
                pid.into(),
            ],
        )
        .await?;
    if updated == 0 {
        return Err(ApiError::not_found("告警规则不存在或无权修改全局规则"));
    }
    Ok(Json(json!({ "ok": true })))
}

async fn delete_rule(
    State(state): State<AppState>,
    user: AuthUser,
    Path((pid, id)): Path<(i64, i64)>,
) -> ApiResult<Json<Value>> {
    require_project_perm(&state.db, &user, pid, "alert:write").await?;
    let sql = if user.has_system_perm("alert:write") {
        "DELETE FROM alert_rules WHERE id = ? AND is_default = 0 AND (project_id = ? OR project_id IS NULL)"
    } else {
        "DELETE FROM alert_rules WHERE id = ? AND is_default = 0 AND project_id = ?"
    };
    let deleted = state.db.execute(sql, vec![id.into(), pid.into()]).await?;
    if deleted == 0 {
        return Err(ApiError::not_found("告警规则不存在、为默认规则或无权删除全局规则"));
    }
    Ok(Json(json!({ "ok": true })))
}

#[derive(Deserialize)]
struct IncidentQuery {
    status: Option<String>,
    limit: Option<i64>,
}

async fn list_incidents(
    State(state): State<AppState>,
    user: AuthUser,
    Path(pid): Path<i64>,
    Query(q): Query<IncidentQuery>,
) -> ApiResult<Json<Value>> {
    require_project_perm(&state.db, &user, pid, "alert:read").await?;
    let lim = q.limit.unwrap_or(100).clamp(1, 500);
    let status_filter = q
        .status
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let rows = match status_filter {
        Some(st) => {
            state
                .db
                .fetch_all(
                    "SELECT * FROM alert_incidents WHERE (project_id = ? OR project_id IS NULL) AND status = ? ORDER BY id DESC LIMIT ?",
                    vec![pid.into(), st.into(), lim.into()],
                )
                .await?
        }
        None => {
            state
                .db
                .fetch_all(
                    "SELECT * FROM alert_incidents WHERE project_id = ? OR project_id IS NULL ORDER BY id DESC LIMIT ?",
                    vec![pid.into(), lim.into()],
                )
                .await?
        }
    };
    let items: Vec<Value> = rows
        .into_iter()
        .map(|r| {
            json!({
                "id": r.get_i64("id").unwrap_or(0),
                "rule_id": r.get_opt_i64("rule_id").ok().flatten(),
                "group_key": r.get_str("group_key").unwrap_or_default(),
                "task_id": r.get_opt_i64("task_id").ok().flatten(),
                "node_id": r.get_opt_i64("node_id").ok().flatten(),
                "event_type": r.get_str("event_type").unwrap_or_default(),
                "severity": r.get_str("severity").unwrap_or_default(),
                "status": r.get_str("status").unwrap_or_default(),
                "title": r.get_str("title").unwrap_or_default(),
                "message": r.get_str("message").unwrap_or_default(),
                "payload": r.get_json("payload_json"),
                "fired_at": r.get_str("fired_at").unwrap_or_default(),
                "resolved_at": r.get_opt_str("resolved_at").ok().flatten(),
                "silenced_until": r.get_opt_str("silenced_until").ok().flatten(),
            })
        })
        .collect();
    Ok(Json(json!({ "items": items })))
}

#[derive(Deserialize)]
struct SilenceIn {
    minutes: i64,
}

async fn silence_incident(
    State(state): State<AppState>,
    user: AuthUser,
    Path((pid, id)): Path<(i64, i64)>,
    Json(body): Json<SilenceIn>,
) -> ApiResult<Json<Value>> {
    require_project_perm(&state.db, &user, pid, "alert:write").await?;
    let until = iso_after_secs(body.minutes.clamp(5, 10_080) * 60);
    let sql = if user.has_system_perm("alert:write") {
        "UPDATE alert_incidents SET status = 'silenced', silenced_until = ? WHERE id = ? AND (project_id = ? OR project_id IS NULL)"
    } else {
        "UPDATE alert_incidents SET status = 'silenced', silenced_until = ? WHERE id = ? AND project_id = ?"
    };
    let updated = state
        .db
        .execute(sql, vec![until.clone().into(), id.into(), pid.into()])
        .await?;
    if updated == 0 {
        return Err(ApiError::not_found("告警事件不存在或无权操作全局告警事件"));
    }
    Ok(Json(json!({ "ok": true, "silenced_until": until })))
}

async fn resolve_incident(
    State(state): State<AppState>,
    user: AuthUser,
    Path((pid, id)): Path<(i64, i64)>,
) -> ApiResult<Json<Value>> {
    require_project_perm(&state.db, &user, pid, "alert:write").await?;
    let sql = if user.has_system_perm("alert:write") {
        "UPDATE alert_incidents SET status = 'resolved', resolved_at = ? WHERE id = ? AND (project_id = ? OR project_id IS NULL)"
    } else {
        "UPDATE alert_incidents SET status = 'resolved', resolved_at = ? WHERE id = ? AND project_id = ?"
    };
    let updated = state
        .db
        .execute(sql, vec![now_iso().into(), id.into(), pid.into()])
        .await?;
    if updated == 0 {
        return Err(ApiError::not_found("告警事件不存在或无权操作全局告警事件"));
    }
    Ok(Json(json!({ "ok": true })))
}
