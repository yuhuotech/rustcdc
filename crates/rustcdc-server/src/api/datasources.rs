use crate::api::middleware::{extract_client_ip, require_project_perm, require_resource_perm};
use crate::crypto::{mask_json_secrets, merge_masked_json_secrets, REDACTED_MASK};
use crate::db::{now_iso, DbRow};
use crate::domain::engines::parse_engine_type;
use crate::domain::rbac::AuthUser;
use crate::error::{ApiError, ApiResult};
use crate::services::audit::record_audit;
use crate::services::catalog::{
    execute_batch_create_tables, introspect_schema, list_namespaces_filtered, list_resources,
    load_data_source_spec, ping_data_source, preflight_check_data_source,
    preview_source_scope_rules, preview_table_mappings,
};
use crate::AppState;
use axum::{
    extract::{Path, Query, State},
    http::HeaderMap,
    routing::{get, post},
    Json, Router,
};
use rustcdc_protocol::{DataSourceRole, DatabaseTableRule, RealtimeTargetConfig, SelectedTableRef};
use serde::Deserialize;
use serde_json::{json, Value};

pub fn router() -> Router<AppState> {
    Router::new()
        .route(
            "/projects/{pid}/data-sources",
            get(list_data_sources).post(create_data_source),
        )
        .route(
            "/projects/{pid}/data-sources/export",
            get(export_data_sources),
        )
        .route(
            "/projects/{pid}/data-sources/import",
            post(import_data_sources),
        )
        .route(
            "/projects/{pid}/data-sources/{id}",
            get(get_data_source)
                .put(update_data_source)
                .delete(delete_data_source),
        )
        .route(
            "/projects/{pid}/data-sources/{id}/clone",
            post(clone_data_source),
        )
        .route(
            "/projects/{pid}/data-sources/{id}/test",
            post(test_data_source),
        )
        .route(
            "/projects/{pid}/data-sources/{id}/preflight",
            post(preflight_data_source),
        )
        .route(
            "/projects/{pid}/data-sources/{id}/namespaces",
            get(get_namespaces),
        )
        .route(
            "/projects/{pid}/data-sources/{id}/resources",
            get(get_resources),
        )
        .route(
            "/projects/{pid}/data-sources/{id}/schema",
            get(get_resource_schema),
        )
        .route("/projects/{pid}/preview-mapping", post(preview_mapping))
        .route(
            "/projects/{pid}/preview-source-rules",
            post(preview_source_rules),
        )
        .route(
            "/projects/{pid}/batch-create-tables",
            post(batch_create_tables),
        )
}

fn serialize_data_source(state: &AppState, r: &DbRow) -> Value {
    let extra_raw = r.get_str("extra_config_encrypted").unwrap_or_else(|_| "{}".into());
    let extra_plain = if extra_raw.starts_with("v1:") {
        state
            .crypto
            .decrypt_secret(&extra_raw)
            .unwrap_or_else(|_| "{}".into())
    } else {
        extra_raw
    };
    let extra_val: Value = serde_json::from_str(&extra_plain).unwrap_or(json!({}));
    let has_pw = !r.get_str("password_encrypted").unwrap_or_default().is_empty();

    json!({
        "id": r.get_i64("id").unwrap_or(0),
        "project_id": r.get_i64("project_id").unwrap_or(0),
        "name": r.get_str("name").unwrap_or_default(),
        "engine_type": r.get_str("engine_type").unwrap_or_default(),
        "env_tag": r.get_str("env_tag").unwrap_or_else(|_| "prod".into()),
        "allowed_role": r
            .get_opt_str("allowed_role")
            .ok()
            .flatten()
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "both".into()),
        "protocol": r.get_opt_str("protocol").ok().flatten(),
        "host": r.get_str("host").unwrap_or_default(),
        "port": r.get_i64("port").unwrap_or(0),
        "http_port": r.get_opt_i64("http_port").ok().flatten(),
        "database_name": r.get_str("database_name").unwrap_or_default(),
        "username": r.get_str("username").unwrap_or_default(),
        "password": if has_pw { REDACTED_MASK } else { "" },
        "verify_ssl": r.get_bool("verify_ssl").unwrap_or(false),
        "extra_config": mask_json_secrets(&extra_val),
        "description": r.get_opt_str("description").ok().flatten(),
        "status": r.get_str("status").unwrap_or_else(|_| "active".into()),
        "connection_status": r.get_str("connection_status").unwrap_or_else(|_| "untested".into()),
        "last_test_message": r.get_opt_str("last_test_message").ok().flatten(),
        "last_tested_at": r.get_opt_str("last_tested_at").ok().flatten(),
        "created_at": r.get_str("created_at").unwrap_or_default(),
        "updated_at": r.get_str("updated_at").unwrap_or_default(),
    })
}

#[derive(Deserialize)]
struct ListDsQuery {
    engine_type: Option<String>,
    keyword: Option<String>,
    allowed_role: Option<String>,
}

async fn list_data_sources(
    State(state): State<AppState>,
    user: AuthUser,
    Path(pid): Path<i64>,
    Query(q): Query<ListDsQuery>,
) -> ApiResult<Json<Value>> {
    require_project_perm(&state.db, &user, pid, "datasource:read").await?;
    let rows = state
        .db
        .fetch_all(
            "SELECT * FROM data_sources WHERE project_id = ? ORDER BY id DESC",
            vec![pid.into()],
        )
        .await?;
    let kw = q.keyword.as_deref().map(|s| s.trim().to_ascii_lowercase());
    let eng = q.engine_type.as_deref().map(|s| s.trim().to_ascii_lowercase());
    let role_filter = q
        .allowed_role
        .as_deref()
        .map(|s| s.trim().to_ascii_lowercase());
    let items: Vec<Value> = rows
        .iter()
        .filter(|r| {
            if let Some(ref e) = eng {
                if !e.is_empty() && r.get_str("engine_type").unwrap_or_default().to_ascii_lowercase() != *e {
                    return false;
                }
            }
            if let Some(ref rf) = role_filter {
                if !rf.is_empty() {
                    let cur = r
                        .get_opt_str("allowed_role")
                        .ok()
                        .flatten()
                        .unwrap_or_else(|| "both".into())
                        .to_ascii_lowercase();
                    if cur != *rf {
                        return false;
                    }
                }
            }
            if let Some(ref k) = kw {
                if !k.is_empty() {
                    let hay = format!(
                        "{} {} {}",
                        r.get_str("name").unwrap_or_default(),
                        r.get_str("host").unwrap_or_default(),
                        r.get_str("database_name").unwrap_or_default()
                    )
                    .to_ascii_lowercase();
                    if !hay.contains(k) {
                        return false;
                    }
                }
            }
            true
        })
        .map(|r| serialize_data_source(&state, r))
        .collect();
    Ok(Json(json!({ "items": items })))
}

async fn get_data_source(
    State(state): State<AppState>,
    user: AuthUser,
    Path((pid, id)): Path<(i64, i64)>,
) -> ApiResult<Json<Value>> {
    require_resource_perm(&state.db, &user, pid, "datasource", id, "read", "datasource:read").await?;
    let row = state
        .db
        .fetch_optional(
            "SELECT * FROM data_sources WHERE id = ? AND project_id = ?",
            vec![id.into(), pid.into()],
        )
        .await?
        .ok_or_else(|| ApiError::not_found("数据源不存在"))?;
    Ok(Json(serialize_data_source(&state, &row)))
}

#[derive(Deserialize)]
struct DataSourceUpsertIn {
    name: String,
    engine_type: String,
    env_tag: Option<String>,
    allowed_role: Option<String>,
    protocol: Option<String>,
    host: String,
    port: i64,
    http_port: Option<i64>,
    database_name: Option<String>,
    username: Option<String>,
    password: Option<String>,
    verify_ssl: Option<bool>,
    extra_config: Option<Value>,
    description: Option<String>,
}

fn parse_allowed_role(raw: Option<&str>) -> ApiResult<DataSourceRole> {
    match raw.map(str::trim).filter(|s| !s.is_empty()) {
        None => Ok(DataSourceRole::Both),
        Some(v) => match v.to_ascii_lowercase().as_str() {
            "both" => Ok(DataSourceRole::Both),
            "source_only" => Ok(DataSourceRole::SourceOnly),
            "target_only" => Ok(DataSourceRole::TargetOnly),
            _ => Err(ApiError::bad_request(format!(
                "无效的 allowed_role: {}（仅支持 both / source_only / target_only）",
                v
            ))),
        },
    }
}

async fn create_data_source(
    State(state): State<AppState>,
    user: AuthUser,
    Path(pid): Path<i64>,
    headers: HeaderMap,
    Json(body): Json<DataSourceUpsertIn>,
) -> ApiResult<Json<Value>> {
    require_project_perm(&state.db, &user, pid, "datasource:write").await?;
    let eng = parse_engine_type(&body.engine_type)
        .ok_or_else(|| ApiError::bad_request(format!("不支持的数据源类型: {}", body.engine_type)))?;
    let name = body.name.trim();
    if name.is_empty() {
        return Err(ApiError::bad_request("数据源名称不能为空"));
    }
    let allowed_role = parse_allowed_role(body.allowed_role.as_deref())?;
    let pw_enc = state
        .crypto
        .encrypt_secret(body.password.as_deref().unwrap_or(""))?;
    let extra_str = serde_json::to_string(&body.extra_config.unwrap_or(json!({})))?;
    let extra_enc = state.crypto.encrypt_secret(&extra_str)?;
    let now = now_iso();

    let id = state
        .db
        .insert_returning_id(
            "INSERT INTO data_sources \
             (project_id, name, engine_type, env_tag, allowed_role, protocol, host, port, http_port, database_name, username, password_encrypted, verify_ssl, extra_config_encrypted, description, status, connection_status, created_by, created_at, updated_at) \
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'active', 'untested', ?, ?, ?)",
            vec![
                pid.into(),
                name.into(),
                eng.as_str().into(),
                body.env_tag.unwrap_or_else(|| "prod".into()).into(),
                allowed_role.as_str().into(),
                body.protocol.into(),
                body.host.trim().into(),
                body.port.into(),
                body.http_port.into(),
                body.database_name.unwrap_or_default().into(),
                body.username.unwrap_or_default().into(),
                pw_enc.into(),
                body.verify_ssl.unwrap_or(false).into(),
                extra_enc.into(),
                body.description.into(),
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
        "datasource.create",
        "datasource",
        Some(id),
        json!({ "name": name, "engine_type": eng.as_str() }),
    )
    .await;

    let row = state
        .db
        .fetch_optional("SELECT * FROM data_sources WHERE id = ?", vec![id.into()])
        .await?
        .ok_or_else(|| ApiError::internal("failed to reload datasource"))?;
    Ok(Json(serialize_data_source(&state, &row)))
}

async fn update_data_source(
    State(state): State<AppState>,
    user: AuthUser,
    Path((pid, id)): Path<(i64, i64)>,
    headers: HeaderMap,
    Json(body): Json<DataSourceUpsertIn>,
) -> ApiResult<Json<Value>> {
    require_resource_perm(&state.db, &user, pid, "datasource", id, "write", "datasource:write").await?;
    let existing = state
        .db
        .fetch_optional(
            "SELECT * FROM data_sources WHERE id = ? AND project_id = ?",
            vec![id.into(), pid.into()],
        )
        .await?
        .ok_or_else(|| ApiError::not_found("数据源不存在"))?;
    let eng = parse_engine_type(&body.engine_type)
        .ok_or_else(|| ApiError::bad_request(format!("不支持的数据源类型: {}", body.engine_type)))?;

    // Preserve existing password if omitted or masked placeholder
    let pw_enc = match body.password.as_deref() {
        None | Some(REDACTED_MASK) => existing.get_str("password_encrypted")?,
        Some(new_pw) => state.crypto.encrypt_secret(new_pw)?,
    };

    // Merge masked extra_config fields with existing decrypted values
    let prev_extra_enc = existing.get_str("extra_config_encrypted")?;
    let prev_extra_plain = if prev_extra_enc.starts_with("v1:") {
        state
            .crypto
            .decrypt_secret(&prev_extra_enc)
            .unwrap_or_else(|_| "{}".into())
    } else {
        prev_extra_enc
    };
    let prev_extra_val: Value = serde_json::from_str(&prev_extra_plain).unwrap_or(json!({}));
    let merged_extra = match body.extra_config {
        Some(inc) => merge_masked_json_secrets(&inc, &prev_extra_val),
        None => prev_extra_val,
    };
    let extra_enc = state
        .crypto
        .encrypt_secret(&serde_json::to_string(&merged_extra)?)?;

    let allowed_role = match body.allowed_role.as_deref() {
        Some(v) => parse_allowed_role(Some(v))?,
        None => parse_allowed_role(existing.get_opt_str("allowed_role").ok().flatten().as_deref())?,
    };
    state
        .db
        .execute(
            "UPDATE data_sources SET name = ?, engine_type = ?, env_tag = ?, allowed_role = ?, protocol = ?, host = ?, port = ?, http_port = ?, database_name = ?, username = ?, password_encrypted = ?, verify_ssl = ?, extra_config_encrypted = ?, description = ?, updated_at = ? \
             WHERE id = ? AND project_id = ?",
            vec![
                body.name.trim().into(),
                eng.as_str().into(),
                body.env_tag.unwrap_or_else(|| "prod".into()).into(),
                allowed_role.as_str().into(),
                body.protocol.into(),
                body.host.trim().into(),
                body.port.into(),
                body.http_port.into(),
                body.database_name.unwrap_or_default().into(),
                body.username.unwrap_or_default().into(),
                pw_enc.into(),
                body.verify_ssl.unwrap_or(false).into(),
                extra_enc.into(),
                body.description.into(),
                now_iso().into(),
                id.into(),
                pid.into(),
            ],
        )
        .await?;

    record_audit(
        &state.db,
        Some(pid),
        Some(user.id),
        Some(&user.username),
        extract_client_ip(&headers).as_deref(),
        "datasource.update",
        "datasource",
        Some(id),
        json!({ "name": body.name.trim() }),
    )
    .await;

    let row = state
        .db
        .fetch_optional("SELECT * FROM data_sources WHERE id = ?", vec![id.into()])
        .await?
        .ok_or_else(|| ApiError::internal("failed to reload datasource"))?;
    Ok(Json(serialize_data_source(&state, &row)))
}

#[derive(Deserialize, Default)]
struct CloneDataSourceIn {
    name: Option<String>,
}

async fn clone_data_source(
    State(state): State<AppState>,
    user: AuthUser,
    Path((pid, id)): Path<(i64, i64)>,
    headers: HeaderMap,
    body: Option<Json<CloneDataSourceIn>>,
) -> ApiResult<Json<Value>> {
    require_resource_perm(&state.db, &user, pid, "datasource", id, "read", "datasource:read")
        .await?;
    require_project_perm(&state.db, &user, pid, "datasource:write").await?;
    let existing = state
        .db
        .fetch_optional(
            "SELECT * FROM data_sources WHERE id = ? AND project_id = ?",
            vec![id.into(), pid.into()],
        )
        .await?
        .ok_or_else(|| ApiError::not_found("数据源不存在"))?;

    let orig_name = existing.get_str("name")?;
    let requested_name = body
        .and_then(|Json(b)| b.name)
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());

    let new_name = if let Some(custom) = requested_name {
        let dup = state
            .db
            .fetch_optional(
                "SELECT id FROM data_sources WHERE project_id = ? AND name = ?",
                vec![pid.into(), custom.clone().into()],
            )
            .await?;
        if dup.is_some() {
            return Err(ApiError::conflict(format!("数据源名称 '{}' 已存在", custom)));
        }
        custom
    } else {
        let mut candidate = format!("{} - Copy", orig_name);
        for idx in 2..=100 {
            let dup = state
                .db
                .fetch_optional(
                    "SELECT id FROM data_sources WHERE project_id = ? AND name = ?",
                    vec![pid.into(), candidate.clone().into()],
                )
                .await?;
            if dup.is_none() {
                break;
            }
            candidate = format!("{} - Copy {}", orig_name, idx);
        }
        candidate
    };

    let now = now_iso();
    let allowed_role = existing
        .get_opt_str("allowed_role")
        .ok()
        .flatten()
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "both".into());

    // Copy encrypted secrets directly without decrypting or returning plaintext.
    let new_id = state
        .db
        .insert_returning_id(
            "INSERT INTO data_sources \
             (project_id, name, engine_type, env_tag, allowed_role, protocol, host, port, http_port, database_name, username, password_encrypted, verify_ssl, extra_config_encrypted, description, status, connection_status, created_by, created_at, updated_at) \
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'active', 'untested', ?, ?, ?)",
            vec![
                pid.into(),
                new_name.clone().into(),
                existing.get_str("engine_type")?.into(),
                existing.get_str("env_tag")?.into(),
                allowed_role.into(),
                existing.get_opt_str("protocol")?.into(),
                existing.get_str("host")?.into(),
                existing.get_i64("port")?.into(),
                existing.get_opt_i64("http_port")?.into(),
                existing.get_str("database_name")?.into(),
                existing.get_str("username")?.into(),
                existing.get_str("password_encrypted")?.into(),
                existing.get_bool("verify_ssl")?.into(),
                existing.get_str("extra_config_encrypted")?.into(),
                existing.get_opt_str("description")?.into(),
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
        "datasource.clone",
        "datasource",
        Some(new_id),
        json!({ "source_id": id, "name": new_name }),
    )
    .await;

    let row = state
        .db
        .fetch_optional("SELECT * FROM data_sources WHERE id = ?", vec![new_id.into()])
        .await?
        .ok_or_else(|| ApiError::internal("failed to reload cloned datasource"))?;
    Ok(Json(serialize_data_source(&state, &row)))
}

async fn delete_data_source(
    State(state): State<AppState>,
    user: AuthUser,
    Path((pid, id)): Path<(i64, i64)>,
    headers: HeaderMap,
) -> ApiResult<Json<Value>> {
    require_resource_perm(&state.db, &user, pid, "datasource", id, "write", "datasource:write").await?;
    let refs = state
        .db
        .fetch_count(
            "SELECT COUNT(*) AS cnt FROM sync_tasks WHERE source_ds_id = ? OR target_ds_id = ? OR published_source_ds_id = ? OR published_target_ds_id = ?",
            vec![id.into(), id.into(), id.into(), id.into()],
        )
        .await?;
    if refs > 0 {
        return Err(ApiError::conflict(format!(
            "该数据源仍被 {} 个同步任务引用，请先解绑或删除任务",
            refs
        )));
    }
    state
        .db
        .execute(
            "DELETE FROM data_sources WHERE id = ? AND project_id = ?",
            vec![id.into(), pid.into()],
        )
        .await?;
    record_audit(
        &state.db,
        Some(pid),
        Some(user.id),
        Some(&user.username),
        extract_client_ip(&headers).as_deref(),
        "datasource.delete",
        "datasource",
        Some(id),
        json!({}),
    )
    .await;
    Ok(Json(json!({ "ok": true })))
}

async fn test_data_source(
    State(state): State<AppState>,
    user: AuthUser,
    Path((pid, id)): Path<(i64, i64)>,
) -> ApiResult<Json<Value>> {
    require_resource_perm(&state.db, &user, pid, "datasource", id, "read", "datasource:read").await?;
    let (spec, _) = load_data_source_spec(&state.db, &state.crypto, id, Some(pid)).await?;
    let now = now_iso();
    match ping_data_source(&spec).await {
        Ok(fp) => {
            let msg = match fp {
                Some(ref f) => format!("连接成功 (实例标识: {})", f),
                None => "连接成功".to_string(),
            };
            let _ = state
                .db
                .execute(
                    "UPDATE data_sources SET connection_status = 'connected', last_test_message = ?, last_tested_at = ?, updated_at = ? WHERE id = ?",
                    vec![msg.clone().into(), now.clone().into(), now.into(), id.into()],
                )
                .await;
            Ok(Json(json!({ "ok": true, "status": "connected", "message": msg, "fingerprint": fp })))
        }
        Err(err) => {
            let _ = state
                .db
                .execute(
                    "UPDATE data_sources SET connection_status = 'failed', last_test_message = ?, last_tested_at = ?, updated_at = ? WHERE id = ?",
                    vec![err.clone().into(), now.clone().into(), now.into(), id.into()],
                )
                .await;
            Ok(Json(json!({ "ok": false, "status": "failed", "message": err })))
        }
    }
}

async fn preflight_data_source(
    State(state): State<AppState>,
    user: AuthUser,
    Path((pid, id)): Path<(i64, i64)>,
) -> ApiResult<Json<Value>> {
    require_project_perm(&state.db, &user, pid, "datasource:read").await?;
    let (spec, _) = load_data_source_spec(&state.db, &state.crypto, id, Some(pid)).await?;
    let checks = preflight_check_data_source(&spec).await;
    let passed = checks.iter().all(|c| c.status != "fail");
    Ok(Json(json!({ "ok": passed, "checks": checks })))
}

#[derive(Deserialize, Default)]
struct NamespaceQuery {
    exclude_system: Option<bool>,
}

async fn get_namespaces(
    State(state): State<AppState>,
    user: AuthUser,
    Path((pid, id)): Path<(i64, i64)>,
    Query(q): Query<NamespaceQuery>,
) -> ApiResult<Json<Value>> {
    require_project_perm(&state.db, &user, pid, "datasource:read").await?;
    let (spec, _) = load_data_source_spec(&state.db, &state.crypto, id, Some(pid)).await?;
    let namespaces = list_namespaces_filtered(&spec, q.exclude_system.unwrap_or(false)).await?;
    Ok(Json(json!({ "items": namespaces })))
}

#[derive(Deserialize)]
struct ResourceQuery {
    namespace: String,
}

async fn get_resources(
    State(state): State<AppState>,
    user: AuthUser,
    Path((pid, id)): Path<(i64, i64)>,
    Query(q): Query<ResourceQuery>,
) -> ApiResult<Json<Value>> {
    require_project_perm(&state.db, &user, pid, "datasource:read").await?;
    let (spec, _) = load_data_source_spec(&state.db, &state.crypto, id, Some(pid)).await?;
    let resources = list_resources(&spec, &q.namespace).await?;
    Ok(Json(json!({ "items": resources })))
}

#[derive(Deserialize)]
struct SchemaQuery {
    namespace: String,
    resource: String,
}

async fn get_resource_schema(
    State(state): State<AppState>,
    user: AuthUser,
    Path((pid, id)): Path<(i64, i64)>,
    Query(q): Query<SchemaQuery>,
) -> ApiResult<Json<Value>> {
    require_project_perm(&state.db, &user, pid, "datasource:read").await?;
    let (spec, _) = load_data_source_spec(&state.db, &state.crypto, id, Some(pid)).await?;
    let schema = introspect_schema(&spec, &q.namespace, &q.resource).await?;
    Ok(Json(serde_json::to_value(schema)?))
}

#[derive(Deserialize)]
struct MappingPreviewReq {
    source_ds_id: i64,
    target_ds_id: i64,
    tables: Vec<(String, String)>,
    target_config: RealtimeTargetConfig,
}

async fn preview_mapping(
    State(state): State<AppState>,
    user: AuthUser,
    Path(pid): Path<i64>,
    Json(body): Json<MappingPreviewReq>,
) -> ApiResult<Json<Value>> {
    require_project_perm(&state.db, &user, pid, "task:read").await?;
    let (src_spec, _) =
        load_data_source_spec(&state.db, &state.crypto, body.source_ds_id, Some(pid)).await?;
    let (tgt_spec, _) =
        load_data_source_spec(&state.db, &state.crypto, body.target_ds_id, Some(pid)).await?;
    let items =
        preview_table_mappings(&src_spec, &tgt_spec, &body.tables, &body.target_config).await?;
    Ok(Json(json!({ "items": items })))
}

#[derive(Deserialize)]
struct SourceRulePreviewReq {
    source_data_source_id: i64,
    #[serde(default = "default_scope_mode_str")]
    scope_mode: String,
    #[serde(default)]
    database_rules: Vec<DatabaseTableRule>,
    #[serde(default)]
    selected_tables: Vec<SelectedTableRef>,
    #[serde(default)]
    sync_ghost_temp_tables: bool,
}

fn default_scope_mode_str() -> String {
    "selected_databases".to_string()
}

async fn preview_source_rules(
    State(state): State<AppState>,
    user: AuthUser,
    Path(pid): Path<i64>,
    Json(body): Json<SourceRulePreviewReq>,
) -> ApiResult<Json<Value>> {
    require_project_perm(&state.db, &user, pid, "task:read").await?;
    let (src_spec, _) =
        load_data_source_spec(&state.db, &state.crypto, body.source_data_source_id, Some(pid))
            .await?;
    let res = preview_source_scope_rules(
        &src_spec,
        &body.scope_mode,
        &body.database_rules,
        &body.selected_tables,
        body.sync_ghost_temp_tables,
    )
    .await?;
    Ok(Json(serde_json::to_value(res)?))
}

async fn batch_create_tables(
    State(state): State<AppState>,
    user: AuthUser,
    Path(pid): Path<i64>,
    Json(body): Json<MappingPreviewReq>,
) -> ApiResult<Json<Value>> {
    require_project_perm(&state.db, &user, pid, "task:write").await?;
    let (src_spec, _) =
        load_data_source_spec(&state.db, &state.crypto, body.source_ds_id, Some(pid)).await?;
    let (tgt_spec, _) =
        load_data_source_spec(&state.db, &state.crypto, body.target_ds_id, Some(pid)).await?;
    let results =
        execute_batch_create_tables(&src_spec, &tgt_spec, &body.tables, &body.target_config)
            .await?;
    let success_count = results.iter().filter(|r| r.status != "failed").count();
    let failed_count = results.len() - success_count;
    Ok(Json(json!({
        "total": results.len(),
        "success_count": success_count,
        "failed_count": failed_count,
        "results": results,
    })))
}

async fn export_data_sources(
    State(state): State<AppState>,
    user: AuthUser,
    Path(pid): Path<i64>,
) -> ApiResult<Json<Value>> {
    require_project_perm(&state.db, &user, pid, "datasource:read").await?;
    let rows = state
        .db
        .fetch_all(
            "SELECT * FROM data_sources WHERE project_id = ? ORDER BY id ASC",
            vec![pid.into()],
        )
        .await?;
    let items: Vec<Value> = rows
        .iter()
        .map(|r| {
            let mut obj = serialize_data_source(&state, r);
            if let Some(map) = obj.as_object_mut() {
                map.remove("id");
                map.remove("project_id");
                map.remove("connection_status");
                map.remove("last_test_message");
                map.remove("last_tested_at");
                map.remove("created_at");
                map.remove("updated_at");
            }
            obj
        })
        .collect();
    Ok(Json(json!({
        "format": "rustcdc-datasources-v1",
        "exported_at": now_iso(),
        "count": items.len(),
        "items": items,
    })))
}

#[derive(Deserialize)]
struct ImportDataSourcesIn {
    items: Vec<DataSourceUpsertIn>,
    skip_existing: Option<bool>,
}

async fn import_data_sources(
    State(state): State<AppState>,
    user: AuthUser,
    Path(pid): Path<i64>,
    headers: HeaderMap,
    Json(body): Json<ImportDataSourcesIn>,
) -> ApiResult<Json<Value>> {
    require_project_perm(&state.db, &user, pid, "datasource:write").await?;
    let skip_existing = body.skip_existing.unwrap_or(true);
    let mut created_count = 0usize;
    let mut skipped_count = 0usize;
    let mut failed_count = 0usize;
    let mut details = Vec::new();
    let now = now_iso();

    for item in body.items {
        let name = item.name.trim().to_string();
        if name.is_empty() {
            failed_count += 1;
            details.push(json!({ "name": name, "status": "failed", "error": "名称不能为空" }));
            continue;
        }
        let Some(eng) = parse_engine_type(&item.engine_type) else {
            failed_count += 1;
            details.push(json!({ "name": name, "status": "failed", "error": format!("不支持引擎 {}", item.engine_type) }));
            continue;
        };
        let exists = state
            .db
            .fetch_optional(
                "SELECT id FROM data_sources WHERE project_id = ? AND name = ?",
                vec![pid.into(), name.clone().into()],
            )
            .await?;
        if exists.is_some() && skip_existing {
            skipped_count += 1;
            details.push(json!({ "name": name, "status": "skipped", "reason": "同名数据源已存在" }));
            continue;
        }
        let allowed_role = match parse_allowed_role(item.allowed_role.as_deref()) {
            Ok(r) => r,
            Err(e) => {
                failed_count += 1;
                details.push(json!({ "name": name, "status": "failed", "error": e.to_string() }));
                continue;
            }
        };
        let pw_plain = match item.password.as_deref() {
            None | Some(REDACTED_MASK) => "",
            Some(p) => p,
        };
        let pw_enc = state.crypto.encrypt_secret(pw_plain)?;
        let extra_str = serde_json::to_string(&item.extra_config.unwrap_or(json!({})))?;
        let extra_enc = state.crypto.encrypt_secret(&extra_str)?;
        match state
            .db
            .insert_returning_id(
                "INSERT INTO data_sources \
                 (project_id, name, engine_type, env_tag, allowed_role, protocol, host, port, http_port, database_name, username, password_encrypted, verify_ssl, extra_config_encrypted, description, status, connection_status, created_by, created_at, updated_at) \
                 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'active', 'untested', ?, ?, ?)",
                vec![
                    pid.into(),
                    name.clone().into(),
                    eng.as_str().into(),
                    item.env_tag.unwrap_or_else(|| "prod".into()).into(),
                    allowed_role.as_str().into(),
                    item.protocol.into(),
                    item.host.trim().into(),
                    item.port.into(),
                    item.http_port.into(),
                    item.database_name.unwrap_or_default().into(),
                    item.username.unwrap_or_default().into(),
                    pw_enc.into(),
                    item.verify_ssl.unwrap_or(false).into(),
                    extra_enc.into(),
                    item.description.into(),
                    Some(user.id).into(),
                    now.clone().into(),
                    now.clone().into(),
                ],
            )
            .await
        {
            Ok(id) => {
                created_count += 1;
                details.push(json!({ "id": id, "name": name, "status": "created" }));
            }
            Err(e) => {
                failed_count += 1;
                details.push(json!({ "name": name, "status": "failed", "error": e.to_string() }));
            }
        }
    }

    record_audit(
        &state.db,
        Some(pid),
        Some(user.id),
        Some(&user.username),
        extract_client_ip(&headers).as_deref(),
        "datasource.import",
        "datasource",
        None,
        json!({ "created": created_count, "skipped": skipped_count, "failed": failed_count }),
    )
    .await;

    Ok(Json(json!({
        "ok": true,
        "created_count": created_count,
        "skipped_count": skipped_count,
        "failed_count": failed_count,
        "details": details,
    })))
}
