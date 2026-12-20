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
use rustcdc_protocol::{
    DataSourceRole, DatabaseTableRule, EngineType, RealtimeTargetConfig, SelectedTableRef,
};
use serde::Deserialize;
use serde_json::{json, Value};
use std::path::{Component, Path as StdPath, PathBuf};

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
    let denied_ds = crate::api::middleware::load_denied_resource_ids(
        &state.db,
        &user,
        pid,
        "datasource",
        "read",
    )
    .await?;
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
            if denied_ds.contains(&r.get_i64("id").unwrap_or(0)) {
                return false;
            }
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

fn is_local_file_protocol(protocol: Option<&str>, port: i64, extra_config: &Value) -> bool {
    let raw = protocol
        .or_else(|| extra_config.get("protocol").and_then(|v| v.as_str()))
        .map(|s| s.trim().to_ascii_lowercase())
        .unwrap_or_default();
    match raw.as_str() {
        "sftp" | "ssh" | "ftp" | "ftps" | "ftps_implicit" | "ftpsi" => false,
        "local" | "file" | "fs" => true,
        _ => !matches!(port, 21 | 22 | 990),
    }
}

fn canonicalize_best_effort(path: &StdPath) -> ApiResult<PathBuf> {
    if let Ok(c) = std::fs::canonicalize(path) {
        return Ok(c);
    }
    let mut missing_tail: Vec<std::ffi::OsString> = Vec::new();
    let mut cur = path;
    while !cur.exists() {
        let Some(name) = cur.file_name() else {
            break;
        };
        missing_tail.push(name.to_os_string());
        match cur.parent() {
            Some(p) if !p.as_os_str().is_empty() => cur = p,
            _ => break,
        }
    }
    let mut base = if cur.exists() {
        std::fs::canonicalize(cur).unwrap_or_else(|_| cur.to_path_buf())
    } else {
        cur.to_path_buf()
    };
    for seg in missing_tail.into_iter().rev() {
        base.push(seg);
    }
    Ok(base)
}

fn validate_local_file_path(state: &AppState, raw_base_path: &str) -> ApiResult<()> {
    if raw_base_path
        .bytes()
        .any(|b| matches!(b, b'\0' | b'\r' | b'\n'))
    {
        return Err(ApiError::bad_request("本地文件路径包含非法控制字符"));
    }
    let trimmed = raw_base_path.trim();
    if trimmed.is_empty() {
        return Err(ApiError::bad_request("本地文件 base_path 不能为空"));
    }
    let raw_path = StdPath::new(trimmed);
    for comp in raw_path.components() {
        if matches!(comp, Component::ParentDir) {
            return Err(ApiError::bad_request(
                "本地文件路径禁止包含 '..' 目录穿越片段",
            ));
        }
    }
    let abs_raw = if raw_path.is_absolute() {
        raw_path.to_path_buf()
    } else {
        std::env::current_dir()
            .unwrap_or_else(|_| PathBuf::from("/"))
            .join(raw_path)
    };
    let resolved = canonicalize_best_effort(&abs_raw)?;

    if resolved == StdPath::new("/") {
        return Err(ApiError::forbidden("禁止将文件系统根目录 '/' 配置为本地数据源"));
    }

    let blocked_prefixes = [
        "/etc",
        "/private/etc",
        "/proc",
        "/sys",
        "/root",
        "/private/var/root",
        "/dev",
        "/boot",
        "/run",
        "/var/run",
        "/private/var/run",
        "/System",
        "/Library/Keychains",
    ];
    for blocked in blocked_prefixes {
        let bp = StdPath::new(blocked);
        if resolved == bp || resolved.starts_with(bp) || abs_raw == bp || abs_raw.starts_with(bp) {
            return Err(ApiError::forbidden(format!(
                "出于安全限制，禁止将系统敏感目录 '{}' 配置为本地文件数据源",
                blocked
            )));
        }
    }

    // Reject the server's own config file directory (or any directory containing it)
    if let Some(ref cfg_path) = state.config_path {
        if let Ok(cfg_canon) = canonicalize_best_effort(cfg_path) {
            if let Some(cfg_dir) = cfg_canon.parent() {
                if resolved == cfg_dir
                    || resolved.starts_with(cfg_dir)
                    || cfg_canon.starts_with(&resolved)
                {
                    return Err(ApiError::forbidden(
                        "出于安全限制，禁止将 RustCDC 服务配置目录配置为本地文件数据源",
                    ));
                }
            }
        }
    }

    if let Ok(roots_env) = std::env::var("RUSTCDC_ALLOWED_LOCAL_FILE_ROOTS") {
        let sep = if cfg!(windows) { ';' } else { ':' };
        let allowed_roots: Vec<PathBuf> = roots_env
            .split(sep)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .filter_map(|r| canonicalize_best_effort(StdPath::new(r)).ok())
            .collect();
        if !allowed_roots.is_empty()
            && !allowed_roots.iter().any(|root| resolved.starts_with(root))
        {
            return Err(ApiError::forbidden(
                "本地文件路径不在允许的根目录白名单内 (RUSTCDC_ALLOWED_LOCAL_FILE_ROOTS)",
            ));
        }
    }

    Ok(())
}

fn validate_rustsql_datasource(
    engine: EngineType,
    protocol: Option<&str>,
    extra_config: &Value,
) -> ApiResult<()> {
    if engine != EngineType::Rustsql {
        return Ok(());
    }
    if let Some(proto) = protocol.map(str::trim).filter(|s| !s.is_empty()) {
        if !matches!(proto.to_ascii_lowercase().as_str(), "rustsql" | "rustsqls") {
            return Err(ApiError::bad_request(format!(
                "RustSQL 协议仅支持 rustsql 或 rustsqls（当前: '{}'）",
                proto
            )));
        }
    }
    if let Some(obj) = extra_config.as_object() {
        if let Some(cdc_mode) = obj
            .get("cdc_mode")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            if !matches!(
                cdc_mode.to_ascii_lowercase().as_str(),
                "auto" | "native_cdc" | "watermark"
            ) {
                return Err(ApiError::bad_request(format!(
                    "RustSQL cdc_mode 仅支持 auto / native_cdc / watermark（当前: '{}'）",
                    cdc_mode
                )));
            }
        }
        if let Some(tls_mode) = obj
            .get("tls_mode")
            .or_else(|| obj.get("tls"))
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            rustcdc_protocol::parse_rustsql_tls_mode(tls_mode).map_err(ApiError::bad_request)?;
        }
        if let Some(ca_pem) = obj
            .get("ca_pem")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            rustcdc_protocol::validate_rustsql_inline_ca_pem(ca_pem)
                .map_err(ApiError::bad_request)?;
        }
        if let Some(consistency) = obj
            .get("consistency")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            if !matches!(
                consistency.to_ascii_lowercase().as_str(),
                "local" | "session" | "strong" | "linearizable"
            ) {
                return Err(ApiError::bad_request(format!(
                    "RustSQL consistency 仅支持 local / session / strong / linearizable（当前: '{}'）",
                    consistency
                )));
            }
        }
        if let Some(engine_hint) = obj
            .get("engine_hint")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            if !matches!(
                engine_hint.to_ascii_lowercase().as_str(),
                "auto" | "sqlite" | "olap"
            ) {
                return Err(ApiError::bad_request(format!(
                    "RustSQL engine_hint 仅支持 auto / sqlite / olap（当前: '{}'）",
                    engine_hint
                )));
            }
        }
    }
    Ok(())
}

fn validate_file_datasource_access(
    state: &AppState,
    user: &AuthUser,
    engine: EngineType,
    protocol: Option<&str>,
    port: i64,
    database_name: &str,
    extra_config: &Value,
) -> ApiResult<()> {
    if engine != EngineType::File {
        return Ok(());
    }
    if let Some(key_path) = extra_config
        .get("private_key_path")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        if !user.is_effective_super_admin() {
            return Err(ApiError::forbidden(
                "SFTP 本地私钥文件路径 (private_key_path) 仅限超级管理员配置与访问，普通用户请改用内联 PEM 私钥 (private_key)",
            ));
        }
        validate_local_file_path(state, key_path)?;
    }
    if !is_local_file_protocol(protocol, port, extra_config) {
        return Ok(());
    }
    if !user.is_effective_super_admin() {
        return Err(ApiError::forbidden(
            "本地文件系统数据源仅限超级管理员配置与访问",
        ));
    }
    let base_path = extra_config
        .get("base_path")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| {
            let db = database_name.trim();
            if db.is_empty() {
                None
            } else {
                Some(db)
            }
        })
        .unwrap_or("/tmp/rustcdc_files");
    validate_local_file_path(state, base_path)
}

pub(crate) fn validate_loaded_file_spec_access(
    state: &AppState,
    user: &AuthUser,
    spec: &rustcdc_protocol::DataSourceSpec,
) -> ApiResult<()> {
    let extra_val = serde_json::to_value(&spec.extra_config).unwrap_or(json!({}));
    validate_file_datasource_access(
        state,
        user,
        spec.engine_type,
        spec.protocol.as_deref(),
        spec.port as i64,
        &spec.database,
        &extra_val,
    )
}

/// Validates local-file / SFTP private_key_path access restrictions for a persisted datasource
/// when its engine type is `file`. Non-file engines return immediately without extra queries.
pub(crate) async fn validate_file_data_source_access_by_id(
    state: &AppState,
    user: &AuthUser,
    pid: i64,
    ds_id: i64,
    engine_type: &str,
) -> ApiResult<()> {
    if !engine_type.eq_ignore_ascii_case("file") {
        return Ok(());
    }
    let (spec, _) = load_data_source_spec(&state.db, &state.crypto, ds_id, Some(pid)).await?;
    validate_loaded_file_spec_access(state, user, &spec)
}

fn enforce_ds_allowed_role_str(ds_name: &str, allowed_role_raw: &str, is_source: bool) -> ApiResult<()> {
    let role = DataSourceRole::parse_str(allowed_role_raw);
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
    let extra_val = body.extra_config.unwrap_or(json!({}));
    let db_name = body.database_name.unwrap_or_default();
    validate_file_datasource_access(
        &state,
        &user,
        eng,
        body.protocol.as_deref(),
        body.port,
        &db_name,
        &extra_val,
    )?;
    validate_rustsql_datasource(eng, body.protocol.as_deref(), &extra_val)?;
    let pw_enc = state
        .crypto
        .encrypt_secret(body.password.as_deref().unwrap_or(""))?;
    let extra_str = serde_json::to_string(&extra_val)?;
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
                db_name.into(),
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

    if let Some(EngineType::File) = parse_engine_type(&existing.get_str("engine_type")?) {
        let extra_raw = existing
            .get_str("extra_config_encrypted")
            .unwrap_or_else(|_| "{}".into());
        let extra_plain = if extra_raw.starts_with("v1:") {
            state
                .crypto
                .decrypt_secret(&extra_raw)
                .unwrap_or_else(|_| "{}".into())
        } else {
            extra_raw
        };
        let extra_val: Value = serde_json::from_str(&extra_plain).unwrap_or(json!({}));
        if is_local_file_protocol(
            existing.get_opt_str("protocol")?.as_deref(),
            existing.get_i64("port")?,
            &extra_val,
        ) && !user.is_effective_super_admin()
        {
            return Err(ApiError::forbidden(
                "仅超级管理员可修改本地文件（local）数据源",
            ));
        }
    }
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
    let db_name = body.database_name.unwrap_or_default();
    validate_file_datasource_access(
        &state,
        &user,
        eng,
        body.protocol.as_deref(),
        body.port,
        &db_name,
        &merged_extra,
    )?;
    validate_rustsql_datasource(eng, body.protocol.as_deref(), &merged_extra)?;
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
                db_name.into(),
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

    if let Some(eng) = parse_engine_type(&existing.get_str("engine_type")?) {
        let extra_raw = existing.get_str("extra_config_encrypted").unwrap_or_else(|_| "{}".into());
        let extra_plain = if extra_raw.starts_with("v1:") {
            state.crypto.decrypt_secret(&extra_raw).unwrap_or_else(|_| "{}".into())
        } else {
            extra_raw
        };
        let extra_val: Value = serde_json::from_str(&extra_plain).unwrap_or(json!({}));
        validate_file_datasource_access(
            &state,
            &user,
            eng,
            existing.get_opt_str("protocol")?.as_deref(),
            existing.get_i64("port")?,
            &existing.get_str("database_name")?,
            &extra_val,
        )?;
    }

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

fn task_config_references_ds(cfg: &Value, ds_id: i64) -> bool {
    let Some(src) = cfg.get("source") else {
        return false;
    };
    if src
        .get("extra_data_source_ids")
        .and_then(|v| v.as_array())
        .is_some_and(|arr| arr.iter().any(|x| x.as_i64() == Some(ds_id)))
    {
        return true;
    }
    if src
        .get("database_rules")
        .and_then(|v| v.as_array())
        .is_some_and(|arr| {
            arr.iter()
                .any(|r| r.get("data_source_id").and_then(|v| v.as_i64()) == Some(ds_id))
        })
    {
        return true;
    }
    if src
        .get("selected_tables")
        .and_then(|v| v.as_array())
        .is_some_and(|arr| {
            arr.iter()
                .any(|t| t.get("data_source_id").and_then(|v| v.as_i64()) == Some(ds_id))
        })
    {
        return true;
    }
    false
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
    let project_tasks = state
        .db
        .fetch_all(
            "SELECT id, name, config_json, published_config_json FROM sync_tasks WHERE project_id = ?",
            vec![pid.into()],
        )
        .await?;
    let mut shard_ref_names = Vec::new();
    for t in project_tasks {
        let cfg = t.get_json("config_json");
        let pub_cfg = t.get_json("published_config_json");
        if task_config_references_ds(&cfg, id) || task_config_references_ds(&pub_cfg, id) {
            shard_ref_names.push(t.get_str("name").unwrap_or_else(|_| {
                format!("#{}", t.get_i64("id").unwrap_or(0))
            }));
        }
    }
    if !shard_ref_names.is_empty() {
        return Err(ApiError::conflict(format!(
            "该数据源仍被 {} 个分库分表同步任务作为附加分片源引用（{}），请先解绑后再删除",
            shard_ref_names.len(),
            shard_ref_names.into_iter().take(3).collect::<Vec<_>>().join("、")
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
    validate_loaded_file_spec_access(&state, &user, &spec)?;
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
    require_resource_perm(&state.db, &user, pid, "datasource", id, "read", "datasource:read").await?;
    let (spec, _) = load_data_source_spec(&state.db, &state.crypto, id, Some(pid)).await?;
    validate_loaded_file_spec_access(&state, &user, &spec)?;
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
    require_resource_perm(&state.db, &user, pid, "datasource", id, "read", "datasource:read").await?;
    let (spec, _) = load_data_source_spec(&state.db, &state.crypto, id, Some(pid)).await?;
    validate_loaded_file_spec_access(&state, &user, &spec)?;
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
    require_resource_perm(&state.db, &user, pid, "datasource", id, "read", "datasource:read").await?;
    let (spec, _) = load_data_source_spec(&state.db, &state.crypto, id, Some(pid)).await?;
    validate_loaded_file_spec_access(&state, &user, &spec)?;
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
    require_resource_perm(&state.db, &user, pid, "datasource", id, "read", "datasource:read").await?;
    let (spec, _) = load_data_source_spec(&state.db, &state.crypto, id, Some(pid)).await?;
    validate_loaded_file_spec_access(&state, &user, &spec)?;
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
    let (src_spec, _) =
        load_data_source_spec(&state.db, &state.crypto, body.source_ds_id, Some(pid)).await?;
    let (tgt_spec, _) =
        load_data_source_spec(&state.db, &state.crypto, body.target_ds_id, Some(pid)).await?;
    validate_loaded_file_spec_access(&state, &user, &src_spec)?;
    validate_loaded_file_spec_access(&state, &user, &tgt_spec)?;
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
    require_resource_perm(
        &state.db,
        &user,
        pid,
        "datasource",
        body.source_data_source_id,
        "read",
        "datasource:read",
    )
    .await?;
    let (src_spec, _) =
        load_data_source_spec(&state.db, &state.crypto, body.source_data_source_id, Some(pid))
            .await?;
    validate_loaded_file_spec_access(&state, &user, &src_spec)?;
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
    let src_row = state
        .db
        .fetch_optional(
            "SELECT name, allowed_role FROM data_sources WHERE id = ? AND project_id = ?",
            vec![body.source_ds_id.into(), pid.into()],
        )
        .await?
        .ok_or_else(|| ApiError::not_found("源数据源不存在"))?;
    let tgt_row = state
        .db
        .fetch_optional(
            "SELECT name, allowed_role FROM data_sources WHERE id = ? AND project_id = ?",
            vec![body.target_ds_id.into(), pid.into()],
        )
        .await?
        .ok_or_else(|| ApiError::not_found("目标数据源不存在"))?;
    enforce_ds_allowed_role_str(
        &src_row.get_str("name").unwrap_or_default(),
        &src_row.get_opt_str("allowed_role")?.unwrap_or_else(|| "both".into()),
        true,
    )?;
    enforce_ds_allowed_role_str(
        &tgt_row.get_str("name").unwrap_or_default(),
        &tgt_row.get_opt_str("allowed_role")?.unwrap_or_else(|| "both".into()),
        false,
    )?;
    let (src_spec, _) =
        load_data_source_spec(&state.db, &state.crypto, body.source_ds_id, Some(pid)).await?;
    let (tgt_spec, _) =
        load_data_source_spec(&state.db, &state.crypto, body.target_ds_id, Some(pid)).await?;
    validate_loaded_file_spec_access(&state, &user, &src_spec)?;
    validate_loaded_file_spec_access(&state, &user, &tgt_spec)?;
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
    let denied_ds = crate::api::middleware::load_denied_resource_ids(
        &state.db,
        &user,
        pid,
        "datasource",
        "read",
    )
    .await?;
    let rows = state
        .db
        .fetch_all(
            "SELECT * FROM data_sources WHERE project_id = ? ORDER BY id ASC",
            vec![pid.into()],
        )
        .await?;
    let items: Vec<Value> = rows
        .iter()
        .filter(|r| !denied_ds.contains(&r.get_i64("id").unwrap_or(0)))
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
        let mut extra_val = item.extra_config.unwrap_or(json!({}));
        strip_redacted_masks(&mut extra_val);
        let db_name = item.database_name.unwrap_or_default();
        if let Err(e) = validate_file_datasource_access(
            &state,
            &user,
            eng,
            item.protocol.as_deref(),
            item.port,
            &db_name,
            &extra_val,
        )
        .and_then(|()| validate_rustsql_datasource(eng, item.protocol.as_deref(), &extra_val))
        {
            failed_count += 1;
            details.push(json!({ "name": name, "status": "failed", "error": e.to_string() }));
            continue;
        }
        let pw_plain = match item.password.as_deref() {
            None | Some(REDACTED_MASK) => "",
            Some(p) => p,
        };
        let pw_enc = state.crypto.encrypt_secret(pw_plain)?;
        let extra_str = serde_json::to_string(&extra_val)?;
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
                    db_name.into(),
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

fn strip_redacted_masks(val: &mut Value) {
    match val {
        Value::Object(map) => {
            map.retain(|_, v| !matches!(v, Value::String(s) if s == REDACTED_MASK));
            for v in map.values_mut() {
                strip_redacted_masks(v);
            }
        }
        Value::Array(arr) => {
            for v in arr.iter_mut() {
                strip_redacted_masks(v);
            }
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_rustsql_datasource_protocol_and_extra_config() {
        validate_rustsql_datasource(
            EngineType::Rustsql,
            Some("rustsql"),
            &json!({
                "cdc_mode": "native_cdc",
                "tls_mode": "off",
                "consistency": "strong",
                "engine_hint": "sqlite"
            }),
        )
        .unwrap();
        validate_rustsql_datasource(EngineType::Rustsql, Some("rustsqls"), &json!({})).unwrap();
        validate_rustsql_datasource(EngineType::Rustsql, None, &json!({})).unwrap();

        assert!(validate_rustsql_datasource(EngineType::Rustsql, Some("mysql"), &json!({})).is_err());
        assert!(validate_rustsql_datasource(
            EngineType::Rustsql,
            Some("rustsql"),
            &json!({"cdc_mode": "invalid"})
        )
        .is_err());
        assert!(validate_rustsql_datasource(
            EngineType::Rustsql,
            Some("rustsql"),
            &json!({"tls_mode": "unknown"})
        )
        .is_err());
        assert!(validate_rustsql_datasource(
            EngineType::Rustsql,
            Some("rustsql"),
            &json!({"consistency": "eventual"})
        )
        .is_err());
        assert!(validate_rustsql_datasource(
            EngineType::Rustsql,
            Some("rustsql"),
            &json!({"engine_hint": "duckdb"})
        )
        .is_err());

        // verify-ca / verify_ca must be accepted consistently with connector
        validate_rustsql_datasource(
            EngineType::Rustsql,
            Some("rustsqls"),
            &json!({"tls_mode": "verify-ca"}),
        )
        .unwrap();

        // ca_pem must reject local filesystem paths and require inline PEM boundaries
        assert!(validate_rustsql_datasource(
            EngineType::Rustsql,
            Some("rustsqls"),
            &json!({"ca_pem": "/etc/shadow"})
        )
        .is_err());
        validate_rustsql_datasource(
            EngineType::Rustsql,
            Some("rustsqls"),
            &json!({"ca_pem": "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----"}),
        )
        .unwrap();
    }
}
