//! Multi-cloud Migration Assistant REST API (`/api/v1/projects/{pid}/migration/*`).
//!
//! - Stores cloud API credentials encrypted inside `migration_profiles` (AES-256-GCM via `CryptoService`),
//!   never relying on `.env` secrets.
//! - Calls strictly read-only cloud APIs for Tencent WeData, Alibaba Cloud DataWorks, and Alibaba Cloud DTS.
//! - Imports converted tasks exclusively as unsubmitted drafts (`status = 'draft'`, `is_submitted = 0`).

use crate::api::middleware::{extract_client_ip, require_project_perm};
use crate::api::tasks::serialize_task;
use crate::crypto::REDACTED_MASK;
use crate::db::{now_iso, DbRow};
use crate::domain::rbac::AuthUser;
use crate::error::{ApiError, ApiResult};
use crate::services::audit::record_audit;
use crate::services::migration::{
    discover_inventory, mask_access_key_id, preview_tasks, test_connection, ConversionOptions,
    CutoverOptions, ExternalTaskSummary, LocalDataSourceInfo, MigrationConnectionConfig,
    MigrationCredentials, MigrationProvider,
};
use crate::AppState;
use axum::{
    extract::{Path, Query, State},
    http::HeaderMap,
    routing::{get, post, put},
    Json, Router,
};
use rustcdc_protocol::DataSourceRole;
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};

pub fn router() -> Router<AppState> {
    Router::new()
        .route(
            "/projects/{pid}/migration/profiles",
            get(list_profiles).post(create_profile),
        )
        .route(
            "/projects/{pid}/migration/profiles/{id}",
            put(update_profile).delete(delete_profile),
        )
        .route(
            "/projects/{pid}/migration/profiles/{id}/test",
            post(test_saved_profile),
        )
        .route("/projects/{pid}/migration/test", post(test_connection_api))
        .route(
            "/projects/{pid}/migration/discover",
            post(discover_inventory_api),
        )
        .route(
            "/projects/{pid}/migration/preview",
            post(preview_migration_api),
        )
        .route(
            "/projects/{pid}/migration/import",
            post(import_migration_api),
        )
}

fn serialize_profile(state: &AppState, r: &DbRow) -> Value {
    let enc = r.get_str("credentials_enc").unwrap_or_default();
    let mut has_secret = false;
    let mut has_security_token = false;
    if !enc.is_empty() {
        if let Ok(plain) = state.crypto.decrypt_secret(&enc) {
            if let Ok(creds) = serde_json::from_str::<MigrationCredentials>(&plain) {
                has_secret = !creds.access_key_secret.trim().is_empty();
                has_security_token = creds
                    .security_token
                    .as_deref()
                    .is_some_and(|s| !s.trim().is_empty());
            }
        }
    }
    let provider_str = r.get_str("provider").unwrap_or_default();
    let provider_label = MigrationProvider::parse_str(&provider_str)
        .map(|p| p.display_name())
        .unwrap_or(&provider_str);

    json!({
        "id": r.get_i64("id").unwrap_or(0),
        "project_id": r.get_i64("project_id").unwrap_or(0),
        "name": r.get_str("name").unwrap_or_default(),
        "provider": provider_str,
        "provider_label": provider_label,
        "region": r.get_str("region").unwrap_or_default(),
        "endpoint": r.get_opt_str("endpoint").ok().flatten(),
        "project_ref": r.get_str("project_ref").unwrap_or_default(),
        "access_key_id_hint": r.get_str("access_key_id_hint").unwrap_or_default(),
        "has_secret": has_secret,
        "has_security_token": has_security_token,
        "extra": r.get_json("extra_json"),
        "last_test_status": r.get_str("last_test_status").unwrap_or_else(|_| "untested".into()),
        "last_test_message": r.get_opt_str("last_test_message").ok().flatten(),
        "last_tested_at": r.get_opt_str("last_tested_at").ok().flatten(),
        "creator_id": r.get_opt_i64("creator_id").ok().flatten(),
        "creator_name": r.get_opt_str("creator_name").ok().flatten(),
        "created_at": r.get_str("created_at").unwrap_or_default(),
        "updated_at": r.get_str("updated_at").unwrap_or_default(),
    })
}

fn default_region_for(provider: MigrationProvider) -> &'static str {
    match provider {
        MigrationProvider::TencentWedata => "ap-shanghai",
        MigrationProvider::AliyunDataworks | MigrationProvider::AliyunDts => "cn-hangzhou",
    }
}

#[derive(Deserialize)]
struct ListProfileQuery {
    provider: Option<String>,
}

async fn list_profiles(
    State(state): State<AppState>,
    user: AuthUser,
    Path(pid): Path<i64>,
    Query(q): Query<ListProfileQuery>,
) -> ApiResult<Json<Value>> {
    require_project_perm(&state.db, &user, pid, "task:read").await?;
    let rows = state
        .db
        .fetch_all(
            "SELECT * FROM migration_profiles WHERE project_id = ? ORDER BY updated_at DESC, id DESC",
            vec![pid.into()],
        )
        .await?;
    let pfilter = q
        .provider
        .as_deref()
        .map(|s| s.trim().to_ascii_lowercase())
        .filter(|s| !s.is_empty());

    let items: Vec<Value> = rows
        .iter()
        .filter(|r| match pfilter.as_deref() {
            Some(p) => r
                .get_str("provider")
                .unwrap_or_default()
                .eq_ignore_ascii_case(p),
            None => true,
        })
        .map(|r| serialize_profile(&state, r))
        .collect();

    Ok(Json(json!({ "items": items })))
}

#[derive(Deserialize)]
struct ProfileCreateIn {
    name: String,
    provider: String,
    #[serde(default)]
    region: String,
    #[serde(default)]
    endpoint: Option<String>,
    #[serde(default)]
    project_ref: String,
    access_key_id: String,
    access_key_secret: String,
    #[serde(default)]
    security_token: Option<String>,
    #[serde(default)]
    extra: Option<Value>,
}

async fn create_profile(
    State(state): State<AppState>,
    user: AuthUser,
    Path(pid): Path<i64>,
    headers: HeaderMap,
    Json(body): Json<ProfileCreateIn>,
) -> ApiResult<Json<Value>> {
    require_project_perm(&state.db, &user, pid, "task:write").await?;
    let name = body.name.trim();
    if name.is_empty() || name.chars().count() > 120 {
        return Err(ApiError::bad_request("配置名称不能为空且不能超过 120 个字符"));
    }
    if state
        .db
        .fetch_optional(
            "SELECT id FROM migration_profiles WHERE project_id = ? AND name = ?",
            vec![pid.into(), name.into()],
        )
        .await?
        .is_some()
    {
        return Err(ApiError::conflict(format!(
            "当前项目已存在同名迁移配置「{}」",
            name
        )));
    }
    let provider = MigrationProvider::parse_str(&body.provider)
        .map_err(|e| ApiError::bad_request(e.to_string()))?;
    let ak = body.access_key_id.trim();
    let sk = body.access_key_secret.trim();
    if ak.is_empty() || sk.is_empty() {
        return Err(ApiError::bad_request("AccessKeyId / SecretId 与密钥不能为空"));
    }

    let region = if body.region.trim().is_empty() {
        default_region_for(provider).to_string()
    } else {
        body.region.trim().to_string()
    };
    let endpoint = body
        .endpoint
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string);
    let project_ref = body.project_ref.trim().to_string();
    let hint = mask_access_key_id(ak);

    let creds = MigrationCredentials {
        access_key_id: ak.to_string(),
        access_key_secret: sk.to_string(),
        security_token: body
            .security_token
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string),
    };
    let creds_enc = state
        .crypto
        .encrypt_secret(&serde_json::to_string(&creds)?)
        .map_err(|e| ApiError::internal(format!("加密迁移凭证失败: {}", e)))?;
    let extra_json = serde_json::to_string(&body.extra.unwrap_or_else(|| json!({})))?;
    let now = now_iso();

    let id = state
        .db
        .insert_returning_id(
            "INSERT INTO migration_profiles \
             (project_id, name, provider, region, endpoint, project_ref, access_key_id_hint, credentials_enc, extra_json, last_test_status, creator_id, creator_name, created_at, updated_at) \
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'untested', ?, ?, ?, ?)",
            vec![
                pid.into(),
                name.into(),
                provider.as_str().into(),
                region.into(),
                endpoint.into(),
                project_ref.into(),
                hint.into(),
                creds_enc.into(),
                extra_json.into(),
                Some(user.id).into(),
                Some(user.display_name.clone()).into(),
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
        "migration_profile.create",
        "migration_profile",
        Some(id),
        json!({ "name": name, "provider": provider.as_str() }),
    )
    .await;

    let row = state
        .db
        .fetch_optional("SELECT * FROM migration_profiles WHERE id = ?", vec![id.into()])
        .await?
        .ok_or_else(|| ApiError::internal("创建迁移配置后回读失败"))?;
    Ok(Json(serialize_profile(&state, &row)))
}

#[derive(Deserialize)]
struct ProfileUpdateIn {
    name: Option<String>,
    region: Option<String>,
    endpoint: Option<String>,
    project_ref: Option<String>,
    access_key_id: Option<String>,
    access_key_secret: Option<String>,
    security_token: Option<String>,
    extra: Option<Value>,
}

async fn update_profile(
    State(state): State<AppState>,
    user: AuthUser,
    Path((pid, id)): Path<(i64, i64)>,
    headers: HeaderMap,
    Json(body): Json<ProfileUpdateIn>,
) -> ApiResult<Json<Value>> {
    require_project_perm(&state.db, &user, pid, "task:write").await?;
    let existing = state
        .db
        .fetch_optional(
            "SELECT * FROM migration_profiles WHERE id = ? AND project_id = ?",
            vec![id.into(), pid.into()],
        )
        .await?
        .ok_or_else(|| ApiError::not_found("迁移连接配置不存在"))?;

    let old_enc = existing.get_str("credentials_enc").unwrap_or_default();
    let old_plain = state
        .crypto
        .decrypt_secret(&old_enc)
        .map_err(|e| ApiError::internal(format!("解密现有凭证失败: {}", e)))?;
    let mut creds: MigrationCredentials = serde_json::from_str(&old_plain)
        .map_err(|e| ApiError::internal(format!("解析现有凭证失败: {}", e)))?;

    let mut hint = existing.get_str("access_key_id_hint").unwrap_or_default();
    if let Some(new_ak) = body.access_key_id.as_deref().map(str::trim) {
        if !new_ak.is_empty() && new_ak != REDACTED_MASK && !new_ak.contains("****") {
            creds.access_key_id = new_ak.to_string();
            hint = mask_access_key_id(new_ak);
        }
    }
    if let Some(new_sk) = body.access_key_secret.as_deref().map(str::trim) {
        if !new_sk.is_empty() && new_sk != REDACTED_MASK {
            creds.access_key_secret = new_sk.to_string();
        }
    }
    if let Some(ref new_tok) = body.security_token {
        let t = new_tok.trim();
        if t.is_empty() {
            creds.security_token = None;
        } else if t != REDACTED_MASK {
            creds.security_token = Some(t.to_string());
        }
    }

    let name = body
        .name
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
        .unwrap_or_else(|| existing.get_str("name").unwrap_or_default());
    if state
        .db
        .fetch_optional(
            "SELECT id FROM migration_profiles WHERE project_id = ? AND name = ? AND id != ?",
            vec![pid.into(), name.clone().into(), id.into()],
        )
        .await?
        .is_some()
    {
        return Err(ApiError::conflict(format!(
            "当前项目已存在同名迁移配置「{}」",
            name
        )));
    }
    let region = body
        .region
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
        .unwrap_or_else(|| existing.get_str("region").unwrap_or_default());
    let endpoint = match body.endpoint {
        Some(ref ep) => {
            let t = ep.trim();
            if t.is_empty() {
                None
            } else {
                Some(t.to_string())
            }
        }
        None => existing.get_opt_str("endpoint").ok().flatten(),
    };
    let project_ref = body
        .project_ref
        .as_deref()
        .map(str::trim)
        .map(ToString::to_string)
        .unwrap_or_else(|| existing.get_str("project_ref").unwrap_or_default());
    let extra_json = match body.extra {
        Some(v) => serde_json::to_string(&v)?,
        None => existing
            .get_str("extra_json")
            .unwrap_or_else(|_| "{}".to_string()),
    };

    let new_enc = state
        .crypto
        .encrypt_secret(&serde_json::to_string(&creds)?)
        .map_err(|e| ApiError::internal(format!("加密迁移凭证失败: {}", e)))?;
    let now = now_iso();

    state
        .db
        .execute(
            "UPDATE migration_profiles \
             SET name = ?, region = ?, endpoint = ?, project_ref = ?, access_key_id_hint = ?, credentials_enc = ?, extra_json = ?, updated_at = ? \
             WHERE id = ? AND project_id = ?",
            vec![
                name.clone().into(),
                region.into(),
                endpoint.into(),
                project_ref.into(),
                hint.into(),
                new_enc.into(),
                extra_json.into(),
                now.into(),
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
        "migration_profile.update",
        "migration_profile",
        Some(id),
        json!({ "name": name }),
    )
    .await;

    let row = state
        .db
        .fetch_optional("SELECT * FROM migration_profiles WHERE id = ?", vec![id.into()])
        .await?
        .ok_or_else(|| ApiError::internal("更新迁移配置后回读失败"))?;
    Ok(Json(serialize_profile(&state, &row)))
}

async fn delete_profile(
    State(state): State<AppState>,
    user: AuthUser,
    Path((pid, id)): Path<(i64, i64)>,
    headers: HeaderMap,
) -> ApiResult<Json<Value>> {
    require_project_perm(&state.db, &user, pid, "task:write").await?;
    let existing = state
        .db
        .fetch_optional(
            "SELECT name, provider FROM migration_profiles WHERE id = ? AND project_id = ?",
            vec![id.into(), pid.into()],
        )
        .await?
        .ok_or_else(|| ApiError::not_found("迁移连接配置不存在"))?;

    state
        .db
        .execute(
            "DELETE FROM migration_profiles WHERE id = ? AND project_id = ?",
            vec![id.into(), pid.into()],
        )
        .await?;

    record_audit(
        &state.db,
        Some(pid),
        Some(user.id),
        Some(&user.username),
        extract_client_ip(&headers).as_deref(),
        "migration_profile.delete",
        "migration_profile",
        Some(id),
        json!({
            "name": existing.get_str("name").unwrap_or_default(),
            "provider": existing.get_str("provider").unwrap_or_default(),
        }),
    )
    .await;

    Ok(Json(json!({ "deleted": true, "id": id })))
}

#[derive(Deserialize, Default)]
struct ConnectionSelector {
    #[serde(default)]
    profile_id: Option<i64>,
    #[serde(default)]
    provider: Option<String>,
    #[serde(default)]
    region: Option<String>,
    #[serde(default)]
    endpoint: Option<String>,
    #[serde(default)]
    project_ref: Option<String>,
    #[serde(default)]
    access_key_id: Option<String>,
    #[serde(default)]
    access_key_secret: Option<String>,
    #[serde(default)]
    security_token: Option<String>,
    #[serde(default)]
    extra: Option<Value>,
}

async fn resolve_connection(
    state: &AppState,
    pid: i64,
    sel: &ConnectionSelector,
) -> ApiResult<MigrationConnectionConfig> {
    if let Some(profile_id) = sel.profile_id {
        let row = state
            .db
            .fetch_optional(
                "SELECT * FROM migration_profiles WHERE id = ? AND project_id = ?",
                vec![profile_id.into(), pid.into()],
            )
            .await?
            .ok_or_else(|| ApiError::not_found("所选迁移连接配置不存在或不属于当前项目"))?;
        let provider = MigrationProvider::parse_str(&row.get_str("provider").unwrap_or_default())
            .map_err(|e| ApiError::bad_request(e.to_string()))?;
        let enc = row.get_str("credentials_enc").unwrap_or_default();
        let plain = state
            .crypto
            .decrypt_secret(&enc)
            .map_err(|e| ApiError::internal(format!("解密连接配置凭证失败: {}", e)))?;
        let credentials: MigrationCredentials = serde_json::from_str(&plain)
            .map_err(|e| ApiError::internal(format!("解析连接配置凭证失败: {}", e)))?;

        let region = sel
            .region
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string)
            .unwrap_or_else(|| row.get_str("region").unwrap_or_default());
        let endpoint = sel
            .endpoint
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string)
            .or_else(|| row.get_opt_str("endpoint").ok().flatten());
        let project_ref = sel
            .project_ref
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string)
            .unwrap_or_else(|| row.get_str("project_ref").unwrap_or_default());
        let extra = sel.extra.clone().unwrap_or_else(|| row.get_json("extra_json"));

        return Ok(MigrationConnectionConfig {
            provider,
            region,
            endpoint,
            project_ref,
            credentials,
            extra,
        });
    }

    let prov_raw = sel
        .provider
        .as_deref()
        .ok_or_else(|| ApiError::bad_request("请选择已保存的连接配置或指定迁移来源平台 (provider)"))?;
    let provider =
        MigrationProvider::parse_str(prov_raw).map_err(|e| ApiError::bad_request(e.to_string()))?;
    let ak = sel
        .access_key_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| ApiError::bad_request("请填写 AccessKeyId / SecretId"))?;
    let sk = sel
        .access_key_secret
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| ApiError::bad_request("请填写 AccessKeySecret / SecretKey"))?;
    let region = sel
        .region
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| default_region_for(provider))
        .to_string();

    Ok(MigrationConnectionConfig {
        provider,
        region,
        endpoint: sel
            .endpoint
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string),
        project_ref: sel
            .project_ref
            .as_deref()
            .map(str::trim)
            .unwrap_or("")
            .to_string(),
        credentials: MigrationCredentials {
            access_key_id: ak.to_string(),
            access_key_secret: sk.to_string(),
            security_token: sel
                .security_token
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToString::to_string),
        },
        extra: sel.extra.clone().unwrap_or_else(|| json!({})),
    })
}

async fn test_saved_profile(
    State(state): State<AppState>,
    user: AuthUser,
    Path((pid, id)): Path<(i64, i64)>,
) -> ApiResult<Json<Value>> {
    require_project_perm(&state.db, &user, pid, "task:read").await?;
    let sel = ConnectionSelector {
        profile_id: Some(id),
        ..ConnectionSelector::default()
    };
    let conn = resolve_connection(&state, pid, &sel).await?;
    let now = now_iso();
    match test_connection(&conn).await {
        Ok(res) => {
            let _ = state
                .db
                .execute(
                    "UPDATE migration_profiles SET last_test_status = 'ok', last_test_message = ?, last_tested_at = ?, updated_at = ? WHERE id = ? AND project_id = ?",
                    vec![
                        res.message.clone().into(),
                        now.clone().into(),
                        now.into(),
                        id.into(),
                        pid.into(),
                    ],
                )
                .await;
            Ok(Json(serde_json::to_value(res)?))
        }
        Err(e) => {
            let msg = e.to_string();
            let _ = state
                .db
                .execute(
                    "UPDATE migration_profiles SET last_test_status = 'failed', last_test_message = ?, last_tested_at = ?, updated_at = ? WHERE id = ? AND project_id = ?",
                    vec![
                        msg.clone().into(),
                        now.clone().into(),
                        now.into(),
                        id.into(),
                        pid.into(),
                    ],
                )
                .await;
            Ok(Json(json!({
                "ok": false,
                "provider": conn.provider.as_str(),
                "message": msg,
                "projects": [],
            })))
        }
    }
}

async fn test_connection_api(
    State(state): State<AppState>,
    user: AuthUser,
    Path(pid): Path<i64>,
    Json(body): Json<ConnectionSelector>,
) -> ApiResult<Json<Value>> {
    require_project_perm(&state.db, &user, pid, "task:read").await?;
    let conn = resolve_connection(&state, pid, &body).await?;
    match test_connection(&conn).await {
        Ok(res) => {
            if let Some(profile_id) = body.profile_id {
                let now = now_iso();
                let _ = state
                    .db
                    .execute(
                        "UPDATE migration_profiles SET last_test_status = 'ok', last_test_message = ?, last_tested_at = ? WHERE id = ? AND project_id = ?",
                        vec![
                            res.message.clone().into(),
                            now.into(),
                            profile_id.into(),
                            pid.into(),
                        ],
                    )
                    .await;
            }
            Ok(Json(serde_json::to_value(res)?))
        }
        Err(e) => Ok(Json(json!({
            "ok": false,
            "provider": conn.provider.as_str(),
            "message": e.to_string(),
            "projects": [],
        }))),
    }
}

async fn load_project_local_datasources(
    state: &AppState,
    pid: i64,
) -> ApiResult<Vec<LocalDataSourceInfo>> {
    let rows = state
        .db
        .fetch_all(
            "SELECT id, name, engine_type, allowed_role, host, port, database_name FROM data_sources WHERE project_id = ? ORDER BY id DESC",
            vec![pid.into()],
        )
        .await?;
    Ok(rows
        .into_iter()
        .map(|r| LocalDataSourceInfo {
            id: r.get_i64("id").unwrap_or(0),
            name: r.get_str("name").unwrap_or_default(),
            engine_type: r.get_str("engine_type").unwrap_or_default(),
            allowed_role: r
                .get_opt_str("allowed_role")
                .ok()
                .flatten()
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| "both".into()),
            host: r.get_str("host").unwrap_or_default(),
            port: r.get_i64("port").unwrap_or(0),
            database_name: r.get_str("database_name").unwrap_or_default(),
        })
        .collect())
}

#[derive(Deserialize)]
struct DiscoverIn {
    #[serde(flatten)]
    conn: ConnectionSelector,
    #[serde(default)]
    sync_mode: Option<String>,
    #[serde(default)]
    keyword: Option<String>,
    #[serde(default = "default_discover_limit")]
    limit: usize,
}

fn default_discover_limit() -> usize {
    200
}

async fn discover_inventory_api(
    State(state): State<AppState>,
    user: AuthUser,
    Path(pid): Path<i64>,
    Json(body): Json<DiscoverIn>,
) -> ApiResult<Json<Value>> {
    require_project_perm(&state.db, &user, pid, "task:read").await?;
    let conn = resolve_connection(&state, pid, &body.conn).await?;
    let locals = load_project_local_datasources(&state, pid).await?;

    let inv = discover_inventory(
        &conn,
        body.sync_mode.as_deref(),
        body.keyword.as_deref(),
        body.limit,
        &locals,
    )
    .await
    .map_err(|e| ApiError::bad_request(e.to_string()))?;

    let existing_rows = state
        .db
        .fetch_all(
            "SELECT name FROM sync_tasks WHERE project_id = ?",
            vec![pid.into()],
        )
        .await?;
    let existing_names: Vec<String> = existing_rows
        .into_iter()
        .map(|r| r.get_str("name").unwrap_or_default())
        .filter(|s| !s.is_empty())
        .collect();

    let rg_rows = state
        .db
        .fetch_all("SELECT id, name, description FROM resource_groups ORDER BY id ASC", vec![])
        .await?;
    let resource_groups: Vec<Value> = rg_rows
        .into_iter()
        .map(|r| {
            json!({
                "id": r.get_i64("id").unwrap_or(0),
                "name": r.get_str("name").unwrap_or_default(),
                "description": r.get_opt_str("description").ok().flatten(),
            })
        })
        .collect();

    let local_ds_json: Vec<Value> = locals
        .iter()
        .map(|d| {
            json!({
                "id": d.id,
                "name": d.name,
                "engine_type": d.engine_type,
                "allowed_role": d.allowed_role,
                "host": d.host,
                "port": d.port,
                "database_name": d.database_name,
            })
        })
        .collect();

    Ok(Json(json!({
        "provider": inv.provider,
        "region": inv.region,
        "project_ref": inv.project_ref,
        "tasks": inv.tasks,
        "external_data_sources": inv.external_data_sources,
        "total_tasks": inv.total_tasks,
        "warnings": inv.warnings,
        "local_data_sources": local_ds_json,
        "existing_task_names": existing_names,
        "resource_groups": resource_groups,
    })))
}

#[derive(Deserialize)]
struct PreviewIn {
    #[serde(flatten)]
    conn: ConnectionSelector,
    external_ids: Vec<String>,
    #[serde(default)]
    task_hints: Vec<ExternalTaskSummary>,
    #[serde(default)]
    ds_mapping: HashMap<String, i64>,
    #[serde(default)]
    cutover: CutoverOptions,
    #[serde(default)]
    resource_group_id: Option<i64>,
    #[serde(default)]
    name_prefix: String,
    #[serde(default)]
    name_suffix: String,
}

async fn preview_migration_api(
    State(state): State<AppState>,
    user: AuthUser,
    Path(pid): Path<i64>,
    Json(body): Json<PreviewIn>,
) -> ApiResult<Json<Value>> {
    require_project_perm(&state.db, &user, pid, "task:read").await?;
    if body.external_ids.is_empty() {
        return Err(ApiError::bad_request("请至少选择一个待迁移任务"));
    }
    if body.external_ids.len() > 100 {
        return Err(ApiError::bad_request("单次最多预览转换 100 个任务"));
    }

    let conn = resolve_connection(&state, pid, &body.conn).await?;
    let locals = load_project_local_datasources(&state, pid).await?;
    let local_ds_by_id: HashMap<i64, LocalDataSourceInfo> =
        locals.into_iter().map(|d| (d.id, d)).collect();

    let existing_rows = state
        .db
        .fetch_all(
            "SELECT name FROM sync_tasks WHERE project_id = ?",
            vec![pid.into()],
        )
        .await?;
    let existing_task_names: HashSet<String> = existing_rows
        .into_iter()
        .map(|r| r.get_str("name").unwrap_or_default().to_ascii_lowercase())
        .collect();

    let hints_map: HashMap<String, ExternalTaskSummary> = body
        .task_hints
        .into_iter()
        .map(|h| (h.external_id.clone(), h))
        .collect();

    let opts = ConversionOptions {
        ds_mapping: body.ds_mapping,
        local_ds_by_id,
        cutover: body.cutover,
        resource_group_id: body.resource_group_id,
        name_prefix: body.name_prefix,
        name_suffix: body.name_suffix,
        existing_task_names,
    };

    let items = preview_tasks(&conn, &body.external_ids, &hints_map, &opts)
        .await
        .map_err(|e| ApiError::bad_request(e.to_string()))?;

    let ready_count = items.iter().filter(|i| i.can_import).count();
    let warning_count = items
        .iter()
        .filter(|i| i.can_import && !i.warnings.is_empty())
        .count();
    let error_count = items.iter().filter(|i| !i.can_import).count();

    Ok(Json(json!({
        "provider": conn.provider.as_str(),
        "items": items,
        "ready_count": ready_count,
        "warning_count": warning_count,
        "error_count": error_count,
    })))
}

#[derive(Deserialize)]
struct ImportTaskItemIn {
    #[serde(default)]
    external_id: Option<String>,
    #[serde(default)]
    provider: Option<String>,
    name: String,
    #[serde(default)]
    description: Option<String>,
    sync_mode: String,
    #[serde(default)]
    task_type: Option<String>,
    source_ds_id: i64,
    target_ds_id: i64,
    #[serde(default)]
    resource_group_id: Option<i64>,
    config: Value,
    #[serde(default)]
    schedule: Option<Value>,
}

#[derive(Deserialize)]
struct ImportMigrationIn {
    #[serde(default)]
    provider: Option<String>,
    tasks: Vec<ImportTaskItemIn>,
    #[serde(default = "default_true")]
    skip_errors: bool,
}

fn default_true() -> bool {
    true
}

async fn import_migration_api(
    State(state): State<AppState>,
    user: AuthUser,
    Path(pid): Path<i64>,
    headers: HeaderMap,
    Json(body): Json<ImportMigrationIn>,
) -> ApiResult<Json<Value>> {
    require_project_perm(&state.db, &user, pid, "task:write").await?;
    if body.tasks.is_empty() {
        return Err(ApiError::bad_request("请提供至少一个待导入的任务"));
    }
    if body.tasks.len() > 100 {
        return Err(ApiError::bad_request("单次最多导入 100 个任务"));
    }

    let locals = load_project_local_datasources(&state, pid).await?;
    let local_by_id: HashMap<i64, LocalDataSourceInfo> =
        locals.into_iter().map(|d| (d.id, d)).collect();

    let default_rg_id = state
        .db
        .fetch_optional(
            "SELECT id FROM resource_groups WHERE name = 'default'",
            vec![],
        )
        .await?
        .and_then(|r| r.get_i64("id").ok());

    let mut imported: Vec<Value> = Vec::new();
    let mut skipped: Vec<Value> = Vec::new();

    for item in body.tasks {
        let name = item.name.trim().to_string();
        let mut item_err: Option<String> = None;

        if name.is_empty() {
            item_err = Some("任务名称不能为空".to_string());
        } else if item.sync_mode != "realtime" && item.sync_mode != "offline" {
            item_err = Some("sync_mode 必须是 realtime 或 offline".to_string());
        } else {
            let cfg_str = serde_json::to_string(&item.config).unwrap_or_default();
            if item.sync_mode == "realtime"
                && cfg_str.contains("\"exactly_once\"")
                && cfg_str.contains("group_commit")
            {
                item_err = Some("Doris 2PC (exactly_once) 与 group_commit 不可同时启用".to_string());
            }
        }

        let src_ds = local_by_id.get(&item.source_ds_id);
        let tgt_ds = local_by_id.get(&item.target_ds_id);
        if item_err.is_none() {
            match (src_ds, tgt_ds) {
                (None, _) => {
                    item_err = Some(format!(
                        "源数据源 #{} 不存在或不属于当前项目",
                        item.source_ds_id
                    ));
                }
                (_, None) => {
                    item_err = Some(format!(
                        "目标数据源 #{} 不存在或不属于当前项目",
                        item.target_ds_id
                    ));
                }
                (Some(s), Some(t)) => {
                    if !DataSourceRole::parse_str(&s.allowed_role).can_be_source() {
                        item_err = Some(format!(
                            "源数据源 '{}' 已限制为仅目标端 (target_only)",
                            s.name
                        ));
                    } else if !DataSourceRole::parse_str(&t.allowed_role).can_be_target() {
                        item_err = Some(format!(
                            "目标数据源 '{}' 已限制为仅源端 (source_only)",
                            t.name
                        ));
                    }
                }
            }
        }

        if let Some(reason) = item_err {
            if !body.skip_errors {
                return Err(ApiError::bad_request(format!("任务「{}」导入校验失败: {}", name, reason)));
            }
            skipped.push(json!({
                "external_id": item.external_id,
                "name": name,
                "reason": reason,
            }));
            continue;
        }

        let src = src_ds.unwrap();
        let tgt = tgt_ds.unwrap();
        let rg_id = item.resource_group_id.or(default_rg_id);
        let task_uid = format!("rcdc-{}", &uuid::Uuid::new_v4().simple().to_string()[..12]);
        let task_type = item.task_type.unwrap_or_else(|| {
            if item.sync_mode == "realtime" {
                "whole_db".into()
            } else {
                "single_table".into()
            }
        });
        let cfg_json = serde_json::to_string(&item.config)?;
        let sched_json = item
            .schedule
            .as_ref()
            .map(serde_json::to_string)
            .transpose()?;
        let owners_json = serde_json::to_string(&vec![user.id])?;
        let alerts_json = "[]".to_string();
        let now = now_iso();

        let provider_tag = item
            .provider
            .as_deref()
            .or(body.provider.as_deref())
            .unwrap_or("cloud");
        let commit_msg = format!(
            "通过迁移助手导入（来源：{}，外部任务：{}）",
            MigrationProvider::parse_str(provider_tag)
                .map(|p| p.display_name())
                .unwrap_or(provider_tag),
            item.external_id.as_deref().unwrap_or("-")
        );

        let id = state
            .db
            .insert_returning_id(
                "INSERT INTO sync_tasks \
                 (task_uid, project_id, name, description, sync_mode, task_type, config_mode, source_engine, target_engine, source_ds_id, target_ds_id, resource_group_id, status, is_submitted, current_version, owner_ids_json, config_json, schedule_json, alert_rule_ids_json, creator_id, creator_name, created_at, updated_at) \
                 VALUES (?, ?, ?, ?, ?, ?, 'form', ?, ?, ?, ?, ?, 'draft', 0, 1, ?, ?, ?, ?, ?, ?, ?, ?)",
                vec![
                    task_uid.clone().into(),
                    pid.into(),
                    name.clone().into(),
                    item.description.clone().into(),
                    item.sync_mode.clone().into(),
                    task_type.into(),
                    src.engine_type.clone().into(),
                    tgt.engine_type.clone().into(),
                    item.source_ds_id.into(),
                    item.target_ds_id.into(),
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

        state
            .db
            .execute(
                "INSERT INTO sync_task_versions (task_id, version, source_ds_id, target_ds_id, config_json, schedule_json, commit_message, is_submitted, created_by, created_by_name, created_at) \
                 VALUES (?, 1, ?, ?, ?, ?, ?, 0, ?, ?, ?)",
                vec![
                    id.into(),
                    Some(item.source_ds_id).into(),
                    Some(item.target_ds_id).into(),
                    cfg_json.into(),
                    sched_json.into(),
                    commit_msg.into(),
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
            "task.migration_import",
            "task",
            Some(id),
            json!({
                "name": name,
                "sync_mode": item.sync_mode,
                "provider": provider_tag,
                "external_id": item.external_id,
            }),
        )
        .await;

        if let Some(row) = state
            .db
            .fetch_optional("SELECT * FROM sync_tasks WHERE id = ?", vec![id.into()])
            .await?
        {
            imported.push(serialize_task(&row));
        }
    }

    Ok(Json(json!({
        "imported_count": imported.len(),
        "skipped_count": skipped.len(),
        "imported": imported,
        "skipped": skipped,
    })))
}
