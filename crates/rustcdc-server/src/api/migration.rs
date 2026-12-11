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
    discover_inventory, mask_access_key_id, preview_tasks, test_connection,
    validate_cloud_endpoint, validate_cloud_region, ConversionOptions, CutoverOptions,
    ExternalTaskSummary, LocalDataSourceInfo, MigrationConnectionConfig, MigrationCredentials,
    MigrationProvider,
};
use crate::AppState;
use axum::{
    extract::{Path, Query, State},
    http::HeaderMap,
    routing::{get, post, put},
    Json, Router,
};
use rustcdc_protocol::{
    ConsistencySemantics, DataSourceRole, EffectiveAdvancedParams, EngineType,
    OfflineScheduleConfig, OfflineTaskConfig, RealtimeTaskConfig, TaskType,
};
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
    provider.default_region()
}

fn validate_profile_fields(
    name: &str,
    region: &str,
    endpoint: Option<&str>,
    project_ref: &str,
    provider: MigrationProvider,
) -> ApiResult<(String, Option<String>)> {
    if name.is_empty() || name.chars().count() > 120 {
        return Err(ApiError::bad_request("配置名称不能为空且不能超过 120 个字符"));
    }
    if region.chars().count() > 64 {
        return Err(ApiError::bad_request("区域标识不能超过 64 个字符"));
    }
    if project_ref.chars().count() > 128 {
        return Err(ApiError::bad_request("云端项目/工作空间标识不能超过 128 个字符"));
    }
    if let Some(ep) = endpoint {
        if ep.chars().count() > 256 {
            return Err(ApiError::bad_request("自定义 Endpoint 不能超过 256 个字符"));
        }
    }
    let validated_region =
        validate_cloud_region(region).map_err(|e| ApiError::bad_request(e.to_string()))?;
    let validated_endpoint = match endpoint {
        Some(ep) => {
            let default_host = provider.default_host(&validated_region);
            let (canonical_host, scheme) = validate_cloud_endpoint(
                Some(ep),
                &default_host,
                provider.allowed_endpoint_suffixes(),
            )
            .map_err(|e| ApiError::bad_request(e.to_string()))?;
            Some(format!("{}://{}", scheme, canonical_host))
        }
        None => None,
    };
    Ok((validated_region, validated_endpoint))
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

    let region_raw = if body.region.trim().is_empty() {
        default_region_for(provider).to_string()
    } else {
        body.region.trim().to_string()
    };
    let endpoint_raw = body
        .endpoint
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string);
    let project_ref = body.project_ref.trim().to_string();
    let (region, endpoint) = validate_profile_fields(
        name,
        &region_raw,
        endpoint_raw.as_deref(),
        &project_ref,
        provider,
    )?;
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

    let provider = MigrationProvider::parse_str(&existing.get_str("provider").unwrap_or_default())
        .map_err(|e| ApiError::bad_request(e.to_string()))?;
    let name = body
        .name
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
        .unwrap_or_else(|| existing.get_str("name").unwrap_or_default());
    let region_raw = body
        .region
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
        .unwrap_or_else(|| existing.get_str("region").unwrap_or_default());
    let endpoint_raw = match body.endpoint {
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
    let (region, endpoint) = validate_profile_fields(
        &name,
        &region_raw,
        endpoint_raw.as_deref(),
        &project_ref,
        provider,
    )?;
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

fn reject_saved_profile_endpoint_override(sel: &ConnectionSelector) -> ApiResult<()> {
    if sel.profile_id.is_some()
        && sel
            .endpoint
            .as_deref()
            .is_some_and(|s| !s.trim().is_empty())
    {
        return Err(ApiError::bad_request(
            "使用已保存的迁移连接配置时禁止覆盖 endpoint（防止解密凭证发送至外部主机，请修改配置后重试）",
        ));
    }
    Ok(())
}

fn has_profile_overrides(sel: &ConnectionSelector) -> bool {
    sel.region.as_deref().is_some_and(|s| !s.trim().is_empty())
        || sel
            .endpoint
            .as_deref()
            .is_some_and(|s| !s.trim().is_empty())
        || sel
            .project_ref
            .as_deref()
            .is_some_and(|s| !s.trim().is_empty())
        || sel.extra.is_some()
}

fn requires_write_for_custom_endpoint(sel: &ConnectionSelector) -> bool {
    sel.profile_id.is_none()
        && sel
            .endpoint
            .as_deref()
            .is_some_and(|s| !s.trim().is_empty())
}

fn should_update_profile_test_status(sel: &ConnectionSelector, can_write: bool) -> bool {
    sel.profile_id.is_some() && !has_profile_overrides(sel) && can_write
}

async fn resolve_connection(
    state: &AppState,
    pid: i64,
    sel: &ConnectionSelector,
) -> ApiResult<MigrationConnectionConfig> {
    reject_saved_profile_endpoint_override(sel)?;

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

        let region_raw = sel
            .region
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string)
            .unwrap_or_else(|| row.get_str("region").unwrap_or_default());
        let region = validate_cloud_region(if region_raw.is_empty() {
            default_region_for(provider)
        } else {
            &region_raw
        })
        .map_err(|e| ApiError::bad_request(e.to_string()))?;
        let saved_endpoint = row
            .get_opt_str("endpoint")
            .ok()
            .flatten()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        if let Some(ref ep) = saved_endpoint {
            let default_host = provider.default_host(&region);
            validate_cloud_endpoint(
                Some(ep),
                &default_host,
                provider.allowed_endpoint_suffixes(),
            )
            .map_err(|e| ApiError::bad_request(e.to_string()))?;
        }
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
            endpoint: saved_endpoint,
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
    let region_raw = sel
        .region
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| default_region_for(provider));
    let region =
        validate_cloud_region(region_raw).map_err(|e| ApiError::bad_request(e.to_string()))?;
    let endpoint = sel
        .endpoint
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string);
    if let Some(ref ep) = endpoint {
        if ep.chars().count() > 256 {
            return Err(ApiError::bad_request("自定义 Endpoint 不能超过 256 个字符"));
        }
        let default_host = provider.default_host(&region);
        validate_cloud_endpoint(
            Some(ep),
            &default_host,
            provider.allowed_endpoint_suffixes(),
        )
        .map_err(|e| ApiError::bad_request(e.to_string()))?;
    }

    Ok(MigrationConnectionConfig {
        provider,
        region,
        endpoint,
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
    let can_write = user
        .has_project_perm(&state.db, pid, "task:write")
        .await
        .unwrap_or(false);
    let sel = ConnectionSelector {
        profile_id: Some(id),
        ..ConnectionSelector::default()
    };
    let conn = resolve_connection(&state, pid, &sel).await?;
    let now = now_iso();
    match test_connection(&conn).await {
        Ok(res) => {
            if can_write {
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
            }
            Ok(Json(serde_json::to_value(res)?))
        }
        Err(e) => {
            let msg = e.to_string();
            if can_write {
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
            }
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
    if requires_write_for_custom_endpoint(&body) {
        require_project_perm(&state.db, &user, pid, "task:write").await?;
    }
    let conn = resolve_connection(&state, pid, &body).await?;
    let can_write = user
        .has_project_perm(&state.db, pid, "task:write")
        .await
        .unwrap_or(false);
    match test_connection(&conn).await {
        Ok(res) => {
            if should_update_profile_test_status(&body, can_write) {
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
    if requires_write_for_custom_endpoint(&body.conn) {
        require_project_perm(&state.db, &user, pid, "task:write").await?;
    }
    let conn = resolve_connection(&state, pid, &body.conn).await?;

    let can_read_ds = user.has_project_perm(&state.db, pid, "datasource:read").await?;
    let can_read_cluster = user.has_project_perm(&state.db, pid, "cluster:read").await?;

    let locals = if can_read_ds {
        let denied_ds = crate::api::middleware::load_denied_resource_ids(
            &state.db,
            &user,
            pid,
            "datasource",
            "read",
        )
        .await?;
        load_project_local_datasources(&state, pid)
            .await?
            .into_iter()
            .filter(|d| !denied_ds.contains(&d.id))
            .collect()
    } else {
        Vec::new()
    };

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

    let resource_groups: Vec<Value> = if can_read_cluster {
        let rg_rows = state
            .db
            .fetch_all(
                "SELECT id, name, description FROM resource_groups WHERE project_id IS NULL OR project_id = ? ORDER BY id ASC",
                vec![pid.into()],
            )
            .await?;
        rg_rows
            .into_iter()
            .map(|r| {
                json!({
                    "id": r.get_i64("id").unwrap_or(0),
                    "name": r.get_str("name").unwrap_or_default(),
                    "description": r.get_opt_str("description").ok().flatten(),
                })
            })
            .collect()
    } else {
        Vec::new()
    };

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
    if requires_write_for_custom_endpoint(&body.conn) {
        require_project_perm(&state.db, &user, pid, "task:write").await?;
    }
    if body.external_ids.is_empty() {
        return Err(ApiError::bad_request("请至少选择一个待迁移任务"));
    }
    if body.external_ids.len() > 100 {
        return Err(ApiError::bad_request("单次最多预览转换 100 个任务"));
    }

    let can_read_ds = user.has_project_perm(&state.db, pid, "datasource:read").await?;
    if !can_read_ds && !body.ds_mapping.is_empty() {
        return Err(ApiError::forbidden(
            "缺少数据源读取权限 (datasource:read)，无法绑定项目本地数据源映射",
        ));
    }

    if let Some(rg_id) = body.resource_group_id {
        crate::api::middleware::verify_resource_group_accessible(&state.db, pid, rg_id).await?;
    }
    let conn = resolve_connection(&state, pid, &body.conn).await?;
    let locals = if can_read_ds {
        let denied_ds = crate::api::middleware::load_denied_resource_ids(
            &state.db,
            &user,
            pid,
            "datasource",
            "read",
        )
        .await?;
        load_project_local_datasources(&state, pid)
            .await?
            .into_iter()
            .filter(|d| !denied_ds.contains(&d.id))
            .collect()
    } else {
        Vec::new()
    };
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

struct ValidatedImportItem {
    external_id: Option<String>,
    provider_tag: String,
    name: String,
    description: Option<String>,
    sync_mode: String,
    task_type: String,
    source_engine: String,
    target_engine: String,
    source_ds_id: i64,
    target_ds_id: i64,
    resource_group_id: Option<i64>,
    cfg_json: String,
    sched_json: Option<String>,
    commit_msg: String,
}

fn validate_import_task_item(
    item: ImportTaskItemIn,
    batch_provider: Option<&str>,
    local_by_id: &HashMap<i64, LocalDataSourceInfo>,
    valid_rg_ids: &HashSet<i64>,
    default_rg_id: Option<i64>,
) -> Result<ValidatedImportItem, String> {
    let name = item.name.trim().to_string();
    if name.is_empty() || name.chars().count() > 160 {
        return Err("任务名称不能为空且不能超过 160 个字符".to_string());
    }
    if item.sync_mode != "realtime" && item.sync_mode != "offline" {
        return Err("sync_mode 必须是 realtime 或 offline".to_string());
    }

    let task_type = item
        .task_type
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
        .unwrap_or_else(|| {
            if item.sync_mode == "realtime" {
                "whole_db".to_string()
            } else {
                "single_table".to_string()
            }
        });
    let parsed_task_type: TaskType = serde_json::from_value(json!(&task_type)).map_err(|_| {
        format!(
            "无效的 task_type '{}'（允许：whole_db / single_table / sharding）",
            task_type
        )
    })?;

    let rg_id = match item.resource_group_id {
        Some(id) => {
            if !valid_rg_ids.contains(&id) {
                return Err(format!("资源组 #{} 不存在", id));
            }
            Some(id)
        }
        None => default_rg_id,
    };

    let src = local_by_id
        .get(&item.source_ds_id)
        .ok_or_else(|| format!("源数据源 #{} 不存在或不属于当前项目", item.source_ds_id))?;
    let tgt = local_by_id
        .get(&item.target_ds_id)
        .ok_or_else(|| format!("目标数据源 #{} 不存在或不属于当前项目", item.target_ds_id))?;

    if !DataSourceRole::parse_str(&src.allowed_role).can_be_source() {
        return Err(format!(
            "源数据源 '{}' 已限制为仅目标端 (target_only)",
            src.name
        ));
    }
    if !DataSourceRole::parse_str(&tgt.allowed_role).can_be_target() {
        return Err(format!(
            "目标数据源 '{}' 已限制为仅源端 (source_only)",
            tgt.name
        ));
    }

    let src_engine_enum: EngineType = serde_json::from_value(json!(&src.engine_type))
        .map_err(|_| format!("源数据源 '{}' 引擎类型 '{}' 无效", src.name, src.engine_type))?;
    let tgt_engine_enum: EngineType = serde_json::from_value(json!(&tgt.engine_type))
        .map_err(|_| format!("目标数据源 '{}' 引擎类型 '{}' 无效", tgt.name, tgt.engine_type))?;

    let (cfg_json, sched_json) = if item.sync_mode == "realtime" {
        let mut cfg: RealtimeTaskConfig = serde_json::from_value(item.config)
            .map_err(|e| format!("实时任务配置格式无效: {}", e))?;
        cfg.task_type = parsed_task_type;
        cfg.source.data_source_id = item.source_ds_id;
        cfg.source.engine_type = src_engine_enum;
        cfg.target.data_source_id = item.target_ds_id;
        cfg.target.engine_type = tgt_engine_enum;

        for &extra_id in &cfg.source.extra_data_source_ids {
            let Some(extra_ds) = local_by_id.get(&extra_id) else {
                return Err(format!("附加源数据源 #{} 不存在或不属于当前项目", extra_id));
            };
            if !DataSourceRole::parse_str(&extra_ds.allowed_role).can_be_source() {
                return Err(format!(
                    "附加源数据源 '{}' 已限制为仅目标端 (target_only)",
                    extra_ds.name
                ));
            }
        }

        if cfg.target.engine_type == EngineType::Doris
            && cfg.source.consistency == ConsistencySemantics::ExactlyOnce
        {
            let eff = EffectiveAdvancedParams::from_maps(&[
                &cfg.runtime.advanced_params,
                &cfg.target.advanced_params,
            ]);
            let gc_enabled = eff
                .doris_stream_load_props
                .get("group_commit")
                .map(|v| v.trim().to_ascii_lowercase())
                .is_some_and(|v| !v.is_empty() && v != "off_mode" && v != "false" && v != "0");
            if gc_enabled {
                return Err("Doris 2PC (exactly_once) 与 group_commit 不可同时启用".to_string());
            }
        }

        let cfg_s = serde_json::to_string(&cfg)
            .map_err(|e| format!("序列化实时任务配置失败: {}", e))?;
        if let Ok(cfg_val) = serde_json::to_value(&cfg) {
            crate::api::tasks::validate_config_sql_type_overrides(&cfg_val)?;
        }
        let sched_s = item
            .schedule
            .as_ref()
            .map(serde_json::to_string)
            .transpose()
            .map_err(|e| format!("序列化调度配置失败: {}", e))?;
        (cfg_s, sched_s)
    } else {
        let mut cfg: OfflineTaskConfig = serde_json::from_value(item.config)
            .map_err(|e| format!("离线任务配置格式无效: {}", e))?;
        cfg.source.data_source_id = item.source_ds_id;
        cfg.source.engine_type = src_engine_enum;
        cfg.target.data_source_id = item.target_ds_id;
        cfg.target.engine_type = tgt_engine_enum;

        let sched_s = match item.schedule {
            Some(v) => {
                let parsed_sched: OfflineScheduleConfig = serde_json::from_value(v)
                    .map_err(|e| format!("离线调度配置格式无效: {}", e))?;
                Some(
                    serde_json::to_string(&parsed_sched)
                        .map_err(|e| format!("序列化离线调度配置失败: {}", e))?,
                )
            }
            None => None,
        };
        let cfg_s = serde_json::to_string(&cfg)
            .map_err(|e| format!("序列化离线任务配置失败: {}", e))?;
        if let Ok(cfg_val) = serde_json::to_value(&cfg) {
            crate::api::tasks::validate_config_sql_type_overrides(&cfg_val)?;
        }
        (cfg_s, sched_s)
    };

    let provider_tag = item
        .provider
        .as_deref()
        .or(batch_provider)
        .unwrap_or("cloud")
        .to_string();
    let commit_msg: String = format!(
        "通过迁移助手导入（来源：{}，外部任务：{}）",
        MigrationProvider::parse_str(&provider_tag)
            .map(|p| p.display_name())
            .unwrap_or(&provider_tag),
        item.external_id.as_deref().unwrap_or("-")
    )
    .chars()
    .take(500)
    .collect();

    Ok(ValidatedImportItem {
        external_id: item.external_id,
        provider_tag,
        name,
        description: item.description,
        sync_mode: item.sync_mode,
        task_type,
        source_engine: src.engine_type.clone(),
        target_engine: tgt.engine_type.clone(),
        source_ds_id: item.source_ds_id,
        target_ds_id: item.target_ds_id,
        resource_group_id: rg_id,
        cfg_json,
        sched_json,
        commit_msg,
    })
}

fn validate_import_batch(
    tasks: Vec<ImportTaskItemIn>,
    batch_provider: Option<&str>,
    skip_errors: bool,
    local_by_id: &HashMap<i64, LocalDataSourceInfo>,
    valid_rg_ids: &HashSet<i64>,
    default_rg_id: Option<i64>,
) -> ApiResult<(Vec<ValidatedImportItem>, Vec<Value>)> {
    let mut validated = Vec::with_capacity(tasks.len());
    let mut skipped = Vec::new();
    for item in tasks {
        let ext_id = item.external_id.clone();
        let raw_name = item.name.trim().to_string();
        match validate_import_task_item(
            item,
            batch_provider,
            local_by_id,
            valid_rg_ids,
            default_rg_id,
        ) {
            Ok(v) => validated.push(v),
            Err(reason) => {
                if !skip_errors {
                    return Err(ApiError::bad_request(format!(
                        "任务「{}」导入校验失败: {}",
                        raw_name, reason
                    )));
                }
                skipped.push(json!({
                    "external_id": ext_id,
                    "name": raw_name,
                    "reason": reason,
                }));
            }
        }
    }
    Ok((validated, skipped))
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

    // Enforce per-datasource RBAC, PAT scope, and resource_acls (matching api/tasks.rs::create_task)
    // for every source_ds_id, target_ds_id, and extra_data_source_ids referenced in the import batch.
    let mut checked_ds_ids: HashSet<i64> = HashSet::new();
    for item in &body.tasks {
        for ds_id in [item.source_ds_id, item.target_ds_id] {
            if ds_id > 0 && checked_ds_ids.insert(ds_id) {
                crate::api::middleware::require_resource_perm(
                    &state.db,
                    &user,
                    pid,
                    "datasource",
                    ds_id,
                    "read",
                    "datasource:read",
                )
                .await?;
            }
        }
        if let Some(extras) = item
            .config
            .get("source")
            .and_then(|s| s.get("extra_data_source_ids"))
            .and_then(|v| v.as_array())
        {
            for ev in extras {
                if let Some(ds_id) = ev.as_i64().filter(|&id| id > 0) {
                    if checked_ds_ids.insert(ds_id) {
                        crate::api::middleware::require_resource_perm(
                            &state.db,
                            &user,
                            pid,
                            "datasource",
                            ds_id,
                            "read",
                            "datasource:read",
                        )
                        .await?;
                    }
                }
            }
        }
    }

    let rg_rows = state
        .db
        .fetch_all(
            "SELECT id, name FROM resource_groups WHERE project_id IS NULL OR project_id = ?",
            vec![pid.into()],
        )
        .await?;
    let mut valid_rg_ids: HashSet<i64> = HashSet::new();
    let mut default_rg_id: Option<i64> = None;
    for r in rg_rows {
        if let Ok(rg_id) = r.get_i64("id") {
            valid_rg_ids.insert(rg_id);
            if r.get_str("name").ok().as_deref() == Some("default") {
                default_rg_id = Some(rg_id);
            }
        }
    }

    // Pre-validate ALL items before any DB write so skip_errors=false fails atomically with 0 rows committed.
    let (validated_items, mut skipped) = validate_import_batch(
        body.tasks,
        body.provider.as_deref(),
        body.skip_errors,
        &local_by_id,
        &valid_rg_ids,
        default_rg_id,
    )?;

    let mut imported: Vec<Value> = Vec::new();
    let owners_json = serde_json::to_string(&vec![user.id])?;
    let alerts_json = "[]".to_string();

    for item in validated_items {
        let task_uid = format!("rcdc-{}", &uuid::Uuid::new_v4().simple().to_string()[..12]);
        let now = now_iso();

        let id = match state
            .db
            .insert_returning_id(
                "INSERT INTO sync_tasks \
                 (task_uid, project_id, name, description, sync_mode, task_type, config_mode, source_engine, target_engine, source_ds_id, target_ds_id, resource_group_id, status, is_submitted, current_version, owner_ids_json, config_json, schedule_json, alert_rule_ids_json, creator_id, creator_name, created_at, updated_at) \
                 VALUES (?, ?, ?, ?, ?, ?, 'form', ?, ?, ?, ?, ?, 'draft', 0, 1, ?, ?, ?, ?, ?, ?, ?, ?)",
                vec![
                    task_uid.clone().into(),
                    pid.into(),
                    item.name.clone().into(),
                    item.description.clone().into(),
                    item.sync_mode.clone().into(),
                    item.task_type.clone().into(),
                    item.source_engine.clone().into(),
                    item.target_engine.clone().into(),
                    item.source_ds_id.into(),
                    item.target_ds_id.into(),
                    item.resource_group_id.into(),
                    owners_json.clone().into(),
                    item.cfg_json.clone().into(),
                    item.sched_json.clone().into(),
                    alerts_json.clone().into(),
                    Some(user.id).into(),
                    Some(user.display_name.clone()).into(),
                    now.clone().into(),
                    now.clone().into(),
                ],
            )
            .await
        {
            Ok(id) => id,
            Err(e) => {
                if body.skip_errors {
                    skipped.push(json!({
                        "external_id": item.external_id,
                        "name": item.name,
                        "reason": format!("写入任务记录失败: {}", e),
                    }));
                    continue;
                }
                return Err(e.into());
            }
        };

        if let Err(e) = state
            .db
            .execute(
                "INSERT INTO sync_task_versions (task_id, version, source_ds_id, target_ds_id, config_json, schedule_json, commit_message, is_submitted, created_by, created_by_name, created_at) \
                 VALUES (?, 1, ?, ?, ?, ?, ?, 0, ?, ?, ?)",
                vec![
                    id.into(),
                    Some(item.source_ds_id).into(),
                    Some(item.target_ds_id).into(),
                    item.cfg_json.into(),
                    item.sched_json.into(),
                    item.commit_msg.into(),
                    Some(user.id).into(),
                    Some(user.display_name.clone()).into(),
                    now.into(),
                ],
            )
            .await
        {
            let _ = state
                .db
                .execute(
                    "DELETE FROM sync_tasks WHERE id = ? AND project_id = ?",
                    vec![id.into(), pid.into()],
                )
                .await;
            if body.skip_errors {
                skipped.push(json!({
                    "external_id": item.external_id,
                    "name": item.name,
                    "reason": format!("写入任务版本失败（已回滚孤儿任务）: {}", e),
                }));
                continue;
            }
            return Err(e.into());
        }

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
                "name": item.name,
                "sync_mode": item.sync_mode,
                "provider": item.provider_tag,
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

#[cfg(test)]
mod tests {
    use super::*;
    use rustcdc_protocol::{
        RealtimeSourceConfig, RealtimeTargetConfig, ReconcileConfig, RealtimeRuntimeConfig,
    };
    use std::collections::BTreeMap;

    fn sample_locals() -> HashMap<i64, LocalDataSourceInfo> {
        let mut m = HashMap::new();
        m.insert(
            1,
            LocalDataSourceInfo {
                id: 1,
                name: "src_mysql".into(),
                engine_type: "mysql".into(),
                allowed_role: "source_only".into(),
                host: "10.0.0.1".into(),
                port: 3306,
                database_name: "orders".into(),
            },
        );
        m.insert(
            2,
            LocalDataSourceInfo {
                id: 2,
                name: "tgt_doris".into(),
                engine_type: "doris".into(),
                allowed_role: "target_only".into(),
                host: "10.0.0.2".into(),
                port: 9030,
                database_name: "ods".into(),
            },
        );
        m.insert(
            3,
            LocalDataSourceInfo {
                id: 3,
                name: "extra_mysql".into(),
                engine_type: "mysql".into(),
                allowed_role: "both".into(),
                host: "10.0.0.3".into(),
                port: 3306,
                database_name: "orders2".into(),
            },
        );
        m.insert(
            4,
            LocalDataSourceInfo {
                id: 4,
                name: "tgt_mysql".into(),
                engine_type: "mysql".into(),
                allowed_role: "target_only".into(),
                host: "10.0.0.4".into(),
                port: 3306,
                database_name: "ods_mysql".into(),
            },
        );
        m
    }

    fn make_rt_config(
        consistency: ConsistencySemantics,
        target_adv: BTreeMap<String, String>,
        extra_ds: Vec<i64>,
    ) -> Value {
        let cfg = RealtimeTaskConfig {
            task_type: TaskType::WholeDb,
            source: RealtimeSourceConfig {
                engine_type: EngineType::Postgres, // intentionally wrong to test sync
                data_source_id: 999,               // intentionally wrong to test sync
                extra_data_source_ids: extra_ds,
                scope_mode: rustcdc_protocol::TableScopeMode::SelectedDatabases,
                database_rules: Vec::new(),
                selected_tables: Vec::new(),
                read_mode: rustcdc_protocol::ReadMode::FullAndIncremental,
                startup_position: rustcdc_protocol::StartupPosition::default(),
                consistency,
                filtered_ops: Vec::new(),
                timezone: "Asia/Shanghai".into(),
                sync_ghost_temp_tables: false,
                snapshot_fetch_size: 10_000,
                doris_incremental: None,
                advanced_params: BTreeMap::new(),
            },
            target: RealtimeTargetConfig {
                engine_type: EngineType::Kafka, // intentionally wrong to test sync
                data_source_id: 888,            // intentionally wrong to test sync
                write_mode: rustcdc_protocol::WriteMode::Upsert,
                db_match_strategy: rustcdc_protocol::NameMatchStrategy::SameAsSource,
                custom_db_name: None,
                table_match_strategy: rustcdc_protocol::NameMatchStrategy::SameAsSource,
                custom_table_template: None,
                case_strategy: rustcdc_protocol::CaseStrategy::KeepSource,
                system_metadata: rustcdc_protocol::SystemMetadataConfig::default(),
                table_overrides: Vec::new(),
                field_mappings: Vec::new(),
                advanced_params: target_adv,
            },
            reconcile: ReconcileConfig::default(),
            runtime: RealtimeRuntimeConfig::default(),
        };
        serde_json::to_value(cfg).unwrap()
    }

    #[test]
    fn mig01_rejects_saved_profile_endpoint_override_and_gates_status_update() {
        let with_ep = ConnectionSelector {
            profile_id: Some(7),
            endpoint: Some("https://evil.example.com".into()),
            ..ConnectionSelector::default()
        };
        assert!(reject_saved_profile_endpoint_override(&with_ep).is_err());

        let clean_profile = ConnectionSelector {
            profile_id: Some(7),
            ..ConnectionSelector::default()
        };
        assert!(reject_saved_profile_endpoint_override(&clean_profile).is_ok());
        assert!(should_update_profile_test_status(&clean_profile, true));
        assert!(!should_update_profile_test_status(&clean_profile, false));

        let with_region_override = ConnectionSelector {
            profile_id: Some(7),
            region: Some("ap-beijing".into()),
            ..ConnectionSelector::default()
        };
        assert!(!should_update_profile_test_status(&with_region_override, true));

        let adhoc_custom_ep = ConnectionSelector {
            endpoint: Some("https://wedata.tencentcloudapi.com".into()),
            ..ConnectionSelector::default()
        };
        assert!(requires_write_for_custom_endpoint(&adhoc_custom_ep));
    }

    #[test]
    fn mig21_profile_field_length_and_security_validation() {
        assert!(validate_profile_fields(
            &"a".repeat(121),
            "ap-shanghai",
            None,
            "proj1",
            MigrationProvider::TencentWedata
        )
        .is_err());
        assert!(validate_profile_fields(
            "ok",
            &"a".repeat(65),
            None,
            "proj1",
            MigrationProvider::TencentWedata
        )
        .is_err());
        assert!(validate_profile_fields(
            "ok",
            "ap-shanghai",
            Some(&format!("https://{}.tencentcloudapi.com", "a".repeat(250))),
            "proj1",
            MigrationProvider::TencentWedata
        )
        .is_err());
        assert!(validate_profile_fields(
            "ok",
            "ap-shanghai",
            None,
            &"p".repeat(129),
            MigrationProvider::TencentWedata
        )
        .is_err());
        let (reg, ep) = validate_profile_fields(
            "prod-wd",
            "AP-Shanghai",
            Some("HTTPS://WeData.TencentCloudAPI.com:443/"),
            "proj1",
            MigrationProvider::TencentWedata,
        )
        .unwrap();
        assert_eq!(reg, "ap-shanghai");
        assert_eq!(ep.as_deref(), Some("https://wedata.tencentcloudapi.com"));
    }

    #[test]
    fn mig12_prevalidation_syncs_config_checks_extra_ds_rg_and_group_commit() {
        let locals = sample_locals();
        let valid_rgs: HashSet<i64> = [1].into_iter().collect();

        // 1. Valid item syncs data_source_id/engine_type and truncates long commit_msg to <= 500 chars
        let mut off_gc = BTreeMap::new();
        off_gc.insert("sink.properties.group_commit".into(), "off_mode".into());
        let ok_item = ImportTaskItemIn {
            external_id: Some("x".repeat(600)),
            provider: Some("tencent_wedata".into()),
            name: "valid_sync".into(),
            description: None,
            sync_mode: "realtime".into(),
            task_type: Some("whole_db".into()),
            source_ds_id: 1,
            target_ds_id: 2,
            resource_group_id: Some(1),
            config: make_rt_config(ConsistencySemantics::ExactlyOnce, off_gc, vec![3]),
            schedule: None,
        };
        let validated =
            validate_import_task_item(ok_item, None, &locals, &valid_rgs, Some(1)).unwrap();
        assert!(validated.commit_msg.chars().count() <= 500);
        let parsed: RealtimeTaskConfig = serde_json::from_str(&validated.cfg_json).unwrap();
        assert_eq!(parsed.source.data_source_id, 1);
        assert_eq!(parsed.source.engine_type, EngineType::Mysql);
        assert_eq!(parsed.target.data_source_id, 2);
        assert_eq!(parsed.target.engine_type, EngineType::Doris);

        // 2. Doris + exactly_once + group_commit=async_mode MUST fail
        let mut on_gc = BTreeMap::new();
        on_gc.insert("sink.properties.group_commit".into(), "async_mode".into());
        let bad_gc = ImportTaskItemIn {
            external_id: Some("e2".into()),
            provider: None,
            name: "bad_gc".into(),
            description: None,
            sync_mode: "realtime".into(),
            task_type: Some("whole_db".into()),
            source_ds_id: 1,
            target_ds_id: 2,
            resource_group_id: Some(1),
            config: make_rt_config(ConsistencySemantics::ExactlyOnce, on_gc.clone(), vec![]),
            schedule: None,
        };
        assert!(validate_import_task_item(bad_gc, None, &locals, &valid_rgs, Some(1)).is_err());

        // 3. Non-Doris target (MySQL #4) with exactly_once + group_commit param is NOT blocked
        let non_doris = ImportTaskItemIn {
            external_id: Some("e3".into()),
            provider: None,
            name: "non_doris".into(),
            description: None,
            sync_mode: "realtime".into(),
            task_type: Some("whole_db".into()),
            source_ds_id: 1,
            target_ds_id: 4,
            resource_group_id: Some(1),
            config: make_rt_config(ConsistencySemantics::ExactlyOnce, on_gc, vec![]),
            schedule: None,
        };
        assert!(validate_import_task_item(non_doris, None, &locals, &valid_rgs, Some(1)).is_ok());

        // 4. extra_data_source_ids with foreign ID or target_only ID MUST fail
        let foreign_extra = ImportTaskItemIn {
            external_id: None,
            provider: None,
            name: "bad_extra".into(),
            description: None,
            sync_mode: "realtime".into(),
            task_type: None,
            source_ds_id: 1,
            target_ds_id: 2,
            resource_group_id: Some(1),
            config: make_rt_config(ConsistencySemantics::AtLeastOnce, BTreeMap::new(), vec![99]),
            schedule: None,
        };
        assert!(
            validate_import_task_item(foreign_extra, None, &locals, &valid_rgs, Some(1)).is_err()
        );

        let target_only_extra = ImportTaskItemIn {
            external_id: None,
            provider: None,
            name: "bad_extra_role".into(),
            description: None,
            sync_mode: "realtime".into(),
            task_type: None,
            source_ds_id: 1,
            target_ds_id: 2,
            resource_group_id: Some(1),
            config: make_rt_config(ConsistencySemantics::AtLeastOnce, BTreeMap::new(), vec![2]),
            schedule: None,
        };
        assert!(validate_import_task_item(
            target_only_extra,
            None,
            &locals,
            &valid_rgs,
            Some(1)
        )
        .is_err());

        // 5. Invalid resource_group_id, name > 160, invalid task_type, bad config JSON fail
        let bad_rg = ImportTaskItemIn {
            external_id: None,
            provider: None,
            name: "bad_rg".into(),
            description: None,
            sync_mode: "realtime".into(),
            task_type: None,
            source_ds_id: 1,
            target_ds_id: 2,
            resource_group_id: Some(999),
            config: make_rt_config(ConsistencySemantics::AtLeastOnce, BTreeMap::new(), vec![]),
            schedule: None,
        };
        assert!(validate_import_task_item(bad_rg, None, &locals, &valid_rgs, Some(1)).is_err());

        // 6. Batch pre-validation: skip_errors=false rejects entire batch atomically when #2 is invalid
        let good1 = ImportTaskItemIn {
            external_id: Some("g1".into()),
            provider: None,
            name: "good1".into(),
            description: None,
            sync_mode: "realtime".into(),
            task_type: Some("whole_db".into()),
            source_ds_id: 1,
            target_ds_id: 2,
            resource_group_id: Some(1),
            config: make_rt_config(ConsistencySemantics::AtLeastOnce, BTreeMap::new(), vec![]),
            schedule: None,
        };
        let bad2 = ImportTaskItemIn {
            external_id: Some("b2".into()),
            provider: None,
            name: "a".repeat(161),
            description: None,
            sync_mode: "realtime".into(),
            task_type: Some("invalid_type".into()),
            source_ds_id: 1,
            target_ds_id: 2,
            resource_group_id: Some(1),
            config: json!({"not": "valid"}),
            schedule: None,
        };
        assert!(validate_import_batch(
            vec![good1, bad2],
            None,
            false,
            &locals,
            &valid_rgs,
            Some(1)
        )
        .is_err());
    }
}
