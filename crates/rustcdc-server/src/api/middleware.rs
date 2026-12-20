use crate::crypto::CryptoService;
use crate::db::{now_iso, MetaDb};
use crate::domain::rbac::AuthUser;
use crate::error::{ApiError, ApiResult};
use crate::AppState;
use axum::{
    extract::{FromRequestParts, Request},
    http::{request::Parts, HeaderMap},
};
use chrono::Utc;
use flate2::read::GzDecoder;
use rustcdc_protocol::{
    verify_request, DEFAULT_MAX_CLOCK_SKEW_SECS, HEADER_NODE_KEY, HEADER_NONCE, HEADER_SIGNATURE,
    HEADER_TIMESTAMP,
};
use serde::de::DeserializeOwned;
use std::collections::{HashSet, VecDeque};
use std::io::Read;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const MAX_NONCE_CACHE_ENTRIES: usize = 50_000;
const MAX_GZIP_DECOMPRESSED_BYTES: u64 = 32 * 1024 * 1024; // 32 MiB

#[derive(Default)]
struct NonceReplayState {
    seen: HashSet<String>,
    order: VecDeque<(Instant, String)>,
}

#[derive(Clone, Default)]
pub struct NonceReplayCache {
    inner: Arc<Mutex<NonceReplayState>>,
}

impl NonceReplayCache {
    pub fn check_and_insert(&self, node_key: &str, nonce: &str) -> bool {
        let mut state = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let now = Instant::now();
        let ttl = Duration::from_secs((DEFAULT_MAX_CLOCK_SKEW_SECS as u64).saturating_mul(2));
        while let Some((ts, _)) = state.order.front() {
            if now.duration_since(*ts) >= ttl {
                if let Some((_, old_key)) = state.order.pop_front() {
                    state.seen.remove(&old_key);
                }
            } else {
                break;
            }
        }
        let composite = format!("{}:{}", node_key, nonce);
        if state.seen.contains(&composite) {
            return false;
        }
        while state.seen.len() >= MAX_NONCE_CACHE_ENTRIES {
            if let Some((_, old_key)) = state.order.pop_front() {
                state.seen.remove(&old_key);
            } else {
                break;
            }
        }
        state.seen.insert(composite.clone());
        state.order.push_back((now, composite));
        true
    }
}

pub fn extract_client_ip(headers: &HeaderMap) -> Option<String> {
    headers
        .get("x-forwarded-for")
        .or_else(|| headers.get("x-real-ip"))
        .and_then(|v| v.to_str().ok())
        .map(|s| s.split(',').next().unwrap_or(s).trim().to_string())
}

impl FromRequestParts<AppState> for AuthUser {
    type Rejection = ApiError;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &AppState,
    ) -> Result<Self, Self::Rejection> {
        let auth_header = parts
            .headers
            .get(axum::http::header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .ok_or_else(|| ApiError::unauthorized("缺少认证令牌"))?;

        let token = auth_header
            .strip_prefix("Bearer ")
            .or_else(|| auth_header.strip_prefix("bearer "))
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| ApiError::unauthorized("无效的 Authorization 头格式"))?;

        if token.starts_with("rcdc_pat_") {
            authenticate_api_token(&state.db, token).await
        } else {
            authenticate_jwt(&state.db, &state.crypto, token).await
        }
    }
}

async fn authenticate_jwt(
    db: &MetaDb,
    crypto: &CryptoService,
    token: &str,
) -> ApiResult<AuthUser> {
    let claims = crypto
        .verify_access_token(token)
        .map_err(|_| ApiError::unauthorized("登录凭证无效或已过期，请重新登录"))?;
    load_auth_user_inner(db, claims.sub, false, None, None).await
}

async fn authenticate_api_token(db: &MetaDb, raw_token: &str) -> ApiResult<AuthUser> {
    let hash = CryptoService::sha256_hex(raw_token);
    let row = db
        .fetch_optional(
            "SELECT id, user_id, project_id, scopes_json, expires_at, revoked_at FROM api_tokens WHERE token_hash = ?",
            vec![hash.into()],
        )
        .await?
        .ok_or_else(|| ApiError::unauthorized("无效的 API Token"))?;

    if row.get_opt_str("revoked_at")?.is_some() {
        return Err(ApiError::unauthorized("API Token 已被吊销"));
    }
    let now = now_iso();
    if let Some(exp) = row.get_opt_str("expires_at")? {
        if exp < now {
            return Err(ApiError::unauthorized("API Token 已过期"));
        }
    }
    let tok_id = row.get_i64("id")?;
    let user_id = row.get_i64("user_id")?;
    let project_id = row.get_opt_i64("project_id")?;
    let scopes: Vec<String> =
        serde_json::from_str(&row.get_str("scopes_json")?).unwrap_or_default();
    // Always fail-closed: an empty or malformed scopes_json produces Some(empty set)
    // granting zero permissions rather than None (unrestricted session).
    let scopes_set: Option<HashSet<String>> = Some(
        scopes
            .into_iter()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect(),
    );
    let _ = db
        .execute(
            "UPDATE api_tokens SET last_used_at = ? WHERE id = ?",
            vec![now.into(), tok_id.into()],
        )
        .await;
    load_auth_user_inner(db, user_id, true, project_id, scopes_set).await
}

pub async fn load_auth_user(
    db: &MetaDb,
    user_id: i64,
    token_project_id: Option<i64>,
    token_scopes: Option<HashSet<String>>,
) -> ApiResult<AuthUser> {
    load_auth_user_inner(db, user_id, false, token_project_id, token_scopes).await
}

async fn load_auth_user_inner(
    db: &MetaDb,
    user_id: i64,
    is_api_token: bool,
    token_project_id: Option<i64>,
    token_scopes: Option<HashSet<String>>,
) -> ApiResult<AuthUser> {
    let row = db
        .fetch_optional(
            "SELECT id, username, display_name, email, status, is_super_admin FROM users WHERE id = ?",
            vec![user_id.into()],
        )
        .await?
        .ok_or_else(|| ApiError::unauthorized("用户不存在"))?;

    if row.get_str("status")? != "active" {
        return Err(ApiError::forbidden("账号已被禁用或锁定"));
    }

    let role_rows = db
        .fetch_all(
            "SELECT r.permissions_json FROM user_system_roles usr \
             JOIN roles r ON r.id = usr.role_id WHERE usr.user_id = ?",
            vec![user_id.into()],
        )
        .await?;
    let mut sys_perms = HashSet::new();
    for rr in role_rows {
        if let Ok(raw) = rr.get_str("permissions_json") {
            if let Ok(list) = serde_json::from_str::<Vec<String>>(&raw) {
                for p in list {
                    sys_perms.insert(p);
                }
            }
        }
    }

    Ok(AuthUser {
        id: row.get_i64("id")?,
        username: row.get_str("username")?,
        display_name: row.get_str("display_name")?,
        email: row.get_opt_str("email")?,
        is_super_admin: row.get_bool("is_super_admin")?,
        system_permissions: sys_perms,
        is_api_token,
        token_project_id,
        token_scopes,
    })
}

pub fn require_system_perm(user: &AuthUser, perm: &str) -> ApiResult<()> {
    if user.has_system_perm(perm) {
        Ok(())
    } else {
        Err(ApiError::forbidden(format!("缺少系统权限: {}", perm)))
    }
}

/// Checks `cluster:read` permission: allows system-level `cluster:read` OR (for non-project-scoped
/// sessions/tokens whose scopes permit `cluster:read`) any active project role granting `cluster:read`.
pub async fn require_cluster_read_perm(db: &MetaDb, user: &AuthUser) -> ApiResult<()> {
    if user.has_system_perm("cluster:read") {
        return Ok(());
    }
    if user.token_project_id.is_some() {
        return Err(ApiError::forbidden("缺少系统权限: cluster:read"));
    }
    if let Some(scopes) = &user.token_scopes {
        if !scopes.contains(crate::domain::rbac::PERM_ALL) && !scopes.contains("cluster:read") {
            return Err(ApiError::forbidden("API Token 缺少权限范围: cluster:read"));
        }
    }
    let rows = db
        .fetch_all(
            "SELECT r.permissions_json FROM project_members pm \
             JOIN roles r ON r.id = pm.role_id WHERE pm.user_id = ?",
            vec![user.id.into()],
        )
        .await?;
    for r in rows {
        let perms: Vec<String> = serde_json::from_str(&r.get_str("permissions_json")?)
            .unwrap_or_default();
        if perms
            .iter()
            .any(|p| p == crate::domain::rbac::PERM_ALL || p == "cluster:read")
        {
            return Ok(());
        }
    }
    Err(ApiError::forbidden("缺少集群查看权限: cluster:read"))
}

pub async fn require_project_perm(
    db: &MetaDb,
    user: &AuthUser,
    project_id: i64,
    perm: &str,
) -> ApiResult<()> {
    if user.has_project_perm(db, project_id, perm).await? {
        Ok(())
    } else {
        Err(ApiError::forbidden(format!(
            "缺少项目 #{} 的权限: {}",
            project_id, perm
        )))
    }
}

/// Evaluates fine-grained resource-level ACL (`resource_acls`) layered over project RBAC:
/// 1. PAT `token_project_id` and `token_scopes` restrictions are ALWAYS enforced first.
/// 2. `is_super_admin` passes (subject to PAT restrictions above).
/// 3. Explicit `deny` ACL for `(project_id, resource_type, resource_id, user.id)` matching `action` rejects.
/// 4. Explicit `allow` ACL matching `action` grants access even if project role lacks `fallback_perm`.
/// 5. Otherwise falls back to standard `require_project_perm`.
pub async fn require_resource_perm(
    db: &MetaDb,
    user: &AuthUser,
    project_id: i64,
    resource_type: &str,
    resource_id: i64,
    action: &str, // "read" | "write" | "operate"
    fallback_perm: &str,
) -> ApiResult<()> {
    if let Some(bound_pid) = user.token_project_id {
        if bound_pid != project_id {
            return Err(ApiError::forbidden(format!(
                "API Token 仅限访问项目 #{}",
                bound_pid
            )));
        }
    }
    if let Some(scopes) = &user.token_scopes {
        if !scopes.contains(crate::domain::rbac::PERM_ALL) && !scopes.contains(fallback_perm) {
            return Err(ApiError::forbidden(format!(
                "API Token 缺少权限范围: {}",
                fallback_perm
            )));
        }
    }
    if user.is_super_admin {
        return Ok(());
    }
    let acl_row = db
        .fetch_optional(
            "SELECT effect, actions_json FROM resource_acls \
             WHERE project_id = ? AND resource_type = ? AND resource_id = ? AND user_id = ?",
            vec![
                project_id.into(),
                resource_type.into(),
                resource_id.into(),
                user.id.into(),
            ],
        )
        .await?;
    if let Some(row) = acl_row {
        let effect = row.get_str("effect")?;
        let actions: Vec<String> =
            serde_json::from_str(&row.get_str("actions_json")?).unwrap_or_default();
        let matched = actions.iter().any(|a| a == "*" || a == action);
        if matched {
            if effect == "deny" {
                return Err(ApiError::forbidden(format!(
                    "细粒度 ACL 策略拒绝访问 {} #{} ({})",
                    resource_type, resource_id, action
                )));
            }
            if effect == "allow" {
                return Ok(());
            }
        }
    }
    require_project_perm(db, user, project_id, fallback_perm).await
}

/// Ensures `rg_id` exists and belongs either globally (`project_id IS NULL`) or to `project_id`.
pub async fn verify_resource_group_accessible(
    db: &MetaDb,
    project_id: i64,
    rg_id: i64,
) -> ApiResult<()> {
    let row = db
        .fetch_optional(
            "SELECT project_id FROM resource_groups WHERE id = ?",
            vec![rg_id.into()],
        )
        .await?
        .ok_or_else(|| ApiError::bad_request(format!("指定的资源组 #{} 不存在", rg_id)))?;
    if let Some(owner_pid) = row.get_opt_i64("project_id")? {
        if owner_pid != project_id {
            return Err(ApiError::forbidden(format!(
                "无权在项目 #{} 中使用其他项目的专属资源组 #{}",
                project_id, rg_id
            )));
        }
    }
    Ok(())
}

/// Returns `Ok(None)` when caller has unrestricted system-wide `cluster:read` visibility,
/// or `Ok(Some(ids))` containing global + caller-accessible project resource group IDs.
pub async fn accessible_resource_group_ids(
    db: &MetaDb,
    user: &AuthUser,
) -> ApiResult<Option<HashSet<i64>>> {
    if user.has_system_perm("cluster:read") {
        return Ok(None);
    }
    let rows = if let Some(tpid) = user.token_project_id {
        db.fetch_all(
            "SELECT id FROM resource_groups WHERE project_id IS NULL OR project_id = ?",
            vec![tpid.into()],
        )
        .await?
    } else {
        db.fetch_all(
            "SELECT id FROM resource_groups \
             WHERE project_id IS NULL \
                OR project_id IN (SELECT project_id FROM project_members WHERE user_id = ?)",
            vec![user.id.into()],
        )
        .await?
    };
    let mut ids = HashSet::with_capacity(rows.len());
    for r in rows {
        if let Ok(id) = r.get_i64("id") {
            ids.insert(id);
        }
    }
    Ok(Some(ids))
}

/// Loads all resource IDs explicitly denied for `(project_id, resource_type, user, action)`
/// via `resource_acls` so list/export/overview/lineage endpoints never leak denied items.
pub async fn load_denied_resource_ids(
    db: &MetaDb,
    user: &AuthUser,
    project_id: i64,
    resource_type: &str,
    action: &str,
) -> ApiResult<HashSet<i64>> {
    if user.is_effective_super_admin() {
        return Ok(HashSet::new());
    }
    let rows = db
        .fetch_all(
            "SELECT resource_id, actions_json FROM resource_acls \
             WHERE project_id = ? AND resource_type = ? AND user_id = ? AND effect = 'deny'",
            vec![project_id.into(), resource_type.into(), user.id.into()],
        )
        .await?;
    let mut denied = HashSet::new();
    for row in rows {
        let rid = row.get_i64("resource_id")?;
        let actions: Vec<String> =
            serde_json::from_str(&row.get_str("actions_json")?).unwrap_or_default();
        if actions.iter().any(|a| a == "*" || a == action) {
            denied.insert(rid);
        }
    }
    Ok(denied)
}

#[derive(Debug, Clone)]
pub struct AuthenticatedAgentNode {
    pub id: i64,
    pub resource_group_id: i64,
    pub name: String,
    pub node_key: String,
    pub node_secret: String,
    pub status: String,
}

/// Verifies signed HMAC-SHA256 Agent requests (preserving raw possibly-GZIP body for signature verification)
/// and returns the authenticated node along with the decompressed JSON body bytes.
pub async fn verify_agent_request(
    state: &AppState,
    req: Request,
) -> ApiResult<(AuthenticatedAgentNode, Vec<u8>)> {
    let method = req.method().as_str().to_string();
    let orig_uri = req
        .extensions()
        .get::<axum::extract::OriginalUri>()
        .map(|o| o.0.clone())
        .unwrap_or_else(|| req.uri().clone());
    let path_and_query = orig_uri
        .path_and_query()
        .map(|pq| pq.as_str().to_string())
        .unwrap_or_else(|| orig_uri.path().to_string());
    let headers = req.headers().clone();

    let node_key = headers
        .get(HEADER_NODE_KEY)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| ApiError::unauthorized("Missing agent node key header"))?
        .to_string();
    let ts: i64 = headers
        .get(HEADER_TIMESTAMP)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<i64>().ok())
        .ok_or_else(|| ApiError::unauthorized("Invalid agent timestamp header"))?;
    let nonce = headers
        .get(HEADER_NONCE)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| ApiError::unauthorized("Missing agent nonce header"))?
        .to_string();
    let sig = headers
        .get(HEADER_SIGNATURE)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| ApiError::unauthorized("Missing agent signature header"))?
        .to_string();

    let now_ts = Utc::now().timestamp();
    if now_ts.abs_diff(ts) > DEFAULT_MAX_CLOCK_SKEW_SECS as u64 {
        return Err(ApiError::unauthorized(
            "Agent request timestamp outside allowed clock skew window",
        ));
    }

    // Validate node existence & status BEFORE buffering up to 16 MiB of request body
    let row = state
        .db
        .fetch_optional(
            "SELECT id, resource_group_id, name, node_key, node_secret_encrypted, status FROM agent_nodes WHERE node_key = ?",
            vec![node_key.clone().into()],
        )
        .await?
        .ok_or_else(|| ApiError::unauthorized("Unknown RustCDC agent node_key"))?;

    let status = row.get_str("status")?;
    if status == "disabled" {
        return Err(ApiError::forbidden("Agent node is disabled"));
    }

    let secret_enc = row.get_str("node_secret_encrypted")?;
    let secret = state
        .crypto
        .decrypt_secret(&secret_enc)
        .map_err(|e| ApiError::internal(format!("failed to decrypt node secret: {}", e)))?;

    let raw_body = axum::body::to_bytes(req.into_body(), 16 * 1024 * 1024)
        .await
        .map_err(|e| ApiError::bad_request(format!("failed to read agent body: {}", e)))?;

    verify_request(
        &secret,
        &method,
        &path_and_query,
        ts,
        &nonce,
        &raw_body,
        &sig,
        now_ts,
        DEFAULT_MAX_CLOCK_SKEW_SECS,
    )
    .map_err(|e| ApiError::unauthorized(format!("Agent HMAC verification failed: {}", e)))?;

    if !state.nonce_cache.check_and_insert(&node_key, &nonce) {
        return Err(ApiError::unauthorized("Duplicate nonce replay rejected"));
    }

    let is_gzip = headers
        .get(axum::http::header::CONTENT_ENCODING)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|enc| enc.to_ascii_lowercase().contains("gzip"));

    let decoded_body = if is_gzip && !raw_body.is_empty() {
        let compressed = raw_body;
        tokio::task::spawn_blocking(move || -> std::result::Result<Vec<u8>, String> {
            let decoder = GzDecoder::new(&compressed[..]);
            let mut limited = decoder.take(MAX_GZIP_DECOMPRESSED_BYTES + 1);
            let mut out = Vec::new();
            limited
                .read_to_end(&mut out)
                .map_err(|e| format!("invalid gzip payload: {}", e))?;
            if out.len() as u64 > MAX_GZIP_DECOMPRESSED_BYTES {
                return Err("decompressed gzip payload exceeds 32 MiB limit".to_string());
            }
            Ok(out)
        })
        .await
        .map_err(|e| ApiError::internal(format!("gzip decode worker failed: {}", e)))?
        .map_err(ApiError::bad_request)?
    } else {
        raw_body.to_vec()
    };

    Ok((
        AuthenticatedAgentNode {
            id: row.get_i64("id")?,
            resource_group_id: row.get_i64("resource_group_id")?,
            name: row.get_str("name")?,
            node_key,
            node_secret: secret,
            status,
        },
        decoded_body,
    ))
}

pub fn parse_json_body<T: DeserializeOwned>(bytes: &[u8]) -> ApiResult<T> {
    serde_json::from_slice(bytes)
        .map_err(|e| ApiError::unprocessable(format!("JSON 解析失败: {}", e)))
}
