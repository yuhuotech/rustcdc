use crate::api::middleware::{extract_client_ip, load_auth_user};
use crate::crypto::CryptoService;
use crate::db::{iso_after_secs, now_iso};
use crate::domain::rbac::AuthUser;
use crate::error::{ApiError, ApiResult};
use crate::services::audit::record_audit;
use crate::AppState;
use axum::{
    extract::State,
    http::HeaderMap,
    routing::{get, post, put},
    Json, Router,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::sync::OnceLock;
use tokio::sync::Mutex;

static INITIAL_SETUP_LOCK: OnceLock<Mutex<()>> = OnceLock::new();

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/status", get(auth_status))
        .route("/setup", post(initial_setup))
        .route("/login", post(login))
        .route("/refresh", post(refresh_token))
        .route("/logout", post(logout))
        .route("/me", get(get_me))
        .route("/password", put(change_password))
}

async fn auth_status(State(state): State<AppState>) -> ApiResult<Json<Value>> {
    let cnt = state
        .db
        .fetch_count("SELECT COUNT(*) AS cnt FROM users", vec![])
        .await?;
    let schema_version = state
        .db
        .list_migrations()
        .await
        .ok()
        .and_then(|m| m.current_version);
    Ok(Json(json!({
        "setup_required": false,
        "installed": true,
        "initialized": cnt > 0,
        "version": env!("CARGO_PKG_VERSION"),
        "db_dialect": state.db.dialect().as_str(),
        "schema_version": schema_version,
    })))
}

#[derive(Deserialize)]
struct SetupIn {
    username: String,
    password: String,
    display_name: Option<String>,
    email: Option<String>,
}

async fn initial_setup(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<SetupIn>,
) -> ApiResult<Json<Value>> {
    let _setup_guard = INITIAL_SETUP_LOCK.get_or_init(|| Mutex::new(())).lock().await;
    let cnt = state
        .db
        .fetch_count("SELECT COUNT(*) AS cnt FROM users", vec![])
        .await?;
    if cnt > 0 {
        return Err(ApiError::conflict("系统已完成初始化，禁止重复执行首次引导"));
    }
    let username = body.username.trim();
    if username.len() < 3 || username.len() > 64 {
        return Err(ApiError::bad_request("用户名长度应为 3~64 个字符"));
    }
    if body.password.len() < 6 {
        return Err(ApiError::bad_request("密码长度至少为 6 位"));
    }
    let display_name = body
        .display_name
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(username)
        .to_string();
    let hash = state
        .crypto
        .hash_password_async(body.password.clone())
        .await?;
    let now = now_iso();
    let uid = state
        .db
        .insert_returning_id(
            "INSERT INTO users (username, email, display_name, password_hash, status, is_super_admin, created_at, updated_at) \
             VALUES (?, ?, ?, ?, 'active', 1, ?, ?)",
            vec![
                username.into(),
                body.email.clone().into(),
                display_name.clone().into(),
                hash.into(),
                now.clone().into(),
                now.clone().into(),
            ],
        )
        .await?;

    // Bind admin to default project
    if let Some(proj) = state
        .db
        .fetch_optional("SELECT id FROM projects WHERE code = 'default'", vec![])
        .await?
    {
        let pid = proj.get_i64("id")?;
        if let Some(role) = state
            .db
            .fetch_optional("SELECT id FROM roles WHERE code = 'project_admin'", vec![])
            .await?
        {
            let rid = role.get_i64("id")?;
            let _ = state
                .db
                .execute(
                    "INSERT INTO project_members (project_id, user_id, role_id, created_at, updated_at) VALUES (?, ?, ?, ?, ?)",
                    vec![pid.into(), uid.into(), rid.into(), now.clone().into(), now.clone().into()],
                )
                .await;
        }
    }

    let ip = extract_client_ip(&headers);
    record_audit(
        &state.db,
        None,
        Some(uid),
        Some(username),
        ip.as_deref(),
        "system.setup",
        "user",
        Some(uid),
        json!({ "username": username }),
    )
    .await;

    let tokens = issue_session(&state, uid, username, true, &headers).await?;
    Ok(Json(json!({
        "ok": true,
        "access_token": tokens.access_token,
        "refresh_token": tokens.refresh_token,
        "expires_in": state.crypto.access_token_ttl_secs,
        "user": {
            "id": uid,
            "username": username,
            "display_name": display_name,
            "email": body.email,
            "is_super_admin": true,
        }
    })))
}

#[derive(Deserialize)]
struct LoginIn {
    username: String,
    password: String,
}

#[derive(Serialize)]
pub(crate) struct SessionTokens {
    pub(crate) access_token: String,
    pub(crate) refresh_token: String,
}

pub(crate) async fn issue_session(
    state: &AppState,
    user_id: i64,
    username: &str,
    is_super_admin: bool,
    headers: &HeaderMap,
) -> ApiResult<SessionTokens> {
    let access_token = state
        .crypto
        .issue_access_token(user_id, username, is_super_admin)?;
    let refresh_raw = CryptoService::generate_random_token("rcdc_rt_", 32);
    let refresh_hash = CryptoService::sha256_hex(&refresh_raw);
    let ua = headers
        .get(axum::http::header::USER_AGENT)
        .and_then(|v| v.to_str().ok())
        .map(|s| s.chars().take(250).collect::<String>());
    let ip = extract_client_ip(headers);
    let now = now_iso();
    let exp = iso_after_secs(state.crypto.refresh_token_ttl_secs);

    state
        .db
        .execute(
            "INSERT INTO refresh_tokens (user_id, token_hash, user_agent, client_ip, expires_at, created_at) \
             VALUES (?, ?, ?, ?, ?, ?)",
            vec![
                user_id.into(),
                refresh_hash.into(),
                ua.into(),
                ip.into(),
                exp.into(),
                now.into(),
            ],
        )
        .await?;

    Ok(SessionTokens {
        access_token,
        refresh_token: refresh_raw,
    })
}

async fn login(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<LoginIn>,
) -> ApiResult<Json<Value>> {
    let username = body.username.trim();
    let row = state
        .db
        .fetch_optional(
            "SELECT * FROM users WHERE username = ?",
            vec![username.into()],
        )
        .await?
        .ok_or_else(|| ApiError::unauthorized("用户名或密码错误"))?;

    let uid = row.get_i64("id")?;
    let status = row.get_str("status")?;
    if status != "active" {
        return Err(ApiError::forbidden("账号已被禁用"));
    }
    let now = now_iso();
    if let Some(locked_until) = row.get_opt_str("locked_until")? {
        if locked_until > now {
            return Err(ApiError::forbidden(
                "连续登录失败次数过多，账号已临时锁定，请稍后再试",
            ));
        }
    }

    let pw_hash = row.get_str("password_hash")?;
    if !state
        .crypto
        .verify_password_async(body.password.clone(), pw_hash)
        .await
    {
        let lock_until = iso_after_secs(60 * 15);
        // If a previous lock window already expired (`locked_until <= now`), start a fresh failure
        // count at 1 and clear `locked_until` instead of re-locking on the very first wrong password.
        let lock_expired = row
            .get_opt_str("locked_until")?
            .is_some_and(|lu| lu <= now);
        if lock_expired {
            let _ = state
                .db
                .execute(
                    "UPDATE users SET failed_login_count = 1, locked_until = NULL, updated_at = ? WHERE id = ?",
                    vec![now.into(), uid.into()],
                )
                .await;
        } else {
            // Evaluate locked_until BEFORE incrementing failed_login_count so SQLite, Postgres,
            // and MySQL (left-to-right SET evaluation) all lock atomically on the 5th failure.
            let _ = state
                .db
                .execute(
                    "UPDATE users \
                     SET locked_until = CASE WHEN failed_login_count >= 4 THEN ? ELSE locked_until END, \
                         failed_login_count = failed_login_count + 1, \
                         updated_at = ? \
                     WHERE id = ?",
                    vec![lock_until.into(), now.into(), uid.into()],
                )
                .await;
        }
        return Err(ApiError::unauthorized("用户名或密码错误"));
    }

    let _ = state
        .db
        .execute(
            "UPDATE users SET failed_login_count = 0, locked_until = NULL, last_login_at = ?, updated_at = ? WHERE id = ?",
            vec![now.clone().into(), now.into(), uid.into()],
        )
        .await;

    let is_super = row.get_bool("is_super_admin")?;
    let display_name = row.get_str("display_name")?;
    let email = row.get_opt_str("email")?;
    let tokens = issue_session(&state, uid, username, is_super, &headers).await?;

    let ip = extract_client_ip(&headers);
    record_audit(
        &state.db,
        None,
        Some(uid),
        Some(username),
        ip.as_deref(),
        "auth.login",
        "user",
        Some(uid),
        json!({ "username": username }),
    )
    .await;

    Ok(Json(json!({
        "access_token": tokens.access_token,
        "refresh_token": tokens.refresh_token,
        "expires_in": state.crypto.access_token_ttl_secs,
        "user": {
            "id": uid,
            "username": username,
            "display_name": display_name,
            "email": email,
            "is_super_admin": is_super,
        }
    })))
}

#[derive(Deserialize)]
struct RefreshIn {
    refresh_token: String,
}

async fn refresh_token(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<RefreshIn>,
) -> ApiResult<Json<Value>> {
    let hash = CryptoService::sha256_hex(body.refresh_token.trim());
    let row = state
        .db
        .fetch_optional(
            "SELECT id, user_id, expires_at, revoked_at FROM refresh_tokens WHERE token_hash = ?",
            vec![hash.into()],
        )
        .await?
        .ok_or_else(|| ApiError::unauthorized("无效的刷新令牌"))?;

    if row.get_opt_str("revoked_at")?.is_some() {
        return Err(ApiError::unauthorized("刷新令牌已失效"));
    }
    let now = now_iso();
    if row.get_str("expires_at")? < now {
        return Err(ApiError::unauthorized("刷新令牌已过期，请重新登录"));
    }
    let old_id = row.get_i64("id")?;
    let uid = row.get_i64("user_id")?;
    let user = load_auth_user(&state.db, uid, None, None).await?;

    let revoked = state
        .db
        .execute(
            "UPDATE refresh_tokens SET revoked_at = ? WHERE id = ? AND revoked_at IS NULL",
            vec![now.into(), old_id.into()],
        )
        .await?;
    if revoked != 1 {
        return Err(ApiError::unauthorized("刷新令牌已失效"));
    }
    let tokens = issue_session(&state, user.id, &user.username, user.is_super_admin, &headers).await?;

    Ok(Json(json!({
        "access_token": tokens.access_token,
        "refresh_token": tokens.refresh_token,
        "expires_in": state.crypto.access_token_ttl_secs,
    })))
}

async fn logout(
    State(state): State<AppState>,
    user: AuthUser,
    Json(body): Json<Option<RefreshIn>>,
) -> ApiResult<Json<Value>> {
    let now = now_iso();
    if let Some(b) = body {
        let hash = CryptoService::sha256_hex(b.refresh_token.trim());
        let _ = state
            .db
            .execute(
                "UPDATE refresh_tokens SET revoked_at = ? WHERE token_hash = ? AND user_id = ?",
                vec![now.into(), hash.into(), user.id.into()],
            )
            .await;
    }
    Ok(Json(json!({ "ok": true })))
}

async fn get_me(State(state): State<AppState>, user: AuthUser) -> ApiResult<Json<Value>> {
    let filter_perms = |perms: Vec<String>| -> Vec<String> {
        let Some(ref scopes) = user.token_scopes else {
            return perms;
        };
        if scopes.contains("*") {
            return perms;
        }
        if perms.iter().any(|p| p == "*") {
            return scopes.iter().cloned().collect();
        }
        perms.into_iter().filter(|p| scopes.contains(p)).collect()
    };

    let raw_projects = if user.is_super_admin || user.system_permissions.contains("*") {
        state
            .db
            .fetch_all(
                "SELECT id, code, name, description, status FROM projects WHERE status = 'active' ORDER BY id ASC",
                vec![],
            )
            .await?
            .into_iter()
            .map(|r| {
                let id = r.get_i64("id").unwrap_or(0);
                let perms = filter_perms(vec!["*".into()]);
                (
                    id,
                    json!({
                        "id": id,
                        "code": r.get_str("code").unwrap_or_default(),
                        "name": r.get_str("name").unwrap_or_default(),
                        "description": r.get_opt_str("description").ok().flatten(),
                        "role_code": "super_admin",
                        "permissions": perms,
                    }),
                )
            })
            .collect::<Vec<_>>()
    } else {
        state
            .db
            .fetch_all(
                "SELECT p.id, p.code, p.name, p.description, r.code AS role_code, r.permissions_json \
                 FROM project_members pm \
                 JOIN projects p ON p.id = pm.project_id \
                 JOIN roles r ON r.id = pm.role_id \
                 WHERE pm.user_id = ? AND p.status = 'active' ORDER BY p.id ASC",
                vec![user.id.into()],
            )
            .await?
            .into_iter()
            .map(|r| {
                let id = r.get_i64("id").unwrap_or(0);
                let base_perms: Vec<String> = r
                    .get_str("permissions_json")
                    .ok()
                    .and_then(|s| serde_json::from_str(&s).ok())
                    .unwrap_or_default();
                let perms = filter_perms(base_perms);
                (
                    id,
                    json!({
                        "id": id,
                        "code": r.get_str("code").unwrap_or_default(),
                        "name": r.get_str("name").unwrap_or_default(),
                        "description": r.get_opt_str("description").ok().flatten(),
                        "role_code": r.get_str("role_code").unwrap_or_default(),
                        "permissions": perms,
                    }),
                )
            })
            .collect::<Vec<_>>()
    };

    let projects: Vec<Value> = raw_projects
        .into_iter()
        .filter(|(pid, _)| user.token_project_id.is_none_or(|tpid| tpid == *pid))
        .map(|(_, v)| v)
        .collect();

    let effective_is_super_admin = user.is_effective_super_admin();

    let effective_system_permissions: Vec<String> = if user.token_project_id.is_some() {
        Vec::new()
    } else {
        filter_perms(user.system_permissions.into_iter().collect())
    };

    Ok(Json(json!({
        "id": user.id,
        "username": user.username,
        "display_name": user.display_name,
        "email": user.email,
        "is_super_admin": effective_is_super_admin,
        "system_permissions": effective_system_permissions,
        "projects": projects,
    })))
}

#[derive(Deserialize)]
struct ChangePasswordIn {
    old_password: String,
    new_password: String,
}

async fn change_password(
    State(state): State<AppState>,
    user: AuthUser,
    headers: HeaderMap,
    Json(body): Json<ChangePasswordIn>,
) -> ApiResult<Json<Value>> {
    if user.is_api_token {
        return Err(ApiError::forbidden(
            "API Token 不允许修改账号密码，请使用登录会话操作",
        ));
    }
    if body.new_password.len() < 6 {
        return Err(ApiError::bad_request("新密码长度至少为 6 位"));
    }
    let row = state
        .db
        .fetch_optional(
            "SELECT password_hash FROM users WHERE id = ?",
            vec![user.id.into()],
        )
        .await?
        .ok_or_else(|| ApiError::not_found("用户不存在"))?;
    if !state
        .crypto
        .verify_password_async(body.old_password.clone(), row.get_str("password_hash")?)
        .await
    {
        return Err(ApiError::bad_request("原密码不正确"));
    }
    let new_hash = state
        .crypto
        .hash_password_async(body.new_password.clone())
        .await?;
    let now = now_iso();
    state
        .db
        .execute(
            "UPDATE users SET password_hash = ?, updated_at = ? WHERE id = ?",
            vec![new_hash.into(), now.clone().into(), user.id.into()],
        )
        .await?;
    // Revoke existing refresh tokens after password change
    let _ = state
        .db
        .execute(
            "UPDATE refresh_tokens SET revoked_at = ? WHERE user_id = ? AND revoked_at IS NULL",
            vec![now.into(), user.id.into()],
        )
        .await;
    let ip = extract_client_ip(&headers);
    record_audit(
        &state.db,
        None,
        Some(user.id),
        Some(&user.username),
        ip.as_deref(),
        "auth.change_password",
        "user",
        Some(user.id),
        json!({}),
    )
    .await;
    Ok(Json(json!({ "ok": true })))
}
