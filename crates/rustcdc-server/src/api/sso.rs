use crate::api::middleware::{extract_client_ip, require_system_perm};
use crate::crypto::{CryptoService, REDACTED_MASK};
use crate::db::{iso_after_secs, now_iso};
use crate::domain::rbac::AuthUser;
use crate::error::{ApiError, ApiResult};
use crate::services::audit::record_audit;
use crate::AppState;
use axum::{
    extract::{Path, Query, State},
    http::HeaderMap,
    response::Redirect,
    routing::{get, put},
    Json, Router,
};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use serde::Deserialize;
use serde_json::{json, Value};

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/auth/sso/providers", get(list_public_sso_providers))
        .route("/auth/sso/{id}/authorize", get(sso_authorize))
        .route("/auth/sso/{id}/callback", get(sso_callback))
        .route(
            "/sso-providers",
            get(admin_list_sso_providers).post(admin_create_sso_provider),
        )
        .route(
            "/sso-providers/{id}",
            put(admin_update_sso_provider).delete(admin_delete_sso_provider),
        )
}

async fn list_public_sso_providers(State(state): State<AppState>) -> ApiResult<Json<Value>> {
    let rows = state
        .db
        .fetch_all(
            "SELECT id, name, provider_type FROM sso_providers WHERE enabled = 1 ORDER BY id ASC",
            vec![],
        )
        .await?;
    let items: Vec<Value> = rows
        .into_iter()
        .map(|r| {
            json!({
                "id": r.get_i64("id").unwrap_or(0),
                "name": r.get_str("name").unwrap_or_default(),
                "provider_type": r.get_str("provider_type").unwrap_or_else(|_| "oidc".into()),
            })
        })
        .collect();
    Ok(Json(json!({ "items": items })))
}

async fn admin_list_sso_providers(
    State(state): State<AppState>,
    user: AuthUser,
) -> ApiResult<Json<Value>> {
    require_system_perm(&user, "iam:manage")?;
    let rows = state
        .db
        .fetch_all("SELECT * FROM sso_providers ORDER BY id DESC", vec![])
        .await?;
    let items: Vec<Value> = rows
        .into_iter()
        .map(|r| {
            let has_sec = !r
                .get_str("client_secret_encrypted")
                .unwrap_or_default()
                .is_empty();
            json!({
                "id": r.get_i64("id").unwrap_or(0),
                "name": r.get_str("name").unwrap_or_default(),
                "provider_type": r.get_str("provider_type").unwrap_or_else(|_| "oidc".into()),
                "issuer_url": r.get_opt_str("issuer_url").ok().flatten(),
                "auth_url": r.get_opt_str("auth_url").ok().flatten(),
                "token_url": r.get_opt_str("token_url").ok().flatten(),
                "userinfo_url": r.get_opt_str("userinfo_url").ok().flatten(),
                "client_id": r.get_str("client_id").unwrap_or_default(),
                "client_secret": if has_sec { REDACTED_MASK } else { "" },
                "scopes": r.get_str("scopes").unwrap_or_else(|_| "openid profile email".into()),
                "auto_create_user": r.get_bool("auto_create_user").unwrap_or(true),
                "default_project_id": r.get_opt_i64("default_project_id").ok().flatten(),
                "default_role_code": r.get_str("default_role_code").unwrap_or_else(|_| "viewer".into()),
                "enabled": r.get_bool("enabled").unwrap_or(true),
                "created_at": r.get_str("created_at").unwrap_or_default(),
            })
        })
        .collect();
    Ok(Json(json!({ "items": items })))
}

#[derive(Deserialize)]
struct SsoProviderUpsertIn {
    name: String,
    provider_type: Option<String>,
    issuer_url: Option<String>,
    auth_url: Option<String>,
    token_url: Option<String>,
    userinfo_url: Option<String>,
    client_id: String,
    client_secret: Option<String>,
    scopes: Option<String>,
    auto_create_user: Option<bool>,
    default_project_id: Option<i64>,
    default_role_code: Option<String>,
    enabled: Option<bool>,
}

async fn admin_create_sso_provider(
    State(state): State<AppState>,
    user: AuthUser,
    headers: HeaderMap,
    Json(body): Json<SsoProviderUpsertIn>,
) -> ApiResult<Json<Value>> {
    require_system_perm(&user, "iam:manage")?;
    let name = body.name.trim();
    if name.is_empty() || body.client_id.trim().is_empty() {
        return Err(ApiError::bad_request("提供商名称与 Client ID 不能为空"));
    }
    if body.issuer_url.as_deref().map(str::trim).unwrap_or("").is_empty()
        && body.auth_url.as_deref().map(str::trim).unwrap_or("").is_empty()
    {
        return Err(ApiError::bad_request("请填写 OIDC Issuer URL 或手动指定 Authorization URL"));
    }
    let sec_enc = state
        .crypto
        .encrypt_secret(body.client_secret.as_deref().unwrap_or(""))?;
    let now = now_iso();
    let id = state
        .db
        .insert_returning_id(
            "INSERT INTO sso_providers \
             (name, provider_type, issuer_url, auth_url, token_url, userinfo_url, client_id, client_secret_encrypted, scopes, auto_create_user, default_project_id, default_role_code, enabled, created_by, created_at, updated_at) \
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            vec![
                name.into(),
                body.provider_type.unwrap_or_else(|| "oidc".into()).into(),
                body.issuer_url.into(),
                body.auth_url.into(),
                body.token_url.into(),
                body.userinfo_url.into(),
                body.client_id.trim().into(),
                sec_enc.into(),
                body.scopes
                    .filter(|s| !s.trim().is_empty())
                    .unwrap_or_else(|| "openid profile email".into())
                    .into(),
                body.auto_create_user.unwrap_or(true).into(),
                body.default_project_id.into(),
                body.default_role_code
                    .filter(|s| !s.trim().is_empty())
                    .unwrap_or_else(|| "viewer".into())
                    .into(),
                body.enabled.unwrap_or(true).into(),
                Some(user.id).into(),
                now.clone().into(),
                now.into(),
            ],
        )
        .await?;
    record_audit(
        &state.db,
        None,
        Some(user.id),
        Some(&user.username),
        extract_client_ip(&headers).as_deref(),
        "iam.sso.create",
        "sso_provider",
        Some(id),
        json!({ "name": name }),
    )
    .await;
    Ok(Json(json!({ "id": id, "ok": true })))
}

async fn admin_update_sso_provider(
    State(state): State<AppState>,
    user: AuthUser,
    Path(id): Path<i64>,
    Json(body): Json<SsoProviderUpsertIn>,
) -> ApiResult<Json<Value>> {
    require_system_perm(&user, "iam:manage")?;
    let existing = state
        .db
        .fetch_optional("SELECT * FROM sso_providers WHERE id = ?", vec![id.into()])
        .await?
        .ok_or_else(|| ApiError::not_found("SSO 提供商不存在"))?;
    let sec_enc = match body.client_secret.as_deref() {
        None | Some(REDACTED_MASK) => existing.get_str("client_secret_encrypted")?,
        Some(new_sec) => state.crypto.encrypt_secret(new_sec)?,
    };
    state
        .db
        .execute(
            "UPDATE sso_providers SET name = ?, provider_type = ?, issuer_url = ?, auth_url = ?, token_url = ?, userinfo_url = ?, client_id = ?, client_secret_encrypted = ?, scopes = ?, auto_create_user = ?, default_project_id = ?, default_role_code = ?, enabled = ?, updated_at = ? WHERE id = ?",
            vec![
                body.name.trim().into(),
                body.provider_type.unwrap_or_else(|| "oidc".into()).into(),
                body.issuer_url.into(),
                body.auth_url.into(),
                body.token_url.into(),
                body.userinfo_url.into(),
                body.client_id.trim().into(),
                sec_enc.into(),
                body.scopes
                    .filter(|s| !s.trim().is_empty())
                    .unwrap_or_else(|| "openid profile email".into())
                    .into(),
                body.auto_create_user.unwrap_or(true).into(),
                body.default_project_id.into(),
                body.default_role_code
                    .filter(|s| !s.trim().is_empty())
                    .unwrap_or_else(|| "viewer".into())
                    .into(),
                body.enabled.unwrap_or(true).into(),
                now_iso().into(),
                id.into(),
            ],
        )
        .await?;
    Ok(Json(json!({ "ok": true })))
}

async fn admin_delete_sso_provider(
    State(state): State<AppState>,
    user: AuthUser,
    Path(id): Path<i64>,
) -> ApiResult<Json<Value>> {
    require_system_perm(&user, "iam:manage")?;
    state
        .db
        .execute("DELETE FROM sso_providers WHERE id = ?", vec![id.into()])
        .await?;
    Ok(Json(json!({ "ok": true })))
}

async fn resolve_oidc_endpoints(
    issuer_url: Option<&str>,
    auth_url: Option<&str>,
    token_url: Option<&str>,
    userinfo_url: Option<&str>,
) -> ApiResult<(String, String, Option<String>)> {
    let mut a = auth_url.map(str::trim).filter(|s| !s.is_empty()).map(String::from);
    let mut t = token_url.map(str::trim).filter(|s| !s.is_empty()).map(String::from);
    let mut u = userinfo_url.map(str::trim).filter(|s| !s.is_empty()).map(String::from);

    if a.is_none() || t.is_none() {
        if let Some(iss) = issuer_url.map(str::trim).filter(|s| !s.is_empty()) {
            let disc_url = format!("{}/.well-known/openid-configuration", iss.trim_end_matches('/'));
            let client = reqwest::Client::builder()
                .timeout(std::time::Duration::from_secs(10))
                .build()
                .map_err(|e| ApiError::internal(e.to_string()))?;
            let resp = client
                .get(&disc_url)
                .send()
                .await
                .map_err(|e| ApiError::bad_request(format!("OIDC Discovery 请求失败: {}", e)))?;
            let doc: Value = resp
                .json()
                .await
                .map_err(|e| ApiError::bad_request(format!("OIDC Discovery 响应非法: {}", e)))?;
            if a.is_none() {
                a = doc.get("authorization_endpoint").and_then(|v| v.as_str()).map(String::from);
            }
            if t.is_none() {
                t = doc.get("token_endpoint").and_then(|v| v.as_str()).map(String::from);
            }
            if u.is_none() {
                u = doc.get("userinfo_endpoint").and_then(|v| v.as_str()).map(String::from);
            }
        }
    }

    let auth_ep = a.ok_or_else(|| ApiError::bad_request("缺少 OIDC authorization_endpoint"))?;
    let token_ep = t.ok_or_else(|| ApiError::bad_request("缺少 OIDC token_endpoint"))?;
    Ok((auth_ep, token_ep, u))
}

fn url_encode_simple(s: &str) -> String {
    let mut out = String::with_capacity(s.len() * 2);
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(b as char)
            }
            _ => out.push_str(&format!("%{:02X}", b)),
        }
    }
    out
}

async fn sso_authorize(
    State(state): State<AppState>,
    Path(id): Path<i64>,
) -> ApiResult<Redirect> {
    let prov = state
        .db
        .fetch_optional(
            "SELECT * FROM sso_providers WHERE id = ? AND enabled = 1",
            vec![id.into()],
        )
        .await?
        .ok_or_else(|| ApiError::not_found("SSO 提供商不存在或已停用"))?;

    let (auth_ep, _, _) = resolve_oidc_endpoints(
        prov.get_opt_str("issuer_url")?.as_deref(),
        prov.get_opt_str("auth_url")?.as_deref(),
        prov.get_opt_str("token_url")?.as_deref(),
        prov.get_opt_str("userinfo_url")?.as_deref(),
    )
    .await?;

    let state_tok = CryptoService::generate_random_token("sso_", 24);
    let now = now_iso();
    let exp = iso_after_secs(600);
    // Clean expired states opportunistically
    let _ = state
        .db
        .execute("DELETE FROM sso_auth_states WHERE expires_at < ?", vec![now.clone().into()])
        .await;
    state
        .db
        .execute(
            "INSERT INTO sso_auth_states (state, provider_id, redirect_after, expires_at, created_at) VALUES (?, ?, '/', ?, ?)",
            vec![state_tok.clone().into(), id.into(), exp.into(), now.into()],
        )
        .await?;

    let redirect_uri = format!("{}/api/v1/auth/sso/{}/callback", state.public_api_url, id);
    let client_id = prov.get_str("client_id")?;
    let scopes = prov.get_str("scopes")?;
    let sep = if auth_ep.contains('?') { '&' } else { '?' };
    let target = format!(
        "{}{}response_type=code&client_id={}&redirect_uri={}&scope={}&state={}",
        auth_ep,
        sep,
        url_encode_simple(&client_id),
        url_encode_simple(&redirect_uri),
        url_encode_simple(&scopes),
        url_encode_simple(&state_tok)
    );
    Ok(Redirect::temporary(&target))
}

#[derive(Deserialize)]
struct SsoCallbackQuery {
    code: String,
    state: String,
}

fn decode_jwt_payload_unverified(jwt: &str) -> Option<Value> {
    let payload_b64 = jwt.split('.').nth(1)?;
    let bytes = URL_SAFE_NO_PAD.decode(payload_b64).ok()?;
    serde_json::from_slice(&bytes).ok()
}

async fn sso_callback(
    State(state): State<AppState>,
    Path(id): Path<i64>,
    headers: HeaderMap,
    Query(q): Query<SsoCallbackQuery>,
) -> ApiResult<Redirect> {
    let now = now_iso();
    let st_row = state
        .db
        .fetch_optional(
            "SELECT * FROM sso_auth_states WHERE state = ? AND provider_id = ?",
            vec![q.state.clone().into(), id.into()],
        )
        .await?
        .ok_or_else(|| ApiError::unauthorized("无效或已过期的 SSO state"))?;
    let _ = state
        .db
        .execute("DELETE FROM sso_auth_states WHERE state = ?", vec![q.state.into()])
        .await;
    if st_row.get_str("expires_at")? < now {
        return Err(ApiError::unauthorized("SSO 登录会话已过期，请重试"));
    }

    let prov = state
        .db
        .fetch_optional(
            "SELECT * FROM sso_providers WHERE id = ? AND enabled = 1",
            vec![id.into()],
        )
        .await?
        .ok_or_else(|| ApiError::not_found("SSO 提供商不存在"))?;

    let (_, token_ep, userinfo_ep) = resolve_oidc_endpoints(
        prov.get_opt_str("issuer_url")?.as_deref(),
        prov.get_opt_str("auth_url")?.as_deref(),
        prov.get_opt_str("token_url")?.as_deref(),
        prov.get_opt_str("userinfo_url")?.as_deref(),
    )
    .await?;

    let client_id = prov.get_str("client_id")?;
    let client_secret = state
        .crypto
        .decrypt_secret(&prov.get_str("client_secret_encrypted")?)?;
    let redirect_uri = format!("{}/api/v1/auth/sso/{}/callback", state.public_api_url, id);

    let http = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(15))
        .build()
        .map_err(|e| ApiError::internal(e.to_string()))?;
    let tok_resp = http
        .post(&token_ep)
        .header("Accept", "application/json")
        .form(&[
            ("grant_type", "authorization_code"),
            ("code", q.code.as_str()),
            ("redirect_uri", redirect_uri.as_str()),
            ("client_id", client_id.as_str()),
            ("client_secret", client_secret.as_str()),
        ])
        .send()
        .await
        .map_err(|e| ApiError::unauthorized(format!("OIDC Token 换取失败: {}", e)))?;
    let tok_json: Value = tok_resp
        .json()
        .await
        .map_err(|e| ApiError::unauthorized(format!("OIDC Token 响应解析失败: {}", e)))?;

    let access_tok = tok_json.get("access_token").and_then(|v| v.as_str());
    let mut profile = tok_json
        .get("id_token")
        .and_then(|v| v.as_str())
        .and_then(decode_jwt_payload_unverified)
        .unwrap_or_else(|| json!({}));

    if let (Some(u_ep), Some(at)) = (userinfo_ep, access_tok) {
        if let Ok(ur) = http.get(&u_ep).bearer_auth(at).send().await {
            if let Ok(ujson) = ur.json::<Value>().await {
                profile = ujson;
            }
        }
    }

    let email = profile
        .get("email")
        .and_then(|v| v.as_str())
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    let raw_uname = profile
        .get("preferred_username")
        .or_else(|| profile.get("login"))
        .or_else(|| profile.get("username"))
        .or_else(|| profile.get("email"))
        .or_else(|| profile.get("sub"))
        .and_then(|v| v.as_str())
        .ok_or_else(|| ApiError::unauthorized("SSO 身份信息中缺少用户名/邮箱标识"))?;
    let username = raw_uname
        .split('@')
        .next()
        .unwrap_or(raw_uname)
        .trim()
        .to_string();
    let display_name = profile
        .get("name")
        .and_then(|v| v.as_str())
        .filter(|s| !s.trim().is_empty())
        .unwrap_or(&username)
        .to_string();

    // Find existing user by username or email
    let existing = state
        .db
        .fetch_optional(
            "SELECT * FROM users WHERE username = ? OR (? IS NOT NULL AND email = ?) LIMIT 1",
            vec![username.clone().into(), email.clone().into(), email.clone().into()],
        )
        .await?;

    let (uid, uname, is_super) = match existing {
        Some(row) => {
            if row.get_str("status")? != "active" {
                return Err(ApiError::forbidden("账号已被禁用"));
            }
            (
                row.get_i64("id")?,
                row.get_str("username")?,
                row.get_bool("is_super_admin")?,
            )
        }
        None => {
            if !prov.get_bool("auto_create_user").unwrap_or(true) {
                return Err(ApiError::forbidden("该 SSO 账号未在 RustCDC 预先开户，请联系管理员"));
            }
            let rand_pw = CryptoService::generate_random_token("sso_pw_", 24);
            let pw_hash = state.crypto.hash_password(&rand_pw)?;
            let new_uid = state
                .db
                .insert_returning_id(
                    "INSERT INTO users (username, email, display_name, password_hash, status, is_super_admin, created_at, updated_at) \
                     VALUES (?, ?, ?, ?, 'active', 0, ?, ?)",
                    vec![
                        username.clone().into(),
                        email.into(),
                        display_name.into(),
                        pw_hash.into(),
                        now.clone().into(),
                        now.clone().into(),
                    ],
                )
                .await?;
            // Auto-assign to default project & role
            let proj_id = match prov.get_opt_i64("default_project_id")? {
                Some(pid) => Some(pid),
                None => state
                    .db
                    .fetch_optional("SELECT id FROM projects WHERE code = 'default' LIMIT 1", vec![])
                    .await?
                    .and_then(|r| r.get_i64("id").ok()),
            };
            if let Some(pid) = proj_id {
                let role_code = prov
                    .get_str("default_role_code")
                    .unwrap_or_else(|_| "viewer".into());
                if let Some(rrow) = state
                    .db
                    .fetch_optional("SELECT id FROM roles WHERE code = ?", vec![role_code.into()])
                    .await?
                {
                    let rid = rrow.get_i64("id")?;
                    let _ = state
                        .db
                        .execute(
                            "INSERT INTO project_members (project_id, user_id, role_id, created_at, updated_at) VALUES (?, ?, ?, ?, ?)",
                            vec![pid.into(), new_uid.into(), rid.into(), now.clone().into(), now.clone().into()],
                        )
                        .await;
                }
            }
            (new_uid, username, false)
        }
    };

    let access_token = state.crypto.issue_access_token(uid, &uname, is_super)?;
    let refresh_raw = CryptoService::generate_random_token("rcdc_rt_", 32);
    let refresh_hash = CryptoService::sha256_hex(&refresh_raw);
    let ip = extract_client_ip(&headers);
    let _ = state
        .db
        .execute(
            "INSERT INTO refresh_tokens (user_id, token_hash, client_ip, expires_at, created_at) VALUES (?, ?, ?, ?, ?)",
            vec![
                uid.into(),
                refresh_hash.into(),
                ip.clone().into(),
                iso_after_secs(state.crypto.refresh_token_ttl_secs).into(),
                now.clone().into(),
            ],
        )
        .await;
    let _ = state
        .db
        .execute(
            "UPDATE users SET last_login_at = ?, updated_at = ? WHERE id = ?",
            vec![now.clone().into(), now.into(), uid.into()],
        )
        .await;
    record_audit(
        &state.db,
        None,
        Some(uid),
        Some(&uname),
        ip.as_deref(),
        "auth.sso.login",
        "sso_provider",
        Some(id),
        json!({ "provider": prov.get_str("name").unwrap_or_default() }),
    )
    .await;

    // Pass session tokens in URL fragment (never sent to server/referrer logs)
    let front_redirect = format!(
        "/login#sso_access={}&sso_refresh={}",
        url_encode_simple(&access_token),
        url_encode_simple(&refresh_raw)
    );
    Ok(Redirect::temporary(&front_redirect))
}
