use crate::api::middleware::{extract_client_ip, require_system_perm};
use crate::crypto::{constant_time_str_eq, CryptoService, REDACTED_MASK};
use crate::db::{iso_after_secs, now_iso};
use crate::domain::rbac::AuthUser;
use crate::error::{ApiError, ApiResult};
use crate::services::audit::record_audit;
use crate::services::http_guard::{
    shared_http_client, validate_outbound_url, validate_url_syntax_and_literal_host,
};
use crate::AppState;
use axum::{
    extract::{Path, Query, State},
    http::{header, HeaderMap, HeaderValue, StatusCode},
    response::{IntoResponse, Redirect, Response},
    routing::{get, put},
    Json, Router,
};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use jsonwebtoken::{jwk::JwkSet, Algorithm, DecodingKey, Validation};
use rand::RngCore;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::time::Duration;

const SSO_BIND_COOKIE: &str = "rustcdc_sso_bind";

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
    for u in [
        body.issuer_url.as_deref(),
        body.auth_url.as_deref(),
        body.token_url.as_deref(),
        body.userinfo_url.as_deref(),
    ]
    .into_iter()
    .flatten()
    .map(str::trim)
    .filter(|s| !s.is_empty())
    {
        validate_url_syntax_and_literal_host(u)
            .map_err(|e| ApiError::bad_request(format!("无效的 SSO URL: {}", e)))?;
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
    for u in [
        body.issuer_url.as_deref(),
        body.auth_url.as_deref(),
        body.token_url.as_deref(),
        body.userinfo_url.as_deref(),
    ]
    .into_iter()
    .flatten()
    .map(str::trim)
    .filter(|s| !s.is_empty())
    {
        validate_url_syntax_and_literal_host(u)
            .map_err(|e| ApiError::bad_request(format!("无效的 SSO URL: {}", e)))?;
    }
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

struct OidcEndpoints {
    auth_ep: String,
    token_ep: String,
    userinfo_ep: Option<String>,
    jwks_uri: Option<String>,
    issuer: Option<String>,
}

async fn resolve_oidc_endpoints(
    issuer_url: Option<&str>,
    auth_url: Option<&str>,
    token_url: Option<&str>,
    userinfo_url: Option<&str>,
    need_jwks: bool,
) -> ApiResult<OidcEndpoints> {
    let mut a = auth_url.map(str::trim).filter(|s| !s.is_empty()).map(String::from);
    let mut t = token_url.map(str::trim).filter(|s| !s.is_empty()).map(String::from);
    let mut u = userinfo_url.map(str::trim).filter(|s| !s.is_empty()).map(String::from);
    let mut jwks: Option<String> = None;
    let mut issuer = issuer_url.map(str::trim).filter(|s| !s.is_empty()).map(String::from);

    if a.is_none() || t.is_none() || (need_jwks && issuer.is_some()) {
        if let Some(ref iss) = issuer.clone() {
            let disc_url = format!("{}/.well-known/openid-configuration", iss.trim_end_matches('/'));
            let validated_disc = validate_outbound_url(&disc_url)
                .await
                .map_err(|e| ApiError::bad_request(format!("OIDC Discovery URL 非法: {}", e)))?;
            let resp = shared_http_client()
                .get(validated_disc)
                .timeout(Duration::from_secs(10))
                .send()
                .await
                .map_err(|e| ApiError::bad_request(format!("OIDC Discovery 请求失败: {}", e)))?;
            if !resp.status().is_success() {
                return Err(ApiError::bad_request(format!(
                    "OIDC Discovery 返回 HTTP {}",
                    resp.status()
                )));
            }
            let raw_doc = crate::services::http_guard::read_bounded_body(resp, 1024 * 1024)
                .await
                .map_err(|e| ApiError::bad_request(format!("读取 OIDC Discovery 响应失败: {}", e)))?;
            let doc: Value = serde_json::from_slice(&raw_doc)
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
            if let Some(j) = doc.get("jwks_uri").and_then(|v| v.as_str()).filter(|s| !s.trim().is_empty()) {
                jwks = Some(j.trim().to_string());
            }
            if let Some(doc_iss) = doc.get("issuer").and_then(|v| v.as_str()).filter(|s| !s.trim().is_empty()) {
                if doc_iss.trim().trim_end_matches('/') != iss.trim_end_matches('/') {
                    return Err(ApiError::bad_request(
                        "OIDC Discovery 返回的 issuer 与配置的 issuer_url 不一致",
                    ));
                }
                issuer = Some(doc_iss.trim().to_string());
            }
        }
    }

    let auth_ep = a.ok_or_else(|| ApiError::bad_request("缺少 OIDC authorization_endpoint"))?;
    let token_ep = t.ok_or_else(|| ApiError::bad_request("缺少 OIDC token_endpoint"))?;
    Ok(OidcEndpoints {
        auth_ep,
        token_ep,
        userinfo_ep: u,
        jwks_uri: jwks,
        issuer,
    })
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct SsoStateMeta {
    #[serde(default = "default_redirect_root")]
    r: String,
    #[serde(default)]
    n: Option<String>,
    #[serde(default)]
    v: Option<String>,
    #[serde(default)]
    c: Option<String>,
}

fn default_redirect_root() -> String {
    "/".to_string()
}

fn extract_cookie(headers: &HeaderMap, name: &str) -> Option<String> {
    for raw_val in headers.get_all(header::COOKIE) {
        if let Ok(s) = raw_val.to_str() {
            for part in s.split(';') {
                if let Some((k, v)) = part.trim().split_once('=') {
                    if k.trim() == name {
                        return Some(v.trim().to_string());
                    }
                }
            }
        }
    }
    None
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
) -> ApiResult<Response> {
    let prov = state
        .db
        .fetch_optional(
            "SELECT * FROM sso_providers WHERE id = ? AND enabled = 1",
            vec![id.into()],
        )
        .await?
        .ok_or_else(|| ApiError::not_found("SSO 提供商不存在或已停用"))?;

    let eps = resolve_oidc_endpoints(
        prov.get_opt_str("issuer_url")?.as_deref(),
        prov.get_opt_str("auth_url")?.as_deref(),
        prov.get_opt_str("token_url")?.as_deref(),
        prov.get_opt_str("userinfo_url")?.as_deref(),
        false,
    )
    .await?;

    validate_url_syntax_and_literal_host(&eps.auth_ep)
        .map_err(|e| ApiError::bad_request(format!("无效的 authorization_endpoint: {}", e)))?;

    let state_tok = CryptoService::generate_random_token("sso_", 24);
    let nonce = CryptoService::generate_random_token("", 12);
    let cookie_bind = CryptoService::generate_random_token("", 12);
    let mut verifier_bytes = [0u8; 32];
    rand::thread_rng().fill_bytes(&mut verifier_bytes);
    let code_verifier = URL_SAFE_NO_PAD.encode(verifier_bytes);
    let code_challenge = URL_SAFE_NO_PAD.encode(Sha256::digest(code_verifier.as_bytes()));

    let state_meta = serde_json::to_string(&SsoStateMeta {
        r: "/".to_string(),
        n: Some(nonce.clone()),
        v: Some(code_verifier),
        c: Some(cookie_bind.clone()),
    })?;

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
            "INSERT INTO sso_auth_states (state, provider_id, redirect_after, expires_at, created_at) VALUES (?, ?, ?, ?, ?)",
            vec![
                state_tok.clone().into(),
                id.into(),
                state_meta.into(),
                exp.into(),
                now.into(),
            ],
        )
        .await?;

    let redirect_uri = format!("{}/api/v1/auth/sso/{}/callback", state.public_api_url, id);
    let client_id = prov.get_str("client_id")?;
    let scopes = prov.get_str("scopes")?;
    let sep = if eps.auth_ep.contains('?') { '&' } else { '?' };
    let target = format!(
        "{}{}response_type=code&client_id={}&redirect_uri={}&scope={}&state={}&nonce={}&code_challenge={}&code_challenge_method=S256",
        eps.auth_ep,
        sep,
        url_encode_simple(&client_id),
        url_encode_simple(&redirect_uri),
        url_encode_simple(&scopes),
        url_encode_simple(&state_tok),
        url_encode_simple(&nonce),
        url_encode_simple(&code_challenge),
    );

    let secure_attr = if state.public_api_url.starts_with("https://") {
        "; Secure"
    } else {
        ""
    };
    let set_cookie = format!(
        "{}={}; Path=/api/v1/auth/sso; HttpOnly; SameSite=Lax; Max-Age=600{}",
        SSO_BIND_COOKIE, cookie_bind, secure_attr
    );

    let mut resp = Redirect::temporary(&target).into_response();
    if let Ok(val) = HeaderValue::from_str(&set_cookie) {
        resp.headers_mut().append(header::SET_COOKIE, val);
    }
    Ok(resp)
}

#[derive(Deserialize)]
struct SsoCallbackQuery {
    code: String,
    state: String,
}

async fn verify_oidc_id_token(
    id_token: &str,
    jwks_uri: &str,
    expected_issuer: Option<&str>,
    client_id: &str,
    expected_nonce: Option<&str>,
) -> ApiResult<Value> {
    let header = jsonwebtoken::decode_header(id_token)
        .map_err(|e| ApiError::unauthorized(format!("OIDC id_token 头部解析失败: {}", e)))?;
    let is_asymmetric = matches!(
        header.alg,
        Algorithm::RS256
            | Algorithm::RS384
            | Algorithm::RS512
            | Algorithm::PS256
            | Algorithm::PS384
            | Algorithm::PS512
            | Algorithm::ES256
            | Algorithm::ES384
            | Algorithm::EdDSA
    );
    if !is_asymmetric {
        return Err(ApiError::unauthorized(format!(
            "不支持的 OIDC id_token 签名算法: {:?}",
            header.alg
        )));
    }

    let validated_jwks = validate_outbound_url(jwks_uri)
        .await
        .map_err(|e| ApiError::unauthorized(format!("OIDC JWKS URL 非法: {}", e)))?;
    let jwks_resp = shared_http_client()
        .get(validated_jwks)
        .timeout(Duration::from_secs(10))
        .send()
        .await
        .map_err(|e| ApiError::unauthorized(format!("拉取 OIDC JWKS 失败: {}", e)))?;
    if !jwks_resp.status().is_success() {
        return Err(ApiError::unauthorized(format!(
            "OIDC JWKS 返回 HTTP {}",
            jwks_resp.status()
        )));
    }
    let raw_jwks = crate::services::http_guard::read_bounded_body(jwks_resp, 1024 * 1024)
        .await
        .map_err(|e| ApiError::unauthorized(format!("读取 OIDC JWKS 响应失败: {}", e)))?;
    let jwks: JwkSet = serde_json::from_slice(&raw_jwks)
        .map_err(|e| ApiError::unauthorized(format!("解析 OIDC JWKS 失败: {}", e)))?;

    let jwk = match header.kid.as_deref() {
        Some(kid) => jwks
            .keys
            .iter()
            .find(|k| k.common.key_id.as_deref() == Some(kid))
            .ok_or_else(|| ApiError::unauthorized(format!("JWKS 中未找到匹配 kid '{}'", kid)))?,
        None if jwks.keys.len() == 1 => &jwks.keys[0],
        None => {
            return Err(ApiError::unauthorized(
                "OIDC id_token 缺少 kid 且 JWKS 包含多个密钥",
            ));
        }
    };

    let decoding_key = DecodingKey::from_jwk(jwk)
        .map_err(|e| ApiError::unauthorized(format!("构造 OIDC JWK 验签密钥失败: {}", e)))?;
    let mut validation = Validation::new(header.alg);
    validation.set_audience(&[client_id]);
    if let Some(iss) = expected_issuer.map(str::trim).filter(|s| !s.is_empty()) {
        validation.set_issuer(&[iss]);
    }
    validation.validate_exp = true;

    let token_data = jsonwebtoken::decode::<Value>(id_token, &decoding_key, &validation)
        .map_err(|e| ApiError::unauthorized(format!("OIDC id_token 验签失败: {}", e)))?;

    if let Some(exp_nonce) = expected_nonce {
        let got_nonce = token_data.claims.get("nonce").and_then(|v| v.as_str());
        if got_nonce.is_none_or(|g| !constant_time_str_eq(g, exp_nonce)) {
            return Err(ApiError::unauthorized("OIDC id_token nonce 校验失败"));
        }
    }

    Ok(token_data.claims)
}

fn sanitize_sso_username_base(raw: &str) -> String {
    let cleaned: String = raw
        .trim()
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.'))
        .take(40)
        .collect();
    cleaned.trim_matches('.').to_string()
}

async fn sso_callback(
    State(state): State<AppState>,
    Path(id): Path<i64>,
    headers: HeaderMap,
    Query(q): Query<SsoCallbackQuery>,
) -> ApiResult<Response> {
    let now = now_iso();
    let st_row = state
        .db
        .fetch_optional(
            "SELECT redirect_after, expires_at FROM sso_auth_states WHERE state = ? AND provider_id = ?",
            vec![q.state.clone().into(), id.into()],
        )
        .await?
        .ok_or_else(|| ApiError::unauthorized("无效或已过期的 SSO state"))?;

    let state_meta = st_row
        .get_opt_str("redirect_after")?
        .and_then(|raw| serde_json::from_str::<SsoStateMeta>(&raw).ok());
    if let Some(expected_cookie) = state_meta.as_ref().and_then(|m| m.c.as_deref()) {
        let got_cookie = extract_cookie(&headers, SSO_BIND_COOKIE);
        if got_cookie
            .as_deref()
            .is_none_or(|c| !constant_time_str_eq(c, expected_cookie))
        {
            return Err(ApiError::unauthorized(
                "SSO 浏览器会话绑定校验失败，请重新发起登录",
            ));
        }
    }

    // Atomically consume state only if it has not expired (prevents replay & TOCTOU races)
    let consumed = state
        .db
        .execute(
            "DELETE FROM sso_auth_states WHERE state = ? AND provider_id = ? AND expires_at >= ?",
            vec![q.state.into(), id.into(), now.clone().into()],
        )
        .await?;
    if consumed != 1 {
        return Err(ApiError::unauthorized("SSO 登录会话已过期或已被使用，请重试"));
    }

    let prov = state
        .db
        .fetch_optional(
            "SELECT * FROM sso_providers WHERE id = ? AND enabled = 1",
            vec![id.into()],
        )
        .await?
        .ok_or_else(|| ApiError::not_found("SSO 提供商不存在"))?;

    let eps = resolve_oidc_endpoints(
        prov.get_opt_str("issuer_url")?.as_deref(),
        prov.get_opt_str("auth_url")?.as_deref(),
        prov.get_opt_str("token_url")?.as_deref(),
        prov.get_opt_str("userinfo_url")?.as_deref(),
        true,
    )
    .await?;

    let client_id = prov.get_str("client_id")?;
    let client_secret = state
        .crypto
        .decrypt_secret(&prov.get_str("client_secret_encrypted")?)?;
    let redirect_uri = format!("{}/api/v1/auth/sso/{}/callback", state.public_api_url, id);

    let validated_token_ep = validate_outbound_url(&eps.token_ep)
        .await
        .map_err(|e| ApiError::unauthorized(format!("OIDC token_endpoint 非法: {}", e)))?;

    let mut form_params: Vec<(&str, &str)> = vec![
        ("grant_type", "authorization_code"),
        ("code", q.code.as_str()),
        ("redirect_uri", redirect_uri.as_str()),
        ("client_id", client_id.as_str()),
        ("client_secret", client_secret.as_str()),
    ];
    if let Some(verifier) = state_meta.as_ref().and_then(|m| m.v.as_deref()) {
        form_params.push(("code_verifier", verifier));
    }

    let tok_resp = shared_http_client()
        .post(validated_token_ep)
        .timeout(Duration::from_secs(15))
        .header("Accept", "application/json")
        .form(&form_params)
        .send()
        .await
        .map_err(|e| ApiError::unauthorized(format!("OIDC Token 换取失败: {}", e)))?;
    if !tok_resp.status().is_success() {
        return Err(ApiError::unauthorized(format!(
            "OIDC Token 端点返回 HTTP {}",
            tok_resp.status()
        )));
    }
    let raw_tok = crate::services::http_guard::read_bounded_body(tok_resp, 1024 * 1024)
        .await
        .map_err(|e| ApiError::unauthorized(format!("读取 OIDC Token 响应失败: {}", e)))?;
    let tok_json: Value = serde_json::from_slice(&raw_tok)
        .map_err(|e| ApiError::unauthorized(format!("OIDC Token 响应解析失败: {}", e)))?;

    let access_tok = tok_json
        .get("access_token")
        .and_then(|v| v.as_str())
        .filter(|s| !s.trim().is_empty());
    let id_token = tok_json
        .get("id_token")
        .and_then(|v| v.as_str())
        .filter(|s| !s.trim().is_empty());

    let expected_nonce = state_meta.as_ref().and_then(|m| m.n.as_deref());
    let mut verified_profile: Option<Value> = None;

    if let Some(id_tok) = id_token {
        let jwks_uri = eps.jwks_uri.as_deref().ok_or_else(|| {
            ApiError::unauthorized("OIDC 提供商缺少 jwks_uri，拒绝未验签的 id_token")
        })?;
        let claims = verify_oidc_id_token(
            id_tok,
            jwks_uri,
            eps.issuer.as_deref(),
            &client_id,
            expected_nonce,
        )
        .await?;
        verified_profile = Some(claims);
    }

    if let (Some(u_ep), Some(at)) = (eps.userinfo_ep.as_deref(), access_tok) {
        let validated_u_ep = validate_outbound_url(u_ep)
            .await
            .map_err(|e| ApiError::unauthorized(format!("OIDC userinfo_endpoint 非法: {}", e)))?;
        let ur = shared_http_client()
            .get(validated_u_ep)
            .timeout(Duration::from_secs(15))
            .bearer_auth(at)
            .send()
            .await
            .map_err(|e| ApiError::unauthorized(format!("OIDC UserInfo 请求失败: {}", e)))?;
        if !ur.status().is_success() {
            if verified_profile.is_none() {
                return Err(ApiError::unauthorized(format!(
                    "OAuth2/OIDC UserInfo 端点返回 HTTP {}",
                    ur.status()
                )));
            }
        } else {
            let raw_ui = crate::services::http_guard::read_bounded_body(ur, 1024 * 1024)
                .await
                .map_err(|e| ApiError::unauthorized(format!("读取 OIDC UserInfo 响应失败: {}", e)))?;
            let ujson: Value = serde_json::from_slice(&raw_ui).map_err(|e| {
                ApiError::unauthorized(format!("OIDC UserInfo 响应解析失败: {}", e))
            })?;
            match &mut verified_profile {
                Some(id_claims) => {
                    // RFC/OIDC Core 5.3.4: userinfo `sub` MUST match id_token `sub`
                    if let (Some(id_sub), Some(ui_sub)) = (
                        id_claims.get("sub").and_then(|v| v.as_str()),
                        ujson.get("sub").and_then(|v| v.as_str()),
                    ) {
                        if id_sub != ui_sub {
                            return Err(ApiError::unauthorized(
                                "OIDC UserInfo sub 与 id_token sub 不一致",
                            ));
                        }
                    }
                    if let (Some(base_map), Some(ui_map)) =
                        (id_claims.as_object_mut(), ujson.as_object())
                    {
                        for (k, v) in ui_map {
                            if k != "sub" && k != "iss" && k != "aud" && !v.is_null() {
                                base_map.insert(k.clone(), v.clone());
                            }
                        }
                    }
                }
                None => {
                    verified_profile = Some(ujson);
                }
            }
        }
    }

    let profile = verified_profile.ok_or_else(|| {
        ApiError::unauthorized("未能通过已验签的 OIDC id_token 或有效的 UserInfo 获取身份信息")
    })?;

    let (uid, uname, is_super) = resolve_or_provision_sso_user(
        &state.db,
        &state.crypto,
        id,
        &profile,
        prov.get_bool("auto_create_user").unwrap_or(true),
        prov.get_opt_i64("default_project_id")?,
        &prov
            .get_str("default_role_code")
            .unwrap_or_else(|_| "viewer".into()),
        &now,
    )
    .await?;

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

    // Pass session tokens in URL fragment (never sent to server/referrer logs) and clear bind cookie
    let front_redirect = format!(
        "/login#sso_access={}&sso_refresh={}",
        url_encode_simple(&access_token),
        url_encode_simple(&refresh_raw)
    );
    let mut resp = (StatusCode::TEMPORARY_REDIRECT, [(header::LOCATION, front_redirect)]).into_response();
    if let Ok(clear_cookie) = HeaderValue::from_str(&format!(
        "{}=; Path=/api/v1/auth/sso; HttpOnly; SameSite=Lax; Max-Age=0",
        SSO_BIND_COOKIE
    )) {
        resp.headers_mut().append(header::SET_COOKIE, clear_cookie);
    }
    Ok(resp)
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn resolve_or_provision_sso_user(
    db: &crate::db::MetaDb,
    crypto: &CryptoService,
    provider_id: i64,
    profile: &Value,
    auto_create_user: bool,
    default_project_id: Option<i64>,
    default_role_code: &str,
    now: &str,
) -> ApiResult<(i64, String, bool)> {
    let subject = profile
        .get("sub")
        .or_else(|| profile.get("id"))
        .and_then(|v| match v {
            Value::String(s) => Some(s.trim().to_string()),
            Value::Number(n) => Some(n.to_string()),
            _ => None,
        })
        .filter(|s| !s.is_empty());
    let email = profile
        .get("email")
        .and_then(|v| v.as_str())
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    let email_verified = profile
        .get("email_verified")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    let exact_username_claim = profile
        .get("preferred_username")
        .or_else(|| profile.get("login"))
        .or_else(|| profile.get("username"))
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty() && !s.contains('@'))
        .map(String::from);

    let identity_seed = subject
        .as_deref()
        .or(exact_username_claim.as_deref())
        .or(email.as_deref())
        .ok_or_else(|| ApiError::unauthorized("SSO 身份信息中缺少有效用户标识"))?;

    let scoped_hash =
        &CryptoService::sha256_hex(&format!("sso:{}:{}", provider_id, identity_seed))[..10];
    let base_candidate = exact_username_claim
        .as_deref()
        .map(sanitize_sso_username_base)
        .filter(|s| s.len() >= 3)
        .or_else(|| {
            email
                .as_deref()
                .and_then(|e| e.split('@').next())
                .map(sanitize_sso_username_base)
                .filter(|s| s.len() >= 3)
        })
        .unwrap_or_else(|| format!("sso_{}", provider_id));
    let provider_scoped_username = format!("{}_{}", base_candidate, scoped_hash);

    // Safe user lookup:
    // 1. Deterministic provider+subject scoped username (bound to provider_id + hash(subject), never
    //    collides across providers or local accounts; intentionally allows promoted SSO super-admins
    //    to continue signing into their own bound account).
    let mut existing = db
        .fetch_optional(
            "SELECT * FROM users WHERE username = ? LIMIT 1",
            vec![provider_scoped_username.clone().into()],
        )
        .await?;
    // 2. If email is provider-verified (`email_verified == true`), allow linking ONLY to non-privileged
    // accounts (`is_super_admin = 0` and holding no system roles) to prevent SSO takeover of admin/ops users.
    if existing.is_none() && email_verified {
        if let Some(ref em) = email {
            existing = db
                .fetch_optional(
                    "SELECT * FROM users WHERE email = ? AND is_super_admin = 0 \
                     AND NOT EXISTS (SELECT 1 FROM user_system_roles WHERE user_id = users.id) \
                     ORDER BY id ASC LIMIT 1",
                    vec![em.clone().into()],
                )
                .await?;
        }
    }

    match existing {
        Some(row) => {
            if row.get_str("status")? != "active" {
                return Err(ApiError::forbidden("账号已被禁用"));
            }
            Ok((row.get_i64("id")?, row.get_str("username")?, false))
        }
        None => {
            if !auto_create_user {
                return Err(ApiError::forbidden(
                    "该 SSO 账号未在 RustCDC 预先开户，请联系管理员",
                ));
            }
            // Always bind newly provisioned SSO users to provider_scoped_username so future logins
            // deterministically resolve Step 1 regardless of punctuation or cross-provider handles.
            let mut candidate = provider_scoped_username.clone();
            let taken = db
                .fetch_optional(
                    "SELECT id FROM users WHERE username = ? LIMIT 1",
                    vec![candidate.clone().into()],
                )
                .await?
                .is_some();
            if taken {
                candidate =
                    CryptoService::generate_random_token(&format!("sso{}_", provider_id), 6);
            }
            let display_name = profile
                .get("name")
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or(&candidate)
                .to_string();

            let rand_pw = CryptoService::generate_random_token("sso_pw_", 24);
            let pw_hash = crypto.hash_password_async(rand_pw).await?;
            let new_uid = db
                .insert_returning_id(
                    "INSERT INTO users (username, email, display_name, password_hash, status, is_super_admin, created_at, updated_at) \
                     VALUES (?, ?, ?, ?, 'active', 0, ?, ?)",
                    vec![
                        candidate.clone().into(),
                        email.into(),
                        display_name.into(),
                        pw_hash.into(),
                        now.to_string().into(),
                        now.to_string().into(),
                    ],
                )
                .await?;
            let proj_id = match default_project_id {
                Some(pid) => Some(pid),
                None => db
                    .fetch_optional(
                        "SELECT id FROM projects WHERE code = 'default' LIMIT 1",
                        vec![],
                    )
                    .await?
                    .and_then(|r| r.get_i64("id").ok()),
            };
            if let Some(pid) = proj_id {
                if let Some(rrow) = db
                    .fetch_optional(
                        "SELECT id FROM roles WHERE code = ? AND scope = 'project'",
                        vec![default_role_code.to_string().into()],
                    )
                    .await?
                {
                    let rid = rrow.get_i64("id")?;
                    let _ = db
                        .execute(
                            "INSERT INTO project_members (project_id, user_id, role_id, created_at, updated_at) VALUES (?, ?, ?, ?, ?)",
                            vec![
                                pid.into(),
                                new_uid.into(),
                                rid.into(),
                                now.to_string().into(),
                                now.to_string().into(),
                            ],
                        )
                        .await;
                }
            }
            Ok((new_uid, candidate, false))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::MetaDb;
    use crate::domain::rbac::seed_defaults;

    #[tokio::test]
    async fn high_sec1c_sso_prevents_username_takeover_and_duplicate_accounts() {
        let db = MetaDb::connect("sqlite::memory:").await.unwrap();
        db.run_migrations().await.unwrap();
        let crypto = CryptoService::from_master_key("sso-test-master-key-2026");
        seed_defaults(&db, &crypto, None, None).await.unwrap();
        let now = now_iso();

        // Pre-existing local ops_admin user (is_super_admin = 0, holds ops_admin system role)
        let pw = crypto.hash_password("LocalSecret123!").unwrap();
        let local_uid = db
            .insert_returning_id(
                "INSERT INTO users (username, email, display_name, password_hash, status, is_super_admin, created_at, updated_at) \
                 VALUES ('ops_boss', 'ops@corp.local', 'Ops Boss', ?, 'active', 0, ?, ?)",
                vec![pw.into(), now.clone().into(), now.clone().into()],
            )
            .await
            .unwrap();
        let ops_role_id = db
            .fetch_optional("SELECT id FROM roles WHERE code = 'ops_admin'", vec![])
            .await
            .unwrap()
            .unwrap()
            .get_i64("id")
            .unwrap();
        db.execute(
            "INSERT INTO user_system_roles (user_id, role_id, created_at) VALUES (?, ?, ?)",
            vec![local_uid.into(), ops_role_id.into(), now.clone().into()],
        )
        .await
        .unwrap();

        // 1. External SSO user presenting colliding preferred_username="ops_boss" MUST NOT take over local_uid
        let attacker_profile = json!({
            "sub": "ext-attacker-999",
            "preferred_username": "ops_boss",
            "email": "attacker@evil.example",
            "email_verified": true
        });
        let (uid1, uname1, _) = resolve_or_provision_sso_user(
            &db,
            &crypto,
            1,
            &attacker_profile,
            true,
            None,
            "viewer",
            &now,
        )
        .await
        .unwrap();
        assert_ne!(
            uid1, local_uid,
            "SSO colliding preferred_username must NOT hijack pre-existing local account"
        );
        assert_ne!(uname1, "ops_boss");

        // 2. External SSO user presenting verified email of a system-role account MUST NOT take over local_uid
        let email_attacker = json!({
            "sub": "ext-email-attacker",
            "preferred_username": "someone",
            "email": "ops@corp.local",
            "email_verified": true
        });
        let (uid_email, _, _) = resolve_or_provision_sso_user(
            &db,
            &crypto,
            2,
            &email_attacker,
            true,
            None,
            "viewer",
            &now,
        )
        .await
        .unwrap();
        assert_ne!(
            uid_email, local_uid,
            "SSO must NOT auto-link onto a user holding privileged system roles"
        );

        // 3. Unsanitized claim ("alice!") logging in twice MUST map to the exact same user (no duplicates!)
        let punct_profile = json!({
            "sub": "idp-user-alice",
            "preferred_username": "alice!",
            "name": "Alice"
        });
        let (a_uid1, a_uname1, _) = resolve_or_provision_sso_user(
            &db,
            &crypto,
            1,
            &punct_profile,
            true,
            None,
            "viewer",
            &now,
        )
        .await
        .unwrap();
        let (a_uid2, a_uname2, _) = resolve_or_provision_sso_user(
            &db,
            &crypto,
            1,
            &punct_profile,
            true,
            None,
            "viewer",
            &now,
        )
        .await
        .unwrap();
        assert_eq!(a_uid1, a_uid2, "repeated SSO login with punctuation in username must not create duplicate users");
        assert_eq!(a_uname1, a_uname2);

        // 4. Same preferred_username on provider #2 MUST NOT log into provider #1's user
        let other_provider_profile = json!({
            "sub": "idp2-other-alice",
            "preferred_username": "alice!",
            "name": "Other Alice"
        });
        let (b_uid, _, _) = resolve_or_provision_sso_user(
            &db,
            &crypto,
            2,
            &other_provider_profile,
            true,
            None,
            "viewer",
            &now,
        )
        .await
        .unwrap();
        assert_ne!(b_uid, a_uid1, "different SSO provider must not collide with provider #1 user");
    }
}
