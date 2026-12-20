use crate::api::middleware::{extract_client_ip, require_project_perm, require_system_perm};
use crate::crypto::CryptoService;
use crate::db::now_iso;
use crate::domain::rbac::{AuthUser, ALL_PERMISSIONS};
use crate::error::{ApiError, ApiResult};
use crate::services::alerting::ensure_default_alert_rules;
use crate::services::audit::record_audit;
use crate::AppState;
use axum::{
    extract::{Path, State},
    http::HeaderMap,
    routing::{delete, get, post, put},
    Json, Router,
};
use serde::Deserialize;
use serde_json::{json, Value};

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/permissions", get(list_permissions))
        .route("/roles", get(list_roles).post(create_role))
        .route("/roles/{id}", put(update_role).delete(delete_role))
        .route("/users", get(list_users).post(create_user))
        .route("/users/{id}", put(update_user).delete(delete_user))
        .route("/users/{id}/reset-password", post(reset_user_password))
        .route("/projects", get(list_projects).post(create_project))
        .route("/projects/{id}", put(update_project).delete(delete_project))
        .route(
            "/projects/{id}/members",
            get(list_project_members).post(upsert_project_member),
        )
        .route(
            "/projects/{id}/members/{user_id}",
            delete(remove_project_member),
        )
        .route("/api-tokens", get(list_api_tokens).post(create_api_token))
        .route("/api-tokens/{id}", delete(revoke_api_token))
        .route(
            "/projects/{pid}/acls",
            get(list_resource_acls).post(upsert_resource_acl),
        )
        .route("/projects/{pid}/acls/{id}", delete(delete_resource_acl))
}

async fn list_permissions(_user: AuthUser) -> ApiResult<Json<Value>> {
    let items: Vec<Value> = ALL_PERMISSIONS
        .iter()
        .map(|(code, label)| json!({ "code": code, "label": label }))
        .collect();
    Ok(Json(json!({ "items": items })))
}

async fn list_roles(State(state): State<AppState>, _user: AuthUser) -> ApiResult<Json<Value>> {
    let rows = state
        .db
        .fetch_all("SELECT * FROM roles ORDER BY is_builtin DESC, id ASC", vec![])
        .await?;
    let items: Vec<Value> = rows
        .into_iter()
        .map(|r| {
            json!({
                "id": r.get_i64("id").unwrap_or(0),
                "code": r.get_str("code").unwrap_or_default(),
                "name": r.get_str("name").unwrap_or_default(),
                "description": r.get_opt_str("description").ok().flatten(),
                "scope": r.get_str("scope").unwrap_or_default(),
                "permissions": r.get_json("permissions_json"),
                "is_builtin": r.get_bool("is_builtin").unwrap_or(false),
                "created_at": r.get_str("created_at").unwrap_or_default(),
            })
        })
        .collect();
    Ok(Json(json!({ "items": items })))
}

#[derive(Deserialize)]
struct RoleUpsertIn {
    code: Option<String>,
    name: String,
    description: Option<String>,
    scope: Option<String>,
    permissions: Vec<String>,
}

fn ensure_actor_can_grant_role_perms(
    actor: &AuthUser,
    scope: &str,
    perms: &[String],
) -> ApiResult<()> {
    if actor.is_effective_super_admin() {
        return Ok(());
    }
    if perms.iter().any(|p| p.trim() == "*") {
        return Err(ApiError::forbidden("仅超级管理员可创建或授予通配符 (*) 权限"));
    }
    if scope == "system" {
        for p in perms {
            let trimmed = p.trim();
            if !trimmed.is_empty() && !actor.has_system_perm(trimmed) {
                return Err(ApiError::forbidden(format!(
                    "权限不足：不能创建或授予超出自身权限范围的系统权限 '{}'",
                    trimmed
                )));
            }
        }
    }
    Ok(())
}

async fn ensure_actor_can_manage_target_user(
    db: &crate::db::MetaDb,
    actor: &AuthUser,
    target_id: i64,
    target_is_super_admin: bool,
) -> ApiResult<()> {
    if actor.is_effective_super_admin() {
        return Ok(());
    }
    if target_is_super_admin {
        return Err(ApiError::forbidden("仅超级管理员可管理超级管理员账号"));
    }
    let rows = db
        .fetch_all(
            "SELECT r.permissions_json FROM user_system_roles usr JOIN roles r ON r.id = usr.role_id WHERE usr.user_id = ?",
            vec![target_id.into()],
        )
        .await?;
    for row in rows {
        let perms: Vec<String> =
            serde_json::from_str(&row.get_str("permissions_json")?).unwrap_or_default();
        for p in perms {
            let trimmed = p.trim();
            if trimmed == "*" || (!trimmed.is_empty() && !actor.has_system_perm(trimmed)) {
                return Err(ApiError::forbidden(
                    "权限不足：不能修改、重置密码或删除拥有更高系统权限的账号",
                ));
            }
        }
    }
    Ok(())
}

async fn create_role(
    State(state): State<AppState>,
    user: AuthUser,
    headers: HeaderMap,
    Json(body): Json<RoleUpsertIn>,
) -> ApiResult<Json<Value>> {
    require_system_perm(&user, "iam:manage")?;
    let code = body
        .code
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| ApiError::bad_request("角色编码不能为空"))?;
    let scope = body.scope.as_deref().unwrap_or("project");
    if scope != "system" && scope != "project" {
        return Err(ApiError::bad_request("scope 仅支持 system 或 project"));
    }
    ensure_actor_can_grant_role_perms(&user, scope, &body.permissions)?;
    let now = now_iso();
    let perms_json = serde_json::to_string(&body.permissions)?;
    let id = state
        .db
        .insert_returning_id(
            "INSERT INTO roles (code, name, description, scope, permissions_json, is_builtin, created_at, updated_at) \
             VALUES (?, ?, ?, ?, ?, 0, ?, ?)",
            vec![
                code.into(),
                body.name.trim().into(),
                body.description.clone().into(),
                scope.into(),
                perms_json.into(),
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
        "iam.role.create",
        "role",
        Some(id),
        json!({ "code": code, "name": body.name }),
    )
    .await;
    Ok(Json(json!({ "id": id, "ok": true })))
}

async fn update_role(
    State(state): State<AppState>,
    user: AuthUser,
    Path(role_id): Path<i64>,
    headers: HeaderMap,
    Json(body): Json<RoleUpsertIn>,
) -> ApiResult<Json<Value>> {
    require_system_perm(&user, "iam:manage")?;
    let row = state
        .db
        .fetch_optional(
            "SELECT is_builtin, scope, permissions_json FROM roles WHERE id = ?",
            vec![role_id.into()],
        )
        .await?
        .ok_or_else(|| ApiError::not_found("角色不存在"))?;
    if row.get_bool("is_builtin")? {
        return Err(ApiError::bad_request("系统预置角色不可修改"));
    }
    let role_scope = row.get_str("scope")?;
    let existing_perms: Vec<String> =
        serde_json::from_str(&row.get_str("permissions_json")?).unwrap_or_default();
    ensure_actor_can_grant_role_perms(&user, &role_scope, &existing_perms)?;
    ensure_actor_can_grant_role_perms(&user, &role_scope, &body.permissions)?;
    let perms_json = serde_json::to_string(&body.permissions)?;
    state
        .db
        .execute(
            "UPDATE roles SET name = ?, description = ?, permissions_json = ?, updated_at = ? WHERE id = ?",
            vec![
                body.name.trim().into(),
                body.description.clone().into(),
                perms_json.into(),
                now_iso().into(),
                role_id.into(),
            ],
        )
        .await?;
    record_audit(
        &state.db,
        None,
        Some(user.id),
        Some(&user.username),
        extract_client_ip(&headers).as_deref(),
        "iam.role.update",
        "role",
        Some(role_id),
        json!({ "name": body.name }),
    )
    .await;
    Ok(Json(json!({ "ok": true })))
}

async fn delete_role(
    State(state): State<AppState>,
    user: AuthUser,
    Path(role_id): Path<i64>,
) -> ApiResult<Json<Value>> {
    require_system_perm(&user, "iam:manage")?;
    let row = state
        .db
        .fetch_optional(
            "SELECT is_builtin, scope, permissions_json FROM roles WHERE id = ?",
            vec![role_id.into()],
        )
        .await?
        .ok_or_else(|| ApiError::not_found("角色不存在"))?;
    if row.get_bool("is_builtin")? {
        return Err(ApiError::bad_request("系统预置角色不可删除"));
    }
    let scope = row.get_str("scope")?;
    let perms: Vec<String> =
        serde_json::from_str(&row.get_str("permissions_json")?).unwrap_or_default();
    ensure_actor_can_grant_role_perms(&user, &scope, &perms)?;
    let used_proj = state
        .db
        .fetch_count(
            "SELECT COUNT(*) AS cnt FROM project_members WHERE role_id = ?",
            vec![role_id.into()],
        )
        .await?;
    if used_proj > 0 {
        return Err(ApiError::conflict("该角色仍被项目成员引用，无法删除"));
    }
    let used_sys = state
        .db
        .fetch_count(
            "SELECT COUNT(*) AS cnt FROM user_system_roles WHERE role_id = ?",
            vec![role_id.into()],
        )
        .await?;
    if used_sys > 0 {
        return Err(ApiError::conflict("该系统角色仍被用户引用，请先解绑后再删除"));
    }
    state
        .db
        .execute("DELETE FROM roles WHERE id = ?", vec![role_id.into()])
        .await?;
    Ok(Json(json!({ "ok": true })))
}

async fn list_users(State(state): State<AppState>, user: AuthUser) -> ApiResult<Json<Value>> {
    if !user.has_system_perm("iam:manage") && !user.has_system_perm("project:manage") {
        let pat_allows_dir = user.token_project_id.is_none()
            && user.token_scopes.as_ref().is_none_or(|s| {
                s.contains("*")
                    || s.contains("iam:manage")
                    || s.contains("project:manage")
                    || s.contains("member:manage")
            });
        // Allow project managers (any project role granting project:manage / member:manage / *)
        // to list the user directory for adding project members or resource ACLs.
        let is_any_proj_admin = if pat_allows_dir {
            let prows = state
                .db
                .fetch_all(
                    "SELECT r.permissions_json FROM project_members pm JOIN roles r ON r.id = pm.role_id \
                     WHERE pm.user_id = ?",
                    vec![user.id.into()],
                )
                .await?;
            prows.into_iter().any(|pr| {
                let perms: Vec<String> = pr
                    .get_str("permissions_json")
                    .ok()
                    .and_then(|s| serde_json::from_str(&s).ok())
                    .unwrap_or_default();
                perms.iter().any(|p| {
                    matches!(p.trim(), "*" | "project:manage" | "member:manage")
                })
            })
        } else {
            false
        };
        if !is_any_proj_admin {
            return Err(ApiError::forbidden("缺少用户查看权限"));
        }
    }
    let rows = state
        .db
        .fetch_all("SELECT * FROM users ORDER BY id ASC", vec![])
        .await?;
    let mut items = Vec::with_capacity(rows.len());
    for r in rows {
        let uid = r.get_i64("id")?;
        let sys_roles = state
            .db
            .fetch_all(
                "SELECT r.id, r.code, r.name FROM user_system_roles usr JOIN roles r ON r.id = usr.role_id WHERE usr.user_id = ?",
                vec![uid.into()],
            )
            .await?
            .into_iter()
            .map(|rr| {
                json!({
                    "id": rr.get_i64("id").unwrap_or(0),
                    "code": rr.get_str("code").unwrap_or_default(),
                    "name": rr.get_str("name").unwrap_or_default(),
                })
            })
            .collect::<Vec<_>>();
        items.push(json!({
            "id": uid,
            "username": r.get_str("username")?,
            "email": r.get_opt_str("email")?,
            "display_name": r.get_str("display_name")?,
            "status": r.get_str("status")?,
            "is_super_admin": r.get_bool("is_super_admin")?,
            "failed_login_count": r.get_i64("failed_login_count").unwrap_or(0),
            "locked_until": r.get_opt_str("locked_until").ok().flatten(),
            "system_roles": sys_roles,
            "last_login_at": r.get_opt_str("last_login_at")?,
            "created_at": r.get_str("created_at")?,
        }));
    }
    Ok(Json(json!({ "items": items })))
}

#[derive(Deserialize)]
struct CreateUserIn {
    username: String,
    password: String,
    display_name: Option<String>,
    email: Option<String>,
    is_super_admin: Option<bool>,
    system_role_ids: Option<Vec<i64>>,
}

async fn validate_system_role_ids(
    db: &crate::db::MetaDb,
    actor: &AuthUser,
    role_ids: &[i64],
) -> ApiResult<()> {
    for &rid in role_ids {
        let rrow = db
            .fetch_optional(
                "SELECT scope, permissions_json FROM roles WHERE id = ?",
                vec![rid.into()],
            )
            .await?
            .ok_or_else(|| ApiError::bad_request(format!("指定的角色 #{} 不存在", rid)))?;
        if rrow.get_str("scope")? != "system" {
            return Err(ApiError::bad_request(format!(
                "角色 #{} 不是系统级 (system) 角色",
                rid
            )));
        }
        let perms: Vec<String> =
            serde_json::from_str(&rrow.get_str("permissions_json")?).unwrap_or_default();
        ensure_actor_can_grant_role_perms(actor, "system", &perms)?;
    }
    Ok(())
}

async fn create_user(
    State(state): State<AppState>,
    user: AuthUser,
    headers: HeaderMap,
    Json(body): Json<CreateUserIn>,
) -> ApiResult<Json<Value>> {
    require_system_perm(&user, "iam:manage")?;
    let want_super = body.is_super_admin.unwrap_or(false);
    if want_super && !user.is_effective_super_admin() {
        return Err(ApiError::forbidden("仅超级管理员可创建超级管理员账号"));
    }
    if let Some(ref rids) = body.system_role_ids {
        validate_system_role_ids(&state.db, &user, rids).await?;
    }
    let uname = body.username.trim();
    if uname.len() < 3 || uname.len() > 64 {
        return Err(ApiError::bad_request("用户名长度应为 3~64 个字符"));
    }
    if body.password.len() < 6 {
        return Err(ApiError::bad_request("密码长度至少为 6 位"));
    }
    let display = body
        .display_name
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(uname);
    let hash = state
        .crypto
        .hash_password_async(body.password.clone())
        .await?;
    let now = now_iso();
    let uid = state
        .db
        .insert_returning_id(
            "INSERT INTO users (username, email, display_name, password_hash, status, is_super_admin, created_at, updated_at) \
             VALUES (?, ?, ?, ?, 'active', ?, ?, ?)",
            vec![
                uname.into(),
                body.email.clone().into(),
                display.into(),
                hash.into(),
                want_super.into(),
                now.clone().into(),
                now.clone().into(),
            ],
        )
        .await?;
    if let Some(rids) = body.system_role_ids {
        for rid in rids {
            let _ = state
                .db
                .execute(
                    "INSERT INTO user_system_roles (user_id, role_id, created_at) VALUES (?, ?, ?)",
                    vec![uid.into(), rid.into(), now.clone().into()],
                )
                .await;
        }
    }
    record_audit(
        &state.db,
        None,
        Some(user.id),
        Some(&user.username),
        extract_client_ip(&headers).as_deref(),
        "iam.user.create",
        "user",
        Some(uid),
        json!({ "username": uname }),
    )
    .await;
    Ok(Json(json!({ "id": uid, "ok": true })))
}

#[derive(Deserialize)]
struct UpdateUserIn {
    display_name: Option<String>,
    email: Option<String>,
    status: Option<String>,
    is_super_admin: Option<bool>,
    system_role_ids: Option<Vec<i64>>,
    unlock: Option<bool>,
}

async fn update_user(
    State(state): State<AppState>,
    user: AuthUser,
    Path(target_id): Path<i64>,
    headers: HeaderMap,
    Json(body): Json<UpdateUserIn>,
) -> ApiResult<Json<Value>> {
    require_system_perm(&user, "iam:manage")?;
    let row = state
        .db
        .fetch_optional("SELECT * FROM users WHERE id = ?", vec![target_id.into()])
        .await?
        .ok_or_else(|| ApiError::not_found("用户不存在"))?;
    let display = body
        .display_name
        .unwrap_or(row.get_str("display_name")?);
    let email = body.email.or(row.get_opt_str("email")?);
    let status = body.status.unwrap_or(row.get_str("status")?);
    let was_super = row.get_bool("is_super_admin")?;
    let is_super = body.is_super_admin.unwrap_or(was_super);
    if (was_super || is_super) && !user.is_effective_super_admin() {
        return Err(ApiError::forbidden(
            "仅超级管理员可修改超级管理员账号或授予超级管理员权限",
        ));
    }
    ensure_actor_can_manage_target_user(&state.db, &user, target_id, was_super).await?;
    if let Some(ref rids) = body.system_role_ids {
        validate_system_role_ids(&state.db, &user, rids).await?;
    }
    if target_id == user.id && (status != "active" || (was_super && !is_super)) {
        return Err(ApiError::bad_request("不能禁用自身账号或取消自身超级管理员权限"));
    }
    let now = now_iso();
    if body.unlock.unwrap_or(false) {
        state
            .db
            .execute(
                "UPDATE users SET display_name = ?, email = ?, status = ?, is_super_admin = ?, failed_login_count = 0, locked_until = NULL, updated_at = ? WHERE id = ?",
                vec![
                    display.into(),
                    email.into(),
                    status.into(),
                    is_super.into(),
                    now.clone().into(),
                    target_id.into(),
                ],
            )
            .await?;
    } else {
        state
            .db
            .execute(
                "UPDATE users SET display_name = ?, email = ?, status = ?, is_super_admin = ?, updated_at = ? WHERE id = ?",
                vec![
                    display.into(),
                    email.into(),
                    status.into(),
                    is_super.into(),
                    now.clone().into(),
                    target_id.into(),
                ],
            )
            .await?;
    }
    if let Some(rids) = body.system_role_ids {
        state
            .db
            .execute(
                "DELETE FROM user_system_roles WHERE user_id = ?",
                vec![target_id.into()],
            )
            .await?;
        for rid in rids {
            let _ = state
                .db
                .execute(
                    "INSERT INTO user_system_roles (user_id, role_id, created_at) VALUES (?, ?, ?)",
                    vec![target_id.into(), rid.into(), now.clone().into()],
                )
                .await;
        }
    }
    record_audit(
        &state.db,
        None,
        Some(user.id),
        Some(&user.username),
        extract_client_ip(&headers).as_deref(),
        "iam.user.update",
        "user",
        Some(target_id),
        json!({ "is_super_admin": is_super }),
    )
    .await;
    Ok(Json(json!({ "ok": true })))
}

#[derive(Deserialize)]
struct ResetPassIn {
    new_password: String,
}

async fn reset_user_password(
    State(state): State<AppState>,
    user: AuthUser,
    Path(target_id): Path<i64>,
    headers: HeaderMap,
    Json(body): Json<ResetPassIn>,
) -> ApiResult<Json<Value>> {
    require_system_perm(&user, "iam:manage")?;
    if body.new_password.len() < 6 {
        return Err(ApiError::bad_request("密码长度至少为 6 位"));
    }
    let target = state
        .db
        .fetch_optional(
            "SELECT username, is_super_admin FROM users WHERE id = ?",
            vec![target_id.into()],
        )
        .await?
        .ok_or_else(|| ApiError::not_found("用户不存在"))?;
    ensure_actor_can_manage_target_user(
        &state.db,
        &user,
        target_id,
        target.get_bool("is_super_admin")?,
    )
    .await?;
    let hash = state
        .crypto
        .hash_password_async(body.new_password.clone())
        .await?;
    let now = now_iso();
    let affected = state
        .db
        .execute(
            "UPDATE users SET password_hash = ?, failed_login_count = 0, locked_until = NULL, updated_at = ? WHERE id = ?",
            vec![hash.into(), now.clone().into(), target_id.into()],
        )
        .await?;
    if affected == 0 {
        return Err(ApiError::not_found("用户不存在"));
    }
    let _ = state
        .db
        .execute(
            "UPDATE refresh_tokens SET revoked_at = ? WHERE user_id = ? AND revoked_at IS NULL",
            vec![now.into(), target_id.into()],
        )
        .await;
    record_audit(
        &state.db,
        None,
        Some(user.id),
        Some(&user.username),
        extract_client_ip(&headers).as_deref(),
        "iam.user.reset_password",
        "user",
        Some(target_id),
        json!({ "target_username": target.get_str("username").unwrap_or_default() }),
    )
    .await;
    Ok(Json(json!({ "ok": true })))
}

async fn delete_user(
    State(state): State<AppState>,
    user: AuthUser,
    Path(target_id): Path<i64>,
) -> ApiResult<Json<Value>> {
    require_system_perm(&user, "iam:manage")?;
    if target_id == user.id {
        return Err(ApiError::bad_request("不能删除当前登录账号"));
    }
    let target = state
        .db
        .fetch_optional(
            "SELECT is_super_admin FROM users WHERE id = ?",
            vec![target_id.into()],
        )
        .await?
        .ok_or_else(|| ApiError::not_found("用户不存在"))?;
    ensure_actor_can_manage_target_user(
        &state.db,
        &user,
        target_id,
        target.get_bool("is_super_admin")?,
    )
    .await?;
    state
        .db
        .execute("DELETE FROM users WHERE id = ?", vec![target_id.into()])
        .await?;
    Ok(Json(json!({ "ok": true })))
}

async fn list_projects(State(state): State<AppState>, user: AuthUser) -> ApiResult<Json<Value>> {
    let rows = if user.has_system_perm("project:read") {
        state
            .db
            .fetch_all("SELECT * FROM projects ORDER BY id ASC", vec![])
            .await?
    } else {
        state
            .db
            .fetch_all(
                "SELECT p.* FROM projects p JOIN project_members pm ON pm.project_id = p.id \
                 WHERE pm.user_id = ? ORDER BY p.id ASC",
                vec![user.id.into()],
            )
            .await?
    };
    let mut items = Vec::with_capacity(rows.len());
    for r in rows {
        let pid = r.get_i64("id")?;
        if let Some(tpid) = user.token_project_id {
            if tpid != pid {
                continue;
            }
        }
        let ds_cnt = state
            .db
            .fetch_count(
                "SELECT COUNT(*) AS cnt FROM data_sources WHERE project_id = ?",
                vec![pid.into()],
            )
            .await?;
        let task_cnt = state
            .db
            .fetch_count(
                "SELECT COUNT(*) AS cnt FROM sync_tasks WHERE project_id = ?",
                vec![pid.into()],
            )
            .await?;
        let mem_cnt = state
            .db
            .fetch_count(
                "SELECT COUNT(*) AS cnt FROM project_members WHERE project_id = ?",
                vec![pid.into()],
            )
            .await?;
        items.push(json!({
            "id": pid,
            "code": r.get_str("code")?,
            "name": r.get_str("name")?,
            "description": r.get_opt_str("description")?,
            "status": r.get_str("status")?,
            "datasource_count": ds_cnt,
            "task_count": task_cnt,
            "member_count": mem_cnt,
            "created_at": r.get_str("created_at")?,
        }));
    }
    Ok(Json(json!({ "items": items })))
}

#[derive(Deserialize)]
struct ProjectUpsertIn {
    code: Option<String>,
    name: String,
    description: Option<String>,
}

async fn create_project(
    State(state): State<AppState>,
    user: AuthUser,
    headers: HeaderMap,
    Json(body): Json<ProjectUpsertIn>,
) -> ApiResult<Json<Value>> {
    require_system_perm(&user, "iam:manage")?;
    let code = body
        .code
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| ApiError::bad_request("项目标识 code 不能为空"))?;
    let now = now_iso();
    let pid = state
        .db
        .insert_returning_id(
            "INSERT INTO projects (code, name, description, status, created_by, created_at, updated_at) \
             VALUES (?, ?, ?, 'active', ?, ?, ?)",
            vec![
                code.into(),
                body.name.trim().into(),
                body.description.clone().into(),
                Some(user.id).into(),
                now.clone().into(),
                now.clone().into(),
            ],
        )
        .await?;
    // Auto-add creator as project_admin and seed default alert rules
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
                vec![pid.into(), user.id.into(), rid.into(), now.clone().into(), now.into()],
            )
            .await;
    }
    let _ = ensure_default_alert_rules(&state.db, Some(pid)).await;
    record_audit(
        &state.db,
        Some(pid),
        Some(user.id),
        Some(&user.username),
        extract_client_ip(&headers).as_deref(),
        "project.create",
        "project",
        Some(pid),
        json!({ "code": code, "name": body.name }),
    )
    .await;
    Ok(Json(json!({ "id": pid, "ok": true })))
}

async fn update_project(
    State(state): State<AppState>,
    user: AuthUser,
    Path(pid): Path<i64>,
    Json(body): Json<ProjectUpsertIn>,
) -> ApiResult<Json<Value>> {
    require_project_perm(&state.db, &user, pid, "project:manage").await?;
    state
        .db
        .execute(
            "UPDATE projects SET name = ?, description = ?, updated_at = ? WHERE id = ?",
            vec![
                body.name.trim().into(),
                body.description.into(),
                now_iso().into(),
                pid.into(),
            ],
        )
        .await?;
    Ok(Json(json!({ "ok": true })))
}

async fn delete_project(
    State(state): State<AppState>,
    user: AuthUser,
    Path(pid): Path<i64>,
) -> ApiResult<Json<Value>> {
    require_system_perm(&user, "iam:manage")?;
    let row = state
        .db
        .fetch_optional("SELECT code FROM projects WHERE id = ?", vec![pid.into()])
        .await?
        .ok_or_else(|| ApiError::not_found("项目不存在"))?;
    if row.get_str("code")? == "default" {
        return Err(ApiError::bad_request("默认工作空间不可删除"));
    }
    let running = state
        .db
        .fetch_count(
            "SELECT COUNT(*) AS cnt FROM sync_tasks WHERE project_id = ? AND status IN ('starting', 'running', 'running_snapshot', 'running_incremental')",
            vec![pid.into()],
        )
        .await?;
    if running > 0 {
        return Err(ApiError::conflict("项目内仍有运行中的同步任务，请先停止后再删除"));
    }
    let exclusive_rgs = state
        .db
        .fetch_count(
            "SELECT COUNT(*) AS cnt FROM resource_groups WHERE project_id = ?",
            vec![pid.into()],
        )
        .await?;
    if exclusive_rgs > 0 {
        return Err(ApiError::conflict(
            "项目下仍有专属资源组，请先清理或迁移后再删除项目",
        ));
    }
    state
        .db
        .execute("DELETE FROM projects WHERE id = ?", vec![pid.into()])
        .await?;
    Ok(Json(json!({ "ok": true })))
}

async fn list_project_members(
    State(state): State<AppState>,
    user: AuthUser,
    Path(pid): Path<i64>,
) -> ApiResult<Json<Value>> {
    require_project_perm(&state.db, &user, pid, "project:read").await?;
    let rows = state
        .db
        .fetch_all(
            "SELECT pm.id, pm.user_id, pm.role_id, u.username, u.display_name, u.email, r.code AS role_code, r.name AS role_name, pm.created_at \
             FROM project_members pm \
             JOIN users u ON u.id = pm.user_id \
             JOIN roles r ON r.id = pm.role_id \
             WHERE pm.project_id = ? ORDER BY pm.id ASC",
            vec![pid.into()],
        )
        .await?;
    let items: Vec<Value> = rows
        .into_iter()
        .map(|r| {
            json!({
                "id": r.get_i64("id").unwrap_or(0),
                "user_id": r.get_i64("user_id").unwrap_or(0),
                "role_id": r.get_i64("role_id").unwrap_or(0),
                "username": r.get_str("username").unwrap_or_default(),
                "display_name": r.get_str("display_name").unwrap_or_default(),
                "email": r.get_opt_str("email").ok().flatten(),
                "role_code": r.get_str("role_code").unwrap_or_default(),
                "role_name": r.get_str("role_name").unwrap_or_default(),
                "created_at": r.get_str("created_at").unwrap_or_default(),
            })
        })
        .collect();
    Ok(Json(json!({ "items": items })))
}

#[derive(Deserialize)]
struct MemberUpsertIn {
    user_id: i64,
    role_id: i64,
}

async fn upsert_project_member(
    State(state): State<AppState>,
    user: AuthUser,
    Path(pid): Path<i64>,
    headers: HeaderMap,
    Json(body): Json<MemberUpsertIn>,
) -> ApiResult<Json<Value>> {
    require_project_perm(&state.db, &user, pid, "project:manage").await?;
    let role_row = state
        .db
        .fetch_optional("SELECT scope FROM roles WHERE id = ?", vec![body.role_id.into()])
        .await?
        .ok_or_else(|| ApiError::bad_request("指定的角色不存在"))?;
    if role_row.get_str("scope")? != "project" {
        return Err(ApiError::bad_request("项目成员仅允许分配项目级 (project) 角色"));
    }
    let now = now_iso();
    let existing = state
        .db
        .fetch_optional(
            "SELECT id FROM project_members WHERE project_id = ? AND user_id = ?",
            vec![pid.into(), body.user_id.into()],
        )
        .await?;
    if let Some(row) = existing {
        state
            .db
            .execute(
                "UPDATE project_members SET role_id = ?, updated_at = ? WHERE id = ?",
                vec![body.role_id.into(), now.into(), row.get_i64("id")?.into()],
            )
            .await?;
    } else {
        state
            .db
            .execute(
                "INSERT INTO project_members (project_id, user_id, role_id, created_at, updated_at) VALUES (?, ?, ?, ?, ?)",
                vec![
                    pid.into(),
                    body.user_id.into(),
                    body.role_id.into(),
                    now.clone().into(),
                    now.into(),
                ],
            )
            .await?;
    }
    record_audit(
        &state.db,
        Some(pid),
        Some(user.id),
        Some(&user.username),
        extract_client_ip(&headers).as_deref(),
        "project.member.upsert",
        "project_member",
        Some(body.user_id),
        json!({ "role_id": body.role_id }),
    )
    .await;
    Ok(Json(json!({ "ok": true })))
}

async fn remove_project_member(
    State(state): State<AppState>,
    user: AuthUser,
    Path((pid, uid)): Path<(i64, i64)>,
) -> ApiResult<Json<Value>> {
    require_project_perm(&state.db, &user, pid, "project:manage").await?;
    state
        .db
        .execute(
            "DELETE FROM project_members WHERE project_id = ? AND user_id = ?",
            vec![pid.into(), uid.into()],
        )
        .await?;
    Ok(Json(json!({ "ok": true })))
}

async fn list_api_tokens(State(state): State<AppState>, user: AuthUser) -> ApiResult<Json<Value>> {
    if user.is_api_token {
        return Err(ApiError::forbidden(
            "API Token 不允许查看 API Token 列表，请使用登录会话操作",
        ));
    }
    let rows = state
        .db
        .fetch_all(
            "SELECT id, project_id, name, token_prefix, scopes_json, expires_at, last_used_at, revoked_at, created_at \
             FROM api_tokens WHERE user_id = ? ORDER BY id DESC",
            vec![user.id.into()],
        )
        .await?;
    let items: Vec<Value> = rows
        .into_iter()
        .map(|r| {
            json!({
                "id": r.get_i64("id").unwrap_or(0),
                "project_id": r.get_opt_i64("project_id").ok().flatten(),
                "name": r.get_str("name").unwrap_or_default(),
                "token_prefix": r.get_str("token_prefix").unwrap_or_default(),
                "scopes": r.get_json("scopes_json"),
                "expires_at": r.get_opt_str("expires_at").ok().flatten(),
                "last_used_at": r.get_opt_str("last_used_at").ok().flatten(),
                "revoked_at": r.get_opt_str("revoked_at").ok().flatten(),
                "created_at": r.get_str("created_at").unwrap_or_default(),
            })
        })
        .collect();
    Ok(Json(json!({ "items": items })))
}

#[derive(Deserialize)]
struct CreateApiTokenIn {
    name: String,
    project_id: Option<i64>,
    scopes: Option<Vec<String>>,
    expires_days: Option<i64>,
}

async fn create_api_token(
    State(state): State<AppState>,
    user: AuthUser,
    Json(body): Json<CreateApiTokenIn>,
) -> ApiResult<Json<Value>> {
    if user.is_api_token {
        return Err(ApiError::forbidden(
            "API Token 不允许创建新的 API Token，请使用登录会话操作",
        ));
    }
    let scopes: Vec<String> = match body.scopes {
        Some(raw) => {
            let cleaned: Vec<String> = raw
                .into_iter()
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect();
            if cleaned.is_empty() {
                return Err(ApiError::bad_request(
                    "API Token scopes 不能为空，至少需要指定一个权限范围（或 '*'）",
                ));
            }
            cleaned
        }
        None => vec!["*".into()],
    };
    let raw = CryptoService::generate_random_token("rcdc_pat_", 24);
    let prefix = raw[..raw.len().min(16)].to_string();
    let hash = CryptoService::sha256_hex(&raw);
    let scopes_json = serde_json::to_string(&scopes)?;
    let expires_at = body
        .expires_days
        .map(|d| crate::db::iso_after_secs(d.clamp(1, 3650) * 86400));
    let id = state
        .db
        .insert_returning_id(
            "INSERT INTO api_tokens (user_id, project_id, name, token_prefix, token_hash, scopes_json, expires_at, created_at) \
             VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            vec![
                user.id.into(),
                body.project_id.into(),
                body.name.trim().into(),
                prefix.clone().into(),
                hash.into(),
                scopes_json.into(),
                expires_at.into(),
                now_iso().into(),
            ],
        )
        .await?;
    Ok(Json(json!({
        "id": id,
        "token": raw,
        "token_prefix": prefix,
        "message": "请立即妥善保存此 Token，关闭后将无法再次查看明文",
    })))
}

async fn revoke_api_token(
    State(state): State<AppState>,
    user: AuthUser,
    Path(id): Path<i64>,
) -> ApiResult<Json<Value>> {
    if user.is_api_token {
        return Err(ApiError::forbidden(
            "API Token 不允许吊销 API Token，请使用登录会话操作",
        ));
    }
    state
        .db
        .execute(
            "UPDATE api_tokens SET revoked_at = ? WHERE id = ? AND user_id = ?",
            vec![now_iso().into(), id.into(), user.id.into()],
        )
        .await?;
    Ok(Json(json!({ "ok": true })))
}

async fn list_resource_acls(
    State(state): State<AppState>,
    user: AuthUser,
    Path(pid): Path<i64>,
) -> ApiResult<Json<Value>> {
    require_project_perm(&state.db, &user, pid, "project:manage").await?;
    let rows = state
        .db
        .fetch_all(
            "SELECT a.*, u.username, u.display_name FROM resource_acls a \
             JOIN users u ON u.id = a.user_id \
             WHERE a.project_id = ? ORDER BY a.id DESC",
            vec![pid.into()],
        )
        .await?;
    let items: Vec<Value> = rows
        .into_iter()
        .map(|r| {
            json!({
                "id": r.get_i64("id").unwrap_or(0),
                "project_id": r.get_i64("project_id").unwrap_or(0),
                "resource_type": r.get_str("resource_type").unwrap_or_default(),
                "resource_id": r.get_i64("resource_id").unwrap_or(0),
                "user_id": r.get_i64("user_id").unwrap_or(0),
                "username": r.get_str("username").unwrap_or_default(),
                "display_name": r.get_str("display_name").unwrap_or_default(),
                "effect": r.get_str("effect").unwrap_or_else(|_| "allow".into()),
                "actions": r.get_json("actions_json"),
                "created_at": r.get_str("created_at").unwrap_or_default(),
            })
        })
        .collect();
    Ok(Json(json!({ "items": items })))
}

#[derive(Deserialize)]
struct ResourceAclUpsertIn {
    resource_type: String, // "datasource" | "task"
    resource_id: i64,
    user_id: i64,
    effect: String, // "allow" | "deny"
    actions: Vec<String>,
}

async fn upsert_resource_acl(
    State(state): State<AppState>,
    user: AuthUser,
    Path(pid): Path<i64>,
    headers: HeaderMap,
    Json(body): Json<ResourceAclUpsertIn>,
) -> ApiResult<Json<Value>> {
    require_project_perm(&state.db, &user, pid, "project:manage").await?;
    let rtype = body.resource_type.trim().to_ascii_lowercase();
    if rtype != "datasource" && rtype != "task" {
        return Err(ApiError::bad_request("resource_type 仅支持 datasource 或 task"));
    }
    let effect = body.effect.trim().to_ascii_lowercase();
    if effect != "allow" && effect != "deny" {
        return Err(ApiError::bad_request("effect 仅支持 allow 或 deny"));
    }
    if body.actions.is_empty() {
        return Err(ApiError::bad_request("至少选择一个权限动作 (read/write/operate)"));
    }
    let actions_json = serde_json::to_string(&body.actions)?;
    let now = now_iso();
    let existing = state
        .db
        .fetch_optional(
            "SELECT id FROM resource_acls WHERE project_id = ? AND resource_type = ? AND resource_id = ? AND user_id = ?",
            vec![
                pid.into(),
                rtype.clone().into(),
                body.resource_id.into(),
                body.user_id.into(),
            ],
        )
        .await?;
    let acl_id = if let Some(row) = existing {
        let aid = row.get_i64("id")?;
        state
            .db
            .execute(
                "UPDATE resource_acls SET effect = ?, actions_json = ?, updated_at = ? WHERE id = ?",
                vec![effect.clone().into(), actions_json.into(), now.into(), aid.into()],
            )
            .await?;
        aid
    } else {
        state
            .db
            .insert_returning_id(
                "INSERT INTO resource_acls (project_id, resource_type, resource_id, user_id, effect, actions_json, created_by, created_at, updated_at) \
                 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                vec![
                    pid.into(),
                    rtype.clone().into(),
                    body.resource_id.into(),
                    body.user_id.into(),
                    effect.clone().into(),
                    actions_json.into(),
                    Some(user.id).into(),
                    now.clone().into(),
                    now.into(),
                ],
            )
            .await?
    };
    record_audit(
        &state.db,
        Some(pid),
        Some(user.id),
        Some(&user.username),
        extract_client_ip(&headers).as_deref(),
        "iam.acl.upsert",
        &rtype,
        Some(body.resource_id),
        json!({ "user_id": body.user_id, "effect": effect, "actions": body.actions }),
    )
    .await;
    Ok(Json(json!({ "id": acl_id, "ok": true })))
}

async fn delete_resource_acl(
    State(state): State<AppState>,
    user: AuthUser,
    Path((pid, id)): Path<(i64, i64)>,
) -> ApiResult<Json<Value>> {
    require_project_perm(&state.db, &user, pid, "project:manage").await?;
    state
        .db
        .execute(
            "DELETE FROM resource_acls WHERE id = ? AND project_id = ?",
            vec![id.into(), pid.into()],
        )
        .await?;
    Ok(Json(json!({ "ok": true })))
}
