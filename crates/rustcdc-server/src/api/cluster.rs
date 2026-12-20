use crate::api::middleware::{
    extract_client_ip, require_cluster_read_perm, require_resource_perm, require_system_perm,
};
use crate::crypto::CryptoService;
use crate::db::{now_iso, DbRow};
use crate::domain::rbac::AuthUser;
use crate::error::{ApiError, ApiResult};
use crate::services::audit::record_audit;
use crate::services::orchestrator::enqueue_command;
use crate::AppState;
use axum::{
    extract::{Path, State},
    http::HeaderMap,
    routing::{get, post, put},
    Json, Router,
};
use serde::Deserialize;
use serde_json::{json, Value};

pub fn router() -> Router<AppState> {
    Router::new()
        .route(
            "/resource-groups",
            get(list_resource_groups).post(create_resource_group),
        )
        .route(
            "/resource-groups/{id}",
            put(update_resource_group).delete(delete_resource_group),
        )
        .route("/nodes", get(list_nodes).post(register_node))
        .route("/nodes/{id}", put(update_node).delete(delete_node))
        .route("/nodes/{id}/rotate-secret", post(rotate_node_secret))
        .route("/nodes/{id}/deploy-script", get(get_deploy_script))
        .route("/nodes/{id}/test-datasource", post(node_test_datasource))
        .route("/commands/{id}", get(get_command_status))
}

async fn list_resource_groups(
    State(state): State<AppState>,
    user: AuthUser,
) -> ApiResult<Json<Value>> {
    require_cluster_read_perm(&state.db, &user).await?;
    let rows = if user.has_system_perm("cluster:read") {
        state
            .db
            .fetch_all("SELECT * FROM resource_groups ORDER BY id ASC", vec![])
            .await?
    } else {
        state
            .db
            .fetch_all(
                "SELECT * FROM resource_groups \
                 WHERE project_id IS NULL \
                    OR project_id IN (SELECT project_id FROM project_members WHERE user_id = ?) \
                 ORDER BY id ASC",
                vec![user.id.into()],
            )
            .await?
    };
    let mut items = Vec::with_capacity(rows.len());
    for r in rows {
        let rg_id = r.get_i64("id")?;
        let node_cnt = state
            .db
            .fetch_count(
                "SELECT COUNT(*) AS cnt FROM agent_nodes WHERE resource_group_id = ?",
                vec![rg_id.into()],
            )
            .await?;
        let online_cnt = state
            .db
            .fetch_count(
                "SELECT COUNT(*) AS cnt FROM agent_nodes WHERE resource_group_id = ? AND status = 'online'",
                vec![rg_id.into()],
            )
            .await?;
        items.push(json!({
            "id": rg_id,
            "project_id": r.get_opt_i64("project_id")?,
            "name": r.get_str("name")?,
            "description": r.get_opt_str("description")?,
            "group_type": r.get_str("group_type")?,
            "max_concurrency": r.get_i64("max_concurrency")?,
            "status": r.get_str("status")?,
            "node_count": node_cnt,
            "online_node_count": online_cnt,
            "created_at": r.get_str("created_at")?,
        }));
    }
    Ok(Json(json!({ "items": items })))
}

#[derive(Deserialize)]
struct ResourceGroupIn {
    name: String,
    description: Option<String>,
    group_type: Option<String>,
    max_concurrency: Option<i64>,
    project_id: Option<i64>,
}

async fn create_resource_group(
    State(state): State<AppState>,
    user: AuthUser,
    headers: HeaderMap,
    Json(body): Json<ResourceGroupIn>,
) -> ApiResult<Json<Value>> {
    require_system_perm(&user, "cluster:manage")?;
    let now = now_iso();
    let id = state
        .db
        .insert_returning_id(
            "INSERT INTO resource_groups (project_id, name, description, group_type, max_concurrency, status, created_by, created_at, updated_at) \
             VALUES (?, ?, ?, ?, ?, 'active', ?, ?, ?)",
            vec![
                body.project_id.into(),
                body.name.trim().into(),
                body.description.into(),
                body.group_type.unwrap_or_else(|| "mixed".into()).into(),
                body.max_concurrency.unwrap_or(32).max(1).into(),
                Some(user.id).into(),
                now.clone().into(),
                now.into(),
            ],
        )
        .await?;
    record_audit(
        &state.db,
        body.project_id,
        Some(user.id),
        Some(&user.username),
        extract_client_ip(&headers).as_deref(),
        "cluster.rg.create",
        "resource_group",
        Some(id),
        json!({ "name": body.name.trim() }),
    )
    .await;
    Ok(Json(json!({ "id": id, "ok": true })))
}

async fn update_resource_group(
    State(state): State<AppState>,
    user: AuthUser,
    Path(id): Path<i64>,
    Json(body): Json<ResourceGroupIn>,
) -> ApiResult<Json<Value>> {
    require_system_perm(&user, "cluster:manage")?;
    state
        .db
        .execute(
            "UPDATE resource_groups SET name = ?, description = ?, group_type = ?, max_concurrency = ?, updated_at = ? WHERE id = ?",
            vec![
                body.name.trim().into(),
                body.description.into(),
                body.group_type.unwrap_or_else(|| "mixed".into()).into(),
                body.max_concurrency.unwrap_or(32).max(1).into(),
                now_iso().into(),
                id.into(),
            ],
        )
        .await?;
    Ok(Json(json!({ "ok": true })))
}

async fn delete_resource_group(
    State(state): State<AppState>,
    user: AuthUser,
    Path(id): Path<i64>,
) -> ApiResult<Json<Value>> {
    require_system_perm(&user, "cluster:manage")?;
    let nodes = state
        .db
        .fetch_count(
            "SELECT COUNT(*) AS cnt FROM agent_nodes WHERE resource_group_id = ?",
            vec![id.into()],
        )
        .await?;
    if nodes > 0 {
        return Err(ApiError::conflict("资源组下仍有执行节点，无法删除"));
    }
    let tasks = state
        .db
        .fetch_count(
            "SELECT COUNT(*) AS cnt FROM sync_tasks WHERE resource_group_id = ?",
            vec![id.into()],
        )
        .await?;
    if tasks > 0 {
        return Err(ApiError::conflict("资源组下仍有关联的同步任务，无法删除"));
    }
    state
        .db
        .execute("DELETE FROM resource_groups WHERE id = ?", vec![id.into()])
        .await?;
    Ok(Json(json!({ "ok": true })))
}

fn serialize_node(r: &DbRow) -> Value {
    json!({
        "id": r.get_i64("id").unwrap_or(0),
        "resource_group_id": r.get_i64("resource_group_id").unwrap_or(0),
        "name": r.get_str("name").unwrap_or_default(),
        "node_key": r.get_str("node_key").unwrap_or_default(),
        "host_ip": r.get_opt_str("host_ip").ok().flatten(),
        "hostname": r.get_opt_str("hostname").ok().flatten(),
        "version": r.get_opt_str("version").ok().flatten(),
        "status": r.get_str("status").unwrap_or_else(|_| "offline".into()),
        "max_slots": r.get_i64("max_slots").unwrap_or(24),
        "used_slots": r.get_i64("used_slots").unwrap_or(0),
        "cpu_usage": r.get_f64("cpu_usage").unwrap_or(0.0),
        "mem_usage_mb": r.get_i64("mem_usage_mb").unwrap_or(0),
        "mem_total_mb": r.get_i64("mem_total_mb").unwrap_or(0),
        "last_heartbeat_at": r.get_opt_str("last_heartbeat_at").ok().flatten(),
        "maintenance_until": r.get_opt_str("maintenance_until").ok().flatten(),
        "boot_id": r.get_opt_str("boot_id").ok().flatten(),
        "created_at": r.get_str("created_at").unwrap_or_default(),
    })
}

async fn list_nodes(State(state): State<AppState>, user: AuthUser) -> ApiResult<Json<Value>> {
    require_cluster_read_perm(&state.db, &user).await?;
    let allowed_rgs = crate::api::middleware::accessible_resource_group_ids(&state.db, &user).await?;
    let rows = state
        .db
        .fetch_all("SELECT * FROM agent_nodes ORDER BY id ASC", vec![])
        .await?;
    let items: Vec<Value> = rows
        .iter()
        .filter(|r| match &allowed_rgs {
            None => true,
            Some(ids) => r
                .get_i64("resource_group_id")
                .map(|rg| ids.contains(&rg))
                .unwrap_or(false),
        })
        .map(serialize_node)
        .collect();
    Ok(Json(json!({ "items": items })))
}

#[derive(Deserialize)]
struct RegisterNodeIn {
    resource_group_id: i64,
    name: String,
    max_slots: Option<i64>,
}

async fn register_node(
    State(state): State<AppState>,
    user: AuthUser,
    headers: HeaderMap,
    Json(body): Json<RegisterNodeIn>,
) -> ApiResult<Json<Value>> {
    require_system_perm(&user, "cluster:manage")?;
    let node_key = CryptoService::generate_random_token("node_", 12);
    let node_secret = CryptoService::generate_random_token("rcdc_sec_", 24);
    let secret_enc = state.crypto.encrypt_secret(&node_secret)?;
    let now = now_iso();
    let id = state
        .db
        .insert_returning_id(
            "INSERT INTO agent_nodes (resource_group_id, name, node_key, node_secret_encrypted, status, max_slots, created_by, created_at, updated_at) \
             VALUES (?, ?, ?, ?, 'offline', ?, ?, ?, ?)",
            vec![
                body.resource_group_id.into(),
                body.name.trim().into(),
                node_key.clone().into(),
                secret_enc.into(),
                body.max_slots.unwrap_or(24).clamp(1, 256).into(),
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
        "cluster.node.register",
        "node",
        Some(id),
        json!({ "name": body.name.trim(), "node_key": node_key }),
    )
    .await;
    Ok(Json(json!({
        "id": id,
        "node_key": node_key,
        "node_secret": node_secret,
        "ok": true,
    })))
}

#[derive(Deserialize)]
struct UpdateNodeIn {
    name: Option<String>,
    resource_group_id: Option<i64>,
    max_slots: Option<i64>,
    status: Option<String>, // "online" | "draining" | "disabled"
}

async fn update_node(
    State(state): State<AppState>,
    user: AuthUser,
    Path(id): Path<i64>,
    headers: HeaderMap,
    Json(body): Json<UpdateNodeIn>,
) -> ApiResult<Json<Value>> {
    require_system_perm(&user, "cluster:manage")?;
    let row = state
        .db
        .fetch_optional("SELECT * FROM agent_nodes WHERE id = ?", vec![id.into()])
        .await?
        .ok_or_else(|| ApiError::not_found("节点不存在"))?;
    let name = body.name.unwrap_or(row.get_str("name")?);
    let rg_id = body
        .resource_group_id
        .unwrap_or(row.get_i64("resource_group_id")?);
    let max_slots = body
        .max_slots
        .unwrap_or(row.get_i64("max_slots")?)
        .clamp(1, 256);
    let status = body.status.unwrap_or(row.get_str("status")?);

    state
        .db
        .execute(
            "UPDATE agent_nodes SET name = ?, resource_group_id = ?, max_slots = ?, status = ?, updated_at = ? WHERE id = ?",
            vec![
                name.trim().into(),
                rg_id.into(),
                max_slots.into(),
                status.clone().into(),
                now_iso().into(),
                id.into(),
            ],
        )
        .await?;
    record_audit(
        &state.db,
        None,
        Some(user.id),
        Some(&user.username),
        extract_client_ip(&headers).as_deref(),
        "cluster.node.update",
        "node",
        Some(id),
        json!({ "status": status, "max_slots": max_slots }),
    )
    .await;
    Ok(Json(json!({ "ok": true })))
}

async fn rotate_node_secret(
    State(state): State<AppState>,
    user: AuthUser,
    Path(id): Path<i64>,
    headers: HeaderMap,
) -> ApiResult<Json<Value>> {
    require_system_perm(&user, "cluster:manage")?;
    let new_secret = CryptoService::generate_random_token("rcdc_sec_", 24);
    let enc = state.crypto.encrypt_secret(&new_secret)?;
    state
        .db
        .execute(
            "UPDATE agent_nodes SET node_secret_encrypted = ?, updated_at = ? WHERE id = ?",
            vec![enc.into(), now_iso().into(), id.into()],
        )
        .await?;
    record_audit(
        &state.db,
        None,
        Some(user.id),
        Some(&user.username),
        extract_client_ip(&headers).as_deref(),
        "cluster.node.rotate_secret",
        "node",
        Some(id),
        json!({}),
    )
    .await;
    Ok(Json(json!({ "ok": true, "node_secret": new_secret })))
}

async fn delete_node(
    State(state): State<AppState>,
    user: AuthUser,
    Path(id): Path<i64>,
) -> ApiResult<Json<Value>> {
    require_system_perm(&user, "cluster:manage")?;
    let active = state
        .db
        .fetch_count(
            "SELECT COUNT(*) AS cnt FROM sync_tasks WHERE assigned_node_id = ? AND status IN ('starting', 'running', 'running_snapshot', 'running_incremental')",
            vec![id.into()],
        )
        .await?;
    if active > 0 {
        return Err(ApiError::conflict("该节点上仍有运行中的任务，请先执行排水迁移后再删除"));
    }
    state
        .db
        .execute("DELETE FROM agent_nodes WHERE id = ?", vec![id.into()])
        .await?;
    Ok(Json(json!({ "ok": true })))
}

async fn get_deploy_script(
    State(state): State<AppState>,
    user: AuthUser,
    Path(id): Path<i64>,
) -> ApiResult<Json<Value>> {
    require_system_perm(&user, "cluster:manage")?;
    let row = state
        .db
        .fetch_optional("SELECT * FROM agent_nodes WHERE id = ?", vec![id.into()])
        .await?
        .ok_or_else(|| ApiError::not_found("节点不存在"))?;
    let node_key = row.get_str("node_key")?;
    let secret = state
        .crypto
        .decrypt_secret(&row.get_str("node_secret_encrypted")?)?;
    let max_slots = row.get_i64("max_slots")?;
    let api_url = state.public_api_url.clone();

    let cli_cmd = format!(
        "RUSTCDC_API_URL=\"{api_url}\" \\\nRUSTCDC_NODE_KEY=\"{node_key}\" \\\nRUSTCDC_NODE_SECRET=\"{secret}\" \\\nRUSTCDC_MAX_SLOTS=\"{max_slots}\" \\\nrustcdc agent"
    );
    let docker_cmd = format!(
        "docker run -d --name rustcdc-agent-{id} --restart=always \\\n  -e RUSTCDC_API_URL=\"{api_url}\" \\\n  -e RUSTCDC_NODE_KEY=\"{node_key}\" \\\n  -e RUSTCDC_NODE_SECRET=\"{secret}\" \\\n  -e RUSTCDC_MAX_SLOTS=\"{max_slots}\" \\\n  -v /var/lib/rustcdc/wal:/var/lib/rustcdc/wal \\\n  ghcr.io/rustcdc/rustcdc:latest agent"
    );
    let systemd_unit = format!(
        "[Unit]\nDescription=RustCDC Distributed Sync Agent\nAfter=network-online.target\n\n[Service]\nType=simple\nEnvironment=\"RUSTCDC_API_URL={api_url}\"\nEnvironment=\"RUSTCDC_NODE_KEY={node_key}\"\nEnvironment=\"RUSTCDC_NODE_SECRET={secret}\"\nEnvironment=\"RUSTCDC_MAX_SLOTS={max_slots}\"\nEnvironment=\"RUSTCDC_WAL_DIR=/var/lib/rustcdc/wal\"\nExecStart=/usr/local/bin/rustcdc agent\nRestart=always\nRestartSec=5\nLimitNOFILE=65536\n\n[Install]\nWantedBy=multi-user.target\n"
    );

    Ok(Json(json!({
        "node_key": node_key,
        "cli_command": cli_cmd,
        "docker_command": docker_cmd,
        "systemd_unit": systemd_unit,
    })))
}

#[derive(Deserialize)]
struct NodeTestDsIn {
    data_source_id: i64,
}

async fn node_test_datasource(
    State(state): State<AppState>,
    user: AuthUser,
    Path(node_id): Path<i64>,
    Json(body): Json<NodeTestDsIn>,
) -> ApiResult<Json<Value>> {
    let node_row = state
        .db
        .fetch_optional(
            "SELECT id, resource_group_id FROM agent_nodes WHERE id = ?",
            vec![node_id.into()],
        )
        .await?
        .ok_or_else(|| ApiError::not_found("节点不存在"))?;
    let node_rg_id = node_row.get_i64("resource_group_id")?;
    let ds_row = state
        .db
        .fetch_optional(
            "SELECT project_id FROM data_sources WHERE id = ?",
            vec![body.data_source_id.into()],
        )
        .await?
        .ok_or_else(|| ApiError::not_found("数据源不存在"))?;
    let ds_pid = ds_row.get_i64("project_id")?;
    require_resource_perm(
        &state.db,
        &user,
        ds_pid,
        "datasource",
        body.data_source_id,
        "read",
        "datasource:read",
    )
    .await?;
    crate::api::middleware::verify_resource_group_accessible(&state.db, ds_pid, node_rg_id).await?;
    let (spec, _) = crate::services::catalog::load_data_source_spec(
        &state.db,
        &state.crypto,
        body.data_source_id,
        Some(ds_pid),
    )
    .await?;
    crate::api::datasources::validate_loaded_file_spec_access(&state, &user, &spec)?;
    let cmd_id = enqueue_command(
        &state.db,
        node_id,
        None,
        None,
        "test_connection",
        json!({ "data_source_id": body.data_source_id }),
        Some(user.id),
    )
    .await?;
    Ok(Json(json!({ "ok": true, "command_id": cmd_id })))
}

async fn get_command_status(
    State(state): State<AppState>,
    user: AuthUser,
    Path(id): Path<i64>,
) -> ApiResult<Json<Value>> {
    let row = state
        .db
        .fetch_optional("SELECT * FROM agent_commands WHERE id = ?", vec![id.into()])
        .await?
        .ok_or_else(|| ApiError::not_found("指令不存在"))?;

    if let Some(task_id) = row.get_opt_i64("task_id")? {
        if let Some(trow) = state
            .db
            .fetch_optional(
                "SELECT project_id FROM sync_tasks WHERE id = ?",
                vec![task_id.into()],
            )
            .await?
        {
            let task_pid = trow.get_i64("project_id")?;
            require_resource_perm(&state.db, &user, task_pid, "task", task_id, "read", "task:read")
                .await?;
        } else {
            require_system_perm(&user, "cluster:read")?;
        }
    } else if row.get_opt_i64("created_by")? == Some(user.id) {
        // Still enforce PAT project/scope boundaries on commands created by this user
        let payload = row.get_json("payload_json");
        if let Some(ds_id) = payload.get("data_source_id").and_then(|v| v.as_i64()) {
            if let Some(ds_row) = state
                .db
                .fetch_optional(
                    "SELECT project_id FROM data_sources WHERE id = ?",
                    vec![ds_id.into()],
                )
                .await?
            {
                let ds_pid = ds_row.get_i64("project_id")?;
                require_resource_perm(
                    &state.db,
                    &user,
                    ds_pid,
                    "datasource",
                    ds_id,
                    "read",
                    "datasource:read",
                )
                .await?;
            } else {
                require_system_perm(&user, "cluster:read")?;
            }
        } else if user.is_api_token {
            require_system_perm(&user, "cluster:read")?;
        }
    } else {
        require_system_perm(&user, "cluster:read")?;
    }

    Ok(Json(json!({
        "id": row.get_i64("id")?,
        "node_id": row.get_i64("node_id")?,
        "task_id": row.get_opt_i64("task_id")?,
        "run_id": row.get_opt_i64("run_id")?,
        "command_type": row.get_str("command_type")?,
        "status": row.get_str("status")?,
        "message": row.get_opt_str("message")?,
        "result": row.get_json("result_json"),
        "created_at": row.get_str("created_at")?,
        "updated_at": row.get_str("updated_at")?,
    })))
}
