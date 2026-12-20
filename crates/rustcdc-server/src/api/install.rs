use crate::api::auth::issue_session;
use crate::api::middleware::{extract_client_ip, require_system_perm};
use crate::api::{build_router, serve_embedded_spa};
use crate::bootstrap::{
    generate_master_key, mask_database_url, save_persisted_config, DbConnectionInput,
    PersistedConfig, CONFIG_SCHEMA_VERSION,
};
use crate::crypto::CryptoService;
use crate::db::{builtin_migrations_for_dialect, now_iso, DbDialect, MetaDb};
use crate::domain::rbac::{seed_defaults, AuthUser};
use crate::error::{ApiError, ApiResult};
use crate::services::alerting::{NodeCpuTracker, TaskBackpressureTracker};
use crate::services::audit::record_audit;
use crate::services::orchestrator::run_orchestrator_loop;
use crate::{AppState, OnInstalledHook};
use axum::{
    extract::State,
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
    routing::{get, post},
    Json, Router,
};
use serde::Deserialize;
use serde_json::{json, Value};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::{watch, Mutex, RwLock};
use tower_http::cors::{Any, CorsLayer};
use tower_http::trace::TraceLayer;

/// Runtime context active only while the server is in first-boot Setup Wizard mode.
#[derive(Clone)]
pub struct InstallContext {
    pub listen_addr: String,
    pub config_path: PathBuf,
    pub default_public_url: String,
    pub default_wal_dir: String,
    pub default_embedded_agent: bool,
    pub active_router: Arc<RwLock<Router>>,
    pub shutdown_rx: watch::Receiver<bool>,
    pub on_installed: Option<OnInstalledHook>,
    pub install_lock: Arc<Mutex<bool>>,
    pub bg_handles: Arc<Mutex<Vec<tokio::task::JoinHandle<()>>>>,
}

/// Builds the Axum router served during first-boot visual installation mode.
pub fn build_setup_router(ctx: InstallContext) -> Router {
    let api_v1 = Router::new()
        .route("/install/status", get(setup_install_status))
        .route("/install/test-db", post(setup_test_db))
        .route("/install/complete", post(setup_complete))
        .route("/auth/status", get(setup_auth_status))
        .fallback(api_not_installed_fallback);

    let cors = CorsLayer::new()
        .allow_origin(Any)
        .allow_methods(Any)
        .allow_headers(Any);

    Router::new()
        .route("/healthz", get(setup_healthz))
        .nest("/api/v1", api_v1)
        .fallback(serve_embedded_spa)
        .layer(cors)
        .layer(TraceLayer::new_for_http())
        .with_state(ctx)
}

/// Routes mounted on the normal production router after installation has completed:
/// - `GET /install/status` reports `installed: true`
/// - `POST /install/test-db` and `POST /install/complete` are permanently locked with 409 Conflict
/// - `GET /system/migrations` lets authenticated users inspect schema version & migration history
pub fn installed_router() -> Router<AppState> {
    Router::new()
        .route("/install/status", get(installed_status))
        .route("/install/test-db", post(install_locked_out))
        .route("/install/complete", post(install_locked_out))
        .route("/system/migrations", get(get_system_migrations))
}

async fn setup_healthz() -> impl IntoResponse {
    Json(json!({
        "status": "setup_required",
        "service": "rustcdc-server",
        "version": env!("CARGO_PKG_VERSION"),
        "installed": false,
        "setup_required": true,
    }))
}

async fn setup_auth_status() -> impl IntoResponse {
    Json(json!({
        "setup_required": true,
        "installed": false,
        "initialized": false,
        "version": env!("CARGO_PKG_VERSION"),
        "db_dialect": "unconfigured",
    }))
}

async fn setup_install_status(State(ctx): State<InstallContext>) -> impl IntoResponse {
    let latest_schema = builtin_migrations_for_dialect(DbDialect::Sqlite)
        .last()
        .map(|m| m.version)
        .unwrap_or("0001_init");
    let total_migrations = builtin_migrations_for_dialect(DbDialect::Sqlite).len();
    Json(json!({
        "installed": false,
        "setup_required": true,
        "version": env!("CARGO_PKG_VERSION"),
        "listen_addr": ctx.listen_addr,
        "config_path": ctx.config_path.to_string_lossy(),
        "default_public_url": ctx.default_public_url,
        "default_wal_dir": ctx.default_wal_dir,
        "default_sqlite_path": "./rustcdc.db",
        "default_embedded_agent": ctx.default_embedded_agent,
        "suggested_master_key": generate_master_key(),
        "latest_schema_version": latest_schema,
        "total_migrations": total_migrations,
        "supported_dialects": [
            { "id": "sqlite", "name": "SQLite 3", "default_port": null, "recommended_for": "单机部署 / 轻量评估 / 零外部依赖" },
            { "id": "postgres", "name": "PostgreSQL 14+", "default_port": 5432, "recommended_for": "生产环境 / 多实例高可用推荐" },
            { "id": "mysql", "name": "MySQL 8.0+", "default_port": 3306, "recommended_for": "复用企业现有 MySQL 集群" }
        ]
    }))
}

async fn api_not_installed_fallback() -> impl IntoResponse {
    (
        StatusCode::SERVICE_UNAVAILABLE,
        Json(json!({
            "code": "SYSTEM_NOT_INSTALLED",
            "detail": "系统尚未完成首次初始化安装，请先打开可视化安装向导 (/install) 完成配置。",
            "message": "系统尚未完成首次初始化安装，请先打开可视化安装向导 (/install) 完成配置。",
            "setup_required": true,
        })),
    )
}

#[derive(Deserialize)]
struct TestDbIn {
    #[serde(flatten)]
    db: DbConnectionInput,
}

async fn setup_test_db(
    State(ctx): State<InstallContext>,
    Json(body): Json<TestDbIn>,
) -> ApiResult<Json<Value>> {
    if *ctx.install_lock.lock().await {
        return Err(ApiError::conflict("系统已完成初始化安装，安装向导已锁定"));
    }

    let (database_url, _dialect) = body
        .db
        .resolve()
        .map_err(|e| ApiError::bad_request(e.to_string()))?;
    let masked = mask_database_url(&database_url);

    let start = Instant::now();
    let probe = MetaDb::probe_url(&database_url)
        .await
        .map_err(|e| ApiError::unprocessable(format!("数据库连接测试失败: {}", e)))?;
    let latency_ms = start.elapsed().as_millis() as u64;

    Ok(Json(json!({
        "ok": true,
        "latency_ms": latency_ms,
        "masked_url": masked,
        "probe": probe,
    })))
}

#[derive(Deserialize)]
struct AdminSetupIn {
    username: String,
    password: String,
    #[serde(default)]
    display_name: Option<String>,
    #[serde(default)]
    email: Option<String>,
}

#[derive(Deserialize)]
struct CompleteInstallIn {
    db: DbConnectionInput,
    #[serde(default)]
    master_key: Option<String>,
    #[serde(default)]
    public_url: Option<String>,
    #[serde(default)]
    wal_dir: Option<String>,
    #[serde(default = "default_true")]
    embedded_agent: bool,
    #[serde(default)]
    metrics_token: Option<String>,
    #[serde(default)]
    admin: Option<AdminSetupIn>,
}

fn default_true() -> bool {
    true
}

async fn verify_existing_db_master_key(db: &MetaDb, crypto: &CryptoService) -> ApiResult<()> {
    const CHECKS: &[(&str, &str)] = &[
        (
            "SELECT password_encrypted AS val FROM data_sources WHERE password_encrypted LIKE 'v1:%' LIMIT 5",
            "data_sources.password_encrypted",
        ),
        (
            "SELECT extra_config_encrypted AS val FROM data_sources WHERE extra_config_encrypted LIKE 'v1:%' LIMIT 5",
            "data_sources.extra_config_encrypted",
        ),
        (
            "SELECT node_secret_encrypted AS val FROM agent_nodes WHERE node_secret_encrypted LIKE 'v1:%' LIMIT 5",
            "agent_nodes.node_secret_encrypted",
        ),
        (
            "SELECT config_encrypted AS val FROM alert_channels WHERE config_encrypted LIKE 'v1:%' LIMIT 5",
            "alert_channels.config_encrypted",
        ),
        (
            "SELECT client_secret_encrypted AS val FROM sso_providers WHERE client_secret_encrypted LIKE 'v1:%' LIMIT 5",
            "sso_providers.client_secret_encrypted",
        ),
        (
            "SELECT credentials_enc AS val FROM migration_profiles WHERE credentials_enc LIKE 'v1:%' LIMIT 5",
            "migration_profiles.credentials_enc",
        ),
    ];
    for (sql, label) in CHECKS {
        let rows = db.fetch_all(sql, vec![]).await?;
        for r in rows {
            if let Ok(Some(ct)) = r.get_opt_str("val") {
                if !ct.is_empty() && crypto.decrypt_secret(&ct).is_err() {
                    return Err(ApiError::bad_request(format!(
                        "所提供的主密钥 (master_key) 无法解密已有元数据库中的加密字段 ({})，请核对原主密钥",
                        label
                    )));
                }
            }
        }
    }
    Ok(())
}

async fn setup_complete(
    State(ctx): State<InstallContext>,
    headers: HeaderMap,
    Json(body): Json<CompleteInstallIn>,
) -> ApiResult<Json<Value>> {
    let mut installed_guard = ctx.install_lock.lock().await;
    if *installed_guard {
        return Err(ApiError::conflict("系统已完成初始化安装，请勿重复执行"));
    }

    // 1. Validate & build database URL
    let (database_url, dialect) = body
        .db
        .resolve()
        .map_err(|e| ApiError::bad_request(e.to_string()))?;

    // 2. Validate explicit master_key format if provided (existing-DB requirement checked after DB probe)
    let explicit_master_key = match body.master_key.as_deref().map(str::trim) {
        Some(k) if !k.is_empty() => {
            if k.len() < 16 {
                return Err(ApiError::bad_request("数据加密主密钥长度至少需要 16 位字符"));
            }
            Some(k.to_string())
        }
        _ => None,
    };

    let public_url = body
        .public_url
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(&ctx.default_public_url)
        .trim_end_matches('/')
        .to_string();
    if !public_url.starts_with("http://") && !public_url.starts_with("https://") {
        return Err(ApiError::bad_request(
            "外部访问地址 (public_url) 必须以 http:// 或 https:// 开头",
        ));
    }

    let wal_dir = body
        .wal_dir
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(&ctx.default_wal_dir)
        .to_string();
    let metrics_token = body
        .metrics_token
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from);

    // 3. Connect DB & execute versioned migrations (works for both fresh DB and upgrading existing DB)
    let db = MetaDb::connect(&database_url)
        .await
        .map_err(|e| ApiError::unprocessable(format!("无法连接到所选元数据库: {}", e)))?;
    let migration_report = db
        .run_migrations()
        .await
        .map_err(|e| ApiError::internal(format!("数据库初始化/迁移失败: {}", e)))?;

    // 4. Validate admin account & master_key against existing DB state
    let existing_users = db
        .fetch_count("SELECT COUNT(*) AS cnt FROM users", vec![])
        .await?;
    let attached_existing_db = existing_users > 0;

    let master_key = if attached_existing_db {
        explicit_master_key.ok_or_else(|| {
            ApiError::bad_request(
                "附着已有元数据库时必须填写原有的数据加密主密钥 (master_key)，否则已加密的数据源与凭证将无法解密",
            )
        })?
    } else {
        explicit_master_key.unwrap_or_else(generate_master_key)
    };

    if !attached_existing_db {
        let Some(ref admin) = body.admin else {
            return Err(ApiError::bad_request("全新数据库必须设置初始超级管理员账号"));
        };
        let uname = admin.username.trim();
        if uname.len() < 3 || uname.len() > 64 {
            return Err(ApiError::bad_request("管理员用户名长度应为 3~64 个字符"));
        }
        if admin.password.len() < 6 {
            return Err(ApiError::bad_request("管理员密码长度至少为 6 位"));
        }
    }

    // 5. Ensure WAL directory exists
    std::fs::create_dir_all(&wal_dir)
        .map_err(|e| ApiError::bad_request(format!("无法创建 WAL 目录 '{}': {}", wal_dir, e)))?;

    // 6. Verify master_key can decrypt existing encrypted credentials before mutating DB/config
    let crypto = CryptoService::from_master_key(&master_key);
    if attached_existing_db {
        verify_existing_db_master_key(&db, &crypto).await?;
    }
    seed_defaults(&db, &crypto, None, None).await?;

    // 7. Build AppState
    let masked_url = mask_database_url(&database_url);
    let app_state = AppState {
        db: db.clone(),
        crypto: crypto.clone(),
        nonce_cache: crate::api::middleware::NonceReplayCache::default(),
        cpu_tracker: NodeCpuTracker::default(),
        backpressure_tracker: TaskBackpressureTracker::default(),
        public_api_url: public_url.clone(),
        default_wal_dir: wal_dir.clone(),
        metrics_token: metrics_token.clone(),
        config_path: Some(ctx.config_path.clone()),
        masked_database_url: masked_url.clone(),
        embedded_agent: body.embedded_agent,
    };

    // 8. Create initial Super Admin & issue session tokens when installing on a fresh DB
    let mut auth_payload = json!(null);
    if !attached_existing_db {
        let admin = body.admin.as_ref().expect("validated above");
        let username = admin.username.trim();
        let display_name = admin
            .display_name
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("超级管理员")
            .to_string();
        let email = admin
            .email
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(String::from);
        let hash = crypto.hash_password_async(admin.password.clone()).await?;
        let now = now_iso();
        let uid = db
            .insert_returning_id(
                "INSERT INTO users (username, email, display_name, password_hash, status, is_super_admin, created_at, updated_at) \
                 VALUES (?, ?, ?, ?, 'active', 1, ?, ?)",
                vec![
                    username.into(),
                    email.clone().into(),
                    display_name.clone().into(),
                    hash.into(),
                    now.clone().into(),
                    now.clone().into(),
                ],
            )
            .await?;

        if let Some(proj) = db
            .fetch_optional("SELECT id FROM projects WHERE code = 'default'", vec![])
            .await?
        {
            let pid = proj.get_i64("id")?;
            if let Some(role) = db
                .fetch_optional("SELECT id FROM roles WHERE code = 'project_admin'", vec![])
                .await?
            {
                let rid = role.get_i64("id")?;
                let _ = db
                    .execute(
                        "INSERT INTO project_members (project_id, user_id, role_id, created_at, updated_at) VALUES (?, ?, ?, ?, ?)",
                        vec![pid.into(), uid.into(), rid.into(), now.clone().into(), now.into()],
                    )
                    .await;
            }
        }

        let ip = extract_client_ip(&headers);
        record_audit(
            &db,
            None,
            Some(uid),
            Some(username),
            ip.as_deref(),
            "system.install",
            "system",
            Some(uid),
            json!({
                "db_dialect": dialect.as_str(),
                "config_path": ctx.config_path.to_string_lossy(),
                "newly_applied_migrations": migration_report.newly_applied,
            }),
        )
        .await;

        let tokens = issue_session(&app_state, uid, username, true, &headers).await?;
        auth_payload = json!({
            "access_token": tokens.access_token,
            "refresh_token": tokens.refresh_token,
            "expires_in": app_state.crypto.access_token_ttl_secs,
            "user": {
                "id": uid,
                "username": username,
                "display_name": display_name,
                "email": email,
                "is_super_admin": true,
            }
        });
    }

    // 9. Atomically save persistent config file (0600) so future restarts & upgrades auto-load and auto-migrate
    let persisted = PersistedConfig {
        config_version: CONFIG_SCHEMA_VERSION,
        database_url,
        db_dialect: dialect.as_str().to_string(),
        master_key,
        public_url: public_url.clone(),
        wal_dir: wal_dir.clone(),
        embedded_agent: body.embedded_agent,
        metrics_token,
        installed_at: now_iso(),
        installed_version: env!("CARGO_PKG_VERSION").to_string(),
    };
    save_persisted_config(&ctx.config_path, &persisted).map_err(|e| {
        ApiError::internal(format!(
            "数据库初始化已完成，但写入配置文件 '{}' 失败: {}",
            ctx.config_path.display(),
            e
        ))
    })?;

    // 10. Start orchestrator background loop and optional embedded local agent
    let instance_id = format!("srv-{}", &uuid::Uuid::new_v4().simple().to_string()[..10]);
    let orch_handle = tokio::spawn(run_orchestrator_loop(
        app_state.db.clone(),
        app_state.crypto.clone(),
        instance_id,
        ctx.shutdown_rx.clone(),
    ));
    {
        let mut handles = ctx.bg_handles.lock().await;
        handles.push(orch_handle);
        if let Some(ref hook) = ctx.on_installed {
            let fut = hook(app_state.clone(), persisted.clone(), ctx.shutdown_rx.clone());
            handles.push(tokio::spawn(fut));
        }
    }

    // 11. Atomically hot-switch live HTTP router from Setup Mode to Normal Operational Mode!
    let live_router = build_router(app_state);
    *ctx.active_router.write().await = live_router;
    *installed_guard = true;

    tracing::info!(
        "RustCDC visual installation completed! Config saved to {}, dialect={}, schema_version={:?}. Hot-switched to normal mode.",
        ctx.config_path.display(),
        dialect.as_str(),
        migration_report.current_version
    );

    let mut resp = json!({
        "ok": true,
        "installed": true,
        "attached_existing_db": attached_existing_db,
        "config_path": ctx.config_path.to_string_lossy(),
        "db_dialect": dialect.as_str(),
        "masked_database_url": masked_url,
        "embedded_agent": body.embedded_agent,
        "public_url": public_url,
        "wal_dir": wal_dir,
        "migration_report": migration_report,
    });
    if let (Some(map), Some(auth_map)) = (resp.as_object_mut(), auth_payload.as_object()) {
        for (k, v) in auth_map {
            map.insert(k.clone(), v.clone());
        }
    }
    Ok(Json(resp))
}

async fn installed_status(State(state): State<AppState>) -> ApiResult<Json<Value>> {
    let summary = state.db.list_migrations().await?;
    Ok(Json(json!({
        "installed": true,
        "setup_required": false,
        "version": env!("CARGO_PKG_VERSION"),
        "db_dialect": state.db.dialect().as_str(),
        "schema_version": summary.current_version,
        "up_to_date": summary.up_to_date,
        "embedded_agent": state.embedded_agent,
    })))
}

async fn install_locked_out() -> ApiError {
    ApiError::conflict("系统已完成初始化安装，安装向导接口已永久锁定")
}

async fn get_system_migrations(
    State(state): State<AppState>,
    user: AuthUser,
) -> ApiResult<Json<Value>> {
    require_system_perm(&user, "iam:manage")?;
    let migrations = state.db.list_migrations().await?;
    Ok(Json(json!({
        "version": env!("CARGO_PKG_VERSION"),
        "db_dialect": state.db.dialect().as_str(),
        "masked_database_url": state.masked_database_url,
        "config_path": state.config_path.as_ref().map(|p| p.to_string_lossy().to_string()),
        "public_api_url": state.public_api_url,
        "wal_dir": state.default_wal_dir,
        "embedded_agent": state.embedded_agent,
        "migrations": migrations,
    })))
}
