pub mod api;
pub mod crypto;
pub mod db;
pub mod domain;
pub mod error;
pub mod services;

use anyhow::Result;
use api::middleware::NonceReplayCache;
use crypto::CryptoService;
use db::MetaDb;
use domain::rbac::seed_defaults;
use services::alerting::NodeCpuTracker;
use services::orchestrator::run_orchestrator_loop;
use std::net::SocketAddr;
use tokio::sync::watch;

#[derive(Clone)]
pub struct AppState {
    pub db: MetaDb,
    pub crypto: CryptoService,
    pub nonce_cache: NonceReplayCache,
    pub cpu_tracker: NodeCpuTracker,
    pub public_api_url: String,
    pub default_wal_dir: String,
    pub metrics_token: Option<String>,
}

#[derive(Debug, Clone)]
pub struct ServerConfig {
    pub listen_addr: String,
    pub database_url: String,
    pub master_key: String,
    pub public_api_url: String,
    pub wal_dir: String,
    pub bootstrap_admin_user: Option<String>,
    pub bootstrap_admin_pass: Option<String>,
    pub metrics_token: Option<String>,
}

/// Initializes metadata DB, runs dialect migrations, seeds defaults, and builds `AppState`.
pub async fn init_app_state(cfg: &ServerConfig) -> Result<AppState> {
    let db = MetaDb::connect(&cfg.database_url).await?;
    db.run_migrations().await?;
    let crypto = CryptoService::from_master_key(&cfg.master_key);
    seed_defaults(
        &db,
        &crypto,
        cfg.bootstrap_admin_user.as_deref(),
        cfg.bootstrap_admin_pass.as_deref(),
    )
    .await?;

    Ok(AppState {
        db,
        crypto,
        nonce_cache: NonceReplayCache::default(),
        cpu_tracker: NodeCpuTracker::default(),
        public_api_url: cfg.public_api_url.trim_end_matches('/').to_string(),
        default_wal_dir: cfg.wal_dir.clone(),
        metrics_token: cfg
            .metrics_token
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(String::from),
    })
}

/// Ensures an embedded local agent node exists in `default` resource group and returns `(node_key, node_secret)`.
pub async fn ensure_embedded_agent_credentials(state: &AppState) -> Result<(String, String)> {
    let existing = state
        .db
        .fetch_optional(
            "SELECT node_key, node_secret_encrypted FROM agent_nodes WHERE name = 'embedded-local-agent' LIMIT 1",
            vec![],
        )
        .await?;
    if let Some(row) = existing {
        let key = row.get_str("node_key")?;
        let secret = state
            .crypto
            .decrypt_secret(&row.get_str("node_secret_encrypted")?)?;
        return Ok((key, secret));
    }

    let rg = state
        .db
        .fetch_optional("SELECT id FROM resource_groups ORDER BY id ASC LIMIT 1", vec![])
        .await?
        .ok_or_else(|| anyhow::anyhow!("default resource group missing"))?;
    let rg_id = rg.get_i64("id")?;
    let node_key = CryptoService::generate_random_token("node_local_", 8);
    let node_secret = CryptoService::generate_random_token("rcdc_sec_", 24);
    let secret_enc = state.crypto.encrypt_secret(&node_secret)?;
    let now = db::now_iso();
    state
        .db
        .execute(
            "INSERT INTO agent_nodes (resource_group_id, name, node_key, node_secret_encrypted, status, max_slots, created_at, updated_at) \
             VALUES (?, 'embedded-local-agent', ?, ?, 'offline', 16, ?, ?)",
            vec![
                rg_id.into(),
                node_key.clone().into(),
                secret_enc.into(),
                now.clone().into(),
                now.into(),
            ],
        )
        .await?;
    Ok((node_key, node_secret))
}

pub async fn run_server(
    cfg: ServerConfig,
    shutdown_rx: watch::Receiver<bool>,
) -> Result<()> {
    let state = init_app_state(&cfg).await?;
    run_server_with_state(state, &cfg.listen_addr, shutdown_rx).await
}

pub async fn run_server_with_state(
    state: AppState,
    listen_addr: &str,
    mut shutdown_rx: watch::Receiver<bool>,
) -> Result<()> {
    let instance_id = format!("srv-{}", &uuid::Uuid::new_v4().simple().to_string()[..10]);
    tokio::spawn(run_orchestrator_loop(
        state.db.clone(),
        state.crypto.clone(),
        instance_id,
        shutdown_rx.clone(),
    ));

    let app = api::build_router(state);
    let addr: SocketAddr = listen_addr.parse()?;
    let listener = tokio::net::TcpListener::bind(addr).await?;
    tracing::info!("RustCDC control plane listening on http://{}", addr);

    axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            let _ = shutdown_rx.wait_for(|&v| v).await;
            tracing::info!("RustCDC HTTP server shutting down gracefully...");
        })
        .await?;
    Ok(())
}
