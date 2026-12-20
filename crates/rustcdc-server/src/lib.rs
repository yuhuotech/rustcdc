pub mod api;
pub mod bootstrap;
pub mod crypto;
pub mod db;
pub mod domain;
pub mod error;
pub mod services;

use anyhow::Result;
use api::install::{build_setup_router, InstallContext};
use api::middleware::NonceReplayCache;
use axum::Router;
use bootstrap::{mask_database_url, PersistedConfig};
use crypto::CryptoService;
use db::MetaDb;
use domain::rbac::seed_defaults;
use services::alerting::{NodeCpuTracker, TaskBackpressureTracker};
use services::orchestrator::run_orchestrator_loop;
use std::future::Future;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;
use tokio::sync::{watch, Mutex, RwLock};
use tower::ServiceExt;

pub type OnInstalledHook = Arc<
    dyn Fn(
            AppState,
            PersistedConfig,
            watch::Receiver<bool>,
        ) -> Pin<Box<dyn Future<Output = ()> + Send>>
        + Send
        + Sync,
>;

#[derive(Clone)]
pub struct AppState {
    pub db: MetaDb,
    pub crypto: CryptoService,
    pub nonce_cache: NonceReplayCache,
    pub cpu_tracker: NodeCpuTracker,
    pub backpressure_tracker: TaskBackpressureTracker,
    pub public_api_url: String,
    pub default_wal_dir: String,
    pub metrics_token: Option<String>,
    pub config_path: Option<PathBuf>,
    pub masked_database_url: String,
    pub embedded_agent: bool,
}

#[derive(Debug, Clone)]
pub struct BootstrapOptions {
    pub listen_addr: String,
    pub config_path: PathBuf,
    pub default_public_url: String,
    pub default_wal_dir: String,
    pub default_embedded_agent: bool,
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
    init_app_state_with_meta(cfg, None, false).await
}

/// Same as `init_app_state`, attaching runtime config metadata for UI status reporting.
pub async fn init_app_state_with_meta(
    cfg: &ServerConfig,
    config_path: Option<PathBuf>,
    embedded_agent: bool,
) -> Result<AppState> {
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
        backpressure_tracker: TaskBackpressureTracker::default(),
        public_api_url: cfg.public_api_url.trim_end_matches('/').to_string(),
        default_wal_dir: cfg.wal_dir.clone(),
        metrics_token: cfg
            .metrics_token
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(String::from),
        config_path,
        masked_database_url: mask_database_url(&cfg.database_url),
        embedded_agent,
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
    let orchestrator_handle = tokio::spawn(run_orchestrator_loop(
        state.db.clone(),
        state.crypto.clone(),
        instance_id,
        shutdown_rx.clone(),
    ));

    let app = api::build_router(state);
    let addr: SocketAddr = listen_addr.parse()?;
    let listener = tokio::net::TcpListener::bind(addr).await?;
    tracing::info!("RustCDC control plane listening on http://{}", addr);

    let serve_res = axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            let _ = shutdown_rx.wait_for(|&v| v).await;
            tracing::info!("RustCDC HTTP server shutting down gracefully...");
        })
        .await;

    if tokio::time::timeout(std::time::Duration::from_secs(5), orchestrator_handle)
        .await
        .is_err()
    {
        tracing::warn!("Orchestrator loop did not exit within 5s shutdown grace window");
    }

    serve_res?;
    Ok(())
}

/// Builds a hot-switchable Axum router that starts in first-boot Setup Wizard mode
/// and atomically transitions into the full operational router once `/api/v1/install/complete` succeeds.
pub fn build_bootstrap_router(
    opts: BootstrapOptions,
    shutdown_rx: watch::Receiver<bool>,
    on_installed: Option<OnInstalledHook>,
) -> Router {
    let bg_handles = Arc::new(Mutex::new(Vec::new()));
    build_bootstrap_router_with_handles(opts, shutdown_rx, on_installed, bg_handles)
}

fn build_bootstrap_router_with_handles(
    opts: BootstrapOptions,
    shutdown_rx: watch::Receiver<bool>,
    on_installed: Option<OnInstalledHook>,
    bg_handles: Arc<Mutex<Vec<tokio::task::JoinHandle<()>>>>,
) -> Router {
    let active_router: Arc<RwLock<Router>> = Arc::new(RwLock::new(Router::new()));
    let ctx = InstallContext {
        listen_addr: opts.listen_addr,
        config_path: opts.config_path,
        default_public_url: opts.default_public_url,
        default_wal_dir: opts.default_wal_dir,
        default_embedded_agent: opts.default_embedded_agent,
        active_router: active_router.clone(),
        shutdown_rx,
        on_installed,
        install_lock: Arc::new(Mutex::new(false)),
        bg_handles,
    };
    let setup_router = build_setup_router(ctx);
    *active_router
        .try_write()
        .expect("freshly created active_router lock must be uncontended") = setup_router;

    Router::new().fallback(move |req: axum::extract::Request| {
        let active = active_router.clone();
        async move {
            let router = active.read().await.clone();
            match router.oneshot(req).await {
                Ok(resp) => resp,
                Err(infallible) => match infallible {},
            }
        }
    })
}

/// Starts the server in first-boot visual installation mode on `opts.listen_addr`
/// and hot-switches into full normal operation immediately after installation completes.
pub async fn run_server_with_bootstrap(
    opts: BootstrapOptions,
    mut shutdown_rx: watch::Receiver<bool>,
    on_installed: Option<OnInstalledHook>,
) -> Result<()> {
    let listen_addr = opts.listen_addr.clone();
    let config_display = opts.config_path.display().to_string();
    let bg_handles = Arc::new(Mutex::new(Vec::new()));
    let app =
        build_bootstrap_router_with_handles(opts, shutdown_rx.clone(), on_installed, bg_handles.clone());

    let addr: SocketAddr = listen_addr.parse()?;
    let listener = tokio::net::TcpListener::bind(addr).await?;
    tracing::info!(
        "RustCDC first-boot visual installer listening on http://{}/install (config will be saved to {})",
        addr,
        config_display
    );

    let serve_res = axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            let _ = shutdown_rx.wait_for(|&v| v).await;
            tracing::info!("RustCDC HTTP server shutting down gracefully...");
        })
        .await;

    let handles: Vec<_> = {
        let mut guard = bg_handles.lock().await;
        std::mem::take(&mut *guard)
    };
    for handle in handles {
        if tokio::time::timeout(std::time::Duration::from_secs(10), handle)
            .await
            .is_err()
        {
            tracing::warn!("Background task spawned after installation did not exit within 10s grace window");
        }
    }

    serve_res?;
    Ok(())
}
