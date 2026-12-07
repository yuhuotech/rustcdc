use anyhow::Result;
use clap::{Parser, Subcommand};
use rustcdc_agent::{manager, resolve_runtime_worker_threads, worker};
use rustcdc_engine::ControlPlaneClient;
use rustcdc_protocol::NodeMaintenanceRequest;
use rustcdc_server::{
    ensure_embedded_agent_credentials, init_app_state, run_server_with_state, ServerConfig,
};
use std::path::PathBuf;
use tokio::sync::watch;
use tracing_subscriber::EnvFilter;

#[derive(Parser)]
#[command(
    name = "rustcdc",
    version,
    about = "RustCDC - Next-generation Rust-native high-performance heterogenous CDC & data integration platform"
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Start the RustCDC control plane server (with embedded Ant Design web console).
    Server {
        #[arg(long, env = "RUSTCDC_LISTEN", default_value = "0.0.0.0:8080")]
        listen: String,
        /// Metadata database URL: sqlite://..., postgres://..., or mysql://...
        #[arg(long, env = "RUSTCDC_DATABASE_URL", default_value = "sqlite://./rustcdc.db")]
        db: String,
        /// Master key for AES-256-GCM secret encryption & JWT signing (change in production!)
        #[arg(
            long,
            env = "RUSTCDC_MASTER_KEY",
            default_value = "rustcdc-dev-master-key-change-me-in-production"
        )]
        master_key: String,
        /// Public base URL agents use to call back into this server.
        #[arg(long, env = "RUSTCDC_PUBLIC_URL", default_value = "http://127.0.0.1:8080")]
        public_url: String,
        #[arg(long, env = "RUSTCDC_WAL_DIR", default_value = "./wal")]
        wal_dir: PathBuf,
        /// Also start an embedded local agent daemon for single-binary All-in-One mode.
        #[arg(long, env = "RUSTCDC_EMBEDDED_AGENT", default_value_t = false)]
        embedded_agent: bool,
        #[arg(long, env = "RUSTCDC_ADMIN_USER")]
        admin_user: Option<String>,
        #[arg(long, env = "RUSTCDC_ADMIN_PASS")]
        admin_pass: Option<String>,
    },
    /// Run metadata database migrations and exit.
    Migrate {
        #[arg(long, env = "RUSTCDC_DATABASE_URL", default_value = "sqlite://./rustcdc.db")]
        db: String,
    },
    /// Run the distributed execution agent supervisor daemon.
    Agent {
        #[arg(long, env = "RUSTCDC_API_URL")]
        api_url: String,
        #[arg(long, env = "RUSTCDC_NODE_KEY")]
        node_key: String,
        #[arg(long, env = "RUSTCDC_NODE_SECRET")]
        node_secret: String,
        #[arg(long, env = "RUSTCDC_MAX_SLOTS", default_value_t = 24)]
        max_slots: u32,
        #[arg(long, env = "RUSTCDC_WAL_DIR", default_value = "/var/lib/rustcdc/wal")]
        wal_dir: PathBuf,
        #[arg(long, env = "RUSTCDC_HEARTBEAT_SECS", default_value_t = 5)]
        heartbeat_secs: u64,
    },
    /// Internal subcommand spawned by agent for a single isolated task worker (reads payload from stdin).
    Worker,
    /// Verify connectivity and HMAC authentication against RustCDC control plane.
    Check {
        #[arg(long, env = "RUSTCDC_API_URL")]
        api_url: String,
        #[arg(long, env = "RUSTCDC_NODE_KEY")]
        node_key: String,
        #[arg(long, env = "RUSTCDC_NODE_SECRET")]
        node_secret: String,
    },
    /// Notify control plane of planned rolling restart / drain window using node HMAC auth.
    Maintenance {
        #[arg(long, env = "RUSTCDC_API_URL")]
        api_url: String,
        #[arg(long, env = "RUSTCDC_NODE_KEY")]
        node_key: String,
        #[arg(long, env = "RUSTCDC_NODE_SECRET")]
        node_secret: String,
        #[arg(long)]
        action: String,
        #[arg(long, default_value_t = 180)]
        ttl_secs: u64,
        #[arg(long)]
        reason: Option<String>,
        #[arg(long, default_value_t = false)]
        rolling_lock: bool,
    },
}

fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .with_target(true)
        .init();

    let cli = Cli::parse();
    let is_worker = matches!(cli.command, Commands::Worker);
    let worker_threads = resolve_runtime_worker_threads(is_worker);
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(worker_threads)
        .max_blocking_threads(8)
        .enable_all()
        .build()?;

    rt.block_on(async move {
        match cli.command {
            Commands::Server {
                listen,
                db,
                master_key,
                public_url,
                wal_dir,
                embedded_agent,
                admin_user,
                admin_pass,
            } => {
                let (shutdown_tx, shutdown_rx) = watch::channel(false);
                tokio::spawn(async move {
                    let _ = wait_shutdown().await;
                    let _ = shutdown_tx.send(true);
                });

                let cfg = ServerConfig {
                    listen_addr: listen.clone(),
                    database_url: db,
                    master_key,
                    public_api_url: public_url.clone(),
                    wal_dir: wal_dir.to_string_lossy().to_string(),
                    bootstrap_admin_user: admin_user,
                    bootstrap_admin_pass: admin_pass,
                };
                let state = init_app_state(&cfg).await?;

                if embedded_agent {
                    let (node_key, node_secret) = ensure_embedded_agent_credentials(&state).await?;
                    let local_url = normalize_local_agent_url(&listen, &public_url);
                    let agent_shutdown = shutdown_rx.clone();
                    let agent_wal = wal_dir.clone();
                    tokio::spawn(async move {
                        // Brief delay so listener binds before first heartbeat
                        tokio::time::sleep(std::time::Duration::from_millis(800)).await;
                        tracing::info!(
                            "Starting embedded local agent (node_key={}, api={})",
                            node_key,
                            local_url
                        );
                        if let Err(e) = manager::run_manager_with_shutdown(
                            manager::ManagerConfig {
                                api_url: local_url,
                                node_key,
                                node_secret,
                                max_slots: 16,
                                wal_dir: agent_wal,
                                heartbeat_interval_secs: 5,
                            },
                            agent_shutdown,
                        )
                        .await
                        {
                            tracing::error!("Embedded agent exited with error: {}", e);
                        }
                    });
                }

                run_server_with_state(state, &listen, shutdown_rx).await
            }
            Commands::Migrate { db } => {
                let meta = rustcdc_server::db::MetaDb::connect(&db).await?;
                meta.run_migrations().await?;
                println!(
                    "OK: migrations applied cleanly (dialect={})",
                    meta.dialect().as_str()
                );
                Ok(())
            }
            Commands::Agent {
                api_url,
                node_key,
                node_secret,
                max_slots,
                wal_dir,
                heartbeat_secs,
            } => {
                manager::run_manager(manager::ManagerConfig {
                    api_url,
                    node_key,
                    node_secret,
                    max_slots,
                    wal_dir,
                    heartbeat_interval_secs: heartbeat_secs,
                })
                .await
            }
            Commands::Worker => {
                let code = worker::run_worker_from_stdin().await?;
                if code != 0 {
                    std::process::exit(code);
                }
                Ok(())
            }
            Commands::Check {
                api_url,
                node_key,
                node_secret,
            } => {
                let api = ControlPlaneClient::new(api_url, node_key, node_secret)?;
                let resp = api.ping().await?;
                println!(
                    "OK: connected & authenticated with RustCDC control plane (node={}, server_time={}, lease_ttl={}s)",
                    resp.node_name.as_deref().unwrap_or("-"),
                    resp.server_time,
                    resp.lease_ttl_secs
                );
                Ok(())
            }
            Commands::Maintenance {
                api_url,
                node_key,
                node_secret,
                action,
                ttl_secs,
                reason,
                rolling_lock,
            } => {
                let api = ControlPlaneClient::new(api_url, node_key, node_secret)?;
                let resp = api
                    .set_maintenance(&NodeMaintenanceRequest {
                        action: action.clone(),
                        ttl_secs: Some(ttl_secs),
                        reason,
                        respect_rolling_lock: rolling_lock,
                    })
                    .await?;
                println!(
                    "OK: maintenance action={} status={} maintenance_until={} active_workers={}",
                    action,
                    resp.status,
                    resp.maintenance_until.as_deref().unwrap_or("-"),
                    resp.active_workers.unwrap_or(0)
                );
                Ok(())
            }
        }
    })
}

fn normalize_local_agent_url(listen: &str, fallback: &str) -> String {
    if let Some((_, port)) = listen.rsplit_once(':') {
        return format!("http://127.0.0.1:{}", port);
    }
    fallback.trim_end_matches('/').to_string()
}

async fn wait_shutdown() -> Result<()> {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut sigterm = signal(SignalKind::terminate())?;
        let mut sigint = signal(SignalKind::interrupt())?;
        tokio::select! {
            _ = sigterm.recv() => {}
            _ = sigint.recv() => {}
        }
        Ok(())
    }
    #[cfg(not(unix))]
    {
        tokio::signal::ctrl_c().await?;
        Ok(())
    }
}
