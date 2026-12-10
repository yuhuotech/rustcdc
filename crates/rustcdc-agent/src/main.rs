// Use mimalloc as Rust's global allocator (`default-features = false`, leaving libc malloc untouched)
// so freed pages from bursty snapshot/binlog allocations are purged back to the OS via madvise
// instead of staying pinned in fragmented glibc heap arenas.
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

use anyhow::Result;
use clap::{Parser, Subcommand};
use rustcdc_agent::{manager, resolve_runtime_worker_threads, worker};
use rustcdc_engine::ControlPlaneClient;
use rustcdc_protocol::NodeMaintenanceRequest;
use std::path::PathBuf;
use tracing_subscriber::EnvFilter;

#[derive(Parser)]
#[command(
    name = "rustcdc-agent",
    version,
    about = "RustCDC distributed high-performance real-time & offline data synchronization agent"
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Run the master supervisor daemon that manages isolated per-task worker child processes.
    Manager {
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
    /// Internal subcommand spawned by manager for a single isolated task (reads payload from stdin).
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
    /// Notify control plane of planned rolling restart / maintenance window using node HMAC auth.
    Maintenance {
        #[arg(long, env = "RUSTCDC_API_URL")]
        api_url: String,
        #[arg(long, env = "RUSTCDC_NODE_KEY")]
        node_key: String,
        #[arg(long, env = "RUSTCDC_NODE_SECRET")]
        node_secret: String,
        /// enter_restart | exit_restart | drain | resume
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

    let exit_code: Result<i32> = rt.block_on(async move {
        match cli.command {
            Commands::Manager {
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
                .await?;
                Ok(0)
            }
            Commands::Worker => worker::run_worker_from_stdin().await,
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
                Ok(0)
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
                Ok(0)
            }
        }
    });
    drop(rt);
    let code = exit_code?;
    if code != 0 {
        std::process::exit(code);
    }
    Ok(())
}
