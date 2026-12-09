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
use rustcdc_server::{
    bootstrap::{load_persisted_config, DEFAULT_CONFIG_PATH},
    ensure_embedded_agent_credentials, init_app_state_with_meta, run_server_with_bootstrap,
    run_server_with_state, AppState, BootstrapOptions, OnInstalledHook, ServerConfig,
};
use std::path::PathBuf;
use std::sync::Arc;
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
    /// Start the RustCDC server (auto-enters visual setup wizard on first launch when unconfigured).
    Server {
        #[arg(long, env = "RUSTCDC_LISTEN", default_value = "0.0.0.0:8080")]
        listen: String,
        /// Path to persisted runtime config file created by the visual installation wizard.
        #[arg(long, env = "RUSTCDC_CONFIG_PATH", default_value = DEFAULT_CONFIG_PATH)]
        config: PathBuf,
        /// Metadata database URL: sqlite://..., postgres://..., or mysql://...
        /// When omitted and `--config` does not exist yet, starts in first-boot visual installer mode.
        #[arg(long, env = "RUSTCDC_DATABASE_URL")]
        db: Option<String>,
        /// Master key for AES-256-GCM secret encryption & JWT signing (change in production!)
        #[arg(long, env = "RUSTCDC_MASTER_KEY")]
        master_key: Option<String>,
        /// Public base URL agents use to call back into this server.
        #[arg(long, env = "RUSTCDC_PUBLIC_URL")]
        public_url: Option<String>,
        #[arg(long, env = "RUSTCDC_WAL_DIR")]
        wal_dir: Option<PathBuf>,
        /// Also start an embedded local agent daemon for single-binary All-in-One mode.
        #[arg(long, env = "RUSTCDC_EMBEDDED_AGENT", default_value_t = false)]
        embedded_agent: bool,
        #[arg(long, env = "RUSTCDC_ADMIN_USER")]
        admin_user: Option<String>,
        #[arg(long, env = "RUSTCDC_ADMIN_PASS")]
        admin_pass: Option<String>,
        /// Optional Bearer token required to scrape Prometheus `/metrics`.
        #[arg(long, env = "RUSTCDC_METRICS_TOKEN")]
        metrics_token: Option<String>,
    },
    /// Run metadata database migrations and exit.
    Migrate {
        #[arg(long, env = "RUSTCDC_CONFIG_PATH", default_value = DEFAULT_CONFIG_PATH)]
        config: PathBuf,
        #[arg(long, env = "RUSTCDC_DATABASE_URL")]
        db: Option<String>,
    },
    /// Safely re-encrypt all stored datasource/node/alert/SSO credentials under a new master key.
    RotateMasterKey {
        #[arg(long, env = "RUSTCDC_DATABASE_URL", default_value = "sqlite://./rustcdc.db")]
        db: String,
        #[arg(long, env = "RUSTCDC_OLD_MASTER_KEY")]
        old_key: String,
        #[arg(long, env = "RUSTCDC_NEW_MASTER_KEY")]
        new_key: String,
        /// Verify decryption of all secrets without mutating the database.
        #[arg(long, default_value_t = false)]
        dry_run: bool,
    },
    /// Statically validate an exported RustCDC task JSON file (for CI/CD GitOps pipelines).
    Validate {
        /// Path to task JSON file (supports `rustcdc-task-v1` export or raw config).
        file: PathBuf,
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
                config,
                db,
                master_key,
                public_url,
                wal_dir,
                embedded_agent,
                admin_user,
                admin_pass,
                metrics_token,
            } => {
                let (shutdown_tx, shutdown_rx) = watch::channel(false);
                tokio::spawn(async move {
                    let _ = wait_shutdown().await;
                    let _ = shutdown_tx.send(true);
                });

                // Priority 1: explicit --db / RUSTCDC_DATABASE_URL
                // Priority 2: existing persisted config file (--config / RUSTCDC_CONFIG_PATH) -> auto-migrates on upgrade
                // Priority 3: first-boot visual installation wizard mode -> hot-switches live after completion
                if let Some(explicit_db) = db.filter(|s| !s.trim().is_empty()) {
                    let resolved_public_url =
                        public_url.unwrap_or_else(|| "http://127.0.0.1:8080".to_string());
                    let resolved_wal = wal_dir.unwrap_or_else(|| PathBuf::from("./wal"));
                    let resolved_key = master_key.unwrap_or_else(|| {
                        "rustcdc-dev-master-key-change-me-in-production".to_string()
                    });
                    let cfg = ServerConfig {
                        listen_addr: listen.clone(),
                        database_url: explicit_db,
                        master_key: resolved_key,
                        public_api_url: resolved_public_url.clone(),
                        wal_dir: resolved_wal.to_string_lossy().to_string(),
                        bootstrap_admin_user: admin_user,
                        bootstrap_admin_pass: admin_pass,
                        metrics_token,
                    };
                    let state = init_app_state_with_meta(&cfg, None, embedded_agent).await?;
                    if embedded_agent {
                        spawn_embedded_agent(
                            state.clone(),
                            listen.clone(),
                            resolved_public_url,
                            resolved_wal,
                            shutdown_rx.clone(),
                        )
                        .await?;
                    }
                    return run_server_with_state(state, &listen, shutdown_rx).await;
                }

                if let Some(saved) = load_persisted_config(&config)? {
                    tracing::info!(
                        "Loaded persisted configuration from {} (dialect={})",
                        config.display(),
                        saved.db_dialect
                    );
                    let resolved_public_url = public_url.unwrap_or(saved.public_url);
                    let resolved_wal = wal_dir.unwrap_or_else(|| PathBuf::from(saved.wal_dir));
                    let resolved_key = master_key.unwrap_or(saved.master_key);
                    let effective_embedded = embedded_agent || saved.embedded_agent;
                    let effective_metrics_token = metrics_token.or(saved.metrics_token);
                    let cfg = ServerConfig {
                        listen_addr: listen.clone(),
                        database_url: saved.database_url,
                        master_key: resolved_key,
                        public_api_url: resolved_public_url.clone(),
                        wal_dir: resolved_wal.to_string_lossy().to_string(),
                        bootstrap_admin_user: admin_user,
                        bootstrap_admin_pass: admin_pass,
                        metrics_token: effective_metrics_token,
                    };
                    let state =
                        init_app_state_with_meta(&cfg, Some(config), effective_embedded).await?;
                    if effective_embedded {
                        spawn_embedded_agent(
                            state.clone(),
                            listen.clone(),
                            resolved_public_url,
                            resolved_wal,
                            shutdown_rx.clone(),
                        )
                        .await?;
                    }
                    return run_server_with_state(state, &listen, shutdown_rx).await;
                }

                // First launch detected: start visual installation wizard and hot-switch once complete
                let default_public =
                    public_url.unwrap_or_else(|| format!("http://{}", listen.replace("0.0.0.0", "127.0.0.1")));
                let default_wal = wal_dir
                    .unwrap_or_else(|| PathBuf::from("./wal"))
                    .to_string_lossy()
                    .to_string();
                let listen_for_hook = listen.clone();
                let on_installed: OnInstalledHook = Arc::new(move |state, persisted, rx| {
                    let listen_addr = listen_for_hook.clone();
                    Box::pin(async move {
                        if persisted.embedded_agent {
                            if let Err(e) = spawn_embedded_agent(
                                state,
                                listen_addr,
                                persisted.public_url,
                                PathBuf::from(persisted.wal_dir),
                                rx,
                            )
                            .await
                            {
                                tracing::error!("Failed to launch embedded agent after installation: {}", e);
                            }
                        }
                    })
                });

                run_server_with_bootstrap(
                    BootstrapOptions {
                        listen_addr: listen,
                        config_path: config,
                        default_public_url: default_public,
                        default_wal_dir: default_wal,
                        default_embedded_agent: true,
                    },
                    shutdown_rx,
                    Some(on_installed),
                )
                .await
            }
            Commands::Migrate { config, db } => {
                let db_url = if let Some(explicit) = db.filter(|s| !s.trim().is_empty()) {
                    explicit
                } else if let Some(saved) = load_persisted_config(&config)? {
                    saved.database_url
                } else {
                    "sqlite://./rustcdc.db".to_string()
                };
                let meta = rustcdc_server::db::MetaDb::connect(&db_url).await?;
                let report = meta.run_migrations().await?;
                println!(
                    "OK: migrations complete (dialect={}, newly_applied={:?}, current_version={})",
                    report.dialect,
                    report.newly_applied,
                    report.current_version.as_deref().unwrap_or("none")
                );
                Ok(())
            }
            Commands::RotateMasterKey {
                db,
                old_key,
                new_key,
                dry_run,
            } => {
                let meta = rustcdc_server::db::MetaDb::connect(&db).await?;
                meta.run_migrations().await?;
                let report =
                    rustcdc_server::crypto::rotate_master_key_in_db(&meta, &old_key, &new_key, dry_run)
                        .await?;
                println!(
                    "OK: master key rotation {} (data_sources={}, agent_nodes={}, alert_channels={}, sso_providers={})",
                    if dry_run { "dry-run passed" } else { "completed" },
                    report.data_sources_rotated,
                    report.agent_nodes_rotated,
                    report.alert_channels_rotated,
                    report.sso_providers_rotated
                );
                Ok(())
            }
            Commands::Validate { file } => validate_task_file(&file),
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

fn validate_task_file(path: &PathBuf) -> Result<()> {
    let raw = std::fs::read_to_string(path)
        .map_err(|e| anyhow::anyhow!("无法读取文件 {}: {}", path.display(), e))?;
    let val: serde_json::Value =
        serde_json::from_str(&raw).map_err(|e| anyhow::anyhow!("JSON 语法错误: {}", e))?;

    let sync_mode = val
        .get("sync_mode")
        .and_then(|v| v.as_str())
        .unwrap_or(if val.get("schedule").is_some() { "offline" } else { "realtime" });
    let cfg = val.get("config").unwrap_or(&val);

    let mut checks = Vec::new();
    if sync_mode == "realtime" {
        let parsed: rustcdc_protocol::RealtimeTaskConfig = serde_json::from_value(cfg.clone())
            .map_err(|e| anyhow::anyhow!("实时任务配置 Schema 校验失败: {}", e))?;
        let cfg_str = serde_json::to_string(cfg).unwrap_or_default();
        if cfg_str.contains("\"exactly_once\"") && cfg_str.contains("group_commit") {
            anyhow::bail!("规则冲突: Doris 2PC (exactly_once) 与 group_commit 不可同时启用");
        }
        for ov in &parsed.target.table_overrides {
            if let Some(ref wf) = ov.where_filter {
                if !wf.trim().is_empty() {
                    rustcdc_engine::RowFilterExpr::parse(wf).map_err(|e| {
                        anyhow::anyhow!(
                            "表 {}.{} 的 where_filter 语法无效: {}",
                            ov.source_db,
                            ov.source_table,
                            e
                        )
                    })?;
                }
            }
        }
        if let Some(ref cron) = parsed.reconcile.schedule_cron {
            if !cron.trim().is_empty() {
                let s = serde_json::json!({ "schedule_type": "periodic", "cron_expression": cron });
                rustcdc_server::domain::cron_sched::compute_next_run_at(&s, chrono::Utc::now())
                    .map_err(|e| anyhow::anyhow!("定时对账 Cron 表达式非法: {}", e))?;
            }
        }
        checks.push(format!("realtime schema ok (task_type={:?})", parsed.task_type));
    } else {
        let parsed: rustcdc_protocol::OfflineTaskConfig = serde_json::from_value(cfg.clone())
            .map_err(|e| anyhow::anyhow!("离线任务配置 Schema 校验失败: {}", e))?;
        checks.push(format!(
            "offline schema ok ({}.{} -> {}.{})",
            parsed.source.database,
            parsed.source.table,
            parsed.target.database,
            parsed.target.table
        ));
        if let Some(sched) = val.get("schedule") {
            if !sched.is_null() {
                rustcdc_server::domain::cron_sched::compute_next_run_at(sched, chrono::Utc::now())
                    .map_err(|e| anyhow::anyhow!("调度 Cron/周期配置非法: {}", e))?;
                checks.push("schedule expression ok".to_string());
            }
        }
    }

    println!("OK: {} 校验通过 [{}]", path.display(), checks.join("; "));
    Ok(())
}

async fn spawn_embedded_agent(
    state: AppState,
    listen: String,
    public_url: String,
    wal_dir: PathBuf,
    shutdown_rx: watch::Receiver<bool>,
) -> Result<()> {
    let (node_key, node_secret) = ensure_embedded_agent_credentials(&state).await?;
    let local_url = normalize_local_agent_url(&listen, &public_url);
    tokio::spawn(async move {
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
                wal_dir,
                heartbeat_interval_secs: 5,
            },
            shutdown_rx,
        )
        .await
        {
            tracing::error!("Embedded agent exited with error: {}", e);
        }
    });
    Ok(())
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

#[cfg(test)]
mod allocator_tests {
    fn mimalloc_purged_and_pages() -> (u64, u64) {
        let raw = mimalloc::MiMalloc::stats_json().expect("mi_stats_get_json must succeed");
        let v: serde_json::Value =
            serde_json::from_str(raw.to_str().expect("valid utf8 stats json"))
                .expect("valid json");
        let purged = v.get("purged").and_then(|x| x.as_u64()).unwrap_or(0);
        let pages_current = v
            .get("pages")
            .and_then(|x| x.get("current"))
            .and_then(|x| x.as_u64())
            .unwrap_or(0);
        (purged, pages_current)
    }

    #[cfg(target_os = "linux")]
    fn current_rss_bytes() -> u64 {
        use sysinfo::{Pid, ProcessRefreshKind, ProcessesToUpdate, System};
        let pid = Pid::from_u32(std::process::id());
        let mut sys = System::new();
        sys.refresh_processes_specifics(
            ProcessesToUpdate::Some(&[pid]),
            true,
            ProcessRefreshKind::new().with_memory(),
        );
        sys.process(pid).map(|p| p.memory()).unwrap_or(0)
    }

    #[test]
    fn mimalloc_global_allocator_releases_burst_heap_to_os() {
        let (purged_before, _) = mimalloc_purged_and_pages();
        let mut burst: Vec<Vec<u8>> = Vec::with_capacity(1024);
        let mut tiny_strings: Vec<String> = Vec::with_capacity(16_384);
        for i in 0..1024u32 {
            let mut buf = vec![0u8; 64 * 1024];
            for b in buf.iter_mut().step_by(4096) {
                *b = (i & 0xff) as u8;
            }
            burst.push(buf);
            for j in 0..16u32 {
                tiny_strings.push(format!("col_schema_entry_{}_{}", i, j));
            }
        }
        let anchor = Box::new(42u64);
        let (_, pages_peak) = mimalloc_purged_and_pages();
        #[cfg(target_os = "linux")]
        let rss_peak = current_rss_bytes();

        drop(burst);
        drop(tiny_strings);
        rustcdc_engine::telemetry::release_unused_heap_to_os();
        let (purged_after, pages_after) = mimalloc_purged_and_pages();
        let _ = *anchor;

        let reclaimed_bytes = purged_after.saturating_sub(purged_before);
        assert!(
            reclaimed_bytes >= 48 * 1024 * 1024,
            "expected mimalloc + release_unused_heap_to_os to purge >=48 MiB back to OS (got {} bytes)",
            reclaimed_bytes
        );
        assert!(
            pages_after < pages_peak / 2,
            "expected active mimalloc pages to drop sharply after burst free (peak={}, after={})",
            pages_peak,
            pages_after
        );
        #[cfg(target_os = "linux")]
        {
            let rss_after = current_rss_bytes();
            assert!(
                rss_peak.saturating_sub(rss_after) >= 32 * 1024 * 1024,
                "expected Linux VmRSS to drop by >=32 MiB via MADV_DONTNEED (peak={}, after={})",
                rss_peak,
                rss_after
            );
        }
    }
}
