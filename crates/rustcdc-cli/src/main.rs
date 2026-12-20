// Use mimalloc as Rust's global allocator (`default-features = false`, leaving libc malloc untouched)
// so freed pages from bursty snapshot/binlog allocations are purged back to the OS via madvise
// instead of staying pinned in fragmented glibc heap arenas.
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

use anyhow::Result;
use clap::{Parser, Subcommand, ValueEnum};
use rustcdc_agent::{manager, resolve_runtime_worker_threads, worker};
use rustcdc_engine::ControlPlaneClient;
use rustcdc_protocol::NodeMaintenanceRequest;
use rustcdc_server::{
    bootstrap::{
        load_persisted_config, save_persisted_config, PersistedConfig, DEFAULT_CONFIG_PATH,
    },
    ensure_embedded_agent_credentials, init_app_state_with_meta, run_server_with_bootstrap,
    run_server_with_state, AppState, BootstrapOptions, OnInstalledHook, ServerConfig,
};
use std::path::{Path, PathBuf};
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

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
#[value(rename_all = "snake_case")]
enum MaintenanceAction {
    EnterRestart,
    ExitRestart,
    Drain,
    Resume,
}

impl MaintenanceAction {
    fn as_str(self) -> &'static str {
        match self {
            Self::EnterRestart => "enter_restart",
            Self::ExitRestart => "exit_restart",
            Self::Drain => "drain",
            Self::Resume => "resume",
        }
    }
}

#[derive(Subcommand)]
enum Commands {
    /// Start the RustCDC server (auto-enters visual setup wizard on first launch when unconfigured).
    Server {
        #[arg(long, env = "RUSTCDC_LISTEN", default_value = "0.0.0.0:6081")]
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
        /// Explicitly pass `--embedded-agent=false` or `RUSTCDC_EMBEDDED_AGENT=false` to override
        /// `embedded_agent = true` in a persisted config file.
        #[arg(
            long,
            env = "RUSTCDC_EMBEDDED_AGENT",
            num_args = 0..=1,
            default_missing_value = "true"
        )]
        embedded_agent: Option<bool>,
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
        #[arg(long, env = "RUSTCDC_CONFIG_PATH", default_value = DEFAULT_CONFIG_PATH)]
        config: PathBuf,
        #[arg(long, env = "RUSTCDC_DATABASE_URL")]
        db: Option<String>,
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
        #[arg(long, value_enum)]
        action: MaintenanceAction,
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
                // PROTO-17: Filter empty/whitespace env var overrides so e.g. RUSTCDC_MASTER_KEY=""
                // never clobbers persisted secrets or config values.
                let master_key = non_empty(master_key);
                let public_url = non_empty(public_url);
                let metrics_token = non_empty(metrics_token);
                let admin_user = non_empty(admin_user);
                let admin_pass = non_empty(admin_pass);

                let (agent_shutdown_tx, agent_shutdown_rx) = watch::channel(false);
                let (shutdown_tx, shutdown_rx) = watch::channel(false);
                let embedded_agent_handle: Arc<
                    tokio::sync::Mutex<Option<tokio::task::JoinHandle<()>>>,
                > = Arc::new(tokio::sync::Mutex::new(None));
                {
                    let handle_slot = embedded_agent_handle.clone();
                    tokio::spawn(async move {
                        let _ = wait_shutdown().await;
                        // Stage 1: Stop embedded agent FIRST while local HTTP API is still alive
                        // so running workers can flush checkpoints and report clean status/recovering.
                        let _ = agent_shutdown_tx.send(true);
                        let handle_opt = handle_slot.lock().await.take();
                        if let Some(handle) = handle_opt {
                            if tokio::time::timeout(std::time::Duration::from_secs(15), handle)
                                .await
                                .is_err()
                            {
                                tracing::warn!(
                                    "Embedded agent did not finish draining workers within 15s shutdown grace window"
                                );
                            }
                        }
                        // Stage 2: Now shut down HTTP server and orchestrator cleanly.
                        let _ = shutdown_tx.send(true);
                    });
                }

                // Priority 1: explicit --db / RUSTCDC_DATABASE_URL
                // Priority 2: existing persisted config file (--config / RUSTCDC_CONFIG_PATH) -> auto-migrates on upgrade
                // Priority 3: first-boot visual installation wizard mode -> hot-switches live after completion
                if let Some(explicit_db) = non_empty(db) {
                    let resolved_public_url =
                        public_url.unwrap_or_else(|| derive_default_public_url(&listen));
                    let resolved_wal = wal_dir.unwrap_or_else(|| PathBuf::from("./wal"));
                    let resolved_key = resolve_explicit_db_master_key(
                        master_key,
                        env_flag_enabled("RUSTCDC_ALLOW_DEV_MASTER_KEY"),
                    )?;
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
                    let effective_embedded = embedded_agent.unwrap_or(false);
                    let state = init_app_state_with_meta(&cfg, None, effective_embedded).await?;
                    if effective_embedded {
                        let handle = spawn_embedded_agent(
                            state.clone(),
                            listen.clone(),
                            resolved_public_url,
                            resolved_wal,
                            agent_shutdown_rx.clone(),
                        )
                        .await?;
                        *embedded_agent_handle.lock().await = Some(handle);
                    }
                    run_server_with_state(state, &listen, shutdown_rx).await?;
                    return Ok(0);
                }

                if let Some(saved) = load_persisted_config(&config)? {
                    tracing::info!(
                        "Loaded persisted configuration from {} (dialect={})",
                        config.display(),
                        saved.db_dialect
                    );
                    let (cfg, resolved_wal, effective_embedded) = build_server_config_from_persisted(
                        &listen,
                        saved,
                        master_key,
                        public_url,
                        wal_dir,
                        embedded_agent,
                        admin_user,
                        admin_pass,
                        metrics_token,
                    )?;
                    let resolved_public_url = cfg.public_api_url.clone();
                    let state =
                        init_app_state_with_meta(&cfg, Some(config), effective_embedded).await?;
                    if effective_embedded {
                        let handle = spawn_embedded_agent(
                            state.clone(),
                            listen.clone(),
                            resolved_public_url,
                            resolved_wal,
                            agent_shutdown_rx.clone(),
                        )
                        .await?;
                        *embedded_agent_handle.lock().await = Some(handle);
                    }
                    run_server_with_state(state, &listen, shutdown_rx).await?;
                    return Ok(0);
                }

                // First launch detected: start visual installation wizard and hot-switch once complete
                let default_public =
                    public_url.unwrap_or_else(|| derive_default_public_url(&listen));
                let default_wal = wal_dir
                    .unwrap_or_else(|| PathBuf::from("./wal"))
                    .to_string_lossy()
                    .to_string();
                let listen_for_hook = listen.clone();
                let handle_slot_for_hook = embedded_agent_handle.clone();
                let agent_rx_for_hook = agent_shutdown_rx.clone();
                let on_installed: OnInstalledHook = Arc::new(move |state, persisted, _rx| {
                    let listen_addr = listen_for_hook.clone();
                    let handle_slot = handle_slot_for_hook.clone();
                    let agent_rx = agent_rx_for_hook.clone();
                    Box::pin(async move {
                        if persisted.embedded_agent {
                            match spawn_embedded_agent(
                                state,
                                listen_addr,
                                persisted.public_url,
                                PathBuf::from(persisted.wal_dir),
                                agent_rx,
                            )
                            .await
                            {
                                Ok(handle) => {
                                    *handle_slot.lock().await = Some(handle);
                                }
                                Err(e) => {
                                    tracing::error!(
                                        "Failed to launch embedded agent after installation: {}",
                                        e
                                    );
                                }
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
                        default_embedded_agent: embedded_agent.unwrap_or(true),
                    },
                    shutdown_rx,
                    Some(on_installed),
                )
                .await?;
                Ok(0)
            }
            Commands::Migrate { config, db } => {
                let db_url = if let Some(explicit) = non_empty(db) {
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
                Ok(0)
            }
            Commands::RotateMasterKey {
                config,
                db,
                old_key,
                new_key,
                dry_run,
            } => {
                let (db_url, persisted_to_update) = resolve_rotate_target(&config, db)?;
                validate_master_key_strength(&new_key, "new_key")?;
                let meta = rustcdc_server::db::MetaDb::connect(&db_url).await?;
                meta.run_migrations().await?;
                let report = rustcdc_server::crypto::rotate_master_key_in_db(
                    &meta, &old_key, &new_key, dry_run,
                )
                .await?;
                if !dry_run {
                    if let Some(mut saved_cfg) = persisted_to_update {
                        saved_cfg.master_key = new_key.clone();
                        save_persisted_config(&config, &saved_cfg)?;
                        println!(
                            "OK: updated persisted master_key in {}",
                            config.display()
                        );
                    } else {
                        println!(
                            "NOTICE: database secrets rotated; remember to update RUSTCDC_MASTER_KEY / --master-key in your deployment config before restarting rustcdc server."
                        );
                    }
                }
                println!(
                    "OK: master key rotation {} (data_sources={}, agent_nodes={}, alert_channels={}, sso_providers={}, migration_profiles={})",
                    if dry_run { "dry-run passed" } else { "completed" },
                    report.data_sources_rotated,
                    report.agent_nodes_rotated,
                    report.alert_channels_rotated,
                    report.sso_providers_rotated,
                    report.migration_profiles_rotated
                );
                Ok(0)
            }
            Commands::Validate { file } => {
                validate_task_file(&file)?;
                Ok(0)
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
                let action_str = action.as_str();
                let resp = api
                    .set_maintenance(&NodeMaintenanceRequest {
                        action: action_str.to_string(),
                        ttl_secs: Some(ttl_secs),
                        reason,
                        respect_rolling_lock: rolling_lock,
                    })
                    .await?;
                println!(
                    "OK: maintenance action={} status={} maintenance_until={} active_workers={}",
                    action_str,
                    resp.status,
                    resp.maintenance_until.as_deref().unwrap_or("-"),
                    resp.active_workers.unwrap_or(0)
                );
                Ok(0)
            }
        }
    });
    // PROTO-27: Drop Tokio runtime cleanly BEFORE calling std::process::exit so ZeroizeOnDrop
    // secret destructors and log buffers flush properly.
    drop(rt);
    let code = exit_code?;
    if code != 0 {
        std::process::exit(code);
    }
    Ok(())
}

const DEV_MASTER_KEY: &str = "rustcdc-dev-master-key-change-me-in-production";

fn non_empty(opt: Option<String>) -> Option<String> {
    opt.filter(|s| !s.trim().is_empty())
}

fn env_flag_enabled(name: &str) -> bool {
    std::env::var(name)
        .ok()
        .map(|v| {
            let s = v.trim();
            s == "1" || s.eq_ignore_ascii_case("true") || s.eq_ignore_ascii_case("yes")
        })
        .unwrap_or(false)
}

fn validate_master_key_strength(key: &str, label: &str) -> Result<()> {
    if key.trim().len() < 16 {
        anyhow::bail!(
            "{} 长度不足 16 字符（当前 {} 字符），拒绝使用弱主密钥",
            label,
            key.trim().len()
        );
    }
    Ok(())
}

fn resolve_explicit_db_master_key(
    master_key: Option<String>,
    allow_dev_key: bool,
) -> Result<String> {
    if let Some(key) = non_empty(master_key) {
        validate_master_key_strength(&key, "--master-key / RUSTCDC_MASTER_KEY")?;
        return Ok(key);
    }
    if allow_dev_key {
        tracing::warn!(
            "SECURITY WARNING: RUSTCDC_ALLOW_DEV_MASTER_KEY is enabled; using weak static dev master key. NEVER use this in production!"
        );
        return Ok(DEV_MASTER_KEY.to_string());
    }
    tracing::error!(
        "SECURITY ERROR: --db / RUSTCDC_DATABASE_URL requires an explicit --master-key / RUSTCDC_MASTER_KEY (refusing weak static default)"
    );
    anyhow::bail!(
        "Refusing to start in --db mode without --master-key (or RUSTCDC_MASTER_KEY). \
         Provide a strong random master key (>=16 chars), or set RUSTCDC_ALLOW_DEV_MASTER_KEY=1 for local development only."
    )
}

#[allow(clippy::too_many_arguments)]
fn build_server_config_from_persisted(
    listen: &str,
    saved: PersistedConfig,
    master_key: Option<String>,
    public_url: Option<String>,
    wal_dir: Option<PathBuf>,
    embedded_agent: Option<bool>,
    admin_user: Option<String>,
    admin_pass: Option<String>,
    metrics_token: Option<String>,
) -> Result<(ServerConfig, PathBuf, bool)> {
    let resolved_public_url = non_empty(public_url).unwrap_or(saved.public_url);
    let resolved_wal = wal_dir.unwrap_or_else(|| PathBuf::from(saved.wal_dir));
    let resolved_key = if let Some(explicit_key) = non_empty(master_key) {
        validate_master_key_strength(&explicit_key, "--master-key / RUSTCDC_MASTER_KEY")?;
        explicit_key
    } else {
        saved.master_key
    };
    let effective_embedded = embedded_agent.unwrap_or(saved.embedded_agent);
    let effective_metrics_token = non_empty(metrics_token).or(saved.metrics_token);
    let cfg = ServerConfig {
        listen_addr: listen.to_string(),
        database_url: saved.database_url,
        master_key: resolved_key,
        public_api_url: resolved_public_url,
        wal_dir: resolved_wal.to_string_lossy().to_string(),
        bootstrap_admin_user: non_empty(admin_user),
        bootstrap_admin_pass: non_empty(admin_pass),
        metrics_token: effective_metrics_token,
    };
    Ok((cfg, resolved_wal, effective_embedded))
}

fn resolve_rotate_target(
    config: &Path,
    db: Option<String>,
) -> Result<(String, Option<PersistedConfig>)> {
    if let Some(explicit_db) = non_empty(db) {
        let matching_saved = load_persisted_config(config)
            .ok()
            .flatten()
            .filter(|s| s.database_url == explicit_db);
        return Ok((explicit_db, matching_saved));
    }
    if let Some(saved_cfg) = load_persisted_config(config)? {
        return Ok((saved_cfg.database_url.clone(), Some(saved_cfg)));
    }
    anyhow::bail!(
        "未指定 --db / RUSTCDC_DATABASE_URL 且配置文件 {} 不存在；请显式传入 --db 或指定有效的 --config 路径",
        config.display()
    )
}

fn derive_default_public_url(listen: &str) -> String {
    normalize_local_agent_url(listen, "http://127.0.0.1:6081")
}

fn validate_task_file(path: &Path) -> Result<()> {
    let raw = std::fs::read_to_string(path)
        .map_err(|e| anyhow::anyhow!("无法读取文件 {}: {}", path.display(), e))?;
    let checks = validate_task_json(&raw)?;
    println!("OK: {} 校验通过 [{}]", path.display(), checks.join("; "));
    Ok(())
}

fn validate_task_json(raw: &str) -> Result<Vec<String>> {
    let val: serde_json::Value =
        serde_json::from_str(raw).map_err(|e| anyhow::anyhow!("JSON 语法错误: {}", e))?;

    let cfg = val.get("config").unwrap_or(&val);
    let schedule_val = val
        .get("schedule")
        .filter(|v| !v.is_null())
        .or_else(|| cfg.get("schedule").filter(|v| !v.is_null()));

    // PROTO-19: Validate sync_mode explicitly and infer offline only when a non-null schedule exists.
    let sync_mode = match val.get("sync_mode") {
        Some(v) if !v.is_null() => match v.as_str().map(str::trim) {
            Some("realtime") => "realtime",
            Some("offline") => "offline",
            Some(other) => anyhow::bail!(
                "非法的 sync_mode {:?}，仅支持 \"realtime\" 或 \"offline\"",
                other
            ),
            None => anyhow::bail!("非法的 sync_mode 类型，必须为字符串 \"realtime\" 或 \"offline\""),
        },
        _ => {
            if schedule_val.is_some() {
                "offline"
            } else {
                "realtime"
            }
        }
    };

    let mut checks = Vec::new();
    if sync_mode == "realtime" {
        let parsed: rustcdc_protocol::RealtimeTaskConfig = serde_json::from_value(cfg.clone())
            .map_err(|e| anyhow::anyhow!("实时任务配置 Schema 校验失败: {}", e))?;
        let adv = rustcdc_protocol::EffectiveAdvancedParams::from_maps(&[
            &parsed.source.advanced_params,
            &parsed.target.advanced_params,
            &parsed.runtime.advanced_params,
        ]);
        let group_commit_enabled = adv
            .doris_stream_load_props
            .get("group_commit")
            .map(|v| {
                let s = v.trim();
                !s.is_empty() && !s.eq_ignore_ascii_case("off_mode")
            })
            .unwrap_or(false);
        if parsed.target.engine_type == rustcdc_protocol::EngineType::Doris
            && parsed.source.consistency == rustcdc_protocol::ConsistencySemantics::ExactlyOnce
            && group_commit_enabled
        {
            anyhow::bail!("规则冲突: Doris 2PC (exactly_once) 与 group_commit 不可同时启用");
        }
        rustcdc_engine::rustcdc_schema::CompiledScopeMatcher::try_from_config(&parsed.source)
            .map_err(|e| anyhow::anyhow!("源表范围规则 (database_rules) 无效: {}", e))?;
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
            for (col, raw_ty) in &ov.column_type_overrides {
                rustcdc_engine::rustcdc_schema::validate_sql_type_override(raw_ty).map_err(
                    |e| {
                        anyhow::anyhow!(
                            "表 {}.{} 列 '{}' 的 column_type_overrides 非法: {}",
                            ov.source_db,
                            ov.source_table,
                            col,
                            e
                        )
                    },
                )?;
            }
            for fm in &ov.field_mappings {
                if let Some(ref tt) = fm.target_type {
                    if !tt.trim().is_empty() {
                        rustcdc_engine::rustcdc_schema::validate_sql_type_override(tt).map_err(
                            |e| {
                                anyhow::anyhow!(
                                    "表 {}.{} 字段 '{}' 的 target_type 非法: {}",
                                    ov.source_db,
                                    ov.source_table,
                                    fm.target_column,
                                    e
                                )
                            },
                        )?;
                    }
                }
            }
        }
        for fm in &parsed.target.field_mappings {
            if let Some(ref tt) = fm.target_type {
                if !tt.trim().is_empty() {
                    rustcdc_engine::rustcdc_schema::validate_sql_type_override(tt).map_err(
                        |e| {
                            anyhow::anyhow!(
                                "字段 '{}' 的 target_type 非法: {}",
                                fm.target_column,
                                e
                            )
                        },
                    )?;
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
        for fm in &parsed.field_mappings {
            if let Some(ref tt) = fm.target_type {
                if !tt.trim().is_empty() {
                    rustcdc_engine::rustcdc_schema::validate_sql_type_override(tt).map_err(
                        |e| {
                            anyhow::anyhow!(
                                "字段 '{}' 的 target_type 非法: {}",
                                fm.target_column,
                                e
                            )
                        },
                    )?;
                }
            }
        }
        checks.push(format!(
            "offline schema ok ({}.{} -> {}.{})",
            parsed.source.database,
            parsed.source.table,
            parsed.target.database,
            parsed.target.table
        ));
        if let Some(sched) = schedule_val {
            rustcdc_server::domain::cron_sched::compute_next_run_at(sched, chrono::Utc::now())
                .map_err(|e| anyhow::anyhow!("调度 Cron/周期配置非法: {}", e))?;
            checks.push("schedule expression ok".to_string());
        }
    }

    Ok(checks)
}

async fn spawn_embedded_agent(
    state: AppState,
    listen: String,
    public_url: String,
    wal_dir: PathBuf,
    shutdown_rx: watch::Receiver<bool>,
) -> Result<tokio::task::JoinHandle<()>> {
    let (node_key, node_secret) = ensure_embedded_agent_credentials(&state).await?;
    let local_url = normalize_local_agent_url(&listen, &public_url);
    let handle = tokio::spawn(async move {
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
    Ok(handle)
}

fn normalize_local_agent_url(listen: &str, fallback: &str) -> String {
    if let Ok(addr) = listen.trim().parse::<std::net::SocketAddr>() {
        return match addr {
            std::net::SocketAddr::V4(v4) => {
                let ip = if v4.ip().is_unspecified() {
                    std::net::Ipv4Addr::LOCALHOST
                } else {
                    *v4.ip()
                };
                format!("http://{}:{}", ip, v4.port())
            }
            std::net::SocketAddr::V6(v6) => {
                let ip = if v6.ip().is_unspecified() {
                    std::net::Ipv6Addr::LOCALHOST
                } else {
                    *v6.ip()
                };
                format!("http://[{}]:{}", ip, v6.port())
            }
        };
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

#[cfg(test)]
mod cli_tests {
    use super::*;

    #[test]
    fn proto_17_empty_env_flags_never_clobber_persisted_config_and_db_mode_requires_master_key() {
        let saved = PersistedConfig {
            config_version: 1,
            database_url: "sqlite:///var/lib/rustcdc/meta.db".into(),
            db_dialect: "sqlite".into(),
            master_key: "persisted-super-secret-master-key-123456".into(),
            public_url: "https://cdc.example.com".into(),
            wal_dir: "/var/lib/rustcdc/wal".into(),
            embedded_agent: true,
            metrics_token: Some("persisted-metrics-token".into()),
            installed_at: "2026-01-01T00:00:00Z".into(),
            installed_version: "0.1.0".into(),
        };

        // Empty/whitespace env overrides MUST preserve persisted secrets & URLs
        let (cfg, wal, emb) = build_server_config_from_persisted(
            "0.0.0.0:9090",
            saved.clone(),
            Some("   ".into()),
            Some("".into()),
            None,
            None,
            Some("".into()),
            Some("  ".into()),
            Some("".into()),
        )
        .unwrap();
        assert_eq!(cfg.master_key, saved.master_key);
        assert_eq!(cfg.public_api_url, saved.public_url);
        assert_eq!(cfg.metrics_token, saved.metrics_token);
        assert_eq!(wal, PathBuf::from("/var/lib/rustcdc/wal"));
        assert!(emb);
        assert!(cfg.bootstrap_admin_user.is_none());
        assert!(cfg.bootstrap_admin_pass.is_none());

        // Explicit embedded_agent=Some(false) MUST override persisted embedded_agent=true
        let (_, _, emb_disabled) = build_server_config_from_persisted(
            "0.0.0.0:9090",
            saved.clone(),
            None,
            None,
            None,
            Some(false),
            None,
            None,
            None,
        )
        .unwrap();
        assert!(!emb_disabled);

        // --db mode without --master-key MUST fail fast unless dev override is explicitly set
        assert!(resolve_explicit_db_master_key(None, false).is_err());
        assert!(resolve_explicit_db_master_key(Some("   ".into()), false).is_err());
        assert_eq!(
            resolve_explicit_db_master_key(None, true).unwrap(),
            DEV_MASTER_KEY
        );
        assert_eq!(
            resolve_explicit_db_master_key(Some("strong-random-key-123456".into()), false).unwrap(),
            "strong-random-key-123456"
        );

        // Fallback public_url derives port from listen (handling 0.0.0.0 and [::])
        assert_eq!(
            derive_default_public_url("0.0.0.0:16002"),
            "http://127.0.0.1:16002"
        );
        assert_eq!(
            derive_default_public_url("[::]:16002"),
            "http://[::1]:16002"
        );
        assert_eq!(
            derive_default_public_url("not-a-socket-addr"),
            "http://127.0.0.1:6081"
        );
        let parsed = Cli::try_parse_from(["rustcdc", "server"]).unwrap();
        match parsed.command {
            Commands::Server { listen, .. } => assert_eq!(listen, "0.0.0.0:6081"),
            _ => panic!("expected Server subcommand"),
        }
    }

    #[test]
    fn proto_18_normalize_local_agent_url_parses_ipv4_and_ipv6_socket_addrs() {
        assert_eq!(
            normalize_local_agent_url("0.0.0.0:8080", "http://fallback"),
            "http://127.0.0.1:8080"
        );
        assert_eq!(
            normalize_local_agent_url("[::]:9090", "http://fallback"),
            "http://[::1]:9090"
        );
        assert_eq!(
            normalize_local_agent_url("10.10.1.5:16002", "http://fallback"),
            "http://10.10.1.5:16002"
        );
        assert_eq!(
            normalize_local_agent_url("[2001:db8::1]:16002", "http://fallback"),
            "http://[2001:db8::1]:16002"
        );
        assert_eq!(
            normalize_local_agent_url("[::1]:8080", "http://fallback"),
            "http://[::1]:8080"
        );
        assert_eq!(
            normalize_local_agent_url("not-a-socket-addr", "https://cdc.internal/"),
            "https://cdc.internal"
        );
    }

    #[test]
    fn proto_19_validate_task_json_handles_sync_mode_null_schedule_and_typed_group_commit() {
        // 1. Unknown sync_mode must fail fast
        let bad_mode = serde_json::json!({
            "sync_mode": "streaming",
            "config": {
                "task_type": "whole_db",
                "source": { "engine_type": "mysql", "data_source_id": 1 },
                "target": { "engine_type": "doris", "data_source_id": 2 }
            }
        });
        assert!(validate_task_json(&bad_mode.to_string()).is_err());

        // 2. Omitted sync_mode with `"schedule": null` MUST infer realtime (not offline!)
        let null_sched_rt = serde_json::json!({
            "schedule": null,
            "config": {
                "task_type": "whole_db",
                "source": { "engine_type": "mysql", "data_source_id": 1 },
                "target": { "engine_type": "doris", "data_source_id": 2 }
            }
        });
        let checks = validate_task_json(&null_sched_rt.to_string()).unwrap();
        assert!(checks.iter().any(|c| c.starts_with("realtime schema ok")));

        // 3. No false positive from substring "group_commit" in table name or off_mode or non-Doris target
        let false_pos_tbl = serde_json::json!({
            "sync_mode": "realtime",
            "config": {
                "task_type": "whole_db",
                "source": {
                    "engine_type": "mysql",
                    "data_source_id": 1,
                    "consistency": "exactly_once",
                    "selected_tables": [{"database": "app", "table": "group_commit_audit"}]
                },
                "target": {
                    "engine_type": "doris",
                    "data_source_id": 2,
                    "advanced_params": { "group_commit": "off_mode" }
                }
            }
        });
        assert!(validate_task_json(&false_pos_tbl.to_string()).is_ok());

        let non_doris = serde_json::json!({
            "sync_mode": "realtime",
            "config": {
                "task_type": "whole_db",
                "source": {
                    "engine_type": "mysql",
                    "data_source_id": 1,
                    "consistency": "exactly_once"
                },
                "target": {
                    "engine_type": "postgres",
                    "data_source_id": 2,
                    "advanced_params": { "group_commit": "async_mode" }
                }
            }
        });
        assert!(validate_task_json(&non_doris.to_string()).is_ok());

        // 4. Real conflict: Doris + exactly_once + group_commit=async_mode MUST fail
        let real_conflict = serde_json::json!({
            "sync_mode": "realtime",
            "config": {
                "task_type": "whole_db",
                "source": {
                    "engine_type": "mysql",
                    "data_source_id": 1,
                    "consistency": "exactly_once"
                },
                "target": {
                    "engine_type": "doris",
                    "data_source_id": 2,
                    "advanced_params": { "sink.properties.group_commit": "async_mode" }
                }
            }
        });
        assert!(validate_task_json(&real_conflict.to_string()).is_err());

        // 5. Offline nested cfg["schedule"] is validated (rejects invalid cron, accepts valid cron)
        let nested_bad_sched = serde_json::json!({
            "sync_mode": "offline",
            "config": {
                "source": { "engine_type": "mysql", "data_source_id": 1, "database": "db", "table": "t" },
                "target": { "engine_type": "doris", "data_source_id": 2, "database": "db", "table": "t" },
                "schedule": { "schedule_type": "periodic", "cron_expression": "not-a-cron" }
            }
        });
        assert!(validate_task_json(&nested_bad_sched.to_string()).is_err());

        let nested_ok_sched = serde_json::json!({
            "sync_mode": "offline",
            "config": {
                "source": { "engine_type": "mysql", "data_source_id": 1, "database": "db", "table": "t" },
                "target": { "engine_type": "doris", "data_source_id": 2, "database": "db", "table": "t" },
                "schedule": { "schedule_type": "periodic", "cron_expression": "0 0 * * * *" }
            }
        });
        let off_checks = validate_task_json(&nested_ok_sched.to_string()).unwrap();
        assert!(off_checks.iter().any(|c| c == "schedule expression ok"));
    }

    #[test]
    fn proto_27_rotate_master_key_resolves_from_config_and_fails_cleanly_when_missing() {
        let dir = std::env::temp_dir().join(format!(
            "rustcdc_cli_rotate_test_{}",
            chrono::Utc::now().timestamp_nanos_opt().unwrap_or(0)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let cfg_path = dir.join("rustcdc.config.json");

        // Missing both --db and --config MUST fail cleanly without inventing ./rustcdc.db
        assert!(resolve_rotate_target(&cfg_path, None).is_err());

        // Explicit --db works even without config file (and returns None for persisted config)
        let (db_url, saved_opt) =
            resolve_rotate_target(&cfg_path, Some("sqlite:///tmp/explicit.db".into())).unwrap();
        assert_eq!(db_url, "sqlite:///tmp/explicit.db");
        assert!(saved_opt.is_none());

        // Persisted config resolves db_url automatically when --db is omitted
        let persisted = PersistedConfig {
            config_version: 1,
            database_url: "sqlite:///tmp/persisted.db".into(),
            db_dialect: "sqlite".into(),
            master_key: "old-master-key-at-least-16-chars".into(),
            public_url: "http://127.0.0.1:8080".into(),
            wal_dir: "./wal".into(),
            embedded_agent: false,
            metrics_token: None,
            installed_at: "2026-01-01T00:00:00Z".into(),
            installed_version: "0.1.0".into(),
        };
        save_persisted_config(&cfg_path, &persisted).unwrap();

        let (resolved_db, resolved_saved) = resolve_rotate_target(&cfg_path, None).unwrap();
        assert_eq!(resolved_db, "sqlite:///tmp/persisted.db");
        assert!(resolved_saved.is_some());

        // Explicit --db pointing to a DIFFERENT database must NOT return the unrelated persisted config
        let (other_db, other_saved) =
            resolve_rotate_target(&cfg_path, Some("sqlite:///tmp/other.db".into())).unwrap();
        assert_eq!(other_db, "sqlite:///tmp/other.db");
        assert!(other_saved.is_none());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn crit2_dockerfile_copies_embedded_assets_and_respects_env_overrides() {
        let workspace_root = Path::new(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .unwrap()
            .parent()
            .unwrap();
        let dockerfile =
            std::fs::read_to_string(workspace_root.join("deploy/Dockerfile")).unwrap();
        let compose =
            std::fs::read_to_string(workspace_root.join("deploy/docker-compose.yml")).unwrap();

        // Stage 2 MUST copy deploy/grafana/rustcdc-dashboard.json (included at compile time via include_str!)
        assert!(
            dockerfile.contains("deploy/grafana/rustcdc-dashboard.json")
                || dockerfile.contains("COPY deploy/"),
            "Dockerfile rust-builder stage must copy deploy/grafana/rustcdc-dashboard.json"
        );

        // Dockerfile CMD must NOT hardcode `--db`, which overrides RUSTCDC_DATABASE_URL from docker-compose.yml
        let cmd_line = dockerfile
            .lines()
            .find(|l| l.trim_start().starts_with("CMD "))
            .expect("Dockerfile must have CMD");
        assert!(
            !cmd_line.contains("--db"),
            "Dockerfile CMD must not hardcode --db (overrides RUSTCDC_DATABASE_URL): {}",
            cmd_line
        );

        // Verify docker-compose.yml passes RUSTCDC_DATABASE_URL without being shadowed by CMD
        assert!(compose.contains("RUSTCDC_DATABASE_URL:"));

        // Dockerfile security & deterministic build invariants
        assert!(dockerfile.contains("WORKDIR /var/lib/rustcdc"), "Dockerfile must set writable WORKDIR for non-root /install SQLite default");
        assert!(dockerfile.contains("USER rustcdc"), "Dockerfile must run as non-root user");
        assert!(dockerfile.contains("HEALTHCHECK "), "Dockerfile must define HEALTHCHECK");
        assert!(
            dockerfile.contains("RUN npm ci") && !dockerfile.contains("|| npm install"),
            "Dockerfile must use strict npm ci without npm install fallback"
        );
        assert!(
            dockerfile.contains("cargo build --release --locked"),
            "Dockerfile must build with --locked"
        );
    }

    #[test]
    fn cli_hardening_master_key_min_len_embedded_override_validate_and_maintenance_enum() {
        // 1. Weak (< 16 chars) master key in --db mode MUST fail fast
        assert!(
            resolve_explicit_db_master_key(Some("too-short-123".into()), false).is_err(),
            "--db mode must reject master keys shorter than 16 chars"
        );

        // 2. validate_task_json must reject unsafe column_type_overrides and invalid database_rules regex
        let bad_type_ov = serde_json::json!({
            "sync_mode": "realtime",
            "config": {
                "task_type": "whole_db",
                "source": { "engine_type": "mysql", "data_source_id": 1 },
                "target": {
                    "engine_type": "doris",
                    "data_source_id": 2,
                    "table_overrides": [{
                        "source_db": "app",
                        "source_table": "orders",
                        "column_type_overrides": { "id": "BIGINT; DROP TABLE users" }
                    }]
                }
            }
        });
        assert!(
            validate_task_json(&bad_type_ov.to_string()).is_err(),
            "validate_task_json must reject unsafe column_type_overrides"
        );

        let bad_regex = serde_json::json!({
            "sync_mode": "realtime",
            "config": {
                "task_type": "whole_db",
                "source": {
                    "engine_type": "mysql",
                    "data_source_id": 1,
                    "scope_mode": "selected_databases",
                    "database_rules": [{ "database": "app", "table_regex": "[unclosed" }]
                },
                "target": { "engine_type": "doris", "data_source_id": 2 }
            }
        });
        assert!(
            validate_task_json(&bad_regex.to_string()).is_err(),
            "validate_task_json must reject invalid database_rules regex"
        );

        // 3. Maintenance --action must reject unsupported actions at parse time
        let bad_maint = Cli::try_parse_from([
            "rustcdc",
            "maintenance",
            "--api-url",
            "http://127.0.0.1:6081",
            "--node-key",
            "nk",
            "--node-secret",
            "ns",
            "--action",
            "start",
        ]);
        assert!(
            bad_maint.is_err(),
            "maintenance --action must reject unsupported values via ValueEnum"
        );

        // 4. --embedded-agent=false must override persisted embedded_agent=true
        let parsed_false =
            Cli::try_parse_from(["rustcdc", "server", "--embedded-agent=false"]).unwrap();
        match parsed_false.command {
            Commands::Server { embedded_agent, .. } => {
                assert_eq!(embedded_agent, Some(false));
            }
            _ => panic!("expected Server"),
        }
    }
}
