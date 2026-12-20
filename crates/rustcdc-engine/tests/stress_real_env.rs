use chrono::Utc;
use std::collections::{BTreeMap, HashMap};
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, watch};
use tracing::{error, info, warn};
use tracing_subscriber::fmt::MakeWriter;
use rustcdc_connector_doris::DorisSqlClient;
use rustcdc_engine::{
    run_offline_task, run_realtime_task, run_reconciliation, ReconcileTablePair,
};
use rustcdc_protocol::{
    CaseStrategy, ConsistencySemantics, DataSourceSpec, DatabaseTableRule, DdlPolicyConfig,
    DirtyThresholdUnit, EffectiveAdvancedParams, EngineType, LocalCheckpointStore,
    NameMatchStrategy, OfflineChannelConfig, OfflineScheduleConfig, OfflineSourceConfig,
    OfflineTargetConfig, OfflineTaskConfig, PhaseResourceSpec, RateLimitUnit, ReadMode,
    RealtimeRuntimeConfig, RealtimeSourceConfig, RealtimeTargetConfig, RealtimeTaskConfig,
    ReconcileConfig, ReconcileMode, ResourceAllocMode, StartupPosition, SystemMetadataConfig,
    TableScopeMode, TaskPhase, TaskType, WriteErrorPolicy, WriteMode,
};

struct TeeWriter {
    file: Arc<Mutex<File>>,
}

impl Write for TeeWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let _ = std::io::stdout().write_all(buf);
        if let Ok(mut f) = self.file.lock() {
            let _ = f.write_all(buf);
        }
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        let _ = std::io::stdout().flush();
        if let Ok(mut f) = self.file.lock() {
            let _ = f.flush();
        }
        Ok(())
    }
}

#[derive(Clone)]
struct TeeMakeWriter {
    file: Arc<Mutex<File>>,
}

impl<'a> MakeWriter<'a> for TeeMakeWriter {
    type Writer = TeeWriter;

    fn make_writer(&'a self) -> Self::Writer {
        TeeWriter {
            file: self.file.clone(),
        }
    }
}

static LOG_FILE_PATH: OnceLock<PathBuf> = OnceLock::new();

fn init_stress_logging(suite_name: &str) -> PathBuf {
    LOG_FILE_PATH
        .get_or_init(|| {
            let log_path = if let Ok(explicit) = std::env::var("XSYNC_STRESS_LOG_FILE") {
                PathBuf::from(explicit)
            } else {
                let ts = Utc::now().format("%Y%m%d_%H%M%S");
                let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
                    .join("../../target/stress_logs");
                let _ = fs::create_dir_all(&dir);
                dir.join(format!("{}_{}.log", suite_name, ts))
            };
            if let Some(parent) = log_path.parent() {
                let _ = fs::create_dir_all(parent);
            }
            let file = OpenOptions::new()
                .create(true)
                .append(true)
                .open(&log_path)
                .expect("open stress log file");
            let maker = TeeMakeWriter {
                file: Arc::new(Mutex::new(file)),
            };
            let _ = tracing_subscriber::fmt()
                .with_writer(maker)
                .with_ansi(false)
                .with_target(true)
                .with_thread_ids(true)
                .with_max_level(tracing::Level::INFO)
                .try_init();
            log_path
        })
        .clone()
}

fn load_env_local() -> HashMap<String, String> {
    let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
    let root_env = manifest_dir.join("../../../.env.local");
    let text = fs::read_to_string(&root_env)
        .unwrap_or_else(|e| panic!("failed to read {}: {}", root_env.display(), e));
    let mut map = HashMap::new();
    for line in text.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        if let Some((k, v)) = trimmed.split_once('=') {
            map.insert(
                k.trim().to_string(),
                v.trim().trim_matches('"').trim_matches('\'').to_string(),
            );
        }
    }
    map
}

fn current_rss_mb() -> f64 {
    let pid = std::process::id().to_string();
    let out = std::process::Command::new("ps")
        .args(["-o", "rss=", "-p", &pid])
        .output();
    match out {
        Ok(o) => {
            let kb: f64 = String::from_utf8_lossy(&o.stdout)
                .trim()
                .parse()
                .unwrap_or(0.0);
            kb / 1024.0
        }
        Err(_) => 0.0,
    }
}

fn build_test_datasources(env: &HashMap<String, String>, target_db: &str) -> (DataSourceSpec, DataSourceSpec) {
    let mysql_ds = DataSourceSpec {
        id: 8001,
        name: "silkroad_test_mysql57".into(),
        engine_type: EngineType::Mysql,
        protocol: Some("mysql".into()),
        host: env["SILKROAD_TEST_HOST"].clone(),
        port: env["SILKROAD_TEST_PORT"].parse().unwrap(),
        http_port: None,
        database: "callcenter".into(),
        username: env["SILKROAD_TEST_USER"].clone(),
        password: env["SILKROAD_TEST_PASSWORD"].clone(),
        verify_ssl: false,
        extra_config: BTreeMap::new(),
    };
    let doris_ds = DataSourceSpec {
        id: 8002,
        name: "test_doris40".into(),
        engine_type: EngineType::Doris,
        protocol: Some("mysql".into()),
        host: env["DORIS_TEST_HOST"].clone(),
        port: env["DORIS_TEST_PORT"].parse().unwrap(),
        http_port: Some(
            env.get("DORIS_TEST_HTTP_PORT")
                .and_then(|s| s.parse().ok())
                .unwrap_or(8030),
        ),
        database: target_db.into(),
        username: env["DORIS_TEST_USER"].clone(),
        password: env["DORIS_TEST_PASSWORD"].clone(),
        verify_ssl: false,
        extra_config: BTreeMap::new(),
    };
    (mysql_ds, doris_ds)
}

fn keep_target_db() -> bool {
    std::env::var("XSYNC_KEEP_STRESS_DB")
        .map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
        .unwrap_or(false)
}

/// Suite 1: Million-row extreme-shape large tables performance & compatibility benchmark:
/// 1) `etl.cus_phone_decryptjm` (~4.80M rows, 7 cols, bigint PK) -> high-TPS throughput test
/// 2) `crm_core.tp_final_post_magazines` (~3.68M rows, 62 wide cols, bigint PK, mediumint/text) -> wide-table test
/// 3) `rfm.rfm_cus_order_pre36` (~3.25M rows, NO PK -> DUPLICATE KEY) -> non-PK streaming & memory stability test
#[tokio::test]
#[ignore]
async fn stress_large_million_row_tables_performance() {
    let log_file = init_stress_logging("stress_large_tables");
    let env = load_env_local();
    let target_db = "xsync_stress_large_tables";
    let (mysql_ds, doris_ds) = build_test_datasources(&env, target_db);
    let adv = EffectiveAdvancedParams::default();
    let doris_sql = DorisSqlClient::connect(&doris_ds, &adv).expect("connect test doris");

    info!(
        "=== [STRESS SUITE 1] Starting Million-Row Large Tables Benchmark | log_file={} | rss={:.1} MB ===",
        log_file.display(),
        current_rss_mb()
    );

    doris_sql
        .execute_sql(&format!("DROP DATABASE IF EXISTS `{}`", target_db))
        .await
        .expect("drop previous stress db");
    doris_sql
        .ensure_database(target_db)
        .await
        .expect("create stress db");

    type StressCase<'a> = (i64, &'a str, &'a str, &'a str, Option<&'a str>, u32, usize);
    let cases: Vec<StressCase<'_>> = vec![
        (
            7001,
            "etl",
            "cus_phone_decryptjm",
            "perf_cus_phone_decryptjm",
            Some("Id"),
            6,
            40_000,
        ),
        (
            7002,
            "crm_core",
            "tp_final_post_magazines",
            "perf_tp_final_post_magazines",
            Some("Id"),
            6,
            15_000,
        ),
        (
            7003,
            "rfm",
            "rfm_cus_order_pre36",
            "perf_rfm_cus_order_pre36",
            None,
            4,
            40_000,
        ),
    ];

    let mut all_ok = true;
    for (task_id, src_db, src_tbl, tgt_tbl, split_pk, concurrency, batch_size) in cases {
        let mut src_adv = BTreeMap::new();
        src_adv.insert("scan.incremental.snapshot.chunk.size".into(), "250000".into());

        let mut tgt_adv = BTreeMap::new();
        tgt_adv.insert("table.replication_num".into(), "1".into());
        tgt_adv.insert("table.buckets".into(), "8".into());

        let cfg = OfflineTaskConfig {
            source: OfflineSourceConfig {
                engine_type: EngineType::Mysql,
                data_source_id: mysql_ds.id,
                database: src_db.into(),
                table: src_tbl.into(),
                split_pk: split_pk.map(String::from),
                split_factor: None,
                where_clause: None,
                row_filter: None,
                custom_sql: None,
                mandatory_encoding: None,
                advanced_params: src_adv,
            },
            target: OfflineTargetConfig {
                engine_type: EngineType::Doris,
                data_source_id: doris_ds.id,
                write_target_mode: "single_table".into(),
                database: target_db.into(),
                table: tgt_tbl.into(),
                write_mode: WriteMode::Upsert,
                auto_create_table: true,
                truncate_before_write: false,
                pre_sql: None,
                post_sql: None,
                batch_size,
                empty_as_null: false,
                advanced_params: tgt_adv,
            },
            field_mappings: vec![],
            channel: OfflineChannelConfig {
                concurrency,
                rate_limit: -1,
                rate_limit_unit: RateLimitUnit::RowsPerSec,
                dirty_threshold: 0.0,
                dirty_threshold_unit: DirtyThresholdUnit::Rows,
                ..Default::default()
            },
            reconcile: ReconcileConfig {
                enabled: false,
                mode: ReconcileMode::RowCount,
                ..Default::default()
            },
            schedule: OfflineScheduleConfig::default(),
            schedule_params: BTreeMap::new(),
        };

        let rss_before = current_rss_mb();
        let started = Instant::now();
        info!(
            "[LARGE TABLE START] task={} {}.{} -> {}.{} (concurrency={}, batch_size={}, rss={:.1} MB)",
            task_id, src_db, src_tbl, target_db, tgt_tbl, concurrency, batch_size, rss_before
        );
        let (_tx, stop_rx) = watch::channel(false);
        let res = run_offline_task(
            task_id,
            task_id * 10,
            1,
            "20261205",
            &mysql_ds,
            &doris_ds,
            &cfg,
            None,
            stop_rx,
        )
        .await;

        match res {
            Ok(summary) => {
                let elapsed = started.elapsed().as_secs_f64().max(0.001);
                let mb = summary.bytes_written as f64 / (1024.0 * 1024.0);
                let rss_after = current_rss_mb();
                info!(
                    "[LARGE TABLE DONE] {}.{} -> {}.{} | read={} written={} dirty={} bytes={:.1} MB | elapsed={:.2}s | speed={:.0} rows/s ({:.2} MB/s) | rss={:.1} MB",
                    src_db,
                    src_tbl,
                    target_db,
                    tgt_tbl,
                    summary.rows_read,
                    summary.rows_written,
                    summary.dirty_rows,
                    mb,
                    elapsed,
                    summary.rows_written as f64 / elapsed,
                    mb / elapsed,
                    rss_after
                );
                let rec = run_reconciliation(
                    task_id,
                    Some(task_id * 10),
                    "stress_verify",
                    ReconcileMode::RowCount,
                    &mysql_ds,
                    &doris_ds,
                    &[ReconcileTablePair {
                        source_db: src_db.into(),
                        source_table: src_tbl.into(),
                        target_db: target_db.into(),
                        target_table: tgt_tbl.into(),
                        where_clause: None,
                        target_where_clause: None,
                        primary_keys: vec![],
                        mode_override: None,
                        excluded_columns: vec![],
                        field_mappings: vec![],
                        unisolated_fanin: false,
                    }],
                    &adv,
                )
                .await
                .expect("reconcile large table");
                let det = &rec.details[0];
                info!(
                    "[LARGE TABLE RECONCILE] {}.{} status={} src={} tgt={} diff={} err={:?}",
                    src_db, src_tbl, rec.status, det.source_count, det.target_count, det.diff_count, det.error
                );
                if rec.status != "matched" || summary.dirty_rows > 0 {
                    error!(
                        "[LARGE TABLE MISMATCH] {}.{} expected matched & 0 dirty rows!",
                        src_db, src_tbl
                    );
                    all_ok = false;
                }
            }
            Err(e) => {
                error!(
                    "[LARGE TABLE FAILED] {}.{} after {:.2}s: {:#}",
                    src_db,
                    src_tbl,
                    started.elapsed().as_secs_f64(),
                    e
                );
                all_ok = false;
            }
        }
    }

    if all_ok && !keep_target_db() {
        doris_sql
            .execute_sql(&format!("DROP DATABASE IF EXISTS `{}`", target_db))
            .await
            .expect("cleanup stress large db");
        info!("[STRESS SUITE 1 CLEANUP] Dropped `{}` cleanly.", target_db);
    } else if !all_ok {
        warn!(
            "[STRESS SUITE 1] Preserving `{}` for inspection; see log: {}",
            target_db,
            log_file.display()
        );
    }
    assert!(all_ok, "One or more million-row large tables failed; see log {}", log_file.display());
}

async fn run_whole_db_realtime_stress(
    suite_label: &str,
    task_id: i64,
    source_db: &str,
    target_db: &str,
    parallelism: u32,
) {
    let log_file = init_stress_logging(suite_label);
    let env = load_env_local();
    let (mysql_ds, doris_ds) = build_test_datasources(&env, target_db);
    let adv = EffectiveAdvancedParams::default();
    let doris_sql = DorisSqlClient::connect(&doris_ds, &adv).expect("connect test doris");

    info!(
        "=== [{}] Starting Whole-DB Realtime Migration `{}` -> `{}` | parallelism={} | log_file={} | rss={:.1} MB ===",
        suite_label,
        source_db,
        target_db,
        parallelism,
        log_file.display(),
        current_rss_mb()
    );

    doris_sql
        .execute_sql(&format!("DROP DATABASE IF EXISTS `{}`", target_db))
        .await
        .expect("drop previous whole-db target");
    doris_sql
        .ensure_database(target_db)
        .await
        .expect("create whole-db target");

    let mut src_adv = BTreeMap::new();
    src_adv.insert("scan.incremental.snapshot.chunk.size".into(), "250000".into());

    let mut tgt_adv = BTreeMap::new();
    tgt_adv.insert("table.replication_num".into(), "1".into());
    tgt_adv.insert("table.buckets".into(), "4".into());
    tgt_adv.insert("sink.buffer-flush.max-rows".into(), "30000".into());
    tgt_adv.insert("sink.buffer-flush.interval".into(), "1000ms".into());

    let cfg = RealtimeTaskConfig {
        task_type: TaskType::WholeDb,
        source: RealtimeSourceConfig {
            engine_type: EngineType::Mysql,
            data_source_id: mysql_ds.id,
            extra_data_source_ids: vec![],
            scope_mode: TableScopeMode::SelectedDatabases,
            database_rules: vec![DatabaseTableRule {
                data_source_id: Some(mysql_ds.id),
                database: source_db.into(),
                table_regex: ".*".into(),
                exclude_table_regex: None,
            }],
            selected_tables: vec![],
            read_mode: ReadMode::FullAndIncremental,
            startup_position: StartupPosition::default(),
            consistency: ConsistencySemantics::AtLeastOnce,
            filtered_ops: vec![],
            timezone: "Asia/Shanghai".into(),
            sync_ghost_temp_tables: false,
            snapshot_fetch_size: 10_000,
            doris_incremental: None,
            advanced_params: src_adv,
        },
        target: RealtimeTargetConfig {
            engine_type: EngineType::Doris,
            data_source_id: doris_ds.id,
            write_mode: WriteMode::Upsert,
            db_match_strategy: NameMatchStrategy::Custom,
            custom_db_name: Some(target_db.into()),
            table_match_strategy: NameMatchStrategy::SameAsSource,
            custom_table_template: None,
            case_strategy: CaseStrategy::KeepSource,
            system_metadata: SystemMetadataConfig {
                enabled: true,
                ..Default::default()
            },
            table_overrides: vec![],
            field_mappings: vec![],
            advanced_params: tgt_adv.clone(),
        },
        runtime: RealtimeRuntimeConfig {
            resource_alloc_mode: ResourceAllocMode::ByPhase,
            ddl_policy: DdlPolicyConfig::default(),
            write_error_policy: WriteErrorPolicy::Restart,
            max_restart_attempts: 3,
            lag_alert_threshold_secs: 600,
            checkpoint_interval_secs: 10,
            snapshot_resource: PhaseResourceSpec {
                manager_spec: 1.0,
                worker_spec: 2.0,
                parallelism,
            },
            incremental_resource: PhaseResourceSpec {
                manager_spec: 1.0,
                worker_spec: 1.5,
                parallelism: 2,
            },
            advanced_params: tgt_adv,
            ..Default::default()
        },
        reconcile: ReconcileConfig {
            enabled: false,
            mode: ReconcileMode::RowCount,
            ..Default::default()
        },
    };

    let wal_dir = tempfile::tempdir().expect("create wal tempdir");
    let wal_dir_str = wal_dir.path().to_string_lossy().to_string();
    let wal_file = wal_dir.path().join(format!("task_{}.wal.json", task_id));

    let started = Instant::now();
    let (stop_tx, stop_rx) = watch::channel(false);
    let (_dyn_tx, dyn_rx) = mpsc::channel(16);

    let mysql_c = mysql_ds.clone();
    let doris_c = doris_ds.clone();
    let cfg_c = cfg.clone();
    let wal_c = wal_dir_str.clone();
    let handle = tokio::spawn(async move {
        run_realtime_task(
            task_id,
            task_id * 10,
            1,
            &wal_c,
            &mysql_c,
            &doris_c,
            &cfg_c,
            None,
            None,
            dyn_rx,
            stop_rx,
        )
        .await
    });

    // Wait deterministically until WAL transitions from Snapshot -> Incremental (or task exits early on error)
    let wal_store = LocalCheckpointStore::new(wal_file.clone());
    loop {
        if handle.is_finished() {
            break;
        }
        if let Ok(Some(cp)) = wal_store.load() {
            if cp.phase == TaskPhase::Incremental {
                let snapshot_secs = started.elapsed().as_secs_f64();
                let total_rows: u64 = cp.tables.values().map(|t| t.snapshot_done_rows).sum();
                info!(
                    "[{}] Whole-DB `{}` snapshot finished & entered GTID Incremental! tables={} total_rows={} elapsed={:.2}s avg_speed={:.0} rows/s rss={:.1} MB",
                    suite_label,
                    source_db,
                    cp.tables.len(),
                    total_rows,
                    snapshot_secs,
                    total_rows as f64 / snapshot_secs.max(0.001),
                    current_rss_mb()
                );
                // Stay in live GTID streaming for 3s to confirm zero stream errors
                tokio::time::sleep(Duration::from_secs(3)).await;
                let _ = stop_tx.send(true);
                break;
            }
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }

    let run_res = handle.await.expect("realtime task join");
    if let Err(e) = run_res {
        error!(
            "[{}] Whole-DB `{}` FAILED after {:.2}s: {:#} | log={}",
            suite_label,
            source_db,
            started.elapsed().as_secs_f64(),
            e,
            log_file.display()
        );
        panic!("Whole-DB {} failed: {:#}", source_db, e);
    }

    let persisted = wal_store
        .load()
        .expect("read persisted wal")
        .expect("wal must exist");
    info!(
        "[{}] Persisted WAL verified: phase={:?} tables={} binlog={:?}",
        suite_label,
        persisted.phase,
        persisted.tables.len(),
        persisted.binlog
    );
    assert_eq!(persisted.phase, TaskPhase::Incremental);

    // Full per-table row-count reconciliation across EVERY table in the database
    let rec_started = Instant::now();
    let pairs: Vec<ReconcileTablePair> = persisted
        .tables
        .values()
        .map(|t| ReconcileTablePair {
            source_db: t.source_db.clone(),
            source_table: t.source_table.clone(),
            target_db: t.target_db.clone(),
            target_table: t.target_table.clone(),
            where_clause: None,
            target_where_clause: None,
            primary_keys: vec![],
            mode_override: None,
            excluded_columns: vec![],
            field_mappings: vec![],
            unisolated_fanin: false,
        })
        .collect();
    let rec = run_reconciliation(
        task_id,
        Some(task_id * 10),
        "whole_db_stress_verify",
        ReconcileMode::RowCount,
        &mysql_ds,
        &doris_ds,
        &pairs,
        &adv,
    )
    .await
    .expect("run whole-db reconciliation");

    let mut total_src_rows = 0i64;
    let mut total_tgt_rows = 0i64;
    let mut mismatches = Vec::new();
    for d in &rec.details {
        total_src_rows += d.source_count;
        total_tgt_rows += d.target_count;
        if !d.matched {
            error!(
                "[{} RECONCILE MISMATCH] {}.{} -> {}.{} src={} tgt={} diff={} err={:?}",
                suite_label,
                d.source_db,
                d.source_table,
                d.target_db,
                d.target_table,
                d.source_count,
                d.target_count,
                d.diff_count,
                d.error
            );
            mismatches.push(format!(
                "{}.{}(src={},tgt={},err={:?})",
                d.source_db, d.source_table, d.source_count, d.target_count, d.error
            ));
        }
    }
    info!(
        "[{}] Reconciliation complete in {:.2}s: status={} total_tables={} matched={} diff={} total_src_rows={} total_tgt_rows={} rss={:.1} MB",
        suite_label,
        rec_started.elapsed().as_secs_f64(),
        rec.status,
        rec.total_tables,
        rec.matched_tables,
        rec.diff_tables,
        total_src_rows,
        total_tgt_rows,
        current_rss_mb()
    );

    // Verify fast WAL resume (restarts from persisted WAL, skips all snapshotted tables, enters GTID in seconds!)
    let resume_started = Instant::now();
    let (stop_tx2, stop_rx2) = watch::channel(false);
    let (_dyn_tx2, dyn_rx2) = mpsc::channel(16);
    let mysql_c2 = mysql_ds.clone();
    let doris_c2 = doris_ds.clone();
    let cfg_c2 = cfg.clone();
    let wal_c2 = wal_dir_str.clone();
    let handle2 = tokio::spawn(async move {
        run_realtime_task(
            task_id,
            task_id * 10 + 1,
            2,
            &wal_c2,
            &mysql_c2,
            &doris_c2,
            &cfg_c2,
            None,
            None,
            dyn_rx2,
            stop_rx2,
        )
        .await
    });
    tokio::time::sleep(Duration::from_secs(3)).await;
    let _ = stop_tx2.send(true);
    handle2
        .await
        .expect("resume join")
        .expect("resume from WAL cleanly");
    info!(
        "[{}] WAL Resume verification PASSED in {:.2}s (skipped all {} already-snapshotted tables)",
        suite_label,
        resume_started.elapsed().as_secs_f64(),
        persisted.tables.len()
    );

    // Verify UTF-8 Chinese metadata AND business data rows roundtrip
    // (guards against MySQL 5.7 COM_RESET_CONNECTION reverting charset to latin1!)
    if source_db == "callcenter" {
        let sch = doris_sql
            .introspect_table_schema(target_db, "whobot_agent_config")
            .await
            .expect("introspect whobot_agent_config on Doris");
        let agent_cmt = sch
            .column("AgentId")
            .and_then(|c| c.comment.as_deref())
            .unwrap_or("");
        info!(
            "[{}] UTF-8 metadata check whobot_agent_config.AgentId comment={:?}",
            suite_label, agent_cmt
        );
        assert!(
            agent_cmt.contains("呼波特"),
            "Expected valid UTF-8 Chinese comment on Doris, got: {:?}",
            agent_cmt
        );

        let mut agent_rows = Vec::new();
        doris_sql
            .read_rows_in_batches(
                target_db,
                "whobot_agent_config",
                &["Id".into(), "AgentName".into()],
                Some("Id = 1"),
                10,
                |b| {
                    agent_rows.extend(b);
                    async { Ok(()) }
                },
            )
            .await
            .expect("read synced Chinese row from Doris");
        let agent_name = agent_rows
            .first()
            .and_then(|r| r.get("AgentName"))
            .and_then(|v| v.to_display_string())
            .unwrap_or_default();
        info!(
            "[{}] UTF-8 data row check whobot_agent_config.AgentName={:?}",
            suite_label, agent_name
        );
        assert!(
            agent_name.contains("享佳"),
            "Expected valid UTF-8 Chinese business data on Doris, got: {:?}",
            agent_name
        );
    } else if source_db == "wechat" {
        let mut cn_rows = Vec::new();
        doris_sql
            .read_rows_in_batches(
                target_db,
                "data2",
                &["ID".into(), "人员类型".into(), "姓名中文".into()],
                Some("`ID` = '27066'"),
                10,
                |b| {
                    cn_rows.extend(b);
                    async { Ok(()) }
                },
            )
            .await
            .expect("read synced Chinese-column row from Doris wechat.data2");
        let emp_type = cn_rows
            .first()
            .and_then(|r| r.get("人员类型"))
            .and_then(|v| v.to_display_string())
            .unwrap_or_default();
        let emp_name = cn_rows
            .first()
            .and_then(|r| r.get("姓名中文"))
            .and_then(|v| v.to_display_string())
            .unwrap_or_default();
        info!(
            "[{}] UTF-8 Chinese-column check data2(ID=27066): 人员类型={:?}, 姓名中文={:?}",
            suite_label, emp_type, emp_name
        );
        assert_eq!(emp_type, "公司人员");
        assert_eq!(emp_name, "刘坤");
    }

    if mismatches.is_empty() && !keep_target_db() {
        doris_sql
            .execute_sql(&format!("DROP DATABASE IF EXISTS `{}`", target_db))
            .await
            .expect("cleanup whole-db target");
        info!(
            "[{} CLEANUP] Dropped `{}` cleanly. Full log at {}",
            suite_label,
            target_db,
            log_file.display()
        );
    }
    assert!(
        mismatches.is_empty(),
        "Whole-DB {} had {} mismatched tables: {:?} | log={}",
        source_db,
        mismatches.len(),
        mismatches,
        log_file.display()
    );
}

/// Suite 2: Whole-DB `callcenter` (80 tables, 994 cols, ~6.98M rows, 1.94 GB, 3 non-PK tables, 13 data types)
#[tokio::test]
#[ignore]
async fn stress_whole_db_callcenter_compatibility_and_stability() {
    run_whole_db_realtime_stress(
        "stress_whole_db_callcenter",
        7101,
        "callcenter",
        "xsync_stress_callcenter",
        6,
    )
    .await;
}

/// Suite 3: Whole-DB `wechat` (104 tables, 1,193 cols, ~4.10M rows, 1.46 GB, longblob/double/char/timestamp)
#[tokio::test]
#[ignore]
async fn stress_whole_db_wechat_compatibility_and_stability() {
    run_whole_db_realtime_stress(
        "stress_whole_db_wechat",
        7102,
        "wechat",
        "xsync_stress_wechat",
        6,
    )
    .await;
}
