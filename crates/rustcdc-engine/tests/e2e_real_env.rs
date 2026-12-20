//! Real-environment end-to-end integration tests reading credentials from `../.env.local`.
//! - Test MySQL is accessed strictly READ-ONLY (SELECT + Binlog dump).
//! - Test Doris uses a brand-new isolated database `xsync_e2e_verify` that is dropped on cleanup.
//!
//! Run manually with:
//! `cargo test -p rustcdc-engine --test e2e_real_env -- --ignored --nocapture`

use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::time::Duration;
use tokio::sync::{mpsc, watch};
use rustcdc_connector_doris::DorisSqlClient;
use rustcdc_engine::{
    run_offline_task, run_realtime_task, run_reconciliation, ReconcileTablePair,
};
use rustcdc_protocol::{
    CaseStrategy, ConsistencySemantics, DataSourceSpec, DdlPolicyConfig, DirtyThresholdUnit,
    EffectiveAdvancedParams, EngineType, FieldMappingItem, LocalCheckpointStore, NameMatchStrategy,
    OfflineChannelConfig, OfflineScheduleConfig, OfflineSourceConfig, OfflineTargetConfig,
    OfflineTaskConfig, PhaseResourceSpec, RateLimitUnit, ReadMode, RealtimeRuntimeConfig,
    RealtimeSourceConfig, RealtimeTargetConfig, RealtimeTaskConfig, ReconcileConfig, ReconcileMode,
    ResourceAllocMode, SelectedTableRef, StartupPosition, SystemMetadataConfig, TableScopeMode,
    TaskPhase, TaskType, WriteErrorPolicy, WriteMode,
};

fn load_env_local() -> HashMap<String, String> {
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let env_path = manifest_dir
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .join(".env.local");
    let content = std::fs::read_to_string(&env_path)
        .unwrap_or_else(|e| panic!("failed to read {:?}: {}", env_path, e));
    let mut map = HashMap::new();
    for line in content.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        if let Some((k, v)) = trimmed.split_once('=') {
            map.insert(k.trim().to_string(), v.trim().to_string());
        }
    }
    map
}

fn build_test_datasources(env: &HashMap<String, String>) -> (DataSourceSpec, DataSourceSpec) {
    let mysql_ds = DataSourceSpec {
        id: 9001,
        name: "silkroad_test_mysql".into(),
        engine_type: EngineType::Mysql,
        protocol: Some("mysql".into()),
        host: env["SILKROAD_TEST_HOST"].clone(),
        port: env["SILKROAD_TEST_PORT"].parse().unwrap(),
        http_port: None,
        database: "center".into(),
        username: env["SILKROAD_TEST_USER"].clone(),
        password: env["SILKROAD_TEST_PASSWORD"].clone(),
        verify_ssl: false,
        extra_config: BTreeMap::new(),
    };
    let doris_ds = DataSourceSpec {
        id: 9002,
        name: "test_doris".into(),
        engine_type: EngineType::Doris,
        protocol: Some("mysql".into()),
        host: env["DORIS_TEST_HOST"].clone(),
        port: env["DORIS_TEST_PORT"].parse().unwrap(),
        http_port: Some(8030),
        database: "xsync_e2e_verify".into(),
        username: env["DORIS_TEST_USER"].clone(),
        password: env["DORIS_TEST_PASSWORD"].clone(),
        verify_ssl: false,
        extra_config: BTreeMap::new(),
    };
    (mysql_ds, doris_ds)
}

#[tokio::test]
#[ignore]
async fn e2e_mysql_doris_offline_realtime_cdc_and_reconcile() {
    let _ = tracing_subscriber::fmt().with_test_writer().try_init();
    let env = load_env_local();
    let (mysql_ds, doris_ds) = build_test_datasources(&env);
    let test_db = "xsync_e2e_verify";
    let adv_default = EffectiveAdvancedParams::default();
    let doris_sql = DorisSqlClient::connect(&doris_ds, &adv_default).unwrap();

    // Always start clean with brand-new isolated database on test Doris
    doris_sql
        .execute_sql(&format!("DROP DATABASE IF EXISTS `{}`", test_db))
        .await
        .expect("drop previous temp db");
    doris_sql
        .ensure_database(test_db)
        .await
        .expect("create isolated test db");

    // -------------------------------------------------------------------------
    // 1. Offline MySQL -> Doris (auto-create + chunked read + Stream Load 307 loopback rewrite + reconcile)
    // -------------------------------------------------------------------------
    let mut off_tgt_adv = BTreeMap::new();
    off_tgt_adv.insert("table.replication_num".into(), "1".into());
    off_tgt_adv.insert("table.buckets".into(), "2".into());

    let off_cfg = OfflineTaskConfig {
        source: OfflineSourceConfig {
            engine_type: EngineType::Mysql,
            data_source_id: mysql_ds.id,
            database: "center".into(),
            table: "after_sale_return_cost".into(),
            split_pk: Some("Id".into()),
            split_factor: None,
            where_clause: None,
            row_filter: None,
            custom_sql: None,
            mandatory_encoding: None,
            advanced_params: BTreeMap::new(),
        },
        target: OfflineTargetConfig {
            engine_type: EngineType::Doris,
            data_source_id: doris_ds.id,
            write_target_mode: "single_table".into(),
            database: test_db.into(),
            table: "off_after_sale_return_cost".into(),
            truncate_before_write: true,
            write_mode: WriteMode::Upsert,
            batch_size: 50,
            pre_sql: None,
            post_sql: None,
            auto_create_table: true,
            empty_as_null: false,
            advanced_params: off_tgt_adv.clone(),
        },
        field_mappings: vec![],
        schedule_params: BTreeMap::new(),
        channel: OfflineChannelConfig {
            dirty_threshold: 0.0,
            dirty_threshold_unit: DirtyThresholdUnit::Rows,
            concurrency: 2,
            rate_limit: -1,
            rate_limit_unit: RateLimitUnit::RowsPerSec,
            ..Default::default()
        },
        reconcile: ReconcileConfig {
            enabled: true,
            mode: ReconcileMode::RowCount,
            ..Default::default()
        },
        schedule: OfflineScheduleConfig::default(),
    };

    let (_stop_tx1, stop_rx1) = watch::channel(false);
    let summary = run_offline_task(
        101,
        1001,
        1,
        "20261205",
        &mysql_ds,
        &doris_ds,
        &off_cfg,
        None,
        stop_rx1,
    )
    .await
    .expect("MySQL -> Doris offline sync must succeed");
    println!("[E2E 1] MySQL -> Doris offline summary: {:?}", summary);
    assert!(summary.rows_read > 0);
    assert_eq!(summary.rows_read, summary.rows_written);
    assert_eq!(summary.dirty_rows, 0);

    let rec1 = run_reconciliation(
        101,
        Some(1001),
        "e2e_test",
        ReconcileMode::RowCount,
        &mysql_ds,
        &doris_ds,
        &[ReconcileTablePair {
            source_db: "center".into(),
            source_table: "after_sale_return_cost".into(),
            target_db: test_db.into(),
            target_table: "off_after_sale_return_cost".into(),
            where_clause: None,
            target_where_clause: None,
            primary_keys: vec!["Id".into()],
            mode_override: None,
            excluded_columns: vec![],
            field_mappings: vec![],
            unisolated_fanin: false,
        }],
        &adv_default,
    )
    .await
    .expect("reconcile MySQL -> Doris");
    println!("[E2E 1] Reconciliation: {:?}", rec1);
    assert_eq!(rec1.diff_tables, 0);
    assert_eq!(rec1.matched_tables, 1);

    // -------------------------------------------------------------------------
    // 2. Offline Doris -> Doris (explicit field mapping + constant macro ${yyyyMMdd})
    // -------------------------------------------------------------------------
    doris_sql
        .execute_sql(&format!(
            "CREATE TABLE `{}`.`d2d_target` ( \
                `cost_id` BIGINT NOT NULL, \
                `biz_dt` VARCHAR(32) NULL \
             ) ENGINE=OLAP UNIQUE KEY(`cost_id`) \
             DISTRIBUTED BY HASH(`cost_id`) BUCKETS 2 \
             PROPERTIES (\"replication_num\" = \"1\", \"enable_unique_key_merge_on_write\" = \"true\")",
            test_db
        ))
        .await
        .expect("create d2d target");

    let d2d_cfg = OfflineTaskConfig {
        source: OfflineSourceConfig {
            engine_type: EngineType::Doris,
            data_source_id: doris_ds.id,
            database: test_db.into(),
            table: "off_after_sale_return_cost".into(),
            split_pk: Some("Id".into()),
            split_factor: None,
            where_clause: None,
            row_filter: None,
            custom_sql: None,
            mandatory_encoding: None,
            advanced_params: BTreeMap::new(),
        },
        target: OfflineTargetConfig {
            engine_type: EngineType::Doris,
            data_source_id: doris_ds.id,
            write_target_mode: "single_table".into(),
            database: test_db.into(),
            table: "d2d_target".into(),
            truncate_before_write: true,
            write_mode: WriteMode::Upsert,
            batch_size: 50,
            pre_sql: None,
            post_sql: None,
            auto_create_table: false,
            empty_as_null: false,
            advanced_params: off_tgt_adv.clone(),
        },
        field_mappings: vec![
            FieldMappingItem {
                source_column: Some("Id".into()),
                source_type: None,
                constant_expr: None,
                target_column: "cost_id".into(),
                target_type: None,
                transform: None,
            },
            FieldMappingItem {
                source_column: None,
                source_type: None,
                constant_expr: Some("'${yyyy-MM-dd}'".into()),
                target_column: "biz_dt".into(),
                target_type: None,
                transform: None,
            },
        ],
        schedule_params: BTreeMap::new(),
        channel: OfflineChannelConfig {
            dirty_threshold: 0.0,
            dirty_threshold_unit: DirtyThresholdUnit::Rows,
            concurrency: 2,
            rate_limit: 5000,
            rate_limit_unit: RateLimitUnit::RowsPerSec,
            ..Default::default()
        },
        reconcile: ReconcileConfig::default(),
        schedule: OfflineScheduleConfig::default(),
    };
    let (_stop_tx2, stop_rx2) = watch::channel(false);
    let d2d_summary = run_offline_task(
        102,
        1002,
        1,
        "20261205",
        &doris_ds,
        &doris_ds,
        &d2d_cfg,
        None,
        stop_rx2,
    )
    .await
    .expect("Doris -> Doris offline sync must succeed");
    println!("[E2E 2] Doris -> Doris summary: {:?}", d2d_summary);
    assert_eq!(d2d_summary.rows_written, summary.rows_written);

    // -------------------------------------------------------------------------
    // 3. Realtime MySQL -> Doris (lock-free snapshot -> live GTID Binlog CDC -> graceful pause -> WAL resume)
    // -------------------------------------------------------------------------
    let wal_dir = tempfile::tempdir().unwrap();
    let wal_dir_str = wal_dir.path().to_string_lossy().to_string();

    let mut rt_adv = BTreeMap::new();
    rt_adv.insert("table.replication_num".into(), "1".into());
    rt_adv.insert("table.buckets".into(), "2".into());
    rt_adv.insert("sink.buffer-flush.interval".into(), "1000ms".into());

    let rt_cfg = RealtimeTaskConfig {
        task_type: TaskType::WholeDb,
        source: RealtimeSourceConfig {
            engine_type: EngineType::Mysql,
            data_source_id: mysql_ds.id,
            extra_data_source_ids: vec![],
            scope_mode: TableScopeMode::SelectedTables,
            database_rules: vec![],
            selected_tables: vec![SelectedTableRef {
                data_source_id: Some(mysql_ds.id),
                database: "center".into(),
                table: "after_sale_task".into(),
            }],
            read_mode: ReadMode::FullAndIncremental,
            startup_position: StartupPosition::default(),
            consistency: ConsistencySemantics::AtLeastOnce,
            filtered_ops: vec![],
            timezone: "Asia/Shanghai".into(),
            sync_ghost_temp_tables: false,
            snapshot_fetch_size: 10_000,
            doris_incremental: None,
            advanced_params: BTreeMap::new(),
        },
        target: RealtimeTargetConfig {
            engine_type: EngineType::Doris,
            data_source_id: doris_ds.id,
            write_mode: WriteMode::Upsert,
            db_match_strategy: NameMatchStrategy::Custom,
            custom_db_name: Some(test_db.into()),
            table_match_strategy: NameMatchStrategy::Custom,
            custom_table_template: Some("rt_${source_table}".into()),
            case_strategy: CaseStrategy::KeepSource,
            system_metadata: SystemMetadataConfig {
                enabled: true,
                ..Default::default()
            },
            table_overrides: vec![],
            field_mappings: vec![],
            advanced_params: rt_adv.clone(),
        },
        reconcile: ReconcileConfig {
            enabled: true,
            mode: ReconcileMode::RowCount,
            ..Default::default()
        },
        runtime: RealtimeRuntimeConfig {
            resource_alloc_mode: ResourceAllocMode::ByPhase,
            snapshot_resource: PhaseResourceSpec {
                manager_spec: 1.0,
                worker_spec: 1.5,
                parallelism: 2,
            },
            incremental_resource: PhaseResourceSpec {
                manager_spec: 1.0,
                worker_spec: 1.5,
                parallelism: 2,
            },
            ddl_policy: DdlPolicyConfig::default(),
            checkpoint_interval_secs: 5,
            write_error_policy: WriteErrorPolicy::Restart,
            max_restart_attempts: 3,
            lag_alert_threshold_secs: 600,
            advanced_params: rt_adv,
            ..Default::default()
        },
    };

    // Run 1: Full snapshot -> live GTID Binlog CDC -> wait until WAL reaches Incremental + 2s -> graceful pause
    let (stop_tx3, stop_rx3) = watch::channel(false);
    let (_dyn_tx3, dyn_rx3) = mpsc::channel(8);
    let wal_watch_path = wal_dir.path().join("task_201.wal.json");
    let stopper = tokio::spawn(async move {
        let store = LocalCheckpointStore::new(wal_watch_path);
        for _ in 0..60 {
            if let Ok(Some(cp)) = store.load() {
                if cp.phase == TaskPhase::Incremental {
                    tokio::time::sleep(Duration::from_secs(2)).await;
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        let _ = stop_tx3.send(true);
    });
    run_realtime_task(
        201,
        2001,
        1,
        &wal_dir_str,
        &mysql_ds,
        &doris_ds,
        &rt_cfg,
        None,
        None,
        dyn_rx3,
        stop_rx3,
    )
    .await
    .expect("Realtime run 1 (snapshot + GTID binlog + pause) must succeed");
    let _ = stopper.await;

    // Verify local WAL checkpoint persisted with Incremental phase & GTID
    let wal_store = LocalCheckpointStore::new(wal_dir.path().join("task_201.wal.json"));
    let saved_cp = wal_store
        .load()
        .expect("WAL checksum valid")
        .expect("WAL must exist");
    println!(
        "[E2E 3] Persisted WAL phase={:?}, binlog={:?}",
        saved_cp.phase, saved_cp.binlog
    );
    assert_eq!(saved_cp.phase, TaskPhase::Incremental);
    assert!(saved_cp.binlog.as_ref().and_then(|b| b.gtid_set.as_ref()).is_some());

    // Verify Doris target table has _rustcdc_ingest_time and matches source row count
    let rt_schema = doris_sql
        .introspect_table_schema(test_db, "rt_after_sale_task")
        .await
        .expect("introspect realtime target");
    assert!(rt_schema.column("_rustcdc_ingest_time").is_some());

    let rec_rt = run_reconciliation(
        201,
        Some(2001),
        "e2e_rt_verify",
        ReconcileMode::RowCount,
        &mysql_ds,
        &doris_ds,
        &[ReconcileTablePair {
            source_db: "center".into(),
            source_table: "after_sale_task".into(),
            target_db: test_db.into(),
            target_table: "rt_after_sale_task".into(),
            where_clause: None,
            target_where_clause: None,
            primary_keys: vec!["Id".into()],
            mode_override: None,
            excluded_columns: vec![],
            field_mappings: vec![],
            unisolated_fanin: false,
        }],
        &adv_default,
    )
    .await
    .expect("reconcile realtime table");
    println!("[E2E 3] Realtime reconciliation: {:?}", rec_rt);
    assert_eq!(rec_rt.diff_tables, 0);

    // Run 2: Resume directly from WAL Checkpoint (skips snapshot, enters GTID Binlog immediately)
    let (stop_tx4, stop_rx4) = watch::channel(false);
    let (_dyn_tx4, dyn_rx4) = mpsc::channel(8);
    let stopper2 = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_secs(2)).await;
        let _ = stop_tx4.send(true);
    });
    run_realtime_task(
        201,
        2002,
        2,
        &wal_dir_str,
        &mysql_ds,
        &doris_ds,
        &rt_cfg,
        None,
        None,
        dyn_rx4,
        stop_rx4,
    )
    .await
    .expect("Realtime run 2 (WAL resume) must succeed");
    let _ = stopper2.await;

    // 4. Clean up isolated test database on test Doris
    doris_sql
        .execute_sql(&format!("DROP DATABASE IF EXISTS `{}`", test_db))
        .await
        .expect("cleanup isolated test db");
    println!("[E2E DONE] Isolated test db `{}` cleaned up cleanly.", test_db);
}

#[tokio::test]
#[ignore]
async fn e2e_writable_mysql_all_four_directions_live_cdc_ddl_and_dynamic_add_table() {
    use mysql_async::prelude::Queryable;
    use rustcdc_connector_mysql::MysqlClient;
    use rustcdc_engine::DynamicTableCommand;

    let _ = tracing_subscriber::fmt().with_test_writer().try_init();
    let env = load_env_local();

    let writable_mysql_ds = DataSourceSpec {
        id: 9010,
        name: "ddp_test_mysql8".into(),
        engine_type: EngineType::Mysql,
        protocol: Some("mysql".into()),
        host: env["DDP_TEST_HOST"].clone(),
        port: env["DDP_TEST_PORT"].parse().unwrap(),
        http_port: None,
        database: "xsync_e2e_src".into(),
        username: env["DDP_TEST_USER"].clone(),
        password: env["DDP_TEST_PASSWORD"].clone(),
        verify_ssl: false,
        extra_config: BTreeMap::new(),
    };
    let doris_ds = DataSourceSpec {
        id: 9011,
        name: "test_doris".into(),
        engine_type: EngineType::Doris,
        protocol: Some("mysql".into()),
        host: env["DORIS_TEST_HOST"].clone(),
        port: env["DORIS_TEST_PORT"].parse().unwrap(),
        http_port: Some(8030),
        database: "xsync_e2e_dst".into(),
        username: env["DORIS_TEST_USER"].clone(),
        password: env["DORIS_TEST_PASSWORD"].clone(),
        verify_ssl: false,
        extra_config: BTreeMap::new(),
    };

    let src_db = "xsync_e2e_src";
    let dst_db = "xsync_e2e_dst";
    let adv = EffectiveAdvancedParams::default();
    let mysql_cli = MysqlClient::connect(&writable_mysql_ds, &adv, "Asia/Shanghai").unwrap();
    let doris_cli = DorisSqlClient::connect(&doris_ds, &adv).unwrap();

    // Clean start in isolated databases only
    mysql_cli
        .execute_sql(&format!("DROP DATABASE IF EXISTS `{}`", src_db))
        .await
        .unwrap();
    mysql_cli
        .execute_sql(&format!("DROP DATABASE IF EXISTS `{}`", dst_db))
        .await
        .unwrap();
    doris_cli
        .execute_sql(&format!("DROP DATABASE IF EXISTS `{}`", dst_db))
        .await
        .unwrap();
    mysql_cli.ensure_database(src_db).await.unwrap();
    mysql_cli.ensure_database(dst_db).await.unwrap();
    doris_cli.ensure_database(dst_db).await.unwrap();

    // Create rich-type source table in MySQL 8.0
    mysql_cli
        .execute_sql(&format!(
            "CREATE TABLE `{}`.`rt_orders` ( \
                `id` BIGINT NOT NULL PRIMARY KEY, \
                `customer_name` VARCHAR(64) NOT NULL, \
                `status` TINYINT(1) NOT NULL DEFAULT 1, \
                `amount` DECIMAL(18, 2) NOT NULL DEFAULT 0.00, \
                `created_at` DATETIME(3) NOT NULL DEFAULT '2026-12-05 10:00:00.123', \
                `ext_json` JSON NULL \
             ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4",
            src_db
        ))
        .await
        .unwrap();

    mysql_cli
        .execute_sql(&format!(
            "INSERT INTO `{}`.`rt_orders` (id, customer_name, status, amount, ext_json) VALUES \
             (1, 'Alice', 1, 100.50, '{{\"tier\":\"A\"}}'), \
             (2, 'Bob', 2, 200.00, '{{\"tier\":\"B\"}}'), \
             (3, 'Charlie', 1, 300.75, NULL), \
             (4, 'David', 3, 400.00, '{{\"tier\":\"C\"}}'), \
             (5, 'Eve', 1, 500.25, NULL)",
            src_db
        ))
        .await
        .unwrap();

    // Create second table for runtime dynamic add-table test (initial 3 rows)
    mysql_cli
        .execute_sql(&format!(
            "CREATE TABLE `{}`.`rt_payments` ( \
                `pay_id` BIGINT NOT NULL PRIMARY KEY, \
                `order_id` BIGINT NOT NULL, \
                `paid_amt` DECIMAL(12, 2) NOT NULL \
             ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4",
            src_db
        ))
        .await
        .unwrap();
    mysql_cli
        .execute_sql(&format!(
            "INSERT INTO `{}`.`rt_payments` (pay_id, order_id, paid_amt) VALUES \
             (101, 1, 100.50), (102, 2, 200.00), (103, 3, 300.75)",
            src_db
        ))
        .await
        .unwrap();

    // =========================================================================
    // A. Offline MySQL 8.0 -> MySQL 8.0 (auto-create + upsert + pre/post SQL + reconcile)
    // =========================================================================
    let m2m_off_cfg = OfflineTaskConfig {
        source: OfflineSourceConfig {
            engine_type: EngineType::Mysql,
            data_source_id: writable_mysql_ds.id,
            database: src_db.into(),
            table: "rt_orders".into(),
            split_pk: Some("id".into()),
            split_factor: None,
            where_clause: None,
            row_filter: None,
            custom_sql: None,
            mandatory_encoding: None,
            advanced_params: BTreeMap::new(),
        },
        target: OfflineTargetConfig {
            engine_type: EngineType::Mysql,
            data_source_id: writable_mysql_ds.id,
            write_target_mode: "single_table".into(),
            database: dst_db.into(),
            table: "off_m2m_orders".into(),
            truncate_before_write: true,
            write_mode: WriteMode::Upsert,
            batch_size: 2,
            pre_sql: Some("SELECT 1".into()),
            post_sql: Some("SELECT 1".into()),
            auto_create_table: true,
            empty_as_null: false,
            advanced_params: BTreeMap::new(),
        },
        field_mappings: vec![],
        schedule_params: BTreeMap::new(),
        channel: OfflineChannelConfig {
            dirty_threshold: 0.0,
            dirty_threshold_unit: DirtyThresholdUnit::Rows,
            concurrency: 2,
            rate_limit: -1,
            rate_limit_unit: RateLimitUnit::RowsPerSec,
            ..Default::default()
        },
        reconcile: ReconcileConfig {
            enabled: true,
            mode: ReconcileMode::RowCount,
            ..Default::default()
        },
        schedule: OfflineScheduleConfig::default(),
    };
    let (_st1, sr1) = watch::channel(false);
    let m2m_sum = run_offline_task(
        301,
        3001,
        1,
        "20261205",
        &writable_mysql_ds,
        &writable_mysql_ds,
        &m2m_off_cfg,
        None,
        sr1,
    )
    .await
    .expect("MySQL -> MySQL offline sync must succeed");
    println!("[E2E A] MySQL -> MySQL offline summary: {:?}", m2m_sum);
    assert_eq!(m2m_sum.rows_written, 5);

    // =========================================================================
    // B. Offline Doris 4.0 -> MySQL 8.0 (including LARGEINT & VARCHAR(65533) reverse mapping!)
    // =========================================================================
    doris_cli
        .execute_sql(&format!(
            "CREATE TABLE `{}`.`ads_backflow_src` ( \
                `customer_id` BIGINT NOT NULL, \
                `shop_user_id` LARGEINT NULL, \
                `account_name` VARCHAR(65533) NULL, \
                `net_amount` DECIMALV3(18, 2) NULL, \
                `biz_date` DATE NULL \
             ) ENGINE=OLAP UNIQUE KEY(`customer_id`) \
             DISTRIBUTED BY HASH(`customer_id`) BUCKETS 2 \
             PROPERTIES (\"replication_num\" = \"1\", \"enable_unique_key_merge_on_write\" = \"true\")",
            dst_db
        ))
        .await
        .unwrap();
    doris_cli
        .execute_sql(&format!(
            "INSERT INTO `{}`.`ads_backflow_src` VALUES \
             (1001, 880001, '张三', 1234.56, '2026-12-05'), \
             (1002, 880002, '李四', 9876.54, '2026-12-05'), \
             (1003, 880003, '王五', 555.00, '2026-12-05')",
            dst_db
        ))
        .await
        .unwrap();

    let d2m_off_cfg = OfflineTaskConfig {
        source: OfflineSourceConfig {
            engine_type: EngineType::Doris,
            data_source_id: doris_ds.id,
            database: dst_db.into(),
            table: "ads_backflow_src".into(),
            split_pk: Some("customer_id".into()),
            split_factor: None,
            where_clause: Some("biz_date = '${yyyy-MM-dd}'".into()),
            row_filter: None,
            custom_sql: None,
            mandatory_encoding: None,
            advanced_params: BTreeMap::new(),
        },
        target: OfflineTargetConfig {
            engine_type: EngineType::Mysql,
            data_source_id: writable_mysql_ds.id,
            write_target_mode: "single_table".into(),
            database: dst_db.into(),
            table: "off_d2m_backflow".into(),
            truncate_before_write: true,
            write_mode: WriteMode::Upsert,
            batch_size: 100,
            pre_sql: None,
            post_sql: None,
            auto_create_table: true,
            empty_as_null: false,
            advanced_params: BTreeMap::new(),
        },
        field_mappings: vec![],
        schedule_params: BTreeMap::new(),
        channel: OfflineChannelConfig {
            dirty_threshold: 0.0,
            dirty_threshold_unit: DirtyThresholdUnit::Rows,
            concurrency: 2,
            rate_limit: -1,
            rate_limit_unit: RateLimitUnit::RowsPerSec,
            ..Default::default()
        },
        reconcile: ReconcileConfig::default(),
        schedule: OfflineScheduleConfig::default(),
    };
    let (_st2, sr2) = watch::channel(false);
    let d2m_sum = run_offline_task(
        302,
        3002,
        1,
        "20261205",
        &doris_ds,
        &writable_mysql_ds,
        &d2m_off_cfg,
        None,
        sr2,
    )
    .await
    .expect("Doris -> MySQL offline sync must succeed");
    println!("[E2E B] Doris -> MySQL offline summary: {:?}", d2m_sum);
    assert_eq!(d2m_sum.rows_written, 3);
    assert_eq!(
        mysql_cli.count_rows(dst_db, "off_d2m_backflow", None).await.unwrap(),
        3
    );

    // =========================================================================
    // C. Realtime MySQL 8.0 (MINIMAL binlog_row_image!) -> Doris 4.0:
    //    Snapshot -> Live INSERT / UPDATE / DELETE / ALTER ADD COLUMN / Dynamic Add Table!
    // =========================================================================
    let wal_doris = tempfile::tempdir().unwrap();
    let wal_doris_dir = wal_doris.path().to_string_lossy().to_string();
    let mut rt_adv = BTreeMap::new();
    rt_adv.insert("table.replication_num".into(), "1".into());
    rt_adv.insert("table.buckets".into(), "2".into());
    rt_adv.insert("sink.buffer-flush.interval".into(), "600ms".into());

    let rt_m2d_cfg = RealtimeTaskConfig {
        task_type: TaskType::WholeDb,
        source: RealtimeSourceConfig {
            engine_type: EngineType::Mysql,
            data_source_id: writable_mysql_ds.id,
            extra_data_source_ids: vec![],
            scope_mode: TableScopeMode::SelectedTables,
            database_rules: vec![],
            selected_tables: vec![SelectedTableRef {
                data_source_id: Some(writable_mysql_ds.id),
                database: src_db.into(),
                table: "rt_orders".into(),
            }],
            read_mode: ReadMode::FullAndIncremental,
            startup_position: StartupPosition::default(),
            consistency: ConsistencySemantics::AtLeastOnce,
            filtered_ops: vec![],
            timezone: "Asia/Shanghai".into(),
            sync_ghost_temp_tables: false,
            snapshot_fetch_size: 10_000,
            doris_incremental: None,
            advanced_params: BTreeMap::new(),
        },
        target: RealtimeTargetConfig {
            engine_type: EngineType::Doris,
            data_source_id: doris_ds.id,
            write_mode: WriteMode::Upsert,
            db_match_strategy: NameMatchStrategy::Custom,
            custom_db_name: Some(dst_db.into()),
            table_match_strategy: NameMatchStrategy::SameAsSource,
            custom_table_template: None,
            case_strategy: CaseStrategy::KeepSource,
            system_metadata: SystemMetadataConfig {
                enabled: true,
                ..Default::default()
            },
            table_overrides: vec![],
            field_mappings: vec![],
            advanced_params: rt_adv.clone(),
        },
        reconcile: ReconcileConfig::default(),
        runtime: RealtimeRuntimeConfig {
            resource_alloc_mode: ResourceAllocMode::ByPhase,
            snapshot_resource: PhaseResourceSpec {
                manager_spec: 1.0,
                worker_spec: 1.5,
                parallelism: 2,
            },
            incremental_resource: PhaseResourceSpec {
                manager_spec: 1.0,
                worker_spec: 1.5,
                parallelism: 2,
            },
            ddl_policy: DdlPolicyConfig::default(),
            checkpoint_interval_secs: 5,
            write_error_policy: WriteErrorPolicy::Restart,
            max_restart_attempts: 3,
            lag_alert_threshold_secs: 600,
            advanced_params: rt_adv.clone(),
            ..Default::default()
        },
    };

    // Also launch D: Realtime MySQL 8.0 -> MySQL 8.0 concurrently on the same source!
    let wal_mysql = tempfile::tempdir().unwrap();
    let wal_mysql_dir = wal_mysql.path().to_string_lossy().to_string();
    let mut rt_m2m_cfg = rt_m2d_cfg.clone();
    rt_m2m_cfg.target.engine_type = EngineType::Mysql;
    rt_m2m_cfg.target.data_source_id = writable_mysql_ds.id;
    rt_m2m_cfg.target.system_metadata.enabled = false;
    rt_m2m_cfg.target.table_match_strategy = NameMatchStrategy::Custom;
    rt_m2m_cfg.target.custom_table_template = Some("rt_m2m_${source_table}".into());

    let (stop_tx_d, stop_rx_d) = watch::channel(false);
    let (dyn_tx_d, dyn_rx_d) = mpsc::channel(16);
    let (stop_tx_m, stop_rx_m) = watch::channel(false);
    let (_dyn_tx_m, dyn_rx_m) = mpsc::channel(16);

    let w_ds1 = writable_mysql_ds.clone();
    let d_ds1 = doris_ds.clone();
    let cfg_d1 = rt_m2d_cfg.clone();
    let wal_d1 = wal_doris_dir.clone();
    let handle_m2d = tokio::spawn(async move {
        run_realtime_task(
            401, 4001, 1, &wal_d1, &w_ds1, &d_ds1, &cfg_d1, None, None, dyn_rx_d, stop_rx_d,
        )
        .await
    });

    let w_ds2 = writable_mysql_ds.clone();
    let w_ds2_tgt = writable_mysql_ds.clone();
    let cfg_m1 = rt_m2m_cfg.clone();
    let wal_m1 = wal_mysql_dir.clone();
    let handle_m2m = tokio::spawn(async move {
        run_realtime_task(
            402, 4002, 1, &wal_m1, &w_ds2, &w_ds2_tgt, &cfg_m1, None, None, dyn_rx_m, stop_rx_m,
        )
        .await
    });

    // Wait until both pipelines finish initial snapshot and enter Incremental phase
    let wal_d_store = LocalCheckpointStore::new(wal_doris.path().join("task_401.wal.json"));
    let wal_m_store = LocalCheckpointStore::new(wal_mysql.path().join("task_402.wal.json"));
    for _ in 0..40 {
        let d_inc = wal_d_store
            .load()
            .ok()
            .flatten()
            .map(|c| c.phase == TaskPhase::Incremental)
            .unwrap_or(false);
        let m_inc = wal_m_store
            .load()
            .ok()
            .flatten()
            .map(|c| c.phase == TaskPhase::Incremental)
            .unwrap_or(false);
        if d_inc && m_inc {
            break;
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
    tokio::time::sleep(Duration::from_secs(1)).await;

    // 1. Live INSERT 2 rows
    mysql_cli
        .execute_sql(&format!(
            "INSERT INTO `{}`.`rt_orders` (id, customer_name, status, amount) VALUES \
             (6, 'Frank', 1, 600.00), (7, 'Grace', 2, 700.00)",
            src_db
        ))
        .await
        .unwrap();

    // 2. Live UPDATE (MINIMAL binlog_row_image: only status & amount change; customer_name='Bob' must survive!)
    mysql_cli
        .execute_sql(&format!(
            "UPDATE `{}`.`rt_orders` SET status = 9, amount = 299.99 WHERE id = 2",
            src_db
        ))
        .await
        .unwrap();

    // 3. Live DELETE row id=4
    mysql_cli
        .execute_sql(&format!(
            "DELETE FROM `{}`.`rt_orders` WHERE id = 4",
            src_db
        ))
        .await
        .unwrap();

    // 4. Live DDL: ALTER TABLE ADD COLUMN vip_tag + INSERT row using new column
    mysql_cli
        .execute_sql(&format!(
            "ALTER TABLE `{}`.`rt_orders` ADD COLUMN `vip_tag` VARCHAR(32) NULL COMMENT 'VIP标签'",
            src_db
        ))
        .await
        .unwrap();
    mysql_cli
        .execute_sql(&format!(
            "INSERT INTO `{}`.`rt_orders` (id, customer_name, status, amount, vip_tag) VALUES \
             (8, 'Henry', 1, 888.88, 'GOLD')",
            src_db
        ))
        .await
        .unwrap();

    // 5. Dynamic add new table `rt_payments` while `rt_orders` keeps streaming without downtime!
    dyn_tx_d
        .send(DynamicTableCommand::AddTables(vec![(
            src_db.to_string(),
            "rt_payments".to_string(),
        )]))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_secs(3)).await;

    // Insert 1 incremental row into the dynamically added table
    mysql_cli
        .execute_sql(&format!(
            "INSERT INTO `{}`.`rt_payments` (pay_id, order_id, paid_amt) VALUES (104, 8, 888.88)",
            src_db
        ))
        .await
        .unwrap();

    // Allow background flusher to commit all live changes
    tokio::time::sleep(Duration::from_secs(3)).await;

    // Gracefully stop both realtime tasks
    let _ = stop_tx_d.send(true);
    let _ = stop_tx_m.send(true);
    handle_m2d.await.unwrap().expect("M2D realtime worker clean exit");
    handle_m2m.await.unwrap().expect("M2M realtime worker clean exit");

    // Verify Doris target `rt_orders`: 5 + 2 - 1 + 1 = 7 rows; id=2 still has customer_name='Bob' & amount=299.99; id=8 has vip_tag='GOLD'
    let doris_orders_cnt = doris_cli.count_rows(dst_db, "rt_orders", None).await.unwrap();
    let doris_payments_cnt = doris_cli.count_rows(dst_db, "rt_payments", None).await.unwrap();
    let mysql_orders_cnt = mysql_cli
        .count_rows(dst_db, "rt_m2m_rt_orders", None)
        .await
        .unwrap();

    println!(
        "[E2E C&D] Final counts -> Doris rt_orders={} (expect 7), Doris dynamic rt_payments={} (expect 4), MySQL rt_m2m_rt_orders={} (expect 7)",
        doris_orders_cnt, doris_payments_cnt, mysql_orders_cnt
    );
    assert_eq!(doris_orders_cnt, 7);
    assert_eq!(doris_payments_cnt, 4);
    assert_eq!(mysql_orders_cnt, 7);

    // Inspect exact row values on Doris & MySQL targets to prove MINIMAL UPDATE kept untouched column & DDL column populated!
    let mut mconn = mysql_cli.get_initialized_conn().await.unwrap();
    let row2_m: Option<(String, i64, String)> = mconn
        .query_first(format!(
            "SELECT customer_name, status, CAST(amount AS CHAR) FROM `{}`.`rt_m2m_rt_orders` WHERE id = 2",
            dst_db
        ))
        .await
        .unwrap();
    let row8_m: Option<(String, Option<String>)> = mconn
        .query_first(format!(
            "SELECT customer_name, vip_tag FROM `{}`.`rt_m2m_rt_orders` WHERE id = 8",
            dst_db
        ))
        .await
        .unwrap();
    println!("[E2E D] MySQL target row#2={:?}, row#8={:?}", row2_m, row8_m);
    assert_eq!(row2_m, Some(("Bob".into(), 9, "299.99".into())));
    assert_eq!(row8_m, Some(("Henry".into(), Some("GOLD".into()))));

    // Verify Doris row#2 & row#8 via Doris SQL client
    let mut d_rows_2 = Vec::new();
    doris_cli
        .read_rows_in_batches(
            dst_db,
            "rt_orders",
            &["id".into(), "customer_name".into(), "status".into(), "amount".into()],
            Some("id = 2"),
            10,
            |b| {
                d_rows_2.extend(b);
                async { Ok(()) }
            },
        )
        .await
        .unwrap();
    let mut d_rows_8 = Vec::new();
    doris_cli
        .read_rows_in_batches(
            dst_db,
            "rt_orders",
            &["id".into(), "customer_name".into(), "vip_tag".into()],
            Some("id = 8"),
            10,
            |b| {
                d_rows_8.extend(b);
                async { Ok(()) }
            },
        )
        .await
        .unwrap();
    println!("[E2E C] Doris target row#2={:?}, row#8={:?}", d_rows_2, d_rows_8);
    assert_eq!(
        d_rows_2[0].get("customer_name").and_then(|v| v.to_display_string()).as_deref(),
        Some("Bob")
    );
    assert_eq!(
        d_rows_2[0].get("status").and_then(|v| v.to_display_string()).as_deref(),
        Some("9")
    );
    assert_eq!(
        d_rows_8[0].get("vip_tag").and_then(|v| v.to_display_string()).as_deref(),
        Some("GOLD")
    );

    // Cleanup all isolated test databases on both MySQL 8.0 and Doris 4.0
    mysql_cli
        .execute_sql(&format!("DROP DATABASE IF EXISTS `{}`", src_db))
        .await
        .unwrap();
    mysql_cli
        .execute_sql(&format!("DROP DATABASE IF EXISTS `{}`", dst_db))
        .await
        .unwrap();
    doris_cli
        .execute_sql(&format!("DROP DATABASE IF EXISTS `{}`", dst_db))
        .await
        .unwrap();
    println!("[E2E ALL 4 DIRECTIONS + LIVE DML/DDL/DYNAMIC ADD TABLE PASSED & CLEANED UP]");
}
