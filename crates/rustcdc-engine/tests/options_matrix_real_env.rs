//! Real-environment orthogonal option-matrix integration tests for `ddp-xsync`.
//!
//! Reads test credentials from repo-root `.env.local`:
//! - `DDP_TEST_*` (writable MySQL 8.0 test instance)
//! - `DORIS_TEST_*` (test Doris 4.0.5 instance)
//!
//! Strictly uses isolated temporary databases (`xsync_opt1_*` .. `xsync_opt7_*`)
//! and drops all temporary databases & local WAL files at start and finish.
//!
//! Run with:
//! `cargo test -p rustcdc-engine --test options_matrix_real_env -- --ignored --nocapture --test-threads=1`

use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::time::Duration;
use tokio::sync::{mpsc, watch};
use rustcdc_connector_doris::DorisSqlClient;
use rustcdc_connector_mysql::MysqlClient;
use rustcdc_engine::{
    run_offline_task, run_realtime_task, run_reconciliation, run_reconciliation_with_options,
    ReconcileTablePair,
};
use rustcdc_protocol::{
    CaseStrategy, CheckpointState, ConsistencySemantics, DataSourceSpec, DatabaseTableRule,
    DdlAction, DdlErrorPolicy, DdlPolicyConfig, DirtyThresholdUnit, DmlOp, DorisIncrementalMode,
    DorisSourceIncrementalConfig, EffectiveAdvancedParams, EngineType, FieldMappingItem,
    LocalCheckpointStore, NameMatchStrategy, OfflineChannelConfig, OfflineScheduleConfig,
    OfflineSourceConfig, OfflineTargetConfig, OfflineTaskConfig, PhaseResourceSpec, RateLimitUnit,
    ReadMode, RealtimeRuntimeConfig, RealtimeSourceConfig, RealtimeTargetConfig,
    RealtimeTaskConfig, ReconcileConfig, ReconcileMode, ResourceAllocMode, SelectedTableRef,
    StartupMode, StartupPosition, SystemMetadataConfig, TableReconcileOverride, TableScopeMode,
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

fn build_test_ds(env: &HashMap<String, String>, m_db: &str, d_db: &str) -> (DataSourceSpec, DataSourceSpec) {
    let mysql_ds = DataSourceSpec {
        id: 9101,
        name: "ddp_test_mysql".into(),
        engine_type: EngineType::Mysql,
        protocol: Some("mysql".into()),
        host: env["DDP_TEST_HOST"].clone(),
        port: env["DDP_TEST_PORT"].parse().unwrap(),
        http_port: None,
        database: m_db.into(),
        username: env["DDP_TEST_USER"].clone(),
        password: env["DDP_TEST_PASSWORD"].clone(),
        verify_ssl: false,
        extra_config: BTreeMap::new(),
    };
    let doris_ds = DataSourceSpec {
        id: 9102,
        name: "doris_test".into(),
        engine_type: EngineType::Doris,
        protocol: Some("mysql".into()),
        host: env["DORIS_TEST_HOST"].clone(),
        port: env["DORIS_TEST_PORT"].parse().unwrap(),
        http_port: Some(8030),
        database: d_db.into(),
        username: env["DORIS_TEST_USER"].clone(),
        password: env["DORIS_TEST_PASSWORD"].clone(),
        verify_ssl: false,
        extra_config: BTreeMap::new(),
    };
    (mysql_ds, doris_ds)
}

fn fresh_wal_dir(tag: &str) -> String {
    let p = std::env::temp_dir().join(format!("xsync_opt_matrix_wal_{}", tag));
    let _ = std::fs::remove_dir_all(&p);
    std::fs::create_dir_all(&p).unwrap();
    p.to_string_lossy().to_string()
}

async fn wait_for_doris_count(
    doris: &DorisSqlClient,
    db: &str,
    tbl: &str,
    expected: i64,
    timeout_secs: u64,
) -> i64 {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(timeout_secs);
    let mut last = -1;
    while tokio::time::Instant::now() < deadline {
        if let Ok(c) = doris.count_rows(db, tbl, None).await {
            last = c;
            if c == expected {
                return c;
            }
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
    last
}

async fn wait_for_mysql_count(
    mysql: &MysqlClient,
    db: &str,
    tbl: &str,
    expected: i64,
    timeout_secs: u64,
) -> i64 {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(timeout_secs);
    let mut last = -1;
    while tokio::time::Instant::now() < deadline {
        if let Ok(c) = mysql.count_rows(db, tbl, None).await {
            last = c;
            if c == expected {
                return c;
            }
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
    last
}

/// Combo 1: Offline MySQL -> Doris
/// Covers: auto_create_table, field_mappings (rename + subset + constant + schedule_params + ALL 6 transforms chained),
/// where_clause with ${yyyy-MM-dd}, multi-statement pre_sql/post_sql, split_pk, concurrency=2,
/// rate_limit (batch_size > rate_limit anti-livelock), table.replication_num/buckets, SampleRowDiff on renamed PK.
#[tokio::test]
#[ignore]
async fn opt1_offline_mysql_to_doris_mappings_transforms_macros_ratelimit_reconcile() {
    let _ = tracing_subscriber::fmt().with_test_writer().try_init();
    let env = load_env_local();
    let src_db = "xsync_opt1_src";
    let tgt_db = "xsync_opt1_doris";
    let (mysql_ds, doris_ds) = build_test_ds(&env, src_db, tgt_db);
    let adv = EffectiveAdvancedParams::default();
    let mc = MysqlClient::connect(&mysql_ds, &adv, "Asia/Shanghai").unwrap();
    let dc = DorisSqlClient::connect(&doris_ds, &adv).unwrap();

    let _ = mc.execute_sql(&format!("DROP DATABASE IF EXISTS `{}`", src_db)).await;
    let _ = dc.execute_sql(&format!("DROP DATABASE IF EXISTS `{}`", tgt_db)).await;
    mc.ensure_database(src_db).await.unwrap();
    dc.ensure_database(tgt_db).await.unwrap();

    mc.execute_sql(&format!(
        "CREATE TABLE `{}`.`orders_raw` ( \
            `id` BIGINT NOT NULL PRIMARY KEY, \
            `raw_name` VARCHAR(64) NOT NULL, \
            `raw_code` VARCHAR(64) NOT NULL, \
            `event_ts` VARCHAR(32) NOT NULL, \
            `note` VARCHAR(64) NULL, \
            `amount` DECIMAL(12,2) NOT NULL, \
            `biz_dt` DATE NOT NULL \
         ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4",
        src_db
    ))
    .await
    .unwrap();
    mc.execute_sql(&format!(
        "INSERT INTO `{}`.`orders_raw` VALUES \
         (1, '  alice_long_name  ', '  CODE_ONE  ', '2026-12-05 14:30:00', NULL, 100.50, '2026-12-05'), \
         (2, '  bob_smith  ', '  CODE_TWO  ', '2026-12-05 18:00:00', 'ok', 200.00, '2026-12-05'), \
         (3, '  charlie  ', '  CODE_THR  ', '2026-12-05', NULL, 300.25, '2026-12-05'), \
         (4, '  old_day  ', '  OLD_CODE  ', '2026-12-04 09:00:00', 'skip', 999.00, '2026-12-04')",
        src_db
    ))
    .await
    .unwrap();

    // Create hook log table in Doris to verify pre_sql & post_sql actually execute
    dc.execute_sql(&format!(
        "CREATE TABLE `{}`.`hook_log` (`step` VARCHAR(32) NOT NULL) \
         ENGINE=OLAP DUPLICATE KEY(`step`) DISTRIBUTED BY HASH(`step`) BUCKETS 1 \
         PROPERTIES (\"replication_num\" = \"1\")",
        tgt_db
    ))
    .await
    .unwrap();

    // Intentionally omit `table.replication_num` to prove automatic BE count detection on single-BE Doris!
    let mut tgt_adv = BTreeMap::new();
    tgt_adv.insert("table.buckets".into(), "2".into());

    let mut sched_params = BTreeMap::new();
    sched_params.insert("env_tag".into(), "PROD".into());

    let cfg = OfflineTaskConfig {
        source: OfflineSourceConfig {
            engine_type: EngineType::Mysql,
            data_source_id: mysql_ds.id,
            database: src_db.into(),
            table: "orders_raw".into(),
            split_pk: Some("id".into()),
            split_factor: None,
            where_clause: Some("biz_dt = '${yyyy-MM-dd}'".into()),
            row_filter: None,
            custom_sql: None,
            mandatory_encoding: None,
            advanced_params: BTreeMap::new(),
        },
        target: OfflineTargetConfig {
            engine_type: EngineType::Doris,
            data_source_id: doris_ds.id,
            write_target_mode: "single_table".into(),
            database: tgt_db.into(),
            table: "orders_mapped".into(),
            truncate_before_write: false,
            write_mode: WriteMode::Upsert,
            batch_size: 50, // intentionally > rate_limit (10) to prove zero livelock
            pre_sql: Some(format!(
                "INSERT INTO `{}`.`hook_log` VALUES ('pre_1'); INSERT INTO `{}`.`hook_log` VALUES ('pre_${{yyyyMMdd}}')",
                tgt_db, tgt_db
            )),
            post_sql: Some(format!(
                "INSERT INTO `{}`.`hook_log` VALUES ('post_${{env_tag}}')",
                tgt_db
            )),
            auto_create_table: true,
            empty_as_null: false,
            advanced_params: tgt_adv,
        },
        field_mappings: vec![
            FieldMappingItem {
                source_column: Some("id".into()),
                source_type: None,
                constant_expr: None,
                target_column: "order_id".into(),
                target_type: None,
                transform: None,
            },
            FieldMappingItem {
                source_column: Some("raw_name".into()),
                source_type: None,
                constant_expr: None,
                target_column: "norm_name".into(),
                target_type: None,
                transform: Some("trim|upper|truncate:5".into()),
            },
            FieldMappingItem {
                source_column: Some("raw_code".into()),
                source_type: None,
                constant_expr: None,
                target_column: "norm_code".into(),
                target_type: None,
                transform: Some("trim|lower|truncate:8".into()),
            },
            FieldMappingItem {
                source_column: Some("event_ts".into()),
                source_type: None,
                constant_expr: None,
                target_column: "dt_ymd".into(),
                target_type: None,
                transform: Some("date_format:%Y%m%d".into()),
            },
            FieldMappingItem {
                source_column: Some("note".into()),
                source_type: None,
                constant_expr: None,
                target_column: "safe_note".into(),
                target_type: None,
                transform: Some("default:N/A".into()),
            },
            FieldMappingItem {
                source_column: None,
                source_type: None,
                constant_expr: Some("'BATCH_${yyyyMMdd}_${env_tag}'".into()),
                target_column: "biz_tag".into(),
                target_type: None,
                transform: None,
            },
            FieldMappingItem {
                source_column: Some("amount".into()),
                source_type: None,
                constant_expr: None,
                target_column: "amount".into(),
                target_type: None,
                transform: None,
            },
        ],
        schedule_params: sched_params,
        channel: OfflineChannelConfig {
            dirty_threshold: 0.0,
            dirty_threshold_unit: DirtyThresholdUnit::Rows,
            concurrency: 2,
            rate_limit: 10, // batch_size(50) > rate_limit(10)
            rate_limit_unit: RateLimitUnit::RowsPerSec,
            ..Default::default()
        },
        reconcile: ReconcileConfig {
            enabled: true,
            mode: ReconcileMode::SampleRowDiff,
            ..Default::default()
        },
        schedule: OfflineScheduleConfig::default(),
    };

    let (_st, sr) = watch::channel(false);
    let summary = run_offline_task(1001, 10001, 1, "20261205", &mysql_ds, &doris_ds, &cfg, None, sr)
        .await
        .expect("opt1 offline sync must succeed");

    println!("[OPT1] summary={:?}", summary);
    assert_eq!(summary.rows_read, 3, "where_clause must filter out 2026-12-04 row");
    assert_eq!(summary.rows_written, 3);
    assert_eq!(summary.dirty_rows, 0);

    // Verify exact transformed cell values in Doris
    let row1 = dc
        .query_scalar_string(&format!(
            "SELECT CONCAT_WS('|', norm_name, norm_code, dt_ymd, safe_note, biz_tag) \
             FROM `{}`.`orders_mapped` WHERE order_id = 1",
            tgt_db
        ))
        .await
        .unwrap();
    println!("[OPT1] row1={:?}", row1);
    assert_eq!(
        row1.as_deref(),
        Some("ALICE|code_one|20261205|N/A|BATCH_20261205_PROD")
    );

    // Verify pre_sql & post_sql multi-statement & macro rendering
    let hooks = dc
        .query_string_column(&format!("SELECT step FROM `{}`.`hook_log` ORDER BY step", tgt_db))
        .await
        .unwrap();
    println!("[OPT1] hook_log={:?}", hooks);
    assert_eq!(hooks, vec!["post_PROD", "pre_1", "pre_20261205"]);

    // Verify SampleRowDiff works even when PK was renamed (id -> order_id)
    let rec = run_reconciliation(
        1001,
        Some(10001),
        "manual",
        ReconcileMode::SampleRowDiff,
        &mysql_ds,
        &doris_ds,
        &[ReconcileTablePair {
            source_db: src_db.into(),
            source_table: "orders_raw".into(),
            target_db: tgt_db.into(),
            target_table: "orders_mapped".into(),
            where_clause: Some("biz_dt = '2026-12-05'".into()),
            target_where_clause: None,
            primary_keys: vec!["order_id".into()],
            mode_override: None,
            excluded_columns: vec![],
            field_mappings: vec![],
            unisolated_fanin: false,
        }],
        &adv,
    )
    .await
    .unwrap();
    println!("[OPT1] reconcile={:?}", rec);
    assert_eq!(rec.status, "matched");
    assert_eq!(rec.details[0].source_count, 3);
    assert_eq!(rec.details[0].target_count, 3);

    // Cleanup
    let _ = mc.execute_sql(&format!("DROP DATABASE IF EXISTS `{}`", src_db)).await;
    let _ = dc.execute_sql(&format!("DROP DATABASE IF EXISTS `{}`", tgt_db)).await;
}

/// Combo 2: Offline MySQL -> MySQL
/// Covers: WriteMode::Append / Upsert / Replace, truncate_before_write false vs true,
/// dirty_threshold tolerance (isolate 1 dup PK row & succeed) vs dirty_threshold=0 (fail-fast),
/// MySQL session/queryTimeout/sql_mode advanced params.
#[tokio::test]
#[ignore]
async fn opt2_offline_mysql_to_mysql_write_modes_dirty_threshold_and_session_params() {
    let _ = tracing_subscriber::fmt().with_test_writer().try_init();
    let env = load_env_local();
    let src_db = "xsync_opt2_src";
    let tgt_db = "xsync_opt2_tgt";
    let (mysql_ds, _) = build_test_ds(&env, src_db, "unused");
    let adv = EffectiveAdvancedParams::default();
    let mc = MysqlClient::connect(&mysql_ds, &adv, "Asia/Shanghai").unwrap();

    let _ = mc.execute_sql(&format!("DROP DATABASE IF EXISTS `{}`", src_db)).await;
    let _ = mc.execute_sql(&format!("DROP DATABASE IF EXISTS `{}`", tgt_db)).await;
    mc.ensure_database(src_db).await.unwrap();
    mc.ensure_database(tgt_db).await.unwrap();

    mc.execute_sql(&format!(
        "CREATE TABLE `{}`.`items` (`id` INT NOT NULL PRIMARY KEY, `title` VARCHAR(64) NOT NULL, `val` INT NOT NULL)",
        src_db
    ))
    .await
    .unwrap();
    mc.execute_sql(&format!(
        "INSERT INTO `{}`.`items` VALUES (1,'A',10),(2,'B',20),(3,'C',30),(4,'D',40)",
        src_db
    ))
    .await
    .unwrap();
    mc.execute_sql(&format!(
        "CREATE TABLE `{}`.`items` (`id` INT NOT NULL PRIMARY KEY, `title` VARCHAR(64) NOT NULL, `val` INT NOT NULL)",
        tgt_db
    ))
    .await
    .unwrap();
    mc.execute_sql(&format!(
        "INSERT INTO `{}`.`items` VALUES (2,'OLD_B',999)",
        tgt_db
    ))
    .await
    .unwrap();

    let mut src_adv = BTreeMap::new();
    src_adv.insert("queryTimeout".into(), "30".into());
    src_adv.insert("session".into(), "SET SESSION wait_timeout = 120".into());
    let mut tgt_adv = BTreeMap::new();
    tgt_adv.insert("sql_mode".into(), "STRICT_TRANS_TABLES".into());

    // 2a: Append + truncate=false + dirty_threshold=2 Rows -> isolates dup id=2, writes 1,3,4
    let mut cfg = OfflineTaskConfig {
        source: OfflineSourceConfig {
            engine_type: EngineType::Mysql,
            data_source_id: mysql_ds.id,
            database: src_db.into(),
            table: "items".into(),
            split_pk: Some("id".into()),
            split_factor: None,
            where_clause: None,
            row_filter: None,
            custom_sql: None,
            mandatory_encoding: None,
            advanced_params: src_adv,
        },
        target: OfflineTargetConfig {
            engine_type: EngineType::Mysql,
            data_source_id: mysql_ds.id,
            write_target_mode: "single_table".into(),
            database: tgt_db.into(),
            table: "items".into(),
            truncate_before_write: false,
            write_mode: WriteMode::Append,
            batch_size: 4,
            pre_sql: None,
            post_sql: None,
            auto_create_table: false,
            empty_as_null: false,
            advanced_params: tgt_adv,
        },
        field_mappings: vec![],
        schedule_params: BTreeMap::new(),
        channel: OfflineChannelConfig {
            dirty_threshold: 2.0,
            dirty_threshold_unit: DirtyThresholdUnit::Rows,
            concurrency: 1,
            rate_limit: -1,
            rate_limit_unit: RateLimitUnit::RowsPerSec,
            ..Default::default()
        },
        reconcile: ReconcileConfig::default(),
        schedule: OfflineScheduleConfig::default(),
    };

    let (_s1, r1) = watch::channel(false);
    let sum_2a = run_offline_task(1002, 10021, 1, "20261205", &mysql_ds, &mysql_ds, &cfg, None, r1)
        .await
        .expect("2a: Append with dirty_threshold=2 must isolate 1 dup row and succeed");
    println!("[OPT2a] Append dirty isolation: {:?}", sum_2a);
    assert_eq!(sum_2a.dirty_rows, 1);
    assert_eq!(sum_2a.rows_written, 3);
    let row2_title = mc
        .query_scalar_string(&format!("SELECT title FROM `{}`.`items` WHERE id = 2", tgt_db))
        .await
        .unwrap();
    assert_eq!(row2_title.as_deref(), Some("OLD_B"), "Append must not overwrite existing row 2");

    // 2b: Append + dirty_threshold=0 -> MUST fail fast on duplicate PK
    cfg.channel.dirty_threshold = 0.0;
    let (_s2, r2) = watch::channel(false);
    let res_2b = run_offline_task(1002, 10022, 2, "20261205", &mysql_ds, &mysql_ds, &cfg, None, r2).await;
    assert!(res_2b.is_err(), "2b: dirty_threshold=0 must fail on duplicate PK");

    // 2c: Upsert + truncate=false -> updates row 2 to ('B', 20)
    cfg.target.write_mode = WriteMode::Upsert;
    let (_s3, r3) = watch::channel(false);
    let sum_2c = run_offline_task(1002, 10023, 3, "20261205", &mysql_ds, &mysql_ds, &cfg, None, r3)
        .await
        .expect("2c: Upsert must succeed");
    assert_eq!(sum_2c.dirty_rows, 0);
    let row2_after = mc
        .query_scalar_string(&format!("SELECT CONCAT(title, ':', val) FROM `{}`.`items` WHERE id = 2", tgt_db))
        .await
        .unwrap();
    assert_eq!(row2_after.as_deref(), Some("B:20"));

    // 2d: Replace + truncate=true -> wipes extra row 99 and reloads 4 rows
    mc.execute_sql(&format!("INSERT INTO `{}`.`items` VALUES (99,'EXTRA',99)", tgt_db))
        .await
        .unwrap();
    cfg.target.write_mode = WriteMode::Replace;
    cfg.target.truncate_before_write = true;
    let (_s4, r4) = watch::channel(false);
    let sum_2d = run_offline_task(1002, 10024, 4, "20261205", &mysql_ds, &mysql_ds, &cfg, None, r4)
        .await
        .expect("2d: Replace + truncate must succeed");
    assert_eq!(sum_2d.rows_written, 4);
    assert_eq!(mc.count_rows(tgt_db, "items", None).await.unwrap(), 4);

    let _ = mc.execute_sql(&format!("DROP DATABASE IF EXISTS `{}`", src_db)).await;
    let _ = mc.execute_sql(&format!("DROP DATABASE IF EXISTS `{}`", tgt_db)).await;
}

/// Combo 3: Offline Doris -> Doris & Doris -> MySQL + Real Reconcile (Checksum content tamper + SampleRowDiff PK diff)
#[tokio::test]
#[ignore]
async fn opt3_offline_doris_to_mysql_and_doris_to_doris_plus_real_reconcile_diff_detection() {
    let _ = tracing_subscriber::fmt().with_test_writer().try_init();
    let env = load_env_local();
    let m_db = "xsync_opt3_m_tgt";
    let d_db = "xsync_opt3_doris";
    let (mysql_ds, doris_ds) = build_test_ds(&env, m_db, d_db);
    let adv = EffectiveAdvancedParams::default();
    let mc = MysqlClient::connect(&mysql_ds, &adv, "Asia/Shanghai").unwrap();
    let dc = DorisSqlClient::connect(&doris_ds, &adv).unwrap();

    let _ = mc.execute_sql(&format!("DROP DATABASE IF EXISTS `{}`", m_db)).await;
    let _ = dc.execute_sql(&format!("DROP DATABASE IF EXISTS `{}`", d_db)).await;
    mc.ensure_database(m_db).await.unwrap();
    dc.ensure_database(d_db).await.unwrap();

    dc.execute_sql(&format!(
        "CREATE TABLE `{}`.`d_src` ( \
            `id` BIGINT NOT NULL, \
            `name` VARCHAR(64) NULL, \
            `amount` DECIMALV3(18, 2) NULL, \
            `biz_dt` DATE NULL \
         ) ENGINE=OLAP UNIQUE KEY(`id`) DISTRIBUTED BY HASH(`id`) BUCKETS 2 \
         PROPERTIES (\"replication_num\" = \"1\", \"enable_unique_key_merge_on_write\" = \"true\")",
        d_db
    ))
    .await
    .unwrap();
    dc.execute_sql(&format!(
        "INSERT INTO `{}`.`d_src` VALUES \
         (1, 'Alpha', 10.50, '2026-12-05'), \
         (2, 'Beta', 20.00, '2026-12-05'), \
         (3, 'Gamma', 30.75, '2026-12-05'), \
         (4, 'Delta', 40.00, '2026-12-05')",
        d_db
    ))
    .await
    .unwrap();

    // 3a: Doris -> Doris offline with MbPerSec rate_limit
    // Intentionally omit `table.replication_num` to prove automatic BE count detection on single-BE Doris!
    let mut tgt_adv = BTreeMap::new();
    tgt_adv.insert("table.buckets".into(), "2".into());
    let d2d_cfg = OfflineTaskConfig {
        source: OfflineSourceConfig {
            engine_type: EngineType::Doris,
            data_source_id: doris_ds.id,
            database: d_db.into(),
            table: "d_src".into(),
            split_pk: Some("id".into()),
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
            database: d_db.into(),
            table: "d_tgt".into(),
            truncate_before_write: true,
            write_mode: WriteMode::Upsert,
            batch_size: 100,
            pre_sql: None,
            post_sql: None,
            auto_create_table: true,
            empty_as_null: false,
            advanced_params: tgt_adv,
        },
        field_mappings: vec![],
        schedule_params: BTreeMap::new(),
        channel: OfflineChannelConfig {
            dirty_threshold: 0.0,
            dirty_threshold_unit: DirtyThresholdUnit::Rows,
            concurrency: 2,
            rate_limit: 5,
            rate_limit_unit: RateLimitUnit::MbPerSec,
            ..Default::default()
        },
        reconcile: ReconcileConfig::default(),
        schedule: OfflineScheduleConfig::default(),
    };
    let (_s1, r1) = watch::channel(false);
    let sum_d2d = run_offline_task(1003, 10031, 1, "20261205", &doris_ds, &doris_ds, &d2d_cfg, None, r1)
        .await
        .expect("3a: Doris -> Doris offline must succeed");
    assert_eq!(sum_d2d.rows_written, 4);
    assert_eq!(dc.count_rows(d_db, "d_tgt", None).await.unwrap(), 4);

    // 3b: Doris -> MySQL offline
    let mut d2m_cfg = d2d_cfg.clone();
    d2m_cfg.target.engine_type = EngineType::Mysql;
    d2m_cfg.target.data_source_id = mysql_ds.id;
    d2m_cfg.target.database = m_db.into();
    d2m_cfg.target.table = "m_tgt".into();
    d2m_cfg.target.advanced_params.clear();
    let (_s2, r2) = watch::channel(false);
    let sum_d2m = run_offline_task(1003, 10032, 2, "20261205", &doris_ds, &mysql_ds, &d2m_cfg, None, r2)
        .await
        .expect("3b: Doris -> MySQL offline must succeed");
    assert_eq!(sum_d2m.rows_written, 4);

    let pair = ReconcileTablePair {
        source_db: d_db.into(),
        source_table: "d_src".into(),
        target_db: m_db.into(),
        target_table: "m_tgt".into(),
        where_clause: None,
        target_where_clause: None,
        primary_keys: vec!["id".into()],
        mode_override: None,
        excluded_columns: vec![],
        field_mappings: vec![],
        unisolated_fanin: false,
    };

    // 3c: Both Checksum and SampleRowDiff must match before tampering
    let rec_cs_ok = run_reconciliation_with_options(
        Some(77), 1003, Some(10032), "manual", ReconcileMode::Checksum, 2, &doris_ds, &mysql_ds, std::slice::from_ref(&pair), &adv,
    )
    .await
    .unwrap();
    println!("[OPT3c] Checksum clean: {:?}", rec_cs_ok);
    assert_eq!(rec_cs_ok.reconcile_job_id, Some(77));
    assert_eq!(rec_cs_ok.status, "matched");
    assert!(rec_cs_ok.details[0].checksum_source.is_some());
    assert_eq!(rec_cs_ok.details[0].checksum_source, rec_cs_ok.details[0].checksum_target);

    let rec_sd_ok = run_reconciliation(
        1003, Some(10032), "manual", ReconcileMode::SampleRowDiff, &doris_ds, &mysql_ds, std::slice::from_ref(&pair), &adv,
    )
    .await
    .unwrap();
    assert_eq!(rec_sd_ok.status, "matched");
    assert!(rec_sd_ok.details[0].sample_diff_keys.is_empty());

    // 3d: Tamper non-PK column value on target (same row count=4, same PKs!) -> Checksum MUST detect diff!
    mc.execute_sql(&format!("UPDATE `{}`.`m_tgt` SET amount = 9999.99 WHERE id = 2", m_db))
        .await
        .unwrap();
    let rec_cs_bad = run_reconciliation(
        1003, Some(10032), "manual", ReconcileMode::Checksum, &doris_ds, &mysql_ds, std::slice::from_ref(&pair), &adv,
    )
    .await
    .unwrap();
    println!("[OPT3d] Checksum tampered: {:?}", rec_cs_bad);
    assert_eq!(rec_cs_bad.status, "diff_found", "Checksum must catch non-PK content tampering!");
    assert_eq!(rec_cs_bad.details[0].diff_count, 0);
    assert_ne!(rec_cs_bad.details[0].checksum_source, rec_cs_bad.details[0].checksum_target);

    // 3e: Delete id=3 & insert id=99 on target -> SampleRowDiff MUST pinpoint both PKs!
    mc.execute_sql(&format!("DELETE FROM `{}`.`m_tgt` WHERE id = 3", m_db))
        .await
        .unwrap();
    mc.execute_sql(&format!("INSERT INTO `{}`.`m_tgt` VALUES (99, 'Ghost', 1.00, '2026-12-05')", m_db))
        .await
        .unwrap();
    let rec_sd_bad = run_reconciliation(
        1003, Some(10032), "manual", ReconcileMode::SampleRowDiff, &doris_ds, &mysql_ds, &[pair], &adv,
    )
    .await
    .unwrap();
    println!("[OPT3e] SampleRowDiff tampered: {:?}", rec_sd_bad);
    assert_eq!(rec_sd_bad.status, "diff_found");
    assert!(rec_sd_bad.details[0].sample_diff_keys.contains(&"src_only:3".to_string()));
    assert!(rec_sd_bad.details[0].sample_diff_keys.contains(&"tgt_only:99".to_string()));

    let _ = mc.execute_sql(&format!("DROP DATABASE IF EXISTS `{}`", m_db)).await;
    let _ = dc.execute_sql(&format!("DROP DATABASE IF EXISTS `{}`", d_db)).await;
}

/// Combo 4: Realtime MySQL -> Doris
/// Covers: SelectedDatabases + table_regex + exclude_table_regex, CaseStrategy::Lower,
/// ALL 5 system_metadata columns, timezone="UTC", filtered_ops=[Delete],
/// ConsistencySemantics::ExactlyOnce (Doris 2PC!), server-id range ("5400-5410"),
/// heartbeat.interval.ms, sink.buffer-flush.max-bytes, upsert-materialize=FORCE,
/// incremental_resource.parallelism=2, reconcile.table_overrides skipping 1 table.
#[tokio::test]
#[ignore]
async fn opt4_realtime_mysql_to_doris_2pc_case_sysmeta_tz_filter_ops_reconcile_overrides() {
    let _ = tracing_subscriber::fmt().with_test_writer().try_init();
    let env = load_env_local();
    let src_db = "xsync_opt4_src";
    let tgt_db = "xsync_opt4_doris";
    let (mysql_ds, doris_ds) = build_test_ds(&env, src_db, tgt_db);
    let adv = EffectiveAdvancedParams::default();
    let mc = MysqlClient::connect(&mysql_ds, &adv, "Asia/Shanghai").unwrap();
    let dc = DorisSqlClient::connect(&doris_ds, &adv).unwrap();

    let _ = mc.execute_sql(&format!("DROP DATABASE IF EXISTS `{}`", src_db)).await;
    let _ = dc.execute_sql(&format!("DROP DATABASE IF EXISTS `{}`", tgt_db)).await;
    mc.ensure_database(src_db).await.unwrap();
    dc.ensure_database(tgt_db).await.unwrap();

    mc.execute_sql(&format!(
        "CREATE TABLE `{}`.`T_Alpha` (`Id` BIGINT NOT NULL PRIMARY KEY, `CustomerName` VARCHAR(64) NOT NULL, `Amt` DECIMAL(10,2) NOT NULL)",
        src_db
    )).await.unwrap();
    mc.execute_sql(&format!(
        "INSERT INTO `{}`.`T_Alpha` VALUES (1, 'Alice', 10.00), (2, 'Bob', 20.00)",
        src_db
    )).await.unwrap();

    mc.execute_sql(&format!(
        "CREATE TABLE `{}`.`T_Beta` (`Id` BIGINT NOT NULL PRIMARY KEY, `Tag` VARCHAR(64) NOT NULL)",
        src_db
    )).await.unwrap();
    mc.execute_sql(&format!(
        "INSERT INTO `{}`.`T_Beta` VALUES (1, 'B1'), (2, 'B2')",
        src_db
    )).await.unwrap();

    // Table that MUST be excluded by exclude_table_regex
    mc.execute_sql(&format!(
        "CREATE TABLE `{}`.`T_Ignored` (`Id` BIGINT NOT NULL PRIMARY KEY)",
        src_db
    )).await.unwrap();
    mc.execute_sql(&format!("INSERT INTO `{}`.`T_Ignored` VALUES (1)", src_db))
        .await
        .unwrap();

    let mut src_adv = BTreeMap::new();
    src_adv.insert("server-id".into(), "5400-5410".into());
    src_adv.insert("heartbeat.interval.ms".into(), "5000".into());

    // Intentionally omit `table.replication_num` to prove automatic BE count detection on single-BE Doris!
    let mut tgt_adv = BTreeMap::new();
    tgt_adv.insert("table.buckets".into(), "2".into());
    tgt_adv.insert("sink.buffer-flush.max-bytes".into(), "4096".into());
    tgt_adv.insert("sink.buffer-flush.interval".into(), "500ms".into());

    let mut rt_adv = BTreeMap::new();
    rt_adv.insert("table.exec.sink.upsert-materialize".into(), "FORCE".into());
    rt_adv.insert("table.exec.sink.not-null-enforcer".into(), "DEFAULT".into());

    let cfg = RealtimeTaskConfig {
        task_type: TaskType::WholeDb,
        source: RealtimeSourceConfig {
            engine_type: EngineType::Mysql,
            data_source_id: mysql_ds.id,
            extra_data_source_ids: vec![],
            scope_mode: TableScopeMode::SelectedDatabases,
            database_rules: vec![DatabaseTableRule {
                data_source_id: None,
                database: src_db.into(),
                table_regex: "^T_.*".into(),
                exclude_table_regex: Some("^T_Ignored$".into()),
            }],
            selected_tables: vec![],
            read_mode: ReadMode::FullAndIncremental,
            startup_position: StartupPosition::default(),
            consistency: ConsistencySemantics::ExactlyOnce, // Doris 2PC!
            filtered_ops: vec![DmlOp::Delete],              // Ignore DELETE!
            timezone: "UTC".into(),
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
            custom_db_name: Some(tgt_db.into()),
            table_match_strategy: NameMatchStrategy::SameAsSource,
            custom_table_template: None,
            case_strategy: CaseStrategy::Lower,
            system_metadata: SystemMetadataConfig {
                enabled: true,
                include_processing_time: true,
                processing_time_column: "_rustcdc_ingest_time".into(),
                include_op_type: true,
                include_event_time: true,
                include_source_db: true,
                include_source_table: true,
                include_source_ds_id: false,
            },
            table_overrides: vec![],
            field_mappings: vec![],
            advanced_params: tgt_adv,
        },
        runtime: RealtimeRuntimeConfig {
            resource_alloc_mode: ResourceAllocMode::ByPhase,
            snapshot_resource: PhaseResourceSpec { manager_spec: 1.0, worker_spec: 1.5, parallelism: 2 },
            incremental_resource: PhaseResourceSpec { manager_spec: 1.0, worker_spec: 1.5, parallelism: 2 },
            ddl_policy: DdlPolicyConfig::default(),
            checkpoint_interval_secs: 2,
            write_error_policy: WriteErrorPolicy::Restart,
            max_restart_attempts: 0,
            lag_alert_threshold_secs: 600,
            advanced_params: rt_adv,
            ..Default::default()
        },
        reconcile: ReconcileConfig {
            enabled: true,
            mode: ReconcileMode::Checksum,
            schedule_cron: None,
            lag_tolerance_secs: 60,
            max_concurrency: 2,
            table_overrides: vec![TableReconcileOverride {
                source_db: src_db.into(),
                source_table: "T_Beta".into(),
                enabled: false,
                sync_primary_keys: vec![],
                mode: None,
            }],
            ..Default::default()
        },
    };

    let wal_dir = fresh_wal_dir("opt4");
    let (_dyn_tx, dyn_rx) = mpsc::channel(8);
    let (stop_tx, stop_rx) = watch::channel(false);

    let m_ds = mysql_ds.clone();
    let d_ds = doris_ds.clone();
    let wal_c = wal_dir.clone();
    let worker = tokio::spawn(async move {
        run_realtime_task(1004, 10041, 1, &wal_c, &m_ds, &d_ds, &cfg, None, None, dyn_rx, stop_rx).await
    });

    // Wait for initial snapshot on both lowercase tables
    assert_eq!(wait_for_doris_count(&dc, tgt_db, "t_alpha", 2, 20).await, 2);
    assert_eq!(wait_for_doris_count(&dc, tgt_db, "t_beta", 2, 20).await, 2);
    assert!(
        !dc.table_exists(tgt_db, "t_ignored").await.unwrap(),
        "exclude_table_regex must exclude T_Ignored"
    );

    // Give binlog stream 1s to connect then issue live INSERT / UPDATE / DELETE
    tokio::time::sleep(Duration::from_secs(1)).await;
    mc.execute_sql(&format!("INSERT INTO `{}`.`T_Alpha` VALUES (3, 'Charlie', 33.30)", src_db)).await.unwrap();
    mc.execute_sql(&format!("UPDATE `{}`.`T_Alpha` SET CustomerName = 'Alice_Upd' WHERE Id = 1", src_db)).await.unwrap();
    mc.execute_sql(&format!("DELETE FROM `{}`.`T_Alpha` WHERE Id = 2", src_db)).await.unwrap();
    mc.execute_sql(&format!("INSERT INTO `{}`.`T_Beta` VALUES (3, 'LiveBeta')", src_db)).await.unwrap();

    assert_eq!(wait_for_doris_count(&dc, tgt_db, "t_alpha", 3, 20).await, 3);
    assert_eq!(wait_for_doris_count(&dc, tgt_db, "t_beta", 3, 20).await, 3);

    // Verify Delete was filtered (id=2 still exists), Update applied, and ALL 5 metadata columns populated!
    let r2_still = dc
        .query_scalar_string(&format!("SELECT customername FROM `{}`.`t_alpha` WHERE id = 2", tgt_db))
        .await
        .unwrap();
    assert_eq!(r2_still.as_deref(), Some("Bob"), "filtered_ops=[Delete] must keep deleted row id=2");

    let r1_upd = dc
        .query_scalar_string(&format!("SELECT CONCAT_WS('|', customername, `__op_type__`) FROM `{}`.`t_alpha` WHERE id = 1", tgt_db))
        .await
        .unwrap();
    println!("[OPT4] r1_upd={:?}", r1_upd);
    assert_eq!(r1_upd.as_deref(), Some("Alice_Upd|U"));

    let r3_meta = dc
        .query_scalar_string(&format!(
            "SELECT CONCAT_WS('|', `__op_type__`, `__src_db__`, `__src_table__`, CAST(`__event_time__` AS CHAR), CAST(`_rustcdc_ingest_time` AS CHAR)) \
             FROM `{}`.`t_alpha` WHERE id = 3",
            tgt_db
        ))
        .await
        .unwrap()
        .expect("row 3 must exist");
    println!("[OPT4] r3_meta={}", r3_meta);
    let parts: Vec<&str> = r3_meta.split('|').collect();
    assert_eq!(parts[0], "I");
    assert_eq!(parts[1], src_db);
    assert_eq!(parts[2], "T_Alpha");
    // Verify UTC timezone (_rustcdc_ingest_time within 5 min of Utc::now())
    let proc_ts_str = parts[4].split('.').next().unwrap();
    let proc_dt = chrono::NaiveDateTime::parse_from_str(proc_ts_str, "%Y-%m-%d %H:%M:%S")
        .expect("valid datetime");
    let diff_secs = (chrono::Utc::now().naive_utc() - proc_dt).num_seconds().abs();
    assert!(diff_secs < 300, "timezone=UTC processing_time must be near UTC now, diff_secs={}", diff_secs);

    let _ = stop_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(10), worker).await;

    let _ = std::fs::remove_dir_all(&wal_dir);
    let _ = mc.execute_sql(&format!("DROP DATABASE IF EXISTS `{}`", src_db)).await;
    let _ = dc.execute_sql(&format!("DROP DATABASE IF EXISTS `{}`", tgt_db)).await;
}

/// Combo 5: Realtime MySQL -> MySQL
/// Covers: WriteMode::Append (skips DELETE), MySQL target system_metadata auto-DDL (all 5 cols!),
/// DDL policies: add_column=AutoApply, drop_column=Ignore, truncate_table=ErrorStop, error_policy=AllError.
#[tokio::test]
#[ignore]
async fn opt5_realtime_mysql_to_mysql_append_sysmeta_and_ddl_policies() {
    let _ = tracing_subscriber::fmt().with_test_writer().try_init();
    let env = load_env_local();
    let src_db = "xsync_opt5_src";
    let tgt_db = "xsync_opt5_tgt";
    let (mysql_ds, _) = build_test_ds(&env, src_db, "unused");
    let adv = EffectiveAdvancedParams::default();
    let mc = MysqlClient::connect(&mysql_ds, &adv, "Asia/Shanghai").unwrap();

    let _ = mc.execute_sql(&format!("DROP DATABASE IF EXISTS `{}`", src_db)).await;
    let _ = mc.execute_sql(&format!("DROP DATABASE IF EXISTS `{}`", tgt_db)).await;
    mc.ensure_database(src_db).await.unwrap();
    mc.ensure_database(tgt_db).await.unwrap();

    mc.execute_sql(&format!(
        "CREATE TABLE `{}`.`m_events` ( \
            `id` BIGINT NOT NULL PRIMARY KEY, \
            `name` VARCHAR(64) NOT NULL, \
            `legacy_col` VARCHAR(32) NULL \
         ) ENGINE=InnoDB",
        src_db
    ))
    .await
    .unwrap();
    mc.execute_sql(&format!(
        "INSERT INTO `{}`.`m_events` VALUES (1, 'A', 'L1'), (2, 'B', 'L2')",
        src_db
    ))
    .await
    .unwrap();

    let mut tgt_adv = BTreeMap::new();
    tgt_adv.insert("sink.buffer-flush.interval".into(), "400ms".into());

    let cfg = RealtimeTaskConfig {
        task_type: TaskType::WholeDb,
        source: RealtimeSourceConfig {
            engine_type: EngineType::Mysql,
            data_source_id: mysql_ds.id,
            extra_data_source_ids: vec![],
            scope_mode: TableScopeMode::SelectedTables,
            database_rules: vec![],
            selected_tables: vec![SelectedTableRef {
                data_source_id: None,
                database: src_db.into(),
                table: "m_events".into(),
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
            engine_type: EngineType::Mysql,
            data_source_id: mysql_ds.id,
            write_mode: WriteMode::Append,
            db_match_strategy: NameMatchStrategy::Custom,
            custom_db_name: Some(tgt_db.into()),
            table_match_strategy: NameMatchStrategy::SameAsSource,
            custom_table_template: None,
            case_strategy: CaseStrategy::KeepSource,
            system_metadata: SystemMetadataConfig {
                enabled: true,
                include_processing_time: true,
                processing_time_column: "_rustcdc_ingest_time".into(),
                include_op_type: true,
                include_event_time: true,
                include_source_db: true,
                include_source_table: true,
                include_source_ds_id: false,
            },
            table_overrides: vec![],
            field_mappings: vec![],
            advanced_params: tgt_adv,
        },
        runtime: RealtimeRuntimeConfig {
            resource_alloc_mode: ResourceAllocMode::Fixed,
            snapshot_resource: PhaseResourceSpec { manager_spec: 1.0, worker_spec: 1.0, parallelism: 1 },
            incremental_resource: PhaseResourceSpec { manager_spec: 1.0, worker_spec: 1.0, parallelism: 1 },
            ddl_policy: DdlPolicyConfig {
                create_table: DdlAction::AutoApply,
                drop_table: DdlAction::Ignore,
                rename_table: DdlAction::Ignore,
                truncate_table: DdlAction::ErrorStop,
                add_column: DdlAction::AutoApply,
                drop_column: DdlAction::Ignore,
                rename_column: DdlAction::Ignore,
                modify_column_type: DdlAction::AutoApply,
                sync_default_value: DdlAction::Ignore,
                error_policy: DdlErrorPolicy::AllError,
            },
            checkpoint_interval_secs: 2,
            write_error_policy: WriteErrorPolicy::Restart,
            max_restart_attempts: 0,
            lag_alert_threshold_secs: 600,
            advanced_params: BTreeMap::new(),
            ..Default::default()
        },
        reconcile: ReconcileConfig::default(),
    };

    let wal_dir = fresh_wal_dir("opt5");
    let (_dyn_tx, dyn_rx) = mpsc::channel(8);
    let (stop_tx, stop_rx) = watch::channel(false);
    let m_ds1 = mysql_ds.clone();
    let m_ds2 = mysql_ds.clone();
    let wal_c = wal_dir.clone();
    let worker = tokio::spawn(async move {
        run_realtime_task(1005, 10051, 1, &wal_c, &m_ds1, &m_ds2, &cfg, None, None, dyn_rx, stop_rx).await
    });

    assert_eq!(wait_for_mysql_count(&mc, tgt_db, "m_events", 2, 20).await, 2);

    // Verify MySQL auto-DDL created ALL 5 metadata columns!
    let tgt_schema = mc.introspect_table_schema(tgt_db, "m_events").await.unwrap();
    let tgt_cols: Vec<String> = tgt_schema.columns.iter().map(|c| c.name.clone()).collect();
    println!("[OPT5] target cols after auto-DDL: {:?}", tgt_cols);
    for req_col in ["_rustcdc_ingest_time", "__op_type__", "__event_time__", "__src_db__", "__src_table__"] {
        assert!(tgt_cols.iter().any(|c| c == req_col), "missing metadata col {}", req_col);
    }

    tokio::time::sleep(Duration::from_secs(1)).await;

    // 1) DELETE row 1 -> Append mode MUST keep row 1 in target!
    mc.execute_sql(&format!("DELETE FROM `{}`.`m_events` WHERE id = 1", src_db)).await.unwrap();
    // 2) ADD COLUMN extra_col -> AutoApply -> then INSERT row 3 with extra_col='EX3'
    mc.execute_sql(&format!("ALTER TABLE `{}`.`m_events` ADD COLUMN `extra_col` VARCHAR(32) NULL", src_db)).await.unwrap();
    mc.execute_sql(&format!(
        "INSERT INTO `{}`.`m_events` (id, name, legacy_col, extra_col) VALUES (3, 'C', 'L3', 'EX3')",
        src_db
    )).await.unwrap();
    // 3) DROP COLUMN legacy_col -> Ignore -> target MUST keep legacy_col!
    mc.execute_sql(&format!("ALTER TABLE `{}`.`m_events` DROP COLUMN `legacy_col`", src_db)).await.unwrap();

    assert_eq!(wait_for_mysql_count(&mc, tgt_db, "m_events", 3, 20).await, 3);
    // Give 1.5s for DROP COLUMN binlog event to pass through
    tokio::time::sleep(Duration::from_millis(1500)).await;

    let row1_still = mc
        .query_scalar_string(&format!("SELECT name FROM `{}`.`m_events` WHERE id = 1", tgt_db))
        .await
        .unwrap();
    assert_eq!(row1_still.as_deref(), Some("A"), "WriteMode::Append must not delete row 1");

    let row3_extra = mc
        .query_scalar_string(&format!("SELECT extra_col FROM `{}`.`m_events` WHERE id = 3", tgt_db))
        .await
        .unwrap();
    assert_eq!(row3_extra.as_deref(), Some("EX3"), "add_column=AutoApply must apply & sync extra_col");

    let schema_after_drop = mc.introspect_table_schema(tgt_db, "m_events").await.unwrap();
    assert!(
        schema_after_drop.columns.iter().any(|c| c.name == "legacy_col"),
        "drop_column=Ignore must preserve legacy_col on target"
    );

    // 4) TRUNCATE TABLE -> ErrorStop MUST halt the worker with Err!
    mc.execute_sql(&format!("TRUNCATE TABLE `{}`.`m_events`", src_db)).await.unwrap();
    let res = tokio::time::timeout(Duration::from_secs(15), worker)
        .await
        .expect("worker must exit on truncate_table=ErrorStop")
        .expect("join ok");
    println!("[OPT5] worker result after TRUNCATE: {:?}", res);
    assert!(res.is_err(), "truncate_table=ErrorStop must stop worker with an error");
    drop(stop_tx);

    let _ = std::fs::remove_dir_all(&wal_dir);
    let _ = mc.execute_sql(&format!("DROP DATABASE IF EXISTS `{}`", src_db)).await;
    let _ = mc.execute_sql(&format!("DROP DATABASE IF EXISTS `{}`", tgt_db)).await;
}

/// Combo 6: Realtime MySQL -> Doris IncrementalOnly + StartupMode::Gtid + Reset Checkpoint Sentinel
#[tokio::test]
#[ignore]
async fn opt6_realtime_mysql_to_doris_incremental_only_gtid_and_reset_checkpoint() {
    let _ = tracing_subscriber::fmt().with_test_writer().try_init();
    let env = load_env_local();
    let src_db = "xsync_opt6_src";
    let tgt_db = "xsync_opt6_doris";
    let (mysql_ds, doris_ds) = build_test_ds(&env, src_db, tgt_db);
    let adv = EffectiveAdvancedParams::default();
    let mc = MysqlClient::connect(&mysql_ds, &adv, "Asia/Shanghai").unwrap();
    let dc = DorisSqlClient::connect(&doris_ds, &adv).unwrap();

    let _ = mc.execute_sql(&format!("DROP DATABASE IF EXISTS `{}`", src_db)).await;
    let _ = dc.execute_sql(&format!("DROP DATABASE IF EXISTS `{}`", tgt_db)).await;
    mc.ensure_database(src_db).await.unwrap();
    dc.ensure_database(tgt_db).await.unwrap();

    mc.execute_sql(&format!(
        "CREATE TABLE `{}`.`inc_tbl` (`id` BIGINT NOT NULL PRIMARY KEY, `v` VARCHAR(32) NOT NULL)",
        src_db
    ))
    .await
    .unwrap();
    mc.execute_sql(&format!(
        "INSERT INTO `{}`.`inc_tbl` VALUES (1,'h1'),(2,'h2'),(3,'h3'),(4,'h4'),(5,'h5')",
        src_db
    ))
    .await
    .unwrap();

    // Capture exact master binlog position (and GTID if enabled) AFTER seeding 5 historical rows
    let master_pos = mc.read_master_status().await.unwrap();
    println!("[OPT6] anchor master_pos={:?}", master_pos);

    // Intentionally omit `table.replication_num` to prove automatic BE count detection on single-BE Doris!
    let mut tgt_adv = BTreeMap::new();
    tgt_adv.insert("table.buckets".into(), "2".into());
    tgt_adv.insert("sink.buffer-flush.interval".into(), "400ms".into());

    // First prove StartupMode::Gtid with empty gtid_set fails fast instead of silently streaming from pos=4
    let bad_gtid_cfg = RealtimeTaskConfig {
        task_type: TaskType::WholeDb,
        source: RealtimeSourceConfig {
            engine_type: EngineType::Mysql,
            data_source_id: mysql_ds.id,
            extra_data_source_ids: vec![],
            scope_mode: TableScopeMode::SelectedTables,
            database_rules: vec![],
            selected_tables: vec![SelectedTableRef {
                data_source_id: None,
                database: src_db.into(),
                table: "inc_tbl".into(),
            }],
            read_mode: ReadMode::IncrementalOnly,
            startup_position: StartupPosition {
                mode: StartupMode::Gtid,
                timestamp_ms: None,
                binlog_file: None,
                binlog_pos: None,
                gtid_set: Some("   ".into()),
            },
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
            custom_db_name: Some(tgt_db.into()),
            table_match_strategy: NameMatchStrategy::SameAsSource,
            custom_table_template: None,
            case_strategy: CaseStrategy::KeepSource,
            system_metadata: SystemMetadataConfig::default(),
            table_overrides: vec![],
            field_mappings: vec![],
            advanced_params: tgt_adv.clone(),
        },
        runtime: RealtimeRuntimeConfig {
            resource_alloc_mode: ResourceAllocMode::Fixed,
            snapshot_resource: PhaseResourceSpec { manager_spec: 1.0, worker_spec: 1.0, parallelism: 1 },
            incremental_resource: PhaseResourceSpec { manager_spec: 1.0, worker_spec: 1.0, parallelism: 1 },
            ddl_policy: DdlPolicyConfig::default(),
            checkpoint_interval_secs: 1,
            write_error_policy: WriteErrorPolicy::Restart,
            max_restart_attempts: 0,
            lag_alert_threshold_secs: 600,
            advanced_params: BTreeMap::new(),
            ..Default::default()
        },
        reconcile: ReconcileConfig::default(),
    };
    let bad_wal = fresh_wal_dir("opt6_bad");
    let (_bdtx, bdrx) = mpsc::channel(2);
    let (_bstx, bsrx) = watch::channel(false);
    let bad_res = run_realtime_task(10060, 100601, 1, &bad_wal, &mysql_ds, &doris_ds, &bad_gtid_cfg, None, None, bdrx, bsrx).await;
    assert!(bad_res.is_err(), "empty StartupMode::Gtid must fail fast");
    let _ = std::fs::remove_dir_all(&bad_wal);

    // Use GTID if server has GTID enabled, otherwise SpecificOffset(file, pos)
    let startup_pos = if let Some(gtid) = master_pos.gtid_set.filter(|s| !s.trim().is_empty()) {
        StartupPosition {
            mode: StartupMode::Gtid,
            timestamp_ms: None,
            binlog_file: None,
            binlog_pos: None,
            gtid_set: Some(gtid),
        }
    } else {
        StartupPosition {
            mode: StartupMode::SpecificOffset,
            timestamp_ms: None,
            binlog_file: Some(master_pos.file),
            binlog_pos: Some(master_pos.pos),
            gtid_set: None,
        }
    };

    let mut cfg = bad_gtid_cfg;
    cfg.source.startup_position = startup_pos;

    let wal_dir = fresh_wal_dir("opt6");
    let (_dtx1, drx1) = mpsc::channel(8);
    let (stx1, srx1) = watch::channel(false);
    let w1 = tokio::spawn({
        let m_ds = mysql_ds.clone();
        let d_ds = doris_ds.clone();
        let cfg1 = cfg.clone();
        let wal1 = wal_dir.clone();
        async move {
            run_realtime_task(1006, 10061, 1, &wal1, &m_ds, &d_ds, &cfg1, None, None, drx1, srx1).await
        }
    });

    // Wait for target table auto-creation under IncrementalOnly
    for _ in 0..30 {
        if dc.table_exists(tgt_db, "inc_tbl").await.unwrap_or(false) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    tokio::time::sleep(Duration::from_secs(1)).await;

    // Insert 2 new rows AFTER the GTID anchor
    mc.execute_sql(&format!("INSERT INTO `{}`.`inc_tbl` VALUES (6,'new6'),(7,'new7')", src_db))
        .await
        .unwrap();

    assert_eq!(wait_for_doris_count(&dc, tgt_db, "inc_tbl", 2, 20).await, 2);
    let ids = dc
        .query_string_column(&format!("SELECT CAST(id AS CHAR) FROM `{}`.`inc_tbl` ORDER BY id", tgt_db))
        .await
        .unwrap();
    println!("[OPT6] IncrementalOnly synced ids={:?}", ids);
    assert_eq!(ids, vec!["6", "7"], "IncrementalOnly+GTID must skip historical 1..5");

    let _ = stx1.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(10), w1).await;

    // Verify local WAL checkpoint exists before reset
    let wal_store = LocalCheckpointStore::new(PathBuf::from(&wal_dir).join("task_1006.wal.json"));
    assert!(wal_store.load().unwrap().is_some(), "local WAL must exist after stop");

    // Simulate reset-checkpoint API sentinel (phase=Reset, reset=true, newer timestamp)
    // and switch to FullAndIncremental -> must wipe stale WAL and re-snapshot ALL 7 rows!
    cfg.source.read_mode = ReadMode::FullAndIncremental;
    cfg.source.startup_position = StartupPosition::default();
    let reset_sentinel = CheckpointState {
        task_id: 1006,
        fencing_token: 2,
        phase: TaskPhase::Reset,
        reset: true,
        updated_at: chrono::Utc::now() + chrono::Duration::seconds(60),
        binlog: None,
        timestamp_filter_ms: None,
        pending_2pc_txns: Vec::new(),
        pending_2pc_target_pos: None,
        pending_2pc_committed_any: false,
        pending_2pc_committed_keys: Vec::new(),
        pending_2pc_abort_txns: Vec::new(),
        snapshot_pending_2pc_txns: Vec::new(),
        source_offset: None,
        tables: BTreeMap::new(),
        shards: BTreeMap::new(),
    };
    let (_dtx2, drx2) = mpsc::channel(8);
    let (stx2, srx2) = watch::channel(false);
    let w2 = tokio::spawn({
        let m_ds = mysql_ds.clone();
        let d_ds = doris_ds.clone();
        let wal2 = wal_dir.clone();
        async move {
            run_realtime_task(1006, 10062, 2, &wal2, &m_ds, &d_ds, &cfg, Some(reset_sentinel), None, drx2, srx2).await
        }
    });

    assert_eq!(wait_for_doris_count(&dc, tgt_db, "inc_tbl", 7, 25).await, 7);
    let _ = stx2.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(10), w2).await;

    let _ = std::fs::remove_dir_all(&wal_dir);
    let _ = mc.execute_sql(&format!("DROP DATABASE IF EXISTS `{}`", src_db)).await;
    let _ = dc.execute_sql(&format!("DROP DATABASE IF EXISTS `{}`", tgt_db)).await;
}

/// Combo 7: Realtime Doris Watermark CDC -> MySQL (FullAndIncremental + CaseStrategy::Upper + system_metadata + lookback)
///          and Doris -> Doris (IncrementalOnly skipping historical rows!)
#[tokio::test]
#[ignore]
async fn opt7_realtime_doris_watermark_to_mysql_and_doris_full_and_incremental_only() {
    let _ = tracing_subscriber::fmt().with_test_writer().try_init();
    let env = load_env_local();
    let d_src = "xsync_opt7_d_src";
    let d_tgt = "xsync_opt7_d_tgt";
    let m_tgt = "xsync_opt7_m_tgt";
    let m_tgt_upper = "XSYNC_OPT7_M_TGT";
    let (mysql_ds, doris_ds) = build_test_ds(&env, m_tgt, d_src);
    let adv = EffectiveAdvancedParams::default();
    let mc = MysqlClient::connect(&mysql_ds, &adv, "Asia/Shanghai").unwrap();
    let dc = DorisSqlClient::connect(&doris_ds, &adv).unwrap();

    let _ = mc.execute_sql(&format!("DROP DATABASE IF EXISTS `{}`", m_tgt)).await;
    let _ = mc.execute_sql(&format!("DROP DATABASE IF EXISTS `{}`", m_tgt_upper)).await;
    let _ = dc.execute_sql(&format!("DROP DATABASE IF EXISTS `{}`", d_src)).await;
    let _ = dc.execute_sql(&format!("DROP DATABASE IF EXISTS `{}`", d_tgt)).await;
    dc.ensure_database(d_src).await.unwrap();
    dc.ensure_database(d_tgt).await.unwrap();

    dc.execute_sql(&format!(
        "CREATE TABLE `{}`.`dw_orders` ( \
            `id` BIGINT NOT NULL, \
            `title` VARCHAR(64) NULL, \
            `updated_at` DATETIME NOT NULL \
         ) ENGINE=OLAP UNIQUE KEY(`id`) DISTRIBUTED BY HASH(`id`) BUCKETS 2 \
         PROPERTIES (\"replication_num\" = \"1\", \"enable_unique_key_merge_on_write\" = \"true\")",
        d_src
    ))
    .await
    .unwrap();
    dc.execute_sql(&format!(
        "INSERT INTO `{}`.`dw_orders` VALUES \
         (1, 'init1', '2026-12-05 10:00:00'), \
         (2, 'init2', '2026-12-05 10:01:00'), \
         (3, 'init3', '2026-12-05 10:02:00')",
        d_src
    ))
    .await
    .unwrap();

    // 7a: Doris -> MySQL FullAndIncremental + CaseStrategy::Upper + system_metadata + lookback=10s
    let cfg_7a = RealtimeTaskConfig {
        task_type: TaskType::WholeDb,
        source: RealtimeSourceConfig {
            engine_type: EngineType::Doris,
            data_source_id: doris_ds.id,
            extra_data_source_ids: vec![],
            scope_mode: TableScopeMode::SelectedDatabases,
            database_rules: vec![DatabaseTableRule {
                data_source_id: None,
                database: d_src.into(),
                table_regex: "^dw_.*".into(),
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
            doris_incremental: Some(DorisSourceIncrementalConfig {
                mode: DorisIncrementalMode::WatermarkPoll,
                watermark_column: Some("updated_at".into()),
                poll_interval_secs: 1,
                lookback_window_secs: 10,
            }),
            advanced_params: BTreeMap::new(),
        },
        target: RealtimeTargetConfig {
            engine_type: EngineType::Mysql,
            data_source_id: mysql_ds.id,
            write_mode: WriteMode::Upsert,
            db_match_strategy: NameMatchStrategy::Custom,
            custom_db_name: Some(m_tgt.into()),
            table_match_strategy: NameMatchStrategy::SameAsSource,
            custom_table_template: None,
            case_strategy: CaseStrategy::Upper,
            system_metadata: SystemMetadataConfig {
                enabled: true,
                include_processing_time: true,
                processing_time_column: "_rustcdc_ingest_time".into(),
                include_op_type: true,
                include_event_time: false,
                include_source_db: true,
                include_source_table: false,
                include_source_ds_id: false,
            },
            table_overrides: vec![],
            field_mappings: vec![],
            advanced_params: BTreeMap::new(),
        },
        runtime: RealtimeRuntimeConfig {
            resource_alloc_mode: ResourceAllocMode::Fixed,
            snapshot_resource: PhaseResourceSpec { manager_spec: 1.0, worker_spec: 1.0, parallelism: 1 },
            incremental_resource: PhaseResourceSpec { manager_spec: 1.0, worker_spec: 1.0, parallelism: 1 },
            ddl_policy: DdlPolicyConfig::default(),
            checkpoint_interval_secs: 1,
            write_error_policy: WriteErrorPolicy::Restart,
            max_restart_attempts: 0,
            lag_alert_threshold_secs: 600,
            advanced_params: BTreeMap::new(),
            ..Default::default()
        },
        reconcile: ReconcileConfig::default(),
    };

    let wal_7a = fresh_wal_dir("opt7a");
    let (_dtx1, drx1) = mpsc::channel(8);
    let (stx1, srx1) = watch::channel(false);
    let w7a = tokio::spawn({
        let d_ds = doris_ds.clone();
        let m_ds = mysql_ds.clone();
        let wal_c = wal_7a.clone();
        async move {
            run_realtime_task(1007, 10071, 1, &wal_c, &d_ds, &m_ds, &cfg_7a, None, None, drx1, srx1).await
        }
    });

    assert_eq!(wait_for_mysql_count(&mc, m_tgt_upper, "DW_ORDERS", 3, 20).await, 3);
    // Live Doris insert -> must be caught by watermark poll
    dc.execute_sql(&format!(
        "INSERT INTO `{}`.`dw_orders` VALUES (4, 'live4', '2026-12-05 10:05:00')",
        d_src
    ))
    .await
    .unwrap();
    assert_eq!(wait_for_mysql_count(&mc, m_tgt_upper, "DW_ORDERS", 4, 15).await, 4);

    let schema_7a = mc.introspect_table_schema(m_tgt_upper, "DW_ORDERS").await.unwrap();
    let cols_7a: Vec<String> = schema_7a.columns.iter().map(|c| c.name.clone()).collect();
    println!("[OPT7a] MySQL target cols={:?}", cols_7a);
    assert!(cols_7a.contains(&"ID".to_string()));
    assert!(cols_7a.contains(&"TITLE".to_string()));
    assert!(cols_7a.contains(&"__OP_TYPE__".to_string()));
    assert!(cols_7a.contains(&"__SRC_DB__".to_string()));

    let _ = stx1.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(10), w7a).await;

    // 7b: Doris -> Doris IncrementalOnly (with lookback=30s, must STILL skip historical rows 1..4!)
    let mut tgt_adv_7b = BTreeMap::new();
    tgt_adv_7b.insert("table.replication_num".into(), "1".into());
    tgt_adv_7b.insert("table.buckets".into(), "2".into());

    let cfg_7b = RealtimeTaskConfig {
        task_type: TaskType::WholeDb,
        source: RealtimeSourceConfig {
            engine_type: EngineType::Doris,
            data_source_id: doris_ds.id,
            extra_data_source_ids: vec![],
            scope_mode: TableScopeMode::SelectedTables,
            database_rules: vec![],
            selected_tables: vec![SelectedTableRef {
                data_source_id: None,
                database: d_src.into(),
                table: "dw_orders".into(),
            }],
            read_mode: ReadMode::IncrementalOnly,
            startup_position: StartupPosition::default(),
            consistency: ConsistencySemantics::AtLeastOnce,
            filtered_ops: vec![],
            timezone: "Asia/Shanghai".into(),
            sync_ghost_temp_tables: false,
            snapshot_fetch_size: 10_000,
            doris_incremental: Some(DorisSourceIncrementalConfig {
                mode: DorisIncrementalMode::WatermarkPoll,
                watermark_column: Some("updated_at".into()),
                poll_interval_secs: 1,
                lookback_window_secs: 30,
            }),
            advanced_params: BTreeMap::new(),
        },
        target: RealtimeTargetConfig {
            engine_type: EngineType::Doris,
            data_source_id: doris_ds.id,
            write_mode: WriteMode::Upsert,
            db_match_strategy: NameMatchStrategy::Custom,
            custom_db_name: Some(d_tgt.into()),
            table_match_strategy: NameMatchStrategy::SameAsSource,
            custom_table_template: None,
            case_strategy: CaseStrategy::KeepSource,
            system_metadata: SystemMetadataConfig::default(),
            table_overrides: vec![],
            field_mappings: vec![],
            advanced_params: tgt_adv_7b,
        },
        runtime: RealtimeRuntimeConfig {
            resource_alloc_mode: ResourceAllocMode::Fixed,
            snapshot_resource: PhaseResourceSpec { manager_spec: 1.0, worker_spec: 1.0, parallelism: 1 },
            incremental_resource: PhaseResourceSpec { manager_spec: 1.0, worker_spec: 1.0, parallelism: 1 },
            ddl_policy: DdlPolicyConfig::default(),
            checkpoint_interval_secs: 1,
            write_error_policy: WriteErrorPolicy::Restart,
            max_restart_attempts: 0,
            lag_alert_threshold_secs: 600,
            advanced_params: BTreeMap::new(),
            ..Default::default()
        },
        reconcile: ReconcileConfig::default(),
    };

    let wal_7b = fresh_wal_dir("opt7b");
    let (_dtx2, drx2) = mpsc::channel(8);
    let (stx2, srx2) = watch::channel(false);
    let w7b = tokio::spawn({
        let d_ds1 = doris_ds.clone();
        let d_ds2 = doris_ds.clone();
        let wal_c = wal_7b.clone();
        async move {
            run_realtime_task(1008, 10081, 1, &wal_c, &d_ds1, &d_ds2, &cfg_7b, None, None, drx2, srx2).await
        }
    });

    // Wait for target table creation and initial watermark seeding
    for _ in 0..30 {
        if dc.table_exists(d_tgt, "dw_orders").await.unwrap_or(false) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    tokio::time::sleep(Duration::from_secs(2)).await;

    // Insert row 5 AFTER initial cutoff ('2026-12-05 10:05:00')
    dc.execute_sql(&format!(
        "INSERT INTO `{}`.`dw_orders` VALUES (5, 'inc_only_5', '2026-12-05 10:10:00')",
        d_src
    ))
    .await
    .unwrap();

    assert_eq!(wait_for_doris_count(&dc, d_tgt, "dw_orders", 1, 15).await, 1);
    let ids_7b = dc
        .query_string_column(&format!("SELECT CAST(id AS CHAR) FROM `{}`.`dw_orders` ORDER BY id", d_tgt))
        .await
        .unwrap();
    println!("[OPT7b] Doris->Doris IncrementalOnly synced ids={:?}", ids_7b);
    assert_eq!(ids_7b, vec!["5"], "Doris IncrementalOnly must skip historical rows 1..4");

    let _ = stx2.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(10), w7b).await;

    let _ = std::fs::remove_dir_all(&wal_7a);
    let _ = std::fs::remove_dir_all(&wal_7b);
    let _ = mc.execute_sql(&format!("DROP DATABASE IF EXISTS `{}`", m_tgt)).await;
    let _ = mc.execute_sql(&format!("DROP DATABASE IF EXISTS `{}`", m_tgt_upper)).await;
    let _ = dc.execute_sql(&format!("DROP DATABASE IF EXISTS `{}`", d_src)).await;
    let _ = dc.execute_sql(&format!("DROP DATABASE IF EXISTS `{}`", d_tgt)).await;
}
