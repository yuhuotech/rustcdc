use super::*;

#[test]
fn dirty_threshold_checks_rows_and_percentage() {
    assert!(check_dirty_threshold(0, 100, 0.0, DirtyThresholdUnit::Rows).is_ok());
    assert!(check_dirty_threshold(1, 100, 0.0, DirtyThresholdUnit::Rows).is_err());
    assert!(check_dirty_threshold(5, 1000, 1.0, DirtyThresholdUnit::Percent).is_ok());
    assert!(check_dirty_threshold(15, 1000, 1.0, DirtyThresholdUnit::Percent).is_err());
}

#[test]
fn offline_safety_blocks_same_physical_table_including_host_aliases() {
    let mk_ds = |id: i64, host: &str| DataSourceSpec {
        id,
        name: format!("ds_{}", id),
        engine_type: EngineType::Mysql,
        protocol: Some("mysql".into()),
        host: host.into(),
        port: 3306,
        http_port: None,
        database: "app".into(),
        username: "root".into(),
        password: "pw".into(),
        verify_ssl: false,
        extra_config: BTreeMap::new(),
    };
    let mut cfg: OfflineTaskConfig = serde_json::from_value(serde_json::json!({
        "source": { "engine_type": "mysql", "data_source_id": 1, "database": "App", "table": "Orders" },
        "target": { "engine_type": "mysql", "data_source_id": 2, "database": "app", "table": "orders", "truncate_before_write": true }
    }))
    .unwrap();
    // Same physical table via two distinct datasource IDs (`localhost` vs `127.0.0.1`) must fail
    assert!(validate_offline_safety(&mk_ds(1, "localhost"), &mk_ds(2, "127.0.0.1"), &cfg).is_err());
    // Distinct target table is allowed
    cfg.target.table = "orders_bak".into();
    assert!(validate_offline_safety(&mk_ds(1, "localhost"), &mk_ds(2, "127.0.0.1"), &cfg).is_ok());
}

#[test]
fn atomic_swap_temp_table_names_stay_under_36_chars_even_for_64_char_tables() {
    let long_tbl = "a_very_long_production_business_table_name_close_to_sixty_four_x";
    assert_eq!(long_tbl.len(), 64);
    let stg = build_atomic_swap_temp_table_name("s", long_tbl, 9_876_543_210);
    let old = build_atomic_swap_temp_table_name("o", long_tbl, 9_876_543_210);
    let fail = build_atomic_swap_temp_table_name("f", long_tbl, 9_876_543_210);
    assert!(stg.len() <= 36, "stg={}", stg);
    assert!(old.len() <= 36, "old={}", old);
    assert!(fail.len() <= 36, "fail={}", fail);
    assert!(stg.starts_with("_xs_s_"));
    assert!(old.starts_with("_xs_o_"));
    assert!(fail.starts_with("_xs_f_"));
    assert_ne!(stg, old);
    assert_ne!(old, fail);
}

#[test]
fn offline_stop_exit_status_distinguishes_drain_from_user_stop() {
    let dir = tempfile::tempdir().unwrap();
    let wal = dir.path().to_string_lossy().to_string();
    std::fs::write(dir.path().join("task_7_run_99.stop"), "drain").unwrap();
    std::fs::write(dir.path().join("task_7_run_100.stop"), "stop").unwrap();

    let (st_drain, _) = offline_stop_exit_status(Some(&wal), 7, 99);
    let (st_stop, _) = offline_stop_exit_status(Some(&wal), 7, 100);
    let (st_none, _) = offline_stop_exit_status(None, 7, 99);
    assert_eq!(st_drain, "recovering");
    assert_eq!(st_stop, "stopped");
    assert_eq!(st_none, "stopped");
}

#[test]
fn offline_pure_helpers_schema_projection_doris_exprs_host_norm_and_fencing() {
    let mut id_col = rustcdc_schema::ColumnSchema::from_raw_type("id", "bigint");
    id_col.is_primary_key = true;
    let bmp_col = rustcdc_schema::ColumnSchema::from_raw_type("uv_bmp", "bitmap");
    let hll_col = rustcdc_schema::ColumnSchema::from_raw_type("pv_hll", "hll");
    let src_schema = TableSchema {
        database: "ods".into(),
        table: "metrics".into(),
        columns: vec![id_col, bmp_col, hll_col],
        primary_keys: vec!["id".into()],
        unique_keys: vec![],
        comment: None,
        table_model: None,
    };
    let mappings = vec![
        rustcdc_protocol::FieldMappingItem {
            source_column: Some("id".into()),
            source_type: None,
            constant_expr: None,
            target_column: "metric_id".into(),
            target_type: None,
            transform: None,
        },
        rustcdc_protocol::FieldMappingItem {
            source_column: None,
            source_type: None,
            constant_expr: Some("'20261207'".into()),
            target_column: "biz_dt".into(),
            target_type: None,
            transform: None,
        },
    ];
    let proj = project_schema_for_mappings(&src_schema, &mappings);
    assert_eq!(proj.primary_keys, vec!["metric_id"]);
    assert_eq!(proj.columns.len(), 2);
    assert_eq!(proj.columns[1].name, "biz_dt");
    assert_eq!(proj.columns[1].data_type, "varchar");

    let exprs = build_doris_special_column_exprs(&src_schema);
    assert_eq!(exprs.get("uv_bmp").map(String::as_str), Some("to_bitmap"));
    assert_eq!(exprs.get("pv_hll").map(String::as_str), Some("hll_hash"));
    assert_eq!(exprs.len(), 2);

    assert_eq!(normalize_endpoint_host("LOCALHOST"), "127.0.0.1");
    assert_eq!(normalize_endpoint_host("127.0.0.1"), "127.0.0.1");
    assert_eq!(normalize_endpoint_host(" ::1 "), "127.0.0.1");
    assert_eq!(normalize_endpoint_host("10.0.0.1"), "10.0.0.1");

    let flag = AtomicBool::new(false);
    assert!(check_offline_lease_and_fencing(None, &flag).is_ok());
    flag.store(true, Ordering::Release);
    let err = check_offline_lease_and_fencing(None, &flag).unwrap_err();
    assert!(err.to_string().contains("FENCING_CONFLICT"));
}

#[test]
fn sharded_pattern_self_truncate_guard_and_split_retry_classifier_work() {
    let mk_ds = |id: i64, host: &str| DataSourceSpec {
        id,
        name: format!("ds_{}", id),
        engine_type: EngineType::Mysql,
        protocol: Some("mysql".into()),
        host: host.into(),
        port: 3306,
        http_port: None,
        database: "app".into(),
        username: "root".into(),
        password: "pw".into(),
        verify_ssl: false,
        extra_config: BTreeMap::new(),
    };
    let cfg: OfflineTaskConfig = serde_json::from_value(serde_json::json!({
        "source": { "engine_type": "mysql", "data_source_id": 1, "database": "app", "table": "orders_[00-03]" },
        "target": { "engine_type": "mysql", "data_source_id": 2, "database": "app", "table": "orders_02", "truncate_before_write": true }
    }))
    .unwrap();
    assert!(validate_offline_safety(&mk_ds(1, "127.0.0.1"), &mk_ds(2, "localhost"), &cfg).is_err());

    // Transient vs fatal error classification
    assert!(is_transient_split_error(&anyhow!("TCP connection reset by peer")));
    assert!(is_transient_split_error(&anyhow!("MySQL lock wait timeout exceeded")));
    assert!(!is_transient_split_error(&anyhow!("FATAL_POLICY_ERROR: bad config")));
    assert!(!is_transient_split_error(&anyhow!("Dirty rows 5 exceeded configured threshold 0")));
    assert!(!is_transient_split_error(&anyhow!("NUMERIC_OVERFLOW: too big")));

    // Idempotency guard for mid-split retries (ENG-13)
    assert!(can_retry_split(0, rustcdc_protocol::WriteMode::Append, false));
    assert!(!can_retry_split(1, rustcdc_protocol::WriteMode::Append, true));
    assert!(!can_retry_split(1, rustcdc_protocol::WriteMode::Upsert, false));
    assert!(can_retry_split(5, rustcdc_protocol::WriteMode::Upsert, true));
    assert!(can_retry_split(5, rustcdc_protocol::WriteMode::Replace, true));

    let pk_mysql = TableSchema {
        database: "dw".into(),
        table: "orders".into(),
        columns: vec![],
        primary_keys: vec!["id".into()],
        unique_keys: vec![],
        comment: None,
        table_model: None,
    };
    let no_pk_mysql = TableSchema {
        primary_keys: vec![],
        ..pk_mysql.clone()
    };
    let doris_dup = TableSchema {
        table_model: Some("DUPLICATE".into()),
        ..pk_mysql.clone()
    };
    let doris_uniq = TableSchema {
        table_model: Some("UNIQUE".into()),
        ..pk_mysql.clone()
    };
    assert!(is_target_write_idempotent(
        rustcdc_protocol::WriteMode::Upsert,
        EngineType::Mysql,
        &pk_mysql
    ));
    assert!(!is_target_write_idempotent(
        rustcdc_protocol::WriteMode::Upsert,
        EngineType::Mysql,
        &no_pk_mysql
    ));
    assert!(!is_target_write_idempotent(
        rustcdc_protocol::WriteMode::Upsert,
        EngineType::Doris,
        &doris_dup
    ));
    assert!(is_target_write_idempotent(
        rustcdc_protocol::WriteMode::Upsert,
        EngineType::Doris,
        &doris_uniq
    ));
    assert_eq!(
        deterministic_offline_doris_label(42, 7, 3, 12),
        "xsync_off_42_7_s3_b12"
    );
}

#[tokio::test]
async fn transform_and_chunk_enforces_byte_cap_row_filter_and_empty_as_null() {
    let cfg: OfflineTaskConfig = serde_json::from_value(serde_json::json!({
        "source": {
            "engine_type": "mysql",
            "data_source_id": 1,
            "database": "app",
            "table": "events",
            "row_filter": "status = 'ok'"
        },
        "target": {
            "engine_type": "doris",
            "data_source_id": 2,
            "database": "dw",
            "table": "events",
            "empty_as_null": true
        }
    }))
    .unwrap();
    let rf = RowFilterExpr::parse(cfg.source.row_filter.as_deref().unwrap()).unwrap();
    let counters = SharedCounters::new();
    let fencing = AtomicBool::new(false);
    let batch = vec![
        RowRecord {
            columns: vec!["status".into(), "payload".into(), "note".into()],
            values: vec![
                rustcdc_protocol::CellValue::String("ok".into()),
                rustcdc_protocol::CellValue::String("x".repeat(200)),
                rustcdc_protocol::CellValue::String(String::new()),
            ],
        },
        RowRecord {
            columns: vec!["status".into(), "payload".into(), "note".into()],
            values: vec![
                rustcdc_protocol::CellValue::String("skip".into()),
                rustcdc_protocol::CellValue::String("y".repeat(200)),
                rustcdc_protocol::CellValue::String("ignored".into()),
            ],
        },
        RowRecord {
            columns: vec!["status".into(), "payload".into(), "note".into()],
            values: vec![
                rustcdc_protocol::CellValue::String("ok".into()),
                rustcdc_protocol::CellValue::String("z".repeat(200)),
                rustcdc_protocol::CellValue::String("kept".into()),
            ],
        },
    ];
    // Set max_batch_bytes small enough (300 bytes) that the two kept 200+ byte rows MUST split into 2 batches
    let prepared = transform_and_chunk_offline_batch(
        1,
        1,
        1,
        batch,
        &cfg,
        "20261209",
        None,
        "Asia/Shanghai",
        Some(&rf),
        None,
        100,
        300,
        &counters,
        None,
        &fencing,
    )
    .await
    .unwrap();
    assert_eq!(prepared.len(), 2);
    assert_eq!(prepared[0].rows.len(), 1);
    assert_eq!(prepared[0].rows[0].get("note"), Some(&rustcdc_protocol::CellValue::Null));
    assert_eq!(prepared[1].rows.len(), 1);
    assert_eq!(counters.rows_read.load(Ordering::Relaxed), 3);
    assert_eq!(counters.rows_filtered.load(Ordering::Relaxed), 1);
    assert_eq!(counters.dirty_rows.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn stream_to_file_offline_pipeline_e2e_covers_filter_transforms_gbk_zstd_and_staging() {
    use rustcdc_protocol::{
        DataSourceSpec, DirtyThresholdUnit, EngineType, FieldMappingItem, OfflineChannelConfig,
        OfflineScheduleConfig, OfflineSourceConfig, OfflineTargetConfig, OfflineTaskConfig,
        RateLimitUnit, ReconcileConfig, WriteMode,
    };
    use std::collections::BTreeMap;
    use tokio::sync::watch;

    let tmp_dir = std::env::temp_dir().join(format!(
        "rustcdc_e2e_stream_file_{}_{}",
        std::process::id(),
        chrono::Utc::now().timestamp_nanos_opt().unwrap_or(0)
    ));
    std::fs::create_dir_all(&tmp_dir).unwrap();

    let mut stream_extra = BTreeMap::new();
    stream_extra.insert("row_count".into(), serde_json::json!(100));
    stream_extra.insert("seed".into(), serde_json::json!(7));
    stream_extra.insert(
        "columns".into(),
        serde_json::json!([
            { "name": "id", "type": "seq", "min": 1 },
            { "name": "code", "type": "const", "value": "42" },
            { "name": "tag", "type": "const", "value": "ABCDEFG" },
            { "name": "note", "type": "const", "value": "" },
            { "name": "cn_name", "type": "const", "value": "测试中文" }
        ]),
    );

    let stream_ds = DataSourceSpec {
        id: 9001,
        name: "e2e-stream".into(),
        engine_type: EngineType::Stream,
        host: "127.0.0.1".into(),
        port: 0,
        http_port: None,
        database: "default".into(),
        username: String::new(),
        password: String::new(),
        protocol: None,
        verify_ssl: false,
        extra_config: stream_extra,
    };

    let mut file_extra = BTreeMap::new();
    file_extra.insert("protocol".into(), serde_json::json!("local"));
    file_extra.insert(
        "base_path".into(),
        serde_json::json!(tmp_dir.to_string_lossy().to_string()),
    );
    file_extra.insert("format".into(), serde_json::json!("csv"));
    file_extra.insert("encoding".into(), serde_json::json!("GBK"));
    file_extra.insert("field_delimiter".into(), serde_json::json!("|"));
    file_extra.insert("null_format".into(), serde_json::json!("\\N"));
    file_extra.insert("compression".into(), serde_json::json!("zstd"));
    file_extra.insert("write_conflict_mode".into(), serde_json::json!("truncate"));
    file_extra.insert("staging_commit".into(), serde_json::json!(true));

    let file_ds = DataSourceSpec {
        id: 9002,
        name: "e2e-file".into(),
        engine_type: EngineType::File,
        host: "127.0.0.1".into(),
        port: 0,
        http_port: None,
        database: tmp_dir.to_string_lossy().to_string(),
        username: String::new(),
        password: String::new(),
        protocol: Some("local".into()),
        verify_ssl: false,
        extra_config: file_extra,
    };

    let write_cfg = OfflineTaskConfig {
        source: OfflineSourceConfig {
            engine_type: EngineType::Stream,
            data_source_id: stream_ds.id,
            database: "default".into(),
            table: "synthetic_orders".into(),
            split_pk: None,
            split_factor: Some(2),
            where_clause: None,
            row_filter: Some("id > 20".into()),
            custom_sql: None,
            mandatory_encoding: None,
            advanced_params: BTreeMap::new(),
        },
        target: OfflineTargetConfig {
            engine_type: EngineType::File,
            data_source_id: file_ds.id,
            write_target_mode: "single_table".into(),
            database: "exports".into(),
            table: "orders_out".into(),
            truncate_before_write: false,
            write_mode: WriteMode::Append,
            batch_size: 25,
            pre_sql: None,
            post_sql: None,
            auto_create_table: false,
            empty_as_null: true,
            advanced_params: BTreeMap::new(),
        },
        field_mappings: vec![
            FieldMappingItem {
                source_column: Some("id".into()),
                source_type: None,
                constant_expr: None,
                target_column: "id".into(),
                target_type: None,
                transform: None,
            },
            FieldMappingItem {
                source_column: Some("code".into()),
                source_type: None,
                constant_expr: None,
                target_column: "padded_code".into(),
                target_type: None,
                transform: Some("pad_left:5:0".into()),
            },
            FieldMappingItem {
                source_column: Some("tag".into()),
                source_type: None,
                constant_expr: None,
                target_column: "masked_tag".into(),
                target_type: None,
                transform: Some("replace_range:2:3:**".into()),
            },
            FieldMappingItem {
                source_column: Some("note".into()),
                source_type: None,
                constant_expr: None,
                target_column: "note".into(),
                target_type: None,
                transform: None,
            },
            FieldMappingItem {
                source_column: Some("cn_name".into()),
                source_type: None,
                constant_expr: None,
                target_column: "cn_name".into(),
                target_type: None,
                transform: None,
            },
        ],
        schedule_params: BTreeMap::new(),
        channel: OfflineChannelConfig {
            dirty_threshold: 0.0,
            dirty_threshold_unit: DirtyThresholdUnit::Rows,
            concurrency: 2,
            rate_limit: -1,
            rate_limit_unit: RateLimitUnit::RowsPerSec,
            rate_limit_rows_per_sec: Some(100_000),
            rate_limit_mb_per_sec: Some(50.0),
            batch_byte_size_mb: 8,
            channel_queue_capacity: 2,
            split_max_retries: 2,
            split_retry_backoff_ms: 100,
        },
        reconcile: ReconcileConfig::default(),
        schedule: OfflineScheduleConfig::default(),
    };

    let (_st1, sr1) = watch::channel(false);
    let summary = super::run_offline_task(
        7701,
        8801,
        1,
        "20261209",
        &stream_ds,
        &file_ds,
        &write_cfg,
        None,
        sr1,
    )
    .await
    .expect("Stream -> File offline sync must succeed");

    assert_eq!(summary.rows_read, 100);
    assert_eq!(summary.rows_filtered, 20);
    assert_eq!(summary.rows_written, 80);
    assert_eq!(summary.dirty_rows, 0);

    // Verify committed files exist and no staging directory lingers
    let out_dir = tmp_dir.join("exports").join("orders_out");
    let entries: Vec<String> = std::fs::read_dir(&out_dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .map(|e| e.file_name().to_string_lossy().to_string())
        .collect();
    assert!(
        entries.iter().any(|name| name.ends_with(".csv.zst")),
        "expected .csv.zst output in {:?}, got {:?}",
        out_dir,
        entries
    );
    assert!(
        !entries.iter().any(|name| name.contains("_staging_")),
        "staging dir must be cleaned after commit: {:?}",
        entries
    );

    // Roundtrip read back: File (GBK + ZSTD + | + \N) -> Stream sink
    let read_cfg = OfflineTaskConfig {
        source: OfflineSourceConfig {
            engine_type: EngineType::File,
            data_source_id: file_ds.id,
            database: "exports".into(),
            table: "orders_out".into(),
            split_pk: None,
            split_factor: None,
            where_clause: None,
            row_filter: Some(
                "padded_code = '00042' AND masked_tag = 'AB**FG' AND cn_name = '测试中文' AND note IS NULL"
                    .into(),
            ),
            custom_sql: None,
            mandatory_encoding: None,
            advanced_params: BTreeMap::new(),
        },
        target: OfflineTargetConfig {
            engine_type: EngineType::Stream,
            data_source_id: stream_ds.id,
            write_target_mode: "single_table".into(),
            database: "default".into(),
            table: "blackhole".into(),
            truncate_before_write: false,
            write_mode: WriteMode::Append,
            batch_size: 50,
            pre_sql: None,
            post_sql: None,
            auto_create_table: false,
            empty_as_null: false,
            advanced_params: BTreeMap::new(),
        },
        field_mappings: vec![],
        schedule_params: BTreeMap::new(),
        channel: OfflineChannelConfig::default(),
        reconcile: ReconcileConfig::default(),
        schedule: OfflineScheduleConfig::default(),
    };

    let (_st2, sr2) = watch::channel(false);
    let read_summary = super::run_offline_task(
        7702,
        8802,
        1,
        "20261209",
        &file_ds,
        &stream_ds,
        &read_cfg,
        None,
        sr2,
    )
    .await
    .expect("File -> Stream roundtrip offline sync must succeed");

    assert_eq!(read_summary.rows_read, 80);
    assert_eq!(read_summary.rows_filtered, 0);
    assert_eq!(read_summary.rows_written, 80);

    let _ = std::fs::remove_dir_all(&tmp_dir);
}

#[tokio::test]
async fn eng_19_abort_on_drop_guard_cancels_child_task_on_drop() {
    let cancelled = Arc::new(AtomicBool::new(false));
    let cancelled_c = cancelled.clone();
    struct MarkOnDrop(Arc<AtomicBool>);
    impl Drop for MarkOnDrop {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Release);
        }
    }
    let handle = tokio::spawn(async move {
        let _mark = MarkOnDrop(cancelled_c);
        tokio::time::sleep(std::time::Duration::from_secs(60)).await;
    });
    let guard = AbortOnDropGuard::new(handle);
    tokio::task::yield_now().await;
    drop(guard);
    for _ in 0..20 {
        if cancelled.load(Ordering::Acquire) {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    assert!(
        cancelled.load(Ordering::Acquire),
        "child task must be aborted when AbortOnDropGuard drops"
    );
}

#[test]
fn eng_20_read_columns_handles_template_and_nested_root_extraction() {
    let schema = TableSchema {
        database: "app".into(),
        table: "users".into(),
        columns: vec![
            rustcdc_schema::ColumnSchema::from_raw_type("id", "bigint"),
            rustcdc_schema::ColumnSchema::from_raw_type("first_name", "varchar(64)"),
            rustcdc_schema::ColumnSchema::from_raw_type("last_name", "varchar(64)"),
            rustcdc_schema::ColumnSchema::from_raw_type("payload", "json"),
        ],
        primary_keys: vec!["id".into()],
        unique_keys: vec![],
        comment: None,
        table_model: None,
    };

    // Nested JSON path must project root column `payload` on MySQL
    let nested_mappings = vec![
        rustcdc_protocol::FieldMappingItem {
            source_column: Some("id".into()),
            source_type: None,
            target_column: "id".into(),
            target_type: None,
            constant_expr: None,
            transform: None,
        },
        rustcdc_protocol::FieldMappingItem {
            source_column: Some("$.payload.user.email".into()),
            source_type: None,
            target_column: "email".into(),
            target_type: None,
            constant_expr: None,
            transform: None,
        },
    ];
    assert_eq!(
        resolve_offline_read_columns(&schema, &nested_mappings, false, EngineType::Mysql),
        vec!["id".to_string(), "payload".to_string()]
    );

    // Template mapping in constant_expr or transform must project ALL source columns
    let tpl_mappings = vec![rustcdc_protocol::FieldMappingItem {
        source_column: None,
        source_type: None,
        target_column: "full_name".into(),
        target_type: None,
        constant_expr: Some("template:${first_name}_${last_name}".into()),
        transform: None,
    }];
    assert_eq!(
        resolve_offline_read_columns(&schema, &tpl_mappings, false, EngineType::Mysql),
        vec![
            "id".to_string(),
            "first_name".to_string(),
            "last_name".to_string(),
            "payload".to_string()
        ]
    );
}

#[test]
fn eng_24_post_offline_reconcile_combines_row_filter_and_skips_custom_sql_or_sharded() {
    let base_cfg: OfflineTaskConfig = serde_json::from_value(serde_json::json!({
        "source": {
            "engine_type": "mysql",
            "data_source_id": 1,
            "database": "app",
            "table": "orders",
            "row_filter": "status = 'paid' AND dt = '${bizdate}'"
        },
        "target": {
            "engine_type": "doris",
            "data_source_id": 2,
            "database": "dw",
            "table": "orders",
            "truncate_before_write": false
        }
    }))
    .unwrap();
    let plan = build_post_offline_reconcile_plan(
        &base_cfg,
        Some("id > 100"),
        "20261209",
        None,
        "Asia/Shanghai",
        &["id".to_string()],
    );
    match plan {
        PostOfflineReconcilePlan::Run(pair) => {
            assert_eq!(
                pair.where_clause.as_deref(),
                Some("(id > 100) AND (status = 'paid' AND dt = '20261209')")
            );
            assert_eq!(pair.target_where_clause, pair.where_clause);
        }
        other => panic!("expected Run plan, got {:?}", other),
    }

    // custom_sql skips reconciliation cleanly
    let mut custom_cfg = base_cfg.clone();
    custom_cfg.source.custom_sql = Some("SELECT id FROM orders".into());
    assert!(matches!(
        build_post_offline_reconcile_plan(
            &custom_cfg,
            None,
            "20261209",
            None,
            "Asia/Shanghai",
            &["id".to_string()],
        ),
        PostOfflineReconcilePlan::Skip(_)
    ));

    // sharded table pattern skips reconciliation cleanly
    let mut shard_cfg = base_cfg;
    shard_cfg.source.table = "orders_[00-03]".into();
    assert!(matches!(
        build_post_offline_reconcile_plan(
            &shard_cfg,
            None,
            "20261209",
            None,
            "Asia/Shanghai",
            &["id".to_string()],
        ),
        PostOfflineReconcilePlan::Skip(_)
    ));
}

#[test]
fn offline_retry_label_attempt_local_counters_and_at_table_truncate_detection() {
    // 1. Retryable Doris label includes _a{attempt} on retries so shifted batches don't lose rows
    assert_eq!(
        deterministic_offline_doris_label_attempt(42, 7, 3, 0, 12),
        "xsync_off_42_7_s3_b12"
    );
    assert_eq!(
        deterministic_offline_doris_label_attempt(42, 7, 3, 1, 12),
        "xsync_off_42_7_s3_a1_b12"
    );

    // 2. Per-attempt local counters commit only on split success (aborted attempt discarded)
    let global = SharedCounters::new();
    let failed_attempt = SharedCounters::new();
    failed_attempt.rows_read.fetch_add(100, Ordering::Relaxed);
    failed_attempt.dirty_rows.fetch_add(5, Ordering::Relaxed);
    // Discarded on retry -> global unchanged
    assert_eq!(global.dirty_rows.load(Ordering::Relaxed), 0);

    let ok_attempt = SharedCounters::new();
    ok_attempt.rows_read.fetch_add(100, Ordering::Relaxed);
    ok_attempt.rows_written.fetch_add(95, Ordering::Relaxed);
    ok_attempt.dirty_rows.fetch_add(5, Ordering::Relaxed);
    global.commit_attempt(&ok_attempt, 42, "orders");
    assert_eq!(global.rows_read.load(Ordering::Relaxed), 100);
    assert_eq!(global.rows_written.load(Ordering::Relaxed), 95);
    assert_eq!(global.dirty_rows.load(Ordering::Relaxed), 5);

    // 3. Expanding @table BEFORE is_single_target_truncate_sql recognizes TRUNCATE TABLE @table
    let qual = format_qualified_table(EngineType::Doris, "dw", "orders");
    let expanded =
        expand_table_placeholder_for_engine("TRUNCATE TABLE @table;", &qual, EngineType::Mysql);
    assert!(is_single_target_truncate_sql(&expanded, "dw", "orders"));
}

#[test]
fn kingbase_default_schema_normalizes_to_public_in_self_truncate_guard() {
    let mk_kb = |id: i64| DataSourceSpec {
        id,
        name: format!("kb_{}", id),
        engine_type: EngineType::Kingbase,
        protocol: Some("kingbase".into()),
        host: "127.0.0.1".into(),
        port: 54321,
        http_port: None,
        database: "bizdb".into(),
        username: "system".into(),
        password: "pw".into(),
        verify_ssl: false,
        extra_config: BTreeMap::new(),
    };
    let cfg: OfflineTaskConfig = serde_json::from_value(serde_json::json!({
        "source": { "engine_type": "kingbase", "data_source_id": 1, "database": "_default", "table": "Orders" },
        "target": { "engine_type": "kingbase", "data_source_id": 2, "database": "public", "table": "orders", "truncate_before_write": true }
    }))
    .unwrap();
    assert!(
        validate_offline_safety(&mk_kb(1), &mk_kb(2), &cfg).is_err(),
        "Kingbase _default vs public on same physical table must be blocked"
    );
}

#[test]
fn json_path_read_columns_and_dynamic_source_schema_projection_preserve_exact_types() {
    use rustcdc_protocol::{CaseStrategy, EngineType, FieldMappingItem, SystemMetadataConfig};
    use rustcdc_schema::{build_create_table_ddl, CreateTableOptions};

    let empty_kafka_schema = TableSchema {
        database: "_default".into(),
        table: "orders_topic".into(),
        columns: vec![],
        primary_keys: vec![],
        unique_keys: vec![],
        comment: None,
        table_model: Some("KAFKA".into()),
    };

    let mappings = vec![
        FieldMappingItem {
            source_column: Some("$.order.id".into()),
            source_type: Some("bigint".into()),
            constant_expr: None,
            target_column: "order_id".into(),
            target_type: Some("BIGINT".into()),
            transform: None,
        },
        FieldMappingItem {
            source_column: Some("$.order.amount".into()),
            source_type: Some("double".into()),
            constant_expr: None,
            target_column: "order_amount".into(),
            target_type: Some("DECIMAL(18,2)".into()),
            transform: None,
        },
        FieldMappingItem {
            source_column: Some("$['user.meta'].paid".into()),
            source_type: Some("boolean".into()),
            constant_expr: None,
            target_column: "is_paid".into(),
            target_type: None,
            transform: None,
        },
        FieldMappingItem {
            source_column: Some("$.order.tags".into()),
            source_type: Some("json".into()),
            constant_expr: None,
            target_column: "tags_json".into(),
            target_type: Some("JSON".into()),
            transform: None,
        },
    ];

    let read_cols =
        resolve_read_columns_for_mappings(&empty_kafka_schema, &mappings, false).unwrap();
    assert_eq!(read_cols, vec!["order".to_string(), "user.meta".to_string()]);

    let with_root = vec![
        mappings[0].clone(),
        FieldMappingItem {
            source_column: Some("$".into()),
            source_type: Some("json".into()),
            constant_expr: None,
            target_column: "raw_msg".into(),
            target_type: Some("JSON".into()),
            transform: None,
        },
    ];
    let root_cols =
        resolve_read_columns_for_mappings(&empty_kafka_schema, &with_root, false).unwrap();
    assert!(root_cols.is_empty());

    let bad = vec![FieldMappingItem {
        source_column: Some("$.order..bad".into()),
        source_type: None,
        constant_expr: None,
        target_column: "x".into(),
        target_type: None,
        transform: None,
    }];
    assert!(resolve_read_columns_for_mappings(&empty_kafka_schema, &bad, false).is_err());

    let projected = project_schema_for_mappings(&empty_kafka_schema, &mappings);
    assert_eq!(projected.column("order_id").unwrap().data_type, "bigint");
    assert_eq!(projected.column("order_amount").unwrap().data_type, "decimal");
    assert_eq!(
        projected.column("order_amount").unwrap().numeric_precision,
        Some(18)
    );
    assert_eq!(
        projected.column("order_amount").unwrap().numeric_scale,
        Some(2)
    );
    assert_eq!(projected.column("is_paid").unwrap().data_type, "boolean");
    assert_eq!(projected.column("tags_json").unwrap().data_type, "json");

    let opts = CreateTableOptions {
        source_engine: EngineType::Kafka,
        target_engine: EngineType::Doris,
        target_db: "ods".into(),
        target_table: "orders_event".into(),
        case_strategy: CaseStrategy::KeepSource,
        system_metadata: SystemMetadataConfig::default(),
        doris_buckets: "AUTO".into(),
        doris_replication_num: Some(1),
        sync_default_value: true,
        timestamp_precision_override: None,
        custom_primary_keys: vec!["order_id".into()],
        column_type_overrides: collect_mapping_type_overrides(&mappings, &BTreeMap::new()),
        excluded_columns: vec![],
    };
    let built = build_create_table_ddl(&projected, &opts);
    assert!(built.ddl.contains("`order_id` BIGINT"), "ddl={}", built.ddl);
    assert!(
        built.ddl.contains("`order_amount` DECIMAL(18,2)"),
        "ddl={}",
        built.ddl
    );
    assert!(built.ddl.contains("`is_paid` BOOLEAN"), "ddl={}", built.ddl);
    assert!(built.ddl.contains("`tags_json` JSON"), "ddl={}", built.ddl);
    assert!(built.ddl.contains("UNIQUE KEY(`order_id`)"), "ddl={}", built.ddl);
}

#[test]
fn resolve_atomic_pre_sql_targets_staging_table_and_doris_partition_overwrite_is_case_insensitive() {
    let (kept, skipped) = resolve_atomic_pre_sql_for_staging(
        "TRUNCATE TABLE @table; DELETE FROM @table WHERE dt = '2026-01-01'; ANALYZE TABLE @table",
        EngineType::Doris,
        "ods",
        "orders",
        "ods",
        "orders__rcdc_s_42",
    );
    assert_eq!(skipped.len(), 1);
    assert!(skipped[0].contains("`ods`.`orders`"));
    let kept_sql = kept.expect("non-truncate statements must be preserved");
    assert!(!kept_sql.to_ascii_uppercase().contains("TRUNCATE"));
    assert!(
        kept_sql.contains("DELETE FROM `ods`.`orders__rcdc_s_42` WHERE dt = '2026-01-01'"),
        "kept_sql={}",
        kept_sql
    );
    assert!(
        kept_sql.contains("ANALYZE TABLE `ods`.`orders__rcdc_s_42`"),
        "kept_sql={}",
        kept_sql
    );
    assert!(
        !kept_sql.contains("`ods`.`orders`"),
        "live production table must NEVER appear in staging pre_sql: {}",
        kept_sql
    );

    // Explicit doris.overwrite.partitions must activate partition overwrite even without autoPartitionOverwriteMode
    let adv_parts = rustcdc_protocol::EffectiveAdvancedParams {
        doris_overwrite_partitions: vec!["p20260501".into()],
        ..Default::default()
    };
    assert!(should_use_doris_partition_overwrite(
        EngineType::Doris,
        &adv_parts,
        false
    ));
    assert!(should_use_doris_partition_overwrite(
        EngineType::Doris,
        &adv_parts,
        true
    ));
    assert!(!should_use_doris_partition_overwrite(
        EngineType::Mysql,
        &adv_parts,
        true
    ));

    // Uppercase ATOMIC must also activate partition overwrite when truncating
    let adv_upper = rustcdc_protocol::EffectiveAdvancedParams {
        doris_auto_partition_overwrite_mode: Some("ATOMIC".into()),
        ..Default::default()
    };
    assert!(should_use_doris_partition_overwrite(
        EngineType::Doris,
        &adv_upper,
        true
    ));
    assert!(!should_use_doris_partition_overwrite(
        EngineType::Doris,
        &adv_upper,
        false
    ));
}
