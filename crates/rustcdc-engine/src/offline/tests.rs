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
