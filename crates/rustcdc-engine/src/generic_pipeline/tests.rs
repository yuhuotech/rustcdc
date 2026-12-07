use super::*;

#[test]
fn generic_reset_sentinel_deletes_local_wal_and_returns_empty_offset() {
    let dir = tempfile::tempdir().unwrap();
    let wal_path = dir.path().join("task_77.checkpoint.json");
    let store = LocalCheckpointStore::new(&wal_path);

    let mut old_local = CheckpointState::new(77, 10);
    old_local.source_offset = Some(serde_json::json!({"kafka_offsets": {"0": 999}}));
    store.save(&old_local).unwrap();
    assert!(wal_path.exists());

    let mut remote_reset = CheckpointState::new(77, 11);
    remote_reset.reset = true;

    let resolved =
        resolve_generic_initial_checkpoint(&wal_path, 77, 11, Some(remote_reset)).unwrap();
    assert!(!wal_path.exists(), "local WAL must be deleted on reset=true");
    assert!(resolved.source_offset.is_none());
    assert!(!resolved.reset);
    assert_eq!(resolved.fencing_token, 11);
}

#[test]
fn generic_checkpoint_honors_phase_reset_and_higher_fencing_token_over_stale_local_wal() {
    let dir = tempfile::tempdir().unwrap();
    let wal_path = dir.path().join("task_88.checkpoint.json");
    let store = LocalCheckpointStore::new(&wal_path);

    // Local WAL has stale fencing_token=5 WITH a non-empty source_offset
    let mut stale_local = CheckpointState::new(88, 5);
    stale_local.source_offset = Some(serde_json::json!({"lsn": "0/100"}));
    store.save(&stale_local).unwrap();

    // 1. Higher fencing_token=9 remote checkpoint with None offset MUST beat stale local WAL
    let fresh_remote = CheckpointState::new(88, 9);
    let resolved =
        resolve_generic_initial_checkpoint(&wal_path, 88, 9, Some(fresh_remote)).unwrap();
    assert!(
        resolved.source_offset.is_none(),
        "higher fencing remote checkpoint must not be overwritten by lower fencing local WAL"
    );
    assert_eq!(resolved.fencing_token, 9);

    // 2. TaskPhase::Reset (even with reset=false) MUST wipe local WAL and reset offset
    let mut phase_reset = CheckpointState::new(88, 10);
    phase_reset.phase = TaskPhase::Reset;
    let resolved_reset =
        resolve_generic_initial_checkpoint(&wal_path, 88, 10, Some(phase_reset)).unwrap();
    assert!(!wal_path.exists());
    assert!(resolved_reset.source_offset.is_none());
    assert_eq!(resolved_reset.phase, TaskPhase::Incremental);
}

#[test]
fn merge_target_schema_preserves_ddl_columns_and_source_pks_for_schemaless_sinks() {
    let mut col_id = rustcdc_schema::ColumnSchema::from_raw_type("order_id", "bigint");
    col_id.is_primary_key = true;
    let col_amt = rustcdc_schema::ColumnSchema::from_raw_type("amount", "decimal(12,2)");
    let ddl_schema = TableSchema {
        database: "ods".into(),
        table: "orders".into(),
        columns: vec![col_id, col_amt],
        primary_keys: vec!["order_id".into()],
        unique_keys: vec![],
        comment: None,
        table_model: None,
    };
    let tgt_res = ResourceId::new("ods", "orders");

    // COS empty prefix returns Ok with 0 columns -> must inherit ddl_schema columns
    let cos_empty = TableSchema {
        database: "ods".into(),
        table: "orders".into(),
        columns: vec![],
        primary_keys: vec![],
        unique_keys: vec![],
        comment: None,
        table_model: None,
    };
    let merged_cos = merge_target_schema_with_fallback(
        EngineType::Cos,
        &tgt_res,
        Ok(cos_empty),
        &ddl_schema,
    );
    assert_eq!(merged_cos.columns.len(), 2);
    assert_eq!(merged_cos.primary_keys, vec!["order_id"]);

    // MongoDB empty collection returns Ok with 0 columns and synthetic ["_id"] PK -> must keep source PK ["order_id"]
    let mongo_empty = TableSchema {
        database: "ods".into(),
        table: "orders".into(),
        columns: vec![],
        primary_keys: vec!["_id".into()],
        unique_keys: vec![],
        comment: None,
        table_model: None,
    };
    let merged_mongo = merge_target_schema_with_fallback(
        EngineType::Mongodb,
        &tgt_res,
        Ok(mongo_empty),
        &ddl_schema,
    );
    assert_eq!(merged_mongo.columns.len(), 2);
    assert_eq!(merged_mongo.primary_keys, vec!["order_id"]);
}

#[test]
fn generic_resource_key_and_stop_status_helpers_behave_accurately() {
    assert_eq!(generic_table_lookup_key(" App ", " Orders "), "app.orders");

    let mk_ds = |engine: EngineType, db: &str| DataSourceSpec {
        id: 1,
        name: "ds".into(),
        engine_type: engine,
        protocol: None,
        host: "127.0.0.1".into(),
        port: 5432,
        http_port: None,
        database: db.into(),
        username: String::new(),
        password: String::new(),
        verify_ssl: false,
        extra_config: BTreeMap::new(),
    };
    assert_eq!(
        normalize_generic_resource_key(&mk_ds(EngineType::Postgres, "Analytics"), "", "Events"),
        ("analytics/public".into(), "events".into())
    );
    assert_eq!(
        normalize_generic_resource_key(&mk_ds(EngineType::Postgres, "Analytics"), "ods", "Events"),
        ("analytics/ods".into(), "events".into())
    );
    assert_eq!(
        normalize_generic_resource_key(&mk_ds(EngineType::Mongodb, "Shop"), "_default", "Orders"),
        ("shop".into(), "orders".into())
    );
    assert_eq!(
        normalize_generic_resource_key(&mk_ds(EngineType::Kafka, "ignored"), "ns", "TopicA"),
        (String::new(), "topica".into())
    );

    let dir = tempfile::tempdir().unwrap();
    let wal_dir = dir.path().to_string_lossy().to_string();
    assert_eq!(generic_stop_exit_status(&wal_dir, 42).0, "paused");
    std::fs::write(dir.path().join("task_42.stop"), "drain").unwrap();
    assert_eq!(generic_stop_exit_status(&wal_dir, 42).0, "recovering");
    std::fs::write(dir.path().join("task_42.stop"), "stop").unwrap();
    assert_eq!(generic_stop_exit_status(&wal_dir, 42).0, "paused");
}
