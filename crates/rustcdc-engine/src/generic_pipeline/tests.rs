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

    // MongoDB NON-EMPTY collection always includes Mongo's auto-generated `_id` column;
    // when source DDL has no `_id` column and carries `order_id` PK, target PK MUST still inherit `order_id`!
    let mongo_non_empty = TableSchema {
        database: "ods".into(),
        table: "orders".into(),
        columns: vec![
            rustcdc_schema::ColumnSchema::from_raw_type("_id", "objectId"),
            rustcdc_schema::ColumnSchema::from_raw_type("order_id", "bigint"),
        ],
        primary_keys: vec!["_id".into()],
        unique_keys: vec![],
        comment: None,
        table_model: None,
    };
    let merged_mongo_non_empty = merge_target_schema_with_fallback(
        EngineType::Mongodb,
        &tgt_res,
        Ok(mongo_non_empty),
        &ddl_schema,
    );
    assert_eq!(
        merged_mongo_non_empty.primary_keys,
        vec!["order_id"],
        "non-empty MongoDB target collection must still inherit source PK when source lacks `_id`"
    );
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

#[test]
fn eng_01_resume_preserves_snapshot_phase_and_triggers_incomplete_snapshot() {
    let dir = tempfile::tempdir().unwrap();
    let wal_path = dir.path().join("task_101.checkpoint.json");
    let store = LocalCheckpointStore::new(&wal_path);

    let mut snap_cp = CheckpointState::new(101, 7);
    snap_cp.phase = TaskPhase::Snapshot;
    snap_cp.source_offset = Some(serde_json::json!({"lsn": "0/1A00"}));
    snap_cp.tables.insert(
        "public.t1".into(),
        TableCheckpointState {
            source_db: "public".into(),
            source_table: "t1".into(),
            stage: TableStage::Streaming,
            ..Default::default()
        },
    );
    snap_cp.tables.insert(
        "public.t2".into(),
        TableCheckpointState {
            source_db: "public".into(),
            source_table: "t2".into(),
            stage: TableStage::Snapshotting,
            ..Default::default()
        },
    );
    store.save(&snap_cp).unwrap();

    // Resuming an existing Snapshot checkpoint MUST preserve TaskPhase::Snapshot
    let resolved = resolve_generic_initial_checkpoint(&wal_path, 101, 8, None).unwrap();
    assert_eq!(resolved.phase, TaskPhase::Snapshot);
    assert!(should_run_generic_initial_snapshot(
        rustcdc_protocol::ReadMode::FullAndIncremental,
        true,
        EngineType::Postgres,
        &resolved,
    ));

    // Even if phase were already Incremental (e.g. legacy WAL), incomplete snapshot tables MUST still trigger resume
    let mut legacy_inc = resolved.clone();
    legacy_inc.phase = TaskPhase::Incremental;
    assert!(should_run_generic_initial_snapshot(
        rustcdc_protocol::ReadMode::FullAndIncremental,
        true,
        EngineType::Postgres,
        &legacy_inc,
    ));

    // Once all tables are Streaming and offset is present, snapshot is skipped
    legacy_inc.tables.get_mut("public.t2").unwrap().stage = TableStage::Streaming;
    assert!(!should_run_generic_initial_snapshot(
        rustcdc_protocol::ReadMode::FullAndIncremental,
        true,
        EngineType::Postgres,
        &legacy_inc,
    ));
}

#[test]
fn eng_09_atomic_swap_skips_live_truncate_and_expands_table_to_staging() {
    let stg = ResourceId::new("public", "_xs_s_deadbeef_99");
    assert_eq!(
        super::offline::resolve_atomic_swap_staging_pre_sql(
            Some("TRUNCATE TABLE @table;"),
            EngineType::Postgres,
            "public",
            "orders",
            &stg,
        ),
        None
    );
    assert_eq!(
        super::offline::resolve_atomic_swap_staging_pre_sql(
            Some("TRUNCATE public.orders"),
            EngineType::Postgres,
            "public",
            "orders",
            &stg,
        ),
        None
    );
    let expanded = super::offline::resolve_atomic_swap_staging_pre_sql(
        Some("ANALYZE @table"),
        EngineType::Postgres,
        "public",
        "orders",
        &stg,
    )
    .expect("non-truncate pre_sql must run on staging");
    assert!(
        expanded.contains("_xs_s_deadbeef_99") && !expanded.contains("\"orders\""),
        "expected @table expanded to staging table, got: {}",
        expanded
    );
}

#[test]
fn eng_22_generic_dirty_limit_and_stage_string_helpers() {
    assert_eq!(generic_table_stage_str(TableStage::PendingSnapshot), "pending_snapshot");
    assert_eq!(generic_table_stage_str(TableStage::Snapshotting), "snapshotting");
    assert_eq!(generic_table_stage_str(TableStage::Streaming), "streaming");

    // Restart with max_dirty_rows == 0 rejects immediately
    assert!(!generic_isolate_dirty(WriteErrorPolicy::Restart, 0));
    assert!(check_generic_dirty_limit(WriteErrorPolicy::Restart, 0, 1, "test").is_err());

    // Restart with max_dirty_rows > 0 tolerates up to cap and fails with FATAL_POLICY_ERROR above cap
    assert!(generic_isolate_dirty(WriteErrorPolicy::Restart, 5));
    assert!(check_generic_dirty_limit(WriteErrorPolicy::Restart, 5, 5, "test").is_ok());
    let err = check_generic_dirty_limit(WriteErrorPolicy::Restart, 5, 6, "test").unwrap_err();
    assert!(err.to_string().contains(crate::realtime::FATAL_POLICY_PREFIX));

    // Ignore with max_dirty_rows > 0 enforces cap too
    assert!(check_generic_dirty_limit(WriteErrorPolicy::Ignore, 3, 3, "test").is_ok());
    assert!(check_generic_dirty_limit(WriteErrorPolicy::Ignore, 3, 4, "test").is_err());
    // Ignore with max_dirty_rows == 0 allows unlimited dirty rows
    assert!(check_generic_dirty_limit(WriteErrorPolicy::Ignore, 0, 9999, "test").is_ok());
}

#[test]
fn kingbase_generic_resource_key_normalizes_default_schema_to_public() {
    let kb = DataSourceSpec {
        id: 1,
        name: "kb".into(),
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
    assert_eq!(
        normalize_generic_resource_key(&kb, "", "orders"),
        normalize_generic_resource_key(&kb, "public", "Orders")
    );
    assert_eq!(
        normalize_generic_resource_key(&kb, "_default", "orders"),
        normalize_generic_resource_key(&kb, "public", "orders")
    );
}

#[test]
fn generic_snapshot_progress_helpers_track_phase_eta_and_mixed_buffer_counts() {
    // 0. RustSQL handles initial snapshot inline inside StreamingSource (never runs duplicate external BatchSource loop)
    assert!(!should_run_generic_initial_snapshot(
        rustcdc_protocol::ReadMode::FullAndIncremental,
        true,
        EngineType::Rustsql,
        &CheckpointState::new(1, 1),
    ));

    // 1. Fresh/reset offset -> pending snapshot for all DBs (empty completed set)
    assert_eq!(
        rustsql_pending_snapshot_completed_dbs(&None),
        Some(HashSet::new())
    );
    // 2. Partial snapshot resume -> preserves completed DBs while flagging incomplete ones
    let partial = Some(serde_json::json!({
        "mode": "native_cdc",
        "per_db": {
            "db_done": { "db_uuid": "u1", "event_id": 100, "snapshot_done": true },
            "app_db": { "db_uuid": "u2", "event_id": 0, "snapshot_done": false }
        }
    }));
    let completed = rustsql_pending_snapshot_completed_dbs(&partial).expect("still snapshotting");
    assert!(completed.contains("db_done"));
    assert!(!completed.contains("app_db"));
    // 3. Legacy or fully completed offset -> incremental resume (None)
    let legacy = Some(serde_json::json!({
        "mode": "native_cdc",
        "per_db": { "app_db": { "db_uuid": "u2", "event_id": 200 } }
    }));
    assert_eq!(rustsql_pending_snapshot_completed_dbs(&legacy), None);

    // 4. Task status, table progress items, and telemetry reflect real snapshot progress
    let mut cp = CheckpointState::new(45, 7);
    cp.phase = TaskPhase::Snapshot;
    cp.tables.insert(
        "app_db.t1".into(),
        TableCheckpointState {
            source_db: "app_db".into(),
            source_table: "t1".into(),
            target_db: "ods_analytics".into(),
            target_table: "t1".into(),
            stage: TableStage::Snapshotting,
            snapshot_total_rows: 1000,
            snapshot_done_rows: 400,
            inc_rows: 0,
            ..Default::default()
        },
    );
    cp.tables.insert(
        "app_db.t2".into(),
        TableCheckpointState {
            source_db: "app_db".into(),
            source_table: "t2".into(),
            target_db: "ods_analytics".into(),
            target_table: "t2".into(),
            stage: TableStage::PendingSnapshot,
            ..Default::default()
        },
    );
    assert_eq!(generic_task_status(&cp), "running_snapshot");
    let items = build_generic_table_status_items(&cp, 100.0);
    let t1 = items.iter().find(|i| i.source_table == "t1").unwrap();
    assert_eq!(t1.stage, "snapshotting");
    assert_eq!(t1.snapshot_total_rows, 1000);
    assert_eq!(t1.snapshot_done_rows, 400);
    assert_eq!(t1.snapshot_eta_secs, Some(6));
    let telem = build_generic_telemetry(&cp, "running_snapshot", 100.0, 2048.0, None);
    assert_eq!(telem.snapshot_total_rows, 1000);
    assert_eq!(telem.snapshot_done_rows, 400);
    assert_eq!(telem.snapshot_eta_secs, Some(6));

    // Transition to incremental once all tables complete
    cp.phase = TaskPhase::Incremental;
    for t in cp.tables.values_mut() {
        t.stage = TableStage::Streaming;
    }
    assert_eq!(generic_task_status(&cp), "running_incremental");

    // 5. GenericBufferState separates snapshot vs incremental row counts across sealed/unsealed flush
    let mut buf = GenericBufferState::new(None);
    let mk_row = |id: i64| RowRecord {
        columns: vec!["id".into()],
        values: vec![rustcdc_protocol::CellValue::Int(id)],
    };
    buf.push_unsealed_tagged("app_db.t1".into(), DmlOp::Insert, mk_row(1), true);
    buf.push_unsealed_tagged("app_db.t1".into(), DmlOp::Insert, mk_row(2), true);
    assert!(buf.has_buffered_rows("app_db.t1"));
    buf.seal_at_offset(serde_json::json!({"mode": "native_cdc"}));
    buf.push_unsealed_tagged("app_db.t1".into(), DmlOp::Update, mk_row(2), false);

    let (drained, snap_counts, off) = buf.drain_for_flush_with_counts(false);
    assert_eq!(off, Some(serde_json::json!({"mode": "native_cdc"})));
    assert_eq!(drained["app_db.t1"].len(), 3);
    assert_eq!(snap_counts["app_db.t1"], 2);
    assert!(!buf.has_buffered_rows("app_db.t1"));
}

#[test]
fn atomic_swap_staging_pre_sql_skips_truncate_and_expands_other_stmts_to_staging() {
    let staging = rustcdc_protocol::ResourceId::new("ods", "orders__rcdc_s_99");
    let res = crate::generic_pipeline::offline::resolve_atomic_swap_staging_pre_sql(
        Some("TRUNCATE TABLE @table; DELETE FROM @table WHERE dt = '2026-01-01'"),
        EngineType::Mysql,
        "ods",
        "orders",
        &staging,
    )
    .expect("non-truncate statement must be kept");
    assert!(
        !res.to_ascii_uppercase().contains("TRUNCATE"),
        "self-truncate must be stripped: {}",
        res
    );
    assert!(
        res.contains("`ods`.`orders__rcdc_s_99`"),
        "kept statement must target staging table, not live table: {}",
        res
    );
    assert!(
        !res.contains("`ods`.`orders`"),
        "kept statement must NOT touch live production table: {}",
        res
    );
}

#[test]
fn generic_ddl_cache_update_migrates_rename_table_and_removes_drop_table() {
    use rustcdc_schema::{ColumnSchema, DdlEventKind, TableSchema};
    use std::collections::HashMap;

    let mut target_schemas: HashMap<String, crate::generic_pipeline::realtime::GenericTargetEntry> =
        HashMap::new();
    let old_lookup = generic_table_lookup_key("public", "t1");
    let old_cp_key = CheckpointState::table_key("public", "t1");
    let old_schema = TableSchema {
        database: "ods".into(),
        table: "t1".into(),
        columns: vec![ColumnSchema::from_raw_type("id", "bigint")],
        primary_keys: vec!["id".into()],
        unique_keys: vec![],
        comment: None,
        table_model: None,
    };
    target_schemas.insert(
        old_lookup.clone(),
        (
            old_cp_key.clone(),
            rustcdc_protocol::ResourceId::new("public", "t1"),
            rustcdc_protocol::ResourceId::new("ods", "t1"),
            old_schema.clone(),
            None,
            vec![],
            vec![],
        ),
    );
    let mut cp = CheckpointState::new(1, 1);
    cp.tables.insert(
        old_cp_key.clone(),
        TableCheckpointState {
            source_db: "public".into(),
            source_table: "t1".into(),
            target_db: "ods".into(),
            target_table: "t1".into(),
            stage: TableStage::Streaming,
            ..Default::default()
        },
    );

    // 1. RENAME TABLE public.t1 -> public.t2 must migrate both target_schemas and cp.tables keys
    let new_tgt_res = rustcdc_protocol::ResourceId::new("ods", "t2");
    let mut new_schema = old_schema.clone();
    new_schema.table = "t2".into();
    crate::generic_pipeline::realtime::apply_generic_ddl_to_caches(
        &mut target_schemas,
        &mut cp,
        &old_lookup,
        &old_cp_key,
        &DdlEventKind::RenameTable,
        Some(&("public".to_string(), "t2".to_string())),
        &new_tgt_res,
        Some(new_schema),
    );
    let new_lookup = generic_table_lookup_key("public", "t2");
    let new_cp_key = CheckpointState::table_key("public", "t2");
    assert!(!target_schemas.contains_key(&old_lookup));
    assert!(target_schemas.contains_key(&new_lookup));
    assert_eq!(target_schemas[&new_lookup].1.name, "t2");
    assert_eq!(target_schemas[&new_lookup].2.name, "t2");
    assert!(!cp.tables.contains_key(&old_cp_key));
    assert_eq!(cp.tables[&new_cp_key].source_table, "t2");
    assert_eq!(cp.tables[&new_cp_key].target_table, "t2");

    // 2. DROP TABLE public.t2 removes entries from both caches
    crate::generic_pipeline::realtime::apply_generic_ddl_to_caches(
        &mut target_schemas,
        &mut cp,
        &new_lookup,
        &new_cp_key,
        &DdlEventKind::DropTable,
        None,
        &new_tgt_res,
        None,
    );
    assert!(!target_schemas.contains_key(&new_lookup));
    assert!(!cp.tables.contains_key(&new_cp_key));
}
