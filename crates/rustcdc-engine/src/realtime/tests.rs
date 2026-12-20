use super::*;
use rustcdc_protocol::CellValue;

#[test]
fn folds_duplicate_primary_keys_in_batch() {
    let mk = |id: i64, val: &str| RowRecord {
        columns: vec!["id".into(), "name".into()],
        values: vec![CellValue::Int(id), CellValue::String(val.into())],
    };
    let events = vec![
        (DmlOp::Insert, mk(1, "v1")),
        (DmlOp::Insert, mk(2, "a")),
        (DmlOp::Update, mk(1, "v2")),
        (DmlOp::Delete, mk(2, "a")),
    ];
    let folded = fold_batch_by_primary_key(events, &["id".into()], UpsertMaterialize::Force);
    assert_eq!(folded.len(), 2);
    // Insert + Update folds into Insert (so target MySQL UPSERT won't miss a brand-new row)
    assert_eq!(folded[0].0, DmlOp::Insert);
    assert_eq!(folded[0].1.values[1], CellValue::String("v2".into()));
    assert_eq!(folded[1].0, DmlOp::Delete);
    assert_eq!(folded[1].1.values[0], CellValue::Int(2));
}

#[test]
fn folds_minimal_partial_updates_without_dropping_untouched_columns() {
    let ins_full = RowRecord {
        columns: vec!["id".into(), "name".into(), "status".into(), "amount".into()],
        values: vec![
            CellValue::Int(10),
            CellValue::String("Bob".into()),
            CellValue::Int(1),
            CellValue::String("100.00".into()),
        ],
    };
    let upd_partial = RowRecord {
        columns: vec!["id".into(), "status".into()],
        values: vec![CellValue::Int(10), CellValue::Int(9)],
    };
    let upd_existing_1 = RowRecord {
        columns: vec!["id".into(), "status".into()],
        values: vec![CellValue::Int(20), CellValue::Int(3)],
    };
    let upd_existing_2 = RowRecord {
        columns: vec!["id".into(), "amount".into()],
        values: vec![CellValue::Int(20), CellValue::String("250.00".into())],
    };

    let folded = fold_batch_by_primary_key(
        vec![
            (DmlOp::Insert, ins_full),
            (DmlOp::Update, upd_existing_1),
            (DmlOp::Update, upd_partial),
            (DmlOp::Update, upd_existing_2),
        ],
        &["id".into()],
        UpsertMaterialize::Force,
    );
    assert_eq!(folded.len(), 2);
    // PK 10: Insert + partial Update -> Insert keeping name='Bob' and amount='100.00'
    assert_eq!(folded[0].0, DmlOp::Insert);
    assert_eq!(folded[0].1.columns, vec!["id", "name", "status", "amount"]);
    assert_eq!(folded[0].1.values[1], CellValue::String("Bob".into()));
    assert_eq!(folded[0].1.values[2], CellValue::Int(9));
    assert_eq!(folded[0].1.values[3], CellValue::String("100.00".into()));
    // PK 20: partial Update + partial Update -> Update with union of modified columns
    assert_eq!(folded[1].0, DmlOp::Update);
    assert_eq!(folded[1].1.columns, vec!["id", "status", "amount"]);
    assert_eq!(folded[1].1.values[1], CellValue::Int(3));
    assert_eq!(folded[1].1.values[2], CellValue::String("250.00".into()));
}

#[test]
fn fold_distinguishes_null_from_empty_string_pk() {
    let row_empty = RowRecord {
        columns: vec!["k".into(), "v".into()],
        values: vec![CellValue::String(String::new()), CellValue::Int(1)],
    };
    let row_null = RowRecord {
        columns: vec!["k".into(), "v".into()],
        values: vec![CellValue::Null, CellValue::Int(2)],
    };
    let folded = fold_batch_by_primary_key(
        vec![(DmlOp::Insert, row_empty), (DmlOp::Insert, row_null)],
        &["k".into()],
        UpsertMaterialize::Force,
    );
    assert_eq!(folded.len(), 2, "NULL and '' primary keys must never collide");
}

#[test]
fn load_best_checkpoint_respects_reset_sentinel_and_clears_stale_wal() {
    let tmp = std::env::temp_dir().join(format!(
        "xsync_reset_wal_test_{}.wal.json",
        uuid::Uuid::new_v4()
    ));
    let store = LocalCheckpointStore::new(&tmp);
    let mut stale = CheckpointState::new(77, 1);
    stale.phase = TaskPhase::Incremental;
    stale.binlog = Some(BinlogPosition {
        file: "mysql-bin.000010".into(),
        pos: 9999,
        gtid_set: Some("uuid:1-99".into()),
    });
    stale.updated_at = Utc::now() - chrono::Duration::seconds(30);
    store.save(&stale).unwrap();
    assert!(tmp.exists());

    let mut sentinel = CheckpointState::new(77, 2);
    sentinel.phase = TaskPhase::Reset;
    sentinel.reset = true;
    sentinel.updated_at = Utc::now();

    let loaded = load_best_checkpoint(&store, 77, 2, Some(sentinel));
    assert_eq!(loaded.phase, TaskPhase::Snapshot);
    assert!(loaded.binlog.is_none());
    assert!(!loaded.reset);
    assert!(!tmp.exists(), "stale local WAL should have been deleted on reset");
}

#[test]
fn load_best_checkpoint_prefers_higher_fencing_token_even_under_clock_skew() {
    let tmp = std::env::temp_dir().join(format!(
        "xsync_fencing_wal_test_{}.wal.json",
        uuid::Uuid::new_v4()
    ));
    let store = LocalCheckpointStore::new(&tmp);
    // Simulate local WAL from an older generation (fencing=5) whose node clock ran +10 minutes fast
    let mut local_old = CheckpointState::new(88, 5);
    local_old.phase = TaskPhase::Incremental;
    local_old.binlog = Some(BinlogPosition {
        file: "mysql-bin.000001".into(),
        pos: 100,
        gtid_set: None,
    });
    local_old.updated_at = Utc::now() + chrono::Duration::minutes(10);
    store.save(&local_old).unwrap();

    // Remote checkpoint from newer failover node (fencing=6) with older wall-clock timestamp
    let mut remote_new = CheckpointState::new(88, 6);
    remote_new.phase = TaskPhase::Incremental;
    remote_new.binlog = Some(BinlogPosition {
        file: "mysql-bin.000002".into(),
        pos: 900,
        gtid_set: None,
    });
    remote_new.updated_at = Utc::now() - chrono::Duration::minutes(5);

    let loaded = load_best_checkpoint(&store, 88, 7, Some(remote_new));
    assert_eq!(loaded.binlog.as_ref().unwrap().file, "mysql-bin.000002");
    assert_eq!(loaded.binlog.as_ref().unwrap().pos, 900);
    assert_eq!(loaded.fencing_token, 7);
    let _ = std::fs::remove_file(&tmp);
}

#[test]
fn load_best_checkpoint_backfills_missing_source_columns_from_same_fencing_wal() {
    let tmp = std::env::temp_dir().join(format!(
        "xsync_same_gen_backfill_test_{}.wal.json",
        uuid::Uuid::new_v4()
    ));
    let store = LocalCheckpointStore::new(&tmp);
    let col = SavedColumnSchema {
        name: "id".into(),
        data_type: "bigint".into(),
        column_type: "bigint".into(),
        nullable: false,
        default_value: None,
        is_primary_key: true,
        pk_ordinal: 1,
        auto_increment: true,
        comment: None,
        char_max_len: None,
        numeric_precision: None,
        numeric_scale: None,
        datetime_precision: None,
        is_unsigned: false,
        is_generated: false,
        is_virtual_generated: false,
    };
    let mut local_cp = CheckpointState::new(91, 5);
    local_cp.phase = TaskPhase::Incremental;
    local_cp.updated_at = Utc::now() - chrono::Duration::seconds(5);
    local_cp.tables.insert(
        "crm_core.a12345".into(),
        TableCheckpointState {
            source_db: "crm_core".into(),
            source_table: "a12345".into(),
            target_db: "ods".into(),
            target_table: "a12345".into(),
            stage: TableStage::Streaming,
            schema_version: 1,
            source_columns: vec![col.clone()],
            source_primary_keys: vec!["id".into()],
            ..Default::default()
        },
    );
    store.save(&local_cp).unwrap();

    // Remote checkpoint from the same fencing_token=5 is newer, but lost source_columns
    let mut remote_cp = CheckpointState::new(91, 5);
    remote_cp.phase = TaskPhase::Incremental;
    remote_cp.updated_at = Utc::now();
    remote_cp.tables.insert(
        "crm_core.a12345".into(),
        TableCheckpointState {
            source_db: "crm_core".into(),
            source_table: "a12345".into(),
            target_db: "ods".into(),
            target_table: "a12345".into(),
            stage: TableStage::Streaming,
            schema_version: 1,
            source_columns: vec![],
            source_primary_keys: vec![],
            ..Default::default()
        },
    );

    let loaded = load_best_checkpoint(&store, 91, 6, Some(remote_cp));
    let tbl = loaded.tables.get("crm_core.a12345").unwrap();
    assert_eq!(tbl.source_columns.len(), 1);
    assert_eq!(tbl.source_columns[0].name, "id");
    assert_eq!(tbl.source_primary_keys, vec!["id".to_string()]);

    // Different fencing_token MUST NOT backfill stale WAL schema
    let mut remote_newer_gen = CheckpointState::new(91, 6);
    remote_newer_gen.phase = TaskPhase::Incremental;
    remote_newer_gen.updated_at = Utc::now();
    remote_newer_gen.tables.insert(
        "crm_core.a12345".into(),
        TableCheckpointState {
            source_db: "crm_core".into(),
            source_table: "a12345".into(),
            target_db: "ods".into(),
            target_table: "a12345".into(),
            stage: TableStage::Streaming,
            schema_version: 1,
            source_columns: vec![],
            source_primary_keys: vec![],
            ..Default::default()
        },
    );
    let loaded_diff_gen = load_best_checkpoint(&store, 91, 7, Some(remote_newer_gen));
    assert!(loaded_diff_gen
        .tables
        .get("crm_core.a12345")
        .unwrap()
        .source_columns
        .is_empty());

    let _ = std::fs::remove_file(&tmp);
}

#[test]
fn verify_legacy_schema_auto_repair_accepts_matching_doris_and_rejects_drifted_or_reordered() {
    let mk_col = |name: &str, raw_type: &str, pk: bool| {
        let mut c = ColumnSchema::from_raw_type(name, raw_type);
        c.is_primary_key = pk;
        c
    };
    let cfg: RealtimeTaskConfig = serde_json::from_value(serde_json::json!({
        "task_type": "whole_db",
        "source": { "engine_type": "mysql", "data_source_id": 1 },
        "target": { "engine_type": "doris", "data_source_id": 2 }
    }))
    .unwrap();
    let adv = EffectiveAdvancedParams::default();

    // Source has non-PK `tenant` before PK `id`, followed by `name`, `amount`
    let src = TableSchema {
        database: "crm_core".into(),
        table: "a12345".into(),
        columns: vec![
            mk_col("tenant", "varchar(32)", false),
            mk_col("id", "bigint", true),
            mk_col("name", "varchar(64)", false),
            mk_col("amount", "bigint", false),
        ],
        primary_keys: vec!["id".into()],
        unique_keys: vec![],
        comment: None,
        table_model: Some("MYSQL".into()),
    };

    // Doris UNIQUE target reorders PK `id` to prefix and appends system metadata column -> SAFE!
    let tgt_ok = TableSchema {
        database: "ods_crm_core".into(),
        table: "a12345".into(),
        columns: vec![
            mk_col("id", "bigint", true),
            mk_col("tenant", "varchar(128)", false),
            mk_col("name", "varchar(256)", false),
            mk_col("amount", "bigint", false),
            mk_col("_rustcdc_ingest_time", "datetime(6)", false),
        ],
        primary_keys: vec!["id".into()],
        unique_keys: vec![],
        comment: None,
        table_model: Some("UNIQUE".into()),
    };
    assert!(verify_legacy_schema_matches_target(
        &src,
        &tgt_ok,
        EngineType::Doris,
        true,
        &cfg,
        &adv,
        None,
    )
    .is_ok());

    // Source added a new column not yet in target -> MUST REJECT!
    let mut src_added = src.clone();
    src_added
        .columns
        .push(mk_col("new_col", "varchar(32)", false));
    let err_added = verify_legacy_schema_matches_target(
        &src_added,
        &tgt_ok,
        EngineType::Doris,
        true,
        &cfg,
        &adv,
        None,
    )
    .unwrap_err();
    assert!(err_added.contains("new_col"));

    // Non-PK columns swapped (`amount` before `name`) -> MUST REJECT!
    let tgt_reordered = TableSchema {
        database: "ods_crm_core".into(),
        table: "a12345".into(),
        columns: vec![
            mk_col("id", "bigint", true),
            mk_col("tenant", "varchar(128)", false),
            mk_col("amount", "bigint", false),
            mk_col("name", "varchar(256)", false),
        ],
        primary_keys: vec!["id".into()],
        unique_keys: vec![],
        comment: None,
        table_model: Some("UNIQUE".into()),
    };
    assert!(verify_legacy_schema_matches_target(
        &src,
        &tgt_reordered,
        EngineType::Doris,
        true,
        &cfg,
        &adv,
        None,
    )
    .is_err());

    // Freshly auto-created target (did not exist before init) -> MUST REJECT!
    assert!(verify_legacy_schema_matches_target(
        &src,
        &tgt_ok,
        EngineType::Doris,
        false,
        &cfg,
        &adv,
        None,
    )
    .is_err());
}

#[test]
fn pending_buffer_drain_and_restore_preserves_order_pos_and_counters() {
    let mut state = PendingBufferState::default();
    let pos1 = BinlogPosition {
        file: "mysql-bin.000001".into(),
        pos: 400,
        gtid_set: None,
    };
    let row1 = RowRecord {
        columns: vec!["id".into()],
        values: vec![CellValue::Int(1)],
    };
    let row2 = RowRecord {
        columns: vec!["id".into()],
        values: vec![CellValue::Int(2)],
    };
    state.push_event("db.t1".into(), DmlOp::Insert, row1.clone(), 1000);
    state.latest_pos = Some(pos1.clone());

    let DrainedFlushBatch {
        tables: drained,
        pos: drained_pos,
        oldest_read_ts_ms: drained_ts,
    } = state.drain_for_flush();
    assert!(state.is_empty());
    assert_eq!(drained_pos.as_ref().unwrap().pos, 400);
    assert_eq!(drained_ts, Some(1000));

    // Newer event arrives concurrently while flush fails
    state.push_event("db.t1".into(), DmlOp::Insert, row2.clone(), 2000);
    let failed: Vec<_> = drained.into_iter().collect();
    state.restore_failed(failed, drained_pos, drained_ts);

    assert_eq!(state.total_rows, 2);
    assert_eq!(state.oldest_read_ts_ms, Some(1000));
    assert_eq!(state.latest_pos.as_ref().unwrap().pos, 400);
    let evs = &state.tables.get("db.t1").unwrap().events;
    assert_eq!(evs[0].1.values[0], CellValue::Int(1));
    assert_eq!(evs[1].1.values[0], CellValue::Int(2));
}

#[test]
fn build_doris_watermark_where_bounds_upper_and_handles_date_vs_datetime() {
    let w_dt = build_doris_watermark_where(
        "updated_at",
        Some("2026-12-05 10:00:00"),
        Some("2026-12-05 10:05:00"),
        Some("2026-12-05 09:59:58"),
        5,
        Some("status = 1"),
    )
    .unwrap();
    assert!(w_dt.contains("DATE_SUB('2026-12-05 10:00:00', INTERVAL 5 SECOND)"));
    assert!(w_dt.contains("`updated_at` > '2026-12-05 09:59:58'"));
    assert!(w_dt.contains("`updated_at` <= '2026-12-05 10:05:00'"));
    assert!(w_dt.contains("(status = 1)"));

    let w_date = build_doris_watermark_where(
        "dt",
        Some("2026-12-05"),
        Some("2026-12-05"),
        None,
        0,
        None,
    )
    .unwrap();
    assert!(w_date.contains("`dt` >= '2026-12-05'"));
    assert!(w_date.contains("`dt` <= '2026-12-05'"));
}

#[test]
fn safe_global_binlog_pos_pins_at_active_dynamic_snapshot_low_watermark() {
    let committed = BinlogPosition {
        file: "mysql-bin.000002".into(),
        pos: 5000,
        gtid_set: None,
    };
    let pin = BinlogPosition {
        file: "mysql-bin.000001".into(),
        pos: 1200,
        gtid_set: None,
    };
    let mut wms = HashMap::new();
    wms.insert("db.new_tbl".into(), pin.clone());
    let safe = compute_safe_global_binlog_pos(&committed, &wms);
    assert_eq!(safe, pin);

    wms.clear();
    let released = compute_safe_global_binlog_pos(&committed, &wms);
    assert_eq!(released, committed);
}

#[test]
fn realtime_row_filter_handles_all_four_update_transitions() {
    let rf = RowFilterExpr::parse("active = 1").unwrap();
    let r_in = RowRecord {
        columns: vec!["id".into(), "active".into()],
        values: vec![CellValue::Int(1), CellValue::Int(1)],
    };
    let r_out = RowRecord {
        columns: vec!["id".into(), "active".into()],
        values: vec![CellValue::Int(1), CellValue::Int(2)],
    };
    // 1. Enter filter (0/2 -> 1) => Insert
    let enter = apply_realtime_row_filter(&rf, DmlOp::Update, r_in.clone(), Some(r_out.clone()), "db.t")
        .unwrap()
        .unwrap();
    assert_eq!(enter.0, DmlOp::Insert);
    // 2. Leave filter (1 -> 2) => Delete before_row
    let leave = apply_realtime_row_filter(&rf, DmlOp::Update, r_out.clone(), Some(r_in.clone()), "db.t")
        .unwrap()
        .unwrap();
    assert_eq!(leave.0, DmlOp::Delete);
    // 3. Stay in (1 -> 1) => Update
    let stay_in = apply_realtime_row_filter(&rf, DmlOp::Update, r_in.clone(), Some(r_in.clone()), "db.t")
        .unwrap()
        .unwrap();
    assert_eq!(stay_in.0, DmlOp::Update);
    // 4. Stay out (2 -> 2) => Drop
    let stay_out = apply_realtime_row_filter(&rf, DmlOp::Update, r_out.clone(), Some(r_out), "db.t")
        .unwrap();
    assert!(stay_out.is_none());
}

#[test]
fn deterministic_eo_label_is_stable_across_restarts() {
    let pos = BinlogPosition {
        file: "mysql-bin.000004".into(),
        pos: 8192,
        gtid_set: Some("uuid:1-42".into()),
    };
    let a = deterministic_eo_label(9, 10, "shop_0", "orders_0", "ods", "orders_all", Some(&pos), 0);
    let b = deterministic_eo_label(9, 10, "shop_0", "orders_0", "ods", "orders_all", Some(&pos), 0);
    let c = deterministic_eo_label(9, 10, "shop_0", "orders_0", "ods", "orders_all", Some(&pos), 1);
    let diff_tbl = deterministic_eo_label(9, 10, "shop_0", "orders_1", "ods", "orders_all", Some(&pos), 0);
    let diff_ds = deterministic_eo_label(9, 20, "shop_0", "orders_0", "ods", "orders_all", Some(&pos), 0);
    assert_eq!(a, b);
    assert_ne!(a, c);
    assert_ne!(a, diff_tbl, "multi-table merge MUST NOT collide on 2PC label");
    assert_ne!(a, diff_ds, "multi-source shard merge MUST NOT collide on 2PC label");
    assert!(a.len() <= 128);
}

#[test]
fn tx_dedup_uses_exact_tx_gtid_and_never_drops_new_tx_after_heartbeat() {
    let committed = BinlogPosition {
        file: "mysql-bin.000010".into(),
        pos: 5000,
        gtid_set: Some("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-100".into()),
    };
    // Already committed transaction gno=100 -> skipped
    let old_tx_pos = BinlogPosition {
        file: "mysql-bin.000010".into(),
        pos: 5000,
        gtid_set: Some("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-100".into()),
    };
    assert!(is_tx_already_committed(
        Some(&("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa".into(), 100)),
        &old_tx_pos,
        &committed
    ));
    // Brand-new transaction gno=101 right after heartbeat/AddTables -> MUST NOT be dropped!
    let new_tx_pos = BinlogPosition {
        file: "mysql-bin.000010".into(),
        pos: 5300,
        gtid_set: Some("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-101".into()),
    };
    assert!(!is_tx_already_committed(
        Some(&("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa".into(), 101)),
        &new_tx_pos,
        &committed
    ));
    // Non-GTID file/pos comparison across .999999 -> .1000000 rollover
    let comm_file = BinlogPosition {
        file: "mysql-bin.999999".into(),
        pos: 8000,
        gtid_set: None,
    };
    let next_file = BinlogPosition {
        file: "mysql-bin.1000000".into(),
        pos: 200,
        gtid_set: None,
    };
    assert!(!is_tx_already_committed(None, &next_file, &comm_file));
    assert!(is_tx_already_committed(None, &comm_file, &next_file));
}

#[test]
fn deferred_watermark_filter_drops_lagged_events_and_advances_committed_pos() {
    let snap_low_wm = BinlogPosition {
        file: "mysql-bin.000010".into(),
        pos: 5000,
        gtid_set: Some("u1:1-100".into()),
    };
    let lagged_pos = BinlogPosition {
        file: "mysql-bin.000009".into(),
        pos: 900,
        gtid_set: Some("u1:1-80".into()),
    };
    let fresh_pos = BinlogPosition {
        file: "mysql-bin.000010".into(),
        pos: 5400,
        gtid_set: Some("u1:1-101".into()),
    };
    let r_old = RowRecord {
        columns: vec!["id".into(), "v".into()],
        values: vec![CellValue::Int(1), CellValue::String("stale".into())],
    };
    let r_new = RowRecord {
        columns: vec!["id".into(), "v".into()],
        values: vec![CellValue::Int(1), CellValue::String("fresh".into())],
    };
    let kept = filter_deferred_after_watermark(
        vec![
            (Some(("u1".into(), 80)), Some(lagged_pos.clone()), DmlOp::Update, r_old),
            (Some(("u1".into(), 101)), Some(fresh_pos.clone()), DmlOp::Update, r_new),
        ],
        &snap_low_wm,
    );
    assert_eq!(kept.len(), 1);
    assert_eq!(kept[0].1.values[1], CellValue::String("fresh".into()));

    // When live stream is still lagged behind snap_low_wm, committed_pos must pin at snap_low_wm
    assert_eq!(
        advance_committed_pos_with_watermark(Some(lagged_pos), snap_low_wm.clone()),
        snap_low_wm
    );
    // Once live stream passed snap_low_wm, committed_pos advances to latest_pos
    assert_eq!(
        advance_committed_pos_with_watermark(Some(fresh_pos.clone()), snap_low_wm),
        fresh_pos
    );
}

#[test]
fn catchup_server_id_differs_across_multi_source_shards() {
    let s1 = derive_catchup_server_id(42, 101);
    let s2 = derive_catchup_server_id(42, 102);
    assert!((900_000..999_000).contains(&s1));
    assert!((900_000..999_000).contains(&s2));
    assert_ne!(s1, s2);
}

#[test]
fn doris_2pc_visible_check_and_non_ignorable_errors() {
    assert!(!is_doris_2pc_already_committed_error(
        "transaction 123 is not visible yet"
    ));
    assert!(!is_doris_2pc_already_committed_error(
        "transaction failed to become visible"
    ));
    assert!(is_doris_2pc_already_committed_error(
        "transaction 123 is already visible"
    ));
    assert!(is_non_ignorable_write_error(
        "FENCING_CONFLICT: lease expired"
    ));
    assert!(is_non_ignorable_write_error(
        "FATAL_POLICY_ERROR: UNIQUE_MOR rejected"
    ));
    assert!(!is_non_ignorable_write_error("Data truncated for column x"));
}

#[test]
fn transport_and_transient_errors_are_never_ignorable() {
    for err in [
        "transient timeout",
        "HTTP 503 Service Unavailable",
        "HTTP 502 Bad Gateway",
        "HTTP 504 Gateway Timeout",
        "error sending request for url (http://10.0.0.2:8040): connection reset by peer",
        "Lost connection to MySQL server during query",
        "MySQL server has gone away",
        "Deadlock found when trying to get lock; try restarting transaction",
        "Lock wait timeout exceeded",
        "broken pipe",
        "unexpected EOF while reading response",
        "too many versions for tablet",
        "Publish Timeout on txn 123",
        "Access denied for user 'sync'",
        "The MySQL server is running with the --read-only option",
        "TLS handshake failed: invalid peer certificate",
        "failed to lookup address information",
    ] {
        assert!(
            is_non_ignorable_write_error(err),
            "expected non-ignorable transport/infra error: {err}"
        );
    }
    for row_err in [
        "Data truncated for column 'amount' at row 1",
        "Incorrect integer value: 'abc' for column 'age'",
        "Out of range value for column 'score'",
        "Column 'name' cannot be null",
        "Duplicate entry '42' for key 'PRIMARY'",
        "E11000 duplicate key error collection: app.orders",
        "mapper_parsing_exception: failed to parse field [price]",
        "invalid input syntax for type integer: \"foo\"",
    ] {
        assert!(
            !is_non_ignorable_write_error(row_err),
            "row-level data error should remain ignorable/isolatable: {row_err}"
        );
    }
}

#[test]
fn fatal_realtime_error_classifies_mysql_privilege_and_auth_failures() {
    assert!(is_fatal_realtime_error(
        "StartupMode::Timestamp requires SHOW BINARY LOGS privilege: Server error: `ERROR 42000 (1227): Access denied; you need (at least one of) the SUPER, REPLICATION CLIENT privilege(s) for this operation'"
    ));
    assert!(is_fatal_realtime_error(
        "Server error: `ERROR 28000 (1045): Access denied for user 'sync'@'10.0.0.1' (using password: YES)'"
    ));
    assert!(is_fatal_realtime_error(
        "Server error: `ERROR 42000 (1044): Access denied for user 'sync'@'%' to database 'app'`"
    ));
    assert!(is_fatal_realtime_error(
        "Server error: `ERROR 42000 (1142): SELECT command denied to user 'sync'@'%' for table 'orders'`"
    ));
    assert!(is_fatal_realtime_error(
        "SHOW BINARY LOG STATUS / SHOW MASTER STATUS returned empty (log_bin may be OFF)"
    ));
    assert!(is_fatal_realtime_error("FATAL_POLICY_ERROR: invalid regex"));

    // Transient network/server errors MUST remain retryable
    assert!(!is_fatal_realtime_error("Connection refused (os error 111)"));
    assert!(!is_fatal_realtime_error("MySQL server has gone away"));
    assert!(!is_fatal_realtime_error("Stream Load HTTP 503 Service Unavailable"));
}

