use super::*;
use rustcdc_protocol::CellValue;
use std::collections::BTreeMap;

#[tokio::test]
async fn dynamic_command_ack_never_loses_wakeup_when_completed_before_wait() {
    let ack = DynamicCommandAck::new(2);
    ack.complete();
    ack.complete();
    tokio::time::timeout(Duration::from_secs(1), ack.wait())
        .await
        .expect("DynamicCommandAck::wait must return immediately without lost wakeup");
}

#[test]
fn row_skip_snapshot_skips_only_committed_gtid_and_never_drops_next_tx() {
    let mut snap = RowSkipSnapshot::default();
    let committed_101 = BinlogPosition {
        file: "mysql-bin.000010".into(),
        pos: 5000,
        gtid_set: Some("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-101".into()),
    };
    snap.committed_positions
        .insert("app.orders".into(), committed_101.clone());
    snap.deferred_cutoffs
        .insert("app.items".into(), committed_101.clone());
    snap.paused_tables.insert("app.paused_tbl".into());
    snap.catching_up_tables.insert("app.recover_tbl".into());

    // Pre-commit RowsEvent carries `self.position` (still `1-101` before XidEvent merges 102!)
    // PLUS exact `tx_gtid = Some(("aaaa...", 102))`: MUST NOT be skipped!
    assert!(
        !snap.should_skip_row(
            "app.orders",
            &committed_101,
            Some(&("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa".into(), 102)),
        ),
        "new GTID tx 102 must NEVER be skipped even when pre-commit pos.gtid_set equals committed_pos"
    );
    assert!(
        !snap.should_skip_row(
            "app.items",
            &committed_101,
            Some(&("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa".into(), 102)),
        ),
        "new GTID tx 102 must NEVER be skipped against deferred_cutoff_watermarks"
    );

    // Replaying already-committed tx 101 IS skipped!
    assert!(snap.should_skip_row(
        "app.orders",
        &committed_101,
        Some(&("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa".into(), 101)),
    ));
    assert!(snap.should_skip_row(
        "app.items",
        &committed_101,
        Some(&("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa".into(), 101)),
    ));

    // Isolated & catching-up tables are ALWAYS skipped deterministically (no try_lock fallthrough)
    assert!(snap.should_skip_row(
        "app.paused_tbl",
        &committed_101,
        Some(&("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa".into(), 102)),
    ));
    assert!(snap.should_skip_row(
        "app.recover_tbl",
        &committed_101,
        Some(&("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa".into(), 102)),
    ));
}

#[test]
fn append_snapshot_handoff_allows_quiet_exact_pos_and_blocks_concurrent_overlap_without_optin() {
    let p1 = BinlogPosition {
        file: "mysql-bin.000001".into(),
        pos: 1000,
        gtid_set: Some("u1:1-10".into()),
    };
    let p2 = BinlogPosition {
        file: "mysql-bin.000001".into(),
        pos: 2000,
        gtid_set: Some("u1:1-15".into()),
    };

    // 1. Quiet snapshot (low_wm == high_wm) -> exact duplicate-free handoff at high_wm
    assert_eq!(
        resolve_append_snapshot_committed_pos(true, false, Some(&p1), Some(&p1), "db.t")
            .unwrap(),
        Some(p1.clone())
    );
    // 2. Concurrent writes (low_wm != high_wm) without opt-in -> FATAL_POLICY_ERROR
    let err = resolve_append_snapshot_committed_pos(true, false, Some(&p1), Some(&p2), "db.t")
        .unwrap_err();
    assert!(err.to_string().contains(FATAL_POLICY_PREFIX));
    // 3. Explicit opt-in -> pins committed_pos at low_wm
    assert_eq!(
        resolve_append_snapshot_committed_pos(true, true, Some(&p1), Some(&p2), "db.t")
            .unwrap(),
        Some(p1.clone())
    );
    // 4. Idempotent Upsert/Unique table -> unaffected
    assert_eq!(
        resolve_append_snapshot_committed_pos(false, false, Some(&p1), Some(&p2), "db.t")
            .unwrap(),
        None
    );
}

#[test]
fn doris_watermark_sniffing_distinguishes_dates_from_negative_and_uuid_values() {
    assert!(is_iso_date_literal("2026-12-06"));
    assert!(!is_iso_date_literal("-100"));
    assert!(!is_iso_date_literal("550e8400-e29b-41d4-a716-446655440000"));
    assert!(is_iso_datetime_literal("2026-12-06 10:20:30"));
    assert!(is_iso_datetime_literal("2026-12-06T10:20:30.123"));
    assert!(!is_iso_datetime_literal("-100:200"));

    // Negative integer watermark must use `>` (NOT `>=`)
    let w_neg = build_doris_watermark_where("seq", Some("-100"), Some("-50"), None, 0, None)
        .unwrap();
    assert!(w_neg.contains("`seq` > '-100'"));
    assert!(!w_neg.contains("`seq` >= '-100'"));

    // UUID watermark must use `>` (NOT `>=`)
    let w_uuid = build_doris_watermark_where(
        "uid",
        Some("550e8400-e29b-41d4-a716-446655440000"),
        Some("660e8400-e29b-41d4-a716-446655440000"),
        None,
        0,
        None,
    )
    .unwrap();
    assert!(w_uuid.contains("`uid` > '550e8400-e29b-41d4-a716-446655440000'"));

    // DATETIME on idempotent target with lookback=0 uses `>=` so same-second commits aren't dropped
    let w_dt = build_doris_watermark_where_with_options(
        "updated_at",
        Some("2026-12-06 10:20:30"),
        Some("2026-12-06 10:20:30"),
        None,
        0,
        None,
        true,
    )
    .unwrap();
    assert!(w_dt.contains("`updated_at` >= '2026-12-06 10:20:30'"));
}

#[test]
fn realtime_reconcile_pairs_build_metadata_target_where_for_merged_shards() {
    let mk_meta = |sdb: &str, stbl: &str| TableRuntimeMeta {
        source_db: sdb.into(),
        source_table: stbl.into(),
        target_db: "ods".into(),
        target_table: "orders_all".into(),
        source_schema: TableSchema {
            database: sdb.into(),
            table: stbl.into(),
            columns: vec![],
            primary_keys: vec!["id".into()],
            unique_keys: vec![],
            comment: None,
            table_model: None,
        },
        target_schema: TableSchema {
            database: "ods".into(),
            table: "orders_all".into(),
            columns: vec![],
            primary_keys: vec!["id".into()],
            unique_keys: vec![],
            comment: None,
            table_model: None,
        },
        target_is_unique: true,
        override_cfg: None,
        effective_field_mappings: vec![],
        row_filter: None,
        last_ddl_pos: None,
    };
    let mut cfg: RealtimeTaskConfig = serde_json::from_value(serde_json::json!({
        "task_type": "whole_db",
        "source": { "engine_type": "mysql", "data_source_id": 10 },
        "target": { "engine_type": "doris", "data_source_id": 2 }
    }))
    .unwrap();
    cfg.source.extra_data_source_ids = vec![20];
    cfg.target.system_metadata.enabled = true;
    cfg.target.system_metadata.include_source_ds_id = true;
    cfg.target.system_metadata.include_source_db = true;
    cfg.target.system_metadata.include_source_table = true;

    let metas = vec![mk_meta("shop_0", "orders_0"), mk_meta("shop_1", "orders_1")];
    let pairs = build_realtime_reconcile_pairs(10, EngineType::Doris, &metas, &cfg);
    assert_eq!(pairs.len(), 2);
    assert_eq!(
        pairs[0].target_where_clause.as_deref(),
        Some("`__src_ds_id__` = 10 AND `__src_db__` = 'shop_0' AND `__src_table__` = 'orders_0'")
    );
    assert_eq!(
        pairs[1].target_where_clause.as_deref(),
        Some("`__src_ds_id__` = 10 AND `__src_db__` = 'shop_1' AND `__src_table__` = 'orders_1'")
    );
}

#[tokio::test]
async fn doris_2pc_recovery_respects_persisted_committed_any_and_aborts_siblings_before_clear() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    // Spawn lightweight local HTTP server simulating Doris FE 2PC endpoint:
    // - Returns "transaction not found" on commit attempts
    // - Records every abort/commit request line + header
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let seen_reqs: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let seen_srv = seen_reqs.clone();
    let srv = tokio::spawn(async move {
        for _ in 0..3 {
            let Ok((mut sock, _)) = listener.accept().await else {
                break;
            };
            let mut buf = [0u8; 4096];
            let n = sock.read(&mut buf).await.unwrap_or(0);
            let req_text = String::from_utf8_lossy(&buf[..n]).to_string();
            seen_srv.lock().await.push(req_text.clone());
            let body = r#"{"status":"Fail","msg":"transaction 2002 not found"}"#;
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            let _ = sock.write_all(resp.as_bytes()).await;
            let _ = sock.shutdown().await;
        }
    });

    let doris_ds = DataSourceSpec {
        id: 2,
        name: "doris_mock".into(),
        engine_type: EngineType::Doris,
        protocol: Some("doris".into()),
        host: "127.0.0.1".into(),
        port: addr.port(),
        http_port: Some(addr.port()),
        database: "ods".into(),
        username: "root".into(),
        password: "".into(),
        verify_ssl: false,
        extra_config: BTreeMap::new(),
    };
    let adv = EffectiveAdvancedParams::default();
    let loader = DorisStreamLoader::new(doris_ds.clone(), &adv).unwrap();
    let sql = DorisSqlClient::connect(&doris_ds, &adv).unwrap();
    let sink = RealtimeSinkClient::Doris { loader, sql };
    let dir = tempfile::tempdir().unwrap();
    let wal = LocalCheckpointStore::new(dir.path().join("task_2pc.wal.json"));
    let persist_lock = Arc::new(Mutex::new(()));

    // Case 1: slice 0 already committed before crash (`pending_2pc_committed_any = true`),
    // slice 1 expired ("not found") -> MUST return Err and preserve pending_2pc_txns (NO silent drop!).
    let mut cp1 = CheckpointState::new(501, 1);
    cp1.pending_2pc_committed_any = true;
    cp1.pending_2pc_txns.push(Pending2PcTxn {
        target_db: "ods".into(),
        target_table: "orders".into(),
        txn_id: 0,
        label: "lbl_slice_1".into(),
        source_key: None,
        ..Default::default()
    });
    let cp1_arc = Arc::new(Mutex::new(cp1));
    let err1 = recover_pending_doris_2pc(
        501,
        &sink,
        &cp1_arc,
        &persist_lock,
        &wal,
        None,
        None,
    )
    .await
    .unwrap_err();
    assert!(err1.to_string().contains("committed_any=true"));
    assert_eq!(cp1_arc.lock().await.pending_2pc_txns.len(), 1);

    // Case 2: NO slice committed (`pending_2pc_committed_any = false`), first txn expired ("not found")
    // -> MUST explicitly ABORT sibling txn #2 before clearing pending_2pc_txns and returning Ok(())!
    let mut cp2 = CheckpointState::new(502, 1);
    cp2.pending_2pc_committed_any = false;
    cp2.pending_2pc_txns.push(Pending2PcTxn {
        target_db: "ods".into(),
        target_table: "orders".into(),
        txn_id: 2002,
        label: "lbl_a".into(),
        source_key: None,
        ..Default::default()
    });
    cp2.pending_2pc_txns.push(Pending2PcTxn {
        target_db: "ods".into(),
        target_table: "orders".into(),
        txn_id: 0,
        label: "lbl_b".into(),
        source_key: None,
        ..Default::default()
    });
    let cp2_arc = Arc::new(Mutex::new(cp2));
    recover_pending_doris_2pc(502, &sink, &cp2_arc, &persist_lock, &wal, None, None)
        .await
        .unwrap();
    assert!(cp2_arc.lock().await.pending_2pc_txns.is_empty());
    assert!(!cp2_arc.lock().await.pending_2pc_committed_any);

    let _ = srv.await;
    let reqs = seen_reqs.lock().await;
    assert_eq!(reqs.len(), 3, "expected 1 commit (case 1) + 1 commit + 1 sibling abort (case 2)");
    assert!(
        reqs[0].contains("/api/ods/orders/_stream_load_2pc"),
        "label-based 2PC must include target_table in URL, got: {}",
        reqs[0]
    );
    assert!(
        reqs[2].to_ascii_lowercase().contains("txn_operation: abort")
            && reqs[2].contains("/api/ods/orders/_stream_load_2pc"),
        "sibling txn must be explicitly aborted via table endpoint before clearing, got: {}",
        reqs[2]
    );
}

#[tokio::test]
async fn recover_pending_2pc_clamps_binlog_against_snapshotting_table_when_buffers_none() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let srv = tokio::spawn(async move {
        let (mut sock, _) = listener.accept().await.unwrap();
        let mut buf = [0u8; 4096];
        let _ = sock.read(&mut buf).await;
        let body = r#"{"status":"Success","msg":"commit ok"}"#;
        let resp = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            body.len(),
            body
        );
        let _ = sock.write_all(resp.as_bytes()).await;
    });

    let doris_ds = DataSourceSpec {
        id: 2,
        name: "doris".into(),
        engine_type: EngineType::Doris,
        protocol: Some("http".into()),
        host: "127.0.0.1".into(),
        port: 9030,
        http_port: Some(addr.port()),
        database: "ods".into(),
        username: "root".into(),
        password: "".into(),
        verify_ssl: false,
        extra_config: BTreeMap::new(),
    };
    let adv = EffectiveAdvancedParams::default();
    let loader = DorisStreamLoader::new(doris_ds.clone(), &adv).unwrap();
    let sql = DorisSqlClient::connect(&doris_ds, &adv).unwrap();
    let sink = RealtimeSinkClient::Doris { loader, sql };

    let dir = tempfile::tempdir().unwrap();
    let wal = LocalCheckpointStore::new(dir.path().join("task_clamp.wal.json"));
    let persist_lock = Arc::new(Mutex::new(()));

    let snap_pin = BinlogPosition {
        file: "mysql-bin.000009".into(),
        pos: 1000,
        gtid_set: None,
    };
    let target_2pc_pos = BinlogPosition {
        file: "mysql-bin.000010".into(),
        pos: 9000,
        gtid_set: None,
    };
    let mut cp = CheckpointState::new(601, 2);
    cp.binlog = Some(snap_pin.clone());
    cp.pending_2pc_target_pos = Some(target_2pc_pos.clone());
    cp.pending_2pc_txns.push(Pending2PcTxn {
        target_db: "ods".into(),
        target_table: "orders".into(),
        txn_id: 777,
        label: "lbl_orders".into(),
        source_key: Some("app.orders".into()),
        ..Default::default()
    });
    cp.tables.insert(
        "app.orders".into(),
        TableCheckpointState {
            source_db: "app".into(),
            source_table: "orders".into(),
            target_db: "ods".into(),
            target_table: "orders".into(),
            stage: TableStage::Streaming,
            ..Default::default()
        },
    );
    // Interrupted dynamic AddTables/Resnapshot table pinned at an earlier low watermark
    cp.tables.insert(
        "app.new_table".into(),
        TableCheckpointState {
            source_db: "app".into(),
            source_table: "new_table".into(),
            target_db: "ods".into(),
            target_table: "new_table".into(),
            stage: TableStage::Snapshotting,
            snapshot_low_watermark: Some(snap_pin.clone()),
            ..Default::default()
        },
    );
    // Recovering table (Pass 2 RecoverTable) must NOT act as Snapshotting
    cp.tables.insert(
        "app.rec_table".into(),
        TableCheckpointState {
            source_db: "app".into(),
            source_table: "rec_table".into(),
            target_db: "ods".into(),
            target_table: "rec_table".into(),
            stage: TableStage::Recovering,
            snapshot_low_watermark: Some(BinlogPosition {
                file: "mysql-bin.000001".into(),
                pos: 4,
                gtid_set: None,
            }),
            ..Default::default()
        },
    );

    let cp_arc = Arc::new(Mutex::new(cp));
    recover_pending_doris_2pc(601, &sink, &cp_arc, &persist_lock, &wal, None, None)
        .await
        .unwrap();
    let _ = srv.await;

    let after = cp_arc.lock().await;
    assert!(after.pending_2pc_txns.is_empty());
    assert_eq!(
        after.binlog.as_ref(),
        Some(&snap_pin),
        "2PC startup recovery with buffers=None MUST clamp cp.binlog to Snapshotting table's low watermark"
    );
    assert_eq!(
        after.tables.get("app.orders").and_then(|t| t.committed_pos.as_ref()),
        Some(&target_2pc_pos),
        "2PC recovery should advance recovered Streaming table's committed_pos"
    );
}

#[tokio::test]
async fn persist_checkpoint_strict_propagates_remote_500_while_non_strict_preserves_local_wal() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let srv = tokio::spawn(async move {
        // Serve up to 6 requests (3 attempts for non-strict + 3 attempts for strict)
        for _ in 0..6 {
            let Ok((mut sock, _)) = listener.accept().await else {
                break;
            };
            let mut buf = [0u8; 4096];
            let _ = sock.read(&mut buf).await;
            let resp = "HTTP/1.1 500 Internal Server Error\r\nContent-Length: 4\r\nConnection: close\r\n\r\nfail";
            let _ = sock.write_all(resp.as_bytes()).await;
        }
    });

    let api = ControlPlaneClient::new(
        format!("http://{}", addr),
        "nk".into(),
        "ns".into(),
    )
    .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let wal = LocalCheckpointStore::new(dir.path().join("strict.wal.json"));
    let persist_lock = Arc::new(Mutex::new(()));
    let cp = Arc::new(Mutex::new(CheckpointState::new(700, 1)));

    // Non-strict swallows transient 500 after saving local WAL
    persist_checkpoint_locked(&cp, &persist_lock, &wal, Some(&api))
        .await
        .unwrap();
    assert!(wal.load().unwrap().is_some());

    // Strict mode MUST fail closed on remote 500 (required before 2PC commit decision)
    let err = persist_checkpoint_strict(&cp, &persist_lock, &wal, Some(&api))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("strict mode"));
    srv.abort();
}

#[test]
fn shared_metrics_fresh_probes_live_backlog_heartbeat_clear_and_inc_throughput_reset() {
    let m = SharedMetrics::new(10_000);
    let mut cp = CheckpointState::new(1, 1);
    cp.phase = TaskPhase::Snapshot;

    // Simulate 30k rows/s snapshot burst before switching to incremental
    m.rows_written.store(300_000, Ordering::Relaxed);
    m.bytes_written.store(300_000_000, Ordering::Relaxed);
    let _ = m.build_telemetry_at(10_000, 1_700_000_010_000, "running_snapshot", &cp, 0);

    // Transition to incremental MUST reset throughput window so snapshot rows don't contaminate Phase 2
    m.mark_incremental_started();
    cp.phase = TaskPhase::Incremental;
    // Anchor incremental window at mono=20_000 by writing 100 rows over 10s => 10 rows/s (not 30k!)
    {
        let mut g = m.telemetry.lock().unwrap();
        g.throughput.reset();
        g.throughput.record(20_000, 300_000, 300_000_000, 0);
    }
    m.rows_written.store(300_100, Ordering::Relaxed);
    m.bytes_written.store(300_100_000, Ordering::Relaxed);

    let master_p1 = BinlogPosition {
        file: "mysql-bin.000100".into(),
        pos: 1_500_000_000,
        gtid_set: None,
    };
    let master_p2 = BinlogPosition {
        file: "mysql-bin.000100".into(),
        pos: 1_510_000_000,
        gtid_set: None,
    };

    // t=20s: Probe #1 -> 1.5 GB backlog, read_bytes=0
    m.binlog_read_bytes.store(1_000_000, Ordering::Relaxed);
    m.record_source_event(1_699_998_020_000, 1_700_000_020_000); // 2000s lag
    m.record_backlog_probe_at(20_000, Some((1_500_000_000, master_p1)), 1_000_000);
    let (t1, _, _) = m.build_telemetry_at(20_000, 1_700_000_020_000, "running_incremental", &cp, 2_000_000);
    assert_eq!(t1.binlog_backlog_bytes, Some(1_500_000_000));

    // t=25s: Non-probe tick (must NOT feed duplicate 1.5 GB plateau into OLS!)
    m.binlog_read_bytes.store(56_000_000, Ordering::Relaxed);
    let _ = m.build_telemetry_at(25_000, 1_700_000_025_000, "running_incremental", &cp, 1_995_000);

    // t=30s: Probe #2 -> 1.4 GB backlog after reading 110 MB in 10s (consume=11 MB/s, net drain=10 MB/s, produce=1 MB/s)
    m.binlog_read_bytes.store(111_000_000, Ordering::Relaxed);
    m.record_backlog_probe_at(30_000, Some((1_400_000_000, master_p2.clone())), 111_000_000);
    let (t2, _, _) = m.build_telemetry_at(30_000, 1_700_000_030_000, "running_incremental", &cp, 1_990_000);
    assert!((t2.rows_per_sec - 10.0).abs() < 0.5, "got rps={}", t2.rows_per_sec);

    // t=35s: Non-probe tick after reading another 55 MB in 5s (span=15s unlocks estimate!).
    // Live backlog interpolates smoothly: 1.4 GB + 1 MB/s*5s - 55 MB = 1.35 GB!
    m.binlog_read_bytes.store(166_000_000, Ordering::Relaxed);
    let (t3, _, _) = m.build_telemetry_at(35_000, 1_700_000_035_000, "running_incremental", &cp, 1_985_000);
    assert_eq!(t3.lag_trend.as_deref(), Some("draining"));
    assert_eq!(t3.binlog_backlog_bytes, Some(1_350_000_000));
    // Net drain from real probes = 10 MB/s => byte_eta = 135s (not flattened by stale duplicates!)
    let eta = t3.catchup_eta_secs.unwrap();
    assert!((130..=180).contains(&eta), "expected ~135-169s, got {}s", eta);

    // Heartbeat at pos >= master_p2 immediately clears stale backlog & lag -> caught_up!
    let eof_pos = BinlogPosition {
        file: "mysql-bin.000100".into(),
        pos: 1_510_000_000,
        gtid_set: None,
    };
    m.record_binlog_heartbeat(1_700_000_040_000, &eof_pos);
    assert_eq!(m.business_lag_ms.load(Ordering::Relaxed), 0);
    let (t4, _, _) = m.build_telemetry_at(40_000, 1_700_000_040_000, "running_incremental", &cp, 0);
    assert_eq!(t4.binlog_backlog_bytes, Some(0));
    assert_eq!(t4.lag_trend.as_deref(), Some("caught_up"));
    assert_eq!(t4.catchup_eta_secs, Some(0));
}

#[test]
fn doris_slice_planner_merges_full_interleaved_dml_and_splits_partial_mow_updates() {
    let full_cols = vec!["id".to_string(), "name".to_string(), "status".to_string()];
    let partial_cols = vec!["id".to_string(), "status".to_string()];
    let full_vals = vec![CellValue::Int(1), CellValue::String("a".into()), CellValue::Int(1)];
    let part_vals = vec![CellValue::Int(1), CellValue::Int(2)];

    // 1. Interleaved full-column Insert / Update / Delete MUST merge into ONE Stream Load slice!
    let interleaved_full = vec![
        DorisBatchRowRef { columns: &full_cols, values: &full_vals, op: DmlOp::Insert },
        DorisBatchRowRef { columns: &full_cols, values: &full_vals, op: DmlOp::Update },
        DorisBatchRowRef { columns: &full_cols, values: &full_vals, op: DmlOp::Insert },
        DorisBatchRowRef { columns: &full_cols, values: &full_vals, op: DmlOp::Delete },
        DorisBatchRowRef { columns: &full_cols, values: &full_vals, op: DmlOp::Update },
    ];
    assert_eq!(
        plan_doris_stream_load_slices(&interleaved_full, true, 3),
        vec![(0, 5, false)]
    );

    // 2. Partial-column Update/Delete on MoW splits cleanly from full Insert and partial Insert
    let mixed = vec![
        DorisBatchRowRef { columns: &full_cols, values: &full_vals, op: DmlOp::Insert },
        DorisBatchRowRef { columns: &partial_cols, values: &part_vals, op: DmlOp::Insert },
        DorisBatchRowRef { columns: &partial_cols, values: &part_vals, op: DmlOp::Update },
        DorisBatchRowRef { columns: &partial_cols, values: &part_vals, op: DmlOp::Delete },
        DorisBatchRowRef { columns: &full_cols, values: &full_vals, op: DmlOp::Update },
    ];
    assert_eq!(
        plan_doris_stream_load_slices(&mixed, true, 3),
        vec![(0, 1, false), (1, 2, false), (2, 4, true), (4, 5, false)]
    );
}

#[test]
fn ddl_scope_prefilter_skips_out_of_scope_and_noop_queries_while_keeping_in_scope_barriers() {
    let cfg: RealtimeTaskConfig = serde_json::from_value(serde_json::json!({
        "task_type": "whole_db",
        "source": {
            "engine_type": "mysql",
            "data_source_id": 1,
            "scope_mode": "selected_databases",
            "database_rules": [{ "database": "crm_core", "table_regex": ".*", "exclude_table_regex": "" }]
        },
        "target": { "engine_type": "doris", "data_source_id": 2 }
    }))
    .unwrap();
    let adv = EffectiveAdvancedParams::default();
    let matcher = CompiledScopeMatcher::try_from_config(&cfg.source).unwrap();
    let schemas: SharedSchemas = Arc::new(StdRwLock::new(HashMap::new()));

    // Out-of-scope mysqldump statements on `md` MUST return empty (no flush / checkpoint barrier!)
    assert!(preview_in_scope_ddl_ops(
        "/*!40000 ALTER TABLE `sys_dictionary` DISABLE KEYS */",
        "md",
        EngineType::Doris,
        &cfg,
        &adv,
        &matcher,
        &schemas,
    )
    .is_empty());
    assert!(preview_in_scope_ddl_ops(
        "DROP TABLE IF EXISTS `sys_work_calender`",
        "md",
        EngineType::Doris,
        &cfg,
        &adv,
        &matcher,
        &schemas,
    )
    .is_empty());
    assert!(preview_in_scope_ddl_ops(
        "CREATE TABLE `sys_work_calender` (`Id` bigint NOT NULL PRIMARY KEY)",
        "md",
        EngineType::Doris,
        &cfg,
        &adv,
        &matcher,
        &schemas,
    )
    .is_empty());

    // Non-schema statement on in-scope DB ALSO returns empty
    assert!(preview_in_scope_ddl_ops(
        "/*!40000 ALTER TABLE `job_details` ENABLE KEYS */",
        "crm_core",
        EngineType::Doris,
        &cfg,
        &adv,
        &matcher,
        &schemas,
    )
    .is_empty());

    // Real DDL on in-scope table MUST remain non-empty (triggers full pre-DDL flush & barrier)
    let in_scope = preview_in_scope_ddl_ops(
        "ALTER TABLE `job_details` ADD COLUMN `extra_flag` tinyint DEFAULT 0",
        "crm_core",
        EngineType::Doris,
        &cfg,
        &adv,
        &matcher,
        &schemas,
    );
    assert_eq!(in_scope.len(), 1);
    assert_eq!(in_scope[0].source_db, "crm_core");
    assert_eq!(in_scope[0].source_table, "job_details");

    // RENAME from out-of-scope DB into in-scope DB MUST also remain non-empty
    let rename_in = preview_in_scope_ddl_ops(
        "RENAME TABLE `md`.`staging_tbl` TO `crm_core`.`promoted_tbl`",
        "md",
        EngineType::Doris,
        &cfg,
        &adv,
        &matcher,
        &schemas,
    );
    assert_eq!(rename_in.len(), 1);
}

#[test]
fn realtime_pure_helpers_self_loop_schema_projection_roundtrip_and_ddl_idempotency() {
    // 1. validate_realtime_no_self_loop
    let ds_src = DataSourceSpec {
        id: 1,
        name: "s".into(),
        engine_type: EngineType::Mysql,
        protocol: None,
        host: "10.0.0.1".into(),
        port: 3306,
        http_port: None,
        database: "app".into(),
        username: "u".into(),
        password: "p".into(),
        verify_ssl: false,
        extra_config: BTreeMap::new(),
    };
    let ds_same = ds_src.clone();
    let mut ds_other = ds_src.clone();
    ds_other.host = "10.0.0.2".into();
    let cfg: RealtimeTaskConfig = serde_json::from_value(serde_json::json!({
        "task_type": "whole_db",
        "source": {
            "engine_type": "mysql",
            "data_source_id": 1,
            "scope_mode": "selected_databases",
            "database_rules": [{ "database": "app", "table_regex": ".*", "exclude_table_regex": "" }]
        },
        "target": { "engine_type": "mysql", "data_source_id": 2 }
    }))
    .unwrap();
    let matcher = CompiledScopeMatcher::try_from_config(&cfg.source).unwrap();
    assert!(validate_realtime_no_self_loop(
        &ds_src, &ds_same, true, "app", "orders", "app", "orders_copy", &matcher
    )
    .is_err());
    assert!(validate_realtime_no_self_loop(
        &ds_src, &ds_same, true, "app", "orders", "ods", "orders_copy", &matcher
    )
    .is_ok());
    assert!(validate_realtime_no_self_loop(
        &ds_src, &ds_other, false, "app", "orders", "app", "orders", &matcher
    )
    .is_ok());

    // 2. table_schema_to_saved_cols <-> saved_cols_to_table_schema roundtrip
    let mut id_col = ColumnSchema::from_raw_type("id", "bigint unsigned");
    id_col.is_primary_key = true;
    id_col.pk_ordinal = Some(1);
    id_col.auto_increment = true;
    id_col.nullable = false;
    let mut amt_col = ColumnSchema::from_raw_type("amount", "decimal(18,4)");
    amt_col.nullable = true;
    amt_col.default_value = Some("0.0000".into());
    let orig_schema = TableSchema {
        database: "app".into(),
        table: "orders".into(),
        columns: vec![id_col, amt_col],
        primary_keys: vec!["id".into()],
        unique_keys: vec![],
        comment: None,
        table_model: None,
    };
    let (saved_cols, saved_pks) = table_schema_to_saved_cols(&orig_schema);
    let restored = saved_cols_to_table_schema("app", "orders", &saved_cols, &saved_pks);
    assert_eq!(restored.columns.len(), 2);
    assert_eq!(restored.columns[0].pk_ordinal, Some(1));
    assert!(restored.columns[0].is_unsigned);
    assert!(restored.columns[0].auto_increment);
    assert_eq!(restored.columns[1].numeric_precision, Some(18));
    assert_eq!(restored.columns[1].numeric_scale, Some(4));
    assert_eq!(restored.primary_keys, vec!["id"]);

    // Legacy checkpoint with empty `source_primary_keys` must backfill PKs in `pk_ordinal` order
    let mut start_col = ColumnSchema::from_raw_type("StartTime", "datetime");
    start_col.is_primary_key = true;
    start_col.pk_ordinal = Some(2);
    start_col.nullable = false;
    let mut rec_id_col = ColumnSchema::from_raw_type("Id", "bigint");
    rec_id_col.is_primary_key = true;
    rec_id_col.pk_ordinal = Some(1);
    rec_id_col.nullable = false;
    let comp_schema = TableSchema {
        database: "crm_core".into(),
        table: "cc_call_record".into(),
        // Intentionally list StartTime before Id to verify pk_ordinal sorting
        columns: vec![start_col, rec_id_col],
        primary_keys: vec!["Id".into(), "StartTime".into()],
        unique_keys: vec![],
        comment: None,
        table_model: None,
    };
    let (comp_saved_cols, _) = table_schema_to_saved_cols(&comp_schema);
    let legacy_restored =
        saved_cols_to_table_schema("crm_core", "cc_call_record", &comp_saved_cols, &[]);
    assert_eq!(
        legacy_restored.primary_keys,
        vec!["Id".to_string(), "StartTime".to_string()]
    );

    // 3. project_realtime_single_table_schema
    let mappings = vec![
        FieldMappingItem {
            source_column: Some("id".into()),
            source_type: None,
            constant_expr: None,
            target_column: "order_id".into(),
            target_type: None,
            transform: None,
        },
        FieldMappingItem {
            source_column: None,
            source_type: None,
            constant_expr: Some("const_src".into()),
            target_column: "src_tag".into(),
            target_type: None,
            transform: None,
        },
    ];
    let projected = project_realtime_single_table_schema(&orig_schema, &mappings);
    assert_eq!(projected.columns.len(), 2);
    assert_eq!(projected.columns[0].name, "order_id");
    assert!(projected.columns[0].is_primary_key);
    assert_eq!(projected.primary_keys, vec!["order_id"]);
    assert_eq!(projected.columns[1].name, "src_tag");
    assert_eq!(projected.columns[1].data_type, "varchar");

    // 4. resolve_canonical_table_key case-insensitive lookup
    let mut cp = CheckpointState::new(1, 1);
    cp.tables.insert(
        "App.Orders".into(),
        TableCheckpointState {
            source_db: "App".into(),
            source_table: "Orders".into(),
            ..Default::default()
        },
    );
    let empty_schemas: SharedSchemas = Arc::new(StdRwLock::new(HashMap::new()));
    let (ck, lk, db, tbl) = resolve_canonical_table_key(&cp, &empty_schemas, "app", "ORDERS");
    assert_eq!(ck, "App.Orders");
    assert_eq!(lk, "app.orders");
    assert_eq!(db, "App");
    assert_eq!(tbl, "Orders");

    // 5. is_idempotent_ddl_replay_error
    assert!(is_idempotent_ddl_replay_error(&DdlEventKind::AddColumn, "Duplicate column name 'x'"));
    assert!(is_idempotent_ddl_replay_error(&DdlEventKind::DropColumn, "Can't DROP 'x'; check that column exists"));
    assert!(is_idempotent_ddl_replay_error(&DdlEventKind::CreateTable, "Table 't1' already exists"));
    assert!(is_idempotent_ddl_replay_error(&DdlEventKind::DropTable, "Unknown table 'db.t1'"));
    assert!(!is_idempotent_ddl_replay_error(&DdlEventKind::AddColumn, "Syntax error near 'FOO'"));
    assert!(!is_idempotent_ddl_replay_error(&DdlEventKind::RenameTable, "already exists"));

    // 6. stop_exit_status drain vs pause marker
    let tmp_dir = tempfile::tempdir().unwrap();
    let wal_dir = tmp_dir.path().to_str().unwrap();
    assert_eq!(stop_exit_status(wal_dir, 42).0, "paused");
    std::fs::write(tmp_dir.path().join("task_42.stop"), "drain\n").unwrap();
    assert_eq!(stop_exit_status(wal_dir, 42).0, "recovering");
    std::fs::write(tmp_dir.path().join("task_42.stop"), "stop\n").unwrap();
    assert_eq!(stop_exit_status(wal_dir, 42).0, "paused");

    // 7. effective_upsert_materialize matrix & is_non_ignorable_write_error
    assert_eq!(
        effective_upsert_materialize(UpsertMaterialize::Auto, WriteMode::Append),
        UpsertMaterialize::None
    );
    assert_eq!(
        effective_upsert_materialize(UpsertMaterialize::Auto, WriteMode::Upsert),
        UpsertMaterialize::Auto
    );
    assert_eq!(
        effective_upsert_materialize(UpsertMaterialize::Force, WriteMode::Append),
        UpsertMaterialize::Force
    );
    assert!(is_non_ignorable_write_error("FENCING_CONFLICT: stale"));
    assert!(is_non_ignorable_write_error("FATAL_POLICY_ERROR: mismatch"));
    assert!(is_non_ignorable_write_error("transient timeout"));
    assert!(!is_non_ignorable_write_error("Data truncated for column 'x'"));
    assert_eq!(
        effective_batch_write_policy(WriteErrorPolicy::Restart, "Data truncated for column 'x'"),
        WriteErrorPolicy::Restart
    );
    assert_eq!(
        effective_batch_write_policy(WriteErrorPolicy::Ignore, "HTTP 503 Service Unavailable"),
        WriteErrorPolicy::Restart
    );
}

#[test]
fn dynamic_snapshot_yield_tiers_and_catchup_bound_resolution_work() {
    assert_eq!(compute_dynamic_snapshot_yield_ms(0), 0);
    assert_eq!(compute_dynamic_snapshot_yield_ms(4_999), 0);
    assert_eq!(compute_dynamic_snapshot_yield_ms(5_000), 150);
    assert_eq!(compute_dynamic_snapshot_yield_ms(14_999), 150);
    assert_eq!(compute_dynamic_snapshot_yield_ms(15_000), 400);
    assert_eq!(compute_dynamic_snapshot_yield_ms(29_999), 400);
    assert_eq!(compute_dynamic_snapshot_yield_ms(30_000), 800);
    assert_eq!(compute_dynamic_snapshot_yield_ms(120_000), 800);

    let wm = BinlogPosition {
        file: "mysql-bin.000010".into(),
        pos: 5000,
        gtid_set: Some("11111111-1111-1111-1111-111111111111:1-100".into()),
    };
    let behind = BinlogPosition {
        file: "mysql-bin.000010".into(),
        pos: 3000,
        gtid_set: Some("11111111-1111-1111-1111-111111111111:1-80".into()),
    };
    let ahead = BinlogPosition {
        file: "mysql-bin.000010".into(),
        pos: 9000,
        gtid_set: Some("11111111-1111-1111-1111-111111111111:1-140".into()),
    };

    assert!(resolve_dynamic_catchup_bound(None, &wm).is_none());
    assert!(resolve_dynamic_catchup_bound(Some(&behind), &wm).is_none());
    assert!(resolve_dynamic_catchup_bound(Some(&wm), &wm).is_none());
    assert_eq!(resolve_dynamic_catchup_bound(Some(&ahead), &wm), Some(ahead));
}

#[tokio::test]
async fn advance_safe_global_binlog_pos_clamps_persisted_snapshotting_and_recovering_watermarks() {
    let snap_wm = BinlogPosition {
        file: "mysql-bin.000010".into(),
        pos: 5000,
        gtid_set: None,
    };
    let rec_wm = BinlogPosition {
        file: "mysql-bin.000011".into(),
        pos: 3000,
        gtid_set: None,
    };
    let candidate = BinlogPosition {
        file: "mysql-bin.000012".into(),
        pos: 9000,
        gtid_set: None,
    };

    let mut cp = CheckpointState::new(701, 1);
    cp.tables.insert(
        "app.snap_tbl".into(),
        TableCheckpointState {
            source_db: "app".into(),
            source_table: "snap_tbl".into(),
            stage: TableStage::Snapshotting,
            snapshot_low_watermark: Some(snap_wm.clone()),
            ..Default::default()
        },
    );
    let cp_arc = Arc::new(Mutex::new(cp));
    let buffers: SharedBuffers = Arc::new(Mutex::new(PendingBufferState::default()));

    // Even with empty in-memory active_low_watermarks, Snapshotting watermark MUST clamp cp.binlog
    advance_safe_global_binlog_pos(&cp_arc, &buffers, &candidate).await;
    assert_eq!(cp_arc.lock().await.binlog.as_ref(), Some(&snap_wm));

    // When transitioned to Pass-2 Recovering (paused_at_pos = rec_wm, stale snapshot_low_watermark ignored),
    // cp.binlog MUST clamp to paused_at_pos instead of advancing to candidate or regressing to stale wm.
    {
        let mut g = cp_arc.lock().await;
        let t = g.tables.get_mut("app.snap_tbl").unwrap();
        t.stage = TableStage::Recovering;
        t.snapshot_low_watermark = Some(BinlogPosition {
            file: "mysql-bin.000001".into(),
            pos: 4,
            gtid_set: None,
        });
        t.paused_at_pos = Some(rec_wm.clone());
    }
    advance_safe_global_binlog_pos(&cp_arc, &buffers, &candidate).await;
    assert_eq!(cp_arc.lock().await.binlog.as_ref(), Some(&rec_wm));
}

#[test]
fn reconcile_interrupted_recovering_tables_promotes_or_schedules_auto_recover() {
    let global_pos = BinlogPosition {
        file: "mysql-bin.000010".into(),
        pos: 5000,
        gtid_set: None,
    };
    let ahead_or_eq = BinlogPosition {
        file: "mysql-bin.000010".into(),
        pos: 8000,
        gtid_set: None,
    };
    let behind = BinlogPosition {
        file: "mysql-bin.000009".into(),
        pos: 2000,
        gtid_set: None,
    };

    let mut cp = CheckpointState::new(702, 1);
    cp.binlog = Some(global_pos);
    cp.tables.insert(
        "app.pass2_ok".into(),
        TableCheckpointState {
            source_db: "app".into(),
            source_table: "pass2_ok".into(),
            stage: TableStage::Recovering,
            completed_chunks: vec![0, 1],
            snapshot_done_rows: 550,
            snapshot_total_rows: 500,
            snapshot_total_bytes: 1000,
            paused_at_pos: Some(ahead_or_eq.clone()),
            ..Default::default()
        },
    );
    cp.tables.insert(
        "app.recover_behind".into(),
        TableCheckpointState {
            source_db: "app".into(),
            source_table: "recover_behind".into(),
            stage: TableStage::Recovering,
            paused_at_pos: Some(behind.clone()),
            ..Default::default()
        },
    );
    cp.tables.insert(
        "app.missing_pos".into(),
        TableCheckpointState {
            source_db: "app".into(),
            source_table: "missing_pos".into(),
            stage: TableStage::Recovering,
            paused_at_pos: None,
            ..Default::default()
        },
    );

    let auto_recover = reconcile_interrupted_recovering_tables(&mut cp);
    assert_eq!(
        auto_recover,
        vec![("app".to_string(), "recover_behind".to_string())]
    );

    let t_ok = cp.tables.get("app.pass2_ok").unwrap();
    assert_eq!(t_ok.stage, TableStage::Streaming);
    assert_eq!(t_ok.committed_pos.as_ref(), Some(&ahead_or_eq));
    assert!(t_ok.paused_at_pos.is_none());
    assert!(t_ok.completed_chunks.is_empty());
    assert_eq!(t_ok.snapshot_total_rows, 550);
    assert_eq!(t_ok.snapshot_done_bytes, 1000);

    let t_behind = cp.tables.get("app.recover_behind").unwrap();
    assert_eq!(t_behind.stage, TableStage::PausedError);
    assert_eq!(t_behind.paused_at_pos.as_ref(), Some(&behind));

    let t_missing = cp.tables.get("app.missing_pos").unwrap();
    assert_eq!(t_missing.stage, TableStage::PausedError);
    assert!(t_missing.last_error.is_some());
}

#[test]
fn partition_startup_snapshot_tables_resumes_dynamic_snapshots_in_phase2_without_blocking_streaming() {
    let mut cp = CheckpointState::new(703, 1);
    cp.binlog = Some(BinlogPosition {
        file: "mysql-bin.000010".into(),
        pos: 5000,
        gtid_set: None,
    });
    cp.tables.insert(
        "app.old_tbl".into(),
        TableCheckpointState {
            source_db: "app".into(),
            source_table: "old_tbl".into(),
            stage: TableStage::Streaming,
            ..Default::default()
        },
    );
    cp.tables.insert(
        "app.new_big".into(),
        TableCheckpointState {
            source_db: "app".into(),
            source_table: "new_big".into(),
            stage: TableStage::Snapshotting,
            ..Default::default()
        },
    );
    cp.tables.insert(
        "app.new_queued".into(),
        TableCheckpointState {
            source_db: "app".into(),
            source_table: "new_queued".into(),
            stage: TableStage::PendingSnapshot,
            ..Default::default()
        },
    );

    // Cold-start Snapshot phase keeps pending tables in Phase 1 for full snapshot parallelism.
    cp.phase = TaskPhase::Snapshot;
    let (p1, p2) = partition_startup_snapshot_tables(&cp);
    assert_eq!(p1, vec!["app.new_big", "app.new_queued"]);
    assert!(p2.is_empty());

    // Incremental phase with Streaming tables routes incomplete dynamic snapshots to Phase 2 background.
    cp.phase = TaskPhase::Incremental;
    let (p1, p2) = partition_startup_snapshot_tables(&cp);
    assert!(p1.is_empty());
    assert_eq!(p2, vec!["app.new_big", "app.new_queued"]);

    // Single-table resnapshot (no Streaming tables left) runs in Phase 1 directly.
    cp.tables.remove("app.old_tbl");
    let (p1, p2) = partition_startup_snapshot_tables(&cp);
    assert_eq!(p1, vec!["app.new_big", "app.new_queued"]);
    assert!(p2.is_empty());
}

#[test]
fn resumed_incremental_only_task_schedules_newly_added_tables_for_background_full_snapshot() {
    // 1. Cold start of IncrementalOnly (default TaskPhase::Snapshot or TaskPhase::Reset): initial tables skip snapshot.
    let mut cold_cp = CheckpointState::new(705, 1);
    cold_cp.phase = TaskPhase::Snapshot;
    cold_cp.binlog = Some(BinlogPosition {
        file: "mysql-bin.000010".into(),
        pos: 4,
        gtid_set: None,
    });
    assert!(!is_resumed_incremental_checkpoint(&cold_cp));
    assert_eq!(
        initial_stage_for_new_table(
            ReadMode::IncrementalOnly,
            is_resumed_incremental_checkpoint(&cold_cp)
        ),
        TableStage::Streaming
    );

    cold_cp.phase = TaskPhase::Reset;
    assert!(!is_resumed_incremental_checkpoint(&cold_cp));

    // 2. Cold start interrupted mid-init (tables partially populated, still TaskPhase::Snapshot):
    // remaining initial tables must STILL stay Streaming.
    cold_cp.phase = TaskPhase::Snapshot;
    cold_cp.tables.insert(
        "app.old_tbl".into(),
        TableCheckpointState {
            source_db: "app".into(),
            source_table: "old_tbl".into(),
            stage: TableStage::Streaming,
            ..Default::default()
        },
    );
    assert!(!is_resumed_incremental_checkpoint(&cold_cp));
    assert_eq!(
        initial_stage_for_new_table(
            ReadMode::IncrementalOnly,
            is_resumed_incremental_checkpoint(&cold_cp)
        ),
        TableStage::Streaming
    );

    // 3. Resumed IncrementalOnly task (already reached TaskPhase::Incremental with tracked tables):
    // a newly added table (e.g. added while paused/stopped) defaults to PendingSnapshot and routes
    // to Phase 2 background full snapshot + catch-up without blocking existing Streaming tables.
    cold_cp.phase = TaskPhase::Incremental;
    assert!(is_resumed_incremental_checkpoint(&cold_cp));
    let added_stage = initial_stage_for_new_table(
        ReadMode::IncrementalOnly,
        is_resumed_incremental_checkpoint(&cold_cp),
    );
    assert_eq!(added_stage, TableStage::PendingSnapshot);

    cold_cp.tables.insert(
        "app.new_tbl".into(),
        TableCheckpointState {
            source_db: "app".into(),
            source_table: "new_tbl".into(),
            stage: added_stage,
            ..Default::default()
        },
    );
    let (p1, p2) = partition_startup_snapshot_tables(&cold_cp);
    assert!(p1.is_empty());
    assert_eq!(p2, vec!["app.new_tbl"]);
}

#[test]
fn sync_row_skip_skips_snapshotting_and_pin_pos_prefers_comparable_snap_low_wm() {
    let mut cp = CheckpointState::new(704, 1);
    cp.tables.insert(
        "app.snap_tbl".into(),
        TableCheckpointState {
            source_db: "app".into(),
            source_table: "snap_tbl".into(),
            stage: TableStage::Snapshotting,
            ..Default::default()
        },
    );
    cp.tables.insert(
        "app.pending_tbl".into(),
        TableCheckpointState {
            source_db: "app".into(),
            source_table: "pending_tbl".into(),
            stage: TableStage::PendingSnapshot,
            ..Default::default()
        },
    );
    cp.tables.insert(
        "app.rec_tbl".into(),
        TableCheckpointState {
            source_db: "app".into(),
            source_table: "rec_tbl".into(),
            stage: TableStage::Recovering,
            ..Default::default()
        },
    );

    let row_skip: SharedRowSkip = Arc::new(StdRwLock::new(RowSkipSnapshot::default()));
    sync_row_skip_from_checkpoint(&row_skip, &cp);
    let pos = BinlogPosition {
        file: "mysql-bin.000010".into(),
        pos: 5000,
        gtid_set: None,
    };
    let snap = row_skip.read().unwrap();
    assert!(snap.should_skip_row("app.snap_tbl", &pos, None));
    assert!(snap.should_skip_row("app.pending_tbl", &pos, None));
    assert!(!snap.should_skip_row("app.rec_tbl", &pos, None));

    let base_lag = BinlogPosition {
        file: "mysql-bin.000010".into(),
        pos: 1000,
        gtid_set: Some("11111111-1111-1111-1111-111111111111:1-50".into()),
    };
    let snap_wm = BinlogPosition {
        file: "mysql-bin.000010".into(),
        pos: 4000,
        gtid_set: Some("11111111-1111-1111-1111-111111111111:1-90".into()),
    };
    assert_eq!(resolve_dynamic_pin_pos(&snap_wm, &base_lag), snap_wm);

    let incomparable = BinlogPosition {
        file: "mysql-bin.000001".into(),
        pos: 500,
        gtid_set: Some("22222222-2222-2222-2222-222222222222:1-10".into()),
    };
    assert_eq!(resolve_dynamic_pin_pos(&snap_wm, &incomparable), incomparable);
}

#[test]
fn startup_timestamp_fast_forward_ignores_pre_cutoff_lag_and_chunk_eo_labels_are_stable() {
    let m = SharedMetrics::new(30_000);
    let mut cp = CheckpointState::new(1, 1);
    cp.phase = TaskPhase::Incremental;

    let now_ms: i64 = 1_765_000_000_000;
    let cutoff_ms: i64 = now_ms - 2 * 3_600_000;
    let old_event_ms: i64 = now_ms - 118 * 3_600_000;

    m.binlog_read_bytes.store(500_000_000, Ordering::Relaxed);
    let crossed_old = m.record_source_event_respecting_cutoff(old_event_ms, now_ms, cutoff_ms);
    assert!(!crossed_old);
    assert_eq!(m.business_lag_ms.load(Ordering::Relaxed), 0);
    assert_eq!(m.last_event_ts_ms.load(Ordering::Relaxed), 0);
    let (telem_pre, _, _) = m.build_telemetry_at(5_000, now_ms, "running_incremental", &cp, 0);
    assert_eq!(telem_pre.lag_trend.as_deref(), Some("unknown"));

    let crossed_now =
        m.record_source_event_respecting_cutoff(cutoff_ms + 1_000, now_ms, cutoff_ms);
    assert!(crossed_now);
    assert_eq!(
        m.business_lag_ms.load(Ordering::Relaxed),
        2 * 3_600_000 - 1_000
    );
    m.reset_lag_tracker();

    let pos = BinlogPosition {
        file: "mysql-bin.000099".into(),
        pos: 123_456,
        gtid_set: Some("uuid:1-99".into()),
    };
    let legacy = deterministic_eo_label(7, 1, "app", "big", "ods", "big", Some(&pos), 0);
    let none_chunk =
        deterministic_eo_label_with_chunk(7, 1, "app", "big", "ods", "big", Some(&pos), 0, None);
    let chunk0 =
        deterministic_eo_label_with_chunk(7, 1, "app", "big", "ods", "big", Some(&pos), 0, Some(0));
    let chunk0_replay =
        deterministic_eo_label_with_chunk(7, 1, "app", "big", "ods", "big", Some(&pos), 0, Some(0));
    let chunk1 =
        deterministic_eo_label_with_chunk(7, 1, "app", "big", "ods", "big", Some(&pos), 0, Some(1));
    assert_eq!(legacy, none_chunk);
    assert_eq!(chunk0, chunk0_replay);
    assert_ne!(chunk0, none_chunk);
    assert_ne!(chunk0, chunk1);
}

#[test]
fn startup_missing_columns_detection_and_per_table_field_mappings_work() {
    let mut cfg: RealtimeTaskConfig = serde_json::from_value(serde_json::json!({
        "task_type": "whole_db",
        "source": { "engine_type": "mysql", "data_source_id": 10 },
        "target": { "engine_type": "doris", "data_source_id": 2 }
    }))
    .unwrap();
    cfg.target.system_metadata.enabled = true;
    cfg.target.system_metadata.include_processing_time = true;
    cfg.target.system_metadata.processing_time_column = "processing_time_wedata_di".into();

    let adv = EffectiveAdvancedParams::default();
    let src_schema = TableSchema {
        database: "wms_prod".into(),
        table: "doc_order_header".into(),
        columns: vec![
            ColumnSchema::from_raw_type("id", "bigint"),
            ColumnSchema::from_raw_type("order_no", "varchar(64)"),
            ColumnSchema::from_raw_type("new_col", "varchar(128)"),
            ColumnSchema::from_raw_type("ignored_col", "text"),
        ],
        primary_keys: vec!["id".into()],
        unique_keys: vec![],
        comment: None,
        table_model: None,
    };
    let tgt_schema = TableSchema {
        database: "ods_wms".into(),
        table: "doc_order_header".into(),
        columns: vec![
            ColumnSchema::from_raw_type("id", "bigint"),
            ColumnSchema::from_raw_type("order_no", "varchar(192)"),
        ],
        primary_keys: vec!["id".into()],
        unique_keys: vec![],
        comment: None,
        table_model: Some("UNIQUE".into()),
    };

    // 1. Default auto-mapping detects both missing business col and missing system metadata col,
    //    while honoring excluded_columns and column_type_overrides.
    let ov_excl = TableMappingOverride {
        source_db: "wms_prod".into(),
        source_table: "doc_order_header".into(),
        target_db: None,
        target_table: None,
        custom_primary_keys: vec![],
        column_type_overrides: BTreeMap::from([("new_col".into(), "STRING".into())]),
        excluded_columns: vec!["ignored_col".into()],
        buckets: None,
        where_filter: None,
        custom_sql: None,
        custom_sql_pk_column: None,
        field_mappings: vec![],
    };
    let missing = compute_missing_target_columns(
        EngineType::Mysql,
        EngineType::Doris,
        &src_schema,
        &src_schema,
        &tgt_schema,
        &[],
        Some(&ov_excl),
        &cfg,
        &adv,
    )
    .unwrap();
    let names: Vec<&str> = missing.iter().map(|c| c.target_column.as_str()).collect();
    assert_eq!(names, vec!["new_col", "processing_time_wedata_di"]);
    assert_eq!(missing[0].sql_type, "STRING");
    assert_eq!(
        build_add_missing_column_sql(EngineType::Doris, "ods_wms", "doc_order_header", &missing[0]),
        "ALTER TABLE `ods_wms`.`doc_order_header` ADD COLUMN `new_col` STRING NULL"
    );

    // 2. Per-table override field_mappings (whole_db) supports rename + subset + target_type
    let ov_mapped = TableMappingOverride {
        field_mappings: vec![
            FieldMappingItem {
                source_column: Some("id".into()),
                source_type: Some("bigint".into()),
                constant_expr: None,
                target_column: "id".into(),
                target_type: None,
                transform: None,
            },
            FieldMappingItem {
                source_column: Some("order_no".into()),
                source_type: Some("varchar(64)".into()),
                constant_expr: None,
                target_column: "order_code".into(),
                target_type: Some("VARCHAR(256)".into()),
                transform: None,
            },
        ],
        ..ov_excl.clone()
    };
    let eff = effective_realtime_table_mappings(&cfg, Some(&ov_mapped));
    assert_eq!(eff.len(), 2);
    let ddl_schema = project_realtime_single_table_schema(&src_schema, eff);
    let missing_mapped = compute_missing_target_columns(
        EngineType::Mysql,
        EngineType::Doris,
        &src_schema,
        &ddl_schema,
        &tgt_schema,
        eff,
        Some(&ov_mapped),
        &cfg,
        &adv,
    )
    .unwrap();
    let mapped_names: Vec<&str> = missing_mapped
        .iter()
        .map(|c| c.target_column.as_str())
        .collect();
    assert_eq!(mapped_names, vec!["order_code", "processing_time_wedata_di"]);
    assert_eq!(missing_mapped[0].sql_type, "VARCHAR(256)");

    // 3. Explicit mapping referencing a non-existent source column fails fast with FATAL_POLICY_ERROR
    let bad_mappings = vec![FieldMappingItem {
        source_column: Some("does_not_exist".into()),
        source_type: None,
        constant_expr: None,
        target_column: "x".into(),
        target_type: None,
        transform: None,
    }];
    let err = compute_missing_target_columns(
        EngineType::Mysql,
        EngineType::Doris,
        &src_schema,
        &project_realtime_single_table_schema(&src_schema, &bad_mappings),
        &tgt_schema,
        &bad_mappings,
        None,
        &cfg,
        &adv,
    )
    .unwrap_err();
    assert!(err.to_string().contains("FATAL_POLICY_ERROR"));
    assert!(err.to_string().contains("does_not_exist"));
}

#[test]
fn eng_05_validate_table_recoverable_rejects_incomplete_snapshot() {
    let mut t = TableCheckpointState {
        source_db: "app".into(),
        source_table: "orders".into(),
        stage: TableStage::PausedError,
        snapshot_low_watermark: Some(BinlogPosition {
            file: "mysql-bin.000001".into(),
            pos: 100,
            gtid_set: None,
        }),
        ..Default::default()
    };
    let err1 = validate_table_recoverable(&t, "app", "orders").unwrap_err();
    assert!(err1.to_string().contains(FATAL_POLICY_PREFIX));

    t.snapshot_low_watermark = None;
    t.total_chunks = 5;
    t.completed_chunks = vec![0, 1, 2];
    let err2 = validate_table_recoverable(&t, "app", "orders").unwrap_err();
    assert!(err2.to_string().contains(FATAL_POLICY_PREFIX));

    t.completed_chunks.clear();
    t.total_chunks = 0;
    assert!(validate_table_recoverable(&t, "app", "orders").is_ok());
}

#[tokio::test]
async fn eng_07_doris_2pc_recovery_refuses_clear_if_sibling_committed_and_preserves_sentinel_source_keys() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    // Part 1: txn_0 expired ("not found") while sibling txn_1 rejects abort with "already visible"
    // -> MUST NOT clear pending_2pc_txns; MUST set pending_2pc_committed_any = true and return Err!
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let srv = tokio::spawn(async move {
        for req_i in 0..3 {
            let Ok((mut sock, _)) = listener.accept().await else {
                break;
            };
            let mut buf = [0u8; 4096];
            let _ = sock.read(&mut buf).await;
            let body = match req_i {
                0 => r#"{"status":"Fail","msg":"transaction 3001 not found"}"#,
                1 => r#"{"status":"Fail","msg":"transaction 3002 is already visible"}"#,
                _ => r#"{"status":"Success","msg":"OK"}"#,
            };
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            let _ = sock.write_all(resp.as_bytes()).await;
            let _ = sock.shutdown().await;
        }
    });

    let doris_ds = DataSourceSpec {
        id: 2,
        name: "doris_mock".into(),
        engine_type: EngineType::Doris,
        protocol: Some("doris".into()),
        host: "127.0.0.1".into(),
        port: addr.port(),
        http_port: Some(addr.port()),
        database: "ods".into(),
        username: "root".into(),
        password: "".into(),
        verify_ssl: false,
        extra_config: BTreeMap::new(),
    };
    let adv = EffectiveAdvancedParams::default();
    let loader = DorisStreamLoader::new(doris_ds.clone(), &adv).unwrap();
    let sql = DorisSqlClient::connect(&doris_ds, &adv).unwrap();
    let sink = RealtimeSinkClient::Doris { loader, sql };
    let dir = tempfile::tempdir().unwrap();
    let wal = LocalCheckpointStore::new(dir.path().join("eng07.wal.json"));
    let persist_lock = Arc::new(Mutex::new(()));

    let mut cp = CheckpointState::new(701, 1);
    cp.pending_2pc_committed_any = false;
    cp.pending_2pc_txns.push(Pending2PcTxn {
        target_db: "ods".into(),
        target_table: "t1".into(),
        txn_id: 3001,
        label: "lbl_1".into(),
        source_key: Some("app.t1".into()),
        ..Default::default()
    });
    cp.pending_2pc_txns.push(Pending2PcTxn {
        target_db: "ods".into(),
        target_table: "t2".into(),
        txn_id: 3002,
        label: "lbl_2".into(),
        source_key: Some("app.t2".into()),
        ..Default::default()
    });
    let cp_arc = Arc::new(Mutex::new(cp));
    let err = recover_pending_doris_2pc(701, &sink, &cp_arc, &persist_lock, &wal, None, None)
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("refused clear-and-replay"),
        "unexpected err: {}",
        err
    );
    {
        let guard = cp_arc.lock().await;
        assert_eq!(guard.pending_2pc_txns.len(), 2);
        assert!(guard.pending_2pc_committed_any);
    }

    // Part 2: sentinel entry (already committed pre-crash) + active entry -> BOTH source_keys get committed_pos!
    let target_pos = BinlogPosition {
        file: "mysql-bin.000010".into(),
        pos: 888,
        gtid_set: None,
    };
    let mut cp2 = CheckpointState::new(702, 1);
    cp2.pending_2pc_committed_any = true;
    cp2.pending_2pc_target_pos = Some(target_pos.clone());
    cp2.tables.insert(
        "app.t1".into(),
        TableCheckpointState {
            source_db: "app".into(),
            source_table: "t1".into(),
            stage: TableStage::Streaming,
            ..Default::default()
        },
    );
    cp2.tables.insert(
        "app.t2".into(),
        TableCheckpointState {
            source_db: "app".into(),
            source_table: "t2".into(),
            stage: TableStage::Streaming,
            ..Default::default()
        },
    );
    cp2.pending_2pc_txns.push(Pending2PcTxn {
        target_db: "ods".into(),
        target_table: "t1".into(),
        txn_id: -1,
        label: String::new(),
        source_key: Some("app.t1".into()),
        ..Default::default()
    });
    cp2.pending_2pc_txns.push(Pending2PcTxn {
        target_db: "ods".into(),
        target_table: "t2".into(),
        txn_id: 3003,
        label: "lbl_3".into(),
        source_key: Some("app.t2".into()),
        ..Default::default()
    });
    let cp2_arc = Arc::new(Mutex::new(cp2));
    recover_pending_doris_2pc(702, &sink, &cp2_arc, &persist_lock, &wal, None, None)
        .await
        .unwrap();
    let g2 = cp2_arc.lock().await;
    assert!(g2.pending_2pc_txns.is_empty());
    assert_eq!(g2.tables["app.t1"].committed_pos.as_ref(), Some(&target_pos));
    assert_eq!(g2.tables["app.t2"].committed_pos.as_ref(), Some(&target_pos));
    let _ = srv.await;
}

#[test]
fn eng_10_sync_effective_field_mappings_handles_rename_drop_and_add_column() {
    let mut cfg: RealtimeTaskConfig = serde_json::from_value(serde_json::json!({
        "task_type": "whole_db",
        "source": { "engine_type": "mysql", "data_source_id": 1, "scope_mode": "selected_tables" },
        "target": { "engine_type": "doris", "data_source_id": 2 },
        "runtime": {
            "ddl_policy": {
                "add_column": "auto_apply",
                "drop_column": "auto_apply",
                "rename_column": "auto_apply"
            }
        }
    }))
    .unwrap();
    cfg.target.case_strategy = CaseStrategy::Lower;
    let src_schema = TableSchema {
        database: "app".into(),
        table: "orders".into(),
        columns: vec![
            rustcdc_schema::ColumnSchema::from_raw_type("id", "bigint"),
            rustcdc_schema::ColumnSchema::from_raw_type("old_name", "varchar(64)"),
            rustcdc_schema::ColumnSchema::from_raw_type("to_drop", "int"),
        ],
        primary_keys: vec!["id".into()],
        unique_keys: vec![],
        comment: None,
        table_model: None,
    };
    let mut meta = TableRuntimeMeta {
        source_db: "app".into(),
        source_table: "orders".into(),
        target_db: "dw".into(),
        target_table: "orders".into(),
        source_schema: src_schema.clone(),
        target_schema: src_schema,
        target_is_unique: true,
        override_cfg: None,
        effective_field_mappings: vec![
            FieldMappingItem {
                source_column: Some("id".into()),
                source_type: None,
                target_column: "id".into(),
                target_type: None,
                constant_expr: None,
                transform: None,
            },
            FieldMappingItem {
                source_column: Some("old_name".into()),
                source_type: None,
                target_column: "old_name".into(),
                target_type: None,
                constant_expr: None,
                transform: None,
            },
            FieldMappingItem {
                source_column: Some("to_drop".into()),
                source_type: None,
                target_column: "to_drop".into(),
                target_type: None,
                constant_expr: None,
                transform: None,
            },
        ],
        row_filter: None,
        last_ddl_pos: None,
    };

    let sql = "ALTER TABLE `app`.`orders` RENAME COLUMN `old_name` TO `new_name`, DROP COLUMN `to_drop`, ADD COLUMN `extra_col` VARCHAR(32)";
    let prev = meta.source_schema.columns.clone();
    assert!(evolve_source_schema_from_mysql_ddl(&mut meta.source_schema, sql, "app"));
    sync_effective_field_mappings_after_ddl(&mut meta, &prev, sql, "app", &cfg);

    let pairs: Vec<(Option<&str>, &str)> = meta
        .effective_field_mappings
        .iter()
        .map(|m| (m.source_column.as_deref(), m.target_column.as_str()))
        .collect();
    assert_eq!(
        pairs,
        vec![
            (Some("id"), "id"),
            (Some("new_name"), "new_name"),
            (Some("extra_col"), "extra_col"),
        ]
    );
}

#[test]
fn eng_11_eng_17_eng_21_eng_22_eng_23_realtime_helpers() {
    // ENG-11: UNIQUE_MOR column count excludes injected system metadata columns
    let sys_meta = rustcdc_protocol::SystemMetadataConfig {
        enabled: true,
        include_processing_time: true,
        processing_time_column: String::new(), // blank falls back to processing_time_wedata_di
        include_op_type: true,
        include_event_time: true,
        include_source_db: true,
        include_source_table: true,
        include_source_ds_id: true,
    };
    let cols = vec![
        "id".into(),
        "name".into(),
        "processing_time_wedata_di".into(),
        "__op_type__".into(),
        "__event_time__".into(),
        "__src_db__".into(),
        "__src_table__".into(),
        "__src_ds_id__".into(),
    ];
    assert_eq!(
        count_business_columns_excluding_sys_meta(&cols, &sys_meta, CaseStrategy::KeepSource),
        2
    );

    // ENG-17: Doris watermark MAX query respects extra_where
    assert_eq!(
        build_doris_max_watermark_sql("dw", "orders", "updated_at", Some("tenant_id = 7")),
        "SELECT CAST(MAX(`updated_at`) AS STRING) FROM `dw`.`orders` WHERE (tenant_id = 7)"
    );
    assert_eq!(
        build_doris_max_watermark_sql("dw", "orders", "updated_at", Some("   ")),
        "SELECT CAST(MAX(`updated_at`) AS STRING) FROM `dw`.`orders`"
    );

    // ENG-21: compute_safe_global_binlog_pos scans ALL watermarks deterministically
    let cand = BinlogPosition {
        file: "mysql-bin.000010".into(),
        pos: 500,
        gtid_set: Some("u1:1-10,u2:1-5".into()),
    };
    let mut wms = HashMap::new();
    // "a" is incomparable with candidate (carries extra u3), while "z" is strictly earlier than BOTH!
    wms.insert(
        "a_table".into(),
        BinlogPosition {
            file: "mysql-bin.000008".into(),
            pos: 100,
            gtid_set: Some("u1:1-8,u3:1-1".into()),
        },
    );
    wms.insert(
        "z_table".into(),
        BinlogPosition {
            file: "mysql-bin.000002".into(),
            pos: 50,
            gtid_set: Some("u1:1-2".into()),
        },
    );
    let safe = compute_safe_global_binlog_pos(&cand, &wms);
    assert_eq!(safe.gtid_set.as_deref(), Some("u1:1-2"));

    // ENG-22: SharedMetrics::with_rate_limit supports simultaneous rows/s and MB/s
    let adv = EffectiveAdvancedParams {
        rate_limit_rows_per_sec: Some(1000),
        rate_limit_mb_per_sec: Some(2.5),
        ..Default::default()
    };
    let metrics = SharedMetrics::new(5000).with_rate_limit(&adv);
    assert!(metrics.rate_limiter.is_some());

    // ENG-23: remap_synthetic_row restores column names from source_schema
    let src_schema = TableSchema {
        database: "app".into(),
        table: "orders".into(),
        columns: vec![
            rustcdc_schema::ColumnSchema::from_raw_type("order_id", "bigint"),
            rustcdc_schema::ColumnSchema::from_raw_type("amount", "decimal(10,2)"),
        ],
        primary_keys: vec!["order_id".into()],
        unique_keys: vec![],
        comment: None,
        table_model: None,
    };
    let synthetic = RowRecord {
        columns: vec!["col_0".into(), "col_1".into()],
        values: vec![
            rustcdc_protocol::CellValue::Int(42),
            rustcdc_protocol::CellValue::String("99.50".into()),
        ],
    };
    let remapped = remap_synthetic_row(synthetic, &src_schema);
    assert_eq!(remapped.columns, vec!["order_id", "amount"]);
}

#[tokio::test]
async fn timestamp_filter_ms_is_cleared_only_after_cp_binlog_reaches_cutoff_pos() {
    let before_cutoff = BinlogPosition {
        file: "mysql-bin.000010".into(),
        pos: 1000,
        gtid_set: None,
    };
    let cutoff = BinlogPosition {
        file: "mysql-bin.000010".into(),
        pos: 5000,
        gtid_set: None,
    };
    let after_cutoff = BinlogPosition {
        file: "mysql-bin.000010".into(),
        pos: 7500,
        gtid_set: None,
    };

    let mut cp = CheckpointState::new(710, 1);
    cp.binlog = Some(before_cutoff.clone());
    cp.timestamp_filter_ms = Some(1_700_000_000_000);
    // Simulate a table still snapshotting at pos=2000 clamping global cp.binlog
    cp.tables.insert(
        "app.snap".into(),
        TableCheckpointState {
            source_db: "app".into(),
            source_table: "snap".into(),
            stage: TableStage::Snapshotting,
            snapshot_low_watermark: Some(BinlogPosition {
                file: "mysql-bin.000010".into(),
                pos: 2000,
                gtid_set: None,
            }),
            ..Default::default()
        },
    );
    let cp_arc = Arc::new(Mutex::new(cp));
    let buffers: SharedBuffers = Arc::new(Mutex::new(PendingBufferState::default()));
    buffers.lock().await.record_timestamp_cutoff_reached(&cutoff);

    // 1. Advancing to a position still behind cutoff keeps timestamp_filter_ms intact
    advance_safe_global_binlog_pos(&cp_arc, &buffers, &before_cutoff).await;
    assert_eq!(cp_arc.lock().await.timestamp_filter_ms, Some(1_700_000_000_000));

    // 2. Advancing to after_cutoff while clamped at snapshotting low_wm (2000 < 5000) keeps timestamp_filter_ms
    advance_safe_global_binlog_pos(&cp_arc, &buffers, &after_cutoff).await;
    assert_eq!(cp_arc.lock().await.binlog.as_ref().unwrap().pos, 2000);
    assert_eq!(cp_arc.lock().await.timestamp_filter_ms, Some(1_700_000_000_000));

    // 3. Once snapshotting finishes and cp.binlog durably reaches >= cutoff, timestamp_filter_ms clears
    cp_arc.lock().await.tables.get_mut("app.snap").unwrap().stage = TableStage::Streaming;
    advance_safe_global_binlog_pos(&cp_arc, &buffers, &after_cutoff).await;
    assert_eq!(cp_arc.lock().await.binlog.as_ref().unwrap().pos, 7500);
    assert_eq!(cp_arc.lock().await.timestamp_filter_ms, None);
    assert!(buffers.lock().await.timestamp_cutoff_reached_pos.is_none());
}

#[test]
fn doris_zero_dirty_tolerance_unique_mor_cols_and_pre_rename_exclusions() {
    use rustcdc_protocol::{FieldMappingItem, TableMappingOverride, WriteErrorPolicy};
    use rustcdc_schema::ColumnSchema;

    // 1. Doris filtered rows zero-tolerance when max_dirty_rows == 0
    assert_eq!(
        should_abort_doris_filtered_rows(WriteErrorPolicy::Restart, 0, 1),
        (true, true)
    );
    assert_eq!(
        should_abort_doris_filtered_rows(WriteErrorPolicy::PartialStop, 0, 1),
        (true, false)
    );
    assert_eq!(
        should_abort_doris_filtered_rows(WriteErrorPolicy::Ignore, 0, 100),
        (false, false)
    );
    assert_eq!(
        should_abort_doris_filtered_rows(WriteErrorPolicy::Ignore, 5, 6),
        (true, true)
    );

    // 2. UNIQUE_MOR expected column count excludes virtual generated columns and ignored target-absent cols
    let mut vcol = ColumnSchema::from_raw_type("full_name", "varchar(64)");
    vcol.is_virtual_generated = true;
    let src_schema = TableSchema {
        database: "app".into(),
        table: "users".into(),
        columns: vec![
            ColumnSchema::from_raw_type("id", "bigint"),
            ColumnSchema::from_raw_type("name", "varchar(64)"),
            vcol,
            ColumnSchema::from_raw_type("secret", "varchar(64)"),
            ColumnSchema::from_raw_type("extra_only_in_src", "varchar(64)"),
        ],
        primary_keys: vec!["id".into()],
        unique_keys: vec![],
        comment: None,
        table_model: None,
    };
    let tgt_schema = TableSchema {
        database: "dw".into(),
        table: "users".into(),
        columns: vec![
            ColumnSchema::from_raw_type("id", "bigint"),
            ColumnSchema::from_raw_type("name", "varchar(64)"),
        ],
        primary_keys: vec!["id".into()],
        unique_keys: vec![],
        comment: None,
        table_model: Some("UNIQUE_MOR".into()),
    };
    let ov: TableMappingOverride = serde_json::from_value(serde_json::json!({
        "source_db": "app",
        "source_table": "users",
        "excluded_columns": ["secret", "nonexistent_col"]
    }))
    .unwrap();
    let meta = TableRuntimeMeta {
        source_db: "app".into(),
        source_table: "users".into(),
        target_db: "dw".into(),
        target_table: "users".into(),
        source_schema: src_schema,
        target_schema: tgt_schema,
        target_is_unique: true,
        override_cfg: Some(ov),
        effective_field_mappings: vec![],
        row_filter: None,
        last_ddl_pos: None,
    };
    // id + name + extra_only_in_src = 3 (virtual `full_name` & excluded `secret` dropped, nonexistent_col ignored)
    assert_eq!(
        compute_expected_unique_mor_cols(&meta, ColumnNotMatchPolicy::Stop),
        3
    );
    // Under Ignore, extra_only_in_src is also excluded -> 2
    assert_eq!(
        compute_expected_unique_mor_cols(&meta, ColumnNotMatchPolicy::Ignore),
        2
    );

    // 3. excluded_columns applied BEFORE field mapping rename
    let row = RowRecord {
        columns: vec!["id".into(), "secret".into()],
        values: vec![
            rustcdc_protocol::CellValue::Int(1),
            rustcdc_protocol::CellValue::String("classified".into()),
        ],
    };
    let mappings: Vec<FieldMappingItem> = serde_json::from_value(serde_json::json!([
        { "source_column": "id", "target_column": "user_id" },
        { "source_column": "secret", "target_column": "public_alias" }
    ]))
    .unwrap();
    let mapped = apply_realtime_exclusions_and_mappings(
        row,
        &mappings,
        &["secret".into()],
        "2026-05-01",
        false,
        "UTC",
    )
    .unwrap();
    assert_eq!(mapped.columns, vec!["user_id"]);
}

#[test]
fn doris_watermark_advances_monotonically_without_regression() {
    use super::doris_watermark::advance_watermark_monotonic;

    assert_eq!(
        advance_watermark_monotonic(None, Some("100")),
        Some("100".to_string())
    );
    assert_eq!(advance_watermark_monotonic(Some("100"), Some("100")), None);
    assert_eq!(advance_watermark_monotonic(Some("100"), Some("95")), None);
    assert_eq!(
        advance_watermark_monotonic(Some("9"), Some("10")),
        Some("10".to_string()),
        "numeric comparison must advance 9 -> 10 even though '10' < '9' lexicographically"
    );
    assert_eq!(advance_watermark_monotonic(Some("-5"), Some("-10")), None);
    assert_eq!(
        advance_watermark_monotonic(Some("-10"), Some("-5")),
        Some("-5".to_string())
    );
    assert_eq!(
        advance_watermark_monotonic(Some("2026-04-02 10:00:00"), Some("2026-04-01 23:59:59")),
        None
    );
    assert_eq!(
        advance_watermark_monotonic(Some("2026-04-02 10:00:00"), Some("2026-04-02 10:00:01")),
        Some("2026-04-02 10:00:01".to_string())
    );
}

#[test]
fn doris_watermark_sql_literal_escapes_backslashes_and_quotes() {
    use super::doris_watermark::format_doris_sql_literal;

    assert_eq!(
        format_doris_sql_literal(r"D:\data\", false).unwrap(),
        r"'D:\\data\\'"
    );
    assert_eq!(
        format_doris_sql_literal(r"\' OR 1=1 -- ", false).unwrap(),
        r"'\\'' OR 1=1 -- '"
    );
}

#[test]
fn max_binlog_pos_joins_incomparable_gtids_and_preserves_nonempty_file_on_tie() {
    use rustcdc_protocol::gtid_set_is_subset;

    let floor = BinlogPosition {
        file: "mysql-bin.000010".into(),
        pos: 1000,
        gtid_set: Some("u1:1-10,u2:1-5".into()),
    };
    let master_now = BinlogPosition {
        file: "mysql-bin.000011".into(),
        pos: 200,
        gtid_set: Some("u1:1-10,u3:1-3".into()),
    };
    let joined = max_binlog_pos(None, &master_now, &floor);
    let g = joined.gtid_set.as_deref().unwrap_or("");
    assert!(
        gtid_set_is_subset("u1:1-10,u2:1-5", g) && gtid_set_is_subset("u1:1-10,u3:1-3", g),
        "incomparable GTID join must preserve BOTH u2:1-5 and u3:1-3, got: {:?}",
        joined
    );

    let populated = BinlogPosition {
        file: "mysql-bin.000012".into(),
        pos: 500,
        gtid_set: Some("u1:1-20".into()),
    };
    let empty_file = BinlogPosition {
        file: String::new(),
        pos: 0,
        gtid_set: Some("u1:1-20".into()),
    };
    let tied = max_binlog_pos(Some(&empty_file), &empty_file, &populated);
    assert_eq!(tied.file, "mysql-bin.000012");
    assert_eq!(tied.pos, 500);

    assert!(should_skip_live_ddl_for_table_stage(TableStage::Recovering, false));
    assert!(should_skip_live_ddl_for_table_stage(TableStage::Streaming, true));
    assert!(!should_skip_live_ddl_for_table_stage(TableStage::Streaming, false));

    let wm = BinlogPosition {
        file: "mysql-bin.000001".into(),
        pos: 500,
        gtid_set: None,
    };
    let p_old = BinlogPosition {
        file: "mysql-bin.000001".into(),
        pos: 400,
        gtid_set: None,
    };
    let p_new1 = BinlogPosition {
        file: "mysql-bin.000001".into(),
        pos: 600,
        gtid_set: None,
    };
    let p_new2 = BinlogPosition {
        file: "mysql-bin.000001".into(),
        pos: 750,
        gtid_set: None,
    };
    let empty_row = || RowRecord {
        columns: vec![],
        values: vec![],
    };
    let (kept, max_p) = filter_deferred_after_watermark_with_max_pos(
        vec![
            (None, Some(p_old), DmlOp::Insert, empty_row()),
            (None, Some(p_new1), DmlOp::Insert, empty_row()),
            (None, Some(p_new2.clone()), DmlOp::Update, empty_row()),
        ],
        &wm,
    );
    assert_eq!(kept.len(), 2);
    assert_eq!(max_p, Some(p_new2));
}

#[tokio::test]
async fn precommit_abort_failure_never_turns_into_commit_on_recovery() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let cp_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let cp_addr = cp_listener.local_addr().unwrap();
    let cp_srv = tokio::spawn(async move {
        for _ in 0..8 {
            let Ok((mut sock, _)) = cp_listener.accept().await else {
                break;
            };
            let mut buf = [0u8; 4096];
            let _ = sock.read(&mut buf).await;
            let resp = "HTTP/1.1 500 Internal Server Error\r\nContent-Length: 4\r\nConnection: close\r\n\r\nfail";
            let _ = sock.write_all(resp.as_bytes()).await;
        }
    });

    let fe_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let fe_addr = fe_listener.local_addr().unwrap();
    let fe_reqs: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let fe_reqs_c = fe_reqs.clone();
    let fail_first_n = Arc::new(std::sync::atomic::AtomicUsize::new(4));
    let fail_c = fail_first_n.clone();
    let fe_srv = tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = fe_listener.accept().await else {
                break;
            };
            let mut buf = [0u8; 4096];
            let n = sock.read(&mut buf).await.unwrap_or(0);
            let req = String::from_utf8_lossy(&buf[..n]).to_string();
            fe_reqs_c.lock().await.push(req);
            let rem = fail_c.load(std::sync::atomic::Ordering::SeqCst);
            if rem > 0 {
                fail_c.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
                let resp = "HTTP/1.1 500 Internal Server Error\r\nContent-Length: 4\r\nConnection: close\r\n\r\nfail";
                let _ = sock.write_all(resp.as_bytes()).await;
            } else {
                let body = r#"{"status":"Success","msg":"ok"}"#;
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = sock.write_all(resp.as_bytes()).await;
            }
        }
    });

    let api = ControlPlaneClient::new(format!("http://{}", cp_addr), "nk".into(), "ns".into()).unwrap();
    let doris_ds = DataSourceSpec {
        id: 2,
        name: "doris".into(),
        engine_type: EngineType::Doris,
        protocol: Some("http".into()),
        host: "127.0.0.1".into(),
        port: 9030,
        http_port: Some(fe_addr.port()),
        database: "ods".into(),
        username: "root".into(),
        password: "".into(),
        verify_ssl: false,
        extra_config: BTreeMap::new(),
    };
    let adv = EffectiveAdvancedParams {
        sink_max_retries: 1,
        ..Default::default()
    };
    let loader = DorisStreamLoader::new(doris_ds.clone(), &adv).unwrap();

    let dir = tempfile::tempdir().unwrap();
    let wal = LocalCheckpointStore::new(dir.path().join("task_2pc_abort_fail.wal.json"));
    let persist_lock = Arc::new(Mutex::new(()));
    let cp_arc = Arc::new(Mutex::new(CheckpointState::new(605, 1)));
    let buffers: SharedBuffers = Arc::new(Mutex::new(PendingBufferState::default()));

    let precommitted = vec![Precommitted2PcTable {
        key: "app.orders".into(),
        txns: vec![("ods".into(), "orders".into(), 9101, "lbl_abort_fail".into())],
        events: vec![],
    }];
    let pos = Some(BinlogPosition {
        file: "mysql-bin.000001".into(),
        pos: 600,
        gtid_set: None,
    });
    let mut committed_tables = Vec::new();
    let mut failed_restore = Vec::new();
    let mut first_err = None;

    commit_precommitted_2pc_batch(
        &loader,
        precommitted,
        &pos,
        true,
        2,
        &buffers,
        None,
        &cp_arc,
        &persist_lock,
        &wal,
        Some(&api),
        &mut committed_tables,
        &mut failed_restore,
        &mut first_err,
    )
    .await
    .unwrap();

    assert!(
        cp_arc.lock().await.pending_2pc_txns.is_empty(),
        "aborted txn must NEVER remain in commit WAL pending_2pc_txns"
    );

    fail_first_n.store(0, std::sync::atomic::Ordering::SeqCst);
    let disk_cp = wal.load().unwrap().expect("local WAL should exist");
    assert!(
        disk_cp.pending_2pc_txns.is_empty(),
        "on-disk WAL commit list must be empty after pre-commit abort"
    );
    let rec_cp = Arc::new(Mutex::new(disk_cp));
    let sql_client = rustcdc_connector_doris::DorisSqlClient::connect(&doris_ds, &adv).unwrap();
    let sink = RealtimeSinkClient::Doris {
        sql: sql_client,
        loader,
    };
    recover_pending_doris_2pc(605, &sink, &rec_cp, &persist_lock, &wal, None, None)
        .await
        .unwrap();

    fe_srv.abort();
    cp_srv.abort();

    let reqs = fe_reqs.lock().await;
    assert!(
        !reqs
            .iter()
            .any(|r| r.to_ascii_lowercase().contains("txn_operation: commit")),
        "recovery must NEVER send COMMIT for a pre-commit aborted txn; reqs={:?}",
        reqs
    );
}

#[tokio::test]
async fn snapshot_2pc_recovery_is_strictly_isolated_from_incremental_2pc() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    let fe_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let fe_addr = fe_listener.local_addr().unwrap();
    let fe_reqs: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let fe_reqs_c = fe_reqs.clone();
    let fe_srv = tokio::spawn(async move {
        while let Ok((mut sock, _)) = fe_listener.accept().await {
            let mut buf = vec![0u8; 4096];
            let n = sock.read(&mut buf).await.unwrap_or(0);
            let req = String::from_utf8_lossy(&buf[..n]).to_string();
            fe_reqs_c.lock().await.push(req);
            let body = r#"{"status":"Success","msg":"ok"}"#;
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            let _ = sock.write_all(resp.as_bytes()).await;
        }
    });

    let doris_ds = DataSourceSpec {
        id: 21,
        name: "doris_iso".into(),
        engine_type: EngineType::Doris,
        protocol: Some("http".into()),
        host: "127.0.0.1".into(),
        port: 9030,
        http_port: Some(fe_addr.port()),
        database: "ods".into(),
        username: "root".into(),
        password: String::new(),
        verify_ssl: false,
        extra_config: BTreeMap::new(),
    };
    let adv = EffectiveAdvancedParams::default();
    let loader = DorisStreamLoader::new(doris_ds.clone(), &adv).unwrap();
    let sql_client = rustcdc_connector_doris::DorisSqlClient::connect(&doris_ds, &adv).unwrap();
    let sink = RealtimeSinkClient::Doris {
        sql: sql_client,
        loader,
    };

    let dir = tempfile::tempdir().unwrap();
    let wal = LocalCheckpointStore::new(dir.path().join("task_snap_2pc_iso.wal.json"));
    let persist_lock = Arc::new(Mutex::new(()));

    let mut cp = CheckpointState::new(606, 1);
    cp.binlog = Some(BinlogPosition {
        file: "mysql-bin.000001".into(),
        pos: 500,
        gtid_set: None,
    });
    cp.snapshot_pending_2pc_txns.push(Pending2PcTxn {
        target_db: "ods".into(),
        target_table: "orders".into(),
        txn_id: 7777,
        label: "snap_lbl_1".into(),
        source_key: None,
        ..Default::default()
    });
    let cp_arc = Arc::new(Mutex::new(cp));

    recover_pending_doris_2pc(606, &sink, &cp_arc, &persist_lock, &wal, None, None)
        .await
        .unwrap();
    assert_eq!(cp_arc.lock().await.snapshot_pending_2pc_txns.len(), 1);
    assert!(fe_reqs.lock().await.is_empty());

    recover_snapshot_pending_doris_2pc(606, &sink, &cp_arc, &persist_lock, &wal, None)
        .await
        .unwrap();
    fe_srv.abort();

    let after = cp_arc.lock().await;
    assert!(after.snapshot_pending_2pc_txns.is_empty());
    assert!(!after.pending_2pc_committed_any);
    assert_eq!(after.binlog.as_ref().map(|b| b.pos), Some(500));
    assert_eq!(fe_reqs.lock().await.len(), 1);
}

#[test]
fn review2_engine_virtual_gen_col_reconcile_ds_id_generic_wal_and_pre_sql_truncate() {
    use rustcdc_protocol::{FieldMappingItem, TableMappingOverride};

    let mut id_col = ColumnSchema::from_raw_type("id", "bigint");
    id_col.is_primary_key = true;
    let mut vgen_col = ColumnSchema::from_raw_type("full_label", "varchar(64)");
    vgen_col.is_generated = true;
    vgen_col.is_virtual_generated = true;
    let src = TableSchema {
        database: "app".into(),
        table: "users".into(),
        columns: vec![
            id_col.clone(),
            ColumnSchema::from_raw_type("name", "varchar(64)"),
            vgen_col,
        ],
        primary_keys: vec!["id".into()],
        unique_keys: vec![],
        comment: None,
        table_model: Some("MYSQL".into()),
    };
    let tgt_with_vgen = TableSchema {
        database: "ods".into(),
        table: "users".into(),
        columns: vec![
            id_col.clone(),
            ColumnSchema::from_raw_type("name", "varchar(192)"),
            ColumnSchema::from_raw_type("full_label", "varchar(192)"),
        ],
        primary_keys: vec!["id".into()],
        unique_keys: vec![],
        comment: None,
        table_model: Some("UNIQUE".into()),
    };
    let cfg: RealtimeTaskConfig = serde_json::from_value(serde_json::json!({
        "task_type": "whole_db",
        "source": { "engine_type": "mysql", "data_source_id": 1 },
        "target": { "engine_type": "doris", "data_source_id": 2 }
    }))
    .unwrap();
    let adv = EffectiveAdvancedParams::default();
    assert!(
        verify_legacy_schema_matches_target(
            &src,
            &tgt_with_vgen,
            EngineType::Doris,
            true,
            &cfg,
            &adv,
            None,
        )
        .is_ok(),
        "Oracle MySQL/TXSQL target having virtual generated column must pass legacy schema check"
    );

    let multi_cfg: RealtimeTaskConfig = serde_json::from_value(serde_json::json!({
        "task_type": "whole_db",
        "source": {
            "engine_type": "mysql",
            "data_source_id": 10,
            "extra_data_source_ids": [11]
        },
        "target": {
            "engine_type": "doris",
            "data_source_id": 20,
            "system_metadata": {
                "enabled": true,
                "include_processing_time": true,
                "include_source_ds_id": false
            }
        }
    }))
    .unwrap();
    let meta = TableRuntimeMeta {
        source_db: "shop".into(),
        source_table: "orders".into(),
        target_db: "ods".into(),
        target_table: "orders".into(),
        source_schema: src.clone(),
        target_schema: tgt_with_vgen.clone(),
        target_is_unique: true,
        override_cfg: None::<TableMappingOverride>,
        effective_field_mappings: Vec::<FieldMappingItem>::new(),
        row_filter: None,
        last_ddl_pos: None,
    };
    let pairs = build_realtime_reconcile_pairs(10, EngineType::Doris, &[meta], &multi_cfg);
    assert_eq!(pairs.len(), 1);
    assert!(
        pairs[0]
            .target_where_clause
            .as_deref()
            .is_none_or(|w| !w.contains("__src_ds_id__")),
        "must not reference __src_ds_id__ when include_source_ds_id=false, got {:?}",
        pairs[0].target_where_clause
    );
    assert!(pairs[0].unisolated_fanin);

    let dir = tempfile::tempdir().unwrap();
    let wal_path = dir.path().join("generic_stale_reset.wal.json");
    let local_wal = LocalCheckpointStore::new(&wal_path);
    let mut local_cp = CheckpointState::new(700, 10);
    local_cp.source_offset = Some(serde_json::json!({"offset": 999}));
    local_wal.save(&local_cp).unwrap();

    let mut stale_reset = CheckpointState::new(700, 5);
    stale_reset.reset = true;
    stale_reset.phase = TaskPhase::Reset;
    let resolved = crate::generic_pipeline::resolve_generic_initial_checkpoint(
        &wal_path,
        700,
        11,
        Some(stale_reset),
    )
    .unwrap();
    assert_eq!(
        resolved.source_offset,
        Some(serde_json::json!({"offset": 999})),
        "stale lower-fencing reset sentinel must not wipe newer local WAL"
    );

    assert!(crate::offline::is_single_target_truncate_sql(
        "TRUNCATE TABLE `ods`/*comment*/.`orders`;",
        "ods",
        "orders"
    ));
    assert!(crate::offline::is_single_target_truncate_sql(
        "TRUNCATE TABLE `ods` .`orders`",
        "ods",
        "orders"
    ));
    let (_, skipped) = crate::offline::filter_atomic_pre_sql_statements(
        "ALTER TABLE `ods`.`orders` ADD PARTITION IF NOT EXISTS p2026 VALUES LESS THAN ('2027-01-01'); TRUNCATE TABLE `ods`/*c*/.`orders`;",
        "ods",
        "orders",
    );
    assert_eq!(skipped.len(), 1);
}

#[test]
fn ddl_error_chain_preserves_root_cause_for_diagnostics_and_idempotent_replay() {
    let dup_err = Err::<(), anyhow::Error>(anyhow!(
        "Server error: `ERROR HY000 (1105): errCode = 2, detailMessage = Duplicate column name 'business_line_scope_mode''"
    ))
    .with_context(|| {
        "Doris SQL failed: ALTER TABLE `app_ods`.`user_account` ADD COLUMN `business_line_scope_mode` VARCHAR(64) NOT NULL DEFAULT \"CUSTOM\""
    })
    .unwrap_err();

    let chained = format_ddl_error_chain(&dup_err);
    assert!(chained.contains("Doris SQL failed: ALTER TABLE"));
    assert!(chained.contains("Duplicate column name 'business_line_scope_mode'"));
    assert!(is_idempotent_ddl_replay_error(&DdlEventKind::AddColumn, &chained));
    assert_eq!(
        evaluate_ddl_error(DdlErrorPolicy::IgnoreIfConsistent, &chained),
        DdlErrorDecision::Ignore
    );

    // Doris singular wording ("already exist") must also match idempotent replay
    let singular_exist_err = Err::<(), anyhow::Error>(anyhow!(
        "errCode = 2, detailMessage = Column 'c1' already exist in table 't1'"
    ))
    .with_context(|| "Doris SQL failed: ALTER TABLE `ods`.`t1` ADD COLUMN `c1` INT NULL")
    .unwrap_err();
    let singular_chained = format_ddl_error_chain(&singular_exist_err);
    assert!(is_idempotent_ddl_replay_error(
        &DdlEventKind::AddColumn,
        &singular_chained
    ));

    // Permission errors must NEVER be misclassified as idempotent even if SQL comment mentions "already exists"
    let perm_err = Err::<(), anyhow::Error>(anyhow!(
        "Server error: `ERROR 42000 (1142): Access denied for user 'sync'@'%'`"
    ))
    .with_context(|| {
        "Doris SQL failed: ALTER TABLE `ods`.`t1` ADD COLUMN `c1` INT NULL COMMENT \"already exists\""
    })
    .unwrap_err();
    let perm_chained = format_ddl_error_chain(&perm_err);
    assert!(perm_chained.contains("Access denied"));
    assert!(!is_idempotent_ddl_replay_error(
        &DdlEventKind::AddColumn,
        &perm_chained
    ));
    assert_eq!(
        evaluate_ddl_error(DdlErrorPolicy::IgnoreIfConsistent, &perm_chained),
        DdlErrorDecision::Fail
    );
}

#[test]
fn doris_modify_column_nullable_fallback_and_noop_idempotency() {
    // 1. Rewrites only the column constraint NOT NULL -> NULL
    assert_eq!(
        relax_doris_modify_not_null_to_null(
            "ALTER TABLE `app_ods`.`auth_external_identity` MODIFY COLUMN `external_user_id` VARCHAR(1024) NOT NULL"
        )
        .as_deref(),
        Some(
            "ALTER TABLE `app_ods`.`auth_external_identity` MODIFY COLUMN `external_user_id` VARCHAR(1024) NULL"
        )
    );

    // 2. Quoted DEFAULT / COMMENT strings containing "NOT NULL" must remain untouched
    assert_eq!(
        relax_doris_modify_not_null_to_null(
            "ALTER TABLE `ods`.`t1` MODIFY COLUMN `c` VARCHAR(256) NOT NULL DEFAULT \"NOT NULL\" COMMENT \"must be NOT NULL\""
        )
        .as_deref(),
        Some(
            "ALTER TABLE `ods`.`t1` MODIFY COLUMN `c` VARCHAR(256) NULL DEFAULT \"NOT NULL\" COMMENT \"must be NOT NULL\""
        )
    );

    // 3. Already-NULL column with "NOT NULL" in comment returns None (no rewrite)
    assert_eq!(
        relax_doris_modify_not_null_to_null(
            "ALTER TABLE `ods`.`t1` MODIFY COLUMN `not_null_col` VARCHAR(256) NULL COMMENT \"NOT NULL\""
        ),
        None
    );

    // 4. Doris error matcher & ModifyColumn "Nothing is changed" idempotent replay
    let err = Err::<(), anyhow::Error>(anyhow!(
        "Server error: `ERROR HY000 (1105): errCode = 2, detailMessage = Can not change from nullable to non-nullable'"
    ))
    .with_context(|| "Doris SQL failed: ALTER TABLE `ods`.`t1` MODIFY COLUMN `c` VARCHAR(1024) NOT NULL")
    .unwrap_err();
    assert!(is_doris_nullable_to_not_null_error(&format_ddl_error_chain(&err)));

    let noop_err = Err::<(), anyhow::Error>(anyhow!(
        "Server error: `ERROR HY000 (1105): errCode = 2, detailMessage = Nothing is changed'"
    ))
    .with_context(|| "Doris SQL failed: ALTER TABLE `ods`.`t1` MODIFY COLUMN `c` VARCHAR(1024) NULL")
    .unwrap_err();
    assert!(is_idempotent_ddl_replay_error(
        &DdlEventKind::ModifyColumn,
        &format_ddl_error_chain(&noop_err)
    ));
}

#[test]
fn doris_ddl_fallback_rewrites_not_normal_rename_and_fatal_auto_create() {
    // 1. Strip / replace / insert DEFAULT clause without touching quoted COMMENT text
    assert_eq!(
        strip_or_replace_doris_default_clause(
            "ALTER TABLE `ods`.`t` MODIFY COLUMN `c` VARCHAR(256) NULL DEFAULT \"NEW\" COMMENT \"DEFAULT 123\"",
            None
        )
        .as_deref(),
        Some("ALTER TABLE `ods`.`t` MODIFY COLUMN `c` VARCHAR(256) NULL COMMENT \"DEFAULT 123\"")
    );
    assert_eq!(
        strip_or_replace_doris_default_clause(
            "ALTER TABLE `ods`.`t` MODIFY COLUMN `c` VARCHAR(256) NULL DEFAULT \"NEW\" COMMENT \"x\"",
            Some(" DEFAULT \"OLD\"")
        )
        .as_deref(),
        Some("ALTER TABLE `ods`.`t` MODIFY COLUMN `c` VARCHAR(256) NULL DEFAULT \"OLD\" COMMENT \"x\"")
    );
    assert_eq!(
        strip_or_replace_doris_default_clause(
            "ALTER TABLE `ods`.`t` MODIFY COLUMN `c` VARCHAR(256) NULL COMMENT \"x\"",
            Some(" DEFAULT \"OLD\"")
        )
        .as_deref(),
        Some("ALTER TABLE `ods`.`t` MODIFY COLUMN `c` VARCHAR(256) NULL DEFAULT \"OLD\" COMMENT \"x\"")
    );

    // 2. ADD COLUMN default fallback drops CURRENT_TIMESTAMP(3) and relaxes NOT NULL -> NULL
    assert_eq!(
        relax_doris_add_column_default_to_null(
            "ALTER TABLE `ods`.`t` ADD COLUMN `ts` DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) COMMENT \"created\""
        )
        .as_deref(),
        Some("ALTER TABLE `ods`.`t` ADD COLUMN `ts` DATETIME(3) NULL COMMENT \"created\"")
    );

    // 3. Column name & RENAME COLUMN pair extraction
    assert_eq!(
        extract_modify_column_name(
            "ALTER TABLE `ods`.`t` MODIFY COLUMN `external_user_id` VARCHAR(1024) NULL"
        )
        .as_deref(),
        Some("external_user_id")
    );
    assert_eq!(
        extract_rename_column_pair("ALTER TABLE `ods`.`t` RENAME COLUMN `old_c` `new_c`"),
        Some(("old_c".to_string(), "new_c".to_string()))
    );
    assert_eq!(
        extract_rename_column_pair("ALTER TABLE `ods`.`t` RENAME COLUMN `old_c` TO `new_c`"),
        Some(("old_c".to_string(), "new_c".to_string()))
    );

    // 4. Error matchers
    assert!(is_doris_cannot_change_default_error(
        "errCode = 2, detailMessage = Can not change default value"
    ));
    assert!(is_doris_table_not_normal_error(
        "errCode = 2, detailMessage = Table[t1]'s state(SCHEMA_CHANGE) is not NORMAL"
    ));
    assert!(is_doris_add_column_default_error(
        "errCode = 2, detailMessage = Invalid default value for 'ts'"
    ));
    assert!(is_rename_column_replay_error(
        "errCode = 2, detailMessage = Column 'old_c' does not exist"
    ));
    assert!(is_rename_column_replay_error(
        "errCode = 2, detailMessage = Column name[create_by] is already used"
    ));
    assert!(!is_rename_column_replay_error(
        "ERROR 42000 (1142): Access denied; Unknown table 't1'"
    ));

    // 5. Deterministic auto-create schema failures classify as fatal (code 42), while transient BE issues stay retryable
    assert!(is_fatal_realtime_error(
        "Auto-create Doris table failed for dw.t1 -> ods.t1: Server error: `ERROR HY000 (1105): errCode = 2, detailMessage = Incorrect column name 'a400号码''"
    ));
    assert!(is_fatal_realtime_error(
        "Auto-create Doris table failed for dw.t1 -> ods.t1: Syntax error in line 2"
    ));
    assert!(!is_fatal_realtime_error(
        "Auto-create Doris table failed for dw.t1 -> ods.t1: replication num is 3, available backend num is 1"
    ));
    assert!(!is_fatal_realtime_error(
        "Auto-create Doris table failed for dw.t1 -> ods.t1: Connection refused (os error 111)"
    ));
    // Generic pipeline deterministic target creation failures must also classify as fatal (code 42)
    assert!(is_fatal_realtime_error(
        "目标资源建表/初始化失败 (Doris ods_analytics._schema_migrations): Doris SQL failed: ... Incorrect table name '_schema_migrations'"
    ));
    assert!(is_fatal_realtime_error(
        "目标资源建表/初始化失败 (Doris ods_analytics.call_mirror_rejects): Doris SQL failed: ... The olap table first column could not be float, double, string or array, struct, map, please use decimal or varchar instead."
    ));
    assert!(!is_fatal_realtime_error(
        "目标资源建表/初始化失败 (Doris ods_analytics.t1): Connection refused (os error 111)"
    ));
}

#[test]
fn idempotent_ddl_replay_blocks_key_column_drop_and_confirms_column_level_state() {
    // 1. DropColumn must NEVER misclassify illegal key/all-column drops or missing table/db as idempotent
    assert!(!is_idempotent_ddl_replay_error(
        &DdlEventKind::DropColumn,
        "errCode = 2, detailMessage = Can't drop key column 'id'"
    ));
    assert!(!is_idempotent_ddl_replay_error(
        &DdlEventKind::DropColumn,
        "Can't delete all columns with ALTER TABLE"
    ));
    assert!(!is_idempotent_ddl_replay_error(
        &DdlEventKind::DropColumn,
        "Table 'ods.t1' doesn't exist"
    ));
    assert!(!is_idempotent_ddl_replay_error(
        &DdlEventKind::DropColumn,
        "Unknown database 'ods'"
    ));
    assert!(is_idempotent_ddl_replay_error(
        &DdlEventKind::DropColumn,
        "Can't DROP 'obsolete_col'; check that column/key exists"
    ));
    assert!(is_idempotent_ddl_replay_error(
        &DdlEventKind::DropColumn,
        "Column 'obsolete_col' doesn't exist"
    ));

    // 2. AddColumn / DropTable / DropPartition / RenameTable error matchers
    assert!(is_idempotent_ddl_replay_error(
        &DdlEventKind::AddColumn,
        "errCode = 2, detailMessage = Column name[c1] is already used"
    ));
    assert!(!is_idempotent_ddl_replay_error(
        &DdlEventKind::AddColumn,
        "Table 'ods.t1' doesn't exist"
    ));
    assert!(is_idempotent_ddl_replay_error(
        &DdlEventKind::DropTable,
        "Table 'ods.t1' doesn't exist"
    ));
    assert!(is_idempotent_ddl_replay_error(
        &DdlEventKind::DropTable,
        "errCode = 2, detailMessage = Table 't1' not exist"
    ));
    assert!(!is_idempotent_ddl_replay_error(
        &DdlEventKind::DropTable,
        "Unknown database 'ods'"
    ));
    assert!(is_idempotent_ddl_replay_error(
        &DdlEventKind::DropPartition,
        "Error in list of partitions to DROP: partition 'p202601' does not exist"
    ));
    assert!(!is_idempotent_ddl_replay_error(
        &DdlEventKind::DropPartition,
        "Table 'ods.t1' doesn't exist"
    ));
    assert!(is_rename_table_replay_error("Table 'ods.old_t' does not exist"));
    assert!(is_rename_table_replay_error("Table 'ods.new_t' already exists"));
    assert!(!is_rename_table_replay_error("ERROR 42000 (1142): Access denied"));
    assert!(!is_rename_table_replay_error("Unknown database 'ods'"));

    // 3. Column-level live schema confirmation prevents false-positive idempotent success
    let schema_with_id_and_new = TableSchema {
        database: "ods".into(),
        table: "corp_account".into(),
        columns: vec![
            ColumnSchema::from_raw_type("id", "bigint"),
            ColumnSchema::from_raw_type("create_by", "varchar(64)"),
        ],
        primary_keys: vec!["id".into()],
        unique_keys: vec![],
        comment: None,
        table_model: Some("UNIQUE".into()),
    };
    assert!(confirm_column_ddl_state_on_schema(
        &DdlEventKind::AddColumn,
        "ALTER TABLE `ods`.`corp_account` ADD COLUMN `create_by` VARCHAR(64) NULL",
        Some(&schema_with_id_and_new)
    ));
    assert!(!confirm_column_ddl_state_on_schema(
        &DdlEventKind::AddColumn,
        "ALTER TABLE `ods`.`corp_account` ADD COLUMN `missing_col` VARCHAR(64) NULL",
        Some(&schema_with_id_and_new)
    ));
    assert!(confirm_column_ddl_state_on_schema(
        &DdlEventKind::DropColumn,
        "ALTER TABLE `ods`.`corp_account` DROP COLUMN `legacy_col`",
        Some(&schema_with_id_and_new)
    ));
    assert!(!confirm_column_ddl_state_on_schema(
        &DdlEventKind::DropColumn,
        "ALTER TABLE `ods`.`corp_account` DROP COLUMN `id`",
        Some(&schema_with_id_and_new)
    ));
    assert!(confirm_column_ddl_state_on_schema(
        &DdlEventKind::RenameColumn,
        "ALTER TABLE `ods`.`corp_account` RENAME COLUMN `created_by` `create_by`",
        Some(&schema_with_id_and_new)
    ));

    // When BOTH old and new columns exist, RenameColumn is a real conflict and must NOT confirm idempotent
    let schema_with_both = TableSchema {
        columns: vec![
            ColumnSchema::from_raw_type("id", "bigint"),
            ColumnSchema::from_raw_type("created_by", "varchar(64)"),
            ColumnSchema::from_raw_type("create_by", "varchar(64)"),
        ],
        ..schema_with_id_and_new.clone()
    };
    assert!(!confirm_column_ddl_state_on_schema(
        &DdlEventKind::RenameColumn,
        "ALTER TABLE `ods`.`corp_account` RENAME COLUMN `created_by` `create_by`",
        Some(&schema_with_both)
    ));
}

#[test]
fn idempotent_ddl_replay_handles_wrapped_alter_table_errors_and_strips_sql_context_cause() {
    // 1. Doris DROP COLUMN error wrapped by `Doris SQL failed: ALTER TABLE ...`
    // must NOT be misclassified as `missing_table`.
    let prod_err = Err::<(), anyhow::Error>(anyhow!(
        "ERROR HY000 (1105): errCode = 2, detailMessage = Column does not exists: target_user_id"
    ))
    .with_context(|| {
        "Server error: `ERROR HY000 (1105): errCode = 2, detailMessage = Column does not exists: target_user_id'"
    })
    .with_context(|| {
        "Doris SQL failed: ALTER TABLE `ods_dw`.`customer_flow_item` DROP COLUMN `target_user_id`"
    })
    .unwrap_err();

    let chained = format_ddl_error_chain(&prod_err);
    let cause = format_ddl_error_cause(&prod_err);
    assert!(chained.contains("Doris SQL failed: ALTER TABLE"));
    assert!(!cause.contains("Doris SQL failed:"));
    assert!(cause.contains("Column does not exists: target_user_id"));

    // BOTH the stripped cause AND the full chained string must classify as idempotent DropColumn
    assert!(is_idempotent_ddl_replay_error(&DdlEventKind::DropColumn, &cause));
    assert!(is_idempotent_ddl_replay_error(&DdlEventKind::DropColumn, &chained));
    assert_eq!(
        evaluate_ddl_error(DdlErrorPolicy::IgnoreIfConsistent, &cause),
        DdlErrorDecision::Ignore
    );
    assert_eq!(
        evaluate_ddl_error(DdlErrorPolicy::IgnoreIfConsistent, &chained),
        DdlErrorDecision::Ignore
    );

    // Live target schema confirmation confirms `target_user_id` is already absent
    let live_item_schema = TableSchema {
        database: "ods_dw".into(),
        table: "customer_flow_item".into(),
        columns: vec![
            ColumnSchema::from_raw_type("id", "int"),
            ColumnSchema::from_raw_type("run_id", "int"),
            ColumnSchema::from_raw_type("target_pool_id", "int"),
        ],
        primary_keys: vec!["id".into()],
        unique_keys: vec![],
        comment: None,
        table_model: Some("UNIQUE".into()),
    };
    assert!(confirm_column_ddl_state_on_schema(
        &DdlEventKind::DropColumn,
        "ALTER TABLE `ods_dw`.`customer_flow_item` DROP COLUMN `target_user_id`",
        Some(&live_item_schema)
    ));

    // 2. Wrapped DropPartition, PostgreSQL DropColumn, RustSQL DropColumn & RenameColumn
    let wrapped_drop_part = Err::<(), anyhow::Error>(anyhow!(
        "Error in list of partitions to DROP: partition 'p202601' does not exist"
    ))
    .with_context(|| "Doris SQL failed: ALTER TABLE `ods`.`orders` DROP PARTITION `p202601`")
    .unwrap_err();
    assert!(is_idempotent_ddl_replay_error(
        &DdlEventKind::DropPartition,
        &format_ddl_error_cause(&wrapped_drop_part)
    ));
    assert!(is_idempotent_ddl_replay_error(
        &DdlEventKind::DropPartition,
        &format_ddl_error_chain(&wrapped_drop_part)
    ));

    let pg_drop_col = Err::<(), anyhow::Error>(anyhow!(
        "db error: ERROR: column \"legacy\" of relation \"orders\" does not exist"
    ))
    .with_context(|| {
        "PostgreSQL execute_ddl failed: ALTER TABLE \"public\".\"orders\" DROP COLUMN \"legacy\""
    })
    .unwrap_err();
    assert!(is_idempotent_ddl_replay_error(
        &DdlEventKind::DropColumn,
        &format_ddl_error_cause(&pg_drop_col)
    ));
    assert!(is_idempotent_ddl_replay_error(
        &DdlEventKind::DropColumn,
        &format_ddl_error_chain(&pg_drop_col)
    ));

    let rustsql_drop_col = Err::<(), anyhow::Error>(anyhow!("no such column: legacy"))
        .with_context(|| "RustSQL execute_ddl 失败: ALTER TABLE \"orders\" DROP COLUMN \"legacy\"")
        .unwrap_err();
    assert!(is_idempotent_ddl_replay_error(
        &DdlEventKind::DropColumn,
        &format_ddl_error_cause(&rustsql_drop_col)
    ));
    assert!(is_rename_column_replay_error(&format_ddl_error_cause(
        &rustsql_drop_col
    )));

    // 3. Poisoned SQL comments mentioning "already exists" or "Table x doesn't exist" must NOT
    // pollute classification when using `format_ddl_error_cause`
    let poisoned_comment_err = Err::<(), anyhow::Error>(anyhow!("Connection reset by peer"))
        .with_context(|| {
            "Doris SQL failed: ALTER TABLE `ods`.`t1` ADD COLUMN `c1` VARCHAR(64) COMMENT 'already exists; Table t1 does not exist'"
        })
        .unwrap_err();
    let poisoned_cause = format_ddl_error_cause(&poisoned_comment_err);
    assert_eq!(poisoned_cause, "Connection reset by peer");
    assert!(!is_idempotent_ddl_replay_error(
        &DdlEventKind::AddColumn,
        &poisoned_cause
    ));
    assert_eq!(
        evaluate_ddl_error(DdlErrorPolicy::IgnoreIfConsistent, &poisoned_cause),
        DdlErrorDecision::Fail
    );

    // Fallback when error has no inner cause besides wrapper
    let bare_wrapper = anyhow!("Doris SQL failed: connection pool exhausted");
    assert_eq!(
        format_ddl_error_cause(&bare_wrapper),
        "Doris SQL failed: connection pool exhausted"
    );

    // 4. Real missing table / database wrapped in ALTER TABLE must STILL be blocked on column/partition
    // DDL and allowed on DropTable / RenameTable
    let real_missing_tbl = Err::<(), anyhow::Error>(anyhow!(
        "Server error: `ERROR HY000 (1105): errCode = 2, detailMessage = Table 'ods.t1' doesn't exist'"
    ))
    .with_context(|| "Doris SQL failed: ALTER TABLE `ods`.`t1` DROP COLUMN `c1`")
    .unwrap_err();
    let mt_cause = format_ddl_error_cause(&real_missing_tbl);
    let mt_chain = format_ddl_error_chain(&real_missing_tbl);
    assert!(!is_idempotent_ddl_replay_error(&DdlEventKind::DropColumn, &mt_cause));
    assert!(!is_idempotent_ddl_replay_error(&DdlEventKind::DropColumn, &mt_chain));
    assert!(!is_rename_column_replay_error(&mt_cause));
    assert!(!is_rename_column_replay_error(&mt_chain));
    assert!(is_idempotent_ddl_replay_error(&DdlEventKind::DropTable, &mt_cause));
    assert!(is_rename_table_replay_error(&mt_cause));

    let pg_missing_tbl = Err::<(), anyhow::Error>(anyhow!(
        "db error: ERROR: relation \"public.t1\" does not exist"
    ))
    .with_context(|| "PostgreSQL execute_ddl failed: ALTER TABLE \"public\".\"t1\" DROP COLUMN \"c1\"")
    .unwrap_err();
    assert!(!is_idempotent_ddl_replay_error(
        &DdlEventKind::DropColumn,
        &format_ddl_error_cause(&pg_missing_tbl)
    ));
    assert!(!is_rename_column_replay_error(&format_ddl_error_cause(
        &pg_missing_tbl
    )));

    let rustsql_missing_tbl = Err::<(), anyhow::Error>(anyhow!("no such table: orders"))
        .with_context(|| "RustSQL execute_ddl 失败: DROP TABLE \"orders\"")
        .unwrap_err();
    assert!(is_idempotent_ddl_replay_error(
        &DdlEventKind::DropTable,
        &format_ddl_error_cause(&rustsql_missing_tbl)
    ));
    assert!(!is_idempotent_ddl_replay_error(
        &DdlEventKind::DropColumn,
        &format_ddl_error_cause(&rustsql_missing_tbl)
    ));

    let missing_db = anyhow!("Database 'ods' does not exist");
    assert!(!is_rename_table_replay_error(&format_ddl_error_cause(
        &missing_db
    )));
    assert!(!is_rename_column_replay_error(&format_ddl_error_cause(
        &missing_db
    )));
}

#[tokio::test]
async fn generic_catalog_ddl_doris_fallbacks_idempotent_confirm_and_ephemeral_table_detection() {
    use async_trait::async_trait;
    use rustcdc_protocol::ResourceId;
    use std::collections::VecDeque;
    use std::sync::Mutex as StdMutex;

    // 1. Ephemeral source table detection only matches exact `MySQL table {db}.{tbl} not found`
    assert!(is_mysql_source_table_not_found(
        &anyhow!("MySQL table app_db.tmp_ephemeral not found"),
        "app_db",
        "tmp_ephemeral"
    ));
    assert!(!is_mysql_source_table_not_found(
        &anyhow!("MySQL table app_db.other_table not found"),
        "app_db",
        "tmp_ephemeral"
    ));
    assert!(!is_mysql_source_table_not_found(
        &anyhow!("Connection timed out"),
        "app_db",
        "tmp_ephemeral"
    ));

    // 2. `confirm_column_ddl_state_on_schema` checks ModifyColumn existence on live target
    let live_schema = TableSchema {
        database: "ods".into(),
        table: "orders".into(),
        columns: vec![
            ColumnSchema::from_raw_type("id", "bigint"),
            {
                let mut c = ColumnSchema::from_raw_type("status", "varchar(64)");
                c.default_value = Some("pending".into());
                c
            },
            ColumnSchema::from_raw_type("create_by", "varchar(64)"),
        ],
        primary_keys: vec!["id".into()],
        unique_keys: vec![],
        comment: None,
        table_model: Some("UNIQUE".into()),
    };
    assert!(confirm_column_ddl_state_on_schema(
        &DdlEventKind::ModifyColumn,
        "ALTER TABLE `ods`.`orders` MODIFY COLUMN `status` VARCHAR(128) NULL",
        Some(&live_schema)
    ));
    assert!(!confirm_column_ddl_state_on_schema(
        &DdlEventKind::ModifyColumn,
        "ALTER TABLE `ods`.`orders` MODIFY COLUMN `ghost_col` VARCHAR(128) NULL",
        Some(&live_schema)
    ));

    // 3. MockCatalogClient to test generic realtime Doris fallbacks + idempotent confirmation
    struct MockCatalog {
        ddl_results: StdMutex<VecDeque<Result<bool>>>,
        executed_sqls: StdMutex<Vec<String>>,
        schemas: StdMutex<HashMap<(String, String), TableSchema>>,
    }

    #[async_trait]
    impl CatalogClient for MockCatalog {
        async fn ping(&self) -> Result<()> {
            Ok(())
        }
        async fn list_namespaces(&self) -> Result<Vec<String>> {
            Ok(vec![])
        }
        async fn list_resources(&self, _namespace: &str) -> Result<Vec<String>> {
            Ok(vec![])
        }
        async fn introspect_schema(&self, resource: &ResourceId) -> Result<TableSchema> {
            self.schemas
                .lock()
                .unwrap()
                .get(&(
                    resource.namespace.to_ascii_lowercase(),
                    resource.name.to_ascii_lowercase(),
                ))
                .cloned()
                .ok_or_else(|| anyhow!("table {}.{} not found", resource.namespace, resource.name))
        }
        async fn ensure_resource(
            &self,
            _resource: &ResourceId,
            _source_schema: &TableSchema,
            _opts: &CreateTableOptions,
        ) -> Result<()> {
            Ok(())
        }
        async fn execute_ddl(&self, ddl: &str) -> Result<bool> {
            self.executed_sqls.lock().unwrap().push(ddl.to_string());
            self.ddl_results
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or(Ok(true))
        }
    }

    let mut schema_map = HashMap::new();
    schema_map.insert(("ods".to_string(), "orders".to_string()), live_schema.clone());
    let target_res = ResourceId::new("ods", "orders");

    // 3a. Doris fallback chain: Table is not NORMAL -> retry -> nullable->NOT NULL -> cannot change default -> Ok
    let catalog = MockCatalog {
        ddl_results: StdMutex::new(VecDeque::from([
            Err(anyhow!("errCode = 2, detailMessage = Table[orders]'s state(SCHEMA_CHANGE) is not NORMAL")
                .context("Doris SQL failed: ALTER TABLE `ods`.`orders` MODIFY COLUMN `status` VARCHAR(128) NOT NULL DEFAULT \"new\"")),
            Err(anyhow!("errCode = 2, detailMessage = Can not change from nullable to non-nullable")
                .context("Doris SQL failed: ALTER TABLE `ods`.`orders` MODIFY COLUMN `status` VARCHAR(128) NOT NULL DEFAULT \"new\"")),
            Err(anyhow!("errCode = 2, detailMessage = Can not change default value")
                .context("Doris SQL failed: ALTER TABLE `ods`.`orders` MODIFY COLUMN `status` VARCHAR(128) NULL DEFAULT \"new\"")),
            Ok(true),
        ])),
        executed_sqls: StdMutex::new(Vec::new()),
        schemas: StdMutex::new(schema_map.clone()),
    };
    let (res, final_sql) = execute_catalog_ddl_with_doris_fallbacks_inner(
        &catalog,
        EngineType::Doris,
        &DdlEventKind::ModifyColumn,
        &target_res,
        "ALTER TABLE `ods`.`orders` MODIFY COLUMN `status` VARCHAR(128) NOT NULL DEFAULT \"new\"",
        Duration::from_millis(0),
        3,
    )
    .await;
    assert!(res.unwrap());
    assert_eq!(
        final_sql,
        "ALTER TABLE `ods`.`orders` MODIFY COLUMN `status` VARCHAR(128) NULL DEFAULT \"pending\""
    );
    assert_eq!(catalog.executed_sqls.lock().unwrap().len(), 4);

    // 3b. Doris ADD COLUMN invalid default fallback relaxes DEFAULT + NOT NULL
    let add_catalog = MockCatalog {
        ddl_results: StdMutex::new(VecDeque::from([
            Err(anyhow!("errCode = 2, detailMessage = Invalid default value for 'ts'")
                .context("Doris SQL failed: ALTER TABLE `ods`.`orders` ADD COLUMN `ts` DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3)")),
            Ok(true),
        ])),
        executed_sqls: StdMutex::new(Vec::new()),
        schemas: StdMutex::new(schema_map.clone()),
    };
    let (add_res, add_final_sql) = execute_catalog_ddl_with_doris_fallbacks_inner(
        &add_catalog,
        EngineType::Doris,
        &DdlEventKind::AddColumn,
        &target_res,
        "ALTER TABLE `ods`.`orders` ADD COLUMN `ts` DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3)",
        Duration::from_millis(0),
        2,
    )
    .await;
    assert!(add_res.unwrap());
    assert_eq!(
        add_final_sql,
        "ALTER TABLE `ods`.`orders` ADD COLUMN `ts` DATETIME(3) NULL"
    );

    // 3c. Generic catalog idempotent replay confirmation for DropColumn, AddColumn, RenameColumn, RenameTable, DropTable
    let (drop_ok, drop_ts) = confirm_ddl_idempotent_replay_on_catalog(
        &catalog,
        &DdlEventKind::DropColumn,
        &target_res,
        None,
        "ALTER TABLE `ods`.`orders` DROP COLUMN `target_user_id`",
        "errCode = 2, detailMessage = Column does not exists: target_user_id",
    )
    .await;
    assert!(drop_ok);
    assert!(drop_ts.is_some());

    // Dropping an existing column must NOT falsely confirm idempotent
    let (drop_existing_ok, _) = confirm_ddl_idempotent_replay_on_catalog(
        &catalog,
        &DdlEventKind::DropColumn,
        &target_res,
        None,
        "ALTER TABLE `ods`.`orders` DROP COLUMN `status`",
        "errCode = 2, detailMessage = Column does not exists: status",
    )
    .await;
    assert!(!drop_existing_ok);

    let (add_ok, _) = confirm_ddl_idempotent_replay_on_catalog(
        &catalog,
        &DdlEventKind::AddColumn,
        &target_res,
        None,
        "ALTER TABLE `ods`.`orders` ADD COLUMN `create_by` VARCHAR(64) NULL",
        "Duplicate column name 'create_by'",
    )
    .await;
    assert!(add_ok);

    let (ren_col_ok, _) = confirm_ddl_idempotent_replay_on_catalog(
        &catalog,
        &DdlEventKind::RenameColumn,
        &target_res,
        None,
        "ALTER TABLE `ods`.`orders` RENAME COLUMN `created_by` `create_by`",
        "errCode = 2, detailMessage = Column name[create_by] is already used",
    )
    .await;
    assert!(ren_col_ok);

    // RenameTable confirms when old table is absent and new table exists
    let old_res = ResourceId::new("ods", "orders_old");
    let (ren_tbl_ok, ren_tbl_ts) = confirm_ddl_idempotent_replay_on_catalog(
        &catalog,
        &DdlEventKind::RenameTable,
        &old_res,
        Some(&target_res),
        "ALTER TABLE `ods`.`orders_old` RENAME `orders`",
        "Table 'ods.orders_old' doesn't exist",
    )
    .await;
    assert!(ren_tbl_ok);
    assert_eq!(ren_tbl_ts.unwrap().table, "orders");

    // DropTable confirms when table is already gone
    let (drop_tbl_ok, drop_tbl_ts) = confirm_ddl_idempotent_replay_on_catalog(
        &catalog,
        &DdlEventKind::DropTable,
        &old_res,
        None,
        "DROP TABLE `ods`.`orders_old`",
        "Unknown table 'orders_old'",
    )
    .await;
    assert!(drop_tbl_ok);
    assert!(drop_tbl_ts.is_none());
}

#[tokio::test]
async fn ddl_failure_isolation_classifier_and_state_transition() {
    // 1. Table-specific incompatible DDL errors under AutoApply MUST isolate only the single table
    assert!(should_isolate_table_on_ddl_failure(
        DdlAction::AutoApply,
        "shop",
        "goods_warehouse",
        "Server error: `ERROR HY000 (1105): errCode = 2, detailMessage = Can not change DATETIMEV2 to VARCHAR`",
        "Doris SQL failed: ALTER TABLE `ods_analytics`.`goods_warehouse` MODIFY COLUMN `UpdateSource` VARCHAR(256) NULL: Can not change DATETIMEV2 to VARCHAR",
    ));
    assert!(should_isolate_table_on_ddl_failure(
        DdlAction::AutoApply,
        "shop",
        "goods_warehouse",
        "Doris schema change cancelled on ods.goods_warehouse: invalid cast",
        "Doris schema change cancelled on ods.goods_warehouse: invalid cast",
    ));
    assert!(should_isolate_table_on_ddl_failure(
        DdlAction::AutoApply,
        "shop",
        "goods_warehouse",
        "无法解析的 ALTER TABLE 语句",
        "无法解析的 ALTER TABLE 语句",
    ));

    // 2. Explicit ErrorStop / Ignore policies, empty table names, fencing, auth, missing DB, and
    //    connectivity/timeout errors MUST NOT be downgraded to single-table isolation
    assert!(!should_isolate_table_on_ddl_failure(
        DdlAction::ErrorStop,
        "shop",
        "goods_warehouse",
        "DDL blocked by ErrorStop policy",
        "DDL blocked by ErrorStop policy",
    ));
    assert!(!should_isolate_table_on_ddl_failure(
        DdlAction::Ignore,
        "shop",
        "goods_warehouse",
        "Can not change DATETIMEV2 to VARCHAR",
        "Can not change DATETIMEV2 to VARCHAR",
    ));
    assert!(!should_isolate_table_on_ddl_failure(
        DdlAction::AutoApply,
        "",
        "goods_warehouse",
        "Can not change DATETIMEV2 to VARCHAR",
        "Can not change DATETIMEV2 to VARCHAR",
    ));
    assert!(!should_isolate_table_on_ddl_failure(
        DdlAction::AutoApply,
        "shop",
        "goods_warehouse",
        "Can not change DATETIMEV2 to VARCHAR",
        "FENCING_CONFLICT: stale token",
    ));
    assert!(!should_isolate_table_on_ddl_failure(
        DdlAction::AutoApply,
        "shop",
        "goods_warehouse",
        "Access denied for user 'rustcdc'",
        "Access denied for user 'rustcdc'",
    ));
    assert!(!should_isolate_table_on_ddl_failure(
        DdlAction::AutoApply,
        "shop",
        "goods_warehouse",
        "Unknown database 'ods_analytics'",
        "Unknown database 'ods_analytics'",
    ));
    assert!(!should_isolate_table_on_ddl_failure(
        DdlAction::AutoApply,
        "shop",
        "goods_warehouse",
        "Connection reset by peer",
        "Connection reset by peer",
    ));
    assert!(!should_isolate_table_on_ddl_failure(
        DdlAction::AutoApply,
        "shop",
        "goods_warehouse",
        "Timed out waiting for Doris schema change on ods.goods_warehouse",
        "Timed out waiting for Doris schema change on ods.goods_warehouse",
    ));
    assert!(is_global_or_transient_ddl_error("Broken pipe"));
    assert!(!is_global_or_transient_ddl_error(
        "errCode = 2, detailMessage = Can not change DATETIMEV2 to VARCHAR"
    ));

    // 3. `isolate_table_after_ddl_failure` isolates ONLY the affected table (PausedError + row_skip +
    //    buffer cleanup + paused_at_pos anchored) while leaving sibling Streaming tables untouched
    let schemas: SharedSchemas = Arc::new(StdRwLock::new(HashMap::new()));
    let buffers: SharedBuffers = Arc::new(Mutex::new(PendingBufferState::default()));
    let row_skip: SharedRowSkip = Arc::new(StdRwLock::new(RowSkipSnapshot::default()));
    let mut cp_init = CheckpointState::new(99, 5);
    cp_init.phase = TaskPhase::Incremental;
    let binlog_pos = BinlogPosition {
        file: "mysql-bin.000100".to_string(),
        pos: 4096,
        gtid_set: Some("uuid-1:1-50".to_string()),
    };
    cp_init.binlog = Some(binlog_pos.clone());
    let gw_key = CheckpointState::table_key("shop", "goods_warehouse");
    let ord_key = CheckpointState::table_key("shop", "orders");
    cp_init.tables.insert(
        gw_key.clone(),
        TableCheckpointState {
            source_db: "shop".into(),
            source_table: "goods_warehouse".into(),
            target_db: "ods_analytics".into(),
            target_table: "goods_warehouse".into(),
            stage: TableStage::Streaming,
            committed_pos: Some(BinlogPosition {
                file: "mysql-bin.000100".to_string(),
                pos: 2048,
                gtid_set: Some("uuid-1:1-40".to_string()),
            }),
            ..Default::default()
        },
    );
    cp_init.tables.insert(
        ord_key.clone(),
        TableCheckpointState {
            source_db: "shop".into(),
            source_table: "orders".into(),
            target_db: "ods_analytics".into(),
            target_table: "orders".into(),
            stage: TableStage::Streaming,
            committed_pos: Some(binlog_pos.clone()),
            ..Default::default()
        },
    );
    {
        let mut b = buffers.lock().await;
        b.push_event(
            gw_key.clone(),
            DmlOp::Insert,
            RowRecord {
                columns: vec![],
                values: vec![],
            },
            0,
        );
        b.push_event(
            ord_key.clone(),
            DmlOp::Insert,
            RowRecord {
                columns: vec![],
                values: vec![],
            },
            0,
        );
    }
    let checkpoint = Arc::new(Mutex::new(cp_init));

    let isolated_key = isolate_table_after_ddl_failure(
        "shop",
        "goods_warehouse",
        "ods_analytics",
        "goods_warehouse",
        "DDL 失败测试隔离".to_string(),
        &schemas,
        &buffers,
        &row_skip,
        &checkpoint,
    )
    .await;
    assert_eq!(isolated_key, gw_key);
    {
        let cp = checkpoint.lock().await;
        let gw = cp.tables.get(&gw_key).unwrap();
        assert_eq!(gw.stage, TableStage::PausedError);
        assert_eq!(gw.last_error.as_deref(), Some("DDL 失败测试隔离"));
        assert_eq!(gw.paused_at_pos.as_ref().map(|p| p.pos), Some(2048));
        let ord = cp.tables.get(&ord_key).unwrap();
        assert_eq!(ord.stage, TableStage::Streaming);
        assert!(ord.last_error.is_none());
    }
    {
        let rs = row_skip.read().unwrap();
        assert!(rs.paused_tables.contains("shop.goods_warehouse"));
        assert!(!rs.paused_tables.contains("shop.orders"));
    }
    {
        let b = buffers.lock().await;
        assert!(!b.tables.contains_key(&gw_key));
        assert!(b.tables.contains_key(&ord_key));
    }

    // 4. Isolating a brand-new table (e.g. failed CreateTable) inserts a PausedError entry
    let new_key = isolate_table_after_ddl_failure(
        "shop",
        "brand_new_tbl",
        "ods_analytics",
        "brand_new_tbl",
        "CreateTable 失败隔离".to_string(),
        &schemas,
        &buffers,
        &row_skip,
        &checkpoint,
    )
    .await;
    assert_eq!(new_key, "shop.brand_new_tbl");
    let cp = checkpoint.lock().await;
    let nt = cp.tables.get(&new_key).unwrap();
    assert_eq!(nt.stage, TableStage::PausedError);
    assert_eq!(nt.paused_at_pos.as_ref().map(|p| p.pos), Some(4096));
}

#[test]
fn shadow_rebuild_naming_fanin_catchup_config_and_restart_recovery() {
    // 1. Shadow & backup names obey MySQL/Doris 64-byte identifier limit including UTF-8 & long names
    let s1 = build_rebuild_shadow_table_name("goods_warehouse", "a1b2c3d4");
    assert_eq!(s1, "goods_warehouse__rcdc_rb_a1b2c3d4");
    assert!(s1.len() <= 64);

    let b1 = build_rebuild_backup_table_name("goods_warehouse", "DEAD_BEEF_99");
    assert_eq!(b1, "goods_warehouse__rcdc_bk_deadbeef");
    assert!(b1.len() <= 64);

    let long_name = "a".repeat(80);
    let s_long = build_rebuild_shadow_table_name(&long_name, "12345678");
    assert_eq!(s_long.len(), 64);
    assert!(s_long.ends_with("__rcdc_rb_12345678"));
    assert_ne!(s_long, long_name);

    let utf8_long = "仓库明细表".repeat(20);
    let s_utf8 = build_rebuild_shadow_table_name(&utf8_long, "!");
    assert!(s_utf8.len() <= 64);
    assert!(s_utf8.ends_with("__rcdc_rb_00000000"));

    // 2. Shared fan-in target detection
    let mut cfg: RealtimeTaskConfig = serde_json::from_value(serde_json::json!({
        "task_type": "whole_db",
        "source": {
            "engine_type": "mysql",
            "data_source_id": 1,
            "scope_mode": "selected_tables",
            "selected_tables": [{"database": "shop", "table": "goods_warehouse"}]
        },
        "target": {
            "engine_type": "doris",
            "data_source_id": 2,
            "db_match_strategy": "custom",
            "custom_db_name": "ods_analytics"
        }
    }))
    .unwrap();
    let schemas: SharedSchemas = Arc::new(StdRwLock::new(HashMap::new()));
    let mut cp = CheckpointState::new(10, 1);
    cp.tables.insert(
        "shop.goods_warehouse".into(),
        TableCheckpointState {
            source_db: "shop".into(),
            source_table: "goods_warehouse".into(),
            target_db: "ods_analytics".into(),
            target_table: "goods_warehouse".into(),
            stage: TableStage::Streaming,
            ..Default::default()
        },
    );
    cp.tables.insert(
        "shop.orders".into(),
        TableCheckpointState {
            source_db: "shop".into(),
            source_table: "orders".into(),
            target_db: "ods_analytics".into(),
            target_table: "orders".into(),
            stage: TableStage::Streaming,
            ..Default::default()
        },
    );
    assert!(!is_shared_fanin_target_table(
        &cfg,
        &schemas,
        &cp,
        "shop",
        "goods_warehouse",
        "ods_analytics",
        "goods_warehouse",
    ));
    // Two sharded source tables mapping to the same target table -> MUST detect as shared fan-in
    cp.tables.insert(
        "shop_shard2.goods_warehouse".into(),
        TableCheckpointState {
            source_db: "shop_shard2".into(),
            source_table: "goods_warehouse".into(),
            target_db: "ods_analytics".into(),
            target_table: "goods_warehouse".into(),
            stage: TableStage::Streaming,
            ..Default::default()
        },
    );
    assert!(is_shared_fanin_target_table(
        &cfg,
        &schemas,
        &cp,
        "shop",
        "goods_warehouse",
        "ods_analytics",
        "goods_warehouse",
    ));
    cp.tables.remove("shop_shard2.goods_warehouse");
    // Multi-source extra_data_source_ids -> MUST detect as shared fan-in
    cfg.source.extra_data_source_ids = vec![99];
    assert!(is_shared_fanin_target_table(
        &cfg,
        &schemas,
        &cp,
        "shop",
        "goods_warehouse",
        "ods_analytics",
        "goods_warehouse",
    ));
    cfg.source.extra_data_source_ids.clear();

    // 3. `build_catchup_target_config` redirects DDLs to the shadow table while preserving overrides
    cfg.target.table_overrides.push(TableMappingOverride {
        source_db: "shop".into(),
        source_table: "goods_warehouse".into(),
        target_db: Some("ods_analytics".into()),
        target_table: Some("goods_warehouse".into()),
        custom_primary_keys: vec![],
        column_type_overrides: BTreeMap::from([("UpdateSource".into(), "VARCHAR(256)".into())]),
        excluded_columns: vec!["secret_col".into()],
        buckets: None,
        where_filter: None,
        custom_sql: None,
        custom_sql_pk_column: None,
        field_mappings: vec![],
    });
    let shadow_meta = TableRuntimeMeta {
        source_db: "shop".into(),
        source_table: "goods_warehouse".into(),
        target_db: "ods_analytics".into(),
        target_table: "goods_warehouse__rcdc_rb_a1b2c3d4".into(),
        source_schema: TableSchema {
            database: "shop".into(),
            table: "goods_warehouse".into(),
            columns: vec![],
            primary_keys: vec![],
            unique_keys: vec![],
            comment: None,
            table_model: None,
        },
        target_schema: TableSchema {
            database: "ods_analytics".into(),
            table: "goods_warehouse__rcdc_rb_a1b2c3d4".into(),
            columns: vec![],
            primary_keys: vec![],
            unique_keys: vec![],
            comment: None,
            table_model: Some("UNIQUE".into()),
        },
        target_is_unique: true,
        override_cfg: None,
        effective_field_mappings: vec![],
        row_filter: None,
        last_ddl_pos: None,
    };
    let patched_cfg = build_catchup_target_config(&cfg.target, &shadow_meta);
    let (r_db, r_tbl) = resolve_target_names("shop", "goods_warehouse", &patched_cfg);
    assert_eq!(r_db, "ods_analytics");
    assert_eq!(r_tbl, "goods_warehouse__rcdc_rb_a1b2c3d4");
    assert_eq!(patched_cfg.table_overrides[0].excluded_columns, vec!["secret_col"]);
    assert_eq!(
        patched_cfg.table_overrides[0]
            .column_type_overrides
            .get("UpdateSource")
            .map(String::as_str),
        Some("VARCHAR(256)")
    );
    // Sibling table remains unaffected
    let (ord_db, ord_tbl) = resolve_target_names("shop", "orders", &patched_cfg);
    assert_eq!((ord_db.as_str(), ord_tbl.as_str()), ("ods_analytics", "orders"));

    // 4. Restart recovery for interrupted shadow-table rebuilds NEVER promotes before atomic swap
    //    and ALWAYS routes to Phase-2 background resume (even for a 1-table task!)
    let mut cp_1tbl = CheckpointState::new(77, 2);
    cp_1tbl.phase = TaskPhase::Incremental;
    let gb = BinlogPosition {
        file: "mysql-bin.000010".into(),
        pos: 500,
        gtid_set: None,
    };
    cp_1tbl.binlog = Some(gb.clone());
    cp_1tbl.tables.insert(
        "shop.goods_warehouse".into(),
        TableCheckpointState {
            source_db: "shop".into(),
            source_table: "goods_warehouse".into(),
            target_db: "ods_analytics".into(),
            target_table: "goods_warehouse".into(),
            stage: TableStage::Recovering,
            paused_at_pos: Some(BinlogPosition {
                file: "mysql-bin.000010".into(),
                pos: 900,
                gtid_set: None,
            }),
            rebuild_shadow_table: Some("goods_warehouse__rcdc_rb_a1b2c3d4".into()),
            ..Default::default()
        },
    );
    let auto_rec = reconcile_interrupted_recovering_tables(&mut cp_1tbl);
    assert!(auto_rec.is_empty());
    let entry = cp_1tbl.tables.get("shop.goods_warehouse").unwrap();
    assert_eq!(entry.stage, TableStage::Snapshotting);
    assert_eq!(
        entry.rebuild_shadow_table.as_deref(),
        Some("goods_warehouse__rcdc_rb_a1b2c3d4")
    );
    let (phase1, bg_resume) = partition_startup_snapshot_tables(&cp_1tbl);
    assert!(phase1.is_empty(), "shadow rebuild must never run in Phase 1");
    assert_eq!(bg_resume, vec!["shop.goods_warehouse".to_string()]);

    // Missing paused_at_pos on interrupted shadow Recovering falls back safely to PausedError
    let mut cp_missing = CheckpointState::new(78, 2);
    cp_missing.phase = TaskPhase::Incremental;
    cp_missing.binlog = Some(gb);
    cp_missing.tables.insert(
        "shop.bad".into(),
        TableCheckpointState {
            source_db: "shop".into(),
            source_table: "bad".into(),
            target_db: "ods".into(),
            target_table: "bad".into(),
            stage: TableStage::Recovering,
            paused_at_pos: None,
            rebuild_shadow_table: Some("bad__rcdc_rb_11111111".into()),
            ..Default::default()
        },
    );
    let _ = reconcile_interrupted_recovering_tables(&mut cp_missing);
    let bad = cp_missing.tables.get("shop.bad").unwrap();
    assert_eq!(bad.stage, TableStage::PausedError);
    assert!(bad.rebuild_shadow_table.is_none());
    assert!(bad.last_error.is_some());
}

#[tokio::test]
async fn recover_pending_doris_2pc_clears_when_sibling_abort_reports_is_aborted_or_unknown_tx() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    let fe_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let fe_port = fe_listener.local_addr().unwrap().port();
    let fe_srv = tokio::spawn(async move {
        // Request 1: commit txn 9001 -> "transaction 9001 is aborted"
        // Request 2: abort sibling txn 9002 -> "transaction 9002 is aborted"
        // Request 3: abort sibling txn 9003 -> "unknown transaction 9003"
        let responses = [
            r#"{"status":"Fail","msg":"transaction [9001] is aborted"}"#,
            r#"{"status":"Fail","msg":"transaction [9002] is aborted"}"#,
            r#"{"status":"Fail","msg":"unknown transaction 9003"}"#,
        ];
        for body in responses {
            let (mut sock, _) = fe_listener.accept().await.unwrap();
            let mut buf = [0u8; 4096];
            let _ = sock.read(&mut buf).await;
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            let _ = sock.write_all(resp.as_bytes()).await;
            let _ = sock.shutdown().await;
        }
    });

    let doris_ds = DataSourceSpec {
        id: 1,
        name: "doris-2pc-aborted".into(),
        engine_type: EngineType::Doris,
        protocol: Some("http".into()),
        host: "127.0.0.1".into(),
        port: 9030,
        http_port: Some(fe_port),
        database: "ods".into(),
        username: "root".into(),
        password: String::new(),
        verify_ssl: false,
        extra_config: BTreeMap::new(),
    };
    let adv = EffectiveAdvancedParams::default();
    let loader = DorisStreamLoader::new(doris_ds.clone(), &adv).unwrap();
    let sql_client = rustcdc_connector_doris::DorisSqlClient::connect(&doris_ds, &adv).unwrap();
    let sink = RealtimeSinkClient::Doris {
        sql: sql_client,
        loader,
    };

    let dir = tempfile::tempdir().unwrap();
    let wal = LocalCheckpointStore::new(dir.path().join("task_2pc_aborted_siblings.wal.json"));
    let persist_lock = Arc::new(Mutex::new(()));

    let mut cp = CheckpointState::new(711, 1);
    for (tid, tbl) in [(9001, "t1"), (9002, "t2"), (9003, "t3")] {
        cp.pending_2pc_txns.push(Pending2PcTxn {
            target_db: "ods".into(),
            target_table: tbl.into(),
            txn_id: tid,
            label: format!("lbl_{}", tid),
            source_key: Some(format!("app.{}", tbl)),
            ..Default::default()
        });
    }
    let cp_arc = Arc::new(Mutex::new(cp));

    recover_pending_doris_2pc(711, &sink, &cp_arc, &persist_lock, &wal, None, None)
        .await
        .expect("expired multi-table 2PC whose siblings all report is aborted / unknown transaction must clear cleanly");
    fe_srv.abort();
    assert!(cp_arc.lock().await.pending_2pc_txns.is_empty());
}

#[tokio::test]
async fn recover_snapshot_pending_doris_2pc_atomically_promotes_chunk_and_cursor_only_when_committed() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    let fe_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let fe_port = fe_listener.local_addr().unwrap().port();
    let fe_srv = tokio::spawn(async move {
        // 1 & 2: chunk 3 two-txn group -> both succeed
        // 3: keyset page cursor ["100"] -> already visible (idempotent commit)
        // 4: chunk 4 -> already aborted (must NOT mark chunk 4 completed!)
        let responses = [
            r#"{"status":"Success","msg":"OK"}"#,
            r#"{"status":"Success","msg":"OK"}"#,
            r#"{"status":"Fail","msg":"transaction [8103] is already visible"}"#,
            r#"{"status":"Fail","msg":"transaction [8104] is aborted"}"#,
        ];
        for body in responses {
            let (mut sock, _) = fe_listener.accept().await.unwrap();
            let mut buf = [0u8; 4096];
            let _ = sock.read(&mut buf).await;
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            let _ = sock.write_all(resp.as_bytes()).await;
            let _ = sock.shutdown().await;
        }
    });

    let doris_ds = DataSourceSpec {
        id: 1,
        name: "doris-snap-2pc-progress".into(),
        engine_type: EngineType::Doris,
        protocol: Some("http".into()),
        host: "127.0.0.1".into(),
        port: 9030,
        http_port: Some(fe_port),
        database: "ods".into(),
        username: "root".into(),
        password: String::new(),
        verify_ssl: false,
        extra_config: BTreeMap::new(),
    };
    let adv = EffectiveAdvancedParams::default();
    let loader = DorisStreamLoader::new(doris_ds.clone(), &adv).unwrap();
    let sql_client = rustcdc_connector_doris::DorisSqlClient::connect(&doris_ds, &adv).unwrap();
    let sink = RealtimeSinkClient::Doris {
        sql: sql_client,
        loader,
    };

    let dir = tempfile::tempdir().unwrap();
    let wal = LocalCheckpointStore::new(dir.path().join("task_snap_2pc_promote.wal.json"));
    let persist_lock = Arc::new(Mutex::new(()));

    let mut cp = CheckpointState::new(712, 1);
    cp.tables.insert(
        "app.orders".into(),
        TableCheckpointState {
            source_db: "app".into(),
            source_table: "orders".into(),
            target_db: "ods".into(),
            target_table: "orders".into(),
            stage: TableStage::Snapshotting,
            ..Default::default()
        },
    );
    cp.tables.insert(
        "app.events".into(),
        TableCheckpointState {
            source_db: "app".into(),
            source_table: "events".into(),
            target_db: "ods".into(),
            target_table: "events".into(),
            stage: TableStage::Snapshotting,
            ..Default::default()
        },
    );
    // Unit 1: chunk 3 with 2 txns on app.orders (500 rows)
    cp.snapshot_pending_2pc_txns.push(Pending2PcTxn {
        target_db: "ods".into(),
        target_table: "orders".into(),
        txn_id: 8101,
        label: "snap_c3_1".into(),
        source_key: Some("app.orders".into()),
        snapshot_chunk_id: Some(3),
        snapshot_next_cursor: None,
        snapshot_rows: Some(500),
    });
    cp.snapshot_pending_2pc_txns.push(Pending2PcTxn {
        target_db: "ods".into(),
        target_table: "orders".into(),
        txn_id: 8102,
        label: "snap_c3_2".into(),
        source_key: Some("app.orders".into()),
        snapshot_chunk_id: Some(3),
        snapshot_next_cursor: None,
        snapshot_rows: Some(500),
    });
    // Unit 2: keyset page cursor ["100"] on app.events (250 rows)
    cp.snapshot_pending_2pc_txns.push(Pending2PcTxn {
        target_db: "ods".into(),
        target_table: "events".into(),
        txn_id: 8103,
        label: "snap_ks_1".into(),
        source_key: Some("app.events".into()),
        snapshot_chunk_id: None,
        snapshot_next_cursor: Some(vec!["100".into()]),
        snapshot_rows: Some(250),
    });
    // Unit 3: chunk 4 on app.orders that expired/aborted on Doris (must NOT mark completed)
    cp.snapshot_pending_2pc_txns.push(Pending2PcTxn {
        target_db: "ods".into(),
        target_table: "orders".into(),
        txn_id: 8104,
        label: "snap_c4_aborted".into(),
        source_key: Some("app.orders".into()),
        snapshot_chunk_id: Some(4),
        snapshot_next_cursor: None,
        snapshot_rows: Some(300),
    });

    let cp_arc = Arc::new(Mutex::new(cp));
    recover_snapshot_pending_doris_2pc(712, &sink, &cp_arc, &persist_lock, &wal, None)
        .await
        .unwrap();
    fe_srv.abort();

    let after = cp_arc.lock().await;
    assert!(after.snapshot_pending_2pc_txns.is_empty());
    let orders = &after.tables["app.orders"];
    assert_eq!(orders.completed_chunks, vec![3], "committed chunk 3 must be recorded, aborted chunk 4 must NOT");
    assert_eq!(orders.snapshot_done_rows, 500, "rows must be counted once for the 2-txn chunk");
    let events = &after.tables["app.events"];
    assert_eq!(events.snapshot_keyset_cursor, Some(vec!["100".into()]));
    assert_eq!(events.snapshot_done_rows, 250);
}

#[test]
fn decide_catchup_event_handles_out_of_order_gtid_and_anonymous_ddl_without_early_stop() {
    let uuid = "11111111-2222-3333-4444-555555555555";
    let end_gtid_only = BinlogPosition {
        file: String::new(),
        pos: 0,
        gtid_set: Some(format!("{}:1-100", uuid)),
    };

    // 1. In-range transaction uuid:99 -> apply=true, stop=false
    let pos_99 = BinlogPosition {
        file: "mysql-bin.000010".into(),
        pos: 1000,
        gtid_set: Some(format!("{}:1-99", uuid)),
    };
    let gtid_99 = (uuid.to_string(), 99u64);
    assert_eq!(
        decide_catchup_event(Some(&gtid_99), &pos_99, &end_gtid_only),
        (true, false)
    );

    // 2. Parallel replica out-of-order tx uuid:102 arriving BEFORE uuid:100 ->
    // MUST skip applying uuid:102 WITHOUT stopping catch-up!
    let pos_99_102 = BinlogPosition {
        file: "mysql-bin.000010".into(),
        pos: 1200,
        gtid_set: Some(format!("{}:1-99:102", uuid)),
    };
    let gtid_102 = (uuid.to_string(), 102u64);
    assert_eq!(
        decide_catchup_event(Some(&gtid_102), &pos_99_102, &end_gtid_only),
        (false, false)
    );

    // 3. Anonymous DDL (tx_gtid=None) while end_pos.file is empty -> MUST NOT stop early!
    assert_eq!(
        decide_catchup_event(None, &pos_99_102, &end_gtid_only),
        (true, false)
    );

    // 4. Delayed uuid:100 arrives -> cumulative set covers 1-100 -> apply=true, stop=true!
    let pos_100_102 = BinlogPosition {
        file: "mysql-bin.000010".into(),
        pos: 1500,
        gtid_set: Some(format!("{}:1-100:102", uuid)),
    };
    let gtid_100 = (uuid.to_string(), 100u64);
    assert_eq!(
        decide_catchup_event(Some(&gtid_100), &pos_100_102, &end_gtid_only),
        (true, true)
    );

    // 5. Pure file/pos mode remains strictly monotonic
    let end_fp = BinlogPosition {
        file: "mysql-bin.000010".into(),
        pos: 500,
        gtid_set: None,
    };
    let before_fp = BinlogPosition {
        file: "mysql-bin.000010".into(),
        pos: 400,
        gtid_set: None,
    };
    let past_fp = BinlogPosition {
        file: "mysql-bin.000010".into(),
        pos: 600,
        gtid_set: None,
    };
    assert_eq!(decide_catchup_event(None, &before_fp, &end_fp), (true, false));
    assert_eq!(decide_catchup_event(None, &end_fp, &end_fp), (true, true));
    assert_eq!(decide_catchup_event(None, &past_fp, &end_fp), (false, true));
}

#[test]
fn realtime_ddl_jsonpath_mapping_and_newly_added_table_disabled_filter() {
    use crate::realtime::ddl::{compute_missing_target_columns, preview_in_scope_ddl_ops};
    use rustcdc_protocol::{
        EffectiveAdvancedParams, EngineType, FieldMappingItem, RealtimeTaskConfig,
    };
    use rustcdc_schema::{ColumnSchema, TableSchema};
    use std::collections::HashMap;
    use std::sync::{Arc, RwLock};

    let src = TableSchema {
        database: "shop".into(),
        table: "events".into(),
        columns: vec![
            ColumnSchema::from_raw_type("id", "bigint"),
            ColumnSchema::from_raw_type("payload", "json"),
        ],
        primary_keys: vec!["id".into()],
        unique_keys: vec![],
        comment: None,
        table_model: None,
    };
    let tgt = TableSchema {
        database: "shop".into(),
        table: "events".into(),
        columns: vec![
            ColumnSchema::from_raw_type("id", "bigint"),
            ColumnSchema::from_raw_type("user_id", "varchar(64)"),
            ColumnSchema::from_raw_type("meta_code", "varchar(64)"),
            ColumnSchema::from_raw_type("raw_doc", "json"),
            ColumnSchema::from_raw_type("city", "varchar(64)"),
        ],
        primary_keys: vec!["id".into()],
        unique_keys: vec![],
        comment: None,
        table_model: None,
    };
    let mappings = vec![
        FieldMappingItem {
            source_column: Some("id".into()),
            target_column: "id".into(),
            source_type: None,
            target_type: None,
            constant_expr: None,
            transform: None,
        },
        FieldMappingItem {
            source_column: Some("$.payload.user.id".into()),
            target_column: "user_id".into(),
            source_type: None,
            target_type: Some("varchar(64)".into()),
            constant_expr: None,
            transform: None,
        },
        FieldMappingItem {
            source_column: Some("$['payload']['meta.code']".into()),
            target_column: "meta_code".into(),
            source_type: None,
            target_type: Some("varchar(64)".into()),
            constant_expr: None,
            transform: None,
        },
        FieldMappingItem {
            source_column: Some("$".into()),
            target_column: "raw_doc".into(),
            source_type: None,
            target_type: Some("json".into()),
            constant_expr: None,
            transform: None,
        },
        FieldMappingItem {
            source_column: Some("payload.city".into()),
            target_column: "city".into(),
            source_type: None,
            target_type: Some("varchar(64)".into()),
            constant_expr: None,
            transform: None,
        },
    ];
    let cfg: RealtimeTaskConfig = serde_json::from_value(serde_json::json!({
        "task_type": "whole_db",
        "source": { "engine_type": "mysql", "data_source_id": 1 },
        "target": { "engine_type": "doris", "data_source_id": 2 }
    }))
    .unwrap();
    let adv_default = EffectiveAdvancedParams::default();
    let missing = compute_missing_target_columns(
        EngineType::Mysql,
        EngineType::Doris,
        &src,
        &tgt,
        &tgt,
        &mappings,
        None,
        &cfg,
        &adv_default,
    )
    .expect("JSONPath & nested source_column mappings referencing existing root column must pass");
    assert!(missing.is_empty(), "expected no missing cols, got {:?}", missing);

    // Nonexistent root column in JSONPath must still fail fast
    let bad_mappings = vec![FieldMappingItem {
        source_column: Some("$.nonexistent.user.id".into()),
        target_column: "user_id".into(),
        source_type: None,
        target_type: None,
        constant_expr: None,
        transform: None,
    }];
    assert!(compute_missing_target_columns(
        EngineType::Mysql,
        EngineType::Doris,
        &src,
        &src,
        &tgt,
        &bad_mappings,
        None,
        &cfg,
        &adv_default,
    )
    .is_err());

    // When newly_added_table_enabled == false, CREATE TABLE & untracked RENAME TABLE into scope are skipped
    let cfg_scope: RealtimeTaskConfig = serde_json::from_value(serde_json::json!({
        "task_type": "whole_db",
        "source": {
            "engine_type": "mysql",
            "data_source_id": 1,
            "scope_mode": "selected_databases",
            "database_rules": [{"database": "shop"}]
        },
        "target": { "engine_type": "mysql", "data_source_id": 2 }
    }))
    .unwrap();
    let matcher = CompiledScopeMatcher::try_from_config(&cfg_scope.source).unwrap();
    let schemas: crate::realtime::types::SharedSchemas = Arc::new(RwLock::new(HashMap::new()));
    let adv_no_new = EffectiveAdvancedParams {
        newly_added_table_enabled: false,
        ..Default::default()
    };

    let create_ops = preview_in_scope_ddl_ops(
        "CREATE TABLE shop.brand_new (id INT PRIMARY KEY)",
        "shop",
        EngineType::Mysql,
        &cfg_scope,
        &adv_no_new,
        &matcher,
        &schemas,
    );
    assert!(
        create_ops.is_empty(),
        "CREATE TABLE for untracked table must be skipped when newly_added_table_enabled=false, got {:?}",
        create_ops
    );
    let rename_ops = preview_in_scope_ddl_ops(
        "RENAME TABLE other_db.temp_tbl TO shop.renamed_in",
        "shop",
        EngineType::Mysql,
        &cfg_scope,
        &adv_no_new,
        &matcher,
        &schemas,
    );
    assert!(
        rename_ops.is_empty(),
        "RENAME TABLE of untracked table into scope must be skipped when newly_added_table_enabled=false, got {:?}",
        rename_ops
    );

    // Reconnect flush error handling: only fencing conflicts and fatal realtime errors abort reconnect loop
    use crate::realtime::mysql_stream::should_abort_mysql_stream_reconnect_flush;
    assert!(!should_abort_mysql_stream_reconnect_flush(&anyhow::anyhow!(
        "request timed out (503 Service Unavailable)"
    )));
    assert!(!should_abort_mysql_stream_reconnect_flush(&anyhow::anyhow!(
        "connection reset by peer"
    )));
    assert!(should_abort_mysql_stream_reconnect_flush(&anyhow::anyhow!(
        "FENCING_CONFLICT: token superseded"
    )));
    assert!(should_abort_mysql_stream_reconnect_flush(&anyhow::anyhow!(
        "FATAL_POLICY_ERROR: schema mismatch"
    )));
}
