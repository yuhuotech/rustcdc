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
    });
    cp2.pending_2pc_txns.push(Pending2PcTxn {
        target_db: "ods".into(),
        target_table: "orders".into(),
        txn_id: 0,
        label: "lbl_b".into(),
        source_key: None,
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
    assert!(!is_non_ignorable_write_error("transient timeout"));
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
    });
    cp.pending_2pc_txns.push(Pending2PcTxn {
        target_db: "ods".into(),
        target_table: "t2".into(),
        txn_id: 3002,
        label: "lbl_2".into(),
        source_key: Some("app.t2".into()),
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
    });
    cp2.pending_2pc_txns.push(Pending2PcTxn {
        target_db: "ods".into(),
        target_table: "t2".into(),
        txn_id: 3003,
        label: "lbl_3".into(),
        source_key: Some("app.t2".into()),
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
