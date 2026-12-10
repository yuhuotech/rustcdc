use crate::binlog::consumer::{
    classify_raw_binlog_event_type, deliver_tx_action_with_position_guard,
    deliver_with_position_guard, ieee_crc32, resolve_stream_gtid_sids,
    sanitize_rotate_event_filename, should_advance_pos_on_heartbeat, MysqlBinlogConsumer,
    RawBinlogEventAction,
};
use crate::binlog::gtid::{merge_single_gtid, parse_gtid_set_to_sids};
use crate::binlog::locator::{binary_search_binlog_for_timestamp, probe_binlog_file_start_ts_ms};
use crate::binlog::tx::{
    cleanup_stale_tx_spill_files, is_temporary_table_ddl, parse_xa_prepare_payload,
    parse_xa_query_xid, BinlogTxAccumulator,
};
use crate::binlog::BinlogMessage;
use crate::client::BinaryLogFile;
use anyhow::anyhow;
use rustcdc_protocol::{BinlogPosition, CellValue, ChangeEvent, DataSourceSpec, DmlOp, RowRecord};
use std::sync::Arc;

#[test]
fn parses_gtid_set_and_merges_intervals() {
    let sids = parse_gtid_set_to_sids(
        "a5f8fc5e-5860-11ea-97cd-005056ab83cf:1-100:105,b5f8fc5e-5860-11ea-97cd-005056ab83cf:1-5",
    )
    .unwrap();
    assert_eq!(sids.len(), 2);
    assert_eq!(sids[0].intervals().len(), 2);

    let merged = merge_single_gtid(
        Some("a5f8fc5e-5860-11ea-97cd-005056ab83cf:1-100"),
        "a5f8fc5e-5860-11ea-97cd-005056ab83cf",
        101,
    );
    assert_eq!(merged, "a5f8fc5e-5860-11ea-97cd-005056ab83cf:1-101");

    let merged2 = merge_single_gtid(Some(&merged), "a5f8fc5e-5860-11ea-97cd-005056ab83cf", 105);
    assert_eq!(merged2, "a5f8fc5e-5860-11ea-97cd-005056ab83cf:1-101:105");
}
#[test]
fn tx_accumulator_buffers_commit_rollback_savepoint_xa_prepare_and_temp_ddl() {
    let make_ev = |id: i64| ChangeEvent {
        source_db: "shop".into(),
        source_table: "orders".into(),
        op: DmlOp::Insert,
        row: RowRecord {
            columns: vec!["id".into()],
            values: vec![CellValue::Int(id)],
        },
        before_row: None,
        event_ts_ms: 1_700_000_000_000,
        read_ts_ms: 1_700_000_000_010,
    };
    let mut pos = BinlogPosition {
        file: "mysql-bin.000001".into(),
        pos: 100,
        gtid_set: Some("uuid-1:1-5".into()),
    };
    let mut acc = BinlogTxAccumulator::new();

    // 1. Leading comment BEGIN + SAVEPOINT + nested SAVEPOINT + ROLLBACK TO SAVEPOINT + XID commit
    acc.on_gtid("uuid-1".into(), 6, &pos);
    let a_begin = acc
        .on_query("shop".into(), "/* app */ BEGIN;".into(), &mut pos, 120, 1000, Some(1000))
        .unwrap();
    assert!(a_begin.message.is_none());
    assert!(!a_begin.clear_table_maps);
    assert!(acc.in_tx);
    acc.push_change(make_ev(1), &pos).unwrap();
    let _ = acc
        .on_query("shop".into(), "SAVEPOINT   sp1;".into(), &mut pos, 150, 1000, Some(1000))
        .unwrap();
    acc.push_change(make_ev(2), &pos).unwrap();
    let _ = acc
        .on_query("shop".into(), "SAVEPOINT sp2".into(), &mut pos, 155, 1000, Some(1000))
        .unwrap();
    acc.push_change(make_ev(3), &pos).unwrap();
    // DROP/ALTER/TRUNCATE TEMPORARY TABLE inside tx must NOT clear table_maps or tx_buffer
    let a_tmp = acc
        .on_query(
            "shop".into(),
            "DROP /*!40005 TEMPORARY */ TABLE IF EXISTS `tmp_calc`".into(),
            &mut pos,
            160,
            1000,
            Some(1000),
        )
        .unwrap();
    assert!(a_tmp.message.is_none());
    assert!(!a_tmp.clear_table_maps);
    assert!(acc.in_tx);
    let a_tmp_alt = acc
        .on_query(
            "shop".into(),
            "ALTER TEMPORARY TABLE `tmp_calc` ADD COLUMN x INT".into(),
            &mut pos,
            162,
            1000,
            Some(1000),
        )
        .unwrap();
    assert!(a_tmp_alt.message.is_none());
    let _ = acc
        .on_query(
            "shop".into(),
            "ROLLBACK   TO   SAVEPOINT   sp1;".into(),
            &mut pos,
            170,
            1000,
            Some(1000),
        )
        .unwrap();
    // Nested savepoint `sp2` must have been discarded by rolling back to `sp1`
    assert_eq!(acc.tx_savepoints.len(), 1);
    assert_eq!(acc.tx_savepoints[0].0, "sp1");
    let a_xid = acc.on_xid(&mut pos, 200, Some(1000));
    assert!(!acc.in_tx);
    assert!(a_xid.clear_table_maps);
    match a_xid.message.expect("tx committed") {
        BinlogMessage::Transaction {
            events,
            position,
            tx_gtid,
            ..
        } => {
            assert_eq!(events.len(), 1);
            assert_eq!(events[0].row.values[0], CellValue::Int(1));
            assert_eq!(tx_gtid, Some(("uuid-1".into(), 6)));
            assert_eq!(position.pos, 200);
            assert_eq!(position.gtid_set.as_deref(), Some("uuid-1:1-6"));
        }
        other => panic!("expected Transaction, got {:?}", other),
    }

    // 2. ROLLBACK discards buffered events completely
    acc.on_gtid("uuid-1".into(), 7, &pos);
    acc.on_query("shop".into(), "BEGIN".into(), &mut pos, 220, 2000, Some(2000))
        .unwrap();
    acc.push_change(make_ev(99), &pos).unwrap();
    let a_rb = acc
        .on_query("shop".into(), "ROLLBACK;".into(), &mut pos, 260, 2000, Some(2000))
        .unwrap();
    assert!(!acc.in_tx);
    assert!(matches!(a_rb.message, Some(BinlogMessage::PositionAdvanced { .. })));
    assert_eq!(pos.gtid_set.as_deref(), Some("uuid-1:1-7"));

    // 3. XA START -> Rows -> XA END -> XA_PREPARE_LOG_EVENT -> normal tx -> XA COMMIT
    // CORE-P0-8: Emitted checkpoint & GTID MUST remain pinned at prepare_start_pos (260, 1-7)
    // until XA COMMIT drains the prepared XA transaction!
    acc.on_gtid("uuid-1".into(), 8, &pos);
    acc.on_query("shop".into(), "XA START 'tx-a','bq-1',1".into(), &mut pos, 300, 3000, Some(3000))
        .unwrap();
    acc.push_change(make_ev(42), &pos).unwrap();
    acc.on_query("shop".into(), "XA END 'tx-a','bq-1',1".into(), &mut pos, 340, 3000, Some(3000))
        .unwrap();
    let mut xa_raw = Vec::new();
    xa_raw.push(0u8); // one_phase = false
    xa_raw.extend_from_slice(&1i32.to_le_bytes());
    xa_raw.extend_from_slice(&4u32.to_le_bytes()); // "tx-a"
    xa_raw.extend_from_slice(&4u32.to_le_bytes()); // "bq-1"
    xa_raw.extend_from_slice(b"tx-a");
    xa_raw.extend_from_slice(b"bq-1");
    let a_prep = acc.on_xa_prepare(&xa_raw, &mut pos, 380, Some(3000)).unwrap();
    // After XA_PREPARE: in_tx MUST be false, live pos advances to 380, but emitted checkpoint
    // stays pinned at 260 and uncommitted XA GTID (8) is NOT yet merged into pos.gtid_set.
    assert!(!acc.in_tx);
    assert!(a_prep.clear_table_maps);
    match a_prep.message.expect("xa prepare emits pinned PositionAdvanced") {
        BinlogMessage::PositionAdvanced { position, .. } => {
            assert_eq!(position.pos, 260);
            assert_eq!(position.gtid_set.as_deref(), Some("uuid-1:1-7"));
        }
        other => panic!("expected PositionAdvanced, got {:?}", other),
    }
    assert_eq!(pos.gtid_set.as_deref(), Some("uuid-1:1-7"));
    assert_eq!(pos.pos, 380);

    // Now XA COMMIT flushes the prepared transaction and advances checkpoint + merges both GTID 8 & 9
    acc.on_gtid("uuid-1".into(), 9, &pos);
    let a_xac = acc
        .on_query(
            "shop".into(),
            "XA COMMIT 'tx-a','bq-1',1".into(),
            &mut pos,
            450,
            4000,
            Some(4000),
        )
        .unwrap();
    match a_xac.message.expect("xa commit emits Transaction") {
        BinlogMessage::Transaction {
            events,
            tx_gtid,
            position,
            ..
        } => {
            assert_eq!(events.len(), 1);
            assert_eq!(events[0].row.values[0], CellValue::Int(42));
            assert_eq!(tx_gtid, Some(("uuid-1".into(), 9)));
            assert_eq!(position.pos, 450);
            assert_eq!(position.gtid_set.as_deref(), Some("uuid-1:1-9"));
        }
        other => panic!("expected Transaction on XA COMMIT, got {:?}", other),
    }

    // 4. XA PREPARE followed by XA ROLLBACK discards buffered events and releases pinned checkpoint
    acc.on_gtid("uuid-1".into(), 10, &pos);
    acc.on_query("shop".into(), "XA START 'tx-b'".into(), &mut pos, 500, 5000, Some(5000))
        .unwrap();
    acc.push_change(make_ev(77), &pos).unwrap();
    let mut xa_raw2 = Vec::new();
    xa_raw2.push(0u8);
    xa_raw2.extend_from_slice(&1i32.to_le_bytes());
    xa_raw2.extend_from_slice(&4u32.to_le_bytes());
    xa_raw2.extend_from_slice(&0u32.to_le_bytes());
    xa_raw2.extend_from_slice(b"tx-b");
    let _ = acc.on_xa_prepare(&xa_raw2, &mut pos, 540, Some(5000)).unwrap();
    acc.on_gtid("uuid-1".into(), 11, &pos);
    let a_xarb = acc
        .on_query("shop".into(), "XA ROLLBACK 'tx-b'".into(), &mut pos, 580, 6000, Some(6000))
        .unwrap();
    match a_xarb.message.expect("xa rollback emits PositionAdvanced") {
        BinlogMessage::PositionAdvanced { position, .. } => {
            assert_eq!(position.pos, 580);
            assert_eq!(position.gtid_set.as_deref(), Some("uuid-1:1-11"));
        }
        other => panic!("expected PositionAdvanced, got {:?}", other),
    }
}
#[test]
fn file_pos_mode_never_populates_gtid_set_and_enforces_tx_memory_cap_and_rejects_stmt_dml() {
    let make_ev = |id: i64| ChangeEvent {
        source_db: "shop".into(),
        source_table: "orders".into(),
        op: DmlOp::Insert,
        row: RowRecord {
            columns: vec!["id".into()],
            values: vec![CellValue::Int(id)],
        },
        before_row: None,
        event_ts_ms: 1_700_000_000_000,
        read_ts_ms: 1_700_000_000_010,
    };

    // 1. CORE-P0-7: File+Pos mode (`use_gtid = false`) returns tx_gtid for dedup
    // but NEVER mutates `position.gtid_set`.
    let mut pos = BinlogPosition {
        file: "mysql-bin.000001".into(),
        pos: 100,
        gtid_set: None,
    };
    let mut acc = BinlogTxAccumulator::new_with_gtid(false);
    acc.on_gtid("uuid-1".into(), 42, &pos);
    acc.on_query("shop".into(), "BEGIN".into(), &mut pos, 120, 1000, Some(1000))
        .unwrap();
    acc.push_change(make_ev(1), &pos).unwrap();
    let xid = acc.on_xid(&mut pos, 200, Some(1000));
    match xid.message.unwrap() {
        BinlogMessage::Transaction {
            position, tx_gtid, ..
        } => {
            assert_eq!(tx_gtid, Some(("uuid-1".into(), 42)));
            assert_eq!(position.gtid_set, None);
            assert_eq!(position.pos, 200);
        }
        other => panic!("unexpected {:?}", other),
    }
    assert_eq!(pos.gtid_set, None);

    // 2. CDC-P1-5: Statement-based DML inside a transaction returns FATAL_POLICY_ERROR
    acc.on_query("shop".into(), "BEGIN".into(), &mut pos, 210, 1000, Some(1000))
        .unwrap();
    acc.push_change(make_ev(2), &pos).unwrap();
    let stmt_err = acc
        .on_query(
            "shop".into(),
            "UPDATE orders SET status = 1 WHERE id = 2".into(),
            &mut pos,
            250,
            1000,
            Some(1000),
        )
        .unwrap_err();
    assert!(stmt_err.to_string().contains("FATAL_POLICY_ERROR"));
    assert!(stmt_err.to_string().contains("binlog_format=ROW"));

    // 3. CORE-P0-8: Transaction buffer memory ceiling triggers FATAL_POLICY_ERROR before OOM
    let mut capped = BinlogTxAccumulator::new_with_gtid(true).with_max_tx_buffer_bytes(200);
    capped.push_change(make_ev(1), &pos).unwrap();
    let oom_err = capped.push_change(make_ev(2), &pos).unwrap_err();
    assert!(oom_err.to_string().contains("FATAL_POLICY_ERROR"));
}
#[test]
fn strips_unstripped_crc32_from_pre_fde_fake_rotate_event() {
    let filename = b"review-bin.000001";
    let pos_bytes = 4u64.to_le_bytes();
    let mut body_no_crc = Vec::new();
    body_no_crc.extend_from_slice(&pos_bytes);
    body_no_crc.extend_from_slice(filename);

    let event_size = (19 + body_no_crc.len() + 4) as u32;
    let mut header = [0u8; 19];
    header[4] = 4; // ROTATE_EVENT
    header[5..9].copy_from_slice(&1u32.to_le_bytes());
    header[9..13].copy_from_slice(&event_size.to_le_bytes());

    let crc = ieee_crc32(&[&header, &body_no_crc]);
    let mut raw_event_data = body_no_crc.clone();
    raw_event_data.extend_from_slice(&crc.to_le_bytes());
    let raw_name_with_crc = &raw_event_data[8..];

    // 1. Pre-FDE Fake Rotate with valid IEEE CRC32 appended
    let cleaned = sanitize_rotate_event_filename(
        raw_name_with_crc,
        &header,
        &raw_event_data,
        false,
        false,
        true,
        true,
    )
    .unwrap();
    assert_eq!(cleaned, "review-bin.000001");

    // 2. Pre-FDE Fake Rotate with 4 zero checksum bytes
    let mut zero_data = body_no_crc.clone();
    zero_data.extend_from_slice(&[0u8; 4]);
    let cleaned_zero = sanitize_rotate_event_filename(
        &zero_data[8..],
        &header,
        &zero_data,
        false,
        false,
        true,
        true,
    )
    .unwrap();
    assert_eq!(cleaned_zero, "review-bin.000001");

    // 3. Normal post-FDE Rotate already stripped by mysql_common
    let normal = sanitize_rotate_event_filename(
        filename,
        &header,
        &body_no_crc,
        true,
        true,
        true,
        false,
    )
    .unwrap();
    assert_eq!(normal, "review-bin.000001");
}
#[test]
fn raw_binlog_event_type_handles_heartbeat_v2_and_rejects_tagged_gtid_and_compressed_tx() {
    // Type 40: TRANSACTION_PAYLOAD_EVENT -> FATAL_POLICY_ERROR
    let err40 = classify_raw_binlog_event_type(40, "mysql-bin.000001", 1024).unwrap_err();
    assert!(err40.to_string().contains("FATAL_POLICY_ERROR"));
    assert!(err40.to_string().contains("TRANSACTION_PAYLOAD_EVENT"));

    // Type 41: MySQL 8.0.26+/8.4 HEARTBEAT_LOG_EVENT_V2 -> handled as HeartbeatV2
    assert_eq!(
        classify_raw_binlog_event_type(41, "mysql-bin.000001", 2048).unwrap(),
        RawBinlogEventAction::HeartbeatV2
    );

    // Type 42: MySQL 8.4+ GTID_TAGGED_LOG_EVENT -> FATAL_POLICY_ERROR (never silently skipped)
    let err42 = classify_raw_binlog_event_type(42, "mysql-bin.000001", 4096).unwrap_err();
    assert!(err42.to_string().contains("FATAL_POLICY_ERROR"));
    assert!(err42.to_string().contains("GTID_TAGGED_LOG_EVENT"));
    assert!(err42.to_string().contains("type=42"));

    // Standard events decode normally
    assert_eq!(
        classify_raw_binlog_event_type(33, "mysql-bin.000001", 512).unwrap(),
        RawBinlogEventAction::DecodeNormally
    );
}
#[test]
fn row_skip_predicate_receives_pending_gtid_for_exact_tx_dedup() {
    use std::sync::Mutex;

    let ds = DataSourceSpec {
        id: 1,
        name: "mysql-src".into(),
        engine_type: rustcdc_protocol::EngineType::Mysql,
        protocol: None,
        host: "127.0.0.1".into(),
        port: 3306,
        http_port: None,
        database: "shop".into(),
        username: "root".into(),
        password: "".into(),
        verify_ssl: false,
        extra_config: std::collections::BTreeMap::new(),
    };
    let pos = BinlogPosition {
        file: "mysql-bin.000001".into(),
        pos: 500,
        gtid_set: Some("uuid-1:1-101".into()),
    };
    let captured = Arc::new(Mutex::new(Vec::<Option<(String, u64)>>::new()));
    let captured_ref = captured.clone();

    let consumer = MysqlBinlogConsumer::new(ds, 1001, pos.clone(), true)
        .with_row_skip_predicate(move |_db, _tbl, _ev_pos, cur_gtid, _ts| {
            captured_ref.lock().unwrap().push(cur_gtid.cloned());
            // Skip only if pending GTID is already in committed set (<= 101); tx 102 must NOT skip!
            cur_gtid.is_some_and(|(_, gno)| *gno <= 101)
        });

    let mut tx_acc = BinlogTxAccumulator::new_with_gtid(true);
    tx_acc.on_gtid("uuid-1".into(), 102, &pos);
    let pred = consumer.row_skip_predicate.as_ref().unwrap();
    let skipped_new = pred("shop", "orders", &pos, tx_acc.pending_gtid.as_ref(), Some(1_700_000_000_000));
    assert!(!skipped_new, "tx 102 must not be skipped even when pos.gtid_set is still 1-101");

    tx_acc.on_gtid("uuid-1".into(), 101, &pos);
    let skipped_old = pred("shop", "orders", &pos, tx_acc.pending_gtid.as_ref(), Some(1_700_000_000_000));
    assert!(skipped_old, "tx 101 already committed must be skipped");

    let seen = captured.lock().unwrap();
    assert_eq!(
        *seen,
        vec![Some(("uuid-1".into(), 102)), Some(("uuid-1".into(), 101))]
    );
}
#[tokio::test]
async fn position_guard_rolls_back_on_message_error_and_advances_only_on_success() {
    let mut live_pos = BinlogPosition {
        file: "mysql-bin.000001".into(),
        pos: 100,
        gtid_set: Some("uuid-1:1-5".into()),
    };
    let next_pos = BinlogPosition {
        file: "mysql-bin.000001".into(),
        pos: 250,
        gtid_set: Some("uuid-1:1-6".into()),
    };
    let rollback_pos = live_pos.clone();
    let msg = BinlogMessage::PositionAdvanced {
        position: next_pos.clone(),
        event_ts_ms: Some(1000),
        bytes_read: 150,
    };

    // 1. Failing on_message must roll back position to rollback_pos (never leaving 250 / 1-6)
    let mut fail_cb = |_m: BinlogMessage| async { Err(anyhow!("downstream channel closed")) };
    let err = deliver_with_position_guard(
        &mut live_pos,
        rollback_pos.clone(),
        next_pos.clone(),
        Some(msg.clone()),
        &mut fail_cb,
    )
    .await
    .unwrap_err();
    assert!(err.to_string().contains("downstream channel closed"));
    assert_eq!(live_pos, rollback_pos);

    // 2. Succeeding on_message commits next_pos
    let mut ok_cb = |_m: BinlogMessage| async { Ok(()) };
    deliver_with_position_guard(
        &mut live_pos,
        rollback_pos,
        next_pos.clone(),
        Some(msg),
        &mut ok_cb,
    )
    .await
    .unwrap();
    assert_eq!(live_pos, next_pos);
}
#[test]
fn pure_xa_xid_temp_ddl_and_gtid_merge_helpers() {
    let x1 = parse_xa_query_xid("'tx1','bq1',42").unwrap();
    assert_eq!(x1.format_id, 42);
    assert_eq!(x1.gtrid, b"tx1");
    assert_eq!(x1.bqual, b"bq1");

    let x2 = parse_xa_query_xid("X'6162',x'0102'").unwrap();
    assert_eq!(x2.format_id, 1);
    assert_eq!(x2.gtrid, b"ab");
    assert_eq!(x2.bqual, vec![1, 2]);

    let x3 = parse_xa_query_xid("'a''b\\c'").unwrap();
    assert_eq!(x3.gtrid, b"a'bc");
    assert!(x3.bqual.is_empty());

    let mut raw_one_phase = vec![1u8];
    raw_one_phase.extend_from_slice(&7i32.to_le_bytes());
    raw_one_phase.extend_from_slice(&2u32.to_le_bytes());
    raw_one_phase.extend_from_slice(&0u32.to_le_bytes());
    raw_one_phase.extend_from_slice(b"id");
    let (one_phase, xk) = parse_xa_prepare_payload(&raw_one_phase).unwrap();
    assert!(one_phase);
    assert_eq!(xk.format_id, 7);
    assert_eq!(xk.gtrid, b"id");
    assert!(parse_xa_prepare_payload(&[0u8; 5]).is_err());

    assert!(is_temporary_table_ddl("CREATE TEMPORARY TABLE t (id INT)"));
    assert!(is_temporary_table_ddl(
        "/* lead */ DROP /*!40005 TEMPORARY */ TABLE IF EXISTS `t`"
    ));
    assert!(is_temporary_table_ddl("TRUNCATE TEMPORARY TABLE t"));
    assert!(!is_temporary_table_ddl("CREATE TABLE t (id INT)"));

    assert_eq!(merge_single_gtid(None, "u1", 5), "u1:5");
    assert_eq!(merge_single_gtid(Some("u1:1-3:5-7"), "u1", 4), "u1:1-7");
    assert_eq!(merge_single_gtid(Some("u1:1-7"), "u1", 3), "u1:1-7");
    assert_eq!(merge_single_gtid(Some("u1:1-7"), "u2", 1), "u1:1-7,u2:1");
}

#[tokio::test]
async fn binary_search_binlog_locator_skips_old_files_applies_margin_and_handles_edge_cases() {
    let base_ms: i64 = 1_765_000_000_000;
    let hour_ms: i64 = 3_600_000;
    let logs: Vec<BinaryLogFile> = (0..100)
        .map(|i| BinaryLogFile {
            name: format!("mysql-bin.{:06}", i + 1),
            file_size: 1_000_000_000,
        })
        .collect();
    let ts_for = |idx: usize| base_ms + (idx as i64) * hour_ms;

    let target_mid = ts_for(96) + 25 * 60_000;
    let loc = binary_search_binlog_for_timestamp(&logs, target_mid, |idx, _| async move {
        Some(ts_for(idx))
    })
    .await
    .unwrap();
    assert_eq!(loc.file, "mysql-bin.000097");
    assert_eq!(loc.file_index, 96);
    assert!(loc.probes_executed <= 8, "expected O(log N) probes, got {}", loc.probes_executed);
    assert!(!loc.earliest_file_after_target);

    let target_close = ts_for(96) + 2 * 60_000;
    let loc_close = binary_search_binlog_for_timestamp(&logs, target_close, |idx, _| async move {
        Some(ts_for(idx))
    })
    .await
    .unwrap();
    assert_eq!(loc_close.file_index, 95);
    assert_eq!(loc_close.file, "mysql-bin.000096");

    let loc_exact = binary_search_binlog_for_timestamp(&logs, ts_for(96), |idx, _| async move {
        Some(ts_for(idx))
    })
    .await
    .unwrap();
    assert_eq!(loc_exact.file_index, 95);

    let loc_old = binary_search_binlog_for_timestamp(&logs, base_ms - 86_400_000, |idx, _| async move {
        Some(ts_for(idx))
    })
    .await
    .unwrap();
    assert_eq!(loc_old.file_index, 0);
    assert!(loc_old.earliest_file_after_target);

    let loc_future = binary_search_binlog_for_timestamp(&logs, ts_for(99) + 10 * 60_000, |idx, _| async move {
        Some(ts_for(idx))
    })
    .await
    .unwrap();
    assert_eq!(loc_future.file_index, 99);

    let loc_err = binary_search_binlog_for_timestamp(&logs, target_mid, |idx, _| async move {
        if idx == 96 {
            None
        } else {
            Some(ts_for(idx))
        }
    })
    .await
    .unwrap();
    assert!(loc_err.file_index <= 95);

    let loc_single = binary_search_binlog_for_timestamp(&logs[..1], target_mid, |idx, _| async move {
        Some(ts_for(idx))
    })
    .await
    .unwrap();
    assert_eq!(loc_single.file_index, 0);
    assert_eq!(loc_single.probes_executed, 1);
    assert_eq!(loc_single.probed_start_ts_ms, Some(ts_for(0)));
    assert!(!loc_single.earliest_file_after_target);

    let loc_single_after = binary_search_binlog_for_timestamp(
        &logs[..1],
        base_ms - 86_400_000,
        |idx, _| async move { Some(ts_for(idx)) },
    )
    .await
    .unwrap();
    assert_eq!(loc_single_after.file_index, 0);
    assert_eq!(loc_single_after.probes_executed, 1);
    assert_eq!(loc_single_after.probed_start_ts_ms, Some(ts_for(0)));
    assert!(loc_single_after.earliest_file_after_target);
}

#[tokio::test]
async fn tx_accumulator_spills_large_tx_supports_savepoint_rollback_xa_chunked_delivery_and_diagnostics() {
    let spill_root = std::env::temp_dir().join(format!(
        "rustcdc_tx_spill_unit_{}_{}",
        std::process::id(),
        chrono::Utc::now().timestamp_nanos_opt().unwrap_or(0)
    ));
    std::fs::create_dir_all(&spill_root).unwrap();

    let stale_spill = spill_root.join("tx_spill_999_1.ndjson");
    let unrelated = spill_root.join("keep.txt");
    std::fs::write(&stale_spill, "stale\n").unwrap();
    std::fs::write(&unrelated, "keep").unwrap();
    cleanup_stale_tx_spill_files(&spill_root);
    assert!(!stale_spill.exists());
    assert!(unrelated.exists());

    let make_big_ev = |id: i64, table: &str, payload_len: usize| ChangeEvent {
        source_db: "shop".into(),
        source_table: table.into(),
        op: DmlOp::Update,
        row: RowRecord {
            columns: vec!["id".into(), "payload".into()],
            values: vec![
                CellValue::Int(id),
                CellValue::String("x".repeat(payload_len)),
            ],
        },
        before_row: None,
        event_ts_ms: 1_700_000_000_000,
        read_ts_ms: 1_700_000_000_010,
    };

    let mut pos = BinlogPosition {
        file: "mysql-bin.000010".into(),
        pos: 100,
        gtid_set: Some("uuid-1:1-10".into()),
    };
    let mut acc = BinlogTxAccumulator::new_with_gtid(true)
        .with_max_tx_buffer_bytes(64 * 1024)
        .with_spill_config(Some(spill_root.clone()), 1_200);

    acc.on_gtid("uuid-1".into(), 11, &pos);
    acc.bytes_since_advance = 4096;
    acc.on_query("shop".into(), "BEGIN".into(), &mut pos, 120, 1000, Some(1000))
        .unwrap();
    for i in 1..=5 {
        acc.push_change(make_big_ev(i, "orders", 400), &pos).unwrap();
    }
    acc.on_query("shop".into(), "SAVEPOINT sp_disk".into(), &mut pos, 150, 1000, Some(1000))
        .unwrap();
    for i in 6..=10 {
        acc.push_change(make_big_ev(i, "orders", 400), &pos).unwrap();
    }
    acc.on_query(
        "shop".into(),
        "ROLLBACK TO SAVEPOINT sp_disk".into(),
        &mut pos,
        180,
        1000,
        Some(1000),
    )
    .unwrap();
    acc.push_change(make_big_ev(99, "orders", 400), &pos).unwrap();

    let rollback_pos = pos.clone();
    let mut next_pos = pos.clone();
    let action = acc.on_xid(&mut next_pos, 500, Some(1000));
    assert!(action.spilled_commit.is_some(), "expected spilled commit");

    let delivered_ids = Arc::new(std::sync::Mutex::new(Vec::new()));
    let chunk_flags = Arc::new(std::sync::Mutex::new(Vec::new()));
    let total_bytes_read = Arc::new(std::sync::Mutex::new(0u64));
    let mut live_pos = rollback_pos.clone();
    deliver_tx_action_with_position_guard(
        &mut live_pos,
        rollback_pos,
        next_pos.clone(),
        action,
        &mut |msg| {
            let ids_ref = delivered_ids.clone();
            let flags_ref = chunk_flags.clone();
            let bytes_ref = total_bytes_read.clone();
            async move {
                match msg {
                    BinlogMessage::Transaction {
                        events,
                        chunk_seq,
                        is_tx_end,
                        bytes_read,
                        ..
                    } => {
                        *bytes_ref.lock().unwrap() += bytes_read;
                        flags_ref.lock().unwrap().push((chunk_seq, is_tx_end));
                        let mut ids_g = ids_ref.lock().unwrap();
                        for ev in events {
                            if let CellValue::Int(id) = ev.row.values[0] {
                                ids_g.push(id);
                            }
                        }
                    }
                    other => panic!("unexpected {:?}", other),
                }
                Ok(())
            }
        },
    )
    .await
    .unwrap();
    assert_eq!(*delivered_ids.lock().unwrap(), vec![1, 2, 3, 4, 5, 99]);
    assert_eq!(*total_bytes_read.lock().unwrap(), 4096);
    {
        let flags = chunk_flags.lock().unwrap();
        assert_eq!(flags.first().unwrap().0, Some(0));
        assert!(flags.last().unwrap().1, "final chunk must set is_tx_end=true");
    }
    assert_eq!(live_pos, next_pos);
    let remaining_spills: Vec<_> = std::fs::read_dir(&spill_root)
        .unwrap()
        .flatten()
        .filter(|e| e.file_name().to_string_lossy().starts_with("tx_spill_"))
        .collect();
    assert!(remaining_spills.is_empty(), "spill file leaked: {:?}", remaining_spills);

    pos = next_pos;
    acc.on_gtid("uuid-1".into(), 12, &pos);
    acc.on_query("shop".into(), "BEGIN".into(), &mut pos, 520, 2000, Some(2000))
        .unwrap();
    for i in 1..=5 {
        acc.push_change(make_big_ev(i, "orders", 400), &pos).unwrap();
    }
    let rb2 = pos.clone();
    let mut next2 = pos.clone();
    let act2 = acc.on_xid(&mut next2, 700, Some(2000));
    let mut live2 = rb2.clone();
    let fail = deliver_tx_action_with_position_guard(
        &mut live2,
        rb2.clone(),
        next2,
        act2,
        &mut |_m| async { Err(anyhow!("doris 503")) },
    )
    .await
    .unwrap_err();
    assert!(fail.to_string().contains("doris 503"));
    assert_eq!(live2, rb2);

    acc.on_gtid("uuid-1".into(), 13, &pos);
    acc.on_query("shop".into(), "BEGIN".into(), &mut pos, 720, 3000, Some(3000))
        .unwrap();
    for i in 1..=5 {
        acc.push_change(make_big_ev(i, "orders", 400), &pos).unwrap();
    }
    let rb_act = acc
        .on_query("shop".into(), "ROLLBACK".into(), &mut pos, 760, 3000, Some(3000))
        .unwrap();
    assert!(rb_act.spilled_commit.is_none());
    assert!(matches!(rb_act.message, Some(BinlogMessage::PositionAdvanced { .. })));

    acc.on_gtid("uuid-1".into(), 14, &pos);
    acc.on_query("shop".into(), "XA START 'big-xa'".into(), &mut pos, 800, 4000, Some(4000))
        .unwrap();
    for i in 101..=105 {
        acc.push_change(make_big_ev(i, "xa_tbl", 400), &pos).unwrap();
    }
    acc.on_query("shop".into(), "XA END 'big-xa'".into(), &mut pos, 820, 4000, Some(4000))
        .unwrap();
    let _ = acc
        .on_query("shop".into(), "XA PREPARE 'big-xa'".into(), &mut pos, 840, 4000, Some(4000))
        .unwrap();
    acc.on_gtid("uuid-1".into(), 15, &pos);
    let xa_commit = acc
        .on_query("shop".into(), "XA COMMIT 'big-xa'".into(), &mut pos, 900, 4000, Some(4000))
        .unwrap();
    assert!(xa_commit.spilled_commit.is_some());
    let xa_ids = Arc::new(std::sync::Mutex::new(Vec::new()));
    let mut xa_live = pos.clone();
    deliver_tx_action_with_position_guard(
        &mut xa_live,
        pos.clone(),
        pos.clone(),
        xa_commit,
        &mut |m| {
            let ids = xa_ids.clone();
            async move {
                if let BinlogMessage::Transaction { events, .. } = m {
                    let mut g = ids.lock().unwrap();
                    for e in events {
                        if let CellValue::Int(id) = e.row.values[0] {
                            g.push(id);
                        }
                    }
                }
                Ok(())
            }
        },
    )
    .await
    .unwrap();
    assert_eq!(*xa_ids.lock().unwrap(), vec![101, 102, 103, 104, 105]);

    let mut tiny_cap = BinlogTxAccumulator::new_with_gtid(true)
        .with_max_tx_buffer_bytes(1_000)
        .with_spill_config(Some(spill_root.clone()), 500);
    tiny_cap.push_change(make_big_ev(1, "huge_audit_log", 400), &pos).unwrap();
    let cap_err = tiny_cap
        .push_change(make_big_ev(2, "huge_audit_log", 400), &pos)
        .unwrap_err()
        .to_string();
    assert!(cap_err.contains("FATAL_POLICY_ERROR"), "err={}", cap_err);
    assert!(cap_err.contains("shop.huge_audit_log"), "err={}", cap_err);
    assert!(cap_err.contains("mysql-bin.000010"), "err={}", cap_err);
    assert!(cap_err.contains("binlog.tx-buffer.max-mb"), "err={}", cap_err);

    let _ = std::fs::remove_dir_all(&spill_root);
}

#[test]
fn streaming_large_tx_bypasses_cap_preserves_deterministic_chunks_and_fails_fast_on_rollback() {
    let spill_root = std::env::temp_dir().join(format!(
        "rustcdc_tx_stream_unit_{}_{}",
        std::process::id(),
        chrono::Utc::now().timestamp_nanos_opt().unwrap_or(0)
    ));
    std::fs::create_dir_all(&spill_root).unwrap();

    let make_ev = |id: i64| ChangeEvent {
        source_db: "app_db".into(),
        source_table: "big_updates".into(),
        op: DmlOp::Update,
        row: RowRecord {
            columns: vec!["id".into(), "body".into()],
            values: vec![CellValue::Int(id), CellValue::String("v".repeat(400))],
        },
        before_row: None,
        event_ts_ms: 1_765_000_000_000,
        read_ts_ms: 1_765_000_000_010,
    };

    let run_big_tx = |spill_threshold: usize| {
        let mut pos = BinlogPosition {
            file: "mysql-bin.000050".into(),
            pos: 1_000,
            gtid_set: Some("uuid-1:1-50".into()),
        };
        let mut acc = BinlogTxAccumulator::new_with_gtid(true)
            .with_max_tx_buffer_bytes(2_000)
            .with_spill_config(Some(spill_root.clone()), spill_threshold)
            .with_streaming_large_tx(true)
            .with_stream_chunk_limits(3, 1_500);

        acc.on_gtid("uuid-1".into(), 51, &pos);
        acc.on_query("app_db".into(), "BEGIN".into(), &mut pos, 1_040, 1000, Some(1000))
            .unwrap();

        type StreamedChunkTuple = (Option<u32>, bool, Option<BinlogPosition>, u64, Vec<i64>);
        let mut chunks: Vec<StreamedChunkTuple> = Vec::new();
        for i in 1..=11i64 {
            let mut ev_pos = pos.clone();
            ev_pos.pos = 1_040 + (i as u64) * 500;
            acc.bytes_since_advance += 500;
            let emitted = acc
                .push_change_streaming(make_ev(i), &pos, &ev_pos, Some(1_765_000_000_000))
                .unwrap();
            for msg in emitted {
                match msg {
                    BinlogMessage::Transaction {
                        events,
                        position,
                        label_pos,
                        chunk_seq,
                        is_tx_end,
                        ..
                    } => {
                        let ids = events
                            .into_iter()
                            .map(|e| match e.row.values[0] {
                                CellValue::Int(v) => v,
                                _ => panic!("expected int"),
                            })
                            .collect();
                        chunks.push((chunk_seq, is_tx_end, label_pos, position.pos, ids));
                    }
                    other => panic!("unexpected {:?}", other),
                }
            }
        }
        let xid_act = acc.on_xid(&mut pos, 9_999, Some(1_765_000_000_000));
        assert!(xid_act.spilled_commit.is_none());
        match xid_act.message.unwrap() {
            BinlogMessage::Transaction {
                events,
                position,
                label_pos,
                chunk_seq,
                is_tx_end,
                ..
            } => {
                let ids = events
                    .into_iter()
                    .map(|e| match e.row.values[0] {
                        CellValue::Int(v) => v,
                        _ => panic!("expected int"),
                    })
                    .collect();
                chunks.push((chunk_seq, is_tx_end, label_pos, position.pos, ids));
            }
            other => panic!("unexpected {:?}", other),
        }
        chunks
    };

    let run_a = run_big_tx(1_500);
    let run_b = run_big_tx(1_800);
    assert!(run_a.len() >= 4, "expected multiple streamed chunks, got {:?}", run_a);
    assert_eq!(run_a.len(), run_b.len());
    let expected_anchor = Some(BinlogPosition {
        file: String::new(),
        pos: 0,
        gtid_set: Some("uuid-1:51".into()),
    });
    let mut all_ids = Vec::new();
    for (idx, (a, b)) in run_a.iter().zip(run_b.iter()).enumerate() {
        assert_eq!(a.0, Some(idx as u32));
        assert_eq!(a.0, b.0);
        assert_eq!(a.1, idx + 1 == run_a.len());
        assert_eq!(a.1, b.1);
        assert_eq!(a.2, expected_anchor);
        assert_eq!(a.2, b.2);
        assert_eq!(a.4, b.4, "chunk {} rows must match across replay", idx);
        assert!(a.3 > 1_000, "chunk position must advance strictly past previous tx end");
        all_ids.extend_from_slice(&a.4);
    }
    assert_eq!(all_ids, (1..=11).collect::<Vec<_>>());
    assert_eq!(run_a.last().unwrap().3, 9_999);
    assert_eq!(std::fs::read_dir(&spill_root).unwrap().count(), 0);

    let mut pos_exact = BinlogPosition {
        file: "mysql-bin.000051".into(),
        pos: 200,
        gtid_set: None,
    };
    let mut acc_exact = BinlogTxAccumulator::new_with_gtid(false)
        .with_max_tx_buffer_bytes(2_000)
        .with_spill_config(Some(spill_root.clone()), 1_500)
        .with_streaming_large_tx(true)
        .with_stream_chunk_limits(3, 10_000);
    acc_exact
        .on_query("app_db".into(), "BEGIN".into(), &mut pos_exact, 240, 1000, Some(1000))
        .unwrap();
    let mut streamed_count = 0usize;
    for i in 1..=9i64 {
        let mut ev_pos = pos_exact.clone();
        ev_pos.pos = 240 + (i as u64) * 500;
        let out = acc_exact
            .push_change_streaming(make_ev(i), &pos_exact, &ev_pos, Some(1000))
            .unwrap();
        streamed_count += out.len();
    }
    assert_eq!(streamed_count, 3);
    let end_act = acc_exact.on_xid(&mut pos_exact, 8_888, Some(1000));
    match end_act.message.unwrap() {
        BinlogMessage::Transaction {
            events,
            position,
            label_pos,
            chunk_seq,
            is_tx_end,
            ..
        } => {
            assert!(events.is_empty());
            assert_eq!(chunk_seq, Some(3));
            assert!(is_tx_end);
            assert_eq!(position.pos, 8_888);
            assert_eq!(label_pos.unwrap().pos, 200);
        }
        other => panic!("expected empty final Transaction, got {:?}", other),
    }

    let mut pos_rb = BinlogPosition {
        file: "mysql-bin.000052".into(),
        pos: 100,
        gtid_set: None,
    };
    let mut acc_rb = BinlogTxAccumulator::new_with_gtid(false)
        .with_max_tx_buffer_bytes(2_000)
        .with_spill_config(Some(spill_root.clone()), 1_200)
        .with_streaming_large_tx(true)
        .with_stream_chunk_limits(2, 1_200);
    acc_rb
        .on_query("app_db".into(), "BEGIN".into(), &mut pos_rb, 120, 1000, Some(1000))
        .unwrap();
    for i in 1..=4i64 {
        let mut ev_pos = pos_rb.clone();
        ev_pos.pos = 120 + (i as u64) * 500;
        let _ = acc_rb
            .push_change_streaming(make_ev(i), &pos_rb, &ev_pos, Some(1000))
            .unwrap();
    }
    let rb_err = acc_rb
        .on_query("app_db".into(), "ROLLBACK".into(), &mut pos_rb, 3_000, 1000, Some(1000))
        .unwrap_err()
        .to_string();
    assert!(rb_err.contains("FATAL_POLICY_ERROR"), "err={}", rb_err);
    assert!(rb_err.contains("ROLLBACK"), "err={}", rb_err);

    let mut pos_xa = BinlogPosition {
        file: "mysql-bin.000053".into(),
        pos: 100,
        gtid_set: None,
    };
    let mut acc_xa = BinlogTxAccumulator::new_with_gtid(false)
        .with_max_tx_buffer_bytes(64 * 1024)
        .with_spill_config(Some(spill_root.clone()), 1_200)
        .with_streaming_large_tx(true)
        .with_stream_chunk_limits(2, 1_200);
    acc_xa
        .on_query("app_db".into(), "XA START 'no-stream'".into(), &mut pos_xa, 120, 1000, Some(1000))
        .unwrap();
    for i in 1..=5i64 {
        let mut ev_pos = pos_xa.clone();
        ev_pos.pos = 120 + (i as u64) * 500;
        let emitted = acc_xa
            .push_change_streaming(make_ev(i), &pos_xa, &ev_pos, Some(1000))
            .unwrap();
        assert!(emitted.is_empty(), "XA transaction MUST NOT stream before XA COMMIT");
    }
    let _ = acc_xa
        .on_query("app_db".into(), "XA ROLLBACK 'no-stream'".into(), &mut pos_xa, 3_000, 1000, Some(1000))
        .unwrap();

    let mut pos_sp = BinlogPosition {
        file: "mysql-bin.000054".into(),
        pos: 100,
        gtid_set: None,
    };
    let mut acc_sp = BinlogTxAccumulator::new_with_gtid(false)
        .with_max_tx_buffer_bytes(64 * 1024)
        .with_spill_config(Some(spill_root.clone()), 1_200)
        .with_streaming_large_tx(true)
        .with_stream_chunk_limits(2, 1_200);
    acc_sp
        .on_query("app_db".into(), "BEGIN".into(), &mut pos_sp, 120, 1000, Some(1000))
        .unwrap();
    acc_sp
        .on_query("app_db".into(), "SAVEPOINT sp0".into(), &mut pos_sp, 140, 1000, Some(1000))
        .unwrap();
    for i in 1..=5i64 {
        let mut ev_pos = pos_sp.clone();
        ev_pos.pos = 140 + (i as u64) * 500;
        let emitted = acc_sp
            .push_change_streaming(make_ev(i), &pos_sp, &ev_pos, Some(1000))
            .unwrap();
        assert!(emitted.is_empty(), "Tx with active SAVEPOINT MUST spill rather than stream early");
    }
    acc_sp
        .on_query("app_db".into(), "ROLLBACK TO SAVEPOINT sp0".into(), &mut pos_sp, 3_000, 1000, Some(1000))
        .unwrap();
    let act_sp = acc_sp.on_xid(&mut pos_sp, 3_200, Some(1000));
    assert!(act_sp.spilled_commit.is_none());
    assert!(matches!(act_sp.message, Some(BinlogMessage::PositionAdvanced { .. })));

    let _ = std::fs::remove_dir_all(&spill_root);
}

#[tokio::test]
async fn pre_spill_savepoints_preserve_exact_offsets_across_spill_and_rollback() {
    let spill_root = std::env::temp_dir().join(format!(
        "rustcdc_tx_prespill_sp_{}_{}",
        std::process::id(),
        chrono::Utc::now().timestamp_nanos_opt().unwrap_or(0)
    ));
    std::fs::create_dir_all(&spill_root).unwrap();

    let make_ev = |id: i64| ChangeEvent {
        source_db: "shop".into(),
        source_table: "orders".into(),
        op: DmlOp::Insert,
        row: RowRecord {
            columns: vec!["id".into(), "pad".into()],
            values: vec![CellValue::Int(id), CellValue::String("a".repeat(300))],
        },
        before_row: None,
        event_ts_ms: 1_765_000_000_000,
        read_ts_ms: 1_765_000_000_010,
    };

    let mut pos = BinlogPosition {
        file: "mysql-bin.000020".into(),
        pos: 100,
        gtid_set: Some("uuid-1:1-10".into()),
    };
    // Threshold allows ~3 events (~1.5 KB) in memory before spilling to disk.
    let mut acc = BinlogTxAccumulator::new_with_gtid(true)
        .with_max_tx_buffer_bytes(64 * 1024)
        .with_spill_config(Some(spill_root.clone()), 1_600);

    acc.on_gtid("uuid-1".into(), 11, &pos);
    acc.on_query("shop".into(), "BEGIN".into(), &mut pos, 120, 1000, Some(1000))
        .unwrap();
    // Push 2 events in memory (no spill yet) then create sp_pre_1
    acc.push_change(make_ev(1), &pos).unwrap();
    acc.push_change(make_ev(2), &pos).unwrap();
    acc.on_query("shop".into(), "SAVEPOINT sp_pre_1".into(), &mut pos, 130, 1000, Some(1000))
        .unwrap();
    // Push 1 more event (still in memory) then create sp_pre_2
    acc.push_change(make_ev(3), &pos).unwrap();
    acc.on_query("shop".into(), "SAVEPOINT sp_pre_2".into(), &mut pos, 140, 1000, Some(1000))
        .unwrap();
    // Push events 4..=8 to trigger spill flushing events 1..=3.. into disk
    for i in 4..=8 {
        acc.push_change(make_ev(i), &pos).unwrap();
    }
    // Rollback to sp_pre_2 must keep events 1, 2, 3 intact (NOT truncate spill file to 0!)
    acc.on_query(
        "shop".into(),
        "ROLLBACK TO SAVEPOINT sp_pre_2".into(),
        &mut pos,
        200,
        1000,
        Some(1000),
    )
    .unwrap();
    acc.push_change(make_ev(30), &pos).unwrap();
    // Now rollback further to sp_pre_1 -> must keep events 1, 2 intact
    acc.on_query(
        "shop".into(),
        "ROLLBACK TO SAVEPOINT sp_pre_1".into(),
        &mut pos,
        210,
        1000,
        Some(1000),
    )
    .unwrap();
    acc.push_change(make_ev(99), &pos).unwrap();

    let rollback_pos = pos.clone();
    let mut next_pos = pos.clone();
    let action = acc.on_xid(&mut next_pos, 300, Some(1000));
    assert!(action.spilled_commit.is_some());

    let delivered = Arc::new(std::sync::Mutex::new(Vec::<i64>::new()));
    let mut live_pos = rollback_pos.clone();
    deliver_tx_action_with_position_guard(
        &mut live_pos,
        rollback_pos,
        next_pos,
        action,
        &mut |msg| {
            let out = delivered.clone();
            async move {
                if let BinlogMessage::Transaction { events, .. } = msg {
                    let mut g = out.lock().unwrap();
                    for ev in events {
                        if let CellValue::Int(id) = ev.row.values[0] {
                            g.push(id);
                        }
                    }
                }
                Ok(())
            }
        },
    )
    .await
    .unwrap();
    assert_eq!(*delivered.lock().unwrap(), vec![1, 2, 99]);

    let _ = std::fs::remove_dir_all(&spill_root);
}

#[test]
fn gtid_fallback_to_file_pos_and_heartbeat_pending_gtid_and_gtid_edge_cases() {
    // M-2: use_gtid=true with empty/None gtid_set falls back to File+Pos -> stream_uses_gtid=false
    let (uses_none, sids_none) = resolve_stream_gtid_sids(true, None).unwrap();
    assert!(!uses_none);
    assert!(sids_none.is_empty());

    let (uses_empty, sids_empty) = resolve_stream_gtid_sids(true, Some("  ")).unwrap();
    assert!(!uses_empty);
    assert!(sids_empty.is_empty());

    let (uses_valid, sids_valid) = resolve_stream_gtid_sids(
        true,
        Some("a5f8fc5e-5860-11ea-97cd-005056ab83cf:1-10"),
    )
    .unwrap();
    assert!(uses_valid);
    assert_eq!(sids_valid.len(), 1);

    let (uses_disabled, sids_disabled) = resolve_stream_gtid_sids(
        false,
        Some("a5f8fc5e-5860-11ea-97cd-005056ab83cf:1-10"),
    )
    .unwrap();
    assert!(!uses_disabled);
    assert!(sids_disabled.is_empty());

    // Passing stream_uses_gtid=false to BinlogTxAccumulator prevents corrupting position.gtid_set
    let mut pos = BinlogPosition {
        file: "mysql-bin.000001".into(),
        pos: 100,
        gtid_set: None,
    };
    let mut acc = BinlogTxAccumulator::new_with_gtid(uses_none);
    acc.on_gtid("a5f8fc5e-5860-11ea-97cd-005056ab83cf".into(), 99, &pos);
    acc.on_query("shop".into(), "BEGIN".into(), &mut pos, 120, 1000, Some(1000))
        .unwrap();
    let _ = acc.on_xid(&mut pos, 200, Some(1000));
    assert_eq!(pos.gtid_set, None);

    // M-6: multi-byte UTF-8 UUID with byte len == 32 must error instead of panicking on slice
    let non_ascii_32_bytes = format!("{}:1-5", "测".repeat(10) + "ab");
    assert_eq!("测".repeat(10).len() + 2, 32);
    assert!(parse_gtid_set_to_sids(&non_ascii_32_bytes).is_err());

    // M-6: merge_single_gtid coalesces duplicate case-insensitive UUIDs and drops empty intervals
    let merged = merge_single_gtid(
        Some("bad-no-iv,empty-iv:,AAAA-1111:1-3,aaaa-1111:5-7"),
        "AAAA-1111",
        4,
    );
    assert_eq!(merged, "AAAA-1111:1-7");

    // M-12: Heartbeat must NOT advance position while pending_gtid is set (between GTID and BEGIN)
    assert!(should_advance_pos_on_heartbeat(false, None, 200, 100));
    assert!(!should_advance_pos_on_heartbeat(
        false,
        Some(&("uuid-1".into(), 7)),
        200,
        100
    ));
    assert!(!should_advance_pos_on_heartbeat(true, None, 200, 100));
    assert!(!should_advance_pos_on_heartbeat(false, None, 100, 100));
}

#[tokio::test]
async fn probe_binlog_locator_honors_binlog_endpoint_override() {
    let mut extra = std::collections::BTreeMap::new();
    extra.insert("obbinlog_host".into(), serde_json::json!("127.0.0.1"));
    extra.insert("obbinlog_port".into(), serde_json::json!(1));
    let ds = DataSourceSpec {
        id: 1,
        name: "ob-mysql".into(),
        engine_type: rustcdc_protocol::EngineType::Oceanbase,
        protocol: None,
        host: "primary.invalid".into(),
        port: 2883,
        http_port: None,
        database: "shop".into(),
        username: "root".into(),
        password: "".into(),
        verify_ssl: false,
        extra_config: extra,
    };
    let err = probe_binlog_file_start_ts_ms(&ds, 9999, "mysql-bin.000001")
        .await
        .unwrap_err();
    let msg = format!("{:#}", err);
    assert!(
        msg.contains("127.0.0.1:1"),
        "expected locator to connect to resolved obbinlog endpoint, got: {}",
        msg
    );
}
