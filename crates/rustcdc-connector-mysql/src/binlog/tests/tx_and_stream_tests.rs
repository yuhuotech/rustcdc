use crate::binlog::consumer::{
    classify_raw_binlog_event_type, deliver_with_position_guard, ieee_crc32,
    sanitize_rotate_event_filename, MysqlBinlogConsumer, RawBinlogEventAction,
};
use crate::binlog::gtid::{merge_single_gtid, parse_gtid_set_to_sids};
use crate::binlog::tx::{
    is_temporary_table_ddl, parse_xa_prepare_payload, parse_xa_query_xid, BinlogTxAccumulator,
};
use crate::binlog::BinlogMessage;
use anyhow::anyhow;
use std::sync::Arc;
use rustcdc_protocol::{BinlogPosition, CellValue, ChangeEvent, DataSourceSpec, DmlOp, RowRecord};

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
