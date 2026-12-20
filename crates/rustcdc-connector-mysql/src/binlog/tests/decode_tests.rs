use crate::binlog::jsonb_decode::{decode_raw_jsonb_bytes, jsonb_to_serde_value};
use crate::binlog::raw_row::{
    decode_mysql_time2_raw, decode_mysql_time_v1_raw, decode_raw_binlog_cell, read_lenenc_u64,
};
use crate::binlog::row_convert::{binlog_rows_to_record, binlog_rows_to_records_with_tz};
use crate::binlog::value_decode::{
    binlog_value_to_cell, decode_mysql_binary_decimal, format_unix_timestamp_in_tz,
    parse_enum_set_members, parse_epoch_bytes, parse_fixed_offset,
};
use chrono::FixedOffset;
use mysql_async::binlog::jsonb;
use mysql_async::binlog::row::BinlogRow;
use mysql_async::binlog::value::BinlogValue;
use mysql_async::consts::ColumnType;
use mysql_async::Value;
use rustcdc_protocol::{CellValue, DmlOp};
use rustcdc_schema::{ColumnSchema, TableSchema};

#[test]
fn decodes_minimal_binlog_row_images_using_sparse_column_ordinals() {
    use mysql_async::Value;
    use std::sync::Arc;
    use rustcdc_schema::ColumnSchema;

    let make_col = |name: &str, raw: &str, dt: &str| ColumnSchema {
        name: name.into(),
        raw_column_type: raw.into(),
        data_type: dt.into(),
        char_max_len: None,
        numeric_precision: None,
        numeric_scale: None,
        datetime_precision: None,
        is_unsigned: false,
        nullable: true,
        default_value: None,
        default_is_expr: false,
        comment: None,
        is_primary_key: name == "id",
        is_doris_key: false,
        pk_ordinal: if name == "id" { Some(1) } else { None },
        auto_increment: false,
        is_identity: false,
        identity_always: false,
        is_generated: false,
        is_virtual_generated: false,
    };
    let schema = TableSchema {
        database: "db".into(),
        table: "rt_orders".into(),
        columns: vec![
            make_col("id", "bigint", "bigint"),
            make_col("customer_name", "varchar(64)", "varchar"),
            make_col("status", "tinyint(1)", "tinyint"),
            make_col("amount", "decimal(18,2)", "decimal"),
            make_col("created_at", "datetime(3)", "datetime"),
            make_col("ext_json", "json", "json"),
            make_col("vip_tag", "varchar(32)", "varchar"),
        ],
        primary_keys: vec!["id".into()],
        unique_keys: vec![],
        comment: None,
        table_model: None,
    };
    let empty_cols: Arc<[mysql_async::Column]> = Vec::new().into_boxed_slice().into();

    // 1. MINIMAL UPDATE: before has only PK (ord 0), after has only status (ord 2) & amount (ord 3)
    let before = BinlogRow::new(vec![Some(BinlogValue::Value(Value::Int(2)))], empty_cols.clone());
    let after = BinlogRow::new(
        vec![
            Some(BinlogValue::Value(Value::Int(9))),
            Some(BinlogValue::Value(Value::Bytes(b"299.99".to_vec()))),
        ],
        empty_cols.clone(),
    );
    let rec_upd = binlog_rows_to_record(
        Some(&before),
        Some(&[0]),
        Some(&after),
        Some(&[2, 3]),
        7,
        DmlOp::Update,
        Some(&schema),
    );
    assert_eq!(rec_upd.columns, vec!["id", "status", "amount"]);
    assert_eq!(
        rec_upd.values,
        vec![
            CellValue::Int(2),
            CellValue::Int(9),
            CellValue::Decimal("299.99".into()),
        ]
    );

    // 2. MINIMAL INSERT omitting default/null middle columns (ords 4 & 5 omitted, ord 6 vip_tag present)
    let after_ins = BinlogRow::new(
        vec![
            Some(BinlogValue::Value(Value::Int(8))),
            Some(BinlogValue::Value(Value::Bytes(b"Henry".to_vec()))),
            Some(BinlogValue::Value(Value::Int(1))),
            Some(BinlogValue::Value(Value::Bytes(b"888.88".to_vec()))),
            Some(BinlogValue::Value(Value::Bytes(b"GOLD".to_vec()))),
        ],
        empty_cols.clone(),
    );
    let rec_ins = binlog_rows_to_record(
        None,
        None,
        Some(&after_ins),
        Some(&[0, 1, 2, 3, 6]),
        7,
        DmlOp::Insert,
        Some(&schema),
    );
    assert_eq!(
        rec_ins.columns,
        vec!["id", "customer_name", "status", "amount", "vip_tag"]
    );
    assert_eq!(rec_ins.values[4], CellValue::String("GOLD".into()));

    // 3. Explicit NULL in bitmap IS preserved (not dropped)
    let after_null = BinlogRow::new(
        vec![Some(BinlogValue::Value(Value::NULL))],
        empty_cols.clone(),
    );
    let rec_null = binlog_rows_to_record(
        Some(&before),
        Some(&[0]),
        Some(&after_null),
        Some(&[6]),
        7,
        DmlOp::Update,
        Some(&schema),
    );
    assert_eq!(rec_null.columns, vec!["id", "vip_tag"]);
    assert_eq!(rec_null.values, vec![CellValue::Int(2), CellValue::Null]);

    // 4. MINIMAL DELETE: only PK in before (ord 0)
    let rec_del = binlog_rows_to_record(
        Some(&before),
        Some(&[0]),
        None,
        None,
        7,
        DmlOp::Delete,
        Some(&schema),
    );
    assert_eq!(rec_del.columns, vec!["id"]);
    assert_eq!(rec_del.values, vec![CellValue::Int(2)]);
}
#[test]
fn decodes_unsigned_timestamp_enum_set_and_splits_pk_update() {
    use mysql_async::Value;
    use std::sync::Arc;

    let mut c_id = ColumnSchema::from_raw_type("id", "bigint unsigned");
    c_id.is_primary_key = true;
    let c_cnt = ColumnSchema::from_raw_type("cnt", "tinyint unsigned");
    let c_ts = ColumnSchema::from_raw_type("updated_at", "timestamp(3)");
    let c_enum = ColumnSchema::from_raw_type("state", "enum('init','paid','cancel')");
    let c_set = ColumnSchema::from_raw_type("flags", "set('vip','fast','gift')");

    let schema = TableSchema {
        database: "shop".into(),
        table: "orders".into(),
        columns: vec![c_id, c_cnt, c_ts, c_enum, c_set],
        primary_keys: vec!["id".into()],
        unique_keys: vec![],
        comment: None,
        table_model: None,
    };
    let empty_cols: Arc<[mysql_async::Column]> = Vec::new().into_boxed_slice().into();

    // Simulate MySQL 5.7 decoding UNSIGNED values as negative signed Value::Int, TIMESTAMP2 as epoch bytes,
    // ENUM as 1-based Int, SET as LE bitmask bytes [0b101 = 5 -> "vip,gift"]
    let row = BinlogRow::new(
        vec![
            Some(BinlogValue::Value(Value::Int(-1))), // u64::MAX
            Some(BinlogValue::Value(Value::Int(-56))), // 200u8
            Some(BinlogValue::Value(Value::Bytes(b"1700000000.123000".to_vec()))),
            Some(BinlogValue::Value(Value::Int(2))), // "paid"
            Some(BinlogValue::Value(Value::Bytes(vec![0x05]))), // "vip,gift"
        ],
        empty_cols.clone(),
    );
    let recs = binlog_rows_to_records_with_tz(
        None,
        None,
        Some(&row),
        Some(&[0, 1, 2, 3, 4]),
        5,
        DmlOp::Insert,
        Some(&schema),
        "Asia/Shanghai",
    )
    .unwrap();
    assert_eq!(recs.len(), 1);
    assert_eq!(recs[0].1.values[0], CellValue::UInt(u64::MAX));
    assert_eq!(recs[0].1.values[1], CellValue::UInt(200));
    assert_eq!(
        recs[0].1.values[2],
        CellValue::String("2023-11-15 06:13:20.123".into())
    );
    assert_eq!(recs[0].1.values[3], CellValue::String("paid".into()));
    assert_eq!(recs[0].1.values[4], CellValue::String("vip,gift".into()));

    // UPDATE modifying PK in FULL row image must split into Delete(old_pk) + Insert(new_pk)
    let before_full = BinlogRow::new(
        vec![
            Some(BinlogValue::Value(Value::UInt(100))),
            Some(BinlogValue::Value(Value::UInt(1))),
            Some(BinlogValue::Value(Value::Bytes(b"1700000000.000000".to_vec()))),
            Some(BinlogValue::Value(Value::Int(1))),
            Some(BinlogValue::Value(Value::Bytes(vec![0x01]))),
        ],
        empty_cols.clone(),
    );
    let after_full = BinlogRow::new(
        vec![
            Some(BinlogValue::Value(Value::UInt(200))),
            Some(BinlogValue::Value(Value::UInt(1))),
            Some(BinlogValue::Value(Value::Bytes(b"1700000000.000000".to_vec()))),
            Some(BinlogValue::Value(Value::Int(2))),
            Some(BinlogValue::Value(Value::Bytes(vec![0x01]))),
        ],
        empty_cols.clone(),
    );
    let split = binlog_rows_to_records_with_tz(
        Some(&before_full),
        Some(&[0, 1, 2, 3, 4]),
        Some(&after_full),
        Some(&[0, 1, 2, 3, 4]),
        5,
        DmlOp::Update,
        Some(&schema),
        "Asia/Shanghai",
    )
    .unwrap();
    assert_eq!(split.len(), 2);
    assert_eq!(split[0].0, DmlOp::Delete);
    assert_eq!(split[0].1.values[0], CellValue::UInt(100));
    assert_eq!(split[1].0, DmlOp::Insert);
    assert_eq!(split[1].1.values[0], CellValue::UInt(200));

    // MINIMAL PK update with incomplete columns MUST return FATAL_POLICY_ERROR instead of silently dropping columns
    let before_min = BinlogRow::new(vec![Some(BinlogValue::Value(Value::UInt(100)))], empty_cols.clone());
    let after_min = BinlogRow::new(vec![Some(BinlogValue::Value(Value::UInt(200)))], empty_cols);
    let err = binlog_rows_to_records_with_tz(
        Some(&before_min),
        Some(&[0]),
        Some(&after_min),
        Some(&[0]),
        5,
        DmlOp::Update,
        Some(&schema),
        "Asia/Shanghai",
    )
    .unwrap_err();
    assert!(err.to_string().contains("FATAL_POLICY_ERROR"));
}
#[test]
fn enum_trailing_backslash_and_year_zero_and_time_bounds_work() {
    // Backslash in ENUM member is literal in MySQL, must NOT swallow closing quote
    let members = parse_enum_set_members("enum('a\\','b''c','d')");
    assert_eq!(members, vec!["a\\", "b'c", "d"]);

    // YEAR 0000 misdecoded as "1900" by mysql_common is corrected to Int(0)
    let year_col = ColumnSchema::from_raw_type("y", "year");
    assert_eq!(
        binlog_value_to_cell(
            &BinlogValue::Value(Value::Bytes(b"1900".to_vec())),
            Some(&year_col),
            "Asia/Shanghai"
        )
        .unwrap(),
        CellValue::Int(0)
    );
    assert_eq!(
        binlog_value_to_cell(
            &BinlogValue::Value(Value::Bytes(b"2026".to_vec())),
            Some(&year_col),
            "Asia/Shanghai"
        )
        .unwrap(),
        CellValue::Int(2026)
    );

    // Corrupted TIME value from mysql_common negative TIME(1)/(2) underflow is rejected
    let time_col = ColumnSchema::from_raw_type("dur", "time(1)");
    let bad_time = binlog_value_to_cell(
        &BinlogValue::Value(Value::Time(true, 0, 1, 2, 3, 2_000_000)),
        Some(&time_col),
        "Asia/Shanghai",
    );
    assert!(bad_time.is_err());
}
#[test]
fn decodes_jsonb_opaque_types_and_time2_negative_fractional_and_over_256h() {
    // 1. JSONB Opaque: DATE, DATETIME2, TIME2 (>256h & negative), NEWDECIMAL, UTF-8, binary hex
    let make_packed_dt = |y: u64, mo: u64, d: u64, h: u64, mi: u64, s: u64, us: u64| -> [u8; 8] {
        let ymd = ((y * 13 + mo) << 5) | d;
        let hms = (h << 12) | (mi << 6) | s;
        let intpart = (ymd << 17) | hms;
        (((intpart << 24) | us) as i64).to_le_bytes()
    };
    let d_opaque = jsonb::Value::Opaque(jsonb::OpaqueValue::new(
        ColumnType::MYSQL_TYPE_DATE,
        make_packed_dt(2026, 12, 6, 0, 0, 0, 0).to_vec(),
    ));
    assert_eq!(jsonb_to_serde_value(&d_opaque).unwrap(), serde_json::json!("2026-12-06"));

    let dt_opaque = jsonb::Value::Opaque(jsonb::OpaqueValue::new(
        ColumnType::MYSQL_TYPE_DATETIME2,
        make_packed_dt(2026, 12, 6, 14, 30, 5, 123_456).to_vec(),
    ));
    assert_eq!(
        jsonb_to_serde_value(&dt_opaque).unwrap(),
        serde_json::json!("2026-12-06 14:30:05.123456")
    );

    // Negative TIME2 in JSONB Opaque: -300:15:20.500000
    let t_int = (300u64 << 12) | (15u64 << 6) | 20u64;
    let t_packed = -(((t_int << 24) | 500_000u64) as i64);
    let t_opaque = jsonb::Value::Opaque(jsonb::OpaqueValue::new(
        ColumnType::MYSQL_TYPE_TIME2,
        t_packed.to_le_bytes().to_vec(),
    ));
    assert_eq!(
        jsonb_to_serde_value(&t_opaque).unwrap(),
        serde_json::json!("-300:15:20.500000")
    );

    // NEWDECIMAL in JSONB Opaque: -12.34 (precision=4, scale=2, wire=[0x73, 0xDD])
    let dec_opaque = jsonb::Value::Opaque(jsonb::OpaqueValue::new(
        ColumnType::MYSQL_TYPE_NEWDECIMAL,
        vec![4, 2, 0x73, 0xDD],
    ));
    assert_eq!(jsonb_to_serde_value(&dec_opaque).unwrap(), serde_json::json!(-12.34));

    // Binary fallback in JSONB Opaque -> hex string (no JsonbToJsonError::Opaque!)
    let bin_opaque = jsonb::Value::Opaque(jsonb::OpaqueValue::new(
        ColumnType::MYSQL_TYPE_BLOB,
        vec![0x00, 0xFF, 0xAB],
    ));
    assert_eq!(jsonb_to_serde_value(&bin_opaque).unwrap(), serde_json::json!("00ffab"));

    // 2. Raw TIME2 decoding: >= 256h (838:59:59) & negative TIME(1)/(2) fractional seconds
    let time_col = ColumnSchema::from_raw_type("dur", "time(2)");
    // -00:00:00.10 in TIME(2): intpart_raw = 0x7FFFFF (-1), frac = 246 (256 - 10)
    let (v_neg_t1, used1) = decode_mysql_time2_raw(&[0x7F, 0xFF, 0xFF, 246], 2).unwrap();
    assert_eq!(used1, 4);
    assert_eq!(
        binlog_value_to_cell(&BinlogValue::Value(v_neg_t1), Some(&time_col), "Asia/Shanghai")
            .unwrap(),
        CellValue::String("-00:00:00.1".into())
    );

    // -00:00:01.10 in TIME(2): intpart_raw = 0x7FFFFE (-2), frac = 246
    let (v_neg_t2, _) = decode_mysql_time2_raw(&[0x7F, 0xFF, 0xFE, 246], 2).unwrap();
    assert_eq!(
        binlog_value_to_cell(&BinlogValue::Value(v_neg_t2), Some(&time_col), "Asia/Shanghai")
            .unwrap(),
        CellValue::String("-00:00:01.1".into())
    );

    // +838:59:59 in TIME(0): hms = (838 << 12) | (59 << 6) | 59 = 0x346EFB; + 0x800000 = 0xB46EFB
    let (v_max_h, used0) = decode_mysql_time2_raw(&[0xB4, 0x6E, 0xFB], 0).unwrap();
    assert_eq!(used0, 3);
    assert_eq!(
        binlog_value_to_cell(&BinlogValue::Value(v_max_h), Some(&time_col), "Asia/Shanghai")
            .unwrap(),
        CellValue::String("838:59:59".into())
    );

    // -838:59:59 in TIME(0): 0x800000 - 0x346EFB = 0x4B9105
    let (v_min_h, _) = decode_mysql_time2_raw(&[0x4B, 0x91, 0x05], 0).unwrap();
    assert_eq!(
        binlog_value_to_cell(&BinlogValue::Value(v_min_h), Some(&time_col), "Asia/Shanghai")
            .unwrap(),
        CellValue::String("-838:59:59".into())
    );

    // +300:15:20.500000 in TIME(6)
    let hms_300 = (300u64 << 12) | (15u64 << 6) | 20u64;
    let raw_300 = ((hms_300 << 24) + 500_000) + 0x8000_0000_0000u64;
    let b6 = raw_300.to_be_bytes();
    let (v_300, used6) = decode_mysql_time2_raw(&b6[2..8], 6).unwrap();
    assert_eq!(used6, 6);
    assert_eq!(
        binlog_value_to_cell(&BinlogValue::Value(v_300), Some(&time_col), "Asia/Shanghai")
            .unwrap(),
        CellValue::String("300:15:20.5".into())
    );

    // Binlog zero TIMESTAMP & zero DATETIME follow nullable -> Null, NOT NULL / PK -> 1970-01-01
    let ts_nullable = ColumnSchema::from_raw_type("ts_opt", "timestamp");
    let mut ts_not_null = ColumnSchema::from_raw_type("ts_req", "timestamp");
    ts_not_null.nullable = false;
    assert_eq!(
        binlog_value_to_cell(&BinlogValue::Value(Value::Int(0)), Some(&ts_nullable), "Asia/Shanghai")
            .unwrap(),
        CellValue::Null
    );
    assert_eq!(
        binlog_value_to_cell(
            &BinlogValue::Value(Value::Bytes(b"0.000000".to_vec())),
            Some(&ts_nullable),
            "Asia/Shanghai"
        )
        .unwrap(),
        CellValue::Null
    );
    assert_eq!(
        binlog_value_to_cell(&BinlogValue::Value(Value::Int(0)), Some(&ts_not_null), "Asia/Shanghai")
            .unwrap(),
        CellValue::String("1970-01-01 00:00:00".into())
    );

    // 3. Raw TIME v1 (>256h and negative) and raw JSONB bytes with Opaque DATE
    let raw_v1_neg = (-300_1520i32).to_le_bytes();
    let (v1_val, v1_used) = decode_mysql_time_v1_raw(&raw_v1_neg[0..3]).unwrap();
    assert_eq!(v1_used, 3);
    assert_eq!(
        binlog_value_to_cell(&BinlogValue::Value(v1_val), Some(&time_col), "Asia/Shanghai")
            .unwrap(),
        CellValue::String("-300:15:20".into())
    );

    let mut raw_jb_opaque = vec![0x0F, ColumnType::MYSQL_TYPE_DATE as u8, 8];
    raw_jb_opaque.extend_from_slice(&make_packed_dt(2026, 12, 6, 0, 0, 0, 0));
    assert_eq!(
        decode_raw_jsonb_bytes(&raw_jb_opaque).unwrap(),
        serde_json::json!("2026-12-06")
    );
}
#[test]
fn pure_time_tz_decimal_jsonb_and_lenenc_decoders() {
    assert_eq!(parse_fixed_offset("UTC"), FixedOffset::east_opt(0));
    assert_eq!(parse_fixed_offset("+08:00"), FixedOffset::east_opt(8 * 3600));
    assert_eq!(
        parse_fixed_offset("-05:30"),
        FixedOffset::east_opt(-(5 * 3600 + 30 * 60))
    );
    assert_eq!(parse_fixed_offset("invalid"), None);

    assert_eq!(parse_epoch_bytes(b"1700000000"), Some((1_700_000_000, 0)));
    assert_eq!(
        parse_epoch_bytes(b"1700000000.5"),
        Some((1_700_000_000, 500_000))
    );
    assert_eq!(parse_epoch_bytes(b"not_a_number"), None);

    assert_eq!(
        format_unix_timestamp_in_tz(0, 0, 0, "UTC"),
        "1970-01-01 00:00:00"
    );
    assert_eq!(
        format_unix_timestamp_in_tz(1_700_000_000, 123_000, 3, "UTC"),
        "2023-11-14 22:13:20.123"
    );
    assert_eq!(
        format_unix_timestamp_in_tz(1_700_000_000, 0, 0, "+08:00"),
        "2023-11-15 06:13:20"
    );

    // Positive DECIMAL(12, 2): 1234567890.12
    let mut pos_dec = Vec::new();
    pos_dec.push(1u8 ^ 0x80);
    pos_dec.extend_from_slice(&234_567_890u32.to_be_bytes());
    pos_dec.push(12u8);
    assert_eq!(
        decode_mysql_binary_decimal(&pos_dec, 12, 2).unwrap(),
        ("1234567890.12".to_string(), 6)
    );
    // Negative zero DECIMAL(4, 2) normalizes without minus sign
    assert_eq!(
        decode_mysql_binary_decimal(&[0x7F, 0xFF], 4, 2).unwrap(),
        ("0.00".to_string(), 2)
    );
    assert!(decode_mysql_binary_decimal(&[], 0, 0).is_err());
    assert!(decode_mysql_binary_decimal(&[0x80], 4, 2).is_err());

    assert_eq!(read_lenenc_u64(&[0xFA]).unwrap(), (0xFA, 1));
    assert_eq!(read_lenenc_u64(&[0xFC, 0x34, 0x12]).unwrap(), (0x1234, 3));
    assert_eq!(
        read_lenenc_u64(&[0xFD, 0x56, 0x34, 0x12]).unwrap(),
        (0x123456, 4)
    );
    assert_eq!(
        read_lenenc_u64(&[0xFE, 1, 0, 0, 0, 0, 0, 0, 0]).unwrap(),
        (1, 9)
    );
    assert!(read_lenenc_u64(&[0xFC, 0x01]).is_err());

    assert_eq!(decode_raw_jsonb_bytes(&[]).unwrap(), serde_json::Value::Null);
    assert_eq!(
        decode_raw_jsonb_bytes(&[0x04, 0x01]).unwrap(),
        serde_json::json!(true)
    );
    assert_eq!(
        decode_raw_jsonb_bytes(&[0x0C, 0x02, b'h', b'i']).unwrap(),
        serde_json::json!("hi")
    );
    assert!(decode_raw_jsonb_bytes(&[0xFF]).is_err());
}

#[test]
fn update_omits_before_row_when_not_retained_while_preserving_pk_change_detection() {
    use crate::binlog::row_convert::binlog_rows_to_events_with_tz_opts;

    let mut id_col = ColumnSchema::from_raw_type("id", "bigint");
    id_col.is_primary_key = true;
    let body_col = ColumnSchema::from_raw_type("body", "longtext");
    let schema = TableSchema {
        database: "app".into(),
        table: "docs".into(),
        columns: vec![id_col, body_col],
        primary_keys: vec!["id".into()],
        unique_keys: vec![],
        comment: None,
        table_model: None,
    };
    let empty_cols: std::sync::Arc<[mysql_async::Column]> = Vec::new().into_boxed_slice().into();

    let before_same_pk = BinlogRow::new(
        vec![
            Some(BinlogValue::Value(Value::Int(42))),
            Some(BinlogValue::Value(Value::Bytes(b"old-big-payload".to_vec()))),
        ],
        empty_cols.clone(),
    );
    let after_same_pk = BinlogRow::new(
        vec![
            Some(BinlogValue::Value(Value::Int(42))),
            Some(BinlogValue::Value(Value::Bytes(b"new-big-payload".to_vec()))),
        ],
        empty_cols.clone(),
    );
    let evs_no_before = binlog_rows_to_events_with_tz_opts(
        Some(&before_same_pk),
        Some(&[0, 1]),
        Some(&after_same_pk),
        Some(&[0, 1]),
        2,
        DmlOp::Update,
        Some(&schema),
        "Asia/Shanghai",
        false,
    )
    .unwrap();
    assert_eq!(evs_no_before.len(), 1);
    assert_eq!(evs_no_before[0].0, DmlOp::Update);
    assert_eq!(evs_no_before[0].1.values[1], CellValue::String("new-big-payload".into()));
    assert!(evs_no_before[0].2.is_none(), "before_row must be omitted when retain_before_row=false");

    let evs_with_before = binlog_rows_to_events_with_tz_opts(
        Some(&before_same_pk),
        Some(&[0, 1]),
        Some(&after_same_pk),
        Some(&[0, 1]),
        2,
        DmlOp::Update,
        Some(&schema),
        "Asia/Shanghai",
        true,
    )
    .unwrap();
    assert_eq!(evs_with_before.len(), 1);
    assert_eq!(
        evs_with_before[0].2.as_ref().unwrap().values[1],
        CellValue::String("old-big-payload".into())
    );

    let after_new_pk = BinlogRow::new(
        vec![
            Some(BinlogValue::Value(Value::Int(99))),
            Some(BinlogValue::Value(Value::Bytes(b"moved-payload".to_vec()))),
        ],
        empty_cols,
    );
    let evs_pk_split = binlog_rows_to_events_with_tz_opts(
        Some(&before_same_pk),
        Some(&[0, 1]),
        Some(&after_new_pk),
        Some(&[0, 1]),
        2,
        DmlOp::Update,
        Some(&schema),
        "Asia/Shanghai",
        false,
    )
    .unwrap();
    assert_eq!(evs_pk_split.len(), 2);
    assert_eq!(evs_pk_split[0].0, DmlOp::Delete);
    assert_eq!(evs_pk_split[0].1.values[0], CellValue::Int(42));
    assert_eq!(evs_pk_split[1].0, DmlOp::Insert);
    assert_eq!(evs_pk_split[1].1.values[0], CellValue::Int(99));
}

#[test]
fn resolve_binlog_event_schema_handles_mysql_virtual_cols_and_mariadb_fallback() {
    use super::super::consumer::resolve_binlog_event_schema;
    use rustcdc_schema::{ColumnSchema, TableSchema};

    let mut vcol = ColumnSchema::from_raw_type("REF1", "varchar(50)");
    vcol.is_generated = true;
    vcol.is_virtual_generated = true;

    let schema = TableSchema {
        database: "wms_prod".into(),
        table: "doc_order_header".into(),
        columns: vec![
            ColumnSchema::from_raw_type("orderNo", "varchar(32)"),
            vcol,
            ColumnSchema::from_raw_type("status", "varchar(16)"),
        ],
        primary_keys: vec!["orderNo".into()],
        unique_keys: vec![],
        comment: None,
        table_model: None,
    };

    // 1. Oracle MySQL / TXSQL: binlog includes VIRTUAL GENERATED column (3 == 3)
    let resolved_mysql = resolve_binlog_event_schema(Some(schema.clone()), 3).unwrap().unwrap();
    assert_eq!(resolved_mysql.columns.len(), 3);
    assert_eq!(resolved_mysql.columns[1].name, "REF1");

    // 2. MariaDB: binlog omits VIRTUAL GENERATED column (2 == non-virtual count)
    let resolved_maria = resolve_binlog_event_schema(Some(schema.clone()), 2).unwrap().unwrap();
    let maria_names: Vec<&str> = resolved_maria.columns.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(maria_names, vec!["orderNo", "status"]);

    // 3. Genuine schema drift (4 cols in binlog vs 3 cached) still fails fast
    assert_eq!(resolve_binlog_event_schema(Some(schema), 4), Err(3));
}

#[test]
fn jsonb_rejects_cyclic_backward_offsets_and_excessive_nesting_depth() {
    // M-5: SmallArray (type 0x02) with 1 element pointing back to offset 0 (cyclic header)
    let mut cyclic_arr = vec![0x02];
    cyclic_arr.extend_from_slice(&1u16.to_le_bytes()); // elem_cnt = 1
    cyclic_arr.extend_from_slice(&7u16.to_le_bytes()); // byte_sz = 7 (header_end = 4 + 3 = 7)
    cyclic_arr.push(0x02); // v_type = SmallArray
    cyclic_arr.extend_from_slice(&0u16.to_le_bytes()); // v_ofs = 0 (< header_end!)
    assert!(decode_raw_jsonb_bytes(&cyclic_arr).is_err());

    // M-5: SmallObject (type 0x00) with 1 key "a" and value offset pointing backward into header
    let mut cyclic_obj = vec![0x00];
    cyclic_obj.extend_from_slice(&1u16.to_le_bytes()); // elem_cnt = 1
    cyclic_obj.extend_from_slice(&12u16.to_le_bytes()); // byte_sz = 12 (header_end = 4+4+3 = 11, key "a" at 11)
    cyclic_obj.extend_from_slice(&11u16.to_le_bytes()); // k_ofs = 11
    cyclic_obj.extend_from_slice(&1u16.to_le_bytes()); // k_len = 1
    cyclic_obj.push(0x00); // v_type = SmallObject
    cyclic_obj.extend_from_slice(&0u16.to_le_bytes()); // v_ofs = 0 (< header_end!)
    cyclic_obj.push(b'a');
    assert!(decode_raw_jsonb_bytes(&cyclic_obj).is_err());

    // M-5: Deeply nested raw JSONB array exceeding MAX_JSONB_DEPTH (128)
    let mut deep_payload = vec![0x04, 0x01]; // literal true (type + value)
    // Wrap 140 nested SmallArray containers (type byte stored in parent's value entry)
    let mut inner_type = 0x04u8;
    let mut inner_body = vec![0x01u8]; // literal true body
    for _ in 0..140 {
        let mut arr_body = Vec::new();
        let total_sz = (7 + inner_body.len()) as u16;
        arr_body.extend_from_slice(&1u16.to_le_bytes());
        arr_body.extend_from_slice(&total_sz.to_le_bytes());
        if inner_type == 0x04 {
            // Put non-inlined string first, then wrap with SmallArray (type 0x02 is never inlined)
            arr_body.clear();
            let s_body = vec![0x01, b'x']; // varlen=1, "x"
            let sz = (7 + s_body.len()) as u16;
            arr_body.extend_from_slice(&1u16.to_le_bytes());
            arr_body.extend_from_slice(&sz.to_le_bytes());
            arr_body.push(0x0C); // string
            arr_body.extend_from_slice(&7u16.to_le_bytes());
            arr_body.extend_from_slice(&s_body);
        } else {
            arr_body.push(inner_type);
            arr_body.extend_from_slice(&7u16.to_le_bytes());
            arr_body.extend_from_slice(&inner_body);
        }
        inner_type = 0x02;
        inner_body = arr_body;
    }
    deep_payload.clear();
    deep_payload.push(inner_type);
    deep_payload.extend_from_slice(&inner_body);

    let err = decode_raw_jsonb_bytes(&deep_payload).unwrap_err();
    assert!(err.to_string().contains("depth"), "err={}", err);

    // Verify jsonb_to_serde_value_depth enforces the same MAX_JSONB_DEPTH guard
    let err2 = crate::binlog::jsonb_decode::jsonb_to_serde_value_depth(
        &jsonb::Value::Null,
        crate::binlog::jsonb_decode::MAX_JSONB_DEPTH + 1,
    )
    .unwrap_err();
    assert!(err2.to_string().contains("depth"), "err={}", err2);
}

#[test]
fn fixed_offset_supports_z_gmt_hhmm_and_clamps_micros_and_raw_row_signed_and_year_zero() {
    // M-9: Z, GMT, ±HHMM fixed offset support & micros clamping
    assert_eq!(parse_fixed_offset("Z"), FixedOffset::east_opt(0));
    assert_eq!(parse_fixed_offset("z"), FixedOffset::east_opt(0));
    assert_eq!(parse_fixed_offset("GMT"), FixedOffset::east_opt(0));
    assert_eq!(parse_fixed_offset("+0800"), FixedOffset::east_opt(8 * 3600));
    assert_eq!(
        parse_fixed_offset("-0530"),
        FixedOffset::east_opt(-(5 * 3600 + 30 * 60))
    );
    assert_eq!(parse_fixed_offset("+2500"), None);
    assert_eq!(parse_fixed_offset("SYSTEM"), None);

    assert_eq!(
        format_unix_timestamp_in_tz(1_700_000_000, 1_234_567, 3, "Z"),
        "2023-11-14 22:13:20.999"
    );
    assert_eq!(
        format_unix_timestamp_in_tz(1_700_000_000, 123_000, 3, "+0800"),
        "2023-11-15 06:13:20.123"
    );
    assert_eq!(
        format_unix_timestamp_in_tz(1_700_000_000, 0, 0, "SYSTEM"),
        "2023-11-15 06:13:20"
    );

    // M-14: raw_row YEAR 0 -> Value::Int(0), non-zero -> 1900+y; integers -> signed Value::Int
    let (yr0, n_yr0) = decode_raw_binlog_cell(ColumnType::MYSQL_TYPE_YEAR, &[], false, &[0]).unwrap();
    assert_eq!(n_yr0, 1);
    assert_eq!(
        binlog_value_to_cell(&yr0, None, "UTC").unwrap(),
        CellValue::Int(0)
    );
    let (yr2026, _) =
        decode_raw_binlog_cell(ColumnType::MYSQL_TYPE_YEAR, &[], false, &[126]).unwrap();
    let yr_col = ColumnSchema::from_raw_type("y", "year");
    assert_eq!(
        binlog_value_to_cell(&yr2026, Some(&yr_col), "UTC").unwrap(),
        CellValue::Int(2026)
    );

    let (tiny_neg, _) =
        decode_raw_binlog_cell(ColumnType::MYSQL_TYPE_TINY, &[], false, &[0xFF]).unwrap();
    assert_eq!(
        binlog_value_to_cell(&tiny_neg, None, "UTC").unwrap(),
        CellValue::Int(-1)
    );
    let tiny_u_col = ColumnSchema::from_raw_type("t", "tinyint unsigned");
    assert_eq!(
        binlog_value_to_cell(&tiny_neg, Some(&tiny_u_col), "UTC").unwrap(),
        CellValue::UInt(255)
    );

    let (short_neg, _) = decode_raw_binlog_cell(
        ColumnType::MYSQL_TYPE_SHORT,
        &[],
        false,
        &(-1234i16).to_le_bytes(),
    )
    .unwrap();
    assert_eq!(
        binlog_value_to_cell(&short_neg, None, "UTC").unwrap(),
        CellValue::Int(-1234)
    );

    let (int24_neg, _) =
        decode_raw_binlog_cell(ColumnType::MYSQL_TYPE_INT24, &[], false, &[0xFF, 0xFF, 0xFF])
            .unwrap();
    assert_eq!(
        binlog_value_to_cell(&int24_neg, None, "UTC").unwrap(),
        CellValue::Int(-1)
    );
    let med_u_col = ColumnSchema::from_raw_type("m", "mediumint unsigned");
    assert_eq!(
        binlog_value_to_cell(&int24_neg, Some(&med_u_col), "UTC").unwrap(),
        CellValue::UInt(16_777_215)
    );

    let (long_neg, _) = decode_raw_binlog_cell(
        ColumnType::MYSQL_TYPE_LONG,
        &[],
        false,
        &(-42_000i32).to_le_bytes(),
    )
    .unwrap();
    assert_eq!(
        binlog_value_to_cell(&long_neg, None, "UTC").unwrap(),
        CellValue::Int(-42_000)
    );

    let (ll_neg, _) = decode_raw_binlog_cell(
        ColumnType::MYSQL_TYPE_LONGLONG,
        &[],
        false,
        &(-1i64).to_le_bytes(),
    )
    .unwrap();
    assert_eq!(
        binlog_value_to_cell(&ll_neg, None, "UTC").unwrap(),
        CellValue::Int(-1)
    );
    let big_u_col = ColumnSchema::from_raw_type("b", "bigint unsigned");
    assert_eq!(
        binlog_value_to_cell(&ll_neg, Some(&big_u_col), "UTC").unwrap(),
        CellValue::UInt(u64::MAX)
    );
}
