use super::*;

#[test]
fn renders_wedata_date_and_custom_macros() {
    let mut params = BTreeMap::new();
    params.insert("dt_tag".into(), "\"${yyyy-MM-dd-1d}\"".into());
    let sql = render_schedule_macros(
        "dt = '${yyyyMMdd}' AND prev = '${dt_tag}'",
        "20261205",
        &params,
    );
    assert_eq!(sql, "dt = '20261205' AND prev = '2026-12-04'");
}

#[test]
fn maps_and_transforms_offline_fields() {
    let row = RowRecord {
        columns: vec!["customer_id".into(), "account".into()],
        values: vec![CellValue::Int(42), CellValue::String("  Alice  ".into())],
    };
    let mappings = vec![
        FieldMappingItem {
            source_column: Some("customer_id".into()),
            source_type: None,
            constant_expr: None,
            target_column: "user_id".into(),
            target_type: None,
            transform: None,
        },
        FieldMappingItem {
            source_column: Some("account".into()),
            source_type: None,
            constant_expr: None,
            target_column: "name_upper".into(),
            target_type: None,
            transform: Some("trim".into()),
        },
        FieldMappingItem {
            source_column: None,
            source_type: None,
            constant_expr: Some("'${yyyy-MM-dd}'".into()),
            target_column: "biz_dt".into(),
            target_type: None,
            transform: None,
        },
    ];
    let mapped = apply_field_mappings(&row, &mappings, "20261205", &BTreeMap::new()).unwrap();
    assert_eq!(mapped.columns, vec!["user_id", "name_upper", "biz_dt"]);
    assert_eq!(mapped.values[0], CellValue::Int(42));
    assert_eq!(mapped.values[1], CellValue::String("Alice".into()));
    assert_eq!(mapped.values[2], CellValue::String("2026-12-05".into()));
}

#[test]
fn all_six_transform_expressions_and_realtime_row_matrix_work() {
    let row = RowRecord {
        columns: vec!["name".into(), "dt".into(), "note".into()],
        values: vec![
            CellValue::String("  alice_long_name  ".into()),
            CellValue::String("2026-12-05 14:30:00".into()),
            CellValue::Null,
        ],
    };
    let mappings = vec![
        FieldMappingItem {
            source_column: Some("name".into()),
            source_type: None,
            constant_expr: None,
            target_column: "u_name".into(),
            target_type: None,
            transform: Some("trim|upper|truncate:5".into()),
        },
        FieldMappingItem {
            source_column: Some("name".into()),
            source_type: None,
            constant_expr: None,
            target_column: "l_name".into(),
            target_type: None,
            transform: Some("trim|lower|truncate:5".into()),
        },
        FieldMappingItem {
            source_column: Some("dt".into()),
            source_type: None,
            constant_expr: None,
            target_column: "dt_fmt".into(),
            target_type: None,
            transform: Some("date_format:%Y%m%d".into()),
        },
        FieldMappingItem {
            source_column: Some("note".into()),
            source_type: None,
            constant_expr: None,
            target_column: "note_def".into(),
            target_type: None,
            transform: Some("default:N/A".into()),
        },
    ];
    let out = apply_field_mappings(&row, &mappings, "20261205", &BTreeMap::new()).unwrap();
    assert_eq!(out.get("u_name"), Some(&CellValue::String("ALICE".into())));
    assert_eq!(out.get("l_name"), Some(&CellValue::String("alice".into())));
    assert_eq!(out.get("dt_fmt"), Some(&CellValue::String("20261205".into())));
    assert_eq!(out.get("note_def"), Some(&CellValue::String("N/A".into())));

    let target_schema = TableSchema {
        database: "tdb".into(),
        table: "ttbl".into(),
        primary_keys: vec!["id".into()],
        unique_keys: vec![],
        comment: None,
        table_model: None,
        columns: vec![
            rustcdc_schema::ColumnSchema {
                name: "id".into(), raw_column_type: "int".into(), data_type: "int".into(),
                char_max_len: None, numeric_precision: None, numeric_scale: None, datetime_precision: None,
                is_unsigned: false, nullable: false, default_value: None, default_is_expr: false,
                comment: None, is_primary_key: true, is_doris_key: false, pk_ordinal: Some(1), auto_increment: false, is_generated: false, is_virtual_generated: false, is_identity: false, identity_always: false,
            },
            rustcdc_schema::ColumnSchema {
                name: "qty".into(), raw_column_type: "int".into(), data_type: "int".into(),
                char_max_len: None, numeric_precision: None, numeric_scale: None, datetime_precision: None,
                is_unsigned: false, nullable: false, default_value: None, default_is_expr: false,
                comment: None, is_primary_key: false, is_doris_key: false, pk_ordinal: None, auto_increment: false, is_generated: false, is_virtual_generated: false, is_identity: false, identity_always: false,
            },
        ],
    };
    let bad_row = RowRecord {
        columns: vec!["ID".into(), "QTY".into(), "SECRET".into()],
        values: vec![CellValue::Int(1), CellValue::Null, CellValue::String("x".into())],
    };
    let sys_meta = SystemMetadataConfig {
        enabled: true, include_processing_time: true, processing_time_column: "p_ts".into(),
        include_op_type: true, include_event_time: true, include_source_db: true, include_source_table: true,
        include_source_ds_id: false,
    };
    let r_drop = prepare_realtime_target_row(
        &bad_row, "sdb", "stbl", DmlOp::Update, 1_700_000_000_000,
        CaseStrategy::Lower, &["secret".into()], Some(&target_schema), NotNullEnforcer::Drop, &sys_meta, "UTC",
    ).unwrap();
    assert!(r_drop.is_none());
    let r_err = prepare_realtime_target_row(
        &bad_row, "sdb", "stbl", DmlOp::Update, 1_700_000_000_000,
        CaseStrategy::Lower, &["secret".into()], Some(&target_schema), NotNullEnforcer::Error, &sys_meta, "UTC",
    );
    assert!(r_err.is_err());
    let r_utc = prepare_realtime_target_row(
        &bad_row, "sdb", "stbl", DmlOp::Update, 1_700_000_000_000,
        CaseStrategy::Lower, &["secret".into()], Some(&target_schema), NotNullEnforcer::Default, &sys_meta, "UTC",
    ).unwrap().unwrap();
    let r_cst = prepare_realtime_target_row(
        &bad_row, "sdb", "stbl", DmlOp::Update, 1_700_000_000_000,
        CaseStrategy::Lower, &["secret".into()], Some(&target_schema), NotNullEnforcer::Default, &sys_meta, "Asia/Shanghai",
    ).unwrap().unwrap();
    assert_eq!(r_utc.get("qty"), Some(&CellValue::Int(0)));
    assert_eq!(r_utc.get("secret"), None);
    assert_eq!(r_utc.get("__op_type__"), Some(&CellValue::String("U".into())));
    assert_eq!(r_utc.get("__src_db__"), Some(&CellValue::String("sdb".into())));
    assert_eq!(r_utc.get("__src_table__"), Some(&CellValue::String("stbl".into())));
    assert_ne!(r_utc.get("__event_time__"), r_cst.get("__event_time__"));
    if let Some(CellValue::String(ts)) = r_utc.get("p_ts") {
        // Millisecond precision: YYYY-MM-DD HH:MM:SS.SSS (23 chars)
        assert_eq!(ts.len(), 23, "expected millisecond format, got {}", ts);
        assert_eq!(&ts[19..20], ".");
    } else {
        panic!("expected p_ts metadata string");
    }
}

#[tokio::test]
async fn token_bucket_limiter_never_hangs_when_batch_exceeds_rate() {
    let limiter = TokenBucketLimiter::new(5000, RateLimitUnit::RowsPerSec);
    let t0 = Instant::now();
    tokio::time::timeout(Duration::from_secs(3), limiter.acquire(6000, 0))
        .await
        .expect("TokenBucketLimiter hung when batch > rate!");
    assert!(t0.elapsed() >= Duration::from_millis(150));
}

#[test]
fn minimal_update_mapping_skips_absent_columns_but_preserves_explicit_null() {
    let sparse_update = RowRecord {
        columns: vec!["id".into(), "status".into(), "cleared".into()],
        values: vec![CellValue::Int(1), CellValue::Int(2), CellValue::Null],
    };
    let mappings = vec![
        FieldMappingItem {
            source_column: Some("id".into()),
            source_type: None,
            constant_expr: None,
            target_column: "id".into(),
            target_type: None,
            transform: None,
        },
        FieldMappingItem {
            source_column: Some("status".into()),
            source_type: None,
            constant_expr: None,
            target_column: "status".into(),
            target_type: None,
            transform: None,
        },
        FieldMappingItem {
            source_column: Some("note".into()), // absent in MINIMAL update
            source_type: None,
            constant_expr: None,
            target_column: "note".into(),
            target_type: None,
            transform: None,
        },
        FieldMappingItem {
            source_column: Some("cleared".into()), // explicitly set to NULL
            source_type: None,
            constant_expr: None,
            target_column: "cleared".into(),
            target_type: None,
            transform: None,
        },
    ];
    let out = apply_field_mappings_with_options(
        &sparse_update,
        &mappings,
        "20261206",
        &BTreeMap::new(),
        true,
    )
    .unwrap();
    assert_eq!(out.columns, vec!["id", "status", "cleared"]);
    assert_eq!(out.get("note"), None);
    assert_eq!(out.get("cleared"), Some(&CellValue::Null));
}

#[test]
fn row_filter_evaluates_predicates_and_rejects_unsupported_sql() {
    let f = RowFilterExpr::parse("`active` = 1 AND status IN ('open', 'paid') AND deleted_at IS NULL").unwrap();
    let r_ok = RowRecord {
        columns: vec!["active".into(), "status".into(), "deleted_at".into()],
        values: vec![CellValue::Int(1), CellValue::String("paid".into()), CellValue::Null],
    };
    let r_leave = RowRecord {
        columns: vec!["active".into(), "status".into(), "deleted_at".into()],
        values: vec![CellValue::Int(2), CellValue::String("paid".into()), CellValue::Null],
    };
    assert_eq!(f.eval(&r_ok), Some(true));
    assert_eq!(f.eval(&r_leave), Some(false));

    // Unsupported SQL functions / subqueries must fail-fast at parse time
    assert!(RowFilterExpr::parse("LOWER(name) = 'a'").is_err());
    assert!(RowFilterExpr::parse("id IN (SELECT id FROM other)").is_err());
}

#[test]
fn extended_enterprise_transforms_work_accurately() {
    // Official RFC 1321 MD5 test vectors
    assert_eq!(
        apply_single_transform(CellValue::String("".into()), "md5"),
        CellValue::String("d41d8cd98f00b204e9800998ecf8427e".into())
    );
    assert_eq!(
        apply_single_transform(CellValue::String("abc".into()), "md5"),
        CellValue::String("900150983cd24fb0d6963f7d28e17f72".into())
    );
    assert_eq!(
        apply_single_transform(CellValue::String("abc".into()), "sha256"),
        CellValue::String(
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad".into()
        )
    );
    assert_eq!(
        apply_single_transform(CellValue::String("13812345678".into()), "mask_phone"),
        CellValue::String("138****5678".into())
    );
    assert_eq!(
        apply_single_transform(CellValue::String("320102199001011234".into()), "mask_idcard"),
        CellValue::String("320102********1234".into())
    );
    assert_eq!(
        apply_single_transform(CellValue::String("abcdef".into()), "substring:1:3"),
        CellValue::String("bcd".into())
    );
    assert_eq!(
        apply_single_transform(CellValue::String("a-1-2".into()), "regex_replace:-=>_"),
        CellValue::String("a_1_2".into())
    );
    assert_eq!(
        apply_single_transform(
            CellValue::String(r#"{"user":{"age":30,"tags":["vip"]}}"#.into()),
            "json_extract:$.user.age"
        ),
        CellValue::Int(30)
    );
    assert_eq!(
        apply_single_transform(
            CellValue::String(r#"{"user":{"age":30,"tags":["vip"]}}"#.into()),
            "json_extract:user.tags.0"
        ),
        CellValue::String("vip".into())
    );
    assert_eq!(
        apply_single_transform(CellValue::Null, "coalesce:fallback"),
        CellValue::String("fallback".into())
    );
    assert_eq!(
        apply_single_transform(CellValue::String("42".into()), "cast_int"),
        CellValue::Int(42)
    );
}

#[test]
fn sql_three_valued_logic_case_insensitive_filter_scheduled_for_and_src_ds_id_work() {
    // P1: SQL 3VL — NOT(active = 1) evaluates to UNKNOWN (false in WHERE) when active IS NULL
    let f_not = RowFilterExpr::parse("NOT (active = 1)").unwrap();
    let row_null = RowRecord {
        columns: vec!["active".into()],
        values: vec![CellValue::Null],
    };
    let row_zero = RowRecord {
        columns: vec!["active".into()],
        values: vec![CellValue::Int(0)],
    };
    assert_eq!(f_not.eval(&row_null), Some(false));
    assert_eq!(f_not.eval(&row_zero), Some(true));

    // P0-8: Case-insensitive comparison aligns with MySQL default _ci collation
    let f_ci = RowFilterExpr::parse("status = 'PAID'").unwrap();
    let row_lower = RowRecord {
        columns: vec!["status".into()],
        values: vec![CellValue::String("paid".into())],
    };
    assert_eq!(f_ci.eval(&row_lower), Some(true));

    // P1: Hourly/minutely schedule macros anchored to exact `scheduled_for`
    let rendered = render_schedule_macros_at(
        "dt='${yyyy-MM-dd}' hr='${HH}' prev_hr='${yyyyMMddHH-1h}' ts='${yyyy-MM-dd HH:mm:ss}'",
        "20261206",
        Some("2026-12-06T00:15:30"),
        &BTreeMap::new(),
    );
    assert_eq!(
        rendered,
        "dt='2026-12-06' hr='00' prev_hr='2026120523' ts='2026-12-06 00:15:30'"
    );

    // Multi-source sharding `__src_ds_id__` injection
    let sys_meta = SystemMetadataConfig {
        enabled: true,
        include_processing_time: false,
        processing_time_column: "p_ts".into(),
        include_op_type: false,
        include_event_time: false,
        include_source_db: true,
        include_source_table: true,
        include_source_ds_id: true,
    };
    let out = prepare_realtime_target_row_with_ds(
        &row_zero,
        Some(99),
        "db0",
        "orders",
        DmlOp::Insert,
        1_700_000_000_000,
        CaseStrategy::Lower,
        &[],
        None,
        NotNullEnforcer::Default,
        &sys_meta,
        "UTC",
    )
    .unwrap()
    .unwrap();
    assert_eq!(out.get("__src_ds_id__"), Some(&CellValue::Int(99)));
}

#[test]
fn where_filter_handles_backslash_utf8_and_i128_snowflake_precision_and_meta_dedup() {
    // Backslash followed by multi-byte Chinese UTF-8 character MUST NOT panic
    let f_cn = RowFilterExpr::parse("note = '前\\中文'").unwrap();
    let row_cn = RowRecord {
        columns: vec!["note".into()],
        values: vec![CellValue::String("前中文".into())],
    };
    assert_eq!(f_cn.eval(&row_cn), Some(true));

    // 19-digit snowflake IDs beyond f64 53-bit mantissa must compare with exact i128 precision
    let f_big = RowFilterExpr::parse("id = 9007199254740993").unwrap();
    let row_eq = RowRecord {
        columns: vec!["id".into()],
        values: vec![CellValue::String("9007199254740993".into())],
    };
    let row_off_by_one = RowRecord {
        columns: vec!["id".into()],
        values: vec![CellValue::String("9007199254740992".into())],
    };
    assert_eq!(f_big.eval(&row_eq), Some(true));
    assert_eq!(f_big.eval(&row_off_by_one), Some(false));

    // Escaped pipe `\|` inside regex_replace stays intact
    let row_re = RowRecord {
        columns: vec!["tag".into()],
        values: vec![CellValue::String("foo_bar".into())],
    };
    let mappings = vec![FieldMappingItem {
        source_column: Some("tag".into()),
        source_type: None,
        constant_expr: None,
        target_column: "tag".into(),
        target_type: None,
        transform: Some(r"regex_replace:foo\|bar=>X|upper".into()),
    }];
    let mapped = apply_field_mappings(&row_re, &mappings, "20261206", &BTreeMap::new()).unwrap();
    assert_eq!(mapped.get("tag"), Some(&CellValue::String("X_X".into())));

    // System metadata columns deduplicate instead of appending duplicate column names
    let row_dup = RowRecord {
        columns: vec!["id".into(), "__op_type__".into()],
        values: vec![CellValue::Int(1), CellValue::String("OLD".into())],
    };
    let sys_meta = SystemMetadataConfig {
        enabled: true,
        include_processing_time: false,
        processing_time_column: "p_ts".into(),
        include_op_type: true,
        include_event_time: false,
        include_source_db: false,
        include_source_table: false,
        include_source_ds_id: false,
    };
    let dedup = prepare_realtime_target_row_with_ds(
        &row_dup,
        None,
        "db0",
        "t0",
        DmlOp::Insert,
        1_700_000_000_000,
        CaseStrategy::Lower,
        &[],
        None,
        NotNullEnforcer::Default,
        &sys_meta,
        "UTC",
    )
    .unwrap()
    .unwrap();
    assert_eq!(
        dedup
            .columns
            .iter()
            .filter(|c| c.eq_ignore_ascii_case("__op_type__"))
            .count(),
        1
    );
    assert_eq!(dedup.get("__op_type__"), Some(&CellValue::String("I".into())));

    // PostgreSQL zero values
    assert_eq!(default_zero_value_for_type("int8"), CellValue::Int(0));
    assert_eq!(default_zero_value_for_type("jsonb"), CellValue::Json(serde_json::json!({})));
    assert_eq!(default_zero_value_for_type("bytea"), CellValue::Bytes(vec![]));
    assert_eq!(
        default_zero_value_for_type("uuid"),
        CellValue::String("00000000-0000-0000-0000-000000000000".into())
    );
}

#[test]
fn schedule_macros_honor_explicit_biz_date_over_today_scheduled_for() {
    let rendered = render_schedule_macros_at(
        "DELETE FROM t WHERE dt='${yyyy-MM-dd}' AND p='${yyyyMMdd-1d}' AND h='${HH}'",
        "20261101",
        Some("2026-12-06T19:30:00"),
        &BTreeMap::new(),
    );
    assert_eq!(
        rendered,
        "DELETE FROM t WHERE dt='2026-11-01' AND p='20261031' AND h='19'"
    );
}

#[test]
fn delete_row_with_null_non_pk_not_null_column_is_not_dropped() {
    let mut pk = rustcdc_schema::ColumnSchema::from_raw_type("id", "bigint");
    pk.nullable = false;
    pk.is_primary_key = true;
    let mut name = rustcdc_schema::ColumnSchema::from_raw_type("name", "varchar(64)");
    name.nullable = false;
    let tgt_schema = TableSchema {
        database: "ods".into(),
        table: "users".into(),
        columns: vec![pk, name],
        primary_keys: vec!["id".into()],
        unique_keys: vec![],
        comment: None,
        table_model: None,
    };
    let sparse_del = RowRecord {
        columns: vec!["id".into(), "name".into()],
        values: vec![CellValue::Int(42), CellValue::Null],
    };
    let out = prepare_realtime_target_row_with_ds(
        &sparse_del,
        None,
        "src",
        "users",
        DmlOp::Delete,
        1_700_000_000_000,
        CaseStrategy::KeepSource,
        &[],
        Some(&tgt_schema),
        NotNullEnforcer::Drop,
        &SystemMetadataConfig::default(),
        "Asia/Shanghai",
    )
    .unwrap();
    assert!(
        out.is_some(),
        "DELETE with null non-PK NOT NULL col MUST NOT be dropped by NotNullEnforcer::Drop"
    );
}

#[test]
fn row_filter_numeric_vs_string_literal_and_high_precision_decimal() {
    // Numeric column vs numeric string literal aligns with MySQL SQL: 10 > '9' is true
    let f_num_str = RowFilterExpr::parse("qty > '9'").unwrap();
    let row_10 = RowRecord {
        columns: vec!["qty".into()],
        values: vec![CellValue::Int(10)],
    };
    let row_2 = RowRecord {
        columns: vec!["qty".into()],
        values: vec![CellValue::Int(2)],
    };
    assert_eq!(f_num_str.eval(&row_10), Some(true));
    assert_eq!(f_num_str.eval(&row_2), Some(false));

    // High-precision Decimal (beyond f64 53-bit mantissa) must compare with exact decimal precision
    let f_dec_gt = RowFilterExpr::parse("amt > 12345678901234567890.0001").unwrap();
    let f_dec_eq = RowFilterExpr::parse("amt = 12345678901234567890.00010").unwrap();
    let row_hi = RowRecord {
        columns: vec!["amt".into()],
        values: vec![CellValue::Decimal("12345678901234567890.0002".into())],
    };
    let row_eq = RowRecord {
        columns: vec!["amt".into()],
        values: vec![CellValue::Decimal("12345678901234567890.0001".into())],
    };
    let row_lo = RowRecord {
        columns: vec!["amt".into()],
        values: vec![CellValue::Decimal("12345678901234567890.0000".into())],
    };
    assert_eq!(f_dec_gt.eval(&row_hi), Some(true));
    assert_eq!(f_dec_gt.eval(&row_eq), Some(false));
    assert_eq!(f_dec_gt.eval(&row_lo), Some(false));
    assert_eq!(f_dec_eq.eval(&row_eq), Some(true));
    assert_eq!(f_dec_eq.eval(&row_hi), Some(false));

    // Decimal compared against string literal also compares numerically & handles negative values
    let f_neg = RowFilterExpr::parse("amt < '-9.50'").unwrap();
    let row_neg_10 = RowRecord {
        columns: vec!["amt".into()],
        values: vec![CellValue::Decimal("-10.00".into())],
    };
    let row_neg_2 = RowRecord {
        columns: vec!["amt".into()],
        values: vec![CellValue::Decimal("-2.00".into())],
    };
    assert_eq!(f_neg.eval(&row_neg_10), Some(true));
    assert_eq!(f_neg.eval(&row_neg_2), Some(false));

    // -0.00 == 0
    let f_zero = RowFilterExpr::parse("amt = 0").unwrap();
    let row_neg_zero = RowRecord {
        columns: vec!["amt".into()],
        values: vec![CellValue::Decimal("-0.00".into())],
    };
    assert_eq!(f_zero.eval(&row_neg_zero), Some(true));
}

#[test]
fn estimate_row_bytes_and_filter_referenced_columns_behave_deterministically() {
    let row = RowRecord {
        columns: vec!["id".into(), "payload".into(), "raw".into(), "empty".into()],
        values: vec![
            CellValue::Int(1),
            CellValue::String("hello".into()),
            CellValue::Bytes(vec![1, 2, 3, 4]),
            CellValue::Null,
        ],
    };
    assert!(estimate_row_bytes(&row) > 10);

    let expr = RowFilterExpr::parse("status = 'ok' AND (STATUS <> 'err' OR score >= 10)").unwrap();
    let cols = expr.referenced_columns();
    assert_eq!(cols.len(), 2);
    assert!(cols.iter().any(|c| c.eq_ignore_ascii_case("status")));
    assert!(cols.iter().any(|c| c.eq_ignore_ascii_case("score")));
}

#[test]
fn apply_field_mappings_supports_nested_es_mongo_paths_and_transforms() {
    let row = RowRecord {
        columns: vec!["_id".into(), "user".into(), "items".into()],
        values: vec![
            CellValue::String("65f0a1".into()),
            CellValue::Json(serde_json::json!({
                "name": "  alice ",
                "phone": "13812345678",
                "address": { "city": "Beijing" }
            })),
            CellValue::Json(serde_json::json!([
                { "sku": "sku-99", "qty": 3 }
            ])),
        ],
    };
    let mappings = vec![
        FieldMappingItem {
            source_column: Some("_id".into()),
            source_type: None,
            constant_expr: None,
            target_column: "doc_id".into(),
            target_type: None,
            transform: None,
        },
        FieldMappingItem {
            source_column: Some("user.name".into()),
            source_type: None,
            constant_expr: None,
            target_column: "user_name".into(),
            target_type: None,
            transform: Some("trim|upper".into()),
        },
        FieldMappingItem {
            source_column: Some("$.user.phone".into()),
            source_type: None,
            constant_expr: None,
            target_column: "user_phone_masked".into(),
            target_type: None,
            transform: Some("mask_phone".into()),
        },
        FieldMappingItem {
            source_column: Some("user.address.city".into()),
            source_type: None,
            constant_expr: None,
            target_column: "city".into(),
            target_type: None,
            transform: None,
        },
        FieldMappingItem {
            source_column: Some("items[0].sku".into()),
            source_type: None,
            constant_expr: None,
            target_column: "first_sku".into(),
            target_type: None,
            transform: Some("upper".into()),
        },
    ];
    let mapped = apply_field_mappings(&row, &mappings, "20261208", &BTreeMap::new()).unwrap();
    assert_eq!(mapped.get("doc_id"), Some(&CellValue::String("65f0a1".into())));
    assert_eq!(mapped.get("user_name"), Some(&CellValue::String("ALICE".into())));
    assert_eq!(
        mapped.get("user_phone_masked"),
        Some(&CellValue::String("138****5678".into()))
    );
    assert_eq!(mapped.get("city"), Some(&CellValue::String("Beijing".into())));
    assert_eq!(mapped.get("first_sku"), Some(&CellValue::String("SKU-99".into())));
}

#[test]
fn apply_field_mappings_supports_uuid_clear_prepend_append_epoch_bytes_and_template() {
    let row = RowRecord {
        columns: vec![
            "first".into(),
            "last".into(),
            "raw_bin".into(),
            "created_at".into(),
            "epoch_ms".into(),
            "secret".into(),
        ],
        values: vec![
            CellValue::String("Ada".into()),
            CellValue::String("Lovelace".into()),
            CellValue::Bytes(b"hello".to_vec()),
            CellValue::String("2026-12-09 08:00:00".into()),
            CellValue::Int(1_700_000_000_000),
            CellValue::String("dropme".into()),
        ],
    };
    let mk = |src: Option<&str>, cst: Option<&str>, tgt: &str, tf: Option<&str>| FieldMappingItem {
        source_column: src.map(String::from),
        source_type: None,
        constant_expr: cst.map(String::from),
        target_column: tgt.into(),
        target_type: None,
        transform: tf.map(String::from),
    };
    let mappings = vec![
        mk(None, Some("UUID()"), "row_uuid", None),
        mk(Some("secret"), None, "cleared", Some("clear")),
        mk(Some("first"), None, "prefixed", Some("prepend:Dr. |append:!")),
        mk(Some("raw_bin"), None, "bin_utf8", Some("bytes_to_string:utf8")),
        mk(Some("raw_bin"), None, "bin_hex", Some("bytes_to_string:hex")),
        mk(Some("raw_bin"), None, "bin_b64", Some("bytes_to_string:base64")),
        mk(Some("created_at"), None, "ts_epoch", Some("timestamp_to_epoch:sec")),
        mk(Some("epoch_ms"), None, "epoch_str", Some("epoch_to_timestamp:ms")),
        mk(
            None,
            Some("template:${first}_${last}"),
            "full_name",
            Some("upper"),
        ),
    ];
    let mapped = apply_field_mappings(&row, &mappings, "20261209", &BTreeMap::new()).unwrap();
    assert_eq!(
        mapped.get("row_uuid").and_then(|v| v.to_display_string()).unwrap().len(),
        36
    );
    assert_eq!(mapped.get("cleared"), Some(&CellValue::Null));
    assert_eq!(
        mapped.get("prefixed"),
        Some(&CellValue::String("Dr. Ada!".into()))
    );
    assert_eq!(
        mapped.get("bin_utf8"),
        Some(&CellValue::String("hello".into()))
    );
    assert_eq!(
        mapped.get("bin_hex"),
        Some(&CellValue::String("68656c6c6f".into()))
    );
    assert_eq!(
        mapped.get("bin_b64"),
        Some(&CellValue::String("aGVsbG8=".into()))
    );
    assert!(matches!(mapped.get("ts_epoch"), Some(CellValue::Int(v)) if *v > 1_700_000_000));
    assert_eq!(
        mapped.get("epoch_str"),
        Some(&CellValue::String("2023-11-15 06:13:20".into()))
    );
    assert_eq!(
        mapped.get("full_name"),
        Some(&CellValue::String("ADA_LOVELACE".into()))
    );
}

#[test]
fn datax_pad_replace_range_overflow_empty_as_null_and_mandatory_encoding_work() {
    // pad_left / pad_right / dx_pad (padding + truncation + UTF-8)
    assert_eq!(
        apply_single_transform(CellValue::String("42".into()), "pad_left:5:0"),
        CellValue::String("00042".into())
    );
    assert_eq!(
        apply_single_transform(CellValue::String("abc".into()), "pad_right:6:*"),
        CellValue::String("abc***".into())
    );
    assert_eq!(
        apply_single_transform(CellValue::String("abcdef".into()), "pad_left:4:0"),
        CellValue::String("abcd".into())
    );
    assert_eq!(
        apply_single_transform(CellValue::String("9".into()), "dx_pad:l:4:0"),
        CellValue::String("0009".into())
    );
    assert_eq!(
        apply_single_transform(CellValue::String("ab".into()), "pad_right:4: "),
        CellValue::String("ab  ".into())
    );

    // replace_range / dx_replace (positional masking + overflow-safe length)
    assert_eq!(
        apply_single_transform(CellValue::String("13812345678".into()), "replace_range:3:4:****"),
        CellValue::String("138****5678".into())
    );
    assert_eq!(
        apply_single_transform(CellValue::String("你好世界".into()), "dx_replace:1:2:**"),
        CellValue::String("你**界".into())
    );
    assert_eq!(
        apply_single_transform(
            CellValue::String("abcdef".into()),
            &format!("replace_range:2:{}:X", usize::MAX)
        ),
        CellValue::String("abX".into())
    );

    // Strict numeric overflow protection on cast_int / cast_float
    let overflow_row = RowRecord {
        columns: vec!["big".into(), "huge_f".into()],
        values: vec![
            CellValue::String("999999999999999999999999999".into()),
            CellValue::String("1e500".into()),
        ],
    };
    let int_map = vec![FieldMappingItem {
        source_column: Some("big".into()),
        source_type: None,
        constant_expr: None,
        target_column: "big".into(),
        target_type: None,
        transform: Some("cast_int".into()),
    }];
    let err_int = apply_field_mappings(&overflow_row, &int_map, "20261209", &BTreeMap::new())
        .unwrap_err()
        .to_string();
    assert!(err_int.contains("NUMERIC_OVERFLOW"), "err={}", err_int);

    let float_map = vec![FieldMappingItem {
        source_column: Some("huge_f".into()),
        source_type: None,
        constant_expr: None,
        target_column: "huge_f".into(),
        target_type: None,
        transform: Some("cast_float".into()),
    }];
    let err_flt = apply_field_mappings(&overflow_row, &float_map, "20261209", &BTreeMap::new())
        .unwrap_err()
        .to_string();
    assert!(err_flt.contains("NUMERIC_OVERFLOW"), "err={}", err_flt);

    // empty_as_null & mandatory_encoding
    let gbk_bytes = rustcdc_connector_api::split_util::encode_str_with_encoding("上海", "GBK").unwrap();
    let latin1_garbled: String = gbk_bytes.iter().map(|&b| b as char).collect();
    let mut row = RowRecord {
        columns: vec!["city".into(), "note".into()],
        values: vec![CellValue::String(latin1_garbled), CellValue::String(String::new())],
    };
    apply_mandatory_encoding(&mut row, Some("GBK")).unwrap();
    apply_empty_as_null(&mut row, true);
    assert_eq!(row.get("city"), Some(&CellValue::String("上海".into())));
    assert_eq!(row.get("note"), Some(&CellValue::Null));

    // eval_offline_row_filter supports both mapped and unmapped source columns
    let raw = RowRecord {
        columns: vec!["id".into(), "is_deleted".into(), "status".into()],
        values: vec![CellValue::Int(1), CellValue::Int(0), CellValue::String("paid".into())],
    };
    let mapped = RowRecord {
        columns: vec!["id".into(), "status".into()],
        values: vec![CellValue::Int(1), CellValue::String("PAID".into())],
    };
    let rf_unmapped = RowFilterExpr::parse("is_deleted = 0 AND status = 'PAID'").unwrap();
    assert!(eval_offline_row_filter(&rf_unmapped, &raw, &mapped));
    let rf_reject = RowFilterExpr::parse("is_deleted = 1").unwrap();
    assert!(!eval_offline_row_filter(&rf_reject, &raw, &mapped));
}

#[test]
fn eng_16_blank_processing_time_column_falls_back_to_default() {
    let row = RowRecord {
        columns: vec!["id".into()],
        values: vec![CellValue::Int(1)],
    };
    let sys_meta = SystemMetadataConfig {
        enabled: true,
        include_processing_time: true,
        processing_time_column: "   ".into(),
        ..Default::default()
    };
    let out = prepare_realtime_target_row_with_ds(
        &row,
        None,
        "app",
        "orders",
        DmlOp::Insert,
        1_700_000_000_000,
        CaseStrategy::KeepSource,
        &[],
        None,
        NotNullEnforcer::Default,
        &sys_meta,
        "Asia/Shanghai",
    )
    .unwrap()
    .unwrap();
    assert!(
        out.columns
            .iter()
            .any(|c| c == "processing_time_wedata_di"),
        "blank processing_time_column must fall back to processing_time_wedata_di, got {:?}",
        out.columns
    );
}

#[test]
fn eng_18_row_filter_rejects_nonfinite_and_nonnumeric_vs_num_and_compares_iso_chronologically() {
    let num_row = RowRecord {
        columns: vec!["amount".into()],
        values: vec![CellValue::Int(10)],
    };
    // "inf", "infinity", "nan", and non-numeric strings must NOT satisfy numeric comparisons
    for expr in [
        "amount < 'inf'",
        "amount < 'infinity'",
        "amount != 'nan'",
        "amount < 'abc'",
        "amount > '2a'",
    ] {
        let rf = RowFilterExpr::parse(expr).unwrap();
        assert_eq!(
            rf.eval(&num_row),
            Some(false),
            "expr `{}` must evaluate false against numeric cell 10",
            expr
        );
    }
    assert_eq!(
        RowFilterExpr::parse("amount > '9'").unwrap().eval(&num_row),
        Some(true)
    );

    // Chronological ISO temporal comparison across formats and timezone offsets
    let ts_row = RowRecord {
        columns: vec!["created_at".into()],
        values: vec![CellValue::String("2026-12-09 10:00:00.000".into())],
    };
    assert_eq!(
        RowFilterExpr::parse("created_at = '2026-12-09T10:00:00'")
            .unwrap()
            .eval(&ts_row),
        Some(true)
    );
    assert_eq!(
        RowFilterExpr::parse("created_at > '2026-12-09'")
            .unwrap()
            .eval(&ts_row),
        Some(true)
    );
    let tz_row = RowRecord {
        columns: vec!["created_at".into()],
        values: vec![CellValue::String("2026-12-09T10:00:00+08:00".into())],
    };
    assert_eq!(
        RowFilterExpr::parse("created_at = '2026-12-09T02:00:00Z'")
            .unwrap()
            .eval(&tz_row),
        Some(true)
    );
}

#[test]
fn json_path_field_mappings_nested_extract_transforms_partial_update_and_errors() {
    use serde_json::json;

    let row = RowRecord {
        columns: vec![
            "event_id".into(),
            "order".into(),
            "ext_json".into(),
            "a.b".into(),
        ],
        values: vec![
            CellValue::String("evt_1".into()),
            CellValue::Json(json!({
                "id": 9001,
                "amount": "199.50",
                "buyer": { "name": "  alice  ", "city": null },
                "items": [
                    { "sku": "SKU-A", "qty": 2 },
                    { "sku": "SKU-B", "qty": 5 }
                ]
            })),
            CellValue::String(r#"{"channel":"wechat","nested":{"level":3}}"#.into()),
            CellValue::Json(json!({"code": "CN"})),
        ],
    };

    let mappings = vec![
        FieldMappingItem {
            source_column: Some("event_id".into()),
            source_type: None,
            constant_expr: None,
            target_column: "event_id".into(),
            target_type: None,
            transform: None,
        },
        FieldMappingItem {
            source_column: Some("$.order.id".into()),
            source_type: Some("bigint".into()),
            constant_expr: None,
            target_column: "order_id".into(),
            target_type: Some("BIGINT".into()),
            transform: None,
        },
        FieldMappingItem {
            source_column: Some("$.order.buyer.name".into()),
            source_type: None,
            constant_expr: None,
            target_column: "buyer_name".into(),
            target_type: None,
            transform: Some("trim|upper".into()),
        },
        FieldMappingItem {
            source_column: Some("$.order.amount".into()),
            source_type: None,
            constant_expr: None,
            target_column: "amount".into(),
            target_type: None,
            transform: Some("cast_float".into()),
        },
        FieldMappingItem {
            source_column: Some("$.order.items[0].sku".into()),
            source_type: None,
            constant_expr: None,
            target_column: "first_sku".into(),
            target_type: None,
            transform: None,
        },
        FieldMappingItem {
            source_column: Some("$.order.items[*].sku".into()),
            source_type: None,
            constant_expr: None,
            target_column: "all_skus".into(),
            target_type: None,
            transform: None,
        },
        FieldMappingItem {
            source_column: Some("$.ext_json.nested.level".into()),
            source_type: None,
            constant_expr: None,
            target_column: "channel_level".into(),
            target_type: None,
            transform: None,
        },
        FieldMappingItem {
            source_column: Some("$['a.b'].code".into()),
            source_type: None,
            constant_expr: None,
            target_column: "region_code".into(),
            target_type: None,
            transform: None,
        },
        FieldMappingItem {
            source_column: Some("$.order.buyer.missing".into()),
            source_type: None,
            constant_expr: None,
            target_column: "fallback_col".into(),
            target_type: None,
            transform: Some("default:unknown".into()),
        },
        FieldMappingItem {
            source_column: Some("$".into()),
            source_type: Some("json".into()),
            constant_expr: None,
            target_column: "raw_payload".into(),
            target_type: Some("JSON".into()),
            transform: None,
        },
    ];

    validate_field_mapping_paths(&mappings).unwrap();
    let out = apply_field_mappings(&row, &mappings, "20261212", &BTreeMap::new()).unwrap();
    assert_eq!(out.get("event_id"), Some(&CellValue::String("evt_1".into())));
    assert_eq!(out.get("order_id"), Some(&CellValue::Int(9001)));
    assert_eq!(
        out.get("buyer_name"),
        Some(&CellValue::String("ALICE".into()))
    );
    assert_eq!(out.get("amount"), Some(&CellValue::Float(199.5)));
    assert_eq!(
        out.get("first_sku"),
        Some(&CellValue::String("SKU-A".into()))
    );
    assert_eq!(
        out.get("all_skus"),
        Some(&CellValue::Json(json!(["SKU-A", "SKU-B"])))
    );
    assert_eq!(out.get("channel_level"), Some(&CellValue::Int(3)));
    assert_eq!(
        out.get("region_code"),
        Some(&CellValue::String("CN".into()))
    );
    assert_eq!(
        out.get("fallback_col"),
        Some(&CellValue::String("unknown".into()))
    );
    assert!(matches!(
        out.get("raw_payload"),
        Some(CellValue::Json(serde_json::Value::Object(_)))
    ));

    // Partial update: absent top-level column (`$.untouched.note`) is omitted when skip_absent_source_cols=true,
    // while present parent with missing child (`$.order.buyer.city`) emits explicit Null.
    let partial_mappings = vec![
        FieldMappingItem {
            source_column: Some("$.order.id".into()),
            source_type: None,
            constant_expr: None,
            target_column: "order_id".into(),
            target_type: None,
            transform: None,
        },
        FieldMappingItem {
            source_column: Some("$.order.buyer.city".into()),
            source_type: None,
            constant_expr: None,
            target_column: "buyer_city".into(),
            target_type: None,
            transform: None,
        },
        FieldMappingItem {
            source_column: Some("$.untouched.note".into()),
            source_type: None,
            constant_expr: None,
            target_column: "untouched_note".into(),
            target_type: None,
            transform: None,
        },
    ];
    let partial_out = apply_field_mappings_with_options(
        &row,
        &partial_mappings,
        "20261212",
        &BTreeMap::new(),
        true,
    )
    .unwrap();
    assert_eq!(partial_out.columns, vec!["order_id", "buyer_city"]);
    assert_eq!(partial_out.get("buyer_city"), Some(&CellValue::Null));
    assert_eq!(partial_out.get("untouched_note"), None);

    // Malformed JSONPath must return Err both in validator and during row mapping
    let bad_mappings = vec![FieldMappingItem {
        source_column: Some("$.order[bad]".into()),
        source_type: None,
        constant_expr: None,
        target_column: "bad_col".into(),
        target_type: None,
        transform: None,
    }];
    let val_err = validate_field_mapping_paths(&bad_mappings).unwrap_err();
    assert!(val_err.to_string().contains("FATAL_POLICY_ERROR"));
    assert!(apply_field_mappings(&row, &bad_mappings, "20261212", &BTreeMap::new()).is_err());
}
