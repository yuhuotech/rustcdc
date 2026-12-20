use crate::catalog::{PG_COLS_INTROSPECT_SQL, PG_PK_INTROSPECT_SQL, PG_UK_INTROSPECT_SQL};
use crate::cdc::{
    build_pg_anchor_sql, build_pg_stream_query, parse_pg_initial_offsets, resolve_pg_stream_meta,
    should_advance_pg_watermark, PgLookbackDedup, PgStreamCursor,
};
use crate::decode::{decode_pg_raw_by_type, uses_pg_raw_bytes_decode};
use crate::sink::{
    build_pg_create_staging_sql, build_pg_reown_sequence_sql, build_pg_staging_resource,
    filter_pg_writable_column_indices, normalize_pg_pk_value, normalized_pg_pk_tuple,
    should_reintrospect_pg_target_schema, PG_OWNED_SEQUENCES_SQL,
};
use crate::source::{build_pg_min_max_sql, PgSplitSpec};
use crate::types::{
    compare_pg_typed_value, format_pg_raw_column_type, parse_pg_qualified_udt,
    parse_pg_timestamp_comparable, PgTimestampOrder,
};
use crate::*;
use serde_json::Value as JsonValue;
use std::borrow::Cow;
use std::cmp::Ordering;
use std::collections::BTreeMap;
use tokio_postgres::types::{Kind, Type};
use rustcdc_protocol::{
    CellValue, DataSourceSpec, EffectiveAdvancedParams, EngineType, ResourceId, RowRecord,
    WriteMode,
};
use rustcdc_schema::{ColumnSchema, TableSchema};

#[test]
fn builds_postgres_upsert_and_append_sql_accurately() {
    let cols = vec!["id".into(), "name".into(), "amount".into()];
    let pks = vec!["id".into()];
    let upsert = build_pg_upsert_sql("public", "orders", &cols, &pks, 2, WriteMode::Upsert);
    assert_eq!(
        upsert,
        r#"INSERT INTO "public"."orders" ("id", "name", "amount") VALUES ($1, $2, $3), ($4, $5, $6) ON CONFLICT ("id") DO UPDATE SET "name" = EXCLUDED."name", "amount" = EXCLUDED."amount""#
    );

    let append = build_pg_upsert_sql("public", "orders", &cols, &pks, 1, WriteMode::Append);
    assert_eq!(
        append,
        r#"INSERT INTO "public"."orders" ("id", "name", "amount") VALUES ($1, $2, $3)"#
    );
}

#[test]
fn decodes_pg_numeric_and_uuid_binary_losslessly_and_casts_typed_upsert_params() {
    // 123456789012345678.90 in PostgreSQL base-10000 binary format:
    // digits: [12, 3456, 7890, 1234, 5678, 9000], weight = 4, sign = 0x0000, dscale = 2
    let mut raw_pos = Vec::new();
    for w in [6u16, 4u16, 0x0000u16, 2u16, 12, 3456, 7890, 1234, 5678, 9000] {
        raw_pos.extend_from_slice(&w.to_be_bytes());
    }
    assert_eq!(
        decode_pg_numeric_binary(&raw_pos).unwrap(),
        "123456789012345678.90"
    );

    // -0.0005: weight = -1, digits = [5], sign = 0x4000, dscale = 4
    let mut raw_neg = Vec::new();
    raw_neg.extend_from_slice(&1u16.to_be_bytes());
    raw_neg.extend_from_slice(&(-1i16).to_be_bytes());
    raw_neg.extend_from_slice(&0x4000u16.to_be_bytes());
    raw_neg.extend_from_slice(&4u16.to_be_bytes());
    raw_neg.extend_from_slice(&5u16.to_be_bytes());
    assert_eq!(decode_pg_numeric_binary(&raw_neg).unwrap(), "-0.0005");

    // NaN: ndigits = 0, weight = 0, sign = 0xC000, dscale = 0
    let mut raw_nan = Vec::new();
    for w in [0u16, 0u16, 0xC000u16, 0u16] {
        raw_nan.extend_from_slice(&w.to_be_bytes());
    }
    assert_eq!(decode_pg_numeric_binary(&raw_nan).unwrap(), "NaN");

    let uuid_bytes: [u8; 16] = [
        0x55, 0x0e, 0x84, 0x00, 0xe2, 0x9b, 0x41, 0xd4, 0xa7, 0x16, 0x44, 0x66, 0x55, 0x44,
        0x00, 0x00,
    ];
    assert_eq!(
        decode_pg_uuid_binary(&uuid_bytes).unwrap(),
        "550e8400-e29b-41d4-a716-446655440000"
    );

    let schema = TableSchema {
        database: "public".into(),
        table: "orders".into(),
        columns: vec![
            ColumnSchema::from_raw_type("id", "integer"),
            ColumnSchema::from_raw_type("amount", "numeric(18,2)"),
            ColumnSchema::from_raw_type("req_id", "uuid"),
            ColumnSchema::from_raw_type("payload", "bytea"),
            ColumnSchema::from_raw_type("note", "text"),
        ],
        primary_keys: vec!["id".into()],
        unique_keys: vec![],
        comment: None,
        table_model: Some("POSTGRES".into()),
    };
    let cols: Vec<String> = schema.columns.iter().map(|c| c.name.clone()).collect();
    let sql = build_pg_upsert_sql_with_schema(
        "public",
        "orders",
        &cols,
        &schema.primary_keys,
        1,
        WriteMode::Upsert,
        Some(&schema),
    );
    assert!(sql.contains("($1::text::int4, $2::text::numeric, $3::text::uuid, decode($4::text, 'hex'), $5)"));
}

#[test]
fn pg_cast_handles_interval_arrays_special_types_and_select_text_projection() {
    let mut interval_col = ColumnSchema::from_raw_type("dur", "interval");
    interval_col.data_type = "interval".into();
    assert_eq!(pg_safe_cast_type(&interval_col).as_deref(), Some("interval"));
    assert!(pg_needs_text_projection(&interval_col));

    let mut int_arr = ColumnSchema::from_raw_type("tags", "ARRAY");
    int_arr.data_type = "_int4".into();
    assert_eq!(pg_safe_cast_type(&int_arr).as_deref(), Some("int4[]"));
    assert!(pg_needs_text_projection(&int_arr));

    let mut money_col = ColumnSchema::from_raw_type("price", "money");
    money_col.data_type = "money".into();
    assert_eq!(pg_safe_cast_type(&money_col).as_deref(), Some("money"));
    assert!(pg_needs_text_projection(&money_col));

    let mut xml_col = ColumnSchema::from_raw_type("doc", "xml");
    xml_col.data_type = "xml".into();
    assert_eq!(pg_safe_cast_type(&xml_col).as_deref(), Some("xml"));
    assert!(pg_needs_text_projection(&xml_col));

    let mut bit_col = ColumnSchema::from_raw_type("flags", "bit");
    bit_col.data_type = "bit".into();
    bit_col.char_max_len = Some(8);
    assert_eq!(pg_safe_cast_type(&bit_col).as_deref(), Some("bit(8)"));
    assert!(pg_needs_text_projection(&bit_col));

    let mut inet_col = ColumnSchema::from_raw_type("ip", "inet");
    inet_col.data_type = "inet".into();
    assert_eq!(pg_safe_cast_type(&inet_col).as_deref(), Some("inet"));
    assert!(pg_needs_text_projection(&inet_col));

    let id_col = ColumnSchema::from_raw_type("id", "int4");
    assert!(!pg_needs_text_projection(&id_col));

    let ts = TableSchema {
        database: "public".into(),
        table: "events".into(),
        columns: vec![id_col, interval_col, int_arr, money_col],
        primary_keys: vec!["id".into()],
        unique_keys: vec![],
        comment: None,
        table_model: Some("POSTGRES".into()),
    };
    let proj = build_pg_select_list(&[], Some(&ts));
    assert_eq!(
        proj,
        r#""id", "dur"::text AS "dur", "tags"::text AS "tags", "price"::text AS "price""#
    );
}

#[test]
fn decodes_pg_date_timestamp_timestamptz_with_infinity_and_utc_offset() {
    // DATE: 2000-01-01 = 0, infinity = i32::MAX, -infinity = i32::MIN
    assert_eq!(decode_pg_date_binary(&0i32.to_be_bytes()).unwrap(), "2000-01-01");
    assert_eq!(decode_pg_date_binary(&i32::MAX.to_be_bytes()).unwrap(), "infinity");
    assert_eq!(decode_pg_date_binary(&i32::MIN.to_be_bytes()).unwrap(), "-infinity");

    // TIMESTAMP: 2000-01-01 00:00:01.250000
    let ts_us: i64 = 1_250_000;
    assert_eq!(
        decode_pg_timestamp_binary(&ts_us.to_be_bytes()).unwrap(),
        "2000-01-01 00:00:01.250000"
    );
    assert_eq!(decode_pg_timestamp_binary(&i64::MAX.to_be_bytes()).unwrap(), "infinity");
    assert_eq!(decode_pg_timestamp_binary(&i64::MIN.to_be_bytes()).unwrap(), "-infinity");

    // TIMESTAMPTZ preserves explicit +00:00 RFC3339 offset
    assert_eq!(
        decode_pg_timestamptz_binary(&ts_us.to_be_bytes()).unwrap(),
        "2000-01-01T00:00:01.250000+00:00"
    );
    assert_eq!(decode_pg_timestamptz_binary(&i64::MAX.to_be_bytes()).unwrap(), "infinity");
    assert_eq!(decode_pg_timestamptz_binary(&i64::MIN.to_be_bytes()).unwrap(), "-infinity");
}

#[test]
fn bytea_delete_and_upsert_use_consistent_hex_decode_and_param_encoding() {
    let mut pk_col = ColumnSchema::from_raw_type("bin_id", "bytea");
    pk_col.data_type = "bytea".into();
    let ts = TableSchema {
        database: "public".into(),
        table: "blobs".into(),
        columns: vec![pk_col, ColumnSchema::from_raw_type("v", "text")],
        primary_keys: vec!["bin_id".into()],
        unique_keys: vec![],
        comment: None,
        table_model: Some("POSTGRES".into()),
    };

    let del_single = build_pg_delete_sql_with_schema("public", "blobs", &ts.primary_keys, 1, Some(&ts));
    assert_eq!(
        del_single,
        r#"DELETE FROM "public"."blobs" WHERE "bin_id" = decode($1::text, 'hex')"#
    );
    let del_multi = build_pg_delete_sql_with_schema("public", "blobs", &ts.primary_keys, 2, Some(&ts));
    assert_eq!(
        del_multi,
        r#"DELETE FROM "public"."blobs" WHERE "bin_id" IN (decode($1::text, 'hex'), decode($2::text, 'hex'))"#
    );

    // CellValue::Bytes with valid ASCII text must still be hex-encoded for decode(..., 'hex')
    assert_eq!(
        cell_to_pg_param(&CellValue::Bytes(b"abc".to_vec()), Some("bytea")),
        Some("616263".to_string())
    );
    assert_eq!(
        cell_to_pg_param(&CellValue::String("\\xdeadbeef".into()), Some("bytea")),
        Some("deadbeef".to_string())
    );
}

#[test]
fn pg_integer_splits_handle_nullable_all_null_and_non_integer_keys() {
    let res = ResourceId::new("public", "orders");

    // Non-integer (numeric/varchar) falls back to single split
    let non_int = build_pg_integer_splits(&res, "code", None, "varchar", true, None, 4).unwrap();
    assert_eq!(non_int.len(), 1);

    // Nullable all-NULL returns IS NULL split instead of empty Vec
    let all_null = build_pg_integer_splits(&res, "id", Some("status = 1"), "int8", true, None, 4).unwrap();
    assert_eq!(all_null.len(), 1);
    let spec: PgSplitSpec = serde_json::from_value(all_null[0].spec.clone()).unwrap();
    assert_eq!(spec.where_clause.as_deref(), Some(r#"(status = 1) AND ("id" IS NULL)"#));

    // Non-nullable empty table returns empty Vec
    let empty = build_pg_integer_splits(&res, "id", None, "int4", false, None, 4).unwrap();
    assert!(empty.is_empty());

    // Nullable range appends IS NULL split at end
    let ranged = build_pg_integer_splits(&res, "id", None, "int4", true, Some((1, 100)), 4).unwrap();
    assert_eq!(ranged.len(), 5);
    let last_spec: PgSplitSpec = serde_json::from_value(ranged[4].spec.clone()).unwrap();
    assert_eq!(last_spec.where_clause.as_deref(), Some(r#""id" IS NULL"#));
}

#[test]
fn pg_stream_uses_composite_pk_tuple_and_rejects_missing_pk_without_ctid_fallback() {
    let res = ResourceId::new("public", "ledger");
    let ts_no_pk = TableSchema {
        database: "public".into(),
        table: "ledger".into(),
        columns: vec![
            ColumnSchema::from_raw_type("updated_at", "timestamptz"),
            ColumnSchema::from_raw_type("val", "text"),
        ],
        primary_keys: vec![],
        unique_keys: vec![],
        comment: None,
        table_model: Some("POSTGRES".into()),
    };
    let err = resolve_pg_stream_meta(&res, &ts_no_pk, "updated_at", &[]).unwrap_err();
    assert!(err.to_string().contains("FATAL_POLICY_ERROR"));

    let mut wm = ColumnSchema::from_raw_type("updated_at", "timestamptz");
    wm.data_type = "timestamptz".into();
    let ts_comp = TableSchema {
        database: "public".into(),
        table: "ledger".into(),
        columns: vec![
            ColumnSchema::from_raw_type("tenant_id", "int4"),
            ColumnSchema::from_raw_type("seq_id", "int8"),
            wm,
        ],
        primary_keys: vec!["tenant_id".into(), "seq_id".into()],
        unique_keys: vec![],
        comment: None,
        table_model: Some("POSTGRES".into()),
    };
    let meta = resolve_pg_stream_meta(&res, &ts_comp, "updated_at", &[]).unwrap();
    let cur = PgStreamCursor {
        wm: "2026-12-06T00:00:00+00:00".into(),
        ties: vec!["7".into(), "99".into()],
    };
    let (sql, params) = build_pg_stream_query(r#""public"."ledger""#, &meta, Some(&cur), 0, false, 5000);
    assert!(sql.contains(r#"("updated_at", "tenant_id", "seq_id") > ($1::text::timestamptz, $2::text::int4, $3::text::int8)"#));
    assert_eq!(params.len(), 3);

    let (lb_sql, lb_params) = build_pg_stream_query(r#""public"."ledger""#, &meta, Some(&cur), 10, false, 5000);
    assert!(lb_sql.contains("INTERVAL '10 seconds'"));
    assert_eq!(lb_params.len(), 1);
}

#[test]
fn pg_dirty_sqlstate_only_matches_data_and_constraint_classes() {
    assert!(is_pg_dirty_sqlstate("22P02")); // invalid_text_representation
    assert!(is_pg_dirty_sqlstate("22001")); // string_data_right_truncation
    assert!(is_pg_dirty_sqlstate("23505")); // unique_violation
    assert!(is_pg_dirty_sqlstate("23502")); // not_null_violation
    assert!(!is_pg_dirty_sqlstate("40P01")); // deadlock_detected
    assert!(!is_pg_dirty_sqlstate("55P03")); // lock_not_available
    assert!(!is_pg_dirty_sqlstate("57014")); // query_canceled / statement_timeout
    assert!(!is_pg_dirty_sqlstate("53300")); // too_many_connections
    assert!(!is_pg_dirty_sqlstate("25006")); // read_only_sql_transaction
}

#[test]
fn pg_introspect_sql_uses_lateral_unnest_with_indnkeyatts_and_excludes_expression_uk() {
    assert!(!PG_PK_INTROSPECT_SQL.contains("array_position"));
    assert!(PG_PK_INTROSPECT_SQL
        .contains("LATERAL unnest(i.indkey::int2[]) WITH ORDINALITY AS k(attnum, ord) ON k.ord <= i.indnkeyatts"));
    assert!(PG_PK_INTROSPECT_SQL.contains("ORDER BY k.ord"));

    assert!(!PG_UK_INTROSPECT_SQL.contains("array_position"));
    assert!(PG_UK_INTROSPECT_SQL
        .contains("LATERAL unnest(i.indkey::int2[]) WITH ORDINALITY AS k(attnum, ord) ON k.ord <= i.indnkeyatts"));
    assert!(PG_UK_INTROSPECT_SQL.contains("NOT (0 = ANY(i.indkey::int2[]))"));
    assert!(PG_UK_INTROSPECT_SQL.contains("ORDER BY i.indexrelid, k.ord"));
}

#[test]
fn pg_watermark_advance_handles_numeric_monotonic_and_temporal_lookback_without_tie_regression() {
    let mut wm_int = ColumnSchema::from_raw_type("seq_id", "int8");
    wm_int.data_type = "int8".into();
    let mut id_col = ColumnSchema::from_raw_type("id", "int4");
    id_col.data_type = "int4".into();
    id_col.nullable = false;
    let ts_int = TableSchema {
        database: "public".into(),
        table: "events".into(),
        columns: vec![id_col.clone(), wm_int],
        primary_keys: vec!["id".into()],
        unique_keys: vec![],
        comment: None,
        table_model: Some("POSTGRES".into()),
    };
    let meta_int = resolve_pg_stream_meta(&ResourceId::new("public", "events"), &ts_int, "seq_id", &[]).unwrap();
    let prev_9 = PgStreamCursor { wm: "9".into(), ties: vec!["1".into()] };
    let cur_10 = PgStreamCursor { wm: "10".into(), ties: vec!["2".into()] };
    // Lexicographically "10" < "9", but non-lookback mode trusts SQL native ordering
    assert!(should_advance_pg_watermark(Some(&prev_9), &cur_10, false, &meta_int));

    // Temporal lookback mode compares actual UTC instants and never regresses ties
    let mut wm_ts = ColumnSchema::from_raw_type("updated_at", "timestamptz");
    wm_ts.data_type = "timestamptz".into();
    let ts_dt = TableSchema {
        database: "public".into(),
        table: "orders".into(),
        columns: vec![id_col, wm_ts],
        primary_keys: vec!["id".into()],
        unique_keys: vec![],
        comment: None,
        table_model: Some("POSTGRES".into()),
    };
    let meta_dt = resolve_pg_stream_meta(&ResourceId::new("public", "orders"), &ts_dt, "updated_at", &[]).unwrap();
    let prev_ts = PgStreamCursor {
        wm: "2026-12-06 08:00:00+08".into(), // = 00:00:00Z
        ties: vec!["100".into()],
    };
    // Earlier instant must NOT advance watermark
    let older_ts = PgStreamCursor {
        wm: "2026-12-05 23:59:55+00".into(),
        ties: vec!["999".into()],
    };
    assert!(!should_advance_pg_watermark(Some(&prev_ts), &older_ts, true, &meta_dt));

    // Same instant with smaller numeric tie (99 < 100) must NOT regress ties
    let same_ts_smaller_tie = PgStreamCursor {
        wm: "2026-12-06 00:00:00+00".into(),
        ties: vec!["99".into()],
    };
    assert!(!should_advance_pg_watermark(Some(&prev_ts), &same_ts_smaller_tie, true, &meta_dt));

    // Same instant with larger numeric tie (101 > 100) advances
    let same_ts_larger_tie = PgStreamCursor {
        wm: "2026-12-06 00:00:00+00".into(),
        ties: vec!["101".into()],
    };
    assert!(should_advance_pg_watermark(Some(&prev_ts), &same_ts_larger_tie, true, &meta_dt));

    // Later instant advances even if string differs in timezone offset
    let newer_ts = PgStreamCursor {
        wm: "2026-12-06 00:00:01+00".into(),
        ties: vec!["1".into()],
    };
    assert!(should_advance_pg_watermark(Some(&prev_ts), &newer_ts, true, &meta_dt));
}

#[test]
fn pg_enum_domain_cast_array_literals_and_tls_modes_work() {
    let mut enum_col = ColumnSchema::from_raw_type(
        "status",
        format_pg_raw_column_type("USER-DEFINED", "app", "OrderStatus", None, None),
    );
    enum_col.data_type = "orderstatus".into();
    assert_eq!(
        pg_safe_cast_type(&enum_col).as_deref(),
        Some(r#""app"."OrderStatus""#)
    );

    let mut domain_col = ColumnSchema::from_raw_type(
        "age",
        format_pg_raw_column_type("integer", "pg_catalog", "int4", Some("app"), Some("pos_int")),
    );
    domain_col.data_type = "int4".into();
    assert_eq!(
        pg_safe_cast_type(&domain_col).as_deref(),
        Some(r#""app"."pos_int""#)
    );

    let mut enum_arr_col = ColumnSchema::from_raw_type(
        "statuses",
        format_pg_raw_column_type("ARRAY", "app", "_order_status", None, None),
    );
    enum_arr_col.data_type = "_order_status".into();
    assert_eq!(
        pg_safe_cast_type(&enum_arr_col).as_deref(),
        Some(r#""app"."order_status"[]"#)
    );

    // PG array literal formatting for CellValue::Array & JsonValue::Array
    let arr_val = CellValue::Array(vec![
        CellValue::Int(1),
        CellValue::String("a\"b\\c".into()),
        CellValue::Null,
        CellValue::String("NULL".into()),
    ]);
    assert_eq!(
        cell_to_pg_param(&arr_val, Some("text[]")),
        Some(r#"{1,"a\"b\\c",NULL,"NULL"}"#.to_string())
    );
    let json_arr = CellValue::Json(serde_json::json!(["x,y", null, "z"]));
    assert_eq!(
        cell_to_pg_param(&json_arr, Some(r#""app"."order_status"[]"#)),
        Some(r#"{"x,y",NULL,"z"}"#.to_string())
    );

    // TLS mode resolution
    let mut ds = DataSourceSpec {
        id: 1,
        name: "pg".into(),
        engine_type: EngineType::Postgres,
        host: "127.0.0.1".into(),
        port: 5432,
        http_port: None,
        username: "u".into(),
        password: "p".into(),
        database: "db".into(),
        protocol: None,
        verify_ssl: false,
        extra_config: Default::default(),
    };
    assert_eq!(resolve_pg_tls_mode(&ds), (false, false));

    ds.extra_config.insert("sslmode".into(), serde_json::json!("require"));
    assert_eq!(resolve_pg_tls_mode(&ds), (true, false));

    ds.extra_config.insert("sslmode".into(), serde_json::json!("verify-full"));
    assert_eq!(resolve_pg_tls_mode(&ds), (true, true));

    ds.extra_config.clear();
    ds.protocol = Some("tls".into());
    assert_eq!(resolve_pg_tls_mode(&ds), (true, false));

    ds.verify_ssl = true;
    assert_eq!(resolve_pg_tls_mode(&ds), (true, true));
}

#[test]
fn pg_stream_projects_bytea_watermark_as_hex_and_rejects_nullable_configured_tie() {
    let res = ResourceId::new("public", "blobs");
    let mut wm_bytea = ColumnSchema::from_raw_type("ver", "bytea");
    wm_bytea.data_type = "bytea".into();
    let mut nullable_tie = ColumnSchema::from_raw_type("tie_col", "int8");
    nullable_tie.data_type = "int8".into();
    nullable_tie.nullable = true;

    let ts_nullable = TableSchema {
        database: "public".into(),
        table: "blobs".into(),
        columns: vec![wm_bytea.clone(), nullable_tie],
        primary_keys: vec![],
        unique_keys: vec![],
        comment: None,
        table_model: Some("POSTGRES".into()),
    };
    let err = resolve_pg_stream_meta(&res, &ts_nullable, "ver", &["tie_col".into()]).unwrap_err();
    assert!(err.to_string().contains("FATAL_POLICY_ERROR"));

    let mut nn_tie = ColumnSchema::from_raw_type("tie_col", "int8");
    nn_tie.data_type = "int8".into();
    nn_tie.nullable = false;
    let ts_ok = TableSchema {
        database: "public".into(),
        table: "blobs".into(),
        columns: vec![wm_bytea, nn_tie],
        primary_keys: vec![],
        unique_keys: vec![],
        comment: None,
        table_model: Some("POSTGRES".into()),
    };
    let meta = resolve_pg_stream_meta(&res, &ts_ok, "ver", &["tie_col".into()]).unwrap();
    let cur = PgStreamCursor {
        wm: "deadbeef".into(),
        ties: vec!["42".into()],
    };
    let (sql, params) = build_pg_stream_query(r#""public"."blobs""#, &meta, Some(&cur), 0, false, 100);
    assert!(sql.contains(r#"encode("ver", 'hex') AS __xsync_wm__"#));
    assert!(sql.contains(r#"decode($1::text, 'hex')"#));
    assert_eq!(params, vec!["deadbeef".to_string(), "42".to_string()]);
}

#[test]
fn pg_domain_projection_and_recursive_domain_unwrap_and_24h_time_and_bit_array_work() {
    // EXT-P0-7: DOMAIN over int4 must use ::text projection
    let mut domain_col = ColumnSchema::from_raw_type(
        "age",
        format_pg_raw_column_type("integer", "pg_catalog", "int4", Some("app"), Some("pos_int")),
    );
    domain_col.data_type = "int4".into();
    assert!(pg_needs_text_projection(&domain_col));

    // EXT-P0-7: recursive Kind::Domain unwrap in binary decoder
    let inner_domain = Type::new("pos_int".into(), 90001, Kind::Domain(Type::INT4), "app".into());
    let nested_domain = Type::new("age_dom".into(), 90002, Kind::Domain(inner_domain), "app".into());
    let decoded = decode_pg_raw_by_type("age", &nested_domain, &42i32.to_be_bytes()).unwrap();
    assert_eq!(decoded, CellValue::Int(42));

    // PG P2: '24:00:00'::time binary decode does not fail NaiveTime
    let t24 = 86_400_000_000i64.to_be_bytes();
    assert_eq!(decode_pg_time_binary(&t24).unwrap(), "24:00:00.000000");
    let t_normal = (3_661_500_000i64).to_be_bytes(); // 01:01:01.500000
    assert_eq!(decode_pg_time_binary(&t_normal).unwrap(), "01:01:01.500000");

    // PG P2: `_bit` and `bit[]` map to `varbit[]` instead of truncating `bit[]`
    let mut bit_arr = ColumnSchema::from_raw_type("masks", "ARRAY");
    bit_arr.data_type = "_bit".into();
    assert_eq!(pg_safe_cast_type(&bit_arr).as_deref(), Some("varbit[]"));
    let mut bit_arr2 = ColumnSchema::from_raw_type("masks2", "bit[]");
    bit_arr2.data_type = "bit[]".into();
    assert_eq!(pg_safe_cast_type(&bit_arr2).as_deref(), Some("varbit[]"));
}

#[test]
fn pg_p1_fixes_schema_model_wm_case_decimal_cmp_lookback_dedup_params_is_generated_and_pk_norm() {
    // EXT-P0-3 PG side: non-POSTGRES target_schema triggers re-introspection
    let mut mysql_ts = TableSchema {
        database: "db".into(),
        table: "t".into(),
        columns: vec![ColumnSchema::from_raw_type("id", "bigint")],
        primary_keys: vec!["id".into()],
        unique_keys: vec![],
        comment: None,
        table_model: Some("MYSQL".into()),
    };
    assert!(should_reintrospect_pg_target_schema(Some(&mysql_ts)));
    assert!(should_reintrospect_pg_target_schema(None));
    mysql_ts.table_model = Some("POSTGRES".into());
    assert!(!should_reintrospect_pg_target_schema(Some(&mysql_ts)));

    // CONN-P1-6: canonical wm_col_name preserves exact PG column case
    let mut wm_col = ColumnSchema::from_raw_type("UpdatedAt", "timestamptz");
    wm_col.data_type = "timestamptz".into();
    let mut id_col = ColumnSchema::from_raw_type("id", "int8");
    id_col.data_type = "int8".into();
    id_col.nullable = false;
    let ts = TableSchema {
        database: "public".into(),
        table: "orders".into(),
        columns: vec![id_col, wm_col],
        primary_keys: vec!["id".into()],
        unique_keys: vec![],
        comment: None,
        table_model: Some("POSTGRES".into()),
    };
    let meta = resolve_pg_stream_meta(&ResourceId::new("public", "orders"), &ts, "updatedat", &[]).unwrap();
    assert_eq!(meta.wm_col_name, "UpdatedAt");
    let (sql, _) = build_pg_stream_query(r#""public"."orders""#, &meta, None, 0, false, 100);
    assert!(sql.contains(r#""UpdatedAt"::text AS __xsync_wm__"#));
    assert!(sql.contains(r#"ORDER BY "UpdatedAt" ASC"#));

    // CONN-P1-6: exact numeric/decimal comparison (no lexicographical "10" < "9")
    assert_eq!(compare_pg_typed_value("10", "9", "numeric"), Ordering::Greater);
    assert_eq!(compare_pg_typed_value("-10", "-9", "numeric"), Ordering::Less);
    assert_eq!(compare_pg_typed_value("1.20", "1.2", "decimal"), Ordering::Equal);
    assert_eq!(
        compare_pg_typed_value("123456789012345678901234567890.01", "123456789012345678901234567890.009", "numeric"),
        Ordering::Greater
    );
    assert_eq!(compare_pg_typed_value("-0.00", "0", "numeric"), Ordering::Equal);
    assert_eq!(compare_pg_typed_value("Infinity", "999999999999999999", "numeric"), Ordering::Greater);

    // CONN-P1-6: PgLookbackDedup prunes older buckets without wiping newest entries
    let mut dedup = PgLookbackDedup::new(3);
    assert!(dedup.insert("2026-12-06 00:00:01+00".into(), vec!["1".into()]));
    assert!(dedup.insert("2026-12-06 00:00:02+00".into(), vec!["2".into()]));
    assert!(dedup.insert("2026-12-06 00:00:03+00".into(), vec!["3".into()]));
    assert_eq!(dedup.len(), 3);
    // 4th insert evicts oldest (00:00:01), keeping 00:00:02..00:00:04
    assert!(dedup.insert("2026-12-06 00:00:04+00".into(), vec!["4".into()]));
    assert_eq!(dedup.len(), 3);
    // Recent entries still deduplicate!
    assert!(!dedup.insert("2026-12-06 00:00:04+00".into(), vec!["4".into()]));
    // Pruning by cutoff removes entries < 00:00:03
    let cutoff = parse_pg_timestamp_comparable("2026-12-06 00:00:03+00").unwrap();
    dedup.prune_before(cutoff);
    assert_eq!(dedup.len(), 2);

    // CONN-P1-6: bytea only treats \x / \X as hex; json/jsonb formats Bool as true/false
    assert_eq!(
        cell_to_pg_param(&CellValue::String("2026".into()), Some("bytea")),
        Some("32303236".to_string())
    );
    assert_eq!(
        cell_to_pg_param(&CellValue::String("\\Xdeadbeef".into()), Some("bytea")),
        Some("deadbeef".to_string())
    );
    assert_eq!(
        cell_to_pg_param(&CellValue::Bool(true), Some("jsonb")),
        Some("true".to_string())
    );
    assert_eq!(
        cell_to_pg_param(&CellValue::Bool(false), Some("json")),
        Some("false".to_string())
    );

    // CONN-P1-6: introspect_schema queries is_generated
    assert!(PG_COLS_INTROSPECT_SQL.contains("is_generated"));

    // CONN-P1-6: normalized PK deduplication & SQLSTATE 21000 classifier
    assert!(is_pg_cardinality_violation_sqlstate("21000"));
    assert!(!is_pg_dirty_sqlstate("21000"));
    let r1 = RowRecord {
        columns: vec!["u".into(), "amt".into()],
        values: vec![
            CellValue::String("550E8400-E29B-41D4-A716-446655440000".into()),
            CellValue::Decimal("10.00".into()),
        ],
    };
    let r2 = RowRecord {
        columns: vec!["u".into(), "amt".into()],
        values: vec![
            CellValue::String("550e8400-e29b-41d4-a716-446655440000".into()),
            CellValue::Decimal("10".into()),
        ],
    };
    let pks = vec!["u".into(), "amt".into()];
    let casts = vec![Some(Cow::Borrowed("uuid")), Some(Cow::Borrowed("numeric"))];
    assert_eq!(
        normalized_pg_pk_tuple(&r1, &pks, &casts),
        normalized_pg_pk_tuple(&r2, &pks, &casts)
    );
}

#[test]
fn pg_initial_offsets_parses_all_formats_and_rejects_invalid_entries() {
    assert!(parse_pg_initial_offsets(None).unwrap().is_empty());
    assert!(parse_pg_initial_offsets(Some(JsonValue::Null))
        .unwrap()
        .is_empty());
    assert!(parse_pg_initial_offsets(Some(serde_json::json!(["bad"]))).is_err());
    assert!(parse_pg_initial_offsets(Some(serde_json::json!({ "t": 123 }))).is_err());
    assert!(parse_pg_initial_offsets(Some(serde_json::json!({ "t": { "ties": ["1"] } }))).is_err());

    let parsed = parse_pg_initial_offsets(Some(serde_json::json!({
        "public.a": "2026-01-01T00:00:00Z",
        "public.b": { "wm": "100", "tie": "7" },
        "public.c": { "wm": "200", "ties": ["1", "2"] },
        "public.d": { "wm": "300" }
    })))
    .unwrap();
    assert_eq!(
        parsed["public.a"],
        PgStreamCursor {
            wm: "2026-01-01T00:00:00Z".into(),
            ties: vec![]
        }
    );
    assert_eq!(
        parsed["public.b"],
        PgStreamCursor {
            wm: "100".into(),
            ties: vec!["7".into()]
        }
    );
    assert_eq!(
        parsed["public.c"],
        PgStreamCursor {
            wm: "200".into(),
            ties: vec!["1".into(), "2".into()]
        }
    );
    assert_eq!(
        parsed["public.d"],
        PgStreamCursor {
            wm: "300".into(),
            ties: vec![]
        }
    );
}

#[test]
fn pg_composite_delete_do_nothing_upsert_ident_escape_and_udt_parser_work() {
    assert_eq!(escape_pg_ident(r#"a"b"#), r#""a""b""#);
    assert_eq!(
        parse_pg_qualified_udt(r#""my""schema"."my""type"[]"#).as_deref(),
        Some(r#""my""schema"."my""type"[]"#)
    );
    assert_eq!(parse_pg_qualified_udt("public.status"), None);
    assert_eq!(parse_pg_qualified_udt(r#""""."t""#), None);
    assert_eq!(parse_pg_qualified_udt(r#""s"."t" trailing"#), None);
    assert_eq!(build_pg_select_list(&[], None), "*");

    // All-PK upsert emits ON CONFLICT (...) DO NOTHING
    let pk_only = vec!["tenant_id".into(), "id".into()];
    let do_nothing = build_pg_upsert_sql("public", "edges", &pk_only, &pk_only, 1, WriteMode::Upsert);
    assert_eq!(
        do_nothing,
        r#"INSERT INTO "public"."edges" ("tenant_id", "id") VALUES ($1, $2) ON CONFLICT ("tenant_id", "id") DO NOTHING"#
    );

    // Composite PK DELETE (single-row AND + multi-row tuple IN)
    let ts = TableSchema {
        database: "public".into(),
        table: "edges".into(),
        columns: vec![
            ColumnSchema::from_raw_type("tenant_id", "int4"),
            ColumnSchema::from_raw_type("id", "uuid"),
        ],
        primary_keys: pk_only.clone(),
        unique_keys: vec![],
        comment: None,
        table_model: Some("POSTGRES".into()),
    };
    assert_eq!(
        build_pg_delete_sql_with_schema("public", "edges", &pk_only, 1, Some(&ts)),
        r#"DELETE FROM "public"."edges" WHERE "tenant_id" = $1::text::int4 AND "id" = $2::text::uuid"#
    );
    assert_eq!(
        build_pg_delete_sql_with_schema("public", "edges", &pk_only, 2, Some(&ts)),
        r#"DELETE FROM "public"."edges" WHERE ("tenant_id", "id") IN (($1::text::int4, $2::text::uuid), ($3::text::int4, $4::text::uuid))"#
    );
}

#[test]
fn pg_resolve_schema_tls_disable_pk_norm_stream_fallback_and_binary_decode_errors() {
    let mut extra = BTreeMap::new();
    extra.insert("schema".into(), serde_json::json!("analytics"));
    extra.insert("sslmode".into(), serde_json::json!("disable"));
    let ds = DataSourceSpec {
        id: 2,
        name: "pg2".into(),
        engine_type: EngineType::Postgres,
        host: "127.0.0.1".into(),
        port: 5432,
        http_port: None,
        username: "u".into(),
        password: "p".into(),
        database: "db".into(),
        protocol: Some("tls".into()),
        verify_ssl: true,
        extra_config: extra,
    };
    // sslmode=disable overrides protocol=tls and verify_ssl for use_tls
    assert!(!resolve_pg_tls_mode(&ds).0);

    let conn = PostgresConnector::new(&ds, &EffectiveAdvancedParams::default()).unwrap();
    let mut r_with_schema = ResourceId::new("ns_ignored", "tbl");
    r_with_schema.schema = Some("custom_s".into());
    assert_eq!(conn.resolve_schema(&r_with_schema), "custom_s");
    assert_eq!(conn.resolve_schema(&ResourceId::new("app_ns", "tbl")), "app_ns");
    assert_eq!(conn.resolve_schema(&ResourceId::new("_default", "tbl")), "analytics");

    // normalize_pg_pk_value for booleans, ints, and timestamps across TZ offsets
    assert_eq!(
        normalize_pg_pk_value(&CellValue::String("t".into()), Some("boolean")).as_deref(),
        Some("true")
    );
    assert_eq!(
        normalize_pg_pk_value(&CellValue::String("0".into()), Some("boolean")).as_deref(),
        Some("false")
    );
    assert_eq!(
        normalize_pg_pk_value(&CellValue::String("007".into()), Some("int8")).as_deref(),
        Some("7")
    );
    assert_eq!(
        normalize_pg_pk_value(
            &CellValue::String("2026-12-06 08:00:00+0800".into()),
            Some("timestamptz")
        ),
        normalize_pg_pk_value(
            &CellValue::String("2026-12-06T00:00:00Z".into()),
            Some("timestamptz")
        )
    );
    assert_eq!(
        parse_pg_timestamp_comparable("infinity"),
        Some(PgTimestampOrder::PosInfinity)
    );
    assert_eq!(
        parse_pg_timestamp_comparable("-infinity"),
        Some(PgTimestampOrder::NegInfinity)
    );

    // Stream query cursor=None and mismatched ties fallback
    let ts = TableSchema {
        database: "public".into(),
        table: "t".into(),
        columns: vec![
            ColumnSchema::from_raw_type("id", "int8"),
            ColumnSchema::from_raw_type("updated_at", "timestamptz"),
        ],
        primary_keys: vec!["id".into()],
        unique_keys: vec![],
        comment: None,
        table_model: Some("POSTGRES".into()),
    };
    let meta = resolve_pg_stream_meta(&ResourceId::new("public", "t"), &ts, "updated_at", &[]).unwrap();
    let (none_sql, none_params) = build_pg_stream_query(r#""public"."t""#, &meta, None, 0, false, 50);
    assert!(none_sql.contains(r#"WHERE "updated_at" IS NOT NULL"#));
    assert!(none_params.is_empty());
    let legacy_cur = PgStreamCursor {
        wm: "2026-12-06T00:00:00Z".into(),
        ties: vec![],
    };
    let (legacy_sql, legacy_params) =
        build_pg_stream_query(r#""public"."t""#, &meta, Some(&legacy_cur), 0, false, 50);
    assert!(legacy_sql.contains(r#"WHERE "updated_at" > $1::text::timestamptz"#));
    assert_eq!(legacy_params, vec!["2026-12-06T00:00:00Z".to_string()]);

    // Binary decoders reject malformed lengths and out-of-range TIME, and decode +/-Infinity NUMERIC
    let mut raw_inf = Vec::new();
    for w in [0u16, 0u16, 0xD000u16, 0u16] {
        raw_inf.extend_from_slice(&w.to_be_bytes());
    }
    assert_eq!(decode_pg_numeric_binary(&raw_inf).unwrap(), "Infinity");
    let mut raw_ninf = Vec::new();
    for w in [0u16, 0u16, 0xF000u16, 0u16] {
        raw_ninf.extend_from_slice(&w.to_be_bytes());
    }
    assert_eq!(decode_pg_numeric_binary(&raw_ninf).unwrap(), "-Infinity");
    assert!(decode_pg_numeric_binary(&[0u8; 4]).is_err());
    assert!(decode_pg_uuid_binary(&[0u8; 8]).is_err());
    assert!(decode_pg_date_binary(&[0u8; 2]).is_err());
    assert!(decode_pg_timestamp_binary(&[0u8; 4]).is_err());
    assert!(decode_pg_timestamptz_binary(&[0u8; 4]).is_err());
    assert!(decode_pg_time_binary(&(-1i64).to_be_bytes()).is_err());
}

#[test]
fn pg_atomic_swap_identifiers_respect_63_byte_limit_and_generate_transactional_sql() {
    use crate::sink::{
        build_pg_atomic_swap_sql, build_pg_old_table_name, build_pg_staging_table_name,
    };

    let long_name = "very_long_production_analytics_fact_orders_daily_partitioned_table_name_v2";
    let stg = build_pg_staging_table_name(long_name, 987654321);
    let old = build_pg_old_table_name(&stg);
    assert!(stg.len() <= 63, "staging len {} > 63", stg.len());
    assert!(old.len() <= 63, "old len {} > 63", old.len());
    assert_ne!(stg, old);
    assert!(stg.starts_with("__rcdc_s_987654321_"));
    assert!(old.starts_with("__rcdc_o_987654321_"));

    // Multi-byte UTF-8 table name truncates safely on char boundary
    let utf8_name = "订单流水统计宽表_".repeat(6);
    let stg_utf8 = build_pg_staging_table_name(&utf8_name, 42);
    assert!(stg_utf8.len() <= 63);

    let stmts = build_pg_atomic_swap_sql("public", "orders", "__rcdc_s_42_orders");
    assert_eq!(stmts.len(), 4);
    assert_eq!(stmts[0], r#"DROP TABLE IF EXISTS "public"."__rcdc_o_42_orders""#);
    assert_eq!(stmts[1], r#"ALTER TABLE "public"."orders" RENAME TO "__rcdc_o_42_orders""#);
    assert_eq!(stmts[2], r#"ALTER TABLE "public"."__rcdc_s_42_orders" RENAME TO "orders""#);
    assert_eq!(stmts[3], r#"DROP TABLE "public"."__rcdc_o_42_orders""#);
}

#[test]
fn pg_emits_overriding_system_value_for_identity_always_and_kingbase_defaults_syslogical_output() {
    let mut id_col = ColumnSchema::from_raw_type("id", "int8");
    id_col.is_primary_key = true;
    id_col.is_identity = true;
    id_col.identity_always = true;
    let ts = TableSchema {
        database: "public".into(),
        table: "orders".into(),
        columns: vec![id_col, ColumnSchema::from_raw_type("name", "varchar")],
        primary_keys: vec!["id".into()],
        unique_keys: vec![],
        comment: None,
        table_model: Some("POSTGRES".into()),
    };
    let sql = build_pg_upsert_sql_with_schema(
        "public",
        "orders",
        &["id".into(), "name".into()],
        &["id".into()],
        1,
        WriteMode::Upsert,
        Some(&ts),
    );
    assert!(
        sql.contains("OVERRIDING SYSTEM VALUE VALUES"),
        "expected OVERRIDING SYSTEM VALUE in {}",
        sql
    );

    let kb_ds = DataSourceSpec {
        id: 2,
        name: "kb".into(),
        engine_type: EngineType::Kingbase,
        protocol: None,
        host: "127.0.0.1".into(),
        port: 54321,
        http_port: None,
        database: "test".into(),
        username: "system".into(),
        password: "pwd".into(),
        verify_ssl: false,
        extra_config: Default::default(),
    };
    let kb_conn = PostgresConnector::new(&kb_ds, &EffectiveAdvancedParams::default()).unwrap();
    assert_eq!(kb_conn.resolve_replication_plugin(), "syslogical_output");
    assert_eq!(KingbaseConnectorFactory.engine_type(), EngineType::Kingbase);
}

#[test]
fn pg_geography_ewkt_multidim_json_array_range_validation_and_non_int_splits_work() {
    use crate::source::build_pg_string_or_temporal_splits;
    use crate::types::{is_pg_range_cast, validate_pg_range_literal};

    let mut geom_col = ColumnSchema::from_raw_type("loc", "geography");
    geom_col.data_type = "geography".into();
    let ts = TableSchema {
        database: "public".into(),
        table: "places".into(),
        columns: vec![ColumnSchema::from_raw_type("id", "int4"), geom_col],
        primary_keys: vec!["id".into()],
        unique_keys: vec![],
        comment: None,
        table_model: Some("POSTGRES".into()),
    };
    let sql = build_pg_upsert_sql_with_schema(
        "public",
        "places",
        &["id".into(), "loc".into()],
        &["id".into()],
        1,
        WriteMode::Upsert,
        Some(&ts),
    );
    assert!(
        sql.contains("$2::text::geography"),
        "expected native ::geography cast in {}",
        sql
    );
    assert!(
        !sql.contains("ST_GeomFromEWKT"),
        "must not wrap in ST_GeomFromEWKT: {}",
        sql
    );

    // Multi-dimensional JSON array string -> PostgreSQL nested array literal
    let arr_param = cell_to_pg_param(
        &CellValue::String("[[1,2],[3,4]]".into()),
        Some("int4[]"),
    );
    assert_eq!(arr_param.as_deref(), Some("{{1,2},{3,4}}"));

    // Range literal validation
    assert!(is_pg_range_cast(Some("int4range")));
    assert!(validate_pg_range_literal("int4range", "[1,10)").is_ok());
    assert!(validate_pg_range_literal("tsrange", "empty").is_ok());
    assert!(validate_pg_range_literal("int4range", "not_a_range").is_err());

    // Non-integer string & timestamp splits (preserving full precision + IS NULL tail)
    let res = ResourceId::new("public", "orders");
    let str_splits = build_pg_string_or_temporal_splits(
        &res,
        "order_no",
        None,
        "varchar",
        true,
        Some(("ORD0000".into(), "ORD9999".into())),
        4,
    )
    .unwrap();
    assert_eq!(str_splits.len(), 5); // 4 ranges + 1 IS NULL
    assert!(str_splits.last().unwrap().spec["where_clause"]
        .as_str()
        .unwrap()
        .contains("IS NULL"));

    let ts_splits = build_pg_string_or_temporal_splits(
        &res,
        "created_at",
        None,
        "timestamp",
        false,
        Some((
            "2025-01-01 00:00:00.000000".into(),
            "2025-01-01 04:00:00.123456".into(),
        )),
        4,
    )
    .unwrap();
    assert_eq!(ts_splits.len(), 4);
    assert!(ts_splits
        .last()
        .unwrap()
        .spec["where_clause"]
        .as_str()
        .unwrap()
        .contains("2025-01-01 04:00:00.123456"));
}

#[test]
fn pg7_through_pg14_regression_tests() {
    use crate::source::build_pg_string_or_temporal_splits;

    let res = ResourceId::three_part("prod", "analytics", "orders");

    // PG-7: COLLATE "C" on MIN/MAX and range predicates for string & uuid splits
    let str_mm = build_pg_min_max_sql(r#""analytics"."orders""#, "code", "varchar", None);
    assert!(str_mm.contains(r#"MIN("code" COLLATE "C")::text"#));
    assert!(str_mm.contains(r#"MAX("code" COLLATE "C")::text"#));
    let uuid_mm = build_pg_min_max_sql(r#""analytics"."orders""#, "uid", "uuid", Some("active = true"));
    assert!(uuid_mm.contains(r#"MIN("uid"::text COLLATE "C")"#));
    assert!(uuid_mm.contains(r#"WHERE active = true"#));

    let str_splits = build_pg_string_or_temporal_splits(
        &res,
        "code",
        None,
        "varchar",
        false,
        Some(("AAA".into(), "ZZZ".into())),
        3,
    )
    .unwrap();
    assert!(str_splits[0].spec["where_clause"]
        .as_str()
        .unwrap()
        .contains(r#""code" COLLATE "C" >="#));

    let uuid_splits = build_pg_string_or_temporal_splits(
        &res,
        "uid",
        None,
        "uuid",
        false,
        Some((
            "00000000-0000-0000-0000-000000000000".into(),
            "ffffffff-ffff-ffff-ffff-ffffffffffff".into(),
        )),
        4,
    )
    .unwrap();
    assert!(uuid_splits[0].spec["where_clause"]
        .as_str()
        .unwrap()
        .contains(r#""uid"::text COLLATE "C" >="#));

    // PG-7: normalize PG short timezone offsets (+08 / +00) on timestamptz splits
    let tz_splits = build_pg_string_or_temporal_splits(
        &res,
        "created_at",
        None,
        "timestamptz",
        false,
        Some((
            "2026-01-01 08:00:00+08".into(),
            "2026-01-01 12:00:00+08".into(),
        )),
        4,
    )
    .unwrap();
    assert_eq!(tz_splits.len(), 4);
    for sp in &tz_splits {
        let wc = sp.spec["where_clause"].as_str().unwrap();
        assert!(wc.contains("+08:00"), "expected preserved +08:00 offset in {}", wc);
    }

    // PG-8: atomic swap preserves schema, includes IDENTITY & GENERATED, and re-owns sequences
    let stg_res = build_pg_staging_resource(&res, 77);
    assert_eq!(stg_res.namespace, "prod");
    assert_eq!(stg_res.schema.as_deref(), Some("analytics"));
    assert_eq!(stg_res.name, "__rcdc_s_77_orders");

    let ddl_gen = build_pg_create_staging_sql("analytics", "orders", &stg_res.name, true);
    assert!(ddl_gen.contains("INCLUDING IDENTITY INCLUDING GENERATED"));
    let ddl_nogen = build_pg_create_staging_sql("analytics", "orders", &stg_res.name, false);
    assert!(ddl_nogen.contains("INCLUDING IDENTITY"));
    assert!(!ddl_nogen.contains("INCLUDING GENERATED"));

    assert!(PG_OWNED_SEQUENCES_SQL.contains("pg_depend"));
    assert!(PG_OWNED_SEQUENCES_SQL.contains("d.deptype = 'a'"));
    assert_eq!(
        build_pg_reown_sequence_sql("analytics", "orders_id_seq", "analytics", "orders", "id"),
        r#"ALTER SEQUENCE "analytics"."orders_id_seq" OWNED BY "analytics"."orders"."id""#
    );

    // PG-9: filter generated columns before building INSERT / ON CONFLICT DO UPDATE SQL
    let mut gen_col = ColumnSchema::from_raw_type("total", "numeric");
    gen_col.is_generated = true;
    let gen_schema = TableSchema {
        database: "public".into(),
        table: "items".into(),
        columns: vec![
            ColumnSchema::from_raw_type("id", "int4"),
            ColumnSchema::from_raw_type("price", "numeric"),
            gen_col,
        ],
        primary_keys: vec!["id".into()],
        unique_keys: vec![],
        comment: None,
        table_model: Some("POSTGRES".into()),
    };
    let all_cols = vec!["id".into(), "price".into(), "total".into()];
    assert_eq!(
        filter_pg_writable_column_indices(&all_cols, Some(&gen_schema)),
        vec![0, 1]
    );
    let gen_sql = build_pg_upsert_sql_with_schema(
        "public",
        "items",
        &all_cols,
        &gen_schema.primary_keys,
        1,
        WriteMode::Upsert,
        Some(&gen_schema),
    );
    assert!(!gen_sql.contains("\"total\""));
    assert!(gen_sql.contains(r#"("id", "price") VALUES ($1::text::int4, $2::text::numeric)"#));
    assert!(gen_sql.contains(r#"DO UPDATE SET "price" = EXCLUDED."price""#));

    // PG-10: accept both POSTGRES and KINGBASE table_model
    let mut kb_schema = gen_schema.clone();
    kb_schema.table_model = Some("KINGBASE".into());
    assert!(!should_reintrospect_pg_target_schema(Some(&kb_schema)));

    // PG-11: timestamp without tz anchors from MAX(wm) / LOCALTIMESTAMP; bytea uses encode(..., 'hex')
    let mut ts_col = ColumnSchema::from_raw_type("updated_at", "timestamp");
    ts_col.data_type = "timestamp".into();
    let ts_tbl = TableSchema {
        database: "public".into(),
        table: "logs".into(),
        columns: vec![ColumnSchema::from_raw_type("id", "int8"), ts_col],
        primary_keys: vec!["id".into()],
        unique_keys: vec![],
        comment: None,
        table_model: Some("POSTGRES".into()),
    };
    let ts_meta = resolve_pg_stream_meta(&res, &ts_tbl, "updated_at", &[]).unwrap();
    let ts_anchor = build_pg_anchor_sql(r#""public"."logs""#, &ts_meta);
    assert!(ts_anchor.contains(r#"MAX("updated_at")::text"#));
    assert!(ts_anchor.contains("LOCALTIMESTAMP - INTERVAL '1 second'"));
    assert!(!ts_anchor.contains("CURRENT_TIMESTAMP"));

    let mut bytea_col = ColumnSchema::from_raw_type("ver", "bytea");
    bytea_col.data_type = "bytea".into();
    let bytea_tbl = TableSchema {
        database: "public".into(),
        table: "blobs".into(),
        columns: vec![ColumnSchema::from_raw_type("id", "int8"), bytea_col],
        primary_keys: vec!["id".into()],
        unique_keys: vec![],
        comment: None,
        table_model: Some("POSTGRES".into()),
    };
    let bytea_meta = resolve_pg_stream_meta(&res, &bytea_tbl, "ver", &[]).unwrap();
    let bytea_anchor = build_pg_anchor_sql(r#""public"."blobs""#, &bytea_meta);
    assert!(bytea_anchor.contains(r#"SELECT encode("ver", 'hex')"#));

    // PG-12: geometry placeholder uses native ::text::geometry
    let mut geom_col = ColumnSchema::from_raw_type("shape", "geometry");
    geom_col.data_type = "geometry".into();
    let geom_tbl = TableSchema {
        database: "public".into(),
        table: "shapes".into(),
        columns: vec![ColumnSchema::from_raw_type("id", "int4"), geom_col],
        primary_keys: vec!["id".into()],
        unique_keys: vec![],
        comment: None,
        table_model: Some("POSTGRES".into()),
    };
    let geom_sql = build_pg_upsert_sql_with_schema(
        "public",
        "shapes",
        &["id".into(), "shape".into()],
        &["id".into()],
        1,
        WriteMode::Upsert,
        Some(&geom_tbl),
    );
    assert!(geom_sql.contains("$2::text::geometry"));
    assert!(!geom_sql.contains("ST_GeomFromEWKT"));

    // PG-13: non-domain Kind::Enum uses PgRawBytes -> decode_pg_raw_by_type
    let enum_ty = Type::new(
        "order_status".into(),
        91001,
        Kind::Enum(vec!["pending".into(), "paid".into()]),
        "public".into(),
    );
    assert!(uses_pg_raw_bytes_decode(&enum_ty));
    assert!(!uses_pg_raw_bytes_decode(&Type::INT4));
    assert_eq!(
        decode_pg_raw_by_type("status", &enum_ty, b"paid").unwrap(),
        CellValue::String("paid".into())
    );

    // PG-14: query_timeout_secs clamp upper bound raised from 300 to 3600
    let ds = DataSourceSpec {
        id: 99,
        name: "pg".into(),
        engine_type: EngineType::Postgres,
        host: "127.0.0.1".into(),
        port: 5432,
        http_port: None,
        username: "u".into(),
        password: "p".into(),
        database: "db".into(),
        protocol: None,
        verify_ssl: false,
        extra_config: Default::default(),
    };
    let adv_1800 = EffectiveAdvancedParams {
        query_timeout_secs: 1800,
        ..Default::default()
    };
    let conn_1800 = PostgresConnector::new(&ds, &adv_1800).unwrap();
    assert_eq!(conn_1800.timeout.as_secs(), 1800);
    let adv_max = EffectiveAdvancedParams {
        query_timeout_secs: 9999,
        ..Default::default()
    };
    let conn_max = PostgresConnector::new(&ds, &adv_max).unwrap();
    assert_eq!(conn_max.timeout.as_secs(), 3600);
}

#[test]
fn pg_bytea_domain_uses_hex_prefix_and_sink_resolves_target_schema_column_casing() {
    // 1. Non-`bytea` cast (e.g. domain over bytea) must emit `\x...` so PG bytea text input parses hex bytes
    assert_eq!(
        cell_to_pg_param(&CellValue::Bytes(vec![0xde, 0xad, 0xbe, 0xef]), Some("\"public\".\"raw_blob\"")),
        Some("\\xdeadbeef".to_string())
    );
    // Plain `bytea` cast still emits raw hex without `\x` for `decode($n::text, 'hex')`
    assert_eq!(
        cell_to_pg_param(&CellValue::Bytes(vec![0xde, 0xad, 0xbe, 0xef]), Some("bytea")),
        Some("deadbeef".to_string())
    );

    // 2. UPSERT and DELETE must quote target_schema's actual column casing (`id`, `user_name`)
    // even when incoming columns/PKs arrive in uppercase (`ID`, `USER_NAME`).
    let target_schema = TableSchema {
        database: "public".into(),
        table: "users".into(),
        columns: vec![
            ColumnSchema::from_raw_type("id", "int8"),
            ColumnSchema::from_raw_type("user_name", "text"),
        ],
        primary_keys: vec!["id".into()],
        unique_keys: vec![],
        comment: None,
        table_model: None,
    };
    let upsert_sql = build_pg_upsert_sql_with_schema(
        "public",
        "users",
        &["ID".into(), "USER_NAME".into()],
        &["ID".into()],
        1,
        WriteMode::Upsert,
        Some(&target_schema),
    );
    assert!(
        upsert_sql.contains(r#"INSERT INTO "public"."users" ("id", "user_name")"#),
        "sql={}",
        upsert_sql
    );
    assert!(
        upsert_sql.contains(r#"ON CONFLICT ("id") DO UPDATE SET "user_name" = EXCLUDED."user_name""#),
        "sql={}",
        upsert_sql
    );

    let del_sql = build_pg_delete_sql_with_schema(
        "public",
        "users",
        &["ID".into()],
        2,
        Some(&target_schema),
    );
    assert!(
        del_sql.contains(r#"DELETE FROM "public"."users" WHERE "id" IN"#),
        "sql={}",
        del_sql
    );
}

#[test]
fn review2_pg_split_ddl_lookback_burst_and_fatal_connect_classification() {
    use crate::catalog::split_pg_ddl_statements;
    use crate::cdc::{
        build_pg_stream_query_with_floor, is_pg_fatal_connect_error, parse_pg_u64_extra,
        PgLookbackDedup, PgStreamCursor,
    };

    // 1. split_pg_ddl_statements preserves semicolons inside quotes & identifiers
    let ddl = "CREATE TABLE \"public\".\"t;1\" (\"id\" BIGINT); COMMENT ON TABLE \"public\".\"t;1\" IS 'a; b ''c;d'''; COMMENT ON COLUMN \"public\".\"t;1\".\"id\" IS 'pk;id';";
    let stmts = split_pg_ddl_statements(ddl);
    assert_eq!(stmts.len(), 3);
    assert_eq!(stmts[0], "CREATE TABLE \"public\".\"t;1\" (\"id\" BIGINT)");
    assert_eq!(stmts[1], "COMMENT ON TABLE \"public\".\"t;1\" IS 'a; b ''c;d'''");
    assert_eq!(stmts[2], "COMMENT ON COLUMN \"public\".\"t;1\".\"id\" IS 'pk;id'");

    // 2. Multi-timestamp overflow advances strict exclusive overflow_floor (`wm > floor`)
    let mut dedup = PgLookbackDedup::new(2);
    assert!(dedup.insert("2026-12-06 00:00:01+00".into(), vec!["1".into()]));
    assert!(dedup.insert("2026-12-06 00:00:02+00".into(), vec!["2".into()]));
    assert!(dedup.insert("2026-12-06 00:00:03+00".into(), vec!["3".into()]));
    assert_eq!(dedup.evicted_total(), 1);
    let floor = dedup.overflow_floor().expect("overflow_floor must be set");
    assert_eq!(floor.to_rfc3339(), "2026-12-06T00:00:01+00:00");

    let mut wm_col = ColumnSchema::from_raw_type("updated_at", "timestamptz");
    wm_col.data_type = "timestamptz".into();
    let ts_tbl = TableSchema {
        database: "public".into(),
        table: "events".into(),
        columns: vec![ColumnSchema::from_raw_type("id", "int8"), wm_col],
        primary_keys: vec!["id".into()],
        unique_keys: vec![],
        comment: None,
        table_model: Some("POSTGRES".into()),
    };
    let meta = resolve_pg_stream_meta(
        &ResourceId::new("public", "events"),
        &ts_tbl,
        "updated_at",
        &[],
    )
    .unwrap();
    let (sql, params) = build_pg_stream_query_with_floor(
        r#""public"."events""#,
        &meta,
        Some(&PgStreamCursor {
            wm: "2026-12-06 00:00:03+00".into(),
            ties: vec!["3".into()],
        }),
        60,
        Some(floor),
        false,
        5000,
    );
    assert!(
        sql.contains(r#"AND "updated_at" > $2::text::timestamptz"#),
        "sql={}",
        sql
    );
    assert_eq!(params.len(), 2);

    // 3. Single-timestamp burst suppresses re-inserting evicted ties
    let mut burst = PgLookbackDedup::new(2);
    assert!(burst.insert("2026-12-06 00:00:01+00".into(), vec!["1".into()]));
    assert!(burst.insert("2026-12-06 00:00:01+00".into(), vec!["2".into()]));
    assert!(burst.insert("2026-12-06 00:00:01+00".into(), vec!["3".into()]));
    assert!(
        !burst.insert("2026-12-06 00:00:01+00".into(), vec!["1".into()]),
        "re-inserting evicted tie after single-ts burst overflow must be suppressed"
    );

    // 4. Stringified numeric extra_config & fatal connect classification
    let extra = BTreeMap::from([
        ("poll_interval_secs".into(), serde_json::json!("15")),
        ("watermark_lookback_secs".into(), serde_json::json!("30")),
    ]);
    assert_eq!(parse_pg_u64_extra(&extra, "poll_interval_secs", 5), 15);
    assert_eq!(parse_pg_u64_extra(&extra, "watermark_lookback_secs", 0), 30);
    assert!(is_pg_fatal_connect_error(&anyhow::anyhow!(
        "password authentication failed for user \"sync\""
    )));
    assert!(!is_pg_fatal_connect_error(&anyhow::anyhow!(
        "connection reset by peer"
    )));

    // 5. Single-timestamp burst with numeric PKs must use numeric ordering (2 < 10 < 11 < 101)
    let mut num_burst = PgLookbackDedup::new(2);
    assert!(num_burst.insert("2026-12-06 00:00:01+00".into(), vec!["2".into()]));
    assert!(num_burst.insert("2026-12-06 00:00:01+00".into(), vec!["10".into()]));
    assert!(num_burst.insert("2026-12-06 00:00:01+00".into(), vec!["11".into()]));
    // Under buggy lexicographic order, "10" and "11" were evicted while "2" remained, causing "101" <= "11" to be dropped!
    assert!(
        num_burst.insert("2026-12-06 00:00:01+00".into(), vec!["101".into()]),
        "numeric tie 101 > 11 must be accepted after evicting 2 and 10"
    );
    assert!(!num_burst.insert("2026-12-06 00:00:01+00".into(), vec!["2".into()]));
    assert!(!num_burst.insert("2026-12-06 00:00:01+00".into(), vec!["10".into()]));

    // 6. PgTieTuple Ord must satisfy strict total order + Eq consistency (no cycles, no f64/zero-pad collapse)
    use crate::cdc::PgTieTuple;
    let samples = [
        "-100",
        "-2.5",
        "0",
        "001",
        "01",
        "1",
        "2",
        "10",
        "100000000000000000.01",
        "100000000000000000.02",
        "1a",
        "2b",
    ];
    for x in samples {
        let tx = PgTieTuple(vec![x.into()]);
        assert_eq!(tx.cmp(&tx), std::cmp::Ordering::Equal);
        for y in samples {
            let ty = PgTieTuple(vec![y.into()]);
            assert_eq!(tx.cmp(&ty), ty.cmp(&tx).reverse(), "antisymmetry for {} vs {}", x, y);
            assert_eq!(
                tx.cmp(&ty) == std::cmp::Ordering::Equal,
                tx == ty,
                "Eq/Ord consistency for {} vs {}",
                x,
                y
            );
            for z in samples {
                let tz = PgTieTuple(vec![z.into()]);
                if tx.cmp(&ty) == std::cmp::Ordering::Less
                    && ty.cmp(&tz) == std::cmp::Ordering::Less
                {
                    assert_eq!(
                        tx.cmp(&tz),
                        std::cmp::Ordering::Less,
                        "transitivity broken for {} < {} < {}",
                        x,
                        y,
                        z
                    );
                }
            }
        }
    }

    let mut distinct_dedup = PgLookbackDedup::new(10);
    assert!(distinct_dedup.insert("2026-12-06 00:00:01+00".into(), vec!["001".into()]));
    assert!(
        distinct_dedup.insert("2026-12-06 00:00:01+00".into(), vec!["01".into()]),
        "zero-padded distinct string PK '01' must not collide with '001'"
    );
    assert!(distinct_dedup.insert(
        "2026-12-06 00:00:01+00".into(),
        vec!["100000000000000000.01".into()]
    ));
    assert!(
        distinct_dedup.insert(
            "2026-12-06 00:00:01+00".into(),
            vec!["100000000000000000.02".into()]
        ),
        "high-precision NUMERIC PKs must not collapse via f64"
    );
}
