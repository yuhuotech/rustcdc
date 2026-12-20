use crate::bson_conv::{bson_doc_byte_len, infer_mongo_field_types, parse_filter_doc};
use crate::catalog::format_mongo_hello_fingerprint;
use crate::cdc::{build_db_watch_pipeline, build_deployment_watch_pipeline};
use crate::client::format_mongo_host_list;
use crate::sink::{
    process_mongo_batch_cmd_reply, split_mongo_prepared_ops, MongoPreparedOp, MONGO_BULK_MAX_BYTES,
};
use crate::*;
use mongodb::bson::{doc, Bson};
use mongodb::change_stream::event::OperationType;
use std::collections::BTreeMap;
use rustcdc_connector_api::StreamMessage;
use rustcdc_protocol::{
    CellValue, DataSourceSpec, DmlOp, EffectiveAdvancedParams, EngineType, ResourceId, RowRecord,
};
use rustcdc_schema::{ColumnSchema, TableSchema};

#[test]
fn bson_cell_roundtrip_and_uri_building_work() {
    let row = RowRecord {
        columns: vec!["_id".into(), "age".into(), "active".into(), "tags".into()],
        values: vec![
            CellValue::String("abc123".into()),
            CellValue::Int(28),
            CellValue::Bool(true),
            CellValue::Array(vec![CellValue::String("vip".into())]),
        ],
    };
    let doc = row_to_doc(&row).unwrap();
    let back = doc_to_row(&doc, &row.columns);
    assert_eq!(back.get("_id"), Some(&CellValue::String("abc123".into())));
    assert_eq!(back.get("age"), Some(&CellValue::Int(28)));
    assert_eq!(back.get("active"), Some(&CellValue::Bool(true)));

    let mut extra = BTreeMap::new();
    extra.insert("auth_source".into(), serde_json::json!("admin"));
    extra.insert("replica_set".into(), serde_json::json!("rs0"));
    let ds = DataSourceSpec {
        id: 5,
        name: "mongo_test".into(),
        engine_type: EngineType::Mongodb,
        protocol: Some("mongodb".into()),
        host: "10.0.0.5".into(),
        port: 27017,
        http_port: None,
        username: "root".into(),
        password: "p@ss".into(),
        database: "crm".into(),
        verify_ssl: true,
        extra_config: extra,
    };
    let conn = MongoDbConnector::new(&ds, &EffectiveAdvancedParams::default()).unwrap();
    let uri = conn.build_connection_uri();
    assert_eq!(
        uri,
        "mongodb://root:p%40ss@10.0.0.5:27017/crm?authSource=admin&replicaSet=rs0&tls=true"
    );
}

#[test]
fn mongodb_uint_overflow_decimal128_and_objectid_conversion_are_lossless() {
    // u64::MAX must NEVER wrap to negative Int64(-1)
    let big = cell_to_bson(&CellValue::UInt(u64::MAX)).unwrap();
    match big {
        Bson::Decimal128(d) => assert_eq!(d.to_string(), u64::MAX.to_string()),
        other => panic!("expected Decimal128 for u64::MAX, got {:?}", other),
    }

    // Decimal preserves Decimal128 precision
    let dec = cell_to_bson(&CellValue::Decimal("1234567890.12345".into())).unwrap();
    match dec {
        Bson::Decimal128(d) => assert_eq!(d.to_string(), "1234567890.12345"),
        other => panic!("expected Decimal128 for Decimal, got {:?}", other),
    }

    // Canonical 24-hex string converts to ObjectId for `_id`, non-hex stays String
    let oid_hex = "507f1f77bcf86cd799439011";
    let as_oid = cell_to_mongo_id_bson(&CellValue::String(oid_hex.into()), true).unwrap();
    assert!(matches!(as_oid, Bson::ObjectId(o) if o.to_hex() == oid_hex));

    let non_oid = cell_to_mongo_id_bson(&CellValue::String("custom-pk-1".into()), true).unwrap();
    assert_eq!(non_oid, Bson::String("custom-pk-1".into()));
}

#[test]
fn mongodb_uri_percent_encodes_spaces_params_and_supports_multi_host_replica_set() {
    let mut extra = BTreeMap::new();
    extra.insert("auth_source".into(), serde_json::json!("auth db&evil=1"));
    extra.insert("replica_set".into(), serde_json::json!("rs 0/main"));
    let ds = DataSourceSpec {
        id: 6,
        name: "mongo_rs".into(),
        engine_type: EngineType::Mongodb,
        protocol: Some("mongodb".into()),
        host: "h1.internal:27017, h2.internal:27018, h3.internal".into(),
        port: 27017,
        http_port: None,
        username: "user name".into(),
        password: "p a+s/s?".into(),
        database: "my db".into(),
        verify_ssl: false,
        extra_config: extra,
    };
    let conn = MongoDbConnector::new(&ds, &EffectiveAdvancedParams::default()).unwrap();
    let uri = conn.build_connection_uri();
    assert_eq!(
        uri,
        "mongodb://user%20name:p%20a%2Bs%2Fs%3F@h1.internal:27017,h2.internal:27018,h3.internal:27017/my%20db?authSource=auth%20db%26evil%3D1&replicaSet=rs%200%2Fmain"
    );
    assert!(!uri.contains("+"), "RFC 3986 encoding must use %20 instead of +");
}

#[test]
fn mongodb_change_stream_guards_against_null_full_doc_wipe_and_invalidate_ddl() {
    let res = ResourceId::new("crm", "orders");

    // Update with full_document = None MUST emit Dirty, NEVER Change(Update) with only `_id`
    let msg = map_change_stream_event(
        &OperationType::Update,
        &res,
        None,
        Some(doc! { "_id": "order-1" }),
        true,
        1000,
    )
    .unwrap()
    .unwrap();
    match msg {
        StreamMessage::Dirty { reason, .. } => {
            assert!(reason.contains("missing full_document"));
        }
        other => panic!("expected Dirty on missing full_document, got {:?}", other),
    }

    // Invalidate / Drop / DropDatabase / Rename MUST return explicit FATAL_POLICY_ERROR Err
    for op in [
        OperationType::Invalidate,
        OperationType::Drop,
        OperationType::DropDatabase,
        OperationType::Rename,
    ] {
        let err = map_change_stream_event(&op, &res, None, None, false, 1000).unwrap_err();
        assert!(err.to_string().contains("FATAL_POLICY_ERROR"));
    }

    // Composite primary key builds structured BSON document `_id`
    let row = RowRecord {
        columns: vec!["tenant_id".into(), "order_id".into(), "amt".into()],
        values: vec![CellValue::Int(7), CellValue::Int(42), CellValue::Float(9.5)],
    };
    let id = build_mongo_doc_id(&row, &["tenant_id".into(), "order_id".into()], true)
        .unwrap()
        .unwrap();
    assert_eq!(id, Bson::Document(doc! { "tenant_id": 7i64, "order_id": 42i64 }));

    // Dirty error codes exclude network/timeout/write-concern codes
    assert!(is_mongo_dirty_error_code(11000)); // DuplicateKey
    assert!(is_mongo_dirty_error_code(121)); // DocumentValidationFailure
    assert!(!is_mongo_dirty_error_code(50)); // MaxTimeMSExpired
    assert!(!is_mongo_dirty_error_code(11600)); // InterruptedAtShutdown
}

#[test]
fn mongodb_match_pipelines_resume_codes_nested_bson_id_normalization_and_tls_uri() {
    // 1. $match pipelines include invalidate & dropDatabase
    let db_pipe = build_db_watch_pipeline("crm", &["orders".into(), "users".into()]);
    let db_json = serde_json::to_string(&db_pipe).unwrap();
    assert!(db_json.contains("\"invalidate\""));
    assert!(db_json.contains("\"dropDatabase\""));
    assert!(db_json.contains("\"crm\""));

    let dep_pipe = build_deployment_watch_pipeline(
        &[("db1".into(), "c1".into()), ("db2".into(), "c2".into())],
        &["db1".into(), "db2".into()],
    );
    let dep_json = serde_json::to_string(&dep_pipe).unwrap();
    assert!(dep_json.contains("\"invalidate\""));
    assert!(dep_json.contains("\"dropDatabase\""));
    assert!(dep_json.contains("\"db1\""));
    assert!(dep_json.contains("\"db2\""));

    // 2. Resume token fatal codes
    assert!(is_mongo_fatal_resume_error_code(286));
    assert!(is_mongo_fatal_resume_error_code(260));
    assert!(is_mongo_fatal_resume_error_code(136));
    assert!(!is_mongo_fatal_resume_error_code(11600));

    // 3. Nested Bson::Document round-trips cleanly as CellValue::Map without $oid/$date corruption
    let oid = mongodb::bson::oid::ObjectId::parse_str("507f1f77bcf86cd799439011").unwrap();
    let dt = mongodb::bson::DateTime::from_millis(1_700_000_000_123);
    let dec: mongodb::bson::Decimal128 = "99.95".parse().unwrap();
    let nested = Bson::Document(doc! {
        "ref_id": oid,
        "created_at": dt,
        "price": dec,
    });
    let cell = bson_to_cell(&nested);
    match &cell {
        CellValue::Map(m) => {
            assert_eq!(m.get("ref_id"), Some(&CellValue::String("507f1f77bcf86cd799439011".into())));
            let dt_str = match m.get("created_at") {
                Some(CellValue::String(s)) => s.as_str(),
                other => panic!("expected UTC RFC3339 string, got {:?}", other),
            };
            assert!(dt_str.ends_with('Z'), "expected UTC suffix Z, got {}", dt_str);
            assert_eq!(m.get("price"), Some(&CellValue::Decimal("99.95".into())));
        }
        other => panic!("expected CellValue::Map, got {:?}", other),
    }
    let roundtrip_bson = cell_to_bson(&cell).unwrap();
    let rt_doc = roundtrip_bson.as_document().unwrap();
    assert_eq!(rt_doc.get_str("ref_id").unwrap(), "507f1f77bcf86cd799439011");
    assert!(!rt_doc.contains_key("$oid"));
    assert!(!rt_doc.contains_key("$date"));
    assert_eq!(rt_doc.get("price"), Some(&Bson::Decimal128(dec)));

    // 4. build_mongo_doc_id prioritizes non-null custom PK over nullable _id, and prepare_mongo_write_doc strips null _id + normalizes ObjectId
    let row_custom_pk = RowRecord {
        columns: vec!["_id".into(), "order_id".into(), "v".into()],
        values: vec![CellValue::Null, CellValue::Int(777), CellValue::String("ok".into())],
    };
    let (doc_custom, key_custom) =
        prepare_mongo_write_doc(&row_custom_pk, &["order_id".into()], true).unwrap();
    assert_eq!(key_custom, Some(Bson::Int64(777)));
    assert_eq!(doc_custom.get("_id"), Some(&Bson::Int64(777)));

    let row_null_id = RowRecord {
        columns: vec!["_id".into(), "v".into()],
        values: vec![CellValue::Null, CellValue::String("auto".into())],
    };
    let (doc_null, key_null) =
        prepare_mongo_write_doc(&row_null_id, &["_id".into()], true).unwrap();
    assert_eq!(key_null, None);
    assert!(!doc_null.contains_key("_id"), "null _id must be removed so MongoDB auto-generates it");

    let row_oid_hex = RowRecord {
        columns: vec!["_id".into(), "v".into()],
        values: vec![
            CellValue::String("507f1f77bcf86cd799439011".into()),
            CellValue::Int(1),
        ],
    };
    let (doc_oid, _) = prepare_mongo_write_doc(&row_oid_hex, &["_id".into()], true).unwrap();
    assert_eq!(doc_oid.get("_id"), Some(&Bson::ObjectId(oid)));

    // 5. Private CA TLS + directConnection URI params + cluster fingerprint formatter
    let mut extra = BTreeMap::new();
    extra.insert("tls".into(), serde_json::json!(true));
    extra.insert("direct_connection".into(), serde_json::json!(true));
    let ds = DataSourceSpec {
        id: 7,
        name: "mongo_tls".into(),
        engine_type: EngineType::Mongodb,
        protocol: Some("mongodb".into()),
        host: "10.0.0.7".into(),
        port: 27017,
        http_port: None,
        username: String::new(),
        password: String::new(),
        database: "app".into(),
        verify_ssl: false,
        extra_config: extra,
    };
    let conn = MongoDbConnector::new(&ds, &EffectiveAdvancedParams::default()).unwrap();
    let uri = conn.build_connection_uri();
    assert!(uri.contains("tls=true"));
    assert!(uri.contains("tlsAllowInvalidCertificates=true"));
    assert!(uri.contains("directConnection=true"));

    let hello = doc! {
        "setName": "rs0",
        "hosts": ["b:27017", "a:27017"],
        "me": "a:27017"
    };
    assert_eq!(
        format_mongo_hello_fingerprint(&hello),
        Some("mongo:rs=rs0|hosts=a:27017,b:27017".to_string())
    );
}

#[test]
fn mongodb_p0_p1_id_sampling_parse_oid_default_json_u64_bulk_split_missing_lookup_and_default_db() {
    // EXT-P0-10: introspect samples actual _id BSON type FIRST; only falls back to objectId when empty
    let sampled = infer_mongo_field_types(&[
        doc! { "_id": "202612060000123456789012", "amt": 100i64 },
    ]);
    assert_eq!(sampled.get("_id").map(String::as_str), Some("string"));
    assert_eq!(sampled.get("amt").map(String::as_str), Some("long"));

    let empty_sampled = infer_mongo_field_types(&[]);
    assert_eq!(empty_sampled.get("_id").map(String::as_str), Some("objectId"));

    // EXT-P0-10: parse_object_id defaults to false so 24-digit string order IDs are NOT corrupted
    let empty_extra = BTreeMap::new();
    assert!(!resolve_mongo_parse_object_id(&empty_extra, None, &["_id".into()]));
    let string_id_schema = TableSchema {
        database: "shop".into(),
        table: "orders".into(),
        columns: vec![ColumnSchema::from_raw_type("_id", "string")],
        primary_keys: vec!["_id".into()],
        unique_keys: vec![],
        comment: None,
        table_model: Some("MONGODB".into()),
    };
    assert!(!resolve_mongo_parse_object_id(&empty_extra, Some(&string_id_schema), &["_id".into()]));
    let oid_schema = TableSchema {
        database: "shop".into(),
        table: "users".into(),
        columns: vec![ColumnSchema::from_raw_type("_id", "objectId")],
        primary_keys: vec!["_id".into()],
        unique_keys: vec![],
        comment: None,
        table_model: Some("MONGODB".into()),
    };
    assert!(resolve_mongo_parse_object_id(&empty_extra, Some(&oid_schema), &["_id".into()]));
    // Explicit extra_config override always wins
    let mut force_true = BTreeMap::new();
    force_true.insert("parse_object_id".into(), serde_json::json!(true));
    assert!(resolve_mongo_parse_object_id(&force_true, Some(&string_id_schema), &["_id".into()]));
    let mut force_false = BTreeMap::new();
    force_false.insert("parse_object_id".into(), serde_json::json!(false));
    assert!(!resolve_mongo_parse_object_id(&force_false, Some(&oid_schema), &["_id".into()]));

    // CONN-P1-7: CellValue::Json with nested u64 > i64::MAX converts cleanly to Decimal128
    let big_u64 = (i64::MAX as u64) + 12345;
    let json_cell = CellValue::Json(serde_json::json!({
        "nested": {
            "big_id": big_u64,
            "list": [1, big_u64]
        }
    }));
    let bson_val = cell_to_bson(&json_cell).unwrap();
    let nested = bson_val.as_document().unwrap().get_document("nested").unwrap();
    match nested.get("big_id").unwrap() {
        Bson::Decimal128(d) => assert_eq!(d.to_string(), big_u64.to_string()),
        other => panic!("expected Decimal128 for nested u64 > i64::MAX, got {:?}", other),
    }

    // CONN-P1-7: MissingUpdateLookupPolicy defaults to Skip (avoiding rapid update-then-delete abort loop)
    let res = ResourceId::new("crm", "orders");
    assert_eq!(parse_missing_update_lookup_policy(&empty_extra), MissingUpdateLookupPolicy::Skip);
    let skipped = map_change_stream_event_with_policy(
        &OperationType::Update,
        &res,
        None,
        Some(doc! { "_id": "order-1" }),
        true,
        1000,
        MissingUpdateLookupPolicy::Skip,
    )
    .unwrap();
    assert!(skipped.is_none());

    // CONN-P1-7: split_mongo_prepared_ops breaks on duplicate _id to preserve causal order & computes exact BSON bytes
    let d1 = doc! { "_id": "k1", "v": 1i64 };
    let d2 = doc! { "_id": "k2", "v": 2i64 };
    let d3 = doc! { "_id": "k1", "v": 3i64 };
    let b1 = bson_doc_byte_len(&d1);
    assert!(b1 > 10);
    let ops = vec![
        MongoPreparedOp::Replace { event_idx: 0, key: Bson::String("k1".into()), doc: d1, bytes: b1 },
        MongoPreparedOp::Replace { event_idx: 1, key: Bson::String("k2".into()), doc: d2, bytes: b1 },
        MongoPreparedOp::Delete { event_idx: 2, key: Bson::String("k1".into()), bytes: 16 },
        MongoPreparedOp::Replace { event_idx: 3, key: Bson::String("k1".into()), doc: d3, bytes: b1 },
    ];
    let sub_batches = split_mongo_prepared_ops(ops, 1000, MONGO_BULK_MAX_BYTES);
    assert_eq!(sub_batches.len(), 3);
    assert_eq!(sub_batches[0].len(), 2); // k1, k2
    assert_eq!(sub_batches[1].len(), 1); // delete k1
    assert_eq!(sub_batches[2].len(), 1); // replace k1

    // CONN-P1-7: process_mongo_batch_cmd_reply isolates dirty writeErrors by index and computes ok bytes
    let events = vec![
        (DmlOp::Insert, RowRecord { columns: vec!["_id".into()], values: vec![CellValue::String("a".into())] }),
        (DmlOp::Insert, RowRecord { columns: vec!["_id".into()], values: vec![CellValue::String("b".into())] }),
    ];
    let run = vec![
        MongoPreparedOp::Replace { event_idx: 0, key: Bson::String("a".into()), doc: doc! {"_id": "a"}, bytes: 20 },
        MongoPreparedOp::Replace { event_idx: 1, key: Bson::String("b".into()), doc: doc! {"_id": "b"}, bytes: 30 },
    ];
    let reply = doc! {
        "ok": 1,
        "n": 1,
        "writeErrors": [
            { "index": 1i32, "code": 11000i32, "errmsg": "E11000 dup" }
        ]
    };
    let mut dirty = Vec::new();
    let (ok_rows, ok_bytes) =
        process_mongo_batch_cmd_reply("update", &reply, &run, &events, true, &mut dirty).unwrap();
    assert_eq!(ok_rows, 1);
    assert_eq!(ok_bytes, 20);
    assert_eq!(dirty.len(), 1);
    assert_eq!(dirty[0].0.get("_id"), Some(&CellValue::String("b".into())));

    // CONN-P1-7: list_resources("_default") falls back to "admin" when ds.database is empty
    let ds_empty_db = DataSourceSpec {
        id: 8,
        name: "mongo_empty_db".into(),
        engine_type: EngineType::Mongodb,
        protocol: None,
        host: "127.0.0.1".into(),
        port: 27017,
        http_port: None,
        username: String::new(),
        password: String::new(),
        database: String::new(),
        verify_ssl: false,
        extra_config: BTreeMap::new(),
    };
    let conn = MongoDbConnector::new(&ds_empty_db, &EffectiveAdvancedParams::default()).unwrap();
    assert_eq!(conn.resolve_db_name("_default"), "admin");
    assert_eq!(conn.resolve_db_name(""), "admin");
    assert_eq!(conn.resolve_db_name("sales"), "sales");
}

#[test]
fn mongodb_host_list_srv_uri_filter_doc_and_default_db_work() {
    assert_eq!(format_mongo_host_list("", 27017), "127.0.0.1:27017");
    assert_eq!(format_mongo_host_list("[::1]", 27017), "[::1]:27017");
    assert_eq!(format_mongo_host_list("[::1]:27018", 27017), "[::1]:27018");
    assert_eq!(format_mongo_host_list("::1", 27017), "[::1]:27017");

    // mongodb+srv keeps bare hostname (no port) and adds tlsAllowInvalidCertificates when verify_ssl=false
    let ds_srv = DataSourceSpec {
        id: 9,
        name: "mongo_srv".into(),
        engine_type: EngineType::Mongodb,
        protocol: Some("mongodb+srv".into()),
        host: "cluster0.example.net".into(),
        port: 27017,
        http_port: None,
        username: "app".into(),
        password: "sec".into(),
        database: "prod_db".into(),
        verify_ssl: false,
        extra_config: BTreeMap::new(),
    };
    let conn_srv = MongoDbConnector::new(&ds_srv, &EffectiveAdvancedParams::default()).unwrap();
    assert_eq!(
        conn_srv.build_connection_uri(),
        "mongodb+srv://app:sec@cluster0.example.net/prod_db?tlsAllowInvalidCertificates=true"
    );
    assert_eq!(conn_srv.resolve_db_name("_default"), "prod_db");

    // parse_filter_doc handles empty, valid object, non-object, and malformed JSON
    assert_eq!(parse_filter_doc(None).unwrap(), doc! {});
    assert_eq!(parse_filter_doc(Some("   ")).unwrap(), doc! {});
    let parsed = parse_filter_doc(Some(r#"{"status":"active","cnt":5}"#)).unwrap();
    assert_eq!(parsed.get_str("status").unwrap(), "active");
    assert_eq!(parsed.get_i64("cnt").unwrap(), 5);
    assert!(parse_filter_doc(Some("[1, 2]")).is_err());
    assert!(parse_filter_doc(Some("{invalid")).is_err());
}

#[test]
fn mongodb_batch_reply_errors_split_limits_and_hello_fingerprint_branches() {
    let events = vec![
        (
            DmlOp::Insert,
            RowRecord {
                columns: vec!["_id".into()],
                values: vec![CellValue::String("a".into())],
            },
        ),
        (
            DmlOp::Insert,
            RowRecord {
                columns: vec!["_id".into()],
                values: vec![CellValue::String("b".into())],
            },
        ),
    ];
    let run = vec![
        MongoPreparedOp::Replace {
            event_idx: 0,
            key: Bson::String("a".into()),
            doc: doc! { "_id": "a" },
            bytes: 20,
        },
        MongoPreparedOp::Replace {
            event_idx: 1,
            key: Bson::String("b".into()),
            doc: doc! { "_id": "b" },
            bytes: 30,
        },
    ];

    // Clean reply succeeds with full row/byte counts
    let mut dirty = Vec::new();
    let (ok_r, ok_b) =
        process_mongo_batch_cmd_reply("update", &doc! { "ok": 1 }, &run, &events, true, &mut dirty)
            .unwrap();
    assert_eq!((ok_r, ok_b), (2, 50));
    assert!(dirty.is_empty());

    // writeConcernError always fails
    let wce_reply = doc! { "ok": 1, "writeConcernError": { "code": 64, "errmsg": "wtimeout" } };
    assert!(
        process_mongo_batch_cmd_reply("update", &wce_reply, &run, &events, true, &mut dirty)
            .is_err()
    );

    // Dirty error with isolate_dirty=false fails
    let dup_reply = doc! {
        "ok": 1,
        "writeErrors": [{ "index": 0i32, "code": 11000i32, "errmsg": "dup" }]
    };
    assert!(
        process_mongo_batch_cmd_reply("update", &dup_reply, &run, &events, false, &mut dirty)
            .is_err()
    );

    // Non-dirty error code (50 = MaxTimeMSExpired) fails even when isolate_dirty=true
    let transient_reply = doc! {
        "ok": 1,
        "writeErrors": [{ "index": 0i32, "code": 50i32, "errmsg": "timeout" }]
    };
    assert!(process_mongo_batch_cmd_reply(
        "update",
        &transient_reply,
        &run,
        &events,
        true,
        &mut dirty
    )
    .is_err());

    // split_mongo_prepared_ops respects max_ops and max_bytes for keyless Inserts
    let ins_ops = vec![
        MongoPreparedOp::Insert { event_idx: 0, doc: doc! {"v": 1}, bytes: 60 },
        MongoPreparedOp::Insert { event_idx: 1, doc: doc! {"v": 2}, bytes: 60 },
        MongoPreparedOp::Insert { event_idx: 2, doc: doc! {"v": 3}, bytes: 20 },
    ];
    let by_bytes = split_mongo_prepared_ops(ins_ops, 100, 100);
    assert_eq!(by_bytes.len(), 2);
    assert_eq!(by_bytes[0].len(), 1);
    assert_eq!(by_bytes[1].len(), 2);

    // format_mongo_hello_fingerprint standalone / rs-without-hosts / empty
    assert_eq!(
        format_mongo_hello_fingerprint(&doc! { "me": "Node1:27017" }),
        Some("mongo:me=node1:27017".to_string())
    );
    assert_eq!(
        format_mongo_hello_fingerprint(&doc! { "setName": "rs1", "me": "m1:27017" }),
        Some("mongo:rs=rs1|me=m1:27017".to_string())
    );
    assert_eq!(
        format_mongo_hello_fingerprint(&doc! { "hosts": ["h2:27017", "h1:27017"] }),
        Some("mongo:hosts=h1:27017,h2:27017".to_string())
    );
    assert_eq!(format_mongo_hello_fingerprint(&doc! {}), None);
}

#[test]
fn mongodb_change_stream_op_matrix_and_doc_to_row_projection_work() {
    let res = ResourceId::new("crm", "orders");

    let mut dirty_cfg = BTreeMap::new();
    dirty_cfg.insert("missing_update_lookup_policy".into(), serde_json::json!("dirty"));
    assert_eq!(
        parse_missing_update_lookup_policy(&dirty_cfg),
        MissingUpdateLookupPolicy::Dirty
    );

    // Insert happy path & missing full_document
    let ins = map_change_stream_event_with_policy(
        &OperationType::Insert,
        &res,
        Some(doc! { "_id": "1", "amt": 10i64 }),
        None,
        false,
        1234,
        MissingUpdateLookupPolicy::Skip,
    )
    .unwrap()
    .unwrap();
    assert!(matches!(ins, StreamMessage::Change(ev) if ev.op == DmlOp::Insert));

    let ins_missing = map_change_stream_event_with_policy(
        &OperationType::Insert,
        &res,
        None,
        Some(doc! { "_id": "1" }),
        false,
        1234,
        MissingUpdateLookupPolicy::Skip,
    )
    .unwrap()
    .unwrap();
    assert!(matches!(ins_missing, StreamMessage::Dirty { .. }));

    // Delete happy path & missing document_key
    let del = map_change_stream_event_with_policy(
        &OperationType::Delete,
        &res,
        None,
        Some(doc! { "_id": "1" }),
        false,
        1234,
        MissingUpdateLookupPolicy::Skip,
    )
    .unwrap()
    .unwrap();
    assert!(matches!(del, StreamMessage::Change(ev) if ev.op == DmlOp::Delete));

    let del_missing = map_change_stream_event_with_policy(
        &OperationType::Delete,
        &res,
        None,
        None,
        false,
        1234,
        MissingUpdateLookupPolicy::Skip,
    )
    .unwrap()
    .unwrap();
    assert!(matches!(del_missing, StreamMessage::Dirty { .. }));

    // doc_to_row with empty columns returns all fields; missing requested col yields Null
    let d = doc! { "_id": "k1", "x": 42i32 };
    let all = doc_to_row(&d, &[]);
    assert_eq!(all.columns.len(), 2);
    assert_eq!(all.get("x"), Some(&CellValue::Int(42)));
    let projected = doc_to_row(&d, &["_id".into(), "missing".into()]);
    assert_eq!(projected.get("missing"), Some(&CellValue::Null));
}

#[test]
fn mongodb_pre_snapshot_operation_time_anchor_roundtrips_and_rejects_invalid_offsets() {
    use crate::cdc::{
        encode_mongo_operation_time_anchor, extract_mongo_operation_time,
        parse_mongo_initial_offset, MongoStartPosition,
    };

    let ts = mongodb::bson::Timestamp {
        time: 1_765_000_123,
        increment: 7,
    };
    let hello_reply = doc! { "ok": 1, "operationTime": ts };
    assert_eq!(extract_mongo_operation_time(&hello_reply), Some(ts));

    let cluster_reply = doc! { "ok": 1, "$clusterTime": { "clusterTime": ts } };
    assert_eq!(extract_mongo_operation_time(&cluster_reply), Some(ts));
    assert_eq!(extract_mongo_operation_time(&doc! { "ok": 1 }), None);

    let anchor_json = encode_mongo_operation_time_anchor(ts);
    match parse_mongo_initial_offset(Some(anchor_json)).unwrap() {
        MongoStartPosition::OperationTime(parsed) => {
            assert_eq!(parsed.time, 1_765_000_123);
            assert_eq!(parsed.increment, 7);
        }
        other => panic!("expected OperationTime, got {:?}", other),
    }

    assert!(matches!(
        parse_mongo_initial_offset(None).unwrap(),
        MongoStartPosition::None
    ));
    let invalid = serde_json::json!({ "bogus": 123 });
    let err = parse_mongo_initial_offset(Some(invalid)).unwrap_err();
    assert!(err.to_string().contains("FATAL_POLICY_ERROR"));

    let bad_optime = serde_json::json!({ "__rustcdc_anchor_kind": "operation_time", "time": "bad" });
    assert!(parse_mongo_initial_offset(Some(bad_optime))
        .unwrap_err()
        .to_string()
        .contains("FATAL_POLICY_ERROR"));

    let valid_token = serde_json::json!({ "_data": "8265432100000000012B022C0100296E5A1004" });
    assert!(matches!(
        parse_mongo_initial_offset(Some(valid_token)).unwrap(),
        MongoStartPosition::ResumeToken(_)
    ));
}

#[test]
fn mongodb_nested_schema_flattening_and_dot_path_row_doc_roundtrip() {
    let sample = doc! {
        "_id": "u1",
        "user": {
            "name": "Alice",
            "profile": { "city": "Shenzhen", "level": 5i32 }
        }
    };
    let types = infer_mongo_field_types(std::slice::from_ref(&sample));
    assert_eq!(types.get("user").map(String::as_str), Some("object"));
    assert_eq!(types.get("user.name").map(String::as_str), Some("string"));
    assert_eq!(types.get("user.profile.city").map(String::as_str), Some("string"));
    assert_eq!(types.get("user.profile.level").map(String::as_str), Some("int"));

    let projected = doc_to_row(
        &sample,
        &[
            "_id".into(),
            "user.name".into(),
            "user.profile.city".into(),
            "user.profile.level".into(),
        ],
    );
    assert_eq!(projected.get("user.name"), Some(&CellValue::String("Alice".into())));
    assert_eq!(
        projected.get("user.profile.city"),
        Some(&CellValue::String("Shenzhen".into()))
    );
    assert_eq!(projected.get("user.profile.level"), Some(&CellValue::Int(5)));

    // Writing dotted columns back reconstructs nested BSON objects
    let rebuilt = row_to_doc(&projected).unwrap();
    let user_doc = rebuilt.get_document("user").unwrap();
    assert_eq!(user_doc.get_str("name").unwrap(), "Alice");
    assert_eq!(
        user_doc.get_document("profile").unwrap().get_str("city").unwrap(),
        "Shenzhen"
    );
}

#[test]
fn mongodb_parallel_splits_build_gapless_half_open_ranges_and_merge_user_filter() {
    use crate::source::{
        build_mongo_range_splits, build_mongo_split_query, pick_evenly_spaced_points,
        MongoSplitSpec,
    };
    use mongodb::bson::{oid::ObjectId, Bson};

    let sample: Vec<Bson> = (1..=100).map(Bson::Int64).collect();
    let pts = pick_evenly_spaced_points(&sample, 3);
    assert_eq!(pts.len(), 3);

    let res = ResourceId::new("app", "orders");
    let p0 = Bson::ObjectId(ObjectId::parse_str("650000000000000000000001").unwrap());
    let p1 = Bson::ObjectId(ObjectId::parse_str("650000000000000000000002").unwrap());

    // M-1 (indexed `_id` / splitVector): uses .hint({ _id: 1 }) + .min / .max, keeping user filter clean
    let indexed_splits = build_mongo_range_splits(
        &res,
        Some(r#"{"status":"paid"}"#),
        "_id",
        vec![p0.clone(), p1.clone()],
        Some(3000),
        true,
    )
    .unwrap();
    assert_eq!(indexed_splits.len(), 3);

    let s0: MongoSplitSpec = serde_json::from_value(indexed_splits[0].spec.clone()).unwrap();
    assert!(s0.use_index_bounds);
    let q0 = build_mongo_split_query(&s0).unwrap();
    assert_eq!(q0.filter, doc! { "status": "paid" });
    assert_eq!(q0.hint, Some(doc! { "_id": 1i32 }));
    assert!(q0.min.is_none());
    assert_eq!(q0.max, Some(doc! { "_id": p0.clone() }));

    let s1: MongoSplitSpec = serde_json::from_value(indexed_splits[1].spec.clone()).unwrap();
    let q1 = build_mongo_split_query(&s1).unwrap();
    assert_eq!(q1.hint, Some(doc! { "_id": 1i32 }));
    assert_eq!(q1.min, Some(doc! { "_id": p0.clone() }));
    assert_eq!(q1.max, Some(doc! { "_id": p1.clone() }));

    let s2: MongoSplitSpec = serde_json::from_value(indexed_splits[2].spec.clone()).unwrap();
    let q2 = build_mongo_split_query(&s2).unwrap();
    assert_eq!(q2.hint, Some(doc! { "_id": 1i32 }));
    assert_eq!(q2.min, Some(doc! { "_id": p1.clone() }));
    assert!(q2.max.is_none());

    // M-1 (unindexed $sample split on nested dotted path): uses $expr with $literal bounds (no type bracketing)
    let unindexed_splits = build_mongo_range_splits(
        &res,
        Some(r#"{"status":"paid"}"#),
        "user.score",
        vec![Bson::String("$a".into()), Bson::Int64(100)],
        Some(3000),
        false,
    )
    .unwrap();
    assert_eq!(unindexed_splits.len(), 3);

    let u0: MongoSplitSpec = serde_json::from_value(unindexed_splits[0].spec.clone()).unwrap();
    assert!(!u0.use_index_bounds);
    let uq0 = build_mongo_split_query(&u0).unwrap();
    assert!(uq0.hint.is_none() && uq0.min.is_none() && uq0.max.is_none());
    let and0 = uq0.filter.get_array("$and").unwrap();
    assert_eq!(and0.len(), 2);
    let expr0 = and0[1].as_document().unwrap().get_document("$expr").unwrap();
    let lt0 = expr0.get_array("$lt").unwrap();
    assert_eq!(lt0[0], Bson::String("$user.score".into()));
    assert_eq!(lt0[1], Bson::Document(doc! { "$literal": "$a" }));

    let u1: MongoSplitSpec = serde_json::from_value(unindexed_splits[1].spec.clone()).unwrap();
    let uq1 = build_mongo_split_query(&u1).unwrap();
    let expr1 = uq1.filter.get_array("$and").unwrap()[1]
        .as_document()
        .unwrap()
        .get_document("$expr")
        .unwrap();
    let expr1_and = expr1.get_array("$and").unwrap();
    assert_eq!(expr1_and.len(), 2);
    assert!(expr1_and[0].as_document().unwrap().contains_key("$gte"));
    assert!(expr1_and[1].as_document().unwrap().contains_key("$lt"));

    let u2: MongoSplitSpec = serde_json::from_value(unindexed_splits[2].spec.clone()).unwrap();
    let uq2 = build_mongo_split_query(&u2).unwrap();
    let expr2 = uq2.filter.get_array("$and").unwrap()[1]
        .as_document()
        .unwrap()
        .get_document("$expr")
        .unwrap();
    assert!(expr2.contains_key("$gte") && !expr2.contains_key("$lt"));

    // Nested dotted path extraction works for $sample documents
    let nested_doc = doc! { "_id": 1, "user": { "score": 42i64 } };
    assert_eq!(get_bson_path(&nested_doc, "user.score"), Some(&Bson::Int64(42)));
}

#[test]
fn mongodb_m2_m3_m4_m5_m6_regression_fixes() {
    use crate::bson_conv::{
        prepare_mongo_write_doc_with_schema, resolve_mongo_uuid_subtype, row_to_doc_with_schema,
    };
    use crate::cdc::{
        extract_change_stream_event_ts_ms, map_change_stream_event_with_timestamps,
        parse_mongo_initial_offset,
    };
    use crate::sink::is_mongo_bulk_write_isolatable;
    use mongodb::bson::spec::BinarySubtype;
    use mongodb::bson::{Binary, DateTime as BsonDateTime, Timestamp};

    // M-2: BulkWrite dirty-isolation MUST NOT swallow top-level fatal error on Error::source
    let mut bw_err = mongodb::error::BulkWriteError::default();
    let we: mongodb::error::WriteError = serde_json::from_value(serde_json::json!({
        "code": 11000,
        "errmsg": "E11000 duplicate key"
    }))
    .unwrap();
    bw_err.write_errors.insert(0, we);
    assert!(is_mongo_bulk_write_isolatable(&bw_err, false));
    assert!(
        !is_mongo_bulk_write_isolatable(&bw_err, true),
        "BulkWrite with top-level source error must NEVER be isolated as dirty"
    );

    // M-3: Schema-guided RFC3339 -> Bson::DateTime and 16-byte/canonical UUID -> BinarySubtype::Uuid
    let uuid_bytes: Vec<u8> = vec![
        0x55, 0x0e, 0x84, 0x00, 0xe2, 0x9b, 0x41, 0xd4, 0xa7, 0x16, 0x44, 0x66, 0x55, 0x44, 0x00,
        0x00,
    ];
    let uuid_str = "550e8400-e29b-41d4-a716-446655440000";
    let inferred = infer_mongo_field_types(&[doc! {
        "_id": Binary { subtype: BinarySubtype::Uuid, bytes: uuid_bytes.clone() },
        "created_at": BsonDateTime::from_millis(1_700_000_000_123),
        "raw": Binary { subtype: BinarySubtype::Generic, bytes: vec![1, 2, 3] },
    }]);
    assert_eq!(inferred.get("_id").map(String::as_str), Some("uuid"));
    assert_eq!(inferred.get("created_at").map(String::as_str), Some("date"));
    assert_eq!(inferred.get("raw").map(String::as_str), Some("binData"));

    let target_schema = TableSchema {
        database: "app".into(),
        table: "events".into(),
        columns: vec![
            ColumnSchema::from_raw_type("_id", "uuid"),
            ColumnSchema::from_raw_type("created_at", "date"),
            ColumnSchema::from_raw_type("trace_id", "binData"),
            ColumnSchema::from_raw_type("raw_blob", "binData"),
        ],
        primary_keys: vec!["_id".into()],
        unique_keys: vec![],
        comment: None,
        table_model: Some("MONGODB".into()),
    };
    let row = RowRecord {
        columns: vec![
            "_id".into(),
            "created_at".into(),
            "trace_id".into(),
            "raw_blob".into(),
        ],
        values: vec![
            CellValue::Bytes(uuid_bytes.clone()),
            CellValue::String("2023-11-14T22:13:20.123Z".into()),
            CellValue::String(uuid_str.into()),
            CellValue::Bytes(vec![1, 2, 3]),
        ],
    };
    let (doc_guided, key_guided) = prepare_mongo_write_doc_with_schema(
        &row,
        &["_id".into()],
        false,
        Some(&target_schema),
        BinarySubtype::Uuid,
    )
    .unwrap();
    assert_eq!(
        key_guided,
        Some(Bson::Binary(Binary {
            subtype: BinarySubtype::Uuid,
            bytes: uuid_bytes.clone()
        }))
    );
    assert_eq!(
        doc_guided.get("created_at"),
        Some(&Bson::DateTime(BsonDateTime::from_millis(1_700_000_000_123)))
    );
    assert_eq!(
        doc_guided.get("trace_id"),
        Some(&Bson::Binary(Binary {
            subtype: BinarySubtype::Uuid,
            bytes: uuid_bytes.clone()
        }))
    );
    assert_eq!(
        doc_guided.get("raw_blob"),
        Some(&Bson::Binary(Binary {
            subtype: BinarySubtype::Generic,
            bytes: vec![1, 2, 3]
        }))
    );

    let mut cfg_legacy = BTreeMap::new();
    cfg_legacy.insert("uuid_subtype".into(), serde_json::json!("uuid_old"));
    assert_eq!(resolve_mongo_uuid_subtype(&cfg_legacy), BinarySubtype::UuidOld);
    let doc_legacy =
        row_to_doc_with_schema(&row, Some(&target_schema), BinarySubtype::UuidOld).unwrap();
    assert_eq!(
        doc_legacy.get("trace_id"),
        Some(&Bson::Binary(Binary {
            subtype: BinarySubtype::UuidOld,
            bytes: uuid_bytes
        }))
    );

    // M-4: Skip Null dotted children when parent is Null or absent, and merge Bson::Document without clobbering
    let null_parent_row = RowRecord {
        columns: vec![
            "_id".into(),
            "user".into(),
            "user.age".into(),
            "missing_parent.city".into(),
        ],
        values: vec![
            CellValue::String("u2".into()),
            CellValue::Null,
            CellValue::Null,
            CellValue::Null,
        ],
    };
    let null_parent_doc = row_to_doc(&null_parent_row).unwrap();
    assert_eq!(null_parent_doc.get("user"), Some(&Bson::Null));
    assert!(!null_parent_doc.contains_key("missing_parent"));

    let mut parent_map = BTreeMap::new();
    parent_map.insert("name".into(), CellValue::String("Alice".into()));
    let merge_row = RowRecord {
        columns: vec!["user.age".into(), "user".into()],
        values: vec![CellValue::Int(30), CellValue::Map(parent_map)],
    };
    let merged_doc = row_to_doc(&merge_row).unwrap();
    let user_sub = merged_doc.get_document("user").unwrap();
    assert_eq!(user_sub.get_i64("age").unwrap(), 30);
    assert_eq!(user_sub.get_str("name").unwrap(), "Alice");

    // M-5: Non-object JSON initial offsets MUST be rejected with FATAL_POLICY_ERROR
    for bad in [
        serde_json::json!("raw-string"),
        serde_json::json!(12345),
        serde_json::json!([1, 2, 3]),
        serde_json::json!(true),
    ] {
        let err = parse_mongo_initial_offset(Some(bad)).unwrap_err();
        assert!(
            err.to_string().contains("FATAL_POLICY_ERROR"),
            "expected FATAL_POLICY_ERROR for non-object offset, got: {}",
            err
        );
    }

    // M-6: event_ts_ms uses wall_time -> cluster_time -> fallback, passed separately from read_ts_ms
    let wt = BsonDateTime::from_millis(1_700_000_005_678);
    let ct = Timestamp {
        time: 1_700_000_001,
        increment: 4,
    };
    assert_eq!(
        extract_change_stream_event_ts_ms(Some(wt), Some(ct), 9_999),
        1_700_000_005_678
    );
    assert_eq!(
        extract_change_stream_event_ts_ms(None, Some(ct), 9_999),
        1_700_000_001_000
    );
    assert_eq!(extract_change_stream_event_ts_ms(None, None, 9_999), 9_999);

    let res = ResourceId::new("crm", "orders");
    let msg = map_change_stream_event_with_timestamps(
        &OperationType::Insert,
        &res,
        Some(doc! { "_id": "o1", "amt": 50i64 }),
        None,
        false,
        1_700_000_001_000,
        1_700_000_009_000,
        MissingUpdateLookupPolicy::Skip,
    )
    .unwrap()
    .unwrap();
    match msg {
        StreamMessage::Change(ev) => {
            assert_eq!(ev.event_ts_ms, 1_700_000_001_000);
            assert_eq!(ev.read_ts_ms, 1_700_000_009_000);
        }
        other => panic!("expected Change event, got {:?}", other),
    }
}

#[test]
fn mongo_uri_override_and_exact_single_index_guard_work() {
    use crate::source::index_matches_single_asc_key;
    use std::collections::BTreeMap;

    let mut extra = BTreeMap::new();
    extra.insert(
        "mongo_uri".into(),
        serde_json::json!("mongodb+srv://u:p@cluster0.example.net/app?retryWrites=true"),
    );
    let ds = DataSourceSpec {
        id: 1,
        name: "m".into(),
        engine_type: EngineType::Mongodb,
        host: "127.0.0.1".into(),
        port: 27017,
        http_port: None,
        username: String::new(),
        password: String::new(),
        database: "app".into(),
        protocol: None,
        verify_ssl: false,
        extra_config: extra,
    };
    let conn = MongoDbConnector::new(&ds, &EffectiveAdvancedParams::default()).unwrap();
    assert_eq!(
        conn.build_connection_uri(),
        "mongodb+srv://u:p@cluster0.example.net/app?retryWrites=true"
    );

    assert!(index_matches_single_asc_key(&doc! { "user_id": 1 }, "user_id"));
    assert!(!index_matches_single_asc_key(&doc! { "user_id": -1 }, "user_id"));
    assert!(!index_matches_single_asc_key(
        &doc! { "user_id": 1, "created_at": 1 },
        "user_id"
    ));
}

#[test]
fn review2_mongo_datetime_retryable_reply_and_id_field_override() {
    use std::collections::BTreeMap;

    let ts_schema = TableSchema {
        database: "ods".into(),
        table: "orders".into(),
        columns: vec![
            ColumnSchema::from_raw_type("id", "bigint"),
            ColumnSchema::from_raw_type("created_at", "datetime(3)"),
            ColumnSchema::from_raw_type("biz_date", "date"),
        ],
        primary_keys: vec!["id".into()],
        unique_keys: vec![],
        comment: None,
        table_model: None,
    };
    let row = RowRecord {
        columns: vec!["id".into(), "created_at".into(), "biz_date".into()],
        values: vec![
            CellValue::Int(1),
            CellValue::String("2026-01-02 03:04:05.678".into()),
            CellValue::String("2026-01-02".into()),
        ],
    };
    let (doc, _) = prepare_mongo_write_doc_with_schema(
        &row,
        &["id".into()],
        false,
        Some(&ts_schema),
        mongodb::bson::spec::BinarySubtype::Uuid,
    )
    .unwrap();
    assert!(
        matches!(doc.get("created_at"), Some(Bson::DateTime(_))),
        "datetime(3) column should serialize as Bson::DateTime, got: {:?}",
        doc.get("created_at")
    );
    assert!(
        matches!(doc.get("biz_date"), Some(Bson::DateTime(_))),
        "date column should serialize as Bson::DateTime, got: {:?}",
        doc.get("biz_date")
    );

    assert!(crate::sink::is_mongo_reply_retryable(
        &doc! { "ok": 1, "writeConcernError": { "code": 10107i32, "errmsg": "not primary" } }
    ));
    assert!(crate::sink::is_mongo_reply_retryable(
        &doc! { "ok": 1, "writeErrors": [{ "index": 0i32, "code": 189i32, "errmsg": "PrimarySteppedDown" }] }
    ));
    assert!(!crate::sink::is_mongo_reply_retryable(
        &doc! { "ok": 1, "writeErrors": [{ "index": 0i32, "code": 11000i32, "errmsg": "dup" }] }
    ));

    let extra = BTreeMap::from([("id_field".to_string(), serde_json::json!("tenant_id,order_id"))]);
    assert_eq!(
        crate::sink::resolve_mongo_primary_keys(&extra, Some(&ts_schema)),
        vec!["tenant_id", "order_id"]
    );
}

#[test]
fn mongo_nested_json_schema_16b_generic_binary_and_write_error_index_validation() {
    use crate::bson_conv::cell_to_bson_with_schema;
    use mongodb::bson::spec::BinarySubtype;
    use mongodb::bson::{Binary, Bson, DateTime as BsonDateTime};
    use rustcdc_schema::{ColumnSchema, TableSchema};

    let uuid_bytes: Vec<u8> = vec![
        0x55, 0x0e, 0x84, 0x00, 0xe2, 0x9b, 0x41, 0xd4, 0xa7, 0x16, 0x44, 0x66, 0x55, 0x44, 0x00,
        0x00,
    ];
    let uuid_str = "550e8400-e29b-41d4-a716-446655440000";

    let schema = TableSchema {
        database: "app".into(),
        table: "events".into(),
        columns: vec![
            ColumnSchema::from_raw_type("meta.created_at", "date"),
            ColumnSchema::from_raw_type("meta.trace_id", "uuid"),
            ColumnSchema::from_raw_type("md5_digest", "binData"),
            ColumnSchema::from_raw_type("raw16", "binary"),
            ColumnSchema::from_raw_type("entity_uuid", "uuid"),
        ],
        primary_keys: vec![],
        unique_keys: vec![],
        comment: None,
        table_model: Some("MONGODB".into()),
    };

    // 1. CellValue::Json(Object) must recurse with dotted schema paths
    let nested_json = CellValue::Json(serde_json::json!({
        "created_at": "2023-11-14T22:13:20.123Z",
        "trace_id": uuid_str,
    }));
    let bson_nested =
        cell_to_bson_with_schema(&nested_json, "meta", Some(&schema), BinarySubtype::Uuid)
            .unwrap();
    let nested_doc = bson_nested.as_document().expect("expected BSON document");
    assert_eq!(
        nested_doc.get("created_at"),
        Some(&Bson::DateTime(BsonDateTime::from_millis(1_700_000_000_123)))
    );
    assert_eq!(
        nested_doc.get("trace_id"),
        Some(&Bson::Binary(Binary {
            subtype: BinarySubtype::Uuid,
            bytes: uuid_bytes.clone(),
        }))
    );

    // 2. 16-byte raw Bytes into binData/binary stays Generic; uuid target uses uuid_subtype
    let md5_bson = cell_to_bson_with_schema(
        &CellValue::Bytes(uuid_bytes.clone()),
        "md5_digest",
        Some(&schema),
        BinarySubtype::Uuid,
    )
    .unwrap();
    assert_eq!(
        md5_bson,
        Bson::Binary(Binary {
            subtype: BinarySubtype::Generic,
            bytes: uuid_bytes.clone(),
        })
    );
    let raw16_bson = cell_to_bson_with_schema(
        &CellValue::Bytes(uuid_bytes.clone()),
        "raw16",
        Some(&schema),
        BinarySubtype::Uuid,
    )
    .unwrap();
    assert_eq!(
        raw16_bson,
        Bson::Binary(Binary {
            subtype: BinarySubtype::Generic,
            bytes: uuid_bytes.clone(),
        })
    );
    let uuid_bson = cell_to_bson_with_schema(
        &CellValue::Bytes(uuid_bytes.clone()),
        "entity_uuid",
        Some(&schema),
        BinarySubtype::Uuid,
    )
    .unwrap();
    assert_eq!(
        uuid_bson,
        Bson::Binary(Binary {
            subtype: BinarySubtype::Uuid,
            bytes: uuid_bytes,
        })
    );

    // 3. Invalid / missing / out-of-bounds writeErrors[].index must fail fast (never count as success)
    let events = vec![(
        DmlOp::Insert,
        RowRecord {
            columns: vec!["_id".into()],
            values: vec![CellValue::Int(1)],
        },
    )];
    let run = vec![MongoPreparedOp::Insert {
        event_idx: 0,
        doc: doc! { "_id": 1i64 },
        bytes: 16,
    }];

    for bad_reply in [
        doc! { "ok": 1, "writeErrors": [{ "code": 11000i32, "errmsg": "missing index" }] },
        doc! { "ok": 1, "writeErrors": [{ "index": -1i32, "code": 11000i32, "errmsg": "neg index" }] },
        doc! { "ok": 1, "writeErrors": [{ "index": 5i32, "code": 11000i32, "errmsg": "oob index" }] },
    ] {
        let mut dirty = Vec::new();
        assert!(
            process_mongo_batch_cmd_reply("insert", &bad_reply, &run, &events, true, &mut dirty)
                .is_err(),
            "malformed writeError index must fail fast: {:?}",
            bad_reply
        );
    }

    // Int64 index should work cleanly
    let mut dirty_i64 = Vec::new();
    let i64_reply = doc! { "ok": 1, "writeErrors": [{ "index": 0i64, "code": 11000i32, "errmsg": "dup" }] };
    let (ok_r, ok_b) =
        process_mongo_batch_cmd_reply("insert", &i64_reply, &run, &events, true, &mut dirty_i64)
            .unwrap();
    assert_eq!((ok_r, ok_b), (0, 0));
    assert_eq!(dirty_i64.len(), 1);
}
