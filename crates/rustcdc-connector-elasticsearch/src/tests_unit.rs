use crate::client::{es_supports_pit_slice, parse_es_u64_config, ElasticsearchConnector};
use crate::mapping::{extract_nested_path, flatten_es_properties};
use crate::sink::{build_es_doc_id, is_es_retryable_status, split_bulk_items, BulkPendingItem};
use crate::stream::{
    build_es_stream_query, build_es_watermark_range_query, classify_es_watermark_kind, es_wm_cmp,
    is_es_missing_sort_sentinel, parse_es_initial_offsets, truncate_persisted_sort, EsSeenTracker,
    EsWatermarkKind,
};
use serde_json::{Map, Value as JsonValue};
use std::collections::BTreeMap;
use rustcdc_protocol::{CellValue, RowRecord};

#[test]
fn es_watermark_range_query_uses_gte_and_epoch_millis_for_integer_date_watermarks() {
    let now_ns = 1_700_000_010_000_000_000i64;
    let q = build_es_watermark_range_query(
        "@timestamp",
        Some(&serde_json::json!(1_700_000_000_000i64)),
        EsWatermarkKind::DateMillis,
        0,
        0,
        now_ns,
    )
    .unwrap();
    assert_eq!(q["range"]["@timestamp"]["gte"], serde_json::json!(1_700_000_000_000i64));
    assert_eq!(q["range"]["@timestamp"]["format"], serde_json::json!("epoch_millis"));

    // Lookback & refresh_delay apply cleanly to DateMillis
    let q_lb = build_es_watermark_range_query(
        "@timestamp",
        Some(&serde_json::json!(1_700_000_000_000i64)),
        EsWatermarkKind::DateMillis,
        5,
        3,
        now_ns,
    )
    .unwrap();
    assert_eq!(q_lb["range"]["@timestamp"]["gte"], serde_json::json!(1_699_999_995_000i64));
    assert_eq!(q_lb["range"]["@timestamp"]["lte"], serde_json::json!(1_700_000_007_000i64));
    assert_eq!(q_lb["range"]["@timestamp"]["format"], serde_json::json!("epoch_millis"));

    // date_nanos NEVER sends `"format": "epoch_millis"` and formats RFC3339 nanos accurately
    assert_eq!(classify_es_watermark_kind("date"), EsWatermarkKind::DateMillis);
    assert_eq!(classify_es_watermark_kind("date_nanos"), EsWatermarkKind::DateNanos);
    assert_eq!(classify_es_watermark_kind("date_range"), EsWatermarkKind::NonDate);
    let q_ns = build_es_watermark_range_query(
        "ts_ns",
        Some(&serde_json::json!(1_700_000_000_123_456_789i64)),
        EsWatermarkKind::DateNanos,
        2,
        1,
        now_ns,
    )
    .unwrap();
    assert_ne!(q_ns["range"]["ts_ns"]["format"], serde_json::json!("epoch_millis"));
    assert_eq!(q_ns["range"]["ts_ns"]["format"], serde_json::json!("strict_date_optional_time"));
    assert!(q_ns["range"]["ts_ns"]["gte"]
        .as_str()
        .unwrap()
        .ends_with(".123456789Z"));
    assert!(q_ns["range"]["ts_ns"]["lte"].as_str().unwrap().contains("2023-11-14"));

    let q_num = build_es_watermark_range_query(
        "seq_id",
        Some(&serde_json::json!(42i64)),
        EsWatermarkKind::NonDate,
        10,
        5,
        now_ns,
    )
    .unwrap();
    assert_eq!(q_num["range"]["seq_id"]["gte"], serde_json::json!(42i64));
    assert!(q_num["range"]["seq_id"].get("format").is_none());
    assert!(q_num["range"]["seq_id"].get("lte").is_none());

    // Stream query ALWAYS wraps exists(wm_field) inside bool.filter
    let sq_no_wm = build_es_stream_query("@timestamp", None, EsWatermarkKind::DateMillis, 0, 0, now_ns);
    assert_eq!(sq_no_wm["bool"]["filter"][0]["exists"]["field"], "@timestamp");
    assert_eq!(sq_no_wm["bool"]["filter"].as_array().unwrap().len(), 1);
    let sq_with_wm = build_es_stream_query(
        "@timestamp",
        Some(&serde_json::json!(1_700_000_000_000i64)),
        EsWatermarkKind::DateMillis,
        0,
        0,
        now_ns,
    );
    assert_eq!(sq_with_wm["bool"]["filter"][0]["exists"]["field"], "@timestamp");
    assert_eq!(
        sq_with_wm["bool"]["filter"][1]["range"]["@timestamp"]["gte"],
        serde_json::json!(1_700_000_000_000i64)
    );
    assert!(is_es_missing_sort_sentinel(&serde_json::json!(i64::MAX)));
    assert!(!is_es_missing_sort_sentinel(&serde_json::json!(1_700_000_000_000i64)));
}

#[test]
fn es_composite_id_escaping_pit_version_threshold_seen_cap_and_bulk_byte_split() {
    // EXT-P0-6 version threshold: PIT+slice requires >= 7.12
    assert!(!es_supports_pit_slice(7, 10));
    assert!(!es_supports_pit_slice(7, 11));
    assert!(es_supports_pit_slice(7, 12));
    assert!(es_supports_pit_slice(8, 0));

    // CONN-P1-5 composite _id escaping keeps single-PK intact and avoids delimiter collision
    let single_row = RowRecord {
        columns: vec!["id".into()],
        values: vec![CellValue::String("ord_100".into())],
    };
    assert_eq!(
        build_es_doc_id(&["id".into()], &single_row).as_deref(),
        Some("ord_100")
    );
    let comp_a = RowRecord {
        columns: vec!["a".into(), "b".into()],
        values: vec![CellValue::String("a_b".into()), CellValue::String("c".into())],
    };
    let comp_b = RowRecord {
        columns: vec!["a".into(), "b".into()],
        values: vec![CellValue::String("a".into()), CellValue::String("b_c".into())],
    };
    let id_a = build_es_doc_id(&["a".into(), "b".into()], &comp_a).unwrap();
    let id_b = build_es_doc_id(&["a".into(), "b".into()], &comp_b).unwrap();
    assert_ne!(id_a, id_b);
    assert_eq!(id_a, "a%5Fb_c");
    assert_eq!(id_b, "a_b%5Fc");

    // CONN-P1-5 EsSeenTracker caps memory, prunes expired buckets, and allows newer-wm updates
    let mut tracker = EsSeenTracker::new(3);
    tracker.insert("d1".into(), 100);
    tracker.insert("d2".into(), 100);
    tracker.insert("d3".into(), 200);
    assert_eq!(tracker.len(), 3);
    assert!(tracker.contains("d1", 100));
    assert!(!tracker.contains("d1", 250)); // updated doc with newer wm is NOT skipped
    tracker.insert("d4".into(), 300); // evicts oldest bucket (100)
    assert_eq!(tracker.len(), 3);
    tracker.prune_before(200);
    assert!(!tracker.contains("d1", 100));
    assert!(!tracker.contains("d2", 100));
    assert!(tracker.contains("d3", 200));
    assert!(tracker.contains("d4", 300));

    // CONN-P1-5 _bulk byte-size splitting avoids HTTP 413
    let items = vec![
        BulkPendingItem { event_idx: 0, doc_id: Some("1".into()), ndjson_chunk: "x".repeat(60) },
        BulkPendingItem { event_idx: 1, doc_id: Some("2".into()), ndjson_chunk: "y".repeat(60) },
        BulkPendingItem { event_idx: 2, doc_id: Some("3".into()), ndjson_chunk: "z".repeat(60) },
    ];
    let batches = split_bulk_items(items, 100);
    assert_eq!(batches.len(), 3);
    assert!(batches.iter().all(|b| b.len() == 1));
}

#[test]
fn es_query_mapping_and_row_extraction_pure_helpers() {
    // parse_filter_query: empty, JSON query, wrapped {"query": ...}, Lucene fallback, invalid JSON fallback
    assert_eq!(
        ElasticsearchConnector::parse_filter_query(None),
        serde_json::json!({"match_all": {}})
    );
    assert_eq!(
        ElasticsearchConnector::parse_filter_query(Some("   ")),
        serde_json::json!({"match_all": {}})
    );
    assert_eq!(
        ElasticsearchConnector::parse_filter_query(Some(r#"{"term":{"status":"ok"}}"#)),
        serde_json::json!({"term": {"status": "ok"}})
    );
    assert_eq!(
        ElasticsearchConnector::parse_filter_query(Some(r#"{"query":{"term":{"a":1}}}"#)),
        serde_json::json!({"term": {"a": 1}})
    );
    assert_eq!(
        ElasticsearchConnector::parse_filter_query(Some("status:active")),
        serde_json::json!({"query_string": {"query": "status:active"}})
    );
    assert_eq!(
        ElasticsearchConnector::parse_filter_query(Some("{broken-json")),
        serde_json::json!({"query_string": {"query": "{broken-json"}})
    );

    // extract_nested_path: direct dotted key precedence, nested lookup, missing path
    let src: Map<String, JsonValue> = serde_json::from_value(serde_json::json!({
        "a.b": "literal",
        "a": { "b": "nested" },
        "user": { "profile": { "age": 30 } }
    }))
    .unwrap();
    assert_eq!(
        extract_nested_path(&src, "a.b"),
        CellValue::String("literal".into())
    );
    assert_eq!(
        extract_nested_path(&src, "user.profile.age"),
        CellValue::Int(30)
    );
    assert_eq!(extract_nested_path(&src, "user.missing.age"), CellValue::Null);

    // hit_to_row: explicit columns (including _id, _index, missing) & empty columns
    let hit = serde_json::json!({
        "_id": "d1",
        "_index": "orders",
        "_source": { "amount": 10, "user": { "name": "Bob" } }
    });
    let projected = ElasticsearchConnector::hit_to_row(
        &hit,
        &["_id".into(), "_index".into(), "user.name".into(), "absent".into()],
    );
    assert_eq!(projected.get("_id"), Some(&CellValue::String("d1".into())));
    assert_eq!(projected.get("_index"), Some(&CellValue::String("orders".into())));
    assert_eq!(projected.get("user.name"), Some(&CellValue::String("Bob".into())));
    assert_eq!(projected.get("absent"), Some(&CellValue::Null));

    let no_src_hit = serde_json::json!({"_id": "d2", "_index": "orders"});
    let no_src_row =
        ElasticsearchConnector::hit_to_row(&no_src_hit, &["_id".into(), "amount".into()]);
    assert_eq!(no_src_row.get("_id"), Some(&CellValue::String("d2".into())));
    assert_eq!(no_src_row.get("amount"), Some(&CellValue::Null));

    // flatten_es_properties: nested object flattening, type=nested stops recursion, missing type defaults to text
    let props: Map<String, JsonValue> = serde_json::from_value(serde_json::json!({
        "user": { "properties": { "profile": { "properties": { "name": { "type": "keyword" } } } } },
        "tags": { "type": "nested", "properties": { "k": { "type": "keyword" } } },
        "untyped": {}
    }))
    .unwrap();
    let mut cols = Vec::new();
    flatten_es_properties("", &props, &mut cols);
    let names: Vec<(&str, &str)> = cols
        .iter()
        .map(|c| (c.name.as_str(), c.raw_column_type.as_str()))
        .collect();
    assert!(names.contains(&("user.profile.name", "keyword")));
    assert!(names.contains(&("tags", "nested")));
    assert!(names.contains(&("untyped", "text")));
    assert!(!names.iter().any(|(n, _)| *n == "tags.k"));
}

#[test]
fn es_offset_config_watermark_cmp_and_doc_id_pure_helpers() {
    // parse_es_initial_offsets: None, Null, legacy array, object, invalid root/entry
    assert!(parse_es_initial_offsets(None).unwrap().is_empty());
    assert!(parse_es_initial_offsets(Some(JsonValue::Null)).unwrap().is_empty());
    let parsed = parse_es_initial_offsets(Some(serde_json::json!({
        "legacy_idx": [1000, "id1"],
        "modern_idx": { "last_sort": [2000], "last_wm": 2000, "boundary_ids": ["b1"] }
    })))
    .unwrap();
    assert_eq!(parsed["legacy_idx"].last_wm, Some(serde_json::json!(1000)));
    assert_eq!(parsed["legacy_idx"].last_sort, vec![serde_json::json!(1000), serde_json::json!("id1")]);
    assert_eq!(parsed["modern_idx"].boundary_ids, vec!["b1".to_string()]);

    assert!(parse_es_initial_offsets(Some(serde_json::json!("bad")))
        .unwrap_err()
        .to_string()
        .contains("FATAL_POLICY_ERROR"));
    assert!(parse_es_initial_offsets(Some(serde_json::json!({"idx": 123})))
        .unwrap_err()
        .to_string()
        .contains("FATAL_POLICY_ERROR"));

    // parse_es_u64_config
    let mut extra = BTreeMap::new();
    extra.insert("u".into(), serde_json::json!(42));
    extra.insert("neg".into(), serde_json::json!(-5));
    extra.insert("str_ok".into(), serde_json::json!(" 99 "));
    extra.insert("str_bad".into(), serde_json::json!("abc"));
    assert_eq!(parse_es_u64_config(&extra, "u"), Some(42));
    assert_eq!(parse_es_u64_config(&extra, "neg"), None);
    assert_eq!(parse_es_u64_config(&extra, "str_ok"), Some(99));
    assert_eq!(parse_es_u64_config(&extra, "str_bad"), None);
    assert_eq!(parse_es_u64_config(&extra, "missing"), None);

    // es_wm_cmp
    assert_eq!(
        es_wm_cmp(&serde_json::json!(10), &serde_json::json!(20)),
        Some(std::cmp::Ordering::Less)
    );
    assert_eq!(
        es_wm_cmp(&serde_json::json!(2.5), &serde_json::json!(1.5)),
        Some(std::cmp::Ordering::Greater)
    );
    assert_eq!(
        es_wm_cmp(
            &serde_json::json!("2026-01-01T08:00:00+08:00"),
            &serde_json::json!("2026-01-01T00:00:00Z")
        ),
        Some(std::cmp::Ordering::Equal)
    );
    assert_eq!(
        es_wm_cmp(&serde_json::json!("abc"), &serde_json::json!("abd")),
        Some(std::cmp::Ordering::Less)
    );
    assert_eq!(es_wm_cmp(&serde_json::json!(10), &serde_json::json!("10")), None);

    // truncate_persisted_sort
    assert_eq!(
        truncate_persisted_sort(vec![serde_json::json!(1), serde_json::json!("a"), serde_json::json!(9)], 2),
        vec![serde_json::json!(1), serde_json::json!("a")]
    );
    assert_eq!(
        truncate_persisted_sort(vec![serde_json::json!(1)], 2),
        vec![serde_json::json!(1)]
    );

    // is_es_retryable_status
    assert!(is_es_retryable_status(429, false));
    assert!(is_es_retryable_status(408, false));
    assert!(is_es_retryable_status(500, false));
    assert!(is_es_retryable_status(503, false));
    assert!(is_es_retryable_status(409, true));
    assert!(!is_es_retryable_status(409, false));
    assert!(!is_es_retryable_status(200, false));
    assert!(!is_es_retryable_status(400, false));
    assert!(!is_es_retryable_status(403, false));
    assert!(!is_es_retryable_status(404, false));

    // build_es_doc_id edge cases: empty cols, missing/null value, % and _ escaping
    let row = RowRecord {
        columns: vec!["a".into(), "b".into(), "n".into()],
        values: vec![
            CellValue::String("a%b".into()),
            CellValue::String("c_d".into()),
            CellValue::Null,
        ],
    };
    assert_eq!(build_es_doc_id(&[], &row), None);
    assert_eq!(build_es_doc_id(&["a".into(), "n".into()], &row), None);
    assert_eq!(
        build_es_doc_id(&["a".into(), "b".into()], &row).as_deref(),
        Some("a%25b_c%5Fd")
    );

    // EsSeenTracker: seed_boundary, re-insert same id at newer bucket, boundary_ids_for limit, clear
    let mut tracker = EsSeenTracker::new(5);
    tracker.seed_boundary(100, &["d1".into(), "d2".into()]);
    assert_eq!(tracker.len(), 2);
    assert_eq!(tracker.boundary_ids_for(100, 1).len(), 1);
    tracker.insert("d1".into(), 200);
    assert_eq!(tracker.len(), 2);
    assert!(!tracker.contains("d1", 100));
    assert!(tracker.contains("d1", 200));
    tracker.clear();
    assert_eq!(tracker.len(), 0);

    // insert_nested_json_path reconstructs nested JSON objects for dotted target fields
    let mut doc = serde_json::Map::new();
    crate::sink::insert_nested_json_path(&mut doc, "user.profile.city", serde_json::json!("Hangzhou"));
    crate::sink::insert_nested_json_path(&mut doc, "user.name", serde_json::json!("Bob"));
    crate::sink::insert_nested_json_path(&mut doc, "amount", serde_json::json!(99.5));
    let root = serde_json::Value::Object(doc);
    assert_eq!(root.pointer("/user/profile/city").and_then(|v| v.as_str()), Some("Hangzhou"));
    assert_eq!(root.pointer("/user/name").and_then(|v| v.as_str()), Some("Bob"));
    assert_eq!(root.pointer("/amount").and_then(|v| v.as_f64()), Some(99.5));
}

#[test]
fn es_e1_e2_e4_e5_e8_pure_regression_helpers() {
    use crate::client::ensure_es_shards_complete;
    use crate::mapping::{build_es_index_properties, extract_es_mapping_columns};
    use crate::stream::{effective_es_query_wm_kind, handle_es_seen_bucket_overflow};
    use rustcdc_protocol::EngineType;
    use rustcdc_schema::{ColumnSchema, CreateTableOptions, TableSchema};

    // E-1: ensure_es_shards_complete rejects timed_out=true and _shards.failed > 0
    assert!(ensure_es_shards_complete(
        &serde_json::json!({"timed_out": false, "_shards": {"total": 3, "successful": 3, "failed": 0}}),
        "test"
    )
    .is_ok());
    assert!(ensure_es_shards_complete(
        &serde_json::json!({"timed_out": true, "_shards": {"total": 3, "successful": 3, "failed": 0}}),
        "test"
    )
    .is_err());
    assert!(ensure_es_shards_complete(
        &serde_json::json!({"timed_out": false, "_shards": {"total": 3, "successful": 2, "failed": 1}}),
        "test"
    )
    .is_err());

    // E-2: unconfirmed non-@timestamp watermark does NOT attach epoch_millis or refresh_delay date bounds
    assert_eq!(
        effective_es_query_wm_kind("seq_id", EsWatermarkKind::DateMillis, false),
        EsWatermarkKind::NonDate
    );
    assert_eq!(
        effective_es_query_wm_kind("@timestamp", EsWatermarkKind::DateMillis, false),
        EsWatermarkKind::DateMillis
    );
    assert_eq!(
        effective_es_query_wm_kind("updated_at", EsWatermarkKind::DateMillis, true),
        EsWatermarkKind::DateMillis
    );
    let eff_unconfirmed = effective_es_query_wm_kind("seq_id", EsWatermarkKind::DateMillis, false);
    let q_unconfirmed = build_es_watermark_range_query(
        "seq_id",
        Some(&serde_json::json!(100)),
        eff_unconfirmed,
        0,
        5,
        1_700_000_000_000_000_000,
    )
    .unwrap();
    assert!(q_unconfirmed["range"]["seq_id"].get("format").is_none());
    assert!(q_unconfirmed["range"]["seq_id"].get("lte").is_none());

    // E-4: introspect_schema iterates ALL backing indices & deduplicates; ensure_resource builds nested properties
    let multi_idx_mapping = serde_json::json!({
        "logs-000001": {
            "mappings": {
                "properties": {
                    "host": { "type": "keyword" },
                    "user": { "properties": { "name": { "type": "keyword" } } }
                }
            }
        },
        "logs-000002": {
            "mappings": {
                "properties": {
                    "host": { "type": "keyword" },
                    "latency_ms": { "type": "long" }
                }
            }
        }
    });
    let cols = extract_es_mapping_columns(&multi_idx_mapping);
    let col_names: Vec<&str> = cols.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(col_names.iter().filter(|&&n| n == "host").count(), 1);
    assert!(col_names.contains(&"user.name"));
    assert!(col_names.contains(&"latency_ms"));

    let src_schema = TableSchema {
        database: "app".into(),
        table: "users".into(),
        columns: vec![
            ColumnSchema::from_raw_type("_id", "objectId"),
            ColumnSchema::from_raw_type("user", "object"),
            ColumnSchema::from_raw_type("user.name", "string"),
            ColumnSchema::from_raw_type("user.profile", "object"),
            ColumnSchema::from_raw_type("user.profile.city", "string"),
            ColumnSchema::from_raw_type("meta", "object"),
        ],
        primary_keys: vec!["_id".into()],
        unique_keys: vec![],
        comment: None,
        table_model: Some("MONGODB".into()),
    };
    let opts = CreateTableOptions {
        source_engine: EngineType::Mongodb,
        target_engine: EngineType::Elasticsearch,
        target_db: "_default".into(),
        target_table: "users".into(),
        case_strategy: rustcdc_protocol::CaseStrategy::KeepSource,
        system_metadata: rustcdc_protocol::SystemMetadataConfig::default(),
        doris_buckets: "AUTO".into(),
        doris_replication_num: None,
        sync_default_value: false,
        timestamp_precision_override: None,
        custom_primary_keys: vec![],
        column_type_overrides: BTreeMap::new(),
        excluded_columns: vec![],
    };
    let props = build_es_index_properties(&src_schema, &opts);
    let props_val = JsonValue::Object(props);
    assert!(props_val.get("_id").is_none());
    assert!(props_val.get("user.name").is_none(), "dotted key must not be literal top-level property");
    assert!(props_val.pointer("/user/type").is_none(), "parent object leaf must be skipped when children exist");
    assert!(props_val.pointer("/user/properties/name/type").is_some());
    assert!(props_val.pointer("/user/properties/profile/type").is_none());
    assert!(props_val.pointer("/user/properties/profile/properties/city/type").is_some());
    assert_eq!(props_val.pointer("/meta/type").and_then(|v| v.as_str()), Some("object"));

    // E-5: build_es_doc_id uses row.get_path and rejects empty single-key values
    let mut user_map = BTreeMap::new();
    user_map.insert("id".into(), CellValue::String("u-42".into()));
    let nested_row = RowRecord {
        columns: vec!["user".into(), "empty_id".into()],
        values: vec![CellValue::Map(user_map), CellValue::String(String::new())],
    };
    assert_eq!(
        build_es_doc_id(&["user.id".into()], &nested_row).as_deref(),
        Some("u-42")
    );
    assert_eq!(build_es_doc_id(&["empty_id".into()], &nested_row), None);

    // E-8: EsSeenTracker::insert_protected evicts older buckets but NEVER silently evicts active last_wm bucket
    let mut tracker = EsSeenTracker::new(2);
    assert!(!tracker.insert_protected("old1".into(), 100, Some(200)));
    assert!(!tracker.insert_protected("cur1".into(), 200, Some(200)));
    // Adding cur2 evicts old1 (100 < 200) cleanly without overflow
    assert!(!tracker.insert_protected("cur2".into(), 200, Some(200)));
    assert!(!tracker.contains("old1", 100));
    assert!(tracker.contains("cur1", 200));
    assert!(tracker.contains("cur2", 200));
    // Adding cur3 overflows the active 200 bucket: returns true and preserves cur1, cur2, cur3!
    assert!(tracker.insert_protected("cur3".into(), 200, Some(200)));
    assert!(tracker.contains("cur1", 200));
    assert!(tracker.contains("cur2", 200));
    assert!(tracker.contains("cur3", 200));
    assert_eq!(tracker.bucket_len(200), 3);

    // Without tie_breaker_field, overflow returns explicit FATAL_POLICY_ERROR guidance
    let ov_err = handle_es_seen_bucket_overflow(
        "orders",
        "@timestamp",
        Some(&serde_json::json!(200)),
        3,
        2,
        false,
    )
    .unwrap_err();
    assert!(ov_err.to_string().contains("FATAL_POLICY_ERROR"));
    assert!(ov_err.to_string().contains("tie_breaker_field"));
    // With tie_breaker_field (lookback mode), warns without fatal abort
    assert!(handle_es_seen_bucket_overflow(
        "orders",
        "@timestamp",
        Some(&serde_json::json!(200)),
        3,
        2,
        true,
    )
    .is_ok());
}

#[tokio::test]
async fn es_index_validation_prefix_encoding_and_nested_null_merge() {
    use crate::client::{urlencoding_seg, ElasticsearchConnector};
    use crate::sink::insert_nested_json_path;
    use rustcdc_connector_api::BatchSink;
    use rustcdc_protocol::{DataSourceSpec, EffectiveAdvancedParams, EngineType, ResourceId};
    use std::collections::BTreeMap;

    // RFC 3986 path-segment encoding uses %20 instead of form '+'
    assert_eq!(urlencoding_seg("my index/a"), "my%20index%2Fa");

    // extra_config.index_prefix is applied without double-prefixing
    let mut extra = BTreeMap::new();
    extra.insert("index_prefix".into(), serde_json::json!("prod_"));
    let ds = DataSourceSpec {
        id: 1,
        name: "es".into(),
        engine_type: EngineType::Elasticsearch,
        protocol: Some("http".into()),
        host: "127.0.0.1".into(),
        port: 1,
        http_port: None,
        database: String::new(),
        username: String::new(),
        password: String::new(),
        verify_ssl: false,
        extra_config: extra,
    };
    let conn = ElasticsearchConnector::new(&ds, &EffectiveAdvancedParams::default()).unwrap();
    assert_eq!(conn.index_name(&ResourceId::new("_default", "orders")), "prod_orders");
    assert_eq!(conn.index_name(&ResourceId::new("_default", "prod_orders")), "prod_orders");

    // Destructive truncate rejects dangerous index names before touching network
    let mut ds_plain = ds.clone();
    ds_plain.extra_config.clear();
    let plain = ElasticsearchConnector::new(&ds_plain, &EffectiveAdvancedParams::default()).unwrap();
    for bad in ["", ".", "..", "_all", "*", "idx1,idx2", "a/../b", "-secret", "+idx", "bad name"] {
        let err = plain
            .prepare_target(&ResourceId::new("_default", bad), true, None)
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("FATAL_POLICY_ERROR"),
            "expected FATAL_POLICY_ERROR for '{}', got: {}",
            bad,
            err
        );
    }

    // insert_nested_json_path preserves existing object under trailing null, merges objects,
    // and avoids materializing phantom sub-object when parent is absent/null
    let mut doc = serde_json::Map::new();
    insert_nested_json_path(&mut doc, "user", serde_json::Value::Null);
    insert_nested_json_path(&mut doc, "user.age", serde_json::Value::Null);
    assert_eq!(doc.get("user"), Some(&serde_json::Value::Null));

    insert_nested_json_path(&mut doc, "profile.city", serde_json::json!("HZ"));
    insert_nested_json_path(&mut doc, "profile", serde_json::json!({ "tier": "vip" }));
    insert_nested_json_path(&mut doc, "profile", serde_json::Value::Null);
    let root = serde_json::Value::Object(doc);
    assert_eq!(root.pointer("/profile/city").and_then(|v| v.as_str()), Some("HZ"));
    assert_eq!(root.pointer("/profile/tier").and_then(|v| v.as_str()), Some("vip"));
}

#[tokio::test]
async fn review2_es_detect_version_retries_and_unmapped_type_accurate() {
    use crate::stream::es_unmapped_type_for_column;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use rustcdc_protocol::{DataSourceSpec, EffectiveAdvancedParams, EngineType};

    assert_eq!(es_unmapped_type_for_column(Some("keyword")), "keyword");
    assert_eq!(es_unmapped_type_for_column(Some("double")), "double");
    assert_eq!(es_unmapped_type_for_column(Some("long")), "long");
    assert_eq!(es_unmapped_type_for_column(Some("date_nanos")), "date_nanos");

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let get_root_calls = Arc::new(AtomicUsize::new(0));
    let get_root_srv = get_root_calls.clone();

    let srv = tokio::spawn(async move {
        for _ in 0..2 {
            let Ok((mut sock, _)) = listener.accept().await else {
                break;
            };
            let mut buf = vec![0u8; 4096];
            let n = sock.read(&mut buf).await.unwrap_or(0);
            if n == 0 {
                continue;
            }
            let c = get_root_srv.fetch_add(1, Ordering::SeqCst);
            let (status, body) = if c == 0 {
                ("503 Service Unavailable", r#"{"error":"transient"}"#)
            } else {
                ("200 OK", r#"{"version":{"number":"8.12.0"}}"#)
            };
            let resp = format!(
                "HTTP/1.1 {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                status,
                body.len(),
                body
            );
            let _ = sock.write_all(resp.as_bytes()).await;
        }
    });

    let mut extra = BTreeMap::new();
    extra.insert("search_retry_base_ms".into(), serde_json::json!(10));
    let ds = DataSourceSpec {
        id: 77,
        name: "es_retry".into(),
        engine_type: EngineType::Elasticsearch,
        protocol: Some("http".into()),
        host: "127.0.0.1".into(),
        port,
        http_port: Some(port),
        database: "_default".into(),
        username: String::new(),
        password: String::new(),
        verify_ssl: false,
        extra_config: extra,
    };
    let conn = ElasticsearchConnector::new(&ds, &EffectiveAdvancedParams::default()).unwrap();
    let ver = conn.detect_version().await.unwrap();
    assert_eq!(ver, (8, 12));
    assert_eq!(get_root_calls.load(Ordering::SeqCst), 2);
    srv.await.unwrap();
}

#[tokio::test]
async fn es_mapping_non_object_parent_conflicts_and_open_pit_error_classification() {
    use crate::mapping::build_es_index_properties;
    use rustcdc_connector_api::{StreamCallback, StreamingSource};
    use rustcdc_protocol::{
        CaseStrategy, DataSourceSpec, EffectiveAdvancedParams, EngineType, ResourceId,
        SystemMetadataConfig,
    };
    use rustcdc_schema::{ColumnSchema, CreateTableOptions, TableSchema};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    let opts = CreateTableOptions {
        source_engine: EngineType::Mysql,
        target_engine: EngineType::Elasticsearch,
        target_db: "_default".into(),
        target_table: "users".into(),
        case_strategy: CaseStrategy::KeepSource,
        system_metadata: SystemMetadataConfig::default(),
        doris_buckets: "AUTO".into(),
        doris_replication_num: None,
        sync_default_value: false,
        timestamp_precision_override: None,
        custom_primary_keys: vec![],
        column_type_overrides: BTreeMap::from([("items".into(), "nested".into())]),
        excluded_columns: vec![],
    };

    // Order A: scalar parent before child; nested parent before child
    let schema_a = TableSchema {
        database: "app".into(),
        table: "users".into(),
        columns: vec![
            ColumnSchema::from_raw_type("user", "text"),
            ColumnSchema::from_raw_type("user.name", "varchar(64)"),
            ColumnSchema::from_raw_type("items", "nested"),
            ColumnSchema::from_raw_type("items.sku", "varchar(32)"),
        ],
        primary_keys: vec![],
        unique_keys: vec![],
        comment: None,
        table_model: None,
    };
    let props_a = JsonValue::Object(build_es_index_properties(&schema_a, &opts));
    assert!(
        props_a.pointer("/user/type").is_none(),
        "scalar parent type must not coexist with properties: {}",
        props_a
    );
    assert!(props_a.pointer("/user/properties/name/type").is_some());
    assert_eq!(
        props_a.pointer("/items/type").and_then(|v| v.as_str()),
        Some("nested")
    );
    assert!(props_a.pointer("/items/properties/sku/type").is_some());

    // Order B: child before scalar/nested parent
    let schema_b = TableSchema {
        database: "app".into(),
        table: "users".into(),
        columns: vec![
            ColumnSchema::from_raw_type("user.name", "varchar(64)"),
            ColumnSchema::from_raw_type("user", "text"),
            ColumnSchema::from_raw_type("items.sku", "varchar(32)"),
            ColumnSchema::from_raw_type("items", "nested"),
        ],
        primary_keys: vec![],
        unique_keys: vec![],
        comment: None,
        table_model: None,
    };
    let props_b = JsonValue::Object(build_es_index_properties(&schema_b, &opts));
    assert!(
        props_b.pointer("/user/type").is_none(),
        "Order B scalar parent must not overwrite child properties: {}",
        props_b
    );
    assert!(
        props_b.pointer("/user/properties/name/type").is_some(),
        "Order B child properties must be preserved: {}",
        props_b
    );
    assert_eq!(
        props_b.pointer("/items/type").and_then(|v| v.as_str()),
        Some("nested")
    );
    assert!(
        props_b.pointer("/items/properties/sku/type").is_some(),
        "Order B nested parent must keep child properties: {}",
        props_b
    );

    // open_pit 503 transient failure without tie_breaker_field must NOT return FATAL_POLICY_ERROR
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let srv = tokio::spawn(async move {
        for _ in 0..2 {
            let Ok((mut sock, _)) = listener.accept().await else {
                break;
            };
            let mut buf = vec![0u8; 4096];
            let n = sock.read(&mut buf).await.unwrap_or(0);
            if n == 0 {
                continue;
            }
            let req = String::from_utf8_lossy(&buf[..n]);
            let (status, body) = if req.starts_with("GET /orders/_mapping") {
                (
                    "200 OK",
                    r#"{"orders":{"mappings":{"properties":{"@timestamp":{"type":"date"}}}}}"#,
                )
            } else {
                ("503 Service Unavailable", r#"{"error":"overloaded"}"#)
            };
            let resp = format!(
                "HTTP/1.1 {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                status,
                body.len(),
                body
            );
            let _ = sock.write_all(resp.as_bytes()).await;
        }
    });

    let ds = DataSourceSpec {
        id: 78,
        name: "es_pit_503".into(),
        engine_type: EngineType::Elasticsearch,
        protocol: Some("http".into()),
        host: "127.0.0.1".into(),
        port,
        http_port: Some(port),
        database: "_default".into(),
        username: String::new(),
        password: String::new(),
        verify_ssl: false,
        extra_config: BTreeMap::new(),
    };
    let conn = ElasticsearchConnector::new(&ds, &EffectiveAdvancedParams::default()).unwrap();
    let (_tx, rx) = tokio::sync::watch::channel(false);
    let mut cb: StreamCallback<'_> = Box::new(|_| Box::pin(async { Ok(()) }));
    let err = conn
        .run_stream(&[ResourceId::new("_default", "orders")], None, &mut cb, rx)
        .await
        .unwrap_err();
    assert!(
        !err.to_string().contains("FATAL_POLICY_ERROR"),
        "transient 503 on open_pit must be retryable, not FATAL_POLICY_ERROR: {}",
        err
    );
    srv.await.unwrap();

    // classify_es_open_pit_error distinguishes missing index vs unsupported PIT vs transient errors
    use crate::stream::{classify_es_open_pit_error, EsPitOpenFailure};
    assert_eq!(
        classify_es_open_pit_error(
            Some(404),
            &anyhow::anyhow!("HTTP 404: {{\"error\":{{\"type\":\"index_not_found_exception\"}}}}")
        ),
        EsPitOpenFailure::IndexNotFound
    );
    assert_eq!(
        classify_es_open_pit_error(Some(404), &anyhow::anyhow!("no handler found for uri")),
        EsPitOpenFailure::Unsupported
    );
    assert_eq!(
        classify_es_open_pit_error(Some(405), &anyhow::anyhow!("Method Not Allowed")),
        EsPitOpenFailure::Unsupported
    );
    assert_eq!(
        classify_es_open_pit_error(Some(429), &anyhow::anyhow!("too many requests")),
        EsPitOpenFailure::TransientOrAuth
    );
    assert_eq!(
        classify_es_open_pit_error(None, &anyhow::anyhow!("connection reset")),
        EsPitOpenFailure::TransientOrAuth
    );

    // EsSeenTracker::insert_bounded with evict_on_overflow=true stays strictly capped (no OOM)
    let mut bounded = EsSeenTracker::new(5);
    let mut saw_overflow = false;
    for i in 0..50 {
        if bounded.insert_bounded(format!("doc-{}", i), 1000, Some(1000), true) {
            saw_overflow = true;
        }
        assert!(
            bounded.len() <= 5,
            "bounded tracker must never exceed max_entries, got {}",
            bounded.len()
        );
    }
    assert!(saw_overflow, "overflow signal must still fire once max_entries is exceeded");
}
