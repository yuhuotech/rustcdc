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
    assert!(is_es_retryable_status(429));
    assert!(is_es_retryable_status(408));
    assert!(is_es_retryable_status(500));
    assert!(is_es_retryable_status(503));
    assert!(!is_es_retryable_status(200));
    assert!(!is_es_retryable_status(400));
    assert!(!is_es_retryable_status(403));
    assert!(!is_es_retryable_status(404));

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
