use crate::client::ElasticsearchConnector;
use crate::sink::{
    is_es_fatal_bulk_item_error, split_bulk_items_by_unique_id,
    validate_es_delete_by_query_response, BulkPendingItem,
};
use serde_json::Value as JsonValue;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::watch;
use rustcdc_connector_api::{
    BatchCallback, BatchSink, BatchSource, CatalogClient, StreamCallback, StreamMessage,
    StreamingSource,
};
use rustcdc_protocol::{
    CellValue, DataSourceSpec, DmlOp, EffectiveAdvancedParams, EngineType, ResourceId, RowRecord,
    WriteMode,
};

async fn spawn_mock_es() -> (u16, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let bulk_calls = Arc::new(AtomicUsize::new(0));
    let bulk_calls_srv = bulk_calls.clone();

    tokio::spawn(async move {
        let mut search_page = 0usize;
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                break;
            };
            let mut buf = vec![0u8; 65_536];
            let n = match sock.read(&mut buf).await {
                Ok(n) if n > 0 => n,
                _ => continue,
            };
            let req = String::from_utf8_lossy(&buf[..n]);
            let first_line = req.lines().next().unwrap_or_default();
            let mut parts = first_line.split_whitespace();
            let method = parts.next().unwrap_or("");
            let path = parts.next().unwrap_or("");

            let (status, body) = if method == "GET" && path == "/" {
                ("200 OK", r#"{"version":{"number":"8.12.0"}}"#.to_string())
            } else if method == "GET" && path.starts_with("/_cat/indices") {
                (
                    "200 OK",
                    r#"[{"index":".kibana_1"},{"index":"orders_idx"},{"index":"users_idx"}]"#
                        .to_string(),
                )
            } else if method == "GET" && path == "/orders_idx/_mapping" {
                (
                    "200 OK",
                    r#"{"orders_idx":{"mappings":{"properties":{"amount":{"type":"double"},"user":{"properties":{"name":{"type":"keyword"}}},"tags":{"type":"nested","properties":{"k":{"type":"keyword"}}}}}}}"#
                        .to_string(),
                )
            } else if method == "POST" && path == "/orders_idx/_count" {
                ("200 OK", r#"{"count":2}"#.to_string())
            } else if method == "POST" && path.starts_with("/orders_idx/_pit") {
                ("200 OK", r#"{"id":"pit-123"}"#.to_string())
            } else if method == "POST" && path == "/_search" {
                search_page += 1;
                if search_page == 1 {
                    (
                        "200 OK",
                        r#"{"pit_id":"pit-123","hits":{"hits":[{"_id":"doc1","_index":"orders_idx","_source":{"amount":99.5,"user":{"name":"Alice"}},"sort":[1]},{"_id":"doc2","_index":"orders_idx","_source":{"amount":42.0,"user":{"name":"Bob"}},"sort":[2]}]}}"#
                            .to_string(),
                    )
                } else {
                    ("200 OK", r#"{"pit_id":"pit-123","hits":{"hits":[]}}"#.to_string())
                }
            } else if method == "DELETE" && path == "/_pit" {
                ("200 OK", r#"{"succeeded":true}"#.to_string())
            } else if method == "POST" && path.starts_with("/_bulk") {
                bulk_calls_srv.fetch_add(1, Ordering::Relaxed);
                (
                    "200 OK",
                    r#"{"errors":true,"items":[{"index":{"_id":"1","status":201}},{"index":{"_id":"2","status":400,"error":{"type":"mapper_parsing_exception","reason":"bad type"}}}]}"#
                        .to_string(),
                )
            } else {
                ("404 Not Found", r#"{"error":"not_found"}"#.to_string())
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
    (port, bulk_calls)
}

#[tokio::test]
async fn es_catalog_pit_sliced_read_and_bulk_dirty_isolation_work_end_to_end() {
    let (port, bulk_calls) = spawn_mock_es().await;
    let ds = DataSourceSpec {
        id: 1,
        name: "es_mock".into(),
        engine_type: EngineType::Elasticsearch,
        protocol: Some("http".into()),
        host: "127.0.0.1".into(),
        port,
        http_port: Some(port),
        username: "elastic".into(),
        password: "secret".into(),
        database: String::new(),
        verify_ssl: false,
        extra_config: BTreeMap::new(),
    };
    let adv = EffectiveAdvancedParams::default();
    let conn = ElasticsearchConnector::new(&ds, &adv).unwrap();

    conn.ping().await.unwrap();
    let indices = conn.list_resources("_default").await.unwrap();
    assert_eq!(indices, vec!["orders_idx", "users_idx"]);

    let res = ResourceId::new("_default", "orders_idx");
    let schema = conn.introspect_schema(&res).await.unwrap();
    let col_names: Vec<&str> = schema.columns.iter().map(|c| c.name.as_str()).collect();
    assert!(col_names.contains(&"_id"));
    assert!(col_names.contains(&"user.name"));
    assert!(col_names.contains(&"tags"));

    let splits = conn.plan_splits(&res, None, None, 1).await.unwrap();
    assert_eq!(splits.len(), 1);
    let collected = Arc::new(tokio::sync::Mutex::new(Vec::<RowRecord>::new()));
    let col_c = collected.clone();
    let mut cb: BatchCallback<'_> = Box::new(move |rows| {
        let c = col_c.clone();
        Box::pin(async move {
            c.lock().await.extend(rows);
            Ok(())
        })
    });
    let read_n = conn
        .read_split(
            &res,
            &["_id".into(), "amount".into(), "user.name".into()],
            &splits[0],
            2,
            &mut cb,
        )
        .await
        .unwrap();
    assert_eq!(read_n, 2);
    let rows = collected.lock().await;
    assert_eq!(rows[0].get("user.name"), Some(&CellValue::String("Alice".into())));
    assert_eq!(rows[1].get("_id"), Some(&CellValue::String("doc2".into())));

    // Verify _bulk write with dirty-row isolation
    let events = vec![
        (
            DmlOp::Insert,
            RowRecord {
                columns: vec!["_id".into(), "name".into()],
                values: vec![CellValue::String("1".into()), CellValue::String("ok".into())],
            },
        ),
        (
            DmlOp::Insert,
            RowRecord {
                columns: vec!["_id".into(), "name".into()],
                values: vec![CellValue::String("2".into()), CellValue::String("bad".into())],
            },
        ),
    ];
    let outcome = conn
        .write_batch(&res, &events, WriteMode::Upsert, Some(&schema), true)
        .await
        .unwrap();
    assert_eq!(bulk_calls.load(Ordering::Relaxed), 1);
    assert_eq!(outcome.written_rows, 1);
    assert_eq!(outcome.dirty_rows.len(), 1);
    assert!(outcome.dirty_rows[0].1.contains("mapper_parsing_exception"));
}

#[tokio::test]
async fn es_finish_splits_closes_shared_pit_once_and_midstream_pit_expiry_does_not_fallback() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let closed_pits = Arc::new(tokio::sync::Mutex::new(Vec::<String>::new()));
    let scroll_calls = Arc::new(AtomicUsize::new(0));
    let closed_srv = closed_pits.clone();
    let scroll_srv = scroll_calls.clone();

    tokio::spawn(async move {
        let mut search_n = 0usize;
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                break;
            };
            let mut buf = vec![0u8; 65_536];
            let n = match sock.read(&mut buf).await {
                Ok(n) if n > 0 => n,
                _ => continue,
            };
            let req = String::from_utf8_lossy(&buf[..n]);
            let first_line = req.lines().next().unwrap_or_default();
            let mut parts = first_line.split_whitespace();
            let method = parts.next().unwrap_or("");
            let path = parts.next().unwrap_or("");
            let body_part = req.split("\r\n\r\n").nth(1).unwrap_or("");

            let (status, body) = if method == "GET" && path == "/" {
                ("200 OK", r#"{"version":{"number":"8.12.0"}}"#.to_string())
            } else if method == "POST" && path == "/idx/_count" {
                ("200 OK", r#"{"count":4}"#.to_string())
            } else if method == "POST" && path.starts_with("/idx/_pit") {
                ("200 OK", r#"{"id":"shared-pit-99"}"#.to_string())
            } else if method == "DELETE" && path == "/_pit" {
                closed_srv.lock().await.push(body_part.to_string());
                ("200 OK", r#"{"succeeded":true}"#.to_string())
            } else if method == "POST" && path == "/_search" {
                search_n += 1;
                if search_n == 1 {
                    (
                        "200 OK",
                        r#"{"pit_id":"shared-pit-99","hits":{"hits":[{"_id":"1","_source":{"a":1},"sort":[1]}]}}"#
                            .to_string(),
                    )
                } else {
                    // Simulate mid-stream PIT expiration (HTTP 404)
                    (
                        "404 Not Found",
                        r#"{"error":{"type":"search_context_missing_exception","reason":"No search context found"}}"#
                            .to_string(),
                    )
                }
            } else if path.contains("scroll") {
                scroll_srv.fetch_add(1, Ordering::Relaxed);
                ("200 OK", r#"{"hits":{"hits":[]}}"#.to_string())
            } else {
                ("404 Not Found", r#"{"error":"not_found"}"#.to_string())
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
        id: 10,
        name: "es_pit".into(),
        engine_type: EngineType::Elasticsearch,
        protocol: Some("http".into()),
        host: "127.0.0.1".into(),
        port,
        http_port: Some(port),
        username: String::new(),
        password: String::new(),
        database: String::new(),
        verify_ssl: false,
        extra_config: BTreeMap::new(),
    };
    let conn = ElasticsearchConnector::new(&ds, &EffectiveAdvancedParams::default()).unwrap();
    let res = ResourceId::new("_default", "idx");

    // Multi-slice plan creates 1 shared PIT across 2 splits
    let splits = conn.plan_splits(&res, None, None, 2).await.unwrap();
    assert_eq!(splits.len(), 2);

    // Mid-stream PIT expiry after emitting 1 batch must return Err, NOT fall back to Scroll
    let mut cb: BatchCallback<'_> = Box::new(|_| Box::pin(async { Ok(()) }));
    let err = conn
        .read_split(&res, &[], &splits[0], 1, &mut cb)
        .await
        .unwrap_err();
    assert!(err.to_string().contains("404"));
    assert_eq!(scroll_calls.load(Ordering::Relaxed), 0);

    // finish_splits deduplicates shared_pit_id and calls DELETE /_pit exactly once
    conn.finish_splits(&splits).await.unwrap();
    let closed = closed_pits.lock().await;
    assert_eq!(closed.len(), 1);
    assert!(closed[0].contains("shared-pit-99"));
}

#[tokio::test]
async fn es_bulk_retries_429_maps_missing_id_delete_and_never_drops_throttled_as_dirty() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let call_num = Arc::new(AtomicUsize::new(0));
    let call_srv = call_num.clone();

    tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                break;
            };
            let mut buf = vec![0u8; 65_536];
            let n = match sock.read(&mut buf).await {
                Ok(n) if n > 0 => n,
                _ => continue,
            };
            let _req = String::from_utf8_lossy(&buf[..n]);
            let c = call_srv.fetch_add(1, Ordering::Relaxed) + 1;
            // Call 1: item 0 succeeds, item 1 returns 429 (throttled)
            // Call 2 (retry of item 1): succeeds!
            // Call 3+: always 429 to verify exhausted retries return Err even with isolate_dirty=true
            let body = if c == 1 {
                r#"{"errors":true,"items":[{"index":{"_id":"10","status":201}},{"index":{"_id":"20","status":429,"error":{"type":"es_rejected_execution_exception"}}}]}"#
            } else if c == 2 {
                r#"{"errors":false,"items":[{"index":{"_id":"20","status":201}}]}"#
            } else {
                r#"{"errors":true,"items":[{"index":{"_id":"30","status":429,"error":{"type":"es_rejected_execution_exception"}}}]}"#
            };
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            let _ = sock.write_all(resp.as_bytes()).await;
        }
    });

    let mut extra = BTreeMap::new();
    extra.insert("bulk_max_retries".into(), serde_json::json!(2));
    extra.insert("bulk_retry_base_ms".into(), serde_json::json!(1));
    let ds = DataSourceSpec {
        id: 11,
        name: "es_bulk_retry".into(),
        engine_type: EngineType::Elasticsearch,
        protocol: Some("http".into()),
        host: "127.0.0.1".into(),
        port,
        http_port: Some(port),
        username: String::new(),
        password: String::new(),
        database: String::new(),
        verify_ssl: false,
        extra_config: extra,
    };
    let conn = ElasticsearchConnector::new(&ds, &EffectiveAdvancedParams::default()).unwrap();
    let res = ResourceId::new("_default", "idx");

    // Event 0: Delete WITHOUT _id -> dirty row (not silent skip, doesn't shift indices!)
    // Event 1: Insert _id=10 -> succeeds on call 1
    // Event 2: Insert _id=20 -> 429 on call 1, succeeds on retry call 2
    let events = vec![
        (
            DmlOp::Delete,
            RowRecord {
                columns: vec!["name".into()],
                values: vec![CellValue::String("missing_id".into())],
            },
        ),
        (
            DmlOp::Insert,
            RowRecord {
                columns: vec!["_id".into(), "name".into()],
                values: vec![CellValue::String("10".into()), CellValue::String("a".into())],
            },
        ),
        (
            DmlOp::Insert,
            RowRecord {
                columns: vec!["_id".into(), "name".into()],
                values: vec![CellValue::String("20".into()), CellValue::String("b".into())],
            },
        ),
    ];

    // Non-dirty mode rejects missing-ID Delete immediately
    assert!(conn
        .write_batch(&res, &events, WriteMode::Upsert, None, false)
        .await
        .is_err());

    // Dirty-isolation mode records missing-ID Delete as dirty and retries 429 item to completion
    let out = conn
        .write_batch(&res, &events, WriteMode::Upsert, None, true)
        .await
        .unwrap();
    assert_eq!(out.written_rows, 2);
    assert_eq!(out.dirty_rows.len(), 1);
    assert!(out.dirty_rows[0].1.contains("missing document id"));
    assert_eq!(call_num.load(Ordering::Relaxed), 2);

    // Exhausted 429 retries MUST return Err even when isolate_dirty = true (never silently drop as dirty!)
    let throttled_only = vec![(
        DmlOp::Insert,
        RowRecord {
            columns: vec!["_id".into()],
            values: vec![CellValue::String("30".into())],
        },
    )];
    let err = conn
        .write_batch(&res, &throttled_only, WriteMode::Upsert, None, true)
        .await
        .unwrap_err();
    assert!(err.to_string().contains("throttled/5xx"));
}

#[tokio::test]
async fn es_bulk_infra_4xx_fails_loudly_dup_ids_split_append_skips_delete_and_prepare_target_checks() {
    // 1. Fatal infra 4xx classifier never treats auth/cluster_block/closed/not_found as dirty
    assert!(is_es_fatal_bulk_item_error(403, Some(&serde_json::json!({"type": "cluster_block_exception"}))));
    assert!(is_es_fatal_bulk_item_error(401, None));
    assert!(is_es_fatal_bulk_item_error(404, Some(&serde_json::json!({"type": "index_not_found_exception"}))));
    assert!(is_es_fatal_bulk_item_error(400, Some(&serde_json::json!({"type": "index_closed_exception"}))));
    assert!(!is_es_fatal_bulk_item_error(400, Some(&serde_json::json!({"type": "mapper_parsing_exception"}))));

    // 2. Duplicate _id sub-batch splitting guarantees causal ordering under 429 retries
    let items = vec![
        BulkPendingItem { event_idx: 0, doc_id: Some("k1".into()), ndjson_chunk: "a\n".into() },
        BulkPendingItem { event_idx: 1, doc_id: Some("k2".into()), ndjson_chunk: "b\n".into() },
        BulkPendingItem { event_idx: 2, doc_id: Some("k1".into()), ndjson_chunk: "c\n".into() },
        BulkPendingItem { event_idx: 3, doc_id: Some("k1".into()), ndjson_chunk: "d\n".into() },
    ];
    let split = split_bulk_items_by_unique_id(items);
    assert_eq!(split.len(), 3);
    assert_eq!(split[0].len(), 2); // k1, k2
    assert_eq!(split[1].len(), 1); // k1
    assert_eq!(split[2].len(), 1); // k1

    // 3. _delete_by_query timed_out / failures check
    assert!(validate_es_delete_by_query_response("idx", &serde_json::json!({"timed_out": false, "failures": []})).is_ok());
    assert!(validate_es_delete_by_query_response("idx", &serde_json::json!({"timed_out": true, "failures": []})).is_err());
    assert!(validate_es_delete_by_query_response("idx", &serde_json::json!({"timed_out": false, "failures": [{"cause": "conflict"}]})).is_err());

    // 4. Mock server verifying cluster_fingerprint, pre_sql rejection, Append skipping Delete,
    //    infra 403 failing even when isolate_dirty=true, and ES < 7.10 missing tie_breaker_field rejection.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let bulk_bodies = Arc::new(tokio::sync::Mutex::new(Vec::<String>::new()));
    let bulk_srv = bulk_bodies.clone();

    tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                break;
            };
            let mut buf = vec![0u8; 65_536];
            let n = match sock.read(&mut buf).await {
                Ok(n) if n > 0 => n,
                _ => continue,
            };
            let req = String::from_utf8_lossy(&buf[..n]);
            let first_line = req.lines().next().unwrap_or_default();
            let mut parts = first_line.split_whitespace();
            let method = parts.next().unwrap_or("");
            let path = parts.next().unwrap_or("");
            let req_body = req.split("\r\n\r\n").nth(1).unwrap_or("").to_string();

            let (status, body) = if method == "GET" && path == "/" {
                ("200 OK", r#"{"cluster_uuid":"uuid-es-cluster-1","version":{"number":"7.9.0"}}"#.to_string())
            } else if method == "GET" && path.ends_with("/_mapping") {
                ("200 OK", r#"{"idx":{"mappings":{"properties":{"@timestamp":{"type":"date"}}}}}"#.to_string())
            } else if method == "POST" && path.contains("/_pit") {
                ("400 Bad Request", r#"{"error":{"type":"illegal_argument_exception","reason":"no pit on 7.9"}}"#.to_string())
            } else if method == "POST" && path.starts_with("/_bulk") {
                bulk_srv.lock().await.push(req_body.clone());
                if req_body.contains("readonly_trigger") {
                    (
                        "200 OK",
                        r#"{"errors":true,"items":[{"index":{"_id":"1","status":403,"error":{"type":"cluster_block_exception","reason":"index read-only"}}}]}"#.to_string(),
                    )
                } else {
                    ("200 OK", r#"{"errors":false,"items":[{"index":{"_id":"1","status":201}}]}"#.to_string())
                }
            } else {
                ("404 Not Found", r#"{"error":"not_found"}"#.to_string())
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
        id: 12,
        name: "es_checks".into(),
        engine_type: EngineType::Elasticsearch,
        protocol: Some("http".into()),
        host: "127.0.0.1".into(),
        port,
        http_port: Some(port),
        username: String::new(),
        password: String::new(),
        database: String::new(),
        verify_ssl: false,
        extra_config: BTreeMap::new(),
    };
    let conn = ElasticsearchConnector::new(&ds, &EffectiveAdvancedParams::default()).unwrap();
    let res = ResourceId::new("_default", "idx");

    // cluster_fingerprint reads cluster_uuid
    assert_eq!(
        conn.cluster_fingerprint().await.unwrap(),
        Some("es:uuid-es-cluster-1".to_string())
    );

    // prepare_target rejects non-empty pre_sql with FATAL_POLICY_ERROR
    let pre_err = conn
        .prepare_target(&res, false, Some("DELETE FROM idx"))
        .await
        .unwrap_err();
    assert!(pre_err.to_string().contains("FATAL_POLICY_ERROR"));

    // WriteMode::Append skips DmlOp::Delete cleanly
    let append_events = vec![
        (
            DmlOp::Delete,
            RowRecord {
                columns: vec!["_id".into()],
                values: vec![CellValue::String("del-1".into())],
            },
        ),
        (
            DmlOp::Insert,
            RowRecord {
                columns: vec!["name".into()],
                values: vec![CellValue::String("ok".into())],
            },
        ),
    ];
    let out = conn
        .write_batch(&res, &append_events, WriteMode::Append, None, false)
        .await
        .unwrap();
    assert_eq!(out.written_rows, 1);
    assert_eq!(out.filtered_rows, 0);

    // cluster_block_exception (403) MUST fail even with isolate_dirty=true
    let ro_events = vec![(
        DmlOp::Insert,
        RowRecord {
            columns: vec!["_id".into(), "name".into()],
            values: vec![
                CellValue::String("1".into()),
                CellValue::String("readonly_trigger".into()),
            ],
        },
    )];
    let ro_err = conn
        .write_batch(&res, &ro_events, WriteMode::Upsert, None, true)
        .await
        .unwrap_err();
    assert!(ro_err.to_string().contains("FATAL_POLICY_ERROR"));

    // ES < 7.12 without PIT and without tie_breaker_field returns explicit error
    let (_tx, rx) = watch::channel(false);
    let mut cb: StreamCallback<'_> = Box::new(|_| Box::pin(async { Ok(()) }));
    let stream_err = conn.run_stream(&[res], None, &mut cb, rx).await.unwrap_err();
    assert!(stream_err.to_string().contains("tie_breaker_field"));
}

#[tokio::test]
async fn es_bulk_idempotent_delete_404_and_shared_pit_scroll_fallback_and_tie_sort_truncation() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let scroll_calls = Arc::new(AtomicUsize::new(0));
    let search_bodies = Arc::new(tokio::sync::Mutex::new(Vec::<JsonValue>::new()));
    let scroll_srv = scroll_calls.clone();
    let bodies_srv = search_bodies.clone();

    tokio::spawn(async move {
        let mut stream_req = 0usize;
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                break;
            };
            let mut buf = vec![0u8; 65_536];
            let n = match sock.read(&mut buf).await {
                Ok(n) if n > 0 => n,
                _ => continue,
            };
            let req = String::from_utf8_lossy(&buf[..n]);
            let first_line = req.lines().next().unwrap_or_default();
            let mut parts = first_line.split_whitespace();
            let method = parts.next().unwrap_or("");
            let path = parts.next().unwrap_or("");
            let req_body = req.split("\r\n\r\n").nth(1).unwrap_or("");

            let (status, body) = if method == "GET" && path == "/" {
                ("200 OK", r#"{"version":{"number":"7.12.0"}}"#.to_string())
            } else if method == "POST" && path == "/bulk_idx/_count" {
                ("200 OK", r#"{"count":2}"#.to_string())
            } else if method == "POST" && path.starts_with("/bulk_idx/_pit") {
                ("200 OK", r#"{"id":"shared-pit-712"}"#.to_string())
            } else if method == "DELETE" && path == "/_pit" {
                ("200 OK", r#"{"succeeded":true}"#.to_string())
            } else if method == "POST" && path == "/_search" && req_body.contains("shared-pit-712") {
                // Simulate non-expiry 400 rejection on first shared-PIT request -> must fallback to Scroll
                ("400 Bad Request", r#"{"error":{"type":"parsing_exception","reason":"slice unsupported"}}"#.to_string())
            } else if method == "POST" && path.starts_with("/bulk_idx/_search?scroll=") {
                scroll_srv.fetch_add(1, Ordering::Relaxed);
                ("200 OK", r#"{"_scroll_id":"sc1","hits":{"hits":[{"_id":"1","_source":{"v":1}}]}}"#.to_string())
            } else if method == "POST" && path == "/_search/scroll" {
                ("200 OK", r#"{"_scroll_id":"sc1","hits":{"hits":[]}}"#.to_string())
            } else if method == "DELETE" && path == "/_search/scroll" {
                ("200 OK", r#"{"succeeded":true}"#.to_string())
            } else if method == "POST" && path.starts_with("/_bulk") {
                // Idempotent 404 delete (no error field) alongside a 200 delete
                (
                    "200 OK",
                    r#"{"errors":false,"items":[{"delete":{"_index":"bulk_idx","_id":"missing","result":"not_found","status":404}},{"delete":{"_index":"bulk_idx","_id":"existing","result":"deleted","status":200}}]}"#.to_string(),
                )
            } else if method == "GET" && path == "/tie_idx/_mapping" {
                ("200 OK", r#"{"tie_idx":{"mappings":{"properties":{"ts":{"type":"date"},"id":{"type":"keyword"}}}}}"#.to_string())
            } else if method == "POST" && path.starts_with("/tie_idx/_pit") {
                ("200 OK", r#"{"id":"tie-pit"}"#.to_string())
            } else if method == "POST" && path == "/_search" {
                if let Ok(v) = serde_json::from_str::<JsonValue>(req_body) {
                    bodies_srv.lock().await.push(v);
                }
                stream_req += 1;
                if stream_req == 1 {
                    // Page 1 (full page_size=1): ES returns implicit 3rd _shard_doc sort element
                    ("200 OK", r#"{"pit_id":"tie-pit","hits":{"hits":[{"_id":"1","_source":{"ts":1000,"id":"a"},"sort":[1000,"a",42]}]}}"#.to_string())
                } else {
                    ("200 OK", r#"{"pit_id":"tie-pit","hits":{"hits":[]}}"#.to_string())
                }
            } else {
                ("404 Not Found", r#"{"error":"not_found"}"#.to_string())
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
    extra.insert("watermark_field".into(), serde_json::json!("ts"));
    extra.insert("tie_breaker_field".into(), serde_json::json!("id"));
    extra.insert("page_size".into(), serde_json::json!(1));
    extra.insert("poll_interval_secs".into(), serde_json::json!(1));
    let ds = DataSourceSpec {
        id: 13,
        name: "es_p0_fixes".into(),
        engine_type: EngineType::Elasticsearch,
        protocol: Some("http".into()),
        host: "127.0.0.1".into(),
        port,
        http_port: Some(port),
        username: String::new(),
        password: String::new(),
        database: String::new(),
        verify_ssl: false,
        extra_config: extra,
    };
    let conn = ElasticsearchConnector::new(&ds, &EffectiveAdvancedParams::default()).unwrap();

    // EXT-P0-4: _bulk DELETE 404 without error succeeds idempotently even with isolate_dirty=false
    let bulk_res = ResourceId::new("_default", "bulk_idx");
    let del_events = vec![
        (DmlOp::Delete, RowRecord { columns: vec!["_id".into()], values: vec![CellValue::String("missing".into())] }),
        (DmlOp::Delete, RowRecord { columns: vec!["_id".into()], values: vec![CellValue::String("existing".into())] }),
    ];
    let out = conn
        .write_batch(&bulk_res, &del_events, WriteMode::Upsert, None, false)
        .await
        .unwrap();
    assert_eq!(out.written_rows, 2);
    assert!(out.dirty_rows.is_empty());

    // EXT-P0-6: shared PIT (!owns_pit) on 7.12+ falls back to Scroll on first-request non-expiry 400
    let splits = conn.plan_splits(&bulk_res, None, None, 2).await.unwrap();
    let mut cb: BatchCallback<'_> = Box::new(|_| Box::pin(async { Ok(()) }));
    let n = conn.read_split(&bulk_res, &[], &splits[0], 10, &mut cb).await.unwrap();
    assert_eq!(n, 1);
    assert_eq!(scroll_calls.load(Ordering::Relaxed), 1);

    // EXT-P0-5: tie_breaker_field keeps 3-element search_after within same PIT,
    // but persists ONLY 2-element [wm, tie] in checkpoint Offset
    let tie_res = ResourceId::new("_default", "tie_idx");
    let (stop_tx, stop_rx) = watch::channel(false);
    let persisted_offsets = Arc::new(tokio::sync::Mutex::new(Vec::<JsonValue>::new()));
    let off_c = persisted_offsets.clone();
    let stop_tx_c = stop_tx.clone();
    let mut stream_cb: StreamCallback<'_> = Box::new(move |msg| {
        let off_c = off_c.clone();
        let stop_tx_c = stop_tx_c.clone();
        Box::pin(async move {
            match msg {
                StreamMessage::Offset(v) => {
                    off_c.lock().await.push(v);
                }
                StreamMessage::Heartbeat { .. } => {
                    let _ = stop_tx_c.send(true);
                }
                _ => {}
            }
            Ok(())
        })
    });
    conn.run_stream(&[tie_res], None, &mut stream_cb, stop_rx)
        .await
        .unwrap();

    let offs = persisted_offsets.lock().await;
    assert_eq!(offs.len(), 1);
    assert_eq!(offs[0]["tie_idx"]["last_sort"], serde_json::json!([1000, "a"]));
    // Intra-PIT page 2 still sent full 3-element search_after [1000, "a", 42]
    let reqs = search_bodies.lock().await;
    assert_eq!(reqs.len(), 2);
    assert_eq!(reqs[1]["search_after"], serde_json::json!([1000, "a", 42]));
}

#[tokio::test]
async fn es_e1_e2_e3_e6_e7_mock_server_regression_checks() {
    use crate::client::{PitGuard, ScrollGuard};
    use std::time::Duration;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let root_calls = Arc::new(AtomicUsize::new(0));
    let bulk_transport_attempt = Arc::new(AtomicUsize::new(0));
    let bulk_update_attempt = Arc::new(AtomicUsize::new(0));
    let closed_pits = Arc::new(tokio::sync::Mutex::new(Vec::<String>::new()));
    let closed_scrolls = Arc::new(tokio::sync::Mutex::new(Vec::<String>::new()));
    let mapping_calls = Arc::new(AtomicUsize::new(0));
    let stream_queries = Arc::new(tokio::sync::Mutex::new(Vec::<JsonValue>::new()));
    let fail_root = Arc::new(std::sync::atomic::AtomicBool::new(false));

    let root_c = root_calls.clone();
    let bt_c = bulk_transport_attempt.clone();
    let bu_c = bulk_update_attempt.clone();
    let cp_c = closed_pits.clone();
    let cs_c = closed_scrolls.clone();
    let mc_c = mapping_calls.clone();
    let sq_c = stream_queries.clone();
    let fr_c = fail_root.clone();

    tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                break;
            };
            let mut buf = vec![0u8; 65_536];
            let n = match sock.read(&mut buf).await {
                Ok(n) if n > 0 => n,
                _ => continue,
            };
            let req = String::from_utf8_lossy(&buf[..n]);
            let first_line = req.lines().next().unwrap_or_default();
            let mut parts = first_line.split_whitespace();
            let method = parts.next().unwrap_or("");
            let path = parts.next().unwrap_or("");
            let req_body = req.split("\r\n\r\n").nth(1).unwrap_or("");

            // E-6 transport drop simulation on first call for "drop_me"
            if method == "POST"
                && path.starts_with("/_bulk")
                && req_body.contains("drop_me")
                && bt_c.fetch_add(1, Ordering::Relaxed) == 0
            {
                drop(sock); // abrupt EOF before response
                continue;
            }

            let (status, body) = if method == "GET" && path == "/" {
                root_c.fetch_add(1, Ordering::Relaxed);
                if fr_c.load(Ordering::Relaxed) {
                    ("503 Service Unavailable", r#"{"error":"cluster_unavailable"}"#.to_string())
                } else {
                    ("200 OK", r#"{"version":{"number":"8.12.0"}}"#.to_string())
                }
            } else if method == "POST" && path == "/partial_idx/_count" {
                (
                    "200 OK",
                    r#"{"count":5,"_shards":{"total":2,"successful":1,"skipped":0,"failed":1}}"#
                        .to_string(),
                )
            } else if method == "POST" && path == "/_search" && req_body.contains("shared-pit-no-root") {
                (
                    "200 OK",
                    r#"{"pit_id":"shared-pit-no-root","timed_out":false,"_shards":{"total":1,"successful":1,"failed":0},"hits":{"hits":[{"_id":"1","_source":{"v":1},"sort":[1]}]}}"#
                        .to_string(),
                )
            } else if method == "POST" && path == "/_search" && req_body.contains("timed-out-pit") {
                (
                    "200 OK",
                    r#"{"pit_id":"timed-out-pit","timed_out":true,"_shards":{"total":1,"successful":1,"failed":0},"hits":{"hits":[]}}"#
                        .to_string(),
                )
            } else if method == "DELETE" && path == "/_pit" {
                cp_c.lock().await.push(req_body.to_string());
                ("200 OK", r#"{"succeeded":true}"#.to_string())
            } else if method == "DELETE" && path == "/_search/scroll" {
                cs_c.lock().await.push(req_body.to_string());
                ("200 OK", r#"{"succeeded":true}"#.to_string())
            } else if method == "POST" && path.starts_with("/_bulk") && req_body.contains("drop_me") {
                (
                    "200 OK",
                    r#"{"errors":false,"items":[{"index":{"_id":"drop_me","status":201}}]}"#
                        .to_string(),
                )
            } else if method == "POST" && path.starts_with("/_bulk") && req_body.contains("conflict_409") {
                let n = bu_c.fetch_add(1, Ordering::Relaxed);
                if n == 0 {
                    (
                        "200 OK",
                        r#"{"errors":true,"items":[{"update":{"_id":"conflict_409","status":409,"error":{"type":"version_conflict_engine_exception"}}}]}"#
                            .to_string(),
                    )
                } else {
                    (
                        "200 OK",
                        r#"{"errors":false,"items":[{"update":{"_id":"conflict_409","status":200}}]}"#
                            .to_string(),
                    )
                }
            } else if method == "POST" && path.starts_with("/_bulk") && req_body.contains("missing_status") {
                (
                    "200 OK",
                    r#"{"errors":false,"items":[{"index":{"_id":"missing_status"}}]}"#.to_string(),
                )
            } else if method == "GET" && path == "/late_idx/_mapping" {
                let m = mc_c.fetch_add(1, Ordering::Relaxed);
                if m == 0 {
                    // Startup: empty mapping (seq_id unmapped!)
                    ("200 OK", r#"{"late_idx":{"mappings":{"properties":{}}}}"#.to_string())
                } else {
                    // Round 1 start: seq_id now mapped as long!
                    (
                        "200 OK",
                        r#"{"late_idx":{"mappings":{"properties":{"seq_id":{"type":"long"}}}}}"#
                            .to_string(),
                    )
                }
            } else if method == "POST" && path.starts_with("/late_idx/_pit") {
                ("200 OK", r#"{"id":"late-pit"}"#.to_string())
            } else if method == "POST" && path == "/_search" && req_body.contains("late-pit") {
                if let Ok(v) = serde_json::from_str::<JsonValue>(req_body) {
                    sq_c.lock().await.push(v);
                }
                ("200 OK", r#"{"pit_id":"late-pit","hits":{"hits":[]}}"#.to_string())
            } else {
                ("404 Not Found", r#"{"error":"not_found"}"#.to_string())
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
    extra.insert("bulk_max_retries".into(), serde_json::json!(2));
    extra.insert("bulk_retry_base_ms".into(), serde_json::json!(1));
    extra.insert("partial_update".into(), serde_json::json!(true));
    extra.insert("watermark_field".into(), serde_json::json!("seq_id"));
    extra.insert("refresh_delay_secs".into(), serde_json::json!(5));
    extra.insert("poll_interval_secs".into(), serde_json::json!(1));
    let ds = DataSourceSpec {
        id: 14,
        name: "es_regressions".into(),
        engine_type: EngineType::Elasticsearch,
        protocol: Some("http".into()),
        host: "127.0.0.1".into(),
        port,
        http_port: Some(port),
        username: String::new(),
        password: String::new(),
        database: String::new(),
        verify_ssl: false,
        extra_config: extra,
    };
    let conn = ElasticsearchConnector::new(&ds, &EffectiveAdvancedParams::default()).unwrap();

    // E-1: _count with _shards.failed > 0 returns Err
    let partial_res = ResourceId::new("_default", "partial_idx");
    assert!(conn.count_rows(&partial_res, None).await.is_err());

    // E-1 + E-3: read_split with timed_out=true PIT fails; read_split with shared_pit_id skips GET /
    let shared_split = rustcdc_connector_api::SplitPlan {
        split_id: 0,
        description: "shared".into(),
        spec: serde_json::json!({
            "slice_id": 0,
            "slice_max": 2,
            "filter": null,
            "shared_pit_id": "shared-pit-no-root"
        }),
        estimated_rows: Some(1),
    };
    let mut noop: BatchCallback<'_> = Box::new(|_| Box::pin(async { Ok(()) }));
    let n = conn
        .read_split(&partial_res, &[], &shared_split, 10, &mut noop)
        .await
        .unwrap();
    assert_eq!(n, 1);
    assert_eq!(
        root_calls.load(Ordering::Relaxed),
        0,
        "E-3: read_split with shared_pit_id must NOT re-call detect_version()"
    );

    let timed_out_split = rustcdc_connector_api::SplitPlan {
        split_id: 1,
        description: "timed_out".into(),
        spec: serde_json::json!({
            "slice_id": 0,
            "slice_max": 1,
            "filter": null,
            "shared_pit_id": "timed-out-pit"
        }),
        estimated_rows: Some(1),
    };
    assert!(conn
        .read_split(&partial_res, &[], &timed_out_split, 10, &mut noop)
        .await
        .is_err());

    // E-3: when shared_pit_id is None, detect_version() error propagates (no silent 7.10 downgrade)
    fail_root.store(true, Ordering::Relaxed);
    let no_pit_split = rustcdc_connector_api::SplitPlan {
        split_id: 2,
        description: "no_pit".into(),
        spec: serde_json::json!({
            "slice_id": 0,
            "slice_max": 1,
            "filter": null,
            "shared_pit_id": null
        }),
        estimated_rows: Some(1),
    };
    assert!(conn
        .read_split(&partial_res, &[], &no_pit_split, 10, &mut noop)
        .await
        .is_err());
    fail_root.store(false, Ordering::Relaxed);

    // E-6: _bulk retries transient transport drop (with doc_id), retries 409 on update, and rejects missing status
    let bulk_res = ResourceId::new("_default", "idx");
    let drop_ev = vec![(
        DmlOp::Insert,
        RowRecord {
            columns: vec!["_id".into(), "k".into()],
            values: vec![CellValue::String("drop_me".into()), CellValue::Int(1)],
        },
    )];
    let out_drop = conn
        .write_batch(&bulk_res, &drop_ev, WriteMode::Upsert, None, false)
        .await
        .unwrap();
    assert_eq!(out_drop.written_rows, 1);
    assert_eq!(bulk_transport_attempt.load(Ordering::Relaxed), 2);

    let upd_409 = vec![(
        DmlOp::Update,
        RowRecord {
            columns: vec!["_id".into(), "k".into()],
            values: vec![CellValue::String("conflict_409".into()), CellValue::Int(2)],
        },
    )];
    let out_409 = conn
        .write_batch(&bulk_res, &upd_409, WriteMode::Upsert, None, false)
        .await
        .unwrap();
    assert_eq!(out_409.written_rows, 1);
    assert_eq!(bulk_update_attempt.load(Ordering::Relaxed), 2);

    let bad_status_ev = vec![(
        DmlOp::Insert,
        RowRecord {
            columns: vec!["_id".into()],
            values: vec![CellValue::String("missing_status".into())],
        },
    )];
    assert!(conn
        .write_batch(&bulk_res, &bad_status_ev, WriteMode::Upsert, None, false)
        .await
        .is_err());

    // E-7: Dropping armed PitGuard / ScrollGuard spawns best-effort async cleanup
    {
        let _pg = PitGuard::new(conn.clone(), Some("drop-pit-77".into()));
        let _sg = ScrollGuard::new(conn.clone(), Some("drop-scroll-88".into()));
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(closed_pits.lock().await.iter().any(|b| b.contains("drop-pit-77")));
    assert!(closed_scrolls.lock().await.iter().any(|b| b.contains("drop-scroll-88")));

    // E-2: run_stream re-runs introspect_schema BEFORE building base_query when unconfirmed
    let late_res = ResourceId::new("_default", "late_idx");
    let (stop_tx, stop_rx) = watch::channel(false);
    let stx = stop_tx.clone();
    let mut stream_cb: StreamCallback<'_> = Box::new(move |msg| {
        let stx = stx.clone();
        Box::pin(async move {
            if matches!(msg, StreamMessage::Heartbeat { .. }) {
                let _ = stx.send(true);
            }
            Ok(())
        })
    });
    conn.run_stream(
        &[late_res],
        Some(serde_json::json!({ "late_idx": { "last_wm": 10, "last_sort": [10] } })),
        &mut stream_cb,
        stop_rx,
    )
    .await
    .unwrap();
    assert!(mapping_calls.load(Ordering::Relaxed) >= 2);
    let sqs = stream_queries.lock().await;
    assert_eq!(sqs.len(), 1);
    let range_seq = &sqs[0]["query"]["bool"]["filter"][1]["range"]["seq_id"];
    assert_eq!(range_seq["gte"], serde_json::json!(10));
    assert!(
        range_seq.get("format").is_none(),
        "E-2: seq_id long field must NOT get format: epoch_millis"
    );
    assert!(
        range_seq.get("lte").is_none(),
        "E-2: seq_id long field must NOT get refresh_delay date lte"
    );
}
