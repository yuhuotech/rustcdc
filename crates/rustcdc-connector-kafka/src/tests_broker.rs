use crate::connection::KafkaConn;
use crate::connector::KafkaConnector;
use crate::protocol::{
    decode_record_batches, encode_record_batch_v2, read_kafka_nullable_bytes,
    read_kafka_nullable_string, read_kafka_string, write_kafka_bytes, write_kafka_nullable_string,
    write_kafka_string,
};
use anyhow::anyhow;
use bytes::{Buf, BufMut, BytesMut};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;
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

async fn spawn_mock_kafka_broker() -> (u16, Arc<tokio::sync::Mutex<Vec<Vec<u8>>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let stored_batches: Arc<tokio::sync::Mutex<Vec<Vec<u8>>>> =
        Arc::new(tokio::sync::Mutex::new(Vec::new()));
    let stored_srv = stored_batches.clone();

    tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                break;
            };
            let store = stored_srv.clone();
            tokio::spawn(async move {
                loop {
                    let mut len_buf = [0u8; 4];
                    if sock.read_exact(&mut len_buf).await.is_err() {
                        break;
                    }
                    let len = i32::from_be_bytes(len_buf) as usize;
                    let mut req = vec![0u8; len];
                    if sock.read_exact(&mut req).await.is_err() {
                        break;
                    }
                    let mut cur = req.as_slice();
                    let api_key = cur.get_i16();
                    let _api_ver = cur.get_i16();
                    let corr_id = cur.get_i32();
                    let _cid = read_kafka_string(&mut cur).unwrap_or_default();

                    let mut resp_body = BytesMut::new();
                    resp_body.put_i32(corr_id);
                    match api_key {
                        3 => {
                            // Metadata v1
                            resp_body.put_i32(1); // 1 broker
                            resp_body.put_i32(0);
                            write_kafka_string(&mut resp_body, "127.0.0.1");
                            resp_body.put_i32(port as i32);
                            write_kafka_nullable_string(&mut resp_body, None);
                            resp_body.put_i32(0); // controller_id
                            resp_body.put_i32(1); // 1 topic
                            resp_body.put_i16(0); // err
                            write_kafka_string(&mut resp_body, "orders_topic");
                            resp_body.put_i8(0); // is_internal
                            resp_body.put_i32(1); // 1 partition
                            resp_body.put_i16(0);
                            resp_body.put_i32(0);
                            resp_body.put_i32(0); // leader = 0
                            resp_body.put_i32(1);
                            resp_body.put_i32(0);
                            resp_body.put_i32(1);
                            resp_body.put_i32(0);
                        }
                        2 => {
                            // ListOffsets v1
                            let _rep = cur.get_i32();
                            let _tcnt = cur.get_i32();
                            let topic = read_kafka_string(&mut cur).unwrap_or_default();
                            let _pcnt = cur.get_i32();
                            let part = cur.get_i32();
                            let ts = cur.get_i64();
                            let count = store.lock().await.len() as i64;
                            resp_body.put_i32(1);
                            write_kafka_string(&mut resp_body, &topic);
                            resp_body.put_i32(1);
                            resp_body.put_i32(part);
                            resp_body.put_i16(0);
                            resp_body.put_i64(0);
                            resp_body.put_i64(if ts == -2 { 0 } else { count });
                        }
                        0 => {
                            // Produce v3
                            let _tx = read_kafka_nullable_string(&mut cur).ok();
                            let acks = cur.get_i16();
                            let _to = cur.get_i32();
                            let _tcnt = cur.get_i32();
                            let topic = read_kafka_string(&mut cur).unwrap_or_default();
                            let _pcnt = cur.get_i32();
                            let part = cur.get_i32();
                            if let Ok(Some(batch)) = read_kafka_nullable_bytes(&mut cur) {
                                store.lock().await.push(batch);
                            }
                            // Real Kafka brokers send NO response when acks == 0
                            if acks == 0 {
                                continue;
                            }
                            resp_body.put_i32(1);
                            write_kafka_string(&mut resp_body, &topic);
                            resp_body.put_i32(1);
                            resp_body.put_i32(part);
                            resp_body.put_i16(0);
                            resp_body.put_i64(0);
                            resp_body.put_i64(-1);
                            resp_body.put_i32(0);
                        }
                        1 => {
                            // Fetch v4
                            let mut all = Vec::new();
                            for b in store.lock().await.iter() {
                                all.extend_from_slice(b);
                            }
                            resp_body.put_i32(0); // throttle
                            resp_body.put_i32(1);
                            write_kafka_string(&mut resp_body, "orders_topic");
                            resp_body.put_i32(1);
                            resp_body.put_i32(0);
                            resp_body.put_i16(0);
                            resp_body.put_i64(10);
                            resp_body.put_i64(10);
                            resp_body.put_i32(0);
                            write_kafka_bytes(&mut resp_body, &all);
                        }
                        _ => {}
                    }

                    let mut framed = BytesMut::with_capacity(4 + resp_body.len());
                    framed.put_i32(resp_body.len() as i32);
                    framed.put_slice(&resp_body);
                    if sock.write_all(&framed).await.is_err() {
                        break;
                    }
                }
            });
        }
    });
    (port, stored_batches)
}

#[tokio::test]
async fn kafka_connector_metadata_produce_and_fetch_work_end_to_end() {
    let (port, _store) = spawn_mock_kafka_broker().await;
    let ds = DataSourceSpec {
        id: 2,
        name: "kafka_mock".into(),
        engine_type: EngineType::Kafka,
        protocol: Some("plaintext".into()),
        host: "127.0.0.1".into(),
        port,
        http_port: None,
        username: String::new(),
        password: String::new(),
        database: String::new(),
        verify_ssl: false,
        extra_config: BTreeMap::new(),
    };
    let conn = KafkaConnector::new(&ds, &EffectiveAdvancedParams::default()).unwrap();
    conn.ping().await.unwrap();
    assert_eq!(conn.list_resources("_default").await.unwrap(), vec!["orders_topic"]);

    let res = ResourceId::new("_default", "orders_topic");
    let events = vec![(
        DmlOp::Insert,
        RowRecord {
            columns: vec!["id".into(), "amount".into()],
            values: vec![CellValue::Int(42), CellValue::Float(18.5)],
        },
    )];
    let out = conn
        .write_batch(&res, &events, WriteMode::Append, None, false)
        .await
        .unwrap();
    assert_eq!(out.written_rows, 1);

    let splits = conn.plan_splits(&res, None, None, 1).await.unwrap();
    assert_eq!(splits.len(), 1);
    let got = Arc::new(tokio::sync::Mutex::new(Vec::<RowRecord>::new()));
    let got_c = got.clone();
    let mut cb: BatchCallback<'_> = Box::new(move |rows| {
        let g = got_c.clone();
        Box::pin(async move {
            g.lock().await.extend(rows);
            Ok(())
        })
    });
    let read_n = conn
        .read_split(&res, &[], &splits[0], 100, &mut cb)
        .await
        .unwrap();
    assert_eq!(read_n, 1);
    assert_eq!(got.lock().await[0].get("id"), Some(&CellValue::Int(42)));
}

#[tokio::test]
async fn kafka_snappy_acks0_and_dirty_record_handling_work_accurately() {
    // 1. Snappy (xerial-framed) RecordBatch v2 decoding
    let plain_batch = encode_record_batch_v2(
        &[(Some(b"sk".to_vec()), br#"{"id":7,"tag":"snappy"}"#.to_vec())],
        1_700_000_000_000,
    );
    // Header is 12 (base_offset + batch_len) + 49 (frame header up to records body) = 61 bytes
    let records_body = &plain_batch[61..];
    let mut encoder = snap::raw::Encoder::new();
    let compressed = encoder.compress_vec(records_body).unwrap();
    let mut xerial = Vec::new();
    xerial.extend_from_slice(b"\x82SNAPPY\x00");
    xerial.extend_from_slice(&1u32.to_be_bytes());
    xerial.extend_from_slice(&1u32.to_be_bytes());
    xerial.extend_from_slice(&(compressed.len() as u32).to_be_bytes());
    xerial.extend_from_slice(&compressed);

    let mut snappy_frame = plain_batch[12..61].to_vec();
    // Set attributes compression bits (offset 9..11 inside frame) to 2 (Snappy)
    snappy_frame[9..11].copy_from_slice(&2i16.to_be_bytes());
    snappy_frame.extend_from_slice(&xerial);
    let mut snappy_batch = Vec::with_capacity(12 + snappy_frame.len());
    snappy_batch.extend_from_slice(&0i64.to_be_bytes());
    snappy_batch.extend_from_slice(&(snappy_frame.len() as i32).to_be_bytes());
    snappy_batch.extend_from_slice(&snappy_frame);

    let dec = decode_record_batches(&snappy_batch).unwrap();
    assert_eq!(dec.len(), 1);
    assert_eq!(dec[0].key.as_deref(), Some(&b"sk"[..]));
    assert_eq!(dec[0].value.as_deref(), Some(&br#"{"id":7,"tag":"snappy"}"#[..]));

    // 2. acks == 0 fire-and-forget produce must NOT hang waiting for a broker response
    let (port, store) = spawn_mock_kafka_broker().await;
    let mut extra = BTreeMap::new();
    extra.insert("acks".into(), serde_json::json!(0));
    let ds = DataSourceSpec {
        id: 21,
        name: "kafka_acks0".into(),
        engine_type: EngineType::Kafka,
        protocol: Some("plaintext".into()),
        host: "127.0.0.1".into(),
        port,
        http_port: None,
        username: String::new(),
        password: String::new(),
        database: String::new(),
        verify_ssl: false,
        extra_config: extra,
    };
    let conn = KafkaConnector::new(&ds, &EffectiveAdvancedParams::default()).unwrap();
    let res = ResourceId::new("_default", "orders_topic");
    let events = vec![(
        DmlOp::Insert,
        RowRecord {
            columns: vec!["id".into()],
            values: vec![CellValue::Int(101)],
        },
    )];
    let out = tokio::time::timeout(
        Duration::from_secs(3),
        conn.write_batch(&res, &events, WriteMode::Append, None, false),
    )
    .await
    .expect("acks=0 produce hung waiting for response!")
    .unwrap();
    assert_eq!(out.written_rows, 1);

    // 3. Inject malformed non-JSON message -> offline read_split must Err; run_stream emits Dirty BEFORE Offset
    store.lock().await.clear();
    store
        .lock()
        .await
        .push(encode_record_batch_v2(&[(None, b"not-valid-json{".to_vec())], 1_700_000_000_000));

    let splits = conn.plan_splits(&res, None, None, 1).await.unwrap();
    let mut noop_cb: BatchCallback<'_> = Box::new(|_| Box::pin(async { Ok(()) }));
    assert!(conn.read_split(&res, &[], &splits[0], 10, &mut noop_cb).await.is_err());

    let saw_dirty = Arc::new(tokio::sync::Mutex::new(false));
    let saw_offset = Arc::new(tokio::sync::Mutex::new(false));
    let sd = saw_dirty.clone();
    let so = saw_offset.clone();
    let (_stop_tx, stop_rx) = watch::channel(false);
    let mut stream_cb: StreamCallback<'_> = Box::new(move |msg| {
        let sd = sd.clone();
        let so = so.clone();
        Box::pin(async move {
            match msg {
                StreamMessage::Dirty { .. } => {
                    *sd.lock().await = true;
                    Err(anyhow!("abort on dirty"))
                }
                StreamMessage::Offset(_) => {
                    *so.lock().await = true;
                    Ok(())
                }
                _ => Ok(()),
            }
        })
    });
    let stream_res = conn.run_stream(&[res], None, &mut stream_cb, stop_rx).await;
    assert!(stream_res.is_err());
    assert!(*saw_dirty.lock().await);
    assert!(!*saw_offset.lock().await, "offset must not advance when Dirty handler aborts");
}

#[tokio::test]
async fn kafka_run_stream_rejects_corrupted_initial_offset() {
    let ds = DataSourceSpec {
        id: 99,
        name: "k_bad_off".into(),
        engine_type: EngineType::Kafka,
        protocol: Some("plaintext".into()),
        host: "127.0.0.1".into(),
        port: 9092,
        http_port: None,
        username: String::new(),
        password: String::new(),
        database: String::new(),
        verify_ssl: false,
        extra_config: BTreeMap::new(),
    };
    let conn = KafkaConnector::new(&ds, &EffectiveAdvancedParams::default()).unwrap();
    let (_tx, rx) = watch::channel(false);
    let mut cb: StreamCallback<'_> = Box::new(|_| Box::pin(async { Ok(()) }));
    let err = conn
        .run_stream(
            &[ResourceId::new("_default", "t")],
            Some(serde_json::json!("not-an-offset-map")),
            &mut cb,
            rx,
        )
        .await
        .unwrap_err();
    assert!(err.to_string().contains("FATAL_POLICY_ERROR"));
}

#[tokio::test]
async fn kafka_fetch_v5_wire_format_includes_log_start_offset_with_api_versions_negotiation() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let observed_fetch_v5 = Arc::new(tokio::sync::Mutex::new(None::<(i16, i64, i64, i32)>));
    let obs_srv = observed_fetch_v5.clone();

    tokio::spawn(async move {
        let Ok((mut sock, _)) = listener.accept().await else {
            return;
        };
        loop {
            let mut len_buf = [0u8; 4];
            if sock.read_exact(&mut len_buf).await.is_err() {
                break;
            }
            let len = i32::from_be_bytes(len_buf) as usize;
            let mut req = vec![0u8; len];
            if sock.read_exact(&mut req).await.is_err() {
                break;
            }
            let mut cur = req.as_slice();
            let api_key = cur.get_i16();
            let api_ver = cur.get_i16();
            let corr_id = cur.get_i32();
            let _cid = read_kafka_string(&mut cur).unwrap_or_default();

            let mut resp_body = BytesMut::new();
            resp_body.put_i32(corr_id);
            match api_key {
                18 => {
                    // ApiVersions v0 advertising Fetch v4..v5
                    resp_body.put_i16(0); // err
                    resp_body.put_i32(4); // 4 apis
                    for (k, min_v, max_v) in [(0i16, 3i16, 7i16), (1, 4, 5), (2, 1, 2), (3, 4, 7)] {
                        resp_body.put_i16(k);
                        resp_body.put_i16(min_v);
                        resp_body.put_i16(max_v);
                    }
                }
                1 => {
                    // Fetch v5 request wire parsing:
                    // [replica_id:4][max_wait:4][min_bytes:4][max_bytes:4][isolation:1]
                    // [topics_len:4][topic:str][parts_len:4][part:4][fetch_offset:8][log_start_offset:8][part_max_bytes:4]
                    let _replica_id = cur.get_i32();
                    let _max_wait = cur.get_i32();
                    let _min_bytes = cur.get_i32();
                    let _req_max_bytes = cur.get_i32();
                    let _iso = cur.get_i8();
                    let _tcnt = cur.get_i32();
                    let topic = read_kafka_string(&mut cur).unwrap();
                    let _pcnt = cur.get_i32();
                    let _part = cur.get_i32();
                    let fetch_offset = cur.get_i64();
                    let log_start_offset = cur.get_i64();
                    let part_max_bytes = cur.get_i32();
                    assert_eq!(cur.remaining(), 0, "Fetch v5 request must have exact wire length");
                    *obs_srv.lock().await =
                        Some((api_ver, fetch_offset, log_start_offset, part_max_bytes));

                    let batch = encode_record_batch_v2(
                        &[(Some(b"k".to_vec()), br#"{"v5":true}"#.to_vec())],
                        1_700_000_000_000,
                    );
                    resp_body.put_i32(0); // throttle_ms
                    resp_body.put_i32(1); // 1 topic
                    write_kafka_string(&mut resp_body, &topic);
                    resp_body.put_i32(1); // 1 partition
                    resp_body.put_i32(0); // partition 0
                    resp_body.put_i16(0); // err = 0
                    resp_body.put_i64(1); // high_watermark
                    resp_body.put_i64(1); // last_stable_offset
                    resp_body.put_i64(0); // log_start_offset (Fetch v5 response field)
                    resp_body.put_i32(0); // aborted_transactions
                    write_kafka_bytes(&mut resp_body, &batch);
                }
                _ => {}
            }
            let mut framed = BytesMut::with_capacity(4 + resp_body.len());
            framed.put_i32(resp_body.len() as i32);
            framed.put_slice(&resp_body);
            if sock.write_all(&framed).await.is_err() {
                break;
            }
        }
    });

    let mut conn = KafkaConn::connect(
        "127.0.0.1",
        port,
        false,
        false,
        None,
        "",
        "",
        Duration::from_secs(5),
    )
    .await
    .unwrap();
    assert_eq!(conn.api_versions.fetch, 5);
    let res = conn.fetch("orders_v5", 0, 123, 100, 65536).await.unwrap();
    assert_eq!(res.records.len(), 1);
    assert_eq!(
        *observed_fetch_v5.lock().await,
        Some((5, 123, -1, 65536))
    );
}
