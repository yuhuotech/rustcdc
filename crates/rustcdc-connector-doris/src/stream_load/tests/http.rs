use super::super::*;
use std::collections::BTreeMap;
use std::sync::atomic::Ordering;
use rustcdc_protocol::{CellValue, DataSourceSpec, DmlOp, EffectiveAdvancedParams, WriteMode};

#[tokio::test]
async fn stream_load_rejects_group_commit_with_2pc_and_clamps_timeout_header() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    let ds = DataSourceSpec {
        id: 1,
        name: "doris-test".into(),
        engine_type: rustcdc_protocol::EngineType::Doris,
        protocol: Some("http".into()),
        host: "127.0.0.1".into(),
        port: 9030,
        http_port: Some(1),
        database: "ods".into(),
        username: "root".into(),
        password: "".into(),
        verify_ssl: false,
        extra_config: BTreeMap::new(),
    };
    let mut adv_gc = EffectiveAdvancedParams::default();
    adv_gc
        .doris_stream_load_props
        .insert("group_commit".into(), "sync_mode".into());
    let loader_gc = DorisStreamLoader::new(ds.clone(), &adv_gc).unwrap();
    let sample = vec![DorisBatchRow {
        columns: vec!["id".into()],
        values: vec![CellValue::Int(1)],
        op: DmlOp::Insert,
    }];
    let err = loader_gc
        .load_batch("ods", "t1", "lbl_gc", &sample, WriteMode::Upsert, true, true)
        .await
        .unwrap_err();
    assert!(err.to_string().contains("FATAL_POLICY_ERROR"), "err={}", err);

    // Verify timeout header is clamped to `max_deadline_secs`
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = tokio::spawn(async move {
        let mut seen_timeouts = Vec::new();
        for _ in 0..2 {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = Vec::new();
            let mut tmp = [0u8; 4096];
            let mut header_end = None;
            let mut content_len = 0usize;
            loop {
                let n = sock.read(&mut tmp).await.unwrap();
                if n == 0 {
                    break;
                }
                buf.extend_from_slice(&tmp[..n]);
                if header_end.is_none() {
                    if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                        header_end = Some(pos + 4);
                        let hdr = String::from_utf8_lossy(&buf[..pos]);
                        for line in hdr.lines() {
                            if let Some((k, v)) = line.split_once(':') {
                                if k.eq_ignore_ascii_case("content-length") {
                                    content_len = v.trim().parse().unwrap_or(0);
                                } else if k.eq_ignore_ascii_case("timeout") {
                                    seen_timeouts.push(v.trim().to_string());
                                }
                            }
                        }
                    }
                }
                if let Some(he) = header_end {
                    if buf.len() >= he + content_len {
                        break;
                    }
                }
            }
            let json = r#"{"Status":"Success","Label":"lbl_t","NumberLoadedRows":1,"NumberFilteredRows":0}"#;
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                json.len(),
                json
            );
            sock.write_all(resp.as_bytes()).await.unwrap();
            let _ = sock.shutdown().await;
        }
        seen_timeouts
    });

    let mut ds2 = ds;
    ds2.http_port = Some(port);
    let mut adv2 = EffectiveAdvancedParams::default();
    adv2.doris_stream_load_props
        .insert("timeout".into(), "600".into());
    let loader2 = DorisStreamLoader::new(ds2, &adv2).unwrap();
    loader2
        .load_batch_with_schema_options_and_deadline(
            "ods",
            "t1",
            "lbl_t",
            &sample,
            WriteMode::Upsert,
            true,
            false,
            false,
            None,
            Some(12),
        )
        .await
        .unwrap();
    let seen = server.await.unwrap();
    assert!(!seen.is_empty());
    assert!(seen.iter().all(|t| t == "12"), "seen timeouts={:?}", seen);
}

#[tokio::test]
async fn direct_endpoint_503_retry_never_mistakes_empty_probe_for_business_success() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();

    let server = tokio::spawn(async move {
        let mut seen_labels: Vec<(String, usize)> = Vec::new();
        for req_idx in 0..3 {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = Vec::new();
            let mut tmp = [0u8; 4096];
            let mut header_end = None;
            let mut content_len = 0usize;
            loop {
                let n = sock.read(&mut tmp).await.unwrap();
                if n == 0 {
                    break;
                }
                buf.extend_from_slice(&tmp[..n]);
                if header_end.is_none() {
                    if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                        header_end = Some(pos + 4);
                        let hdr_str = String::from_utf8_lossy(&buf[..pos]);
                        for line in hdr_str.lines() {
                            if let Some((k, v)) = line.split_once(':') {
                                if k.eq_ignore_ascii_case("content-length") {
                                    content_len = v.trim().parse().unwrap_or(0);
                                }
                            }
                        }
                    }
                }
                if let Some(he) = header_end {
                    if buf.len() >= he + content_len {
                        break;
                    }
                }
            }
            let he = header_end.unwrap_or(buf.len());
            let hdr_str = String::from_utf8_lossy(&buf[..he]);
            let mut label = String::new();
            for line in hdr_str.lines() {
                if let Some((k, v)) = line.split_once(':') {
                    if k.eq_ignore_ascii_case("label") {
                        label = v.trim().to_string();
                    }
                }
            }
            let body_len = buf.len().saturating_sub(he);
            seen_labels.push((label.clone(), body_len));

            let resp = match req_idx {
                0 => {
                    // Empty probe consumed as 0-row FINISHED under probe label
                    let json = format!(
                        r#"{{"Status":"Success","Label":"{}","NumberLoadedRows":0,"NumberFilteredRows":0}}"#,
                        label
                    );
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        json.len(),
                        json
                    )
                }
                1 => {
                    // First real payload attempt hits transient 503
                    "HTTP/1.1 503 Service Unavailable\r\nContent-Length: 11\r\nConnection: close\r\n\r\noverloaded!".to_string()
                }
                _ => {
                    // Retry must carry the real business label (NOT the consumed probe label!)
                    if label.ends_with("_probe") {
                        let json = format!(
                            r#"{{"Status":"Label Already Exists","ExistingJobStatus":"FINISHED","Label":"{}","NumberLoadedRows":0}}"#,
                            label
                        );
                        format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                            json.len(),
                            json
                        )
                    } else {
                        let json = format!(
                            r#"{{"Status":"Success","Label":"{}","NumberLoadedRows":1,"NumberFilteredRows":0}}"#,
                            label
                        );
                        format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                            json.len(),
                            json
                        )
                    }
                }
            };
            sock.write_all(resp.as_bytes()).await.unwrap();
            let _ = sock.shutdown().await;
        }
        seen_labels
    });

    let ds = rustcdc_protocol::DataSourceSpec {
        id: 1,
        name: "mock-doris".into(),
        engine_type: rustcdc_protocol::EngineType::Doris,
        protocol: Some("http".into()),
        host: "127.0.0.1".into(),
        port: 9030,
        http_port: Some(port),
        database: "ods".into(),
        username: "root".into(),
        password: "".into(),
        verify_ssl: false,
        extra_config: BTreeMap::new(),
    };
    let adv = EffectiveAdvancedParams::default();
    let loader = DorisStreamLoader::new(ds, &adv).unwrap();
    let rows = vec![DorisBatchRow {
        columns: vec!["id".into()],
        values: vec![CellValue::Int(42)],
        op: DmlOp::Insert,
    }];
    let outcome = loader
        .load_batch("ods", "t1", "biz_batch_1", &rows, WriteMode::Upsert, true, false)
        .await
        .unwrap();
    let seen = server.await.unwrap();

    assert_eq!(seen.len(), 3);
    assert_eq!(seen[0].0, "biz_batch_1_probe");
    assert_eq!(seen[0].1, 0);
    assert_eq!(seen[1].0, "biz_batch_1");
    assert!(seen[1].1 > 0);
    assert_eq!(seen[2].0, "biz_batch_1");
    assert!(seen[2].1 > 0);
    assert_eq!(outcome.response.number_loaded_rows, 1);
}

#[tokio::test]
async fn fe_http_200_fail_never_latches_direct_mode_and_direct_mode_resets_on_307() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    let be_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let be_port = be_listener.local_addr().unwrap().port();
    let be_server = tokio::spawn(async move {
        let mut be_hits = 0usize;
        for _ in 0..2 {
            let (mut sock, _) = be_listener.accept().await.unwrap();
            let mut buf = Vec::new();
            let mut tmp = [0u8; 4096];
            let mut header_end = None;
            let mut content_len = 0usize;
            loop {
                let n = sock.read(&mut tmp).await.unwrap();
                if n == 0 {
                    break;
                }
                buf.extend_from_slice(&tmp[..n]);
                if header_end.is_none() {
                    if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                        header_end = Some(pos + 4);
                        let hdr = String::from_utf8_lossy(&buf[..pos]);
                        for line in hdr.lines() {
                            if let Some((k, v)) = line.split_once(':') {
                                if k.eq_ignore_ascii_case("content-length") {
                                    content_len = v.trim().parse().unwrap_or(0);
                                }
                            }
                        }
                    }
                }
                if let Some(he) = header_end {
                    if buf.len() >= he + content_len {
                        break;
                    }
                }
            }
            be_hits += 1;
            let json = r#"{"Status":"Success","Label":"be_ok","NumberLoadedRows":1,"NumberFilteredRows":0}"#;
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                json.len(),
                json
            );
            sock.write_all(resp.as_bytes()).await.unwrap();
            let _ = sock.shutdown().await;
        }
        be_hits
    });

    let fe_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let fe_port = fe_listener.local_addr().unwrap().port();
    let fe_server = tokio::spawn(async move {
        for req_idx in 0..3 {
            let (mut sock, _) = fe_listener.accept().await.unwrap();
            let mut buf = Vec::new();
            let mut tmp = [0u8; 4096];
            let mut header_end = None;
            let mut content_len = 0usize;
            loop {
                let n = sock.read(&mut tmp).await.unwrap();
                if n == 0 {
                    break;
                }
                buf.extend_from_slice(&tmp[..n]);
                if header_end.is_none() {
                    if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                        header_end = Some(pos + 4);
                        let hdr = String::from_utf8_lossy(&buf[..pos]);
                        for line in hdr.lines() {
                            if let Some((k, v)) = line.split_once(':') {
                                if k.eq_ignore_ascii_case("content-length") {
                                    content_len = v.trim().parse().unwrap_or(0);
                                }
                            }
                        }
                    }
                }
                if let Some(he) = header_end {
                    if buf.len() >= he + content_len {
                        break;
                    }
                }
            }
            let resp = if req_idx == 0 {
                // FE transient error returned as HTTP 200 JSON Fail — MUST NOT latch direct_mode!
                let json = r#"{"Status":"Fail","Message":"no alive backends"}"#;
                format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    json.len(),
                    json
                )
            } else {
                // FE recovered and returns 307 Temporary Redirect to BE
                format!(
                    "HTTP/1.1 307 Temporary Redirect\r\nLocation: http://127.0.0.1:{}/api/ods/t1/_stream_load\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                    be_port
                )
            };
            sock.write_all(resp.as_bytes()).await.unwrap();
            let _ = sock.shutdown().await;
        }
    });

    let ds = DataSourceSpec {
        id: 1,
        name: "doris-fe-recover".into(),
        engine_type: rustcdc_protocol::EngineType::Doris,
        protocol: Some("http".into()),
        host: "127.0.0.1".into(),
        port: 9030,
        http_port: Some(fe_port),
        database: "ods".into(),
        username: "root".into(),
        password: "".into(),
        verify_ssl: false,
        extra_config: BTreeMap::new(),
    };
    let loader = DorisStreamLoader::new(ds, &EffectiveAdvancedParams::default()).unwrap();
    let rows = vec![DorisBatchRow {
        columns: vec!["id".into()],
        values: vec![CellValue::Int(1)],
        op: DmlOp::Insert,
    }];

    // Call 1: FE returns HTTP 200 Fail -> returns Err, direct_mode stays false!
    let err1 = loader
        .load_batch("ods", "t1", "lbl_1", &rows, WriteMode::Upsert, true, false)
        .await
        .unwrap_err();
    assert!(err1.to_string().contains("no alive backends"));
    assert!(!loader.direct_mode.load(Ordering::Relaxed));

    // Call 2: FE recovered with 307 -> redirects to BE and succeeds!
    let ok2 = loader
        .load_batch("ods", "t1", "lbl_2", &rows, WriteMode::Upsert, true, false)
        .await
        .unwrap();
    assert_eq!(ok2.response.number_loaded_rows, 1);

    // Call 3: Even if direct_mode was previously true, a 307 redirect resets direct_mode=false and succeeds!
    loader.direct_mode.store(true, Ordering::Relaxed);
    let ok3 = loader
        .load_batch("ods", "t1", "lbl_3", &rows, WriteMode::Upsert, true, false)
        .await
        .unwrap();
    assert_eq!(ok3.response.number_loaded_rows, 1);
    assert!(!loader.direct_mode.load(Ordering::Relaxed));

    fe_server.await.unwrap();
    assert_eq!(be_server.await.unwrap(), 2);
}

#[tokio::test]
async fn replace_mode_sends_delete_sign_and_2pc_label_uses_table_endpoint_and_deadline_decrements() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    // 1. Direct loader with WriteMode::Replace on Unique table emits __DORIS_DELETE_SIGN__:1
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = tokio::spawn(async move {
        let mut seen_paths = Vec::new();
        let mut seen_timeouts: Vec<u64> = Vec::new();
        let mut seen_bodies = Vec::new();
        // req 0: probe (200 ok)
        // req 1: Replace batch attempt 1 -> 503 (triggers retry sleep 2s)
        // req 2: Replace batch attempt 2 -> 200 Success (timeout must have decremented!)
        // req 3: finish_2pc_by_label_for_table -> checks /api/ods/t1/_stream_load_2pc
        // req 4: finish_2pc_by_label -> checks /api/ods/_stream_load_2pc
        for req_idx in 0..5 {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = Vec::new();
            let mut tmp = [0u8; 4096];
            let mut header_end = None;
            let mut content_len = 0usize;
            loop {
                let n = sock.read(&mut tmp).await.unwrap();
                if n == 0 {
                    break;
                }
                buf.extend_from_slice(&tmp[..n]);
                if header_end.is_none() {
                    if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                        header_end = Some(pos + 4);
                        let hdr = String::from_utf8_lossy(&buf[..pos]);
                        for line in hdr.lines() {
                            if let Some((k, v)) = line.split_once(':') {
                                if k.eq_ignore_ascii_case("content-length") {
                                    content_len = v.trim().parse().unwrap_or(0);
                                }
                            }
                        }
                    }
                }
                if let Some(he) = header_end {
                    if buf.len() >= he + content_len {
                        break;
                    }
                }
            }
            let he = header_end.unwrap_or(buf.len());
            let hdr_str = String::from_utf8_lossy(&buf[..he]);
            if let Some(first_line) = hdr_str.lines().next() {
                if let Some(path) = first_line.split_whitespace().nth(1) {
                    seen_paths.push(path.to_string());
                }
            }
            for line in hdr_str.lines() {
                if let Some((k, v)) = line.split_once(':') {
                    if k.eq_ignore_ascii_case("timeout") {
                        if let Ok(t) = v.trim().parse::<u64>() {
                            seen_timeouts.push(t);
                        }
                    }
                }
            }
            if req_idx == 1 || req_idx == 2 {
                seen_bodies.push(String::from_utf8_lossy(&buf[he..]).into_owned());
            }
            let resp = match req_idx {
                0 => {
                    let json = r#"{"Status":"Success","Label":"p","NumberLoadedRows":0}"#;
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        json.len(),
                        json
                    )
                }
                1 => "HTTP/1.1 503 Service Unavailable\r\nContent-Length: 4\r\nConnection: close\r\n\r\nbusy".to_string(),
                2 => {
                    let json = r#"{"Status":"Success","Label":"rep_1","NumberLoadedRows":1}"#;
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        json.len(),
                        json
                    )
                }
                _ => {
                    let json = r#"{"status":"Success","msg":"ok"}"#;
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        json.len(),
                        json
                    )
                }
            };
            sock.write_all(resp.as_bytes()).await.unwrap();
            let _ = sock.shutdown().await;
        }
        (seen_paths, seen_timeouts, seen_bodies)
    });

    let ds = DataSourceSpec {
        id: 1,
        name: "doris-replace-2pc".into(),
        engine_type: rustcdc_protocol::EngineType::Doris,
        protocol: Some("http".into()),
        host: "127.0.0.1".into(),
        port: 9030,
        http_port: Some(port),
        database: "ods".into(),
        username: "root".into(),
        password: "".into(),
        verify_ssl: false,
        extra_config: BTreeMap::new(),
    };
    let loader = DorisStreamLoader::new(ds, &EffectiveAdvancedParams::default()).unwrap();
    let del_row = vec![DorisBatchRow {
        columns: vec!["id".into()],
        values: vec![CellValue::Int(9)],
        op: DmlOp::Delete,
    }];
    loader
        .load_batch_with_schema_options_and_deadline(
            "ods",
            "t1",
            "rep_1",
            &del_row,
            WriteMode::Replace,
            true,
            false,
            false,
            None,
            Some(10),
        )
        .await
        .unwrap();
    loader
        .finish_2pc_by_label_for_table("ods", "t1", "rep_1", true)
        .await
        .unwrap();
    loader
        .finish_2pc_by_label("ods", "rep_1", true)
        .await
        .unwrap();

    let (paths, timeouts, bodies) = server.await.unwrap();
    assert!(
        bodies[0].contains("\"__DORIS_DELETE_SIGN__\":1"),
        "Replace mode DELETE must carry __DORIS_DELETE_SIGN__:1, got {}",
        bodies[0]
    );
    assert!(
        timeouts.len() >= 3 && timeouts[2] < timeouts[1],
        "timeout header must decrement across retries: {:?}",
        timeouts
    );
    assert_eq!(paths[3], "/api/ods/t1/_stream_load_2pc");
    assert_eq!(paths[4], "/api/ods/_stream_load_2pc");

    // Direct load_batch_with_options(partial_columns=true) rejects heterogeneous columns fail-fast
    let hetero = vec![
        DorisBatchRow {
            columns: vec!["id".into(), "a".into()],
            values: vec![CellValue::Int(1), CellValue::Int(2)],
            op: DmlOp::Update,
        },
        DorisBatchRow {
            columns: vec!["id".into(), "b".into()],
            values: vec![CellValue::Int(3), CellValue::Int(4)],
            op: DmlOp::Update,
        },
    ];
    let hetero_err = loader
        .load_batch_with_options("ods", "t1", "lbl_het", &hetero, WriteMode::Upsert, true, false, true)
        .await
        .unwrap_err();
    assert!(hetero_err.to_string().contains("partial_columns=true"));
}

#[tokio::test]
async fn stream_load_respects_omit_null_fields_default_true_and_false_override() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();

    let server = tokio::spawn(async move {
        let mut captured: Vec<(String, String)> = Vec::new();
        for _ in 0..4 {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut req_buf = Vec::new();
            let mut tmp = [0u8; 4096];
            let mut header_end = None;
            let mut content_len = 0usize;
            loop {
                let n = sock.read(&mut tmp).await.unwrap();
                if n == 0 {
                    break;
                }
                req_buf.extend_from_slice(&tmp[..n]);
                if header_end.is_none() {
                    if let Some(pos) = req_buf.windows(4).position(|w| w == b"\r\n\r\n") {
                        header_end = Some(pos + 4);
                        let hdrs = String::from_utf8_lossy(&req_buf[..pos]);
                        for line in hdrs.lines() {
                            if let Some((k, v)) = line.split_once(':') {
                                if k.eq_ignore_ascii_case("content-length") {
                                    content_len = v.trim().parse().unwrap_or(0);
                                }
                            }
                        }
                        if hdrs.to_ascii_lowercase().contains("expect: 100-continue") {
                            let _ = sock.write_all(b"HTTP/1.1 100 Continue\r\n\r\n").await;
                        }
                    }
                }
                if let Some(hend) = header_end {
                    if req_buf.len() >= hend + content_len {
                        break;
                    }
                }
            }
            let hend = header_end.unwrap();
            let hdrs = String::from_utf8_lossy(&req_buf[..hend]).to_string();
            let body = String::from_utf8_lossy(&req_buf[hend..hend + content_len]).to_string();
            if !body.is_empty() {
                let cols_hdr = hdrs
                    .lines()
                    .find_map(|l| {
                        let (k, v) = l.split_once(':')?;
                        k.eq_ignore_ascii_case("columns").then(|| v.trim().to_string())
                    })
                    .unwrap_or_default();
                captured.push((cols_hdr, body));
            }

            let resp_body = if content_len == 0 {
                r#"{"Status":"Success","Label":"probe","NumberLoadedRows":0}"#
            } else {
                r#"{"Status":"Success","Message":"OK","NumberTotalRows":1,"NumberLoadedRows":1,"NumberFilteredRows":0}"#
            };
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                resp_body.len(),
                resp_body
            );
            let _ = sock.write_all(resp.as_bytes()).await;
            let _ = sock.shutdown().await;
        }
        captured
    });

    let ds = DataSourceSpec {
        id: 100,
        name: "doris_omit_test".into(),
        engine_type: rustcdc_protocol::EngineType::Doris,
        protocol: Some("http".into()),
        host: "127.0.0.1".into(),
        port: 9030,
        http_port: Some(port),
        database: "ods".into(),
        username: "root".into(),
        password: "".into(),
        verify_ssl: false,
        extra_config: BTreeMap::new(),
    };
    let rows = vec![DorisBatchRow {
        columns: vec!["id".into(), "status".into(), "remark".into()],
        values: vec![CellValue::Int(1), CellValue::Null, CellValue::String("a".into())],
        op: DmlOp::Insert,
    }];

    let loader_default =
        DorisStreamLoader::new(ds.clone(), &EffectiveAdvancedParams::default()).unwrap();
    loader_default
        .load_batch("ods", "t1", "lbl_omit_1", &rows, WriteMode::Upsert, true, false)
        .await
        .unwrap();

    let adv_keep = EffectiveAdvancedParams::from_maps(&[&BTreeMap::from([(
        "doris.stream_load.omit_null_fields".to_string(),
        "false".to_string(),
    )])]);
    let loader_keep = DorisStreamLoader::new(ds, &adv_keep).unwrap();
    loader_keep
        .load_batch("ods", "t1", "lbl_omit_2", &rows, WriteMode::Upsert, true, false)
        .await
        .unwrap();

    let captured = server.await.unwrap();
    assert_eq!(captured.len(), 2);
    assert!(captured[0].0.contains("`status`"));
    let v0: serde_json::Value = serde_json::from_str(captured[0].1.trim()).unwrap();
    assert!(!v0.as_object().unwrap().contains_key("status"));
    assert_eq!(v0["remark"], "a");
    assert!(captured[1].0.contains("`status`"));
    let v1: serde_json::Value = serde_json::from_str(captured[1].1.trim()).unwrap();
    assert!(v1.as_object().unwrap().contains_key("status"));
    assert!(v1["status"].is_null());
}

#[tokio::test]
async fn doris_copy_into_executes_upload_307_stage_put_and_copy_query_commit() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();

    let server = tokio::spawn(async move {
        let mut seen_requests: Vec<(String, String)> = Vec::new();
        for step in 0..3 {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = vec![0u8; 65536];
            let n = sock.read(&mut buf).await.unwrap();
            let req = String::from_utf8_lossy(&buf[..n]).to_string();
            let first_line = req.lines().next().unwrap_or_default().to_string();
            let body = req
                .split_once("\r\n\r\n")
                .map(|(_, b)| b.to_string())
                .unwrap_or_default();
            seen_requests.push((first_line.clone(), body));
            let resp = match step {
                0 => format!(
                    "HTTP/1.1 307 Temporary Redirect\r\nLocation: http://127.0.0.1:{}/stage/lbl_copy_1.json\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                    port
                ),
                1 => "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_string(),
                _ => {
                    let json = r#"{"code":0,"msg":"Success","data":{"result":{"state":"FINISHED","loadedRows":"2","filterRows":"0"}}}"#;
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        json.len(),
                        json
                    )
                }
            };
            sock.write_all(resp.as_bytes()).await.unwrap();
        }
        seen_requests
    });

    let ds = DataSourceSpec {
        id: 1,
        name: "doris_cloud".into(),
        engine_type: rustcdc_protocol::EngineType::Doris,
        protocol: Some("http".into()),
        host: "127.0.0.1".into(),
        port: 9030,
        http_port: Some(port),
        database: "ods".into(),
        username: "root".into(),
        password: "pwd".into(),
        verify_ssl: false,
        extra_config: BTreeMap::new(),
    };
    let adv = EffectiveAdvancedParams::from_maps(&[&BTreeMap::from([(
        "doris.load_method".to_string(),
        "copy_into".to_string(),
    )])]);
    let loader = DorisStreamLoader::new(ds, &adv).unwrap();
    let rows = vec![
        DorisBatchRow {
            columns: vec!["id".into(), "name".into()],
            values: vec![CellValue::Int(1), CellValue::String("alice".into())],
            op: DmlOp::Insert,
        },
        DorisBatchRow {
            columns: vec!["id".into(), "name".into()],
            values: vec![CellValue::Int(2), CellValue::String("bob".into())],
            op: DmlOp::Insert,
        },
    ];
    let outcome = loader
        .load_batch("ods", "users", "lbl_copy_1", &rows, WriteMode::Append, false, false)
        .await
        .unwrap();
    assert_eq!(outcome.response.number_loaded_rows, 2);
    assert_eq!(outcome.response.number_filtered_rows, 0);

    let reqs = server.await.unwrap();
    assert_eq!(reqs.len(), 3);
    assert!(reqs[0].0.starts_with("PUT /copy/upload"));
    assert!(reqs[1].0.starts_with("PUT /stage/lbl_copy_1.json"));
    assert!(reqs[1].1.contains("\"alice\""));
    assert!(reqs[2].0.starts_with("POST /copy/query"));
    assert!(reqs[2].1.contains("COPY INTO `ods`.`users`"));
}

#[tokio::test]
async fn fe_probe_strips_two_phase_commit_and_aborts_unexpected_2pc_probe_txn() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();

    let server = tokio::spawn(async move {
        // 0: empty probe -> must NOT send `two_phase_commit`; simulate proxy unexpectedly returning 2PC TxnId=777
        // 1: automatic best-effort 2PC abort for TxnId=777
        // 2: actual payload PUT -> MUST send `two_phase_commit: true`
        let mut seen: Vec<(String, BTreeMap<String, String>)> = Vec::new();
        for req_idx in 0..3 {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = Vec::new();
            let mut tmp = [0u8; 4096];
            let mut header_end = None;
            let mut content_len = 0usize;
            loop {
                let n = sock.read(&mut tmp).await.unwrap();
                if n == 0 {
                    break;
                }
                buf.extend_from_slice(&tmp[..n]);
                if header_end.is_none() {
                    if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                        header_end = Some(pos + 4);
                        let hdr = String::from_utf8_lossy(&buf[..pos]);
                        for line in hdr.lines() {
                            if let Some((k, v)) = line.split_once(':') {
                                if k.eq_ignore_ascii_case("content-length") {
                                    content_len = v.trim().parse().unwrap_or(0);
                                }
                            }
                        }
                    }
                }
                if let Some(he) = header_end {
                    if buf.len() >= he + content_len {
                        break;
                    }
                }
            }
            let he = header_end.unwrap_or(buf.len());
            let hdr_str = String::from_utf8_lossy(&buf[..he]);
            let path = hdr_str
                .lines()
                .next()
                .and_then(|l| l.split_whitespace().nth(1))
                .unwrap_or("")
                .to_string();
            let mut hdr_map = BTreeMap::new();
            for line in hdr_str.lines().skip(1) {
                if let Some((k, v)) = line.split_once(':') {
                    hdr_map.insert(k.trim().to_ascii_lowercase(), v.trim().to_string());
                }
            }
            seen.push((path, hdr_map));

            let json = match req_idx {
                0 => r#"{"TxnId":777,"Status":"Success","TwoPhaseCommit":"true","Label":"lbl_probe","NumberLoadedRows":0}"#,
                1 => r#"{"status":"Success","msg":"aborted"}"#,
                _ => r#"{"TxnId":778,"Status":"Success","Label":"lbl_biz","NumberLoadedRows":1}"#,
            };
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                json.len(),
                json
            );
            sock.write_all(resp.as_bytes()).await.unwrap();
            let _ = sock.shutdown().await;
        }
        seen
    });

    let ds = DataSourceSpec {
        id: 1,
        name: "doris-2pc-probe".into(),
        engine_type: rustcdc_protocol::EngineType::Doris,
        protocol: Some("http".into()),
        host: "127.0.0.1".into(),
        port: 9030,
        http_port: Some(port),
        database: "ods".into(),
        username: "root".into(),
        password: "".into(),
        verify_ssl: false,
        extra_config: BTreeMap::new(),
    };
    let loader = DorisStreamLoader::new(ds, &EffectiveAdvancedParams::default()).unwrap();
    let rows = [DorisBatchRow {
        columns: vec!["id".into()],
        values: vec![CellValue::Int(1)],
        op: DmlOp::Insert,
    }];
    let out = loader
        .load_batch("ods", "t1", "lbl_biz", &rows, WriteMode::Upsert, true, true)
        .await
        .unwrap();
    assert_eq!(out.response.txn_id, 778);

    let seen = server.await.unwrap();
    assert_eq!(seen.len(), 3);
    assert!(
        !seen[0].1.contains_key("two_phase_commit"),
        "probe headers must NOT contain two_phase_commit: {:?}",
        seen[0].1
    );
    assert_eq!(seen[1].1.get("txn_operation").map(String::as_str), Some("abort"));
    assert_eq!(seen[1].1.get("txn_id").map(String::as_str), Some("777"));
    assert_eq!(
        seen[2].1.get("two_phase_commit").map(String::as_str),
        Some("true")
    );
}

#[tokio::test]
async fn csv_headers_preserve_raw_tab_newline_and_copy_into_forces_json_and_resolves_relative_redirect() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    // 1. D-4: CSV Stream Load with raw "\t" / "\n" delimiters emits hex-escaped headers + enclose/escape
    let csv_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let csv_port = csv_listener.local_addr().unwrap().port();
    let csv_server = tokio::spawn(async move {
        let mut captured_headers: BTreeMap<String, String> = BTreeMap::new();
        let mut captured_body = String::new();
        for req_idx in 0..2 {
            let (mut sock, _) = csv_listener.accept().await.unwrap();
            let mut buf = Vec::new();
            let mut tmp = [0u8; 4096];
            let mut header_end = None;
            let mut content_len = 0usize;
            loop {
                let n = sock.read(&mut tmp).await.unwrap();
                if n == 0 {
                    break;
                }
                buf.extend_from_slice(&tmp[..n]);
                if header_end.is_none() {
                    if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                        header_end = Some(pos + 4);
                        let hdr = String::from_utf8_lossy(&buf[..pos]);
                        for line in hdr.lines() {
                            if let Some((k, v)) = line.split_once(':') {
                                if k.eq_ignore_ascii_case("content-length") {
                                    content_len = v.trim().parse().unwrap_or(0);
                                }
                            }
                        }
                        if hdr.to_ascii_lowercase().contains("expect: 100-continue") {
                            let _ = sock.write_all(b"HTTP/1.1 100 Continue\r\n\r\n").await;
                        }
                    }
                }
                if let Some(he) = header_end {
                    if buf.len() >= he + content_len {
                        break;
                    }
                }
            }
            let he = header_end.unwrap_or(buf.len());
            if req_idx == 1 {
                let hdr = String::from_utf8_lossy(&buf[..he]);
                for line in hdr.lines().skip(1) {
                    if let Some((k, v)) = line.split_once(':') {
                        captured_headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_string());
                    }
                }
                captured_body = String::from_utf8_lossy(&buf[he..he + content_len]).into_owned();
            }
            let json = r#"{"Status":"Success","Label":"csv_ok","NumberLoadedRows":1}"#;
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                json.len(),
                json
            );
            sock.write_all(resp.as_bytes()).await.unwrap();
            let _ = sock.shutdown().await;
        }
        (captured_headers, captured_body)
    });

    let ds_csv = DataSourceSpec {
        id: 1,
        name: "doris-csv".into(),
        engine_type: rustcdc_protocol::EngineType::Doris,
        protocol: Some("http".into()),
        host: "127.0.0.1".into(),
        port: 9030,
        http_port: Some(csv_port),
        database: "ods".into(),
        username: "root".into(),
        password: "".into(),
        verify_ssl: false,
        extra_config: BTreeMap::new(),
    };
    let mut adv_csv = EffectiveAdvancedParams::default();
    adv_csv
        .doris_stream_load_props
        .insert("format".into(), "csv".into());
    adv_csv
        .doris_stream_load_props
        .insert("column_separator".into(), "\t".into());
    adv_csv
        .doris_stream_load_props
        .insert("line_delimiter".into(), "\n".into());
    let loader_csv = DorisStreamLoader::new(ds_csv, &adv_csv).unwrap();
    let rows_csv = [DorisBatchRow {
        columns: vec!["a".into(), "b".into()],
        values: vec![CellValue::String("\\N".into()), CellValue::Null],
        op: DmlOp::Insert,
    }];
    loader_csv
        .load_batch("ods", "t1", "csv_ok", &rows_csv, WriteMode::Append, false, false)
        .await
        .unwrap();
    let (hdrs, body) = csv_server.await.unwrap();
    assert_eq!(hdrs.get("format").map(String::as_str), Some("csv"));
    assert_eq!(
        hdrs.get("column_separator").map(String::as_str),
        Some("\\x09")
    );
    assert_eq!(
        hdrs.get("line_delimiter").map(String::as_str),
        Some("\\x0a")
    );
    assert_eq!(hdrs.get("enclose").map(String::as_str), Some("\""));
    assert_eq!(hdrs.get("escape").map(String::as_str), Some("\\"));
    assert_eq!(body, "\"\\\\N\"\t\\N\n");

    // 2. D-5: COPY INTO with `format=csv` in extra_props still encodes JSON, resolves relative Location
    let copy_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let copy_port = copy_listener.local_addr().unwrap().port();
    let copy_server = tokio::spawn(async move {
        let mut seen = Vec::new();
        for step in 0..3 {
            let (mut sock, _) = copy_listener.accept().await.unwrap();
            let mut buf = vec![0u8; 65536];
            let n = sock.read(&mut buf).await.unwrap();
            let req = String::from_utf8_lossy(&buf[..n]).to_string();
            let first = req.lines().next().unwrap_or_default().to_string();
            let body = req
                .split_once("\r\n\r\n")
                .map(|(_, b)| b.to_string())
                .unwrap_or_default();
            seen.push((first, body));
            let resp = match step {
                0 => "HTTP/1.1 307 Temporary Redirect\r\nLocation: /stage/rel_copy.json\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_string(),
                1 => "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_string(),
                _ => {
                    let json = r#"{"code":0,"msg":"Success","data":{"result":{"state":"FINISHED","loadedRows":"1","filterRows":"0"}}}"#;
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        json.len(),
                        json
                    )
                }
            };
            sock.write_all(resp.as_bytes()).await.unwrap();
        }
        seen
    });

    let ds_copy = DataSourceSpec {
        id: 2,
        name: "doris-copy-csv-guard".into(),
        engine_type: rustcdc_protocol::EngineType::Doris,
        protocol: Some("http".into()),
        host: "127.0.0.1".into(),
        port: 9030,
        http_port: Some(copy_port),
        database: "ods".into(),
        username: "root".into(),
        password: "".into(),
        verify_ssl: false,
        extra_config: BTreeMap::new(),
    };
    let mut adv_copy = EffectiveAdvancedParams::from_maps(&[&BTreeMap::from([(
        "doris.load_method".to_string(),
        "copy_into".to_string(),
    )])]);
    adv_copy
        .doris_stream_load_props
        .insert("format".into(), "csv".into());
    let loader_copy = DorisStreamLoader::new(ds_copy, &adv_copy).unwrap();
    let rows_copy = [DorisBatchRow {
        columns: vec!["id".into(), "name".into()],
        values: vec![CellValue::Int(7), CellValue::String("alice".into())],
        op: DmlOp::Insert,
    }];
    loader_copy
        .load_batch("ods", "users", "rel_copy", &rows_copy, WriteMode::Append, false, false)
        .await
        .unwrap();
    let copy_reqs = copy_server.await.unwrap();
    assert!(copy_reqs[1].0.starts_with("PUT /stage/rel_copy.json"));
    let uploaded_json: serde_json::Value = serde_json::from_str(copy_reqs[1].1.trim()).unwrap();
    assert_eq!(uploaded_json["name"], "alice");
}

#[tokio::test]
async fn finish_2pc_retries_truncated_body_read_error_and_succeeds() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();

    let server = tokio::spawn(async move {
        for attempt in 0..2 {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut tmp = [0u8; 4096];
            let _ = sock.read(&mut tmp).await.unwrap();
            if attempt == 0 {
                // Advertise Content-Length: 100 but close immediately after 5 bytes -> body read Err!
                let _ = sock
                    .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\nConnection: close\r\n\r\n{\"st")
                    .await;
            } else {
                let json = r#"{"status":"Success","msg":"commit ok"}"#;
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    json.len(),
                    json
                );
                let _ = sock.write_all(resp.as_bytes()).await;
            }
            let _ = sock.shutdown().await;
        }
    });

    let ds = DataSourceSpec {
        id: 3,
        name: "doris-2pc-body-err".into(),
        engine_type: rustcdc_protocol::EngineType::Doris,
        protocol: Some("http".into()),
        host: "127.0.0.1".into(),
        port: 9030,
        http_port: Some(port),
        database: "ods".into(),
        username: "root".into(),
        password: "".into(),
        verify_ssl: false,
        extra_config: BTreeMap::new(),
    };
    let loader = DorisStreamLoader::new(ds, &EffectiveAdvancedParams::default()).unwrap();
    loader.finish_2pc("ods", 999, true).await.unwrap();
    server.await.unwrap();
}

#[tokio::test]
async fn partial_columns_preserves_explicit_null_and_blocks_reserved_headers() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let srv = tokio::spawn(async move {
        let mut captured = Vec::new();
        for _ in 0..2 {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = Vec::new();
            let mut tmp = [0u8; 4096];
            let mut hdr_end = None;
            let mut clen = 0usize;
            loop {
                let n = sock.read(&mut tmp).await.unwrap();
                if n == 0 {
                    break;
                }
                buf.extend_from_slice(&tmp[..n]);
                if hdr_end.is_none() {
                    if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                        hdr_end = Some(pos + 4);
                        let h = String::from_utf8_lossy(&buf[..pos]);
                        for l in h.lines() {
                            if let Some((k, v)) = l.split_once(':') {
                                if k.eq_ignore_ascii_case("content-length") {
                                    clen = v.trim().parse().unwrap_or(0);
                                }
                            }
                        }
                        if h.to_ascii_lowercase().contains("expect: 100-continue") {
                            let _ = sock.write_all(b"HTTP/1.1 100 Continue\r\n\r\n").await;
                        }
                    }
                }
                if let Some(he) = hdr_end {
                    if buf.len() >= he + clen {
                        break;
                    }
                }
            }
            let he = hdr_end.unwrap_or(buf.len());
            let hdrs = String::from_utf8_lossy(&buf[..he]).to_string();
            let body = String::from_utf8_lossy(&buf[he..]).to_string();
            if clen > 0 {
                captured.push((hdrs, body));
            }
            let resp_body = r#"{"Status":"Success","Message":"OK","NumberLoadedRows":1}"#;
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                resp_body.len(),
                resp_body
            );
            let _ = sock.write_all(resp.as_bytes()).await;
        }
        captured
    });

    let ds = DataSourceSpec {
        id: 101,
        name: "doris_partial_null".into(),
        engine_type: rustcdc_protocol::EngineType::Doris,
        protocol: Some("http".into()),
        host: "127.0.0.1".into(),
        port: 9030,
        http_port: Some(port),
        database: "ods".into(),
        username: "root".into(),
        password: "".into(),
        verify_ssl: false,
        extra_config: BTreeMap::new(),
    };
    let mut adv = EffectiveAdvancedParams {
        doris_omit_null_fields: true,
        ..Default::default()
    };
    adv.doris_stream_load_props
        .insert("jsonpaths".into(), "[\"$.id\"]".into());
    adv.doris_stream_load_props
        .insert("Host".into(), "evil.example.com".into());
    let loader = DorisStreamLoader::new(ds, &adv).unwrap();
    let rows = vec![DorisBatchRow {
        columns: vec!["id".into(), "status".into()],
        values: vec![CellValue::Int(1), CellValue::Null],
        op: DmlOp::Update,
    }];
    loader
        .load_batch_with_options(
            "ods",
            "t1",
            "lbl_partial_null",
            &rows,
            WriteMode::Upsert,
            true,
            false,
            true,
        )
        .await
        .unwrap();

    let captured = srv.await.unwrap();
    assert_eq!(captured.len(), 1);
    let (hdrs, body) = &captured[0];
    let lower_hdrs = hdrs.to_ascii_lowercase();
    assert!(
        !lower_hdrs.contains("jsonpaths:"),
        "reserved jsonpaths header must be stripped: {hdrs}"
    );
    assert!(
        !lower_hdrs.contains("evil.example.com"),
        "reserved Host header override must be stripped: {hdrs}"
    );
    let v: serde_json::Value = serde_json::from_str(body.trim()).unwrap();
    assert!(
        v.as_object().unwrap().contains_key("status") && v["status"].is_null(),
        "partial_columns=true MUST preserve explicit null field instead of omitting it: {body}"
    );
}
