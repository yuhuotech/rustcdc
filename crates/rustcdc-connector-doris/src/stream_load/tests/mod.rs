mod http;

use super::encoding::write_cell_json;
use super::loader::{
    classify_doris_retry, compute_remaining_deadline_secs, is_confirmed_direct_be_probe_response,
    is_retryable_doris_load_error,
};
use super::two_pc::{is_retryable_2pc_error, parse_2pc_response};
use super::types::RetryAction;
use super::url_label::{build_probe_label, format_host_for_url, is_loopback_host, truncate_chars};
use super::*;
use reqwest::header::HeaderValue;
use serde_json::Value as JsonValue;
use std::collections::BTreeMap;
use std::time::Duration;
use rustcdc_protocol::{CellValue, DmlOp};

#[test]
fn parses_doris_2pc_responses() {
    assert!(parse_2pc_response(r#"{"status": "Success", "msg": "transaction [12] commit successfully."}"#, 200, 12, "commit", true).is_ok());
    assert!(parse_2pc_response(r#"{"Status":"Success","Message":"OK"}"#, 200, 12, "commit", true).is_ok());
    assert!(parse_2pc_response(r#"{"status": "Fail", "msg": "transaction [12] is already visible"}"#, 200, 12, "commit", true).is_ok());
    assert!(parse_2pc_response(r#"{"status": "Fail", "msg": "transaction [12] is already aborted"}"#, 200, 12, "abort", false).is_ok());
    assert!(parse_2pc_response(r#"{"status": "Fail", "msg": "txn not found"}"#, 200, 12, "abort", false).is_ok());
    assert!(parse_2pc_response(r#"{"status": "Fail", "msg": "txn not found"}"#, 200, 12, "commit", true).is_err());
    assert!(parse_2pc_response("", 307, 12, "commit", true).is_err());

    assert_eq!(
        classify_doris_retry("Label Already Exists", Some("PREPARE"), "Label [x] has already been used."),
        RetryAction::SameLabel
    );
    assert_eq!(
        classify_doris_retry("Label Already Exists", Some("RUNNING"), "Label [x] has already been used."),
        RetryAction::SameLabel
    );
    assert_eq!(
        classify_doris_retry("Label Already Exists", Some("ABORTED"), "Label [x] has already been used."),
        RetryAction::FreshLabel
    );
    assert_eq!(
        classify_doris_retry("Label Already Exists", Some("CANCELLED"), "Label [x] has already been used."),
        RetryAction::FreshLabel
    );
    assert_eq!(
        classify_doris_retry("Label Already Exists", Some("CANCELED"), "Label [x] has already been used."),
        RetryAction::FreshLabel
    );

    // D-2: Uncertain outcome errors MUST retry with SameLabel for Doris idempotency
    for uncertain in [
        "503 Service Unavailable",
        "connection reset by peer",
        "broken pipe while sending",
        "request timed out",
    ] {
        assert_eq!(
            classify_doris_retry("Fail", None, uncertain),
            RetryAction::SameLabel,
            "uncertain error should use SameLabel: {}",
            uncertain
        );
    }
    // Definite server rejections use FreshLabel
    assert_eq!(
        classify_doris_retry("Fail", None, "too many versions (-235)"),
        RetryAction::FreshLabel
    );
    assert_eq!(
        classify_doris_retry("Fail", None, "MEM_LIMIT_EXCEEDED"),
        RetryAction::FreshLabel
    );

    // D-8: Non-2xx HTTP status must NEVER match substring success fallback
    assert!(parse_2pc_response(
        "502 proxy error body echoing \"status\":\"Success\"",
        502,
        12,
        "commit",
        true
    )
    .is_err());
    assert!(parse_2pc_response(
        "raw ok \"Status\":\"Success\"",
        200,
        12,
        "commit",
        true
    )
    .is_ok());
}

#[test]
fn rewrites_loopback_be_redirect_to_fe_host() {
    let rewritten = rewrite_be_url(
        "http://127.0.0.1:8040/api/test_db/users/_stream_load",
        "10.103.1.3",
        None,
    )
    .unwrap();
    assert_eq!(
        rewritten,
        "http://10.103.1.3:8040/api/test_db/users/_stream_load"
    );

    let non_loopback = rewrite_be_url(
        "http://10.103.1.8:8040/api/test_db/users/_stream_load",
        "10.103.1.3",
        None,
    )
    .unwrap();
    assert_eq!(
        non_loopback,
        "http://10.103.1.8:8040/api/test_db/users/_stream_load"
    );

    let overridden = rewrite_be_url(
        "http://10.103.1.8:8040/api/test_db/users/_stream_load",
        "10.103.1.3",
        Some("doris-be.internal"),
    )
    .unwrap();
    assert_eq!(
        overridden,
        "http://doris-be.internal:8040/api/test_db/users/_stream_load"
    );

    // Relative Location resolved against FE base URL
    let rel = rewrite_be_url_with_base(
        "/api/test_db/users/_stream_load?be=1",
        Some("http://10.103.1.3:8030/api/test_db/users/_stream_load"),
        "10.103.1.3",
        None,
    )
    .unwrap();
    assert_eq!(
        rel,
        "http://10.103.1.3:8030/api/test_db/users/_stream_load?be=1"
    );
}

#[test]
fn identifies_retryable_2pc_json_errors() {
    assert!(is_retryable_2pc_error(
        r#"{"status":"Fail","msg":"transaction publish timeout"}"#
    ));
    assert!(is_retryable_2pc_error(
        r#"{"status":"Fail","msg":"FE is not master, please try again"}"#
    ));
    assert!(is_retryable_2pc_error(
        r#"{"status":"Fail","msg":"fail to connect to BE"}"#
    ));
    assert!(!is_retryable_2pc_error(
        r#"{"status":"Fail","msg":"transaction [12] not found"}"#
    ));
}

#[test]
fn encodes_ndjson_with_doris_delete_sign() {
    let rows = vec![
        DorisBatchRow {
            columns: vec!["id".into(), "name".into()],
            values: vec![CellValue::Int(1), CellValue::String("alice".into())],
            op: DmlOp::Insert,
        },
        DorisBatchRow {
            columns: vec!["id".into(), "name".into()],
            values: vec![CellValue::Int(2), CellValue::Null],
            op: DmlOp::Delete,
        },
    ];
    let (bytes, cols) = DorisStreamLoader::encode_json_lines(&rows, true).unwrap();
    assert_eq!(cols, vec!["id", "name", "__DORIS_DELETE_SIGN__"]);
    let text = String::from_utf8(bytes).unwrap();
    let lines: Vec<&str> = text.lines().collect();
    assert_eq!(lines.len(), 2);
    let v0: JsonValue = serde_json::from_str(lines[0]).unwrap();
    let v1: JsonValue = serde_json::from_str(lines[1]).unwrap();
    assert_eq!(v0["__DORIS_DELETE_SIGN__"], 0);
    assert_eq!(v1["__DORIS_DELETE_SIGN__"], 1);
}

#[test]
fn redacts_url_credentials_and_identifies_retryable_errors() {
    let safe = redact_url_credentials("http://admin:SuperSecret123@10.0.0.5:8040/api/db/t/_stream_load");
    assert!(!safe.contains("SuperSecret123"));
    assert!(!safe.contains("admin"));
    assert!(safe.contains("10.0.0.5:8040/api/db/t/_stream_load"));

    assert!(is_retryable_doris_load_error("Fail", "errCode = 2, detailMessage = [TOO_MANY_VERSIONS] too many versions (-235)"));
    assert!(is_retryable_doris_load_error("Fail", "Memory limit exceeded on BE"));
    assert!(is_retryable_doris_load_error(
        "Fail",
        "errCode = 2, detailMessage = (127.0.0.1)[MEM_LIMIT_EXCEEDED]Cancel Top Memory task: execute again after enough memory"
    ));
    assert!(!is_retryable_doris_load_error("Fail", "[DATA_QUALITY_ERROR] too many filtered rows"));
}

#[test]
fn gzip_streaming_ndjson_roundtrips_cleanly() {
    use flate2::read::GzDecoder;
    use std::io::Read;

    let rows = vec![
        DorisBatchRow {
            columns: vec!["id".into(), "name".into(), "amt".into()],
            values: vec![
                CellValue::Int(1),
                CellValue::String("a\"b\\c\n".into()),
                CellValue::Float(12.5),
            ],
            op: DmlOp::Insert,
        },
        DorisBatchRow {
            columns: vec!["id".into(), "name".into(), "amt".into()],
            values: vec![CellValue::Int(2), CellValue::Null, CellValue::Float(f64::NAN)],
            op: DmlOp::Delete,
        },
    ];
    let (gz, cols) = DorisStreamLoader::encode_json_lines_gzip(&rows, true).unwrap();
    assert_eq!(cols, vec!["id", "name", "amt", "__DORIS_DELETE_SIGN__"]);
    let mut plain = String::new();
    GzDecoder::new(gz.as_slice()).read_to_string(&mut plain).unwrap();
    let lines: Vec<&str> = plain.lines().collect();
    assert_eq!(lines.len(), 2);
    let v0: JsonValue = serde_json::from_str(lines[0]).unwrap();
    let v1: JsonValue = serde_json::from_str(lines[1]).unwrap();
    assert_eq!(v0["name"], "a\"b\\c\n");
    assert_eq!(v0["__DORIS_DELETE_SIGN__"], 0);
    assert!(v1["amt"].is_null());
    assert_eq!(v1["__DORIS_DELETE_SIGN__"], 1);
}

#[test]
fn builds_utf8_chinese_columns_header_without_error() {
    let cols_header = ["ID", "人员类型", "身份证号", "姓名中文"]
        .iter()
        .map(|c| format!("`{}`", c))
        .collect::<Vec<_>>()
        .join(",");
    let hv = HeaderValue::from_bytes(cols_header.as_bytes()).expect("UTF-8 columns header");
    assert_eq!(hv.as_bytes(), cols_header.as_bytes());
}

#[test]
fn retry_label_sanitizes_charset_and_enforces_128_byte_limit() {
    let dirty = format!("xsync/任务:{}", "a".repeat(140));
    let clean = sanitize_doris_label(&dirty);
    assert!(clean.len() <= 128);
    assert!(clean
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-'));

    let retried = build_retry_label(&dirty, 12);
    assert!(retried.len() <= 128);
    assert!(retried.ends_with("_r12"));
    assert!(retried
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-'));
}

#[test]
fn encodes_bytes_deterministically_as_hex_and_validates_partial_columns_homogeneity() {
    // UTF-8 bytes "deadbeef" must NOT collide with raw binary [0xde, 0xad, 0xbe, 0xef]
    let rows = vec![
        DorisBatchRow {
            columns: vec!["id".into(), "raw".into()],
            values: vec![CellValue::Int(1), CellValue::Bytes(b"deadbeef".to_vec())],
            op: DmlOp::Insert,
        },
        DorisBatchRow {
            columns: vec!["id".into(), "raw".into()],
            values: vec![
                CellValue::Int(2),
                CellValue::Bytes(vec![0xde, 0xad, 0xbe, 0xef]),
            ],
            op: DmlOp::Insert,
        },
    ];
    let (encoded, _) = DorisStreamLoader::encode_json_lines(&rows, false).unwrap();
    let txt = String::from_utf8(encoded).unwrap();
    let lines: Vec<&str> = txt.lines().collect();
    let v0: JsonValue = serde_json::from_str(lines[0]).unwrap();
    let v1: JsonValue = serde_json::from_str(lines[1]).unwrap();
    assert_eq!(v0["raw"], "6465616462656566");
    assert_eq!(v1["raw"], "deadbeef");
    assert_ne!(v0["raw"], v1["raw"]);

    // Homogeneous partial columns pass; heterogeneous partial columns fail fast
    assert!(validate_partial_columns_homogeneous("ods", "t1", &rows).is_ok());
    let hetero = vec![
        DorisBatchRow {
            columns: vec!["id".into(), "name".into()],
            values: vec![CellValue::Int(1), CellValue::String("a".into())],
            op: DmlOp::Update,
        },
        DorisBatchRow {
            columns: vec!["id".into(), "amt".into()],
            values: vec![CellValue::Int(2), CellValue::Int(10)],
            op: DmlOp::Update,
        },
    ];
    assert!(validate_partial_columns_homogeneous("ods", "t1", &hetero).is_err());
}

#[test]
fn zero_copy_row_refs_encode_identically_to_owned_rows() {
    let cols = vec!["id".to_string(), "name".to_string()];
    let vals1 = vec![CellValue::Int(1), CellValue::String("alice".into())];
    let vals2 = vec![CellValue::Int(2), CellValue::String("bob".into())];
    let owned = vec![
        DorisBatchRow {
            columns: cols.clone(),
            values: vals1.clone(),
            op: DmlOp::Insert,
        },
        DorisBatchRow {
            columns: cols.clone(),
            values: vals2.clone(),
            op: DmlOp::Delete,
        },
    ];
    let refs = vec![
        DorisBatchRowRef {
            columns: &cols,
            values: &vals1,
            op: DmlOp::Insert,
        },
        DorisBatchRowRef {
            columns: &cols,
            values: &vals2,
            op: DmlOp::Delete,
        },
    ];
    let (owned_json, owned_cols) = DorisStreamLoader::encode_json_lines(&owned, true).unwrap();
    let (ref_json, ref_cols) = DorisStreamLoader::encode_json_lines_refs(&refs, true).unwrap();
    assert_eq!(owned_json, ref_json);
    assert_eq!(owned_cols, ref_cols);

    let (owned_gz, owned_gz_cols) =
        DorisStreamLoader::encode_json_lines_gzip(&owned, true).unwrap();
    let (ref_gz, ref_gz_cols) =
        DorisStreamLoader::encode_json_lines_gzip_refs(&refs, true).unwrap();
    assert_eq!(owned_gz, ref_gz);
    assert_eq!(owned_gz_cols, ref_gz_cols);
}

#[test]
fn label_and_host_pure_helpers_handle_boundaries_and_ipv6() {
    assert_eq!(truncate_chars("你好世界", 2), "你好");
    assert_eq!(truncate_chars("abc", 10), "abc");
    assert_eq!(truncate_chars("abc", 0), "");

    assert_eq!(sanitize_doris_label_with_max("", 128), "xsync");
    assert_eq!(sanitize_doris_label_with_max("abcdef", 0), "a");
    assert_eq!(
        sanitize_doris_label_with_max(&"x".repeat(200), 200).len(),
        128
    );
    assert_eq!(build_retry_label("batch/1", 0), "batch_1");

    assert_eq!(build_probe_label("batch_1"), "batch_1_probe");
    let long_probe = build_probe_label(&"a".repeat(128));
    assert_eq!(long_probe.len(), 128);
    assert!(long_probe.ends_with("_probe"));

    assert_eq!(format_host_for_url(" 10.0.0.1 "), "10.0.0.1");
    assert_eq!(format_host_for_url("::1"), "[::1]");
    assert_eq!(format_host_for_url("[::1]"), "[::1]");
    assert_eq!(format_host_for_url("2001:db8::1"), "[2001:db8::1]");

    assert!(is_loopback_host("localhost"));
    assert!(is_loopback_host("LOCALHOST"));
    assert!(is_loopback_host("127.0.0.1"));
    assert!(is_loopback_host("::1"));
    assert!(is_loopback_host("[::1]"));
    assert!(is_loopback_host("0.0.0.0"));
    assert!(!is_loopback_host("10.0.0.1"));

    let host_port_ov = rewrite_be_url(
        "http://10.103.1.8:8040/api/db/t/_stream_load",
        "10.103.1.3",
        Some("10.103.1.9:8041"),
    )
    .unwrap();
    assert_eq!(
        host_port_ov,
        "http://10.103.1.9:8041/api/db/t/_stream_load"
    );

    let ipv6_fe = rewrite_be_url(
        "http://127.0.0.1:8040/api/db/t/_stream_load",
        "2001:db8::1",
        None,
    )
    .unwrap();
    assert_eq!(ipv6_fe, "http://[2001:db8::1]:8040/api/db/t/_stream_load");

    let loopback_fe = rewrite_be_url(
        "http://127.0.0.1:8040/api/db/t/_stream_load",
        "localhost",
        None,
    )
    .unwrap();
    assert_eq!(loopback_fe, "http://127.0.0.1:8040/api/db/t/_stream_load");

    assert!(rewrite_be_url("/relative/path", "10.0.0.1", None).is_err());
    assert_eq!(redact_url_credentials("not a url"), "<invalid-url>");

    // D-9: IPv6 redirect_host_override preserves original BE port for bare IPv6 and supports [ipv6]:port
    assert_eq!(
        rewrite_be_url(
            "http://10.0.0.8:8040/api/db/t/_stream_load",
            "10.0.0.3",
            Some("2001:db8::8040"),
        )
        .unwrap(),
        "http://[2001:db8::8040]:8040/api/db/t/_stream_load"
    );
    assert_eq!(
        rewrite_be_url(
            "http://10.0.0.8:8040/api/db/t/_stream_load",
            "10.0.0.3",
            Some("::1"),
        )
        .unwrap(),
        "http://[::1]:8040/api/db/t/_stream_load"
    );
    assert_eq!(
        rewrite_be_url(
            "http://10.0.0.8:8040/api/db/t/_stream_load",
            "10.0.0.3",
            Some("[2001:db8::1]:9040"),
        )
        .unwrap(),
        "http://[2001:db8::1]:9040/api/db/t/_stream_load"
    );
    assert_eq!(
        rewrite_be_url(
            "http://10.0.0.8:8040/api/db/t/_stream_load",
            "10.0.0.3",
            Some("[2001:db8::1]"),
        )
        .unwrap(),
        "http://[2001:db8::1]:8040/api/db/t/_stream_load"
    );

    // D-10: Truncated sanitize/retry/probe labels append deterministic hash suffix so long labels never collide
    let long_a = format!("{}_tail_A", "x".repeat(130));
    let long_b = format!("{}_tail_B", "x".repeat(130));
    let sa = sanitize_doris_label(&long_a);
    let sb = sanitize_doris_label(&long_b);
    assert_eq!(sa.len(), 128);
    assert_eq!(sb.len(), 128);
    assert_ne!(sa, sb);
    assert_eq!(sa, sanitize_doris_label(&long_a));

    let mid_a = format!("{}_1", "y".repeat(122));
    let mid_b = format!("{}_2", "y".repeat(122));
    let ra = build_retry_label(&mid_a, 1000);
    let rb = build_retry_label(&mid_b, 1000);
    assert_eq!(ra.len(), 128);
    assert_eq!(rb.len(), 128);
    assert!(ra.ends_with("_r1000"));
    assert!(rb.ends_with("_r1000"));
    assert_ne!(ra, rb);

    let pa = build_probe_label(&mid_a);
    let pb = build_probe_label(&mid_b);
    assert_eq!(pa.len(), 128);
    assert_eq!(pb.len(), 128);
    assert!(pa.ends_with("_probe"));
    assert!(pb.ends_with("_probe"));
    assert_ne!(pa, pb);
}

#[test]
fn direct_probe_detection_and_deadline_and_cell_json_encoding() {
    let mk_resp = |status: &str, existing: Option<&str>| StreamLoadResponse {
        txn_id: 0,
        label: "l".into(),
        status: status.into(),
        existing_job_status: existing.map(str::to_string),
        message: String::new(),
        number_total_rows: 0,
        number_loaded_rows: 0,
        number_filtered_rows: 0,
        number_unselected_rows: 0,
        load_bytes: 0,
        load_time_ms: 0,
        error_url: None,
    };
    assert!(is_confirmed_direct_be_probe_response(&mk_resp("Success", None)));
    assert!(is_confirmed_direct_be_probe_response(&mk_resp(
        "Publish Timeout",
        None
    )));
    for st in ["FINISHED", "VISIBLE", "COMMITTED", "PRECOMMITTED"] {
        assert!(is_confirmed_direct_be_probe_response(&mk_resp(
            "Label Already Exists",
            Some(st)
        )));
    }
    assert!(!is_confirmed_direct_be_probe_response(&mk_resp(
        "Label Already Exists",
        Some("PREPARE")
    )));
    assert!(!is_confirmed_direct_be_probe_response(&mk_resp("Fail", None)));

    assert_eq!(
        compute_remaining_deadline_secs(None, 600, "db", "t", "lbl").unwrap(),
        600
    );
    let soon = tokio::time::Instant::now() + Duration::from_secs(5);
    let rem_soon = compute_remaining_deadline_secs(Some(soon), 600, "db", "t", "lbl").unwrap();
    assert!((1..=6).contains(&rem_soon));
    let far = tokio::time::Instant::now() + Duration::from_secs(900);
    assert_eq!(
        compute_remaining_deadline_secs(Some(far), 600, "db", "t", "lbl").unwrap(),
        600
    );
    let expired = tokio::time::Instant::now();
    let err = compute_remaining_deadline_secs(Some(expired), 600, "db", "t", "lbl")
        .unwrap_err();
    assert!(err.to_string().contains("FENCING_CONFLICT"));

    let mut buf = Vec::new();
    let complex = CellValue::Map(BTreeMap::from([
        ("b_true".into(), CellValue::Bool(true)),
        ("b_false".into(), CellValue::Bool(false)),
        ("u".into(), CellValue::UInt(u64::MAX)),
        ("inf".into(), CellValue::Float(f64::INFINITY)),
        ("dec".into(), CellValue::Decimal("12.34".into())),
        ("json".into(), CellValue::Json(serde_json::json!({"k": 1}))),
        (
            "arr".into(),
            CellValue::Array(vec![CellValue::Null, CellValue::Int(-7)]),
        ),
    ]));
    write_cell_json(&mut buf, &complex).unwrap();
    let parsed: JsonValue = serde_json::from_slice(&buf).unwrap();
    assert_eq!(parsed["b_true"], true);
    assert_eq!(parsed["b_false"], false);
    assert_eq!(parsed["u"], u64::MAX);
    assert!(parsed["inf"].is_null());
    assert_eq!(parsed["dec"], "12.34");
    assert_eq!(parsed["json"]["k"], 1);
    assert_eq!(parsed["arr"], serde_json::json!([null, -7]));
}

#[test]
fn omit_null_fields_skips_nulls_for_doris_defaults_and_guards_empty_duplicate_rows() {
    let rows = [
        DorisBatchRow {
            columns: vec!["id".into(), "status".into(), "amt".into(), "remark".into()],
            values: vec![
                CellValue::Int(1),
                CellValue::Null,
                CellValue::Float(f64::NAN),
                CellValue::String("ok".into()),
            ],
            op: DmlOp::Insert,
        },
        DorisBatchRow {
            columns: vec!["id".into(), "status".into(), "amt".into(), "remark".into()],
            values: vec![
                CellValue::Int(2),
                CellValue::Int(5),
                CellValue::Float(1.5),
                CellValue::Null,
            ],
            op: DmlOp::Update,
        },
    ];
    let refs: Vec<DorisBatchRowRef<'_>> = rows.iter().map(DorisBatchRow::as_ref).collect();

    let (bytes_omit, cols_omit) =
        DorisStreamLoader::encode_json_lines_refs_with_options(&refs, true, true).unwrap();
    assert_eq!(
        cols_omit,
        vec!["id", "status", "amt", "remark", "__DORIS_DELETE_SIGN__"]
    );
    let txt_omit = String::from_utf8(bytes_omit).unwrap();
    let lines_omit: Vec<&str> = txt_omit.lines().collect();
    let v0: JsonValue = serde_json::from_str(lines_omit[0]).unwrap();
    let v1: JsonValue = serde_json::from_str(lines_omit[1]).unwrap();
    let obj0 = v0.as_object().unwrap();
    let obj1 = v1.as_object().unwrap();
    assert_eq!(obj0.get("id"), Some(&serde_json::json!(1)));
    assert!(!obj0.contains_key("status"));
    assert!(!obj0.contains_key("amt"));
    assert_eq!(obj0.get("remark"), Some(&serde_json::json!("ok")));
    assert_eq!(obj0.get("__DORIS_DELETE_SIGN__"), Some(&serde_json::json!(0)));
    assert_eq!(obj1.get("status"), Some(&serde_json::json!(5)));
    assert!(!obj1.contains_key("remark"));

    let (bytes_keep, _) =
        DorisStreamLoader::encode_json_lines_refs_with_options(&refs, true, false).unwrap();
    let txt_keep = String::from_utf8(bytes_keep).unwrap();
    let k0: JsonValue = serde_json::from_str(txt_keep.lines().next().unwrap()).unwrap();
    let kobj0 = k0.as_object().unwrap();
    assert!(kobj0.contains_key("status") && kobj0["status"].is_null());
    assert!(kobj0.contains_key("amt") && kobj0["amt"].is_null());

    let all_null = [DorisBatchRow {
        columns: vec!["a".into(), "b".into()],
        values: vec![CellValue::Null, CellValue::Null],
        op: DmlOp::Insert,
    }];
    let all_null_refs: Vec<DorisBatchRowRef<'_>> =
        all_null.iter().map(DorisBatchRow::as_ref).collect();
    let (bytes_dup, cols_dup) =
        DorisStreamLoader::encode_json_lines_refs_with_options(&all_null_refs, false, true)
            .unwrap();
    assert_eq!(cols_dup, vec!["a", "b"]);
    let dup_line = String::from_utf8(bytes_dup).unwrap();
    assert_eq!(dup_line.trim(), r#"{"a":null}"#);
}

#[test]
fn json_scalars_preserve_source_semantics_distinct_from_sql_null() {
    let rows = [DorisBatchRow {
        columns: vec![
            "id".into(),
            "sql_null".into(),
            "j_null".into(),
            "j_true".into(),
            "j_false".into(),
            "j_str".into(),
            "j_str_null".into(),
            "j_empty".into(),
            "j_num".into(),
            "j_obj".into(),
            "j_arr".into(),
        ],
        values: vec![
            CellValue::Int(1),
            CellValue::Null,
            CellValue::Json(serde_json::Value::Null),
            CellValue::Json(serde_json::json!(true)),
            CellValue::Json(serde_json::json!(false)),
            CellValue::Json(serde_json::json!("hello")),
            CellValue::Json(serde_json::json!("null")),
            CellValue::Json(serde_json::json!("")),
            CellValue::Json(serde_json::json!(123)),
            CellValue::Json(serde_json::json!({"k": 1, "n": null})),
            CellValue::Json(serde_json::json!([1, null, true])),
        ],
        op: DmlOp::Insert,
    }];
    let refs: Vec<DorisBatchRowRef<'_>> = rows.iter().map(DorisBatchRow::as_ref).collect();

    // omit_null_fields=false: SQL NULL -> bare null, JSON scalar null -> "null"
    let (bytes, _) =
        DorisStreamLoader::encode_json_lines_refs_with_options(&refs, false, false).unwrap();
    let parsed: JsonValue =
        serde_json::from_str(std::str::from_utf8(&bytes).unwrap().trim()).unwrap();
    assert!(parsed["sql_null"].is_null());
    assert_eq!(parsed["j_null"], serde_json::json!("null"));
    assert_eq!(parsed["j_true"], serde_json::json!("true"));
    assert_eq!(parsed["j_false"], serde_json::json!("false"));
    assert_eq!(parsed["j_str"], serde_json::json!("\"hello\""));
    assert_eq!(parsed["j_str_null"], serde_json::json!("\"null\""));
    assert_eq!(parsed["j_empty"], serde_json::json!("\"\""));
    assert_eq!(parsed["j_num"], serde_json::json!(123));
    assert_eq!(parsed["j_obj"], serde_json::json!({"k": 1, "n": null}));
    assert_eq!(parsed["j_arr"], serde_json::json!([1, null, true]));

    // omit_null_fields=true: SQL NULL is omitted, while JSON scalar null is NOT omitted
    let (bytes_omit, _) =
        DorisStreamLoader::encode_json_lines_refs_with_options(&refs, false, true).unwrap();
    let parsed_omit: JsonValue =
        serde_json::from_str(std::str::from_utf8(&bytes_omit).unwrap().trim()).unwrap();
    let obj_omit = parsed_omit.as_object().unwrap();
    assert!(!obj_omit.contains_key("sql_null"));
    assert_eq!(obj_omit.get("j_null"), Some(&serde_json::json!("null")));

    // Nested CellValue::Json inside CellValue::Map keeps raw JSON structure
    let mut nested_buf = Vec::new();
    let nested = CellValue::Map(BTreeMap::from([
        ("inner_null".into(), CellValue::Json(serde_json::Value::Null)),
        ("inner_bool".into(), CellValue::Json(serde_json::json!(true))),
        ("inner_obj".into(), CellValue::Json(serde_json::json!({"a": 2}))),
    ]));
    write_cell_json(&mut nested_buf, &nested).unwrap();
    let nested_val: JsonValue = serde_json::from_slice(&nested_buf).unwrap();
    assert!(nested_val["inner_null"].is_null());
    assert_eq!(nested_val["inner_bool"], serde_json::json!(true));
    assert_eq!(nested_val["inner_obj"], serde_json::json!({"a": 2}));
}

#[test]
fn binary_decimal_modes_and_csv_stream_load_encoding() {
    use rustcdc_protocol::{BinaryHandlingMode, DecimalHandlingMode};

    let rows = [
        DorisBatchRow {
            columns: vec!["id".into(), "amt".into(), "raw".into(), "note".into()],
            values: vec![
                CellValue::Int(1),
                CellValue::Decimal("123.45".into()),
                CellValue::Bytes(vec![0x41, 0x42, 0x43]), // "ABC" -> hex 414243, b64 QUJD
                CellValue::String("a\x01b\x02c".into()),
            ],
            op: DmlOp::Insert,
        },
        DorisBatchRow {
            columns: vec!["id".into(), "amt".into(), "raw".into(), "note".into()],
            values: vec![
                CellValue::Int(2),
                CellValue::Null,
                CellValue::Bytes(vec![0xde, 0xad]),
                CellValue::Null,
            ],
            op: DmlOp::Delete,
        },
    ];
    let refs: Vec<DorisBatchRowRef<'_>> = rows.iter().map(DorisBatchRow::as_ref).collect();

    // Base64 + Double mode in NDJSON
    let (ndjson, _) = DorisStreamLoader::encode_json_lines_refs_with_modes(
        &refs[..1],
        false,
        false,
        BinaryHandlingMode::Base64,
        DecimalHandlingMode::Double,
    )
    .unwrap();
    let parsed: JsonValue =
        serde_json::from_str(std::str::from_utf8(&ndjson).unwrap().trim()).unwrap();
    assert_eq!(parsed["amt"], serde_json::json!(123.45));
    assert_eq!(parsed["raw"], serde_json::json!("QUJD"));

    // D-4: CSV mode encloses embedded delimiters, quotes, backslashes, CR/LF, and literal `\N`
    // while keeping SQL NULL (`CellValue::Null`) as unquoted `\N`.
    let col_sep = super::encoding::unescape_doris_delimiter("\\x01");
    let row_delim = super::encoding::unescape_doris_delimiter("\\x02");
    assert_eq!(col_sep, vec![0x01]);
    assert_eq!(row_delim, vec![0x02]);
    let (csv_bytes, cols) = DorisStreamLoader::encode_csv_lines_refs_with_modes(
        &refs,
        true,
        &col_sep,
        &row_delim,
        BinaryHandlingMode::Base64,
        DecimalHandlingMode::String,
    )
    .unwrap();
    assert_eq!(
        cols,
        vec!["id", "amt", "raw", "note", "__DORIS_DELETE_SIGN__"]
    );
    let expected = b"1\x01123.45\x01QUJD\x01\"a\x01b\x02c\"\x010\x022\x01\\N\x013q0=\x01\\N\x011\x02";
    assert_eq!(csv_bytes, expected);

    // Literal "\N" string vs SQL NULL + quotes/backslashes/newlines
    let special_rows = [DorisBatchRow {
        columns: vec!["null_col".into(), "lit_null".into(), "quoted".into()],
        values: vec![
            CellValue::Null,
            CellValue::String("\\N".into()),
            CellValue::String("say \"hi\"\\ok\n".into()),
        ],
        op: DmlOp::Insert,
    }];
    let special_refs: Vec<DorisBatchRowRef<'_>> =
        special_rows.iter().map(DorisBatchRow::as_ref).collect();
    let (special_csv, _) = DorisStreamLoader::encode_csv_lines_refs_with_modes(
        &special_refs,
        false,
        b"\t",
        b"\n",
        BinaryHandlingMode::Hex,
        DecimalHandlingMode::String,
    )
    .unwrap();
    assert_eq!(
        special_csv,
        b"\\N\t\"\\\\N\"\t\"say \\\"hi\\\"\\\\ok\n\"\n"
    );

    // Delimiter header formatting preserves whitespace delimiters and hex-escapes control chars
    assert_eq!(super::encoding::format_doris_delimiter_header("\t"), "\\x09");
    assert_eq!(super::encoding::format_doris_delimiter_header("\n"), "\\x0a");
    assert_eq!(super::encoding::format_doris_delimiter_header("\r"), "\\x0d");
    assert_eq!(super::encoding::format_doris_delimiter_header(" "), " ");
    assert_eq!(super::encoding::format_doris_delimiter_header("\\x01"), "\\x01");
}

#[test]
fn doris_columns_header_emits_raw_input_before_derived_exprs_and_guards_copy_into() {
    use super::loader::{build_doris_stream_load_columns_header, should_use_copy_into_path};
    use std::collections::BTreeMap;

    let cols = vec!["id".into(), "uv_bm".into(), "raw_bin".into()];
    let mut exprs = BTreeMap::new();
    exprs.insert("uv_bm".into(), "to_bitmap".into());
    exprs.insert("raw_bin".into(), "to_binary({col}, 'hex')".into());

    let hdr = build_doris_stream_load_columns_header(&cols, Some(&exprs));
    assert_eq!(
        hdr,
        "`id`,`uv_bm`,`raw_bin`,`uv_bm`=to_bitmap(`uv_bm`),`raw_bin`=to_binary(`raw_bin`, 'hex')"
    );
    assert_eq!(
        build_doris_stream_load_columns_header(&cols, None),
        "`id`,`uv_bm`,`raw_bin`"
    );

    assert!(should_use_copy_into_path(true, false, false, None));
    assert!(!should_use_copy_into_path(true, true, false, None));
    assert!(!should_use_copy_into_path(true, false, true, None));
    assert!(!should_use_copy_into_path(true, false, false, Some(&exprs)));
}

#[test]
fn doris_redirect_ssrf_guard_2pc_publish_timeout_and_direct_probe_empty_fail() {
    use super::loader::is_confirmed_direct_be_probe_response;
    use super::validate_doris_redirect_url;

    // SSRF & credential downgrade protection on Doris redirects / ErrorURLs
    let ok_be = validate_doris_redirect_url(
        "http://10.0.0.11:8040/api/db/t/_stream_load",
        "http",
        false,
        "10.0.0.10",
        None,
    )
    .unwrap();
    assert_eq!(ok_be, "http://10.0.0.11:8040/api/db/t/_stream_load");

    let stripped = validate_doris_redirect_url(
        "https://evil:pw@10.0.0.11:8040/api/db/t/_stream_load",
        "https",
        true,
        "10.0.0.10",
        None,
    )
    .unwrap();
    assert_eq!(stripped, "https://10.0.0.11:8040/api/db/t/_stream_load");

    assert!(validate_doris_redirect_url(
        "http://10.0.0.11:8040/api/db/t/_stream_load",
        "https",
        true,
        "10.0.0.10",
        None,
    )
    .is_err());
    assert!(validate_doris_redirect_url(
        "http://169.254.169.254/latest/meta-data",
        "http",
        false,
        "10.0.0.10",
        None,
    )
    .is_err());
    assert!(validate_doris_redirect_url(
        "http://100.100.100.200/latest/meta-data",
        "http",
        false,
        "10.0.0.10",
        None,
    )
    .is_err());
    assert!(validate_doris_redirect_url(
        "http://[fe80::1]:8040/api",
        "http",
        false,
        "10.0.0.10",
        None,
    )
    .is_err());
    assert!(validate_doris_redirect_url(
        "file:///etc/passwd",
        "http",
        false,
        "10.0.0.10",
        None,
    )
    .is_err());

    // Task-level advanced_params["doris.redirect.host"] is ignored
    let mut adv_map = BTreeMap::new();
    adv_map.insert(
        "doris.redirect.host".to_string(),
        "attacker.example:9000".to_string(),
    );
    let eff = rustcdc_protocol::EffectiveAdvancedParams::from_maps(&[&adv_map]);
    assert_eq!(eff.doris_redirect_host_override, None);

    // 2PC commit must accept `Publish Timeout` as committed success
    assert!(
        parse_2pc_response(
            r#"{"status":"Publish Timeout","msg":"transaction publish timeout"}"#,
            200,
            42,
            "commit",
            true
        )
        .is_ok(),
        "2PC commit returning Publish Timeout means transaction is already committed"
    );

    // Direct BE probe returning deterministic 0-byte empty-body Fail is confirmed direct BE
    let empty_probe_fail = StreamLoadResponse {
        txn_id: 0,
        label: "probe".into(),
        status: "Fail".into(),
        existing_job_status: None,
        message: "stream load file is empty".into(),
        number_total_rows: 0,
        number_loaded_rows: 0,
        number_filtered_rows: 0,
        number_unselected_rows: 0,
        load_bytes: 0,
        load_time_ms: 0,
        error_url: None,
    };
    assert!(is_confirmed_direct_be_probe_response(&empty_probe_fail));

    // Trailing-dot metadata host and AWS IPv6 IMDS fd00:ec2::254 must be blocked
    assert!(
        validate_doris_redirect_url(
            "http://metadata.google.internal./computeMetadata/v1/",
            "http",
            false,
            "10.0.0.10",
            None,
        )
        .is_err(),
        "trailing dot metadata.google.internal. must be blocked"
    );
    assert!(
        validate_doris_redirect_url(
            "http://[fd00:ec2::254]/latest/meta-data",
            "http",
            false,
            "10.0.0.10",
            None,
        )
        .is_err(),
        "AWS IPv6 IMDS fd00:ec2::254 must be blocked"
    );
    // Bare IPv6 override host (no brackets) must match cleanly without mangling on rsplit_once(':')
    assert!(
        validate_doris_redirect_url(
            "http://[fe80::1]:8040/api/db/t/_stream_load",
            "http",
            false,
            "10.0.0.10",
            Some("fe80::1"),
        )
        .is_ok(),
        "explicit bare IPv6 override host must be parsed cleanly"
    );
}
