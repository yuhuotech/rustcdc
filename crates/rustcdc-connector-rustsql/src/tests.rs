use crate::*;
use std::collections::BTreeMap;
use std::time::Duration;
use tokio::net::TcpListener;
use rustcdc_connector_api::{ConnectorFactory, StreamMessage};
use rustcdc_protocol::{
    CellValue, DataSourceSpec, DmlOp, EffectiveAdvancedParams, EngineType, ResourceId, WriteMode,
};
use rustcdc_schema::{ColumnSchema, TableSchema};

fn mk_ds(host: &str, port: u16, db: &str) -> DataSourceSpec {
    DataSourceSpec {
        id: 1,
        name: "rs_test".into(),
        engine_type: EngineType::Rustsql,
        protocol: Some("rustsql".into()),
        host: host.into(),
        port,
        http_port: None,
        database: db.into(),
        username: "root".into(),
        password: "secret".into(),
        verify_ssl: false,
        extra_config: BTreeMap::new(),
    }
}

#[test]
fn factory_capabilities_and_endpoint_parsing() {
    let factory = RustSqlConnectorFactory;
    assert_eq!(factory.engine_type(), EngineType::Rustsql);
    let cap = factory.capabilities();
    assert!(cap.batch_source && cap.batch_sink && cap.streaming_source && cap.streaming_sink);
    assert!(cap.supports_ddl && cap.supports_upsert && cap.supports_delete);

    let eps = parse_endpoints("10.0.0.1:6330, 10.0.0.2, [::1]:6331, 10.0.0.1:6330", 6330).unwrap();
    assert_eq!(
        eps,
        vec![
            Endpoint {
                host: "10.0.0.1".into(),
                port: 6330
            },
            Endpoint {
                host: "10.0.0.2".into(),
                port: 6330
            },
            Endpoint {
                host: "::1".into(),
                port: 6331
            },
        ]
    );
    let stripped = parse_endpoints("rustsql://127.0.0.1:7330/mydb", 6330).unwrap();
    assert_eq!(stripped[0].host, "127.0.0.1");
    assert_eq!(stripped[0].port, 7330);
    assert!(parse_endpoints("[::1", 6330).is_err());

    let mut ds = mk_ds("10.0.0.1", 6330, "analytics");
    ds.extra_config.insert(
        "endpoints".into(),
        serde_json::json!(["10.0.0.2:6330", "10.0.0.3:6335"]),
    );
    ds.extra_config
        .insert("tls_mode".into(), serde_json::json!("insecure"));
    ds.extra_config
        .insert("consistency".into(), serde_json::json!("strong"));
    ds.extra_config
        .insert("optimize_after_load".into(), serde_json::json!(true));
    let cfg = RustSqlConfig::from_spec(&ds, &EffectiveAdvancedParams::default()).unwrap();
    assert_eq!(cfg.endpoints.len(), 3);
    assert_eq!(cfg.tls_mode, TlsMode::Insecure);
    assert_eq!(cfg.consistency.as_deref(), Some("strong"));
    assert!(cfg.optimize_after_load);

    // Invalid cdc_mode fails fast
    let bad_adv = EffectiveAdvancedParams {
        rustsql_cdc_mode: Some("bogus".into()),
        ..Default::default()
    };
    assert!(RustSqlConfig::from_spec(&ds, &bad_adv).is_err());
}

#[tokio::test]
async fn wire_message_roundtrip_zstd_and_bounds_rejection() {
    let msgs = vec![
        WireMessage::AuthHello {
            proto_version: 1,
            username: "root".into(),
            database: "default".into(),
            client_caps: CAP_ZSTD | CAP_CDC,
        },
        WireMessage::AuthChallenge {
            nonce: [0xAB; 32],
            server_version: "rustsql/0.1.7".into(),
            server_caps: CAP_ZSTD | CAP_CDC,
        },
        WireMessage::AuthResponse {
            auth_mac: [0xCD; 32],
        },
        WireMessage::AuthOk {
            session_id: 42,
            database: "default".into(),
        },
        WireMessage::Query {
            hint: EngineHint::Sqlite,
            sql: "SELECT * FROM t WHERE id = ?".into(),
            params: vec![
                SqlValue::Integer(7),
                SqlValue::Real(2.5),
                SqlValue::Text("hi".into()),
                SqlValue::Blob(vec![1, 2, 3]),
                SqlValue::Null,
            ],
        },
        WireMessage::ResultHeader {
            engine: 0,
            columns: vec![WireColumn {
                name: "id".into(),
                decl_type: "INTEGER".into(),
            }],
        },
        WireMessage::RowChunk {
            rows: (0..250)
                .map(|i| {
                    vec![
                        SqlValue::Integer(i),
                        SqlValue::Text(format!("repeated_payload_value_{}", i % 5)),
                    ]
                })
                .collect(),
            more: true,
        },
        WireMessage::ResultEnd {
            engine: 0,
            rows_affected: 3,
            last_insert_rowid: 99,
            total_rows: 250,
            elapsed_us: 120,
        },
        WireMessage::Error(ServerWireError {
            code: 2001,
            sqlite_code: 1555,
            message: "UNIQUE constraint failed".into(),
        }),
        WireMessage::Ping,
        WireMessage::Pong,
        WireMessage::UseDb {
            database: "ods".into(),
        },
        WireMessage::CdcStatus,
        WireMessage::CdcStatusResp(CdcStatus {
            enabled: true,
            db_uuid: "rs-uuid-123".into(),
            min_event_id: 5,
            latest_event_id: 20,
            pruned_through_id: 4,
            committed_seq: 11,
            retention_secs: 259200,
        }),
        WireMessage::CdcFetch {
            after_event_id: 4,
            tables: vec!["orders".into()],
            limit: 500,
            wait_ms: 1000,
        },
        WireMessage::CdcBatch(CdcBatch {
            db_uuid: "rs-uuid-123".into(),
            latest_event_id: 6,
            pruned_through_id: 4,
            gap_detected: false,
            has_more: true,
            events: vec![
                CdcEvent {
                    event_id: 5,
                    committed_seq: 2,
                    ts_ms: 1700000000000,
                    table: "orders".into(),
                    op: CdcOp::Update,
                    rowid: 1,
                    old_rowid: 1,
                    columns: vec!["id".into(), "amt".into()],
                    before: Some(vec![SqlValue::Integer(1), SqlValue::Real(10.0)]),
                    after: Some(vec![SqlValue::Integer(1), SqlValue::Real(20.0)]),
                    ddl_sql: None,
                },
                CdcEvent {
                    event_id: 6,
                    committed_seq: 3,
                    ts_ms: 1700000000500,
                    table: "orders".into(),
                    op: CdcOp::Ddl,
                    rowid: 0,
                    old_rowid: 0,
                    columns: vec![],
                    before: None,
                    after: None,
                    ddl_sql: Some("ALTER TABLE orders ADD COLUMN tag TEXT".into()),
                },
            ],
        }),
    ];

    for msg in msgs {
        let mut buf = Vec::new();
        write_wire_message(&mut buf, &msg, true).await.unwrap();
        let mut slice = buf.as_slice();
        let decoded = read_wire_message_limited(&mut slice, 64 * 1024 * 1024, true)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(decoded, msg);
    }

    // Bad magic / handshake compression / forged counts rejected
    let bad_magic = vec![0x00, 0x00, MsgType::Ping as u8, 0, 0, 0, 0, 0];
    assert!(read_wire_message_limited(&mut bad_magic.as_slice(), 1024, true)
        .await
        .is_err());
    let bad_hs_z = vec![0x52, 0x53, MsgType::Ping as u8, 0x01, 0, 0, 0, 0];
    assert!(read_wire_message_limited(&mut bad_hs_z.as_slice(), 1024, false)
        .await
        .is_err());
}

#[test]
fn types_dirty_codes_ddl_rewrite_and_pem_parser() {
    let bool_col = ColumnSchema::from_raw_type("flag", "BOOLEAN");
    assert_eq!(
        sql_value_to_cell(&SqlValue::Integer(1), Some(&bool_col)),
        CellValue::Bool(true)
    );
    // SQLite dynamic typing: string in INTEGER column stays lossless String
    let int_col = ColumnSchema::from_raw_type("cnt", "INTEGER");
    assert_eq!(
        sql_value_to_cell(&SqlValue::Text("dirty_str".into()), Some(&int_col)),
        CellValue::String("dirty_str".into())
    );
    let json_col = ColumnSchema::from_raw_type("doc", "JSON");
    assert_eq!(
        sql_value_to_cell(&SqlValue::Text(r#"{"a":1}"#.into()), Some(&json_col)),
        CellValue::Json(serde_json::json!({"a": 1}))
    );

    // Cell -> SqlValue preserves >i64::MAX and wide decimals as TEXT
    assert_eq!(
        cell_to_sql_value(&CellValue::UInt(u64::MAX), Some(&int_col)),
        SqlValue::Text(u64::MAX.to_string())
    );
    let dec_col = ColumnSchema::from_raw_type("price", "DECIMAL(10,2)");
    assert_eq!(
        cell_to_sql_value(&CellValue::Decimal("12.34".into()), Some(&dec_col)),
        SqlValue::Real(12.34)
    );
    assert_eq!(
        cell_to_sql_value(
            &CellValue::Decimal("12345678901234567890.12345".into()),
            Some(&dec_col)
        ),
        SqlValue::Text("12345678901234567890.12345".into())
    );

    // Dirty SQLite codes vs transient/infra codes
    assert!(is_sqlite_dirty_code(19)); // SQLITE_CONSTRAINT
    assert!(is_sqlite_dirty_code(1555)); // SQLITE_CONSTRAINT_PRIMARYKEY
    assert!(is_sqlite_dirty_code(2067)); // SQLITE_CONSTRAINT_UNIQUE
    assert!(is_sqlite_dirty_code(1299)); // SQLITE_CONSTRAINT_NOTNULL
    assert!(is_sqlite_dirty_code(20)); // SQLITE_MISMATCH
    assert!(!is_sqlite_dirty_code(5)); // SQLITE_BUSY
    assert!(!is_sqlite_dirty_code(8)); // SQLITE_READONLY
    assert!(!is_sqlite_dirty_code(13)); // SQLITE_FULL
    assert!(!is_sqlite_dirty_code(14)); // SQLITE_CANTOPEN

    // DDL database prefix extraction & rewrite
    let (db1, sql1) =
        parse_ddl_db_and_rewrite_for_sqlite(r#"ALTER TABLE "shop"."orders" ADD COLUMN "tag" TEXT"#);
    assert_eq!(db1.as_deref(), Some("shop"));
    assert_eq!(sql1, r#"ALTER TABLE "orders" ADD COLUMN "tag" TEXT"#);

    let (db2, sql2) =
        parse_ddl_db_and_rewrite_for_sqlite(r#"DROP TABLE IF EXISTS "analytics"."tmp_tbl""#);
    assert_eq!(db2.as_deref(), Some("analytics"));
    assert_eq!(sql2, r#"DROP TABLE IF EXISTS "tmp_tbl""#);

    let (db3, sql3) =
        parse_ddl_db_and_rewrite_for_sqlite(r#"ALTER TABLE "orders" RENAME COLUMN "a" TO "b""#);
    assert_eq!(db3, None);
    assert_eq!(sql3, r#"ALTER TABLE "orders" RENAME COLUMN "a" TO "b""#);

    assert_eq!(
        apply_consistency_hint("SELECT 1", Some("strong")),
        "/*+ CONSISTENCY(STRONG) */ SELECT 1"
    );

    // PEM certificate parser
    let pem = "-----BEGIN CERTIFICATE-----\nAQID\n-----END CERTIFICATE-----\n";
    let certs = parse_pem_certificates(pem).unwrap();
    assert_eq!(certs.len(), 1);
    assert_eq!(certs[0].as_ref(), &[1, 2, 3]);
    assert!(parse_pem_certificates("-----BEGIN CERTIFICATE-----\n!!!\n-----END CERTIFICATE-----").is_err());

    // Multi-statement DDL splitter respects quotes
    let stmts = split_ddl_statements("ALTER TABLE \"a;b\" ADD COLUMN x TEXT DEFAULT 'p;q'; DROP TABLE c;");
    assert_eq!(stmts.len(), 2);
}

#[test]
fn sink_sql_builders_and_source_integer_splits() {
    let cols = vec!["id".into(), "name".into(), "amt".into()];
    let pks = vec!["id".into()];
    assert_eq!(
        build_rustsql_upsert_sql("orders", &cols, &pks, 2, WriteMode::Upsert),
        r#"INSERT INTO "orders" ("id", "name", "amt") VALUES (?, ?, ?), (?, ?, ?) ON CONFLICT ("id") DO UPDATE SET "name" = excluded."name", "amt" = excluded."amt""#
    );
    assert_eq!(
        build_rustsql_upsert_sql("tags", &pks, &pks, 1, WriteMode::Upsert),
        r#"INSERT INTO "tags" ("id") VALUES (?) ON CONFLICT ("id") DO NOTHING"#
    );
    assert_eq!(
        build_rustsql_upsert_sql("logs", &cols, &[], 1, WriteMode::Append),
        r#"INSERT INTO "logs" ("id", "name", "amt") VALUES (?, ?, ?)"#
    );
    assert_eq!(
        build_rustsql_upsert_sql("kv", &cols, &[], 1, WriteMode::Replace),
        r#"INSERT OR REPLACE INTO "kv" ("id", "name", "amt") VALUES (?, ?, ?)"#
    );

    assert_eq!(
        build_rustsql_delete_sql("orders", &pks, 1),
        r#"DELETE FROM "orders" WHERE "id" = ?"#
    );
    assert_eq!(
        build_rustsql_delete_sql("orders", &pks, 3),
        r#"DELETE FROM "orders" WHERE "id" IN (?, ?, ?)"#
    );
    let comp_pks = vec!["tenant_id".into(), "order_id".into()];
    assert_eq!(
        build_rustsql_delete_sql("orders", &comp_pks, 2),
        r#"DELETE FROM "orders" WHERE ("tenant_id", "order_id") IN (VALUES (?, ?), (?, ?))"#
    );

    let res = ResourceId::new("default", "orders");
    let splits =
        build_rustsql_integer_splits(&res, "id", Some("status = 1"), true, Some((1, 100)), 4)
            .unwrap();
    // 4 range splits + 1 IS NULL split
    assert_eq!(splits.len(), 5);
    assert!(splits[4].description.contains("IS NULL"));

    let empty_non_null =
        build_rustsql_integer_splits(&res, "id", None, false, None, 4).unwrap();
    assert!(empty_non_null.is_empty());

    let empty_nullable = build_rustsql_integer_splits(&res, "id", None, true, None, 4).unwrap();
    assert_eq!(empty_nullable.len(), 1);
}

#[test]
fn cdc_event_conversion_handles_pk_change_split_and_offset_validation() {
    let res = ResourceId::new("default", "orders");
    let schema = TableSchema {
        database: "default".into(),
        table: "orders".into(),
        columns: vec![
            ColumnSchema::from_raw_type("id", "INTEGER"),
            ColumnSchema::from_raw_type("name", "TEXT"),
        ],
        primary_keys: vec!["id".into()],
        unique_keys: vec![],
        comment: None,
        table_model: None,
    };

    // Normal update (same PK) -> single Update
    let ev_same_pk = CdcEvent {
        event_id: 1,
        committed_seq: 1,
        ts_ms: 1000,
        table: "orders".into(),
        op: CdcOp::Update,
        rowid: 1,
        old_rowid: 1,
        columns: vec!["id".into(), "name".into()],
        before: Some(vec![SqlValue::Integer(10), SqlValue::Text("old".into())]),
        after: Some(vec![SqlValue::Integer(10), SqlValue::Text("new".into())]),
        ddl_sql: None,
    };
    let out1 = cdc_event_to_change_events(&res, &ev_same_pk, Some(&schema));
    assert_eq!(out1.len(), 1);
    assert_eq!(out1[0].op, DmlOp::Update);

    // PK update (10 -> 20) -> Delete(10) + Insert(20)
    let ev_pk_change = CdcEvent {
        event_id: 2,
        committed_seq: 2,
        ts_ms: 2000,
        table: "orders".into(),
        op: CdcOp::Update,
        rowid: 2,
        old_rowid: 1,
        columns: vec!["id".into(), "name".into()],
        before: Some(vec![SqlValue::Integer(10), SqlValue::Text("old".into())]),
        after: Some(vec![SqlValue::Integer(20), SqlValue::Text("moved".into())]),
        ddl_sql: None,
    };
    let out2 = cdc_event_to_change_events(&res, &ev_pk_change, Some(&schema));
    assert_eq!(out2.len(), 2);
    assert_eq!(out2[0].op, DmlOp::Delete);
    assert_eq!(out2[0].row.values[0], CellValue::Int(10));
    assert_eq!(out2[1].op, DmlOp::Insert);
    assert_eq!(out2[1].row.values[0], CellValue::Int(20));

    // Offset validation rejects corrupt & mismatched mode
    let valid = serde_json::json!({
        "mode": "native_cdc",
        "per_db": { "default": { "db_uuid": "rs-1", "event_id": 42 } }
    });
    assert_eq!(
        parse_native_cdc_offset(&valid).unwrap().per_db["default"].event_id,
        42
    );
    let wrong_mode = serde_json::json!({"mode": "watermark", "per_db": {}});
    assert!(parse_native_cdc_offset(&wrong_mode)
        .unwrap_err()
        .to_string()
        .contains("FATAL_POLICY_ERROR"));
    let corrupt = serde_json::json!({"bad": true});
    assert!(parse_native_cdc_offset(&corrupt)
        .unwrap_err()
        .to_string()
        .contains("FATAL_POLICY_ERROR"));
}

#[tokio::test]
async fn wire_client_multi_endpoint_failover_auth_and_cdc_rpc_against_mock_server() {
    // Bind a dead port (dropped immediately) and a live mock RustSQL wire server
    let dead_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dead_port = dead_listener.local_addr().unwrap().port();
    drop(dead_listener);

    let live_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let live_port = live_listener.local_addr().unwrap().port();

    let server_task = tokio::spawn(async move {
        let (mut sock, _) = live_listener.accept().await.unwrap();
        let hello = read_wire_message_limited(&mut sock, 64 * 1024, false)
            .await
            .unwrap()
            .unwrap();
        let db = match hello {
            WireMessage::AuthHello { database, .. } => database,
            other => panic!("unexpected hello {:?}", other),
        };
        let nonce = [0x42u8; 32];
        write_wire_message(
            &mut sock,
            &WireMessage::AuthChallenge {
                nonce,
                server_version: "rustsql/0.1.7".into(),
                server_caps: CAP_ZSTD | CAP_CDC,
            },
            false,
        )
        .await
        .unwrap();
        let resp = read_wire_message_limited(&mut sock, 64 * 1024, false)
            .await
            .unwrap()
            .unwrap();
        let expected = compute_native_auth_mac("secret", &nonce);
        match resp {
            WireMessage::AuthResponse { auth_mac } => assert_eq!(auth_mac, expected),
            other => panic!("unexpected auth resp {:?}", other),
        }
        write_wire_message(
            &mut sock,
            &WireMessage::AuthOk {
                session_id: 7,
                database: db,
            },
            false,
        )
        .await
        .unwrap();

        // Handle Ping -> Pong, CdcStatus -> CdcStatusResp, CdcFetch -> CdcBatch
        while let Ok(Some(msg)) = read_wire_message_limited(&mut sock, 64 * 1024 * 1024, true).await
        {
            match msg {
                WireMessage::Ping => {
                    write_wire_message(&mut sock, &WireMessage::Pong, false)
                        .await
                        .unwrap();
                }
                WireMessage::CdcStatus => {
                    write_wire_message(
                        &mut sock,
                        &WireMessage::CdcStatusResp(CdcStatus {
                            enabled: true,
                            db_uuid: "rs-mock-uuid".into(),
                            min_event_id: 1,
                            latest_event_id: 1,
                            pruned_through_id: 0,
                            committed_seq: 1,
                            retention_secs: 3600,
                        }),
                        false,
                    )
                    .await
                    .unwrap();
                }
                WireMessage::CdcFetch { .. } => {
                    write_wire_message(
                        &mut sock,
                        &WireMessage::CdcBatch(CdcBatch {
                            db_uuid: "rs-mock-uuid".into(),
                            latest_event_id: 1,
                            pruned_through_id: 0,
                            gap_detected: false,
                            has_more: false,
                            events: vec![CdcEvent {
                                event_id: 1,
                                committed_seq: 1,
                                ts_ms: 1700000000000,
                                table: "t1".into(),
                                op: CdcOp::Insert,
                                rowid: 1,
                                old_rowid: 0,
                                columns: vec!["id".into()],
                                before: None,
                                after: Some(vec![SqlValue::Integer(99)]),
                                ddl_sql: None,
                            }],
                        }),
                        true,
                    )
                    .await
                    .unwrap();
                }
                _ => break,
            }
        }
    });

    // Configure dead port first, live port second -> client must fail over seamlessly!
    let ds = mk_ds(
        &format!("127.0.0.1:{},127.0.0.1:{}", dead_port, live_port),
        6330,
        "default",
    );
    let cfg = RustSqlConfig::from_spec(&ds, &EffectiveAdvancedParams::default()).unwrap();
    let mut client = RustSqlWireClient::connect(&cfg, None).await.unwrap();
    assert!(client.supports_cdc());
    assert_eq!(client.server_version(), "rustsql/0.1.7");
    client.ping().await.unwrap();
    let st = client.cdc_status().await.unwrap();
    assert_eq!(st.db_uuid, "rs-mock-uuid");
    let batch = client.cdc_fetch(0, &["t1".into()], 100, 0).await.unwrap();
    assert_eq!(batch.events.len(), 1);
    assert_eq!(
        batch.events[0].after.as_ref().unwrap()[0],
        SqlValue::Integer(99)
    );
    drop(client);
    server_task.await.unwrap();
}

#[test]
fn factory_constructors_and_types_full_matrix_and_ddl_splitting() {
    let factory = RustSqlConnectorFactory;
    assert_eq!(factory.engine_type(), EngineType::Rustsql);
    let mut ds = mk_ds("127.0.0.1", 6330, "main");
    ds.protocol = Some("rustsqls".to_string());
    ds.verify_ssl = true;
    ds.extra_config
        .insert("endpoints".to_string(), serde_json::json!(["127.0.0.2:6331"]));
    ds.extra_config
        .insert("consistency".to_string(), serde_json::json!("linearizable"));
    ds.extra_config
        .insert("engine_hint".to_string(), serde_json::json!("olap"));
    ds.extra_config
        .insert("cdc_mode".to_string(), serde_json::json!("watermark"));
    let adv = EffectiveAdvancedParams::default();
    let _cat = factory.create_catalog(&ds, &adv).unwrap();
    let _src = factory.create_batch_source(&ds, &adv).unwrap();
    let _st = factory.create_streaming_source(&ds, &adv).unwrap();
    let _snk = factory.create_batch_sink(&ds, &adv).unwrap();

    let conn = RustSqlConnector::new(&ds, &adv).unwrap();
    assert_eq!(conn.resolve_db_name(""), "main");
    assert_eq!(conn.resolve_db_name("_default"), "main");
    assert_eq!(conn.resolve_db_name("biz"), "biz");

    // Consistency hints
    assert!(apply_consistency_hint("SELECT 1", Some("local")).starts_with("/*+ CONSISTENCY(LOCAL) */"));
    assert!(apply_consistency_hint("SELECT 1", Some("session")).starts_with("/*+ CONSISTENCY(SESSION) */"));
    assert!(apply_consistency_hint("SELECT 1", Some("strong")).starts_with("/*+ CONSISTENCY(STRONG) */"));
    assert!(apply_consistency_hint("SELECT 1", Some("linearizable")).starts_with("/*+ CONSISTENCY(STRONG) */"));
    assert_eq!(apply_consistency_hint("SELECT 1", None), "SELECT 1");

    // CellValue <-> SqlValue exhaustive conversions
    let text_col = ColumnSchema::from_raw_type("t", "TEXT");
    let bool_col = ColumnSchema::from_raw_type("b", "BOOLEAN");
    let json_col = ColumnSchema::from_raw_type("j", "JSON");
    let dec_col = ColumnSchema::from_raw_type("d", "DECIMAL(10, 2)");
    let int_col = ColumnSchema::from_raw_type("i", "INTEGER");

    assert_eq!(sql_value_to_cell(&SqlValue::Null, None), CellValue::Null);
    assert_eq!(sql_value_to_cell(&SqlValue::Integer(1), Some(&bool_col)), CellValue::Bool(true));
    assert_eq!(sql_value_to_cell(&SqlValue::Integer(0), Some(&bool_col)), CellValue::Bool(false));
    assert_eq!(sql_value_to_cell(&SqlValue::Integer(42), Some(&int_col)), CellValue::Int(42));
    assert_eq!(sql_value_to_cell(&SqlValue::Real(f64::NAN), None), CellValue::Null);
    assert_eq!(sql_value_to_cell(&SqlValue::Real(2.5), None), CellValue::Float(2.5));
    assert_eq!(
        sql_value_to_cell(&SqlValue::Text("{\"k\":1}".into()), Some(&json_col)),
        CellValue::Json(serde_json::json!({"k": 1}))
    );
    assert_eq!(
        sql_value_to_cell(&SqlValue::Text("not-json".into()), Some(&json_col)),
        CellValue::String("not-json".into())
    );
    assert_eq!(sql_value_to_cell(&SqlValue::Blob(vec![1, 2]), None), CellValue::Bytes(vec![1, 2]));

    assert_eq!(cell_to_sql_value(&CellValue::Null, None), SqlValue::Null);
    assert_eq!(cell_to_sql_value(&CellValue::Bool(true), Some(&text_col)), SqlValue::Text("true".into()));
    assert_eq!(cell_to_sql_value(&CellValue::Bool(false), Some(&bool_col)), SqlValue::Integer(0));
    assert_eq!(cell_to_sql_value(&CellValue::Int(7), Some(&text_col)), SqlValue::Text("7".into()));
    assert_eq!(cell_to_sql_value(&CellValue::Int(7), Some(&int_col)), SqlValue::Integer(7));
    assert_eq!(cell_to_sql_value(&CellValue::UInt(u64::MAX), Some(&int_col)), SqlValue::Text(u64::MAX.to_string()));
    assert_eq!(cell_to_sql_value(&CellValue::UInt(12), Some(&int_col)), SqlValue::Integer(12));
    assert_eq!(cell_to_sql_value(&CellValue::UInt(12), Some(&text_col)), SqlValue::Text("12".into()));
    assert_eq!(cell_to_sql_value(&CellValue::Float(f64::INFINITY), None), SqlValue::Null);
    assert_eq!(cell_to_sql_value(&CellValue::Float(1.5), Some(&text_col)), SqlValue::Text("1.5".into()));
    assert_eq!(cell_to_sql_value(&CellValue::Float(1.5), None), SqlValue::Real(1.5));
    assert_eq!(cell_to_sql_value(&CellValue::Decimal("123".into()), Some(&dec_col)), SqlValue::Integer(123));
    assert_eq!(cell_to_sql_value(&CellValue::Decimal("12.34".into()), Some(&dec_col)), SqlValue::Real(12.34));
    assert_eq!(
        cell_to_sql_value(&CellValue::Decimal("123456789012345678.99".into()), Some(&dec_col)),
        SqlValue::Text("123456789012345678.99".into())
    );
    assert_eq!(cell_to_sql_value(&CellValue::Decimal("12.34".into()), Some(&text_col)), SqlValue::Text("12.34".into()));
    assert_eq!(cell_to_sql_value(&CellValue::Decimal("12.34".into()), None), SqlValue::Text("12.34".into()));
    assert_eq!(cell_to_sql_value(&CellValue::Bytes(vec![9]), None), SqlValue::Blob(vec![9]));
    assert_eq!(cell_to_sql_value(&CellValue::Json(serde_json::json!([1, 2])), None), SqlValue::Text("[1,2]".into()));
    assert_eq!(
        cell_to_sql_value(&CellValue::Array(vec![CellValue::Int(1)]), None),
        SqlValue::Text("[1]".into())
    );

    // DDL statement splitter (handles single/double quotes & comments)
    let stmts = split_ddl_statements("SELECT 'a;b'; -- comment;\nCREATE TABLE \"x;y\" (id INT); ");
    assert_eq!(stmts.len(), 2);
    assert!(stmts[0].contains("'a;b'"));
    assert!(stmts[1].contains("\"x;y\""));

    // DDL db qualifier extraction variants
    assert_eq!(
        parse_ddl_db_and_rewrite_for_sqlite("DROP TABLE IF EXISTS `db1`.`old_t`"),
        (Some("db1".into()), "DROP TABLE IF EXISTS `old_t`".into())
    );
    assert_eq!(
        parse_ddl_db_and_rewrite_for_sqlite("CREATE TABLE IF NOT EXISTS db2.t2 (id INT)"),
        (Some("db2".into()), "CREATE TABLE IF NOT EXISTS t2 (id INT)".into())
    );
    assert_eq!(
        parse_ddl_db_and_rewrite_for_sqlite("SELECT 1"),
        (None, "SELECT 1".into())
    );

    // MsgType::from_u8 exhaustive + ServerWireError display & fail-fast
    for byte in [
        0x01, 0x02, 0x03, 0x04, 0x10, 0x11, 0x12, 0x13, 0x14, 0x20, 0x21, 0x22, 0x30, 0x40, 0x41,
        0x42, 0x43, 0x44, 0x50, 0x51, 0x52, 0x53,
    ] {
        assert!(MsgType::from_u8(byte).is_some());
    }
    assert!(MsgType::from_u8(0xFF).is_none());
    let err = ServerWireError {
        code: 1001,
        sqlite_code: 0,
        message: "auth failed".into(),
    };
    assert!(err.is_fail_fast_connect_error());
    assert!(format!("{}", err).contains("auth failed"));
    assert!(!ServerWireError {
        code: 1004,
        sqlite_code: 5,
        message: "busy".into(),
    }
    .is_fail_fast_connect_error());
}

#[tokio::test]
async fn wire_mock_covers_error_branches_gap_and_uuid_mismatch() {
    // 1. Auth failure (code 1001) must fail fast without trying second endpoint
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let srv = tokio::spawn(async move {
        let (mut sock, _) = listener.accept().await.unwrap();
        let _ = read_wire_message_limited(&mut sock, 65536, false).await.unwrap();
        write_wire_message(
            &mut sock,
            &WireMessage::Error(ServerWireError {
                code: 1001,
                sqlite_code: 0,
                message: "bad creds".into(),
            }),
            false,
        )
        .await
        .unwrap();
    });
    let ds = mk_ds(&format!("127.0.0.1:{},127.0.0.1:1", port), 6330, "main");
    let cfg = RustSqlConfig::from_spec(&ds, &EffectiveAdvancedParams::default()).unwrap();
    let err = RustSqlWireClient::connect(&cfg, None)
        .await
        .err()
        .expect("expected connect error");
    assert!(format!("{:#}", err).contains("bad creds"));
    srv.await.unwrap();

    // 2. Native CDC stream must fail fast when gap_detected=true or db_uuid changes
    let run_cdc_err_scenario = |send_gap: bool| async move {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let srv = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let _ = read_wire_message_limited(&mut sock, 65536, false).await.unwrap();
            let nonce = [7u8; 32];
            write_wire_message(
                &mut sock,
                &WireMessage::AuthChallenge {
                    nonce,
                    server_version: "rustsql/0.1.7".into(),
                    server_caps: CAP_CDC,
                },
                false,
            )
            .await
            .unwrap();
            let _ = read_wire_message_limited(&mut sock, 65536, false).await.unwrap();
            write_wire_message(
                &mut sock,
                &WireMessage::AuthOk {
                    session_id: 1,
                    database: "main".into(),
                },
                false,
            )
            .await
            .unwrap();
            while let Ok(Some(msg)) = read_wire_message_limited(&mut sock, 64 * 1024 * 1024, false).await {
                match msg {
                    WireMessage::CdcStatus => {
                        write_wire_message(
                            &mut sock,
                            &WireMessage::CdcStatusResp(CdcStatus {
                                enabled: true,
                                db_uuid: if send_gap { "uuid-a".into() } else { "uuid-changed".into() },
                                min_event_id: 100,
                                latest_event_id: 200,
                                pruned_through_id: 99,
                                committed_seq: 200,
                                retention_secs: 3600,
                            }),
                            false,
                        )
                        .await
                        .unwrap();
                    }
                    WireMessage::Query { sql, .. } => {
                        let rows = if sql.to_ascii_uppercase().contains("PRAGMA TABLE_XINFO") {
                            vec![vec![
                                SqlValue::Integer(0),
                                SqlValue::Text("id".into()),
                                SqlValue::Text("INTEGER".into()),
                                SqlValue::Integer(1),
                                SqlValue::Null,
                                SqlValue::Integer(1),
                                SqlValue::Integer(0),
                            ]]
                        } else {
                            vec![]
                        };
                        write_wire_message(
                            &mut sock,
                            &WireMessage::ResultHeader {
                                engine: 2,
                                columns: vec![],
                            },
                            false,
                        )
                        .await
                        .unwrap();
                        if !rows.is_empty() {
                            write_wire_message(
                                &mut sock,
                                &WireMessage::RowChunk { rows, more: false },
                                false,
                            )
                            .await
                            .unwrap();
                        }
                        write_wire_message(
                            &mut sock,
                            &WireMessage::ResultEnd {
                                engine: 2,
                                rows_affected: 0,
                                last_insert_rowid: 0,
                                total_rows: 1,
                                elapsed_us: 1,
                            },
                            false,
                        )
                        .await
                        .unwrap();
                    }
                    WireMessage::CdcFetch { .. } => {
                        write_wire_message(
                            &mut sock,
                            &WireMessage::CdcBatch(CdcBatch {
                                db_uuid: "uuid-a".into(),
                                latest_event_id: 200,
                                pruned_through_id: 99,
                                gap_detected: true,
                                has_more: false,
                                events: vec![],
                            }),
                            false,
                        )
                        .await
                        .unwrap();
                        break;
                    }
                    _ => break,
                }
            }
        });

        let ds = mk_ds("127.0.0.1", port, "main");
        let adv = EffectiveAdvancedParams {
            rustsql_cdc_mode: Some("native_cdc".into()),
            ..Default::default()
        };
        let conn = RustSqlConnector::new(&ds, &adv).unwrap();
        let saved = serde_json::json!({
            "mode": "native_cdc",
            "per_db": { "main": { "db_uuid": "uuid-a", "event_id": 5 } }
        });
        let (_tx, rx) = tokio::sync::watch::channel(false);
        let mut cb: rustcdc_connector_api::StreamCallback<'_> =
            Box::new(|_m| Box::pin(async { Ok(()) }));
        let res = conn
            .run_stream(&[ResourceId::new("main", "t1")], Some(saved), &mut cb, rx)
            .await;
        let _ = srv.await;
        res.unwrap_err()
    };

    let gap_err = run_cdc_err_scenario(true).await;
    let gap_msg = format!("{:#}", gap_err);
    assert!(gap_msg.contains("FATAL_POLICY_ERROR") && gap_msg.contains("日志已被裁剪"), "gap_msg={}", gap_msg);
    let uuid_err = run_cdc_err_scenario(false).await;
    let uuid_msg = format!("{:#}", uuid_err);
    assert!(uuid_msg.contains("FATAL_POLICY_ERROR") && uuid_msg.contains("UUID"), "uuid_msg={}", uuid_msg);
}

#[tokio::test]
async fn wire_protocol_edge_errors_config_variants_and_empty_stream_paths() {
    // 1. Config parsing edge cases: invalid cdc_mode, empty host, string endpoints, tie_breaker_columns, tls modes
    let mut bad_ds = mk_ds("", 0, "");
    assert!(RustSqlConfig::from_spec(&bad_ds, &EffectiveAdvancedParams::default()).is_err());

    bad_ds.host = "127.0.0.1".into();
    let bad_adv = EffectiveAdvancedParams {
        rustsql_cdc_mode: Some("bogus".into()),
        ..Default::default()
    };
    assert!(RustSqlConfig::from_spec(&bad_ds, &bad_adv).is_err());

    let mut rich_ds = mk_ds("rustsql://10.0.0.1:6330", 6330, "");
    rich_ds.protocol = Some("rustsqls".into());
    rich_ds.verify_ssl = false; // triggers TlsMode::Insecure
    rich_ds.extra_config.insert(
        "endpoints".into(),
        serde_json::json!("rustsqls://[2001:db8::1]:6332, 10.0.0.2"),
    );
    rich_ds
        .extra_config
        .insert("tie_breaker_columns".into(), serde_json::json!("id, seq"));
    rich_ds
        .extra_config
        .insert("cdc_wait_ms".into(), serde_json::json!("2500"));
    rich_ds
        .extra_config
        .insert("cdc_batch_limit".into(), serde_json::json!(500));
    rich_ds
        .extra_config
        .insert("poll_interval_ms".into(), serde_json::json!(1500));
    rich_ds
        .extra_config
        .insert("lookback_secs".into(), serde_json::json!(60));
    rich_ds
        .extra_config
        .insert("optimize_after_load".into(), serde_json::json!(true));
    rich_ds
        .extra_config
        .insert("initial_snapshot".into(), serde_json::json!(false));
    let rich_cfg = RustSqlConfig::from_spec(&rich_ds, &EffectiveAdvancedParams::default()).unwrap();
    assert_eq!(rich_cfg.default_database, "");
    assert_eq!(rich_cfg.tls_mode, TlsMode::Insecure);
    assert_eq!(rich_cfg.endpoints.len(), 3);
    assert_eq!(rich_cfg.tie_breaker_columns, vec!["id", "seq"]);
    assert_eq!(rich_cfg.cdc_wait_ms, 2500);
    assert_eq!(rich_cfg.cdc_batch_limit, 500);
    assert_eq!(rich_cfg.poll_interval_ms, 1500);
    assert_eq!(rich_cfg.lookback_secs, 60);
    assert!(rich_cfg.optimize_after_load);
    assert!(!rich_cfg.initial_snapshot);

    // Invalid IPv6 endpoint
    assert!(parse_endpoints("[::1", 6330).is_err());

    // 2. Wire decoder error branches: bad magic, unknown msg_type, compressed handshake, Arrow IPC, invalid dimensions, truncated payloads, invalid UTF-8, invalid SqlValue tag
    let decode_raw = |frame: Vec<u8>, allow_zstd: bool| async move {
        let mut cursor = std::io::Cursor::new(frame);
        read_wire_message_limited(&mut cursor, 1024, allow_zstd).await
    };
    // Bad magic
    assert!(decode_raw(vec![0x00, 0x00, 0x40, 0, 0, 0, 0, 0], false).await.is_err());
    // Unknown msg type
    assert!(decode_raw(vec![b'R', b'S', 0xFE, 0, 0, 0, 0, 0], false).await.is_err());
    // Payload exceeds max_payload_len (1024)
    assert!(decode_raw(vec![b'R', b'S', 0x40, 0, 0, 0, 0x05, 0x00], false).await.is_err());
    // Compressed frame rejected during handshake
    assert!(decode_raw(vec![b'R', b'S', 0x40, 0x01, 0, 0, 0, 0], false).await.is_err());
    // Arrow IPC flag rejected on RowChunk
    assert!(decode_raw(vec![b'R', b'S', 0x21, 0x02, 0, 0, 0, 8, 0, 0, 0, 0, 0, 0, 0, 0], false).await.is_err());
    // RowChunk row_count > 0 with col_count == 0
    assert!(decode_raw(vec![b'R', b'S', 0x21, 0, 0, 0, 0, 8, 0, 0, 0, 1, 0, 0, 0, 0], false).await.is_err());
    // RowChunk dimensions exceed payload bytes
    assert!(decode_raw(vec![b'R', b'S', 0x21, 0, 0, 0, 0, 8, 0, 0, 0, 5, 0, 0, 0, 5], false).await.is_err());
    // ResultHeader col_count exceeds bounds
    assert!(decode_raw(vec![b'R', b'S', 0x20, 0, 0, 0, 0, 5, 2, 0, 0, 0, 9], false).await.is_err());
    // CdcFetch table_count exceeds bounds
    assert!(decode_raw(vec![b'R', b'S', 0x52, 0, 0, 0, 0, 12, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 9], false).await.is_err());
    // Query with invalid SqlValue tag 99
    let mut bad_val_frame = vec![b'R', b'S', 0x10, 0, 0, 0, 0, 11];
    bad_val_frame.extend_from_slice(&[2, 0, 0, 0, 0, 1, 0, 0, 0, 1, 99]);
    assert!(decode_raw(bad_val_frame, false).await.is_err());
    // UseDb with invalid UTF-8 string
    let mut bad_utf8 = vec![b'R', b'S', 0x42, 0, 0, 0, 0, 6];
    bad_utf8.extend_from_slice(&[0, 0, 0, 2, 0xFF, 0xFE]);
    assert!(decode_raw(bad_utf8, false).await.is_err());
    // Invalid zstd stream
    assert!(decode_raw(vec![b'R', b'S', 0x40, 0x01, 0, 0, 0, 4, 1, 2, 3, 4], true).await.is_err());
    // Invalid base64 PEM
    assert!(parse_pem_certificates("-----BEGIN CERTIFICATE-----\n!!!\n-----END CERTIFICATE-----").is_err());
    assert!(parse_pem_certificates("-----BEGIN CERTIFICATE-----\n@@@=\n-----END CERTIFICATE-----").is_err());

    // 3. Roundtrip remaining WireMessage variants (AuthHello/Challenge/Response/Ok, UseDb, ResultHeader, ResultEnd, RowChunk with more=true, Query with params, Error)
    let all_msgs = vec![
        WireMessage::AuthHello {
            proto_version: 1,
            username: "u".into(),
            database: "d".into(),
            client_caps: CAP_ZSTD | CAP_CDC,
        },
        WireMessage::AuthChallenge {
            nonce: [3u8; 32],
            server_version: "v1".into(),
            server_caps: CAP_CDC,
        },
        WireMessage::AuthResponse { auth_mac: [4u8; 32] },
        WireMessage::AuthOk {
            session_id: 9,
            database: "d".into(),
        },
        WireMessage::UseDb {
            database: "other".into(),
        },
        WireMessage::Query {
            hint: EngineHint::Olap,
            sql: "SELECT ?".into(),
            params: vec![
                SqlValue::Null,
                SqlValue::Integer(-5),
                SqlValue::Real(1.25),
                SqlValue::Text("hi".into()),
                SqlValue::Blob(vec![7, 8]),
            ],
        },
        WireMessage::ResultHeader {
            engine: 2,
            columns: vec![WireColumn {
                name: "a".into(),
                decl_type: "INTEGER".into(),
            }],
        },
        WireMessage::RowChunk {
            rows: vec![vec![SqlValue::Integer(1)]],
            more: true,
        },
        WireMessage::ResultEnd {
            engine: 2,
            rows_affected: 3,
            last_insert_rowid: 10,
            total_rows: 1,
            elapsed_us: 42,
        },
        WireMessage::Error(ServerWireError {
            code: 1004,
            sqlite_code: 19,
            message: "constraint".into(),
        }),
        WireMessage::Ping,
        WireMessage::Pong,
        WireMessage::CdcStatus,
    ];
    for m in all_msgs {
        let mut buf = Vec::new();
        write_wire_message(&mut buf, &m, false).await.unwrap();
        let mut cur = std::io::Cursor::new(buf);
        let decoded = read_wire_message_limited(&mut cur, 65536, false)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(decoded, m);
    }

    // 4. Empty stream resources list exits cleanly; watermark mode without watermark_column fails fast
    let ds = mk_ds("127.0.0.1", 6330, "main");
    let wm_adv = EffectiveAdvancedParams {
        rustsql_cdc_mode: Some("watermark".into()),
        ..Default::default()
    };
    let wm_conn = RustSqlConnector::new(&ds, &wm_adv).unwrap();
    let (_tx, rx) = tokio::sync::watch::channel(false);
    let mut cb: rustcdc_connector_api::StreamCallback<'_> =
        Box::new(|_| Box::pin(async { Ok(()) }));
    let empty_err = wm_conn
        .run_stream(&[], None, &mut cb, rx.clone())
        .await
        .unwrap_err();
    assert!(format!("{:#}", empty_err).contains("至少需要选择一张源表"));
    let no_col_err = wm_conn
        .run_stream(&[ResourceId::new("main", "t1")], None, &mut cb, rx)
        .await
        .unwrap_err();
    assert!(format!("{:#}", no_col_err).contains("watermark_column"));

    // 5. SqlValue helper methods
    assert_eq!(SqlValue::Integer(5).as_i64(), Some(5));
    assert_eq!(SqlValue::Text(" 42 ".into()).as_i64(), Some(42));
    assert_eq!(SqlValue::Null.as_i64(), None);
    assert_eq!(SqlValue::Text("abc".into()).as_str(), Some("abc"));
    assert_eq!(SqlValue::Integer(1).as_str(), None);

    // 6. Invalid ports & RENAME TO <db>.<new_tbl> DDL rewrite & typed WatermarkValue
    assert!(parse_endpoints("127.0.0.1:notaport", 6330).is_err());
    assert!(parse_endpoints("127.0.0.1:0", 6330).is_err());
    let (ren_db, ren_sql) = parse_ddl_db_and_rewrite_for_sqlite(
        r#"ALTER TABLE "shop"."orders" RENAME TO "shop"."orders_v2""#,
    );
    assert_eq!(ren_db.as_deref(), Some("shop"));
    assert_eq!(ren_sql, r#"ALTER TABLE "orders" RENAME TO "orders_v2""#);

    let wm_off = WatermarkOffset {
        mode: "watermark".into(),
        per_table: [(
            "default.orders".into(),
            WatermarkTableCursor {
                wm: WatermarkValue::Int(9),
                ties: vec![WatermarkValue::Int(10), WatermarkValue::Text("k".into())],
            },
        )]
        .into_iter()
        .collect(),
    };
    let wm_json = serde_json::to_value(&wm_off).unwrap();
    let wm_back: WatermarkOffset = serde_json::from_value(wm_json).unwrap();
    assert_eq!(wm_back, wm_off);
    assert_eq!(
        wm_back.per_table["default.orders"].wm.to_sql_value(),
        SqlValue::Integer(9)
    );
    // Legacy string watermark offset still deserializes cleanly
    let legacy: WatermarkOffset = serde_json::from_value(serde_json::json!({
        "mode": "watermark",
        "per_table": { "default.t": { "wm": "2026-12-13", "ties": ["a"] } }
    }))
    .unwrap();
    assert_eq!(
        legacy.per_table["default.t"].wm,
        WatermarkValue::Text("2026-12-13".into())
    );
}

#[tokio::test]
async fn native_cdc_forwards_ddl_preserves_mid_batch_stop_offset_and_rejects_missing_table() {
    use std::sync::{Arc, Mutex};
    use rustcdc_connector_api::StreamMessage;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let srv = tokio::spawn(async move {
        let (mut sock, _) = listener.accept().await.unwrap();
        // Verify empty requested DB is accepted and server returns "default"
        let hello = read_wire_message_limited(&mut sock, 65536, false)
            .await
            .unwrap()
            .unwrap();
        let req_db = match hello {
            WireMessage::AuthHello { database, .. } => database,
            other => panic!("unexpected {:?}", other),
        };
        assert_eq!(req_db, "");
        let nonce = [9u8; 32];
        write_wire_message(
            &mut sock,
            &WireMessage::AuthChallenge {
                nonce,
                server_version: "rustsql/0.1.7".into(),
                server_caps: CAP_CDC,
            },
            false,
        )
        .await
        .unwrap();
        let _ = read_wire_message_limited(&mut sock, 65536, false).await.unwrap();
        write_wire_message(
            &mut sock,
            &WireMessage::AuthOk {
                session_id: 1,
                database: "default".into(),
            },
            false,
        )
        .await
        .unwrap();
        // Second connection used for actual CDC stream on resolved "default" DB
        let (mut sock2, _) = listener.accept().await.unwrap();
        let _ = read_wire_message_limited(&mut sock2, 65536, false).await.unwrap();
        write_wire_message(
            &mut sock2,
            &WireMessage::AuthChallenge {
                nonce,
                server_version: "rustsql/0.1.7".into(),
                server_caps: CAP_CDC,
            },
            false,
        )
        .await
        .unwrap();
        let _ = read_wire_message_limited(&mut sock2, 65536, false).await.unwrap();
        write_wire_message(
            &mut sock2,
            &WireMessage::AuthOk {
                session_id: 2,
                database: "default".into(),
            },
            false,
        )
        .await
        .unwrap();

        while let Ok(Some(msg)) = read_wire_message_limited(&mut sock2, 64 * 1024 * 1024, false).await {
            match msg {
                WireMessage::CdcStatus => {
                    write_wire_message(
                        &mut sock2,
                        &WireMessage::CdcStatusResp(CdcStatus {
                            enabled: true,
                            db_uuid: "uuid-mid".into(),
                            min_event_id: 1,
                            latest_event_id: 10,
                            pruned_through_id: 0,
                            committed_seq: 10,
                            retention_secs: 3600,
                        }),
                        false,
                    )
                    .await
                    .unwrap();
                }
                WireMessage::Query { sql, .. } => {
                    let rows = if sql.to_ascii_uppercase().contains("PRAGMA TABLE_XINFO") {
                        vec![
                            vec![
                                SqlValue::Integer(0),
                                SqlValue::Text("id".into()),
                                SqlValue::Text("INTEGER".into()),
                                SqlValue::Integer(1),
                                SqlValue::Null,
                                SqlValue::Integer(1),
                                SqlValue::Integer(0),
                            ],
                            vec![
                                SqlValue::Integer(1),
                                SqlValue::Text("name".into()),
                                SqlValue::Text("TEXT".into()),
                                SqlValue::Integer(0),
                                SqlValue::Null,
                                SqlValue::Integer(0),
                                SqlValue::Integer(0),
                            ],
                        ]
                    } else {
                        vec![]
                    };
                    write_wire_message(
                        &mut sock2,
                        &WireMessage::ResultHeader {
                            engine: 2,
                            columns: vec![],
                        },
                        false,
                    )
                    .await
                    .unwrap();
                    if !rows.is_empty() {
                        write_wire_message(
                            &mut sock2,
                            &WireMessage::RowChunk { rows, more: false },
                            false,
                        )
                        .await
                        .unwrap();
                    }
                    write_wire_message(
                        &mut sock2,
                        &WireMessage::ResultEnd {
                            engine: 2,
                            rows_affected: 0,
                            last_insert_rowid: 0,
                            total_rows: 2,
                            elapsed_us: 1,
                        },
                        false,
                    )
                    .await
                    .unwrap();
                }
                WireMessage::CdcFetch { .. } => {
                    // Return 1 DDL (event 11) + 2 Inserts (event 12, event 13) with latest_event_id=99.
                    // The callback triggers stop_rx after event 12, so event 13 is NOT consumed
                    // and offset MUST stay at 12 (NEVER jump to 99!).
                    write_wire_message(
                        &mut sock2,
                        &WireMessage::CdcBatch(CdcBatch {
                            db_uuid: "uuid-mid".into(),
                            latest_event_id: 99,
                            pruned_through_id: 0,
                            gap_detected: false,
                            has_more: false,
                            events: vec![
                                CdcEvent {
                                    event_id: 11,
                                    committed_seq: 11,
                                    ts_ms: 1_000,
                                    table: "orders".into(),
                                    op: CdcOp::Ddl,
                                    rowid: 0,
                                    old_rowid: 0,
                                    columns: vec![],
                                    before: None,
                                    after: None,
                                    ddl_sql: Some("ALTER TABLE orders ADD COLUMN note TEXT".into()),
                                },
                                CdcEvent {
                                    event_id: 12,
                                    committed_seq: 12,
                                    ts_ms: 1_001,
                                    table: "orders".into(),
                                    op: CdcOp::Insert,
                                    rowid: 1,
                                    old_rowid: 0,
                                    columns: vec!["id".into(), "name".into()],
                                    before: None,
                                    after: Some(vec![SqlValue::Integer(1), SqlValue::Text("a".into())]),
                                    ddl_sql: None,
                                },
                                CdcEvent {
                                    event_id: 13,
                                    committed_seq: 13,
                                    ts_ms: 1_002,
                                    table: "orders".into(),
                                    op: CdcOp::Insert,
                                    rowid: 2,
                                    old_rowid: 0,
                                    columns: vec!["id".into(), "name".into()],
                                    before: None,
                                    after: Some(vec![SqlValue::Integer(2), SqlValue::Text("b".into())]),
                                    ddl_sql: None,
                                },
                            ],
                        }),
                        false,
                    )
                    .await
                    .unwrap();
                    break;
                }
                _ => break,
            }
        }
    });

    let mut ds = mk_ds("127.0.0.1", port, "");
    ds.extra_config
        .insert("initial_snapshot".into(), serde_json::json!(false));
    let adv = EffectiveAdvancedParams {
        rustsql_cdc_mode: Some("native_cdc".into()),
        ..Default::default()
    };
    let conn = RustSqlConnector::new(&ds, &adv).unwrap();

    let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    let seen_ddls: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let seen_changes: Arc<Mutex<usize>> = Arc::new(Mutex::new(0));
    let last_offset: Arc<Mutex<Option<serde_json::Value>>> = Arc::new(Mutex::new(None));

    let ddls_c = seen_ddls.clone();
    let changes_c = seen_changes.clone();
    let off_c = last_offset.clone();
    let mut cb: rustcdc_connector_api::StreamCallback<'_> = Box::new(move |msg| {
        let ddls_c = ddls_c.clone();
        let changes_c = changes_c.clone();
        let off_c = off_c.clone();
        let stop_tx = stop_tx.clone();
        Box::pin(async move {
            match msg {
                StreamMessage::Ddl { sql, .. } => {
                    ddls_c.lock().unwrap().push(sql);
                }
                StreamMessage::Change(_) => {
                    let mut n = changes_c.lock().unwrap();
                    *n += 1;
                    // Signal stop right after consuming event 12, BEFORE event 13!
                    if *n == 1 {
                        let _ = stop_tx.send(true);
                    }
                }
                StreamMessage::Offset(v) => {
                    *off_c.lock().unwrap() = Some(v);
                }
                _ => {}
            }
            Ok(())
        })
    });

    conn.run_stream(&[ResourceId::new("", "orders")], None, &mut cb, stop_rx)
        .await
        .unwrap();
    srv.await.unwrap();

    assert_eq!(
        *seen_ddls.lock().unwrap(),
        vec!["ALTER TABLE orders ADD COLUMN note TEXT".to_string()]
    );
    assert_eq!(*seen_changes.lock().unwrap(), 1);
    let final_off = last_offset.lock().unwrap().clone().expect("offset emitted");
    let parsed = parse_native_cdc_offset(&final_off).unwrap();
    assert_eq!(
        parsed.per_db["default"].event_id, 12,
        "mid-batch stop MUST NOT advance cursor to latest_event_id (99) past unconsumed event 13"
    );

    // Watermark mode must reject mismatched checkpoint mode
    let wm_adv = EffectiveAdvancedParams {
        rustsql_cdc_mode: Some("watermark".into()),
        rustsql_watermark_column: Some("id".into()),
        ..Default::default()
    };
    let wm_conn = RustSqlConnector::new(&mk_ds("127.0.0.1", port, "default"), &wm_adv).unwrap();
    let (_tx2, rx2) = tokio::sync::watch::channel(false);
    let mut noop_cb: rustcdc_connector_api::StreamCallback<'_> =
        Box::new(|_| Box::pin(async { Ok(()) }));
    let bad_wm_off = serde_json::json!({"mode": "native_cdc", "per_table": {}});
    let err = wm_conn
        .run_stream(
            &[ResourceId::new("default", "orders")],
            Some(bad_wm_off),
            &mut noop_cb,
            rx2,
        )
        .await
        .unwrap_err();
    assert!(format!("{:#}", err).contains("模式不匹配"));
}

#[test]
fn hybrid_cdc_spool_spills_to_disk_preserves_order_and_cleans_up() {
    use crate::cdc::HybridCdcSpool;

    let mk_ev = |id: u64| CdcEvent {
        event_id: id,
        committed_seq: id,
        ts_ms: 1_700_000_000_000 + id as i64,
        table: "call_records".into(),
        op: CdcOp::Insert,
        rowid: id as i64,
        old_rowid: 0,
        columns: vec!["id".into()],
        before: None,
        after: Some(vec![SqlValue::Integer(id as i64)]),
        ddl_sql: None,
    };

    // 1. Spill past mem_limit=2 -> 2 in memory + 3 on disk JSONL
    let mut spool = HybridCdcSpool::with_mem_limit(2);
    assert!(spool.is_empty());
    for id in 1..=5 {
        spool.push(mk_ev(id)).unwrap();
    }
    assert!(!spool.is_empty());

    let mut drain = spool.take_all().unwrap();
    assert!(spool.is_empty());

    let mut collected = Vec::new();
    while let Some(chunk) = drain.next_chunk(2).unwrap() {
        collected.extend(chunk.into_iter().map(|e| e.event_id));
    }
    assert_eq!(collected, vec![1, 2, 3, 4, 5]);
    assert!(drain.next_chunk(2).unwrap().is_none());

    // 2. Legacy offset without `snapshot_done` defaults to `true`
    let legacy = serde_json::json!({
        "mode": "native_cdc",
        "per_db": { "shared_call": { "db_uuid": "u-legacy", "event_id": 42 } }
    });
    let parsed = parse_native_cdc_offset(&legacy).unwrap();
    assert_eq!(parsed.per_db["shared_call"].event_id, 42);
    assert!(parsed.per_db["shared_call"].snapshot_done);
}

#[tokio::test]
async fn native_cdc_snapshot_drains_live_cdc_concurrently_without_pruning_and_emits_lifecycle() {
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();

    let latest_id = Arc::new(AtomicU64::new(100));
    let pruned_id = Arc::new(AtomicU64::new(0));
    let snap_in_progress = Arc::new(AtomicBool::new(false));
    let cdc_drained_during_snap = Arc::new(AtomicBool::new(false));
    let stop_srv = Arc::new(AtomicBool::new(false));

    let latest_s = latest_id.clone();
    let pruned_s = pruned_id.clone();
    let snap_flag_s = snap_in_progress.clone();
    let drained_s = cdc_drained_during_snap.clone();
    let stop_srv_s = stop_srv.clone();

    let srv = tokio::spawn(async move {
        loop {
            if stop_srv_s.load(Ordering::Acquire) {
                break;
            }
            let Ok(Ok((mut sock, _))) =
                tokio::time::timeout(Duration::from_millis(50), listener.accept()).await
            else {
                continue;
            };
            let latest_c = latest_s.clone();
            let pruned_c = pruned_s.clone();
            let snap_flag_c = snap_flag_s.clone();
            let drained_c = drained_s.clone();
            tokio::spawn(async move {
                let Ok(Some(WireMessage::AuthHello { database, .. })) =
                    read_wire_message_limited(&mut sock, 65536, false).await
                else {
                    return;
                };
                let mut cur_db = if database.is_empty() {
                    "shared_call".to_string()
                } else {
                    database
                };
                let _ = write_wire_message(
                    &mut sock,
                    &WireMessage::AuthChallenge {
                        nonce: [9u8; 32],
                        server_version: "rustsql/0.1.7".into(),
                        server_caps: CAP_CDC,
                    },
                    false,
                )
                .await;
                let _ = read_wire_message_limited(&mut sock, 65536, false).await;
                let _ = write_wire_message(
                    &mut sock,
                    &WireMessage::AuthOk {
                        session_id: 1,
                        database: cur_db.clone(),
                    },
                    false,
                )
                .await;

                while let Ok(Some(msg)) =
                    read_wire_message_limited(&mut sock, 64 * 1024 * 1024, false).await
                {
                    match msg {
                        WireMessage::UseDb { database } => {
                            cur_db = database;
                            let _ = write_wire_message(
                                &mut sock,
                                &WireMessage::AuthOk {
                                    session_id: 1,
                                    database: cur_db.clone(),
                                },
                                false,
                            )
                            .await;
                        }
                        WireMessage::CdcStatus => {
                            let lat = latest_c.load(Ordering::Acquire);
                            let pru = pruned_c.load(Ordering::Acquire);
                            let _ = write_wire_message(
                                &mut sock,
                                &WireMessage::CdcStatusResp(CdcStatus {
                                    enabled: true,
                                    db_uuid: "uuid-shared-call".into(),
                                    min_event_id: pru.saturating_add(1),
                                    latest_event_id: lat,
                                    pruned_through_id: pru,
                                    committed_seq: lat,
                                    retention_secs: 60,
                                }),
                                false,
                            )
                            .await;
                        }
                        WireMessage::Query { sql, .. } => {
                            let up = sql.to_ascii_uppercase();
                            let _ = write_wire_message(
                                &mut sock,
                                &WireMessage::ResultHeader {
                                    engine: 2,
                                    columns: vec![],
                                },
                                false,
                            )
                            .await;
                            if up.contains("PRAGMA TABLE_XINFO") {
                                let rows = vec![
                                    vec![
                                        SqlValue::Integer(0),
                                        SqlValue::Text("id".into()),
                                        SqlValue::Text("INTEGER".into()),
                                        SqlValue::Integer(1),
                                        SqlValue::Null,
                                        SqlValue::Integer(1),
                                        SqlValue::Integer(0),
                                    ],
                                    vec![
                                        SqlValue::Integer(1),
                                        SqlValue::Text("val".into()),
                                        SqlValue::Text("TEXT".into()),
                                        SqlValue::Integer(0),
                                        SqlValue::Null,
                                        SqlValue::Integer(0),
                                        SqlValue::Integer(0),
                                    ],
                                ];
                                let _ = write_wire_message(
                                    &mut sock,
                                    &WireMessage::RowChunk { rows, more: false },
                                    false,
                                )
                                .await;
                            } else if up.contains("SELECT COUNT(*)") {
                                let _ = write_wire_message(
                                    &mut sock,
                                    &WireMessage::RowChunk {
                                        rows: vec![vec![SqlValue::Integer(2)]],
                                        more: false,
                                    },
                                    false,
                                )
                                .await;
                            } else if up.contains("FROM \"ORDERS\"") {
                                // Simulate a slow snapshot during which new CDC events 101..=105 arrive
                                // and older CDC logs prune up to 102!
                                snap_flag_c.store(true, Ordering::Release);
                                let _ = write_wire_message(
                                    &mut sock,
                                    &WireMessage::RowChunk {
                                        rows: vec![vec![
                                            SqlValue::Integer(1),
                                            SqlValue::Text("snap_1".into()),
                                        ]],
                                        more: true,
                                    },
                                    false,
                                )
                                .await;
                                latest_c.store(103, Ordering::Release);
                                tokio::time::sleep(Duration::from_millis(80)).await;
                                // Advance prune horizon past initial anchor (100) while snapshot is still running!
                                pruned_c.store(101, Ordering::Release);
                                latest_c.store(105, Ordering::Release);
                                tokio::time::sleep(Duration::from_millis(80)).await;
                                let _ = write_wire_message(
                                    &mut sock,
                                    &WireMessage::RowChunk {
                                        rows: vec![vec![
                                            SqlValue::Integer(2),
                                            SqlValue::Text("snap_2".into()),
                                        ]],
                                        more: false,
                                    },
                                    false,
                                )
                                .await;
                                snap_flag_c.store(false, Ordering::Release);
                            }
                            let _ = write_wire_message(
                                &mut sock,
                                &WireMessage::ResultEnd {
                                    engine: 2,
                                    rows_affected: 0,
                                    last_insert_rowid: 0,
                                    total_rows: 2,
                                    elapsed_us: 1,
                                },
                                false,
                            )
                            .await;
                        }
                        WireMessage::CdcFetch {
                            after_event_id,
                            wait_ms,
                            ..
                        } => {
                            let lat = latest_c.load(Ordering::Acquire);
                            let pru = pruned_c.load(Ordering::Acquire);
                            if after_event_id < pru {
                                let _ = write_wire_message(
                                    &mut sock,
                                    &WireMessage::CdcBatch(CdcBatch {
                                        db_uuid: "uuid-shared-call".into(),
                                        latest_event_id: lat,
                                        pruned_through_id: pru,
                                        gap_detected: true,
                                        has_more: false,
                                        events: vec![],
                                    }),
                                    false,
                                )
                                .await;
                                break;
                            }
                            if after_event_id < lat {
                                if snap_flag_c.load(Ordering::Acquire) {
                                    drained_c.store(true, Ordering::Release);
                                }
                                let events: Vec<CdcEvent> = ((after_event_id + 1)..=lat)
                                    .map(|eid| CdcEvent {
                                        event_id: eid,
                                        committed_seq: eid,
                                        ts_ms: 1_700_000_000_000 + eid as i64,
                                        table: "orders".into(),
                                        op: CdcOp::Insert,
                                        rowid: eid as i64,
                                        old_rowid: 0,
                                        columns: vec!["id".into(), "val".into()],
                                        before: None,
                                        after: Some(vec![
                                            SqlValue::Integer(eid as i64),
                                            SqlValue::Text(format!("cdc_{}", eid)),
                                        ]),
                                        ddl_sql: None,
                                    })
                                    .collect();
                                let _ = write_wire_message(
                                    &mut sock,
                                    &WireMessage::CdcBatch(CdcBatch {
                                        db_uuid: "uuid-shared-call".into(),
                                        latest_event_id: lat,
                                        pruned_through_id: pru,
                                        gap_detected: false,
                                        has_more: false,
                                        events,
                                    }),
                                    false,
                                )
                                .await;
                            } else {
                                if wait_ms > 0 {
                                    tokio::time::sleep(Duration::from_millis(
                                        (wait_ms as u64).min(30),
                                    ))
                                    .await;
                                }
                                let _ = write_wire_message(
                                    &mut sock,
                                    &WireMessage::CdcBatch(CdcBatch {
                                        db_uuid: "uuid-shared-call".into(),
                                        latest_event_id: lat,
                                        pruned_through_id: pru,
                                        gap_detected: false,
                                        has_more: false,
                                        events: vec![],
                                    }),
                                    false,
                                )
                                .await;
                            }
                        }
                        _ => break,
                    }
                }
            });
        }
    });

    let ds = mk_ds("127.0.0.1", port, "shared_call");
    let adv = EffectiveAdvancedParams {
        rustsql_cdc_mode: Some("native_cdc".into()),
        ..Default::default()
    };
    let conn = RustSqlConnector::new(&ds, &adv).unwrap();

    let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    let timeline: Arc<std::sync::Mutex<Vec<String>>> = Arc::new(std::sync::Mutex::new(Vec::new()));
    let last_off: Arc<std::sync::Mutex<Option<serde_json::Value>>> =
        Arc::new(std::sync::Mutex::new(None));
    let tl_c = timeline.clone();
    let off_c = last_off.clone();
    let stop_c = stop_tx.clone();

    let mut cb: rustcdc_connector_api::StreamCallback<'_> = Box::new(move |msg| {
        let tl = tl_c.clone();
        let off = off_c.clone();
        let st = stop_c.clone();
        Box::pin(async move {
            match msg {
                StreamMessage::SnapshotTableStart {
                    resource,
                    total_rows,
                } => {
                    tl.lock()
                        .unwrap()
                        .push(format!("start:{}:{}", resource.name, total_rows));
                }
                StreamMessage::Change(ev) => {
                    let v = ev
                        .row
                        .values
                        .get(1)
                        .and_then(|c| match c {
                            CellValue::String(s) => Some(s.clone()),
                            _ => None,
                        })
                        .unwrap_or_default();
                    tl.lock().unwrap().push(format!("row:{}", v));
                }
                StreamMessage::SnapshotTableDone {
                    resource,
                    done_rows,
                } => {
                    tl.lock()
                        .unwrap()
                        .push(format!("done:{}:{}", resource.name, done_rows));
                }
                StreamMessage::SnapshotAllDone => {
                    tl.lock().unwrap().push("all_done".into());
                    let _ = st.send(true);
                }
                StreamMessage::Offset(v) => {
                    *off.lock().unwrap() = Some(v);
                }
                _ => {}
            }
            Ok(())
        })
    });

    conn.run_stream(
        &[ResourceId::new("shared_call", "orders")],
        None,
        &mut cb,
        stop_rx,
    )
    .await
    .unwrap();
    stop_srv.store(true, Ordering::Release);
    let _ = srv.await;

    assert!(
        cdc_drained_during_snap.load(Ordering::Acquire),
        "live CDC spooler must drain concurrently during snapshot so pruning never breaks the cursor"
    );
    let events = timeline.lock().unwrap().clone();
    assert_eq!(
        events,
        vec![
            "start:orders:2",
            "row:snap_1",
            "row:snap_2",
            "done:orders:2",
            "row:cdc_101",
            "row:cdc_102",
            "row:cdc_103",
            "row:cdc_104",
            "row:cdc_105",
            "all_done",
        ]
    );
    let parsed = parse_native_cdc_offset(&last_off.lock().unwrap().clone().unwrap()).unwrap();
    assert_eq!(parsed.per_db["shared_call"].event_id, 105);
    assert!(parsed.per_db["shared_call"].snapshot_done);
}

#[tokio::test]
async fn native_cdc_empty_page_has_more_falls_back_unfiltered_and_multiplex_pool_drains_15_dbs() {
    use std::sync::atomic::{AtomicBool, Ordering};

    // Scenario A: filtered CdcFetch returns empty page + has_more=true -> client retries unfiltered
    // and advances cursor past unselected-table events without livelocking.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let saw_unfiltered = Arc::new(AtomicBool::new(false));
    let saw_unfiltered_s = saw_unfiltered.clone();

    let srv = tokio::spawn(async move {
        let (mut sock, _) = listener.accept().await.unwrap();
        let _ = read_wire_message_limited(&mut sock, 65536, false).await;
        let _ = write_wire_message(
            &mut sock,
            &WireMessage::AuthChallenge {
                nonce: [3u8; 32],
                server_version: "rustsql/0.1.7".into(),
                server_caps: CAP_CDC,
            },
            false,
        )
        .await;
        let _ = read_wire_message_limited(&mut sock, 65536, false).await;
        let _ = write_wire_message(
            &mut sock,
            &WireMessage::AuthOk {
                session_id: 1,
                database: "shared_call".into(),
            },
            false,
        )
        .await;

        while let Ok(Some(msg)) =
            read_wire_message_limited(&mut sock, 64 * 1024 * 1024, false).await
        {
            match msg {
                WireMessage::CdcStatus => {
                    let _ = write_wire_message(
                        &mut sock,
                        &WireMessage::CdcStatusResp(CdcStatus {
                            enabled: true,
                            db_uuid: "uuid-empty".into(),
                            min_event_id: 1,
                            latest_event_id: 50,
                            pruned_through_id: 0,
                            committed_seq: 50,
                            retention_secs: 3600,
                        }),
                        false,
                    )
                    .await;
                }
                WireMessage::Query { .. } => {
                    let _ = write_wire_message(
                        &mut sock,
                        &WireMessage::ResultHeader {
                            engine: 2,
                            columns: vec![],
                        },
                        false,
                    )
                    .await;
                    let _ = write_wire_message(
                        &mut sock,
                        &WireMessage::RowChunk {
                            rows: vec![vec![
                                SqlValue::Integer(0),
                                SqlValue::Text("id".into()),
                                SqlValue::Text("INTEGER".into()),
                                SqlValue::Integer(1),
                                SqlValue::Null,
                                SqlValue::Integer(1),
                                SqlValue::Integer(0),
                            ]],
                            more: false,
                        },
                        false,
                    )
                    .await;
                    let _ = write_wire_message(
                        &mut sock,
                        &WireMessage::ResultEnd {
                            engine: 2,
                            rows_affected: 0,
                            last_insert_rowid: 0,
                            total_rows: 1,
                            elapsed_us: 1,
                        },
                        false,
                    )
                    .await;
                }
                WireMessage::CdcFetch {
                    after_event_id,
                    tables,
                    ..
                } => {
                    if !tables.is_empty() && after_event_id == 10 {
                        // Simulate server returning empty page with has_more=true on filtered fetch
                        let _ = write_wire_message(
                            &mut sock,
                            &WireMessage::CdcBatch(CdcBatch {
                                db_uuid: "uuid-empty".into(),
                                latest_event_id: 50,
                                pruned_through_id: 0,
                                gap_detected: false,
                                has_more: true,
                                events: vec![],
                            }),
                            false,
                        )
                        .await;
                    } else if tables.is_empty() && after_event_id == 10 {
                        saw_unfiltered_s.store(true, Ordering::Release);
                        // Unfiltered fallback returns only an unselected table event at id=50!
                        let _ = write_wire_message(
                            &mut sock,
                            &WireMessage::CdcBatch(CdcBatch {
                                db_uuid: "uuid-empty".into(),
                                latest_event_id: 50,
                                pruned_through_id: 0,
                                gap_detected: false,
                                has_more: false,
                                events: vec![CdcEvent {
                                    event_id: 50,
                                    committed_seq: 50,
                                    ts_ms: 1_700_000_000_050,
                                    table: "_ignored_noisy_table".into(),
                                    op: CdcOp::Insert,
                                    rowid: 1,
                                    old_rowid: 0,
                                    columns: vec!["id".into()],
                                    before: None,
                                    after: Some(vec![SqlValue::Integer(1)]),
                                    ddl_sql: None,
                                }],
                            }),
                            false,
                        )
                        .await;
                        break;
                    } else {
                        break;
                    }
                }
                _ => break,
            }
        }
    });

    let ds = mk_ds("127.0.0.1", port, "shared_call");
    let adv = EffectiveAdvancedParams {
        rustsql_cdc_mode: Some("native_cdc".into()),
        ..Default::default()
    };
    let conn = RustSqlConnector::new(&ds, &adv).unwrap();
    let saved = serde_json::json!({
        "mode": "native_cdc",
        "per_db": { "shared_call": { "db_uuid": "uuid-empty", "event_id": 10, "snapshot_done": true } }
    });
    let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    let last_off: Arc<std::sync::Mutex<Option<serde_json::Value>>> =
        Arc::new(std::sync::Mutex::new(None));
    let off_c = last_off.clone();
    let st_c = stop_tx.clone();
    let mut cb: rustcdc_connector_api::StreamCallback<'_> = Box::new(move |msg| {
        let off = off_c.clone();
        let st = st_c.clone();
        Box::pin(async move {
            if let StreamMessage::Offset(v) = msg {
                *off.lock().unwrap() = Some(v);
                let _ = st.send(true);
            }
            Ok(())
        })
    });
    conn.run_stream(
        &[ResourceId::new("shared_call", "orders")],
        Some(saved),
        &mut cb,
        stop_rx,
    )
    .await
    .unwrap();
    let _ = srv.await;

    assert!(saw_unfiltered.load(Ordering::Acquire));
    let parsed = parse_native_cdc_offset(&last_off.lock().unwrap().clone().unwrap()).unwrap();
    assert_eq!(
        parsed.per_db["shared_call"].event_id, 50,
        "unselected-table event from unfiltered fallback MUST advance persisted offset to 50"
    );

    // Scenario B: 15 databases (> MAX_DEDICATED_CDC_CONNS=12) exercises multiplexed worker pool
    // with continuous `has_more` draining and zero cross-DB 200ms blocking.
    let listener2 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port2 = listener2.local_addr().unwrap().port();
    let stop_srv2 = Arc::new(AtomicBool::new(false));
    let stop_srv2_s = stop_srv2.clone();

    let srv2 = tokio::spawn(async move {
        loop {
            if stop_srv2_s.load(Ordering::Acquire) {
                break;
            }
            let Ok(Ok((mut sock, _))) =
                tokio::time::timeout(Duration::from_millis(50), listener2.accept()).await
            else {
                continue;
            };
            tokio::spawn(async move {
                let Ok(Some(WireMessage::AuthHello { database, .. })) =
                    read_wire_message_limited(&mut sock, 65536, false).await
                else {
                    return;
                };
                let mut cur_db = database;
                let _ = write_wire_message(
                    &mut sock,
                    &WireMessage::AuthChallenge {
                        nonce: [4u8; 32],
                        server_version: "rustsql/0.1.7".into(),
                        server_caps: CAP_CDC,
                    },
                    false,
                )
                .await;
                let _ = read_wire_message_limited(&mut sock, 65536, false).await;
                let _ = write_wire_message(
                    &mut sock,
                    &WireMessage::AuthOk {
                        session_id: 1,
                        database: cur_db.clone(),
                    },
                    false,
                )
                .await;

                while let Ok(Some(msg)) =
                    read_wire_message_limited(&mut sock, 64 * 1024 * 1024, false).await
                {
                    match msg {
                        WireMessage::UseDb { database } => {
                            cur_db = database;
                            let _ = write_wire_message(
                                &mut sock,
                                &WireMessage::AuthOk {
                                    session_id: 1,
                                    database: cur_db.clone(),
                                },
                                false,
                            )
                            .await;
                        }
                        WireMessage::CdcStatus => {
                            let _ = write_wire_message(
                                &mut sock,
                                &WireMessage::CdcStatusResp(CdcStatus {
                                    enabled: true,
                                    db_uuid: format!("uuid-{}", cur_db),
                                    min_event_id: 1,
                                    latest_event_id: 100,
                                    pruned_through_id: 0,
                                    committed_seq: 100,
                                    retention_secs: 3600,
                                }),
                                false,
                            )
                            .await;
                        }
                        WireMessage::Query { .. } => {
                            let _ = write_wire_message(
                                &mut sock,
                                &WireMessage::ResultHeader {
                                    engine: 2,
                                    columns: vec![],
                                },
                                false,
                            )
                            .await;
                            let _ = write_wire_message(
                                &mut sock,
                                &WireMessage::RowChunk {
                                    rows: vec![vec![
                                        SqlValue::Integer(0),
                                        SqlValue::Text("id".into()),
                                        SqlValue::Text("INTEGER".into()),
                                        SqlValue::Integer(1),
                                        SqlValue::Null,
                                        SqlValue::Integer(1),
                                        SqlValue::Integer(0),
                                    ]],
                                    more: false,
                                },
                                false,
                            )
                            .await;
                            let _ = write_wire_message(
                                &mut sock,
                                &WireMessage::ResultEnd {
                                    engine: 2,
                                    rows_affected: 0,
                                    last_insert_rowid: 0,
                                    total_rows: 1,
                                    elapsed_us: 1,
                                },
                                false,
                            )
                            .await;
                        }
                        WireMessage::CdcFetch {
                            after_event_id,
                            wait_ms,
                            ..
                        } => {
                            if cur_db == "db_14" && after_event_id < 103 {
                                let next_id = after_event_id + 1;
                                let _ = write_wire_message(
                                    &mut sock,
                                    &WireMessage::CdcBatch(CdcBatch {
                                        db_uuid: "uuid-db_14".into(),
                                        latest_event_id: 103,
                                        pruned_through_id: 0,
                                        gap_detected: false,
                                        has_more: next_id < 103,
                                        events: vec![CdcEvent {
                                            event_id: next_id,
                                            committed_seq: next_id,
                                            ts_ms: 1_700_000_000_000 + next_id as i64,
                                            table: "t1".into(),
                                            op: CdcOp::Insert,
                                            rowid: next_id as i64,
                                            old_rowid: 0,
                                            columns: vec!["id".into()],
                                            before: None,
                                            after: Some(vec![SqlValue::Integer(next_id as i64)]),
                                            ddl_sql: None,
                                        }],
                                    }),
                                    false,
                                )
                                .await;
                            } else {
                                if wait_ms > 0 {
                                    tokio::time::sleep(Duration::from_millis(
                                        (wait_ms as u64).min(20),
                                    ))
                                    .await;
                                }
                                let _ = write_wire_message(
                                    &mut sock,
                                    &WireMessage::CdcBatch(CdcBatch {
                                        db_uuid: format!("uuid-{}", cur_db),
                                        latest_event_id: 100,
                                        pruned_through_id: 0,
                                        gap_detected: false,
                                        has_more: false,
                                        events: vec![],
                                    }),
                                    false,
                                )
                                .await;
                            }
                        }
                        _ => break,
                    }
                }
            });
        }
    });

    let mut per_db = serde_json::Map::new();
    let mut resources = Vec::new();
    for i in 0..15 {
        let db_name = format!("db_{:02}", i);
        resources.push(ResourceId::new(&db_name, "t1"));
        per_db.insert(
            db_name.clone(),
            serde_json::json!({
                "db_uuid": format!("uuid-{}", db_name),
                "event_id": 100,
                "snapshot_done": true
            }),
        );
    }
    let saved15 = serde_json::json!({ "mode": "native_cdc", "per_db": per_db });
    let ds2 = mk_ds("127.0.0.1", port2, "db_00");
    let conn2 = RustSqlConnector::new(&ds2, &adv).unwrap();

    let (stop2_tx, stop2_rx) = tokio::sync::watch::channel(false);
    let got_ids: Arc<std::sync::Mutex<Vec<i64>>> = Arc::new(std::sync::Mutex::new(Vec::new()));
    let got_c = got_ids.clone();
    let st2_c = stop2_tx.clone();
    let mut cb2: rustcdc_connector_api::StreamCallback<'_> = Box::new(move |msg| {
        let g = got_c.clone();
        let st = st2_c.clone();
        Box::pin(async move {
            if let StreamMessage::Change(ev) = msg {
                if let Some(&CellValue::Int(id)) = ev.row.values.first() {
                    let mut guard = g.lock().unwrap();
                    guard.push(id);
                    if guard.len() >= 3 {
                        let _ = st.send(true);
                    }
                }
            }
            Ok(())
        })
    });

    let started = std::time::Instant::now();
    conn2
        .run_stream(&resources, Some(saved15), &mut cb2, stop2_rx)
        .await
        .unwrap();
    stop_srv2.store(true, Ordering::Release);
    let _ = srv2.await;

    assert_eq!(*got_ids.lock().unwrap(), vec![101, 102, 103]);
    assert!(
        started.elapsed() < Duration::from_secs(3),
        "multiplexed 15-DB pool must drain has_more rapidly without 200ms idle-DB stalls"
    );
}

#[tokio::test]
async fn multiplexed_idle_pool_does_not_spin_after_handoff_channel_closes() {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let stop_srv = Arc::new(AtomicBool::new(false));
    let stop_srv_c = stop_srv.clone();
    let fetch_count = Arc::new(AtomicUsize::new(0));
    let fetch_count_c = fetch_count.clone();

    let srv = tokio::spawn(async move {
        loop {
            if stop_srv_c.load(Ordering::Acquire) {
                break;
            }
            let Ok(Ok((mut sock, _))) =
                tokio::time::timeout(Duration::from_millis(200), listener.accept()).await
            else {
                continue;
            };
            let fc = fetch_count_c.clone();
            tokio::spawn(async move {
                let Ok(Some(WireMessage::AuthHello { database, .. })) =
                    read_wire_message_limited(&mut sock, 65536, false).await
                else {
                    return;
                };
                let mut cur_db = database;
                let _ = write_wire_message(
                    &mut sock,
                    &WireMessage::AuthChallenge {
                        nonce: [4u8; 32],
                        server_version: "rustsql/0.1.13".into(),
                        server_caps: CAP_CDC,
                    },
                    false,
                )
                .await;
                let _ = read_wire_message_limited(&mut sock, 65536, false).await;
                let _ = write_wire_message(
                    &mut sock,
                    &WireMessage::AuthOk {
                        session_id: 1,
                        database: cur_db.clone(),
                    },
                    false,
                )
                .await;
                while let Ok(Some(msg)) =
                    read_wire_message_limited(&mut sock, 64 * 1024 * 1024, false).await
                {
                    match msg {
                        WireMessage::UseDb { database } => {
                            cur_db = database;
                            let _ = write_wire_message(
                                &mut sock,
                                &WireMessage::AuthOk {
                                    session_id: 1,
                                    database: cur_db.clone(),
                                },
                                false,
                            )
                            .await;
                        }
                        WireMessage::Query { .. } => {
                            let _ = write_wire_message(
                                &mut sock,
                                &WireMessage::ResultHeader {
                                    engine: 2,
                                    columns: vec![],
                                },
                                false,
                            )
                            .await;
                            let _ = write_wire_message(
                                &mut sock,
                                &WireMessage::RowChunk {
                                    rows: vec![vec![
                                        SqlValue::Integer(0),
                                        SqlValue::Text("id".into()),
                                        SqlValue::Text("INTEGER".into()),
                                        SqlValue::Integer(1),
                                        SqlValue::Null,
                                        SqlValue::Integer(1),
                                        SqlValue::Integer(0),
                                    ]],
                                    more: false,
                                },
                                false,
                            )
                            .await;
                            let _ = write_wire_message(
                                &mut sock,
                                &WireMessage::ResultEnd {
                                    engine: 2,
                                    rows_affected: 0,
                                    last_insert_rowid: 0,
                                    total_rows: 1,
                                    elapsed_us: 1,
                                },
                                false,
                            )
                            .await;
                        }
                        WireMessage::CdcStatus => {
                            let _ = write_wire_message(
                                &mut sock,
                                &WireMessage::CdcStatusResp(CdcStatus {
                                    enabled: true,
                                    db_uuid: format!("uuid-{}", cur_db),
                                    min_event_id: 1,
                                    latest_event_id: 100,
                                    pruned_through_id: 0,
                                    committed_seq: 100,
                                    retention_secs: 86400,
                                }),
                                false,
                            )
                            .await;
                        }
                        WireMessage::CdcFetch { wait_ms, .. } => {
                            fc.fetch_add(1, Ordering::Relaxed);
                            if wait_ms > 0 {
                                tokio::time::sleep(Duration::from_millis(
                                    (wait_ms as u64).min(150),
                                ))
                                .await;
                            }
                            let _ = write_wire_message(
                                &mut sock,
                                &WireMessage::CdcBatch(CdcBatch {
                                    db_uuid: format!("uuid-{}", cur_db),
                                    latest_event_id: 100,
                                    pruned_through_id: 0,
                                    gap_detected: false,
                                    has_more: false,
                                    events: Vec::new(),
                                }),
                                false,
                            )
                            .await;
                        }
                        _ => break,
                    }
                }
            });
        }
    });

    // 15 idle incremental DBs (> MAX_DEDICATED_CDC_CONNS=12) => pool_txs dropped immediately,
    // exercising the closed `incoming_rx` path on 2-DB multiplexed shards.
    let mut per_db = serde_json::Map::new();
    let mut resources = Vec::new();
    for i in 0..15 {
        let db_name = format!("db_{:02}", i);
        resources.push(ResourceId::new(&db_name, "t1"));
        per_db.insert(
            db_name.clone(),
            serde_json::json!({
                "db_uuid": format!("uuid-{}", db_name),
                "event_id": 100,
                "snapshot_done": true
            }),
        );
    }
    let saved = serde_json::json!({ "mode": "native_cdc", "per_db": per_db });
    let adv = EffectiveAdvancedParams {
        rustsql_cdc_mode: Some("native_cdc".into()),
        rustsql_cdc_wait_ms: Some(200),
        ..Default::default()
    };
    let ds = mk_ds("127.0.0.1", port, "db_00");
    let conn = RustSqlConnector::new(&ds, &adv).unwrap();

    let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    let stop_tx_c = stop_tx.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(500)).await;
        let _ = stop_tx_c.send(true);
    });
    let mut cb: rustcdc_connector_api::StreamCallback<'_> = Box::new(|_| Box::pin(async { Ok(()) }));

    conn.run_stream(&resources, Some(saved), &mut cb, stop_rx)
        .await
        .unwrap();
    stop_srv.store(true, Ordering::Release);
    let _ = srv.await;

    let total_fetches = fetch_count.load(Ordering::Relaxed);
    // With 15 idle DBs and 200ms idle sleep over 500ms, healthy polling produces ~45-70 fetches.
    // The closed-channel spin bug produced thousands of empty fetches in 500ms.
    assert!(
        total_fetches <= 150,
        "multiplexed idle pool spun excessively after incoming_rx closed: {} CdcFetch calls in 500ms",
        total_fetches
    );
}

#[test]
fn rustsql_tls_mode_aliases_fail_fast_and_ca_pem_rejects_local_path_and_redacts_debug() {
    for raw in [
        "require",
        "true",
        "1",
        "on",
        "verify",
        "verify-full",
        "verify_full",
        "verify-ca",
        "verify_ca",
        "prefer",
    ] {
        let mut ds = mk_ds("127.0.0.1", 6330, "app");
        ds.extra_config
            .insert("tls_mode".into(), serde_json::json!(raw));
        let cfg = RustSqlConfig::from_spec(&ds, &EffectiveAdvancedParams::default()).unwrap();
        assert_eq!(
            cfg.tls_mode,
            TlsMode::Require,
            "tls_mode '{}' must map to TlsMode::Require without silent plaintext downgrade",
            raw
        );
    }

    for raw in ["insecure", "skip-verify", "skip_verify"] {
        let mut ds = mk_ds("127.0.0.1", 6330, "app");
        ds.extra_config
            .insert("tls_mode".into(), serde_json::json!(raw));
        let cfg = RustSqlConfig::from_spec(&ds, &EffectiveAdvancedParams::default()).unwrap();
        assert_eq!(cfg.tls_mode, TlsMode::Insecure, "tls_mode '{}'", raw);
    }

    for raw in ["off", "disable", "disabled", "none", "false", "0"] {
        let mut ds = mk_ds("127.0.0.1", 6330, "app");
        ds.extra_config
            .insert("tls_mode".into(), serde_json::json!(raw));
        let cfg = RustSqlConfig::from_spec(&ds, &EffectiveAdvancedParams::default()).unwrap();
        assert_eq!(cfg.tls_mode, TlsMode::Off, "tls_mode '{}'", raw);
    }

    // Unknown tls_mode must fail fast instead of silently downgrading to Off
    let mut bad_ds = mk_ds("127.0.0.1", 6330, "app");
    bad_ds
        .extra_config
        .insert("tls_mode".into(), serde_json::json!("bogus_tls"));
    assert!(
        RustSqlConfig::from_spec(&bad_ds, &EffectiveAdvancedParams::default()).is_err(),
        "unknown tls_mode must return Err"
    );

    // Local filesystem paths must be rejected instead of read from disk
    let mut path_ds = mk_ds("127.0.0.1", 6330, "app");
    path_ds
        .extra_config
        .insert("tls_mode".into(), serde_json::json!("require"));
    path_ds
        .extra_config
        .insert("ca_pem".into(), serde_json::json!("/etc/hosts"));
    let err = RustSqlConfig::from_spec(&path_ds, &EffectiveAdvancedParams::default())
        .expect_err("local file path in ca_pem must be rejected");
    assert!(
        err.to_string().contains("PEM"),
        "expected inline PEM rejection error, got: {}",
        err
    );

    // Debug output must never leak plaintext password
    let mut secret_ds = mk_ds("127.0.0.1", 6330, "app");
    secret_ds.password = "SUPER_SECRET_RUSTSQL_PASS_999".into();
    let cfg = RustSqlConfig::from_spec(&secret_ds, &EffectiveAdvancedParams::default()).unwrap();
    let dbg = format!("{:?}", cfg);
    assert!(
        !dbg.contains("SUPER_SECRET_RUSTSQL_PASS_999"),
        "RustSqlConfig Debug output leaked plaintext password: {}",
        dbg
    );
}

#[test]
fn parse_ddl_db_rewrites_delete_from_comments_and_unqualified_rename() {
    let (db, sql) = parse_ddl_db_and_rewrite_for_sqlite("DELETE FROM \"ods\".\"orders\"");
    assert_eq!(db.as_deref(), Some("ods"));
    assert_eq!(sql, "DELETE FROM \"orders\"");

    let (db2, sql2) = parse_ddl_db_and_rewrite_for_sqlite(
        "/* update table */ ALTER TABLE \"shop\".\"orders\" ADD COLUMN \"note\" TEXT",
    );
    assert_eq!(db2.as_deref(), Some("shop"));
    assert_eq!(
        sql2,
        "/* update table */ ALTER TABLE \"orders\" ADD COLUMN \"note\" TEXT"
    );

    let (db3, sql3) = parse_ddl_db_and_rewrite_for_sqlite(
        "ALTER TABLE \"orders\" RENAME TO \"shop\".\"orders_v2\"",
    );
    assert_eq!(db3, None);
    assert_eq!(sql3, "ALTER TABLE \"orders\" RENAME TO \"orders_v2\"");
}

#[tokio::test]
async fn rustsql_hardening_ipv6_ports_consistency_cell_cap_spool_nan_and_corrupt_split() {
    // 1. Strict IPv6 port validation
    assert!(parse_endpoints("[::1]:0", 5432).is_err(), "IPv6 port 0 must fail");
    assert!(parse_endpoints("[::1]:abc", 5432).is_err(), "IPv6 non-numeric port must fail");
    assert!(parse_endpoints("[::1]junk", 5432).is_err(), "IPv6 trailing junk must fail");
    let v6_ok = parse_endpoints("[::1]:6330", 5432).unwrap();
    assert_eq!(v6_ok.len(), 1);
    assert_eq!(v6_ok[0].host, "::1");
    assert_eq!(v6_ok[0].port, 6330);

    // 2. Uppercase consistency normalized before validation
    let mut ds_cons = mk_ds("127.0.0.1", 6330, "app");
    ds_cons
        .extra_config
        .insert("consistency".into(), serde_json::json!("STRONG"));
    let cfg = RustSqlConfig::from_spec(&ds_cons, &EffectiveAdvancedParams::default()).unwrap();
    assert_eq!(cfg.consistency.as_deref(), Some("strong"));

    // 3. HybridCdcSpool normalizes non-finite floats so JSON spill never errors and sets 0600 perms
    let mut spool = crate::cdc::HybridCdcSpool::with_mem_limit(1);
    let mk_ev = |id: u64, v: SqlValue| CdcEvent {
        event_id: id,
        committed_seq: id,
        ts_ms: 1_700_000_000_000,
        table: "t".into(),
        op: CdcOp::Insert,
        rowid: id as i64,
        old_rowid: 0,
        columns: vec!["x".into()],
        before: None,
        after: Some(vec![v]),
        ddl_sql: None,
    };
    spool.push(mk_ev(1, SqlValue::Real(1.5))).unwrap();
    spool
        .push(mk_ev(2, SqlValue::Real(f64::NAN)))
        .expect("spilling non-finite f64 must normalize instead of failing JSON write");
    spool
        .push(mk_ev(3, SqlValue::Real(f64::INFINITY)))
        .expect("spilling infinity must normalize");
    let mut drain = spool.take_all().unwrap();
    let mut drained = Vec::new();
    while let Some(chunk) = drain.next_chunk(10).unwrap() {
        drained.extend(chunk);
    }
    assert_eq!(drained.len(), 3);
    assert_eq!(drained[1].after.as_ref().unwrap()[0], SqlValue::Null);
    assert_eq!(drained[2].after.as_ref().unwrap()[0], SqlValue::Null);

    // 4. RowChunk > 1_000_000 cells must be rejected against Zstd OOM amplification
    let mut huge_payload = Vec::with_capacity(8 + 1_000_001);
    huge_payload.extend_from_slice(&1_000_001u32.to_be_bytes());
    huge_payload.extend_from_slice(&1u32.to_be_bytes());
    huge_payload.resize(8 + 1_000_001, 0u8); // tag 0 = SqlValue::Null
    let mut frame = Vec::new();
    frame.extend_from_slice(&[b'R', b'S', MsgType::RowChunk as u8, 0]);
    frame.extend_from_slice(&(huge_payload.len() as u32).to_be_bytes());
    frame.extend_from_slice(&huge_payload);
    let mut slice: &[u8] = &frame;
    assert!(
        read_wire_message_limited(&mut slice, 64 * 1024 * 1024, false)
            .await
            .is_err(),
        "RowChunk exceeding 1,000,000 cells must be rejected"
    );

    // 5. WatermarkValue::Blob and WatermarkValue::Null roundtrip cleanly
    let blob_wm = WatermarkValue::from_sql_value(&SqlValue::Blob(vec![0xde, 0xad, 0xbe, 0xef]));
    assert_eq!(blob_wm, WatermarkValue::Blob(vec![0xde, 0xad, 0xbe, 0xef]));
    let blob_json = serde_json::to_string(&blob_wm).unwrap();
    let blob_back: WatermarkValue = serde_json::from_str(&blob_json).unwrap();
    assert_eq!(blob_back.to_sql_value(), SqlValue::Blob(vec![0xde, 0xad, 0xbe, 0xef]));
    let null_wm = WatermarkValue::from_sql_value(&SqlValue::Null);
    assert_eq!(null_wm, WatermarkValue::Null);
    assert_eq!(null_wm.to_sql_value(), SqlValue::Null);

    // 6. Corrupt split.spec must fail fast in read_split (never silently full-table scan)
    let bad_split = rustcdc_connector_api::SplitPlan {
        split_id: 0,
        description: "corrupt".into(),
        spec: serde_json::json!("not_an_object"),
        estimated_rows: None,
    };
    let conn = RustSqlConnector::new(&ds_cons, &EffectiveAdvancedParams::default()).unwrap();
    let mut noop_cb: rustcdc_connector_api::BatchCallback<'_> =
        Box::new(|_rows| Box::pin(async { Ok(()) }));
    assert!(
        conn.read_split(
            &ResourceId::new("app", "t"),
            &[],
            &bad_split,
            100,
            &mut noop_cb
        )
        .await
        .is_err(),
        "read_split must fail fast on corrupted split.spec"
    );

    // 7. __custom_sql__ produces a dedicated custom_sql split without connecting
    let mut ds_csql = mk_ds("127.0.0.1", 6330, "app");
    ds_csql
        .extra_config
        .insert("__custom_sql__".into(), serde_json::json!("SELECT id FROM t"));
    let conn_csql = RustSqlConnector::new(&ds_csql, &EffectiveAdvancedParams::default()).unwrap();
    let csql_splits = conn_csql
        .plan_splits(&ResourceId::new("app", "t"), None, Some("id > 0"), 4)
        .await
        .unwrap();
    assert_eq!(csql_splits.len(), 1);
    let parsed_spec: RustSqlSplitSpec = serde_json::from_value(csql_splits[0].spec.clone()).unwrap();
    assert_eq!(parsed_spec.custom_sql.as_deref(), Some("SELECT id FROM t"));
    assert_eq!(parsed_spec.where_clause.as_deref(), Some("id > 0"));

    // 8. Watermark mode with lookback_secs > 0 fails fast with FATAL_POLICY_ERROR
    let mut ds_lb = mk_ds("127.0.0.1", 6330, "app");
    ds_lb
        .extra_config
        .insert("cdc_mode".into(), serde_json::json!("watermark"));
    ds_lb
        .extra_config
        .insert("watermark_column".into(), serde_json::json!("updated_at"));
    ds_lb
        .extra_config
        .insert("lookback_secs".into(), serde_json::json!(60));
    let conn_lb = RustSqlConnector::new(&ds_lb, &EffectiveAdvancedParams::default()).unwrap();
    let (_tx, rx) = tokio::sync::watch::channel(false);
    let mut stream_cb: rustcdc_connector_api::StreamCallback<'_> =
        Box::new(|_| Box::pin(async { Ok(()) }));
    let lb_err = conn_lb
        .run_stream(&[ResourceId::new("app", "t")], None, &mut stream_cb, rx)
        .await
        .unwrap_err();
    assert!(
        lb_err.to_string().contains("FATAL_POLICY_ERROR"),
        "expected FATAL_POLICY_ERROR for unsupported lookback_secs > 0, got: {}",
        lb_err
    );
}
