pub mod client;
pub mod hierarchyid;
pub mod types;

pub use client::*;
pub use hierarchyid::*;
pub use types::*;

use anyhow::Result;
use std::sync::Arc;
use rustcdc_connector_api::{
    BatchSink, BatchSource, CatalogClient, ConnectorCapabilities, ConnectorFactory, StreamingSource,
};
use rustcdc_protocol::{DataSourceSpec, EffectiveAdvancedParams, EngineType};

pub struct SqlServerConnectorFactory;

impl ConnectorFactory for SqlServerConnectorFactory {
    fn engine_type(&self) -> EngineType {
        EngineType::Sqlserver
    }

    fn capabilities(&self) -> ConnectorCapabilities {
        ConnectorCapabilities {
            batch_source: true,
            batch_sink: true,
            streaming_source: true,
            streaming_sink: true,
            supports_ddl: true,
            supports_upsert: true,
            supports_delete: true,
        }
    }

    fn create_catalog(
        &self,
        ds: &DataSourceSpec,
        adv: &EffectiveAdvancedParams,
    ) -> Result<Arc<dyn CatalogClient>> {
        Ok(Arc::new(SqlServerConnector::new(ds, adv)?))
    }

    fn create_batch_source(
        &self,
        ds: &DataSourceSpec,
        adv: &EffectiveAdvancedParams,
    ) -> Result<Arc<dyn BatchSource>> {
        Ok(Arc::new(SqlServerConnector::new(ds, adv)?))
    }

    fn create_streaming_source(
        &self,
        ds: &DataSourceSpec,
        adv: &EffectiveAdvancedParams,
    ) -> Result<Arc<dyn StreamingSource>> {
        Ok(Arc::new(SqlServerConnector::new(ds, adv)?))
    }

    fn create_batch_sink(
        &self,
        ds: &DataSourceSpec,
        adv: &EffectiveAdvancedParams,
    ) -> Result<Arc<dyn BatchSink>> {
        Ok(Arc::new(SqlServerConnector::new(ds, adv)?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustcdc_protocol::{CellValue, RowRecord, WriteMode};
    use rustcdc_schema::{ColumnSchema, TableSchema};

    #[test]
    fn builds_mssql_merge_all_pk_identity_spatial_and_composite_cursor() {
        let mut id_col = ColumnSchema::from_raw_type("id", "bigint");
        id_col.is_primary_key = true;
        id_col.is_identity = true;
        let geo_col = ColumnSchema::from_raw_type("loc", "geometry");
        let hid_col = ColumnSchema::from_raw_type("path", "hierarchyid");
        let name_col = ColumnSchema::from_raw_type("name", "nvarchar(100)");

        let ts = TableSchema {
            database: "dbo".into(),
            table: "places".into(),
            columns: vec![id_col, geo_col, hid_col, name_col],
            primary_keys: vec!["id".into()],
            unique_keys: vec![],
            comment: None,
            table_model: Some("SQLSERVER".into()),
        };

        let row = RowRecord {
            columns: vec!["id".into(), "loc".into(), "path".into(), "name".into()],
            values: vec![
                CellValue::Int(10),
                CellValue::String("POINT (121.47 31.23) | 4326".into()),
                CellValue::String("/1/2/".into()),
                CellValue::String("Shanghai".into()),
            ],
        };
        let (sql, params, needs_id) = build_mssql_upsert_sql(
            "dbo",
            "places",
            &row.columns,
            &ts.primary_keys,
            &[&row],
            WriteMode::Upsert,
            Some(&ts),
        );
        assert!(needs_id);
        assert!(sql.ends_with(';'));
        assert!(sql.contains("geometry::STGeomFromText"));
        assert!(sql.contains("hierarchyid::Parse"));
        assert!(sql.contains("WHEN MATCHED THEN UPDATE SET t.[loc] = s.[loc]"));
        assert!(!sql.contains("t.[id] = s.[id],"));
        assert_eq!(params.len(), 5); // id, wkt, srid, path, name

        // All-PK join table must omit WHEN MATCHED THEN UPDATE
        let edge_row = RowRecord {
            columns: vec!["u".into(), "r".into()],
            values: vec![CellValue::Int(1), CellValue::Int(2)],
        };
        let (edge_sql, _, _) = build_mssql_upsert_sql(
            "dbo",
            "user_roles",
            &edge_row.columns,
            &["u".into(), "r".into()],
            &[&edge_row],
            WriteMode::Upsert,
            None,
        );
        assert!(!edge_sql.contains("WHEN MATCHED"));
        assert!(edge_sql.contains("WHEN NOT MATCHED THEN INSERT"));

        // Composite PK keyset pagination
        let (pred, cparams) = build_mssql_composite_cursor_predicate(
            &["tenant_id".into(), "order_id".into()],
            &["7".into(), "99".into()],
            1,
        );
        assert_eq!(
            pred,
            "(([tenant_id] > @P1) OR ([tenant_id] = @P2 AND [order_id] > @P3))"
        );
        assert_eq!(cparams, vec!["7", "7", "99"]);
    }

    #[test]
    fn mssql1_and_mssql8_high_precision_numeric_and_exact_temporal_scale_never_panic_or_truncate() {
        use tiberius::numeric::Numeric;
        use tiberius::time::{Date, DateTime2, DateTimeOffset, Time};
        use tiberius::ColumnData;

        // MSSQL-1: DECIMAL(38, s) and scale > 28 (would panic under rust_decimal::Decimal)
        let n38 = Numeric::new_with_scale(99_999_999_999_999_999_999_999_999_999_999_999_999i128, 0);
        assert_eq!(
            column_data_to_cell(&ColumnData::Numeric(Some(n38)), false),
            CellValue::Decimal("99999999999999999999999999999999999999".into())
        );
        let n_scale30 = Numeric::new_with_scale(-12345i128, 30);
        assert_eq!(
            column_data_to_cell(&ColumnData::Numeric(Some(n_scale30)), false),
            CellValue::Decimal("-0.000000000000000000000000012345".into())
        );
        let n_scale38 = Numeric::new_with_scale(1i128, 38);
        assert_eq!(
            column_data_to_cell(&ColumnData::Numeric(Some(n_scale38)), false),
            CellValue::Decimal("0.00000000000000000000000000000000000001".into())
        );
        let n_mid = Numeric::new_with_scale(12345678901234567890123456789012345i128, 6);
        assert_eq!(
            column_data_to_cell(&ColumnData::Numeric(Some(n_mid)), false),
            CellValue::Decimal("12345678901234567890123456789.012345".into())
        );
        assert_eq!(format_mssql_numeric(0, 0), "0");
        assert_eq!(format_mssql_numeric(0, 4), "0.0000");

        // MSSQL-8: Time, DateTime2, DateTimeOffset preserve exact scale (0..=7), never truncating digit 7 or emitting 9 digits
        // 01:02:03.1234567 -> secs = 3723, scale=7 => increments = 3723 * 10_000_000 + 1_234_567 = 37_231_234_567
        let t7 = Time::new(37_231_234_567, 7);
        assert_eq!(
            column_data_to_cell(&ColumnData::Time(Some(t7)), false),
            CellValue::String("01:02:03.1234567".into())
        );
        let t3 = Time::new(3723 * 1000 + 50, 3);
        assert_eq!(
            column_data_to_cell(&ColumnData::Time(Some(t3)), false),
            CellValue::String("01:02:03.050".into())
        );
        let t0 = Time::new(3723, 0);
        assert_eq!(
            column_data_to_cell(&ColumnData::Time(Some(t0)), false),
            CellValue::String("01:02:03".into())
        );

        // Date: 2025-01-01 = days since 0001-01-01
        let days_2025 = (chrono::NaiveDate::from_ymd_opt(2025, 1, 1).unwrap()
            - chrono::NaiveDate::from_ymd_opt(1, 1, 1).unwrap())
        .num_days() as u32;
        let dt2_7 = DateTime2::new(Date::new(days_2025), t7);
        assert_eq!(
            column_data_to_cell(&ColumnData::DateTime2(Some(dt2_7)), false),
            CellValue::String("2025-01-01 01:02:03.1234567".into())
        );
        let dt2_0 = DateTime2::new(Date::new(days_2025), t0);
        assert_eq!(
            column_data_to_cell(&ColumnData::DateTime2(Some(dt2_0)), false),
            CellValue::String("2025-01-01 01:02:03".into())
        );

        // DateTimeOffset(7) at UTC 01:02:03.1234567 with +08:00 (+480 mins) -> 09:02:03.1234567+08:00 (strictly 7 digits, NOT 9!)
        let dto7 = DateTimeOffset::new(dt2_7, 480);
        assert_eq!(
            column_data_to_cell(&ColumnData::DateTimeOffset(Some(dto7)), false),
            CellValue::String("2025-01-01T09:02:03.1234567+08:00".into())
        );
        let dto0 = DateTimeOffset::new(dt2_0, 0);
        assert_eq!(
            column_data_to_cell(&ColumnData::DateTimeOffset(Some(dto0)), false),
            CellValue::String("2025-01-01T01:02:03+00:00".into())
        );
    }

    #[tokio::test]
    async fn mssql2_and_mssql3_cdc_cycle_stop_and_null_initial_lsn_startup() {
        use rustcdc_connector_api::{StreamCallback, StreamMessage};

        // MSSQL-3: None last_lsn + Some max_lsn starts from 0x00000000000000000000 with clamp enabled
        let win = resolve_mssql_cdc_poll_window(None, Some("0x00000024000000F00001"));
        assert_eq!(
            win,
            Some((
                MSSQL_ZERO_LSN.to_string(),
                "0x00000024000000F00001".to_string(),
                true
            ))
        );
        assert_eq!(resolve_mssql_cdc_poll_window(None, None), None);
        assert_eq!(
            resolve_mssql_cdc_poll_window(
                Some("0x00000024000000F00001"),
                Some("0x00000024000000F00001")
            ),
            None
        );
        // Established checkpoint LSN sets allow_clamp_below_min = false
        assert_eq!(
            resolve_mssql_cdc_poll_window(
                Some("0x00000024000000F00001"),
                Some("0x00000024000000F00009")
            ),
            Some((
                "0x00000024000000F00001".to_string(),
                "0x00000024000000F00009".to_string(),
                false
            ))
        );

        // MSSQL-2: incomplete cycle (mid-cycle stop) MUST NOT emit Offset or advance last_lsn
        let mut last_lsn: Option<String> = None;
        let emitted = std::sync::Arc::new(std::sync::Mutex::new(Vec::<StreamMessage>::new()));
        let emitted_cb = emitted.clone();
        let mut cb: StreamCallback<'_> = Box::new(move |msg| {
            let emitted_cb = emitted_cb.clone();
            Box::pin(async move {
                emitted_cb.lock().unwrap().push(msg);
                Ok(())
            })
        });
        finalize_mssql_cdc_cycle(
            false,
            "0x00000024000000F00001".to_string(),
            &mut last_lsn,
            &mut cb,
        )
        .await
        .unwrap();
        assert!(last_lsn.is_none());
        assert!(emitted.lock().unwrap().is_empty());

        // Completed cycle emits Offset and updates last_lsn
        finalize_mssql_cdc_cycle(
            true,
            "0x00000024000000F00001".to_string(),
            &mut last_lsn,
            &mut cb,
        )
        .await
        .unwrap();
        assert_eq!(last_lsn.as_deref(), Some("0x00000024000000F00001"));
        assert!(matches!(
            emitted.lock().unwrap().first(),
            Some(StreamMessage::Offset(v)) if v["lsn"] == "0x00000024000000F00001"
        ));
    }

    #[test]
    fn mssql4_mssql5_mssql6_duplicate_pk_split_dirty_errors_and_hidden_pk_keyset() {
        use rustcdc_protocol::DmlOp;

        let ts = TableSchema {
            database: "dbo".into(),
            table: "orders".into(),
            columns: vec![
                ColumnSchema::from_raw_type("tenant_id", "int"),
                ColumnSchema::from_raw_type("id", "int"),
                ColumnSchema::from_raw_type("name", "nvarchar(50)"),
            ],
            primary_keys: vec!["tenant_id".into(), "id".into()],
            unique_keys: vec![],
            comment: None,
            table_model: Some("SQLSERVER".into()),
        };

        // MSSQL-4: duplicate PK splits chunk before repeat PK in Upsert mode (preventing Msg 8672)
        let mk = |t: i64, id: i64, n: &str| {
            (
                DmlOp::Insert,
                RowRecord {
                    columns: vec!["tenant_id".into(), "id".into(), "name".into()],
                    values: vec![
                        CellValue::Int(t),
                        CellValue::Int(id),
                        CellValue::String(n.into()),
                    ],
                },
            )
        };
        let evs = vec![mk(1, 10, "a"), mk(1, 11, "b"), mk(1, 10, "a2")];
        let end1 = find_mssql_upsert_slice_end(
            &evs,
            0,
            &ts.primary_keys,
            WriteMode::Upsert,
            100,
            Some(&ts),
        );
        assert_eq!(end1, 2);
        let end2 = find_mssql_upsert_slice_end(
            &evs,
            end1,
            &ts.primary_keys,
            WriteMode::Upsert,
            100,
            Some(&ts),
        );
        assert_eq!(end2, 3);
        // Append mode does not need duplicate-PK splitting
        assert_eq!(
            find_mssql_upsert_slice_end(&evs, 0, &ts.primary_keys, WriteMode::Append, 100, Some(&ts)),
            3
        );

        // MSSQL-5: deterministic dirty error classifier
        for dirty_code in [
            241u32, 242, 245, 248, 257, 260, 295, 515, 547, 2601, 2627, 2628, 6522, 8114, 8115,
            8152,
        ] {
            assert!(
                is_mssql_dirty_error_code(dirty_code),
                "expected code {dirty_code} to be deterministic dirty error"
            );
        }
        for fatal_code in [1205u32, 1222, 9002, 229, 8672, 18456] {
            assert!(
                !is_mssql_dirty_error_code(fatal_code),
                "expected code {fatal_code} NOT to be dirty error"
            );
        }
        assert!(!is_mssql_deterministic_dirty_error(
            &tiberius::error::Error::Tls("handshake failed".into())
        ));
        assert!(!is_mssql_deterministic_dirty_error(
            &tiberius::error::Error::Protocol("bad packet".into())
        ));

        // MSSQL-6: keyset pagination appends missing PK columns as __rcdc_pk_{i}__ and strips them
        let (sel, extras) = build_mssql_keyset_select_list(
            &["name".into(), "id".into()],
            &ts.primary_keys,
            Some(&ts),
        );
        assert_eq!(sel, "[name], [id], [tenant_id] AS [__rcdc_pk_0__]");
        assert_eq!(extras, vec![(0, "__rcdc_pk_0__".to_string())]);

        let mut recs = vec![RowRecord {
            columns: vec!["name".into(), "id".into(), "__rcdc_pk_0__".into()],
            values: vec![
                CellValue::String("x".into()),
                CellValue::Int(42),
                CellValue::Int(7),
            ],
        }];
        let cur = extract_cursor_and_strip_extra_pks(&mut recs, &ts.primary_keys, &extras).unwrap();
        assert_eq!(cur, vec![CellValue::Int(7), CellValue::Int(42)]);
        assert_eq!(recs[0].columns, vec!["name", "id"]);
        assert_eq!(recs[0].values.len(), 2);
    }

    #[test]
    fn mssql7_string_guid_bin2_collation_truncation_guard_and_temporal_split_bounds() {
        // String MIN/MAX uses BIN2 + NVARCHAR(MAX) + MAX(LEN(...))
        let str_mm = build_mssql_min_max_sql("[dbo].[t]", "code", "nvarchar", None).unwrap();
        assert!(str_mm.contains("COLLATE Latin1_General_BIN2"));
        assert!(str_mm.contains("NVARCHAR(MAX)"));
        assert!(str_mm.contains("MAX(LEN([code]))"));

        // GUID MIN/MAX uses BIN2
        let guid_mm =
            build_mssql_min_max_sql("[dbo].[t]", "uid", "uniqueidentifier", Some("x = 1")).unwrap();
        assert!(guid_mm.contains("COLLATE Latin1_General_BIN2"));

        // String splits apply BIN2 + N'...' literals, and fall back to empty when MAX(LEN) > 256
        let splits = build_mssql_range_splits(
            "code",
            "nvarchar",
            false,
            None,
            &["code".into()],
            "AAA",
            "ZZZ",
            Some(32),
            4,
        )
        .unwrap();
        assert!(splits.len() >= 2);
        let w0 = splits[0].spec["custom_where"].as_str().unwrap();
        assert!(w0.contains("[code] COLLATE Latin1_General_BIN2 >= N'"));

        let too_long = build_mssql_range_splits(
            "code",
            "nvarchar",
            false,
            None,
            &["code".into()],
            "AAA",
            "ZZZ",
            Some(300),
            4,
        )
        .unwrap();
        assert!(too_long.is_empty());

        // DATETIMEOFFSET uses style 127 preserving offsets
        let dto_mm =
            build_mssql_min_max_sql("[dbo].[t]", "ts", "datetimeoffset", None).unwrap();
        assert!(dto_mm.contains("CONVERT(NVARCHAR(64), MIN([ts]), 127)"));
        let dto_splits = build_mssql_range_splits(
            "ts",
            "datetimeoffset",
            false,
            None,
            &["ts".into()],
            "2026-01-01T08:00:00+08:00",
            "2026-01-01T12:00:00+08:00",
            None,
            4,
        )
        .unwrap();
        assert_eq!(dto_splits.len(), 4);
        assert!(dto_splits[1].spec["custom_where"]
            .as_str()
            .unwrap()
            .contains("+08:00"));

        // DATETIME (3 digits max) & SMALLDATETIME (0 digits) use ISO 'T' boundaries
        assert_eq!(
            format_mssql_temporal_split_bound("2026-01-01 01:02:03.123456", "datetime"),
            "2026-01-01T01:02:03.123"
        );
        assert_eq!(
            format_mssql_temporal_split_bound("2026-01-01 01:02:00.500000", "smalldatetime"),
            "2026-01-01T01:02:00"
        );
        let dt_splits = build_mssql_range_splits(
            "created_at",
            "datetime",
            false,
            None,
            &["created_at".into()],
            "2026-01-01T00:00:00.000",
            "2026-01-01T04:00:00.123",
            None,
            4,
        )
        .unwrap();
        assert_eq!(dt_splits.len(), 4);
        for sp in &dt_splits {
            let wc = sp.spec["custom_where"].as_str().unwrap();
            assert!(wc.contains("N'2026-01-01T"), "expected ISO T literal in {wc}");
        }
    }

    #[test]
    fn mssql9_mssql10_mssql11_mssql12_schema_filtering_typed_params_cdc_tls_and_udt() {
        use rustcdc_protocol::{DataSourceSpec, DmlOp, EngineType, ResourceId};
        use tiberius::EncryptionLevel;

        // MSSQL-9: re-introspect check, generated & rowversion filtering, MONEY/SMALLMONEY, 0x/\x binary hex, DELETE & cursor
        let mut gen_col = ColumnSchema::from_raw_type("total", "decimal(18,2)");
        gen_col.is_generated = true;
        let rv_col = ColumnSchema::from_raw_type("rv", "rowversion");
        let ts_col = ColumnSchema::from_raw_type("ts_ver", "timestamp");
        let money_col = ColumnSchema::from_raw_type("price", "money");
        let smallmoney_col = ColumnSchema::from_raw_type("fee", "smallmoney");
        let bin_col = ColumnSchema::from_raw_type("bin_key", "varbinary(16)");
        let bin_pg_col = ColumnSchema::from_raw_type("pg_bin", "varbinary(16)");

        let mut schema = TableSchema {
            database: "dbo".into(),
            table: "ledger".into(),
            columns: vec![
                bin_col,
                bin_pg_col,
                money_col,
                smallmoney_col,
                gen_col,
                rv_col,
                ts_col,
            ],
            primary_keys: vec!["bin_key".into(), "price".into()],
            unique_keys: vec![],
            comment: None,
            table_model: Some("MYSQL".into()),
        };
        assert!(should_reintrospect_mssql_target_schema(Some(&schema)));
        assert!(should_reintrospect_mssql_target_schema(None));
        schema.table_model = Some("SQLSERVER".into());
        assert!(!should_reintrospect_mssql_target_schema(Some(&schema)));

        let row = RowRecord {
            columns: vec![
                "bin_key".into(),
                "pg_bin".into(),
                "price".into(),
                "fee".into(),
                "total".into(),
                "rv".into(),
                "ts_ver".into(),
            ],
            values: vec![
                CellValue::String("0xdeadbeef".into()),
                CellValue::String("\\x010203".into()),
                CellValue::Decimal("12.34".into()),
                CellValue::Decimal("0.50".into()),
                CellValue::Decimal("12.84".into()),
                CellValue::Bytes(vec![0, 1]),
                CellValue::Bytes(vec![0, 2]),
            ],
        };
        let (upsert_sql, upsert_params, _) = build_mssql_upsert_sql(
            "dbo",
            "ledger",
            &row.columns,
            &schema.primary_keys,
            &[&row],
            WriteMode::Upsert,
            Some(&schema),
        );
        assert!(!upsert_sql.contains("[total]"));
        assert!(!upsert_sql.contains("[rv]"));
        assert!(!upsert_sql.contains("[ts_ver]"));
        assert!(upsert_sql.contains("CONVERT(VARBINARY(MAX), @P1, 1)"));
        assert!(upsert_sql.contains("CONVERT(VARBINARY(MAX), @P2, 2)"));
        assert!(upsert_sql.contains("CONVERT(MONEY, @P3)"));
        assert!(upsert_sql.contains("CONVERT(SMALLMONEY, @P4)"));
        assert_eq!(upsert_params[0].as_deref(), Some("0xdeadbeef"));
        assert_eq!(upsert_params[1].as_deref(), Some("010203"));

        let (del_sql, del_params) =
            build_mssql_delete_sql("dbo", "ledger", &schema.primary_keys, &row, Some(&schema));
        assert!(del_sql.contains("[bin_key] = CONVERT(VARBINARY(MAX), @P1, 1)"));
        assert!(del_sql.contains("[price] = CONVERT(MONEY, @P2)"));
        assert_eq!(del_params.len(), 2);

        let (cur_pred, cur_params) = build_mssql_composite_cursor_predicate_with_schema(
            &schema.primary_keys,
            &[CellValue::Bytes(vec![0xaa, 0xbb]), CellValue::Decimal("9.99".into())],
            1,
            Some(&schema),
        );
        assert!(cur_pred.contains("CONVERT(VARBINARY(MAX), @P1, 1)"));
        assert!(cur_pred.contains("CONVERT(MONEY, @P3)"));
        assert_eq!(cur_params[0].as_deref(), Some("0xaabb"));

        // MSSQL-10: capture lookup ORDER BY create_date DESC, CDC projection, __$operation ASC, retention THROW, PK-change split
        assert!(MSSQL_CDC_CAPTURE_LOOKUP_SQL.contains("ORDER BY ct.create_date DESC"));
        let geo_schema = TableSchema {
            database: "dbo".into(),
            table: "places".into(),
            columns: vec![
                ColumnSchema::from_raw_type("id", "int"),
                ColumnSchema::from_raw_type("loc", "geometry"),
            ],
            primary_keys: vec!["id".into()],
            unique_keys: vec![],
            comment: None,
            table_model: Some("SQLSERVER".into()),
        };
        let cdc_resumed = build_mssql_cdc_poll_sql("dbo_places", &geo_schema, false);
        assert!(cdc_resumed.contains("SELECT [__$operation], [id], CASE WHEN [loc]"));
        assert!(!cdc_resumed.contains("SELECT *"));
        assert!(cdc_resumed.contains("ORDER BY __$start_lsn, __$seqval, __$operation ASC"));
        assert!(cdc_resumed.contains("THROW 51000, N'FATAL_POLICY_ERROR:"));

        let cdc_fresh = build_mssql_cdc_poll_sql("dbo_places", &geo_schema, true);
        assert!(cdc_fresh.contains("IF @min IS NOT NULL AND @from < @min SET @from = @min;"));
        assert!(!cdc_fresh.contains("THROW 51000"));

        // PK-changing op=3/op=4 splits into Delete(old) + Insert(new)
        let res = ResourceId::three_part("db", "dbo", "places");
        let mut pending = None;
        let old_row = RowRecord {
            columns: vec!["id".into(), "loc".into()],
            values: vec![CellValue::Int(1), CellValue::String("POINT (0 0) | 0".into())],
        };
        let new_row_pk_changed = RowRecord {
            columns: vec!["id".into(), "loc".into()],
            values: vec![CellValue::Int(2), CellValue::String("POINT (1 1) | 0".into())],
        };
        assert!(translate_mssql_cdc_row(&res, 3, old_row, &geo_schema.primary_keys, &mut pending, 100).is_empty());
        let split_evs =
            translate_mssql_cdc_row(&res, 4, new_row_pk_changed, &geo_schema.primary_keys, &mut pending, 100);
        assert_eq!(split_evs.len(), 2);
        assert_eq!(split_evs[0].op, DmlOp::Delete);
        assert_eq!(split_evs[0].row.get("id"), Some(&CellValue::Int(1)));
        assert_eq!(split_evs[1].op, DmlOp::Insert);
        assert_eq!(split_evs[1].row.get("id"), Some(&CellValue::Int(2)));

        // Non-PK update stays single Update with before_row
        let old_same = RowRecord {
            columns: vec!["id".into(), "loc".into()],
            values: vec![CellValue::Int(2), CellValue::String("POINT (1 1) | 0".into())],
        };
        let new_same = RowRecord {
            columns: vec!["id".into(), "loc".into()],
            values: vec![CellValue::Int(2), CellValue::String("POINT (2 2) | 0".into())],
        };
        assert!(translate_mssql_cdc_row(&res, 3, old_same, &geo_schema.primary_keys, &mut pending, 101).is_empty());
        let upd_evs = translate_mssql_cdc_row(&res, 4, new_same, &geo_schema.primary_keys, &mut pending, 101);
        assert_eq!(upd_evs.len(), 1);
        assert_eq!(upd_evs[0].op, DmlOp::Update);
        assert!(upd_evs[0].before_row.is_some());

        // MSSQL-11: encryption level mapping
        let mut ds = DataSourceSpec {
            id: 1,
            name: "ms".into(),
            engine_type: EngineType::Sqlserver,
            host: "127.0.0.1".into(),
            port: 1433,
            http_port: None,
            username: "sa".into(),
            password: "pwd".into(),
            database: "master".into(),
            protocol: None,
            verify_ssl: false,
            extra_config: Default::default(),
        };
        assert_eq!(resolve_mssql_encryption_level(&ds), EncryptionLevel::On);
        for val in [
            serde_json::json!("off"),
            serde_json::json!("false"),
            serde_json::json!("disable"),
            serde_json::json!(false),
        ] {
            ds.extra_config.insert("encrypt".into(), val);
            assert_eq!(resolve_mssql_encryption_level(&ds), EncryptionLevel::Off);
        }
        for val in [
            serde_json::json!("not_supported"),
            serde_json::json!("danger_plaintext"),
        ] {
            ds.extra_config.insert("encrypt".into(), val);
            assert_eq!(
                resolve_mssql_encryption_level(&ds),
                EncryptionLevel::NotSupported
            );
        }
        ds.extra_config
            .insert("encrypt".into(), serde_json::json!("strict"));
        assert_eq!(resolve_mssql_encryption_level(&ds), EncryptionLevel::Strict);
        for val in [
            serde_json::json!("required"),
            serde_json::json!("true"),
            serde_json::json!(true),
        ] {
            ds.extra_config.insert("encrypt".into(), val);
            assert_eq!(
                resolve_mssql_encryption_level(&ds),
                EncryptionLevel::Required
            );
        }

        // MSSQL-12: alias UDT resolution join & CASE expression
        assert!(MSSQL_COLS_INTROSPECT_SQL.contains(
            "LEFT JOIN sys.types sty ON ty.system_type_id = sty.user_type_id AND ty.system_type_id = sty.system_type_id"
        ));
        assert!(MSSQL_COLS_INTROSPECT_SQL.contains(
            "CASE WHEN ty.is_user_defined = 1 AND ty.is_assembly_type = 0 THEN sty.name ELSE ty.name END AS type_name"
        ));
    }

    #[test]
    fn crit6_sqlserver_keyless_split_and_typed_nulls_in_merge() {
        // 1. MERGE USING (VALUES (...)) must cast NULLs for binary/spatial/hierarchyid/money to avoid Msg 206
        let schema = TableSchema {
            database: "dbo".into(),
            table: "typed_nulls".into(),
            columns: vec![
                ColumnSchema::from_raw_type("id", "bigint"),
                ColumnSchema::from_raw_type("bin_col", "varbinary(64)"),
                ColumnSchema::from_raw_type("geo_col", "geometry"),
                ColumnSchema::from_raw_type("geog_col", "geography"),
                ColumnSchema::from_raw_type("hid_col", "hierarchyid"),
                ColumnSchema::from_raw_type("amt_col", "money"),
            ],
            primary_keys: vec!["id".into()],
            unique_keys: vec![],
            comment: None,
            table_model: Some("SQLSERVER".into()),
        };
        let row = RowRecord {
            columns: vec![
                "id".into(),
                "bin_col".into(),
                "geo_col".into(),
                "geog_col".into(),
                "hid_col".into(),
                "amt_col".into(),
            ],
            values: vec![
                CellValue::Int(1),
                CellValue::Null,
                CellValue::Null,
                CellValue::Null,
                CellValue::Null,
                CellValue::Null,
            ],
        };
        let (sql, _params, _) = build_mssql_upsert_sql(
            "dbo",
            "typed_nulls",
            &row.columns,
            &schema.primary_keys,
            &[&row],
            WriteMode::Upsert,
            Some(&schema),
        );
        assert!(sql.contains("CAST(NULL AS VARBINARY(MAX))"), "sql={}", sql);
        assert!(sql.contains("CAST(NULL AS geometry)"), "sql={}", sql);
        assert!(sql.contains("CAST(NULL AS geography)"), "sql={}", sql);
        assert!(sql.contains("CAST(NULL AS hierarchyid)"), "sql={}", sql);
        assert!(sql.contains("CAST(NULL AS MONEY)"), "sql={}", sql);

        // 2. build_mssql_delete_sql with NULL binary PK must still emit `IS NULL` (not `= CAST(NULL AS ...)`)
        let del_row = RowRecord {
            columns: vec!["bin_col".into()],
            values: vec![CellValue::Null],
        };
        let (del_sql, del_params) =
            build_mssql_delete_sql("dbo", "typed_nulls", &["bin_col".into()], &del_row, Some(&schema));
        assert!(del_sql.contains("[bin_col] IS NULL"), "del_sql={}", del_sql);
        assert!(del_params.is_empty());

        // 3. Keyless table & custom_sql MUST NEVER populate keyset primary_keys from split_key
        let keyless_schema = TableSchema {
            database: "dbo".into(),
            table: "events".into(),
            columns: vec![ColumnSchema::from_raw_type("tenant_id", "bigint")],
            primary_keys: vec![],
            unique_keys: vec![],
            comment: None,
            table_model: Some("SQLSERVER".into()),
        };
        assert!(resolve_mssql_keyset_pks(None, Some(&keyless_schema)).is_empty());
        assert!(resolve_mssql_keyset_pks(Some("SELECT * FROM dbo.events"), Some(&schema)).is_empty());
        assert_eq!(resolve_mssql_keyset_pks(None, Some(&schema)), vec!["id"]);

        let splits = build_mssql_range_splits(
            "tenant_id",
            "bigint",
            true,
            None,
            &resolve_mssql_keyset_pks(None, Some(&keyless_schema)),
            "1",
            "100",
            None,
            4,
        )
        .unwrap();
        assert!(splits.len() >= 2);
        for sp in &splits {
            let pks = sp.spec["primary_keys"].as_array().unwrap();
            assert!(pks.is_empty(), "keyless split must use streaming scan, not keyset: {:?}", sp);
        }

        // 4. Unsupported cdc_mode="watermark" fails fast before snapshot
        let mut ds = rustcdc_protocol::DataSourceSpec {
            id: 1,
            name: "ms".into(),
            engine_type: rustcdc_protocol::EngineType::Sqlserver,
            host: "127.0.0.1".into(),
            port: 1433,
            http_port: None,
            username: "sa".into(),
            password: "pwd".into(),
            database: "master".into(),
            protocol: None,
            verify_ssl: false,
            extra_config: Default::default(),
        };
        assert!(validate_mssql_cdc_mode(&ds).is_ok());
        ds.extra_config
            .insert("cdc_mode".into(), serde_json::json!("watermark"));
        assert!(validate_mssql_cdc_mode(&ds)
            .unwrap_err()
            .to_string()
            .contains("FATAL_POLICY_ERROR"));

        // 5. VARCHAR/CHAR parameter cast avoids NVARCHAR implicit conversion full-table scan
        let mut pidx = 1usize;
        let mut params = Vec::new();
        let expr = mssql_typed_param_expr(
            &CellValue::String("ORD-001".into()),
            "varchar",
            &mut pidx,
            &mut params,
        );
        assert_eq!(expr, "CONVERT(VARCHAR(MAX), @P1)");
        assert_eq!(params, vec![Some("ORD-001".to_string())]);
    }
}
