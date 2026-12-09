//! Pure-Rust zero-dependency synthetic data generator (`streamreader`) and blackhole / sample-print
//! sink (`streamwriter`), inspired by Alibaba DataX's `streamreader` and `streamwriter` plugins.
//!
//! Ideal for:
//! - Stress-testing target database write throughput without touching production source DBs
//! - Debugging complex field mappings, transforms, and `RowFilterExpr` predicates safely

use anyhow::{anyhow, Result};
use async_trait::async_trait;
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use tracing::info;
use rustcdc_connector_api::{
    BatchCallback, BatchSink, BatchSource, CatalogClient, ConnectorCapabilities, ConnectorFactory,
    SinkWriteOutcome, SplitPlan,
};
use rustcdc_protocol::{
    CellValue, DataSourceSpec, DmlOp, EffectiveAdvancedParams, EngineType, ResourceId, RowRecord,
    WriteMode,
};
use rustcdc_schema::{ColumnSchema, TableSchema};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StreamColumnSpec {
    pub name: String,
    /// `"seq"` | `"int"` | `"float"` | `"decimal"` | `"string"` | `"bool"` | `"timestamp"` | `"date"` | `"uuid"` | `"bytes"` | `"const"` | `"enum"`
    #[serde(rename = "type", default = "default_col_type")]
    pub col_type: String,
    #[serde(default)]
    pub min: Option<f64>,
    #[serde(default)]
    pub max: Option<f64>,
    #[serde(default)]
    pub length: Option<usize>,
    #[serde(default)]
    pub scale: Option<usize>,
    #[serde(default)]
    pub value: Option<serde_json::Value>,
    #[serde(default)]
    pub values: Option<Vec<String>>,
}

fn default_col_type() -> String {
    "string".to_string()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct StreamSplitSpec {
    start_row: u64,
    end_row: u64,
    seed: u64,
}

fn default_stream_columns() -> Vec<StreamColumnSpec> {
    vec![
        StreamColumnSpec {
            name: "id".into(),
            col_type: "seq".into(),
            min: Some(1.0),
            max: None,
            length: None,
            scale: None,
            value: None,
            values: None,
        },
        StreamColumnSpec {
            name: "name".into(),
            col_type: "string".into(),
            min: None,
            max: None,
            length: Some(12),
            scale: None,
            value: None,
            values: None,
        },
        StreamColumnSpec {
            name: "amount".into(),
            col_type: "decimal".into(),
            min: Some(1.0),
            max: Some(10_000.0),
            length: None,
            scale: Some(2),
            value: None,
            values: None,
        },
        StreamColumnSpec {
            name: "active".into(),
            col_type: "bool".into(),
            min: None,
            max: None,
            length: None,
            scale: None,
            value: None,
            values: None,
        },
        StreamColumnSpec {
            name: "category".into(),
            col_type: "enum".into(),
            min: None,
            max: None,
            length: None,
            scale: None,
            value: None,
            values: Some(vec![
                "electronics".into(),
                "books".into(),
                "clothing".into(),
                "food".into(),
            ]),
        },
        StreamColumnSpec {
            name: "created_at".into(),
            col_type: "timestamp".into(),
            min: None,
            max: None,
            length: None,
            scale: None,
            value: None,
            values: None,
        },
    ]
}

fn parse_stream_columns(ds: &DataSourceSpec) -> Result<Vec<StreamColumnSpec>> {
    let Some(raw) = ds.extra_config.get("columns") else {
        return Ok(default_stream_columns());
    };
    let specs: Vec<StreamColumnSpec> = if let Some(s) = raw.as_str() {
        let trimmed = s.trim();
        if trimmed.is_empty() {
            return Ok(default_stream_columns());
        }
        serde_json::from_str(trimmed)
            .map_err(|e| anyhow!("invalid stream `columns` JSON specification: {}", e))?
    } else {
        serde_json::from_value(raw.clone())
            .map_err(|e| anyhow!("invalid stream `columns` specification: {}", e))?
    };
    if specs.is_empty() {
        return Ok(default_stream_columns());
    }
    Ok(specs)
}

fn logical_sql_type(col_type: &str) -> &'static str {
    match col_type.trim().to_ascii_lowercase().as_str() {
        "seq" | "int" | "bigint" | "long" => "bigint",
        "float" | "double" => "double",
        "decimal" | "numeric" => "decimal(18,4)",
        "bool" | "boolean" => "boolean",
        "timestamp" | "datetime" => "datetime",
        "date" => "date",
        "bytes" | "binary" => "binary",
        _ => "varchar(255)",
    }
}

fn generate_cell(spec: &StreamColumnSpec, row_idx: u64, rng: &mut StdRng) -> CellValue {
    match spec.col_type.trim().to_ascii_lowercase().as_str() {
        "seq" => {
            let start = spec.min.map(|m| m as i64).unwrap_or(1);
            CellValue::Int(start.saturating_add(row_idx as i64))
        }
        "int" | "bigint" | "long" => {
            let lo = spec.min.map(|v| v as i64).unwrap_or(0);
            let hi = spec.max.map(|v| v as i64).unwrap_or(1_000_000).max(lo);
            CellValue::Int(rng.gen_range(lo..=hi))
        }
        "float" | "double" => {
            let lo = spec.min.unwrap_or(0.0);
            let hi = spec.max.unwrap_or(10_000.0).max(lo);
            let raw = if hi > lo { rng.gen_range(lo..=hi) } else { lo };
            let scale = spec.scale.unwrap_or(4).min(8) as i32;
            let factor = 10_f64.powi(scale);
            CellValue::Float((raw * factor).round() / factor)
        }
        "decimal" | "numeric" => {
            let lo = spec.min.unwrap_or(0.0);
            let hi = spec.max.unwrap_or(10_000.0).max(lo);
            let raw = if hi > lo { rng.gen_range(lo..=hi) } else { lo };
            let scale = spec.scale.unwrap_or(2).min(8);
            CellValue::Decimal(format!("{:.prec$}", raw, prec = scale))
        }
        "bool" | "boolean" => CellValue::Bool(rng.gen_bool(0.5)),
        "uuid" => {
            let bytes: [u8; 16] = rng.gen();
            let u = uuid::Builder::from_random_bytes(bytes).into_uuid();
            CellValue::String(u.to_string())
        }
        "date" => {
            let base = DateTime::from_timestamp(1_704_067_200, 0).unwrap_or_else(Utc::now); // 2024-01-01
            let days = rng.gen_range(0..=730i64);
            let dt = base + ChronoDuration::days(days);
            CellValue::String(dt.format("%Y-%m-%d").to_string())
        }
        "timestamp" | "datetime" => {
            let base = DateTime::from_timestamp(1_704_067_200, 0).unwrap_or_else(Utc::now);
            let secs = rng.gen_range(0..=(365 * 2 * 86_400i64));
            let dt = base + ChronoDuration::seconds(secs);
            CellValue::String(dt.format("%Y-%m-%d %H:%M:%S").to_string())
        }
        "bytes" | "binary" => {
            let len = spec.length.unwrap_or(16).clamp(1, 4096);
            let mut buf = vec![0u8; len];
            rng.fill(&mut buf[..]);
            CellValue::Bytes(buf)
        }
        "enum" => {
            if let Some(vals) = spec.values.as_ref().filter(|v| !v.is_empty()) {
                let idx = rng.gen_range(0..vals.len());
                CellValue::String(vals[idx].clone())
            } else {
                CellValue::String("A".to_string())
            }
        }
        "const" | "constant" => match &spec.value {
            Some(v) => CellValue::from_json_value(v.clone()),
            None => CellValue::Null,
        },
        _ => {
            const ALPHABET: &[u8] = b"abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";
            let len = spec.length.unwrap_or(12).clamp(1, 4096);
            let mut s = String::with_capacity(len);
            for _ in 0..len {
                let idx = rng.gen_range(0..ALPHABET.len());
                s.push(ALPHABET[idx] as char);
            }
            CellValue::String(s)
        }
    }
}

#[derive(Clone)]
pub struct StreamConnector {
    row_count: u64,
    seed: u64,
    columns: Vec<StreamColumnSpec>,
    print_sample_rows: u64,
    printed_rows: Arc<AtomicU64>,
    received_rows: Arc<AtomicU64>,
    sampled_records: Arc<Mutex<Vec<RowRecord>>>,
}

impl StreamConnector {
    pub fn new(ds: &DataSourceSpec, _adv: &EffectiveAdvancedParams) -> Result<Self> {
        let row_count = ds
            .extra_config
            .get("row_count")
            .and_then(|v| v.as_u64().or_else(|| v.as_str().and_then(|s| s.parse().ok())))
            .unwrap_or(1_000);
        let seed = ds
            .extra_config
            .get("seed")
            .and_then(|v| v.as_u64().or_else(|| v.as_str().and_then(|s| s.parse().ok())))
            .unwrap_or(42);
        let print_sample_rows = ds
            .extra_config
            .get("print_sample_rows")
            .and_then(|v| v.as_u64().or_else(|| v.as_str().and_then(|s| s.parse().ok())))
            .unwrap_or(10);
        let columns = parse_stream_columns(ds)?;

        Ok(Self {
            row_count,
            seed,
            columns,
            print_sample_rows,
            printed_rows: Arc::new(AtomicU64::new(0)),
            received_rows: Arc::new(AtomicU64::new(0)),
            sampled_records: Arc::new(Mutex::new(Vec::new())),
        })
    }

    pub fn received_row_count(&self) -> u64 {
        self.received_rows.load(Ordering::Relaxed)
    }

    pub fn sampled_records(&self) -> Vec<RowRecord> {
        self.sampled_records
            .lock()
            .map(|g| g.clone())
            .unwrap_or_default()
    }
}

#[async_trait]
impl CatalogClient for StreamConnector {
    async fn ping(&self) -> Result<()> {
        Ok(())
    }

    async fn list_namespaces(&self) -> Result<Vec<String>> {
        Ok(vec!["stream".to_string()])
    }

    async fn list_resources(&self, _namespace: &str) -> Result<Vec<String>> {
        Ok(vec!["synthetic".to_string(), "blackhole".to_string()])
    }

    async fn introspect_schema(&self, resource: &ResourceId) -> Result<TableSchema> {
        let mut pks = Vec::new();
        let cols: Vec<ColumnSchema> = self
            .columns
            .iter()
            .map(|c| {
                let raw_ty = logical_sql_type(&c.col_type);
                let mut col = ColumnSchema::from_raw_type(&c.name, raw_ty);
                if c.col_type.eq_ignore_ascii_case("seq") && pks.is_empty() {
                    col.is_primary_key = true;
                    col.pk_ordinal = Some(1);
                    col.nullable = false;
                    pks.push(c.name.clone());
                } else {
                    col.nullable = true;
                }
                col
            })
            .collect();
        Ok(TableSchema {
            database: if resource.namespace.is_empty() {
                "stream".to_string()
            } else {
                resource.namespace.clone()
            },
            table: if resource.name.is_empty() {
                "synthetic".to_string()
            } else {
                resource.name.clone()
            },
            columns: cols,
            primary_keys: pks,
            unique_keys: Vec::new(),
            comment: Some("Synthetic Stream benchmark/debug table".to_string()),
            table_model: Some("STREAM".to_string()),
        })
    }

    async fn count_rows(&self, _resource: &ResourceId, _filter: Option<&str>) -> Result<Option<i64>> {
        Ok(Some(self.row_count.min(i64::MAX as u64) as i64))
    }
}

#[async_trait]
impl BatchSource for StreamConnector {
    async fn plan_splits(
        &self,
        resource: &ResourceId,
        _split_key: Option<&str>,
        _filter: Option<&str>,
        concurrency: u32,
    ) -> Result<Vec<SplitPlan>> {
        if self.row_count == 0 {
            return Ok(Vec::new());
        }
        let parts = (concurrency.clamp(1, 256) as u64).min(self.row_count);
        let base = self.row_count / parts;
        let rem = self.row_count % parts;
        let mut splits = Vec::with_capacity(parts as usize);
        let mut cur = 0u64;
        for i in 0..parts {
            let count = base + if i < rem { 1 } else { 0 };
            let end = cur + count;
            splits.push(SplitPlan {
                split_id: i,
                description: format!("stream {} rows [{}..{})", resource, cur, end),
                spec: serde_json::to_value(StreamSplitSpec {
                    start_row: cur,
                    end_row: end,
                    seed: self.seed.wrapping_add(i.wrapping_mul(0x9E37_79B9_7F4A_7C15)),
                })?,
                estimated_rows: Some(count),
            });
            cur = end;
        }
        Ok(splits)
    }

    async fn read_split(
        &self,
        _resource: &ResourceId,
        columns: &[String],
        split: &SplitPlan,
        batch_size: usize,
        on_batch: &mut BatchCallback<'_>,
    ) -> Result<u64> {
        let spec: StreamSplitSpec = serde_json::from_value(split.spec.clone())?;
        let active_specs: Vec<&StreamColumnSpec> = if columns.is_empty() {
            self.columns.iter().collect()
        } else {
            let filtered: Vec<&StreamColumnSpec> = columns
                .iter()
                .filter_map(|name| {
                    self.columns
                        .iter()
                        .find(|c| c.name.eq_ignore_ascii_case(name))
                })
                .collect();
            if filtered.is_empty() {
                self.columns.iter().collect()
            } else {
                filtered
            }
        };
        let col_names: Vec<String> = active_specs.iter().map(|c| c.name.clone()).collect();
        let mut rng = StdRng::seed_from_u64(spec.seed);
        let bsize = batch_size.clamp(1, 50_000);
        let mut buf = Vec::with_capacity(bsize);
        let mut total = 0u64;

        for row_idx in spec.start_row..spec.end_row {
            let vals: Vec<CellValue> = active_specs
                .iter()
                .map(|cs| generate_cell(cs, row_idx, &mut rng))
                .collect();
            buf.push(RowRecord {
                columns: col_names.clone(),
                values: vals,
            });
            total += 1;
            if buf.len() >= bsize {
                let batch = std::mem::take(&mut buf);
                on_batch(batch).await?;
            }
        }
        if !buf.is_empty() {
            on_batch(buf).await?;
        }
        Ok(total)
    }
}

#[async_trait]
impl BatchSink for StreamConnector {
    async fn prepare_target(
        &self,
        _resource: &ResourceId,
        _truncate_before_write: bool,
        _pre_sql: Option<&str>,
    ) -> Result<()> {
        Ok(())
    }

    async fn write_batch(
        &self,
        resource: &ResourceId,
        events: &[(DmlOp, RowRecord)],
        _mode: WriteMode,
        _target_schema: Option<&TableSchema>,
        _isolate_dirty: bool,
    ) -> Result<SinkWriteOutcome> {
        let mut bytes = 0u64;
        for (op, row) in events {
            bytes += row
                .values
                .iter()
                .map(|v| match v {
                    CellValue::String(s) | CellValue::Decimal(s) => s.len() as u64 + 4,
                    CellValue::Bytes(b) => b.len() as u64 + 4,
                    _ => 12,
                })
                .sum::<u64>();
            if self.print_sample_rows > 0 {
                let prev = self.printed_rows.fetch_add(1, Ordering::Relaxed);
                if prev < self.print_sample_rows {
                    info!(
                        "[StreamSink {}] sample #{}/{} op={:?} row={:?}",
                        resource,
                        prev + 1,
                        self.print_sample_rows,
                        op,
                        row
                    );
                    if let Ok(mut g) = self.sampled_records.lock() {
                        g.push(row.clone());
                    }
                }
            }
        }
        let count = events.len() as u64;
        self.received_rows.fetch_add(count, Ordering::Relaxed);
        Ok(SinkWriteOutcome {
            written_rows: count,
            bytes_written: bytes,
            filtered_rows: 0,
            dirty_rows: Vec::new(),
            extra_error_url: None,
        })
    }

    async fn finalize_target(
        &self,
        _resource: &ResourceId,
        _post_sql: Option<&str>,
    ) -> Result<()> {
        Ok(())
    }
}

pub struct StreamConnectorFactory;

impl ConnectorFactory for StreamConnectorFactory {
    fn engine_type(&self) -> EngineType {
        EngineType::Stream
    }

    fn capabilities(&self) -> ConnectorCapabilities {
        ConnectorCapabilities {
            batch_source: true,
            batch_sink: true,
            streaming_source: false,
            streaming_sink: false,
            supports_ddl: false,
            supports_upsert: true,
            supports_delete: true,
        }
    }

    fn create_catalog(
        &self,
        ds: &DataSourceSpec,
        adv: &EffectiveAdvancedParams,
    ) -> Result<Arc<dyn CatalogClient>> {
        Ok(Arc::new(StreamConnector::new(ds, adv)?))
    }

    fn create_batch_source(
        &self,
        ds: &DataSourceSpec,
        adv: &EffectiveAdvancedParams,
    ) -> Result<Arc<dyn BatchSource>> {
        Ok(Arc::new(StreamConnector::new(ds, adv)?))
    }

    fn create_batch_sink(
        &self,
        ds: &DataSourceSpec,
        adv: &EffectiveAdvancedParams,
    ) -> Result<Arc<dyn BatchSink>> {
        Ok(Arc::new(StreamConnector::new(ds, adv)?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    #[tokio::test]
    async fn stream_connector_generates_parallel_splits_and_writes_blackhole_with_samples() {
        let mut extra = BTreeMap::new();
        extra.insert("row_count".into(), serde_json::json!(250));
        extra.insert("seed".into(), serde_json::json!(99));
        extra.insert("print_sample_rows".into(), serde_json::json!(3));
        extra.insert(
            "columns".into(),
            serde_json::json!([
                {"name": "id", "type": "seq", "min": 100},
                {"name": "uid", "type": "uuid"},
                {"name": "price", "type": "decimal", "min": 10, "max": 99, "scale": 2},
                {"name": "tag", "type": "const", "value": "bench"}
            ]),
        );
        let ds = DataSourceSpec {
            id: 1,
            name: "stream_bench".into(),
            engine_type: EngineType::Stream,
            protocol: Some("memory".into()),
            host: "localhost".into(),
            port: 0,
            http_port: None,
            database: "stream".into(),
            username: String::new(),
            password: String::new(),
            verify_ssl: false,
            extra_config: extra,
        };
        let conn = StreamConnector::new(&ds, &EffectiveAdvancedParams::default()).unwrap();
        let res = ResourceId::new("stream", "synthetic");
        let schema = conn.introspect_schema(&res).await.unwrap();
        assert_eq!(schema.columns.len(), 4);
        assert_eq!(schema.primary_keys, vec!["id"]);

        let splits = conn.plan_splits(&res, None, None, 4).await.unwrap();
        assert_eq!(splits.len(), 4);

        let collected = Arc::new(Mutex::new(Vec::<RowRecord>::new()));
        for sp in &splits {
            let c_clone = collected.clone();
            let mut cb: BatchCallback<'_> = Box::new(move |batch: Vec<RowRecord>| {
                let c = c_clone.clone();
                Box::pin(async move {
                    c.lock().unwrap().extend(batch);
                    Ok(())
                })
            });
            conn.read_split(&res, &[], sp, 30, &mut cb).await.unwrap();
        }
        let rows = collected.lock().unwrap().clone();
        assert_eq!(rows.len(), 250);
        assert_eq!(rows[0].get("id"), Some(&CellValue::Int(100)));
        assert_eq!(rows[0].get("tag"), Some(&CellValue::String("bench".into())));

        let events: Vec<(DmlOp, RowRecord)> = rows.into_iter().map(|r| (DmlOp::Insert, r)).collect();
        let out = conn
            .write_batch(&res, &events, WriteMode::Append, None, false)
            .await
            .unwrap();
        assert_eq!(out.written_rows, 250);
        assert_eq!(conn.received_row_count(), 250);
        assert_eq!(conn.sampled_records().len(), 3);
    }
}
