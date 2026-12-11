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
use std::collections::{BTreeMap, HashSet};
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

const MAX_PRINT_SAMPLE_ROWS: u64 = 10_000;

fn parse_optional_u64(
    extra: &BTreeMap<String, serde_json::Value>,
    key: &str,
    default: u64,
) -> Result<u64> {
    let Some(val) = extra.get(key) else {
        return Ok(default);
    };
    if val.is_null() {
        return Ok(default);
    }
    if let Some(n) = val.as_u64() {
        return Ok(n);
    }
    if let Some(s) = val.as_str() {
        let trimmed = s.trim();
        if trimmed.is_empty() {
            return Ok(default);
        }
        return trimmed
            .parse::<u64>()
            .map_err(|e| anyhow!("invalid stream `{}` value '{}': {}", key, s, e));
    }
    Err(anyhow!(
        "invalid stream `{}` value {}: expected non-negative integer",
        key,
        val
    ))
}

fn effective_decimal_scale(spec: &StreamColumnSpec) -> usize {
    spec.scale.unwrap_or(2).min(8)
}

fn effective_string_len(spec: &StreamColumnSpec) -> usize {
    spec.length.unwrap_or(12).clamp(1, 4096)
}

fn effective_float_range(spec: &StreamColumnSpec) -> (f64, f64) {
    let lo = spec
        .min
        .unwrap_or_else(|| spec.max.map(|m| m.min(0.0)).unwrap_or(0.0));
    let hi = spec.max.unwrap_or_else(|| lo.max(10_000.0));
    (lo, hi)
}

fn is_supported_col_type(col_type: &str) -> bool {
    matches!(
        col_type.trim().to_ascii_lowercase().as_str(),
        "seq"
            | "int"
            | "integer"
            | "bigint"
            | "long"
            | "float"
            | "double"
            | "decimal"
            | "numeric"
            | "bool"
            | "boolean"
            | "uuid"
            | "date"
            | "timestamp"
            | "datetime"
            | "bytes"
            | "binary"
            | "enum"
            | "const"
            | "constant"
            | "string"
            | "varchar"
            | "text"
            | "char"
    )
}

fn validate_stream_columns(specs: &[StreamColumnSpec]) -> Result<()> {
    let mut seen_names = HashSet::with_capacity(specs.len());
    for spec in specs {
        let trimmed_name = spec.name.trim();
        if trimmed_name.is_empty() {
            return Err(anyhow!("stream column name must not be empty"));
        }
        let lower_name = trimmed_name.to_ascii_lowercase();
        if !seen_names.insert(lower_name) {
            return Err(anyhow!(
                "duplicate stream column name '{}' (case-insensitive)",
                spec.name
            ));
        }
        if !is_supported_col_type(&spec.col_type) {
            return Err(anyhow!(
                "unsupported stream column type '{}' for column '{}'",
                spec.col_type,
                spec.name
            ));
        }
        if let Some(mn) = spec.min {
            if !mn.is_finite() {
                return Err(anyhow!(
                    "stream column '{}' has non-finite min value",
                    spec.name
                ));
            }
        }
        if let Some(mx) = spec.max {
            if !mx.is_finite() {
                return Err(anyhow!(
                    "stream column '{}' has non-finite max value",
                    spec.name
                ));
            }
        }
        if let (Some(mn), Some(mx)) = (spec.min, spec.max) {
            if mn > mx {
                return Err(anyhow!(
                    "stream column '{}' has min ({}) > max ({})",
                    spec.name,
                    mn,
                    mx
                ));
            }
            if !(mx - mn).is_finite() {
                return Err(anyhow!(
                    "stream column '{}' has overflowed range (max - min is not finite)",
                    spec.name
                ));
            }
        }
        let ty = spec.col_type.trim().to_ascii_lowercase();
        if matches!(ty.as_str(), "float" | "double" | "decimal" | "numeric") {
            let (lo, hi) = effective_float_range(spec);
            let span = hi - lo;
            if !lo.is_finite()
                || !hi.is_finite()
                || lo > hi
                || !span.is_finite()
                || !(span / (1.0 - f64::EPSILON)).is_finite()
            {
                return Err(anyhow!(
                    "stream column '{}' has invalid float/decimal range [{}..={}]",
                    spec.name,
                    lo,
                    hi
                ));
            }
        }
    }
    Ok(())
}

fn logical_sql_type(spec: &StreamColumnSpec) -> String {
    match spec.col_type.trim().to_ascii_lowercase().as_str() {
        "seq" | "int" | "integer" | "bigint" | "long" => "bigint".to_string(),
        "float" | "double" => "double".to_string(),
        "decimal" | "numeric" => {
            let scale = effective_decimal_scale(spec);
            let precision = 18usize.max(scale + 10);
            format!("decimal({},{})", precision, scale)
        }
        "bool" | "boolean" => "boolean".to_string(),
        "timestamp" | "datetime" => "datetime".to_string(),
        "date" => "date".to_string(),
        "bytes" | "binary" => "binary".to_string(),
        "enum" => {
            let max_len = spec
                .values
                .as_ref()
                .and_then(|vals| vals.iter().map(|s| s.len()).max())
                .unwrap_or(1);
            if max_len > 1024 {
                "text".to_string()
            } else {
                format!("varchar({})", max_len.max(255))
            }
        }
        "const" | "constant" => {
            let len = spec
                .value
                .as_ref()
                .and_then(|v| v.as_str())
                .map(str::len)
                .unwrap_or(0);
            if len > 1024 {
                "text".to_string()
            } else {
                format!("varchar({})", len.max(255))
            }
        }
        "uuid" => "varchar(255)".to_string(),
        _ => {
            let len = effective_string_len(spec);
            if len > 1024 {
                "text".to_string()
            } else {
                format!("varchar({})", len.max(255))
            }
        }
    }
}

fn generate_cell(spec: &StreamColumnSpec, row_idx: u64, rng: &mut StdRng) -> CellValue {
    match spec.col_type.trim().to_ascii_lowercase().as_str() {
        "seq" => {
            let start = spec.min.map(|m| m as i64).unwrap_or(1);
            CellValue::Int(start.saturating_add(row_idx as i64))
        }
        "int" | "integer" | "bigint" | "long" => {
            let lo = spec
                .min
                .map(|v| v as i64)
                .unwrap_or_else(|| spec.max.map(|v| (v as i64).min(0)).unwrap_or(0));
            let hi = spec
                .max
                .map(|v| v as i64)
                .unwrap_or_else(|| lo.max(1_000_000))
                .max(lo);
            CellValue::Int(if hi > lo { rng.gen_range(lo..=hi) } else { lo })
        }
        "float" | "double" => {
            let (lo, hi) = effective_float_range(spec);
            let raw = if hi > lo { rng.gen_range(lo..=hi) } else { lo };
            let scale = spec.scale.unwrap_or(4).min(8) as i32;
            let factor = 10_f64.powi(scale);
            let scaled = raw * factor;
            CellValue::Float(if scaled.is_finite() {
                scaled.round() / factor
            } else {
                raw
            })
        }
        "decimal" | "numeric" => {
            let (lo, hi) = effective_float_range(spec);
            let raw = if hi > lo { rng.gen_range(lo..=hi) } else { lo };
            let scale = effective_decimal_scale(spec);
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
            let len = effective_string_len(spec);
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
        let row_count = parse_optional_u64(&ds.extra_config, "row_count", 1_000)?;
        let seed = parse_optional_u64(&ds.extra_config, "seed", 42)?;
        let print_sample_rows = parse_optional_u64(&ds.extra_config, "print_sample_rows", 10)?
            .min(MAX_PRINT_SAMPLE_ROWS);
        let columns = parse_stream_columns(ds)?;
        validate_stream_columns(&columns)?;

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
                let raw_ty = logical_sql_type(c);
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
            let mut selected = Vec::with_capacity(columns.len());
            let mut unknown = Vec::new();
            for name in columns {
                if let Some(col) = self
                    .columns
                    .iter()
                    .find(|c| c.name.eq_ignore_ascii_case(name))
                {
                    selected.push(col);
                } else {
                    unknown.push(name.as_str());
                }
            }
            if !unknown.is_empty() {
                return Err(anyhow!(
                    "unknown stream column(s) requested in read_split: {}",
                    unknown.join(", ")
                ));
            }
            selected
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
            if total.is_multiple_of(1024) {
                tokio::task::yield_now().await;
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
            if self.print_sample_rows > 0
                && self.printed_rows.load(Ordering::Relaxed) < self.print_sample_rows
            {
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

    fn make_stream_ds(extra: BTreeMap<String, serde_json::Value>) -> DataSourceSpec {
        DataSourceSpec {
            id: 1,
            name: "stream_test".into(),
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
        }
    }

    #[test]
    fn str1_rejects_invalid_and_overflowing_min_max_ranges() {
        // min > max
        let mut extra = BTreeMap::new();
        extra.insert(
            "columns".into(),
            serde_json::json!([{"name": "f", "type": "float", "min": 100.0, "max": 10.0}]),
        );
        assert!(StreamConnector::new(&make_stream_ds(extra), &EffectiveAdvancedParams::default()).is_err());

        // (max - min) overflows to infinity
        let mut extra = BTreeMap::new();
        extra.insert(
            "columns".into(),
            serde_json::json!([{"name": "f", "type": "float", "min": -1e308, "max": 1e308}]),
        );
        assert!(StreamConnector::new(&make_stream_ds(extra), &EffectiveAdvancedParams::default()).is_err());

        // direct validation rejects NaN / infinity
        let nan_spec = StreamColumnSpec {
            name: "x".into(),
            col_type: "float".into(),
            min: Some(f64::NAN),
            max: Some(10.0),
            length: None,
            scale: None,
            value: None,
            values: None,
        };
        assert!(validate_stream_columns(&[nan_spec]).is_err());

        let inf_spec = StreamColumnSpec {
            name: "x".into(),
            col_type: "decimal".into(),
            min: Some(0.0),
            max: Some(f64::INFINITY),
            length: None,
            scale: None,
            value: None,
            values: None,
        };
        assert!(validate_stream_columns(&[inf_spec]).is_err());
    }

    #[tokio::test]
    async fn str2_logical_sql_type_matches_length_and_scale() {
        let mut extra = BTreeMap::new();
        extra.insert(
            "columns".into(),
            serde_json::json!([
                {"name": "short_s", "type": "string", "length": 32},
                {"name": "med_s", "type": "string", "length": 512},
                {"name": "long_s", "type": "string", "length": 2048},
                {"name": "dec_default", "type": "decimal"},
                {"name": "dec_6", "type": "decimal", "scale": 6},
                {"name": "int_alias", "type": "integer", "min": 1, "max": 10}
            ]),
        );
        let conn =
            StreamConnector::new(&make_stream_ds(extra), &EffectiveAdvancedParams::default())
                .unwrap();
        let schema = conn
            .introspect_schema(&ResourceId::new("stream", "synthetic"))
            .await
            .unwrap();
        assert_eq!(schema.column("short_s").unwrap().raw_column_type, "varchar(255)");
        assert_eq!(schema.column("med_s").unwrap().raw_column_type, "varchar(512)");
        assert_eq!(schema.column("long_s").unwrap().raw_column_type, "text");
        assert_eq!(schema.column("dec_default").unwrap().raw_column_type, "decimal(18,2)");
        assert_eq!(schema.column("dec_6").unwrap().raw_column_type, "decimal(18,6)");
        assert_eq!(schema.column("int_alias").unwrap().raw_column_type, "bigint");
    }

    #[tokio::test]
    async fn str3_validates_config_caps_samples_and_rejects_unknown_columns() {
        // Invalid row_count / seed
        let mut bad_rc = BTreeMap::new();
        bad_rc.insert("row_count".into(), serde_json::json!("not_a_num"));
        assert!(StreamConnector::new(&make_stream_ds(bad_rc), &EffectiveAdvancedParams::default()).is_err());

        let mut bad_seed = BTreeMap::new();
        bad_seed.insert("seed".into(), serde_json::json!(-5));
        assert!(StreamConnector::new(&make_stream_ds(bad_seed), &EffectiveAdvancedParams::default()).is_err());

        // Unknown col_type
        let mut bad_type = BTreeMap::new();
        bad_type.insert(
            "columns".into(),
            serde_json::json!([{"name": "a", "type": "bogus_type"}]),
        );
        assert!(StreamConnector::new(&make_stream_ds(bad_type), &EffectiveAdvancedParams::default()).is_err());

        // Empty column name & duplicate column names
        let mut empty_name = BTreeMap::new();
        empty_name.insert(
            "columns".into(),
            serde_json::json!([{"name": "   ", "type": "string"}]),
        );
        assert!(StreamConnector::new(&make_stream_ds(empty_name), &EffectiveAdvancedParams::default()).is_err());

        let mut dup_name = BTreeMap::new();
        dup_name.insert(
            "columns".into(),
            serde_json::json!([
                {"name": "Id", "type": "seq"},
                {"name": "id", "type": "int"}
            ]),
        );
        assert!(StreamConnector::new(&make_stream_ds(dup_name), &EffectiveAdvancedParams::default()).is_err());

        // Cap print_sample_rows at MAX_PRINT_SAMPLE_ROWS and avoid excess fetch_add
        let mut huge_samples = BTreeMap::new();
        huge_samples.insert("print_sample_rows".into(), serde_json::json!(999_999));
        let conn = StreamConnector::new(
            &make_stream_ds(huge_samples),
            &EffectiveAdvancedParams::default(),
        )
        .unwrap();
        assert_eq!(conn.print_sample_rows, MAX_PRINT_SAMPLE_ROWS);

        // read_split must reject unknown requested columns
        let res = ResourceId::new("stream", "synthetic");
        let splits = conn.plan_splits(&res, None, None, 1).await.unwrap();
        let mut cb: BatchCallback<'_> = Box::new(|_| Box::pin(async { Ok(()) }));
        let err = conn
            .read_split(&res, &["id".to_string(), "no_such_col".to_string()], &splits[0], 10, &mut cb)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("no_such_col"));

        // Float range 0..=f64::MAX overflows rand::UniformFloat scale; must be rejected cleanly
        let mut overflow_float = BTreeMap::new();
        overflow_float.insert(
            "columns".into(),
            serde_json::json!([{"name": "f", "type": "double", "min": 0.0, "max": f64::MAX}]),
        );
        assert!(
            StreamConnector::new(&make_stream_ds(overflow_float), &EffectiveAdvancedParams::default())
                .is_err()
        );
    }
}
