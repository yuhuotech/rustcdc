use anyhow::{anyhow, Context, Result};
use async_trait::async_trait;
use chrono::Utc;
use flate2::write::GzEncoder;
use flate2::Compression;
use reqwest::header::{CONTENT_ENCODING, CONTENT_TYPE};
use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value as JsonValue};
use std::collections::BTreeMap;
use std::io::Write;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;
use tracing::{debug, info};
use rustcdc_connector_api::{
    BatchCallback, BatchSink, BatchSource, CatalogClient, ConnectorCapabilities, ConnectorFactory,
    SinkWriteOutcome, SplitPlan, StreamCallback, StreamMessage, StreamingSource,
};
use rustcdc_protocol::{
    CellValue, ChangeEvent, DataSourceSpec, DmlOp, EffectiveAdvancedParams, EngineType, ResourceId,
    RowRecord, WriteMode,
};
use rustcdc_schema::{build_create_table_ddl, ColumnSchema, CreateTableOptions, TableSchema};

const DEFAULT_CH_HTTP_PORT: u16 = 8123;
const DEFAULT_DELETE_CHUNK: usize = 500;

pub fn escape_ch_ident(name: &str) -> String {
    format!("`{}`", name.replace('`', "``"))
}

pub fn escape_ch_string(val: &str) -> String {
    format!(
        "'{}'",
        val.replace('\\', "\\\\").replace('\'', "\\'")
    )
}

fn format_ch_literal(val: &CellValue) -> String {
    match val {
        CellValue::Null => "NULL".to_string(),
        CellValue::Bool(b) => if *b { "1".into() } else { "0".into() },
        CellValue::Int(i) => i.to_string(),
        CellValue::UInt(u) => u.to_string(),
        CellValue::Float(f) => {
            if f.is_finite() {
                f.to_string()
            } else {
                "NULL".to_string()
            }
        }
        CellValue::Decimal(s) => {
            let trimmed = s.trim();
            if !trimmed.is_empty()
                && trimmed
                    .chars()
                    .all(|c| c.is_ascii_digit() || matches!(c, '+' | '-' | '.'))
            {
                trimmed.to_string()
            } else {
                escape_ch_string(s)
            }
        }
        CellValue::String(s) => escape_ch_string(s),
        CellValue::Bytes(b) => escape_ch_string(&String::from_utf8_lossy(b)),
        CellValue::Json(v) => escape_ch_string(&v.to_string()),
        CellValue::Array(arr) => {
            let j = CellValue::Array(arr.clone()).to_json_value();
            escape_ch_string(&j.to_string())
        }
        CellValue::Map(m) => {
            let j = CellValue::Map(m.clone()).to_json_value();
            escape_ch_string(&j.to_string())
        }
    }
}

pub fn build_ch_staging_table_name(table: &str, run_id: i64) -> String {
    let prefix = format!("__rcdc_s_{}_", run_id.unsigned_abs());
    let clean: String = table
        .chars()
        .take(80)
        .map(|c| if c.is_ascii_alphanumeric() || c == '_' { c } else { '_' })
        .collect();
    format!("{}{}", prefix, clean)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ChSplitSpec {
    where_clause: Option<String>,
}

/// Pure-Rust ClickHouse connector over ClickHouse HTTP(S) interface (`JSONEachRow` + gzip).
#[derive(Clone)]
pub struct ClickhouseConnector {
    http: Client,
    ds: DataSourceSpec,
    base_url: String,
    compress_insert: bool,
}

impl ClickhouseConnector {
    pub fn new(ds: &DataSourceSpec, adv: &EffectiveAdvancedParams) -> Result<Self> {
        let timeout = Duration::from_secs(adv.query_timeout_secs.clamp(10, 600));
        let http = Client::builder()
            .timeout(timeout)
            .danger_accept_invalid_certs(!ds.verify_ssl)
            .build()
            .context("failed to build ClickHouse HTTP client")?;
        let scheme = match ds.protocol.as_deref().map(str::trim) {
            Some(p) if p.eq_ignore_ascii_case("https") => "https",
            _ => "http",
        };
        let port = ds.http_port.unwrap_or_else(|| {
            if ds.port > 0 {
                ds.port
            } else {
                DEFAULT_CH_HTTP_PORT
            }
        });
        let host = ds.host.trim();
        let host_fmt = if host.contains(':') && !host.starts_with('[') {
            format!("[{}]", host)
        } else {
            host.to_string()
        };
        let base_url = format!("{}://{}:{}", scheme, host_fmt, port);
        let compress_insert = ds
            .extra_config
            .get("compress")
            .and_then(|v| v.as_bool())
            .unwrap_or(true);
        Ok(Self {
            http,
            ds: ds.clone(),
            base_url,
            compress_insert,
        })
    }

    pub fn resolve_database(&self, res: &ResourceId) -> String {
        let ns = res.namespace.trim();
        if !ns.is_empty() && !ns.eq_ignore_ascii_case("_default") {
            return ns.to_string();
        }
        let db = self.ds.database.trim();
        if !db.is_empty() {
            db.to_string()
        } else {
            "default".to_string()
        }
    }

    fn fq_table(&self, res: &ResourceId) -> String {
        let db = self.resolve_database(res);
        format!("{}.{}", escape_ch_ident(&db), escape_ch_ident(&res.name))
    }

    fn on_cluster_clause(&self) -> String {
        self.ds
            .extra_config
            .get("cluster_name")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|c| format!(" ON CLUSTER {}", escape_ch_ident(c)))
            .unwrap_or_default()
    }

    fn build_request(&self, extra_params: &[(&str, &str)]) -> reqwest::RequestBuilder {
        let mut url = url::Url::parse(&self.base_url).expect("valid ClickHouse base URL");
        {
            let mut pairs = url.query_pairs_mut();
            if !self.ds.database.trim().is_empty() {
                pairs.append_pair("database", self.ds.database.trim());
            }
            for (k, v) in extra_params {
                pairs.append_pair(k, v);
            }
        }
        let mut req = self.http.post(url);
        if !self.ds.username.is_empty() {
            req = req.header("X-ClickHouse-User", &self.ds.username);
        }
        if !self.ds.password.is_empty() {
            req = req.header("X-ClickHouse-Key", &self.ds.password);
        }
        req
    }

    /// Executes a SQL statement (DDL, DML, or query) and returns raw response body text.
    pub async fn execute_sql(&self, sql: &str) -> Result<String> {
        let resp = self
            .build_request(&[])
            .header(CONTENT_TYPE, "text/plain; charset=utf-8")
            .body(sql.to_string())
            .send()
            .await
            .with_context(|| format!("ClickHouse HTTP request failed: {}", self.base_url))?;
        let status = resp.status();
        let body = resp.text().await.unwrap_or_default();
        if !status.is_success() {
            let preview: String = body.chars().take(400).collect();
            return Err(anyhow!(
                "ClickHouse HTTP error (status={}): {}",
                status.as_u16(),
                preview
            ));
        }
        Ok(body)
    }

    /// Executes a `SELECT ... FORMAT JSONEachRow` query and parses every NDJSON line as a JSON object.
    pub async fn query_json_rows(&self, sql: &str) -> Result<Vec<Map<String, JsonValue>>> {
        let trimmed = sql.trim().trim_end_matches(';');
        let full_sql = if trimmed
            .to_ascii_uppercase()
            .contains("FORMAT JSONEACHROW")
        {
            trimmed.to_string()
        } else {
            format!("{} FORMAT JSONEachRow", trimmed)
        };
        let body = self.execute_sql(&full_sql).await?;
        let mut rows = Vec::new();
        for line in body.lines() {
            let l = line.trim();
            if l.is_empty() {
                continue;
            }
            let val: JsonValue = serde_json::from_str(l)
                .with_context(|| format!("failed to parse ClickHouse JSONEachRow line: {}", l))?;
            if let JsonValue::Object(obj) = val {
                rows.push(obj);
            }
        }
        Ok(rows)
    }

    /// Queries the first column of each returned row as string (used by reconciliation engine).
    pub async fn query_string_column(&self, sql: &str) -> Result<Vec<String>> {
        let rows = self.query_json_rows(sql).await?;
        let mut out = Vec::with_capacity(rows.len());
        for obj in rows {
            if let Some((_, v)) = obj.into_iter().next() {
                let s = match v {
                    JsonValue::Null => String::new(),
                    JsonValue::String(s) => s,
                    other => other.to_string(),
                };
                out.push(s);
            }
        }
        Ok(out)
    }

    async fn insert_json_each_row(
        &self,
        res: &ResourceId,
        columns: &[String],
        rows: &[&RowRecord],
    ) -> Result<u64> {
        let mut ndjson = Vec::with_capacity(rows.len() * 128);
        for row in rows {
            let mut obj = Map::with_capacity(columns.len());
            for col in columns {
                let val = row
                    .get(col)
                    .map(|v| match v {
                        CellValue::Bytes(b) => JsonValue::String(String::from_utf8_lossy(b).into_owned()),
                        other => other.to_json_value(),
                    })
                    .unwrap_or(JsonValue::Null);
                obj.insert(col.clone(), val);
            }
            serde_json::to_writer(&mut ndjson, &JsonValue::Object(obj))?;
            ndjson.push(b'\n');
        }
        let raw_bytes = ndjson.len() as u64;
        let cols_sql = columns
            .iter()
            .map(|c| escape_ch_ident(c))
            .collect::<Vec<_>>()
            .join(", ");
        let query = format!(
            "INSERT INTO {} ({}) FORMAT JSONEachRow",
            self.fq_table(res),
            cols_sql
        );
        let mut req = self.build_request(&[
            ("query", &query),
            ("date_time_input_format", "best_effort"),
            ("input_format_skip_unknown_fields", "1"),
        ]);
        let payload = if self.compress_insert && ndjson.len() >= 1024 {
            let mut enc = GzEncoder::new(Vec::new(), Compression::fast());
            enc.write_all(&ndjson)?;
            req = req.header(CONTENT_ENCODING, "gzip");
            enc.finish()?
        } else {
            ndjson
        };
        let resp = req
            .header(CONTENT_TYPE, "application/x-ndjson")
            .body(payload)
            .send()
            .await
            .context("ClickHouse INSERT HTTP request failed")?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            let preview: String = body.chars().take(400).collect();
            return Err(anyhow!(
                "ClickHouse INSERT failed (status={}): {}",
                status.as_u16(),
                preview
            ));
        }
        Ok(raw_bytes)
    }
}

fn json_row_to_record(obj: Map<String, JsonValue>, expected_cols: &[String]) -> RowRecord {
    if !expected_cols.is_empty() {
        let mut vals = Vec::with_capacity(expected_cols.len());
        for c in expected_cols {
            let v = obj
                .get(c)
                .cloned()
                .map(CellValue::from_json_value)
                .unwrap_or(CellValue::Null);
            vals.push(v);
        }
        return RowRecord {
            columns: expected_cols.to_vec(),
            values: vals,
        };
    }
    let mut cols = Vec::with_capacity(obj.len());
    let mut vals = Vec::with_capacity(obj.len());
    for (k, v) in obj {
        cols.push(k);
        vals.push(CellValue::from_json_value(v));
    }
    RowRecord {
        columns: cols,
        values: vals,
    }
}

fn parse_ch_json_i64(v: &JsonValue) -> Option<i64> {
    match v {
        JsonValue::Number(n) => n.as_i64(),
        JsonValue::String(s) => s.trim().parse::<i64>().ok(),
        _ => None,
    }
}

fn parse_ch_json_u64(v: &JsonValue) -> Option<u64> {
    match v {
        JsonValue::Number(n) => n.as_u64(),
        JsonValue::String(s) => s.trim().parse::<u64>().ok(),
        _ => None,
    }
}

#[async_trait]
impl CatalogClient for ClickhouseConnector {
    async fn ping(&self) -> Result<()> {
        let out = self.execute_sql("SELECT 1").await?;
        if out.trim().is_empty() {
            return Err(anyhow!("ClickHouse ping returned empty response"));
        }
        Ok(())
    }

    async fn cluster_fingerprint(&self) -> Result<Option<String>> {
        let rows = self
            .query_json_rows("SELECT hostName() AS host, version() AS ver")
            .await?;
        let Some(first) = rows.first() else {
            return Ok(None);
        };
        let host = first
            .get("host")
            .and_then(|v| v.as_str())
            .unwrap_or("unknown");
        let ver = first.get("ver").and_then(|v| v.as_str()).unwrap_or("");
        Ok(Some(format!(
            "clickhouse:{}:{}:{}",
            host.to_ascii_lowercase(),
            self.ds.database.trim().to_ascii_lowercase(),
            ver
        )))
    }

    async fn list_namespaces(&self) -> Result<Vec<String>> {
        let rows = self
            .query_json_rows(
                "SELECT name FROM system.databases \
                 WHERE name NOT IN ('system', 'INFORMATION_SCHEMA', 'information_schema') \
                 ORDER BY name",
            )
            .await?;
        Ok(rows
            .into_iter()
            .filter_map(|r| r.get("name").and_then(|v| v.as_str()).map(str::to_string))
            .collect())
    }

    async fn list_resources(&self, namespace: &str) -> Result<Vec<String>> {
        let db = if namespace.trim().is_empty() || namespace.eq_ignore_ascii_case("_default") {
            if self.ds.database.trim().is_empty() {
                "default"
            } else {
                self.ds.database.trim()
            }
        } else {
            namespace.trim()
        };
        let sql = format!(
            "SELECT name FROM system.tables WHERE database = {} AND is_temporary = 0 ORDER BY name",
            escape_ch_string(db)
        );
        let rows = self.query_json_rows(&sql).await?;
        Ok(rows
            .into_iter()
            .filter_map(|r| r.get("name").and_then(|v| v.as_str()).map(str::to_string))
            .collect())
    }

    async fn introspect_schema(&self, resource: &ResourceId) -> Result<TableSchema> {
        let db = self.resolve_database(resource);
        let sql = format!(
            "SELECT name, type, default_expression, comment, is_in_primary_key, is_in_sorting_key \
             FROM system.columns \
             WHERE database = {} AND table = {} \
             ORDER BY position",
            escape_ch_string(&db),
            escape_ch_string(&resource.name)
        );
        let rows = self.query_json_rows(&sql).await?;
        if rows.is_empty() {
            return Err(anyhow!(
                "ClickHouse table {}.{} not found or has no columns",
                db,
                resource.name
            ));
        }
        let mut columns = Vec::with_capacity(rows.len());
        let mut pk_cols = Vec::new();
        let mut sort_cols = Vec::new();
        for r in rows {
            let name = r
                .get("name")
                .and_then(|v| v.as_str())
                .unwrap_or_default()
                .to_string();
            let raw_type = r
                .get("type")
                .and_then(|v| v.as_str())
                .unwrap_or("String")
                .to_string();
            let nullable = raw_type.starts_with("Nullable(");
            let is_pk = r.get("is_in_primary_key").and_then(parse_ch_json_u64).unwrap_or(0) > 0;
            let is_sort = r.get("is_in_sorting_key").and_then(parse_ch_json_u64).unwrap_or(0) > 0;
            let default_expr = r
                .get("default_expression")
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string);
            let comment = r
                .get("comment")
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string);

            let mut col = ColumnSchema::from_raw_type(&name, &raw_type);
            col.nullable = nullable;
            col.is_primary_key = is_pk;
            col.default_value = default_expr;
            col.comment = comment;
            if is_pk {
                pk_cols.push(name.clone());
            }
            if is_sort {
                sort_cols.push(name.clone());
            }
            columns.push(col);
        }
        let primary_keys = if !pk_cols.is_empty() {
            pk_cols
        } else {
            sort_cols
        };
        Ok(TableSchema {
            database: db,
            table: resource.name.clone(),
            columns,
            primary_keys,
            unique_keys: Vec::new(),
            comment: None,
            table_model: Some("CLICKHOUSE".to_string()),
        })
    }

    async fn ensure_resource(
        &self,
        resource: &ResourceId,
        source_schema: &TableSchema,
        opts: &CreateTableOptions,
    ) -> Result<()> {
        let db = self.resolve_database(resource);
        let on_cluster = self.on_cluster_clause();
        let create_db = format!("CREATE DATABASE IF NOT EXISTS {}{}", escape_ch_ident(&db), on_cluster);
        self.execute_sql(&create_db).await?;
        let mut ch_opts = opts.clone();
        ch_opts.target_engine = EngineType::Clickhouse;
        ch_opts.target_db = db;
        ch_opts.target_table = resource.name.clone();
        let mut ddl = build_create_table_ddl(source_schema, &ch_opts).ddl;
        if !on_cluster.is_empty() {
            let prefix = format!("CREATE TABLE IF NOT EXISTS {}", self.fq_table(resource));
            if ddl.starts_with(&prefix) {
                ddl = ddl.replacen(&prefix, &format!("{}{}", prefix, on_cluster), 1);
            }
        }
        if let Some(engine_override) = self
            .ds
            .extra_config
            .get("table_engine")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            if engine_override.eq_ignore_ascii_case("MergeTree") {
                ddl = ddl.replace("ENGINE = ReplacingMergeTree()", "ENGINE = MergeTree()");
            }
        }
        debug!("ClickHouse ensure_resource DDL: {}", ddl);
        self.execute_sql(&ddl).await?;
        Ok(())
    }

    async fn count_rows(&self, resource: &ResourceId, filter: Option<&str>) -> Result<Option<i64>> {
        let where_sql = filter
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|f| format!(" WHERE {}", f))
            .unwrap_or_default();
        let sql = format!("SELECT count() AS cnt FROM {}{}", self.fq_table(resource), where_sql);
        let rows = self.query_json_rows(&sql).await?;
        let cnt = rows
            .first()
            .and_then(|r| r.get("cnt"))
            .and_then(parse_ch_json_i64);
        Ok(cnt)
    }

    async fn execute_ddl(&self, ddl: &str) -> Result<bool> {
        self.execute_sql(ddl).await?;
        Ok(true)
    }
}

#[async_trait]
impl BatchSource for ClickhouseConnector {
    async fn plan_splits(
        &self,
        resource: &ResourceId,
        split_key: Option<&str>,
        filter: Option<&str>,
        concurrency: u32,
    ) -> Result<Vec<SplitPlan>> {
        let base_filter = filter.map(str::trim).filter(|s| !s.is_empty());
        let schema = self.introspect_schema(resource).await.ok();
        let eff_split_key = split_key
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .or_else(|| {
                schema.as_ref().and_then(|s| {
                    s.primary_keys.first().and_then(|pk| {
                        let c = s.column(pk)?;
                        let low = c.raw_column_type.to_ascii_lowercase();
                        if low.contains("int") {
                            Some(pk.clone())
                        } else {
                            None
                        }
                    })
                })
            });

        if concurrency > 1 {
            if let Some(ref key_col) = eff_split_key {
                let k_ident = escape_ch_ident(key_col);
                let col_raw_ty = schema
                    .as_ref()
                    .and_then(|s| s.column(key_col))
                    .map(|c| c.raw_column_type.to_ascii_lowercase())
                    .unwrap_or_default();
                let is_nullable = schema
                    .as_ref()
                    .and_then(|s| s.column(key_col))
                    .map(|c| c.nullable)
                    .unwrap_or(false);
                let where_sql = base_filter
                    .map(|f| format!(" WHERE {}", f))
                    .unwrap_or_default();
                let bounds_sql = format!(
                    "SELECT min({k}) AS min_v, max({k}) AS max_v, count() AS cnt FROM {fq}{w}",
                    k = k_ident,
                    fq = self.fq_table(resource),
                    w = where_sql
                );
                if let Ok(rows) = self.query_json_rows(&bounds_sql).await {
                    if let Some(r) = rows.first() {
                        let min_v = r.get("min_v").and_then(parse_ch_json_i64);
                        let max_v = r.get("max_v").and_then(parse_ch_json_i64);
                        let cnt = r.get("cnt").and_then(parse_ch_json_u64).unwrap_or(0);
                        if let (Some(lo), Some(hi)) = (min_v, max_v) {
                            if cnt > 0 && hi > lo {
                                let parts = (concurrency as i128).min((hi as i128 - lo as i128) + 1);
                                let span = (hi as i128 - lo as i128) + 1;
                                let step = (span + parts - 1) / parts;
                                let mut splits = Vec::with_capacity(parts as usize + usize::from(is_nullable));
                                let mut cur = lo as i128;
                                for idx in 0..parts {
                                    let end = if idx == parts - 1 {
                                        hi as i128
                                    } else {
                                        (cur + step - 1).min(hi as i128)
                                    };
                                    let range_pred = format!("{k} >= {cur} AND {k} <= {end}", k = k_ident);
                                    let combined = match base_filter {
                                        Some(f) => format!("({}) AND ({})", f, range_pred),
                                        None => range_pred,
                                    };
                                    splits.push(SplitPlan {
                                        split_id: idx as u64,
                                        description: format!(
                                            "ClickHouse range {} [{}..={}]",
                                            key_col, cur, end
                                        ),
                                        spec: serde_json::to_value(ChSplitSpec {
                                            where_clause: Some(combined),
                                        })?,
                                        estimated_rows: Some((cnt / parts as u64).max(1)),
                                    });
                                    cur = end + 1;
                                    if cur > hi as i128 {
                                        break;
                                    }
                                }
                                if is_nullable {
                                    let np = format!("{} IS NULL", k_ident);
                                    let combined = match base_filter {
                                        Some(f) => format!("({}) AND ({})", f, np),
                                        None => np,
                                    };
                                    splits.push(SplitPlan {
                                        split_id: splits.len() as u64,
                                        description: format!("ClickHouse {} IS NULL", key_col),
                                        spec: serde_json::to_value(ChSplitSpec {
                                            where_clause: Some(combined),
                                        })?,
                                        estimated_rows: None,
                                    });
                                }
                                if !splits.is_empty() {
                                    return Ok(splits);
                                }
                            }
                        } else if cnt > 0 {
                            // Support ClickHouse String/UUID and Date/DateTime non-integer split keys
                            let min_s = r.get("min_v").and_then(|v| v.as_str()).filter(|s| !s.is_empty());
                            let max_s = r.get("max_v").and_then(|v| v.as_str()).filter(|s| !s.is_empty());
                            if let (Some(lo_s), Some(hi_s)) = (min_s, max_s) {
                                let is_temporal = col_raw_ty.contains("date");
                                let ranges_res = if is_temporal {
                                    rustcdc_connector_api::split_util::split_timestamp_range(
                                        lo_s,
                                        hi_s,
                                        concurrency.clamp(1, 256) as usize,
                                    )
                                } else {
                                    rustcdc_connector_api::split_util::split_ascii_string_range(
                                        lo_s,
                                        hi_s,
                                        concurrency.clamp(1, 256) as usize,
                                    )
                                };
                                if let Ok(ranges) = ranges_res {
                                    if ranges.len() > 1 {
                                        let n_parts = ranges.len() as u64;
                                        let mut splits = Vec::with_capacity(ranges.len() + usize::from(is_nullable));
                                        for (idx, (r_lo, r_hi, is_last)) in ranges.into_iter().enumerate() {
                                            let op = if is_last { "<=" } else { "<" };
                                            let range_pred = format!(
                                                "{k} >= '{lo}' AND {k} {op} '{hi}'",
                                                k = k_ident,
                                                lo = r_lo.replace('\'', "\\'"),
                                                op = op,
                                                hi = r_hi.replace('\'', "\\'"),
                                            );
                                            let combined = match base_filter {
                                                Some(f) => format!("({}) AND ({})", f, range_pred),
                                                None => range_pred,
                                            };
                                            splits.push(SplitPlan {
                                                split_id: idx as u64,
                                                description: format!(
                                                    "ClickHouse {} split {}",
                                                    key_col, idx
                                                ),
                                                spec: serde_json::to_value(ChSplitSpec {
                                                    where_clause: Some(combined),
                                                })?,
                                                estimated_rows: Some((cnt / n_parts).max(1)),
                                            });
                                        }
                                        if is_nullable {
                                            let np = format!("{} IS NULL", k_ident);
                                            let combined = match base_filter {
                                                Some(f) => format!("({}) AND ({})", f, np),
                                                None => np,
                                            };
                                            splits.push(SplitPlan {
                                                split_id: splits.len() as u64,
                                                description: format!("ClickHouse {} IS NULL", key_col),
                                                spec: serde_json::to_value(ChSplitSpec {
                                                    where_clause: Some(combined),
                                                })?,
                                                estimated_rows: None,
                                            });
                                        }
                                        return Ok(splits);
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }

        let est = self
            .count_rows(resource, base_filter)
            .await
            .ok()
            .flatten()
            .map(|c| c.max(0) as u64);
        Ok(vec![SplitPlan {
            split_id: 0,
            description: format!("ClickHouse full scan {}", self.fq_table(resource)),
            spec: serde_json::to_value(ChSplitSpec {
                where_clause: base_filter.map(str::to_string),
            })?,
            estimated_rows: est,
        }])
    }

    async fn read_split(
        &self,
        resource: &ResourceId,
        columns: &[String],
        split: &SplitPlan,
        batch_size: usize,
        on_batch: &mut BatchCallback<'_>,
    ) -> Result<u64> {
        let spec: ChSplitSpec = serde_json::from_value(split.spec.clone())
            .unwrap_or(ChSplitSpec { where_clause: None });
        let cols_sql = if columns.is_empty() {
            "*".to_string()
        } else {
            columns
                .iter()
                .map(|c| escape_ch_ident(c))
                .collect::<Vec<_>>()
                .join(", ")
        };
        let where_sql = spec
            .where_clause
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|w| format!(" WHERE {}", w))
            .unwrap_or_default();
        let sql = format!(
            "SELECT {} FROM {}{} FORMAT JSONEachRow",
            cols_sql,
            self.fq_table(resource),
            where_sql
        );
        let rows = self.query_json_rows(&sql).await?;
        let chunk_sz = batch_size.max(1);
        let mut total = 0u64;
        let mut buf = Vec::with_capacity(chunk_sz);
        for obj in rows {
            buf.push(json_row_to_record(obj, columns));
            total += 1;
            if buf.len() >= chunk_sz {
                let batch = std::mem::replace(&mut buf, Vec::with_capacity(chunk_sz));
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
impl BatchSink for ClickhouseConnector {
    async fn prepare_target(
        &self,
        resource: &ResourceId,
        truncate_before_write: bool,
        pre_sql: Option<&str>,
    ) -> Result<()> {
        if let Some(sql) = pre_sql.map(str::trim).filter(|s| !s.is_empty()) {
            self.execute_sql(sql).await?;
        }
        if truncate_before_write {
            let sql = format!(
                "TRUNCATE TABLE IF EXISTS {}{}",
                self.fq_table(resource),
                self.on_cluster_clause()
            );
            self.execute_sql(&sql).await?;
        }
        Ok(())
    }

    async fn write_batch(
        &self,
        resource: &ResourceId,
        events: &[(DmlOp, RowRecord)],
        mode: WriteMode,
        target_schema: Option<&TableSchema>,
        _isolate_dirty: bool,
    ) -> Result<SinkWriteOutcome> {
        if events.is_empty() {
            return Ok(SinkWriteOutcome::default());
        }
        let fetched_schema = if target_schema.is_none() {
            self.introspect_schema(resource).await.ok()
        } else {
            None
        };
        let eff_schema = target_schema.or(fetched_schema.as_ref());
        let pks: Vec<String> = eff_schema
            .map(|s| s.primary_keys.clone())
            .unwrap_or_default();
        let soft_delete_col = self
            .ds
            .extra_config
            .get("soft_delete_column")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);

        let mut written = 0u64;
        let mut bytes_written = 0u64;

        let mut pos = 0usize;
        while pos < events.len() {
            let (op, first_row) = &events[pos];
            if *op == DmlOp::Delete {
                let start = pos;
                while pos < events.len() && events[pos].0 == DmlOp::Delete {
                    pos += 1;
                }
                if mode == WriteMode::Append {
                    continue;
                }
                let del_run = &events[start..pos];
                if let Some(ref sd_col) = soft_delete_col {
                    // High-throughput tombstone write for ReplacingMergeTree
                    let mut tombstones: Vec<RowRecord> = Vec::with_capacity(del_run.len());
                    for (_, r) in del_run {
                        let mut cloned = r.clone();
                        if let Some(idx) = cloned
                            .columns
                            .iter()
                            .position(|c| c.eq_ignore_ascii_case(sd_col))
                        {
                            cloned.values[idx] = CellValue::Int(1);
                        } else {
                            cloned.columns.push(sd_col.clone());
                            cloned.values.push(CellValue::Int(1));
                        }
                        tombstones.push(cloned);
                    }
                    let cols = tombstones[0].columns.clone();
                    let refs: Vec<&RowRecord> = tombstones.iter().collect();
                    bytes_written += self.insert_json_each_row(resource, &cols, &refs).await?;
                    written += tombstones.len() as u64;
                } else if !pks.is_empty() {
                    for chunk in del_run.chunks(DEFAULT_DELETE_CHUNK) {
                        let pred = if pks.len() == 1 {
                            let pk = &pks[0];
                            let vals: Vec<String> = chunk
                                .iter()
                                .filter_map(|(_, r)| r.get(pk).map(format_ch_literal))
                                .collect();
                            if vals.is_empty() {
                                continue;
                            }
                            format!("{} IN ({})", escape_ch_ident(pk), vals.join(", "))
                        } else {
                            let conds: Vec<String> = chunk
                                .iter()
                                .map(|(_, r)| {
                                    let parts: Vec<String> = pks
                                        .iter()
                                        .map(|pk| {
                                            let lit = r
                                                .get(pk)
                                                .map(format_ch_literal)
                                                .unwrap_or_else(|| "NULL".into());
                                            format!("{} = {}", escape_ch_ident(pk), lit)
                                        })
                                        .collect();
                                    format!("({})", parts.join(" AND "))
                                })
                                .collect();
                            conds.join(" OR ")
                        };
                        let del_sql = format!(
                            "ALTER TABLE {} DELETE WHERE {} SETTINGS mutations_sync = 1",
                            self.fq_table(resource),
                            pred
                        );
                        self.execute_sql(&del_sql).await?;
                        written += chunk.len() as u64;
                    }
                }
                continue;
            }

            let run_cols = &first_row.columns;
            let start = pos;
            while pos < events.len()
                && events[pos].0 != DmlOp::Delete
                && events[pos].1.columns == *run_cols
            {
                pos += 1;
            }
            let refs: Vec<&RowRecord> = events[start..pos].iter().map(|(_, r)| r).collect();
            bytes_written += self.insert_json_each_row(resource, run_cols, &refs).await?;
            written += refs.len() as u64;
        }

        Ok(SinkWriteOutcome {
            written_rows: written,
            bytes_written,
            filtered_rows: 0,
            dirty_rows: Vec::new(),
            extra_error_url: None,
        })
    }

    async fn finalize_target(
        &self,
        _resource: &ResourceId,
        post_sql: Option<&str>,
    ) -> Result<()> {
        if let Some(sql) = post_sql.map(str::trim).filter(|s| !s.is_empty()) {
            self.execute_sql(sql).await?;
        }
        Ok(())
    }

    fn supports_atomic_swap(&self) -> bool {
        true
    }

    async fn begin_atomic_swap(
        &self,
        target: &ResourceId,
        run_id: i64,
        pre_sql: Option<&str>,
    ) -> Result<ResourceId> {
        if let Some(sql) = pre_sql.map(str::trim).filter(|s| !s.is_empty()) {
            self.execute_sql(sql).await?;
        }
        let db = self.resolve_database(target);
        let stg_name = build_ch_staging_table_name(&target.name, run_id);
        let stg_res = ResourceId::new(&db, &stg_name);
        let on_cluster = self.on_cluster_clause();
        self.execute_sql(&format!("DROP TABLE IF EXISTS {}{}", self.fq_table(&stg_res), on_cluster))
            .await?;
        self.execute_sql(&format!(
            "CREATE TABLE {}{} AS {}",
            self.fq_table(&stg_res),
            on_cluster,
            self.fq_table(target)
        ))
        .await?;
        info!(
            "Created ClickHouse atomic-swap staging table {}",
            self.fq_table(&stg_res)
        );
        Ok(stg_res)
    }

    async fn commit_atomic_swap(
        &self,
        target: &ResourceId,
        staging: &ResourceId,
        post_sql: Option<&str>,
    ) -> Result<()> {
        let on_cluster = self.on_cluster_clause();
        let exchange_sql = format!(
            "EXCHANGE TABLES {} AND {}{}",
            self.fq_table(target),
            self.fq_table(staging),
            on_cluster
        );
        self.execute_sql(&exchange_sql).await?;
        let _ = self
            .execute_sql(&format!("DROP TABLE IF EXISTS {}{}", self.fq_table(staging), on_cluster))
            .await;
        if let Some(sql) = post_sql.map(str::trim).filter(|s| !s.is_empty()) {
            self.execute_sql(sql).await?;
        }
        Ok(())
    }

    async fn abort_atomic_swap(
        &self,
        _target: &ResourceId,
        staging: &ResourceId,
    ) -> Result<()> {
        let _ = self
            .execute_sql(&format!(
                "DROP TABLE IF EXISTS {}{}",
                self.fq_table(staging),
                self.on_cluster_clause()
            ))
            .await;
        Ok(())
    }
}

#[async_trait]
impl StreamingSource for ClickhouseConnector {
    async fn capture_initial_anchor(
        &self,
        resources: &[ResourceId],
    ) -> Result<Option<serde_json::Value>> {
        let wm_col = self
            .ds
            .extra_config
            .get("watermark_column")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("updated_at");
        let mut anchors: BTreeMap<String, String> = BTreeMap::new();
        for res in resources {
            let sql = format!(
                "SELECT toString(max({})) AS wm FROM {}",
                escape_ch_ident(wm_col),
                self.fq_table(res)
            );
            if let Ok(rows) = self.query_json_rows(&sql).await {
                if let Some(wm) = rows
                    .first()
                    .and_then(|r| r.get("wm"))
                    .and_then(|v| v.as_str())
                    .filter(|s| !s.is_empty() && *s != "0" && !s.starts_with("1970-01-01 00:00:00"))
                {
                    anchors.insert(res.canonical_key(), wm.to_string());
                }
            }
        }
        if anchors.is_empty() {
            Ok(None)
        } else {
            Ok(Some(serde_json::to_value(anchors)?))
        }
    }

    async fn run_stream(
        &self,
        resources: &[ResourceId],
        initial_offset: Option<serde_json::Value>,
        on_message: &mut StreamCallback<'_>,
        mut stop_rx: watch::Receiver<bool>,
    ) -> Result<()> {
        let wm_col = self
            .ds
            .extra_config
            .get("watermark_column")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("updated_at")
            .to_string();
        let poll_secs = self
            .ds
            .extra_config
            .get("poll_interval_secs")
            .and_then(|v| v.as_u64())
            .unwrap_or(5)
            .max(1);
        let mut watermarks: BTreeMap<String, String> = initial_offset
            .and_then(|v| serde_json::from_value(v).ok())
            .unwrap_or_default();

        const PAGE_LIMIT: usize = 5_000;
        while !*stop_rx.borrow() {
            let mut hit_limit = false;
            for res in resources {
                if *stop_rx.borrow() {
                    break;
                }
                let key = res.canonical_key();
                let wm_id = escape_ch_ident(&wm_col);
                let where_sql = match watermarks.get(&key) {
                    Some(prev) => format!("WHERE {wm} > {}", escape_ch_string(prev), wm = wm_id),
                    None => format!("WHERE {wm} IS NOT NULL", wm = wm_id),
                };
                let sql = format!(
                    "SELECT * FROM {} {} ORDER BY {} ASC LIMIT {}",
                    self.fq_table(res),
                    where_sql,
                    wm_id,
                    PAGE_LIMIT
                );
                let rows = self.query_json_rows(&sql).await?;
                if rows.len() >= PAGE_LIMIT {
                    hit_limit = true;
                }
                let mut latest_wm: Option<String> = None;
                let now_ms = Utc::now().timestamp_millis();
                for obj in rows {
                    if let Some(v) = obj.get(&wm_col) {
                        let s = match v {
                            JsonValue::String(s) => s.clone(),
                            JsonValue::Null => String::new(),
                            other => other.to_string(),
                        };
                        if !s.is_empty() {
                            latest_wm = Some(s);
                        }
                    }
                    let rec = json_row_to_record(obj, &[]);
                    on_message(StreamMessage::Change(ChangeEvent {
                        source_db: res.namespace.clone(),
                        source_table: res.name.clone(),
                        op: DmlOp::Insert,
                        row: rec,
                        before_row: None,
                        event_ts_ms: now_ms,
                        read_ts_ms: now_ms,
                    }))
                    .await?;
                }
                if let Some(wm) = latest_wm {
                    watermarks.insert(key, wm);
                    on_message(StreamMessage::Offset(serde_json::to_value(&watermarks)?)).await?;
                }
            }
            on_message(StreamMessage::Heartbeat {
                ts_ms: Utc::now().timestamp_millis(),
            })
            .await?;
            if !hit_limit {
                tokio::select! {
                    _ = tokio::time::sleep(Duration::from_secs(poll_secs)) => {}
                    changed = stop_rx.changed() => {
                        if changed.is_err() || *stop_rx.borrow() {
                            break;
                        }
                    }
                }
            }
        }
        Ok(())
    }
}

pub struct ClickhouseConnectorFactory;

impl ConnectorFactory for ClickhouseConnectorFactory {
    fn engine_type(&self) -> EngineType {
        EngineType::Clickhouse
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
        Ok(Arc::new(ClickhouseConnector::new(ds, adv)?))
    }

    fn create_batch_source(
        &self,
        ds: &DataSourceSpec,
        adv: &EffectiveAdvancedParams,
    ) -> Result<Arc<dyn BatchSource>> {
        Ok(Arc::new(ClickhouseConnector::new(ds, adv)?))
    }

    fn create_streaming_source(
        &self,
        ds: &DataSourceSpec,
        adv: &EffectiveAdvancedParams,
    ) -> Result<Arc<dyn StreamingSource>> {
        Ok(Arc::new(ClickhouseConnector::new(ds, adv)?))
    }

    fn create_batch_sink(
        &self,
        ds: &DataSourceSpec,
        adv: &EffectiveAdvancedParams,
    ) -> Result<Arc<dyn BatchSink>> {
        Ok(Arc::new(ClickhouseConnector::new(ds, adv)?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Bytes;
    use axum::extract::{Query, State};
    use axum::http::{HeaderMap, StatusCode};
    use axum::routing::post;
    use axum::Router;
    use std::collections::HashMap;
    use tokio::sync::Mutex;

    #[derive(Default)]
    struct MockChState {
        executed_sqls: Vec<String>,
        inserted_rows: Vec<JsonValue>,
        auth_seen: Vec<(Option<String>, Option<String>)>,
    }

    async fn mock_ch_handler(
        State(st): State<Arc<Mutex<MockChState>>>,
        headers: HeaderMap,
        Query(params): Query<HashMap<String, String>>,
        body: Bytes,
    ) -> (StatusCode, String) {
        let user = headers
            .get("x-clickhouse-user")
            .and_then(|v| v.to_str().ok())
            .map(str::to_string);
        let key = headers
            .get("x-clickhouse-key")
            .and_then(|v| v.to_str().ok())
            .map(str::to_string);

        let body_str = String::from_utf8_lossy(&body).to_string();
        let query = params.get("query").cloned().unwrap_or_else(|| body_str.clone());

        let mut g = st.lock().await;
        g.auth_seen.push((user, key));
        g.executed_sqls.push(query.clone());

        let upper = query.trim().to_ascii_uppercase();
        if upper == "SELECT 1" {
            return (StatusCode::OK, "1\n".into());
        }
        if upper.contains("FROM SYSTEM.DATABASES") {
            return (
                StatusCode::OK,
                "{\"name\":\"default\"}\n{\"name\":\"dwd\"}\n".into(),
            );
        }
        if upper.contains("FROM SYSTEM.TABLES") {
            return (StatusCode::OK, "{\"name\":\"orders\"}\n".into());
        }
        if upper.contains("FROM SYSTEM.COLUMNS") {
            return (
                StatusCode::OK,
                concat!(
                    "{\"name\":\"id\",\"type\":\"Int64\",\"default_expression\":\"\",\"comment\":\"\",\"is_in_primary_key\":1,\"is_in_sorting_key\":1}\n",
                    "{\"name\":\"amount\",\"type\":\"Nullable(Decimal(18, 2))\",\"default_expression\":\"\",\"comment\":\"\",\"is_in_primary_key\":0,\"is_in_sorting_key\":0}\n",
                    "{\"name\":\"updated_at\",\"type\":\"DateTime64(3)\",\"default_expression\":\"\",\"comment\":\"\",\"is_in_primary_key\":0,\"is_in_sorting_key\":0}\n"
                )
                .into(),
            );
        }
        if upper.starts_with("INSERT INTO ") {
            for line in body_str.lines() {
                let l = line.trim();
                if !l.is_empty() {
                    if let Ok(v) = serde_json::from_str::<JsonValue>(l) {
                        g.inserted_rows.push(v);
                    }
                }
            }
            return (StatusCode::OK, String::new());
        }
        if upper.contains("SELECT COUNT() AS CNT") {
            return (StatusCode::OK, "{\"cnt\":\"2\"}\n".into());
        }
        if upper.contains("MIN(`ID`)") {
            return (
                StatusCode::OK,
                "{\"min_v\":1,\"max_v\":10,\"cnt\":\"2\"}\n".into(),
            );
        }
        if upper.contains("TOSTRING(MAX(") {
            return (
                StatusCode::OK,
                "{\"wm\":\"2026-12-07 10:00:00.000\"}\n".into(),
            );
        }
        if upper.starts_with("SELECT ") && upper.contains("FROM `DWD`.`ORDERS`") {
            return (
                StatusCode::OK,
                concat!(
                    "{\"id\":1,\"amount\":\"99.50\",\"updated_at\":\"2026-12-07 10:00:01.000\"}\n",
                    "{\"id\":2,\"amount\":\"120.00\",\"updated_at\":\"2026-12-07 10:00:02.000\"}\n"
                )
                .into(),
            );
        }
        (StatusCode::OK, String::new())
    }

    #[tokio::test]
    async fn clickhouse_http_wire_protocol_e2e_catalog_batch_swap_and_stream() {
        let state = Arc::new(Mutex::new(MockChState::default()));
        let app = Router::new()
            .route("/", post(mock_ch_handler))
            .with_state(state.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let mut extra = BTreeMap::new();
        extra.insert("compress".into(), serde_json::json!(false));
        let ds = DataSourceSpec {
            id: 101,
            name: "ch_test".into(),
            engine_type: EngineType::Clickhouse,
            host: "127.0.0.1".into(),
            port: addr.port(),
            http_port: Some(addr.port()),
            username: "default".into(),
            password: "secret".into(),
            database: "dwd".into(),
            protocol: Some("http".into()),
            verify_ssl: false,
            extra_config: extra,
        };
        let conn = ClickhouseConnector::new(&ds, &EffectiveAdvancedParams::default()).unwrap();
        let res = ResourceId::new("dwd", "orders");

        // 1. Catalog discovery
        conn.ping().await.unwrap();
        assert_eq!(conn.list_namespaces().await.unwrap(), vec!["default", "dwd"]);
        assert_eq!(conn.list_resources("dwd").await.unwrap(), vec!["orders"]);
        let schema = conn.introspect_schema(&res).await.unwrap();
        assert_eq!(schema.columns.len(), 3);
        assert_eq!(schema.primary_keys, vec!["id"]);
        assert!(schema.column("amount").unwrap().nullable);
        assert_eq!(conn.count_rows(&res, None).await.unwrap(), Some(2));

        // 2. BatchSink write (Insert + Delete)
        let events = vec![
            (
                DmlOp::Insert,
                RowRecord {
                    columns: vec!["id".into(), "amount".into()],
                    values: vec![CellValue::Int(10), CellValue::Decimal("55.20".into())],
                },
            ),
            (
                DmlOp::Delete,
                RowRecord {
                    columns: vec!["id".into()],
                    values: vec![CellValue::Int(10)],
                },
            ),
        ];
        let out = conn
            .write_batch(&res, &events, WriteMode::Upsert, Some(&schema), false)
            .await
            .unwrap();
        assert_eq!(out.written_rows, 2);

        // 3. Atomic swap (CREATE AS -> EXCHANGE TABLES -> DROP)
        assert!(conn.supports_atomic_swap());
        let stg = conn.begin_atomic_swap(&res, 77, None).await.unwrap();
        assert!(stg.name.starts_with("__rcdc_s_77_"));
        conn.commit_atomic_swap(&res, &stg, None).await.unwrap();

        // 4. BatchSource plan_splits + read_split
        let splits = conn.plan_splits(&res, Some("id"), None, 2).await.unwrap();
        assert_eq!(splits.len(), 2);
        let collected = Arc::new(Mutex::new(Vec::<RowRecord>::new()));
        let c_ref = collected.clone();
        let mut cb: BatchCallback<'_> = Box::new(move |batch| {
            let c = c_ref.clone();
            Box::pin(async move {
                c.lock().await.extend(batch);
                Ok(())
            })
        });
        let read_n = conn
            .read_split(&res, &["id".into(), "amount".into()], &splits[0], 1, &mut cb)
            .await
            .unwrap();
        assert_eq!(read_n, 2);
        assert_eq!(collected.lock().await.len(), 2);

        // 5. StreamingSource capture_initial_anchor + run_stream
        let anchor = conn.capture_initial_anchor(&[res.clone()]).await.unwrap().unwrap();
        assert_eq!(anchor["dwd.orders"], "2026-12-07 10:00:00.000");

        let (stop_tx, stop_rx) = watch::channel(false);
        let seen_events = Arc::new(Mutex::new(0usize));
        let seen_c = seen_events.clone();
        let stop_tx_c = stop_tx.clone();
        let mut scb: StreamCallback<'_> = Box::new(move |msg| {
            let sc = seen_c.clone();
            let stx = stop_tx_c.clone();
            Box::pin(async move {
                if let StreamMessage::Change(_) = msg {
                    *sc.lock().await += 1;
                }
                if let StreamMessage::Heartbeat { .. } = msg {
                    let _ = stx.send(true);
                }
                Ok(())
            })
        });
        conn.run_stream(&[res], Some(anchor), &mut scb, stop_rx)
            .await
            .unwrap();
        assert_eq!(*seen_events.lock().await, 2);

        let g = state.lock().await;
        assert!(g
            .executed_sqls
            .iter()
            .any(|s| s.contains("EXCHANGE TABLES `dwd`.`orders` AND `dwd`.`__rcdc_s_77_orders`")));
        assert!(g
            .executed_sqls
            .iter()
            .any(|s| s.contains("ALTER TABLE `dwd`.`orders` DELETE WHERE `id` IN (10)")));
        assert_eq!(g.inserted_rows.len(), 1);
        assert_eq!(g.auth_seen[0], (Some("default".into()), Some("secret".into())));
    }
}
