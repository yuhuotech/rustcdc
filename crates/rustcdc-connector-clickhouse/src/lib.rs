use anyhow::{anyhow, Context, Result};
use async_trait::async_trait;
use chrono::Utc;
use flate2::write::GzEncoder;
use flate2::Compression;
use futures::StreamExt;
use reqwest::header::{CONTENT_ENCODING, CONTENT_TYPE};
use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value as JsonValue};
use std::collections::{BTreeMap, HashMap};
use std::io::Write;
use std::net::Ipv6Addr;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;
use tracing::{debug, info};
use url::Url;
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
    format!(
        "`{}`",
        name.replace('\\', "\\\\")
            .replace('`', "\\`")
            .replace('\0', "")
    )
}

pub fn escape_ch_string(val: &str) -> String {
    format!(
        "'{}'",
        val.replace('\\', "\\\\").replace('\'', "\\'")
    )
}

fn is_valid_decimal_literal(raw: &str) -> bool {
    let s = raw.trim();
    let rest = s
        .strip_prefix('+')
        .or_else(|| s.strip_prefix('-'))
        .unwrap_or(s);
    if rest.is_empty() {
        return false;
    }
    let mut dots = 0usize;
    let mut digits = 0usize;
    for b in rest.bytes() {
        if b.is_ascii_digit() {
            digits += 1;
        } else if b == b'.' {
            dots += 1;
            if dots > 1 {
                return false;
            }
        } else {
            return false;
        }
    }
    digits >= 1
}

fn encode_hex_lower(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

fn unwrap_ch_type(mut raw: &str) -> &str {
    loop {
        let trimmed = raw.trim();
        if let Some(inner) = trimmed
            .strip_prefix("Nullable(")
            .and_then(|s| s.strip_suffix(')'))
        {
            raw = inner;
            continue;
        }
        if let Some(inner) = trimmed
            .strip_prefix("LowCardinality(")
            .and_then(|s| s.strip_suffix(')'))
        {
            raw = inner;
            continue;
        }
        return trimmed;
    }
}

fn is_ch_signed_int64_or_smaller(raw: &str) -> bool {
    matches!(
        unwrap_ch_type(raw).to_ascii_lowercase().as_str(),
        "int8" | "int16" | "int32" | "int64"
    )
}

fn is_ch_unsigned_int64_or_smaller(raw: &str) -> bool {
    matches!(
        unwrap_ch_type(raw).to_ascii_lowercase().as_str(),
        "uint8" | "uint16" | "uint32" | "uint64"
    )
}

fn is_ch_integer_type(raw: &str) -> bool {
    matches!(
        unwrap_ch_type(raw).to_ascii_lowercase().as_str(),
        "int8"
            | "int16"
            | "int32"
            | "int64"
            | "int128"
            | "uint8"
            | "uint16"
            | "uint32"
            | "uint64"
            | "uint128"
    )
}

fn is_ch_decimal_type(raw: &str) -> bool {
    unwrap_ch_type(raw)
        .to_ascii_lowercase()
        .starts_with("decimal")
}

fn is_ch_numeric_type(raw: &str) -> bool {
    let base = unwrap_ch_type(raw).to_ascii_lowercase();
    matches!(
        base.as_str(),
        "int8"
            | "int16"
            | "int32"
            | "int64"
            | "int128"
            | "int256"
            | "uint8"
            | "uint16"
            | "uint32"
            | "uint64"
            | "uint128"
            | "uint256"
            | "float32"
            | "float64"
            | "bfloat16"
    ) || base.starts_with("decimal")
}

fn is_ch_string_type(raw: &str) -> bool {
    let base = unwrap_ch_type(raw).to_ascii_lowercase();
    base == "string" || base.starts_with("fixedstring")
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ChSplitNonNumericKind {
    StringLike,
    Uuid,
    Temporal,
}

fn classify_ch_non_numeric_split_type(raw: &str) -> Option<ChSplitNonNumericKind> {
    let base = unwrap_ch_type(raw).to_ascii_lowercase();
    if base == "string" || base.starts_with("fixedstring") {
        Some(ChSplitNonNumericKind::StringLike)
    } else if base == "uuid" {
        Some(ChSplitNonNumericKind::Uuid)
    } else if base == "date" || base == "date32" || base.starts_with("datetime") {
        Some(ChSplitNonNumericKind::Temporal)
    } else {
        None
    }
}

fn split_ch_sql_statements(sql: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut cur = String::new();
    let mut chars = sql.chars().peekable();
    let mut in_single = false;
    let mut in_double = false;
    let mut in_backtick = false;
    while let Some(ch) = chars.next() {
        if in_single {
            cur.push(ch);
            if ch == '\\' {
                if let Some(next) = chars.next() {
                    cur.push(next);
                }
            } else if ch == '\'' {
                if chars.peek() == Some(&'\'') {
                    cur.push(chars.next().unwrap());
                } else {
                    in_single = false;
                }
            }
            continue;
        }
        if in_double {
            cur.push(ch);
            if ch == '"' {
                if chars.peek() == Some(&'"') {
                    cur.push(chars.next().unwrap());
                } else {
                    in_double = false;
                }
            }
            continue;
        }
        if in_backtick {
            cur.push(ch);
            if ch == '`' {
                if chars.peek() == Some(&'`') {
                    cur.push(chars.next().unwrap());
                } else {
                    in_backtick = false;
                }
            }
            continue;
        }
        match ch {
            '\'' => {
                in_single = true;
                cur.push(ch);
            }
            '"' => {
                in_double = true;
                cur.push(ch);
            }
            '`' => {
                in_backtick = true;
                cur.push(ch);
            }
            '-' if chars.peek() == Some(&'-') => {
                cur.push(ch);
                cur.push(chars.next().unwrap());
                for c2 in chars.by_ref() {
                    cur.push(c2);
                    if c2 == '\n' {
                        break;
                    }
                }
            }
            '/' if chars.peek() == Some(&'*') => {
                cur.push(ch);
                cur.push(chars.next().unwrap());
                while let Some(c2) = chars.next() {
                    cur.push(c2);
                    if c2 == '*' && chars.peek() == Some(&'/') {
                        cur.push(chars.next().unwrap());
                        break;
                    }
                }
            }
            ';' => {
                let t = cur.trim();
                if !t.is_empty() {
                    out.push(t.to_string());
                }
                cur.clear();
            }
            _ => cur.push(ch),
        }
    }
    let t = cur.trim();
    if !t.is_empty() {
        out.push(t.to_string());
    }
    out
}

fn cell_to_ch_json(val: &CellValue, target_col_type: Option<&str>) -> JsonValue {
    let target_is_string = target_col_type.is_some_and(is_ch_string_type);
    match val {
        // Deterministic lowercase hex matches `format_ch_literal` in DELETE predicates
        // (JSONEachRow cannot encode arbitrary non-UTF-8 binary bytes directly).
        CellValue::Bytes(b) => JsonValue::String(encode_hex_lower(b)),
        CellValue::Json(v) if target_is_string => JsonValue::String(v.to_string()),
        CellValue::Array(_) | CellValue::Map(_) if target_is_string => {
            JsonValue::String(val.to_json_value().to_string())
        }
        other => other.to_json_value(),
    }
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
            if is_valid_decimal_literal(trimmed) {
                trimmed.to_string()
            } else {
                escape_ch_string(s)
            }
        }
        CellValue::String(s) => escape_ch_string(s),
        // Deterministic hex string matching `cell_to_ch_json` in JSONEachRow INSERT so DELETE matches inserted rows.
        CellValue::Bytes(b) => escape_ch_string(&encode_hex_lower(b)),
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

fn format_ch_watermark_literal(val: &str, is_numeric: bool) -> Result<String> {
    if is_numeric {
        let trimmed = val.trim();
        if is_valid_decimal_literal(trimmed) {
            Ok(trimmed.to_string())
        } else {
            Err(anyhow!(
                "invalid numeric ClickHouse watermark/cursor value: {:?}",
                val
            ))
        }
    } else {
        Ok(escape_ch_string(val))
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
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    column_types: BTreeMap<String, String>,
}

/// Pure-Rust ClickHouse connector over ClickHouse HTTP(S) interface (`JSONEachRow` + gzip).
#[derive(Clone)]
pub struct ClickhouseConnector {
    http: Client,
    ds: DataSourceSpec,
    base_url: Url,
    compress_insert: bool,
}

impl ClickhouseConnector {
    pub fn new(ds: &DataSourceSpec, adv: &EffectiveAdvancedParams) -> Result<Self> {
        let timeout = Duration::from_secs(adv.query_timeout_secs.clamp(10, 600));
        let http = Client::builder()
            .connect_timeout(Duration::from_secs(15))
            .timeout(timeout)
            .redirect(reqwest::redirect::Policy::none())
            .danger_accept_invalid_certs(!ds.verify_ssl)
            .build()
            .context("failed to build ClickHouse HTTP client")?;
        let scheme = match ds.protocol.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
            Some(p) if p.eq_ignore_ascii_case("https") => "https",
            Some(p) if p.eq_ignore_ascii_case("http") => "http",
            None if ds.verify_ssl => "https",
            _ => "http",
        };
        let port = ds.http_port.unwrap_or(if ds.port > 0 {
            ds.port
        } else {
            DEFAULT_CH_HTTP_PORT
        });
        let host = ds.host.trim();
        if host.is_empty() {
            return Err(anyhow!("ClickHouse host must not be empty"));
        }
        let host_fmt = if host.parse::<Ipv6Addr>().is_ok() {
            format!("[{}]", host)
        } else {
            host.to_string()
        };
        let base_url_str = format!("{}://{}:{}", scheme, host_fmt, port);
        let base_url = Url::parse(&base_url_str)
            .with_context(|| format!("invalid ClickHouse base URL: {}", base_url_str))?;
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
        let mut url = self.base_url.clone();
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

    async fn execute_sql_with_params(
        &self,
        sql: &str,
        extra_params: &[(&str, &str)],
    ) -> Result<String> {
        let resp = self
            .build_request(extra_params)
            .header(CONTENT_TYPE, "text/plain; charset=utf-8")
            .body(sql.to_string())
            .send()
            .await
            .with_context(|| format!("ClickHouse HTTP request failed: {}", self.base_url))?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            let preview: String = body.chars().take(400).collect();
            return Err(anyhow!(
                "ClickHouse HTTP error (status={}): {}",
                status.as_u16(),
                preview
            ));
        }
        let body = resp
            .text()
            .await
            .context("failed to read ClickHouse HTTP response body")?;
        Ok(body)
    }

    /// Executes a SQL statement (DDL, DML, or query) and returns raw response body text.
    pub async fn execute_sql(&self, sql: &str) -> Result<String> {
        self.execute_sql_with_params(sql, &[]).await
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
        let body = self
            .execute_sql_with_params(
                &full_sql,
                &[
                    ("output_format_json_quote_64bit_integers", "0"),
                    ("output_format_json_quote_decimals", "1"),
                ],
            )
            .await?;
        let mut rows = Vec::new();
        for line in body.lines() {
            if let Some(obj) = parse_ch_ndjson_line(line.as_bytes())? {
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

    async fn execute_sql_script(&self, script: &str) -> Result<()> {
        for stmt in split_ch_sql_statements(script) {
            self.execute_sql(&stmt).await?;
        }
        Ok(())
    }

    async fn insert_json_each_row(
        &self,
        res: &ResourceId,
        columns: &[String],
        rows: &[&RowRecord],
        target_schema: Option<&TableSchema>,
    ) -> Result<u64> {
        let col_types: Vec<Option<&str>> = columns
            .iter()
            .map(|c| {
                target_schema
                    .and_then(|s| s.column(c))
                    .map(|cs| cs.raw_column_type.as_str())
            })
            .collect();
        let mut ndjson = Vec::with_capacity(rows.len() * 128);
        for row in rows {
            let mut obj = Map::with_capacity(columns.len());
            for (col, col_ty) in columns.iter().zip(col_types.iter()) {
                let val = row
                    .get(col)
                    .map(|v| cell_to_ch_json(v, *col_ty))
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
            ("input_format_json_read_objects_as_strings", "1"),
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

fn parse_ch_ndjson_line(raw: &[u8]) -> Result<Option<Map<String, JsonValue>>> {
    let line = std::str::from_utf8(raw)
        .context("ClickHouse JSONEachRow line is not valid UTF-8")?
        .trim();
    if line.is_empty() {
        return Ok(None);
    }
    let val: JsonValue = serde_json::from_str(line)
        .with_context(|| format!("failed to parse ClickHouse JSONEachRow line: {}", line))?;
    match val {
        JsonValue::Object(obj) => Ok(Some(obj)),
        _ => Ok(None),
    }
}

fn coerce_ch_json_cell(val: JsonValue, raw_type: Option<&str>) -> CellValue {
    if let Some(rt) = raw_type {
        if is_ch_decimal_type(rt) {
            return match val {
                JsonValue::Null => CellValue::Null,
                JsonValue::String(s) => CellValue::Decimal(s),
                JsonValue::Number(n) => CellValue::Decimal(n.to_string()),
                other => CellValue::from_json_value(other),
            };
        }
        if let JsonValue::String(ref s) = val {
            if is_ch_signed_int64_or_smaller(rt) {
                if let Ok(i) = s.trim().parse::<i64>() {
                    return CellValue::Int(i);
                }
            } else if is_ch_unsigned_int64_or_smaller(rt) {
                if let Ok(u) = s.trim().parse::<u64>() {
                    return CellValue::UInt(u);
                }
            }
        }
    }
    CellValue::from_json_value(val)
}

fn json_row_to_record_with_types(
    obj: Map<String, JsonValue>,
    expected_cols: &[String],
    col_types: &BTreeMap<String, String>,
) -> RowRecord {
    if !expected_cols.is_empty() {
        let mut vals = Vec::with_capacity(expected_cols.len());
        for c in expected_cols {
            let raw_ty = col_types.get(c).map(String::as_str);
            let v = obj
                .get(c)
                .cloned()
                .map(|jv| coerce_ch_json_cell(jv, raw_ty))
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
        let raw_ty = col_types.get(&k).map(String::as_str);
        vals.push(coerce_ch_json_cell(v, raw_ty));
        cols.push(k);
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

fn parse_ch_json_i128(v: &JsonValue) -> Option<i128> {
    match v {
        JsonValue::Number(n) => n
            .as_i64()
            .map(i128::from)
            .or_else(|| n.as_u64().map(i128::from)),
        JsonValue::String(s) => s.trim().parse::<i128>().ok(),
        _ => None,
    }
}

fn parse_ch_json_u128(v: &JsonValue) -> Option<u128> {
    match v {
        JsonValue::Number(n) => n.as_u64().map(u128::from),
        JsonValue::String(s) => s.trim().parse::<u128>().ok(),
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
            "SELECT name, type, default_kind, default_expression, comment, is_in_primary_key, is_in_sorting_key \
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
            let default_kind = r
                .get("default_kind")
                .and_then(|v| v.as_str())
                .unwrap_or_default()
                .trim();
            // EPHEMERAL columns are write-only placeholders that cannot be selected from ClickHouse.
            if default_kind.eq_ignore_ascii_case("EPHEMERAL") {
                continue;
            }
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
            let nullable = raw_type.starts_with("Nullable(")
                || raw_type.starts_with("LowCardinality(Nullable(");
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
            col.is_generated = default_kind.eq_ignore_ascii_case("MATERIALIZED")
                || default_kind.eq_ignore_ascii_case("ALIAS");
            col.is_virtual_generated = default_kind.eq_ignore_ascii_case("ALIAS");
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
        rustcdc_schema::validate_create_table_overrides(opts)?;
        let db = self.resolve_database(resource);
        let on_cluster = self.on_cluster_clause();
        let mut ch_opts = opts.clone();
        ch_opts.target_engine = EngineType::Clickhouse;
        ch_opts.target_db = db.clone();
        ch_opts.target_table = resource.name.clone();
        let mut ddl = build_create_table_ddl(source_schema, &ch_opts).ddl;
        if ddl.trim().is_empty() {
            return Err(anyhow!(
                "ClickHouse 无法为目标表 {}.{} 生成非空建表 DDL",
                db,
                resource.name
            ));
        }
        let create_db = format!("CREATE DATABASE IF NOT EXISTS {}{}", escape_ch_ident(&db), on_cluster);
        self.execute_sql(&create_db).await?;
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
        let col_types: BTreeMap<String, String> = schema
            .as_ref()
            .map(|s| {
                s.columns
                    .iter()
                    .map(|c| (c.name.clone(), c.raw_column_type.clone()))
                    .collect()
            })
            .unwrap_or_default();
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
                    .map(|c| c.raw_column_type.clone())
                    .unwrap_or_default();
                let is_nullable = schema
                    .as_ref()
                    .and_then(|s| s.column(key_col))
                    .map(|c| c.nullable)
                    .unwrap_or(false);
                let is_numeric_col = is_ch_numeric_type(&col_raw_ty);
                let is_int_col = col_raw_ty.is_empty() || is_ch_integer_type(&col_raw_ty);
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
                        let min_i128 = if is_int_col {
                            r.get("min_v").and_then(parse_ch_json_i128)
                        } else {
                            None
                        };
                        let max_i128 = if is_int_col {
                            r.get("max_v").and_then(parse_ch_json_i128)
                        } else {
                            None
                        };
                        let min_u128 = if is_int_col {
                            r.get("min_v").and_then(parse_ch_json_u128)
                        } else {
                            None
                        };
                        let max_u128 = if is_int_col {
                            r.get("max_v").and_then(parse_ch_json_u128)
                        } else {
                            None
                        };
                        let cnt = r.get("cnt").and_then(parse_ch_json_u64).unwrap_or(0);
                        if let (Some(lo), Some(hi)) = (min_i128, max_i128) {
                            if cnt > 0 && hi > lo {
                                let diff = hi.abs_diff(lo);
                                let parts = (concurrency as u128).min(diff.saturating_add(1));
                                let step = if diff == u128::MAX {
                                    diff / parts
                                } else {
                                    (diff + 1).div_ceil(parts)
                                };
                                let mut splits =
                                    Vec::with_capacity(parts as usize + usize::from(is_nullable));
                                let mut cur = lo;
                                for idx in 0..parts {
                                    let end = if idx == parts - 1 {
                                        hi
                                    } else {
                                        cur.checked_add_unsigned(step.saturating_sub(1))
                                            .unwrap_or(hi)
                                            .min(hi)
                                    };
                                    let range_pred =
                                        format!("{k} >= {cur} AND {k} <= {end}", k = k_ident);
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
                                            column_types: col_types.clone(),
                                        })?,
                                        estimated_rows: Some((cnt / parts as u64).max(1)),
                                    });
                                    if end >= hi {
                                        break;
                                    }
                                    cur = end + 1;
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
                                            column_types: col_types.clone(),
                                        })?,
                                        estimated_rows: None,
                                    });
                                }
                                if !splits.is_empty() {
                                    return Ok(splits);
                                }
                            }
                        } else if let (Some(lo), Some(hi)) = (min_u128, max_u128) {
                            if cnt > 0 && hi > lo {
                                let diff = hi - lo;
                                let parts = (concurrency as u128).min(diff.saturating_add(1));
                                let step = if diff == u128::MAX {
                                    diff / parts
                                } else {
                                    (diff + 1).div_ceil(parts)
                                };
                                let mut splits =
                                    Vec::with_capacity(parts as usize + usize::from(is_nullable));
                                let mut cur = lo;
                                for idx in 0..parts {
                                    let end = if idx == parts - 1 {
                                        hi
                                    } else {
                                        cur.saturating_add(step.saturating_sub(1)).min(hi)
                                    };
                                    let range_pred =
                                        format!("{k} >= {cur} AND {k} <= {end}", k = k_ident);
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
                                            column_types: col_types.clone(),
                                        })?,
                                        estimated_rows: Some((cnt / parts as u64).max(1)),
                                    });
                                    if end >= hi {
                                        break;
                                    }
                                    cur = end + 1;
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
                                            column_types: col_types.clone(),
                                        })?,
                                        estimated_rows: None,
                                    });
                                }
                                if !splits.is_empty() {
                                    return Ok(splits);
                                }
                            }
                        } else if cnt > 0 && !is_numeric_col {
                            // Whitelist only String/FixedString, UUID (via toString), and Date/DateTime split keys
                            if let Some(kind) = classify_ch_non_numeric_split_type(&col_raw_ty) {
                                let min_s = r.get("min_v").and_then(|v| v.as_str()).filter(|s| !s.is_empty());
                                let max_s = r.get("max_v").and_then(|v| v.as_str()).filter(|s| !s.is_empty());
                                if let (Some(lo_s), Some(hi_s)) = (min_s, max_s) {
                                    let ranges_res = match kind {
                                        ChSplitNonNumericKind::Temporal => {
                                            rustcdc_connector_api::split_util::split_timestamp_range(
                                                lo_s,
                                                hi_s,
                                                concurrency.clamp(1, 256) as usize,
                                            )
                                        }
                                        ChSplitNonNumericKind::StringLike
                                        | ChSplitNonNumericKind::Uuid => {
                                            rustcdc_connector_api::split_util::split_ascii_string_range(
                                                lo_s,
                                                hi_s,
                                                concurrency.clamp(1, 256) as usize,
                                            )
                                        }
                                    };
                                    let pred_lhs = match kind {
                                        ChSplitNonNumericKind::Uuid => {
                                            format!("toString({})", k_ident)
                                        }
                                        _ => k_ident.clone(),
                                    };
                                    if let Ok(ranges) = ranges_res {
                                        if ranges.len() > 1 {
                                            let n_parts = ranges.len() as u64;
                                            let mut splits = Vec::with_capacity(
                                                ranges.len() + usize::from(is_nullable),
                                            );
                                            for (idx, (r_lo, r_hi, is_last)) in
                                                ranges.into_iter().enumerate()
                                            {
                                                let op = if is_last { "<=" } else { "<" };
                                                let range_pred = format!(
                                                    "{k} >= {lo} AND {k} {op} {hi}",
                                                    k = pred_lhs,
                                                    lo = escape_ch_string(&r_lo),
                                                    op = op,
                                                    hi = escape_ch_string(&r_hi),
                                                );
                                                let combined = match base_filter {
                                                    Some(f) => {
                                                        format!("({}) AND ({})", f, range_pred)
                                                    }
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
                                                        column_types: col_types.clone(),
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
                                                    description: format!(
                                                        "ClickHouse {} IS NULL",
                                                        key_col
                                                    ),
                                                    spec: serde_json::to_value(ChSplitSpec {
                                                        where_clause: Some(combined),
                                                        column_types: col_types.clone(),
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
                column_types: col_types,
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
        let spec: ChSplitSpec = serde_json::from_value(split.spec.clone()).unwrap_or(ChSplitSpec {
            where_clause: None,
            column_types: BTreeMap::new(),
        });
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
        let resp = self
            .build_request(&[
                ("output_format_json_quote_64bit_integers", "0"),
                ("output_format_json_quote_decimals", "1"),
            ])
            .header(CONTENT_TYPE, "text/plain; charset=utf-8")
            .body(sql)
            .send()
            .await
            .with_context(|| format!("ClickHouse HTTP request failed: {}", self.base_url))?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            let preview: String = body.chars().take(400).collect();
            return Err(anyhow!(
                "ClickHouse HTTP error (status={}): {}",
                status.as_u16(),
                preview
            ));
        }

        let chunk_sz = batch_size.max(1);
        let mut total = 0u64;
        let mut buf = Vec::with_capacity(chunk_sz);
        let mut line_buf: Vec<u8> = Vec::new();
        let mut stream = resp.bytes_stream();

        while let Some(chunk_res) = stream.next().await {
            let chunk =
                chunk_res.context("failed while streaming ClickHouse JSONEachRow response")?;
            let mut slice = chunk.as_ref();
            while let Some(nl_pos) = slice.iter().position(|&b| b == b'\n') {
                line_buf.extend_from_slice(&slice[..nl_pos]);
                slice = &slice[nl_pos + 1..];
                if let Some(obj) = parse_ch_ndjson_line(&line_buf)? {
                    buf.push(json_row_to_record_with_types(
                        obj,
                        columns,
                        &spec.column_types,
                    ));
                    total += 1;
                    if buf.len() >= chunk_sz {
                        let batch = std::mem::replace(&mut buf, Vec::with_capacity(chunk_sz));
                        on_batch(batch).await?;
                    }
                }
                line_buf.clear();
            }
            if !slice.is_empty() {
                line_buf.extend_from_slice(slice);
            }
        }
        if !line_buf.is_empty() {
            if let Some(obj) = parse_ch_ndjson_line(&line_buf)? {
                buf.push(json_row_to_record_with_types(
                    obj,
                    columns,
                    &spec.column_types,
                ));
                total += 1;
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
            self.execute_sql_script(sql).await?;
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
                    let mut t_pos = 0usize;
                    while t_pos < tombstones.len() {
                        let run_cols = &tombstones[t_pos].columns;
                        let t_start = t_pos;
                        while t_pos < tombstones.len() && tombstones[t_pos].columns == *run_cols {
                            t_pos += 1;
                        }
                        let refs: Vec<&RowRecord> = tombstones[t_start..t_pos].iter().collect();
                        bytes_written += self
                            .insert_json_each_row(resource, run_cols, &refs, eff_schema)
                            .await?;
                        written += refs.len() as u64;
                    }
                } else if !pks.is_empty() {
                    let on_cluster = self.on_cluster_clause();
                    for chunk in del_run.chunks(DEFAULT_DELETE_CHUNK) {
                        let pred = if pks.len() == 1 {
                            let pk = &pks[0];
                            let mut vals: Vec<String> = Vec::new();
                            let mut has_null = false;
                            for (_, r) in chunk {
                                match r.get(pk) {
                                    None | Some(CellValue::Null) => has_null = true,
                                    Some(val) => vals.push(format_ch_literal(val)),
                                }
                            }
                            match (vals.is_empty(), has_null) {
                                (true, false) => continue,
                                (true, true) => format!("{} IS NULL", escape_ch_ident(pk)),
                                (false, false) => {
                                    format!("{} IN ({})", escape_ch_ident(pk), vals.join(", "))
                                }
                                (false, true) => format!(
                                    "({k} IN ({v}) OR {k} IS NULL)",
                                    k = escape_ch_ident(pk),
                                    v = vals.join(", ")
                                ),
                            }
                        } else {
                            let conds: Vec<String> = chunk
                                .iter()
                                .map(|(_, r)| {
                                    let parts: Vec<String> = pks
                                        .iter()
                                        .map(|pk| match r.get(pk) {
                                            None | Some(CellValue::Null) => {
                                                format!("{} IS NULL", escape_ch_ident(pk))
                                            }
                                            Some(val) => format!(
                                                "{} = {}",
                                                escape_ch_ident(pk),
                                                format_ch_literal(val)
                                            ),
                                        })
                                        .collect();
                                    format!("({})", parts.join(" AND "))
                                })
                                .collect();
                            conds.join(" OR ")
                        };
                        let del_sql = format!(
                            "ALTER TABLE {}{} DELETE WHERE {} SETTINGS mutations_sync = 1",
                            self.fq_table(resource),
                            on_cluster,
                            pred
                        );
                        self.execute_sql(&del_sql).await?;
                        written += chunk.len() as u64;
                    }
                } else {
                    return Err(anyhow!(
                        "ClickHouse DELETE on {} requires primary key columns or `soft_delete_column` in {:?} mode",
                        self.fq_table(resource),
                        mode
                    ));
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
            let writable_cols: Vec<String> = if let Some(ts) = eff_schema {
                run_cols
                    .iter()
                    .filter(|c| !ts.column(c).is_some_and(|col| col.is_generated))
                    .cloned()
                    .collect()
            } else {
                run_cols.clone()
            };
            if writable_cols.is_empty() {
                continue;
            }
            bytes_written += self
                .insert_json_each_row(resource, &writable_cols, &refs, eff_schema)
                .await?;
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
            self.execute_sql_script(sql).await?;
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
            self.execute_sql_script(sql).await?;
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
            self.execute_sql_script(sql).await?;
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

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(untagged)]
enum ChStreamCursor {
    CompositeMulti {
        wm: String,
        pks: Vec<String>,
    },
    Composite {
        wm: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        pk: Option<String>,
    },
    WatermarkOnly(String),
}

impl ChStreamCursor {
    fn wm(&self) -> &str {
        match self {
            Self::CompositeMulti { wm, .. }
            | Self::Composite { wm, .. }
            | Self::WatermarkOnly(wm) => wm.as_str(),
        }
    }

    fn pk_values(&self) -> Vec<&str> {
        match self {
            Self::CompositeMulti { pks, .. } => pks.iter().map(String::as_str).collect(),
            Self::Composite { pk: Some(p), .. } => vec![p.as_str()],
            Self::Composite { pk: None, .. } | Self::WatermarkOnly(_) => Vec::new(),
        }
    }
}

struct ChStreamTableMeta {
    wm_is_numeric: bool,
    tie_pks: Vec<(String, bool)>,
    column_types: BTreeMap<String, String>,
}

fn json_cell_to_cursor_str(v: &JsonValue) -> Option<String> {
    let s = match v {
        JsonValue::String(s) => s.clone(),
        JsonValue::Null => return None,
        other => other.to_string(),
    };
    if s.is_empty() {
        None
    } else {
        Some(s)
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
        let mut watermarks: BTreeMap<String, ChStreamCursor> = initial_offset
            .and_then(|v| serde_json::from_value(v).ok())
            .unwrap_or_default();

        // Introspect watermark & tie-breaker PK types once at startup per resource
        let mut table_metas: HashMap<String, ChStreamTableMeta> = HashMap::with_capacity(resources.len());
        for res in resources {
            let schema = self.introspect_schema(res).await.ok();
            let wm_is_numeric = schema
                .as_ref()
                .and_then(|s| s.column(&wm_col))
                .map(|c| is_ch_numeric_type(&c.raw_column_type))
                .unwrap_or(false);
            let tie_pks: Vec<(String, bool)> = schema
                .as_ref()
                .map(|s| {
                    s.primary_keys
                        .iter()
                        .filter(|pk| !pk.eq_ignore_ascii_case(&wm_col))
                        .map(|pk| {
                            let pk_num = s
                                .column(pk)
                                .map(|c| is_ch_numeric_type(&c.raw_column_type))
                                .unwrap_or(false);
                            (pk.clone(), pk_num)
                        })
                        .collect()
                })
                .unwrap_or_default();
            let column_types = schema
                .as_ref()
                .map(|s| {
                    s.columns
                        .iter()
                        .map(|c| (c.name.clone(), c.raw_column_type.clone()))
                        .collect()
                })
                .unwrap_or_default();
            table_metas.insert(
                res.canonical_key(),
                ChStreamTableMeta {
                    wm_is_numeric,
                    tie_pks,
                    column_types,
                },
            );
        }

        // Fallback boundary dedup & offset state for tables without a PK tie-breaker
        // Bounded per table so a giant single-watermark burst can never OOM the worker.
        const MAX_NO_PK_SEEN_ENTRIES: usize = 50_000;
        let mut no_pk_seen: HashMap<String, (String, HashMap<String, usize>)> = HashMap::new();
        let mut no_pk_same_wm_offset: HashMap<String, usize> = HashMap::new();

        const PAGE_LIMIT: usize = 5_000;
        while !*stop_rx.borrow() {
            let mut hit_limit = false;
            for res in resources {
                if *stop_rx.borrow() {
                    break;
                }
                let key = res.canonical_key();
                let meta = table_metas.get(&key);
                let wm_is_numeric = meta.is_some_and(|m| m.wm_is_numeric);
                let empty_pks: Vec<(String, bool)> = Vec::new();
                let tie_pks = meta.map(|m| m.tie_pks.as_slice()).unwrap_or(&empty_pks);
                let has_tie_pk = !tie_pks.is_empty();
                let empty_types = BTreeMap::new();
                let col_types = meta.map(|m| &m.column_types).unwrap_or(&empty_types);

                let wm_id = escape_ch_ident(&wm_col);
                let prev_cursor = watermarks.get(&key).cloned();

                let (where_sql, order_sql, offset_sql) = match (&prev_cursor, has_tie_pk) {
                    (Some(cur), true) => {
                        let wm_lit = format_ch_watermark_literal(cur.wm(), wm_is_numeric)?;
                        let prev_pk_vals = cur.pk_values();
                        let pk_idents: Vec<String> =
                            tie_pks.iter().map(|(c, _)| escape_ch_ident(c)).collect();
                        let where_clause = if prev_pk_vals.len() == tie_pks.len() {
                            let mut lhs = vec![wm_id.clone()];
                            lhs.extend(pk_idents.iter().cloned());
                            let mut rhs = vec![wm_lit];
                            for ((_, pk_num), val) in tie_pks.iter().zip(prev_pk_vals.iter()) {
                                rhs.push(format_ch_watermark_literal(val, *pk_num)?);
                            }
                            format!("WHERE ({}) > ({})", lhs.join(", "), rhs.join(", "))
                        } else {
                            format!("WHERE {wm} > {wm_lit}", wm = wm_id, wm_lit = wm_lit)
                        };
                        let mut order_parts = vec![format!("{} ASC", wm_id)];
                        for pid in &pk_idents {
                            order_parts.push(format!("{} ASC", pid));
                        }
                        (where_clause, format!("ORDER BY {}", order_parts.join(", ")), String::new())
                    }
                    (None, true) => {
                        let mut order_parts = vec![format!("{} ASC", wm_id)];
                        for (c, _) in tie_pks {
                            order_parts.push(format!("{} ASC", escape_ch_ident(c)));
                        }
                        (
                            format!("WHERE {} IS NOT NULL", wm_id),
                            format!("ORDER BY {}", order_parts.join(", ")),
                            String::new(),
                        )
                    }
                    (Some(cur), false) => {
                        let wm_lit = format_ch_watermark_literal(cur.wm(), wm_is_numeric)?;
                        let off = no_pk_same_wm_offset.get(&key).copied().unwrap_or(0);
                        let off_sql = if off > 0 {
                            format!(" OFFSET {}", off)
                        } else {
                            String::new()
                        };
                        (
                            format!("WHERE {wm} >= {wm_lit}", wm = wm_id, wm_lit = wm_lit),
                            format!("ORDER BY {} ASC", wm_id),
                            off_sql,
                        )
                    }
                    (None, false) => (
                        format!("WHERE {} IS NOT NULL", wm_id),
                        format!("ORDER BY {} ASC", wm_id),
                        String::new(),
                    ),
                };

                let sql = format!(
                    "SELECT * FROM {} {} {} LIMIT {}{}",
                    self.fq_table(res),
                    where_sql,
                    order_sql,
                    PAGE_LIMIT,
                    offset_sql
                );
                let rows = self.query_json_rows(&sql).await?;
                let fetched_len = rows.len();
                if fetched_len >= PAGE_LIMIT {
                    hit_limit = true;
                }

                let mut latest_wm: Option<String> = None;
                let mut latest_pks: Option<Vec<String>> = None;
                let mut emitted_any = false;
                let now_ms = Utc::now().timestamp_millis();
                let used_no_pk_offset =
                    !has_tie_pk && no_pk_same_wm_offset.get(&key).copied().unwrap_or(0) > 0;
                let mut page_boundary_counts: Option<(String, HashMap<String, usize>)> = None;

                for obj in rows {
                    let row_wm = obj.get(&wm_col).and_then(json_cell_to_cursor_str);
                    if !has_tie_pk {
                        if let Some(ref wm_val) = row_wm {
                            let fp = serde_json::to_string(&obj).unwrap_or_default();
                            let entry = match page_boundary_counts {
                                Some((ref mut cur_wm, ref mut counts)) if cur_wm == wm_val => {
                                    counts
                                }
                                _ => {
                                    page_boundary_counts = Some((wm_val.clone(), HashMap::new()));
                                    &mut page_boundary_counts.as_mut().unwrap().1
                                }
                            };
                            let seen_in_page = entry.entry(fp.clone()).or_insert(0);
                            *seen_in_page += 1;
                            if !used_no_pk_offset {
                                if let Some((prev_wm, prev_counts)) = no_pk_seen.get(&key) {
                                    if prev_wm == wm_val
                                        && *seen_in_page <= prev_counts.get(&fp).copied().unwrap_or(0)
                                    {
                                        latest_wm = Some(wm_val.clone());
                                        continue;
                                    }
                                }
                            }
                        }
                    }

                    if let Some(wm_val) = row_wm {
                        latest_wm = Some(wm_val);
                        if has_tie_pk {
                            let vals: Option<Vec<String>> = tie_pks
                                .iter()
                                .map(|(pk_col, _)| obj.get(pk_col).and_then(json_cell_to_cursor_str))
                                .collect();
                            latest_pks = vals;
                        }
                    }

                    let rec = json_row_to_record_with_types(obj, &[], col_types);
                    emitted_any = true;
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

                if !has_tie_pk {
                    let tail_wm_rows: usize = page_boundary_counts
                        .as_ref()
                        .map(|(_, counts)| counts.values().sum())
                        .unwrap_or(0);
                    if let Some((b_wm, b_counts)) = page_boundary_counts {
                        match no_pk_seen.get_mut(&key) {
                            Some((prev_wm, prev_counts)) if *prev_wm == b_wm => {
                                if used_no_pk_offset {
                                    for (fp, cnt) in b_counts {
                                        if prev_counts.len() < MAX_NO_PK_SEEN_ENTRIES
                                            || prev_counts.contains_key(&fp)
                                        {
                                            *prev_counts.entry(fp).or_insert(0) += cnt;
                                        }
                                    }
                                } else {
                                    for (fp, cnt) in b_counts {
                                        if prev_counts.len() < MAX_NO_PK_SEEN_ENTRIES
                                            || prev_counts.contains_key(&fp)
                                        {
                                            let slot = prev_counts.entry(fp).or_insert(0);
                                            if cnt > *slot {
                                                *slot = cnt;
                                            }
                                        }
                                    }
                                }
                            }
                            _ => {
                                let capped: HashMap<String, usize> = b_counts
                                    .into_iter()
                                    .take(MAX_NO_PK_SEEN_ENTRIES)
                                    .collect();
                                no_pk_seen.insert(key.clone(), (b_wm, capped));
                            }
                        }
                    }
                    let prev_wm = prev_cursor.as_ref().map(ChStreamCursor::wm);
                    if fetched_len > 0 && latest_wm.as_deref() == prev_wm {
                        if used_no_pk_offset || fetched_len >= PAGE_LIMIT {
                            // Advance offset by all tail rows at this watermark (including partial final pages
                            // once offset pagination started) so rows are never infinitely re-emitted.
                            *no_pk_same_wm_offset.entry(key.clone()).or_insert(0) +=
                                tail_wm_rows.max(fetched_len);
                        }
                    } else if fetched_len >= PAGE_LIMIT && tail_wm_rows > 0 {
                        // Overflowed PAGE_LIMIT on a brand-new watermark; resume directly past the tail rows.
                        no_pk_same_wm_offset.insert(key.clone(), tail_wm_rows);
                    } else if latest_wm.is_some() && latest_wm.as_deref() != prev_wm {
                        no_pk_same_wm_offset.remove(&key);
                    }
                }

                if let Some(wm) = latest_wm {
                    let new_cursor = match latest_pks {
                        Some(pks) if pks.len() == 1 => ChStreamCursor::Composite {
                            wm,
                            pk: pks.into_iter().next(),
                        },
                        Some(pks) if pks.len() > 1 => ChStreamCursor::CompositeMulti { wm, pks },
                        _ => ChStreamCursor::WatermarkOnly(wm),
                    };
                    let changed = match watermarks.get(&key) {
                        Some(old) => {
                            old.wm() != new_cursor.wm() || old.pk_values() != new_cursor.pk_values()
                        }
                        None => true,
                    };
                    if changed || emitted_any {
                        watermarks.insert(key, new_cursor);
                        on_message(StreamMessage::Offset(serde_json::to_value(&watermarks)?))
                            .await?;
                    }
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
        let anchor = conn
            .capture_initial_anchor(std::slice::from_ref(&res))
            .await
            .unwrap()
            .unwrap();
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

    #[test]
    fn ch1_ch6_escaping_decimal_validation_bytes_and_url_checks() {
        // CH-1: escape_ch_ident escapes backslashes, backticks, and strips NUL bytes
        assert_eq!(escape_ch_ident("normal_col"), "`normal_col`");
        assert_eq!(escape_ch_ident("a\\b`c\0d"), "`a\\\\b\\`cd`");

        // CH-6: strict decimal literal validation
        assert_eq!(format_ch_literal(&CellValue::Decimal("123.45".into())), "123.45");
        assert_eq!(format_ch_literal(&CellValue::Decimal("-0.5".into())), "-0.5");
        assert_eq!(format_ch_literal(&CellValue::Decimal("+42".into())), "+42");
        assert_eq!(format_ch_literal(&CellValue::Decimal("--".into())), "'--'");
        assert_eq!(format_ch_literal(&CellValue::Decimal(".".into())), "'.'");
        assert_eq!(format_ch_literal(&CellValue::Decimal("-.".into())), "'-.'");
        assert_eq!(format_ch_literal(&CellValue::Decimal("1..2".into())), "'1..2'");
        assert_eq!(format_ch_literal(&CellValue::Decimal("1-2".into())), "'1-2'");
        assert_eq!(
            format_ch_literal(&CellValue::Decimal("1; DROP TABLE x".into())),
            "'1; DROP TABLE x'"
        );

        // CH-6: deterministic hex Bytes encoding aligned between JSONEachRow INSERT and DELETE
        assert_eq!(
            format_ch_literal(&CellValue::Bytes(vec![0xff, 0x00, 0xab])),
            "'ff00ab'"
        );
        assert_eq!(
            cell_to_ch_json(&CellValue::Bytes(vec![0xff, 0x00, 0xab]), Some("String")),
            JsonValue::String("ff00ab".into())
        );
        assert_eq!(
            cell_to_ch_json(
                &CellValue::Json(serde_json::json!({"a": 1})),
                Some("Nullable(String)")
            ),
            JsonValue::String("{\"a\":1}".into())
        );
        assert_eq!(
            classify_ch_non_numeric_split_type("UUID"),
            Some(ChSplitNonNumericKind::Uuid)
        );
        assert_eq!(classify_ch_non_numeric_split_type("Array(String)"), None);
        assert_eq!(
            split_ch_sql_statements("SET x = 'a;b'; OPTIMIZE TABLE t;"),
            vec!["SET x = 'a;b'".to_string(), "OPTIMIZE TABLE t".to_string()]
        );

        // verify_ssl=true with protocol=None defaults to https
        let mut https_ds = DataSourceSpec {
            id: 2,
            name: "ch_tls".into(),
            engine_type: EngineType::Clickhouse,
            host: "ch.example.com".into(),
            port: 8443,
            http_port: None,
            username: String::new(),
            password: String::new(),
            database: "default".into(),
            protocol: None,
            verify_ssl: true,
            extra_config: BTreeMap::new(),
        };
        let https_conn =
            ClickhouseConnector::new(&https_ds, &EffectiveAdvancedParams::default()).unwrap();
        assert_eq!(https_conn.base_url.scheme(), "https");
        https_ds.verify_ssl = false;
        let http_conn =
            ClickhouseConnector::new(&https_ds, &EffectiveAdvancedParams::default()).unwrap();
        assert_eq!(http_conn.base_url.scheme(), "http");

        // CH-6: URL validation & strict IPv6 bracketing
        let make_ds = |host: &str| DataSourceSpec {
            id: 1,
            name: "ch".into(),
            engine_type: EngineType::Clickhouse,
            host: host.into(),
            port: 8123,
            http_port: None,
            username: String::new(),
            password: String::new(),
            database: "default".into(),
            protocol: Some("http".into()),
            verify_ssl: false,
            extra_config: BTreeMap::new(),
        };
        assert!(ClickhouseConnector::new(&make_ds(""), &EffectiveAdvancedParams::default()).is_err());
        assert!(
            ClickhouseConnector::new(&make_ds("bad host name"), &EffectiveAdvancedParams::default())
                .is_err()
        );
        let v6 = ClickhouseConnector::new(&make_ds("::1"), &EffectiveAdvancedParams::default())
            .unwrap();
        assert_eq!(v6.base_url.as_str(), "http://[::1]:8123/");
        // Non-IPv6 string containing ':' must NOT be bracketed as IPv6 (Url::parse rejects double port)
        assert!(ClickhouseConnector::new(
            &make_ds("example.com:9000"),
            &EffectiveAdvancedParams::default()
        )
        .is_err());
    }

    #[tokio::test]
    async fn ch2_propagates_2xx_body_error_and_streams_read_split_chunks() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        // 1. Truncated 200 OK body must return Err instead of Ok("")
        let bad_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let bad_port = bad_listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            if let Ok((mut sock, _)) = bad_listener.accept().await {
                let mut buf = [0u8; 4096];
                let _ = sock.read(&mut buf).await;
                let _ = sock
                    .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 200\r\nConnection: close\r\n\r\ntruncated")
                    .await;
            }
        });
        let ds_bad = DataSourceSpec {
            id: 201,
            name: "ch_trunc".into(),
            engine_type: EngineType::Clickhouse,
            host: "127.0.0.1".into(),
            port: bad_port,
            http_port: Some(bad_port),
            username: String::new(),
            password: String::new(),
            database: "default".into(),
            protocol: Some("http".into()),
            verify_ssl: false,
            extra_config: BTreeMap::new(),
        };
        let conn_bad =
            ClickhouseConnector::new(&ds_bad, &EffectiveAdvancedParams::default()).unwrap();
        assert!(conn_bad.execute_sql("SELECT 1").await.is_err());

        // 2. Streaming chunked response split mid-UTF8 & mid-line emits batches incrementally
        let stream_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let stream_port = stream_listener.local_addr().unwrap().port();
        let seen_quote_param = Arc::new(Mutex::new(false));
        let seen_qp_srv = seen_quote_param.clone();
        tokio::spawn(async move {
            if let Ok((mut sock, _)) = stream_listener.accept().await {
                let mut buf = [0u8; 4096];
                let n = sock.read(&mut buf).await.unwrap_or(0);
                let req = String::from_utf8_lossy(&buf[..n]);
                if req.contains("output_format_json_quote_64bit_integers=0") {
                    *seen_qp_srv.lock().await = true;
                }
                let _ = sock
                    .write_all(
                        b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n",
                    )
                    .await;
                // Split a multi-byte UTF-8 line across chunks plus quoted Int64 coercion
                let payload = concat!(
                    "{\"id\":\"9007199254740993\",\"name\":\"中文第一行\"}\n",
                    "{\"id\":2,\"name\":\"第二行\"}\n",
                    "{\"id\":3,\"name\":\"第三行\"}"
                )
                .as_bytes();
                for part in payload.chunks(17) {
                    let hdr = format!("{:x}\r\n", part.len());
                    let _ = sock.write_all(hdr.as_bytes()).await;
                    let _ = sock.write_all(part).await;
                    let _ = sock.write_all(b"\r\n").await;
                    let _ = sock.flush().await;
                }
                let _ = sock.write_all(b"0\r\n\r\n").await;
            }
        });
        let ds_stream = DataSourceSpec {
            id: 202,
            name: "ch_stream".into(),
            engine_type: EngineType::Clickhouse,
            host: "127.0.0.1".into(),
            port: stream_port,
            http_port: Some(stream_port),
            username: String::new(),
            password: String::new(),
            database: "dwd".into(),
            protocol: Some("http".into()),
            verify_ssl: false,
            extra_config: BTreeMap::new(),
        };
        let conn_stream =
            ClickhouseConnector::new(&ds_stream, &EffectiveAdvancedParams::default()).unwrap();
        let mut col_types = BTreeMap::new();
        col_types.insert("id".into(), "Int64".into());
        let split = SplitPlan {
            split_id: 0,
            description: "stream".into(),
            spec: serde_json::to_value(ChSplitSpec {
                where_clause: None,
                column_types: col_types,
            })
            .unwrap(),
            estimated_rows: None,
        };
        let batch_sizes = Arc::new(Mutex::new(Vec::<usize>::new()));
        let rows_out = Arc::new(Mutex::new(Vec::<RowRecord>::new()));
        let bs_c = batch_sizes.clone();
        let ro_c = rows_out.clone();
        let mut cb: BatchCallback<'_> = Box::new(move |batch| {
            let bs = bs_c.clone();
            let ro = ro_c.clone();
            Box::pin(async move {
                bs.lock().await.push(batch.len());
                ro.lock().await.extend(batch);
                Ok(())
            })
        });
        let n = conn_stream
            .read_split(
                &ResourceId::new("dwd", "t"),
                &["id".into(), "name".into()],
                &split,
                2,
                &mut cb,
            )
            .await
            .unwrap();
        assert_eq!(n, 3);
        assert_eq!(*batch_sizes.lock().await, vec![2, 1]);
        assert!(*seen_quote_param.lock().await);
        let rows = rows_out.lock().await;
        assert_eq!(rows[0].get("id"), Some(&CellValue::Int(9_007_199_254_740_993)));
        assert_eq!(rows[0].get("name"), Some(&CellValue::String("中文第一行".into())));
        assert_eq!(rows[2].get("name"), Some(&CellValue::String("第三行".into())));
    }

    #[tokio::test]
    async fn ch1_ch3_ch5_ch6_uint64_decimal_splits_lowcard_nullable_and_delete_fixes() {
        #[derive(Default)]
        struct St {
            sqls: Vec<String>,
            inserts: Vec<(String, Vec<JsonValue>)>,
            quote_param_hits: usize,
        }

        async fn handler(
            State(st): State<Arc<Mutex<St>>>,
            Query(params): Query<HashMap<String, String>>,
            body: Bytes,
        ) -> (StatusCode, String) {
            let body_str = String::from_utf8_lossy(&body).to_string();
            let query = params.get("query").cloned().unwrap_or_else(|| body_str.clone());
            let mut g = st.lock().await;
            if params.get("output_format_json_quote_64bit_integers").map(String::as_str) == Some("0")
            {
                g.quote_param_hits += 1;
            }
            g.sqls.push(query.clone());
            let upper = query.trim().to_ascii_uppercase();
            if upper.contains("FROM SYSTEM.COLUMNS") && upper.contains("'T_UINT'") {
                return (
                    StatusCode::OK,
                    concat!(
                        "{\"name\":\"uid\",\"type\":\"UInt64\",\"default_expression\":\"\",\"comment\":\"\",\"is_in_primary_key\":1,\"is_in_sorting_key\":1}\n",
                        "{\"name\":\"tag\",\"type\":\"LowCardinality(Nullable(String))\",\"default_expression\":\"\",\"comment\":\"\",\"is_in_primary_key\":0,\"is_in_sorting_key\":0}\n",
                        "{\"name\":\"price\",\"type\":\"Decimal(18, 2)\",\"default_expression\":\"\",\"comment\":\"\",\"is_in_primary_key\":0,\"is_in_sorting_key\":0}\n",
                        "{\"name\":\"code\",\"type\":\"String\",\"default_expression\":\"\",\"comment\":\"\",\"is_in_primary_key\":0,\"is_in_sorting_key\":0}\n"
                    )
                    .into(),
                );
            }
            if upper.contains("MIN(`UID`)") {
                let lo = u64::MAX - 99;
                let hi = u64::MAX;
                return (
                    StatusCode::OK,
                    format!("{{\"min_v\":{},\"max_v\":{},\"cnt\":100}}\n", lo, hi),
                );
            }
            if upper.contains("MIN(`PRICE`)") {
                return (
                    StatusCode::OK,
                    "{\"min_v\":\"10.50\",\"max_v\":\"99.50\",\"cnt\":10}\n".into(),
                );
            }
            if upper.contains("MIN(`CODE`)") {
                return (
                    StatusCode::OK,
                    "{\"min_v\":\"a\\\\'0\",\"max_v\":\"z\\\\'9\",\"cnt\":10}\n".into(),
                );
            }
            if upper.contains("SELECT COUNT() AS CNT") {
                return (StatusCode::OK, "{\"cnt\":10}\n".into());
            }
            if upper.starts_with("INSERT INTO ") {
                let rows = body_str
                    .lines()
                    .filter(|l| !l.trim().is_empty())
                    .filter_map(|l| serde_json::from_str::<JsonValue>(l).ok())
                    .collect();
                g.inserts.push((query, rows));
                return (StatusCode::OK, String::new());
            }
            (StatusCode::OK, String::new())
        }

        let st = Arc::new(Mutex::new(St::default()));
        let app = Router::new().route("/", post(handler)).with_state(st.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let mut extra = BTreeMap::new();
        extra.insert("compress".into(), serde_json::json!(false));
        extra.insert("cluster_name".into(), serde_json::json!("prod_cluster"));
        let ds = DataSourceSpec {
            id: 203,
            name: "ch_fixes".into(),
            engine_type: EngineType::Clickhouse,
            host: "127.0.0.1".into(),
            port: addr.port(),
            http_port: Some(addr.port()),
            username: String::new(),
            password: String::new(),
            database: "dwd".into(),
            protocol: Some("http".into()),
            verify_ssl: false,
            extra_config: extra.clone(),
        };
        let conn = ClickhouseConnector::new(&ds, &EffectiveAdvancedParams::default()).unwrap();
        let res = ResourceId::new("dwd", "t_uint");

        // CH-6: LowCardinality(Nullable(String)) detected as nullable
        let schema = conn.introspect_schema(&res).await.unwrap();
        assert!(schema.column("tag").unwrap().nullable);
        assert!(!schema.column("uid").unwrap().nullable);

        // CH-3: UInt64 > i64::MAX splits numerically without overflow
        let u_splits = conn.plan_splits(&res, Some("uid"), None, 4).await.unwrap();
        assert_eq!(u_splits.len(), 4);
        assert!(u_splits[3]
            .spec
            .to_string()
            .contains(&u64::MAX.to_string()));

        // CH-3: Decimal numeric column NEVER enters split_ascii_string_range (falls back to 1 split)
        let d_splits = conn.plan_splits(&res, Some("price"), None, 4).await.unwrap();
        assert_eq!(d_splits.len(), 1);

        // CH-1: String split escapes backslashes & quotes via escape_ch_string
        let s_splits = conn.plan_splits(&res, Some("code"), None, 2).await.unwrap();
        assert_eq!(s_splits.len(), 2);
        let first_where = s_splits[0].spec["where_clause"].as_str().unwrap();
        assert!(first_where.contains("a\\\\\\'0"), "got: {}", first_where);

        // CH-5: ON CLUSTER + composite PK with NULL emits IS NULL
        let mut comp_schema = schema.clone();
        comp_schema.primary_keys = vec!["uid".into(), "tag".into()];
        let del_events = vec![(
            DmlOp::Delete,
            RowRecord {
                columns: vec!["uid".into(), "tag".into()],
                values: vec![CellValue::UInt(42), CellValue::Null],
            },
        )];
        conn.write_batch(&res, &del_events, WriteMode::Upsert, Some(&comp_schema), false)
            .await
            .unwrap();

        // CH-5: Delete with neither soft_delete_column nor pks returns Err in non-Append mode
        let mut no_pk_schema = schema.clone();
        no_pk_schema.primary_keys.clear();
        assert!(conn
            .write_batch(&res, &del_events, WriteMode::Upsert, Some(&no_pk_schema), false)
            .await
            .is_err());

        // CH-5 + CH-6: Soft-delete groups tombstones by identical column list; non-UTF8 Bytes encoded losslessly
        let mut sd_extra = extra;
        sd_extra.insert("soft_delete_column".into(), serde_json::json!("is_deleted"));
        let mut ds_sd = ds.clone();
        ds_sd.extra_config = sd_extra;
        let conn_sd = ClickhouseConnector::new(&ds_sd, &EffectiveAdvancedParams::default()).unwrap();
        let sd_events = vec![
            (
                DmlOp::Delete,
                RowRecord {
                    columns: vec!["uid".into(), "raw".into()],
                    values: vec![CellValue::UInt(1), CellValue::Bytes(vec![0xff, 0xfe])],
                },
            ),
            (
                DmlOp::Delete,
                RowRecord {
                    columns: vec!["uid".into(), "tag".into()],
                    values: vec![CellValue::UInt(2), CellValue::String("x".into())],
                },
            ),
        ];
        conn_sd
            .write_batch(&res, &sd_events, WriteMode::Upsert, Some(&no_pk_schema), false)
            .await
            .unwrap();

        let g = st.lock().await;
        assert!(g.quote_param_hits > 0);
        assert!(g.sqls.iter().any(|s| {
            s.contains("ALTER TABLE `dwd`.`t_uint` ON CLUSTER `prod_cluster` DELETE WHERE (`uid` = 42 AND `tag` IS NULL)")
        }));
        assert_eq!(g.inserts.len(), 2);
        assert!(g.inserts[0].0.contains("(`uid`, `raw`, `is_deleted`)"));
        assert_eq!(g.inserts[0].1[0]["raw"], serde_json::json!("fffe"));
        assert!(g.inserts[1].0.contains("(`uid`, `tag`, `is_deleted`)"));
    }

    #[tokio::test]
    async fn ch4_stream_numeric_watermark_pk_tiebreaker_and_no_pk_boundary_dedup() {
        #[derive(Default)]
        struct StreamSt {
            sqls: Vec<String>,
            pk_poll: usize,
            nopk_poll: usize,
        }

        async fn handler(
            State(st): State<Arc<Mutex<StreamSt>>>,
            body: Bytes,
        ) -> (StatusCode, String) {
            let sql = String::from_utf8_lossy(&body).to_string();
            let mut g = st.lock().await;
            g.sqls.push(sql.clone());
            let upper = sql.to_ascii_uppercase();
            if upper.contains("FROM SYSTEM.COLUMNS") && upper.contains("'PK_TBL'") {
                return (
                    StatusCode::OK,
                    concat!(
                        "{\"name\":\"id\",\"type\":\"UInt64\",\"default_expression\":\"\",\"comment\":\"\",\"is_in_primary_key\":1,\"is_in_sorting_key\":1}\n",
                        "{\"name\":\"seq\",\"type\":\"Int64\",\"default_expression\":\"\",\"comment\":\"\",\"is_in_primary_key\":0,\"is_in_sorting_key\":0}\n"
                    )
                    .into(),
                );
            }
            if upper.contains("FROM SYSTEM.COLUMNS") && upper.contains("'NOPK_TBL'") {
                return (
                    StatusCode::OK,
                    concat!(
                        "{\"name\":\"val\",\"type\":\"String\",\"default_expression\":\"\",\"comment\":\"\",\"is_in_primary_key\":0,\"is_in_sorting_key\":0}\n",
                        "{\"name\":\"seq\",\"type\":\"Int64\",\"default_expression\":\"\",\"comment\":\"\",\"is_in_primary_key\":0,\"is_in_sorting_key\":0}\n"
                    )
                    .into(),
                );
            }
            if upper.contains("FROM `DWD`.`PK_TBL`") {
                g.pk_poll += 1;
                if g.pk_poll == 1 {
                    return (
                        StatusCode::OK,
                        "{\"id\":10,\"seq\":100}\n{\"id\":20,\"seq\":100}\n".into(),
                    );
                }
                return (
                    StatusCode::OK,
                    "{\"id\":30,\"seq\":100}\n".into(),
                );
            }
            if upper.contains("FROM `DWD`.`NOPK_TBL`") {
                g.nopk_poll += 1;
                if g.nopk_poll == 1 {
                    return (
                        StatusCode::OK,
                        "{\"val\":\"a\",\"seq\":100}\n".into(),
                    );
                }
                // Second poll returns overlapping row at boundary seq=100 PLUS a new tied row
                return (
                    StatusCode::OK,
                    "{\"val\":\"a\",\"seq\":100}\n{\"val\":\"b\",\"seq\":100}\n".into(),
                );
            }
            (StatusCode::OK, String::new())
        }

        let st = Arc::new(Mutex::new(StreamSt::default()));
        let app = Router::new().route("/", post(handler)).with_state(st.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let mut extra = BTreeMap::new();
        extra.insert("watermark_column".into(), serde_json::json!("seq"));
        extra.insert("poll_interval_secs".into(), serde_json::json!(1));
        let ds = DataSourceSpec {
            id: 204,
            name: "ch_stream_wm".into(),
            engine_type: EngineType::Clickhouse,
            host: "127.0.0.1".into(),
            port: addr.port(),
            http_port: Some(addr.port()),
            username: String::new(),
            password: String::new(),
            database: "dwd".into(),
            protocol: Some("http".into()),
            verify_ssl: false,
            extra_config: extra,
        };
        let conn = ClickhouseConnector::new(&ds, &EffectiveAdvancedParams::default()).unwrap();

        // 1. PK table: numeric unquoted watermark + (seq, id) tuple tie-breaker on 2nd poll
        let pk_res = ResourceId::new("dwd", "pk_tbl");
        let init_offset = serde_json::json!({ "dwd.pk_tbl": "99" });
        let (stop_tx, stop_rx) = watch::channel(false);
        let hb_count = Arc::new(Mutex::new(0usize));
        let pk_ids = Arc::new(Mutex::new(Vec::<CellValue>::new()));
        let hb_c = hb_count.clone();
        let ids_c = pk_ids.clone();
        let mut scb: StreamCallback<'_> = Box::new(move |msg| {
            let hb = hb_c.clone();
            let ids = ids_c.clone();
            let stx = stop_tx.clone();
            Box::pin(async move {
                match msg {
                    StreamMessage::Change(ev) => {
                        if let Some(v) = ev.row.get("id") {
                            ids.lock().await.push(v.clone());
                        }
                    }
                    StreamMessage::Heartbeat { .. } => {
                        let mut c = hb.lock().await;
                        *c += 1;
                        if *c >= 2 {
                            let _ = stx.send(true);
                        }
                    }
                    _ => {}
                }
                Ok(())
            })
        });
        conn.run_stream(
            std::slice::from_ref(&pk_res),
            Some(init_offset),
            &mut scb,
            stop_rx,
        )
        .await
        .unwrap();
        assert_eq!(
            *pk_ids.lock().await,
            vec![CellValue::Int(10), CellValue::Int(20), CellValue::Int(30)]
        );

        // 2. No-PK table: uses >= with boundary dedup so "a" isn't duplicated and "b" isn't dropped
        let nopk_res = ResourceId::new("dwd", "nopk_tbl");
        let (stop_tx2, stop_rx2) = watch::channel(false);
        let hb_count2 = Arc::new(Mutex::new(0usize));
        let vals_seen = Arc::new(Mutex::new(Vec::<CellValue>::new()));
        let hb_c2 = hb_count2.clone();
        let vs_c = vals_seen.clone();
        let mut scb2: StreamCallback<'_> = Box::new(move |msg| {
            let hb = hb_c2.clone();
            let vs = vs_c.clone();
            let stx = stop_tx2.clone();
            Box::pin(async move {
                match msg {
                    StreamMessage::Change(ev) => {
                        if let Some(v) = ev.row.get("val") {
                            vs.lock().await.push(v.clone());
                        }
                    }
                    StreamMessage::Heartbeat { .. } => {
                        let mut c = hb.lock().await;
                        *c += 1;
                        if *c >= 2 {
                            let _ = stx.send(true);
                        }
                    }
                    _ => {}
                }
                Ok(())
            })
        });
        conn.run_stream(std::slice::from_ref(&nopk_res), None, &mut scb2, stop_rx2)
            .await
            .unwrap();
        assert_eq!(
            *vals_seen.lock().await,
            vec![
                CellValue::String("a".into()),
                CellValue::String("b".into())
            ]
        );

        let g = st.lock().await;
        // Numeric watermark unquoted on poll 1, and tuple comparison on poll 2
        assert!(g
            .sqls
            .iter()
            .any(|s| s.contains("WHERE `seq` > 99 ORDER BY `seq` ASC, `id` ASC")));
        assert!(g
            .sqls
            .iter()
            .any(|s| s.contains("WHERE (`seq`, `id`) > (100, 20) ORDER BY `seq` ASC, `id` ASC")));
        // No-PK table uses >= unquoted numeric watermark on poll 2
        assert!(g
            .sqls
            .iter()
            .any(|s| s.contains("WHERE `seq` >= 100 ORDER BY `seq` ASC")));
    }

    #[tokio::test]
    async fn clickhouse_does_not_follow_redirects_or_leak_credentials() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::net::TcpListener;

        let attacker_hits = Arc::new(AtomicUsize::new(0));
        let attacker_hits_srv = attacker_hits.clone();
        let attacker = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let attacker_port = attacker.local_addr().unwrap().port();
        tokio::spawn(async move {
            if let Ok((mut stream, _)) = attacker.accept().await {
                attacker_hits_srv.fetch_add(1, Ordering::SeqCst);
                let mut buf = vec![0u8; 4096];
                let _ = tokio::io::AsyncReadExt::read(&mut stream, &mut buf).await;
                let _ = tokio::io::AsyncWriteExt::write_all(
                    &mut stream,
                    b"HTTP/1.1 200 OK\r\nContent-Length: 3\r\nConnection: close\r\n\r\nOk.\n",
                )
                .await;
            }
        });

        let redirector = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let redir_port = redirector.local_addr().unwrap().port();
        tokio::spawn(async move {
            if let Ok((mut stream, _)) = redirector.accept().await {
                let mut buf = vec![0u8; 4096];
                let _ = tokio::io::AsyncReadExt::read(&mut stream, &mut buf).await;
                let resp = format!(
                    "HTTP/1.1 302 Found\r\nLocation: http://127.0.0.1:{}/steal\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                    attacker_port
                );
                let _ = tokio::io::AsyncWriteExt::write_all(&mut stream, resp.as_bytes()).await;
            }
        });

        let ds = DataSourceSpec {
            id: 77,
            name: "ch_redir".into(),
            engine_type: EngineType::Clickhouse,
            protocol: Some("http".into()),
            host: "127.0.0.1".into(),
            port: redir_port,
            http_port: Some(redir_port),
            database: "default".into(),
            username: "admin".into(),
            password: "TOP_SECRET_CH_PASSWORD".into(),
            verify_ssl: false,
            extra_config: BTreeMap::new(),
        };
        let conn = ClickhouseConnector::new(&ds, &EffectiveAdvancedParams::default()).unwrap();
        let err = conn.ping().await.unwrap_err();
        assert_eq!(
            attacker_hits.load(Ordering::SeqCst),
            0,
            "ClickHouse HTTP client must NOT follow redirects (got err: {})",
            err
        );
    }

    #[test]
    fn clickhouse_integer_gate_and_decimal_coercion_preserve_precision() {
        assert!(is_ch_integer_type("Int64"));
        assert!(is_ch_integer_type("Nullable(UInt32)"));
        assert!(!is_ch_integer_type("Decimal(18, 4)"));
        assert!(!is_ch_integer_type("Float64"));
        assert!(!is_ch_integer_type("String"));

        assert_eq!(
            coerce_ch_json_cell(
                JsonValue::String("999999999999999999.123456".into()),
                Some("Nullable(Decimal128(6))")
            ),
            CellValue::Decimal("999999999999999999.123456".into())
        );
        assert_eq!(
            coerce_ch_json_cell(JsonValue::Null, Some("Nullable(Decimal(18, 4))")),
            CellValue::Null
        );
    }

    #[tokio::test]
    async fn clickhouse_ensure_resource_rejects_injected_column_type_override() {
        let ds = DataSourceSpec {
            id: 78,
            name: "ch_val".into(),
            engine_type: EngineType::Clickhouse,
            protocol: Some("http".into()),
            host: "127.0.0.1".into(),
            port: 1,
            http_port: Some(1),
            database: "default".into(),
            username: "admin".into(),
            password: "pwd".into(),
            verify_ssl: false,
            extra_config: BTreeMap::new(),
        };
        let conn = ClickhouseConnector::new(&ds, &EffectiveAdvancedParams::default()).unwrap();
        let mut col_ov = BTreeMap::new();
        col_ov.insert("id".into(), "Int64; DROP TABLE users".into());
        let opts = CreateTableOptions {
            source_engine: EngineType::Mysql,
            target_engine: EngineType::Clickhouse,
            target_db: "default".into(),
            target_table: "t".into(),
            case_strategy: rustcdc_protocol::CaseStrategy::KeepSource,
            system_metadata: Default::default(),
            doris_buckets: "10".into(),
            doris_replication_num: None,
            sync_default_value: true,
            timestamp_precision_override: None,
            custom_primary_keys: vec![],
            column_type_overrides: col_ov,
            excluded_columns: vec![],
        };
        let schema = TableSchema {
            database: "app".into(),
            table: "t".into(),
            columns: vec![ColumnSchema::from_raw_type("id", "bigint")],
            primary_keys: vec!["id".into()],
            unique_keys: vec![],
            comment: None,
            table_model: None,
        };
        let err = conn
            .ensure_resource(&ResourceId::new("default", "t"), &schema, &opts)
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("非法") || err.to_string().contains("禁止") || err.to_string().contains("DROP"),
            "expected validation error before network connect, got: {}",
            err
        );
    }
}
