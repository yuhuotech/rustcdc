use anyhow::{anyhow, Context, Result};
use async_trait::async_trait;
use chrono::{DateTime, FixedOffset, NaiveDate, NaiveTime};
use reqwest::header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE, USER_AGENT};
use reqwest::{Client, StatusCode};
use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tracing::debug;
use rustcdc_connector_api::{
    BatchCallback, BatchSink, BatchSource, CatalogClient, ConnectorCapabilities, ConnectorFactory,
    SinkWriteOutcome, SplitPlan,
};
use rustcdc_protocol::{
    CellValue, DataSourceSpec, DmlOp, EffectiveAdvancedParams, EngineType, ResourceId, RowRecord,
    WriteMode,
};
use rustcdc_schema::{build_create_table_ddl, ColumnSchema, CreateTableOptions, TableSchema};

const SF_INSERT_CHUNK_ROWS: usize = 500;
const SF_MERGE_CHUNK_ROWS: usize = 200;
const SF_DELETE_CHUNK_ROWS: usize = 500;

pub fn escape_sf_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

pub fn escape_sf_string(val: &str) -> String {
    format!("'{}'", val.replace('\\', "\\\\").replace('\'', "''"))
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

fn cell_uses_parse_json(val: &CellValue) -> bool {
    matches!(
        val,
        CellValue::Json(_) | CellValue::Array(_) | CellValue::Map(_)
    )
}

fn resolve_sf_col_name<'a>(col: &'a str, schema: Option<&'a TableSchema>) -> &'a str {
    schema
        .and_then(|s| s.columns.iter().find(|c| c.name.eq_ignore_ascii_case(col)))
        .map(|c| c.name.as_str())
        .unwrap_or(col)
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

fn is_sf_integer_col(col: &ColumnSchema) -> bool {
    let dt = col.data_type.trim().to_ascii_lowercase();
    if matches!(
        dt.as_str(),
        "int" | "integer" | "bigint" | "smallint" | "tinyint" | "byteint"
    ) {
        return true;
    }
    if matches!(dt.as_str(), "number" | "decimal" | "numeric" | "fixed") {
        let parsed = rustcdc_schema::parse_sql_type(&col.raw_column_type);
        let scale = col
            .numeric_scale
            .or_else(|| parsed.args.get(1).map(|v| *v as u32))
            .unwrap_or(0);
        return scale == 0;
    }
    false
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SfSemiStructuredKind {
    None,
    Variant,
    Array,
    Object,
}

fn sf_semi_structured_kind(col: Option<&ColumnSchema>) -> SfSemiStructuredKind {
    let Some(c) = col else {
        return SfSemiStructuredKind::None;
    };
    match c.data_type.trim().to_ascii_lowercase().as_str() {
        "array" => SfSemiStructuredKind::Array,
        "object" => SfSemiStructuredKind::Object,
        "variant" => SfSemiStructuredKind::Variant,
        _ => SfSemiStructuredKind::None,
    }
}

fn is_sf_binary_col_schema(col: Option<&ColumnSchema>) -> bool {
    col.is_some_and(|c| {
        matches!(
            c.data_type.trim().to_ascii_lowercase().as_str(),
            "binary" | "varbinary"
        )
    })
}

fn format_sf_union_cell(
    val: Option<&CellValue>,
    semi_kind: SfSemiStructuredKind,
    is_binary_col: bool,
) -> String {
    match val {
        None | Some(CellValue::Null) => match semi_kind {
            SfSemiStructuredKind::Array => "CAST(NULL AS ARRAY)".to_string(),
            SfSemiStructuredKind::Object => "CAST(NULL AS OBJECT)".to_string(),
            SfSemiStructuredKind::Variant => "CAST(NULL AS VARIANT)".to_string(),
            SfSemiStructuredKind::None if is_binary_col => "CAST(NULL AS BINARY)".to_string(),
            SfSemiStructuredKind::None => "NULL".to_string(),
        },
        Some(v) => {
            let base = format_sf_literal(v);
            match semi_kind {
                SfSemiStructuredKind::Array => match v {
                    CellValue::Json(_) | CellValue::Array(_) => format!("({})::ARRAY", base),
                    CellValue::String(s) => format!("PARSE_JSON({})::ARRAY", escape_sf_string(s)),
                    _ => format!("ARRAY_CONSTRUCT({})", base),
                },
                SfSemiStructuredKind::Object => match v {
                    CellValue::Json(_) | CellValue::Map(_) => format!("({})::OBJECT", base),
                    CellValue::String(s) => format!("PARSE_JSON({})::OBJECT", escape_sf_string(s)),
                    _ => format!("({})::OBJECT", base),
                },
                SfSemiStructuredKind::Variant => match v {
                    CellValue::Json(_) | CellValue::Array(_) | CellValue::Map(_) => base,
                    _ => format!("TO_VARIANT({})", base),
                },
                SfSemiStructuredKind::None => base,
            }
        }
    }
}

fn split_sf_sql_statements(sql: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut cur = String::new();
    let mut chars = sql.chars().peekable();
    let mut in_single = false;
    let mut in_double = false;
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
        match ch {
            '\'' => {
                in_single = true;
                cur.push(ch);
            }
            '"' => {
                in_double = true;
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

fn format_sf_literal(val: &CellValue) -> String {
    match val {
        CellValue::Null => "NULL".to_string(),
        CellValue::Bool(b) => if *b { "TRUE".into() } else { "FALSE".into() },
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
            let t = s.trim();
            if is_valid_decimal_literal(t) {
                t.to_string()
            } else {
                escape_sf_string(s)
            }
        }
        CellValue::String(s) => escape_sf_string(s),
        CellValue::Bytes(b) => format!("TO_BINARY('{}', 'HEX')", encode_hex_lower(b)),
        CellValue::Json(v) => format!("PARSE_JSON({})", escape_sf_string(&v.to_string())),
        CellValue::Array(arr) => {
            let j = CellValue::Array(arr.clone()).to_json_value();
            format!("PARSE_JSON({})", escape_sf_string(&j.to_string()))
        }
        CellValue::Map(m) => {
            let j = CellValue::Map(m.clone()).to_json_value();
            format!("PARSE_JSON({})", escape_sf_string(&j.to_string()))
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SfStatementResponse {
    #[serde(default)]
    statement_handle: String,
    #[serde(default)]
    message: String,
    #[serde(default)]
    result_set_meta_data: Option<SfResultMeta>,
    #[serde(default)]
    data: Vec<Vec<Option<String>>>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SfResultMeta {
    #[serde(default)]
    row_type: Vec<SfRowType>,
    #[serde(default)]
    partition_info: Vec<JsonValue>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SfRowType {
    name: String,
    #[serde(rename = "type")]
    col_type: String,
    #[serde(default)]
    scale: Option<u32>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct SfSplitSpec {
    where_clause: Option<String>,
}

/// Resolves strictly `NOT NULL` unique key constraints for Snowflake `introspect_schema`.
/// Prefers `SHOW UNIQUE KEYS IN TABLE` grouped by `constraint_name` and ordered by `key_sequence`
/// so composite unique constraints are preserved intact. When falling back to `DESCRIBE TABLE`
/// alone (no grouping metadata), only emits a single-column unique key when exactly one
/// non-null column has `unique key = 'Y'`.
fn extract_snowflake_non_null_unique_keys(
    show_uk_res: Option<&SfQueryResult>,
    describe_uk_cols: &[(String, bool)],
    columns: &[ColumnSchema],
) -> Vec<Vec<String>> {
    if let Some(res) = show_uk_res {
        let col_idx = res
            .row_types
            .iter()
            .position(|c| c.name.eq_ignore_ascii_case("column_name"));
        let seq_idx = res
            .row_types
            .iter()
            .position(|c| c.name.eq_ignore_ascii_case("key_sequence"));
        let name_idx = res
            .row_types
            .iter()
            .position(|c| c.name.eq_ignore_ascii_case("constraint_name"));
        if let (Some(col_idx), Some(name_idx)) = (col_idx, name_idx) {
            let mut grouped: std::collections::BTreeMap<String, Vec<(u32, String)>> =
                std::collections::BTreeMap::new();
            for row in &res.rows {
                let Some(cname) = row
                    .get(name_idx)
                    .and_then(|v| v.as_deref())
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                else {
                    continue;
                };
                let Some(col_name) = row
                    .get(col_idx)
                    .and_then(|v| v.as_deref())
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                else {
                    continue;
                };
                let seq = seq_idx
                    .and_then(|i| row.get(i))
                    .and_then(|v| v.as_deref())
                    .and_then(|s| s.trim().parse::<u32>().ok())
                    .unwrap_or(0);
                grouped
                    .entry(cname.to_string())
                    .or_default()
                    .push((seq, col_name.to_string()));
            }
            let mut out = Vec::new();
            for (_, mut entries) in grouped {
                entries.sort_by_key(|(seq, _)| *seq);
                let cols: Vec<String> = entries.into_iter().map(|(_, c)| c).collect();
                let all_not_null = !cols.is_empty()
                    && cols.iter().all(|c| {
                        columns
                            .iter()
                            .find(|sc| sc.name.eq_ignore_ascii_case(c))
                            .is_some_and(|sc| !sc.nullable)
                    });
                if all_not_null {
                    out.push(cols);
                }
            }
            return out;
        }
    }
    if describe_uk_cols.len() == 1 && !describe_uk_cols[0].1 {
        return vec![vec![describe_uk_cols[0].0.clone()]];
    }
    Vec::new()
}

struct SfQueryResult {
    row_types: Vec<SfRowType>,
    rows: Vec<Vec<Option<String>>>,
}

fn parse_frac_nanos(frac: &str) -> Option<u32> {
    if frac.is_empty() {
        return Some(0);
    }
    if !frac.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let mut nanos = 0u32;
    let mut weight = 100_000_000u32;
    for b in frac.bytes().take(9) {
        nanos += ((b - b'0') as u32) * weight;
        weight /= 10;
    }
    Some(nanos)
}

fn parse_epoch_secs_nanos(raw: &str) -> Option<(i64, u32)> {
    let s = raw.trim();
    if s.is_empty() {
        return None;
    }
    let (neg, unsigned) = if let Some(rest) = s.strip_prefix('-') {
        (true, rest)
    } else if let Some(rest) = s.strip_prefix('+') {
        (false, rest)
    } else {
        (false, s)
    };
    let (int_part, frac_part) = match unsigned.split_once('.') {
        Some((i, f)) => (i, f),
        None => (unsigned, ""),
    };
    let abs_secs = int_part.parse::<i64>().ok()?;
    let frac_nanos = parse_frac_nanos(frac_part)?;
    if !neg {
        Some((abs_secs, frac_nanos))
    } else if frac_nanos == 0 {
        Some((-abs_secs, 0))
    } else {
        let secs = (-abs_secs).checked_sub(1)?;
        Some((secs, 1_000_000_000 - frac_nanos))
    }
}

fn format_naive_time_from_sf(raw: &str) -> Option<String> {
    let s = raw.trim();
    if s.is_empty() || s.starts_with('-') {
        return None;
    }
    let (int_part, frac_part) = match s.split_once('.') {
        Some((i, f)) => (i, f),
        None => (s, ""),
    };
    let secs = int_part.parse::<u32>().ok()?;
    let nanos = parse_frac_nanos(frac_part)?;
    let t = NaiveTime::from_num_seconds_from_midnight_opt(secs, nanos)?;
    Some(if nanos == 0 {
        t.format("%H:%M:%S").to_string()
    } else {
        t.format("%H:%M:%S%.f").to_string()
    })
}

fn decode_sf_cell(raw: Option<String>, rt: Option<&SfRowType>) -> CellValue {
    let Some(s) = raw else {
        return CellValue::Null;
    };
    let Some(rt) = rt else {
        return CellValue::String(s);
    };
    match rt.col_type.to_ascii_lowercase().as_str() {
        "boolean" => match s.trim().to_ascii_lowercase().as_str() {
            "true" | "1" => CellValue::Bool(true),
            "false" | "0" => CellValue::Bool(false),
            _ => CellValue::String(s),
        },
        "fixed" => {
            if rt.scale.unwrap_or(0) == 0 {
                if let Ok(i) = s.trim().parse::<i64>() {
                    CellValue::Int(i)
                } else {
                    CellValue::Decimal(s)
                }
            } else {
                CellValue::Decimal(s)
            }
        }
        "real" => s
            .trim()
            .parse::<f64>()
            .map(CellValue::Float)
            .unwrap_or(CellValue::String(s)),
        "date" => {
            if let Some(d) = s
                .trim()
                .parse::<i32>()
                .ok()
                .and_then(|days| 719_163i32.checked_add(days))
                .and_then(NaiveDate::from_num_days_from_ce_opt)
            {
                CellValue::String(d.format("%Y-%m-%d").to_string())
            } else {
                CellValue::String(s)
            }
        }
        "time" => format_naive_time_from_sf(&s)
            .map(CellValue::String)
            .unwrap_or(CellValue::String(s)),
        "timestamp_ntz" => {
            if let Some((secs, nanos)) = parse_epoch_secs_nanos(&s) {
                if let Some(dt) = DateTime::from_timestamp(secs, nanos) {
                    let formatted = if nanos == 0 {
                        dt.format("%Y-%m-%dT%H:%M:%S").to_string()
                    } else {
                        dt.format("%Y-%m-%dT%H:%M:%S%.f").to_string()
                    };
                    return CellValue::String(formatted);
                }
            }
            CellValue::String(s)
        }
        "timestamp_ltz" => {
            if let Some((secs, nanos)) = parse_epoch_secs_nanos(&s) {
                if let Some(dt) = DateTime::from_timestamp(secs, nanos) {
                    let formatted = if nanos == 0 {
                        dt.format("%Y-%m-%dT%H:%M:%SZ").to_string()
                    } else {
                        dt.format("%Y-%m-%dT%H:%M:%S%.fZ").to_string()
                    };
                    return CellValue::String(formatted);
                }
            }
            CellValue::String(s)
        }
        "timestamp_tz" => {
            if let Some((ts_part, off_part)) = s.trim().split_once(' ') {
                if let (Some((secs, nanos)), Ok(raw_off_mins)) = (
                    parse_epoch_secs_nanos(ts_part),
                    off_part.trim().parse::<i32>(),
                ) {
                    let off_secs = (raw_off_mins - 1440).saturating_mul(60);
                    if let (Some(utc_dt), Some(tz)) = (
                        DateTime::from_timestamp(secs, nanos),
                        FixedOffset::east_opt(off_secs),
                    ) {
                        let local = utc_dt.with_timezone(&tz);
                        let formatted = if nanos == 0 {
                            local.format("%Y-%m-%dT%H:%M:%S%:z").to_string()
                        } else {
                            local.format("%Y-%m-%dT%H:%M:%S%.f%:z").to_string()
                        };
                        return CellValue::String(formatted);
                    }
                }
            }
            CellValue::String(s)
        }
        "binary" => hex::decode(s.trim())
            .map(CellValue::Bytes)
            .unwrap_or(CellValue::String(s)),
        "variant" | "object" | "array" => serde_json::from_str::<JsonValue>(&s)
            .map(CellValue::Json)
            .unwrap_or(CellValue::String(s)),
        _ => CellValue::String(s),
    }
}

fn build_snowflake_base_url(ds: &DataSourceSpec) -> String {
    let scheme = match ds.protocol.as_deref().map(str::trim) {
        Some(p) if p.eq_ignore_ascii_case("http") => "http",
        _ => "https",
    };
    let host = ds
        .extra_config
        .get("account")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .filter(|_| ds.host.trim().is_empty())
        .unwrap_or_else(|| ds.host.trim());

    if host.starts_with("http://") || host.starts_with("https://") {
        return host.trim_end_matches('/').to_string();
    }
    let eff_host = if !host.contains('.') && !host.eq_ignore_ascii_case("localhost") && !host.contains(':') {
        format!("{}.snowflakecomputing.com", host)
    } else {
        host.to_string()
    };
    let port = ds.http_port.unwrap_or(ds.port);
    let default_port = if scheme == "https" { 443 } else { 80 };
    if port > 0 && port != default_port && !eff_host.contains(':') {
        format!("{}://{}:{}", scheme, eff_host, port)
    } else {
        format!("{}://{}", scheme, eff_host)
    }
}

/// Pure-Rust Snowflake connector backed by Snowflake SQL REST API v2 (`/api/v2/statements`).
#[derive(Clone)]
pub struct SnowflakeConnector {
    http: Client,
    ds: DataSourceSpec,
    base_url: String,
    token: String,
    token_type: String,
    warehouse: Option<String>,
    role: Option<String>,
    default_schema: String,
    timeout: Duration,
}

impl SnowflakeConnector {
    pub fn new(ds: &DataSourceSpec, adv: &EffectiveAdvancedParams) -> Result<Self> {
        let timeout = Duration::from_secs(adv.query_timeout_secs.clamp(15, 600));
        // Client HTTP timeout must exceed the server statement timeout so server replies aren't cut short
        let http = Client::builder()
            .connect_timeout(Duration::from_secs(15))
            .timeout(timeout + Duration::from_secs(15))
            .redirect(reqwest::redirect::Policy::none())
            .danger_accept_invalid_certs(!ds.verify_ssl)
            .build()
            .context("failed to build Snowflake HTTP client")?;
        let base_url = build_snowflake_base_url(ds);
        let token = ds
            .extra_config
            .get("auth_token")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .unwrap_or_else(|| ds.password.trim().to_string());
        let token_type = ds
            .extra_config
            .get("token_type")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("PROGRAMMATIC_ACCESS_TOKEN")
            .to_string();
        let warehouse = ds
            .extra_config
            .get("warehouse")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        let role = ds
            .extra_config
            .get("role")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        let default_schema = ds
            .extra_config
            .get("schema")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("PUBLIC")
            .to_string();

        Ok(Self {
            http,
            ds: ds.clone(),
            base_url,
            token,
            token_type,
            warehouse,
            role,
            default_schema,
            timeout,
        })
    }

    fn resolve_schema(&self, res: &ResourceId) -> String {
        if let Some(ref s) = res.schema {
            if !s.trim().is_empty() {
                return s.trim().to_string();
            }
        }
        let ns = res.namespace.trim();
        if !ns.is_empty() && !ns.eq_ignore_ascii_case("_default") {
            ns.to_string()
        } else {
            self.default_schema.clone()
        }
    }

    fn fq_table(&self, res: &ResourceId) -> String {
        let sc = self.resolve_schema(res);
        let db = self.ds.database.trim();
        if !db.is_empty() {
            format!(
                "{}.{}.{}",
                escape_sf_ident(db),
                escape_sf_ident(&sc),
                escape_sf_ident(&res.name)
            )
        } else {
            format!("{}.{}", escape_sf_ident(&sc), escape_sf_ident(&res.name))
        }
    }

    fn apply_headers(&self, mut req: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
        req = req
            .header(ACCEPT, "application/json")
            .header(CONTENT_TYPE, "application/json")
            .header(USER_AGENT, "RustCDC/0.1");
        if !self.token.is_empty() {
            req = req
                .header(AUTHORIZATION, format!("Bearer {}", self.token))
                .header("X-Snowflake-Authorization-Token-Type", &self.token_type);
        }
        req
    }

    async fn cancel_statement_best_effort(&self, handle: &str) {
        if handle.trim().is_empty() {
            return;
        }
        let cancel_url = format!("{}/api/v2/statements/{}/cancel", self.base_url, handle);
        let _ = self
            .apply_headers(self.http.post(&cancel_url))
            .timeout(Duration::from_secs(5))
            .send()
            .await;
    }

    async fn fetch_partition(
        &self,
        handle: &str,
        partition: usize,
        _initial_deadline: Instant,
    ) -> Result<SfStatementResponse> {
        let part_deadline = Instant::now() + self.timeout;
        let part_url = format!(
            "{}/api/v2/statements/{}?partition={}",
            self.base_url, handle, partition
        );
        loop {
            let part_resp = self
                .apply_headers(self.http.get(&part_url))
                .send()
                .await
                .with_context(|| {
                    format!(
                        "Snowflake partition {} HTTP request failed: {}",
                        partition, part_url
                    )
                })?;
            let status = part_resp.status();
            if status == StatusCode::OK {
                let text = part_resp.text().await.with_context(|| {
                    format!(
                        "failed to read Snowflake partition {} response body",
                        partition
                    )
                })?;
                let parsed: SfStatementResponse = serde_json::from_str(&text).with_context(|| {
                    format!(
                        "invalid Snowflake partition {} response: {}",
                        partition, text
                    )
                })?;
                return Ok(parsed);
            }
            if status == StatusCode::ACCEPTED {
                if Instant::now() >= part_deadline {
                    self.cancel_statement_best_effort(handle).await;
                    return Err(anyhow!(
                        "Snowflake statement {} partition {} timed out after {}s",
                        handle,
                        partition,
                        self.timeout.as_secs()
                    ));
                }
                tokio::time::sleep(Duration::from_millis(250)).await;
                continue;
            }
            let err_body = part_resp.text().await.unwrap_or_default();
            let preview: String = err_body.chars().take(400).collect();
            return Err(anyhow!(
                "Snowflake partition {} fetch failed (status={}): {}",
                partition,
                status.as_u16(),
                preview
            ));
        }
    }

    async fn submit_and_await_first_partition(
        &self,
        sql: &str,
    ) -> Result<(SfStatementResponse, Instant)> {
        let url = format!("{}/api/v2/statements", self.base_url);
        let mut body = serde_json::json!({
            "statement": sql,
            "timeout": self.timeout.as_secs(),
            "resultSetMetaData": { "format": "jsonv2" }
        });
        if !self.ds.database.trim().is_empty() {
            body["database"] = JsonValue::String(self.ds.database.trim().to_string());
        }
        body["schema"] = JsonValue::String(self.default_schema.clone());
        if let Some(ref wh) = self.warehouse {
            body["warehouse"] = JsonValue::String(wh.clone());
        }
        if let Some(ref role) = self.role {
            body["role"] = JsonValue::String(role.clone());
        }

        let resp = self
            .apply_headers(self.http.post(&url).json(&body))
            .send()
            .await
            .with_context(|| format!("Snowflake SQL API request failed: {}", url))?;
        let mut status = resp.status();
        if status != StatusCode::OK && status != StatusCode::ACCEPTED {
            let text = resp.text().await.unwrap_or_default();
            let preview: String = text.chars().take(400).collect();
            return Err(anyhow!(
                "Snowflake SQL API error (status={}): {}",
                status.as_u16(),
                preview
            ));
        }
        let mut text = resp
            .text()
            .await
            .context("failed to read Snowflake SQL API response body")?;
        let mut parsed: SfStatementResponse = serde_json::from_str(&text)
            .with_context(|| format!("invalid Snowflake SQL API response: {}", text))?;

        // Poll async statement handle if Snowflake returned 202 Accepted
        let deadline = Instant::now() + self.timeout;
        while status == StatusCode::ACCEPTED {
            if parsed.statement_handle.trim().is_empty() {
                return Err(anyhow!(
                    "Snowflake returned 202 Accepted with empty statementHandle: {}",
                    parsed.message
                ));
            }
            if Instant::now() >= deadline {
                self.cancel_statement_best_effort(&parsed.statement_handle)
                    .await;
                return Err(anyhow!(
                    "Snowflake async statement {} timed out after {}s",
                    parsed.statement_handle,
                    self.timeout.as_secs()
                ));
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
            let poll_url = format!(
                "{}/api/v2/statements/{}?partition=0",
                self.base_url, parsed.statement_handle
            );
            let poll_resp = self
                .apply_headers(self.http.get(&poll_url))
                .send()
                .await
                .with_context(|| format!("Snowflake poll HTTP request failed: {}", poll_url))?;
            status = poll_resp.status();
            if status != StatusCode::OK && status != StatusCode::ACCEPTED {
                let err_text = poll_resp.text().await.unwrap_or_default();
                let preview: String = err_text.chars().take(400).collect();
                return Err(anyhow!(
                    "Snowflake statement poll error (status={}): {}",
                    status.as_u16(),
                    preview
                ));
            }
            text = poll_resp
                .text()
                .await
                .context("failed to read Snowflake statement poll response body")?;
            parsed = serde_json::from_str(&text)
                .with_context(|| format!("invalid Snowflake poll response: {}", text))?;
        }
        Ok((parsed, deadline))
    }

    async fn execute_statement(&self, sql: &str) -> Result<SfQueryResult> {
        let (parsed, deadline) = self.submit_and_await_first_partition(sql).await?;
        let meta = parsed.result_set_meta_data.unwrap_or(SfResultMeta {
            row_type: Vec::new(),
            partition_info: Vec::new(),
        });
        let mut all_rows = parsed.data;
        let partition_count = meta.partition_info.len();
        if partition_count > 1 && !parsed.statement_handle.is_empty() {
            for p in 1..partition_count {
                let part_parsed = self
                    .fetch_partition(&parsed.statement_handle, p, deadline)
                    .await?;
                all_rows.extend(part_parsed.data);
            }
        }
        debug!(
            "Snowflake statement executed (msg='{}', rows={})",
            parsed.message,
            all_rows.len()
        );
        Ok(SfQueryResult {
            row_types: meta.row_type,
            rows: all_rows,
        })
    }
}

#[async_trait]
impl CatalogClient for SnowflakeConnector {
    async fn ping(&self) -> Result<()> {
        let _ = self.execute_statement("SELECT 1").await?;
        Ok(())
    }

    async fn cluster_fingerprint(&self) -> Result<Option<String>> {
        let res = self
            .execute_statement("SELECT CURRENT_ACCOUNT(), CURRENT_DATABASE()")
            .await?;
        if let Some(row) = res.rows.first() {
            let acct = row.first().and_then(|v| v.as_deref()).unwrap_or("");
            let db = row.get(1).and_then(|v| v.as_deref()).unwrap_or("");
            if !acct.is_empty() {
                return Ok(Some(format!(
                    "snowflake:{}:{}",
                    acct.to_ascii_lowercase(),
                    db.to_ascii_lowercase()
                )));
            }
        }
        Ok(None)
    }

    async fn list_namespaces(&self) -> Result<Vec<String>> {
        let sql = if !self.ds.database.trim().is_empty() {
            format!("SHOW SCHEMAS IN DATABASE {}", escape_sf_ident(self.ds.database.trim()))
        } else {
            "SHOW SCHEMAS".to_string()
        };
        let res = self.execute_statement(&sql).await?;
        let name_idx = res
            .row_types
            .iter()
            .position(|c| c.name.eq_ignore_ascii_case("name"))
            .unwrap_or(1);
        let mut out: Vec<String> = res
            .rows
            .into_iter()
            .filter_map(|r| r.get(name_idx).cloned().flatten())
            .filter(|s| !s.eq_ignore_ascii_case("INFORMATION_SCHEMA"))
            .collect();
        out.sort();
        Ok(out)
    }

    async fn list_resources(&self, namespace: &str) -> Result<Vec<String>> {
        let sc = if namespace.trim().is_empty() || namespace.eq_ignore_ascii_case("_default") {
            self.default_schema.as_str()
        } else {
            namespace.trim()
        };
        let sql = if !self.ds.database.trim().is_empty() {
            format!(
                "SHOW TABLES IN SCHEMA {}.{}",
                escape_sf_ident(self.ds.database.trim()),
                escape_sf_ident(sc)
            )
        } else {
            format!("SHOW TABLES IN SCHEMA {}", escape_sf_ident(sc))
        };
        let res = self.execute_statement(&sql).await?;
        let name_idx = res
            .row_types
            .iter()
            .position(|c| c.name.eq_ignore_ascii_case("name"))
            .unwrap_or(1);
        let mut out: Vec<String> = res
            .rows
            .into_iter()
            .filter_map(|r| r.get(name_idx).cloned().flatten())
            .collect();
        out.sort();
        Ok(out)
    }

    async fn introspect_schema(&self, resource: &ResourceId) -> Result<TableSchema> {
        let desc = self
            .execute_statement(&format!("DESCRIBE TABLE {}", self.fq_table(resource)))
            .await?;
        if desc.rows.is_empty() {
            return Err(anyhow!("Snowflake table {} not found", self.fq_table(resource)));
        }
        let name_idx = desc
            .row_types
            .iter()
            .position(|c| c.name.eq_ignore_ascii_case("name"))
            .unwrap_or(0);
        let type_idx = desc
            .row_types
            .iter()
            .position(|c| c.name.eq_ignore_ascii_case("type"))
            .unwrap_or(1);
        let null_idx = desc
            .row_types
            .iter()
            .position(|c| c.name.eq_ignore_ascii_case("null?"))
            .unwrap_or(3);
        let pk_idx = desc
            .row_types
            .iter()
            .position(|c| c.name.eq_ignore_ascii_case("primary key"))
            .unwrap_or(5);
        let uk_idx = desc
            .row_types
            .iter()
            .position(|c| c.name.eq_ignore_ascii_case("unique key"))
            .unwrap_or(6);

        let mut columns = Vec::with_capacity(desc.rows.len());
        let mut primary_keys = Vec::new();
        let mut describe_uk_cols: Vec<(String, bool)> = Vec::new();
        for r in desc.rows {
            let name = r.get(name_idx).and_then(|v| v.clone()).unwrap_or_default();
            if name.is_empty() {
                continue;
            }
            let raw_type = r
                .get(type_idx)
                .and_then(|v| v.clone())
                .unwrap_or_else(|| "VARCHAR".to_string());
            let nullable = r
                .get(null_idx)
                .and_then(|v| v.as_deref())
                .map(|s| !s.eq_ignore_ascii_case("N"))
                .unwrap_or(true);
            let is_pk = r
                .get(pk_idx)
                .and_then(|v| v.as_deref())
                .is_some_and(|s| s.eq_ignore_ascii_case("Y"));
            let is_uk = r
                .get(uk_idx)
                .and_then(|v| v.as_deref())
                .is_some_and(|s| s.eq_ignore_ascii_case("Y"));
            let mut col = ColumnSchema::from_raw_type(&name, &raw_type);
            col.nullable = nullable && !is_pk;
            col.is_primary_key = is_pk;
            if is_pk {
                primary_keys.push(name.clone());
            } else if is_uk {
                describe_uk_cols.push((name.clone(), col.nullable));
            }
            columns.push(col);
        }

        let show_uk_res = if !describe_uk_cols.is_empty() {
            self.execute_statement(&format!(
                "SHOW UNIQUE KEYS IN TABLE {}",
                self.fq_table(resource)
            ))
            .await
            .ok()
        } else {
            None
        };
        let unique_keys = extract_snowflake_non_null_unique_keys(
            show_uk_res.as_ref(),
            &describe_uk_cols,
            &columns,
        );

        Ok(TableSchema {
            database: self.resolve_schema(resource),
            table: resource.name.clone(),
            columns,
            primary_keys,
            unique_keys,
            comment: None,
            table_model: Some("SNOWFLAKE".to_string()),
        })
    }

    async fn ensure_resource(
        &self,
        resource: &ResourceId,
        source_schema: &TableSchema,
        opts: &CreateTableOptions,
    ) -> Result<()> {
        rustcdc_schema::validate_create_table_overrides(opts)?;
        let sc = self.resolve_schema(resource);
        let mut sf_opts = opts.clone();
        sf_opts.target_engine = EngineType::Snowflake;
        sf_opts.target_db = sc.clone();
        sf_opts.target_table = resource.name.clone();
        let ddl = build_create_table_ddl(source_schema, &sf_opts).ddl;
        if ddl.trim().is_empty() {
            return Err(anyhow!(
                "Snowflake 无法为目标表 {}.{} 生成非空建表 DDL",
                sc,
                resource.name
            ));
        }

        let create_schema_sql = if !self.ds.database.trim().is_empty() {
            format!(
                "CREATE SCHEMA IF NOT EXISTS {}.{}",
                escape_sf_ident(self.ds.database.trim()),
                escape_sf_ident(&sc)
            )
        } else {
            format!("CREATE SCHEMA IF NOT EXISTS {}", escape_sf_ident(&sc))
        };
        self.execute_statement(&create_schema_sql).await?;
        self.execute_statement(&ddl).await?;
        Ok(())
    }

    async fn count_rows(&self, resource: &ResourceId, filter: Option<&str>) -> Result<Option<i64>> {
        let where_sql = filter
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|f| format!(" WHERE {}", f))
            .unwrap_or_default();
        let sql = format!("SELECT COUNT(*) FROM {}{}", self.fq_table(resource), where_sql);
        let res = self.execute_statement(&sql).await?;
        let cnt = res
            .rows
            .first()
            .and_then(|r| r.first())
            .and_then(|v| v.as_deref())
            .and_then(|s| s.trim().parse::<i64>().ok());
        Ok(cnt)
    }

    async fn execute_ddl(&self, ddl: &str) -> Result<bool> {
        self.execute_statement(ddl).await?;
        Ok(true)
    }
}

#[async_trait]
impl BatchSource for SnowflakeConnector {
    async fn plan_splits(
        &self,
        resource: &ResourceId,
        split_key: Option<&str>,
        filter: Option<&str>,
        concurrency: u32,
    ) -> Result<Vec<SplitPlan>> {
        let base_filter = filter.map(str::trim).filter(|s| !s.is_empty());
        if concurrency > 1 {
            if let Some(k) = split_key.map(str::trim).filter(|s| !s.is_empty()) {
                let schema = self.introspect_schema(resource).await.ok();
                let resolved_k = resolve_sf_col_name(k, schema.as_ref());
                let split_col_schema = schema.as_ref().and_then(|s| s.column(resolved_k));
                let col_is_int = split_col_schema.is_none_or(is_sf_integer_col);
                let col_nullable = split_col_schema.map(|c| c.nullable).unwrap_or(false);
                let ki = escape_sf_ident(resolved_k);
                let w = base_filter
                    .map(|f| format!(" WHERE {}", f))
                    .unwrap_or_default();
                let sql = format!(
                    "SELECT MIN({k}), MAX({k}), COUNT(*), COUNT({k}) FROM {fq}{w}",
                    k = ki,
                    fq = self.fq_table(resource),
                    w = w
                );
                if col_is_int {
                if let Ok(res) = self.execute_statement(&sql).await {
                    if let Some(row) = res.rows.first() {
                        let lo = row
                            .first()
                            .and_then(|v| v.as_deref())
                            .and_then(|s| s.parse::<i64>().ok());
                        let hi = row
                            .get(1)
                            .and_then(|v| v.as_deref())
                            .and_then(|s| s.parse::<i64>().ok());
                        let cnt = row
                            .get(2)
                            .and_then(|v| v.as_deref())
                            .and_then(|s| s.parse::<u64>().ok())
                            .unwrap_or(0);
                        let non_null_cnt = row
                            .get(3)
                            .and_then(|v| v.as_deref())
                            .and_then(|s| s.parse::<u64>().ok());
                        let has_nulls =
                            col_nullable || non_null_cnt.is_some_and(|nn| cnt > nn);
                        if let (Some(lo), Some(hi)) = (lo, hi) {
                            if cnt > 0 && hi > lo {
                                let parts = (concurrency as i128).min((hi as i128 - lo as i128) + 1);
                                let span = (hi as i128 - lo as i128) + 1;
                                let step = (span + parts - 1) / parts;
                                let mut splits = Vec::with_capacity(
                                    parts as usize + usize::from(has_nulls),
                                );
                                let mut cur = lo as i128;
                                for idx in 0..parts {
                                    let end = if idx == parts - 1 {
                                        hi as i128
                                    } else {
                                        (cur + step - 1).min(hi as i128)
                                    };
                                    let pred = format!("{k} >= {cur} AND {k} <= {end}", k = ki);
                                    let combined = match base_filter {
                                        Some(f) => format!("({}) AND ({})", f, pred),
                                        None => pred,
                                    };
                                    splits.push(SplitPlan {
                                        split_id: idx as u64,
                                        description: format!("Snowflake range {} [{}..={}]", k, cur, end),
                                        spec: serde_json::to_value(SfSplitSpec {
                                            where_clause: Some(combined),
                                        })?,
                                        estimated_rows: Some((cnt / parts as u64).max(1)),
                                    });
                                    cur = end + 1;
                                    if cur > hi as i128 {
                                        break;
                                    }
                                }
                                if has_nulls {
                                    let null_pred = format!("{} IS NULL", ki);
                                    let combined = match base_filter {
                                        Some(f) => format!("({}) AND ({})", f, null_pred),
                                        None => null_pred,
                                    };
                                    splits.push(SplitPlan {
                                        split_id: splits.len() as u64,
                                        description: format!("Snowflake {} IS NULL", k),
                                        spec: serde_json::to_value(SfSplitSpec {
                                            where_clause: Some(combined),
                                        })?,
                                        estimated_rows: non_null_cnt.map(|nn| cnt.saturating_sub(nn)),
                                    });
                                }
                                if !splits.is_empty() {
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
            description: format!("Snowflake full scan {}", self.fq_table(resource)),
            spec: serde_json::to_value(SfSplitSpec {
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
        let spec: SfSplitSpec = serde_json::from_value(split.spec.clone())
            .unwrap_or(SfSplitSpec { where_clause: None });
        let cols_sql = if columns.is_empty() {
            "*".to_string()
        } else {
            columns
                .iter()
                .map(|c| escape_sf_ident(c))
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
        let sql = format!("SELECT {} FROM {}{}", cols_sql, self.fq_table(resource), where_sql);
        let (first_part, deadline) = self.submit_and_await_first_partition(&sql).await?;
        let meta = first_part.result_set_meta_data.unwrap_or(SfResultMeta {
            row_type: Vec::new(),
            partition_info: Vec::new(),
        });
        let row_types = meta.row_type;
        let partition_count = meta.partition_info.len();
        let handle = first_part.statement_handle;
        let col_names: Vec<String> = if !row_types.is_empty() {
            row_types.iter().map(|rt| rt.name.clone()).collect()
        } else {
            columns.to_vec()
        };

        let chunk_sz = batch_size.max(1);
        let mut buf = Vec::with_capacity(chunk_sz);
        let mut total = 0u64;

        for row in first_part.data {
            let mut vals = Vec::with_capacity(col_names.len());
            for (idx, cell) in row.into_iter().enumerate() {
                vals.push(decode_sf_cell(cell, row_types.get(idx)));
            }
            buf.push(RowRecord {
                columns: col_names.clone(),
                values: vals,
            });
            total += 1;
            if buf.len() >= chunk_sz {
                let batch = std::mem::replace(&mut buf, Vec::with_capacity(chunk_sz));
                on_batch(batch).await?;
            }
        }

        if partition_count > 1 && !handle.is_empty() {
            for p in 1..partition_count {
                let part = self.fetch_partition(&handle, p, deadline).await?;
                for row in part.data {
                    let mut vals = Vec::with_capacity(col_names.len());
                    for (idx, cell) in row.into_iter().enumerate() {
                        vals.push(decode_sf_cell(cell, row_types.get(idx)));
                    }
                    buf.push(RowRecord {
                        columns: col_names.clone(),
                        values: vals,
                    });
                    total += 1;
                    if buf.len() >= chunk_sz {
                        let batch = std::mem::replace(&mut buf, Vec::with_capacity(chunk_sz));
                        on_batch(batch).await?;
                    }
                }
            }
        }

        if !buf.is_empty() {
            on_batch(buf).await?;
        }
        Ok(total)
    }
}

#[async_trait]
impl BatchSink for SnowflakeConnector {
    async fn prepare_target(
        &self,
        resource: &ResourceId,
        truncate_before_write: bool,
        pre_sql: Option<&str>,
    ) -> Result<()> {
        if let Some(sql) = pre_sql.map(str::trim).filter(|s| !s.is_empty()) {
            for stmt in split_sf_sql_statements(sql) {
                self.execute_statement(&stmt).await?;
            }
        }
        if truncate_before_write {
            self.execute_statement(&format!("TRUNCATE TABLE IF EXISTS {}", self.fq_table(resource)))
                .await?;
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
        let fetched = if target_schema.is_none() {
            self.introspect_schema(resource).await.ok()
        } else {
            None
        };
        let eff_schema = target_schema.or(fetched.as_ref());
        let pks: Vec<String> = eff_schema
            .map(|s| {
                if !s.primary_keys.is_empty() {
                    s.primary_keys.clone()
                } else {
                    s.unique_keys.first().cloned().unwrap_or_default()
                }
            })
            .unwrap_or_default();
        let fq = self.fq_table(resource);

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
                if pks.is_empty() {
                    return Err(anyhow!(
                        "Snowflake DELETE on {} requires primary key columns in {:?} mode",
                        fq,
                        mode
                    ));
                }
                let resolved_pks: Vec<String> = pks
                    .iter()
                    .map(|pk| resolve_sf_col_name(pk, eff_schema).to_string())
                    .collect();
                let del_run = &events[start..pos];
                for chunk in del_run.chunks(SF_DELETE_CHUNK_ROWS) {
                    let pred = if resolved_pks.len() == 1 {
                        let pk = &resolved_pks[0];
                        let mut vals: Vec<String> = Vec::new();
                        let mut has_null = false;
                        for (_, r) in chunk {
                            match r.get(pk) {
                                None => {
                                    return Err(anyhow!(
                                        "FATAL_POLICY_ERROR: Snowflake DELETE row on {} is missing primary key column '{}'",
                                        fq,
                                        pk
                                    ));
                                }
                                Some(CellValue::Null) => has_null = true,
                                Some(val) => vals.push(format_sf_literal(val)),
                            }
                        }
                        match (vals.is_empty(), has_null) {
                            (true, false) => continue,
                            (true, true) => format!("{} IS NULL", escape_sf_ident(pk)),
                            (false, false) => {
                                format!("{} IN ({})", escape_sf_ident(pk), vals.join(", "))
                            }
                            (false, true) => format!(
                                "({k} IN ({v}) OR {k} IS NULL)",
                                k = escape_sf_ident(pk),
                                v = vals.join(", ")
                            ),
                        }
                    } else {
                        let mut conds: Vec<String> = Vec::with_capacity(chunk.len());
                        for (_, r) in chunk {
                            let mut parts: Vec<String> = Vec::with_capacity(resolved_pks.len());
                            for pk in &resolved_pks {
                                match r.get(pk) {
                                    None => {
                                        return Err(anyhow!(
                                            "FATAL_POLICY_ERROR: Snowflake DELETE row on {} is missing composite PK column '{}'",
                                            fq,
                                            pk
                                        ));
                                    }
                                    Some(CellValue::Null) => {
                                        parts.push(format!("{} IS NULL", escape_sf_ident(pk)));
                                    }
                                    Some(val) => {
                                        parts.push(format!(
                                            "{} = {}",
                                            escape_sf_ident(pk),
                                            format_sf_literal(val)
                                        ));
                                    }
                                }
                            }
                            conds.push(format!("({})", parts.join(" AND ")));
                        }
                        conds.join(" OR ")
                    };
                    let sql = format!("DELETE FROM {} WHERE {}", fq, pred);
                    bytes_written += sql.len() as u64;
                    self.execute_statement(&sql).await?;
                    written += chunk.len() as u64;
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
            let run = &events[start..pos];
            let resolved_pks: Vec<String> = pks
                .iter()
                .map(|pk| resolve_sf_col_name(pk, eff_schema).to_string())
                .collect();
            let resolved_cols: Vec<(&String, String)> = run_cols
                .iter()
                .map(|c| (c, resolve_sf_col_name(c, eff_schema).to_string()))
                .collect();
            let use_merge = mode != WriteMode::Append
                && !resolved_pks.is_empty()
                && resolved_pks
                    .iter()
                    .all(|pk| run_cols.iter().any(|c| c.eq_ignore_ascii_case(pk)));

            if mode != WriteMode::Append
                && !use_merge
                && run.iter().any(|(op, _)| *op == DmlOp::Update)
            {
                return Err(anyhow!(
                    "FATAL_POLICY_ERROR: Snowflake UPDATE on {} requires primary/unique key columns in {:?} mode",
                    fq,
                    mode
                ));
            }

            if use_merge {
                let non_pks: Vec<&str> = resolved_cols
                    .iter()
                    .map(|(_, tgt)| tgt.as_str())
                    .filter(|tgt| !resolved_pks.iter().any(|pk| pk.eq_ignore_ascii_case(tgt)))
                    .collect();
                let on_clause = resolved_pks
                    .iter()
                    .map(|pk| {
                        let id = escape_sf_ident(pk);
                        format!("T.{id} = S.{id}")
                    })
                    .collect::<Vec<_>>()
                    .join(" AND ");
                let insert_cols = resolved_cols
                    .iter()
                    .map(|(_, tgt)| escape_sf_ident(tgt))
                    .collect::<Vec<_>>()
                    .join(", ");
                let insert_vals = resolved_cols
                    .iter()
                    .map(|(_, tgt)| format!("S.{}", escape_sf_ident(tgt)))
                    .collect::<Vec<_>>()
                    .join(", ");
                let update_clause = if non_pks.is_empty() {
                    String::new()
                } else {
                    let sets = non_pks
                        .iter()
                        .map(|tgt| {
                            let id = escape_sf_ident(tgt);
                            format!("T.{id} = S.{id}")
                        })
                        .collect::<Vec<_>>()
                        .join(", ");
                    format!(" WHEN MATCHED THEN UPDATE SET {}", sets)
                };
                for chunk in run.chunks(SF_MERGE_CHUNK_ROWS) {
                    // Deduplicate chunk by PK tuple (keeping latest event) so Snowflake MERGE never fails with duplicate row error
                    let mut last_idx_by_pk: HashMap<Vec<Option<String>>, usize> =
                        HashMap::with_capacity(chunk.len());
                    for (idx, (_, r)) in chunk.iter().enumerate() {
                        last_idx_by_pk.insert(r.primary_key_tuple(&resolved_pks), idx);
                    }
                    let col_flags: Vec<(SfSemiStructuredKind, bool)> = resolved_cols
                        .iter()
                        .map(|(src, tgt)| {
                            let schema_col = eff_schema.and_then(|s| s.column(tgt));
                            let mut semi_kind = sf_semi_structured_kind(schema_col);
                            if semi_kind == SfSemiStructuredKind::None
                                && chunk
                                    .iter()
                                    .any(|(_, r)| r.get(src).is_some_and(cell_uses_parse_json))
                            {
                                semi_kind = SfSemiStructuredKind::Variant;
                            }
                            let is_bin = is_sf_binary_col_schema(schema_col)
                                || chunk
                                    .iter()
                                    .any(|(_, r)| matches!(r.get(src), Some(CellValue::Bytes(_))));
                            (semi_kind, is_bin)
                        })
                        .collect();
                    let union_rows: Vec<String> = chunk
                        .iter()
                        .enumerate()
                        .filter(|(idx, (_, r))| {
                            last_idx_by_pk.get(&r.primary_key_tuple(&resolved_pks)) == Some(idx)
                        })
                        .map(|(_, (_, r))| {
                            let exprs: Vec<String> = resolved_cols
                                .iter()
                                .zip(col_flags.iter())
                                .map(|((src, tgt), &(semi_kind, is_bin))| {
                                    let lit = format_sf_union_cell(r.get(src), semi_kind, is_bin);
                                    format!("{} AS {}", lit, escape_sf_ident(tgt))
                                })
                                .collect();
                            format!("SELECT {}", exprs.join(", "))
                        })
                        .collect();
                    let sql = format!(
                        "MERGE INTO {fq} AS T USING ({src}) AS S ON {on}{upd} WHEN NOT MATCHED THEN INSERT ({ic}) VALUES ({iv})",
                        fq = fq,
                        src = union_rows.join(" UNION ALL "),
                        on = on_clause,
                        upd = update_clause,
                        ic = insert_cols,
                        iv = insert_vals,
                    );
                    bytes_written += sql.len() as u64;
                    self.execute_statement(&sql).await?;
                    written += chunk.len() as u64;
                }
            } else {
                let cols_sql = resolved_cols
                    .iter()
                    .map(|(_, tgt)| escape_sf_ident(tgt))
                    .collect::<Vec<_>>()
                    .join(", ");
                for chunk in run.chunks(SF_INSERT_CHUNK_ROWS) {
                    let col_flags: Vec<(SfSemiStructuredKind, bool)> = resolved_cols
                        .iter()
                        .map(|(src, tgt)| {
                            let schema_col = eff_schema.and_then(|s| s.column(tgt));
                            let mut semi_kind = sf_semi_structured_kind(schema_col);
                            if semi_kind == SfSemiStructuredKind::None
                                && chunk
                                    .iter()
                                    .any(|(_, r)| r.get(src).is_some_and(cell_uses_parse_json))
                            {
                                semi_kind = SfSemiStructuredKind::Variant;
                            }
                            let is_bin = is_sf_binary_col_schema(schema_col)
                                || chunk
                                    .iter()
                                    .any(|(_, r)| matches!(r.get(src), Some(CellValue::Bytes(_))));
                            (semi_kind, is_bin)
                        })
                        .collect();
                    let use_select_insert = col_flags
                        .iter()
                        .any(|&(semi_kind, is_bin)| {
                            semi_kind != SfSemiStructuredKind::None || is_bin
                        });
                    let sql = if use_select_insert {
                        let select_rows: Vec<String> = chunk
                            .iter()
                            .map(|(_, r)| {
                                let vals: Vec<String> = resolved_cols
                                    .iter()
                                    .zip(col_flags.iter())
                                    .map(|((src, _), &(semi_kind, is_bin))| {
                                        format_sf_union_cell(r.get(src), semi_kind, is_bin)
                                    })
                                    .collect();
                                format!("SELECT {}", vals.join(", "))
                            })
                            .collect();
                        format!(
                            "INSERT INTO {} ({}) {}",
                            fq,
                            cols_sql,
                            select_rows.join(" UNION ALL ")
                        )
                    } else {
                        let tuples: Vec<String> = chunk
                            .iter()
                            .map(|(_, r)| {
                                let vals: Vec<String> = resolved_cols
                                    .iter()
                                    .map(|(src, _)| {
                                        r.get(src)
                                            .map(format_sf_literal)
                                            .unwrap_or_else(|| "NULL".into())
                                    })
                                    .collect();
                                format!("({})", vals.join(", "))
                            })
                            .collect();
                        format!("INSERT INTO {} ({}) VALUES {}", fq, cols_sql, tuples.join(", "))
                    };
                    bytes_written += sql.len() as u64;
                    self.execute_statement(&sql).await?;
                    written += chunk.len() as u64;
                }
            }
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
            for stmt in split_sf_sql_statements(sql) {
                self.execute_statement(&stmt).await?;
            }
        }
        Ok(())
    }
}

pub struct SnowflakeConnectorFactory;

impl ConnectorFactory for SnowflakeConnectorFactory {
    fn engine_type(&self) -> EngineType {
        EngineType::Snowflake
    }

    fn capabilities(&self) -> ConnectorCapabilities {
        ConnectorCapabilities {
            batch_source: true,
            batch_sink: true,
            streaming_source: false,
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
        Ok(Arc::new(SnowflakeConnector::new(ds, adv)?))
    }

    fn create_batch_source(
        &self,
        ds: &DataSourceSpec,
        adv: &EffectiveAdvancedParams,
    ) -> Result<Arc<dyn BatchSource>> {
        Ok(Arc::new(SnowflakeConnector::new(ds, adv)?))
    }

    fn create_batch_sink(
        &self,
        ds: &DataSourceSpec,
        adv: &EffectiveAdvancedParams,
    ) -> Result<Arc<dyn BatchSink>> {
        Ok(Arc::new(SnowflakeConnector::new(ds, adv)?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::extract::{Path as AxumPath, Query, State};
    use axum::http::HeaderMap;
    use axum::routing::{get, post};
    use axum::{Json, Router};
    use std::collections::{BTreeMap, HashMap};
    use tokio::sync::Mutex;

    #[derive(Default)]
    struct MockSfState {
        statements: Vec<String>,
        poll_count: usize,
        auth_headers: Vec<Option<String>>,
    }

    async fn sf_post_statement(
        State(st): State<Arc<Mutex<MockSfState>>>,
        headers: HeaderMap,
        Json(body): Json<JsonValue>,
    ) -> (StatusCode, Json<JsonValue>) {
        let sql = body
            .get("statement")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        let auth = headers
            .get(AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .map(str::to_string);
        let mut g = st.lock().await;
        g.auth_headers.push(auth);
        g.statements.push(sql.clone());
        let upper = sql.trim().to_ascii_uppercase();

        if upper == "SELECT 1" {
            return (
                StatusCode::OK,
                Json(serde_json::json!({
                    "statementHandle": "h-ping",
                    "message": "ok",
                    "resultSetMetaData": { "rowType": [{"name":"1","type":"fixed","scale":0}], "partitionInfo": [{}] },
                    "data": [["1"]]
                })),
            );
        }
        if upper.starts_with("SHOW SCHEMAS") {
            return (
                StatusCode::OK,
                Json(serde_json::json!({
                    "statementHandle": "h-schemas",
                    "resultSetMetaData": { "rowType": [{"name":"created_on","type":"text"},{"name":"name","type":"text"}], "partitionInfo": [{}] },
                    "data": [["2026","PUBLIC"],["2026","ANALYTICS"],["2026","INFORMATION_SCHEMA"]]
                })),
            );
        }
        if upper.starts_with("SHOW TABLES") {
            return (
                StatusCode::OK,
                Json(serde_json::json!({
                    "statementHandle": "h-tables",
                    "resultSetMetaData": { "rowType": [{"name":"created_on","type":"text"},{"name":"name","type":"text"}], "partitionInfo": [{}] },
                    "data": [["2026","ORDERS"]]
                })),
            );
        }
        if upper.starts_with("DESCRIBE TABLE") {
            return (
                StatusCode::OK,
                Json(serde_json::json!({
                    "statementHandle": "h-desc",
                    "resultSetMetaData": {
                        "rowType": [
                            {"name":"name","type":"text"},
                            {"name":"type","type":"text"},
                            {"name":"kind","type":"text"},
                            {"name":"null?","type":"text"},
                            {"name":"default","type":"text"},
                            {"name":"primary key","type":"text"}
                        ],
                        "partitionInfo": [{}]
                    },
                    "data": [
                        ["ID","NUMBER(38,0)","COLUMN","N",null,"Y"],
                        ["AMOUNT","NUMBER(18,2)","COLUMN","Y",null,"N"]
                    ]
                })),
            );
        }
        if upper.starts_with("SELECT COUNT(*)") {
            return (
                StatusCode::OK,
                Json(serde_json::json!({
                    "statementHandle": "h-cnt",
                    "resultSetMetaData": { "rowType": [{"name":"COUNT(*)","type":"fixed","scale":0}], "partitionInfo": [{}] },
                    "data": [["2"]]
                })),
            );
        }
        if upper.starts_with("SELECT ") && upper.contains("ORDERS") {
            // Test 202 Accepted async polling + 2 partitions!
            return (
                StatusCode::ACCEPTED,
                Json(serde_json::json!({
                    "statementHandle": "h-async-read",
                    "message": "Asynchronous execution in progress."
                })),
            );
        }
        (
            StatusCode::OK,
            Json(serde_json::json!({
                "statementHandle": "h-ok",
                "message": "Statement executed successfully.",
                "resultSetMetaData": { "rowType": [], "partitionInfo": [] },
                "data": []
            })),
        )
    }

    async fn sf_get_statement(
        State(st): State<Arc<Mutex<MockSfState>>>,
        AxumPath(_handle): AxumPath<String>,
        Query(params): Query<HashMap<String, String>>,
    ) -> (StatusCode, Json<JsonValue>) {
        let part = params.get("partition").and_then(|s| s.parse::<usize>().ok()).unwrap_or(0);
        let mut g = st.lock().await;
        if part == 0 {
            g.poll_count += 1;
            return (
                StatusCode::OK,
                Json(serde_json::json!({
                    "statementHandle": "h-async-read",
                    "resultSetMetaData": {
                        "rowType": [
                            {"name":"ID","type":"fixed","scale":0},
                            {"name":"AMOUNT","type":"fixed","scale":2}
                        ],
                        "partitionInfo": [{"rowCount":1},{"rowCount":1}]
                    },
                    "data": [["1","10.50"]]
                })),
            );
        }
        (
            StatusCode::OK,
            Json(serde_json::json!({
                "statementHandle": "h-async-read",
                "data": [["2","25.75"]]
            })),
        )
    }

    #[tokio::test]
    async fn snowflake_sql_api_v2_async_poll_multipart_and_merge_e2e() {
        let state = Arc::new(Mutex::new(MockSfState::default()));
        let app = Router::new()
            .route("/api/v2/statements", post(sf_post_statement))
            .route("/api/v2/statements/{handle}", get(sf_get_statement))
            .with_state(state.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let mut extra = BTreeMap::new();
        extra.insert("warehouse".into(), serde_json::json!("COMPUTE_WH"));
        extra.insert("role".into(), serde_json::json!("SYSADMIN"));
        extra.insert("schema".into(), serde_json::json!("ANALYTICS"));
        let ds = DataSourceSpec {
            id: 301,
            name: "sf_test".into(),
            engine_type: EngineType::Snowflake,
            host: "127.0.0.1".into(),
            port: addr.port(),
            http_port: Some(addr.port()),
            username: "svc_cdc".into(),
            password: "pat-secret-token".into(),
            database: "PROD_DW".into(),
            protocol: Some("http".into()),
            verify_ssl: false,
            extra_config: extra,
        };
        let conn = SnowflakeConnector::new(&ds, &EffectiveAdvancedParams::default()).unwrap();
        let res = ResourceId::new("ANALYTICS", "ORDERS");

        conn.ping().await.unwrap();
        assert_eq!(conn.list_namespaces().await.unwrap(), vec!["ANALYTICS", "PUBLIC"]);
        assert_eq!(conn.list_resources("ANALYTICS").await.unwrap(), vec!["ORDERS"]);
        let schema = conn.introspect_schema(&res).await.unwrap();
        assert_eq!(schema.primary_keys, vec!["ID"]);
        assert_eq!(conn.count_rows(&res, None).await.unwrap(), Some(2));

        // Upsert (MERGE INTO) + Delete
        let events = vec![
            (
                DmlOp::Insert,
                RowRecord {
                    columns: vec!["ID".into(), "AMOUNT".into()],
                    values: vec![CellValue::Int(100), CellValue::Decimal("88.88".into())],
                },
            ),
            (
                DmlOp::Delete,
                RowRecord {
                    columns: vec!["ID".into()],
                    values: vec![CellValue::Int(100)],
                },
            ),
        ];
        let out = conn
            .write_batch(&res, &events, WriteMode::Upsert, Some(&schema), false)
            .await
            .unwrap();
        assert_eq!(out.written_rows, 2);

        // Async 202 + multi-partition read_split
        let splits = conn.plan_splits(&res, None, None, 1).await.unwrap();
        let collected = Arc::new(Mutex::new(Vec::<RowRecord>::new()));
        let cc = collected.clone();
        let mut cb: BatchCallback<'_> = Box::new(move |batch| {
            let c = cc.clone();
            Box::pin(async move {
                c.lock().await.extend(batch);
                Ok(())
            })
        });
        let read_n = conn.read_split(&res, &[], &splits[0], 10, &mut cb).await.unwrap();
        assert_eq!(read_n, 2);
        let rows = collected.lock().await;
        assert_eq!(rows[0].get("ID"), Some(&CellValue::Int(1)));
        assert_eq!(rows[1].get("AMOUNT"), Some(&CellValue::Decimal("25.75".into())));

        let g = state.lock().await;
        assert_eq!(g.poll_count, 1);
        assert!(g.statements.iter().any(|s| s.starts_with("MERGE INTO")));
        assert!(g.statements.iter().any(|s| s.starts_with("DELETE FROM")));
        assert_eq!(g.auth_headers[0].as_deref(), Some("Bearer pat-secret-token"));
    }

    #[test]
    fn sf1_sf3_sf7_escaping_decimal_and_jsonv2_cell_decoding() {
        // SF-1: escape backslashes before single quotes
        assert_eq!(escape_sf_string("a\\b'c\\'"), "'a\\\\b''c\\\\'''");

        // SF-7: strict decimal validation
        assert_eq!(format_sf_literal(&CellValue::Decimal("12.34".into())), "12.34");
        assert_eq!(format_sf_literal(&CellValue::Decimal("-0.5".into())), "-0.5");
        assert_eq!(format_sf_literal(&CellValue::Decimal("--".into())), "'--'");
        assert_eq!(format_sf_literal(&CellValue::Decimal(".".into())), "'.'");
        assert_eq!(format_sf_literal(&CellValue::Decimal("1..2".into())), "'1..2'");
        assert_eq!(format_sf_literal(&CellValue::Decimal("1-2".into())), "'1-2'");

        // SF-3: Snowflake SQL API v2 jsonv2 decoders
        let rt = |ty: &str| SfRowType {
            name: "c".into(),
            col_type: ty.into(),
            scale: None,
        };
        assert_eq!(
            decode_sf_cell(Some("0".into()), Some(&rt("date"))),
            CellValue::String("1970-01-01".into())
        );
        assert_eq!(
            decode_sf_cell(Some("19723".into()), Some(&rt("date"))),
            CellValue::String("2024-01-01".into())
        );
        assert_eq!(
            decode_sf_cell(Some("-1".into()), Some(&rt("date"))),
            CellValue::String("1969-12-31".into())
        );
        assert_eq!(
            decode_sf_cell(Some("0".into()), Some(&rt("time"))),
            CellValue::String("00:00:00".into())
        );
        assert_eq!(
            decode_sf_cell(Some("3661.123000000".into()), Some(&rt("time"))),
            CellValue::String("01:01:01.123".into())
        );
        assert_eq!(
            decode_sf_cell(Some("1704067200.123000000".into()), Some(&rt("timestamp_ntz"))),
            CellValue::String("2024-01-01T00:00:00.123".into())
        );
        assert_eq!(
            decode_sf_cell(Some("-0.500000000".into()), Some(&rt("timestamp_ntz"))),
            CellValue::String("1969-12-31T23:59:59.500".into())
        );
        assert_eq!(
            decode_sf_cell(Some("1704067200.000000000".into()), Some(&rt("timestamp_ltz"))),
            CellValue::String("2024-01-01T00:00:00Z".into())
        );
        assert_eq!(
            decode_sf_cell(Some("1704067200.500000000 1920".into()), Some(&rt("timestamp_tz"))),
            CellValue::String("2024-01-01T08:00:00.500+08:00".into())
        );
        assert_eq!(
            decode_sf_cell(Some("1704067200.000000000 1140".into()), Some(&rt("timestamp_tz"))),
            CellValue::String("2023-12-31T19:00:00-05:00".into())
        );
        assert_eq!(
            decode_sf_cell(Some("48656C6C6F".into()), Some(&rt("binary"))),
            CellValue::Bytes(b"Hello".to_vec())
        );
    }

    #[tokio::test]
    async fn sf2_sf4_sf5_sf7_parse_json_insert_null_split_merge_dedup_and_delete_checks() {
        #[derive(Default)]
        struct St {
            statements: Vec<String>,
            timeouts_seen: Vec<u64>,
        }

        async fn post_stmt(
            State(st): State<Arc<Mutex<St>>>,
            Json(body): Json<JsonValue>,
        ) -> (StatusCode, Json<JsonValue>) {
            let sql = body
                .get("statement")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string();
            let mut g = st.lock().await;
            if let Some(t) = body.get("timeout").and_then(|v| v.as_u64()) {
                g.timeouts_seen.push(t);
            }
            g.statements.push(sql.clone());
            let upper = sql.trim().to_ascii_uppercase();
            if upper.starts_with("DESCRIBE TABLE") {
                return (
                    StatusCode::OK,
                    Json(serde_json::json!({
                        "statementHandle": "h-desc",
                        "resultSetMetaData": {
                            "rowType": [
                                {"name":"name","type":"text"},
                                {"name":"type","type":"text"},
                                {"name":"kind","type":"text"},
                                {"name":"null?","type":"text"},
                                {"name":"default","type":"text"},
                                {"name":"primary key","type":"text"}
                            ],
                            "partitionInfo": [{}]
                        },
                        "data": [
                            ["ID","NUMBER(38,0)","COLUMN","Y",null,"N"],
                            ["AMOUNT","NUMBER(18,2)","COLUMN","Y",null,"N"],
                            ["PAYLOAD","VARIANT","COLUMN","Y",null,"N"]
                        ]
                    })),
                );
            }
            if upper.starts_with("SELECT MIN(") {
                return (
                    StatusCode::OK,
                    Json(serde_json::json!({
                        "statementHandle": "h-min",
                        "resultSetMetaData": { "rowType": [], "partitionInfo": [{}] },
                        "data": [["1", "100", "10", "8"]]
                    })),
                );
            }
            (
                StatusCode::OK,
                Json(serde_json::json!({
                    "statementHandle": "h-ok",
                    "resultSetMetaData": { "rowType": [], "partitionInfo": [] },
                    "data": []
                })),
            )
        }

        let st = Arc::new(Mutex::new(St::default()));
        let app = Router::new()
            .route("/api/v2/statements", post(post_stmt))
            .with_state(st.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let ds = DataSourceSpec {
            id: 302,
            name: "sf_fix".into(),
            engine_type: EngineType::Snowflake,
            host: "127.0.0.1".into(),
            port: addr.port(),
            http_port: Some(addr.port()),
            username: String::new(),
            password: "tok".into(),
            database: "PROD".into(),
            protocol: Some("http".into()),
            verify_ssl: false,
            extra_config: BTreeMap::new(),
        };
        let adv = EffectiveAdvancedParams {
            query_timeout_secs: 15,
            ..Default::default()
        };
        let conn = SnowflakeConnector::new(&ds, &adv).unwrap();
        let res = ResourceId::new("PUBLIC", "EVENTS");

        // SF-4: nullable split_key appends IS NULL split combined with base_filter
        let splits = conn
            .plan_splits(&res, Some("ID"), Some("STATUS = 'A'"), 2)
            .await
            .unwrap();
        assert_eq!(splits.len(), 3);
        let null_where = splits[2].spec["where_clause"].as_str().unwrap();
        assert_eq!(null_where, "(STATUS = 'A') AND (\"ID\" IS NULL)");

        let target_schema = TableSchema {
            database: "PUBLIC".into(),
            table: "EVENTS".into(),
            columns: vec![
                ColumnSchema::from_raw_type("ID", "NUMBER(38,0)"),
                ColumnSchema::from_raw_type("SUB_ID", "VARCHAR"),
                ColumnSchema::from_raw_type("PAYLOAD", "VARIANT"),
            ],
            primary_keys: vec!["ID".into(), "SUB_ID".into()],
            unique_keys: vec![],
            comment: None,
            table_model: Some("SNOWFLAKE".into()),
        };

        // SF-2: INSERT with PARSE_JSON uses SELECT ... UNION ALL SELECT ... (not VALUES)
        let json_events = vec![
            (
                DmlOp::Insert,
                RowRecord {
                    columns: vec!["id".into(), "payload".into()],
                    values: vec![
                        CellValue::Int(1),
                        CellValue::Json(serde_json::json!({"k": "v"})),
                    ],
                },
            ),
            (
                DmlOp::Insert,
                RowRecord {
                    columns: vec!["id".into(), "payload".into()],
                    values: vec![
                        CellValue::Int(2),
                        CellValue::Array(vec![CellValue::Int(10)]),
                    ],
                },
            ),
        ];
        conn.write_batch(
            &res,
            &json_events,
            WriteMode::Append,
            Some(&target_schema),
            false,
        )
        .await
        .unwrap();

        // SF-5: MERGE deduplicates by PK tuple (keeping latest) & resolves target column case consistently
        let merge_events = vec![
            (
                DmlOp::Insert,
                RowRecord {
                    columns: vec!["id".into(), "sub_id".into(), "payload".into()],
                    values: vec![
                        CellValue::Int(1),
                        CellValue::String("a".into()),
                        CellValue::Json(serde_json::json!({"v": 1})),
                    ],
                },
            ),
            (
                DmlOp::Update,
                RowRecord {
                    columns: vec!["id".into(), "sub_id".into(), "payload".into()],
                    values: vec![
                        CellValue::Int(1),
                        CellValue::String("a".into()),
                        CellValue::Json(serde_json::json!({"v": 2})),
                    ],
                },
            ),
        ];
        conn.write_batch(
            &res,
            &merge_events,
            WriteMode::Upsert,
            Some(&target_schema),
            false,
        )
        .await
        .unwrap();

        // SF-7: Composite PK Delete with NULL emits IS NULL
        let del_events = vec![(
            DmlOp::Delete,
            RowRecord {
                columns: vec!["id".into(), "sub_id".into()],
                values: vec![CellValue::Int(7), CellValue::Null],
            },
        )];
        conn.write_batch(
            &res,
            &del_events,
            WriteMode::Upsert,
            Some(&target_schema),
            false,
        )
        .await
        .unwrap();

        // SF-7: Delete with empty PKs in non-Append mode returns explicit Err
        let mut no_pk_schema = target_schema.clone();
        no_pk_schema.primary_keys.clear();
        assert!(conn
            .write_batch(
                &res,
                &del_events,
                WriteMode::Upsert,
                Some(&no_pk_schema),
                false
            )
            .await
            .is_err());

        let g = st.lock().await;
        // SF-6: server timeout matches configured 15s (not forced to 30s)
        assert!(g.timeouts_seen.iter().all(|&t| t == 15));
        assert!(g.statements.iter().any(|s| {
            s.contains("INSERT INTO \"PROD\".\"PUBLIC\".\"EVENTS\" (\"ID\", \"PAYLOAD\") SELECT 1, PARSE_JSON(")
                && s.contains(" UNION ALL SELECT 2, PARSE_JSON(")
                && !s.contains("VALUES")
        }));
        let merge_sql = g
            .statements
            .iter()
            .find(|s| s.starts_with("MERGE INTO"))
            .unwrap();
        assert!(merge_sql.contains("AS \"ID\""));
        assert!(merge_sql.contains("AS \"SUB_ID\""));
        assert!(merge_sql.contains("AS \"PAYLOAD\""));
        assert!(merge_sql.contains("T.\"ID\" = S.\"ID\" AND T.\"SUB_ID\" = S.\"SUB_ID\""));
        assert!(merge_sql.contains("UPDATE SET T.\"PAYLOAD\" = S.\"PAYLOAD\""));
        // Only latest event ({"v":2}) present; duplicate ({"v":1}) deduplicated away
        assert!(!merge_sql.contains("\"v\":1"));
        assert!(merge_sql.contains("\"v\":2"));
        assert!(g.statements.iter().any(|s| {
            s.contains("DELETE FROM \"PROD\".\"PUBLIC\".\"EVENTS\" WHERE (\"ID\" = 7 AND \"SUB_ID\" IS NULL)")
        }));
    }

    #[tokio::test]
    async fn sf6_partition_202_polling_streaming_empty_handle_cancel_and_body_err() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        #[derive(Default)]
        struct AsyncSt {
            part1_calls: usize,
            cancel_calls: usize,
        }

        async fn post_stmt(
            Json(body): Json<JsonValue>,
        ) -> (StatusCode, Json<JsonValue>) {
            let sql = body
                .get("statement")
                .and_then(|v| v.as_str())
                .unwrap_or("");
            if sql.contains("EMPTY_HANDLE") {
                return (
                    StatusCode::ACCEPTED,
                    Json(serde_json::json!({
                        "statementHandle": "",
                        "message": "missing handle"
                    })),
                );
            }
            if sql.contains("TIMEOUT_QUERY") {
                return (
                    StatusCode::ACCEPTED,
                    Json(serde_json::json!({
                        "statementHandle": "h-timeout",
                        "message": "still running"
                    })),
                );
            }
            // Multi-partition immediate partition 0
            (
                StatusCode::OK,
                Json(serde_json::json!({
                    "statementHandle": "h-part202",
                    "resultSetMetaData": {
                        "rowType": [{"name":"ID","type":"fixed","scale":0}],
                        "partitionInfo": [{"rowCount":1},{"rowCount":1}]
                    },
                    "data": [["10"]]
                })),
            )
        }

        async fn get_stmt(
            State(st): State<Arc<Mutex<AsyncSt>>>,
            AxumPath(handle): AxumPath<String>,
            Query(params): Query<HashMap<String, String>>,
        ) -> (StatusCode, Json<JsonValue>) {
            if handle == "h-timeout" {
                return (
                    StatusCode::ACCEPTED,
                    Json(serde_json::json!({
                        "statementHandle": "h-timeout",
                        "message": "still running"
                    })),
                );
            }
            let part = params
                .get("partition")
                .and_then(|s| s.parse::<usize>().ok())
                .unwrap_or(0);
            if part == 1 {
                let mut g = st.lock().await;
                g.part1_calls += 1;
                if g.part1_calls == 1 {
                    return (
                        StatusCode::ACCEPTED,
                        Json(serde_json::json!({
                            "statementHandle": "h-part202",
                            "message": "partition preparing"
                        })),
                    );
                }
                return (
                    StatusCode::OK,
                    Json(serde_json::json!({
                        "statementHandle": "h-part202",
                        "data": [["20"]]
                    })),
                );
            }
            (StatusCode::NOT_FOUND, Json(serde_json::json!({})))
        }

        async fn cancel_stmt(
            State(st): State<Arc<Mutex<AsyncSt>>>,
            AxumPath(_handle): AxumPath<String>,
        ) -> (StatusCode, Json<JsonValue>) {
            st.lock().await.cancel_calls += 1;
            (StatusCode::OK, Json(serde_json::json!({"message": "cancelled"})))
        }

        let st = Arc::new(Mutex::new(AsyncSt::default()));
        let app = Router::new()
            .route("/api/v2/statements", post(post_stmt))
            .route("/api/v2/statements/{handle}", get(get_stmt))
            .route("/api/v2/statements/{handle}/cancel", post(cancel_stmt))
            .with_state(st.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let ds = DataSourceSpec {
            id: 303,
            name: "sf_async".into(),
            engine_type: EngineType::Snowflake,
            host: "127.0.0.1".into(),
            port: addr.port(),
            http_port: Some(addr.port()),
            username: String::new(),
            password: "tok".into(),
            database: "PROD".into(),
            protocol: Some("http".into()),
            verify_ssl: false,
            extra_config: BTreeMap::new(),
        };
        let mut conn =
            SnowflakeConnector::new(&ds, &EffectiveAdvancedParams::default()).unwrap();
        let res = ResourceId::new("PUBLIC", "T");

        // 1. Partition 1 returning 202 then 200 is polled (never dropped!) & streamed per batch
        let split = SplitPlan {
            split_id: 0,
            description: "s".into(),
            spec: serde_json::to_value(SfSplitSpec { where_clause: None }).unwrap(),
            estimated_rows: None,
        };
        let batch_log = Arc::new(Mutex::new(Vec::<(usize, usize)>::new()));
        let bl_c = batch_log.clone();
        let st_c = st.clone();
        let mut cb: BatchCallback<'_> = Box::new(move |batch| {
            let bl = bl_c.clone();
            let s = st_c.clone();
            Box::pin(async move {
                let p1_seen_so_far = s.lock().await.part1_calls;
                bl.lock().await.push((batch.len(), p1_seen_so_far));
                Ok(())
            })
        });
        let total = conn.read_split(&res, &[], &split, 1, &mut cb).await.unwrap();
        assert_eq!(total, 2);
        // First batch (partition 0) was emitted BEFORE partition 1 was even fetched!
        assert_eq!(*batch_log.lock().await, vec![(1, 0), (1, 2)]);

        // 2. Empty statementHandle on 202 fails fast
        assert!(conn.execute_statement("SELECT EMPTY_HANDLE").await.is_err());

        // 3. Timeout triggers best-effort /cancel
        conn.timeout = Duration::from_millis(300);
        assert!(conn.execute_statement("SELECT TIMEOUT_QUERY").await.is_err());
        assert_eq!(st.lock().await.cancel_calls, 1);

        // 4. Truncated 200 OK body propagates Err (never unwrap_or_default)
        let bad_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let bad_port = bad_listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            if let Ok((mut sock, _)) = bad_listener.accept().await {
                let mut buf = [0u8; 4096];
                let _ = sock.read(&mut buf).await;
                let _ = sock
                    .write_all(
                        b"HTTP/1.1 200 OK\r\nContent-Length: 500\r\nConnection: close\r\n\r\n{\"partial\":",
                    )
                    .await;
            }
        });
        let mut ds_bad = ds.clone();
        ds_bad.port = bad_port;
        ds_bad.http_port = Some(bad_port);
        let conn_bad =
            SnowflakeConnector::new(&ds_bad, &EffectiveAdvancedParams::default()).unwrap();
        assert!(conn_bad.execute_statement("SELECT 1").await.is_err());
    }

    #[test]
    fn snowflake_binary_hex_typed_union_nulls_and_integer_split_gate() {
        assert_eq!(
            format_sf_literal(&CellValue::Bytes(vec![0xde, 0xad, 0xbe, 0xef])),
            "TO_BINARY('deadbeef', 'HEX')"
        );
        assert_eq!(
            format_sf_union_cell(Some(&CellValue::Null), SfSemiStructuredKind::Variant, false),
            "CAST(NULL AS VARIANT)"
        );
        assert_eq!(
            format_sf_union_cell(Some(&CellValue::Null), SfSemiStructuredKind::Array, false),
            "CAST(NULL AS ARRAY)"
        );
        assert_eq!(
            format_sf_union_cell(Some(&CellValue::Null), SfSemiStructuredKind::Object, false),
            "CAST(NULL AS OBJECT)"
        );
        assert_eq!(
            format_sf_union_cell(
                Some(&CellValue::Array(vec![CellValue::Int(1)])),
                SfSemiStructuredKind::Array,
                false
            ),
            "(PARSE_JSON('[1]'))::ARRAY"
        );
        assert_eq!(
            format_sf_union_cell(
                Some(&CellValue::Json(serde_json::json!({"a": 1}))),
                SfSemiStructuredKind::Object,
                false
            ),
            "(PARSE_JSON('{\"a\":1}'))::OBJECT"
        );
        assert_eq!(
            format_sf_union_cell(Some(&CellValue::Int(42)), SfSemiStructuredKind::Variant, false),
            "TO_VARIANT(42)"
        );
        assert_eq!(
            format_sf_union_cell(None, SfSemiStructuredKind::None, true),
            "CAST(NULL AS BINARY)"
        );
        assert_eq!(
            format_sf_union_cell(None, SfSemiStructuredKind::None, false),
            "NULL"
        );
        assert_eq!(
            split_sf_sql_statements("ALTER SESSION SET TIMEZONE = 'UTC'; CALL sp('a;b');"),
            vec![
                "ALTER SESSION SET TIMEZONE = 'UTC'".to_string(),
                "CALL sp('a;b')".to_string()
            ]
        );

        let int_num = ColumnSchema::from_raw_type("ID", "NUMBER(38,0)");
        assert!(is_sf_integer_col(&int_num));

        let dec_num = ColumnSchema::from_raw_type("AMT", "NUMBER(18,2)");
        assert!(!is_sf_integer_col(&dec_num));

        let str_col = ColumnSchema::from_raw_type("CODE", "VARCHAR(32)");
        assert!(!is_sf_integer_col(&str_col));
    }

    #[tokio::test]
    async fn snowflake_ensure_resource_rejects_injected_column_type_override() {
        let ds = DataSourceSpec {
            id: 88,
            name: "sf_val".into(),
            engine_type: EngineType::Snowflake,
            protocol: Some("http".into()),
            host: "127.0.0.1".into(),
            port: 1,
            http_port: Some(1),
            database: "ANALYTICS".into(),
            username: "u".into(),
            password: "tok".into(),
            verify_ssl: false,
            extra_config: BTreeMap::new(),
        };
        let conn = SnowflakeConnector::new(&ds, &EffectiveAdvancedParams::default()).unwrap();
        let mut col_ov = BTreeMap::new();
        col_ov.insert("id".into(), "NUMBER; DROP TABLE users".into());
        let opts = CreateTableOptions {
            source_engine: EngineType::Mysql,
            target_engine: EngineType::Snowflake,
            target_db: "PUBLIC".into(),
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
        assert!(
            conn.ensure_resource(&ResourceId::new("PUBLIC", "t"), &schema, &opts)
                .await
                .is_err()
        );
    }

    #[test]
    fn snowflake_unique_keys_preserve_composite_constraints_and_exclude_nullable_columns() {
        let mut c_tenant = ColumnSchema::from_raw_type("tenant_id", "NUMBER");
        c_tenant.nullable = false;
        let mut c_order = ColumnSchema::from_raw_type("order_id", "NUMBER");
        c_order.nullable = false;
        let mut c_email = ColumnSchema::from_raw_type("email", "VARCHAR");
        c_email.nullable = true;
        let cols = vec![c_tenant, c_order, c_email];

        let show_uk = SfQueryResult {
            row_types: vec![
                SfRowType { name: "column_name".into(), col_type: "text".into(), scale: None },
                SfRowType { name: "key_sequence".into(), col_type: "fixed".into(), scale: None },
                SfRowType { name: "constraint_name".into(), col_type: "text".into(), scale: None },
            ],
            rows: vec![
                vec![Some("order_id".into()), Some("2".into()), Some("UK_TENANT_ORDER".into())],
                vec![Some("tenant_id".into()), Some("1".into()), Some("UK_TENANT_ORDER".into())],
                vec![Some("email".into()), Some("1".into()), Some("UK_NULLABLE_EMAIL".into())],
            ],
        };
        let uks = extract_snowflake_non_null_unique_keys(
            Some(&show_uk),
            &[
                ("tenant_id".into(), false),
                ("order_id".into(), false),
                ("email".into(), true),
            ],
            &cols,
        );
        assert_eq!(
            uks,
            vec![vec!["tenant_id".to_string(), "order_id".to_string()]],
            "composite UK must stay grouped in key_sequence order and nullable UK must be dropped"
        );

        // Fallback without SHOW UNIQUE KEYS: >1 DESCRIBE UK columns must NEVER split into single-column keys
        let fallback_multi = extract_snowflake_non_null_unique_keys(
            None,
            &[("tenant_id".into(), false), ("order_id".into(), false)],
            &cols,
        );
        assert!(fallback_multi.is_empty());

        // Fallback with exactly 1 nullable UK column must also be rejected
        let fallback_nullable =
            extract_snowflake_non_null_unique_keys(None, &[("email".into(), true)], &cols);
        assert!(fallback_nullable.is_empty());

        // Fallback with exactly 1 non-null UK column is unambiguously single-column
        let fallback_single =
            extract_snowflake_non_null_unique_keys(None, &[("tenant_id".into(), false)], &cols);
        assert_eq!(fallback_single, vec![vec!["tenant_id".to_string()]]);
    }
}
