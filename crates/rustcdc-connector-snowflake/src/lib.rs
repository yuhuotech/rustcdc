use anyhow::{anyhow, Context, Result};
use async_trait::async_trait;
use reqwest::header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE, USER_AGENT};
use reqwest::{Client, StatusCode};
use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;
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
    format!("'{}'", val.replace('\'', "''"))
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
            if !t.is_empty()
                && t.chars()
                    .all(|c| c.is_ascii_digit() || matches!(c, '+' | '-' | '.'))
            {
                t.to_string()
            } else {
                escape_sf_string(s)
            }
        }
        CellValue::String(s) => escape_sf_string(s),
        CellValue::Bytes(b) => escape_sf_string(&String::from_utf8_lossy(b)),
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

struct SfQueryResult {
    row_types: Vec<SfRowType>,
    rows: Vec<Vec<Option<String>>>,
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
        let http = Client::builder()
            .timeout(timeout)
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

    async fn execute_statement(&self, sql: &str) -> Result<SfQueryResult> {
        let url = format!("{}/api/v2/statements", self.base_url);
        let mut body = serde_json::json!({
            "statement": sql,
            "timeout": self.timeout.as_secs().max(30),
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
        let mut text = resp.text().await.unwrap_or_default();

        if status != StatusCode::OK && status != StatusCode::ACCEPTED {
            let preview: String = text.chars().take(400).collect();
            return Err(anyhow!(
                "Snowflake SQL API error (status={}): {}",
                status.as_u16(),
                preview
            ));
        }
        let mut parsed: SfStatementResponse = serde_json::from_str(&text)
            .with_context(|| format!("invalid Snowflake SQL API response: {}", text))?;

        // Poll async statement handle if Snowflake returned 202 Accepted
        let deadline = Instant::now() + self.timeout;
        while status == StatusCode::ACCEPTED {
            if Instant::now() >= deadline {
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
            let poll_resp = self.apply_headers(self.http.get(&poll_url)).send().await?;
            status = poll_resp.status();
            text = poll_resp.text().await.unwrap_or_default();
            if status != StatusCode::OK && status != StatusCode::ACCEPTED {
                let preview: String = text.chars().take(400).collect();
                return Err(anyhow!(
                    "Snowflake statement poll error (status={}): {}",
                    status.as_u16(),
                    preview
                ));
            }
            parsed = serde_json::from_str(&text)
                .with_context(|| format!("invalid Snowflake poll response: {}", text))?;
        }

        let meta = parsed.result_set_meta_data.unwrap_or(SfResultMeta {
            row_type: Vec::new(),
            partition_info: Vec::new(),
        });
        let mut all_rows = parsed.data;
        let partition_count = meta.partition_info.len();
        if partition_count > 1 && !parsed.statement_handle.is_empty() {
            for p in 1..partition_count {
                let part_url = format!(
                    "{}/api/v2/statements/{}?partition={}",
                    self.base_url, parsed.statement_handle, p
                );
                let part_resp = self.apply_headers(self.http.get(&part_url)).send().await?;
                if !part_resp.status().is_success() {
                    let code = part_resp.status().as_u16();
                    let err_body = part_resp.text().await.unwrap_or_default();
                    return Err(anyhow!(
                        "Snowflake partition {} fetch failed (status={}): {}",
                        p,
                        code,
                        err_body
                    ));
                }
                let part_parsed: SfStatementResponse = part_resp.json().await?;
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

        let mut columns = Vec::with_capacity(desc.rows.len());
        let mut primary_keys = Vec::new();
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
            let mut col = ColumnSchema::from_raw_type(&name, &raw_type);
            col.nullable = nullable && !is_pk;
            col.is_primary_key = is_pk;
            if is_pk {
                primary_keys.push(name);
            }
            columns.push(col);
        }

        Ok(TableSchema {
            database: self.resolve_schema(resource),
            table: resource.name.clone(),
            columns,
            primary_keys,
            unique_keys: Vec::new(),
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
        let sc = self.resolve_schema(resource);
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

        let mut sf_opts = opts.clone();
        sf_opts.target_engine = EngineType::Snowflake;
        sf_opts.target_db = sc;
        sf_opts.target_table = resource.name.clone();
        let ddl = build_create_table_ddl(source_schema, &sf_opts).ddl;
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
                let ki = escape_sf_ident(k);
                let w = base_filter
                    .map(|f| format!(" WHERE {}", f))
                    .unwrap_or_default();
                let sql = format!(
                    "SELECT MIN({k}), MAX({k}), COUNT(*) FROM {fq}{w}",
                    k = ki,
                    fq = self.fq_table(resource),
                    w = w
                );
                if let Ok(res) = self.execute_statement(&sql).await {
                    if let Some(row) = res.rows.first() {
                        let lo = row.first().and_then(|v| v.as_deref()).and_then(|s| s.parse::<i64>().ok());
                        let hi = row.get(1).and_then(|v| v.as_deref()).and_then(|s| s.parse::<i64>().ok());
                        let cnt = row.get(2).and_then(|v| v.as_deref()).and_then(|s| s.parse::<u64>().ok()).unwrap_or(0);
                        if let (Some(lo), Some(hi)) = (lo, hi) {
                            if cnt > 0 && hi > lo {
                                let parts = (concurrency as i128).min((hi as i128 - lo as i128) + 1);
                                let span = (hi as i128 - lo as i128) + 1;
                                let step = (span + parts - 1) / parts;
                                let mut splits = Vec::with_capacity(parts as usize);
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
                                if !splits.is_empty() {
                                    return Ok(splits);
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
        let res = self.execute_statement(&sql).await?;
        let col_names: Vec<String> = if !res.row_types.is_empty() {
            res.row_types.iter().map(|rt| rt.name.clone()).collect()
        } else {
            columns.to_vec()
        };

        let chunk_sz = batch_size.max(1);
        let mut buf = Vec::with_capacity(chunk_sz);
        let mut total = 0u64;
        for row in res.rows {
            let mut vals = Vec::with_capacity(col_names.len());
            for (idx, cell) in row.into_iter().enumerate() {
                vals.push(decode_sf_cell(cell, res.row_types.get(idx)));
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
            self.execute_statement(sql).await?;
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
            .map(|s| s.primary_keys.clone())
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
                if mode == WriteMode::Append || pks.is_empty() {
                    continue;
                }
                let del_run = &events[start..pos];
                for chunk in del_run.chunks(SF_DELETE_CHUNK_ROWS) {
                    let pred = if pks.len() == 1 {
                        let pk = &pks[0];
                        let vals: Vec<String> = chunk
                            .iter()
                            .filter_map(|(_, r)| r.get(pk).map(format_sf_literal))
                            .collect();
                        if vals.is_empty() {
                            continue;
                        }
                        format!("{} IN ({})", escape_sf_ident(pk), vals.join(", "))
                    } else {
                        let conds: Vec<String> = chunk
                            .iter()
                            .map(|(_, r)| {
                                let parts: Vec<String> = pks
                                    .iter()
                                    .map(|pk| {
                                        let lit = r
                                            .get(pk)
                                            .map(format_sf_literal)
                                            .unwrap_or_else(|| "NULL".into());
                                        format!("{} = {}", escape_sf_ident(pk), lit)
                                    })
                                    .collect();
                                format!("({})", parts.join(" AND "))
                            })
                            .collect();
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
            let use_merge = mode != WriteMode::Append
                && !pks.is_empty()
                && pks
                    .iter()
                    .all(|pk| run_cols.iter().any(|c| c.eq_ignore_ascii_case(pk)));

            if use_merge {
                let non_pks: Vec<&String> = run_cols
                    .iter()
                    .filter(|c| !pks.iter().any(|pk| pk.eq_ignore_ascii_case(c)))
                    .collect();
                let on_clause = pks
                    .iter()
                    .map(|pk| {
                        let id = escape_sf_ident(pk);
                        format!("T.{id} = S.{id}")
                    })
                    .collect::<Vec<_>>()
                    .join(" AND ");
                let insert_cols = run_cols
                    .iter()
                    .map(|c| escape_sf_ident(c))
                    .collect::<Vec<_>>()
                    .join(", ");
                let insert_vals = run_cols
                    .iter()
                    .map(|c| format!("S.{}", escape_sf_ident(c)))
                    .collect::<Vec<_>>()
                    .join(", ");
                let update_clause = if non_pks.is_empty() {
                    String::new()
                } else {
                    let sets = non_pks
                        .iter()
                        .map(|c| {
                            let id = escape_sf_ident(c);
                            format!("T.{id} = S.{id}")
                        })
                        .collect::<Vec<_>>()
                        .join(", ");
                    format!(" WHEN MATCHED THEN UPDATE SET {}", sets)
                };
                for chunk in run.chunks(SF_MERGE_CHUNK_ROWS) {
                    let union_rows: Vec<String> = chunk
                        .iter()
                        .map(|(_, r)| {
                            let exprs: Vec<String> = run_cols
                                .iter()
                                .map(|c| {
                                    let lit = r
                                        .get(c)
                                        .map(format_sf_literal)
                                        .unwrap_or_else(|| "NULL".into());
                                    format!("{} AS {}", lit, escape_sf_ident(c))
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
                let cols_sql = run_cols
                    .iter()
                    .map(|c| escape_sf_ident(c))
                    .collect::<Vec<_>>()
                    .join(", ");
                for chunk in run.chunks(SF_INSERT_CHUNK_ROWS) {
                    let tuples: Vec<String> = chunk
                        .iter()
                        .map(|(_, r)| {
                            let vals: Vec<String> = run_cols
                                .iter()
                                .map(|c| {
                                    r.get(c)
                                        .map(format_sf_literal)
                                        .unwrap_or_else(|| "NULL".into())
                                })
                                .collect();
                            format!("({})", vals.join(", "))
                        })
                        .collect();
                    let sql = format!("INSERT INTO {} ({}) VALUES {}", fq, cols_sql, tuples.join(", "));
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
            self.execute_statement(sql).await?;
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
}
