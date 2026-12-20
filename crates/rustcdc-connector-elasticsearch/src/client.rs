use crate::mapping::extract_nested_path;
use anyhow::{anyhow, Context, Result};
use base64::engine::general_purpose::STANDARD as BASE64;
use base64::Engine;
use reqwest::header::{HeaderMap, HeaderValue, AUTHORIZATION, CONTENT_TYPE};
use reqwest::Client;
use serde_json::Value as JsonValue;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;
use tracing::warn;
use rustcdc_connector_api::{
    BatchSink, BatchSource, CatalogClient, ConnectorCapabilities, ConnectorFactory,
    StreamingSource,
};
use rustcdc_protocol::{
    CellValue, DataSourceSpec, EffectiveAdvancedParams, EngineType, ResourceId, RowRecord,
};

/// Pure-Rust Elasticsearch 7.x / 8.x connector using workspace `reqwest` (rustls).
#[derive(Clone)]
pub struct ElasticsearchConnector {
    pub(crate) http: Client,
    pub(crate) base_url: String,
    auth_header: Option<HeaderValue>,
    pub(crate) ds: DataSourceSpec,
}

impl ElasticsearchConnector {
    pub fn new(ds: &DataSourceSpec, adv: &EffectiveAdvancedParams) -> Result<Self> {
        let timeout_secs = adv.query_timeout_secs.max(30);
        let http = Client::builder()
            .connect_timeout(Duration::from_secs(15))
            .timeout(Duration::from_secs(timeout_secs))
            .pool_max_idle_per_host(16)
            .redirect(reqwest::redirect::Policy::none())
            .danger_accept_invalid_certs(!ds.verify_ssl)
            .build()
            .context("failed to build Elasticsearch HTTP client")?;

        let scheme = match ds.protocol.as_deref().map(str::trim) {
            Some(p) if p.eq_ignore_ascii_case("https") => "https",
            Some(p) if p.eq_ignore_ascii_case("http") => "http",
            _ if ds.verify_ssl => "https",
            _ => "http",
        };
        let host = if ds.host.contains(':') && !ds.host.starts_with('[') {
            format!("[{}]", ds.host.trim())
        } else {
            ds.host.trim().to_string()
        };
        let port = ds.http_port.unwrap_or(ds.port);
        let base_url = format!("{}://{}:{}", scheme, host, port);

        let auth_header = if let Some(api_key) = ds
            .extra_config
            .get("api_key")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            Some(HeaderValue::from_str(&format!("ApiKey {}", api_key))?)
        } else if let Some(token) = ds
            .extra_config
            .get("bearer_token")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            Some(HeaderValue::from_str(&format!("Bearer {}", token))?)
        } else if !ds.username.trim().is_empty() || !ds.password.is_empty() {
            let encoded = BASE64.encode(format!("{}:{}", ds.username, ds.password));
            Some(HeaderValue::from_str(&format!("Basic {}", encoded))?)
        } else {
            None
        };

        Ok(Self {
            http,
            base_url,
            auth_header,
            ds: ds.clone(),
        })
    }

    pub(crate) fn base_headers(&self, content_type: &'static str) -> HeaderMap {
        let mut h = HeaderMap::new();
        h.insert(CONTENT_TYPE, HeaderValue::from_static(content_type));
        if let Some(auth) = &self.auth_header {
            h.insert(AUTHORIZATION, auth.clone());
        }
        h
    }

    pub(crate) fn index_name(&self, resource: &ResourceId) -> String {
        let raw = if !resource.name.trim().is_empty() {
            resource.name.trim()
        } else {
            resource.namespace.trim()
        };
        if raw.is_empty() {
            return String::new();
        }
        let prefix = self
            .ds
            .extra_config
            .get("index_prefix")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty());
        match prefix {
            Some(p) if !raw.starts_with(p) => format!("{}{}", p, raw),
            _ => raw.to_string(),
        }
    }

    pub(crate) fn url(&self, path: &str) -> String {
        format!("{}/{}", self.base_url.trim_end_matches('/'), path.trim_start_matches('/'))
    }

    /// Detects ES `(major, minor)` version to select PIT+`_shard_doc`+`slice` (`>= 7.12`) vs Scroll (`< 7.12`).
    pub(crate) async fn detect_version(&self) -> Result<(u32, u32)> {
        let body = self
            .get_json_with_retry(
                &self.url("/"),
                &format!("Elasticsearch ping ({})", self.base_url),
            )
            .await
            .map_err(|(_, e)| e)?;
        let ver_str = body
            .pointer("/version/number")
            .and_then(|v| v.as_str())
            .unwrap_or("7.10.0");
        let mut parts = ver_str.split('.');
        let major = parts.next().and_then(|s| s.parse::<u32>().ok()).unwrap_or(7);
        let minor = parts.next().and_then(|s| s.parse::<u32>().ok()).unwrap_or(10);
        Ok((major, minor))
    }

    pub(crate) async fn get_json_with_retry(
        &self,
        url: &str,
        op_desc: &str,
    ) -> std::result::Result<JsonValue, (Option<u16>, anyhow::Error)> {
        let max_retries = parse_es_u64_config(&self.ds.extra_config, "search_max_retries")
            .unwrap_or(3)
            .min(10) as u32;
        let retry_base_ms = parse_es_u64_config(&self.ds.extra_config, "search_retry_base_ms")
            .unwrap_or(200)
            .clamp(10, 5_000);
        let mut attempt = 0u32;
        loop {
            match self
                .http
                .get(url)
                .headers(self.base_headers("application/json"))
                .send()
                .await
            {
                Ok(resp) => {
                    let status = resp.status();
                    let status_u16 = status.as_u16();
                    let txt = match resp.text().await {
                        Ok(t) => t,
                        Err(e) => {
                            if attempt < max_retries {
                                let delay = retry_base_ms.saturating_mul(1u64 << attempt.min(5));
                                warn!(
                                    "{} body read error (attempt {}/{}): {}; retrying in {}ms",
                                    op_desc,
                                    attempt + 1,
                                    max_retries,
                                    e,
                                    delay
                                );
                                tokio::time::sleep(Duration::from_millis(delay)).await;
                                attempt += 1;
                                continue;
                            }
                            return Err((
                                Some(status_u16),
                                anyhow::Error::from(e)
                                    .context(format!("{} body read failed (HTTP {})", op_desc, status)),
                            ));
                        }
                    };
                    if status.is_success() {
                        match serde_json::from_str::<JsonValue>(&txt) {
                            Ok(v) => return Ok(v),
                            Err(e) => {
                                return Err((
                                    Some(status_u16),
                                    anyhow!("{} returned non-JSON (HTTP {}): {}", op_desc, status, e),
                                ));
                            }
                        }
                    }
                    let retryable = crate::sink::is_es_retryable_status(status_u16, false);
                    let err = anyhow!("{} failed (HTTP {}): {}", op_desc, status, txt);
                    if retryable && attempt < max_retries {
                        let delay = retry_base_ms.saturating_mul(1u64 << attempt.min(5));
                        warn!(
                            "{} transient failure (attempt {}/{}, status={}): {}; retrying in {}ms",
                            op_desc,
                            attempt + 1,
                            max_retries,
                            status_u16,
                            err,
                            delay
                        );
                        tokio::time::sleep(Duration::from_millis(delay)).await;
                        attempt += 1;
                        continue;
                    }
                    return Err((Some(status_u16), err));
                }
                Err(err) => {
                    if attempt < max_retries {
                        let delay = retry_base_ms.saturating_mul(1u64 << attempt.min(5));
                        warn!(
                            "{} transport error (attempt {}/{}): {}; retrying in {}ms",
                            op_desc,
                            attempt + 1,
                            max_retries,
                            err,
                            delay
                        );
                        tokio::time::sleep(Duration::from_millis(delay)).await;
                        attempt += 1;
                        continue;
                    }
                    return Err((
                        None,
                        anyhow::Error::from(err).context(format!("{} request failed", op_desc)),
                    ));
                }
            }
        }
    }

    pub(crate) fn parse_filter_query(filter: Option<&str>) -> JsonValue {
        let Some(raw) = filter.map(str::trim).filter(|s| !s.is_empty()) else {
            return serde_json::json!({ "match_all": {} });
        };
        if raw.starts_with('{') {
            if let Ok(parsed) = serde_json::from_str::<JsonValue>(raw) {
                if parsed.get("query").is_some() {
                    return parsed["query"].clone();
                }
                return parsed;
            }
        }
        // Fallback: Lucene query_string syntax (e.g. `status:active AND created_at:[2026-01-01 TO *]`)
        serde_json::json!({ "query_string": { "query": raw } })
    }

    pub(crate) fn hit_to_row(hit: &JsonValue, columns: &[String]) -> RowRecord {
        let doc_id = hit.get("_id").and_then(|v| v.as_str()).unwrap_or_default();
        let doc_index = hit.get("_index").and_then(|v| v.as_str()).unwrap_or_default();
        let source = hit.get("_source").and_then(|v| v.as_object());

        if columns.is_empty() {
            let mut cols = vec!["_id".to_string()];
            let mut vals = vec![CellValue::String(doc_id.to_string())];
            if let Some(obj) = source {
                for (k, v) in obj {
                    cols.push(k.clone());
                    vals.push(CellValue::from_json_value(v.clone()));
                }
            }
            return RowRecord {
                columns: cols,
                values: vals,
            };
        }

        let mut vals = Vec::with_capacity(columns.len());
        for col in columns {
            if col == "_id" {
                vals.push(CellValue::String(doc_id.to_string()));
            } else if col == "_index" {
                vals.push(CellValue::String(doc_index.to_string()));
            } else if let Some(obj) = source {
                vals.push(extract_nested_path(obj, col));
            } else {
                vals.push(CellValue::Null);
            }
        }
        RowRecord {
            columns: columns.to_vec(),
            values: vals,
        }
    }

    pub(crate) async fn open_pit_detailed(&self, index: &str, keep_alive: &str) -> std::result::Result<String, (Option<u16>, anyhow::Error)> {
        let pit_resp = self
            .http
            .post(self.url(&format!(
                "{}/_pit?keep_alive={}",
                urlencoding_seg(index),
                keep_alive
            )))
            .headers(self.base_headers("application/json"))
            .send()
            .await
            .with_context(|| format!("ES open PIT failed for index '{}'", index))
            .map_err(|e| (None, e))?;
        let st = pit_resp.status();
        if !st.is_success() {
            let txt = pit_resp.text().await.unwrap_or_default();
            return Err((
                Some(st.as_u16()),
                anyhow!(
                    "ES open PIT failed for index '{}' (HTTP {}): {}",
                    index,
                    st,
                    txt
                ),
            ));
        }
        let pit_body: JsonValue = pit_resp
            .json()
            .await
            .map_err(|e| (Some(st.as_u16()), anyhow::Error::from(e)))?;
        pit_body
            .get("id")
            .and_then(|v| v.as_str())
            .map(str::to_string)
            .ok_or_else(|| (Some(st.as_u16()), anyhow!("ES _pit response missing id field")))
    }

    pub(crate) async fn open_pit(&self, index: &str, keep_alive: &str) -> Result<String> {
        self.open_pit_detailed(index, keep_alive)
            .await
            .map_err(|(_, e)| e)
    }

    pub(crate) async fn close_pit(&self, pit_id: &str) {
        let _ = self
            .http
            .delete(self.url("/_pit"))
            .headers(self.base_headers("application/json"))
            .json(&serde_json::json!({ "id": pit_id }))
            .send()
            .await;
    }

    pub(crate) async fn close_scroll(&self, scroll_id: &str) {
        let _ = self
            .http
            .delete(self.url("/_search/scroll"))
            .headers(self.base_headers("application/json"))
            .json(&serde_json::json!({ "scroll_id": [scroll_id] }))
            .send()
            .await;
    }
}

/// Verifies an Elasticsearch search/count response did not time out or suffer partial shard failures.
pub(crate) fn ensure_es_shards_complete(body: &JsonValue, ctx: &str) -> Result<()> {
    if body.get("timed_out").and_then(|v| v.as_bool()) == Some(true) {
        return Err(anyhow!(
            "ES {} timed out (partial results rejected): {}",
            ctx,
            body
        ));
    }
    if let Some(failed) = body.pointer("/_shards/failed").and_then(|v| v.as_u64()) {
        if failed > 0 {
            return Err(anyhow!(
                "ES {} reported {} failed shard(s) (partial results rejected): {}",
                ctx,
                failed,
                body
            ));
        }
    }
    Ok(())
}

/// RAII guard for an owned Elasticsearch PIT handle.
/// Call `close().await` for orderly async cleanup or `disarm()` to transfer ownership;
/// if dropped while armed (e.g. task cancelled or early `?`), spawns a best-effort async `DELETE /_pit`.
pub(crate) struct PitGuard {
    conn: ElasticsearchConnector,
    pit_id: Option<String>,
}

impl PitGuard {
    pub(crate) fn new(conn: ElasticsearchConnector, pit_id: Option<String>) -> Self {
        Self { conn, pit_id }
    }

    pub(crate) fn id(&self) -> Option<&str> {
        self.pit_id.as_deref()
    }

    pub(crate) fn update(&mut self, new_pit_id: String) {
        self.pit_id = Some(new_pit_id);
    }

    pub(crate) fn disarm(&mut self) -> Option<String> {
        self.pit_id.take()
    }

    pub(crate) async fn close(mut self) {
        if let Some(pid) = self.pit_id.take() {
            self.conn.close_pit(&pid).await;
        }
    }
}

impl Drop for PitGuard {
    fn drop(&mut self) {
        if let Some(pid) = self.pit_id.take() {
            let conn = self.conn.clone();
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                handle.spawn(async move {
                    conn.close_pit(&pid).await;
                });
            }
        }
    }
}

/// RAII guard for an Elasticsearch Scroll handle with best-effort async cleanup on Drop.
pub(crate) struct ScrollGuard {
    conn: ElasticsearchConnector,
    scroll_id: Option<String>,
}

impl ScrollGuard {
    pub(crate) fn new(conn: ElasticsearchConnector, scroll_id: Option<String>) -> Self {
        Self { conn, scroll_id }
    }

    pub(crate) fn id(&self) -> Option<&str> {
        self.scroll_id.as_deref()
    }

    pub(crate) fn update(&mut self, new_scroll_id: String) {
        self.scroll_id = Some(new_scroll_id);
    }

    pub(crate) async fn close(mut self) {
        if let Some(sid) = self.scroll_id.take() {
            self.conn.close_scroll(&sid).await;
        }
    }
}

impl Drop for ScrollGuard {
    fn drop(&mut self) {
        if let Some(sid) = self.scroll_id.take() {
            let conn = self.conn.clone();
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                handle.spawn(async move {
                    conn.close_scroll(&sid).await;
                });
            }
        }
    }
}

/// Validates an Elasticsearch index/alias name to prevent path traversal, multi-index
/// wildcards, and accidental cluster-wide destructive operations (e.g. `_all` or `*`).
pub(crate) fn validate_es_index_name(index: &str, for_destructive: bool) -> Result<()> {
    let trimmed = index.trim();
    if trimmed.is_empty()
        || trimmed != index
        || matches!(trimmed, "." | "..")
        || trimmed.eq_ignore_ascii_case("_all")
    {
        return Err(anyhow!(
            "FATAL_POLICY_ERROR: 非法的 Elasticsearch 索引名 '{}'",
            index
        ));
    }
    if trimmed.bytes().any(|b| {
        b < 0x20
            || b == 0x7f
            || b.is_ascii_whitespace()
            || matches!(
                b,
                b'/' | b'\\' | b'?' | b'#' | b'"' | b'<' | b'>' | b'|' | b',' | b'*'
            )
    }) {
        return Err(anyhow!(
            "FATAL_POLICY_ERROR: Elasticsearch 索引名 '{}' 包含非法字符或通配符",
            index
        ));
    }
    if trimmed.starts_with('-') || trimmed.starts_with('+') {
        return Err(anyhow!(
            "FATAL_POLICY_ERROR: Elasticsearch 索引名 '{}' 不能以 '-' 或 '+' 开头",
            index
        ));
    }
    if for_destructive && trimmed.starts_with('_') {
        return Err(anyhow!(
            "FATAL_POLICY_ERROR: 禁止对系统/保留 Elasticsearch 索引 '{}' 执行写入或清空操作",
            index
        ));
    }
    Ok(())
}

/// RFC 3986 path-segment percent-encoding (encodes space as `%20`, never `+`).
pub(crate) fn urlencoding_seg(seg: &str) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut out = String::with_capacity(seg.len());
    for &b in seg.as_bytes() {
        let unreserved = b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~');
        if unreserved {
            out.push(b as char);
        } else {
            out.push('%');
            out.push(HEX[(b >> 4) as usize] as char);
            out.push(HEX[(b & 0x0f) as usize] as char);
        }
    }
    out
}

pub(crate) fn es_supports_pit_slice(major: u32, minor: u32) -> bool {
    major > 7 || (major == 7 && minor >= 12)
}

pub(crate) fn parse_es_u64_config(extra: &BTreeMap<String, JsonValue>, key: &str) -> Option<u64> {
    extra.get(key).and_then(|v| {
        v.as_u64()
            .or_else(|| v.as_i64().filter(|n| *n >= 0).map(|n| n as u64))
            .or_else(|| v.as_str().and_then(|s| s.trim().parse::<u64>().ok()))
    })
}

pub struct ElasticsearchConnectorFactory;

impl ConnectorFactory for ElasticsearchConnectorFactory {
    fn engine_type(&self) -> EngineType {
        EngineType::Elasticsearch
    }

    fn capabilities(&self) -> ConnectorCapabilities {
        ConnectorCapabilities {
            batch_source: true,
            batch_sink: true,
            streaming_source: true,
            streaming_sink: true,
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
        Ok(Arc::new(ElasticsearchConnector::new(ds, adv)?))
    }

    fn create_batch_source(
        &self,
        ds: &DataSourceSpec,
        adv: &EffectiveAdvancedParams,
    ) -> Result<Arc<dyn BatchSource>> {
        Ok(Arc::new(ElasticsearchConnector::new(ds, adv)?))
    }

    fn create_streaming_source(
        &self,
        ds: &DataSourceSpec,
        adv: &EffectiveAdvancedParams,
    ) -> Result<Arc<dyn StreamingSource>> {
        Ok(Arc::new(ElasticsearchConnector::new(ds, adv)?))
    }

    fn create_batch_sink(
        &self,
        ds: &DataSourceSpec,
        adv: &EffectiveAdvancedParams,
    ) -> Result<Arc<dyn BatchSink>> {
        Ok(Arc::new(ElasticsearchConnector::new(ds, adv)?))
    }
}
