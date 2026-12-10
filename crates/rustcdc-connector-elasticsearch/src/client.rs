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

    pub(crate) fn index_name<'a>(&'a self, resource: &'a ResourceId) -> &'a str {
        if !resource.name.trim().is_empty() {
            resource.name.trim()
        } else {
            resource.namespace.trim()
        }
    }

    pub(crate) fn url(&self, path: &str) -> String {
        format!("{}/{}", self.base_url.trim_end_matches('/'), path.trim_start_matches('/'))
    }

    /// Detects ES `(major, minor)` version to select PIT+`_shard_doc`+`slice` (`>= 7.12`) vs Scroll (`< 7.12`).
    pub(crate) async fn detect_version(&self) -> Result<(u32, u32)> {
        let resp = self
            .http
            .get(self.url("/"))
            .headers(self.base_headers("application/json"))
            .send()
            .await
            .with_context(|| format!("Elasticsearch GET / failed ({})", self.base_url))?;
        let status = resp.status();
        let body: JsonValue = resp
            .json()
            .await
            .with_context(|| format!("Elasticsearch GET / returned non-JSON (HTTP {})", status))?;
        if !status.is_success() {
            return Err(anyhow!("Elasticsearch ping failed (HTTP {}): {}", status, body));
        }
        let ver_str = body
            .pointer("/version/number")
            .and_then(|v| v.as_str())
            .unwrap_or("7.10.0");
        let mut parts = ver_str.split('.');
        let major = parts.next().and_then(|s| s.parse::<u32>().ok()).unwrap_or(7);
        let minor = parts.next().and_then(|s| s.parse::<u32>().ok()).unwrap_or(10);
        Ok((major, minor))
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

pub(crate) fn urlencoding_seg(seg: &str) -> String {
    url::form_urlencoded::byte_serialize(seg.as_bytes()).collect()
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
