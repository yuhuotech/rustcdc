use anyhow::{anyhow, Context, Result};
use async_trait::async_trait;
use chrono::Utc;
use reqwest::header::{AUTHORIZATION, CONTENT_TYPE, LOCATION};
use reqwest::redirect::Policy;
use reqwest::{Client, Method, StatusCode};
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tracing::{debug, warn};
use rustcdc_connector_api::{
    BatchCallback, BatchSink, BatchSource, CatalogClient, ConnectorCapabilities, ConnectorFactory,
    SinkWriteOutcome, SplitPlan,
};
use rustcdc_connector_objectstore::formats::{
    compress_bytes, decompress_bounded, encode_delimited_with_options, encode_jsonl_with_encoding,
    encode_parquet_with_schema, parse_delimited_with_options, parse_delimiter_escapes,
    parse_jsonl_with_encoding, parse_parquet, FileCompression, ObjectFileFormat, TextFormatOptions,
};
use rustcdc_protocol::{
    CellValue, DataSourceSpec, DmlOp, EffectiveAdvancedParams, EngineType, ResourceId, RowRecord,
    WriteMode,
};
use rustcdc_schema::{ColumnSchema, CreateTableOptions, TableSchema};

const DEFAULT_WEBHDFS_PORT: u16 = 9870;
static HDFS_PART_SEQ: AtomicU64 = AtomicU64::new(1);

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
struct HdfsFileStatus {
    path_suffix: String,
    #[serde(rename = "type")]
    entry_type: String,
    length: u64,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct ListStatusEnvelope {
    file_statuses: FileStatusesInner,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct FileStatusesInner {
    file_status: Vec<HdfsFileStatus>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct HdfsSplitSpec {
    table_root: String,
    files: Vec<String>,
}

fn is_hdfs_marker_file(name: &str) -> bool {
    name.is_empty()
        || name.starts_with('.')
        || name.starts_with('_')
        || name.ends_with(".crc")
        || name.eq_ignore_ascii_case("SUCCESS")
}

fn normalize_hdfs_path(path: &str) -> String {
    let parts: Vec<&str> = path
        .split('/')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .collect();
    if parts.is_empty() {
        "/".to_string()
    } else {
        format!("/{}", parts.join("/"))
    }
}

fn join_hdfs_path(base: &str, child: &str) -> String {
    let b = normalize_hdfs_path(base);
    let c = child.trim_matches('/');
    if c.is_empty() {
        b
    } else if b == "/" {
        format!("/{}", c)
    } else {
        format!("{}/{}", b, c)
    }
}

/// Extracts Hive-style `key=value` partition columns from relative path segments under `table_root`.
pub fn extract_hive_partitions(table_root: &str, full_file_path: &str) -> Vec<(String, String)> {
    let root = normalize_hdfs_path(table_root);
    let file = normalize_hdfs_path(full_file_path);
    let rel = file
        .strip_prefix(&root)
        .unwrap_or(&file)
        .trim_start_matches('/');
    let segments: Vec<&str> = rel.split('/').collect();
    if segments.len() <= 1 {
        return Vec::new();
    }
    let mut parts = Vec::new();
    // Skip final filename segment; inspect parent directories
    for seg in &segments[..segments.len() - 1] {
        if let Some((k, v)) = seg.split_once('=') {
            let key = k.trim();
            if !key.is_empty() && key.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
                parts.push((key.to_string(), v.to_string()));
            }
        }
    }
    parts
}

fn parse_namenode_endpoints(ds: &DataSourceSpec) -> Vec<String> {
    let scheme = match ds.protocol.as_deref().map(str::trim) {
        Some(p) if p.eq_ignore_ascii_case("https") || p.eq_ignore_ascii_case("swebhdfs") => "https",
        _ => "http",
    };
    let default_port = ds.http_port.unwrap_or_else(|| {
        if ds.port > 0 {
            ds.port
        } else {
            DEFAULT_WEBHDFS_PORT
        }
    });
    let mut raw_hosts = Vec::new();
    for h in ds.host.split(',') {
        let t = h.trim();
        if !t.is_empty() {
            raw_hosts.push(t.to_string());
        }
    }
    if let Some(ha) = ds
        .extra_config
        .get("namenode_ha_hosts")
        .and_then(|v| v.as_str())
    {
        for h in ha.split(',') {
            let t = h.trim();
            if !t.is_empty() && !raw_hosts.iter().any(|x| x.eq_ignore_ascii_case(t)) {
                raw_hosts.push(t.to_string());
            }
        }
    }
    if raw_hosts.is_empty() {
        raw_hosts.push("127.0.0.1".to_string());
    }
    raw_hosts
        .into_iter()
        .map(|h| {
            if h.starts_with("http://") || h.starts_with("https://") {
                h.trim_end_matches('/').to_string()
            } else if let Some((left, right)) = h.rsplit_once(':') {
                if !right.is_empty()
                    && right.chars().all(|c| c.is_ascii_digit())
                    && !left.contains(':')
                {
                    format!("{}://{}", scheme, h)
                } else {
                    format!("{}://{}:{}", scheme, h, default_port)
                }
            } else {
                format!("{}://{}:{}", scheme, h, default_port)
            }
        })
        .collect()
}

#[derive(Debug, Default)]
struct HdfsWriteBuffer {
    rows: Vec<RowRecord>,
    approx_bytes: usize,
    target_schema: Option<TableSchema>,
    staged_renames: Vec<(String, String)>, // (staging_file_path, final_file_path)
    staging_dirs: Vec<String>,
}

/// Pure-Rust Apache HDFS / Hive storage connector over WebHDFS / HttpFS REST API v1.
#[derive(Clone)]
pub struct HdfsConnector {
    http: Client,
    ds: DataSourceSpec,
    namenodes: Vec<String>,
    active_nn: Arc<AtomicUsize>,
    base_path: String,
    user_name: String,
    file_format: ObjectFileFormat,
    compression: FileCompression,
    encoding: String,
    field_delimiter: Option<String>,
    line_delimiter: String,
    null_format: Option<String>,
    max_file_size_bytes: usize,
    write_conflict_mode: String,
    staging_commit: bool,
    hive_style: bool,
    parse_hive_partitions: bool,
    has_header: bool,
    datanode_host_override: Option<String>,
    write_buf: Arc<tokio::sync::Mutex<HdfsWriteBuffer>>,
}

impl HdfsConnector {
    pub fn new(ds: &DataSourceSpec, adv: &EffectiveAdvancedParams) -> Result<Self> {
        let timeout = Duration::from_secs(adv.query_timeout_secs.clamp(15, 600));
        // Explicitly disable automatic redirects so WebHDFS 307 NameNode->DataNode handoff works
        // cleanly for PUT uploads and optional DataNode host overrides.
        let http = Client::builder()
            .timeout(timeout)
            .redirect(Policy::none())
            .danger_accept_invalid_certs(!ds.verify_ssl)
            .build()
            .context("failed to build WebHDFS HTTP client")?;
        let namenodes = parse_namenode_endpoints(ds);
        let base_path = ds
            .extra_config
            .get("base_path")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(normalize_hdfs_path)
            .or_else(|| {
                let db = ds.database.trim();
                if db.starts_with('/') {
                    Some(normalize_hdfs_path(db))
                } else {
                    None
                }
            })
            .unwrap_or_else(|| "/user/hive/warehouse".to_string());
        let user_name = if !ds.username.trim().is_empty() {
            ds.username.trim().to_string()
        } else {
            "hdfs".to_string()
        };
        let configured_fmt = ds
            .extra_config
            .get("file_format")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("parquet");
        let file_format = ObjectFileFormat::detect(Some(configured_fmt), "");
        let legacy_compress = ds
            .extra_config
            .get("compress")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        let compression = FileCompression::parse(
            ds.extra_config.get("compression").and_then(|v| v.as_str()),
            legacy_compress,
        );
        let encoding = ds
            .extra_config
            .get("encoding")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("UTF-8")
            .to_string();
        let field_delimiter = ds
            .extra_config
            .get("field_delimiter")
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
            .map(parse_delimiter_escapes);
        let line_delimiter = ds
            .extra_config
            .get("line_delimiter")
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
            .map(parse_delimiter_escapes)
            .unwrap_or_else(|| "\n".to_string());
        let null_format = ds
            .extra_config
            .get("null_format")
            .and_then(|v| v.as_str())
            .map(String::from);
        let max_file_size_bytes = ds
            .extra_config
            .get("max_file_size_mb")
            .and_then(|v| v.as_u64())
            .map(|mb| (mb as usize).saturating_mul(1024 * 1024))
            .unwrap_or(0);
        let write_conflict_mode = ds
            .extra_config
            .get("write_conflict_mode")
            .and_then(|v| v.as_str())
            .map(|s| s.trim().to_ascii_lowercase())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "append".to_string());
        let staging_commit = ds
            .extra_config
            .get("staging_commit")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        let hive_style = ds
            .extra_config
            .get("hive_style")
            .and_then(|v| v.as_bool())
            .unwrap_or(true);
        let parse_hive_partitions = ds
            .extra_config
            .get("parse_hive_partitions")
            .and_then(|v| v.as_bool())
            .unwrap_or(true);
        let has_header = ds
            .extra_config
            .get("csv_header")
            .and_then(|v| v.as_bool())
            .unwrap_or(true);
        let datanode_host_override = ds
            .extra_config
            .get("datanode_host_override")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);

        Ok(Self {
            http,
            ds: ds.clone(),
            namenodes,
            active_nn: Arc::new(AtomicUsize::new(0)),
            base_path,
            user_name,
            file_format,
            compression,
            encoding,
            field_delimiter,
            line_delimiter,
            null_format,
            max_file_size_bytes,
            write_conflict_mode,
            staging_commit,
            hive_style,
            parse_hive_partitions,
            has_header,
            datanode_host_override,
            write_buf: Arc::new(tokio::sync::Mutex::new(HdfsWriteBuffer::default())),
        })
    }

    fn text_format_options(&self, default_delim: &str) -> TextFormatOptions {
        TextFormatOptions {
            encoding: self.encoding.clone(),
            field_delimiter: self
                .field_delimiter
                .clone()
                .unwrap_or_else(|| default_delim.to_string()),
            line_delimiter: self.line_delimiter.clone(),
            null_format: self.null_format.clone(),
            has_header: self.has_header,
        }
    }

    fn bearer_token(&self) -> Option<String> {
        self.ds
            .extra_config
            .get("bearer_token")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .or_else(|| {
                let mode = self
                    .ds
                    .extra_config
                    .get("auth_mode")
                    .and_then(|v| v.as_str())
                    .unwrap_or("simple");
                if mode.eq_ignore_ascii_case("token") && !self.ds.password.trim().is_empty() {
                    Some(self.ds.password.trim().to_string())
                } else {
                    None
                }
            })
    }

    fn build_webhdfs_url(&self, nn_base: &str, hdfs_path: &str, op: &str, extra: &[(&str, &str)]) -> Result<url::Url> {
        let norm = normalize_hdfs_path(hdfs_path);
        let encoded_path = norm
            .split('/')
            .map(|seg| {
                url::form_urlencoded::byte_serialize(seg.as_bytes())
                    .collect::<String>()
                    .replace('+', "%20")
            })
            .collect::<Vec<_>>()
            .join("/");
        let mut url = url::Url::parse(&format!("{}/webhdfs/v1{}", nn_base, encoded_path))
            .with_context(|| format!("invalid WebHDFS URL for {}", norm))?;
        {
            let mut qp = url.query_pairs_mut();
            qp.append_pair("op", op);
            qp.append_pair("user.name", &self.user_name);
            if let Some(dt) = self
                .ds
                .extra_config
                .get("delegation_token")
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                qp.append_pair("delegation", dt);
            }
            for (k, v) in extra {
                qp.append_pair(k, v);
            }
        }
        Ok(url)
    }

    fn apply_auth(&self, mut req: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
        if let Some(tok) = self.bearer_token() {
            req = req.header(AUTHORIZATION, format!("Bearer {}", tok));
        }
        req
    }

    fn rewrite_datanode_location(&self, raw_loc: &str) -> Result<String> {
        let Some(ref override_host) = self.datanode_host_override else {
            return Ok(raw_loc.to_string());
        };
        let mut parsed = url::Url::parse(raw_loc)?;
        if let Some((host, port)) = override_host.rsplit_once(':') {
            parsed.set_host(Some(host)).ok();
            if let Ok(p) = port.parse::<u16>() {
                parsed.set_port(Some(p)).ok();
            }
        } else {
            parsed.set_host(Some(override_host)).ok();
        }
        Ok(parsed.to_string())
    }

    /// Sends a NameNode WebHDFS metadata request with automatic HA failover on StandbyException / connect error.
    async fn send_namenode_request(
        &self,
        method: Method,
        hdfs_path: &str,
        op: &str,
        extra: &[(&str, &str)],
    ) -> Result<reqwest::Response> {
        let total = self.namenodes.len();
        let start = self.active_nn.load(Ordering::Relaxed) % total;
        let mut last_err = None;

        for offset in 0..total {
            let idx = (start + offset) % total;
            let nn = &self.namenodes[idx];
            let url = self.build_webhdfs_url(nn, hdfs_path, op, extra)?;
            match self.apply_auth(self.http.request(method.clone(), url)).send().await {
                Ok(resp) => {
                    if resp.status() == StatusCode::FORBIDDEN && total > 1 {
                        let body = resp.text().await.unwrap_or_default();
                        if body.contains("StandbyException") || body.contains("RetriableException") {
                            warn!(
                                "WebHDFS NameNode {} is in Standby; failing over to next NameNode",
                                nn
                            );
                            last_err = Some(anyhow!("NameNode {} StandbyException: {}", nn, body));
                            continue;
                        }
                        return Err(anyhow!(
                            "WebHDFS 403 Forbidden on {} ({}): {}",
                            hdfs_path,
                            op,
                            body
                        ));
                    }
                    self.active_nn.store(idx, Ordering::Relaxed);
                    return Ok(resp);
                }
                Err(e) => {
                    warn!("WebHDFS NameNode {} transport error: {}", nn, e);
                    last_err = Some(e.into());
                }
            }
        }
        Err(last_err.unwrap_or_else(|| anyhow!("All WebHDFS NameNodes unreachable")))
    }

    async fn list_status(&self, dir_path: &str) -> Result<Vec<HdfsFileStatus>> {
        let resp = self
            .send_namenode_request(Method::GET, dir_path, "LISTSTATUS", &[])
            .await?;
        let status = resp.status();
        let body = resp.text().await.unwrap_or_default();
        if status == StatusCode::NOT_FOUND {
            return Ok(Vec::new());
        }
        if !status.is_success() {
            return Err(anyhow!(
                "WebHDFS LISTSTATUS failed on {} (status={}): {}",
                dir_path,
                status.as_u16(),
                body
            ));
        }
        let env: ListStatusEnvelope = serde_json::from_str(&body)
            .with_context(|| format!("failed to parse WebHDFS LISTSTATUS JSON for {}", dir_path))?;
        Ok(env.file_statuses.file_status)
    }

    async fn mkdirs(&self, dir_path: &str) -> Result<()> {
        let resp = self
            .send_namenode_request(Method::PUT, dir_path, "MKDIRS", &[])
            .await?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(anyhow!(
                "WebHDFS MKDIRS failed on {} (status={}): {}",
                dir_path,
                status.as_u16(),
                body
            ));
        }
        Ok(())
    }

    async fn delete_recursive(&self, path: &str) -> Result<()> {
        let resp = self
            .send_namenode_request(Method::DELETE, path, "DELETE", &[("recursive", "true")])
            .await?;
        let status = resp.status();
        if !status.is_success() && status != StatusCode::NOT_FOUND {
            let body = resp.text().await.unwrap_or_default();
            return Err(anyhow!(
                "WebHDFS DELETE failed on {} (status={}): {}",
                path,
                status.as_u16(),
                body
            ));
        }
        Ok(())
    }

    async fn read_file_bytes(&self, hdfs_path: &str) -> Result<Vec<u8>> {
        let resp = self
            .send_namenode_request(Method::GET, hdfs_path, "OPEN", &[])
            .await?;
        let status = resp.status();
        if status.is_redirection() {
            let loc = resp
                .headers()
                .get(LOCATION)
                .and_then(|v| v.to_str().ok())
                .ok_or_else(|| anyhow!("WebHDFS OPEN redirect missing Location header"))?;
            let dn_url = self.rewrite_datanode_location(loc)?;
            let dn_resp = self
                .apply_auth(self.http.get(&dn_url))
                .send()
                .await
                .with_context(|| format!("WebHDFS DataNode GET failed: {}", dn_url))?;
            if !dn_resp.status().is_success() {
                let code = dn_resp.status().as_u16();
                let body = dn_resp.text().await.unwrap_or_default();
                return Err(anyhow!("WebHDFS DataNode OPEN error (status={}): {}", code, body));
            }
            return Ok(dn_resp.bytes().await?.to_vec());
        }
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(anyhow!(
                "WebHDFS OPEN failed on {} (status={}): {}",
                hdfs_path,
                status.as_u16(),
                body
            ));
        }
        Ok(resp.bytes().await?.to_vec())
    }

    async fn write_file_bytes(&self, hdfs_path: &str, payload: Vec<u8>) -> Result<()> {
        let resp = self
            .send_namenode_request(
                Method::PUT,
                hdfs_path,
                "CREATE",
                &[("overwrite", "true")],
            )
            .await?;
        let status = resp.status();
        if status.is_redirection() {
            let loc = resp
                .headers()
                .get(LOCATION)
                .and_then(|v| v.to_str().ok())
                .ok_or_else(|| anyhow!("WebHDFS CREATE redirect missing Location header"))?;
            let dn_url = self.rewrite_datanode_location(loc)?;
            debug!("WebHDFS CREATE redirecting {} -> {}", hdfs_path, dn_url);
            let dn_resp = self
                .apply_auth(
                    self.http
                        .put(&dn_url)
                        .header(CONTENT_TYPE, "application/octet-stream")
                        .body(payload),
                )
                .send()
                .await
                .with_context(|| format!("WebHDFS DataNode PUT failed: {}", dn_url))?;
            if !dn_resp.status().is_success() {
                let code = dn_resp.status().as_u16();
                let body = dn_resp.text().await.unwrap_or_default();
                return Err(anyhow!(
                    "WebHDFS DataNode CREATE write error (status={}): {}",
                    code,
                    body
                ));
            }
            return Ok(());
        }
        if status.is_success() {
            return Ok(());
        }
        let body = resp.text().await.unwrap_or_default();
        Err(anyhow!(
            "WebHDFS CREATE failed on {} (status={}): {}",
            hdfs_path,
            status.as_u16(),
            body
        ))
    }

    async fn resolve_namespace_dir(&self, namespace: &str) -> String {
        let ns = namespace.trim();
        if ns.is_empty() || ns.eq_ignore_ascii_case("_default") || ns.eq_ignore_ascii_case("default") {
            return self.base_path.clone();
        }
        if ns.starts_with('/') {
            return normalize_hdfs_path(ns);
        }
        if self.hive_style && !ns.ends_with(".db") {
            let hive_candidate = join_hdfs_path(&self.base_path, &format!("{}.db", ns));
            if let Ok(entries) = self.list_status(&hive_candidate).await {
                if !entries.is_empty() {
                    return hive_candidate;
                }
            }
        }
        join_hdfs_path(&self.base_path, ns)
    }

    async fn resolve_table_dir(&self, resource: &ResourceId) -> String {
        if resource.name.starts_with('/') {
            return normalize_hdfs_path(&resource.name);
        }
        let ns_dir = self.resolve_namespace_dir(&resource.namespace).await;
        join_hdfs_path(&ns_dir, &resource.name)
    }

    async fn collect_data_files_recursive(&self, root_dir: &str) -> Result<Vec<(String, u64)>> {
        let mut files = Vec::new();
        let mut stack = vec![normalize_hdfs_path(root_dir)];
        let mut visited_dirs = 0usize;
        const MAX_DIRS: usize = 2048;

        while let Some(dir) = stack.pop() {
            if visited_dirs >= MAX_DIRS {
                break;
            }
            visited_dirs += 1;
            let entries = self.list_status(&dir).await?;
            for entry in entries {
                if is_hdfs_marker_file(&entry.path_suffix) {
                    continue;
                }
                let child = join_hdfs_path(&dir, &entry.path_suffix);
                if entry.entry_type.eq_ignore_ascii_case("DIRECTORY") {
                    stack.push(child);
                } else if entry.length > 0 {
                    files.push((child, entry.length));
                }
            }
        }
        files.sort_by(|a, b| a.0.cmp(&b.0));
        Ok(files)
    }

    async fn rename_path(&self, src_path: &str, dst_path: &str) -> Result<()> {
        let resp = self
            .send_namenode_request(
                Method::PUT,
                src_path,
                "RENAME",
                &[("destination", dst_path)],
            )
            .await?;
        let status = resp.status();
        let body = resp.text().await.unwrap_or_default();
        if !status.is_success() {
            return Err(anyhow!(
                "WebHDFS RENAME {} -> {} failed (status={}): {}",
                src_path,
                dst_path,
                status.as_u16(),
                body
            ));
        }
        if let Ok(v) = serde_json::from_str::<serde_json::Value>(&body) {
            if v.get("boolean").and_then(|b| b.as_bool()) == Some(false) {
                return Err(anyhow!(
                    "WebHDFS RENAME {} -> {} returned boolean=false",
                    src_path,
                    dst_path
                ));
            }
        }
        Ok(())
    }

    fn decode_file_rows(&self, file_path: &str, raw_bytes: Vec<u8>) -> Result<Vec<RowRecord>> {
        let fmt = ObjectFileFormat::detect(
            self.ds.extra_config.get("file_format").and_then(|v| v.as_str()),
            file_path,
        );
        match fmt {
            ObjectFileFormat::Parquet => parse_parquet(raw_bytes),
            ObjectFileFormat::Jsonl => {
                let data = decompress_bounded(file_path, raw_bytes, 512 * 1024 * 1024)?;
                parse_jsonl_with_encoding(&data, &self.encoding)
            }
            ObjectFileFormat::Csv => {
                let data = decompress_bounded(file_path, raw_bytes, 512 * 1024 * 1024)?;
                let opts = self.text_format_options(",");
                parse_delimited_with_options(&data, &opts)
            }
            ObjectFileFormat::Tsv => {
                let data = decompress_bounded(file_path, raw_bytes, 512 * 1024 * 1024)?;
                let opts = self.text_format_options("\t");
                parse_delimited_with_options(&data, &opts)
            }
        }
    }

    fn encode_rows_payload(
        &self,
        rows: &[RowRecord],
        target_schema: Option<&TableSchema>,
    ) -> Result<(Vec<u8>, String)> {
        let comp_suf = self.compression.ext_suffix();
        match self.file_format {
            ObjectFileFormat::Parquet => Ok((
                encode_parquet_with_schema(rows, target_schema)?,
                "parquet".to_string(),
            )),
            ObjectFileFormat::Jsonl => {
                let raw = encode_jsonl_with_encoding(rows, &self.encoding)?;
                let out = compress_bytes(self.compression, raw)?;
                Ok((out, format!("jsonl{}", comp_suf)))
            }
            ObjectFileFormat::Csv => {
                let opts = self.text_format_options(",");
                let raw = encode_delimited_with_options(rows, &opts)?;
                let out = compress_bytes(self.compression, raw)?;
                Ok((out, format!("csv{}", comp_suf)))
            }
            ObjectFileFormat::Tsv => {
                let opts = self.text_format_options("\t");
                let raw = encode_delimited_with_options(rows, &opts)?;
                let out = compress_bytes(self.compression, raw)?;
                Ok((out, format!("tsv{}", comp_suf)))
            }
        }
    }

    async fn resolve_write_target_dir(&self, resource: &ResourceId) -> Result<String> {
        let mut target_dir = self.resolve_table_dir(resource).await;
        if let Some(part_tpl) = self
            .ds
            .extra_config
            .get("partition_path")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let today = Utc::now().format("%Y-%m-%d").to_string();
            let rendered = part_tpl.replace("{{date}}", &today);
            target_dir = join_hdfs_path(&target_dir, &rendered);
            self.mkdirs(&target_dir).await?;
        }
        Ok(target_dir)
    }

    async fn flush_hdfs_rows_part(
        &self,
        resource: &ResourceId,
        rows: &[RowRecord],
        target_schema: Option<&TableSchema>,
    ) -> Result<(u64, Option<(String, String, String)>)> {
        if rows.is_empty() {
            return Ok((0, None));
        }
        let (payload, ext) = self.encode_rows_payload(rows, target_schema)?;
        let target_dir = self.resolve_write_target_dir(resource).await?;
        let seq = HDFS_PART_SEQ.fetch_add(1, Ordering::Relaxed);
        let ts = Utc::now().format("%Y%m%dT%H%M%S%3f");
        let file_name = format!("part_{}_p{}_{:06}.{}", ts, std::process::id(), seq, ext);
        let final_path = join_hdfs_path(&target_dir, &file_name);
        let bytes_written = payload.len() as u64;
        if self.staging_commit {
            let stg_dir = join_hdfs_path(&target_dir, &format!("_rcdc_tmp_p{}", std::process::id()));
            self.mkdirs(&stg_dir).await?;
            let stg_path = join_hdfs_path(&stg_dir, &file_name);
            self.write_file_bytes(&stg_path, payload).await?;
            Ok((bytes_written, Some((stg_dir, stg_path, final_path))))
        } else {
            self.write_file_bytes(&final_path, payload).await?;
            Ok((bytes_written, None))
        }
    }
}

fn infer_schema_from_rows(resource: &ResourceId, rows: &[RowRecord]) -> TableSchema {
    let mut cols: Vec<ColumnSchema> = Vec::new();
    for r in rows.iter().take(200) {
        for (c, v) in r.columns.iter().zip(r.values.iter()) {
            if let Some(existing) = cols.iter_mut().find(|x| x.name == *c) {
                if existing.data_type == "string" && !matches!(v, CellValue::Null | CellValue::String(_)) {
                    existing.data_type = infer_cell_logical_type(v).to_string();
                    existing.raw_column_type = existing.data_type.clone();
                }
            } else {
                let dt = infer_cell_logical_type(v);
                let mut col = ColumnSchema::from_raw_type(c, dt);
                col.nullable = true;
                cols.push(col);
            }
        }
    }
    TableSchema {
        database: resource.namespace.clone(),
        table: resource.name.clone(),
        columns: cols,
        primary_keys: Vec::new(),
        unique_keys: Vec::new(),
        comment: None,
        table_model: Some("HDFS".to_string()),
    }
}

fn infer_cell_logical_type(v: &CellValue) -> &'static str {
    match v {
        CellValue::Bool(_) => "boolean",
        CellValue::Int(_) | CellValue::UInt(_) => "bigint",
        CellValue::Float(_) => "double",
        CellValue::Decimal(_) => "decimal",
        CellValue::Bytes(_) => "binary",
        CellValue::Array(_) => "array",
        CellValue::Map(_) | CellValue::Json(_) => "json",
        CellValue::Null | CellValue::String(_) => "string",
    }
}

#[async_trait]
impl CatalogClient for HdfsConnector {
    async fn ping(&self) -> Result<()> {
        let resp = self
            .send_namenode_request(Method::GET, "/", "GETFILESTATUS", &[])
            .await?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(anyhow!(
                "WebHDFS GETFILESTATUS / failed (status={}): {}",
                status.as_u16(),
                body
            ));
        }
        Ok(())
    }

    async fn cluster_fingerprint(&self) -> Result<Option<String>> {
        Ok(Some(format!(
            "hdfs:{}|base={}",
            self.namenodes.join(",").to_ascii_lowercase(),
            self.base_path
        )))
    }

    async fn list_namespaces(&self) -> Result<Vec<String>> {
        let entries = self.list_status(&self.base_path).await?;
        let mut out = Vec::new();
        for e in entries {
            if e.entry_type.eq_ignore_ascii_case("DIRECTORY") && !is_hdfs_marker_file(&e.path_suffix) {
                let ns = if self.hive_style {
                    e.path_suffix
                        .strip_suffix(".db")
                        .unwrap_or(&e.path_suffix)
                        .to_string()
                } else {
                    e.path_suffix
                };
                out.push(ns);
            }
        }
        if out.is_empty() {
            out.push("default".to_string());
        }
        out.sort();
        out.dedup();
        Ok(out)
    }

    async fn list_resources(&self, namespace: &str) -> Result<Vec<String>> {
        let ns_dir = self.resolve_namespace_dir(namespace).await;
        let entries = self.list_status(&ns_dir).await?;
        let mut out: Vec<String> = entries
            .into_iter()
            .filter(|e| !is_hdfs_marker_file(&e.path_suffix))
            .map(|e| e.path_suffix)
            .collect();
        out.sort();
        out.dedup();
        Ok(out)
    }

    async fn introspect_schema(&self, resource: &ResourceId) -> Result<TableSchema> {
        let table_dir = self.resolve_table_dir(resource).await;
        let files = self.collect_data_files_recursive(&table_dir).await?;
        let Some((sample_file, _)) = files.first() else {
            return Ok(TableSchema {
                database: resource.namespace.clone(),
                table: resource.name.clone(),
                columns: Vec::new(),
                primary_keys: Vec::new(),
                unique_keys: Vec::new(),
                comment: None,
                table_model: Some("HDFS".to_string()),
            });
        };
        let raw = self.read_file_bytes(sample_file).await?;
        let mut rows = self.decode_file_rows(sample_file, raw)?;
        if self.parse_hive_partitions {
            let parts = extract_hive_partitions(&table_dir, sample_file);
            if !parts.is_empty() {
                for r in &mut rows {
                    for (pk, pv) in &parts {
                        if !r.columns.iter().any(|c| c.eq_ignore_ascii_case(pk)) {
                            r.columns.push(pk.clone());
                            r.values.push(CellValue::String(pv.clone()));
                        }
                    }
                }
            }
        }
        Ok(infer_schema_from_rows(resource, &rows))
    }

    async fn ensure_resource(
        &self,
        resource: &ResourceId,
        _source_schema: &TableSchema,
        _opts: &CreateTableOptions,
    ) -> Result<()> {
        let dir = self.resolve_table_dir(resource).await;
        self.mkdirs(&dir).await
    }

    async fn count_rows(&self, resource: &ResourceId, _filter: Option<&str>) -> Result<Option<i64>> {
        let table_dir = self.resolve_table_dir(resource).await;
        let files = self.collect_data_files_recursive(&table_dir).await?;
        if files.len() > 64 {
            return Ok(None);
        }
        let mut total: i64 = 0;
        for (path, _) in files {
            let raw = self.read_file_bytes(&path).await?;
            total += self.decode_file_rows(&path, raw)?.len() as i64;
        }
        Ok(Some(total))
    }
}

#[async_trait]
impl BatchSource for HdfsConnector {
    async fn plan_splits(
        &self,
        resource: &ResourceId,
        _split_key: Option<&str>,
        _filter: Option<&str>,
        concurrency: u32,
    ) -> Result<Vec<SplitPlan>> {
        let table_dir = self.resolve_table_dir(resource).await;
        let files = self.collect_data_files_recursive(&table_dir).await?;
        if files.is_empty() {
            return Ok(Vec::new());
        }
        let num_splits = (concurrency.max(1) as usize).min(files.len());
        let mut buckets: Vec<Vec<String>> = vec![Vec::new(); num_splits];
        for (idx, (path, _)) in files.into_iter().enumerate() {
            buckets[idx % num_splits].push(path);
        }
        let mut splits = Vec::with_capacity(num_splits);
        for (idx, bucket_files) in buckets.into_iter().enumerate() {
            if bucket_files.is_empty() {
                continue;
            }
            splits.push(SplitPlan {
                split_id: idx as u64,
                description: format!("HDFS {} ({} files)", table_dir, bucket_files.len()),
                spec: serde_json::to_value(HdfsSplitSpec {
                    table_root: table_dir.clone(),
                    files: bucket_files,
                })?,
                estimated_rows: None,
            });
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
        let spec: HdfsSplitSpec = serde_json::from_value(split.spec.clone())
            .context("invalid HDFS split spec")?;
        let chunk_sz = batch_size.max(1);
        let mut buf: Vec<RowRecord> = Vec::with_capacity(chunk_sz);
        let mut total = 0u64;

        for file_path in &spec.files {
            let raw = self.read_file_bytes(file_path).await?;
            let rows = self.decode_file_rows(file_path, raw)?;
            let parts = if self.parse_hive_partitions {
                extract_hive_partitions(&spec.table_root, file_path)
            } else {
                Vec::new()
            };
            for mut r in rows {
                for (pk, pv) in &parts {
                    if !r.columns.iter().any(|c| c.eq_ignore_ascii_case(pk)) {
                        r.columns.push(pk.clone());
                        r.values.push(CellValue::String(pv.clone()));
                    }
                }
                let projected = if columns.is_empty() {
                    r
                } else {
                    let vals = columns
                        .iter()
                        .map(|c| r.get(c).cloned().unwrap_or(CellValue::Null))
                        .collect();
                    RowRecord {
                        columns: columns.to_vec(),
                        values: vals,
                    }
                };
                buf.push(projected);
                total += 1;
                if buf.len() >= chunk_sz {
                    let batch = std::mem::replace(&mut buf, Vec::with_capacity(chunk_sz));
                    on_batch(batch).await?;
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
impl BatchSink for HdfsConnector {
    async fn prepare_target(
        &self,
        resource: &ResourceId,
        truncate_before_write: bool,
        pre_sql: Option<&str>,
    ) -> Result<()> {
        if pre_sql.map(str::trim).is_some_and(|s| !s.is_empty()) {
            return Err(anyhow!(
                "FATAL_POLICY_ERROR: HDFS 连接器不支持前置 SQL (pre_sql)"
            ));
        }
        let dir = self.resolve_table_dir(resource).await;
        if self.write_conflict_mode == "non_conflict" || self.write_conflict_mode == "nonconflict" {
            if let Ok(files) = self.collect_data_files_recursive(&dir).await {
                if !files.is_empty() {
                    return Err(anyhow!(
                        "FATAL_POLICY_ERROR: HDFS 目标目录 '{}' 已存在 {} 个数据文件，write_conflict_mode=non_conflict 拒绝覆盖写入",
                        dir,
                        files.len()
                    ));
                }
            }
        } else if truncate_before_write || self.write_conflict_mode == "truncate" {
            self.delete_recursive(&dir).await?;
        }
        self.mkdirs(&dir).await
    }

    async fn write_batch(
        &self,
        resource: &ResourceId,
        events: &[(DmlOp, RowRecord)],
        _mode: WriteMode,
        target_schema: Option<&TableSchema>,
        _isolate_dirty: bool,
    ) -> Result<SinkWriteOutcome> {
        let rows: Vec<RowRecord> = events
            .iter()
            .filter(|(op, _)| *op != DmlOp::Delete)
            .map(|(_, r)| r.clone())
            .collect();
        if rows.is_empty() {
            return Ok(SinkWriteOutcome::default());
        }
        let row_count = rows.len() as u64;

        if self.max_file_size_bytes > 0 {
            let mut flush_rows: Option<(Vec<RowRecord>, Option<TableSchema>)> = None;
            {
                let mut guard = self.write_buf.lock().await;
                if guard.target_schema.is_none() {
                    guard.target_schema = target_schema.cloned();
                }
                for r in rows {
                    guard.approx_bytes = guard
                        .approx_bytes
                        .saturating_add(r.values.len().saturating_mul(24).max(32));
                    guard.rows.push(r);
                }
                if guard.approx_bytes >= self.max_file_size_bytes {
                    let drained = std::mem::take(&mut guard.rows);
                    guard.approx_bytes = 0;
                    flush_rows = Some((drained, guard.target_schema.clone()));
                }
            }
            let mut bytes_written = 0u64;
            if let Some((to_flush, schema_opt)) = flush_rows {
                let (b, staged) = self
                    .flush_hdfs_rows_part(resource, &to_flush, schema_opt.as_ref())
                    .await?;
                bytes_written = b;
                if let Some((stg_dir, stg_path, final_path)) = staged {
                    let mut guard = self.write_buf.lock().await;
                    guard.staged_renames.push((stg_path, final_path));
                    if !guard.staging_dirs.contains(&stg_dir) {
                        guard.staging_dirs.push(stg_dir);
                    }
                }
            }
            return Ok(SinkWriteOutcome {
                written_rows: row_count,
                bytes_written,
                filtered_rows: 0,
                dirty_rows: Vec::new(),
                extra_error_url: None,
            });
        }

        let (bytes_written, staged) = self
            .flush_hdfs_rows_part(resource, &rows, target_schema)
            .await?;
        if let Some((stg_dir, stg_path, final_path)) = staged {
            let mut guard = self.write_buf.lock().await;
            guard.staged_renames.push((stg_path, final_path));
            if !guard.staging_dirs.contains(&stg_dir) {
                guard.staging_dirs.push(stg_dir);
            }
        }
        Ok(SinkWriteOutcome {
            written_rows: row_count,
            bytes_written,
            filtered_rows: 0,
            dirty_rows: Vec::new(),
            extra_error_url: None,
        })
    }

    async fn finalize_target(
        &self,
        resource: &ResourceId,
        post_sql: Option<&str>,
    ) -> Result<()> {
        if post_sql.map(str::trim).is_some_and(|s| !s.is_empty()) {
            return Err(anyhow!(
                "FATAL_POLICY_ERROR: HDFS 连接器不支持后置 SQL (post_sql)"
            ));
        }
        let (rem_rows, schema_opt) = {
            let mut guard = self.write_buf.lock().await;
            guard.approx_bytes = 0;
            (std::mem::take(&mut guard.rows), guard.target_schema.clone())
        };
        if !rem_rows.is_empty() {
            let (_, staged) = self
                .flush_hdfs_rows_part(resource, &rem_rows, schema_opt.as_ref())
                .await?;
            if let Some((stg_dir, stg_path, final_path)) = staged {
                let mut guard = self.write_buf.lock().await;
                guard.staged_renames.push((stg_path, final_path));
                if !guard.staging_dirs.contains(&stg_dir) {
                    guard.staging_dirs.push(stg_dir);
                }
            }
        }
        let (renames, stg_dirs) = {
            let mut guard = self.write_buf.lock().await;
            (
                std::mem::take(&mut guard.staged_renames),
                std::mem::take(&mut guard.staging_dirs),
            )
        };
        for (src_path, dst_path) in renames {
            self.rename_path(&src_path, &dst_path).await?;
        }
        for dir in stg_dirs {
            let _ = self.delete_recursive(&dir).await;
        }
        Ok(())
    }
}

pub struct HdfsConnectorFactory;

impl ConnectorFactory for HdfsConnectorFactory {
    fn engine_type(&self) -> EngineType {
        EngineType::Hdfs
    }

    fn capabilities(&self) -> ConnectorCapabilities {
        ConnectorCapabilities {
            batch_source: true,
            batch_sink: true,
            streaming_source: false,
            streaming_sink: true,
            supports_ddl: false,
            supports_upsert: false,
            supports_delete: false,
        }
    }

    fn create_catalog(
        &self,
        ds: &DataSourceSpec,
        adv: &EffectiveAdvancedParams,
    ) -> Result<Arc<dyn CatalogClient>> {
        Ok(Arc::new(HdfsConnector::new(ds, adv)?))
    }

    fn create_batch_source(
        &self,
        ds: &DataSourceSpec,
        adv: &EffectiveAdvancedParams,
    ) -> Result<Arc<dyn BatchSource>> {
        Ok(Arc::new(HdfsConnector::new(ds, adv)?))
    }

    fn create_batch_sink(
        &self,
        ds: &DataSourceSpec,
        adv: &EffectiveAdvancedParams,
    ) -> Result<Arc<dyn BatchSink>> {
        Ok(Arc::new(HdfsConnector::new(ds, adv)?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Bytes;
    use axum::extract::{Path as AxumPath, Query, State};
    use axum::http::header::LOCATION;
    use axum::http::HeaderMap;
    use axum::response::{IntoResponse, Response};
    use axum::routing::{any, put};
    use axum::Router;
    use std::collections::{BTreeMap, BTreeSet, HashMap};
    use tokio::sync::Mutex;

    struct MockHdfsCluster {
        datanode_base: String,
        dirs: BTreeSet<String>,
        files: BTreeMap<String, Vec<u8>>,
    }

    async fn standby_nn_handler() -> Response {
        (
            StatusCode::FORBIDDEN,
            r#"{"RemoteException":{"exception":"StandbyException","message":"Operation category READ is not supported in state standby"}}"#,
        )
            .into_response()
    }

    async fn active_nn_root_handler(
        state: State<Arc<Mutex<MockHdfsCluster>>>,
        query: Query<HashMap<String, String>>,
    ) -> Response {
        active_nn_handler(state, AxumPath(String::new()), query).await
    }

    async fn active_nn_handler(
        State(st): State<Arc<Mutex<MockHdfsCluster>>>,
        AxumPath(path_rest): AxumPath<String>,
        Query(params): Query<HashMap<String, String>>,
    ) -> Response {
        let hdfs_path = normalize_hdfs_path(&path_rest);
        let op = params.get("op").map(String::as_str).unwrap_or("");
        let mut g = st.lock().await;
        match op {
            "GETFILESTATUS" => (
                StatusCode::OK,
                r#"{"FileStatus":{"pathSuffix":"","type":"DIRECTORY","length":0}}"#,
            )
                .into_response(),
            "MKDIRS" => {
                // Insert all ancestor dirs
                let mut cur = String::new();
                for seg in hdfs_path.split('/').filter(|s| !s.is_empty()) {
                    cur.push('/');
                    cur.push_str(seg);
                    g.dirs.insert(cur.clone());
                }
                (StatusCode::OK, r#"{"boolean":true}"#).into_response()
            }
            "DELETE" => {
                let prefix = format!("{}/", hdfs_path.trim_end_matches('/'));
                g.files
                    .retain(|k, _| k != &hdfs_path && !k.starts_with(&prefix));
                g.dirs
                    .retain(|d| d != &hdfs_path && !d.starts_with(&prefix));
                (StatusCode::OK, r#"{"boolean":true}"#).into_response()
            }
            "LISTSTATUS" => {
                let prefix = if hdfs_path == "/" {
                    "/".to_string()
                } else {
                    format!("{}/", hdfs_path)
                };
                let mut children: BTreeMap<String, (&'static str, u64)> = BTreeMap::new();
                for d in &g.dirs {
                    if let Some(rest) = d.strip_prefix(&prefix) {
                        if let Some(first) = rest.split('/').next() {
                            if !first.is_empty() {
                                children.entry(first.to_string()).or_insert(("DIRECTORY", 0));
                            }
                        }
                    }
                }
                for (f, data) in &g.files {
                    if let Some(rest) = f.strip_prefix(&prefix) {
                        if !rest.contains('/') && !rest.is_empty() {
                            children.insert(rest.to_string(), ("FILE", data.len() as u64));
                        } else if let Some(first) = rest.split('/').next() {
                            if !first.is_empty() {
                                children.entry(first.to_string()).or_insert(("DIRECTORY", 0));
                            }
                        }
                    }
                }
                let list: Vec<serde_json::Value> = children
                    .into_iter()
                    .map(|(name, (ty, len))| {
                        serde_json::json!({
                            "pathSuffix": name,
                            "type": ty,
                            "length": len
                        })
                    })
                    .collect();
                (
                    StatusCode::OK,
                    serde_json::json!({"FileStatuses":{"FileStatus": list}}).to_string(),
                )
                    .into_response()
            }
            "CREATE" | "OPEN" => {
                let loc = format!("{}/dn{}", g.datanode_base, hdfs_path);
                let mut hdrs = HeaderMap::new();
                hdrs.insert(LOCATION, loc.parse().unwrap());
                (StatusCode::TEMPORARY_REDIRECT, hdrs, "").into_response()
            }
            _ => (StatusCode::BAD_REQUEST, "unsupported op").into_response(),
        }
    }

    async fn datanode_put(
        State(st): State<Arc<Mutex<MockHdfsCluster>>>,
        AxumPath(path_rest): AxumPath<String>,
        body: Bytes,
    ) -> StatusCode {
        let hdfs_path = normalize_hdfs_path(&path_rest);
        let mut g = st.lock().await;
        g.files.insert(hdfs_path, body.to_vec());
        StatusCode::CREATED
    }

    async fn datanode_get(
        State(st): State<Arc<Mutex<MockHdfsCluster>>>,
        AxumPath(path_rest): AxumPath<String>,
    ) -> Response {
        let hdfs_path = normalize_hdfs_path(&path_rest);
        let g = st.lock().await;
        match g.files.get(&hdfs_path) {
            Some(bytes) => (StatusCode::OK, bytes.clone()).into_response(),
            None => StatusCode::NOT_FOUND.into_response(),
        }
    }

    #[tokio::test]
    async fn webhdfs_ha_failover_307_redirect_parquet_and_hive_partition_roundtrip() {
        // 1. Start DataNode server
        let dn_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let dn_addr = dn_listener.local_addr().unwrap();
        let cluster = Arc::new(Mutex::new(MockHdfsCluster {
            datanode_base: format!("http://127.0.0.1:{}", dn_addr.port()),
            dirs: BTreeSet::from([
                "/user/hive/warehouse".to_string(),
                "/user/hive/warehouse/dwd.db".to_string(),
            ]),
            files: BTreeMap::new(),
        }));
        let dn_app = Router::new()
            .route("/dn/{*path}", put(datanode_put).get(datanode_get))
            .with_state(cluster.clone());
        tokio::spawn(async move {
            let _ = axum::serve(dn_listener, dn_app).await;
        });

        // 2. Start Standby NameNode (#1) + Active NameNode (#2)
        let standby_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let standby_addr = standby_listener.local_addr().unwrap();
        let standby_app = Router::new().fallback(any(standby_nn_handler));
        tokio::spawn(async move {
            let _ = axum::serve(standby_listener, standby_app).await;
        });

        let active_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let active_addr = active_listener.local_addr().unwrap();
        let active_app = Router::new()
            .route("/webhdfs/v1/", any(active_nn_root_handler))
            .route("/webhdfs/v1/{*path}", any(active_nn_handler))
            .with_state(cluster.clone());
        tokio::spawn(async move {
            let _ = axum::serve(active_listener, active_app).await;
        });

        let mut extra = BTreeMap::new();
        extra.insert("base_path".into(), serde_json::json!("/user/hive/warehouse"));
        extra.insert("file_format".into(), serde_json::json!("parquet"));
        extra.insert("partition_path".into(), serde_json::json!("dt=2026-12-07"));
        extra.insert(
            "namenode_ha_hosts".into(),
            serde_json::json!(format!("127.0.0.1:{}", active_addr.port())),
        );
        let ds = DataSourceSpec {
            id: 201,
            name: "hdfs_ha".into(),
            engine_type: EngineType::Hdfs,
            host: format!("127.0.0.1:{}", standby_addr.port()),
            port: standby_addr.port(),
            http_port: None,
            username: "hive".into(),
            password: String::new(),
            database: "/user/hive/warehouse".into(),
            protocol: Some("http".into()),
            verify_ssl: false,
            extra_config: extra,
        };
        let conn = HdfsConnector::new(&ds, &EffectiveAdvancedParams::default()).unwrap();
        let res = ResourceId::new("dwd", "orders");

        // Ping must fail over automatically from Standby NN -> Active NN
        conn.ping().await.unwrap();
        assert_eq!(conn.list_namespaces().await.unwrap(), vec!["dwd"]);

        // Write real Snappy-compressed Parquet via 307 NameNode -> DataNode PUT
        conn.prepare_target(&res, false, None).await.unwrap();
        let events = vec![
            (
                DmlOp::Insert,
                RowRecord {
                    columns: vec!["id".into(), "user".into(), "amount".into()],
                    values: vec![
                        CellValue::Int(1),
                        CellValue::String("alice".into()),
                        CellValue::Float(42.5),
                    ],
                },
            ),
            (
                DmlOp::Insert,
                RowRecord {
                    columns: vec!["id".into(), "user".into(), "amount".into()],
                    values: vec![
                        CellValue::Int(2),
                        CellValue::String("bob".into()),
                        CellValue::Float(99.0),
                    ],
                },
            ),
        ];
        let write_out = conn
            .write_batch(&res, &events, WriteMode::Append, None, false)
            .await
            .unwrap();
        assert_eq!(write_out.written_rows, 2);
        assert!(write_out.bytes_written > 0);

        // Introspect schema from the real Parquet written on DataNode + verify Hive partition `dt`
        assert_eq!(conn.list_resources("dwd").await.unwrap(), vec!["orders"]);
        let schema = conn.introspect_schema(&res).await.unwrap();
        assert!(schema.column("id").is_some());
        assert!(schema.column("user").is_some());
        assert!(schema.column("dt").is_some());
        assert_eq!(conn.count_rows(&res, None).await.unwrap(), Some(2));

        // Read back via plan_splits + read_split (307 NameNode -> DataNode GET)
        let splits = conn.plan_splits(&res, None, None, 2).await.unwrap();
        assert_eq!(splits.len(), 1);
        let collected = Arc::new(Mutex::new(Vec::<RowRecord>::new()));
        let col_c = collected.clone();
        let mut cb: BatchCallback<'_> = Box::new(move |batch| {
            let c = col_c.clone();
            Box::pin(async move {
                c.lock().await.extend(batch);
                Ok(())
            })
        });
        let n = conn.read_split(&res, &[], &splits[0], 10, &mut cb).await.unwrap();
        assert_eq!(n, 2);
        let rows = collected.lock().await;
        assert_eq!(rows[0].get("id"), Some(&CellValue::Int(1)));
        assert_eq!(rows[0].get("user"), Some(&CellValue::String("alice".into())));
        assert_eq!(rows[0].get("dt"), Some(&CellValue::String("2026-12-07".into())));
    }
}
