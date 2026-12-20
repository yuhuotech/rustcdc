use anyhow::{anyhow, Context, Result};
use async_trait::async_trait;
use chrono::Utc;
use futures::StreamExt;
use reqwest::header::{AUTHORIZATION, CONTENT_TYPE, LOCATION};
use reqwest::redirect::Policy;
use reqwest::{Client, Method, StatusCode};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::net::Ipv6Addr;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tracing::{debug, warn};
use uuid::Uuid;
use rustcdc_connector_api::{
    BatchCallback, BatchSink, BatchSource, CatalogClient, ConnectorCapabilities, ConnectorFactory,
    SinkWriteOutcome, SplitPlan,
};
use rustcdc_connector_objectstore::formats::{
    compress_bytes, decompress_bounded, encode_delimited_with_options, encode_jsonl_with_encoding,
    encode_parquet_with_schema_and_compression, estimate_row_record_bytes,
    introspect_parquet_schema, parse_delimited_with_options, parse_delimiter_escapes,
    parse_jsonl_with_encoding, parse_parquet, truncate_delimited_head_sample_with_delim,
    FileCompression, ObjectFileFormat, TextFormatOptions,
};
use rustcdc_protocol::{
    CellValue, DataSourceSpec, DmlOp, EffectiveAdvancedParams, EngineType, ResourceId, RowRecord,
    WriteMode,
};
use rustcdc_schema::{ColumnSchema, CreateTableOptions, TableSchema};

const DEFAULT_WEBHDFS_PORT: u16 = 9870;
const DEFAULT_MAX_OBJECT_BYTES: usize = 512 * 1024 * 1024;
const MAX_INTROSPECT_BYTES: usize = 64 * 1024 * 1024;
const MAX_COUNT_ROWS_BYTES: u64 = 128 * 1024 * 1024;
const MAX_TRAVERSE_DIRS: usize = 2048;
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
struct FileStatusEnvelope {
    file_status: HdfsFileStatus,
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

fn normalize_hdfs_path(path: &str) -> Result<String> {
    if path.contains('\0') {
        return Err(anyhow!("FATAL_POLICY_ERROR: HDFS 路径包含非法 NUL 字节"));
    }
    let mut parts = Vec::new();
    for seg in path.split('/') {
        let s = seg.trim();
        if s.is_empty() || s == "." {
            continue;
        }
        if s == ".." {
            return Err(anyhow!(
                "FATAL_POLICY_ERROR: HDFS 路径 '{}' 包含非法的 '..' 上级目录跳转",
                path
            ));
        }
        parts.push(s);
    }
    if parts.is_empty() {
        Ok("/".to_string())
    } else {
        Ok(format!("/{}", parts.join("/")))
    }
}

fn join_hdfs_path(base: &str, child: &str) -> Result<String> {
    let b = normalize_hdfs_path(base)?;
    if child.contains('\0') {
        return Err(anyhow!("FATAL_POLICY_ERROR: HDFS 子路径包含非法 NUL 字节"));
    }
    let mut child_parts = Vec::new();
    for seg in child.split('/') {
        let s = seg.trim();
        if s.is_empty() || s == "." {
            continue;
        }
        if s == ".." {
            return Err(anyhow!(
                "FATAL_POLICY_ERROR: HDFS 子路径 '{}' 包含非法的 '..' 上级目录跳转",
                child
            ));
        }
        child_parts.push(s);
    }
    if child_parts.is_empty() {
        Ok(b)
    } else if b == "/" {
        Ok(format!("/{}", child_parts.join("/")))
    } else {
        Ok(format!("{}/{}", b, child_parts.join("/")))
    }
}

fn is_path_under_base(base: &str, candidate: &str) -> bool {
    if base == "/" {
        return candidate.starts_with('/');
    }
    candidate == base
        || candidate
            .strip_prefix(base)
            .is_some_and(|rest| rest.starts_with('/'))
}

/// Extracts Hive-style `key=value` partition columns from relative path segments under `table_root`.
pub fn extract_hive_partitions(table_root: &str, full_file_path: &str) -> Vec<(String, String)> {
    let Ok(root) = normalize_hdfs_path(table_root) else {
        return Vec::new();
    };
    let Ok(file) = normalize_hdfs_path(full_file_path) else {
        return Vec::new();
    };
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

fn format_host_port_endpoint(scheme: &str, raw_host: &str, default_port: u16) -> String {
    let h = raw_host.trim();
    if h.starts_with("http://") || h.starts_with("https://") {
        return h.trim_end_matches('/').to_string();
    }
    if h.starts_with('[') {
        if let Some((_, rest)) = h.split_once(']') {
            if let Some(port_str) = rest.strip_prefix(':') {
                if !port_str.is_empty() && port_str.chars().all(|c| c.is_ascii_digit()) {
                    return format!("{}://{}", scheme, h);
                }
            } else if rest.is_empty() {
                return format!("{}://{}:{}", scheme, h, default_port);
            }
        }
    }
    if h.parse::<Ipv6Addr>().is_ok() {
        return format!("{}://[{}]:{}", scheme, h, default_port);
    }
    if let Some((left, right)) = h.rsplit_once(':') {
        if !right.is_empty()
            && right.chars().all(|c| c.is_ascii_digit())
            && !left.contains(':')
        {
            return format!("{}://{}", scheme, h);
        }
    }
    format!("{}://{}:{}", scheme, h, default_port)
}

fn parse_host_and_optional_port(raw: &str) -> Result<(String, Option<u16>)> {
    let s = raw.trim();
    if s.is_empty() {
        return Err(anyhow!("empty host override"));
    }
    if let Some(after_open) = s.strip_prefix('[') {
        let (addr, rest) = after_open
            .split_once(']')
            .ok_or_else(|| anyhow!("unclosed IPv6 bracket in '{}'", raw))?;
        if addr.is_empty() {
            return Err(anyhow!("empty IPv6 host in '{}'", raw));
        }
        let bracketed = format!("[{}]", addr);
        if rest.is_empty() {
            return Ok((bracketed, None));
        }
        let port_str = rest
            .strip_prefix(':')
            .ok_or_else(|| anyhow!("unexpected suffix after IPv6 host in '{}'", raw))?;
        let port = port_str
            .parse::<u16>()
            .with_context(|| format!("invalid port '{}' in '{}'", port_str, raw))?;
        return Ok((bracketed, Some(port)));
    }
    if s.parse::<Ipv6Addr>().is_ok() {
        return Ok((format!("[{}]", s), None));
    }
    if let Some((left, right)) = s.rsplit_once(':') {
        if left.contains(':') {
            return Err(anyhow!(
                "ambiguous IPv6 host/port '{}' (use bracketed [addr]:port)",
                raw
            ));
        }
        if left.is_empty() {
            return Err(anyhow!("empty host in '{}'", raw));
        }
        let port = right
            .parse::<u16>()
            .with_context(|| format!("invalid port '{}' in '{}'", right, raw))?;
        return Ok((left.to_string(), Some(port)));
    }
    Ok((s.to_string(), None))
}

fn is_forbidden_metadata_ipv4(v4: std::net::Ipv4Addr) -> bool {
    let o = v4.octets();
    // Link-local / AWS/GCP/Azure metadata (169.254.0.0/16) and Aliyun metadata (100.100.100.200)
    (o[0] == 169 && o[1] == 254) || o == [100, 100, 100, 200]
}

fn validate_datanode_redirect_url(nn_base: &url::Url, dn: &url::Url) -> Result<()> {
    let scheme = dn.scheme();
    if scheme != "http" && scheme != "https" {
        return Err(anyhow!(
            "FATAL_POLICY_ERROR: WebHDFS DataNode 重定向仅允许 http/https 协议 (got '{}')",
            scheme
        ));
    }
    if nn_base.scheme() == "https" && scheme != "https" {
        return Err(anyhow!(
            "FATAL_POLICY_ERROR: 禁止 WebHDFS DataNode 重定向从 HTTPS 降级为 HTTP"
        ));
    }
    match dn.host() {
        Some(url::Host::Ipv4(v4)) => {
            if is_forbidden_metadata_ipv4(v4) {
                return Err(anyhow!(
                    "FATAL_POLICY_ERROR: WebHDFS DataNode 重定向指向受限链路本地/云元数据地址 {}",
                    v4
                ));
            }
        }
        Some(url::Host::Ipv6(v6)) => {
            let is_link_local = (v6.segments()[0] & 0xffc0) == 0xfe80;
            let mapped_forbidden = v6.to_ipv4_mapped().is_some_and(is_forbidden_metadata_ipv4);
            if is_link_local || mapped_forbidden {
                return Err(anyhow!(
                    "FATAL_POLICY_ERROR: WebHDFS DataNode 重定向指向受限 IPv6 链路本地/云元数据地址 {}",
                    v6
                ));
            }
        }
        Some(url::Host::Domain(d)) => {
            let lower = d.trim_end_matches('.').to_ascii_lowercase();
            if lower.is_empty()
                || lower == "metadata.google.internal"
                || lower == "metadata.goog"
                || lower.ends_with(".metadata.google.internal")
            {
                return Err(anyhow!(
                    "FATAL_POLICY_ERROR: WebHDFS DataNode 重定向指向受限元数据域名 '{}'",
                    d
                ));
            }
        }
        None => {
            return Err(anyhow!(
                "FATAL_POLICY_ERROR: WebHDFS DataNode 重定向缺少合法主机名"
            ));
        }
    }
    Ok(())
}

fn urls_same_origin(a: &str, b: &str) -> bool {
    let (Ok(ua), Ok(ub)) = (url::Url::parse(a), url::Url::parse(b)) else {
        return false;
    };
    ua.scheme().eq_ignore_ascii_case(ub.scheme())
        && ua.host_str().map(str::to_ascii_lowercase) == ub.host_str().map(str::to_ascii_lowercase)
        && ua.port_or_known_default() == ub.port_or_known_default()
}

fn redact_url_for_log(raw: &str) -> String {
    match url::Url::parse(raw) {
        Ok(mut u) => {
            let had_query = u.query().is_some();
            let _ = u.set_username("");
            let _ = u.set_password(None);
            u.set_query(None);
            u.set_fragment(None);
            if had_query {
                format!("{}?<redacted>", u)
            } else {
                u.to_string()
            }
        }
        Err(_) => raw.split('?').next().unwrap_or("<redacted>").to_string(),
    }
}

fn parse_namenode_endpoints(ds: &DataSourceSpec) -> Vec<String> {
    let scheme = match ds.protocol.as_deref().map(str::trim) {
        Some(p) if p.eq_ignore_ascii_case("https") || p.eq_ignore_ascii_case("swebhdfs") => "https",
        _ => "http",
    };
    let default_port = ds.http_port.unwrap_or(if ds.port > 0 {
        ds.port
    } else {
        DEFAULT_WEBHDFS_PORT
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
        .map(|h| format_host_port_endpoint(scheme, &h, default_port))
        .collect()
}

#[derive(Debug, Default)]
struct HdfsTableBuffer {
    rows: Vec<RowRecord>,
    approx_bytes: usize,
    target_schema: Option<TableSchema>,
    target_dir: Option<String>,
    staged_renames: Vec<(String, String)>, // (staging_file_path, final_file_path)
    staging_dirs: Vec<String>,
}

#[derive(Debug, Default)]
struct HdfsWriteBuffer {
    tables: HashMap<(String, String), HdfsTableBuffer>,
}

/// Pure-Rust Apache HDFS / Hive storage connector over WebHDFS / HttpFS REST API v1.
#[derive(Clone)]
pub struct HdfsConnector {
    http: Client,
    ds: DataSourceSpec,
    namenodes: Vec<String>,
    active_nn: Arc<AtomicUsize>,
    base_path: String,
    user_name: Option<String>,
    file_format: ObjectFileFormat,
    compression: FileCompression,
    encoding: String,
    field_delimiter: Option<String>,
    line_delimiter: String,
    null_format: Option<String>,
    max_file_size_bytes: usize,
    max_object_bytes: usize,
    write_conflict_mode: String,
    staging_commit: bool,
    hive_style: bool,
    parse_hive_partitions: bool,
    has_header: bool,
    datanode_host_override: Option<String>,
    instance_nonce: String,
    write_buf: Arc<tokio::sync::Mutex<HdfsWriteBuffer>>,
}

impl HdfsConnector {
    pub fn new(ds: &DataSourceSpec, adv: &EffectiveAdvancedParams) -> Result<Self> {
        let timeout = Duration::from_secs(adv.query_timeout_secs.clamp(15, 600));
        // Explicitly disable automatic redirects so WebHDFS 307 NameNode->DataNode handoff works
        // cleanly for PUT uploads and optional DataNode host overrides.
        let http = Client::builder()
            .connect_timeout(Duration::from_secs(10))
            .timeout(timeout)
            .redirect(Policy::none())
            .danger_accept_invalid_certs(!ds.verify_ssl)
            .build()
            .context("failed to build WebHDFS HTTP client")?;
        let namenodes = parse_namenode_endpoints(ds);
        let base_path = if let Some(bp) = ds
            .extra_config
            .get("base_path")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            normalize_hdfs_path(bp)?
        } else {
            let db = ds.database.trim();
            if db.starts_with('/') {
                normalize_hdfs_path(db)?
            } else {
                "/user/hive/warehouse".to_string()
            }
        };
        let has_delegation_token = ds
            .extra_config
            .get("delegation_token")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .is_some_and(|s| !s.is_empty());
        let user_name = if !ds.username.trim().is_empty() {
            Some(ds.username.trim().to_string())
        } else if has_delegation_token {
            None
        } else {
            Some("hdfs".to_string())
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
        let max_object_bytes = ds
            .extra_config
            .get("max_object_bytes")
            .and_then(|v| v.as_u64())
            .map(|n| n as usize)
            .unwrap_or(DEFAULT_MAX_OBJECT_BYTES);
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
        let instance_nonce = Uuid::new_v4().simple().to_string();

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
            max_object_bytes,
            write_conflict_mode,
            staging_commit,
            hive_style,
            parse_hive_partitions,
            has_header,
            datanode_host_override,
            instance_nonce,
            write_buf: Arc::new(tokio::sync::Mutex::new(HdfsWriteBuffer::default())),
        })
    }

    fn ensure_under_base_path(&self, path: &str) -> Result<String> {
        let norm = normalize_hdfs_path(path)?;
        if !is_path_under_base(&self.base_path, &norm) {
            return Err(anyhow!(
                "FATAL_POLICY_ERROR: HDFS 路径 '{}' 超出配置的 base_path '{}'",
                norm,
                self.base_path
            ));
        }
        Ok(norm)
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
        let norm = normalize_hdfs_path(hdfs_path)?;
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
            if let Some(ref user) = self.user_name {
                qp.append_pair("user.name", user);
            }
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

    fn apply_datanode_auth(
        &self,
        req: reqwest::RequestBuilder,
        dn_url: &str,
        nn_base: &str,
    ) -> reqwest::RequestBuilder {
        if urls_same_origin(dn_url, nn_base) {
            self.apply_auth(req)
        } else {
            req
        }
    }

    fn rewrite_datanode_location(&self, raw_loc: &str, nn_base: &str) -> Result<String> {
        let base = url::Url::parse(nn_base)
            .with_context(|| format!("invalid active NameNode URL '{}'", redact_url_for_log(nn_base)))?;
        let mut parsed = base
            .join(raw_loc)
            .with_context(|| "invalid WebHDFS Location header".to_string())?;
        if let Some(ref override_host) = self.datanode_host_override {
            let (host, port) = parse_host_and_optional_port(override_host)?;
            parsed
                .set_host(Some(&host))
                .map_err(|_| anyhow!("invalid datanode_host_override host '{}'", override_host))?;
            if let Some(p) = port {
                parsed.set_port(Some(p)).map_err(|_| {
                    anyhow!(
                        "invalid datanode_host_override port '{}' in '{}'",
                        p,
                        override_host
                    )
                })?;
            }
        }
        validate_datanode_redirect_url(&base, &parsed)?;
        Ok(parsed.to_string())
    }

    /// Sends a NameNode WebHDFS metadata request with automatic HA failover on StandbyException / connect error.
    async fn send_namenode_request(
        &self,
        method: Method,
        hdfs_path: &str,
        op: &str,
        extra: &[(&str, &str)],
    ) -> Result<(reqwest::Response, String)> {
        let total = self.namenodes.len();
        let start = self.active_nn.load(Ordering::Relaxed) % total;
        let mut last_err = None;

        for offset in 0..total {
            let idx = (start + offset) % total;
            let nn = &self.namenodes[idx];
            let safe_nn = redact_url_for_log(nn);
            let url = self.build_webhdfs_url(nn, hdfs_path, op, extra)?;
            match self.apply_auth(self.http.request(method.clone(), url)).send().await {
                Ok(resp) => {
                    if resp.status() == StatusCode::FORBIDDEN && total > 1 {
                        let body = resp.text().await.unwrap_or_default();
                        if body.contains("StandbyException") || body.contains("RetriableException") {
                            warn!(
                                "WebHDFS NameNode {} is in Standby; failing over to next NameNode",
                                safe_nn
                            );
                            last_err = Some(anyhow!(
                                "NameNode {} StandbyException: {}",
                                safe_nn,
                                body
                            ));
                            continue;
                        }
                        return Err(anyhow!(
                            "WebHDFS 403 Forbidden on {} ({}): {}",
                            hdfs_path,
                            op,
                            body
                        ));
                    }
                    if matches!(
                        resp.status(),
                        StatusCode::BAD_GATEWAY | StatusCode::SERVICE_UNAVAILABLE
                    ) && total > 1
                    {
                        let st = resp.status();
                        let body = resp.text().await.unwrap_or_default();
                        warn!(
                            "WebHDFS NameNode {} returned HTTP {}; failing over to next NameNode",
                            safe_nn,
                            st.as_u16()
                        );
                        last_err = Some(anyhow!(
                            "NameNode {} HTTP {}: {}",
                            safe_nn,
                            st.as_u16(),
                            body
                        ));
                        continue;
                    }
                    self.active_nn.store(idx, Ordering::Relaxed);
                    return Ok((resp, nn.clone()));
                }
                Err(e) => {
                    let clean_err = e.without_url();
                    warn!("WebHDFS NameNode {} transport error: {}", safe_nn, clean_err);
                    last_err = Some(anyhow!(
                        "WebHDFS NameNode {} transport error: {}",
                        safe_nn,
                        clean_err
                    ));
                }
            }
        }
        Err(last_err.unwrap_or_else(|| anyhow!("All WebHDFS NameNodes unreachable")))
    }

    async fn get_file_status(&self, path: &str) -> Result<Option<HdfsFileStatus>> {
        let (resp, _) = self
            .send_namenode_request(Method::GET, path, "GETFILESTATUS", &[])
            .await?;
        let status = resp.status();
        if status == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        let body = resp.text().await.unwrap_or_default();
        if !status.is_success() {
            return Err(anyhow!(
                "WebHDFS GETFILESTATUS failed on {} (status={}): {}",
                path,
                status.as_u16(),
                body
            ));
        }
        let env: FileStatusEnvelope = serde_json::from_str(&body)
            .with_context(|| format!("failed to parse WebHDFS GETFILESTATUS JSON for {}", path))?;
        Ok(Some(env.file_status))
    }

    async fn list_status(&self, dir_path: &str) -> Result<Vec<HdfsFileStatus>> {
        let (resp, _) = self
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
        let (resp, _) = self
            .send_namenode_request(Method::PUT, dir_path, "MKDIRS", &[])
            .await?;
        let status = resp.status();
        let body = resp.text().await.unwrap_or_default();
        if !status.is_success() {
            return Err(anyhow!(
                "WebHDFS MKDIRS failed on {} (status={}): {}",
                dir_path,
                status.as_u16(),
                body
            ));
        }
        if let Ok(v) = serde_json::from_str::<serde_json::Value>(&body) {
            if v.get("boolean").and_then(|b| b.as_bool()) == Some(false) {
                return Err(anyhow!(
                    "WebHDFS MKDIRS on {} returned boolean=false",
                    dir_path
                ));
            }
        }
        Ok(())
    }

    async fn delete_recursive(&self, path: &str) -> Result<()> {
        let (resp, _) = self
            .send_namenode_request(Method::DELETE, path, "DELETE", &[("recursive", "true")])
            .await?;
        let status = resp.status();
        if status == StatusCode::NOT_FOUND {
            return Ok(());
        }
        let body = resp.text().await.unwrap_or_default();
        if !status.is_success() {
            return Err(anyhow!(
                "WebHDFS DELETE failed on {} (status={}): {}",
                path,
                status.as_u16(),
                body
            ));
        }
        if let Ok(v) = serde_json::from_str::<serde_json::Value>(&body) {
            if v.get("boolean").and_then(|b| b.as_bool()) == Some(false) {
                return Err(anyhow!(
                    "WebHDFS DELETE on {} returned boolean=false",
                    path
                ));
            }
        }
        Ok(())
    }

    async fn read_response_bounded(
        resp: reqwest::Response,
        hdfs_path: &str,
        max_bytes: usize,
    ) -> Result<Vec<u8>> {
        if let Some(cl) = resp.content_length() {
            if cl > max_bytes as u64 {
                return Err(anyhow!(
                    "WebHDFS file '{}' size {} exceeds max_object_bytes limit ({} bytes)",
                    hdfs_path,
                    cl,
                    max_bytes
                ));
            }
        }
        let mut out = Vec::new();
        let mut stream = resp.bytes_stream();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk
                .with_context(|| format!("WebHDFS stream read failed on '{}'", hdfs_path))?;
            if out.len().saturating_add(chunk.len()) > max_bytes {
                return Err(anyhow!(
                    "WebHDFS file '{}' exceeded max_object_bytes limit ({} bytes)",
                    hdfs_path,
                    max_bytes
                ));
            }
            out.extend_from_slice(&chunk);
        }
        Ok(out)
    }

    async fn read_file_bytes(&self, hdfs_path: &str, max_bytes: usize) -> Result<Vec<u8>> {
        self.read_file_bytes_with_length(hdfs_path, max_bytes, None)
            .await
    }

    async fn read_file_bytes_with_length(
        &self,
        hdfs_path: &str,
        max_bytes: usize,
        length: Option<usize>,
    ) -> Result<Vec<u8>> {
        let len_str = length.map(|n| n.to_string());
        let extra: Vec<(&str, &str)> = match len_str.as_deref() {
            Some(l) => vec![("offset", "0"), ("length", l)],
            None => Vec::new(),
        };
        let (resp, nn_base) = self
            .send_namenode_request(Method::GET, hdfs_path, "OPEN", &extra)
            .await?;
        let status = resp.status();
        if status.is_redirection() {
            let loc = resp
                .headers()
                .get(LOCATION)
                .and_then(|v| v.to_str().ok())
                .ok_or_else(|| anyhow!("WebHDFS OPEN redirect missing Location header"))?;
            let dn_url = self.rewrite_datanode_location(loc, &nn_base)?;
            let safe_dn_url = redact_url_for_log(&dn_url);
            let dn_resp = self
                .apply_datanode_auth(self.http.get(&dn_url), &dn_url, &nn_base)
                .send()
                .await
                .map_err(|e| {
                    anyhow!(
                        "WebHDFS DataNode GET failed ({}): {}",
                        safe_dn_url,
                        e.without_url()
                    )
                })?;
            if !dn_resp.status().is_success() {
                let code = dn_resp.status().as_u16();
                let body = dn_resp.text().await.unwrap_or_default();
                return Err(anyhow!(
                    "WebHDFS DataNode OPEN error (status={}): {}",
                    code,
                    body
                ));
            }
            return Self::read_response_bounded(dn_resp, hdfs_path, max_bytes).await;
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
        Self::read_response_bounded(resp, hdfs_path, max_bytes).await
    }

    async fn write_file_bytes(&self, hdfs_path: &str, payload: Vec<u8>) -> Result<()> {
        let (resp, nn_base) = self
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
            let dn_url = self.rewrite_datanode_location(loc, &nn_base)?;
            let safe_dn_url = redact_url_for_log(&dn_url);
            debug!("WebHDFS CREATE redirecting {} -> {}", hdfs_path, safe_dn_url);
            let dn_resp = self
                .apply_datanode_auth(
                    self.http
                        .put(&dn_url)
                        .header(CONTENT_TYPE, "application/octet-stream")
                        .body(payload),
                    &dn_url,
                    &nn_base,
                )
                .send()
                .await
                .map_err(|e| {
                    anyhow!(
                        "WebHDFS DataNode PUT failed ({}): {}",
                        safe_dn_url,
                        e.without_url()
                    )
                })?;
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
            return Err(anyhow!(
                "WebHDFS CREATE on {} returned unexpected {} without 3xx DataNode redirect; payload ({} bytes) was not written",
                hdfs_path,
                status.as_u16(),
                payload.len()
            ));
        }
        let body = resp.text().await.unwrap_or_default();
        Err(anyhow!(
            "WebHDFS CREATE failed on {} (status={}): {}",
            hdfs_path,
            status.as_u16(),
            body
        ))
    }

    async fn resolve_namespace_dir(&self, namespace: &str) -> Result<String> {
        let ns = namespace.trim();
        if ns.is_empty()
            || ns.eq_ignore_ascii_case("_default")
            || ns.eq_ignore_ascii_case("default")
        {
            return Ok(self.base_path.clone());
        }
        if ns.starts_with('/') {
            return self.ensure_under_base_path(ns);
        }
        if self.hive_style && !ns.ends_with(".db") {
            let hive_candidate = join_hdfs_path(&self.base_path, &format!("{}.db", ns))?;
            let hive_candidate = self.ensure_under_base_path(&hive_candidate)?;
            if let Some(st) = self.get_file_status(&hive_candidate).await? {
                if st.entry_type.eq_ignore_ascii_case("DIRECTORY") {
                    return Ok(hive_candidate);
                }
            }
        }
        let joined = join_hdfs_path(&self.base_path, ns)?;
        self.ensure_under_base_path(&joined)
    }

    async fn resolve_table_dir(&self, resource: &ResourceId) -> Result<String> {
        if resource.name.trim().starts_with('/') {
            return self.ensure_under_base_path(resource.name.trim());
        }
        let ns_dir = self.resolve_namespace_dir(&resource.namespace).await?;
        let joined = join_hdfs_path(&ns_dir, &resource.name)?;
        self.ensure_under_base_path(&joined)
    }

    async fn collect_data_files_recursive(&self, root_dir: &str) -> Result<Vec<(String, u64)>> {
        self.collect_data_files_recursive_with_limit(root_dir, MAX_TRAVERSE_DIRS)
            .await
    }

    async fn collect_data_files_recursive_with_limit(
        &self,
        root_dir: &str,
        max_dirs: usize,
    ) -> Result<Vec<(String, u64)>> {
        let norm_root = self.ensure_under_base_path(root_dir)?;
        let mut files = Vec::new();
        let mut stack = vec![norm_root.clone()];
        let mut visited_dirs = 0usize;

        while let Some(dir) = stack.pop() {
            if visited_dirs >= max_dirs {
                return Err(anyhow!(
                    "WebHDFS directory traversal on '{}' exceeded MAX_DIRS limit ({})",
                    norm_root,
                    max_dirs
                ));
            }
            visited_dirs += 1;
            let entries = self.list_status(&dir).await?;
            for entry in entries {
                if entry.path_suffix.is_empty() {
                    // WebHDFS LISTSTATUS on a single FILE returns one entry with empty pathSuffix.
                    if entry.entry_type.eq_ignore_ascii_case("FILE") && entry.length > 0 {
                        let base = dir.rsplit('/').next().unwrap_or("");
                        if !is_hdfs_marker_file(base) {
                            files.push((dir.clone(), entry.length));
                        }
                    }
                    continue;
                }
                if is_hdfs_marker_file(&entry.path_suffix) {
                    continue;
                }
                let child = join_hdfs_path(&dir, &entry.path_suffix)?;
                let child = self.ensure_under_base_path(&child)?;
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
        let (resp, _) = self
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

    fn detect_file_format(&self, file_path: &str, magic: &[u8]) -> ObjectFileFormat {
        if magic.len() >= 4 && &magic[..4] == b"PAR1" {
            return ObjectFileFormat::Parquet;
        }
        if let Some(cfg_fmt) = self.ds.extra_config.get("file_format").and_then(|v| v.as_str()) {
            if !cfg_fmt.trim().is_empty() {
                return ObjectFileFormat::detect(Some(cfg_fmt), file_path);
            }
        }
        let low = file_path.to_ascii_lowercase();
        let bare = low
            .strip_suffix(".gz")
            .or_else(|| low.strip_suffix(".zst"))
            .or_else(|| low.strip_suffix(".zstd"))
            .or_else(|| low.strip_suffix(".snappy"))
            .or_else(|| low.strip_suffix(".sz"))
            .unwrap_or(&low);
        if bare.ends_with(".parquet") || bare.ends_with(".pq") {
            ObjectFileFormat::Parquet
        } else if bare.ends_with(".csv") || bare.ends_with(".txt") || bare.ends_with(".dat") {
            ObjectFileFormat::Csv
        } else if bare.ends_with(".tsv") {
            ObjectFileFormat::Tsv
        } else if bare.ends_with(".json") || bare.ends_with(".jsonl") || bare.ends_with(".ndjson") {
            ObjectFileFormat::Jsonl
        } else {
            // Extensionless Hive bucket files (e.g. `000000_0`) fall back to connector default format
            self.file_format
        }
    }

    fn decode_file_rows(&self, file_path: &str, raw_bytes: Vec<u8>) -> Result<Vec<RowRecord>> {
        let fmt = self.detect_file_format(file_path, &raw_bytes);
        let max_uncompressed = self.max_object_bytes as u64;
        match fmt {
            ObjectFileFormat::Parquet => parse_parquet(raw_bytes),
            ObjectFileFormat::Jsonl => {
                let data = decompress_bounded(file_path, raw_bytes, max_uncompressed)?;
                parse_jsonl_with_encoding(&data, &self.encoding)
            }
            ObjectFileFormat::Csv => {
                let data = decompress_bounded(file_path, raw_bytes, max_uncompressed)?;
                let opts = self.text_format_options(",");
                parse_delimited_with_options(&data, &opts)
            }
            ObjectFileFormat::Tsv => {
                let data = decompress_bounded(file_path, raw_bytes, max_uncompressed)?;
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
                encode_parquet_with_schema_and_compression(rows, target_schema, self.compression)?,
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

    async fn resolve_write_target_dir_path(&self, resource: &ResourceId) -> Result<String> {
        let mut target_dir = self.resolve_table_dir(resource).await?;
        if let Some(part_tpl) = self
            .ds
            .extra_config
            .get("partition_path")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            if part_tpl.starts_with('/') {
                return Err(anyhow!(
                    "FATAL_POLICY_ERROR: HDFS partition_path '{}' 必须为相对路径",
                    part_tpl
                ));
            }
            let today = Utc::now().format("%Y-%m-%d").to_string();
            let rendered = part_tpl.replace("{{date}}", &today);
            target_dir = join_hdfs_path(&target_dir, &rendered)?;
        }
        self.ensure_under_base_path(&target_dir)
    }

    async fn flush_hdfs_rows_part(
        &self,
        target_dir: &str,
        rows: &[RowRecord],
        target_schema: Option<&TableSchema>,
    ) -> Result<(u64, Option<(String, String, String)>)> {
        if rows.is_empty() {
            return Ok((0, None));
        }
        let target_dir = self.ensure_under_base_path(target_dir)?;
        let (payload, ext) = self.encode_rows_payload(rows, target_schema)?;
        self.mkdirs(&target_dir).await?;
        let seq = HDFS_PART_SEQ.fetch_add(1, Ordering::Relaxed);
        let ts = Utc::now().format("%Y%m%dT%H%M%S%3f");
        let file_name = format!("part_{}_{}_{:06}.{}", ts, self.instance_nonce, seq, ext);
        let final_path = join_hdfs_path(&target_dir, &file_name)?;
        let bytes_written = payload.len() as u64;
        if self.staging_commit {
            let stg_dir =
                join_hdfs_path(&target_dir, &format!("_rcdc_tmp_{}", self.instance_nonce))?;
            self.mkdirs(&stg_dir).await?;
            let stg_path = join_hdfs_path(&stg_dir, &file_name)?;
            self.write_file_bytes(&stg_path, payload).await?;
            Ok((bytes_written, Some((stg_dir, stg_path, final_path))))
        } else {
            self.write_file_bytes(&final_path, payload).await?;
            Ok((bytes_written, None))
        }
    }
}

fn widen_inferred_type(existing: &str, incoming: &str) -> &'static str {
    if existing == incoming {
        return match existing {
            "boolean" => "boolean",
            "bigint" => "bigint",
            "double" => "double",
            "decimal" => "decimal",
            "binary" => "binary",
            "array" => "array",
            "json" => "json",
            _ => "string",
        };
    }
    match (existing, incoming) {
        ("bigint", "double") | ("double", "bigint") => "double",
        ("bigint", "decimal") | ("decimal", "bigint") => "decimal",
        _ => "string",
    }
}

fn infer_schema_from_rows(resource: &ResourceId, rows: &[RowRecord]) -> TableSchema {
    let mut cols: Vec<ColumnSchema> = Vec::new();
    let mut seen_non_null: Vec<bool> = Vec::new();
    for r in rows.iter().take(200) {
        for (c, v) in r.columns.iter().zip(r.values.iter()) {
            let is_non_null = !v.is_null();
            if let Some(pos) = cols.iter().position(|x| x.name == *c) {
                if is_non_null {
                    let dt = infer_cell_logical_type(v);
                    if !seen_non_null[pos] {
                        cols[pos].data_type = dt.to_string();
                        cols[pos].raw_column_type = dt.to_string();
                        seen_non_null[pos] = true;
                    } else {
                        let widened = widen_inferred_type(&cols[pos].data_type, dt);
                        cols[pos].data_type = widened.to_string();
                        cols[pos].raw_column_type = widened.to_string();
                    }
                }
            } else {
                let dt = infer_cell_logical_type(v);
                let mut col = ColumnSchema::from_raw_type(c, dt);
                col.nullable = true;
                cols.push(col);
                seen_non_null.push(is_non_null);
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
        let (resp, _) = self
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
        let ns_dir = self.resolve_namespace_dir(namespace).await?;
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
        let table_dir = self.resolve_table_dir(resource).await?;
        let files = self.collect_data_files_recursive(&table_dir).await?;
        let Some((sample_file, sample_len)) = files.first() else {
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
        let introspect_cap = self.max_object_bytes.min(MAX_INTROSPECT_BYTES);
        let fmt_hint = self.detect_file_format(sample_file, &[]);
        let is_compressed =
            FileCompression::detect_from_key_and_magic(sample_file, &[]) != FileCompression::None;
        let utf8_safe = {
            let e = self.encoding.trim().to_ascii_lowercase();
            e.is_empty() || matches!(e.as_str(), "utf-8" | "utf8" | "ascii" | "us-ascii")
        };
        let can_head_sample = *sample_len > introspect_cap as u64
            && !is_compressed
            && utf8_safe
            && match fmt_hint {
                ObjectFileFormat::Csv | ObjectFileFormat::Tsv => {
                    let default_delim = if fmt_hint == ObjectFileFormat::Tsv {
                        "\t"
                    } else {
                        ","
                    };
                    let opts = self.text_format_options(default_delim);
                    opts.field_delimiter.len() == 1
                        && (opts.line_delimiter == "\n" || opts.line_delimiter == "\r\n")
                }
                ObjectFileFormat::Jsonl => true,
                ObjectFileFormat::Parquet => false,
            };

        let raw = if can_head_sample {
            let sample_len_cap = 65_536usize.min(introspect_cap);
            let mut sample = self
                .read_file_bytes_with_length(sample_file, sample_len_cap, Some(sample_len_cap))
                .await?;
            if FileCompression::detect_from_key_and_magic(sample_file, &sample)
                != FileCompression::None
            {
                return Err(anyhow!(
                    "WebHDFS sample file '{}' size {} exceeds schema introspection limit ({} bytes)",
                    sample_file,
                    sample_len,
                    introspect_cap
                ));
            }
            let truncated_ok = match fmt_hint {
                ObjectFileFormat::Csv | ObjectFileFormat::Tsv => {
                    let default_delim = if fmt_hint == ObjectFileFormat::Tsv {
                        "\t"
                    } else {
                        ","
                    };
                    let delim_byte = self
                        .text_format_options(default_delim)
                        .field_delimiter
                        .as_bytes()[0];
                    if let Some(cut) = truncate_delimited_head_sample_with_delim(&sample, delim_byte)
                    {
                        sample.truncate(cut);
                        true
                    } else {
                        false
                    }
                }
                ObjectFileFormat::Jsonl => {
                    if let Some(last_nl) = sample.iter().rposition(|&b| b == b'\n') {
                        sample.truncate(last_nl + 1);
                        true
                    } else {
                        false
                    }
                }
                ObjectFileFormat::Parquet => false,
            };
            if !truncated_ok {
                return Err(anyhow!(
                    "WebHDFS sample file '{}' size {} exceeds schema introspection limit ({} bytes)",
                    sample_file,
                    sample_len,
                    introspect_cap
                ));
            }
            sample
        } else {
            if *sample_len > introspect_cap as u64 {
                return Err(anyhow!(
                    "WebHDFS sample file '{}' size {} exceeds schema introspection limit ({} bytes)",
                    sample_file,
                    sample_len,
                    introspect_cap
                ));
            }
            self.read_file_bytes(sample_file, introspect_cap).await?
        };

        let effective_fmt = self.detect_file_format(sample_file, &raw);
        if effective_fmt == ObjectFileFormat::Parquet {
            let mut cols = introspect_parquet_schema(raw)?;
            if self.parse_hive_partitions {
                for (pk, _) in extract_hive_partitions(&table_dir, sample_file) {
                    if !cols.iter().any(|c| c.name.eq_ignore_ascii_case(&pk)) {
                        let mut pcol = ColumnSchema::from_raw_type(&pk, "string");
                        pcol.nullable = true;
                        cols.push(pcol);
                    }
                }
            }
            return Ok(TableSchema {
                database: resource.namespace.clone(),
                table: resource.name.clone(),
                columns: cols,
                primary_keys: Vec::new(),
                unique_keys: Vec::new(),
                comment: None,
                table_model: Some("HDFS".to_string()),
            });
        }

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
        let dir = self.resolve_table_dir(resource).await?;
        self.mkdirs(&dir).await
    }

    async fn count_rows(&self, resource: &ResourceId, _filter: Option<&str>) -> Result<Option<i64>> {
        let table_dir = self.resolve_table_dir(resource).await?;
        let files = self.collect_data_files_recursive(&table_dir).await?;
        if files.len() > 64 {
            return Ok(None);
        }
        let total_cap = MAX_COUNT_ROWS_BYTES.min(self.max_object_bytes as u64);
        let estimated_total: u64 = files
            .iter()
            .fold(0u64, |acc, (_, len)| acc.saturating_add(*len));
        if estimated_total > total_cap {
            return Ok(None);
        }
        let mut total: i64 = 0;
        let mut remaining_bytes = total_cap as usize;
        for (path, _) in files {
            let raw = self.read_file_bytes(&path, remaining_bytes).await?;
            remaining_bytes = remaining_bytes.saturating_sub(raw.len());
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
        let table_dir = self.resolve_table_dir(resource).await?;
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
        let table_root = self.ensure_under_base_path(&spec.table_root)?;
        let chunk_sz = batch_size.max(1);
        let mut buf: Vec<RowRecord> = Vec::with_capacity(chunk_sz);
        let mut total = 0u64;

        for file_path in &spec.files {
            let safe_path = self.ensure_under_base_path(file_path)?;
            let raw = self.read_file_bytes(&safe_path, self.max_object_bytes).await?;
            let rows = self.decode_file_rows(&safe_path, raw)?;
            let parts = if self.parse_hive_partitions {
                extract_hive_partitions(&table_root, &safe_path)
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
        let dir = self.resolve_write_target_dir_path(resource).await?;
        if self.write_conflict_mode == "non_conflict" || self.write_conflict_mode == "nonconflict" {
            let files = self.collect_data_files_recursive(&dir).await?;
            if !files.is_empty() {
                return Err(anyhow!(
                    "FATAL_POLICY_ERROR: HDFS 目标目录 '{}' 已存在 {} 个数据文件，write_conflict_mode=non_conflict 拒绝覆盖写入",
                    dir,
                    files.len()
                ));
            }
        } else if truncate_before_write || self.write_conflict_mode == "truncate" {
            if dir == "/" {
                return Err(anyhow!(
                    "FATAL_POLICY_ERROR: 拒绝截断 HDFS 根目录 '/'"
                ));
            }
            if self.get_file_status(&dir).await?.is_some() {
                self.delete_recursive(&dir).await?;
            }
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
        let buf_key = (resource.namespace.clone(), resource.name.clone());
        let target_dir = {
            let guard = self.write_buf.lock().await;
            guard.tables.get(&buf_key).and_then(|e| e.target_dir.clone())
        };
        let target_dir = match target_dir {
            Some(dir) => dir,
            None => self.resolve_write_target_dir_path(resource).await?,
        };

        if self.max_file_size_bytes > 0 {
            let mut flush_rows: Option<(Vec<RowRecord>, Option<TableSchema>)> = None;
            {
                let mut guard = self.write_buf.lock().await;
                let entry = guard.tables.entry(buf_key.clone()).or_default();
                if entry.target_dir.is_none() {
                    entry.target_dir = Some(target_dir.clone());
                }
                if entry.target_schema.is_none() {
                    entry.target_schema = target_schema.cloned();
                }
                for r in rows {
                    entry.approx_bytes = entry
                        .approx_bytes
                        .saturating_add(estimate_row_record_bytes(&r));
                    entry.rows.push(r);
                }
                if entry.approx_bytes >= self.max_file_size_bytes {
                    let drained = std::mem::take(&mut entry.rows);
                    entry.approx_bytes = 0;
                    flush_rows = Some((drained, entry.target_schema.clone()));
                }
            }
            let mut bytes_written = 0u64;
            if let Some((to_flush, schema_opt)) = flush_rows {
                let (b, staged) = self
                    .flush_hdfs_rows_part(&target_dir, &to_flush, schema_opt.as_ref())
                    .await?;
                bytes_written = b;
                if let Some((stg_dir, stg_path, final_path)) = staged {
                    let mut guard = self.write_buf.lock().await;
                    let entry = guard.tables.entry(buf_key).or_default();
                    if entry.target_dir.is_none() {
                        entry.target_dir = Some(target_dir);
                    }
                    entry.staged_renames.push((stg_path, final_path));
                    if !entry.staging_dirs.contains(&stg_dir) {
                        entry.staging_dirs.push(stg_dir);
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
            .flush_hdfs_rows_part(&target_dir, &rows, target_schema)
            .await?;
        if let Some((stg_dir, stg_path, final_path)) = staged {
            let mut guard = self.write_buf.lock().await;
            let entry = guard.tables.entry(buf_key).or_default();
            if entry.target_dir.is_none() {
                entry.target_dir = Some(target_dir);
            }
            entry.staged_renames.push((stg_path, final_path));
            if !entry.staging_dirs.contains(&stg_dir) {
                entry.staging_dirs.push(stg_dir);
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
        let buf_key = (resource.namespace.clone(), resource.name.clone());
        let mut table_buf = {
            let mut guard = self.write_buf.lock().await;
            guard.tables.remove(&buf_key).unwrap_or_default()
        };
        let target_dir = match table_buf.target_dir.clone() {
            Some(dir) => dir,
            None => match self.resolve_write_target_dir_path(resource).await {
                Ok(dir) => dir,
                Err(e) => {
                    if !table_buf.rows.is_empty() || !table_buf.staged_renames.is_empty() {
                        let mut guard = self.write_buf.lock().await;
                        guard.tables.insert(buf_key, table_buf);
                    }
                    return Err(e);
                }
            },
        };
        table_buf.target_dir = Some(target_dir.clone());
        if !table_buf.rows.is_empty() {
            match self
                .flush_hdfs_rows_part(
                    &target_dir,
                    &table_buf.rows,
                    table_buf.target_schema.as_ref(),
                )
                .await
            {
                Ok((_, staged)) => {
                    table_buf.rows.clear();
                    table_buf.approx_bytes = 0;
                    if let Some((stg_dir, stg_path, final_path)) = staged {
                        table_buf.staged_renames.push((stg_path, final_path));
                        if !table_buf.staging_dirs.contains(&stg_dir) {
                            table_buf.staging_dirs.push(stg_dir);
                        }
                    }
                }
                Err(e) => {
                    let mut guard = self.write_buf.lock().await;
                    let entry = guard.tables.entry(buf_key).or_default();
                    let newer_rows = std::mem::take(&mut entry.rows);
                    table_buf.rows.extend(newer_rows);
                    table_buf.approx_bytes = table_buf
                        .approx_bytes
                        .saturating_add(entry.approx_bytes);
                    table_buf.staged_renames.append(&mut entry.staged_renames);
                    for d in entry.staging_dirs.drain(..) {
                        if !table_buf.staging_dirs.contains(&d) {
                            table_buf.staging_dirs.push(d);
                        }
                    }
                    *entry = table_buf;
                    return Err(e);
                }
            }
        }
        let renames = std::mem::take(&mut table_buf.staged_renames);
        let stg_dirs = std::mem::take(&mut table_buf.staging_dirs);
        for (idx, (src_path, dst_path)) in renames.iter().enumerate() {
            if let Err(e) = self.rename_path(src_path, dst_path).await {
                let mut guard = self.write_buf.lock().await;
                let entry = guard.tables.entry(buf_key).or_default();
                if entry.target_dir.is_none() {
                    entry.target_dir = Some(target_dir);
                }
                if entry.target_schema.is_none() {
                    entry.target_schema = table_buf.target_schema;
                }
                let mut remaining = renames[idx..].to_vec();
                remaining.append(&mut entry.staged_renames);
                entry.staged_renames = remaining;
                for d in stg_dirs {
                    if !entry.staging_dirs.contains(&d) {
                        entry.staging_dirs.push(d);
                    }
                }
                return Err(e);
            }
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
            streaming_sink: false,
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

    #[derive(Default)]
    struct MockFaults {
        create_returns_200: bool,
        mkdirs_returns_false: bool,
        delete_returns_false: bool,
        liststatus_returns_500: bool,
    }

    struct MockHdfsCluster {
        datanode_base: String,
        dirs: BTreeSet<String>,
        files: BTreeMap<String, Vec<u8>>,
        faults: MockFaults,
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
        let Ok(hdfs_path) = normalize_hdfs_path(&path_rest) else {
            return (StatusCode::BAD_REQUEST, "invalid path").into_response();
        };
        let op = params.get("op").map(String::as_str).unwrap_or("");
        let mut g = st.lock().await;
        match op {
            "GETFILESTATUS" => {
                if hdfs_path == "/" || g.dirs.contains(&hdfs_path) {
                    (
                        StatusCode::OK,
                        r#"{"FileStatus":{"pathSuffix":"","type":"DIRECTORY","length":0}}"#,
                    )
                        .into_response()
                } else if let Some(data) = g.files.get(&hdfs_path) {
                    (
                        StatusCode::OK,
                        serde_json::json!({
                            "FileStatus": {
                                "pathSuffix": "",
                                "type": "FILE",
                                "length": data.len()
                            }
                        })
                        .to_string(),
                    )
                        .into_response()
                } else {
                    (
                        StatusCode::NOT_FOUND,
                        r#"{"RemoteException":{"exception":"FileNotFoundException","message":"not found"}}"#,
                    )
                        .into_response()
                }
            }
            "MKDIRS" => {
                if g.faults.mkdirs_returns_false {
                    return (StatusCode::OK, r#"{"boolean":false}"#).into_response();
                }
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
                if g.faults.delete_returns_false {
                    return (StatusCode::OK, r#"{"boolean":false}"#).into_response();
                }
                let prefix = format!("{}/", hdfs_path.trim_end_matches('/'));
                g.files
                    .retain(|k, _| k != &hdfs_path && !k.starts_with(&prefix));
                g.dirs
                    .retain(|d| d != &hdfs_path && !d.starts_with(&prefix));
                (StatusCode::OK, r#"{"boolean":true}"#).into_response()
            }
            "RENAME" => {
                let Some(dst_raw) = params.get("destination") else {
                    return (StatusCode::BAD_REQUEST, "missing destination").into_response();
                };
                let Ok(dst) = normalize_hdfs_path(dst_raw) else {
                    return (StatusCode::BAD_REQUEST, "invalid destination").into_response();
                };
                if let Some(bytes) = g.files.remove(&hdfs_path) {
                    g.files.insert(dst, bytes);
                    (StatusCode::OK, r#"{"boolean":true}"#).into_response()
                } else {
                    (StatusCode::OK, r#"{"boolean":false}"#).into_response()
                }
            }
            "LISTSTATUS" => {
                if g.faults.liststatus_returns_500 {
                    return (StatusCode::INTERNAL_SERVER_ERROR, "namenode error").into_response();
                }
                if hdfs_path != "/" && !g.dirs.contains(&hdfs_path) && !g.files.contains_key(&hdfs_path) {
                    return (
                        StatusCode::NOT_FOUND,
                        r#"{"RemoteException":{"exception":"FileNotFoundException","message":"not found"}}"#,
                    )
                        .into_response();
                }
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
            "CREATE" => {
                if g.faults.create_returns_200 {
                    return (StatusCode::OK, "").into_response();
                }
                let loc = format!("{}/dn{}", g.datanode_base, hdfs_path);
                let mut hdrs = HeaderMap::new();
                hdrs.insert(LOCATION, loc.parse().unwrap());
                (StatusCode::TEMPORARY_REDIRECT, hdrs, "").into_response()
            }
            "OPEN" => {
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
        let Ok(hdfs_path) = normalize_hdfs_path(&path_rest) else {
            return StatusCode::BAD_REQUEST;
        };
        let mut g = st.lock().await;
        // Record parent dirs so LISTSTATUS/GETFILESTATUS reflect stored files
        if let Some((parent, _)) = hdfs_path.rsplit_once('/') {
            let mut cur = String::new();
            for seg in parent.split('/').filter(|s| !s.is_empty()) {
                cur.push('/');
                cur.push_str(seg);
                g.dirs.insert(cur.clone());
            }
        }
        g.files.insert(hdfs_path, body.to_vec());
        StatusCode::CREATED
    }

    async fn datanode_get(
        State(st): State<Arc<Mutex<MockHdfsCluster>>>,
        AxumPath(path_rest): AxumPath<String>,
    ) -> Response {
        let Ok(hdfs_path) = normalize_hdfs_path(&path_rest) else {
            return StatusCode::BAD_REQUEST.into_response();
        };
        let g = st.lock().await;
        match g.files.get(&hdfs_path) {
            Some(bytes) => (StatusCode::OK, bytes.clone()).into_response(),
            None => StatusCode::NOT_FOUND.into_response(),
        }
    }

    async fn start_mock_cluster(
        initial_dirs: Vec<String>,
    ) -> (Arc<Mutex<MockHdfsCluster>>, u16) {
        let dn_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let dn_addr = dn_listener.local_addr().unwrap();
        let cluster = Arc::new(Mutex::new(MockHdfsCluster {
            datanode_base: format!("http://127.0.0.1:{}", dn_addr.port()),
            dirs: initial_dirs.into_iter().collect(),
            files: BTreeMap::new(),
            faults: MockFaults::default(),
        }));
        let dn_app = Router::new()
            .route("/dn/{*path}", put(datanode_put).get(datanode_get))
            .with_state(cluster.clone());
        tokio::spawn(async move {
            let _ = axum::serve(dn_listener, dn_app).await;
        });

        let nn_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let nn_addr = nn_listener.local_addr().unwrap();
        let nn_app = Router::new()
            .route("/webhdfs/v1/", any(active_nn_root_handler))
            .route("/webhdfs/v1/{*path}", any(active_nn_handler))
            .with_state(cluster.clone());
        tokio::spawn(async move {
            let _ = axum::serve(nn_listener, nn_app).await;
        });
        (cluster, nn_addr.port())
    }

    fn make_hdfs_ds(nn_port: u16, extra: BTreeMap<String, serde_json::Value>) -> DataSourceSpec {
        DataSourceSpec {
            id: 201,
            name: "hdfs_test".into(),
            engine_type: EngineType::Hdfs,
            host: format!("127.0.0.1:{}", nn_port),
            port: nn_port,
            http_port: None,
            username: "hive".into(),
            password: String::new(),
            database: "/user/hive/warehouse".into(),
            protocol: Some("http".into()),
            verify_ssl: false,
            extra_config: extra,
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
            faults: MockFaults::default(),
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

        // Empty `dwd.db` directory must have been recognized via GETFILESTATUS (HDFS-7)
        {
            let g = cluster.lock().await;
            assert!(
                g.files
                    .keys()
                    .any(|k| k.starts_with("/user/hive/warehouse/dwd.db/orders/dt=2026-12-07/")),
                "expected file under dwd.db, got {:?}",
                g.files.keys().collect::<Vec<_>>()
            );
        }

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

    #[tokio::test]
    async fn hdfs1_rejects_traversal_nul_and_base_path_escape() {
        assert!(normalize_hdfs_path("/a/../b").is_err());
        assert!(normalize_hdfs_path("/a/b\0c").is_err());
        assert!(join_hdfs_path("/warehouse", "../etc/passwd").is_err());
        assert!(join_hdfs_path("/warehouse", "ok/\0bad").is_err());

        let (_cluster, nn_port) = start_mock_cluster(vec!["/warehouse".into()]).await;
        let mut extra = BTreeMap::new();
        extra.insert("base_path".into(), serde_json::json!("/warehouse"));
        let conn = HdfsConnector::new(
            &make_hdfs_ds(nn_port, extra),
            &EffectiveAdvancedParams::default(),
        )
        .unwrap();

        // Leading `/` escaping base_path in namespace or resource.name must fail
        assert!(conn.resolve_namespace_dir("/etc").await.is_err());
        assert!(conn
            .resolve_table_dir(&ResourceId::new("default", "/etc/shadow"))
            .await
            .is_err());
        assert!(conn
            .resolve_table_dir(&ResourceId::new("default", "../other"))
            .await
            .is_err());
        // Prefix confusion (`/warehouse_evil` is NOT under `/warehouse`) must fail
        assert!(conn.resolve_namespace_dir("/warehouse_evil").await.is_err());
        // Valid absolute path inside base_path succeeds
        assert_eq!(
            conn.resolve_table_dir(&ResourceId::new("default", "/warehouse/tbl"))
                .await
                .unwrap(),
            "/warehouse/tbl"
        );

        // partition_path traversal or leading `/` must fail
        let mut bad_part = BTreeMap::new();
        bad_part.insert("base_path".into(), serde_json::json!("/warehouse"));
        bad_part.insert("partition_path".into(), serde_json::json!("../../escape"));
        let conn_bad = HdfsConnector::new(
            &make_hdfs_ds(nn_port, bad_part),
            &EffectiveAdvancedParams::default(),
        )
        .unwrap();
        assert!(conn_bad
            .resolve_write_target_dir_path(&ResourceId::new("default", "tbl"))
            .await
            .is_err());
    }

    #[tokio::test]
    async fn hdfs2_create_200_without_redirect_returns_err() {
        let (cluster, nn_port) = start_mock_cluster(vec!["/warehouse".into()]).await;
        cluster.lock().await.faults.create_returns_200 = true;

        let mut extra = BTreeMap::new();
        extra.insert("base_path".into(), serde_json::json!("/warehouse"));
        let conn = HdfsConnector::new(
            &make_hdfs_ds(nn_port, extra),
            &EffectiveAdvancedParams::default(),
        )
        .unwrap();

        let err = conn
            .write_file_bytes("/warehouse/part.csv", b"a,b\n1,2\n".to_vec())
            .await
            .unwrap_err();
        assert!(err.to_string().contains("without 3xx DataNode redirect"));
    }

    #[tokio::test]
    async fn hdfs3_and_hdfs4_multitable_buffer_isolation_and_unique_instance_nonce() {
        let (cluster, nn_port) = start_mock_cluster(vec!["/warehouse".into()]).await;

        let mut extra = BTreeMap::new();
        extra.insert("base_path".into(), serde_json::json!("/warehouse"));
        extra.insert("file_format".into(), serde_json::json!("jsonl"));
        extra.insert("max_file_size_mb".into(), serde_json::json!(1));
        extra.insert("staging_commit".into(), serde_json::json!(true));
        let ds = make_hdfs_ds(nn_port, extra);
        let conn1 = HdfsConnector::new(&ds, &EffectiveAdvancedParams::default()).unwrap();
        let conn2 = HdfsConnector::new(&ds, &EffectiveAdvancedParams::default()).unwrap();
        assert_ne!(conn1.instance_nonce, conn2.instance_nonce);

        let res_a = ResourceId::new("default", "table_a");
        let res_b = ResourceId::new("default", "table_b");
        conn1
            .write_batch(
                &res_a,
                &[(
                    DmlOp::Insert,
                    RowRecord {
                        columns: vec!["a_col".into()],
                        values: vec![CellValue::String("only_a".into())],
                    },
                )],
                WriteMode::Append,
                None,
                false,
            )
            .await
            .unwrap();
        conn1
            .write_batch(
                &res_b,
                &[(
                    DmlOp::Insert,
                    RowRecord {
                        columns: vec!["b_col".into()],
                        values: vec![CellValue::String("only_b".into())],
                    },
                )],
                WriteMode::Append,
                None,
                false,
            )
            .await
            .unwrap();

        // Finalize ONLY table_a; table_b must stay isolated in buffer and not mix into table_a
        conn1.finalize_target(&res_a, None).await.unwrap();
        {
            let g = cluster.lock().await;
            let a_files: Vec<_> = g
                .files
                .iter()
                .filter(|(k, _)| k.starts_with("/warehouse/table_a/"))
                .collect();
            let b_files: Vec<_> = g
                .files
                .iter()
                .filter(|(k, _)| k.starts_with("/warehouse/table_b/"))
                .collect();
            assert_eq!(a_files.len(), 1);
            assert!(a_files[0].0.contains(&conn1.instance_nonce));
            assert!(String::from_utf8_lossy(a_files[0].1).contains("only_a"));
            assert!(!String::from_utf8_lossy(a_files[0].1).contains("only_b"));
            assert!(b_files.is_empty());
        }

        // Now finalize table_b
        conn1.finalize_target(&res_b, None).await.unwrap();
        {
            let g = cluster.lock().await;
            let b_files: Vec<_> = g
                .files
                .iter()
                .filter(|(k, _)| k.starts_with("/warehouse/table_b/"))
                .collect();
            assert_eq!(b_files.len(), 1);
            assert!(String::from_utf8_lossy(b_files[0].1).contains("only_b"));
            assert!(!String::from_utf8_lossy(b_files[0].1).contains("only_a"));
        }
    }

    #[tokio::test]
    async fn hdfs5_prepare_target_truncates_only_partition_and_propagates_errors() {
        let (cluster, nn_port) = start_mock_cluster(vec![
            "/warehouse".into(),
            "/warehouse/orders".into(),
            "/warehouse/orders/dt=2026-12-06".into(),
            "/warehouse/orders/dt=2026-12-07".into(),
        ])
        .await;
        {
            let mut g = cluster.lock().await;
            g.files.insert(
                "/warehouse/orders/dt=2026-12-06/old.jsonl".into(),
                b"{\"id\":1}\n".to_vec(),
            );
            g.files.insert(
                "/warehouse/orders/dt=2026-12-07/curr.jsonl".into(),
                b"{\"id\":2}\n".to_vec(),
            );
        }

        let mut extra = BTreeMap::new();
        extra.insert("base_path".into(), serde_json::json!("/warehouse"));
        extra.insert("partition_path".into(), serde_json::json!("dt=2026-12-07"));
        let conn = HdfsConnector::new(
            &make_hdfs_ds(nn_port, extra),
            &EffectiveAdvancedParams::default(),
        )
        .unwrap();
        let res = ResourceId::new("default", "orders");
        conn.prepare_target(&res, true, None).await.unwrap();

        {
            let g = cluster.lock().await;
            assert!(
                g.files
                    .contains_key("/warehouse/orders/dt=2026-12-06/old.jsonl"),
                "historical partition must NOT be deleted"
            );
            assert!(
                !g.files
                    .contains_key("/warehouse/orders/dt=2026-12-07/curr.jsonl"),
                "target partition must be truncated"
            );
        }

        // non_conflict must propagate 500 error instead of treating it as empty
        let mut nc_extra = BTreeMap::new();
        nc_extra.insert("base_path".into(), serde_json::json!("/warehouse"));
        nc_extra.insert(
            "write_conflict_mode".into(),
            serde_json::json!("non_conflict"),
        );
        let nc_conn = HdfsConnector::new(
            &make_hdfs_ds(nn_port, nc_extra),
            &EffectiveAdvancedParams::default(),
        )
        .unwrap();
        cluster.lock().await.faults.liststatus_returns_500 = true;
        assert!(nc_conn.prepare_target(&res, false, None).await.is_err());
    }

    #[tokio::test]
    async fn hdfs6_enforces_streaming_size_cap_and_max_dirs_error() {
        let (cluster, nn_port) = start_mock_cluster(vec![
            "/warehouse".into(),
            "/warehouse/big".into(),
            "/warehouse/many".into(),
            "/warehouse/many/d1".into(),
            "/warehouse/many/d2".into(),
        ])
        .await;
        {
            let mut g = cluster.lock().await;
            g.files
                .insert("/warehouse/big/part.jsonl".into(), vec![b'x'; 2048]);
        }

        let mut extra = BTreeMap::new();
        extra.insert("base_path".into(), serde_json::json!("/warehouse"));
        extra.insert("file_format".into(), serde_json::json!("jsonl"));
        extra.insert("max_object_bytes".into(), serde_json::json!(256));
        let conn = HdfsConnector::new(
            &make_hdfs_ds(nn_port, extra),
            &EffectiveAdvancedParams::default(),
        )
        .unwrap();

        // Streaming read cap rejects oversized object
        let err = conn
            .read_file_bytes("/warehouse/big/part.jsonl", 256)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("max_object_bytes"));

        // introspect_schema respects cap
        assert!(conn
            .introspect_schema(&ResourceId::new("default", "big"))
            .await
            .is_err());

        // count_rows returns Ok(None) when total exceeds cap
        assert_eq!(
            conn.count_rows(&ResourceId::new("default", "big"), None)
                .await
                .unwrap(),
            None
        );

        // Directory traversal exceeding MAX_DIRS returns Err instead of truncating silently
        let dir_err = conn
            .collect_data_files_recursive_with_limit("/warehouse/many", 2)
            .await
            .unwrap_err();
        assert!(dir_err.to_string().contains("MAX_DIRS"));
    }

    #[tokio::test]
    async fn hdfs7_boolean_false_ipv6_relative_location_and_delegation_token() {
        let (cluster, nn_port) = start_mock_cluster(vec![
            "/warehouse".into(),
            "/warehouse/empty_hive.db".into(),
        ])
        .await;

        let mut extra = BTreeMap::new();
        extra.insert("base_path".into(), serde_json::json!("/warehouse"));
        extra.insert("delegation_token".into(), serde_json::json!("tok123"));
        let mut ds = make_hdfs_ds(nn_port, extra);
        ds.username = String::new();
        let conn = HdfsConnector::new(&ds, &EffectiveAdvancedParams::default()).unwrap();

        // Delegation token with empty username must omit `user.name=hdfs`
        let url = conn
            .build_webhdfs_url("http://127.0.0.1:9870", "/warehouse", "LISTSTATUS", &[])
            .unwrap();
        let query = url.query().unwrap_or("");
        assert!(query.contains("delegation=tok123"));
        assert!(!query.contains("user.name="));

        // Empty `.db` directory is recognized via GETFILESTATUS
        assert_eq!(
            conn.resolve_namespace_dir("empty_hive").await.unwrap(),
            "/warehouse/empty_hive.db"
        );

        // MKDIRS / DELETE returning {"boolean": false} must error
        cluster.lock().await.faults.mkdirs_returns_false = true;
        assert!(conn.mkdirs("/warehouse/faildir").await.is_err());
        cluster.lock().await.faults.mkdirs_returns_false = false;
        cluster.lock().await.faults.delete_returns_false = true;
        assert!(conn.delete_recursive("/warehouse/empty_hive.db").await.is_err());

        // IPv6 NameNode endpoint bracketing
        let mut ipv6_ds = make_hdfs_ds(9870, BTreeMap::new());
        ipv6_ds.host = "::1, [2001:db8::2]:9871, [2001:db8::3]".into();
        let eps = parse_namenode_endpoints(&ipv6_ds);
        assert_eq!(
            eps,
            vec![
                "http://[::1]:9870",
                "http://[2001:db8::2]:9871",
                "http://[2001:db8::3]:9870",
            ]
        );

        // Relative Location resolution & IPv6 datanode_host_override & invalid port error
        let mut ov_extra = BTreeMap::new();
        ov_extra.insert("datanode_host_override".into(), serde_json::json!("[::1]:9864"));
        let ov_conn = HdfsConnector::new(
            &make_hdfs_ds(nn_port, ov_extra),
            &EffectiveAdvancedParams::default(),
        )
        .unwrap();
        let rewritten = ov_conn
            .rewrite_datanode_location("/webhdfs/v1/data?op=OPEN", "http://nn1.local:9870")
            .unwrap();
        assert_eq!(rewritten, "http://[::1]:9864/webhdfs/v1/data?op=OPEN");

        let mut bad_ov = BTreeMap::new();
        bad_ov.insert(
            "datanode_host_override".into(),
            serde_json::json!("dn1.local:notaport"),
        );
        let bad_ov_conn = HdfsConnector::new(
            &make_hdfs_ds(nn_port, bad_ov),
            &EffectiveAdvancedParams::default(),
        )
        .unwrap();
        assert!(bad_ov_conn
            .rewrite_datanode_location("http://dn0:9864/webhdfs/v1/x", "http://nn1:9870")
            .is_err());
    }

    #[tokio::test]
    async fn hdfs_redirect_blocks_ssrf_downgrade_strips_cross_origin_bearer_and_redacts_query() {
        let mut extra = BTreeMap::new();
        extra.insert("base_path".into(), serde_json::json!("/warehouse"));
        extra.insert("bearer_token".into(), serde_json::json!("super-secret-bearer"));
        let conn = HdfsConnector::new(&make_hdfs_ds(9870, extra), &EffectiveAdvancedParams::default())
            .unwrap();

        // 1. Reject non-HTTP(S) schemes, HTTPS->HTTP downgrade, and link-local / cloud metadata targets
        for (loc, nn) in [
            ("file:///etc/passwd", "http://nn1:9870"),
            ("ftp://dn1:21/a", "http://nn1:9870"),
            ("http://dn1:9864/webhdfs/v1/a?op=OPEN", "https://nn1:9871"),
            ("http://169.254.169.254/latest/meta-data/", "http://nn1:9870"),
            ("http://100.100.100.200/latest/meta-data/", "http://nn1:9870"),
            ("http://[fe80::1]:9864/webhdfs/v1/a", "http://nn1:9870"),
            ("http://[::ffff:169.254.169.254]/latest", "http://nn1:9870"),
            ("http://metadata.google.internal/computeMetadata/v1/", "http://nn1:9870"),
        ] {
            let err = conn
                .rewrite_datanode_location(loc, nn)
                .expect_err(&format!("expected '{}' from '{}' to be rejected", loc, nn));
            assert!(
                err.to_string().contains("FATAL_POLICY_ERROR"),
                "expected FATAL_POLICY_ERROR for '{}', got: {}",
                loc,
                err
            );
        }

        // 2. Cross-origin DataNode redirect must strip Authorization: Bearer
        //    and DataNode connect errors must redact delegation=... query params.
        let seen_auth = Arc::new(tokio::sync::Mutex::new(Vec::<Option<String>>::new()));
        let seen_auth_dn = seen_auth.clone();
        let dn_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let dn_port = dn_listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            if let Ok((mut stream, _)) = dn_listener.accept().await {
                let mut buf = vec![0u8; 4096];
                let n = tokio::io::AsyncReadExt::read(&mut stream, &mut buf).await.unwrap_or(0);
                let req = String::from_utf8_lossy(&buf[..n]);
                let auth_hdr = req
                    .lines()
                    .find(|l| l.to_ascii_lowercase().starts_with("authorization:"))
                    .map(|s| s.to_string());
                seen_auth_dn.lock().await.push(auth_hdr);
                let _ = tokio::io::AsyncWriteExt::write_all(
                    &mut stream,
                    b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok",
                )
                .await;
            }
        });

        let nn_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let nn_port = nn_listener.local_addr().unwrap().port();
        // Also find an unused port for connect-error redaction test
        let closed_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let closed_port = closed_listener.local_addr().unwrap().port();
        drop(closed_listener);

        tokio::spawn(async move {
            for idx in 0..2 {
                if let Ok((mut stream, _)) = nn_listener.accept().await {
                    let mut buf = vec![0u8; 4096];
                    let _ = tokio::io::AsyncReadExt::read(&mut stream, &mut buf).await;
                    let target_port = if idx == 0 { dn_port } else { closed_port };
                    let resp = format!(
                        "HTTP/1.1 307 Temporary Redirect\r\nLocation: http://127.0.0.1:{}/webhdfs/v1/warehouse/f.csv?op=OPEN&delegation=VERY_SECRET_DELEGATION\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                        target_port
                    );
                    let _ = tokio::io::AsyncWriteExt::write_all(&mut stream, resp.as_bytes()).await;
                }
            }
        });

        let mut extra2 = BTreeMap::new();
        extra2.insert("base_path".into(), serde_json::json!("/warehouse"));
        extra2.insert("bearer_token".into(), serde_json::json!("super-secret-bearer"));
        let conn2 = HdfsConnector::new(
            &make_hdfs_ds(nn_port, extra2),
            &EffectiveAdvancedParams::default(),
        )
        .unwrap();

        let bytes = conn2.read_file_bytes("/warehouse/f.csv", 1024).await.unwrap();
        assert_eq!(bytes, b"ok");
        let auths = seen_auth.lock().await;
        assert_eq!(auths.len(), 1);
        assert!(
            auths[0].is_none(),
            "cross-origin DataNode redirect must NOT receive Authorization header, got {:?}",
            auths[0]
        );

        let err = conn2.read_file_bytes("/warehouse/f.csv", 1024).await.unwrap_err();
        let err_chain = format!("{:#}", err);
        assert!(
            !err_chain.contains("VERY_SECRET_DELEGATION"),
            "delegation token leaked in error chain: {}",
            err_chain
        );
    }

    #[test]
    fn hdfs_infer_schema_never_narrows_string_and_widens_mixed_types() {
        let res = ResourceId::new("dw", "events");
        let rows = vec![
            RowRecord {
                columns: vec!["code".into(), "opt_id".into(), "amt".into()],
                values: vec![
                    CellValue::String("ABC".into()),
                    CellValue::Null,
                    CellValue::Int(10),
                ],
            },
            RowRecord {
                columns: vec!["code".into(), "opt_id".into(), "amt".into()],
                values: vec![
                    CellValue::Int(123),
                    CellValue::Int(42),
                    CellValue::Float(10.5),
                ],
            },
        ];
        let schema = infer_schema_from_rows(&res, &rows);
        assert_eq!(schema.column("code").unwrap().data_type, "string");
        assert_eq!(schema.column("opt_id").unwrap().data_type, "bigint");
        assert_eq!(schema.column("amt").unwrap().data_type, "double");
    }

    #[tokio::test]
    async fn hdfs_streaming_sink_disabled_single_file_liststatus_and_retryable_finalize() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        assert!(
            !HdfsConnectorFactory.capabilities().streaming_sink,
            "HDFS buffers and stages files until finalize_target and must NOT advertise streaming_sink=true"
        );

        let rename_attempts = Arc::new(AtomicUsize::new(0));
        let rename_srv = rename_attempts.clone();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                let mut buf = vec![0u8; 8192];
                let n = sock.read(&mut buf).await.unwrap_or(0);
                if n == 0 {
                    continue;
                }
                let req = String::from_utf8_lossy(&buf[..n]);
                let first_line = req.lines().next().unwrap_or("");
                let (status, body) = if first_line.contains("op=LISTSTATUS")
                    && first_line.contains("/warehouse/single.csv")
                {
                    (
                        "200 OK",
                        r#"{"FileStatuses":{"FileStatus":[{"pathSuffix":"","type":"FILE","length":24}]}}"#,
                    )
                } else if first_line.contains("op=MKDIRS") {
                    ("200 OK", r#"{"boolean":true}"#)
                } else if first_line.contains("op=CREATE") && first_line.starts_with("PUT ") {
                    let resp = format!(
                        "HTTP/1.1 307 Temporary Redirect\r\nLocation: http://127.0.0.1:{}/dn_put\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                        port
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                    continue;
                } else if first_line.starts_with("PUT /dn_put") {
                    ("201 Created", "")
                } else if first_line.contains("op=RENAME") {
                    let attempt = rename_srv.fetch_add(1, Ordering::SeqCst);
                    if attempt == 0 {
                        ("500 Internal Server Error", r#"{"RemoteException":{"message":"transient"}}"#)
                    } else {
                        ("200 OK", r#"{"boolean":true}"#)
                    }
                } else if first_line.contains("op=DELETE") {
                    ("200 OK", r#"{"boolean":true}"#)
                } else {
                    ("404 Not Found", r#"{"RemoteException":{"message":"not found"}}"#)
                };
                let resp = format!(
                    "HTTP/1.1 {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    status,
                    body.len(),
                    body
                );
                let _ = sock.write_all(resp.as_bytes()).await;
            }
        });

        let mut extra = BTreeMap::new();
        extra.insert("base_path".into(), serde_json::json!("/warehouse"));
        extra.insert("file_format".into(), serde_json::json!("csv"));
        extra.insert("staging_commit".into(), serde_json::json!(true));
        let conn = HdfsConnector::new(
            &make_hdfs_ds(port, extra),
            &EffectiveAdvancedParams::default(),
        )
        .unwrap();

        let files = conn
            .collect_data_files_recursive("/warehouse/single.csv")
            .await
            .unwrap();
        assert_eq!(
            files,
            vec![("/warehouse/single.csv".to_string(), 24)],
            "WebHDFS single-file LISTSTATUS (empty pathSuffix) must be collected"
        );

        let res = ResourceId::new("dw", "orders");
        let events = vec![(
            DmlOp::Insert,
            RowRecord {
                columns: vec!["id".into()],
                values: vec![CellValue::Int(1)],
            },
        )];
        conn.write_batch(&res, &events, WriteMode::Append, None, false)
            .await
            .unwrap();
        assert!(
            conn.finalize_target(&res, None).await.is_err(),
            "first finalize_target must surface transient RENAME 500"
        );
        conn.finalize_target(&res, None).await.unwrap();
        assert_eq!(
            rename_attempts.load(Ordering::SeqCst),
            2,
            "retrying finalize_target must re-attempt preserved staged_renames"
        );
    }
}
