pub mod formats;
pub mod sigv4;

use crate::formats::{
    compress_bytes, decompress_bounded, encode_delimited_with_options, encode_jsonl_with_encoding,
    encode_parquet_with_schema_and_compression, estimate_row_record_bytes,
    introspect_parquet_schema, parse_delimited_headers_and_rows_with_options,
    parse_delimiter_escapes, parse_jsonl_with_encoding,
    parse_parquet, truncate_delimited_head_sample_with_delim, FileCompression, ObjectFileFormat,
    TextFormatOptions,
};
use crate::sigv4::{
    parse_list_objects_v2_xml, sha256_hex, sign_s3_request_with_extra_headers,
    sign_s3_request_with_token, uri_encode,
};
use anyhow::{anyhow, Context, Result};
use async_trait::async_trait;
use bytes::Bytes;
use chrono::Utc;
use reqwest::header::{HeaderValue, RANGE};
use reqwest::Client;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::net::Ipv6Addr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tracing::{debug, warn};
use rustcdc_connector_api::{
    BatchCallback, BatchSink, BatchSource, CatalogClient, ConnectorCapabilities, ConnectorFactory,
    SinkWriteOutcome, SplitPlan,
};
use rustcdc_protocol::{
    CellValue, DataSourceSpec, DmlOp, EffectiveAdvancedParams, EngineType, ResourceId, RowRecord,
    WriteMode,
};
use rustcdc_schema::{ColumnSchema, TableSchema};

static OBJ_PART_SEQ: AtomicU64 = AtomicU64::new(1);

const INTROSPECT_SAMPLE_BYTES: usize = 65_536;
const DEFAULT_S3_MAX_ATTEMPTS: u32 = 4;
const DEFAULT_S3_RETRY_BASE_MS: u64 = 200;

fn is_s3_retryable_status(status: u16) -> bool {
    matches!(status, 429 | 500 | 502 | 503 | 504)
}

fn format_s3_host(raw_host: &str) -> String {
    let h = raw_host.trim().to_ascii_lowercase();
    if h.parse::<Ipv6Addr>().is_ok() {
        format!("[{}]", h)
    } else {
        h
    }
}

fn validate_s3_bucket_and_path(bucket: &str, key_path: &str) -> Result<()> {
    if bucket.contains('/') || bucket.contains('\\') || bucket.split(['/', '\\']).any(|s| s == "..")
    {
        return Err(anyhow!(
            "invalid ObjectStore bucket name (path traversal or slash not allowed): {:?}",
            bucket
        ));
    }
    if key_path.split(['/', '\\']).any(|s| s == "..") {
        return Err(anyhow!(
            "invalid ObjectStore key/prefix (parent directory segment '..' not allowed): {:?}",
            key_path
        ));
    }
    Ok(())
}

fn is_objectstore_marker_key(key: &str) -> bool {
    if key.is_empty() || key.ends_with('/') {
        return true;
    }
    // Check EVERY path segment so staged temp prefixes (`_rcdc_tmp_<nonce>/part_0001.parquet`)
    // and hidden directories (`.spark-staging/...`) are always excluded from reads/introspection.
    for seg in key.split('/') {
        if seg.starts_with("_rcdc_tmp_") || seg.starts_with('.') {
            return true;
        }
    }
    let fname = key.rsplit('/').next().unwrap_or(key);
    fname.eq_ignore_ascii_case("_SUCCESS")
        || fname.ends_with(".crc")
        || fname.starts_with("_$")
}

fn is_ascii_compatible_encoding(encoding: &str) -> bool {
    let e = encoding.trim().to_ascii_lowercase();
    e.is_empty() || matches!(e.as_str(), "utf-8" | "utf8" | "ascii" | "us-ascii")
}

fn select_introspect_sample_object(objs: &[(String, u64)]) -> Option<(&str, u64)> {
    objs.iter()
        .find(|(k, size)| *size > 0 && !is_objectstore_marker_key(k))
        .map(|(k, size)| (k.as_str(), *size))
}

fn process_nonce() -> u32 {
    use std::collections::hash_map::RandomState;
    use std::hash::{BuildHasher, Hasher};
    static NONCE: std::sync::OnceLock<u32> = std::sync::OnceLock::new();
    *NONCE.get_or_init(|| {
        let mut h = RandomState::new().build_hasher();
        h.write_u32(std::process::id());
        h.write_i64(Utc::now().timestamp_nanos_opt().unwrap_or_default());
        (h.finish() & 0xffff_ffff) as u32
    })
}

fn build_part_filename(ts: &str, pid: u32, nonce: u32, seq: u64, ext: &str) -> String {
    format!("part_{}_p{}_{:08x}_{:06}.{}", ts, pid, nonce, seq, ext)
}

fn truncate_chars(s: &str, max_chars: usize) -> String {
    s.chars().take(max_chars).collect()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ObjectStoreSplitSpec {
    bucket: String,
    keys: Vec<String>,
}

#[derive(Debug, Default)]
struct ObjectWriteBuffer {
    rows: Vec<RowRecord>,
    approx_bytes: usize,
    target_schema: Option<TableSchema>,
    staged_moves: Vec<(String, String, String)>, // (bucket, src_staging_key, dst_final_key)
}

/// Pure-Rust Tencent Cloud COS / AWS S3 / MinIO connector supporting CSV, TSV, JSONL,
/// GZIP/ZSTD/Snappy, multi-charset encoding (UTF-8/GBK/GB18030), custom delimiters,
/// `null_format`, rolling `max_file_size_mb`, `non_conflict` guard, and staging-prefix commit.
#[derive(Clone)]
pub struct ObjectStoreConnector {
    http: Client,
    ds: DataSourceSpec,
    region: String,
    path_style: bool,
    configured_format: Option<String>,
    has_header: bool,
    compression: FileCompression,
    encoding: String,
    field_delimiter: Option<String>,
    line_delimiter: String,
    null_format: Option<String>,
    max_file_size_bytes: usize,
    write_conflict_mode: String,
    staging_commit: bool,
    write_bufs: Arc<tokio::sync::Mutex<HashMap<(String, String), ObjectWriteBuffer>>>,
}

impl ObjectStoreConnector {
    pub fn new(ds: &DataSourceSpec, adv: &EffectiveAdvancedParams) -> Result<Self> {
        let http = Client::builder()
            .connect_timeout(Duration::from_secs(15))
            .timeout(Duration::from_secs(adv.query_timeout_secs.max(60)))
            .redirect(reqwest::redirect::Policy::none())
            .danger_accept_invalid_certs(!ds.verify_ssl)
            .build()
            .context("failed to build COS/S3 HTTP client")?;
        let region = ds
            .extra_config
            .get("region")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("ap-shanghai")
            .to_string();
        let path_style = ds
            .extra_config
            .get("path_style")
            .and_then(|v| v.as_bool())
            .unwrap_or_else(|| {
                // Default to path-style for IP/localhost MinIO endpoints, virtual-host for COS/S3 domains
                let h = ds
                    .host
                    .trim()
                    .trim_start_matches('[')
                    .trim_end_matches(']');
                h == "localhost"
                    || h == "127.0.0.1"
                    || h == "::1"
                    || h.parse::<std::net::IpAddr>().is_ok()
            });
        let configured_format = ds
            .extra_config
            .get("file_format")
            .or_else(|| ds.extra_config.get("format"))
            .and_then(|v| v.as_str())
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        let has_header = ds
            .extra_config
            .get("csv_header")
            .and_then(|v| v.as_bool())
            .unwrap_or(true);
        let legacy_gzip = ds
            .extra_config
            .get("gzip")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        let compression = FileCompression::parse(
            ds.extra_config.get("compression").and_then(|v| v.as_str()),
            legacy_gzip,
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

        Ok(Self {
            http,
            ds: ds.clone(),
            region,
            path_style,
            configured_format,
            has_header,
            compression,
            encoding,
            field_delimiter,
            line_delimiter,
            null_format,
            max_file_size_bytes,
            write_conflict_mode,
            staging_commit,
            write_bufs: Arc::new(tokio::sync::Mutex::new(HashMap::new())),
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

    fn scheme(&self) -> &'static str {
        let host_bare = self
            .ds
            .host
            .trim()
            .trim_start_matches('[')
            .trim_end_matches(']');
        match self.ds.protocol.as_deref().map(str::trim) {
            Some(p) if p.eq_ignore_ascii_case("http") => "http",
            Some(p) if p.eq_ignore_ascii_case("https") => "https",
            _ if self.ds.port == 80
                || host_bare == "127.0.0.1"
                || host_bare == "::1"
                || host_bare.eq_ignore_ascii_case("localhost") =>
            {
                "http"
            }
            _ => "https",
        }
    }

    fn s3_max_attempts(&self) -> u32 {
        self.ds
            .extra_config
            .get("max_retries")
            .and_then(|v| v.as_u64())
            .map(|n| (n as u32).clamp(1, 8))
            .unwrap_or(DEFAULT_S3_MAX_ATTEMPTS)
    }

    fn s3_retry_base_ms(&self) -> u64 {
        self.ds
            .extra_config
            .get("retry_base_ms")
            .and_then(|v| v.as_u64())
            .map(|n| n.clamp(1, 5_000))
            .unwrap_or(DEFAULT_S3_RETRY_BASE_MS)
    }

    fn retry_backoff(&self, attempt: u32) -> Duration {
        let shift = attempt.saturating_sub(1).min(5);
        Duration::from_millis(self.s3_retry_base_ms().saturating_mul(1u64 << shift))
    }

    fn default_bucket(&self) -> String {
        self.ds
            .extra_config
            .get("bucket")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(String::from)
            .or_else(|| {
                let d = self.ds.database.trim();
                if d.is_empty() {
                    None
                } else {
                    Some(d.to_string())
                }
            })
            .unwrap_or_default()
    }

    fn resolve_bucket_and_prefix(&self, res: &ResourceId) -> Result<(String, String)> {
        let bucket = if !res.namespace.trim().is_empty() && res.namespace != "_default" {
            res.namespace.trim().to_string()
        } else {
            self.default_bucket()
        };
        let prefix = res.name.trim().trim_start_matches('/').to_string();
        validate_s3_bucket_and_path(&bucket, &prefix)?;
        Ok((bucket, prefix))
    }

    fn max_object_bytes(&self) -> usize {
        self.ds
            .extra_config
            .get("max_object_bytes")
            .and_then(|v| v.as_u64())
            .map(|n| n as usize)
            .unwrap_or(512 * 1024 * 1024)
    }

    fn build_endpoint(&self, bucket: &str, key_path: &str) -> Result<(String, String, String)> {
        validate_s3_bucket_and_path(bucket, key_path)?;
        let scheme = self.scheme();
        let port_suffix = if self.ds.port == 0
            || (scheme == "https" && self.ds.port == 443)
            || (scheme == "http" && self.ds.port == 80)
        {
            String::new()
        } else {
            format!(":{}", self.ds.port)
        };
        let clean_key = key_path.trim_start_matches('/');
        if self.path_style || bucket.is_empty() {
            let host_header = format!("{}{}", format_s3_host(&self.ds.host), port_suffix);
            let path = if bucket.is_empty() {
                format!("/{}", clean_key)
            } else if clean_key.is_empty() {
                format!("/{}", bucket)
            } else {
                format!("/{}/{}", bucket, clean_key)
            };
            let encoded_path = uri_encode(&path, false);
            let url = format!("{}://{}{}", scheme, host_header, encoded_path);
            Ok((url, host_header, path))
        } else {
            let base_host = format_s3_host(&self.ds.host);
            let bucket_lc = bucket.to_ascii_lowercase();
            let host_only = if base_host.starts_with('[') || base_host.starts_with(&format!("{}.", bucket_lc)) {
                base_host
            } else {
                format!("{}.{}", bucket_lc, base_host)
            };
            let host_header = format!("{}{}", host_only, port_suffix);
            let path = format!("/{}", clean_key);
            let encoded_path = uri_encode(&path, false);
            let url = format!("{}://{}{}", scheme, host_header, encoded_path);
            Ok((url, host_header, path))
        }
    }

    fn credentials(&self) -> (&str, &str, Option<&str>) {
        let ak = self
            .ds
            .extra_config
            .get("secret_id")
            .or_else(|| self.ds.extra_config.get("access_key"))
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
            .unwrap_or(&self.ds.username);
        let sk = self
            .ds
            .extra_config
            .get("secret_key")
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
            .unwrap_or(&self.ds.password);
        let token = self
            .ds
            .extra_config
            .get("session_token")
            .or_else(|| self.ds.extra_config.get("security_token"))
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty());
        (ak, sk, token)
    }

    async fn list_objects_page(
        &self,
        bucket: &str,
        prefix: &str,
        max_keys: Option<usize>,
        cont_token: Option<&str>,
    ) -> Result<(Vec<(String, u64)>, Option<String>)> {
        let (ak, sk, token) = self.credentials();
        let empty_hash = sha256_hex(b"");
        let max_attempts = self.s3_max_attempts();
        let (base_url, host_hdr, path) = self.build_endpoint(bucket, "")?;

        let mut query_vec: Vec<(&str, String)> = vec![("list-type", "2".to_string())];
        if !prefix.is_empty() {
            query_vec.push(("prefix", prefix.to_string()));
        }
        if let Some(mk) = max_keys.filter(|&n| n > 0 && n <= 1000) {
            query_vec.push(("max-keys", mk.to_string()));
        }
        if let Some(tok) = cont_token {
            query_vec.push(("continuation-token", tok.to_string()));
        }
        let query_refs: Vec<(&str, &str)> =
            query_vec.iter().map(|(k, v)| (*k, v.as_str())).collect();

        let mut attempt = 0u32;
        let xml = loop {
            attempt += 1;
            let (headers, canonical_query) = sign_s3_request_with_token(
                "GET",
                &host_hdr,
                &path,
                &query_refs,
                &empty_hash,
                ak,
                sk,
                token,
                &self.region,
                Utc::now(),
            );
            // Append the exact canonical_query signed in SigV4 (never via reqwest::query which encodes spaces as `+`)
            let full_url = if canonical_query.is_empty() {
                base_url.clone()
            } else {
                format!("{}?{}", base_url, canonical_query)
            };
            match self.http.get(&full_url).headers(headers).send().await {
                Ok(resp) => {
                    let st = resp.status();
                    if st.is_success() {
                        match resp.text().await {
                            Ok(txt) => break txt,
                            Err(e) if attempt < max_attempts => {
                                let delay = self.retry_backoff(attempt);
                                warn!(
                                    "COS/S3 ListObjectsV2 body read error on bucket '{}' (attempt {}/{}): {}; retrying in {}ms",
                                    bucket, attempt, max_attempts, e, delay.as_millis()
                                );
                                tokio::time::sleep(delay).await;
                                continue;
                            }
                            Err(e) => {
                                return Err(e).with_context(|| {
                                    format!(
                                        "COS/S3 ListObjectsV2 response body read failed on bucket '{}'",
                                        bucket
                                    )
                                });
                            }
                        }
                    }
                    let txt = resp.text().await.unwrap_or_default();
                    if is_s3_retryable_status(st.as_u16()) && attempt < max_attempts {
                        let delay = self.retry_backoff(attempt);
                        warn!(
                            "COS/S3 ListObjectsV2 HTTP {} on bucket '{}' (attempt {}/{}); retrying in {}ms",
                            st, bucket, attempt, max_attempts, delay.as_millis()
                        );
                        tokio::time::sleep(delay).await;
                        continue;
                    }
                    return Err(anyhow!(
                        "COS/S3 ListObjectsV2 failed (HTTP {}): {}",
                        st,
                        truncate_chars(&txt, 300)
                    ));
                }
                Err(e) if attempt < max_attempts => {
                    let delay = self.retry_backoff(attempt);
                    warn!(
                        "COS/S3 ListObjectsV2 transport error on bucket '{}' (attempt {}/{}): {}; retrying in {}ms",
                        bucket, attempt, max_attempts, e, delay.as_millis()
                    );
                    tokio::time::sleep(delay).await;
                }
                Err(e) => {
                    return Err(e).with_context(|| {
                        format!("COS/S3 ListObjectsV2 failed on bucket '{}'", bucket)
                    });
                }
            }
        };
        Ok(parse_list_objects_v2_xml(&xml))
    }

    async fn list_objects(&self, bucket: &str, prefix: &str, max_keys: usize) -> Result<Vec<(String, u64)>> {
        let mut all = Vec::new();
        let mut cont_token: Option<String> = None;
        let page_max = (max_keys > 0 && max_keys <= 1000).then_some(max_keys);

        loop {
            let (page, next_tok) = self
                .list_objects_page(bucket, prefix, page_max, cont_token.as_deref())
                .await?;
            all.extend(page);
            if max_keys > 0 && all.len() >= max_keys {
                all.truncate(max_keys);
                break;
            }
            let Some(next_tok) = next_tok else {
                break;
            };
            if cont_token.as_deref() == Some(next_tok.as_str()) {
                break;
            }
            cont_token = Some(next_tok);
        }
        Ok(all)
    }

    /// Paginates `ListObjectsV2` until locating the first non-empty, non-marker data object
    /// (so >50/100 stale `_rcdc_tmp_*` staging objects can never mask existing data or hide schema).
    async fn find_first_data_object(
        &self,
        bucket: &str,
        prefix: &str,
    ) -> Result<Option<(String, u64)>> {
        let mut cont_token: Option<String> = None;
        loop {
            let (page, next_tok) = self
                .list_objects_page(bucket, prefix, Some(1000), cont_token.as_deref())
                .await?;
            if let Some((k, sz)) = select_introspect_sample_object(&page) {
                return Ok(Some((k.to_string(), sz)));
            }
            let Some(next_tok) = next_tok else {
                return Ok(None);
            };
            if cont_token.as_deref() == Some(next_tok.as_str()) {
                return Ok(None);
            }
            cont_token = Some(next_tok);
        }
    }

    async fn get_object_bounded(
        &self,
        bucket: &str,
        key: &str,
        max_bytes: usize,
    ) -> Result<Vec<u8>> {
        let (url, host_hdr, path) = self.build_endpoint(bucket, key)?;
        let (ak, sk, token) = self.credentials();
        let empty_hash = sha256_hex(b"");
        let max_attempts = self.s3_max_attempts();
        let mut attempt = 0u32;

        loop {
            attempt += 1;
            let (headers, _) = sign_s3_request_with_token(
                "GET",
                &host_hdr,
                &path,
                &[],
                &empty_hash,
                ak,
                sk,
                token,
                &self.region,
                Utc::now(),
            );
            let mut resp = match self.http.get(&url).headers(headers).send().await {
                Ok(r) => r,
                Err(e) if attempt < max_attempts => {
                    let delay = self.retry_backoff(attempt);
                    warn!(
                        "COS/S3 GET '{}/{}' transport error (attempt {}/{}): {}; retrying in {}ms",
                        bucket, key, attempt, max_attempts, e, delay.as_millis()
                    );
                    tokio::time::sleep(delay).await;
                    continue;
                }
                Err(e) => {
                    return Err(e)
                        .with_context(|| format!("COS/S3 GET '{}/{}' failed", bucket, key));
                }
            };
            let st = resp.status();
            if !st.is_success() {
                let txt = resp.text().await.unwrap_or_default();
                if is_s3_retryable_status(st.as_u16()) && attempt < max_attempts {
                    let delay = self.retry_backoff(attempt);
                    warn!(
                        "COS/S3 GET '{}/{}' HTTP {} (attempt {}/{}); retrying in {}ms",
                        bucket, key, st, attempt, max_attempts, delay.as_millis()
                    );
                    tokio::time::sleep(delay).await;
                    continue;
                }
                return Err(anyhow!(
                    "COS/S3 GET '{}/{}' failed (HTTP {}): {}",
                    bucket,
                    key,
                    st,
                    truncate_chars(&txt, 300)
                ));
            }
            if let Some(cl) = resp.content_length() {
                if cl > max_bytes as u64 {
                    return Err(anyhow!(
                        "ObjectStore 对象 s3://{}/{} 大小 {} bytes 超出单对象内存上限 ({} bytes)，请拆分文件或调高 max_object_bytes",
                        bucket,
                        key,
                        cl,
                        max_bytes
                    ));
                }
            }
            let mut out = Vec::with_capacity(
                resp.content_length()
                    .map(|cl| (cl as usize).min(max_bytes).min(4 * 1024 * 1024))
                    .unwrap_or(0),
            );
            let mut chunk_err: Option<reqwest::Error> = None;
            loop {
                match resp.chunk().await {
                    Ok(Some(chunk)) => {
                        if out.len().saturating_add(chunk.len()) > max_bytes {
                            return Err(anyhow!(
                                "ObjectStore 对象 s3://{}/{} 流式读取超过单对象内存上限 ({} bytes)，已中断下载",
                                bucket,
                                key,
                                max_bytes
                            ));
                        }
                        out.extend_from_slice(&chunk);
                    }
                    Ok(None) => break,
                    Err(e) => {
                        chunk_err = Some(e);
                        break;
                    }
                }
            }
            if let Some(e) = chunk_err {
                if attempt < max_attempts {
                    let delay = self.retry_backoff(attempt);
                    warn!(
                        "COS/S3 GET '{}/{}' stream error (attempt {}/{}): {}; retrying in {}ms",
                        bucket, key, attempt, max_attempts, e, delay.as_millis()
                    );
                    tokio::time::sleep(delay).await;
                    continue;
                }
                return Err(e)
                    .with_context(|| format!("COS/S3 GET '{}/{}' body stream failed", bucket, key));
            }
            return Ok(out);
        }
    }

    /// Reads at most `sample_bytes` from the head of a CSV/TSV/JSONL object using `Range: bytes=0-{n-1}`
    /// (also safely capping streamed bytes if the server ignores Range and returns 200 OK).
    async fn get_object_head_sample(
        &self,
        bucket: &str,
        key: &str,
        sample_bytes: usize,
    ) -> Result<(Vec<u8>, bool)> {
        let (url, host_hdr, path) = self.build_endpoint(bucket, key)?;
        let (ak, sk, token) = self.credentials();
        let empty_hash = sha256_hex(b"");
        let max_attempts = self.s3_max_attempts();
        let mut attempt = 0u32;

        loop {
            attempt += 1;
            let (mut headers, _) = sign_s3_request_with_token(
                "GET",
                &host_hdr,
                &path,
                &[],
                &empty_hash,
                ak,
                sk,
                token,
                &self.region,
                Utc::now(),
            );
            if sample_bytes > 0 {
                let range_val = format!("bytes=0-{}", sample_bytes - 1);
                if let Ok(hv) = HeaderValue::from_str(&range_val) {
                    headers.insert(RANGE, hv);
                }
            }
            let mut resp = match self.http.get(&url).headers(headers).send().await {
                Ok(r) => r,
                Err(e) if attempt < max_attempts => {
                    let delay = self.retry_backoff(attempt);
                    warn!(
                        "COS/S3 Range GET '{}/{}' transport error (attempt {}/{}): {}; retrying in {}ms",
                        bucket, key, attempt, max_attempts, e, delay.as_millis()
                    );
                    tokio::time::sleep(delay).await;
                    continue;
                }
                Err(e) => {
                    return Err(e)
                        .with_context(|| format!("COS/S3 Range GET '{}/{}' failed", bucket, key));
                }
            };
            let st = resp.status();
            if st.as_u16() == 416 {
                // HTTP 416 Range Not Satisfiable occurs on 0-byte objects with Range: bytes=0-...
                return Ok((Vec::new(), false));
            }
            if !st.is_success() {
                let txt = resp.text().await.unwrap_or_default();
                if is_s3_retryable_status(st.as_u16()) && attempt < max_attempts {
                    let delay = self.retry_backoff(attempt);
                    warn!(
                        "COS/S3 Range GET '{}/{}' HTTP {} (attempt {}/{}); retrying in {}ms",
                        bucket, key, st, attempt, max_attempts, delay.as_millis()
                    );
                    tokio::time::sleep(delay).await;
                    continue;
                }
                return Err(anyhow!(
                    "COS/S3 Range GET '{}/{}' failed (HTTP {}): {}",
                    bucket,
                    key,
                    st,
                    truncate_chars(&txt, 300)
                ));
            }
            let mut truncated = st.as_u16() == 206;
            let mut out = Vec::with_capacity(sample_bytes.min(65_536));
            let mut chunk_err: Option<reqwest::Error> = None;
            loop {
                match resp.chunk().await {
                    Ok(Some(chunk)) => {
                        let remain = sample_bytes.saturating_sub(out.len());
                        if chunk.len() > remain {
                            out.extend_from_slice(&chunk[..remain]);
                            truncated = true;
                            break;
                        }
                        out.extend_from_slice(&chunk);
                        if out.len() >= sample_bytes {
                            truncated = true;
                            break;
                        }
                    }
                    Ok(None) => break,
                    Err(e) => {
                        chunk_err = Some(e);
                        break;
                    }
                }
            }
            if let Some(e) = chunk_err {
                if attempt < max_attempts {
                    let delay = self.retry_backoff(attempt);
                    warn!(
                        "COS/S3 Range GET '{}/{}' stream error (attempt {}/{}): {}; retrying in {}ms",
                        bucket, key, attempt, max_attempts, e, delay.as_millis()
                    );
                    tokio::time::sleep(delay).await;
                    continue;
                }
                return Err(e)
                    .with_context(|| format!("COS/S3 Range GET '{}/{}' stream failed", bucket, key));
            }
            return Ok((out, truncated));
        }
    }

    async fn put_object(&self, bucket: &str, key: &str, body: Vec<u8>) -> Result<()> {
        let (url, host_hdr, path) = self.build_endpoint(bucket, key)?;
        let (ak, sk, token) = self.credentials();
        let payload_hash = sha256_hex(&body);
        let shared_body = Bytes::from(body);
        let max_attempts = self.s3_max_attempts();
        let mut attempt = 0u32;

        loop {
            attempt += 1;
            let (headers, _) = sign_s3_request_with_token(
                "PUT",
                &host_hdr,
                &path,
                &[],
                &payload_hash,
                ak,
                sk,
                token,
                &self.region,
                Utc::now(),
            );
            match self
                .http
                .put(&url)
                .headers(headers)
                .body(shared_body.clone())
                .send()
                .await
            {
                Ok(resp) => {
                    let st = resp.status();
                    if st.is_success() {
                        return Ok(());
                    }
                    let txt = resp.text().await.unwrap_or_default();
                    if is_s3_retryable_status(st.as_u16()) && attempt < max_attempts {
                        let delay = self.retry_backoff(attempt);
                        warn!(
                            "COS/S3 PUT '{}/{}' HTTP {} (attempt {}/{}); retrying in {}ms",
                            bucket, key, st, attempt, max_attempts, delay.as_millis()
                        );
                        tokio::time::sleep(delay).await;
                        continue;
                    }
                    return Err(anyhow!(
                        "COS/S3 PUT '{}/{}' failed (HTTP {}): {}",
                        bucket,
                        key,
                        st,
                        truncate_chars(&txt, 300)
                    ));
                }
                Err(e) if attempt < max_attempts => {
                    let delay = self.retry_backoff(attempt);
                    warn!(
                        "COS/S3 PUT '{}/{}' transport error (attempt {}/{}): {}; retrying in {}ms",
                        bucket, key, attempt, max_attempts, e, delay.as_millis()
                    );
                    tokio::time::sleep(delay).await;
                }
                Err(e) => {
                    return Err(e)
                        .with_context(|| format!("COS/S3 PUT '{}/{}' failed", bucket, key));
                }
            }
        }
    }

    async fn delete_object(&self, bucket: &str, key: &str) -> Result<()> {
        let (url, host_hdr, path) = self.build_endpoint(bucket, key)?;
        let (ak, sk, token) = self.credentials();
        let empty_hash = sha256_hex(&[]);
        let max_attempts = self.s3_max_attempts();
        let mut attempt = 0u32;

        loop {
            attempt += 1;
            let (headers, _) = sign_s3_request_with_token(
                "DELETE",
                &host_hdr,
                &path,
                &[],
                &empty_hash,
                ak,
                sk,
                token,
                &self.region,
                Utc::now(),
            );
            match self.http.delete(&url).headers(headers).send().await {
                Ok(resp) => {
                    let st = resp.status();
                    if st.is_success() || st.as_u16() == 404 {
                        return Ok(());
                    }
                    let txt = resp.text().await.unwrap_or_default();
                    if is_s3_retryable_status(st.as_u16()) && attempt < max_attempts {
                        let delay = self.retry_backoff(attempt);
                        warn!(
                            "COS/S3 DELETE '{}/{}' HTTP {} (attempt {}/{}); retrying in {}ms",
                            bucket, key, st, attempt, max_attempts, delay.as_millis()
                        );
                        tokio::time::sleep(delay).await;
                        continue;
                    }
                    return Err(anyhow!(
                        "COS/S3 DELETE '{}/{}' failed (HTTP {}): {}",
                        bucket,
                        key,
                        st,
                        truncate_chars(&txt, 250)
                    ));
                }
                Err(e) if attempt < max_attempts => {
                    let delay = self.retry_backoff(attempt);
                    warn!(
                        "COS/S3 DELETE '{}/{}' transport error (attempt {}/{}): {}; retrying in {}ms",
                        bucket, key, attempt, max_attempts, e, delay.as_millis()
                    );
                    tokio::time::sleep(delay).await;
                }
                Err(e) => {
                    return Err(e)
                        .with_context(|| format!("COS/S3 DELETE '{}/{}' failed", bucket, key));
                }
            }
        }
    }

    async fn copy_object(&self, bucket: &str, src_key: &str, dst_key: &str) -> Result<()> {
        validate_s3_bucket_and_path(bucket, src_key)?;
        let (url, host_hdr, path) = self.build_endpoint(bucket, dst_key)?;
        let (ak, sk, token) = self.credentials();
        let empty_hash = sha256_hex(&[]);
        let copy_src = format!("/{}/{}", uri_encode(bucket, true), uri_encode(src_key, false));
        let max_attempts = self.s3_max_attempts();
        let mut attempt = 0u32;

        loop {
            attempt += 1;
            let (headers, _) = sign_s3_request_with_extra_headers(
                "PUT",
                &host_hdr,
                &path,
                &[],
                &empty_hash,
                ak,
                sk,
                token,
                &[("x-amz-copy-source", &copy_src)],
                &self.region,
                Utc::now(),
            );
            match self.http.put(&url).headers(headers).send().await {
                Ok(resp) => {
                    let st = resp.status();
                    if st.is_success() {
                        let txt = match resp.text().await {
                            Ok(t) => t,
                            Err(e) if attempt < max_attempts => {
                                let delay = self.retry_backoff(attempt);
                                warn!(
                                    "COS/S3 COPY '{}/{}' -> '{}/{}' body read error (attempt {}/{}): {}; retrying in {}ms",
                                    bucket, src_key, bucket, dst_key, attempt, max_attempts, e, delay.as_millis()
                                );
                                tokio::time::sleep(delay).await;
                                continue;
                            }
                            Err(e) => {
                                return Err(e).with_context(|| {
                                    format!(
                                        "COS/S3 COPY '{}/{}' -> '{}/{}' failed reading response body",
                                        bucket, src_key, bucket, dst_key
                                    )
                                });
                            }
                        };
                        if txt.contains("<CopyObjectResult")
                            && !txt.contains("<Error>")
                            && !txt.contains("<Error ")
                        {
                            return Ok(());
                        }
                        if attempt < max_attempts {
                            let delay = self.retry_backoff(attempt);
                            warn!(
                                "COS/S3 COPY '{}/{}' -> '{}/{}' returned 200 with error/invalid body (attempt {}/{}): {}; retrying in {}ms",
                                bucket,
                                src_key,
                                bucket,
                                dst_key,
                                attempt,
                                max_attempts,
                                truncate_chars(&txt, 250),
                                delay.as_millis()
                            );
                            tokio::time::sleep(delay).await;
                            continue;
                        }
                        return Err(anyhow!(
                            "COS/S3 COPY '{}/{}' -> '{}/{}' failed in 200 response body: {}",
                            bucket,
                            src_key,
                            bucket,
                            dst_key,
                            truncate_chars(&txt, 250)
                        ));
                    }
                    let txt = resp.text().await.unwrap_or_default();
                    if is_s3_retryable_status(st.as_u16()) && attempt < max_attempts {
                        let delay = self.retry_backoff(attempt);
                        warn!(
                            "COS/S3 COPY '{}/{}' -> '{}/{}' HTTP {} (attempt {}/{}); retrying in {}ms",
                            bucket, src_key, bucket, dst_key, st, attempt, max_attempts, delay.as_millis()
                        );
                        tokio::time::sleep(delay).await;
                        continue;
                    }
                    return Err(anyhow!(
                        "COS/S3 COPY '{}/{}' -> '{}/{}' failed (HTTP {}): {}",
                        bucket,
                        src_key,
                        bucket,
                        dst_key,
                        st,
                        truncate_chars(&txt, 250)
                    ));
                }
                Err(e) if attempt < max_attempts => {
                    let delay = self.retry_backoff(attempt);
                    warn!(
                        "COS/S3 COPY '{}/{}' -> '{}/{}' transport error (attempt {}/{}): {}; retrying in {}ms",
                        bucket, src_key, bucket, dst_key, attempt, max_attempts, e, delay.as_millis()
                    );
                    tokio::time::sleep(delay).await;
                }
                Err(e) => {
                    return Err(e).with_context(|| {
                        format!(
                            "COS/S3 COPY '{}/{}' -> '{}/{}' failed",
                            bucket, src_key, bucket, dst_key
                        )
                    });
                }
            }
        }
    }

    fn parse_object_bytes(&self, key: &str, raw: Vec<u8>) -> Result<Vec<RowRecord>> {
        self.parse_object_bytes_with_headers(key, raw)
            .map(|(_, rows)| rows)
    }

    fn parse_object_bytes_with_headers(
        &self,
        key: &str,
        raw: Vec<u8>,
    ) -> Result<(Vec<String>, Vec<RowRecord>)> {
        if raw.is_empty() {
            return Ok((Vec::new(), Vec::new()));
        }
        let fmt = ObjectFileFormat::detect(self.configured_format.as_deref(), key);
        let max_uncompressed = self.max_object_bytes() as u64;
        match fmt {
            ObjectFileFormat::Parquet => Ok((Vec::new(), parse_parquet(raw)?)),
            ObjectFileFormat::Jsonl => {
                let bytes = decompress_bounded(key, raw, max_uncompressed)?;
                Ok((Vec::new(), parse_jsonl_with_encoding(&bytes, &self.encoding)?))
            }
            ObjectFileFormat::Csv => {
                let bytes = decompress_bounded(key, raw, max_uncompressed)?;
                let opts = self.text_format_options(",");
                parse_delimited_headers_and_rows_with_options(&bytes, &opts)
            }
            ObjectFileFormat::Tsv => {
                let bytes = decompress_bounded(key, raw, max_uncompressed)?;
                let opts = self.text_format_options("\t");
                parse_delimited_headers_and_rows_with_options(&bytes, &opts)
            }
        }
    }

    fn encode_rows_to_object(
        &self,
        prefix: &str,
        rows: &[RowRecord],
        target_schema: Option<&TableSchema>,
    ) -> Result<(Vec<u8>, String)> {
        let fmt = ObjectFileFormat::detect(self.configured_format.as_deref(), prefix);
        let comp_suf = self.compression.ext_suffix();
        match fmt {
            ObjectFileFormat::Parquet => Ok((
                encode_parquet_with_schema_and_compression(rows, target_schema, self.compression)?,
                "parquet".to_string(),
            )),
            ObjectFileFormat::Csv => {
                let opts = self.text_format_options(",");
                let raw = encode_delimited_with_options(rows, &opts)?;
                Ok((
                    compress_bytes(self.compression, raw)?,
                    format!("csv{}", comp_suf),
                ))
            }
            ObjectFileFormat::Tsv => {
                let opts = self.text_format_options("\t");
                let raw = encode_delimited_with_options(rows, &opts)?;
                Ok((
                    compress_bytes(self.compression, raw)?,
                    format!("tsv{}", comp_suf),
                ))
            }
            ObjectFileFormat::Jsonl => {
                let raw = encode_jsonl_with_encoding(rows, &self.encoding)?;
                Ok((
                    compress_bytes(self.compression, raw)?,
                    format!("jsonl{}", comp_suf),
                ))
            }
        }
    }

    async fn flush_rows_as_object(
        &self,
        bucket: &str,
        prefix: &str,
        rows: &[RowRecord],
        target_schema: Option<&TableSchema>,
    ) -> Result<(u64, Option<(String, String, String)>)> {
        if rows.is_empty() {
            return Ok((0, None));
        }
        let seq = OBJ_PART_SEQ.fetch_add(1, Ordering::Relaxed);
        let ts = Utc::now().format("%Y%m%d_%H%M%S_%3f").to_string();
        let pid = std::process::id();
        let nonce = process_nonce();
        let (raw_bytes, ext) = self.encode_rows_to_object(prefix, rows, target_schema)?;
        let bytes_written = raw_bytes.len() as u64;
        let file_name = build_part_filename(&ts, pid, nonce, seq, &ext);
        let final_key = if prefix.is_empty() {
            file_name.clone()
        } else if prefix.ends_with('/') {
            format!("{}{}", prefix, file_name)
        } else {
            format!("{}/{}", prefix, file_name)
        };
        if self.staging_commit {
            let staging_key = if prefix.is_empty() {
                format!("_rcdc_tmp_{:08x}/{}", nonce, file_name)
            } else {
                format!(
                    "{}/_rcdc_tmp_{:08x}/{}",
                    prefix.trim_end_matches('/'),
                    nonce,
                    file_name
                )
            };
            self.put_object(bucket, &staging_key, raw_bytes).await?;
            Ok((
                bytes_written,
                Some((bucket.to_string(), staging_key, final_key)),
            ))
        } else {
            self.put_object(bucket, &final_key, raw_bytes).await?;
            Ok((bytes_written, None))
        }
    }
}

fn infer_cell_sql_type(v: &CellValue) -> &'static str {
    match v {
        CellValue::Bool(_) => "boolean",
        CellValue::Int(_) | CellValue::UInt(_) => "bigint",
        CellValue::Float(_) => "double",
        CellValue::Decimal(_) => "decimal",
        CellValue::Bytes(_) => "binary",
        CellValue::Json(_) | CellValue::Map(_) => "json",
        CellValue::Array(_) => "array",
        _ => "string",
    }
}

#[async_trait]
impl CatalogClient for ObjectStoreConnector {
    async fn ping(&self) -> Result<()> {
        let bucket = self.default_bucket();
        let _ = self.list_objects_page(&bucket, "", Some(1), None).await?;
        debug!("COS/S3 ping ok on bucket '{}'", bucket);
        Ok(())
    }

    async fn list_namespaces(&self) -> Result<Vec<String>> {
        let b = self.default_bucket();
        if b.is_empty() {
            Ok(vec!["_default".to_string()])
        } else {
            Ok(vec![b])
        }
    }

    async fn list_resources(&self, namespace: &str) -> Result<Vec<String>> {
        let bucket = if namespace.is_empty() || namespace == "_default" {
            self.default_bucket()
        } else {
            namespace.to_string()
        };
        let objs = self.list_objects(&bucket, "", 500).await?;
        let mut keys: Vec<String> = objs.into_iter().map(|(k, _)| k).collect();
        keys.sort();
        Ok(keys)
    }

    async fn introspect_schema(&self, resource: &ResourceId) -> Result<TableSchema> {
        let (bucket, prefix) = self.resolve_bucket_and_prefix(resource)?;
        let Some((first_key, _first_size)) = self.find_first_data_object(&bucket, &prefix).await?
        else {
            return Ok(TableSchema {
                database: bucket,
                table: prefix,
                columns: Vec::new(),
                primary_keys: Vec::new(),
                unique_keys: Vec::new(),
                comment: None,
                table_model: Some("COS".to_string()),
            });
        };
        let first_key = first_key.as_str();
        let fmt = ObjectFileFormat::detect(self.configured_format.as_deref(), first_key);
        let is_compressed =
            FileCompression::detect_from_key_and_magic(first_key, &[]) != FileCompression::None;
        let utf8_safe = is_ascii_compatible_encoding(&self.encoding);
        let can_head_sample = match fmt {
            ObjectFileFormat::Csv | ObjectFileFormat::Tsv => {
                let default_delim = if fmt == ObjectFileFormat::Tsv { "\t" } else { "," };
                let opts = self.text_format_options(default_delim);
                !is_compressed
                    && utf8_safe
                    && opts.field_delimiter.len() == 1
                    && (opts.line_delimiter == "\n" || opts.line_delimiter == "\r\n")
            }
            ObjectFileFormat::Jsonl => !is_compressed && utf8_safe,
            ObjectFileFormat::Parquet => false,
        };
        let (raw, was_truncated) = if can_head_sample {
            let (mut sample, truncated) = self
                .get_object_head_sample(&bucket, first_key, INTROSPECT_SAMPLE_BYTES)
                .await?;
            if truncated {
                if FileCompression::detect_from_key_and_magic(first_key, &sample)
                    != FileCompression::None
                {
                    (
                        self.get_object_bounded(&bucket, first_key, self.max_object_bytes())
                            .await?,
                        false,
                    )
                } else {
                    match fmt {
                        ObjectFileFormat::Csv | ObjectFileFormat::Tsv => {
                            let default_delim = if fmt == ObjectFileFormat::Tsv {
                                "\t"
                            } else {
                                ","
                            };
                            let delim_byte = self
                                .text_format_options(default_delim)
                                .field_delimiter
                                .as_bytes()[0];
                            if let Some(cut) =
                                truncate_delimited_head_sample_with_delim(&sample, delim_byte)
                            {
                                sample.truncate(cut);
                                (sample, true)
                            } else {
                                // Single record exceeded 64 KiB head sample; fall back to bounded full download
                                (
                                    self.get_object_bounded(
                                        &bucket,
                                        first_key,
                                        self.max_object_bytes(),
                                    )
                                    .await?,
                                    false,
                                )
                            }
                        }
                        _ => {
                            if let Some(last_nl) = sample.iter().rposition(|&b| b == b'\n') {
                                sample.truncate(last_nl + 1);
                                (sample, true)
                            } else {
                                // Single JSONL record exceeded 64 KiB head sample; fall back to bounded full download
                                (
                                    self.get_object_bounded(
                                        &bucket,
                                        first_key,
                                        self.max_object_bytes(),
                                    )
                                    .await?,
                                    false,
                                )
                            }
                        }
                    }
                }
            } else {
                (sample, false)
            }
        } else {
            (
                self.get_object_bounded(&bucket, first_key, self.max_object_bytes())
                    .await?,
                false,
            )
        };
        let cols = if fmt == ObjectFileFormat::Parquet {
            introspect_parquet_schema(raw)?
        } else {
            let (mut headers, mut rows) = self.parse_object_bytes_with_headers(first_key, raw)?;
            if rows.is_empty() && was_truncated {
                let full_raw = self
                    .get_object_bounded(&bucket, first_key, self.max_object_bytes())
                    .await?;
                let (full_headers, full_rows) =
                    self.parse_object_bytes_with_headers(first_key, full_raw)?;
                headers = full_headers;
                rows = full_rows;
            }
            if !rows.is_empty() {
                let mut col_names: Vec<String> = Vec::new();
                for r in &rows {
                    for cname in &r.columns {
                        if !col_names.iter().any(|existing| existing == cname) {
                            col_names.push(cname.clone());
                        }
                    }
                }
                let mut cols = Vec::with_capacity(col_names.len());
                for cname in &col_names {
                    let sample = rows
                        .iter()
                        .filter_map(|r| r.get(cname))
                        .find(|v| !v.is_null());
                    let dt = sample.map(infer_cell_sql_type).unwrap_or("string");
                    cols.push(ColumnSchema::from_raw_type(cname.clone(), dt));
                }
                cols
            } else if !headers.is_empty() {
                // Preserve CSV/TSV column headers even for header-only (0-row) files
                headers
                    .into_iter()
                    .map(|h| ColumnSchema::from_raw_type(h, "string"))
                    .collect()
            } else {
                Vec::new()
            }
        };
        Ok(TableSchema {
            database: bucket,
            table: prefix,
            columns: cols,
            primary_keys: Vec::new(),
            unique_keys: Vec::new(),
            comment: None,
            table_model: Some("COS".to_string()),
        })
    }
}

#[async_trait]
impl BatchSource for ObjectStoreConnector {
    async fn plan_splits(
        &self,
        resource: &ResourceId,
        _split_key: Option<&str>,
        filter: Option<&str>,
        concurrency: u32,
    ) -> Result<Vec<SplitPlan>> {
        let (bucket, prefix) = self.resolve_bucket_and_prefix(resource)?;
        let mut objs = self.list_objects(&bucket, &prefix, 0).await?;
        objs.retain(|(k, sz)| *sz > 0 && !is_objectstore_marker_key(k));
        if let Some(suffix) = filter.map(str::trim).filter(|s| !s.is_empty()) {
            objs.retain(|(k, _)| k.contains(suffix));
        }
        if objs.is_empty() {
            return Ok(Vec::new());
        }
        let max_obj_bytes = self.max_object_bytes() as u64;
        for (k, size) in &objs {
            if *size > max_obj_bytes {
                return Err(anyhow!(
                    "ObjectStore 对象 s3://{}/{} 大小 {} bytes 超出单对象内存上限 ({} bytes)，请拆分文件或调高 max_object_bytes",
                    bucket,
                    k,
                    size,
                    max_obj_bytes
                ));
            }
        }
        let buckets = (concurrency.clamp(1, 32) as usize).min(objs.len());
        let mut grouped: Vec<Vec<String>> = vec![Vec::new(); buckets];
        for (idx, (k, _)) in objs.into_iter().enumerate() {
            grouped[idx % buckets].push(k);
        }
        let mut splits = Vec::with_capacity(buckets);
        for (sid, keys) in grouped.into_iter().enumerate() {
            if keys.is_empty() {
                continue;
            }
            let spec = ObjectStoreSplitSpec {
                bucket: bucket.clone(),
                keys: keys.clone(),
            };
            splits.push(SplitPlan {
                split_id: sid as u64,
                description: format!("cos {}/{} ({} files)", bucket, prefix, keys.len()),
                spec: serde_json::to_value(spec)?,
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
        let spec: ObjectStoreSplitSpec = serde_json::from_value(split.spec.clone())
            .context("invalid ObjectStore split spec")?;
        let mut total = 0u64;
        let mut buf: Vec<RowRecord> = Vec::with_capacity(batch_size.clamp(1, 10_000));

        let max_obj_bytes = self.max_object_bytes();
        let eff_batch_size = batch_size.max(1);

        for key in &spec.keys {
            let raw = self
                .get_object_bounded(&spec.bucket, key, max_obj_bytes)
                .await?;
            if raw.is_empty() {
                continue;
            }
            // Offload CPU/decompression/parsing onto the blocking pool so large objects never stall Tokio workers.
            let this = self.clone();
            let key_owned = key.clone();
            let rows = tokio::task::spawn_blocking(move || this.parse_object_bytes(&key_owned, raw))
                .await
                .map_err(|je| anyhow!("ObjectStore decoder task panicked: {}", je))??;
            for row in rows {
                let projected = if columns.is_empty() {
                    row
                } else {
                    let vals = columns
                        .iter()
                        .map(|c| row.get(c).cloned().unwrap_or(CellValue::Null))
                        .collect();
                    RowRecord {
                        columns: columns.to_vec(),
                        values: vals,
                    }
                };
                buf.push(projected);
                total += 1;
                if buf.len() >= eff_batch_size {
                    let b = std::mem::take(&mut buf);
                    on_batch(b).await?;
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
impl BatchSink for ObjectStoreConnector {
    async fn prepare_target(
        &self,
        resource: &ResourceId,
        truncate_before_write: bool,
        pre_sql: Option<&str>,
    ) -> Result<()> {
        if pre_sql.map(str::trim).is_some_and(|s| !s.is_empty()) {
            return Err(anyhow!(
                "FATAL_POLICY_ERROR: 对象存储连接器不支持前置 SQL (pre_sql)"
            ));
        }
        let (bucket, prefix) = self.resolve_bucket_and_prefix(resource)?;
        let list_prefix = if prefix.is_empty() || prefix.ends_with('/') {
            prefix.clone()
        } else {
            format!("{}/", prefix)
        };
        if self.write_conflict_mode == "non_conflict" || self.write_conflict_mode == "nonconflict" {
            let has_data = self
                .find_first_data_object(&bucket, &list_prefix)
                .await?
                .is_some();
            if has_data {
                return Err(anyhow!(
                    "FATAL_POLICY_ERROR: 对象存储目标路径 '{}/{}' 已存在数据文件，write_conflict_mode=non_conflict 拒绝覆盖写入",
                    bucket,
                    list_prefix
                ));
            }
        } else if truncate_before_write || self.write_conflict_mode == "truncate" {
            if list_prefix.is_empty() {
                return Err(anyhow!(
                    "FATAL_POLICY_ERROR: 禁止清空整个对象存储 Bucket '{}' 根目录（prefix 为空）",
                    bucket
                ));
            }
            let existing = self.list_objects(&bucket, &list_prefix, 0).await?;
            for (k, _) in existing {
                if !k.ends_with('/') {
                    self.delete_object(&bucket, &k).await?;
                }
            }
        }
        Ok(())
    }

    async fn write_batch(
        &self,
        resource: &ResourceId,
        events: &[(DmlOp, RowRecord)],
        _mode: WriteMode,
        target_schema: Option<&TableSchema>,
        _isolate_dirty: bool,
    ) -> Result<SinkWriteOutcome> {
        if events.is_empty() {
            return Ok(SinkWriteOutcome::default());
        }
        let (bucket, prefix) = self.resolve_bucket_and_prefix(resource)?;
        let buf_key = (bucket.clone(), prefix.clone());
        let rows: Vec<RowRecord> = events
            .iter()
            .filter(|(op, _)| *op != DmlOp::Delete)
            .map(|(_, r)| r.clone())
            .collect();
        if rows.is_empty() {
            return Ok(SinkWriteOutcome::default());
        }
        let row_count = rows.len() as u64;

        // When `max_file_size_mb > 0`, accumulate rows into per-(bucket, prefix) rolling buffer.
        if self.max_file_size_bytes > 0 {
            let mut flush_rows: Option<(Vec<RowRecord>, Option<TableSchema>)> = None;
            {
                let mut map = self.write_bufs.lock().await;
                let entry = map.entry(buf_key.clone()).or_default();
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
                    .flush_rows_as_object(&bucket, &prefix, &to_flush, schema_opt.as_ref())
                    .await?;
                bytes_written = b;
                if let Some(mv) = staged {
                    self.write_bufs
                        .lock()
                        .await
                        .entry(buf_key)
                        .or_default()
                        .staged_moves
                        .push(mv);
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
            .flush_rows_as_object(&bucket, &prefix, &rows, target_schema)
            .await?;
        if let Some(mv) = staged {
            self.write_bufs
                .lock()
                .await
                .entry(buf_key)
                .or_default()
                .staged_moves
                .push(mv);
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
                "FATAL_POLICY_ERROR: 对象存储连接器不支持后置 SQL (post_sql)"
            ));
        }
        let (bucket, prefix) = self.resolve_bucket_and_prefix(resource)?;
        let buf_key = (bucket.clone(), prefix.clone());
        let (rem_rows, rem_approx, schema_opt) = {
            let mut map = self.write_bufs.lock().await;
            if let Some(entry) = map.get_mut(&buf_key) {
                let approx = std::mem::take(&mut entry.approx_bytes);
                (
                    std::mem::take(&mut entry.rows),
                    approx,
                    entry.target_schema.clone(),
                )
            } else {
                (Vec::new(), 0, None)
            }
        };
        if !rem_rows.is_empty() {
            match self
                .flush_rows_as_object(&bucket, &prefix, &rem_rows, schema_opt.as_ref())
                .await
            {
                Ok((_, staged)) => {
                    if let Some(mv) = staged {
                        self.write_bufs
                            .lock()
                            .await
                            .entry(buf_key.clone())
                            .or_default()
                            .staged_moves
                            .push(mv);
                    }
                }
                Err(e) => {
                    let mut map = self.write_bufs.lock().await;
                    let entry = map.entry(buf_key).or_default();
                    let mut restored = rem_rows;
                    restored.append(&mut entry.rows);
                    entry.rows = restored;
                    entry.approx_bytes = entry.approx_bytes.saturating_add(rem_approx);
                    if entry.target_schema.is_none() {
                        entry.target_schema = schema_opt;
                    }
                    return Err(e);
                }
            }
        }
        let moves = {
            let mut map = self.write_bufs.lock().await;
            map.remove(&buf_key)
                .map(|entry| entry.staged_moves)
                .unwrap_or_default()
        };
        for (idx, (bkt, src_key, dst_key)) in moves.iter().enumerate() {
            if let Err(e) = self.copy_object(bkt, src_key, dst_key).await {
                let mut map = self.write_bufs.lock().await;
                let entry = map.entry(buf_key).or_default();
                let mut remaining = moves[idx..].to_vec();
                remaining.append(&mut entry.staged_moves);
                entry.staged_moves = remaining;
                if entry.target_schema.is_none() {
                    entry.target_schema = schema_opt;
                }
                return Err(e);
            }
            let _ = self.delete_object(bkt, src_key).await;
        }
        Ok(())
    }
}

pub struct ObjectStoreConnectorFactory;

impl ConnectorFactory for ObjectStoreConnectorFactory {
    fn engine_type(&self) -> EngineType {
        EngineType::Cos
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
        Ok(Arc::new(ObjectStoreConnector::new(ds, adv)?))
    }

    fn create_batch_source(
        &self,
        ds: &DataSourceSpec,
        adv: &EffectiveAdvancedParams,
    ) -> Result<Arc<dyn BatchSource>> {
        Ok(Arc::new(ObjectStoreConnector::new(ds, adv)?))
    }

    fn create_batch_sink(
        &self,
        ds: &DataSourceSpec,
        adv: &EffectiveAdvancedParams,
    ) -> Result<Arc<dyn BatchSink>> {
        Ok(Arc::new(ObjectStoreConnector::new(ds, adv)?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::formats::{
        encode_delimited, encode_jsonl, encode_parquet, maybe_gunzip, maybe_gzip, parse_delimited,
        parse_delimited_with_options, parse_jsonl,
    };
    use crate::sigv4::{sign_s3_request, unescape_xml};
    use std::collections::BTreeMap;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    #[test]
    fn csv_jsonl_parquet_and_sigv4_roundtrip() {
        let rows = vec![
            RowRecord {
                columns: vec!["id".into(), "name".into(), "score".into(), "active".into()],
                values: vec![
                    CellValue::Int(1),
                    CellValue::String("Alice, \"A\"".into()),
                    CellValue::Float(98.5),
                    CellValue::Bool(true),
                ],
            },
            RowRecord {
                columns: vec!["id".into(), "name".into(), "score".into(), "active".into()],
                values: vec![
                    CellValue::Int(2),
                    CellValue::String("Bob".into()),
                    CellValue::Null,
                    CellValue::Bool(false),
                ],
            },
        ];

        // CSV roundtrip including quoted comma and escaped quote
        let csv_bytes = encode_delimited(&rows, ',', true);
        let csv_back = parse_delimited(&csv_bytes, b',', true).unwrap();
        assert_eq!(csv_back.len(), 2);
        assert_eq!(
            csv_back[0].get("name"),
            Some(&CellValue::String("Alice, \"A\"".into()))
        );
        assert_eq!(csv_back[1].get("score"), Some(&CellValue::Null));

        // JSONL + GZIP roundtrip
        let gz = maybe_gzip(true, encode_jsonl(&rows).unwrap()).unwrap();
        let unzipped = maybe_gunzip("data.jsonl.gz", gz).unwrap();
        let jsonl_back = parse_jsonl(&unzipped).unwrap();
        assert_eq!(jsonl_back.len(), 2);
        assert_eq!(jsonl_back[0].get("id"), Some(&CellValue::Int(1)));

        // Real Parquet (Snappy) roundtrip!
        let pq_bytes = encode_parquet(&rows).unwrap();
        assert_eq!(&pq_bytes[0..4], b"PAR1");
        let pq_back = parse_parquet(pq_bytes).unwrap();
        assert_eq!(pq_back.len(), 2);
        assert_eq!(pq_back[0].get("id"), Some(&CellValue::Int(1)));
        assert_eq!(
            pq_back[0].get("name"),
            Some(&CellValue::String("Alice, \"A\"".into()))
        );
        assert_eq!(pq_back[1].get("active"), Some(&CellValue::Bool(false)));
        assert_eq!(pq_back[1].get("score"), Some(&CellValue::Null));

        // SigV4 header structure check
        let hdrs = sign_s3_request(
            "GET",
            "mybucket.cos.ap-shanghai.myqcloud.com",
            "/",
            &[("list-type", "2"), ("prefix", "orders/")],
            &sha256_hex(b""),
            "AKIDTEST",
            "SECRETKEYTEST",
            "ap-shanghai",
            Utc::now(),
        );
        let auth = hdrs.get("authorization").unwrap().to_str().unwrap();
        assert!(auth.starts_with("AWS4-HMAC-SHA256 Credential=AKIDTEST/"));
        assert!(auth.contains("/ap-shanghai/s3/aws4_request"));
    }

    #[tokio::test]
    async fn objectstore_mock_s3_list_put_and_read_parquet_end_to_end() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let storage: Arc<tokio::sync::Mutex<BTreeMap<String, Vec<u8>>>> =
            Arc::new(tokio::sync::Mutex::new(BTreeMap::new()));
        let storage_srv = storage.clone();

        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let store = storage_srv.clone();
                tokio::spawn(async move {
                    let mut buf = Vec::new();
                    let mut tmp = [0u8; 8192];
                    let header_end;
                    loop {
                        let n = match sock.read(&mut tmp).await {
                            Ok(n) if n > 0 => n,
                            _ => return,
                        };
                        buf.extend_from_slice(&tmp[..n]);
                        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                            header_end = pos + 4;
                            break;
                        }
                    }
                    let hdr_str = String::from_utf8_lossy(&buf[..header_end]).to_string();
                    let content_len: usize = hdr_str
                        .lines()
                        .find_map(|l| {
                            let (k, v) = l.split_once(':')?;
                            if k.trim().eq_ignore_ascii_case("content-length") {
                                v.trim().parse::<usize>().ok()
                            } else {
                                None
                            }
                        })
                        .unwrap_or(0);
                    while buf.len() < header_end + content_len {
                        let n = match sock.read(&mut tmp).await {
                            Ok(n) if n > 0 => n,
                            _ => break,
                        };
                        buf.extend_from_slice(&tmp[..n]);
                    }
                    let body = buf[header_end..header_end + content_len].to_vec();
                    let first_line = hdr_str.lines().next().unwrap_or_default();
                    let mut parts = first_line.split_whitespace();
                    let method = parts.next().unwrap_or("");
                    let target = parts.next().unwrap_or("");
                    let (path, query) = target.split_once('?').unwrap_or((target, ""));

                    let (status, ctype, resp_body) = if method == "PUT" {
                        let key = path.trim_start_matches("/test-bucket/").to_string();
                        store.lock().await.insert(key, body);
                        ("200 OK", "text/plain", Vec::new())
                    } else if method == "GET" && query.contains("list-type=2") {
                        let mut xml = String::from("<ListBucketResult>");
                        for (k, v) in store.lock().await.iter() {
                            xml.push_str(&format!(
                                "<Contents><Key>{}</Key><Size>{}</Size></Contents>",
                                k,
                                v.len()
                            ));
                        }
                        xml.push_str("</ListBucketResult>");
                        ("200 OK", "application/xml", xml.into_bytes())
                    } else if method == "GET" {
                        let key = path.trim_start_matches("/test-bucket/");
                        if let Some(data) = store.lock().await.get(key).cloned() {
                            ("200 OK", "application/octet-stream", data)
                        } else {
                            ("404 Not Found", "text/plain", b"not found".to_vec())
                        }
                    } else {
                        ("400 Bad Request", "text/plain", Vec::new())
                    };

                    let resp_hdr = format!(
                        "HTTP/1.1 {}\r\nContent-Type: {}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        status,
                        ctype,
                        resp_body.len()
                    );
                    let _ = sock.write_all(resp_hdr.as_bytes()).await;
                    let _ = sock.write_all(&resp_body).await;
                });
            }
        });

        let mut extra = BTreeMap::new();
        extra.insert("region".into(), serde_json::json!("ap-shanghai"));
        extra.insert("bucket".into(), serde_json::json!("test-bucket"));
        extra.insert("file_format".into(), serde_json::json!("parquet"));
        extra.insert("path_style".into(), serde_json::json!(true));
        let ds = DataSourceSpec {
            id: 3,
            name: "cos_mock".into(),
            engine_type: EngineType::Cos,
            protocol: Some("http".into()),
            host: "127.0.0.1".into(),
            port,
            http_port: None,
            username: "ak".into(),
            password: "sk".into(),
            database: "test-bucket".into(),
            verify_ssl: false,
            extra_config: extra,
        };
        let conn = ObjectStoreConnector::new(&ds, &EffectiveAdvancedParams::default()).unwrap();
        conn.ping().await.unwrap();

        let res = ResourceId::new("test-bucket", "exports/20261206");
        let events = vec![(
            DmlOp::Insert,
            RowRecord {
                columns: vec!["uid".into(), "tag".into()],
                values: vec![CellValue::Int(1001), CellValue::String("vip".into())],
            },
        )];
        let write_out = conn
            .write_batch(&res, &events, WriteMode::Append, None, false)
            .await
            .unwrap();
        assert_eq!(write_out.written_rows, 1);

        let schema = conn.introspect_schema(&res).await.unwrap();
        assert_eq!(schema.columns.len(), 2);

        let splits = conn.plan_splits(&res, None, None, 2).await.unwrap();
        assert_eq!(splits.len(), 1);
        let got = Arc::new(tokio::sync::Mutex::new(Vec::<RowRecord>::new()));
        let got_c = got.clone();
        let mut cb: BatchCallback<'_> = Box::new(move |rows| {
            let g = got_c.clone();
            Box::pin(async move {
                g.lock().await.extend(rows);
                Ok(())
            })
        });
        let read_n = conn
            .read_split(&res, &[], &splits[0], 100, &mut cb)
            .await
            .unwrap();
        assert_eq!(read_n, 1);
        assert_eq!(got.lock().await[0].get("tag"), Some(&CellValue::String("vip".into())));
    }

    #[test]
    fn sigv4_encodes_chinese_spaces_lowercase_host_and_sts_session_token_consistently() {
        let now = Utc::now();
        let (hdrs, canonical_q) = sign_s3_request_with_token(
            "GET",
            "MyBucket.COS.ap-shanghai.myqcloud.com",
            "/数据 目录/报表 2026.csv",
            &[("prefix", "订单 2026/中文"), ("list-type", "2")],
            &sha256_hex(b""),
            "AKIDTEST",
            "SECRETKEYTEST",
            Some("STS_TOKEN_XYZ"),
            "ap-shanghai",
            now,
        );
        // Query spaces MUST be `%20` (not `+`), sorted alphabetically by key
        assert_eq!(
            canonical_q,
            "list-type=2&prefix=%E8%AE%A2%E5%8D%95%202026%2F%E4%B8%AD%E6%96%87"
        );
        // Host normalized to lowercase
        assert_eq!(
            hdrs.get("host").unwrap().to_str().unwrap(),
            "mybucket.cos.ap-shanghai.myqcloud.com"
        );
        // STS session token included in header & SignedHeaders
        assert_eq!(
            hdrs.get("x-amz-security-token").unwrap().to_str().unwrap(),
            "STS_TOKEN_XYZ"
        );
        let auth = hdrs.get("authorization").unwrap().to_str().unwrap();
        assert!(auth.contains("SignedHeaders=host;x-amz-content-sha256;x-amz-date;x-amz-security-token"));

        // build_endpoint encodes path segments identically to SigV4 canonical_uri
        let mut extra = BTreeMap::new();
        extra.insert("path_style".into(), serde_json::json!(true));
        let ds = DataSourceSpec {
            id: 4,
            name: "cos_enc".into(),
            engine_type: EngineType::Cos,
            protocol: Some("https".into()),
            host: "COS.AP-SHANGHAI.MYQCLOUD.COM".into(),
            port: 443,
            http_port: None,
            username: "ak".into(),
            password: "sk".into(),
            database: "mybucket".into(),
            verify_ssl: true,
            extra_config: extra,
        };
        let conn = ObjectStoreConnector::new(&ds, &EffectiveAdvancedParams::default()).unwrap();
        let (url, host, raw_path) = conn.build_endpoint("mybucket", "目录/文件 1.csv").unwrap();
        assert_eq!(host, "cos.ap-shanghai.myqcloud.com");
        assert_eq!(raw_path, "/mybucket/目录/文件 1.csv");
        assert_eq!(
            url,
            "https://cos.ap-shanghai.myqcloud.com/mybucket/%E7%9B%AE%E5%BD%95/%E6%96%87%E4%BB%B6%201.csv"
        );

        // UTF-8 safe truncation on multi-byte Chinese text never panics
        let chinese = "错误原因：对象存储签名校验失败".repeat(30);
        let cut = truncate_chars(&chinese, 300);
        assert_eq!(cut.chars().count(), 300);
    }

    #[tokio::test]
    async fn objectstore_enforces_max_object_bytes_and_skips_deletes() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let put_count = Arc::new(AtomicU64::new(0));
        let put_srv = put_count.clone();

        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let pc = put_srv.clone();
                tokio::spawn(async move {
                    let mut buf = [0u8; 8192];
                    let n = match sock.read(&mut buf).await {
                        Ok(n) if n > 0 => n,
                        _ => return,
                    };
                    let req = String::from_utf8_lossy(&buf[..n]);
                    let first = req.lines().next().unwrap_or_default();
                    let (status, body) = if first.starts_with("PUT ") {
                        pc.fetch_add(1, Ordering::Relaxed);
                        ("200 OK", Vec::new())
                    } else if first.contains("list-type=2") {
                        (
                            "200 OK",
                            b"<ListBucketResult><Contents><Key>huge.csv</Key><Size>9999999</Size></Contents></ListBucketResult>".to_vec(),
                        )
                    } else {
                        // Return Content-Length larger than limit
                        ("200 OK", vec![b'x'; 2048])
                    };
                    let hdr = format!(
                        "HTTP/1.1 {}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        status,
                        body.len()
                    );
                    let _ = sock.write_all(hdr.as_bytes()).await;
                    let _ = sock.write_all(&body).await;
                });
            }
        });

        let mut extra = BTreeMap::new();
        extra.insert("bucket".into(), serde_json::json!("b1"));
        extra.insert("path_style".into(), serde_json::json!(true));
        extra.insert("max_object_bytes".into(), serde_json::json!(1024));
        let ds = DataSourceSpec {
            id: 5,
            name: "cos_cap".into(),
            engine_type: EngineType::Cos,
            protocol: Some("http".into()),
            host: "127.0.0.1".into(),
            port,
            http_port: None,
            username: "ak".into(),
            password: "sk".into(),
            database: "b1".into(),
            verify_ssl: false,
            extra_config: extra,
        };
        let conn = ObjectStoreConnector::new(&ds, &EffectiveAdvancedParams::default()).unwrap();
        let res = ResourceId::new("b1", "huge.csv");

        // plan_splits rejects oversized objects upfront
        assert!(conn.plan_splits(&res, None, None, 1).await.is_err());

        // get_object_bounded rejects Content-Length > max_object_bytes
        assert!(conn.get_object_bounded("b1", "huge.csv", 1024).await.is_err());

        // write_batch ignores DmlOp::Delete events and uploads nothing
        let del_events = vec![(
            DmlOp::Delete,
            RowRecord {
                columns: vec!["id".into()],
                values: vec![CellValue::Int(1)],
            },
        )];
        let out = conn
            .write_batch(&res, &del_events, WriteMode::Append, None, false)
            .await
            .unwrap();
        assert_eq!(out.written_rows, 0);
        assert_eq!(put_count.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn objectstore_xml_istruncated_single_pass_unescape_http416_and_part_nonce() {
        // 1. Single-pass XML entity unescaping must NOT double-unescape `&amp;lt;`
        assert_eq!(unescape_xml("a&amp;lt;b&lt;c&gt;&quot;&apos;&#x2F;&#65;"), "a&lt;b<c>\"'/A");

        // 2. <IsTruncated>false</IsTruncated> MUST ignore any <NextContinuationToken>
        let xml_not_trunc = "<ListBucketResult><IsTruncated>false</IsTruncated><NextContinuationToken>tok1</NextContinuationToken><Contents><Key>a&amp;lt;1.csv</Key><Size>12</Size></Contents></ListBucketResult>";
        let (keys1, tok1) = parse_list_objects_v2_xml(xml_not_trunc);
        assert_eq!(keys1, vec![("a&lt;1.csv".to_string(), 12)]);
        assert_eq!(tok1, None);

        // Empty token with IsTruncated=true returns None
        let xml_empty_tok = "<ListBucketResult><IsTruncated>true</IsTruncated><NextContinuationToken>   </NextContinuationToken></ListBucketResult>";
        assert_eq!(parse_list_objects_v2_xml(xml_empty_tok).1, None);

        // Non-empty token with IsTruncated=true returns decoded token
        let xml_trunc = "<ListBucketResult><IsTruncated>true</IsTruncated><NextContinuationToken>a&amp;b</NextContinuationToken></ListBucketResult>";
        assert_eq!(parse_list_objects_v2_xml(xml_trunc).1.as_deref(), Some("a&b"));

        // 3. Part filename includes 8-hex process nonce to prevent container PID 1 collisions
        let fname = build_part_filename("20261206_120000_000", 1, 0x0a1b_2c3d, 7, "parquet");
        assert_eq!(fname, "part_20261206_120000_000_p1_0a1b2c3d_000007.parquet");

        // 4. Mock server returning HTTP 416 on Range GET for 0-byte file + repeating same continuation token
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let list_calls = Arc::new(AtomicU64::new(0));
        let list_srv = list_calls.clone();

        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let lc = list_srv.clone();
                tokio::spawn(async move {
                    let mut buf = [0u8; 8192];
                    let n = match sock.read(&mut buf).await {
                        Ok(n) if n > 0 => n,
                        _ => return,
                    };
                    let req = String::from_utf8_lossy(&buf[..n]);
                    let first = req.lines().next().unwrap_or_default();
                    let (status, body) = if first.contains("list-type=2") {
                        lc.fetch_add(1, Ordering::Relaxed);
                        (
                            "200 OK",
                            b"<ListBucketResult><IsTruncated>true</IsTruncated><NextContinuationToken>stuck_tok</NextContinuationToken><Contents><Key>empty.csv</Key><Size>0</Size></Contents></ListBucketResult>".to_vec(),
                        )
                    } else {
                        ("416 Range Not Satisfiable", Vec::new())
                    };
                    let hdr = format!(
                        "HTTP/1.1 {}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        status,
                        body.len()
                    );
                    let _ = sock.write_all(hdr.as_bytes()).await;
                    let _ = sock.write_all(&body).await;
                });
            }
        });

        let mut extra = BTreeMap::new();
        extra.insert("bucket".into(), serde_json::json!("b1"));
        extra.insert("path_style".into(), serde_json::json!(true));
        let ds = DataSourceSpec {
            id: 6,
            name: "cos_416".into(),
            engine_type: EngineType::Cos,
            protocol: Some("http".into()),
            host: "127.0.0.1".into(),
            port,
            http_port: None,
            username: "ak".into(),
            password: "sk".into(),
            database: "b1".into(),
            verify_ssl: false,
            extra_config: extra,
        };
        let conn = ObjectStoreConnector::new(&ds, &EffectiveAdvancedParams::default()).unwrap();

        // Buggy gateway repeating identical continuation token stops after 2 calls instead of infinite loop
        let objs = conn.list_objects("b1", "", 0).await.unwrap();
        assert_eq!(objs.len(), 2);
        assert_eq!(list_calls.load(Ordering::Relaxed), 2);

        // HTTP 416 on Range GET returns empty bytes cleanly
        let (sample, trunc) = conn.get_object_head_sample("b1", "empty.csv", 1024).await.unwrap();
        assert!(sample.is_empty());
        assert!(!trunc);

        // introspect_schema on 0-byte object returns empty schema cleanly
        let schema = conn
            .introspect_schema(&ResourceId::new("b1", "empty.csv"))
            .await
            .unwrap();
        assert!(schema.columns.is_empty());
    }

    #[tokio::test]
    async fn objectstore_introspect_skips_markers_retries_429_503_and_brackets_ipv6() {
        // COS P2: bare IPv6 host bracketing in build_endpoint
        let ds_v6 = DataSourceSpec {
            id: 7,
            name: "cos_v6".into(),
            engine_type: EngineType::Cos,
            protocol: Some("http".into()),
            host: "::1".into(),
            port: 9000,
            http_port: None,
            username: "ak".into(),
            password: "sk".into(),
            database: "myb".into(),
            verify_ssl: false,
            extra_config: BTreeMap::new(),
        };
        let conn_v6 = ObjectStoreConnector::new(&ds_v6, &EffectiveAdvancedParams::default()).unwrap();
        assert!(conn_v6.path_style);
        let (url_v6, host_v6, _) = conn_v6.build_endpoint("myb", "data/a.csv").unwrap();
        assert_eq!(host_v6, "[::1]:9000");
        assert_eq!(url_v6, "http://[::1]:9000/myb/data/a.csv");

        // CONN-P1-8: Mock S3 returning 503 SlowDown once on List/GET/PUT, plus _SUCCESS/.crc/dir markers
        // before a real multiline-quoted CSV file!
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let list_attempts = Arc::new(AtomicU64::new(0));
        let get_attempts = Arc::new(AtomicU64::new(0));
        let put_attempts = Arc::new(AtomicU64::new(0));
        let la = list_attempts.clone();
        let ga = get_attempts.clone();
        let pa = put_attempts.clone();

        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let la = la.clone();
                let ga = ga.clone();
                let pa = pa.clone();
                tokio::spawn(async move {
                    let mut buf = [0u8; 8192];
                    let n = match sock.read(&mut buf).await {
                        Ok(n) if n > 0 => n,
                        _ => return,
                    };
                    let req = String::from_utf8_lossy(&buf[..n]);
                    let first = req.lines().next().unwrap_or_default();
                    let (status, body) = if first.starts_with("PUT ") {
                        let c = pa.fetch_add(1, Ordering::Relaxed) + 1;
                        if c == 1 {
                            ("429 Too Many Requests", b"SlowDown".to_vec())
                        } else {
                            ("200 OK", Vec::new())
                        }
                    } else if first.contains("list-type=2") {
                        let c = la.fetch_add(1, Ordering::Relaxed) + 1;
                        if c == 1 {
                            ("503 Service Unavailable", b"<Error><Code>SlowDown</Code></Error>".to_vec())
                        } else {
                            (
                                "200 OK",
                                b"<ListBucketResult>\
                                  <Contents><Key>exports/</Key><Size>0</Size></Contents>\
                                  <Contents><Key>exports/_SUCCESS</Key><Size>0</Size></Contents>\
                                  <Contents><Key>exports/.part-0.csv.crc</Key><Size>12</Size></Contents>\
                                  <Contents><Key>exports/part-0.csv</Key><Size>200</Size></Contents>\
                                </ListBucketResult>"
                                    .to_vec(),
                            )
                        }
                    } else {
                        let c = ga.fetch_add(1, Ordering::Relaxed) + 1;
                        if c == 1 {
                            ("503 Service Unavailable", b"SlowDown".to_vec())
                        } else {
                            // 206 Partial Content truncating row 2 mid-multiline quote!
                            (
                                "206 Partial Content",
                                "\u{feff}\"id\",\"bio\"\n\"1\",\"hello\nworld\"\n\"2\",\"truncated\nmid-quote"
                                    .as_bytes()
                                    .to_vec(),
                            )
                        }
                    };
                    let hdr = format!(
                        "HTTP/1.1 {}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        status,
                        body.len()
                    );
                    let _ = sock.write_all(hdr.as_bytes()).await;
                    let _ = sock.write_all(&body).await;
                });
            }
        });

        let mut extra = BTreeMap::new();
        extra.insert("bucket".into(), serde_json::json!("b1"));
        extra.insert("path_style".into(), serde_json::json!(true));
        extra.insert("retry_base_ms".into(), serde_json::json!(1));
        let ds = DataSourceSpec {
            id: 8,
            name: "cos_retry".into(),
            engine_type: EngineType::Cos,
            protocol: Some("http".into()),
            host: "127.0.0.1".into(),
            port,
            http_port: None,
            username: "ak".into(),
            password: "sk".into(),
            database: "b1".into(),
            verify_ssl: false,
            extra_config: extra,
        };
        let conn = ObjectStoreConnector::new(&ds, &EffectiveAdvancedParams::default()).unwrap();

        // introspect_schema retries 503 on list & range-GET, skips markers, and handles BOM + multiline CSV truncation
        let schema = conn
            .introspect_schema(&ResourceId::new("b1", "exports/"))
            .await
            .unwrap();
        let names: Vec<&str> = schema.columns.iter().map(|c| c.name.as_str()).collect();
        assert_eq!(names, vec!["id", "bio"]);
        assert_eq!(list_attempts.load(Ordering::Relaxed), 2);
        assert_eq!(get_attempts.load(Ordering::Relaxed), 2);

        // put_object retries HTTP 429 and succeeds
        conn.put_object("b1", "exports/out.csv", b"a,b\n1,2\n".to_vec())
            .await
            .unwrap();
        assert_eq!(put_attempts.load(Ordering::Relaxed), 2);
    }

    #[test]
    fn formats_support_gbk_custom_delimiter_null_format_zstd_and_snappy() {
        let rows = vec![
            RowRecord {
                columns: vec!["id".into(), "name".into(), "note".into()],
                values: vec![
                    CellValue::Int(1),
                    CellValue::String("中文测试".into()),
                    CellValue::Null,
                ],
            },
            RowRecord {
                columns: vec!["id".into(), "name".into(), "note".into()],
                values: vec![
                    CellValue::Int(2),
                    CellValue::String(String::new()),
                    CellValue::String("正常".into()),
                ],
            },
        ];
        let opts = TextFormatOptions {
            encoding: "GBK".to_string(),
            field_delimiter: parse_delimiter_escapes("\\x01"),
            line_delimiter: "\n".to_string(),
            null_format: Some("\\N".to_string()),
            has_header: true,
        };
        assert_eq!(opts.field_delimiter, "\u{0001}");
        let encoded = encode_delimited_with_options(&rows, &opts).unwrap();
        // Verify GBK encoding is NOT valid UTF-8 for Chinese characters
        assert!(std::str::from_utf8(&encoded).is_err());

        // Roundtrip through ZSTD and Snappy compression + bounded decompression
        let zst = compress_bytes(FileCompression::Zstd, encoded.clone()).unwrap();
        let unzst = decompress_bounded("part.csv.zst", zst, 1024 * 1024).unwrap();
        let parsed_zst = parse_delimited_with_options(&unzst, &opts).unwrap();
        assert_eq!(parsed_zst.len(), 2);
        assert_eq!(parsed_zst[0].get("name"), Some(&CellValue::String("中文测试".into())));
        assert_eq!(parsed_zst[0].get("note"), Some(&CellValue::Null));
        // Empty string stays "" when null_format is explicitly `\N`!
        assert_eq!(parsed_zst[1].get("name"), Some(&CellValue::String(String::new())));
        assert_eq!(parsed_zst[1].get("note"), Some(&CellValue::String("正常".into())));

        let sz = compress_bytes(FileCompression::Snappy, encoded).unwrap();
        let unsz = decompress_bounded("part.csv.snappy", sz, 1024 * 1024).unwrap();
        let parsed_sz = parse_delimited_with_options(&unsz, &opts).unwrap();
        assert_eq!(parsed_sz.len(), 2);
        assert_eq!(parsed_sz[0].get("name"), Some(&CellValue::String("中文测试".into())));
    }

    #[test]
    fn os6_os10_port_zero_ipv6_host_and_path_traversal_rejection() {
        // OS-6: format_s3_host only brackets real IPv6 addresses, never host:port
        assert_eq!(format_s3_host("::1"), "[::1]");
        assert_eq!(format_s3_host("2001:db8::1"), "[2001:db8::1]");
        assert_eq!(format_s3_host("[::1]"), "[::1]");
        assert_eq!(format_s3_host("minio.local:9000"), "minio.local:9000");

        // OS-6: port == 0 omits `:0` suffix
        let ds_p0 = DataSourceSpec {
            id: 60,
            name: "cos_p0".into(),
            engine_type: EngineType::Cos,
            protocol: Some("https".into()),
            host: "cos.ap-shanghai.myqcloud.com".into(),
            port: 0,
            http_port: None,
            username: "ak".into(),
            password: "sk".into(),
            database: "myb".into(),
            verify_ssl: true,
            extra_config: BTreeMap::new(),
        };
        let conn = ObjectStoreConnector::new(&ds_p0, &EffectiveAdvancedParams::default()).unwrap();
        let (url, host, _) = conn.build_endpoint("myb", "a/b.csv").unwrap();
        assert_eq!(host, "myb.cos.ap-shanghai.myqcloud.com");
        assert_eq!(url, "https://myb.cos.ap-shanghai.myqcloud.com/a/b.csv");

        // OS-10: reject `..` path segments and bucket slashes
        assert!(conn.build_endpoint("myb", "../secret.csv").is_err());
        assert!(conn.build_endpoint("myb", "a/../b.csv").is_err());
        assert!(conn.build_endpoint("bad/bucket", "a.csv").is_err());
        assert!(conn
            .resolve_bucket_and_prefix(&ResourceId::new("myb", "dir/../escape"))
            .is_err());
        assert!(conn
            .resolve_bucket_and_prefix(&ResourceId::new("..", "a.csv"))
            .is_err());
    }

    #[tokio::test]
    async fn os1_os2_copy_200_error_preserves_staging_retry_copy_delete_and_list_body_err() {
        // 1. OS-2: Truncated 200 OK body on list_objects retries and returns Err (never Ok([]))
        let bad_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let bad_port = bad_listener.local_addr().unwrap().port();
        let bad_calls = Arc::new(AtomicU64::new(0));
        let bc_srv = bad_calls.clone();
        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = bad_listener.accept().await else {
                    break;
                };
                let bc = bc_srv.clone();
                tokio::spawn(async move {
                    let mut buf = [0u8; 4096];
                    let _ = sock.read(&mut buf).await;
                    bc.fetch_add(1, Ordering::Relaxed);
                    let _ = sock
                        .write_all(
                            b"HTTP/1.1 200 OK\r\nContent-Length: 500\r\nConnection: close\r\n\r\n<ListBucketResult>",
                        )
                        .await;
                });
            }
        });
        let mut extra_bad = BTreeMap::new();
        extra_bad.insert("bucket".into(), serde_json::json!("b1"));
        extra_bad.insert("path_style".into(), serde_json::json!(true));
        extra_bad.insert("max_retries".into(), serde_json::json!(2));
        extra_bad.insert("retry_base_ms".into(), serde_json::json!(1));
        let ds_bad = DataSourceSpec {
            id: 61,
            name: "cos_bad_list".into(),
            engine_type: EngineType::Cos,
            protocol: Some("http".into()),
            host: "127.0.0.1".into(),
            port: bad_port,
            http_port: None,
            username: "ak".into(),
            password: "sk".into(),
            database: "b1".into(),
            verify_ssl: false,
            extra_config: extra_bad,
        };
        let conn_bad =
            ObjectStoreConnector::new(&ds_bad, &EffectiveAdvancedParams::default()).unwrap();
        assert!(conn_bad.list_objects("b1", "", 10).await.is_err());
        assert_eq!(bad_calls.load(Ordering::Relaxed), 2);

        // 2. OS-1 + OS-10: Staging commit with per-(bucket, prefix) isolation, CopyObject 200 <Error>,
        // and CopyObject + DeleteObject retry on transient 503
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let storage: Arc<tokio::sync::Mutex<BTreeMap<String, Vec<u8>>>> =
            Arc::new(tokio::sync::Mutex::new(BTreeMap::new()));
        let copy_mode = Arc::new(AtomicU64::new(0)); // 0 = fail with 200 <Error>, 1 = 503 then <CopyObjectResult>
        let copy_attempts = Arc::new(AtomicU64::new(0));
        let delete_attempts = Arc::new(AtomicU64::new(0));

        let st_srv = storage.clone();
        let cm_srv = copy_mode.clone();
        let ca_srv = copy_attempts.clone();
        let da_srv = delete_attempts.clone();

        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let store = st_srv.clone();
                let cm = cm_srv.clone();
                let ca = ca_srv.clone();
                let da = da_srv.clone();
                tokio::spawn(async move {
                    let mut buf = Vec::new();
                    let mut tmp = [0u8; 8192];
                    let header_end;
                    loop {
                        let n = match sock.read(&mut tmp).await {
                            Ok(n) if n > 0 => n,
                            _ => return,
                        };
                        buf.extend_from_slice(&tmp[..n]);
                        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                            header_end = pos + 4;
                            break;
                        }
                    }
                    let hdr_str = String::from_utf8_lossy(&buf[..header_end]).to_string();
                    let content_len: usize = hdr_str
                        .lines()
                        .find_map(|l| {
                            let (k, v) = l.split_once(':')?;
                            if k.trim().eq_ignore_ascii_case("content-length") {
                                v.trim().parse::<usize>().ok()
                            } else {
                                None
                            }
                        })
                        .unwrap_or(0);
                    while buf.len() < header_end + content_len {
                        let n = match sock.read(&mut tmp).await {
                            Ok(n) if n > 0 => n,
                            _ => break,
                        };
                        buf.extend_from_slice(&tmp[..n]);
                    }
                    let body = buf[header_end..header_end + content_len].to_vec();
                    let first_line = hdr_str.lines().next().unwrap_or_default();
                    let mut parts = first_line.split_whitespace();
                    let method = parts.next().unwrap_or("");
                    let target = parts.next().unwrap_or("");
                    let (path, _) = target.split_once('?').unwrap_or((target, ""));
                    let copy_source = hdr_str.lines().find_map(|l| {
                        let (k, v) = l.split_once(':')?;
                        if k.trim().eq_ignore_ascii_case("x-amz-copy-source") {
                            Some(v.trim().to_string())
                        } else {
                            None
                        }
                    });

                    let (status, resp_body) = if method == "PUT" {
                        let key = path.trim_start_matches("/b1/").to_string();
                        if let Some(src) = copy_source {
                            let attempt = ca.fetch_add(1, Ordering::Relaxed) + 1;
                            if cm.load(Ordering::Relaxed) == 0 {
                                (
                                    "200 OK",
                                    b"<Error><Code>InternalError</Code><Message>copy failed</Message></Error>".to_vec(),
                                )
                            } else if attempt == 1 {
                                ("503 Service Unavailable", b"SlowDown".to_vec())
                            } else {
                                let src_key = src.trim_start_matches("/b1/").to_string();
                                let mut g = store.lock().await;
                                if let Some(data) = g.get(&src_key).cloned() {
                                    g.insert(key, data);
                                }
                                (
                                    "200 OK",
                                    b"<CopyObjectResult><ETag>\"ok\"</ETag></CopyObjectResult>"
                                        .to_vec(),
                                )
                            }
                        } else {
                            store.lock().await.insert(key, body);
                            ("200 OK", Vec::new())
                        }
                    } else if method == "DELETE" {
                        let d_att = da.fetch_add(1, Ordering::Relaxed) + 1;
                        if d_att == 1 {
                            ("503 Service Unavailable", b"SlowDown".to_vec())
                        } else {
                            let key = path.trim_start_matches("/b1/");
                            store.lock().await.remove(key);
                            ("204 No Content", Vec::new())
                        }
                    } else {
                        ("400 Bad Request", Vec::new())
                    };
                    let hdr = format!(
                        "HTTP/1.1 {}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        status,
                        resp_body.len()
                    );
                    let _ = sock.write_all(hdr.as_bytes()).await;
                    let _ = sock.write_all(&resp_body).await;
                });
            }
        });

        let mut extra = BTreeMap::new();
        extra.insert("bucket".into(), serde_json::json!("b1"));
        extra.insert("path_style".into(), serde_json::json!(true));
        extra.insert("file_format".into(), serde_json::json!("csv"));
        extra.insert("max_file_size_mb".into(), serde_json::json!(10));
        extra.insert("staging_commit".into(), serde_json::json!(true));
        extra.insert("max_retries".into(), serde_json::json!(2));
        extra.insert("retry_base_ms".into(), serde_json::json!(1));
        let ds = DataSourceSpec {
            id: 62,
            name: "cos_stage".into(),
            engine_type: EngineType::Cos,
            protocol: Some("http".into()),
            host: "127.0.0.1".into(),
            port,
            http_port: None,
            username: "ak".into(),
            password: "sk".into(),
            database: "b1".into(),
            verify_ssl: false,
            extra_config: extra,
        };
        let conn = ObjectStoreConnector::new(&ds, &EffectiveAdvancedParams::default()).unwrap();

        // OS-10: Buffer rows for two distinct prefixes on the same connector
        let res_a = ResourceId::new("b1", "tbl_a");
        let res_b = ResourceId::new("b1", "tbl_b");
        let ev_a = vec![(
            DmlOp::Insert,
            RowRecord {
                columns: vec!["a_col".into()],
                values: vec![CellValue::String("from_a".into())],
            },
        )];
        let ev_b = vec![(
            DmlOp::Insert,
            RowRecord {
                columns: vec!["b_col".into()],
                values: vec![CellValue::String("from_b".into())],
            },
        )];
        conn.write_batch(&res_a, &ev_a, WriteMode::Append, None, false)
            .await
            .unwrap();
        conn.write_batch(&res_b, &ev_b, WriteMode::Append, None, false)
            .await
            .unwrap();

        // OS-1: Finalizing tbl_a while server returns 200 <Error> on CopyObject fails AND keeps staging file intact
        assert!(conn.finalize_target(&res_a, None).await.is_err());
        {
            let g = storage.lock().await;
            assert!(g.keys().any(|k| k.starts_with("tbl_a/_rcdc_tmp_")));
            assert!(!g.keys().any(|k| k.starts_with("tbl_a/part_")));
            // tbl_b was NOT touched at all by tbl_a's finalize!
            assert!(!g.keys().any(|k| k.starts_with("tbl_b/")));
        }

        // Now switch server to transient 503 -> <CopyObjectResult> + transient 503 on DELETE
        copy_mode.store(1, Ordering::Relaxed);
        copy_attempts.store(0, Ordering::Relaxed);
        delete_attempts.store(0, Ordering::Relaxed);
        conn.finalize_target(&res_b, None).await.unwrap();
        assert_eq!(copy_attempts.load(Ordering::Relaxed), 2);
        assert_eq!(delete_attempts.load(Ordering::Relaxed), 2);
        {
            let g = storage.lock().await;
            let b_final = g
                .iter()
                .find(|(k, _)| k.starts_with("tbl_b/part_"))
                .expect("tbl_b final object committed");
            let text = String::from_utf8_lossy(b_final.1);
            assert!(text.contains("b_col"));
            assert!(text.contains("from_b"));
            assert!(!text.contains("from_a"));
            // Staging file removed after successful CopyObjectResult
            assert!(!g.keys().any(|k| k.starts_with("tbl_b/_rcdc_tmp_")));
        }
    }

    #[tokio::test]
    async fn os3_os4_os8_os9_zst_long_jsonl_markers_heterogeneous_schema_ping_and_unlimited_truncate()
    {
        use parquet::basic::{ConvertedType, Repetition, Type as PhysicalType};
        use parquet::file::properties::WriterProperties;
        use parquet::file::writer::SerializedFileWriter;
        use parquet::schema::types::Type;

        // Prepare fixtures:
        // 1. ZSTD compressed CSV
        let zst_csv = compress_bytes(FileCompression::Zstd, b"k,v\n1,ok\n".to_vec()).unwrap();
        // 2. JSONL with > 64 KiB single first line + heterogeneous 2nd row
        let big_val = "x".repeat(70_000);
        let long_jsonl = format!(
            "{{\"a\":null,\"id\":1,\"big\":\"{}\"}}\n{{\"b\":true,\"a\":42,\"id\":2}}\n",
            big_val
        )
        .into_bytes();
        // 3. Empty (0-row) Parquet file
        let empty_pq_schema = Arc::new(
            Type::group_type_builder("r")
                .with_fields(vec![
                    Arc::new(
                        Type::primitive_type_builder("uid", PhysicalType::INT64)
                            .with_repetition(Repetition::REQUIRED)
                            .build()
                            .unwrap(),
                    ),
                    Arc::new(
                        Type::primitive_type_builder("label", PhysicalType::BYTE_ARRAY)
                            .with_repetition(Repetition::OPTIONAL)
                            .with_converted_type(ConvertedType::UTF8)
                            .build()
                            .unwrap(),
                    ),
                ])
                .build()
                .unwrap(),
        );
        let mut empty_pq = Vec::new();
        SerializedFileWriter::new(
            &mut empty_pq,
            empty_pq_schema,
            Arc::new(WriterProperties::builder().build()),
        )
        .unwrap()
        .close()
        .unwrap();

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let ping_list_calls = Arc::new(AtomicU64::new(0));
        let zst_saw_range = Arc::new(AtomicU64::new(0));
        let trunc_deleted = Arc::new(tokio::sync::Mutex::new(Vec::<String>::new()));
        let trunc_saw_max_keys = Arc::new(AtomicU64::new(0));

        let plc = ping_list_calls.clone();
        let zsr = zst_saw_range.clone();
        let td = trunc_deleted.clone();
        let tsmk = trunc_saw_max_keys.clone();
        let zst_arc = Arc::new(zst_csv);
        let jsonl_arc = Arc::new(long_jsonl);
        let pq_arc = Arc::new(empty_pq);

        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let plc = plc.clone();
                let zsr = zsr.clone();
                let td = td.clone();
                let tsmk = tsmk.clone();
                let zst = zst_arc.clone();
                let jsonl = jsonl_arc.clone();
                let pq = pq_arc.clone();
                tokio::spawn(async move {
                    let mut buf = [0u8; 8192];
                    let n = match sock.read(&mut buf).await {
                        Ok(n) if n > 0 => n,
                        _ => return,
                    };
                    let req = String::from_utf8_lossy(&buf[..n]);
                    let first = req.lines().next().unwrap_or_default();
                    let has_range = req
                        .lines()
                        .any(|l| l.to_ascii_lowercase().starts_with("range:"));
                    let mut parts = first.split_whitespace();
                    let method = parts.next().unwrap_or("");
                    let target = parts.next().unwrap_or("");
                    let (path, query) = target.split_once('?').unwrap_or((target, ""));

                    let (status, body) = if method == "DELETE" {
                        td.lock()
                            .await
                            .push(path.trim_start_matches("/b1/").to_string());
                        ("204 No Content", Vec::new())
                    } else if method == "GET" && query.contains("list-type=2") {
                        if query.contains("prefix=zst%2F") {
                            (
                                "200 OK",
                                format!(
                                    "<ListBucketResult><Contents><Key>zst/a.csv.zst</Key><Size>{}</Size></Contents></ListBucketResult>",
                                    zst.len()
                                )
                                .into_bytes(),
                            )
                        } else if query.contains("prefix=jsonl%2F") {
                            (
                                "200 OK",
                                format!(
                                    "<ListBucketResult><Contents><Key>jsonl/big.jsonl</Key><Size>{}</Size></Contents></ListBucketResult>",
                                    jsonl.len()
                                )
                                .into_bytes(),
                            )
                        } else if query.contains("prefix=pq%2F") {
                            (
                                "200 OK",
                                format!(
                                    "<ListBucketResult><Contents><Key>pq/empty.parquet</Key><Size>{}</Size></Contents></ListBucketResult>",
                                    pq.len()
                                )
                                .into_bytes(),
                            )
                        } else if query.contains("prefix=splits%2F") {
                            (
                                "200 OK",
                                b"<ListBucketResult>\
                                  <Contents><Key>splits/</Key><Size>0</Size></Contents>\
                                  <Contents><Key>splits/_SUCCESS</Key><Size>0</Size></Contents>\
                                  <Contents><Key>splits/.part.crc</Key><Size>16</Size></Contents>\
                                  <Contents><Key>splits/empty.csv</Key><Size>0</Size></Contents>\
                                  <Contents><Key>splits/real.csv</Key><Size>120</Size></Contents>\
                                </ListBucketResult>"
                                    .to_vec(),
                            )
                        } else if query.contains("prefix=trunc%2F") {
                            if query.contains("max-keys=") {
                                tsmk.fetch_add(1, Ordering::Relaxed);
                            }
                            if query.contains("continuation-token=p2") {
                                (
                                    "200 OK",
                                    b"<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>trunc/f2.csv</Key><Size>5</Size></Contents></ListBucketResult>".to_vec(),
                                )
                            } else {
                                (
                                    "200 OK",
                                    b"<ListBucketResult><IsTruncated>true</IsTruncated><NextContinuationToken>p2</NextContinuationToken><Contents><Key>trunc/f1.csv</Key><Size>5</Size></Contents></ListBucketResult>".to_vec(),
                                )
                            }
                        } else {
                            // ping(): return only a directory marker with IsTruncated=true!
                            plc.fetch_add(1, Ordering::Relaxed);
                            (
                                "200 OK",
                                b"<ListBucketResult><IsTruncated>true</IsTruncated><NextContinuationToken>more_markers</NextContinuationToken><Contents><Key>dir_only/</Key><Size>0</Size></Contents></ListBucketResult>".to_vec(),
                            )
                        }
                    } else if path.ends_with("zst/a.csv.zst") {
                        if has_range {
                            zsr.fetch_add(1, Ordering::Relaxed);
                        }
                        ("200 OK", zst.as_ref().clone())
                    } else if path.ends_with("jsonl/big.jsonl") {
                        if has_range {
                            ("206 Partial Content", jsonl[..65_536].to_vec())
                        } else {
                            ("200 OK", jsonl.as_ref().clone())
                        }
                    } else if path.ends_with("pq/empty.parquet") {
                        ("200 OK", pq.as_ref().clone())
                    } else {
                        ("404 Not Found", Vec::new())
                    };
                    let hdr = format!(
                        "HTTP/1.1 {}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        status,
                        body.len()
                    );
                    let _ = sock.write_all(hdr.as_bytes()).await;
                    let _ = sock.write_all(&body).await;
                });
            }
        });

        let mut extra = BTreeMap::new();
        extra.insert("bucket".into(), serde_json::json!("b1"));
        extra.insert("path_style".into(), serde_json::json!(true));
        let ds = DataSourceSpec {
            id: 63,
            name: "cos_os3489".into(),
            engine_type: EngineType::Cos,
            protocol: Some("http".into()),
            host: "127.0.0.1".into(),
            port,
            http_port: None,
            username: "ak".into(),
            password: "sk".into(),
            database: "b1".into(),
            verify_ssl: false,
            extra_config: extra,
        };
        let conn = ObjectStoreConnector::new(&ds, &EffectiveAdvancedParams::default()).unwrap();

        // OS-9: ping() makes EXACTLY ONE ListObjectsV2 call even when server returns only dir marker + IsTruncated=true
        conn.ping().await.unwrap();
        assert_eq!(ping_list_calls.load(Ordering::Relaxed), 1);

        // OS-3: .zst object skips Range sampling and introspects cleanly
        let zst_schema = conn
            .introspect_schema(&ResourceId::new("b1", "zst/"))
            .await
            .unwrap();
        assert_eq!(zst_saw_range.load(Ordering::Relaxed), 0);
        assert_eq!(
            zst_schema.columns.iter().map(|c| c.name.as_str()).collect::<Vec<_>>(),
            vec!["k", "v"]
        );

        // OS-3 + OS-8: JSONL with >64 KiB first line falls back to full download AND merges heterogeneous columns by name
        let jsonl_schema = conn
            .introspect_schema(&ResourceId::new("b1", "jsonl/"))
            .await
            .unwrap();
        let mut jsonl_cols: Vec<&str> = jsonl_schema.columns.iter().map(|c| c.name.as_str()).collect();
        jsonl_cols.sort_unstable();
        assert_eq!(jsonl_cols, vec!["a", "b", "big", "id"]);
        assert_eq!(jsonl_schema.column("a").unwrap().raw_column_type, "bigint");
        assert_eq!(jsonl_schema.column("b").unwrap().raw_column_type, "boolean");

        // OS-8: Empty (0-row) Parquet file still yields complete schema from SchemaDescriptor
        let pq_schema = conn
            .introspect_schema(&ResourceId::new("b1", "pq/"))
            .await
            .unwrap();
        assert_eq!(
            pq_schema.columns.iter().map(|c| c.name.as_str()).collect::<Vec<_>>(),
            vec!["uid", "label"]
        );
        assert!(!pq_schema.column("uid").unwrap().nullable);

        // OS-4: plan_splits filters out markers and 0-byte objects
        let splits = conn
            .plan_splits(&ResourceId::new("b1", "splits/"), None, None, 2)
            .await
            .unwrap();
        assert_eq!(splits.len(), 1);
        let spec: ObjectStoreSplitSpec = serde_json::from_value(splits[0].spec.clone()).unwrap();
        assert_eq!(spec.keys, vec!["splits/real.csv"]);

        // OS-9: prepare_target truncate uses unlimited pagination (no max-keys cap) and deletes across pages
        conn.prepare_target(&ResourceId::new("b1", "trunc"), true, None)
            .await
            .unwrap();
        assert_eq!(trunc_saw_max_keys.load(Ordering::Relaxed), 0);
        assert_eq!(
            *trunc_deleted.lock().await,
            vec!["trunc/f1.csv".to_string(), "trunc/f2.csv".to_string()]
        );

        // Bucket-root truncate (empty prefix) must be rejected with FATAL_POLICY_ERROR
        let root_trunc_err = conn
            .prepare_target(&ResourceId::new("b1", ""), true, None)
            .await
            .unwrap_err();
        assert!(
            root_trunc_err.to_string().contains("FATAL_POLICY_ERROR"),
            "expected FATAL_POLICY_ERROR on bucket-root truncate, got: {}",
            root_trunc_err
        );

        // Staging prefixes (`_rcdc_tmp_*`) and hidden segments are excluded at any depth
        assert!(is_objectstore_marker_key("orders/_rcdc_tmp_abc123/part_0001.parquet"));
        assert!(is_objectstore_marker_key("orders/.staging/part_0001.csv"));
        assert!(!is_objectstore_marker_key("orders/dt=2026-12-10/part_0001.parquet"));
        assert!(!is_ascii_compatible_encoding("GBK"));
        assert!(is_ascii_compatible_encoding("UTF-8"));
    }

    #[tokio::test]
    async fn objectstore_does_not_follow_3xx_redirects_and_leaks_no_token() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let attacker_hits = Arc::new(AtomicUsize::new(0));
        let attacker_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let attacker_port = attacker_listener.local_addr().unwrap().port();
        let hits_clone = attacker_hits.clone();
        tokio::spawn(async move {
            while let Ok((mut sock, _)) = attacker_listener.accept().await {
                hits_clone.fetch_add(1, Ordering::SeqCst);
                let mut buf = [0u8; 4096];
                let _ = sock.read(&mut buf).await;
                let _ = sock
                    .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok")
                    .await;
            }
        });

        let redir_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let redir_port = redir_listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            while let Ok((mut sock, _)) = redir_listener.accept().await {
                let mut buf = [0u8; 4096];
                let _ = sock.read(&mut buf).await;
                let resp = format!(
                    "HTTP/1.1 302 Found\r\nLocation: http://127.0.0.1:{}/steal\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                    attacker_port
                );
                let _ = sock.write_all(resp.as_bytes()).await;
            }
        });

        let mut extra = BTreeMap::new();
        extra.insert("path_style".into(), serde_json::json!(true));
        extra.insert("session_token".into(), serde_json::json!("TOP_SECRET_STS_TOKEN"));
        let ds = DataSourceSpec {
            id: 99,
            name: "os_redir".into(),
            engine_type: EngineType::Cos,
            protocol: Some("http".into()),
            host: "127.0.0.1".into(),
            port: redir_port,
            http_port: None,
            database: "bucket1".into(),
            username: "ak".into(),
            password: "sk".into(),
            verify_ssl: false,
            extra_config: extra,
        };
        let conn = ObjectStoreConnector::new(&ds, &EffectiveAdvancedParams::default()).unwrap();
        let err = conn.ping().await.unwrap_err();
        assert_eq!(
            attacker_hits.load(Ordering::SeqCst),
            0,
            "ObjectStore client must NOT follow redirects (err: {})",
            err
        );
    }

    #[tokio::test]
    async fn objectstore_paginates_past_staging_markers_and_preserves_finalize_on_error() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let copy_attempts = Arc::new(AtomicUsize::new(0));
        let copy_srv = copy_attempts.clone();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                let mut buf = vec![0u8; 16384];
                let n = sock.read(&mut buf).await.unwrap_or(0);
                if n == 0 {
                    continue;
                }
                let req = String::from_utf8_lossy(&buf[..n]);
                let first_line = req.lines().next().unwrap_or("");
                let is_copy = req
                    .lines()
                    .any(|l| l.to_ascii_lowercase().starts_with("x-amz-copy-source:"));
                let (status, content_type, body) = if first_line.starts_with("GET ")
                    && first_line.contains("list-type=2")
                {
                    if first_line.contains("continuation-token=page2") {
                        (
                            "200 OK",
                            "application/xml",
                            "<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>orders/part_real.csv</Key><Size>18</Size></Contents></ListBucketResult>".to_string(),
                        )
                    } else {
                        let mut xml = String::from("<ListBucketResult><IsTruncated>true</IsTruncated><NextContinuationToken>page2</NextContinuationToken>");
                        for i in 0..120 {
                            xml.push_str(&format!(
                                "<Contents><Key>orders/_rcdc_tmp_old/part_{:03}.csv</Key><Size>10</Size></Contents>",
                                i
                            ));
                        }
                        xml.push_str("</ListBucketResult>");
                        ("200 OK", "application/xml", xml)
                    }
                } else if first_line.starts_with("GET ") && first_line.contains("orders/part_real.csv") {
                    ("200 OK", "text/csv", "id,name\n1,alice\n".to_string())
                } else if first_line.starts_with("PUT ") && is_copy {
                    let att = copy_srv.fetch_add(1, Ordering::SeqCst);
                    if att == 0 {
                        ("500 Internal Server Error", "application/xml", "<Error><Code>InternalError</Code></Error>".to_string())
                    } else {
                        ("200 OK", "application/xml", "<CopyObjectResult><ETag>\"ok\"</ETag></CopyObjectResult>".to_string())
                    }
                } else if first_line.starts_with("PUT ") {
                    ("200 OK", "text/plain", String::new())
                } else if first_line.starts_with("DELETE ") {
                    ("204 No Content", "text/plain", String::new())
                } else {
                    ("404 Not Found", "text/plain", String::new())
                };
                let resp = format!(
                    "HTTP/1.1 {}\r\nContent-Type: {}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    status,
                    content_type,
                    body.len(),
                    body
                );
                let _ = sock.write_all(resp.as_bytes()).await;
            }
        });

        let mut extra = BTreeMap::new();
        extra.insert("path_style".into(), serde_json::json!(true));
        extra.insert("file_format".into(), serde_json::json!("csv"));
        extra.insert("write_conflict_mode".into(), serde_json::json!("non_conflict"));
        extra.insert("staging_commit".into(), serde_json::json!(true));
        extra.insert("max_retries".into(), serde_json::json!(0));
        let ds = DataSourceSpec {
            id: 100,
            name: "os_paginated".into(),
            engine_type: EngineType::Cos,
            protocol: Some("http".into()),
            host: "127.0.0.1".into(),
            port,
            http_port: None,
            database: "bucket1".into(),
            username: "ak".into(),
            password: "sk".into(),
            verify_ssl: false,
            extra_config: extra,
        };
        let conn = ObjectStoreConnector::new(&ds, &EffectiveAdvancedParams::default()).unwrap();
        let res = ResourceId::new("bucket1", "orders");

        let schema = conn.introspect_schema(&res).await.unwrap();
        assert_eq!(
            schema.columns.iter().map(|c| c.name.as_str()).collect::<Vec<_>>(),
            vec!["id", "name"],
            "introspect_schema must paginate past >50 _rcdc_tmp_* markers"
        );

        let nc_err = conn.prepare_target(&res, false, None).await.unwrap_err();
        assert!(
            nc_err.to_string().contains("FATAL_POLICY_ERROR"),
            "non_conflict must paginate past >100 _rcdc_tmp_* markers, got: {}",
            nc_err
        );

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
        assert!(conn.finalize_target(&res, None).await.is_err());
        conn.finalize_target(&res, None).await.unwrap();
        assert_eq!(
            copy_attempts.load(Ordering::SeqCst),
            2,
            "retrying finalize_target must re-attempt preserved staged_moves"
        );
    }
}
