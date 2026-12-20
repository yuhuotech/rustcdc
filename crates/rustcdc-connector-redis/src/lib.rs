use anyhow::{anyhow, Context, Result};
use async_trait::async_trait;
use rustls::pki_types::ServerName;
use serde_json::{Map, Value as JsonValue};
use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::sync::Mutex;
use tokio_rustls::TlsConnector;
use rustcdc_connector_api::{
    BatchSink, CatalogClient, ConnectorCapabilities, ConnectorFactory, SinkWriteOutcome,
};
use rustcdc_protocol::{
    DataSourceSpec, DmlOp, EffectiveAdvancedParams, EngineType, ResourceId, RowRecord, WriteMode,
};
use rustcdc_schema::TableSchema;

const RESP_MAX_LINE_BYTES: usize = 64 * 1024;
const RESP_MAX_BULK_BYTES: usize = 64 * 1024 * 1024;
const RESP_MAX_ARRAY_LEN: usize = 100_000;
const RESP_MAX_DEPTH: usize = 16;
const REDIS_PIPELINE_MAX_BYTES: usize = 256 * 1024;
const REDIS_PIPELINE_MAX_CMDS: usize = 256;
const REDIS_CONN_POOL_MAX: usize = 8;
const REDIS_CONN_POOL_IDLE_TTL: Duration = Duration::from_secs(45);

pub fn format_host_port(host: &str, port: u16) -> String {
    let h = host.trim();
    if h.contains(':') && !(h.starts_with('[') && h.ends_with(']')) {
        format!("[{}]:{}", h, port)
    } else {
        format!("{}:{}", h, port)
    }
}

pub fn parse_redis_ttl_secs(extra: &BTreeMap<String, JsonValue>) -> u64 {
    let Some(v) = extra.get("ttl_secs") else {
        return 0;
    };
    if let Some(n) = v.as_u64() {
        return n;
    }
    if let Some(s) = v.as_str() {
        if let Ok(n) = s.trim().parse::<u64>() {
            return n;
        }
    }
    0
}

enum RedisStream {
    Plain(BufReader<TcpStream>),
    Tls(Box<BufReader<tokio_rustls::client::TlsStream<TcpStream>>>),
}

#[derive(Debug)]
struct NoCertVerifier;

impl rustls::client::danger::ServerCertVerifier for NoCertVerifier {
    fn verify_server_cert(
        &self,
        _end_entity: &rustls::pki_types::CertificateDer<'_>,
        _intermediates: &[rustls::pki_types::CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: rustls::pki_types::UnixTime,
    ) -> std::result::Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
        Ok(rustls::client::danger::ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &rustls::pki_types::CertificateDer<'_>,
        _dss: &rustls::DigitallySignedStruct,
    ) -> std::result::Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
    }

    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _cert: &rustls::pki_types::CertificateDer<'_>,
        _dss: &rustls::DigitallySignedStruct,
    ) -> std::result::Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        vec![
            rustls::SignatureScheme::RSA_PKCS1_SHA256,
            rustls::SignatureScheme::RSA_PKCS1_SHA384,
            rustls::SignatureScheme::RSA_PKCS1_SHA512,
            rustls::SignatureScheme::ECDSA_NISTP256_SHA256,
            rustls::SignatureScheme::ECDSA_NISTP384_SHA384,
            rustls::SignatureScheme::RSA_PSS_SHA256,
            rustls::SignatureScheme::RSA_PSS_SHA384,
            rustls::SignatureScheme::RSA_PSS_SHA512,
            rustls::SignatureScheme::ED25519,
        ]
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[allow(dead_code)]
pub(crate) enum RespValue {
    Simple(String),
    Error(String),
    Integer(i64),
    Bulk(Option<Vec<u8>>),
    Array(Vec<RespValue>),
}

/// Byte-level RESP2 line reader bounded by `RESP_MAX_LINE_BYTES` and verifying trailing `\r\n`.
async fn read_resp_line_bytes<R: AsyncBufRead + Unpin>(reader: &mut R) -> Result<Vec<u8>> {
    let mut raw = Vec::new();
    let n = {
        let mut limited = reader.take((RESP_MAX_LINE_BYTES + 1) as u64);
        limited.read_until(b'\n', &mut raw).await?
    };
    if n == 0 {
        return Err(anyhow!("unexpected EOF reading Redis RESP reply"));
    }
    if raw.len() > RESP_MAX_LINE_BYTES {
        return Err(anyhow!(
            "Redis RESP header line exceeds safety limit ({} bytes)",
            RESP_MAX_LINE_BYTES
        ));
    }
    if raw.len() < 2 || raw[raw.len() - 2] != b'\r' || raw[raw.len() - 1] != b'\n' {
        return Err(anyhow!("malformed Redis RESP line missing trailing CRLF"));
    }
    raw.truncate(raw.len() - 2);
    if raw.is_empty() {
        return Err(anyhow!("empty Redis RESP line"));
    }
    Ok(raw)
}

/// Safe byte-level RESP2 decoder with strict length parsing, CRLF verification, 64MB frame cap,
/// and recursion depth limit (<= 16). Never slices UTF-8 strings by byte index.
pub(crate) fn read_resp_value<'a, R: AsyncBufRead + Unpin + Send>(
    reader: &'a mut R,
    depth: usize,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<RespValue>> + Send + 'a>> {
    Box::pin(async move {
        if depth > RESP_MAX_DEPTH {
            return Err(anyhow!(
                "Redis RESP recursion depth {} exceeds max {}",
                depth,
                RESP_MAX_DEPTH
            ));
        }
        let line = read_resp_line_bytes(reader).await?;
        let prefix = line[0];
        let body = &line[1..];
        match prefix {
            b'+' => Ok(RespValue::Simple(
                String::from_utf8_lossy(body).into_owned(),
            )),
            b'-' => Ok(RespValue::Error(String::from_utf8_lossy(body).into_owned())),
            b':' => {
                let s = std::str::from_utf8(body)
                    .context("Redis RESP integer reply contains non-UTF-8 bytes")?;
                let val = s
                    .parse::<i64>()
                    .with_context(|| format!("invalid Redis RESP integer reply: '{}'", s))?;
                Ok(RespValue::Integer(val))
            }
            b'$' => {
                let s = std::str::from_utf8(body)
                    .context("Redis RESP bulk length contains non-UTF-8 bytes")?;
                let len = s
                    .parse::<i64>()
                    .with_context(|| format!("invalid Redis RESP bulk length: '{}'", s))?;
                if len == -1 {
                    return Ok(RespValue::Bulk(None));
                }
                if len < -1 {
                    return Err(anyhow!("invalid negative Redis RESP bulk length: {}", len));
                }
                if (len as u64) > RESP_MAX_BULK_BYTES as u64 {
                    return Err(anyhow!(
                        "Redis RESP bulk length {} exceeds max frame limit ({} bytes)",
                        len,
                        RESP_MAX_BULK_BYTES
                    ));
                }
                let ulen = len as usize;
                let mut buf = vec![0u8; ulen + 2];
                reader.read_exact(&mut buf).await?;
                if buf[ulen] != b'\r' || buf[ulen + 1] != b'\n' {
                    return Err(anyhow!(
                        "malformed Redis RESP bulk payload missing trailing CRLF"
                    ));
                }
                buf.truncate(ulen);
                Ok(RespValue::Bulk(Some(buf)))
            }
            b'*' => {
                let s = std::str::from_utf8(body)
                    .context("Redis RESP array length contains non-UTF-8 bytes")?;
                let cnt = s
                    .parse::<i64>()
                    .with_context(|| format!("invalid Redis RESP array length: '{}'", s))?;
                if cnt == -1 {
                    return Ok(RespValue::Bulk(None));
                }
                if cnt < -1 {
                    return Err(anyhow!("invalid negative Redis RESP array length: {}", cnt));
                }
                if (cnt as u64) > RESP_MAX_ARRAY_LEN as u64 {
                    return Err(anyhow!(
                        "Redis RESP array length {} exceeds safety limit ({})",
                        cnt,
                        RESP_MAX_ARRAY_LEN
                    ));
                }
                let ucnt = cnt as usize;
                let mut items = Vec::with_capacity(ucnt.min(1024));
                for _ in 0..ucnt {
                    items.push(read_resp_value(reader, depth + 1).await?);
                }
                Ok(RespValue::Array(items))
            }
            other => Err(anyhow!(
                "unexpected Redis RESP prefix byte 0x{:02x}",
                other
            )),
        }
    })
}

impl RedisStream {
    async fn write_all_timeout(&mut self, buf: &[u8], timeout: Duration) -> Result<()> {
        tokio::time::timeout(timeout, async {
            match self {
                Self::Plain(r) => r.get_mut().write_all(buf).await?,
                Self::Tls(r) => r.get_mut().write_all(buf).await?,
            }
            Ok::<(), anyhow::Error>(())
        })
        .await
        .map_err(|_| anyhow!("Redis write timed out after {}ms", timeout.as_millis()))?
    }

    async fn flush_timeout(&mut self, timeout: Duration) -> Result<()> {
        tokio::time::timeout(timeout, async {
            match self {
                Self::Plain(r) => r.get_mut().flush().await?,
                Self::Tls(r) => r.get_mut().flush().await?,
            }
            Ok::<(), anyhow::Error>(())
        })
        .await
        .map_err(|_| anyhow!("Redis flush timed out after {}ms", timeout.as_millis()))?
    }

    async fn read_reply_timeout(&mut self, timeout: Duration) -> Result<RespValue> {
        tokio::time::timeout(timeout, async {
            match self {
                Self::Plain(r) => read_resp_value(r, 0).await,
                Self::Tls(r) => read_resp_value(r.as_mut(), 0).await,
            }
        })
        .await
        .map_err(|_| anyhow!("Redis read reply timed out after {}ms", timeout.as_millis()))?
    }

    fn remaining_until(deadline: tokio::time::Instant, op: &str) -> Result<Duration> {
        deadline
            .checked_duration_since(tokio::time::Instant::now())
            .filter(|d| !d.is_zero())
            .ok_or_else(|| anyhow!("Redis {} timed out (pipeline deadline exceeded)", op))
    }

    async fn write_all_deadline(&mut self, buf: &[u8], deadline: tokio::time::Instant) -> Result<()> {
        let rem = Self::remaining_until(deadline, "write")?;
        self.write_all_timeout(buf, rem).await
    }

    async fn flush_deadline(&mut self, deadline: tokio::time::Instant) -> Result<()> {
        let rem = Self::remaining_until(deadline, "flush")?;
        self.flush_timeout(rem).await
    }

    async fn read_reply_deadline(&mut self, deadline: tokio::time::Instant) -> Result<RespValue> {
        let rem = Self::remaining_until(deadline, "read reply")?;
        self.read_reply_timeout(rem).await
    }

    /// Checks whether an idle pooled connection is still clean and open (no buffered desync bytes,
    /// no peer EOF, and no pending socket error).
    fn is_healthy_for_reuse(&self) -> bool {
        match self {
            Self::Plain(r) => {
                if !r.buffer().is_empty() {
                    return false;
                }
                let tcp = r.get_ref();
                if !matches!(tcp.take_error(), Ok(None)) {
                    return false;
                }
                let mut probe = [0u8; 1];
                matches!(
                    tcp.try_read(&mut probe),
                    Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock
                )
            }
            Self::Tls(r) => {
                if !r.buffer().is_empty() {
                    return false;
                }
                let (tcp, _) = r.get_ref().get_ref();
                matches!(tcp.take_error(), Ok(None))
            }
        }
    }
}

pub(crate) fn is_redis_stale_conn_error(err: &anyhow::Error) -> bool {
    for cause in err.chain() {
        if let Some(io_err) = cause.downcast_ref::<std::io::Error>() {
            if matches!(
                io_err.kind(),
                std::io::ErrorKind::UnexpectedEof
                    | std::io::ErrorKind::BrokenPipe
                    | std::io::ErrorKind::ConnectionReset
                    | std::io::ErrorKind::ConnectionAborted
            ) {
                return true;
            }
        }
    }
    let msg = err.to_string().to_ascii_lowercase();
    msg.contains("unexpected eof")
        || msg.contains("broken pipe")
        || msg.contains("connection reset")
        || msg.contains("connection aborted")
}

/// Whitelist of deterministic per-row Redis data/type errors eligible for dirty-row isolation
/// when `isolate_dirty = true`. ALL other errors (`ERR ...`, `MOVED`, `ASK`, `CLUSTERDOWN`,
/// `OOM`, `READONLY`, `NOAUTH`, `NOPERM`, `LOADING`, `BUSY`, `TRYAGAIN`, etc.) return `false`
/// so infrastructure/auth/cluster/command errors ALWAYS fail loudly and never drop healthy rows.
pub fn is_redis_deterministic_dirty_error(err_msg: &str) -> bool {
    let trimmed = err_msg.trim();
    let first_token = trimmed
        .split_whitespace()
        .next()
        .unwrap_or("")
        .to_ascii_uppercase();
    if first_token == "WRONGTYPE" {
        return true;
    }
    if first_token == "ERR" {
        let lower = trimmed.to_ascii_lowercase();
        return lower.contains("value is not an integer or out of range")
            || lower.contains("value is not a valid float")
            || lower.contains("hash value is not an integer")
            || lower.contains("hash value is not a float")
            || lower.contains("bit offset is not an integer or out of range")
            || lower.contains("string exceeds maximum allowed size");
    }
    false
}

fn encode_resp_cmd(args: &[&[u8]]) -> Vec<u8> {
    let mut out = Vec::with_capacity(args.len() * 16 + 16);
    out.extend_from_slice(format!("*{}\r\n", args.len()).as_bytes());
    for a in args {
        out.extend_from_slice(format!("${}\r\n", a.len()).as_bytes());
        out.extend_from_slice(a);
        out.extend_from_slice(b"\r\n");
    }
    out
}

/// Validates Redis target `data_structure` strictly against supported types (`string`, `hash`, `set`).
pub fn validate_redis_structure(raw: &str) -> Result<&'static str> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "" | "string" => Ok("string"),
        "hash" => Ok("hash"),
        "set" => Ok("set"),
        other => Err(anyhow!(
            "FATAL_POLICY_ERROR: Redis 目标数据结构不支持 '{}'，当前仅支持 string / hash / set",
            other
        )),
    }
}

fn find_next_redis_placeholder(s: &str) -> Option<(usize, usize)> {
    let bytes = s.as_bytes();
    for i in 0..bytes.len() {
        if bytes[i] == b'$' && i + 1 < bytes.len() && bytes[i + 1] == b'{' {
            return Some((i, 2));
        }
        if bytes[i] == b'{' {
            return Some((i, 1));
        }
    }
    None
}

fn resolve_redis_use_tls(ds: &DataSourceSpec) -> bool {
    match ds.protocol.as_deref().map(str::trim) {
        Some(p) if p.eq_ignore_ascii_case("rediss") || p.eq_ignore_ascii_case("tls") => true,
        Some(p) if p.eq_ignore_ascii_case("redis") || p.eq_ignore_ascii_case("tcp") => false,
        _ => ds.verify_ssl,
    }
}

/// Renders key template such as `user:tag:${user_id}` or `{table}:{id}` using a single-pass scanner
/// (case-insensitive column lookup; `${table}` / `{table}` falls back to `prefix`; immune to secondary
/// template injection when field values contain `${` or `{`).
/// Fails explicitly if any placeholder is missing/NULL or the rendered key is empty
/// so rows never silently collapse onto the same unresolved literal key.
pub fn render_redis_key(
    template: &str,
    row: &RowRecord,
    pks: &[String],
    prefix: &str,
) -> Result<String> {
    let tpl = template.trim();
    if !tpl.is_empty() && find_next_redis_placeholder(tpl).is_some() {
        let mut out = String::with_capacity(tpl.len() + 16);
        let mut rest = tpl;
        while let Some((open, prefix_len)) = find_next_redis_placeholder(rest) {
            out.push_str(&rest[..open]);
            let after_open = &rest[open + prefix_len..];
            let Some(close) = after_open.find('}') else {
                return Err(anyhow!(
                    "Redis key_template '{}' 包含未闭合的占位符",
                    tpl
                ));
            };
            let col_name = after_open[..close].trim();
            if col_name.is_empty() {
                return Err(anyhow!("Redis key_template '{}' 包含空占位符 ${{}}", tpl));
            }
            let rep = if let Some(val) = row.get_path(col_name) {
                val.to_display_string().filter(|s| !s.is_empty()).ok_or_else(|| {
                    anyhow!(
                        "Redis key_template '{}' 引用的字段 '{}' 为 NULL 或空字符串",
                        tpl,
                        col_name
                    )
                })?
            } else if col_name.eq_ignore_ascii_case("table") && !prefix.trim().is_empty() {
                prefix.trim().to_string()
            } else {
                return Err(anyhow!(
                    "Redis key_template '{}' 引用了行中缺失的列 '{}'",
                    tpl,
                    col_name
                ));
            };
            out.push_str(&rep);
            rest = &after_open[close + 1..];
        }
        out.push_str(rest);
        if out.trim().is_empty() {
            return Err(anyhow!("Redis key_template '{}' 渲染结果为空", tpl));
        }
        return Ok(out);
    }
    let id_part: String = if !pks.is_empty() {
        let mut parts = Vec::with_capacity(pks.len());
        for pk in pks {
            let Some(v) = row
                .get_path(pk)
                .and_then(|v| v.to_display_string())
                .filter(|s| !s.is_empty())
            else {
                return Err(anyhow!("Redis 目标主键列 '{}' 为 NULL 或空，无法构造唯一 Key", pk));
            };
            parts.push(v);
        }
        if parts.len() == 1 {
            parts.into_iter().next().unwrap()
        } else {
            // Escape '%' then ':' so composite PKs like ("a:b", "c") vs ("a", "b:c") never collide.
            parts
                .into_iter()
                .map(|p| p.replace('%', "%25").replace(':', "%3A"))
                .collect::<Vec<_>>()
                .join(":")
        }
    } else {
        row.values
            .first()
            .and_then(|v| v.to_display_string())
            .filter(|s| !s.is_empty())
            .ok_or_else(|| anyhow!("Redis 目标行首列为空，无法构造 Key（请配置 key_template 或主键）"))?
    };
    let eff_prefix = if !tpl.is_empty() { tpl } else { prefix };
    if eff_prefix.is_empty() {
        Ok(id_part)
    } else if eff_prefix.ends_with(':') {
        Ok(format!("{}{}", eff_prefix, id_part))
    } else {
        Ok(format!("{}:{}", eff_prefix, id_part))
    }
}

/// Pure-Rust pipelined Redis Sink connector supporting String/Hash/Set, Key templates, TTL, TLS, and pooled connections.
#[derive(Clone)]
pub struct RedisConnector {
    ds: DataSourceSpec,
    connect_timeout: Duration,
    timeout: Duration,
    conn_pool: Arc<Mutex<Vec<(u32, tokio::time::Instant, RedisStream)>>>,
}

impl RedisConnector {
    pub fn new(ds: &DataSourceSpec, adv: &EffectiveAdvancedParams) -> Result<Self> {
        let connect_timeout_secs = adv.connect_timeout_secs.clamp(3, 60);
        let io_timeout_secs = ds
            .extra_config
            .get("timeout_secs")
            .and_then(|v| {
                v.as_u64()
                    .or_else(|| v.as_str().and_then(|s| s.trim().parse::<u64>().ok()))
            })
            .map(|v| v.clamp(3, 120))
            .unwrap_or_else(|| connect_timeout_secs.clamp(15, 30));
        Ok(Self {
            ds: ds.clone(),
            connect_timeout: Duration::from_secs(connect_timeout_secs),
            timeout: Duration::from_secs(io_timeout_secs),
            conn_pool: Arc::new(Mutex::new(Vec::new())),
        })
    }

    fn effective_port(&self) -> u16 {
        if self.ds.port > 0 {
            self.ds.port
        } else {
            6379
        }
    }

    async fn take_or_connect(&self, db_index: u32) -> Result<(RedisStream, bool)> {
        loop {
            let candidate = {
                let mut guard = self.conn_pool.lock().await;
                guard
                    .iter()
                    .rposition(|(db, _, _)| *db == db_index)
                    .map(|idx| {
                        let (_, ts, stream) = guard.swap_remove(idx);
                        (ts, stream)
                    })
            };
            let Some((returned_at, stream)) = candidate else {
                break;
            };
            if returned_at.elapsed() <= REDIS_CONN_POOL_IDLE_TTL && stream.is_healthy_for_reuse() {
                return Ok((stream, true));
            }
        }
        Ok((self.connect(db_index).await?, false))
    }

    async fn return_conn(&self, db_index: u32, stream: RedisStream) {
        if !stream.is_healthy_for_reuse() {
            return;
        }
        let mut guard = self.conn_pool.lock().await;
        guard.retain(|(_, ts, _)| ts.elapsed() <= REDIS_CONN_POOL_IDLE_TTL);
        if guard.len() < REDIS_CONN_POOL_MAX {
            guard.push((db_index, tokio::time::Instant::now(), stream));
        }
    }

    fn db_index(&self, res: Option<&ResourceId>) -> u32 {
        if let Some(r) = res {
            if let Ok(n) = r.namespace.trim().parse::<u32>() {
                return n;
            }
        }
        if let Some(v) = self.ds.extra_config.get("db") {
            if let Some(n) = v.as_u64() {
                return n as u32;
            }
            if let Some(s) = v.as_str() {
                if let Ok(n) = s.trim().parse::<u32>() {
                    return n;
                }
            }
        }
        self.ds.database.trim().parse::<u32>().unwrap_or(0)
    }

    async fn connect(&self, db_index: u32) -> Result<RedisStream> {
        let addr = format_host_port(&self.ds.host, self.effective_port());
        let tcp = tokio::time::timeout(self.connect_timeout, TcpStream::connect(&addr))
            .await
            .map_err(|_| anyhow!("Redis connect timed out: {}", addr))?
            .with_context(|| format!("Redis connect failed: {}", addr))?;
        let _ = tcp.set_nodelay(true);

        let use_tls = resolve_redis_use_tls(&self.ds);
        let mut stream = if use_tls {
            #[allow(deprecated)] // Workspace Cargo.toml explicitly enables rustls `ring`.
            let provider = rustls::crypto::CryptoProvider::get_default()
                .cloned()
                .unwrap_or_else(|| Arc::new(rustls::crypto::ring::default_provider()));
            let builder = rustls::ClientConfig::builder_with_provider(provider)
                .with_safe_default_protocol_versions()
                .map_err(|e| anyhow!("Redis TLS config error: {}", e))?;
            let cfg = if self.ds.verify_ssl {
                let mut roots = rustls::RootCertStore::empty();
                roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
                builder
                    .with_root_certificates(roots)
                    .with_no_client_auth()
            } else {
                builder
                    .dangerous()
                    .with_custom_certificate_verifier(Arc::new(NoCertVerifier))
                    .with_no_client_auth()
            };
            let conn = TlsConnector::from(Arc::new(cfg));
            let sni_host = self
                .ds
                .host
                .trim()
                .trim_start_matches('[')
                .trim_end_matches(']')
                .to_string();
            let sni = ServerName::try_from(sni_host)
                .map_err(|_| anyhow!("invalid Redis TLS host: {}", self.ds.host))?;
            let tls = tokio::time::timeout(self.connect_timeout, conn.connect(sni, tcp))
                .await
                .map_err(|_| anyhow!("Redis TLS handshake timed out: {}", addr))?
                .with_context(|| format!("Redis TLS handshake failed: {}", addr))?;
            RedisStream::Tls(Box::new(BufReader::new(tls)))
        } else {
            RedisStream::Plain(BufReader::new(tcp))
        };

        if !self.ds.password.is_empty() || !self.ds.username.trim().is_empty() {
            let cmd = if !self.ds.username.trim().is_empty() {
                encode_resp_cmd(&[
                    b"AUTH",
                    self.ds.username.trim().as_bytes(),
                    self.ds.password.as_bytes(),
                ])
            } else {
                encode_resp_cmd(&[b"AUTH", self.ds.password.as_bytes()])
            };
            stream.write_all_timeout(&cmd, self.timeout).await?;
            stream.flush_timeout(self.timeout).await?;
            if let RespValue::Error(err) = stream.read_reply_timeout(self.timeout).await? {
                return Err(anyhow!("Redis AUTH failed: {}", err));
            }
        }
        if db_index > 0 {
            let db_s = db_index.to_string();
            let cmd = encode_resp_cmd(&[b"SELECT", db_s.as_bytes()]);
            stream.write_all_timeout(&cmd, self.timeout).await?;
            stream.flush_timeout(self.timeout).await?;
            if let RespValue::Error(err) = stream.read_reply_timeout(self.timeout).await? {
                return Err(anyhow!("Redis SELECT {} failed: {}", db_index, err));
            }
        }
        Ok(stream)
    }
}

/// Extracts and validates the Redis SET member value from `row`.
/// Uses explicit `member_column` first; otherwise prefers `member`/`value` or a non-key column,
/// and strictly rejects NULL / empty values so SADD/SREM never operate on unintended columns.
pub fn resolve_redis_set_member(
    row: &RowRecord,
    member_column: Option<&str>,
    pks: &[String],
    key_template: &str,
) -> Result<String> {
    if let Some(col) = member_column.map(str::trim).filter(|s| !s.is_empty()) {
        let val = row.get_path(col).ok_or_else(|| {
            anyhow!("Redis SET 配置的 member_column '{}' 在行中不存在", col)
        })?;
        return val
            .to_display_string()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| anyhow!("Redis SET member_column '{}' 为 NULL 或空字符串", col));
    }
    // Prefer standard `member` or `value` column when present
    for preferred in ["member", "value"] {
        if let Some(val) = row.get_path(preferred) {
            return val
                .to_display_string()
                .filter(|s| !s.is_empty())
                .ok_or_else(|| anyhow!("Redis SET 列 '{}' 为 NULL 或空字符串", preferred));
        }
    }
    // Otherwise pick the first column not used as PK or key_template placeholder (both `${col}` and `{col}`)
    let mut tpl_cols: Vec<String> = Vec::new();
    let mut rest = key_template;
    while let Some((open, prefix_len)) = find_next_redis_placeholder(rest) {
        let after_open = &rest[open + prefix_len..];
        let Some(close) = after_open.find('}') else {
            break;
        };
        let col_name = after_open[..close].trim();
        if !col_name.is_empty() {
            tpl_cols.push(col_name.to_ascii_lowercase());
        }
        rest = &after_open[close + 1..];
    }
    for (c, v) in row.columns.iter().zip(row.values.iter()) {
        let is_pk = pks.iter().any(|pk| pk.eq_ignore_ascii_case(c));
        let in_tpl = tpl_cols.iter().any(|t| t.eq_ignore_ascii_case(c));
        if !is_pk && !in_tpl {
            return v
                .to_display_string()
                .filter(|s| !s.is_empty())
                .ok_or_else(|| anyhow!("Redis SET member 列 '{}' 为 NULL 或空字符串", c));
        }
    }
    Err(anyhow!(
        "Redis SET 未配置 member_column 且无法确定非主键 member 列，请显式配置 extra_config.member_column"
    ))
}

#[async_trait]
impl CatalogClient for RedisConnector {
    async fn ping(&self) -> Result<()> {
        let db = self.db_index(None);
        let (mut s, mut from_pool) = self.take_or_connect(db).await?;
        loop {
            let ping_res: Result<RespValue> = async {
                s.write_all_timeout(&encode_resp_cmd(&[b"PING"]), self.timeout)
                    .await?;
                s.flush_timeout(self.timeout).await?;
                s.read_reply_timeout(self.timeout).await
            }
            .await;
            match ping_res {
                Ok(RespValue::Simple(v)) if v.eq_ignore_ascii_case("PONG") => {
                    self.return_conn(db, s).await;
                    return Ok(());
                }
                Ok(RespValue::Error(e)) => return Err(anyhow!("Redis PING failed: {}", e)),
                Ok(other) => return Err(anyhow!("Unexpected Redis PING reply: {:?}", other)),
                Err(e) if from_pool && is_redis_stale_conn_error(&e) => {
                    s = self.connect(db).await?;
                    from_pool = false;
                }
                Err(e) => return Err(e),
            }
        }
    }

    async fn list_namespaces(&self) -> Result<Vec<String>> {
        Ok(vec![self.db_index(None).to_string()])
    }

    async fn list_resources(&self, _namespace: &str) -> Result<Vec<String>> {
        Ok(Vec::new())
    }

    async fn introspect_schema(&self, resource: &ResourceId) -> Result<TableSchema> {
        Ok(TableSchema {
            database: resource.namespace.clone(),
            table: resource.name.clone(),
            columns: Vec::new(),
            primary_keys: Vec::new(),
            unique_keys: Vec::new(),
            comment: None,
            table_model: Some("REDIS".to_string()),
        })
    }
}

#[async_trait]
impl BatchSink for RedisConnector {
    async fn write_batch(
        &self,
        resource: &ResourceId,
        events: &[(DmlOp, RowRecord)],
        mode: WriteMode,
        target_schema: Option<&TableSchema>,
        isolate_dirty: bool,
    ) -> Result<SinkWriteOutcome> {
        if events.is_empty() {
            return Ok(SinkWriteOutcome::default());
        }
        let raw_structure = self
            .ds
            .extra_config
            .get("data_structure")
            .and_then(|v| v.as_str())
            .unwrap_or("string");
        let structure = validate_redis_structure(raw_structure)?;
        let key_tpl = self
            .ds
            .extra_config
            .get("key_template")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        let member_col = self
            .ds
            .extra_config
            .get("member_column")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        let ttl_secs = parse_redis_ttl_secs(&self.ds.extra_config);
        let pks: Vec<String> = target_schema
            .map(|s| s.primary_keys.clone())
            .unwrap_or_default();

        let db_idx = self.db_index(Some(resource));
        let (mut stream, mut from_pool) = self.take_or_connect(db_idx).await?;
        let timeout = self.timeout;
        let mut written = 0u64;
        let mut bytes_written = 0u64;
        let mut dirty_rows: Vec<(RowRecord, String)> = Vec::new();

        let mut pipe_buf = Vec::with_capacity(REDIS_PIPELINE_MAX_BYTES.min(64 * 1024));
        // (event_idx, cmd_count, optional_ttl_key_on_success)
        let mut dispatched_rows: Vec<(usize, usize, Option<String>)> = Vec::new();
        // Per-key pending op kind in current pipeline:
        // 1 = Set SADD (coalescible), 2 = Set SREM (coalescible), 3 = non-coalescible (hash/string/DEL).
        let mut seen_key_ops: std::collections::HashMap<String, u8> =
            std::collections::HashMap::new();
        let mut pipe_cmd_cnt: usize = 0;

        #[allow(clippy::too_many_arguments)]
        async fn flush_pipeline(
            connector: &RedisConnector,
            db_idx: u32,
            stream: &mut RedisStream,
            from_pool: &mut bool,
            timeout: Duration,
            events: &[(DmlOp, RowRecord)],
            pipe_buf: &mut Vec<u8>,
            dispatched_rows: &mut Vec<(usize, usize, Option<String>)>,
            pipe_cmd_cnt: &mut usize,
            ttl_secs: u64,
            isolate_dirty: bool,
            written: &mut u64,
            bytes_written: &mut u64,
            dirty_rows: &mut Vec<(RowRecord, String)>,
        ) -> Result<()> {
            if dispatched_rows.is_empty() {
                pipe_buf.clear();
                *pipe_cmd_cnt = 0;
                return Ok(());
            }
            // R-1 + R-3: Use a single deadline for the entire pipeline flush; if the very first
            // I/O on a pooled socket fails with EOF/BrokenPipe/reset, transparently reconnect once.
            let (mut first_reply, deadline) = loop {
                let deadline = tokio::time::Instant::now() + timeout;
                let first_io: Result<RespValue> = async {
                    stream.write_all_deadline(pipe_buf, deadline).await?;
                    stream.flush_deadline(deadline).await?;
                    stream.read_reply_deadline(deadline).await
                }
                .await;
                match first_io {
                    Ok(reply) => {
                        *from_pool = false;
                        break (Some(reply), deadline);
                    }
                    Err(e) if *from_pool && is_redis_stale_conn_error(&e) => {
                        *stream = connector.connect(db_idx).await?;
                        *from_pool = false;
                    }
                    Err(e) => return Err(e),
                }
            };

            *bytes_written += pipe_buf.len() as u64;
            pipe_buf.clear();
            *pipe_cmd_cnt = 0;

            let mut succeeded_ttl_keys: Vec<String> = Vec::new();
            let mut seen_ttl_keys: HashSet<String> = HashSet::new();
            for (orig_idx, cmd_cnt, ttl_key) in dispatched_rows.drain(..) {
                let mut row_err: Option<String> = None;
                for _ in 0..cmd_cnt {
                    let reply = match first_reply.take() {
                        Some(r) => r,
                        None => stream.read_reply_deadline(deadline).await?,
                    };
                    if let RespValue::Error(e) = reply {
                        if !is_redis_deterministic_dirty_error(&e) {
                            return Err(anyhow!(
                                "Redis infrastructure/command error (not isolating as dirty row): {}",
                                e
                            ));
                        }
                        row_err = Some(e);
                    }
                }
                if let Some(err_msg) = row_err {
                    if !isolate_dirty {
                        return Err(anyhow!("Redis pipeline write error: {}", err_msg));
                    }
                    dirty_rows.push((events[orig_idx].1.clone(), err_msg));
                } else {
                    *written += 1;
                    if ttl_secs > 0 {
                        if let Some(k) = ttl_key {
                            if seen_ttl_keys.insert(k.clone()) {
                                succeeded_ttl_keys.push(k);
                            }
                        }
                    }
                }
            }

            // Send pipelined EXPIRE ONLY for keys whose HSET/SADD succeeded so a WRONGTYPE failure
            // never attaches an expiration to an unrelated existing Redis key!
            if ttl_secs > 0 && !succeeded_ttl_keys.is_empty() {
                let ttl_s = ttl_secs.to_string();
                let mut ttl_buf = Vec::with_capacity(succeeded_ttl_keys.len() * 32);
                for key in &succeeded_ttl_keys {
                    ttl_buf.extend_from_slice(&encode_resp_cmd(&[
                        b"EXPIRE",
                        key.as_bytes(),
                        ttl_s.as_bytes(),
                    ]));
                }
                *bytes_written += ttl_buf.len() as u64;
                stream.write_all_deadline(&ttl_buf, deadline).await?;
                stream.flush_deadline(deadline).await?;
                for _ in 0..succeeded_ttl_keys.len() {
                    if let RespValue::Error(e) = stream.read_reply_deadline(deadline).await? {
                        return Err(anyhow!("Redis EXPIRE error: {}", e));
                    }
                }
            }
            Ok(())
        }

        for (orig_idx, (op, row)) in events.iter().enumerate() {
            if *op == DmlOp::Delete && mode == WriteMode::Append {
                continue;
            }
            let key = match render_redis_key(&key_tpl, row, &pks, &resource.name) {
                Ok(k) => k,
                Err(e) => {
                    if !isolate_dirty {
                        return Err(e);
                    }
                    dirty_rows.push((row.clone(), e.to_string()));
                    continue;
                }
            };

            let mut row_buf: Vec<u8> = Vec::new();
            let mut row_cmds: usize = 0;
            let mut row_ttl_key: Option<String> = None;

            if *op == DmlOp::Delete {
                if structure == "set" {
                    match resolve_redis_set_member(row, member_col.as_deref(), &pks, &key_tpl) {
                        Ok(m) => {
                            row_buf.extend_from_slice(&encode_resp_cmd(&[
                                b"SREM",
                                key.as_bytes(),
                                m.as_bytes(),
                            ]));
                            row_cmds = 1;
                        }
                        Err(e) => {
                            if !isolate_dirty {
                                return Err(e);
                            }
                            dirty_rows.push((row.clone(), e.to_string()));
                            continue;
                        }
                    }
                } else {
                    row_buf.extend_from_slice(&encode_resp_cmd(&[b"DEL", key.as_bytes()]));
                    row_cmds = 1;
                }
            } else {
                match structure {
                    "hash" => {
                        let mut non_null_fields: Vec<(&str, String)> = Vec::new();
                        let mut null_fields: Vec<&str> = Vec::new();
                        for (c, v) in row.columns.iter().zip(row.values.iter()) {
                            if v.is_null() {
                                null_fields.push(c.as_str());
                            } else {
                                non_null_fields
                                    .push((c.as_str(), v.to_display_string().unwrap_or_default()));
                            }
                        }
                        if non_null_fields.is_empty() && null_fields.is_empty() {
                            // Never issue an illegal bare `HSET <key>` with zero fields
                            continue;
                        }
                        if !non_null_fields.is_empty() {
                            let mut owned_args: Vec<Vec<u8>> =
                                Vec::with_capacity(2 + non_null_fields.len() * 2);
                            owned_args.push(b"HSET".to_vec());
                            owned_args.push(key.as_bytes().to_vec());
                            for (c, val_str) in &non_null_fields {
                                owned_args.push(c.as_bytes().to_vec());
                                owned_args.push(val_str.as_bytes().to_vec());
                            }
                            let refs: Vec<&[u8]> =
                                owned_args.iter().map(|v| v.as_slice()).collect();
                            row_buf.extend_from_slice(&encode_resp_cmd(&refs));
                            row_cmds += 1;
                        }
                        if !null_fields.is_empty() {
                            let mut hdel_args: Vec<&[u8]> =
                                Vec::with_capacity(2 + null_fields.len());
                            hdel_args.push(b"HDEL");
                            hdel_args.push(key.as_bytes());
                            for c in &null_fields {
                                hdel_args.push(c.as_bytes());
                            }
                            row_buf.extend_from_slice(&encode_resp_cmd(&hdel_args));
                            row_cmds += 1;
                        }
                        if ttl_secs > 0 && !non_null_fields.is_empty() {
                            row_ttl_key = Some(key.clone());
                        }
                    }
                    "set" => {
                        let member = match resolve_redis_set_member(
                            row,
                            member_col.as_deref(),
                            &pks,
                            &key_tpl,
                        ) {
                            Ok(m) => m,
                            Err(e) => {
                                if !isolate_dirty {
                                    return Err(e);
                                }
                                dirty_rows.push((row.clone(), e.to_string()));
                                continue;
                            }
                        };
                        row_buf.extend_from_slice(&encode_resp_cmd(&[
                            b"SADD",
                            key.as_bytes(),
                            member.as_bytes(),
                        ]));
                        row_cmds += 1;
                        if ttl_secs > 0 {
                            row_ttl_key = Some(key.clone());
                        }
                    }
                    "string" => {
                        let mut obj = Map::with_capacity(row.columns.len());
                        for (c, v) in row.columns.iter().zip(row.values.iter()) {
                            obj.insert(c.clone(), v.to_json_value());
                        }
                        let payload = serde_json::to_vec(&JsonValue::Object(obj))?;
                        if ttl_secs > 0 {
                            let ttl_s = ttl_secs.to_string();
                            row_buf.extend_from_slice(&encode_resp_cmd(&[
                                b"SETEX",
                                key.as_bytes(),
                                ttl_s.as_bytes(),
                                &payload,
                            ]));
                        } else {
                            row_buf.extend_from_slice(&encode_resp_cmd(&[
                                b"SET",
                                key.as_bytes(),
                                &payload,
                            ]));
                        }
                        row_cmds = 1;
                    }
                    _ => unreachable!(),
                }
            }

            if row_cmds == 0 {
                continue;
            }
            let row_op_tag: u8 = if structure == "set" {
                if *op == DmlOp::Delete { 2 } else { 1 }
            } else {
                3
            };
            let key_conflicts = seen_key_ops
                .get(&key)
                .is_some_and(|&prev| prev == 3 || prev != row_op_tag);
            if !dispatched_rows.is_empty()
                && (key_conflicts
                    || pipe_buf.len() + row_buf.len() > REDIS_PIPELINE_MAX_BYTES
                    || pipe_cmd_cnt + row_cmds > REDIS_PIPELINE_MAX_CMDS)
            {
                flush_pipeline(
                    self,
                    db_idx,
                    &mut stream,
                    &mut from_pool,
                    timeout,
                    events,
                    &mut pipe_buf,
                    &mut dispatched_rows,
                    &mut pipe_cmd_cnt,
                    ttl_secs,
                    isolate_dirty,
                    &mut written,
                    &mut bytes_written,
                    &mut dirty_rows,
                )
                .await?;
                seen_key_ops.clear();
            }
            seen_key_ops.insert(key, row_op_tag);
            pipe_buf.extend_from_slice(&row_buf);
            dispatched_rows.push((orig_idx, row_cmds, row_ttl_key));
            pipe_cmd_cnt += row_cmds;
        }

        flush_pipeline(
            self,
            db_idx,
            &mut stream,
            &mut from_pool,
            timeout,
            events,
            &mut pipe_buf,
            &mut dispatched_rows,
            &mut pipe_cmd_cnt,
            ttl_secs,
            isolate_dirty,
            &mut written,
            &mut bytes_written,
            &mut dirty_rows,
        )
        .await?;

        // Return healthy stream to bounded pool; errored/timed-out streams were already dropped on early `?`.
        self.return_conn(db_idx, stream).await;

        Ok(SinkWriteOutcome {
            written_rows: written,
            bytes_written,
            filtered_rows: 0,
            dirty_rows,
            extra_error_url: None,
        })
    }
}

pub struct RedisConnectorFactory;

impl ConnectorFactory for RedisConnectorFactory {
    fn engine_type(&self) -> EngineType {
        EngineType::Redis
    }

    fn capabilities(&self) -> ConnectorCapabilities {
        ConnectorCapabilities {
            batch_source: false,
            batch_sink: true,
            streaming_source: false,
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
        Ok(Arc::new(RedisConnector::new(ds, adv)?))
    }

    fn create_batch_sink(
        &self,
        ds: &DataSourceSpec,
        adv: &EffectiveAdvancedParams,
    ) -> Result<Arc<dyn BatchSink>> {
        Ok(Arc::new(RedisConnector::new(ds, adv)?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;
    use tokio::net::TcpListener;
    use rustcdc_protocol::CellValue;

    #[tokio::test]
    async fn redis_pipeline_ping_hash_ttl_and_delete_work_end_to_end() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let received_cmds: Arc<tokio::sync::Mutex<Vec<String>>> =
            Arc::new(tokio::sync::Mutex::new(Vec::new()));
        let recv_srv = received_cmds.clone();

        tokio::spawn(async move {
            loop {
                let Ok((sock, _)) = listener.accept().await else {
                    break;
                };
                let store = recv_srv.clone();
                tokio::spawn(async move {
                    let mut r = BufReader::new(sock);
                    loop {
                        let mut line = String::new();
                        if r.read_line(&mut line).await.unwrap_or(0) == 0 {
                            break;
                        }
                        if !line.starts_with('*') {
                            break;
                        }
                        let argc: usize = line[1..].trim().parse().unwrap_or(0);
                        let mut args = Vec::with_capacity(argc);
                        for _ in 0..argc {
                            let mut hdr = String::new();
                            if r.read_line(&mut hdr).await.unwrap_or(0) == 0 {
                                return;
                            }
                            let blen: usize = hdr[1..].trim().parse().unwrap_or(0);
                            let mut b = vec![0u8; blen + 2];
                            if r.read_exact(&mut b).await.is_err() {
                                return;
                            }
                            b.truncate(blen);
                            args.push(String::from_utf8_lossy(&b).to_string());
                        }
                        let cmd = args.first().map(|s| s.to_ascii_uppercase()).unwrap_or_default();
                        store.lock().await.push(args.join(" "));
                        let reply = match cmd.as_str() {
                            "PING" => "+PONG\r\n",
                            "HSET" | "EXPIRE" | "DEL" => ":1\r\n",
                            _ => "+OK\r\n",
                        };
                        if r.get_mut().write_all(reply.as_bytes()).await.is_err() {
                            break;
                        }
                    }
                });
            }
        });

        let mut extra = BTreeMap::new();
        extra.insert("data_structure".into(), serde_json::json!("hash"));
        extra.insert("key_template".into(), serde_json::json!("user:tag:${uid}"));
        extra.insert("ttl_secs".into(), serde_json::json!(3600));
        let ds = DataSourceSpec {
            id: 4,
            name: "redis_mock".into(),
            engine_type: EngineType::Redis,
            protocol: Some("redis".into()),
            host: "127.0.0.1".into(),
            port,
            http_port: None,
            username: String::new(),
            password: "pw".into(),
            database: "2".into(),
            verify_ssl: false,
            extra_config: extra,
        };
        let conn = RedisConnector::new(&ds, &EffectiveAdvancedParams::default()).unwrap();
        conn.ping().await.unwrap();

        let res = ResourceId::new("2", "user:tag");
        let events = vec![
            (
                DmlOp::Insert,
                RowRecord {
                    columns: vec!["uid".into(), "level".into()],
                    values: vec![CellValue::Int(77), CellValue::String("vip".into())],
                },
            ),
            (
                DmlOp::Delete,
                RowRecord {
                    columns: vec!["uid".into()],
                    values: vec![CellValue::Int(88)],
                },
            ),
        ];
        let out = conn
            .write_batch(&res, &events, WriteMode::Upsert, None, false)
            .await
            .unwrap();
        assert_eq!(out.written_rows, 2);

        let cmds = received_cmds.lock().await;
        assert!(cmds.iter().any(|c| c == "HSET user:tag:77 uid 77 level vip"));
        assert!(cmds.iter().any(|c| c == "EXPIRE user:tag:77 3600"));
        assert!(cmds.iter().any(|c| c == "DEL user:tag:88"));
    }

    #[tokio::test]
    async fn redis_validates_structure_key_template_and_uses_srem_for_set_deletes() {
        assert_eq!(validate_redis_structure("string").unwrap(), "string");
        assert_eq!(validate_redis_structure("hash").unwrap(), "hash");
        assert_eq!(validate_redis_structure("set").unwrap(), "set");
        assert!(validate_redis_structure("zset").is_err());

        let row = RowRecord {
            columns: vec!["uid".into()],
            values: vec![CellValue::Int(10)],
        };
        assert!(render_redis_key("u:${missing}", &row, &[], "p").is_err());
        let null_row = RowRecord {
            columns: vec!["uid".into()],
            values: vec![CellValue::Null],
        };
        assert!(render_redis_key("", &null_row, &["uid".into()], "p").is_err());

        // Mock RESP server verifying SET delete emits SREM instead of DEL
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let received_cmds: Arc<tokio::sync::Mutex<Vec<String>>> =
            Arc::new(tokio::sync::Mutex::new(Vec::new()));
        let recv_srv = received_cmds.clone();
        tokio::spawn(async move {
            let Ok((sock, _)) = listener.accept().await else {
                return;
            };
            let mut r = BufReader::new(sock);
            loop {
                let mut line = String::new();
                if r.read_line(&mut line).await.unwrap_or(0) == 0 {
                    break;
                }
                if !line.starts_with('*') {
                    break;
                }
                let argc: usize = line[1..].trim().parse().unwrap_or(0);
                let mut args = Vec::with_capacity(argc);
                for _ in 0..argc {
                    let mut hdr = String::new();
                    if r.read_line(&mut hdr).await.unwrap_or(0) == 0 {
                        return;
                    }
                    let blen: usize = hdr[1..].trim().parse().unwrap_or(0);
                    let mut b = vec![0u8; blen + 2];
                    if r.read_exact(&mut b).await.is_err() {
                        return;
                    }
                    b.truncate(blen);
                    args.push(String::from_utf8_lossy(&b).to_string());
                }
                recv_srv.lock().await.push(args.join(" "));
                if r.get_mut().write_all(b":1\r\n").await.is_err() {
                    break;
                }
            }
        });

        let mut extra = BTreeMap::new();
        extra.insert("data_structure".into(), serde_json::json!("set"));
        extra.insert("key_template".into(), serde_json::json!("grp:${gid}"));
        let ds = DataSourceSpec {
            id: 41,
            name: "redis_set_mock".into(),
            engine_type: EngineType::Redis,
            protocol: Some("redis".into()),
            host: "127.0.0.1".into(),
            port,
            http_port: None,
            username: String::new(),
            password: String::new(),
            database: "0".into(),
            verify_ssl: false,
            extra_config: extra,
        };
        let conn = RedisConnector::new(&ds, &EffectiveAdvancedParams::default()).unwrap();
        let res = ResourceId::new("0", "grp");
        let events = vec![
            (
                DmlOp::Insert,
                RowRecord {
                    columns: vec!["gid".into(), "member".into()],
                    values: vec![CellValue::Int(5), CellValue::String("u100".into())],
                },
            ),
            (
                DmlOp::Delete,
                RowRecord {
                    columns: vec!["gid".into(), "member".into()],
                    values: vec![CellValue::Int(5), CellValue::String("u100".into())],
                },
            ),
        ];
        let out = conn
            .write_batch(&res, &events, WriteMode::Upsert, None, false)
            .await
            .unwrap();
        assert_eq!(out.written_rows, 2);

        let cmds = received_cmds.lock().await;
        assert!(cmds.iter().any(|c| c == "SADD grp:5 u100"));
        assert!(cmds.iter().any(|c| c == "SREM grp:5 u100"));
        assert!(!cmds.iter().any(|c| c.starts_with("DEL ")));
    }

    #[tokio::test]
    async fn resp_decoder_handles_non_ascii_bad_lengths_oversize_crlf_and_depth_without_panic() {
        // Non-ASCII first byte (Chinese UTF-8) must return Err, NOT panic on `&line[1..]`
        let mut cur = std::io::Cursor::new("中文错误帧\r\n".as_bytes());
        assert!(read_resp_value(&mut cur, 0).await.is_err());

        // Non-numeric bulk length must return Err (never silently treated as -1 causing desync!)
        let mut cur = std::io::Cursor::new(b"$abc\r\n".as_slice());
        assert!(read_resp_value(&mut cur, 0).await.is_err());

        // Oversized bulk frame (> 64MB) must return Err before allocating
        let mut cur = std::io::Cursor::new(b"$999999999\r\n".as_slice());
        assert!(read_resp_value(&mut cur, 0).await.is_err());

        // Missing CRLF after bulk payload must return Err
        let mut cur = std::io::Cursor::new(b"$3\r\nabcXX".as_slice());
        assert!(read_resp_value(&mut cur, 0).await.is_err());

        // Excessive recursion depth (> 16) must return Err
        let deep = "*1\r\n".repeat(20) + "+ok\r\n";
        let mut cur = std::io::Cursor::new(deep.as_bytes());
        assert!(read_resp_value(&mut cur, 0).await.is_err());

        // Valid bulk & null bulk decode accurately
        let mut cur = std::io::Cursor::new(b"$5\r\nhello\r\n$-1\r\n".as_slice());
        assert_eq!(
            read_resp_value(&mut cur, 0).await.unwrap(),
            RespValue::Bulk(Some(b"hello".to_vec()))
        );
        assert_eq!(
            read_resp_value(&mut cur, 0).await.unwrap(),
            RespValue::Bulk(None)
        );
    }

    #[test]
    fn redis_single_pass_key_render_member_column_and_infra_error_guard() {
        // Single-pass template scanner: value containing `${other}` is NOT re-substituted or rejected,
        // and column names are matched case-insensitively!
        let row = RowRecord {
            columns: vec!["user_id".into(), "tag".into()],
            values: vec![
                CellValue::String("${tag}".into()),
                CellValue::String("vip".into()),
            ],
        };
        let rendered = render_redis_key("u:${USER_ID}:t:${tag}", &row, &[], "p").unwrap();
        assert_eq!(rendered, "u:${tag}:t:vip");

        // Explicit member_column selects non-last column and rejects NULL member
        let set_row = RowRecord {
            columns: vec!["gid".into(), "tag_id".into(), "updated_at".into()],
            values: vec![
                CellValue::Int(1),
                CellValue::String("t42".into()),
                CellValue::String("2026-12-06".into()),
            ],
        };
        assert_eq!(
            resolve_redis_set_member(&set_row, Some("tag_id"), &["gid".into()], "g:${gid}")
                .unwrap(),
            "t42"
        );
        let null_set_row = RowRecord {
            columns: vec!["gid".into(), "tag_id".into()],
            values: vec![CellValue::Int(1), CellValue::Null],
        };
        assert!(
            resolve_redis_set_member(&null_set_row, Some("tag_id"), &["gid".into()], "g:${gid}")
                .is_err()
        );

        // Strict dirty-data whitelist: ONLY WRONGTYPE and explicit data-format errors are dirty;
        // ALL infrastructure/auth/cluster/generic ERR failures return false so rows are never dropped!
        assert!(is_redis_deterministic_dirty_error(
            "WRONGTYPE Operation against a key holding the wrong kind of value"
        ));
        assert!(is_redis_deterministic_dirty_error(
            "ERR string exceeds maximum allowed size (proto-max-bulk-len)"
        ));
        assert!(!is_redis_deterministic_dirty_error(
            "OOM command not allowed when used memory > 'maxmemory'"
        ));
        assert!(!is_redis_deterministic_dirty_error(
            "MOVED 3999 127.0.0.1:6381"
        ));
        assert!(!is_redis_deterministic_dirty_error(
            "READONLY You can't write against a read only replica"
        ));
        assert!(!is_redis_deterministic_dirty_error(
            "CLUSTERDOWN The cluster is down"
        ));
        assert!(!is_redis_deterministic_dirty_error(
            "NOAUTH Authentication required."
        ));
        assert!(!is_redis_deterministic_dirty_error(
            "NOPERM this user has no permissions to run the 'hset' command"
        ));
        assert!(!is_redis_deterministic_dirty_error(
            "ERR max number of clients reached"
        ));
        assert!(!is_redis_deterministic_dirty_error(
            "ERR unknown command 'FOO'"
        ));

        // resolve_redis_set_member trims whitespace inside `${ col }` placeholders
        let spaced_row = RowRecord {
            columns: vec!["gid".into(), "tag_code".into()],
            values: vec![CellValue::Int(1), CellValue::String("vip".into())],
        };
        assert_eq!(
            resolve_redis_set_member(&spaced_row, None, &[], "grp:${ gid }").unwrap(),
            "vip"
        );
    }

    #[tokio::test]
    async fn redis_hash_null_sends_hdel_append_skips_delete_and_oom_not_dirty() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let received_cmds: Arc<tokio::sync::Mutex<Vec<String>>> =
            Arc::new(tokio::sync::Mutex::new(Vec::new()));
        let return_oom = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let recv_srv = received_cmds.clone();
        let oom_srv = return_oom.clone();

        tokio::spawn(async move {
            loop {
                let Ok((sock, _)) = listener.accept().await else {
                    break;
                };
                let store = recv_srv.clone();
                let oom = oom_srv.clone();
                tokio::spawn(async move {
                    let mut r = BufReader::new(sock);
                    loop {
                        let mut line = String::new();
                        if r.read_line(&mut line).await.unwrap_or(0) == 0 {
                            break;
                        }
                        if !line.starts_with('*') {
                            break;
                        }
                        let argc: usize = line[1..].trim().parse().unwrap_or(0);
                        let mut args = Vec::with_capacity(argc);
                        for _ in 0..argc {
                            let mut hdr = String::new();
                            if r.read_line(&mut hdr).await.unwrap_or(0) == 0 {
                                return;
                            }
                            let blen: usize = hdr[1..].trim().parse().unwrap_or(0);
                            let mut b = vec![0u8; blen + 2];
                            if r.read_exact(&mut b).await.is_err() {
                                return;
                            }
                            b.truncate(blen);
                            args.push(String::from_utf8_lossy(&b).to_string());
                        }
                        store.lock().await.push(args.join(" "));
                        let reply = if oom.load(std::sync::atomic::Ordering::Relaxed) {
                            "-OOM command not allowed when used memory > 'maxmemory'\r\n"
                        } else {
                            ":1\r\n"
                        };
                        if r.get_mut().write_all(reply.as_bytes()).await.is_err() {
                            break;
                        }
                    }
                });
            }
        });

        let mut extra = BTreeMap::new();
        extra.insert("data_structure".into(), serde_json::json!("hash"));
        extra.insert("key_template".into(), serde_json::json!("u:${uid}"));
        let ds = DataSourceSpec {
            id: 42,
            name: "redis_hash_null".into(),
            engine_type: EngineType::Redis,
            protocol: Some("redis".into()),
            host: "127.0.0.1".into(),
            port,
            http_port: None,
            username: String::new(),
            password: String::new(),
            database: "0".into(),
            verify_ssl: false,
            extra_config: extra,
        };
        let conn = RedisConnector::new(&ds, &EffectiveAdvancedParams::default()).unwrap();
        let res = ResourceId::new("0", "u");

        // HASH row with NULL field sends HSET for non-null + HDEL for null; Append skips Delete
        let events = vec![
            (
                DmlOp::Update,
                RowRecord {
                    columns: vec!["uid".into(), "nick".into(), "old_flag".into()],
                    values: vec![
                        CellValue::Int(9),
                        CellValue::String("alice".into()),
                        CellValue::Null,
                    ],
                },
            ),
            (
                DmlOp::Delete,
                RowRecord {
                    columns: vec!["uid".into()],
                    values: vec![CellValue::Int(9)],
                },
            ),
        ];
        let out = conn
            .write_batch(&res, &events, WriteMode::Append, None, true)
            .await
            .unwrap();
        assert_eq!(out.written_rows, 1);
        let cmds = received_cmds.lock().await.clone();
        assert!(cmds.iter().any(|c| c == "HSET u:9 uid 9 nick alice"));
        assert!(cmds.iter().any(|c| c == "HDEL u:9 old_flag"));
        assert!(!cmds.iter().any(|c| c.starts_with("DEL ")));

        // OOM error MUST return Err even when isolate_dirty = true
        return_oom.store(true, std::sync::atomic::Ordering::Relaxed);
        let err = conn
            .write_batch(&res, &events[..1], WriteMode::Upsert, None, true)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("OOM"));
    }

    #[tokio::test]
    async fn redis_read_timeout_prevents_half_open_hang() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        // Server accepts TCP connection but never sends any reply
        tokio::spawn(async move {
            if let Ok((_sock, _)) = listener.accept().await {
                tokio::time::sleep(Duration::from_secs(30)).await;
            }
        });
        let ds = DataSourceSpec {
            id: 43,
            name: "redis_hang".into(),
            engine_type: EngineType::Redis,
            protocol: Some("redis".into()),
            host: "127.0.0.1".into(),
            port,
            http_port: None,
            username: String::new(),
            password: String::new(),
            database: "0".into(),
            verify_ssl: false,
            extra_config: BTreeMap::new(),
        };
        let mut conn = RedisConnector::new(&ds, &EffectiveAdvancedParams::default()).unwrap();
        conn.timeout = Duration::from_millis(150);
        let err = conn.ping().await.unwrap_err();
        assert!(err.to_string().contains("timed out"));
    }

    #[tokio::test]
    async fn redis_db_index_string_compat_err_fails_loudly_and_wrongtype_skips_expire() {
        // 1. db_index parses numeric string `"2"` from extra_config["db"]
        let mut extra = BTreeMap::new();
        extra.insert("db".into(), serde_json::json!("2"));
        let ds_db = DataSourceSpec {
            id: 44,
            name: "redis_db_str".into(),
            engine_type: EngineType::Redis,
            protocol: Some("redis".into()),
            host: "127.0.0.1".into(),
            port: 6379,
            http_port: None,
            username: String::new(),
            password: String::new(),
            database: "0".into(),
            verify_ssl: false,
            extra_config: extra,
        };
        let conn_db = RedisConnector::new(&ds_db, &EffectiveAdvancedParams::default()).unwrap();
        assert_eq!(conn_db.db_index(None), 2);

        // 2. Mock server: key "u:bad" returns WRONGTYPE on HSET, key "u:ok" succeeds,
        //    key "u:infra" returns generic `ERR max clients` (must fail even with isolate_dirty=true).
        //    Verify EXPIRE is ONLY sent for "u:ok" and NEVER for "u:bad"!
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let received_cmds: Arc<tokio::sync::Mutex<Vec<String>>> =
            Arc::new(tokio::sync::Mutex::new(Vec::new()));
        let recv_srv = received_cmds.clone();

        tokio::spawn(async move {
            loop {
                let Ok((sock, _)) = listener.accept().await else {
                    break;
                };
                let store = recv_srv.clone();
                tokio::spawn(async move {
                    let mut r = BufReader::new(sock);
                    loop {
                        let mut line = String::new();
                        if r.read_line(&mut line).await.unwrap_or(0) == 0 {
                            break;
                        }
                        if !line.starts_with('*') {
                            break;
                        }
                        let argc: usize = line[1..].trim().parse().unwrap_or(0);
                        let mut args = Vec::with_capacity(argc);
                        for _ in 0..argc {
                            let mut hdr = String::new();
                            if r.read_line(&mut hdr).await.unwrap_or(0) == 0 {
                                return;
                            }
                            let blen: usize = hdr[1..].trim().parse().unwrap_or(0);
                            let mut b = vec![0u8; blen + 2];
                            if r.read_exact(&mut b).await.is_err() {
                                return;
                            }
                            b.truncate(blen);
                            args.push(String::from_utf8_lossy(&b).to_string());
                        }
                        let joined = args.join(" ");
                        store.lock().await.push(joined.clone());
                        let reply = if args.first().map(String::as_str) == Some("HSET")
                            && args.get(1).map(String::as_str) == Some("u:bad")
                        {
                            "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
                        } else if args.first().map(String::as_str) == Some("HSET")
                            && args.get(1).map(String::as_str) == Some("u:infra")
                        {
                            "-ERR max number of clients reached\r\n"
                        } else {
                            ":1\r\n"
                        };
                        if r.get_mut().write_all(reply.as_bytes()).await.is_err() {
                            break;
                        }
                    }
                });
            }
        });

        let mut extra = BTreeMap::new();
        extra.insert("data_structure".into(), serde_json::json!("hash"));
        extra.insert("key_template".into(), serde_json::json!("u:${uid}"));
        extra.insert("ttl_secs".into(), serde_json::json!(600));
        let ds = DataSourceSpec {
            id: 45,
            name: "redis_wrongtype_ttl".into(),
            engine_type: EngineType::Redis,
            protocol: Some("redis".into()),
            host: "127.0.0.1".into(),
            port,
            http_port: None,
            username: String::new(),
            password: String::new(),
            database: "0".into(),
            verify_ssl: false,
            extra_config: extra,
        };
        let conn = RedisConnector::new(&ds, &EffectiveAdvancedParams::default()).unwrap();
        let res = ResourceId::new("0", "u");

        let events = vec![
            (
                DmlOp::Insert,
                RowRecord {
                    columns: vec!["uid".into(), "v".into()],
                    values: vec![CellValue::String("bad".into()), CellValue::Int(1)],
                },
            ),
            (
                DmlOp::Insert,
                RowRecord {
                    columns: vec!["uid".into(), "v".into()],
                    values: vec![CellValue::String("ok".into()), CellValue::Int(2)],
                },
            ),
        ];
        let out = conn
            .write_batch(&res, &events, WriteMode::Upsert, None, true)
            .await
            .unwrap();
        assert_eq!(out.written_rows, 1);
        assert_eq!(out.dirty_rows.len(), 1);
        assert!(out.dirty_rows[0].1.contains("WRONGTYPE"));

        let cmds = received_cmds.lock().await.clone();
        assert!(cmds.iter().any(|c| c == "EXPIRE u:ok 600"));
        assert!(
            !cmds.iter().any(|c| c.starts_with("EXPIRE u:bad")),
            "WRONGTYPE key must NEVER receive EXPIRE! cmds={:?}",
            cmds
        );

        // Generic `ERR max number of clients reached` MUST fail loudly even with isolate_dirty=true
        let infra_events = vec![(
            DmlOp::Insert,
            RowRecord {
                columns: vec!["uid".into(), "v".into()],
                values: vec![CellValue::String("infra".into()), CellValue::Int(3)],
            },
        )];
        let err = conn
            .write_batch(&res, &infra_events, WriteMode::Upsert, None, true)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("max number of clients"));
    }

    #[tokio::test]
    async fn redis_ttl_string_conn_pool_reuse_eviction_composite_key_escape_and_ipv6() {
        // CONN-P1-8: ttl_secs parses both integer and numeric string
        let mut ex = BTreeMap::new();
        assert_eq!(parse_redis_ttl_secs(&ex), 0);
        ex.insert("ttl_secs".into(), serde_json::json!(3600));
        assert_eq!(parse_redis_ttl_secs(&ex), 3600);
        ex.insert("ttl_secs".into(), serde_json::json!("7200"));
        assert_eq!(parse_redis_ttl_secs(&ex), 7200);

        // Redis P2: composite PK key escaping keeps single PK unchanged and avoids `:` collisions
        let single = RowRecord {
            columns: vec!["k".into()],
            values: vec![CellValue::String("a:b".into())],
        };
        assert_eq!(
            render_redis_key("", &single, &["k".into()], "pfx").unwrap(),
            "pfx:a:b"
        );
        let comp_1 = RowRecord {
            columns: vec!["a".into(), "b".into()],
            values: vec![CellValue::String("x:y".into()), CellValue::String("z".into())],
        };
        let comp_2 = RowRecord {
            columns: vec!["a".into(), "b".into()],
            values: vec![CellValue::String("x".into()), CellValue::String("y:z".into())],
        };
        let k1 = render_redis_key("", &comp_1, &["a".into(), "b".into()], "pfx").unwrap();
        let k2 = render_redis_key("", &comp_2, &["a".into(), "b".into()], "pfx").unwrap();
        assert_ne!(k1, k2);
        assert_eq!(k1, "pfx:x%3Ay:z");
        assert_eq!(k2, "pfx:x:y%3Az");

        // Redis P2: bare IPv6 bracketing
        assert_eq!(format_host_port("::1", 6379), "[::1]:6379");
        assert_eq!(format_host_port("[::1]", 6379), "[::1]:6379");
        assert_eq!(format_host_port("127.0.0.1", 6379), "127.0.0.1:6379");

        // CONN-P1-8: Connection pool reuses TCP connection across batches, applies string ttl_secs,
        // and evicts broken connections cleanly!
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let accept_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let received_cmds = Arc::new(tokio::sync::Mutex::new(Vec::<String>::new()));
        let acc_srv = accept_count.clone();
        let cmd_srv = received_cmds.clone();

        tokio::spawn(async move {
            loop {
                let Ok((sock, _)) = listener.accept().await else {
                    break;
                };
                let conn_id = acc_srv.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
                let store = cmd_srv.clone();
                tokio::spawn(async move {
                    let mut r = BufReader::new(sock);
                    loop {
                        let mut line = String::new();
                        if r.read_line(&mut line).await.unwrap_or(0) == 0 {
                            break;
                        }
                        if !line.starts_with('*') {
                            break;
                        }
                        let argc: usize = line[1..].trim().parse().unwrap_or(0);
                        let mut args = Vec::with_capacity(argc);
                        for _ in 0..argc {
                            let mut hdr = String::new();
                            if r.read_line(&mut hdr).await.unwrap_or(0) == 0 {
                                return;
                            }
                            let blen: usize = hdr[1..].trim().parse().unwrap_or(0);
                            let mut b = vec![0u8; blen + 2];
                            if r.read_exact(&mut b).await.is_err() {
                                return;
                            }
                            b.truncate(blen);
                            args.push(String::from_utf8_lossy(&b).to_string());
                        }
                        let joined = args.join(" ");
                        store.lock().await.push(joined.clone());
                        // Trigger an error on key "k:drop" to verify eviction from pool
                        if conn_id == 1 && joined.contains("k:drop") {
                            let _ = r.get_mut().write_all(b"-OOM out of memory\r\n").await;
                            break;
                        }
                        if r.get_mut().write_all(b"+OK\r\n").await.is_err() {
                            break;
                        }
                    }
                });
            }
        });

        let mut extra = BTreeMap::new();
        extra.insert("data_structure".into(), serde_json::json!("string"));
        extra.insert("key_template".into(), serde_json::json!("k:${id}"));
        extra.insert("ttl_secs".into(), serde_json::json!("1800")); // string TTL!
        let ds = DataSourceSpec {
            id: 46,
            name: "redis_pool_test".into(),
            engine_type: EngineType::Redis,
            protocol: Some("redis".into()),
            host: "127.0.0.1".into(),
            port,
            http_port: None,
            username: String::new(),
            password: String::new(),
            database: "0".into(),
            verify_ssl: false,
            extra_config: extra,
        };
        let conn = RedisConnector::new(&ds, &EffectiveAdvancedParams::default()).unwrap();
        let res = ResourceId::new("0", "k");

        let ev_ok = vec![(
            DmlOp::Insert,
            RowRecord {
                columns: vec!["id".into()],
                values: vec![CellValue::String("1".into())],
            },
        )];
        // Two consecutive batches MUST reuse the exact same single TCP connection!
        conn.write_batch(&res, &ev_ok, WriteMode::Upsert, None, false).await.unwrap();
        conn.write_batch(&res, &ev_ok, WriteMode::Upsert, None, false).await.unwrap();
        assert_eq!(accept_count.load(std::sync::atomic::Ordering::Relaxed), 1);
        assert!(received_cmds.lock().await.iter().any(|c| c.starts_with("SETEX k:1 1800 ")));

        // Errored batch evicts the connection; subsequent batch opens a fresh 2nd connection cleanly
        let ev_err = vec![(
            DmlOp::Insert,
            RowRecord {
                columns: vec!["id".into()],
                values: vec![CellValue::String("drop".into())],
            },
        )];
        assert!(conn.write_batch(&res, &ev_err, WriteMode::Upsert, None, true).await.is_err());
        conn.write_batch(&res, &ev_ok, WriteMode::Upsert, None, false).await.unwrap();
        assert_eq!(accept_count.load(std::sync::atomic::Ordering::Relaxed), 2);
    }

    #[tokio::test]
    async fn redis_r1_r2_r3_r4_pool_ttl_reconnect_acl_nopass_deadline_and_nested_paths() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        // R-4: port == 0 defaults to 6379; oversized >u32::MAX RESP array length rejected;
        // render_redis_key and resolve_redis_set_member resolve nested dotted paths via get_path
        let ds_zero_port = DataSourceSpec {
            id: 47,
            name: "redis_default_port".into(),
            engine_type: EngineType::Redis,
            protocol: Some("redis".into()),
            host: "127.0.0.1".into(),
            port: 0,
            http_port: None,
            username: String::new(),
            password: String::new(),
            database: "0".into(),
            verify_ssl: false,
            extra_config: BTreeMap::new(),
        };
        let conn_zero =
            RedisConnector::new(&ds_zero_port, &EffectiveAdvancedParams::default()).unwrap();
        assert_eq!(conn_zero.effective_port(), 6379);

        let mut big_arr = std::io::Cursor::new(b"*4294967297\r\n".as_slice());
        assert!(read_resp_value(&mut big_arr, 0).await.is_err());

        let mut user_map = BTreeMap::new();
        user_map.insert("id".into(), CellValue::Int(88));
        user_map.insert("tag".into(), CellValue::String("gold".into()));
        let nested_row = RowRecord {
            columns: vec!["user".into()],
            values: vec![CellValue::Map(user_map)],
        };
        assert_eq!(
            render_redis_key("u:${user.id}", &nested_row, &[], "p").unwrap(),
            "u:88"
        );
        assert_eq!(
            render_redis_key("", &nested_row, &["user.id".into()], "p").unwrap(),
            "p:88"
        );
        assert_eq!(
            resolve_redis_set_member(&nested_row, Some("user.tag"), &[], "u:${user.id}").unwrap(),
            "gold"
        );

        // R-1 + R-2: ACL nopass user sends AUTH <user> ""; pooled conn TTL eviction & transparent reconnect on first-I/O EOF
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let accepts = Arc::new(AtomicUsize::new(0));
        let received_cmds = Arc::new(tokio::sync::Mutex::new(Vec::<Vec<String>>::new()));
        let acc_srv = accepts.clone();
        let cmd_srv = received_cmds.clone();

        tokio::spawn(async move {
            loop {
                let Ok((sock, _)) = listener.accept().await else {
                    break;
                };
                let conn_no = acc_srv.fetch_add(1, Ordering::Relaxed) + 1;
                let store = cmd_srv.clone();
                tokio::spawn(async move {
                    let mut r = BufReader::new(sock);
                    let mut cmd_no = 0usize;
                    loop {
                        let mut line = String::new();
                        if r.read_line(&mut line).await.unwrap_or(0) == 0 {
                            break;
                        }
                        if !line.starts_with('*') {
                            break;
                        }
                        let argc: usize = line[1..].trim().parse().unwrap_or(0);
                        let mut args = Vec::with_capacity(argc);
                        for _ in 0..argc {
                            let mut hdr = String::new();
                            if r.read_line(&mut hdr).await.unwrap_or(0) == 0 {
                                return;
                            }
                            let blen: usize = hdr[1..].trim().parse().unwrap_or(0);
                            let mut b = vec![0u8; blen + 2];
                            if r.read_exact(&mut b).await.is_err() {
                                return;
                            }
                            b.truncate(blen);
                            args.push(String::from_utf8_lossy(&b).to_string());
                        }
                        cmd_no += 1;
                        store.lock().await.push(args.clone());
                        let verb = args.first().map(|s| s.to_ascii_uppercase()).unwrap_or_default();
                        // Conn 1: serve AUTH + first PING, then abruptly EOF on second command (pooled PING)
                        // Conn 2: serve AUTH + PING + first SET, then abruptly EOF on next command (pooled write_batch)
                        if (conn_no == 1 && cmd_no == 3) || (conn_no == 2 && cmd_no == 4) {
                            break;
                        }
                        let reply = if verb == "PING" { "+PONG\r\n" } else { "+OK\r\n" };
                        if r.get_mut().write_all(reply.as_bytes()).await.is_err() {
                            break;
                        }
                    }
                });
            }
        });

        let mut extra = BTreeMap::new();
        extra.insert("data_structure".into(), serde_json::json!("string"));
        extra.insert("key_template".into(), serde_json::json!("k:${id}"));
        let ds_acl = DataSourceSpec {
            id: 48,
            name: "redis_acl_nopass".into(),
            engine_type: EngineType::Redis,
            protocol: Some("redis".into()),
            host: "127.0.0.1".into(),
            port,
            http_port: None,
            username: "acl_nopass".into(),
            password: String::new(),
            database: "0".into(),
            verify_ssl: false,
            extra_config: extra,
        };
        let conn = RedisConnector::new(&ds_acl, &EffectiveAdvancedParams::default()).unwrap();

        // Ping #1 opens conn 1 (sends AUTH acl_nopass "" + PING), returns conn 1 to pool
        conn.ping().await.unwrap();
        assert_eq!(accepts.load(Ordering::Relaxed), 1);
        {
            let cmds = received_cmds.lock().await;
            assert_eq!(cmds[0], vec!["AUTH", "acl_nopass", ""]);
        }

        // Ping #2 takes pooled conn 1, hits EOF on first I/O, transparently reconnects to conn 2 & succeeds!
        conn.ping().await.unwrap();
        assert_eq!(accepts.load(Ordering::Relaxed), 2);

        // write_batch #1 reuses pooled conn 2 (cmd_no=3) & succeeds
        let res = ResourceId::new("0", "k");
        let ev = vec![(
            DmlOp::Insert,
            RowRecord {
                columns: vec!["id".into()],
                values: vec![CellValue::Int(1)],
            },
        )];
        let out1 = conn
            .write_batch(&res, &ev, WriteMode::Upsert, None, false)
            .await
            .unwrap();
        assert_eq!(out1.written_rows, 1);
        assert_eq!(accepts.load(Ordering::Relaxed), 2);

        // write_batch #2 takes pooled conn 2, hits EOF on first I/O (cmd_no=4), reconnects to conn 3 & succeeds!
        let out2 = conn
            .write_batch(&res, &ev, WriteMode::Upsert, None, false)
            .await
            .unwrap();
        assert_eq!(out2.written_rows, 1);
        assert_eq!(accepts.load(Ordering::Relaxed), 3);

        // Pool idle TTL (>45s) evicts expired pooled connection -> opens conn 4
        {
            let mut guard = conn.conn_pool.lock().await;
            assert_eq!(guard.len(), 1);
            guard[0].1 = tokio::time::Instant::now()
                .checked_sub(Duration::from_secs(50))
                .unwrap();
        }
        conn.ping().await.unwrap();
        assert_eq!(accepts.load(Ordering::Relaxed), 4);

        // R-3: Single deadline per flush_pipeline bounds total time across slow trickled replies
        let slow_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let slow_port = slow_listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            if let Ok((sock, _)) = slow_listener.accept().await {
                let mut r = BufReader::new(sock);
                for _ in 0..5 {
                    let mut line = String::new();
                    if r.read_line(&mut line).await.unwrap_or(0) == 0 {
                        break;
                    }
                    let argc: usize = line[1..].trim().parse().unwrap_or(0);
                    for _ in 0..argc {
                        let mut hdr = String::new();
                        if r.read_line(&mut hdr).await.unwrap_or(0) == 0 {
                            return;
                        }
                        let blen: usize = hdr[1..].trim().parse().unwrap_or(0);
                        let mut b = vec![0u8; blen + 2];
                        if r.read_exact(&mut b).await.is_err() {
                            return;
                        }
                    }
                    tokio::time::sleep(Duration::from_millis(90)).await;
                    if r.get_mut().write_all(b"+OK\r\n").await.is_err() {
                        break;
                    }
                }
            }
        });
        let mut slow_extra = BTreeMap::new();
        slow_extra.insert("data_structure".into(), serde_json::json!("string"));
        slow_extra.insert("key_template".into(), serde_json::json!("s:${id}"));
        let ds_slow = DataSourceSpec {
            id: 49,
            name: "redis_slow_pipeline".into(),
            engine_type: EngineType::Redis,
            protocol: Some("redis".into()),
            host: "127.0.0.1".into(),
            port: slow_port,
            http_port: None,
            username: String::new(),
            password: String::new(),
            database: "0".into(),
            verify_ssl: false,
            extra_config: slow_extra,
        };
        let mut slow_conn =
            RedisConnector::new(&ds_slow, &EffectiveAdvancedParams::default()).unwrap();
        slow_conn.timeout = Duration::from_millis(220);
        let five_events: Vec<(DmlOp, RowRecord)> = (1..=5)
            .map(|i| {
                (
                    DmlOp::Insert,
                    RowRecord {
                        columns: vec!["id".into()],
                        values: vec![CellValue::Int(i)],
                    },
                )
            })
            .collect();
        let start = tokio::time::Instant::now();
        let err = slow_conn
            .write_batch(&res, &five_events, WriteMode::Upsert, None, false)
            .await
            .unwrap_err();
        let elapsed = start.elapsed();
        assert!(err.to_string().contains("timed out"), "got: {}", err);
        assert!(
            elapsed < Duration::from_millis(420),
            "R-3: flush_pipeline must enforce a single shared deadline, elapsed={:?}",
            elapsed
        );

        // Single-brace {table}/{col} placeholders & explicit plaintext `protocol="redis"`
        let row = RowRecord {
            columns: vec!["id".into()],
            values: vec![CellValue::Int(42)],
        };
        assert_eq!(
            render_redis_key("{table}:{id}", &row, &[], "orders").unwrap(),
            "orders:42"
        );
        assert_eq!(
            render_redis_key("${table}:${id}", &row, &[], "orders").unwrap(),
            "orders:42"
        );
        let mut ds_plain = ds_slow.clone();
        ds_plain.protocol = Some("redis".into());
        ds_plain.verify_ssl = true;
        assert!(!resolve_redis_use_tls(&ds_plain));
        ds_plain.protocol = Some("rediss".into());
        ds_plain.verify_ssl = false;
        assert!(resolve_redis_use_tls(&ds_plain));

        // resolve_redis_set_member skips single-brace `{gid}` template columns too
        let set_row = RowRecord {
            columns: vec!["gid".into(), "tag".into()],
            values: vec![CellValue::Int(10), CellValue::String("vip".into())],
        };
        assert_eq!(
            resolve_redis_set_member(&set_row, None, &[], "grp:{gid}").unwrap(),
            "vip"
        );
    }

    #[tokio::test]
    async fn review2_redis_same_key_flushes_pipeline_and_bounds_default_timeout() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let cmds: Arc<Mutex<Vec<Vec<String>>>> = Arc::new(Mutex::new(Vec::new()));
        let cmds_srv = cmds.clone();

        let srv = tokio::spawn(async move {
            let (sock, _) = listener.accept().await.unwrap();
            let mut r = BufReader::new(sock);
            loop {
                let mut line = String::new();
                if r.read_line(&mut line).await.unwrap_or(0) == 0 {
                    break;
                }
                if !line.starts_with('*') {
                    break;
                }
                let argc: usize = line[1..].trim().parse().unwrap_or(0);
                let mut args = Vec::with_capacity(argc);
                for _ in 0..argc {
                    let mut hdr = String::new();
                    if r.read_line(&mut hdr).await.unwrap_or(0) == 0 {
                        return;
                    }
                    let blen: usize = hdr[1..].trim().parse().unwrap_or(0);
                    let mut b = vec![0u8; blen + 2];
                    if r.read_exact(&mut b).await.is_err() {
                        return;
                    }
                    args.push(String::from_utf8_lossy(&b[..blen]).to_string());
                }
                cmds_srv.lock().await.push(args);
                if r.get_mut().write_all(b":1\r\n").await.is_err() {
                    break;
                }
            }
        });

        let extra = BTreeMap::from([
            ("data_structure".into(), serde_json::json!("hash")),
            ("key_template".into(), serde_json::json!("user:${id}")),
            ("ttl_secs".into(), serde_json::json!(60)),
        ]);
        let ds = DataSourceSpec {
            id: 53,
            name: "redis_same_key".into(),
            engine_type: EngineType::Redis,
            protocol: Some("redis".into()),
            host: "127.0.0.1".into(),
            port,
            http_port: None,
            username: String::new(),
            password: String::new(),
            database: "0".into(),
            verify_ssl: false,
            extra_config: extra,
        };
        let adv = EffectiveAdvancedParams::default();
        let conn = RedisConnector::new(&ds, &adv).unwrap();
        assert!(
            conn.timeout <= Duration::from_secs(30),
            "default Redis I/O timeout must be bounded (<=30s), not 120s from SQL query_timeout_secs, got {:?}",
            conn.timeout
        );

        let res = ResourceId::new("0", "users");
        let events = vec![
            (
                DmlOp::Update,
                RowRecord {
                    columns: vec!["id".into(), "email".into()],
                    values: vec![CellValue::Int(1), CellValue::Null],
                },
            ),
            (
                DmlOp::Update,
                RowRecord {
                    columns: vec!["id".into(), "email".into()],
                    values: vec![CellValue::Int(1), CellValue::String("new@example.com".into())],
                },
            ),
        ];
        conn.write_batch(&res, &events, WriteMode::Upsert, None, false)
            .await
            .unwrap();
        drop(conn);
        let _ = srv.await;

        let recorded = cmds.lock().await;
        let hdel_pos = recorded
            .iter()
            .position(|a| a.first().map(String::as_str) == Some("HDEL"))
            .expect("expected HDEL command");
        let first_expire_pos = recorded
            .iter()
            .position(|a| a.first().map(String::as_str) == Some("EXPIRE"))
            .expect("expected EXPIRE command");
        let second_hset_pos = recorded
            .iter()
            .rposition(|a| a.first().map(String::as_str) == Some("HSET"))
            .expect("expected second HSET command");
        assert!(
            hdel_pos < second_hset_pos && first_expire_pos < second_hset_pos,
            "Event 0 HDEL and EXPIRE MUST flush before Event 1 HSET on same key; cmds={:?}",
            *recorded
        );
    }

    #[tokio::test]
    async fn redis_set_coalesces_same_key_sadd_in_pipeline_and_flushes_on_conflict() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let cmds: Arc<Mutex<Vec<Vec<String>>>> = Arc::new(Mutex::new(Vec::new()));
        let cmds_srv = cmds.clone();

        let srv = tokio::spawn(async move {
            let (sock, _) = listener.accept().await.unwrap();
            let mut r = BufReader::new(sock);
            loop {
                let mut line = String::new();
                if r.read_line(&mut line).await.unwrap_or(0) == 0 {
                    break;
                }
                if !line.starts_with('*') {
                    break;
                }
                let argc: usize = line[1..].trim().parse().unwrap_or(0);
                let mut args = Vec::with_capacity(argc);
                for _ in 0..argc {
                    let mut hdr = String::new();
                    if r.read_line(&mut hdr).await.unwrap_or(0) == 0 {
                        return;
                    }
                    let blen: usize = hdr[1..].trim().parse().unwrap_or(0);
                    let mut b = vec![0u8; blen + 2];
                    if r.read_exact(&mut b).await.is_err() {
                        return;
                    }
                    args.push(String::from_utf8_lossy(&b[..blen]).to_string());
                }
                cmds_srv.lock().await.push(args);
                if r.get_mut().write_all(b":1\r\n").await.is_err() {
                    break;
                }
            }
        });

        let extra = BTreeMap::from([
            ("data_structure".into(), serde_json::json!("set")),
            ("key_template".into(), serde_json::json!("grp:${gid}")),
            ("member_column".into(), serde_json::json!("uid")),
            ("ttl_secs".into(), serde_json::json!(60)),
        ]);
        let ds = DataSourceSpec {
            id: 54,
            name: "redis_set_coalesce".into(),
            engine_type: EngineType::Redis,
            protocol: Some("redis".into()),
            host: "127.0.0.1".into(),
            port,
            http_port: None,
            username: String::new(),
            password: String::new(),
            database: "0".into(),
            verify_ssl: false,
            extra_config: extra,
        };
        let conn = RedisConnector::new(&ds, &EffectiveAdvancedParams::default()).unwrap();
        let res = ResourceId::new("0", "group_members");
        let events = vec![
            (
                DmlOp::Insert,
                RowRecord {
                    columns: vec!["gid".into(), "uid".into()],
                    values: vec![CellValue::Int(5), CellValue::String("u1".into())],
                },
            ),
            (
                DmlOp::Insert,
                RowRecord {
                    columns: vec!["gid".into(), "uid".into()],
                    values: vec![CellValue::Int(5), CellValue::String("u2".into())],
                },
            ),
            (
                DmlOp::Insert,
                RowRecord {
                    columns: vec!["gid".into(), "uid".into()],
                    values: vec![CellValue::Int(5), CellValue::String("u3".into())],
                },
            ),
            (
                DmlOp::Delete,
                RowRecord {
                    columns: vec!["gid".into(), "uid".into()],
                    values: vec![CellValue::Int(5), CellValue::String("u2".into())],
                },
            ),
        ];
        conn.write_batch(&res, &events, WriteMode::Upsert, None, false)
            .await
            .unwrap();
        drop(conn);
        let _ = srv.await;

        let recorded = cmds.lock().await;
        let ops: Vec<&str> = recorded
            .iter()
            .filter_map(|a| a.first().map(String::as_str))
            .collect();
        // All 3 SADDs coalesced into a single pipeline flush + single deduplicated EXPIRE, then SREM after flush
        assert_eq!(
            ops,
            vec!["SADD", "SADD", "SADD", "EXPIRE", "SREM"],
            "expected coalesced SADD batch with single EXPIRE before conflicting SREM, got {:?}",
            recorded
        );
    }
}
