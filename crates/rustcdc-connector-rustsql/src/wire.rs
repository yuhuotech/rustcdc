use anyhow::{anyhow, Context, Result};
use bytes::{Buf, BufMut, BytesMut};
use hmac::{Hmac, Mac};
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::{ClientConfig, DigitallySignedStruct, RootCertStore, SignatureScheme};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::io::Read;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;
use rustcdc_protocol::{DataSourceSpec, EffectiveAdvancedParams};

type HmacSha256 = Hmac<Sha256>;

pub const FRAME_MAGIC: [u8; 2] = [0x52, 0x53]; // "RS"
pub const FRAME_HEADER_LEN: usize = 8;
pub const MAX_PAYLOAD_LEN: usize = 64 * 1024 * 1024;
pub const MAX_HANDSHAKE_PAYLOAD_LEN: usize = 64 * 1024;
pub const PROTO_VERSION: u16 = 1;

pub const FLAG_COMPRESSED: u8 = 0x01;
pub const FLAG_ARROW_IPC: u8 = 0x02;
pub const FLAG_MORE: u8 = 0x04;

pub const CAP_ZSTD: u32 = 0x01;
pub const CAP_CDC: u32 = 0x04;

const ZSTD_COMPRESS_THRESHOLD: usize = 2048;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum MsgType {
    AuthHello = 0x01,
    AuthChallenge = 0x02,
    AuthResponse = 0x03,
    AuthOk = 0x04,
    Query = 0x10,
    Prepare = 0x11,
    PrepareOk = 0x12,
    Execute = 0x13,
    CloseStmt = 0x14,
    ResultHeader = 0x20,
    RowChunk = 0x21,
    ResultEnd = 0x22,
    Error = 0x30,
    Ping = 0x40,
    Pong = 0x41,
    UseDb = 0x42,
    DumpDb = 0x43,
    DumpChunk = 0x44,
    CdcStatus = 0x50,
    CdcStatusResp = 0x51,
    CdcFetch = 0x52,
    CdcBatch = 0x53,
}

impl MsgType {
    pub fn from_u8(v: u8) -> Option<Self> {
        match v {
            0x01 => Some(Self::AuthHello),
            0x02 => Some(Self::AuthChallenge),
            0x03 => Some(Self::AuthResponse),
            0x04 => Some(Self::AuthOk),
            0x10 => Some(Self::Query),
            0x11 => Some(Self::Prepare),
            0x12 => Some(Self::PrepareOk),
            0x13 => Some(Self::Execute),
            0x14 => Some(Self::CloseStmt),
            0x20 => Some(Self::ResultHeader),
            0x21 => Some(Self::RowChunk),
            0x22 => Some(Self::ResultEnd),
            0x30 => Some(Self::Error),
            0x40 => Some(Self::Ping),
            0x41 => Some(Self::Pong),
            0x42 => Some(Self::UseDb),
            0x43 => Some(Self::DumpDb),
            0x44 => Some(Self::DumpChunk),
            0x50 => Some(Self::CdcStatus),
            0x51 => Some(Self::CdcStatusResp),
            0x52 => Some(Self::CdcFetch),
            0x53 => Some(Self::CdcBatch),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[repr(u8)]
pub enum EngineHint {
    #[default]
    Auto = 0,
    Olap = 1,
    Sqlite = 2,
}

impl EngineHint {
    pub fn parse(s: &str) -> Self {
        match s.trim().to_ascii_lowercase().as_str() {
            "olap" => Self::Olap,
            "sqlite" => Self::Sqlite,
            _ => Self::Auto,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum SqlValue {
    Null,
    Integer(i64),
    Real(f64),
    Text(String),
    Blob(Vec<u8>),
}

impl SqlValue {
    pub fn as_i64(&self) -> Option<i64> {
        match self {
            Self::Integer(v) => Some(*v),
            Self::Text(s) => s.trim().parse::<i64>().ok(),
            _ => None,
        }
    }

    pub fn as_str(&self) -> Option<&str> {
        match self {
            Self::Text(s) => Some(s.as_str()),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WireColumn {
    pub name: String,
    pub decl_type: String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct QueryOutput {
    pub columns: Vec<WireColumn>,
    pub rows: Vec<Vec<SqlValue>>,
    pub rows_affected: u64,
    pub last_insert_rowid: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[repr(u8)]
pub enum CdcOp {
    Insert = 1,
    Update = 2,
    Delete = 3,
    Ddl = 4,
}

impl CdcOp {
    pub fn from_u8(v: u8) -> Option<Self> {
        match v {
            1 => Some(Self::Insert),
            2 => Some(Self::Update),
            3 => Some(Self::Delete),
            4 => Some(Self::Ddl),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CdcEvent {
    pub event_id: u64,
    pub committed_seq: u64,
    pub ts_ms: i64,
    pub table: String,
    pub op: CdcOp,
    pub rowid: i64,
    pub old_rowid: i64,
    pub columns: Vec<String>,
    pub before: Option<Vec<SqlValue>>,
    pub after: Option<Vec<SqlValue>>,
    pub ddl_sql: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CdcStatus {
    pub enabled: bool,
    pub db_uuid: String,
    pub min_event_id: u64,
    pub latest_event_id: u64,
    pub pruned_through_id: u64,
    pub committed_seq: u64,
    pub retention_secs: u64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct CdcBatch {
    pub db_uuid: String,
    pub latest_event_id: u64,
    pub pruned_through_id: u64,
    pub gap_detected: bool,
    pub has_more: bool,
    pub events: Vec<CdcEvent>,
}

/// Structured error returned by the RustSQL wire protocol server.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerWireError {
    pub code: u32,
    pub sqlite_code: i32,
    pub message: String,
}

impl std::fmt::Display for ServerWireError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "RustSQL error (code={}, sqlite_code={}): {}",
            self.code, self.sqlite_code, self.message
        )
    }
}

impl std::error::Error for ServerWireError {}

impl ServerWireError {
    /// Deterministic credential / permission / missing-DB errors must fail fast without failover.
    pub fn is_fail_fast_connect_error(&self) -> bool {
        // 1001=Auth, 1002=Permission, 1003=DatabaseNotFound, 1005=Config
        matches!(self.code, 1001 | 1002 | 1003 | 1005)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum WireMessage {
    AuthHello {
        proto_version: u16,
        username: String,
        database: String,
        client_caps: u32,
    },
    AuthChallenge {
        nonce: [u8; 32],
        server_version: String,
        server_caps: u32,
    },
    AuthResponse {
        auth_mac: [u8; 32],
    },
    AuthOk {
        session_id: u64,
        database: String,
    },
    Query {
        hint: EngineHint,
        sql: String,
        params: Vec<SqlValue>,
    },
    ResultHeader {
        engine: u8,
        columns: Vec<WireColumn>,
    },
    RowChunk {
        rows: Vec<Vec<SqlValue>>,
        more: bool,
    },
    ResultEnd {
        engine: u8,
        rows_affected: u64,
        last_insert_rowid: i64,
        total_rows: u64,
        elapsed_us: u64,
    },
    Error(ServerWireError),
    Ping,
    Pong,
    UseDb {
        database: String,
    },
    CdcStatus,
    CdcStatusResp(CdcStatus),
    CdcFetch {
        after_event_id: u64,
        tables: Vec<String>,
        limit: u32,
        wait_ms: u32,
    },
    CdcBatch(CdcBatch),
}

impl WireMessage {
    pub fn msg_type(&self) -> MsgType {
        match self {
            Self::AuthHello { .. } => MsgType::AuthHello,
            Self::AuthChallenge { .. } => MsgType::AuthChallenge,
            Self::AuthResponse { .. } => MsgType::AuthResponse,
            Self::AuthOk { .. } => MsgType::AuthOk,
            Self::Query { .. } => MsgType::Query,
            Self::ResultHeader { .. } => MsgType::ResultHeader,
            Self::RowChunk { .. } => MsgType::RowChunk,
            Self::ResultEnd { .. } => MsgType::ResultEnd,
            Self::Error(_) => MsgType::Error,
            Self::Ping => MsgType::Ping,
            Self::Pong => MsgType::Pong,
            Self::UseDb { .. } => MsgType::UseDb,
            Self::CdcStatus => MsgType::CdcStatus,
            Self::CdcStatusResp(_) => MsgType::CdcStatusResp,
            Self::CdcFetch { .. } => MsgType::CdcFetch,
            Self::CdcBatch(_) => MsgType::CdcBatch,
        }
    }
}

pub use rustcdc_protocol::RustSqlTlsMode as TlsMode;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum CdcMode {
    Auto,
    NativeCdc,
    Watermark,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Endpoint {
    pub host: String,
    pub port: u16,
}

#[derive(Clone)]
pub struct RustSqlConfig {
    pub endpoints: Vec<Endpoint>,
    pub username: String,
    pub password: String,
    pub default_database: String,
    pub tls_mode: TlsMode,
    pub ca_pem: Option<String>,
    pub cdc_mode: CdcMode,
    pub engine_hint: EngineHint,
    pub consistency: Option<String>,
    pub cdc_wait_ms: u32,
    pub cdc_batch_limit: u32,
    pub optimize_after_load: bool,
    pub initial_snapshot: bool,
    pub watermark_column: Option<String>,
    pub tie_breaker_columns: Vec<String>,
    pub poll_interval_ms: u64,
    pub lookback_secs: u64,
    pub custom_sql: Option<String>,
    pub connect_timeout: Duration,
    pub query_timeout: Duration,
}

impl std::fmt::Debug for RustSqlConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RustSqlConfig")
            .field("endpoints", &self.endpoints)
            .field("username", &self.username)
            .field("password", &"***REDACTED***")
            .field("default_database", &self.default_database)
            .field("tls_mode", &self.tls_mode)
            .field(
                "ca_pem",
                &self
                    .ca_pem
                    .as_ref()
                    .map(|p| format!("<PEM {} bytes>", p.len())),
            )
            .field("cdc_mode", &self.cdc_mode)
            .field("engine_hint", &self.engine_hint)
            .field("consistency", &self.consistency)
            .field("cdc_wait_ms", &self.cdc_wait_ms)
            .field("cdc_batch_limit", &self.cdc_batch_limit)
            .field("optimize_after_load", &self.optimize_after_load)
            .field("initial_snapshot", &self.initial_snapshot)
            .field("watermark_column", &self.watermark_column)
            .field("tie_breaker_columns", &self.tie_breaker_columns)
            .field("poll_interval_ms", &self.poll_interval_ms)
            .field("lookback_secs", &self.lookback_secs)
            .field("connect_timeout", &self.connect_timeout)
            .field("query_timeout", &self.query_timeout)
            .finish()
    }
}

impl RustSqlConfig {
    pub fn from_spec(ds: &DataSourceSpec, adv: &EffectiveAdvancedParams) -> Result<Self> {
        let default_port = if ds.port > 0 { ds.port } else { 6330 };
        let mut endpoints = parse_endpoints(&ds.host, default_port)?;
        if let Some(extra_eps) = ds.extra_config.get("endpoints") {
            let mut parsed_extra = Vec::new();
            match extra_eps {
                serde_json::Value::String(s) if !s.trim().is_empty() => {
                    parsed_extra = parse_endpoints(s, default_port)?;
                }
                serde_json::Value::Array(arr) => {
                    for v in arr {
                        if let Some(s) = v.as_str() {
                            if !s.trim().is_empty() {
                                parsed_extra.extend(parse_endpoints(s, default_port)?);
                            }
                        }
                    }
                }
                _ => {}
            }
            for ep in parsed_extra {
                if !endpoints.contains(&ep) {
                    endpoints.push(ep);
                }
            }
        }
        if endpoints.is_empty() {
            return Err(anyhow!(
                "FATAL_POLICY_ERROR: RustSQL 数据源缺少有效的连接地址 (host)"
            ));
        }

        let extra_str = |key: &str| -> Option<String> {
            ds.extra_config
                .get(key)
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(String::from)
        };
        let extra_u64 = |key: &str| -> Option<u64> {
            ds.extra_config.get(key).and_then(|v| {
                v.as_u64()
                    .or_else(|| v.as_str().and_then(|s| s.trim().parse::<u64>().ok()))
            })
        };

        let tls_raw = extra_str("tls_mode")
            .or_else(|| extra_str("tls"))
            .unwrap_or_else(|| {
                if ds
                    .protocol
                    .as_deref()
                    .is_some_and(|p| p.eq_ignore_ascii_case("rustsqls"))
                {
                    if ds.verify_ssl {
                        "require".to_string()
                    } else {
                        "insecure".to_string()
                    }
                } else {
                    "off".to_string()
                }
            });
        let tls_mode = rustcdc_protocol::parse_rustsql_tls_mode(&tls_raw)
            .map_err(|e| anyhow!("FATAL_POLICY_ERROR: {}", e))?;

        let ca_pem = match extra_str("ca_pem") {
            Some(raw) => Some(
                rustcdc_protocol::validate_rustsql_inline_ca_pem(&raw)
                    .map_err(|e| anyhow!("FATAL_POLICY_ERROR: {}", e))?,
            ),
            None => None,
        };

        let cdc_mode_raw = adv
            .rustsql_cdc_mode
            .clone()
            .or_else(|| extra_str("cdc_mode"))
            .unwrap_or_else(|| "auto".to_string());
        let cdc_mode = match cdc_mode_raw.to_ascii_lowercase().as_str() {
            "native_cdc" | "native" | "cdc" => CdcMode::NativeCdc,
            "watermark" | "watermark_poll" | "poll" => CdcMode::Watermark,
            "auto" => CdcMode::Auto,
            other => {
                return Err(anyhow!(
                    "FATAL_POLICY_ERROR: 不支持的 rustsql.cdc_mode '{}'（仅支持 auto / native_cdc / watermark）",
                    other
                ));
            }
        };

        let engine_hint = adv
            .rustsql_engine_hint
            .as_deref()
            .or_else(|| ds.extra_config.get("engine_hint").and_then(|v| v.as_str()))
            .map(EngineHint::parse)
            .unwrap_or(EngineHint::Sqlite);

        let consistency = adv
            .rustsql_consistency
            .clone()
            .or_else(|| extra_str("consistency"))
            .map(|s| s.trim().to_ascii_lowercase())
            .filter(|s| matches!(s.as_str(), "local" | "session" | "strong" | "linearizable"));

        // Leave empty when user did not configure a database so the RustSQL server selects its own `server.default_database` on handshake.
        let default_database = ds.database.trim().to_string();

        let watermark_column = adv
            .rustsql_watermark_column
            .clone()
            .or_else(|| extra_str("watermark_column"));

        let tie_breaker_columns = ds
            .extra_config
            .get("tie_breaker_columns")
            .map(|v| match v {
                serde_json::Value::Array(arr) => arr
                    .iter()
                    .filter_map(|x| x.as_str())
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(String::from)
                    .collect(),
                serde_json::Value::String(s) => s
                    .split(',')
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(String::from)
                    .collect(),
                _ => Vec::new(),
            })
            .unwrap_or_default();

        let initial_snapshot = ds
            .extra_config
            .get("initial_snapshot")
            .and_then(|v| v.as_bool())
            .unwrap_or(true);

        Ok(Self {
            endpoints,
            username: ds.username.clone(),
            password: ds.password.clone(),
            default_database,
            tls_mode,
            ca_pem,
            cdc_mode,
            engine_hint,
            consistency,
            cdc_wait_ms: adv
                .rustsql_cdc_wait_ms
                .or_else(|| extra_u64("cdc_wait_ms").map(|v| v.min(30_000) as u32))
                .unwrap_or(1_000),
            cdc_batch_limit: adv
                .rustsql_cdc_batch_limit
                .or_else(|| extra_u64("cdc_batch_limit").map(|v| v.clamp(1, 10_000) as u32))
                .unwrap_or(2_000),
            optimize_after_load: adv.rustsql_optimize_after_load
                || ds
                    .extra_config
                    .get("optimize_after_load")
                    .and_then(|v| v.as_bool())
                    .unwrap_or(false),
            initial_snapshot,
            watermark_column,
            tie_breaker_columns,
            poll_interval_ms: adv
                .rustsql_poll_interval_ms
                .or_else(|| extra_u64("poll_interval_ms"))
                .unwrap_or(2_000)
                .clamp(200, 60_000),
            lookback_secs: adv
                .rustsql_lookback_secs
                .or_else(|| extra_u64("lookback_secs"))
                .unwrap_or(0),
            custom_sql: extra_str("__custom_sql__"),
            connect_timeout: Duration::from_secs(adv.connect_timeout_secs.clamp(3, 120)),
            query_timeout: Duration::from_secs(adv.query_timeout_secs.clamp(10, 86_400)),
        })
    }
}

pub fn parse_endpoints(raw: &str, default_port: u16) -> Result<Vec<Endpoint>> {
    let mut out = Vec::new();
    for part in raw.split(',') {
        let token = part.trim();
        if token.is_empty() {
            continue;
        }
        // Strip optional `rustsql://` prefix if operator pasted a full URL
        let cleaned = token
            .strip_prefix("rustsql://")
            .or_else(|| token.strip_prefix("rustsqls://"))
            .unwrap_or(token)
            .split('/')
            .next()
            .unwrap_or(token)
            .trim();
        let (host, port) = if let Some(rest) = cleaned.strip_prefix('[') {
            if let Some((h, tail)) = rest.split_once(']') {
                let p = if tail.is_empty() {
                    default_port
                } else if let Some(ps) = tail.strip_prefix(':') {
                    match ps.parse::<u16>() {
                        Ok(0) => return Err(anyhow!("非法的 RustSQL IPv6 端口 (0): {}", token)),
                        Ok(port) => port,
                        Err(_) => return Err(anyhow!("非法的 RustSQL IPv6 端口: {}", token)),
                    }
                } else {
                    return Err(anyhow!("非法的 RustSQL IPv6 地址格式: {}", token));
                };
                (h.trim().to_string(), p)
            } else {
                return Err(anyhow!("非法的 RustSQL IPv6 地址: {}", token));
            }
        } else if let Some((h, ps)) = cleaned.rsplit_once(':') {
            if let Ok(p) = ps.parse::<u16>() {
                if p == 0 {
                    return Err(anyhow!("非法的 RustSQL 端口 (0): {}", token));
                }
                (h.trim().to_string(), p)
            } else {
                return Err(anyhow!("非法的 RustSQL 地址端口: {}", token));
            }
        } else {
            (cleaned.to_string(), default_port)
        };
        if host.is_empty() {
            continue;
        }
        let ep = Endpoint { host, port };
        if !out.contains(&ep) {
            out.push(ep);
        }
    }
    Ok(out)
}

/// Compute native protocol HMAC-SHA256(key = SHA256(password), msg = nonce).
pub fn compute_native_auth_mac(password: &str, nonce: &[u8; 32]) -> [u8; 32] {
    let key: [u8; 32] = Sha256::digest(password.as_bytes()).into();
    let mut mac = HmacSha256::new_from_slice(&key).expect("HMAC accepts 32-byte key");
    mac.update(nonce);
    mac.finalize().into_bytes().into()
}

pub enum WireStream {
    Plain(TcpStream),
    Tls(Box<tokio_rustls::client::TlsStream<TcpStream>>),
}

impl WireStream {
    async fn write_frame(&mut self, msg: &WireMessage, allow_zstd: bool) -> Result<()> {
        match self {
            Self::Plain(s) => write_wire_message(s, msg, allow_zstd).await,
            Self::Tls(s) => write_wire_message(s.as_mut(), msg, allow_zstd).await,
        }
    }

    async fn read_frame_limited(
        &mut self,
        max_payload_len: usize,
        allow_compressed: bool,
    ) -> Result<Option<WireMessage>> {
        match self {
            Self::Plain(s) => read_wire_message_limited(s, max_payload_len, allow_compressed).await,
            Self::Tls(s) => {
                read_wire_message_limited(s.as_mut(), max_payload_len, allow_compressed).await
            }
        }
    }
}

pub struct RustSqlWireClient {
    stream: WireStream,
    current_db: String,
    allow_zstd: bool,
    server_caps: u32,
    server_version: String,
    io_timeout: Duration,
    stream_ended: bool,
}

impl RustSqlWireClient {
    pub async fn connect(cfg: &RustSqlConfig, db_override: Option<&str>) -> Result<Self> {
        let target_db = db_override
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(&cfg.default_database)
            .to_string();
        let mut last_err: Option<anyhow::Error> = None;

        for ep in &cfg.endpoints {
            match Self::connect_single(ep, cfg, &target_db).await {
                Ok(client) => return Ok(client),
                Err(err) => {
                    if err
                        .downcast_ref::<ServerWireError>()
                        .is_some_and(ServerWireError::is_fail_fast_connect_error)
                    {
                        return Err(err);
                    }
                    last_err = Some(err);
                }
            }
        }
        Err(last_err.unwrap_or_else(|| anyhow!("RustSQL 连接失败：无可用节点地址")))
    }

    async fn connect_single(
        ep: &Endpoint,
        cfg: &RustSqlConfig,
        target_db: &str,
    ) -> Result<Self> {
        let addr_display = if ep.host.contains(':') {
            format!("[{}]:{}", ep.host, ep.port)
        } else {
            format!("{}:{}", ep.host, ep.port)
        };
        let tcp = tokio::time::timeout(
            cfg.connect_timeout,
            TcpStream::connect((ep.host.as_str(), ep.port)),
        )
        .await
        .map_err(|_| {
            anyhow!(
                "连接 RustSQL {} 超时 ({:?})",
                addr_display,
                cfg.connect_timeout
            )
        })?
        .with_context(|| format!("连接 RustSQL {} 失败", addr_display))?;
        let _ = tcp.set_nodelay(true);

        let mut stream = match cfg.tls_mode {
            TlsMode::Off => WireStream::Plain(tcp),
            TlsMode::Require | TlsMode::Insecure => {
                let tls_cfg = build_tls_client_config(cfg.tls_mode, cfg.ca_pem.as_deref())?;
                let connector = TlsConnector::from(tls_cfg);
                let server_name = ServerName::try_from(ep.host.clone())
                    .map_err(|e| anyhow!("无效的 TLS 服务器主机名 '{}': {}", ep.host, e))?;
                let tls_stream = tokio::time::timeout(
                    cfg.connect_timeout,
                    connector.connect(server_name, tcp),
                )
                .await
                .map_err(|_| anyhow!("RustSQL {} TLS 握手超时", addr_display))?
                .with_context(|| format!("RustSQL {} TLS 握手失败", addr_display))?;
                WireStream::Tls(Box::new(tls_stream))
            }
        };

        let (database, server_caps, server_version) =
            tokio::time::timeout(cfg.connect_timeout, async {
                stream
                    .write_frame(
                        &WireMessage::AuthHello {
                            proto_version: PROTO_VERSION,
                            username: cfg.username.clone(),
                            database: target_db.to_string(),
                            client_caps: CAP_ZSTD | CAP_CDC,
                        },
                        false,
                    )
                    .await?;
                let challenge = stream
                    .read_frame_limited(MAX_HANDSHAKE_PAYLOAD_LEN, false)
                    .await?
                    .ok_or_else(|| anyhow!("RustSQL 握手阶段连接被远端关闭"))?;
                let (nonce, server_version, server_caps) = match challenge {
                    WireMessage::AuthChallenge {
                        nonce,
                        server_version,
                        server_caps,
                    } => (nonce, server_version, server_caps),
                    WireMessage::Error(e) => return Err(anyhow::Error::new(e)),
                    other => {
                        return Err(anyhow!(
                            "RustSQL 协议错误：期望 AuthChallenge，实际 {:?}",
                            other.msg_type()
                        ));
                    }
                };
                let auth_mac = compute_native_auth_mac(&cfg.password, &nonce);
                stream
                    .write_frame(&WireMessage::AuthResponse { auth_mac }, false)
                    .await?;
                let resp = stream
                    .read_frame_limited(MAX_HANDSHAKE_PAYLOAD_LEN, false)
                    .await?
                    .ok_or_else(|| anyhow!("RustSQL 鉴权阶段连接被远端关闭"))?;
                match resp {
                    WireMessage::AuthOk { database, .. } => {
                        Ok((database, server_caps, server_version))
                    }
                    WireMessage::Error(e) => Err(anyhow::Error::new(e)),
                    other => Err(anyhow!(
                        "RustSQL 协议错误：期望 AuthOk，实际 {:?}",
                        other.msg_type()
                    )),
                }
            })
            .await
            .map_err(|_| anyhow!("RustSQL {} 鉴权握手超时", addr_display))??;

        Ok(Self {
            stream,
            current_db: database,
            allow_zstd: (server_caps & CAP_ZSTD) != 0,
            server_caps,
            server_version,
            io_timeout: cfg.query_timeout,
            stream_ended: true,
        })
    }

    pub fn current_db(&self) -> &str {
        &self.current_db
    }

    pub fn server_version(&self) -> &str {
        &self.server_version
    }

    pub fn supports_cdc(&self) -> bool {
        (self.server_caps & CAP_CDC) != 0
    }

    pub async fn ping(&mut self) -> Result<()> {
        tokio::time::timeout(self.io_timeout, async {
            self.stream.write_frame(&WireMessage::Ping, false).await?;
            match self
                .stream
                .read_frame_limited(MAX_PAYLOAD_LEN, self.allow_zstd)
                .await?
            {
                Some(WireMessage::Pong) => Ok(()),
                Some(WireMessage::Error(e)) => Err(anyhow::Error::new(e)),
                Some(other) => Err(anyhow!("Ping 期望 Pong，实际 {:?}", other.msg_type())),
                None => Err(anyhow!("RustSQL 连接已关闭")),
            }
        })
        .await
        .map_err(|_| anyhow!("RustSQL Ping 超时"))?
    }

    pub async fn use_database(&mut self, database: &str) -> Result<()> {
        let target = database.trim();
        if target.is_empty() || self.current_db.eq_ignore_ascii_case(target) {
            return Ok(());
        }
        tokio::time::timeout(self.io_timeout, async {
            self.stream
                .write_frame(
                    &WireMessage::UseDb {
                        database: target.to_string(),
                    },
                    false,
                )
                .await?;
            match self
                .stream
                .read_frame_limited(MAX_PAYLOAD_LEN, self.allow_zstd)
                .await?
            {
                Some(WireMessage::AuthOk { database, .. }) => {
                    self.current_db = database;
                    Ok(())
                }
                Some(WireMessage::Error(e)) => Err(anyhow::Error::new(e)),
                Some(other) => Err(anyhow!("UseDb 期望 AuthOk，实际 {:?}", other.msg_type())),
                None => Err(anyhow!("RustSQL 连接已关闭")),
            }
        })
        .await
        .map_err(|_| anyhow!("RustSQL UseDb '{}' 超时", target))?
    }

    pub async fn query(
        &mut self,
        sql: &str,
        params: &[SqlValue],
        hint: EngineHint,
    ) -> Result<QueryOutput> {
        tokio::time::timeout(self.io_timeout, async {
            self.stream
                .write_frame(
                    &WireMessage::Query {
                        hint,
                        sql: sql.to_string(),
                        params: params.to_vec(),
                    },
                    self.allow_zstd,
                )
                .await?;

            let mut columns = Vec::new();
            let mut rows = Vec::new();
            loop {
                let frame = self
                    .stream
                    .read_frame_limited(MAX_PAYLOAD_LEN, self.allow_zstd)
                    .await?
                    .ok_or_else(|| anyhow!("RustSQL 执行 SQL 时连接被远端关闭"))?;
                match frame {
                    WireMessage::ResultHeader { columns: cols, .. } => {
                        columns = cols;
                    }
                    WireMessage::RowChunk { rows: chunk, .. } => {
                        rows.extend(chunk);
                    }
                    WireMessage::ResultEnd {
                        rows_affected,
                        last_insert_rowid,
                        ..
                    } => {
                        return Ok(QueryOutput {
                            columns,
                            rows,
                            rows_affected,
                            last_insert_rowid,
                        });
                    }
                    WireMessage::Error(e) => return Err(anyhow::Error::new(e)),
                    other => {
                        return Err(anyhow!(
                            "RustSQL 查询返回意外帧 {:?}",
                            other.msg_type()
                        ));
                    }
                }
            }
        })
        .await
        .map_err(|_| anyhow!("RustSQL 执行 SQL 超时"))?
    }

    pub async fn execute(&mut self, sql: &str, params: &[SqlValue]) -> Result<u64> {
        let out = self.query(sql, params, EngineHint::Sqlite).await?;
        Ok(out.rows_affected)
    }

    /// Begin a streaming query on the wire (single SQLite WAL snapshot).
    /// Call `next_query_chunk()` repeatedly until it returns `Ok(None)`.
    pub async fn begin_query_stream(
        &mut self,
        sql: &str,
        params: &[SqlValue],
        hint: EngineHint,
    ) -> Result<Vec<WireColumn>> {
        tokio::time::timeout(
            self.io_timeout,
            self.stream.write_frame(
                &WireMessage::Query {
                    hint,
                    sql: sql.to_string(),
                    params: params.to_vec(),
                },
                self.allow_zstd,
            ),
        )
        .await
        .map_err(|_| anyhow!("RustSQL 发送流式查询超时"))??;

        let frame = tokio::time::timeout(
            self.io_timeout,
            self.stream
                .read_frame_limited(MAX_PAYLOAD_LEN, self.allow_zstd),
        )
        .await
        .map_err(|_| anyhow!("RustSQL 读取查询头超时"))??
        .ok_or_else(|| anyhow!("RustSQL 流式查询时连接被远端关闭"))?;

        match frame {
            WireMessage::ResultHeader { columns, .. } => {
                self.stream_ended = false;
                Ok(columns)
            }
            WireMessage::ResultEnd { .. } => {
                self.stream_ended = true;
                Ok(Vec::new())
            }
            WireMessage::Error(e) => {
                self.stream_ended = true;
                Err(anyhow::Error::new(e))
            }
            other => {
                self.stream_ended = true;
                Err(anyhow!(
                    "RustSQL 流式查询期望 ResultHeader，实际 {:?}",
                    other.msg_type()
                ))
            }
        }
    }

    /// Read the next `RowChunk` of an active streaming query; returns `Ok(None)` on `ResultEnd`.
    pub async fn next_query_chunk(&mut self) -> Result<Option<Vec<Vec<SqlValue>>>> {
        if self.stream_ended {
            return Ok(None);
        }
        let frame = tokio::time::timeout(
            self.io_timeout,
            self.stream
                .read_frame_limited(MAX_PAYLOAD_LEN, self.allow_zstd),
        )
        .await
        .map_err(|_| anyhow!("RustSQL 读取流式数据块超时"))??
        .ok_or_else(|| anyhow!("RustSQL 流式查询中途连接被远端关闭"))?;

        match frame {
            WireMessage::RowChunk { rows, .. } => Ok(Some(rows)),
            WireMessage::ResultEnd { .. } => {
                self.stream_ended = true;
                Ok(None)
            }
            WireMessage::Error(e) => {
                self.stream_ended = true;
                Err(anyhow::Error::new(e))
            }
            other => {
                self.stream_ended = true;
                Err(anyhow!(
                    "RustSQL 流式查询返回意外帧 {:?}",
                    other.msg_type()
                ))
            }
        }
    }

    pub async fn cdc_status(&mut self) -> Result<CdcStatus> {
        tokio::time::timeout(self.io_timeout, async {
            self.stream.write_frame(&WireMessage::CdcStatus, false).await?;
            match self
                .stream
                .read_frame_limited(MAX_PAYLOAD_LEN, self.allow_zstd)
                .await?
            {
                Some(WireMessage::CdcStatusResp(st)) => Ok(st),
                Some(WireMessage::Error(e)) => Err(anyhow::Error::new(e)),
                Some(other) => Err(anyhow!(
                    "CdcStatus 期望 CdcStatusResp，实际 {:?}",
                    other.msg_type()
                )),
                None => Err(anyhow!("RustSQL 连接已关闭")),
            }
        })
        .await
        .map_err(|_| anyhow!("RustSQL CdcStatus 超时"))?
    }

    pub async fn cdc_fetch(
        &mut self,
        after_event_id: u64,
        tables: &[String],
        limit: u32,
        wait_ms: u32,
    ) -> Result<CdcBatch> {
        let read_timeout = self
            .io_timeout
            .max(Duration::from_millis((wait_ms as u64).saturating_add(10_000)));
        tokio::time::timeout(read_timeout, async {
            self.stream
                .write_frame(
                    &WireMessage::CdcFetch {
                        after_event_id,
                        tables: tables.to_vec(),
                        limit,
                        wait_ms,
                    },
                    false,
                )
                .await?;
            match self
                .stream
                .read_frame_limited(MAX_PAYLOAD_LEN, self.allow_zstd)
                .await?
            {
                Some(WireMessage::CdcBatch(batch)) => Ok(batch),
                Some(WireMessage::Error(e)) => Err(anyhow::Error::new(e)),
                Some(other) => Err(anyhow!(
                    "CdcFetch 期望 CdcBatch，实际 {:?}",
                    other.msg_type()
                )),
                None => Err(anyhow!("RustSQL 连接已关闭")),
            }
        })
        .await
        .map_err(|_| anyhow!("RustSQL CdcFetch 超时"))?
    }
}

#[derive(Debug)]
struct NoCertVerify;

impl ServerCertVerifier for NoCertVerify {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> std::result::Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        vec![
            SignatureScheme::RSA_PKCS1_SHA256,
            SignatureScheme::RSA_PKCS1_SHA384,
            SignatureScheme::RSA_PKCS1_SHA512,
            SignatureScheme::ECDSA_NISTP256_SHA256,
            SignatureScheme::ECDSA_NISTP384_SHA384,
            SignatureScheme::RSA_PSS_SHA256,
            SignatureScheme::RSA_PSS_SHA384,
            SignatureScheme::RSA_PSS_SHA512,
            SignatureScheme::ED25519,
        ]
    }
}

fn build_tls_client_config(mode: TlsMode, ca_pem: Option<&str>) -> Result<Arc<ClientConfig>> {
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    if mode == TlsMode::Insecure {
        let cfg = ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()?
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(NoCertVerify))
            .with_no_client_auth();
        return Ok(Arc::new(cfg));
    }

    let mut roots = RootCertStore::empty();
    roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    if let Some(raw_pem) = ca_pem.map(str::trim).filter(|s| !s.is_empty()) {
        let pem_text = rustcdc_protocol::validate_rustsql_inline_ca_pem(raw_pem)
            .map_err(|e| anyhow!("FATAL_POLICY_ERROR: {}", e))?;
        let ders = parse_pem_certificates(&pem_text)?;
        if ders.is_empty() {
            return Err(anyhow!("提供的 RustSQL ca_pem 中未解析到任何有效证书"));
        }
        for der in ders {
            roots
                .add(der)
                .map_err(|e| anyhow!("加载 RustSQL CA 证书失败: {}", e))?;
        }
    }
    let cfg = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()?
        .with_root_certificates(roots)
        .with_no_client_auth();
    Ok(Arc::new(cfg))
}

/// Minimal dependency-free PEM CERTIFICATE block parser (no extra rustls-pemfile crate needed).
pub fn parse_pem_certificates(pem: &str) -> Result<Vec<CertificateDer<'static>>> {
    let mut out = Vec::new();
    let mut in_cert = false;
    let mut b64 = String::new();
    for line in pem.lines() {
        let t = line.trim();
        if t == "-----BEGIN CERTIFICATE-----" {
            in_cert = true;
            b64.clear();
        } else if t == "-----END CERTIFICATE-----" && in_cert {
            in_cert = false;
            let decoded = base64_decode_pem(&b64)?;
            out.push(CertificateDer::from(decoded));
            b64.clear();
        } else if in_cert {
            b64.push_str(t);
        }
    }
    Ok(out)
}

fn base64_decode_pem(s: &str) -> Result<Vec<u8>> {
    fn val(b: u8) -> Option<u8> {
        match b {
            b'A'..=b'Z' => Some(b - b'A'),
            b'a'..=b'z' => Some(b - b'a' + 26),
            b'0'..=b'9' => Some(b - b'0' + 52),
            b'+' => Some(62),
            b'/' => Some(63),
            _ => None,
        }
    }
    let clean: Vec<u8> = s.bytes().filter(|b| !b.is_ascii_whitespace()).collect();
    if !clean.len().is_multiple_of(4) {
        return Err(anyhow!("无效的 PEM Base64 长度"));
    }
    let mut out = Vec::with_capacity(clean.len() * 3 / 4);
    for chunk in clean.as_chunks::<4>().0 {
        let a = val(chunk[0]).ok_or_else(|| anyhow!("无效的 PEM Base64 字符"))?;
        let b = val(chunk[1]).ok_or_else(|| anyhow!("无效的 PEM Base64 字符"))?;
        out.push((a << 2) | (b >> 4));
        if chunk[2] != b'=' {
            let c = val(chunk[2]).ok_or_else(|| anyhow!("无效的 PEM Base64 字符"))?;
            out.push((b << 4) | (c >> 2));
            if chunk[3] != b'=' {
                let d = val(chunk[3]).ok_or_else(|| anyhow!("无效的 PEM Base64 字符"))?;
                out.push((c << 6) | d);
            }
        }
    }
    Ok(out)
}

pub async fn write_wire_message<W: AsyncWrite + Unpin>(
    writer: &mut W,
    msg: &WireMessage,
    allow_zstd: bool,
) -> Result<()> {
    let mut flags = 0u8;
    let raw_payload = encode_wire_payload(msg, &mut flags)?;
    if raw_payload.len() > MAX_PAYLOAD_LEN {
        return Err(anyhow!(
            "RustSQL 帧长度 {} 超出上限 {}",
            raw_payload.len(),
            MAX_PAYLOAD_LEN
        ));
    }
    let payload = if allow_zstd && raw_payload.len() >= ZSTD_COMPRESS_THRESHOLD {
        match zstd::bulk::compress(&raw_payload, 1) {
            Ok(compressed) if compressed.len() < raw_payload.len() => {
                flags |= FLAG_COMPRESSED;
                compressed
            }
            _ => raw_payload,
        }
    } else {
        raw_payload
    };

    let mut header = [0u8; FRAME_HEADER_LEN];
    header[0] = FRAME_MAGIC[0];
    header[1] = FRAME_MAGIC[1];
    header[2] = msg.msg_type() as u8;
    header[3] = flags;
    header[4..8].copy_from_slice(&(payload.len() as u32).to_be_bytes());

    writer.write_all(&header).await?;
    if !payload.is_empty() {
        writer.write_all(&payload).await?;
    }
    writer.flush().await?;
    Ok(())
}

pub async fn read_wire_message_limited<R: AsyncRead + Unpin>(
    reader: &mut R,
    max_payload_len: usize,
    allow_compressed: bool,
) -> Result<Option<WireMessage>> {
    let mut header = [0u8; FRAME_HEADER_LEN];
    match reader.read_exact(&mut header).await {
        Ok(_) => {}
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(e.into()),
    }
    if header[0] != FRAME_MAGIC[0] || header[1] != FRAME_MAGIC[1] {
        return Err(anyhow!(
            "非法的 RustSQL 帧魔数: {:02x} {:02x}",
            header[0],
            header[1]
        ));
    }
    let msg_type = MsgType::from_u8(header[2])
        .ok_or_else(|| anyhow!("未知的 RustSQL 协议消息类型: 0x{:02x}", header[2]))?;
    let flags = header[3];
    let payload_len = u32::from_be_bytes([header[4], header[5], header[6], header[7]]) as usize;
    if payload_len > max_payload_len {
        return Err(anyhow!(
            "RustSQL 帧负载 {} 超出上限 {}",
            payload_len,
            max_payload_len
        ));
    }
    if (flags & FLAG_COMPRESSED) != 0 && !allow_compressed {
        return Err(anyhow!("RustSQL 握手阶段拒绝压缩帧"));
    }
    let mut payload = vec![0u8; payload_len];
    if payload_len > 0 {
        reader.read_exact(&mut payload).await?;
    }
    let decoded_payload = if (flags & FLAG_COMPRESSED) != 0 {
        decompress_zstd_bounded(&payload, max_payload_len)?
    } else {
        payload
    };
    decode_wire_payload(msg_type, flags, &decoded_payload).map(Some)
}

fn decompress_zstd_bounded(compressed: &[u8], max_bytes: usize) -> Result<Vec<u8>> {
    let decoder = zstd::stream::read::Decoder::new(compressed)
        .map_err(|e| anyhow!("RustSQL Zstd 解压初始化失败: {}", e))?;
    let mut limited = decoder.take((max_bytes as u64).saturating_add(1));
    let mut out = Vec::new();
    limited
        .read_to_end(&mut out)
        .map_err(|e| anyhow!("RustSQL Zstd 解压失败: {}", e))?;
    if out.len() > max_bytes {
        return Err(anyhow!("RustSQL Zstd 解压后超出长度上限 {}", max_bytes));
    }
    Ok(out)
}

fn encode_wire_payload(msg: &WireMessage, flags: &mut u8) -> Result<Vec<u8>> {
    let mut buf = BytesMut::new();
    match msg {
        WireMessage::AuthHello {
            proto_version,
            username,
            database,
            client_caps,
        } => {
            buf.put_u16(*proto_version);
            put_str(&mut buf, username);
            put_str(&mut buf, database);
            buf.put_u32(*client_caps);
        }
        WireMessage::AuthChallenge {
            nonce,
            server_version,
            server_caps,
        } => {
            buf.put_slice(nonce);
            put_str(&mut buf, server_version);
            buf.put_u32(*server_caps);
        }
        WireMessage::AuthResponse { auth_mac } => {
            buf.put_slice(auth_mac);
        }
        WireMessage::AuthOk {
            session_id,
            database,
        } => {
            buf.put_u64(*session_id);
            put_str(&mut buf, database);
        }
        WireMessage::Query { hint, sql, params } => {
            buf.put_u8(*hint as u8);
            put_str(&mut buf, sql);
            if params.is_empty() {
                buf.put_u8(0);
            } else {
                buf.put_u8(1);
                buf.put_u32(params.len() as u32);
                for v in params {
                    put_value(&mut buf, v);
                }
            }
        }
        WireMessage::ResultHeader { engine, columns } => {
            buf.put_u8(*engine);
            buf.put_u32(columns.len() as u32);
            for c in columns {
                put_str(&mut buf, &c.name);
                put_str(&mut buf, &c.decl_type);
            }
        }
        WireMessage::RowChunk { rows, more } => {
            if *more {
                *flags |= FLAG_MORE;
            }
            buf.put_u32(rows.len() as u32);
            let col_count = rows.first().map_or(0, Vec::len);
            buf.put_u32(col_count as u32);
            for r in rows {
                for v in r {
                    put_value(&mut buf, v);
                }
            }
        }
        WireMessage::ResultEnd {
            engine,
            rows_affected,
            last_insert_rowid,
            total_rows,
            elapsed_us,
        } => {
            buf.put_u8(*engine);
            buf.put_u64(*rows_affected);
            buf.put_i64(*last_insert_rowid);
            buf.put_u64(*total_rows);
            buf.put_u64(*elapsed_us);
        }
        WireMessage::Error(err) => {
            buf.put_u32(err.code);
            buf.put_i32(err.sqlite_code);
            put_str(&mut buf, &err.message);
        }
        WireMessage::Ping | WireMessage::Pong | WireMessage::CdcStatus => {}
        WireMessage::UseDb { database } => {
            put_str(&mut buf, database);
        }
        WireMessage::CdcStatusResp(st) => {
            buf.put_u8(u8::from(st.enabled));
            put_str(&mut buf, &st.db_uuid);
            buf.put_u64(st.min_event_id);
            buf.put_u64(st.latest_event_id);
            buf.put_u64(st.pruned_through_id);
            buf.put_u64(st.committed_seq);
            buf.put_u64(st.retention_secs);
        }
        WireMessage::CdcFetch {
            after_event_id,
            tables,
            limit,
            wait_ms,
        } => {
            buf.put_u64(*after_event_id);
            buf.put_u32(tables.len() as u32);
            for t in tables {
                put_str(&mut buf, t);
            }
            buf.put_u32(*limit);
            buf.put_u32(*wait_ms);
        }
        WireMessage::CdcBatch(batch) => {
            put_str(&mut buf, &batch.db_uuid);
            buf.put_u64(batch.latest_event_id);
            buf.put_u64(batch.pruned_through_id);
            let mut bflags = 0u8;
            if batch.gap_detected {
                bflags |= 0x01;
            }
            if batch.has_more {
                bflags |= 0x02;
            }
            buf.put_u8(bflags);
            buf.put_u32(batch.events.len() as u32);
            for ev in &batch.events {
                buf.put_u64(ev.event_id);
                buf.put_u64(ev.committed_seq);
                buf.put_i64(ev.ts_ms);
                put_str(&mut buf, &ev.table);
                buf.put_u8(ev.op as u8);
                buf.put_i64(ev.rowid);
                buf.put_i64(ev.old_rowid);
                buf.put_u32(ev.columns.len() as u32);
                for c in &ev.columns {
                    put_str(&mut buf, c);
                }
                let mut pflags = 0u8;
                if ev.before.is_some() {
                    pflags |= 0x01;
                }
                if ev.after.is_some() {
                    pflags |= 0x02;
                }
                if ev.ddl_sql.is_some() {
                    pflags |= 0x04;
                }
                buf.put_u8(pflags);
                if let Some(vals) = &ev.before {
                    buf.put_u32(vals.len() as u32);
                    for v in vals {
                        put_value(&mut buf, v);
                    }
                }
                if let Some(vals) = &ev.after {
                    buf.put_u32(vals.len() as u32);
                    for v in vals {
                        put_value(&mut buf, v);
                    }
                }
                if let Some(sql) = &ev.ddl_sql {
                    put_str(&mut buf, sql);
                }
            }
        }
    }
    Ok(buf.to_vec())
}

fn decode_wire_payload(msg_type: MsgType, flags: u8, data: &[u8]) -> Result<WireMessage> {
    let mut cur = data;
    match msg_type {
        MsgType::AuthHello => Ok(WireMessage::AuthHello {
            proto_version: get_u16(&mut cur)?,
            username: get_str(&mut cur)?,
            database: get_str(&mut cur)?,
            client_caps: get_u32(&mut cur)?,
        }),
        MsgType::AuthChallenge => Ok(WireMessage::AuthChallenge {
            nonce: get_bytes32(&mut cur)?,
            server_version: get_str(&mut cur)?,
            server_caps: get_u32(&mut cur)?,
        }),
        MsgType::AuthResponse => Ok(WireMessage::AuthResponse {
            auth_mac: get_bytes32(&mut cur)?,
        }),
        MsgType::AuthOk => Ok(WireMessage::AuthOk {
            session_id: get_u64(&mut cur)?,
            database: get_str(&mut cur)?,
        }),
        MsgType::Query => {
            let hint = match get_u8(&mut cur)? {
                1 => EngineHint::Olap,
                2 => EngineHint::Sqlite,
                _ => EngineHint::Auto,
            };
            let sql = get_str(&mut cur)?;
            let mode = get_u8(&mut cur)?;
            let mut params = Vec::new();
            if mode == 1 {
                let n = get_u32(&mut cur)? as usize;
                if n > cur.len() {
                    return Err(anyhow!("Query param count exceeds frame bounds"));
                }
                params.reserve(n);
                for _ in 0..n {
                    params.push(get_value(&mut cur)?);
                }
            }
            Ok(WireMessage::Query { hint, sql, params })
        }
        MsgType::ResultHeader => {
            let engine = get_u8(&mut cur)?;
            let col_count = get_u32(&mut cur)? as usize;
            if col_count > cur.len() / 8 {
                return Err(anyhow!("ResultHeader col_count exceeds frame bounds"));
            }
            let mut columns = Vec::with_capacity(col_count);
            for _ in 0..col_count {
                columns.push(WireColumn {
                    name: get_str(&mut cur)?,
                    decl_type: get_str(&mut cur)?,
                });
            }
            Ok(WireMessage::ResultHeader { engine, columns })
        }
        MsgType::RowChunk => {
            const MAX_ROW_CHUNK_CELLS: usize = 1_000_000;
            if (flags & FLAG_ARROW_IPC) != 0 {
                return Err(anyhow!("unexpected Arrow IPC RowChunk frame"));
            }
            let more = (flags & FLAG_MORE) != 0;
            let row_count = get_u32(&mut cur)? as usize;
            let col_count = get_u32(&mut cur)? as usize;
            if row_count > 0 && col_count == 0 {
                return Err(anyhow!("RowChunk invalid dimensions"));
            }
            let cell_count = row_count
                .checked_mul(col_count)
                .ok_or_else(|| anyhow!("RowChunk dimensions overflow"))?;
            if cell_count > MAX_ROW_CHUNK_CELLS {
                return Err(anyhow!(
                    "RowChunk cell count {} exceeds safety cap {}",
                    cell_count,
                    MAX_ROW_CHUNK_CELLS
                ));
            }
            if cell_count > cur.len() {
                return Err(anyhow!("RowChunk cells exceed frame bounds"));
            }
            let mut rows = Vec::with_capacity(row_count);
            for _ in 0..row_count {
                let mut row = Vec::with_capacity(col_count);
                for _ in 0..col_count {
                    row.push(get_value(&mut cur)?);
                }
                rows.push(row);
            }
            Ok(WireMessage::RowChunk { rows, more })
        }
        MsgType::ResultEnd => Ok(WireMessage::ResultEnd {
            engine: get_u8(&mut cur)?,
            rows_affected: get_u64(&mut cur)?,
            last_insert_rowid: get_i64(&mut cur)?,
            total_rows: get_u64(&mut cur)?,
            elapsed_us: get_u64(&mut cur)?,
        }),
        MsgType::Error => Ok(WireMessage::Error(ServerWireError {
            code: get_u32(&mut cur)?,
            sqlite_code: get_i32(&mut cur)?,
            message: get_str(&mut cur)?,
        })),
        MsgType::Ping => Ok(WireMessage::Ping),
        MsgType::Pong => Ok(WireMessage::Pong),
        MsgType::UseDb => Ok(WireMessage::UseDb {
            database: get_str(&mut cur)?,
        }),
        MsgType::CdcStatus => Ok(WireMessage::CdcStatus),
        MsgType::CdcStatusResp => Ok(WireMessage::CdcStatusResp(CdcStatus {
            enabled: get_u8(&mut cur)? != 0,
            db_uuid: get_str(&mut cur)?,
            min_event_id: get_u64(&mut cur)?,
            latest_event_id: get_u64(&mut cur)?,
            pruned_through_id: get_u64(&mut cur)?,
            committed_seq: get_u64(&mut cur)?,
            retention_secs: get_u64(&mut cur)?,
        })),
        MsgType::CdcFetch => {
            let after_event_id = get_u64(&mut cur)?;
            let table_count = get_u32(&mut cur)? as usize;
            if table_count > cur.len() / 4 {
                return Err(anyhow!("CdcFetch table_count exceeds frame bounds"));
            }
            let mut tables = Vec::with_capacity(table_count);
            for _ in 0..table_count {
                tables.push(get_str(&mut cur)?);
            }
            let limit = get_u32(&mut cur)?;
            let wait_ms = get_u32(&mut cur)?;
            Ok(WireMessage::CdcFetch {
                after_event_id,
                tables,
                limit,
                wait_ms,
            })
        }
        MsgType::CdcBatch => {
            let db_uuid = get_str(&mut cur)?;
            let latest_event_id = get_u64(&mut cur)?;
            let pruned_through_id = get_u64(&mut cur)?;
            let bflags = get_u8(&mut cur)?;
            let gap_detected = (bflags & 0x01) != 0;
            let has_more = (bflags & 0x02) != 0;
            let event_count = get_u32(&mut cur)? as usize;
            if event_count > cur.len() / 50 {
                return Err(anyhow!("CdcBatch event_count exceeds frame bounds"));
            }
            let mut events = Vec::with_capacity(event_count);
            for _ in 0..event_count {
                let event_id = get_u64(&mut cur)?;
                let committed_seq = get_u64(&mut cur)?;
                let ts_ms = get_i64(&mut cur)?;
                let table = get_str(&mut cur)?;
                let op_raw = get_u8(&mut cur)?;
                let op = CdcOp::from_u8(op_raw)
                    .ok_or_else(|| anyhow!("invalid CdcOp tag: {}", op_raw))?;
                let rowid = get_i64(&mut cur)?;
                let old_rowid = get_i64(&mut cur)?;
                let col_count = get_u32(&mut cur)? as usize;
                if col_count > cur.len() / 4 {
                    return Err(anyhow!("CdcEvent col_count exceeds frame bounds"));
                }
                let mut columns = Vec::with_capacity(col_count);
                for _ in 0..col_count {
                    columns.push(get_str(&mut cur)?);
                }
                let pflags = get_u8(&mut cur)?;
                let before = if (pflags & 0x01) != 0 {
                    let n = get_u32(&mut cur)? as usize;
                    if n > cur.len() {
                        return Err(anyhow!("CdcEvent before count exceeds frame bounds"));
                    }
                    let mut vals = Vec::with_capacity(n);
                    for _ in 0..n {
                        vals.push(get_value(&mut cur)?);
                    }
                    Some(vals)
                } else {
                    None
                };
                let after = if (pflags & 0x02) != 0 {
                    let n = get_u32(&mut cur)? as usize;
                    if n > cur.len() {
                        return Err(anyhow!("CdcEvent after count exceeds frame bounds"));
                    }
                    let mut vals = Vec::with_capacity(n);
                    for _ in 0..n {
                        vals.push(get_value(&mut cur)?);
                    }
                    Some(vals)
                } else {
                    None
                };
                let ddl_sql = if (pflags & 0x04) != 0 {
                    Some(get_str(&mut cur)?)
                } else {
                    None
                };
                events.push(CdcEvent {
                    event_id,
                    committed_seq,
                    ts_ms,
                    table,
                    op,
                    rowid,
                    old_rowid,
                    columns,
                    before,
                    after,
                    ddl_sql,
                });
            }
            Ok(WireMessage::CdcBatch(CdcBatch {
                db_uuid,
                latest_event_id,
                pruned_through_id,
                gap_detected,
                has_more,
                events,
            }))
        }
        other => Err(anyhow!("客户端未处理的消息类型 {:?}", other)),
    }
}

fn put_str(buf: &mut BytesMut, s: &str) {
    buf.put_u32(s.len() as u32);
    buf.put_slice(s.as_bytes());
}

fn put_bytes(buf: &mut BytesMut, b: &[u8]) {
    buf.put_u32(b.len() as u32);
    buf.put_slice(b);
}

fn put_value(buf: &mut BytesMut, val: &SqlValue) {
    match val {
        SqlValue::Null => buf.put_u8(0),
        SqlValue::Integer(v) => {
            buf.put_u8(1);
            buf.put_i64(*v);
        }
        SqlValue::Real(v) => {
            buf.put_u8(2);
            buf.put_f64(*v);
        }
        SqlValue::Text(s) => {
            buf.put_u8(3);
            put_str(buf, s);
        }
        SqlValue::Blob(b) => {
            buf.put_u8(4);
            put_bytes(buf, b);
        }
    }
}

fn ensure_rem(cur: &[u8], n: usize) -> Result<()> {
    if cur.len() < n {
        return Err(anyhow!(
            "RustSQL 协议帧提前结束：需要 {} 字节，剩余 {}",
            n,
            cur.len()
        ));
    }
    Ok(())
}

fn get_u8(cur: &mut &[u8]) -> Result<u8> {
    ensure_rem(cur, 1)?;
    Ok(cur.get_u8())
}

fn get_u16(cur: &mut &[u8]) -> Result<u16> {
    ensure_rem(cur, 2)?;
    Ok(cur.get_u16())
}

fn get_u32(cur: &mut &[u8]) -> Result<u32> {
    ensure_rem(cur, 4)?;
    Ok(cur.get_u32())
}

fn get_i32(cur: &mut &[u8]) -> Result<i32> {
    ensure_rem(cur, 4)?;
    Ok(cur.get_i32())
}

fn get_u64(cur: &mut &[u8]) -> Result<u64> {
    ensure_rem(cur, 8)?;
    Ok(cur.get_u64())
}

fn get_i64(cur: &mut &[u8]) -> Result<i64> {
    ensure_rem(cur, 8)?;
    Ok(cur.get_i64())
}

fn get_f64(cur: &mut &[u8]) -> Result<f64> {
    ensure_rem(cur, 8)?;
    Ok(cur.get_f64())
}

fn get_bytes32(cur: &mut &[u8]) -> Result<[u8; 32]> {
    ensure_rem(cur, 32)?;
    let mut out = [0u8; 32];
    cur.copy_to_slice(&mut out);
    Ok(out)
}

fn get_bytes(cur: &mut &[u8]) -> Result<Vec<u8>> {
    let len = get_u32(cur)? as usize;
    ensure_rem(cur, len)?;
    let mut out = vec![0u8; len];
    cur.copy_to_slice(&mut out);
    Ok(out)
}

fn get_str(cur: &mut &[u8]) -> Result<String> {
    let bytes = get_bytes(cur)?;
    String::from_utf8(bytes).map_err(|e| anyhow!("RustSQL 帧内非 UTF-8 字符串: {}", e))
}

fn get_value(cur: &mut &[u8]) -> Result<SqlValue> {
    match get_u8(cur)? {
        0 => Ok(SqlValue::Null),
        1 => Ok(SqlValue::Integer(get_i64(cur)?)),
        2 => Ok(SqlValue::Real(get_f64(cur)?)),
        3 => Ok(SqlValue::Text(get_str(cur)?)),
        4 => Ok(SqlValue::Blob(get_bytes(cur)?)),
        other => Err(anyhow!("非法的 RustSQL SqlValue tag: {}", other)),
    }
}
