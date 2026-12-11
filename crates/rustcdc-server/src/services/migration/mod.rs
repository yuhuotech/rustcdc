//! Multi-cloud read-only migration assistant engine.
//!
//! Supports strictly read-only discovery & conversion from:
//! - Tencent Cloud WeData Data Integration (`tencent_wedata`)
//! - Alibaba Cloud DataWorks Data Integration (`aliyun_dataworks`)
//! - Alibaba Cloud DTS Data Transmission Service (`aliyun_dts`)
//!
//! Credentials are stored encrypted in RustCDC's metadata DB (`migration_profiles`) via
//! `CryptoService`, never loaded from `.env`. Imported tasks are always created as
//! unsubmitted drafts (`status = 'draft'`, `is_submitted = false`).

pub mod aliyun_acs3;
pub mod aliyun_dataworks;
pub mod aliyun_dts;
pub mod tencent_wedata;

use anyhow::{anyhow, Context, Result};
use chrono::{DateTime, NaiveDateTime, TimeZone, Utc};
use chrono_tz::Asia::Shanghai;
use regex::Regex;
use rustcdc_protocol::{
    DatabaseTableRule, DdlPolicyConfig, OfflineScheduleConfig, ReadMode, RealtimeRuntimeConfig,
    SelectedTableRef, StartupMode, StartupPosition,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap};
use std::net::{Ipv4Addr, Ipv6Addr};
use std::str::FromStr;

pub const MAX_CLOUD_RESPONSE_BYTES: usize = 16 * 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MigrationProvider {
    TencentWedata,
    AliyunDataworks,
    AliyunDts,
}

impl MigrationProvider {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::TencentWedata => "tencent_wedata",
            Self::AliyunDataworks => "aliyun_dataworks",
            Self::AliyunDts => "aliyun_dts",
        }
    }

    pub fn display_name(&self) -> &'static str {
        match self {
            Self::TencentWedata => "腾讯云 WeData",
            Self::AliyunDataworks => "阿里云 DataWorks",
            Self::AliyunDts => "阿里云 DTS",
        }
    }

    pub fn default_region(&self) -> &'static str {
        match self {
            Self::TencentWedata => "ap-shanghai",
            Self::AliyunDataworks | Self::AliyunDts => "cn-hangzhou",
        }
    }

    pub fn allowed_endpoint_suffixes(&self) -> &'static [&'static str] {
        match self {
            Self::TencentWedata => &[".tencentcloudapi.com"],
            Self::AliyunDataworks | Self::AliyunDts => &[".aliyuncs.com"],
        }
    }

    pub fn default_host(&self, region: &str) -> String {
        match self {
            Self::TencentWedata => "wedata.tencentcloudapi.com".to_string(),
            Self::AliyunDataworks => format!("dataworks.{}.aliyuncs.com", region),
            Self::AliyunDts => format!("dts.{}.aliyuncs.com", region),
        }
    }

    pub fn parse_str(raw: &str) -> Result<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "tencent_wedata" | "wedata" => Ok(Self::TencentWedata),
            "aliyun_dataworks" | "dataworks" => Ok(Self::AliyunDataworks),
            "aliyun_dts" | "dts" => Ok(Self::AliyunDts),
            other => Err(anyhow!(
                "不支持的迁移来源平台 '{}'（支持：tencent_wedata / aliyun_dataworks / aliyun_dts）",
                other
            )),
        }
    }
}

#[derive(Clone, Serialize, Deserialize, zeroize::Zeroize, zeroize::ZeroizeOnDrop)]
pub struct MigrationCredentials {
    pub access_key_id: String,
    pub access_key_secret: String,
    #[serde(default)]
    pub security_token: Option<String>,
}

impl std::fmt::Debug for MigrationCredentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MigrationCredentials")
            .field("access_key_id", &self.access_key_id)
            .field("access_key_secret", &"***REDACTED***")
            .field(
                "security_token",
                &self.security_token.as_ref().map(|_| "***REDACTED***"),
            )
            .finish()
    }
}

#[derive(Debug, Clone)]
pub struct MigrationConnectionConfig {
    pub provider: MigrationProvider,
    pub region: String,
    pub endpoint: Option<String>,
    pub project_ref: String,
    pub credentials: MigrationCredentials,
    pub extra: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExternalProject {
    pub id: String,
    pub name: String,
    pub display_name: String,
    #[serde(default)]
    pub status: Option<String>,
    #[serde(default)]
    pub description: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TestConnectionResult {
    pub ok: bool,
    pub provider: String,
    pub message: String,
    #[serde(default)]
    pub projects: Vec<ExternalProject>,
    #[serde(default)]
    pub task_count_hint: Option<usize>,
    #[serde(default)]
    pub datasource_count_hint: Option<usize>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExternalDataSource {
    pub external_id: String,
    pub name: String,
    pub raw_type: String,
    pub engine_type: Option<String>,
    pub host: Option<String>,
    pub port: Option<i64>,
    pub database: Option<String>,
    #[serde(default)]
    pub env_hint: Option<String>,
    #[serde(default)]
    pub matched_local_ds_id: Option<i64>,
    #[serde(default)]
    pub matched_local_ds_name: Option<String>,
    #[serde(default)]
    pub match_reason: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExternalTaskSummary {
    pub external_id: String,
    pub name: String,
    pub provider: String,
    pub sync_mode: String, // "realtime" | "offline"
    pub task_type: String, // "whole_db" | "single_table" | "sharding"
    pub raw_task_type: String,
    pub source_engine: Option<String>,
    pub target_engine: Option<String>,
    pub source_raw_type: String,
    pub target_raw_type: String,
    pub source_ds_id: Option<String>,
    pub source_ds_name: Option<String>,
    pub target_ds_id: Option<String>,
    pub target_ds_name: Option<String>,
    pub status: String,
    pub owner: Option<String>,
    pub create_time: Option<String>,
    pub update_time: Option<String>,
    pub current_sync_position: Option<String>,
    pub business_latency_ms: Option<i64>,
    pub description: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DiscoverInventoryResult {
    pub provider: String,
    pub region: String,
    pub project_ref: String,
    pub tasks: Vec<ExternalTaskSummary>,
    pub external_data_sources: Vec<ExternalDataSource>,
    pub total_tasks: usize,
    pub warnings: Vec<String>,
}

#[derive(Debug, Clone)]
pub struct LocalDataSourceInfo {
    pub id: i64,
    pub name: String,
    pub engine_type: String,
    pub allowed_role: String,
    pub host: String,
    pub port: i64,
    pub database_name: String,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct CutoverOptions {
    #[serde(default = "default_cutover_mode")]
    pub mode: String, // "from_sync_position" | "custom_timestamp" | "latest" | "initial_snapshot"
    #[serde(default = "default_backtrack_minutes")]
    pub backtrack_minutes: i64,
    #[serde(default)]
    pub custom_timestamp_ms: Option<i64>,
}

fn default_cutover_mode() -> String {
    "from_sync_position".to_string()
}

fn default_backtrack_minutes() -> i64 {
    5
}

impl Default for CutoverOptions {
    fn default() -> Self {
        Self {
            mode: default_cutover_mode(),
            backtrack_minutes: default_backtrack_minutes(),
            custom_timestamp_ms: None,
        }
    }
}

#[derive(Debug, Clone)]
pub struct ConversionOptions {
    pub ds_mapping: HashMap<String, i64>,
    pub local_ds_by_id: HashMap<i64, LocalDataSourceInfo>,
    pub cutover: CutoverOptions,
    pub resource_group_id: Option<i64>,
    pub name_prefix: String,
    pub name_suffix: String,
    pub existing_task_names: std::collections::HashSet<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConvertedTaskPreview {
    pub external_id: String,
    pub external_name: String,
    pub provider: String,
    pub name: String,
    pub description: String,
    pub sync_mode: String,
    pub task_type: String,
    pub source_engine: String,
    pub target_engine: String,
    pub source_ds_id: Option<i64>,
    pub target_ds_id: Option<i64>,
    pub source_external_ds_id: Option<String>,
    pub source_external_ds_name: Option<String>,
    pub target_external_ds_id: Option<String>,
    pub target_external_ds_name: Option<String>,
    pub resource_group_id: Option<i64>,
    pub config: Value,
    pub schedule: Option<Value>,
    pub warnings: Vec<String>,
    pub errors: Vec<String>,
    pub can_import: bool,
    pub cutover_summary: Value,
    pub table_count_hint: usize,
    pub field_mapping_count: usize,
    pub name_exists_locally: bool,
}

/// Strictly validates a cloud region slug (`^[a-z0-9-]+$` after trimming/lowercasing)
/// to prevent URL authority/host injection (e.g. `x@169.254.169.254/#`).
pub fn validate_cloud_region(region: &str) -> Result<String> {
    let norm = region.trim().to_ascii_lowercase();
    if norm.is_empty()
        || norm.len() > 64
        || norm.starts_with('-')
        || norm.ends_with('-')
        || !norm
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
    {
        return Err(anyhow!(
            "无效的云端区域标识 '{}'（仅允许小写字母、数字和连字符，长度 1-64）",
            region.trim()
        ));
    }
    Ok(norm)
}

fn is_forbidden_cloud_host(host: &str) -> bool {
    let h = host.trim().to_ascii_lowercase();
    if h.is_empty() || h.starts_with('.') || h.ends_with('.') || h.contains("..") {
        return true;
    }
    // Reject all IPv4 and IPv6 literals (reqwest::Url already normalizes hex/octal/decimal IPv4).
    let unbracketed = h.strip_prefix('[').and_then(|s| s.strip_suffix(']')).unwrap_or(&h);
    if unbracketed.parse::<Ipv4Addr>().is_ok() || unbracketed.parse::<Ipv6Addr>().is_ok() {
        return true;
    }
    // Reject loopback, link-local, metadata, and private-network hostnames.
    h == "localhost"
        || h.ends_with(".localhost")
        || h.ends_with(".local")
        || h.ends_with(".localdomain")
        || h.ends_with(".internal")
        || h == "metadata"
        || h == "instance-data"
}

fn validate_cloud_endpoint_inner(
    endpoint: Option<&str>,
    default_host: &str,
    allowed_suffixes: &[&str],
    allow_custom: bool,
) -> Result<(String, &'static str)> {
    let raw_opt = endpoint.map(str::trim).filter(|s| !s.is_empty());
    let (candidate_url, is_custom_override) = match raw_opt {
        Some(raw) => {
            if raw.contains('@') {
                return Err(anyhow!("无效的云端 Endpoint：不允许包含用户信息 (@)"));
            }
            if raw.chars().any(|c| c.is_whitespace() || c.is_control()) {
                return Err(anyhow!("无效的云端 Endpoint：不允许包含空白或控制字符"));
            }
            if raw.contains("://") {
                (raw.to_string(), true)
            } else {
                // Reject non-https scheme forms like `http:host` before prefixing `https://`.
                if let Some((prefix, rest)) = raw.split_once(':') {
                    let looks_like_port = !rest.is_empty()
                        && rest
                            .split(['/', '?', '#'])
                            .next()
                            .is_some_and(|p| !p.is_empty() && p.bytes().all(|b| b.is_ascii_digit()));
                    if !looks_like_port && prefix.bytes().all(|b| b.is_ascii_alphabetic()) {
                        return Err(anyhow!("无效的云端 Endpoint：仅允许使用 https 协议"));
                    }
                }
                (format!("https://{}", raw), true)
            }
        }
        None => {
            let def = default_host.trim();
            if def.is_empty() {
                return Err(anyhow!("缺少默认云端 Endpoint 主机名"));
            }
            (format!("https://{}", def), false)
        }
    };

    let parsed = reqwest::Url::parse(&candidate_url)
        .map_err(|e| anyhow!("无效的云端 Endpoint URL: {}", e))?;

    if !parsed.scheme().eq_ignore_ascii_case("https") {
        return Err(anyhow!(
            "云端 Endpoint 仅允许使用 https 协议，拒绝 '{}'",
            parsed.scheme()
        ));
    }
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return Err(anyhow!("无效的云端 Endpoint：不允许包含用户信息"));
    }
    if parsed.path() != "" && parsed.path() != "/" {
        return Err(anyhow!(
            "无效的云端 Endpoint：不允许包含自定义路径 '{}'",
            parsed.path()
        ));
    }
    if parsed.query().is_some() {
        return Err(anyhow!("无效的云端 Endpoint：不允许包含查询参数"));
    }
    if parsed.fragment().is_some() {
        return Err(anyhow!("无效的云端 Endpoint：不允许包含锚点片段 (#)"));
    }

    let host_str = parsed
        .host_str()
        .ok_or_else(|| anyhow!("无效的云端 Endpoint：缺少主机名"))?
        .to_ascii_lowercase();

    if is_forbidden_cloud_host(&host_str) {
        return Err(anyhow!(
            "安全拦截：禁止访问 IP 字面量、回环地址或内网/元数据主机 '{}'",
            host_str
        ));
    }

    let matches_suffix = allowed_suffixes.iter().any(|suffix| {
        let s = suffix.to_ascii_lowercase();
        host_str.len() > s.len() && host_str.ends_with(&s)
    });
    if !matches_suffix {
        if allow_custom && is_custom_override {
            if !host_str.contains('.') {
                return Err(anyhow!(
                    "安全拦截：自定义云端 Endpoint 必须是完整的公网域名 '{}'",
                    host_str
                ));
            }
        } else {
            return Err(anyhow!(
                "安全拦截：云端 Endpoint 主机 '{}' 不在允许的官方域名后缀白名单 ({}) 内",
                host_str,
                allowed_suffixes.join(", ")
            ));
        }
    }

    // Canonical host: lowercase hostname, default :443 stripped by Url::port(), non-default :port kept.
    let canonical_host = match parsed.port() {
        Some(port) => format!("{}:{}", host_str, port),
        None => host_str,
    };
    Ok((canonical_host, "https"))
}

/// Validates and canonicalizes a cloud API endpoint via `reqwest::Url` (`url::Url`).
///
/// Enforces `https`-only, no path/query/fragment/userinfo, no IP literals or loopback/private/metadata
/// hosts, and restricts custom overrides to `allowed_suffixes` unless
/// `RUSTCDC_ALLOW_CUSTOM_MIGRATION_ENDPOINTS=1` is explicitly enabled.
pub fn validate_cloud_endpoint(
    endpoint: Option<&str>,
    default_host: &str,
    allowed_suffixes: &[&str],
) -> Result<(String, &'static str)> {
    let allow_custom = std::env::var("RUSTCDC_ALLOW_CUSTOM_MIGRATION_ENDPOINTS")
        .ok()
        .is_some_and(|v| v.trim() == "1");
    validate_cloud_endpoint_inner(endpoint, default_host, allowed_suffixes, allow_custom)
}

/// Streams a `reqwest::Response` up to `max_bytes`, propagating transport errors and rejecting
/// oversized payloads without buffering unbounded memory.
pub async fn read_response_body_limited(
    mut resp: reqwest::Response,
    max_bytes: usize,
) -> Result<String> {
    if let Some(cl) = resp.content_length() {
        if cl as usize > max_bytes {
            return Err(anyhow!(
                "云端接口响应体过大（{} bytes，超过上限 {} bytes）",
                cl,
                max_bytes
            ));
        }
    }
    let mut buf = Vec::new();
    while let Some(chunk) = resp.chunk().await.context("读取云端接口响应流失败")? {
        if buf.len().saturating_add(chunk.len()) > max_bytes {
            return Err(anyhow!(
                "云端接口响应体超过上限（{} bytes），已中止读取",
                max_bytes
            ));
        }
        buf.extend_from_slice(&chunk);
    }
    Ok(String::from_utf8_lossy(&buf).into_owned())
}

/// Masks an AccessKeyId / SecretId safely for display (never reveals the full key).
pub fn mask_access_key_id(ak: &str) -> String {
    let trimmed = ak.trim();
    let chars: Vec<char> = trimmed.chars().collect();
    if chars.is_empty() {
        return String::new();
    }
    if chars.len() <= 6 {
        return format!("{}****", chars.iter().take(2).collect::<String>());
    }
    let head: String = chars.iter().take(4).collect();
    let tail: String = chars[chars.len() - 4..].iter().collect();
    format!("{}****{}", head, tail)
}

/// Maps Tencent WeData / Alibaba Cloud DataWorks / Alibaba Cloud DTS engine identifiers
/// to RustCDC's canonical 14-engine `EngineType` names.
pub fn map_external_engine(raw: &str) -> Option<&'static str> {
    let norm = raw
        .trim()
        .to_ascii_uppercase()
        .replace(['-', ' '], "_");
    if norm.is_empty() {
        return None;
    }
    match norm.as_str() {
        "MYSQL"
        | "MYSQL_CDC"
        | "TDSQL"
        | "TDSQL_MYSQL"
        | "TDSQLC"
        | "TDSQL_C"
        | "TDSQL_C_MYSQL"
        | "CYNOSDB"
        | "CYNOSDB_MYSQL"
        | "MARIADB"
        | "POLARDB"
        | "POLARDB_MYSQL"
        | "POLARDB_X"
        | "POLARDBX"
        | "DRDS"
        | "RDS_MYSQL"
        | "ADB_MYSQL"
        | "MYSQL_RDS" => Some("mysql"),

        "DORIS"
        | "APACHE_DORIS"
        | "TCHOUSE_D"
        | "TCHOUSE_DORIS"
        | "STARROCKS"
        | "SELECTDB"
        | "EMR_STARROCKS" => Some("doris"),

        "POSTGRESQL"
        | "POSTGRES"
        | "PG"
        | "PGSQL"
        | "POLARDB_O"
        | "POLARDB_PG"
        | "POLARDB_POSTGRESQL"
        | "RDS_POSTGRESQL"
        | "GREENPLUM"
        | "GAUSSDB"
        | "OPENGAUSS" => Some("postgres"),

        "ES"
        | "ELASTICSEARCH"
        | "TENCENT_ES"
        | "ALIYUN_ES"
        | "OPENSEARCH" => Some("elasticsearch"),

        "KAFKA"
        | "CKAFKA"
        | "ALIYUN_KAFKA"
        | "DATAHUB"
        | "MSK" => Some("kafka"),

        "MONGODB" | "MONGO" | "DDS" => Some("mongodb"),

        "COS" | "OSS" | "S3" | "OBJECT_STORAGE" | "OBS" => Some("cos"),

        "REDIS" | "TENCENT_REDIS" | "TENDIS" | "KVSTORE" => Some("redis"),

        "CLICKHOUSE" | "TCHOUSE_C" | "CK" => Some("clickhouse"),

        "SQLSERVER" | "MSSQL" | "SQL_SERVER" | "RDS_SQLSERVER" => Some("sqlserver"),

        "HDFS" | "HIVE" | "EMR_HDFS" => Some("hdfs"),

        "SNOWFLAKE" => Some("snowflake"),

        "OCEANBASE" | "OCEANBASE_MYSQL" | "OB_MYSQL" => Some("oceanbase"),

        "KINGBASE" | "KINGBASEES" => Some("kingbase"),

        _ => {
            if norm.contains("DORIS") || norm.contains("STARROCKS") || norm.contains("SELECTDB") {
                Some("doris")
            } else if norm.contains("POSTGRES") || norm.contains("PGSQL") {
                Some("postgres")
            } else if norm.contains("MYSQL") || norm.contains("POLARDB") || norm.contains("MARIADB")
            {
                Some("mysql")
            } else if norm.contains("ELASTIC") {
                Some("elasticsearch")
            } else if norm.contains("KAFKA") {
                Some("kafka")
            } else if norm.contains("MONGO") {
                Some("mongodb")
            } else if norm.contains("CLICKHOUSE") {
                Some("clickhouse")
            } else if norm.contains("SQLSERVER") || norm.contains("MSSQL") {
                Some("sqlserver")
            } else if norm.contains("OCEANBASE") {
                Some("oceanbase")
            } else if norm.contains("KINGBASE") {
                Some("kingbase")
            } else if norm.contains("REDIS") {
                Some("redis")
            } else if norm.contains("HDFS") {
                Some("hdfs")
            } else if norm.contains("SNOWFLAKE") {
                Some("snowflake")
            } else if norm.contains("COS") || norm.contains("OSS") {
                Some("cos")
            } else {
                None
            }
        }
    }
}

/// Parses JDBC URLs or `host:port` strings into `(host, port, database)`.
pub fn parse_host_port_from_url(raw: &str) -> (Option<String>, Option<i64>, Option<String>) {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return (None, None, None);
    }
    // Strip jdbc:<subprotocol>:// or <scheme>://
    let after_scheme = if let Some(idx) = trimmed.find("://") {
        &trimmed[idx + 3..]
    } else {
        trimmed
    };
    // Isolate authority BEFORE stripping userinfo so `@` in query params/paths never corrupts host.
    let (authority_raw, path_part) = match after_scheme.find(['/', '?']) {
        Some(idx) if after_scheme.as_bytes()[idx] == b'/' => {
            (&after_scheme[..idx], Some(&after_scheme[idx + 1..]))
        }
        Some(idx) => (&after_scheme[..idx], None),
        None => (after_scheme, None),
    };
    // Strip optional user:pass@ using rfind('@') so passwords containing `@` work properly.
    let host_list = match authority_raw.rfind('@') {
        Some(at_idx) => &authority_raw[at_idx + 1..],
        None => authority_raw,
    };
    // Take first endpoint if comma-separated
    let first_ep = host_list.split(',').next().unwrap_or(host_list).trim();
    let (host, port) = if let Some(rest) = first_ep.strip_prefix('[') {
        // Explicit bracketed IPv6: `[addr]` or `[addr]:port`
        if let Some((addr, after_bracket)) = rest.split_once(']') {
            let h_clean = addr.trim();
            let p_num = after_bracket
                .strip_prefix(':')
                .and_then(|p| p.trim().parse::<i64>().ok());
            (
                if h_clean.is_empty() {
                    None
                } else {
                    Some(h_clean.to_string())
                },
                p_num,
            )
        } else {
            (None, None)
        }
    } else if first_ep.matches(':').count() > 1 {
        // Bare unbracketed IPv6 without port
        (Some(first_ep.to_string()), None)
    } else if let Some((h, p)) = first_ep.rsplit_once(':') {
        let h_clean = h.trim();
        let p_num = p.trim().parse::<i64>().ok();
        (
            if h_clean.is_empty() {
                None
            } else {
                Some(h_clean.to_string())
            },
            p_num,
        )
    } else if !first_ep.is_empty() {
        (Some(first_ep.to_string()), None)
    } else {
        (None, None)
    };

    let db = path_part
        .and_then(|p| p.split(['?', '#']).next())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string);

    (host, port, db)
}

fn find_matching_paren(s: &str, open_idx: usize) -> Option<usize> {
    let bytes = s.as_bytes();
    if bytes.get(open_idx) != Some(&b'(') {
        return None;
    }
    let mut depth = 0i32;
    let mut in_char_class = false;
    let mut char_class_start = 0usize;
    let mut i = open_idx;
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'\\' {
            i += 2;
            continue;
        }
        if in_char_class {
            if b == b']'
                && i > char_class_start
                && !(i == char_class_start + 1 && bytes.get(char_class_start) == Some(&b'^'))
            {
                in_char_class = false;
            }
        } else if b == b'[' {
            in_char_class = true;
            char_class_start = i + 1;
        } else if b == b'(' {
            depth += 1;
        } else if b == b')' {
            depth -= 1;
            if depth == 0 {
                return Some(i);
            }
        }
        i += 1;
    }
    None
}

fn unwrap_outer_parens(mut s: &str) -> &str {
    loop {
        if !(s.starts_with('(') && s.ends_with(')')) {
            return s;
        }
        if find_matching_paren(s, 0) != Some(s.len() - 1) {
            return s;
        }
        if let Some(rest) = s.strip_prefix("(?:") {
            s = &rest[..rest.len() - 1];
        } else if s.starts_with("(?") {
            return s;
        } else {
            s = &s[1..s.len() - 1];
        }
    }
}

/// Returns `true` if `s` contains regex syntax (including quantifier braces `{}`),
/// so database/table expressions with quantifiers like `app_\d{2}` are routed as regex rules.
pub(crate) fn contains_regex_metachar_common(s: &str) -> bool {
    s.contains("(?!")
        || s.contains(".*")
        || s.chars().any(|c| {
            matches!(
                c,
                '^' | '$' | '[' | '(' | '|' | '+' | '?' | '\\' | '*' | '{' | '}'
            )
        })
}

/// Normalizes external cloud migration target-name templates (DataWorks / WeData)
/// to RustCDC's canonical `${source_db}` / `${source_table}` placeholders.
pub(crate) fn normalize_target_name_template(raw: &str) -> String {
    raw.trim()
        .replace("${tableName}", "${source_table}")
        .replace("${table_name}", "${source_table}")
        .replace("${TABLE_NAME}", "${source_table}")
        .replace("${dbName}", "${source_db}")
        .replace("${db_name}", "${source_db}")
        .replace("${DB_NAME}", "${source_db}")
}

fn split_top_level_regex_branches(s: &str) -> Vec<&str> {
    let bytes = s.as_bytes();
    let mut parts = Vec::new();
    let mut depth = 0i32;
    let mut in_char_class = false;
    let mut char_class_start = 0usize;
    let mut start = 0usize;
    let mut i = 0usize;
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'\\' {
            i += 2;
            continue;
        }
        if in_char_class {
            if b == b']'
                && i > char_class_start
                && !(i == char_class_start + 1 && bytes.get(char_class_start) == Some(&b'^'))
            {
                in_char_class = false;
            }
        } else if b == b'[' {
            in_char_class = true;
            char_class_start = i + 1;
        } else if b == b'(' {
            depth += 1;
        } else if b == b')' {
            depth = (depth - 1).max(0);
        } else if b == b'|' && depth == 0 {
            parts.push(&s[start..i]);
            start = i + 1;
        }
        i += 1;
    }
    parts.push(&s[start..]);
    parts
}

fn normalize_negative_lookahead_body(inner: &str, outer_end_anchor: bool) -> Option<String> {
    let trimmed = inner.trim();
    if trimmed.is_empty() {
        return None;
    }
    let branches = split_top_level_regex_branches(trimmed);
    if branches.len() == 1 {
        let mut s = trimmed;
        let mut has_end = outer_end_anchor;
        if let Some(rest) = s.strip_prefix('^') {
            s = rest.trim();
        }
        if ends_with_unescaped_dollar(s) {
            has_end = true;
            s = s[..s.len() - 1].trim();
        }
        let unwrapped = unwrap_outer_parens(s);
        if unwrapped.len() < s.len() {
            return normalize_negative_lookahead_body(unwrapped, has_end);
        }
        if s.is_empty() {
            return None;
        }
        if !has_end && !ends_with_unescaped_dot_star(s) {
            return Some(format!("(?:{}).*", s));
        }
        return Some(s.to_string());
    }

    let mut normalized = Vec::with_capacity(branches.len());
    for raw_branch in branches {
        let b = raw_branch.trim();
        if b.is_empty() {
            normalized.push(".*".to_string());
            continue;
        }
        if let Some(norm) = normalize_negative_lookahead_body(b, outer_end_anchor) {
            normalized.push(norm);
        } else {
            normalized.push(".*".to_string());
        }
    }
    Some(normalized.join("|"))
}

fn count_preceding_backslashes(s: &str, idx: usize) -> usize {
    let bytes = s.as_bytes();
    let mut count = 0usize;
    let mut i = idx;
    while i > 0 && bytes[i - 1] == b'\\' {
        count += 1;
        i -= 1;
    }
    count
}

fn ends_with_unescaped_dollar(s: &str) -> bool {
    s.ends_with('$') && count_preceding_backslashes(s, s.len() - 1).is_multiple_of(2)
}

fn ends_with_unescaped_dot_star(s: &str) -> bool {
    s.ends_with(".*") && count_preceding_backslashes(s, s.len() - 2).is_multiple_of(2)
}

/// Splits Java/WeData/DataWorks negative-lookahead table regexes (e.g. `(?!(a|b)$).*`)
/// into Rust `regex`-compatible `(include_regex, exclude_regex, warnings)`.
pub fn split_table_regex_safe(raw: &str) -> (String, Option<String>, Vec<String>) {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed == "*" || trimmed == ".*" || trimmed == "^.*$" {
        return (".*".to_string(), None, Vec::new());
    }

    let mut warnings = Vec::new();
    let mut current = trimmed.to_string();
    let mut excludes: Vec<String> = Vec::new();
    let mut peeled_any = false;
    let mut mid_pattern_warned = false;

    while let Some(start) = current.find("(?!") {
        let prefix = current[..start].trim();
        if !prefix.is_empty() && prefix != "^" {
            warnings.push(format!(
                "表过滤正则 '{}' 包含中间位置的负向前瞻，无法无损拆分为独立排除规则，请人工核对",
                trimmed
            ));
            mid_pattern_warned = true;
            break;
        }
        let Some(end) = find_matching_paren(&current, start) else {
            warnings.push(format!(
                "表过滤负向前瞻正则 '{}' 括号不匹配，已降级为全表匹配，请人工核对排除规则",
                trimmed
            ));
            return (".*".to_string(), None, warnings);
        };
        peeled_any = true;
        let inner = current[start + 3..end].trim();
        match normalize_negative_lookahead_body(inner, false) {
            None => {
                warnings.push(format!(
                    "表过滤负向前瞻正则 '{}' 包含空排除组，已忽略该排除条件，请人工核对",
                    trimmed
                ));
            }
            Some(candidate) => {
                if Regex::new(&candidate).is_ok()
                    && Regex::new(&format!("^(?:{})$", candidate)).is_ok()
                {
                    excludes.push(candidate);
                } else {
                    warnings.push(format!(
                        "表过滤负向前瞻正则 '{}' 中的排除条件 '{}' 无法无损转换，请人工核对排除规则",
                        trimmed, inner
                    ));
                }
            }
        }
        current = format!("{}{}", &current[..start], &current[end + 1..]);
    }

    if peeled_any {
        let rem_clean = current.trim();
        let include = if rem_clean.is_empty()
            || rem_clean == "^$"
            || rem_clean == "^"
            || rem_clean == "$"
            || rem_clean == ".*"
            || rem_clean == "^.*$"
        {
            ".*".to_string()
        } else if Regex::new(rem_clean).is_ok()
            && Regex::new(&format!("^(?:{})$", rem_clean)).is_ok()
        {
            rem_clean.to_string()
        } else {
            if !mid_pattern_warned {
                warnings.push(format!(
                    "表过滤正则 '{}' 拆分后的包含表达式 '{}' 无法被 Rust 正则引擎编译，已回退为 '.*'，请人工核对",
                    trimmed, rem_clean
                ));
            }
            ".*".to_string()
        };
        let exclude = if excludes.is_empty() {
            None
        } else {
            let combined = excludes.join("|");
            if Regex::new(&combined).is_ok()
                && Regex::new(&format!("^(?:{})$", combined)).is_ok()
            {
                Some(combined)
            } else {
                warnings.push(format!(
                    "表过滤负向前瞻正则 '{}' 合并后的排除表达式无法编译，已忽略排除规则，请人工核对",
                    trimmed
                ));
                None
            }
        };
        return (include, exclude, warnings);
    }

    // Standard regex validation via Rust `regex`
    if Regex::new(trimmed).is_ok() && Regex::new(&format!("^(?:{})$", trimmed)).is_ok() {
        (trimmed.to_string(), None, warnings)
    } else {
        if !mid_pattern_warned {
            warnings.push(format!(
                "源表正则 '{}' 包含 Rust 正则引擎不支持的语法，已回退为 '.*'，导入后请手动调整排除正则",
                trimmed
            ));
        }
        (".*".to_string(), None, warnings)
    }
}

/// Folds `selected_tables` into anchored per-database `database_rules` (`^(tbl1|tbl2)$`)
/// and clears `selected_tables`, so mixed `SelectedDatabases` + explicit tables never lose tables.
pub(crate) fn fold_selected_tables_into_db_rules(
    database_rules: &mut Vec<DatabaseTableRule>,
    selected_tables: &mut Vec<SelectedTableRef>,
) {
    if selected_tables.is_empty() {
        return;
    }
    let mut by_db: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for st in selected_tables.iter() {
        let escaped = regex::escape(&st.table);
        let entry = by_db.entry(st.database.clone()).or_default();
        if !entry.contains(&escaped) {
            entry.push(escaped);
        }
    }
    for (db, tbls) in by_db {
        database_rules.push(DatabaseTableRule {
            data_source_id: None,
            database: db,
            table_regex: format!("^({})$", tbls.join("|")),
            exclude_table_regex: None,
        });
    }
    selected_tables.clear();
}

/// Auto-matches an external cloud datasource against RustCDC's local `data_sources`.
/// Priority:
/// 1. Same engine + same host + same port + similar name (`host_port_name`)
/// 2. Same engine + same host + same port (`host_port`)
/// 3. Same engine + same host (`host_only`)
/// 4. Same engine + exact case-insensitive name (`name_exact`)
pub fn match_local_datasource(
    ext: &ExternalDataSource,
    locals: &[LocalDataSourceInfo],
) -> Option<(i64, String, &'static str)> {
    let ext_eng = ext.engine_type.as_deref().map(|s| s.to_ascii_lowercase());
    let ext_host = ext
        .host
        .as_deref()
        .map(|s| s.trim().to_ascii_lowercase())
        .filter(|s| !s.is_empty());
    let ext_port = ext.port;
    let ext_name = ext.name.trim().to_ascii_lowercase();

    let candidates: Vec<&LocalDataSourceInfo> = locals
        .iter()
        .filter(|l| match ext_eng.as_deref() {
            Some(e) => l.engine_type.eq_ignore_ascii_case(e),
            None => true,
        })
        .collect();

    if let Some(ref eh) = ext_host {
        if let Some(ep) = ext_port {
            if let Some(m) = candidates.iter().find(|l| {
                l.host.trim().eq_ignore_ascii_case(eh)
                    && l.port == ep
                    && l.name.trim().eq_ignore_ascii_case(&ext_name)
            }) {
                return Some((m.id, m.name.clone(), "host_port_name"));
            }
            if let Some(m) = candidates
                .iter()
                .find(|l| l.host.trim().eq_ignore_ascii_case(eh) && l.port == ep)
            {
                return Some((m.id, m.name.clone(), "host_port"));
            }
        }
        if let Some(m) = candidates
            .iter()
            .find(|l| l.host.trim().eq_ignore_ascii_case(eh))
        {
            return Some((m.id, m.name.clone(), "host_only"));
        }
    }

    if !ext_name.is_empty() {
        if let Some(m) = candidates
            .iter()
            .find(|l| l.name.trim().eq_ignore_ascii_case(&ext_name))
        {
            return Some((m.id, m.name.clone(), "name_exact"));
        }
    }

    None
}

/// Parses cloud sync position / checkpoint strings (epoch sec/ms, ISO-8601, `YYYY-MM-DD HH:MM:SS`)
/// into epoch milliseconds (UTC).
pub fn parse_sync_position_to_ms(raw: &str) -> Option<i64> {
    let s = raw.trim();
    if s.is_empty() {
        return None;
    }
    if let Ok(num) = s.parse::<i64>() {
        if num <= 0 {
            return None;
        }
        return if num > 10_000_000_000 {
            Some(num)
        } else {
            Some(num * 1000)
        };
    }
    if let Ok(dt) = DateTime::parse_from_rfc3339(s) {
        return Some(dt.timestamp_millis());
    }
    for fmt in [
        "%Y-%m-%d %H:%M:%S%.f",
        "%Y-%m-%d %H:%M:%S",
        "%Y/%m/%d %H:%M:%S",
        "%Y-%m-%dT%H:%M:%S",
    ] {
        if let Ok(ndt) = NaiveDateTime::parse_from_str(s, fmt) {
            if let Some(dt) = Shanghai.from_local_datetime(&ndt).earliest() {
                return Some(dt.with_timezone(&Utc).timestamp_millis());
            }
        }
    }
    None
}

pub fn format_ms_shanghai(ts_ms: i64) -> String {
    DateTime::<Utc>::from_timestamp_millis(ts_ms)
        .map(|dt| dt.with_timezone(&Shanghai).format("%Y-%m-%d %H:%M:%S").to_string())
        .unwrap_or_else(|| ts_ms.to_string())
}

/// Resolves realtime cutover strategy into RustCDC `(ReadMode, StartupPosition, summary_json)`.
pub fn resolve_realtime_cutover(
    current_sync_pos: Option<&str>,
    cutover: &CutoverOptions,
    warnings: &mut Vec<String>,
) -> (ReadMode, StartupPosition, Value) {
    let backtrack_mins = cutover.backtrack_minutes.clamp(0, 1440);
    match cutover.mode.trim().to_ascii_lowercase().as_str() {
        "initial_snapshot" => (
            ReadMode::FullAndIncremental,
            StartupPosition {
                mode: StartupMode::Initial,
                ..StartupPosition::default()
            },
            json!({
                "mode": "initial_snapshot",
                "label": "全量快照 + 增量",
                "effective_timestamp_ms": null,
            }),
        ),
        "latest" => (
            ReadMode::IncrementalOnly,
            StartupPosition {
                mode: StartupMode::LatestOffset,
                ..StartupPosition::default()
            },
            json!({
                "mode": "latest",
                "label": "仅增量（最新位点）",
                "effective_timestamp_ms": null,
            }),
        ),
        "custom_timestamp" => {
            if let Some(ts_ms) = cutover.custom_timestamp_ms.filter(|&t| t > 0) {
                (
                    ReadMode::IncrementalOnly,
                    StartupPosition {
                        mode: StartupMode::Timestamp,
                        timestamp_ms: Some(ts_ms),
                        ..StartupPosition::default()
                    },
                    json!({
                        "mode": "custom_timestamp",
                        "label": format!("指定时间点（{}）", format_ms_shanghai(ts_ms)),
                        "effective_timestamp_ms": ts_ms,
                    }),
                )
            } else {
                warnings.push(
                    "未提供有效的自定义切流时间戳，已回退为「最新位点」，启动前请在草稿中确认位点"
                        .to_string(),
                );
                (
                    ReadMode::IncrementalOnly,
                    StartupPosition {
                        mode: StartupMode::LatestOffset,
                        ..StartupPosition::default()
                    },
                    json!({
                        "mode": "latest",
                        "label": "回退最新位点（缺少自定义时间）",
                        "effective_timestamp_ms": null,
                    }),
                )
            }
        }
        _ => {
            // Default: "from_sync_position" with backtrack minutes
            if let Some(raw_pos) = current_sync_pos.filter(|s| !s.trim().is_empty()) {
                if let Some(pos_ms) = parse_sync_position_to_ms(raw_pos) {
                    let eff_ms = pos_ms.saturating_sub(backtrack_mins * 60_000);
                    return (
                        ReadMode::IncrementalOnly,
                        StartupPosition {
                            mode: StartupMode::Timestamp,
                            timestamp_ms: Some(eff_ms),
                            ..StartupPosition::default()
                        },
                        json!({
                            "mode": "from_sync_position",
                            "source_position": raw_pos,
                            "backtrack_minutes": backtrack_mins,
                            "effective_timestamp_ms": eff_ms,
                            "label": format!(
                                "从云端同步位点回拨 {} 分钟（{}）",
                                backtrack_mins,
                                format_ms_shanghai(eff_ms)
                            ),
                        }),
                    );
                }
            }
            warnings.push(
                "未从云端获取到精确运行位点（任务可能未运行），已暂设为「全量 + 增量」，若目标端已有存量数据请在启动前改为指定时间点增量切流"
                    .to_string(),
            );
            (
                ReadMode::FullAndIncremental,
                StartupPosition {
                    mode: StartupMode::Initial,
                    ..StartupPosition::default()
                },
                json!({
                    "mode": "initial_snapshot",
                    "label": "未检测到运行位点，暂设全量+增量",
                    "effective_timestamp_ms": null,
                }),
            )
        }
    }
}

pub fn build_default_realtime_runtime(
    parallelism: u32,
    ddl_policy: DdlPolicyConfig,
    advanced_params: BTreeMap<String, String>,
) -> RealtimeRuntimeConfig {
    let mut rt = RealtimeRuntimeConfig::default();
    let p = parallelism.clamp(1, 32);
    rt.snapshot_resource.parallelism = p;
    rt.incremental_resource.parallelism = p;
    rt.ddl_policy = ddl_policy;
    rt.advanced_params = advanced_params;
    rt
}

/// Converts a raw cron expression (5/6/7 fields) or cycle hint into RustCDC `OfflineScheduleConfig`.
pub fn build_offline_schedule(
    cron_expr: Option<&str>,
    cycle_hint: Option<&str>,
    warnings: &mut Vec<String>,
) -> OfflineScheduleConfig {
    let mut sched = OfflineScheduleConfig::default();
    if let Some(raw) = cron_expr.map(str::trim).filter(|s| !s.is_empty()) {
        match crate::domain::cron_sched::normalize_cron_expr(raw).and_then(|norm| {
            cron::Schedule::from_str(&norm)
                .map(|_| norm)
                .map_err(|e| anyhow!("Cron 解析失败: {}", e))
        }) {
            Ok(norm) => {
                sched.schedule_type = "periodic".to_string();
                sched.cycle = "cron".to_string();
                sched.cron_expression = Some(norm);
                return sched;
            }
            Err(_) => {
                warnings.push(format!(
                    "原调度 Cron 表达式 '{}' 不符合标准格式或无法被调度引擎解析，已回退默认调度，导入后请核对调度时间",
                    raw
                ));
            }
        }
    }
    if let Some(c) = cycle_hint.map(|s| s.trim().to_ascii_lowercase()) {
        match c.as_str() {
            "minute" | "i" => {
                sched.cycle = "minute".to_string();
                sched.cron_expression = Some("0 */5 * * * ? *".to_string());
            }
            "hour" | "h" => {
                sched.cycle = "hour".to_string();
                sched.cron_expression = Some("0 0 * * * ? *".to_string());
            }
            "week" | "w" => {
                sched.cycle = "week".to_string();
                sched.cron_expression = Some("0 0 0 ? * MON *".to_string());
            }
            "month" | "m" => {
                sched.cycle = "month".to_string();
                sched.cron_expression = Some("0 0 0 1 * ? *".to_string());
            }
            "once" | "o" => {
                sched.schedule_type = "once".to_string();
                sched.cycle = "day".to_string();
                sched.cron_expression = None;
            }
            _ => {}
        }
    }
    sched
}

pub fn apply_name_affixes(raw: &str, prefix: &str, suffix: &str) -> String {
    let combined = format!("{}{}{}", prefix, raw.trim(), suffix);
    combined.trim().chars().take(160).collect()
}

pub fn resolve_mapped_ds(
    ext_ds_id: Option<&str>,
    expected_engine: Option<&str>,
    is_source: bool,
    opts: &ConversionOptions,
    errors: &mut Vec<String>,
    warnings: &mut Vec<String>,
) -> Option<i64> {
    let Some(ext_id) = ext_ds_id.map(str::trim).filter(|s| !s.is_empty()) else {
        errors.push(if is_source {
            "未能识别源端数据源 ID，无法自动映射到本地数据源".to_string()
        } else {
            "未能识别目标端数据源 ID，无法自动映射到本地数据源".to_string()
        });
        return None;
    };
    let Some(&local_id) = opts.ds_mapping.get(ext_id) else {
        errors.push(format!(
            "{}数据源 ({}) 尚未选择本地映射数据源",
            if is_source { "源端" } else { "目标端" },
            ext_id
        ));
        return None;
    };
    let Some(local) = opts.local_ds_by_id.get(&local_id) else {
        errors.push(format!("映射的本地数据源 #{} 不存在或不属于当前项目", local_id));
        return None;
    };
    let role = rustcdc_protocol::DataSourceRole::parse_str(&local.allowed_role);
    if is_source && !role.can_be_source() {
        errors.push(format!(
            "本地源数据源 '{}' 角色限制为仅目标端 (target_only)，不能作为同步源",
            local.name
        ));
    }
    if !is_source && !role.can_be_target() {
        errors.push(format!(
            "本地目标数据源 '{}' 角色限制为仅源端 (source_only)，不能作为同步目标",
            local.name
        ));
    }
    if let Some(exp) = expected_engine {
        if !local.engine_type.eq_ignore_ascii_case(exp) {
            warnings.push(format!(
                "{}引擎类型为 '{}'，但映射的本地数据源 '{}' 类型为 '{}'，请确认兼容性",
                if is_source { "原任务源端" } else { "原任务目标端" },
                exp,
                local.name,
                local.engine_type
            ));
        }
    }
    Some(local_id)
}

/// Unified entry: tests cloud credentials & returns discovered projects when applicable.
pub async fn test_connection(cfg: &MigrationConnectionConfig) -> Result<TestConnectionResult> {
    match cfg.provider {
        MigrationProvider::TencentWedata => tencent_wedata::test_connection(cfg).await,
        MigrationProvider::AliyunDataworks => aliyun_dataworks::test_connection(cfg).await,
        MigrationProvider::AliyunDts => aliyun_dts::test_connection(cfg).await,
    }
}

/// Unified entry: discovers cloud tasks & external data sources, and auto-matches local data sources.
pub async fn discover_inventory(
    cfg: &MigrationConnectionConfig,
    sync_mode: Option<&str>,
    keyword: Option<&str>,
    limit: usize,
    local_ds: &[LocalDataSourceInfo],
) -> Result<DiscoverInventoryResult> {
    let mut result = match cfg.provider {
        MigrationProvider::TencentWedata => {
            tencent_wedata::discover_inventory(cfg, sync_mode, keyword, limit).await?
        }
        MigrationProvider::AliyunDataworks => {
            aliyun_dataworks::discover_inventory(cfg, sync_mode, keyword, limit).await?
        }
        MigrationProvider::AliyunDts => {
            aliyun_dts::discover_inventory(cfg, sync_mode, keyword, limit).await?
        }
    };

    for ext_ds in &mut result.external_data_sources {
        if let Some((lid, lname, reason)) = match_local_datasource(ext_ds, local_ds) {
            ext_ds.matched_local_ds_id = Some(lid);
            ext_ds.matched_local_ds_name = Some(lname);
            ext_ds.match_reason = Some(reason.to_string());
        }
    }

    Ok(result)
}

/// Unified entry: fetches full task definitions from cloud and converts to RustCDC draft previews.
pub async fn preview_tasks(
    cfg: &MigrationConnectionConfig,
    external_ids: &[String],
    task_hints: &HashMap<String, ExternalTaskSummary>,
    opts: &ConversionOptions,
) -> Result<Vec<ConvertedTaskPreview>> {
    match cfg.provider {
        MigrationProvider::TencentWedata => {
            tencent_wedata::preview_tasks(cfg, external_ids, task_hints, opts).await
        }
        MigrationProvider::AliyunDataworks => {
            aliyun_dataworks::preview_tasks(cfg, external_ids, task_hints, opts).await
        }
        MigrationProvider::AliyunDts => {
            aliyun_dts::preview_tasks(cfg, external_ids, task_hints, opts).await
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mask_key_formats_safely() {
        assert_eq!(mask_access_key_id("AKIDabcdef123467yd"), "AKID****67yd");
        assert_eq!(mask_access_key_id("LTAI5t9abcXYZ9x2a"), "LTAI****9x2a");
        assert_eq!(mask_access_key_id("short"), "sh****");
        assert_eq!(mask_access_key_id(""), "");
    }

    #[test]
    fn split_negative_lookahead_table_regex() {
        let (inc, exc, warns) = split_table_regex_safe("(?!(tmp_a|tmp_b)$).*");
        assert_eq!(inc, ".*");
        assert_eq!(exc.as_deref(), Some("tmp_a|tmp_b"));
        assert!(warns.is_empty());

        let (inc2, exc2, warns2) = split_table_regex_safe("^order_[0-9]+$");
        assert_eq!(inc2, "^order_[0-9]+$");
        assert!(exc2.is_none());
        assert!(warns2.is_empty());
    }

    #[test]
    fn parse_jdbc_url_variants() {
        let (h, p, d) =
            parse_host_port_from_url("jdbc:mysql://10.0.1.15:3306/orders_db?useSSL=false");
        assert_eq!(h.as_deref(), Some("10.0.1.15"));
        assert_eq!(p, Some(3306));
        assert_eq!(d.as_deref(), Some("orders_db"));

        let (h2, p2, d2) = parse_host_port_from_url("rm-bp12345.mysql.rds.aliyuncs.com:3306");
        assert_eq!(h2.as_deref(), Some("rm-bp12345.mysql.rds.aliyuncs.com"));
        assert_eq!(p2, Some(3306));
        assert!(d2.is_none());
    }

    #[test]
    fn engine_mapping_covers_tencent_and_aliyun_aliases() {
        assert_eq!(map_external_engine("TDSQL_C_MYSQL"), Some("mysql"));
        assert_eq!(map_external_engine("POLARDB_MYSQL"), Some("mysql"));
        assert_eq!(map_external_engine("TCHOUSE_D"), Some("doris"));
        assert_eq!(map_external_engine("SELECTDB"), Some("doris"));
        assert_eq!(map_external_engine("STARROCKS"), Some("doris"));
        assert_eq!(map_external_engine("POLARDB_PG"), Some("postgres"));
        assert_eq!(map_external_engine("DDS"), Some("mongodb"));
        assert_eq!(map_external_engine("OSS"), Some("cos"));
        assert_eq!(map_external_engine("CKAFKA"), Some("kafka"));
    }

    #[test]
    fn datasource_auto_matching_priority() {
        let locals = vec![
            LocalDataSourceInfo {
                id: 1,
                name: "prod_mysql_a".into(),
                engine_type: "mysql".into(),
                allowed_role: "source_only".into(),
                host: "10.0.0.10".into(),
                port: 3306,
                database_name: "app".into(),
            },
            LocalDataSourceInfo {
                id: 2,
                name: "prod_mysql_b".into(),
                engine_type: "mysql".into(),
                allowed_role: "both".into(),
                host: "10.0.0.10".into(),
                port: 3306,
                database_name: "app2".into(),
            },
        ];
        let ext = ExternalDataSource {
            external_id: "ds-1".into(),
            name: "prod_mysql_b".into(),
            raw_type: "MYSQL".into(),
            engine_type: Some("mysql".into()),
            host: Some("10.0.0.10".into()),
            port: Some(3306),
            database: None,
            env_hint: None,
            matched_local_ds_id: None,
            matched_local_ds_name: None,
            match_reason: None,
        };
        let matched = match_local_datasource(&ext, &locals).unwrap();
        assert_eq!(matched.0, 2);
        assert_eq!(matched.2, "host_port_name");
    }

    #[test]
    fn validate_cloud_region_blocks_authority_injection() {
        assert_eq!(validate_cloud_region("CN-Hangzhou ").unwrap(), "cn-hangzhou");
        assert_eq!(validate_cloud_region("ap-shanghai").unwrap(), "ap-shanghai");
        assert!(validate_cloud_region("x@169.254.169.254/#").is_err());
        assert!(validate_cloud_region("cn_hangzhou").is_err());
        assert!(validate_cloud_region("cn.hangzhou").is_err());
        assert!(validate_cloud_region("-cn-hangzhou").is_err());
        assert!(validate_cloud_region("").is_err());
    }

    #[test]
    fn validate_cloud_endpoint_enforces_https_suffix_and_ssrf_guards() {
        // Canonicalizes uppercase and strips default :443, keeps non-default port
        let (h, s) = validate_cloud_endpoint_inner(
            Some("HTTPS://WeData.TencentCloudAPI.com:443/"),
            "wedata.tencentcloudapi.com",
            &[".tencentcloudapi.com"],
            false,
        )
        .unwrap();
        assert_eq!(h, "wedata.tencentcloudapi.com");
        assert_eq!(s, "https");

        let (h_port, _) = validate_cloud_endpoint_inner(
            Some("https://dataworks.cn-hangzhou.aliyuncs.com:8443"),
            "dataworks.cn-hangzhou.aliyuncs.com",
            &[".aliyuncs.com"],
            false,
        )
        .unwrap();
        assert_eq!(h_port, "dataworks.cn-hangzhou.aliyuncs.com:8443");

        // Reject http, path, query, fragment, userinfo, IPs, loopback, metadata, non-allowlisted domains
        for bad in [
            "http://wedata.tencentcloudapi.com",
            "https://wedata.tencentcloudapi.com/evil",
            "https://wedata.tencentcloudapi.com/?a=1",
            "https://wedata.tencentcloudapi.com/#frag",
            "https://user:pass@wedata.tencentcloudapi.com",
            "https://@wedata.tencentcloudapi.com",
            "https://169.254.169.254",
            "https://127.0.0.1",
            "https://0x7f000001",
            "https://[::1]",
            "https://localhost",
            "https://metadata.google.internal",
            "https://evil-tencentcloudapi.com",
            "https://wedata.tencentcloudapi.com.evil.com",
        ] {
            assert!(
                validate_cloud_endpoint_inner(
                    Some(bad),
                    "wedata.tencentcloudapi.com",
                    &[".tencentcloudapi.com"],
                    false,
                )
                .is_err(),
                "expected endpoint '{}' to be rejected",
                bad
            );
        }

        // Custom public domain allowed ONLY when allow_custom=true, while private/IP still blocked
        assert!(validate_cloud_endpoint_inner(
            Some("https://proxy.example.com"),
            "wedata.tencentcloudapi.com",
            &[".tencentcloudapi.com"],
            true,
        )
        .is_ok());
        assert!(validate_cloud_endpoint_inner(
            Some("https://169.254.169.254"),
            "wedata.tencentcloudapi.com",
            &[".tencentcloudapi.com"],
            true,
        )
        .is_err());
        assert!(validate_cloud_endpoint_inner(
            Some("https://10.0.0.1"),
            "wedata.tencentcloudapi.com",
            &[".tencentcloudapi.com"],
            true,
        )
        .is_err());
    }

    #[test]
    fn split_table_regex_safe_handles_mig08_edge_cases() {
        // Escaped parens and char classes inside lookahead
        let (inc, exc, warns) = split_table_regex_safe(r"^(?!tmp_\(1\)$).*$");
        assert_eq!(inc, ".*");
        assert_eq!(exc.as_deref(), Some(r"tmp_\(1\)"));
        assert!(warns.is_empty());

        let (inc_cc, exc_cc, warns_cc) = split_table_regex_safe(r"^(?!tmp_[)]$).*$");
        assert_eq!(inc_cc, ".*");
        assert_eq!(exc_cc.as_deref(), Some(r"tmp_[)]"));
        assert!(warns_cc.is_empty());

        // Multiple leading anchored lookaheads
        let (inc_m, exc_m, warns_m) = split_table_regex_safe("^(?!tmp_a$)(?!tmp_b$).*$");
        assert_eq!(inc_m, ".*");
        assert_eq!(exc_m.as_deref(), Some("tmp_a|tmp_b"));
        assert!(warns_m.is_empty());

        // Prefix lookahead preserves prefix semantics under naming.rs's ^(?:...)$
        let (inc_p, exc_p, warns_p) = split_table_regex_safe("^(?!tmp_).*$");
        assert_eq!(inc_p, ".*");
        let exc_p_str = exc_p.expect("prefix exclude should exist");
        let anchored_exc = Regex::new(&format!("^(?:{})$", exc_p_str)).unwrap();
        assert!(anchored_exc.is_match("tmp_orders"));
        assert!(!anchored_exc.is_match("my_tmp_orders"));
        assert!(warns_p.is_empty());

        // Outer parens with mid alternation: (?!(tmp_.*)|(bak_.*))$ must NOT corrupt parens
        let (inc_alt, exc_alt, warns_alt) = split_table_regex_safe("(?!(tmp_.*)|(bak_.*))$");
        assert_eq!(inc_alt, ".*");
        let exc_alt_str = exc_alt.expect("alternation exclude should compile");
        let re_alt = Regex::new(&format!("^(?:{})$", exc_alt_str)).unwrap();
        assert!(re_alt.is_match("tmp_x"));
        assert!(re_alt.is_match("bak_y"));
        assert!(!re_alt.is_match("orders"));
        assert!(warns_alt.is_empty());

        // Mid-pattern lookahead warns and does not corrupt into top-level exclude
        let (inc_mid, exc_mid, warns_mid) = split_table_regex_safe("^order_(?!tmp_).*$");
        assert_eq!(inc_mid, ".*");
        assert!(exc_mid.is_none());
        assert!(!warns_mid.is_empty());

        // Invalid remainder emits warning
        let (inc_bad, exc_bad, warns_bad) = split_table_regex_safe("^(?!tmp_$)[unclosed");
        assert_eq!(inc_bad, ".*");
        assert_eq!(exc_bad.as_deref(), Some("tmp_"));
        assert!(!warns_bad.is_empty());

        // Mixed anchored/unanchored branches inside one negative lookahead:
        // `tmp_` must remain a prefix exclusion while `bak$` stays an exact exclusion.
        let (inc_mix, exc_mix, warns_mix) = split_table_regex_safe("^(?!tmp_|bak$).*$");
        assert_eq!(inc_mix, ".*");
        assert!(warns_mix.is_empty());
        let re_mix = Regex::new(&format!("^(?:{})$", exc_mix.unwrap())).unwrap();
        assert!(re_mix.is_match("tmp_orders"));
        assert!(re_mix.is_match("tmp_"));
        assert!(re_mix.is_match("bak"));
        assert!(!re_mix.is_match("bak_2"));
        assert!(!re_mix.is_match("orders"));

        // Outer group anchored by trailing `$`: both branches stay exact matches
        let (inc_grp, exc_grp, warns_grp) = split_table_regex_safe("^(?!(tmp_|bak)$).*$");
        assert_eq!(inc_grp, ".*");
        assert!(warns_grp.is_empty());
        let re_grp = Regex::new(&format!("^(?:{})$", exc_grp.unwrap())).unwrap();
        assert!(re_grp.is_match("tmp_"));
        assert!(re_grp.is_match("bak"));
        assert!(!re_grp.is_match("tmp_orders"));

        // Quantifier braces `{}` detected as regex metacharacters
        assert!(contains_regex_metachar_common(r"app_\d{2}"));
        assert!(!contains_regex_metachar_common("app_01"));

        // Template normalization unifies cloud placeholders to canonical RustCDC tokens
        assert_eq!(
            normalize_target_name_template("ods_${dbName}_${table_name}_${TABLE_NAME}"),
            "ods_${source_db}_${source_table}_${source_table}"
        );
    }

    #[test]
    fn parse_host_port_handles_at_in_query_password_and_ipv6() {
        let (h, p, d) =
            parse_host_port_from_url("jdbc:mysql://10.0.1.15:3306/orders_db?user=a@b.com");
        assert_eq!(h.as_deref(), Some("10.0.1.15"));
        assert_eq!(p, Some(3306));
        assert_eq!(d.as_deref(), Some("orders_db"));

        let (h2, p2, d2) =
            parse_host_port_from_url("jdbc:mysql://root:p@ss@10.0.1.15:3306/orders_db");
        assert_eq!(h2.as_deref(), Some("10.0.1.15"));
        assert_eq!(p2, Some(3306));
        assert_eq!(d2.as_deref(), Some("orders_db"));

        let (h3, p3, d3) =
            parse_host_port_from_url("jdbc:postgresql://[2001:db8::1]:5432/app?ssl=true");
        assert_eq!(h3.as_deref(), Some("2001:db8::1"));
        assert_eq!(p3, Some(5432));
        assert_eq!(d3.as_deref(), Some("app"));

        let (h4, p4, d4) = parse_host_port_from_url("jdbc:postgresql://[::1]/app");
        assert_eq!(h4.as_deref(), Some("::1"));
        assert_eq!(p4, None);
        assert_eq!(d4.as_deref(), Some("app"));
    }

    #[test]
    fn map_external_engine_prefers_postgres_over_polardb() {
        assert_eq!(map_external_engine("POLARDB_POSTGRES_14"), Some("postgres"));
        assert_eq!(map_external_engine("POLARDB_FOR_PGSQL"), Some("postgres"));
        assert_eq!(map_external_engine("POLARDB_MYSQL_8"), Some("mysql"));
    }

    #[test]
    fn build_offline_schedule_rejects_unparseable_cron_with_warning() {
        let mut warns = Vec::new();
        let sched = build_offline_schedule(Some("foo bar baz qux quux"), None, &mut warns);
        assert!(sched.cron_expression.is_none());
        assert_eq!(sched.cycle, "day");
        assert!(!warns.is_empty());

        let mut warns_ok = Vec::new();
        let sched_ok = build_offline_schedule(Some("0 30 2 * * ?"), None, &mut warns_ok);
        assert_eq!(sched_ok.cron_expression.as_deref(), Some("0 30 2 * * ? *"));
        assert!(warns_ok.is_empty());
    }

    #[tokio::test]
    async fn read_response_body_limited_enforces_hard_cap() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            for _ in 0..2 {
                let (mut sock, _) = listener.accept().await.unwrap();
                let mut buf = [0u8; 1024];
                let n = sock.read(&mut buf).await.unwrap();
                let req = String::from_utf8_lossy(&buf[..n]);
                if req.contains("/big") {
                    let body = "A".repeat(2048);
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n{:x}\r\n{}\r\n0\r\n\r\n",
                        body.len(),
                        body
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                } else {
                    let body = r#"{"ok":true}"#;
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                }
            }
        });

        let client = reqwest::Client::new();
        let resp_ok = client.get(format!("http://{}/ok", addr)).send().await.unwrap();
        let text = read_response_body_limited(resp_ok, 1024).await.unwrap();
        assert_eq!(text, r#"{"ok":true}"#);

        let resp_big = client.get(format!("http://{}/big", addr)).send().await.unwrap();
        let err = read_response_body_limited(resp_big, 512)
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("超过上限"), "got: {}", err);

        let _ = server.await;
    }
}
