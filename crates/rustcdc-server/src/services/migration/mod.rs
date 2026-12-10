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

use anyhow::{anyhow, Result};
use chrono::{DateTime, NaiveDateTime, TimeZone, Utc};
use chrono_tz::Asia::Shanghai;
use regex::Regex;
use rustcdc_protocol::{
    DdlPolicyConfig, OfflineScheduleConfig, ReadMode, RealtimeRuntimeConfig, StartupMode,
    StartupPosition,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap};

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

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MigrationCredentials {
    pub access_key_id: String,
    pub access_key_secret: String,
    #[serde(default)]
    pub security_token: Option<String>,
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
            } else if norm.contains("MYSQL") || norm.contains("POLARDB") || norm.contains("MARIADB")
            {
                Some("mysql")
            } else if norm.contains("POSTGRES") || norm.contains("PGSQL") {
                Some("postgres")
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
    // Strip optional user:pass@
    let host_and_rest = if let Some(at_idx) = after_scheme.find('@') {
        &after_scheme[at_idx + 1..]
    } else {
        after_scheme
    };
    // Take first endpoint if comma-separated
    let (authority, path_part) = match host_and_rest.find('/') {
        Some(slash) => (&host_and_rest[..slash], Some(&host_and_rest[slash + 1..])),
        None => (host_and_rest, None),
    };
    let first_ep = authority.split(',').next().unwrap_or(authority).trim();
    let (host, port) = if let Some((h, p)) = first_ep.rsplit_once(':') {
        let h_clean = h.trim_matches(|c| c == '[' || c == ']').trim();
        let p_num = p.split('?').next().and_then(|s| s.trim().parse::<i64>().ok());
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
        .and_then(|p| p.split('?').next())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string);

    (host, port, db)
}

/// Splits Java/WeData/DataWorks negative-lookahead table regexes (e.g. `(?!(a|b)$).*`)
/// into Rust `regex`-compatible `(include_regex, exclude_regex, warnings)`.
pub fn split_table_regex_safe(raw: &str) -> (String, Option<String>, Vec<String>) {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed == "*" || trimmed == ".*" || trimmed == "^.*$" {
        return (".*".to_string(), None, Vec::new());
    }

    let mut warnings = Vec::new();
    // Pattern 1: ^?(?!(tbl1|tbl2)$?).*$?
    if trimmed.contains("(?!") {
        if let Some(start) = trimmed.find("(?!") {
            // Find matching closing paren
            let bytes = trimmed.as_bytes();
            let mut depth = 0i32;
            let mut end_idx = None;
            for (i, &b) in bytes.iter().enumerate().skip(start) {
                if b == b'(' {
                    depth += 1;
                } else if b == b')' {
                    depth -= 1;
                    if depth == 0 {
                        end_idx = Some(i);
                        break;
                    }
                }
            }
            if let Some(end) = end_idx {
                let inner = &trimmed[start + 3..end];
                let inner_clean = inner
                    .trim()
                    .trim_start_matches('^')
                    .trim_end_matches('$')
                    .trim();
                let inner_unwrapped = if inner_clean.starts_with('(') && inner_clean.ends_with(')')
                {
                    &inner_clean[1..inner_clean.len() - 1]
                } else {
                    inner_clean
                };
                let remainder = format!("{}{}", &trimmed[..start], &trimmed[end + 1..]);
                let rem_clean = remainder.trim();
                let include = if rem_clean.is_empty() || rem_clean == "^$" || rem_clean == "^" {
                    ".*".to_string()
                } else if Regex::new(rem_clean).is_ok() {
                    rem_clean.to_string()
                } else {
                    ".*".to_string()
                };
                let exclude = if !inner_unwrapped.is_empty() && Regex::new(inner_unwrapped).is_ok()
                {
                    Some(inner_unwrapped.to_string())
                } else {
                    warnings.push(format!(
                        "表过滤负向前瞻正则 '{}' 无法无损转换，已降级为全表匹配，请人工核对排除规则",
                        trimmed
                    ));
                    None
                };
                return (include, exclude, warnings);
            }
        }
    }

    // Standard regex validation via Rust `regex`
    if Regex::new(trimmed).is_ok() {
        (trimmed.to_string(), None, warnings)
    } else {
        warnings.push(format!(
            "源表正则 '{}' 包含 Rust 正则引擎不支持的语法，已回退为 '.*'，导入后请手动调整排除正则",
            trimmed
        ));
        (".*".to_string(), None, warnings)
    }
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
        match crate::domain::cron_sched::normalize_cron_expr(raw) {
            Ok(norm) => {
                sched.schedule_type = "periodic".to_string();
                sched.cycle = "cron".to_string();
                sched.cron_expression = Some(norm);
                return sched;
            }
            Err(_) => {
                warnings.push(format!(
                    "原调度 Cron 表达式 '{}' 不符合标准 5/6/7 段格式，已暂设为每日 00:00，导入后请核对调度时间",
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
}
