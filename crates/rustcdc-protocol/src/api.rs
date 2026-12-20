use crate::{CheckpointState, EngineType, OfflineTaskConfig, RealtimeTaskConfig, SyncMode};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fmt;
use zeroize::{Zeroize, ZeroizeOnDrop};

/// Data source connection info delivered over HTTPS and piped to workers via stdin (never written to disk).
#[derive(Clone, Serialize, Deserialize, Zeroize, ZeroizeOnDrop)]
pub struct DataSourceSpec {
    pub id: i64,
    pub name: String,
    #[zeroize(skip)]
    pub engine_type: EngineType,
    #[serde(default)]
    pub protocol: Option<String>,
    pub host: String,
    pub port: u16,
    #[zeroize(skip)]
    pub http_port: Option<u16>,
    pub database: String,
    pub username: String,
    pub password: String,
    #[zeroize(skip)]
    pub verify_ssl: bool,
    #[serde(default)]
    #[zeroize(skip)]
    pub extra_config: BTreeMap<String, serde_json::Value>,
}

fn is_secret_key_name(key: &str) -> bool {
    let lk = key.to_ascii_lowercase();
    if matches!(
        lk.as_str(),
        "token_type" | "private_key_path" | "auth_mode" | "auth_type"
    ) {
        return false;
    }
    lk.contains("password")
        || lk.contains("passphrase")
        || lk.contains("secret")
        || lk.contains("token")
        || lk.contains("api_key")
        || lk.contains("access_key_secret")
        || lk.contains("private_key")
}

pub fn redact_uri_creds_with_mask(raw: &str, mask: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    let mut rest = raw;
    while let Some(scheme_pos) = rest.find("://") {
        let after_scheme = scheme_pos + 3;
        out.push_str(&rest[..after_scheme]);
        let tail = &rest[after_scheme..];
        let delim_end = tail
            .find(['/', '?', '#', ' ', '\t', '\r', '\n'])
            .unwrap_or(tail.len());
        let next_scheme_end = tail.find("://").unwrap_or(tail.len());
        let auth_end = delim_end.min(next_scheme_end);
        let authority = &tail[..auth_end];
        if let Some(at_pos) = authority.rfind('@') {
            let userinfo = &authority[..at_pos];
            if let Some(colon_pos) = userinfo.find(':') {
                out.push_str(&userinfo[..=colon_pos]);
                out.push_str(mask);
                out.push_str(&authority[at_pos..]);
            } else {
                out.push_str(authority);
            }
        } else {
            out.push_str(authority);
        }
        rest = &tail[auth_end..];
    }
    out.push_str(rest);
    out
}

pub fn redact_uri_creds(raw: &str) -> String {
    redact_uri_creds_with_mask(raw, "***REDACTED***")
}

fn redact_json_value(v: &serde_json::Value, force_secret: bool) -> serde_json::Value {
    match v {
        serde_json::Value::String(s) => {
            if force_secret {
                serde_json::Value::String("***REDACTED***".to_string())
            } else {
                serde_json::Value::String(redact_uri_creds(s))
            }
        }
        serde_json::Value::Array(arr) => serde_json::Value::Array(
            arr.iter()
                .map(|item| redact_json_value(item, force_secret))
                .collect(),
        ),
        serde_json::Value::Object(map) => {
            let mut out = serde_json::Map::with_capacity(map.len());
            for (k, val) in map {
                let child_secret = force_secret || is_secret_key_name(k);
                out.insert(k.clone(), redact_json_value(val, child_secret));
            }
            serde_json::Value::Object(out)
        }
        serde_json::Value::Number(_) | serde_json::Value::Bool(_) if force_secret => {
            serde_json::Value::String("********".into())
        }
        other => other.clone(),
    }
}

impl fmt::Debug for DataSourceSpec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let safe_extra: BTreeMap<&str, serde_json::Value> = self
            .extra_config
            .iter()
            .map(|(k, v)| (k.as_str(), redact_json_value(v, is_secret_key_name(k))))
            .collect();
        f.debug_struct("DataSourceSpec")
            .field("id", &self.id)
            .field("name", &self.name)
            .field("engine_type", &self.engine_type)
            .field("protocol", &self.protocol)
            .field("host", &self.host)
            .field("port", &self.port)
            .field("http_port", &self.http_port)
            .field("database", &self.database)
            .field("username", &self.username)
            .field("password", &"***REDACTED***")
            .field("verify_ssl", &self.verify_ssl)
            .field("extra_config", &safe_extra)
            .finish()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case")]
#[allow(clippy::large_enum_variant)]
pub enum TaskRuntimeSpec {
    Realtime {
        config: RealtimeTaskConfig,
        initial_checkpoint: Option<CheckpointState>,
    },
    Offline {
        config: OfflineTaskConfig,
        biz_date: String,
        /// Exact scheduled trigger timestamp (RFC3339 / ISO8601) for hour/minute schedule macros
        #[serde(default)]
        scheduled_for: Option<String>,
    },
}

fn default_worker_lease_ttl_secs() -> u64 {
    75
}

/// Complete payload written by Manager to Worker stdin on startup.
#[derive(Clone, Serialize, Deserialize)]
pub struct WorkerBootstrapPayload {
    pub api_base_url: String,
    pub node_key: String,
    /// Passed only through anonymous stdin pipe to authenticate worker callbacks
    pub node_secret: String,
    pub task_id: i64,
    pub task_name: String,
    pub run_id: i64,
    pub fencing_token: i64,
    #[serde(default = "default_worker_lease_ttl_secs")]
    pub lease_ttl_secs: u64,
    pub sync_mode: SyncMode,
    pub wal_dir: String,
    pub source_ds: DataSourceSpec,
    #[serde(default)]
    pub extra_source_ds: Vec<DataSourceSpec>,
    pub target_ds: DataSourceSpec,
    pub spec: TaskRuntimeSpec,
}

impl fmt::Debug for WorkerBootstrapPayload {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let safe_api_base_url = redact_uri_creds(&self.api_base_url);
        f.debug_struct("WorkerBootstrapPayload")
            .field("api_base_url", &safe_api_base_url)
            .field("node_key", &self.node_key)
            .field("node_secret", &"***REDACTED***")
            .field("task_id", &self.task_id)
            .field("task_name", &self.task_name)
            .field("run_id", &self.run_id)
            .field("fencing_token", &self.fencing_token)
            .field("lease_ttl_secs", &self.lease_ttl_secs)
            .field("sync_mode", &self.sync_mode)
            .field("wal_dir", &self.wal_dir)
            .field("source_ds", &self.source_ds)
            .field("extra_source_ds", &self.extra_source_ds)
            .field("target_ds", &self.target_ds)
            .field("spec", &self.spec)
            .finish()
    }
}

impl Drop for WorkerBootstrapPayload {
    fn drop(&mut self) {
        self.node_secret.zeroize();
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerHeartbeatEntry {
    pub task_id: i64,
    pub run_id: i64,
    pub fencing_token: i64,
    pub pid: u32,
    pub status: String,
    pub rss_mb: f64,
    pub cpu_pct: f64,
    pub rows_read: u64,
    pub rows_written: u64,
    pub bytes_written: u64,
    pub dirty_rows: u64,
    pub business_lag_ms: i64,
    pub transport_lag_ms: i64,
    pub backpressure_pct: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HeartbeatRequest {
    pub hostname: String,
    pub host_ip: String,
    pub version: String,
    pub max_slots: u32,
    pub used_slots: u32,
    pub cpu_usage: f64,
    pub mem_usage_mb: u64,
    pub mem_total_mb: u64,
    #[serde(default)]
    pub boot_id: Option<String>,
    #[serde(default)]
    pub workers: Vec<WorkerHeartbeatEntry>,
}

/// Signed agent maintenance window request (`POST /api/v1/agent/maintenance`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeMaintenanceRequest {
    /// "enter_restart" | "exit_restart" | "drain" | "resume"
    pub action: String,
    #[serde(default)]
    pub ttl_secs: Option<u64>,
    #[serde(default)]
    pub reason: Option<String>,
    /// When true, `enter_restart` atomically checks that no sibling node in the same resource
    /// group is currently restarting, returning 409 Conflict so rolling deploys serialize cleanly.
    #[serde(default)]
    pub respect_rolling_lock: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeMaintenanceResponse {
    pub ok: bool,
    pub status: String,
    #[serde(default)]
    pub maintenance_until: Option<String>,
    #[serde(default)]
    pub active_workers: Option<u32>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CommandType {
    Start,
    Pause,
    Resume,
    Stop,
    Restart,
    ReloadTables,
    Reconcile,
    RunOffline,
    TestConnection,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeCommand {
    pub command_id: i64,
    pub task_id: Option<i64>,
    pub run_id: Option<i64>,
    pub command_type: CommandType,
    pub payload: serde_json::Value,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HeartbeatResponse {
    pub server_time: DateTime<Utc>,
    pub lease_ttl_secs: u64,
    #[serde(default)]
    pub commands: Vec<NodeCommand>,
}

/// Read-only connectivity & HMAC authentication check response (`GET /api/v1/agent/ping`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PingResponse {
    pub ok: bool,
    pub server_time: DateTime<Utc>,
    pub lease_ttl_secs: u64,
    #[serde(default)]
    pub node_name: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CommandAckRequest {
    pub status: String, // "acked" | "done" | "failed"
    #[serde(default)]
    pub message: Option<String>,
    #[serde(default)]
    pub result: Option<serde_json::Value>,
}

/// Real-time throughput, snapshot ETA, and incremental lag catch-up telemetry reported by workers.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct RuntimeTelemetry {
    #[serde(default)]
    pub rows_per_sec: f64,
    #[serde(default)]
    pub bytes_per_sec: f64,
    #[serde(default)]
    pub snapshot_total_rows: u64,
    #[serde(default)]
    pub snapshot_done_rows: u64,
    #[serde(default)]
    pub snapshot_total_bytes: u64,
    #[serde(default)]
    pub snapshot_done_bytes: u64,
    #[serde(default)]
    pub snapshot_eta_secs: Option<u64>,
    #[serde(default)]
    pub snapshot_eta_basis: Option<String>,
    /// "caught_up" | "draining" | "steady" | "growing" | "unknown"
    #[serde(default)]
    pub lag_trend: Option<String>,
    /// Seconds of business lag drained per wall-clock second (>0 converging, <0 growing).
    #[serde(default)]
    pub lag_drain_rate: Option<f64>,
    #[serde(default)]
    pub catchup_eta_secs: Option<u64>,
    #[serde(default)]
    pub binlog_backlog_bytes: Option<u64>,
    #[serde(default)]
    pub binlog_consume_bps: Option<f64>,
    #[serde(default)]
    pub binlog_produce_bps: Option<f64>,
    #[serde(default)]
    pub last_event_ts_ms: Option<i64>,
    #[serde(default)]
    pub reported_at_ms: i64,
    #[serde(default)]
    pub offline_total_rows: Option<u64>,
    #[serde(default)]
    pub offline_total_bytes: Option<u64>,
    #[serde(default)]
    pub offline_eta_secs: Option<u64>,
    #[serde(default)]
    pub rows_filtered: u64,
    #[serde(default)]
    pub read_ms: u64,
    #[serde(default)]
    pub transform_ms: u64,
    #[serde(default)]
    pub write_ms: u64,
    #[serde(default)]
    pub wait_reader_ms: u64,
    #[serde(default)]
    pub wait_writer_ms: u64,
    #[serde(default)]
    pub split_retries: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TaskStatusReport {
    pub task_id: i64,
    pub run_id: i64,
    pub fencing_token: i64,
    pub worker_pid: Option<u32>,
    pub status: String,
    pub rows_read: u64,
    pub rows_written: u64,
    pub bytes_written: u64,
    pub dirty_rows: u64,
    pub business_lag_ms: i64,
    pub transport_lag_ms: i64,
    pub backpressure_pct: f64,
    pub rss_mb: f64,
    #[serde(default)]
    pub error_summary: Option<String>,
    #[serde(default)]
    pub table_statuses: Vec<TableStatusReportItem>,
    #[serde(default)]
    pub telemetry: Option<RuntimeTelemetry>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableStatusReportItem {
    pub source_db: String,
    pub source_table: String,
    pub target_db: String,
    pub target_table: String,
    pub stage: String,
    pub snapshot_total_rows: u64,
    pub snapshot_done_rows: u64,
    #[serde(default)]
    pub snapshot_total_bytes: u64,
    #[serde(default)]
    pub snapshot_done_bytes: u64,
    #[serde(default)]
    pub snapshot_eta_secs: Option<u64>,
    pub inc_rows: u64,
    #[serde(default)]
    pub last_event_at: Option<DateTime<Utc>>,
    #[serde(default)]
    pub last_error: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DdlAuditReport {
    pub task_id: i64,
    pub fencing_token: i64,
    pub source_db: String,
    pub source_table: String,
    pub ddl_type: String,
    pub source_ddl: String,
    #[serde(default)]
    pub target_ddl: Option<String>,
    pub policy_applied: String,
    pub status: String,
    #[serde(default)]
    pub error_message: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DirtyRecordReport {
    pub task_id: i64,
    pub run_id: i64,
    pub fencing_token: i64,
    pub source_db: String,
    pub source_table: String,
    pub reason: String,
    #[serde(default)]
    pub raw_sample: Option<serde_json::Value>,
    #[serde(default)]
    pub doris_error_url: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReconcileTableResult {
    pub source_db: String,
    pub source_table: String,
    pub target_db: String,
    pub target_table: String,
    pub source_count: i64,
    pub target_count: i64,
    pub diff_count: i64,
    pub matched: bool,
    /// Effective primary key columns used for sample diff / detail inspection / repair.
    #[serde(default)]
    pub pk_columns: Vec<String>,
    #[serde(default)]
    pub checksum_source: Option<String>,
    #[serde(default)]
    pub checksum_target: Option<String>,
    #[serde(default)]
    pub sample_diff_keys: Vec<String>,
    /// Keys present in target but absent from source (detected during reverse scan).
    #[serde(default)]
    pub extra_target_keys: Vec<String>,
    /// Column/type/PK differences reported in `schema_diff` mode.
    #[serde(default)]
    pub schema_diffs: Vec<String>,
    /// Secondary index differences reported in `index_diff` mode.
    #[serde(default)]
    pub index_diffs: Vec<String>,
    #[serde(default)]
    pub compared_columns: Vec<String>,
    #[serde(default)]
    pub skipped_columns: Vec<String>,
    #[serde(default)]
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReconcileReportRequest {
    #[serde(default)]
    pub reconcile_job_id: Option<i64>,
    pub task_id: i64,
    pub run_id: Option<i64>,
    pub trigger_type: String,
    pub mode: String,
    pub status: String,
    pub total_tables: usize,
    pub matched_tables: usize,
    pub diff_tables: usize,
    pub details: Vec<ReconcileTableResult>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LogEntryItem {
    pub level: String,
    pub timestamp: DateTime<Utc>,
    pub message: String,
    #[serde(default)]
    pub fields: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LogBatchRequest {
    pub task_id: i64,
    pub run_id: i64,
    pub fencing_token: i64,
    pub entries: Vec<LogEntryItem>,
}

/// Single column value comparison for reconcile 3-column field diff viewer.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReconcileFieldDiffRow {
    pub column: String,
    pub source_value: Option<String>,
    pub target_value: Option<String>,
    /// "changed" | "missing_in_target" | "extra_in_target" | "same"
    pub diff_kind: String,
}

/// Full source vs target comparison for one primary key value.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReconcileKeyDiffDetail {
    pub pk_key: String,
    /// "changed" | "missing_in_target" | "extra_in_target" | "matched"
    pub status: String,
    pub fields: Vec<ReconcileFieldDiffRow>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskPrecheckSeverity {
    Error,
    Warn,
    Info,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TaskPrecheckItem {
    pub code: String,
    pub severity: TaskPrecheckSeverity,
    pub table: String,
    #[serde(default)]
    pub column: Option<String>,
    pub message: String,
    #[serde(default)]
    pub suggestion: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TaskPrecheckResponse {
    pub ok: bool,
    pub blocking_count: usize,
    pub warning_count: usize,
    pub items: Vec<TaskPrecheckItem>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LineageNode {
    pub id: String,
    pub label: String,
    pub node_type: String, // "database" | "table"
    pub data_source_id: i64,
    pub data_source_name: String,
    pub engine_type: String,
    pub database: String,
    #[serde(default)]
    pub table: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LineageFieldEdge {
    pub source_column: String,
    pub target_column: String,
    #[serde(default)]
    pub transform: Option<String>,
    #[serde(default)]
    pub constant_expr: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LineageEdge {
    pub id: String,
    pub source_id: String,
    pub target_id: String,
    pub task_id: i64,
    pub task_name: String,
    pub sync_mode: String,
    pub task_status: String,
    pub granularity: String, // "database" | "table"
    #[serde(default)]
    pub field_mappings: Vec<LineageFieldEdge>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LineageGraphResponse {
    pub nodes: Vec<LineageNode>,
    pub edges: Vec<LineageEdge>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn datasource_debug_never_leaks_password() {
        let mut extra = BTreeMap::new();
        extra.insert("sasl_password".to_string(), serde_json::json!("KAFKA_PASS_123"));
        extra.insert(
            "uri".to_string(),
            serde_json::json!("redis://:REDIS_URI_SECRET@10.0.0.1:6379/0"),
        );
        extra.insert(
            "mongo_uri".to_string(),
            serde_json::json!("mongodb://admin:MONGO_PASS_888@10.0.0.2:27017/db"),
        );
        extra.insert(
            "api_keys".to_string(),
            serde_json::json!(["NESTED_KEY_ABC", {"inner": "NESTED_OBJ_DEF"}]),
        );
        let ds = DataSourceSpec {
            id: 1,
            name: "prod".to_string(),
            engine_type: EngineType::Mysql,
            protocol: Some("mysql".to_string()),
            host: "127.0.0.1".to_string(),
            port: 3306,
            http_port: None,
            database: "app".to_string(),
            username: "root".to_string(),
            password: "TOP_SECRET_PASSWORD_999".to_string(),
            verify_ssl: false,
            extra_config: extra,
        };
        let dbg = format!("{:?}", ds);
        assert!(!dbg.contains("TOP_SECRET_PASSWORD_999"));
        assert!(!dbg.contains("KAFKA_PASS_123"));
        assert!(!dbg.contains("REDIS_URI_SECRET"));
        assert!(!dbg.contains("MONGO_PASS_888"));
        assert!(!dbg.contains("NESTED_KEY_ABC"));
        assert!(!dbg.contains("NESTED_OBJ_DEF"));
        assert!(dbg.contains("REDACTED"));
    }

    #[test]
    fn redact_uri_creds_handles_multi_uri_and_delimiters() {
        assert_eq!(
            redact_uri_creds("redis://:PASS1@h1:6379,redis://:PASS2@h2:6379/0"),
            "redis://:***REDACTED***@h1:6379,redis://:***REDACTED***@h2:6379/0"
        );
        assert_eq!(
            redact_uri_creds("redis://:PASS1@h1:6379,redis://:PASS2@h2:6379"),
            "redis://:***REDACTED***@h1:6379,redis://:***REDACTED***@h2:6379"
        );
        assert_eq!(
            redact_uri_creds("http://user:SECRET@host:8080?email=a:b@c.com#frag@x"),
            "http://user:***REDACTED***@host:8080?email=a:b@c.com#frag@x"
        );
        assert_eq!(
            redact_uri_creds("http://u1:P1@h1\thttp://u2:P2@h2\nhttp://u3:P3@h3"),
            "http://u1:***REDACTED***@h1\thttp://u2:***REDACTED***@h2\nhttp://u3:***REDACTED***@h3"
        );
        assert_eq!(
            redact_uri_creds("mongodb://admin:MONGO_PASS@h1:27017,h2:27017/app"),
            "mongodb://admin:***REDACTED***@h1:27017,h2:27017/app"
        );
    }

    #[test]
    fn redact_json_value_redacts_secret_primitives_without_touching_normal_values() {
        let input = serde_json::json!({
            "pin_secret": 987654,
            "token_flag": true,
            "empty_token": null,
            "api_keys": [12345, false, "RAW_KEY"],
            "timeout_secs": 30,
            "verify_tls": true
        });
        let redacted = redact_json_value(&input, false);
        assert_eq!(redacted["pin_secret"], serde_json::json!("********"));
        assert_eq!(redacted["token_flag"], serde_json::json!("********"));
        assert_eq!(redacted["empty_token"], serde_json::Value::Null);
        assert_eq!(
            redacted["api_keys"],
            serde_json::json!(["********", "********", "***REDACTED***"])
        );
        assert_eq!(redacted["timeout_secs"], serde_json::json!(30));
        assert_eq!(redacted["verify_tls"], serde_json::json!(true));
    }

    #[test]
    fn worker_bootstrap_debug_includes_lease_ttl_and_redacts_api_base_url() {
        let ds = DataSourceSpec {
            id: 1,
            name: "ds".to_string(),
            engine_type: EngineType::Mysql,
            protocol: None,
            host: "127.0.0.1".to_string(),
            port: 3306,
            http_port: None,
            database: "app".to_string(),
            username: "root".to_string(),
            password: "DS_PASSWORD".to_string(),
            verify_ssl: false,
            extra_config: BTreeMap::new(),
        };
        let payload = WorkerBootstrapPayload {
            api_base_url: "https://worker:CONTROL_PLANE_SECRET@cp.internal:8080/api".to_string(),
            node_key: "node-1".to_string(),
            node_secret: "NODE_SECRET_XYZ".to_string(),
            task_id: 10,
            task_name: "t1".to_string(),
            run_id: 20,
            fencing_token: 3,
            lease_ttl_secs: 90,
            sync_mode: SyncMode::Offline,
            wal_dir: "/tmp/wal".to_string(),
            source_ds: ds.clone(),
            extra_source_ds: Vec::new(),
            target_ds: ds,
            spec: TaskRuntimeSpec::Offline {
                config: serde_json::from_value(serde_json::json!({
                    "source": {
                        "engine_type": "mysql",
                        "data_source_id": 1,
                        "database": "app",
                        "table": "orders"
                    },
                    "target": {
                        "engine_type": "mysql",
                        "data_source_id": 1,
                        "database": "ods",
                        "table": "orders"
                    }
                }))
                .unwrap(),
                biz_date: "2026-12-10".to_string(),
                scheduled_for: None,
            },
        };
        let dbg = format!("{:?}", payload);
        assert!(dbg.contains("lease_ttl_secs: 90"));
        assert!(!dbg.contains("CONTROL_PLANE_SECRET"));
        assert!(!dbg.contains("NODE_SECRET_XYZ"));
        assert!(!dbg.contains("DS_PASSWORD"));
        assert!(dbg.contains("https://worker:***REDACTED***@cp.internal:8080/api"));
    }
}
