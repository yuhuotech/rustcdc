use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SyncMode {
    Realtime,
    Offline,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskType {
    WholeDb,
    SingleTable,
    Sharding,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EngineType {
    Mysql,
    Doris,
    Elasticsearch,
    Kafka,
    Cos,
    Postgres,
    Mongodb,
    Redis,
    Clickhouse,
    Hdfs,
    Snowflake,
    Kingbase,
    Oceanbase,
    Sqlserver,
    Stream,
    File,
    Rustsql,
}

impl EngineType {
    pub fn as_str(&self) -> &'static str {
        match self {
            EngineType::Mysql => "mysql",
            EngineType::Doris => "doris",
            EngineType::Elasticsearch => "elasticsearch",
            EngineType::Kafka => "kafka",
            EngineType::Cos => "cos",
            EngineType::Postgres => "postgres",
            EngineType::Mongodb => "mongodb",
            EngineType::Redis => "redis",
            EngineType::Clickhouse => "clickhouse",
            EngineType::Hdfs => "hdfs",
            EngineType::Snowflake => "snowflake",
            EngineType::Kingbase => "kingbase",
            EngineType::Oceanbase => "oceanbase",
            EngineType::Sqlserver => "sqlserver",
            EngineType::Stream => "stream",
            EngineType::File => "file",
            EngineType::Rustsql => "rustsql",
        }
    }

    pub fn is_relational_sql(&self) -> bool {
        matches!(
            self,
            EngineType::Mysql
                | EngineType::Doris
                | EngineType::Postgres
                | EngineType::Clickhouse
                | EngineType::Snowflake
                | EngineType::Kingbase
                | EngineType::Oceanbase
                | EngineType::Sqlserver
                | EngineType::Rustsql
        )
    }

    pub fn is_mysql_protocol(&self) -> bool {
        matches!(self, EngineType::Mysql | EngineType::Oceanbase)
    }

    pub fn is_postgres_protocol(&self) -> bool {
        matches!(self, EngineType::Postgres | EngineType::Kingbase)
    }
}

/// Restricts whether a configured DataSource may be used as a sync source, target, or both.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DataSourceRole {
    #[default]
    Both,
    SourceOnly,
    TargetOnly,
}

impl DataSourceRole {
    pub fn as_str(&self) -> &'static str {
        match self {
            DataSourceRole::Both => "both",
            DataSourceRole::SourceOnly => "source_only",
            DataSourceRole::TargetOnly => "target_only",
        }
    }

    pub fn parse_str(raw: &str) -> Self {
        match raw.trim().to_ascii_lowercase().as_str() {
            "source_only" | "source" => DataSourceRole::SourceOnly,
            "target_only" | "target" => DataSourceRole::TargetOnly,
            _ => DataSourceRole::Both,
        }
    }

    pub fn can_be_source(&self) -> bool {
        matches!(self, DataSourceRole::Both | DataSourceRole::SourceOnly)
    }

    pub fn can_be_target(&self) -> bool {
        matches!(self, DataSourceRole::Both | DataSourceRole::TargetOnly)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TableScopeMode {
    AllDatabases,
    SelectedTables,
    SelectedDatabases,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReadMode {
    FullAndIncremental,
    IncrementalOnly,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StartupMode {
    Initial,
    LatestOffset,
    Timestamp,
    SpecificOffset,
    Gtid,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConsistencySemantics {
    AtLeastOnce,
    ExactlyOnce,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DmlOp {
    Insert,
    Update,
    Delete,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WriteMode {
    Upsert,
    Append,
    Replace,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NameMatchStrategy {
    SameAsSource,
    Custom,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CaseStrategy {
    KeepSource,
    Upper,
    Lower,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ResourceAllocMode {
    Fixed,
    ByPhase,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DdlAction {
    AutoApply,
    Ignore,
    ErrorStop,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DdlErrorPolicy {
    AllError,
    IgnoreIfConsistent,
    IgnoreIfCompatible,
    IgnoreAll,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WriteErrorPolicy {
    Restart,
    PartialStop,
    Ignore,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReconcileMode {
    RowCount,
    Checksum,
    SampleRowDiff,
    SchemaDiff,
    IndexDiff,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DirtyThresholdUnit {
    Rows,
    Percent,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RateLimitUnit {
    RowsPerSec,
    MbPerSec,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SelfDependency {
    SerialOnSuccess,
    WaitPreviousFinish,
    Parallel,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NotNullEnforcer {
    Drop,
    Error,
    Default,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UpsertMaterialize {
    None,
    Auto,
    Force,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DorisIncrementalMode {
    WatermarkPoll,
    DorisBinlog,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DatabaseTableRule {
    #[serde(default)]
    pub data_source_id: Option<i64>,
    pub database: String,
    #[serde(default = "default_match_all_regex")]
    pub table_regex: String,
    #[serde(default)]
    pub exclude_table_regex: Option<String>,
}

fn default_match_all_regex() -> String {
    ".*".to_string()
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SelectedTableRef {
    #[serde(default)]
    pub data_source_id: Option<i64>,
    pub database: String,
    pub table: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct StartupPosition {
    #[serde(default = "default_startup_mode")]
    pub mode: StartupMode,
    #[serde(default)]
    pub timestamp_ms: Option<i64>,
    #[serde(default)]
    pub binlog_file: Option<String>,
    #[serde(default)]
    pub binlog_pos: Option<u64>,
    #[serde(default)]
    pub gtid_set: Option<String>,
}

fn default_startup_mode() -> StartupMode {
    StartupMode::Initial
}

impl Default for StartupPosition {
    fn default() -> Self {
        Self {
            mode: StartupMode::Initial,
            timestamp_ms: None,
            binlog_file: None,
            binlog_pos: None,
            gtid_set: None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DorisSourceIncrementalConfig {
    #[serde(default = "default_doris_inc_mode")]
    pub mode: DorisIncrementalMode,
    #[serde(default)]
    pub watermark_column: Option<String>,
    #[serde(default = "default_poll_interval_secs")]
    pub poll_interval_secs: u64,
    #[serde(default = "default_lookback_secs")]
    pub lookback_window_secs: u64,
}

fn default_doris_inc_mode() -> DorisIncrementalMode {
    DorisIncrementalMode::WatermarkPoll
}
fn default_poll_interval_secs() -> u64 {
    5
}
fn default_lookback_secs() -> u64 {
    60
}

impl Default for DorisSourceIncrementalConfig {
    fn default() -> Self {
        Self {
            mode: DorisIncrementalMode::WatermarkPoll,
            watermark_column: None,
            poll_interval_secs: 5,
            lookback_window_secs: 60,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RealtimeSourceConfig {
    pub engine_type: EngineType,
    pub data_source_id: i64,
    #[serde(default)]
    pub extra_data_source_ids: Vec<i64>,
    #[serde(default = "default_scope_mode")]
    pub scope_mode: TableScopeMode,
    #[serde(default)]
    pub database_rules: Vec<DatabaseTableRule>,
    #[serde(default)]
    pub selected_tables: Vec<SelectedTableRef>,
    #[serde(default = "default_read_mode")]
    pub read_mode: ReadMode,
    #[serde(default)]
    pub startup_position: StartupPosition,
    #[serde(default = "default_consistency")]
    pub consistency: ConsistencySemantics,
    /// DML operations to FILTER OUT (drop). Empty = sync all insert/update/delete.
    #[serde(default)]
    pub filtered_ops: Vec<DmlOp>,
    #[serde(default = "default_timezone")]
    pub timezone: String,
    #[serde(default)]
    pub sync_ghost_temp_tables: bool,
    /// Max rows fetched per MySQL snapshot SELECT query (`ORDER BY pk ASC LIMIT N`),
    /// independent of `scan.incremental.snapshot.chunk.size` (which controls chunk planning).
    #[serde(default = "default_snapshot_fetch_size")]
    pub snapshot_fetch_size: usize,
    #[serde(default)]
    pub doris_incremental: Option<DorisSourceIncrementalConfig>,
    #[serde(default)]
    pub advanced_params: BTreeMap<String, String>,
}

fn default_scope_mode() -> TableScopeMode {
    TableScopeMode::SelectedDatabases
}
fn default_read_mode() -> ReadMode {
    ReadMode::FullAndIncremental
}
fn default_consistency() -> ConsistencySemantics {
    ConsistencySemantics::AtLeastOnce
}
fn default_timezone() -> String {
    "Asia/Shanghai".to_string()
}
fn default_snapshot_fetch_size() -> usize {
    10_000
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SystemMetadataConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default = "default_true")]
    pub include_processing_time: bool,
    #[serde(default = "default_processing_time_col")]
    pub processing_time_column: String,
    #[serde(default)]
    pub include_op_type: bool,
    #[serde(default)]
    pub include_event_time: bool,
    #[serde(default)]
    pub include_source_db: bool,
    #[serde(default)]
    pub include_source_table: bool,
    #[serde(default)]
    pub include_source_ds_id: bool,
}

fn default_true() -> bool {
    true
}
fn default_processing_time_col() -> String {
    "_rustcdc_ingest_time".to_string()
}

impl Default for SystemMetadataConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            include_processing_time: true,
            processing_time_column: default_processing_time_col(),
            include_op_type: false,
            include_event_time: false,
            include_source_db: false,
            include_source_table: false,
            include_source_ds_id: false,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TableMappingOverride {
    pub source_db: String,
    pub source_table: String,
    #[serde(default)]
    pub target_db: Option<String>,
    #[serde(default)]
    pub target_table: Option<String>,
    #[serde(default)]
    pub custom_primary_keys: Vec<String>,
    #[serde(default)]
    pub column_type_overrides: BTreeMap<String, String>,
    #[serde(default)]
    pub excluded_columns: Vec<String>,
    #[serde(default)]
    pub buckets: Option<String>,
    #[serde(default)]
    pub where_filter: Option<String>,
    /// Optional read-only custom SQL (DQL-on-CDC) wrapped as a subquery and hydrated by driving-table PK.
    #[serde(default)]
    pub custom_sql: Option<String>,
    /// Optional PK column name in `custom_sql` output matching the driving table's PK.
    #[serde(default)]
    pub custom_sql_pk_column: Option<String>,
    /// Per-table explicit field mappings (overrides global `target.field_mappings` for this table).
    #[serde(default)]
    pub field_mappings: Vec<FieldMappingItem>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RealtimeTargetConfig {
    pub engine_type: EngineType,
    pub data_source_id: i64,
    #[serde(default = "default_write_mode")]
    pub write_mode: WriteMode,
    #[serde(default = "default_name_match")]
    pub db_match_strategy: NameMatchStrategy,
    #[serde(default)]
    pub custom_db_name: Option<String>,
    #[serde(default = "default_name_match")]
    pub table_match_strategy: NameMatchStrategy,
    #[serde(default)]
    pub custom_table_template: Option<String>,
    #[serde(default = "default_case_strategy")]
    pub case_strategy: CaseStrategy,
    #[serde(default)]
    pub system_metadata: SystemMetadataConfig,
    #[serde(default)]
    pub table_overrides: Vec<TableMappingOverride>,
    /// Single-table realtime mode explicit column mapping
    #[serde(default)]
    pub field_mappings: Vec<FieldMappingItem>,
    #[serde(default)]
    pub advanced_params: BTreeMap<String, String>,
}

fn default_write_mode() -> WriteMode {
    WriteMode::Upsert
}
fn default_name_match() -> NameMatchStrategy {
    NameMatchStrategy::SameAsSource
}
fn default_case_strategy() -> CaseStrategy {
    CaseStrategy::KeepSource
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TableReconcileOverride {
    pub source_db: String,
    pub source_table: String,
    pub enabled: bool,
    #[serde(default)]
    pub sync_primary_keys: Vec<String>,
    #[serde(default)]
    pub mode: Option<ReconcileMode>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ReconcileConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default = "default_reconcile_mode")]
    pub mode: ReconcileMode,
    #[serde(default)]
    pub schedule_cron: Option<String>,
    /// Periodic automatic reconciliation interval in minutes (e.g. 60 = every hour).
    #[serde(default)]
    pub schedule_interval_mins: Option<u32>,
    /// Optional task-wide SQL WHERE filter applied on source tables during reconciliation.
    #[serde(default)]
    pub source_filter: Option<String>,
    /// Optional task-wide SQL WHERE filter applied on target tables during reconciliation.
    #[serde(default)]
    pub target_filter: Option<String>,
    #[serde(default = "default_reconcile_tolerance_secs")]
    pub lag_tolerance_secs: u64,
    #[serde(default = "default_reconcile_concurrency")]
    pub max_concurrency: u32,
    #[serde(default)]
    pub table_overrides: Vec<TableReconcileOverride>,
}

fn default_reconcile_mode() -> ReconcileMode {
    ReconcileMode::RowCount
}
fn default_reconcile_tolerance_secs() -> u64 {
    120
}
fn default_reconcile_concurrency() -> u32 {
    2
}

impl Default for ReconcileConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            mode: ReconcileMode::RowCount,
            schedule_cron: None,
            schedule_interval_mins: None,
            source_filter: None,
            target_filter: None,
            lag_tolerance_secs: 120,
            max_concurrency: 2,
            table_overrides: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct PhaseResourceSpec {
    #[serde(default = "default_jm_cu")]
    pub manager_spec: f64,
    #[serde(default = "default_tm_cu")]
    pub worker_spec: f64,
    #[serde(default = "default_parallelism")]
    pub parallelism: u32,
}

fn default_jm_cu() -> f64 {
    1.0
}
fn default_tm_cu() -> f64 {
    1.5
}
fn default_parallelism() -> u32 {
    2
}

impl Default for PhaseResourceSpec {
    fn default() -> Self {
        Self {
            manager_spec: 1.0,
            worker_spec: 1.5,
            parallelism: 2,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DdlPolicyConfig {
    #[serde(default = "default_auto_apply")]
    pub create_table: DdlAction,
    #[serde(default = "default_ignore")]
    pub drop_table: DdlAction,
    #[serde(default = "default_ignore")]
    pub rename_table: DdlAction,
    #[serde(default = "default_ignore")]
    pub truncate_table: DdlAction,
    #[serde(default = "default_auto_apply")]
    pub add_column: DdlAction,
    #[serde(default = "default_auto_apply")]
    pub drop_column: DdlAction,
    #[serde(default = "default_auto_apply")]
    pub rename_column: DdlAction,
    #[serde(default = "default_auto_apply")]
    pub modify_column_type: DdlAction,
    #[serde(default = "default_auto_apply")]
    pub sync_default_value: DdlAction,
    #[serde(default = "default_ddl_error_policy")]
    pub error_policy: DdlErrorPolicy,
}

fn default_auto_apply() -> DdlAction {
    DdlAction::AutoApply
}
fn default_ignore() -> DdlAction {
    DdlAction::Ignore
}
fn default_ddl_error_policy() -> DdlErrorPolicy {
    DdlErrorPolicy::AllError
}

impl Default for DdlPolicyConfig {
    fn default() -> Self {
        Self {
            create_table: DdlAction::AutoApply,
            drop_table: DdlAction::Ignore,
            rename_table: DdlAction::Ignore,
            truncate_table: DdlAction::Ignore,
            add_column: DdlAction::AutoApply,
            drop_column: DdlAction::AutoApply,
            rename_column: DdlAction::AutoApply,
            modify_column_type: DdlAction::AutoApply,
            sync_default_value: DdlAction::AutoApply,
            error_policy: DdlErrorPolicy::AllError,
        }
    }
}

/// Strategy when source table contains columns that do not exist on an already-created target table
/// (and `ddl_policy.add_column` is not `auto_apply`).
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ColumnNotMatchPolicy {
    /// Fail fast with `FATAL_POLICY_ERROR` (default, safest).
    #[default]
    Stop,
    /// Silently drop unmapped extra source columns that are absent on the target table.
    Ignore,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct RealtimeRuntimeConfig {
    #[serde(default = "default_alloc_mode")]
    pub resource_alloc_mode: ResourceAllocMode,
    #[serde(default)]
    pub snapshot_resource: PhaseResourceSpec,
    #[serde(default)]
    pub incremental_resource: PhaseResourceSpec,
    #[serde(default)]
    pub ddl_policy: DdlPolicyConfig,
    #[serde(default = "default_checkpoint_secs")]
    pub checkpoint_interval_secs: u64,
    #[serde(default = "default_write_error_policy")]
    pub write_error_policy: WriteErrorPolicy,
    /// Maximum dirty rows tolerated & archived in a realtime run before failing fast (`0` = no limit when `write_error_policy=ignore`, or zero tolerance when `restart`).
    #[serde(default)]
    pub max_dirty_rows: u64,
    /// Policy when target table lacks some source columns and auto-add is disabled (`stop` or `ignore`).
    #[serde(default)]
    pub column_not_match_policy: ColumnNotMatchPolicy,
    /// -1 = unlimited restarts with exponential backoff; 0 = never restart; >0 = max restarts
    #[serde(default = "default_max_restarts")]
    pub max_restart_attempts: i32,
    /// Alert threshold in seconds for business/transport lag (default 600s; 0 disables lag alert).
    #[serde(default = "default_lag_alert_threshold_secs")]
    pub lag_alert_threshold_secs: u64,
    #[serde(default)]
    pub advanced_params: BTreeMap<String, String>,
}

fn default_alloc_mode() -> ResourceAllocMode {
    ResourceAllocMode::ByPhase
}
fn default_checkpoint_secs() -> u64 {
    60
}
fn default_write_error_policy() -> WriteErrorPolicy {
    WriteErrorPolicy::Restart
}
fn default_max_restarts() -> i32 {
    -1
}
fn default_lag_alert_threshold_secs() -> u64 {
    600
}

impl Default for RealtimeRuntimeConfig {
    fn default() -> Self {
        Self {
            resource_alloc_mode: default_alloc_mode(),
            snapshot_resource: PhaseResourceSpec::default(),
            incremental_resource: PhaseResourceSpec::default(),
            ddl_policy: DdlPolicyConfig::default(),
            checkpoint_interval_secs: default_checkpoint_secs(),
            write_error_policy: default_write_error_policy(),
            max_dirty_rows: 0,
            column_not_match_policy: ColumnNotMatchPolicy::default(),
            max_restart_attempts: default_max_restarts(),
            lag_alert_threshold_secs: default_lag_alert_threshold_secs(),
            advanced_params: BTreeMap::new(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct RealtimeTaskConfig {
    pub task_type: TaskType,
    pub source: RealtimeSourceConfig,
    pub target: RealtimeTargetConfig,
    #[serde(default)]
    pub reconcile: ReconcileConfig,
    #[serde(default)]
    pub runtime: RealtimeRuntimeConfig,
}

// ==================== OFFLINE SYNC CONFIG ====================

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct FieldMappingItem {
    #[serde(default)]
    pub source_column: Option<String>,
    #[serde(default)]
    pub source_type: Option<String>,
    /// Optional constant or expression value when source_column is None (e.g. "${yyyyMMdd}", "NOW()")
    #[serde(default)]
    pub constant_expr: Option<String>,
    pub target_column: String,
    #[serde(default)]
    pub target_type: Option<String>,
    /// Optional transform expression (trim, upper, lower, date_format:..., default:...)
    #[serde(default)]
    pub transform: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct OfflineSourceConfig {
    pub engine_type: EngineType,
    pub data_source_id: i64,
    pub database: String,
    pub table: String,
    #[serde(default)]
    pub split_pk: Option<String>,
    /// Optional oversplit factor (DataX `splitFactor`, default 5 when concurrency > 1; set 1 to disable).
    #[serde(default)]
    pub split_factor: Option<u32>,
    #[serde(default)]
    pub where_clause: Option<String>,
    /// Optional in-engine SQL-like row filter expression (`RowFilterExpr`) applied in offline pipelines.
    #[serde(default)]
    pub row_filter: Option<String>,
    /// Optional read-only custom SQL query source wrapped safely as `SELECT * FROM (<custom_sql>) _rcdc_q`.
    #[serde(default)]
    pub custom_sql: Option<String>,
    /// Optional forced decoding charset (e.g. `GBK`, `GB18030`) for rescuing legacy mis-encoded string columns.
    #[serde(default)]
    pub mandatory_encoding: Option<String>,
    #[serde(default)]
    pub advanced_params: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct OfflineTargetConfig {
    pub engine_type: EngineType,
    pub data_source_id: i64,
    #[serde(default = "default_write_target_mode")]
    pub write_target_mode: String, // "single_table" | "sharding"
    pub database: String,
    pub table: String,
    #[serde(default)]
    pub truncate_before_write: bool,
    #[serde(default = "default_offline_write_mode")]
    pub write_mode: WriteMode,
    #[serde(default = "default_batch_size")]
    pub batch_size: usize,
    #[serde(default)]
    pub pre_sql: Option<String>,
    #[serde(default)]
    pub post_sql: Option<String>,
    #[serde(default)]
    pub auto_create_table: bool,
    /// When true, empty strings `""` are converted to `NULL` before writing to target columns.
    #[serde(default)]
    pub empty_as_null: bool,
    #[serde(default)]
    pub advanced_params: BTreeMap<String, String>,
}

fn default_write_target_mode() -> String {
    "single_table".to_string()
}
fn default_offline_write_mode() -> WriteMode {
    WriteMode::Append
}
fn default_batch_size() -> usize {
    1024
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct OfflineChannelConfig {
    #[serde(default)]
    pub dirty_threshold: f64,
    #[serde(default = "default_dirty_unit")]
    pub dirty_threshold_unit: DirtyThresholdUnit,
    #[serde(default = "default_one")]
    pub concurrency: u32,
    /// Legacy single-unit rate limit (-1 means unlimited). Still honored alongside dual limits below.
    #[serde(default = "default_unlimited_rate")]
    pub rate_limit: i64,
    #[serde(default = "default_rate_unit")]
    pub rate_limit_unit: RateLimitUnit,
    /// Optional explicit rows/s limit (can be enabled simultaneously with `rate_limit_mb_per_sec`).
    #[serde(default)]
    pub rate_limit_rows_per_sec: Option<i64>,
    /// Optional explicit MB/s limit (can be enabled simultaneously with `rate_limit_rows_per_sec`).
    #[serde(default)]
    pub rate_limit_mb_per_sec: Option<f64>,
    /// Maximum buffered bytes (in MiB) per batch flush before forcing a flush alongside `batch_size` (default 32 MiB; 0 disables).
    #[serde(default = "default_batch_byte_size_mb")]
    pub batch_byte_size_mb: u32,
    /// Bounded async queue depth (in batches) decoupling reader & writer inside each split worker (default 4).
    #[serde(default = "default_channel_queue_capacity")]
    pub channel_queue_capacity: usize,
    /// Per-split failover retry count on transient network/timeout errors (default 3; 0 disables).
    #[serde(default = "default_split_max_retries")]
    pub split_max_retries: u32,
    /// Initial backoff delay in milliseconds for per-split exponential retry (default 1000ms).
    #[serde(default = "default_split_retry_backoff_ms")]
    pub split_retry_backoff_ms: u64,
}

fn default_dirty_unit() -> DirtyThresholdUnit {
    DirtyThresholdUnit::Rows
}
fn default_one() -> u32 {
    1
}
fn default_unlimited_rate() -> i64 {
    -1
}
fn default_rate_unit() -> RateLimitUnit {
    RateLimitUnit::RowsPerSec
}
fn default_batch_byte_size_mb() -> u32 {
    32
}
fn default_channel_queue_capacity() -> usize {
    4
}
fn default_split_max_retries() -> u32 {
    3
}
fn default_split_retry_backoff_ms() -> u64 {
    1000
}

impl Default for OfflineChannelConfig {
    fn default() -> Self {
        Self {
            dirty_threshold: 0.0,
            dirty_threshold_unit: DirtyThresholdUnit::Rows,
            concurrency: 1,
            rate_limit: -1,
            rate_limit_unit: RateLimitUnit::RowsPerSec,
            rate_limit_rows_per_sec: None,
            rate_limit_mb_per_sec: None,
            batch_byte_size_mb: default_batch_byte_size_mb(),
            channel_queue_capacity: default_channel_queue_capacity(),
            split_max_retries: default_split_max_retries(),
            split_retry_backoff_ms: default_split_retry_backoff_ms(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct OfflineScheduleConfig {
    #[serde(default = "default_schedule_type")]
    pub schedule_type: String, // "periodic" | "once"
    #[serde(default)]
    pub effective_start_date: Option<String>,
    #[serde(default)]
    pub effective_end_date: Option<String>,
    #[serde(default = "default_cycle")]
    pub cycle: String, // "minute" | "hour" | "day" | "week" | "month" | "cron"
    #[serde(default)]
    pub execution_time: Option<String>, // e.g. "01:20"
    #[serde(default)]
    pub cron_expression: Option<String>,
    #[serde(default = "default_self_dep")]
    pub self_dependency: SelfDependency,
    #[serde(default = "default_retry_wait_mins")]
    pub retry_wait_minutes: u32,
    #[serde(default = "default_retry_times")]
    pub max_retries: u32,
}

fn default_schedule_type() -> String {
    "periodic".to_string()
}
fn default_cycle() -> String {
    "day".to_string()
}
fn default_self_dep() -> SelfDependency {
    SelfDependency::SerialOnSuccess
}
fn default_retry_wait_mins() -> u32 {
    5
}
fn default_retry_times() -> u32 {
    5
}

impl Default for OfflineScheduleConfig {
    fn default() -> Self {
        Self {
            schedule_type: default_schedule_type(),
            effective_start_date: None,
            effective_end_date: None,
            cycle: default_cycle(),
            execution_time: None,
            cron_expression: None,
            self_dependency: default_self_dep(),
            retry_wait_minutes: default_retry_wait_mins(),
            max_retries: default_retry_times(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct OfflineTaskConfig {
    pub source: OfflineSourceConfig,
    pub target: OfflineTargetConfig,
    #[serde(default)]
    pub field_mappings: Vec<FieldMappingItem>,
    #[serde(default)]
    pub schedule_params: BTreeMap<String, String>,
    #[serde(default)]
    pub channel: OfflineChannelConfig,
    #[serde(default)]
    pub reconcile: ReconcileConfig,
    #[serde(default)]
    pub schedule: OfflineScheduleConfig,
}

// ==================== PARSED ADVANCED PARAMETERS ====================

/// Encoding format for binary columns (`BINARY`/`VARBINARY`/`BLOB`) when serialized to sinks (`debezium.binary.handling.mode`).
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum BinaryHandlingMode {
    /// Deterministic lowercase hexadecimal encoding (default).
    #[default]
    Hex,
    /// Standard Base64 encoding (Debezium/WeData compatible).
    Base64,
    /// Raw UTF-8 lossy string representation.
    Bytes,
}

/// Encoding format for `DECIMAL`/`NUMERIC` values when serialized to sinks (`debezium.decimal.handling.mode`).
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum DecimalHandlingMode {
    /// Exact decimal string (default, zero precision loss).
    #[default]
    String,
    /// IEEE-754 floating-point number (faster numeric JSON, may lose precision above 15 digits).
    Double,
}

/// Strongly-typed interpretation of WeData-compatible `key=value` advanced parameters.
#[derive(Debug, Clone, PartialEq)]
pub struct EffectiveAdvancedParams {
    pub snapshot_chunk_size: usize,
    /// When true (default), automatically scales chunk rows down for wide LOB tables under a 64 MiB byte budget.
    /// Set `use.default.chunk-strategy=false` to honor `scan.incremental.snapshot.chunk.size` verbatim.
    pub use_default_chunk_strategy: bool,
    /// Primary-key distribution sparsity threshold (`split-key.even-distribution.factor.upper-bound`, default `10.0`).
    /// When `(max_id - min_id) / est_rows >= upper_bound`, switches to adaptive covering-index sampling.
    pub split_key_even_distribution_factor_upper_bound: f64,
    pub newly_added_table_enabled: bool,
    pub multi_table_key_columns: BTreeMap<String, String>,
    pub heartbeat_interval_ms: u64,
    /// Optional keep-alive probe interval in milliseconds (`debezium.connect.keep.alive.interval.ms`).
    pub connect_keep_alive_interval_ms: Option<u64>,
    /// Debezium-compatible 2-digit YEAR adjuster (`debezium.enable.time.adjuster`, default true).
    /// When true, 2-digit years (1..=69 -> 2000+y, 70..=99 -> 1900+y) are adjusted; when false, raw DB year is kept.
    pub enable_time_adjuster: bool,
    /// Optional bounded in-memory CDC queue depth (`debezium.max.queue.size`) to cap worker RAM usage.
    pub max_queue_size: Option<usize>,
    /// Source/Target TCP/HTTP connect timeout in seconds (`connect.timeout`, default 15s).
    pub connect_timeout_secs: u64,
    /// Source connection retry attempts (`connect.max-retries`, default 3).
    pub connect_max_retries: u32,
    /// Target sink batch retry attempts (`sink.max-retries`, default 5).
    pub sink_max_retries: u32,
    pub binary_handling_mode: BinaryHandlingMode,
    pub decimal_handling_mode: DecimalHandlingMode,
    pub binlog_max_tx_bytes: usize,
    pub binlog_tx_spill_threshold_bytes: usize,
    pub server_id: Option<u32>,
    pub server_id_range: Option<(u32, u32)>,
    pub managed_memory_fraction: f64,
    pub upsert_materialize: UpsertMaterialize,
    pub not_null_enforcer: NotNullEnforcer,
    pub timestamp_precision: Option<u8>,
    pub sql_mode: Option<String>,
    pub session_sqls: Vec<String>,
    pub sink_max_rows: usize,
    pub sink_max_bytes: usize,
    pub sink_flush_interval_ms: u64,
    pub doris_stream_load_props: BTreeMap<String, String>,
    /// When true (default, matching WeData/InLong), omit JSON fields whose value is NULL so Doris
    /// applies column DEFAULT values; set `doris.stream_load.omit_null_fields=false` to emit explicit JSON `null`.
    pub doris_omit_null_fields: bool,
    pub doris_buckets: String,
    pub doris_replication_num: Option<u32>,
    pub doris_redirect_host_override: Option<String>,
    /// Doris dynamic/auto partition overwrite mode (`autoPartitionOverwriteMode=atomic`).
    pub doris_auto_partition_overwrite_mode: Option<String>,
    /// Optional explicit Doris partition list to atomically overwrite (`doris.overwrite.partitions=p1,p2`).
    pub doris_overwrite_partitions: Vec<String>,
    pub query_timeout_secs: u64,
    pub fetch_size: usize,
    pub foreign_key_checks: Option<bool>,
    pub rate_limit_rows_per_sec: Option<i64>,
    pub rate_limit_mb_per_sec: Option<f64>,
    pub atomic_swap: bool,
    pub allow_legacy_schema_fallback: bool,
    /// Optional oversplit factor for offline `plan_splits` (`scan.split-factor` / `split_factor`).
    pub split_factor: Option<u32>,
    /// Optional forced charset decoding for legacy mis-encoded columns (`mandatory_encoding`).
    pub mandatory_encoding: Option<String>,
    /// Doris write protocol: `"stream_load"` (default) or `"copy_into"` (SelectDB / cloud Doris 2-step HTTP copy).
    pub doris_load_method: String,
    /// Optional task-level Kafka message format override (`kafka.format`: json | canal | debezium).
    pub kafka_format: Option<String>,
    /// Optional JSONPath to expand a 1-to-N record array in `json` mode (`kafka.records_path`, e.g. `$.data[*]`).
    pub kafka_records_path: Option<String>,
    /// Optional JSONPath to extract DML operation in `json` mode (`kafka.op_path`, e.g. `$.meta.op`).
    pub kafka_op_path: Option<String>,
    /// Optional comma-separated values treated as DELETE when using `kafka.op_path` (`kafka.delete_values`).
    pub kafka_delete_values: Option<Vec<String>>,
    /// Optional JSONPath to extract event timestamp (`kafka.event_time_path`, ms/sec/RFC3339).
    pub kafka_event_time_path: Option<String>,
    /// Optional task-level Kafka initial offset reset override (`kafka.auto_offset_reset`: earliest | latest | none).
    pub kafka_auto_offset_reset: Option<String>,
    /// RustSQL real-time CDC source mode (`rustsql.cdc_mode`: auto | native_cdc | watermark).
    pub rustsql_cdc_mode: Option<String>,
    /// RustSQL query execution engine hint (`rustsql.engine_hint`: auto | sqlite | olap).
    pub rustsql_engine_hint: Option<String>,
    /// RustSQL cluster read consistency hint (`rustsql.consistency`: session | local | strong | linearizable).
    pub rustsql_consistency: Option<String>,
    /// RustSQL native CDC long-poll wait milliseconds (`rustsql.cdc_wait_ms`, default 1000).
    pub rustsql_cdc_wait_ms: Option<u32>,
    /// RustSQL native CDC max events fetched per round-trip (`rustsql.cdc_batch_limit`, default 2000).
    pub rustsql_cdc_batch_limit: Option<u32>,
    /// Whether to run `OPTIMIZE TABLE` on target RustSQL table after offline load finishes (`rustsql.optimize_after_load`).
    pub rustsql_optimize_after_load: bool,
    /// Optional task-level RustSQL watermark fallback column (`rustsql.watermark_column`).
    pub rustsql_watermark_column: Option<String>,
    /// Optional task-level RustSQL watermark poll interval ms (`rustsql.poll_interval_ms`).
    pub rustsql_poll_interval_ms: Option<u64>,
    /// Optional task-level RustSQL watermark lookback seconds (`rustsql.lookback_secs`).
    pub rustsql_lookback_secs: Option<u64>,
}

impl Default for EffectiveAdvancedParams {
    fn default() -> Self {
        Self {
            snapshot_chunk_size: 20_000,
            use_default_chunk_strategy: true,
            split_key_even_distribution_factor_upper_bound: 10.0,
            newly_added_table_enabled: true,
            multi_table_key_columns: BTreeMap::new(),
            heartbeat_interval_ms: 30_000,
            connect_keep_alive_interval_ms: None,
            enable_time_adjuster: true,
            max_queue_size: None,
            connect_timeout_secs: 15,
            connect_max_retries: 3,
            sink_max_retries: 5,
            binary_handling_mode: BinaryHandlingMode::Hex,
            decimal_handling_mode: DecimalHandlingMode::String,
            binlog_max_tx_bytes: 2 * 1024 * 1024 * 1024,
            binlog_tx_spill_threshold_bytes: 64 * 1024 * 1024,
            server_id: None,
            server_id_range: None,
            managed_memory_fraction: 0.1,
            upsert_materialize: UpsertMaterialize::None,
            not_null_enforcer: NotNullEnforcer::Drop,
            timestamp_precision: None,
            sql_mode: None,
            session_sqls: Vec::new(),
            sink_max_rows: 50_000,
            sink_max_bytes: 64 * 1024 * 1024,
            sink_flush_interval_ms: 3_000,
            doris_stream_load_props: BTreeMap::new(),
            doris_omit_null_fields: true,
            doris_buckets: "10".to_string(),
            doris_replication_num: None,
            doris_redirect_host_override: None,
            doris_auto_partition_overwrite_mode: None,
            doris_overwrite_partitions: Vec::new(),
            query_timeout_secs: 3600,
            fetch_size: 10_000,
            foreign_key_checks: None,
            rate_limit_rows_per_sec: None,
            rate_limit_mb_per_sec: None,
            atomic_swap: false,
            allow_legacy_schema_fallback: false,
            split_factor: None,
            mandatory_encoding: None,
            doris_load_method: "stream_load".to_string(),
            kafka_format: None,
            kafka_records_path: None,
            kafka_op_path: None,
            kafka_delete_values: None,
            kafka_event_time_path: None,
            kafka_auto_offset_reset: None,
            rustsql_cdc_mode: None,
            rustsql_engine_hint: None,
            rustsql_consistency: None,
            rustsql_cdc_wait_ms: None,
            rustsql_cdc_batch_limit: None,
            rustsql_optimize_after_load: false,
            rustsql_watermark_column: None,
            rustsql_poll_interval_ms: None,
            rustsql_lookback_secs: None,
        }
    }
}

impl EffectiveAdvancedParams {
    /// Merge multiple parameter maps (e.g. source, target, runtime) in priority order.
    pub fn from_maps(maps: &[&BTreeMap<String, String>]) -> Self {
        let mut eff = Self::default();
        for map in maps {
            for (raw_k, raw_v) in *map {
                let k = raw_k.trim();
                let v = raw_v.trim();
                match k {
                    "scan.incremental.snapshot.chunk.size" => {
                        if let Ok(n) = v.parse::<usize>() {
                            if n > 0 {
                                eff.snapshot_chunk_size = n;
                            }
                        }
                    }
                    "use.default.chunk-strategy"
                    | "scan.incremental.snapshot.chunk.use-default-strategy" => {
                        eff.use_default_chunk_strategy =
                            !(v.eq_ignore_ascii_case("false") || v == "0");
                    }
                    "split-key.even-distribution.factor.upper-bound"
                    | "chunk-key.even-distribution.factor.upper-bound" => {
                        let cleaned = v.trim_end_matches(['d', 'D', 'f', 'F']);
                        if let Ok(f) = cleaned.parse::<f64>() {
                            if f.is_finite() && f >= 1.0 {
                                eff.split_key_even_distribution_factor_upper_bound =
                                    f.min(1_000_000.0);
                            }
                        }
                    }
                    "scan.newly-added-table.enabled" => {
                        eff.newly_added_table_enabled = v.eq_ignore_ascii_case("true") || v == "1";
                    }
                    "debezium.enable.time.adjuster" | "enable.time.adjuster" => {
                        eff.enable_time_adjuster = !(v.eq_ignore_ascii_case("false") || v == "0");
                    }
                    "debezium.connect.keep.alive.interval.ms"
                    | "connect.keep.alive.interval.ms" => {
                        if let Ok(ms) = v.parse::<u64>() {
                            if ms >= 1000 {
                                eff.connect_keep_alive_interval_ms = Some(ms.min(300_000));
                            }
                        }
                    }
                    "debezium.max.queue.size" | "max.queue.size" => {
                        if let Ok(n) = v.parse::<usize>() {
                            if n >= 64 {
                                eff.max_queue_size = Some(n.min(1_000_000));
                            }
                        }
                    }
                    "connect.timeout" | "connect.timeout.ms" => {
                        let lower = v.to_ascii_lowercase();
                        let secs_opt = if let Some(s) = lower.strip_suffix("ms") {
                            s.trim().parse::<u64>().ok().map(|ms| ms.div_ceil(1000))
                        } else if let Some(s) = lower.strip_suffix('s') {
                            s.trim().parse::<u64>().ok()
                        } else if let Some(s) = lower.strip_suffix('m') {
                            s.trim().parse::<u64>().ok().map(|m| m.saturating_mul(60))
                        } else if k == "connect.timeout.ms" {
                            lower.parse::<u64>().ok().map(|ms| ms.div_ceil(1000))
                        } else {
                            lower.parse::<u64>().ok()
                        };
                        if let Some(secs) = secs_opt {
                            if secs >= 1 {
                                eff.connect_timeout_secs = secs.min(600);
                            }
                        }
                    }
                    "connect.max-retries" | "connect.max.retries" => {
                        if let Ok(n) = v.parse::<u32>() {
                            eff.connect_max_retries = n.min(20);
                        }
                    }
                    "sink.max-retries" | "sink.max.retries" => {
                        if let Ok(n) = v.parse::<u32>() {
                            if n >= 1 {
                                eff.sink_max_retries = n.min(20);
                            }
                        }
                    }
                    "debezium.binary.handling.mode" | "binary.handling.mode" => {
                        eff.binary_handling_mode = match v.to_ascii_lowercase().as_str() {
                            "base64" => BinaryHandlingMode::Base64,
                            "bytes" => BinaryHandlingMode::Bytes,
                            _ => BinaryHandlingMode::Hex,
                        };
                    }
                    "debezium.decimal.handling.mode" | "decimal.handling.mode" => {
                        eff.decimal_handling_mode = match v.to_ascii_lowercase().as_str() {
                            "double" => DecimalHandlingMode::Double,
                            _ => DecimalHandlingMode::String,
                        };
                    }
                    "scan.incremental.snapshot.chunk.multi-table-key-columns" => {
                        for entry in v.split(',') {
                            if let Some((tbl, col)) = entry.split_once(':') {
                                let t = tbl.trim();
                                let c = col.trim();
                                if !t.is_empty() && !c.is_empty() {
                                    eff.multi_table_key_columns
                                        .insert(t.to_string(), c.to_string());
                                }
                            }
                        }
                    }
                    "heartbeat.interval.ms" => {
                        if let Ok(ms) = v.parse::<u64>() {
                            if ms >= 1000 {
                                eff.heartbeat_interval_ms = ms;
                            }
                        }
                    }
                    "binlog.tx-buffer.max-bytes" => {
                        if let Ok(n) = v.parse::<usize>() {
                            if n >= 16 * 1024 * 1024 {
                                eff.binlog_max_tx_bytes = n.min(32 * 1024 * 1024 * 1024);
                            }
                        }
                    }
                    "binlog.tx-buffer.max-mb" => {
                        if let Ok(mb) = v.parse::<usize>() {
                            if mb >= 16 {
                                eff.binlog_max_tx_bytes =
                                    mb.saturating_mul(1024 * 1024).min(32 * 1024 * 1024 * 1024);
                            }
                        }
                    }
                    "binlog.tx-buffer.spill-threshold-bytes" => {
                        if let Ok(n) = v.parse::<usize>() {
                            if n >= 4 * 1024 * 1024 {
                                eff.binlog_tx_spill_threshold_bytes =
                                    n.min(1024 * 1024 * 1024);
                            }
                        }
                    }
                    "binlog.tx-buffer.spill-threshold-mb" => {
                        if let Ok(mb) = v.parse::<usize>() {
                            if mb >= 4 {
                                eff.binlog_tx_spill_threshold_bytes =
                                    mb.saturating_mul(1024 * 1024).min(1024 * 1024 * 1024);
                            }
                        }
                    }
                    "server-id" => {
                        if let Some((a, b)) = v.split_once('-') {
                            if let (Ok(start), Ok(end)) = (a.trim().parse::<u32>(), b.trim().parse::<u32>()) {
                                let (lo, hi) = if start <= end { (start, end) } else { (end, start) };
                                let lo = lo.max(1);
                                let hi = hi.max(lo);
                                eff.server_id = Some(lo);
                                eff.server_id_range = Some((lo, hi));
                            }
                        } else if let Ok(id) = v.parse::<u32>() {
                            if id > 0 {
                                eff.server_id = Some(id);
                                eff.server_id_range = None;
                            }
                        }
                    }
                    "taskmanager.memory.managed.fraction" => {
                        if let Ok(f) = v.parse::<f64>() {
                            if (0.01..=0.9).contains(&f) {
                                eff.managed_memory_fraction = f;
                            }
                        }
                    }
                    "table.exec.sink.upsert-materialize" => {
                        eff.upsert_materialize = match v.to_ascii_uppercase().as_str() {
                            "AUTO" => UpsertMaterialize::Auto,
                            "FORCE" => UpsertMaterialize::Force,
                            _ => UpsertMaterialize::None,
                        };
                    }
                    "table.exec.sink.not-null-enforcer" => {
                        eff.not_null_enforcer = match v.to_ascii_uppercase().as_str() {
                            "ERROR" => NotNullEnforcer::Error,
                            "DEFAULT" => NotNullEnforcer::Default,
                            _ => NotNullEnforcer::Drop,
                        };
                    }
                    "timestamp.precision" => {
                        // Supports "TIMESTAMP(2)", "DATETIME2(3)", "2", etc.
                        let inner = if let (Some(l), Some(r)) = (v.find('('), v.rfind(')')) {
                            if l + 1 < r {
                                v[l + 1..r].trim()
                            } else {
                                v
                            }
                        } else {
                            v
                        };
                        if let Ok(p) = inner.parse::<u8>() {
                            if p <= 6 {
                                eff.timestamp_precision = Some(p);
                            }
                        }
                    }
                    "sql_mode" => {
                        if !v.is_empty() {
                            eff.sql_mode = Some(v.to_string());
                        }
                    }
                    "session" => {
                        if let Ok(arr) = serde_json::from_str::<Vec<String>>(v) {
                            eff.session_sqls.extend(arr);
                        } else if !v.is_empty() {
                            eff.session_sqls.push(v.to_string());
                        }
                    }
                    "sink.buffer-flush.max-rows" | "sink.batch.size" => {
                        if let Ok(n) = v.parse::<usize>() {
                            if n > 0 {
                                eff.sink_max_rows = n;
                            }
                        }
                    }
                    "sink.buffer-flush.max-bytes" | "sink.batch.bytes" => {
                        if let Ok(n) = v.parse::<usize>() {
                            if n >= 1024 {
                                eff.sink_max_bytes = n;
                            }
                        }
                    }
                    "sink.buffer-flush.interval" | "sink.batch.interval" => {
                        let lower = v.to_ascii_lowercase();
                        let (num_str, mult) = if let Some(s) = lower.strip_suffix("ms") {
                            (s.trim(), 1.0_f64)
                        } else if let Some(s) = lower.strip_suffix('s') {
                            (s.trim(), 1_000.0_f64)
                        } else if let Some(s) = lower.strip_suffix('m') {
                            (s.trim(), 60_000.0_f64)
                        } else {
                            (lower.as_str(), 1.0_f64)
                        };
                        if let Ok(num) = num_str.parse::<f64>() {
                            if num.is_finite() && num >= 0.0 {
                                let ms_f = (num * mult).round();
                                if (100.0..=(3_600_000.0 * 24.0)).contains(&ms_f) {
                                    eff.sink_flush_interval_ms = ms_f as u64;
                                }
                            }
                        }
                    }
                    "table.buckets" => {
                        if !v.is_empty() {
                            eff.doris_buckets = v.to_string();
                        }
                    }
                    "table.replication_num" => {
                        if let Ok(n) = v.parse::<u32>() {
                            if n > 0 {
                                eff.doris_replication_num = Some(n);
                            }
                        }
                    }
                    "doris.redirect.host" => {
                        // Task-level redirect host override is intentionally ignored to prevent
                        // SSRF / Basic-Auth credential exfiltration; configure `doris_redirect_host`
                        // on the admin-managed Doris DataSourceSpec `extra_config` instead.
                    }
                    "doris.stream_load.omit_null_fields" => {
                        let lv = v.to_ascii_lowercase();
                        if matches!(lv.as_str(), "0" | "false" | "off" | "no") {
                            eff.doris_omit_null_fields = false;
                        } else if matches!(lv.as_str(), "1" | "true" | "on" | "yes") {
                            eff.doris_omit_null_fields = true;
                        }
                    }
                    "queryTimeout" | "query_timeout" => {
                        if let Ok(n) = v.parse::<u64>() {
                            if n > 0 {
                                eff.query_timeout_secs = n;
                            }
                        }
                    }
                    "fetchSize" | "fetch_size" | "debezium.query.fetch.size"
                    | "scan.snapshot.fetch.size" => {
                        if let Ok(n) = v.parse::<usize>() {
                            if n > 0 {
                                eff.fetch_size = n;
                            }
                        }
                    }
                    "autoPartitionOverwriteMode"
                    | "sink.doris.auto-partition-overwrite-mode" => {
                        if !v.is_empty() {
                            eff.doris_auto_partition_overwrite_mode = Some(v.to_ascii_lowercase());
                        }
                    }
                    "doris.overwrite.partitions" | "sink.doris.overwrite-partitions" => {
                        eff.doris_overwrite_partitions = v
                            .split(',')
                            .map(|s| s.trim().to_string())
                            .filter(|s| !s.is_empty())
                            .collect();
                    }
                    other if other.starts_with("sink.properties.") => {
                        let prop_key = other.trim_start_matches("sink.properties.");
                        if !prop_key.is_empty() {
                            eff.doris_stream_load_props
                                .insert(prop_key.to_string(), v.to_string());
                        }
                    }
                    "max_filter_ratio" | "strict_mode" | "timeout" | "load_mem_limit"
                    | "exec_mem_limit" | "group_commit" => {
                        eff.doris_stream_load_props
                            .insert(k.to_string(), v.to_string());
                    }
                    "foreign_key_checks" => {
                        let lv = v.to_ascii_lowercase();
                        if matches!(lv.as_str(), "0" | "false" | "off") {
                            eff.foreign_key_checks = Some(false);
                        } else if matches!(lv.as_str(), "1" | "true" | "on") {
                            eff.foreign_key_checks = Some(true);
                        }
                    }
                    "sink.rate-limit.rows-per-sec" | "scan.rate-limit.rows-per-sec" => {
                        if let Ok(n) = v.parse::<i64>() {
                            if n > 0 {
                                eff.rate_limit_rows_per_sec = Some(n);
                            }
                        }
                    }
                    "sink.rate-limit.mb-per-sec" | "scan.rate-limit.mb-per-sec" => {
                        if let Ok(n) = v.parse::<f64>() {
                            if n.is_finite() && n > 0.0 {
                                eff.rate_limit_mb_per_sec = Some(n);
                            }
                        }
                    }
                    "sink.atomic-swap" | "atomic_swap" => {
                        eff.atomic_swap = v.eq_ignore_ascii_case("true") || v == "1";
                    }
                    "allow-legacy-schema-fallback" | "allow_legacy_schema_fallback" => {
                        eff.allow_legacy_schema_fallback =
                            v.eq_ignore_ascii_case("true") || v == "1";
                    }
                    "scan.split-factor" | "split_factor" | "splitFactor" => {
                        if let Ok(n) = v.parse::<u32>() {
                            if n > 0 {
                                eff.split_factor = Some(n.min(64));
                            }
                        }
                    }
                    "mandatory_encoding" | "mandatoryEncoding" => {
                        if !v.is_empty() {
                            eff.mandatory_encoding = Some(v.to_string());
                        }
                    }
                    "doris.load_method" | "doris.load-method" => {
                        let lv = v.to_ascii_lowercase();
                        if matches!(lv.as_str(), "copy_into" | "copy-into" | "copy") {
                            eff.doris_load_method = "copy_into".to_string();
                        } else if matches!(lv.as_str(), "stream_load" | "stream-load" | "stream") {
                            eff.doris_load_method = "stream_load".to_string();
                        }
                    }
                    "kafka.format" => {
                        if !v.is_empty() {
                            eff.kafka_format = Some(v.to_string());
                        }
                    }
                    "kafka.records_path" | "kafka.records-path" | "json.records_path" => {
                        if !v.is_empty() {
                            eff.kafka_records_path = Some(v.to_string());
                        }
                    }
                    "kafka.op_path" | "kafka.op-path" | "json.op_path" => {
                        if !v.is_empty() {
                            eff.kafka_op_path = Some(v.to_string());
                        }
                    }
                    "kafka.delete_values" | "kafka.delete-values" | "json.delete_values" => {
                        let vals: Vec<String> = v
                            .split(',')
                            .map(|s| s.trim().to_string())
                            .filter(|s| !s.is_empty())
                            .collect();
                        if !vals.is_empty() {
                            eff.kafka_delete_values = Some(vals);
                        }
                    }
                    "kafka.event_time_path" | "kafka.event-time-path" | "json.event_time_path" => {
                        if !v.is_empty() {
                            eff.kafka_event_time_path = Some(v.to_string());
                        }
                    }
                    "kafka.auto_offset_reset" | "kafka.auto-offset-reset" => {
                        if !v.is_empty() {
                            eff.kafka_auto_offset_reset = Some(v.to_string());
                        }
                    }
                    "rustsql.cdc_mode" | "rustsql.cdc-mode" => {
                        if !v.is_empty() {
                            eff.rustsql_cdc_mode = Some(v.to_ascii_lowercase());
                        }
                    }
                    "rustsql.engine_hint" | "rustsql.engine-hint" => {
                        if !v.is_empty() {
                            eff.rustsql_engine_hint = Some(v.to_ascii_lowercase());
                        }
                    }
                    "rustsql.consistency" => {
                        if !v.is_empty() {
                            eff.rustsql_consistency = Some(v.to_ascii_lowercase());
                        }
                    }
                    "rustsql.cdc_wait_ms" | "rustsql.cdc-wait-ms" => {
                        if let Ok(ms) = v.parse::<u32>() {
                            eff.rustsql_cdc_wait_ms = Some(ms.min(30_000));
                        }
                    }
                    "rustsql.cdc_batch_limit" | "rustsql.cdc-batch-limit" => {
                        if let Ok(lim) = v.parse::<u32>() {
                            if lim > 0 {
                                eff.rustsql_cdc_batch_limit = Some(lim.min(10_000));
                            }
                        }
                    }
                    "rustsql.optimize_after_load" | "rustsql.optimize-after-load" => {
                        eff.rustsql_optimize_after_load =
                            v.eq_ignore_ascii_case("true") || v == "1";
                    }
                    "rustsql.watermark_column" | "rustsql.watermark-column" => {
                        if !v.is_empty() {
                            eff.rustsql_watermark_column = Some(v.to_string());
                        }
                    }
                    "rustsql.poll_interval_ms" | "rustsql.poll-interval-ms" => {
                        if let Ok(ms) = v.parse::<u64>() {
                            if ms > 0 {
                                eff.rustsql_poll_interval_ms = Some(ms);
                            }
                        }
                    }
                    "rustsql.lookback_secs" | "rustsql.lookback-secs" => {
                        if let Ok(secs) = v.parse::<u64>() {
                            eff.rustsql_lookback_secs = Some(secs);
                        }
                    }
                    _ => {}
                }
            }
        }
        eff
    }

    /// Deterministically resolves a MySQL replication slave `server_id` for `task_id`.
    /// When a range `"5400-5410"` is configured, hashes `task_id` into `[lo..=hi]` so
    /// concurrent tasks using the same range default do not collide on MySQL master.
    pub fn resolved_server_id(&self, task_id: i64) -> u32 {
        if let Some((lo, hi)) = self.server_id_range {
            let lo = lo.max(1);
            let hi = hi.max(lo);
            let span = (hi - lo).saturating_add(1).max(1);
            // Spread small task_id ranges deterministically using golden-ratio mixing when range is large,
            // and direct modulo when span is small so adjacent task IDs don't collide immediately.
            let offset = (task_id.unsigned_abs() % span as u64) as u32;
            return lo.saturating_add(offset).max(1);
        }
        self.server_id
            .filter(|&id| id > 0)
            .unwrap_or_else(|| 100_000 + (task_id.unsigned_abs() % 800_000) as u32)
    }
}

/// Parse WeData multiline `key=value` text into a BTreeMap.
pub fn parse_kv_lines(input: &str) -> BTreeMap<String, String> {
    let mut map = BTreeMap::new();
    for line in input.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        if let Some((k, v)) = trimmed.split_once('=') {
            let key = k.trim();
            if !key.is_empty() {
                map.insert(key.to_string(), v.trim().to_string());
            }
        }
    }
    map
}

/// Shared TLS mode for RustSQL datasources, used as the single source of truth by both
/// control-plane validation and the RustSQL wire connector.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum RustSqlTlsMode {
    Off,
    Require,
    Insecure,
}

/// Maximum accepted byte length for an inline RustSQL CA PEM bundle (512 KiB).
pub const MAX_RUSTSQL_CA_PEM_BYTES: usize = 512 * 1024;

/// Strictly parses a RustSQL `tls_mode` value. Never falls back to plaintext on unknown inputs.
pub fn parse_rustsql_tls_mode(raw: &str) -> Result<RustSqlTlsMode, String> {
    let trimmed = raw.trim();
    match trimmed.to_ascii_lowercase().as_str() {
        "off" | "disable" | "disabled" | "none" | "false" | "0" => Ok(RustSqlTlsMode::Off),
        "require" | "verify" | "verify-full" | "verify_full" | "verify-ca" | "verify_ca"
        | "prefer" | "on" | "true" | "1" => Ok(RustSqlTlsMode::Require),
        "insecure" | "skip-verify" | "skip_verify" => Ok(RustSqlTlsMode::Insecure),
        _ => Err(format!(
            "RustSQL tls_mode 仅支持 off / require / insecure（当前: '{}'）",
            trimmed
        )),
    }
}

/// Validates that a non-empty RustSQL `ca_pem` value is an inline PEM certificate bundle
/// (rejecting local filesystem paths to prevent arbitrary file reads / blocking OOM).
pub fn validate_rustsql_inline_ca_pem(raw: &str) -> Result<String, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("RustSQL ca_pem 不能为空".to_string());
    }
    if trimmed.len() > MAX_RUSTSQL_CA_PEM_BYTES {
        return Err(format!(
            "RustSQL ca_pem 超过大小上限 ({} bytes)",
            MAX_RUSTSQL_CA_PEM_BYTES
        ));
    }
    if !trimmed.contains("-----BEGIN CERTIFICATE-----")
        || !trimmed.contains("-----END CERTIFICATE-----")
    {
        return Err(
            "RustSQL ca_pem 仅支持内联 PEM 证书内容（须包含 -----BEGIN CERTIFICATE----- / -----END CERTIFICATE----- 边界，不支持服务端本地文件路径）"
                .to_string(),
        );
    }
    Ok(trimmed.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_all_wedata_screenshot_advanced_params() {
        let raw = r#"
            scan.incremental.snapshot.chunk.size=25000
            scan.newly-added-table.enabled=true
            scan.incremental.snapshot.chunk.multi-table-key-columns=db1.orders:order_id,db2.items:item_id
            taskmanager.memory.managed.fraction=0.25
            table.exec.sink.upsert-materialize=FORCE
            table.exec.sink.not-null-enforcer=ERROR
            timestamp.precision=TIMESTAMP(2)
            sql_mode=ANSI
            session=["SET SESSION wait_timeout=28800","SET SESSION net_read_timeout=600"]
            sink.buffer-flush.interval=5s
            sink.properties.max_filter_ratio=0.01
            table.buckets=AUTO
        "#;
        let map = parse_kv_lines(raw);
        let eff = EffectiveAdvancedParams::from_maps(&[&map]);

        assert_eq!(eff.snapshot_chunk_size, 25000);
        assert!(eff.newly_added_table_enabled);
        assert_eq!(
            eff.multi_table_key_columns.get("db1.orders").map(String::as_str),
            Some("order_id")
        );
        assert_eq!(eff.managed_memory_fraction, 0.25);
        assert_eq!(eff.upsert_materialize, UpsertMaterialize::Force);
        assert_eq!(eff.not_null_enforcer, NotNullEnforcer::Error);
        assert_eq!(eff.timestamp_precision, Some(2));
        assert_eq!(eff.sql_mode.as_deref(), Some("ANSI"));
        assert_eq!(eff.session_sqls.len(), 2);
        assert_eq!(eff.sink_flush_interval_ms, 5000);
        assert_eq!(
            eff.doris_stream_load_props.get("max_filter_ratio").map(String::as_str),
            Some("0.01")
        );
        assert_eq!(eff.doris_buckets, "AUTO");

        // Edge cases: fractional interval, uppercase unit, DATETIME2(3), server-id=0 rejected
        let edge_map = parse_kv_lines(
            "sink.buffer-flush.interval=1.5s\ntimestamp.precision=DATETIME2(3)\nserver-id=0\n",
        );
        let eff_edge = EffectiveAdvancedParams::from_maps(&[&edge_map]);
        assert_eq!(eff_edge.sink_flush_interval_ms, 1500);
        assert_eq!(eff_edge.timestamp_precision, Some(3));
        assert!(eff_edge.server_id.is_none());
        assert!(eff_edge.resolved_server_id(1) >= 1);
    }

    #[test]
    fn resolves_server_id_range_deterministically_without_collisions() {
        let map = parse_kv_lines("server-id=5400-5410");
        let eff = EffectiveAdvancedParams::from_maps(&[&map]);
        assert_eq!(eff.server_id_range, Some((5400, 5410)));
        assert_eq!(eff.resolved_server_id(1), 5401);
        assert_eq!(eff.resolved_server_id(2), 5402);
        assert_eq!(eff.resolved_server_id(11), 5400);
        assert_ne!(eff.resolved_server_id(1), eff.resolved_server_id(2));
    }

    #[test]
    fn parses_binlog_tx_buffer_and_spill_limits() {
        let def = EffectiveAdvancedParams::default();
        assert_eq!(def.binlog_max_tx_bytes, 2 * 1024 * 1024 * 1024);
        assert_eq!(def.binlog_tx_spill_threshold_bytes, 64 * 1024 * 1024);

        let map_mb = parse_kv_lines(
            "binlog.tx-buffer.max-mb=4096\nbinlog.tx-buffer.spill-threshold-mb=128\n",
        );
        let eff_mb = EffectiveAdvancedParams::from_maps(&[&map_mb]);
        assert_eq!(eff_mb.binlog_max_tx_bytes, 4096 * 1024 * 1024);
        assert_eq!(eff_mb.binlog_tx_spill_threshold_bytes, 128 * 1024 * 1024);

        let map_too_small = parse_kv_lines(
            "binlog.tx-buffer.max-mb=1\nbinlog.tx-buffer.spill-threshold-mb=1\n",
        );
        let eff_small = EffectiveAdvancedParams::from_maps(&[&map_too_small]);
        assert_eq!(eff_small.binlog_max_tx_bytes, def.binlog_max_tx_bytes);
        assert_eq!(
            eff_small.binlog_tx_spill_threshold_bytes,
            def.binlog_tx_spill_threshold_bytes
        );
    }

    #[test]
    fn realtime_source_config_snapshot_fetch_size_defaults_and_deserializes() {
        let legacy_json = serde_json::json!({
            "engine_type": "mysql",
            "data_source_id": 1
        });
        let legacy: RealtimeSourceConfig = serde_json::from_value(legacy_json).unwrap();
        assert_eq!(legacy.snapshot_fetch_size, 10_000);

        let custom_json = serde_json::json!({
            "engine_type": "mysql",
            "data_source_id": 1,
            "snapshot_fetch_size": 5000
        });
        let custom: RealtimeSourceConfig = serde_json::from_value(custom_json).unwrap();
        assert_eq!(custom.snapshot_fetch_size, 5_000);
    }

    #[test]
    fn doris_omit_null_fields_defaults_true_and_supports_override() {
        let def = EffectiveAdvancedParams::default();
        assert!(def.doris_omit_null_fields);

        let disable_map = parse_kv_lines("doris.stream_load.omit_null_fields=false");
        let eff_false = EffectiveAdvancedParams::from_maps(&[&disable_map]);
        assert!(!eff_false.doris_omit_null_fields);

        let enable_map = parse_kv_lines("doris.stream_load.omit_null_fields=true");
        let eff_true = EffectiveAdvancedParams::from_maps(&[&disable_map, &enable_map]);
        assert!(eff_true.doris_omit_null_fields);

        let bad_map = parse_kv_lines("doris.stream_load.omit_null_fields=maybe");
        let eff_bad = EffectiveAdvancedParams::from_maps(&[&bad_map]);
        assert!(eff_bad.doris_omit_null_fields);
    }

    #[test]
    fn parses_time_adjuster_keep_alive_and_chunk_strategy_params() {
        let def = EffectiveAdvancedParams::default();
        assert!(def.enable_time_adjuster);
        assert!(def.use_default_chunk_strategy);
        assert_eq!(def.connect_keep_alive_interval_ms, None);

        let map = parse_kv_lines(
            "debezium.enable.time.adjuster=false\n\
             debezium.connect.keep.alive.interval.ms=6000\n\
             use.default.chunk-strategy=false\n\
             scan.incremental.snapshot.chunk.size=25000\n\
             scan.newly-added-table.enabled=false\n",
        );
        let eff = EffectiveAdvancedParams::from_maps(&[&map]);
        assert!(!eff.enable_time_adjuster);
        assert_eq!(eff.connect_keep_alive_interval_ms, Some(6_000));
        assert!(!eff.use_default_chunk_strategy);
        assert_eq!(eff.snapshot_chunk_size, 25_000);
        assert!(!eff.newly_added_table_enabled);
    }

    #[test]
    fn parses_wedata_high_and_mid_priority_params_and_aliases() {
        let map = parse_kv_lines(
            "sink.batch.size=500000\n\
             sink.batch.bytes=209715200\n\
             sink.batch.interval=10s\n\
             split-key.even-distribution.factor.upper-bound=5.0d\n\
             debezium.max.queue.size=4096\n\
             debezium.query.fetch.size=1024\n\
             connect.timeout=30s\n\
             connect.max-retries=5\n\
             sink.max-retries=8\n\
             debezium.binary.handling.mode=base64\n\
             debezium.decimal.handling.mode=double\n\
             autoPartitionOverwriteMode=atomic\n\
             doris.overwrite.partitions=p20261201, p20261202\n\
             sink.properties.format=csv\n\
             sink.properties.column_separator=\\x01\n\
             sink.properties.row_delimiter=\\x02\n",
        );
        let eff = EffectiveAdvancedParams::from_maps(&[&map]);
        assert_eq!(eff.sink_max_rows, 500_000);
        assert_eq!(eff.sink_max_bytes, 209_715_200);
        assert_eq!(eff.sink_flush_interval_ms, 10_000);
        assert!((eff.split_key_even_distribution_factor_upper_bound - 5.0).abs() < 1e-6);
        assert_eq!(eff.max_queue_size, Some(4096));
        assert_eq!(eff.fetch_size, 1024);
        assert_eq!(eff.connect_timeout_secs, 30);
        assert_eq!(eff.connect_max_retries, 5);
        assert_eq!(eff.sink_max_retries, 8);
        assert_eq!(eff.binary_handling_mode, BinaryHandlingMode::Base64);
        assert_eq!(eff.decimal_handling_mode, DecimalHandlingMode::Double);
        assert_eq!(
            eff.doris_auto_partition_overwrite_mode.as_deref(),
            Some("atomic")
        );
        assert_eq!(
            eff.doris_overwrite_partitions,
            vec!["p20261201".to_string(), "p20261202".to_string()]
        );
        assert_eq!(
            eff.doris_stream_load_props.get("format").map(String::as_str),
            Some("csv")
        );
    }

    #[test]
    fn default_and_serde_defaults_match_for_runtime_and_offline_schedule() {
        let rt_from_empty: RealtimeRuntimeConfig = serde_json::from_str("{}").unwrap();
        assert_eq!(rt_from_empty, RealtimeRuntimeConfig::default());
        assert_eq!(rt_from_empty.checkpoint_interval_secs, 60);

        let rt_task_omitted: RealtimeTaskConfig = serde_json::from_value(serde_json::json!({
            "task_type": "whole_db",
            "source": { "engine_type": "mysql", "data_source_id": 1 },
            "target": { "engine_type": "doris", "data_source_id": 2 }
        }))
        .unwrap();
        let rt_task_empty_obj: RealtimeTaskConfig = serde_json::from_value(serde_json::json!({
            "task_type": "whole_db",
            "source": { "engine_type": "mysql", "data_source_id": 1 },
            "target": { "engine_type": "doris", "data_source_id": 2 },
            "runtime": {}
        }))
        .unwrap();
        assert_eq!(rt_task_omitted.runtime, rt_task_empty_obj.runtime);

        let sched_from_empty: OfflineScheduleConfig = serde_json::from_str("{}").unwrap();
        assert_eq!(sched_from_empty, OfflineScheduleConfig::default());
        assert_eq!(sched_from_empty.execution_time, None);
        assert_eq!(sched_from_empty.cron_expression, None);

        let sched_exec_only: OfflineScheduleConfig = serde_json::from_value(serde_json::json!({
            "cycle": "day",
            "execution_time": "02:30"
        }))
        .unwrap();
        assert_eq!(sched_exec_only.execution_time.as_deref(), Some("02:30"));
        assert_eq!(sched_exec_only.cron_expression, None);

        let off_omitted: OfflineTaskConfig = serde_json::from_value(serde_json::json!({
            "source": { "engine_type": "mysql", "data_source_id": 1, "database": "d", "table": "t" },
            "target": { "engine_type": "doris", "data_source_id": 2, "database": "d", "table": "t" }
        }))
        .unwrap();
        let off_empty_obj: OfflineTaskConfig = serde_json::from_value(serde_json::json!({
            "source": { "engine_type": "mysql", "data_source_id": 1, "database": "d", "table": "t" },
            "target": { "engine_type": "doris", "data_source_id": 2, "database": "d", "table": "t" },
            "schedule": {}
        }))
        .unwrap();
        assert_eq!(off_omitted.schedule, off_empty_obj.schedule);
    }

    #[test]
    fn rate_limit_mb_per_sec_parses_positive_finite_f64_only() {
        let map_frac = parse_kv_lines("sink.rate-limit.mb-per-sec=0.5");
        let eff_frac = EffectiveAdvancedParams::from_maps(&[&map_frac]);
        assert_eq!(eff_frac.rate_limit_mb_per_sec, Some(0.5));

        let map_int = parse_kv_lines("scan.rate-limit.mb-per-sec=12");
        let eff_int = EffectiveAdvancedParams::from_maps(&[&map_int]);
        assert_eq!(eff_int.rate_limit_mb_per_sec, Some(12.0));

        for invalid in ["0", "-2.5", "NaN", "inf", "-inf", "abc"] {
            let map = parse_kv_lines(&format!("sink.rate-limit.mb-per-sec={}", invalid));
            let eff = EffectiveAdvancedParams::from_maps(&[&map]);
            assert_eq!(
                eff.rate_limit_mb_per_sec, None,
                "expected `{}` to be rejected",
                invalid
            );
        }
    }

    #[test]
    fn parses_kafka_task_level_override_and_json_envelope_params() {
        let map = parse_kv_lines(
            "kafka.format=json\n\
             kafka.records_path=$.events[*]\n\
             kafka.op_path=$.meta.op\n\
             kafka.delete_values=DELETE, D, removed\n\
             kafka.event_time_path=$.meta.ts\n\
             kafka.auto_offset_reset=latest\n",
        );
        let eff = EffectiveAdvancedParams::from_maps(&[&map]);
        assert_eq!(eff.kafka_format.as_deref(), Some("json"));
        assert_eq!(eff.kafka_records_path.as_deref(), Some("$.events[*]"));
        assert_eq!(eff.kafka_op_path.as_deref(), Some("$.meta.op"));
        assert_eq!(
            eff.kafka_delete_values,
            Some(vec!["DELETE".into(), "D".into(), "removed".into()])
        );
        assert_eq!(eff.kafka_event_time_path.as_deref(), Some("$.meta.ts"));
        assert_eq!(eff.kafka_auto_offset_reset.as_deref(), Some("latest"));

        // Aliases (`json.*`) also work
        let alias_map = parse_kv_lines(
            "json.records_path=$[*]\n\
             json.op_path=$.action\n\
             json.delete_values=del\n\
             json.event_time_path=$.created_at\n",
        );
        let eff2 = EffectiveAdvancedParams::from_maps(&[&alias_map]);
        assert_eq!(eff2.kafka_records_path.as_deref(), Some("$[*]"));
        assert_eq!(eff2.kafka_op_path.as_deref(), Some("$.action"));
        assert_eq!(eff2.kafka_delete_values, Some(vec!["del".into()]));
        assert_eq!(eff2.kafka_event_time_path.as_deref(), Some("$.created_at"));
    }

    #[test]
    fn parses_rustsql_advanced_params_and_engine_type() {
        assert_eq!(EngineType::Rustsql.as_str(), "rustsql");
        assert!(EngineType::Rustsql.is_relational_sql());

        let map = parse_kv_lines(
            "rustsql.cdc_mode=native_cdc\n\
             rustsql.engine_hint=sqlite\n\
             rustsql.consistency=strong\n\
             rustsql.cdc_wait_ms=1500\n\
             rustsql.cdc_batch_limit=4000\n\
             rustsql.optimize_after_load=true\n\
             rustsql.watermark_column=updated_at\n\
             rustsql.poll_interval_ms=2000\n\
             rustsql.lookback_secs=15\n",
        );
        let eff = EffectiveAdvancedParams::from_maps(&[&map]);
        assert_eq!(eff.rustsql_cdc_mode.as_deref(), Some("native_cdc"));
        assert_eq!(eff.rustsql_engine_hint.as_deref(), Some("sqlite"));
        assert_eq!(eff.rustsql_consistency.as_deref(), Some("strong"));
        assert_eq!(eff.rustsql_cdc_wait_ms, Some(1500));
        assert_eq!(eff.rustsql_cdc_batch_limit, Some(4000));
        assert!(eff.rustsql_optimize_after_load);
        assert_eq!(eff.rustsql_watermark_column.as_deref(), Some("updated_at"));
        assert_eq!(eff.rustsql_poll_interval_ms, Some(2000));
        assert_eq!(eff.rustsql_lookback_secs, Some(15));
    }
}
