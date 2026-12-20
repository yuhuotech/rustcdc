use crate::api_client::{ControlPlaneClient, ControlPlaneError};
use crate::reconcile::{run_reconciliation_full_with_tz, ReconcileTablePair};
use crate::registry::build_default_registry;
use crate::telemetry::{compute_offline_eta, ThroughputWindow};
use crate::transform::{
    apply_empty_as_null, apply_field_mappings_at_tz, apply_mandatory_encoding, estimate_row_bytes,
    eval_offline_row_filter, render_schedule_macros_at_tz, RowFilterExpr, TokenBucketLimiter,
};
use anyhow::{anyhow, Result};
use chrono::Utc;
use rustcdc_connector_api::split_util::{
    effective_split_count, expand_db_table_patterns, expand_table_placeholder_for_engine,
    format_qualified_table, validate_hook_sql_ast,
};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use tokio::sync::{watch, Semaphore};
use tokio::task::JoinSet;
use tracing::{error, info, warn};
use rustcdc_connector_doris::{DorisBatchRow, DorisSqlClient, DorisStreamLoader};
use rustcdc_connector_mysql::{
    plan_mysql_chunks, read_mysql_chunk_in_batches, write_mysql_batch_with_schema_and_deadline,
    MysqlClient,
};
use rustcdc_protocol::{
    CaseStrategy, DataSourceSpec, DirtyRecordReport, DirtyThresholdUnit, DmlOp,
    EffectiveAdvancedParams, EngineType, OfflineTaskConfig, RowRecord, RuntimeTelemetry,
    SystemMetadataConfig, TaskStatusReport,
};
use rustcdc_schema::{build_create_table_ddl, CreateTableOptions, TableSchema};

mod lifecycle;
mod pipeline;
mod sink_helpers;

#[cfg(test)]
mod tests;

pub use lifecycle::{
    build_atomic_swap_temp_table_name, run_offline_task, run_offline_task_at,
    run_offline_task_with_wal, OfflineRunSummary,
};
pub(crate) use lifecycle::{
    can_retry_split, check_dirty_threshold, check_offline_lease_and_fencing,
    is_target_write_idempotent, is_transient_split_error, resolve_offline_read_columns,
    AbortOnDropGuard, SharedCounters,
};
#[cfg(test)]
pub(crate) use pipeline::{
    filter_atomic_pre_sql_statements, should_use_doris_partition_overwrite,
};
pub(crate) use pipeline::{
    is_single_target_truncate_sql, resolve_atomic_pre_sql_for_staging, ChunkPanicFailGuard,
};
pub use sink_helpers::{is_same_physical_instance, normalize_endpoint_host, validate_offline_safety};
pub(crate) use sink_helpers::{
    build_doris_special_column_exprs, collect_mapping_type_overrides,
    project_schema_for_field_mappings, project_schema_for_mappings,
    transform_and_chunk_offline_batch, PreparedOfflineBatch,
};
#[cfg(test)]
pub(crate) use sink_helpers::resolve_read_columns_for_mappings;

use lifecycle::*;
use pipeline::*;
use sink_helpers::*;
