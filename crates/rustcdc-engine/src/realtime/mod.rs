use crate::api_client::{ControlPlaneClient, ControlPlaneError};
use crate::offline::{build_doris_special_column_exprs, is_same_physical_instance};
use crate::reconcile::{run_reconciliation_full_with_tz, ReconcileTablePair};
use crate::registry::build_default_registry;
use rustcdc_connector_api::{BatchSink, CatalogClient};
use crate::telemetry::{
    compute_snapshot_progress, release_unused_heap_to_os, LagCatchupTracker,
    SinkBackpressureWindow, SnapshotSessionBaseline, TableSessionProgress, ThroughputSnapshot,
    ThroughputWindow,
};
use crate::transform::{
    estimate_row_bytes, prepare_realtime_target_row_with_ds, RowFilterExpr, TokenBucketLimiter,
};
use anyhow::{anyhow, Context, Result};
use chrono::Utc;
use chrono_tz::Asia::Shanghai;
use std::collections::{HashMap, HashSet, VecDeque};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, RwLock as StdRwLock};
use tokio::sync::{mpsc, watch, Mutex, Semaphore};
use tokio::time::{Duration, Instant};
use tracing::{error, info, warn};
use rustcdc_connector_doris::{DorisBatchRowRef, DorisSqlClient, DorisStreamLoader};
use rustcdc_connector_mysql::{
    cleanup_stale_tx_spill_files, compute_binlog_backlog_bytes, compute_effective_page_limit,
    eligible_keyset_pk_columns, intra_chunk_pk_pagination_columns,
    locate_binlog_file_for_timestamp, plan_mysql_chunks_with_options, read_mysql_chunk_in_batches,
    read_mysql_table_keyset_pages, write_mysql_batch_with_schema_and_deadline, BinlogMessage,
    MysqlBinlogConsumer, MysqlClient,
};
use rustcdc_protocol::{
    gtid_set_contains_tx, BinlogPosition, CaseStrategy, CheckpointState, ColumnNotMatchPolicy,
    ConsistencySemantics, DataSourceSpec, DdlAction, DdlAuditReport, DdlErrorPolicy,
    DirtyRecordReport, DmlOp, DorisIncrementalMode, EffectiveAdvancedParams, EngineType,
    FieldMappingItem, LocalCheckpointStore, Pending2PcTxn, ReadMode,
    RealtimeTaskConfig, RowRecord, RuntimeTelemetry, SavedColumnSchema, StartupMode,
    SystemMetadataConfig, TableCheckpointState, TableMappingOverride, TableStage,
    TableStatusReportItem, TaskPhase, TaskStatusReport, TaskType, UpsertMaterialize,
    WriteErrorPolicy, WriteMode,
};
use rustcdc_schema::{
    apply_case, build_create_table_ddl, evaluate_ddl_error, evolve_source_schema_from_mysql_ddl,
    is_missing_database_or_schema_error, is_missing_table_error, map_column_type,
    parse_mysql_create_table_schema, resolve_target_names, translate_mysql_ddl_with_context,
    translate_mysql_ddl_with_target_schema, ColumnSchema, CompiledScopeMatcher, CreateTableOptions,
    DdlErrorDecision, DdlEventKind, TableSchema, TranslatedDdlOp,
};

/// Prefix used to classify non-retryable policy/configuration failures so worker exits with code 42.
pub const FATAL_POLICY_PREFIX: &str = "FATAL_POLICY_ERROR:";

/// Returns true for deterministic policy, privilege, auth, binlog-disabled, or auto-create
/// schema errors that cannot self-heal via automatic restarts and must fail fast with exit code 42.
pub fn is_fatal_realtime_error(msg: &str) -> bool {
    let is_deterministic_auto_create = (msg.contains("Auto-create ")
        || msg.contains("目标资源建表/初始化失败"))
        && (msg.contains("Incorrect column name")
            || msg.contains("Incorrect table name")
            || msg.contains("Incorrect database name")
            || msg.contains("Syntax error in line")
            || msg.contains("Invalid default value")
            || msg.contains("Row size too large")
            || msg.contains("Too many columns")
            || msg.contains("Unsupported data type")
            || msg.contains("first column could not be")
            || msg.contains("can not be key"));
    msg.contains(FATAL_POLICY_PREFIX)
        || msg.contains("ERROR 42000 (1227)")
        || msg.contains("ERROR 42000 (1044)")
        || msg.contains("ERROR 42000 (1142)")
        || msg.contains("ERROR 28000 (1045)")
        || msg.contains("log_bin may be OFF")
        || is_deterministic_auto_create
}

/// Hard memory bounds for deferred CDC queues held during dynamic AddTables / Resnapshot / Recover.
const MAX_DEFERRED_ROWS: usize = 200_000;
const MAX_DEFERRED_BYTES: usize = 256 * 1024 * 1024;

mod checkpoint;
mod ddl;
mod doris_watermark;
mod dynamic;
mod metrics;
mod mysql_pipeline;
mod mysql_stream;
mod sink;
mod snapshot;
mod types;

#[cfg(test)]
mod tests;
#[cfg(test)]
mod tests_extra;

pub(crate) use ddl::{
    confirm_ddl_idempotent_replay_on_catalog, execute_catalog_ddl_with_doris_fallbacks,
    format_ddl_error_cause,
};
pub use sink::fold_batch_by_primary_key;
pub(crate) use types::{effective_batch_write_policy, is_non_ignorable_write_error};
pub use types::{DynamicCommandAck, DynamicCommandWaiter, DynamicTableCommand};

use checkpoint::*;
use ddl::*;
use doris_watermark::*;
use dynamic::*;
use metrics::*;
use mysql_pipeline::*;
use mysql_stream::*;
use sink::*;
use snapshot::*;
use types::*;

/// Runs a full enterprise-grade realtime sync worker supporting:
/// - `MySQL -> Doris` / `MySQL -> MySQL` (lock-free watermark snapshot + Binlog CDC + live DDL + dynamic add-table)
/// - `Doris -> MySQL` / `Doris -> Doris` (initial snapshot + watermark-column continuous incremental CDC)
#[allow(clippy::too_many_arguments)]
pub async fn run_realtime_task(
    task_id: i64,
    run_id: i64,
    fencing_token: i64,
    wal_dir: &str,
    source_ds: &DataSourceSpec,
    target_ds: &DataSourceSpec,
    config: &RealtimeTaskConfig,
    initial_checkpoint: Option<CheckpointState>,
    control_plane: Option<&ControlPlaneClient>,
    dynamic_rx: mpsc::Receiver<DynamicTableCommand>,
    stop_rx: watch::Receiver<bool>,
) -> Result<()> {
    let res = match source_ds.engine_type {
        EngineType::Mysql | EngineType::Oceanbase => {
            run_mysql_realtime_pipeline(
                task_id,
                run_id,
                fencing_token,
                wal_dir,
                source_ds,
                target_ds,
                config,
                initial_checkpoint,
                control_plane,
                dynamic_rx,
                stop_rx,
            )
            .await
        }
        EngineType::Doris => {
            run_doris_watermark_realtime_pipeline(
                task_id,
                run_id,
                fencing_token,
                wal_dir,
                source_ds,
                target_ds,
                config,
                initial_checkpoint,
                control_plane,
                dynamic_rx,
                stop_rx,
            )
            .await
        }
        _ => {
            crate::generic_pipeline::run_generic_realtime_pipeline(
                task_id,
                run_id,
                fencing_token,
                wal_dir,
                source_ds,
                target_ds,
                config,
                initial_checkpoint,
                control_plane,
                dynamic_rx,
                stop_rx,
            )
            .await
        }
    };
    if let Err(err) = res {
        let raw_msg = format!("{:#}", err);
        let is_fatal_non_prefixed = !raw_msg.contains("FENCING_CONFLICT")
            && !raw_msg.contains(FATAL_POLICY_PREFIX)
            && is_fatal_realtime_error(&raw_msg);
        let msg = if is_fatal_non_prefixed {
            format!("{} {}", FATAL_POLICY_PREFIX, raw_msg)
        } else {
            raw_msg
        };
        if !msg.contains("FENCING_CONFLICT") {
            if let Some(api) = control_plane {
                api.report_log_line(
                    task_id,
                    run_id,
                    fencing_token,
                    "ERROR",
                    format!("实时同步任务异常中止: {}", msg),
                )
                .await;
                let _ = api
                    .report_status(&TaskStatusReport {
                        task_id,
                        run_id,
                        fencing_token,
                        worker_pid: Some(std::process::id()),
                        status: "failed".to_string(),
                        rows_read: 0,
                        rows_written: 0,
                        bytes_written: 0,
                        dirty_rows: 0,
                        business_lag_ms: 0,
                        transport_lag_ms: 0,
                        backpressure_pct: 0.0,
                        rss_mb: 0.0,
                        error_summary: Some(msg.clone()),
                        table_statuses: vec![],
                        telemetry: None,
                    })
                    .await;
            }
        }
        return Err(if is_fatal_non_prefixed {
            anyhow!("{}", msg)
        } else {
            err
        });
    }
    Ok(())
}

