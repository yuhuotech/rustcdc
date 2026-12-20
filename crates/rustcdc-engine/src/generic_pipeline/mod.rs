use crate::api_client::{ControlPlaneClient, ControlPlaneError};
use crate::offline::{
    check_dirty_threshold, check_offline_lease_and_fencing, collect_mapping_type_overrides,
    is_same_physical_instance, project_schema_for_field_mappings, project_schema_for_mappings,
    SharedCounters,
};
use crate::registry::build_default_registry;
use crate::telemetry::ThroughputWindow;
use crate::transform::{
    apply_field_mappings_with_options_at_tz, estimate_row_bytes,
    prepare_realtime_target_row_with_ds, validate_field_mapping_paths, RowFilterExpr,
    TokenBucketLimiter,
};
use anyhow::{anyhow, Result};
use chrono::Utc;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::Arc;
use tokio::sync::{mpsc, watch, Mutex, RwLock, Semaphore};
use tokio::task::JoinSet;
use tokio::time::{Duration, Instant};
use tracing::{error, info, warn};
use rustcdc_connector_api::{BatchCallback, SplitPlan, StreamCallback, StreamMessage};
use rustcdc_protocol::{
    CaseStrategy, CheckpointState, DataSourceSpec, DdlAction, DdlAuditReport, DirtyRecordReport,
    DmlOp, EffectiveAdvancedParams, EngineType, LocalCheckpointStore, OfflineTaskConfig,
    RealtimeTaskConfig, ResourceId, RowRecord, RuntimeTelemetry, SystemMetadataConfig,
    TableCheckpointState, TableScopeMode, TableStage, TableStatusReportItem, TaskPhase,
    TaskStatusReport, WriteErrorPolicy,
};
use rustcdc_schema::{
    evaluate_ddl_error, resolve_target_names, translate_ddl_with_source_engine,
    CompiledScopeMatcher, CreateTableOptions, DdlErrorDecision, DdlEventKind, TableSchema,
};

mod helpers;
mod offline;
mod realtime;

#[cfg(test)]
mod tests;

pub(crate) use helpers::{merge_target_schema_with_fallback, resolve_generic_initial_checkpoint};
pub(crate) use offline::run_generic_offline_pipeline;
pub use realtime::run_generic_realtime_pipeline;

use helpers::*;
