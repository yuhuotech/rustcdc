use super::*;

pub(super) fn generic_table_lookup_key(source_db: &str, source_table: &str) -> String {
    CheckpointState::table_key(source_db.trim(), source_table.trim()).to_ascii_lowercase()
}

pub(super) fn normalize_generic_resource_key(ds: &DataSourceSpec, db: &str, tbl: &str) -> (String, String) {
    let t = tbl.trim().to_ascii_lowercase();
    match ds.engine_type {
        EngineType::Elasticsearch | EngineType::Kafka | EngineType::Redis => (String::new(), t),
        EngineType::Postgres | EngineType::Kingbase => {
            let schema_raw = db.trim();
            let eff_schema = if schema_raw.is_empty() || schema_raw == "_default" {
                "public"
            } else {
                schema_raw
            };
            let phys_db = ds.database.trim().to_ascii_lowercase();
            (format!("{}/{}", phys_db, eff_schema.to_ascii_lowercase()), t)
        }
        EngineType::Mongodb | EngineType::Rustsql => {
            let db_raw = db.trim();
            let eff_db = if db_raw.is_empty() || db_raw == "_default" {
                let d = ds.database.trim();
                if d.is_empty() && ds.engine_type == EngineType::Rustsql {
                    "default"
                } else {
                    d
                }
            } else {
                db_raw
            };
            (eff_db.to_ascii_lowercase(), t)
        }
        _ => (db.trim().to_ascii_lowercase(), t),
    }
}

/// Resolves effective target schema from target introspection + `ddl_schema` fallback so
/// schema-less or empty targets (COS empty prefix, Redis, Kafka, empty MongoDB collection)
/// never wipe out source column types or real primary keys (EXT-P0-3).
pub(crate) fn merge_target_schema_with_fallback(
    target_engine: EngineType,
    tgt_res: &ResourceId,
    introspected: Result<TableSchema>,
    ddl_schema: &TableSchema,
) -> TableSchema {
    match introspected {
        Ok(mut ts) => {
            let is_schemaless_sink = matches!(
                target_engine,
                EngineType::Mongodb
                    | EngineType::Redis
                    | EngineType::Kafka
                    | EngineType::Elasticsearch
                    | EngineType::Cos
            );
            let only_synthetic_oid_pk = ts.primary_keys.len() == 1
                && ts.primary_keys[0].eq_ignore_ascii_case("_id")
                && !ddl_schema.primary_keys.is_empty()
                && !ddl_schema
                    .columns
                    .iter()
                    .any(|c| c.name.eq_ignore_ascii_case("_id"))
                && matches!(
                    target_engine,
                    EngineType::Mongodb | EngineType::Elasticsearch
                );

            if ts.columns.is_empty() && !ddl_schema.columns.is_empty() {
                ts.columns = ddl_schema.columns.clone();
            }
            if is_schemaless_sink {
                if (ts.primary_keys.is_empty() || only_synthetic_oid_pk)
                    && !ddl_schema.primary_keys.is_empty()
                {
                    ts.primary_keys = ddl_schema.primary_keys.clone();
                }
            } else if ts.primary_keys.is_empty()
                && ts.columns.is_empty()
                && !ddl_schema.primary_keys.is_empty()
            {
                ts.primary_keys = ddl_schema.primary_keys.clone();
            }
            ts
        }
        Err(_) => TableSchema {
            database: tgt_res.namespace.clone(),
            table: tgt_res.name.clone(),
            columns: ddl_schema.columns.clone(),
            primary_keys: ddl_schema.primary_keys.clone(),
            unique_keys: Vec::new(),
            comment: None,
            // Never pretend a fallback schema came from a native Postgres introspection
            table_model: None,
        },
    }
}

/// Resolves initial checkpoint for generic realtime pipelines while honoring the control-plane
/// `reset = true` or `TaskPhase::Reset` sentinel and strictly arbitrating by `fencing_token`
/// first so a stale lower-fencing local WAL NEVER overwrites a higher-fencing remote checkpoint (G-04 / ENG-P1-11).
pub(crate) fn resolve_generic_initial_checkpoint(
    wal_path: &Path,
    task_id: i64,
    fencing_token: i64,
    initial_checkpoint: Option<CheckpointState>,
) -> Result<CheckpointState> {
    let wal = LocalCheckpointStore::new(wal_path);
    let is_remote_reset = initial_checkpoint
        .as_ref()
        .is_some_and(|c| c.reset || c.phase == TaskPhase::Reset);
    let local_cp = match wal.load() {
        Ok(cp) => cp,
        Err(e) => {
            if is_remote_reset || initial_checkpoint.is_some() {
                warn!(
                    "本地通用断点 WAL 损坏 ({:?}): {:#}，安全回退至远端控制面 checkpoint",
                    wal_path, e
                );
                None
            } else {
                return Err(anyhow!(
                    "读取本地通用断点 WAL 失败且无远端控制面断点可回退 (防静默丢位点): {:#}",
                    e
                ));
            }
        }
    };
    if let Some(ref r) = initial_checkpoint {
        if r.reset || r.phase == TaskPhase::Reset {
            let remote_newer = local_cp
                .as_ref()
                .map(|l| {
                    r.fencing_token > l.fencing_token
                        || (r.fencing_token == l.fencing_token && r.updated_at >= l.updated_at)
                })
                .unwrap_or(true);
            if remote_newer {
                if wal_path.exists() {
                    if let Err(e) = std::fs::remove_file(wal_path) {
                        warn!(
                            "Failed to delete local WAL {:?} on reset sentinel: {}",
                            wal_path, e
                        );
                    }
                }
                let mut fresh = CheckpointState::new(task_id, fencing_token);
                fresh.reset = false;
                fresh.phase = TaskPhase::Incremental;
                return Ok(fresh);
            }
            warn!(
                "Ignoring stale remote reset sentinel (fencing={}, updated_at={}) because local WAL is newer (fencing={})",
                r.fencing_token,
                r.updated_at,
                local_cp.as_ref().map(|l| l.fencing_token).unwrap_or(0)
            );
        }
    }

    let remote_cp = initial_checkpoint.filter(|c| !c.reset && c.phase != TaskPhase::Reset);
    let mut cp_state = match (local_cp, remote_cp) {
        (Some(l), Some(r)) => match l.fencing_token.cmp(&r.fencing_token) {
            std::cmp::Ordering::Less => r,
            std::cmp::Ordering::Greater => l,
            std::cmp::Ordering::Equal => {
                match (l.source_offset.is_some(), r.source_offset.is_some()) {
                    (true, false) => l,
                    (false, true) => r,
                    _ if l.updated_at >= r.updated_at => l,
                    _ => r,
                }
            }
        },
        (Some(l), None) => l,
        (None, Some(r)) => r,
        (None, None) => CheckpointState::new(task_id, fencing_token),
    };
    cp_state.reset = false;
    cp_state.task_id = task_id;
    cp_state.fencing_token = fencing_token;
    Ok(cp_state)
}

/// Determines whether a generic realtime pipeline must run (or resume) the initial snapshot phase
/// before entering streaming. Triggers whenever `read_mode == FullAndIncremental` on a
/// `BatchSource`-capable non-Kafka source and either no streaming anchor offset has been persisted
/// yet OR any table remains in `PendingSnapshot` / `Snapshotting` (regardless of `cp_state.phase`).
pub(super) fn should_run_generic_initial_snapshot(
    read_mode: rustcdc_protocol::ReadMode,
    has_batch_source: bool,
    source_engine: EngineType,
    cp_state: &CheckpointState,
) -> bool {
    let has_incomplete_snapshot_tables = cp_state
        .tables
        .values()
        .any(|t| matches!(t.stage, TableStage::PendingSnapshot | TableStage::Snapshotting));
    read_mode == rustcdc_protocol::ReadMode::FullAndIncremental
        && has_batch_source
        && !matches!(source_engine, EngineType::Kafka | EngineType::Rustsql)
        && (cp_state.source_offset.is_none() || has_incomplete_snapshot_tables)
}

pub(super) fn generic_table_stage_str(stage: TableStage) -> &'static str {
    match stage {
        TableStage::PendingSnapshot => "pending_snapshot",
        TableStage::Snapshotting => "snapshotting",
        TableStage::Streaming => "streaming",
        TableStage::Recovering => "recovering",
        TableStage::PausedError => "paused_error",
        TableStage::Failed => "failed",
    }
}

pub(super) fn generic_task_status(cp: &CheckpointState) -> &'static str {
    if cp.phase == TaskPhase::Snapshot
        || cp.tables.values().any(|t| {
            matches!(
                t.stage,
                TableStage::PendingSnapshot | TableStage::Snapshotting
            )
        })
    {
        "running_snapshot"
    } else {
        "running_incremental"
    }
}

pub(super) fn build_generic_table_status_items(
    cp: &CheckpointState,
    rps: f64,
) -> Vec<TableStatusReportItem> {
    cp.tables
        .values()
        .map(|t| {
            let eta = if t.stage == TableStage::Snapshotting
                && rps > 0.0
                && t.snapshot_total_rows > t.snapshot_done_rows
            {
                let rem = (t.snapshot_total_rows - t.snapshot_done_rows) as f64;
                Some((rem / rps).ceil() as u64)
            } else {
                None
            };
            TableStatusReportItem {
                source_db: t.source_db.clone(),
                source_table: t.source_table.clone(),
                target_db: t.target_db.clone(),
                target_table: t.target_table.clone(),
                stage: generic_table_stage_str(t.stage).to_string(),
                snapshot_total_rows: t.snapshot_total_rows,
                snapshot_done_rows: t.snapshot_done_rows,
                snapshot_total_bytes: t.snapshot_total_bytes,
                snapshot_done_bytes: t.snapshot_done_bytes,
                snapshot_eta_secs: eta,
                inc_rows: t.inc_rows,
                last_event_at: t
                    .last_event_ts_ms
                    .and_then(chrono::DateTime::from_timestamp_millis),
                last_error: t.last_error.clone(),
            }
        })
        .collect()
}

pub(super) fn build_generic_telemetry(
    cp: &CheckpointState,
    status: &str,
    rps: f64,
    bps: f64,
    last_event_ts_ms: Option<i64>,
) -> RuntimeTelemetry {
    let snap_total_rows: u64 = cp.tables.values().map(|t| t.snapshot_total_rows).sum();
    let snap_done_rows: u64 = cp.tables.values().map(|t| t.snapshot_done_rows).sum();
    let snap_total_bytes: u64 = cp.tables.values().map(|t| t.snapshot_total_bytes).sum();
    let snap_done_bytes: u64 = cp.tables.values().map(|t| t.snapshot_done_bytes).sum();
    let snapshot_eta_secs = if status == "running_snapshot"
        && rps > 0.0
        && snap_total_rows > snap_done_rows
    {
        Some(((snap_total_rows - snap_done_rows) as f64 / rps).ceil() as u64)
    } else {
        None
    };
    RuntimeTelemetry {
        rows_per_sec: (rps * 10.0).round() / 10.0,
        bytes_per_sec: bps.round(),
        snapshot_total_rows: snap_total_rows,
        snapshot_done_rows: snap_done_rows,
        snapshot_total_bytes: snap_total_bytes,
        snapshot_done_bytes: snap_done_bytes,
        snapshot_eta_secs,
        snapshot_eta_basis: snapshot_eta_secs.map(|_| "rows".to_string()),
        last_event_ts_ms,
        reported_at_ms: Utc::now().timestamp_millis(),
        ..Default::default()
    }
}

/// Checks whether a RustSQL native CDC saved offset still has incomplete per-DB snapshots,
/// returning `Some(completed_dbs)` when initial snapshot is still in progress or `None` when
/// all DBs have completed snapshot (normal incremental resume).
pub(super) fn rustsql_pending_snapshot_completed_dbs(
    initial_offset: &Option<serde_json::Value>,
) -> Option<HashSet<String>> {
    let Some(val) = initial_offset.as_ref().filter(|v| !v.is_null()) else {
        return Some(HashSet::new());
    };
    if val.get("mode").and_then(|m| m.as_str()) != Some("native_cdc") {
        return None;
    }
    let per_db = val.get("per_db").and_then(|v| v.as_object())?;
    let any_incomplete = per_db
        .values()
        .any(|entry| entry.get("snapshot_done").and_then(|b| b.as_bool()) == Some(false));
    if !any_incomplete {
        return None;
    }
    let done: HashSet<String> = per_db
        .iter()
        .filter(|(_, entry)| entry.get("snapshot_done").and_then(|b| b.as_bool()).unwrap_or(true))
        .map(|(k, _)| k.to_ascii_lowercase())
        .collect();
    Some(done)
}

/// Separates offset-sealed events from current unsealed half-page events and tracks per-table
/// snapshot row counts so mid-page stops flush cleanly without losing progress accounting.
#[derive(Debug, Default)]
pub(super) struct GenericBufferState {
    pub(super) sealed: HashMap<String, Vec<(DmlOp, RowRecord)>>,
    pub(super) sealed_snap_counts: HashMap<String, u64>,
    pub(super) sealed_offset: Option<serde_json::Value>,
    pub(super) unsealed: HashMap<String, Vec<(DmlOp, RowRecord)>>,
    pub(super) unsealed_snap_counts: HashMap<String, u64>,
}

pub(super) type DrainedGenericFlush = (
    HashMap<String, Vec<(DmlOp, RowRecord)>>,
    HashMap<String, u64>,
    Option<serde_json::Value>,
);

impl GenericBufferState {
    pub(super) fn new(initial_offset: Option<serde_json::Value>) -> Self {
        Self {
            sealed: HashMap::new(),
            sealed_snap_counts: HashMap::new(),
            sealed_offset: initial_offset,
            unsealed: HashMap::new(),
            unsealed_snap_counts: HashMap::new(),
        }
    }

    pub(super) fn push_unsealed_tagged(
        &mut self,
        table_key: String,
        op: DmlOp,
        row: RowRecord,
        is_snapshot: bool,
    ) {
        if is_snapshot {
            *self
                .unsealed_snap_counts
                .entry(table_key.clone())
                .or_insert(0) += 1;
        }
        self.unsealed.entry(table_key).or_default().push((op, row));
    }

    pub(super) fn has_buffered_rows(&self, table_key: &str) -> bool {
        self.sealed.get(table_key).is_some_and(|v| !v.is_empty())
            || self.unsealed.get(table_key).is_some_and(|v| !v.is_empty())
    }

    pub(super) fn seal_at_offset(&mut self, offset: serde_json::Value) {
        for (k, evs) in std::mem::take(&mut self.unsealed) {
            if !evs.is_empty() {
                self.sealed.entry(k).or_default().extend(evs);
            }
        }
        for (k, cnt) in std::mem::take(&mut self.unsealed_snap_counts) {
            if cnt > 0 {
                *self.sealed_snap_counts.entry(k).or_insert(0) += cnt;
            }
        }
        self.sealed_offset = Some(offset);
    }

    /// Drains buffered events for flushing along with per-table snapshot row counts.
    pub(super) fn drain_for_flush_with_counts(&mut self, sealed_only: bool) -> DrainedGenericFlush {
        let mut out = std::mem::take(&mut self.sealed);
        let mut snap_counts = std::mem::take(&mut self.sealed_snap_counts);
        let unsealed = std::mem::take(&mut self.unsealed);
        let unsealed_snap = std::mem::take(&mut self.unsealed_snap_counts);
        if !sealed_only {
            for (k, evs) in unsealed {
                if !evs.is_empty() {
                    out.entry(k).or_default().extend(evs);
                }
            }
            for (k, cnt) in unsealed_snap {
                if cnt > 0 {
                    *snap_counts.entry(k).or_insert(0) += cnt;
                }
            }
        }
        (out, snap_counts, self.sealed_offset.clone())
    }
}

pub(super) fn generic_isolate_dirty(policy: WriteErrorPolicy, max_dirty_rows: u64) -> bool {
    policy == WriteErrorPolicy::Ignore || (policy == WriteErrorPolicy::Restart && max_dirty_rows > 0)
}

pub(super) fn check_generic_dirty_limit(
    policy: WriteErrorPolicy,
    max_dirty_rows: u64,
    total_dirty: u64,
    context: &str,
) -> Result<()> {
    if !generic_isolate_dirty(policy, max_dirty_rows) {
        return Err(anyhow!(
            "通用实时同步脏数据拒绝 ({}, write_error_policy={:?})",
            context,
            policy
        ));
    }
    if max_dirty_rows > 0 && total_dirty > max_dirty_rows {
        return Err(anyhow!(
            "{} 通用实时同步脏数据累计 {} 条，已超过容忍上限 {} 条（{}）；请在「运维监控 → 脏数据」排查异常行",
            crate::realtime::FATAL_POLICY_PREFIX,
            total_dirty,
            max_dirty_rows,
            context
        ));
    }
    Ok(())
}

pub(super) fn generic_stop_exit_status(wal_dir: &str, task_id: i64) -> (&'static str, &'static str) {
    let marker = PathBuf::from(wal_dir).join(format!("task_{}.stop", task_id));
    let is_drain = std::fs::read_to_string(&marker)
        .map(|s| s.trim().eq_ignore_ascii_case("drain"))
        .unwrap_or(false);
    if is_drain {
        ("recovering", "节点服务重启中，已落盘最新位点，等待自动恢复")
    } else {
        ("paused", "已落盘最新位点，通用实时同步任务平滑暂停")
    }
}
