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
        EngineType::Mongodb => {
            let db_raw = db.trim();
            let eff_db = if db_raw.is_empty() || db_raw == "_default" {
                ds.database.trim()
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
            let only_synthetic_oid_pk = target_engine == EngineType::Mongodb
                && ts.primary_keys.len() == 1
                && ts.primary_keys[0].eq_ignore_ascii_case("_id")
                && !ddl_schema.primary_keys.is_empty()
                && !ddl_schema
                    .columns
                    .iter()
                    .any(|c| c.name.eq_ignore_ascii_case("_id"))
                && !ts
                    .columns
                    .iter()
                    .any(|c| c.name.eq_ignore_ascii_case("_id"));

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
    if initial_checkpoint
        .as_ref()
        .is_some_and(|c| c.reset || c.phase == TaskPhase::Reset)
    {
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

    let wal = LocalCheckpointStore::new(wal_path);
    let local_cp = wal
        .load()
        .map_err(|e| anyhow!("读取本地通用断点 WAL 失败 (防静默丢位点): {:#}", e))?;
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
        && source_engine != EngineType::Kafka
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
