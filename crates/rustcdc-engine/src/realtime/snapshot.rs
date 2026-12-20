use super::*;


pub(super) async fn discover_mysql_tables(
    src_mysql: &MysqlClient,
    config: &RealtimeTaskConfig,
    scope_matcher: &CompiledScopeMatcher,
) -> Result<Vec<(String, String)>> {
    let cur_ds_id = config.source.data_source_id;
    let belongs_to_ds = |rule_ds_id: Option<i64>| match rule_ds_id {
        Some(id) if cur_ds_id > 0 => id == cur_ds_id,
        _ => true,
    };
    match config.source.scope_mode {
        rustcdc_protocol::TableScopeMode::SelectedTables => Ok(config
            .source
            .selected_tables
            .iter()
            .filter(|t| belongs_to_ds(t.data_source_id) && scope_matcher.matches(&t.database, &t.table))
            .map(|t| (t.database.clone(), t.table.clone()))
            .collect()),
        rustcdc_protocol::TableScopeMode::SelectedDatabases => {
            let mut out = Vec::new();
            let all_dbs = src_mysql.list_databases().await?;
            for db in all_dbs {
                if !scope_matcher.matches_database(&db) {
                    continue;
                }
                let tables = match src_mysql.list_tables(&db).await {
                    Ok(t) => t,
                    Err(e) => {
                        warn!("Skipping unreadable MySQL database '{}' during discovery: {}", db, e);
                        continue;
                    }
                };
                for tbl in tables {
                    if scope_matcher.matches(&db, &tbl) {
                        out.push((db.clone(), tbl));
                    }
                }
            }
            // Preserve any tables dynamically added via ReloadTables/add-tables across restarts
            for st in &config.source.selected_tables {
                if !belongs_to_ds(st.data_source_id) {
                    continue;
                }
                if !out.iter().any(|(d, t)| {
                    d.eq_ignore_ascii_case(&st.database) && t.eq_ignore_ascii_case(&st.table)
                }) {
                    out.push((st.database.clone(), st.table.clone()));
                }
            }
            Ok(out)
        }
        rustcdc_protocol::TableScopeMode::AllDatabases => {
            let mut out = Vec::new();
            let dbs = src_mysql.list_databases().await?;
            for db in dbs {
                if !scope_matcher.matches_database(&db) {
                    continue;
                }
                let tables = match src_mysql.list_tables(&db).await {
                    Ok(t) => t,
                    Err(e) => {
                        warn!("Skipping unreadable MySQL database '{}' during discovery: {}", db, e);
                        continue;
                    }
                };
                for tbl in tables {
                    if scope_matcher.matches(&db, &tbl) {
                        out.push((db.clone(), tbl));
                    }
                }
            }
            // Preserve any tables dynamically added via ReloadTables/add-tables across restarts
            for st in &config.source.selected_tables {
                if !belongs_to_ds(st.data_source_id) {
                    continue;
                }
                if !out.iter().any(|(d, t)| {
                    d.eq_ignore_ascii_case(&st.database) && t.eq_ignore_ascii_case(&st.table)
                }) {
                    out.push((st.database.clone(), st.table.clone()));
                }
            }
            Ok(out)
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn prepare_table_meta(
    src_mysql: &MysqlClient,
    target_ds: &DataSourceSpec,
    sink: &RealtimeSinkClient,
    source_db: &str,
    source_table: &str,
    config: &RealtimeTaskConfig,
    adv: &EffectiveAdvancedParams,
    saved_source_schema: Option<TableSchema>,
    source_row_image: &str,
) -> Result<TableRuntimeMeta> {
    prepare_table_meta_with_cache(
        src_mysql,
        target_ds,
        sink,
        source_db,
        source_table,
        config,
        adv,
        saved_source_schema,
        source_row_image,
        None,
    )
    .await
    .map(|(meta, _)| meta)
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn prepare_table_meta_with_cache(
    src_mysql: &MysqlClient,
    target_ds: &DataSourceSpec,
    sink: &RealtimeSinkClient,
    source_db: &str,
    source_table: &str,
    config: &RealtimeTaskConfig,
    adv: &EffectiveAdvancedParams,
    saved_source_schema: Option<TableSchema>,
    source_row_image: &str,
    prefetched_doris_targets: Option<&HashMap<(String, String), TableSchema>>,
) -> Result<(TableRuntimeMeta, bool)> {
    prepare_table_meta_inner(
        src_mysql,
        target_ds,
        sink,
        source_db,
        source_table,
        config,
        adv,
        saved_source_schema,
        source_row_image,
        prefetched_doris_targets,
        None,
        false,
    )
    .await
}

/// Prepares metadata for a shadow table used during atomic single-table rebuild (`ResnapshotTable`),
/// always using the latest source MySQL schema (unless `saved_source_schema` is explicitly passed
/// when resuming an interrupted shadow rebuild) and forcing table creation if missing.
#[allow(clippy::too_many_arguments)]
pub(super) async fn prepare_rebuild_shadow_table_meta(
    src_mysql: &MysqlClient,
    target_ds: &DataSourceSpec,
    sink: &RealtimeSinkClient,
    source_db: &str,
    source_table: &str,
    shadow_table: &str,
    config: &RealtimeTaskConfig,
    adv: &EffectiveAdvancedParams,
    saved_source_schema: Option<TableSchema>,
    source_row_image: &str,
) -> Result<TableRuntimeMeta> {
    prepare_table_meta_inner(
        src_mysql,
        target_ds,
        sink,
        source_db,
        source_table,
        config,
        adv,
        saved_source_schema,
        source_row_image,
        None,
        Some(shadow_table),
        true,
    )
    .await
    .map(|(meta, _)| meta)
}

#[allow(clippy::too_many_arguments)]
async fn prepare_table_meta_inner(
    src_mysql: &MysqlClient,
    target_ds: &DataSourceSpec,
    sink: &RealtimeSinkClient,
    source_db: &str,
    source_table: &str,
    config: &RealtimeTaskConfig,
    adv: &EffectiveAdvancedParams,
    saved_source_schema: Option<TableSchema>,
    source_row_image: &str,
    prefetched_doris_targets: Option<&HashMap<(String, String), TableSchema>>,
    target_table_override: Option<&str>,
    force_create_if_missing: bool,
) -> Result<(TableRuntimeMeta, bool)> {
    // Prefer persisted point-in-time historical column layout when resuming from checkpoint so
    // pre-DDL binlog rows decode exact historical column ordinals (P0-3).
    let source_schema = match saved_source_schema {
        Some(saved) if !saved.columns.is_empty() => saved,
        _ => src_mysql.introspect_table_schema(source_db, source_table).await?,
    };
    let (target_db, resolved_target_table) =
        resolve_target_names(source_db, source_table, &config.target);
    let target_table = target_table_override
        .map(str::to_string)
        .unwrap_or(resolved_target_table);
    let override_cfg = config
        .target
        .table_overrides
        .iter()
        .find(|o| {
            o.source_db.eq_ignore_ascii_case(source_db)
                && o.source_table.eq_ignore_ascii_case(source_table)
        })
        .cloned();
    let row_filter = match override_cfg
        .as_ref()
        .and_then(|o| o.where_filter.as_deref())
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(expr_str) => {
            if source_row_image.eq_ignore_ascii_case("MINIMAL") {
                return Err(anyhow!(
                    "{} 表 {}.{} 配置了 where_filter ({})，但源 MySQL binlog_row_image=MINIMAL 无法保证增量更新事件携带过滤列，请改为 FULL 或移除表级过滤",
                    FATAL_POLICY_PREFIX,
                    source_db,
                    source_table,
                    expr_str
                ));
            }
            let parsed = RowFilterExpr::parse(expr_str).map_err(|e| {
                anyhow!(
                    "{} 表 {}.{} 的实时 where_filter 表达式无法在增量阶段求值 ({}): {}",
                    FATAL_POLICY_PREFIX,
                    source_db,
                    source_table,
                    expr_str,
                    e
                )
            })?;
            Some(parsed)
        }
        None => None,
    };

    let effective_rep_num = match sink {
        RealtimeSinkClient::Doris { sql: dc, .. } => {
            dc.detect_effective_replication_num(adv.doris_replication_num).await
        }
        RealtimeSinkClient::Mysql(_) | RealtimeSinkClient::Generic { .. } => {
            adv.doris_replication_num
        }
    };

    let eff_mappings = effective_realtime_table_mappings(config, override_cfg.as_ref()).to_vec();
    let ddl_schema = if !eff_mappings.is_empty() {
        project_realtime_single_table_schema(&source_schema, &eff_mappings)
    } else {
        source_schema.clone()
    };

    let create_opts = CreateTableOptions {
        source_engine: EngineType::Mysql,
        target_engine: target_ds.engine_type,
        target_db: target_db.clone(),
        target_table: target_table.clone(),
        case_strategy: config.target.case_strategy,
        system_metadata: config.target.system_metadata.clone(),
        doris_buckets: override_cfg
            .as_ref()
            .and_then(|o| o.buckets.clone())
            .unwrap_or_else(|| adv.doris_buckets.clone()),
        doris_replication_num: effective_rep_num,
        sync_default_value: config.runtime.ddl_policy.sync_default_value == DdlAction::AutoApply,
        timestamp_precision_override: adv.timestamp_precision,
        custom_primary_keys: override_cfg
            .as_ref()
            .map(|o| o.custom_primary_keys.clone())
            .unwrap_or_default(),
        column_type_overrides: override_cfg
            .as_ref()
            .map(|o| o.column_type_overrides.clone())
            .unwrap_or_default(),
        excluded_columns: override_cfg
            .as_ref()
            .map(|o| o.excluded_columns.clone())
            .unwrap_or_default(),
    };
    rustcdc_schema::validate_create_table_overrides(&create_opts)
        .map_err(|e| anyhow!("{} {}", FATAL_POLICY_PREFIX, e))?;
    let built = build_create_table_ddl(&ddl_schema, &create_opts);

    let allow_auto_create =
        force_create_if_missing || config.runtime.ddl_policy.create_table == DdlAction::AutoApply;
    let (target_schema, target_existed_before_init) = match sink {
        RealtimeSinkClient::Doris { sql: dc, .. } => {
            let cached_key = (
                target_db.to_ascii_lowercase(),
                target_table.to_ascii_lowercase(),
            );
            if let Some(mut cached) = prefetched_doris_targets
                .and_then(|m| m.get(&cached_key))
                .filter(|s| !s.columns.is_empty())
                .cloned()
            {
                // Confirm MoW vs MoR via SHOW CREATE TABLE only when partial-column updates could happen
                let may_need_partial_cols = source_row_image.eq_ignore_ascii_case("MINIMAL")
                    || cached.columns.len() > source_schema.columns.len()
                    || override_cfg
                        .as_ref()
                        .is_some_and(|o| !o.excluded_columns.is_empty())
                    || !eff_mappings.is_empty();
                if cached.table_model.as_deref() == Some("UNIQUE_MOR") && may_need_partial_cols {
                    dc.confirm_table_schema(&mut cached).await;
                }
                (cached, true)
            } else {
                let mut existed = true;
                if allow_auto_create {
                    dc.ensure_database(&target_db).await?;
                    if !dc.table_exists(&target_db, &target_table).await? {
                        existed = false;
                        info!("Auto-creating Doris target table {}.{}", target_db, target_table);
                        dc.execute_sql(&built.ddl).await.with_context(|| {
                            format!(
                                "Auto-create Doris table failed for {}.{} -> {}.{} | DDL:\n{}",
                                source_db, source_table, target_db, target_table, built.ddl
                            )
                        })?;
                    }
                }
                (dc.introspect_table_schema(&target_db, &target_table).await?, existed)
            }
        }
        RealtimeSinkClient::Mysql(mc) => {
            if allow_auto_create {
                mc.ensure_database(&target_db).await?;
                match mc.introspect_table_schema(&target_db, &target_table).await {
                    Ok(existing) => (existing, true),
                    Err(e) if format!("{:#}", e).contains("not found") => {
                        mc.execute_sql(&built.ddl).await.with_context(|| {
                            format!(
                                "Auto-create MySQL table failed for {}.{} -> {}.{} | DDL:\n{}",
                                source_db, source_table, target_db, target_table, built.ddl
                            )
                        })?;
                        (mc.introspect_table_schema(&target_db, &target_table).await?, false)
                    }
                    Err(e) => return Err(e),
                }
            } else {
                (mc.introspect_table_schema(&target_db, &target_table).await?, true)
            }
        }
        RealtimeSinkClient::Generic { catalog, .. } => {
            let res = rustcdc_protocol::ResourceId::new(&target_db, &target_table);
            let pre_existing = catalog.introspect_schema(&res).await.ok();
            let existed = pre_existing.as_ref().is_some_and(|s| !s.columns.is_empty());
            if allow_auto_create && !existed {
                catalog.ensure_resource(&res, &ddl_schema, &create_opts).await?;
            }
            let schema = match pre_existing {
                Some(s) if !s.columns.is_empty() => s,
                _ => catalog
                    .introspect_schema(&res)
                    .await
                    .unwrap_or_else(|_| TableSchema {
                        database: target_db.clone(),
                        table: target_table.clone(),
                        columns: ddl_schema.columns.clone(),
                        primary_keys: ddl_schema.primary_keys.clone(),
                        unique_keys: Vec::new(),
                        comment: None,
                        table_model: None,
                    }),
            };
            (schema, existed)
        }
    };

    let allow_no_ds_id = config
        .runtime
        .advanced_params
        .get("allow-multi-source-without-ds-id")
        .is_some_and(|v| v.trim().eq_ignore_ascii_case("true"));
    if !config.source.extra_data_source_ids.is_empty()
        && config.target.write_mode != WriteMode::Append
        && !allow_no_ds_id
        && config.target.system_metadata.enabled
        && config.target.system_metadata.include_source_ds_id
        && !target_schema.primary_keys.is_empty()
        && !target_schema
            .primary_keys
            .iter()
            .any(|pk| pk.eq_ignore_ascii_case("__src_ds_id__"))
    {
        return Err(anyhow!(
            "{} 多源分库合流既有目标表 {}.{} 主键 ({:?}) 未包含 `__src_ds_id__`，跨分片同主键值会静默覆盖/误删数据（请重建带 `__src_ds_id__` 的复合主键表，或确认全局主键唯一后配置 allow-multi-source-without-ds-id=true）",
            FATAL_POLICY_PREFIX,
            target_db,
            target_table,
            target_schema.primary_keys
        ));
    }

    let target_schema = if target_existed_before_init {
        reconcile_existing_target_columns(
            EngineType::Mysql,
            target_ds.engine_type,
            sink,
            &source_schema,
            &ddl_schema,
            target_schema,
            &eff_mappings,
            override_cfg.as_ref(),
            config,
            adv,
        )
        .await?
    } else {
        target_schema
    };

    let target_is_unique = target_schema.is_doris_unique();

    Ok((
        TableRuntimeMeta {
            source_db: source_db.to_string(),
            source_table: source_table.to_string(),
            target_db,
            target_table,
            source_schema,
            target_schema,
            target_is_unique,
            override_cfg,
            effective_field_mappings: eff_mappings,
            row_filter,
            last_ddl_pos: None,
        },
        target_existed_before_init,
    ))
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn snapshot_single_table(
    task_id: i64,
    run_id: i64,
    fencing_token: i64,
    src_mysql: &MysqlClient,
    sink: &RealtimeSinkClient,
    meta: &TableRuntimeMeta,
    config: &RealtimeTaskConfig,
    adv: &EffectiveAdvancedParams,
    checkpoint: &Arc<Mutex<CheckpointState>>,
    persist_lock: &Arc<Mutex<()>>,
    wal: &LocalCheckpointStore,
    metrics: &Arc<SharedMetrics>,
    control_plane: Option<&ControlPlaneClient>,
    chunk_sem: Arc<Semaphore>,
    last_snap_cp: Arc<Mutex<Instant>>,
    mut stop_rx: watch::Receiver<bool>,
    mark_streaming_on_finish: bool,
) -> Result<()> {
    let table_started = Instant::now();
    // Phase 2 dynamic snapshots (AddTables / ResnapshotTable, where `mark_streaming_on_finish == false`)
    // yield briefly when live incremental lag rises and persist checkpoints less frequently to reduce
    // `persist_lock` / Doris / MySQL contention with existing realtime tables.
    let is_dynamic_background = !mark_streaming_on_finish;
    let snap_cp_interval = Duration::from_secs(if is_dynamic_background { 15 } else { 5 });
    let key = CheckpointState::table_key(&meta.source_db, &meta.source_table);
    let split_override = adv
        .multi_table_key_columns
        .get(&key)
        .map(String::as_str);
    let custom_where = meta
        .override_cfg
        .as_ref()
        .and_then(|o| o.where_filter.as_deref());

    let (saved_plan, prior_total_chunks, prior_completed_len) = {
        let cp = checkpoint.lock().await;
        cp.tables
            .get(&key)
            .map(|t| (t.snapshot_plan.clone(), t.total_chunks, t.completed_chunks.len()))
            .unwrap_or((None, 0, 0))
    };

    // Capture source binlog low watermark BEFORE planning MIN/MAX / prefix_eq / sampled bounds
    // so any row inserted outside the planned bounds during planning is captured by incremental catchup.
    let low_wm = src_mysql.read_master_status().await.ok();
    let (chunks, est_rows, resolved_plan) = plan_mysql_chunks_with_options(
        src_mysql,
        &meta.source_schema,
        split_override,
        custom_where,
        adv.snapshot_chunk_size,
        saved_plan.as_ref(),
        adv.use_default_chunk_strategy,
    )
    .await?;
    let total_chunks = chunks.len();
    let (completed_set, need_persist_plan, drifted_cp_snap) = {
        let mut cp = checkpoint.lock().await;
        let (scols, spks) = table_schema_to_saved_cols(&meta.source_schema);
        let entry = cp.tables.entry(key.clone()).or_insert_with(|| TableCheckpointState {
            source_db: meta.source_db.clone(),
            source_table: meta.source_table.clone(),
            target_db: meta.target_db.clone(),
            target_table: meta.target_table.clone(),
            stage: TableStage::Snapshotting,
            total_chunks: total_chunks as u64,
            snapshot_plan: resolved_plan.clone(),
            snapshot_low_watermark: low_wm.clone(),
            snapshot_total_rows: est_rows,
            schema_version: 1,
            source_columns: scols.clone(),
            source_primary_keys: spks.clone(),
            ..Default::default()
        });
        if entry.source_columns.is_empty() {
            entry.source_columns = scols;
            entry.source_primary_keys = spks;
        }
        // Guard against chunk-boundary drift when resuming a legacy checkpoint without frozen bounds
        // or when a table's split PK changed between restarts: restart this table from chunk 0 instead
        // of silently skipping mismatched chunk indices and missing rows.
        let plan_drifted = match (&saved_plan, &resolved_plan) {
            (Some(old_b), Some(new_b)) => old_b != new_b,
            (Some(_), None) => true,
            (None, _) => {
                prior_completed_len > 0
                    && prior_total_chunks > 0
                    && total_chunks as u64 != prior_total_chunks
            }
        };
        if plan_drifted {
            warn!(
                "Snapshot chunk plan changed for {}.{} (prev_total={}, new_total={}); resetting table chunks to avoid data gaps",
                meta.source_db, meta.source_table, prior_total_chunks, total_chunks
            );
            entry.completed_chunks.clear();
            entry.snapshot_done_rows = 0;
            entry.snapshot_done_bytes = 0;
        }
        // Guard against stale counters carrying over when a fresh snapshot starts from chunk 0
        // (e.g. legacy checkpoint cleared `completed_chunks` before a crash/restart).
        if entry.completed_chunks.is_empty() && entry.snapshot_keyset_cursor.is_none() {
            entry.snapshot_done_rows = 0;
            entry.snapshot_done_bytes = 0;
        }
        let need_persist = resolved_plan.is_some() && saved_plan != resolved_plan;
        entry.stage = TableStage::Snapshotting;
        entry.total_chunks = total_chunks as u64;
        entry.snapshot_plan = resolved_plan.clone();
        entry.snapshot_total_rows = est_rows;
        if entry.snapshot_low_watermark.is_none() {
            entry.snapshot_low_watermark = low_wm;
        }
        let completed = entry.completed_chunks.clone();
        let drifted_snap = if plan_drifted { Some(cp.clone()) } else { None };
        (completed, need_persist || plan_drifted, drifted_snap)
    };
    if let Some(ref cp_snap) = drifted_cp_snap {
        metrics.reset_snapshot_session(cp_snap);
    }
    if need_persist_plan {
        persist_checkpoint_locked(checkpoint, persist_lock, wal, control_plane).await?;
    }
    {
        let cp = checkpoint.lock().await;
        let init_rows = cp.tables.get(&key).map(|t| t.snapshot_done_rows).unwrap_or(0);
        metrics.mark_table_started(&key, completed_set.len(), init_rows);
    }

    let read_cols: Vec<String> = meta
        .source_schema
        .columns
        .iter()
        .map(|c| c.name.clone())
        .collect();
    let excl: Vec<String> = meta
        .override_cfg
        .as_ref()
        .map(|o| o.excluded_columns.clone())
        .unwrap_or_default();
    let table_rows_done = Arc::new(AtomicU64::new(0));
    let chunks_done = Arc::new(AtomicU64::new(completed_set.len() as u64));
    let chunk_failed = Arc::new(AtomicBool::new(false));

    // Resumable keyset-paginated snapshot for non-integer / composite primary key tables
    // (VARCHAR/UUID/composite PK) so frequent rolling restarts resume from the exact PK cursor
    // instead of restarting from 0% and pinning global binlog forever.
    let use_keyset_resume = chunks.len() == 1
        && !chunks[0].is_numeric_range
        && !chunks[0].is_null_only
        && !completed_set.contains(&0);
    if use_keyset_resume {
        if let Some(pk_cols) = eligible_keyset_pk_columns(&meta.source_schema) {
            let _permit = tokio::select! {
                biased;
                _ = stop_rx.changed() => {
                    metrics.mark_table_finished(&key);
                    return Ok(());
                }
                res = chunk_sem.clone().acquire_owned() => res?,
            };
            if *stop_rx.borrow() {
                metrics.mark_table_finished(&key);
                return Ok(());
            }
            let initial_cursor = {
                let mut cp = checkpoint.lock().await;
                if let Some(t) = cp.tables.get_mut(&key) {
                    if t.snapshot_keyset_columns == pk_cols {
                        t.snapshot_keyset_cursor.clone()
                    } else {
                        t.snapshot_keyset_columns = pk_cols.clone();
                        t.snapshot_keyset_cursor = None;
                        t.snapshot_done_rows = 0;
                        None
                    }
                } else {
                    None
                }
            };
            info!(
                "Snapshot {}.{} using resumable keyset pagination on PK {:?} (resumed_cursor={})",
                meta.source_db,
                meta.source_table,
                pk_cols,
                initial_cursor.is_some()
            );

            let group_commit_on = adv
                .doris_stream_load_props
                .get("group_commit")
                .map(|v| {
                    let s = v.trim();
                    !s.is_empty() && !s.eq_ignore_ascii_case("off_mode")
                })
                .unwrap_or(false);
            let atomic_doris_page = matches!(sink, RealtimeSinkClient::Doris { .. })
                && (!meta.target_is_unique || config.target.write_mode == WriteMode::Append)
                && !group_commit_on;
            let atomic_mysql_page = matches!(sink, RealtimeSinkClient::Mysql(_))
                && config.target.write_mode == WriteMode::Append;
            let raw_fetch_size = if adv.fetch_size != 10_000 {
                adv.fetch_size.clamp(100, 50_000)
            } else {
                config.source.snapshot_fetch_size.clamp(500, 50_000)
            };
            let page_size = compute_effective_page_limit(raw_fetch_size, chunks[0].avg_row_bytes);
            let page_seq = Arc::new(AtomicU64::new(0));
            let src_ds_id_ks = src_mysql.ds().id;

            let ks_res = read_mysql_table_keyset_pages(
                src_mysql,
                &meta.source_schema,
                &read_cols,
                &pk_cols,
                custom_where,
                initial_cursor,
                page_size,
                |batch, next_cursor| {
                    let sink_b = sink.clone();
                    let meta_b = meta.clone();
                    let cfg_b = config.clone();
                    let adv_b = adv.clone();
                    let excl_b = excl.clone();
                    let metrics_b = metrics.clone();
                    let api_b = control_plane.cloned();
                    let stop_b = stop_rx.clone();
                    let cp_b = checkpoint.clone();
                    let pl_b = persist_lock.clone();
                    let wal_b = wal.clone();
                    let last_cp_b = last_snap_cp.clone();
                    let key_b = key.clone();
                    let table_rows_b = table_rows_done.clone();
                    let page_seq_b = page_seq.clone();
                    async move {
                        if *stop_b.borrow() {
                            return Err(anyhow!("STOP_SIGNAL"));
                        }
                        if is_dynamic_background {
                            let mut stop_yield = stop_b.clone();
                            maybe_yield_for_incremental_lag(&metrics_b, &mut stop_yield).await?;
                        }
                        ensure_lease_valid(api_b.as_ref())?;
                        let count = batch.len() as u64;
                        metrics_b.rows_read.fetch_add(count, Ordering::Relaxed);
                        let mut events = Vec::with_capacity(batch.len());
                        let now_ms = Utc::now().timestamp_millis();
                        let apply_mappings = !meta_b.effective_field_mappings.is_empty();
                        let biz_dt = if apply_mappings {
                            current_biz_date_in_tz(&cfg_b.source.timezone)
                        } else {
                            String::new()
                        };
                        for row in batch {
                            let mapped_base = apply_realtime_exclusions_and_mappings(
                                row,
                                &meta_b.effective_field_mappings,
                                &excl_b,
                                &biz_dt,
                                false,
                                &cfg_b.source.timezone,
                            )?;
                            if let Some(target_row) = prepare_realtime_target_row_with_ds(
                                &mapped_base,
                                Some(src_ds_id_ks),
                                &meta_b.source_db,
                                &meta_b.source_table,
                                DmlOp::Insert,
                                now_ms,
                                cfg_b.target.case_strategy,
                                &[],
                                Some(&meta_b.target_schema),
                                adv_b.not_null_enforcer,
                                &cfg_b.target.system_metadata,
                                &cfg_b.source.timezone,
                            )? {
                                events.push((DmlOp::Insert, target_row));
                            }
                        }

                        let p_idx = page_seq_b.fetch_add(1, Ordering::Relaxed);
                        if atomic_mysql_page {
                            if let RealtimeSinkClient::Mysql(ref mc) = sink_b {
                                let rows_only: Vec<RowRecord> =
                                    events.into_iter().map(|(_, r)| r).collect();
                                let approx_bytes: u64 =
                                    rows_only.iter().map(|r| estimate_row_bytes(r) as u64).sum();
                                let mut writer = rustcdc_connector_mysql::MysqlStreamingTxnWriter::begin(
                                    mc,
                                    &meta_b.target_db,
                                    &meta_b.target_table,
                                    &meta_b.target_schema.primary_keys,
                                    cfg_b.target.write_mode,
                                    Some(&meta_b.target_schema),
                                )
                                .await?;
                                match writer.write_rows(&rows_only).await {
                                    Ok(w) => {
                                        if let Err(le) = ensure_lease_valid(api_b.as_ref()) {
                                            writer.rollback().await;
                                            return Err(le);
                                        }
                                        writer.commit().await?;
                                        metrics_b.rows_written.fetch_add(w, Ordering::Relaxed);
                                        metrics_b.bytes_written.fetch_add(approx_bytes, Ordering::Relaxed);
                                        table_rows_b.fetch_add(w, Ordering::Relaxed);
                                    }
                                    Err(e) => {
                                        writer.rollback().await;
                                        return Err(e);
                                    }
                                }
                            }
                        } else if atomic_doris_page {
                            let txns = write_events_to_target_ex(
                                task_id,
                                run_id,
                                fencing_token,
                                &sink_b,
                                &meta_b,
                                &events,
                                &cfg_b,
                                &metrics_b,
                                api_b.as_ref(),
                                true,
                                None,
                                Some(p_idx),
                            )
                            .await?;
                            if let RealtimeSinkClient::Doris { ref loader, .. } = sink_b {
                                if let Err(le) = ensure_lease_valid(api_b.as_ref()) {
                                    for (tid, lbl) in &txns {
                                        finish_doris_2pc_abort_one(
                                            loader,
                                            &meta_b.target_db,
                                            &meta_b.target_table,
                                            *tid,
                                            lbl,
                                        )
                                        .await;
                                    }
                                    return Err(le);
                                }
                                // Persist page snapshot 2PC txns WITH next_cursor & row count to isolated
                                // `snapshot_pending_2pc_txns` BEFORE committing so crash recovery promotes
                                // the keyset cursor atomically after commit and never duplicates a page.
                                let wal_entries: Vec<Pending2PcTxn> = txns
                                    .iter()
                                    .map(|(tid, lbl)| Pending2PcTxn {
                                        target_db: meta_b.target_db.clone(),
                                        target_table: meta_b.target_table.clone(),
                                        txn_id: *tid,
                                        label: lbl.clone(),
                                        source_key: Some(key_b.clone()),
                                        snapshot_chunk_id: None,
                                        snapshot_next_cursor: Some(next_cursor.clone()),
                                        snapshot_rows: Some(count),
                                    })
                                    .collect();
                                {
                                    let mut cp = cp_b.lock().await;
                                    for w in &wal_entries {
                                        if !cp.snapshot_pending_2pc_txns.iter().any(|p| {
                                            p.target_db == w.target_db
                                                && p.txn_id == w.txn_id
                                                && p.label == w.label
                                        }) {
                                            cp.snapshot_pending_2pc_txns.push(w.clone());
                                        }
                                    }
                                }
                                if let Err(pe) = persist_checkpoint_strict(
                                    &cp_b,
                                    &pl_b,
                                    &wal_b,
                                    api_b.as_ref(),
                                )
                                .await
                                {
                                    let mut failed_aborts: Vec<Pending2PcTxn> = Vec::new();
                                    for w in &wal_entries {
                                        if finish_doris_2pc_abort_one_checked(
                                            loader,
                                            &w.target_db,
                                            &w.target_table,
                                            w.txn_id,
                                            &w.label,
                                        )
                                        .await
                                        .is_err()
                                        {
                                            failed_aborts.push(w.clone());
                                        }
                                    }
                                    {
                                        let mut cp = cp_b.lock().await;
                                        for w in &wal_entries {
                                            if let Some(idx) = cp
                                                .snapshot_pending_2pc_txns
                                                .iter()
                                                .position(|p| {
                                                    p.target_db == w.target_db
                                                        && p.txn_id == w.txn_id
                                                        && p.label == w.label
                                                })
                                            {
                                                cp.snapshot_pending_2pc_txns.remove(idx);
                                            }
                                        }
                                        for fa in failed_aborts {
                                            if !cp.pending_2pc_abort_txns.iter().any(|p| {
                                                p.target_db == fa.target_db
                                                    && p.txn_id == fa.txn_id
                                                    && p.label == fa.label
                                            }) {
                                                cp.pending_2pc_abort_txns.push(fa);
                                            }
                                        }
                                    }
                                    let _ = persist_checkpoint_locked(
                                        &cp_b,
                                        &pl_b,
                                        &wal_b,
                                        api_b.as_ref(),
                                    )
                                    .await;
                                    return Err(pe);
                                }
                                let dl = api_b.as_ref().map(|api| api.lease_remaining_secs().max(1));
                                for (tid, lbl) in &txns {
                                    finish_doris_2pc_commit_one(
                                        loader,
                                        &meta_b.target_db,
                                        &meta_b.target_table,
                                        *tid,
                                        lbl,
                                        dl,
                                    )
                                    .await?;
                                }
                                // All page 2PC txns committed: atomically clear WAL entries and advance cursor.
                                {
                                    let mut cp = cp_b.lock().await;
                                    for w in &wal_entries {
                                        if let Some(idx) = cp
                                            .snapshot_pending_2pc_txns
                                            .iter()
                                            .position(|p| {
                                                p.target_db == w.target_db
                                                    && p.txn_id == w.txn_id
                                                    && p.label == w.label
                                            })
                                        {
                                            cp.snapshot_pending_2pc_txns.remove(idx);
                                        }
                                    }
                                    if let Some(t) = cp.tables.get_mut(&key_b) {
                                        t.snapshot_keyset_cursor = Some(next_cursor);
                                        t.snapshot_done_rows =
                                            t.snapshot_done_rows.saturating_add(count);
                                    }
                                }
                                persist_checkpoint_strict(
                                    &cp_b,
                                    &pl_b,
                                    &wal_b,
                                    api_b.as_ref(),
                                )
                                .await?;
                                table_rows_b.fetch_add(count, Ordering::Relaxed);
                                return Ok(());
                            }
                            table_rows_b.fetch_add(count, Ordering::Relaxed);
                        } else {
                            write_events_to_target(
                                task_id,
                                run_id,
                                fencing_token,
                                &sink_b,
                                &meta_b,
                                &events,
                                &cfg_b,
                                &metrics_b,
                                api_b.as_ref(),
                                false,
                                None,
                            )
                            .await?;
                            table_rows_b.fetch_add(count, Ordering::Relaxed);
                        }

                        {
                            let mut cp = cp_b.lock().await;
                            if let Some(t) = cp.tables.get_mut(&key_b) {
                                t.snapshot_keyset_cursor = Some(next_cursor);
                                t.snapshot_done_rows = t.snapshot_done_rows.saturating_add(count);
                            }
                        }
                        let should_persist = atomic_mysql_page
                            || atomic_doris_page
                            || {
                                let mut last = last_cp_b.lock().await;
                                if last.elapsed() >= snap_cp_interval {
                                    *last = Instant::now();
                                    true
                                } else {
                                    false
                                }
                            };
                        if should_persist {
                            persist_checkpoint_locked(&cp_b, &pl_b, &wal_b, api_b.as_ref()).await?;
                        }
                        Ok(())
                    }
                },
            )
            .await;

            match ks_res {
                Ok(_) => {
                    let mut cp = checkpoint.lock().await;
                    if let Some(t) = cp.tables.get_mut(&key) {
                        if !t.completed_chunks.contains(&0) {
                            t.completed_chunks.push(0);
                        }
                        t.snapshot_keyset_cursor = None;
                        t.snapshot_keyset_columns.clear();
                    }
                }
                Err(e) if format!("{:#}", e).contains("STOP_SIGNAL") || *stop_rx.borrow() => {
                    metrics.mark_table_finished(&key);
                    let _ = persist_checkpoint_locked(checkpoint, persist_lock, wal, control_plane).await;
                    return Ok(());
                }
                Err(e) => {
                    metrics.mark_table_finished(&key);
                    return Err(e.context(format!(
                        "Keyset snapshot failed for {}.{} -> {}.{}",
                        meta.source_db, meta.source_table, meta.target_db, meta.target_table
                    )));
                }
            }
            // Fall through to standard post-snapshot watermark + Streaming transition below
        }
    }

    let mut join_set = tokio::task::JoinSet::new();
    let skip_chunk_loop = {
        let cp = checkpoint.lock().await;
        cp.tables
            .get(&key)
            .is_some_and(|t| t.completed_chunks.contains(&0))
            && chunks.len() == 1
            && !chunks[0].is_numeric_range
            && !chunks[0].is_null_only
    };
    if !skip_chunk_loop {
        let raw_fetch = if adv.fetch_size != 10_000 {
            adv.fetch_size.clamp(100, 50_000)
        } else {
            config.source.snapshot_fetch_size.clamp(500, 50_000)
        };
        if let Some(first_num_chunk) = chunks.iter().find(|c| c.is_numeric_range && !c.is_null_only)
        {
            let eff_fetch =
                compute_effective_page_limit(raw_fetch, first_num_chunk.avg_row_bytes);
            if let Some(pk_cols) =
                intra_chunk_pk_pagination_columns(&meta.source_schema, first_num_chunk, &read_cols)
            {
                let pk_names: Vec<&str> = pk_cols.iter().map(|(n, _)| n.as_str()).collect();
                info!(
                    "Snapshot {}.{} intra-chunk PK pagination enabled: prefix={:?}, pk={:?}, fetch_size={} (avg_row_bytes={})",
                    meta.source_db,
                    meta.source_table,
                    first_num_chunk.prefix_eq,
                    pk_names,
                    eff_fetch,
                    first_num_chunk.avg_row_bytes
                );
            } else {
                info!(
                    "Snapshot {}.{} intra-chunk PK pagination bypassed (schema_pks={:?}, split_pk={:?}, has_where={})",
                    meta.source_db,
                    meta.source_table,
                    meta.source_schema.primary_keys,
                    first_num_chunk.pk_column,
                    first_num_chunk.custom_where.is_some()
                );
            }
        } else if let Some(first_ks_chunk) = chunks.iter().find(|c| c.is_keyset_range()) {
            let eff_fetch = compute_effective_page_limit(raw_fetch, first_ks_chunk.avg_row_bytes);
            info!(
                "Snapshot {}.{} parallel keyset-range chunks enabled: chunks={}, pk={:?}, fetch_size={} (avg_row_bytes={})",
                meta.source_db,
                meta.source_table,
                chunks.len(),
                first_ks_chunk.keyset_pk_columns,
                eff_fetch,
                first_ks_chunk.avg_row_bytes
            );
        }
    }
    for chunk in chunks {
        if skip_chunk_loop {
            break;
        }
        if *stop_rx.borrow() || chunk_failed.load(Ordering::Relaxed) {
            break;
        }
        if completed_set.contains(&chunk.chunk_id) {
            continue;
        }
        let permit = tokio::select! {
            biased;
            _ = stop_rx.changed() => break,
            res = chunk_sem.clone().acquire_owned() => res?,
        };
        if *stop_rx.borrow() || chunk_failed.load(Ordering::Relaxed) {
            break;
        }
        let src_c = src_mysql.clone();
        let src_c_ds_id = src_c.ds().id;
        let sink_c = sink.clone();
        let meta_c = meta.clone();
        let cfg_c = config.clone();
        let adv_c = adv.clone();
        let read_cols_c = read_cols.clone();
        let excl_c = excl.clone();
        let cp_c = checkpoint.clone();
        let pl_c = persist_lock.clone();
        let wal_c = wal.clone();
        let metrics_c = metrics.clone();
        let api_c = control_plane.cloned();
        let key_c = key.clone();
        let stop_c = stop_rx.clone();
        let failed_c = chunk_failed.clone();
        let table_rows_c = table_rows_done.clone();
        let chunks_done_c = chunks_done.clone();
        let last_cp_c = last_snap_cp.clone();

        join_set.spawn(async move {
            let _permit = permit;
            let chunk_id = chunk.chunk_id;
            // For non-idempotent MySQL Append targets, stream all batches of this chunk directly
            // into ONE open MySQL transaction (`MysqlStreamingTxnWriter`) so mid-chunk failures roll
            // back cleanly without buffering the entire chunk in worker RAM (P0-5 / OOM guard).
            let atomic_mysql_chunk = matches!(sink_c, RealtimeSinkClient::Mysql(_))
                && cfg_c.target.write_mode == WriteMode::Append;
            // For non-idempotent Doris Append / DUPLICATE KEY targets (without group_commit),
            // precommit every Stream Load batch of this chunk using 2PC and commit ONLY when the
            // entire chunk finishes cleanly, aborting all precommitted txns on stop/error so
            // interrupted chunks never leave duplicate partial rows on restart.
            let group_commit_on = adv_c
                .doris_stream_load_props
                .get("group_commit")
                .map(|v| {
                    let s = v.trim();
                    !s.is_empty() && !s.eq_ignore_ascii_case("off_mode")
                })
                .unwrap_or(false);
            let atomic_doris_chunk = matches!(sink_c, RealtimeSinkClient::Doris { .. })
                && (!meta_c.target_is_unique || cfg_c.target.write_mode == WriteMode::Append)
                && !group_commit_on;
            let doris_chunk_txns: Arc<Mutex<Vec<(i64, String)>>> = Arc::new(Mutex::new(Vec::new()));
            let doris_chunk_txns_cb = doris_chunk_txns.clone();
            // Honor explicit per-query snapshot fetch size (`source.snapshot_fetch_size`, default 10,000)
            // so intra-chunk `ORDER BY pk ASC LIMIT N` pages stay bounded and never trigger MySQL slow queries.
            let batch_limit = if adv_c.fetch_size != 10_000 {
                adv_c.fetch_size.clamp(100, 50_000)
            } else {
                cfg_c.source.snapshot_fetch_size.clamp(500, 50_000)
            };
            let chunk_written = Arc::new(AtomicU64::new(0));
            let chunk_written_cb = chunk_written.clone();
            let txn_writer: Arc<Mutex<Option<rustcdc_connector_mysql::MysqlStreamingTxnWriter>>> =
                if atomic_mysql_chunk {
                    if let RealtimeSinkClient::Mysql(ref mc) = sink_c {
                        match rustcdc_connector_mysql::MysqlStreamingTxnWriter::begin(
                            mc,
                            &meta_c.target_db,
                            &meta_c.target_table,
                            &meta_c.target_schema.primary_keys,
                            cfg_c.target.write_mode,
                            Some(&meta_c.target_schema),
                        )
                        .await
                        {
                            Ok(w) => Arc::new(Mutex::new(Some(w))),
                            Err(e) => {
                                failed_c.store(true, Ordering::Relaxed);
                                return Err(e);
                            }
                        }
                    } else {
                        Arc::new(Mutex::new(None))
                    }
                } else {
                    Arc::new(Mutex::new(None))
                };
            let txn_writer_cb = txn_writer.clone();
            let chunk_res = read_mysql_chunk_in_batches(
                &src_c,
                &meta_c.source_schema,
                &read_cols_c,
                &chunk,
                batch_limit,
                |batch| {
                    let sink_b = sink_c.clone();
                    let meta_b = meta_c.clone();
                    let cfg_b = cfg_c.clone();
                    let adv_b = adv_c.clone();
                    let excl_b = excl_c.clone();
                    let metrics_b = metrics_c.clone();
                    let api_b = api_c.clone();
                    let stop_b = stop_c.clone();
                    let failed_b = failed_c.clone();
                    let table_rows_b = table_rows_c.clone();
                    let chunk_written_b = chunk_written_cb.clone();
                    let txn_writer_b = txn_writer_cb.clone();
                    let doris_txns_b = doris_chunk_txns_cb.clone();
                    async move {
                        if *stop_b.borrow() || failed_b.load(Ordering::Relaxed) {
                            return Err(anyhow!("STOP_SIGNAL"));
                        }
                        if is_dynamic_background {
                            let mut stop_yield = stop_b.clone();
                            maybe_yield_for_incremental_lag(&metrics_b, &mut stop_yield).await?;
                        }
                        ensure_lease_valid(api_b.as_ref())?;
                        let count = batch.len() as u64;
                        metrics_b.rows_read.fetch_add(count, Ordering::Relaxed);
                        let mut events = Vec::with_capacity(batch.len());
                        let now_ms = Utc::now().timestamp_millis();
                        let apply_mappings = !meta_b.effective_field_mappings.is_empty();
                        let biz_dt = if apply_mappings {
                            current_biz_date_in_tz(&cfg_b.source.timezone)
                        } else {
                            String::new()
                        };
                        for row in batch {
                            let mapped_base = apply_realtime_exclusions_and_mappings(
                                row,
                                &meta_b.effective_field_mappings,
                                &excl_b,
                                &biz_dt,
                                false,
                                &cfg_b.source.timezone,
                            )?;
                            if let Some(target_row) = prepare_realtime_target_row_with_ds(
                                &mapped_base,
                                Some(src_c_ds_id),
                                &meta_b.source_db,
                                &meta_b.source_table,
                                DmlOp::Insert,
                                now_ms,
                                cfg_b.target.case_strategy,
                                &[],
                                Some(&meta_b.target_schema),
                                adv_b.not_null_enforcer,
                                &cfg_b.target.system_metadata,
                                &cfg_b.source.timezone,
                            )? {
                                events.push((DmlOp::Insert, target_row));
                            }
                        }
                        if atomic_mysql_chunk {
                            let rows_only: Vec<RowRecord> =
                                events.into_iter().map(|(_, r)| r).collect();
                            let approx_bytes: u64 =
                                rows_only.iter().map(|r| estimate_row_bytes(r) as u64).sum();
                            if let Some(limiter) = &metrics_b.rate_limiter {
                                let mut stop_lim = stop_b.clone();
                                if !limiter
                                    .acquire_cancellable(
                                        rows_only.len(),
                                        approx_bytes as usize,
                                        &mut stop_lim,
                                    )
                                    .await
                                {
                                    return Err(anyhow!("STOP_SIGNAL"));
                                }
                            }
                            let mut wg = txn_writer_b.lock().await;
                            if let Some(writer) = wg.as_mut() {
                                let w = writer.write_rows(&rows_only).await?;
                                metrics_b.rows_written.fetch_add(w, Ordering::Relaxed);
                                metrics_b.bytes_written.fetch_add(approx_bytes, Ordering::Relaxed);
                                table_rows_b.fetch_add(w, Ordering::Relaxed);
                                chunk_written_b.fetch_add(w, Ordering::Relaxed);
                            }
                        } else {
                            let txns = write_events_to_target_ex(
                                task_id,
                                run_id,
                                fencing_token,
                                &sink_b,
                                &meta_b,
                                &events,
                                &cfg_b,
                                &metrics_b,
                                api_b.as_ref(),
                                atomic_doris_chunk,
                                None,
                                if atomic_doris_chunk {
                                    Some(chunk_id)
                                } else {
                                    None
                                },
                            )
                            .await?;
                            if atomic_doris_chunk && !txns.is_empty() {
                                doris_txns_b.lock().await.extend(txns);
                            }
                            table_rows_b.fetch_add(count, Ordering::Relaxed);
                            chunk_written_b.fetch_add(count, Ordering::Relaxed);
                        }
                        Ok(())
                    }
                },
            )
            .await;

            let chunk_res = match chunk_res {
                Ok(n) if atomic_mysql_chunk => {
                    let w_opt = txn_writer.lock().await.take();
                    if let Some(writer) = w_opt {
                        match ensure_lease_valid(api_c.as_ref()) {
                            Ok(()) => writer.commit().await.map(|_| n),
                            Err(le) => {
                                writer.rollback().await;
                                Err(le)
                            }
                        }
                    } else {
                        Ok(n)
                    }
                }
                Err(e) if atomic_mysql_chunk => {
                    if let Some(writer) = txn_writer.lock().await.take() {
                        writer.rollback().await;
                    }
                    Err(e)
                }
                Ok(n) if atomic_doris_chunk => {
                    let pending = std::mem::take(&mut *doris_chunk_txns.lock().await);
                    if let RealtimeSinkClient::Doris { ref loader, .. } = sink_c {
                        if pending.is_empty() {
                            Ok(n)
                        } else if *stop_c.borrow() || failed_c.load(Ordering::Relaxed) {
                            for (tid, lbl) in &pending {
                                finish_doris_2pc_abort_one(
                                    loader,
                                    &meta_c.target_db,
                                    &meta_c.target_table,
                                    *tid,
                                    lbl,
                                )
                                .await;
                            }
                            Err(anyhow!("STOP_SIGNAL"))
                        } else if let Err(le) = ensure_lease_valid(api_c.as_ref()) {
                            for (tid, lbl) in &pending {
                                finish_doris_2pc_abort_one(
                                    loader,
                                    &meta_c.target_db,
                                    &meta_c.target_table,
                                    *tid,
                                    lbl,
                                )
                                .await;
                            }
                            Err(le)
                        } else {
                            // Persist chunk snapshot 2PC txns WITH chunk_id & written row count to isolated
                            // `snapshot_pending_2pc_txns` BEFORE committing so crash recovery marks the
                            // chunk completed atomically after commit and never replays duplicate rows.
                            let written_in_chunk_now = chunk_written.load(Ordering::Relaxed);
                            let wal_entries: Vec<Pending2PcTxn> = pending
                                .iter()
                                .map(|(tid, lbl)| Pending2PcTxn {
                                    target_db: meta_c.target_db.clone(),
                                    target_table: meta_c.target_table.clone(),
                                    txn_id: *tid,
                                    label: lbl.clone(),
                                    source_key: Some(key_c.clone()),
                                    snapshot_chunk_id: Some(chunk_id),
                                    snapshot_next_cursor: None,
                                    snapshot_rows: Some(written_in_chunk_now),
                                })
                                .collect();
                            {
                                let mut cp = cp_c.lock().await;
                                for w in &wal_entries {
                                    if !cp.snapshot_pending_2pc_txns.iter().any(|p| {
                                        p.target_db == w.target_db
                                            && p.txn_id == w.txn_id
                                            && p.label == w.label
                                    }) {
                                        cp.snapshot_pending_2pc_txns.push(w.clone());
                                    }
                                }
                            }
                            if let Err(pe) = persist_checkpoint_strict(
                                &cp_c,
                                &pl_c,
                                &wal_c,
                                api_c.as_ref(),
                            )
                            .await
                            {
                                let mut failed_aborts: Vec<Pending2PcTxn> = Vec::new();
                                for w in &wal_entries {
                                    if finish_doris_2pc_abort_one_checked(
                                        loader,
                                        &w.target_db,
                                        &w.target_table,
                                        w.txn_id,
                                        &w.label,
                                    )
                                    .await
                                    .is_err()
                                    {
                                        failed_aborts.push(w.clone());
                                    }
                                }
                                {
                                    let mut cp = cp_c.lock().await;
                                    for w in &wal_entries {
                                        if let Some(idx) = cp
                                            .snapshot_pending_2pc_txns
                                            .iter()
                                            .position(|p| {
                                                p.target_db == w.target_db
                                                    && p.txn_id == w.txn_id
                                                    && p.label == w.label
                                            })
                                        {
                                            cp.snapshot_pending_2pc_txns.remove(idx);
                                        }
                                    }
                                    for fa in failed_aborts {
                                        if !cp.pending_2pc_abort_txns.iter().any(|p| {
                                            p.target_db == fa.target_db
                                                && p.txn_id == fa.txn_id
                                                && p.label == fa.label
                                        }) {
                                            cp.pending_2pc_abort_txns.push(fa);
                                        }
                                    }
                                }
                                let _ = persist_checkpoint_locked(
                                    &cp_c,
                                    &pl_c,
                                    &wal_c,
                                    api_c.as_ref(),
                                )
                                .await;
                                Err(pe)
                            } else {
                                let mut commit_err: Option<anyhow::Error> = None;
                                let deadline =
                                    api_c.as_ref().map(|api| api.lease_remaining_secs().max(1));
                                for (tid, lbl) in &pending {
                                    if let Err(ce) = finish_doris_2pc_commit_one(
                                        loader,
                                        &meta_c.target_db,
                                        &meta_c.target_table,
                                        *tid,
                                        lbl,
                                        deadline,
                                    )
                                    .await
                                    {
                                        commit_err = Some(ce);
                                        break;
                                    }
                                }
                                match commit_err {
                                    Some(ce) => Err(ce),
                                    None => {
                                        // All chunk 2PC txns committed: atomically clear WAL entries & mark chunk done.
                                        {
                                            let mut cp = cp_c.lock().await;
                                            for w in &wal_entries {
                                                if let Some(idx) = cp
                                                    .snapshot_pending_2pc_txns
                                                    .iter()
                                                    .position(|p| {
                                                        p.target_db == w.target_db
                                                            && p.txn_id == w.txn_id
                                                            && p.label == w.label
                                                    })
                                                {
                                                    cp.snapshot_pending_2pc_txns.remove(idx);
                                                }
                                            }
                                            if let Some(t) = cp.tables.get_mut(&key_c) {
                                                if !t.completed_chunks.contains(&chunk_id) {
                                                    t.completed_chunks.push(chunk_id);
                                                    t.snapshot_done_rows = t
                                                        .snapshot_done_rows
                                                        .saturating_add(written_in_chunk_now);
                                                }
                                            }
                                        }
                                        persist_checkpoint_strict(
                                            &cp_c,
                                            &pl_c,
                                            &wal_c,
                                            api_c.as_ref(),
                                        )
                                        .await?;
                                        Ok(n)
                                    }
                                }
                            }
                        }
                    } else {
                        Ok(n)
                    }
                }
                Err(e) if atomic_doris_chunk => {
                    let pending = std::mem::take(&mut *doris_chunk_txns.lock().await);
                    if let RealtimeSinkClient::Doris { ref loader, .. } = sink_c {
                        for (tid, lbl) in &pending {
                            finish_doris_2pc_abort_one(
                                loader,
                                &meta_c.target_db,
                                &meta_c.target_table,
                                *tid,
                                lbl,
                            )
                            .await;
                        }
                    }
                    Err(e)
                }
                other => other,
            };

            match chunk_res {
                Ok(_) => {
                    let done_c = chunks_done_c.fetch_add(1, Ordering::Relaxed) + 1;
                    let written_in_chunk = chunk_written.load(Ordering::Relaxed);
                    let should_persist = {
                        let mut last = last_cp_c.lock().await;
                        if last.elapsed() >= snap_cp_interval {
                            *last = Instant::now();
                            true
                        } else {
                            false
                        }
                    };
                    // Commit chunk rows atomically with completed_chunks so mid-chunk crash
                    // restarts never double-count snapshot_done_rows.
                    {
                        let mut cp = cp_c.lock().await;
                        if let Some(t) = cp.tables.get_mut(&key_c) {
                            if !t.completed_chunks.contains(&chunk_id) {
                                t.completed_chunks.push(chunk_id);
                                t.snapshot_done_rows =
                                    t.snapshot_done_rows.saturating_add(written_in_chunk);
                            }
                        }
                    }
                    if should_persist || atomic_mysql_chunk || atomic_doris_chunk {
                        if let Err(pe) =
                            persist_checkpoint_locked(&cp_c, &pl_c, &wal_c, api_c.as_ref()).await
                        {
                            failed_c.store(true, Ordering::Relaxed);
                            return Err(pe);
                        }
                    }
                    if total_chunks > 1
                        && (done_c.is_multiple_of(5) || done_c as usize == total_chunks)
                    {
                        let done_rows = table_rows_c.load(Ordering::Relaxed);
                        let secs = table_started.elapsed().as_secs_f64().max(0.001);
                        info!(
                            "Snapshot progress {}.{} chunks={}/{} rows={} ({:.0} rows/s, elapsed={:.1}s)",
                            meta_c.source_db,
                            meta_c.source_table,
                            done_c,
                            total_chunks,
                            done_rows,
                            done_rows as f64 / secs,
                            secs
                        );
                    }
                    Ok(())
                }
                Err(e) if format!("{:#}", e).contains("STOP_SIGNAL") => Ok(()),
                Err(e) => {
                    failed_c.store(true, Ordering::Relaxed);
                    Err(e.context(format!(
                        "Snapshot chunk {} failed for {}.{} -> {}.{}",
                        chunk_id,
                        meta_c.source_db,
                        meta_c.source_table,
                        meta_c.target_db,
                        meta_c.target_table
                    )))
                }
            }
        });
    }

    let mut first_chunk_err: Option<anyhow::Error> = None;
    let mut stop_aborted = false;
    let mut stop_grace_deadline: Option<Instant> = None;
    loop {
        let next_res = if stop_aborted {
            if let Some(dl) = stop_grace_deadline {
                let rem = dl.saturating_duration_since(Instant::now());
                if rem.is_zero() {
                    stop_grace_deadline = None;
                    join_set.abort_all();
                    join_set.join_next().await
                } else {
                    match tokio::time::timeout(rem, join_set.join_next()).await {
                        Ok(res) => res,
                        Err(_) => {
                            stop_grace_deadline = None;
                            join_set.abort_all();
                            join_set.join_next().await
                        }
                    }
                }
            } else {
                join_set.join_next().await
            }
        } else if *stop_rx.borrow() {
            stop_aborted = true;
            chunk_failed.store(true, Ordering::Relaxed);
            // Allow in-flight chunks up to 5s to observe stop_rx and cleanly rollback/abort 2PC txns
            stop_grace_deadline = Some(Instant::now() + Duration::from_secs(5));
            continue;
        } else {
            tokio::select! {
                biased;
                _ = stop_rx.changed() => {
                    if *stop_rx.borrow() {
                        stop_aborted = true;
                        chunk_failed.store(true, Ordering::Relaxed);
                        stop_grace_deadline = Some(Instant::now() + Duration::from_secs(5));
                    }
                    continue;
                }
                res = join_set.join_next() => res,
            }
        };
        let Some(res) = next_res else {
            break;
        };
        match res {
            Ok(Ok(())) => {}
            Ok(Err(e)) => {
                if first_chunk_err.is_none() {
                    first_chunk_err = Some(e);
                    chunk_failed.store(true, Ordering::Relaxed);
                    stop_aborted = true;
                    join_set.abort_all();
                }
            }
            Err(je) if je.is_cancelled() => {}
            Err(je) => {
                if first_chunk_err.is_none() {
                    first_chunk_err = Some(anyhow!("snapshot chunk task join error: {}", je));
                    chunk_failed.store(true, Ordering::Relaxed);
                    stop_aborted = true;
                    join_set.abort_all();
                }
            }
        }
    }
    if let Some(err) = first_chunk_err {
        metrics.mark_table_finished(&key);
        return Err(err);
    }

    if *stop_rx.borrow() {
        metrics.mark_table_finished(&key);
        let _ = persist_checkpoint_locked(checkpoint, persist_lock, wal, control_plane).await;
        return Ok(());
    }

    let high_wm = src_mysql.read_master_status().await.ok();
    let effective_low_wm = {
        let cp = checkpoint.lock().await;
        cp.tables
            .get(&key)
            .and_then(|t| t.snapshot_low_watermark.clone())
    };
    let effective_append = is_table_effective_append(
        config.target.engine_type,
        config.target.write_mode,
        meta.target_is_unique,
    );
    let append_committed_pos = if mark_streaming_on_finish {
        let allow_non_idemp = allow_non_idempotent_append_snapshot(config);
        let pos = resolve_append_snapshot_committed_pos(
            effective_append,
            allow_non_idemp,
            effective_low_wm.as_ref(),
            high_wm.as_ref(),
            &key,
        )?;
        if effective_append && allow_non_idemp && effective_low_wm != high_wm {
            warn!(
                "Non-idempotent Append/DUPLICATE snapshot for {} completed while source binlog advanced (allow-non-idempotent-append-snapshot=true); pinning committed_pos to low_wm to minimize overlap duplicates",
                key
            );
        }
        pos
    } else {
        None
    };

    let done_rows = table_rows_done.load(Ordering::Relaxed);
    let secs = table_started.elapsed().as_secs_f64().max(0.001);
    metrics.mark_table_finished(&key);
    {
        let mut cp = checkpoint.lock().await;
        if let Some(t) = cp.tables.get_mut(&key) {
            if mark_streaming_on_finish {
                t.stage = TableStage::Streaming;
                // Free per-chunk checkpoint vector and frozen plan ONLY once promoted to Streaming
                // so a crash/restart during dynamic catch-up never re-scans all chunks from chunk 0.
                t.completed_chunks.clear();
                t.completed_chunks.shrink_to_fit();
                t.total_chunks = 0;
                t.snapshot_plan = None;
                if t.snapshot_done_rows > t.snapshot_total_rows {
                    t.snapshot_total_rows = t.snapshot_done_rows;
                }
                if t.snapshot_total_bytes > 0 {
                    t.snapshot_done_bytes = t.snapshot_total_bytes;
                }
            }
            if let Some(cpos) = append_committed_pos {
                t.committed_pos = Some(cpos);
            }
            t.snapshot_high_watermark = high_wm;
        }
    }
    // Always persist final chunk completions before returning (including dynamic snapshots
    // entering Pass 1 catch-up) so a crash during catch-up never re-scans trailing chunks.
    persist_checkpoint_locked(checkpoint, persist_lock, wal, control_plane).await?;
    release_unused_heap_to_os();
    info!(
        "Lock-free snapshot complete for {}.{} -> {}.{} (rows={}, elapsed={:.2}s, {:.0} rows/s), transitioning to streaming",
        meta.source_db,
        meta.source_table,
        meta.target_db,
        meta.target_table,
        done_rows,
        secs,
        done_rows as f64 / secs
    );
    if let Some(api) = control_plane {
        api.report_log_line(
            task_id,
            run_id,
            fencing_token,
            "INFO",
            format!(
                "表快照完成: {}.{} -> {}.{} ({} 行, {:.2}s)",
                meta.source_db, meta.source_table, meta.target_db, meta.target_table, done_rows, secs
            ),
        )
        .await;
    }
    Ok(())
}

