use super::*;

/// Cached per-table runtime metadata in the generic realtime pipeline.
pub(super) type GenericTargetEntry = (
    String,
    ResourceId,
    ResourceId,
    TableSchema,
    Option<RowFilterExpr>,
    Vec<String>,
    Vec<rustcdc_protocol::FieldMappingItem>,
);

/// Applies a successfully executed (or idempotently confirmed) online DDL to the in-memory
/// `target_schemas` map and persisted `CheckpointState` table map so subsequent DML events on
/// renamed/evolved tables resolve cleanly instead of failing with `FATAL_POLICY_ERROR`.
#[allow(clippy::too_many_arguments)]
pub(super) fn apply_generic_ddl_to_caches(
    target_schemas: &mut HashMap<String, GenericTargetEntry>,
    cp: &mut CheckpointState,
    old_lookup_key: &str,
    old_cp_key: &str,
    kind: &DdlEventKind,
    new_source_table: Option<&(String, String)>,
    new_tgt_res: &ResourceId,
    fresh_tgt_schema: Option<TableSchema>,
) {
    match kind {
        DdlEventKind::DropTable => {
            target_schemas.remove(old_lookup_key);
            cp.tables.remove(old_cp_key);
        }
        DdlEventKind::RenameTable => {
            if let Some((new_sdb, new_stbl)) = new_source_table {
                let new_lookup_key = generic_table_lookup_key(new_sdb, new_stbl);
                let new_cp_key = CheckpointState::table_key(new_sdb, new_stbl);
                if let Some(mut entry) = target_schemas.remove(old_lookup_key) {
                    entry.0 = new_cp_key.clone();
                    entry.1 = ResourceId::new(new_sdb, new_stbl);
                    entry.2 = new_tgt_res.clone();
                    if let Some(ts) = fresh_tgt_schema {
                        entry.3 = ts;
                    }
                    target_schemas.insert(new_lookup_key, entry);
                }
                if let Some(mut tcp) = cp.tables.remove(old_cp_key) {
                    tcp.source_db = new_sdb.clone();
                    tcp.source_table = new_stbl.clone();
                    tcp.target_db = new_tgt_res.namespace.clone();
                    tcp.target_table = new_tgt_res.name.clone();
                    cp.tables.insert(new_cp_key, tcp);
                }
            } else if let Some(entry) = target_schemas.get_mut(old_lookup_key) {
                entry.2 = new_tgt_res.clone();
                if let Some(ts) = fresh_tgt_schema {
                    entry.3 = ts;
                }
            }
        }
        _ => {
            if let Some(entry) = target_schemas.get_mut(old_lookup_key) {
                entry.2 = new_tgt_res.clone();
                if let Some(ts) = fresh_tgt_schema {
                    if *kind == DdlEventKind::DropColumn && !entry.6.is_empty() {
                        entry.6.retain(|m| {
                            let tc = m.target_column.trim();
                            tc.is_empty() || ts.column(tc).is_some()
                        });
                    }
                    entry.3 = ts;
                }
            }
        }
    }
}

/// Generic Trait-based realtime streaming pipeline supporting any `StreamingSource`
/// (Kafka/CKafka, Elasticsearch incremental, PostgreSQL, MongoDB Change Streams) into any `BatchSink`.
#[allow(clippy::too_many_arguments)]
pub async fn run_generic_realtime_pipeline(
    task_id: i64,
    run_id: i64,
    fencing_token: i64,
    wal_dir: &str,
    source_ds: &DataSourceSpec,
    target_ds: &DataSourceSpec,
    config: &RealtimeTaskConfig,
    initial_checkpoint: Option<CheckpointState>,
    control_plane: Option<&ControlPlaneClient>,
    dynamic_rx: mpsc::Receiver<crate::realtime::DynamicTableCommand>,
    stop_rx: watch::Receiver<bool>,
) -> Result<()> {
    // Generic realtime pipelines do not support runtime dynamic add-table commands; drop immediately
    // so the worker command watcher never stalls waiting on DynamicCommandAck::wait().
    drop(dynamic_rx);

    let adv_src = EffectiveAdvancedParams::from_maps(&[
        &config.source.advanced_params,
        &config.runtime.advanced_params,
    ]);
    let adv_tgt = EffectiveAdvancedParams::from_maps(&[
        &config.target.advanced_params,
        &config.runtime.advanced_params,
    ]);

    // Unified stop channel & fencing reason created BEFORE init heartbeat so 409 FencingRejected
    // or local lease expiration during discovery/DDL immediately aborts before any CREATE TABLE (ENG-P1-11).
    let (internal_stop_tx, internal_stop_rx) = watch::channel(*stop_rx.borrow());
    let fencing_abort_reason: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
    let stop_bridge = {
        let mut ext_rx = stop_rx.clone();
        let tx = internal_stop_tx.clone();
        tokio::spawn(async move {
            loop {
                if *ext_rx.borrow() {
                    let _ = tx.send(true);
                    break;
                }
                if ext_rx.changed().await.is_err() {
                    break;
                }
            }
        })
    };
    struct AbortOnDrop(Option<tokio::task::JoinHandle<()>>);
    impl Drop for AbortOnDrop {
        fn drop(&mut self) {
            if let Some(h) = self.0.take() {
                h.abort();
            }
        }
    }
    let _stop_bridge_guard = AbortOnDrop(Some(stop_bridge));

    // Renew lease during potentially slow multi-table schema discovery / CREATE TABLE initialization.
    let init_hb_handle = control_plane.cloned().map(|api_init| {
        let stop_init = internal_stop_rx.clone();
        let stop_tx_init = internal_stop_tx.clone();
        let fencing_init = fencing_abort_reason.clone();
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_secs(10));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                ticker.tick().await;
                if *stop_init.borrow() {
                    break;
                }
                match api_init
                    .report_status(&TaskStatusReport {
                        task_id,
                        run_id,
                        fencing_token,
                        worker_pid: Some(std::process::id()),
                        status: "starting".to_string(),
                        rows_read: 0,
                        rows_written: 0,
                        bytes_written: 0,
                        dirty_rows: 0,
                        business_lag_ms: 0,
                        transport_lag_ms: 0,
                        backpressure_pct: 0.0,
                        rss_mb: 0.0,
                        error_summary: None,
                        table_statuses: Vec::new(),
                        telemetry: None,
                    })
                    .await
                {
                    Ok(()) => {}
                    Err(ControlPlaneError::FencingRejected(msg)) => {
                        error!(
                            "Generic realtime init heartbeat rejected by fencing task={} run={}: {}",
                            task_id, run_id, msg
                        );
                        *fencing_init.lock().await = Some(format!("FENCING_CONFLICT: {}", msg));
                        let _ = stop_tx_init.send(true);
                        break;
                    }
                    Err(e) => {
                        warn!(
                            "Generic realtime init heartbeat failed task={} run={}: {}",
                            task_id, run_id, e
                        );
                        if api_init.is_lease_expired() {
                            error!(
                                "Generic realtime init local lease expired task={} run={}; aborting initialization",
                                task_id, run_id
                            );
                            *fencing_init.lock().await = Some(api_init.local_lease_expired_message(
                                &format!("通用实时初始化心跳失败且本地租约已过期: {}", e),
                            ));
                            let _ = stop_tx_init.send(true);
                            break;
                        }
                    }
                }
            }
        })
    });
    let _init_hb_guard = AbortOnDrop(init_hb_handle);

    let reg = build_default_registry();
    let src_factory = reg.get(source_ds.engine_type)?;
    let tgt_factory = reg.get(target_ds.engine_type)?;

    let mut eff_source_ds = source_ds.clone();
    if eff_source_ds.engine_type == EngineType::Rustsql {
        let do_snapshot = config.source.read_mode == rustcdc_protocol::ReadMode::FullAndIncremental
            && config.source.startup_position.mode == rustcdc_protocol::StartupMode::Initial;
        eff_source_ds.extra_config.insert(
            "initial_snapshot".to_string(),
            serde_json::Value::Bool(do_snapshot),
        );
    }

    let src_catalog = src_factory.create_catalog(&eff_source_ds, &adv_src)?;
    let tgt_catalog = tgt_factory.create_catalog(target_ds, &adv_tgt)?;
    let src_stream = src_factory.create_streaming_source(&eff_source_ds, &adv_src)?;
    let tgt_sink = tgt_factory.create_batch_sink(target_ds, &adv_tgt)?;

    let scope_matcher = CompiledScopeMatcher::try_from_config(&config.source)
        .map_err(|e| anyhow!("invalid source scope regex: {}", e))?;

    let mut resources: Vec<ResourceId> = match config.source.scope_mode {
        TableScopeMode::SelectedTables => config
            .source
            .selected_tables
            .iter()
            .filter(|t| {
                t.data_source_id
                    .is_none_or(|ds_id| config.source.data_source_id <= 0 || ds_id == config.source.data_source_id)
            })
            .map(|t| ResourceId::new(&t.database, &t.table))
            .collect(),
        TableScopeMode::SelectedDatabases | TableScopeMode::AllDatabases => {
            let mut found = Vec::new();
            let namespaces = src_catalog.list_namespaces().await.map_err(|e| {
                anyhow!(
                    "获取源端命名空间列表失败 ({:?}): {:#}",
                    source_ds.engine_type,
                    e
                )
            })?;
            for ns in namespaces {
                if !scope_matcher.matches_database(&ns) {
                    continue;
                }
                let res_names = src_catalog.list_resources(&ns).await.map_err(|e| {
                    anyhow!(
                        "获取源端对象列表失败 ({:?} ns={}): {:#}",
                        source_ds.engine_type,
                        ns,
                        e
                    )
                })?;
                for res_name in res_names {
                    if scope_matcher.matches(&ns, &res_name) {
                        found.push(ResourceId::new(&ns, &res_name));
                    }
                }
            }
            found
        }
    };
    resources.sort_by(|a, b| a.namespace.cmp(&b.namespace).then_with(|| a.name.cmp(&b.name)));
    resources.dedup();
    if resources.is_empty() {
        return Err(anyhow!(
            "{} 未匹配到任何同步源对象 ({:?})",
            crate::realtime::FATAL_POLICY_PREFIX,
            source_ds.engine_type
        ));
    }

    // EXT-P0-2: Same-physical-instance self-loop detection BEFORE creating target tables or streaming
    // so PG->PG / Mongo->Mongo / ES->ES / Kafka->Kafka can NEVER write into their own monitored scope.
    if source_ds.engine_type == target_ds.engine_type {
        let same_instance = if is_same_physical_instance(source_ds, target_ds) {
            true
        } else {
            match (
                src_catalog.cluster_fingerprint().await,
                tgt_catalog.cluster_fingerprint().await,
            ) {
                (Ok(Some(sfp)), Ok(Some(tfp))) if !sfp.is_empty() && !tfp.is_empty() => {
                    sfp.eq_ignore_ascii_case(&tfp)
                }
                _ => false,
            }
        };
        if same_instance {
            let src_norm_set: HashSet<(String, String)> = resources
                .iter()
                .map(|r| normalize_generic_resource_key(source_ds, &r.namespace, &r.name))
                .collect();
            let same_pg_db = !matches!(
                source_ds.engine_type,
                EngineType::Postgres | EngineType::Kingbase
            ) || source_ds
                .database
                .trim()
                .eq_ignore_ascii_case(target_ds.database.trim());
            for res in &resources {
                let (tdb, ttbl) =
                    rustcdc_schema::resolve_target_names(&res.namespace, &res.name, &config.target);
                let tgt_norm = normalize_generic_resource_key(target_ds, &tdb, &ttbl);
                let hits_dynamic_scope = same_pg_db
                    && config.source.scope_mode != TableScopeMode::SelectedTables
                    && scope_matcher.matches(&tdb, &ttbl);
                if src_norm_set.contains(&tgt_norm) || hits_dynamic_scope {
                    return Err(anyhow!(
                        "{} 通用实时同步源端与目标端指向同一物理实例 ({:?})，目标对象 {}.{} 落入源监听范围，会引发无限死循环写爆集群，已拒绝启动",
                        crate::realtime::FATAL_POLICY_PREFIX,
                        source_ds.engine_type,
                        tdb,
                        ttbl
                    ));
                }
            }
        }
    }

    // Prepare target resources and cache schemas + source identity + canonical cp key + table-level overrides
    // Keyed by normalized lowercase `generic_table_lookup_key` so casing mismatches never drop events (EXT-P0-1).
    let mut target_schemas: HashMap<String, GenericTargetEntry> = HashMap::new();
    for res in &resources {
        if let Some(fencing_msg) = fencing_abort_reason.lock().await.clone() {
            return Err(anyhow!("{}", fencing_msg));
        }
        if let Some(api) = control_plane {
            api.ensure_lease_valid("初始化阶段本地租约已过期，拒绝继续建表")?;
        }
        if *internal_stop_rx.borrow() {
            if let Some(api) = control_plane {
                let (exit_status, exit_msg) = generic_stop_exit_status(wal_dir, task_id);
                let _ = api
                    .report_status(&TaskStatusReport {
                        task_id,
                        run_id,
                        fencing_token,
                        worker_pid: Some(std::process::id()),
                        status: exit_status.to_string(),
                        rows_read: 0,
                        rows_written: 0,
                        bytes_written: 0,
                        dirty_rows: 0,
                        business_lag_ms: 0,
                        transport_lag_ms: 0,
                        backpressure_pct: 0.0,
                        rss_mb: 0.0,
                        error_summary: None,
                        table_statuses: vec![],
                        telemetry: None,
                    })
                    .await;
                api.report_log_line(task_id, run_id, fencing_token, "INFO", exit_msg)
                    .await;
            }
            return Ok(());
        }
        let (tdb, ttbl) =
            rustcdc_schema::resolve_target_names(&res.namespace, &res.name, &config.target);
        let tgt_res = ResourceId::new(&tdb, &ttbl);
        let src_schema = match src_catalog.introspect_schema(res).await {
            Ok(s) => s,
            Err(e) => {
                if matches!(
                    source_ds.engine_type,
                    EngineType::Rustsql
                        | EngineType::Postgres
                        | EngineType::Kingbase
                        | EngineType::Mysql
                        | EngineType::Oceanbase
                        | EngineType::Doris
                        | EngineType::Sqlserver
                ) {
                    return Err(anyhow!(
                        "{} 源表 {}.{} 结构探测失败（表不存在或无权限）: {:#}",
                        crate::realtime::FATAL_POLICY_PREFIX,
                        res.namespace,
                        res.name,
                        e
                    ));
                }
                warn!(
                    "Generic realtime source schema unavailable for {:?} {} ({}); proceeding with dynamic schema",
                    source_ds.engine_type, res, e
                );
                TableSchema {
                    database: res.namespace.clone(),
                    table: res.name.clone(),
                    columns: Vec::new(),
                    primary_keys: Vec::new(),
                    unique_keys: Vec::new(),
                    comment: None,
                    table_model: None,
                }
            }
        };
        let table_ov = config.target.table_overrides.iter().find(|o| {
            o.source_db.eq_ignore_ascii_case(&res.namespace)
                && o.source_table.eq_ignore_ascii_case(&res.name)
        });
        let excl_cols = table_ov
            .map(|o| o.excluded_columns.clone())
            .unwrap_or_default();
        let filtered_src_schema = if excl_cols.is_empty() {
            src_schema.clone()
        } else {
            TableSchema {
                columns: src_schema
                    .columns
                    .iter()
                    .filter(|c| !excl_cols.iter().any(|ex| ex.eq_ignore_ascii_case(&c.name)))
                    .cloned()
                    .collect(),
                primary_keys: src_schema
                    .primary_keys
                    .iter()
                    .filter(|pk| !excl_cols.iter().any(|ex| ex.eq_ignore_ascii_case(pk)))
                    .cloned()
                    .collect(),
                ..src_schema.clone()
            }
        };
        let eff_mappings = table_ov
            .filter(|o| !o.field_mappings.is_empty())
            .map(|o| o.field_mappings.clone())
            .unwrap_or_else(|| config.target.field_mappings.clone());
        let is_excluded_source_col = |sc: &str| {
            let trimmed = sc.trim();
            if excl_cols.iter().any(|ex| ex.eq_ignore_ascii_case(trimmed)) {
                return true;
            }
            if trimmed.starts_with('$') {
                if let Ok(jp) = rustcdc_protocol::JsonPath::parse(trimmed) {
                    if let Some(root_col) = jp.root_column() {
                        return excl_cols.iter().any(|ex| ex.eq_ignore_ascii_case(root_col));
                    }
                }
            }
            false
        };
        let active_ddl_mappings: Vec<rustcdc_protocol::FieldMappingItem> = eff_mappings
            .iter()
            .filter(|m| !m.source_column.as_deref().is_some_and(is_excluded_source_col))
            .cloned()
            .collect();
        validate_field_mapping_paths(&active_ddl_mappings)?;
        let ddl_schema = if !active_ddl_mappings.is_empty() {
            project_schema_for_mappings(&filtered_src_schema, &active_ddl_mappings)
        } else {
            filtered_src_schema
        };
        if config.runtime.ddl_policy.create_table == rustcdc_protocol::DdlAction::AutoApply {
            if let Some(fencing_msg) = fencing_abort_reason.lock().await.clone() {
                return Err(anyhow!("{}", fencing_msg));
            }
            if let Some(api) = control_plane {
                api.ensure_lease_valid("建表前本地租约已过期，拒绝执行 ensure_resource")?;
            }
            let base_col_type_ov = table_ov
                .map(|o| o.column_type_overrides.clone())
                .unwrap_or_default();
            let create_opts = CreateTableOptions {
                source_engine: source_ds.engine_type,
                target_engine: target_ds.engine_type,
                target_db: tdb.clone(),
                target_table: ttbl.clone(),
                case_strategy: config.target.case_strategy,
                system_metadata: config.target.system_metadata.clone(),
                doris_buckets: adv_tgt.doris_buckets.clone(),
                doris_replication_num: adv_tgt.doris_replication_num,
                sync_default_value: true,
                timestamp_precision_override: adv_tgt.timestamp_precision,
                custom_primary_keys: table_ov
                    .map(|o| o.custom_primary_keys.clone())
                    .unwrap_or_default(),
                column_type_overrides: collect_mapping_type_overrides(
                    &active_ddl_mappings,
                    &base_col_type_ov,
                ),
                excluded_columns: excl_cols.clone(),
            };
            tgt_catalog
                .ensure_resource(&tgt_res, &ddl_schema, &create_opts)
                .await
                .map_err(|e| {
                    anyhow!(
                        "目标资源建表/初始化失败 ({:?} {}): {:#}",
                        target_ds.engine_type,
                        tgt_res,
                        e
                    )
                })?;
        }
        let tgt_schema = merge_target_schema_with_fallback(
            target_ds.engine_type,
            &tgt_res,
            tgt_catalog.introspect_schema(&tgt_res).await,
            &ddl_schema,
        );
        let row_filter = table_ov
            .and_then(|o| o.where_filter.as_deref())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(RowFilterExpr::parse)
            .transpose()?;
        let canonical_cp_key = CheckpointState::table_key(&res.namespace, &res.name);
        let lookup_key = generic_table_lookup_key(&res.namespace, &res.name);
        target_schemas.insert(
            lookup_key,
            (
                canonical_cp_key,
                res.clone(),
                tgt_res,
                tgt_schema,
                row_filter,
                excl_cols,
                eff_mappings,
            ),
        );
    }

    let wal_path = PathBuf::from(wal_dir).join(format!("task_{}.checkpoint.json", task_id));
    let mut cp_state =
        resolve_generic_initial_checkpoint(&wal_path, task_id, fencing_token, initial_checkpoint)?;
    let wal = LocalCheckpointStore::new(wal_path);
    let need_initial_snapshot = should_run_generic_initial_snapshot(
        config.source.read_mode,
        src_factory.capabilities().batch_source,
        source_ds.engine_type,
        &cp_state,
    );
    let rustsql_do_snapshot = source_ds.engine_type == EngineType::Rustsql
        && eff_source_ds
            .extra_config
            .get("initial_snapshot")
            .and_then(|v| v.as_bool())
            .unwrap_or(true);
    let completed_snap_dbs = if rustsql_do_snapshot {
        rustsql_pending_snapshot_completed_dbs(&cp_state.source_offset)
    } else {
        None
    };
    cp_state.phase = if need_initial_snapshot || completed_snap_dbs.is_some() {
        TaskPhase::Snapshot
    } else {
        TaskPhase::Incremental
    };
    for res in &resources {
        let key = CheckpointState::table_key(&res.namespace, &res.name);
        let existing_ci_key = cp_state
            .tables
            .keys()
            .find(|k| k.eq_ignore_ascii_case(&key))
            .cloned();
        let target_cp_key = existing_ci_key.unwrap_or_else(|| key.clone());
        let (tdb, ttbl) =
            rustcdc_schema::resolve_target_names(&res.namespace, &res.name, &config.target);
        let eff_db_lower = {
            let ns = res.namespace.trim();
            if ns.is_empty() || ns == "_default" {
                let d = eff_source_ds.database.trim();
                if d.is_empty() {
                    "default".to_string()
                } else {
                    d.to_ascii_lowercase()
                }
            } else {
                ns.to_ascii_lowercase()
            }
        };
        let initial_stage = if need_initial_snapshot {
            TableStage::PendingSnapshot
        } else {
            match completed_snap_dbs.as_ref() {
                Some(done_dbs) if !done_dbs.contains(&eff_db_lower) => TableStage::PendingSnapshot,
                _ => TableStage::Streaming,
            }
        };
        let entry_cp = cp_state
            .tables
            .entry(target_cp_key.clone())
            .or_insert_with(|| TableCheckpointState {
                source_db: res.namespace.clone(),
                source_table: res.name.clone(),
                target_db: tdb,
                target_table: ttbl,
                stage: initial_stage,
                schema_version: 1,
                ..Default::default()
            });
        if completed_snap_dbs.is_some()
            && initial_stage == TableStage::PendingSnapshot
            && !matches!(entry_cp.stage, TableStage::PausedError | TableStage::Failed)
        {
            entry_cp.stage = TableStage::PendingSnapshot;
            entry_cp.snapshot_done_rows = 0;
            entry_cp.snapshot_total_rows = 0;
        }
        // Keep canonical cp_key synchronized with existing checkpoint key casing
        let lookup_key = generic_table_lookup_key(&res.namespace, &res.name);
        if let Some(entry) = target_schemas.get_mut(&lookup_key) {
            entry.0 = target_cp_key;
        }
    }
    let initial_offset = cp_state.source_offset.clone();

    let snapshotting_tables: Arc<std::sync::RwLock<HashSet<String>>> =
        Arc::new(std::sync::RwLock::new(HashSet::new()));
    let rows_read = Arc::new(AtomicU64::new(0));
    let rows_written = Arc::new(AtomicU64::new(0));
    let bytes_written = Arc::new(AtomicU64::new(0));
    let dirty_rows = Arc::new(AtomicU64::new(0));
    let business_lag_ms = Arc::new(AtomicI64::new(0));
    let last_inc_event_ts_ms = Arc::new(AtomicI64::new(0));
    let last_inc_received_ms = Arc::new(AtomicI64::new(0));
    let throughput = Arc::new(std::sync::Mutex::new(ThroughputWindow::new(60)));
    let started_at = Instant::now();

    let buffer: Arc<Mutex<GenericBufferState>> =
        Arc::new(Mutex::new(GenericBufferState::new(initial_offset.clone())));
    let buffered_count = Arc::new(AtomicU64::new(0));
    let buffered_bytes = Arc::new(AtomicU64::new(0));
    let latest_offset: Arc<Mutex<Option<serde_json::Value>>> =
        Arc::new(Mutex::new(initial_offset.clone()));
    let last_persisted_offset: Arc<Mutex<Option<serde_json::Value>>> =
        Arc::new(Mutex::new(initial_offset.clone()));
    let cp_arc = Arc::new(Mutex::new(cp_state));
    let target_schemas_arc = Arc::new(RwLock::new(target_schemas));
    let last_flush = Arc::new(Mutex::new(Instant::now()));
    let limiter_aborted = Arc::new(AtomicBool::new(false));

    let batch_size_cap = adv_tgt.sink_max_rows.max(1) as u64;
    let batch_bytes_cap = adv_tgt.sink_max_bytes.max(1024 * 1024) as u64;
    let flush_interval = Duration::from_millis(adv_tgt.sink_flush_interval_ms.max(200));
    let isolate_dirty = generic_isolate_dirty(
        config.runtime.write_error_policy,
        config.runtime.max_dirty_rows,
    );
    let max_dirty_rows = config.runtime.max_dirty_rows;
    let not_null_enforcer = adv_tgt.not_null_enforcer;

    let rate_rows = adv_tgt.rate_limit_rows_per_sec.or(adv_src.rate_limit_rows_per_sec);
    let rate_mb = adv_tgt.rate_limit_mb_per_sec.or(adv_src.rate_limit_mb_per_sec);
    let limiter = Arc::new(TokenBucketLimiter::new_dual(rate_rows, rate_mb));

    if let Some(api) = control_plane {
        api.report_log_line(
            task_id,
            run_id,
            fencing_token,
            "INFO",
            format!(
                "通用实时流管道启动: {:?} -> {:?}, 监听 {} 个对象",
                source_ds.engine_type,
                target_ds.engine_type,
                resources.len()
            ),
        )
        .await;
    }

    let do_flush = {
        let buffer = buffer.clone();
        let buffered_count = buffered_count.clone();
        let buffered_bytes = buffered_bytes.clone();
        let tgt_sink = tgt_sink.clone();
        let target_schemas_arc = target_schemas_arc.clone();
        let rows_read = rows_read.clone();
        let rows_written = rows_written.clone();
        let bytes_written = bytes_written.clone();
        let dirty_rows = dirty_rows.clone();
        let business_lag_ms = business_lag_ms.clone();
        let last_inc_event_ts_ms = last_inc_event_ts_ms.clone();
        let throughput = throughput.clone();
        let last_persisted_offset = last_persisted_offset.clone();
        let cp_arc = cp_arc.clone();
        let wal = wal.clone();
        let cfg = config.clone();
        let cp_client = control_plane.cloned();
        move |sealed_only: bool| {
            let buffer = buffer.clone();
            let buffered_count = buffered_count.clone();
            let buffered_bytes = buffered_bytes.clone();
            let tgt_sink = tgt_sink.clone();
            let target_schemas_arc = target_schemas_arc.clone();
            let rows_read = rows_read.clone();
            let rows_written = rows_written.clone();
            let bytes_written = bytes_written.clone();
            let dirty_rows = dirty_rows.clone();
            let business_lag_ms = business_lag_ms.clone();
            let last_inc_event_ts_ms = last_inc_event_ts_ms.clone();
            let throughput = throughput.clone();
            let last_persisted_offset = last_persisted_offset.clone();
            let cp_arc = cp_arc.clone();
            let wal = wal.clone();
            let cfg = cfg.clone();
            let cp_client = cp_client.clone();
            async move {
                if let Some(ref api) = cp_client {
                    api.ensure_lease_valid("本地租约过期，停止写入")?;
                }
                let (drained, snap_counts, offset_snap) = {
                    let mut g = buffer.lock().await;
                    g.drain_for_flush_with_counts(sealed_only)
                };
                buffered_count.store(0, Ordering::Relaxed);
                buffered_bytes.store(0, Ordering::Relaxed);
                let had_events = drained.values().any(|v| !v.is_empty());
                if !had_events && offset_snap == *last_persisted_offset.lock().await {
                    return Ok::<(), anyhow::Error>(());
                }
                for (tkey, events) in drained {
                    if events.is_empty() {
                        continue;
                    }
                    let Some((cp_key, src_res, tgt_res, tgt_schema)) = ({
                        let guard = target_schemas_arc.read().await;
                        guard.get(&tkey).map(|(ck, sr, tr, ts, _, _, _)| {
                            (ck.clone(), sr.clone(), tr.clone(), ts.clone())
                        })
                    }) else {
                        continue;
                    };
                    let outcome = tgt_sink
                        .write_batch(
                            &tgt_res,
                            &events,
                            cfg.target.write_mode,
                            Some(&tgt_schema),
                            isolate_dirty,
                        )
                        .await?;
                    rows_written.fetch_add(outcome.written_rows, Ordering::Relaxed);
                    let snap_in_batch = snap_counts.get(&tkey).copied().unwrap_or(0);
                    let written_snap = outcome.written_rows.min(snap_in_batch);
                    let written_inc = outcome.written_rows.saturating_sub(written_snap);
                    {
                        let mut cp = cp_arc.lock().await;
                        if let Some(t) = cp.tables.get_mut(&cp_key) {
                            t.snapshot_done_rows =
                                t.snapshot_done_rows.saturating_add(written_snap);
                            if written_snap > 0 && t.snapshot_total_rows < t.snapshot_done_rows {
                                t.snapshot_total_rows = t.snapshot_done_rows;
                            }
                            t.inc_rows = t.inc_rows.saturating_add(written_inc);
                            t.last_event_ts_ms = Some(Utc::now().timestamp_millis());
                        }
                    }
                    let b_sent = if outcome.bytes_written > 0 {
                        outcome.bytes_written
                    } else {
                        events.iter().map(|(_, r)| estimate_row_bytes(r) as u64).sum()
                    };
                    bytes_written.fetch_add(b_sent, Ordering::Relaxed);
                    let batch_dirty = (outcome.dirty_rows.len() as u64).max(outcome.filtered_rows);
                    if batch_dirty > 0 {
                        let new_dirty =
                            dirty_rows.fetch_add(batch_dirty, Ordering::Relaxed) + batch_dirty;
                        if let Some(ref api) = cp_client {
                            if !outcome.dirty_rows.is_empty() {
                                for (row, err) in outcome.dirty_rows.iter().take(5) {
                                    let _ = api
                                        .report_dirty_record(&DirtyRecordReport {
                                            task_id,
                                            run_id,
                                            fencing_token,
                                            source_db: src_res.namespace.clone(),
                                            source_table: src_res.name.clone(),
                                            reason: err.clone(),
                                            raw_sample: serde_json::to_value(row).ok(),
                                            doris_error_url: outcome.extra_error_url.clone(),
                                        })
                                        .await;
                                }
                            } else {
                                let _ = api
                                    .report_dirty_record(&DirtyRecordReport {
                                        task_id,
                                        run_id,
                                        fencing_token,
                                        source_db: src_res.namespace.clone(),
                                        source_table: src_res.name.clone(),
                                        reason: format!(
                                            "目标端过滤 {} 条脏数据 (filtered_rows)",
                                            outcome.filtered_rows
                                        ),
                                        raw_sample: None,
                                        doris_error_url: outcome.extra_error_url.clone(),
                                    })
                                    .await;
                            }
                        }
                        if outcome.filtered_rows > 0 || !outcome.dirty_rows.is_empty() {
                            let first_reason = outcome
                                .dirty_rows
                                .first()
                                .map(|(_, r)| r.as_str())
                                .unwrap_or("filtered_rows");
                            let ctx = format!(
                                "表 {}.{} 过滤/拒绝 {} 条脏数据 (first_reason={}, error_url={:?})",
                                src_res.namespace,
                                src_res.name,
                                batch_dirty,
                                first_reason,
                                outcome.extra_error_url
                            );
                            check_generic_dirty_limit(
                                cfg.runtime.write_error_policy,
                                max_dirty_rows,
                                new_dirty,
                                &ctx,
                            )?;
                        }
                    }
                }

                // Persist checkpoint durably off the async runtime thread (WAL errors and FencingRejected MUST surface)
                let cp_snap = Arc::new({
                    let mut cp = cp_arc.lock().await;
                    cp.source_offset = offset_snap.clone();
                    cp.updated_at = Utc::now();
                    cp.clone()
                });
                let wal_disk = wal.clone();
                let cp_disk = Arc::clone(&cp_snap);
                tokio::task::spawn_blocking(move || wal_disk.save(&cp_disk))
                    .await
                    .map_err(|e| anyhow!("本地通用断点 WAL 保存线程异常: {}", e))?
                    .map_err(|e| anyhow!("保存本地通用断点 WAL 失败: {:#}", e))?;
                *last_persisted_offset.lock().await = offset_snap;
                if let Some(ref api) = cp_client {
                    match api.report_checkpoint(&cp_snap).await {
                        Ok(()) => {}
                        Err(ControlPlaneError::FencingRejected(msg)) => {
                            return Err(anyhow!("FENCING_CONFLICT: {}", msg));
                        }
                        Err(e) => {
                            warn!("Control-plane checkpoint sync failed (local WAL intact): {}", e);
                            if api.is_lease_expired() {
                                return Err(anyhow!(
                                    "{}",
                                    api.local_lease_expired_message(&format!(
                                        "控制面断点上报失败且本地租约过期: {}",
                                        e
                                    ))
                                ));
                            }
                        }
                    }
                    let rw = rows_written.load(Ordering::Relaxed);
                    let bw = bytes_written.load(Ordering::Relaxed);
                    let rr = rows_read.load(Ordering::Relaxed);
                    let dr = dirty_rows.load(Ordering::Relaxed);
                    let mono_ms = started_at.elapsed().as_millis() as i64;
                    let (rps, bps) = if let Ok(mut tw) = throughput.lock() {
                        tw.record(mono_ms, rw, bw, bw);
                        let r = tw.rates();
                        (r.rows_per_sec, r.bytes_per_sec)
                    } else {
                        (0.0, 0.0)
                    };
                    let task_status = generic_task_status(&cp_snap);
                    let table_items = build_generic_table_status_items(&cp_snap, rps);
                    let last_ev_raw = last_inc_event_ts_ms.load(Ordering::Relaxed);
                    let last_ev_opt = (last_ev_raw > 0).then_some(last_ev_raw);
                    let cur_lag = if task_status == "running_snapshot" {
                        0
                    } else {
                        business_lag_ms.load(Ordering::Relaxed).max(0)
                    };
                    let telem =
                        build_generic_telemetry(&cp_snap, task_status, rps, bps, last_ev_opt);
                    match api
                        .report_status(&TaskStatusReport {
                            task_id,
                            run_id,
                            fencing_token,
                            worker_pid: Some(std::process::id()),
                            status: task_status.to_string(),
                            rows_read: rr,
                            rows_written: rw,
                            bytes_written: bw,
                            dirty_rows: dr,
                            business_lag_ms: cur_lag,
                            transport_lag_ms: cur_lag,
                            backpressure_pct: 0.0,
                            rss_mb: 0.0,
                            error_summary: None,
                            table_statuses: table_items,
                            telemetry: Some(telem),
                        })
                        .await
                    {
                        Ok(()) => {}
                        Err(ControlPlaneError::FencingRejected(msg)) => {
                            return Err(anyhow!("FENCING_CONFLICT: {}", msg));
                        }
                        Err(e) => {
                            warn!("Generic realtime status report failed: {}", e);
                            if api.is_lease_expired() {
                                return Err(anyhow!(
                                    "{}",
                                    api.local_lease_expired_message(&format!(
                                        "控制面状态上报失败且本地租约过期: {}",
                                        e
                                    ))
                                ));
                            }
                        }
                    }
                }
                Ok::<(), anyhow::Error>(())
            }
        }
    };

    crate::telemetry::release_unused_heap_to_os();
    if let Some(fencing_msg) = fencing_abort_reason.lock().await.clone() {
        return Err(anyhow!("{}", fencing_msg));
    }

    // Unified Initial Full Snapshot -> Streaming Handoff for generic BatchSource-capable engines
    // (PostgreSQL, MongoDB, Elasticsearch, ClickHouse, etc.) when read_mode == FullAndIncremental.
    // Anchor-Before-Snapshot: capture streaming anchor (PG replication slot + LSN / MongoDB operationTime /
    // watermark cutoff) BEFORE scanning table data, and persist it durably so even a mid-snapshot crash
    // resumes from the exact pre-snapshot boundary with zero data loss.
    let mut _snap_hb_guard: Option<AbortOnDrop> = None;
    if need_initial_snapshot {
        // Keep lease heartbeat continuously alive throughout the entire snapshot phase (ENG-02):
        // spawn `running_snapshot` heartbeat BEFORE stopping `_init_hb_guard` so lease never gaps.
        let snap_hb_handle = control_plane.cloned().map(|api_snap| {
            let stop_snap = internal_stop_rx.clone();
            let stop_tx_snap = internal_stop_tx.clone();
            let fencing_snap = fencing_abort_reason.clone();
            let rr_snap = rows_read.clone();
            let rw_snap = rows_written.clone();
            let bw_snap = bytes_written.clone();
            let dr_snap = dirty_rows.clone();
            let cp_snap_hb = cp_arc.clone();
            tokio::spawn(async move {
                let mut ticker = tokio::time::interval(Duration::from_secs(10));
                ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                loop {
                    ticker.tick().await;
                    if *stop_snap.borrow() {
                        break;
                    }
                    let table_items: Vec<TableStatusReportItem> = {
                        let cp_guard = cp_snap_hb.lock().await;
                        cp_guard
                            .tables
                            .values()
                            .map(|t| TableStatusReportItem {
                                source_db: t.source_db.clone(),
                                source_table: t.source_table.clone(),
                                target_db: t.target_db.clone(),
                                target_table: t.target_table.clone(),
                                stage: generic_table_stage_str(t.stage).to_string(),
                                snapshot_total_rows: t.snapshot_total_rows,
                                snapshot_done_rows: t.snapshot_done_rows,
                                snapshot_total_bytes: t.snapshot_total_bytes,
                                snapshot_done_bytes: t.snapshot_done_bytes,
                                snapshot_eta_secs: None,
                                inc_rows: t.inc_rows,
                                last_event_at: t
                                    .last_event_ts_ms
                                    .and_then(chrono::DateTime::from_timestamp_millis),
                                last_error: t.last_error.clone(),
                            })
                            .collect()
                    };
                    match api_snap
                        .report_status(&TaskStatusReport {
                            task_id,
                            run_id,
                            fencing_token,
                            worker_pid: Some(std::process::id()),
                            status: "running_snapshot".to_string(),
                            rows_read: rr_snap.load(Ordering::Relaxed),
                            rows_written: rw_snap.load(Ordering::Relaxed),
                            bytes_written: bw_snap.load(Ordering::Relaxed),
                            dirty_rows: dr_snap.load(Ordering::Relaxed),
                            business_lag_ms: 0,
                            transport_lag_ms: 0,
                            backpressure_pct: 0.0,
                            rss_mb: 0.0,
                            error_summary: None,
                            table_statuses: table_items,
                            telemetry: None,
                        })
                        .await
                    {
                        Ok(()) => {}
                        Err(ControlPlaneError::FencingRejected(msg)) => {
                            error!(
                                "Generic realtime snapshot heartbeat rejected by fencing task={} run={}: {}",
                                task_id, run_id, msg
                            );
                            *fencing_snap.lock().await =
                                Some(format!("FENCING_CONFLICT: {}", msg));
                            let _ = stop_tx_snap.send(true);
                            break;
                        }
                        Err(e) => {
                            warn!(
                                "Generic realtime snapshot heartbeat failed task={} run={}: {}",
                                task_id, run_id, e
                            );
                            if api_snap.is_lease_expired() {
                                error!(
                                    "Generic realtime snapshot local lease expired task={} run={}; self-fencing",
                                    task_id, run_id
                                );
                                *fencing_snap.lock().await =
                                    Some(api_snap.local_lease_expired_message(&format!(
                                        "通用全量快照心跳失败且本地租约已过期: {}",
                                        e
                                    )));
                                let _ = stop_tx_snap.send(true);
                                break;
                            }
                        }
                    }
                }
            })
        });
        _snap_hb_guard = Some(AbortOnDrop(snap_hb_handle));
        drop(_init_hb_guard);

        let existing_anchor = cp_arc.lock().await.source_offset.clone();
        if existing_anchor.is_none() {
            if let Some(anchor) = src_stream.capture_initial_anchor(&resources).await? {
                {
                    let mut cp = cp_arc.lock().await;
                    cp.source_offset = Some(anchor.clone());
                    cp.phase = rustcdc_protocol::TaskPhase::Snapshot;
                    cp.updated_at = Utc::now();
                }
                {
                    let mut buf = buffer.lock().await;
                    buf.sealed_offset = Some(anchor.clone());
                }
                *latest_offset.lock().await = Some(anchor.clone());
                *last_persisted_offset.lock().await = Some(anchor.clone());
                let cp_snap = Arc::new(cp_arc.lock().await.clone());
                let wal_disk = wal.clone();
                let cp_disk = Arc::clone(&cp_snap);
                tokio::task::spawn_blocking(move || wal_disk.save(&cp_disk))
                    .await
                    .map_err(|e| anyhow!("保存全量前锚点 WAL 线程异常: {}", e))?
                    .map_err(|e| anyhow!("保存全量前锚点 WAL 失败: {:#}", e))?;
                if let Some(api) = control_plane {
                    let _ = api.report_checkpoint(&cp_snap).await;
                    api.report_log_line(
                        task_id,
                        run_id,
                        fencing_token,
                        "INFO",
                        format!(
                            "已捕获全量前零丢数增量锚点 ({:?}): {}",
                            source_ds.engine_type, anchor
                        ),
                    )
                    .await;
                }
            }
        }
        let batch_src = src_factory
            .create_batch_source(&eff_source_ds, &adv_src)
            .map_err(|e| {
                anyhow!(
                    "通用实时管道初始化全量快照 BatchSource 失败 ({:?}): {:#}",
                    eff_source_ds.engine_type,
                    e
                )
            })?;
        {
            if let Some(api) = control_plane {
                api.report_log_line(
                    task_id,
                    run_id,
                    fencing_token,
                    "INFO",
                    format!(
                        "通用实时管道开始初始全量快照阶段 ({:?} -> {:?}, 共 {} 张表)",
                        source_ds.engine_type,
                        target_ds.engine_type,
                        resources.len()
                    ),
                )
                .await;
            }
            let mut snapshot_stopped = false;
            for res in &resources {
                if let Some(fencing_msg) = fencing_abort_reason.lock().await.clone() {
                    return Err(anyhow!("{}", fencing_msg));
                }
                if let Some(api) = control_plane {
                    api.ensure_lease_valid("通用全量快照阶段本地租约已过期，停止继续扫描")?;
                }
                if *internal_stop_rx.borrow() {
                    snapshot_stopped = true;
                    break;
                }
                let lookup_key = generic_table_lookup_key(&res.namespace, &res.name);
                let Some((
                    cp_key,
                    _src_res,
                    tgt_res,
                    tgt_schema,
                    row_filter,
                    excl_cols,
                    table_mappings,
                )) = target_schemas_arc.read().await.get(&lookup_key).cloned()
                else {
                    continue;
                };
                let already_streaming = {
                    let cp = cp_arc.lock().await;
                    cp.tables
                        .get(&cp_key)
                        .is_some_and(|t| t.stage == TableStage::Streaming)
                };
                if already_streaming {
                    continue;
                }
                let est_total = src_catalog
                    .count_rows(res, None)
                    .await
                    .ok()
                    .flatten()
                    .unwrap_or(0)
                    .max(0) as u64;
                {
                    let mut cp = cp_arc.lock().await;
                    if let Some(t) = cp.tables.get_mut(&cp_key) {
                        t.stage = TableStage::Snapshotting;
                        t.snapshot_total_rows = est_total;
                    }
                }
                let splits = batch_src.plan_splits(res, None, None, 2).await?;
                let snap_batch_size = adv_tgt.sink_max_rows.clamp(100, 10_000);
                let mut table_done: u64 = 0;
                let mut table_completed = true;

                for split in &splits {
                    if let Some(fencing_msg) = fencing_abort_reason.lock().await.clone() {
                        let _ = batch_src.finish_splits(&splits).await;
                        return Err(anyhow!("{}", fencing_msg));
                    }
                    if let Some(api) = control_plane {
                        if let Err(err) = api
                            .ensure_lease_valid("通用全量快照阶段本地租约已过期，停止继续扫描")
                        {
                            let _ = batch_src.finish_splits(&splits).await;
                            return Err(err);
                        }
                    }
                    if *internal_stop_rx.borrow() {
                        table_completed = false;
                        snapshot_stopped = true;
                        break;
                    }
                    let tgt_sink_c = tgt_sink.clone();
                    let tgt_res_c = tgt_res.clone();
                    let tgt_schema_c = tgt_schema.clone();
                    let cfg_c = config.clone();
                    let row_filter_c = row_filter.clone();
                    let excl_cols_c = excl_cols.clone();
                    let table_mappings_c = table_mappings.clone();
                    let rows_read_c = rows_read.clone();
                    let rows_written_c = rows_written.clone();
                    let bytes_written_c = bytes_written.clone();
                    let dirty_rows_c = dirty_rows.clone();
                    let done_counter = Arc::new(AtomicU64::new(0));
                    let done_c = done_counter.clone();
                    let src_db = res.namespace.clone();
                    let src_tbl = res.name.clone();
                    let src_ds_id = source_ds.id;
                    let write_mode = config.target.write_mode;
                    let stop_rx_c = internal_stop_rx.clone();
                    let cp_client_c = control_plane.cloned();
                    let fencing_c = fencing_abort_reason.clone();

                    let mut on_batch: rustcdc_connector_api::BatchCallback<'_> =
                        Box::new(move |batch: Vec<RowRecord>| {
                            let tgt_sink_c = tgt_sink_c.clone();
                            let tgt_res_c = tgt_res_c.clone();
                            let tgt_schema_c = tgt_schema_c.clone();
                            let cfg_c = cfg_c.clone();
                            let row_filter_c = row_filter_c.clone();
                            let excl_cols_c = excl_cols_c.clone();
                            let table_mappings_c = table_mappings_c.clone();
                            let rows_read_c = rows_read_c.clone();
                            let rows_written_c = rows_written_c.clone();
                            let bytes_written_c = bytes_written_c.clone();
                            let dirty_rows_c = dirty_rows_c.clone();
                            let done_c = done_c.clone();
                            let src_db = src_db.clone();
                            let src_tbl = src_tbl.clone();
                            let stop_rx_b = stop_rx_c.clone();
                            let cp_client_b = cp_client_c.clone();
                            let fencing_b = fencing_c.clone();
                            Box::pin(async move {
                                if let Some(fencing_msg) = fencing_b.lock().await.clone() {
                                    return Err(anyhow!("{}", fencing_msg));
                                }
                                if let Some(ref api) = cp_client_b {
                                    api.ensure_lease_valid("全量快照批写入前本地租约已过期，停止写入")?;
                                }
                                if *stop_rx_b.borrow() {
                                    return Err(anyhow!("GENERIC_SNAPSHOT_STOP_SIGNAL"));
                                }
                                rows_read_c.fetch_add(batch.len() as u64, Ordering::Relaxed);
                                let mut out_events = Vec::with_capacity(batch.len());
                                let now_ms = Utc::now().timestamp_millis();
                                let eff_tz = if cfg_c.source.timezone.trim().is_empty() {
                                    "Asia/Shanghai"
                                } else {
                                    cfg_c.source.timezone.as_str()
                                };
                                for row in batch {
                                    if let Some(ref f) = row_filter_c {
                                        let ok = f.eval(&row).ok_or_else(|| {
                                            anyhow!(
                                                "{} where_filter 引用列在 {}.{} 全量快照行中缺失，拒绝静默丢弃数据",
                                                crate::realtime::FATAL_POLICY_PREFIX,
                                                src_db,
                                                src_tbl
                                            )
                                        })?;
                                        if !ok {
                                            continue;
                                        }
                                    }
                                    let pre_row = if !excl_cols_c.is_empty() {
                                        let mut nc = Vec::with_capacity(row.columns.len());
                                        let mut nv = Vec::with_capacity(row.values.len());
                                        for (c, v) in row.columns.into_iter().zip(row.values) {
                                            if !excl_cols_c.iter().any(|e| e.eq_ignore_ascii_case(&c)) {
                                                nc.push(c);
                                                nv.push(v);
                                            }
                                        }
                                        RowRecord { columns: nc, values: nv }
                                    } else {
                                        row
                                    };
                                    let mapped_row = if !table_mappings_c.is_empty() {
                                        let filtered_mappings: Vec<_> = if excl_cols_c.is_empty() {
                                            table_mappings_c.clone()
                                        } else {
                                            table_mappings_c
                                                .iter()
                                                .filter(|m| {
                                                    !m.source_column.as_deref().is_some_and(|sc| {
                                                        let trimmed = sc.trim();
                                                        if excl_cols_c.iter().any(|ex| {
                                                            ex.eq_ignore_ascii_case(trimmed)
                                                        }) {
                                                            return true;
                                                        }
                                                        if trimmed.starts_with('$') {
                                                            if let Ok(jp) =
                                                                rustcdc_protocol::JsonPath::parse(
                                                                    trimmed,
                                                                )
                                                            {
                                                                if let Some(root_col) =
                                                                    jp.root_column()
                                                                {
                                                                    return excl_cols_c.iter().any(
                                                                        |ex| {
                                                                            ex.eq_ignore_ascii_case(
                                                                                root_col,
                                                                            )
                                                                        },
                                                                    );
                                                                }
                                                            }
                                                        }
                                                        false
                                                    })
                                                })
                                                .cloned()
                                                .collect()
                                        };
                                        apply_field_mappings_with_options_at_tz(
                                            &pre_row,
                                            &filtered_mappings,
                                            "",
                                            None,
                                            &BTreeMap::new(),
                                            false,
                                            eff_tz,
                                        )?
                                    } else {
                                        pre_row
                                    };
                                    let Some(prepared) = prepare_realtime_target_row_with_ds(
                                        &mapped_row,
                                        Some(src_ds_id),
                                        &src_db,
                                        &src_tbl,
                                        DmlOp::Insert,
                                        now_ms,
                                        cfg_c.target.case_strategy,
                                        &[],
                                        Some(&tgt_schema_c),
                                        not_null_enforcer,
                                        &cfg_c.target.system_metadata,
                                        eff_tz,
                                    )? else {
                                        continue;
                                    };
                                    out_events.push((DmlOp::Insert, prepared));
                                }
                                if !out_events.is_empty() {
                                    if let Some(fencing_msg) = fencing_b.lock().await.clone() {
                                        return Err(anyhow!("{}", fencing_msg));
                                    }
                                    if let Some(ref api) = cp_client_b {
                                        api.ensure_lease_valid(
                                            "全量快照写入前本地租约已过期，停止写入",
                                        )?;
                                    }
                                    if *stop_rx_b.borrow() {
                                        return Err(anyhow!("GENERIC_SNAPSHOT_STOP_SIGNAL"));
                                    }
                                    let outcome = tgt_sink_c
                                        .write_batch(
                                            &tgt_res_c,
                                            &out_events,
                                            write_mode,
                                            Some(&tgt_schema_c),
                                            isolate_dirty,
                                        )
                                        .await?;
                                    rows_written_c
                                        .fetch_add(outcome.written_rows, Ordering::Relaxed);
                                    bytes_written_c
                                        .fetch_add(outcome.bytes_written, Ordering::Relaxed);
                                    done_c.fetch_add(outcome.written_rows, Ordering::Relaxed);
                                    let batch_dirty = (outcome.dirty_rows.len() as u64)
                                        .max(outcome.filtered_rows);
                                    if batch_dirty > 0 {
                                        let new_dirty = dirty_rows_c
                                            .fetch_add(batch_dirty, Ordering::Relaxed)
                                            + batch_dirty;
                                        if let Some(ref api) = cp_client_b {
                                            for (row, err) in outcome.dirty_rows.iter().take(5) {
                                                let _ = api
                                                    .report_dirty_record(&DirtyRecordReport {
                                                        task_id,
                                                        run_id,
                                                        fencing_token,
                                                        source_db: src_db.clone(),
                                                        source_table: src_tbl.clone(),
                                                        reason: err.clone(),
                                                        raw_sample: serde_json::to_value(row).ok(),
                                                        doris_error_url: outcome
                                                            .extra_error_url
                                                            .clone(),
                                                    })
                                                    .await;
                                            }
                                        }
                                        check_generic_dirty_limit(
                                            cfg_c.runtime.write_error_policy,
                                            max_dirty_rows,
                                            new_dirty,
                                            &format!(
                                                "全量快照表 {}.{} 过滤/拒绝 {} 条脏数据",
                                                src_db, src_tbl, batch_dirty
                                            ),
                                        )?;
                                    }
                                }
                                Ok(())
                            })
                        });

                    let split_res = batch_src
                        .read_split(res, &[], split, snap_batch_size, &mut on_batch)
                        .await;
                    table_done += done_counter.load(Ordering::Relaxed);
                    match split_res {
                        Ok(_) => {}
                        Err(e) if e.to_string().contains("GENERIC_SNAPSHOT_STOP_SIGNAL") => {
                            table_completed = false;
                            snapshot_stopped = true;
                            break;
                        }
                        Err(e) => {
                            let _ = batch_src.finish_splits(&splits).await;
                            return Err(e);
                        }
                    }
                }
                let _ = batch_src.finish_splits(&splits).await;

                {
                    let mut cp = cp_arc.lock().await;
                    if let Some(t) = cp.tables.get_mut(&cp_key) {
                        t.snapshot_done_rows = table_done;
                        t.snapshot_total_rows = t.snapshot_total_rows.max(table_done);
                        if table_completed {
                            t.stage = TableStage::Streaming;
                        }
                    }
                    cp.updated_at = Utc::now();
                }
                let cp_snap = Arc::new(cp_arc.lock().await.clone());
                let wal_disk = wal.clone();
                let cp_disk = Arc::clone(&cp_snap);
                tokio::task::spawn_blocking(move || wal_disk.save(&cp_disk))
                    .await
                    .map_err(|e| anyhow!("保存全量快照断点 WAL 线程异常: {}", e))?
                    .map_err(|e| anyhow!("保存全量快照断点 WAL 失败: {:#}", e))?;
                if let Some(api) = control_plane {
                    let _ = api.report_checkpoint(&cp_snap).await;
                }
                if snapshot_stopped {
                    break;
                }
            }

            if snapshot_stopped {
                drop(_snap_hb_guard);
                drop(_stop_bridge_guard);
                if let Some(fencing_msg) = fencing_abort_reason.lock().await.clone() {
                    return Err(anyhow!("{}", fencing_msg));
                }
                let cp_snap = Arc::new({
                    let mut cp = cp_arc.lock().await;
                    cp.phase = TaskPhase::Snapshot;
                    cp.updated_at = Utc::now();
                    cp.clone()
                });
                let wal_disk = wal.clone();
                let cp_disk = Arc::clone(&cp_snap);
                tokio::task::spawn_blocking(move || wal_disk.save(&cp_disk))
                    .await
                    .map_err(|e| anyhow!("保存快照暂停断点 WAL 线程异常: {}", e))?
                    .map_err(|e| anyhow!("保存快照暂停断点 WAL 失败: {:#}", e))?;
                if let Some(api) = control_plane {
                    let _ = api.report_checkpoint(&cp_snap).await;
                    let (exit_status, exit_msg) = generic_stop_exit_status(wal_dir, task_id);
                    let table_items: Vec<TableStatusReportItem> = cp_snap
                        .tables
                        .values()
                        .map(|t| TableStatusReportItem {
                            source_db: t.source_db.clone(),
                            source_table: t.source_table.clone(),
                            target_db: t.target_db.clone(),
                            target_table: t.target_table.clone(),
                            stage: generic_table_stage_str(t.stage).to_string(),
                            snapshot_total_rows: t.snapshot_total_rows,
                            snapshot_done_rows: t.snapshot_done_rows,
                            snapshot_total_bytes: t.snapshot_total_bytes,
                            snapshot_done_bytes: t.snapshot_done_bytes,
                            snapshot_eta_secs: None,
                            inc_rows: t.inc_rows,
                            last_event_at: t
                                .last_event_ts_ms
                                .and_then(chrono::DateTime::from_timestamp_millis),
                            last_error: t.last_error.clone(),
                        })
                        .collect();
                    let _ = api
                        .report_status(&TaskStatusReport {
                            task_id,
                            run_id,
                            fencing_token,
                            worker_pid: Some(std::process::id()),
                            status: exit_status.to_string(),
                            rows_read: rows_read.load(Ordering::Relaxed),
                            rows_written: rows_written.load(Ordering::Relaxed),
                            bytes_written: bytes_written.load(Ordering::Relaxed),
                            dirty_rows: dirty_rows.load(Ordering::Relaxed),
                            business_lag_ms: 0,
                            transport_lag_ms: 0,
                            backpressure_pct: 0.0,
                            rss_mb: 0.0,
                            error_summary: None,
                            table_statuses: table_items,
                            telemetry: None,
                        })
                        .await;
                    api.report_log_line(task_id, run_id, fencing_token, "INFO", exit_msg)
                        .await;
                }
                info!(
                    "Generic realtime pipeline stopped cleanly during snapshot task={} run={}",
                    task_id, run_id
                );
                return Ok(());
            }

            {
                let mut cp = cp_arc.lock().await;
                cp.phase = rustcdc_protocol::TaskPhase::Incremental;
                cp.updated_at = Utc::now();
            }
            let cp_snap = Arc::new(cp_arc.lock().await.clone());
            let wal_disk = wal.clone();
            let cp_disk = Arc::clone(&cp_snap);
            tokio::task::spawn_blocking(move || wal_disk.save(&cp_disk))
                .await
                .map_err(|e| anyhow!("保存快照完成阶段 WAL 线程异常: {}", e))?
                .map_err(|e| anyhow!("保存快照完成阶段 WAL 失败: {:#}", e))?;
            if let Some(api) = control_plane {
                let _ = api.report_checkpoint(&cp_snap).await;
                api.report_log_line(
                    task_id,
                    run_id,
                    fencing_token,
                    "INFO",
                    "通用实时管道初始全量快照完成，无缝切换进入实时增量流消费阶段".to_string(),
                )
                .await;
            }
        }
    } else {
        drop(_init_hb_guard);
    }
    drop(_snap_hb_guard);
    if let Some(fencing_msg) = fencing_abort_reason.lock().await.clone() {
        return Err(anyhow!("{}", fencing_msg));
    }
    if *internal_stop_rx.borrow() {
        drop(_stop_bridge_guard);
        if let Some(api) = control_plane {
            let (exit_status, exit_msg) = generic_stop_exit_status(wal_dir, task_id);
            let table_items: Vec<TableStatusReportItem> = {
                let cp_guard = cp_arc.lock().await;
                cp_guard
                    .tables
                    .values()
                    .map(|t| TableStatusReportItem {
                        source_db: t.source_db.clone(),
                        source_table: t.source_table.clone(),
                        target_db: t.target_db.clone(),
                        target_table: t.target_table.clone(),
                        stage: generic_table_stage_str(t.stage).to_string(),
                        snapshot_total_rows: t.snapshot_total_rows,
                        snapshot_done_rows: t.snapshot_done_rows,
                        snapshot_total_bytes: t.snapshot_total_bytes,
                        snapshot_done_bytes: t.snapshot_done_bytes,
                        snapshot_eta_secs: None,
                        inc_rows: t.inc_rows,
                        last_event_at: t
                            .last_event_ts_ms
                            .and_then(chrono::DateTime::from_timestamp_millis),
                        last_error: t.last_error.clone(),
                    })
                    .collect()
            };
            let _ = api
                .report_status(&TaskStatusReport {
                    task_id,
                    run_id,
                    fencing_token,
                    worker_pid: Some(std::process::id()),
                    status: exit_status.to_string(),
                    rows_read: rows_read.load(Ordering::Relaxed),
                    rows_written: rows_written.load(Ordering::Relaxed),
                    bytes_written: bytes_written.load(Ordering::Relaxed),
                    dirty_rows: dirty_rows.load(Ordering::Relaxed),
                    business_lag_ms: 0,
                    transport_lag_ms: 0,
                    backpressure_pct: 0.0,
                    rss_mb: 0.0,
                    error_summary: None,
                    table_statuses: table_items,
                    telemetry: None,
                })
                .await;
            api.report_log_line(task_id, run_id, fencing_token, "INFO", exit_msg)
                .await;
        }
        return Ok(());
    }

    // Immediately report active phase (`running_snapshot` or `running_incremental`) + spawn background
    // lease-renewal heartbeat so idle streams never expire their lease and snapshot progress is live.
    if let Some(api) = control_plane {
        let (init_status, init_items, init_telem) = {
            let cp_guard = cp_arc.lock().await;
            let st = generic_task_status(&cp_guard);
            let items = build_generic_table_status_items(&cp_guard, 0.0);
            let telem = build_generic_telemetry(&cp_guard, st, 0.0, 0.0, None);
            (st, items, telem)
        };
        match api
            .report_status(&TaskStatusReport {
                task_id,
                run_id,
                fencing_token,
                worker_pid: Some(std::process::id()),
                status: init_status.to_string(),
                rows_read: rows_read.load(Ordering::Relaxed),
                rows_written: rows_written.load(Ordering::Relaxed),
                bytes_written: bytes_written.load(Ordering::Relaxed),
                dirty_rows: dirty_rows.load(Ordering::Relaxed),
                business_lag_ms: 0,
                transport_lag_ms: 0,
                backpressure_pct: 0.0,
                rss_mb: 0.0,
                error_summary: None,
                table_statuses: init_items,
                telemetry: Some(init_telem),
            })
            .await
        {
            Ok(()) => {}
            Err(ControlPlaneError::FencingRejected(msg)) => {
                return Err(anyhow!("FENCING_CONFLICT: {}", msg));
            }
            Err(e) => {
                warn!("Initial generic realtime status report failed: {}", e);
                if api.is_lease_expired() {
                    return Err(anyhow!(
                        "{}",
                        api.local_lease_expired_message(&format!(
                            "初始运行态上报失败且本地租约已过期: {}",
                            e
                        ))
                    ));
                }
            }
        }
    }

    let hb_handle = control_plane.cloned().map(|api_hb| {
        let stop_hb = internal_stop_rx.clone();
        let stop_tx_hb = internal_stop_tx.clone();
        let fencing_hb = fencing_abort_reason.clone();
        let rr_hb = rows_read.clone();
        let rw_hb = rows_written.clone();
        let bw_hb = bytes_written.clone();
        let dr_hb = dirty_rows.clone();
        let lag_hb = business_lag_ms.clone();
        let last_ev_hb = last_inc_event_ts_ms.clone();
        let tw_hb = throughput.clone();
        let cp_hb = cp_arc.clone();
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_secs(10));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            ticker.tick().await;
            loop {
                ticker.tick().await;
                if *stop_hb.borrow() {
                    break;
                }
                let (rps, bps) = if let Ok(tw) = tw_hb.lock() {
                    let r = tw.rates();
                    (r.rows_per_sec, r.bytes_per_sec)
                } else {
                    (0.0, 0.0)
                };
                let (hb_status, table_items, telem) = {
                    let cp_guard = cp_hb.lock().await;
                    let st = generic_task_status(&cp_guard);
                    let items = build_generic_table_status_items(&cp_guard, rps);
                    let last_ev_raw = last_ev_hb.load(Ordering::Relaxed);
                    let last_ev_opt = (last_ev_raw > 0).then_some(last_ev_raw);
                    let telem = build_generic_telemetry(&cp_guard, st, rps, bps, last_ev_opt);
                    (st, items, telem)
                };
                let cur_lag = if hb_status == "running_snapshot" {
                    0
                } else {
                    lag_hb.load(Ordering::Relaxed).max(0)
                };
                match api_hb
                    .report_status(&TaskStatusReport {
                        task_id,
                        run_id,
                        fencing_token,
                        worker_pid: Some(std::process::id()),
                        status: hb_status.to_string(),
                        rows_read: rr_hb.load(Ordering::Relaxed),
                        rows_written: rw_hb.load(Ordering::Relaxed),
                        bytes_written: bw_hb.load(Ordering::Relaxed),
                        dirty_rows: dr_hb.load(Ordering::Relaxed),
                        business_lag_ms: cur_lag,
                        transport_lag_ms: cur_lag,
                        backpressure_pct: 0.0,
                        rss_mb: 0.0,
                        error_summary: None,
                        table_statuses: table_items,
                        telemetry: Some(telem),
                    })
                    .await
                {
                    Ok(()) => {}
                    Err(ControlPlaneError::FencingRejected(msg)) => {
                        error!(
                            "Generic realtime heartbeat rejected by fencing task={} run={}: {}",
                            task_id, run_id, msg
                        );
                        *fencing_hb.lock().await = Some(format!("FENCING_CONFLICT: {}", msg));
                        let _ = stop_tx_hb.send(true);
                        break;
                    }
                    Err(e) => {
                        warn!(
                            "Generic realtime heartbeat failed task={} run={}: {}",
                            task_id, run_id, e
                        );
                        if api_hb.is_lease_expired() {
                            error!(
                                "Generic realtime local lease expired task={} run={}; self-fencing stream",
                                task_id, run_id
                            );
                            *fencing_hb.lock().await =
                                Some(api_hb.local_lease_expired_message(&format!(
                                    "通用实时流心跳失败且本地租约已过期: {}",
                                    e
                                )));
                            let _ = stop_tx_hb.send(true);
                            break;
                        }
                    }
                }
            }
        })
    });

    let cfg_cb = config.clone();
    let buffer_cb = buffer.clone();
    let buffered_cb = buffered_count.clone();
    let buffered_bytes_cb = buffered_bytes.clone();
    let latest_offset_cb = latest_offset.clone();
    let target_schemas_cb = target_schemas_arc.clone();
    let snapshotting_tables_cb = snapshotting_tables.clone();
    let cp_arc_cb = cp_arc.clone();
    let rows_read_cb = rows_read.clone();
    let rows_written_cb = rows_written.clone();
    let bytes_written_cb = bytes_written.clone();
    let dirty_rows_cb = dirty_rows.clone();
    let business_lag_cb = business_lag_ms.clone();
    let last_inc_event_ts_cb = last_inc_event_ts_ms.clone();
    let last_inc_received_cb = last_inc_received_ms.clone();
    let throughput_cb = throughput.clone();
    let last_flush_cb = last_flush.clone();
    let limiter_cb = limiter.clone();
    let limiter_aborted_cb = limiter_aborted.clone();
    let do_flush_cb = do_flush.clone();
    let cp_cb = control_plane.cloned();
    let stop_cb = internal_stop_rx.clone();
    let src_ds_id = source_ds.id;
    let src_engine_type = source_ds.engine_type;
    let tgt_engine_type = target_ds.engine_type;
    let adv_tgt_ts_prec = adv_tgt.timestamp_precision;
    let tgt_catalog_cb = tgt_catalog.clone();
    let warned_unmatched_tables: Arc<Mutex<HashSet<String>>> = Arc::new(Mutex::new(HashSet::new()));

    let mut on_message: StreamCallback<'_> = Box::new(move |msg: StreamMessage| {
        let cfg_m = cfg_cb.clone();
        let buffer_m = buffer_cb.clone();
        let buffered_m = buffered_cb.clone();
        let buffered_bytes_m = buffered_bytes_cb.clone();
        let latest_offset_m = latest_offset_cb.clone();
        let target_schemas_m = target_schemas_cb.clone();
        let snapshotting_tables_m = snapshotting_tables_cb.clone();
        let cp_arc_m = cp_arc_cb.clone();
        let rows_read_m = rows_read_cb.clone();
        let rows_written_m = rows_written_cb.clone();
        let bytes_written_m = bytes_written_cb.clone();
        let dirty_rows_m = dirty_rows_cb.clone();
        let business_lag_m = business_lag_cb.clone();
        let last_inc_event_ts_m = last_inc_event_ts_cb.clone();
        let last_inc_received_m = last_inc_received_cb.clone();
        let throughput_m = throughput_cb.clone();
        let last_flush_m = last_flush_cb.clone();
        let limiter_m = limiter_cb.clone();
        let limiter_aborted_m = limiter_aborted_cb.clone();
        let do_flush_m = do_flush_cb.clone();
        let cp_m = cp_cb.clone();
        let tgt_catalog_m = tgt_catalog_cb.clone();
        let mut stop_m = stop_cb.clone();
        let warned_unmatched_m = warned_unmatched_tables.clone();
        Box::pin(async move {
            match msg {
                StreamMessage::SnapshotTableStart {
                    resource,
                    total_rows,
                } => {
                    let primary_key =
                        generic_table_lookup_key(&resource.namespace, &resource.name);
                    let resolved_cp_key = {
                        let ts_guard = target_schemas_m.read().await;
                        let resolved_key = if ts_guard.contains_key(&primary_key) {
                            Some(primary_key.clone())
                        } else if resource.namespace.trim().is_empty() {
                            let alt = generic_table_lookup_key("_default", &resource.name);
                            ts_guard.contains_key(&alt).then_some(alt)
                        } else if resource.namespace.trim().eq_ignore_ascii_case("_default") {
                            let alt = generic_table_lookup_key("", &resource.name);
                            ts_guard.contains_key(&alt).then_some(alt)
                        } else {
                            None
                        };
                        resolved_key.and_then(|k| {
                            ts_guard
                                .get(&k)
                                .map(|(cp_key, _, _, _, _, _, _)| (k, cp_key.clone()))
                        })
                    };
                    if let Some((lookup_key, cp_key)) = resolved_cp_key {
                        if let Ok(mut g) = snapshotting_tables_m.write() {
                            g.insert(lookup_key);
                        }
                        let mut cp = cp_arc_m.lock().await;
                        cp.phase = TaskPhase::Snapshot;
                        if let Some(t) = cp.tables.get_mut(&cp_key) {
                            t.stage = TableStage::Snapshotting;
                            t.snapshot_total_rows = total_rows;
                            t.snapshot_done_rows = 0;
                        }
                    }
                }
                StreamMessage::SnapshotTableDone {
                    resource,
                    done_rows,
                } => {
                    let primary_key =
                        generic_table_lookup_key(&resource.namespace, &resource.name);
                    let resolved_cp_key = {
                        let ts_guard = target_schemas_m.read().await;
                        let resolved_key = if ts_guard.contains_key(&primary_key) {
                            Some(primary_key.clone())
                        } else if resource.namespace.trim().is_empty() {
                            let alt = generic_table_lookup_key("_default", &resource.name);
                            ts_guard.contains_key(&alt).then_some(alt)
                        } else if resource.namespace.trim().eq_ignore_ascii_case("_default") {
                            let alt = generic_table_lookup_key("", &resource.name);
                            ts_guard.contains_key(&alt).then_some(alt)
                        } else {
                            None
                        };
                        resolved_key.and_then(|k| {
                            ts_guard
                                .get(&k)
                                .map(|(cp_key, _, _, _, _, _, _)| (k, cp_key.clone()))
                        })
                    };
                    if let Some((lookup_key, cp_key)) = resolved_cp_key {
                        let has_buf = buffer_m.lock().await.has_buffered_rows(&lookup_key);
                        if has_buf {
                            do_flush_m(false).await?;
                            *last_flush_m.lock().await = Instant::now();
                        }
                        if let Ok(mut g) = snapshotting_tables_m.write() {
                            g.remove(&lookup_key);
                        }
                        let mut cp = cp_arc_m.lock().await;
                        if let Some(t) = cp.tables.get_mut(&cp_key) {
                            if !matches!(t.stage, TableStage::PausedError | TableStage::Failed) {
                                t.stage = TableStage::Streaming;
                            }
                            t.snapshot_done_rows = t.snapshot_done_rows.max(done_rows);
                            t.snapshot_total_rows =
                                t.snapshot_total_rows.max(t.snapshot_done_rows);
                        }
                    }
                }
                StreamMessage::SnapshotAllDone => {
                    {
                        let mut cp = cp_arc_m.lock().await;
                        cp.phase = TaskPhase::Incremental;
                        for t in cp.tables.values_mut() {
                            if matches!(
                                t.stage,
                                TableStage::PendingSnapshot | TableStage::Snapshotting
                            ) {
                                t.stage = TableStage::Streaming;
                            }
                        }
                    }
                    if let Ok(mut g) = snapshotting_tables_m.write() {
                        g.clear();
                    }
                    do_flush_m(false).await?;
                    *last_flush_m.lock().await = Instant::now();
                    if let Some(ref api) = cp_m {
                        let (rps, bps) = if let Ok(tw) = throughput_m.lock() {
                            let r = tw.rates();
                            (r.rows_per_sec, r.bytes_per_sec)
                        } else {
                            (0.0, 0.0)
                        };
                        let (table_items, telem) = {
                            let cp_guard = cp_arc_m.lock().await;
                            let items = build_generic_table_status_items(&cp_guard, rps);
                            let last_ev_raw = last_inc_event_ts_m.load(Ordering::Relaxed);
                            let last_ev_opt = (last_ev_raw > 0).then_some(last_ev_raw);
                            let telem = build_generic_telemetry(
                                &cp_guard,
                                "running_incremental",
                                rps,
                                bps,
                                last_ev_opt,
                            );
                            (items, telem)
                        };
                        let cur_lag = business_lag_m.load(Ordering::Relaxed).max(0);
                        let _ = api
                            .report_status(&TaskStatusReport {
                                task_id,
                                run_id,
                                fencing_token,
                                worker_pid: Some(std::process::id()),
                                status: "running_incremental".to_string(),
                                rows_read: rows_read_m.load(Ordering::Relaxed),
                                rows_written: rows_written_m.load(Ordering::Relaxed),
                                bytes_written: bytes_written_m.load(Ordering::Relaxed),
                                dirty_rows: dirty_rows_m.load(Ordering::Relaxed),
                                business_lag_ms: cur_lag,
                                transport_lag_ms: cur_lag,
                                backpressure_pct: 0.0,
                                rss_mb: 0.0,
                                error_summary: None,
                                table_statuses: table_items,
                                telemetry: Some(telem),
                            })
                            .await;
                    }
                }
                StreamMessage::Change(ev) => {
                    if cfg_m.source.filtered_ops.contains(&ev.op) {
                        return Ok(());
                    }
                    let primary_key = generic_table_lookup_key(&ev.source_db, &ev.source_table);
                    let entry_snap = {
                        let ts_guard = target_schemas_m.read().await;
                        let resolved_key = if ts_guard.contains_key(&primary_key) {
                            Some(primary_key.clone())
                        } else if ev.source_db.trim().is_empty() {
                            let alt = generic_table_lookup_key("_default", &ev.source_table);
                            ts_guard.contains_key(&alt).then_some(alt)
                        } else if ev.source_db.trim().eq_ignore_ascii_case("_default") {
                            let alt = generic_table_lookup_key("", &ev.source_table);
                            ts_guard.contains_key(&alt).then_some(alt)
                        } else {
                            None
                        };
                        resolved_key.and_then(|k| {
                            ts_guard.get(&k).map(
                                |(_, _, _, tgt_schema, row_filter, excl_cols, table_mappings)| {
                                    (
                                        k,
                                        tgt_schema.clone(),
                                        row_filter.clone(),
                                        excl_cols.clone(),
                                        table_mappings.clone(),
                                    )
                                },
                            )
                        })
                    };
                    let Some((key, tgt_schema, row_filter, excl_cols, table_mappings)) = entry_snap
                    else {
                        let first_seen = warned_unmatched_m
                            .lock()
                            .await
                            .insert(primary_key.clone());
                        if first_seen {
                            warn!(
                                "Generic realtime event for unmatched source table {}.{} (lookup_key={}) — not in configured target_schemas",
                                ev.source_db, ev.source_table, primary_key
                            );
                            if let Some(ref api) = cp_m {
                                api.report_log_line(
                                    task_id,
                                    run_id,
                                    fencing_token,
                                    "WARN",
                                    format!(
                                        "收到未匹配目标映射的源表事件 {}.{} (请检查库表名或大小写规则)",
                                        ev.source_db, ev.source_table
                                    ),
                                )
                                .await;
                            }
                        }
                        if cfg_m.runtime.write_error_policy != WriteErrorPolicy::Ignore {
                            return Err(anyhow!(
                                "{} 收到未匹配目标映射的源表事件 {}.{}，拒绝静默丢弃并推进 offset",
                                crate::realtime::FATAL_POLICY_PREFIX,
                                ev.source_db,
                                ev.source_table
                            ));
                        }
                        return Ok(());
                    };
                    {
                        let (eff_op, raw_row) = if let Some(ref rf) = row_filter {
                            match ev.op {
                                DmlOp::Delete => {
                                    let b = ev.before_row.unwrap_or(ev.row);
                                    match rf.eval(&b) {
                                        Some(false) => return Ok(()),
                                        Some(true) => (DmlOp::Delete, b),
                                        // Delete carrying only PK (e.g. partial delete) cannot evaluate non-PK filter;
                                        // forward delete idempotently so target never retains ghost rows.
                                        None => (DmlOp::Delete, b),
                                    }
                                }
                                DmlOp::Update => {
                                    let after_ok = rf.eval(&ev.row).ok_or_else(|| {
                                        anyhow!(
                                            "{} where_filter 引用列在 {}.{} UPDATE after 行中缺失，拒绝静默放行",
                                            crate::realtime::FATAL_POLICY_PREFIX,
                                            ev.source_db,
                                            ev.source_table
                                        )
                                    })?;
                                    let before_ok = match ev.before_row.as_ref() {
                                        Some(b) => rf.eval(b).ok_or_else(|| {
                                            anyhow!(
                                                "{} where_filter 引用列在 {}.{} UPDATE before 行中缺失，拒绝静默放行",
                                                crate::realtime::FATAL_POLICY_PREFIX,
                                                ev.source_db,
                                                ev.source_table
                                            )
                                        })?,
                                        None => true,
                                    };
                                    match (before_ok, after_ok) {
                                        (false, false) => return Ok(()),
                                        (true, false) => {
                                            // Row left filter predicate: emit Delete using before_row if present,
                                            // or ev.row (which carries PKs) when source lacks before-image (G-04).
                                            let del_row = ev.before_row.unwrap_or(ev.row);
                                            (DmlOp::Delete, del_row)
                                        }
                                        (false, true) => (DmlOp::Insert, ev.row),
                                        (true, true) => (DmlOp::Update, ev.row),
                                    }
                                }
                                DmlOp::Insert => {
                                    let ok = rf.eval(&ev.row).ok_or_else(|| {
                                        anyhow!(
                                            "{} where_filter 引用列在 {}.{} INSERT 行中缺失，拒绝静默放行",
                                            crate::realtime::FATAL_POLICY_PREFIX,
                                            ev.source_db,
                                            ev.source_table
                                        )
                                    })?;
                                    if !ok {
                                        return Ok(());
                                    }
                                    (DmlOp::Insert, ev.row)
                                }
                            }
                        } else {
                            let r = match ev.op {
                                DmlOp::Delete => ev.before_row.unwrap_or(ev.row),
                                _ => ev.row,
                            };
                            (ev.op, r)
                        };
                        rows_read_m.fetch_add(1, Ordering::Relaxed);
                        // Apply excluded_columns BEFORE column rename so exclusions always match
                        // source column names; propagate configured timezone & skip_absent_source_cols
                        // for partial Update/Delete payloads.
                        let pre_mapped_row = if excl_cols.is_empty() {
                            raw_row
                        } else {
                            let mut cols = Vec::with_capacity(raw_row.columns.len());
                            let mut vals = Vec::with_capacity(raw_row.values.len());
                            for (c, v) in raw_row.columns.into_iter().zip(raw_row.values)
                            {
                                if !excl_cols.iter().any(|ex| ex.eq_ignore_ascii_case(&c)) {
                                    cols.push(c);
                                    vals.push(v);
                                }
                            }
                            RowRecord {
                                columns: cols,
                                values: vals,
                            }
                        };
                        let eff_tz = if cfg_m.source.timezone.trim().is_empty() {
                            "Asia/Shanghai"
                        } else {
                            cfg_m.source.timezone.as_str()
                        };
                        let mapped = if !table_mappings.is_empty() {
                            let filtered_mappings: Vec<_> = if excl_cols.is_empty() {
                                table_mappings.clone()
                            } else {
                                table_mappings
                                    .iter()
                                    .filter(|m| {
                                        !m.source_column.as_deref().is_some_and(|sc| {
                                            let trimmed = sc.trim();
                                            if excl_cols
                                                .iter()
                                                .any(|ex| ex.eq_ignore_ascii_case(trimmed))
                                            {
                                                return true;
                                            }
                                            if trimmed.starts_with('$') {
                                                if let Ok(jp) =
                                                    rustcdc_protocol::JsonPath::parse(trimmed)
                                                {
                                                    if let Some(root_col) = jp.root_column() {
                                                        return excl_cols.iter().any(|ex| {
                                                            ex.eq_ignore_ascii_case(root_col)
                                                        });
                                                    }
                                                }
                                            }
                                            false
                                        })
                                    })
                                    .cloned()
                                    .collect()
                            };
                            apply_field_mappings_with_options_at_tz(
                                &pre_mapped_row,
                                &filtered_mappings,
                                "",
                                None,
                                &BTreeMap::new(),
                                matches!(eff_op, DmlOp::Update | DmlOp::Delete),
                                eff_tz,
                            )?
                        } else {
                            pre_mapped_row
                        };
                        let Some(prepared) = prepare_realtime_target_row_with_ds(
                            &mapped,
                            Some(src_ds_id),
                            &ev.source_db,
                            &ev.source_table,
                            eff_op,
                            ev.event_ts_ms,
                            cfg_m.target.case_strategy,
                            &[],
                            Some(&tgt_schema),
                            not_null_enforcer,
                            &cfg_m.target.system_metadata,
                            eff_tz,
                        )? else {
                            return Ok(());
                        };
                        let rb = estimate_row_bytes(&prepared);
                        if limiter_aborted_m.load(Ordering::Acquire)
                            || !limiter_m.acquire_cancellable(1, rb, &mut stop_m).await
                        {
                            // Abort current connector batch immediately so the connector CANNOT emit
                            // StreamMessage::Offset past dropped/unbuffered events on graceful stop!
                            limiter_aborted_m.store(true, Ordering::Release);
                            return Err(anyhow!("GENERIC_STOP_SIGNAL"));
                        }
                        let is_snap_row = snapshotting_tables_m
                            .read()
                            .map(|g| g.contains(&key))
                            .unwrap_or(false);
                        if !is_snap_row && ev.event_ts_ms > 0 {
                            let now_ms = Utc::now().timestamp_millis();
                            let lag = (now_ms - ev.event_ts_ms).max(0);
                            business_lag_m.store(lag, Ordering::Relaxed);
                            last_inc_event_ts_m.store(ev.event_ts_ms, Ordering::Relaxed);
                            last_inc_received_m.store(now_ms, Ordering::Relaxed);
                        }
                        buffer_m
                            .lock()
                            .await
                            .push_unsealed_tagged(key, eff_op, prepared, is_snap_row);
                        let cur = buffered_m.fetch_add(1, Ordering::Relaxed) + 1;
                        let cur_bytes = buffered_bytes_m.fetch_add(rb as u64, Ordering::Relaxed) + rb as u64;
                        let need_time_flush = last_flush_m.lock().await.elapsed() >= flush_interval;
                        if cur >= batch_size_cap || cur_bytes >= batch_bytes_cap || need_time_flush {
                            do_flush_m(false).await?;
                            *last_flush_m.lock().await = Instant::now();
                        }
                    }
                }
                StreamMessage::Ddl {
                    resource,
                    sql,
                    event_ts_ms: _,
                } => {
                    let primary_key = generic_table_lookup_key(&resource.namespace, &resource.name);
                    let ddl_entry = {
                        let ts_guard = target_schemas_m.read().await;
                        let resolved_key = if ts_guard.contains_key(&primary_key) {
                            Some(primary_key.clone())
                        } else if resource.namespace.trim().is_empty() {
                            let alt = generic_table_lookup_key("_default", &resource.name);
                            ts_guard.contains_key(&alt).then_some(alt)
                        } else if resource.namespace.trim().eq_ignore_ascii_case("_default") {
                            let alt = generic_table_lookup_key("", &resource.name);
                            ts_guard.contains_key(&alt).then_some(alt)
                        } else {
                            None
                        };
                        resolved_key.and_then(|k| {
                            ts_guard
                                .get(&k)
                                .map(|(cp_key, src_res, tgt_res, tgt_schema, _, _, _)| {
                                    (
                                        k,
                                        cp_key.clone(),
                                        src_res.clone(),
                                        tgt_res.clone(),
                                        tgt_schema.clone(),
                                    )
                                })
                        })
                    };
                    let Some((key, cp_key_ddl, src_res, tgt_res, tgt_schema)) = ddl_entry else {
                        return Ok(());
                    };

                    // Flush all buffered pre-DDL DML events BEFORE mutating target table schema!
                    do_flush_m(false).await?;
                    *last_flush_m.lock().await = Instant::now();

                    let ops = translate_ddl_with_source_engine(
                        src_engine_type,
                        &sql,
                        &src_res.namespace,
                        &tgt_res.namespace,
                        &tgt_res.name,
                        tgt_engine_type,
                        cfg_m.target.case_strategy,
                        &cfg_m.runtime.ddl_policy,
                        adv_tgt_ts_prec,
                        Some(&cfg_m.target),
                        &tgt_schema.primary_keys,
                        Some(&tgt_schema),
                    );
                    for op in ops {
                        match op.action {
                            DdlAction::Ignore => {
                                info!(
                                    "Generic realtime DDL ignored by policy on {}.{}: {}",
                                    src_res.namespace, src_res.name, op.description
                                );
                                if let Some(ref api) = cp_m {
                                    let _ = api
                                        .report_ddl_audit(&DdlAuditReport {
                                            task_id,
                                            fencing_token,
                                            source_db: src_res.namespace.clone(),
                                            source_table: src_res.name.clone(),
                                            ddl_type: format!("{:?}", op.kind),
                                            source_ddl: sql.clone(),
                                            target_ddl: op.target_sql.clone(),
                                            policy_applied: "ignore".to_string(),
                                            status: "ignored".to_string(),
                                            error_message: Some(op.description.clone()),
                                        })
                                        .await;
                                }
                            }
                            DdlAction::ErrorStop => {
                                let reason = format!(
                                    "{} 实时同步 DDL 策略阻断 ({}.{}): {} | source_ddl={}",
                                    crate::realtime::FATAL_POLICY_PREFIX,
                                    src_res.namespace,
                                    src_res.name,
                                    op.description,
                                    sql
                                );
                                if let Some(ref api) = cp_m {
                                    let _ = api
                                        .report_ddl_audit(&DdlAuditReport {
                                            task_id,
                                            fencing_token,
                                            source_db: src_res.namespace.clone(),
                                            source_table: src_res.name.clone(),
                                            ddl_type: format!("{:?}", op.kind),
                                            source_ddl: sql.clone(),
                                            target_ddl: op.target_sql.clone(),
                                            policy_applied: "error_stop".to_string(),
                                            status: "blocked".to_string(),
                                            error_message: Some(reason.clone()),
                                        })
                                        .await;
                                }
                                return Err(anyhow!("{}", reason));
                            }
                            DdlAction::AutoApply => {
                                let Some(target_sql) = op.target_sql.clone() else {
                                    continue;
                                };
                                let rename_new_tgt_res = if op.kind == DdlEventKind::RenameTable {
                                    op.new_source_table.as_ref().map(|(new_sdb, new_stbl)| {
                                        let (ntdb, nttbl) = resolve_target_names(
                                            new_sdb,
                                            new_stbl,
                                            &cfg_m.target,
                                        );
                                        ResourceId::new(&ntdb, &nttbl)
                                    })
                                } else {
                                    None
                                };
                                let (exec_res, executed_sql) =
                                    crate::realtime::execute_catalog_ddl_with_doris_fallbacks(
                                        tgt_catalog_m.as_ref(),
                                        tgt_engine_type,
                                        &op.kind,
                                        &tgt_res,
                                        &target_sql,
                                    )
                                    .await;
                                match exec_res {
                                    Ok(executed) => {
                                        info!(
                                            "Generic realtime DDL applied on {:?} {}.{} (executed={}): {}",
                                            tgt_engine_type,
                                            tgt_res.namespace,
                                            tgt_res.name,
                                            executed,
                                            executed_sql
                                        );
                                        let new_tgt_res = rename_new_tgt_res
                                            .clone()
                                            .unwrap_or_else(|| tgt_res.clone());
                                        if executed {
                                            let fresh_ts = if op.kind != DdlEventKind::DropTable {
                                                tgt_catalog_m
                                                    .introspect_schema(&new_tgt_res)
                                                    .await
                                                    .ok()
                                            } else {
                                                None
                                            };
                                            let mut ts_guard = target_schemas_m.write().await;
                                            let mut cp_guard = cp_arc_m.lock().await;
                                            apply_generic_ddl_to_caches(
                                                &mut ts_guard,
                                                &mut cp_guard,
                                                &key,
                                                &cp_key_ddl,
                                                &op.kind,
                                                op.new_source_table.as_ref(),
                                                &new_tgt_res,
                                                fresh_ts,
                                            );
                                        }
                                        if let Some(ref api) = cp_m {
                                            let _ = api
                                                .report_ddl_audit(&DdlAuditReport {
                                                    task_id,
                                                    fencing_token,
                                                    source_db: src_res.namespace.clone(),
                                                    source_table: src_res.name.clone(),
                                                    ddl_type: format!("{:?}", op.kind),
                                                    source_ddl: sql.clone(),
                                                    target_ddl: Some(executed_sql),
                                                    policy_applied: "auto_apply".to_string(),
                                                    status: if executed {
                                                        "applied".to_string()
                                                    } else {
                                                        "ignored".to_string()
                                                    },
                                                    error_message: None,
                                                })
                                                .await;
                                        }
                                    }
                                    Err(e) => {
                                        let err_s = format!("{:#}", e);
                                        let err_cause =
                                            crate::realtime::format_ddl_error_cause(&e);
                                        let (idempotent_confirmed, refreshed_ts) =
                                            crate::realtime::confirm_ddl_idempotent_replay_on_catalog(
                                                tgt_catalog_m.as_ref(),
                                                &op.kind,
                                                &tgt_res,
                                                rename_new_tgt_res.as_ref(),
                                                &executed_sql,
                                                &err_cause,
                                            )
                                            .await;
                                        if idempotent_confirmed {
                                            warn!(
                                                "Generic realtime DDL {:?} on {:?} {}.{} already applied on target during replay ({}); refreshing target schema and continuing",
                                                op.kind,
                                                tgt_engine_type,
                                                tgt_res.namespace,
                                                tgt_res.name,
                                                err_s
                                            );
                                            let new_tgt_res = rename_new_tgt_res
                                                .clone()
                                                .unwrap_or_else(|| tgt_res.clone());
                                            let mut ts_guard = target_schemas_m.write().await;
                                            let mut cp_guard = cp_arc_m.lock().await;
                                            apply_generic_ddl_to_caches(
                                                &mut ts_guard,
                                                &mut cp_guard,
                                                &key,
                                                &cp_key_ddl,
                                                &op.kind,
                                                op.new_source_table.as_ref(),
                                                &new_tgt_res,
                                                refreshed_ts,
                                            );
                                            if let Some(ref api) = cp_m {
                                                let _ = api
                                                    .report_ddl_audit(&DdlAuditReport {
                                                        task_id,
                                                        fencing_token,
                                                        source_db: src_res.namespace.clone(),
                                                        source_table: src_res.name.clone(),
                                                        ddl_type: format!("{:?}", op.kind),
                                                        source_ddl: sql.clone(),
                                                        target_ddl: Some(executed_sql),
                                                        policy_applied: "auto_apply".to_string(),
                                                        status: "applied_idempotent".to_string(),
                                                        error_message: Some(err_s),
                                                    })
                                                    .await;
                                            }
                                        } else {
                                            match evaluate_ddl_error(
                                                cfg_m.runtime.ddl_policy.error_policy,
                                                &err_cause,
                                            ) {
                                                DdlErrorDecision::Ignore => {
                                                    warn!(
                                                        "Generic realtime DDL error ignored by policy ({:?}) on {}.{}: {} | sql={}",
                                                        cfg_m.runtime.ddl_policy.error_policy,
                                                        tgt_res.namespace,
                                                        tgt_res.name,
                                                        err_s,
                                                        executed_sql
                                                    );
                                                    if let Ok(fresh_ts) =
                                                        tgt_catalog_m.introspect_schema(&tgt_res).await
                                                    {
                                                        let mut ts_guard =
                                                            target_schemas_m.write().await;
                                                        if let Some(entry) = ts_guard.get_mut(&key)
                                                        {
                                                            entry.3 = fresh_ts;
                                                        }
                                                    }
                                                    if let Some(ref api) = cp_m {
                                                        let _ = api
                                                            .report_ddl_audit(&DdlAuditReport {
                                                                task_id,
                                                                fencing_token,
                                                                source_db: src_res
                                                                    .namespace
                                                                    .clone(),
                                                                source_table: src_res.name.clone(),
                                                                ddl_type: format!("{:?}", op.kind),
                                                                source_ddl: sql.clone(),
                                                                target_ddl: Some(executed_sql),
                                                                policy_applied: "auto_apply"
                                                                    .to_string(),
                                                                status: "ignored".to_string(),
                                                                error_message: Some(err_s),
                                                            })
                                                            .await;
                                                    }
                                                }
                                                DdlErrorDecision::Fail => {
                                                    if let Some(ref api) = cp_m {
                                                        let _ = api
                                                            .report_ddl_audit(&DdlAuditReport {
                                                                task_id,
                                                                fencing_token,
                                                                source_db: src_res
                                                                    .namespace
                                                                    .clone(),
                                                                source_table: src_res.name.clone(),
                                                                ddl_type: format!("{:?}", op.kind),
                                                                source_ddl: sql.clone(),
                                                                target_ddl: Some(
                                                                    executed_sql.clone(),
                                                                ),
                                                                policy_applied: "auto_apply"
                                                                    .to_string(),
                                                                status: "failed".to_string(),
                                                                error_message: Some(err_s.clone()),
                                                            })
                                                            .await;
                                                    }
                                                    return Err(anyhow!(
                                                        "目标端执行在线 DDL 失败 ({:?} {}.{}): {} | sql={}",
                                                        tgt_engine_type,
                                                        tgt_res.namespace,
                                                        tgt_res.name,
                                                        err_s,
                                                        executed_sql
                                                    ));
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
                StreamMessage::Dirty {
                    resource,
                    reason,
                    raw_sample,
                } => {
                    rows_read_m.fetch_add(1, Ordering::Relaxed);
                    let new_dirty = dirty_rows_m.fetch_add(1, Ordering::Relaxed) + 1;
                    if let Some(ref api) = cp_m {
                        let _ = api
                            .report_dirty_record(&DirtyRecordReport {
                                task_id,
                                run_id,
                                fencing_token,
                                source_db: resource.namespace.clone(),
                                source_table: resource.name.clone(),
                                reason: reason.clone(),
                                raw_sample,
                                doris_error_url: None,
                            })
                            .await;
                    }
                    check_generic_dirty_limit(
                        cfg_m.runtime.write_error_policy,
                        max_dirty_rows,
                        new_dirty,
                        &format!("源端消息解析失败 ({}): {}", resource, reason),
                    )?;
                }
                StreamMessage::Offset(off) => {
                    if limiter_aborted_m.load(Ordering::Acquire) {
                        return Err(anyhow!("GENERIC_STOP_SIGNAL"));
                    }
                    *latest_offset_m.lock().await = Some(off.clone());
                    buffer_m.lock().await.seal_at_offset(off);
                    // PG-01 Durable Flush Barrier: synchronously flush all buffered rows AND persist
                    // checkpoint WAL before returning Ok(()) so sources never advance server-side
                    // offsets (e.g. PostgreSQL replication slot LSN) past unflushed/unpersisted rows.
                    do_flush_m(false).await?;
                    *last_flush_m.lock().await = Instant::now();
                }
                StreamMessage::Heartbeat { .. } => {
                    let now_ms = Utc::now().timestamp_millis();
                    let last_rx = last_inc_received_m.load(Ordering::Relaxed);
                    if buffered_m.load(Ordering::Relaxed) == 0
                        && (last_rx == 0 || now_ms.saturating_sub(last_rx) >= 5_000)
                    {
                        business_lag_m.store(0, Ordering::Relaxed);
                    }
                    if last_flush_m.lock().await.elapsed() >= flush_interval {
                        do_flush_m(false).await?;
                        *last_flush_m.lock().await = Instant::now();
                    }
                }
            }
            Ok(())
        })
    });

    let stream_initial_offset = cp_arc.lock().await.source_offset.clone().or(initial_offset);
    let stream_res = src_stream
        .run_stream(
            &resources,
            stream_initial_offset,
            &mut on_message,
            internal_stop_rx.clone(),
        )
        .await;

    drop(_stop_bridge_guard);
    if let Some(h) = hb_handle {
        h.abort();
    }

    // If background heartbeat tripped fencing/lease loss, abort immediately without flushing stale writes
    if let Some(fencing_msg) = fencing_abort_reason.lock().await.clone() {
        return Err(anyhow!("{}", fencing_msg));
    }

    // Final flush on clean shutdown:
    // - On normal `stream_res.is_ok()`, always flush buffered rows & final offset.
    // - On `GENERIC_STOP_SIGNAL` (mid-page rate-limiter abort before connector emitted `StreamMessage::Offset`),
    //   skip flushing un-offset partial batches in Append mode to avoid duplicate rows on restart replay!
    let stopped_via_limiter = stream_res
        .as_ref()
        .err()
        .is_some_and(|e| e.to_string().contains("GENERIC_STOP_SIGNAL"));
    if stream_res.is_ok() || stopped_via_limiter {
        let should_flush_on_stop = if stream_res.is_ok()
            || config.target.write_mode == rustcdc_protocol::WriteMode::Upsert
        {
            true
        } else {
            let cur_off = latest_offset.lock().await.clone();
            let last_off = last_persisted_offset.lock().await.clone();
            cur_off != last_off
        };
        if should_flush_on_stop {
            let sealed_only = stopped_via_limiter
                && config.target.write_mode != rustcdc_protocol::WriteMode::Upsert;
            do_flush(sealed_only).await?;
        }
        // Report terminal drain/pause status to control plane so rolling restarts never wait 60s
        // for a false disconnect alarm (G-04).
        if let Some(api) = control_plane {
            let (exit_status, exit_msg) = generic_stop_exit_status(wal_dir, task_id);
            let table_items: Vec<TableStatusReportItem> = {
                let cp_guard = cp_arc.lock().await;
                build_generic_table_status_items(&cp_guard, 0.0)
            };
            let _ = api
                .report_status(&TaskStatusReport {
                    task_id,
                    run_id,
                    fencing_token,
                    worker_pid: Some(std::process::id()),
                    status: exit_status.to_string(),
                    rows_read: rows_read.load(Ordering::Relaxed),
                    rows_written: rows_written.load(Ordering::Relaxed),
                    bytes_written: bytes_written.load(Ordering::Relaxed),
                    dirty_rows: dirty_rows.load(Ordering::Relaxed),
                    business_lag_ms: 0,
                    transport_lag_ms: 0,
                    backpressure_pct: 0.0,
                    rss_mb: 0.0,
                    error_summary: None,
                    table_statuses: table_items,
                    telemetry: None,
                })
                .await;
            api.report_log_line(task_id, run_id, fencing_token, "INFO", exit_msg)
                .await;
        }
    } else {
        stream_res?;
    }

    info!(
        "Generic realtime pipeline stopped cleanly task={} run={}",
        task_id, run_id
    );
    Ok(())
}
