use super::*;

/// Strict `YYYY-MM-DD` date literal detector (avoids misclassifying negative numbers like `-100`
/// or UUID strings containing `-` as DATE watermarks).
pub(super) fn is_iso_date_literal(raw: &str) -> bool {
    let b = raw.trim().as_bytes();
    b.len() == 10
        && b[4] == b'-'
        && b[7] == b'-'
        && b[0..4].iter().all(|c| c.is_ascii_digit())
        && b[5..7].iter().all(|c| c.is_ascii_digit())
        && b[8..10].iter().all(|c| c.is_ascii_digit())
}

/// Strict `YYYY-MM-DD[ T]HH:MM:SS...` datetime literal detector.
pub(super) fn is_iso_datetime_literal(raw: &str) -> bool {
    let s = raw.trim();
    let b = s.as_bytes();
    b.len() >= 19
        && is_iso_date_literal(&s[..10])
        && (b[10] == b' ' || b[10] == b'T')
        && b[13] == b':'
        && b[16] == b':'
        && b[11..13].iter().all(|c| c.is_ascii_digit())
        && b[14..16].iter().all(|c| c.is_ascii_digit())
        && b[17..19].iter().all(|c| c.is_ascii_digit())
}

#[cfg(test)]
pub(super) fn build_doris_watermark_where(
    col: &str,
    prev_wm: Option<&str>,
    upper_wm: Option<&str>,
    cutoff: Option<&str>,
    lookback_secs: u64,
    extra_filter: Option<&str>,
) -> Option<String> {
    build_doris_watermark_where_with_options(
        col,
        prev_wm,
        upper_wm,
        cutoff,
        lookback_secs,
        extra_filter,
        false,
    )
}

/// Escapes a Doris SQL watermark literal, neutralizing `\` before `'` so backslash-escaped
/// quotes can never break out of single-quoted SQL literals.
#[cfg(test)]
pub(super) fn format_doris_sql_literal(val: &str, is_integer: bool) -> Result<String> {
    if is_integer {
        let parsed = val.trim().parse::<i128>().map_err(|_| {
            anyhow!(
                "{} 非法的整数水位值: {:?}",
                FATAL_POLICY_PREFIX,
                val
            )
        })?;
        Ok(parsed.to_string())
    } else {
        Ok(format!(
            "'{}'",
            val.replace('\\', "\\\\").replace('\'', "''")
        ))
    }
}

pub(super) fn build_doris_watermark_where_with_options(
    col: &str,
    prev_wm: Option<&str>,
    upper_wm: Option<&str>,
    cutoff: Option<&str>,
    lookback_secs: u64,
    extra_filter: Option<&str>,
    inclusive_datetime_when_no_lookback: bool,
) -> Option<String> {
    let esc_col = col.replace('`', "``");
    let quote_lit = |v: &str| format!("'{}'", v.replace('\\', "\\\\").replace('\'', "''"));
    let mut parts: Vec<String> = Vec::new();
    if let Some(prev) = prev_wm {
        let is_datetime = is_iso_datetime_literal(prev);
        let is_date = is_iso_date_literal(prev);
        if lookback_secs > 0 && is_datetime {
            let base = format!(
                "`{}` >= DATE_SUB({}, INTERVAL {} SECOND)",
                esc_col,
                quote_lit(prev),
                lookback_secs
            );
            if let Some(c) = cutoff {
                parts.push(format!("({}) AND `{}` > {}", base, esc_col, quote_lit(c)));
            } else {
                parts.push(base);
            }
        } else if is_date || (is_datetime && inclusive_datetime_when_no_lookback) {
            // DATE granularity (and DATETIME on idempotent PK/Unique targets when lookback=0)
            // can receive late commits sharing the exact same watermark value; use >= unless pinned at initial cutoff.
            if cutoff.is_some_and(|c| c == prev) {
                parts.push(format!("`{}` > {}", esc_col, quote_lit(prev)));
            } else {
                parts.push(format!("`{}` >= {}", esc_col, quote_lit(prev)));
            }
        } else {
            parts.push(format!("`{}` > {}", esc_col, quote_lit(prev)));
        }
    }
    // Bound upper watermark to the exact value snapshotted before SELECT so rows arriving
    // mid-poll with wm > upper_wm are never skipped when checkpoint advances to upper_wm.
    if let Some(upper) = upper_wm {
        parts.push(format!("`{}` <= {}", esc_col, quote_lit(upper)));
    }
    if let Some(ef) = extra_filter.map(str::trim).filter(|s| !s.is_empty()) {
        parts.push(format!("({})", ef));
    }
    if parts.is_empty() {
        None
    } else {
        Some(parts.join(" AND "))
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn prepare_doris_watermark_table_meta(
    source_ds: &DataSourceSpec,
    target_ds: &DataSourceSpec,
    doris_src: &DorisSqlClient,
    sink_client: &RealtimeSinkClient,
    config: &RealtimeTaskConfig,
    adv: &EffectiveAdvancedParams,
    scope_matcher: &CompiledScopeMatcher,
    wm_col: &str,
    lookback_window_secs: u64,
    sdb: &str,
    stbl: &str,
) -> Result<TableRuntimeMeta> {
    let src_schema = doris_src.introspect_table_schema(sdb, stbl).await?;
    let (tdb, ttbl) = resolve_target_names(sdb, stbl, &config.target);
    let override_cfg = config
        .target
        .table_overrides
        .iter()
        .find(|o| o.source_db.eq_ignore_ascii_case(sdb) && o.source_table.eq_ignore_ascii_case(stbl))
        .cloned();
    let eff_rep_num = match sink_client {
        RealtimeSinkClient::Doris { sql: dc, .. } => {
            dc.detect_effective_replication_num(adv.doris_replication_num)
                .await
        }
        RealtimeSinkClient::Mysql(_) | RealtimeSinkClient::Generic { .. } => {
            adv.doris_replication_num
        }
    };
    let effective_mappings = effective_realtime_table_mappings(config, override_cfg.as_ref()).to_vec();
    let ddl_schema = if !effective_mappings.is_empty() {
        project_realtime_single_table_schema(&src_schema, &effective_mappings)
    } else {
        src_schema.clone()
    };
    let create_opts = CreateTableOptions {
        source_engine: EngineType::Doris,
        target_engine: target_ds.engine_type,
        target_db: tdb.clone(),
        target_table: ttbl.clone(),
        case_strategy: config.target.case_strategy,
        system_metadata: config.target.system_metadata.clone(),
        doris_buckets: override_cfg
            .as_ref()
            .and_then(|o| o.buckets.clone())
            .unwrap_or_else(|| adv.doris_buckets.clone()),
        doris_replication_num: eff_rep_num,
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
    let allow_create = config.runtime.ddl_policy.create_table == DdlAction::AutoApply;
    let (target_schema, target_existed) = match sink_client {
        RealtimeSinkClient::Mysql(mc) => {
            let mut existed = true;
            if allow_create {
                mc.ensure_database(&tdb).await?;
                if mc.introspect_table_schema(&tdb, &ttbl).await.is_err() {
                    existed = false;
                    mc.execute_sql(&built.ddl).await?;
                }
            }
            (mc.introspect_table_schema(&tdb, &ttbl).await?, existed)
        }
        RealtimeSinkClient::Doris { sql: dc, .. } => {
            let mut existed = true;
            if allow_create {
                dc.ensure_database(&tdb).await?;
                if !dc.table_exists(&tdb, &ttbl).await? {
                    existed = false;
                    dc.execute_sql(&built.ddl).await?;
                }
            }
            (dc.introspect_table_schema(&tdb, &ttbl).await?, existed)
        }
        RealtimeSinkClient::Generic { catalog, .. } => {
            let res = rustcdc_protocol::ResourceId::new(&tdb, &ttbl);
            let pre_existing = catalog.introspect_schema(&res).await.ok();
            let existed = pre_existing.as_ref().is_some_and(|s| !s.columns.is_empty());
            if allow_create && !existed {
                catalog.ensure_resource(&res, &ddl_schema, &create_opts).await?;
            }
            let sc = catalog
                .introspect_schema(&res)
                .await
                .unwrap_or_else(|_| TableSchema {
                    database: tdb.clone(),
                    table: ttbl.clone(),
                    columns: ddl_schema.columns.clone(),
                    primary_keys: ddl_schema.primary_keys.clone(),
                    unique_keys: Vec::new(),
                    comment: None,
                    table_model: None,
                });
            (sc, existed)
        }
    };
    let target_schema = if target_existed {
        reconcile_existing_target_columns(
            EngineType::Doris,
            target_ds.engine_type,
            sink_client,
            &src_schema,
            &ddl_schema,
            target_schema,
            &effective_mappings,
            override_cfg.as_ref(),
            config,
            adv,
        )
        .await?
    } else {
        target_schema
    };
    let target_is_unique = target_schema.is_doris_unique();
    let effective_append = config.target.write_mode == WriteMode::Append
        || (target_ds.engine_type == EngineType::Doris && !target_is_unique);
    if lookback_window_secs > 0 && effective_append {
        return Err(anyhow!(
            "{} 目标表 {}.{} 为 Append/非 Unique 模型 ({:?})，开启回看窗口 ({}s) 将导致重复写入；请改为 Unique 表 + Upsert 或将回看窗口设为 0",
            FATAL_POLICY_PREFIX,
            tdb,
            ttbl,
            target_schema.table_model,
            lookback_window_secs
        ));
    }
    if effective_append {
        let is_date_wm = src_schema
            .columns
            .iter()
            .find(|c| c.name.eq_ignore_ascii_case(wm_col))
            .is_some_and(|c| {
                let dt = c.data_type.trim().to_ascii_lowercase();
                dt == "date" || dt == "datev2"
            });
        if is_date_wm {
            return Err(anyhow!(
                "{} Doris 源表 {}.{} 水位列 `{}` 类型为 DATE 且目标写入模式为 Append（含非 Unique 表退化），每次轮询会用 >= 重复拉取当日全量数据；请改用 Upsert+Unique 目标表或使用 DATETIME 水位列",
                FATAL_POLICY_PREFIX,
                sdb,
                stbl,
                wm_col
            ));
        }
    }
    let same_phys = match sink_client {
        RealtimeSinkClient::Doris { sql: tgt_sql, .. } => doris_src
            .cluster_identity()
            .await
            .ok()
            .zip(tgt_sql.cluster_identity().await.ok())
            .map(|(a, b)| a.eq_ignore_ascii_case(&b))
            .unwrap_or(false),
        _ => false,
    };
    validate_realtime_no_self_loop(
        source_ds,
        target_ds,
        same_phys,
        sdb,
        stbl,
        &tdb,
        &ttbl,
        scope_matcher,
    )?;
    Ok(TableRuntimeMeta {
        source_db: sdb.to_string(),
        source_table: stbl.to_string(),
        target_db: tdb,
        target_table: ttbl,
        source_schema: src_schema,
        target_schema,
        target_is_unique,
        override_cfg,
        effective_field_mappings: effective_mappings,
        row_filter: None,
        last_ddl_pos: None,
    })
}

/// Doris-as-source continuous incremental sync (initial full snapshot + watermark column polling)
/// enabling full `Doris -> MySQL` and `Doris -> Doris` realtime sync without requiring Doris CCR.
#[allow(clippy::too_many_arguments)]
pub(super) async fn run_doris_watermark_realtime_pipeline(
    task_id: i64,
    run_id: i64,
    fencing_token: i64,
    wal_dir: &str,
    source_ds: &DataSourceSpec,
    target_ds: &DataSourceSpec,
    config: &RealtimeTaskConfig,
    initial_checkpoint: Option<CheckpointState>,
    control_plane: Option<&ControlPlaneClient>,
    mut dynamic_rx: mpsc::Receiver<DynamicTableCommand>,
    stop_rx: watch::Receiver<bool>,
) -> Result<()> {
    let adv = EffectiveAdvancedParams::from_maps(&[
        &config.source.advanced_params,
        &config.target.advanced_params,
        &config.runtime.advanced_params,
    ]);

    if config.source.consistency == ConsistencySemantics::ExactlyOnce
        && adv
            .doris_stream_load_props
            .get("group_commit")
            .map(|v| {
                let s = v.trim();
                !s.is_empty() && !s.eq_ignore_ascii_case("off_mode")
            })
            .unwrap_or(false)
    {
        return Err(anyhow!(
            "{} Doris group_commit 会省略显式 Stream Load Label，与 Exactly-Once (2PC) 互斥，请关闭 group_commit 或改为 At-Least-Once",
            FATAL_POLICY_PREFIX
        ));
    }
    let inc_cfg = config.source.doris_incremental.clone().unwrap_or_default();
    if inc_cfg.mode == DorisIncrementalMode::DorisBinlog {
        return Err(anyhow!(
            "{} 当前版本暂不支持 Doris 原生 Binlog 模式 (doris_binlog)，请改用 watermark_poll 水位列增量轮询",
            FATAL_POLICY_PREFIX
        ));
    }
    if inc_cfg.lookback_window_secs > 0 && config.target.write_mode == WriteMode::Append {
        return Err(anyhow!(
            "{} Doris 水位轮询开启回看窗口 ({}s) 时禁止使用 Append 追加模式，请改用 Upsert 或将回看窗口设为 0",
            FATAL_POLICY_PREFIX,
            inc_cfg.lookback_window_secs
        ));
    }
    let wm_col = inc_cfg
        .watermark_column
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            anyhow!(
                "{} Doris watermark realtime sync requires non-empty source.doris_incremental.watermark_column",
                FATAL_POLICY_PREFIX
            )
        })?
        .to_string();
    let scope_matcher = CompiledScopeMatcher::try_from_config(&config.source).map_err(|e| {
        anyhow!(
            "{} Invalid source database/table regex rule: {}",
            FATAL_POLICY_PREFIX,
            e
        )
    })?;

    let (inner_stop_tx, mut inner_stop_rx) = watch::channel(*stop_rx.borrow());
    let fencing_err: Arc<Mutex<Option<anyhow::Error>>> = Arc::new(Mutex::new(None));

    let wal = LocalCheckpointStore::new(PathBuf::from(wal_dir).join(format!("task_{}.wal.json", task_id)));
    let checkpoint = Arc::new(Mutex::new(load_best_checkpoint(
        &wal,
        task_id,
        fencing_token,
        initial_checkpoint,
    )));
    let persist_lock = Arc::new(Mutex::new(()));
    let metrics = Arc::new(
        SharedMetrics::new(adv.heartbeat_interval_ms)
            .with_rate_limit(&adv)
            .with_stop_rx(inner_stop_rx.clone()),
    );

    // Background 10s lease/status heartbeat task so long table scans (>40s) or idle polls
    // continuously renew control-plane lease and propagate FENCING_CONFLICT immediately.
    let stop_fwd_handle = {
        let mut ext = stop_rx.clone();
        let tx = inner_stop_tx.clone();
        tokio::spawn(async move {
            loop {
                if *ext.borrow() {
                    let _ = tx.send(true);
                    break;
                }
                if ext.changed().await.is_err() {
                    break;
                }
            }
        })
    };
    let doris_hb_handle = {
        let cp_hb = checkpoint.clone();
        let metrics_hb = metrics.clone();
        let api_hb = control_plane.cloned();
        let stop_hb = inner_stop_rx.clone();
        let stop_tx_hb = inner_stop_tx.clone();
        let ferr_hb = fencing_err.clone();
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_secs(10));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            ticker.tick().await;
            loop {
                ticker.tick().await;
                if *stop_hb.borrow() {
                    break;
                }
                if let Some(ref api) = api_hb {
                    if api.is_lease_expired() {
                        let err = anyhow!(
                            "{}",
                            api.local_lease_expired_message(
                                "控制面心跳租约超时，Doris 水位同步主动中止以防双写"
                            )
                        );
                        let mut g = ferr_hb.lock().await;
                        if g.is_none() {
                            *g = Some(err);
                        }
                        let _ = stop_tx_hb.send(true);
                        break;
                    }
                    if let Err(e) = report_runtime_status_locked(
                        task_id,
                        run_id,
                        fencing_token,
                        "running_incremental",
                        &metrics_hb,
                        &cp_hb,
                        None,
                        Some(api),
                    )
                    .await
                    {
                        let mut g = ferr_hb.lock().await;
                        if g.is_none() {
                            *g = Some(e);
                        }
                        let _ = stop_tx_hb.send(true);
                        break;
                    }
                }
            }
        })
    };
    struct DorisAbortGuard(Vec<tokio::task::JoinHandle<()>>);
    impl Drop for DorisAbortGuard {
        fn drop(&mut self) {
            for h in &self.0 {
                h.abort();
            }
        }
    }
    let _doris_bg_guard = DorisAbortGuard(vec![stop_fwd_handle, doris_hb_handle]);

    let doris_src = DorisSqlClient::connect(source_ds, &adv)?;
    let sink_client = RealtimeSinkClient::connect(target_ds, &adv, &config.source.timezone)?;
    let poll_secs = inc_cfg.poll_interval_secs.max(2);

    let cur_ds_id = config.source.data_source_id;
    let belongs_to_ds = |rule_ds_id: Option<i64>| match rule_ds_id {
        Some(id) if cur_ds_id > 0 => id == cur_ds_id,
        _ => true,
    };

    // Resolve selected Doris tables (supports all_databases, selected_databases regex, selected_tables)
    let mut table_pairs: Vec<(String, String)> = match config.source.scope_mode {
        rustcdc_protocol::TableScopeMode::SelectedTables => config
            .source
            .selected_tables
            .iter()
            .filter(|t| belongs_to_ds(t.data_source_id) && scope_matcher.matches(&t.database, &t.table))
            .map(|t| (t.database.clone(), t.table.clone()))
            .collect(),
        rustcdc_protocol::TableScopeMode::SelectedDatabases
        | rustcdc_protocol::TableScopeMode::AllDatabases => {
            let mut out = Vec::new();
            let all_dbs = doris_src.list_databases().await?;
            for db in all_dbs {
                if !scope_matcher.matches_database(&db) {
                    continue;
                }
                let sql_tables = match doris_src.list_tables(&db).await {
                    Ok(t) => t,
                    Err(e) => {
                        warn!("Skipping unreadable Doris database '{}' during discovery: {}", db, e);
                        continue;
                    }
                };
                for tbl in sql_tables {
                    if scope_matcher.matches(&db, &tbl) {
                        out.push((db.clone(), tbl));
                    }
                }
            }
            out
        }
    };
    for st in &config.source.selected_tables {
        if !belongs_to_ds(st.data_source_id) {
            continue;
        }
        if !table_pairs.iter().any(|(d, t)| {
            d.eq_ignore_ascii_case(&st.database) && t.eq_ignore_ascii_case(&st.table)
        }) {
            table_pairs.push((st.database.clone(), st.table.clone()));
        }
    }

    let mut metas: Vec<TableRuntimeMeta> = Vec::new();
    for (sdb, stbl) in &table_pairs {
        let meta = prepare_doris_watermark_table_meta(
            source_ds,
            target_ds,
            &doris_src,
            &sink_client,
            config,
            &adv,
            &scope_matcher,
            &wm_col,
            inc_cfg.lookback_window_secs,
            sdb,
            stbl,
        )
        .await?;
        metas.push(meta);
    }

    // If read_mode == IncrementalOnly and no watermark yet, seed watermark & persisted cutoff to
    // current MAX so historical rows are never back-synced even across worker restarts.
    if config.source.read_mode == ReadMode::IncrementalOnly {
        let mut need_persist = false;
        for meta in &metas {
            let key = CheckpointState::table_key(&meta.source_db, &meta.source_table);
            let missing = {
                let cp = checkpoint.lock().await;
                cp.tables
                    .get(&key)
                    .and_then(|t| t.doris_watermark_value.as_ref())
                    .is_none()
            };
            if missing {
                let extra_where = meta
                    .override_cfg
                    .as_ref()
                    .and_then(|o| o.where_filter.as_deref());
                if let Some(cur_max) = query_doris_max_watermark(
                    &doris_src,
                    &meta.source_db,
                    &meta.source_table,
                    &wm_col,
                    extra_where,
                )
                .await?
                {
                    let mut cp = checkpoint.lock().await;
                    let entry = cp.tables.entry(key.clone()).or_insert_with(|| TableCheckpointState {
                        source_db: meta.source_db.clone(),
                        source_table: meta.source_table.clone(),
                        target_db: meta.target_db.clone(),
                        target_table: meta.target_table.clone(),
                        stage: TableStage::Streaming,
                        completed_chunks: vec![0],
                        total_chunks: 1,
                        schema_version: 1,
                        doris_watermark_value: Some(cur_max.clone()),
                        doris_initial_cutoff: Some(cur_max.clone()),
                        ..Default::default()
                    });
                    entry.doris_watermark_value = Some(cur_max.clone());
                    entry.doris_initial_cutoff = Some(cur_max);
                    need_persist = true;
                }
            }
        }
        if need_persist {
            persist_checkpoint_locked(&checkpoint, &persist_lock, &wal, control_plane).await?;
        }
    }

    let mut initial_reconcile_done = false;
    let mut last_wm_changed_at: HashMap<String, Instant> = HashMap::new();
    let mut pending_dynamic_cmds: std::collections::VecDeque<DynamicTableCommand> =
        std::collections::VecDeque::new();
    let mut dynamic_rx_open = true;
    // Continuous initial + watermark polling loop
    loop {
        if let Some(fe) = fencing_err.lock().await.take() {
            return Err(fe);
        }
        if *inner_stop_rx.borrow() {
            if let Some(fe) = fencing_err.lock().await.take() {
                return Err(fe);
            }
            let (exit_status, exit_msg) = stop_exit_status(wal_dir, task_id);
            persist_checkpoint_locked(&checkpoint, &persist_lock, &wal, control_plane).await?;
            report_runtime_status_locked(
                task_id,
                run_id,
                fencing_token,
                exit_status,
                &metrics,
                &checkpoint,
                None,
                control_plane,
            )
            .await?;
            if let Some(api) = control_plane {
                api.report_log_line(task_id, run_id, fencing_token, "INFO", exit_msg)
                    .await;
            }
            return Ok(());
        }

        // Consume dynamic runtime table commands (AddTables / RecoverTable / ResnapshotTable) on Doris source (F-2)
        while let Some(raw_cmd) = pending_dynamic_cmds
            .pop_front()
            .or_else(|| dynamic_rx.try_recv().ok())
        {
            let (dyn_cmd, dyn_ack) = raw_cmd.into_parts();
            match dyn_cmd {
                DynamicTableCommand::AddTables(added) => {
                    for (sdb, stbl) in added {
                        if metas.iter().any(|m| {
                            m.source_db.eq_ignore_ascii_case(&sdb)
                                && m.source_table.eq_ignore_ascii_case(&stbl)
                        }) {
                            continue;
                        }
                        match prepare_doris_watermark_table_meta(
                            source_ds,
                            target_ds,
                            &doris_src,
                            &sink_client,
                            config,
                            &adv,
                            &scope_matcher,
                            &wm_col,
                            inc_cfg.lookback_window_secs,
                            &sdb,
                            &stbl,
                        )
                        .await
                        {
                            Ok(meta) => {
                                if config.source.read_mode == ReadMode::IncrementalOnly {
                                    let add_key = CheckpointState::table_key(
                                        &meta.source_db,
                                        &meta.source_table,
                                    );
                                    let missing_wm = {
                                        let cp = checkpoint.lock().await;
                                        cp.tables
                                            .get(&add_key)
                                            .and_then(|t| t.doris_watermark_value.as_ref())
                                            .is_none()
                                    };
                                    if missing_wm {
                                        let extra_where = meta
                                            .override_cfg
                                            .as_ref()
                                            .and_then(|o| o.where_filter.as_deref());
                                        match query_doris_max_watermark(
                                            &doris_src,
                                            &meta.source_db,
                                            &meta.source_table,
                                            &wm_col,
                                            extra_where,
                                        )
                                        .await
                                        {
                                            Ok(Some(cur_max)) => {
                                                let mut cp = checkpoint.lock().await;
                                                let entry = cp.tables.entry(add_key).or_insert_with(
                                                    || TableCheckpointState {
                                                        source_db: meta.source_db.clone(),
                                                        source_table: meta.source_table.clone(),
                                                        target_db: meta.target_db.clone(),
                                                        target_table: meta.target_table.clone(),
                                                        stage: TableStage::Streaming,
                                                        completed_chunks: vec![0],
                                                        total_chunks: 1,
                                                        schema_version: 1,
                                                        doris_watermark_value: Some(
                                                            cur_max.clone(),
                                                        ),
                                                        doris_initial_cutoff: Some(
                                                            cur_max.clone(),
                                                        ),
                                                        ..Default::default()
                                                    },
                                                );
                                                entry.doris_watermark_value =
                                                    Some(cur_max.clone());
                                                entry.doris_initial_cutoff = Some(cur_max);
                                                drop(cp);
                                                if let Err(pe) = persist_checkpoint_locked(
                                                    &checkpoint,
                                                    &persist_lock,
                                                    &wal,
                                                    control_plane,
                                                )
                                                .await
                                                {
                                                    if pe.to_string().contains("FENCING_CONFLICT") {
                                                        if let Some(ack) = dyn_ack {
                                                            ack.complete();
                                                        }
                                                        return Err(pe);
                                                    }
                                                }
                                            }
                                            Ok(None) => {}
                                            Err(wm_err) => {
                                                let wm_chain = format!("{:#}", wm_err);
                                                warn!(
                                                    "IncrementalOnly AddTables failed to query initial Doris max watermark on {}.{}: {}; refusing to add table without cutoff (prevents unintended full snapshot)",
                                                    meta.source_db, meta.source_table, wm_chain
                                                );
                                                if wm_chain.contains(FATAL_POLICY_PREFIX)
                                                    || wm_chain.contains("FENCING_CONFLICT")
                                                {
                                                    if let Some(ack) = dyn_ack {
                                                        ack.complete();
                                                    }
                                                    return Err(wm_err);
                                                }
                                                continue;
                                            }
                                        }
                                    }
                                }
                                metas.push(meta);
                                info!("Dynamically added Doris watermark table {}.{}", sdb, stbl);
                            }
                            Err(e) => {
                                let err_chain = format!("{:#}", e);
                                warn!(
                                    "Failed to dynamically add Doris watermark table {}.{}: {}",
                                    sdb, stbl, err_chain
                                );
                                if err_chain.contains(FATAL_POLICY_PREFIX)
                                    || err_chain.contains("FENCING_CONFLICT")
                                {
                                    if let Some(ack) = dyn_ack {
                                        ack.complete();
                                    }
                                    return Err(e);
                                }
                            }
                        }
                    }
                    if let Some(ack) = dyn_ack {
                        ack.complete();
                    }
                }
                DynamicTableCommand::RecoverTable { source_db, source_table } => {
                    let target_lkey = table_lookup_key(&source_db, &source_table);
                    let mut prepare_err: Option<String> = None;
                    if !metas.iter().any(|m| {
                        m.source_db.eq_ignore_ascii_case(&source_db)
                            && m.source_table.eq_ignore_ascii_case(&source_table)
                    }) {
                        match prepare_doris_watermark_table_meta(
                            source_ds,
                            target_ds,
                            &doris_src,
                            &sink_client,
                            config,
                            &adv,
                            &scope_matcher,
                            &wm_col,
                            inc_cfg.lookback_window_secs,
                            &source_db,
                            &source_table,
                        )
                        .await
                        {
                            Ok(meta) => metas.push(meta),
                            Err(e) => {
                                let err_chain = format!("{:#}", e);
                                if err_chain.contains("FENCING_CONFLICT") {
                                    if let Some(ack) = dyn_ack {
                                        ack.complete();
                                    }
                                    return Err(e);
                                }
                                prepare_err = Some(err_chain);
                            }
                        }
                    }
                    {
                        let mut cp = checkpoint.lock().await;
                        let key = cp
                            .tables
                            .keys()
                            .find(|k| k.eq_ignore_ascii_case(&target_lkey))
                            .cloned()
                            .unwrap_or_else(|| CheckpointState::table_key(&source_db, &source_table));
                        if let Some(t) = cp.tables.get_mut(&key) {
                            if let Some(ref err_s) = prepare_err {
                                t.stage = TableStage::PausedError;
                                t.last_error = Some(err_s.clone());
                            } else {
                                t.stage = TableStage::Streaming;
                                t.last_error = None;
                            }
                        }
                    }
                    let _ = persist_checkpoint_locked(&checkpoint, &persist_lock, &wal, control_plane).await;
                    if let Some(ack) = dyn_ack {
                        ack.complete();
                    }
                }
                DynamicTableCommand::ResnapshotTable { source_db, source_table } => {
                    let target_lkey = table_lookup_key(&source_db, &source_table);
                    let mut prepare_err: Option<String> = None;
                    if !metas.iter().any(|m| {
                        m.source_db.eq_ignore_ascii_case(&source_db)
                            && m.source_table.eq_ignore_ascii_case(&source_table)
                    }) {
                        match prepare_doris_watermark_table_meta(
                            source_ds,
                            target_ds,
                            &doris_src,
                            &sink_client,
                            config,
                            &adv,
                            &scope_matcher,
                            &wm_col,
                            inc_cfg.lookback_window_secs,
                            &source_db,
                            &source_table,
                        )
                        .await
                        {
                            Ok(meta) => metas.push(meta),
                            Err(e) => {
                                let err_chain = format!("{:#}", e);
                                if err_chain.contains("FENCING_CONFLICT") {
                                    if let Some(ack) = dyn_ack {
                                        ack.complete();
                                    }
                                    return Err(e);
                                }
                                prepare_err = Some(err_chain);
                            }
                        }
                    }
                    {
                        let mut cp = checkpoint.lock().await;
                        let key = cp
                            .tables
                            .keys()
                            .find(|k| k.eq_ignore_ascii_case(&target_lkey))
                            .cloned()
                            .unwrap_or_else(|| CheckpointState::table_key(&source_db, &source_table));
                        if let Some(t) = cp.tables.get_mut(&key) {
                            if let Some(ref err_s) = prepare_err {
                                t.stage = TableStage::PausedError;
                                t.last_error = Some(err_s.clone());
                            } else {
                                t.stage = TableStage::PendingSnapshot;
                                t.doris_watermark_value = None;
                                t.doris_initial_cutoff = None;
                                t.last_error = None;
                            }
                        }
                    }
                    let _ = persist_checkpoint_locked(&checkpoint, &persist_lock, &wal, control_plane).await;
                    if let Some(ack) = dyn_ack {
                        ack.complete();
                    }
                }
                DynamicTableCommand::Tracked { .. } => {}
            }
        }

        let poll_cycle_started = Instant::now();
        for meta in &metas {
            if *inner_stop_rx.borrow() {
                break;
            }
            let table_poll_started = Instant::now();
            let key = CheckpointState::table_key(&meta.source_db, &meta.source_table);
            let (prev_wm, cutoff, is_paused) = {
                let cp = checkpoint.lock().await;
                let t = cp.tables.get(&key);
                (
                    t.and_then(|x| x.doris_watermark_value.clone()),
                    t.and_then(|x| x.doris_initial_cutoff.clone()),
                    t.is_some_and(|x| matches!(x.stage, TableStage::PausedError | TableStage::Failed)),
                )
            };
            if is_paused {
                continue;
            }

            let extra_where = meta
                .override_cfg
                .as_ref()
                .and_then(|o| o.where_filter.as_deref());
            let next_wm = query_doris_max_watermark(
                &doris_src,
                &meta.source_db,
                &meta.source_table,
                &wm_col,
                extra_where,
            )
            .await?;
            let target_idempotent = !is_table_effective_append(
                target_ds.engine_type,
                config.target.write_mode,
                meta.target_is_unique,
            ) && !meta.target_schema.primary_keys.is_empty();
            // Skip redundant polling when watermark hasn't advanced and lookback is disabled,
            // EXCEPT on ISO DATE columns or during the brief 5s same-second settlement window on
            // DATETIME watermarks with idempotent PK/Unique targets (prevents dropping same-second commits).
            if let (Some(prev), Some(next)) = (prev_wm.as_deref(), next_wm.as_deref()) {
                let is_date = is_iso_date_literal(prev);
                let is_datetime = is_iso_datetime_literal(prev);
                let in_same_sec_window = is_datetime
                    && target_idempotent
                    && last_wm_changed_at
                        .get(&key)
                        .is_some_and(|t| t.elapsed() < Duration::from_secs(5));
                if prev == next
                    && inc_cfg.lookback_window_secs == 0
                    && !is_date
                    && !in_same_sec_window
                {
                    metrics.transport_lag_ms.store(0, Ordering::Relaxed);
                    metrics.record_heartbeat(Utc::now().timestamp_millis());
                    continue;
                }
            }

            let where_cond = build_doris_watermark_where_with_options(
                &wm_col,
                prev_wm.as_deref(),
                next_wm.as_deref(),
                cutoff.as_deref(),
                inc_cfg.lookback_window_secs,
                extra_where,
                target_idempotent,
            );
            let excl: Vec<String> = meta
                .override_cfg
                .as_ref()
                .map(|o| o.excluded_columns.clone())
                .unwrap_or_default();
            let cols: Vec<String> = meta
                .source_schema
                .columns
                .iter()
                .map(|c| c.name.clone())
                .collect();
            let write_failed_rows = Arc::new(AtomicU64::new(0));
            let read_res = doris_src
                .read_rows_in_batches(
                    &meta.source_db,
                    &meta.source_table,
                    &cols,
                    where_cond.as_deref(),
                    adv.sink_max_rows.min(10_000),
                    |batch| {
                        let sink_b = sink_client.clone();
                        let meta_b = meta.clone();
                        let write_failed_rows_b = write_failed_rows.clone();
                        let cfg_b = config.clone();
                        let adv_b = adv.clone();
                        let excl_b = excl.clone();
                        let metrics_b = metrics.clone();
                        let api_b = control_plane.cloned();
                        let source_ds_id_d = source_ds.id;
                        let stop_b = inner_stop_rx.clone();
                        async move {
                            if *stop_b.borrow() {
                                return Err(anyhow!("STOP_SIGNAL"));
                            }
                            metrics_b
                                .rows_read
                                .fetch_add(batch.len() as u64, Ordering::Relaxed);
                            let now_ms = Utc::now().timestamp_millis();
                            let apply_mappings = !meta_b.effective_field_mappings.is_empty();
                            let biz_dt = if apply_mappings {
                                current_biz_date_in_tz(&cfg_b.source.timezone)
                            } else {
                                String::new()
                            };
                            let mut events: Vec<(DmlOp, RowRecord)> = Vec::with_capacity(batch.len());
                            for r in batch {
                                let mapped_base = apply_realtime_exclusions_and_mappings(
                                    r,
                                    &meta_b.effective_field_mappings,
                                    &excl_b,
                                    &biz_dt,
                                    false,
                                    &cfg_b.source.timezone,
                                )?;
                                if let Some(mapped) = prepare_realtime_target_row_with_ds(
                                    &mapped_base,
                                    Some(source_ds_id_d),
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
                                    events.push((DmlOp::Insert, mapped));
                                }
                            }
                            let write_res = write_events_to_target(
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
                            .await;
                            if let Err(we) = write_res {
                                write_failed_rows_b
                                    .fetch_add(events.len().max(1) as u64, Ordering::Relaxed);
                                return Err(we);
                            }
                            Ok(())
                        }
                    },
                )
                .await;

            let count = match read_res {
                Ok(n) => n,
                Err(e) if format!("{:#}", e).contains("STOP_SIGNAL") => break,
                Err(e) if is_non_ignorable_write_error(&format!("{:#}", e)) => return Err(e),
                Err(e) => {
                    let failed_write_rows = write_failed_rows.load(Ordering::Relaxed);
                    // Source-side Doris SQL read failures MUST NEVER be treated as dirty rows or
                    // allowed to advance the watermark past an unread time window.
                    if failed_write_rows == 0 {
                        return Err(e);
                    }
                    let err_msg = format!("{:#}", e);
                    let effective_policy =
                        effective_batch_write_policy(config.runtime.write_error_policy, &err_msg);
                    if let Some(api) = control_plane {
                        let _ = api
                            .report_dirty_record(&DirtyRecordReport {
                                task_id,
                                run_id,
                                fencing_token,
                                source_db: meta.source_db.clone(),
                                source_table: meta.source_table.clone(),
                                reason: err_msg.clone(),
                                raw_sample: None,
                                doris_error_url: None,
                            })
                            .await;
                    }
                    match effective_policy {
                        WriteErrorPolicy::Restart => return Err(e),
                        WriteErrorPolicy::PartialStop => {
                            warn!(
                                "PartialStop isolating Doris watermark table {}.{} after error: {}",
                                meta.source_db, meta.source_table, e
                            );
                            {
                                let mut cp = checkpoint.lock().await;
                                let entry = cp.tables.entry(key.clone()).or_insert_with(|| {
                                    TableCheckpointState {
                                        source_db: meta.source_db.clone(),
                                        source_table: meta.source_table.clone(),
                                        target_db: meta.target_db.clone(),
                                        target_table: meta.target_table.clone(),
                                        stage: TableStage::PausedError,
                                        schema_version: 1,
                                        ..Default::default()
                                    }
                                });
                                entry.stage = TableStage::PausedError;
                                entry.last_error = Some(err_msg);
                            }
                            persist_checkpoint_locked(
                                &checkpoint,
                                &persist_lock,
                                &wal,
                                control_plane,
                            )
                            .await?;
                            continue;
                        }
                        WriteErrorPolicy::Ignore => {
                            let new_dirty = metrics
                                .dirty_rows
                                .fetch_add(failed_write_rows, Ordering::Relaxed)
                                + failed_write_rows;
                            warn!(
                                "Ignoring Doris watermark write error on {}.{} per policy (batch_rows={}, dirty_rows={}): {}",
                                meta.source_db, meta.source_table, failed_write_rows, new_dirty, e
                            );
                            if config.runtime.max_dirty_rows > 0
                                && new_dirty > config.runtime.max_dirty_rows
                            {
                                return Err(anyhow!(
                                    "{} Doris 水位线增量同步异常/脏数据累计 {} 条，已超过容忍上限 {} 条（表 {}.{}：{}）",
                                    FATAL_POLICY_PREFIX,
                                    new_dirty,
                                    config.runtime.max_dirty_rows,
                                    meta.source_db,
                                    meta.source_table,
                                    e
                                ));
                            }
                            // Advance the watermark past the ignored batch so the next poll
                            // does not replay the exact same failing window infinitely.
                            if let Some(ref candidate) = next_wm {
                                let mut cp = checkpoint.lock().await;
                                let entry =
                                    cp.tables.entry(key.clone()).or_insert_with(|| {
                                        TableCheckpointState {
                                            source_db: meta.source_db.clone(),
                                            source_table: meta.source_table.clone(),
                                            target_db: meta.target_db.clone(),
                                            target_table: meta.target_table.clone(),
                                            stage: TableStage::Streaming,
                                            completed_chunks: vec![0],
                                            total_chunks: 1,
                                            schema_version: 1,
                                            ..Default::default()
                                        }
                                    });
                                if let Some(advanced) = advance_watermark_monotonic(
                                    entry.doris_watermark_value.as_deref(),
                                    Some(candidate.as_str()),
                                ) {
                                    entry.doris_watermark_value = Some(advanced);
                                }
                                last_wm_changed_at.remove(&key);
                                drop(cp);
                                persist_checkpoint_locked(
                                    &checkpoint,
                                    &persist_lock,
                                    &wal,
                                    control_plane,
                                )
                                .await?;
                            }
                            continue;
                        }
                    }
                }
            };

            let table_elapsed_ms = table_poll_started.elapsed().as_millis() as i64;
            let cycle_elapsed_ms = poll_cycle_started.elapsed().as_millis() as i64;
            let poll_budget_ms = (poll_secs as i64) * 1000;
            let now_ms = Utc::now().timestamp_millis();
            if count > 0 {
                metrics
                    .transport_lag_ms
                    .store(table_elapsed_ms.max(0), Ordering::Relaxed);
            } else {
                metrics.transport_lag_ms.store(0, Ordering::Relaxed);
            }
            // In watermark polling, a quiet table has 0 lag; lag occurs when a poll cycle takes longer
            // than the configured poll_interval_secs and starts falling behind schedule.
            if cycle_elapsed_ms > poll_budget_ms {
                let lag_ms = cycle_elapsed_ms.saturating_sub(poll_budget_ms);
                metrics.business_lag_ms.store(lag_ms, Ordering::Relaxed);
                metrics
                    .last_source_clock_ms
                    .store(now_ms.saturating_sub(lag_ms), Ordering::Relaxed);
                metrics.last_stream_progress_ms.store(now_ms, Ordering::Relaxed);
            } else {
                metrics.record_heartbeat(now_ms);
            }

            {
                let mut cp = checkpoint.lock().await;
                cp.phase = TaskPhase::Incremental;
                let entry = cp.tables.entry(key.clone()).or_insert_with(|| TableCheckpointState {
                    source_db: meta.source_db.clone(),
                    source_table: meta.source_table.clone(),
                    target_db: meta.target_db.clone(),
                    target_table: meta.target_table.clone(),
                    stage: TableStage::Streaming,
                    completed_chunks: vec![0],
                    total_chunks: 1,
                    snapshot_total_rows: count,
                    snapshot_done_rows: count,
                    schema_version: 1,
                    ..Default::default()
                });
                entry.stage = TableStage::Streaming;
                if prev_wm.is_some() {
                    entry.inc_rows += count;
                } else {
                    entry.snapshot_done_rows = count;
                    entry.snapshot_total_rows = count;
                }
                if let Some(ref candidate) = next_wm {
                    match advance_watermark_monotonic(
                        entry.doris_watermark_value.as_deref(),
                        Some(candidate.as_str()),
                    ) {
                        Some(advanced) => {
                            if prev_wm.as_deref() != Some(advanced.as_str()) {
                                last_wm_changed_at.insert(key.clone(), Instant::now());
                            }
                            entry.doris_watermark_value = Some(advanced);
                        }
                        None => {
                            if let Some(prev) = entry.doris_watermark_value.as_deref() {
                                if candidate.as_str() != prev {
                                    warn!(
                                        "Doris watermark on {}.{} regressed from '{}' to '{}' (e.g. TTL/delete); retaining previous watermark to prevent duplicate replay",
                                        meta.source_db, meta.source_table, prev, candidate
                                    );
                                }
                            }
                        }
                    }
                }
                entry.last_event_ts_ms = Some(Utc::now().timestamp_millis());
            }
            persist_checkpoint_locked(&checkpoint, &persist_lock, &wal, control_plane).await?;
            report_runtime_status_locked(
                task_id,
                run_id,
                fencing_token,
                "running_incremental",
                &metrics,
                &checkpoint,
                None,
                control_plane,
            )
            .await?;
        }

        if !initial_reconcile_done && config.reconcile.enabled && !*inner_stop_rx.borrow() {
            initial_reconcile_done = true;
            let pairs = build_realtime_reconcile_pairs(
                source_ds.id,
                target_ds.engine_type,
                &metas,
                config,
            );
            if !pairs.is_empty() {
                let rec_mode = config.reconcile.mode;
                let rec_conc = config.reconcile.max_concurrency;
                let rec_tol = config.reconcile.lag_tolerance_secs;
                let rec_src = source_ds.clone();
                let rec_tgt = target_ds.clone();
                let rec_adv = adv.clone();
                let rec_api = control_plane.cloned();
                let rec_tz = config.source.timezone.clone();
                tokio::spawn(async move {
                    if let Ok(rep) = run_reconciliation_full_with_tz(
                        None,
                        task_id,
                        Some(run_id),
                        "post_snapshot",
                        rec_mode,
                        rec_conc,
                        rec_tol,
                        &rec_src,
                        &rec_tgt,
                        &pairs,
                        &rec_adv,
                        &rec_tz,
                    )
                    .await
                    {
                        if let Some(api) = rec_api {
                            let _ = api.report_reconcile(&rep).await;
                        }
                    }
                });
            }
        }

        tokio::select! {
            _ = tokio::time::sleep(Duration::from_secs(poll_secs)) => {}
            _ = inner_stop_rx.changed() => {}
            maybe_cmd = dynamic_rx.recv(), if dynamic_rx_open => {
                match maybe_cmd {
                    Some(cmd) => pending_dynamic_cmds.push_back(cmd),
                    None => dynamic_rx_open = false,
                }
            }
        }
    }
}

/// Returns `Some(next)` only when `next` is strictly newer than `prev` (or `prev` is `None`),
/// comparing numerically when both parse as integers/floats and lexicographically otherwise.
pub(super) fn advance_watermark_monotonic(
    prev: Option<&str>,
    next: Option<&str>,
) -> Option<String> {
    let next_s = next?.trim();
    if next_s.is_empty() {
        return None;
    }
    let Some(prev_s) = prev.map(str::trim).filter(|s| !s.is_empty()) else {
        return Some(next_s.to_string());
    };
    if next_s == prev_s {
        return None;
    }
    let is_advancing = if let (Ok(p), Ok(n)) = (prev_s.parse::<i128>(), next_s.parse::<i128>()) {
        n > p
    } else if let (Ok(p), Ok(n)) = (prev_s.parse::<f64>(), next_s.parse::<f64>()) {
        p.is_finite() && n.is_finite() && n > p
    } else {
        next_s > prev_s
    };
    if is_advancing {
        Some(next_s.to_string())
    } else {
        None
    }
}

/// Builds a Doris `MAX(wm_col)` SQL query honoring an optional `extra_where` filter (ENG-17).
pub(super) fn build_doris_max_watermark_sql(
    db: &str,
    table: &str,
    wm_col: &str,
    extra_where: Option<&str>,
) -> String {
    let base = format!(
        "SELECT CAST(MAX(`{}`) AS STRING) FROM `{}`.`{}`",
        wm_col.replace('`', "``"),
        db.replace('`', "``"),
        table.replace('`', "``"),
    );
    match extra_where.map(str::trim).filter(|s| !s.is_empty()) {
        Some(w) => format!("{} WHERE ({})", base, w),
        None => base,
    }
}

async fn query_doris_max_watermark(
    doris_src: &DorisSqlClient,
    db: &str,
    table: &str,
    wm_col: &str,
    extra_where: Option<&str>,
) -> Result<Option<String>> {
    if extra_where.map(str::trim).is_some_and(|s| !s.is_empty()) {
        let sql = build_doris_max_watermark_sql(db, table, wm_col, extra_where);
        doris_src.query_scalar_string(&sql).await
    } else {
        doris_src.max_watermark(db, table, wm_col).await
    }
}

