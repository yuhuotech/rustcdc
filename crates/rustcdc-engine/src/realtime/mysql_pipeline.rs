use super::*;

#[allow(clippy::too_many_arguments)]
pub(super) async fn run_mysql_realtime_pipeline(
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

    let scope_matcher = Arc::new(
        CompiledScopeMatcher::try_from_config(&config.source)
            .map_err(|e| anyhow!("{} invalid source scope regex: {}", FATAL_POLICY_PREFIX, e))?,
    );

    let wal_path = PathBuf::from(wal_dir).join(format!("task_{}.wal.json", task_id));
    let wal = LocalCheckpointStore::new(wal_path);
    let persist_lock = Arc::new(Mutex::new(()));
    let checkpoint = Arc::new(Mutex::new(load_best_checkpoint(
        &wal,
        task_id,
        fencing_token,
        initial_checkpoint,
    )));
    let metrics = Arc::new(
        SharedMetrics::new(adv.heartbeat_interval_ms)
            .with_rate_limit(&adv)
            .with_stop_rx(stop_rx.clone()),
    );

    let src_mysql = MysqlClient::connect(source_ds, &adv, &config.source.timezone)?;
    let source_row_image = src_mysql
        .read_binlog_row_image()
        .await
        .unwrap_or_else(|_| "FULL".to_string());
    let sink_client = RealtimeSinkClient::connect(target_ds, &adv, &config.source.timezone)?;
    let same_physical_instance = match &sink_client {
        RealtimeSinkClient::Mysql(tgt_mc) => {
            let sid = src_mysql.server_identity().await?;
            let tid = tgt_mc.server_identity().await?;
            sid.eq_ignore_ascii_case(&tid)
        }
        _ => is_same_physical_instance(source_ds, target_ds),
    };
    let schemas: SharedSchemas = Arc::new(StdRwLock::new(HashMap::new()));

    // 0A. Crash-recovery completion for persisted Doris 2PC precommitted transactions (CORE-P0-03)
    recover_pending_doris_2pc(
        task_id,
        &sink_client,
        &checkpoint,
        &persist_lock,
        &wal,
        None,
        control_plane,
    )
    .await?;
    recover_snapshot_pending_doris_2pc(
        task_id,
        &sink_client,
        &checkpoint,
        &persist_lock,
        &wal,
        control_plane,
    )
    .await?;

    // 0. Anchor explicit historical Binlog positions (SpecificOffset / Gtid / Timestamp) upfront.
    // For StartupMode::Initial / LatestOffset, anchor AFTER table creation & schema verification
    // (just before Phase 1 snapshot) so slow multi-table CREATE TABLE loops never create T0->T1
    // schema/binlog drift (CORE-P0-11).
    let mut timestamp_filter_ms: Option<i64> = checkpoint.lock().await.timestamp_filter_ms;
    let deferred_live_anchor = {
        let need_anchor = checkpoint.lock().await.binlog.is_none();
        if need_anchor {
            match config.source.startup_position.mode {
                StartupMode::SpecificOffset => {
                    let bf = config
                        .source
                        .startup_position
                        .binlog_file
                        .as_deref()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .ok_or_else(|| {
                            anyhow!(
                                "{} StartupMode::SpecificOffset requires a non-empty binlog_file",
                                FATAL_POLICY_PREFIX
                            )
                        })?;
                    let start_pos = BinlogPosition {
                        file: bf.to_string(),
                        pos: config.source.startup_position.binlog_pos.unwrap_or(4).max(4),
                        gtid_set: None,
                    };
                    checkpoint.lock().await.binlog = Some(start_pos);
                    persist_checkpoint_locked(&checkpoint, &persist_lock, &wal, control_plane).await?;
                    false
                }
                StartupMode::Gtid => {
                    let gtid = config
                        .source
                        .startup_position
                        .gtid_set
                        .as_deref()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .ok_or_else(|| {
                            anyhow!(
                                "{} StartupMode::Gtid requires a non-empty gtid_set",
                                FATAL_POLICY_PREFIX
                            )
                        })?;
                    let start_pos = BinlogPosition {
                        file: String::new(),
                        pos: 4,
                        gtid_set: Some(gtid.to_string()),
                    };
                    checkpoint.lock().await.binlog = Some(start_pos);
                    persist_checkpoint_locked(&checkpoint, &persist_lock, &wal, control_plane).await?;
                    false
                }
                StartupMode::Timestamp => {
                    let ts_ms = config
                        .source
                        .startup_position
                        .timestamp_ms
                        .ok_or_else(|| {
                            anyhow!(
                                "{} StartupMode::Timestamp requires timestamp_ms",
                                FATAL_POLICY_PREFIX
                            )
                        })?;
                    let logs = src_mysql.read_binary_logs().await.context(
                        "StartupMode::Timestamp requires SHOW BINARY LOGS privilege",
                    )?;
                    let first_log = logs.first().ok_or_else(|| {
                        anyhow!(
                            "{} StartupMode::Timestamp failed: SHOW BINARY LOGS returned empty",
                            FATAL_POLICY_PREFIX
                        )
                    })?;
                    let locator_server_id = adv.resolved_server_id(task_id);
                    let located = locate_binlog_file_for_timestamp(
                        source_ds,
                        locator_server_id,
                        &logs,
                        ts_ms,
                    )
                    .await;
                    let anchor_file = match located {
                        Ok(loc) => {
                            let skipped_bytes: u64 = logs
                                .iter()
                                .take(loc.file_index)
                                .map(|f| f.file_size)
                                .sum();
                            info!(
                                "StartupMode::Timestamp task={} located binlog {} (index={}/{}, skipped_files={}, skipped_bytes={}, probes={}, earliest_after_target={}) for event_ts_ms >= {}",
                                task_id,
                                loc.file,
                                loc.file_index,
                                loc.total_files,
                                loc.file_index,
                                skipped_bytes,
                                loc.probes_executed,
                                loc.earliest_file_after_target,
                                ts_ms
                            );
                            if let Some(api) = control_plane {
                                if loc.earliest_file_after_target {
                                    api.report_log_line(
                                        task_id,
                                        run_id,
                                        fencing_token,
                                        "WARN",
                                        format!(
                                            "源库最早保留的 Binlog ({}) 创建时间已晚于指定起始时间，将从该最早文件开始同步（更早历史 Binlog 已被源库清理）",
                                            loc.file
                                        ),
                                    )
                                    .await;
                                } else {
                                    api.report_log_line(
                                        task_id,
                                        run_id,
                                        fencing_token,
                                        "INFO",
                                        format!(
                                            "按指定时间定位到起始 Binlog {}（跳过前面 {} 个早期文件 / {:.1} MB，二分探测 {} 次）",
                                            loc.file,
                                            loc.file_index,
                                            (skipped_bytes as f64) / (1024.0 * 1024.0),
                                            loc.probes_executed
                                        ),
                                    )
                                    .await;
                                }
                            }
                            loc.file
                        }
                        Err(err) => {
                            warn!(
                                "StartupMode::Timestamp task={} binary-search locator failed ({}); falling back to earliest binlog {}",
                                task_id, err, first_log.name
                            );
                            first_log.name.clone()
                        }
                    };
                    timestamp_filter_ms = Some(ts_ms);
                    let start_pos = BinlogPosition {
                        file: anchor_file,
                        pos: 4,
                        gtid_set: None,
                    };
                    {
                        let mut cp = checkpoint.lock().await;
                        cp.binlog = Some(start_pos);
                        cp.timestamp_filter_ms = timestamp_filter_ms;
                    }
                    persist_checkpoint_locked(&checkpoint, &persist_lock, &wal, control_plane).await?;
                    false
                }
                StartupMode::Initial | StartupMode::LatestOffset => true,
            }
        } else {
            false
        }
    };
    let init_schema_started = Instant::now();

    // 1. Discover matching tables from MySQL source
    let matched_tables = discover_mysql_tables(&src_mysql, config, &scope_matcher).await?;
    // Batch-fetch estimated rows & data_length in 1 non-locking information_schema query so global
    // snapshot progress & ETA cover PendingSnapshot tables from second 1.
    let table_estimates = {
        let unique_dbs: Vec<String> = matched_tables.iter().map(|(db, _)| db.clone()).collect();
        src_mysql
            .fetch_table_estimates_batch(&unique_dbs)
            .await
            .unwrap_or_default()
    };
    // Immediately backfill row/byte estimates onto any resumed checkpoint tables in 1 pass
    // BEFORE the per-table schema init loop so total_bytes is complete from second 0.
    // Reconcile any interrupted `TableStage::Recovering` (mid-Pass-2 restart/crash):
    // seamlessly promote to `Streaming` when `cp.binlog <= paused_at_pos`, or schedule automatic
    // Phase-2 `RecoverTable` catch-up when `cp.binlog` has already advanced past `paused_at_pos`.
    let startup_auto_recover_tables = {
        let mut cp = checkpoint.lock().await;
        let auto_recover = reconcile_interrupted_recovering_tables(&mut cp);
        for entry in cp.tables.values_mut() {
            if let Some(est) = table_estimates.get(&(
                entry.source_db.to_ascii_lowercase(),
                entry.source_table.to_ascii_lowercase(),
            )) {
                if entry.snapshot_total_rows == 0 && est.estimated_rows > 0 {
                    entry.snapshot_total_rows = est.estimated_rows;
                }
                if entry.snapshot_total_bytes == 0 && est.data_bytes > 0 {
                    entry.snapshot_total_bytes = est.data_bytes;
                    if entry.stage == TableStage::Streaming {
                        entry.snapshot_done_bytes = est.data_bytes;
                    }
                }
            }
        }
        auto_recover
    };
    info!(
        "Realtime task={} discovered {} source tables matching scope (pre-estimated {} tables)",
        task_id,
        matched_tables.len(),
        table_estimates.len()
    );
    let total_estimated_rows: u64 = matched_tables
        .iter()
        .filter_map(|(sdb, stbl)| {
            table_estimates.get(&(sdb.to_ascii_lowercase(), stbl.to_ascii_lowercase()))
        })
        .map(|e| e.estimated_rows)
        .sum();
    if let Some(api) = control_plane {
        api.report_log_line(
            task_id,
            run_id,
            fencing_token,
            "INFO",
            format!(
                "实时任务发现 {} 张匹配源表（估算总行数 {}），准备初始化目标表结构",
                matched_tables.len(),
                total_estimated_rows
            ),
        )
        .await;
        if !matched_tables.is_empty() && total_estimated_rows == 0 {
            let warn_msg = format!(
                "警告：源数据源（{}:{}）下匹配到的 {} 张表估算总行数为 0（全为空表），若为存量业务库同步/切流请重点核对源数据源实例与库名是否配置正确",
                source_ds.host,
                source_ds.port,
                matched_tables.len()
            );
            warn!("task={}: {}", task_id, warn_msg);
            api.report_log_line(task_id, run_id, fencing_token, "WARN", warn_msg)
                .await;
        }
    }

    // Immediately transition task out of `starting` once source tables are discovered
    // (honor resumed checkpoint phase so incremental restarts never flash `running_snapshot`).
    let init_status = {
        let phase = checkpoint.lock().await.phase;
        let st = if phase == TaskPhase::Incremental
            || config.source.read_mode == ReadMode::IncrementalOnly
        {
            "running_incremental"
        } else {
            "running_snapshot"
        };
        report_runtime_status_locked(
            task_id,
            run_id,
            fencing_token,
            st,
            &metrics,
            &checkpoint,
            None,
            control_plane,
        )
        .await?;
        st
    };

    // 2. Ensure target schemas exist & initialize TableCheckpointState entries.
    // Pre-fetch existing target table schemas in 2 batched queries (Doris) + run per-table
    // metadata preparation concurrently with bounded semaphore so 100+ table cold starts complete
    // in ~1s instead of issuing hundreds of serial FE queries.
    let total_matched = matched_tables.len();
    let prefetched_doris_targets: Arc<HashMap<(String, String), TableSchema>> =
        if let RealtimeSinkClient::Doris { sql: ref dc, .. } = sink_client {
            let mut target_dbs: Vec<String> = matched_tables
                .iter()
                .map(|(sdb, stbl)| resolve_target_names(sdb, stbl, &config.target).0)
                .collect();
            target_dbs.sort();
            target_dbs.dedup();
            if config.runtime.ddl_policy.create_table == DdlAction::AutoApply {
                for tdb in &target_dbs {
                    if *stop_rx.borrow() {
                        break;
                    }
                    dc.ensure_database(tdb).await?;
                }
            }
            match dc.fetch_existing_tables_and_columns_batch(&target_dbs).await {
                Ok(m) => {
                    info!(
                        "Realtime task={} batch-prefetched {} existing Doris target table schemas across {} db(s)",
                        task_id,
                        m.len(),
                        target_dbs.len()
                    );
                    Arc::new(m)
                }
                Err(e) => {
                    warn!(
                        "Doris batch target schema prefetch failed on task={} (falling back to per-table): {}",
                        task_id, e
                    );
                    Arc::new(HashMap::new())
                }
            }
        } else {
            Arc::new(HashMap::new())
        };

    // Pre-extract saved point-in-time historical schemas from checkpoint in 1 lock pass
    type PrepTableInput = (
        String,
        String,
        String,
        String,
        Option<TableSchema>,
        bool,
        Option<BinlogPosition>,
    );
    let mut prep_inputs: Vec<PrepTableInput> = Vec::with_capacity(total_matched);
    let mut has_legacy_missing_schema = false;
    let (global_binlog_pos, is_resumed_incremental, skipped_new_tables_on_resume) = {
        let cp = checkpoint.lock().await;
        let has_global_offset = cp.binlog.is_some();
        let resumed_inc = is_resumed_incremental_checkpoint(&cp);
        let mut skipped_new: Vec<String> = Vec::new();
        for (sdb, stbl) in &matched_tables {
            let key = CheckpointState::table_key(sdb, stbl);
            if resumed_inc && !adv.newly_added_table_enabled && !cp.tables.contains_key(&key) {
                skipped_new.push(key);
                continue;
            }
            let lkey = table_lookup_key(sdb, stbl);
            let (saved_src_schema, legacy_missing_schema, table_pos) = match cp.tables.get(&key) {
                Some(t) if !t.source_columns.is_empty() => (
                    Some(saved_cols_to_table_schema(
                        sdb,
                        stbl,
                        &t.source_columns,
                        &t.source_primary_keys,
                    )),
                    false,
                    t.committed_pos.clone(),
                ),
                Some(t)
                    if has_global_offset
                        && (t.stage == TableStage::Streaming || t.committed_pos.is_some()) =>
                {
                    has_legacy_missing_schema = true;
                    (None, true, t.committed_pos.clone())
                }
                _ => (None, false, None),
            };
            prep_inputs.push((
                sdb.clone(),
                stbl.clone(),
                key,
                lkey,
                saved_src_schema,
                legacy_missing_schema,
                table_pos,
            ));
        }
        (cp.binlog.clone(), resumed_inc, skipped_new)
    };
    let total_matched = prep_inputs.len();
    if !skipped_new_tables_on_resume.is_empty() {
        let sample = if skipped_new_tables_on_resume.len() <= 5 {
            skipped_new_tables_on_resume.join(", ")
        } else {
            format!(
                "{} 等 {} 张表",
                skipped_new_tables_on_resume[..5].join(", "),
                skipped_new_tables_on_resume.len()
            )
        };
        info!(
            "Resumed task={} skipped {} newly matched table(s) because scan.newly-added-table.enabled=false: {}",
            task_id,
            skipped_new_tables_on_resume.len(),
            sample
        );
        if let Some(api) = control_plane {
            api.report_log_line(
                task_id,
                run_id,
                fencing_token,
                "INFO",
                format!(
                    "由于 scan.newly-added-table.enabled=false，暂停恢复时已忽略 {} 张新增表：{}",
                    skipped_new_tables_on_resume.len(),
                    sample
                ),
            )
            .await;
        }
    }
    let live_master_pos_for_repair =
        if has_legacy_missing_schema && !adv.allow_legacy_schema_fallback {
            src_mysql.read_master_status().await.ok()
        } else {
            None
        };
    let mut auto_repaired_legacy_tables: Vec<String> = Vec::new();

    let prep_conc = if total_matched > 1 { 6usize } else { 1usize };
    let prep_sem = Arc::new(Semaphore::new(prep_conc));
    type PrepTableOutput = (
        String,
        String,
        String,
        String,
        TableRuntimeMeta,
        bool,
        bool,
        Option<BinlogPosition>,
    );
    let mut prep_set: tokio::task::JoinSet<Result<PrepTableOutput>> = tokio::task::JoinSet::new();
    let mut next_spawn_idx = 0usize;
    let mut ready_count = 0usize;
    let mut last_init_report = Instant::now();

    loop {
        if *stop_rx.borrow() {
            prep_set.abort_all();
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

        while next_spawn_idx < prep_inputs.len() && prep_set.len() < prep_conc {
            let permit = prep_sem.clone().acquire_owned().await?;
            let (sdb, stbl, key, lkey, saved_src_schema, legacy_missing_schema, table_pos) =
                prep_inputs[next_spawn_idx].clone();
            next_spawn_idx += 1;
            let src_c = src_mysql.clone();
            let tgt_ds_c = target_ds.clone();
            let sink_c = sink_client.clone();
            let cfg_c = config.clone();
            let adv_c = adv.clone();
            let row_img_c = source_row_image.clone();
            let cache_c = prefetched_doris_targets.clone();
            prep_set.spawn(async move {
                let _permit = permit;
                let (meta, target_existed_before_init) = prepare_table_meta_with_cache(
                    &src_c,
                    &tgt_ds_c,
                    &sink_c,
                    &sdb,
                    &stbl,
                    &cfg_c,
                    &adv_c,
                    saved_src_schema,
                    &row_img_c,
                    Some(cache_c.as_ref()),
                )
                .await?;
                Ok((
                    sdb,
                    stbl,
                    key,
                    lkey,
                    meta,
                    target_existed_before_init,
                    legacy_missing_schema,
                    table_pos,
                ))
            });
        }

        let Some(joined) = prep_set.join_next().await else {
            break;
        };
        let (
            sdb,
            stbl,
            key,
            lkey,
            meta,
            target_existed_before_init,
            legacy_missing_schema,
            table_pos,
        ) = match joined {
            Ok(Ok(item)) => item,
            Ok(Err(e)) => {
                prep_set.abort_all();
                return Err(e);
            }
            Err(je) => {
                prep_set.abort_all();
                return Err(anyhow!("metadata init task panicked: {}", je));
            }
        };

        if legacy_missing_schema {
            if adv.allow_legacy_schema_fallback {
                warn!(
                    "Allowing legacy missing source_columns fallback for {}.{} per allow-legacy-schema-fallback=true",
                    sdb, stbl
                );
                auto_repaired_legacy_tables.push(key.clone());
            } else {
                let caught_up = live_master_pos_for_repair.as_ref().is_some_and(|master| {
                    table_pos
                        .as_ref()
                        .or(global_binlog_pos.as_ref())
                        .is_some_and(|pos| pos.has_reached(master))
                });
                let repair_check = if caught_up {
                    Ok(())
                } else {
                    verify_legacy_schema_matches_target(
                        &meta.source_schema,
                        &meta.target_schema,
                        target_ds.engine_type,
                        target_existed_before_init,
                        config,
                        &adv,
                        meta.override_cfg.as_ref(),
                    )
                };
                match repair_check {
                    Ok(()) => {
                        info!(
                            "Auto-repaired missing checkpoint source_columns for {}.{} ({} cols, reason={})",
                            sdb,
                            stbl,
                            meta.source_schema.columns.len(),
                            if caught_up {
                                "caught_up_to_master"
                            } else {
                                "source_target_schema_verified"
                            }
                        );
                        auto_repaired_legacy_tables.push(key.clone());
                    }
                    Err(reason) => {
                        prep_set.abort_all();
                        return Err(anyhow!(
                            "{} 存量旧版断点缺少表 {}.{} 的历史列定义，且自动校验未通过（{}），继续按当前源表结构解码旧 Binlog 可能导致改列序后错列；请确认未修改列序后重置基线，或在任务编辑-运行高级参数中显式配置 allow-legacy-schema-fallback=true",
                            FATAL_POLICY_PREFIX,
                            sdb,
                            stbl,
                            reason
                        ));
                    }
                }
            }
        }

        validate_realtime_no_self_loop(
            source_ds,
            target_ds,
            same_physical_instance,
            &meta.source_db,
            &meta.source_table,
            &meta.target_db,
            &meta.target_table,
            &scope_matcher,
        )?;
        if let Ok(mut guard) = schemas.write() {
            guard.insert(lkey, meta.clone());
        }

        let est = table_estimates
            .get(&(sdb.to_ascii_lowercase(), stbl.to_ascii_lowercase()))
            .copied()
            .unwrap_or_default();
        let (saved_cols, saved_pks) = table_schema_to_saved_cols(&meta.source_schema);
        ready_count += 1;
        let new_table_stage =
            initial_stage_for_new_table(config.source.read_mode, is_resumed_incremental);
        let mut newly_scheduled_full_on_inc = false;
        let should_report_init = {
            let mut cp = checkpoint.lock().await;
            let entry = cp.tables.entry(key).or_insert_with(|| {
                if config.source.read_mode == ReadMode::IncrementalOnly
                    && new_table_stage == TableStage::PendingSnapshot
                {
                    newly_scheduled_full_on_inc = true;
                }
                TableCheckpointState {
                    source_db: sdb.clone(),
                    source_table: stbl.clone(),
                    target_db: meta.target_db.clone(),
                    target_table: meta.target_table.clone(),
                    stage: new_table_stage,
                    snapshot_total_rows: est.estimated_rows,
                    snapshot_total_bytes: est.data_bytes,
                    schema_version: 1,
                    source_columns: saved_cols.clone(),
                    source_primary_keys: saved_pks.clone(),
                    ..Default::default()
                }
            });
            if entry.source_columns.is_empty() {
                entry.source_columns = saved_cols;
                entry.source_primary_keys = saved_pks;
                if entry.schema_version == 0 {
                    entry.schema_version = 1;
                }
            }
            // Backfill estimates onto resumed legacy checkpoints that lacked upfront totals/bytes
            if entry.snapshot_total_rows == 0 && est.estimated_rows > 0 {
                entry.snapshot_total_rows = est.estimated_rows;
            }
            if entry.snapshot_total_bytes == 0 && est.data_bytes > 0 {
                entry.snapshot_total_bytes = est.data_bytes;
                if entry.stage == TableStage::Streaming {
                    entry.snapshot_done_bytes = est.data_bytes;
                }
            }
            last_init_report.elapsed() >= Duration::from_secs(5) || ready_count == total_matched
        };
        if newly_scheduled_full_on_inc {
            let msg = format!(
                "暂停恢复阶段感知到新增匹配表 {}.{}（scan.newly-added-table.enabled=true），已排入后台无锁快照 + 增量追平",
                sdb, stbl
            );
            info!("task={}: {}", task_id, msg);
            if let Some(api) = control_plane {
                api.report_log_line(task_id, run_id, fencing_token, "INFO", msg)
                    .await;
            }
        }
        if should_report_init {
            last_init_report = Instant::now();
            // Persist initialized source_columns into WAL before streaming begins so restarts
            // across DDLs always have the exact starting column layout (P0-3).
            if ready_count == total_matched && !deferred_live_anchor {
                persist_checkpoint_locked(&checkpoint, &persist_lock, &wal, control_plane).await?;
                if !auto_repaired_legacy_tables.is_empty() {
                    if let Some(api) = control_plane {
                        let preview = if auto_repaired_legacy_tables.len() <= 5 {
                            auto_repaired_legacy_tables.join(", ")
                        } else {
                            format!(
                                "{} 等 {} 张表",
                                auto_repaired_legacy_tables[..5].join(", "),
                                auto_repaired_legacy_tables.len()
                            )
                        };
                        api.report_log_line(
                            task_id,
                            run_id,
                            fencing_token,
                            "INFO",
                            format!(
                                "已自动修复 {} 张断点缺失历史列定义的表（源/目标表列结构校验一致，已补齐并持久化）：{}",
                                auto_repaired_legacy_tables.len(),
                                preview
                            ),
                        )
                        .await;
                    }
                }
            }
            report_runtime_status_locked(
                task_id,
                run_id,
                fencing_token,
                init_status,
                &metrics,
                &checkpoint,
                None,
                control_plane,
            )
            .await?;
            if let Some(api) = control_plane {
                api.report_log_line(
                    task_id,
                    run_id,
                    fencing_token,
                    "INFO",
                    format!("目标表结构初始化进度：{}/{} 张表就绪", ready_count, total_matched),
                )
                .await;
            }
        }
    }
    // Release startup-only schema/estimate caches before entering long-lived Phase 1 / Phase 2 loops.
    drop(prefetched_doris_targets);
    drop(prep_inputs);
    drop(table_estimates);
    drop(auto_repaired_legacy_tables);

    // Anchor live Initial/LatestOffset binlog position right AFTER target table initialization so
    // slow CREATE TABLE DDLs don't create T0->T1 schema drift; if multi-table init took > 2s,
    // quickly re-verify source schemas first so no table mutated mid-init drifts from start_pos.
    if deferred_live_anchor {
        if total_matched > 1 && init_schema_started.elapsed() >= Duration::from_secs(2) {
            for (sdb, stbl) in &matched_tables {
                let lkey = table_lookup_key(sdb, stbl);
                let prev_cols: Option<Vec<(String, String)>> = schemas.read().ok().and_then(|g| {
                    g.get(&lkey).map(|m| {
                        m.source_schema
                            .columns
                            .iter()
                            .map(|c| (c.name.clone(), c.raw_column_type.clone()))
                            .collect()
                    })
                });
                if let (Some(prev), Ok(fresh)) = (prev_cols, src_mysql.introspect_table_schema(sdb, stbl).await) {
                    let cur: Vec<(String, String)> = fresh
                        .columns
                        .iter()
                        .map(|c| (c.name.clone(), c.raw_column_type.clone()))
                        .collect();
                    if cur != prev {
                        warn!(
                            "Source schema for {}.{} changed during initial table setup; refreshing metadata before anchoring binlog position",
                            sdb, stbl
                        );
                        let refreshed = prepare_table_meta(
                            &src_mysql,
                            target_ds,
                            &sink_client,
                            sdb,
                            stbl,
                            config,
                            &adv,
                            Some(fresh),
                            &source_row_image,
                        )
                        .await?;
                        let (scols, spks) = table_schema_to_saved_cols(&refreshed.source_schema);
                        if let Ok(mut g) = schemas.write() {
                            g.insert(lkey, refreshed);
                        }
                        let key = CheckpointState::table_key(sdb, stbl);
                        if let Some(entry) = checkpoint.lock().await.tables.get_mut(&key) {
                            entry.source_columns = scols;
                            entry.source_primary_keys = spks;
                        }
                    }
                }
            }
        }
        let start_pos = src_mysql.read_master_status().await?;
        {
            let mut cp = checkpoint.lock().await;
            cp.binlog = Some(start_pos);
            cp.timestamp_filter_ms = timestamp_filter_ms;
        }
        persist_checkpoint_locked(&checkpoint, &persist_lock, &wal, control_plane).await?;
    }
    drop(matched_tables);

    // 4. Phase 1: Lock-free concurrent chunked snapshot for PendingSnapshot/Snapshotting tables.
    // If the task is already in Incremental phase with live Streaming tables (e.g. restarted mid
    // dynamic AddTables/Resnapshot), resume those snapshots in Phase 2 background instead of
    // blocking all existing Streaming tables for hours.
    let (pending_keys, bg_resume_snapshot_keys) = {
        let cp = checkpoint.lock().await;
        partition_startup_snapshot_tables(&cp)
    };

    if !pending_keys.is_empty() {
        {
            {
                let cp = checkpoint.lock().await;
                metrics.mark_snapshot_started(&cp);
            }
            report_runtime_status_locked(
                task_id,
                run_id,
                fencing_token,
                "running_snapshot",
                &metrics,
                &checkpoint,
                None,
                control_plane,
            )
            .await?;
        }

        let snap_parallelism = config.runtime.snapshot_resource.parallelism.max(1) as usize;
        let table_sem = Arc::new(Semaphore::new(snap_parallelism.clamp(2, 6)));
        let chunk_sem = Arc::new(Semaphore::new(snap_parallelism));
        let last_snap_cp = Arc::new(Mutex::new(Instant::now()));
        let (phase1_cancel_tx, phase1_cancel_rx) = watch::channel(false);
        let phase1_err: Arc<Mutex<Option<anyhow::Error>>> = Arc::new(Mutex::new(None));

        // Forward external stop_rx into phase1_cancel_tx so all snapshot workers stop promptly
        let stop_forwarder = {
            let mut ext_stop = stop_rx.clone();
            let cancel_tx = phase1_cancel_tx.clone();
            tokio::spawn(async move {
                loop {
                    if *ext_stop.borrow() {
                        let _ = cancel_tx.send(true);
                        break;
                    }
                    if ext_stop.changed().await.is_err() {
                        break;
                    }
                }
            })
        };

        // Periodic 5s snapshot progress reporter (propagates FENCING_CONFLICT to cancel_tx!)
        let snap_reporter = {
            let cp_r = checkpoint.clone();
            let metrics_r = metrics.clone();
            let src_r = src_mysql.clone();
            let api_r = control_plane.cloned();
            let cancel_tx_r = phase1_cancel_tx.clone();
            let cancel_rx_r = phase1_cancel_rx.clone();
            let err_r = phase1_err.clone();
            tokio::spawn(async move {
                let mut ticker = tokio::time::interval(Duration::from_secs(5));
                ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                ticker.tick().await;
                let mut tick_count: u64 = 0;
                loop {
                    ticker.tick().await;
                    if *cancel_rx_r.borrow() {
                        break;
                    }
                    tick_count += 1;
                    if tick_count.is_multiple_of(6) || tick_count == 1 {
                        let binlog_pos = cp_r.lock().await.binlog.clone();
                        let read_bytes_before = metrics_r.binlog_read_bytes.load(Ordering::Relaxed);
                        let backlog =
                            probe_mysql_binlog_backlog(&src_r, binlog_pos.as_ref()).await;
                        metrics_r.record_backlog_probe(backlog, read_bytes_before);
                    }
                    if let Err(e) = report_runtime_status_locked(
                        task_id,
                        run_id,
                        fencing_token,
                        "running_snapshot",
                        &metrics_r,
                        &cp_r,
                        None,
                        api_r.as_ref(),
                    )
                    .await
                    {
                        let mut g = err_r.lock().await;
                        if g.is_none() {
                            *g = Some(e);
                        }
                        let _ = cancel_tx_r.send(true);
                        break;
                    }
                }
            })
        };

        let mut handles = Vec::with_capacity(pending_keys.len());

        for key in pending_keys {
            let lkey = key.to_ascii_lowercase();
            let meta = schemas
                .read()
                .ok()
                .and_then(|guard| guard.get(&lkey).cloned());
            let Some(meta) = meta else { continue };
            let src_c = src_mysql.clone();
            let sink_c = sink_client.clone();
            let cfg_c = config.clone();
            let adv_c = adv.clone();
            let cp_c = checkpoint.clone();
            let pl_c = persist_lock.clone();
            let wal_c = wal.clone();
            let metrics_c = metrics.clone();
            let api_c = control_plane.cloned();
            let cancel_tx_c = phase1_cancel_tx.clone();
            let cancel_rx_c = phase1_cancel_rx.clone();
            let tsem_c = table_sem.clone();
            let sem_c = chunk_sem.clone();
            let last_cp_c = last_snap_cp.clone();

            handles.push(tokio::spawn(async move {
                let _table_permit = tsem_c.acquire_owned().await?;
                if *cancel_rx_c.borrow() {
                    return Ok(());
                }
                let res = snapshot_single_table(
                    task_id,
                    run_id,
                    fencing_token,
                    &src_c,
                    &sink_c,
                    &meta,
                    &cfg_c,
                    &adv_c,
                    &cp_c,
                    &pl_c,
                    &wal_c,
                    &metrics_c,
                    api_c.as_ref(),
                    sem_c,
                    last_cp_c,
                    cancel_rx_c,
                    true,
                )
                .await;
                if res.is_err() {
                    // Immediately signal sibling tables/chunks to abort instead of waiting hours
                    let _ = cancel_tx_c.send(true);
                }
                res
            }));
        }

        let mut snap_err: Option<anyhow::Error> = None;
        for h in handles {
            match h.await.context("snapshot task join error") {
                Ok(Ok(())) => {}
                Ok(Err(e)) if snap_err.is_none() => snap_err = Some(e),
                Err(e) if snap_err.is_none() => snap_err = Some(e),
                _ => {}
            }
        }
        snap_reporter.abort();
        stop_forwarder.abort();
        if snap_err.is_none() {
            snap_err = phase1_err.lock().await.take();
        }
        if let Some(e) = snap_err {
            return Err(e);
        }

        if *stop_rx.borrow() {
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

        // Baseline reconciliation after full snapshot if enabled — run asynchronously in background
        // so entering Phase 2 incremental binlog catch-up is NEVER blocked by slow COUNT/CHECKSUM queries (F-1).
        if config.reconcile.enabled {
            let metas_snap: Vec<TableRuntimeMeta> = schemas
                .read()
                .map(|guard| guard.values().cloned().collect())
                .unwrap_or_default();
            let pairs = build_realtime_reconcile_pairs(
                source_ds.id,
                target_ds.engine_type,
                &metas_snap,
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
    }

    // 5. Phase 2: Enter continuous Binlog CDC incremental stream with dynamic table addition + live DDL
    {
        metrics.mark_incremental_started();
        // Return freed Phase 1 concurrent snapshot arenas to Linux OS promptly so incremental RSS settles.
        release_unused_heap_to_os();
        checkpoint.lock().await.phase = TaskPhase::Incremental;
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
        if let Some(api) = control_plane {
            let pos_desc = {
                let cp = checkpoint.lock().await;
                cp.binlog
                    .as_ref()
                    .map(|b| format!("{}:{}", b.file, b.pos))
                    .unwrap_or_else(|| "gtid".to_string())
            };
            let phase2_msg = if bg_resume_snapshot_keys.is_empty() {
                format!("全量初始化完成，已进入实时增量同步阶段 (pos={})", pos_desc)
            } else {
                format!(
                    "已恢复实时增量同步阶段 (pos={})，{} 张未完成动态全量表将在后台断点续传，不阻塞已有增量表",
                    pos_desc,
                    bg_resume_snapshot_keys.len()
                )
            };
            api.report_log_line(task_id, run_id, fencing_token, "INFO", phase2_msg)
                .await;
        }
    }

    // Unified atomic buffer combining per-table events, incremental byte counts, matching latest_pos,
    // and deferred events for tables undergoing dynamic snapshot.
    let buffers: SharedBuffers = Arc::new(Mutex::new(PendingBufferState::default()));
    let row_skip: SharedRowSkip = Arc::new(StdRwLock::new(RowSkipSnapshot::default()));
    {
        let bg_watermarks: Vec<(String, Option<BinlogPosition>)> = {
            let cp_init = checkpoint.lock().await;
            sync_row_skip_from_checkpoint(&row_skip, &cp_init);
            if !bg_resume_snapshot_keys.is_empty() {
                metrics.mark_snapshot_started(&cp_init);
                bg_resume_snapshot_keys
                    .iter()
                    .map(|key| {
                        let wm = cp_init.tables.get(key).and_then(|t| {
                            t.snapshot_low_watermark
                                .clone()
                                .or_else(|| cp_init.binlog.clone())
                        });
                        (key.clone(), wm)
                    })
                    .collect()
            } else {
                Vec::new()
            }
        };
        if !bg_watermarks.is_empty() {
            let mut bstate = buffers.lock().await;
            for (key, wm) in bg_watermarks {
                let lkey = key.to_ascii_lowercase();
                set_table_catching_up(&row_skip, &lkey, true);
                if let Some(pos) = wm {
                    bstate.active_low_watermarks.insert(key, pos);
                }
            }
            sync_row_skip_from_buffers(&row_skip, &bstate);
        }
    }
    let flush_lock: Arc<Mutex<()>> = Arc::new(Mutex::new(()));
    let checkpoint_interval = Duration::from_secs(config.runtime.checkpoint_interval_secs.max(5));
    let flush_interval = Duration::from_millis(adv.sink_flush_interval_ms.max(500));
    let last_checkpoint_at = Arc::new(Mutex::new(Instant::now()));
    let last_flush_at = Arc::new(Mutex::new(Instant::now()));

    // Internal fatal error / fencing signal shared across Phase 2 background tasks
    let (bg_fatal_tx, bg_fatal_rx) = watch::channel(false);
    let bg_fatal_err: Arc<Mutex<Option<anyhow::Error>>> = Arc::new(Mutex::new(None));
    let bg_flush_failed = Arc::new(AtomicBool::new(false));

    // Background dynamic table command handler (runs concurrently without stopping live Binlog CDC)
    let dyn_handle = {
        let src_ds_dyn = source_ds.clone();
        let src_dyn = src_mysql.clone();
        let tgt_dyn = target_ds.clone();
        let sink_dyn = sink_client.clone();
        let cfg_dyn = config.clone();
        let adv_dyn = adv.clone();
        let schemas_dyn = schemas.clone();
        let buffers_dyn = buffers.clone();
        let row_skip_dyn = row_skip.clone();
        let flush_lock_dyn = flush_lock.clone();
        let cp_dyn = checkpoint.clone();
        let pl_dyn = persist_lock.clone();
        let wal_dyn = wal.clone();
        let metrics_dyn = metrics.clone();
        let api_dyn = control_plane.cloned();
        let row_img_dyn = source_row_image.clone();
        let matcher_dyn = scope_matcher.clone();
        let mut stop_dyn = stop_rx.clone();
        // Cap running-phase dynamic snapshots at <= 2 concurrent chunks so large dynamic
        // AddTables/ResnapshotTable jobs do not saturate source MySQL & target Doris against live CDC.
        let dyn_sem = Arc::new(Semaphore::new(
            config.runtime.snapshot_resource.parallelism.clamp(1, 2) as usize,
        ));
        tokio::spawn(async move {
            // 1. Auto-resume any interrupted Recovering tables whose paused_at_pos lagged behind cp.binlog
            for (sdb, stbl) in startup_auto_recover_tables {
                if *stop_dyn.borrow() {
                    return;
                }
                info!(
                    "Auto-resuming interrupted Recovering table {}.{} on task={} in Phase 2 background",
                    sdb, stbl, task_id
                );
                if let Err(e) = handle_dynamic_table_command(
                    DynamicTableCommand::RecoverTable {
                        source_db: sdb.clone(),
                        source_table: stbl.clone(),
                    },
                    task_id,
                    run_id,
                    fencing_token,
                    &src_ds_dyn,
                    &src_dyn,
                    &tgt_dyn,
                    &sink_dyn,
                    &cfg_dyn,
                    &adv_dyn,
                    &row_img_dyn,
                    &matcher_dyn,
                    &schemas_dyn,
                    &buffers_dyn,
                    &row_skip_dyn,
                    &flush_lock_dyn,
                    &cp_dyn,
                    &pl_dyn,
                    &wal_dyn,
                    &metrics_dyn,
                    api_dyn.as_ref(),
                    dyn_sem.clone(),
                    stop_dyn.clone(),
                )
                .await
                {
                    let interrupted =
                        *stop_dyn.borrow() || format!("{:#}", e).contains("STOP_SIGNAL");
                    if interrupted {
                        return;
                    }
                    let err_chain = format!("{:#}", e);
                    error!(
                        "Startup auto-recover failed for {}.{} on task={}: {}",
                        sdb, stbl, task_id, err_chain
                    );
                    if let Some(api) = api_dyn.as_ref() {
                        api.report_log_line(
                            task_id,
                            run_id,
                            fencing_token,
                            "ERROR",
                            format!("重启自动恢复表 {}.{} 追平失败: {}", sdb, stbl, err_chain),
                        )
                        .await;
                    }
                }
            }

            // 2. Resume any interrupted dynamic AddTables/Resnapshot tables in Phase 2 background
            for key in bg_resume_snapshot_keys {
                if *stop_dyn.borrow() {
                    return;
                }
                if let Err(e) = resume_background_table_snapshot(
                    &key,
                    task_id,
                    run_id,
                    fencing_token,
                    &src_ds_dyn,
                    &src_dyn,
                    &tgt_dyn,
                    &sink_dyn,
                    &cfg_dyn,
                    &adv_dyn,
                    &row_img_dyn,
                    &schemas_dyn,
                    &buffers_dyn,
                    &row_skip_dyn,
                    &flush_lock_dyn,
                    &cp_dyn,
                    &pl_dyn,
                    &wal_dyn,
                    &metrics_dyn,
                    api_dyn.as_ref(),
                    dyn_sem.clone(),
                    stop_dyn.clone(),
                )
                .await
                {
                    let interrupted =
                        *stop_dyn.borrow() || format!("{:#}", e).contains("STOP_SIGNAL");
                    if interrupted {
                        return;
                    }
                    let err_chain = format!("{:#}", e);
                    error!(
                        "Background snapshot resume failed for {} on task={}: {}",
                        key, task_id, err_chain
                    );
                    if let Some(api) = api_dyn.as_ref() {
                        api.report_log_line(
                            task_id,
                            run_id,
                            fencing_token,
                            "ERROR",
                            format!("重启后台续传动态全量表 {} 失败: {}", key, err_chain),
                        )
                        .await;
                    }
                }
            }

            loop {
                tokio::select! {
                    _ = stop_dyn.changed() => {
                        if *stop_dyn.borrow() {
                            break;
                        }
                    }
                    maybe_cmd = dynamic_rx.recv() => {
                        let Some(raw_cmd) = maybe_cmd else { break };
                        let (dyn_cmd, dyn_ack) = raw_cmd.into_parts();
                        match handle_dynamic_table_command(
                            dyn_cmd,
                            task_id,
                            run_id,
                            fencing_token,
                            &src_ds_dyn,
                            &src_dyn,
                            &tgt_dyn,
                            &sink_dyn,
                            &cfg_dyn,
                            &adv_dyn,
                            &row_img_dyn,
                            &matcher_dyn,
                            &schemas_dyn,
                            &buffers_dyn,
                            &row_skip_dyn,
                            &flush_lock_dyn,
                            &cp_dyn,
                            &pl_dyn,
                            &wal_dyn,
                            &metrics_dyn,
                            api_dyn.as_ref(),
                            dyn_sem.clone(),
                            stop_dyn.clone(),
                        ).await {
                            Ok(()) => {
                                if let Some(ack) = dyn_ack {
                                    ack.complete();
                                }
                            }
                            Err(e) => {
                                let err_chain = format!("{:#}", e);
                                let interrupted = *stop_dyn.borrow()
                                    || err_chain.contains("STOP_SIGNAL");
                                if !interrupted {
                                    if let Some(ack) = dyn_ack {
                                        ack.complete();
                                    }
                                }
                                error!(
                                    "Dynamic table command failed on task={}: {}",
                                    task_id, err_chain
                                );
                                if let Some(api) = api_dyn.as_ref() {
                                    api.report_log_line(
                                        task_id,
                                        run_id,
                                        fencing_token,
                                        "ERROR",
                                        format!("动态表运维指令执行失败: {}", err_chain),
                                    )
                                    .await;
                                }
                            }
                        }
                    }
                }
            }
        })
    };

    // Background periodic flusher ensures low-traffic tables commit within `flush_interval`
    // and atomically promotes ONLY the binlog position drained alongside the flushed events.
    let bg_flush_handle = {
        let buffers_bg = buffers.clone();
        let row_skip_bg = row_skip.clone();
        let schemas_bg = schemas.clone();
        let tgt_bg = target_ds.clone();
        let sink_bg = sink_client.clone();
        let cfg_bg = config.clone();
        let adv_bg = adv.clone();
        let cp_bg = checkpoint.clone();
        let pl_bg = persist_lock.clone();
        let flush_lock_bg = flush_lock.clone();
        let wal_bg = wal.clone();
        let metrics_bg = metrics.clone();
        let api_bg = control_plane.cloned();
        let last_fl_bg = last_flush_at.clone();
        let last_cp_bg = last_checkpoint_at.clone();
        let mut stop_bg = stop_rx.clone();
        let fatal_tx_bg = bg_fatal_tx.clone();
        let fatal_err_bg = bg_fatal_err.clone();
        let flush_failed_bg = bg_flush_failed.clone();
        tokio::spawn(async move {
            let mut wal_persist_failures: u32 = 0;
            loop {
                tokio::select! {
                    _ = tokio::time::sleep(flush_interval) => {}
                    _ = stop_bg.changed() => {
                        if *stop_bg.borrow() { break; }
                    }
                }
                if *stop_bg.borrow() {
                    break;
                }
                let has_data = !buffers_bg.lock().await.is_empty();
                let due_cp = last_cp_bg.lock().await.elapsed() >= checkpoint_interval;
                if !has_data && !due_cp {
                    continue;
                }
                let _fl_guard = flush_lock_bg.lock().await;
                match flush_all_buffers(
                    task_id,
                    run_id,
                    fencing_token,
                    &buffers_bg,
                    Some(&row_skip_bg),
                    &schemas_bg,
                    &tgt_bg,
                    &sink_bg,
                    &cfg_bg,
                    &adv_bg,
                    &cp_bg,
                    &pl_bg,
                    &wal_bg,
                    &metrics_bg,
                    api_bg.as_ref(),
                )
                .await
                {
                    Ok(outcome) => {
                        *last_fl_bg.lock().await = Instant::now();
                        if let Some(oldest_read) = outcome.oldest_read_ts_ms {
                            let commit_ms = Utc::now().timestamp_millis();
                            metrics_bg
                                .transport_lag_ms
                                .store((commit_ms - oldest_read).max(0), Ordering::Relaxed);
                        }
                        if let Some(pos) = outcome.committed_pos {
                            advance_safe_global_binlog_pos(&cp_bg, &buffers_bg, &pos).await;
                        }
                        // Honor configured `checkpoint_interval_secs` (2PC / ExactlyOnce already persists
                        // atomically inside `flush_all_buffers`; AtLeastOnce should NOT fsync & POST
                        // multi-MB whole-DB checkpoints on every 1-3s flush).
                        if due_cp {
                            if let Err(e) = persist_checkpoint_locked(
                                &cp_bg,
                                &pl_bg,
                                &wal_bg,
                                api_bg.as_ref(),
                            )
                            .await
                            {
                                let err_s = format!("{:#}", e);
                                wal_persist_failures = wal_persist_failures.saturating_add(1);
                                error!(
                                    "Background periodic checkpoint WAL persist failed (streak={}) for task={}: {}",
                                    wal_persist_failures, task_id, err_s
                                );
                                if err_s.contains("FENCING_CONFLICT")
                                    || wal_persist_failures >= 3
                                {
                                    let mut g = fatal_err_bg.lock().await;
                                    if g.is_none() {
                                        *g = Some(e);
                                    }
                                    let _ = fatal_tx_bg.send(true);
                                    break;
                                }
                            } else {
                                wal_persist_failures = 0;
                                *last_cp_bg.lock().await = Instant::now();
                            }
                        }
                    }
                    Err(e) => {
                        let err_s = format!("{:#}", e);
                        let is_fatal = err_s.contains("FENCING_CONFLICT")
                            || err_s.contains(FATAL_POLICY_PREFIX)
                            || err_s.contains("DDL synchronization halted")
                            || err_s.contains("NOT NULL violation");
                        if is_fatal {
                            error!(
                                "Background periodic flush hit fatal error for task={}: {}",
                                task_id, err_s
                            );
                            let mut g = fatal_err_bg.lock().await;
                            if g.is_none() {
                                *g = Some(e);
                            }
                            let _ = fatal_tx_bg.send(true);
                            break;
                        }
                        warn!(
                            "Background periodic flush failed for task={} (triggering reconnect/retry): {}",
                            task_id, err_s
                        );
                        // Signal main binlog stream to interrupt and run reconnect backoff instead
                        // of silently continuing with failed/restored buffers.
                        flush_failed_bg.store(true, Ordering::Relaxed);
                        let _ = fatal_tx_bg.send(true);
                    }
                }
            }
        })
    };

    // Independent 5s incremental telemetry reporter (never acquires flush_lock):
    // keeps lag/trend/catch-up ETA fresh even during quiet windows or blocked target writes,
    // probes MySQL SHOW BINARY LOGS every 10s while catching up (30s once caught up) using the
    // monotonic stream position (never regressing to stale cp.binlog mid-flush), and propagates
    // FENCING_CONFLICT immediately.
    let inc_telemetry_reporter = {
        let cp_t = checkpoint.clone();
        let buffers_t = buffers.clone();
        let metrics_t = metrics.clone();
        let src_t = src_mysql.clone();
        let api_t = control_plane.cloned();
        let stop_t = stop_rx.clone();
        let fatal_tx_t = bg_fatal_tx.clone();
        let fatal_err_t = bg_fatal_err.clone();
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_secs(5));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            ticker.tick().await;
            let mut tick_count: u64 = 0;
            loop {
                ticker.tick().await;
                if *stop_t.borrow() {
                    break;
                }
                tick_count += 1;
                // Periodically (~every 5 min) return freed allocator pages after catch-up bursts / resnapshots.
                if tick_count.is_multiple_of(60) {
                    release_unused_heap_to_os();
                }
                let should_probe = if tick_count == 1 {
                    true
                } else if metrics_t.is_lagging_for_probe() {
                    tick_count % 2 == 1
                } else {
                    tick_count % 6 == 1
                };
                if should_probe {
                    let read_bytes_before = metrics_t.binlog_read_bytes.load(Ordering::Relaxed);
                    let mut latest_pos = metrics_t.latest_stream_position().or_else(|| {
                        buffers_t
                            .try_lock()
                            .ok()
                            .and_then(|b| b.latest_pos.clone())
                    });
                    if latest_pos.is_none() {
                        latest_pos = cp_t.lock().await.binlog.clone();
                    }
                    let backlog = probe_mysql_binlog_backlog(&src_t, latest_pos.as_ref()).await;
                    // Always write probe result (including None) so stale non-zero backlog never pins lag forever
                    metrics_t.record_backlog_probe(backlog, read_bytes_before);
                }
                if let Err(e) = report_runtime_status_locked(
                    task_id,
                    run_id,
                    fencing_token,
                    "running_incremental",
                    &metrics_t,
                    &cp_t,
                    None,
                    api_t.as_ref(),
                )
                .await
                {
                    let mut g = fatal_err_t.lock().await;
                    if g.is_none() {
                        *g = Some(e);
                    }
                    let _ = fatal_tx_t.send(true);
                    break;
                }
            }
        })
    };


    let phase2_bg_guard = AbortGuard::new(vec![dyn_handle, bg_flush_handle, inc_telemetry_reporter]);
    run_mysql_binlog_stream_loop(MysqlStreamLoopCtx {
        task_id,
        run_id,
        fencing_token,
        wal_dir,
        source_ds,
        target_ds,
        config,
        adv: &adv,
        scope_matcher: &scope_matcher,
        wal: &wal,
        persist_lock: &persist_lock,
        checkpoint: &checkpoint,
        metrics: &metrics,
        src_mysql: &src_mysql,
        source_row_image: &source_row_image,
        sink_client: &sink_client,
        same_physical_instance,
        schemas: &schemas,
        buffers: &buffers,
        row_skip: &row_skip,
        flush_lock: &flush_lock,
        checkpoint_interval,
        flush_interval,
        last_checkpoint_at: &last_checkpoint_at,
        last_flush_at: &last_flush_at,
        bg_fatal_tx: &bg_fatal_tx,
        bg_fatal_rx: &bg_fatal_rx,
        bg_fatal_err: &bg_fatal_err,
        bg_flush_failed: &bg_flush_failed,
        timestamp_filter_ms,
        control_plane,
        stop_rx,
        phase2_bg_guard,
    })
    .await
}
