use super::*;

/// Directed single-table Binlog catch-up from `start_pos` up to `end_pos` used by `RecoverTable`
/// so events missed during `PartialStop` isolation (INSERT/UPDATE/DELETE) are faithfully replayed (P0-4).
#[allow(clippy::too_many_arguments)]
pub(super) async fn catchup_single_table_binlog(
    task_id: i64,
    run_id: i64,
    fencing_token: i64,
    source_ds: &DataSourceSpec,
    src_mysql: &MysqlClient,
    target_ds: &DataSourceSpec,
    sink: &RealtimeSinkClient,
    meta: &TableRuntimeMeta,
    config: &RealtimeTaskConfig,
    adv: &EffectiveAdvancedParams,
    source_row_image: &str,
    metrics: &Arc<SharedMetrics>,
    control_plane: Option<&ControlPlaneClient>,
    start_pos: BinlogPosition,
    end_pos: BinlogPosition,
    stop_rx: watch::Receiver<bool>,
) -> Result<(u64, TableRuntimeMeta)> {
    if start_pos.has_reached(&end_pos) {
        return Ok((0, meta.clone()));
    }
    // Use collision-resistant 900_000..=998_999 range mixing (task_id, source_ds.id) so
    // multi-source shards on the same MySQL instance never collide on catchup server_id.
    let catchup_server_id = derive_catchup_server_id(task_id, source_ds.id);
    let use_gtid = start_pos
        .gtid_set
        .as_deref()
        .is_some_and(|s| !s.trim().is_empty());
    let sdb_l = meta.source_db.to_ascii_lowercase();
    let stbl_l = meta.source_table.to_ascii_lowercase();
    let needs_before_row = meta.row_filter.is_some();
    let catchup_spill_dir =
        std::env::temp_dir().join(format!("rustcdc_tx_spill_catchup_{}", task_id));
    let mut consumer =
        MysqlBinlogConsumer::new(source_ds.clone(), catchup_server_id, start_pos, use_gtid)
            .with_heartbeat_interval_ms(adv.heartbeat_interval_ms.min(5_000))
            .with_connect_timeout_secs(adv.connect_timeout_secs)
            .with_connect_max_retries(adv.connect_max_retries)
            .with_enable_time_adjuster(adv.enable_time_adjuster)
            .with_timezone(config.source.timezone.clone())
            .with_max_tx_buffer_bytes(adv.binlog_max_tx_bytes)
            .with_tx_spill_dir(catchup_spill_dir)
            .with_tx_spill_threshold_bytes(adv.binlog_tx_spill_threshold_bytes)
            .with_before_row_predicate(move |_, _| needs_before_row)
            .with_table_filter(move |db, tbl| {
                db.eq_ignore_ascii_case(&sdb_l) && tbl.eq_ignore_ascii_case(&stbl_l)
            });
    if let Some(ka_ms) = adv.connect_keep_alive_interval_ms {
        consumer = consumer.with_connect_keep_alive_interval_ms(ka_ms);
    }

    let (local_stop_tx, local_stop_rx) = watch::channel(false);
    let mut ext_stop = stop_rx.clone();
    let ltx = local_stop_tx.clone();
    let stop_fwd = tokio::spawn(async move {
        loop {
            if *ext_stop.borrow() {
                let _ = ltx.send(true);
                break;
            }
            if ext_stop.changed().await.is_err() {
                break;
            }
        }
    });

    let live_meta_schema = Arc::new(StdRwLock::new(meta.source_schema.clone()));
    let lookup_meta_schema = live_meta_schema.clone();
    let ddl_meta_schema = live_meta_schema.clone();
    let live_target_meta = Arc::new(Mutex::new(meta.clone()));
    let src_mysql_m_ds_id = source_ds.id;
    let src_engine_c = source_ds.engine_type;
    let src_mysql_c = src_mysql.clone();
    let row_img_c = source_row_image.to_string();
    let tgt_ds_c = target_ds.clone();
    let cfg_c = config.clone();
    let adv_c = adv.clone();
    let sink_c = sink.clone();
    let metrics_c = metrics.clone();
    let api_c = control_plane.cloned();
    let end_pos_c = end_pos.clone();
    let ltx_done = local_stop_tx.clone();
    let replayed = Arc::new(AtomicU64::new(0));
    let replayed_c = replayed.clone();
    let batch_buf: Arc<Mutex<Vec<(DmlOp, RowRecord)>>> = Arc::new(Mutex::new(Vec::new()));
    let batch_buf_c = batch_buf.clone();
    let live_target_meta_c = live_target_meta.clone();
    let stop_for_yield_c = stop_rx.clone();
    let fold_mode = effective_upsert_materialize(adv.upsert_materialize, config.target.write_mode);

    let stream_res = consumer
        .run_stream(
            move |_, _| lookup_meta_schema.read().ok().map(|g| g.clone()),
            move |msg| {
                let meta_arc = live_target_meta_c.clone();
                let ddl_schema_m = ddl_meta_schema.clone();
                let src_mysql_m = src_mysql_c.clone();
                let row_img_m = row_img_c.clone();
                let tgt_ds_m = tgt_ds_c.clone();
                let cfg_m = cfg_c.clone();
                let adv_m = adv_c.clone();
                let sink_m = sink_c.clone();
                let metrics_m = metrics_c.clone();
                let api_m = api_c.clone();
                let end_m = end_pos_c.clone();
                let ltx_m = ltx_done.clone();
                let rep_m = replayed_c.clone();
                let buf_m = batch_buf_c.clone();
                let mut stop_yield_m = stop_for_yield_c.clone();
                async move {
                    match msg {
                        BinlogMessage::Transaction {
                            events,
                            position,
                            tx_gtid,
                            is_tx_end,
                            ..
                        } => {
                            // Partition strictly at `end_m`: transactions strictly after `end_m`
                            // are buffered in `deferred_snapshotting` by the live stream.
                            if !is_tx_already_committed(tx_gtid.as_ref(), &position, &end_m) {
                                let _ = ltx_m.send(true);
                                return Ok(());
                            }
                            let meta_m = meta_arc.lock().await.clone();
                            for ev in events {
                                if cfg_m.source.filtered_ops.contains(&ev.op) {
                                    continue;
                                }
                                let key = CheckpointState::table_key(&ev.source_db, &ev.source_table);
                                let normalized_row = remap_synthetic_row(ev.row, &meta_m.source_schema);
                                let normalized_before = ev
                                    .before_row
                                    .map(|b| remap_synthetic_row(b, &meta_m.source_schema));
                                let (filtered_op, filtered_row) = if let Some(ref rf) = meta_m.row_filter
                                {
                                    match apply_realtime_row_filter(
                                        rf,
                                        ev.op,
                                        normalized_row,
                                        normalized_before,
                                        &key,
                                    )? {
                                        Some(p) => p,
                                        None => continue,
                                    }
                                } else {
                                    (ev.op, normalized_row)
                                };
                                let Some((eff_op, hydrated_row)) = hydrate_realtime_dql_row(
                                    &src_mysql_m,
                                    src_engine_c,
                                    &meta_m,
                                    filtered_op,
                                    filtered_row,
                                )
                                .await?
                                else {
                                    continue;
                                };
                                let excl = meta_m
                                    .override_cfg
                                    .as_ref()
                                    .map(|o| o.excluded_columns.as_slice())
                                    .unwrap_or(&[]);
                                let biz_dt = if !meta_m.effective_field_mappings.is_empty() {
                                    current_biz_date_in_tz(&cfg_m.source.timezone)
                                } else {
                                    String::new()
                                };
                                let mapped_base = apply_realtime_exclusions_and_mappings(
                                    hydrated_row,
                                    &meta_m.effective_field_mappings,
                                    excl,
                                    &biz_dt,
                                    eff_op == DmlOp::Update
                                        || eff_op == DmlOp::Delete
                                        || row_img_m.eq_ignore_ascii_case("MINIMAL"),
                                    &cfg_m.source.timezone,
                                )?;
                                if let Some(target_row) = prepare_realtime_target_row_with_ds(
                                    &mapped_base,
                                    Some(src_mysql_m_ds_id),
                                    &ev.source_db,
                                    &ev.source_table,
                                    eff_op,
                                    ev.event_ts_ms,
                                    cfg_m.target.case_strategy,
                                    &[],
                                    Some(&meta_m.target_schema),
                                    adv_m.not_null_enforcer,
                                    &cfg_m.target.system_metadata,
                                    &cfg_m.source.timezone,
                                )? {
                                    let mut b = buf_m.lock().await;
                                    b.push((eff_op, target_row));
                                    rep_m.fetch_add(1, Ordering::Relaxed);
                                    if b.len() >= adv_m.sink_max_rows.clamp(500, 10_000) {
                                        let to_write = fold_batch_by_primary_key(
                                            std::mem::take(&mut *b),
                                            &meta_m.target_schema.primary_keys,
                                            fold_mode,
                                        );
                                        drop(b);
                                        maybe_yield_for_incremental_lag(&metrics_m, &mut stop_yield_m).await?;
                                        write_events_to_target(
                                            task_id,
                                            run_id,
                                            fencing_token,
                                            &sink_m,
                                            &meta_m,
                                            &to_write,
                                            &cfg_m,
                                            &metrics_m,
                                            api_m.as_ref(),
                                            false,
                                            None,
                                        )
                                        .await?;
                                    }
                                }
                            }
                            if is_tx_end && position.has_reached(&end_m) {
                                let _ = ltx_m.send(true);
                            }
                        }
                        BinlogMessage::Ddl {
                            schema,
                            sql,
                            position,
                            tx_gtid,
                            ..
                        } => {
                            if !is_tx_already_committed(tx_gtid.as_ref(), &position, &end_m) {
                                let _ = ltx_m.send(true);
                                return Ok(());
                            }
                            let meta_snap = meta_arc.lock().await.clone();
                            let ops = translate_mysql_ddl_with_context(
                                &sql,
                                &schema,
                                &schema,
                                "",
                                tgt_ds_m.engine_type,
                                cfg_m.target.case_strategy,
                                &cfg_m.runtime.ddl_policy,
                                adv_m.timestamp_precision,
                                Some(&cfg_m.target),
                                &meta_snap.target_schema.primary_keys,
                            );
                            let matching_ops: Vec<_> = ops
                                .into_iter()
                                .filter(|op| {
                                    op.source_db.eq_ignore_ascii_case(&meta_snap.source_db)
                                        && op.source_table.eq_ignore_ascii_case(&meta_snap.source_table)
                                })
                                .collect();
                            let mut skip_source_evolve = false;
                            if !matching_ops.is_empty() {
                                // Flush pre-DDL catch-up rows before applying target DDL
                                let pre_ddl_rows = std::mem::take(&mut *buf_m.lock().await);
                                if !pre_ddl_rows.is_empty() {
                                    let folded = fold_batch_by_primary_key(
                                        pre_ddl_rows,
                                        &meta_snap.target_schema.primary_keys,
                                        fold_mode,
                                    );
                                    write_events_to_target(
                                        task_id,
                                        run_id,
                                        fencing_token,
                                        &sink_m,
                                        &meta_snap,
                                        &folded,
                                        &cfg_m,
                                        &metrics_m,
                                        api_m.as_ref(),
                                        false,
                                        None,
                                    )
                                    .await?;
                                }
                                for op in matching_ops {
                                    match op.action {
                                        DdlAction::Ignore => {}
                                        DdlAction::ErrorStop => {
                                            return Err(anyhow!(
                                                "{} 单表恢复追平期间遇到被 ErrorStop 阻断的 DDL ({}.{}): {}",
                                                FATAL_POLICY_PREFIX,
                                                op.source_db,
                                                op.source_table,
                                                op.description
                                            ));
                                        }
                                        DdlAction::AutoApply => {
                                            if op.kind == DdlEventKind::GhostCutOver {
                                                skip_source_evolve = true;
                                                let prev_src =
                                                    ddl_schema_m.read().ok().map(|s| s.clone());
                                                match apply_ghost_cutover_diff(
                                                    &src_mysql_m,
                                                    &tgt_ds_m,
                                                    &sink_m,
                                                    &op.source_db,
                                                    &op.source_table,
                                                    &meta_snap.target_db,
                                                    &meta_snap.target_table,
                                                    prev_src.as_ref(),
                                                    &cfg_m,
                                                    &adv_m,
                                                    &row_img_m,
                                                )
                                                .await
                                                {
                                                    Ok(new_meta) => {
                                                        if let Ok(mut s) = ddl_schema_m.write() {
                                                            *s = new_meta.source_schema.clone();
                                                        }
                                                        *meta_arc.lock().await = new_meta;
                                                    }
                                                    Err(e) => {
                                                        if evaluate_ddl_error(
                                                            cfg_m.runtime.ddl_policy.error_policy,
                                                            &e.to_string(),
                                                        ) != DdlErrorDecision::Ignore
                                                        {
                                                            return Err(anyhow!(
                                                                "{} 单表追平 GhostCutOver 失败 ({}.{}): {}",
                                                                FATAL_POLICY_PREFIX,
                                                                op.source_db,
                                                                op.source_table,
                                                                e
                                                            ));
                                                        }
                                                    }
                                                }
                                                continue;
                                            }
                                            if let Some(target_sql) = op.target_sql.as_deref() {
                                                match execute_ddl_on_sink(
                                                    &sink_m,
                                                    &meta_snap.target_db,
                                                    &meta_snap.target_table,
                                                    target_sql,
                                                )
                                                .await
                                                {
                                                    Ok(_) => {}
                                                    Err(e)
                                                        if is_idempotent_ddl_replay_error(
                                                            &op.kind,
                                                            &e.to_string(),
                                                        ) => {}
                                                    Err(e) => {
                                                        if evaluate_ddl_error(
                                                            cfg_m.runtime.ddl_policy.error_policy,
                                                            &e.to_string(),
                                                        ) != DdlErrorDecision::Ignore
                                                        {
                                                            return Err(anyhow!(
                                                                "{} 单表恢复追平应用 DDL 失败 ({}.{}): {}",
                                                                FATAL_POLICY_PREFIX,
                                                                op.source_db,
                                                                op.source_table,
                                                                e
                                                            ));
                                                        }
                                                    }
                                                }
                                            }
                                            if op.kind == DdlEventKind::RenameTable {
                                                skip_source_evolve = true;
                                                if let Some((new_db, new_tbl)) =
                                                    op.new_source_table.as_ref()
                                                {
                                                    if let Ok(new_meta) = prepare_table_meta(
                                                        &src_mysql_m,
                                                        &tgt_ds_m,
                                                        &sink_m,
                                                        new_db,
                                                        new_tbl,
                                                        &cfg_m,
                                                        &adv_m,
                                                        None,
                                                        &row_img_m,
                                                    )
                                                    .await
                                                    {
                                                        if let Ok(mut s) = ddl_schema_m.write() {
                                                            *s = new_meta.source_schema.clone();
                                                        }
                                                        *meta_arc.lock().await = new_meta;
                                                    }
                                                }
                                                continue;
                                            }
                                        }
                                    }
                                }
                                if !skip_source_evolve {
                                    // Refresh target schema cache after applying catch-up DDL
                                    let refreshed_tgt = match &sink_m {
                                        RealtimeSinkClient::Doris { sql: dc, .. } => {
                                            dc.introspect_table_schema(
                                                &meta_snap.target_db,
                                                &meta_snap.target_table,
                                            )
                                            .await
                                            .ok()
                                        }
                                        RealtimeSinkClient::Mysql(mc) => {
                                            mc.introspect_table_schema(
                                                &meta_snap.target_db,
                                                &meta_snap.target_table,
                                            )
                                            .await
                                            .ok()
                                        }
                                        RealtimeSinkClient::Generic { catalog, .. } => catalog
                                            .introspect_schema(&rustcdc_protocol::ResourceId::new(
                                                &meta_snap.target_db,
                                                &meta_snap.target_table,
                                            ))
                                            .await
                                            .ok(),
                                    };
                                    if let Some(ts) = refreshed_tgt {
                                        let is_uniq = ts.is_doris_unique();
                                        let mut guard = meta_arc.lock().await;
                                        guard.target_schema = ts;
                                        guard.target_is_unique = is_uniq;
                                    }
                                }
                            }
                            // Keep catch-up source schema & effective_field_mappings in sync with any
                            // ADD/DROP/RENAME column DDL executed while table was isolated (ENG-23).
                            if !skip_source_evolve {
                                let evolved_opt = if let Ok(mut s) = ddl_schema_m.write() {
                                    let prev_cols = s.columns.clone();
                                    if evolve_source_schema_from_mysql_ddl(&mut s, &sql, &schema) {
                                        Some((prev_cols, s.clone()))
                                    } else {
                                        None
                                    }
                                } else {
                                    None
                                };
                                if let Some((prev_cols, new_src_schema)) = evolved_opt {
                                    let mut guard = meta_arc.lock().await;
                                    guard.source_schema = new_src_schema;
                                    sync_effective_field_mappings_after_ddl(
                                        &mut guard, &prev_cols, &sql, &schema, &cfg_m,
                                    );
                                }
                            }
                            if position.has_reached(&end_m) {
                                let _ = ltx_m.send(true);
                            }
                        }
                        BinlogMessage::PositionAdvanced { position, .. }
                        | BinlogMessage::Heartbeat { position, .. } => {
                            if position.has_reached(&end_m) {
                                let _ = ltx_m.send(true);
                            }
                        }
                    }
                    Ok(())
                }
            },
            local_stop_rx,
        )
        .await;
    stop_fwd.abort();
    stream_res?;

    let mut final_meta = live_target_meta.lock().await.clone();
    if let Ok(evolved_src) = live_meta_schema.read() {
        final_meta.source_schema = evolved_src.clone();
    }
    let remaining = std::mem::take(&mut *batch_buf.lock().await);
    if !remaining.is_empty() {
        let folded = fold_batch_by_primary_key(
            remaining,
            &final_meta.target_schema.primary_keys,
            fold_mode,
        );
        write_events_to_target(
            task_id,
            run_id,
            fencing_token,
            sink,
            &final_meta,
            &folded,
            config,
            metrics,
            control_plane,
            false,
            None,
        )
        .await?;
    }
    Ok((replayed.load(Ordering::Relaxed), final_meta))
}

/// Zero-OOM two-pass Binlog catch-up and atomic handover after a dynamic `AddTables` or
/// `ResnapshotTable` snapshot finishes. Keeps the table in `row_skip.catching_up_tables` during
/// the entire snapshot and Pass 1 catch-up so the live stream never buffers unbounded events in
/// RAM (`deferred_snapshotting`) and existing tables never stall behind `flush_lock`.
#[allow(clippy::too_many_arguments)]
async fn finish_dynamic_snapshot_with_catchup(
    task_id: i64,
    run_id: i64,
    fencing_token: i64,
    source_ds: &DataSourceSpec,
    src_mysql: &MysqlClient,
    target_ds: &DataSourceSpec,
    sink: &RealtimeSinkClient,
    meta: &TableRuntimeMeta,
    config: &RealtimeTaskConfig,
    adv: &EffectiveAdvancedParams,
    source_row_image: &str,
    schemas: &SharedSchemas,
    buffers: &SharedBuffers,
    row_skip: &SharedRowSkip,
    flush_lock: &Arc<Mutex<()>>,
    checkpoint: &Arc<Mutex<CheckpointState>>,
    persist_lock: &Arc<Mutex<()>>,
    wal: &LocalCheckpointStore,
    metrics: &Arc<SharedMetrics>,
    control_plane: Option<&ControlPlaneClient>,
    key: &str,
    lkey: &str,
    snap_low_wm: &BinlogPosition,
    fold_mode: UpsertMaterialize,
    stop_rx: watch::Receiver<bool>,
) -> Result<u64> {
    // Check under flush_lock whether the main stream has moved strictly past `snap_low_wm`.
    // If not, promote directly to Streaming at `snap_low_wm` with zero extra binlog connections.
    let catchup_end_1 = {
        let _fl = flush_lock.lock().await;
        let mut bstate = buffers.lock().await;
        let cur_pos = match metrics
            .latest_stream_position()
            .or_else(|| bstate.latest_pos.clone())
        {
            Some(p) => Some(p),
            None => checkpoint.lock().await.binlog.clone(),
        };
        match resolve_dynamic_catchup_bound(cur_pos.as_ref(), snap_low_wm) {
            None => {
                bstate.active_low_watermarks.remove(key);
                bstate.deferred_cutoff_watermarks.remove(lkey);
                let (final_scols, final_spks) = table_schema_to_saved_cols(&meta.source_schema);
                {
                    let mut cp = checkpoint.lock().await;
                    if let Some(t) = cp.tables.get_mut(key) {
                        t.stage = TableStage::Streaming;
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
                        t.snapshot_low_watermark = None;
                        t.paused_at_pos = None;
                        t.last_error = None;
                        t.committed_pos = Some(snap_low_wm.clone());
                        t.source_columns = final_scols;
                        t.source_primary_keys = final_spks;
                    }
                    sync_row_skip_from_checkpoint(row_skip, &cp);
                }
                sync_row_skip_from_buffers(row_skip, &bstate);
                set_table_catching_up(row_skip, lkey, false);
                None
            }
            Some(end_p) => Some(end_p),
        }
    };
    let Some(catchup_end_1) = catchup_end_1 else {
        persist_checkpoint_locked(checkpoint, persist_lock, wal, control_plane).await?;
        return Ok(0);
    };

    if !snap_low_wm.file.is_empty() {
        let live_logs = src_mysql.read_binary_logs().await.unwrap_or_default();
        if !live_logs.is_empty() && !live_logs.iter().any(|f| f.name == snap_low_wm.file) {
            return Err(anyhow!(
                "{} 动态快照完成时起始 Binlog ({}:{}) 已被源库清理，无法无损追平快照期间增量；请调大源库 binlog 保留时间或为超大表拆分独立同步任务",
                FATAL_POLICY_PREFIX,
                snap_low_wm.file,
                snap_low_wm.pos
            ));
        }
    }

    // Pass 1: directed single-table binlog catch-up (snap_low_wm, catchup_end_1] WITHOUT holding flush_lock
    let (replayed_p1, mut evolved_meta) = catchup_single_table_binlog(
        task_id,
        run_id,
        fencing_token,
        source_ds,
        src_mysql,
        target_ds,
        sink,
        meta,
        config,
        adv,
        source_row_image,
        metrics,
        control_plane,
        snap_low_wm.clone(),
        catchup_end_1.clone(),
        stop_rx.clone(),
    )
    .await?;
    let mut total_replayed = replayed_p1;
    if *stop_rx.borrow() {
        return Err(anyhow!("STOP_SIGNAL: 动态快照单表追平被停机中断"));
    }

    // Brief handover lock (ENG-03 / ENG-04):
    // 1. Publish evolved Pass-1 schema, insert `deferred_snapshotting[key]`, and clear
    //    `catching_up_tables` FIRST so no subsequent RowsEvent is skipped.
    // 2. Capture `h_end` from `src_mysql.read_master_status()` (falling back to live stream pos)
    //    so `h_end` is guaranteed >= every binlog event already read while `catching_up_tables` was true.
    // 3. Publish `deferred_cutoff_watermarks[lkey] = h_end` and run Pass 2 `(catchup_end_1, h_end]`.
    let handover_end = {
        let _fl = flush_lock.lock().await;
        let (scols, spks) = table_schema_to_saved_cols(&evolved_meta.source_schema);
        if let Ok(mut g) = schemas.write() {
            g.insert(lkey.to_string(), evolved_meta.clone());
        }
        {
            let mut bstate = buffers.lock().await;
            bstate.deferred_snapshotting.entry(key.to_string()).or_default();
            bstate
                .active_low_watermarks
                .insert(key.to_string(), catchup_end_1.clone());
            {
                let mut cp = checkpoint.lock().await;
                if let Some(t) = cp.tables.get_mut(key) {
                    t.stage = TableStage::Recovering;
                    t.completed_chunks.clear();
                    t.completed_chunks.shrink_to_fit();
                    t.total_chunks = 0;
                    t.snapshot_plan = None;
                    t.snapshot_low_watermark = None;
                    t.paused_at_pos = Some(catchup_end_1.clone());
                    t.inc_rows = t.inc_rows.saturating_add(replayed_p1);
                    t.source_columns = scols;
                    t.source_primary_keys = spks;
                    t.schema_version = t.schema_version.saturating_add(1);
                }
                sync_row_skip_from_checkpoint(row_skip, &cp);
            }
            set_table_catching_up(row_skip, lkey, false);
        }
        let master_pos = src_mysql.read_master_status().await.ok();
        let mut bstate = buffers.lock().await;
        let stream_pos = metrics
            .latest_stream_position()
            .or_else(|| bstate.latest_pos.clone());
        let base_end = advance_committed_pos_with_watermark(stream_pos, catchup_end_1.clone());
        let h_end = advance_committed_pos_with_watermark(master_pos, base_end);
        bstate
            .deferred_cutoff_watermarks
            .insert(lkey.to_string(), h_end.clone());
        sync_row_skip_from_buffers(row_skip, &bstate);
        h_end
    };
    // Persist Pass-1 progress (`Recovering` + `paused_at_pos = catchup_end_1`) outside `flush_lock`
    // so a restart during Pass 2 seamlessly promotes to `Streaming` at `catchup_end_1` without replaying Pass 1.
    persist_checkpoint_locked(checkpoint, persist_lock, wal, control_plane).await?;

    // Pass 2: micro-catchup for the tiny (catchup_end_1, handover_end] window WITHOUT holding flush_lock
    let mut replayed_tail_total = 0u64;
    if !catchup_end_1.has_reached(&handover_end) {
        let (replayed_tail, evolved_meta_tail) = catchup_single_table_binlog(
            task_id,
            run_id,
            fencing_token,
            source_ds,
            src_mysql,
            target_ds,
            sink,
            &evolved_meta,
            config,
            adv,
            source_row_image,
            metrics,
            control_plane,
            catchup_end_1.clone(),
            handover_end.clone(),
            stop_rx.clone(),
        )
        .await?;
        replayed_tail_total = replayed_tail;
        total_replayed = total_replayed.saturating_add(replayed_tail);
        evolved_meta = evolved_meta_tail;
        if *stop_rx.borrow() {
            return Err(anyhow!("STOP_SIGNAL: 动态快照尾部追平被停机中断"));
        }
    }

    // Final atomic drain of the tiny deferred tail accumulated during Pass 2 and promote to Streaming
    let _fl = flush_lock.lock().await;
    // ENG-06: never clobber a newer live-DDL-evolved schema when promoting Pass 2 -> Streaming.
    let schema_already_newer = schemas
        .read()
        .ok()
        .and_then(|g| g.get(lkey).and_then(|m| m.last_ddl_pos.clone()))
        .is_some_and(|live_pos| !live_pos.is_already_covered_by(&handover_end));
    let (final_scols, final_spks) = table_schema_to_saved_cols(&evolved_meta.source_schema);
    if !schema_already_newer {
        if let Ok(mut g) = schemas.write() {
            g.insert(lkey.to_string(), evolved_meta.clone());
        }
    }
    let latest_pos = loop {
        if *stop_rx.borrow() {
            return Err(anyhow!("STOP_SIGNAL: 动态快照尾段切换被停机中断"));
        }
        let deferred_raw = {
            let mut bstate = buffers.lock().await;
            let batch = bstate.drain_deferred_keep_slot(key);
            if batch.is_empty() {
                bstate.deferred_snapshotting.remove(key);
                bstate.active_low_watermarks.remove(key);
                bstate.deferred_cutoff_watermarks.remove(lkey);
                sync_row_skip_from_buffers(row_skip, &bstate);
                break bstate.latest_pos.clone();
            }
            batch
        };
        let deferred = filter_deferred_after_watermark(deferred_raw, &handover_end);
        if !deferred.is_empty() {
            let folded = fold_batch_by_primary_key(
                deferred,
                &evolved_meta.target_schema.primary_keys,
                fold_mode,
            );
            write_events_to_target(
                task_id,
                run_id,
                fencing_token,
                sink,
                &evolved_meta,
                &folded,
                config,
                metrics,
                control_plane,
                false,
                None,
            )
            .await?;
        }
    };
    let committed = advance_committed_pos_with_watermark(latest_pos, handover_end);
    {
        let mut cp = checkpoint.lock().await;
        if let Some(t) = cp.tables.get_mut(key) {
            t.stage = TableStage::Streaming;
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
            t.snapshot_low_watermark = None;
            t.paused_at_pos = None;
            t.last_error = None;
            t.inc_rows = t.inc_rows.saturating_add(replayed_tail_total);
            t.committed_pos = Some(committed);
            if !schema_already_newer {
                t.source_columns = final_scols;
                t.source_primary_keys = final_spks;
            }
        }
        sync_row_skip_from_checkpoint(row_skip, &cp);
    }
    persist_checkpoint_locked(checkpoint, persist_lock, wal, control_plane).await?;
    Ok(total_replayed)
}

/// Resumes an interrupted dynamic `AddTables` / `ResnapshotTable` table in Phase 2 background so
/// existing `Streaming` tables keep syncing without blocking behind multi-hour snapshots on restart.
#[allow(clippy::too_many_arguments)]
pub(super) async fn resume_background_table_snapshot(
    key: &str,
    task_id: i64,
    run_id: i64,
    fencing_token: i64,
    source_ds: &DataSourceSpec,
    src_mysql: &MysqlClient,
    target_ds: &DataSourceSpec,
    sink: &RealtimeSinkClient,
    config: &RealtimeTaskConfig,
    adv: &EffectiveAdvancedParams,
    source_row_image: &str,
    schemas: &SharedSchemas,
    buffers: &SharedBuffers,
    row_skip: &SharedRowSkip,
    flush_lock: &Arc<Mutex<()>>,
    checkpoint: &Arc<Mutex<CheckpointState>>,
    persist_lock: &Arc<Mutex<()>>,
    wal: &LocalCheckpointStore,
    metrics: &Arc<SharedMetrics>,
    control_plane: Option<&ControlPlaneClient>,
    chunk_sem: Arc<Semaphore>,
    stop_rx: watch::Receiver<bool>,
) -> Result<()> {
    let lkey = key.to_ascii_lowercase();
    let Some(meta) = schemas.read().ok().and_then(|g| g.get(&lkey).cloned()) else {
        set_table_catching_up(row_skip, &lkey, false);
        buffers.lock().await.active_low_watermarks.remove(key);
        return Ok(());
    };
    let fold_mode = effective_upsert_materialize(adv.upsert_materialize, config.target.write_mode);

    let saved_wm_opt = {
        let cp = checkpoint.lock().await;
        cp.tables.get(key).and_then(|t| {
            if t.stage == TableStage::Snapshotting {
                t.snapshot_low_watermark.clone()
            } else {
                None
            }
        })
    };

    let snap_low_wm = match saved_wm_opt {
        Some(saved_wm) => {
            // Re-pin saved snapshot low watermark (captured before chunk 0 prior to restart).
            set_table_catching_up(row_skip, &lkey, true);
            buffers
                .lock()
                .await
                .active_low_watermarks
                .insert(key.to_string(), saved_wm.clone());
            saved_wm
        }
        None => {
            // PendingSnapshot (or legacy Snapshotting lacking low_wm): anchor fresh watermark before chunk 0.
            let fresh_wm = src_mysql.read_master_status().await?;
            let pin_pos = {
                let _fl = flush_lock.lock().await;
                let mut bstate = buffers.lock().await;
                let base_pos = match bstate.latest_pos.clone() {
                    Some(p) => p,
                    None => match checkpoint.lock().await.binlog.clone() {
                        Some(p) => p,
                        None => fresh_wm.clone(),
                    },
                };
                let pin = resolve_dynamic_pin_pos(&fresh_wm, &base_pos);
                set_table_catching_up(row_skip, &lkey, true);
                bstate
                    .active_low_watermarks
                    .insert(key.to_string(), pin.clone());
                pin
            };
            {
                let mut cp = checkpoint.lock().await;
                if let Some(t) = cp.tables.get_mut(key) {
                    t.stage = TableStage::Snapshotting;
                    t.snapshot_low_watermark = Some(pin_pos);
                    t.last_error = None;
                }
                sync_row_skip_from_checkpoint(row_skip, &cp);
            }
            persist_checkpoint_locked(checkpoint, persist_lock, wal, control_plane).await?;
            fresh_wm
        }
    };

    let mut snapshot_completed = false;
    let resume_res: Result<()> = async {
        snapshot_single_table(
            task_id,
            run_id,
            fencing_token,
            src_mysql,
            sink,
            &meta,
            config,
            adv,
            checkpoint,
            persist_lock,
            wal,
            metrics,
            control_plane,
            chunk_sem,
            Arc::new(Mutex::new(Instant::now())),
            stop_rx.clone(),
            false,
        )
        .await?;
        if *stop_rx.borrow() {
            return Err(anyhow!("STOP_SIGNAL: 后台断点续传快照被停机中断"));
        }
        snapshot_completed = true;

        let caught_up = finish_dynamic_snapshot_with_catchup(
            task_id,
            run_id,
            fencing_token,
            source_ds,
            src_mysql,
            target_ds,
            sink,
            &meta,
            config,
            adv,
            source_row_image,
            schemas,
            buffers,
            row_skip,
            flush_lock,
            checkpoint,
            persist_lock,
            wal,
            metrics,
            control_plane,
            key,
            &lkey,
            &snap_low_wm,
            fold_mode,
            stop_rx.clone(),
        )
        .await?;
        info!(
            "Resumed background snapshot table {}.{} promoted to Streaming after {} caught-up binlog events",
            meta.source_db, meta.source_table, caught_up
        );
        if let Some(api) = control_plane {
            api.report_log_line(
                task_id,
                run_id,
                fencing_token,
                "INFO",
                format!(
                    "后台续传表 {}.{} 全量与增量追平完成（补齐 {} 条增量），已切入实时增量",
                    meta.source_db, meta.source_table, caught_up
                ),
            )
            .await;
        }
        Ok(())
    }
    .await;

    if let Err(e) = resume_res {
        let interrupted = *stop_rx.borrow() || e.to_string().contains("STOP_SIGNAL");
        if interrupted {
            // Keep `catching_up_tables` SET while draining so shutdown tail events never slip past skip.
            set_table_catching_up(row_skip, &lkey, true);
            let mut bstate = buffers.lock().await;
            bstate.take_deferred(key);
            bstate.deferred_cutoff_watermarks.remove(&lkey);
            sync_row_skip_from_buffers(row_skip, &bstate);
            return Err(anyhow!("STOP_SIGNAL: {}", e));
        }
        set_table_catching_up(row_skip, &lkey, false);
        {
            let mut bstate = buffers.lock().await;
            bstate.take_deferred(key);
            bstate.active_low_watermarks.remove(key);
            bstate.deferred_cutoff_watermarks.remove(&lkey);
            sync_row_skip_from_buffers(row_skip, &bstate);
        }
        {
            let mut cp = checkpoint.lock().await;
            if let Some(t) = cp.tables.get_mut(key) {
                t.stage = TableStage::PausedError;
                if snapshot_completed {
                    if t.paused_at_pos.is_none() {
                        t.paused_at_pos = Some(snap_low_wm);
                    }
                    t.snapshot_low_watermark = None;
                    t.completed_chunks.clear();
                    t.total_chunks = 0;
                } else {
                    t.paused_at_pos = None;
                }
                t.last_error = Some(format!("重启续传快照/增量追平失败: {}", e));
            }
            sync_row_skip_from_checkpoint(row_skip, &cp);
        }
        let _ = persist_checkpoint_locked(checkpoint, persist_lock, wal, control_plane).await;
        return Err(e);
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn handle_dynamic_table_command(
    cmd: DynamicTableCommand,
    task_id: i64,
    run_id: i64,
    fencing_token: i64,
    source_ds: &DataSourceSpec,
    src_mysql: &MysqlClient,
    target_ds: &DataSourceSpec,
    sink: &RealtimeSinkClient,
    config: &RealtimeTaskConfig,
    adv: &EffectiveAdvancedParams,
    source_row_image: &str,
    scope_matcher: &CompiledScopeMatcher,
    schemas: &SharedSchemas,
    buffers: &SharedBuffers,
    row_skip: &SharedRowSkip,
    flush_lock: &Arc<Mutex<()>>,
    checkpoint: &Arc<Mutex<CheckpointState>>,
    persist_lock: &Arc<Mutex<()>>,
    wal: &LocalCheckpointStore,
    metrics: &Arc<SharedMetrics>,
    control_plane: Option<&ControlPlaneClient>,
    chunk_sem: Arc<Semaphore>,
    stop_rx: watch::Receiver<bool>,
) -> Result<()> {
    let fold_mode = effective_upsert_materialize(adv.upsert_materialize, config.target.write_mode);
    match cmd {
        DynamicTableCommand::AddTables(tables) => {
            let mut failed_tables: Vec<String> = Vec::new();
            for (sdb, stbl) in tables {
                if *stop_rx.borrow() {
                    return Err(anyhow!("STOP_SIGNAL: 批量动态加表被停机中断"));
                }
                info!("Dynamically adding table {}.{} (auto full -> incremental)", sdb, stbl);
                let meta = match prepare_table_meta(
                    src_mysql,
                    target_ds,
                    sink,
                    &sdb,
                    &stbl,
                    config,
                    adv,
                    None,
                    source_row_image,
                )
                .await
                {
                    Ok(m) => m,
                    Err(e) => {
                        error!("AddTables prepare_table_meta failed for {}.{}: {}", sdb, stbl, e);
                        failed_tables.push(format!("{}.{}: {}", sdb, stbl, e));
                        continue;
                    }
                };
                let same_phys = match sink {
                    RealtimeSinkClient::Mysql(tgt_mc) => src_mysql
                        .server_identity()
                        .await
                        .ok()
                        .zip(tgt_mc.server_identity().await.ok())
                        .map(|(a, b)| a.eq_ignore_ascii_case(&b))
                        .unwrap_or(false),
                    _ => false,
                };
                if let Err(e) = validate_realtime_no_self_loop(
                    source_ds,
                    target_ds,
                    same_phys,
                    &meta.source_db,
                    &meta.source_table,
                    &meta.target_db,
                    &meta.target_table,
                    scope_matcher,
                ) {
                    error!("AddTables self-loop blocked {}.{}: {}", sdb, stbl, e);
                    failed_tables.push(format!("{}.{}: {}", sdb, stbl, e));
                    continue;
                }
                let key = CheckpointState::table_key(&meta.source_db, &meta.source_table);
                let lkey = table_lookup_key(&meta.source_db, &meta.source_table);
                let (scols, spks) = table_schema_to_saved_cols(&meta.source_schema);
                // Capture live source SHOW MASTER STATUS as `snap_low_wm` BEFORE snapshot starts so
                // lagged historical binlog events (< snap_low_wm) never overwrite fresh snapshot rows,
                // while pinning `active_low_watermarks` with guaranteed cleanup on any error (CORE-P0-10).
                let snap_low_wm = match src_mysql.read_master_status().await {
                    Ok(wm) => wm,
                    Err(e) => {
                        error!("AddTables read_master_status failed for {}.{}: {}", sdb, stbl, e);
                        failed_tables.push(format!("{}.{}: {}", sdb, stbl, e));
                        continue;
                    }
                };
                let pin_pos = {
                    let _fl = flush_lock.lock().await;
                    let mut bstate = buffers.lock().await;
                    let base_pos = match bstate.latest_pos.clone() {
                        Some(p) => p,
                        None => match checkpoint.lock().await.binlog.clone() {
                            Some(p) => p,
                            None => snap_low_wm.clone(),
                        },
                    };
                    let pin = resolve_dynamic_pin_pos(&snap_low_wm, &base_pos);
                    // Mark table catching up BEFORE registering into `schemas` so live binlog events
                    // can never slip through the micro-window between table_filter and row_skip.
                    set_table_catching_up(row_skip, &lkey, true);
                    bstate.active_low_watermarks.insert(key.clone(), pin.clone());
                    if let Ok(mut g) = schemas.write() {
                        g.insert(lkey.clone(), meta.clone());
                    }
                    pin
                };

                let mut snapshot_completed = false;
                let dyn_res: Result<()> = async {
                    {
                        let mut cp = checkpoint.lock().await;
                        let entry = cp.tables.entry(key.clone()).or_insert_with(|| TableCheckpointState {
                            source_db: meta.source_db.clone(),
                            source_table: meta.source_table.clone(),
                            target_db: meta.target_db.clone(),
                            target_table: meta.target_table.clone(),
                            stage: TableStage::Snapshotting,
                            snapshot_low_watermark: Some(pin_pos.clone()),
                            schema_version: 1,
                            source_columns: scols.clone(),
                            source_primary_keys: spks.clone(),
                            ..Default::default()
                        });
                        entry.stage = TableStage::Snapshotting;
                        entry.completed_chunks.clear();
                        entry.snapshot_plan = None;
                        entry.snapshot_keyset_columns.clear();
                        entry.snapshot_keyset_cursor = None;
                        entry.snapshot_done_rows = 0;
                        entry.snapshot_done_bytes = 0;
                        entry.last_error = None;
                        entry.snapshot_low_watermark = Some(pin_pos.clone());
                        entry.source_columns = scols;
                        entry.source_primary_keys = spks;
                        sync_row_skip_from_checkpoint(row_skip, &cp);
                    }
                    persist_checkpoint_locked(checkpoint, persist_lock, wal, control_plane).await?;

                    snapshot_single_table(
                        task_id,
                        run_id,
                        fencing_token,
                        src_mysql,
                        sink,
                        &meta,
                        config,
                        adv,
                        checkpoint,
                        persist_lock,
                        wal,
                        metrics,
                        control_plane,
                        chunk_sem.clone(),
                        Arc::new(Mutex::new(Instant::now())),
                        stop_rx.clone(),
                        false,
                    )
                    .await?;
                    if *stop_rx.borrow() {
                        return Err(anyhow!("STOP_SIGNAL: 动态加表全量快照被停机中断"));
                    }
                    snapshot_completed = true;

                    let caught_up = finish_dynamic_snapshot_with_catchup(
                        task_id,
                        run_id,
                        fencing_token,
                        source_ds,
                        src_mysql,
                        target_ds,
                        sink,
                        &meta,
                        config,
                        adv,
                        source_row_image,
                        schemas,
                        buffers,
                        row_skip,
                        flush_lock,
                        checkpoint,
                        persist_lock,
                        wal,
                        metrics,
                        control_plane,
                        &key,
                        &lkey,
                        &snap_low_wm,
                        fold_mode,
                        stop_rx.clone(),
                    )
                    .await?;
                    info!(
                        "Dynamically added table {}.{} promoted to Streaming after {} caught-up binlog events",
                        meta.source_db, meta.source_table, caught_up
                    );
                    Ok(())
                }
                .await;

                if let Err(e) = dyn_res {
                    let interrupted = *stop_rx.borrow() || e.to_string().contains("STOP_SIGNAL");
                    if interrupted {
                        // Keep `catching_up_tables` SET while draining so shutdown tail events never slip past skip.
                        set_table_catching_up(row_skip, &lkey, true);
                        let mut bstate = buffers.lock().await;
                        bstate.take_deferred(&key);
                        bstate.deferred_cutoff_watermarks.remove(&lkey);
                        sync_row_skip_from_buffers(row_skip, &bstate);
                        // Preserve Snapshotting/Recovering stage & low watermark on graceful stop so restart resumes cleanly
                        return Err(anyhow!("STOP_SIGNAL: {}", e));
                    }
                    set_table_catching_up(row_skip, &lkey, false);
                    {
                        let mut bstate = buffers.lock().await;
                        bstate.take_deferred(&key);
                        bstate.active_low_watermarks.remove(&key);
                        bstate.deferred_cutoff_watermarks.remove(&lkey);
                        sync_row_skip_from_buffers(row_skip, &bstate);
                    }
                    {
                        let mut cp = checkpoint.lock().await;
                        if let Some(t) = cp.tables.get_mut(&key) {
                            t.stage = TableStage::PausedError;
                            if snapshot_completed {
                                if t.paused_at_pos.is_none() {
                                    t.paused_at_pos = Some(snap_low_wm);
                                }
                                t.snapshot_low_watermark = None;
                                t.completed_chunks.clear();
                                t.total_chunks = 0;
                            } else {
                                t.paused_at_pos = None;
                            }
                            t.last_error = Some(format!("动态加表快照/增量追平失败: {}", e));
                        }
                        sync_row_skip_from_checkpoint(row_skip, &cp);
                    }
                    let _ = persist_checkpoint_locked(checkpoint, persist_lock, wal, control_plane).await;
                    failed_tables.push(format!("{}.{}: {}", sdb, stbl, e));
                }
            }
            if !failed_tables.is_empty() {
                return Err(anyhow!(
                    "动态加表部分失败 ({} 张): {}",
                    failed_tables.len(),
                    failed_tables.join("; ")
                ));
            }
        }
        DynamicTableCommand::RecoverTable {
            source_db,
            source_table,
        } => {
            // ENG-P1-4 / ENG-05: Resolve incoming (source_db, source_table) case-insensitively and
            // reject RecoverTable when the table's full snapshot has not completed.
            let (key, lkey, canon_db, canon_tbl, paused_pos) = {
                let cp = checkpoint.lock().await;
                let (k, lk, cdb, ctbl) =
                    resolve_canonical_table_key(&cp, schemas, &source_db, &source_table);
                if let Some(t) = cp.tables.get(&k) {
                    validate_table_recoverable(t, &cdb, &ctbl)?;
                }
                let ppos = cp.tables.get(&k).and_then(|t| t.paused_at_pos.clone());
                (k, lk, cdb, ctbl, ppos)
            };
            let meta = {
                let existing = schemas.read().ok().and_then(|g| g.get(&lkey).cloned());
                match existing {
                    Some(m) => m,
                    None => {
                        let m = prepare_table_meta(
                            src_mysql,
                            target_ds,
                            sink,
                            &canon_db,
                            &canon_tbl,
                            config,
                            adv,
                            None,
                            source_row_image,
                        )
                        .await?;
                        if let Ok(mut g) = schemas.write() {
                            g.insert(lkey.clone(), m.clone());
                        }
                        m
                    }
                }
            };

            if let Some(ref ppos) = paused_pos {
                // Verify the required historical binlog file is still retained on MySQL;
                // refuse silent data loss if purged and direct operator to ResnapshotTable.
                if !ppos.file.is_empty() {
                    let live_logs = src_mysql.read_binary_logs().await.unwrap_or_default();
                    if !live_logs.is_empty() && !live_logs.iter().any(|f| f.name == ppos.file) {
                        return Err(anyhow!(
                            "{} 表 {}.{} 隔离起始 Binlog ({}:{}) 已被源库清理，无法直接恢复；请改用「单表重刷快照」以防漏数",
                            FATAL_POLICY_PREFIX,
                            canon_db,
                            canon_tbl,
                            ppos.file,
                            ppos.pos
                        ));
                    }
                }
                // ENG-P1-3 / ENG-03: Keep table skipped in RowSkipSnapshot (`catching_up_tables`)
                // during Pass 1 historical catchup and prefer `metrics.latest_stream_position()`
                // over `bstate.latest_pos` (which is cleared after every flush).
                let catchup_end_1 = {
                    let _fl = flush_lock.lock().await;
                    let mem_pos = {
                        let bstate = buffers.lock().await;
                        metrics
                            .latest_stream_position()
                            .or_else(|| bstate.latest_pos.clone())
                    };
                    let end_p = match mem_pos {
                        Some(p) => p,
                        None => match checkpoint.lock().await.binlog.clone() {
                            Some(p) => p,
                            None => src_mysql.read_master_status().await?,
                        },
                    };
                    let mut bstate = buffers.lock().await;
                    bstate.active_low_watermarks.insert(key.clone(), end_p.clone());
                    set_table_catching_up(row_skip, &lkey, true);
                    end_p
                };

                let recover_res: Result<u64> = async {
                    let (replayed_p1, mut evolved_meta) = catchup_single_table_binlog(
                        task_id,
                        run_id,
                        fencing_token,
                        source_ds,
                        src_mysql,
                        target_ds,
                        sink,
                        &meta,
                        config,
                        adv,
                        source_row_image,
                        metrics,
                        control_plane,
                        ppos.clone(),
                        catchup_end_1.clone(),
                        stop_rx.clone(),
                    )
                    .await?;
                    let mut total_replayed = replayed_p1;
                    if *stop_rx.borrow() {
                        return Err(anyhow!("STOP_SIGNAL: 单表增量追平被停机中断"));
                    }

                    // ENG-03 / ENG-04: Write evolved Pass-1 schema, insert `deferred_snapshotting`,
                    // and clear `catching_up_tables` FIRST, then capture `h_end` from master status
                    // so every in-flight RowsEvent skipped while `catching_up_tables` was true falls
                    // inside Pass 2 `(catchup_end_1, h_end]`.
                    let handover_end = {
                        let _fl = flush_lock.lock().await;
                        let (scols, spks) = table_schema_to_saved_cols(&evolved_meta.source_schema);
                        if let Ok(mut g) = schemas.write() {
                            g.insert(lkey.clone(), evolved_meta.clone());
                        }
                        {
                            let mut bstate = buffers.lock().await;
                            bstate.deferred_snapshotting.entry(key.clone()).or_default();
                            bstate
                                .active_low_watermarks
                                .insert(key.clone(), catchup_end_1.clone());
                            {
                                let mut cp = checkpoint.lock().await;
                                if let Some(t) = cp.tables.get_mut(&key) {
                                    t.stage = TableStage::Recovering;
                                    t.paused_at_pos = Some(catchup_end_1.clone());
                                    t.inc_rows = t.inc_rows.saturating_add(replayed_p1);
                                    t.source_columns = scols;
                                    t.source_primary_keys = spks;
                                    t.schema_version = t.schema_version.saturating_add(1);
                                }
                                sync_row_skip_from_checkpoint(row_skip, &cp);
                            }
                            set_table_catching_up(row_skip, &lkey, false);
                        }
                        let master_pos = src_mysql.read_master_status().await.ok();
                        let mut bstate = buffers.lock().await;
                        let stream_pos = metrics
                            .latest_stream_position()
                            .or_else(|| bstate.latest_pos.clone());
                        let base_end = advance_committed_pos_with_watermark(
                            stream_pos,
                            catchup_end_1.clone(),
                        );
                        let h_end = advance_committed_pos_with_watermark(master_pos, base_end);
                        bstate
                            .deferred_cutoff_watermarks
                            .insert(lkey.clone(), h_end.clone());
                        sync_row_skip_from_buffers(row_skip, &bstate);
                        h_end
                    };
                    persist_checkpoint_locked(checkpoint, persist_lock, wal, control_plane).await?;

                    // Pass 2 micro-catchup for any events between catchup_end_1 and handover_end
                    // while live stream safely buffers > handover_end using evolved_meta.
                    let mut replayed_tail_total = 0u64;
                    if !catchup_end_1.has_reached(&handover_end) {
                        let (replayed_tail, evolved_meta_tail) = catchup_single_table_binlog(
                            task_id,
                            run_id,
                            fencing_token,
                            source_ds,
                            src_mysql,
                            target_ds,
                            sink,
                            &evolved_meta,
                            config,
                            adv,
                            source_row_image,
                            metrics,
                            control_plane,
                            catchup_end_1.clone(),
                            handover_end.clone(),
                            stop_rx.clone(),
                        )
                        .await?;
                        replayed_tail_total = replayed_tail;
                        total_replayed = total_replayed.saturating_add(replayed_tail);
                        evolved_meta = evolved_meta_tail;
                        if *stop_rx.borrow() {
                            return Err(anyhow!("STOP_SIGNAL: 单表尾部追平被停机中断"));
                        }
                    }

                    let _fl = flush_lock.lock().await;
                    let schema_already_newer = schemas
                        .read()
                        .ok()
                        .and_then(|g| g.get(&lkey).and_then(|m| m.last_ddl_pos.clone()))
                        .is_some_and(|live_pos| !live_pos.is_already_covered_by(&handover_end));
                    let (final_scols, final_spks) =
                        table_schema_to_saved_cols(&evolved_meta.source_schema);
                    if !schema_already_newer {
                        if let Ok(mut g) = schemas.write() {
                            g.insert(lkey.clone(), evolved_meta.clone());
                        }
                    }
                    let latest_pos = loop {
                        if *stop_rx.borrow() {
                            return Err(anyhow!("STOP_SIGNAL: 单表恢复尾段被停机中断"));
                        }
                        let deferred_raw = {
                            let mut bstate = buffers.lock().await;
                            let batch = bstate.drain_deferred_keep_slot(&key);
                            if batch.is_empty() {
                                bstate.deferred_snapshotting.remove(&key);
                                bstate.active_low_watermarks.remove(&key);
                                bstate.deferred_cutoff_watermarks.remove(&lkey);
                                sync_row_skip_from_buffers(row_skip, &bstate);
                                break bstate.latest_pos.clone();
                            }
                            batch
                        };
                        let deferred = filter_deferred_after_watermark(deferred_raw, &handover_end);
                        if !deferred.is_empty() {
                            let folded = fold_batch_by_primary_key(
                                deferred,
                                &evolved_meta.target_schema.primary_keys,
                                fold_mode,
                            );
                            write_events_to_target(
                                task_id,
                                run_id,
                                fencing_token,
                                sink,
                                &evolved_meta,
                                &folded,
                                config,
                                metrics,
                                control_plane,
                                false,
                                None,
                            )
                            .await?;
                        }
                    };
                    let committed =
                        advance_committed_pos_with_watermark(latest_pos, handover_end.clone());
                    {
                        let mut cp = checkpoint.lock().await;
                        if let Some(t) = cp.tables.get_mut(&key) {
                            t.stage = TableStage::Streaming;
                            t.completed_chunks.clear();
                            t.completed_chunks.shrink_to_fit();
                            t.total_chunks = 0;
                            t.snapshot_low_watermark = None;
                            t.paused_at_pos = None;
                            t.last_error = None;
                            t.inc_rows = t.inc_rows.saturating_add(replayed_tail_total);
                            t.committed_pos = Some(committed);
                            if !schema_already_newer {
                                t.source_columns = final_scols;
                                t.source_primary_keys = final_spks;
                            }
                        }
                        sync_row_skip_from_checkpoint(row_skip, &cp);
                    }
                    persist_checkpoint_locked(checkpoint, persist_lock, wal, control_plane).await?;
                    Ok(total_replayed)
                }
                .await;
                let replayed_rows = match recover_res {
                    Ok(n) => n,
                    Err(e) => {
                        let interrupted = *stop_rx.borrow() || e.to_string().contains("STOP_SIGNAL");
                        if interrupted {
                            // Keep `catching_up_tables` SET while draining so Pass-2 tail events never slip past skip.
                            set_table_catching_up(row_skip, &lkey, true);
                            {
                                let mut bstate = buffers.lock().await;
                                bstate.take_deferred(&key);
                                bstate.deferred_cutoff_watermarks.remove(&lkey);
                                sync_row_skip_from_buffers(row_skip, &bstate);
                            }
                            let _ = persist_checkpoint_locked(
                                checkpoint,
                                persist_lock,
                                wal,
                                control_plane,
                            )
                            .await;
                            return Err(anyhow!("STOP_SIGNAL: {}", e));
                        }
                        set_table_catching_up(row_skip, &lkey, false);
                        {
                            let mut bstate = buffers.lock().await;
                            bstate.take_deferred(&key);
                            bstate.active_low_watermarks.remove(&key);
                            bstate.deferred_cutoff_watermarks.remove(&lkey);
                            sync_row_skip_from_buffers(row_skip, &bstate);
                        }
                        {
                            let mut cp = checkpoint.lock().await;
                            if let Some(t) = cp.tables.get_mut(&key) {
                                t.stage = TableStage::PausedError;
                                t.last_error = Some(format!("单表恢复追平失败: {}", e));
                            }
                            sync_row_skip_from_checkpoint(row_skip, &cp);
                        }
                        let _ =
                            persist_checkpoint_locked(checkpoint, persist_lock, wal, control_plane)
                                .await;
                        return Err(e);
                    }
                };
                info!(
                    "Recovered isolated table {}.{} with {} caught-up binlog events",
                    canon_db, canon_tbl, replayed_rows
                );
            } else {
                {
                    let mut cp = checkpoint.lock().await;
                    if let Some(t) = cp.tables.get_mut(&key) {
                        t.stage = TableStage::Streaming;
                        t.last_error = None;
                    }
                    sync_row_skip_from_checkpoint(row_skip, &cp);
                }
                persist_checkpoint_locked(checkpoint, persist_lock, wal, control_plane).await?;
            }
        }
        DynamicTableCommand::ResnapshotTable {
            source_db,
            source_table,
        } => {
            // ENG-P1-4: Resolve incoming (source_db, source_table) case-insensitively to canonical keys
            let (key, lkey, canon_db, canon_tbl) = {
                let cp = checkpoint.lock().await;
                resolve_canonical_table_key(&cp, schemas, &source_db, &source_table)
            };
            let meta = prepare_table_meta(
                src_mysql,
                target_ds,
                sink,
                &canon_db,
                &canon_tbl,
                config,
                adv,
                None,
                source_row_image,
            )
            .await?;
            let (scols, spks) = table_schema_to_saved_cols(&meta.source_schema);
            // Capture live source SHOW MASTER STATUS as `snap_low_wm` BEFORE resnapshot so lagged
            // binlog events (< snap_low_wm) never overwrite fresh snapshot rows, and guarantee
            // `active_low_watermarks` + `deferred_cutoff_watermarks` cleanup on ALL exit paths (CORE-P0-10 / ENG-P1-2).
            let snap_low_wm = src_mysql.read_master_status().await?;
            let pin_pos = {
                let _fl = flush_lock.lock().await;
                let mut bstate = buffers.lock().await;
                let base_pos = match bstate.latest_pos.clone() {
                    Some(p) => p,
                    None => match checkpoint.lock().await.binlog.clone() {
                        Some(p) => p,
                        None => snap_low_wm.clone(),
                    },
                };
                let pin = resolve_dynamic_pin_pos(&snap_low_wm, &base_pos);
                set_table_catching_up(row_skip, &lkey, true);
                if let Some(stale) = bstate.tables.remove(&key) {
                    bstate.total_rows = bstate.total_rows.saturating_sub(stale.events.len());
                    bstate.total_bytes = bstate.total_bytes.saturating_sub(stale.bytes);
                }
                bstate.active_low_watermarks.insert(key.clone(), pin.clone());
                if let Ok(mut g) = schemas.write() {
                    g.insert(lkey.clone(), meta.clone());
                }
                pin
            };

            let mut snapshot_completed = false;
            let resnap_res: Result<()> = async {
                let reset_snap = {
                    let mut cp = checkpoint.lock().await;
                    if let Some(t) = cp.tables.get_mut(&key) {
                        t.stage = TableStage::Snapshotting;
                        t.completed_chunks.clear();
                        t.snapshot_plan = None;
                        t.snapshot_keyset_columns.clear();
                        t.snapshot_keyset_cursor = None;
                        t.snapshot_low_watermark = Some(pin_pos.clone());
                        t.snapshot_done_rows = 0;
                        t.snapshot_done_bytes = 0;
                        t.committed_pos = None;
                        t.paused_at_pos = None;
                        t.last_error = None;
                        t.source_columns = scols;
                        t.source_primary_keys = spks;
                    }
                    sync_row_skip_from_checkpoint(row_skip, &cp);
                    cp.clone()
                };
                metrics.reset_snapshot_session(&reset_snap);
                persist_checkpoint_locked(checkpoint, persist_lock, wal, control_plane).await?;

                snapshot_single_table(
                    task_id,
                    run_id,
                    fencing_token,
                    src_mysql,
                    sink,
                    &meta,
                    config,
                    adv,
                    checkpoint,
                    persist_lock,
                    wal,
                    metrics,
                    control_plane,
                    chunk_sem,
                    Arc::new(Mutex::new(Instant::now())),
                    stop_rx.clone(),
                    false,
                )
                .await?;
                if *stop_rx.borrow() {
                    return Err(anyhow!("STOP_SIGNAL: 单表重刷快照被停机中断"));
                }
                snapshot_completed = true;

                let caught_up = finish_dynamic_snapshot_with_catchup(
                    task_id,
                    run_id,
                    fencing_token,
                    source_ds,
                    src_mysql,
                    target_ds,
                    sink,
                    &meta,
                    config,
                    adv,
                    source_row_image,
                    schemas,
                    buffers,
                    row_skip,
                    flush_lock,
                    checkpoint,
                    persist_lock,
                    wal,
                    metrics,
                    control_plane,
                    &key,
                    &lkey,
                    &snap_low_wm,
                    fold_mode,
                    stop_rx.clone(),
                )
                .await?;
                info!(
                    "Resnapshotted table {}.{} promoted to Streaming after {} caught-up binlog events",
                    meta.source_db, meta.source_table, caught_up
                );
                Ok(())
            }
            .await;

            if let Err(e) = resnap_res {
                let interrupted = *stop_rx.borrow() || e.to_string().contains("STOP_SIGNAL");
                if interrupted {
                    // Keep `catching_up_tables` SET while draining so shutdown tail events never slip past skip.
                    set_table_catching_up(row_skip, &lkey, true);
                    let mut bstate = buffers.lock().await;
                    bstate.take_deferred(&key);
                    bstate.deferred_cutoff_watermarks.remove(&lkey);
                    sync_row_skip_from_buffers(row_skip, &bstate);
                    return Err(anyhow!("STOP_SIGNAL: {}", e));
                }
                set_table_catching_up(row_skip, &lkey, false);
                {
                    let mut bstate = buffers.lock().await;
                    bstate.take_deferred(&key);
                    bstate.active_low_watermarks.remove(&key);
                    bstate.deferred_cutoff_watermarks.remove(&lkey);
                    sync_row_skip_from_buffers(row_skip, &bstate);
                }
                {
                    let mut cp = checkpoint.lock().await;
                    if let Some(t) = cp.tables.get_mut(&key) {
                        t.stage = TableStage::PausedError;
                        if snapshot_completed {
                            if t.paused_at_pos.is_none() {
                                t.paused_at_pos = Some(snap_low_wm);
                            }
                            t.snapshot_low_watermark = None;
                            t.completed_chunks.clear();
                            t.total_chunks = 0;
                        } else {
                            t.paused_at_pos = None;
                        }
                        t.last_error = Some(format!("单表重刷快照/增量追平失败: {}", e));
                    }
                    sync_row_skip_from_checkpoint(row_skip, &cp);
                }
                let _ =
                    persist_checkpoint_locked(checkpoint, persist_lock, wal, control_plane).await;
                return Err(e);
            }
        }
        DynamicTableCommand::Tracked { .. } => {
            unreachable!("Tracked command must be unwrapped before handle_dynamic_table_command")
        }
    }
    Ok(())
}

/// Validates that a table's full snapshot has actually completed before `RecoverTable` is allowed
/// to replay incremental binlog and promote it to `Streaming` (ENG-05).
pub(super) fn validate_table_recoverable(
    t: &TableCheckpointState,
    db: &str,
    tbl: &str,
) -> Result<()> {
    if t.snapshot_low_watermark.is_some()
        || (t.total_chunks > 0 && t.completed_chunks.len() < t.total_chunks as usize)
    {
        return Err(anyhow!(
            "{} 表 {}.{} 全量快照尚未完成 (completed_chunks={}/{}, snapshot_low_watermark={})，禁止执行单表恢复以防历史数据缺失；请改用「单表重刷快照」(ResnapshotTable)",
            FATAL_POLICY_PREFIX,
            db,
            tbl,
            t.completed_chunks.len(),
            t.total_chunks,
            t.snapshot_low_watermark.is_some()
        ));
    }
    Ok(())
}

