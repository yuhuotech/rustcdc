use super::*;

// Ensure all Phase 2 background tasks are ALWAYS aborted on any error return path,
// while allowing graceful shutdown to await `dyn_handle` and `bg_flush_handle` cleanly
// before flushing the final checkpoint (preventing mid-RecoverTable/Resnapshot corruption).
pub(super) struct AbortGuard(Vec<tokio::task::JoinHandle<()>>);

impl AbortGuard {
    pub(super) fn new(handles: Vec<tokio::task::JoinHandle<()>>) -> Self {
        Self(handles)
    }

    pub(super) async fn shutdown_gracefully(&mut self) {
        let handles = std::mem::take(&mut self.0);
        for mut h in handles {
            match tokio::time::timeout(Duration::from_secs(10), &mut h).await {
                Ok(_) => {}
                Err(_) => {
                    h.abort();
                }
            }
        }
    }
}

impl Drop for AbortGuard {
    fn drop(&mut self) {
        for h in &self.0 {
            h.abort();
        }
    }
}

pub(super) struct MysqlStreamLoopCtx<'a> {
    pub(super) task_id: i64,
    pub(super) run_id: i64,
    pub(super) fencing_token: i64,
    pub(super) wal_dir: &'a str,
    pub(super) source_ds: &'a DataSourceSpec,
    pub(super) target_ds: &'a DataSourceSpec,
    pub(super) config: &'a RealtimeTaskConfig,
    pub(super) adv: &'a EffectiveAdvancedParams,
    pub(super) scope_matcher: &'a Arc<CompiledScopeMatcher>,
    pub(super) wal: &'a LocalCheckpointStore,
    pub(super) persist_lock: &'a Arc<Mutex<()>>,
    pub(super) checkpoint: &'a Arc<Mutex<CheckpointState>>,
    pub(super) metrics: &'a Arc<SharedMetrics>,
    pub(super) src_mysql: &'a MysqlClient,
    pub(super) source_row_image: &'a str,
    pub(super) sink_client: &'a RealtimeSinkClient,
    pub(super) same_physical_instance: bool,
    pub(super) schemas: &'a SharedSchemas,
    pub(super) buffers: &'a SharedBuffers,
    pub(super) row_skip: &'a SharedRowSkip,
    pub(super) flush_lock: &'a Arc<Mutex<()>>,
    pub(super) checkpoint_interval: Duration,
    pub(super) flush_interval: Duration,
    pub(super) last_checkpoint_at: &'a Arc<Mutex<Instant>>,
    pub(super) last_flush_at: &'a Arc<Mutex<Instant>>,
    pub(super) bg_fatal_tx: &'a watch::Sender<bool>,
    pub(super) bg_fatal_rx: &'a watch::Receiver<bool>,
    pub(super) bg_fatal_err: &'a Arc<Mutex<Option<anyhow::Error>>>,
    pub(super) bg_flush_failed: &'a Arc<AtomicBool>,
    pub(super) timestamp_filter_ms: Option<i64>,
    pub(super) control_plane: Option<&'a ControlPlaneClient>,
    pub(super) stop_rx: watch::Receiver<bool>,
    pub(super) phase2_bg_guard: AbortGuard,
}

pub(super) async fn run_mysql_binlog_stream_loop(ctx: MysqlStreamLoopCtx<'_>) -> Result<()> {
    let MysqlStreamLoopCtx {
        task_id,
        run_id,
        fencing_token,
        wal_dir,
        source_ds,
        target_ds,
        config,
        adv,
        scope_matcher,
        wal,
        persist_lock,
        checkpoint,
        metrics,
        src_mysql,
        source_row_image,
        sink_client,
        same_physical_instance,
        schemas,
        buffers,
        row_skip,
        flush_lock,
        checkpoint_interval,
        flush_interval,
        last_checkpoint_at,
        last_flush_at,
        bg_fatal_tx,
        bg_fatal_rx,
        bg_fatal_err,
        bg_flush_failed,
        mut timestamp_filter_ms,
        control_plane,
        mut stop_rx,
        mut phase2_bg_guard,
    } = ctx;
    let source_row_image = source_row_image.to_string();
    let base_server_id = adv.resolved_server_id(task_id);
    let tx_spill_dir = PathBuf::from(wal_dir).join(format!("tx_spill_task_{}", task_id));
    cleanup_stale_tx_spill_files(&tx_spill_dir);

    let mut reconnect_backoff_secs = 2u64;
    loop {
        if let Some(fatal_err) = bg_fatal_err.lock().await.take() {
            return Err(fatal_err);
        }

        if *stop_rx.borrow() {
            // Wait cleanly for dynamic table handler & background flusher to observe stop_rx and
            // finish their rollback/checkpoint cleanup BEFORE taking flush_lock and flushing final state.
            phase2_bg_guard.shutdown_gracefully().await;
            // Graceful pause/stop: finish any pending 2PC commits first, then flush remaining buffers
            let _fl_guard = flush_lock.lock().await;
            recover_pending_doris_2pc(
                task_id,
                sink_client,
                checkpoint,
                persist_lock,
                wal,
                Some(buffers),
                control_plane,
            )
            .await?;
            let outcome = flush_all_buffers(
                task_id,
                run_id,
                fencing_token,
                buffers,
                Some(row_skip),
                schemas,
                target_ds,
                sink_client,
                config,
                adv,
                checkpoint,
                persist_lock,
                wal,
                metrics,
                control_plane,
            )
            .await?;
            if let Some(pos) = outcome.committed_pos {
                advance_safe_global_binlog_pos(checkpoint, buffers, &pos).await;
            }
            // Retry strict remote checkpoint sync on graceful shutdown so cross-node failover never loses tail state
            if let Err(strict_err) =
                persist_checkpoint_strict(checkpoint, persist_lock, wal, control_plane).await
            {
                let err_s = format!("{:#}", strict_err);
                if err_s.contains("FENCING_CONFLICT") {
                    return Err(strict_err);
                }
                warn!(
                    "Graceful stop remote checkpoint sync failed on attempt 1 (local WAL saved): {}; retrying once",
                    err_s
                );
                tokio::time::sleep(Duration::from_secs(1)).await;
                if let Err(retry_err) =
                    persist_checkpoint_strict(checkpoint, persist_lock, wal, control_plane).await
                {
                    let r_s = format!("{:#}", retry_err);
                    if r_s.contains("FENCING_CONFLICT") {
                        return Err(retry_err);
                    }
                    warn!(
                        "Graceful stop remote checkpoint sync still failed after retry (local WAL intact for in-place resume): {}",
                        r_s
                    );
                }
            }
            let (exit_status, exit_msg) = stop_exit_status(wal_dir, task_id);
            report_runtime_status_locked(
                task_id,
                run_id,
                fencing_token,
                exit_status,
                metrics,
                checkpoint,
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

        // Before connecting or reconnecting the binlog stream, deterministically complete any
        // persisted Doris 2PC precommitted transactions so reconnect never hits label collision loops (CORE-P0-03).
        {
            let _fl_guard = flush_lock.lock().await;
            if let Err(rec_err) = recover_pending_doris_2pc(
                task_id,
                sink_client,
                checkpoint,
                persist_lock,
                wal,
                Some(buffers),
                control_plane,
            )
            .await
            {
                let err_s = format!("{:#}", rec_err);
                if err_s.contains("FENCING_CONFLICT") || err_s.contains(FATAL_POLICY_PREFIX) {
                    return Err(rec_err);
                }
                warn!(
                    "Doris 2PC reconnect recovery failed for task={}: {}. Retrying in {}s...",
                    task_id, err_s, reconnect_backoff_secs
                );
                drop(_fl_guard);
                tokio::select! {
                    _ = tokio::time::sleep(Duration::from_secs(reconnect_backoff_secs)) => {}
                    _ = stop_rx.changed() => {}
                }
                reconnect_backoff_secs = (reconnect_backoff_secs * 2).min(60);
                continue;
            }
        }

        let start_pos = {
            let cp = checkpoint.lock().await;
            cp.binlog
                .clone()
                .ok_or_else(|| anyhow!("Missing binlog position in checkpoint"))?
        };
        let use_gtid = start_pos
            .gtid_set
            .as_deref()
            .map(|s| !s.is_empty())
            .unwrap_or(false);

        let schemas_for_filter = schemas.clone();
        let schemas_for_before = schemas.clone();
        let matcher_for_filter = scope_matcher.clone();
        let row_filter_overrides: Arc<Vec<(String, String)>> = Arc::new(
            config
                .target
                .table_overrides
                .iter()
                .filter(|ov| {
                    ov.where_filter
                        .as_deref()
                        .is_some_and(|s| !s.trim().is_empty())
                })
                .map(|ov| {
                    (
                        ov.source_db.to_ascii_lowercase(),
                        ov.source_table.to_ascii_lowercase(),
                    )
                })
                .collect(),
        );
        let active_ts_filter = Arc::new(AtomicI64::new(timestamp_filter_ms.unwrap_or(0)));
        let active_ts_filter_skip = active_ts_filter.clone();
        let row_skip_for_pred = row_skip.clone();
        let mut consumer =
            MysqlBinlogConsumer::new(source_ds.clone(), base_server_id, start_pos, use_gtid)
                .with_heartbeat_interval_ms(adv.heartbeat_interval_ms)
                .with_connect_timeout_secs(adv.connect_timeout_secs)
                .with_connect_max_retries(adv.connect_max_retries)
                .with_enable_time_adjuster(adv.enable_time_adjuster)
                .with_timezone(config.source.timezone.clone())
                .with_min_event_ts_ms(timestamp_filter_ms)
                .with_max_tx_buffer_bytes(adv.binlog_max_tx_bytes)
                .with_tx_spill_dir(tx_spill_dir.clone())
                .with_tx_spill_threshold_bytes(adv.binlog_tx_spill_threshold_bytes)
                .with_streaming_large_tx(true)
                .with_table_filter(move |db, tbl| {
                    let lkey = table_lookup_key(db, tbl);
                    schemas_for_filter
                        .read()
                        .ok()
                        .map(|g| g.contains_key(&lkey))
                        .unwrap_or(false)
                        || matcher_for_filter.matches(db, tbl)
                });
        if let Some(ka_ms) = adv.connect_keep_alive_interval_ms {
            consumer = consumer.with_connect_keep_alive_interval_ms(ka_ms);
        }
        let mut consumer = consumer
                .with_before_row_predicate(move |db, tbl| {
                    let lkey = table_lookup_key(db, tbl);
                    if let Ok(g) = schemas_for_before.read() {
                        if let Some(meta) = g.get(&lkey) {
                            return meta.row_filter.is_some();
                        }
                    }
                    let db_l = db.to_ascii_lowercase();
                    let tbl_l = tbl.to_ascii_lowercase();
                    row_filter_overrides
                        .iter()
                        .any(|(d, t)| d == &db_l && t == &tbl_l)
                })
                .with_row_skip_predicate(move |db, tbl, pos, tx_gtid, ev_ts_ms| {
                    let min_ts = active_ts_filter_skip.load(Ordering::Relaxed);
                    if min_ts > 0 && ev_ts_ms.is_some_and(|ts| ts > 0 && ts < min_ts) {
                        return true;
                    }
                    let lkey = table_lookup_key(db, tbl);
                    // Deterministic write-rarely/read-often snapshot eliminates try_lock contention
                    // fallthrough (ENG-P1-1) and checks exact tx_gtid (CORE-P0-1).
                    row_skip_for_pred
                        .read()
                        .ok()
                        .is_some_and(|snap| snap.should_skip_row(&lkey, pos, tx_gtid))
                });

        // Bridge external stop_rx + internal bg_fatal_rx into a single stream stop channel
        let (stream_stop_tx, stream_stop_rx) = watch::channel(false);
        let _ = bg_fatal_tx.send(false);
        bg_flush_failed.store(false, Ordering::Relaxed);
        // Re-check bg_fatal_err AFTER resetting bg_fatal_tx so concurrent fencing triggered during
        // 2PC recovery is never masked (CDC-P1-6).
        if let Some(fatal_err) = bg_fatal_err.lock().await.take() {
            return Err(fatal_err);
        }
        let stream_stop_bridge = {
            let mut ext = stop_rx.clone();
            let mut bg = bg_fatal_rx.clone();
            let stx = stream_stop_tx.clone();
            tokio::spawn(async move {
                loop {
                    if *ext.borrow() || *bg.borrow() {
                        let _ = stx.send(true);
                        break;
                    }
                    tokio::select! {
                        r = ext.changed() => {
                            if r.is_err() || *ext.borrow() {
                                let _ = stx.send(true);
                                break;
                            }
                        }
                        r = bg.changed() => {
                            if r.is_err() || *bg.borrow() {
                                let _ = stx.send(true);
                                break;
                            }
                        }
                    }
                }
            })
        };

        let schemas_for_lookup = schemas.clone();
        let schemas_for_msg = schemas.clone();
        let matcher_for_msg = scope_matcher.clone();
        let buffers_c = buffers.clone();
        let row_skip_c = row_skip.clone();
        let cp_c = checkpoint.clone();
        let pl_c = persist_lock.clone();
        let flush_lock_c = flush_lock.clone();
        let wal_c = wal.clone();
        let metrics_c = metrics.clone();
        let last_cp_c = last_checkpoint_at.clone();
        let last_fl_c = last_flush_at.clone();
        let src_mysql_c = src_mysql.clone();
        let target_ds_c = target_ds.clone();
        let sink_c = sink_client.clone();
        let cfg_c = config.clone();
        let adv_c = adv.clone();
        let api_c = control_plane.cloned();
        let src_ds_c = source_ds.clone();
        let row_img_c = source_row_image.clone();
        let active_ts_filter_m = active_ts_filter.clone();
        let stop_cb_c = stop_rx.clone();
        let ephemeral_warned_c: Arc<StdRwLock<HashSet<String>>> =
            Arc::new(StdRwLock::new(HashSet::new()));
        let stream_started = Instant::now();

        let stream_res = consumer
            .run_stream(
                move |db, tbl| {
                    let lkey = table_lookup_key(db, tbl);
                    schemas_for_lookup
                        .read()
                        .ok()
                        .and_then(|map| map.get(&lkey).map(|m| m.source_schema.clone()))
                },
                move |msg| {
                    let schemas_m = schemas_for_msg.clone();
                    let matcher_m = matcher_for_msg.clone();
                    let buffers_m = buffers_c.clone();
                    let row_skip_m = row_skip_c.clone();
                    let cp_m = cp_c.clone();
                    let pl_m = pl_c.clone();
                    let flush_lock_m = flush_lock_c.clone();
                    let wal_m = wal_c.clone();
                    let metrics_m = metrics_c.clone();
                    let last_cp_m = last_cp_c.clone();
                    let last_fl_m = last_fl_c.clone();
                    let src_m = src_mysql_c.clone();
                    let src_ds_m = src_ds_c.clone();
                    let source_ds_id_m = src_ds_m.id;
                    let same_physical_m = same_physical_instance;
                    let tgt_m = target_ds_c.clone();
                    let sink_m = sink_c.clone();
                    let cfg_m = cfg_c.clone();
                    let adv_m = adv_c.clone();
                    let api_m = api_c.clone();
                    let row_img_m = row_img_c.clone();
                    let ts_filter_m = active_ts_filter_m.clone();
                    let stop_cb_m = stop_cb_c.clone();
                    let ephemeral_warned_m = ephemeral_warned_c.clone();

                    async move {
                        match msg {
                            BinlogMessage::Transaction {
                                events: tx_events,
                                position: tx_pos,
                                label_pos,
                                tx_gtid,
                                event_ts_ms: tx_event_ts_ms,
                                bytes_read,
                                chunk_seq,
                                is_tx_end,
                            } => {
                                if bytes_read > 0 {
                                    metrics_m
                                        .binlog_read_bytes
                                        .fetch_add(bytes_read, Ordering::Relaxed);
                                }
                                metrics_m.record_stream_position(&tx_pos);
                                if let Some(ts) = tx_event_ts_ms {
                                    let min_ts = ts_filter_m.load(Ordering::Relaxed);
                                    let crossed = metrics_m.record_source_event_respecting_cutoff(
                                        ts,
                                        Utc::now().timestamp_millis(),
                                        min_ts,
                                    );
                                    if crossed
                                        && ts_filter_m
                                            .compare_exchange(
                                                min_ts,
                                                0,
                                                Ordering::Relaxed,
                                                Ordering::Relaxed,
                                            )
                                            .is_ok()
                                    {
                                        buffers_m
                                            .lock()
                                            .await
                                            .record_timestamp_cutoff_reached(&tx_pos);
                                        metrics_m.reset_lag_tracker();
                                    }
                                }

                                // Prepare all rows of this committed MySQL transaction first so we can
                                // enqueue the entire transaction + its final `tx_pos` under ONE lock,
                                // ensuring background flush / Doris 2PC never sees a partial transaction
                                // or `drained_pos == None` (CORE-P0-01, CORE-P0-02, CORE-P0-04).
                                let mut prepared_rows: Vec<(String, DmlOp, RowRecord, i64, i64)> =
                                    Vec::with_capacity(tx_events.len());
                                let mut last_read_ts_ms = Utc::now().timestamp_millis();

                                // Track source tables confirmed vanished during this transaction so
                                // bulk INSERTs into a short-lived ephemeral table only probe once.
                                let mut tx_vanished_tables: HashSet<String> = HashSet::new();
                                for ev in tx_events {
                                    // Honor persisted StartupMode::Timestamp cutoff
                                    let min_ts = ts_filter_m.load(Ordering::Relaxed);
                                    if min_ts > 0 && ev.event_ts_ms > 0 {
                                        if ev.event_ts_ms < min_ts {
                                            continue;
                                        }
                                        if ts_filter_m
                                            .compare_exchange(
                                                min_ts,
                                                0,
                                                Ordering::Relaxed,
                                                Ordering::Relaxed,
                                            )
                                            .is_ok()
                                        {
                                            buffers_m
                                                .lock()
                                                .await
                                                .record_timestamp_cutoff_reached(&tx_pos);
                                            metrics_m.reset_lag_tracker();
                                        }
                                    }
                                    // Honor WeData filtered_ops (drop selected DML operations)
                                    if cfg_m.source.filtered_ops.contains(&ev.op) {
                                        continue;
                                    }
                                    let lkey = table_lookup_key(&ev.source_db, &ev.source_table);
                                    let existing_meta = schemas_m
                                        .read()
                                        .ok()
                                        .and_then(|g| g.get(&lkey).cloned());
                                    let dynamically_registered = existing_meta.is_some();
                                    if !dynamically_registered
                                        && !matcher_m.matches(&ev.source_db, &ev.source_table)
                                    {
                                        continue;
                                    }
                                    // Canonicalize checkpoint/buffer table key from registered schema
                                    // (or existing cp.tables entry case-insensitively) so case differences
                                    // between config/dynamic commands and binlog TableMapEvent never bypass
                                    // PartialStop isolation, committed_pos dedup, or deferred snapshotting (P1-7).
                                    let key = {
                                        let cp_guard = cp_m.lock().await;
                                        let canonical = existing_meta
                                            .as_ref()
                                            .map(|m| {
                                                CheckpointState::table_key(
                                                    &m.source_db,
                                                    &m.source_table,
                                                )
                                            })
                                            .unwrap_or_else(|| {
                                                CheckpointState::table_key(
                                                    &ev.source_db,
                                                    &ev.source_table,
                                                )
                                            });
                                        let resolved_key = if cp_guard.tables.contains_key(&canonical)
                                        {
                                            canonical
                                        } else {
                                            cp_guard
                                                .tables
                                                .keys()
                                                .find(|k| k.eq_ignore_ascii_case(&lkey))
                                                .cloned()
                                                .unwrap_or(canonical)
                                        };
                                        if let Some(t) = cp_guard.tables.get(&resolved_key) {
                                            if matches!(
                                                t.stage,
                                                TableStage::PausedError
                                                    | TableStage::Failed
                                                    | TableStage::PendingSnapshot
                                                    | TableStage::Snapshotting
                                            ) {
                                                continue;
                                            }
                                            if t.stage == TableStage::Streaming {
                                                if let Some(tbl_p) = t.committed_pos.as_ref() {
                                                    if is_tx_already_committed(
                                                        tx_gtid.as_ref(),
                                                        &tx_pos,
                                                        tbl_p,
                                                    ) {
                                                        continue;
                                                    }
                                                }
                                            }
                                        }
                                        resolved_key
                                    };

                                    // Ensure table metadata is loaded (handles newly created tables automatically)
                                    let meta = {
                                        match existing_meta {
                                            Some(m) => m,
                                            None if adv_m.newly_added_table_enabled => {
                                                if tx_vanished_tables.contains(&lkey) {
                                                    continue;
                                                }
                                                let live_source_schema = match src_m
                                                    .introspect_table_schema(
                                                        &ev.source_db,
                                                        &ev.source_table,
                                                    )
                                                    .await
                                                {
                                                    Ok(s) => s,
                                                    Err(e)
                                                        if is_mysql_source_table_not_found(
                                                            &e,
                                                            &ev.source_db,
                                                            &ev.source_table,
                                                        ) =>
                                                    {
                                                        tx_vanished_tables.insert(lkey.clone());
                                                        let first_warn = ephemeral_warned_m
                                                            .write()
                                                            .ok()
                                                            .is_some_and(|mut g| {
                                                                g.insert(lkey.clone())
                                                            });
                                                        if first_warn {
                                                            let warn_msg = format!(
                                                                "消费新表 {}.{} 增量行时源表已不存在（疑为短命表建后即删或改名），已安全跳过该表残留事件",
                                                                ev.source_db, ev.source_table
                                                            );
                                                            warn!(
                                                                "task={}: {}",
                                                                task_id, warn_msg
                                                            );
                                                            if let Some(ref api) = api_m {
                                                                api.report_log_line(
                                                                    task_id,
                                                                    run_id,
                                                                    fencing_token,
                                                                    "WARN",
                                                                    warn_msg,
                                                                )
                                                                .await;
                                                            }
                                                        }
                                                        continue;
                                                    }
                                                    Err(e) => return Err(e),
                                                };
                                                let m = prepare_table_meta(
                                                    &src_m,
                                                    &tgt_m,
                                                    &sink_m,
                                                    &ev.source_db,
                                                    &ev.source_table,
                                                    &cfg_m,
                                                    &adv_m,
                                                    Some(live_source_schema),
                                                    &row_img_m,
                                                )
                                                .await?;
                                                validate_realtime_no_self_loop(
                                                    &src_ds_m,
                                                    &tgt_m,
                                                    same_physical_m,
                                                    &m.source_db,
                                                    &m.source_table,
                                                    &m.target_db,
                                                    &m.target_table,
                                                    &matcher_m,
                                                )?;
                                                if let Ok(mut g) = schemas_m.write() {
                                                    g.insert(lkey.clone(), m.clone());
                                                }
                                                let (scols, spks) =
                                                    table_schema_to_saved_cols(&m.source_schema);
                                                cp_m.lock().await.tables.entry(key.clone()).or_insert_with(
                                                    || TableCheckpointState {
                                                        source_db: m.source_db.clone(),
                                                        source_table: m.source_table.clone(),
                                                        target_db: m.target_db.clone(),
                                                        target_table: m.target_table.clone(),
                                                        stage: TableStage::Streaming,
                                                        schema_version: 1,
                                                        source_columns: scols,
                                                        source_primary_keys: spks,
                                                        ..Default::default()
                                                    },
                                                );
                                                m
                                            }
                                            None => continue,
                                        }
                                    };

                                    let normalized_row =
                                        remap_synthetic_row(ev.row, &meta.source_schema);
                                    let normalized_before = ev
                                        .before_row
                                        .map(|b| remap_synthetic_row(b, &meta.source_schema));

                                    let (filtered_op, filtered_row) =
                                        if let Some(ref rf) = meta.row_filter {
                                            match apply_realtime_row_filter(
                                                rf,
                                                ev.op,
                                                normalized_row,
                                                normalized_before,
                                                &key,
                                            )? {
                                                Some(pair) => pair,
                                                None => continue,
                                            }
                                        } else {
                                            (ev.op, normalized_row)
                                        };

                                    metrics_m.rows_read.fetch_add(1, Ordering::Relaxed);
                                    let now_ms = Utc::now().timestamp_millis();
                                    metrics_m.record_source_event(ev.event_ts_ms, now_ms);

                                    let Some((effective_op, effective_row)) =
                                        hydrate_realtime_dql_row(
                                            &src_m,
                                            src_ds_m.engine_type,
                                            &meta,
                                            filtered_op,
                                            filtered_row,
                                        )
                                        .await?
                                    else {
                                        continue;
                                    };

                                    let excl = meta
                                        .override_cfg
                                        .as_ref()
                                        .map(|o| o.excluded_columns.as_slice())
                                        .unwrap_or(&[]);
                                    let biz_dt = if !meta.effective_field_mappings.is_empty() {
                                        current_biz_date_in_tz(&cfg_m.source.timezone)
                                    } else {
                                        String::new()
                                    };
                                    let mapped_base = apply_realtime_exclusions_and_mappings(
                                        effective_row,
                                        &meta.effective_field_mappings,
                                        excl,
                                        &biz_dt,
                                        effective_op == DmlOp::Update
                                            || effective_op == DmlOp::Delete
                                            || row_img_m.eq_ignore_ascii_case("MINIMAL"),
                                        &cfg_m.source.timezone,
                                    )?;
                                    if let Some(target_row) = prepare_realtime_target_row_with_ds(
                                        &mapped_base,
                                        Some(source_ds_id_m),
                                        &ev.source_db,
                                        &ev.source_table,
                                        effective_op,
                                        ev.event_ts_ms,
                                        cfg_m.target.case_strategy,
                                        &[],
                                        Some(&meta.target_schema),
                                        adv_m.not_null_enforcer,
                                        &cfg_m.target.system_metadata,
                                        &cfg_m.source.timezone,
                                    )? {
                                        last_read_ts_ms = ev.read_ts_ms;
                                        prepared_rows.push((
                                            key,
                                            effective_op,
                                            target_row,
                                            ev.event_ts_ms,
                                            ev.read_ts_ms,
                                        ));
                                    }
                                }

                                let due_flush_by_time =
                                    last_fl_m.lock().await.elapsed() >= flush_interval;
                                let due_cp =
                                    last_cp_m.lock().await.elapsed() >= checkpoint_interval;
                                let mut table_counts: HashMap<String, (u64, i64)> = HashMap::new();

                                if let Some(seq) = chunk_seq {
                                    // Streamed or spilled large transaction delivered in deterministic chunks:
                                    // hold `flush_lock` across enqueue + flush so the background
                                    // periodic flusher can NEVER prematurely advance `cp.binlog`
                                    // on an intermediate chunk (`is_tx_end == false`).
                                    let _fl_guard = flush_lock_m.lock().await;
                                    if seq == 0 {
                                        // Drain prior normal transactions cleanly first so every
                                        // chunk of this large transaction starts from an empty
                                        // buffer and generates crash-stable 2PC labels on replay.
                                        let pre_outcome = flush_all_buffers(
                                            task_id,
                                            run_id,
                                            fencing_token,
                                            &buffers_m,
                                            Some(&row_skip_m),
                                            &schemas_m,
                                            &tgt_m,
                                            &sink_m,
                                            &cfg_m,
                                            &adv_m,
                                            &cp_m,
                                            &pl_m,
                                            &wal_m,
                                            &metrics_m,
                                            api_m.as_ref(),
                                        )
                                        .await?;
                                        if let Some(committed) = pre_outcome.committed_pos {
                                            advance_safe_global_binlog_pos(
                                                &cp_m, &buffers_m, &committed,
                                            )
                                            .await;
                                        }
                                    }

                                    {
                                        let mut bstate = buffers_m.lock().await;
                                        for (key, effective_op, target_row, ev_ts_ms, read_ts_ms) in
                                            prepared_rows
                                        {
                                            let entry = table_counts
                                                .entry(key.clone())
                                                .or_insert((0, ev_ts_ms));
                                            entry.0 += 1;
                                            entry.1 = entry.1.max(ev_ts_ms);
                                            if bstate.deferred_snapshotting.contains_key(&key) {
                                                bstate.push_deferred(
                                                    &key,
                                                    tx_gtid.clone(),
                                                    Some(tx_pos.clone()),
                                                    effective_op,
                                                    target_row,
                                                )?;
                                            } else {
                                                bstate.push_event(
                                                    key,
                                                    effective_op,
                                                    target_row,
                                                    read_ts_ms,
                                                );
                                            }
                                        }
                                        bstate.latest_pos = Some(tx_pos);
                                    }

                                    if !table_counts.is_empty() {
                                        let mut cp_guard = cp_m.lock().await;
                                        for (key, (cnt, last_ev_ts)) in table_counts {
                                            if let Some(t) = cp_guard.tables.get_mut(&key) {
                                                t.inc_rows += cnt;
                                                t.last_event_ts_ms = Some(last_ev_ts);
                                            }
                                        }
                                    }

                                    let outcome = match flush_all_buffers_with_tx_chunk(
                                        task_id,
                                        run_id,
                                        fencing_token,
                                        &buffers_m,
                                        Some(&row_skip_m),
                                        &schemas_m,
                                        &tgt_m,
                                        &sink_m,
                                        &cfg_m,
                                        &adv_m,
                                        &cp_m,
                                        &pl_m,
                                        &wal_m,
                                        &metrics_m,
                                        api_m.as_ref(),
                                        Some(seq),
                                        label_pos.as_ref(),
                                        is_tx_end,
                                    )
                                    .await
                                    {
                                        Ok(o) => o,
                                        Err(e) => {
                                            // Prevent the outer reconnect handler from flushing
                                            // a partial large-tx chunk with `advance_checkpoint=true`.
                                            if cp_m.lock().await.pending_2pc_txns.is_empty() {
                                                buffers_m.lock().await.clear_active();
                                            }
                                            return Err(e);
                                        }
                                    };
                                    *last_fl_m.lock().await = Instant::now();
                                    let commit_ms = Utc::now().timestamp_millis();
                                    if outcome.had_data {
                                        let ref_ts =
                                            outcome.oldest_read_ts_ms.unwrap_or(last_read_ts_ms);
                                        metrics_m
                                            .transport_lag_ms
                                            .store((commit_ms - ref_ts).max(0), Ordering::Relaxed);
                                    } else {
                                        metrics_m.transport_lag_ms.store(0, Ordering::Relaxed);
                                    }
                                    if is_tx_end {
                                        if let Some(committed) = outcome.committed_pos {
                                            advance_safe_global_binlog_pos(
                                                &cp_m, &buffers_m, &committed,
                                            )
                                            .await;
                                        }
                                        if due_cp {
                                            persist_checkpoint_locked(
                                                &cp_m,
                                                &pl_m,
                                                &wal_m,
                                                api_m.as_ref(),
                                            )
                                            .await?;
                                            *last_cp_m.lock().await = Instant::now();
                                        }
                                    }
                                    return Ok(());
                                }

                                let should_flush = {
                                    let mut bstate = buffers_m.lock().await;
                                    let mut hit_threshold = false;
                                    for (key, effective_op, target_row, ev_ts_ms, read_ts_ms) in
                                        prepared_rows
                                    {
                                        let entry = table_counts
                                            .entry(key.clone())
                                            .or_insert((0, ev_ts_ms));
                                        entry.0 += 1;
                                        entry.1 = entry.1.max(ev_ts_ms);
                                        if bstate.deferred_snapshotting.contains_key(&key) {
                                            bstate.push_deferred(
                                                &key,
                                                tx_gtid.clone(),
                                                Some(tx_pos.clone()),
                                                effective_op,
                                                target_row,
                                            )?;
                                        } else {
                                            let (entry_len, entry_bytes, total_rows, total_bytes) =
                                                bstate.push_event(
                                                    key,
                                                    effective_op,
                                                    target_row,
                                                    read_ts_ms,
                                                );
                                            let eff_queue_cap = adv_m
                                                .max_queue_size
                                                .map(|q| adv_m.sink_max_rows.min(q))
                                                .unwrap_or(adv_m.sink_max_rows)
                                                .max(1);
                                            if entry_len >= eff_queue_cap
                                                || entry_bytes >= adv_m.sink_max_bytes
                                                || total_rows >= eff_queue_cap
                                                || total_bytes >= adv_m.sink_max_bytes
                                            {
                                                hit_threshold = true;
                                            }
                                        }
                                    }
                                    // Atomically publish this committed transaction's final position
                                    // inside the SAME lock holding its buffered rows.
                                    bstate.latest_pos = Some(tx_pos);
                                    hit_threshold || due_flush_by_time || due_cp
                                };

                                if !table_counts.is_empty() {
                                    let mut cp_guard = cp_m.lock().await;
                                    for (key, (cnt, last_ev_ts)) in table_counts {
                                        if let Some(t) = cp_guard.tables.get_mut(&key) {
                                            t.inc_rows += cnt;
                                            t.last_event_ts_ms = Some(last_ev_ts);
                                        }
                                    }
                                }

                                if should_flush {
                                    let _fl_guard = flush_lock_m.lock().await;
                                    let outcome = flush_all_buffers(
                                        task_id,
                                        run_id,
                                        fencing_token,
                                        &buffers_m,
                                        Some(&row_skip_m),
                                        &schemas_m,
                                        &tgt_m,
                                        &sink_m,
                                        &cfg_m,
                                        &adv_m,
                                        &cp_m,
                                        &pl_m,
                                        &wal_m,
                                        &metrics_m,
                                        api_m.as_ref(),
                                    )
                                    .await?;
                                    *last_fl_m.lock().await = Instant::now();
                                    let commit_ms = Utc::now().timestamp_millis();
                                    if outcome.had_data {
                                        let ref_ts =
                                            outcome.oldest_read_ts_ms.unwrap_or(last_read_ts_ms);
                                        metrics_m
                                            .transport_lag_ms
                                            .store((commit_ms - ref_ts).max(0), Ordering::Relaxed);
                                    } else {
                                        metrics_m.transport_lag_ms.store(0, Ordering::Relaxed);
                                    }
                                    if let Some(committed) = outcome.committed_pos {
                                        advance_safe_global_binlog_pos(&cp_m, &buffers_m, &committed)
                                            .await;
                                    }
                                    if due_cp {
                                        persist_checkpoint_locked(
                                            &cp_m,
                                            &pl_m,
                                            &wal_m,
                                            api_m.as_ref(),
                                        )
                                        .await?;
                                        *last_cp_m.lock().await = Instant::now();
                                    }
                                }
                            }
                            BinlogMessage::Ddl {
                                schema: ddl_db,
                                sql,
                                event_ts_ms: ddl_ts_ms,
                                position: ddl_pos,
                                tx_gtid: ddl_tx_gtid,
                            } => {
                                metrics_m.record_stream_position(&ddl_pos);
                                let min_ts = ts_filter_m.load(Ordering::Relaxed);
                                let crossed = metrics_m.record_source_event_respecting_cutoff(
                                    ddl_ts_ms,
                                    Utc::now().timestamp_millis(),
                                    min_ts,
                                );
                                if min_ts > 0 && ddl_ts_ms > 0 && ddl_ts_ms < min_ts {
                                    // Historical DDL strictly BEFORE StartupMode::Timestamp cutoff (CORE-P0-11 / ENG-12):
                                    // `meta.source_schema` already reflects the latest introspected schema at startup;
                                    // NEVER re-apply days-old historical DDL onto it, AND flush any buffered rows
                                    // before advancing `cp.binlog` so buffered data is never skipped on crash.
                                    buffers_m.lock().await.latest_pos = Some(ddl_pos);
                                    let due_cp = last_cp_m.lock().await.elapsed() >= checkpoint_interval;
                                    if due_cp {
                                        let _fl_guard = flush_lock_m.lock().await;
                                        let buf_empty = buffers_m.lock().await.is_empty();
                                        if buf_empty {
                                            let pos_opt = buffers_m.lock().await.latest_pos.take();
                                            if let Some(pos) = pos_opt {
                                                advance_safe_global_binlog_pos(&cp_m, &buffers_m, &pos)
                                                    .await;
                                            }
                                        } else {
                                            let outcome = flush_all_buffers(
                                                task_id,
                                                run_id,
                                                fencing_token,
                                                &buffers_m,
                                                Some(&row_skip_m),
                                                &schemas_m,
                                                &tgt_m,
                                                &sink_m,
                                                &cfg_m,
                                                &adv_m,
                                                &cp_m,
                                                &pl_m,
                                                &wal_m,
                                                &metrics_m,
                                                api_m.as_ref(),
                                            )
                                            .await?;
                                            *last_fl_m.lock().await = Instant::now();
                                            if let Some(committed) = outcome.committed_pos {
                                                advance_safe_global_binlog_pos(
                                                    &cp_m, &buffers_m, &committed,
                                                )
                                                .await;
                                            }
                                        }
                                        persist_checkpoint_locked(&cp_m, &pl_m, &wal_m, api_m.as_ref()).await?;
                                        *last_cp_m.lock().await = Instant::now();
                                    }
                                    return Ok(());
                                }
                                if crossed
                                    && ts_filter_m
                                        .compare_exchange(min_ts, 0, Ordering::Relaxed, Ordering::Relaxed)
                                        .is_ok()
                                {
                                    buffers_m
                                        .lock()
                                        .await
                                        .record_timestamp_cutoff_reached(&ddl_pos);
                                    metrics_m.reset_lag_tracker();
                                }

                                // Fast-path pre-filter BEFORE acquiring `flush_lock`, flushing Doris, or
                                // persisting checkpoints: out-of-scope DB DDLs (e.g. mysqldump restoring an
                                // unsubscribed schema) and non-schema statements (`ALTER ... DISABLE/ENABLE KEYS`,
                                // `ANALYZE`, `GRANT`) advance position like `PositionAdvanced` without
                                // shattering active batch buffers or forcing 2.4MB WAL fsyncs.
                                let in_scope_ops = preview_in_scope_ddl_ops(
                                    &sql,
                                    &ddl_db,
                                    tgt_m.engine_type,
                                    &cfg_m,
                                    &adv_m,
                                    &matcher_m,
                                    &schemas_m,
                                );
                                if in_scope_ops.is_empty() {
                                    buffers_m.lock().await.latest_pos = Some(ddl_pos);
                                    let due_flush = last_fl_m.lock().await.elapsed() >= flush_interval;
                                    let due_cp = last_cp_m.lock().await.elapsed() >= checkpoint_interval;
                                    if due_flush || due_cp {
                                        let _fl_guard = flush_lock_m.lock().await;
                                        let outcome = flush_all_buffers(
                                            task_id,
                                            run_id,
                                            fencing_token,
                                            &buffers_m,
                                            Some(&row_skip_m),
                                            &schemas_m,
                                            &tgt_m,
                                            &sink_m,
                                            &cfg_m,
                                            &adv_m,
                                            &cp_m,
                                            &pl_m,
                                            &wal_m,
                                            &metrics_m,
                                            api_m.as_ref(),
                                        )
                                        .await?;
                                        *last_fl_m.lock().await = Instant::now();
                                        if let Some(oldest_read) = outcome.oldest_read_ts_ms {
                                            let commit_ms = Utc::now().timestamp_millis();
                                            metrics_m
                                                .transport_lag_ms
                                                .store((commit_ms - oldest_read).max(0), Ordering::Relaxed);
                                        } else {
                                            metrics_m.transport_lag_ms.store(0, Ordering::Relaxed);
                                        }
                                        if let Some(committed) = outcome.committed_pos {
                                            advance_safe_global_binlog_pos(
                                                &cp_m, &buffers_m, &committed,
                                            )
                                            .await;
                                        }
                                        if due_cp {
                                            persist_checkpoint_locked(&cp_m, &pl_m, &wal_m, api_m.as_ref())
                                                .await?;
                                            report_runtime_status_locked(
                                                task_id,
                                                run_id,
                                                fencing_token,
                                                "running_incremental",
                                                &metrics_m,
                                                &cp_m,
                                                None,
                                                api_m.as_ref(),
                                            )
                                            .await?;
                                            *last_cp_m.lock().await = Instant::now();
                                        }
                                    }
                                    return Ok(());
                                }

                                // ENG-06: If any target table of this live DDL is currently finishing
                                // Pass-2 recovery (`deferred_snapshotting`) and `ddl_pos > handover_end`,
                                // wait WITHOUT holding `flush_lock` until Pass-2 drains pre-DDL deferred
                                // rows and clears `deferred_snapshotting`, ensuring causal row/DDL ordering.
                                loop {
                                    if *stop_cb_m.borrow() {
                                        return Ok(());
                                    }
                                    let waiting_on_recover = {
                                        let bstate = buffers_m.lock().await;
                                        in_scope_ops.iter().any(|op| {
                                            let lkey =
                                                table_lookup_key(&op.source_db, &op.source_table);
                                            let in_deferred = bstate
                                                .deferred_snapshotting
                                                .keys()
                                                .any(|k| k.eq_ignore_ascii_case(&lkey));
                                            if !in_deferred {
                                                return false;
                                            }
                                            !bstate
                                                .deferred_cutoff_watermarks
                                                .get(&lkey)
                                                .is_some_and(|wm| {
                                                    is_tx_already_committed(
                                                        ddl_tx_gtid.as_ref(),
                                                        &ddl_pos,
                                                        wm,
                                                    )
                                                })
                                        })
                                    };
                                    if !waiting_on_recover {
                                        break;
                                    }
                                    tokio::time::sleep(Duration::from_millis(50)).await;
                                }

                                let _fl_guard = flush_lock_m.lock().await;
                                handle_live_ddl(
                                    task_id,
                                    run_id,
                                    fencing_token,
                                    &ddl_db,
                                    &sql,
                                    in_scope_ops,
                                    &ddl_pos,
                                    ddl_tx_gtid.as_ref(),
                                    &src_ds_m,
                                    &src_m,
                                    &tgt_m,
                                    &sink_m,
                                    &cfg_m,
                                    &adv_m,
                                    &row_img_m,
                                    &matcher_m,
                                    &buffers_m,
                                    &row_skip_m,
                                    &schemas_m,
                                    &cp_m,
                                    &pl_m,
                                    &wal_m,
                                    &metrics_m,
                                    api_m.as_ref(),
                                )
                                .await?;
                                // DDL is an auto-committed checkpoint barrier: pre-DDL buffers were
                                // flushed inside handle_live_ddl, so commit post-DDL offset immediately.
                                {
                                    advance_safe_global_binlog_pos(&cp_m, &buffers_m, &ddl_pos)
                                        .await;
                                    buffers_m.lock().await.latest_pos = None;
                                }
                                persist_checkpoint_locked(&cp_m, &pl_m, &wal_m, api_m.as_ref()).await?;
                                *last_cp_m.lock().await = Instant::now();
                            }
                            BinlogMessage::PositionAdvanced {
                                position: pos,
                                event_ts_ms,
                                bytes_read,
                            } => {
                                if bytes_read > 0 {
                                    metrics_m
                                        .binlog_read_bytes
                                        .fetch_add(bytes_read, Ordering::Relaxed);
                                }
                                metrics_m.record_stream_position(&pos);
                                if let Some(ts) = event_ts_ms {
                                    let min_ts = ts_filter_m.load(Ordering::Relaxed);
                                    let crossed = metrics_m.record_source_event_respecting_cutoff(
                                        ts,
                                        Utc::now().timestamp_millis(),
                                        min_ts,
                                    );
                                    if crossed
                                        && ts_filter_m
                                            .compare_exchange(min_ts, 0, Ordering::Relaxed, Ordering::Relaxed)
                                            .is_ok()
                                    {
                                        buffers_m
                                            .lock()
                                            .await
                                            .record_timestamp_cutoff_reached(&pos);
                                        metrics_m.reset_lag_tracker();
                                    }
                                }
                                // Record latest committed tx position inside the SAME lock as event buffers
                                buffers_m.lock().await.latest_pos = Some(pos);
                                let due_flush = last_fl_m.lock().await.elapsed() >= flush_interval;
                                let due_cp = last_cp_m.lock().await.elapsed() >= checkpoint_interval;
                                if due_flush || due_cp {
                                    let _fl_guard = flush_lock_m.lock().await;
                                    let outcome = flush_all_buffers(
                                        task_id,
                                        run_id,
                                        fencing_token,
                                        &buffers_m,
                                        Some(&row_skip_m),
                                        &schemas_m,
                                        &tgt_m,
                                        &sink_m,
                                        &cfg_m,
                                        &adv_m,
                                        &cp_m,
                                        &pl_m,
                                        &wal_m,
                                        &metrics_m,
                                        api_m.as_ref(),
                                    )
                                    .await?;
                                    *last_fl_m.lock().await = Instant::now();
                                    if let Some(oldest_read) = outcome.oldest_read_ts_ms {
                                        let commit_ms = Utc::now().timestamp_millis();
                                        metrics_m
                                            .transport_lag_ms
                                            .store((commit_ms - oldest_read).max(0), Ordering::Relaxed);
                                    } else {
                                        metrics_m.transport_lag_ms.store(0, Ordering::Relaxed);
                                    }
                                    if let Some(committed) = outcome.committed_pos {
                                        advance_safe_global_binlog_pos(&cp_m, &buffers_m, &committed)
                                            .await;
                                    }
                                    if due_cp {
                                        persist_checkpoint_locked(&cp_m, &pl_m, &wal_m, api_m.as_ref())
                                            .await?;
                                        *last_cp_m.lock().await = Instant::now();
                                    }
                                }
                            }
                            BinlogMessage::Heartbeat {
                                position: pos,
                                ts_ms,
                                bytes_read,
                            } => {
                                if bytes_read > 0 {
                                    metrics_m
                                        .binlog_read_bytes
                                        .fetch_add(bytes_read, Ordering::Relaxed);
                                }
                                metrics_m.record_stream_position(&pos);
                                buffers_m.lock().await.latest_pos = Some(pos.clone());
                                let due_flush = last_fl_m.lock().await.elapsed() >= flush_interval
                                    || !buffers_m.lock().await.is_empty();
                                let due_cp = last_cp_m.lock().await.elapsed() >= checkpoint_interval;
                                if due_flush || due_cp {
                                    let _fl_guard = flush_lock_m.lock().await;
                                    let outcome = flush_all_buffers(
                                        task_id,
                                        run_id,
                                        fencing_token,
                                        &buffers_m,
                                        Some(&row_skip_m),
                                        &schemas_m,
                                        &tgt_m,
                                        &sink_m,
                                        &cfg_m,
                                        &adv_m,
                                        &cp_m,
                                        &pl_m,
                                        &wal_m,
                                        &metrics_m,
                                        api_m.as_ref(),
                                    )
                                    .await?;
                                    *last_fl_m.lock().await = Instant::now();
                                    if let Some(committed) = outcome.committed_pos {
                                        advance_safe_global_binlog_pos(&cp_m, &buffers_m, &committed)
                                            .await;
                                    }
                                    if due_cp {
                                        persist_checkpoint_locked(&cp_m, &pl_m, &wal_m, api_m.as_ref())
                                            .await?;
                                        *last_cp_m.lock().await = Instant::now();
                                    }
                                }
                                // Only clear business & transport lag AFTER buffers flushed cleanly
                                metrics_m.record_binlog_heartbeat(ts_ms, &pos);
                                let min_ts = ts_filter_m.load(Ordering::Relaxed);
                                if min_ts > 0
                                    && ts_ms >= min_ts
                                    && metrics_m.business_lag_ms.load(Ordering::Relaxed) == 0
                                    && ts_filter_m
                                        .compare_exchange(min_ts, 0, Ordering::Relaxed, Ordering::Relaxed)
                                        .is_ok()
                                {
                                    buffers_m
                                        .lock()
                                        .await
                                        .record_timestamp_cutoff_reached(&pos);
                                    if buffers_m.lock().await.is_empty() {
                                        advance_safe_global_binlog_pos(&cp_m, &buffers_m, &pos)
                                            .await;
                                    }
                                }
                                if buffers_m.lock().await.is_empty() {
                                    metrics_m.transport_lag_ms.store(0, Ordering::Relaxed);
                                }
                            }
                        }
                        Ok(())
                    }
                },
                stream_stop_rx,
            )
            .await;

        stream_stop_bridge.abort();
        // Reset reconnect backoff once a stream stayed healthy for >= 60s
        if stream_started.elapsed() >= Duration::from_secs(60) {
            reconnect_backoff_secs = 2;
        }
        // Re-read persisted timestamp filter from checkpoint so a disconnect before flush
        // never drops StartupMode::Timestamp protection on replay from the prior cp.binlog.
        buffers.lock().await.timestamp_cutoff_reached_pos = None;
        timestamp_filter_ms = checkpoint.lock().await.timestamp_filter_ms;

        if let Some(fatal_err) = bg_fatal_err.lock().await.take() {
            return Err(fatal_err);
        }

        let effective_res = if stream_res.is_ok() && bg_flush_failed.swap(false, Ordering::Relaxed) {
            Err(anyhow!("Background periodic flush failed; reconnecting from last committed checkpoint"))
        } else {
            stream_res
        };

        match effective_res {
            Ok(()) => {
                // Clean exit requested by stop_rx; loop top handles final flush & checkpoint
                continue;
            }
            Err(err) => {
                let err_str = format!("{:#}", err);
                if err_str.contains("FENCING_CONFLICT")
                    || is_fatal_realtime_error(&err_str)
                    || err_str.contains("DDL synchronization halted")
                    || err_str.contains("NOT NULL violation")
                {
                    error!(
                        "Stopping realtime worker task={} due to fatal policy error: {}",
                        task_id, err_str
                    );
                    let _ = report_runtime_status_locked(
                        task_id,
                        run_id,
                        fencing_token,
                        "failed",
                        metrics,
                        checkpoint,
                        Some(err_str.clone()),
                        control_plane,
                    )
                    .await;
                    return Err(if err_str.contains("FENCING_CONFLICT") || err_str.contains(FATAL_POLICY_PREFIX) {
                        err
                    } else {
                        anyhow!("{} {}", FATAL_POLICY_PREFIX, err_str)
                    });
                }
                warn!(
                    "Binlog stream interrupted for task={}: {}. Retrying in {}s...",
                    task_id, err_str, reconnect_backoff_secs
                );
                // If persisted 2PC commits are pending, discard uncommitted in-memory buffers
                // without flushing so the reconnect loop's `recover_pending_doris_2pc` finishes
                // committing them cleanly before resuming binlog replay (CORE-P0-03).
                let _fl_guard = flush_lock.lock().await;
                let has_pending_2pc = !checkpoint.lock().await.pending_2pc_txns.is_empty();
                if has_pending_2pc {
                    buffers.lock().await.clear_active();
                } else {
                    match flush_all_buffers(
                        task_id,
                        run_id,
                        fencing_token,
                        buffers,
                        Some(row_skip),
                        schemas,
                        target_ds,
                        sink_client,
                        config,
                        adv,
                        checkpoint,
                        persist_lock,
                        wal,
                        metrics,
                        control_plane,
                    )
                    .await
                    {
                        Ok(outcome) => {
                            if let Some(committed) = outcome.committed_pos {
                                advance_safe_global_binlog_pos(checkpoint, buffers, &committed)
                                    .await;
                            }
                            if let Err(pe) =
                                persist_checkpoint_locked(checkpoint, persist_lock, wal, control_plane)
                                    .await
                            {
                                if pe.to_string().contains("FENCING_CONFLICT") {
                                    return Err(pe);
                                }
                            }
                        }
                        Err(fe) => {
                            buffers.lock().await.clear_active();
                            if should_abort_mysql_stream_reconnect_flush(&fe) {
                                return Err(fe);
                            }
                            warn!(
                                "Flush on binlog disconnect failed transiently ({:#}); keeping reconnect loop alive",
                                fe
                            );
                        }
                    }
                }
                drop(_fl_guard);

                tokio::select! {
                    _ = tokio::time::sleep(Duration::from_secs(reconnect_backoff_secs)) => {}
                    _ = stop_rx.changed() => {}
                }
                reconnect_backoff_secs = (reconnect_backoff_secs * 2).min(60);
            }
        }
    }
}

/// Decides whether a sink flush error during a binlog disconnect must abort the reconnect loop.
/// Only fencing conflicts and deterministic fatal errors should terminate the worker; transient
/// timeouts, connection resets, and 5xx errors must retry after reconnect backoff.
pub(super) fn should_abort_mysql_stream_reconnect_flush(err: &anyhow::Error) -> bool {
    let msg = format!("{:#}", err);
    msg.contains("FENCING_CONFLICT") || is_fatal_realtime_error(&msg)
}
