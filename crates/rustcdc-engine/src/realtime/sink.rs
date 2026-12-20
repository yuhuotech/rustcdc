use super::*;

/// Optional in-batch primary-key folding (`table.exec.sink.upsert-materialize`).
///
/// Merges sparse `binlog_row_image=MINIMAL` `Update` columns into prior `Insert`/`Update`
/// records for the same primary key so untouched columns are never lost, and keeps
/// `Insert + Update` as `DmlOp::Insert` so target MySQL `UPSERT` never drops newly inserted rows.
pub fn fold_batch_by_primary_key(
    events: Vec<(DmlOp, RowRecord)>,
    primary_keys: &[String],
    mode: UpsertMaterialize,
) -> Vec<(DmlOp, RowRecord)> {
    if mode == UpsertMaterialize::None || primary_keys.is_empty() || events.len() <= 1 {
        return events;
    }
    let mut folded_map: HashMap<Vec<Option<String>>, (usize, DmlOp, RowRecord)> =
        HashMap::with_capacity(events.len());
    for (idx, (op, row)) in events.into_iter().enumerate() {
        let pk = row.primary_key_tuple(primary_keys);
        match folded_map.get_mut(&pk) {
            Some((last_idx, prev_op, prev_row)) => {
                *last_idx = idx;
                match (*prev_op, op) {
                    (DmlOp::Insert, DmlOp::Update) => {
                        merge_row_columns(prev_row, row);
                        *prev_op = DmlOp::Insert;
                    }
                    (DmlOp::Update, DmlOp::Update) => {
                        merge_row_columns(prev_row, row);
                    }
                    _ => {
                        *prev_op = op;
                        *prev_row = row;
                    }
                }
            }
            None => {
                folded_map.insert(pk, (idx, op, row));
            }
        }
    }
    let mut ordered: Vec<(usize, DmlOp, RowRecord)> = folded_map.into_values().collect();
    ordered.sort_by_key(|(idx, _, _)| *idx);
    ordered
        .into_iter()
        .map(|(_, op, row)| (op, row))
        .collect()
}

pub(super) fn merge_row_columns(base: &mut RowRecord, overlay: RowRecord) {
    for (col, val) in overlay.columns.into_iter().zip(overlay.values) {
        if let Some(pos) = base
            .columns
            .iter()
            .position(|c| c.eq_ignore_ascii_case(&col))
        {
            base.values[pos] = val;
        } else {
            base.columns.push(col);
            base.values.push(val);
        }
    }
}


pub(super) fn effective_upsert_materialize(
    adv_mode: UpsertMaterialize,
    write_mode: WriteMode,
) -> UpsertMaterialize {
    if adv_mode == UpsertMaterialize::Auto && write_mode == WriteMode::Append {
        UpsertMaterialize::None
    } else {
        adv_mode
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn flush_all_buffers(
    task_id: i64,
    run_id: i64,
    fencing_token: i64,
    buffers: &SharedBuffers,
    row_skip: Option<&SharedRowSkip>,
    schemas: &SharedSchemas,
    target_ds: &DataSourceSpec,
    sink: &RealtimeSinkClient,
    config: &RealtimeTaskConfig,
    adv: &EffectiveAdvancedParams,
    checkpoint: &Arc<Mutex<CheckpointState>>,
    persist_lock: &Arc<Mutex<()>>,
    wal: &LocalCheckpointStore,
    metrics: &Arc<SharedMetrics>,
    control_plane: Option<&ControlPlaneClient>,
) -> Result<FlushOutcome> {
    flush_all_buffers_with_tx_chunk(
        task_id,
        run_id,
        fencing_token,
        buffers,
        row_skip,
        schemas,
        target_ds,
        sink,
        config,
        adv,
        checkpoint,
        persist_lock,
        wal,
        metrics,
        control_plane,
        None,
        None,
        true,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn flush_all_buffers_with_tx_chunk(
    task_id: i64,
    run_id: i64,
    fencing_token: i64,
    buffers: &SharedBuffers,
    row_skip: Option<&SharedRowSkip>,
    schemas: &SharedSchemas,
    target_ds: &DataSourceSpec,
    sink: &RealtimeSinkClient,
    config: &RealtimeTaskConfig,
    adv: &EffectiveAdvancedParams,
    checkpoint: &Arc<Mutex<CheckpointState>>,
    persist_lock: &Arc<Mutex<()>>,
    wal: &LocalCheckpointStore,
    metrics: &Arc<SharedMetrics>,
    control_plane: Option<&ControlPlaneClient>,
    tx_chunk_seq: Option<u32>,
    label_pos_override: Option<&BinlogPosition>,
    advance_checkpoint: bool,
) -> Result<FlushOutcome> {
    let DrainedFlushBatch {
        tables: drained,
        pos: drained_pos,
        oldest_read_ts_ms,
    } = buffers.lock().await.drain_for_flush();
    if drained.is_empty() {
        return Ok(FlushOutcome {
            committed_pos: if advance_checkpoint { drained_pos } else { None },
            oldest_read_ts_ms,
            had_data: false,
        });
    }

    let use_2pc = config.source.consistency == ConsistencySemantics::ExactlyOnce
        && target_ds.engine_type == EngineType::Doris;
    let eo_label_pos: Option<&BinlogPosition> = label_pos_override.or(drained_pos.as_ref());
    if use_2pc && eo_label_pos.is_none() {
        // Defensive guard (CORE-P0-02): never attempt 2PC without a complete transaction binlog position
        // and never kill the task with FATAL_POLICY_ERROR on timer ticks; restore rows for the next tx boundary.
        let restore: Vec<(String, Vec<(DmlOp, RowRecord)>)> = drained.into_iter().collect();
        buffers
            .lock()
            .await
            .restore_failed(restore, None, oldest_read_ts_ms);
        return Ok(FlushOutcome {
            committed_pos: None,
            oldest_read_ts_ms: None,
            had_data: false,
        });
    }
    let mut bp_guard = metrics.begin_sink_flush();
    let fold_mode = effective_upsert_materialize(adv.upsert_materialize, config.target.write_mode);
    let inc_parallelism = config.runtime.incremental_resource.parallelism.clamp(1, 16) as usize;
    let mut failed_restore: Vec<(String, Vec<(DmlOp, RowRecord)>)> = Vec::new();
    let mut committed_tables: Vec<String> = Vec::new();
    let mut first_restart_err: Option<anyhow::Error> = None;

    if inc_parallelism > 1 && drained.len() > 1 {
        let sem = Arc::new(Semaphore::new(inc_parallelism));
        let mut handles = Vec::with_capacity(drained.len());
        for (key, raw_events) in drained {
            if raw_events.is_empty() {
                continue;
            }
            let lkey = key.to_ascii_lowercase();
            let Some(meta) = schemas.read().ok().and_then(|g| g.get(&lkey).cloned()) else {
                continue;
            };
            let permit = sem.clone().acquire_owned().await?;
            let sink_c = sink.clone();
            let cfg_c = config.clone();
            let metrics_c = metrics.clone();
            let api_c = control_plane.cloned();
            let pos_c = if use_2pc { eo_label_pos.cloned() } else { None };
            handles.push(tokio::spawn(async move {
                let _permit = permit;
                let events = fold_batch_by_primary_key(
                    raw_events,
                    &meta.target_schema.primary_keys,
                    fold_mode,
                );
                let res = write_events_to_target_with_chunk(
                    task_id,
                    run_id,
                    fencing_token,
                    &sink_c,
                    &meta,
                    &events,
                    &cfg_c,
                    &metrics_c,
                    api_c.as_ref(),
                    use_2pc,
                    pos_c.as_ref(),
                    tx_chunk_seq,
                )
                .await;
                (key, meta, events, res)
            }));
        }
        let mut precommitted_2pc: Vec<Precommitted2PcTable> = Vec::new();
        for h in handles {
            let (key, meta, events, write_res) =
                h.await.context("incremental flush worker panicked")?;
            match write_res {
                Ok(txn_ids) => {
                    if use_2pc && !txn_ids.is_empty() {
                        let txns: Vec<(String, String, i64, String)> = txn_ids
                            .into_iter()
                            .map(|(tid, lbl)| {
                                (
                                    meta.target_db.clone(),
                                    meta.target_table.clone(),
                                    tid,
                                    lbl,
                                )
                            })
                            .collect();
                        let dup_label = txns.iter().find(|(_, _, _, lbl)| {
                            !lbl.is_empty()
                                && precommitted_2pc
                                    .iter()
                                    .any(|p| p.txns.iter().any(|(_, _, _, pl)| pl == lbl))
                        });
                        if let Some((_, _, _, bad_lbl)) = dup_label {
                            if first_restart_err.is_none() {
                                first_restart_err = Some(anyhow!(
                                    "{} Doris 2PC 同批次检测到重复 Label ({})，已中止预提交以防合流丢数",
                                    FATAL_POLICY_PREFIX,
                                    bad_lbl
                                ));
                            }
                            // Keep txns in precommitted_2pc so unified abort below aborts them too
                        }
                        precommitted_2pc.push(Precommitted2PcTable { key, events, txns });
                    } else {
                        committed_tables.push(key);
                    }
                }
                Err(err) => {
                    let err_msg = format!("{:#}", err);
                    if is_non_ignorable_write_error(&err_msg) {
                        failed_restore.push((key, events));
                        if first_restart_err.is_none() {
                            first_restart_err = Some(err);
                        }
                        continue;
                    }
                    if let Some(api) = control_plane {
                        let _ = api
                            .report_dirty_record(&DirtyRecordReport {
                                task_id,
                                run_id,
                                fencing_token,
                                source_db: meta.source_db.clone(),
                                source_table: meta.source_table.clone(),
                                reason: err_msg.clone(),
                                raw_sample: events.first().and_then(|(_, r)| serde_json::to_value(r).ok()),
                                doris_error_url: None,
                            })
                            .await;
                    }
                    let effective_policy =
                        effective_batch_write_policy(config.runtime.write_error_policy, &err_msg);
                    match effective_policy {
                        WriteErrorPolicy::Restart => {
                            failed_restore.push((key, events));
                            if first_restart_err.is_none() {
                                first_restart_err = Some(err);
                            }
                        }
                        WriteErrorPolicy::PartialStop => {
                            let mut cp = checkpoint.lock().await;
                            let safe_pause_pos = cp
                                .tables
                                .get(&key)
                                .and_then(|t| t.committed_pos.clone())
                                .or_else(|| cp.binlog.clone());
                            if let Some(t) = cp.tables.get_mut(&key) {
                                t.stage = TableStage::PausedError;
                                t.last_error = Some(err_msg);
                                if t.paused_at_pos.is_none() {
                                    t.paused_at_pos = safe_pause_pos;
                                }
                            }
                            if let Some(rs) = row_skip {
                                sync_row_skip_from_checkpoint(rs, &cp);
                            }
                        }
                        WriteErrorPolicy::Ignore => {
                            let new_dirty = metrics
                                .dirty_rows
                                .fetch_add(events.len() as u64, Ordering::Relaxed)
                                + events.len() as u64;
                            if config.runtime.max_dirty_rows > 0
                                && new_dirty > config.runtime.max_dirty_rows
                            {
                                failed_restore.push((key, events));
                                if first_restart_err.is_none() {
                                    first_restart_err = Some(anyhow!(
                                        "{} 实时同步脏数据累计 {} 条，已超过容忍上限 {} 条（表 {}.{}：{}）；请在「运维监控 → 脏数据」排查异常行",
                                        FATAL_POLICY_PREFIX,
                                        new_dirty,
                                        config.runtime.max_dirty_rows,
                                        meta.source_db,
                                        meta.source_table,
                                        err_msg
                                    ));
                                }
                            } else {
                                committed_tables.push(key);
                            }
                        }
                    }
                }
            }
        }
        if first_restart_err.is_some() && !precommitted_2pc.is_empty() {
            if let RealtimeSinkClient::Doris { loader, .. } = sink {
                abort_precommitted_2pc_concurrent(loader, &precommitted_2pc).await;
            }
            for item in precommitted_2pc.drain(..) {
                failed_restore.push((item.key, item.events));
            }
        } else if first_restart_err.is_none() && !precommitted_2pc.is_empty() {
            if let RealtimeSinkClient::Doris { loader, .. } = sink {
                commit_precommitted_2pc_batch(
                    loader,
                    precommitted_2pc,
                    &drained_pos,
                    advance_checkpoint,
                    inc_parallelism,
                    buffers,
                    row_skip,
                    checkpoint,
                    persist_lock,
                    wal,
                    control_plane,
                    &mut committed_tables,
                    &mut failed_restore,
                    &mut first_restart_err,
                )
                .await?;
            }
        }
    } else {
        let mut queue: VecDeque<(String, Vec<(DmlOp, RowRecord)>)> = drained.into_iter().collect();
        // Track every precommitted 2PC table alongside its events & txn_ids so abort/commit
        // failure restores ALL uncommitted tables without ever losing buffered rows.
        let mut precommitted_2pc: Vec<Precommitted2PcTable> = Vec::new();

        while let Some((key, raw_events)) = queue.pop_front() {
            if raw_events.is_empty() {
                continue;
            }
            let lkey = key.to_ascii_lowercase();
            let Some(meta) = schemas.read().ok().and_then(|g| g.get(&lkey).cloned()) else {
                continue;
            };
            let events = fold_batch_by_primary_key(
                raw_events,
                &meta.target_schema.primary_keys,
                fold_mode,
            );

            let write_res = write_events_to_target_with_chunk(
                task_id,
                run_id,
                fencing_token,
                sink,
                &meta,
                &events,
                config,
                metrics,
                control_plane,
                use_2pc,
                if use_2pc { eo_label_pos } else { None },
                tx_chunk_seq,
            )
            .await;

            match write_res {
                Ok(txn_ids) => {
                    if use_2pc && !txn_ids.is_empty() {
                        let txns: Vec<(String, String, i64, String)> = txn_ids
                            .into_iter()
                            .map(|(tid, lbl)| {
                                (
                                    meta.target_db.clone(),
                                    meta.target_table.clone(),
                                    tid,
                                    lbl,
                                )
                            })
                            .collect();
                        // Guard against duplicate 2PC labels within the same flush batch (CORE-P0-6)
                        let dup_label = txns.iter().find(|(_, _, _, lbl)| {
                            !lbl.is_empty()
                                && precommitted_2pc
                                    .iter()
                                    .any(|p| p.txns.iter().any(|(_, _, _, pl)| pl == lbl))
                        });
                        if let Some((_, _, _, bad_lbl)) = dup_label {
                            if let RealtimeSinkClient::Doris { loader, .. } = sink {
                                abort_precommitted_2pc_concurrent(loader, &precommitted_2pc).await;
                            }
                            for item in precommitted_2pc.drain(..) {
                                failed_restore.push((item.key, item.events));
                            }
                            failed_restore.push((key, events));
                            while let Some((rem_k, rem_evs)) = queue.pop_front() {
                                if !rem_evs.is_empty() {
                                    failed_restore.push((rem_k, rem_evs));
                                }
                            }
                            first_restart_err = Some(anyhow!(
                                "{} Doris 2PC 同批次检测到重复 Label ({})，已中止预提交以防合流丢数",
                                FATAL_POLICY_PREFIX,
                                bad_lbl
                            ));
                            break;
                        }
                        precommitted_2pc.push(Precommitted2PcTable { key, events, txns });
                    } else {
                        committed_tables.push(key);
                    }
                }
                Err(err) => {
                    let err_msg = format!("{:#}", err);
                    let non_ignorable = is_non_ignorable_write_error(&err_msg);
                    if !non_ignorable {
                        if let Some(api) = control_plane {
                            let _ = api
                                .report_dirty_record(&DirtyRecordReport {
                                    task_id,
                                    run_id,
                                    fencing_token,
                                    source_db: meta.source_db.clone(),
                                    source_table: meta.source_table.clone(),
                                    reason: err_msg.clone(),
                                    raw_sample: events
                                        .first()
                                        .and_then(|(_, r)| serde_json::to_value(r).ok()),
                                    doris_error_url: None,
                                })
                                .await;
                        }
                    }
                    let effective_policy =
                        effective_batch_write_policy(config.runtime.write_error_policy, &err_msg);
                    match effective_policy {
                        WriteErrorPolicy::Restart => {
                            // Abort all precommitted 2PC txns (BEFORE commit decision) and restore them + failed + remaining untouched tables
                            if !precommitted_2pc.is_empty() {
                                if let RealtimeSinkClient::Doris { loader, .. } = sink {
                                    abort_precommitted_2pc_concurrent(loader, &precommitted_2pc)
                                        .await;
                                }
                                for item in precommitted_2pc.drain(..) {
                                    failed_restore.push((item.key, item.events));
                                }
                            }
                            failed_restore.push((key, events));
                            while let Some((rem_k, rem_evs)) = queue.pop_front() {
                                if !rem_evs.is_empty() {
                                    failed_restore.push((rem_k, rem_evs));
                                }
                            }
                            first_restart_err = Some(err);
                            break;
                        }
                        WriteErrorPolicy::PartialStop => {
                            // Do NOT abort healthy tables' 2PC transactions when isolating one failing table
                            warn!(
                                "PartialStop isolating table {}.{} after write error: {}",
                                meta.source_db, meta.source_table, err_msg
                            );
                            let mut cp = checkpoint.lock().await;
                            let safe_pause_pos = cp
                                .tables
                                .get(&key)
                                .and_then(|t| t.committed_pos.clone())
                                .or_else(|| cp.binlog.clone());
                            if let Some(t) = cp.tables.get_mut(&key) {
                                t.stage = TableStage::PausedError;
                                t.last_error = Some(err_msg);
                                if t.paused_at_pos.is_none() {
                                    t.paused_at_pos = safe_pause_pos;
                                }
                            }
                            if let Some(rs) = row_skip {
                                sync_row_skip_from_checkpoint(rs, &cp);
                            }
                        }
                        WriteErrorPolicy::Ignore => {
                            // Do NOT abort healthy tables' 2PC transactions when ignoring one table's error
                            warn!(
                                "Ignoring write error on {}.{} per policy: {}",
                                meta.source_db, meta.source_table, err_msg
                            );
                            let new_dirty = metrics
                                .dirty_rows
                                .fetch_add(events.len() as u64, Ordering::Relaxed)
                                + events.len() as u64;
                            if config.runtime.max_dirty_rows > 0
                                && new_dirty > config.runtime.max_dirty_rows
                            {
                                if !precommitted_2pc.is_empty() {
                                    if let RealtimeSinkClient::Doris { loader, .. } = sink {
                                        abort_precommitted_2pc_concurrent(loader, &precommitted_2pc)
                                            .await;
                                    }
                                    for item in precommitted_2pc.drain(..) {
                                        failed_restore.push((item.key, item.events));
                                    }
                                }
                                failed_restore.push((key, events));
                                while let Some((rem_k, rem_evs)) = queue.pop_front() {
                                    if !rem_evs.is_empty() {
                                        failed_restore.push((rem_k, rem_evs));
                                    }
                                }
                                first_restart_err = Some(anyhow!(
                                    "{} 实时同步脏数据累计 {} 条，已超过容忍上限 {} 条（表 {}.{}：{}）；请在「运维监控 → 脏数据」排查异常行",
                                    FATAL_POLICY_PREFIX,
                                    new_dirty,
                                    config.runtime.max_dirty_rows,
                                    meta.source_db,
                                    meta.source_table,
                                    err_msg
                                ));
                                break;
                            }
                            committed_tables.push(key);
                        }
                    }
                }
            }
        }

        if first_restart_err.is_none() && !precommitted_2pc.is_empty() {
            if let RealtimeSinkClient::Doris { loader, .. } = sink {
                commit_precommitted_2pc_batch(
                    loader,
                    precommitted_2pc,
                    &drained_pos,
                    advance_checkpoint,
                    inc_parallelism,
                    buffers,
                    row_skip,
                    checkpoint,
                    persist_lock,
                    wal,
                    control_plane,
                    &mut committed_tables,
                    &mut failed_restore,
                    &mut first_restart_err,
                )
                .await?;
            }
        }
    }

    if let Some(err) = first_restart_err {
        let rem_rows = {
            let mut b = buffers.lock().await;
            b.restore_failed(failed_restore, drained_pos, oldest_read_ts_ms);
            b.total_rows
        };
        let eff_cap = adv
            .max_queue_size
            .map(|q| adv.sink_max_rows.min(q))
            .unwrap_or(adv.sink_max_rows)
            .max(1);
        let failed_bp_x10 = ((rem_rows as u64).saturating_mul(1000) / (eff_cap as u64)).min(1000);
        bp_guard.set_failed_backlog_pct_x10(failed_bp_x10);
        return Err(err);
    }

    if advance_checkpoint {
        if let Some(ref dpos) = drained_pos {
            if !committed_tables.is_empty() {
                let mut cp = checkpoint.lock().await;
                for tk in &committed_tables {
                    if let Some(t) = cp.tables.get_mut(tk) {
                        if t.stage == TableStage::Streaming {
                            t.committed_pos = Some(dpos.clone());
                        }
                    }
                }
                if let Some(rs) = row_skip {
                    sync_row_skip_from_checkpoint(rs, &cp);
                }
            }
        }
    }

    drop(bp_guard);
    Ok(FlushOutcome {
        committed_pos: if advance_checkpoint { drained_pos } else { None },
        oldest_read_ts_ms,
        had_data: true,
    })
}

/// Concurrently aborts all precommitted Doris 2PC transactions before any commit decision,
/// returning any transactions whose abort failed transiently so callers can record them into
/// `pending_2pc_abort_txns` (strictly abort-only on recovery).
pub(super) async fn abort_precommitted_2pc_concurrent(
    loader: &DorisStreamLoader,
    precommitted: &[Precommitted2PcTable],
) -> Vec<(String, String, i64, String)> {
    let sem = Arc::new(Semaphore::new(8));
    let mut handles = Vec::new();
    for item in precommitted {
        for (db, tbl, tid, lbl) in &item.txns {
            if let Ok(permit) = sem.clone().acquire_owned().await {
                let loader_c = loader.clone();
                let db_c = db.clone();
                let tbl_c = tbl.clone();
                let tid_c = *tid;
                let lbl_c = lbl.clone();
                handles.push(tokio::spawn(async move {
                    let _permit = permit;
                    let res =
                        finish_doris_2pc_abort_one_checked(&loader_c, &db_c, &tbl_c, tid_c, &lbl_c)
                            .await;
                    (db_c, tbl_c, tid_c, lbl_c, res)
                }));
            }
        }
    }
    let mut failed_aborts = Vec::new();
    for h in handles {
        if let Ok((db, tbl, tid, lbl, Err(e))) = h.await {
            warn!(
                "Failed to abort precommitted Doris 2PC txn_id={} (db={}, table={}, label={}): {}",
                tid, db, tbl, lbl, e
            );
            failed_aborts.push((db, tbl, tid, lbl));
        }
    }
    failed_aborts
}

/// Durably persists `pending_2pc_txns` (local WAL + strict remote control-plane sync) BEFORE
/// calling Doris commit, commits all precommitted transactions concurrently (2 persists total
/// instead of N+1), and safely aborts + rewrites local WAL if the pre-commit persist fails.
#[allow(clippy::too_many_arguments)]
pub(super) async fn commit_precommitted_2pc_batch(
    loader: &DorisStreamLoader,
    mut precommitted_2pc: Vec<Precommitted2PcTable>,
    drained_pos: &Option<BinlogPosition>,
    advance_checkpoint: bool,
    inc_parallelism: usize,
    buffers: &SharedBuffers,
    row_skip: Option<&SharedRowSkip>,
    checkpoint: &Arc<Mutex<CheckpointState>>,
    persist_lock: &Arc<Mutex<()>>,
    wal: &LocalCheckpointStore,
    control_plane: Option<&ControlPlaneClient>,
    committed_tables: &mut Vec<String>,
    failed_restore: &mut Vec<(String, Vec<(DmlOp, RowRecord)>)>,
    first_restart_err: &mut Option<anyhow::Error>,
) -> Result<()> {
    let wal_txns: Vec<Pending2PcTxn> = precommitted_2pc
        .iter()
        .flat_map(|item| {
            let sk = item.key.clone();
            item.txns.iter().map(move |(db, tbl, tid, lbl)| Pending2PcTxn {
                target_db: db.clone(),
                target_table: tbl.clone(),
                txn_id: *tid,
                label: lbl.clone(),
                source_key: Some(sk.clone()),
                ..Default::default()
            })
        })
        .collect();
    {
        let mut cp = checkpoint.lock().await;
        for w in &wal_txns {
            if !cp.pending_2pc_txns.iter().any(|p| {
                p.target_db == w.target_db && p.txn_id == w.txn_id && p.label == w.label
            }) {
                cp.pending_2pc_txns.push(w.clone());
            }
        }
        cp.pending_2pc_target_pos = if advance_checkpoint {
            drained_pos.clone()
        } else {
            None
        };
        cp.pending_2pc_committed_any = false;
        cp.pending_2pc_committed_keys.clear();
    }
    // Fail-closed BEFORE commit decision: require BOTH local WAL fsync and remote control-plane sync
    // so cross-node failover never loses the committed 2PC txn list. On failure, abort all precommitted
    // txns cleanly, rewrite local WAL with aborted txns removed, and restore buffered rows.
    if let Err(persist_err) =
        persist_checkpoint_strict(checkpoint, persist_lock, wal, control_plane).await
    {
        let failed_aborts = abort_precommitted_2pc_concurrent(loader, &precommitted_2pc).await;
        let cp_cleared = {
            let mut cp = checkpoint.lock().await;
            for w in &wal_txns {
                // ALWAYS remove every pre-commit-aborted txn from `pending_2pc_txns` (commit WAL)
                // so restarts can NEVER commit a transaction that was decided to ABORT.
                if let Some(idx) = cp.pending_2pc_txns.iter().position(|p| {
                    p.target_db == w.target_db && p.txn_id == w.txn_id && p.label == w.label
                }) {
                    cp.pending_2pc_txns.remove(idx);
                }
                let abort_failed = failed_aborts.iter().any(|(db, _, tid, lbl)| {
                    db == &w.target_db && *tid == w.txn_id && lbl == &w.label
                });
                if abort_failed
                    && !cp.pending_2pc_abort_txns.iter().any(|p| {
                        p.target_db == w.target_db && p.txn_id == w.txn_id && p.label == w.label
                    })
                {
                    cp.pending_2pc_abort_txns.push(w.clone());
                }
            }
            cp.pending_2pc_target_pos = None;
            cp.pending_2pc_committed_keys.clear();
            if cp.pending_2pc_txns.is_empty() {
                cp.pending_2pc_committed_any = false;
            }
            cp.updated_at = Utc::now();
            Arc::new(cp.clone())
        };
        if !failed_aborts.is_empty() {
            warn!(
                "{} precommitted Doris 2PC txn(s) failed to abort after strict persist failure; moved to pending_2pc_abort_txns for explicit abort-only recovery",
                failed_aborts.len()
            );
        }
        // Rewrite local WAL immediately so restarts NEVER attempt to COMMIT already-ABORTED txns.
        {
            let _pguard = persist_lock.lock().await;
            let wal_clone = wal.clone();
            let cp_disk = Arc::clone(&cp_cleared);
            match tokio::task::spawn_blocking(move || wal_clone.save(&cp_disk)).await {
                Ok(Ok(())) => {}
                Ok(Err(e)) => {
                    warn!(
                        "Failed to rewrite local WAL after aborting precommitted 2PC batch: {:#}",
                        e
                    );
                }
                Err(je) => {
                    warn!("Local WAL rewrite task panicked after 2PC abort: {}", je);
                }
            }
        }
        for item in precommitted_2pc.drain(..) {
            failed_restore.push((item.key, item.events));
        }
        if first_restart_err.is_none() {
            *first_restart_err = Some(persist_err);
        }
        return Ok(());
    }

    // Commit decision has been durably recorded: NEVER abort remaining transactions!
    // Commit all 2PC transactions concurrently (bounded by semaphore) and persist ONCE on completion.
    let commit_conc = inc_parallelism.clamp(4, 16);
    let sem = Arc::new(Semaphore::new(commit_conc));
    let mut commit_handles = Vec::new();
    let table_keys: Vec<String> = precommitted_2pc.iter().map(|i| i.key.clone()).collect();
    for item in precommitted_2pc {
        for (db, tbl, tid, lbl) in item.txns {
            let permit = sem.clone().acquire_owned().await?;
            let loader_c = loader.clone();
            let deadline = control_plane.map(|api| api.lease_remaining_secs().max(1));
            commit_handles.push(tokio::spawn(async move {
                let _permit = permit;
                let res =
                    finish_doris_2pc_commit_one(&loader_c, &db, &tbl, tid, &lbl, deadline).await;
                (db, tid, lbl, res)
            }));
        }
    }

    let mut first_commit_err: Option<anyhow::Error> = None;
    let mut succeeded_txns: Vec<(String, i64, String)> = Vec::new();
    for h in commit_handles {
        let (db, tid, lbl, res) = h.await.context("2PC commit task panicked")?;
        match res {
            Ok(()) => succeeded_txns.push((db, tid, lbl)),
            Err(e) => {
                if first_commit_err.is_none() {
                    first_commit_err = Some(e);
                }
            }
        }
    }

    if let Some(err) = first_commit_err {
        if !succeeded_txns.is_empty() {
            let mut cp = checkpoint.lock().await;
            cp.pending_2pc_committed_any = true;
            for (db, tid, lbl) in succeeded_txns {
                if let Some(entry) = cp
                    .pending_2pc_txns
                    .iter_mut()
                    .find(|p| p.target_db == db && p.txn_id == tid && p.label == lbl)
                {
                    // ENG-07: Retain committed entry as sentinel (`txn_id = -1`, `label = ""`)
                    // so its `source_key` survives until recovery completes the remaining slices.
                    entry.txn_id = -1;
                    entry.label.clear();
                }
            }
        }
        if let Err(pe) =
            persist_checkpoint_strict(checkpoint, persist_lock, wal, control_plane).await
        {
            return Err(anyhow!(
                "Doris 2PC partial commit failed ({}) AND strict checkpoint persist failed ({})",
                err,
                pe
            ));
        }
        return Err(err);
    }

    committed_tables.extend(table_keys);
    // All 2PC transactions committed cleanly: clear WAL pending list & promote offset + per-table committed_pos atomically
    {
        let active_wms = buffers.lock().await.active_low_watermarks.clone();
        let mut cp = checkpoint.lock().await;
        cp.pending_2pc_txns.clear();
        cp.pending_2pc_target_pos = None;
        cp.pending_2pc_committed_any = false;
        if advance_checkpoint {
            if let Some(ref dpos) = drained_pos {
                let safe_wms = merge_snapshot_low_watermarks(&cp, &active_wms);
                cp.binlog = Some(compute_safe_global_binlog_pos(dpos, &safe_wms));
                for tk in committed_tables.iter() {
                    if let Some(t) = cp.tables.get_mut(tk) {
                        if t.stage == TableStage::Streaming {
                            t.committed_pos = Some(dpos.clone());
                        }
                    }
                }
            }
            if let Some(rs) = row_skip {
                sync_row_skip_from_checkpoint(rs, &cp);
            }
        }
    }
    persist_checkpoint_locked(checkpoint, persist_lock, wal, control_plane).await?;
    Ok(())
}

/// Splits a batch of `DorisBatchRowRef`s into contiguous `(start, end, is_partial)` slices.
/// Full-column Insert / Update / Delete rows all share one `is_partial = false` Stream Load
/// (each row carries its own `__DORIS_DELETE_SIGN__`), while partial-column Update/Delete rows on
/// Doris Unique MoW tables are isolated into `is_partial = true` slices with identical column lists.
pub(super) fn plan_doris_stream_load_slices(
    rows: &[DorisBatchRowRef<'_>],
    target_is_mow: bool,
    target_col_cnt: usize,
) -> Vec<(usize, usize, bool)> {
    let row_is_partial = |r: &DorisBatchRowRef<'_>| -> bool {
        target_is_mow && r.op != DmlOp::Insert && r.columns.len() < target_col_cnt
    };
    let mut slices = Vec::new();
    let mut start = 0usize;
    while start < rows.len() {
        let start_partial = row_is_partial(&rows[start]);
        let mut end = start + 1;
        while end < rows.len()
            && rows[end].columns == rows[start].columns
            && row_is_partial(&rows[end]) == start_partial
        {
            end += 1;
        }
        slices.push((start, end, start_partial));
        start = end;
    }
    slices
}

pub(super) fn compute_expected_unique_mor_cols(
    meta: &TableRuntimeMeta,
    column_not_match_policy: ColumnNotMatchPolicy,
) -> usize {
    let excl: &[String] = meta
        .override_cfg
        .as_ref()
        .map(|o| o.excluded_columns.as_slice())
        .unwrap_or(&[]);
    let ignore_missing = column_not_match_policy == ColumnNotMatchPolicy::Ignore
        && !meta.target_schema.columns.is_empty();
    let target_has_col = |name: &str| {
        meta.target_schema.column(name).is_some()
            || meta
                .target_schema
                .columns
                .iter()
                .any(|tc| tc.name.eq_ignore_ascii_case(name))
    };
    if !meta.effective_field_mappings.is_empty() {
        meta.effective_field_mappings
            .iter()
            .filter(|m| {
                !m.source_column.as_deref().is_some_and(|sc| {
                    excl.iter().any(|ex| ex.eq_ignore_ascii_case(sc))
                })
            })
            .filter(|m| !ignore_missing || target_has_col(&m.target_column))
            .count()
    } else {
        meta.source_schema
            .columns
            .iter()
            .filter(|c| !c.is_virtual_generated)
            .filter(|c| !excl.iter().any(|ex| ex.eq_ignore_ascii_case(&c.name)))
            .filter(|c| !ignore_missing || target_has_col(&c.name))
            .count()
    }
}

pub(super) fn should_abort_doris_filtered_rows(
    policy: WriteErrorPolicy,
    max_dirty_rows: u64,
    new_dirty: u64,
) -> (bool, bool) {
    if max_dirty_rows > 0 && new_dirty > max_dirty_rows {
        return (true, true);
    }
    if max_dirty_rows == 0 && policy != WriteErrorPolicy::Ignore {
        // Zero-tolerance: PartialStop isolates just this table (non-fatal), Restart fails fast fatally.
        let is_fatal = policy != WriteErrorPolicy::PartialStop;
        return (true, is_fatal);
    }
    (false, false)
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn write_events_to_target(
    task_id: i64,
    run_id: i64,
    fencing_token: i64,
    sink: &RealtimeSinkClient,
    meta: &TableRuntimeMeta,
    events: &[(DmlOp, RowRecord)],
    config: &RealtimeTaskConfig,
    metrics: &Arc<SharedMetrics>,
    control_plane: Option<&ControlPlaneClient>,
    use_2pc: bool,
    deterministic_pos: Option<&BinlogPosition>,
) -> Result<Vec<(i64, String)>> {
    write_events_to_target_inner(
        task_id,
        run_id,
        fencing_token,
        sink,
        meta,
        events,
        config,
        metrics,
        control_plane,
        use_2pc,
        deterministic_pos,
        None,
        None,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn write_events_to_target_with_chunk(
    task_id: i64,
    run_id: i64,
    fencing_token: i64,
    sink: &RealtimeSinkClient,
    meta: &TableRuntimeMeta,
    events: &[(DmlOp, RowRecord)],
    config: &RealtimeTaskConfig,
    metrics: &Arc<SharedMetrics>,
    control_plane: Option<&ControlPlaneClient>,
    use_2pc: bool,
    deterministic_pos: Option<&BinlogPosition>,
    tx_chunk_seq: Option<u32>,
) -> Result<Vec<(i64, String)>> {
    write_events_to_target_inner(
        task_id,
        run_id,
        fencing_token,
        sink,
        meta,
        events,
        config,
        metrics,
        control_plane,
        use_2pc,
        deterministic_pos,
        None,
        tx_chunk_seq,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn write_events_to_target_ex(
    task_id: i64,
    run_id: i64,
    fencing_token: i64,
    sink: &RealtimeSinkClient,
    meta: &TableRuntimeMeta,
    events: &[(DmlOp, RowRecord)],
    config: &RealtimeTaskConfig,
    metrics: &Arc<SharedMetrics>,
    control_plane: Option<&ControlPlaneClient>,
    use_2pc: bool,
    deterministic_pos: Option<&BinlogPosition>,
    snapshot_chunk_id: Option<u64>,
) -> Result<Vec<(i64, String)>> {
    write_events_to_target_inner(
        task_id,
        run_id,
        fencing_token,
        sink,
        meta,
        events,
        config,
        metrics,
        control_plane,
        use_2pc,
        deterministic_pos,
        snapshot_chunk_id,
        None,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn write_events_to_target_inner(
    task_id: i64,
    run_id: i64,
    fencing_token: i64,
    sink: &RealtimeSinkClient,
    meta: &TableRuntimeMeta,
    events: &[(DmlOp, RowRecord)],
    config: &RealtimeTaskConfig,
    metrics: &Arc<SharedMetrics>,
    control_plane: Option<&ControlPlaneClient>,
    use_2pc: bool,
    deterministic_pos: Option<&BinlogPosition>,
    snapshot_chunk_id: Option<u64>,
    tx_chunk_seq: Option<u32>,
) -> Result<Vec<(i64, String)>> {
    if events.is_empty() {
        return Ok(Vec::new());
    }
    // Enforce local lease deadline before committing any rows to target (P0-6)
    ensure_lease_valid(control_plane)?;

    if let Some(limiter) = &metrics.rate_limiter {
        let approx_bytes: usize = events.iter().map(|(_, r)| estimate_row_bytes(r)).sum();
        if let Some(srx) = &metrics.stop_rx {
            let mut srx_c = srx.clone();
            let _ = limiter
                .acquire_cancellable(events.len(), approx_bytes, &mut srx_c)
                .await;
        } else {
            limiter.acquire(events.len(), approx_bytes).await;
        }
    }

    // When `column_not_match_policy == Ignore`, prune any source columns absent from target schema
    // so target writes never fail due to extra unmapped source columns.
    let pruned_events_owned: Option<Vec<(DmlOp, RowRecord)>> = if config
        .runtime
        .column_not_match_policy
        == ColumnNotMatchPolicy::Ignore
        && !meta.target_schema.columns.is_empty()
    {
        let mut needs_prune = false;
        'outer: for (_, r) in events {
            for col in &r.columns {
                if !col.eq_ignore_ascii_case("__DORIS_DELETE_SIGN__")
                    && meta.target_schema.column(col).is_none()
                {
                    needs_prune = true;
                    break 'outer;
                }
            }
        }
        if needs_prune {
            Some(
                events
                    .iter()
                    .map(|(op, r)| {
                        let mut cols = Vec::with_capacity(r.columns.len());
                        let mut vals = Vec::with_capacity(r.values.len());
                        for (c, v) in r.columns.iter().zip(r.values.iter()) {
                            if c.eq_ignore_ascii_case("__DORIS_DELETE_SIGN__")
                                || meta.target_schema.column(c).is_some()
                            {
                                cols.push(c.clone());
                                vals.push(v.clone());
                            }
                        }
                        (*op, RowRecord { columns: cols, values: vals })
                    })
                    .collect(),
            )
        } else {
            None
        }
    } else {
        None
    };
    let events: &[(DmlOp, RowRecord)] = pruned_events_owned.as_deref().unwrap_or(events);

    match sink {
        RealtimeSinkClient::Doris { loader, .. } => {
            // WeData rule: if target Doris table is DUPLICATE, automatically downgrade upsert -> append
            let effective_mode = if !meta.target_is_unique && config.target.write_mode == WriteMode::Upsert {
                WriteMode::Append
            } else {
                config.target.write_mode
            };
            let doris_rows: Vec<DorisBatchRowRef<'_>> = events
                .iter()
                .filter(|(op, _)| effective_mode == WriteMode::Upsert || *op != DmlOp::Delete)
                .map(|(op, row)| DorisBatchRowRef {
                    columns: &row.columns,
                    values: &row.values,
                    op: *op,
                })
                .collect();
            if doris_rows.is_empty() {
                return Ok(Vec::new());
            }

            let expected_full_cols =
                compute_expected_unique_mor_cols(meta, config.runtime.column_not_match_policy);
            if meta.target_schema.table_model.as_deref() == Some("UNIQUE_MOR")
                && effective_mode == WriteMode::Upsert
                && doris_rows.iter().any(|r| {
                    r.op == DmlOp::Update
                        && count_business_columns_excluding_sys_meta(
                            r.columns,
                            &config.target.system_metadata,
                            config.target.case_strategy,
                        ) < expected_full_cols
                })
            {
                return Err(anyhow!(
                    "{} 目标 Doris 表 {}.{} 为 UNIQUE_MOR (Merge-on-Read) 模型，不支持 binlog_row_image=MINIMAL/部分列更新（会用 NULL/默认值覆盖未变更列），请改为 MoW 模型或将源库 binlog_row_image 设为 FULL",
                    FATAL_POLICY_PREFIX,
                    meta.target_db,
                    meta.target_table
                ));
            }

            // Split contiguous groups ONLY when column list or `partial_columns` requirement changes.
            // Full-column Insert / Update / Delete rows on Doris Unique tables share the exact same
            // `partial_columns=false` Stream Load batch (each row carries its own `__DORIS_DELETE_SIGN__`),
            // avoiding shattering interleaved Insert/Update workloads into 2-row micro-loads.
            let target_is_mow = meta.target_schema.is_doris_unique_mow();
            let target_col_cnt = meta.target_schema.columns.len();
            let slices = plan_doris_stream_load_slices(&doris_rows, target_is_mow, target_col_cnt);
            let mut txn_ids: Vec<(i64, String)> = Vec::new();
            for (slice_idx, (start, end, is_partial)) in slices.into_iter().enumerate() {
                let slice = &doris_rows[start..end];
                let label = if use_2pc {
                    if let Some(chunk_id) = snapshot_chunk_id {
                        let seq = metrics.label_seq.fetch_add(1, Ordering::Relaxed);
                        format!(
                            "xsync_snap2pc_{}_{}_{}_{}_{}",
                            task_id, fencing_token, metrics.boot_id, chunk_id, seq
                        )
                    } else {
                        if deterministic_pos.is_none() {
                            return Err(anyhow!(
                                "{} Exactly-Once (2PC) 批次缺少确定性源位点 (drained_pos=None)，拒绝退化为随机标签写入以防重复",
                                FATAL_POLICY_PREFIX
                            ));
                        }
                        // Deterministic crash-stable label across restarts for Doris Label idempotency (P0-5 / CORE-P0-6)
                        deterministic_eo_label_with_chunk(
                            task_id,
                            config.source.data_source_id,
                            &meta.source_db,
                            &meta.source_table,
                            &meta.target_db,
                            &meta.target_table,
                            deterministic_pos,
                            slice_idx,
                            tx_chunk_seq,
                        )
                    }
                } else {
                    let seq = metrics.label_seq.fetch_add(1, Ordering::Relaxed);
                    format!(
                        "xsync_rt_{}_{}_{}_{}",
                        task_id, fencing_token, metrics.boot_id, seq
                    )
                };

                let special_exprs = build_doris_special_column_exprs(&meta.target_schema);
                let lease_deadline = control_plane.map(|api| api.lease_remaining_secs().max(1));
                let outcome = match loader
                    .load_batch_refs_with_schema_options_and_deadline(
                        &meta.target_db,
                        &meta.target_table,
                        &label,
                        slice,
                        effective_mode,
                        meta.target_is_unique,
                        use_2pc,
                        is_partial,
                        if special_exprs.is_empty() {
                            None
                        } else {
                            Some(&special_exprs)
                        },
                        lease_deadline,
                    )
                    .await
                {
                    Ok(o) => o,
                    Err(e) => {
                        if use_2pc && !txn_ids.is_empty() {
                            for (tid, lbl) in &txn_ids {
                                finish_doris_2pc_abort_one(
                                    loader,
                                    &meta.target_db,
                                    &meta.target_table,
                                    *tid,
                                    lbl,
                                )
                                    .await;
                            }
                        }
                        return Err(e);
                    }
                };
                metrics
                    .rows_written
                    .fetch_add(outcome.response.number_loaded_rows, Ordering::Relaxed);
                metrics
                    .bytes_written
                    .fetch_add(outcome.bytes_sent, Ordering::Relaxed);
                let current_slice_2pc = if use_2pc {
                    let existing = outcome
                        .response
                        .existing_job_status
                        .as_deref()
                        .unwrap_or("")
                        .to_ascii_uppercase();
                    let already_committed = outcome
                        .response
                        .status
                        .eq_ignore_ascii_case("Label Already Exists")
                        && matches!(existing.as_str(), "FINISHED" | "VISIBLE" | "COMMITTED");
                    if !already_committed {
                        let actual_label = if outcome.response.label.trim().is_empty() {
                            label
                        } else {
                            outcome.response.label.clone()
                        };
                        Some((outcome.response.txn_id, actual_label))
                    } else {
                        None
                    }
                } else {
                    None
                };
                if outcome.response.number_filtered_rows > 0 {
                    let new_dirty = metrics
                        .dirty_rows
                        .fetch_add(outcome.response.number_filtered_rows, Ordering::Relaxed)
                        + outcome.response.number_filtered_rows;
                    let reason_text = outcome
                        .error_detail
                        .unwrap_or_else(|| "Doris Stream Load filtered rows".to_string());
                    if let Some(api) = control_plane {
                        let _ = api
                            .report_dirty_record(&DirtyRecordReport {
                                task_id,
                                run_id,
                                fencing_token,
                                source_db: meta.source_db.clone(),
                                source_table: meta.source_table.clone(),
                                reason: reason_text.clone(),
                                raw_sample: None,
                                doris_error_url: outcome.response.error_url,
                            })
                            .await;
                    }
                    let (should_abort, is_fatal_limit) = should_abort_doris_filtered_rows(
                        config.runtime.write_error_policy,
                        config.runtime.max_dirty_rows,
                        new_dirty,
                    );
                    if should_abort {
                        // ENG-11: Abort current slice's precommitted 2PC txn AND all prior
                        // precommitted slices in `txn_ids` before returning Err so no dangling
                        // precommitted transactions leak in Doris.
                        if use_2pc {
                            if let Some((cur_tid, ref cur_lbl)) = current_slice_2pc {
                                finish_doris_2pc_abort_one(
                                    loader,
                                    &meta.target_db,
                                    &meta.target_table,
                                    cur_tid,
                                    cur_lbl,
                                )
                                .await;
                            }
                            for (tid, lbl) in &txn_ids {
                                finish_doris_2pc_abort_one(
                                    loader,
                                    &meta.target_db,
                                    &meta.target_table,
                                    *tid,
                                    lbl,
                                )
                                .await;
                            }
                        }
                        if is_fatal_limit {
                            return Err(anyhow!(
                                "{} 实时同步脏数据累计 {} 条，已超过容忍上限 {} 条（Doris 过滤表 {}.{}：{}）；请在「运维监控 → 脏数据」排查异常行",
                                FATAL_POLICY_PREFIX,
                                new_dirty,
                                config.runtime.max_dirty_rows,
                                meta.source_db,
                                meta.source_table,
                                reason_text
                            ));
                        }
                        return Err(anyhow!(
                            "Doris Stream Load 过滤脏数据（累计 {} 条，容忍上限 0 条，表 {}.{}）：{}",
                            new_dirty,
                            meta.source_db,
                            meta.source_table,
                            reason_text
                        ));
                    }
                }
                if let Some(pair) = current_slice_2pc {
                    txn_ids.push(pair);
                }
            }
            Ok(txn_ids)
        }
        RealtimeSinkClient::Mysql(mc) => {
            let approx_bytes: u64 = events
                .iter()
                .map(|(_, r)| estimate_row_bytes(r) as u64)
                .sum();
            let isolate = config.runtime.write_error_policy == WriteErrorPolicy::Ignore
                || config.runtime.max_dirty_rows > 0;
            let lease_deadline = control_plane.map(|api| api.lease_remaining_secs().max(1));
            let rep = write_mysql_batch_with_schema_and_deadline(
                mc,
                &meta.target_db,
                &meta.target_table,
                &meta.target_schema.primary_keys,
                events,
                config.target.write_mode,
                isolate,
                Some(&meta.target_schema),
                lease_deadline,
            )
            .await?;
            metrics
                .rows_written
                .fetch_add(rep.written_rows, Ordering::Relaxed);
            metrics
                .bytes_written
                .fetch_add(approx_bytes, Ordering::Relaxed);
            let mysql_dirty_cnt = rep.dirty_rows.len() as u64;
            let new_dirty = metrics
                .dirty_rows
                .fetch_add(mysql_dirty_cnt, Ordering::Relaxed)
                + mysql_dirty_cnt;
            if !rep.dirty_rows.is_empty() {
                if let Some(api) = control_plane {
                    for dr in rep.dirty_rows.iter().take(5) {
                        let _ = api
                            .report_dirty_record(&DirtyRecordReport {
                                task_id,
                                run_id,
                                fencing_token,
                                source_db: meta.source_db.clone(),
                                source_table: meta.source_table.clone(),
                                reason: dr.error.clone(),
                                raw_sample: serde_json::to_value(&dr.row).ok(),
                                doris_error_url: None,
                            })
                            .await;
                    }
                }
                if config.runtime.max_dirty_rows > 0 && new_dirty > config.runtime.max_dirty_rows {
                    return Err(anyhow!(
                        "{} 实时同步脏数据累计 {} 条，已超过容忍上限 {} 条（MySQL 写入表 {}.{}：{}）；请在「运维监控 → 脏数据」排查异常行",
                        FATAL_POLICY_PREFIX,
                        new_dirty,
                        config.runtime.max_dirty_rows,
                        meta.source_db,
                        meta.source_table,
                        rep.dirty_rows[0].error
                    ));
                }
            }
            Ok(Vec::new())
        }
        RealtimeSinkClient::Generic { sink: gs, .. } => {
            let approx_bytes: u64 = events
                .iter()
                .map(|(_, r)| estimate_row_bytes(r) as u64)
                .sum();
            let isolate = config.runtime.write_error_policy == WriteErrorPolicy::Ignore
                || config.runtime.max_dirty_rows > 0;
            let res = rustcdc_protocol::ResourceId::new(&meta.target_db, &meta.target_table);
            let outcome = gs
                .write_batch(
                    &res,
                    events,
                    config.target.write_mode,
                    Some(&meta.target_schema),
                    isolate,
                )
                .await?;
            metrics
                .rows_written
                .fetch_add(outcome.written_rows, Ordering::Relaxed);
            let eff_bytes = if outcome.bytes_written > 0 {
                outcome.bytes_written
            } else {
                approx_bytes
            };
            metrics
                .bytes_written
                .fetch_add(eff_bytes, Ordering::Relaxed);
            if !outcome.dirty_rows.is_empty() {
                let gen_dirty_cnt = outcome.dirty_rows.len() as u64;
                let new_dirty = metrics
                    .dirty_rows
                    .fetch_add(gen_dirty_cnt, Ordering::Relaxed)
                    + gen_dirty_cnt;
                if let Some(api) = control_plane {
                    for (row, err) in outcome.dirty_rows.iter().take(5) {
                        let _ = api
                            .report_dirty_record(&DirtyRecordReport {
                                task_id,
                                run_id,
                                fencing_token,
                                source_db: meta.source_db.clone(),
                                source_table: meta.source_table.clone(),
                                reason: err.clone(),
                                raw_sample: serde_json::to_value(row).ok(),
                                doris_error_url: outcome.extra_error_url.clone(),
                            })
                            .await;
                    }
                }
                if config.runtime.max_dirty_rows > 0 && new_dirty > config.runtime.max_dirty_rows {
                    return Err(anyhow!(
                        "{} 实时同步脏数据累计 {} 条，已超过容忍上限 {} 条（目标写入表 {}.{}：{}）；请在「运维监控 → 脏数据」排查异常行",
                        FATAL_POLICY_PREFIX,
                        new_dirty,
                        config.runtime.max_dirty_rows,
                        meta.source_db,
                        meta.source_table,
                        outcome.dirty_rows[0].1
                    ));
                }
            }
            Ok(Vec::new())
        }
    }
}

/// Counts non-metadata business columns in a prepared target row so injected `system_metadata`
/// columns (`processing_time_wedata_di`, `__op_type__`, `__event_time__`, `__src_db__`,
/// `__src_table__`, `__src_ds_id__`) NEVER mask missing business columns on Doris `UNIQUE_MOR`
/// partial-update safety checks (ENG-11).
pub(super) fn count_business_columns_excluding_sys_meta(
    columns: &[String],
    sys_meta: &rustcdc_protocol::SystemMetadataConfig,
    case_strategy: CaseStrategy,
) -> usize {
    if !sys_meta.enabled {
        return columns.len();
    }
    let mut injected: HashSet<String> = HashSet::new();
    if sys_meta.include_processing_time {
        let col = if sys_meta.processing_time_column.trim().is_empty() {
            "processing_time_wedata_di"
        } else {
            sys_meta.processing_time_column.trim()
        };
        injected.insert(apply_case(col, case_strategy).to_ascii_lowercase());
    }
    if sys_meta.include_op_type {
        injected.insert(apply_case("__op_type__", case_strategy).to_ascii_lowercase());
    }
    if sys_meta.include_event_time {
        injected.insert(apply_case("__event_time__", case_strategy).to_ascii_lowercase());
    }
    if sys_meta.include_source_db {
        injected.insert(apply_case("__src_db__", case_strategy).to_ascii_lowercase());
    }
    if sys_meta.include_source_table {
        injected.insert(apply_case("__src_table__", case_strategy).to_ascii_lowercase());
    }
    if sys_meta.include_source_ds_id {
        injected.insert(apply_case("__src_ds_id__", case_strategy).to_ascii_lowercase());
    }
    columns
        .iter()
        .filter(|c| !injected.contains(&c.to_ascii_lowercase()))
        .count()
}

