use super::*;

pub(super) fn table_schema_to_saved_cols(schema: &TableSchema) -> (Vec<SavedColumnSchema>, Vec<String>) {
    let cols = schema
        .columns
        .iter()
        .map(|c| SavedColumnSchema {
            name: c.name.clone(),
            data_type: c.data_type.clone(),
            column_type: c.raw_column_type.clone(),
            nullable: c.nullable,
            default_value: c.default_value.clone(),
            is_primary_key: c.is_primary_key,
            pk_ordinal: c.pk_ordinal.unwrap_or(0),
            auto_increment: c.auto_increment,
            comment: c.comment.clone(),
            char_max_len: c.char_max_len,
            numeric_precision: c.numeric_precision,
            numeric_scale: c.numeric_scale,
            datetime_precision: c.datetime_precision,
            is_unsigned: c.is_unsigned,
            is_generated: c.is_generated,
            is_virtual_generated: c.is_virtual_generated,
        })
        .collect();
    (cols, schema.primary_keys.clone())
}

pub(super) fn saved_cols_to_table_schema(
    db: &str,
    table: &str,
    saved: &[SavedColumnSchema],
    pks: &[String],
) -> TableSchema {
    let columns = saved
        .iter()
        .map(|s| ColumnSchema {
            name: s.name.clone(),
            raw_column_type: s.column_type.clone(),
            data_type: s.data_type.clone(),
            char_max_len: s.char_max_len,
            numeric_precision: s.numeric_precision,
            numeric_scale: s.numeric_scale,
            datetime_precision: s.datetime_precision,
            is_unsigned: s.is_unsigned,
            nullable: s.nullable,
            default_value: s.default_value.clone(),
            default_is_expr: false,
            comment: s.comment.clone(),
            is_primary_key: s.is_primary_key,
            is_doris_key: false,
            pk_ordinal: if s.pk_ordinal > 0 {
                Some(s.pk_ordinal)
            } else {
                None
            },
            auto_increment: s.auto_increment,
            is_generated: s.is_generated,
            is_virtual_generated: s.is_virtual_generated,
            is_identity: false,
            identity_always: false,
        })
        .collect();
    // Legacy checkpoints created before `source_primary_keys` existed still carry per-column
    // `is_primary_key` / `pk_ordinal` markers; backfill `primary_keys` so intra-chunk PK pagination
    // and downstream key matching never degrade to PK-less fallbacks on restart.
    let primary_keys: Vec<String> = if !pks.is_empty() {
        pks.to_vec()
    } else {
        let mut derived: Vec<(u32, usize, String)> = saved
            .iter()
            .enumerate()
            .filter(|(_, s)| s.is_primary_key)
            .map(|(idx, s)| {
                (
                    if s.pk_ordinal > 0 {
                        s.pk_ordinal
                    } else {
                        u32::MAX
                    },
                    idx,
                    s.name.clone(),
                )
            })
            .collect();
        derived.sort_by_key(|(ord, idx, _)| (*ord, *idx));
        derived.into_iter().map(|(_, _, name)| name).collect()
    };
    TableSchema {
        database: db.to_string(),
        table: table.to_string(),
        columns,
        primary_keys,
        unique_keys: vec![],
        comment: None,
        table_model: None,
    }
}

/// Enforces worker-side lease self-fencing BEFORE any target write when connected to a control plane (P0-6).
pub(super) fn ensure_lease_valid(control_plane: Option<&ControlPlaneClient>) -> Result<()> {
    if let Some(api) = control_plane {
        if api.is_lease_expired() {
            return Err(anyhow!(
                "FENCING_CONFLICT [LOCAL_LEASE_EXPIRED]: 控制面连接失联已超本地租约截止时间 (lease_ttl={}s)，主动停止写入以防双机脑裂",
                api.lease_ttl_secs()
            ));
        }
    }
    Ok(())
}


pub(super) fn is_doris_2pc_already_committed_error(msg: &str) -> bool {
    let lower = msg.to_ascii_lowercase();
    if lower.contains("not visible") || lower.contains("become visible") {
        return false;
    }
    lower.contains("already committed")
        || lower.contains("is committed")
        || lower.contains("already visible")
        || lower.contains("is visible")
        || lower.contains("already finished")
}

pub(super) async fn finish_doris_2pc_commit_one(
    loader: &DorisStreamLoader,
    target_db: &str,
    target_table: &str,
    txn_id: i64,
    label: &str,
    lease_deadline_secs: Option<u64>,
) -> Result<()> {
    let fut = async {
        if txn_id > 0 {
            loader.finish_2pc(target_db, txn_id, true).await
        } else if !label.trim().is_empty() {
            if !target_table.trim().is_empty() {
                loader
                    .finish_2pc_by_label_for_table(target_db, target_table, label, true)
                    .await
            } else {
                loader.finish_2pc_by_label(target_db, label, true).await
            }
        } else {
            Err(anyhow!(
                "Doris 2PC commit missing both txn_id and label on db={}",
                target_db
            ))
        }
    };
    let res = if let Some(secs) = lease_deadline_secs {
        let clamped = secs.max(1);
        match tokio::time::timeout(Duration::from_secs(clamped), fut).await {
            Ok(r) => r,
            Err(_) => {
                return Err(anyhow!(
                    "FENCING_CONFLICT: Doris 2PC COMMIT 超出剩余租约窗口 ({}s, db={}, table={}, txn_id={}, label={})",
                    clamped,
                    target_db,
                    target_table,
                    txn_id,
                    label
                ));
            }
        }
    } else {
        fut.await
    };
    match res {
        Ok(()) => Ok(()),
        Err(e) if is_doris_2pc_already_committed_error(&format!("{:#}", e)) => Ok(()),
        Err(e) => Err(e),
    }
}

pub(super) async fn finish_doris_2pc_abort_one_checked(
    loader: &DorisStreamLoader,
    target_db: &str,
    target_table: &str,
    txn_id: i64,
    label: &str,
) -> Result<()> {
    if txn_id > 0 {
        loader.finish_2pc(target_db, txn_id, false).await
    } else if !label.trim().is_empty() {
        if !target_table.trim().is_empty() {
            loader
                .finish_2pc_by_label_for_table(target_db, target_table, label, false)
                .await
        } else {
            loader.finish_2pc_by_label(target_db, label, false).await
        }
    } else {
        Ok(())
    }
}

pub(super) async fn finish_doris_2pc_abort_one(
    loader: &DorisStreamLoader,
    target_db: &str,
    target_table: &str,
    txn_id: i64,
    label: &str,
) {
    let _ = finish_doris_2pc_abort_one_checked(loader, target_db, target_table, txn_id, label).await;
}

/// Returns true for a `Pending2PcTxn` sentinel retained in-place after its commit succeeded so
/// its `source_key` survives partial-commit restarts until the entire 2PC batch finishes (ENG-07).
pub(super) fn is_committed_2pc_sentinel(txn: &Pending2PcTxn) -> bool {
    txn.txn_id < 0 && txn.label.is_empty()
}

/// Crash & reconnect recovery for persisted Doris 2PC precommitted transactions (CORE-P0-03 / CORE-P0-2 / ENG-07).
/// Once committed in WAL, transactions are ONLY committed (never aborted), marked as committed
/// sentinels in-place so their `source_key`s survive crashes until the entire batch completes, and
/// `pending_2pc_committed_any = true` is persisted strictly. When `permanently_gone` IS hit before
/// any slice committed, every remaining sibling MUST be verified cleanly aborted/uncommitted before
/// clearing — if any sibling already committed/visible or cannot be confirmed aborted, fail fast!
#[allow(clippy::too_many_arguments)]
pub(super) fn is_doris_2pc_already_aborted_error(err_msg: &str) -> bool {
    let lower = err_msg.to_ascii_lowercase();
    lower.contains("is aborted")
        || lower.contains("already aborted")
        || lower.contains("not found")
        || lower.contains("does not exist")
        || lower.contains("unknown transaction")
}

pub(super) async fn recover_pending_doris_2pc(
    task_id: i64,
    sink_client: &RealtimeSinkClient,
    checkpoint: &Arc<Mutex<CheckpointState>>,
    persist_lock: &Arc<Mutex<()>>,
    wal: &LocalCheckpointStore,
    buffers: Option<&SharedBuffers>,
    control_plane: Option<&ControlPlaneClient>,
) -> Result<()> {
    let (pending_txns, pending_aborts, pending_pos, initial_committed_any) = {
        let cp = checkpoint.lock().await;
        (
            cp.pending_2pc_txns.clone(),
            cp.pending_2pc_abort_txns.clone(),
            cp.pending_2pc_target_pos.clone(),
            cp.pending_2pc_committed_any,
        )
    };
    if pending_txns.is_empty() && pending_aborts.is_empty() {
        return Ok(());
    }
    let RealtimeSinkClient::Doris { loader, .. } = sink_client else {
        return Ok(());
    };
    ensure_lease_valid(control_plane)?;

    // First explicitly ABORT any transactions that failed pre-commit abort before crash.
    // These entries MUST NEVER be committed.
    if !pending_aborts.is_empty() {
        info!(
            "Aborting {} persisted pre-commit-aborted Doris 2PC transaction(s) on task={}",
            pending_aborts.len(),
            task_id
        );
        for txn in &pending_aborts {
            ensure_lease_valid(control_plane)?;
            let ok = finish_doris_2pc_abort_one_checked(
                loader,
                &txn.target_db,
                &txn.target_table,
                txn.txn_id,
                &txn.label,
            )
            .await
            .is_ok();
            if ok {
                let mut cp = checkpoint.lock().await;
                if let Some(idx) = cp.pending_2pc_abort_txns.iter().position(|p| {
                    p.target_db == txn.target_db
                        && p.txn_id == txn.txn_id
                        && p.label == txn.label
                }) {
                    cp.pending_2pc_abort_txns.remove(idx);
                }
            }
        }
        persist_checkpoint_locked(checkpoint, persist_lock, wal, control_plane).await?;
    }

    if pending_txns.is_empty() {
        return Ok(());
    }
    info!(
        "Recovering {} persisted precommitted Doris 2PC transaction(s) on task={} (committed_any={})",
        pending_txns.len(),
        task_id,
        initial_committed_any
    );
    let mut committed_any = initial_committed_any;
    let mut recovered_source_keys: Vec<String> = Vec::new();
    for txn in &pending_txns {
        if is_committed_2pc_sentinel(txn) {
            committed_any = true;
            if let Some(ref sk) = txn.source_key {
                if !recovered_source_keys.contains(sk) {
                    recovered_source_keys.push(sk.clone());
                }
            }
        }
    }
    let total_pending = pending_txns.len();
    for (txn_idx, txn) in pending_txns.iter().enumerate() {
        if is_committed_2pc_sentinel(txn) {
            continue;
        }
        ensure_lease_valid(control_plane)?;
        let deadline = control_plane.map(|api| api.lease_remaining_secs().max(1));
        match finish_doris_2pc_commit_one(
            loader,
            &txn.target_db,
            &txn.target_table,
            txn.txn_id,
            &txn.label,
            deadline,
        )
        .await
        {
            Ok(()) => {
                let first_commit_flip = !committed_any;
                committed_any = true;
                if let Some(ref sk) = txn.source_key {
                    if !recovered_source_keys.contains(sk) {
                        recovered_source_keys.push(sk.clone());
                    }
                }
                let remaining_active = {
                    let mut cp = checkpoint.lock().await;
                    cp.pending_2pc_committed_any = true;
                    if let Some(entry) = cp.pending_2pc_txns.iter_mut().find(|p| {
                        p.target_db == txn.target_db
                            && p.txn_id == txn.txn_id
                            && p.label == txn.label
                    }) {
                        // Keep entry with `source_key` intact until the entire batch completes.
                        entry.txn_id = -1;
                        entry.label.clear();
                    }
                    cp.pending_2pc_txns
                        .iter()
                        .filter(|p| !is_committed_2pc_sentinel(p))
                        .count()
                };
                // Durably & strictly persist the `pending_2pc_committed_any = true` transition on
                // the first commit when more transactions remain so a crash later never misclassifies
                // an expired slice as `!committed_any`.
                if first_commit_flip && remaining_active > 0 {
                    persist_checkpoint_strict(checkpoint, persist_lock, wal, control_plane).await?;
                }
            }
            Err(e) => {
                let err_chain = format!("{:#}", e);
                let lower = err_chain.to_ascii_lowercase();
                let permanently_gone = !committed_any
                    && (lower.contains("is aborted")
                        || lower.contains("already aborted")
                        || lower.contains("not found")
                        || lower.contains("does not exist")
                        || lower.contains("unknown transaction"));
                if permanently_gone {
                    warn!(
                        "Persisted 2PC txn_id={} (label={}) was aborted/expired on Doris before any recorded commit ({}); verifying all remaining sibling txns can be cleanly aborted before clearing",
                        txn.txn_id, txn.label, err_chain
                    );
                    for rem in &pending_txns[txn_idx + 1..] {
                        if is_committed_2pc_sentinel(rem) {
                            return Err(anyhow!(
                                "Doris 2PC recovery refused clear-and-replay on task={}: sibling already marked committed while txn_id={} label={} expired ({})",
                                task_id,
                                txn.txn_id,
                                txn.label,
                                err_chain
                            ));
                        }
                        if let Err(abort_err) = finish_doris_2pc_abort_one_checked(
                            loader,
                            &rem.target_db,
                            &rem.target_table,
                            rem.txn_id,
                            &rem.label,
                        )
                        .await
                        {
                            let abort_chain = format!("{:#}", abort_err);
                            if is_doris_2pc_already_aborted_error(&abort_chain)
                                && !is_doris_2pc_already_committed_error(&abort_chain)
                            {
                                continue;
                            }
                            if is_doris_2pc_already_committed_error(&abort_chain) {
                                {
                                    let mut cp = checkpoint.lock().await;
                                    cp.pending_2pc_committed_any = true;
                                }
                                let _ = persist_checkpoint_strict(
                                    checkpoint,
                                    persist_lock,
                                    wal,
                                    control_plane,
                                )
                                .await;
                            }
                            return Err(anyhow!(
                                "Doris 2PC recovery refused clear-and-replay on task={}: txn_id={} label={} expired ({}), and sibling txn_id={} label={} could not be confirmed aborted (may already be committed/visible): {}",
                                task_id,
                                txn.txn_id,
                                txn.label,
                                err_chain,
                                rem.txn_id,
                                rem.label,
                                abort_chain
                            ));
                        }
                    }
                    {
                        let mut cp = checkpoint.lock().await;
                        cp.pending_2pc_txns.clear();
                        cp.pending_2pc_target_pos = None;
                        cp.pending_2pc_committed_any = false;
                    }
                    persist_checkpoint_strict(checkpoint, persist_lock, wal, control_plane).await?;
                    return Ok(());
                }
                if committed_any && total_pending > 1 {
                    if let Err(pe) =
                        persist_checkpoint_strict(checkpoint, persist_lock, wal, control_plane)
                            .await
                    {
                        return Err(anyhow!(
                            "Doris 2PC recovery failed for txn_id={} label={} ({}) AND strict partial-commit checkpoint persist failed: {:#}",
                            txn.txn_id,
                            txn.label,
                            err_chain,
                            pe
                        ));
                    }
                }
                warn!(
                    "Persisted 2PC txn_id={} (label={}, committed_any={}) could not be confirmed on recovery ({}); preserving remaining pending_2pc_txns for retry",
                    txn.txn_id, txn.label, committed_any, err_chain
                );
                return Err(anyhow!(
                    "Doris 2PC recovery failed for txn_id={} label={} (committed_any={}): {}",
                    txn.txn_id,
                    txn.label,
                    committed_any,
                    err_chain
                ));
            }
        }
    }

    // All pending 2PC transactions confirmed committed: promote binlog offset atomically,
    // clamping against BOTH in-memory active watermarks AND persisted Snapshotting table watermarks.
    let active_wms = match buffers {
        Some(bufs) => bufs.lock().await.active_low_watermarks.clone(),
        None => HashMap::new(),
    };
    {
        let mut cp = checkpoint.lock().await;
        if let Some(pos) = pending_pos {
            let safe_wms = merge_snapshot_low_watermarks(&cp, &active_wms);
            cp.binlog = Some(compute_safe_global_binlog_pos(&pos, &safe_wms));
            for sk in &recovered_source_keys {
                if let Some(t) = cp.tables.get_mut(sk) {
                    if t.stage == TableStage::Streaming {
                        t.committed_pos = Some(pos.clone());
                    }
                }
            }
        }
        cp.pending_2pc_txns.clear();
        cp.pending_2pc_target_pos = None;
        cp.pending_2pc_committed_any = false;
        cp.pending_2pc_committed_keys.clear();
    }
    persist_checkpoint_strict(checkpoint, persist_lock, wal, control_plane).await?;
    Ok(())
}

/// Startup-only crash recovery for persisted snapshot Doris 2PC transactions (`snapshot_pending_2pc_txns`).
/// Kept strictly isolated from incremental `pending_2pc_txns`, `pending_2pc_committed_any`, and `binlog`
/// so runtime incremental reconnects never interfere with in-flight snapshot pages/chunks.
pub(super) async fn recover_snapshot_pending_doris_2pc(
    task_id: i64,
    sink_client: &RealtimeSinkClient,
    checkpoint: &Arc<Mutex<CheckpointState>>,
    persist_lock: &Arc<Mutex<()>>,
    wal: &LocalCheckpointStore,
    control_plane: Option<&ControlPlaneClient>,
) -> Result<()> {
    let pending_txns = {
        let cp = checkpoint.lock().await;
        cp.snapshot_pending_2pc_txns.clone()
    };
    if pending_txns.is_empty() {
        return Ok(());
    }
    let RealtimeSinkClient::Doris { loader, .. } = sink_client else {
        return Ok(());
    };
    ensure_lease_valid(control_plane)?;
    info!(
        "Recovering {} persisted snapshot Doris 2PC transaction(s) on task={}",
        pending_txns.len(),
        task_id
    );
    // Group snapshot 2PC txns belonging to the same (source_key, chunk_id, next_cursor) unit so
    // chunk completion / keyset cursor promotion happens atomically once all txns in that unit
    // commit (preventing duplicate full-chunk replays on Append / DUPLICATE KEY tables after crash).
    #[derive(Clone, PartialEq, Eq)]
    struct Snapshot2PcUnitKey {
        source_key: Option<String>,
        chunk_id: Option<u64>,
        next_cursor: Option<Vec<String>>,
    }
    let mut unit_order: Vec<Snapshot2PcUnitKey> = Vec::new();
    let mut unit_groups: Vec<Vec<Pending2PcTxn>> = Vec::new();
    for txn in pending_txns {
        let has_unit_meta = txn.source_key.is_some()
            && (txn.snapshot_chunk_id.is_some() || txn.snapshot_next_cursor.is_some());
        if has_unit_meta {
            let k = Snapshot2PcUnitKey {
                source_key: txn.source_key.clone(),
                chunk_id: txn.snapshot_chunk_id,
                next_cursor: txn.snapshot_next_cursor.clone(),
            };
            if let Some(pos) = unit_order.iter().position(|existing| existing == &k) {
                unit_groups[pos].push(txn);
            } else {
                unit_order.push(k);
                unit_groups.push(vec![txn]);
            }
        } else {
            unit_order.push(Snapshot2PcUnitKey {
                source_key: None,
                chunk_id: None,
                next_cursor: None,
            });
            unit_groups.push(vec![txn]);
        }
    }

    for (unit_key, group) in unit_order.into_iter().zip(unit_groups) {
        let mut any_committed = false;
        let mut any_aborted = false;
        let mut resolved_txns: Vec<Pending2PcTxn> = Vec::with_capacity(group.len());
        let unit_rows = group.iter().filter_map(|t| t.snapshot_rows).max().unwrap_or(0);

        for txn in &group {
            ensure_lease_valid(control_plane)?;
            let deadline = control_plane.map(|api| api.lease_remaining_secs().max(1));
            match finish_doris_2pc_commit_one(
                loader,
                &txn.target_db,
                &txn.target_table,
                txn.txn_id,
                &txn.label,
                deadline,
            )
            .await
            {
                Ok(()) => {
                    any_committed = true;
                    resolved_txns.push(txn.clone());
                }
                Err(e) if is_doris_2pc_already_aborted_error(&format!("{:#}", e)) => {
                    any_aborted = true;
                    warn!(
                        "Snapshot 2PC txn_id={} (label={}) was already aborted/expired on Doris ({:#}); removing from snapshot_pending_2pc_txns so unfinished snapshot resumes cleanly",
                        txn.txn_id, txn.label, e
                    );
                    resolved_txns.push(txn.clone());
                }
                Err(e) => {
                    // Preserve unresolved txns in WAL (do NOT advance chunk/cursor on partial failure)
                    if !resolved_txns.is_empty() && !any_committed {
                        let mut cp = checkpoint.lock().await;
                        for r in &resolved_txns {
                            if let Some(idx) = cp.snapshot_pending_2pc_txns.iter().position(|p| {
                                p.target_db == r.target_db
                                    && p.txn_id == r.txn_id
                                    && p.label == r.label
                            }) {
                                cp.snapshot_pending_2pc_txns.remove(idx);
                            }
                        }
                        drop(cp);
                        let _ = persist_checkpoint_strict(
                            checkpoint,
                            persist_lock,
                            wal,
                            control_plane,
                        )
                        .await;
                    }
                    return Err(anyhow!(
                        "Doris snapshot 2PC recovery failed for txn_id={} label={}: {}",
                        txn.txn_id,
                        txn.label,
                        e
                    ));
                }
            }
        }

        // Atomically remove this unit's WAL entries and promote chunk/cursor progress in one lock.
        {
            let mut cp = checkpoint.lock().await;
            for r in &resolved_txns {
                if let Some(idx) = cp.snapshot_pending_2pc_txns.iter().position(|p| {
                    p.target_db == r.target_db && p.txn_id == r.txn_id && p.label == r.label
                }) {
                    cp.snapshot_pending_2pc_txns.remove(idx);
                }
            }
            if any_committed && !any_aborted {
                if let Some(ref sk) = unit_key.source_key {
                    if let Some(t) = cp.tables.get_mut(sk) {
                        if let Some(cid) = unit_key.chunk_id {
                            if !t.completed_chunks.contains(&cid) {
                                t.completed_chunks.push(cid);
                                t.snapshot_done_rows = t.snapshot_done_rows.saturating_add(unit_rows);
                            }
                        } else if let Some(ref next_cur) = unit_key.next_cursor {
                            if t.snapshot_keyset_cursor.as_ref() != Some(next_cur) {
                                t.snapshot_keyset_cursor = Some(next_cur.clone());
                                t.snapshot_done_rows = t.snapshot_done_rows.saturating_add(unit_rows);
                            }
                        }
                    }
                }
            }
        }
        persist_checkpoint_strict(checkpoint, persist_lock, wal, control_plane).await?;
    }
    Ok(())
}


pub(super) fn load_best_checkpoint(
    wal: &LocalCheckpointStore,
    task_id: i64,
    fencing_token: i64,
    remote_cp: Option<CheckpointState>,
) -> CheckpointState {
    let local_cp = match wal.load() {
        Ok(cp) => cp,
        Err(e) => {
            warn!("Local checkpoint WAL load warning (falling back to remote): {}", e);
            None
        }
    };
    // Control-plane checkpoint reset sentinel overrides older local disk WAL on the same node.
    // Prioritize fencing_token over host updated_at so worker clock skew never ignores a reset!
    if let Some(ref r) = remote_cp {
        if r.reset || r.phase == TaskPhase::Reset {
            let remote_newer = local_cp
                .as_ref()
                .map(|l| r.fencing_token >= l.fencing_token || r.updated_at >= l.updated_at)
                .unwrap_or(true);
            if remote_newer {
                info!("Clearing stale local WAL {:?} due to control-plane checkpoint reset", wal.path());
                let _ = std::fs::remove_file(wal.path());
                return CheckpointState::new(task_id, fencing_token);
            }
        }
    }
    let (mut chosen, fallback_same_gen) = match (local_cp, remote_cp) {
        (Some(l), Some(r)) => match l.fencing_token.cmp(&r.fencing_token) {
            std::cmp::Ordering::Less => (r, None),
            std::cmp::Ordering::Greater => (l, None),
            std::cmp::Ordering::Equal => {
                if l.updated_at >= r.updated_at {
                    (l, Some(r))
                } else {
                    (r, Some(l))
                }
            }
        },
        (Some(l), None) => (l, None),
        (None, Some(r)) => (r, None),
        (None, None) => (CheckpointState::new(task_id, fencing_token), None),
    };
    // If the winning checkpoint (e.g. remote DB copy saved during a rolling upgrade) lost
    // `source_columns` while the same-generation local WAL still holds the exact uncompacted
    // schema for the same `schema_version`, restore it automatically.
    if let Some(fb) = fallback_same_gen {
        for (k, t) in chosen.tables.iter_mut() {
            if t.source_columns.is_empty() && t.schema_version > 0 {
                if let Some(ft) = fb.tables.get(k) {
                    if ft.schema_version == t.schema_version && !ft.source_columns.is_empty() {
                        t.source_columns = ft.source_columns.clone();
                        if t.source_primary_keys.is_empty() {
                            t.source_primary_keys = ft.source_primary_keys.clone();
                        }
                    }
                }
            }
        }
    }
    chosen.reset = false;
    chosen.fencing_token = fencing_token;
    chosen
}

pub(super) fn is_xsync_system_or_internal_column(name: &str, sys_meta: &SystemMetadataConfig) -> bool {
    let lower = name.to_ascii_lowercase();
    if matches!(
        lower.as_str(),
        "__op_type__"
            | "__event_time__"
            | "__ts_ms__"
            | "__src_db__"
            | "__src_table__"
            | "__src_ds_id__"
            | "__doris_delete_sign__"
            | "__doris_sequence_col__"
            | "__doris_version_col__"
            | "__doris_skip_bitmap_col__"
            | "_rustcdc_ingest_time"
    ) {
        return true;
    }
    let pt_col = sys_meta.processing_time_column.trim();
    !pt_col.is_empty() && name.eq_ignore_ascii_case(pt_col)
}

pub(super) fn effective_realtime_table_mappings<'a>(
    config: &'a RealtimeTaskConfig,
    override_cfg: Option<&'a TableMappingOverride>,
) -> &'a [rustcdc_protocol::FieldMappingItem] {
    if let Some(ov) = override_cfg {
        if !ov.field_mappings.is_empty() {
            return &ov.field_mappings;
        }
    }
    if config.task_type == TaskType::SingleTable && !config.target.field_mappings.is_empty() {
        return &config.target.field_mappings;
    }
    &[]
}

/// Verifies whether a resumed table whose checkpoint is missing `source_columns` (legacy checkpoint
/// or prior compact-upload loss) can be safely auto-repaired from the live source schema without
/// risking column misalignment while replaying pending Binlog events.
///
/// Auto-repair is allowed ONLY when the pre-existing relational/columnar target table has the exact
/// same business column set (no added/dropped/renamed columns) and preserved column ordering
/// (accounting for Doris UNIQUE/DUPLICATE key-prefix reordering and system metadata columns).
pub(super) fn verify_legacy_schema_matches_target(
    source_schema: &TableSchema,
    target_schema: &TableSchema,
    target_engine: EngineType,
    target_existed_before_init: bool,
    config: &RealtimeTaskConfig,
    adv: &EffectiveAdvancedParams,
    override_cfg: Option<&TableMappingOverride>,
) -> std::result::Result<(), String> {
    if !matches!(
        target_engine,
        EngineType::Doris
            | EngineType::Mysql
            | EngineType::Oceanbase
            | EngineType::Postgres
            | EngineType::Kingbase
            | EngineType::Rustsql
    ) {
        return Err(format!(
            "目标引擎 {:?} 无表结构元数据可用于一致性校验",
            target_engine
        ));
    }
    if !target_existed_before_init || target_schema.columns.is_empty() {
        return Err("目标表此前不存在或列定义为空，无法反向校验历史列结构".to_string());
    }

    let eff_mappings = effective_realtime_table_mappings(config, override_cfg);
    let excluded: &[String] = override_cfg
        .map(|o| o.excluded_columns.as_slice())
        .unwrap_or(&[]);
    // Strip excluded_columns by SOURCE column name BEFORE applying field mappings.
    // Virtual generated columns are optional on target: Oracle MySQL/TXSQL & auto-created targets
    // include them, while MariaDB / pre-created targets may omit them.
    let filtered_source = TableSchema {
        columns: source_schema
            .columns
            .iter()
            .filter(|c| !excluded.iter().any(|ex| ex.eq_ignore_ascii_case(&c.name)))
            .cloned()
            .collect(),
        primary_keys: source_schema.primary_keys.clone(),
        ..source_schema.clone()
    };
    let filtered_mappings: Vec<FieldMappingItem> = eff_mappings
        .iter()
        .filter(|m| {
            !m.source_column
                .as_deref()
                .is_some_and(|sc| excluded.iter().any(|ex| ex.eq_ignore_ascii_case(sc)))
        })
        .cloned()
        .collect();
    let projected_schema = if !filtered_mappings.is_empty() {
        project_realtime_single_table_schema(&filtered_source, &filtered_mappings)
    } else {
        filtered_source
    };
    let ddl_schema = TableSchema {
        columns: projected_schema
            .columns
            .iter()
            .filter(|c| {
                if !c.is_virtual_generated {
                    return true;
                }
                let tgt_name = apply_case(&c.name, config.target.case_strategy);
                target_schema.column(&tgt_name).is_some()
            })
            .cloned()
            .collect(),
        ..projected_schema
    };

    let expected_source_order: Vec<String> = ddl_schema
        .columns
        .iter()
        .map(|c| apply_case(&c.name, config.target.case_strategy).to_ascii_lowercase())
        .collect();
    if expected_source_order.is_empty() {
        return Err("源表当前有效业务列为空".to_string());
    }
    let expected_set: HashSet<&str> = expected_source_order.iter().map(String::as_str).collect();

    let actual_biz_cols: Vec<String> = target_schema
        .columns
        .iter()
        .map(|c| c.name.to_ascii_lowercase())
        .filter(|low| {
            expected_set.contains(low.as_str())
                || !is_xsync_system_or_internal_column(low, &config.target.system_metadata)
        })
        .collect();
    let actual_set: HashSet<&str> = actual_biz_cols.iter().map(String::as_str).collect();

    let missing_in_target: Vec<&str> = expected_source_order
        .iter()
        .map(String::as_str)
        .filter(|c| !actual_set.contains(*c))
        .collect();
    let extra_in_target: Vec<&str> = actual_biz_cols
        .iter()
        .map(String::as_str)
        .filter(|c| !expected_set.contains(*c))
        .collect();
    if !missing_in_target.is_empty() || !extra_in_target.is_empty() {
        let mut reasons = Vec::new();
        if !missing_in_target.is_empty() {
            reasons.push(format!("源表多出列 {:?}", missing_in_target));
        }
        if !extra_in_target.is_empty() {
            reasons.push(format!("目标表多出列 {:?}", extra_in_target));
        }
        return Err(reasons.join("，"));
    }

    if expected_source_order == actual_biz_cols {
        return Ok(());
    }

    if target_engine == EngineType::Doris {
        let create_opts = CreateTableOptions {
            source_engine: EngineType::Mysql,
            target_engine,
            target_db: target_schema.database.clone(),
            target_table: target_schema.table.clone(),
            case_strategy: config.target.case_strategy,
            system_metadata: config.target.system_metadata.clone(),
            doris_buckets: override_cfg
                .and_then(|o| o.buckets.clone())
                .unwrap_or_else(|| adv.doris_buckets.clone()),
            doris_replication_num: adv.doris_replication_num,
            sync_default_value: false,
            timestamp_precision_override: adv.timestamp_precision,
            custom_primary_keys: override_cfg
                .map(|o| o.custom_primary_keys.clone())
                .unwrap_or_default(),
            column_type_overrides: override_cfg
                .map(|o| o.column_type_overrides.clone())
                .unwrap_or_default(),
            excluded_columns: excluded.to_vec(),
        };
        let built = build_create_table_ddl(&ddl_schema, &create_opts);
        let built_biz_cols: Vec<String> = built
            .ordered_columns
            .iter()
            .map(|c| c.to_ascii_lowercase())
            .filter(|low| {
                expected_set.contains(low.as_str())
                    || !is_xsync_system_or_internal_column(low, &config.target.system_metadata)
            })
            .collect();
        if built_biz_cols == actual_biz_cols {
            return Ok(());
        }

        if !target_schema.primary_keys.is_empty() {
            let tgt_pk_set: HashSet<String> = target_schema
                .primary_keys
                .iter()
                .map(|k| k.to_ascii_lowercase())
                .collect();
            let expected_non_pk: Vec<&str> = expected_source_order
                .iter()
                .map(String::as_str)
                .filter(|c| !tgt_pk_set.contains(*c))
                .collect();
            let actual_non_pk: Vec<&str> = actual_biz_cols
                .iter()
                .map(String::as_str)
                .filter(|c| !tgt_pk_set.contains(*c))
                .collect();
            if expected_non_pk == actual_non_pk {
                return Ok(());
            }
        }
    }

    Err("源表与目标表的列顺序不一致（疑似停机期间发生过列重排 DDL）".to_string())
}

/// Persists a checkpoint snapshot WITHOUT holding `checkpoint.lock().await` across disk `fsync`
/// or 30s control-plane HTTP calls, while serializing disk/API ordering via `persist_lock`.
/// When `strict_remote` is true (2PC commit decision & graceful drain shutdown), any remote
/// control-plane persistence failure is propagated so cross-node failover never reads a stale checkpoint.
pub(super) async fn persist_checkpoint_with_mode(
    checkpoint: &Arc<Mutex<CheckpointState>>,
    persist_lock: &Arc<Mutex<()>>,
    wal: &LocalCheckpointStore,
    control_plane: Option<&ControlPlaneClient>,
    strict_remote: bool,
) -> Result<()> {
    let _pguard = persist_lock.lock().await;
    let cp_snap = Arc::new({
        let mut cp = checkpoint.lock().await;
        cp.updated_at = Utc::now();
        cp.clone()
    });
    let wal_clone = wal.clone();
    let cp_for_disk = Arc::clone(&cp_snap);
    tokio::task::spawn_blocking(move || wal_clone.save(&cp_for_disk))
        .await
        .context("WAL save task panicked")?
        .context("atomic local WAL checkpoint save failed")?;
    if let Some(api) = control_plane {
        match api.report_checkpoint(&cp_snap).await {
            Ok(()) => {}
            Err(ControlPlaneError::FencingRejected(msg)) => {
                return Err(anyhow!("FENCING_CONFLICT: {}", msg));
            }
            Err(e) => {
                if strict_remote {
                    return Err(anyhow!(
                        "Control-plane checkpoint sync failed in strict mode (local WAL intact): {}",
                        e
                    ));
                }
                warn!("Control-plane checkpoint sync failed (local WAL intact): {}", e);
            }
        }
    }
    Ok(())
}

pub(super) async fn persist_checkpoint_locked(
    checkpoint: &Arc<Mutex<CheckpointState>>,
    persist_lock: &Arc<Mutex<()>>,
    wal: &LocalCheckpointStore,
    control_plane: Option<&ControlPlaneClient>,
) -> Result<()> {
    persist_checkpoint_with_mode(checkpoint, persist_lock, wal, control_plane, false).await
}

pub(super) async fn persist_checkpoint_strict(
    checkpoint: &Arc<Mutex<CheckpointState>>,
    persist_lock: &Arc<Mutex<()>>,
    wal: &LocalCheckpointStore,
    control_plane: Option<&ControlPlaneClient>,
) -> Result<()> {
    persist_checkpoint_with_mode(checkpoint, persist_lock, wal, control_plane, true).await
}

/// Distinguishes a manager-initiated graceful restart drain (`"drain"` -> `"recovering"`) from an
/// explicit user Pause/Stop (`"stop"` -> `"paused"`), so rolling deploys & node restarts auto-resume.
pub(super) fn stop_exit_status(wal_dir: &str, task_id: i64) -> (&'static str, &'static str) {
    let marker = PathBuf::from(wal_dir).join(format!("task_{}.stop", task_id));
    let is_drain = std::fs::read_to_string(&marker)
        .map(|s| s.trim().eq_ignore_ascii_case("drain"))
        .unwrap_or(false);
    if is_drain {
        ("recovering", "节点服务重启中，已落盘最新位点，等待自动恢复")
    } else {
        ("paused", "已落盘最新位点，实时同步任务平滑暂停")
    }
}

