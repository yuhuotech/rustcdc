use super::*;


/// Deterministic 128-bit FNV-1a hex digest used for crash-stable Doris Exactly-Once Stream Load labels.
/// Includes `(source_ds_id, source_db, source_table)` alongside target & position so sharded/multi-table
/// merges to the same Doris target table NEVER collide on the same 2PC label (CORE-P0-6).
#[cfg(test)]
#[allow(clippy::too_many_arguments)]
pub(super) fn deterministic_eo_label(
    task_id: i64,
    source_ds_id: i64,
    source_db: &str,
    source_table: &str,
    target_db: &str,
    target_table: &str,
    pos: Option<&BinlogPosition>,
    slice_idx: usize,
) -> String {
    deterministic_eo_label_with_chunk(
        task_id,
        source_ds_id,
        source_db,
        source_table,
        target_db,
        target_table,
        pos,
        slice_idx,
        None,
    )
}

/// Extended variant of `deterministic_eo_label` that mixes in deterministic `tx_chunk_seq` for
/// large streamed/spilled transactions delivered in multiple chunks while remaining byte-identical
/// to `deterministic_eo_label` whenever `tx_chunk_seq` is `None`.
#[allow(clippy::too_many_arguments)]
pub(super) fn deterministic_eo_label_with_chunk(
    task_id: i64,
    source_ds_id: i64,
    source_db: &str,
    source_table: &str,
    target_db: &str,
    target_table: &str,
    pos: Option<&BinlogPosition>,
    slice_idx: usize,
    tx_chunk_seq: Option<u32>,
) -> String {
    let mut hash: u128 = 0x6c62272e07bb0142_62b821756295c58d;
    const PRIME: u128 = 0x0000000001000000_000000000000013b;
    let feed = |h: &mut u128, bytes: &[u8]| {
        for &b in bytes {
            *h ^= b as u128;
            *h = h.wrapping_mul(PRIME);
        }
        *h ^= 0xff;
        *h = h.wrapping_mul(PRIME);
    };
    feed(&mut hash, &task_id.to_le_bytes());
    feed(&mut hash, &source_ds_id.to_le_bytes());
    feed(&mut hash, source_db.to_ascii_lowercase().as_bytes());
    feed(&mut hash, source_table.to_ascii_lowercase().as_bytes());
    feed(&mut hash, target_db.as_bytes());
    feed(&mut hash, target_table.as_bytes());
    if let Some(p) = pos {
        feed(&mut hash, p.file.as_bytes());
        feed(&mut hash, &p.pos.to_le_bytes());
        if let Some(g) = p.gtid_set.as_deref() {
            feed(&mut hash, g.as_bytes());
        }
    }
    feed(&mut hash, &(slice_idx as u64).to_le_bytes());
    if let Some(seq) = tx_chunk_seq {
        feed(&mut hash, b"tx_chunk");
        feed(&mut hash, &seq.to_le_bytes());
    }
    format!("xsync_eo_{}_{:032x}", task_id, hash)
}

/// Errors that MUST NEVER be swallowed by `WriteErrorPolicy::Ignore` or isolated per-table by
/// `WriteErrorPolicy::PartialStop`: fencing conflicts, fatal policy errors, and non-data
/// transport/connectivity/infrastructure/overload/lock errors that must retry or restart rather
/// than silently dropping whole batches and advancing checkpoints.
pub(crate) fn is_non_ignorable_write_error(err_msg: &str) -> bool {
    if err_msg.contains("FENCING_CONFLICT") || err_msg.contains(FATAL_POLICY_PREFIX) {
        return true;
    }
    let lower = err_msg.to_ascii_lowercase();
    const NON_IGNORABLE_PATTERNS: &[&str] = &[
        // Timeouts & deadlines
        "timeout",
        "timed out",
        "deadline has elapsed",
        // Transport / socket / connection / DNS / TLS
        "connection refused",
        "connection reset",
        "connection closed",
        "connection aborted",
        "connection lost",
        "lost connection to",
        "server has gone away",
        "broken pipe",
        "unexpected eof",
        "early eof",
        "network is unreachable",
        "network unreachable",
        "host is unreachable",
        "host unreachable",
        "failed to lookup address",
        "dns error",
        "error sending request",
        "hyper::error",
        "reqwest::error",
        "transport error",
        "pool timed out",
        "too many connections",
        "tls handshake",
        "ssl handshake",
        "invalid peer certificate",
        "certificate verify failed",
        // Server 5xx / overload / lock / failover / storage exhaustion
        "http 500",
        "http 502",
        "http 503",
        "http 504",
        "status 500",
        "status 502",
        "status 503",
        "status 504",
        "502 bad gateway",
        "503 service unavailable",
        "504 gateway timeout",
        "internal server error",
        "service unavailable",
        "too many versions",
        "mem limit exceeded",
        "memory limit exceeded",
        "deadlock",
        "try restarting transaction",
        "cluster_block_exception",
        "circuit_breaking_exception",
        "not writable primary",
        "not primary",
        "nodeisrecovering",
        "interruptedatshutdown",
        "publish timeout",
        "disk full",
        "no space left on device",
        // Auth / privilege / read-only target
        "access denied",
        "authentication failed",
        "unauthorized",
        "http 401",
        "http 403",
        "read-only",
        "read_only",
        "super_read_only",
    ];
    NON_IGNORABLE_PATTERNS.iter().any(|p| lower.contains(p))
}

/// Resolves the policy for a whole-batch write error.
/// Non-ignorable transport/fencing/infra errors ALWAYS force `Restart`; otherwise the user's
/// configured `write_error_policy` is respected verbatim (setting `max_dirty_rows > 0` enables
/// per-row dirty isolation inside sinks, NOT silent whole-batch skipping under `Restart`).
pub(crate) fn effective_batch_write_policy(
    policy: WriteErrorPolicy,
    err_msg: &str,
) -> WriteErrorPolicy {
    if is_non_ignorable_write_error(err_msg) {
        WriteErrorPolicy::Restart
    } else {
        policy
    }
}

/// Computes the lattice join `max(floor, live_pos, master_now)` for Handover watermarks.
///
/// - When both positions carry GTID sets and are incomparable (e.g. HA failover / multi-writer),
///   computes their normalized GTID set union instead of dropping intervals from either side.
/// - When GTID sets are equal, tie-breaks by greater non-empty `(file, pos)` so an empty
///   filename (e.g. GTID-only bootstrap) never regresses a populated file+pos.
pub(super) fn max_binlog_pos(
    live_pos: Option<&BinlogPosition>,
    master_now: &BinlogPosition,
    floor: &BinlogPosition,
) -> BinlogPosition {
    let pick_better_file_pos = |a: &BinlogPosition, b: &BinlogPosition| -> (String, u64) {
        match (a.file.is_empty(), b.file.is_empty()) {
            (false, true) => (a.file.clone(), a.pos),
            (true, false) => (b.file.clone(), b.pos),
            _ => {
                if matches!(b.cmp_file_pos(a), Some(std::cmp::Ordering::Greater)) {
                    (b.file.clone(), b.pos)
                } else {
                    (a.file.clone(), a.pos)
                }
            }
        }
    };

    let mut best = floor.clone();
    for cand in [live_pos, Some(master_now)].into_iter().flatten() {
        let best_g = best
            .gtid_set
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let cand_g = cand
            .gtid_set
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        match (best_g, cand_g) {
            (Some(bg), Some(cg)) => {
                let cand_ge = cand.has_reached(&best);
                let best_ge = best.has_reached(cand);
                if cand_ge && !best_ge {
                    best = cand.clone();
                } else if cand_ge && best_ge {
                    let (file, pos) = pick_better_file_pos(&best, cand);
                    best.file = file;
                    best.pos = pos;
                } else if !cand_ge && !best_ge {
                    let (file, pos) = pick_better_file_pos(&best, cand);
                    best = BinlogPosition {
                        file,
                        pos,
                        gtid_set: Some(rustcdc_protocol::union_gtid_sets(bg, cg)),
                    };
                }
            }
            _ => {
                if matches!(cand.cmp_file_pos(&best), Some(std::cmp::Ordering::Greater))
                    || (best.file.is_empty() && !cand.file.is_empty())
                {
                    best = cand.clone();
                } else if best.gtid_set.as_deref().is_none_or(|s| s.trim().is_empty())
                    && cand_g.is_some()
                {
                    best.gtid_set = cand.gtid_set.clone();
                }
            }
        }
    }
    best
}

pub(crate) fn should_skip_live_ddl_for_table_stage(
    stage: TableStage,
    is_catching_up: bool,
) -> bool {
    is_catching_up
        || matches!(
            stage,
            TableStage::PausedError
                | TableStage::PendingSnapshot
                | TableStage::Snapshotting
                | TableStage::Recovering
        )
}


fn is_strictly_earlier_binlog(a: &BinlogPosition, b: &BinlogPosition) -> Option<bool> {
    let both_gtid = a
        .gtid_set
        .as_deref()
        .is_some_and(|s| !s.trim().is_empty())
        && b.gtid_set
            .as_deref()
            .is_some_and(|s| !s.trim().is_empty());
    if both_gtid {
        if b.has_reached(a) && !a.has_reached(b) {
            Some(true)
        } else if a.has_reached(b) {
            Some(false)
        } else {
            None
        }
    } else {
        a.cmp_file_pos(b).map(|ord| ord == std::cmp::Ordering::Less)
    }
}

/// Clamps the persisted global binlog position so it NEVER advances past any table's pinned
/// dynamic-snapshot / resnapshot low watermark (P0-4 / ENG-21), scanning ALL watermarks in
/// deterministic sorted-key order instead of early-returning on the first incomparable entry.
pub(super) fn compute_safe_global_binlog_pos(
    candidate: &BinlogPosition,
    active_low_wms: &HashMap<String, BinlogPosition>,
) -> BinlogPosition {
    if active_low_wms.is_empty() {
        return candidate.clone();
    }
    let mut keys: Vec<&String> = active_low_wms.keys().collect();
    keys.sort();
    let mut min_pos = candidate.clone();
    let mut pinned_incomparable: Option<BinlogPosition> = None;
    for key in keys {
        let wm = &active_low_wms[key];
        match is_strictly_earlier_binlog(wm, &min_pos) {
            Some(true) => {
                min_pos = wm.clone();
            }
            Some(false) => {}
            None => match pinned_incomparable.as_mut() {
                None => pinned_incomparable = Some(wm.clone()),
                Some(pin) => {
                    if is_strictly_earlier_binlog(wm, pin) == Some(true) {
                        *pin = wm.clone();
                    }
                }
            },
        }
        if let Some(ref mut pin) = pinned_incomparable {
            if is_strictly_earlier_binlog(wm, pin) == Some(true) {
                *pin = wm.clone();
            }
        }
    }
    if let Some(pin) = pinned_incomparable {
        if is_strictly_earlier_binlog(&min_pos, &pin) == Some(true) {
            min_pos
        } else {
            pin
        }
    } else {
        min_pos
    }
}

/// Merges in-memory active low-watermarks with persisted `PendingSnapshot` / `Snapshotting`
/// (`snapshot_low_watermark`) and `Recovering` (`paused_at_pos`) watermarks from `cp.tables` so
/// startup/2PC recovery (`buffers = None`), heartbeats, DDLs, or restarts NEVER advance `cp.binlog`
/// past an in-flight dynamic snapshot or Pass-2 catch-up watermark.
pub(super) fn merge_snapshot_low_watermarks(
    cp: &CheckpointState,
    active_low_wms: &HashMap<String, BinlogPosition>,
) -> HashMap<String, BinlogPosition> {
    let mut merged = active_low_wms.clone();
    for (k, t) in &cp.tables {
        match t.stage {
            TableStage::PendingSnapshot | TableStage::Snapshotting => {
                if let Some(ref wm) = t.snapshot_low_watermark {
                    merged.entry(k.clone()).or_insert_with(|| wm.clone());
                }
            }
            TableStage::Recovering => {
                // Pass-2 handover pins at `paused_at_pos` (NOT stale historical `snapshot_low_watermark`).
                if let Some(ref wm) = t.paused_at_pos {
                    merged.entry(k.clone()).or_insert_with(|| wm.clone());
                }
            }
            _ => {}
        }
    }
    merged
}

/// Safely advances `checkpoint.binlog` to `candidate` clamped against BOTH in-memory
/// `active_low_watermarks` and persisted `Snapshotting`/`Recovering` watermarks.
/// Also clears persisted `cp.timestamp_filter_ms` ONLY once `cp.binlog` durably reaches
/// the position where the stream crossed the timestamp cutoff.
pub(super) async fn advance_safe_global_binlog_pos(
    checkpoint: &Arc<Mutex<CheckpointState>>,
    buffers: &SharedBuffers,
    candidate: &BinlogPosition,
) {
    let (active_wms, cutoff_pos) = {
        let bstate = buffers.lock().await;
        (
            bstate.active_low_watermarks.clone(),
            bstate.timestamp_cutoff_reached_pos.clone(),
        )
    };
    let cleared_ts_filter = {
        let mut cp = checkpoint.lock().await;
        let safe_wms = merge_snapshot_low_watermarks(&cp, &active_wms);
        let new_binlog = compute_safe_global_binlog_pos(candidate, &safe_wms);
        let cleared = if cp.timestamp_filter_ms.is_some()
            && cutoff_pos
                .as_ref()
                .is_some_and(|cut| new_binlog.has_reached(cut))
        {
            cp.timestamp_filter_ms = None;
            true
        } else {
            false
        };
        cp.binlog = Some(new_binlog);
        cleared
    };
    if cleared_ts_filter {
        buffers.lock().await.timestamp_cutoff_reached_pos = None;
    }
}

/// Resolves the dynamic snapshot pin watermark: prefers `snap_low_wm` (actual source head at
/// snapshot start) whenever it is comparable to the stream's `base_pos`, falling back to
/// `base_pos` only for incomparable GTID lineages across failovers.
pub(crate) fn resolve_dynamic_pin_pos(
    snap_low_wm: &BinlogPosition,
    base_pos: &BinlogPosition,
) -> BinlogPosition {
    if snap_low_wm.has_reached(base_pos) || base_pos.has_reached(snap_low_wm) {
        snap_low_wm.clone()
    } else {
        base_pos.clone()
    }
}

/// Reconciles tables left in `TableStage::Recovering` (from an interrupted Pass-2 handover
/// during dynamic AddTables/Resnapshot or RecoverTable) on startup:
/// - If `cp.binlog <= paused_at_pos`, the main Phase-2 binlog stream starts at or before
///   `paused_at_pos`, so we seamlessly promote the table straight to `Streaming` with
///   `committed_pos = Some(paused_at_pos)` (main stream replays all Pass-2 tail events > paused_at_pos).
/// - If `cp.binlog` has strictly passed `paused_at_pos` (e.g. interrupted `RecoverTable`),
///   keep `PausedError` while returning `(source_db, source_table)` so Phase 2 auto-resumes
///   single-table catch-up in the background instead of stranding the table forever.
/// - If `paused_at_pos` is missing, fall back to `PausedError` with an explicit error message.
pub(crate) fn reconcile_interrupted_recovering_tables(
    cp: &mut CheckpointState,
) -> Vec<(String, String)> {
    let global_binlog = cp.binlog.clone();
    let mut auto_recover = Vec::new();
    for entry in cp.tables.values_mut() {
        if entry.stage != TableStage::Recovering {
            continue;
        }
        // Shadow-table rebuild (`ResnapshotTable`) has NOT yet swapped the shadow table into
        // the real target table: NEVER promote directly to Streaming before atomic swap.
        if entry.rebuild_shadow_table.is_some() {
            if entry.paused_at_pos.is_some() {
                warn!(
                    "Interrupted shadow-rebuild Recovering table {}.{} (shadow={:?}); routing to Phase-2 background resume before atomic swap",
                    entry.source_db, entry.source_table, entry.rebuild_shadow_table
                );
                entry.stage = TableStage::Snapshotting;
            } else {
                warn!(
                    "Interrupted shadow-rebuild Recovering table {}.{} missing paused_at_pos; marking PausedError for manual resnapshot",
                    entry.source_db, entry.source_table
                );
                entry.rebuild_shadow_table = None;
                entry.stage = TableStage::PausedError;
                entry.last_error = Some("单表影子重建中断且缺少断点位点，请重新点击「重跑全量」".to_string());
            }
            continue;
        }
        match entry.paused_at_pos.clone() {
            Some(ppos) => {
                if global_binlog.as_ref().is_some_and(|gb| ppos.has_reached(gb)) {
                    info!(
                        "Seamlessly promoting interrupted Pass-2 Recovering table {}.{} to Streaming at committed_pos={:?} (global_binlog={:?})",
                        entry.source_db, entry.source_table, ppos, global_binlog
                    );
                    entry.stage = TableStage::Streaming;
                    entry.committed_pos = Some(ppos);
                    entry.paused_at_pos = None;
                    entry.snapshot_low_watermark = None;
                    entry.completed_chunks.clear();
                    entry.completed_chunks.shrink_to_fit();
                    entry.snapshot_plan = None;
                    if entry.snapshot_done_rows > entry.snapshot_total_rows {
                        entry.snapshot_total_rows = entry.snapshot_done_rows;
                    }
                    if entry.snapshot_total_bytes > 0 {
                        entry.snapshot_done_bytes = entry.snapshot_total_bytes;
                    }
                    entry.last_error = None;
                } else {
                    warn!(
                        "Interrupted Recovering table {}.{} is behind global_binlog={:?} (paused_at_pos={:?}); scheduling automatic Phase-2 RecoverTable catch-up",
                        entry.source_db, entry.source_table, global_binlog, ppos
                    );
                    entry.stage = TableStage::PausedError;
                    auto_recover.push((entry.source_db.clone(), entry.source_table.clone()));
                }
            }
            None => {
                warn!(
                    "Interrupted Recovering table {}.{} missing paused_at_pos; marking PausedError for manual resnapshot",
                    entry.source_db, entry.source_table
                );
                entry.stage = TableStage::PausedError;
                entry.last_error = Some("表恢复中断且缺少断点位点，请执行单表重刷".to_string());
            }
        }
    }
    auto_recover.sort();
    auto_recover
}

pub(crate) fn is_resumed_incremental_checkpoint(cp: &CheckpointState) -> bool {
    cp.phase == TaskPhase::Incremental && cp.binlog.is_some() && !cp.tables.is_empty()
}

/// Determines the initial `TableStage` for a newly-discovered table not yet in `cp.tables`.
/// On initial cold start (or after checkpoint reset) of an `IncrementalOnly` task, tables start
/// directly in `Streaming`. Once the task has already entered `TaskPhase::Incremental` with tracked
/// tables, any table added later (e.g. while paused/stopped or before an in-flight `AddTables`
/// command persisted) defaults to `PendingSnapshot` so it runs full snapshot + incremental catch-up
/// in Phase 2 background without dropping its historical data or blocking existing `Streaming` tables.
pub(crate) fn initial_stage_for_new_table(
    read_mode: ReadMode,
    resumed_incremental: bool,
) -> TableStage {
    match read_mode {
        ReadMode::FullAndIncremental => TableStage::PendingSnapshot,
        ReadMode::IncrementalOnly if resumed_incremental => TableStage::PendingSnapshot,
        ReadMode::IncrementalOnly => TableStage::Streaming,
    }
}

/// Partitions incomplete snapshot tables (`PendingSnapshot` / `Snapshotting`) on startup into
/// `(phase1_blocking_keys, phase2_background_keys)`.
/// When the task is already in `TaskPhase::Incremental`, has an anchored `cp.binlog`, and already
/// has at least one `Streaming` table, incomplete dynamic snapshots resume in Phase 2 background
/// so existing `Streaming` tables NEVER stall for hours behind a restarted dynamic AddTables/Resnapshot.
pub(crate) fn partition_startup_snapshot_tables(
    cp: &CheckpointState,
) -> (Vec<String>, Vec<String>) {
    let mut pending: Vec<String> = cp
        .tables
        .iter()
        .filter(|(_, t)| {
            matches!(
                t.stage,
                TableStage::PendingSnapshot | TableStage::Snapshotting
            )
        })
        .map(|(k, _)| k.clone())
        .collect();
    pending.sort();
    let has_streaming_bg = cp.phase == TaskPhase::Incremental
        && cp.binlog.is_some()
        && cp.tables.values().any(|t| t.stage == TableStage::Streaming);
    let mut phase1 = Vec::new();
    let mut bg_resume = Vec::new();
    for k in pending {
        let is_shadow_rebuild = cp
            .tables
            .get(&k)
            .is_some_and(|t| t.rebuild_shadow_table.is_some())
            && cp.binlog.is_some();
        if has_streaming_bg || is_shadow_rebuild {
            bg_resume.push(k);
        } else {
            phase1.push(k);
        }
    }
    (phase1, bg_resume)
}

/// Guard against same-instance realtime self-loop where a target table falls back into the source scope (P0-1).
#[allow(clippy::too_many_arguments)]
pub(super) fn validate_realtime_no_self_loop(
    source_ds: &DataSourceSpec,
    target_ds: &DataSourceSpec,
    same_physical_instance: bool,
    source_db: &str,
    source_table: &str,
    target_db: &str,
    target_table: &str,
    scope_matcher: &CompiledScopeMatcher,
) -> Result<()> {
    if !same_physical_instance && !is_same_physical_instance(source_ds, target_ds) {
        return Ok(());
    }
    if (source_db.eq_ignore_ascii_case(target_db) && source_table.eq_ignore_ascii_case(target_table))
        || scope_matcher.matches(target_db, target_table)
    {
        return Err(anyhow!(
            "{} 实时目标表 {}.{} 与源实例 ({}:{}) 处于同一物理库且落入监听范围，拒绝启动以防循环自写",
            FATAL_POLICY_PREFIX,
            target_db,
            target_table,
            source_ds.host,
            source_ds.port
        ));
    }
    Ok(())
}

/// Applies table-level `where_filter` across all 4 incremental CDC transitions (P0-8):
/// enter (false -> true => Insert), leave (true -> false => Delete before_row),
/// stay-in (true -> true => Update), stay-out (false -> false => Drop).
pub(super) fn apply_realtime_row_filter(
    filter: &RowFilterExpr,
    op: DmlOp,
    row: RowRecord,
    before_row: Option<RowRecord>,
    table_name: &str,
) -> Result<Option<(DmlOp, RowRecord)>> {
    match op {
        DmlOp::Insert => match filter.eval(&row) {
            Some(true) => Ok(Some((DmlOp::Insert, row))),
            Some(false) => Ok(None),
            None => Err(anyhow!(
                "{} where_filter on {} references columns missing from INSERT binlog row",
                FATAL_POLICY_PREFIX,
                table_name
            )),
        },
        DmlOp::Delete => match filter.eval(&row) {
            Some(true) => Ok(Some((DmlOp::Delete, row))),
            Some(false) => Ok(None),
            // On MINIMAL DELETE where only PK is present, still emit Delete safely (idempotent)
            None => Ok(Some((DmlOp::Delete, row))),
        },
        DmlOp::Update => {
            let after_ok = filter.eval(&row).ok_or_else(|| {
                anyhow!(
                    "{} where_filter on {} references columns missing from UPDATE after-image (ensure binlog_row_image=FULL)",
                    FATAL_POLICY_PREFIX,
                    table_name
                )
            })?;
            let before_ok = match before_row.as_ref() {
                Some(br) => filter.eval(br),
                None => None,
            };
            match (before_ok, after_ok) {
                (Some(false), true) => Ok(Some((DmlOp::Insert, row))),
                (Some(true), false) => {
                    let del_row = before_row.unwrap_or(row);
                    Ok(Some((DmlOp::Delete, del_row)))
                }
                (_, true) => Ok(Some((DmlOp::Update, row))),
                (Some(false), false) => Ok(None),
                (None, false) => Ok(Some((DmlOp::Delete, row))),
            }
        }
    }
}

pub(super) fn table_lookup_key(source_db: &str, source_table: &str) -> String {
    format!(
        "{}.{}",
        source_db.to_ascii_lowercase(),
        source_table.to_ascii_lowercase()
    )
}

/// Filters `excluded_columns` against SOURCE column names BEFORE applying field mappings
/// (so renaming a column never bypasses `excluded_columns`), and propagates the configured
/// `timezone` into `apply_field_mappings_with_options_at_tz`.
pub(super) fn apply_realtime_exclusions_and_mappings(
    row: RowRecord,
    mappings: &[rustcdc_protocol::FieldMappingItem],
    excluded_columns: &[String],
    biz_dt: &str,
    skip_absent_source_cols: bool,
    timezone: &str,
) -> Result<RowRecord> {
    let pre_row = if excluded_columns.is_empty() {
        row
    } else {
        let mut cols = Vec::with_capacity(row.columns.len());
        let mut vals = Vec::with_capacity(row.values.len());
        for (c, v) in row.columns.into_iter().zip(row.values) {
            if !excluded_columns
                .iter()
                .any(|ex| ex.eq_ignore_ascii_case(&c))
            {
                cols.push(c);
                vals.push(v);
            }
        }
        RowRecord {
            columns: cols,
            values: vals,
        }
    };
    if mappings.is_empty() {
        return Ok(pre_row);
    }
    let filtered_mappings: Vec<rustcdc_protocol::FieldMappingItem> = if excluded_columns.is_empty() {
        mappings.to_vec()
    } else {
        mappings
            .iter()
            .filter(|m| {
                !m.source_column.as_deref().is_some_and(|sc| {
                    excluded_columns
                        .iter()
                        .any(|ex| ex.eq_ignore_ascii_case(sc))
                })
            })
            .cloned()
            .collect()
    };
    let eff_tz = if timezone.trim().is_empty() {
        "Asia/Shanghai"
    } else {
        timezone.trim()
    };
    crate::transform::apply_field_mappings_with_options_at_tz(
        &pre_row,
        &filtered_mappings,
        biz_dt,
        None,
        &std::collections::BTreeMap::new(),
        skip_absent_source_cols,
        eff_tz,
    )
}

pub(super) fn current_biz_date_in_tz(tz_str: &str) -> String {
    let tz = tz_str.trim().parse::<chrono_tz::Tz>().unwrap_or(Shanghai);
    Utc::now().with_timezone(&tz).format("%Y%m%d").to_string()
}

pub(super) fn project_realtime_single_table_schema(
    src_schema: &TableSchema,
    mappings: &[FieldMappingItem],
) -> TableSchema {
    if mappings.is_empty() {
        return src_schema.clone();
    }
    let mut cols = Vec::with_capacity(mappings.len());
    let mut pks = Vec::new();
    for m in mappings {
        if let Some(sc_name) = m.source_column.as_deref().filter(|s| !s.is_empty()) {
            if let Some(src_col) = src_schema.column(sc_name) {
                let mut mapped_col = src_col.clone();
                mapped_col.name = m.target_column.clone();
                if src_col.is_primary_key
                    || src_schema
                        .primary_keys
                        .iter()
                        .any(|pk| pk.eq_ignore_ascii_case(sc_name))
                {
                    mapped_col.is_primary_key = true;
                    pks.push(m.target_column.clone());
                }
                cols.push(mapped_col);
                continue;
            }
        }
        cols.push(rustcdc_schema::ColumnSchema {
            name: m.target_column.clone(),
            raw_column_type: "varchar(512)".to_string(),
            data_type: "varchar".to_string(),
            char_max_len: Some(512),
            numeric_precision: None,
            numeric_scale: None,
            datetime_precision: None,
            is_unsigned: false,
            nullable: true,
            default_value: None,
            default_is_expr: false,
            comment: None,
            is_primary_key: false,
            is_doris_key: false,
            pk_ordinal: None,
            auto_increment: false,
            is_generated: false,
            is_virtual_generated: false,
            is_identity: false,
            identity_always: false,
        });
    }
    TableSchema {
        database: src_schema.database.clone(),
        table: src_schema.table.clone(),
        columns: cols,
        primary_keys: pks,
        unique_keys: vec![],
        comment: src_schema.comment.clone(),
        table_model: src_schema.table_model.clone(),
    }
}

pub(super) struct TableEventBuffer {
    pub(super) events: Vec<(DmlOp, RowRecord)>,
    pub(super) bytes: usize,
}

pub(super) struct DrainedFlushBatch {
    pub(super) tables: HashMap<String, Vec<(DmlOp, RowRecord)>>,
    pub(super) pos: Option<BinlogPosition>,
    pub(super) oldest_read_ts_ms: Option<i64>,
}

pub(super) struct Precommitted2PcTable {
    pub(super) key: String,
    pub(super) events: Vec<(DmlOp, RowRecord)>,
    /// `(target_db, target_table, txn_id, label)`
    pub(super) txns: Vec<(String, String, i64, String)>,
}

/// Write-rarely / read-often deterministic skip state for `MysqlBinlogConsumer::with_row_skip_predicate`.
/// Replaces racy `try_lock()` calls on hot `tokio::sync::Mutex` locks so isolated (`PausedError`)
/// or already-committed tables NEVER slip through during flush contention (CORE-P0-1 / ENG-P1-1).
#[derive(Debug, Default, Clone)]
pub(crate) struct RowSkipSnapshot {
    pub(crate) deferred_cutoffs: HashMap<String, BinlogPosition>,
    pub(crate) paused_tables: HashSet<String>,
    pub(crate) catching_up_tables: HashSet<String>,
    pub(crate) committed_positions: HashMap<String, BinlogPosition>,
}

impl RowSkipSnapshot {
    pub(crate) fn should_skip_row(
        &self,
        lkey: &str,
        pos: &BinlogPosition,
        tx_gtid: Option<&(String, u64)>,
    ) -> bool {
        if self.paused_tables.contains(lkey) || self.catching_up_tables.contains(lkey) {
            return true;
        }
        if let Some(wm) = self.deferred_cutoffs.get(lkey) {
            if is_tx_already_committed(tx_gtid, pos, wm) {
                return true;
            }
        }
        if let Some(cpos) = self.committed_positions.get(lkey) {
            if is_tx_already_committed(tx_gtid, pos, cpos) {
                return true;
            }
        }
        false
    }
}

pub(super) type SharedRowSkip = Arc<StdRwLock<RowSkipSnapshot>>;

pub(super) fn sync_row_skip_from_checkpoint(row_skip: &SharedRowSkip, cp: &CheckpointState) {
    if let Ok(mut snap) = row_skip.write() {
        snap.paused_tables.clear();
        snap.committed_positions.clear();
        for (k, t) in &cp.tables {
            let lkey = k.to_ascii_lowercase();
            if matches!(
                t.stage,
                TableStage::PausedError
                    | TableStage::Failed
                    | TableStage::PendingSnapshot
                    | TableStage::Snapshotting
            ) {
                snap.paused_tables.insert(lkey);
            } else if t.stage == TableStage::Streaming {
                if let Some(ref cpos) = t.committed_pos {
                    snap.committed_positions.insert(lkey, cpos.clone());
                }
            }
        }
    }
}

pub(super) fn sync_row_skip_from_buffers(row_skip: &SharedRowSkip, bstate: &PendingBufferState) {
    if let Ok(mut snap) = row_skip.write() {
        snap.deferred_cutoffs = bstate.deferred_cutoff_watermarks.clone();
    }
}

pub(super) fn set_table_catching_up(row_skip: &SharedRowSkip, lkey: &str, active: bool) {
    if let Ok(mut snap) = row_skip.write() {
        if active {
            snap.catching_up_tables.insert(lkey.to_string());
        } else {
            snap.catching_up_tables.remove(lkey);
        }
    }
}

pub(crate) fn is_table_effective_append(
    target_engine: EngineType,
    write_mode: WriteMode,
    target_is_unique: bool,
) -> bool {
    write_mode == WriteMode::Append
        || (target_engine == EngineType::Doris && !target_is_unique)
}

pub(crate) fn allow_non_idempotent_append_snapshot(config: &RealtimeTaskConfig) -> bool {
    [
        &config.source.advanced_params,
        &config.target.advanced_params,
        &config.runtime.advanced_params,
    ]
    .into_iter()
    .filter_map(|m| m.get("allow-non-idempotent-append-snapshot"))
    .any(|v| v.trim().eq_ignore_ascii_case("true"))
}

/// Validates Phase 1 -> Phase 2 handoff safety for non-idempotent Append / Doris DUPLICATE KEY tables (CORE-P0-12).
/// - When `low_wm == high_wm` (zero binlog activity during table snapshot), returns `Ok(Some(high_wm))`
///   for an exact duplicate-free handoff.
/// - When concurrent writes occurred (`low_wm != high_wm`):
///   - If `allow_non_idempotent` is true, returns `Ok(Some(low_wm))` (narrowing duplicate window from T0 to [low_wm, high_wm]).
///   - Otherwise fails fast with `FATAL_POLICY_ERROR` instead of silently duplicating in-flight rows permanently.
pub(crate) fn resolve_append_snapshot_committed_pos(
    effective_append: bool,
    allow_non_idempotent: bool,
    low_wm: Option<&BinlogPosition>,
    high_wm: Option<&BinlogPosition>,
    table_label: &str,
) -> Result<Option<BinlogPosition>> {
    if !effective_append {
        return Ok(None);
    }
    match (low_wm, high_wm) {
        (Some(l), Some(h)) if l == h => Ok(Some(h.clone())),
        (Some(l), Some(_)) if allow_non_idempotent => Ok(Some(l.clone())),
        (_, _) if allow_non_idempotent => Ok(low_wm.cloned()),
        _ => Err(anyhow!(
            "{} 全量+增量同步在非幂等 Append / Doris DUPLICATE KEY 目标表 ({}) 上检测到快照期间源库存在并发写入 (low_wm != high_wm)，无锁快照叠加 Binlog 重放会产生永久重复行；请改用 Unique Key/主键 Upsert 模式、改用仅增量模式，或确认可接受窗口重复后在高级参数配置 allow-non-idempotent-append-snapshot=true",
            FATAL_POLICY_PREFIX,
            table_label
        )),
    }
}

/// Resolves an incoming `(source_db, source_table)` case-insensitively to the canonical
/// checkpoint key, lowercase lookup key, and canonical `(db, table)` names (ENG-P1-4).
pub(super) fn resolve_canonical_table_key(
    cp: &CheckpointState,
    schemas: &SharedSchemas,
    source_db: &str,
    source_table: &str,
) -> (String, String, String, String) {
    let lkey = table_lookup_key(source_db, source_table);
    if let Some(m) = schemas.read().ok().and_then(|g| g.get(&lkey).cloned()) {
        let schema_key = CheckpointState::table_key(&m.source_db, &m.source_table);
        let cp_key = if cp.tables.contains_key(&schema_key) {
            schema_key
        } else {
            cp.tables
                .keys()
                .find(|k| k.eq_ignore_ascii_case(&lkey))
                .cloned()
                .unwrap_or(schema_key)
        };
        return (cp_key, lkey, m.source_db, m.source_table);
    }
    if let Some((existing_key, t)) = cp
        .tables
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case(&lkey))
    {
        return (
            existing_key.clone(),
            lkey,
            t.source_db.clone(),
            t.source_table.clone(),
        );
    }
    (
        CheckpointState::table_key(source_db, source_table),
        lkey,
        source_db.to_string(),
        source_table.to_string(),
    )
}

/// Builds post-snapshot auto-reconcile pairs with `target_where_clause` scoped by enabled
/// system metadata columns (`__src_ds_id__` / `__src_db__` / `__src_table__`) whenever
/// multi-source or sharded source tables merge into a shared target table (ENG-P1-10).
pub(super) fn build_realtime_reconcile_pairs(
    source_ds_id: i64,
    target_engine: EngineType,
    metas: &[TableRuntimeMeta],
    config: &RealtimeTaskConfig,
) -> Vec<ReconcileTablePair> {
    let is_multi_source = !config.source.extra_data_source_ids.is_empty()
        || (config.target.system_metadata.enabled
            && config.target.system_metadata.include_source_ds_id);

    let mut target_fanin: HashMap<(String, String), usize> = HashMap::new();
    let mut target_dbs: HashMap<(String, String), HashSet<String>> = HashMap::new();
    let mut target_tbls: HashMap<(String, String), HashSet<String>> = HashMap::new();
    for m in metas {
        let tkey = (
            m.target_db.to_ascii_lowercase(),
            m.target_table.to_ascii_lowercase(),
        );
        *target_fanin.entry(tkey.clone()).or_insert(0) += 1;
        target_dbs
            .entry(tkey.clone())
            .or_default()
            .insert(m.source_db.to_ascii_lowercase());
        target_tbls
            .entry(tkey)
            .or_default()
            .insert(m.source_table.to_ascii_lowercase());
    }

    let quote_tgt_col = |raw_col: &str| {
        let cased = apply_case(raw_col, config.target.case_strategy);
        if target_engine.is_postgres_protocol() || target_engine == EngineType::Rustsql {
            format!("\"{}\"", cased.replace('"', "\"\""))
        } else if target_engine == EngineType::Sqlserver {
            format!("[{}]", cased.replace(']', "]]"))
        } else {
            format!("`{}`", cased.replace('`', "``"))
        }
    };
    let quote_sql_str = |v: &str| {
        if target_engine.is_postgres_protocol()
            || matches!(target_engine, EngineType::Sqlserver | EngineType::Rustsql)
        {
            format!("'{}'", v.replace('\'', "''"))
        } else {
            format!("'{}'", v.replace('\\', "\\\\").replace('\'', "''"))
        }
    };

    metas
        .iter()
        .filter(|m| {
            !config.reconcile.table_overrides.iter().any(|ov| {
                !ov.enabled
                    && ov.source_db.eq_ignore_ascii_case(&m.source_db)
                    && ov.source_table.eq_ignore_ascii_case(&m.source_table)
            })
        })
        .map(|m| {
            let rec_ov = config.reconcile.table_overrides.iter().find(|ov| {
                ov.source_db.eq_ignore_ascii_case(&m.source_db)
                    && ov.source_table.eq_ignore_ascii_case(&m.source_table)
            });
            let pks = rec_ov
                .filter(|ov| !ov.sync_primary_keys.is_empty())
                .map(|ov| ov.sync_primary_keys.clone())
                .unwrap_or_else(|| m.target_schema.primary_keys.clone());
            let tkey = (
                m.target_db.to_ascii_lowercase(),
                m.target_table.to_ascii_lowercase(),
            );
            let is_merged_target = target_fanin.get(&tkey).copied().unwrap_or(1) > 1;
            let target_where_clause = if config.target.system_metadata.enabled
                && (is_multi_source || is_merged_target)
            {
                let mut preds: Vec<String> = Vec::new();
                if is_multi_source && config.target.system_metadata.include_source_ds_id {
                    preds.push(format!(
                        "{} = {}",
                        quote_tgt_col("__src_ds_id__"),
                        source_ds_id
                    ));
                }
                if is_merged_target
                    && config.target.system_metadata.include_source_db
                    && target_dbs
                        .get(&tkey)
                        .map(|s| s.len() > 1)
                        .unwrap_or(false)
                {
                    preds.push(format!(
                        "{} = {}",
                        quote_tgt_col("__src_db__"),
                        quote_sql_str(&m.source_db)
                    ));
                }
                if is_merged_target
                    && config.target.system_metadata.include_source_table
                    && target_tbls
                        .get(&tkey)
                        .map(|s| s.len() > 1)
                        .unwrap_or(false)
                {
                    preds.push(format!(
                        "{} = {}",
                        quote_tgt_col("__src_table__"),
                        quote_sql_str(&m.source_table)
                    ));
                }
                if preds.is_empty() {
                    None
                } else {
                    Some(preds.join(" AND "))
                }
            } else {
                None
            };
            let combine_where = |a: Option<String>, b: Option<&str>| -> Option<String> {
                let pa = a.map(|s| s.trim().to_string()).filter(|s| !s.is_empty());
                let pb = b.map(|s| s.trim().to_string()).filter(|s| !s.is_empty());
                match (pa, pb) {
                    (Some(x), Some(y)) => Some(format!("({}) AND ({})", x, y)),
                    (Some(x), None) => Some(x),
                    (None, Some(y)) => Some(y),
                    (None, None) => None,
                }
            };
            let source_where = combine_where(
                m.override_cfg.as_ref().and_then(|o| o.where_filter.clone()),
                config.reconcile.source_filter.as_deref(),
            );
            let final_target_where = combine_where(
                target_where_clause,
                config.reconcile.target_filter.as_deref(),
            );
            let multi_ds_unisolated = !config.source.extra_data_source_ids.is_empty()
                && !(config.target.system_metadata.enabled
                    && config.target.system_metadata.include_source_ds_id);
            let multi_db_unisolated = is_merged_target
                && target_dbs.get(&tkey).is_some_and(|s| s.len() > 1)
                && !(config.target.system_metadata.enabled
                    && config.target.system_metadata.include_source_db);
            let multi_tbl_unisolated = is_merged_target
                && target_tbls.get(&tkey).is_some_and(|s| s.len() > 1)
                && !(config.target.system_metadata.enabled
                    && config.target.system_metadata.include_source_table);
            let unisolated_fanin =
                multi_ds_unisolated || multi_db_unisolated || multi_tbl_unisolated;
            ReconcileTablePair {
                source_db: m.source_db.clone(),
                source_table: m.source_table.clone(),
                target_db: m.target_db.clone(),
                target_table: m.target_table.clone(),
                where_clause: source_where,
                target_where_clause: final_target_where,
                primary_keys: pks,
                mode_override: rec_ov.and_then(|ov| ov.mode),
                excluded_columns: m
                    .override_cfg
                    .as_ref()
                    .map(|o| o.excluded_columns.clone())
                    .unwrap_or_default(),
                field_mappings: m.effective_field_mappings.clone(),
                unisolated_fanin,
            }
        })
        .collect()
}


/// - In GTID mode, tests the transaction's exact `(uuid, gno)` against `committed_pos.gtid_set`
///   instead of comparing a stale buffered/heartbeat GTID superset (CORE-P0-01).
/// - In file/pos mode, tests `tx_pos <= committed_pos`.
pub(crate) fn is_tx_already_committed(
    tx_gtid: Option<&(String, u64)>,
    tx_pos: &BinlogPosition,
    committed_pos: &BinlogPosition,
) -> bool {
    if let (Some((uuid, gno)), Some(comm_gtid)) = (
        tx_gtid,
        committed_pos
            .gtid_set
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty()),
    ) {
        return gtid_set_contains_tx(comm_gtid, uuid, *gno);
    }
    matches!(
        tx_pos.cmp_file_pos(committed_pos),
        Some(std::cmp::Ordering::Less | std::cmp::Ordering::Equal)
    )
}

/// Derives a collision-resistant MySQL replication `server_id` in `900_000..=998_999`
/// for per-table catch-up streams, mixing `(task_id, source_ds_id)` so multi-source shards
/// on the same MySQL cluster never collide.
pub(crate) fn derive_catchup_server_id(task_id: i64, source_ds_id: i64) -> u32 {
    let mut hash: u64 = 0xcbf29ce484222325;
    for b in task_id
        .to_le_bytes()
        .into_iter()
        .chain(source_ds_id.to_le_bytes())
    {
        hash ^= b as u64;
        hash = hash.wrapping_mul(0x100000001b3);
    }
    900_000 + (hash % 99_000) as u32
}

pub(crate) type DeferredCdcEvent = (Option<(String, u64)>, Option<BinlogPosition>, DmlOp, RowRecord);

/// Filters deferred CDC events captured during dynamic snapshot/resnapshot so lagged
/// historical events older than or equal to `snap_low_wm` are never replayed over fresh snapshot rows.
#[cfg(test)]
pub(crate) fn filter_deferred_after_watermark(
    deferred: Vec<DeferredCdcEvent>,
    snap_low_wm: &BinlogPosition,
) -> Vec<(DmlOp, RowRecord)> {
    filter_deferred_after_watermark_with_max_pos(deferred, snap_low_wm).0
}

pub(crate) fn filter_deferred_after_watermark_with_max_pos(
    deferred: Vec<DeferredCdcEvent>,
    snap_low_wm: &BinlogPosition,
) -> (Vec<(DmlOp, RowRecord)>, Option<BinlogPosition>) {
    let mut out = Vec::with_capacity(deferred.len());
    let mut max_pos: Option<BinlogPosition> = None;
    for (tx_gtid, tx_pos, op, row) in deferred {
        if let Some(ref pos) = tx_pos {
            if is_tx_already_committed(tx_gtid.as_ref(), pos, snap_low_wm) {
                continue;
            }
            max_pos = Some(match max_pos {
                None => pos.clone(),
                Some(prev) => max_binlog_pos(Some(pos), &prev, &prev),
            });
        }
        out.push((op, row));
    }
    (out, max_pos)
}

/// Selects the later of `latest_pos` and `snap_low_wm` as a table's committed position
/// after a dynamic snapshot + deferred replay finishes.
#[cfg(test)]
pub(crate) fn advance_committed_pos_with_watermark(
    latest_pos: Option<BinlogPosition>,
    snap_low_wm: BinlogPosition,
) -> BinlogPosition {
    match latest_pos {
        Some(lp) if lp.has_reached(&snap_low_wm) => lp,
        _ => snap_low_wm,
    }
}

/// Adaptive per-batch backoff for background dynamic snapshots (`AddTables` / `ResnapshotTable`)
/// when the live incremental stream is experiencing replication lag, so existing tables keep
/// priority on Doris/MySQL I/O without starving the snapshot.
pub(crate) fn compute_dynamic_snapshot_yield_ms(live_lag_ms: i64) -> u64 {
    if live_lag_ms < 5_000 {
        0
    } else if live_lag_ms < 15_000 {
        150
    } else if live_lag_ms < 30_000 {
        400
    } else {
        800
    }
}

/// Yields the calling background snapshot/catchup task briefly when live incremental lag is elevated.
pub(super) async fn maybe_yield_for_incremental_lag(
    metrics: &SharedMetrics,
    stop_rx: &mut watch::Receiver<bool>,
) -> Result<()> {
    let live_lag_ms = metrics.compute_live_business_lag_ms("running_incremental");
    let delay_ms = compute_dynamic_snapshot_yield_ms(live_lag_ms);
    if delay_ms == 0 {
        return Ok(());
    }
    tokio::select! {
        biased;
        _ = stop_rx.changed() => {
            if *stop_rx.borrow() {
                return Err(anyhow!("STOP_SIGNAL"));
            }
        }
        _ = tokio::time::sleep(Duration::from_millis(delay_ms)) => {}
    }
    Ok(())
}

/// Determines whether a dynamic snapshot needs a directed single-table Binlog catch-up
/// `(snap_low_wm, stream_pos]` before handing over to the live stream.
/// Returns `None` when the main stream has not yet advanced past `snap_low_wm` (the snapshot
/// already covers everything up to `snap_low_wm`, so `committed_pos = snap_low_wm` suffices).
pub(crate) fn resolve_dynamic_catchup_bound(
    stream_pos: Option<&BinlogPosition>,
    snap_low_wm: &BinlogPosition,
) -> Option<BinlogPosition> {
    let sp = stream_pos?;
    if snap_low_wm.has_reached(sp) {
        None
    } else {
        Some(sp.clone())
    }
}


/// Unified lock-protected buffer combining per-table CDC events, incremental O(1) byte/row
/// counters, exact matching `latest_pos`, bounded deferred queues for dynamic snapshot/recover,
/// and active low-watermarks pinning global checkpoint persistence (P0-4).
#[derive(Default)]
pub(super) struct PendingBufferState {
    pub(super) tables: HashMap<String, TableEventBuffer>,
    pub(super) total_rows: usize,
    pub(super) total_bytes: usize,
    pub(super) latest_pos: Option<BinlogPosition>,
    pub(super) oldest_read_ts_ms: Option<i64>,
    pub(super) deferred_snapshotting: HashMap<String, Vec<DeferredCdcEvent>>,
    pub(super) deferred_rows: usize,
    pub(super) deferred_bytes: usize,
    pub(super) active_low_watermarks: HashMap<String, BinlogPosition>,
    /// Lowercase `db.table` -> snapshot/catchup cutoff watermark (`snap_low_wm` / `catchup_end`).
    /// Events & DDLs at or before this position are already covered by the fresh snapshot/catchup
    /// and MUST be skipped before column-count validation and DDL replay (CORE-P0-7).
    pub(super) deferred_cutoff_watermarks: HashMap<String, BinlogPosition>,
    /// First binlog position observed at or after `CheckpointState::timestamp_filter_ms`.
    /// Persisted `timestamp_filter_ms` is cleared only once `cp.binlog` durably reaches this pos.
    pub(super) timestamp_cutoff_reached_pos: Option<BinlogPosition>,
}

impl PendingBufferState {
    pub(super) fn record_timestamp_cutoff_reached(&mut self, pos: &BinlogPosition) {
        if self.timestamp_cutoff_reached_pos.is_none() {
            self.timestamp_cutoff_reached_pos = Some(pos.clone());
        }
    }

    pub(super) fn is_empty(&self) -> bool {
        self.total_rows == 0
    }

    pub(super) fn push_deferred(
        &mut self,
        key: &str,
        tx_gtid: Option<(String, u64)>,
        tx_pos: Option<BinlogPosition>,
        op: DmlOp,
        row: RowRecord,
    ) -> Result<bool> {
        let Some(def_vec) = self.deferred_snapshotting.get_mut(key) else {
            return Ok(false);
        };
        let row_bytes = estimate_row_bytes(&row);
        if self.deferred_rows.saturating_add(1) > MAX_DEFERRED_ROWS
            || self.deferred_bytes.saturating_add(row_bytes) > MAX_DEFERRED_BYTES
        {
            return Err(anyhow!(
                "{} 动态快照/单表恢复暂存队列超过内存硬上限 (rows={}/{}, bytes={}/{})，已中止以防 OOM",
                FATAL_POLICY_PREFIX,
                self.deferred_rows,
                MAX_DEFERRED_ROWS,
                self.deferred_bytes,
                MAX_DEFERRED_BYTES
            ));
        }
        def_vec.push((tx_gtid, tx_pos, op, row));
        self.deferred_rows = self.deferred_rows.saturating_add(1);
        self.deferred_bytes = self.deferred_bytes.saturating_add(row_bytes);
        Ok(true)
    }

    pub(super) fn take_deferred(&mut self, key: &str) -> Vec<DeferredCdcEvent> {
        let removed = self.deferred_snapshotting.remove(key).unwrap_or_default();
        let rem_bytes: usize = removed.iter().map(|(_, _, _, r)| estimate_row_bytes(r)).sum();
        self.deferred_rows = self.deferred_rows.saturating_sub(removed.len());
        self.deferred_bytes = self.deferred_bytes.saturating_sub(rem_bytes);
        removed
    }

    /// Drains currently queued deferred events for `key` WITHOUT removing the slot from
    /// `deferred_snapshotting`, so concurrent binlog events keep routing to the deferred queue
    /// until the final atomic transition inside `buffers.lock()` (CORE-P0-9).
    pub(super) fn drain_deferred_keep_slot(&mut self, key: &str) -> Vec<DeferredCdcEvent> {
        let drained = self
            .deferred_snapshotting
            .get_mut(key)
            .map(std::mem::take)
            .unwrap_or_default();
        let rem_bytes: usize = drained.iter().map(|(_, _, _, r)| estimate_row_bytes(r)).sum();
        self.deferred_rows = self.deferred_rows.saturating_sub(drained.len());
        self.deferred_bytes = self.deferred_bytes.saturating_sub(rem_bytes);
        drained
    }

    pub(super) fn push_event(
        &mut self,
        key: String,
        op: DmlOp,
        row: RowRecord,
        read_ts_ms: i64,
    ) -> (usize, usize, usize, usize) {
        let row_bytes = estimate_row_bytes(&row);
        let entry = self.tables.entry(key).or_insert_with(|| TableEventBuffer {
            events: Vec::new(),
            bytes: 0,
        });
        entry.events.push((op, row));
        entry.bytes = entry.bytes.saturating_add(row_bytes);
        self.total_rows = self.total_rows.saturating_add(1);
        self.total_bytes = self.total_bytes.saturating_add(row_bytes);
        self.oldest_read_ts_ms = Some(
            self.oldest_read_ts_ms
                .map(|prev| prev.min(read_ts_ms))
                .unwrap_or(read_ts_ms),
        );
        (entry.events.len(), entry.bytes, self.total_rows, self.total_bytes)
    }

    pub(super) fn drain_for_flush(&mut self) -> DrainedFlushBatch {
        let mut drained = HashMap::with_capacity(self.tables.len());
        for (k, buf) in self.tables.drain() {
            if !buf.events.is_empty() {
                drained.insert(k, buf.events);
            }
        }
        self.total_rows = 0;
        self.total_bytes = 0;
        let pos = self.latest_pos.take();
        let oldest_read_ts_ms = self.oldest_read_ts_ms.take();
        DrainedFlushBatch {
            tables: drained,
            pos,
            oldest_read_ts_ms,
        }
    }

    pub(super) fn restore_failed(
        &mut self,
        failed: Vec<(String, Vec<(DmlOp, RowRecord)>)>,
        old_pos: Option<BinlogPosition>,
        old_read_ts: Option<i64>,
    ) {
        for (key, mut evs) in failed {
            if evs.is_empty() {
                continue;
            }
            let added_rows = evs.len();
            let added_bytes: usize = evs.iter().map(|(_, r)| estimate_row_bytes(r)).sum();
            if let Some(newer) = self.tables.remove(&key) {
                let total_b = added_bytes.saturating_add(newer.bytes);
                evs.extend(newer.events);
                self.tables.insert(
                    key,
                    TableEventBuffer {
                        events: evs,
                        bytes: total_b,
                    },
                );
            } else {
                self.tables.insert(
                    key,
                    TableEventBuffer {
                        events: evs,
                        bytes: added_bytes,
                    },
                );
            }
            self.total_rows = self.total_rows.saturating_add(added_rows);
            self.total_bytes = self.total_bytes.saturating_add(added_bytes);
        }
        if self.latest_pos.is_none() {
            self.latest_pos = old_pos;
        }
        if let Some(ts) = old_read_ts {
            self.oldest_read_ts_ms = Some(
                self.oldest_read_ts_ms
                    .map(|cur| cur.min(ts))
                    .unwrap_or(ts),
            );
        }
    }

    pub(super) fn clear_active(&mut self) {
        self.tables.clear();
        self.total_rows = 0;
        self.total_bytes = 0;
        self.latest_pos = None;
        self.oldest_read_ts_ms = None;
    }
}

pub(super) type SharedBuffers = Arc<Mutex<PendingBufferState>>;
pub(super) type SharedSchemas = Arc<StdRwLock<HashMap<String, TableRuntimeMeta>>>;

#[derive(Debug, Default)]
pub(super) struct FlushOutcome {
    pub(super) committed_pos: Option<BinlogPosition>,
    pub(super) oldest_read_ts_ms: Option<i64>,
    pub(super) had_data: bool,
}

/// Reference-counted completion receipt for durable dynamic table command files.
/// Uses `watch::channel(false)` so `wait()` is completely immune to lost wakeups (CORE-P1-6).
#[derive(Debug, Clone)]
pub struct DynamicCommandAck {
    remaining: Arc<std::sync::atomic::AtomicUsize>,
    done_tx: Arc<watch::Sender<bool>>,
    done_rx: watch::Receiver<bool>,
    failed: Arc<AtomicBool>,
}

/// Separate waiter handle that does NOT own `done_tx`, so if all consumers drop their
/// `DynamicCommandAck` clones without calling `complete()` or `fail()`, `wait()` immediately
/// wakes up and returns `false` instead of hanging forever (ENG-P1-11).
#[derive(Debug, Clone)]
pub struct DynamicCommandWaiter {
    done_rx: watch::Receiver<bool>,
    failed: Arc<AtomicBool>,
}

impl DynamicCommandWaiter {
    pub async fn wait(&self) -> bool {
        let mut rx = self.done_rx.clone();
        let ok = match rx.wait_for(|&done| done).await {
            Ok(_) => !self.failed.load(Ordering::Acquire),
            Err(_) => false,
        };
        ok
    }
}

impl DynamicCommandAck {
    pub fn new(expected_consumers: usize) -> Self {
        let (ack, _waiter) = Self::channel(expected_consumers);
        ack
    }

    pub fn channel(expected_consumers: usize) -> (Self, DynamicCommandWaiter) {
        let (done_tx, done_rx) = watch::channel(false);
        let failed = Arc::new(AtomicBool::new(false));
        let waiter = DynamicCommandWaiter {
            done_rx: done_rx.clone(),
            failed: failed.clone(),
        };
        let ack = Self {
            remaining: Arc::new(std::sync::atomic::AtomicUsize::new(expected_consumers.max(1))),
            done_tx: Arc::new(done_tx),
            done_rx,
            failed,
        };
        (ack, waiter)
    }

    pub fn complete(&self) {
        let prev = self.remaining.fetch_sub(1, Ordering::AcqRel);
        if prev <= 1 {
            let _ = self.done_tx.send(true);
        }
    }

    pub fn fail(&self) {
        self.failed.store(true, Ordering::Release);
        let _ = self.done_tx.send(true);
    }

    pub fn is_failed(&self) -> bool {
        self.failed.load(Ordering::Acquire)
    }

    pub async fn wait(&self) {
        let mut rx = self.done_rx.clone();
        let _ = rx.wait_for(|&done| done).await;
    }
}

/// Dynamic runtime control command delivered to a running realtime worker.
#[derive(Debug, Clone)]
pub enum DynamicTableCommand {
    AddTables(Vec<(String, String)>),
    RecoverTable { source_db: String, source_table: String },
    ResnapshotTable { source_db: String, source_table: String },
    Tracked {
        command: Box<DynamicTableCommand>,
        ack: DynamicCommandAck,
    },
}

impl DynamicTableCommand {
    pub(super) fn into_parts(self) -> (Self, Option<DynamicCommandAck>) {
        match self {
            Self::Tracked { command, ack } => {
                let (inner, _) = command.into_parts();
                (inner, Some(ack))
            }
            other => (other, None),
        }
    }
}

#[derive(Debug, Clone)]
pub(super) struct TableRuntimeMeta {
    pub(super) source_db: String,
    pub(super) source_table: String,
    pub(super) target_db: String,
    pub(super) target_table: String,
    pub(super) source_schema: TableSchema,
    pub(super) target_schema: TableSchema,
    pub(super) target_is_unique: bool,
    pub(super) override_cfg: Option<TableMappingOverride>,
    pub(super) effective_field_mappings: Vec<FieldMappingItem>,
    pub(super) row_filter: Option<RowFilterExpr>,
    /// Latest binlog position at which live DDL evolved this table's cached schema (ENG-06).
    pub(super) last_ddl_pos: Option<BinlogPosition>,
}

/// Remaps synthetic binlog column names (`col_0`, `col_1`, ...) to real source schema column names.
pub(super) fn remap_synthetic_row(raw: RowRecord, source_schema: &TableSchema) -> RowRecord {
    if raw.columns.first().is_some_and(|c| c.starts_with("col_"))
        && !source_schema.columns.is_empty()
    {
        let cols: Vec<String> = raw
            .columns
            .iter()
            .map(|c| {
                c.strip_prefix("col_")
                    .and_then(|s| s.parse::<usize>().ok())
                    .and_then(|ord| source_schema.columns.get(ord))
                    .map(|sc| sc.name.clone())
                    .unwrap_or_else(|| c.clone())
            })
            .collect();
        RowRecord {
            columns: cols,
            values: raw.values,
        }
    } else {
        raw
    }
}

/// Hydrates a driving-table CDC row via `override_cfg.custom_sql` reusing the existing `MysqlClient`
/// pool, supporting composite PKs, and converting `DmlOp::Update` -> `DmlOp::Delete` when the row
/// leaves the DQL filter (ENG-15 / ENG-23). Returns `Ok(None)` when an `Insert` does not match.
pub(super) async fn hydrate_realtime_dql_row(
    src_mysql: &MysqlClient,
    source_engine: EngineType,
    meta: &TableRuntimeMeta,
    effective_op: DmlOp,
    filtered_row: RowRecord,
) -> Result<Option<(DmlOp, RowRecord)>> {
    if effective_op == DmlOp::Delete {
        return Ok(Some((effective_op, filtered_row)));
    }
    let Some(custom_sql) = meta
        .override_cfg
        .as_ref()
        .and_then(|o| o.custom_sql.as_deref())
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return Ok(Some((effective_op, filtered_row)));
    };
    let explicit_pks: Vec<&str> = meta
        .override_cfg
        .as_ref()
        .and_then(|o| o.custom_sql_pk_column.as_deref())
        .map(|raw| {
            raw.split(',')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .collect()
        })
        .unwrap_or_default();
    let pk_cols: Vec<&str> = if !explicit_pks.is_empty() {
        explicit_pks
    } else {
        meta.source_schema
            .primary_keys
            .iter()
            .map(String::as_str)
            .collect()
    };
    if pk_cols.is_empty() {
        return Ok(Some((effective_op, filtered_row)));
    }
    let mut owned_pairs: Vec<(String, String)> = Vec::with_capacity(pk_cols.len());
    for pk_c in &pk_cols {
        let Some(val) = filtered_row.get(pk_c).and_then(|v| v.to_display_string()) else {
            return Ok(Some((effective_op, filtered_row)));
        };
        owned_pairs.push(((*pk_c).to_string(), val));
    }
    let borrowed: Vec<(&str, &str)> = owned_pairs
        .iter()
        .map(|(k, v)| (k.as_str(), v.as_str()))
        .collect();
    match crate::custom_sql::hydrate_dql_row_by_pk_with_mysql(
        src_mysql,
        source_engine,
        custom_sql,
        &borrowed,
    )
    .await?
    {
        Some(hydrated) => Ok(Some((effective_op, hydrated))),
        None => {
            if effective_op == DmlOp::Update {
                // Row no longer satisfies the DQL filter/JOIN after UPDATE -> delete from target!
                Ok(Some((DmlOp::Delete, filtered_row)))
            } else {
                Ok(None)
            }
        }
    }
}

#[derive(Clone)]
pub(super) enum RealtimeSinkClient {
    Doris {
        loader: DorisStreamLoader,
        sql: DorisSqlClient,
    },
    Mysql(MysqlClient),
    Generic {
        sink: Arc<dyn BatchSink>,
        catalog: Arc<dyn CatalogClient>,
    },
}

impl RealtimeSinkClient {
    pub(super) fn connect(
        ds: &DataSourceSpec,
        adv: &EffectiveAdvancedParams,
        timezone: &str,
    ) -> Result<Self> {
        match ds.engine_type {
            EngineType::Doris => Ok(Self::Doris {
                loader: DorisStreamLoader::new(ds.clone(), adv)?,
                sql: DorisSqlClient::connect(ds, adv)?,
            }),
            EngineType::Mysql => Ok(Self::Mysql(MysqlClient::connect(ds, adv, timezone)?)),
            other => {
                let reg = build_default_registry();
                let factory = reg.get(other)?;
                let sink = factory.create_batch_sink(ds, adv)?;
                let catalog = factory.create_catalog(ds, adv)?;
                Ok(Self::Generic { sink, catalog })
            }
        }
    }
}

