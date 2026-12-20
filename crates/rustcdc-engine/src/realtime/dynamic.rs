use super::*;

fn build_rebuild_temp_table_name(target_table: &str, marker: &str, unique_tag: &str) -> String {
    let clean_tag: String = unique_tag
        .chars()
        .filter(|c| c.is_ascii_alphanumeric())
        .take(8)
        .collect();
    let tag = if clean_tag.is_empty() {
        "00000000".to_string()
    } else {
        clean_tag.to_ascii_lowercase()
    };
    let suffix = format!("__rcdc_{}_{}", marker, tag);
    let max_len = rustcdc_schema::MAX_MYSQL_DORIS_IDENT_LEN;
    let budget = max_len.saturating_sub(suffix.len());
    let mut cut = 0usize;
    for (idx, ch) in target_table.char_indices() {
        let next = idx + ch.len_utf8();
        if next > budget {
            break;
        }
        cut = next;
    }
    let prefix = if cut == 0 { "t" } else { &target_table[..cut] };
    format!("{}{}", prefix, suffix)
}

/// Generates a <= 64-byte same-database shadow table name for atomic single-table rebuild.
pub(crate) fn build_rebuild_shadow_table_name(target_table: &str, unique_tag: &str) -> String {
    build_rebuild_temp_table_name(target_table, "rb", unique_tag)
}

/// Generates a <= 64-byte same-database backup table name used during MySQL atomic RENAME swap.
pub(crate) fn build_rebuild_backup_table_name(target_table: &str, unique_tag: &str) -> String {
    build_rebuild_temp_table_name(target_table, "bk", unique_tag)
}

fn make_rebuild_unique_tag(task_id: i64, target_db: &str, target_table: &str) -> String {
    use std::hash::{Hash, Hasher};
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    task_id.hash(&mut hasher);
    target_db.to_ascii_lowercase().hash(&mut hasher);
    target_table.to_ascii_lowercase().hash(&mut hasher);
    Utc::now().timestamp_nanos_opt().unwrap_or(0).hash(&mut hasher);
    std::process::id().hash(&mut hasher);
    format!("{:08x}", (hasher.finish() & 0xffff_ffff) as u32)
}

/// Returns true when `(target_db, target_table)` is shared by multiple source shards/tables
/// (multi-source fan-in or sharded table fan-in), where atomically replacing the target table
/// during a single-table resnapshot would wipe sibling shard data.
pub(crate) fn is_shared_fanin_target_table(
    config: &RealtimeTaskConfig,
    schemas: &SharedSchemas,
    cp: &CheckpointState,
    source_db: &str,
    source_table: &str,
    target_db: &str,
    target_table: &str,
) -> bool {
    if !config.source.extra_data_source_ids.is_empty() {
        return true;
    }
    let same_src = |sdb: &str, stbl: &str| {
        sdb.eq_ignore_ascii_case(source_db) && stbl.eq_ignore_ascii_case(source_table)
    };
    let same_tgt = |tdb: &str, ttbl: &str| {
        tdb.eq_ignore_ascii_case(target_db) && ttbl.eq_ignore_ascii_case(target_table)
    };
    if cp
        .tables
        .values()
        .any(|t| !same_src(&t.source_db, &t.source_table) && same_tgt(&t.target_db, &t.target_table))
    {
        return true;
    }
    if let Ok(guard) = schemas.read() {
        if guard.values().any(|m| {
            if same_src(&m.source_db, &m.source_table) {
                return false;
            }
            let (resolved_db, resolved_tbl) =
                resolve_target_names(&m.source_db, &m.source_table, &config.target);
            same_tgt(&m.target_db, &m.target_table) || same_tgt(&resolved_db, &resolved_tbl)
        }) {
            return true;
        }
    }
    false
}

/// Returns a `RealtimeTargetConfig` whose target table mapping for `(meta.source_db, meta.source_table)`
/// points explicitly to `(meta.target_db, meta.target_table)` so catch-up DDLs during a shadow
/// rebuild apply cleanly to the shadow table instead of mutating the live table before swap.
pub(crate) fn build_catchup_target_config(
    base_target: &rustcdc_protocol::RealtimeTargetConfig,
    meta: &TableRuntimeMeta,
) -> rustcdc_protocol::RealtimeTargetConfig {
    let (resolved_db, resolved_tbl) =
        resolve_target_names(&meta.source_db, &meta.source_table, base_target);
    if resolved_db.eq_ignore_ascii_case(&meta.target_db)
        && resolved_tbl.eq_ignore_ascii_case(&meta.target_table)
    {
        return base_target.clone();
    }
    let mut patched = base_target.clone();
    if let Some(existing) = patched.table_overrides.iter_mut().find(|o| {
        o.source_db.eq_ignore_ascii_case(&meta.source_db)
            && o.source_table.eq_ignore_ascii_case(&meta.source_table)
    }) {
        existing.target_db = Some(meta.target_db.clone());
        existing.target_table = Some(meta.target_table.clone());
    } else {
        patched.table_overrides.push(TableMappingOverride {
            source_db: meta.source_db.clone(),
            source_table: meta.source_table.clone(),
            target_db: Some(meta.target_db.clone()),
            target_table: Some(meta.target_table.clone()),
            custom_primary_keys: Vec::new(),
            column_type_overrides: std::collections::BTreeMap::new(),
            excluded_columns: Vec::new(),
            buckets: None,
            where_filter: None,
            custom_sql: None,
            custom_sql_pk_column: None,
            field_mappings: Vec::new(),
        });
    }
    patched
}

async fn sink_table_exists(
    sink: &RealtimeSinkClient,
    target_db: &str,
    target_table: &str,
) -> Result<bool> {
    match sink {
        RealtimeSinkClient::Doris { sql: dc, .. } => dc.table_exists(target_db, target_table).await,
        RealtimeSinkClient::Mysql(mc) => {
            match mc.introspect_table_schema(target_db, target_table).await {
                Ok(_) => Ok(true),
                Err(e) if format!("{:#}", e).to_ascii_lowercase().contains("not found") => {
                    Ok(false)
                }
                Err(e) => Err(e),
            }
        }
        RealtimeSinkClient::Generic { catalog, .. } => Ok(catalog
            .introspect_schema(&rustcdc_protocol::ResourceId::new(target_db, target_table))
            .await
            .is_ok()),
    }
}

async fn drop_rebuild_shadow_table_best_effort(
    sink: &RealtimeSinkClient,
    target_db: &str,
    shadow_table: &str,
) {
    let sql = match sink {
        RealtimeSinkClient::Doris { .. } | RealtimeSinkClient::Mysql(_) => format!(
            "DROP TABLE IF EXISTS `{}`.`{}`",
            target_db.replace('`', "``"),
            shadow_table.replace('`', "``")
        ),
        RealtimeSinkClient::Generic { .. } => return,
    };
    let res = match sink {
        RealtimeSinkClient::Doris { sql: dc, .. } => dc.execute_sql(&sql).await,
        RealtimeSinkClient::Mysql(mc) => mc.execute_sql(&sql).await,
        RealtimeSinkClient::Generic { .. } => Ok(()),
    };
    if let Err(e) = res {
        warn!(
            "Best-effort cleanup of rebuild shadow table {}.{} failed: {}",
            target_db, shadow_table, e
        );
    }
}

async fn swap_rebuild_shadow_table_on_sink(
    sink: &RealtimeSinkClient,
    target_db: &str,
    real_table: &str,
    shadow_table: &str,
) -> Result<()> {
    if real_table.eq_ignore_ascii_case(shadow_table) {
        return Ok(());
    }
    match sink {
        RealtimeSinkClient::Doris { sql: dc, .. } => {
            let db_esc = target_db.replace('`', "``");
            let real_esc = real_table.replace('`', "``");
            let shadow_esc = shadow_table.replace('`', "``");
            if dc.table_exists(target_db, real_table).await? {
                let replace_sql = format!(
                    "ALTER TABLE `{}`.`{}` REPLACE WITH TABLE `{}` PROPERTIES('swap' = 'false')",
                    db_esc, real_esc, shadow_esc
                );
                if let Err(first_err) = dc.execute_sql(&replace_sql).await {
                    let err_cause = format_ddl_error_cause(&first_err);
                    if is_doris_table_not_normal_error(&err_cause) {
                        warn!(
                            "Doris table {}.{} is not NORMAL before atomic REPLACE; waiting and retrying once",
                            target_db, real_table
                        );
                        dc.wait_schema_change_ready(target_db, real_table, 120)
                            .await?;
                        dc.execute_sql(&replace_sql).await?;
                    } else {
                        return Err(first_err);
                    }
                }
            } else {
                let rename_sql = format!(
                    "ALTER TABLE `{}`.`{}` RENAME `{}`",
                    db_esc, shadow_esc, real_esc
                );
                dc.execute_sql(&rename_sql).await?;
            }
            Ok(())
        }
        RealtimeSinkClient::Mysql(mc) => {
            let db_esc = target_db.replace('`', "``");
            let real_esc = real_table.replace('`', "``");
            let shadow_esc = shadow_table.replace('`', "``");
            if sink_table_exists(sink, target_db, real_table).await? {
                let tag = make_rebuild_unique_tag(0, target_db, real_table);
                let bak_table = build_rebuild_backup_table_name(real_table, &tag);
                let bak_esc = bak_table.replace('`', "``");
                let swap_sql = format!(
                    "RENAME TABLE `{}`.`{}` TO `{}`.`{}`, `{}`.`{}` TO `{}`.`{}`",
                    db_esc, real_esc, db_esc, bak_esc, db_esc, shadow_esc, db_esc, real_esc
                );
                mc.execute_sql(&swap_sql).await?;
                let drop_bak = format!("DROP TABLE IF EXISTS `{}`.`{}`", db_esc, bak_esc);
                if let Err(e) = mc.execute_sql(&drop_bak).await {
                    warn!(
                        "Failed to drop MySQL post-swap backup table {}.{}: {}",
                        target_db, bak_table, e
                    );
                }
            } else {
                let rename_sql = format!(
                    "RENAME TABLE `{}`.`{}` TO `{}`.`{}`",
                    db_esc, shadow_esc, db_esc, real_esc
                );
                mc.execute_sql(&rename_sql).await?;
            }
            Ok(())
        }
        RealtimeSinkClient::Generic { .. } => Ok(()),
    }
}

/// Decides whether a single catch-up binlog event (`Transaction` or `Ddl`) should be applied
/// and whether the catch-up stream has reached `end_pos` and may stop.
///
/// Decoupling `apply` from `stop_after` prevents two silent data-loss hazards:
/// 1. Out-of-order parallel replication GTIDs (e.g. `uuid:102` logged before `uuid:100` when
///    `end_pos` is `uuid:1-100`): the out-of-range tx is skipped (`apply=false`) WITHOUT stopping
///    the stream (`stop_after=false`) until cumulative `position.has_reached(end_pos)`.
/// 2. Anonymous events / DDLs (`tx_gtid == None`) when `end_pos` is GTID-only (`file == ""`):
///    never prematurely abort catch-up before `position.has_reached(end_pos)`.
pub(super) fn decide_catchup_event(
    tx_gtid: Option<&(String, u64)>,
    position: &BinlogPosition,
    end_pos: &BinlogPosition,
) -> (bool, bool) {
    let has_end_gtid = end_pos
        .gtid_set
        .as_deref()
        .map(str::trim)
        .is_some_and(|s| !s.is_empty());

    if has_end_gtid {
        let stop_after = position.has_reached(end_pos);
        let apply = if tx_gtid.is_some() {
            is_tx_already_committed(tx_gtid, position, end_pos)
        } else if !end_pos.file.trim().is_empty() && !position.file.trim().is_empty() {
            matches!(
                position.cmp_file_pos(end_pos),
                Some(std::cmp::Ordering::Less | std::cmp::Ordering::Equal)
            )
        } else {
            !stop_after
        };
        return (apply, stop_after);
    }

    let apply = is_tx_already_committed(tx_gtid, position, end_pos);
    let stop_after = !apply || position.has_reached(end_pos);
    (apply, stop_after)
}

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
    wal_dir: &std::path::Path,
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
    // Store catchup spill files under `wal_dir` (dedicated disk, never tiny/world-readable `/tmp`)
    // and mix `source_ds.id` to avoid collisions across multi-source shards.
    let catchup_spill_dir = wal_dir.join(format!("tx_spill_catchup_{}_{}", task_id, source_ds.id));
    cleanup_stale_tx_spill_files(&catchup_spill_dir);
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
                            // Partition strictly at `end_m`: out-of-order GTIDs strictly after `end_m`
                            // are skipped without prematurely halting catch-up before `end_m` is covered.
                            let (should_apply, should_stop) =
                                decide_catchup_event(tx_gtid.as_ref(), &position, &end_m);
                            if !should_apply {
                                if is_tx_end && should_stop {
                                    let _ = ltx_m.send(true);
                                }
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
                            if is_tx_end && should_stop {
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
                            let (should_apply, should_stop) =
                                decide_catchup_event(tx_gtid.as_ref(), &position, &end_m);
                            if !should_apply {
                                if should_stop {
                                    let _ = ltx_m.send(true);
                                }
                                return Ok(());
                            }
                            let meta_snap = meta_arc.lock().await.clone();
                            let catchup_target_cfg =
                                build_catchup_target_config(&cfg_m.target, &meta_snap);
                            let ops = translate_mysql_ddl_with_target_schema(
                                &sql,
                                &schema,
                                &schema,
                                "",
                                tgt_ds_m.engine_type,
                                cfg_m.target.case_strategy,
                                &cfg_m.runtime.ddl_policy,
                                adv_m.timestamp_precision,
                                Some(&catchup_target_cfg),
                                &meta_snap.target_schema.primary_keys,
                                Some(&meta_snap.target_schema),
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
                                                        let err_s = format_ddl_error_chain(&e);
                                                        let err_cause = format_ddl_error_cause(&e);
                                                        if err_s.contains(FATAL_POLICY_PREFIX)
                                                            || evaluate_ddl_error(
                                                                cfg_m.runtime.ddl_policy.error_policy,
                                                                &err_cause,
                                                            ) != DdlErrorDecision::Ignore
                                                        {
                                                            return Err(anyhow!(
                                                                "{} 单表追平 GhostCutOver 失败 ({}.{}): {}",
                                                                FATAL_POLICY_PREFIX,
                                                                op.source_db,
                                                                op.source_table,
                                                                err_s
                                                            ));
                                                        }
                                                    }
                                                }
                                                continue;
                                            }
                                            if let Some(target_sql) = op.target_sql.as_deref() {
                                                let (ddl_res, executed_sql) =
                                                    execute_ddl_with_doris_fallbacks(
                                                        &sink_m,
                                                        tgt_ds_m.engine_type,
                                                        &op.kind,
                                                        &meta_snap.target_db,
                                                        &meta_snap.target_table,
                                                        target_sql,
                                                    )
                                                    .await;
                                                match ddl_res {
                                                    Ok(_) => {}
                                                    Err(e) => {
                                                        let err_s = format_ddl_error_chain(&e);
                                                        let err_cause = format_ddl_error_cause(&e);
                                                        let (confirmed, _) =
                                                            confirm_ddl_idempotent_replay_on_sink(
                                                                &sink_m,
                                                                &op.kind,
                                                                &meta_snap.target_db,
                                                                &meta_snap.target_table,
                                                                &executed_sql,
                                                                &err_cause,
                                                            )
                                                            .await;
                                                        if !confirmed
                                                            && evaluate_ddl_error(
                                                                cfg_m.runtime.ddl_policy.error_policy,
                                                                &err_cause,
                                                            ) != DdlErrorDecision::Ignore
                                                        {
                                                            return Err(anyhow!(
                                                                "{} 单表恢复追平应用 DDL 失败 ({}.{}): {}",
                                                                FATAL_POLICY_PREFIX,
                                                                op.source_db,
                                                                op.source_table,
                                                                err_s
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
                            if should_stop {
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
    shadow_swap_real_table: Option<&str>,
    stop_rx: watch::Receiver<bool>,
) -> Result<u64> {
    let mut fast_meta = meta.clone();
    // Open deferred capture & clear `catching_up_tables` BEFORE querying `SHOW MASTER STATUS`
    // so zero transactions committed between `master_check` and un-skipping can ever be dropped.
    let catchup_end_1 = {
        let _fl = flush_lock.lock().await;
        {
            if let Ok(mut g) = schemas.write() {
                g.insert(lkey.to_string(), fast_meta.clone());
            }
            let mut bstate = buffers.lock().await;
            bstate.deferred_snapshotting.entry(key.to_string()).or_default();
            bstate
                .active_low_watermarks
                .insert(key.to_string(), snap_low_wm.clone());
            bstate
                .deferred_cutoff_watermarks
                .insert(lkey.to_string(), snap_low_wm.clone());
            {
                let mut cp = checkpoint.lock().await;
                if let Some(t) = cp.tables.get_mut(key) {
                    if t.stage == TableStage::Snapshotting || t.stage == TableStage::PendingSnapshot
                    {
                        t.stage = TableStage::Recovering;
                    }
                }
                sync_row_skip_from_checkpoint(row_skip, &cp);
            }
            sync_row_skip_from_buffers(row_skip, &bstate);
            set_table_catching_up(row_skip, lkey, false);
        }
        let master_check = src_mysql.read_master_status().await?;
        let cur_pos = max_binlog_pos(None, &master_check, snap_low_wm);
        match resolve_dynamic_catchup_bound(Some(&cur_pos), snap_low_wm) {
            None => {
                // Idle master (`snap_low_wm >= master_check`): drain any deferred events that arrived
                // after un-skipping, atomically swap shadow table (when rebuilding), then transition
                // under `buffers -> checkpoint`.
                let mut fast_committed = snap_low_wm.clone();
                let mut fast_deferred_replayed = 0u64;
                let mut shadow_swapped = shadow_swap_real_table.is_none();
                loop {
                    if *stop_rx.borrow() {
                        return Err(anyhow!("STOP_SIGNAL: 单表快速切换被停机中断"));
                    }
                    let deferred_raw = {
                        let mut bstate = buffers.lock().await;
                        let batch = bstate.drain_deferred_keep_slot(key);
                        if batch.is_empty() {
                            if !shadow_swapped {
                                None
                            } else {
                                bstate.deferred_snapshotting.remove(key);
                                bstate.active_low_watermarks.remove(key);
                                bstate.deferred_cutoff_watermarks.remove(lkey);
                                let (final_scols, final_spks) =
                                    table_schema_to_saved_cols(&fast_meta.source_schema);
                                {
                                    let mut cp = checkpoint.lock().await;
                                    if let Some(t) = cp.tables.get_mut(key) {
                                        t.stage = TableStage::Streaming;
                                        t.target_db = fast_meta.target_db.clone();
                                        t.target_table = fast_meta.target_table.clone();
                                        t.rebuild_shadow_table = None;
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
                                        t.inc_rows =
                                            t.inc_rows.saturating_add(fast_deferred_replayed);
                                        t.committed_pos = Some(fast_committed.clone());
                                        t.source_columns = final_scols;
                                        t.source_primary_keys = final_spks;
                                    }
                                    sync_row_skip_from_checkpoint(row_skip, &cp);
                                }
                                sync_row_skip_from_buffers(row_skip, &bstate);
                                break;
                            }
                        } else {
                            Some(batch)
                        }
                    };
                    let Some(deferred_raw) = deferred_raw else {
                        if let Some(real_tbl) = shadow_swap_real_table {
                            ensure_lease_valid(control_plane)?;
                            swap_rebuild_shadow_table_on_sink(
                                sink,
                                &fast_meta.target_db,
                                real_tbl,
                                &fast_meta.target_table,
                            )
                            .await?;
                            fast_meta.target_table = real_tbl.to_string();
                            fast_meta.target_schema.table = real_tbl.to_string();
                            if let Ok(mut g) = schemas.write() {
                                g.insert(lkey.to_string(), fast_meta.clone());
                            }
                            {
                                let mut cp = checkpoint.lock().await;
                                if let Some(t) = cp.tables.get_mut(key) {
                                    t.target_table = real_tbl.to_string();
                                    t.rebuild_shadow_table = None;
                                    t.completed_chunks.clear();
                                    t.total_chunks = 0;
                                    t.snapshot_plan = None;
                                    t.snapshot_low_watermark = None;
                                    t.paused_at_pos = Some(fast_committed.clone());
                                }
                            }
                            persist_checkpoint_strict(checkpoint, persist_lock, wal, control_plane)
                                .await?;
                            shadow_swapped = true;
                        }
                        continue;
                    };
                    let (deferred, batch_max_pos) =
                        filter_deferred_after_watermark_with_max_pos(deferred_raw, snap_low_wm);
                    if !deferred.is_empty() {
                        let raw_cnt = deferred.len() as u64;
                        let folded = fold_batch_by_primary_key(
                            deferred,
                            &fast_meta.target_schema.primary_keys,
                            fold_mode,
                        );
                        write_events_to_target(
                            task_id,
                            run_id,
                            fencing_token,
                            sink,
                            &fast_meta,
                            &folded,
                            config,
                            metrics,
                            control_plane,
                            false,
                            None,
                        )
                        .await?;
                        fast_deferred_replayed = fast_deferred_replayed.saturating_add(raw_cnt);
                        if let Some(ref bpos) = batch_max_pos {
                            fast_committed =
                                max_binlog_pos(Some(bpos), &fast_committed, &fast_committed);
                        }
                    }
                }
                None
            }
            Some(end_p) => {
                // Re-arm `catching_up_tables = true` during Pass 1 so `deferred_snapshotting`
                // stays bounded during long catch-up; handover below safely re-opens deferred capture.
                let mut bstate = buffers.lock().await;
                bstate.take_deferred(key);
                bstate.deferred_cutoff_watermarks.remove(lkey);
                bstate
                    .active_low_watermarks
                    .insert(key.to_string(), snap_low_wm.clone());
                sync_row_skip_from_buffers(row_skip, &bstate);
                set_table_catching_up(row_skip, lkey, true);
                Some(end_p)
            }
        }
    };
    let Some(catchup_end_1) = catchup_end_1 else {
        persist_checkpoint_locked(checkpoint, persist_lock, wal, control_plane).await?;
        return Ok(0);
    };

    let wal_dir = wal
        .path()
        .parent()
        .unwrap_or_else(|| std::path::Path::new("."));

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
        wal_dir,
        snap_low_wm.clone(),
        catchup_end_1.clone(),
        stop_rx.clone(),
    )
    .await?;
    let mut total_replayed = replayed_p1;
    if *stop_rx.borrow() {
        return Err(anyhow!("STOP_SIGNAL: 动态快照单表追平被停机中断"));
    }

    // Airtight handover protocol (zero skip-gap, zero premature committed_pos, atomic transition):
    // 1. Publish evolved Pass-1 schema, open `deferred_snapshotting`, set `deferred_cutoff_watermarks`,
    //    and clear `catching_up_tables` FIRST so no subsequent RowsEvent is skipped.
    // 2. Capture authoritative `master_final` strictly AFTER un-skipping so every transaction
    //    `<= master_final` is replayed by Pass 2 and every transaction `> master_final` is captured.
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
            bstate
                .deferred_cutoff_watermarks
                .insert(lkey.to_string(), catchup_end_1.clone());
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
            sync_row_skip_from_buffers(row_skip, &bstate);
            set_table_catching_up(row_skip, lkey, false);
        }
        let master_final = src_mysql.read_master_status().await?;
        let h_end = max_binlog_pos(None, &master_final, &catchup_end_1);
        let mut bstate = buffers.lock().await;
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
            wal_dir,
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

    // Final atomic drain of the tiny deferred tail accumulated during Pass 2, advancing
    // `max_committed_pos` strictly from `handover_end` + replayed deferred tx positions and
    // flipping `Streaming` + `committed_pos` atomically under `buffers -> checkpoint`.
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
    let mut deferred_replayed = 0u64;
    let mut max_committed_pos = handover_end.clone();
    let mut shadow_swapped = shadow_swap_real_table.is_none();
    loop {
        if *stop_rx.borrow() {
            return Err(anyhow!("STOP_SIGNAL: 动态快照尾段切换被停机中断"));
        }
        let deferred_raw = {
            let mut bstate = buffers.lock().await;
            let batch = bstate.drain_deferred_keep_slot(key);
            if batch.is_empty() {
                if !shadow_swapped {
                    None
                } else {
                    bstate.deferred_snapshotting.remove(key);
                    bstate.active_low_watermarks.remove(key);
                    bstate.deferred_cutoff_watermarks.remove(lkey);
                    {
                        let mut cp = checkpoint.lock().await;
                        if let Some(t) = cp.tables.get_mut(key) {
                            t.stage = TableStage::Streaming;
                            t.target_db = evolved_meta.target_db.clone();
                            t.target_table = evolved_meta.target_table.clone();
                            t.rebuild_shadow_table = None;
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
                            t.inc_rows = t
                                .inc_rows
                                .saturating_add(replayed_tail_total)
                                .saturating_add(deferred_replayed);
                            t.committed_pos = Some(max_committed_pos.clone());
                            if !schema_already_newer {
                                t.source_columns = final_scols;
                                t.source_primary_keys = final_spks;
                            }
                        }
                        sync_row_skip_from_checkpoint(row_skip, &cp);
                    }
                    sync_row_skip_from_buffers(row_skip, &bstate);
                    break;
                }
            } else {
                Some(batch)
            }
        };
        let Some(deferred_raw) = deferred_raw else {
            if let Some(real_tbl) = shadow_swap_real_table {
                ensure_lease_valid(control_plane)?;
                swap_rebuild_shadow_table_on_sink(
                    sink,
                    &evolved_meta.target_db,
                    real_tbl,
                    &evolved_meta.target_table,
                )
                .await?;
                evolved_meta.target_table = real_tbl.to_string();
                evolved_meta.target_schema.table = real_tbl.to_string();
                if let Ok(mut g) = schemas.write() {
                    g.insert(lkey.to_string(), evolved_meta.clone());
                }
                {
                    let mut cp = checkpoint.lock().await;
                    if let Some(t) = cp.tables.get_mut(key) {
                        t.target_table = real_tbl.to_string();
                        t.rebuild_shadow_table = None;
                        t.completed_chunks.clear();
                        t.total_chunks = 0;
                        t.snapshot_plan = None;
                        t.snapshot_low_watermark = None;
                        t.paused_at_pos = Some(max_committed_pos.clone());
                    }
                }
                persist_checkpoint_strict(checkpoint, persist_lock, wal, control_plane).await?;
                shadow_swapped = true;
            }
            continue;
        };
        let (deferred, batch_max_pos) =
            filter_deferred_after_watermark_with_max_pos(deferred_raw, &handover_end);
        if !deferred.is_empty() {
            let raw_cnt = deferred.len() as u64;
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
            deferred_replayed = deferred_replayed.saturating_add(raw_cnt);
            if let Some(ref bpos) = batch_max_pos {
                max_committed_pos = max_binlog_pos(Some(bpos), &max_committed_pos, &max_committed_pos);
            }
        }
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
    let Some(base_meta) = schemas.read().ok().and_then(|g| g.get(&lkey).cloned()) else {
        set_table_catching_up(row_skip, &lkey, false);
        buffers.lock().await.active_low_watermarks.remove(key);
        return Ok(());
    };
    let fold_mode = effective_upsert_materialize(adv.upsert_materialize, config.target.write_mode);

    let (saved_shadow_opt, saved_wm_opt, saved_paused_pos_opt, saved_src_schema_opt) = {
        let cp = checkpoint.lock().await;
        match cp.tables.get(key) {
            Some(t) => {
                let wm = if t.stage == TableStage::Snapshotting {
                    t.snapshot_low_watermark.clone()
                } else {
                    None
                };
                let src_schema = if !t.source_columns.is_empty() {
                    Some(saved_cols_to_table_schema(
                        &t.source_db,
                        &t.source_table,
                        &t.source_columns,
                        &t.source_primary_keys,
                    ))
                } else {
                    None
                };
                (
                    t.rebuild_shadow_table.clone(),
                    wm,
                    t.paused_at_pos.clone(),
                    src_schema,
                )
            }
            None => (None, None, None, None),
        }
    };

    let real_target_db = base_meta.target_db.clone();
    let real_target_table = base_meta.target_table.clone();
    let (meta, shadow_swap_real_table): (TableRuntimeMeta, Option<String>) =
        if let Some(ref shadow_tbl) = saved_shadow_opt {
            let shadow_exists = sink_table_exists(sink, &real_target_db, shadow_tbl)
                .await
                .unwrap_or(false);
            if !shadow_exists {
                let err = anyhow!(
                    "单表 {}.{} 影子重建表 {}.{} 已不存在或上次切换中断，请重新点击「重跑全量」",
                    base_meta.source_db,
                    base_meta.source_table,
                    real_target_db,
                    shadow_tbl
                );
                set_table_catching_up(row_skip, &lkey, false);
                {
                    let mut bstate = buffers.lock().await;
                    bstate.active_low_watermarks.remove(key);
                    bstate.deferred_cutoff_watermarks.remove(&lkey);
                    sync_row_skip_from_buffers(row_skip, &bstate);
                }
                {
                    let mut cp = checkpoint.lock().await;
                    if let Some(t) = cp.tables.get_mut(key) {
                        t.stage = TableStage::PausedError;
                        t.rebuild_shadow_table = None;
                        t.completed_chunks.clear();
                        t.snapshot_plan = None;
                        t.snapshot_low_watermark = None;
                        t.last_error = Some(err.to_string());
                    }
                    sync_row_skip_from_checkpoint(row_skip, &cp);
                }
                let _ = persist_checkpoint_locked(checkpoint, persist_lock, wal, control_plane).await;
                return Err(err);
            }
            let shadow_meta = prepare_rebuild_shadow_table_meta(
                src_mysql,
                target_ds,
                sink,
                &base_meta.source_db,
                &base_meta.source_table,
                shadow_tbl,
                config,
                adv,
                saved_src_schema_opt,
                source_row_image,
            )
            .await?;
            (shadow_meta, Some(real_target_table.clone()))
        } else {
            (base_meta.clone(), None)
        };

    let resume_catchup_only =
        saved_shadow_opt.is_some() && saved_wm_opt.is_none() && saved_paused_pos_opt.is_some();
    let snap_low_wm = if resume_catchup_only {
        let ppos = saved_paused_pos_opt.clone().unwrap();
        set_table_catching_up(row_skip, &lkey, true);
        buffers
            .lock()
            .await
            .active_low_watermarks
            .insert(key.to_string(), ppos.clone());
        ppos
    } else {
        match saved_wm_opt {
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
        }
    };

    let mut snapshot_completed = resume_catchup_only;
    let resume_res: Result<()> = async {
        if !resume_catchup_only {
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
        }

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
            shadow_swap_real_table.as_deref(),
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
        let interrupted = *stop_rx.borrow() || format!("{:#}", e).contains("STOP_SIGNAL");
        if interrupted {
            // Keep `catching_up_tables` SET while draining so shutdown tail events never slip past skip.
            set_table_catching_up(row_skip, &lkey, true);
            let mut bstate = buffers.lock().await;
            bstate.take_deferred(key);
            bstate.deferred_cutoff_watermarks.remove(&lkey);
            sync_row_skip_from_buffers(row_skip, &bstate);
            return Err(anyhow!("STOP_SIGNAL: {}", e));
        }
        let shadow_still_active = {
            let cp = checkpoint.lock().await;
            cp.tables
                .get(key)
                .is_some_and(|t| t.rebuild_shadow_table.is_some())
        };
        if let Some(ref shadow_tbl) = saved_shadow_opt {
            if shadow_still_active {
                drop_rebuild_shadow_table_best_effort(sink, &real_target_db, shadow_tbl).await;
                if let Ok(mut g) = schemas.write() {
                    g.insert(lkey.clone(), base_meta);
                }
            }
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
                if saved_shadow_opt.is_some() && shadow_still_active {
                    t.rebuild_shadow_table = None;
                    t.completed_chunks.clear();
                    t.snapshot_plan = None;
                    t.snapshot_low_watermark = None;
                    t.last_error = Some(format!("重启续传影子表重建/追平失败: {}", e));
                } else if saved_shadow_opt.is_some() {
                    t.last_error = Some(format!("重启续传影子表换表后尾段追平失败: {}", e));
                } else {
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
                        None,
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
                    let interrupted =
                        *stop_rx.borrow() || format!("{:#}", e).contains("STOP_SIGNAL");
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

                let wal_dir = wal
                    .path()
                    .parent()
                    .unwrap_or_else(|| std::path::Path::new("."));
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
                        wal_dir,
                        ppos.clone(),
                        catchup_end_1.clone(),
                        stop_rx.clone(),
                    )
                    .await?;
                    let mut total_replayed = replayed_p1;
                    if *stop_rx.borrow() {
                        return Err(anyhow!("STOP_SIGNAL: 单表增量追平被停机中断"));
                    }

                    // Airtight handover protocol (zero skip-gap, zero premature committed_pos, atomic transition).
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
                            bstate
                                .deferred_cutoff_watermarks
                                .insert(lkey.clone(), catchup_end_1.clone());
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
                            sync_row_skip_from_buffers(row_skip, &bstate);
                            set_table_catching_up(row_skip, &lkey, false);
                        }
                        let master_final = src_mysql.read_master_status().await?;
                        let h_end = max_binlog_pos(None, &master_final, &catchup_end_1);
                        let mut bstate = buffers.lock().await;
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
                            wal_dir,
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
                    let mut deferred_replayed = 0u64;
                    let mut max_committed_pos = handover_end.clone();
                    loop {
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
                                {
                                    let mut cp = checkpoint.lock().await;
                                    if let Some(t) = cp.tables.get_mut(&key) {
                                        t.stage = TableStage::Streaming;
                                        t.completed_chunks.clear();
                                        t.completed_chunks.shrink_to_fit();
                                        t.total_chunks = 0;
                                        t.snapshot_plan = None;
                                        t.snapshot_low_watermark = None;
                                        t.paused_at_pos = None;
                                        t.last_error = None;
                                        t.inc_rows = t
                                            .inc_rows
                                            .saturating_add(replayed_tail_total)
                                            .saturating_add(deferred_replayed);
                                        t.committed_pos = Some(max_committed_pos.clone());
                                        if !schema_already_newer {
                                            t.source_columns = final_scols;
                                            t.source_primary_keys = final_spks;
                                        }
                                    }
                                    sync_row_skip_from_checkpoint(row_skip, &cp);
                                }
                                sync_row_skip_from_buffers(row_skip, &bstate);
                                break;
                            }
                            batch
                        };
                        let (deferred, batch_max_pos) =
                            filter_deferred_after_watermark_with_max_pos(
                                deferred_raw,
                                &handover_end,
                            );
                        if !deferred.is_empty() {
                            let raw_cnt = deferred.len() as u64;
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
                            deferred_replayed = deferred_replayed.saturating_add(raw_cnt);
                            if let Some(ref bpos) = batch_max_pos {
                                max_committed_pos = max_binlog_pos(
                                    Some(bpos),
                                    &max_committed_pos,
                                    &max_committed_pos,
                                );
                            }
                        }
                    }
                    persist_checkpoint_locked(checkpoint, persist_lock, wal, control_plane).await?;
                    Ok(total_replayed)
                }
                .await;
                let replayed_rows = match recover_res {
                    Ok(n) => n,
                    Err(e) => {
                        let interrupted =
                            *stop_rx.borrow() || format!("{:#}", e).contains("STOP_SIGNAL");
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
            let (key, lkey, canon_db, canon_tbl, stale_shadow_opt, shared_fanin) = {
                let cp = checkpoint.lock().await;
                let (k, lk, cdb, ctbl) =
                    resolve_canonical_table_key(&cp, schemas, &source_db, &source_table);
                let (real_tdb, real_ttbl) = resolve_target_names(&cdb, &ctbl, &config.target);
                let stale_shadow = cp
                    .tables
                    .get(&k)
                    .and_then(|t| t.rebuild_shadow_table.clone());
                let shared = is_shared_fanin_target_table(
                    config,
                    schemas,
                    &cp,
                    &cdb,
                    &ctbl,
                    &real_tdb,
                    &real_ttbl,
                );
                (k, lk, cdb, ctbl, stale_shadow, shared)
            };
            let (real_target_db, real_target_table) =
                resolve_target_names(&canon_db, &canon_tbl, &config.target);
            let prev_meta = schemas.read().ok().and_then(|g| g.get(&lkey).cloned());
            if let Some(old_shadow) = stale_shadow_opt {
                drop_rebuild_shadow_table_best_effort(sink, &real_target_db, &old_shadow).await;
            }

            let can_shadow_rebuild = !shared_fanin
                && matches!(
                    target_ds.engine_type,
                    EngineType::Doris | EngineType::Mysql | EngineType::Oceanbase
                );
            let (meta, active_shadow_table): (TableRuntimeMeta, Option<String>) =
                if can_shadow_rebuild {
                    let real_exists =
                        sink_table_exists(sink, &real_target_db, &real_target_table).await?;
                    if real_exists {
                        ensure_lease_valid(control_plane)?;
                        let tag =
                            make_rebuild_unique_tag(task_id, &real_target_db, &real_target_table);
                        let shadow_tbl = build_rebuild_shadow_table_name(&real_target_table, &tag);
                        let shadow_meta = prepare_rebuild_shadow_table_meta(
                            src_mysql,
                            target_ds,
                            sink,
                            &canon_db,
                            &canon_tbl,
                            &shadow_tbl,
                            config,
                            adv,
                            None,
                            source_row_image,
                        )
                        .await?;
                        (shadow_meta, Some(shadow_tbl))
                    } else {
                        ensure_lease_valid(control_plane)?;
                        let fresh_meta = prepare_rebuild_shadow_table_meta(
                            src_mysql,
                            target_ds,
                            sink,
                            &canon_db,
                            &canon_tbl,
                            &real_target_table,
                            config,
                            adv,
                            None,
                            source_row_image,
                        )
                        .await?;
                        (fresh_meta, None)
                    }
                } else {
                    if shared_fanin {
                        let warn_msg = format!(
                            "目标表 {}.{} 为多源/分库分表合流表，单表重跑全量 ({}.{}) 保持原表结构覆盖重刷，跳过原子换表重建以免影响其他分片数据",
                            real_target_db, real_target_table, canon_db, canon_tbl
                        );
                        warn!("task={}: {}", task_id, warn_msg);
                        if let Some(api) = control_plane {
                            api.report_log_line(task_id, run_id, fencing_token, "WARN", warn_msg)
                                .await;
                        }
                    }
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
                    (m, None)
                };

            if let Some(ref shadow_tbl) = active_shadow_table {
                let start_msg = format!(
                    "单表 {}.{} 开始影子表原子重建重刷（按源表最新结构建影子表 {}.{}，全量+追平后原子切换至 {}.{}）",
                    canon_db, canon_tbl, real_target_db, shadow_tbl, real_target_db, real_target_table
                );
                info!("task={}: {}", task_id, start_msg);
                if let Some(api) = control_plane {
                    api.report_log_line(task_id, run_id, fencing_token, "INFO", start_msg)
                        .await;
                }
            }

            let (scols, spks) = table_schema_to_saved_cols(&meta.source_schema);
            // Capture live source SHOW MASTER STATUS as `snap_low_wm` BEFORE resnapshot so lagged
            // binlog events (< snap_low_wm) never overwrite fresh snapshot rows, and guarantee
            // `active_low_watermarks` + `deferred_cutoff_watermarks` cleanup on ALL exit paths (CORE-P0-10 / ENG-P1-2).
            let snap_low_wm = match src_mysql.read_master_status().await {
                Ok(wm) => wm,
                Err(e) => {
                    if let Some(ref shadow_tbl) = active_shadow_table {
                        drop_rebuild_shadow_table_best_effort(sink, &real_target_db, shadow_tbl)
                            .await;
                    }
                    return Err(e);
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
                    let entry = cp.tables.entry(key.clone()).or_insert_with(|| TableCheckpointState {
                        source_db: canon_db.clone(),
                        source_table: canon_tbl.clone(),
                        target_db: real_target_db.clone(),
                        target_table: real_target_table.clone(),
                        stage: TableStage::Snapshotting,
                        ..Default::default()
                    });
                    entry.target_db = real_target_db.clone();
                    entry.target_table = real_target_table.clone();
                    entry.rebuild_shadow_table = active_shadow_table.clone();
                    entry.stage = TableStage::Snapshotting;
                    entry.completed_chunks.clear();
                    entry.snapshot_plan = None;
                    entry.snapshot_keyset_columns.clear();
                    entry.snapshot_keyset_cursor = None;
                    entry.snapshot_low_watermark = Some(pin_pos.clone());
                    entry.snapshot_done_rows = 0;
                    entry.snapshot_done_bytes = 0;
                    entry.committed_pos = None;
                    entry.paused_at_pos = None;
                    entry.last_error = None;
                    entry.source_columns = scols;
                    entry.source_primary_keys = spks;
                    entry.schema_version = entry.schema_version.saturating_add(1);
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
                    active_shadow_table
                        .as_deref()
                        .map(|_| real_target_table.as_str()),
                    stop_rx.clone(),
                )
                .await?;
                let done_msg = if active_shadow_table.is_some() {
                    format!(
                        "单表 {}.{} 影子表原子重建并重刷完成，已切换至正式表 {}.{}（补齐 {} 条增量）并恢复实时同步",
                        canon_db, canon_tbl, real_target_db, real_target_table, caught_up
                    )
                } else {
                    format!(
                        "单表 {}.{} 重跑全量与增量追平完成（补齐 {} 条增量），已恢复实时同步",
                        canon_db, canon_tbl, caught_up
                    )
                };
                info!("task={}: {}", task_id, done_msg);
                if let Some(api) = control_plane {
                    api.report_log_line(task_id, run_id, fencing_token, "INFO", done_msg)
                        .await;
                }
                Ok(())
            }
            .await;

            if let Err(e) = resnap_res {
                let interrupted = *stop_rx.borrow() || format!("{:#}", e).contains("STOP_SIGNAL");
                if interrupted {
                    // Keep `catching_up_tables` SET while draining so shutdown tail events never slip past skip.
                    set_table_catching_up(row_skip, &lkey, true);
                    let mut bstate = buffers.lock().await;
                    bstate.take_deferred(&key);
                    bstate.deferred_cutoff_watermarks.remove(&lkey);
                    sync_row_skip_from_buffers(row_skip, &bstate);
                    return Err(anyhow!("STOP_SIGNAL: {}", e));
                }
                let shadow_still_active = {
                    let cp = checkpoint.lock().await;
                    cp.tables
                        .get(&key)
                        .is_some_and(|t| t.rebuild_shadow_table.is_some())
                };
                if let Some(ref shadow_tbl) = active_shadow_table {
                    if shadow_still_active {
                        drop_rebuild_shadow_table_best_effort(sink, &real_target_db, shadow_tbl)
                            .await;
                        if let Some(pm) = prev_meta {
                            if let Ok(mut g) = schemas.write() {
                                g.insert(lkey.clone(), pm);
                            }
                        }
                    }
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
                        if active_shadow_table.is_some() && shadow_still_active {
                            t.rebuild_shadow_table = None;
                            t.completed_chunks.clear();
                            t.snapshot_plan = None;
                            t.snapshot_low_watermark = None;
                            t.last_error = Some(format!("单表重建/重刷快照失败: {}", e));
                        } else if active_shadow_table.is_some() {
                            t.last_error = Some(format!("单表重建换表后尾段追平失败: {}", e));
                        } else {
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

