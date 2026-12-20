use super::*;

/// Normalizes host strings so aliases like `localhost`, `127.0.0.1`, and `::1` compare equal.
pub fn normalize_endpoint_host(host: &str) -> String {
    let h = host.trim().to_ascii_lowercase();
    match h.as_str() {
        "localhost" | "127.0.0.1" | "::1" | "[::1]" => "127.0.0.1".to_string(),
        _ => h,
    }
}

/// Returns true when two DataSourceSpec entries refer to the same physical database endpoint.
pub fn is_same_physical_instance(a: &DataSourceSpec, b: &DataSourceSpec) -> bool {
    a.engine_type == b.engine_type
        && a.port == b.port
        && normalize_endpoint_host(&a.host) == normalize_endpoint_host(&b.host)
}

/// Normalizes (namespace, resource) comparison key per engine so default/ignored namespaces
/// (e.g. ES ignoring database, PG mapping ""/"_default" -> "public") cannot bypass self-truncate guards.
pub(super) fn normalize_offline_resource_key(ds: &DataSourceSpec, db: &str, tbl: &str) -> (String, String) {
    let t = tbl.trim().to_ascii_lowercase();
    match ds.engine_type {
        EngineType::Elasticsearch => (String::new(), t),
        EngineType::Postgres | EngineType::Kingbase => {
            let schema_raw = db.trim();
            let eff_schema = if schema_raw.is_empty() || schema_raw == "_default" {
                "public"
            } else {
                schema_raw
            };
            let phys_db = ds.database.trim().to_ascii_lowercase();
            (format!("{}/{}", phys_db, eff_schema.to_ascii_lowercase()), t)
        }
        EngineType::Mongodb | EngineType::Rustsql => {
            let db_raw = db.trim();
            let eff_db = if db_raw.is_empty() || db_raw == "_default" {
                let d = ds.database.trim();
                if d.is_empty() && ds.engine_type == EngineType::Rustsql {
                    "default"
                } else {
                    d
                }
            } else {
                db_raw
            };
            (eff_db.to_ascii_lowercase(), t)
        }
        _ => (db.trim().to_ascii_lowercase(), t),
    }
}

/// Guards offline pipelines against reading and writing/truncating the exact same physical table (P0-1).
pub fn validate_offline_safety(
    source_ds: &DataSourceSpec,
    target_ds: &DataSourceSpec,
    config: &OfflineTaskConfig,
) -> Result<()> {
    let mode = config.target.write_target_mode.trim();
    if !mode.is_empty() && !mode.eq_ignore_ascii_case("single_table") {
        return Err(anyhow!(
            "FATAL_POLICY_ERROR: 不支持的离线写入目标模式 '{}'，当前引擎仅支持 single_table",
            mode
        ));
    }
    let tgt_key = normalize_offline_resource_key(target_ds, &config.target.database, &config.target.table);
    let expanded_sources = expand_db_table_patterns(&config.source.database, &config.source.table)
        .unwrap_or_else(|_| vec![(config.source.database.clone(), config.source.table.clone())]);
    for (src_db, src_tbl) in expanded_sources {
        let src_key = normalize_offline_resource_key(source_ds, &src_db, &src_tbl);
        if is_same_physical_instance(source_ds, target_ds) && src_key == tgt_key {
            return Err(anyhow!(
                "FATAL_POLICY_ERROR: 离线源表与目标表指向同一物理表 ({}:{}/{}.{}), 拒绝执行以防清表或覆盖破坏源数据",
                source_ds.host,
                source_ds.port,
                src_db,
                src_tbl
            ));
        }
    }
    Ok(())
}

/// Probes physical server identities (MySQL `@@server_uuid`, Doris `SHOW FRONTENDS`,
/// PG `system_identifier`, ES `cluster_uuid`, MongoDB `hello` topology)
/// BEFORE any destructive SQL (`TRUNCATE` / `DROP`) executes so hostname/IP/VIP aliases pointing
/// to the exact same physical database instance can never truncate their own source table (P0-1).
pub(super) async fn verify_distinct_physical_tables(
    source_ds: &DataSourceSpec,
    target_ds: &DataSourceSpec,
    config: &OfflineTaskConfig,
    adv_src: &EffectiveAdvancedParams,
    adv_tgt: &EffectiveAdvancedParams,
    timezone: &str,
) -> Result<()> {
    if source_ds.engine_type != target_ds.engine_type {
        return Ok(());
    }
    let tgt_key = normalize_offline_resource_key(target_ds, &config.target.database, &config.target.table);
    let expanded_sources = expand_db_table_patterns(&config.source.database, &config.source.table)
        .unwrap_or_else(|_| vec![(config.source.database.clone(), config.source.table.clone())]);
    let colliding = expanded_sources
        .iter()
        .find(|(db, tbl)| normalize_offline_resource_key(source_ds, db, tbl) == tgt_key);
    let Some((collide_db, collide_tbl)) = colliding else {
        return Ok(());
    };
    let same_physical = match source_ds.engine_type {
        EngineType::Mysql => {
            let sc = MysqlClient::connect(source_ds, adv_src, timezone)?;
            let tc = MysqlClient::connect(target_ds, adv_tgt, timezone)?;
            let sid = sc.server_identity().await?;
            let tid = tc.server_identity().await?;
            sid.eq_ignore_ascii_case(&tid)
        }
        EngineType::Doris => {
            let sc = DorisSqlClient::connect(source_ds, adv_src)?;
            let tc = DorisSqlClient::connect(target_ds, adv_tgt)?;
            let sid = sc.cluster_identity().await?;
            let tid = tc.cluster_identity().await?;
            sid.eq_ignore_ascii_case(&tid)
        }
        other => {
            let reg = build_default_registry();
            let factory = reg.get(other)?;
            let sc = factory.create_catalog(source_ds, adv_src)?;
            let tc = factory.create_catalog(target_ds, adv_tgt)?;
            match (sc.cluster_fingerprint().await?, tc.cluster_fingerprint().await?) {
                (Some(sfp), Some(tfp)) if !sfp.is_empty() && !tfp.is_empty() => {
                    sfp.eq_ignore_ascii_case(&tfp)
                }
                _ => false,
            }
        }
    };
    if same_physical {
        return Err(anyhow!(
            "FATAL_POLICY_ERROR: 实测源端与目标端指向同一物理数据库实例（即使连接地址/别名不同）且为同一库表 ({}.{}), 拒绝执行以防清表或覆盖破坏源数据",
            collide_db,
            collide_tbl
        ));
    }
    Ok(())
}

/// Prepared transformed batch queued between reader and writer tasks inside one split worker.
pub(crate) struct PreparedOfflineBatch {
    pub(crate) rows: Vec<RowRecord>,
    pub(crate) approx_bytes: usize,
}

/// Transforms a raw source batch (`mandatory_encoding` -> `field_mappings` -> `RowFilterExpr` ->
/// `empty_as_null`), tracks `rows_read`/`rows_filtered`/`dirty_rows`/`transform_ms`, and splits
/// into flush-ready sub-batches honoring BOTH `batch_size` (rows) AND `max_batch_bytes` (bytes).
#[allow(clippy::too_many_arguments)]
pub(crate) async fn transform_and_chunk_offline_batch(
    task_id: i64,
    run_id: i64,
    fencing_token: i64,
    batch: Vec<RowRecord>,
    config: &OfflineTaskConfig,
    biz_date: &str,
    scheduled_for: Option<&str>,
    timezone: &str,
    row_filter: Option<&RowFilterExpr>,
    mandatory_encoding: Option<&str>,
    batch_size: usize,
    max_batch_bytes: usize,
    counters: &SharedCounters,
    control_plane: Option<&ControlPlaneClient>,
    fencing_triggered: &AtomicBool,
) -> Result<Vec<PreparedOfflineBatch>> {
    check_offline_lease_and_fencing(control_plane, fencing_triggered)?;
    let raw_count = batch.len();
    counters.rows_read.fetch_add(raw_count as u64, Ordering::Relaxed);

    let t_tf = std::time::Instant::now();
    let mut out_batches: Vec<PreparedOfflineBatch> = Vec::new();
    let mut cur_rows: Vec<RowRecord> = Vec::with_capacity(batch_size.min(raw_count));
    let mut cur_bytes: usize = 0;
    let mut reported_dirty_in_batch = 0usize;
    let mut filtered_in_batch: u64 = 0;

    for mut raw_row in batch {
        if mandatory_encoding.is_some() {
            if let Err(e) = apply_mandatory_encoding(&mut raw_row, mandatory_encoding) {
                let dirty = counters.dirty_rows.fetch_add(1, Ordering::Relaxed) + 1;
                if reported_dirty_in_batch < 5 {
                    reported_dirty_in_batch += 1;
                    if let Some(cp) = control_plane {
                        let _ = cp
                            .report_dirty_record(&DirtyRecordReport {
                                task_id,
                                run_id,
                                fencing_token,
                                source_db: config.source.database.clone(),
                                source_table: config.source.table.clone(),
                                reason: e.to_string(),
                                raw_sample: serde_json::to_value(&raw_row).ok(),
                                doris_error_url: None,
                            })
                            .await;
                    }
                }
                if config.channel.dirty_threshold_unit == DirtyThresholdUnit::Rows
                    || config.channel.dirty_threshold <= 0.0
                {
                    check_dirty_threshold(
                        dirty,
                        counters.rows_read.load(Ordering::Relaxed),
                        config.channel.dirty_threshold,
                        config.channel.dirty_threshold_unit,
                    )?;
                }
                continue;
            }
        }

        let mapped_res = apply_field_mappings_at_tz(
            &raw_row,
            &config.field_mappings,
            biz_date,
            scheduled_for,
            &config.schedule_params,
            timezone,
        );
        match mapped_res {
            Ok(mut mapped) => {
                if let Some(rf) = row_filter {
                    if !eval_offline_row_filter(rf, &raw_row, &mapped) {
                        filtered_in_batch += 1;
                        continue;
                    }
                }
                apply_empty_as_null(&mut mapped, config.target.empty_as_null);
                let row_bytes = estimate_row_bytes(&mapped);
                if !cur_rows.is_empty()
                    && (cur_rows.len() >= batch_size
                        || (max_batch_bytes > 0 && cur_bytes.saturating_add(row_bytes) > max_batch_bytes))
                {
                    out_batches.push(PreparedOfflineBatch {
                        rows: std::mem::take(&mut cur_rows),
                        approx_bytes: cur_bytes,
                    });
                    cur_bytes = 0;
                }
                cur_bytes = cur_bytes.saturating_add(row_bytes);
                cur_rows.push(mapped);
                if cur_rows.len() >= batch_size
                    || (max_batch_bytes > 0 && cur_bytes >= max_batch_bytes)
                {
                    out_batches.push(PreparedOfflineBatch {
                        rows: std::mem::take(&mut cur_rows),
                        approx_bytes: cur_bytes,
                    });
                    cur_bytes = 0;
                }
            }
            Err(e) => {
                let dirty = counters.dirty_rows.fetch_add(1, Ordering::Relaxed) + 1;
                if reported_dirty_in_batch < 5 {
                    reported_dirty_in_batch += 1;
                    if let Some(cp) = control_plane {
                        let _ = cp
                            .report_dirty_record(&DirtyRecordReport {
                                task_id,
                                run_id,
                                fencing_token,
                                source_db: config.source.database.clone(),
                                source_table: config.source.table.clone(),
                                reason: e.to_string(),
                                raw_sample: serde_json::to_value(&raw_row).ok(),
                                doris_error_url: None,
                            })
                            .await;
                    }
                }
                if config.channel.dirty_threshold_unit == DirtyThresholdUnit::Rows
                    || config.channel.dirty_threshold <= 0.0
                {
                    check_dirty_threshold(
                        dirty,
                        counters.rows_read.load(Ordering::Relaxed),
                        config.channel.dirty_threshold,
                        config.channel.dirty_threshold_unit,
                    )?;
                }
            }
        }
    }

    if !cur_rows.is_empty() {
        out_batches.push(PreparedOfflineBatch {
            rows: cur_rows,
            approx_bytes: cur_bytes,
        });
    }
    if filtered_in_batch > 0 {
        counters
            .rows_filtered
            .fetch_add(filtered_in_batch, Ordering::Relaxed);
    }
    counters
        .transform_ms
        .fetch_add(t_tf.elapsed().as_millis() as u64, Ordering::Relaxed);
    Ok(out_batches)
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn write_fast_path_prepared_batch(
    task_id: i64,
    run_id: i64,
    fencing_token: i64,
    split_idx: usize,
    attempt: u32,
    batch_idx: u64,
    prepared: PreparedOfflineBatch,
    config: &OfflineTaskConfig,
    sink: &TargetSinkClient,
    target_schema: &TableSchema,
    target_is_unique: bool,
    isolate_dirty: bool,
    counters: &SharedCounters,
    limiter: &TokenBucketLimiter,
    control_plane: Option<&ControlPlaneClient>,
    fencing_triggered: &AtomicBool,
    stop_rx: &mut watch::Receiver<bool>,
) -> Result<()> {
    let mapped_rows = prepared.rows;
    let approx_bytes = prepared.approx_bytes;
    if mapped_rows.is_empty() {
        return Ok(());
    }
    if !limiter
        .acquire_cancellable(mapped_rows.len(), approx_bytes, stop_rx)
        .await
    {
        return Err(anyhow!("Offline run cancelled by operator"));
    }

    check_offline_lease_and_fencing(control_plane, fencing_triggered)?;
    let write_deadline = control_plane.map(|cp| cp.lease_remaining_secs().max(1));
    let t_write = std::time::Instant::now();

    match sink {
        TargetSinkClient::Doris(loader) => {
            let label = deterministic_offline_doris_label_attempt(
                task_id, run_id, split_idx, attempt, batch_idx,
            );
            let doris_rows: Vec<DorisBatchRow> = mapped_rows
                .into_iter()
                .map(|r| DorisBatchRow {
                    columns: r.columns,
                    values: r.values,
                    op: DmlOp::Insert,
                })
                .collect();
            let special_exprs = build_doris_special_column_exprs(target_schema);
            let outcome = loader
                .load_batch_with_schema_options_and_deadline(
                    &config.target.database,
                    &config.target.table,
                    &label,
                    &doris_rows,
                    config.target.write_mode,
                    target_is_unique,
                    false,
                    false,
                    if special_exprs.is_empty() {
                        None
                    } else {
                        Some(&special_exprs)
                    },
                    write_deadline,
                )
                .await?;
            counters
                .write_ms
                .fetch_add(t_write.elapsed().as_millis() as u64, Ordering::Relaxed);
            counters
                .rows_written
                .fetch_add(outcome.response.number_loaded_rows, Ordering::Relaxed);
            counters
                .bytes_written
                .fetch_add(outcome.bytes_sent, Ordering::Relaxed);
            counters.maybe_log_progress(task_id, &config.target.table);
            if outcome.response.number_filtered_rows > 0 {
                let dirty = counters
                    .dirty_rows
                    .fetch_add(outcome.response.number_filtered_rows, Ordering::Relaxed)
                    + outcome.response.number_filtered_rows;
                if let Some(cp) = control_plane {
                    let _ = cp
                        .report_dirty_record(&DirtyRecordReport {
                            task_id,
                            run_id,
                            fencing_token,
                            source_db: config.source.database.clone(),
                            source_table: config.source.table.clone(),
                            reason: outcome
                                .error_detail
                                .unwrap_or_else(|| "Doris filtered dirty rows".to_string()),
                            raw_sample: None,
                            doris_error_url: outcome.response.error_url,
                        })
                        .await;
                }
                if config.channel.dirty_threshold_unit == DirtyThresholdUnit::Rows
                    || config.channel.dirty_threshold <= 0.0
                {
                    check_dirty_threshold(
                        dirty,
                        counters.rows_read.load(Ordering::Relaxed),
                        config.channel.dirty_threshold,
                        config.channel.dirty_threshold_unit,
                    )?;
                }
            }
        }
        TargetSinkClient::Mysql(mc) => {
            let events: Vec<(DmlOp, RowRecord)> = mapped_rows
                .into_iter()
                .map(|r| (DmlOp::Insert, r))
                .collect();
            let rep = write_mysql_batch_with_schema_and_deadline(
                mc,
                &config.target.database,
                &config.target.table,
                &target_schema.primary_keys,
                &events,
                config.target.write_mode,
                isolate_dirty,
                Some(target_schema),
                write_deadline,
            )
            .await?;
            counters
                .write_ms
                .fetch_add(t_write.elapsed().as_millis() as u64, Ordering::Relaxed);
            counters
                .rows_written
                .fetch_add(rep.written_rows, Ordering::Relaxed);
            counters
                .bytes_written
                .fetch_add(approx_bytes as u64, Ordering::Relaxed);
            counters.maybe_log_progress(task_id, &config.target.table);
            if !rep.dirty_rows.is_empty() {
                let add = rep.dirty_rows.len() as u64;
                let dirty = counters.dirty_rows.fetch_add(add, Ordering::Relaxed) + add;
                if let Some(cp) = control_plane {
                    for dr in rep.dirty_rows.iter().take(5) {
                        let _ = cp
                            .report_dirty_record(&DirtyRecordReport {
                                task_id,
                                run_id,
                                fencing_token,
                                source_db: config.source.database.clone(),
                                source_table: config.source.table.clone(),
                                reason: dr.error.clone(),
                                raw_sample: serde_json::to_value(&dr.row).ok(),
                                doris_error_url: None,
                            })
                            .await;
                    }
                }
                if config.channel.dirty_threshold_unit == DirtyThresholdUnit::Rows
                    || config.channel.dirty_threshold <= 0.0
                {
                    check_dirty_threshold(
                        dirty,
                        counters.rows_read.load(Ordering::Relaxed),
                        config.channel.dirty_threshold,
                        config.channel.dirty_threshold_unit,
                    )?;
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
pub(crate) fn resolve_read_columns_for_mappings(
    src_schema: &TableSchema,
    mappings: &[rustcdc_protocol::FieldMappingItem],
    fallback_all_when_empty: bool,
) -> Result<Vec<String>> {
    crate::transform::validate_field_mapping_paths(mappings)?;
    if mappings.is_empty() {
        return Ok(src_schema.columns.iter().map(|c| c.name.clone()).collect());
    }
    let mut set: Vec<String> = Vec::new();
    for m in mappings {
        let Some(sc) = m
            .source_column
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            continue;
        };
        if sc.starts_with('$') {
            let jp = rustcdc_protocol::JsonPath::parse(sc)?;
            if jp.is_root() {
                return Ok(src_schema.columns.iter().map(|c| c.name.clone()).collect());
            }
            if let Some(root_col) = jp.root_column() {
                if !set.iter().any(|x| x.eq_ignore_ascii_case(root_col)) {
                    set.push(root_col.to_string());
                }
            }
        } else if !set.iter().any(|x| x.eq_ignore_ascii_case(sc)) {
            set.push(sc.to_string());
        }
    }
    if set.is_empty() && fallback_all_when_empty {
        return Ok(src_schema.columns.iter().map(|c| c.name.clone()).collect());
    }
    Ok(set)
}

pub(crate) fn collect_mapping_type_overrides(
    mappings: &[rustcdc_protocol::FieldMappingItem],
    existing: &BTreeMap<String, String>,
) -> BTreeMap<String, String> {
    let mut merged = existing.clone();
    for m in mappings {
        if let Some(tt) = m
            .target_type
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let already = merged
                .keys()
                .any(|k| k.eq_ignore_ascii_case(&m.target_column));
            if !already {
                merged.insert(m.target_column.clone(), tt.to_string());
            }
        }
    }
    merged
}

pub(crate) fn project_schema_for_field_mappings(
    src_schema: &TableSchema,
    config: &OfflineTaskConfig,
) -> TableSchema {
    project_schema_for_mappings(src_schema, &config.field_mappings)
}

pub(crate) fn project_schema_for_mappings(
    src_schema: &TableSchema,
    mappings: &[rustcdc_protocol::FieldMappingItem],
) -> TableSchema {
    if mappings.is_empty() {
        return src_schema.clone();
    }
    let mut cols = Vec::with_capacity(mappings.len());
    for m in mappings {
        let explicit_target_type = m
            .target_type
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let explicit_source_type = m
            .source_type
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());

        if let Some(sc_name) = m.source_column.as_deref().filter(|s| !s.is_empty()) {
            if let Some(src_col) = src_schema.column(sc_name) {
                let mut mapped_col = if let Some(tt) = explicit_target_type {
                    let mut c =
                        rustcdc_schema::ColumnSchema::from_raw_type(m.target_column.clone(), tt);
                    c.nullable = src_col.nullable;
                    c.comment = src_col.comment.clone();
                    c
                } else {
                    let mut c = src_col.clone();
                    c.name = m.target_column.clone();
                    c
                };
                // Reset PK flags first; only restore when EVERY source PK column is mapped.
                mapped_col.is_primary_key = false;
                mapped_col.pk_ordinal = None;
                cols.push(mapped_col);
                continue;
            }
        }
        // JSONPath / dynamic-source mapping or constant column: honor explicit target_type or
        // source_type before falling back to nullable VARCHAR(512).
        if let Some(inferred_ty) = explicit_target_type.or(explicit_source_type) {
            let mut c =
                rustcdc_schema::ColumnSchema::from_raw_type(m.target_column.clone(), inferred_ty);
            c.nullable = true;
            c.is_primary_key = false;
            c.pk_ordinal = None;
            cols.push(c);
            continue;
        }
        // Constant expression or unmapped synthetic column -> nullable VARCHAR(512)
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
    let mut pks = Vec::new();
    if !src_schema.primary_keys.is_empty() {
        let mut mapped_pks = Vec::with_capacity(src_schema.primary_keys.len());
        for pk in &src_schema.primary_keys {
            if let Some(m) = mappings.iter().find(|m| {
                m.source_column
                    .as_deref()
                    .is_some_and(|sc| sc.eq_ignore_ascii_case(pk))
            }) {
                mapped_pks.push(m.target_column.clone());
            } else {
                mapped_pks.clear();
                break;
            }
        }
        if !mapped_pks.is_empty() {
            for (idx, pk_target) in mapped_pks.iter().enumerate() {
                if let Some(col) = cols
                    .iter_mut()
                    .find(|c| c.name.eq_ignore_ascii_case(pk_target))
                {
                    col.is_primary_key = true;
                    col.pk_ordinal = Some((idx + 1) as u32);
                }
            }
            pks = mapped_pks;
        }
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

pub(crate) fn build_doris_special_column_exprs(schema: &TableSchema) -> BTreeMap<String, String> {
    let mut exprs = BTreeMap::new();
    for col in &schema.columns {
        match col.data_type.to_ascii_lowercase().as_str() {
            "bitmap" => {
                exprs.insert(col.name.clone(), "to_bitmap".to_string());
            }
            "hll" => {
                exprs.insert(col.name.clone(), "hll_hash".to_string());
            }
            _ => {}
        }
    }
    exprs
}

pub(super) async fn ensure_or_introspect_target(
    src_engine: EngineType,
    target_ds: &DataSourceSpec,
    src_schema: &TableSchema,
    config: &OfflineTaskConfig,
    adv_tgt: &EffectiveAdvancedParams,
    timezone: &str,
) -> Result<TableSchema> {
    let ddl_schema = project_schema_for_field_mappings(src_schema, config);
    match target_ds.engine_type {
        EngineType::Doris => {
            let dc = DorisSqlClient::connect(target_ds, adv_tgt)?;
            if config.target.auto_create_table {
                dc.ensure_database(&config.target.database).await?;
                if !dc
                    .table_exists(&config.target.database, &config.target.table)
                    .await?
                {
                    let eff_rep = dc
                        .detect_effective_replication_num(adv_tgt.doris_replication_num)
                        .await;
                    let built = build_create_table_ddl(
                        &ddl_schema,
                        &CreateTableOptions {
                            source_engine: src_engine,
                            target_engine: EngineType::Doris,
                            target_db: config.target.database.clone(),
                            target_table: config.target.table.clone(),
                            case_strategy: CaseStrategy::KeepSource,
                            system_metadata: SystemMetadataConfig::default(),
                            doris_buckets: adv_tgt.doris_buckets.clone(),
                            doris_replication_num: eff_rep,
                            sync_default_value: true,
                            timestamp_precision_override: adv_tgt.timestamp_precision,
                            custom_primary_keys: vec![],
                            column_type_overrides: collect_mapping_type_overrides(
                                &config.field_mappings,
                                &BTreeMap::new(),
                            ),
                            excluded_columns: vec![],
                        },
                    );
                    dc.execute_sql(&built.ddl).await?;
                }
            }
            dc.introspect_table_schema(&config.target.database, &config.target.table)
                .await
        }
        EngineType::Mysql => {
            let mc = MysqlClient::connect(target_ds, adv_tgt, timezone)?;
            if config.target.auto_create_table {
                mc.ensure_database(&config.target.database).await?;
                let built = build_create_table_ddl(
                    &ddl_schema,
                    &CreateTableOptions {
                        source_engine: src_engine,
                        target_engine: EngineType::Mysql,
                        target_db: config.target.database.clone(),
                        target_table: config.target.table.clone(),
                        case_strategy: CaseStrategy::KeepSource,
                        system_metadata: SystemMetadataConfig::default(),
                        doris_buckets: "10".to_string(),
                        doris_replication_num: None,
                        sync_default_value: true,
                        timestamp_precision_override: adv_tgt.timestamp_precision,
                        custom_primary_keys: vec![],
                        column_type_overrides: collect_mapping_type_overrides(
                            &config.field_mappings,
                            &BTreeMap::new(),
                        ),
                        excluded_columns: vec![],
                    },
                );
                mc.execute_sql(&built.ddl).await?;
            }
            mc.introspect_table_schema(&config.target.database, &config.target.table)
                .await
        }
        other => Err(anyhow!("unexpected target engine {:?} in fast path", other)),
    }
}

pub(super) async fn cleanup_staging_table(
    target_ds: &DataSourceSpec,
    database: &str,
    staging_table: Option<&str>,
    adv: &EffectiveAdvancedParams,
    timezone: &str,
) {
    if let Some(stg) = staging_table {
        let _ = execute_target_sql(
            target_ds,
            &format!(
                "DROP TABLE IF EXISTS `{}`.`{}`",
                database.replace('`', "``"),
                stg.replace('`', "``")
            ),
            adv,
            timezone,
        )
        .await;
    }
}

pub(super) async fn execute_target_sql(
    target_ds: &DataSourceSpec,
    sql: &str,
    adv: &EffectiveAdvancedParams,
    timezone: &str,
) -> Result<()> {
    match target_ds.engine_type {
        EngineType::Doris => DorisSqlClient::connect(target_ds, adv)?.execute_sql(sql).await,
        EngineType::Mysql => {
            MysqlClient::connect(target_ds, adv, timezone)?
                .execute_sql(sql)
                .await
        }
        other => Err(anyhow!("execute_target_sql unsupported for {:?}", other)),
    }
}

pub(super) async fn execute_target_statements(
    target_ds: &DataSourceSpec,
    raw_sql: &str,
    adv: &EffectiveAdvancedParams,
    timezone: &str,
) -> Result<()> {
    match target_ds.engine_type {
        EngineType::Doris => {
            DorisSqlClient::connect(target_ds, adv)?
                .execute_statements(raw_sql)
                .await
        }
        EngineType::Mysql => {
            MysqlClient::connect(target_ds, adv, timezone)?
                .execute_statements(raw_sql)
                .await
        }
        other => Err(anyhow!("execute_target_statements unsupported for {:?}", other)),
    }
}
