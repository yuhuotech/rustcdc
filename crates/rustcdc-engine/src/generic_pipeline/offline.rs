use super::*;
use crate::offline::{
    can_retry_split, is_single_target_truncate_sql, is_target_write_idempotent,
    is_transient_split_error, resolve_offline_read_columns, transform_and_chunk_offline_batch,
    AbortOnDropGuard, PreparedOfflineBatch,
};
use rustcdc_connector_api::split_util::{
    effective_split_count, expand_db_table_patterns, expand_table_placeholder_for_engine,
    format_qualified_table, round_robin_interleave_by_key,
};
use std::sync::atomic::AtomicU64;

/// Generic Trait-based offline pipeline supporting ANY registered source/target connector pair
/// (Elasticsearch, Kafka, COS/S3, PostgreSQL, MongoDB, Redis, MySQL, Doris).
#[allow(clippy::too_many_arguments)]
pub(crate) async fn run_generic_offline_pipeline(
    task_id: i64,
    run_id: i64,
    fencing_token: i64,
    biz_date: &str,
    scheduled_for: Option<&str>,
    source_ds: &DataSourceSpec,
    target_ds: &DataSourceSpec,
    config: &OfflineTaskConfig,
    adv_src: &EffectiveAdvancedParams,
    adv_tgt: &EffectiveAdvancedParams,
    rendered_where: Option<&str>,
    rendered_pre_sql: Option<&str>,
    rendered_post_sql: Option<&str>,
    counters: &SharedCounters,
    control_plane: Option<&ControlPlaneClient>,
    fencing_triggered: &Arc<AtomicBool>,
    mut stop_rx: watch::Receiver<bool>,
    timezone: &str,
) -> Result<TableSchema> {
    check_offline_lease_and_fencing(control_plane, fencing_triggered)?;
    let reg = build_default_registry();
    let src_factory = reg.get(source_ds.engine_type)?;
    let tgt_factory = reg.get(target_ds.engine_type)?;

    // Validate optional read-only custom SQL (DQL) source fail-fast via AST and attach cleanly
    let mut effective_source_ds = source_ds.clone();
    if let Some(raw_sql) = config
        .source
        .custom_sql
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let rendered_custom_sql = crate::transform::render_schedule_macros_at_tz(
            raw_sql,
            biz_date,
            scheduled_for,
            &config.schedule_params,
            timezone,
        );
        let validated =
            crate::custom_sql::validate_readonly_custom_sql(&rendered_custom_sql, source_ds.engine_type)?;
        effective_source_ds
            .extra_config
            .insert("__custom_sql__".to_string(), serde_json::Value::String(validated));
    }

    let src_catalog = src_factory.create_catalog(&effective_source_ds, adv_src)?;
    let tgt_catalog = tgt_factory.create_catalog(target_ds, adv_tgt)?;
    let src_batch = src_factory.create_batch_source(&effective_source_ds, adv_src)?;
    let tgt_sink = tgt_factory.create_batch_sink(target_ds, adv_tgt)?;

    let qual_tgt = format_qualified_table(
        target_ds.engine_type,
        &config.target.database,
        &config.target.table,
    );
    let expanded_pre_sql = rendered_pre_sql
        .map(|s| expand_table_placeholder_for_engine(s, &qual_tgt, target_ds.engine_type));
    let expanded_post_sql = rendered_post_sql
        .map(|s| expand_table_placeholder_for_engine(s, &qual_tgt, target_ds.engine_type));
    let pre_sql_is_self_truncate = expanded_pre_sql.as_deref().is_some_and(|pre| {
        is_single_target_truncate_sql(pre, &config.target.database, &config.target.table)
    });
    let effective_truncate = config.target.truncate_before_write || pre_sql_is_self_truncate;
    if target_ds.engine_type == EngineType::Doris
        && (adv_tgt
            .doris_auto_partition_overwrite_mode
            .as_deref()
            .is_some_and(|m| m.eq_ignore_ascii_case("atomic"))
            || !adv_tgt.doris_overwrite_partitions.is_empty())
    {
        return Err(anyhow!(
            "FATAL_POLICY_ERROR: 通用连接器离线流水线暂不支持 Doris 原子分区覆写 (autoPartitionOverwriteMode=atomic / doris.overwrite.partitions)，拒绝静默降级为直接追加写入 ({}.{})",
            config.target.database,
            config.target.table
        ));
    }
    let use_atomic_swap = adv_tgt.atomic_swap && effective_truncate;
    if use_atomic_swap && !tgt_sink.supports_atomic_swap() {
        return Err(anyhow!(
            "FATAL_POLICY_ERROR: 目标连接器 {:?} 暂不支持 sink.atomic-swap=true 原子换表，拒绝静默降级为原地清表 TRUNCATE ({}.{})",
            target_ds.engine_type,
            config.target.database,
            config.target.table
        ));
    }

    // Validate row_filter & mandatory_encoding BEFORE creating any staging table or mutating target
    let row_filter_opt: Option<Arc<RowFilterExpr>> = config
        .source
        .row_filter
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|rf| RowFilterExpr::parse(rf).map(Arc::new))
        .transpose()?;
    let mandatory_encoding: Option<Arc<str>> = config
        .source
        .mandatory_encoding
        .as_deref()
        .or(adv_src.mandatory_encoding.as_deref())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(Arc::from);

    // P1-2: Expand sharded source patterns (`orders_[00-63]` / `db_[0-3], tbl_[00-15]`)
    let expanded_source_pairs: Vec<(String, String)> = if effective_source_ds
        .extra_config
        .contains_key("__custom_sql__")
    {
        vec![(config.source.database.clone(), config.source.table.clone())]
    } else {
        let pairs = expand_db_table_patterns(&config.source.database, &config.source.table)?;
        if pairs.is_empty() {
            vec![(config.source.database.clone(), config.source.table.clone())]
        } else {
            pairs
        }
    };
    let source_resources: Vec<ResourceId> = expanded_source_pairs
        .into_iter()
        .map(|(db, tbl)| ResourceId::new(db, tbl))
        .collect();
    let src_res = source_resources[0].clone();
    let tgt_res = ResourceId::new(&config.target.database, &config.target.table);

    let src_schema = match src_catalog.introspect_schema(&src_res).await {
        Ok(s) => s,
        Err(e) => {
            warn!(
                "Source schema introspection unavailable for {:?} {} ({}); proceeding with dynamic schema",
                source_ds.engine_type, src_res, e
            );
            TableSchema {
                database: config.source.database.clone(),
                table: config.source.table.clone(),
                columns: Vec::new(),
                primary_keys: Vec::new(),
                unique_keys: Vec::new(),
                comment: None,
                table_model: None,
            }
        }
    };

    validate_field_mapping_paths(&config.field_mappings)?;

    let ddl_schema = project_schema_for_field_mappings(&src_schema, config);
    if config.target.auto_create_table {
        let create_opts = CreateTableOptions {
            source_engine: source_ds.engine_type,
            target_engine: target_ds.engine_type,
            target_db: config.target.database.clone(),
            target_table: config.target.table.clone(),
            case_strategy: CaseStrategy::KeepSource,
            system_metadata: SystemMetadataConfig::default(),
            doris_buckets: adv_tgt.doris_buckets.clone(),
            doris_replication_num: adv_tgt.doris_replication_num,
            sync_default_value: true,
            timestamp_precision_override: adv_tgt.timestamp_precision,
            custom_primary_keys: vec![],
            column_type_overrides: collect_mapping_type_overrides(
                &config.field_mappings,
                &BTreeMap::new(),
            ),
            excluded_columns: vec![],
        };
        tgt_catalog
            .ensure_resource(&tgt_res, &ddl_schema, &create_opts)
            .await?;
    }

    let target_schema = merge_target_schema_with_fallback(
        target_ds.engine_type,
        &tgt_res,
        tgt_catalog.introspect_schema(&tgt_res).await,
        &ddl_schema,
    );

    let (write_res, staging_res) = if use_atomic_swap {
        // ENG-09: Pass None for pre_sql to begin_atomic_swap so staging table is created FIRST
        // without touching the live target table; skip single-target TRUNCATE pre_sql, and expand
        // `@table` to the staging table before running any remaining pre_sql on staging.
        let stg = tgt_sink.begin_atomic_swap(&tgt_res, run_id, None).await?;
        if let Some(staging_pre) = resolve_atomic_swap_staging_pre_sql(
            rendered_pre_sql,
            target_ds.engine_type,
            &config.target.database,
            &config.target.table,
            &stg,
        ) {
            if let Err(e) = tgt_sink.prepare_target(&stg, false, Some(&staging_pre)).await {
                let _ = tgt_sink.abort_atomic_swap(&tgt_res, &stg).await;
                return Err(e);
            }
        } else if pre_sql_is_self_truncate {
            if let Some(cp) = control_plane {
                cp.report_log_line(
                    task_id,
                    run_id,
                    fencing_token,
                    "INFO",
                    "已跳过冗余的单表 TRUNCATE pre_sql，防止在原子换表完成前清空生产原表".to_string(),
                )
                .await;
            }
        }
        if let Some(cp) = control_plane {
            cp.report_log_line(
                task_id,
                run_id,
                fencing_token,
                "INFO",
                format!(
                    "已启用原子换表 (atomic_swap=true)，先写入临时表 {}，完成后原子切换至 {}",
                    stg, tgt_res
                ),
            )
            .await;
        }
        (stg.clone(), Some(stg))
    } else {
        tgt_sink
            .prepare_target(
                &tgt_res,
                config.target.truncate_before_write,
                expanded_pre_sql.as_deref(),
            )
            .await?;
        (tgt_res.clone(), None)
    };

    let read_cols = resolve_offline_read_columns(
        &src_schema,
        &config.field_mappings,
        row_filter_opt.is_some(),
        source_ds.engine_type,
    );
    let target_is_idempotent = is_target_write_idempotent(
        config.target.write_mode,
        target_ds.engine_type,
        &target_schema,
    );

    let concurrency = config.channel.concurrency.max(1);
    let target_splits_per_table = if source_resources.len() > 1 {
        // When merging many sharded tables, keep per-table splits proportional so total split count stays bounded
        let explicit_factor = config.source.split_factor.or(adv_src.split_factor);
        match explicit_factor {
            Some(f) => f.clamp(1, 32),
            None => (concurrency / (source_resources.len() as u32)).max(1),
        }
    } else {
        effective_split_count(concurrency, config.source.split_factor.or(adv_src.split_factor))
    };

    let mut tagged_splits: Vec<(ResourceId, SplitPlan)> = Vec::new();
    let mut all_raw_splits: Vec<SplitPlan> = Vec::new();
    for res_item in &source_resources {
        match src_batch
            .plan_splits(
                res_item,
                config.source.split_pk.as_deref(),
                rendered_where,
                target_splits_per_table,
            )
            .await
        {
            Ok(part_splits) => {
                for sp in part_splits {
                    all_raw_splits.push(sp.clone());
                    tagged_splits.push((res_item.clone(), sp));
                }
            }
            Err(e) => {
                if !all_raw_splits.is_empty() {
                    let _ = src_batch.finish_splits(&all_raw_splits).await;
                }
                if let Some(ref stg) = staging_res {
                    let _ = tgt_sink.abort_atomic_swap(&tgt_res, stg).await;
                }
                return Err(e);
            }
        }
    }
    // Round-robin interleave across source databases/tables to balance load across shards (P1-2)
    let tagged_splits =
        round_robin_interleave_by_key(tagged_splits, |(r, _)| (r.namespace.clone(), r.name.clone()));

    let est_total: u64 = tagged_splits
        .iter()
        .filter_map(|(_, s)| s.estimated_rows)
        .sum();
    if est_total > 0 {
        counters.total_rows.store(est_total, Ordering::Relaxed);
    }

    let queue_cap = config.channel.channel_queue_capacity.max(1);
    let max_batch_bytes = (config.channel.batch_byte_size_mb as usize).saturating_mul(1024 * 1024);
    let split_max_retries = config.channel.split_max_retries;
    let split_retry_backoff_ms = config.channel.split_retry_backoff_ms.max(100);

    if let Some(cp) = control_plane {
        cp.report_log_line(
            task_id,
            run_id,
            fencing_token,
            "INFO",
            format!(
                "通用连接器离线流水线就绪: {:?}({} 张源表) -> {:?}({}), 总分片数={}, 并发={}, 队列深度={}, 批上限={}行/{}MiB, 分片重试={}次",
                source_ds.engine_type,
                source_resources.len(),
                target_ds.engine_type,
                tgt_res,
                tagged_splits.len(),
                concurrency,
                queue_cap,
                config.target.batch_size.max(1),
                config.channel.batch_byte_size_mb,
                split_max_retries,
            ),
        )
        .await;
    }

    let limiter = Arc::new(TokenBucketLimiter::from_offline_channel(&config.channel));
    let sem = Arc::new(Semaphore::new(concurrency as usize));
    let failed_flag = Arc::new(AtomicBool::new(false));
    let batch_size = config.target.batch_size.max(1);
    let isolate_dirty = config.channel.dirty_threshold > 0.0;
    let mut join_set: JoinSet<Result<()>> = JoinSet::new();

    for (split_idx, (split_res_ref, split_ref)) in tagged_splits.iter().enumerate() {
        if *stop_rx.borrow()
            || failed_flag.load(Ordering::Relaxed)
            || fencing_triggered.load(Ordering::Acquire)
        {
            break;
        }
        let permit = tokio::select! {
            biased;
            _ = stop_rx.changed() => break,
            res = sem.clone().acquire_owned() => res?,
        };
        if *stop_rx.borrow()
            || failed_flag.load(Ordering::Relaxed)
            || fencing_triggered.load(Ordering::Acquire)
        {
            drop(permit);
            break;
        }
        let split = split_ref.clone();
        let src_batch_c = src_batch.clone();
        let tgt_sink_c = tgt_sink.clone();
        let src_res_c = split_res_ref.clone();
        let tgt_res_c = write_res.clone();
        let read_cols_c = read_cols.clone();
        let mut cfg_c = config.clone();
        cfg_c.source.database = src_res_c.namespace.clone();
        cfg_c.source.table = src_res_c.name.clone();
        let biz_date_c = biz_date.to_string();
        let sched_c = scheduled_for.map(str::to_string);
        let tz_c = timezone.to_string();
        let rf_c = row_filter_opt.clone();
        let enc_c = mandatory_encoding.clone();
        let tgt_schema_c = target_schema.clone();
        let counters_c = counters.clone();
        let limiter_c = limiter.clone();
        let mut stop_rx_c = stop_rx.clone();
        let failed_c = failed_flag.clone();
        let fencing_c = fencing_triggered.clone();
        let cp_c = control_plane.cloned();

        join_set.spawn(async move {
            let _permit = permit;
            let mut panic_guard = crate::offline::ChunkPanicFailGuard::new(failed_c.clone());
            let mut attempt: u32 = 0;
            loop {
                if *stop_rx_c.borrow()
                    || failed_c.load(Ordering::Acquire)
                    || fencing_c.load(Ordering::Acquire)
                {
                    panic_guard.disarm();
                    return Ok::<(), anyhow::Error>(());
                }

                let attempt_counters = SharedCounters::new();
                let (tx, mut rx) = tokio::sync::mpsc::channel::<PreparedOfflineBatch>(queue_cap);
                let batches_written = Arc::new(AtomicU64::new(0));

                // Writer task consumes prepared batches concurrently with source reading
                let bw_w = batches_written.clone();
                let tgt_sink_w = tgt_sink_c.clone();
                let tgt_res_w = tgt_res_c.clone();
                let cfg_w = cfg_c.clone();
                let tgt_schema_w = tgt_schema_c.clone();
                let counters_w = attempt_counters.clone();
                let limiter_w = limiter_c.clone();
                let mut stop_w = stop_rx_c.clone();
                let failed_w = failed_c.clone();
                let fencing_w = fencing_c.clone();
                let cp_w = cp_c.clone();
                let writer_guard = AbortOnDropGuard::new(tokio::spawn(async move {
                    loop {
                        let t_wait_r = std::time::Instant::now();
                        let next_batch = rx.recv().await;
                        counters_w
                            .wait_reader_ms
                            .fetch_add(t_wait_r.elapsed().as_millis() as u64, Ordering::Relaxed);
                        let Some(prepared) = next_batch else {
                            break;
                        };
                        check_offline_lease_and_fencing(cp_w.as_ref(), &fencing_w)?;
                        if *stop_w.borrow() || failed_w.load(Ordering::Relaxed) {
                            return Err(anyhow!("Offline run cancelled"));
                        }
                        if prepared.rows.is_empty() {
                            continue;
                        }
                        if !limiter_w
                            .acquire_cancellable(
                                prepared.rows.len(),
                                prepared.approx_bytes,
                                &mut stop_w,
                            )
                            .await
                        {
                            return Err(anyhow!("Offline run cancelled"));
                        }
                        if *stop_w.borrow() {
                            return Err(anyhow!("Offline run cancelled"));
                        }
                        let mapped_events: Vec<(DmlOp, RowRecord)> = prepared
                            .rows
                            .into_iter()
                            .map(|r| (DmlOp::Insert, r))
                            .collect();
                        let t_write = std::time::Instant::now();
                        let outcome = tgt_sink_w
                            .write_batch(
                                &tgt_res_w,
                                &mapped_events,
                                cfg_w.target.write_mode,
                                Some(&tgt_schema_w),
                                isolate_dirty,
                            )
                            .await?;
                        counters_w
                            .write_ms
                            .fetch_add(t_write.elapsed().as_millis() as u64, Ordering::Relaxed);
                        counters_w
                            .rows_written
                            .fetch_add(outcome.written_rows, Ordering::Relaxed);
                        let eff_bytes = if outcome.bytes_written > 0 {
                            outcome.bytes_written
                        } else {
                            prepared.approx_bytes as u64
                        };
                        counters_w
                            .bytes_written
                            .fetch_add(eff_bytes, Ordering::Relaxed);
                        bw_w.fetch_add(1, Ordering::Relaxed);
                        let batch_dirty =
                            (outcome.dirty_rows.len() as u64).max(outcome.filtered_rows);
                        if batch_dirty > 0 {
                            counters_w
                                .dirty_rows
                                .fetch_add(batch_dirty, Ordering::Relaxed);
                            if let Some(ref api) = cp_w {
                                if !outcome.dirty_rows.is_empty() {
                                    for (row, err) in outcome.dirty_rows.iter().take(5) {
                                        let _ = api
                                            .report_dirty_record(&DirtyRecordReport {
                                                task_id,
                                                run_id,
                                                fencing_token,
                                                source_db: cfg_w.source.database.clone(),
                                                source_table: cfg_w.source.table.clone(),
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
                                            source_db: cfg_w.source.database.clone(),
                                            source_table: cfg_w.source.table.clone(),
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
                        }
                        if cfg_w.channel.dirty_threshold_unit
                            == rustcdc_protocol::DirtyThresholdUnit::Rows
                            || cfg_w.channel.dirty_threshold <= 0.0
                        {
                            check_dirty_threshold(
                                counters_w.dirty_rows.load(Ordering::Relaxed),
                                counters_w.rows_read.load(Ordering::Relaxed),
                                cfg_w.channel.dirty_threshold,
                                cfg_w.channel.dirty_threshold_unit,
                            )?;
                        }
                    }
                    Ok::<(), anyhow::Error>(())
                }));

                let last_cb_end = Arc::new(std::sync::Mutex::new(std::time::Instant::now()));
                let mut cb: BatchCallback<'_> = Box::new({
                    let tx_r = tx.clone();
                    let cfg_r = cfg_c.clone();
                    let biz_r = biz_date_c.clone();
                    let sched_r = sched_c.clone();
                    let tz_r = tz_c.clone();
                    let rf_r = rf_c.clone();
                    let enc_r = enc_c.clone();
                    let counters_r = attempt_counters.clone();
                    let stop_r = stop_rx_c.clone();
                    let failed_r = failed_c.clone();
                    let fencing_r = fencing_c.clone();
                    let cp_r = cp_c.clone();
                    let last_end_r = last_cb_end.clone();
                    move |batch: Vec<RowRecord>| {
                        let tx_b = tx_r.clone();
                        let cfg_b = cfg_r.clone();
                        let biz_b = biz_r.clone();
                        let sched_b = sched_r.clone();
                        let tz_b = tz_r.clone();
                        let rf_b = rf_r.clone();
                        let enc_b = enc_r.clone();
                        let counters_b = counters_r.clone();
                        let stop_b = stop_r.clone();
                        let failed_b = failed_r.clone();
                        let fencing_b = fencing_r.clone();
                        let cp_b = cp_r.clone();
                        let last_end_b = last_end_r.clone();
                        Box::pin(async move {
                            if let Ok(guard) = last_end_b.lock() {
                                counters_b.read_ms.fetch_add(
                                    guard.elapsed().as_millis() as u64,
                                    Ordering::Relaxed,
                                );
                            }
                            check_offline_lease_and_fencing(cp_b.as_ref(), &fencing_b)?;
                            if *stop_b.borrow() || failed_b.load(Ordering::Relaxed) {
                                return Err(anyhow!("Offline run cancelled"));
                            }
                            let prepared_batches = transform_and_chunk_offline_batch(
                                task_id,
                                run_id,
                                fencing_token,
                                batch,
                                &cfg_b,
                                &biz_b,
                                sched_b.as_deref(),
                                &tz_b,
                                rf_b.as_deref(),
                                enc_b.as_deref(),
                                batch_size,
                                max_batch_bytes,
                                &counters_b,
                                cp_b.as_ref(),
                                &fencing_b,
                            )
                            .await?;
                            for prep in prepared_batches {
                                let t_wait_w = std::time::Instant::now();
                                let send_res = tx_b.send(prep).await;
                                counters_b.wait_writer_ms.fetch_add(
                                    t_wait_w.elapsed().as_millis() as u64,
                                    Ordering::Relaxed,
                                );
                                if send_res.is_err() {
                                    return Err(anyhow!("offline writer task terminated early"));
                                }
                            }
                            if let Ok(mut guard) = last_end_b.lock() {
                                *guard = std::time::Instant::now();
                            }
                            Ok(())
                        })
                    }
                });

                let read_res = src_batch_c
                    .read_split(&src_res_c, &read_cols_c, &split, batch_size, &mut cb)
                    .await;
                drop(cb);
                drop(tx);
                let writer_res = match writer_guard.into_inner().await {
                    Ok(r) => r,
                    Err(je) => Err(anyhow!("generic offline writer task panicked: {}", je)),
                };
                let attempt_res = match (writer_res, read_res) {
                    (Err(we), _) => Err(we),
                    (Ok(()), Err(re)) => Err(re),
                    (Ok(()), Ok(_)) => Ok(()),
                };
                match attempt_res {
                    Ok(()) => {
                        counters_c.commit_attempt(&attempt_counters, task_id, &cfg_c.target.table);
                        if cfg_c.channel.dirty_threshold_unit
                            == rustcdc_protocol::DirtyThresholdUnit::Rows
                            || cfg_c.channel.dirty_threshold <= 0.0
                        {
                            check_dirty_threshold(
                                counters_c.dirty_rows.load(Ordering::Relaxed),
                                counters_c.rows_read.load(Ordering::Relaxed),
                                cfg_c.channel.dirty_threshold,
                                cfg_c.channel.dirty_threshold_unit,
                            )?;
                        }
                        panic_guard.disarm();
                        return Ok(());
                    }
                    Err(e) => {
                        let bw = batches_written.load(Ordering::Relaxed);
                        let retryable = attempt < split_max_retries
                            && !*stop_rx_c.borrow()
                            && !failed_c.load(Ordering::Relaxed)
                            && !fencing_c.load(Ordering::Acquire)
                            && is_transient_split_error(&e)
                            && can_retry_split(
                                bw,
                                cfg_c.target.write_mode,
                                target_is_idempotent,
                            );
                        if retryable {
                            attempt += 1;
                            counters_c.split_retries.fetch_add(1, Ordering::Relaxed);
                            let delay_ms = split_retry_backoff_ms
                                .saturating_mul(1u64 << (attempt - 1).min(5))
                                .min(30_000);
                            warn!(
                                "Generic offline split #{} ({}) failed transiently ({}), retrying {}/{} after {}ms",
                                split_idx, src_res_c, e, attempt, split_max_retries, delay_ms
                            );
                            if let Some(ref cp) = cp_c {
                                cp.report_log_line(
                                    task_id,
                                    run_id,
                                    fencing_token,
                                    "WARN",
                                    format!(
                                        "分片 #{} ({}) 遇瞬态异常，{}ms 后执行局部重试 ({}/{}): {}",
                                        split_idx, src_res_c, delay_ms, attempt, split_max_retries, e
                                    ),
                                )
                                .await;
                            }
                            tokio::select! {
                                _ = tokio::time::sleep(std::time::Duration::from_millis(delay_ms)) => {}
                                _ = stop_rx_c.changed() => {
                                    failed_c.store(true, Ordering::Relaxed);
                                    return Err(anyhow!("Offline run cancelled"));
                                }
                            }
                            continue;
                        }
                        failed_c.store(true, Ordering::Release);
                        panic_guard.disarm();
                        return Err(e);
                    }
                }
            }
        });
    }

    let mut first_err = None;
    let mut stop_aborted = false;
    loop {
        let next_res = if stop_aborted {
            join_set.join_next().await
        } else if *stop_rx.borrow() || fencing_triggered.load(Ordering::Acquire) {
            stop_aborted = true;
            failed_flag.store(true, Ordering::Relaxed);
            join_set.abort_all();
            continue;
        } else {
            tokio::select! {
                biased;
                _ = stop_rx.changed() => {
                    if *stop_rx.borrow() || fencing_triggered.load(Ordering::Acquire) {
                        stop_aborted = true;
                        failed_flag.store(true, Ordering::Relaxed);
                        join_set.abort_all();
                    }
                    continue;
                }
                res = join_set.join_next() => res,
            }
        };
        let Some(res) = next_res else {
            break;
        };
        match res {
            Ok(Ok(())) => {}
            Ok(Err(e)) => {
                failed_flag.store(true, Ordering::Relaxed);
                if first_err.is_none() {
                    first_err = Some(e);
                    stop_aborted = true;
                    join_set.abort_all();
                }
            }
            Err(je) if je.is_cancelled() => {}
            Err(je) => {
                failed_flag.store(true, Ordering::Relaxed);
                if first_err.is_none() {
                    first_err = Some(anyhow!("generic offline split worker panicked: {}", je));
                    stop_aborted = true;
                    join_set.abort_all();
                }
            }
        }
    }
    // Always release shared server-side split resources (e.g. ES shared PIT) regardless of outcome
    if let Err(e) = src_batch.finish_splits(&all_raw_splits).await {
        warn!("finish_splits cleanup failed (non-fatal): {}", e);
    }
    if let Some(e) = first_err {
        if let Some(ref stg) = staging_res {
            let _ = tgt_sink.abort_atomic_swap(&tgt_res, stg).await;
        }
        return Err(e);
    }
    if let Err(e) = check_offline_lease_and_fencing(control_plane, fencing_triggered) {
        if let Some(ref stg) = staging_res {
            let _ = tgt_sink.abort_atomic_swap(&tgt_res, stg).await;
        }
        return Err(e);
    }
    if *stop_rx.borrow() {
        if let Some(ref stg) = staging_res {
            let _ = tgt_sink.abort_atomic_swap(&tgt_res, stg).await;
        }
        return Err(anyhow!("Offline run cancelled by operator"));
    }

    if let Err(e) = check_dirty_threshold(
        counters.dirty_rows.load(Ordering::Relaxed),
        counters.rows_read.load(Ordering::Relaxed),
        config.channel.dirty_threshold,
        config.channel.dirty_threshold_unit,
    ) {
        if let Some(ref stg) = staging_res {
            let _ = tgt_sink.abort_atomic_swap(&tgt_res, stg).await;
        }
        return Err(e);
    }

    if let Err(e) = check_offline_lease_and_fencing(control_plane, fencing_triggered) {
        if let Some(ref stg) = staging_res {
            let _ = tgt_sink.abort_atomic_swap(&tgt_res, stg).await;
        }
        return Err(e);
    }
    if let Some(ref stg) = staging_res {
        if let Err(e) = tgt_sink
            .commit_atomic_swap(&tgt_res, stg, expanded_post_sql.as_deref())
            .await
        {
            let _ = tgt_sink.abort_atomic_swap(&tgt_res, stg).await;
            return Err(e);
        }
        if let Some(cp) = control_plane {
            cp.report_log_line(
                task_id,
                run_id,
                fencing_token,
                "INFO",
                format!("原子换表提交成功: {} -> {}", stg, tgt_res),
            )
            .await;
        }
    } else {
        tgt_sink
            .finalize_target(&tgt_res, expanded_post_sql.as_deref())
            .await?;
    }
    Ok(target_schema)
}

/// Resolves the `pre_sql` to execute on the newly created atomic-swap staging table (ENG-09).
/// - Single-target `TRUNCATE` statements targeting the live table are skipped (`None`) so the live
///   production table is never truncated before swap completes.
/// - Any other non-empty `pre_sql` has `@table` expanded to the **staging** table identifier.
pub(super) fn resolve_atomic_swap_staging_pre_sql(
    rendered_pre_sql: Option<&str>,
    target_engine: EngineType,
    target_db: &str,
    target_table: &str,
    staging: &ResourceId,
) -> Option<String> {
    let raw = rendered_pre_sql.map(str::trim).filter(|s| !s.is_empty())?;
    let qual_tgt = format_qualified_table(target_engine, target_db, target_table);
    let expanded_live = expand_table_placeholder_for_engine(raw, &qual_tgt, target_engine);
    if is_single_target_truncate_sql(&expanded_live, target_db, target_table) {
        return None;
    }
    let qual_stg = format_qualified_table(target_engine, &staging.namespace, &staging.name);
    Some(expand_table_placeholder_for_engine(
        raw,
        &qual_stg,
        target_engine,
    ))
}
