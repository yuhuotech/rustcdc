use super::*;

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

    let use_atomic_swap = adv_tgt.atomic_swap && config.target.truncate_before_write;
    if use_atomic_swap && !tgt_sink.supports_atomic_swap() {
        return Err(anyhow!(
            "FATAL_POLICY_ERROR: 目标连接器 {:?} 暂不支持 sink.atomic-swap=true 原子换表，拒绝静默降级为原地清表 TRUNCATE ({}.{})",
            target_ds.engine_type,
            config.target.database,
            config.target.table
        ));
    }

    let src_res = ResourceId::new(&config.source.database, &config.source.table);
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
            column_type_overrides: BTreeMap::new(),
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
        let stg = tgt_sink
            .begin_atomic_swap(&tgt_res, run_id, rendered_pre_sql)
            .await?;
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
            .prepare_target(&tgt_res, config.target.truncate_before_write, rendered_pre_sql)
            .await?;
        (tgt_res.clone(), None)
    };

    let read_cols: Vec<String> = if config.field_mappings.is_empty() {
        src_schema.columns.iter().map(|c| c.name.clone()).collect()
    } else {
        let mut set = Vec::new();
        for m in &config.field_mappings {
            if let Some(sc) = m.source_column.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
                let is_nested_path = sc.contains('.') || sc.contains('[') || sc.starts_with('$');
                let col_to_read = if is_nested_path
                    && source_ds.engine_type != EngineType::Elasticsearch
                {
                    // For MongoDB/SQL/Kafka/HDFS, fetch the top-level root column/document so
                    // `RowRecord::get_path` can traverse nested objects & arrays cleanly.
                    rustcdc_protocol::extract_root_column_name(sc)
                } else {
                    sc.strip_prefix("$.")
                        .or_else(|| sc.strip_prefix('$'))
                        .unwrap_or(sc)
                };
                if !col_to_read.is_empty()
                    && !set.iter().any(|x: &String| x.eq_ignore_ascii_case(col_to_read))
                {
                    set.push(col_to_read.to_string());
                }
            }
        }
        set
    };

    let concurrency = config.channel.concurrency.max(1);
    let splits = src_batch
        .plan_splits(
            &src_res,
            config.source.split_pk.as_deref(),
            rendered_where,
            concurrency,
        )
        .await?;

    let est_total: u64 = splits.iter().filter_map(|s| s.estimated_rows).sum();
    if est_total > 0 {
        counters.total_rows.store(est_total, Ordering::Relaxed);
    }

    if let Some(cp) = control_plane {
        cp.report_log_line(
            task_id,
            run_id,
            fencing_token,
            "INFO",
            format!(
                "通用连接器离线流水线就绪: {:?}({}) -> {:?}({}), 分片数={}, 并发={}",
                source_ds.engine_type,
                src_res,
                target_ds.engine_type,
                tgt_res,
                splits.len(),
                concurrency
            ),
        )
        .await;
    }

    let limiter = Arc::new(TokenBucketLimiter::new(
        config.channel.rate_limit,
        config.channel.rate_limit_unit,
    ));
    let sem = Arc::new(Semaphore::new(concurrency as usize));
    let failed_flag = Arc::new(AtomicBool::new(false));
    let batch_size = config.target.batch_size.max(1);
    let isolate_dirty = config.channel.dirty_threshold > 0.0;
    let mut join_set: JoinSet<Result<()>> = JoinSet::new();

    for split_ref in &splits {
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
        let src_res_c = src_res.clone();
        let tgt_res_c = write_res.clone();
        let read_cols_c = read_cols.clone();
        let cfg_c = config.clone();
        let biz_date_c = biz_date.to_string();
        let sched_c = scheduled_for.map(str::to_string);
        let tz_c = timezone.to_string();
        let tgt_schema_c = target_schema.clone();
        let counters_c = counters.clone();
        let limiter_c = limiter.clone();
        let stop_rx_c = stop_rx.clone();
        let failed_c = failed_flag.clone();
        let fencing_c = fencing_triggered.clone();
        let cp_c = control_plane.cloned();

        join_set.spawn(async move {
            let _permit = permit;
            if *stop_rx_c.borrow()
                || failed_c.load(Ordering::Relaxed)
                || fencing_c.load(Ordering::Acquire)
            {
                return Ok::<(), anyhow::Error>(());
            }
            let mut cb: BatchCallback<'_> = Box::new(move |batch: Vec<RowRecord>| {
                let tgt_sink_b = tgt_sink_c.clone();
                let tgt_res_b = tgt_res_c.clone();
                let cfg_b = cfg_c.clone();
                let biz_b = biz_date_c.clone();
                let sched_b = sched_c.clone();
                let tz_b = tz_c.clone();
                let tgt_schema_b = tgt_schema_c.clone();
                let counters_b = counters_c.clone();
                let limiter_b = limiter_c.clone();
                let mut stop_b = stop_rx_c.clone();
                let failed_b = failed_c.clone();
                let fencing_b = fencing_c.clone();
                let cp_b = cp_c.clone();
                Box::pin(async move {
                    check_offline_lease_and_fencing(cp_b.as_ref(), &fencing_b)?;
                    if *stop_b.borrow() || failed_b.load(Ordering::Relaxed) {
                        return Err(anyhow!("Offline run cancelled"));
                    }
                    let raw_len = batch.len() as u64;
                    counters_b.rows_read.fetch_add(raw_len, Ordering::Relaxed);

                    let mut mapped_events = Vec::with_capacity(batch.len());
                    let mut batch_bytes = 0usize;
                    for row in batch {
                        match apply_field_mappings_at_tz(
                            &row,
                            &cfg_b.field_mappings,
                            &biz_b,
                            sched_b.as_deref(),
                            &cfg_b.schedule_params,
                            &tz_b,
                        ) {
                            Ok(mapped) => {
                                batch_bytes += estimate_row_bytes(&mapped);
                                mapped_events.push((DmlOp::Insert, mapped));
                            }
                            Err(e) => {
                                counters_b.dirty_rows.fetch_add(1, Ordering::Relaxed);
                                if !isolate_dirty {
                                    return Err(e);
                                }
                                if let Some(ref api) = cp_b {
                                    let _ = api
                                        .report_dirty_record(&DirtyRecordReport {
                                            task_id,
                                            run_id,
                                            fencing_token,
                                            source_db: cfg_b.source.database.clone(),
                                            source_table: cfg_b.source.table.clone(),
                                            reason: e.to_string(),
                                            raw_sample: serde_json::to_value(&row).ok(),
                                            doris_error_url: None,
                                        })
                                        .await;
                                }
                            }
                        }
                    }

                    if !mapped_events.is_empty() {
                        if !limiter_b
                            .acquire_cancellable(mapped_events.len(), batch_bytes, &mut stop_b)
                            .await
                        {
                            return Err(anyhow!("Offline run cancelled"));
                        }
                        if *stop_b.borrow() {
                            return Err(anyhow!("Offline run cancelled"));
                        }
                        let outcome = tgt_sink_b
                            .write_batch(
                                &tgt_res_b,
                                &mapped_events,
                                cfg_b.target.write_mode,
                                Some(&tgt_schema_b),
                                isolate_dirty,
                            )
                            .await?;
                        counters_b
                            .rows_written
                            .fetch_add(outcome.written_rows, Ordering::Relaxed);
                        let eff_bytes = if outcome.bytes_written > 0 {
                            outcome.bytes_written
                        } else {
                            batch_bytes as u64
                        };
                        counters_b
                            .bytes_written
                            .fetch_add(eff_bytes, Ordering::Relaxed);
                        let batch_dirty = (outcome.dirty_rows.len() as u64).max(outcome.filtered_rows);
                        if batch_dirty > 0 {
                            counters_b
                                .dirty_rows
                                .fetch_add(batch_dirty, Ordering::Relaxed);
                            if let Some(ref api) = cp_b {
                                if !outcome.dirty_rows.is_empty() {
                                    for (row, err) in outcome.dirty_rows.iter().take(5) {
                                        let _ = api
                                            .report_dirty_record(&DirtyRecordReport {
                                                task_id,
                                                run_id,
                                                fencing_token,
                                                source_db: cfg_b.source.database.clone(),
                                                source_table: cfg_b.source.table.clone(),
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
                                            source_db: cfg_b.source.database.clone(),
                                            source_table: cfg_b.source.table.clone(),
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
                        if cfg_b.channel.dirty_threshold_unit
                            == rustcdc_protocol::DirtyThresholdUnit::Rows
                            || cfg_b.channel.dirty_threshold <= 0.0
                        {
                            check_dirty_threshold(
                                counters_b.dirty_rows.load(Ordering::Relaxed),
                                counters_b.rows_read.load(Ordering::Relaxed),
                                cfg_b.channel.dirty_threshold,
                                cfg_b.channel.dirty_threshold_unit,
                            )?;
                        }
                    }
                    Ok(())
                })
            });

            src_batch_c
                .read_split(&src_res_c, &read_cols_c, &split, batch_size, &mut cb)
                .await?;
            Ok(())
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
    if let Err(e) = src_batch.finish_splits(&splits).await {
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
            .commit_atomic_swap(&tgt_res, stg, rendered_post_sql)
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
        tgt_sink.finalize_target(&tgt_res, rendered_post_sql).await?;
    }
    Ok(target_schema)
}
