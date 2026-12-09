use super::*;

#[allow(clippy::too_many_arguments)]
pub(super) async fn execute_offline_pipeline(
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
    adv_all: &EffectiveAdvancedParams,
    rendered_where: Option<&str>,
    rendered_pre_sql: Option<&str>,
    rendered_post_sql: Option<&str>,
    counters: &SharedCounters,
    control_plane: Option<&ControlPlaneClient>,
    fencing_triggered: &Arc<AtomicBool>,
    mut stop_rx: watch::Receiver<bool>,
    timezone: &str,
) -> Result<TableSchema> {
    // 0. Guard against self-referential physical source/target BEFORE any DDL or TRUNCATE runs (P0-1)
    check_offline_lease_and_fencing(control_plane, fencing_triggered)?;
    validate_offline_safety(source_ds, target_ds, config)?;
    verify_distinct_physical_tables(source_ds, target_ds, config, adv_src, adv_tgt, timezone)
        .await?;

    // 0.5 Dispatch non-(MySQL/Doris <-> MySQL/Doris) pairs, custom_sql sources, or sharded table patterns
    // (`orders_[00-63]` / comma lists) through the unified Connector Trait pipeline.
    let has_custom_sql = config
        .source
        .custom_sql
        .as_deref()
        .map(str::trim)
        .is_some_and(|s| !s.is_empty());
    let has_sharded_sources =
        expand_db_table_patterns(&config.source.database, &config.source.table)
            .map(|v| v.len() > 1)
            .unwrap_or(false);
    if has_custom_sql
        || has_sharded_sources
        || !matches!(source_ds.engine_type, EngineType::Mysql | EngineType::Doris)
        || !matches!(target_ds.engine_type, EngineType::Mysql | EngineType::Doris)
    {
        return crate::generic_pipeline::run_generic_offline_pipeline(
            task_id,
            run_id,
            fencing_token,
            biz_date,
            scheduled_for,
            source_ds,
            target_ds,
            config,
            adv_src,
            adv_tgt,
            rendered_where,
            rendered_pre_sql,
            rendered_post_sql,
            counters,
            control_plane,
            fencing_triggered,
            stop_rx,
            timezone,
        )
        .await;
    }

    // 1. Introspect source schema
    let src_schema: TableSchema = match source_ds.engine_type {
        EngineType::Mysql => {
            let mc = MysqlClient::connect(source_ds, adv_src, timezone)?;
            mc.introspect_table_schema(&config.source.database, &config.source.table)
                .await?
        }
        EngineType::Doris => {
            let dc = DorisSqlClient::connect(source_ds, adv_src)?;
            dc.introspect_table_schema(&config.source.database, &config.source.table)
                .await?
        }
        other => {
            return Err(anyhow!(
                "unexpected engine {:?} in MySQL/Doris offline fast path",
                other
            ))
        }
    };

    // 2. Ensure target table exists (when auto_create_table is enabled)
    let target_schema = ensure_or_introspect_target(
        source_ds.engine_type,
        target_ds,
        &src_schema,
        config,
        adv_tgt,
        timezone,
    )
    .await?;

    let target_is_unique = target_schema.is_doris_unique();

    // 3. Atomic swap staging table (when `sink.atomic-swap=true` + `truncate_before_write`) OR in-place truncate + pre_sql
    check_offline_lease_and_fencing(control_plane, fencing_triggered)?;
    let use_atomic_swap = adv_tgt.atomic_swap && config.target.truncate_before_write;
    let staging_table_name = if use_atomic_swap {
        if target_ds.engine_type == EngineType::Mysql {
            let mc = MysqlClient::connect(target_ds, adv_tgt, timezone)?;
            let deps = mc
                .list_table_triggers_and_fks(&config.target.database, &config.target.table)
                .await?;
            if !deps.is_empty() {
                return Err(anyhow!(
                    "FATAL_POLICY_ERROR: MySQL 目标表 {}.{} 存在触发器或外键依赖 ({})，CREATE TABLE LIKE + RENAME TABLE 原子换表会丢失既有表行为，已拒绝执行（请关闭 sink.atomic-swap 或先移除依赖）",
                    config.target.database,
                    config.target.table,
                    deps.join(", ")
                ));
            }
        }
        let stg = build_atomic_swap_temp_table_name("s", &config.target.table, run_id);
        let fq_stg = format!(
            "`{}`.`{}`",
            config.target.database.replace('`', "``"),
            stg.replace('`', "``")
        );
        let fq_real = format!(
            "`{}`.`{}`",
            config.target.database.replace('`', "``"),
            config.target.table.replace('`', "``")
        );
        execute_target_sql(
            target_ds,
            &format!("DROP TABLE IF EXISTS {}", fq_stg),
            adv_tgt,
            timezone,
        )
        .await?;
        execute_target_sql(
            target_ds,
            &format!("CREATE TABLE {} LIKE {}", fq_stg, fq_real),
            adv_tgt,
            timezone,
        )
        .await?;
        if let Some(cp) = control_plane {
            cp.report_log_line(
                task_id,
                run_id,
                fencing_token,
                "INFO",
                format!("已启用原子切换模式：写入临时表 {}，完成后原子替换 {}", stg, config.target.table),
            )
            .await;
        }
        Some(stg)
    } else {
        if config.target.truncate_before_write {
            let trunc_sql = format!(
                "TRUNCATE TABLE `{}`.`{}`",
                config.target.database.replace('`', "``"),
                config.target.table.replace('`', "``")
            );
            execute_target_sql(target_ds, &trunc_sql, adv_tgt, timezone).await?;
        }
        None
    };

    // Wrap everything after staging creation up through pre-swap validation so ANY failure path
    // deterministically cleans up the staging table (CORE-P0-12).
    let load_res: Result<()> = async {
        let mut write_config = config.clone();
        if let Some(ref stg) = staging_table_name {
            write_config.target.table = stg.clone();
        }
        let write_cfg_ref = &write_config;
        if let Some(pre) = rendered_pre_sql.filter(|s| !s.trim().is_empty()) {
            check_offline_lease_and_fencing(control_plane, fencing_triggered)?;
            let qual_write = format_qualified_table(
                target_ds.engine_type,
                &write_cfg_ref.target.database,
                &write_cfg_ref.target.table,
            );
            let expanded_pre = expand_table_placeholder(pre, &qual_write);
            execute_target_statements(target_ds, &expanded_pre, adv_tgt, timezone).await?;
        }

        // 4. Determine source columns to project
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
        let read_cols: Vec<String> = if config.field_mappings.is_empty() {
            src_schema.columns.iter().map(|c| c.name.clone()).collect()
        } else if row_filter_opt.is_some() {
            // Fetch all source columns when row_filter is configured so filters on unmapped columns still work
            src_schema.columns.iter().map(|c| c.name.clone()).collect()
        } else {
            let mut set = Vec::new();
            for m in &config.field_mappings {
                if let Some(sc) = m.source_column.as_deref().filter(|s| !s.is_empty()) {
                    if !set.iter().any(|x: &String| x.eq_ignore_ascii_case(sc)) {
                        set.push(sc.to_string());
                    }
                }
            }
            if set.is_empty() {
                src_schema.columns.iter().map(|c| c.name.clone()).collect()
            } else {
                set
            }
        };

        let limiter = TokenBucketLimiter::from_offline_channel(&config.channel);
        let concurrency = config.channel.concurrency.max(1) as usize;
        let batch_size = config.target.batch_size.max(1);
        let max_batch_bytes = (config.channel.batch_byte_size_mb as usize).saturating_mul(1024 * 1024);
        let queue_cap = config.channel.channel_queue_capacity.max(1);
        let split_max_retries = config.channel.split_max_retries;
        let split_retry_backoff_ms = config.channel.split_retry_backoff_ms.max(100);
        let isolate_dirty = config.channel.dirty_threshold > 0.0;
        let sink_client = TargetSinkClient::connect(target_ds, adv_tgt, timezone)?;

        // 5. Execute chunked parallel read & write via `JoinSet` with bounded per-split async
        // reader->writer channels and per-split transient failover retries.
        match source_ds.engine_type {
            EngineType::Mysql => {
                let mc = MysqlClient::connect(source_ds, adv_src, timezone)?;
                let chunk_size = adv_all.snapshot_chunk_size.max(batch_size);
                let (chunks, est_rows) = plan_mysql_chunks(
                    &mc,
                    &src_schema,
                    config.source.split_pk.as_deref(),
                    rendered_where,
                    chunk_size,
                )
                .await?;
                counters.total_rows.store(est_rows, Ordering::Relaxed);
                if rendered_where.is_none() {
                    if let Ok(map) = mc
                        .fetch_table_estimates_batch(std::slice::from_ref(&config.source.database))
                        .await
                    {
                        if let Some(est) = map.get(&(
                            config.source.database.to_ascii_lowercase(),
                            config.source.table.to_ascii_lowercase(),
                        )) {
                            counters.total_bytes.store(est.data_bytes, Ordering::Relaxed);
                        }
                    }
                }
                if let Some(cp) = control_plane {
                    cp.report_log_line(
                        task_id,
                        run_id,
                        fencing_token,
                        "INFO",
                        format!(
                            "源表结构与目标表已就绪，切分 {} 个无锁分片（并发度 {}，队列深度 {}，批上限 {} 行 / {} MiB，分片重试 {} 次）",
                            chunks.len(),
                            concurrency,
                            queue_cap,
                            batch_size,
                            config.channel.batch_byte_size_mb,
                            split_max_retries,
                        ),
                    )
                    .await;
                }

                let sem = Arc::new(Semaphore::new(concurrency));
                let failed_flag = Arc::new(AtomicBool::new(false));
                let mut join_set: JoinSet<Result<()>> = JoinSet::new();
                for (chunk_idx, chunk) in chunks.into_iter().enumerate() {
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
                    let mc_c = mc.clone();
                    let src_schema_c = src_schema.clone();
                    let read_cols_c = read_cols.clone();
                    let sink_c = sink_client.clone();
                    let target_schema_c = target_schema.clone();
                    let cfg_c = write_cfg_ref.clone();
                    let biz_c = biz_date.to_string();
                    let sched_c = scheduled_for.map(str::to_string);
                    let tz_c = timezone.to_string();
                    let rf_c = row_filter_opt.clone();
                    let enc_c = mandatory_encoding.clone();
                    let counters_c = counters.clone();
                    let limiter_c = limiter.clone();
                    let cp_c = control_plane.cloned();
                    let mut stop_c = stop_rx.clone();
                    let failed_c = failed_flag.clone();
                    let fencing_c = fencing_triggered.clone();

                    join_set.spawn(async move {
                        let _permit = permit;
                        let mut attempt: u32 = 0;
                        loop {
                            let (tx, mut rx) =
                                tokio::sync::mpsc::channel::<PreparedOfflineBatch>(queue_cap);
                            let batches_written = Arc::new(AtomicU64::new(0));

                            // Writer task consumes prepared batches concurrently with source reading
                            let bw_w = batches_written.clone();
                            let sink_w = sink_c.clone();
                            let tgt_schema_w = target_schema_c.clone();
                            let cfg_w = cfg_c.clone();
                            let counters_w = counters_c.clone();
                            let limiter_w = limiter_c.clone();
                            let cp_w = cp_c.clone();
                            let mut stop_w = stop_c.clone();
                            let failed_w = failed_c.clone();
                            let fencing_w = fencing_c.clone();
                            let writer_handle = tokio::spawn(async move {
                                loop {
                                    let t_wait_r = std::time::Instant::now();
                                    let next_batch = rx.recv().await;
                                    counters_w.wait_reader_ms.fetch_add(
                                        t_wait_r.elapsed().as_millis() as u64,
                                        Ordering::Relaxed,
                                    );
                                    let Some(prepared) = next_batch else {
                                        break;
                                    };
                                    if *stop_w.borrow() {
                                        return Err(anyhow!("Offline run cancelled by operator"));
                                    }
                                    if failed_w.load(Ordering::Relaxed) {
                                        return Err(anyhow!(
                                            "Offline run aborted due to sibling chunk error"
                                        ));
                                    }
                                    write_fast_path_prepared_batch(
                                        task_id,
                                        run_id,
                                        fencing_token,
                                        prepared,
                                        &cfg_w,
                                        &sink_w,
                                        &tgt_schema_w,
                                        target_is_unique,
                                        isolate_dirty,
                                        &counters_w,
                                        &limiter_w,
                                        cp_w.as_ref(),
                                        &fencing_w,
                                        &mut stop_w,
                                    )
                                    .await?;
                                    bw_w.fetch_add(1, Ordering::Relaxed);
                                }
                                Ok::<(), anyhow::Error>(())
                            });

                            // Reader + transformer pushes bounded batches into `tx`
                            let last_cb_end =
                                Arc::new(std::sync::Mutex::new(std::time::Instant::now()));
                            let read_res = read_mysql_chunk_in_batches(
                                &mc_c,
                                &src_schema_c,
                                &read_cols_c,
                                &chunk,
                                batch_size,
                                |batch| {
                                    let tx_b = tx.clone();
                                    let cfg_b = cfg_c.clone();
                                    let biz_b = biz_c.clone();
                                    let sched_b = sched_c.clone();
                                    let tz_b = tz_c.clone();
                                    let rf_b = rf_c.clone();
                                    let enc_b = enc_c.clone();
                                    let counters_b = counters_c.clone();
                                    let cp_b = cp_c.clone();
                                    let stop_b = stop_c.clone();
                                    let failed_b = failed_c.clone();
                                    let fencing_b = fencing_c.clone();
                                    let last_end_b = last_cb_end.clone();
                                    async move {
                                        if let Ok(guard) = last_end_b.lock() {
                                            counters_b.read_ms.fetch_add(
                                                guard.elapsed().as_millis() as u64,
                                                Ordering::Relaxed,
                                            );
                                        }
                                        check_offline_lease_and_fencing(cp_b.as_ref(), &fencing_b)?;
                                        if *stop_b.borrow() {
                                            return Err(anyhow!(
                                                "Offline run cancelled by operator"
                                            ));
                                        }
                                        if failed_b.load(Ordering::Relaxed) {
                                            return Err(anyhow!(
                                                "Offline run aborted due to sibling chunk error"
                                            ));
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
                                                return Err(anyhow!(
                                                    "offline chunk writer terminated early"
                                                ));
                                            }
                                        }
                                        if let Ok(mut guard) = last_end_b.lock() {
                                            *guard = std::time::Instant::now();
                                        }
                                        Ok(())
                                    }
                                },
                            )
                            .await;
                            drop(tx);
                            let writer_res = match writer_handle.await {
                                Ok(r) => r,
                                Err(je) => Err(anyhow!("offline writer task panicked: {}", je)),
                            };
                            let attempt_res = match (writer_res, read_res) {
                                (Err(we), _) => Err(we),
                                (Ok(()), Err(re)) => Err(re),
                                (Ok(()), Ok(_)) => Ok(()),
                            };
                            match attempt_res {
                                Ok(()) => return Ok(()),
                                Err(e) => {
                                    let bw = batches_written.load(Ordering::Relaxed);
                                    let retryable = attempt < split_max_retries
                                        && !*stop_c.borrow()
                                        && !failed_c.load(Ordering::Relaxed)
                                        && !fencing_c.load(Ordering::Acquire)
                                        && is_transient_split_error(&e)
                                        && can_retry_split(bw, cfg_c.target.write_mode);
                                    if retryable {
                                        attempt += 1;
                                        counters_c.split_retries.fetch_add(1, Ordering::Relaxed);
                                        let delay_ms = split_retry_backoff_ms
                                            .saturating_mul(1u64 << (attempt - 1).min(5))
                                            .min(30_000);
                                        warn!(
                                            "MySQL offline split #{} failed with transient error ({}), retrying {}/{} after {}ms",
                                            chunk_idx, e, attempt, split_max_retries, delay_ms
                                        );
                                        if let Some(ref cp) = cp_c {
                                            cp.report_log_line(
                                                task_id,
                                                run_id,
                                                fencing_token,
                                                "WARN",
                                                format!(
                                                    "分片 #{} 遇到瞬态异常，{}ms 后执行局部重试 ({}/{}): {}",
                                                    chunk_idx, delay_ms, attempt, split_max_retries, e
                                                ),
                                            )
                                            .await;
                                        }
                                        tokio::select! {
                                            _ = tokio::time::sleep(std::time::Duration::from_millis(delay_ms)) => {}
                                            _ = stop_c.changed() => {
                                                failed_c.store(true, Ordering::Relaxed);
                                                return Err(anyhow!("Offline run cancelled by operator"));
                                            }
                                        }
                                        continue;
                                    }
                                    failed_c.store(true, Ordering::Relaxed);
                                    return Err(e);
                                }
                            }
                        }
                    });
                }
                let mut first_err: Option<anyhow::Error> = None;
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
                                first_err = Some(anyhow!("offline chunk worker panicked: {}", je));
                                stop_aborted = true;
                                join_set.abort_all();
                            }
                        }
                    }
                }
                check_offline_lease_and_fencing(control_plane, fencing_triggered)?;
                if let Some(e) = first_err {
                    return Err(e);
                }
                if *stop_rx.borrow() {
                    return Err(anyhow!("Offline run cancelled by operator"));
                }
            }
            EngineType::Doris => {
                let dc = DorisSqlClient::connect(source_ds, adv_src)?;
                if rendered_where.is_none() {
                    if let Ok((est_rows, est_bytes)) = dc
                        .fetch_table_estimate(&config.source.database, &config.source.table)
                        .await
                    {
                        counters.total_rows.store(est_rows, Ordering::Relaxed);
                        counters.total_bytes.store(est_bytes, Ordering::Relaxed);
                    }
                }
                let target_splits = effective_split_count(
                    concurrency as u32,
                    config.source.split_factor.or(adv_src.split_factor),
                );
                let chunks = dc
                    .plan_chunks(
                        &config.source.database,
                        &config.source.table,
                        config.source.split_pk.as_deref(),
                        rendered_where,
                        target_splits,
                    )
                    .await?;
                if let Some(cp) = control_plane {
                    cp.report_log_line(
                        task_id,
                        run_id,
                        fencing_token,
                        "INFO",
                        format!(
                            "Doris 源表与目标表已就绪，切分 {} 个分片（并发度 {}，队列深度 {}，分片重试 {} 次）",
                            chunks.len(),
                            concurrency,
                            queue_cap,
                            split_max_retries
                        ),
                    )
                    .await;
                }
                let sem = Arc::new(Semaphore::new(concurrency));
                let failed_flag = Arc::new(AtomicBool::new(false));
                let mut join_set: JoinSet<Result<()>> = JoinSet::new();
                for (chunk_idx, chunk) in chunks.into_iter().enumerate() {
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
                    let dc_c = dc.clone();
                    let read_cols_c = read_cols.clone();
                    let sink_c = sink_client.clone();
                    let target_schema_c = target_schema.clone();
                    let cfg_c = write_cfg_ref.clone();
                    let biz_c = biz_date.to_string();
                    let sched_c = scheduled_for.map(str::to_string);
                    let tz_c = timezone.to_string();
                    let rf_c = row_filter_opt.clone();
                    let enc_c = mandatory_encoding.clone();
                    let counters_c = counters.clone();
                    let limiter_c = limiter.clone();
                    let cp_c = control_plane.cloned();
                    let mut stop_c = stop_rx.clone();
                    let failed_c = failed_flag.clone();
                    let fencing_c = fencing_triggered.clone();

                    join_set.spawn(async move {
                        let _permit = permit;
                        let mut attempt: u32 = 0;
                        loop {
                            let (tx, mut rx) =
                                tokio::sync::mpsc::channel::<PreparedOfflineBatch>(queue_cap);
                            let batches_written = Arc::new(AtomicU64::new(0));

                            let bw_w = batches_written.clone();
                            let sink_w = sink_c.clone();
                            let tgt_schema_w = target_schema_c.clone();
                            let cfg_w = cfg_c.clone();
                            let counters_w = counters_c.clone();
                            let limiter_w = limiter_c.clone();
                            let cp_w = cp_c.clone();
                            let mut stop_w = stop_c.clone();
                            let failed_w = failed_c.clone();
                            let fencing_w = fencing_c.clone();
                            let writer_handle = tokio::spawn(async move {
                                loop {
                                    let t_wait_r = std::time::Instant::now();
                                    let next_batch = rx.recv().await;
                                    counters_w.wait_reader_ms.fetch_add(
                                        t_wait_r.elapsed().as_millis() as u64,
                                        Ordering::Relaxed,
                                    );
                                    let Some(prepared) = next_batch else {
                                        break;
                                    };
                                    if *stop_w.borrow() {
                                        return Err(anyhow!("Offline run cancelled by operator"));
                                    }
                                    if failed_w.load(Ordering::Relaxed) {
                                        return Err(anyhow!(
                                            "Offline run aborted due to sibling chunk error"
                                        ));
                                    }
                                    write_fast_path_prepared_batch(
                                        task_id,
                                        run_id,
                                        fencing_token,
                                        prepared,
                                        &cfg_w,
                                        &sink_w,
                                        &tgt_schema_w,
                                        target_is_unique,
                                        isolate_dirty,
                                        &counters_w,
                                        &limiter_w,
                                        cp_w.as_ref(),
                                        &fencing_w,
                                        &mut stop_w,
                                    )
                                    .await?;
                                    bw_w.fetch_add(1, Ordering::Relaxed);
                                }
                                Ok::<(), anyhow::Error>(())
                            });

                            let last_cb_end =
                                Arc::new(std::sync::Mutex::new(std::time::Instant::now()));
                            let read_res = dc_c
                                .read_rows_in_batches(
                                    &cfg_c.source.database,
                                    &cfg_c.source.table,
                                    &read_cols_c,
                                    chunk.where_clause.as_deref(),
                                    batch_size,
                                    |batch| {
                                        let tx_b = tx.clone();
                                        let cfg_b = cfg_c.clone();
                                        let biz_b = biz_c.clone();
                                        let sched_b = sched_c.clone();
                                        let tz_b = tz_c.clone();
                                        let rf_b = rf_c.clone();
                                        let enc_b = enc_c.clone();
                                        let counters_b = counters_c.clone();
                                        let cp_b = cp_c.clone();
                                        let stop_b = stop_c.clone();
                                        let failed_b = failed_c.clone();
                                        let fencing_b = fencing_c.clone();
                                        let last_end_b = last_cb_end.clone();
                                        async move {
                                            if let Ok(guard) = last_end_b.lock() {
                                                counters_b.read_ms.fetch_add(
                                                    guard.elapsed().as_millis() as u64,
                                                    Ordering::Relaxed,
                                                );
                                            }
                                            check_offline_lease_and_fencing(
                                                cp_b.as_ref(),
                                                &fencing_b,
                                            )?;
                                            if *stop_b.borrow() {
                                                return Err(anyhow!(
                                                    "Offline run cancelled by operator"
                                                ));
                                            }
                                            if failed_b.load(Ordering::Relaxed) {
                                                return Err(anyhow!(
                                                    "Offline run aborted due to sibling chunk error"
                                                ));
                                            }
                                            let prepared_batches =
                                                transform_and_chunk_offline_batch(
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
                                                    return Err(anyhow!(
                                                        "offline chunk writer terminated early"
                                                    ));
                                                }
                                            }
                                            if let Ok(mut guard) = last_end_b.lock() {
                                                *guard = std::time::Instant::now();
                                            }
                                            Ok(())
                                        }
                                    },
                                )
                                .await;
                            drop(tx);
                            let writer_res = match writer_handle.await {
                                Ok(r) => r,
                                Err(je) => Err(anyhow!("offline writer task panicked: {}", je)),
                            };
                            let attempt_res = match (writer_res, read_res) {
                                (Err(we), _) => Err(we),
                                (Ok(()), Err(re)) => Err(re),
                                (Ok(()), Ok(_)) => Ok(()),
                            };
                            match attempt_res {
                                Ok(()) => return Ok(()),
                                Err(e) => {
                                    let bw = batches_written.load(Ordering::Relaxed);
                                    let retryable = attempt < split_max_retries
                                        && !*stop_c.borrow()
                                        && !failed_c.load(Ordering::Relaxed)
                                        && !fencing_c.load(Ordering::Acquire)
                                        && is_transient_split_error(&e)
                                        && can_retry_split(bw, cfg_c.target.write_mode);
                                    if retryable {
                                        attempt += 1;
                                        counters_c.split_retries.fetch_add(1, Ordering::Relaxed);
                                        let delay_ms = split_retry_backoff_ms
                                            .saturating_mul(1u64 << (attempt - 1).min(5))
                                            .min(30_000);
                                        warn!(
                                            "Doris offline split #{} failed with transient error ({}), retrying {}/{} after {}ms",
                                            chunk_idx, e, attempt, split_max_retries, delay_ms
                                        );
                                        if let Some(ref cp) = cp_c {
                                            cp.report_log_line(
                                                task_id,
                                                run_id,
                                                fencing_token,
                                                "WARN",
                                                format!(
                                                    "Doris 分片 #{} 遇到瞬态异常，{}ms 后执行局部重试 ({}/{}): {}",
                                                    chunk_idx, delay_ms, attempt, split_max_retries, e
                                                ),
                                            )
                                            .await;
                                        }
                                        tokio::select! {
                                            _ = tokio::time::sleep(std::time::Duration::from_millis(delay_ms)) => {}
                                            _ = stop_c.changed() => {
                                                failed_c.store(true, Ordering::Relaxed);
                                                return Err(anyhow!("Offline run cancelled by operator"));
                                            }
                                        }
                                        continue;
                                    }
                                    failed_c.store(true, Ordering::Relaxed);
                                    return Err(e);
                                }
                            }
                        }
                    });
                }
                let mut first_err: Option<anyhow::Error> = None;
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
                                first_err =
                                    Some(anyhow!("offline doris chunk worker panicked: {}", je));
                                stop_aborted = true;
                                join_set.abort_all();
                            }
                        }
                    }
                }
                check_offline_lease_and_fencing(control_plane, fencing_triggered)?;
                if let Some(e) = first_err {
                    return Err(e);
                }
                if *stop_rx.borrow() {
                    return Err(anyhow!("Offline run cancelled by operator"));
                }
            }
            other => {
                return Err(anyhow!("unexpected source engine {:?} in fast path", other));
            }
        }

        // Enforce final job-level dirty threshold (essential for DirtyThresholdUnit::Percent)
        check_dirty_threshold(
            counters.dirty_rows.load(Ordering::Relaxed),
            counters.rows_read.load(Ordering::Relaxed),
            config.channel.dirty_threshold,
            config.channel.dirty_threshold_unit,
        )?;
        // Final lease/fencing gate right before atomic swap (CORE-P0-08)
        check_offline_lease_and_fencing(control_plane, fencing_triggered)?;
        Ok(())
    }
    .await;

    if let Err(e) = load_res {
        cleanup_staging_table(
            target_ds,
            &config.target.database,
            staging_table_name.as_deref(),
            adv_tgt,
            timezone,
        )
        .await;
        return Err(e);
    }

    // 5.5 Commit atomic swap from staging table -> real target table (readers NEVER see an empty table!)
    let has_post_sql = rendered_post_sql.is_some_and(|s| !s.trim().is_empty());
    let mut mysql_old_table_to_drop: Option<String> = None;
    let mut doris_swapped_backup_to_drop: Option<String> = None;
    if let Some(ref stg) = staging_table_name {
        let db_esc = config.target.database.replace('`', "``");
        let real_esc = config.target.table.replace('`', "``");
        let stg_esc = stg.replace('`', "``");
        match target_ds.engine_type {
            EngineType::Doris => {
                // CORE-P0-12: When post_sql is configured, use `swap='true'` so old table data
                // remains preserved in `stg` for rollback if post_sql fails, then drop `stg` after success.
                let swap_prop = if has_post_sql { "true" } else { "false" };
                let swap_sql = format!(
                    "ALTER TABLE `{}`.`{}` REPLACE WITH TABLE `{}` PROPERTIES('swap' = '{}')",
                    db_esc, real_esc, stg_esc, swap_prop
                );
                if let Err(swap_err) =
                    execute_target_sql(target_ds, &swap_sql, adv_tgt, timezone).await
                {
                    cleanup_staging_table(
                        target_ds,
                        &config.target.database,
                        Some(stg.as_str()),
                        adv_tgt,
                        timezone,
                    )
                    .await;
                    return Err(swap_err);
                }
                if has_post_sql {
                    doris_swapped_backup_to_drop = Some(stg.clone());
                }
            }
            EngineType::Mysql => {
                let old_tbl = build_atomic_swap_temp_table_name("o", &config.target.table, run_id);
                let old_esc = old_tbl.replace('`', "``");
                // Clean any stale `_xs_o_*` leftover from a prior crashed swap before RENAME TABLE
                let _ = execute_target_sql(
                    target_ds,
                    &format!("DROP TABLE IF EXISTS `{}`.`{}`", db_esc, old_esc),
                    adv_tgt,
                    timezone,
                )
                .await;
                let swap_sql = format!(
                    "RENAME TABLE `{0}`.`{1}` TO `{0}`.`{2}`, `{0}`.`{3}` TO `{0}`.`{1}`",
                    db_esc, real_esc, old_esc, stg_esc
                );
                if let Err(swap_err) =
                    execute_target_sql(target_ds, &swap_sql, adv_tgt, timezone).await
                {
                    cleanup_staging_table(
                        target_ds,
                        &config.target.database,
                        Some(stg.as_str()),
                        adv_tgt,
                        timezone,
                    )
                    .await;
                    return Err(swap_err);
                }
                mysql_old_table_to_drop = Some(old_tbl);
            }
            _ => {}
        }
    }

    // 6. Execute post_sql after swap (binding `@table` to final target table); if post_sql fails,
    // roll back atomically and NEVER swallow rollback errors!
    if let Some(post) = rendered_post_sql.filter(|s| !s.trim().is_empty()) {
        let qual_real = format_qualified_table(
            target_ds.engine_type,
            &config.target.database,
            &config.target.table,
        );
        let expanded_post = expand_table_placeholder(post, &qual_real);
        if let Err(post_err) =
            execute_target_statements(target_ds, &expanded_post, adv_tgt, timezone).await
        {
            if let Some(ref old_tbl) = mysql_old_table_to_drop {
                let db_esc = config.target.database.replace('`', "``");
                let real_esc = config.target.table.replace('`', "``");
                let old_esc = old_tbl.replace('`', "``");
                let failed_tbl =
                    build_atomic_swap_temp_table_name("f", &config.target.table, run_id);
                let failed_esc = failed_tbl.replace('`', "``");
                let _ = execute_target_sql(
                    target_ds,
                    &format!("DROP TABLE IF EXISTS `{}`.`{}`", db_esc, failed_esc),
                    adv_tgt,
                    timezone,
                )
                .await;
                let revert_sql = format!(
                    "RENAME TABLE `{0}`.`{1}` TO `{0}`.`{3}`, `{0}`.`{2}` TO `{0}`.`{1}`",
                    db_esc, real_esc, old_esc, failed_esc
                );
                match execute_target_sql(target_ds, &revert_sql, adv_tgt, timezone).await {
                    Ok(()) => {
                        let _ = execute_target_sql(
                            target_ds,
                            &format!("DROP TABLE IF EXISTS `{}`.`{}`", db_esc, failed_esc),
                            adv_tgt,
                            timezone,
                        )
                        .await;
                        return Err(anyhow!(
                            "post_sql 执行失败，已将 MySQL 目标表 {}.{} 自动回退至原表版本: {}",
                            config.target.database,
                            config.target.table,
                            post_err
                        ));
                    }
                    Err(revert_err) => {
                        return Err(anyhow!(
                            "post_sql 执行失败且 MySQL 原子换表自动回退失败！原表数据仍保留在备份表 `{}`.`{}` 请立即人工处理。post_sql错误={} | 回退错误={}",
                            config.target.database,
                            old_tbl,
                            post_err,
                            revert_err
                        ));
                    }
                }
            }
            if let Some(ref backup_tbl) = doris_swapped_backup_to_drop {
                let db_esc = config.target.database.replace('`', "``");
                let real_esc = config.target.table.replace('`', "``");
                let bak_esc = backup_tbl.replace('`', "``");
                let revert_sql = format!(
                    "ALTER TABLE `{}`.`{}` REPLACE WITH TABLE `{}` PROPERTIES('swap' = 'false')",
                    db_esc, real_esc, bak_esc
                );
                match execute_target_sql(target_ds, &revert_sql, adv_tgt, timezone).await {
                    Ok(()) => {
                        return Err(anyhow!(
                            "post_sql 执行失败，已将 Doris 目标表 {}.{} 自动回退至原表版本: {}",
                            config.target.database,
                            config.target.table,
                            post_err
                        ));
                    }
                    Err(revert_err) => {
                        return Err(anyhow!(
                            "post_sql 执行失败且 Doris 原子换表自动回退失败！原表数据仍保留在备份表 `{}`.`{}` 请立即人工处理。post_sql错误={} | 回退错误={}",
                            config.target.database,
                            backup_tbl,
                            post_err,
                            revert_err
                        ));
                    }
                }
            }
            return Err(post_err);
        }
    }

    if let Some(old_tbl) = mysql_old_table_to_drop {
        let db_esc = config.target.database.replace('`', "``");
        let old_esc = old_tbl.replace('`', "``");
        let _ = execute_target_sql(
            target_ds,
            &format!("DROP TABLE IF EXISTS `{}`.`{}`", db_esc, old_esc),
            adv_tgt,
            timezone,
        )
        .await;
    }
    if let Some(bak_tbl) = doris_swapped_backup_to_drop {
        let db_esc = config.target.database.replace('`', "``");
        let bak_esc = bak_tbl.replace('`', "``");
        let _ = execute_target_sql(
            target_ds,
            &format!("DROP TABLE IF EXISTS `{}`.`{}`", db_esc, bak_esc),
            adv_tgt,
            timezone,
        )
        .await;
    }

    Ok(target_schema)
}
