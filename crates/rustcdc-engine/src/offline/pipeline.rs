use super::*;

/// Strips `-- ...`, `# ...`, and `/* ... */` SQL comments outside quoted strings/identifiers,
/// replacing each stripped comment with a space so adjacent lexical tokens never merge (MD-P1-05).
pub(crate) fn strip_sql_comments(raw_sql: &str) -> String {
    let mut out = String::with_capacity(raw_sql.len());
    let bytes = raw_sql.as_bytes();
    let len = bytes.len();
    let mut i = 0usize;
    let mut in_single = false;
    let mut in_double = false;
    let mut in_backtick = false;

    while i < len {
        let b = bytes[i];
        if in_single {
            let ch = raw_sql[i..].chars().next().unwrap();
            out.push(ch);
            i += ch.len_utf8();
            if b == b'\\' && i < len {
                let next_ch = raw_sql[i..].chars().next().unwrap();
                out.push(next_ch);
                i += next_ch.len_utf8();
            } else if b == b'\'' {
                if i < len && bytes[i] == b'\'' {
                    out.push('\'');
                    i += 1;
                } else {
                    in_single = false;
                }
            }
            continue;
        }
        if in_double {
            let ch = raw_sql[i..].chars().next().unwrap();
            out.push(ch);
            i += ch.len_utf8();
            if b == b'\\' && i < len {
                let next_ch = raw_sql[i..].chars().next().unwrap();
                out.push(next_ch);
                i += next_ch.len_utf8();
            } else if b == b'"' {
                if i < len && bytes[i] == b'"' {
                    out.push('"');
                    i += 1;
                } else {
                    in_double = false;
                }
            }
            continue;
        }
        if in_backtick {
            let ch = raw_sql[i..].chars().next().unwrap();
            out.push(ch);
            i += ch.len_utf8();
            if b == b'`' {
                if i < len && bytes[i] == b'`' {
                    out.push('`');
                    i += 1;
                } else {
                    in_backtick = false;
                }
            }
            continue;
        }

        if b == b'#' {
            out.push(' ');
            while i < len && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        if b == b'-' && i + 1 < len && bytes[i + 1] == b'-' {
            out.push(' ');
            i += 2;
            while i < len && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        if b == b'/' && i + 1 < len && bytes[i + 1] == b'*' {
            out.push(' ');
            i += 2;
            while i + 1 < len && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                let ch = raw_sql[i..].chars().next().unwrap();
                i += ch.len_utf8();
            }
            if i + 1 < len {
                i += 2;
            } else {
                i = len;
            }
            continue;
        }
        if b == b'\'' {
            in_single = true;
            out.push('\'');
            i += 1;
            continue;
        }
        if b == b'"' {
            in_double = true;
            out.push('"');
            i += 1;
            continue;
        }
        if b == b'`' {
            in_backtick = true;
            out.push('`');
            i += 1;
            continue;
        }
        let ch = raw_sql[i..].chars().next().unwrap();
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

/// Splits a multi-statement SQL script on top-level `;` while respecting quotes and SQL comments.
fn split_pre_sql_statements(raw_sql: &str) -> Vec<String> {
    let mut stmts = Vec::new();
    let mut cur = String::new();
    let bytes = raw_sql.as_bytes();
    let len = bytes.len();
    let mut i = 0usize;
    let mut in_single = false;
    let mut in_double = false;
    let mut in_backtick = false;
    let mut in_line_comment = false;
    let mut in_block_comment = false;

    while i < len {
        let b = bytes[i];
        let ch = raw_sql[i..].chars().next().unwrap();
        if in_line_comment {
            cur.push(ch);
            i += ch.len_utf8();
            if b == b'\n' {
                in_line_comment = false;
            }
            continue;
        }
        if in_block_comment {
            if b == b'*' && i + 1 < len && bytes[i + 1] == b'/' {
                cur.push_str("*/");
                i += 2;
                in_block_comment = false;
                continue;
            }
            cur.push(ch);
            i += ch.len_utf8();
            continue;
        }
        if in_single {
            cur.push(ch);
            i += ch.len_utf8();
            if b == b'\\' && i < len {
                let next_ch = raw_sql[i..].chars().next().unwrap();
                cur.push(next_ch);
                i += next_ch.len_utf8();
            } else if b == b'\'' {
                if i < len && bytes[i] == b'\'' {
                    cur.push('\'');
                    i += 1;
                } else {
                    in_single = false;
                }
            }
            continue;
        }
        if in_double {
            cur.push(ch);
            i += ch.len_utf8();
            if b == b'\\' && i < len {
                let next_ch = raw_sql[i..].chars().next().unwrap();
                cur.push(next_ch);
                i += next_ch.len_utf8();
            } else if b == b'"' {
                if i < len && bytes[i] == b'"' {
                    cur.push('"');
                    i += 1;
                } else {
                    in_double = false;
                }
            }
            continue;
        }
        if in_backtick {
            cur.push(ch);
            i += ch.len_utf8();
            if b == b'`' {
                if i < len && bytes[i] == b'`' {
                    cur.push('`');
                    i += 1;
                } else {
                    in_backtick = false;
                }
            }
            continue;
        }

        if b == b'#' {
            in_line_comment = true;
            cur.push('#');
            i += 1;
            continue;
        }
        if b == b'-' && i + 1 < len && bytes[i + 1] == b'-' {
            in_line_comment = true;
            cur.push_str("--");
            i += 2;
            continue;
        }
        if b == b'/' && i + 1 < len && bytes[i + 1] == b'*' {
            in_block_comment = true;
            cur.push_str("/*");
            i += 2;
            continue;
        }
        if b == b'\'' {
            in_single = true;
            cur.push('\'');
            i += 1;
            continue;
        }
        if b == b'"' {
            in_double = true;
            cur.push('"');
            i += 1;
            continue;
        }
        if b == b'`' {
            in_backtick = true;
            cur.push('`');
            i += 1;
            continue;
        }
        if b == b';' {
            let trimmed = cur.trim();
            if !trimmed.is_empty() {
                stmts.push(trimmed.to_string());
            }
            cur.clear();
            i += 1;
            continue;
        }
        cur.push(ch);
        i += ch.len_utf8();
    }
    let tail = cur.trim();
    if !tail.is_empty() {
        stmts.push(tail.to_string());
    }
    stmts
}

/// Filters `pre_sql` statements for atomic swap / partition overwrite modes, separating
/// non-destructive statements (e.g. `ALTER TABLE ... ADD PARTITION`) from redundant target
/// `TRUNCATE` statements so production tables are never cleared in-place before swap (MD-P1-05).
pub(crate) fn filter_atomic_pre_sql_statements(
    raw_sql: &str,
    target_db: &str,
    target_table: &str,
) -> (Vec<String>, Vec<String>) {
    let mut kept = Vec::new();
    let mut skipped_truncates = Vec::new();
    for stmt in split_pre_sql_statements(raw_sql) {
        if is_single_target_truncate_sql(&stmt, target_db, target_table) {
            skipped_truncates.push(stmt);
        } else if !strip_sql_comments(&stmt).trim().is_empty() {
            kept.push(stmt);
        }
    }
    (kept, skipped_truncates)
}

/// Resolves `pre_sql` for an atomic-swap / partition-overwrite staging table WITHOUT touching the
/// live production table:
/// 1. Splits the raw (unexpanded) `pre_sql` into statements while `@table` placeholders are intact.
/// 2. Tests each statement's temporary live-table expansion against `is_single_target_truncate_sql`
///    and skips redundant self-truncates.
/// 3. Expands `@table` on every kept statement against the **staging** table identifier.
pub(crate) fn resolve_atomic_pre_sql_for_staging(
    raw_pre_sql: &str,
    target_engine: EngineType,
    live_db: &str,
    live_table: &str,
    write_db: &str,
    write_table: &str,
) -> (Option<String>, Vec<String>) {
    let qual_live = format_qualified_table(target_engine, live_db, live_table);
    let qual_write = format_qualified_table(target_engine, write_db, write_table);
    let mut kept_expanded = Vec::new();
    let mut skipped_truncates = Vec::new();
    for raw_stmt in split_pre_sql_statements(raw_pre_sql) {
        let expanded_live =
            expand_table_placeholder_for_engine(&raw_stmt, &qual_live, target_engine);
        if is_single_target_truncate_sql(&expanded_live, live_db, live_table) {
            skipped_truncates.push(expanded_live);
        } else if !strip_sql_comments(&raw_stmt).trim().is_empty() {
            kept_expanded.push(expand_table_placeholder_for_engine(
                &raw_stmt,
                &qual_write,
                target_engine,
            ));
        }
    }
    let kept_script = if kept_expanded.is_empty() {
        None
    } else {
        Some(kept_expanded.join(";\n"))
    };
    (kept_script, skipped_truncates)
}

/// Determines whether a Doris offline run should use atomic partition overwrite (staging table +
/// `INSERT OVERWRITE`). Case-insensitive on `autoPartitionOverwriteMode=atomic`, and automatically
/// enabled whenever explicit `doris.overwrite.partitions` are specified so partial-partition runs
/// never fall back to full-table `TRUNCATE TABLE`.
pub(crate) fn should_use_doris_partition_overwrite(
    target_engine: EngineType,
    adv_tgt: &EffectiveAdvancedParams,
    effective_truncate: bool,
) -> bool {
    target_engine == EngineType::Doris
        && (!adv_tgt.doris_overwrite_partitions.is_empty()
            || (effective_truncate
                && adv_tgt
                    .doris_auto_partition_overwrite_mode
                    .as_deref()
                    .is_some_and(|m| m.eq_ignore_ascii_case("atomic"))))
}

/// Returns true when `raw_sql` is a single `TRUNCATE [TABLE] [db.]table` statement targeting
/// the exact offline destination table (ignoring SQL comments, trailing semicolons, quotes, and case).
/// Used to prevent `swapTable=true` / `autoPartitionOverwriteMode=atomic` from accidentally
/// truncating the live target table in-place before atomic replacement completes.
pub(crate) fn is_single_target_truncate_sql(
    raw_sql: &str,
    target_db: &str,
    target_table: &str,
) -> bool {
    let stripped = strip_sql_comments(raw_sql);
    let trimmed = stripped
        .trim()
        .trim_end_matches(|c: char| c.is_whitespace() || c == ';')
        .trim();
    if trimmed.is_empty() || trimmed.contains(';') {
        return false;
    }
    let tokens: Vec<&str> = trimmed.split_whitespace().collect();
    if tokens.len() < 2 || !tokens[0].eq_ignore_ascii_case("truncate") {
        return false;
    }
    let ident_tokens = if tokens[1].eq_ignore_ascii_case("table") {
        &tokens[2..]
    } else {
        &tokens[1..]
    };
    let ident: String = match ident_tokens {
        [single] => (*single).to_string(),
        [db_part, ".", tbl_part] => format!("{}.{}", db_part, tbl_part),
        [a, b] if a.ends_with('.') || b.starts_with('.') => format!("{}{}", a, b),
        _ => return false,
    };
    fn clean(s: &str) -> &str {
        s.trim()
            .trim_matches('`')
            .trim_matches('"')
            .trim_start_matches('[')
            .trim_end_matches(']')
    }
    if let Some((db_part, tbl_part)) = ident.split_once('.') {
        clean(db_part).eq_ignore_ascii_case(target_db)
            && clean(tbl_part).eq_ignore_ascii_case(target_table)
    } else {
        clean(&ident).eq_ignore_ascii_case(target_table)
    }
}

/// Lightweight RAII drop guard for concurrent offline chunk workers: if a spawned chunk task
/// exits via panic (or unexpected cancellation) without calling `disarm()`, Drop immediately sets
/// `failed` with `Release` ordering BEFORE the semaphore permit drops so the dispatch loop stops
/// spawning remaining chunks right away (MD-P3-03).
pub(crate) struct ChunkPanicFailGuard {
    failed: Arc<AtomicBool>,
    completed: bool,
}

impl ChunkPanicFailGuard {
    pub(crate) fn new(failed: Arc<AtomicBool>) -> Self {
        Self {
            failed,
            completed: false,
        }
    }

    pub(crate) fn disarm(&mut self) {
        self.completed = true;
    }
}

impl Drop for ChunkPanicFailGuard {
    fn drop(&mut self) {
        if !self.completed {
            self.failed.store(true, Ordering::Release);
        }
    }
}

/// Builds a validated Doris `INSERT OVERWRITE TABLE ... [PARTITION(...)] SELECT * FROM ...` statement
/// for atomic dynamic/explicit partition replacement from a staging table.
pub(crate) fn build_doris_insert_overwrite_sql(
    db: &str,
    real_table: &str,
    staging_table: &str,
    partitions: &[String],
) -> Result<String> {
    let db_esc = db.replace('`', "``");
    let real_esc = real_table.replace('`', "``");
    let stg_esc = staging_table.replace('`', "``");
    if partitions.is_empty() {
        return Ok(format!(
            "INSERT OVERWRITE TABLE `{}`.`{}` SELECT * FROM `{}`.`{}`",
            db_esc, real_esc, db_esc, stg_esc
        ));
    }
    let mut part_idents = Vec::with_capacity(partitions.len());
    for raw_p in partitions {
        let p = raw_p.trim();
        if p.is_empty()
            || p.len() > 128
            || !p
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
        {
            return Err(anyhow!(
                "FATAL_POLICY_ERROR: 非法的 Doris 分区名 {:?}（仅允许字母、数字、下划线与短横线）",
                raw_p
            ));
        }
        part_idents.push(format!("`{}`", p));
    }
    Ok(format!(
        "INSERT OVERWRITE TABLE `{}`.`{}` PARTITION({}) SELECT * FROM `{}`.`{}`",
        db_esc,
        real_esc,
        part_idents.join(", "),
        db_esc,
        stg_esc
    ))
}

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

    // 3. Doris atomic partition overwrite OR atomic swap staging table OR in-place truncate + pre_sql
    check_offline_lease_and_fencing(control_plane, fencing_triggered)?;
    let qual_live_tgt = format_qualified_table(
        target_ds.engine_type,
        &config.target.database,
        &config.target.table,
    );
    let pre_sql_is_self_truncate = rendered_pre_sql.is_some_and(|pre| {
        let expanded_live =
            expand_table_placeholder_for_engine(pre, &qual_live_tgt, target_ds.engine_type);
        !filter_atomic_pre_sql_statements(
            &expanded_live,
            &config.target.database,
            &config.target.table,
        )
        .1
        .is_empty()
    });
    let effective_truncate = config.target.truncate_before_write || pre_sql_is_self_truncate;
    let use_doris_partition_overwrite =
        should_use_doris_partition_overwrite(target_ds.engine_type, adv_tgt, effective_truncate);
    let use_atomic_swap =
        !use_doris_partition_overwrite && adv_tgt.atomic_swap && effective_truncate;
    let staging_table_name = if use_atomic_swap || use_doris_partition_overwrite {
        if use_atomic_swap && target_ds.engine_type == EngineType::Mysql {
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
            let mode_msg = if use_doris_partition_overwrite {
                if adv_tgt.doris_overwrite_partitions.is_empty() {
                    format!(
                        "已启用 Doris 分区原子覆写模式 (autoPartitionOverwriteMode=atomic)：写入临时表 {}，完成后执行 INSERT OVERWRITE 原子替换 {}",
                        stg, config.target.table
                    )
                } else {
                    format!(
                        "已启用 Doris 指定分区原子覆写模式 ({:?})：写入临时表 {}，完成后执行 INSERT OVERWRITE 原子替换 {}",
                        adv_tgt.doris_overwrite_partitions, stg, config.target.table
                    )
                }
            } else {
                format!(
                    "已启用原子切换模式：写入临时表 {}，完成后原子替换 {}",
                    stg, config.target.table
                )
            };
            cp.report_log_line(task_id, run_id, fencing_token, "INFO", mode_msg)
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
            if use_atomic_swap || use_doris_partition_overwrite {
                let (expanded_kept, skipped_truncs) = resolve_atomic_pre_sql_for_staging(
                    pre,
                    target_ds.engine_type,
                    &config.target.database,
                    &config.target.table,
                    &write_cfg_ref.target.database,
                    &write_cfg_ref.target.table,
                );
                if !skipped_truncs.is_empty() {
                    if let Some(cp) = control_plane {
                        cp.report_log_line(
                            task_id,
                            run_id,
                            fencing_token,
                            "INFO",
                            format!(
                                "已跳过 {} 条冗余的 TRUNCATE preSql（{}），防止在原子替换完成前清空生产原表",
                                skipped_truncs.len(),
                                skipped_truncs.join("; ")
                            ),
                        )
                        .await;
                    }
                }
                if let Some(kept_sql) = expanded_kept {
                    check_offline_lease_and_fencing(control_plane, fencing_triggered)?;
                    execute_target_statements(target_ds, &kept_sql, adv_tgt, timezone).await?;
                }
            } else {
                check_offline_lease_and_fencing(control_plane, fencing_triggered)?;
                let qual_write = format_qualified_table(
                    target_ds.engine_type,
                    &write_cfg_ref.target.database,
                    &write_cfg_ref.target.table,
                );
                let expanded_pre =
                    expand_table_placeholder_for_engine(pre, &qual_write, target_ds.engine_type);
                execute_target_statements(target_ds, &expanded_pre, adv_tgt, timezone).await?;
            }
        }

        // 4. Determine source columns to project (validate JSONPath mappings upfront)
        crate::transform::validate_field_mapping_paths(&config.field_mappings)?;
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
                        let mut panic_guard = ChunkPanicFailGuard::new(failed_c.clone());
                        let mut attempt: u32 = 0;
                        loop {
                            let attempt_counters = SharedCounters::new();
                            let (tx, mut rx) =
                                tokio::sync::mpsc::channel::<PreparedOfflineBatch>(queue_cap);
                            let batches_written = Arc::new(AtomicU64::new(0));

                            // Writer task consumes prepared batches concurrently with source reading
                            let bw_w = batches_written.clone();
                            let sink_w = sink_c.clone();
                            let tgt_schema_w = target_schema_c.clone();
                            let cfg_w = cfg_c.clone();
                            let counters_w = attempt_counters.clone();
                            let limiter_w = limiter_c.clone();
                            let cp_w = cp_c.clone();
                            let mut stop_w = stop_c.clone();
                            let failed_w = failed_c.clone();
                            let fencing_w = fencing_c.clone();
                            let attempt_w = attempt;
                            let writer_guard = AbortOnDropGuard::new(tokio::spawn(async move {
                                let mut batch_idx: u64 = 0;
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
                                        chunk_idx,
                                        attempt_w,
                                        batch_idx,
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
                                    batch_idx += 1;
                                    bw_w.fetch_add(1, Ordering::Relaxed);
                                }
                                Ok::<(), anyhow::Error>(())
                            }));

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
                                    let counters_b = attempt_counters.clone();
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
                            let writer_res = match writer_guard.into_inner().await {
                                Ok(r) => r,
                                Err(je) => Err(anyhow!("offline writer task panicked: {}", je)),
                            };
                            let attempt_res = match (writer_res, read_res) {
                                (Err(we), _) => Err(we),
                                (Ok(()), Err(re)) => Err(re),
                                (Ok(()), Ok(_)) => Ok(()),
                            };
                            match attempt_res {
                                Ok(()) => {
                                    counters_c.commit_attempt(
                                        &attempt_counters,
                                        task_id,
                                        &cfg_c.target.table,
                                    );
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
                                        && !*stop_c.borrow()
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
                        let mut panic_guard = ChunkPanicFailGuard::new(failed_c.clone());
                        let mut attempt: u32 = 0;
                        loop {
                            let (tx, mut rx) =
                                tokio::sync::mpsc::channel::<PreparedOfflineBatch>(queue_cap);
                            let batches_written = Arc::new(AtomicU64::new(0));

                            let attempt_counters = SharedCounters::new();
                            let bw_w = batches_written.clone();
                            let sink_w = sink_c.clone();
                            let tgt_schema_w = target_schema_c.clone();
                            let cfg_w = cfg_c.clone();
                            let counters_w = attempt_counters.clone();
                            let limiter_w = limiter_c.clone();
                            let cp_w = cp_c.clone();
                            let mut stop_w = stop_c.clone();
                            let failed_w = failed_c.clone();
                            let fencing_w = fencing_c.clone();
                            let attempt_w = attempt;
                            let writer_guard = AbortOnDropGuard::new(tokio::spawn(async move {
                                let mut batch_idx: u64 = 0;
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
                                        chunk_idx,
                                        attempt_w,
                                        batch_idx,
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
                                    batch_idx += 1;
                                    bw_w.fetch_add(1, Ordering::Relaxed);
                                }
                                Ok::<(), anyhow::Error>(())
                            }));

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
                                        let counters_b = attempt_counters.clone();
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
                            let writer_res = match writer_guard.into_inner().await {
                                Ok(r) => r,
                                Err(je) => Err(anyhow!("offline writer task panicked: {}", je)),
                            };
                            let attempt_res = match (writer_res, read_res) {
                                (Err(we), _) => Err(we),
                                (Ok(()), Err(re)) => Err(re),
                                (Ok(()), Ok(_)) => Ok(()),
                            };
                            match attempt_res {
                                Ok(()) => {
                                    counters_c.commit_attempt(
                                        &attempt_counters,
                                        task_id,
                                        &cfg_c.target.table,
                                    );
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
                                        && !*stop_c.borrow()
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
        if use_doris_partition_overwrite {
            let overwrite_sql = build_doris_insert_overwrite_sql(
                &config.target.database,
                &config.target.table,
                stg,
                &adv_tgt.doris_overwrite_partitions,
            )?;
            let ow_res = execute_target_sql(target_ds, &overwrite_sql, adv_tgt, timezone).await;
            cleanup_staging_table(
                target_ds,
                &config.target.database,
                Some(stg.as_str()),
                adv_tgt,
                timezone,
            )
            .await;
            ow_res?;
        } else {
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
    }

    // 6. Execute post_sql after swap (binding `@table` to final target table); if post_sql fails,
    // roll back atomically and NEVER swallow rollback errors!
    if let Some(post) = rendered_post_sql.filter(|s| !s.trim().is_empty()) {
        check_offline_lease_and_fencing(control_plane, fencing_triggered)?;
        let qual_real = format_qualified_table(
            target_ds.engine_type,
            &config.target.database,
            &config.target.table,
        );
        let expanded_post =
            expand_table_placeholder_for_engine(post, &qual_real, target_ds.engine_type);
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn detects_single_target_truncate_sql_safely() {
        assert!(is_single_target_truncate_sql(
            "truncate table  mall4cloud_saas_user.dwd_customer_asset_type;",
            "mall4cloud_saas_user",
            "dwd_customer_asset_type"
        ));
        assert!(is_single_target_truncate_sql(
            "TRUNCATE `dwd_customer_asset_type`",
            "mall4cloud_saas_user",
            "dwd_customer_asset_type"
        ));
        assert!(!is_single_target_truncate_sql(
            "TRUNCATE TABLE other_db.dwd_customer_asset_type",
            "mall4cloud_saas_user",
            "dwd_customer_asset_type"
        ));
        assert!(!is_single_target_truncate_sql(
            "TRUNCATE TABLE dwd_customer_asset_type; DELETE FROM foo;",
            "mall4cloud_saas_user",
            "dwd_customer_asset_type"
        ));
    }

    #[test]
    fn builds_and_validates_doris_insert_overwrite_sql() {
        let all_sql = build_doris_insert_overwrite_sql("ods_db", "wework_msg", "_xs_s_1", &[])
            .unwrap();
        assert_eq!(
            all_sql,
            "INSERT OVERWRITE TABLE `ods_db`.`wework_msg` SELECT * FROM `ods_db`.`_xs_s_1`"
        );

        let part_sql = build_doris_insert_overwrite_sql(
            "ods_db",
            "wework_msg",
            "_xs_s_1",
            &["p20261201".into(), "p20261202".into()],
        )
        .unwrap();
        assert_eq!(
            part_sql,
            "INSERT OVERWRITE TABLE `ods_db`.`wework_msg` PARTITION(`p20261201`, `p20261202`) SELECT * FROM `ods_db`.`_xs_s_1`"
        );

        assert!(build_doris_insert_overwrite_sql(
            "ods_db",
            "wework_msg",
            "_xs_s_1",
            &["p1; DROP TABLE x".into()],
        )
        .is_err());
    }
}
