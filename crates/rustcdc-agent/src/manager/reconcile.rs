use anyhow::{anyhow, Context, Result};
use std::collections::{HashMap, HashSet};
use std::time::Duration;
use rustcdc_engine::{
    render_schedule_macros_at_tz, run_reconciliation_full_with_tz, ControlPlaneClient,
    ReconcileTablePair,
};
use rustcdc_protocol::{
    DataSourceSpec, EffectiveAdvancedParams, NodeCommand, ReconcileMode, ReconcileReportRequest,
    ReconcileTableResult, TableScopeMode, TaskRuntimeSpec, WorkerBootstrapPayload,
};
use rustcdc_schema::{apply_case, resolve_target_names, CompiledScopeMatcher};

pub(super) const RECONCILE_COMMAND_TIMEOUT: Duration = Duration::from_secs(30 * 60);

pub(super) fn build_failed_reconcile_report(
    task_id: i64,
    job_id: Option<i64>,
    mode: &str,
    err_msg: &str,
) -> ReconcileReportRequest {
    ReconcileReportRequest {
        reconcile_job_id: job_id,
        task_id,
        run_id: None,
        trigger_type: "manual".to_string(),
        mode: mode.to_string(),
        status: "failed".to_string(),
        total_tables: 0,
        matched_tables: 0,
        diff_tables: 0,
        details: vec![ReconcileTableResult {
            source_db: "*".to_string(),
            source_table: "*".to_string(),
            target_db: "*".to_string(),
            target_table: "*".to_string(),
            source_count: 0,
            target_count: 0,
            diff_count: 0,
            matched: false,
            pk_columns: vec![],
            checksum_source: None,
            checksum_target: None,
            sample_diff_keys: vec![],
            extra_target_keys: vec![],
            schema_diffs: vec![],
            index_diffs: vec![],
            compared_columns: vec![],
            skipped_columns: vec![],
            error: Some(err_msg.to_string()),
        }],
    }
}

pub(super) async fn execute_reconcile_command(
    cmd: NodeCommand,
    api: &ControlPlaneClient,
) -> Result<serde_json::Value> {
    execute_reconcile_command_with_timeout(cmd, api, RECONCILE_COMMAND_TIMEOUT).await
}

pub(super) async fn execute_reconcile_command_with_timeout(
    cmd: NodeCommand,
    api: &ControlPlaneClient,
    timeout: Duration,
) -> Result<serde_json::Value> {
    let task_id = cmd
        .task_id
        .ok_or_else(|| anyhow!("missing task_id for reconcile"))?;
    let job_id = cmd
        .payload
        .get("reconcile_job_id")
        .and_then(|v| v.as_i64());
    let mode_str = cmd
        .payload
        .get("mode")
        .and_then(|v| v.as_str())
        .unwrap_or("row_count");
    let mode = match mode_str {
        "checksum" => ReconcileMode::Checksum,
        "sample_row_diff" => ReconcileMode::SampleRowDiff,
        "schema_diff" => ReconcileMode::SchemaDiff,
        "index_diff" => ReconcileMode::IndexDiff,
        _ => ReconcileMode::RowCount,
    };
    let mode_name = match mode {
        ReconcileMode::RowCount => "row_count",
        ReconcileMode::Checksum => "checksum",
        ReconcileMode::SampleRowDiff => "sample_row_diff",
        ReconcileMode::SchemaDiff => "schema_diff",
        ReconcileMode::IndexDiff => "index_diff",
    };

    let run_res = match tokio::time::timeout(
        timeout,
        execute_reconcile_inner(task_id, job_id, mode, mode_name, api),
    )
    .await
    {
        Ok(res) => res,
        Err(_) => Err(anyhow!(
            "reconcile task_id={} timed out after {}s",
            task_id,
            timeout.as_secs()
        )),
    };

    match run_res {
        Ok(combined) => {
            api.report_reconcile(&combined)
                .await
                .map_err(|e| anyhow!("report reconcile result failed: {}", e))?;
            Ok(serde_json::json!({
                "status": combined.status,
                "total_tables": combined.total_tables,
                "matched_tables": combined.matched_tables,
                "diff_tables": combined.diff_tables,
            }))
        }
        Err(e) => {
            if job_id.is_some() {
                let failed = build_failed_reconcile_report(
                    task_id,
                    job_id,
                    mode_name,
                    &format!("{:#}", e),
                );
                let _ = api.report_reconcile(&failed).await;
            }
            Err(e)
        }
    }
}

async fn execute_reconcile_inner(
    task_id: i64,
    job_id: Option<i64>,
    mode: ReconcileMode,
    mode_name: &str,
    api: &ControlPlaneClient,
) -> Result<ReconcileReportRequest> {
    let boot = api.fetch_bootstrap(task_id, 0).await?;
    let (source_groups, adv, max_conc, lag_tol, timezone) =
        build_reconcile_groups_from_bootstrap(&boot).await?;

    let mut combined = ReconcileReportRequest {
        reconcile_job_id: job_id,
        task_id,
        run_id: None,
        trigger_type: "manual".to_string(),
        mode: mode_name.to_string(),
        status: "matched".to_string(),
        total_tables: 0,
        matched_tables: 0,
        diff_tables: 0,
        details: Vec::new(),
    };
    let mut all_fanin_flags: Vec<bool> = Vec::new();
    let mut all_target_wheres: Vec<Option<String>> = Vec::new();
    let mut all_effective_modes: Vec<ReconcileMode> = Vec::new();
    for (src_ds, pairs) in source_groups {
        if pairs.is_empty() {
            continue;
        }
        let rep = run_reconciliation_full_with_tz(
            job_id,
            task_id,
            None,
            "manual",
            mode,
            max_conc,
            lag_tol,
            &src_ds,
            &boot.target_ds,
            &pairs,
            &adv,
            &timezone,
        )
        .await?;
        combined.total_tables += rep.total_tables;
        all_fanin_flags.extend(pairs.iter().map(|p| p.unisolated_fanin));
        all_target_wheres.extend(pairs.iter().map(|p| p.target_where_clause.clone()));
        all_effective_modes.extend(pairs.iter().map(|p| p.mode_override.unwrap_or(mode)));
        combined.details.extend(rep.details);
    }
    let (agg_matched, agg_diff) = rustcdc_engine::finalize_unisolated_fanin_row_counts(
        &mut combined.details,
        &all_fanin_flags,
        &all_target_wheres,
        &all_effective_modes,
    );
    combined.matched_tables = agg_matched;
    combined.diff_tables = agg_diff;
    if combined.total_tables == 0 {
        return Err(anyhow!(
            "对账范围内未匹配到任何可对账表（task_id={}），拒绝返回 matched，请检查源库连接与库表范围配置",
            task_id
        ));
    }
    combined.status = if combined.diff_tables == 0 {
        "matched".to_string()
    } else {
        "diff_found".to_string()
    };
    Ok(combined)
}

async fn build_reconcile_groups_from_bootstrap(
    boot: &WorkerBootstrapPayload,
) -> Result<(
    Vec<(DataSourceSpec, Vec<ReconcileTablePair>)>,
    EffectiveAdvancedParams,
    u32,
    u64,
    String,
)> {
    match &boot.spec {
        TaskRuntimeSpec::Offline {
            config,
            biz_date,
            scheduled_for,
        } => {
            let adv = EffectiveAdvancedParams::from_maps(&[
                &config.source.advanced_params,
                &config.target.advanced_params,
            ]);
            let tz = config
                .source
                .advanced_params
                .get("timezone")
                .or_else(|| config.target.advanced_params.get("timezone"))
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| "Asia/Shanghai".to_string());
            let render = |raw: &str| {
                render_schedule_macros_at_tz(
                    raw,
                    biz_date,
                    scheduled_for.as_deref(),
                    &config.schedule_params,
                    &tz,
                )
            };
            let source_db = render(&config.source.database);
            let source_table = render(&config.source.table);
            let target_db = render(&config.target.database);
            let target_table = render(&config.target.table);
            let rendered_where = {
                let sql_where = config
                    .source
                    .where_clause
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(render);
                let row_filter = config
                    .source
                    .row_filter
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(render);
                match (sql_where, row_filter) {
                    (Some(w), Some(rf)) => Some(format!("({}) AND ({})", w, rf)),
                    (Some(w), None) => Some(w),
                    (None, Some(rf)) => Some(rf),
                    (None, None) => None,
                }
            };
            let has_renamed_cols = config.field_mappings.iter().any(|m| {
                m.source_column
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .is_some_and(|sc| !sc.eq_ignore_ascii_case(&m.target_column))
            });
            let target_where = if config.target.truncate_before_write || has_renamed_cols {
                None
            } else {
                rendered_where.clone()
            };
            let reg = rustcdc_engine::build_default_registry();
            let pks = match reg
                .get(boot.target_ds.engine_type)
                .and_then(|f| f.create_catalog(&boot.target_ds, &adv))
            {
                Ok(cat) => cat
                    .introspect_schema(&rustcdc_protocol::ResourceId::new(&target_db, &target_table))
                    .await
                    .map(|s| s.primary_keys)
                    .unwrap_or_default(),
                Err(_) => Vec::new(),
            };
            Ok((
                vec![(
                    boot.source_ds.clone(),
                    vec![ReconcileTablePair {
                        source_db,
                        source_table,
                        target_db,
                        target_table,
                        where_clause: rendered_where,
                        target_where_clause: target_where,
                        primary_keys: pks,
                        mode_override: None,
                        excluded_columns: Vec::new(),
                        field_mappings: config.field_mappings.clone(),
                        unisolated_fanin: false,
                    }],
                )],
                adv,
                config.reconcile.max_concurrency.max(1),
                0,
                tz,
            ))
        }
        TaskRuntimeSpec::Realtime { config, .. } => {
            let adv = EffectiveAdvancedParams::from_maps(&[
                &config.source.advanced_params,
                &config.target.advanced_params,
                &config.runtime.advanced_params,
            ]);
            let tz = if config.source.timezone.trim().is_empty() {
                "Asia/Shanghai".to_string()
            } else {
                config.source.timezone.clone()
            };
            let reg = rustcdc_engine::build_default_registry();
            let tgt_cat = reg
                .get(boot.target_ds.engine_type)?
                .create_catalog(&boot.target_ds, &adv)?;

            let is_multi_source = !boot.extra_source_ds.is_empty();
            let mut all_sources: Vec<DataSourceSpec> =
                Vec::with_capacity(1 + boot.extra_source_ds.len());
            all_sources.push(boot.source_ds.clone());
            all_sources.extend(boot.extra_source_ds.iter().cloned());

            // Pass 1: discover all source tables (propagating catalog/discovery errors explicitly)
            // and count target fan-in so single-source or multi-source sharded merges always build
            // an exact `target_where_clause` on `__src_ds_id__` / `__src_db__` / `__src_table__` (ENG-P1-10).
            type DiscoveredReconcileGroup =
                (DataSourceSpec, Vec<(String, String, String, String)>);
            let mut discovered: Vec<DiscoveredReconcileGroup> =
                Vec::with_capacity(all_sources.len());
            let mut target_fanin_total: HashMap<(String, String), usize> = HashMap::new();
            let mut target_distinct_ds: HashMap<(String, String), HashSet<i64>> = HashMap::new();
            let mut target_distinct_dbs: HashMap<(String, String), HashSet<String>> = HashMap::new();
            let mut target_distinct_tbls: HashMap<(String, String), HashSet<String>> =
                HashMap::new();

            for src_ds in all_sources {
                let mut shard_src_cfg = config.source.clone();
                shard_src_cfg.data_source_id = src_ds.id;
                let matcher = CompiledScopeMatcher::try_from_config(&shard_src_cfg)
                    .map_err(|e| anyhow!("invalid source scope regex: {}", e))?;
                let belongs_to_ds = |rule_ds_id: Option<i64>| match rule_ds_id {
                    Some(id) if src_ds.id > 0 => id == src_ds.id,
                    _ => true,
                };
                let mut tables: Vec<(String, String)> = match config.source.scope_mode {
                    TableScopeMode::SelectedTables => config
                        .source
                        .selected_tables
                        .iter()
                        .filter(|t| {
                            belongs_to_ds(t.data_source_id)
                                && matcher.matches(&t.database, &t.table)
                        })
                        .map(|t| (t.database.clone(), t.table.clone()))
                        .collect(),
                    _ => Vec::new(),
                };
                if tables.is_empty() && config.source.scope_mode != TableScopeMode::SelectedTables {
                    let src_cat = reg
                        .get(src_ds.engine_type)
                        .with_context(|| {
                            format!(
                                "reconcile unsupported source engine {:?} (ds={})",
                                src_ds.engine_type, src_ds.name
                            )
                        })?
                        .create_catalog(&src_ds, &adv)
                        .with_context(|| {
                            format!(
                                "reconcile failed to create source catalog for {} (id={})",
                                src_ds.name, src_ds.id
                            )
                        })?;
                    let namespaces = src_cat.list_namespaces().await.with_context(|| {
                        format!(
                            "reconcile failed to list source namespaces on {} (id={})",
                            src_ds.name, src_ds.id
                        )
                    })?;
                    for db in namespaces {
                        if !matcher.matches_database(&db) {
                            continue;
                        }
                        let resources = src_cat.list_resources(&db).await.with_context(|| {
                            format!(
                                "reconcile failed to list tables in {}.* on {} (id={})",
                                db, src_ds.name, src_ds.id
                            )
                        })?;
                        for tbl in resources {
                            if matcher.matches(&db, &tbl) {
                                tables.push((db.clone(), tbl));
                            }
                        }
                    }
                }

                let mut resolved_tables = Vec::with_capacity(tables.len());
                for (sdb, stbl) in tables {
                    if config.reconcile.table_overrides.iter().any(|ov| {
                        !ov.enabled
                            && ov.source_db.eq_ignore_ascii_case(&sdb)
                            && ov.source_table.eq_ignore_ascii_case(&stbl)
                    }) {
                        continue;
                    }
                    let (tdb, ttbl) = resolve_target_names(&sdb, &stbl, &config.target);
                    let tkey = (tdb.to_ascii_lowercase(), ttbl.to_ascii_lowercase());
                    *target_fanin_total.entry(tkey.clone()).or_insert(0) += 1;
                    target_distinct_ds
                        .entry(tkey.clone())
                        .or_default()
                        .insert(src_ds.id);
                    target_distinct_dbs
                        .entry(tkey.clone())
                        .or_default()
                        .insert(sdb.to_ascii_lowercase());
                    target_distinct_tbls
                        .entry(tkey)
                        .or_default()
                        .insert(stbl.to_ascii_lowercase());
                    resolved_tables.push((sdb, stbl, tdb, ttbl));
                }
                discovered.push((src_ds, resolved_tables));
            }

            let quote_tgt_col = |raw_col: &str| {
                let cased = apply_case(raw_col, config.target.case_strategy);
                if boot.target_ds.engine_type.is_postgres_protocol()
                    || boot.target_ds.engine_type == rustcdc_protocol::EngineType::Rustsql
                {
                    format!("\"{}\"", cased.replace('"', "\"\""))
                } else if boot.target_ds.engine_type == rustcdc_protocol::EngineType::Sqlserver {
                    format!("[{}]", cased.replace(']', "]]"))
                } else {
                    format!("`{}`", cased.replace('`', "``"))
                }
            };
            let quote_sql_str = |v: &str| {
                if boot.target_ds.engine_type.is_postgres_protocol()
                    || matches!(
                        boot.target_ds.engine_type,
                        rustcdc_protocol::EngineType::Sqlserver
                            | rustcdc_protocol::EngineType::Rustsql
                    )
                {
                    format!("'{}'", v.replace('\'', "''"))
                } else {
                    format!("'{}'", v.replace('\\', "\\\\").replace('\'', "''"))
                }
            };

            let mut groups: Vec<(DataSourceSpec, Vec<ReconcileTablePair>)> =
                Vec::with_capacity(discovered.len());
            for (src_ds, resolved_tables) in discovered {
                let mut pairs = Vec::with_capacity(resolved_tables.len());
                for (sdb, stbl, tdb, ttbl) in resolved_tables {
                    let pks = tgt_cat
                        .introspect_schema(&rustcdc_protocol::ResourceId::new(&tdb, &ttbl))
                        .await
                        .map(|s| s.primary_keys)
                        .unwrap_or_default();
                    let where_filter = config
                        .target
                        .table_overrides
                        .iter()
                        .find(|o| {
                            o.source_db.eq_ignore_ascii_case(&sdb)
                                && o.source_table.eq_ignore_ascii_case(&stbl)
                        })
                        .and_then(|o| o.where_filter.clone());
                    let rec_ov = config.reconcile.table_overrides.iter().find(|ov| {
                        ov.source_db.eq_ignore_ascii_case(&sdb)
                            && ov.source_table.eq_ignore_ascii_case(&stbl)
                    });
                    let eff_pks = rec_ov
                        .filter(|ov| !ov.sync_primary_keys.is_empty())
                        .map(|ov| ov.sync_primary_keys.clone())
                        .unwrap_or(pks);
                    let tkey = (tdb.to_ascii_lowercase(), ttbl.to_ascii_lowercase());
                    let is_merged_target =
                        target_fanin_total.get(&tkey).copied().unwrap_or(1) > 1;
                    let effective_include_ds_id = config.target.system_metadata.include_source_ds_id
                        || (is_multi_source && config.target.system_metadata.enabled);
                    let target_where_clause = if config.target.system_metadata.enabled
                        && (is_multi_source || is_merged_target)
                    {
                        let mut preds: Vec<String> = Vec::new();
                        if effective_include_ds_id {
                            preds.push(format!("{} = {}", quote_tgt_col("__src_ds_id__"), src_ds.id));
                        }
                        if is_merged_target
                            && config.target.system_metadata.include_source_db
                            && target_distinct_dbs
                                .get(&tkey)
                                .map(|s| s.len() > 1)
                                .unwrap_or(false)
                        {
                            preds.push(format!(
                                "{} = {}",
                                quote_tgt_col("__src_db__"),
                                quote_sql_str(&sdb)
                            ));
                        }
                        if is_merged_target
                            && config.target.system_metadata.include_source_table
                            && target_distinct_tbls
                                .get(&tkey)
                                .map(|s| s.len() > 1)
                                .unwrap_or(false)
                        {
                            preds.push(format!(
                                "{} = {}",
                                quote_tgt_col("__src_table__"),
                                quote_sql_str(&stbl)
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
                    let tbl_ov = config.target.table_overrides.iter().find(|o| {
                        o.source_db.eq_ignore_ascii_case(&sdb)
                            && o.source_table.eq_ignore_ascii_case(&stbl)
                    });
                    let excluded_columns = tbl_ov
                        .map(|o| o.excluded_columns.clone())
                        .unwrap_or_default();
                    let field_mappings = tbl_ov
                        .filter(|o| !o.field_mappings.is_empty())
                        .map(|o| o.field_mappings.clone())
                        .unwrap_or_else(|| config.target.field_mappings.clone());
                    let multi_ds_unisolated = target_distinct_ds
                        .get(&tkey)
                        .is_some_and(|s| s.len() > 1)
                        && !(config.target.system_metadata.enabled
                            && config.target.system_metadata.include_source_ds_id);
                    let multi_db_unisolated = is_merged_target
                        && target_distinct_dbs.get(&tkey).is_some_and(|s| s.len() > 1)
                        && !(config.target.system_metadata.enabled
                            && config.target.system_metadata.include_source_db);
                    let multi_tbl_unisolated = is_merged_target
                        && target_distinct_tbls.get(&tkey).is_some_and(|s| s.len() > 1)
                        && !(config.target.system_metadata.enabled
                            && config.target.system_metadata.include_source_table);
                    let unisolated_fanin =
                        multi_ds_unisolated || multi_db_unisolated || multi_tbl_unisolated;
                    pairs.push(ReconcileTablePair {
                        source_db: sdb,
                        source_table: stbl,
                        target_db: tdb,
                        target_table: ttbl,
                        where_clause: where_filter,
                        target_where_clause,
                        primary_keys: eff_pks,
                        mode_override: rec_ov.and_then(|ov| ov.mode),
                        excluded_columns,
                        field_mappings,
                        unisolated_fanin,
                    });
                }
                groups.push((src_ds, pairs));
            }
            Ok((
                groups,
                adv,
                config.reconcile.max_concurrency.max(1),
                config.reconcile.lag_tolerance_secs,
                tz,
            ))
        }
    }
}
