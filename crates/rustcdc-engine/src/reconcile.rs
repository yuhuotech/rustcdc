use crate::registry::build_default_registry;
use anyhow::{anyhow, Result};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use tokio::sync::Semaphore;
use rustcdc_connector_api::CatalogClient;
use rustcdc_connector_doris::DorisSqlClient;
use rustcdc_connector_mysql::MysqlClient;
use rustcdc_protocol::{
    DataSourceSpec, EffectiveAdvancedParams, EngineType, ReconcileMode, ReconcileReportRequest,
    ReconcileTableResult, ResourceId,
};
use rustcdc_schema::TableSchema;

#[derive(Debug, Clone)]
pub struct ReconcileTablePair {
    pub source_db: String,
    pub source_table: String,
    pub target_db: String,
    pub target_table: String,
    pub where_clause: Option<String>,
    pub target_where_clause: Option<String>,
    pub primary_keys: Vec<String>,
    pub mode_override: Option<ReconcileMode>,
}

/// Executes cross-engine data reconciliation (`RowCount` / `Checksum` / `SampleRowDiff`)
/// across any MySQL/Doris source-target pair.
#[allow(clippy::too_many_arguments)]
pub async fn run_reconciliation(
    task_id: i64,
    run_id: Option<i64>,
    trigger_type: &str,
    mode: ReconcileMode,
    source_ds: &DataSourceSpec,
    target_ds: &DataSourceSpec,
    pairs: &[ReconcileTablePair],
    adv: &EffectiveAdvancedParams,
) -> Result<ReconcileReportRequest> {
    run_reconciliation_with_options(
        None,
        task_id,
        run_id,
        trigger_type,
        mode,
        2,
        source_ds,
        target_ds,
        pairs,
        adv,
    )
    .await
}

#[derive(Clone)]
enum ReconcileClient {
    Mysql(MysqlClient),
    Doris(DorisSqlClient),
    Generic {
        engine: EngineType,
        catalog: Arc<dyn CatalogClient>,
    },
}

impl ReconcileClient {
    fn connect(ds: &DataSourceSpec, adv: &EffectiveAdvancedParams, timezone: &str) -> Result<Self> {
        let eff_tz = if timezone.trim().is_empty() {
            "Asia/Shanghai"
        } else {
            timezone
        };
        match ds.engine_type {
            EngineType::Mysql => Ok(Self::Mysql(MysqlClient::connect(ds, adv, eff_tz)?)),
            EngineType::Doris => Ok(Self::Doris(DorisSqlClient::connect(ds, adv)?)),
            other => {
                let reg = build_default_registry();
                let catalog = reg.get(other)?.create_catalog(ds, adv)?;
                Ok(Self::Generic {
                    engine: other,
                    catalog,
                })
            }
        }
    }

    async fn count_rows(&self, db: &str, tbl: &str, where_clause: Option<&str>) -> Result<i64> {
        match self {
            Self::Mysql(c) => c.count_rows(db, tbl, where_clause).await,
            Self::Doris(c) => c.count_rows(db, tbl, where_clause).await,
            Self::Generic { engine, catalog } => catalog
                .count_rows(&ResourceId::new(db, tbl), where_clause)
                .await?
                .ok_or_else(|| anyhow!("Engine {:?} does not support exact row count", engine)),
        }
    }

    async fn introspect(&self, db: &str, tbl: &str) -> Result<TableSchema> {
        match self {
            Self::Mysql(c) => c.introspect_table_schema(db, tbl).await,
            Self::Doris(c) => c.introspect_table_schema(db, tbl).await,
            Self::Generic { catalog, .. } => {
                catalog.introspect_schema(&ResourceId::new(db, tbl)).await
            }
        }
    }

    async fn query_scalar_string(&self, sql: &str) -> Result<Option<String>> {
        match self {
            Self::Mysql(c) => c.query_scalar_string(sql).await,
            Self::Doris(c) => c.query_scalar_string(sql).await,
            Self::Generic { engine, .. } => Err(anyhow!(
                "SQL checksum/sample reconciliation is not supported for {:?}",
                engine
            )),
        }
    }

    async fn query_string_column(&self, sql: &str) -> Result<Vec<String>> {
        match self {
            Self::Mysql(c) => c.query_string_column(sql).await,
            Self::Doris(c) => c.query_string_column(sql).await,
            Self::Generic { engine, .. } => Err(anyhow!(
                "SQL sample diff reconciliation is not supported for {:?}",
                engine
            )),
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub async fn run_reconciliation_with_options(
    reconcile_job_id: Option<i64>,
    task_id: i64,
    run_id: Option<i64>,
    trigger_type: &str,
    mode: ReconcileMode,
    max_concurrency: u32,
    source_ds: &DataSourceSpec,
    target_ds: &DataSourceSpec,
    pairs: &[ReconcileTablePair],
    adv: &EffectiveAdvancedParams,
) -> Result<ReconcileReportRequest> {
    run_reconciliation_full(
        reconcile_job_id,
        task_id,
        run_id,
        trigger_type,
        mode,
        max_concurrency,
        0,
        source_ds,
        target_ds,
        pairs,
        adv,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn run_reconciliation_full(
    reconcile_job_id: Option<i64>,
    task_id: i64,
    run_id: Option<i64>,
    trigger_type: &str,
    mode: ReconcileMode,
    max_concurrency: u32,
    lag_tolerance_secs: u64,
    source_ds: &DataSourceSpec,
    target_ds: &DataSourceSpec,
    pairs: &[ReconcileTablePair],
    adv: &EffectiveAdvancedParams,
) -> Result<ReconcileReportRequest> {
    run_reconciliation_full_with_tz(
        reconcile_job_id,
        task_id,
        run_id,
        trigger_type,
        mode,
        max_concurrency,
        lag_tolerance_secs,
        source_ds,
        target_ds,
        pairs,
        adv,
        "Asia/Shanghai",
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn run_reconciliation_full_with_tz(
    reconcile_job_id: Option<i64>,
    task_id: i64,
    run_id: Option<i64>,
    trigger_type: &str,
    mode: ReconcileMode,
    max_concurrency: u32,
    lag_tolerance_secs: u64,
    source_ds: &DataSourceSpec,
    target_ds: &DataSourceSpec,
    pairs: &[ReconcileTablePair],
    adv: &EffectiveAdvancedParams,
    timezone: &str,
) -> Result<ReconcileReportRequest> {
    // Reuse ONE source pool and ONE target pool across all reconciled tables instead of creating
    // thousands of transient connection pools (prevents max_connections exhaustion).
    let src_client = ReconcileClient::connect(source_ds, adv, timezone)?;
    let tgt_client = ReconcileClient::connect(target_ds, adv, timezone)?;
    let sem = Arc::new(Semaphore::new(max_concurrency.clamp(1, 16) as usize));
    let mut handles = Vec::with_capacity(pairs.len());

    for pair in pairs {
        let permit = sem.clone().acquire_owned().await?;
        let sc = src_client.clone();
        let tc = tgt_client.clone();
        let pair_owned = pair.clone();
        let eff_mode = pair.mode_override.unwrap_or(mode);
        handles.push(tokio::spawn(async move {
            let _permit = permit;
            let first = reconcile_single_pair(&sc, &tc, &pair_owned, eff_mode).await;
            // Honor `lag_tolerance_secs`: if a realtime table shows a transient diff due to
            // in-flight writes (NOT a hard query/schema error), recheck once after waiting.
            if !first.matched && first.error.is_none() && lag_tolerance_secs > 0 {
                let wait_secs = lag_tolerance_secs.clamp(1, 300);
                tokio::time::sleep(std::time::Duration::from_secs(wait_secs)).await;
                reconcile_single_pair(&sc, &tc, &pair_owned, eff_mode).await
            } else {
                first
            }
        }));
    }

    let mut results = Vec::with_capacity(pairs.len());
    let mut matched_tables = 0usize;
    let mut diff_tables = 0usize;
    for h in handles {
        let item = h.await?;
        if item.matched {
            matched_tables += 1;
        } else {
            diff_tables += 1;
        }
        results.push(item);
    }

    let status = if diff_tables == 0 {
        "matched".to_string()
    } else {
        "diff_found".to_string()
    };

    Ok(ReconcileReportRequest {
        reconcile_job_id,
        task_id,
        run_id,
        trigger_type: trigger_type.to_string(),
        mode: match mode {
            ReconcileMode::RowCount => "row_count".to_string(),
            ReconcileMode::Checksum => "checksum".to_string(),
            ReconcileMode::SampleRowDiff => "sample_row_diff".to_string(),
        },
        status,
        total_tables: pairs.len(),
        matched_tables,
        diff_tables,
        details: results,
    })
}

async fn reconcile_single_pair(
    src_client: &ReconcileClient,
    tgt_client: &ReconcileClient,
    pair: &ReconcileTablePair,
    mode: ReconcileMode,
) -> ReconcileTableResult {
    let src_cnt_res = src_client
        .count_rows(&pair.source_db, &pair.source_table, pair.where_clause.as_deref())
        .await;
    let tgt_cnt_res = tgt_client
        .count_rows(
            &pair.target_db,
            &pair.target_table,
            pair.target_where_clause.as_deref(),
        )
        .await;

    match (src_cnt_res, tgt_cnt_res) {
        (Ok(sc), Ok(tc)) => {
            let diff = sc - tc;
            let mut matched = diff == 0;
            let mut checksum_source = None;
            let mut checksum_target = None;
            let mut sample_diff_keys = Vec::new();
            let mut compared_columns = Vec::new();
            let mut skipped_columns = Vec::new();
            let mut err_detail = None;

            match mode {
                ReconcileMode::RowCount => {}
                ReconcileMode::Checksum => {
                    let resolved = resolve_checksum_columns(src_client, tgt_client, pair).await;
                    compared_columns = resolved.compared_names;
                    skipped_columns = resolved.skipped_names;
                    if !resolved.missing_on_target.is_empty() {
                        matched = false;
                        err_detail = Some(format!(
                            "target table missing source column(s): {}",
                            resolved.missing_on_target.join(", ")
                        ));
                    }
                    if !resolved.src_cols.is_empty() && resolved.src_cols.len() == resolved.tgt_cols.len() {
                        match (
                            compute_pk_checksum(
                                src_client,
                                &pair.source_db,
                                &pair.source_table,
                                &resolved.src_cols,
                                pair.where_clause.as_deref(),
                            )
                            .await,
                            compute_pk_checksum(
                                tgt_client,
                                &pair.target_db,
                                &pair.target_table,
                                &resolved.tgt_cols,
                                pair.target_where_clause.as_deref(),
                            )
                            .await,
                        ) {
                            (Ok(cs), Ok(ct)) => {
                                if cs != ct {
                                    matched = false;
                                }
                                checksum_source = Some(cs);
                                checksum_target = Some(ct);
                            }
                            (s_res, t_res) => {
                                matched = false;
                                let qerr = format!(
                                    "checksum query failed: src={:?}, tgt={:?}",
                                    s_res.err().map(|e| e.to_string()),
                                    t_res.err().map(|e| e.to_string())
                                );
                                err_detail = Some(match err_detail {
                                    Some(prev) => format!("{}; {}", prev, qerr),
                                    None => qerr,
                                });
                            }
                        }
                    } else {
                        matched = false;
                        if err_detail.is_none() {
                            err_detail = Some(
                                "checksum skipped: no comparable common columns or primary keys found"
                                    .to_string(),
                            );
                        }
                    }
                }
                ReconcileMode::SampleRowDiff => {
                    let (src_pks, tgt_pks) =
                        resolve_pk_columns(src_client, tgt_client, pair).await;
                    let resolved = resolve_checksum_columns(src_client, tgt_client, pair).await;
                    compared_columns = resolved.compared_names;
                    skipped_columns = resolved.skipped_names;
                    if !resolved.missing_on_target.is_empty() {
                        matched = false;
                        err_detail = Some(format!(
                            "target table missing source column(s): {}",
                            resolved.missing_on_target.join(", ")
                        ));
                    }
                    if !src_pks.is_empty() && src_pks.len() == tgt_pks.len() {
                        match (
                            fetch_sample_row_digests(
                                src_client,
                                &pair.source_db,
                                &pair.source_table,
                                &src_pks,
                                &resolved.src_cols,
                                pair.where_clause.as_deref(),
                                500,
                            )
                            .await,
                            fetch_sample_row_digests(
                                tgt_client,
                                &pair.target_db,
                                &pair.target_table,
                                &tgt_pks,
                                &resolved.tgt_cols,
                                pair.target_where_clause.as_deref(),
                                500,
                            )
                            .await,
                        ) {
                            (Ok(s_map), Ok(t_map)) => {
                                let s_keys: BTreeSet<&String> = s_map.keys().collect();
                                let t_keys: BTreeSet<&String> = t_map.keys().collect();
                                let mut diffs: Vec<String> = Vec::new();
                                for k in s_keys.difference(&t_keys) {
                                    if diffs.len() >= 50 {
                                        break;
                                    }
                                    diffs.push(format!("src_only:{}", k));
                                }
                                for k in t_keys.difference(&s_keys) {
                                    if diffs.len() >= 50 {
                                        break;
                                    }
                                    diffs.push(format!("tgt_only:{}", k));
                                }
                                // Compare row-level content digests for all shared sampled primary keys (F-1)
                                for k in s_keys.intersection(&t_keys) {
                                    if diffs.len() >= 50 {
                                        break;
                                    }
                                    if s_map.get(*k) != t_map.get(*k) {
                                        diffs.push(format!("val_diff:{}", k));
                                    }
                                }
                                if !diffs.is_empty() {
                                    matched = false;
                                }
                                sample_diff_keys.append(&mut diffs);
                            }
                            (s_res, t_res) => {
                                matched = false;
                                let qerr = format!(
                                    "sample_row_diff failed: src={:?}, tgt={:?}",
                                    s_res.err().map(|e| e.to_string()),
                                    t_res.err().map(|e| e.to_string())
                                );
                                err_detail = Some(match err_detail {
                                    Some(prev) => format!("{}; {}", prev, qerr),
                                    None => qerr,
                                });
                            }
                        }
                    } else {
                        matched = false;
                        if err_detail.is_none() {
                            err_detail = Some(
                                "sample_row_diff skipped: no matching primary key columns found"
                                    .to_string(),
                            );
                        }
                    }
                }
            }

            ReconcileTableResult {
                source_db: pair.source_db.clone(),
                source_table: pair.source_table.clone(),
                target_db: pair.target_db.clone(),
                target_table: pair.target_table.clone(),
                source_count: sc,
                target_count: tc,
                diff_count: diff,
                matched,
                checksum_source,
                checksum_target,
                sample_diff_keys,
                compared_columns,
                skipped_columns,
                error: err_detail,
            }
        }
        (src_r, tgt_r) => {
            let err_msg = format!(
                "src={:?}, tgt={:?}",
                src_r.err().map(|e| e.to_string()),
                tgt_r.err().map(|e| e.to_string())
            );
            ReconcileTableResult {
                source_db: pair.source_db.clone(),
                source_table: pair.source_table.clone(),
                target_db: pair.target_db.clone(),
                target_table: pair.target_table.clone(),
                source_count: -1,
                target_count: -1,
                diff_count: 0,
                matched: false,
                checksum_source: None,
                checksum_target: None,
                sample_diff_keys: Vec::new(),
                compared_columns: Vec::new(),
                skipped_columns: Vec::new(),
                error: Some(err_msg),
            }
        }
    }
}

struct ResolvedCompareCols {
    src_cols: Vec<(String, String)>,
    tgt_cols: Vec<(String, String)>,
    compared_names: Vec<String>,
    skipped_names: Vec<String>,
    missing_on_target: Vec<String>,
}

fn is_checksum_comparable_type(data_type: &str) -> bool {
    matches!(
        data_type.to_ascii_lowercase().as_str(),
        "tinyint"
            | "smallint"
            | "mediumint"
            | "int"
            | "integer"
            | "bigint"
            | "largeint"
            | "varchar"
            | "char"
            | "string"
            | "text"
            | "tinytext"
            | "mediumtext"
            | "longtext"
            | "decimal"
            | "decimalv3"
            | "numeric"
            | "float"
            | "double"
            | "boolean"
            | "bool"
            | "date"
            | "datev2"
            | "datetime"
            | "datetimev2"
            | "timestamp"
    )
}

async fn resolve_checksum_columns(
    src_client: &ReconcileClient,
    tgt_client: &ReconcileClient,
    pair: &ReconcileTablePair,
) -> ResolvedCompareCols {
    if let (Ok(src_schema), Ok(tgt_schema)) = (
        src_client.introspect(&pair.source_db, &pair.source_table).await,
        tgt_client.introspect(&pair.target_db, &pair.target_table).await,
    ) {
        let mut pairs: Vec<(String, String, String, String, String)> = Vec::new();
        let mut skipped: Vec<String> = Vec::new();
        let mut missing_on_target: Vec<String> = Vec::new();
        for sc in &src_schema.columns {
            let low = sc.name.to_ascii_lowercase();
            if low.starts_with("__") || low == "processing_time" || low.starts_with("processing_time_") {
                continue;
            }
            if !is_checksum_comparable_type(&sc.data_type) {
                skipped.push(format!("{}({})", sc.name, sc.data_type));
                continue;
            }
            if let Some(tc) = tgt_schema
                .columns
                .iter()
                .find(|c| c.name.eq_ignore_ascii_case(&sc.name))
            {
                if is_checksum_comparable_type(&tc.data_type) {
                    pairs.push((
                        low,
                        sc.name.clone(),
                        sc.data_type.clone(),
                        tc.name.clone(),
                        tc.data_type.clone(),
                    ));
                } else {
                    skipped.push(format!("{}({}->{})", sc.name, sc.data_type, tc.data_type));
                }
            } else {
                skipped.push(format!("{}(missing_on_target)", sc.name));
                missing_on_target.push(sc.name.clone());
            }
        }
        pairs.sort_by(|a, b| a.0.cmp(&b.0));
        if !pairs.is_empty() {
            let compared_names = pairs.iter().map(|(_, s, _, _, _)| s.clone()).collect();
            let src_cols = pairs.iter().map(|(_, s, st, _, _)| (s.clone(), st.clone())).collect();
            let tgt_cols = pairs.iter().map(|(_, _, _, t, tt)| (t.clone(), tt.clone())).collect();
            return ResolvedCompareCols {
                src_cols,
                tgt_cols,
                compared_names,
                skipped_names: skipped,
                missing_on_target,
            };
        }
        // Match PK columns by name (case-insensitive) instead of blind positional zip so
        // reordered or augmented target PKs never compare unrelated columns.
        if !src_schema.primary_keys.is_empty() {
            let mut src_cols = Vec::new();
            let mut tgt_cols = Vec::new();
            let mut compared_names = Vec::new();
            for spk in &src_schema.primary_keys {
                if let Some(tc) = tgt_schema
                    .columns
                    .iter()
                    .find(|c| c.name.eq_ignore_ascii_case(spk))
                {
                    let sdt = src_schema
                        .columns
                        .iter()
                        .find(|c| c.name.eq_ignore_ascii_case(spk))
                        .map(|c| c.data_type.clone())
                        .unwrap_or_else(|| "varchar".to_string());
                    src_cols.push((spk.clone(), sdt));
                    tgt_cols.push((tc.name.clone(), tc.data_type.clone()));
                    compared_names.push(spk.clone());
                }
            }
            if src_cols.len() == src_schema.primary_keys.len() {
                return ResolvedCompareCols {
                    src_cols,
                    tgt_cols,
                    compared_names,
                    skipped_names: skipped,
                    missing_on_target,
                };
            }
        }
        return ResolvedCompareCols {
            src_cols: Vec::new(),
            tgt_cols: Vec::new(),
            compared_names: Vec::new(),
            skipped_names: skipped,
            missing_on_target,
        };
    }
    let fallback: Vec<(String, String)> = pair
        .primary_keys
        .iter()
        .map(|k| (k.clone(), "varchar".to_string()))
        .collect();
    ResolvedCompareCols {
        src_cols: fallback.clone(),
        tgt_cols: fallback,
        compared_names: pair.primary_keys.clone(),
        skipped_names: Vec::new(),
        missing_on_target: Vec::new(),
    }
}

fn is_xsync_system_metadata_col(name: &str) -> bool {
    matches!(
        name.to_ascii_lowercase().as_str(),
        "__src_ds_id__"
            | "__src_db__"
            | "__src_table__"
            | "__op_type__"
            | "__event_time__"
            | "__sync_time__"
    )
}

async fn resolve_pk_columns(
    src_client: &ReconcileClient,
    tgt_client: &ReconcileClient,
    pair: &ReconcileTablePair,
) -> (Vec<String>, Vec<String>) {
    if let (Ok(src_schema), Ok(tgt_schema)) = (
        src_client.introspect(&pair.source_db, &pair.source_table).await,
        tgt_client.introspect(&pair.target_db, &pair.target_table).await,
    ) {
        let non_meta_pks: Vec<&String> = pair
            .primary_keys
            .iter()
            .filter(|pk| !is_xsync_system_metadata_col(pk))
            .collect();
        if !non_meta_pks.is_empty() {
            let mut src_matched = Vec::new();
            let mut tgt_matched = Vec::new();
            for pk in &non_meta_pks {
                if let (Some(sc), Some(tc)) = (
                    src_schema.columns.iter().find(|c| c.name.eq_ignore_ascii_case(pk)),
                    tgt_schema.columns.iter().find(|c| c.name.eq_ignore_ascii_case(pk)),
                ) {
                    src_matched.push(sc.name.clone());
                    tgt_matched.push(tc.name.clone());
                }
            }
            if src_matched.len() == non_meta_pks.len() {
                return (src_matched, tgt_matched);
            }
        }
        if !src_schema.primary_keys.is_empty() {
            let mut src_matched = Vec::new();
            let mut tgt_matched = Vec::new();
            for spk in &src_schema.primary_keys {
                if let Some(tc) = tgt_schema
                    .columns
                    .iter()
                    .find(|c| c.name.eq_ignore_ascii_case(spk))
                {
                    src_matched.push(spk.clone());
                    tgt_matched.push(tc.name.clone());
                }
            }
            if src_matched.len() == src_schema.primary_keys.len() {
                return (src_matched, tgt_matched);
            }
        }
    }
    let filtered: Vec<String> = pair
        .primary_keys
        .iter()
        .filter(|pk| !is_xsync_system_metadata_col(pk))
        .cloned()
        .collect();
    if !filtered.is_empty() {
        return (filtered.clone(), filtered);
    }
    (pair.primary_keys.clone(), pair.primary_keys.clone())
}

fn normalized_col_expr(col: &str, data_type: &str) -> String {
    let esc = col.replace('`', "``");
    let cast_expr = match data_type.to_ascii_lowercase().as_str() {
        "datetime" | "datetimev2" | "timestamp" => {
            format!("DATE_FORMAT(`{esc}`, '%Y-%m-%d %H:%i:%s')")
        }
        "float" | "double" => format!("CAST(ROUND(`{esc}`, 6) AS CHAR)"),
        "boolean" | "bool" => format!("CAST(IF(`{esc}`, 1, 0) AS CHAR)"),
        _ => format!("CAST(`{esc}` AS CHAR)"),
    };
    format!(
        "CASE WHEN `{esc}` IS NULL THEN '__XSYNC_NULL__' ELSE CONCAT(CHAR_LENGTH({cast_expr}), ':', {cast_expr}) END"
    )
}

fn build_checksum_sql(
    db: &str,
    tbl: &str,
    cols: &[(String, String)],
    where_clause: Option<&str>,
) -> String {
    // Distinguish NULL from empty string using a dedicated sentinel and length prefix to prevent
    // separator collision between adjacent columns, with cross-engine normalized formatting.
    let col_exprs: Vec<String> = cols
        .iter()
        .map(|(c, dt)| normalized_col_expr(c, dt))
        .collect();
    let base = format!(
        "SELECT CAST(COALESCE(SUM(CRC32(CONCAT_WS('|', {}))), 0) AS CHAR) FROM `{}`.`{}`",
        col_exprs.join(", "),
        db.replace('`', "``"),
        tbl.replace('`', "``")
    );
    match where_clause.map(str::trim).filter(|w| !w.is_empty()) {
        Some(w) => format!("{} WHERE ({})", base, w),
        None => base,
    }
}

fn build_sample_row_digest_sql(
    db: &str,
    tbl: &str,
    pks: &[String],
    compare_cols: &[(String, String)],
    where_clause: Option<&str>,
    limit: usize,
    descending: bool,
) -> String {
    // Length-prefix each composite PK component so keys like ("a|b", "c") and ("a", "b|c")
    // never collide after CONCAT_WS('|', ...).
    let pk_exprs: Vec<String> = pks
        .iter()
        .map(|c| {
            let esc = c.replace('`', "``");
            format!(
                "CASE WHEN `{esc}` IS NULL THEN '__XSYNC_NULL__' ELSE CONCAT(CHAR_LENGTH(CAST(`{esc}` AS CHAR)), ':', CAST(`{esc}` AS CHAR)) END"
            )
        })
        .collect();
    let row_digest_expr = if compare_cols.is_empty() {
        "'0'".to_string()
    } else {
        let col_exprs: Vec<String> = compare_cols
            .iter()
            .map(|(c, dt)| normalized_col_expr(c, dt))
            .collect();
        format!("CAST(CRC32(CONCAT_WS('|', {})) AS CHAR)", col_exprs.join(", "))
    };
    let dir = if descending { "DESC" } else { "ASC" };
    let order_cols: Vec<String> = pks
        .iter()
        .map(|c| format!("`{}` {}", c.replace('`', "``"), dir))
        .collect();
    let mut sql = format!(
        "SELECT CONCAT(CONCAT_WS('|', {}), '@@', {}) FROM `{}`.`{}`",
        pk_exprs.join(", "),
        row_digest_expr,
        db.replace('`', "``"),
        tbl.replace('`', "``")
    );
    if let Some(w) = where_clause.map(str::trim).filter(|w| !w.is_empty()) {
        sql.push_str(&format!(" WHERE ({})", w));
    }
    sql.push_str(&format!(" ORDER BY {} LIMIT {}", order_cols.join(", "), limit));
    sql
}

async fn compute_pk_checksum(
    client: &ReconcileClient,
    db: &str,
    tbl: &str,
    cols: &[(String, String)],
    where_clause: Option<&str>,
) -> Result<String> {
    let sql = build_checksum_sql(db, tbl, cols, where_clause);
    let val = client.query_scalar_string(&sql).await?;
    Ok(val.unwrap_or_else(|| "0".to_string()))
}

async fn fetch_sample_row_digests(
    client: &ReconcileClient,
    db: &str,
    tbl: &str,
    pks: &[String],
    compare_cols: &[(String, String)],
    where_clause: Option<&str>,
    per_end_limit: usize,
) -> Result<BTreeMap<String, String>> {
    // Sample both head (oldest PKs) and tail (latest PKs), capturing PK -> row CRC32 digest so
    // SampleRowDiff detects BOTH missing keys AND differing business column values (F-1).
    let head_sql =
        build_sample_row_digest_sql(db, tbl, pks, compare_cols, where_clause, per_end_limit, false);
    let tail_sql =
        build_sample_row_digest_sql(db, tbl, pks, compare_cols, where_clause, per_end_limit, true);
    let mut map = BTreeMap::new();
    for entry in client
        .query_string_column(&head_sql)
        .await?
        .into_iter()
        .chain(client.query_string_column(&tail_sql).await?.into_iter())
    {
        if let Some((pk, digest)) = entry.rsplit_once("@@") {
            map.insert(pk.to_string(), digest.to_string());
        } else {
            map.insert(entry, String::new());
        }
    }
    Ok(map)
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct DiffRepairOutcome {
    pub source_db: String,
    pub source_table: String,
    pub target_db: String,
    pub target_table: String,
    pub requested_keys: usize,
    pub repaired_upserts: u64,
    pub repaired_deletes: u64,
    pub failed_keys: Vec<String>,
}

/// Repairs mismatched primary keys detected by reconciliation by re-reading authoritative rows
/// from the source engine and applying targeted Upsert / Delete writes onto the target sink.
#[allow(clippy::too_many_arguments)]
pub async fn run_diff_repair(
    source_ds: &DataSourceSpec,
    target_ds: &DataSourceSpec,
    source_db: &str,
    source_table: &str,
    target_db: &str,
    target_table: &str,
    pk_columns: &[String],
    diff_keys: &[String],
    adv: &EffectiveAdvancedParams,
) -> Result<DiffRepairOutcome> {
    if pk_columns.is_empty() {
        return Err(anyhow!("差异修复需要明确指定主键列"));
    }
    if diff_keys.is_empty() {
        return Ok(DiffRepairOutcome {
            source_db: source_db.into(),
            source_table: source_table.into(),
            target_db: target_db.into(),
            target_table: target_table.into(),
            requested_keys: 0,
            repaired_upserts: 0,
            repaired_deletes: 0,
            failed_keys: Vec::new(),
        });
    }

    let reg = build_default_registry();
    let src_factory = reg.get(source_ds.engine_type)?;
    let tgt_factory = reg.get(target_ds.engine_type)?;
    let src_batch = src_factory.create_batch_source(source_ds, adv)?;
    let tgt_cat = tgt_factory.create_catalog(target_ds, adv)?;
    let tgt_sink = tgt_factory.create_batch_sink(target_ds, adv)?;

    let src_res = ResourceId::new(source_db, source_table);
    let tgt_res = ResourceId::new(target_db, target_table);
    let tgt_schema = tgt_cat.introspect_schema(&tgt_res).await.ok();

    let mut repaired_upserts = 0u64;
    let mut repaired_deletes = 0u64;
    let mut failed_keys = Vec::new();
    let single_pk = pk_columns.len() == 1;

    for raw_key in diff_keys.iter().take(500) {
        let filter = if single_pk {
            let escaped = raw_key.replace('\'', "''");
            let col = &pk_columns[0];
            if source_ds.engine_type == EngineType::Postgres {
                format!("\"{}\"::text = '{}'", col.replace('"', "\"\""), escaped)
            } else {
                format!("CAST(`{}` AS CHAR) = '{}'", col.replace('`', "``"), escaped)
            }
        } else {
            failed_keys.push(format!("{}(复合主键暂请使用单表重刷全量)", raw_key));
            continue;
        };

        let splits = match src_batch.plan_splits(&src_res, None, Some(&filter), 1).await {
            Ok(s) => s,
            Err(e) => {
                failed_keys.push(format!("{}: {}", raw_key, e));
                continue;
            }
        };
        let fetched = Arc::new(tokio::sync::Mutex::new(Vec::<rustcdc_protocol::RowRecord>::new()));
        for sp in &splits {
            let f_arc = fetched.clone();
            let mut cb: rustcdc_connector_api::BatchCallback<'_> = Box::new(move |rows| {
                let f_arc = f_arc.clone();
                Box::pin(async move {
                    f_arc.lock().await.extend(rows);
                    Ok(())
                })
            });
            let _ = src_batch.read_split(&src_res, &[], sp, 100, &mut cb).await;
        }
        let _ = src_batch.finish_splits(&splits).await;

        let rows = fetched.lock().await.clone();
        if rows.is_empty() {
            // Row no longer exists on source -> delete from target
            let del_row = rustcdc_protocol::RowRecord {
                columns: vec![pk_columns[0].clone()],
                values: vec![rustcdc_protocol::CellValue::String(raw_key.clone())],
            };
            match tgt_sink
                .write_batch(
                    &tgt_res,
                    &[(rustcdc_protocol::DmlOp::Delete, del_row)],
                    rustcdc_protocol::WriteMode::Upsert,
                    tgt_schema.as_ref(),
                    false,
                )
                .await
            {
                Ok(out) => repaired_deletes += out.written_rows.max(1),
                Err(e) => failed_keys.push(format!("{}(delete): {}", raw_key, e)),
            }
        } else {
            let events: Vec<_> = rows
                .into_iter()
                .map(|r| (rustcdc_protocol::DmlOp::Insert, r))
                .collect();
            match tgt_sink
                .write_batch(
                    &tgt_res,
                    &events,
                    rustcdc_protocol::WriteMode::Upsert,
                    tgt_schema.as_ref(),
                    false,
                )
                .await
            {
                Ok(out) => repaired_upserts += out.written_rows,
                Err(e) => failed_keys.push(format!("{}(upsert): {}", raw_key, e)),
            }
        }
    }

    Ok(DiffRepairOutcome {
        source_db: source_db.into(),
        source_table: source_table.into(),
        target_db: target_db.into(),
        target_table: target_table.into(),
        requested_keys: diff_keys.len(),
        repaired_upserts,
        repaired_deletes,
        failed_keys,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn checksum_includes_datetime_timestamp_float_and_boolean_columns() {
        assert!(is_checksum_comparable_type("datetime"));
        assert!(is_checksum_comparable_type("datetimev2"));
        assert!(is_checksum_comparable_type("timestamp"));
        assert!(is_checksum_comparable_type("float"));
        assert!(is_checksum_comparable_type("double"));
        assert!(is_checksum_comparable_type("boolean"));

        let sql = build_checksum_sql(
            "ods",
            "orders",
            &[
                ("id".into(), "bigint".into()),
                ("created_at".into(), "datetime".into()),
                ("amount".into(), "decimal".into()),
            ],
            None,
        );
        assert!(sql.contains("DATE_FORMAT(`created_at`, '%Y-%m-%d %H:%i:%s')"));
        assert!(sql.contains("CAST(`amount` AS CHAR)"));

        let sample_sql = build_sample_row_digest_sql(
            "ods",
            "orders",
            &["tenant".into(), "id".into()],
            &[("id".into(), "bigint".into()), ("amount".into(), "decimal".into())],
            None,
            500,
            false,
        );
        assert!(sample_sql.contains("'@@'"));
        assert!(sample_sql.contains("CRC32("));
        assert!(sample_sql.contains("CHAR_LENGTH(CAST(`tenant` AS CHAR))"));
        assert!(sample_sql.contains("CHAR_LENGTH(CAST(`id` AS CHAR))"));
    }
}
