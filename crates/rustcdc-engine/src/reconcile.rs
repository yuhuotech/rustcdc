use crate::registry::build_default_registry;
use anyhow::{anyhow, Result};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use tokio::sync::Semaphore;
use rustcdc_connector_api::CatalogClient;
use rustcdc_connector_clickhouse::ClickhouseConnector;
use rustcdc_connector_doris::DorisSqlClient;
use rustcdc_connector_mysql::MysqlClient;
use rustcdc_connector_postgres::PostgresConnector;
use rustcdc_connector_sqlserver::SqlServerConnector;
use rustcdc_protocol::{
    DataSourceSpec, EffectiveAdvancedParams, EngineType, FieldMappingItem, ReconcileFieldDiffRow,
    ReconcileKeyDiffDetail, ReconcileMode, ReconcileReportRequest, ReconcileTableResult,
    ResourceId,
};
use rustcdc_schema::{to_canonical, TableIndexMeta, TableSchema};

#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
pub struct ReconcileTablePair {
    pub source_db: String,
    pub source_table: String,
    pub target_db: String,
    pub target_table: String,
    pub where_clause: Option<String>,
    pub target_where_clause: Option<String>,
    pub primary_keys: Vec<String>,
    pub mode_override: Option<ReconcileMode>,
    #[serde(default)]
    pub excluded_columns: Vec<String>,
    #[serde(default)]
    pub field_mappings: Vec<FieldMappingItem>,
    /// True when multiple source tables/instances merge into the same target table without
    /// isolating system metadata columns (`__src_ds_id__`/`__src_db__`/`__src_table__`).
    #[serde(default)]
    pub unisolated_fanin: bool,
}

/// Aggregates row-count results across un-isolated fan-in groups sharing the same target table
/// (`sum(source_count) == target_count`) and returns `(matched_tables, diff_tables)`.
/// Groups strictly by `(target_db, target_table, target_where_clause)` and honors each pair's
/// effective `ReconcileMode` so partially-isolated fan-in tables or mixed modes never mis-aggregate.
pub fn finalize_unisolated_fanin_row_counts(
    results: &mut [ReconcileTableResult],
    fanin_flags: &[bool],
    target_where_clauses: &[Option<String>],
    effective_modes: &[ReconcileMode],
) -> (usize, usize) {
    if results.len() == fanin_flags.len()
        && results.len() == target_where_clauses.len()
        && results.len() == effective_modes.len()
    {
        let mut groups: BTreeMap<(String, String, String), Vec<usize>> = BTreeMap::new();
        for (idx, res) in results.iter().enumerate() {
            if fanin_flags[idx] && effective_modes[idx] == ReconcileMode::RowCount {
                let norm_where = target_where_clauses[idx]
                    .as_deref()
                    .unwrap_or("")
                    .trim()
                    .to_ascii_lowercase();
                groups
                    .entry((
                        res.target_db.to_ascii_lowercase(),
                        res.target_table.to_ascii_lowercase(),
                        norm_where,
                    ))
                    .or_default()
                    .push(idx);
            }
        }
        for indices in groups.into_values() {
            if indices.len() < 2 {
                continue;
            }
            let all_ok = indices.iter().all(|&i| {
                results[i].error.is_none()
                    && results[i].source_count >= 0
                    && results[i].target_count >= 0
            });
            if !all_ok {
                continue;
            }
            let sum_src: i64 = indices.iter().map(|&i| results[i].source_count).sum();
            let tgt_cnt = results[indices[0]].target_count;
            let agg_diff = sum_src - tgt_cnt;
            let agg_matched = agg_diff == 0;
            for idx in indices {
                results[idx].diff_count = agg_diff;
                results[idx].matched = agg_matched;
            }
        }
    }
    let matched_tables = results.iter().filter(|r| r.matched).count();
    let diff_tables = results.len().saturating_sub(matched_tables);
    (matched_tables, diff_tables)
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReconcileDialect {
    Mysql,
    Doris,
    Postgres,
    Clickhouse,
    Sqlserver,
    /// Standard SQL / SQLite / Snowflake dialect supporting double-quoted identifiers.
    AnsiSql,
}

#[derive(Clone)]
enum ReconcileClient {
    Mysql(MysqlClient, EngineType),
    Doris(DorisSqlClient),
    Postgres(PostgresConnector, EngineType),
    Clickhouse(ClickhouseConnector),
    Sqlserver(Box<SqlServerConnector>),
    Generic {
        engine: EngineType,
        catalog: Arc<dyn CatalogClient>,
    },
}

impl ReconcileClient {
    fn engine(&self) -> EngineType {
        match self {
            Self::Mysql(_, e) => *e,
            Self::Doris(_) => EngineType::Doris,
            Self::Postgres(_, e) => *e,
            Self::Clickhouse(_) => EngineType::Clickhouse,
            Self::Sqlserver(_) => EngineType::Sqlserver,
            Self::Generic { engine, .. } => *engine,
        }
    }

    fn dialect(&self) -> ReconcileDialect {
        match self {
            Self::Doris(_) => ReconcileDialect::Doris,
            Self::Postgres(_, _) => ReconcileDialect::Postgres,
            Self::Clickhouse(_) => ReconcileDialect::Clickhouse,
            Self::Sqlserver(_) => ReconcileDialect::Sqlserver,
            Self::Generic {
                engine: EngineType::Rustsql | EngineType::Snowflake,
                ..
            } => ReconcileDialect::AnsiSql,
            _ => ReconcileDialect::Mysql,
        }
    }

    fn requires_md5_hash(&self) -> bool {
        matches!(
            self,
            Self::Postgres(_, _) | Self::Clickhouse(_) | Self::Sqlserver(_)
        )
    }

    fn connect(ds: &DataSourceSpec, adv: &EffectiveAdvancedParams, timezone: &str) -> Result<Self> {
        let eff_tz = if timezone.trim().is_empty() {
            "Asia/Shanghai"
        } else {
            timezone
        };
        match ds.engine_type {
            EngineType::Mysql | EngineType::Oceanbase => Ok(Self::Mysql(
                MysqlClient::connect(ds, adv, eff_tz)?,
                ds.engine_type,
            )),
            EngineType::Doris => Ok(Self::Doris(DorisSqlClient::connect(ds, adv)?)),
            EngineType::Postgres | EngineType::Kingbase => Ok(Self::Postgres(
                PostgresConnector::new(ds, adv)?,
                ds.engine_type,
            )),
            EngineType::Clickhouse => Ok(Self::Clickhouse(ClickhouseConnector::new(ds, adv)?)),
            EngineType::Sqlserver => Ok(Self::Sqlserver(Box::new(SqlServerConnector::new(
                ds, adv,
            )?))),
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
            Self::Mysql(c, _) => c.count_rows(db, tbl, where_clause).await,
            Self::Doris(c) => c.count_rows(db, tbl, where_clause).await,
            Self::Postgres(c, _) => c
                .count_rows(&ResourceId::new(db, tbl), where_clause)
                .await?
                .ok_or_else(|| anyhow!("PostgreSQL count_rows returned None")),
            Self::Clickhouse(c) => c
                .count_rows(&ResourceId::new(db, tbl), where_clause)
                .await?
                .ok_or_else(|| anyhow!("ClickHouse count_rows returned None")),
            Self::Sqlserver(c) => c
                .count_rows(&ResourceId::new(db, tbl), where_clause)
                .await?
                .ok_or_else(|| anyhow!("SQL Server count_rows returned None")),
            Self::Generic { engine, catalog } => catalog
                .count_rows(&ResourceId::new(db, tbl), where_clause)
                .await?
                .ok_or_else(|| anyhow!("Engine {:?} does not support exact row count", engine)),
        }
    }

    async fn introspect(&self, db: &str, tbl: &str) -> Result<TableSchema> {
        match self {
            Self::Mysql(c, _) => c.introspect_table_schema(db, tbl).await,
            Self::Doris(c) => c.introspect_table_schema(db, tbl).await,
            Self::Postgres(c, _) => c.introspect_schema(&ResourceId::new(db, tbl)).await,
            Self::Clickhouse(c) => c.introspect_schema(&ResourceId::new(db, tbl)).await,
            Self::Sqlserver(c) => c.introspect_schema(&ResourceId::new(db, tbl)).await,
            Self::Generic { catalog, .. } => {
                catalog.introspect_schema(&ResourceId::new(db, tbl)).await
            }
        }
    }

    async fn list_indexes(&self, db: &str, tbl: &str) -> Result<Vec<TableIndexMeta>> {
        match self {
            Self::Mysql(c, _) => c.list_table_indexes(db, tbl).await,
            Self::Doris(c) => c.list_table_indexes(db, tbl).await,
            Self::Postgres(c, _) => c.list_indexes(&ResourceId::new(db, tbl)).await,
            Self::Sqlserver(c) => c.list_indexes(&ResourceId::new(db, tbl)).await,
            Self::Clickhouse(c) => c.list_indexes(&ResourceId::new(db, tbl)).await,
            Self::Generic { catalog, .. } => catalog.list_indexes(&ResourceId::new(db, tbl)).await,
        }
    }

    async fn query_scalar_string(&self, sql: &str) -> Result<Option<String>> {
        match self {
            Self::Mysql(c, _) => c.query_scalar_string(sql).await,
            Self::Doris(c) => c.query_scalar_string(sql).await,
            Self::Postgres(c, _) => c.probe_scalar_text(sql).await,
            Self::Clickhouse(c) => Ok(c.query_string_column(sql).await?.into_iter().next()),
            Self::Sqlserver(c) => c.query_scalar_string(sql).await,
            Self::Generic { engine, .. } => Err(anyhow!(
                "SQL checksum/sample reconciliation is not supported for {:?}",
                engine
            )),
        }
    }

    async fn query_string_column(&self, sql: &str) -> Result<Vec<String>> {
        match self {
            Self::Mysql(c, _) => c.query_string_column(sql).await,
            Self::Doris(c) => c.query_string_column(sql).await,
            Self::Postgres(c, _) => c.query_string_column(sql).await,
            Self::Clickhouse(c) => c.query_string_column(sql).await,
            Self::Sqlserver(c) => c.query_string_column(sql).await,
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
    let fanin_flags: Vec<bool> = pairs.iter().map(|p| p.unisolated_fanin).collect();
    let target_wheres: Vec<Option<String>> =
        pairs.iter().map(|p| p.target_where_clause.clone()).collect();
    let effective_modes: Vec<ReconcileMode> = pairs
        .iter()
        .map(|p| p.mode_override.unwrap_or(mode))
        .collect();
    for h in handles {
        results.push(h.await?);
    }
    let (matched_tables, diff_tables) = finalize_unisolated_fanin_row_counts(
        &mut results,
        &fanin_flags,
        &target_wheres,
        &effective_modes,
    );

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
            ReconcileMode::SchemaDiff => "schema_diff".to_string(),
            ReconcileMode::IndexDiff => "index_diff".to_string(),
        },
        status,
        total_tables: pairs.len(),
        matched_tables,
        diff_tables,
        details: results,
    })
}

fn validate_reconcile_where_clause(
    raw: Option<&str>,
    side: &str,
    dialect: ReconcileDialect,
) -> Result<Option<String>> {
    let Some(s) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(None);
    };
    // Lexical check (dialect-aware via sqlparser Tokenizer): reject any semicolon or SQL comment
    // (`--`, `/* */`, and MySQL/Doris `#`) outside quoted literals, reject unquoted `DIV` (which
    // panics inside `sqlparser 0.52.0` on incomplete input), and reject backslash-quote escapes on
    // MySQL/Doris/ClickHouse where `NO_BACKSLASH_ESCAPES` alters string literal boundaries, while
    // preserving PG JSONB `#>>`/`#>` and PG/MSSQL backslash-terminated literals `'C:\'`.
    if matches!(
        dialect,
        ReconcileDialect::Mysql | ReconcileDialect::Doris | ReconcileDialect::Clickhouse
    ) && (s.contains("\\'") || s.contains("\\\""))
    {
        return Err(anyhow!(
            "非法的{}对账过滤条件：禁止在字符串中使用反斜杠转义引号，请改用标准双写单引号 ('')",
            side
        ));
    }
    let lex_tokens = match dialect {
        ReconcileDialect::Mysql | ReconcileDialect::Doris | ReconcileDialect::Clickhouse => {
            sqlparser::tokenizer::Tokenizer::new(&sqlparser::dialect::MySqlDialect {}, s).tokenize()
        }
        ReconcileDialect::Postgres => {
            sqlparser::tokenizer::Tokenizer::new(&sqlparser::dialect::PostgreSqlDialect {}, s)
                .tokenize()
        }
        ReconcileDialect::Sqlserver => {
            sqlparser::tokenizer::Tokenizer::new(&sqlparser::dialect::MsSqlDialect {}, s).tokenize()
        }
        ReconcileDialect::AnsiSql => {
            sqlparser::tokenizer::Tokenizer::new(&sqlparser::dialect::SQLiteDialect {}, s)
                .tokenize()
        }
    }
    .map_err(|e| anyhow!("非法的{}对账过滤条件词法错误: {}", side, e))?;
    for (idx, tok) in lex_tokens.iter().enumerate() {
        match tok {
            sqlparser::tokenizer::Token::SemiColon
            | sqlparser::tokenizer::Token::Whitespace(
                sqlparser::tokenizer::Whitespace::SingleLineComment { .. }
                | sqlparser::tokenizer::Whitespace::MultiLineComment(_),
            ) => {
                return Err(anyhow!(
                    "非法的{}对账过滤条件：禁止包含分号或 SQL 注释",
                    side
                ));
            }
            sqlparser::tokenizer::Token::Word(w)
                if w.quote_style.is_none() && w.value.eq_ignore_ascii_case("div") =>
            {
                return Err(anyhow!(
                    "非法的{}对账过滤条件：不支持的二元运算符 (DIV)",
                    side
                ));
            }
            sqlparser::tokenizer::Token::Word(w) if w.value.starts_with('@') => {
                return Err(anyhow!(
                    "非法的{}对账过滤条件：禁止访问系统或用户变量 ({})",
                    side,
                    w.value
                ));
            }
            sqlparser::tokenizer::Token::AtSign
            | sqlparser::tokenizer::Token::AtAt
            | sqlparser::tokenizer::Token::AtQuestion => {
                return Err(anyhow!(
                    "非法的{}对账过滤条件：禁止访问系统或用户变量 ({})",
                    side,
                    tok
                ));
            }
            sqlparser::tokenizer::Token::Word(w)
                if matches!(dialect, ReconcileDialect::Postgres) && w.quote_style == Some('`') =>
            {
                return Err(anyhow!(
                    "非法的{}对账过滤条件：PostgreSQL 不允许反引号标识符 ({})",
                    side,
                    w.value
                ));
            }
            sqlparser::tokenizer::Token::Char('`')
                if matches!(dialect, ReconcileDialect::Postgres) =>
            {
                return Err(anyhow!(
                    "非法的{}对账过滤条件：PostgreSQL 不允许反引号标识符",
                    side
                ));
            }
            sqlparser::tokenizer::Token::DoubleQuotedString(_)
                if matches!(dialect, ReconcileDialect::Mysql | ReconcileDialect::Doris) =>
            {
                return Err(anyhow!(
                    "非法的{}对账过滤条件：MySQL/Doris 不允许双引号字符串或标识符",
                    side
                ));
            }
            sqlparser::tokenizer::Token::EscapedStringLiteral(_)
            | sqlparser::tokenizer::Token::DollarQuotedString(_)
                if matches!(dialect, ReconcileDialect::Postgres) =>
            {
                return Err(anyhow!(
                    "非法的{}对账过滤条件：PostgreSQL 不允许 E'...' 或 $$...$$ 字符串字面量",
                    side
                ));
            }
            sqlparser::tokenizer::Token::Word(w)
                if w.quote_style.is_none()
                    && matches!(
                        w.value.to_ascii_uppercase().as_str(),
                        "SELECT" | "VALUES" | "TABLE"
                    ) =>
            {
                return Err(anyhow!(
                    "非法的{}对账过滤条件：禁止在 WHERE 谓词中使用子查询关键字 ({})",
                    side,
                    w.value
                ));
            }
            sqlparser::tokenizer::Token::Word(w)
                if w.quote_style.is_none() && w.value.eq_ignore_ascii_case("WITH") =>
            {
                // Allow ANSI/PostgreSQL `TIMESTAMP/TIME [(p)] WITH TIME ZONE` type modifiers,
                // while rejecting any other unquoted `WITH` (such as CTE subqueries).
                let mut next_words = lex_tokens[idx + 1..]
                    .iter()
                    .filter(|t| !matches!(t, sqlparser::tokenizer::Token::Whitespace(_)))
                    .take(2);
                let is_with_time_zone = matches!(
                    (next_words.next(), next_words.next()),
                    (
                        Some(sqlparser::tokenizer::Token::Word(w1)),
                        Some(sqlparser::tokenizer::Token::Word(w2))
                    ) if w1.quote_style.is_none()
                        && w2.quote_style.is_none()
                        && w1.value.eq_ignore_ascii_case("TIME")
                        && w2.value.eq_ignore_ascii_case("ZONE")
                );
                if !is_with_time_zone {
                    return Err(anyhow!(
                        "非法的{}对账过滤条件：禁止在 WHERE 谓词中使用子查询关键字 ({})",
                        side,
                        w.value
                    ));
                }
            }
            _ => {}
        }
    }
    let upper = s.to_ascii_uppercase();
    for forbidden in [" INTO OUTFILE", " LOAD_FILE"] {
        if format!(" {} ", upper).contains(forbidden) {
            return Err(anyhow!(
                "非法的{}对账过滤条件：禁止包含高危 SQL 关键字 ({})",
                side,
                forbidden.trim()
            ));
        }
    }
    // ENG-14 / HIGH-SEC-1g: Harden WHERE predicate via sqlparser AST (`SELECT 1 FROM _t WHERE ({s})`),
    // wrapped in `catch_unwind` as defense-in-depth against sqlparser panics on malformed SQL,
    // asserting a single plain `SetExpr::Select` whose selection remains a single parenthesized
    // `Expr::Nested` with no UNION, INTO, GROUP BY, HAVING, QUALIFY, ORDER BY, LIMIT/OFFSET, or locks.
    let probe = format!("SELECT 1 FROM _t WHERE ({})", s);
    let stmts = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| match dialect {
        ReconcileDialect::Mysql | ReconcileDialect::Doris | ReconcileDialect::Clickhouse => {
            sqlparser::parser::Parser::parse_sql(&sqlparser::dialect::MySqlDialect {}, &probe)
        }
        ReconcileDialect::Postgres => {
            sqlparser::parser::Parser::parse_sql(&sqlparser::dialect::PostgreSqlDialect {}, &probe)
        }
        ReconcileDialect::Sqlserver => {
            sqlparser::parser::Parser::parse_sql(&sqlparser::dialect::MsSqlDialect {}, &probe)
        }
        ReconcileDialect::AnsiSql => {
            sqlparser::parser::Parser::parse_sql(&sqlparser::dialect::SQLiteDialect {}, &probe)
        }
    }))
    .map_err(|_| anyhow!("非法的{}对账过滤条件：表达式解析异常", side))?
    .map_err(|e| anyhow!("非法的{}对账过滤条件 SQL 语法错误: {}", side, e))?;

    if stmts.len() != 1 {
        return Err(anyhow!(
            "非法的{}对账过滤条件：仅允许单个 WHERE 谓词表达式（检测到 {} 条语句）",
            side,
            stmts.len()
        ));
    }
    let sqlparser::ast::Statement::Query(q) = &stmts[0] else {
        return Err(anyhow!("非法的{}对账过滤条件：非只读查询结构", side));
    };
    if !q.locks.is_empty()
        || q.with.is_some()
        || q.order_by.is_some()
        || q.limit.is_some()
        || q.offset.is_some()
        || q.fetch.is_some()
    {
        return Err(anyhow!(
            "非法的{}对账过滤条件：禁止包含 CTE、排序、分页或锁子句",
            side
        ));
    }
    let sqlparser::ast::SetExpr::Select(sel) = &*q.body else {
        return Err(anyhow!(
            "非法的{}对账过滤条件：禁止包含 UNION 或写操作子句",
            side
        ));
    };
    let has_group_by = match &sel.group_by {
        sqlparser::ast::GroupByExpr::All(_) => true,
        sqlparser::ast::GroupByExpr::Expressions(v, _) => !v.is_empty(),
    };
    if sel.into.is_some() || has_group_by || sel.having.is_some() || sel.qualify.is_some() {
        return Err(anyhow!(
            "非法的{}对账过滤条件：禁止包含 INTO/GROUP BY/HAVING/QUALIFY 子句",
            side
        ));
    }
    match &sel.selection {
        Some(sqlparser::ast::Expr::Nested(inner)) => {
            crate::custom_sql::validate_readonly_expr(inner)
                .map_err(|e| anyhow!("非法的{}对账过滤条件：{}", side, e))?;
            reject_subqueries_in_where_expr(inner, side)?;
        }
        _ => {
            return Err(anyhow!(
                "非法的{}对账过滤条件：存在括号逃逸或非法谓词结构",
                side
            ));
        }
    }
    Ok(Some(s.to_string()))
}

fn reject_subqueries_in_where_expr(expr: &sqlparser::ast::Expr, side: &str) -> Result<()> {
    use sqlparser::ast::{Expr, FunctionArg, FunctionArgExpr, FunctionArguments};
    match expr {
        Expr::Subquery(_) | Expr::Exists { .. } | Expr::InSubquery { .. } => {
            return Err(anyhow!("非法的{}对账过滤条件：禁止在 WHERE 谓词中使用子查询", side));
        }
        Expr::Substring {
            expr: e,
            substring_from,
            substring_for,
            ..
        } => {
            reject_subqueries_in_where_expr(e, side)?;
            if let Some(f) = substring_from {
                reject_subqueries_in_where_expr(f, side)?;
            }
            if let Some(f) = substring_for {
                reject_subqueries_in_where_expr(f, side)?;
            }
        }
        Expr::Trim {
            expr: e,
            trim_what,
            trim_characters,
            ..
        } => {
            reject_subqueries_in_where_expr(e, side)?;
            if let Some(w) = trim_what {
                reject_subqueries_in_where_expr(w, side)?;
            }
            if let Some(chars) = trim_characters {
                for c in chars {
                    reject_subqueries_in_where_expr(c, side)?;
                }
            }
        }
        Expr::Position { expr: e, r#in } => {
            reject_subqueries_in_where_expr(e, side)?;
            reject_subqueries_in_where_expr(r#in, side)?;
        }
        Expr::Nested(e)
        | Expr::UnaryOp { expr: e, .. }
        | Expr::Cast { expr: e, .. }
        | Expr::IsNull(e)
        | Expr::IsNotNull(e)
        | Expr::IsTrue(e)
        | Expr::IsNotTrue(e)
        | Expr::IsFalse(e)
        | Expr::IsNotFalse(e)
        | Expr::IsUnknown(e)
        | Expr::IsNotUnknown(e)
        | Expr::Extract { expr: e, .. }
        | Expr::Collate { expr: e, .. } => reject_subqueries_in_where_expr(e, side)?,
        Expr::BinaryOp { left, right, .. }
        | Expr::AnyOp { left, right, .. }
        | Expr::AllOp { left, right, .. }
        | Expr::Like {
            expr: left,
            pattern: right,
            ..
        }
        | Expr::ILike {
            expr: left,
            pattern: right,
            ..
        }
        | Expr::SimilarTo {
            expr: left,
            pattern: right,
            ..
        }
        | Expr::IsDistinctFrom(left, right)
        | Expr::IsNotDistinctFrom(left, right) => {
            reject_subqueries_in_where_expr(left, side)?;
            reject_subqueries_in_where_expr(right, side)?;
        }
        Expr::Between {
            expr: e, low, high, ..
        } => {
            reject_subqueries_in_where_expr(e, side)?;
            reject_subqueries_in_where_expr(low, side)?;
            reject_subqueries_in_where_expr(high, side)?;
        }
        Expr::InList { expr: e, list, .. } => {
            reject_subqueries_in_where_expr(e, side)?;
            for item in list {
                reject_subqueries_in_where_expr(item, side)?;
            }
        }
        Expr::Case {
            operand,
            conditions,
            results,
            else_result,
        } => {
            if let Some(op) = operand {
                reject_subqueries_in_where_expr(op, side)?;
            }
            for c in conditions {
                reject_subqueries_in_where_expr(c, side)?;
            }
            for r in results {
                reject_subqueries_in_where_expr(r, side)?;
            }
            if let Some(el) = else_result {
                reject_subqueries_in_where_expr(el, side)?;
            }
        }
        Expr::Tuple(items) => {
            for item in items {
                reject_subqueries_in_where_expr(item, side)?;
            }
        }
        Expr::Function(f) => {
            if let FunctionArguments::List(arg_list) = &f.args {
                for arg in &arg_list.args {
                    match arg {
                        FunctionArg::Unnamed(FunctionArgExpr::Expr(e))
                        | FunctionArg::Named {
                            arg: FunctionArgExpr::Expr(e),
                            ..
                        } => reject_subqueries_in_where_expr(e, side)?,
                        _ => {}
                    }
                }
            }
        }
        _ => {}
    }
    Ok(())
}

async fn reconcile_single_pair(
    src_client: &ReconcileClient,
    tgt_client: &ReconcileClient,
    pair: &ReconcileTablePair,
    mode: ReconcileMode,
) -> ReconcileTableResult {
    // Metadata-only modes (SchemaDiff / IndexDiff) do not require full table COUNT(*) scans.
    if matches!(mode, ReconcileMode::SchemaDiff | ReconcileMode::IndexDiff) {
        return reconcile_metadata_pair(src_client, tgt_client, pair, mode).await;
    }

    let make_err_res = |err_msg: String| ReconcileTableResult {
        source_db: pair.source_db.clone(),
        source_table: pair.source_table.clone(),
        target_db: pair.target_db.clone(),
        target_table: pair.target_table.clone(),
        source_count: 0,
        target_count: 0,
        diff_count: 0,
        matched: false,
        pk_columns: pair.primary_keys.clone(),
        checksum_source: None,
        checksum_target: None,
        sample_diff_keys: vec![],
        extra_target_keys: vec![],
        schema_diffs: vec![],
        index_diffs: vec![],
        compared_columns: vec![],
        skipped_columns: vec![],
        error: Some(err_msg),
    };

    let validated_src_where = match validate_reconcile_where_clause(
        pair.where_clause.as_deref(),
        "源端",
        src_client.dialect(),
    ) {
        Ok(w) => w,
        Err(e) => return make_err_res(format!("{:#}", e)),
    };
    let validated_tgt_where = match validate_reconcile_where_clause(
        pair.target_where_clause.as_deref(),
        "目标端",
        tgt_client.dialect(),
    ) {
        Ok(w) => w,
        Err(e) => return make_err_res(format!("{:#}", e)),
    };

    let src_cnt_res = src_client
        .count_rows(&pair.source_db, &pair.source_table, validated_src_where.as_deref())
        .await;
    let tgt_cnt_res = tgt_client
        .count_rows(
            &pair.target_db,
            &pair.target_table,
            validated_tgt_where.as_deref(),
        )
        .await;

    match (src_cnt_res, tgt_cnt_res) {
        (Ok(sc), Ok(tc)) => {
            let diff = sc - tc;
            let mut matched = diff == 0;
            let mut checksum_source = None;
            let mut checksum_target = None;
            let mut sample_diff_keys = Vec::new();
            let mut extra_target_keys = Vec::new();
            let mut compared_columns = Vec::new();
            let mut skipped_columns = Vec::new();
            let mut resolved_pk_columns = pair.primary_keys.clone();
            let mut err_detail = None;

            match mode {
                ReconcileMode::RowCount => {}
                ReconcileMode::Checksum if pair.unisolated_fanin => {
                    matched = false;
                    err_detail = Some(format!(
                        "合流目标表 {}.{} 未启用区分源库/源表/数据源的系统元数据隔离列，无法执行逐表 Checksum 对账，请启用系统元数据列或改用 RowCount 对账",
                        pair.target_db, pair.target_table
                    ));
                }
                ReconcileMode::SampleRowDiff if pair.unisolated_fanin => {
                    matched = false;
                    err_detail = Some(format!(
                        "合流目标表 {}.{} 未启用区分源库/源表/数据源的系统元数据隔离列，无法执行逐表 SampleRowDiff 对账，请启用系统元数据列或改用 RowCount 对账",
                        pair.target_db, pair.target_table
                    ));
                }
                ReconcileMode::Checksum => {
                    let (src_schema_res, tgt_schema_res) = (
                        src_client
                            .introspect(&pair.source_db, &pair.source_table)
                            .await,
                        tgt_client
                            .introspect(&pair.target_db, &pair.target_table)
                            .await,
                    );
                    let (src_schema, tgt_schema) = match (src_schema_res, tgt_schema_res) {
                        (Ok(s), Ok(t)) => (Some(s), Some(t)),
                        (s_res, t_res) => {
                            matched = false;
                            err_detail = Some(format!(
                                "schema introspection failed: src={:?}, tgt={:?}",
                                s_res.err().map(|e| format!("{:#}", e)),
                                t_res.err().map(|e| format!("{:#}", e))
                            ));
                            (None, None)
                        }
                    };
                    if err_detail.is_none() {
                        let resolved = resolve_checksum_columns_from_schemas(
                            src_schema.as_ref(),
                            tgt_schema.as_ref(),
                            pair,
                        );
                        compared_columns = resolved.compared_names;
                        skipped_columns = resolved.skipped_names;
                        if !resolved.missing_on_target.is_empty() {
                            matched = false;
                            err_detail = Some(format!(
                                "target table missing source column(s): {}",
                                resolved.missing_on_target.join(", ")
                            ));
                        }
                        let use_md5 =
                            src_client.requires_md5_hash() || tgt_client.requires_md5_hash();
                        if !resolved.src_cols.is_empty()
                            && resolved.src_cols.len() == resolved.tgt_cols.len()
                        {
                            match (
                                compute_pk_checksum(
                                    src_client,
                                    &pair.source_db,
                                    &pair.source_table,
                                    &resolved.src_cols,
                                    validated_src_where.as_deref(),
                                    use_md5,
                                )
                                .await,
                                compute_pk_checksum(
                                    tgt_client,
                                    &pair.target_db,
                                    &pair.target_table,
                                    &resolved.tgt_cols,
                                    validated_tgt_where.as_deref(),
                                    use_md5,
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
                                        s_res.err().map(|e| format!("{:#}", e)),
                                        t_res.err().map(|e| format!("{:#}", e))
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
                }
                ReconcileMode::SampleRowDiff => {
                    let (src_schema_res, tgt_schema_res) = (
                        src_client
                            .introspect(&pair.source_db, &pair.source_table)
                            .await,
                        tgt_client
                            .introspect(&pair.target_db, &pair.target_table)
                            .await,
                    );
                    let (src_schema, tgt_schema) = match (src_schema_res, tgt_schema_res) {
                        (Ok(s), Ok(t)) => (Some(s), Some(t)),
                        (s_res, t_res) => {
                            matched = false;
                            err_detail = Some(format!(
                                "schema introspection failed: src={:?}, tgt={:?}",
                                s_res.err().map(|e| format!("{:#}", e)),
                                t_res.err().map(|e| format!("{:#}", e))
                            ));
                            (None, None)
                        }
                    };
                    if err_detail.is_none() {
                        let (src_pks, tgt_pks) = resolve_pk_columns_from_schemas(
                            src_schema.as_ref(),
                            tgt_schema.as_ref(),
                            pair,
                        );
                        if !src_pks.is_empty() {
                            resolved_pk_columns = src_pks.clone();
                        }
                        let resolved = resolve_checksum_columns_from_schemas(
                            src_schema.as_ref(),
                            tgt_schema.as_ref(),
                            pair,
                        );
                        compared_columns = resolved.compared_names;
                        skipped_columns = resolved.skipped_names;
                        if !resolved.missing_on_target.is_empty() {
                            matched = false;
                            err_detail = Some(format!(
                                "target table missing source column(s): {}",
                                resolved.missing_on_target.join(", ")
                            ));
                        }
                        let use_md5 =
                            src_client.requires_md5_hash() || tgt_client.requires_md5_hash();
                        if !src_pks.is_empty() && src_pks.len() == tgt_pks.len() {
                            match (
                                fetch_sample_row_digests(
                                    src_client,
                                    &pair.source_db,
                                    &pair.source_table,
                                    &src_pks,
                                    &resolved.src_cols,
                                    validated_src_where.as_deref(),
                                    500,
                                    use_md5,
                                )
                                .await,
                                fetch_sample_row_digests(
                                    tgt_client,
                                    &pair.target_db,
                                    &pair.target_table,
                                    &tgt_pks,
                                    &resolved.tgt_cols,
                                    validated_tgt_where.as_deref(),
                                    500,
                                    use_md5,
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
                                        if extra_target_keys.len() < 50 {
                                            extra_target_keys.push((*k).clone());
                                        }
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
                                        s_res.err().map(|e| format!("{:#}", e)),
                                        t_res.err().map(|e| format!("{:#}", e))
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
                ReconcileMode::SchemaDiff | ReconcileMode::IndexDiff => {}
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
                pk_columns: resolved_pk_columns,
                checksum_source,
                checksum_target,
                sample_diff_keys,
                extra_target_keys,
                schema_diffs: Vec::new(),
                index_diffs: Vec::new(),
                compared_columns,
                skipped_columns,
                error: err_detail,
            }
        }
        (src_r, tgt_r) => {
            let err_msg = format!(
                "src={:?}, tgt={:?}",
                src_r.err().map(|e| format!("{:#}", e)),
                tgt_r.err().map(|e| format!("{:#}", e))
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
                pk_columns: pair.primary_keys.clone(),
                checksum_source: None,
                checksum_target: None,
                sample_diff_keys: Vec::new(),
                extra_target_keys: Vec::new(),
                schema_diffs: Vec::new(),
                index_diffs: Vec::new(),
                compared_columns: Vec::new(),
                skipped_columns: Vec::new(),
                error: Some(err_msg),
            }
        }
    }
}

async fn reconcile_metadata_pair(
    src_client: &ReconcileClient,
    tgt_client: &ReconcileClient,
    pair: &ReconcileTablePair,
    mode: ReconcileMode,
) -> ReconcileTableResult {
    let mut schema_diffs = Vec::new();
    let mut index_diffs = Vec::new();
    let mut compared_columns = Vec::new();
    let mut resolved_pk_columns = pair.primary_keys.clone();
    let mut err_detail = None;

    match mode {
        ReconcileMode::SchemaDiff => {
            match (
                src_client.introspect(&pair.source_db, &pair.source_table).await,
                tgt_client.introspect(&pair.target_db, &pair.target_table).await,
            ) {
                (Ok(src_s), Ok(tgt_s)) => {
                    if !src_s.primary_keys.is_empty() {
                        resolved_pk_columns = src_s.primary_keys.clone();
                    }
                    let s_pks: Vec<String> = src_s
                        .primary_keys
                        .iter()
                        .filter(|k| !is_xsync_system_metadata_col(k))
                        .map(|k| k.to_ascii_lowercase())
                        .collect();
                    let t_pks: Vec<String> = tgt_s
                        .primary_keys
                        .iter()
                        .filter(|k| !is_xsync_system_metadata_col(k))
                        .map(|k| k.to_ascii_lowercase())
                        .collect();
                    if s_pks != t_pks {
                        schema_diffs.push(format!(
                            "主键不一致: 源({:?}) vs 目标({:?})",
                            src_s.primary_keys, tgt_s.primary_keys
                        ));
                    }
                    for sc in &src_s.columns {
                        compared_columns.push(sc.name.clone());
                        match tgt_s.column(&sc.name) {
                            None => schema_diffs.push(format!(
                                "目标表缺失列 `{}` ({})",
                                sc.name, sc.raw_column_type
                            )),
                            Some(tc) => {
                                let s_canon = to_canonical(src_client.engine(), sc);
                                let t_canon = to_canonical(tgt_client.engine(), tc);
                                if std::mem::discriminant(&s_canon) != std::mem::discriminant(&t_canon) {
                                    schema_diffs.push(format!(
                                        "列 `{}` 类型类别差异: 源 {} ({:?}) vs 目标 {} ({:?})",
                                        sc.name,
                                        sc.raw_column_type,
                                        s_canon,
                                        tc.raw_column_type,
                                        t_canon
                                    ));
                                }
                                if sc.nullable != tc.nullable {
                                    schema_diffs.push(format!(
                                        "列 `{}` 可空性差异: 源({}) vs 目标({})",
                                        sc.name,
                                        if sc.nullable { "NULL" } else { "NOT NULL" },
                                        if tc.nullable { "NULL" } else { "NOT NULL" }
                                    ));
                                }
                            }
                        }
                    }
                    for tc in &tgt_s.columns {
                        if !is_xsync_system_metadata_col(&tc.name)
                            && src_s.column(&tc.name).is_none()
                        {
                            schema_diffs.push(format!(
                                "目标表多余列 `{}` ({})",
                                tc.name, tc.raw_column_type
                            ));
                        }
                    }
                }
                (sr, tr) => {
                    err_detail = Some(format!(
                        "schema_diff introspect failed: src={:?}, tgt={:?}",
                        sr.err().map(|e| format!("{:#}", e)),
                        tr.err().map(|e| format!("{:#}", e))
                    ));
                }
            }
        }
        ReconcileMode::IndexDiff => {
            match (
                src_client
                    .list_indexes(&pair.source_db, &pair.source_table)
                    .await,
                tgt_client
                    .list_indexes(&pair.target_db, &pair.target_table)
                    .await,
            ) {
                (Ok(src_idxs), Ok(tgt_idxs)) => {
                    let norm_cols = |cols: &[String]| -> String {
                        cols.iter()
                            .map(|c| c.to_ascii_lowercase())
                            .collect::<Vec<_>>()
                            .join(",")
                    };
                    let mut src_by_sig: BTreeMap<(bool, String), String> = BTreeMap::new();
                    for idx in &src_idxs {
                        if !idx.primary {
                            src_by_sig.insert((idx.unique, norm_cols(&idx.columns)), idx.name.clone());
                        }
                    }
                    let mut tgt_by_sig: BTreeMap<(bool, String), String> = BTreeMap::new();
                    for idx in &tgt_idxs {
                        if !idx.primary {
                            tgt_by_sig.insert((idx.unique, norm_cols(&idx.columns)), idx.name.clone());
                        }
                    }
                    for ((uniq, cols), name) in &src_by_sig {
                        if !tgt_by_sig.contains_key(&(*uniq, cols.clone())) {
                            index_diffs.push(format!(
                                "目标表缺失{}索引 `{}` ({})",
                                if *uniq { "唯一" } else { "普通" },
                                name,
                                cols
                            ));
                        }
                    }
                    for ((uniq, cols), name) in &tgt_by_sig {
                        if !src_by_sig.contains_key(&(*uniq, cols.clone())) {
                            index_diffs.push(format!(
                                "目标表多余{}索引 `{}` ({})",
                                if *uniq { "唯一" } else { "普通" },
                                name,
                                cols
                            ));
                        }
                    }
                }
                (sr, tr) => {
                    err_detail = Some(format!(
                        "index_diff failed: src={:?}, tgt={:?}",
                        sr.err().map(|e| format!("{:#}", e)),
                        tr.err().map(|e| format!("{:#}", e))
                    ));
                }
            }
        }
        _ => {}
    }

    let diff_count = (schema_diffs.len() + index_diffs.len()) as i64;
    let matched = err_detail.is_none() && diff_count == 0;
    ReconcileTableResult {
        source_db: pair.source_db.clone(),
        source_table: pair.source_table.clone(),
        target_db: pair.target_db.clone(),
        target_table: pair.target_table.clone(),
        source_count: 0,
        target_count: 0,
        diff_count,
        matched,
        pk_columns: resolved_pk_columns,
        checksum_source: None,
        checksum_target: None,
        sample_diff_keys: Vec::new(),
        extra_target_keys: Vec::new(),
        schema_diffs,
        index_diffs,
        compared_columns,
        skipped_columns: Vec::new(),
        error: err_detail,
    }
}

struct ResolvedCompareCols {
    src_cols: Vec<(String, String)>,
    tgt_cols: Vec<(String, String)>,
    compared_names: Vec<String>,
    skipped_names: Vec<String>,
    missing_on_target: Vec<String>,
}

/// Unwraps ClickHouse `Nullable(...)` / `LowCardinality(...)` wrappers and strips trailing type
/// parameters (e.g. `Nullable(DateTime64(3))` -> `datetime64`, `Decimal(18, 2)` -> `decimal`).
fn unwrap_reconcile_column_type(data_type: &str, raw_column_type: &str) -> String {
    let dt_trim = data_type.trim();
    let raw_trim = raw_column_type.trim();
    let dt_low = dt_trim.to_ascii_lowercase();
    let mut cur = if !raw_trim.is_empty()
        && (dt_low == "nullable"
            || dt_low == "lowcardinality"
            || dt_low.starts_with("nullable(")
            || dt_low.starts_with("lowcardinality("))
    {
        raw_trim
    } else if !dt_trim.is_empty() {
        dt_trim
    } else {
        raw_trim
    };
    loop {
        let low = cur.to_ascii_lowercase();
        if let Some(rest) = low.strip_prefix("nullable(") {
            if cur.ends_with(')') && !rest.is_empty() {
                cur = cur[9..cur.len() - 1].trim();
                continue;
            }
        }
        if let Some(rest) = low.strip_prefix("lowcardinality(") {
            if cur.ends_with(')') && !rest.is_empty() {
                cur = cur[15..cur.len() - 1].trim();
                continue;
            }
        }
        break;
    }
    let base = cur.split('(').next().unwrap_or(cur).trim();
    base.to_ascii_lowercase()
}

fn is_checksum_comparable_type(data_type: &str) -> bool {
    let base = unwrap_reconcile_column_type(data_type, "");
    matches!(
        base.as_str(),
        "tinyint"
            | "smallint"
            | "mediumint"
            | "int"
            | "integer"
            | "bigint"
            | "largeint"
            | "bit"
            // PostgreSQL udt_name integers & floats & strings & timestamps
            | "int2"
            | "int4"
            | "int8"
            | "float4"
            | "float8"
            | "bpchar"
            | "timestamptz"
            | "timetz"
            | "timestamp without time zone"
            | "timestamp with time zone"
            | "character"
            | "character varying"
            | "double precision"
            | "real"
            // ClickHouse native scalar types
            | "int16"
            | "int32"
            | "int64"
            | "int128"
            | "uint8"
            | "uint16"
            | "uint32"
            | "uint64"
            | "float32"
            | "float64"
            | "datetime64"
            | "date32"
            | "fixedstring"
            | "decimal32"
            | "decimal64"
            | "decimal128"
            // Standard SQL / MySQL / Doris / SQL Server types
            | "varchar"
            | "nvarchar"
            | "nchar"
            | "char"
            | "string"
            | "text"
            | "tinytext"
            | "mediumtext"
            | "longtext"
            | "decimal"
            | "decimalv3"
            | "numeric"
            | "money"
            | "smallmoney"
            | "float"
            | "double"
            | "boolean"
            | "bool"
            | "date"
            | "datev2"
            | "datetime"
            | "datetimev2"
            | "datetime2"
            | "smalldatetime"
            | "timestamp"
    )
}

fn is_excluded_column(pair: &ReconcileTablePair, col_name: &str) -> bool {
    pair.excluded_columns
        .iter()
        .any(|ex| ex.eq_ignore_ascii_case(col_name))
}

fn mapped_target_col_name<'a>(pair: &'a ReconcileTablePair, src_col: &'a str) -> &'a str {
    pair.field_mappings
        .iter()
        .find(|fm| {
            fm.source_column
                .as_deref()
                .is_some_and(|s| s.eq_ignore_ascii_case(src_col))
        })
        .map(|fm| fm.target_column.as_str())
        .unwrap_or(src_col)
}

fn resolve_checksum_columns_from_schemas(
    src_schema_opt: Option<&TableSchema>,
    tgt_schema_opt: Option<&TableSchema>,
    pair: &ReconcileTablePair,
) -> ResolvedCompareCols {
    if let (Some(src_schema), Some(tgt_schema)) = (src_schema_opt, tgt_schema_opt) {
        let mut pairs: Vec<(String, String, String, String, String, String)> = Vec::new();
        let mut skipped: Vec<String> = Vec::new();
        let mut missing_on_target: Vec<String> = Vec::new();

        if !pair.field_mappings.is_empty() {
            for fm in &pair.field_mappings {
                let Some(src_col_name) = fm
                    .source_column
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                else {
                    continue;
                };
                if is_excluded_column(pair, src_col_name) {
                    skipped.push(format!("{}(excluded)", src_col_name));
                    continue;
                }
                if fm
                    .transform
                    .as_deref()
                    .map(str::trim)
                    .is_some_and(|t| !t.is_empty())
                {
                    skipped.push(format!("{}(transformed)", src_col_name));
                    continue;
                }
                let low = src_col_name.to_ascii_lowercase();
                if low.starts_with("__")
                    || low == "processing_time"
                    || low.starts_with("processing_time_")
                {
                    continue;
                }
                let Some(sc) = src_schema
                    .columns
                    .iter()
                    .find(|c| c.name.eq_ignore_ascii_case(src_col_name))
                else {
                    skipped.push(format!("{}(missing_on_source)", src_col_name));
                    continue;
                };
                let sc_dt = unwrap_reconcile_column_type(&sc.data_type, &sc.raw_column_type);
                if !is_checksum_comparable_type(&sc_dt) {
                    skipped.push(format!("{}({})", sc.name, sc.data_type));
                    continue;
                }
                if let Some(tc) = tgt_schema
                    .columns
                    .iter()
                    .find(|c| c.name.eq_ignore_ascii_case(&fm.target_column))
                {
                    let tc_dt = unwrap_reconcile_column_type(&tc.data_type, &tc.raw_column_type);
                    if is_checksum_comparable_type(&tc_dt) {
                        let label = if sc.name.eq_ignore_ascii_case(&tc.name) {
                            sc.name.clone()
                        } else {
                            format!("{}->{}", sc.name, tc.name)
                        };
                        pairs.push((low, sc.name.clone(), sc_dt, tc.name.clone(), tc_dt, label));
                    } else {
                        skipped.push(format!("{}({}->{})", sc.name, sc.data_type, tc.data_type));
                    }
                } else {
                    skipped.push(format!(
                        "{}->{}(missing_on_target)",
                        sc.name, fm.target_column
                    ));
                    missing_on_target.push(fm.target_column.clone());
                }
            }
        } else {
            for sc in &src_schema.columns {
                let low = sc.name.to_ascii_lowercase();
                if low.starts_with("__")
                    || low == "processing_time"
                    || low.starts_with("processing_time_")
                {
                    continue;
                }
                if is_excluded_column(pair, &sc.name) {
                    skipped.push(format!("{}(excluded)", sc.name));
                    continue;
                }
                let sc_dt = unwrap_reconcile_column_type(&sc.data_type, &sc.raw_column_type);
                if !is_checksum_comparable_type(&sc_dt) {
                    skipped.push(format!("{}({})", sc.name, sc.data_type));
                    continue;
                }
                if let Some(tc) = tgt_schema
                    .columns
                    .iter()
                    .find(|c| c.name.eq_ignore_ascii_case(&sc.name))
                {
                    let tc_dt = unwrap_reconcile_column_type(&tc.data_type, &tc.raw_column_type);
                    if is_checksum_comparable_type(&tc_dt) {
                        pairs.push((
                            low,
                            sc.name.clone(),
                            sc_dt,
                            tc.name.clone(),
                            tc_dt,
                            sc.name.clone(),
                        ));
                    } else {
                        skipped.push(format!("{}({}->{})", sc.name, sc.data_type, tc.data_type));
                    }
                } else {
                    skipped.push(format!("{}(missing_on_target)", sc.name));
                    missing_on_target.push(sc.name.clone());
                }
            }
        }
        pairs.sort_by(|a, b| a.0.cmp(&b.0));
        if !pairs.is_empty() {
            let compared_names = pairs.iter().map(|(_, _, _, _, _, lbl)| lbl.clone()).collect();
            let src_cols = pairs.iter().map(|(_, s, st, _, _, _)| (s.clone(), st.clone())).collect();
            let tgt_cols = pairs.iter().map(|(_, _, _, t, tt, _)| (t.clone(), tt.clone())).collect();
            return ResolvedCompareCols {
                src_cols,
                tgt_cols,
                compared_names,
                skipped_names: skipped,
                missing_on_target,
            };
        }
        // Match PK columns by name (case-insensitive, honoring field_mappings renames) instead of
        // blind positional zip so reordered or augmented target PKs never compare unrelated columns.
        if !src_schema.primary_keys.is_empty() {
            let mut src_cols = Vec::new();
            let mut tgt_cols = Vec::new();
            let mut compared_names = Vec::new();
            for spk in &src_schema.primary_keys {
                if is_excluded_column(pair, spk) {
                    continue;
                }
                let tgt_name = mapped_target_col_name(pair, spk);
                if let Some(tc) = tgt_schema
                    .columns
                    .iter()
                    .find(|c| c.name.eq_ignore_ascii_case(tgt_name))
                {
                    let sdt = src_schema
                        .columns
                        .iter()
                        .find(|c| c.name.eq_ignore_ascii_case(spk))
                        .map(|c| unwrap_reconcile_column_type(&c.data_type, &c.raw_column_type))
                        .unwrap_or_else(|| "varchar".to_string());
                    let tdt = unwrap_reconcile_column_type(&tc.data_type, &tc.raw_column_type);
                    src_cols.push((spk.clone(), sdt));
                    tgt_cols.push((tc.name.clone(), tdt));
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
    let lower = name.to_ascii_lowercase();
    matches!(
        lower.as_str(),
        "__src_ds_id__"
            | "__src_db__"
            | "__src_table__"
            | "__op_type__"
            | "__event_time__"
            | "__sync_time__"
            | "processing_time_wedata_di"
            | "_rustcdc_ingest_time"
            | "__doris_delete_sign__"
            | "__doris_sequence_col__"
    ) || lower.starts_with("processing_time_")
}

fn resolve_pk_columns_from_schemas(
    src_schema_opt: Option<&TableSchema>,
    tgt_schema_opt: Option<&TableSchema>,
    pair: &ReconcileTablePair,
) -> (Vec<String>, Vec<String>) {
    if let (Some(src_schema), Some(tgt_schema)) = (src_schema_opt, tgt_schema_opt) {
        let non_meta_pks: Vec<&String> = pair
            .primary_keys
            .iter()
            .filter(|pk| !is_xsync_system_metadata_col(pk))
            .collect();
        if !non_meta_pks.is_empty() {
            let mut src_matched = Vec::new();
            let mut tgt_matched = Vec::new();
            for pk in &non_meta_pks {
                let mapped_src = pair
                    .field_mappings
                    .iter()
                    .find(|fm| fm.target_column.eq_ignore_ascii_case(pk))
                    .and_then(|fm| fm.source_column.as_deref())
                    .unwrap_or(pk.as_str());
                let mapped_tgt = mapped_target_col_name(pair, mapped_src);
                if let (Some(sc), Some(tc)) = (
                    src_schema
                        .columns
                        .iter()
                        .find(|c| c.name.eq_ignore_ascii_case(mapped_src)),
                    tgt_schema
                        .columns
                        .iter()
                        .find(|c| c.name.eq_ignore_ascii_case(mapped_tgt)),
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
                let tgt_name = mapped_target_col_name(pair, spk);
                if let Some(tc) = tgt_schema
                    .columns
                    .iter()
                    .find(|c| c.name.eq_ignore_ascii_case(tgt_name))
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
    let cast_expr = match unwrap_reconcile_column_type(data_type, "").as_str() {
        "datetime" | "datetimev2" | "timestamp" => {
            format!("DATE_FORMAT(`{esc}`, '%Y-%m-%d %H:%i:%s')")
        }
        "float" | "double" | "float4" | "float8" | "float32" | "float64" | "real"
        | "double precision" => {
            format!("CAST(CAST(ROUND(`{esc}`, 6) AS DECIMAL(38, 6)) AS CHAR)")
        }
        "boolean" | "bool" => format!("CAST(IF(`{esc}`, 1, 0) AS CHAR)"),
        _ => format!("CAST(`{esc}` AS CHAR)"),
    };
    format!(
        "CASE WHEN `{esc}` IS NULL THEN '__XSYNC_NULL__' ELSE CONCAT(CHAR_LENGTH({cast_expr}), ':', {cast_expr}) END"
    )
}

fn normalized_col_expr_pg(col: &str, data_type: &str) -> String {
    let esc = col.replace('"', "\"\"");
    let cast_expr = match unwrap_reconcile_column_type(data_type, "").as_str() {
        "datetime" | "datetimev2" | "timestamp" | "timestamptz" | "timestamp without time zone"
        | "timestamp with time zone" => {
            format!("to_char(\"{esc}\", 'YYYY-MM-DD HH24:MI:SS')")
        }
        "float" | "double" | "real" | "double precision" | "float4" | "float8" => {
            format!("CAST(CAST(round(CAST(\"{esc}\" AS numeric), 6) AS numeric(38, 6)) AS text)")
        }
        "boolean" | "bool" => format!("CASE WHEN \"{esc}\" THEN '1' ELSE '0' END"),
        _ => format!("CAST(\"{esc}\" AS text)"),
    };
    format!(
        "CASE WHEN \"{esc}\" IS NULL THEN '__XSYNC_NULL__' ELSE char_length({cast_expr})::text || ':' || {cast_expr} END"
    )
}

fn normalized_col_expr_ch(col: &str, data_type: &str) -> String {
    let esc = col.replace('`', "``");
    let low = unwrap_reconcile_column_type(data_type, "");
    let cast_expr = if low.contains("datetime") || low.contains("timestamp") {
        format!("formatDateTime(`{esc}`, '%Y-%m-%d %H:%M:%S')")
    } else if low.contains("float") || low.contains("double") {
        format!("toString(toDecimal128(round(`{esc}`, 6), 6))")
    } else if low == "bool" || low == "boolean" {
        format!("if(`{esc}`, '1', '0')")
    } else {
        format!("toString(`{esc}`)")
    };
    format!(
        "if(isNull(`{esc}`), '__XSYNC_NULL__', concat(toString(lengthUTF8({cast_expr})), ':', {cast_expr}))"
    )
}

fn normalized_col_expr_mssql(col: &str, data_type: &str) -> String {
    let esc = col.replace(']', "]]");
    let cast_expr = match unwrap_reconcile_column_type(data_type, "").as_str() {
        "datetime" | "datetime2" | "smalldatetime" | "datetimev2" | "timestamp"
        | "timestamptz" => {
            format!("CONVERT(varchar(19), [{esc}], 120)")
        }
        "date" | "datev2" | "date32" => format!("CONVERT(varchar(10), [{esc}], 23)"),
        "float" | "double" | "real" | "float4" | "float8" | "float32" | "float64" => {
            format!("CAST(CAST(ROUND([{esc}], 6) AS DECIMAL(38, 6)) AS NVARCHAR(MAX))")
        }
        "bit" | "boolean" | "bool" => format!("CASE WHEN [{esc}] = 1 THEN N'1' ELSE N'0' END"),
        _ => format!("CAST([{esc}] AS NVARCHAR(MAX))"),
    };
    // Use DATALENGTH(NVARCHAR)/2 instead of LEN() because T-SQL LEN() strips trailing spaces.
    format!(
        "CASE WHEN [{esc}] IS NULL THEN N'__XSYNC_NULL__' ELSE CONCAT(CAST(DATALENGTH(CAST({cast_expr} AS NVARCHAR(MAX))) / 2 AS NVARCHAR(20)), N':', {cast_expr}) END"
    )
}

fn build_checksum_sql_dialect(
    dialect: ReconcileDialect,
    use_md5: bool,
    db: &str,
    tbl: &str,
    cols: &[(String, String)],
    where_clause: Option<&str>,
) -> String {
    match dialect {
        ReconcileDialect::Postgres | ReconcileDialect::AnsiSql => {
            let col_exprs: Vec<String> = cols
                .iter()
                .map(|(c, dt)| normalized_col_expr_pg(c, dt))
                .collect();
            let schema = if db.trim().is_empty() { "public" } else { db.trim() };
            let base = format!(
                "SELECT COALESCE(SUM((('x' || substr(md5(concat_ws('|', {})), 1, 8))::bit(32)::bigint) & 4294967295), 0)::text FROM \"{}\".\"{}\"",
                col_exprs.join(", "),
                schema.replace('"', "\"\""),
                tbl.replace('"', "\"\"")
            );
            match where_clause.map(str::trim).filter(|w| !w.is_empty()) {
                Some(w) => format!("{} WHERE ({})", base, w),
                None => base,
            }
        }
        ReconcileDialect::Clickhouse => {
            let col_exprs: Vec<String> = cols
                .iter()
                .map(|(c, dt)| normalized_col_expr_ch(c, dt))
                .collect();
            let eff_db = if db.trim().is_empty() { "default" } else { db.trim() };
            let base = format!(
                "SELECT toString(sum(toUInt64(reinterpretAsUInt32(reverse(substring(MD5(concatWithSeparator('|', {})), 1, 4)))))) FROM `{}`.`{}`",
                col_exprs.join(", "),
                eff_db.replace('`', "``"),
                tbl.replace('`', "``")
            );
            match where_clause.map(str::trim).filter(|w| !w.is_empty()) {
                Some(w) => format!("{} WHERE ({})", base, w),
                None => base,
            }
        }
        ReconcileDialect::Sqlserver => {
            let col_exprs: Vec<String> = cols
                .iter()
                .map(|(c, dt)| normalized_col_expr_mssql(c, dt))
                .collect();
            let schema = if db.trim().is_empty() { "dbo" } else { db.trim() };
            let base = format!(
                "SELECT CAST(COALESCE(SUM(CAST(CAST(SUBSTRING(HASHBYTES('MD5', CAST(CONCAT_WS('|', {}) AS VARCHAR(MAX))), 1, 4) AS BINARY(4)) AS BIGINT)), 0) AS VARCHAR(64)) FROM [{}].[{}]",
                col_exprs.join(", "),
                schema.replace(']', "]]"),
                tbl.replace(']', "]]")
            );
            match where_clause.map(str::trim).filter(|w| !w.is_empty()) {
                Some(w) => format!("{} WHERE ({})", base, w),
                None => base,
            }
        }
        ReconcileDialect::Mysql | ReconcileDialect::Doris => {
            let col_exprs: Vec<String> = cols
                .iter()
                .map(|(c, dt)| normalized_col_expr(c, dt))
                .collect();
            let agg_expr = if use_md5 {
                let int_type = if dialect == ReconcileDialect::Doris {
                    "BIGINT"
                } else {
                    "UNSIGNED"
                };
                format!(
                    "CAST(CONV(SUBSTR(MD5(CONCAT_WS('|', {})), 1, 8), 16, 10) AS {})",
                    col_exprs.join(", "),
                    int_type
                )
            } else {
                format!("CRC32(CONCAT_WS('|', {}))", col_exprs.join(", "))
            };
            let base = format!(
                "SELECT CAST(COALESCE(SUM({}), 0) AS CHAR) FROM `{}`.`{}`",
                agg_expr,
                db.replace('`', "``"),
                tbl.replace('`', "``")
            );
            match where_clause.map(str::trim).filter(|w| !w.is_empty()) {
                Some(w) => format!("{} WHERE ({})", base, w),
                None => base,
            }
        }
    }
}

#[cfg(test)]
fn build_checksum_sql(
    db: &str,
    tbl: &str,
    cols: &[(String, String)],
    where_clause: Option<&str>,
) -> String {
    build_checksum_sql_dialect(ReconcileDialect::Mysql, false, db, tbl, cols, where_clause)
}

#[allow(clippy::too_many_arguments)]
fn build_sample_row_digest_sql_dialect(
    dialect: ReconcileDialect,
    use_md5: bool,
    db: &str,
    tbl: &str,
    pks: &[String],
    compare_cols: &[(String, String)],
    where_clause: Option<&str>,
    limit: usize,
    descending: bool,
) -> String {
    let dir = if descending { "DESC" } else { "ASC" };
    match dialect {
        ReconcileDialect::Postgres | ReconcileDialect::AnsiSql => {
            let pk_exprs: Vec<String> = pks
                .iter()
                .map(|c| {
                    let esc = c.replace('"', "\"\"");
                    format!(
                        "CASE WHEN \"{esc}\" IS NULL THEN '__XSYNC_NULL__' ELSE char_length(CAST(\"{esc}\" AS text))::text || ':' || CAST(\"{esc}\" AS text) END"
                    )
                })
                .collect();
            let row_digest_expr = if compare_cols.is_empty() {
                "'0'".to_string()
            } else {
                let col_exprs: Vec<String> = compare_cols
                    .iter()
                    .map(|(c, dt)| normalized_col_expr_pg(c, dt))
                    .collect();
                format!("md5(concat_ws('|', {}))", col_exprs.join(", "))
            };
            let order_cols: Vec<String> = pks
                .iter()
                .map(|c| format!("\"{}\" {}", c.replace('"', "\"\""), dir))
                .collect();
            let schema = if db.trim().is_empty() { "public" } else { db.trim() };
            let mut sql = format!(
                "SELECT concat_ws('|', {}) || '@@' || {} FROM \"{}\".\"{}\"",
                pk_exprs.join(", "),
                row_digest_expr,
                schema.replace('"', "\"\""),
                tbl.replace('"', "\"\"")
            );
            if let Some(w) = where_clause.map(str::trim).filter(|w| !w.is_empty()) {
                sql.push_str(&format!(" WHERE ({})", w));
            }
            sql.push_str(&format!(" ORDER BY {} LIMIT {}", order_cols.join(", "), limit));
            sql
        }
        ReconcileDialect::Clickhouse => {
            let pk_exprs: Vec<String> = pks
                .iter()
                .map(|c| {
                    let esc = c.replace('`', "``");
                    format!(
                        "if(isNull(`{esc}`), '__XSYNC_NULL__', concat(toString(lengthUTF8(toString(`{esc}`))), ':', toString(`{esc}`)))"
                    )
                })
                .collect();
            let row_digest_expr = if compare_cols.is_empty() {
                "'0'".to_string()
            } else {
                let col_exprs: Vec<String> = compare_cols
                    .iter()
                    .map(|(c, dt)| normalized_col_expr_ch(c, dt))
                    .collect();
                format!("lower(hex(MD5(concatWithSeparator('|', {}))))", col_exprs.join(", "))
            };
            let order_cols: Vec<String> = pks
                .iter()
                .map(|c| format!("`{}` {}", c.replace('`', "``"), dir))
                .collect();
            let eff_db = if db.trim().is_empty() { "default" } else { db.trim() };
            let mut sql = format!(
                "SELECT concat(concatWithSeparator('|', {}), '@@', {}) FROM `{}`.`{}`",
                pk_exprs.join(", "),
                row_digest_expr,
                eff_db.replace('`', "``"),
                tbl.replace('`', "``")
            );
            if let Some(w) = where_clause.map(str::trim).filter(|w| !w.is_empty()) {
                sql.push_str(&format!(" WHERE ({})", w));
            }
            sql.push_str(&format!(" ORDER BY {} LIMIT {}", order_cols.join(", "), limit));
            sql
        }
        ReconcileDialect::Sqlserver => {
            let pk_exprs: Vec<String> = pks
                .iter()
                .map(|c| {
                    let esc = c.replace(']', "]]");
                    format!(
                        "CASE WHEN [{esc}] IS NULL THEN N'__XSYNC_NULL__' ELSE CONCAT(CAST(DATALENGTH(CAST([{esc}] AS NVARCHAR(MAX))) / 2 AS NVARCHAR(20)), N':', CAST([{esc}] AS NVARCHAR(MAX))) END"
                    )
                })
                .collect();
            let row_digest_expr = if compare_cols.is_empty() {
                "'0'".to_string()
            } else {
                let col_exprs: Vec<String> = compare_cols
                    .iter()
                    .map(|(c, dt)| normalized_col_expr_mssql(c, dt))
                    .collect();
                format!(
                    "LOWER(CONVERT(VARCHAR(32), HASHBYTES('MD5', CAST(CONCAT_WS('|', {}) AS VARCHAR(MAX))), 2))",
                    col_exprs.join(", ")
                )
            };
            let order_cols: Vec<String> = pks
                .iter()
                .map(|c| format!("[{}] {}", c.replace(']', "]]"), dir))
                .collect();
            let schema = if db.trim().is_empty() { "dbo" } else { db.trim() };
            let mut sql = format!(
                "SELECT TOP ({}) CONCAT(CONCAT_WS('|', {}), '@@', {}) FROM [{}].[{}]",
                limit,
                pk_exprs.join(", "),
                row_digest_expr,
                schema.replace(']', "]]"),
                tbl.replace(']', "]]")
            );
            if let Some(w) = where_clause.map(str::trim).filter(|w| !w.is_empty()) {
                sql.push_str(&format!(" WHERE ({})", w));
            }
            sql.push_str(&format!(" ORDER BY {}", order_cols.join(", ")));
            sql
        }
        ReconcileDialect::Mysql | ReconcileDialect::Doris => {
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
                if use_md5 {
                    format!("MD5(CONCAT_WS('|', {}))", col_exprs.join(", "))
                } else {
                    format!("CAST(CRC32(CONCAT_WS('|', {})) AS CHAR)", col_exprs.join(", "))
                }
            };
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
    }
}

#[cfg(test)]
fn build_sample_row_digest_sql(
    db: &str,
    tbl: &str,
    pks: &[String],
    compare_cols: &[(String, String)],
    where_clause: Option<&str>,
    limit: usize,
    descending: bool,
) -> String {
    build_sample_row_digest_sql_dialect(
        ReconcileDialect::Mysql,
        false,
        db,
        tbl,
        pks,
        compare_cols,
        where_clause,
        limit,
        descending,
    )
}

async fn compute_pk_checksum(
    client: &ReconcileClient,
    db: &str,
    tbl: &str,
    cols: &[(String, String)],
    where_clause: Option<&str>,
    use_md5: bool,
) -> Result<String> {
    let sql = build_checksum_sql_dialect(client.dialect(), use_md5, db, tbl, cols, where_clause);
    let val = client.query_scalar_string(&sql).await?;
    Ok(val.unwrap_or_else(|| "0".to_string()))
}

#[allow(clippy::too_many_arguments)]
async fn fetch_sample_row_digests(
    client: &ReconcileClient,
    db: &str,
    tbl: &str,
    pks: &[String],
    compare_cols: &[(String, String)],
    where_clause: Option<&str>,
    per_end_limit: usize,
    use_md5: bool,
) -> Result<BTreeMap<String, String>> {
    // Sample both head (oldest PKs) and tail (latest PKs), capturing PK -> row digest so
    // SampleRowDiff detects BOTH missing keys AND differing business column values (F-1).
    let head_sql = build_sample_row_digest_sql_dialect(
        client.dialect(),
        use_md5,
        db,
        tbl,
        pks,
        compare_cols,
        where_clause,
        per_end_limit,
        false,
    );
    let tail_sql = build_sample_row_digest_sql_dialect(
        client.dialect(),
        use_md5,
        db,
        tbl,
        pks,
        compare_cols,
        where_clause,
        per_end_limit,
        true,
    );
    let mut map = BTreeMap::new();
    for entry in client
        .query_string_column(&head_sql)
        .await?
        .into_iter()
        .chain(client.query_string_column(&tail_sql).await?)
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

/// Unwraps `src_only:` / `tgt_only:` / `val_diff:` tags and length-prefixed single keys (`3:101` -> `101`).
pub fn unwrap_reconcile_diff_key(raw: &str) -> (&str, String) {
    let (tag, body) = if let Some(rest) = raw.strip_prefix("src_only:") {
        ("src_only", rest)
    } else if let Some(rest) = raw.strip_prefix("tgt_only:") {
        ("tgt_only", rest)
    } else if let Some(rest) = raw.strip_prefix("val_diff:") {
        ("val_diff", rest)
    } else {
        ("raw", raw)
    };
    if let Some((len_str, val)) = body.split_once(':') {
        if let Ok(n) = len_str.parse::<usize>() {
            if val.chars().count() == n {
                return (tag, val.to_string());
            }
        }
    }
    (tag, body.to_string())
}

fn build_single_pk_filter(engine: EngineType, col: &str, key_val: &str) -> String {
    match engine {
        EngineType::Postgres | EngineType::Kingbase => {
            let escaped = key_val.replace('\'', "''");
            format!("\"{}\"::text = '{}'", col.replace('"', "\"\""), escaped)
        }
        EngineType::Clickhouse => {
            let escaped = key_val.replace('\\', "\\\\").replace('\'', "''");
            format!("toString(`{}`) = '{}'", col.replace('`', "``"), escaped)
        }
        EngineType::Snowflake => {
            let escaped = key_val.replace('\'', "''");
            format!(
                "CAST(\"{}\" AS VARCHAR) = '{}'",
                col.replace('"', "\"\""),
                escaped
            )
        }
        EngineType::Sqlserver => {
            let escaped = key_val.replace('\'', "''");
            format!(
                "CAST([{}] AS NVARCHAR(MAX)) = N'{}'",
                col.replace(']', "]]"),
                escaped
            )
        }
        EngineType::Rustsql => {
            let escaped = key_val.replace('\'', "''");
            format!(
                "CAST(\"{}\" AS TEXT) = '{}'",
                col.replace('"', "\"\""),
                escaped
            )
        }
        _ => {
            let escaped = key_val.replace('\\', "\\\\").replace('\'', "''");
            format!("CAST(`{}` AS CHAR) = '{}'", col.replace('`', "``"), escaped)
        }
    }
}

async fn fetch_single_row_by_pk(
    batch_src: &Arc<dyn rustcdc_connector_api::BatchSource>,
    res: &ResourceId,
    engine: EngineType,
    pk_col: &str,
    key_val: &str,
) -> Result<Option<rustcdc_protocol::RowRecord>> {
    let filter = build_single_pk_filter(engine, pk_col, key_val);
    let splits = batch_src.plan_splits(res, None, Some(&filter), 1).await?;
    let fetched = Arc::new(tokio::sync::Mutex::new(Vec::<rustcdc_protocol::RowRecord>::new()));
    let mut read_res = Ok(());
    for sp in &splits {
        let f_arc = fetched.clone();
        let mut cb: rustcdc_connector_api::BatchCallback<'_> = Box::new(move |rows| {
            let f_arc = f_arc.clone();
            Box::pin(async move {
                f_arc.lock().await.extend(rows);
                Ok(())
            })
        });
        if let Err(e) = batch_src.read_split(res, &[], sp, 10, &mut cb).await {
            read_res = Err(e);
            break;
        }
    }
    let _ = batch_src.finish_splits(&splits).await;
    read_res?;
    let first = fetched.lock().await.first().cloned();
    Ok(first)
}

/// Fetches live source & target rows for specific mismatched primary keys and produces a
/// structured 3-column (`column`, `source_value`, `target_value`, `diff_kind`) comparison.
#[allow(clippy::too_many_arguments)]
pub async fn inspect_reconcile_key_diff(
    source_ds: &DataSourceSpec,
    target_ds: &DataSourceSpec,
    source_db: &str,
    source_table: &str,
    target_db: &str,
    target_table: &str,
    pk_columns: &[String],
    diff_keys: &[String],
    adv: &EffectiveAdvancedParams,
) -> Result<Vec<ReconcileKeyDiffDetail>> {
    if pk_columns.len() != 1 {
        return Err(anyhow!(
            "字段级差异明细当前仅支持单主键表（当前主键列数={}）",
            pk_columns.len()
        ));
    }
    let reg = build_default_registry();
    let src_batch = reg
        .get(source_ds.engine_type)?
        .create_batch_source(source_ds, adv)?;
    let tgt_batch = reg
        .get(target_ds.engine_type)?
        .create_batch_source(target_ds, adv)?;
    let src_res = ResourceId::new(source_db, source_table);
    let tgt_res = ResourceId::new(target_db, target_table);
    let pk_col = &pk_columns[0];

    let mut out = Vec::new();
    for raw in diff_keys.iter().take(50) {
        let (_, clean_key) = unwrap_reconcile_diff_key(raw);
        let src_row = fetch_single_row_by_pk(
            &src_batch,
            &src_res,
            source_ds.engine_type,
            pk_col,
            &clean_key,
        )
        .await?;
        let tgt_row = fetch_single_row_by_pk(
            &tgt_batch,
            &tgt_res,
            target_ds.engine_type,
            pk_col,
            &clean_key,
        )
        .await?;

        let mut col_names: Vec<String> = Vec::new();
        if let Some(ref sr) = src_row {
            for c in &sr.columns {
                if !col_names.iter().any(|x| x.eq_ignore_ascii_case(c)) {
                    col_names.push(c.clone());
                }
            }
        }
        if let Some(ref tr) = tgt_row {
            for c in &tr.columns {
                if !is_xsync_system_metadata_col(c)
                    && !col_names.iter().any(|x| x.eq_ignore_ascii_case(c))
                {
                    col_names.push(c.clone());
                }
            }
        }

        let mut fields = Vec::with_capacity(col_names.len());
        let mut any_changed = false;
        for c in &col_names {
            let sv = src_row
                .as_ref()
                .and_then(|r| r.get(c))
                .and_then(|v| v.to_display_string());
            let tv = tgt_row
                .as_ref()
                .and_then(|r| r.get(c))
                .and_then(|v| v.to_display_string());
            let diff_kind = match (&src_row, &tgt_row) {
                (Some(_), None) => "missing_in_target",
                (None, Some(_)) => "extra_in_target",
                (Some(_), Some(_)) => {
                    if sv == tv {
                        "same"
                    } else {
                        any_changed = true;
                        "changed"
                    }
                }
                (None, None) => "same",
            };
            fields.push(ReconcileFieldDiffRow {
                column: c.clone(),
                source_value: sv,
                target_value: tv,
                diff_kind: diff_kind.to_string(),
            });
        }
        let status = match (&src_row, &tgt_row) {
            (Some(_), None) => "missing_in_target",
            (None, Some(_)) => "extra_in_target",
            (Some(_), Some(_)) if any_changed => "changed",
            _ => "matched",
        };
        out.push(ReconcileKeyDiffDetail {
            pk_key: clean_key,
            status: status.to_string(),
            fields,
        });
    }
    Ok(out)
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
    run_diff_repair_with_options(
        source_ds,
        target_ds,
        source_db,
        source_table,
        target_db,
        target_table,
        pk_columns,
        diff_keys,
        adv,
        true,
        500,
    )
    .await
}

/// Optional task transform context applied during diff repair so repaired rows respect
/// task field mappings, excluded columns, case strategy, row filter, and system metadata.
#[derive(Debug, Clone)]
pub struct DiffRepairTransformContext {
    pub source_ds_id: Option<i64>,
    pub case_strategy: rustcdc_protocol::CaseStrategy,
    pub excluded_columns: Vec<String>,
    pub field_mappings: Vec<rustcdc_protocol::FieldMappingItem>,
    pub system_metadata: rustcdc_protocol::SystemMetadataConfig,
    pub where_filter: Option<String>,
    pub timezone: String,
}

impl Default for DiffRepairTransformContext {
    fn default() -> Self {
        Self {
            source_ds_id: None,
            case_strategy: rustcdc_protocol::CaseStrategy::KeepSource,
            excluded_columns: Vec::new(),
            field_mappings: Vec::new(),
            system_metadata: rustcdc_protocol::SystemMetadataConfig::default(),
            where_filter: None,
            timezone: "Asia/Shanghai".to_string(),
        }
    }
}

fn transform_repaired_source_row(
    row: rustcdc_protocol::RowRecord,
    source_db: &str,
    source_table: &str,
    target_schema: Option<&TableSchema>,
    ctx: &DiffRepairTransformContext,
) -> Result<Option<rustcdc_protocol::RowRecord>> {
    if let Some(wf) = ctx.where_filter.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        let expr = crate::transform::RowFilterExpr::parse(wf)?;
        if !expr.eval(&row).unwrap_or(false) {
            return Ok(None);
        }
    }
    let pre_row = if ctx.excluded_columns.is_empty() {
        row
    } else {
        let mut cols = Vec::with_capacity(row.columns.len());
        let mut vals = Vec::with_capacity(row.values.len());
        for (c, v) in row.columns.into_iter().zip(row.values) {
            if !ctx
                .excluded_columns
                .iter()
                .any(|ex| ex.eq_ignore_ascii_case(&c))
            {
                cols.push(c);
                vals.push(v);
            }
        }
        rustcdc_protocol::RowRecord {
            columns: cols,
            values: vals,
        }
    };
    let eff_tz = if ctx.timezone.trim().is_empty() {
        "Asia/Shanghai"
    } else {
        ctx.timezone.trim()
    };
    let mapped = if !ctx.field_mappings.is_empty() {
        let filtered_mappings: Vec<_> = if ctx.excluded_columns.is_empty() {
            ctx.field_mappings.clone()
        } else {
            ctx.field_mappings
                .iter()
                .filter(|m| {
                    !m.source_column.as_deref().is_some_and(|sc| {
                        ctx.excluded_columns
                            .iter()
                            .any(|ex| ex.eq_ignore_ascii_case(sc))
                    })
                })
                .cloned()
                .collect()
        };
        crate::transform::apply_field_mappings_with_options_at_tz(
            &pre_row,
            &filtered_mappings,
            "",
            None,
            &std::collections::BTreeMap::new(),
            false,
            eff_tz,
        )?
    } else {
        pre_row
    };
    crate::transform::prepare_realtime_target_row_with_ds(
        &mapped,
        ctx.source_ds_id,
        source_db,
        source_table,
        rustcdc_protocol::DmlOp::Insert,
        chrono::Utc::now().timestamp_millis(),
        ctx.case_strategy,
        &[],
        target_schema,
        rustcdc_protocol::NotNullEnforcer::Default,
        &ctx.system_metadata,
        eff_tz,
    )
}

/// Builds the target `DELETE` row for reconcile diff repair, injecting required fan-in
/// system-metadata isolation keys (`__src_ds_id__` / `__src_db__` / `__src_table__`) so
/// reverse deletion on merged multi-source / sharded tables NEVER deletes sibling shards' rows.
pub(crate) fn build_reverse_delete_row(
    source_pk_col: &str,
    pk_value: &str,
    source_db: &str,
    source_table: &str,
    target_schema: Option<&TableSchema>,
    transform_ctx: Option<&DiffRepairTransformContext>,
) -> Result<rustcdc_protocol::RowRecord> {
    let del_pk_col = transform_ctx
        .map(|ctx| {
            let mapped_pk = ctx
                .field_mappings
                .iter()
                .find(|m| {
                    m.source_column
                        .as_deref()
                        .is_some_and(|sc| sc.eq_ignore_ascii_case(source_pk_col))
                })
                .map(|m| m.target_column.clone())
                .unwrap_or_else(|| source_pk_col.to_string());
            rustcdc_schema::apply_case(&mapped_pk, ctx.case_strategy)
        })
        .unwrap_or_else(|| source_pk_col.to_string());

    let mut columns = vec![del_pk_col];
    let mut values = vec![rustcdc_protocol::CellValue::String(pk_value.to_string())];

    let tgt_pk_has = |meta_col: &str| -> bool {
        target_schema.is_some_and(|ts| {
            ts.primary_keys
                .iter()
                .any(|k| k.eq_ignore_ascii_case(meta_col))
        })
    };
    let resolve_tgt_col = |meta_col: &str, cs: rustcdc_protocol::CaseStrategy| -> String {
        target_schema
            .and_then(|ts| {
                ts.columns
                    .iter()
                    .find(|c| c.name.eq_ignore_ascii_case(meta_col))
                    .map(|c| c.name.clone())
            })
            .unwrap_or_else(|| rustcdc_schema::apply_case(meta_col, cs))
    };

    let needs_ds = tgt_pk_has("__src_ds_id__")
        || transform_ctx.is_some_and(|c| {
            c.system_metadata.enabled && c.system_metadata.include_source_ds_id
        });
    let needs_db = tgt_pk_has("__src_db__")
        || transform_ctx.is_some_and(|c| {
            c.system_metadata.enabled && c.system_metadata.include_source_db
        });
    let needs_tbl = tgt_pk_has("__src_table__")
        || transform_ctx.is_some_and(|c| {
            c.system_metadata.enabled && c.system_metadata.include_source_table
        });

    let cs = transform_ctx
        .map(|c| c.case_strategy)
        .unwrap_or(rustcdc_protocol::CaseStrategy::KeepSource);

    if needs_ds {
        let Some(ds_id) = transform_ctx.and_then(|c| c.source_ds_id) else {
            return Err(anyhow!(
                "目标表主键含系统隔离列 __src_ds_id__ 但缺少源数据源 ID 上下文，拒绝反向删除以防误删其他分片数据"
            ));
        };
        columns.push(resolve_tgt_col("__src_ds_id__", cs));
        values.push(rustcdc_protocol::CellValue::Int(ds_id));
    }
    if needs_db {
        columns.push(resolve_tgt_col("__src_db__", cs));
        values.push(rustcdc_protocol::CellValue::String(source_db.to_string()));
    }
    if needs_tbl {
        columns.push(resolve_tgt_col("__src_table__", cs));
        values.push(rustcdc_protocol::CellValue::String(source_table.to_string()));
    }

    Ok(rustcdc_protocol::RowRecord { columns, values })
}

#[allow(clippy::too_many_arguments)]
pub async fn run_diff_repair_with_options(
    source_ds: &DataSourceSpec,
    target_ds: &DataSourceSpec,
    source_db: &str,
    source_table: &str,
    target_db: &str,
    target_table: &str,
    pk_columns: &[String],
    diff_keys: &[String],
    adv: &EffectiveAdvancedParams,
    allow_reverse_delete: bool,
    max_rows: usize,
) -> Result<DiffRepairOutcome> {
    run_diff_repair_with_context(
        source_ds,
        target_ds,
        source_db,
        source_table,
        target_db,
        target_table,
        pk_columns,
        diff_keys,
        adv,
        allow_reverse_delete,
        max_rows,
        None,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn run_diff_repair_with_context(
    source_ds: &DataSourceSpec,
    target_ds: &DataSourceSpec,
    source_db: &str,
    source_table: &str,
    target_db: &str,
    target_table: &str,
    pk_columns: &[String],
    diff_keys: &[String],
    adv: &EffectiveAdvancedParams,
    allow_reverse_delete: bool,
    max_rows: usize,
    transform_ctx: Option<&DiffRepairTransformContext>,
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
    let effective_limit = max_rows.clamp(1, 500);

    for raw_key in diff_keys.iter().take(effective_limit) {
        let (_, clean_key) = unwrap_reconcile_diff_key(raw_key);
        let filter = if single_pk {
            build_single_pk_filter(source_ds.engine_type, &pk_columns[0], &clean_key)
        } else {
            failed_keys.push(format!("{}(复合主键暂请使用单表重刷全量)", raw_key));
            continue;
        };

        let splits = match src_batch.plan_splits(&src_res, None, Some(&filter), 1).await {
            Ok(s) => s,
            Err(e) => {
                failed_keys.push(format!("{}: {}", clean_key, e));
                continue;
            }
        };
        let fetched = Arc::new(tokio::sync::Mutex::new(Vec::<rustcdc_protocol::RowRecord>::new()));
        let mut read_err: Option<anyhow::Error> = None;
        for sp in &splits {
            let f_arc = fetched.clone();
            let mut cb: rustcdc_connector_api::BatchCallback<'_> = Box::new(move |rows| {
                let f_arc = f_arc.clone();
                Box::pin(async move {
                    f_arc.lock().await.extend(rows);
                    Ok(())
                })
            });
            if let Err(e) = src_batch.read_split(&src_res, &[], sp, 100, &mut cb).await {
                read_err = Some(e);
                break;
            }
        }
        let _ = src_batch.finish_splits(&splits).await;
        if let Some(e) = read_err {
            // ENG-08: NEVER interpret a source read error as "row missing on source" -> DmlOp::Delete!
            failed_keys.push(format!("{}(read): {}", clean_key, e));
            continue;
        }

        let raw_rows = fetched.lock().await.clone();
        let rows = if let Some(ctx) = transform_ctx {
            let mut transformed = Vec::with_capacity(raw_rows.len());
            let mut tf_err: Option<anyhow::Error> = None;
            for r in raw_rows {
                match transform_repaired_source_row(
                    r,
                    source_db,
                    source_table,
                    tgt_schema.as_ref(),
                    ctx,
                ) {
                    Ok(Some(tr)) => transformed.push(tr),
                    Ok(None) => {}
                    Err(e) => {
                        tf_err = Some(e);
                        break;
                    }
                }
            }
            if let Some(e) = tf_err {
                failed_keys.push(format!("{}(transform): {}", clean_key, e));
                continue;
            }
            transformed
        } else {
            raw_rows
        };

        if rows.is_empty() {
            if !allow_reverse_delete {
                failed_keys.push(format!(
                    "{}(目标多余行：未授权反向删除，已跳过)",
                    clean_key
                ));
                continue;
            }
            // Row no longer exists on source (or filtered out) -> delete from target,
            // preserving fan-in system metadata isolation keys so other shards are never deleted.
            let del_row = match build_reverse_delete_row(
                &pk_columns[0],
                &clean_key,
                source_db,
                source_table,
                tgt_schema.as_ref(),
                transform_ctx,
            ) {
                Ok(r) => r,
                Err(e) => {
                    failed_keys.push(format!("{}(delete-guard): {}", clean_key, e));
                    continue;
                }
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
                Err(e) => failed_keys.push(format!("{}(delete): {}", clean_key, e)),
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
                Err(e) => failed_keys.push(format!("{}(upsert): {}", clean_key, e)),
            }
        }
    }

    Ok(DiffRepairOutcome {
        source_db: source_db.into(),
        source_table: source_table.into(),
        target_db: target_db.into(),
        target_table: target_table.into(),
        requested_keys: diff_keys.len().min(effective_limit),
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

    #[test]
    fn postgres_and_clickhouse_checksum_and_sample_digest_sql_use_cross_engine_md5() {
        let cols = vec![
            ("id".to_string(), "bigint".to_string()),
            ("created_at".to_string(), "timestamp".to_string()),
            ("active".to_string(), "boolean".to_string()),
        ];
        let pg_ck = build_checksum_sql_dialect(
            ReconcileDialect::Postgres,
            true,
            "public",
            "orders",
            &cols,
            Some("id > 0"),
        );
        assert!(pg_ck.contains("md5(concat_ws('|'"));
        assert!(pg_ck.contains("to_char(\"created_at\", 'YYYY-MM-DD HH24:MI:SS')"));
        assert!(pg_ck.contains("FROM \"public\".\"orders\" WHERE (id > 0)"));

        let ch_ck = build_checksum_sql_dialect(
            ReconcileDialect::Clickhouse,
            true,
            "dwd",
            "orders",
            &cols,
            None,
        );
        assert!(ch_ck.contains("MD5(concatWithSeparator('|'"));
        assert!(ch_ck.contains("formatDateTime(`created_at`, '%Y-%m-%d %H:%M:%S')"));
        assert!(ch_ck.contains("FROM `dwd`.`orders`"));

        let my_ck = build_checksum_sql_dialect(
            ReconcileDialect::Mysql,
            true,
            "ods",
            "orders",
            &cols,
            None,
        );
        assert!(my_ck.contains("CAST(CONV(SUBSTR(MD5(CONCAT_WS('|'"));
        assert!(my_ck.contains("AS UNSIGNED)"));

        let doris_ck = build_checksum_sql_dialect(
            ReconcileDialect::Doris,
            true,
            "ods",
            "orders",
            &cols,
            None,
        );
        assert!(doris_ck.contains("AS BIGINT)"));

        let pg_sample = build_sample_row_digest_sql_dialect(
            ReconcileDialect::Postgres,
            true,
            "public",
            "orders",
            &["id".into()],
            &cols,
            None,
            100,
            true,
        );
        assert!(pg_sample.contains("|| '@@' || md5("));
        assert!(pg_sample.contains("ORDER BY \"id\" DESC LIMIT 100"));

        let ch_sample = build_sample_row_digest_sql_dialect(
            ReconcileDialect::Clickhouse,
            true,
            "dwd",
            "orders",
            &["id".into()],
            &cols,
            None,
            100,
            false,
        );
        assert!(ch_sample.contains("lower(hex(MD5(concatWithSeparator('|'"));
        assert!(ch_sample.contains("ORDER BY `id` ASC LIMIT 100"));
    }

    #[test]
    fn eng_08_and_eng_14_reconcile_sqlserver_types_escaping_and_ast_where() {
        // ENG-08: backslash escaped before quote for MySQL/Doris/ClickHouse
        assert_eq!(
            build_single_pk_filter(EngineType::Mysql, "k", "a\\b'c"),
            "CAST(`k` AS CHAR) = 'a\\\\b''c'"
        );
        assert_eq!(
            build_single_pk_filter(EngineType::Clickhouse, "k", "a\\b'c"),
            "toString(`k`) = 'a\\\\b''c'"
        );
        assert_eq!(
            build_single_pk_filter(EngineType::Postgres, "k", "a\\b'c"),
            "\"k\"::text = 'a\\b''c'"
        );

        // ENG-14: ClickHouse Nullable/LowCardinality unwrapping + PG udt_names + CH scalar types
        assert_eq!(
            unwrap_reconcile_column_type("Nullable", "Nullable(DateTime64(3))"),
            "datetime64"
        );
        assert_eq!(
            unwrap_reconcile_column_type("LowCardinality(Nullable(String))", ""),
            "string"
        );
        for dt in [
            "int2",
            "int4",
            "int8",
            "float4",
            "float8",
            "bpchar",
            "timestamptz",
            "timetz",
            "int16",
            "int32",
            "int64",
            "int128",
            "uint8",
            "uint16",
            "uint32",
            "uint64",
            "float32",
            "float64",
            "datetime64",
            "date32",
            "Nullable(Float64)",
        ] {
            assert!(
                is_checksum_comparable_type(dt),
                "type '{}' must be checksum comparable",
                dt
            );
        }

        // ENG-14: SQL Server T-SQL dialect for checksum & sample row digest
        let cols = vec![
            ("id".to_string(), "bigint".to_string()),
            ("created_at".to_string(), "datetime2".to_string()),
            ("score".to_string(), "float".to_string()),
        ];
        let ms_ck = build_checksum_sql_dialect(
            ReconcileDialect::Sqlserver,
            true,
            "dbo",
            "orders",
            &cols,
            Some("id > 0"),
        );
        assert!(ms_ck.contains("HASHBYTES('MD5'"));
        assert!(ms_ck.contains("CONVERT(varchar(19), [created_at], 120)"));
        assert!(ms_ck.contains("CAST(ROUND([score], 6) AS DECIMAL(38, 6))"));
        assert!(ms_ck.contains("DATALENGTH("));
        assert!(ms_ck.contains("FROM [dbo].[orders] WHERE (id > 0)"));

        let ms_sample = build_sample_row_digest_sql_dialect(
            ReconcileDialect::Sqlserver,
            true,
            "",
            "orders",
            &["id".into()],
            &cols,
            None,
            50,
            true,
        );
        assert!(ms_sample.starts_with("SELECT TOP (50) "));
        assert!(ms_sample.contains("FROM [dbo].[orders] ORDER BY [id] DESC"));

        // ENG-14: Aligned float formatting across PG/MySQL/CH
        assert!(normalized_col_expr("f", "float").contains("DECIMAL(38, 6)"));
        assert!(normalized_col_expr_pg("f", "float8").contains("numeric(38, 6)"));
        assert!(normalized_col_expr_ch("f", "Nullable(Float64)").contains("toDecimal128(round(`f`, 6), 6)"));

        // ENG-14: AST-hardened WHERE validation
        assert!(validate_reconcile_where_clause(
            Some("status = 'ok' AND id > 10"),
            "源端",
            ReconcileDialect::Mysql
        )
        .is_ok());
        assert!(validate_reconcile_where_clause(
            Some("1=1) UNION SELECT 1 FROM users WHERE (1=1"),
            "源端",
            ReconcileDialect::Mysql
        )
        .is_err());
        assert!(validate_reconcile_where_clause(
            Some("1=1) FOR UPDATE --"),
            "源端",
            ReconcileDialect::Postgres
        )
        .is_err());
        assert!(validate_reconcile_where_clause(
            Some("1=1) FOR UPDATE"),
            "源端",
            ReconcileDialect::Mysql
        )
        .is_err());

        // HIGH-SEC-1g: block nested Function/HAVING/ORDER BY/LIMIT/#-comment and paren-escape bypasses
        for bypass in [
            "1=1) AND COALESCE((SELECT 1 FROM t FOR UPDATE), 1) = (1",
            "1=1) HAVING EXISTS(SELECT 1 FROM t FOR UPDATE) #",
            "1=1) GROUP BY 1 HAVING (1=1",
            "1=1) ORDER BY 1 #",
            "1=1) LIMIT 1 #",
        ] {
            assert!(
                validate_reconcile_where_clause(Some(bypass), "源端", ReconcileDialect::Mysql)
                    .is_err(),
                "reconcile WHERE guard failed to block bypass: {}",
                bypass
            );
        }
        // Legitimate '#' inside single-quoted string literal MUST still be accepted
        assert!(validate_reconcile_where_clause(
            Some("tag = '#vip' AND status = 'ok'"),
            "源端",
            ReconcileDialect::Mysql
        )
        .is_ok());

        // HIGH-COR-3b: extended system metadata cols & diff repair transform context
        for col in [
            "processing_time_wedata_di",
            "processing_time_custom",
            "_rustcdc_ingest_time",
            "__doris_delete_sign__",
        ] {
            assert!(is_xsync_system_metadata_col(col), "expected system meta col: {}", col);
        }
        assert!(!is_xsync_system_metadata_col("order_id"));

        let ctx = DiffRepairTransformContext {
            source_ds_id: Some(7),
            case_strategy: rustcdc_protocol::CaseStrategy::Lower,
            excluded_columns: vec!["secret".into()],
            field_mappings: serde_json::from_value(serde_json::json!([
                { "source_column": "OrderId", "target_column": "order_id" },
                { "source_column": "Secret", "target_column": "secret_out" }
            ]))
            .unwrap(),
            system_metadata: rustcdc_protocol::SystemMetadataConfig::default(),
            where_filter: Some("OrderId > 10".into()),
            timezone: "UTC".into(),
        };
        let row_skip = rustcdc_protocol::RowRecord {
            columns: vec!["OrderId".into(), "Secret".into()],
            values: vec![
                rustcdc_protocol::CellValue::Int(5),
                rustcdc_protocol::CellValue::String("x".into()),
            ],
        };
        assert!(transform_repaired_source_row(row_skip, "app", "orders", None, &ctx)
            .unwrap()
            .is_none());
        let row_keep = rustcdc_protocol::RowRecord {
            columns: vec!["OrderId".into(), "Secret".into()],
            values: vec![
                rustcdc_protocol::CellValue::Int(42),
                rustcdc_protocol::CellValue::String("x".into()),
            ],
        };
        let out = transform_repaired_source_row(row_keep, "app", "orders", None, &ctx)
            .unwrap()
            .unwrap();
        assert_eq!(out.columns, vec!["order_id"]);
    }

    #[test]
    fn validate_reconcile_where_clause_uses_dialect_specific_tokenizer() {
        // PostgreSQL JSONB #>> operator and backslash-terminated literal must succeed
        assert!(validate_reconcile_where_clause(
            Some("payload #>> '{status}' = 'paid'"),
            "源端",
            ReconcileDialect::Postgres
        )
        .is_ok());
        assert!(validate_reconcile_where_clause(
            Some(r"dir = 'C:\'"),
            "源端",
            ReconcileDialect::Postgres
        )
        .is_ok());
        assert!(validate_reconcile_where_clause(
            Some(r"dir = 'C:\'"),
            "源端",
            ReconcileDialect::Sqlserver
        )
        .is_ok());
        // MySQL `#` comment must still be rejected
        assert!(validate_reconcile_where_clause(
            Some("id > 0 # trailing comment"),
            "源端",
            ReconcileDialect::Mysql
        )
        .is_err());
        // DIV panic guard, system variable guard, and MySQL backslash-escape/double-quote guards
        for bad in [
            "1 DIV",
            "1 DIV )",
            "@@version = '8.0'",
            "@user_var = 1",
            r"status = 'abc\' OR 1=1'",
            r#"status = "abc""#,
        ] {
            assert!(
                validate_reconcile_where_clause(Some(bad), "源端", ReconcileDialect::Mysql)
                    .is_err(),
                "unsafe MySQL predicate must be rejected without panic: {}",
                bad
            );
        }
        for pg_bad in ["1 DIV", "@@version = '16'", "`status` = 1", "name = $$secret$$"] {
            assert!(
                validate_reconcile_where_clause(Some(pg_bad), "目标端", ReconcileDialect::Postgres)
                    .is_err(),
                "unsafe Postgres predicate must be rejected: {}",
                pg_bad
            );
        }
        // Subquery blind-injection in reconcile WHERE clause must be rejected (including Trim/Position/Substring/ArraySubquery)
        for subq in [
            "EXISTS (SELECT 1 FROM mysql.user)",
            "id IN (SELECT id FROM secret_table)",
            "id = (SELECT MAX(id) FROM secret_table)",
            "TRIM((SELECT user FROM mysql.user LIMIT 1)) = 'root'",
            "POSITION('a' IN (SELECT user FROM mysql.user LIMIT 1)) > 0",
            "SUBSTRING(col FROM (SELECT 1 FROM mysql.user LIMIT 1)) = 'x'",
        ] {
            assert!(
                validate_reconcile_where_clause(Some(subq), "目标端", ReconcileDialect::Mysql)
                    .is_err(),
                "subquery in reconcile WHERE clause must be rejected: {}",
                subq
            );
        }
        assert!(
            validate_reconcile_where_clause(
                Some("id = ANY(ARRAY(SELECT id FROM secret))"),
                "目标端",
                ReconcileDialect::Postgres
            )
            .is_err(),
            "Postgres ArraySubquery must be rejected"
        );
        assert!(
            validate_reconcile_where_clause(
                Some("id = ANY(ARRAY(TABLE secret))"),
                "目标端",
                ReconcileDialect::Postgres
            )
            .is_err(),
            "Postgres TABLE shorthand subquery must be rejected"
        );
        // Legitimate ANSI/Postgres TIMESTAMP WITH TIME ZONE predicates must NOT be falsely rejected
        assert!(
            validate_reconcile_where_clause(
                Some("updated_at >= TIMESTAMP WITH TIME ZONE '2026-01-01 00:00:00+00'"),
                "源端",
                ReconcileDialect::Postgres
            )
            .is_ok(),
            "TIMESTAMP WITH TIME ZONE literal must be allowed"
        );
        assert!(
            validate_reconcile_where_clause(
                Some("CAST(updated_at AS TIMESTAMP(6) WITH TIME ZONE) >= TIMESTAMP WITH TIME ZONE '2026-01-01 00:00:00+00'"),
                "源端",
                ReconcileDialect::Postgres
            )
            .is_ok(),
            "CAST(... AS TIMESTAMP(6) WITH TIME ZONE) must be allowed"
        );
        assert!(
            validate_reconcile_where_clause(
                Some("id IN (WITH cte AS (SELECT 1) SELECT * FROM cte)"),
                "目标端",
                ReconcileDialect::Postgres
            )
            .is_err(),
            "CTE subquery in reconcile WHERE clause must be rejected"
        );
        // Quoted column named `select` or literal `'SELECT'` remain allowed
        assert!(validate_reconcile_where_clause(
            Some("`select` = 'SELECT'"),
            "源端",
            ReconcileDialect::Mysql
        )
        .is_ok());
        // AnsiSql dialect (RustSQL / Snowflake) accepts double-quoted isolation predicates
        assert!(validate_reconcile_where_clause(
            Some(r#""__src_ds_id__" = 1 AND "__src_db__" = 'shop_0'"#),
            "目标端",
            ReconcileDialect::AnsiSql,
        )
        .is_ok());

        // Reverse delete on merged fan-in target MUST include system metadata isolation keys
        let merged_schema = TableSchema {
            database: "ods".into(),
            table: "orders_all".into(),
            columns: vec![
                rustcdc_schema::ColumnSchema::from_raw_type("__src_ds_id__", "bigint"),
                rustcdc_schema::ColumnSchema::from_raw_type("__src_db__", "varchar(64)"),
                rustcdc_schema::ColumnSchema::from_raw_type("id", "bigint"),
            ],
            primary_keys: vec!["__src_ds_id__".into(), "__src_db__".into(), "id".into()],
            unique_keys: vec![],
            comment: None,
            table_model: None,
        };
        let ctx = DiffRepairTransformContext {
            source_ds_id: Some(7),
            case_strategy: rustcdc_protocol::CaseStrategy::KeepSource,
            excluded_columns: vec![],
            field_mappings: vec![],
            where_filter: None,
            system_metadata: rustcdc_protocol::SystemMetadataConfig {
                enabled: true,
                include_source_ds_id: true,
                include_source_db: true,
                include_source_table: false,
                ..Default::default()
            },
            timezone: "Asia/Shanghai".into(),
        };
        let del = build_reverse_delete_row(
            "id",
            "42",
            "shop_0",
            "orders",
            Some(&merged_schema),
            Some(&ctx),
        )
        .unwrap();
        assert_eq!(del.columns, vec!["id", "__src_ds_id__", "__src_db__"]);
        assert_eq!(
            del.values,
            vec![
                rustcdc_protocol::CellValue::String("42".into()),
                rustcdc_protocol::CellValue::Int(7),
                rustcdc_protocol::CellValue::String("shop_0".into()),
            ]
        );
        // Without source_ds_id context on a merged PK table, reverse delete MUST fail fast
        assert!(
            build_reverse_delete_row("id", "42", "shop_0", "orders", Some(&merged_schema), None)
                .is_err()
        );
    }

    #[test]
    fn review2_unisolated_fanin_row_count_aggregates_sum_across_shards() {
        let mut results = vec![
            ReconcileTableResult {
                source_db: "shop_0".into(),
                source_table: "orders_0".into(),
                target_db: "ods".into(),
                target_table: "orders".into(),
                source_count: 500,
                target_count: 1200,
                diff_count: -700,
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
                error: None,
            },
            ReconcileTableResult {
                source_db: "shop_1".into(),
                source_table: "orders_1".into(),
                target_db: "ods".into(),
                target_table: "orders".into(),
                source_count: 700,
                target_count: 1200,
                diff_count: -500,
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
                error: None,
            },
        ];
        let (matched, diff) = finalize_unisolated_fanin_row_counts(
            &mut results,
            &[true, true],
            &[None, None],
            &[ReconcileMode::RowCount, ReconcileMode::RowCount],
        );
        assert_eq!((matched, diff), (2, 0));
        assert!(results[0].matched && results[1].matched);
        assert_eq!(results[0].diff_count, 0);
        assert_eq!(results[1].diff_count, 0);

        // Distinct target_where_clause slices must NOT be merged into the same fan-in group
        let mut partial = results.clone();
        partial[0].target_count = 500;
        partial[0].diff_count = 0;
        partial[0].matched = true;
        partial[1].target_count = 700;
        partial[1].diff_count = 0;
        partial[1].matched = true;
        let (pm, pd) = finalize_unisolated_fanin_row_counts(
            &mut partial,
            &[true, true],
            &[
                Some("`__src_db__` = 'shop_0'".into()),
                Some("`__src_db__` = 'shop_1'".into()),
            ],
            &[ReconcileMode::RowCount, ReconcileMode::RowCount],
        );
        assert_eq!((pm, pd), (2, 0));
        assert_eq!(partial[0].diff_count, 0);
        assert_eq!(partial[1].diff_count, 0);
    }
}
