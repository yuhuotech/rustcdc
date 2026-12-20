//! Safe AST-validated read-only Custom SQL (DQL) source helpers for both offline batch
//! extraction and realtime DQL-on-CDC driving-table hydration.
//!
//! Always wraps user SQL inside a subquery `SELECT * FROM (<user_sql>) _rcdc_q` so `GROUP BY`,
//! `ORDER BY`, `UNION`, CTEs, and joined columns with overlapping names never break.

use anyhow::{anyhow, Result};
use rustcdc_protocol::EngineType;
use sqlparser::ast::{
    Expr, FunctionArg, FunctionArgExpr, FunctionArgumentList, FunctionArguments, GroupByExpr,
    JoinConstraint, JoinOperator, Query, SelectItem, SetExpr, Statement, Subscript, TableFactor,
    TableWithJoins, WindowType,
};
use sqlparser::dialect::{GenericDialect, MsSqlDialect, MySqlDialect, PostgreSqlDialect};
use sqlparser::parser::Parser;

fn validate_readonly_function_arg(arg: &FunctionArg) -> Result<()> {
    let expr = match arg {
        FunctionArg::Named { arg, .. } | FunctionArg::Unnamed(arg) => arg,
    };
    if let FunctionArgExpr::Expr(e) = expr {
        validate_readonly_expr(e)?;
    }
    Ok(())
}

fn validate_readonly_function_arg_list(list: &FunctionArgumentList) -> Result<()> {
    for arg in &list.args {
        validate_readonly_function_arg(arg)?;
    }
    for clause in &list.clauses {
        if let sqlparser::ast::FunctionArgumentClause::OrderBy(obs) = clause {
            for ob in obs {
                validate_readonly_expr(&ob.expr)?;
            }
        }
    }
    Ok(())
}

pub(crate) fn validate_readonly_expr(expr: &Expr) -> Result<()> {
    match expr {
        Expr::Subquery(q) | Expr::Exists { subquery: q, .. } => validate_readonly_query(q),
        Expr::InSubquery { expr, subquery, .. } => {
            validate_readonly_expr(expr)?;
            validate_readonly_query(subquery)
        }
        Expr::BinaryOp { left, right, .. }
        | Expr::AnyOp { left, right, .. }
        | Expr::AllOp { left, right, .. }
        | Expr::IsDistinctFrom(left, right)
        | Expr::IsNotDistinctFrom(left, right) => {
            validate_readonly_expr(left)?;
            validate_readonly_expr(right)
        }
        Expr::Like { expr, pattern, .. }
        | Expr::ILike { expr, pattern, .. }
        | Expr::SimilarTo { expr, pattern, .. }
        | Expr::RLike { expr, pattern, .. } => {
            validate_readonly_expr(expr)?;
            validate_readonly_expr(pattern)
        }
        Expr::UnaryOp { expr: inner, .. }
        | Expr::Nested(inner)
        | Expr::IsNull(inner)
        | Expr::IsNotNull(inner)
        | Expr::IsTrue(inner)
        | Expr::IsNotTrue(inner)
        | Expr::IsFalse(inner)
        | Expr::IsNotFalse(inner)
        | Expr::IsUnknown(inner)
        | Expr::IsNotUnknown(inner)
        | Expr::Cast { expr: inner, .. }
        | Expr::Extract { expr: inner, .. }
        | Expr::Ceil { expr: inner, .. }
        | Expr::Floor { expr: inner, .. }
        | Expr::Collate { expr: inner, .. }
        | Expr::CompositeAccess { expr: inner, .. } => validate_readonly_expr(inner),
        Expr::AtTimeZone {
            timestamp,
            time_zone,
        } => {
            validate_readonly_expr(timestamp)?;
            validate_readonly_expr(time_zone)
        }
        Expr::Position { expr, r#in } => {
            validate_readonly_expr(expr)?;
            validate_readonly_expr(r#in)
        }
        Expr::Substring {
            expr,
            substring_from,
            substring_for,
            ..
        } => {
            validate_readonly_expr(expr)?;
            if let Some(f) = substring_from {
                validate_readonly_expr(f)?;
            }
            if let Some(len) = substring_for {
                validate_readonly_expr(len)?;
            }
            Ok(())
        }
        Expr::Trim {
            expr,
            trim_what,
            trim_characters,
            ..
        } => {
            validate_readonly_expr(expr)?;
            if let Some(w) = trim_what {
                validate_readonly_expr(w)?;
            }
            if let Some(chars) = trim_characters {
                for c in chars {
                    validate_readonly_expr(c)?;
                }
            }
            Ok(())
        }
        Expr::Overlay {
            expr,
            overlay_what,
            overlay_from,
            overlay_for,
        } => {
            validate_readonly_expr(expr)?;
            validate_readonly_expr(overlay_what)?;
            validate_readonly_expr(overlay_from)?;
            if let Some(f) = overlay_for {
                validate_readonly_expr(f)?;
            }
            Ok(())
        }
        Expr::Convert {
            expr, styles, ..
        } => {
            validate_readonly_expr(expr)?;
            for s in styles {
                validate_readonly_expr(s)?;
            }
            Ok(())
        }
        Expr::Between {
            expr: inner,
            low,
            high,
            ..
        } => {
            validate_readonly_expr(inner)?;
            validate_readonly_expr(low)?;
            validate_readonly_expr(high)
        }
        Expr::InList { expr: inner, list, .. } => {
            validate_readonly_expr(inner)?;
            for item in list {
                validate_readonly_expr(item)?;
            }
            Ok(())
        }
        Expr::InUnnest {
            expr, array_expr, ..
        } => {
            validate_readonly_expr(expr)?;
            validate_readonly_expr(array_expr)
        }
        Expr::Case {
            operand,
            conditions,
            results,
            else_result,
        } => {
            if let Some(op) = operand {
                validate_readonly_expr(op)?;
            }
            for c in conditions {
                validate_readonly_expr(c)?;
            }
            for r in results {
                validate_readonly_expr(r)?;
            }
            if let Some(el) = else_result {
                validate_readonly_expr(el)?;
            }
            Ok(())
        }
        Expr::Function(func) => {
            match &func.args {
                FunctionArguments::List(list) => validate_readonly_function_arg_list(list)?,
                FunctionArguments::Subquery(q) => validate_readonly_query(q)?,
                FunctionArguments::None => {}
            }
            if let Some(ref filter) = func.filter {
                validate_readonly_expr(filter)?;
            }
            for ob in &func.within_group {
                validate_readonly_expr(&ob.expr)?;
            }
            if let Some(WindowType::WindowSpec(ws)) = &func.over {
                for p in &ws.partition_by {
                    validate_readonly_expr(p)?;
                }
                for ob in &ws.order_by {
                    validate_readonly_expr(&ob.expr)?;
                }
            }
            Ok(())
        }
        Expr::Tuple(elems) => {
            for e in elems {
                validate_readonly_expr(e)?;
            }
            Ok(())
        }
        Expr::Array(arr) => {
            for e in &arr.elem {
                validate_readonly_expr(e)?;
            }
            Ok(())
        }
        Expr::Subscript { expr, subscript } => {
            validate_readonly_expr(expr)?;
            match subscript.as_ref() {
                Subscript::Index { index } => validate_readonly_expr(index),
                Subscript::Slice {
                    lower_bound,
                    upper_bound,
                    stride,
                } => {
                    if let Some(l) = lower_bound {
                        validate_readonly_expr(l)?;
                    }
                    if let Some(u) = upper_bound {
                        validate_readonly_expr(u)?;
                    }
                    if let Some(s) = stride {
                        validate_readonly_expr(s)?;
                    }
                    Ok(())
                }
            }
        }
        Expr::JsonAccess { value, .. } => validate_readonly_expr(value),
        Expr::Map(m) => {
            for entry in &m.entries {
                validate_readonly_expr(&entry.key)?;
                validate_readonly_expr(&entry.value)?;
            }
            Ok(())
        }
        Expr::Struct { values, .. } => {
            for v in values {
                validate_readonly_expr(v)?;
            }
            Ok(())
        }
        Expr::Dictionary(fields) => {
            for f in fields {
                validate_readonly_expr(&f.value)?;
            }
            Ok(())
        }
        Expr::GroupingSets(groups) | Expr::Cube(groups) | Expr::Rollup(groups) => {
            for g in groups {
                for e in g {
                    validate_readonly_expr(e)?;
                }
            }
            Ok(())
        }
        Expr::Named { expr, .. } => validate_readonly_expr(expr),
        _ => Ok(()),
    }
}

fn validate_readonly_join_constraint(jc: &JoinConstraint) -> Result<()> {
    if let JoinConstraint::On(expr) = jc {
        validate_readonly_expr(expr)?;
    }
    Ok(())
}

fn validate_readonly_table_factor(tf: &TableFactor) -> Result<()> {
    match tf {
        TableFactor::Derived { subquery, .. } => validate_readonly_query(subquery),
        TableFactor::NestedJoin {
            table_with_joins, ..
        } => validate_readonly_table_with_joins(table_with_joins),
        TableFactor::UNNEST { array_exprs, .. } => {
            for e in array_exprs {
                validate_readonly_expr(e)?;
            }
            Ok(())
        }
        TableFactor::Table { args, .. } => {
            if let Some(a) = args {
                for arg in &a.args {
                    validate_readonly_function_arg(arg)?;
                }
            }
            Ok(())
        }
        TableFactor::TableFunction { expr, .. } => validate_readonly_expr(expr),
        TableFactor::Function { args, .. } => {
            for arg in args {
                validate_readonly_function_arg(arg)?;
            }
            Ok(())
        }
        TableFactor::Pivot { table, .. } | TableFactor::Unpivot { table, .. } => {
            validate_readonly_table_factor(table)
        }
        TableFactor::JsonTable { json_expr, .. } => validate_readonly_expr(json_expr),
        _ => Ok(()),
    }
}

fn validate_readonly_table_with_joins(twj: &TableWithJoins) -> Result<()> {
    validate_readonly_table_factor(&twj.relation)?;
    for j in &twj.joins {
        validate_readonly_table_factor(&j.relation)?;
        match &j.join_operator {
            JoinOperator::Inner(c)
            | JoinOperator::LeftOuter(c)
            | JoinOperator::RightOuter(c)
            | JoinOperator::FullOuter(c)
            | JoinOperator::LeftSemi(c)
            | JoinOperator::RightSemi(c)
            | JoinOperator::LeftAnti(c)
            | JoinOperator::RightAnti(c)
            | JoinOperator::AsOf { constraint: c, .. } => validate_readonly_join_constraint(c)?,
            _ => {}
        }
    }
    Ok(())
}

fn validate_readonly_set_expr(body: &SetExpr) -> Result<()> {
    match body {
        SetExpr::Select(sel) => {
            if sel.into.is_some() {
                return Err(anyhow!(
                    "FATAL_POLICY_ERROR: custom_sql 禁止使用 SELECT ... INTO 写表/导出子句"
                ));
            }
            for twj in &sel.from {
                validate_readonly_table_with_joins(twj)?;
            }
            for item in &sel.projection {
                match item {
                    SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => {
                        validate_readonly_expr(e)?;
                    }
                    _ => {}
                }
            }
            if let Some(ref wh) = sel.selection {
                validate_readonly_expr(wh)?;
            }
            if let GroupByExpr::Expressions(exprs, _) = &sel.group_by {
                for e in exprs {
                    validate_readonly_expr(e)?;
                }
            }
            if let Some(ref hv) = sel.having {
                validate_readonly_expr(hv)?;
            }
            if let Some(ref ql) = sel.qualify {
                validate_readonly_expr(ql)?;
            }
            for e in &sel.cluster_by {
                validate_readonly_expr(e)?;
            }
            for e in &sel.distribute_by {
                validate_readonly_expr(e)?;
            }
            for ob in &sel.sort_by {
                validate_readonly_expr(ob)?;
            }
            for lv in &sel.lateral_views {
                validate_readonly_expr(&lv.lateral_view)?;
            }
            Ok(())
        }
        SetExpr::Query(subq) => validate_readonly_query(subq),
        SetExpr::SetOperation { left, right, .. } => {
            validate_readonly_set_expr(left)?;
            validate_readonly_set_expr(right)
        }
        SetExpr::Values(vals) => {
            for row in &vals.rows {
                for e in row {
                    validate_readonly_expr(e)?;
                }
            }
            Ok(())
        }
        SetExpr::Table(_) => Ok(()),
        SetExpr::Insert(_) | SetExpr::Update(_) => Err(anyhow!(
            "FATAL_POLICY_ERROR: custom_sql 禁止包含写操作子句 (INSERT/UPDATE)"
        )),
    }
}

fn validate_readonly_query(q: &Query) -> Result<()> {
    if !q.locks.is_empty() {
        return Err(anyhow!(
            "FATAL_POLICY_ERROR: custom_sql 禁止包含行锁子句 (FOR UPDATE / FOR SHARE)"
        ));
    }
    if let Some(ref with) = q.with {
        for cte in &with.cte_tables {
            validate_readonly_query(&cte.query)?;
        }
    }
    validate_readonly_set_expr(&q.body)?;
    if let Some(ref ob) = q.order_by {
        for expr in &ob.exprs {
            validate_readonly_expr(&expr.expr)?;
        }
    }
    if let Some(ref lim) = q.limit {
        validate_readonly_expr(lim)?;
    }
    if let Some(ref off) = q.offset {
        validate_readonly_expr(&off.value)?;
    }
    if let Some(ref fetch) = q.fetch {
        if let Some(ref qty) = fetch.quantity {
            validate_readonly_expr(qty)?;
        }
    }
    Ok(())
}

/// Validates that `raw_sql` is a single read-only `SELECT` / `WITH ... SELECT` query.
/// Rejects multi-statement payloads, DDL, DML (including writable CTEs `INSERT`/`UPDATE`),
/// `SELECT ... INTO`, and row-locking clauses (`FOR UPDATE`) fail-fast via `sqlparser` AST.
pub fn validate_readonly_custom_sql(raw_sql: &str, engine: EngineType) -> Result<String> {
    let trimmed = raw_sql.trim().trim_end_matches(';').trim();
    if trimmed.is_empty() {
        return Err(anyhow!("custom_sql 不能为空"));
    }
    let stmts = match engine {
        EngineType::Mysql | EngineType::Oceanbase | EngineType::Doris => {
            Parser::parse_sql(&MySqlDialect {}, trimmed)
        }
        EngineType::Postgres | EngineType::Kingbase => {
            Parser::parse_sql(&PostgreSqlDialect {}, trimmed)
        }
        EngineType::Sqlserver => Parser::parse_sql(&MsSqlDialect {}, trimmed),
        _ => Parser::parse_sql(&GenericDialect {}, trimmed),
    }
    .map_err(|e| anyhow!("custom_sql 语法校验失败: {}", e))?;

    if stmts.len() != 1 {
        return Err(anyhow!(
            "FATAL_POLICY_ERROR: custom_sql 仅允许单条只读 SELECT 查询（检测到 {} 条语句）",
            stmts.len()
        ));
    }
    match &stmts[0] {
        Statement::Query(q) => {
            validate_readonly_query(q)?;
            Ok(trimmed.to_string())
        }
        other => Err(anyhow!(
            "FATAL_POLICY_ERROR: custom_sql 仅允许只读 SELECT 查询，拒绝执行 {:?}",
            other
        )),
    }
}

fn quote_ident(ident: &str, engine: EngineType) -> String {
    match engine {
        EngineType::Postgres
        | EngineType::Kingbase
        | EngineType::Snowflake
        | EngineType::Rustsql => {
            format!("\"{}\"", ident.replace('"', "\"\""))
        }
        EngineType::Sqlserver => format!("[{}]", ident.replace(']', "]]")),
        _ => format!("`{}`", ident.replace('`', "``")),
    }
}

fn quote_sql_literal(val: &str, engine: EngineType) -> String {
    match engine {
        EngineType::Mysql
        | EngineType::Oceanbase
        | EngineType::Doris
        | EngineType::Clickhouse => {
            format!("'{}'", val.replace('\\', "\\\\").replace('\'', "''"))
        }
        _ => format!("'{}'", val.replace('\'', "''")),
    }
}

fn format_subquery_paren_body(validated_sql: &str) -> String {
    let last_line = validated_sql.rsplit('\n').next().unwrap_or(validated_sql);
    if last_line.contains("--") || last_line.contains('#') {
        format!("{}\n", validated_sql)
    } else {
        validated_sql.to_string()
    }
}

/// Wraps a validated read-only `custom_sql` inside `SELECT * FROM (<sql>) _rcdc_q [WHERE ...]`.
pub fn wrap_custom_sql_subquery(
    validated_sql: &str,
    extra_where: Option<&str>,
    _engine: EngineType,
) -> String {
    let inner = format_subquery_paren_body(validated_sql);
    let base = format!("SELECT * FROM ({}) _rcdc_q", inner);
    match extra_where.map(str::trim).filter(|s| !s.is_empty()) {
        Some(w) => format!("{} WHERE ({})", base, w),
        None => base,
    }
}

/// Builds a schema-probe query (`WHERE 1 = 0`) over a wrapped `custom_sql` subquery.
pub fn build_custom_sql_schema_probe(validated_sql: &str) -> String {
    let inner = format_subquery_paren_body(validated_sql);
    format!("SELECT * FROM ({}) _rcdc_q WHERE 1 = 0", inner)
}

/// Builds a DQL-on-CDC point-hydration query fetching the full joined row for a composite or single PK.
pub fn build_custom_sql_pks_hydrate_query(
    validated_sql: &str,
    pk_pairs: &[(&str, &str)],
    engine: EngineType,
) -> String {
    let preds: Vec<String> = pk_pairs
        .iter()
        .map(|(pk_column, pk_value)| {
            let col = quote_ident(pk_column, engine);
            let lit = quote_sql_literal(pk_value, engine);
            format!("_rcdc_q.{} = {}", col, lit)
        })
        .collect();
    let inner = format_subquery_paren_body(validated_sql);
    format!(
        "SELECT * FROM ({}) _rcdc_q WHERE {}",
        inner,
        preds.join(" AND ")
    )
}

/// Builds a DQL-on-CDC point-hydration query fetching the full joined row for one driving-table PK.
pub fn build_custom_sql_pk_hydrate_query(
    validated_sql: &str,
    pk_column: &str,
    pk_value: &str,
    engine: EngineType,
) -> String {
    build_custom_sql_pks_hydrate_query(validated_sql, &[(pk_column, pk_value)], engine)
}

/// Executes a DQL-on-CDC point-hydration lookup reusing an existing `MysqlClient` connection pool
/// (ENG-15), supporting both single and composite primary keys.
pub async fn hydrate_dql_row_by_pk_with_mysql(
    client: &rustcdc_connector_mysql::MysqlClient,
    engine: EngineType,
    raw_custom_sql: &str,
    pk_pairs: &[(&str, &str)],
) -> Result<Option<rustcdc_protocol::RowRecord>> {
    if pk_pairs.is_empty() {
        return Ok(None);
    }
    let validated = validate_readonly_custom_sql(raw_custom_sql, engine)?;
    let sql = build_custom_sql_pks_hydrate_query(&validated, pk_pairs, engine);
    let rows = client.query_records(&sql).await?;
    Ok(rows.into_iter().next())
}

/// Executes a DQL-on-CDC point-hydration lookup for one driving-table primary key on MySQL,
/// OceanBase, PostgreSQL, KingbaseES, Doris, or SQL Server.
pub async fn hydrate_dql_row_by_pk(
    source_ds: &rustcdc_protocol::DataSourceSpec,
    adv: &rustcdc_protocol::EffectiveAdvancedParams,
    raw_custom_sql: &str,
    pk_column: &str,
    pk_value: &str,
    timezone: &str,
) -> Result<Option<rustcdc_protocol::RowRecord>> {
    let validated = validate_readonly_custom_sql(raw_custom_sql, source_ds.engine_type)?;
    let sql =
        build_custom_sql_pk_hydrate_query(&validated, pk_column, pk_value, source_ds.engine_type);
    let rows = match source_ds.engine_type {
        EngineType::Mysql | EngineType::Oceanbase => {
            let client = rustcdc_connector_mysql::MysqlClient::connect(source_ds, adv, timezone)?;
            client.query_records(&sql).await?
        }
        EngineType::Postgres | EngineType::Kingbase => {
            let client = rustcdc_connector_postgres::PostgresConnector::new(source_ds, adv)?;
            client.query_records(&sql).await?
        }
        EngineType::Doris => {
            let client = rustcdc_connector_doris::DorisSqlClient::connect(source_ds, adv)?;
            client.query_records(&sql).await?
        }
        EngineType::Sqlserver => {
            let client =
                rustcdc_connector_sqlserver::SqlServerConnector::new(source_ds, adv)?;
            client.query_records(&sql, &[], None).await?
        }
        EngineType::Rustsql => {
            let client = rustcdc_connector_rustsql::RustSqlConnector::new(source_ds, adv)?;
            client.query_records(&sql).await?
        }
        other => {
            return Err(anyhow!(
                "DQL-on-CDC hydration is not supported for source engine {:?}",
                other
            ));
        }
    };
    Ok(rows.into_iter().next())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_readonly_select_and_rejects_dml_or_multi_statement() {
        let ok = validate_readonly_custom_sql(
            "SELECT o.id, o.amount, u.name FROM orders o JOIN users u ON o.uid = u.id GROUP BY o.id, o.amount, u.name;",
            EngineType::Mysql,
        )
        .unwrap();
        assert!(!ok.ends_with(';'));

        assert!(validate_readonly_custom_sql("DELETE FROM orders", EngineType::Mysql).is_err());
        assert!(validate_readonly_custom_sql(
            "SELECT 1; DROP TABLE orders",
            EngineType::Postgres
        )
        .is_err());
        assert!(validate_readonly_custom_sql(
            "UPDATE orders SET status = 1",
            EngineType::Sqlserver
        )
        .is_err());
        // ENG-15: reject writable CTEs, SELECT INTO, and FOR UPDATE locks
        assert!(validate_readonly_custom_sql(
            "WITH x AS (INSERT INTO audit VALUES (1) RETURNING id) SELECT * FROM x",
            EngineType::Postgres
        )
        .is_err());
        assert!(validate_readonly_custom_sql(
            "SELECT * INTO evil_tbl FROM orders",
            EngineType::Postgres
        )
        .is_err());
        assert!(validate_readonly_custom_sql(
            "SELECT id FROM orders FOR UPDATE",
            EngineType::Mysql
        )
        .is_err());
        assert!(validate_readonly_custom_sql(
            "SELECT id FROM (SELECT id FROM orders FOR UPDATE) t",
            EngineType::Mysql
        )
        .is_err());
    }

    #[test]
    fn wraps_subquery_and_builds_dialect_quoted_hydrate_query() {
        let sql = "SELECT a.id, b.title FROM a JOIN b ON a.id = b.a_id ORDER BY a.id";
        assert_eq!(
            wrap_custom_sql_subquery(sql, Some("id > 10"), EngineType::Postgres),
            "SELECT * FROM (SELECT a.id, b.title FROM a JOIN b ON a.id = b.a_id ORDER BY a.id) _rcdc_q WHERE (id > 10)"
        );
        assert_eq!(
            build_custom_sql_pk_hydrate_query(sql, "id", "42", EngineType::Sqlserver),
            "SELECT * FROM (SELECT a.id, b.title FROM a JOIN b ON a.id = b.a_id ORDER BY a.id) _rcdc_q WHERE _rcdc_q.[id] = '42'"
        );
        assert_eq!(
            build_custom_sql_pk_hydrate_query(sql, "id", "O'Reilly", EngineType::Postgres),
            "SELECT * FROM (SELECT a.id, b.title FROM a JOIN b ON a.id = b.a_id ORDER BY a.id) _rcdc_q WHERE _rcdc_q.\"id\" = 'O''Reilly'"
        );
        // ENG-15: MySQL backslash escaping + composite PKs
        assert_eq!(
            build_custom_sql_pks_hydrate_query(
                sql,
                &[("tenant_id", "t\\1"), ("order_id", "O'2")],
                EngineType::Mysql
            ),
            "SELECT * FROM (SELECT a.id, b.title FROM a JOIN b ON a.id = b.a_id ORDER BY a.id) _rcdc_q WHERE _rcdc_q.`tenant_id` = 't\\\\1' AND _rcdc_q.`order_id` = 'O''2'"
        );
    }

    #[test]
    fn high_sec1g_blocks_nested_function_join_orderby_locks_and_preserves_trailing_comments() {
        for bypass in [
            "SELECT COALESCE((SELECT id FROM orders FOR UPDATE), 0)",
            "SELECT * FROM a JOIN b ON a.id = (SELECT id FROM c FOR UPDATE)",
            "SELECT id FROM orders ORDER BY (SELECT id FROM c FOR UPDATE)",
            "SELECT id FROM orders GROUP BY (SELECT id FROM c FOR UPDATE)",
            "SELECT id FROM orders LIMIT (SELECT id FROM c FOR UPDATE)",
            "SELECT ARRAY[(SELECT id FROM orders FOR UPDATE)]",
        ] {
            assert!(
                validate_readonly_custom_sql(bypass, EngineType::Postgres).is_err(),
                "custom_sql AST guard failed to block nested lock bypass: {}",
                bypass
            );
        }

        // Trailing line comment MUST NOT comment out `) _rcdc_q WHERE 1 = 0`
        let with_comment = validate_readonly_custom_sql(
            "SELECT id FROM orders -- trailing comment",
            EngineType::Mysql,
        )
        .unwrap();
        let probe = build_custom_sql_schema_probe(&with_comment);
        assert!(
            Parser::parse_sql(&MySqlDialect {}, &probe).is_ok(),
            "wrapped SQL with trailing comment must parse cleanly: {}",
            probe
        );
    }
}
