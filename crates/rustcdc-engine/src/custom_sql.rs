//! Safe AST-validated read-only Custom SQL (DQL) source helpers for both offline batch
//! extraction and realtime DQL-on-CDC driving-table hydration.
//!
//! Always wraps user SQL inside a subquery `SELECT * FROM (<user_sql>) _rcdc_q` so `GROUP BY`,
//! `ORDER BY`, `UNION`, CTEs, and joined columns with overlapping names never break.

use anyhow::{anyhow, Result};
use rustcdc_protocol::EngineType;
use sqlparser::ast::{
    Expr, Query, SelectItem, SetExpr, Statement, TableFactor, TableWithJoins,
};
use sqlparser::dialect::{GenericDialect, MsSqlDialect, MySqlDialect, PostgreSqlDialect};
use sqlparser::parser::Parser;

pub(crate) fn validate_readonly_expr(expr: &Expr) -> Result<()> {
    match expr {
        Expr::Subquery(q)
        | Expr::Exists { subquery: q, .. }
        | Expr::InSubquery { subquery: q, .. } => validate_readonly_query(q),
        Expr::BinaryOp { left, right, .. } => {
            validate_readonly_expr(left)?;
            validate_readonly_expr(right)
        }
        Expr::UnaryOp { expr: inner, .. }
        | Expr::Nested(inner)
        | Expr::IsNull(inner)
        | Expr::IsNotNull(inner)
        | Expr::Cast { expr: inner, .. } => validate_readonly_expr(inner),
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
        _ => Ok(()),
    }
}

fn validate_readonly_table_factor(tf: &TableFactor) -> Result<()> {
    match tf {
        TableFactor::Derived { subquery, .. } => validate_readonly_query(subquery),
        TableFactor::NestedJoin {
            table_with_joins, ..
        } => validate_readonly_table_with_joins(table_with_joins),
        _ => Ok(()),
    }
}

fn validate_readonly_table_with_joins(twj: &TableWithJoins) -> Result<()> {
    validate_readonly_table_factor(&twj.relation)?;
    for j in &twj.joins {
        validate_readonly_table_factor(&j.relation)?;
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
            if let Some(ref hv) = sel.having {
                validate_readonly_expr(hv)?;
            }
            Ok(())
        }
        SetExpr::Query(subq) => validate_readonly_query(subq),
        SetExpr::SetOperation { left, right, .. } => {
            validate_readonly_set_expr(left)?;
            validate_readonly_set_expr(right)
        }
        SetExpr::Values(_) | SetExpr::Table(_) => Ok(()),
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
    validate_readonly_set_expr(&q.body)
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
        EngineType::Postgres | EngineType::Kingbase | EngineType::Snowflake => {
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

/// Wraps a validated read-only `custom_sql` inside `SELECT * FROM (<sql>) _rcdc_q [WHERE ...]`.
pub fn wrap_custom_sql_subquery(
    validated_sql: &str,
    extra_where: Option<&str>,
    _engine: EngineType,
) -> String {
    let base = format!("SELECT * FROM ({}) _rcdc_q", validated_sql);
    match extra_where.map(str::trim).filter(|s| !s.is_empty()) {
        Some(w) => format!("{} WHERE ({})", base, w),
        None => base,
    }
}

/// Builds a schema-probe query (`WHERE 1 = 0`) over a wrapped `custom_sql` subquery.
pub fn build_custom_sql_schema_probe(validated_sql: &str) -> String {
    format!("SELECT * FROM ({}) _rcdc_q WHERE 1 = 0", validated_sql)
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
    format!(
        "SELECT * FROM ({}) _rcdc_q WHERE {}",
        validated_sql,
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
}
