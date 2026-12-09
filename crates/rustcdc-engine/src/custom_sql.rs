//! Safe AST-validated read-only Custom SQL (DQL) source helpers for both offline batch
//! extraction and realtime DQL-on-CDC driving-table hydration.
//!
//! Always wraps user SQL inside a subquery `SELECT * FROM (<user_sql>) _rcdc_q` so `GROUP BY`,
//! `ORDER BY`, `UNION`, CTEs, and joined columns with overlapping names never break.

use anyhow::{anyhow, Result};
use rustcdc_protocol::EngineType;
use sqlparser::ast::Statement;
use sqlparser::dialect::{GenericDialect, MsSqlDialect, MySqlDialect, PostgreSqlDialect};
use sqlparser::parser::Parser;

/// Validates that `raw_sql` is a single read-only `SELECT` / `WITH ... SELECT` query.
/// Rejects multi-statement payloads, DDL, and DML fail-fast via `sqlparser` AST.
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
        Statement::Query(_) => Ok(trimmed.to_string()),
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

fn quote_sql_literal(val: &str) -> String {
    format!("'{}'", val.replace('\'', "''"))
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

/// Builds a DQL-on-CDC point-hydration query fetching the full joined row for one driving-table PK.
pub fn build_custom_sql_pk_hydrate_query(
    validated_sql: &str,
    pk_column: &str,
    pk_value: &str,
    engine: EngineType,
) -> String {
    let col = quote_ident(pk_column, engine);
    let lit = quote_sql_literal(pk_value);
    format!(
        "SELECT * FROM ({}) _rcdc_q WHERE _rcdc_q.{} = {}",
        validated_sql, col, lit
    )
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
    }
}
