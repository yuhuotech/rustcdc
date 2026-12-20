use anyhow::{anyhow, Context, Result};
use async_trait::async_trait;
use std::collections::BTreeMap;
use tracing::debug;
use rustcdc_connector_api::CatalogClient;
use rustcdc_protocol::{EngineType, ResourceId};
use rustcdc_schema::{
    build_create_table_ddl, build_pg_safe_using_alter_sql, ColumnSchema, CreateTableOptions,
    TableIndexMeta, TableSchema,
};

use crate::client::PostgresConnector;
use crate::types::{escape_pg_ident, format_pg_raw_column_type};

pub(crate) const PG_PK_INTROSPECT_SQL: &str = "\
SELECT a.attname \
FROM pg_index i \
JOIN pg_class c ON c.oid = i.indrelid \
JOIN pg_namespace n ON n.oid = c.relnamespace \
JOIN LATERAL unnest(i.indkey::int2[]) WITH ORDINALITY AS k(attnum, ord) ON k.ord <= i.indnkeyatts \
JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum \
WHERE i.indisprimary AND n.nspname = $1 AND c.relname = $2 \
ORDER BY k.ord";

pub(crate) const PG_UK_INTROSPECT_SQL: &str = "\
SELECT i.indexrelid::oid::int8, a.attname \
FROM pg_index i \
JOIN pg_class c ON c.oid = i.indrelid \
JOIN pg_namespace n ON n.oid = c.relnamespace \
JOIN LATERAL unnest(i.indkey::int2[]) WITH ORDINALITY AS k(attnum, ord) ON k.ord <= i.indnkeyatts \
JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum \
WHERE i.indisunique AND NOT i.indisprimary AND i.indisvalid \
  AND i.indpred IS NULL AND NOT (0 = ANY(i.indkey::int2[])) \
  AND n.nspname = $1 AND c.relname = $2 \
ORDER BY i.indexrelid, k.ord";

pub(crate) const PG_ALL_IDX_INTROSPECT_SQL: &str = "\
SELECT c2.relname AS index_name, i.indisunique, i.indisprimary, a.attname \
FROM pg_index i \
JOIN pg_class c ON c.oid = i.indrelid \
JOIN pg_class c2 ON c2.oid = i.indexrelid \
JOIN pg_namespace n ON n.oid = c.relnamespace \
JOIN LATERAL unnest(i.indkey::int2[]) WITH ORDINALITY AS k(attnum, ord) ON k.ord <= i.indnkeyatts \
JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum \
WHERE i.indisvalid AND NOT i.indisprimary \
  AND n.nspname = $1 AND c.relname = $2 \
ORDER BY c2.relname, k.ord";

pub(crate) const PG_COLS_INTROSPECT_SQL: &str = "\
SELECT column_name, data_type, udt_name, character_maximum_length, \
       numeric_precision, numeric_scale, datetime_precision, \
       is_nullable, column_default, udt_schema, domain_schema, domain_name, is_generated, \
       is_identity, identity_generation \
FROM information_schema.columns \
WHERE table_schema = $1 AND table_name = $2 \
ORDER BY ordinal_position";

/// Splits generated PostgreSQL DDL (e.g. `CREATE TABLE ...; COMMENT ON TABLE ...;`) on
/// top-level semicolons outside single-quoted string literals and double-quoted identifiers so
/// each statement can be executed individually via extended-protocol `client.execute` (which
/// strictly disallows stacked queries at the PostgreSQL wire protocol level).
pub(crate) fn split_pg_ddl_statements(ddl: &str) -> Vec<String> {
    let mut stmts = Vec::new();
    let mut cur = String::new();
    let mut in_single = false;
    let mut in_double = false;
    let mut chars = ddl.chars().peekable();
    while let Some(ch) = chars.next() {
        if in_single {
            cur.push(ch);
            if ch == '\'' {
                if chars.peek() == Some(&'\'') {
                    cur.push(chars.next().unwrap());
                } else {
                    in_single = false;
                }
            }
            continue;
        }
        if in_double {
            cur.push(ch);
            if ch == '"' {
                if chars.peek() == Some(&'"') {
                    cur.push(chars.next().unwrap());
                } else {
                    in_double = false;
                }
            }
            continue;
        }
        match ch {
            '\'' => {
                in_single = true;
                cur.push(ch);
            }
            '"' => {
                in_double = true;
                cur.push(ch);
            }
            ';' => {
                let s = cur.trim();
                if !s.is_empty() {
                    stmts.push(s.to_string());
                }
                cur.clear();
            }
            _ => cur.push(ch),
        }
    }
    let tail = cur.trim();
    if !tail.is_empty() {
        stmts.push(tail.to_string());
    }
    stmts
}

#[async_trait]
impl CatalogClient for PostgresConnector {
    async fn ping(&self) -> Result<()> {
        let client = self.connect().await?;
        let _ = client.query_one("SELECT 1", &[]).await?;
        debug!("PostgreSQL ping ok: {}:{}", self.ds.host, self.ds.port);
        Ok(())
    }

    async fn list_namespaces(&self) -> Result<Vec<String>> {
        let client = self.connect().await?;
        let rows = client
            .query(
                "SELECT schema_name FROM information_schema.schemata \
                 WHERE schema_name NOT IN ('information_schema', 'pg_catalog', 'pg_toast') \
                 AND schema_name NOT LIKE 'pg_temp_%' \
                 ORDER BY schema_name",
                &[],
            )
            .await?;
        Ok(rows.into_iter().map(|r| r.get::<_, String>(0)).collect())
    }

    async fn list_resources(&self, namespace: &str) -> Result<Vec<String>> {
        let client = self.connect().await?;
        let schema = if namespace.trim().is_empty() || namespace == "_default" {
            "public"
        } else {
            namespace.trim()
        };
        let rows = client
            .query(
                "SELECT table_name FROM information_schema.tables \
                 WHERE table_schema = $1 AND table_type = 'BASE TABLE' \
                 ORDER BY table_name",
                &[&schema],
            )
            .await?;
        Ok(rows.into_iter().map(|r| r.get::<_, String>(0)).collect())
    }

    async fn introspect_schema(&self, resource: &ResourceId) -> Result<TableSchema> {
        let client = self.connect().await?;
        let schema = self.resolve_schema(resource);
        let table = resource.name.trim();

        let pk_rows = client
            .query(PG_PK_INTROSPECT_SQL, &[&schema, &table])
            .await
            .with_context(|| {
                format!(
                    "PostgreSQL primary key introspection failed on {}.{}",
                    schema, table
                )
            })?;
        let primary_keys: Vec<String> = pk_rows.into_iter().map(|r| r.get::<_, String>(0)).collect();

        let uk_rows = client
            .query(PG_UK_INTROSPECT_SQL, &[&schema, &table])
            .await
            .with_context(|| {
                format!(
                    "PostgreSQL unique key introspection failed on {}.{}",
                    schema, table
                )
            })?;
        let mut uk_groups: BTreeMap<i64, Vec<String>> = BTreeMap::new();
        for r in uk_rows {
            let idx_oid: i64 = r.get(0);
            let col_name: String = r.get(1);
            uk_groups.entry(idx_oid).or_default().push(col_name);
        }
        let mut unique_keys: Vec<Vec<String>> = uk_groups.into_values().collect();

        let col_rows = client
            .query(PG_COLS_INTROSPECT_SQL, &[&schema, &table])
            .await?;
        if col_rows.is_empty() {
            return Err(anyhow!("PostgreSQL table {}.{} not found", schema, table));
        }

        let mut columns = Vec::with_capacity(col_rows.len());
        for r in col_rows {
            let name: String = r.get(0);
            let data_type: String = r.get(1);
            let udt_name: String = r.get(2);
            let char_len: Option<i32> = r.get(3);
            let num_prec: Option<i32> = r.get(4);
            let num_scale: Option<i32> = r.get(5);
            let dt_prec: Option<i32> = r.get(6);
            let is_null: String = r.get(7);
            let col_def: Option<String> = r.get(8);
            let udt_schema: String = r.try_get::<_, Option<String>>(9).ok().flatten().unwrap_or_default();
            let domain_schema: Option<String> = r.try_get(10).ok().flatten();
            let domain_name: Option<String> = r.try_get(11).ok().flatten();
            let is_gen_str: String = r
                .try_get::<_, Option<String>>(12)
                .ok()
                .flatten()
                .unwrap_or_default();
            let is_generated = is_gen_str.eq_ignore_ascii_case("ALWAYS");
            let is_id_str: String = r
                .try_get::<_, Option<String>>(13)
                .ok()
                .flatten()
                .unwrap_or_default();
            let id_gen_str: String = r
                .try_get::<_, Option<String>>(14)
                .ok()
                .flatten()
                .unwrap_or_default();
            let is_identity = is_id_str.eq_ignore_ascii_case("YES");
            let identity_always = is_identity && id_gen_str.eq_ignore_ascii_case("ALWAYS");
            let pk_pos = primary_keys
                .iter()
                .position(|p| p.eq_ignore_ascii_case(&name))
                .map(|i| (i + 1) as u32);
            let raw_column_type = format_pg_raw_column_type(
                &data_type,
                &udt_schema,
                &udt_name,
                domain_schema.as_deref(),
                domain_name.as_deref(),
            );
            columns.push(ColumnSchema {
                name,
                raw_column_type,
                data_type: udt_name.to_ascii_lowercase(),
                char_max_len: char_len.map(|v| v.max(0) as u64),
                numeric_precision: num_prec.map(|v| v.max(0) as u32),
                numeric_scale: num_scale.map(|v| v.max(0) as u32),
                datetime_precision: dt_prec.map(|v| v.clamp(0, 6) as u8),
                is_unsigned: false,
                nullable: is_null.eq_ignore_ascii_case("YES"),
                default_value: col_def,
                default_is_expr: false,
                comment: None,
                is_primary_key: pk_pos.is_some(),
                is_doris_key: false,
                pk_ordinal: pk_pos,
                auto_increment: is_identity,
                is_identity,
                identity_always,
                is_generated,
                is_virtual_generated: false,
            });
        }

        // Only keep unique keys whose columns are all NOT NULL (otherwise PG allows duplicate NULL tuples)
        unique_keys.retain(|cols| {
            !cols.is_empty()
                && cols.iter().all(|name| {
                    columns
                        .iter()
                        .find(|c| c.name.eq_ignore_ascii_case(name))
                        .is_some_and(|c| !c.nullable)
                })
        });

        Ok(TableSchema {
            database: schema,
            table: table.to_string(),
            columns,
            primary_keys,
            unique_keys,
            comment: None,
            table_model: Some(if self.ds.engine_type == EngineType::Kingbase {
                "KINGBASE".to_string()
            } else {
                "POSTGRES".to_string()
            }),
        })
    }

    async fn list_indexes(&self, resource: &ResourceId) -> Result<Vec<TableIndexMeta>> {
        let client = self.connect().await?;
        let schema = self.resolve_schema(resource);
        let table = resource.name.trim();
        let idx_rows = client
            .query(PG_ALL_IDX_INTROSPECT_SQL, &[&schema, &table])
            .await
            .with_context(|| format!("PostgreSQL index introspection failed on {}.{}", schema, table))?;
        let mut idx_map: BTreeMap<String, (bool, bool, Vec<String>)> = BTreeMap::new();
        for r in idx_rows {
            let idx_name: String = r.get(0);
            let is_unique: bool = r.get(1);
            let is_primary: bool = r.get(2);
            let col_name: String = r.get(3);
            let entry = idx_map
                .entry(idx_name)
                .or_insert_with(|| (is_unique, is_primary, Vec::new()));
            entry.2.push(col_name);
        }
        Ok(idx_map
            .into_iter()
            .map(|(name, (unique, primary, cols))| TableIndexMeta {
                name,
                columns: cols,
                unique,
                primary,
            })
            .collect())
    }

    async fn ensure_resource(
        &self,
        resource: &ResourceId,
        source_schema: &TableSchema,
        opts: &CreateTableOptions,
    ) -> Result<()> {
        rustcdc_schema::validate_create_table_overrides(opts)?;
        let client = self.connect().await?;
        let schema = self.resolve_schema(resource);
        let create_schema_sql = format!("CREATE SCHEMA IF NOT EXISTS {}", escape_pg_ident(&schema));
        tokio::time::timeout(self.timeout, client.execute(&create_schema_sql, &[]))
            .await
            .map_err(|_| anyhow!("PostgreSQL CREATE SCHEMA timed out"))??;
        let mut pg_opts = opts.clone();
        pg_opts.target_engine = if self.ds.engine_type == EngineType::Kingbase {
            EngineType::Kingbase
        } else {
            EngineType::Postgres
        };
        pg_opts.target_db = schema;
        let built = build_create_table_ddl(source_schema, &pg_opts);
        if !built.ddl.is_empty() {
            for stmt in split_pg_ddl_statements(&built.ddl) {
                tokio::time::timeout(self.timeout, client.execute(&stmt, &[]))
                    .await
                    .map_err(|_| anyhow!("PostgreSQL CREATE TABLE timed out"))??;
            }
        }
        Ok(())
    }

    async fn count_rows(&self, resource: &ResourceId, filter: Option<&str>) -> Result<Option<i64>> {
        let client = self.connect().await?;
        let schema = self.resolve_schema(resource);
        let fq = format!("{}.{}", escape_pg_ident(&schema), escape_pg_ident(&resource.name));
        let sql = match filter.map(str::trim).filter(|s| !s.is_empty()) {
            Some(w) => format!("SELECT COUNT(*) FROM {} WHERE {}", fq, w),
            None => format!("SELECT COUNT(*) FROM {}", fq),
        };
        let row = client.query_one(&sql, &[]).await?;
        Ok(Some(row.get::<_, i64>(0)))
    }

    async fn execute_ddl(&self, ddl: &str) -> Result<bool> {
        let trimmed = ddl.trim();
        if trimmed.is_empty() {
            return Ok(true);
        }
        // Use extended-query `execute` (strictly single-statement at the PG wire protocol level)
        // instead of `batch_execute` so stacked SQL injection can never execute multiple statements.
        let single_stmt = trimmed.trim_end_matches(';').trim();
        let client = self.connect().await?;
        let first_res = tokio::time::timeout(self.timeout, client.execute(single_stmt, &[]))
            .await
            .map_err(|_| anyhow!("PostgreSQL execute_ddl timed out"))?;
        match first_res {
            Ok(_) => Ok(true),
            Err(err) => {
                // SQLSTATE 42804 (`datatype_mismatch`): retry cross-family ALTER COLUMN TYPE
                // with a regex-guarded safe `USING CASE WHEN ...` clause.
                let is_cast_mismatch = err
                    .code()
                    .map(|c| c.code() == "42804")
                    .unwrap_or(false)
                    || err
                        .to_string()
                        .to_ascii_lowercase()
                        .contains("cannot be cast automatically");
                if is_cast_mismatch {
                    if let Some(using_sql) = build_pg_safe_using_alter_sql(single_stmt) {
                        let using_single = using_sql.trim_end_matches(';').trim();
                        tokio::time::timeout(self.timeout, client.execute(using_single, &[]))
                            .await
                            .map_err(|_| anyhow!("PostgreSQL execute_ddl (USING retry) timed out"))?
                            .with_context(|| {
                                format!(
                                    "PostgreSQL execute_ddl (USING retry) failed: {}",
                                    using_single
                                )
                            })?;
                        return Ok(true);
                    }
                }
                Err(err).with_context(|| format!("PostgreSQL execute_ddl failed: {}", trimmed))
            }
        }
    }

    async fn cluster_fingerprint(&self) -> Result<Option<String>> {
        let client = self.connect().await?;
        if let Ok(Ok(row)) = tokio::time::timeout(
            self.timeout,
            client.query_one(
                "SELECT (SELECT system_identifier::text FROM pg_control_system()), current_database()",
                &[],
            ),
        )
        .await
        {
            let sys_id: Option<String> = row.try_get(0).ok().flatten();
            let db: Option<String> = row.try_get(1).ok().flatten();
            if let (Some(sid), Some(db_name)) = (sys_id, db) {
                if !sid.trim().is_empty() && !db_name.trim().is_empty() {
                    return Ok(Some(format!("pg:{}/{}", sid.trim(), db_name.trim())));
                }
            }
        }
        let row = tokio::time::timeout(
            self.timeout,
            client.query_one(
                "SELECT COALESCE(inet_server_addr()::text, '') || ':' || COALESCE(inet_server_port()::text, '') || '/' || current_database()",
                &[],
            ),
        )
        .await
        .map_err(|_| anyhow!("PostgreSQL cluster_fingerprint fallback timed out"))??;
        let fp: String = row.get(0);
        if fp.trim().is_empty() {
            Ok(None)
        } else {
            Ok(Some(format!("pg:{}", fp.trim())))
        }
    }
}
