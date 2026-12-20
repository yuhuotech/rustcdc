use anyhow::{anyhow, Result};
use async_trait::async_trait;
use chrono::SecondsFormat;
use std::borrow::Cow;
use std::collections::HashSet;
use tokio_postgres::types::ToSql;
use rustcdc_connector_api::{BatchSink, CatalogClient, SinkWriteOutcome};
use rustcdc_protocol::{CellValue, DmlOp, ResourceId, RowRecord, WriteMode};
use rustcdc_schema::TableSchema;

use crate::client::PostgresConnector;
use crate::types::{
    canonicalize_pg_decimal_str, cell_to_pg_param, escape_pg_ident, is_pg_range_cast,
    parse_pg_timestamp_comparable, pg_param_placeholder, pg_safe_cast_type,
    validate_pg_range_literal, PgTimestampOrder,
};

const PG_MAX_PARAMS_PER_BATCH: usize = 30_000;

/// Returns true ONLY for deterministic PostgreSQL data/constraint errors (SQLSTATE `22xxx` / `23xxx`).
/// Connection drops, deadlocks (`40P01`), lock/statement timeouts (`55P03`/`57014`), read-only, OOM,
/// and other infrastructure/transient errors return false so batches are never silently dropped as dirty rows.
pub fn is_pg_dirty_sqlstate(code: &str) -> bool {
    code.starts_with("22") || code.starts_with("23")
}

fn is_pg_deterministic_dirty_error(err: &tokio_postgres::Error) -> bool {
    err.code()
        .map(|s| is_pg_dirty_sqlstate(s.code()))
        .unwrap_or(false)
}

/// Returns true for PostgreSQL `SQLSTATE 21000` (`cardinality_violation`), emitted when
/// `ON CONFLICT DO UPDATE` attempts to affect the same target row twice within one multi-row VALUES batch.
pub fn is_pg_cardinality_violation_sqlstate(code: &str) -> bool {
    code == "21000"
}

fn is_pg_cardinality_violation(err: &tokio_postgres::Error) -> bool {
    err.code()
        .map(|s| is_pg_cardinality_violation_sqlstate(s.code()))
        .unwrap_or(false)
}

/// Builds a parameterized PostgreSQL `INSERT ... [ON CONFLICT (...) DO UPDATE SET ...]` statement.
pub fn build_pg_upsert_sql(
    schema: &str,
    table: &str,
    columns: &[String],
    primary_keys: &[String],
    row_count: usize,
    mode: WriteMode,
) -> String {
    build_pg_upsert_sql_with_schema(schema, table, columns, primary_keys, row_count, mode, None)
}

/// Returns indices of columns that are writable in PostgreSQL (excluding `GENERATED ALWAYS AS (...) STORED`
/// columns which PostgreSQL rejects with `SQLSTATE 428C9` if supplied in `INSERT` / `UPDATE`).
pub fn filter_pg_writable_column_indices(
    columns: &[String],
    target_schema: Option<&TableSchema>,
) -> Vec<usize> {
    columns
        .iter()
        .enumerate()
        .filter(|(_, c)| {
            !target_schema
                .and_then(|ts| ts.column(c))
                .is_some_and(|col| col.is_generated)
        })
        .map(|(i, _)| i)
        .collect()
}

fn resolve_pg_col_name<'a>(col: &'a str, target_schema: Option<&'a TableSchema>) -> &'a str {
    target_schema
        .and_then(|ts| ts.column(col))
        .map(|c| c.name.as_str())
        .unwrap_or(col)
}

/// Schema-aware PostgreSQL UPSERT/INSERT SQL builder that casts text parameters explicitly to each
/// target column's real PostgreSQL type (`$1::text::int4`, `$2::text::numeric`, `$3::text::uuid`, etc.)
/// so `tokio-postgres` never rejects `Option<String>` against strict typed columns.
/// Generated columns (`col.is_generated == true`) are automatically omitted.
pub fn build_pg_upsert_sql_with_schema(
    schema: &str,
    table: &str,
    columns: &[String],
    primary_keys: &[String],
    row_count: usize,
    mode: WriteMode,
    target_schema: Option<&TableSchema>,
) -> String {
    let writable_indices = filter_pg_writable_column_indices(columns, target_schema);
    let writable_cols: Vec<&str> = writable_indices
        .iter()
        .map(|&i| resolve_pg_col_name(&columns[i], target_schema))
        .collect();

    let fq = format!("{}.{}", escape_pg_ident(schema), escape_pg_ident(table));
    let cols_sql = writable_cols
        .iter()
        .map(|c| escape_pg_ident(c))
        .collect::<Vec<_>>()
        .join(", ");
    let col_casts: Vec<Option<Cow<'static, str>>> = writable_cols
        .iter()
        .map(|c| {
            target_schema
                .and_then(|ts| ts.column(c))
                .and_then(pg_safe_cast_type)
        })
        .collect();
    let mut rows_sql = Vec::with_capacity(row_count);
    let mut idx = 1usize;
    for _ in 0..row_count {
        let mut phs = Vec::with_capacity(writable_cols.len());
        for cast in &col_casts {
            phs.push(pg_param_placeholder(idx, cast.as_deref()));
            idx += 1;
        }
        rows_sql.push(format!("({})", phs.join(", ")));
    }
    let needs_overriding_system_value = target_schema.is_some_and(|ts| {
        writable_cols
            .iter()
            .any(|c| ts.column(c).is_some_and(|col| col.identity_always))
    });
    let overriding_clause = if needs_overriding_system_value {
        " OVERRIDING SYSTEM VALUE"
    } else {
        ""
    };
    let base = format!(
        "INSERT INTO {} ({}){} VALUES {}",
        fq,
        cols_sql,
        overriding_clause,
        rows_sql.join(", ")
    );
    if mode == WriteMode::Append || primary_keys.is_empty() {
        return base;
    }
    let resolved_pks: Vec<&str> = primary_keys
        .iter()
        .map(|k| resolve_pg_col_name(k, target_schema))
        .collect();
    let pk_sql = resolved_pks
        .iter()
        .map(|k| escape_pg_ident(k))
        .collect::<Vec<_>>()
        .join(", ");
    let non_pks: Vec<&str> = writable_cols
        .into_iter()
        .filter(|c| !resolved_pks.iter().any(|pk| pk.eq_ignore_ascii_case(c)))
        .collect();
    if non_pks.is_empty() {
        format!("{} ON CONFLICT ({}) DO NOTHING", base, pk_sql)
    } else {
        let updates = non_pks
            .iter()
            .map(|c| {
                let id = escape_pg_ident(c);
                format!("{0} = EXCLUDED.{0}", id)
            })
            .collect::<Vec<_>>()
            .join(", ");
        format!("{} ON CONFLICT ({}) DO UPDATE SET {}", base, pk_sql, updates)
    }
}

/// Schema-aware PostgreSQL single- or multi-row DELETE SQL builder using consistent type casts
/// (including `decode($n::text, 'hex')` for `bytea` primary keys).
pub fn build_pg_delete_sql_with_schema(
    schema: &str,
    table: &str,
    primary_keys: &[String],
    row_count: usize,
    target_schema: Option<&TableSchema>,
) -> String {
    let fq = format!("{}.{}", escape_pg_ident(schema), escape_pg_ident(table));
    let resolved_pks: Vec<&str> = primary_keys
        .iter()
        .map(|k| resolve_pg_col_name(k, target_schema))
        .collect();
    let pk_casts: Vec<Option<Cow<'static, str>>> = resolved_pks
        .iter()
        .map(|k| {
            target_schema
                .and_then(|ts| ts.column(k))
                .and_then(pg_safe_cast_type)
        })
        .collect();

    if row_count <= 1 {
        let where_parts: Vec<String> = resolved_pks
            .iter()
            .enumerate()
            .map(|(i, k)| {
                format!(
                    "{} = {}",
                    escape_pg_ident(k),
                    pg_param_placeholder(i + 1, pk_casts[i].as_deref())
                )
            })
            .collect();
        return format!("DELETE FROM {} WHERE {}", fq, where_parts.join(" AND "));
    }

    let mut idx = 1usize;
    if resolved_pks.len() == 1 {
        let mut phs = Vec::with_capacity(row_count);
        for _ in 0..row_count {
            phs.push(pg_param_placeholder(idx, pk_casts[0].as_deref()));
            idx += 1;
        }
        format!(
            "DELETE FROM {} WHERE {} IN ({})",
            fq,
            escape_pg_ident(resolved_pks[0]),
            phs.join(", ")
        )
    } else {
        let pk_tuple = resolved_pks
            .iter()
            .map(|k| escape_pg_ident(k))
            .collect::<Vec<_>>()
            .join(", ");
        let mut tuples = Vec::with_capacity(row_count);
        for _ in 0..row_count {
            let mut phs = Vec::with_capacity(primary_keys.len());
            for cast in &pk_casts {
                phs.push(pg_param_placeholder(idx, cast.as_deref()));
                idx += 1;
            }
            tuples.push(format!("({})", phs.join(", ")));
        }
        format!(
            "DELETE FROM {} WHERE ({}) IN ({})",
            fq,
            pk_tuple,
            tuples.join(", ")
        )
    }
}

pub(crate) fn normalize_pg_pk_value(val: &CellValue, cast: Option<&str>) -> Option<String> {
    let raw = cell_to_pg_param(val, cast)?;
    let trimmed = raw.trim();
    match cast {
        Some("int2" | "int4" | "int8") => trimmed
            .parse::<i128>()
            .map(|n| n.to_string())
            .ok()
            .or(Some(raw)),
        Some("oid") => trimmed
            .parse::<u128>()
            .map(|n| n.to_string())
            .ok()
            .or(Some(raw)),
        Some("numeric" | "decimal") => canonicalize_pg_decimal_str(trimmed).or(Some(raw)),
        Some("uuid" | "bytea" | "inet" | "cidr" | "macaddr" | "macaddr8") => {
            Some(trimmed.to_ascii_lowercase())
        }
        Some("boolean") => match trimmed.to_ascii_lowercase().as_str() {
            "true" | "t" | "1" | "yes" | "y" | "on" => Some("true".to_string()),
            "false" | "f" | "0" | "no" | "n" | "off" => Some("false".to_string()),
            _ => Some(trimmed.to_ascii_lowercase()),
        },
        Some("timestamp" | "timestamptz") => match parse_pg_timestamp_comparable(trimmed) {
            Some(PgTimestampOrder::Finite(dt)) => {
                Some(dt.to_rfc3339_opts(SecondsFormat::Micros, true))
            }
            Some(PgTimestampOrder::PosInfinity) => Some("infinity".to_string()),
            Some(PgTimestampOrder::NegInfinity) => Some("-infinity".to_string()),
            None => Some(raw),
        },
        _ => Some(raw),
    }
}

pub(crate) fn normalized_pg_pk_tuple(
    row: &RowRecord,
    pks: &[String],
    pk_casts: &[Option<Cow<'static, str>>],
) -> Vec<Option<String>> {
    pks.iter()
        .enumerate()
        .map(|(i, k)| {
            let cast = pk_casts.get(i).and_then(|c| c.as_deref());
            row.get(k).and_then(|v| normalize_pg_pk_value(v, cast))
        })
        .collect()
}

pub(crate) fn is_pg_compatible_table_model(model: Option<&str>) -> bool {
    matches!(model, Some("POSTGRES" | "KINGBASE"))
}

pub(crate) fn should_reintrospect_pg_target_schema(target_schema: Option<&TableSchema>) -> bool {
    match target_schema {
        Some(ts) => {
            ts.columns.is_empty() || !is_pg_compatible_table_model(ts.table_model.as_deref())
        }
        None => true,
    }
}

/// Builds a deterministic PostgreSQL identifier (`<= 63` bytes) for atomic-swap staging table.
pub fn build_pg_staging_table_name(table: &str, run_id: i64) -> String {
    let prefix = format!("__rcdc_s_{}_", run_id.unsigned_abs());
    let max_base = 63usize.saturating_sub(prefix.len());
    let mut base = String::new();
    for ch in table.chars() {
        if base.len() + ch.len_utf8() > max_base {
            break;
        }
        base.push(ch);
    }
    format!("{}{}", prefix, base)
}

/// Derives the paired `<= 63`-byte old-table swap identifier from a staging table name.
pub fn build_pg_old_table_name(staging_table: &str) -> String {
    if let Some(rest) = staging_table.strip_prefix("__rcdc_s_") {
        format!("__rcdc_o_{}", rest)
    } else {
        let prefix = "__rcdc_o_";
        let max_base = 63usize.saturating_sub(prefix.len());
        let mut base = String::new();
        for ch in staging_table.chars() {
            if base.len() + ch.len_utf8() > max_base {
                break;
            }
            base.push(ch);
        }
        format!("{}{}", prefix, base)
    }
}

pub(crate) fn build_pg_staging_resource(target: &ResourceId, run_id: i64) -> ResourceId {
    ResourceId {
        namespace: target.namespace.clone(),
        schema: target.schema.clone(),
        name: build_pg_staging_table_name(&target.name, run_id),
    }
}

/// Builds the staging table `CREATE TABLE ... (LIKE ...)` DDL for PostgreSQL atomic swap.
/// Includes `INCLUDING IDENTITY` and (on PG 12+) `INCLUDING GENERATED`.
pub fn build_pg_create_staging_sql(
    schema: &str,
    target_table: &str,
    staging_table: &str,
    include_generated: bool,
) -> String {
    let sc = escape_pg_ident(schema);
    let stg = escape_pg_ident(staging_table);
    let tgt = escape_pg_ident(target_table);
    if include_generated {
        format!(
            "DROP TABLE IF EXISTS {sc}.{stg}; CREATE TABLE {sc}.{stg} (LIKE {sc}.{tgt} INCLUDING DEFAULTS INCLUDING CONSTRAINTS INCLUDING INDEXES INCLUDING IDENTITY INCLUDING GENERATED);"
        )
    } else {
        format!(
            "DROP TABLE IF EXISTS {sc}.{stg}; CREATE TABLE {sc}.{stg} (LIKE {sc}.{tgt} INCLUDING DEFAULTS INCLUDING CONSTRAINTS INCLUDING INDEXES INCLUDING IDENTITY);"
        )
    }
}

/// Finds `SERIAL`/`BIGSERIAL` (`deptype = 'a'`) sequences owned by `old_table` so they can be
/// transferred to the newly swapped target table before `DROP TABLE old_table`.
pub(crate) const PG_OWNED_SEQUENCES_SQL: &str = "\
SELECT sn.nspname::text, sc.relname::text, a.attname::text \
FROM pg_depend d \
JOIN pg_class sc ON sc.oid = d.objid AND sc.relkind = 'S' \
JOIN pg_namespace sn ON sn.oid = sc.relnamespace \
JOIN pg_class tc ON tc.oid = d.refobjid \
JOIN pg_namespace tn ON tn.oid = tc.relnamespace \
JOIN pg_attribute a ON a.attrelid = d.refobjid AND a.attnum = d.refobjsubid \
WHERE d.deptype = 'a' AND tn.nspname = $1 AND tc.relname = $2";

/// Builds an `ALTER SEQUENCE ... OWNED BY ...` statement to transfer sequence ownership during swap.
pub fn build_pg_reown_sequence_sql(
    seq_schema: &str,
    seq_name: &str,
    target_schema: &str,
    target_table: &str,
    col_name: &str,
) -> String {
    format!(
        "ALTER SEQUENCE {}.{} OWNED BY {}.{}.{}",
        escape_pg_ident(seq_schema),
        escape_pg_ident(seq_name),
        escape_pg_ident(target_schema),
        escape_pg_ident(target_table),
        escape_pg_ident(col_name),
    )
}

/// Builds the transactional DDL statements for PostgreSQL atomic table swap.
pub fn build_pg_atomic_swap_sql(schema: &str, target_table: &str, staging_table: &str) -> Vec<String> {
    let old_table = build_pg_old_table_name(staging_table);
    let sc = escape_pg_ident(schema);
    let tgt = escape_pg_ident(target_table);
    let stg = escape_pg_ident(staging_table);
    let old = escape_pg_ident(&old_table);
    vec![
        format!("DROP TABLE IF EXISTS {}.{}", sc, old),
        format!("ALTER TABLE {}.{} RENAME TO {}", sc, tgt, old),
        format!("ALTER TABLE {}.{} RENAME TO {}", sc, stg, tgt),
        format!("DROP TABLE {}.{}", sc, old),
    ]
}

#[async_trait]
impl BatchSink for PostgresConnector {
    async fn prepare_target(
        &self,
        resource: &ResourceId,
        truncate_before_write: bool,
        pre_sql: Option<&str>,
    ) -> Result<()> {
        let client = self.connect().await?;
        if let Some(sql) = pre_sql.map(str::trim).filter(|s| !s.is_empty()) {
            tokio::time::timeout(self.timeout, client.batch_execute(sql))
                .await
                .map_err(|_| anyhow!("PostgreSQL pre_sql timed out"))??;
        }
        if truncate_before_write {
            let schema = self.resolve_schema(resource);
            tokio::time::timeout(
                self.timeout,
                client.batch_execute(&format!(
                    "TRUNCATE TABLE {}.{}",
                    escape_pg_ident(&schema),
                    escape_pg_ident(&resource.name)
                )),
            )
            .await
            .map_err(|_| anyhow!("PostgreSQL TRUNCATE timed out"))??;
        }
        Ok(())
    }

    async fn write_batch(
        &self,
        resource: &ResourceId,
        events: &[(DmlOp, RowRecord)],
        mode: WriteMode,
        target_schema: Option<&TableSchema>,
        isolate_dirty: bool,
    ) -> Result<SinkWriteOutcome> {
        if events.is_empty() {
            return Ok(SinkWriteOutcome::default());
        }
        let mut client = self.take_or_connect_write_client().await?;
        let schema = self.resolve_schema(resource);
        let fetched_schema: Option<TableSchema> = if should_reintrospect_pg_target_schema(target_schema)
        {
            self.introspect_schema(resource).await.ok()
        } else {
            None
        };
        let eff_schema: Option<&TableSchema> = fetched_schema.as_ref().or_else(|| {
            target_schema.filter(|ts| is_pg_compatible_table_model(ts.table_model.as_deref()))
        });
        let pks: Vec<String> = eff_schema
            .map(|s| {
                if !s.primary_keys.is_empty() {
                    s.primary_keys.clone()
                } else {
                    s.unique_keys.first().cloned().unwrap_or_default()
                }
            })
            .unwrap_or_default();

        if mode != WriteMode::Append
            && pks.is_empty()
            && events
                .iter()
                .any(|(op, _)| matches!(op, DmlOp::Update | DmlOp::Delete))
        {
            return Err(anyhow!(
                "FATAL_POLICY_ERROR: PostgreSQL 目标表 {}.{} 缺少主键或非空唯一键，无法在 {:?} 模式下安全执行 UPDATE/DELETE 事件（请为主表添加主键/唯一键或改用 Append 模式）",
                schema,
                resource.name,
                mode
            ));
        }

        let mut tx = tokio::time::timeout(self.timeout, client.transaction())
            .await
            .map_err(|_| anyhow!("PostgreSQL BEGIN transaction timed out"))??;

        let mut written = 0u64;
        let mut bytes_written = 0u64;
        let mut dirty_rows: Vec<(RowRecord, String)> = Vec::new();
        let timeout = self.timeout;

        let pk_casts: Vec<Option<Cow<'static, str>>> = pks
            .iter()
            .map(|k| {
                eff_schema
                    .and_then(|ts| ts.column(k))
                    .and_then(pg_safe_cast_type)
            })
            .collect();

        // Group events into contiguous order-preserving runs: Delete vs Upsert/Insert with identical columns.
        let mut pos = 0usize;
        while pos < events.len() {
            let (first_op, first_row) = &events[pos];
            if *first_op == DmlOp::Delete {
                let start = pos;
                while pos < events.len() && events[pos].0 == DmlOp::Delete {
                    pos += 1;
                }
                if mode == WriteMode::Append || pks.is_empty() {
                    continue;
                }
                let del_run = &events[start..pos];
                let max_rows = (PG_MAX_PARAMS_PER_BATCH / pks.len().max(1)).max(1);
                for chunk in del_run.chunks(max_rows) {
                    let del_sql = build_pg_delete_sql_with_schema(
                        &schema,
                        &resource.name,
                        &pks,
                        chunk.len(),
                        eff_schema,
                    );
                    let mut pk_vals: Vec<Option<String>> =
                        Vec::with_capacity(chunk.len() * pks.len());
                    for (_, row) in chunk {
                        for (k, cast) in pks.iter().zip(pk_casts.iter()) {
                            let val = row
                                .get(k)
                                .and_then(|v| cell_to_pg_param(v, cast.as_deref()));
                            if let Some(ref s) = val {
                                bytes_written += s.len() as u64;
                            }
                            pk_vals.push(val);
                        }
                    }
                    let params: Vec<&(dyn ToSql + Sync)> =
                        pk_vals.iter().map(|v| v as &(dyn ToSql + Sync)).collect();

                    if !isolate_dirty {
                        tokio::time::timeout(timeout, tx.execute(&del_sql, &params))
                            .await
                            .map_err(|_| anyhow!("PostgreSQL batch DELETE timed out"))??;
                        written += chunk.len() as u64;
                    } else {
                        let sp = tokio::time::timeout(timeout, tx.savepoint("rcdc_del_batch"))
                            .await
                            .map_err(|_| anyhow!("PostgreSQL SAVEPOINT timed out"))??;
                        match tokio::time::timeout(timeout, sp.execute(&del_sql, &params)).await {
                            Ok(Ok(_)) => {
                                tokio::time::timeout(timeout, sp.commit())
                                    .await
                                    .map_err(|_| {
                                        anyhow!("PostgreSQL RELEASE SAVEPOINT timed out")
                                    })??;
                                written += chunk.len() as u64;
                            }
                            Ok(Err(e)) if is_pg_deterministic_dirty_error(&e) => {
                                tokio::time::timeout(timeout, sp.rollback())
                                    .await
                                    .map_err(|_| {
                                        anyhow!("PostgreSQL ROLLBACK TO SAVEPOINT timed out")
                                    })??;
                                let single_sql = build_pg_delete_sql_with_schema(
                                    &schema,
                                    &resource.name,
                                    &pks,
                                    1,
                                    eff_schema,
                                );
                                for (_, row) in chunk {
                                    let row_sp = tokio::time::timeout(
                                        timeout,
                                        tx.savepoint("rcdc_del_row"),
                                    )
                                    .await
                                    .map_err(|_| {
                                        anyhow!("PostgreSQL row SAVEPOINT timed out")
                                    })??;
                                    let row_vals: Vec<Option<String>> = pks
                                        .iter()
                                        .zip(pk_casts.iter())
                                        .map(|(k, cast)| {
                                            row.get(k)
                                                .and_then(|v| cell_to_pg_param(v, cast.as_deref()))
                                        })
                                        .collect();
                                    let row_params: Vec<&(dyn ToSql + Sync)> = row_vals
                                        .iter()
                                        .map(|v| v as &(dyn ToSql + Sync))
                                        .collect();
                                    match tokio::time::timeout(
                                        timeout,
                                        row_sp.execute(&single_sql, &row_params),
                                    )
                                    .await
                                    {
                                        Ok(Ok(_)) => {
                                            tokio::time::timeout(timeout, row_sp.commit())
                                                .await
                                                .map_err(|_| {
                                                    anyhow!(
                                                        "PostgreSQL row RELEASE SAVEPOINT timed out"
                                                    )
                                                })??;
                                            written += 1;
                                        }
                                        Ok(Err(row_err))
                                            if is_pg_deterministic_dirty_error(&row_err) =>
                                        {
                                            tokio::time::timeout(timeout, row_sp.rollback())
                                                .await
                                                .map_err(|_| {
                                                    anyhow!(
                                                        "PostgreSQL row ROLLBACK TO SAVEPOINT timed out"
                                                    )
                                                })??;
                                            dirty_rows.push((row.clone(), row_err.to_string()));
                                        }
                                        Ok(Err(row_err)) => return Err(row_err.into()),
                                        Err(_) => {
                                            return Err(anyhow!(
                                                "PostgreSQL single-row DELETE timed out"
                                            ));
                                        }
                                    }
                                }
                            }
                            Ok(Err(e)) => return Err(e.into()),
                            Err(_) => return Err(anyhow!("PostgreSQL batch DELETE timed out")),
                        }
                    }
                }
                continue;
            }

            // Contiguous non-Delete run with matching column order.
            let run_cols = &first_row.columns;
            let start = pos;
            while pos < events.len()
                && events[pos].0 != DmlOp::Delete
                && events[pos].1.columns == *run_cols
            {
                pos += 1;
            }
            let upsert_run = &events[start..pos];
            let writable_indices = filter_pg_writable_column_indices(run_cols, eff_schema);
            if writable_indices.is_empty() {
                continue;
            }
            let writable_cols: Vec<String> = writable_indices
                .iter()
                .map(|&i| run_cols[i].clone())
                .collect();
            let col_count = writable_cols.len().max(1);
            let max_rows = (PG_MAX_PARAMS_PER_BATCH / col_count).max(1);
            let col_casts: Vec<Option<Cow<'static, str>>> = writable_cols
                .iter()
                .map(|c| {
                    eff_schema
                        .and_then(|ts| ts.column(c))
                        .and_then(pg_safe_cast_type)
                })
                .collect();

            // Split sub-batches on parameter limit AND type-normalized duplicate PKs
            // (PG forbids same PK twice in one ON CONFLICT DO UPDATE).
            let check_dup_pk = mode != WriteMode::Append && !pks.is_empty();
            let mut sub_start = 0usize;
            while sub_start < upsert_run.len() {
                let mut seen_pks: HashSet<Vec<Option<String>>> = HashSet::new();
                let mut sub_end = sub_start;
                while sub_end < upsert_run.len() && (sub_end - sub_start) < max_rows {
                    if check_dup_pk {
                        let key_tuple =
                            normalized_pg_pk_tuple(&upsert_run[sub_end].1, &pks, &pk_casts);
                        if !seen_pks.insert(key_tuple) && sub_end > sub_start {
                            break;
                        }
                    }
                    sub_end += 1;
                }
                let chunk = &upsert_run[sub_start..sub_end];
                sub_start = sub_end;

                let sql = build_pg_upsert_sql_with_schema(
                    &schema,
                    &resource.name,
                    &writable_cols,
                    &pks,
                    chunk.len(),
                    mode,
                    eff_schema,
                );
                let mut str_vals: Vec<Option<String>> =
                    Vec::with_capacity(chunk.len() * writable_cols.len());
                for (_, row) in chunk {
                    for (&col_idx, cast) in writable_indices.iter().zip(col_casts.iter()) {
                        let v = row.values.get(col_idx).unwrap_or(&CellValue::Null);
                        let encoded = cell_to_pg_param(v, cast.as_deref());
                        if let (Some(c), Some(ref s)) = (cast.as_deref(), &encoded) {
                            if is_pg_range_cast(Some(c)) {
                                if let Err(msg) = validate_pg_range_literal(c, s) {
                                    if !isolate_dirty {
                                        return Err(anyhow!(msg));
                                    }
                                }
                            }
                            bytes_written += s.len() as u64;
                        }
                        str_vals.push(encoded);
                    }
                }
                let params: Vec<&(dyn ToSql + Sync)> =
                    str_vals.iter().map(|v| v as &(dyn ToSql + Sync)).collect();

                if !isolate_dirty {
                    if chunk.len() > 1 && check_dup_pk {
                        let sp = tokio::time::timeout(timeout, tx.savepoint("rcdc_ins_batch"))
                            .await
                            .map_err(|_| anyhow!("PostgreSQL SAVEPOINT timed out"))??;
                        match tokio::time::timeout(timeout, sp.execute(&sql, &params)).await {
                            Ok(Ok(_)) => {
                                tokio::time::timeout(timeout, sp.commit())
                                    .await
                                    .map_err(|_| {
                                        anyhow!("PostgreSQL RELEASE SAVEPOINT timed out")
                                    })??;
                                written += chunk.len() as u64;
                            }
                            Ok(Err(e)) if is_pg_cardinality_violation(&e) => {
                                tokio::time::timeout(timeout, sp.rollback())
                                    .await
                                    .map_err(|_| {
                                        anyhow!("PostgreSQL ROLLBACK TO SAVEPOINT timed out")
                                    })??;
                                let single_sql = build_pg_upsert_sql_with_schema(
                                    &schema,
                                    &resource.name,
                                    &writable_cols,
                                    &pks,
                                    1,
                                    mode,
                                    eff_schema,
                                );
                                for (_, row) in chunk {
                                    let row_vals: Vec<Option<String>> = writable_indices
                                        .iter()
                                        .zip(col_casts.iter())
                                        .map(|(&col_idx, cast)| {
                                            let v = row
                                                .values
                                                .get(col_idx)
                                                .unwrap_or(&CellValue::Null);
                                            cell_to_pg_param(v, cast.as_deref())
                                        })
                                        .collect();
                                    let row_params: Vec<&(dyn ToSql + Sync)> = row_vals
                                        .iter()
                                        .map(|v| v as &(dyn ToSql + Sync))
                                        .collect();
                                    tokio::time::timeout(
                                        timeout,
                                        tx.execute(&single_sql, &row_params),
                                    )
                                    .await
                                    .map_err(|_| {
                                        anyhow!("PostgreSQL sequential UPSERT timed out")
                                    })??;
                                    written += 1;
                                }
                            }
                            Ok(Err(e)) => return Err(e.into()),
                            Err(_) => return Err(anyhow!("PostgreSQL batch UPSERT timed out")),
                        }
                    } else {
                        tokio::time::timeout(timeout, tx.execute(&sql, &params))
                            .await
                            .map_err(|_| anyhow!("PostgreSQL batch UPSERT timed out"))??;
                        written += chunk.len() as u64;
                    }
                } else {
                    let sp = tokio::time::timeout(timeout, tx.savepoint("rcdc_ins_batch"))
                        .await
                        .map_err(|_| anyhow!("PostgreSQL SAVEPOINT timed out"))??;
                    match tokio::time::timeout(timeout, sp.execute(&sql, &params)).await {
                        Ok(Ok(_)) => {
                            tokio::time::timeout(timeout, sp.commit())
                                .await
                                .map_err(|_| {
                                    anyhow!("PostgreSQL RELEASE SAVEPOINT timed out")
                                })??;
                            written += chunk.len() as u64;
                        }
                        Ok(Err(e))
                            if is_pg_deterministic_dirty_error(&e)
                                || (chunk.len() > 1 && is_pg_cardinality_violation(&e)) =>
                        {
                            tokio::time::timeout(timeout, sp.rollback())
                                .await
                                .map_err(|_| {
                                    anyhow!("PostgreSQL ROLLBACK TO SAVEPOINT timed out")
                                })??;
                            let single_sql = build_pg_upsert_sql_with_schema(
                                &schema,
                                &resource.name,
                                &writable_cols,
                                &pks,
                                1,
                                mode,
                                eff_schema,
                            );
                            for (_, row) in chunk {
                                let row_sp = tokio::time::timeout(
                                    timeout,
                                    tx.savepoint("rcdc_ins_row"),
                                )
                                .await
                                .map_err(|_| {
                                    anyhow!("PostgreSQL row SAVEPOINT timed out")
                                })??;
                                let row_vals: Vec<Option<String>> = writable_indices
                                    .iter()
                                    .zip(col_casts.iter())
                                    .map(|(&col_idx, cast)| {
                                        let v =
                                            row.values.get(col_idx).unwrap_or(&CellValue::Null);
                                        cell_to_pg_param(v, cast.as_deref())
                                    })
                                    .collect();
                                let row_params: Vec<&(dyn ToSql + Sync)> = row_vals
                                    .iter()
                                    .map(|v| v as &(dyn ToSql + Sync))
                                    .collect();
                                match tokio::time::timeout(
                                    timeout,
                                    row_sp.execute(&single_sql, &row_params),
                                )
                                .await
                                {
                                    Ok(Ok(_)) => {
                                        tokio::time::timeout(timeout, row_sp.commit())
                                            .await
                                            .map_err(|_| {
                                                anyhow!(
                                                    "PostgreSQL row RELEASE SAVEPOINT timed out"
                                                )
                                            })??;
                                        written += 1;
                                    }
                                    Ok(Err(row_err))
                                        if is_pg_deterministic_dirty_error(&row_err) =>
                                    {
                                        tokio::time::timeout(timeout, row_sp.rollback())
                                            .await
                                            .map_err(|_| {
                                                anyhow!(
                                                    "PostgreSQL row ROLLBACK TO SAVEPOINT timed out"
                                                )
                                            })??;
                                        dirty_rows.push((row.clone(), row_err.to_string()));
                                    }
                                    Ok(Err(row_err)) => return Err(row_err.into()),
                                    Err(_) => {
                                        return Err(anyhow!(
                                            "PostgreSQL single-row UPSERT timed out"
                                        ));
                                    }
                                }
                            }
                        }
                        Ok(Err(e)) => return Err(e.into()),
                        Err(_) => return Err(anyhow!("PostgreSQL batch UPSERT timed out")),
                    }
                }
            }
        }

        tokio::time::timeout(timeout, tx.commit())
            .await
            .map_err(|_| anyhow!("PostgreSQL COMMIT timed out"))??;
        self.return_write_client(client).await;

        Ok(SinkWriteOutcome {
            written_rows: written,
            bytes_written,
            filtered_rows: 0,
            dirty_rows,
            extra_error_url: None,
        })
    }

    async fn finalize_target(
        &self,
        _resource: &ResourceId,
        post_sql: Option<&str>,
    ) -> Result<()> {
        if let Some(sql) = post_sql.map(str::trim).filter(|s| !s.is_empty()) {
            let client = self.connect().await?;
            tokio::time::timeout(self.timeout, client.batch_execute(sql))
                .await
                .map_err(|_| anyhow!("PostgreSQL post_sql timed out"))??;
        }
        Ok(())
    }

    fn supports_atomic_swap(&self) -> bool {
        true
    }

    async fn begin_atomic_swap(
        &self,
        target: &ResourceId,
        run_id: i64,
        pre_sql: Option<&str>,
    ) -> Result<ResourceId> {
        let client = self.connect().await?;
        if let Some(sql) = pre_sql.map(str::trim).filter(|s| !s.is_empty()) {
            tokio::time::timeout(self.timeout, client.batch_execute(sql))
                .await
                .map_err(|_| anyhow!("PostgreSQL pre_sql timed out"))??;
        }
        let schema = self.resolve_schema(target);
        // Atomic swap creates a LIKE staging table and drops the old table after RENAME;
        // refuse if foreign-key constraints or user triggers exist on the live table so we never
        // silently strip constraints/triggers or fail mid-commit on incoming FKs.
        let fk_row = tokio::time::timeout(
            self.timeout,
            client.query_one(
                "SELECT COUNT(*) \
                 FROM pg_constraint con \
                 JOIN pg_class c ON c.oid = con.conrelid OR c.oid = con.confrelid \
                 JOIN pg_namespace n ON n.oid = c.relnamespace \
                 WHERE con.contype = 'f' AND n.nspname = $1 AND c.relname = $2",
                &[&schema, &target.name],
            ),
        )
        .await
        .map_err(|_| anyhow!("PostgreSQL atomic swap foreign-key check timed out"))??;
        let fk_count: i64 = fk_row.get(0);
        if fk_count > 0 {
            return Err(anyhow!(
                "FATAL_POLICY_ERROR: PostgreSQL 表 {}.{} 存在 {} 个外键约束，原子切表 (atomic swap) 会破坏或阻断外键关系，请改用常规覆写模式",
                schema,
                target.name,
                fk_count
            ));
        }
        let trig_row = tokio::time::timeout(
            self.timeout,
            client.query_one(
                "SELECT COUNT(*) \
                 FROM pg_trigger tg \
                 JOIN pg_class c ON c.oid = tg.tgrelid \
                 JOIN pg_namespace n ON n.oid = c.relnamespace \
                 WHERE NOT tg.tgisinternal AND n.nspname = $1 AND c.relname = $2",
                &[&schema, &target.name],
            ),
        )
        .await
        .map_err(|_| anyhow!("PostgreSQL atomic swap trigger check timed out"))??;
        let trig_count: i64 = trig_row.get(0);
        if trig_count > 0 {
            return Err(anyhow!(
                "FATAL_POLICY_ERROR: PostgreSQL 表 {}.{} 存在 {} 个用户触发器，原子切表 (atomic swap) 不会迁移触发器，请改用常规覆写模式",
                schema,
                target.name,
                trig_count
            ));
        }
        let staging_res = build_pg_staging_resource(target, run_id);
        let staging_name = &staging_res.name;
        let ddl = build_pg_create_staging_sql(&schema, &target.name, staging_name, true);
        let first_res = tokio::time::timeout(self.timeout, client.batch_execute(&ddl))
            .await
            .map_err(|_| anyhow!("PostgreSQL atomic swap CREATE staging table timed out"))?;
        if let Err(err) = first_res {
            // PostgreSQL < 12 does not support `INCLUDING GENERATED` in `CREATE TABLE ... (LIKE ...)`.
            let is_pg_lt_12_syntax = err.code().is_some_and(|c| c.code() == "42601");
            if is_pg_lt_12_syntax {
                let fallback_ddl =
                    build_pg_create_staging_sql(&schema, &target.name, staging_name, false);
                tokio::time::timeout(self.timeout, client.batch_execute(&fallback_ddl))
                    .await
                    .map_err(|_| {
                        anyhow!("PostgreSQL atomic swap CREATE staging table fallback timed out")
                    })??;
            } else {
                return Err(err.into());
            }
        }
        Ok(staging_res)
    }

    async fn commit_atomic_swap(
        &self,
        target: &ResourceId,
        staging: &ResourceId,
        post_sql: Option<&str>,
    ) -> Result<()> {
        let mut client = self.connect().await?;
        let schema = self.resolve_schema(target);
        let old_table = build_pg_old_table_name(&staging.name);
        let stmts = build_pg_atomic_swap_sql(&schema, &target.name, &staging.name);
        let tx = tokio::time::timeout(self.timeout, client.transaction())
            .await
            .map_err(|_| anyhow!("PostgreSQL atomic swap BEGIN timed out"))??;
        // 1. DROP IF EXISTS old, RENAME tgt -> old, RENAME stg -> tgt
        for sql in &stmts[..3] {
            tokio::time::timeout(self.timeout, tx.batch_execute(sql))
                .await
                .map_err(|_| anyhow!("PostgreSQL atomic swap statement timed out: {}", sql))??;
        }
        // 2. Re-own SERIAL/BIGSERIAL sequences from old -> tgt before dropping old
        let seq_rows = tokio::time::timeout(
            self.timeout,
            tx.query(PG_OWNED_SEQUENCES_SQL, &[&schema, &old_table]),
        )
        .await
        .map_err(|_| anyhow!("PostgreSQL atomic swap sequence ownership lookup timed out"))??;
        for row in seq_rows {
            let seq_schema: String = row.get(0);
            let seq_name: String = row.get(1);
            let col_name: String = row.get(2);
            let alter_seq = build_pg_reown_sequence_sql(
                &seq_schema,
                &seq_name,
                &schema,
                &target.name,
                &col_name,
            );
            tokio::time::timeout(self.timeout, tx.batch_execute(&alter_seq))
                .await
                .map_err(|_| {
                    anyhow!(
                        "PostgreSQL atomic swap ALTER SEQUENCE OWNED BY timed out: {}",
                        alter_seq
                    )
                })??;
        }
        // 3. DROP old table now that dependent sequences belong to the new target table
        for sql in &stmts[3..] {
            tokio::time::timeout(self.timeout, tx.batch_execute(sql))
                .await
                .map_err(|_| anyhow!("PostgreSQL atomic swap statement timed out: {}", sql))??;
        }
        tokio::time::timeout(self.timeout, tx.commit())
            .await
            .map_err(|_| anyhow!("PostgreSQL atomic swap COMMIT timed out"))??;
        if let Some(sql) = post_sql.map(str::trim).filter(|s| !s.is_empty()) {
            tokio::time::timeout(self.timeout, client.batch_execute(sql))
                .await
                .map_err(|_| anyhow!("PostgreSQL post_sql timed out"))??;
        }
        Ok(())
    }

    async fn abort_atomic_swap(
        &self,
        target: &ResourceId,
        staging: &ResourceId,
    ) -> Result<()> {
        let client = self.connect().await?;
        let schema = self.resolve_schema(target);
        let ddl = format!(
            "DROP TABLE IF EXISTS {}.{}",
            escape_pg_ident(&schema),
            escape_pg_ident(&staging.name)
        );
        let _ = tokio::time::timeout(self.timeout, client.batch_execute(&ddl)).await;
        Ok(())
    }
}
