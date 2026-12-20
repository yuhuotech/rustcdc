use crate::catalog::{introspect_table_on_client, split_ddl_statements};
use crate::types::{
    cell_to_sql_value, escape_sqlite_ident, find_col, find_row_value, is_deterministic_dirty_error,
};
use crate::wire::RustSqlWireClient;
use crate::RustSqlConnector;
use anyhow::{anyhow, Result};
use async_trait::async_trait;
use std::collections::HashSet;
use rustcdc_connector_api::{BatchSink, SinkWriteOutcome};
use rustcdc_protocol::{CellValue, DmlOp, ResourceId, RowRecord, WriteMode};
use rustcdc_schema::TableSchema;

/// SQLite default `SQLITE_MAX_VARIABLE_NUMBER` is 32766; keep safe margin.
const SQLITE_MAX_PARAMS_PER_STMT: usize = 30_000;

/// Build a multi-row parameterized SQLite INSERT / UPSERT statement.
pub fn build_rustsql_upsert_sql(
    table: &str,
    columns: &[String],
    primary_keys: &[String],
    row_count: usize,
    mode: WriteMode,
) -> String {
    let tbl_id = escape_sqlite_ident(table);
    let cols_sql = columns
        .iter()
        .map(|c| escape_sqlite_ident(c))
        .collect::<Vec<_>>()
        .join(", ");
    let single_row = format!(
        "({})",
        std::iter::repeat_n("?", columns.len())
            .collect::<Vec<_>>()
            .join(", ")
    );
    let rows_sql = std::iter::repeat_n(single_row.as_str(), row_count)
        .collect::<Vec<_>>()
        .join(", ");

    let insert_kw = if mode == WriteMode::Replace && primary_keys.is_empty() {
        "INSERT OR REPLACE INTO"
    } else {
        "INSERT INTO"
    };
    let base = format!("{} {} ({}) VALUES {}", insert_kw, tbl_id, cols_sql, rows_sql);

    if mode == WriteMode::Append || primary_keys.is_empty() {
        return base;
    }

    let pk_sql = primary_keys
        .iter()
        .map(|k| escape_sqlite_ident(k))
        .collect::<Vec<_>>()
        .join(", ");

    let matched_pk_indices: HashSet<usize> = primary_keys
        .iter()
        .filter_map(|pk| {
            columns
                .iter()
                .position(|c| c == pk)
                .or_else(|| columns.iter().position(|c| c.eq_ignore_ascii_case(pk)))
        })
        .collect();
    let non_pks: Vec<&String> = columns
        .iter()
        .enumerate()
        .filter(|(idx, _)| !matched_pk_indices.contains(idx))
        .map(|(_, c)| c)
        .collect();

    if non_pks.is_empty() {
        format!("{} ON CONFLICT ({}) DO NOTHING", base, pk_sql)
    } else {
        let updates = non_pks
            .iter()
            .map(|c| {
                let id = escape_sqlite_ident(c);
                format!("{0} = excluded.{0}", id)
            })
            .collect::<Vec<_>>()
            .join(", ");
        format!("{} ON CONFLICT ({}) DO UPDATE SET {}", base, pk_sql, updates)
    }
}

/// Build a single- or multi-row parameterized SQLite DELETE statement.
pub fn build_rustsql_delete_sql(table: &str, primary_keys: &[String], row_count: usize) -> String {
    let tbl_id = escape_sqlite_ident(table);
    if row_count <= 1 {
        let cond = primary_keys
            .iter()
            .map(|k| format!("{} = ?", escape_sqlite_ident(k)))
            .collect::<Vec<_>>()
            .join(" AND ");
        return format!("DELETE FROM {} WHERE {}", tbl_id, cond);
    }
    if primary_keys.len() == 1 {
        let phs = std::iter::repeat_n("?", row_count)
            .collect::<Vec<_>>()
            .join(", ");
        return format!(
            "DELETE FROM {} WHERE {} IN ({})",
            tbl_id,
            escape_sqlite_ident(&primary_keys[0]),
            phs
        );
    }
    let pk_tuple = primary_keys
        .iter()
        .map(|k| escape_sqlite_ident(k))
        .collect::<Vec<_>>()
        .join(", ");
    let row_ph = format!(
        "({})",
        std::iter::repeat_n("?", primary_keys.len())
            .collect::<Vec<_>>()
            .join(", ")
    );
    let tuples = std::iter::repeat_n(row_ph.as_str(), row_count)
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        "DELETE FROM {} WHERE ({}) IN (VALUES {})",
        tbl_id, pk_tuple, tuples
    )
}

const MAX_INSERT_PAYLOAD_BYTES: usize = 16 * 1024 * 1024;

fn estimate_cell_payload_bytes(v: &CellValue) -> usize {
    match v {
        CellValue::Null => 1,
        CellValue::Bool(_) => 2,
        CellValue::Int(_) | CellValue::UInt(_) | CellValue::Float(_) => 9,
        CellValue::String(s) | CellValue::Decimal(s) => 5usize.saturating_add(s.len()),
        CellValue::Bytes(b) => 5usize.saturating_add(b.len()),
        CellValue::Json(j) => 5usize.saturating_add(j.to_string().len()),
        CellValue::Array(items) => items.iter().fold(8usize, |acc, item| {
            acc.saturating_add(estimate_cell_payload_bytes(item))
        }),
        CellValue::Map(entries) => entries.iter().fold(8usize, |acc, (k, val)| {
            acc.saturating_add(k.len())
                .saturating_add(estimate_cell_payload_bytes(val))
        }),
    }
}

fn estimate_row_payload_bytes(row: &RowRecord) -> usize {
    row.values.iter().fold(16usize, |acc, v| {
        acc.saturating_add(estimate_cell_payload_bytes(v))
    })
}

#[async_trait]
impl BatchSink for RustSqlConnector {
    async fn prepare_target(
        &self,
        resource: &ResourceId,
        truncate_before_write: bool,
        pre_sql: Option<&str>,
    ) -> Result<()> {
        if !truncate_before_write && pre_sql.map(str::trim).unwrap_or("").is_empty() {
            return Ok(());
        }
        let db = self.resolve_db_name(&resource.namespace);
        let mut guard = self.sink_conn.lock().await;
        let mut client = self.take_or_connect_cached(&mut guard, &db).await?;
        if truncate_before_write {
            let sql = format!("DELETE FROM {}", escape_sqlite_ident(&resource.name));
            client.execute(&sql, &[]).await?;
        }
        if let Some(pre) = pre_sql.map(str::trim).filter(|s| !s.is_empty()) {
            for stmt in split_ddl_statements(pre) {
                client.execute(&stmt, &[]).await?;
            }
        }
        *guard = Some(client);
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
        let db = self.resolve_db_name(&resource.namespace);
        let mut guard = self.sink_conn.lock().await;
        let mut client = self.take_or_connect_cached(&mut guard, &db).await?;

        let resolved_schema: Option<TableSchema> = match target_schema {
            Some(ts) if !ts.columns.is_empty() => Some(ts.clone()),
            _ => match introspect_table_on_client(&mut client, &db, &resource.name, None).await {
                Ok(ts) => Some(ts),
                Err(e) if mode != WriteMode::Append => {
                    return Err(e.context(format!(
                        "RustSQL 写入模式 {:?} 需要探测目标表 {}.{} 主键信息失败",
                        mode, db, resource.name
                    )));
                }
                Err(_) => None,
            },
        };
        let schema_ref = resolved_schema.as_ref();
        let primary_keys: Vec<String> = schema_ref
            .map(|ts| ts.primary_keys.clone())
            .unwrap_or_default();

        // Partition into ordered contiguous runs of writes vs deletes so exact per-key ordering holds.
        let mut outcome = SinkWriteOutcome::default();
        execute_events_in_tx(
            &mut client,
            &resource.name,
            events,
            mode,
            &primary_keys,
            schema_ref,
            isolate_dirty,
            &mut outcome,
        )
        .await?;

        // Return connection to cache ONLY after COMMIT succeeded cleanly (cancel-safe & leak-free).
        *guard = Some(client);
        Ok(outcome)
    }

    async fn finalize_target(
        &self,
        resource: &ResourceId,
        post_sql: Option<&str>,
    ) -> Result<()> {
        let has_post = post_sql.map(str::trim).is_some_and(|s| !s.is_empty());
        if !has_post && !self.cfg.optimize_after_load {
            return Ok(());
        }
        let db = self.resolve_db_name(&resource.namespace);
        let mut guard = self.sink_conn.lock().await;
        let mut client = self.take_or_connect_cached(&mut guard, &db).await?;
        if let Some(post) = post_sql.map(str::trim).filter(|s| !s.is_empty()) {
            for stmt in split_ddl_statements(post) {
                client.execute(&stmt, &[]).await?;
            }
        }
        if self.cfg.optimize_after_load {
            let opt_sql = format!("OPTIMIZE TABLE {}", escape_sqlite_ident(&resource.name));
            client.execute(&opt_sql, &[]).await?;
        }
        *guard = Some(client);
        Ok(())
    }
}

#[allow(clippy::too_many_arguments)]
async fn execute_events_in_tx(
    client: &mut RustSqlWireClient,
    table: &str,
    events: &[(DmlOp, RowRecord)],
    mode: WriteMode,
    primary_keys: &[String],
    target_schema: Option<&TableSchema>,
    isolate_dirty: bool,
    outcome: &mut SinkWriteOutcome,
) -> Result<()> {
    client.execute("BEGIN IMMEDIATE", &[]).await?;

    let mut idx = 0usize;
    while idx < events.len() {
        let is_del = events[idx].0 == DmlOp::Delete;
        let start = idx;
        while idx < events.len() && (events[idx].0 == DmlOp::Delete) == is_del {
            idx += 1;
        }
        let slice = &events[start..idx];

        let seg_res = if is_del {
            apply_delete_segment(
                client,
                table,
                slice,
                primary_keys,
                target_schema,
                isolate_dirty,
                outcome,
            )
            .await
        } else {
            apply_upsert_segment(
                client,
                table,
                slice,
                mode,
                primary_keys,
                target_schema,
                isolate_dirty,
                outcome,
            )
            .await
        };

        if let Err(e) = seg_res {
            let _ = client.execute("ROLLBACK", &[]).await;
            return Err(e);
        }
    }

    if let Err(e) = client.execute("COMMIT", &[]).await {
        let _ = client.execute("ROLLBACK", &[]).await;
        return Err(e);
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn apply_upsert_segment(
    client: &mut RustSqlWireClient,
    table: &str,
    slice: &[(DmlOp, RowRecord)],
    mode: WriteMode,
    primary_keys: &[String],
    target_schema: Option<&TableSchema>,
    isolate_dirty: bool,
    outcome: &mut SinkWriteOutcome,
) -> Result<()> {
    // Group sub-chunks sharing the exact same column list for fast multi-row INSERT
    let mut i = 0usize;
    while i < slice.len() {
        let cols = &slice[i].1.columns;
        if cols.is_empty() {
            i += 1;
            continue;
        }
        let max_rows = (SQLITE_MAX_PARAMS_PER_STMT / cols.len().max(1)).clamp(1, 2_000);
        let start = i;
        let mut chunk_bytes = 0usize;
        while i < slice.len() && (i - start) < max_rows && slice[i].1.columns == *cols {
            let row_bytes = estimate_row_payload_bytes(&slice[i].1);
            if i > start && chunk_bytes.saturating_add(row_bytes) > MAX_INSERT_PAYLOAD_BYTES {
                break;
            }
            chunk_bytes = chunk_bytes.saturating_add(row_bytes);
            i += 1;
        }
        let chunk = &slice[start..i];
        let sql = build_rustsql_upsert_sql(table, cols, primary_keys, chunk.len(), mode);
        let col_schemas: Vec<Option<&rustcdc_schema::ColumnSchema>> = cols
            .iter()
            .map(|c| target_schema.and_then(|ts| find_col(ts, c)))
            .collect();

        let mut params = Vec::with_capacity(chunk.len() * cols.len());
        for (_, row) in chunk {
            for (c_idx, cs) in col_schemas.iter().enumerate() {
                let cell = row.values.get(c_idx).unwrap_or(&CellValue::Null);
                params.push(cell_to_sql_value(cell, *cs));
            }
        }

        // Wrap chunk in SAVEPOINT when dirty isolation is enabled so a bad chunk can replay row-by-row
        if isolate_dirty {
            client.execute("SAVEPOINT _rustcdc_chunk", &[]).await?;
        }
        match client.execute(&sql, &params).await {
            Ok(_) => {
                if isolate_dirty {
                    client
                        .execute("RELEASE SAVEPOINT _rustcdc_chunk", &[])
                        .await?;
                }
                outcome.written_rows = outcome.written_rows.saturating_add(chunk.len() as u64);
            }
            Err(err) if isolate_dirty && is_deterministic_dirty_error(&err) => {
                client
                    .execute("ROLLBACK TO SAVEPOINT _rustcdc_chunk", &[])
                    .await?;
                client
                    .execute("RELEASE SAVEPOINT _rustcdc_chunk", &[])
                    .await?;
                let single_sql = build_rustsql_upsert_sql(table, cols, primary_keys, 1, mode);
                for (_, row) in chunk {
                    let mut single_params = Vec::with_capacity(cols.len());
                    for (c_idx, cs) in col_schemas.iter().enumerate() {
                        let cell = row.values.get(c_idx).unwrap_or(&CellValue::Null);
                        single_params.push(cell_to_sql_value(cell, *cs));
                    }
                    client.execute("SAVEPOINT _rustcdc_row", &[]).await?;
                    match client.execute(&single_sql, &single_params).await {
                        Ok(_) => {
                            client.execute("RELEASE SAVEPOINT _rustcdc_row", &[]).await?;
                            outcome.written_rows = outcome.written_rows.saturating_add(1);
                        }
                        Err(row_err) if is_deterministic_dirty_error(&row_err) => {
                            client
                                .execute("ROLLBACK TO SAVEPOINT _rustcdc_row", &[])
                                .await?;
                            client
                                .execute("RELEASE SAVEPOINT _rustcdc_row", &[])
                                .await?;
                            outcome.dirty_rows.push((row.clone(), format!("{:#}", row_err)));
                        }
                        Err(fatal_err) => {
                            return Err(fatal_err);
                        }
                    }
                }
            }
            Err(err) => return Err(err),
        }
    }
    Ok(())
}

async fn apply_delete_segment(
    client: &mut RustSqlWireClient,
    table: &str,
    slice: &[(DmlOp, RowRecord)],
    primary_keys: &[String],
    target_schema: Option<&TableSchema>,
    isolate_dirty: bool,
    outcome: &mut SinkWriteOutcome,
) -> Result<()> {
    if primary_keys.is_empty() {
        return Err(anyhow!(
            "FATAL_POLICY_ERROR: RustSQL 目标表 '{}' 缺少主键，无法执行 DELETE 事件同步",
            table
        ));
    }
    let pk_schemas: Vec<Option<&rustcdc_schema::ColumnSchema>> = primary_keys
        .iter()
        .map(|k| target_schema.and_then(|ts| find_col(ts, k)))
        .collect();
    let max_rows = (SQLITE_MAX_PARAMS_PER_STMT / primary_keys.len().max(1)).clamp(1, 2_000);

    for chunk in slice.chunks(max_rows) {
        let mut valid_rows: Vec<&RowRecord> = Vec::with_capacity(chunk.len());
        for (_, row) in chunk {
            let missing_pk = primary_keys.iter().any(|k| {
                matches!(find_row_value(row, k), None | Some(CellValue::Null))
            });
            if missing_pk {
                let reason = format!(
                    "RustSQL DELETE 缺少主键值 (table={}, pk={:?})",
                    table, primary_keys
                );
                if isolate_dirty {
                    outcome.dirty_rows.push((row.clone(), reason));
                    continue;
                } else {
                    return Err(anyhow!("{}", reason));
                }
            }
            valid_rows.push(row);
        }
        if valid_rows.is_empty() {
            continue;
        }
        let sql = build_rustsql_delete_sql(table, primary_keys, valid_rows.len());
        let mut params = Vec::with_capacity(valid_rows.len() * primary_keys.len());
        for row in &valid_rows {
            for (k_idx, pk) in primary_keys.iter().enumerate() {
                let cell = find_row_value(row, pk).unwrap_or(&CellValue::Null);
                params.push(cell_to_sql_value(cell, pk_schemas[k_idx]));
            }
        }
        client.execute(&sql, &params).await?;
        outcome.written_rows = outcome.written_rows.saturating_add(valid_rows.len() as u64);
    }
    Ok(())
}
