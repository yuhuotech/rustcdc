use crate::client::MysqlClient;
use anyhow::{anyhow, Context, Result};
use mysql_async::prelude::*;
use mysql_async::{Params, TxOpts, Value};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;
use tracing::warn;
use rustcdc_protocol::{CellValue, DmlOp, RowRecord, WriteMode};
use rustcdc_schema::TableSchema;

/// Returns true ONLY for deterministic MySQL row-level data/constraint errors that can safely
/// be isolated into the dirty-record sink when `isolate_dirty_rows = true`.
/// Infrastructure, transport, lock, timeout, read-only, and resource errors (e.g. IO/disconnect,
/// 1205 lock wait timeout, 1213 deadlock, 1290 read-only, 1114 table full, 1317 query interrupted)
/// MUST return `false` so healthy batches fail and retry instead of being silently discarded (CORE-P0-05).
pub fn is_mysql_row_data_error(err: &mysql_async::Error) -> bool {
    match err {
        mysql_async::Error::Server(se) => matches!(
            se.code,
            1048 // ER_BAD_NULL_ERROR
                | 1062 // ER_DUP_ENTRY
                | 1261 // ER_WARN_TOO_FEW_RECORDS
                | 1262 // ER_WARN_TOO_MANY_RECORDS
                | 1263 // ER_WARN_NULL_TO_NOTNULL
                | 1264 // ER_WARN_DATA_OUT_OF_RANGE
                | 1265 // WARN_DATA_TRUNCATED
                | 1292 // ER_TRUNCATED_WRONG_VALUE
                | 1364 // ER_NO_DEFAULT_FOR_FIELD
                | 1366 // ER_TRUNCATED_WRONG_VALUE_FOR_FIELD
                | 1406 // ER_DATA_TOO_LONG
                | 1416 // ER_CANT_CREATE_GEOMETRY_OBJECT
                | 1451 // ER_ROW_IS_REFERENCED_2
                | 1452 // ER_NO_REFERENCED_ROW_2
                | 1690 // ER_DATA_OUT_OF_RANGE
                | 3037 // ER_GIS_DATA_WRONG_ENDIANESS / invalid geometry
                | 3140 // ER_INVALID_JSON_TEXT
                | 3141 // ER_INVALID_JSON_TEXT_IN_PARAM
                | 3144 // ER_INVALID_JSON_CHARSET
                | 3156 // ER_INVALID_JSON_VALUE_FOR_CAST
                | 3819 // ER_CHECK_CONSTRAINT_VIOLATED
        ),
        _ => false,
    }
}

/// Selects effective write keys for a MySQL target table:
/// - Prefers explicit `primary_keys` when non-empty.
/// - Otherwise falls back to the first UNIQUE key in `target_schema` ONLY when every column in
///   that key is confirmed `nullable == false` and non-generated (preventing NULL-key duplicate
///   inserts and random single-row NULL deletes, CORE-P0-9).
pub(crate) fn select_effective_write_keys<'a>(
    primary_keys: &'a [String],
    target_schema: Option<&'a TableSchema>,
) -> &'a [String] {
    if !primary_keys.is_empty() {
        return primary_keys;
    }
    if let Some(ts) = target_schema {
        if let Some(uk) = ts.unique_keys.iter().find(|uk| {
            !uk.is_empty()
                && uk.iter().all(|col_name| {
                    ts.column(col_name)
                        .is_some_and(|cs| !cs.nullable && !cs.is_generated)
                })
        }) {
            return uk.as_slice();
        }
    }
    &[]
}

/// Rejects `DmlOp::Update` in `Upsert`/`Replace` mode on keyless MySQL tables when no before-image
/// is available, preventing silent duplicate-row inserts on every update (CONN-P1-1).
pub(crate) fn validate_mysql_batch_keyless_updates(
    database: &str,
    table: &str,
    eff_pks: &[String],
    events: &[(DmlOp, RowRecord)],
    mode: WriteMode,
) -> Result<()> {
    if eff_pks.is_empty()
        && matches!(mode, WriteMode::Upsert | WriteMode::Replace)
        && events.iter().any(|(op, _)| *op == DmlOp::Update)
    {
        return Err(anyhow!(
            "FATAL_POLICY_ERROR: MySQL 目标表 {}.{} 无主键且无全非空唯一键，无法在 {:?} 模式下执行无前像 UPDATE（否则会不断追加重复行）；请为目标表添加主键/全非空唯一键或切换为 Append 模式",
            database,
            table,
            mode
        ));
    }
    Ok(())
}

/// Builds a targeted partial `UPDATE ... SET ... WHERE ...` statement and positional parameters,
/// wrapping GEOMETRY columns in `ST_GeomFromWKB(?, ?)` in BOTH `SET` and `WHERE` clauses.
pub(crate) fn build_targeted_partial_update_sql(
    database: &str,
    table: &str,
    non_pk_cols: &[&String],
    primary_keys: &[String],
    target_schema: Option<&TableSchema>,
) -> String {
    let set_clause = non_pk_cols
        .iter()
        .map(|c| {
            format!(
                "{} = {}",
                escape_ident(c),
                col_placeholder(c, target_schema)
            )
        })
        .collect::<Vec<_>>()
        .join(", ");
    let where_clause = primary_keys
        .iter()
        .map(|pk| {
            format!(
                "{} = {}",
                escape_ident(pk),
                col_predicate_placeholder(pk, target_schema)
            )
        })
        .collect::<Vec<_>>()
        .join(" AND ");
    format!(
        "UPDATE {}.{} SET {} WHERE {}",
        escape_ident(database),
        escape_ident(table),
        set_clause,
        where_clause
    )
}

pub(crate) fn build_targeted_partial_update_params(
    row: &RowRecord,
    non_pk_cols: &[&String],
    primary_keys: &[String],
    target_schema: Option<&TableSchema>,
) -> Vec<Value> {
    let mut params = Vec::with_capacity(non_pk_cols.len() * 2 + primary_keys.len() * 2);
    for c in non_pk_cols {
        push_col_mysql_params(
            &mut params,
            c,
            row.get(c).unwrap_or(&CellValue::Null),
            target_schema,
        );
    }
    for pk in primary_keys {
        push_col_mysql_params(
            &mut params,
            pk,
            row.get(pk).unwrap_or(&CellValue::Null),
            target_schema,
        );
    }
    params
}

/// Determines whether an UPDATE batch must execute as targeted `UPDATE ... SET ... WHERE ...`
/// instead of batched `INSERT ... ON DUPLICATE KEY UPDATE` or `REPLACE INTO`.
/// Applies to BOTH `WriteMode::Upsert` and `WriteMode::Replace` whenever the row does not cover
/// all non-generated target columns (e.g. `binlog_row_image=MINIMAL`), ensuring `REPLACE INTO`
/// never deletes and re-inserts a partial row with NULL/default untouched columns (MYD-P1-1).
pub(crate) fn should_use_targeted_partial_update(
    is_update_op: bool,
    mode: WriteMode,
    primary_keys: &[String],
    row_columns: &[String],
    target_schema: Option<&TableSchema>,
) -> bool {
    if !is_update_op
        || primary_keys.is_empty()
        || !matches!(mode, WriteMode::Upsert | WriteMode::Replace)
    {
        return false;
    }
    match target_schema {
        Some(ts) => ts.columns.iter().any(|c| {
            !c.is_generated
                && !row_columns
                    .iter()
                    .any(|rc| rc.eq_ignore_ascii_case(&c.name))
        }),
        None => true,
    }
}

/// Builds WHERE predicates and positional parameters for a single-row MySQL `DELETE`,
/// wrapping `GEOMETRY` columns in `ST_GeomFromWKB(?, ?)` so keyless geometry deletes succeed.
pub(crate) fn build_delete_where_clause_and_params(
    database: &str,
    table: &str,
    row: &RowRecord,
    primary_keys: &[String],
    target_schema: Option<&TableSchema>,
) -> std::result::Result<(String, Vec<Value>), String> {
    let using_pk = !primary_keys.is_empty();
    let key_cols: Vec<&String> = if using_pk {
        primary_keys.iter().collect()
    } else {
        row.columns.iter().collect()
    };
    if key_cols.is_empty() {
        return Err(format!(
            "MySQL DELETE skipped on {}.{}: empty key and column list",
            database, table
        ));
    }
    let mut conds = Vec::with_capacity(key_cols.len());
    let mut params = Vec::with_capacity(key_cols.len() * 2);
    for kc in key_cols {
        match row.get(kc) {
            None if using_pk => {
                return Err(format!(
                    "MySQL DELETE on {}.{} missing required primary key column '{}'",
                    database, table, kc
                ));
            }
            Some(CellValue::Null) | None => conds.push(format!("{} IS NULL", escape_ident(kc))),
            Some(v) => {
                conds.push(format!(
                    "{} = {}",
                    escape_ident(kc),
                    col_predicate_placeholder(kc, target_schema)
                ));
                push_col_mysql_params(&mut params, kc, v, target_schema);
            }
        }
    }
    let sql = format!(
        "DELETE FROM {}.{} WHERE {} LIMIT 1",
        escape_ident(database),
        escape_ident(table),
        conds.join(" AND ")
    );
    Ok((sql, params))
}

fn is_geometry_type(dt: &str) -> bool {
    matches!(
        dt.to_ascii_lowercase().as_str(),
        "geometry"
            | "point"
            | "linestring"
            | "polygon"
            | "multipoint"
            | "multilinestring"
            | "multipolygon"
            | "geometrycollection"
            | "geomcollection"
    )
}

fn col_is_geometry(col_name: &str, target_schema: Option<&TableSchema>) -> bool {
    target_schema
        .and_then(|ts| ts.column(col_name))
        .is_some_and(|cs| is_geometry_type(&cs.data_type))
}

fn col_placeholder(col_name: &str, target_schema: Option<&TableSchema>) -> &'static str {
    if col_is_geometry(col_name, target_schema) {
        return "ST_GeomFromWKB(?, ?)";
    }
    "?"
}

/// Predicate placeholder for `WHERE` / `IN (...)` comparisons.
/// Wraps `DECIMAL`/`NUMERIC` columns in `CAST(? AS DECIMAL(p, s))` so >15-digit decimal keys
/// bound as strings are never implicitly coerced to lossy IEEE-754 DOUBLE by MySQL.
fn col_predicate_placeholder(
    col_name: &str,
    target_schema: Option<&TableSchema>,
) -> std::borrow::Cow<'static, str> {
    if col_is_geometry(col_name, target_schema) {
        return std::borrow::Cow::Borrowed("ST_GeomFromWKB(?, ?)");
    }
    if let Some(cs) = target_schema.and_then(|ts| ts.column(col_name)) {
        let dt = cs.data_type.to_ascii_lowercase();
        if matches!(dt.as_str(), "decimal" | "numeric" | "dec" | "fixed") {
            let p = cs.numeric_precision.unwrap_or(65).clamp(1, 65);
            let s = cs.numeric_scale.unwrap_or(0).min(30).min(p);
            return std::borrow::Cow::Owned(format!("CAST(? AS DECIMAL({}, {}))", p, s));
        }
    }
    std::borrow::Cow::Borrowed("?")
}

/// Splits MySQL's internal 4-byte little-endian SRID prefix + WKB payload into `(wkb, srid)`
/// for `ST_GeomFromWKB(?, ?)` (CORE-P0-07). Pure WKB (without 4-byte SRID header) defaults to SRID 0.
pub fn split_mysql_geometry_wkb_srid(raw: &[u8]) -> (&[u8], u32) {
    // MySQL internal geometry format: [4-byte LE SRID][1-byte WKB byte order (0 or 1)][4-byte WKB type]...
    if raw.len() >= 9 && matches!(raw[4], 0 | 1) {
        let srid = u32::from_le_bytes([raw[0], raw[1], raw[2], raw[3]]);
        let wkb_type = if raw[4] == 1 {
            u32::from_le_bytes([raw[5], raw[6], raw[7], raw[8]])
        } else {
            u32::from_be_bytes([raw[5], raw[6], raw[7], raw[8]])
        };
        // Standard WKB geometry types are 1..=7 and ISO Z/M/ZM variants 1001..=1007, 2001..=2007, 3001..=3007.
        let base_type = wkb_type % 1000;
        if wkb_type <= 3007 && (1..=7).contains(&base_type) {
            return (&raw[4..], srid);
        }
    }
    (raw, 0)
}

fn push_col_mysql_params(
    params: &mut Vec<Value>,
    col_name: &str,
    cell: &CellValue,
    target_schema: Option<&TableSchema>,
) {
    if col_is_geometry(col_name, target_schema) {
        match cell {
            CellValue::Null => {
                params.push(Value::NULL);
                params.push(Value::UInt(0));
            }
            CellValue::Bytes(b) => {
                let (wkb, srid) = split_mysql_geometry_wkb_srid(b);
                params.push(Value::Bytes(wkb.to_vec()));
                params.push(Value::UInt(srid as u64));
            }
            other => {
                params.push(cell_to_mysql_param(other));
                params.push(Value::UInt(0));
            }
        }
    } else {
        params.push(cell_to_mysql_param(cell));
    }
}

fn col_placeholder_count(columns: &[String], target_schema: Option<&TableSchema>) -> usize {
    columns
        .iter()
        .map(|c| if col_is_geometry(c, target_schema) { 2 } else { 1 })
        .sum::<usize>()
        .max(1)
}

#[derive(Debug, Clone)]
pub struct MysqlDirtyRow {
    pub row: RowRecord,
    pub error: String,
}

#[derive(Debug, Clone, Default)]
pub struct MysqlWriteReport {
    pub written_rows: u64,
    pub dirty_rows: Vec<MysqlDirtyRow>,
}

fn cell_to_mysql_param(cell: &CellValue) -> Value {
    match cell {
        CellValue::Null => Value::NULL,
        CellValue::Bool(b) => Value::Int(if *b { 1 } else { 0 }),
        CellValue::Int(i) => Value::Int(*i),
        CellValue::UInt(u) => Value::UInt(*u),
        CellValue::Float(f) => Value::Double(*f),
        CellValue::Decimal(d) => Value::Bytes(d.as_bytes().to_vec()),
        CellValue::String(s) => Value::Bytes(s.as_bytes().to_vec()),
        CellValue::Bytes(b) => Value::Bytes(b.clone()),
        CellValue::Json(v) => {
            Value::Bytes(serde_json::to_string(v).unwrap_or_default().into_bytes())
        }
        CellValue::Array(_) | CellValue::Map(_) => {
            Value::Bytes(serde_json::to_string(&cell.to_json_value()).unwrap_or_default().into_bytes())
        }
    }
}

fn escape_ident(name: &str) -> String {
    format!("`{}`", name.replace('`', "``"))
}

/// Builds parameterized multi-row INSERT / UPSERT / REPLACE statement for MySQL.
pub fn build_batch_upsert_sql(
    database: &str,
    table: &str,
    columns: &[String],
    primary_keys: &[String],
    row_count: usize,
    mode: WriteMode,
) -> String {
    build_batch_upsert_sql_with_schema(database, table, columns, primary_keys, row_count, mode, None)
}

pub fn build_batch_upsert_sql_with_schema(
    database: &str,
    table: &str,
    columns: &[String],
    primary_keys: &[String],
    row_count: usize,
    mode: WriteMode,
    target_schema: Option<&TableSchema>,
) -> String {
    let cols_sql = columns
        .iter()
        .map(|c| escape_ident(c))
        .collect::<Vec<_>>()
        .join(", ");
    let row_ph = format!(
        "({})",
        columns
            .iter()
            .map(|c| col_placeholder(c, target_schema))
            .collect::<Vec<_>>()
            .join(", ")
    );
    let values_ph = vec![row_ph; row_count].join(", ");

    let fq = format!("{}.{}", escape_ident(database), escape_ident(table));
    match mode {
        WriteMode::Append => {
            format!("INSERT INTO {} ({}) VALUES {}", fq, cols_sql, values_ph)
        }
        WriteMode::Replace => {
            format!("REPLACE INTO {} ({}) VALUES {}", fq, cols_sql, values_ph)
        }
        WriteMode::Upsert => {
            let non_pk_cols: Vec<&String> = columns
                .iter()
                .filter(|c| !primary_keys.iter().any(|pk| pk.eq_ignore_ascii_case(c)))
                .collect();
            if non_pk_cols.is_empty() {
                // CONN-P1-1: For all-PK tables, use a no-op `ON DUPLICATE KEY UPDATE pk0 = pk0`
                // instead of `INSERT IGNORE`, preserving strict data/FK/CHECK error reporting.
                if let Some(pk0) = primary_keys.first().or_else(|| columns.first()) {
                    let pk_id = escape_ident(pk0);
                    format!(
                        "INSERT INTO {} ({}) VALUES {} ON DUPLICATE KEY UPDATE {pk_id} = {pk_id}",
                        fq, cols_sql, values_ph
                    )
                } else {
                    format!("INSERT INTO {} ({}) VALUES {}", fq, cols_sql, values_ph)
                }
            } else {
                let updates = non_pk_cols
                    .iter()
                    .map(|c| {
                        let id = escape_ident(c);
                        format!("{id} = VALUES({id})")
                    })
                    .collect::<Vec<_>>()
                    .join(", ");
                format!(
                    "INSERT INTO {} ({}) VALUES {} ON DUPLICATE KEY UPDATE {}",
                    fq, cols_sql, values_ph, updates
                )
            }
        }
    }
}

/// Writes a batch of DML events to MySQL with automatic per-row fallback when dirty rows are tolerated.
#[allow(clippy::too_many_arguments)]
pub async fn write_mysql_batch(
    client: &MysqlClient,
    database: &str,
    table: &str,
    primary_keys: &[String],
    events: &[(DmlOp, RowRecord)],
    mode: WriteMode,
    isolate_dirty_rows: bool,
) -> Result<MysqlWriteReport> {
    write_mysql_batch_with_schema(
        client,
        database,
        table,
        primary_keys,
        events,
        mode,
        isolate_dirty_rows,
        None,
    )
    .await
}

/// Schema-aware MySQL batch writer with optional lease-bound deadline (`max_exec_secs`).
/// When `max_exec_secs` is provided, sets session lock/query timeouts AND forcibly runs `KILL QUERY`
/// if the future exceeds the deadline so blocked in-flight writes cannot commit past lease expiry (P0-6).
#[allow(clippy::too_many_arguments)]
pub async fn write_mysql_batch_with_schema_and_deadline(
    client: &MysqlClient,
    database: &str,
    table: &str,
    primary_keys: &[String],
    events: &[(DmlOp, RowRecord)],
    mode: WriteMode,
    isolate_dirty_rows: bool,
    target_schema: Option<&TableSchema>,
    max_exec_secs: Option<u64>,
) -> Result<MysqlWriteReport> {
    if events.is_empty() {
        return Ok(MysqlWriteReport::default());
    }
    let Some(secs) = max_exec_secs else {
        return write_mysql_batch_with_schema(
            client,
            database,
            table,
            primary_keys,
            events,
            mode,
            isolate_dirty_rows,
            target_schema,
        )
        .await;
    };
    let clamped = secs.max(1);
    let active_conn_id = Arc::new(AtomicU32::new(0));
    let conn_id_ref = active_conn_id.clone();
    let fut = write_mysql_batch_inner(
        client,
        database,
        table,
        primary_keys,
        events,
        mode,
        isolate_dirty_rows,
        target_schema,
        Some((clamped, conn_id_ref)),
    );
    // CORE-P0-2: Keep `fut` alive until `kill_connection(cid)` finishes (and NEVER clear
    // `active_conn_id` in a Drop guard!) so `cid` is still non-zero and owned by our dedicated
    // connection when `KILL CONNECTION` / `KILL QUERY` executes, then drop the owned boxed future
    // to close the dedicated `Conn` before clearing `active_conn_id`.
    let mut fut = Box::pin(fut);
    tokio::select! {
        res = &mut fut => {
            active_conn_id.store(0, Ordering::Release);
            res
        }
        _ = tokio::time::sleep(std::time::Duration::from_secs(clamped)) => {
            let cid = active_conn_id.load(Ordering::Acquire);
            client.kill_connection(cid).await;
            drop(fut);
            active_conn_id.store(0, Ordering::Release);
            Err(anyhow!(
                "FENCING_CONFLICT: MySQL 目标写入超过剩余租约窗口 ({}s)，已中断在途请求 (conn_id={})",
                clamped,
                cid
            ))
        }
    }
}

/// Schema-aware MySQL batch writer: uses high-throughput batched `ON DUPLICATE KEY UPDATE`
/// for FULL-row updates (falling back to targeted `UPDATE` only for MINIMAL partial updates),
/// strips generated target columns, and wraps `GEOMETRY` columns with `ST_GeomFromWKB(?)`.
#[allow(clippy::too_many_arguments)]
pub async fn write_mysql_batch_with_schema(
    client: &MysqlClient,
    database: &str,
    table: &str,
    primary_keys: &[String],
    events: &[(DmlOp, RowRecord)],
    mode: WriteMode,
    isolate_dirty_rows: bool,
    target_schema: Option<&TableSchema>,
) -> Result<MysqlWriteReport> {
    write_mysql_batch_inner(
        client,
        database,
        table,
        primary_keys,
        events,
        mode,
        isolate_dirty_rows,
        target_schema,
        None,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn write_mysql_batch_inner(
    client: &MysqlClient,
    database: &str,
    table: &str,
    primary_keys: &[String],
    events: &[(DmlOp, RowRecord)],
    mode: WriteMode,
    isolate_dirty_rows: bool,
    target_schema: Option<&TableSchema>,
    deadline_ctx: Option<(u64, std::sync::Arc<std::sync::atomic::AtomicU32>)>,
) -> Result<MysqlWriteReport> {
    if events.is_empty() {
        return Ok(MysqlWriteReport::default());
    }

    // If target has generated columns, filter them out so MySQL INSERT/UPDATE never fails.
    let cleaned_events: Option<Vec<(DmlOp, RowRecord)>> = target_schema.and_then(|ts| {
        if !ts.columns.iter().any(|c| c.is_generated) {
            return None;
        }
        Some(
            events
                .iter()
                .map(|(op, row)| {
                    let mut cols = Vec::with_capacity(row.columns.len());
                    let mut vals = Vec::with_capacity(row.values.len());
                    for (c, v) in row.columns.iter().zip(row.values.iter()) {
                        if ts.column(c).is_some_and(|cs| cs.is_generated) {
                            continue;
                        }
                        cols.push(c.clone());
                        vals.push(v.clone());
                    }
                    (*op, RowRecord { columns: cols, values: vals })
                })
                .collect(),
        )
    });
    let eff_events: &[(DmlOp, RowRecord)] = cleaned_events.as_deref().unwrap_or(events);

    // Fallback to first all-NOT-NULL UNIQUE key when table has no PRIMARY KEY (CORE-P0-9).
    let eff_pks: &[String] = select_effective_write_keys(primary_keys, target_schema);
    validate_mysql_batch_keyless_updates(database, table, eff_pks, eff_events, mode)?;

    let mut report = MysqlWriteReport::default();

    // MYD-P1-1: Acquire ONE connection and ONE transaction across the entire batch (Deletes + Inserts
    // + Updates) so PK updates (`[Delete(old), Insert(new)]`) commit atomically and mixed batches
    // never open/close a dedicated TCP connection per group.
    let mut conn = if let Some((secs, cid_slot)) = deadline_ctx.as_ref() {
        let (c, cid) = client.get_initialized_conn_with_write_deadline(*secs).await?;
        cid_slot.store(cid, Ordering::Release);
        c
    } else {
        client.get_initialized_conn().await?
    };

    let tx_res: Result<()> = async {
        let mut tx = conn.start_transaction(TxOpts::default()).await?;

        let mut pending_rows: Vec<&RowRecord> = Vec::new();
        let mut pending_deletes: Vec<&RowRecord> = Vec::new();
        let mut pending_is_update_only = false;

        let exec_res: Result<()> = async {
            for (op, row) in eff_events {
                if *op == DmlOp::Delete {
                    if mode == WriteMode::Append {
                        continue;
                    }
                    if !pending_rows.is_empty() {
                        flush_grouped_mysql_in_tx(
                            &mut tx,
                            database,
                            table,
                            eff_pks,
                            &pending_rows,
                            pending_is_update_only,
                            mode,
                            isolate_dirty_rows,
                            target_schema,
                            &mut report,
                        )
                        .await?;
                        pending_rows.clear();
                    }
                    pending_deletes.push(row);
                } else {
                    if !pending_deletes.is_empty() {
                        flush_grouped_deletes_in_tx(
                            &mut tx,
                            database,
                            table,
                            eff_pks,
                            &pending_deletes,
                            isolate_dirty_rows,
                            target_schema,
                            &mut report,
                        )
                        .await?;
                        pending_deletes.clear();
                    }
                    let is_upd = *op == DmlOp::Update;
                    let schema_changed = pending_rows
                        .first()
                        .map(|first| {
                            first.columns != row.columns || pending_is_update_only != is_upd
                        })
                        .unwrap_or(false);
                    if schema_changed {
                        flush_grouped_mysql_in_tx(
                            &mut tx,
                            database,
                            table,
                            eff_pks,
                            &pending_rows,
                            pending_is_update_only,
                            mode,
                            isolate_dirty_rows,
                            target_schema,
                            &mut report,
                        )
                        .await?;
                        pending_rows.clear();
                    }
                    pending_is_update_only = is_upd;
                    pending_rows.push(row);
                }
            }

            if !pending_deletes.is_empty() {
                flush_grouped_deletes_in_tx(
                    &mut tx,
                    database,
                    table,
                    eff_pks,
                    &pending_deletes,
                    isolate_dirty_rows,
                    target_schema,
                    &mut report,
                )
                .await?;
            }

            if !pending_rows.is_empty() {
                flush_grouped_mysql_in_tx(
                    &mut tx,
                    database,
                    table,
                    eff_pks,
                    &pending_rows,
                    pending_is_update_only,
                    mode,
                    isolate_dirty_rows,
                    target_schema,
                    &mut report,
                )
                .await?;
            }
            Ok(())
        }
        .await;

        match exec_res {
            Ok(()) => {
                tx.commit().await?;
                Ok(())
            }
            Err(e) => {
                let _ = tx.rollback().await;
                Err(e)
            }
        }
    }
    .await;

    if let Some((_, cid_slot)) = deadline_ctx {
        let _ = conn.disconnect().await;
        // Clear conn_id ONLY after the dedicated connection has cleanly disconnected (CORE-P0-2).
        cid_slot.store(0, Ordering::Release);
    }

    tx_res?;
    Ok(report)
}

#[derive(Debug, PartialEq, Eq)]
enum PartialUpdatePlan<'a> {
    TargetedUpdate(Vec<&'a String>),
    NoOpPkOnly,
}

fn plan_partial_update<'a>(
    database: &str,
    table: &str,
    primary_keys: &[String],
    cols: &'a [String],
) -> Result<PartialUpdatePlan<'a>> {
    let has_all_pks = primary_keys
        .iter()
        .all(|pk| cols.iter().any(|c| c.eq_ignore_ascii_case(pk)));
    if !has_all_pks {
        return Err(anyhow!(
            "FATAL_POLICY_ERROR: MySQL partial UPDATE on {}.{} missing primary key column(s) (expected {:?}, got {:?})",
            database,
            table,
            primary_keys,
            cols
        ));
    }
    let non_pk_cols: Vec<&'a String> = cols
        .iter()
        .filter(|c| !primary_keys.iter().any(|pk| pk.eq_ignore_ascii_case(c)))
        .collect();
    if non_pk_cols.is_empty() {
        return Ok(PartialUpdatePlan::NoOpPkOnly);
    }
    Ok(PartialUpdatePlan::TargetedUpdate(non_pk_cols))
}

#[allow(clippy::too_many_arguments)]
async fn flush_grouped_mysql_in_tx(
    tx: &mut mysql_async::Transaction<'_>,
    database: &str,
    table: &str,
    primary_keys: &[String],
    rows: &[&RowRecord],
    is_update_op: bool,
    mode: WriteMode,
    isolate_dirty_rows: bool,
    target_schema: Option<&TableSchema>,
    report: &mut MysqlWriteReport,
) -> Result<()> {
    if rows.is_empty() {
        return Ok(());
    }
    let is_partial_update = should_use_targeted_partial_update(
        is_update_op,
        mode,
        primary_keys,
        &rows[0].columns,
        target_schema,
    );

    if is_partial_update {
        let non_pk_cols = match plan_partial_update(database, table, primary_keys, &rows[0].columns)?
        {
            PartialUpdatePlan::NoOpPkOnly => {
                // PK-only partial UPDATE (all non-PK columns unchanged or generated-stripped):
                // skip cleanly without falling through to REPLACE INTO / upsert that would wipe
                // untouched columns.
                return Ok(());
            }
            PartialUpdatePlan::TargetedUpdate(cols) => cols,
        };
        let upd_sql = build_targeted_partial_update_sql(
            database,
            table,
            &non_pk_cols,
            primary_keys,
            target_schema,
        );
        let mut fallback_upserts: Vec<&RowRecord> = Vec::new();
        for r in rows {
            let params = build_targeted_partial_update_params(
                r,
                &non_pk_cols,
                primary_keys,
                target_schema,
            );
            if isolate_dirty_rows {
                tx.query_drop("SAVEPOINT xsync_row").await?;
            }
            match tx.exec_drop(&upd_sql, Params::Positional(params)).await {
                Ok(()) => {
                    if isolate_dirty_rows {
                        tx.query_drop("RELEASE SAVEPOINT xsync_row").await?;
                    }
                    if tx.affected_rows() > 0 {
                        report.written_rows += 1;
                    } else {
                        fallback_upserts.push(*r);
                    }
                }
                Err(err) => {
                    if isolate_dirty_rows && is_mysql_row_data_error(&err) {
                        tx.query_drop("ROLLBACK TO SAVEPOINT xsync_row").await?;
                        tx.query_drop("RELEASE SAVEPOINT xsync_row").await?;
                        report.dirty_rows.push(MysqlDirtyRow {
                            row: (*r).clone(),
                            error: err.to_string(),
                        });
                    } else {
                        return Err(err).with_context(|| {
                            format!("MySQL UPDATE failed on {}.{}", database, table)
                        });
                    }
                }
            }
        }
        if !fallback_upserts.is_empty() {
            flush_upserts_in_tx(
                tx,
                database,
                table,
                primary_keys,
                &fallback_upserts,
                mode,
                isolate_dirty_rows,
                target_schema,
                report,
            )
            .await?;
        }
        return Ok(());
    }

    flush_upserts_in_tx(
        tx,
        database,
        table,
        primary_keys,
        rows,
        mode,
        isolate_dirty_rows,
        target_schema,
        report,
    )
    .await
}

fn estimate_row_param_bytes(row: &RowRecord) -> usize {
    row.values
        .iter()
        .map(|v| match v {
            CellValue::String(s) | CellValue::Decimal(s) => s.len() + 8,
            CellValue::Bytes(b) => b.len() + 8,
            CellValue::Json(j) => j.to_string().len() + 8,
            CellValue::Array(a) => a.len() * 24 + 16,
            CellValue::Map(m) => m.len() * 32 + 16,
            _ => 16,
        })
        .sum::<usize>()
        .max(16)
}

#[allow(clippy::too_many_arguments)]
async fn flush_upserts_in_tx(
    tx: &mut mysql_async::Transaction<'_>,
    database: &str,
    table: &str,
    primary_keys: &[String],
    rows: &[&RowRecord],
    mode: WriteMode,
    isolate_dirty_rows: bool,
    target_schema: Option<&TableSchema>,
    report: &mut MysqlWriteReport,
) -> Result<()> {
    if rows.is_empty() {
        return Ok(());
    }
    let columns = &rows[0].columns;
    if columns.is_empty() {
        return Ok(());
    }
    // MySQL prepared statements enforce u16 placeholder limit (65,535 max) and max_allowed_packet.
    // Sub-chunk inside the shared batch transaction using conservative 32,768 placeholder & 4 MB caps.
    const MAX_PLACEHOLDERS_PER_STMT: usize = 32_768;
    const MAX_BYTES_PER_STMT: usize = 4 * 1024 * 1024;
    let params_per_row = col_placeholder_count(columns, target_schema);
    let max_rows_by_ph = (MAX_PLACEHOLDERS_PER_STMT / params_per_row).max(1);

    let mut sub_batches: Vec<&[&RowRecord]> = Vec::new();
    let mut start = 0usize;
    while start < rows.len() {
        let mut end = start;
        let mut est_bytes = 0usize;
        while end < rows.len() && (end - start) < max_rows_by_ph {
            let rb = estimate_row_param_bytes(rows[end]);
            if end > start && est_bytes + rb > MAX_BYTES_PER_STMT {
                break;
            }
            est_bytes += rb;
            end += 1;
        }
        sub_batches.push(&rows[start..end]);
        start = end;
    }

    if isolate_dirty_rows {
        tx.query_drop("SAVEPOINT xsync_grp").await?;
    }
    let mut batch_err_opt: Option<mysql_async::Error> = None;
    for sub in &sub_batches {
        let sql = build_batch_upsert_sql_with_schema(
            database,
            table,
            columns,
            primary_keys,
            sub.len(),
            mode,
            target_schema,
        );
        let mut flat_params: Vec<Value> = Vec::with_capacity(sub.len() * params_per_row);
        for r in *sub {
            for (c, v) in columns.iter().zip(r.values.iter()) {
                push_col_mysql_params(&mut flat_params, c, v, target_schema);
            }
        }
        if let Err(err) = tx.exec_drop(&sql, Params::Positional(flat_params)).await {
            batch_err_opt = Some(err);
            break;
        }
    }

    match batch_err_opt {
        None => {
            if isolate_dirty_rows {
                tx.query_drop("RELEASE SAVEPOINT xsync_grp").await?;
            }
            report.written_rows += rows.len() as u64;
            Ok(())
        }
        Some(batch_err) => {
            // CORE-P0-05: Never isolate non-data errors (disconnect/deadlock/lock-timeout/read-only) as dirty rows!
            if !isolate_dirty_rows || !is_mysql_row_data_error(&batch_err) {
                return Err(anyhow!(
                    "MySQL batch write to {}.{} failed: {}",
                    database,
                    table,
                    batch_err
                ));
            }
            tx.query_drop("ROLLBACK TO SAVEPOINT xsync_grp").await?;
            tx.query_drop("RELEASE SAVEPOINT xsync_grp").await?;
            if rows.len() == 1 {
                report.dirty_rows.push(MysqlDirtyRow {
                    row: rows[0].clone(),
                    error: batch_err.to_string(),
                });
                return Ok(());
            }
            // Fallback inside the SAME batch transaction using per-row SAVEPOINT (never autocommit!)
            warn!(
                "MySQL batch write hit data error ({}), falling back to savepoint row-level isolation for {} rows",
                batch_err,
                rows.len()
            );
            let single_sql = build_batch_upsert_sql_with_schema(
                database,
                table,
                columns,
                primary_keys,
                1,
                mode,
                target_schema,
            );
            for r in rows {
                let mut params: Vec<Value> = Vec::with_capacity(params_per_row);
                for (c, v) in columns.iter().zip(r.values.iter()) {
                    push_col_mysql_params(&mut params, c, v, target_schema);
                }
                tx.query_drop("SAVEPOINT xsync_row").await?;
                match tx.exec_drop(&single_sql, Params::Positional(params)).await {
                    Ok(()) => {
                        tx.query_drop("RELEASE SAVEPOINT xsync_row").await?;
                        report.written_rows += 1;
                    }
                    Err(row_err) if is_mysql_row_data_error(&row_err) => {
                        tx.query_drop("ROLLBACK TO SAVEPOINT xsync_row").await?;
                        tx.query_drop("RELEASE SAVEPOINT xsync_row").await?;
                        report.dirty_rows.push(MysqlDirtyRow {
                            row: (*r).clone(),
                            error: row_err.to_string(),
                        });
                    }
                    Err(infra_err) => {
                        return Err(anyhow!(
                            "MySQL row-level isolation on {}.{} aborted on non-data error: {}",
                            database,
                            table,
                            infra_err
                        ));
                    }
                }
            }
            Ok(())
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn flush_grouped_deletes_in_tx(
    tx: &mut mysql_async::Transaction<'_>,
    database: &str,
    table: &str,
    primary_keys: &[String],
    rows: &[&RowRecord],
    isolate_dirty_rows: bool,
    target_schema: Option<&TableSchema>,
    report: &mut MysqlWriteReport,
) -> Result<()> {
    if rows.is_empty() {
        return Ok(());
    }

    // Fast path: single-column non-null non-geometry primary key -> chunked `DELETE ... WHERE pk IN (...)`
    if primary_keys.len() == 1 && !col_is_geometry(&primary_keys[0], target_schema) {
        let pk = &primary_keys[0];
        let all_non_null = rows
            .iter()
            .all(|r| matches!(r.get(pk), Some(v) if !v.is_null()));
        if all_non_null {
            let fq = format!("{}.{}", escape_ident(database), escape_ident(table));
            let pk_esc = escape_ident(pk);
            if isolate_dirty_rows {
                tx.query_drop("SAVEPOINT xsync_grp").await?;
            }
            let mut batch_err: Option<mysql_async::Error> = None;
            let pk_ph = col_predicate_placeholder(pk, target_schema);
            for chunk in rows.chunks(1_000) {
                let ph = vec![pk_ph.as_ref(); chunk.len()].join(", ");
                let sql = format!("DELETE FROM {} WHERE {} IN ({})", fq, pk_esc, ph);
                let params: Vec<Value> = chunk
                    .iter()
                    .map(|r| cell_to_mysql_param(r.get(pk).unwrap()))
                    .collect();
                if let Err(err) = tx.exec_drop(&sql, Params::Positional(params)).await {
                    batch_err = Some(err);
                    break;
                }
            }
            if let Some(err) = batch_err {
                if !isolate_dirty_rows || !is_mysql_row_data_error(&err) {
                    return Err(err).with_context(|| {
                        format!("MySQL batch DELETE failed on {}.{}", database, table)
                    });
                }
                tx.query_drop("ROLLBACK TO SAVEPOINT xsync_grp").await?;
                tx.query_drop("RELEASE SAVEPOINT xsync_grp").await?;
                // Fall through to per-row savepoint isolation below
            } else {
                if isolate_dirty_rows {
                    tx.query_drop("RELEASE SAVEPOINT xsync_grp").await?;
                }
                report.written_rows += rows.len() as u64;
                return Ok(());
            }
        }
    }

    // General path: composite PK or keyless table inside the shared batch transaction
    for row in rows {
        let (sql, params) = match build_delete_where_clause_and_params(
            database,
            table,
            row,
            primary_keys,
            target_schema,
        ) {
            Ok(pair) => pair,
            Err(err_msg) => {
                if isolate_dirty_rows {
                    report.dirty_rows.push(MysqlDirtyRow {
                        row: (*row).clone(),
                        error: err_msg,
                    });
                    continue;
                }
                return Err(anyhow!(err_msg));
            }
        };
        if isolate_dirty_rows {
            tx.query_drop("SAVEPOINT xsync_row").await?;
        }
        match tx.exec_drop(&sql, Params::Positional(params)).await {
            Ok(()) => {
                if isolate_dirty_rows {
                    tx.query_drop("RELEASE SAVEPOINT xsync_row").await?;
                }
                report.written_rows += 1;
            }
            Err(err) => {
                if isolate_dirty_rows && is_mysql_row_data_error(&err) {
                    tx.query_drop("ROLLBACK TO SAVEPOINT xsync_row").await?;
                    tx.query_drop("RELEASE SAVEPOINT xsync_row").await?;
                    report.dirty_rows.push(MysqlDirtyRow {
                        row: (*row).clone(),
                        error: err.to_string(),
                    });
                } else {
                    return Err(err)
                        .with_context(|| format!("MySQL DELETE failed on {}.{}", database, table));
                }
            }
        }
    }
    Ok(())
}

/// Streaming single-transaction writer for MySQL Append snapshots.
/// Uses an isolated non-pooled connection (`open_dedicated_conn`) so any unexpected drop/cancellation
/// cleanly closes the TCP socket and forces MySQL to auto-rollback without ever returning a dirty
/// transaction back into the shared pool (CORE-P0-06).
pub struct MysqlStreamingTxnWriter {
    conn: Option<mysql_async::Conn>,
    database: String,
    table: String,
    primary_keys: Vec<String>,
    mode: WriteMode,
    target_schema: Option<TableSchema>,
    written_rows: u64,
    finished: bool,
}

impl Drop for MysqlStreamingTxnWriter {
    fn drop(&mut self) {
        if !self.finished && self.conn.is_some() {
            warn!(
                "MysqlStreamingTxnWriter dropped without commit/rollback on {}.{}; closing dedicated non-pooled connection so MySQL rolls back uncommitted txn",
                self.database, self.table
            );
        }
        // `conn` is a non-pooled `Conn::new(...)` connection; dropping it closes the socket directly.
        let _ = self.conn.take();
    }
}

impl MysqlStreamingTxnWriter {
    pub async fn begin(
        client: &MysqlClient,
        database: &str,
        table: &str,
        primary_keys: &[String],
        mode: WriteMode,
        target_schema: Option<&TableSchema>,
    ) -> Result<Self> {
        let mut conn = client.open_dedicated_conn().await?;
        conn.query_drop("START TRANSACTION")
            .await
            .context("MySQL START TRANSACTION failed for streaming snapshot chunk")?;
        let eff_pks = select_effective_write_keys(primary_keys, target_schema).to_vec();
        Ok(Self {
            conn: Some(conn),
            database: database.to_string(),
            table: table.to_string(),
            primary_keys: eff_pks,
            mode,
            target_schema: target_schema.cloned(),
            written_rows: 0,
            finished: false,
        })
    }

    pub async fn write_rows(&mut self, rows: &[RowRecord]) -> Result<u64> {
        if rows.is_empty() {
            return Ok(0);
        }
        let cleaned: Vec<RowRecord> = if let Some(ref ts) = self.target_schema {
            if ts.columns.iter().any(|c| c.is_generated) {
                rows.iter()
                    .map(|row| {
                        let mut cols = Vec::with_capacity(row.columns.len());
                        let mut vals = Vec::with_capacity(row.values.len());
                        for (c, v) in row.columns.iter().zip(row.values.iter()) {
                            if ts.column(c).is_some_and(|cs| cs.is_generated) {
                                continue;
                            }
                            cols.push(c.clone());
                            vals.push(v.clone());
                        }
                        RowRecord {
                            columns: cols,
                            values: vals,
                        }
                    })
                    .collect()
            } else {
                rows.to_vec()
            }
        } else {
            rows.to_vec()
        };
        const MAX_PLACEHOLDERS_PER_STMT: usize = 32_768;
        const MAX_BYTES_PER_STMT: usize = 4 * 1024 * 1024;
        let conn = self
            .conn
            .as_mut()
            .ok_or_else(|| anyhow!("MySQL streaming txn connection already closed"))?;

        let mut start = 0usize;
        let mut added = 0u64;
        while start < cleaned.len() {
            let columns = &cleaned[start].columns;
            if columns.is_empty() {
                start += 1;
                continue;
            }
            if cleaned[start].values.len() != columns.len() {
                return Err(anyhow!(
                    "MySQL streaming txn column/value length mismatch on {}.{}: {} cols vs {} vals",
                    self.database,
                    self.table,
                    columns.len(),
                    cleaned[start].values.len()
                ));
            }
            let params_per_row = col_placeholder_count(columns, self.target_schema.as_ref());
            let max_rows_by_ph = (MAX_PLACEHOLDERS_PER_STMT / params_per_row).max(1);
            let mut end = start;
            let mut est_bytes = 0usize;
            while end < cleaned.len() && (end - start) < max_rows_by_ph {
                // Stop sub-batch immediately when column signature changes so values never shift
                if cleaned[end].columns != *columns {
                    break;
                }
                if cleaned[end].values.len() != columns.len() {
                    return Err(anyhow!(
                        "MySQL streaming txn column/value length mismatch on {}.{}: {} cols vs {} vals",
                        self.database,
                        self.table,
                        columns.len(),
                        cleaned[end].values.len()
                    ));
                }
                let rb = estimate_row_param_bytes(&cleaned[end]);
                if end > start && est_bytes + rb > MAX_BYTES_PER_STMT {
                    break;
                }
                est_bytes += rb;
                end += 1;
            }
            let sub = &cleaned[start..end];
            let sql = build_batch_upsert_sql_with_schema(
                &self.database,
                &self.table,
                columns,
                &self.primary_keys,
                sub.len(),
                self.mode,
                self.target_schema.as_ref(),
            );
            let mut flat_params: Vec<Value> = Vec::with_capacity(sub.len() * params_per_row);
            for r in sub {
                for (c, v) in columns.iter().zip(r.values.iter()) {
                    push_col_mysql_params(&mut flat_params, c, v, self.target_schema.as_ref());
                }
            }
            conn.exec_drop(&sql, Params::Positional(flat_params))
                .await
                .with_context(|| {
                    format!(
                        "MySQL streaming txn write failed on {}.{}",
                        self.database, self.table
                    )
                })?;
            added += sub.len() as u64;
            start = end;
        }
        self.written_rows += added;
        Ok(added)
    }

    pub async fn commit(mut self) -> Result<u64> {
        if let Some(mut conn) = self.conn.take() {
            conn.query_drop("COMMIT")
                .await
                .context("MySQL streaming txn COMMIT failed")?;
            let _ = conn.disconnect().await;
        }
        self.finished = true;
        Ok(self.written_rows)
    }

    pub async fn rollback(mut self) {
        if let Some(mut conn) = self.conn.take() {
            let _ = conn.query_drop("ROLLBACK").await;
            let _ = conn.disconnect().await;
        }
        self.finished = true;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builds_append_upsert_and_replace_sql() {
        let cols = vec!["id".into(), "name".into(), "amount".into()];
        let pks = vec!["id".into()];

        let upsert = build_batch_upsert_sql("db1", "orders", &cols, &pks, 2, WriteMode::Upsert);
        assert!(upsert.starts_with("INSERT INTO `db1`.`orders` (`id`, `name`, `amount`) VALUES (?, ?, ?), (?, ?, ?) ON DUPLICATE KEY UPDATE `name` = VALUES(`name`), `amount` = VALUES(`amount`)"));

        let append = build_batch_upsert_sql("db1", "orders", &cols, &pks, 1, WriteMode::Append);
        assert_eq!(
            append,
            "INSERT INTO `db1`.`orders` (`id`, `name`, `amount`) VALUES (?, ?, ?)"
        );

        let replace = build_batch_upsert_sql("db1", "orders", &cols, &pks, 1, WriteMode::Replace);
        assert!(replace.starts_with("REPLACE INTO `db1`.`orders`"));

        // GEOMETRY column must wrap placeholder in ST_GeomFromWKB(?)
        let geo_schema = TableSchema {
            database: "db1".into(),
            table: "places".into(),
            columns: vec![
                rustcdc_schema::ColumnSchema::from_raw_type("id", "bigint"),
                rustcdc_schema::ColumnSchema::from_raw_type("loc", "point"),
            ],
            primary_keys: vec!["id".into()],
            unique_keys: vec![],
            comment: None,
            table_model: Some("MYSQL".into()),
        };
        let geo_sql = build_batch_upsert_sql_with_schema(
            "db1",
            "places",
            &["id".into(), "loc".into()],
            &["id".into()],
            1,
            WriteMode::Upsert,
            Some(&geo_schema),
        );
        assert!(geo_sql.contains("VALUES (?, ST_GeomFromWKB(?, ?))"));
    }

    #[test]
    fn mysql_row_data_error_whitelist_rejects_infra_and_lock_errors() {
        let make_srv = |code: u16| {
            mysql_async::Error::Server(mysql_async::ServerError {
                code,
                message: format!("err {}", code),
                state: "HY000".into(),
            })
        };
        // Row-level deterministic data errors ARE allowed for dirty-row isolation
        for code in [1048u16, 1062, 1264, 1292, 1366, 1406, 1452, 3037, 3140, 3819] {
            assert!(
                is_mysql_row_data_error(&make_srv(code)),
                "code {} should be row data error",
                code
            );
        }
        // Infra / lock / read-only / killed / disconnect errors MUST NEVER be isolated as dirty rows
        for code in [1040u16, 1114, 1153, 1205, 1213, 1290, 1317, 2006, 2013] {
            assert!(
                !is_mysql_row_data_error(&make_srv(code)),
                "code {} must NOT be treated as dirty row",
                code
            );
        }
        let io_err = mysql_async::Error::Io(mysql_async::IoError::Io(std::io::Error::new(
            std::io::ErrorKind::ConnectionReset,
            "broken pipe",
        )));
        assert!(!is_mysql_row_data_error(&io_err));
    }

    #[test]
    fn splits_mysql_geometry_srid_prefix_and_standard_wkb() {
        // MySQL internal POINT(1 2) with SRID=4326 (LE: e6 10 00 00)
        let mut raw = Vec::new();
        raw.extend_from_slice(&4326u32.to_le_bytes());
        raw.push(1u8); // WKB little-endian
        raw.extend_from_slice(&1u32.to_le_bytes()); // WKB Point = 1
        raw.extend_from_slice(&1.0f64.to_le_bytes());
        raw.extend_from_slice(&2.0f64.to_le_bytes());

        let (wkb, srid) = split_mysql_geometry_wkb_srid(&raw);
        assert_eq!(srid, 4326);
        assert_eq!(wkb, &raw[4..]);

        // Pure WKB without SRID prefix keeps srid=0
        let (pure_wkb, pure_srid) = split_mysql_geometry_wkb_srid(&raw[4..]);
        assert_eq!(pure_srid, 0);
        assert_eq!(pure_wkb, &raw[4..]);

        // Pure WKB whose bytes[4..9] accidentally have byte[4] == 1 and u32 % 1000 in 1..=7 (but > 3007)
        // must NOT be misclassified as having an SRID prefix.
        let mut tricky_pure_wkb = Vec::new();
        tricky_pure_wkb.push(1u8); // LE
        tricky_pure_wkb.extend_from_slice(&1u32.to_le_bytes()); // Point = 1 (bytes 1..5 -> byte[4] = 0!)
        // Craft bytes 4..9 so byte[4]=0 and BE u32(bytes 5..9) = 100_001 (% 1000 == 1, > 3007)
        tricky_pure_wkb.extend_from_slice(&100_001u32.to_be_bytes());
        tricky_pure_wkb.extend_from_slice(&[0u8; 12]);
        let (tricky_wkb, tricky_srid) = split_mysql_geometry_wkb_srid(&tricky_pure_wkb);
        assert_eq!(tricky_srid, 0);
        assert_eq!(tricky_wkb, tricky_pure_wkb.as_slice());
    }

    #[test]
    fn partial_update_triggers_targeted_update_for_both_upsert_and_replace_and_keyless_geometry_delete() {
        let schema = TableSchema {
            database: "db1".into(),
            table: "items".into(),
            columns: vec![
                rustcdc_schema::ColumnSchema::from_raw_type("id", "bigint"),
                rustcdc_schema::ColumnSchema::from_raw_type("name", "varchar(64)"),
                rustcdc_schema::ColumnSchema::from_raw_type("loc", "point"),
            ],
            primary_keys: vec!["id".into()],
            unique_keys: vec![],
            comment: None,
            table_model: Some("MYSQL".into()),
        };
        let pks = vec!["id".to_string()];
        let partial_cols = vec!["id".to_string(), "name".to_string()];
        let full_cols = vec!["id".to_string(), "name".to_string(), "loc".to_string()];

        // Partial update triggers targeted UPDATE in BOTH Upsert and Replace modes
        assert!(should_use_targeted_partial_update(
            true,
            WriteMode::Upsert,
            &pks,
            &partial_cols,
            Some(&schema)
        ));
        assert!(should_use_targeted_partial_update(
            true,
            WriteMode::Replace,
            &pks,
            &partial_cols,
            Some(&schema)
        ));
        // Full-column update or Insert uses fast batched path
        assert!(!should_use_targeted_partial_update(
            true,
            WriteMode::Replace,
            &pks,
            &full_cols,
            Some(&schema)
        ));
        assert!(!should_use_targeted_partial_update(
            false,
            WriteMode::Replace,
            &pks,
            &partial_cols,
            Some(&schema)
        ));

        // Keyless DELETE with GEOMETRY column wraps placeholder in ST_GeomFromWKB(?, ?) with SRID
        let mut raw_pt = Vec::new();
        raw_pt.extend_from_slice(&4326u32.to_le_bytes());
        raw_pt.push(1u8);
        raw_pt.extend_from_slice(&1u32.to_le_bytes());
        raw_pt.extend_from_slice(&1.0f64.to_le_bytes());
        raw_pt.extend_from_slice(&2.0f64.to_le_bytes());
        let row = RowRecord {
            columns: vec!["name".into(), "loc".into()],
            values: vec![
                CellValue::String("hq".into()),
                CellValue::Bytes(raw_pt.clone()),
            ],
        };
        let (sql, params) =
            build_delete_where_clause_and_params("db1", "items", &row, &[], Some(&schema))
                .unwrap();
        assert_eq!(
            sql,
            "DELETE FROM `db1`.`items` WHERE `name` = ? AND `loc` = ST_GeomFromWKB(?, ?) LIMIT 1"
        );
        assert_eq!(params.len(), 3);
        assert_eq!(params[1], Value::Bytes(raw_pt[4..].to_vec()));
        assert_eq!(params[2], Value::UInt(4326));
    }

    #[test]
    fn all_pk_table_upsert_uses_noop_on_duplicate_key_update_instead_of_insert_ignore() {
        let cols = vec!["user_id".into(), "role_id".into()];
        let pks = vec!["user_id".into(), "role_id".into()];
        let sql = build_batch_upsert_sql("db1", "user_roles", &cols, &pks, 2, WriteMode::Upsert);
        assert!(
            !sql.contains("INSERT IGNORE"),
            "all-PK upsert must not swallow errors with INSERT IGNORE: {}",
            sql
        );
        assert_eq!(
            sql,
            "INSERT INTO `db1`.`user_roles` (`user_id`, `role_id`) VALUES (?, ?), (?, ?) ON DUPLICATE KEY UPDATE `user_id` = `user_id`"
        );
    }

    #[test]
    fn fallback_unique_key_requires_all_non_null_columns_and_spatial_partial_update_wraps_where() {
        let mut c_email = rustcdc_schema::ColumnSchema::from_raw_type("email", "varchar(128)");
        c_email.nullable = true;
        let mut c_tenant = rustcdc_schema::ColumnSchema::from_raw_type("tenant_id", "bigint");
        c_tenant.nullable = false;
        let mut c_code = rustcdc_schema::ColumnSchema::from_raw_type("code", "varchar(64)");
        c_code.nullable = false;
        let mut c_geo = rustcdc_schema::ColumnSchema::from_raw_type("loc", "point");
        c_geo.nullable = false;
        let mut c_name = rustcdc_schema::ColumnSchema::from_raw_type("name", "varchar(64)");
        c_name.nullable = true;

        // First UK has a nullable column -> must be skipped in favor of second all-NOT-NULL UK
        let schema_mixed = TableSchema {
            database: "db1".into(),
            table: "items".into(),
            columns: vec![c_email.clone(), c_tenant.clone(), c_code.clone(), c_geo.clone(), c_name.clone()],
            primary_keys: vec![],
            unique_keys: vec![
                vec!["email".into()],
                vec!["tenant_id".into(), "code".into()],
            ],
            comment: None,
            table_model: Some("MYSQL".into()),
        };
        assert_eq!(
            select_effective_write_keys(&[], Some(&schema_mixed)),
            &["tenant_id".to_string(), "code".to_string()]
        );

        // When ALL unique keys contain a nullable column -> stay keyless (`&[]`)
        let schema_only_nullable_uk = TableSchema {
            database: "db1".into(),
            table: "items_nullable".into(),
            columns: vec![c_email, c_tenant],
            primary_keys: vec![],
            unique_keys: vec![vec!["tenant_id".into(), "email".into()]],
            comment: None,
            table_model: Some("MYSQL".into()),
        };
        assert!(select_effective_write_keys(&[], Some(&schema_only_nullable_uk)).is_empty());

        // Targeted partial UPDATE with GEOMETRY key wraps WHERE predicate with ST_GeomFromWKB(?, ?)
        let mut raw_pt = Vec::new();
        raw_pt.extend_from_slice(&4326u32.to_le_bytes());
        raw_pt.push(1u8);
        raw_pt.extend_from_slice(&1u32.to_le_bytes());
        raw_pt.extend_from_slice(&10.0f64.to_le_bytes());
        raw_pt.extend_from_slice(&20.0f64.to_le_bytes());
        let non_pk_name = "name".to_string();
        let non_pks = vec![&non_pk_name];
        let geo_pks = vec!["loc".to_string()];
        let upd_sql = build_targeted_partial_update_sql(
            "db1",
            "items",
            &non_pks,
            &geo_pks,
            Some(&schema_mixed),
        );
        assert_eq!(
            upd_sql,
            "UPDATE `db1`.`items` SET `name` = ? WHERE `loc` = ST_GeomFromWKB(?, ?)"
        );
        let row = RowRecord {
            columns: vec!["loc".into(), "name".into()],
            values: vec![
                CellValue::Bytes(raw_pt.clone()),
                CellValue::String("branch".into()),
            ],
        };
        let params = build_targeted_partial_update_params(
            &row,
            &non_pks,
            &geo_pks,
            Some(&schema_mixed),
        );
        assert_eq!(params.len(), 3);
        assert_eq!(params[0], Value::Bytes(b"branch".to_vec()));
        assert_eq!(params[1], Value::Bytes(raw_pt[4..].to_vec()));
        assert_eq!(params[2], Value::UInt(4326));
    }

    #[tokio::test]
    async fn keyless_mysql_table_rejects_update_in_upsert_or_replace_mode_fail_fast() {
        let ds = rustcdc_protocol::DataSourceSpec {
            id: 1,
            name: "mysql-keyless".into(),
            engine_type: rustcdc_protocol::EngineType::Mysql,
            protocol: None,
            host: "127.0.0.1".into(),
            port: 1, // unreachable port: validation must fail BEFORE opening connection
            http_port: None,
            database: "db1".into(),
            username: "root".into(),
            password: "".into(),
            verify_ssl: false,
            extra_config: std::collections::BTreeMap::new(),
        };
        let client = MysqlClient::connect(&ds, &rustcdc_protocol::EffectiveAdvancedParams::default(), "UTC")
            .unwrap();
        let events = vec![(
            DmlOp::Update,
            RowRecord {
                columns: vec!["a".into(), "b".into()],
                values: vec![CellValue::Int(1), CellValue::String("v2".into())],
            },
        )];
        let err_upsert = write_mysql_batch_with_schema(
            &client,
            "db1",
            "keyless_tbl",
            &[],
            &events,
            WriteMode::Upsert,
            false,
            None,
        )
        .await
        .unwrap_err();
        assert!(
            err_upsert.to_string().contains("FATAL_POLICY_ERROR"),
            "err={}",
            err_upsert
        );

        let err_replace = write_mysql_batch_with_schema(
            &client,
            "db1",
            "keyless_tbl",
            &[],
            &events,
            WriteMode::Replace,
            false,
            None,
        )
        .await
        .unwrap_err();
        assert!(err_replace.to_string().contains("FATAL_POLICY_ERROR"));

        // Append mode allows Update events (append-only)
        assert!(validate_mysql_batch_keyless_updates(
            "db1",
            "keyless_tbl",
            &[],
            &events,
            WriteMode::Append
        )
        .is_ok());
    }

    #[test]
    fn partial_update_plan_rejects_missing_pk_and_skips_pk_only_without_replace_fallthrough() {
        let pks = vec!["tenant_id".to_string(), "id".to_string()];

        // Missing PK column must error instead of falling through to upsert/replace
        let missing_pk_cols = vec!["id".to_string(), "name".to_string()];
        let err = plan_partial_update("db1", "orders", &pks, &missing_pk_cols).unwrap_err();
        assert!(err.to_string().contains("FATAL_POLICY_ERROR"), "err={}", err);

        // PK-only columns must no-op cleanly without falling through to REPLACE INTO
        let pk_only_cols = vec!["tenant_id".to_string(), "id".to_string()];
        assert_eq!(
            plan_partial_update("db1", "orders", &pks, &pk_only_cols).unwrap(),
            PartialUpdatePlan::NoOpPkOnly
        );

        // Normal partial update returns non-PK target columns
        let partial_cols = vec!["tenant_id".to_string(), "id".to_string(), "status".to_string()];
        assert_eq!(
            plan_partial_update("db1", "orders", &pks, &partial_cols).unwrap(),
            PartialUpdatePlan::TargetedUpdate(vec![&partial_cols[2]])
        );
    }

    #[tokio::test]
    async fn write_deadline_timeout_drops_boxed_future_and_closes_dedicated_socket() {
        use tokio::io::AsyncReadExt;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server_task = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 16];
            // Wait until client drops the dedicated connection on deadline timeout
            tokio::time::timeout(std::time::Duration::from_secs(5), sock.read(&mut buf)).await
        });

        let ds = rustcdc_protocol::DataSourceSpec {
            id: 2,
            name: "mysql-deadline-test".into(),
            engine_type: rustcdc_protocol::EngineType::Mysql,
            protocol: None,
            host: "127.0.0.1".into(),
            port: addr.port(),
            http_port: None,
            database: "db1".into(),
            username: "root".into(),
            password: "".into(),
            verify_ssl: false,
            extra_config: std::collections::BTreeMap::new(),
        };
        let client = MysqlClient::connect(
            &ds,
            &rustcdc_protocol::EffectiveAdvancedParams::default(),
            "UTC",
        )
        .unwrap();
        let events = vec![(
            DmlOp::Insert,
            RowRecord {
                columns: vec!["id".into()],
                values: vec![CellValue::Int(1)],
            },
        )];
        let err = write_mysql_batch_with_schema_and_deadline(
            &client,
            "db1",
            "t1",
            &["id".into()],
            &events,
            WriteMode::Upsert,
            false,
            None,
            Some(1),
        )
        .await
        .unwrap_err();
        assert!(err.to_string().contains("FENCING_CONFLICT"), "err={}", err);
        let read_res = server_task.await.unwrap();
        assert!(
            matches!(read_res, Ok(Ok(0))),
            "expected EOF after boxed write future was dropped, got {:?}",
            read_res
        );
    }

    #[test]
    fn decimal_pk_predicates_cast_to_exact_decimal_avoiding_double_truncation() {
        let mut pk_col = rustcdc_schema::ColumnSchema::from_raw_type("id", "decimal(20,0)");
        pk_col.is_primary_key = true;
        pk_col.numeric_precision = Some(20);
        pk_col.numeric_scale = Some(0);
        let val_col = rustcdc_schema::ColumnSchema::from_raw_type("name", "varchar(64)");
        let schema = TableSchema {
            database: "app".into(),
            table: "snowflake_orders".into(),
            columns: vec![pk_col, val_col],
            primary_keys: vec!["id".into()],
            unique_keys: vec![],
            comment: None,
            table_model: None,
        };
        let non_pk = ["name".to_string()];
        let non_pk_refs: Vec<&String> = non_pk.iter().collect();
        let upd = build_targeted_partial_update_sql(
            "app",
            "snowflake_orders",
            &non_pk_refs,
            &["id".into()],
            Some(&schema),
        );
        assert!(
            upd.contains("WHERE `id` = CAST(? AS DECIMAL(20, 0))"),
            "partial UPDATE WHERE must CAST decimal PK param, got: {upd}"
        );

        let row = RowRecord {
            columns: vec!["id".into()],
            values: vec![CellValue::Decimal("12345678901234567891".into())],
        };
        let (del_sql, _) = build_delete_where_clause_and_params(
            "app",
            "snowflake_orders",
            &row,
            &["id".into()],
            Some(&schema),
        )
        .unwrap();
        assert!(
            del_sql.contains("`id` = CAST(? AS DECIMAL(20, 0))"),
            "DELETE WHERE must CAST decimal PK param, got: {del_sql}"
        );
    }
}
