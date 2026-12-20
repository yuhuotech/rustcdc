use crate::types::{
    build_mssql_composite_cursor_predicate_with_schema, build_mssql_delete_sql,
    build_mssql_keyset_select_list, build_mssql_select_list, build_mssql_upsert_sql,
    escape_mssql_ident, filter_mssql_writable_columns, qualify_mssql_table, tiberius_row_to_record,
};
use anyhow::{anyhow, Context, Result};
use async_trait::async_trait;
use chrono::Utc;
use futures::TryStreamExt;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;
use tiberius::{AuthMethod, Client, Config, EncryptionLevel, Query};
use tokio::net::TcpStream;
use tokio::sync::watch;
use tokio_util::compat::{Compat, TokioAsyncWriteCompatExt};
use tracing::{debug, info};
use rustcdc_connector_api::{
    BatchCallback, BatchSink, BatchSource, CatalogClient, SinkWriteOutcome, SplitPlan,
    StreamCallback, StreamMessage, StreamingSource,
};
use rustcdc_protocol::{
    CellValue, ChangeEvent, DataSourceSpec, DmlOp, EffectiveAdvancedParams, EngineType, ResourceId,
    RowRecord, WriteMode,
};
use rustcdc_schema::{
    build_create_table_ddl, ColumnSchema, CreateTableOptions, TableIndexMeta, TableSchema,
};

const MSSQL_MAX_PARAMS_PER_BATCH: usize = 1800; // SQL Server hard limit is 2100 params/RPC
pub const MSSQL_ZERO_LSN: &str = "0x00000000000000000000";

pub(crate) const MSSQL_COLS_INTROSPECT_SQL: &str = "\
SELECT c.name, \
       CASE WHEN ty.is_user_defined = 1 AND ty.is_assembly_type = 0 THEN sty.name ELSE ty.name END AS type_name, \
       CAST(c.max_length AS INT), \
       CAST(c.precision AS INT), CAST(c.scale AS INT), \
       c.is_nullable, c.is_identity, c.is_computed, \
       OBJECT_DEFINITION(c.default_object_id) AS default_def \
FROM sys.columns c \
JOIN sys.types ty ON c.user_type_id = ty.user_type_id \
LEFT JOIN sys.types sty ON ty.system_type_id = sty.user_type_id AND ty.system_type_id = sty.system_type_id \
JOIN sys.tables t ON c.object_id = t.object_id \
JOIN sys.schemas s ON t.schema_id = s.schema_id \
WHERE s.name = @P1 AND t.name = @P2 \
ORDER BY c.column_id";

pub(crate) const MSSQL_CDC_CAPTURE_LOOKUP_SQL: &str = "\
SELECT ct.capture_instance \
FROM cdc.change_tables ct \
JOIN sys.tables t ON ct.source_object_id = t.object_id \
JOIN sys.schemas s ON t.schema_id = s.schema_id \
WHERE s.name = @P1 AND t.name = @P2 \
ORDER BY ct.create_date DESC";

pub type MssqlClient = Client<Compat<TcpStream>>;

/// Resolves SQL Server TDS encryption level from `ds.extra_config["encrypt"]`:
/// - `"off" | "false" | "disable"` (or JSON `false`) => `EncryptionLevel::Off` (encrypts login only)
/// - `"not_supported" | "danger_plaintext"` => `EncryptionLevel::NotSupported` (no TLS at all)
/// - `"strict"` => `EncryptionLevel::Strict` (TDS 8.0 strict TLS)
/// - `"required" | "true"` (or JSON `true`) => `EncryptionLevel::Required`
/// - default / `"on"` => `EncryptionLevel::On`
pub fn resolve_mssql_encryption_level(ds: &DataSourceSpec) -> EncryptionLevel {
    match ds.extra_config.get("encrypt") {
        Some(serde_json::Value::Bool(false)) => EncryptionLevel::Off,
        Some(serde_json::Value::Bool(true)) => EncryptionLevel::Required,
        Some(serde_json::Value::String(s)) => match s.trim().to_ascii_lowercase().as_str() {
            "off" | "false" | "disable" => EncryptionLevel::Off,
            "not_supported" | "danger_plaintext" => EncryptionLevel::NotSupported,
            "strict" => EncryptionLevel::Strict,
            "required" | "true" => EncryptionLevel::Required,
            _ => EncryptionLevel::On,
        },
        _ => EncryptionLevel::On,
    }
}

/// Returns true ONLY for deterministic SQL Server data/constraint error codes.
/// Infrastructure, I/O, TLS, protocol, deadlock (1205), lock timeout (1222), log-full (9002),
/// permission (229), and MERGE cardinality (8672) errors return false.
pub fn is_mssql_dirty_error_code(code: u32) -> bool {
    matches!(
        code,
        241 | 242 | 245 | 248 | 257 | 260 | 295 | 515 | 547 | 2601 | 2627 | 2628 | 6522 | 8114
            | 8115 | 8152
    )
}

/// Returns true ONLY when a `tiberius::Error` is a deterministic SQL Server row-level dirty error.
pub fn is_mssql_deterministic_dirty_error(err: &tiberius::error::Error) -> bool {
    err.code().is_some_and(is_mssql_dirty_error_code)
}

pub(crate) fn should_reintrospect_mssql_target_schema(
    target_schema: Option<&TableSchema>,
) -> bool {
    match target_schema {
        Some(ts) => ts.columns.is_empty() || ts.table_model.as_deref() != Some("SQLSERVER"),
        None => true,
    }
}

fn normalize_mssql_pk_cell(cell: &CellValue, dt: &str) -> Option<String> {
    if cell.is_null() {
        return None;
    }
    let dt_lower = dt.trim().to_ascii_lowercase();
    match dt_lower.as_str() {
        "tinyint" | "smallint" | "int" | "bigint" => cell
            .to_display_string()
            .map(|s| s.trim().parse::<i128>().map(|n| n.to_string()).unwrap_or(s)),
        "binary" | "varbinary" | "image" => match cell {
            CellValue::Bytes(b) => Some(hex::encode(b)),
            CellValue::String(s) => {
                let stripped = s
                    .trim()
                    .strip_prefix("0x")
                    .or_else(|| s.trim().strip_prefix("0X"))
                    .or_else(|| s.trim().strip_prefix("\\x"))
                    .or_else(|| s.trim().strip_prefix("\\X"))
                    .unwrap_or(s.trim());
                Some(stripped.to_ascii_lowercase())
            }
            other => other.to_display_string().map(|s| s.to_ascii_lowercase()),
        },
        "uniqueidentifier" | "varchar" | "char" | "nvarchar" | "nchar" => {
            cell.to_display_string().map(|s| s.trim_end().to_ascii_lowercase())
        }
        _ => cell.to_display_string(),
    }
}

pub(crate) fn normalized_mssql_pk_tuple(
    row: &RowRecord,
    pks: &[String],
    schema: Option<&TableSchema>,
) -> Vec<Option<String>> {
    pks.iter()
        .map(|k| {
            let dt = schema
                .and_then(|ts| ts.column(k))
                .map(|c| c.data_type.as_str())
                .unwrap_or("");
            row.get(k).and_then(|v| normalize_mssql_pk_cell(v, dt))
        })
        .collect()
}

/// Finds the exclusive end index of a contiguous non-Delete slice starting at `start` with matching
/// column order, capped by `max_rows` and splitting before any duplicate PK when `MERGE` is used
/// (preventing SQL Server `Msg 8672`).
pub(crate) fn find_mssql_upsert_slice_end(
    events: &[(DmlOp, RowRecord)],
    start: usize,
    pks: &[String],
    mode: WriteMode,
    max_rows: usize,
    schema: Option<&TableSchema>,
) -> usize {
    let first_cols = &events[start].1.columns;
    let check_dup_pk = mode != WriteMode::Append && !pks.is_empty();
    let mut seen_pks: HashSet<Vec<Option<String>>> = HashSet::new();
    let mut idx = start;
    while idx < events.len()
        && events[idx].0 != DmlOp::Delete
        && &events[idx].1.columns == first_cols
        && (idx - start) < max_rows
    {
        if check_dup_pk {
            let pk_tuple = normalized_mssql_pk_tuple(&events[idx].1, pks, schema);
            if !seen_pks.insert(pk_tuple) && idx > start {
                break;
            }
        }
        idx += 1;
    }
    idx
}

/// Builds the MIN/MAX boundary probe query for `plan_splits`.
/// Applies `COLLATE Latin1_General_BIN2` + `NVARCHAR(MAX)` + `MAX(LEN(...))` for string keys,
/// `CONVERT(..., 127)` for `datetimeoffset`, style `23` for `date`, and ISO `126` for `datetime`/`datetime2`/`smalldatetime`.
pub fn build_mssql_min_max_sql(
    fq: &str,
    pk_col: &str,
    dt: &str,
    base_where: Option<&str>,
) -> Option<String> {
    let pk_id = escape_mssql_ident(pk_col);
    let where_sql = match base_where.map(str::trim).filter(|s| !s.is_empty()) {
        Some(w) => format!(" WHERE ({w})"),
        None => String::new(),
    };
    match dt.trim().to_ascii_lowercase().as_str() {
        "tinyint" | "smallint" | "int" | "bigint" => Some(format!(
            "SELECT CAST(MIN({pk_id}) AS NVARCHAR(64)), CAST(MAX({pk_id}) AS NVARCHAR(64)) FROM {fq}{where_sql}"
        )),
        "datetimeoffset" => Some(format!(
            "SELECT CONVERT(NVARCHAR(64), MIN({pk_id}), 127), CONVERT(NVARCHAR(64), MAX({pk_id}), 127) FROM {fq}{where_sql}"
        )),
        "date" => Some(format!(
            "SELECT CONVERT(NVARCHAR(32), MIN({pk_id}), 23), CONVERT(NVARCHAR(32), MAX({pk_id}), 23) FROM {fq}{where_sql}"
        )),
        "datetime" | "datetime2" | "smalldatetime" => Some(format!(
            "SELECT CONVERT(NVARCHAR(64), MIN({pk_id}), 126), CONVERT(NVARCHAR(64), MAX({pk_id}), 126) FROM {fq}{where_sql}"
        )),
        "uniqueidentifier" => Some(format!(
            "SELECT MIN(CAST({pk_id} AS NVARCHAR(64)) COLLATE Latin1_General_BIN2), MAX(CAST({pk_id} AS NVARCHAR(64)) COLLATE Latin1_General_BIN2), CAST(36 AS BIGINT) FROM {fq}{where_sql}"
        )),
        "varchar" | "char" | "nvarchar" | "nchar" => Some(format!(
            "SELECT CAST(MIN(CAST({pk_id} AS NVARCHAR(MAX)) COLLATE Latin1_General_BIN2) AS NVARCHAR(MAX)), CAST(MAX(CAST({pk_id} AS NVARCHAR(MAX)) COLLATE Latin1_General_BIN2) AS NVARCHAR(MAX)), CAST(MAX(LEN({pk_id})) AS BIGINT) FROM {fq}{where_sql}"
        )),
        _ => None,
    }
}

/// Formats a temporal split boundary literal into locale-independent ISO-8601 `T` form matching
/// SQL Server target column fractional precision so `Msg 241`/`242` never occurs.
pub fn format_mssql_temporal_split_bound(raw: &str, dt: &str) -> String {
    let s = raw.trim();
    match dt.trim().to_ascii_lowercase().as_str() {
        "date" => {
            if s.len() >= 10 {
                s[..10].to_string()
            } else {
                s.to_string()
            }
        }
        "smalldatetime" => {
            let iso = s.replacen(' ', "T", 1);
            match iso.split_once('.') {
                Some((head, _)) => head.to_string(),
                None => iso,
            }
        }
        "datetime" => {
            let iso = s.replacen(' ', "T", 1);
            match iso.split_once('.') {
                Some((head, frac)) => {
                    let trimmed_frac = &frac[..frac.len().min(3)];
                    if trimmed_frac.is_empty() {
                        head.to_string()
                    } else {
                        format!("{head}.{trimmed_frac}")
                    }
                }
                None => iso,
            }
        }
        "datetime2" => {
            let iso = s.replacen(' ', "T", 1);
            match iso.split_once('.') {
                Some((head, frac)) => {
                    let trimmed_frac = &frac[..frac.len().min(7)];
                    if trimmed_frac.is_empty() {
                        head.to_string()
                    } else {
                        format!("{head}.{trimmed_frac}")
                    }
                }
                None => iso,
            }
        }
        "datetimeoffset" => {
            let iso = s.replacen(' ', "T", 1);
            let tz_start = iso
                .rfind('Z')
                .or_else(|| iso.rfind(['+', '-']).filter(|&pos| pos >= 10));
            let (dt_part, tz_part) = match tz_start {
                Some(idx) => (&iso[..idx], &iso[idx..]),
                None => (iso.as_str(), ""),
            };
            match dt_part.split_once('.') {
                Some((head, frac)) => {
                    let trimmed_frac = &frac[..frac.len().min(7)];
                    if trimmed_frac.is_empty() {
                        format!("{head}{tz_part}")
                    } else {
                        format!("{head}.{trimmed_frac}{tz_part}")
                    }
                }
                None => format!("{dt_part}{tz_part}"),
            }
        }
        _ => s.to_string(),
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn build_mssql_range_splits(
    pk_col: &str,
    dt: &str,
    nullable: bool,
    base_where: Option<&str>,
    pks: &[String],
    lo: &str,
    hi: &str,
    max_char_len: Option<i64>,
    parts: usize,
) -> Result<Vec<SplitPlan>> {
    let dt_lower = dt.trim().to_ascii_lowercase();
    let pk_id = escape_mssql_ident(pk_col);
    let kind = match dt_lower.as_str() {
        "tinyint" | "smallint" | "int" | "bigint" => "numeric",
        "varchar" | "char" | "nvarchar" | "nchar" | "uniqueidentifier" => "string",
        "date" | "datetime" | "datetime2" | "smalldatetime" | "datetimeoffset" => "temporal",
        _ => return Ok(Vec::new()),
    };

    if kind == "string" && dt_lower != "uniqueidentifier" && max_char_len.is_some_and(|n| n > 256) {
        return Ok(Vec::new());
    }

    let mut splits: Vec<SplitPlan> = Vec::new();
    if kind == "numeric" {
        if let (Ok(n_lo), Ok(n_hi)) = (lo.trim().parse::<i128>(), hi.trim().parse::<i128>()) {
            let ranges = rustcdc_connector_api::split_util::split_i128_range(n_lo, n_hi, parts);
            for (idx, (r_lo, r_hi, is_last)) in ranges.into_iter().enumerate() {
                let op = if is_last { "<=" } else { "<" };
                let pred = format!("({pk_id} >= {r_lo} AND {pk_id} {op} {r_hi})");
                let combined = match base_where {
                    Some(w) => format!("({w}) AND {pred}"),
                    None => pred,
                };
                splits.push(SplitPlan {
                    split_id: idx as u64,
                    description: format!("SQL Server numeric split {idx}"),
                    spec: serde_json::to_value(MssqlSplitSpec {
                        custom_where: Some(combined),
                        custom_sql: None,
                        primary_keys: pks.to_vec(),
                    })?,
                    estimated_rows: None,
                });
            }
        }
    } else if kind == "temporal" {
        if let Ok(ranges) =
            rustcdc_connector_api::split_util::split_timestamp_range(lo, hi, parts)
        {
            // Collect formatted boundaries and deduplicate adjacent identical bounds (e.g. smalldatetime).
            let mut bounds: Vec<String> = Vec::with_capacity(ranges.len() + 1);
            for (idx, (r_lo, r_hi, is_last)) in ranges.into_iter().enumerate() {
                if idx == 0 {
                    bounds.push(format_mssql_temporal_split_bound(&r_lo, &dt_lower));
                }
                let f_hi = format_mssql_temporal_split_bound(&r_hi, &dt_lower);
                if bounds.last().is_none_or(|prev| prev != &f_hi) || is_last {
                    if bounds.last().is_some_and(|prev| prev == &f_hi) {
                        continue;
                    }
                    bounds.push(f_hi);
                }
            }
            if bounds.len() >= 2 {
                let n = bounds.len() - 1;
                for idx in 0..n {
                    let is_last = idx + 1 == n;
                    let op = if is_last { "<=" } else { "<" };
                    let pred = format!(
                        "({pk_id} >= N'{}' AND {pk_id} {op} N'{}')",
                        bounds[idx].replace('\'', "''"),
                        bounds[idx + 1].replace('\'', "''"),
                    );
                    let combined = match base_where {
                        Some(w) => format!("({w}) AND {pred}"),
                        None => pred,
                    };
                    splits.push(SplitPlan {
                        split_id: idx as u64,
                        description: format!("SQL Server temporal split {idx}"),
                        spec: serde_json::to_value(MssqlSplitSpec {
                            custom_where: Some(combined),
                            custom_sql: None,
                            primary_keys: pks.to_vec(),
                        })?,
                        estimated_rows: None,
                    });
                }
            }
        }
    } else if let Ok(ranges) =
        rustcdc_connector_api::split_util::split_ascii_string_range(lo, hi, parts)
    {
        let lhs = if dt_lower == "uniqueidentifier" {
            format!("CAST({pk_id} AS NVARCHAR(64)) COLLATE Latin1_General_BIN2")
        } else {
            format!("{pk_id} COLLATE Latin1_General_BIN2")
        };
        for (idx, (r_lo, r_hi, is_last)) in ranges.into_iter().enumerate() {
            let op = if is_last { "<=" } else { "<" };
            let pred = format!(
                "({lhs} >= N'{}' AND {lhs} {op} N'{}')",
                r_lo.replace('\'', "''"),
                r_hi.replace('\'', "''"),
            );
            let combined = match base_where {
                Some(w) => format!("({w}) AND {pred}"),
                None => pred,
            };
            splits.push(SplitPlan {
                split_id: idx as u64,
                description: format!("SQL Server string split {idx}"),
                spec: serde_json::to_value(MssqlSplitSpec {
                    custom_where: Some(combined),
                    custom_sql: None,
                    primary_keys: pks.to_vec(),
                })?,
                estimated_rows: None,
            });
        }
    }

    if splits.len() > 1 && nullable {
        let np = format!("{pk_id} IS NULL");
        let combined = match base_where {
            Some(w) => format!("({w}) AND ({np})"),
            None => np,
        };
        splits.push(SplitPlan {
            split_id: splits.len() as u64,
            description: format!("SQL Server {pk_col} IS NULL"),
            spec: serde_json::to_value(MssqlSplitSpec {
                custom_where: Some(combined),
                custom_sql: None,
                primary_keys: pks.to_vec(),
            })?,
            estimated_rows: None,
        });
    }
    Ok(splits)
}

/// Resolves keyset pagination primary keys strictly from verified table PRIMARY KEY metadata.
/// Never falls back to an arbitrary/nullable `split_key` or `custom_sql` column: keyset `>`
/// pagination requires uniqueness and NOT NULL, otherwise duplicate values across page boundaries
/// or `IS NULL` splits silently drop rows.
pub fn resolve_mssql_keyset_pks(
    custom_sql: Option<&str>,
    schema: Option<&TableSchema>,
) -> Vec<String> {
    if custom_sql.is_some() {
        return Vec::new();
    }
    schema
        .filter(|ts| !ts.primary_keys.is_empty())
        .map(|ts| ts.primary_keys.clone())
        .unwrap_or_default()
}

pub fn validate_mssql_cdc_mode(ds: &DataSourceSpec) -> Result<()> {
    let cdc_mode = ds
        .extra_config
        .get("cdc_mode")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("cdc")
        .to_ascii_lowercase();
    if cdc_mode != "cdc" {
        return Err(anyhow!(
            "FATAL_POLICY_ERROR: SQL Server streaming currently only supports cdc_mode='cdc' (got '{}')",
            cdc_mode
        ));
    }
    Ok(())
}

/// Resolves the `(from_hex, to_hex, allow_clamp_below_min)` CDC polling window.
/// When `last_lsn` is `None` (freshly CDC-enabled DB where `fn_cdc_get_max_lsn()` returned `NULL`)
/// and `max_lsn` later becomes `Some(to_hex)`, starts from `0x00000000000000000000` with clamping allowed.
pub fn resolve_mssql_cdc_poll_window(
    last_lsn: Option<&str>,
    max_lsn: Option<&str>,
) -> Option<(String, String, bool)> {
    let to_hex = max_lsn?.trim();
    if to_hex.is_empty() {
        return None;
    }
    match last_lsn.map(str::trim).filter(|s| !s.is_empty()) {
        None => Some((MSSQL_ZERO_LSN.to_string(), to_hex.to_string(), true)),
        Some(from_hex) if to_hex.eq_ignore_ascii_case(from_hex) => None,
        Some(from_hex) => Some((
            from_hex.to_string(),
            to_hex.to_string(),
            from_hex.eq_ignore_ascii_case(MSSQL_ZERO_LSN),
        )),
    }
}

/// Builds the T-SQL CDC range query projecting `[__$operation]` plus `build_mssql_select_list`
/// (preserving spatial WKT+SRID & hierarchyid text), ordering by `__$start_lsn, __$seqval, __$operation ASC`,
/// and raising `FATAL_POLICY_ERROR` when resuming from an established checkpoint whose history was purged.
pub fn build_mssql_cdc_poll_sql(
    cap_inst: &str,
    schema: &TableSchema,
    allow_clamp_below_min: bool,
) -> String {
    let safe_cap = cap_inst.replace(']', "]]");
    let cap_lit = cap_inst.replace('\'', "''");
    let select_cols = build_mssql_select_list(&[], Some(schema));
    let below_min_guard = if allow_clamp_below_min {
        "IF @min IS NOT NULL AND @from < @min SET @from = @min;".to_string()
    } else {
        format!(
            "IF @min IS NOT NULL AND @from < @min THROW 51000, N'FATAL_POLICY_ERROR: SQL Server CDC retention purged history before checkpoint LSN for capture instance {cap_lit}', 1;"
        )
    };
    format!(
        "DECLARE @from BINARY(10) = sys.fn_cdc_increment_lsn(CONVERT(BINARY(10), @P1, 1)); \
         DECLARE @to   BINARY(10) = CONVERT(BINARY(10), @P2, 1); \
         DECLARE @min  BINARY(10) = sys.fn_cdc_get_min_lsn(N'{cap_lit}'); \
         {below_min_guard} \
         IF @min IS NOT NULL AND @from <= @to \
           SELECT [__$operation], {select_cols} FROM cdc.[fn_cdc_get_all_changes_{safe_cap}](@from, @to, N'all update old') \
           ORDER BY __$start_lsn, __$seqval, __$operation ASC;"
    )
}

/// Translates one decoded SQL Server CDC row (`op_code` 1/2/3/4) into zero, one, or two `ChangeEvent`s,
/// splitting PK-changing `op=3`/`op=4` update pairs into `Delete(old)` followed by `Insert(new)`.
pub fn translate_mssql_cdc_row(
    res: &ResourceId,
    op_code: i32,
    data_row: RowRecord,
    primary_keys: &[String],
    pending_before: &mut Option<RowRecord>,
    now_ms: i64,
) -> Vec<ChangeEvent> {
    match op_code {
        1 => {
            *pending_before = None;
            vec![ChangeEvent {
                source_db: res.namespace.clone(),
                source_table: res.name.clone(),
                op: DmlOp::Delete,
                row: data_row,
                before_row: None,
                event_ts_ms: now_ms,
                read_ts_ms: now_ms,
            }]
        }
        2 => {
            *pending_before = None;
            vec![ChangeEvent {
                source_db: res.namespace.clone(),
                source_table: res.name.clone(),
                op: DmlOp::Insert,
                row: data_row,
                before_row: None,
                event_ts_ms: now_ms,
                read_ts_ms: now_ms,
            }]
        }
        3 => {
            *pending_before = Some(data_row);
            Vec::new()
        }
        4 => {
            let before = pending_before.take();
            if let Some(old_row) = before {
                let pk_changed = !primary_keys.is_empty()
                    && primary_keys
                        .iter()
                        .any(|pk| old_row.get(pk) != data_row.get(pk));
                if pk_changed {
                    return vec![
                        ChangeEvent {
                            source_db: res.namespace.clone(),
                            source_table: res.name.clone(),
                            op: DmlOp::Delete,
                            row: old_row,
                            before_row: None,
                            event_ts_ms: now_ms,
                            read_ts_ms: now_ms,
                        },
                        ChangeEvent {
                            source_db: res.namespace.clone(),
                            source_table: res.name.clone(),
                            op: DmlOp::Insert,
                            row: data_row,
                            before_row: None,
                            event_ts_ms: now_ms,
                            read_ts_ms: now_ms,
                        },
                    ];
                }
                return vec![ChangeEvent {
                    source_db: res.namespace.clone(),
                    source_table: res.name.clone(),
                    op: DmlOp::Update,
                    row: data_row,
                    before_row: Some(old_row),
                    event_ts_ms: now_ms,
                    read_ts_ms: now_ms,
                }];
            }
            vec![ChangeEvent {
                source_db: res.namespace.clone(),
                source_table: res.name.clone(),
                op: DmlOp::Update,
                row: data_row,
                before_row: None,
                event_ts_ms: now_ms,
                read_ts_ms: now_ms,
            }]
        }
        _ => Vec::new(),
    }
}

/// Extracts cursor `CellValue`s for `primary_keys` (reading trailing `__rcdc_pk_{i}__` aliases
/// for PK columns absent from the user projection) and strips those internal trailing columns
/// from every `RowRecord` before handing batches downstream.
pub(crate) fn extract_cursor_and_strip_extra_pks(
    records: &mut [RowRecord],
    primary_keys: &[String],
    extra_pk_aliases: &[(usize, String)],
) -> Option<Vec<CellValue>> {
    let extra_alias_map: BTreeMap<usize, &str> = extra_pk_aliases
        .iter()
        .map(|(i, a)| (*i, a.as_str()))
        .collect();
    let next_cur = records.last().and_then(|last| {
        primary_keys
            .iter()
            .enumerate()
            .map(|(pk_idx, pk)| {
                let lookup = extra_alias_map
                    .get(&pk_idx)
                    .copied()
                    .unwrap_or(pk.as_str());
                last.get(lookup).filter(|v| !v.is_null()).cloned()
            })
            .collect::<Option<Vec<CellValue>>>()
    });
    let strip_count = extra_pk_aliases.len();
    if strip_count > 0 {
        for rec in records.iter_mut() {
            let keep = rec.columns.len().saturating_sub(strip_count);
            rec.columns.truncate(keep);
            rec.values.truncate(keep);
        }
    }
    next_cur
}

/// Emits `StreamMessage::Offset(to_hex)` and updates `last_lsn` ONLY when `completed_cycle == true`.
pub(crate) async fn finalize_mssql_cdc_cycle(
    completed_cycle: bool,
    to_hex: String,
    last_lsn: &mut Option<String>,
    on_message: &mut StreamCallback<'_>,
) -> Result<()> {
    if completed_cycle {
        on_message(StreamMessage::Offset(json!({
            "mode": "sqlserver_cdc",
            "lsn": to_hex,
        })))
        .await?;
        *last_lsn = Some(to_hex);
    }
    Ok(())
}

enum MssqlExecError {
    Tiberius(tiberius::error::Error),
    TimedOut(String),
}

impl MssqlExecError {
    fn into_anyhow(self, ctx: &str) -> anyhow::Error {
        match self {
            MssqlExecError::Tiberius(e) => anyhow!("{ctx}: {e}"),
            MssqlExecError::TimedOut(msg) => anyhow!("{msg}"),
        }
    }
}

async fn exec_simple_drain(
    client: &mut MssqlClient,
    timeout: Duration,
    sql: &str,
    label: &str,
) -> std::result::Result<(), MssqlExecError> {
    tokio::time::timeout(timeout, async {
        let stream = client.simple_query(sql).await?;
        stream.into_results().await?;
        Ok::<(), tiberius::error::Error>(())
    })
    .await
    .map_err(|_| MssqlExecError::TimedOut(format!("{label} timed out")))?
    .map_err(MssqlExecError::Tiberius)
}

async fn rollback_open_mssql_tx(client: &mut MssqlClient) {
    let _ = tokio::time::timeout(Duration::from_secs(5), async {
        if let Ok(stream) = client
            .simple_query("IF @@TRANCOUNT > 0 ROLLBACK TRAN;")
            .await
        {
            let _ = stream.into_results().await;
        }
    })
    .await;
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct MssqlSplitSpec {
    #[serde(default)]
    custom_where: Option<String>,
    #[serde(default)]
    custom_sql: Option<String>,
    #[serde(default)]
    primary_keys: Vec<String>,
}

#[derive(Clone)]
pub struct SqlServerConnector {
    pub(crate) ds: DataSourceSpec,
    #[allow(dead_code)]
    pub(crate) adv: EffectiveAdvancedParams,
    pub(crate) timeout: Duration,
    /// Cancel-safe reusable write connection (taken during write_batch and returned only after clean COMMIT).
    pub(crate) write_conn: Arc<tokio::sync::Mutex<Option<MssqlClient>>>,
    /// Per-(schema, table) cached target TableSchema avoiding repeated sys.indexes/sys.columns queries per batch.
    pub(crate) target_schema_cache: Arc<tokio::sync::RwLock<HashMap<(String, String), TableSchema>>>,
}

impl SqlServerConnector {
    pub fn new(ds: &DataSourceSpec, adv: &EffectiveAdvancedParams) -> Result<Self> {
        Ok(Self {
            ds: ds.clone(),
            adv: adv.clone(),
            timeout: Duration::from_secs(adv.query_timeout_secs.clamp(10, 3600)),
            write_conn: Arc::new(tokio::sync::Mutex::new(None)),
            target_schema_cache: Arc::new(tokio::sync::RwLock::new(HashMap::new())),
        })
    }

    pub(crate) fn resolve_schema(&self, res: &ResourceId) -> String {
        if let Some(s) = res.schema.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
            return s.to_string();
        }
        if !res.namespace.trim().is_empty() && res.namespace.trim() != "_default" {
            return res.namespace.trim().to_string();
        }
        self.ds
            .extra_config
            .get("schema")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("dbo")
            .to_string()
    }

    pub(crate) async fn connect(&self) -> Result<MssqlClient> {
        let mut config = Config::new();
        config.host(&self.ds.host);
        config.port(if self.ds.port == 0 { 1433 } else { self.ds.port });
        if !self.ds.database.trim().is_empty() {
            config.database(self.ds.database.trim());
        }
        config.authentication(AuthMethod::sql_server(&self.ds.username, &self.ds.password));

        config.encryption(resolve_mssql_encryption_level(&self.ds));
        let trust_cert = self
            .ds
            .extra_config
            .get("trust_server_certificate")
            .and_then(|v| v.as_bool())
            .unwrap_or(!self.ds.verify_ssl);
        if trust_cert {
            config.trust_cert();
        }

        let addr = config.get_addr();
        let tcp = tokio::time::timeout(Duration::from_secs(15), TcpStream::connect(addr))
            .await
            .map_err(|_| anyhow!("SQL Server TCP connect timed out: {}:{}", self.ds.host, self.ds.port))?
            .with_context(|| format!("SQL Server TCP connect failed: {}:{}", self.ds.host, self.ds.port))?;
        tcp.set_nodelay(true)?;
        let client = tokio::time::timeout(
            Duration::from_secs(15),
            Client::connect(config, tcp.compat_write()),
        )
        .await
        .map_err(|_| anyhow!("SQL Server TDS handshake timed out"))?
        .context("SQL Server TDS handshake failed")?;
        Ok(client)
    }

    /// Queries a single scalar string (used by reconciliation).
    pub async fn query_scalar_string(&self, sql: &str) -> Result<Option<String>> {
        let mut client = self.connect().await?;
        let row = tokio::time::timeout(self.timeout, async {
            client.simple_query(sql).await?.into_row().await
        })
        .await
        .map_err(|_| anyhow!("SQL Server query_scalar_string timed out"))??;
        Ok(row.and_then(|r| {
            let rec = tiberius_row_to_record(&r, None);
            rec.values.first().and_then(|v| v.to_display_string())
        }))
    }

    /// Queries the first column as strings (used by reconciliation).
    pub async fn query_string_column(&self, sql: &str) -> Result<Vec<String>> {
        let mut client = self.connect().await?;
        let rows = tokio::time::timeout(self.timeout, async {
            client.simple_query(sql).await?.into_first_result().await
        })
        .await
        .map_err(|_| anyhow!("SQL Server query_string_column timed out"))??;
        let mut out = Vec::with_capacity(rows.len());
        for r in rows {
            let rec = tiberius_row_to_record(&r, None);
            if let Some(s) = rec.values.first().and_then(|v| v.to_display_string()) {
                out.push(s);
            }
        }
        Ok(out)
    }

    /// Queries full `RowRecord` rows from a read-only SQL statement (used for field diff & DQL-on-CDC).
    pub async fn query_records(
        &self,
        sql: &str,
        params: &[Option<String>],
        schema: Option<&TableSchema>,
    ) -> Result<Vec<RowRecord>> {
        let mut client = self.connect().await?;
        let mut q = Query::new(sql);
        for p in params {
            q.bind(p.as_deref());
        }
        let rows = tokio::time::timeout(self.timeout, async {
            q.query(&mut client).await?.into_first_result().await
        })
        .await
        .map_err(|_| anyhow!("SQL Server query_records timed out"))??;
        Ok(rows
            .iter()
            .map(|r| tiberius_row_to_record(r, schema))
            .collect())
    }
}

#[async_trait]
impl CatalogClient for SqlServerConnector {
    async fn ping(&self) -> Result<()> {
        let mut client = self.connect().await?;
        let _ = tokio::time::timeout(self.timeout, async {
            client.simple_query("SELECT 1").await?.into_row().await
        })
        .await
        .map_err(|_| anyhow!("SQL Server ping timed out"))??;
        debug!("SQL Server ping ok: {}:{}", self.ds.host, self.ds.port);
        Ok(())
    }

    async fn list_namespaces(&self) -> Result<Vec<String>> {
        let mut client = self.connect().await?;
        let rows = tokio::time::timeout(self.timeout, async {
            client
                .simple_query(
                    "SELECT name FROM sys.schemas \
                     WHERE name NOT IN ('sys', 'INFORMATION_SCHEMA', 'guest', 'db_owner', 'db_accessadmin', \
                                        'db_securityadmin', 'db_ddladmin', 'db_backupoperator', 'db_datareader', \
                                        'db_datawriter', 'db_denydatareader', 'db_denydatawriter', 'cdc') \
                     ORDER BY name",
                )
                .await?
                .into_first_result()
                .await
        })
        .await
        .map_err(|_| anyhow!("SQL Server list_namespaces timed out"))??;
        Ok(rows
            .into_iter()
            .filter_map(|r| r.get::<&str, _>(0).map(String::from))
            .collect())
    }

    async fn list_resources(&self, namespace: &str) -> Result<Vec<String>> {
        let mut client = self.connect().await?;
        let schema = if namespace.trim().is_empty() || namespace == "_default" {
            "dbo"
        } else {
            namespace.trim()
        };
        let mut q = Query::new(
            "SELECT t.name FROM sys.tables t \
             JOIN sys.schemas s ON t.schema_id = s.schema_id \
             WHERE s.name = @P1 AND t.is_ms_shipped = 0 \
             ORDER BY t.name",
        );
        q.bind(schema);
        let rows = tokio::time::timeout(self.timeout, async {
            q.query(&mut client).await?.into_first_result().await
        })
        .await
        .map_err(|_| anyhow!("SQL Server list_resources timed out"))??;
        Ok(rows
            .into_iter()
            .filter_map(|r| r.get::<&str, _>(0).map(String::from))
            .collect())
    }

    async fn introspect_schema(&self, resource: &ResourceId) -> Result<TableSchema> {
        let mut client = self.connect().await?;
        let schema = self.resolve_schema(resource);
        let table = resource.name.trim();

        let mut pk_q = Query::new(
            "SELECT col.name \
             FROM sys.indexes idx \
             JOIN sys.index_columns ic ON idx.object_id = ic.object_id AND idx.index_id = ic.index_id \
             JOIN sys.columns col ON ic.object_id = col.object_id AND ic.column_id = col.column_id \
             JOIN sys.tables tbl ON idx.object_id = tbl.object_id \
             JOIN sys.schemas sch ON tbl.schema_id = sch.schema_id \
             WHERE idx.is_primary_key = 1 AND sch.name = @P1 AND tbl.name = @P2 \
             ORDER BY ic.key_ordinal",
        );
        pk_q.bind(schema.as_str());
        pk_q.bind(table);
        let pk_rows = tokio::time::timeout(self.timeout, async {
            pk_q.query(&mut client).await?.into_first_result().await
        })
        .await
        .map_err(|_| anyhow!("SQL Server primary key introspection timed out"))??;
        let primary_keys: Vec<String> = pk_rows
            .into_iter()
            .filter_map(|r| r.get::<&str, _>(0).map(String::from))
            .collect();

        let mut col_q = Query::new(MSSQL_COLS_INTROSPECT_SQL);
        col_q.bind(schema.as_str());
        col_q.bind(table);
        let col_rows = tokio::time::timeout(self.timeout, async {
            col_q.query(&mut client).await?.into_first_result().await
        })
        .await
        .map_err(|_| anyhow!("SQL Server column introspection timed out"))??;
        if col_rows.is_empty() {
            return Err(anyhow!("SQL Server table {}.{} not found", schema, table));
        }

        let mut columns = Vec::with_capacity(col_rows.len());
        for r in col_rows {
            let name = r.get::<&str, _>(0).unwrap_or_default().to_string();
            let type_name = r.get::<&str, _>(1).unwrap_or_default().to_ascii_lowercase();
            let max_len = r.get::<i32, _>(2).unwrap_or(0);
            let prec = r.get::<i32, _>(3).unwrap_or(0);
            let scale = r.get::<i32, _>(4).unwrap_or(0);
            let nullable = r.get::<bool, _>(5).unwrap_or(true);
            let is_identity = r.get::<bool, _>(6).unwrap_or(false);
            let is_computed = r.get::<bool, _>(7).unwrap_or(false);
            let default_value = r.get::<&str, _>(8).map(String::from);

            let is_nchar = matches!(type_name.as_str(), "nchar" | "nvarchar");
            let char_max_len = if matches!(type_name.as_str(), "char" | "varchar" | "nchar" | "nvarchar") {
                if max_len < 0 {
                    None // (MAX)
                } else if is_nchar {
                    Some((max_len / 2) as u64)
                } else {
                    Some(max_len as u64)
                }
            } else {
                None
            };
            let raw_column_type = match type_name.as_str() {
                "varchar" | "nvarchar" | "varbinary" if max_len < 0 => format!("{}(max)", type_name),
                "char" | "varchar" | "nchar" | "nvarchar" => {
                    if let Some(n) = char_max_len {
                        format!("{}({})", type_name, n)
                    } else {
                        type_name.clone()
                    }
                }
                "decimal" | "numeric" => format!("{}({}, {})", type_name, prec, scale),
                "datetime2" | "datetimeoffset" | "time" => format!("{}({})", type_name, scale),
                _ => type_name.clone(),
            };
            let pk_pos = primary_keys
                .iter()
                .position(|p| p.eq_ignore_ascii_case(&name))
                .map(|i| (i + 1) as u32);
            columns.push(ColumnSchema {
                name,
                raw_column_type,
                data_type: type_name.clone(),
                char_max_len,
                numeric_precision: if matches!(type_name.as_str(), "decimal" | "numeric") {
                    Some(prec.max(0) as u32)
                } else {
                    None
                },
                numeric_scale: if matches!(type_name.as_str(), "decimal" | "numeric") {
                    Some(scale.max(0) as u32)
                } else {
                    None
                },
                datetime_precision: if matches!(
                    type_name.as_str(),
                    "datetime2" | "datetimeoffset" | "time"
                ) {
                    Some(scale.clamp(0, 7) as u8)
                } else {
                    None
                },
                // SQL Server TINYINT is unsigned 0..255
                is_unsigned: type_name == "tinyint",
                nullable,
                default_value,
                default_is_expr: false,
                comment: None,
                is_primary_key: pk_pos.is_some(),
                is_doris_key: false,
                pk_ordinal: pk_pos,
                auto_increment: is_identity,
                is_identity,
                identity_always: false,
                is_generated: is_computed,
                is_virtual_generated: false,
            });
        }

        // Introspect non-filtered unique indexes whose key columns are all NOT NULL (safe upsert fallback keys)
        let mut uk_q = Query::new(
            "SELECT idx.name, col.name \
             FROM sys.indexes idx \
             JOIN sys.index_columns ic ON idx.object_id = ic.object_id AND idx.index_id = ic.index_id \
             JOIN sys.columns col ON ic.object_id = col.object_id AND ic.column_id = col.column_id \
             JOIN sys.tables tbl ON idx.object_id = tbl.object_id \
             JOIN sys.schemas sch ON tbl.schema_id = sch.schema_id \
             WHERE idx.is_unique = 1 AND idx.is_primary_key = 0 AND idx.has_filter = 0 \
               AND ic.is_included_column = 0 \
               AND sch.name = @P1 AND tbl.name = @P2 \
               AND NOT EXISTS ( \
                   SELECT 1 FROM sys.index_columns ic2 \
                   JOIN sys.columns c2 ON ic2.object_id = c2.object_id AND ic2.column_id = c2.column_id \
                   WHERE ic2.object_id = idx.object_id AND ic2.index_id = idx.index_id \
                     AND ic2.is_included_column = 0 AND c2.is_nullable = 1 \
               ) \
             ORDER BY idx.index_id, ic.key_ordinal",
        );
        uk_q.bind(schema.as_str());
        uk_q.bind(table);
        let mut unique_keys: Vec<Vec<String>> = Vec::new();
        if let Ok(Ok(uk_rows)) = tokio::time::timeout(self.timeout, async {
            uk_q.query(&mut client).await?.into_first_result().await
        })
        .await
        {
            let mut cur_idx: Option<String> = None;
            let mut cur_cols: Vec<String> = Vec::new();
            for r in uk_rows {
                let idx_name = r.get::<&str, _>(0).unwrap_or_default().to_string();
                let col_name = r.get::<&str, _>(1).unwrap_or_default().to_string();
                if idx_name.is_empty() || col_name.is_empty() {
                    continue;
                }
                if cur_idx.as_deref() != Some(idx_name.as_str()) {
                    if !cur_cols.is_empty() {
                        unique_keys.push(std::mem::take(&mut cur_cols));
                    }
                    cur_idx = Some(idx_name);
                }
                cur_cols.push(col_name);
            }
            if !cur_cols.is_empty() {
                unique_keys.push(cur_cols);
            }
        }

        Ok(TableSchema {
            database: schema,
            table: table.to_string(),
            columns,
            primary_keys,
            unique_keys,
            comment: None,
            table_model: Some("SQLSERVER".to_string()),
        })
    }

    async fn list_indexes(&self, resource: &ResourceId) -> Result<Vec<TableIndexMeta>> {
        let mut client = self.connect().await?;
        let schema = self.resolve_schema(resource);
        let table = resource.name.trim();
        let mut q = Query::new(
            "SELECT idx.name, idx.is_unique, idx.is_primary_key, col.name \
             FROM sys.indexes idx \
             JOIN sys.index_columns ic ON idx.object_id = ic.object_id AND idx.index_id = ic.index_id \
             JOIN sys.columns col ON ic.object_id = col.object_id AND ic.column_id = col.column_id \
             JOIN sys.tables tbl ON idx.object_id = tbl.object_id \
             JOIN sys.schemas sch ON tbl.schema_id = sch.schema_id \
             WHERE idx.is_primary_key = 0 AND idx.name IS NOT NULL AND ic.is_included_column = 0 \
               AND sch.name = @P1 AND tbl.name = @P2 \
             ORDER BY idx.name, ic.key_ordinal",
        );
        q.bind(schema.as_str());
        q.bind(table);
        let rows = tokio::time::timeout(self.timeout, async {
            q.query(&mut client).await?.into_first_result().await
        })
        .await
        .map_err(|_| anyhow!("SQL Server list_indexes timed out"))??;
        let mut map: BTreeMap<String, (bool, bool, Vec<String>)> = BTreeMap::new();
        for r in rows {
            let idx_name = r.get::<&str, _>(0).unwrap_or_default().to_string();
            let unique = r.get::<bool, _>(1).unwrap_or(false);
            let primary = r.get::<bool, _>(2).unwrap_or(false);
            let col_name = r.get::<&str, _>(3).unwrap_or_default().to_string();
            if idx_name.is_empty() || col_name.is_empty() {
                continue;
            }
            let entry = map
                .entry(idx_name)
                .or_insert_with(|| (unique, primary, Vec::new()));
            entry.2.push(col_name);
        }
        Ok(map
            .into_iter()
            .map(|(name, (unique, primary, columns))| TableIndexMeta {
                name,
                columns,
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
        let schema = self.resolve_schema(resource);
        let mut mssql_opts = opts.clone();
        mssql_opts.target_engine = EngineType::Sqlserver;
        mssql_opts.target_db = schema.clone();
        let built = build_create_table_ddl(source_schema, &mssql_opts);
        if built.ddl.trim().is_empty() {
            return Err(anyhow!(
                "SQL Server 无法为目标表 {}.{} 生成非空建表 DDL",
                schema,
                resource.name
            ));
        }

        let mut client = self.connect().await?;
        let schema_lit = schema.replace('\'', "''");
        let create_schema_sql = format!(
            "IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = N'{schema_lit}') EXEC(N'CREATE SCHEMA {}');",
            escape_mssql_ident(&schema).replace('\'', "''")
        );
        tokio::time::timeout(self.timeout, async {
            client
                .simple_query(&create_schema_sql)
                .await?
                .into_results()
                .await
        })
        .await
        .map_err(|_| anyhow!("SQL Server CREATE SCHEMA timed out"))??;

        tokio::time::timeout(self.timeout, async {
            client.simple_query(&built.ddl).await?.into_results().await
        })
        .await
        .map_err(|_| anyhow!("SQL Server CREATE TABLE timed out"))??;
        Ok(())
    }

    async fn count_rows(&self, resource: &ResourceId, filter: Option<&str>) -> Result<Option<i64>> {
        let mut client = self.connect().await?;
        let fq = qualify_mssql_table(&self.resolve_schema(resource), &resource.name);
        let sql = match filter.map(str::trim).filter(|s| !s.is_empty()) {
            Some(w) => format!("SELECT CAST(COUNT_BIG(*) AS BIGINT) FROM {} WHERE {}", fq, w),
            None => format!("SELECT CAST(COUNT_BIG(*) AS BIGINT) FROM {}", fq),
        };
        let row = tokio::time::timeout(self.timeout, async {
            client.simple_query(&sql).await?.into_row().await
        })
        .await
        .map_err(|_| anyhow!("SQL Server count_rows timed out"))??;
        Ok(row.and_then(|r| r.get::<i64, _>(0)))
    }

    async fn execute_ddl(&self, ddl: &str) -> Result<bool> {
        let trimmed = ddl.trim();
        if trimmed.is_empty() {
            return Ok(true);
        }
        let mut client = self.connect().await?;
        tokio::time::timeout(self.timeout, async {
            client.simple_query(trimmed).await?.into_results().await
        })
        .await
        .map_err(|_| anyhow!("SQL Server execute_ddl timed out"))?
        .with_context(|| format!("SQL Server execute_ddl failed: {}", trimmed))?;
        self.target_schema_cache.write().await.clear();
        Ok(true)
    }

    async fn cluster_fingerprint(&self) -> Result<Option<String>> {
        let mut client = self.connect().await?;
        let row = tokio::time::timeout(self.timeout, async {
            client
                .simple_query("SELECT CAST(@@SERVERNAME AS NVARCHAR(256)) + N'/' + DB_NAME()")
                .await?
                .into_row()
                .await
        })
        .await
        .map_err(|_| anyhow!("SQL Server cluster_fingerprint timed out"))??;
        Ok(row
            .and_then(|r| r.get::<&str, _>(0).map(|s| format!("sqlserver:{}", s.trim())))
            .filter(|s| s != "sqlserver:"))
    }
}

#[async_trait]
impl BatchSource for SqlServerConnector {
    async fn plan_splits(
        &self,
        resource: &ResourceId,
        split_key: Option<&str>,
        filter: Option<&str>,
        concurrency: u32,
    ) -> Result<Vec<SplitPlan>> {
        let custom_sql = self
            .ds
            .extra_config
            .get("__custom_sql__")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(String::from);
        let base_where = filter.map(str::trim).filter(|s| !s.is_empty()).map(String::from);

        let schema = if custom_sql.is_none() {
            self.introspect_schema(resource).await.ok()
        } else {
            None
        };
        let pks = resolve_mssql_keyset_pks(custom_sql.as_deref(), schema.as_ref());

        // Parallel range splitting on integer, ASCII string/uniqueidentifier, or temporal split_key
        if custom_sql.is_none() && concurrency > 1 {
            let eff_pk = split_key
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(String::from)
                .or_else(|| pks.first().cloned());
            if let (Some(pk_col), Some(ts)) = (eff_pk, &schema) {
                if let Some(col_meta) = ts.column(&pk_col) {
                    let dt = col_meta.data_type.to_ascii_lowercase();
                    let fq = format!(
                        "{}.{}",
                        escape_mssql_ident(&self.resolve_schema(resource)),
                        escape_mssql_ident(&resource.name)
                    );
                    if let Some(mm_sql) =
                        build_mssql_min_max_sql(&fq, &pk_col, &dt, base_where.as_deref())
                    {
                        if let Ok(rows) = self.query_records(&mm_sql, &[], None).await {
                            if let Some(first) = rows.first() {
                                let lo_s = first.values.first().and_then(|v| v.to_display_string());
                                let hi_s = first.values.get(1).and_then(|v| v.to_display_string());
                                let max_char_len = first
                                    .values
                                    .get(2)
                                    .and_then(|v| v.to_display_string())
                                    .and_then(|s| s.parse::<i64>().ok());
                                if let (Some(lo), Some(hi)) = (lo_s, hi_s) {
                                    let parts = concurrency.clamp(1, 256) as usize;
                                    let splits = build_mssql_range_splits(
                                        &pk_col,
                                        &dt,
                                        col_meta.nullable,
                                        base_where.as_deref(),
                                        &pks,
                                        &lo,
                                        &hi,
                                        max_char_len,
                                        parts,
                                    )?;
                                    if splits.len() > 1 {
                                        return Ok(splits);
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }

        let spec = MssqlSplitSpec {
            custom_where: base_where,
            custom_sql,
            primary_keys: pks,
        };
        Ok(vec![SplitPlan {
            split_id: 0,
            description: format!("SQL Server scan {}", resource),
            spec: serde_json::to_value(spec)?,
            estimated_rows: None,
        }])
    }

    async fn read_split(
        &self,
        resource: &ResourceId,
        columns: &[String],
        split: &SplitPlan,
        batch_size: usize,
        on_batch: &mut BatchCallback<'_>,
    ) -> Result<u64> {
        let spec: MssqlSplitSpec = serde_json::from_value(split.spec.clone())
            .unwrap_or(MssqlSplitSpec {
                custom_where: None,
                custom_sql: None,
                primary_keys: vec![],
            });
        let page_size = batch_size.clamp(100, 10_000);
        let mut client = self.connect().await?;

        // Custom SQL subquery mode: stream directly from wrapped subquery
        if let Some(ref csql) = spec.custom_sql {
            let trimmed = csql.trim().trim_end_matches(';');
            let last_line = trimmed.rsplit('\n').next().unwrap_or(trimmed);
            let inner = if last_line.contains("--") || last_line.contains('#') {
                format!("{trimmed}\n")
            } else {
                trimmed.to_string()
            };
            let mut sql = format!("SELECT * FROM ({inner}) _rcdc_q");
            if let Some(ref w) = spec.custom_where {
                sql.push_str(&format!(" WHERE ({w})"));
            }
            let mut stream = tokio::time::timeout(self.timeout, client.simple_query(&sql))
                .await
                .map_err(|_| anyhow!("SQL Server custom_sql query timed out"))??
                .into_row_stream();
            let mut total = 0u64;
            let mut buf = Vec::with_capacity(page_size);
            while let Some(row) = tokio::time::timeout(self.timeout, stream.try_next())
                .await
                .map_err(|_| anyhow!("SQL Server custom_sql stream timed out"))??
            {
                buf.push(tiberius_row_to_record(&row, None));
                if buf.len() >= page_size {
                    total += buf.len() as u64;
                    let batch = std::mem::take(&mut buf);
                    on_batch(batch).await?;
                }
            }
            if !buf.is_empty() {
                total += buf.len() as u64;
                on_batch(buf).await?;
            }
            return Ok(total);
        }

        let schema_opt = self.introspect_schema(resource).await.ok();
        let fq = qualify_mssql_table(&self.resolve_schema(resource), &resource.name);

        // Portable composite-PK keyset pagination when PKs are present
        if !spec.primary_keys.is_empty() {
            let (select_cols, extra_pk_aliases) =
                build_mssql_keyset_select_list(columns, &spec.primary_keys, schema_opt.as_ref());
            let order_by = spec
                .primary_keys
                .iter()
                .map(|k| format!("{} ASC", escape_mssql_ident(k)))
                .collect::<Vec<_>>()
                .join(", ");
            let mut cursor: Option<Vec<CellValue>> = None;
            let mut total = 0u64;
            loop {
                let mut where_parts = Vec::new();
                let mut params: Vec<Option<String>> = Vec::new();
                if let Some(ref w) = spec.custom_where {
                    where_parts.push(format!("({w})"));
                }
                if let Some(ref cur_vals) = cursor {
                    let (pred, p) = build_mssql_composite_cursor_predicate_with_schema(
                        &spec.primary_keys,
                        cur_vals,
                        1,
                        schema_opt.as_ref(),
                    );
                    where_parts.push(pred);
                    params.extend(p);
                }
                let where_sql = if where_parts.is_empty() {
                    String::new()
                } else {
                    format!(" WHERE {}", where_parts.join(" AND "))
                };
                let sql = format!(
                    "SELECT TOP ({page_size}) {select_cols} FROM {fq}{where_sql} ORDER BY {order_by}"
                );
                let mut q = Query::new(&sql);
                for p in &params {
                    q.bind(p.as_deref());
                }
                let rows = tokio::time::timeout(self.timeout, async {
                    q.query(&mut client).await?.into_first_result().await
                })
                .await
                .map_err(|_| anyhow!("SQL Server keyset read_split page timed out"))??;
                if rows.is_empty() {
                    break;
                }
                let fetched = rows.len();
                let mut records: Vec<RowRecord> = rows
                    .iter()
                    .map(|r| tiberius_row_to_record(r, schema_opt.as_ref()))
                    .collect();
                cursor = extract_cursor_and_strip_extra_pks(
                    &mut records,
                    &spec.primary_keys,
                    &extra_pk_aliases,
                );
                total += fetched as u64;
                on_batch(records).await?;
                if fetched < page_size {
                    break;
                }
                if cursor.is_none() {
                    return Err(anyhow!(
                        "SQL Server keyset pagination failed to extract PK cursor {:?} on full page ({} rows) for {}",
                        spec.primary_keys,
                        fetched,
                        fq
                    ));
                }
            }
            return Ok(total);
        }

        // Keyless fallback: single streaming cursor scan
        let select_cols = build_mssql_select_list(columns, schema_opt.as_ref());
        let mut sql = format!("SELECT {select_cols} FROM {fq}");
        if let Some(ref w) = spec.custom_where {
            sql.push_str(&format!(" WHERE ({w})"));
        }
        let mut stream = tokio::time::timeout(self.timeout, client.simple_query(&sql))
            .await
            .map_err(|_| anyhow!("SQL Server keyless read_split query timed out"))??
            .into_row_stream();
        let mut total = 0u64;
        let mut buf = Vec::with_capacity(page_size);
        while let Some(row) = tokio::time::timeout(self.timeout, stream.try_next())
            .await
            .map_err(|_| anyhow!("SQL Server keyless read_split stream timed out"))??
        {
            buf.push(tiberius_row_to_record(&row, schema_opt.as_ref()));
            if buf.len() >= page_size {
                total += buf.len() as u64;
                let batch = std::mem::take(&mut buf);
                on_batch(batch).await?;
            }
        }
        if !buf.is_empty() {
            total += buf.len() as u64;
            on_batch(buf).await?;
        }
        Ok(total)
    }
}

#[async_trait]
impl BatchSink for SqlServerConnector {
    async fn prepare_target(
        &self,
        resource: &ResourceId,
        truncate_before_write: bool,
        pre_sql: Option<&str>,
    ) -> Result<()> {
        let mut client = self.connect().await?;
        if let Some(sql) = pre_sql.map(str::trim).filter(|s| !s.is_empty()) {
            exec_simple_drain(&mut client, self.timeout, sql, "SQL Server pre_sql")
                .await
                .map_err(|e| e.into_anyhow("SQL Server pre_sql failed"))?;
        }
        if truncate_before_write {
            let fq = qualify_mssql_table(&self.resolve_schema(resource), &resource.name);
            exec_simple_drain(
                &mut client,
                self.timeout,
                &format!("TRUNCATE TABLE {fq};"),
                "SQL Server TRUNCATE TABLE",
            )
            .await
            .map_err(|e| e.into_anyhow("SQL Server TRUNCATE TABLE failed"))?;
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
        let schema = self.resolve_schema(resource);
        let table = resource.name.trim();
        let fq = qualify_mssql_table(&schema, table);
        let cache_key = (schema.to_ascii_lowercase(), table.to_ascii_lowercase());

        let fetched_schema: Option<TableSchema> =
            if should_reintrospect_mssql_target_schema(target_schema) {
                let cached = self.target_schema_cache.read().await.get(&cache_key).cloned();
                if let Some(ts) = cached {
                    Some(ts)
                } else if let Ok(ts) = self.introspect_schema(resource).await {
                    let mut cache = self.target_schema_cache.write().await;
                    if cache.len() >= 256 {
                        cache.clear();
                    }
                    cache.insert(cache_key.clone(), ts.clone());
                    Some(ts)
                } else {
                    None
                }
            } else {
                None
            };
        let eff_schema: Option<&TableSchema> = fetched_schema.as_ref().or_else(|| {
            target_schema.filter(|ts| ts.table_model.as_deref() == Some("SQLSERVER"))
        });
        let pks: Vec<String> = eff_schema
            .map(|ts| {
                if !ts.primary_keys.is_empty() {
                    ts.primary_keys.clone()
                } else {
                    ts.unique_keys.first().cloned().unwrap_or_default()
                }
            })
            .or_else(|| {
                target_schema.map(|ts| {
                    if !ts.primary_keys.is_empty() {
                        ts.primary_keys.clone()
                    } else {
                        ts.unique_keys.first().cloned().unwrap_or_default()
                    }
                })
            })
            .unwrap_or_default();

        if mode != WriteMode::Append
            && pks.is_empty()
            && events
                .iter()
                .any(|(op, _)| matches!(op, DmlOp::Update | DmlOp::Delete))
        {
            return Err(anyhow!(
                "FATAL_POLICY_ERROR: SQL Server 目标表 {} 缺少主键或非空唯一键，无法在 {:?} 模式下安全执行 UPDATE/DELETE 事件",
                fq,
                mode
            ));
        }

        let mut conn_guard = self.write_conn.lock().await;
        let mut client = match conn_guard.take() {
            Some(c) => c,
            None => self.connect().await?,
        };
        let timeout = self.timeout;
        if let Err(first_err) =
            exec_simple_drain(&mut client, timeout, "BEGIN TRAN;", "SQL Server BEGIN TRAN").await
        {
            // Cached idle connection may have been closed by server; reconnect once before failing.
            let _ = first_err;
            client = self.connect().await?;
            exec_simple_drain(&mut client, timeout, "BEGIN TRAN;", "SQL Server BEGIN TRAN")
                .await
                .map_err(|e| e.into_anyhow("SQL Server BEGIN TRAN failed"))?;
        }

        let body_res: Result<SinkWriteOutcome> = async {
            let mut outcome = SinkWriteOutcome::default();

            // Partition contiguous DML ops into Delete vs Upsert/Insert groups preserving order
            let mut idx = 0usize;
            while idx < events.len() {
                if events[idx].0 == DmlOp::Delete {
                    if mode == WriteMode::Append || pks.is_empty() {
                        outcome.filtered_rows += 1;
                        idx += 1;
                        continue;
                    }
                    let row = &events[idx].1;
                    let (sql, vals) = build_mssql_delete_sql(&schema, table, &pks, row, eff_schema);
                    if isolate_dirty {
                        exec_simple_drain(
                            &mut client,
                            timeout,
                            "SAVE TRANSACTION rcdc_del;",
                            "SQL Server SAVE TRANSACTION",
                        )
                        .await
                        .map_err(|e| e.into_anyhow("SQL Server SAVE TRANSACTION failed"))?;
                        match execute_mssql_param_query(&mut client, timeout, &sql, &vals).await {
                            Ok(()) => outcome.written_rows += 1,
                            Err(MssqlExecError::Tiberius(e))
                                if is_mssql_deterministic_dirty_error(&e) =>
                            {
                                exec_simple_drain(
                                    &mut client,
                                    timeout,
                                    "ROLLBACK TRANSACTION rcdc_del;",
                                    "SQL Server ROLLBACK SAVEPOINT",
                                )
                                .await
                                .map_err(|re| {
                                    re.into_anyhow("SQL Server ROLLBACK SAVEPOINT failed")
                                })?;
                                outcome.dirty_rows.push((row.clone(), e.to_string()));
                            }
                            Err(e) => {
                                return Err(
                                    e.into_anyhow(&format!("SQL Server DELETE failed on {fq}"))
                                );
                            }
                        }
                    } else {
                        execute_mssql_param_query(&mut client, timeout, &sql, &vals)
                            .await
                            .map_err(|e| {
                                e.into_anyhow(&format!("SQL Server DELETE failed on {fq}"))
                            })?;
                        outcome.written_rows += 1;
                    }
                    idx += 1;
                    continue;
                }

                // Collect contiguous non-delete rows with identical column lists, splitting before duplicate PKs
                let start = idx;
                let first_cols = &events[start].1.columns;
                let writable_cols = filter_mssql_writable_columns(first_cols, eff_schema);
                let max_rows = (MSSQL_MAX_PARAMS_PER_BATCH
                    / writable_cols.len().max(1).saturating_mul(2))
                .max(1);
                idx = find_mssql_upsert_slice_end(
                    events,
                    start,
                    &pks,
                    mode,
                    max_rows,
                    eff_schema,
                );
                if writable_cols.is_empty() {
                    continue;
                }
                let slice = &events[start..idx];
                let row_refs: Vec<&RowRecord> = slice.iter().map(|(_, r)| r).collect();
                let (sql, params, needs_id_insert) = build_mssql_upsert_sql(
                    &schema,
                    table,
                    first_cols,
                    &pks,
                    &row_refs,
                    mode,
                    eff_schema,
                );

                if !isolate_dirty {
                    execute_mssql_statement_in_tx(
                        &mut client,
                        timeout,
                        &fq,
                        &sql,
                        &params,
                        needs_id_insert,
                    )
                    .await
                    .map_err(|e| e.into_anyhow(&format!("SQL Server write failed on {fq}")))?;
                    outcome.written_rows += slice.len() as u64;
                } else {
                    exec_simple_drain(
                        &mut client,
                        timeout,
                        "SAVE TRANSACTION rcdc_batch;",
                        "SQL Server SAVE TRANSACTION",
                    )
                    .await
                    .map_err(|e| e.into_anyhow("SQL Server SAVE TRANSACTION failed"))?;
                    match execute_mssql_statement_in_tx(
                        &mut client,
                        timeout,
                        &fq,
                        &sql,
                        &params,
                        needs_id_insert,
                    )
                    .await
                    {
                        Ok(()) => {
                            outcome.written_rows += slice.len() as u64;
                        }
                        Err(MssqlExecError::Tiberius(e))
                            if is_mssql_deterministic_dirty_error(&e) =>
                        {
                            exec_simple_drain(
                                &mut client,
                                timeout,
                                "ROLLBACK TRANSACTION rcdc_batch;",
                                "SQL Server ROLLBACK SAVEPOINT",
                            )
                            .await
                            .map_err(|re| {
                                re.into_anyhow("SQL Server ROLLBACK SAVEPOINT failed")
                            })?;
                            if slice.len() == 1 {
                                outcome.dirty_rows.push((slice[0].1.clone(), e.to_string()));
                            } else {
                                for (_, single_row) in slice {
                                    exec_simple_drain(
                                        &mut client,
                                        timeout,
                                        "SAVE TRANSACTION rcdc_row;",
                                        "SQL Server SAVE TRANSACTION",
                                    )
                                    .await
                                    .map_err(|se| {
                                        se.into_anyhow("SQL Server SAVE TRANSACTION failed")
                                    })?;
                                    let (s_sql, s_params, s_id) = build_mssql_upsert_sql(
                                        &schema,
                                        table,
                                        &single_row.columns,
                                        &pks,
                                        &[single_row],
                                        mode,
                                        eff_schema,
                                    );
                                    match execute_mssql_statement_in_tx(
                                        &mut client,
                                        timeout,
                                        &fq,
                                        &s_sql,
                                        &s_params,
                                        s_id,
                                    )
                                    .await
                                    {
                                        Ok(()) => outcome.written_rows += 1,
                                        Err(MssqlExecError::Tiberius(row_err))
                                            if is_mssql_deterministic_dirty_error(&row_err) =>
                                        {
                                            exec_simple_drain(
                                                &mut client,
                                                timeout,
                                                "ROLLBACK TRANSACTION rcdc_row;",
                                                "SQL Server ROLLBACK SAVEPOINT",
                                            )
                                            .await
                                            .map_err(|re| {
                                                re.into_anyhow(
                                                    "SQL Server ROLLBACK SAVEPOINT failed",
                                                )
                                            })?;
                                            outcome
                                                .dirty_rows
                                                .push((single_row.clone(), row_err.to_string()));
                                        }
                                        Err(row_err) => {
                                            return Err(row_err.into_anyhow(&format!(
                                                "SQL Server single-row write failed on {fq}"
                                            )));
                                        }
                                    }
                                }
                            }
                        }
                        Err(e) => {
                            return Err(e.into_anyhow(&format!("SQL Server write failed on {fq}")));
                        }
                    }
                }
            }
            Ok(outcome)
        }
        .await;

        match body_res {
            Ok(outcome) => {
                if let Err(e) = exec_simple_drain(
                    &mut client,
                    timeout,
                    "COMMIT TRAN;",
                    "SQL Server COMMIT TRAN",
                )
                .await
                {
                    rollback_open_mssql_tx(&mut client).await;
                    return Err(e.into_anyhow("SQL Server COMMIT TRAN failed"));
                }
                *conn_guard = Some(client);
                Ok(outcome)
            }
            Err(e) => {
                rollback_open_mssql_tx(&mut client).await;
                Err(e)
            }
        }
    }

    async fn finalize_target(&self, _resource: &ResourceId, post_sql: Option<&str>) -> Result<()> {
        if let Some(sql) = post_sql.map(str::trim).filter(|s| !s.is_empty()) {
            let mut client = self.connect().await?;
            exec_simple_drain(&mut client, self.timeout, sql, "SQL Server post_sql")
                .await
                .map_err(|e| e.into_anyhow("SQL Server post_sql failed"))?;
        }
        Ok(())
    }
}

async fn execute_mssql_param_query(
    client: &mut MssqlClient,
    timeout: Duration,
    sql: &str,
    params: &[Option<String>],
) -> std::result::Result<(), MssqlExecError> {
    let mut q = Query::new(sql);
    for p in params {
        q.bind(p.as_deref());
    }
    tokio::time::timeout(timeout, q.execute(client))
        .await
        .map_err(|_| MssqlExecError::TimedOut("SQL Server query timed out".to_string()))?
        .map(|_| ())
        .map_err(MssqlExecError::Tiberius)
}

async fn execute_mssql_statement_in_tx(
    client: &mut MssqlClient,
    timeout: Duration,
    fq: &str,
    sql: &str,
    params: &[Option<String>],
    needs_identity_insert: bool,
) -> std::result::Result<(), MssqlExecError> {
    if needs_identity_insert {
        exec_simple_drain(
            client,
            timeout,
            &format!("SET IDENTITY_INSERT {fq} ON;"),
            "SQL Server SET IDENTITY_INSERT ON",
        )
        .await?;
        let res = execute_mssql_param_query(client, timeout, sql, params).await;
        let off_res = exec_simple_drain(
            client,
            timeout,
            &format!("SET IDENTITY_INSERT {fq} OFF;"),
            "SQL Server SET IDENTITY_INSERT OFF",
        )
        .await;
        res?;
        off_res?;
        Ok(())
    } else {
        execute_mssql_param_query(client, timeout, sql, params).await
    }
}

#[async_trait]
impl StreamingSource for SqlServerConnector {
    async fn capture_initial_anchor(
        &self,
        resources: &[ResourceId],
    ) -> Result<Option<serde_json::Value>> {
        validate_mssql_cdc_mode(&self.ds)?;
        let mut client = self.connect().await?;
        let lsn_hex: Option<String> = tokio::time::timeout(self.timeout, async {
            client
                .simple_query("SELECT CONVERT(VARCHAR(66), sys.fn_cdc_get_max_lsn(), 1)")
                .await?
                .into_row()
                .await
        })
        .await
        .map_err(|_| anyhow!("SQL Server fn_cdc_get_max_lsn() timed out"))??
        .and_then(|r| r.get::<&str, _>(0).map(String::from));
        let Some(lsn) = lsn_hex.filter(|s| !s.trim().is_empty()) else {
            return Ok(None);
        };
        let _ = resources;
        Ok(Some(json!({
            "mode": "sqlserver_cdc",
            "lsn": lsn,
            "anchored_before_snapshot": true,
        })))
    }

    async fn run_stream(
        &self,
        resources: &[ResourceId],
        initial_offset: Option<serde_json::Value>,
        on_message: &mut StreamCallback<'_>,
        mut stop_rx: watch::Receiver<bool>,
    ) -> Result<()> {
        validate_mssql_cdc_mode(&self.ds)?;
        let poll_ms = self
            .ds
            .extra_config
            .get("poll_interval_ms")
            .and_then(|v| v.as_u64())
            .unwrap_or(1000)
            .clamp(200, 30_000);

        let mut client = self.connect().await?;

        // Discover CDC capture instances strictly for EVERY subscribed resource; fail fast if any lacks CDC.
        let mut captures: Vec<(ResourceId, String, TableSchema)> = Vec::new();
        for res in resources {
            let schema = self.resolve_schema(res);
            let mut q = Query::new(MSSQL_CDC_CAPTURE_LOOKUP_SQL);
            q.bind(schema.as_str());
            q.bind(res.name.as_str());
            let rows = tokio::time::timeout(self.timeout, async {
                q.query(&mut client).await?.into_first_result().await
            })
            .await
            .map_err(|_| {
                anyhow!(
                    "SQL Server CDC capture instance lookup timed out on {}.{}",
                    schema,
                    res.name
                )
            })?
            .with_context(|| {
                format!(
                    "SQL Server CDC query failed on {}.{} (ensure sp_cdc_enable_db and sp_cdc_enable_table are enabled)",
                    schema, res.name
                )
            })?;
            let Some(cap) = rows.first().and_then(|r| r.get::<&str, _>(0)) else {
                return Err(anyhow!(
                    "FATAL_POLICY_ERROR: SQL Server 表 {}.{} 未启用 CDC 捕获实例，请先执行 sys.sp_cdc_enable_db 与 sys.sp_cdc_enable_table",
                    schema,
                    res.name
                ));
            };
            let ts = self.introspect_schema(res).await?;
            captures.push((res.clone(), cap.to_string(), ts));
        }
        if captures.is_empty() {
            return Err(anyhow!(
                "FATAL_POLICY_ERROR: 所选 SQL Server 表均未启用 CDC 捕获实例，请先执行 sys.sp_cdc_enable_db 与 sys.sp_cdc_enable_table"
            ));
        }

        let mut last_lsn: Option<String> = initial_offset
            .as_ref()
            .and_then(|v| v.get("lsn"))
            .and_then(|v| v.as_str())
            .map(String::from);

        if last_lsn.is_none() {
            let max_row = tokio::time::timeout(self.timeout, async {
                client
                    .simple_query("SELECT CONVERT(VARCHAR(66), sys.fn_cdc_get_max_lsn(), 1)")
                    .await?
                    .into_row()
                    .await
            })
            .await
            .map_err(|_| anyhow!("SQL Server initial fn_cdc_get_max_lsn() timed out"))??;
            last_lsn = max_row.and_then(|r| r.get::<&str, _>(0).map(String::from));
            info!("SQL Server CDC starting from current max LSN {:?}", last_lsn);
        }

        while !*stop_rx.borrow() {
            let max_lsn: Option<String> = tokio::time::timeout(self.timeout, async {
                client
                    .simple_query("SELECT CONVERT(VARCHAR(66), sys.fn_cdc_get_max_lsn(), 1)")
                    .await?
                    .into_row()
                    .await
            })
            .await
            .map_err(|_| anyhow!("SQL Server poll fn_cdc_get_max_lsn() timed out"))??
            .and_then(|r| r.get::<&str, _>(0).map(String::from));

            if let Some((from_hex, to_hex, allow_clamp_below_min)) =
                resolve_mssql_cdc_poll_window(last_lsn.as_deref(), max_lsn.as_deref())
            {
                let mut completed_cycle = true;
                for (res, cap_inst, ts) in &captures {
                    if *stop_rx.borrow() {
                        completed_cycle = false;
                        break;
                    }
                    let sql = build_mssql_cdc_poll_sql(cap_inst, ts, allow_clamp_below_min);
                    let mut q = Query::new(&sql);
                    q.bind(from_hex.as_str());
                    q.bind(to_hex.as_str());
                    let mut row_stream = tokio::time::timeout(self.timeout, q.query(&mut client))
                        .await
                        .map_err(|_| {
                            anyhow!("SQL Server CDC query timed out on capture '{}'", cap_inst)
                        })??
                        .into_row_stream();

                    let mut pending_before: Option<RowRecord> = None;
                    while let Some(r) = tokio::time::timeout(self.timeout, row_stream.try_next())
                        .await
                        .map_err(|_| {
                            anyhow!("SQL Server CDC stream timed out on capture '{}'", cap_inst)
                        })??
                    {
                        if *stop_rx.borrow() {
                            completed_cycle = false;
                            break;
                        }
                        let full_rec = tiberius_row_to_record(&r, Some(ts));
                        let op_code = full_rec
                            .get("__$operation")
                            .and_then(|v| v.to_display_string())
                            .and_then(|s| s.parse::<i32>().ok())
                            .unwrap_or(0);
                        // Strip internal CDC metadata columns (`__$...`)
                        let mut data_cols = Vec::new();
                        let mut data_vals = Vec::new();
                        for (c, v) in full_rec.columns.into_iter().zip(full_rec.values) {
                            if !c.starts_with("__$") {
                                data_cols.push(c);
                                data_vals.push(v);
                            }
                        }
                        let data_row = RowRecord {
                            columns: data_cols,
                            values: data_vals,
                        };
                        let now_ms = Utc::now().timestamp_millis();
                        let events = translate_mssql_cdc_row(
                            res,
                            op_code,
                            data_row,
                            &ts.primary_keys,
                            &mut pending_before,
                            now_ms,
                        );
                        for ev in events {
                            on_message(StreamMessage::Change(ev)).await?;
                        }
                    }
                    if !completed_cycle {
                        break;
                    }
                }
                // Commit LSN ONLY when ALL subscribed tables completed without mid-cycle stop
                finalize_mssql_cdc_cycle(completed_cycle, to_hex, &mut last_lsn, on_message)
                    .await?;
                if !completed_cycle {
                    break;
                }
            }

            if *stop_rx.borrow() {
                break;
            }

            on_message(StreamMessage::Heartbeat {
                ts_ms: Utc::now().timestamp_millis(),
            })
            .await?;

            tokio::select! {
                _ = tokio::time::sleep(Duration::from_millis(poll_ms)) => {}
                changed = stop_rx.changed() => {
                    if changed.is_err() || *stop_rx.borrow() {
                        break;
                    }
                }
            }
        }
        Ok(())
    }
}
