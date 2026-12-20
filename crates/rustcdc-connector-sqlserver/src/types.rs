use crate::hierarchyid::decode_hierarchyid;
use rustcdc_protocol::{CellValue, RowRecord, WriteMode};
use rustcdc_schema::{ColumnSchema, TableSchema};
use tiberius::{ColumnData, Row};

pub fn escape_mssql_ident(name: &str) -> String {
    format!("[{}]", name.replace(']', "]]"))
}

pub fn qualify_mssql_table(schema: &str, table: &str) -> String {
    let s = if schema.trim().is_empty() {
        "dbo"
    } else {
        schema.trim()
    };
    format!("{}.{}", escape_mssql_ident(s), escape_mssql_ident(table.trim()))
}

pub fn is_mssql_spatial_type(dt: &str) -> Option<&'static str> {
    match dt.trim().to_ascii_lowercase().as_str() {
        "geometry" => Some("geometry"),
        "geography" => Some("geography"),
        _ => None,
    }
}

pub fn is_mssql_hierarchyid_type(dt: &str) -> bool {
    dt.trim().eq_ignore_ascii_case("hierarchyid")
}

/// Builds a SELECT projection list translating spatial (`geometry`/`geography`) to `"WKT | SRID"`
/// and `hierarchyid` to canonical string path via `.ToString()`.
pub fn build_mssql_select_list(columns: &[String], schema: Option<&TableSchema>) -> String {
    let cols: Vec<String> = if !columns.is_empty() {
        columns.to_vec()
    } else if let Some(ts) = schema {
        ts.columns.iter().map(|c| c.name.clone()).collect()
    } else {
        return "*".to_string();
    };
    cols.iter()
        .map(|name| {
            let id = escape_mssql_ident(name);
            let dt = schema
                .and_then(|ts| ts.column(name))
                .map(|c| c.data_type.as_str())
                .unwrap_or("");
            if is_mssql_spatial_type(dt).is_some() {
                format!(
                    "CASE WHEN {id} IS NULL THEN NULL ELSE {id}.STAsText() + N' | ' + CAST({id}.STSrid AS NVARCHAR(20)) END AS {id}"
                )
            } else if is_mssql_hierarchyid_type(dt) {
                format!("{id}.ToString() AS {id}")
            } else {
                id
            }
        })
        .collect::<Vec<_>>()
        .join(", ")
}

/// Builds a SELECT projection list for keyset pagination, appending any primary-key columns
/// absent from `columns` as trailing internal cursor columns (`__rcdc_pk_{i}__`).
/// Returns `(select_sql, extra_pk_aliases)` where each entry maps `(pk_index, alias_name)`.
pub fn build_mssql_keyset_select_list(
    columns: &[String],
    primary_keys: &[String],
    schema: Option<&TableSchema>,
) -> (String, Vec<(usize, String)>) {
    let mut base = build_mssql_select_list(columns, schema);
    if columns.is_empty() {
        return (base, Vec::new());
    }
    let mut extras = Vec::new();
    for (pk_idx, pk) in primary_keys.iter().enumerate() {
        if !columns.iter().any(|c| c.eq_ignore_ascii_case(pk)) {
            let alias = format!("__rcdc_pk_{pk_idx}__");
            let id = escape_mssql_ident(pk);
            let dt = schema
                .and_then(|ts| ts.column(pk))
                .map(|c| c.data_type.as_str())
                .unwrap_or("");
            let proj = if is_mssql_hierarchyid_type(dt) {
                format!("{id}.ToString() AS {}", escape_mssql_ident(&alias))
            } else {
                format!("{id} AS {}", escape_mssql_ident(&alias))
            };
            base.push_str(", ");
            base.push_str(&proj);
            extras.push((pk_idx, alias));
        }
    }
    (base, extras)
}

/// Returns true for SQL Server columns that cannot be written in `INSERT`/`MERGE`
/// (computed/generated columns and `timestamp`/`rowversion` columns).
pub fn is_mssql_non_writable_column(col: &ColumnSchema) -> bool {
    col.is_generated
        || matches!(
            col.data_type.trim().to_ascii_lowercase().as_str(),
            "timestamp" | "rowversion"
        )
}

/// Filters out computed/generated and `timestamp`/`rowversion` columns from a column list.
pub fn filter_mssql_writable_columns(
    columns: &[String],
    target_schema: Option<&TableSchema>,
) -> Vec<String> {
    columns
        .iter()
        .filter(|c| {
            !target_schema
                .and_then(|ts| ts.column(c))
                .is_some_and(is_mssql_non_writable_column)
        })
        .cloned()
        .collect()
}

/// Formats a SQL Server `DECIMAL`/`NUMERIC` `(value: i128, scale: u8)` directly without
/// `rust_decimal` (which panics when precision > 28 or scale > 28), losslessly supporting
/// full SQL Server `DECIMAL(38, 0..=38)`.
pub fn format_mssql_numeric(value: i128, scale: u8) -> String {
    let neg = value < 0;
    let digits = value.unsigned_abs().to_string();
    let scale = scale as usize;
    if scale == 0 {
        return if neg { format!("-{digits}") } else { digits };
    }
    if digits.len() <= scale {
        let zeros = "0".repeat(scale - digits.len());
        format!("{}0.{zeros}{digits}", if neg { "-" } else { "" })
    } else {
        let split = digits.len() - scale;
        format!(
            "{}{}.{}",
            if neg { "-" } else { "" },
            &digits[..split],
            &digits[split..]
        )
    }
}

fn decode_mssql_time_parts(t: tiberius::time::Time) -> (chrono::NaiveTime, u8, u32) {
    let raw_scale = t.scale();
    let eff_scale = raw_scale.min(7);
    let scaled_increments = if raw_scale > 7 {
        let shrink = 10u64.saturating_pow((raw_scale - 7) as u32).max(1);
        t.increments() / shrink
    } else {
        t.increments()
    };
    let scale_pow = 10u64.pow(eff_scale as u32);
    let secs = (scaled_increments / scale_pow) as u32;
    let frac_units = (scaled_increments % scale_pow) as u32;
    let rem_ns = frac_units * 10u32.pow(9 - eff_scale as u32);
    let nt = chrono::NaiveTime::from_num_seconds_from_midnight_opt(secs, rem_ns)
        .unwrap_or_else(|| chrono::NaiveTime::from_hms_opt(0, 0, 0).unwrap());
    (nt, eff_scale, frac_units)
}

fn format_mssql_frac(scale: u8, frac_units: u32) -> String {
    if scale == 0 {
        String::new()
    } else {
        let width = scale as usize;
        format!(".{:0width$}", frac_units)
    }
}

/// Renders a typed SQL Server parameter expression and pushes corresponding string parameters.
/// Handles spatial (`geometry`/`geography`), `hierarchyid`, `money`/`smallmoney`, and
/// `binary`/`varbinary`/`image` (decoding `0x` with style `1` and `\x` with style `2`).
pub fn mssql_typed_param_expr(
    cell: &CellValue,
    dt: &str,
    pidx: &mut usize,
    params: &mut Vec<Option<String>>,
) -> String {
    let dt_lower = dt.trim().to_ascii_lowercase();
    if let Some(sp) = is_mssql_spatial_type(&dt_lower) {
        let default_srid = if sp == "geography" { 4326 } else { 0 };
        match cell.to_display_string() {
            Some(raw) if !raw.trim().is_empty() => {
                let (wkt, srid) = parse_wkt_and_srid(&raw, default_srid);
                let p1 = *pidx;
                let p2 = *pidx + 1;
                *pidx += 2;
                params.push(Some(wkt));
                params.push(Some(srid.to_string()));
                format!(
                    "{sp}::STGeomFromText(NULLIF(NULLIF(@P{p1}, N''), N'NULL'), CAST(@P{p2} AS INT))"
                )
            }
            _ => format!("CAST(NULL AS {sp})"),
        }
    } else if is_mssql_hierarchyid_type(&dt_lower) {
        match cell.to_display_string() {
            Some(raw) if !raw.trim().is_empty() => {
                let p1 = *pidx;
                *pidx += 1;
                params.push(Some(raw));
                format!("hierarchyid::Parse(NULLIF(@P{p1}, N''))")
            }
            _ => "CAST(NULL AS hierarchyid)".to_string(),
        }
    } else if matches!(dt_lower.as_str(), "money" | "smallmoney") {
        let sql_ty = if dt_lower == "smallmoney" {
            "SMALLMONEY"
        } else {
            "MONEY"
        };
        if cell.is_null() {
            format!("CAST(NULL AS {sql_ty})")
        } else {
            let p1 = *pidx;
            *pidx += 1;
            params.push(cell.to_display_string());
            format!("CONVERT({sql_ty}, @P{p1})")
        }
    } else if matches!(dt_lower.as_str(), "binary" | "varbinary" | "image") {
        match cell {
            CellValue::Bytes(b) => {
                let p1 = *pidx;
                *pidx += 1;
                params.push(Some(format!("0x{}", hex::encode(b))));
                format!("CONVERT(VARBINARY(MAX), @P{p1}, 1)")
            }
            CellValue::String(s) => {
                let p1 = *pidx;
                *pidx += 1;
                if let Some(hex_body) = s.strip_prefix("0x").or_else(|| s.strip_prefix("0X")) {
                    if hex_body.len().is_multiple_of(2)
                        && hex_body.bytes().all(|b| b.is_ascii_hexdigit())
                    {
                        params.push(Some(format!("0x{hex_body}")));
                        return format!("CONVERT(VARBINARY(MAX), @P{p1}, 1)");
                    }
                }
                if let Some(hex_body) = s.strip_prefix("\\x").or_else(|| s.strip_prefix("\\X")) {
                    if hex_body.len().is_multiple_of(2)
                        && hex_body.bytes().all(|b| b.is_ascii_hexdigit())
                    {
                        params.push(Some(hex_body.to_string()));
                        return format!("CONVERT(VARBINARY(MAX), @P{p1}, 2)");
                    }
                }
                params.push(Some(s.clone()));
                format!("CONVERT(VARBINARY(MAX), @P{p1})")
            }
            CellValue::Null => "CAST(NULL AS VARBINARY(MAX))".to_string(),
            other => {
                let p1 = *pidx;
                *pidx += 1;
                params.push(other.to_display_string());
                format!("CONVERT(VARBINARY(MAX), @P{p1})")
            }
        }
    } else if matches!(dt_lower.as_str(), "varchar" | "char") {
        if cell.is_null() {
            "CAST(NULL AS VARCHAR(MAX))".to_string()
        } else {
            let p1 = *pidx;
            *pidx += 1;
            params.push(cell.to_display_string());
            // Tiberius binds &str as NVARCHAR; explicit VARCHAR cast prevents implicit-conversion full-table scans on VARCHAR indexes.
            format!("CONVERT(VARCHAR(MAX), @P{p1})")
        }
    } else {
        let p1 = *pidx;
        *pidx += 1;
        params.push(cell.to_display_string());
        format!("@P{p1}")
    }
}

/// Parses `"POINT (1 2) | 4326"` into `(wkt, srid)` with default SRID 0 (geometry) or 4326 (geography).
pub fn parse_wkt_and_srid(raw: &str, default_srid: i32) -> (String, i32) {
    if let Some((wkt, srid_str)) = raw.rsplit_once('|') {
        if let Ok(srid) = srid_str.trim().parse::<i32>() {
            return (wkt.trim().to_string(), srid);
        }
    }
    (raw.trim().to_string(), default_srid)
}

/// Portable lexicographic composite-PK keyset predicate compatible with all SQL Server versions
/// (which lack tuple comparison `(a, b) > (@P1, @P2)`):
/// `([pk1] > @P1) OR ([pk1] = @P2 AND [pk2] > @P3) ...`
pub fn build_mssql_composite_cursor_predicate(
    pks: &[String],
    cursor_values: &[String],
    start_param_idx: usize,
) -> (String, Vec<String>) {
    let mut clauses = Vec::with_capacity(pks.len());
    let mut params = Vec::new();
    let mut pidx = start_param_idx;

    for i in 0..pks.len() {
        let mut conj = Vec::with_capacity(i + 1);
        for j in 0..i {
            conj.push(format!("{} = @P{}", escape_mssql_ident(&pks[j]), pidx));
            params.push(cursor_values[j].clone());
            pidx += 1;
        }
        conj.push(format!("{} > @P{}", escape_mssql_ident(&pks[i]), pidx));
        params.push(cursor_values[i].clone());
        pidx += 1;
        clauses.push(format!("({})", conj.join(" AND ")));
    }
    (format!("({})", clauses.join(" OR ")), params)
}

/// Schema-aware lexicographic composite-PK keyset predicate reusing typed SQL Server parameter
/// conversions (`CONVERT(VARBINARY(MAX), @Pn, 1/2)`, `CONVERT(MONEY, @Pn)`, `hierarchyid::Parse`).
pub fn build_mssql_composite_cursor_predicate_with_schema(
    pks: &[String],
    cursor_values: &[CellValue],
    start_param_idx: usize,
    schema: Option<&TableSchema>,
) -> (String, Vec<Option<String>>) {
    let mut clauses = Vec::with_capacity(pks.len());
    let mut params = Vec::new();
    let mut pidx = start_param_idx;

    for i in 0..pks.len() {
        let mut conj = Vec::with_capacity(i + 1);
        for j in 0..i {
            let dt = schema
                .and_then(|ts| ts.column(&pks[j]))
                .map(|c| c.data_type.as_str())
                .unwrap_or("");
            let expr = mssql_typed_param_expr(&cursor_values[j], dt, &mut pidx, &mut params);
            conj.push(format!("{} = {}", escape_mssql_ident(&pks[j]), expr));
        }
        let dt_i = schema
            .and_then(|ts| ts.column(&pks[i]))
            .map(|c| c.data_type.as_str())
            .unwrap_or("");
        let expr_i = mssql_typed_param_expr(&cursor_values[i], dt_i, &mut pidx, &mut params);
        conj.push(format!("{} > {}", escape_mssql_ident(&pks[i]), expr_i));
        clauses.push(format!("({})", conj.join(" AND ")));
    }
    (format!("({})", clauses.join(" OR ")), params)
}

/// Schema-aware SQL Server single-row DELETE builder reusing typed parameter conversions.
pub fn build_mssql_delete_sql(
    schema: &str,
    table: &str,
    primary_keys: &[String],
    row: &RowRecord,
    target_schema: Option<&TableSchema>,
) -> (String, Vec<Option<String>>) {
    let fq = qualify_mssql_table(schema, table);
    let mut params = Vec::with_capacity(primary_keys.len());
    let mut pidx = 1usize;
    let mut where_parts = Vec::with_capacity(primary_keys.len());

    for pk in primary_keys {
        let id = escape_mssql_ident(pk);
        let dt = target_schema
            .and_then(|ts| ts.column(pk))
            .map(|c| c.data_type.as_str())
            .unwrap_or("");
        let cell = row.get(pk).cloned().unwrap_or(CellValue::Null);
        if cell.is_null() {
            where_parts.push(format!("{id} IS NULL"));
        } else {
            let expr = mssql_typed_param_expr(&cell, dt, &mut pidx, &mut params);
            where_parts.push(format!("{id} = {expr}"));
        }
    }

    let sql = format!("DELETE FROM {fq} WHERE {};", where_parts.join(" AND "));
    (sql, params)
}

/// Decodes a `tiberius::Row` into a lossless `RowRecord` without signed `TINYINT` overflow,
/// without dropping `DATETIMEOFFSET` timezone offsets, and decoding raw `hierarchyid` binaries.
pub fn tiberius_row_to_record(row: &Row, schema: Option<&TableSchema>) -> RowRecord {
    let cols_meta = row.columns();
    let mut columns = Vec::with_capacity(cols_meta.len());
    let mut values = Vec::with_capacity(cols_meta.len());

    for (idx, cmeta) in cols_meta.iter().enumerate() {
        let col_name = cmeta.name().to_string();
        let is_hid = schema
            .and_then(|ts| ts.column(&col_name))
            .is_some_and(|c| is_mssql_hierarchyid_type(&c.data_type));
        let cell = match row.try_get_column_data(idx) {
            Some(cd) => column_data_to_cell(cd, is_hid),
            None => CellValue::Null,
        };
        columns.push(col_name);
        values.push(cell);
    }

    RowRecord { columns, values }
}

trait RowColumnDataExt {
    fn try_get_column_data(&self, idx: usize) -> Option<&ColumnData<'_>>;
}

impl RowColumnDataExt for Row {
    fn try_get_column_data(&self, idx: usize) -> Option<&ColumnData<'_>> {
        self.cells().nth(idx).map(|(_, data)| data)
    }
}

pub fn column_data_to_cell(data: &ColumnData<'_>, is_hierarchyid: bool) -> CellValue {
    match data {
        ColumnData::U8(Some(v)) => CellValue::UInt(*v as u64),
        ColumnData::I16(Some(v)) => CellValue::Int(*v as i64),
        ColumnData::I32(Some(v)) => CellValue::Int(*v as i64),
        ColumnData::I64(Some(v)) => CellValue::Int(*v),
        ColumnData::F32(Some(v)) => CellValue::Float(*v as f64),
        ColumnData::F64(Some(v)) => CellValue::Float(*v),
        ColumnData::Bit(Some(v)) => CellValue::Bool(*v),
        ColumnData::String(Some(s)) => CellValue::String(s.to_string()),
        ColumnData::Guid(Some(u)) => CellValue::String(u.to_string()),
        ColumnData::Binary(Some(b)) => {
            if is_hierarchyid {
                match decode_hierarchyid(b.as_ref()) {
                    Ok(path) => CellValue::String(path),
                    Err(_) => CellValue::Bytes(b.to_vec()),
                }
            } else {
                CellValue::Bytes(b.to_vec())
            }
        }
        ColumnData::Numeric(Some(n)) => {
            // Format directly from i128 + scale so DECIMAL(29..38, s) and scale > 28 never panic.
            CellValue::Decimal(format_mssql_numeric(n.value(), n.scale()))
        }
        ColumnData::Xml(Some(x)) => CellValue::String(x.to_string()),
        ColumnData::Date(Some(d)) => {
            let base = chrono::NaiveDate::from_ymd_opt(1, 1, 1).unwrap();
            let nd = base + chrono::Duration::days(d.days() as i64);
            CellValue::String(nd.format("%Y-%m-%d").to_string())
        }
        ColumnData::Time(Some(t)) => {
            let (nt, scale, frac) = decode_mssql_time_parts(*t);
            CellValue::String(format!(
                "{}{}",
                nt.format("%H:%M:%S"),
                format_mssql_frac(scale, frac)
            ))
        }
        ColumnData::DateTime(Some(dt)) => {
            let base = chrono::NaiveDate::from_ymd_opt(1900, 1, 1)
                .unwrap()
                .and_hms_opt(0, 0, 0)
                .unwrap();
            let ms = ((dt.seconds_fragments() as f64) * 1000.0 / 300.0).round() as i64;
            let ndt = base
                + chrono::Duration::days(dt.days() as i64)
                + chrono::Duration::milliseconds(ms);
            CellValue::String(ndt.format("%Y-%m-%d %H:%M:%S%.3f").to_string())
        }
        ColumnData::SmallDateTime(Some(dt)) => {
            let base = chrono::NaiveDate::from_ymd_opt(1900, 1, 1)
                .unwrap()
                .and_hms_opt(0, 0, 0)
                .unwrap();
            let ndt = base
                + chrono::Duration::days(dt.days() as i64)
                + chrono::Duration::minutes(dt.seconds_fragments() as i64);
            CellValue::String(ndt.format("%Y-%m-%d %H:%M:%S").to_string())
        }
        ColumnData::DateTime2(Some(dt2)) => {
            let base = chrono::NaiveDate::from_ymd_opt(1, 1, 1).unwrap();
            let nd = base + chrono::Duration::days(dt2.date().days() as i64);
            let (nt, scale, frac) = decode_mssql_time_parts(dt2.time());
            let ndt = nd.and_time(nt);
            CellValue::String(format!(
                "{}{}",
                ndt.format("%Y-%m-%d %H:%M:%S"),
                format_mssql_frac(scale, frac)
            ))
        }
        ColumnData::DateTimeOffset(Some(dto)) => {
            let dt2 = dto.datetime2();
            let base = chrono::NaiveDate::from_ymd_opt(1, 1, 1).unwrap();
            let nd = base + chrono::Duration::days(dt2.date().days() as i64);
            let (nt, scale, frac) = decode_mssql_time_parts(dt2.time());
            let offset_mins = dto.offset() as i32;
            // SQL Server stores DateTimeOffset internally as UTC + offset minutes
            let utc_dt = nd.and_time(nt).and_utc();
            let fixed = chrono::FixedOffset::east_opt(offset_mins * 60)
                .unwrap_or_else(|| chrono::FixedOffset::east_opt(0).unwrap());
            let local_dt = utc_dt.with_timezone(&fixed);
            CellValue::String(format!(
                "{}{}{}",
                local_dt.format("%Y-%m-%dT%H:%M:%S"),
                format_mssql_frac(scale, frac),
                local_dt.format("%:z")
            ))
        }
        _ => CellValue::Null,
    }
}

/// Renders a single row parameter expression in T-SQL `VALUES (...)`, filtering out computed/generated
/// and `timestamp`/`rowversion` columns, expanding spatial columns into `STGeomFromText`,
/// `hierarchyid` into `hierarchyid::Parse`, `money`/`smallmoney` into `CONVERT`, and `binary`/`varbinary`
/// into hex-aware `CONVERT(VARBINARY(MAX), ...)`.
pub fn build_mssql_upsert_sql(
    schema: &str,
    table: &str,
    columns: &[String],
    primary_keys: &[String],
    rows: &[&RowRecord],
    mode: WriteMode,
    target_schema: Option<&TableSchema>,
) -> (String, Vec<Option<String>>, bool) {
    let writable_columns = filter_mssql_writable_columns(columns, target_schema);
    let fq = qualify_mssql_table(schema, table);
    let cols_sql = writable_columns
        .iter()
        .map(|c| escape_mssql_ident(c))
        .collect::<Vec<_>>()
        .join(", ");

    let needs_identity_insert = target_schema.is_some_and(|ts| {
        writable_columns
            .iter()
            .any(|c| ts.column(c).is_some_and(|col| col.is_identity))
    });

    let col_types: Vec<String> = writable_columns
        .iter()
        .map(|c| {
            target_schema
                .and_then(|ts| ts.column(c))
                .map(|col| col.data_type.to_ascii_lowercase())
                .unwrap_or_default()
        })
        .collect();

    let mut params: Vec<Option<String>> = Vec::with_capacity(rows.len() * writable_columns.len());
    let mut values_rows: Vec<String> = Vec::with_capacity(rows.len());
    let mut pidx = 1usize;

    for row in rows {
        let mut exprs = Vec::with_capacity(writable_columns.len());
        for (ci, col_name) in writable_columns.iter().enumerate() {
            let dt = col_types[ci].as_str();
            let cell = row.get(col_name).cloned().unwrap_or(CellValue::Null);
            exprs.push(mssql_typed_param_expr(&cell, dt, &mut pidx, &mut params));
        }
        values_rows.push(format!("({})", exprs.join(", ")));
    }

    let sql = if mode == WriteMode::Append || primary_keys.is_empty() {
        format!(
            "INSERT INTO {} ({}) VALUES {};",
            fq,
            cols_sql,
            values_rows.join(", ")
        )
    } else {
        let on_clause = primary_keys
            .iter()
            .map(|k| {
                let id = escape_mssql_ident(k);
                format!("t.{id} = s.{id}")
            })
            .collect::<Vec<_>>()
            .join(" AND ");
        let non_pks: Vec<&String> = writable_columns
            .iter()
            .filter(|c| !primary_keys.iter().any(|pk| pk.eq_ignore_ascii_case(c)))
            .filter(|c| {
                !target_schema
                    .and_then(|ts| ts.column(c))
                    .is_some_and(|col| col.is_identity)
            })
            .collect();
        let insert_vals = writable_columns
            .iter()
            .map(|c| format!("s.{}", escape_mssql_ident(c)))
            .collect::<Vec<_>>()
            .join(", ");
        // T-SQL MERGE strictly requires a trailing semicolon `;`.
        // For all-PK join tables (`non_pks.is_empty()`), omit `WHEN MATCHED THEN UPDATE`.
        if non_pks.is_empty() {
            format!(
                "MERGE {fq} WITH (HOLDLOCK) AS t USING (VALUES {vals}) AS s ({cols}) ON ({on}) WHEN NOT MATCHED THEN INSERT ({cols}) VALUES ({ins});",
                fq = fq,
                vals = values_rows.join(", "),
                cols = cols_sql,
                on = on_clause,
                ins = insert_vals,
            )
        } else {
            let update_sets = non_pks
                .iter()
                .map(|c| {
                    let id = escape_mssql_ident(c);
                    format!("t.{id} = s.{id}")
                })
                .collect::<Vec<_>>()
                .join(", ");
            format!(
                "MERGE {fq} WITH (HOLDLOCK) AS t USING (VALUES {vals}) AS s ({cols}) ON ({on}) WHEN MATCHED THEN UPDATE SET {upd} WHEN NOT MATCHED THEN INSERT ({cols}) VALUES ({ins});",
                fq = fq,
                vals = values_rows.join(", "),
                cols = cols_sql,
                on = on_clause,
                upd = update_sets,
                ins = insert_vals,
            )
        }
    };

    (sql, params, needs_identity_insert)
}
