use crate::hierarchyid::decode_hierarchyid;
use rustcdc_protocol::{CellValue, RowRecord, WriteMode};
use rustcdc_schema::TableSchema;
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
            // Preserve exact scale without f64 truncation
            let dec = rust_decimal::Decimal::from_i128_with_scale(n.value(), n.scale() as u32);
            CellValue::Decimal(dec.to_string())
        }
        ColumnData::Xml(Some(x)) => CellValue::String(x.to_string()),
        ColumnData::Date(Some(d)) => {
            let base = chrono::NaiveDate::from_ymd_opt(1, 1, 1).unwrap();
            let nd = base + chrono::Duration::days(d.days() as i64);
            CellValue::String(nd.format("%Y-%m-%d").to_string())
        }
        ColumnData::Time(Some(t)) => {
            let ns = t.increments() * 10u64.pow(9u32.saturating_sub(t.scale() as u32));
            let secs = (ns / 1_000_000_000) as u32;
            let rem_ns = (ns % 1_000_000_000) as u32;
            let nt = chrono::NaiveTime::from_num_seconds_from_midnight_opt(secs, rem_ns)
                .unwrap_or_else(|| chrono::NaiveTime::from_hms_opt(0, 0, 0).unwrap());
            if t.scale() > 0 {
                CellValue::String(nt.format("%H:%M:%S%.6f").to_string())
            } else {
                CellValue::String(nt.format("%H:%M:%S").to_string())
            }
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
            let t = dt2.time();
            let ns = t.increments() * 10u64.pow(9u32.saturating_sub(t.scale() as u32));
            let secs = (ns / 1_000_000_000) as u32;
            let rem_ns = (ns % 1_000_000_000) as u32;
            let nt = chrono::NaiveTime::from_num_seconds_from_midnight_opt(secs, rem_ns)
                .unwrap_or_else(|| chrono::NaiveTime::from_hms_opt(0, 0, 0).unwrap());
            let ndt = nd.and_time(nt);
            if t.scale() > 0 {
                CellValue::String(ndt.format("%Y-%m-%d %H:%M:%S%.6f").to_string())
            } else {
                CellValue::String(ndt.format("%Y-%m-%d %H:%M:%S").to_string())
            }
        }
        ColumnData::DateTimeOffset(Some(dto)) => {
            let dt2 = dto.datetime2();
            let base = chrono::NaiveDate::from_ymd_opt(1, 1, 1).unwrap();
            let nd = base + chrono::Duration::days(dt2.date().days() as i64);
            let t = dt2.time();
            let ns = t.increments() * 10u64.pow(9u32.saturating_sub(t.scale() as u32));
            let secs = (ns / 1_000_000_000) as u32;
            let rem_ns = (ns % 1_000_000_000) as u32;
            let nt = chrono::NaiveTime::from_num_seconds_from_midnight_opt(secs, rem_ns)
                .unwrap_or_else(|| chrono::NaiveTime::from_hms_opt(0, 0, 0).unwrap());
            let offset_mins = dto.offset() as i32;
            // SQL Server stores DateTimeOffset internally as UTC + offset minutes
            let utc_dt = nd.and_time(nt).and_utc();
            let fixed = chrono::FixedOffset::east_opt(offset_mins * 60)
                .unwrap_or_else(|| chrono::FixedOffset::east_opt(0).unwrap());
            let local_dt = utc_dt.with_timezone(&fixed);
            CellValue::String(local_dt.to_rfc3339())
        }
        _ => CellValue::Null,
    }
}

/// Renders a single row parameter expression in T-SQL `VALUES (...)`, expanding spatial columns into
/// `geometry::STGeomFromText(NULLIF(NULLIF(@Pa, N''), N'NULL'), @Pb)` and `hierarchyid` into
/// `hierarchyid::Parse(NULLIF(@Pa, N''))`.
pub fn build_mssql_upsert_sql(
    schema: &str,
    table: &str,
    columns: &[String],
    primary_keys: &[String],
    rows: &[&RowRecord],
    mode: WriteMode,
    target_schema: Option<&TableSchema>,
) -> (String, Vec<Option<String>>, bool) {
    let fq = qualify_mssql_table(schema, table);
    let cols_sql = columns
        .iter()
        .map(|c| escape_mssql_ident(c))
        .collect::<Vec<_>>()
        .join(", ");

    let needs_identity_insert = target_schema.is_some_and(|ts| {
        columns
            .iter()
            .any(|c| ts.column(c).is_some_and(|col| col.is_identity))
    });

    let col_types: Vec<String> = columns
        .iter()
        .map(|c| {
            target_schema
                .and_then(|ts| ts.column(c))
                .map(|col| col.data_type.to_ascii_lowercase())
                .unwrap_or_default()
        })
        .collect();

    let mut params: Vec<Option<String>> = Vec::with_capacity(rows.len() * columns.len());
    let mut values_rows: Vec<String> = Vec::with_capacity(rows.len());
    let mut pidx = 1usize;

    for row in rows {
        let mut exprs = Vec::with_capacity(columns.len());
        for (ci, col_name) in columns.iter().enumerate() {
            let dt = col_types[ci].as_str();
            let cell = row.get(col_name).cloned().unwrap_or(CellValue::Null);
            if let Some(sp) = is_mssql_spatial_type(dt) {
                let default_srid = if sp == "geography" { 4326 } else { 0 };
                match cell.to_display_string() {
                    Some(raw) if !raw.trim().is_empty() => {
                        let (wkt, srid) = parse_wkt_and_srid(&raw, default_srid);
                        let p1 = pidx;
                        let p2 = pidx + 1;
                        pidx += 2;
                        params.push(Some(wkt));
                        params.push(Some(srid.to_string()));
                        exprs.push(format!(
                            "{sp}::STGeomFromText(NULLIF(NULLIF(@P{p1}, N''), N'NULL'), CAST(@P{p2} AS INT))"
                        ));
                    }
                    _ => {
                        exprs.push("NULL".to_string());
                    }
                }
            } else if is_mssql_hierarchyid_type(dt) {
                match cell.to_display_string() {
                    Some(raw) if !raw.trim().is_empty() => {
                        let p1 = pidx;
                        pidx += 1;
                        params.push(Some(raw));
                        exprs.push(format!("hierarchyid::Parse(NULLIF(@P{p1}, N''))"));
                    }
                    _ => exprs.push("NULL".to_string()),
                }
            } else if matches!(dt, "binary" | "varbinary" | "image") {
                match &cell {
                    CellValue::Bytes(b) => {
                        let p1 = pidx;
                        pidx += 1;
                        params.push(Some(format!("0x{}", hex::encode(b))));
                        exprs.push(format!("CONVERT(VARBINARY(MAX), @P{p1}, 1)"));
                    }
                    CellValue::String(s) => {
                        let p1 = pidx;
                        pidx += 1;
                        params.push(Some(s.clone()));
                        exprs.push(format!("CONVERT(VARBINARY(MAX), @P{p1})"));
                    }
                    CellValue::Null => exprs.push("NULL".to_string()),
                    other => {
                        let p1 = pidx;
                        pidx += 1;
                        params.push(other.to_display_string());
                        exprs.push(format!("CONVERT(VARBINARY(MAX), @P{p1})"));
                    }
                }
            } else {
                let p1 = pidx;
                pidx += 1;
                params.push(cell.to_display_string());
                exprs.push(format!("@P{p1}"));
            }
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
        let non_pks: Vec<&String> = columns
            .iter()
            .filter(|c| !primary_keys.iter().any(|pk| pk.eq_ignore_ascii_case(c)))
            .filter(|c| {
                !target_schema
                    .and_then(|ts| ts.column(c))
                    .is_some_and(|col| col.is_identity)
            })
            .collect();
        let insert_vals = columns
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
