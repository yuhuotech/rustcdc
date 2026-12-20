use crate::wire::{ServerWireError, SqlValue};
use rustcdc_protocol::{CellValue, RowRecord};
use rustcdc_schema::{ColumnSchema, TableSchema};

/// Quote an identifier safely for SQLite / RustSQL using doubled double-quotes.
pub fn escape_sqlite_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// Prefix optional `/*+ CONSISTENCY(...) */` hint before a read query when configured.
pub fn apply_consistency_hint(sql: &str, consistency: Option<&str>) -> String {
    match consistency.map(|s| s.trim().to_ascii_lowercase()).as_deref() {
        Some("local") => format!("/*+ CONSISTENCY(LOCAL) */ {}", sql),
        Some("session") => format!("/*+ CONSISTENCY(SESSION) */ {}", sql),
        Some("strong" | "linearizable") => format!("/*+ CONSISTENCY(STRONG) */ {}", sql),
        _ => sql.to_string(),
    }
}

/// Find a column in `TableSchema` preferring exact case-sensitive match before ASCII case-insensitive fallback.
pub fn find_col<'a>(schema: &'a TableSchema, name: &str) -> Option<&'a ColumnSchema> {
    schema
        .columns
        .iter()
        .find(|c| c.name == name)
        .or_else(|| schema.columns.iter().find(|c| c.name.eq_ignore_ascii_case(name)))
}

/// Find a value in `RowRecord` preferring exact match before ASCII case-insensitive fallback.
pub fn find_row_value<'a>(row: &'a RowRecord, col: &str) -> Option<&'a CellValue> {
    row.columns
        .iter()
        .position(|c| c == col)
        .or_else(|| row.columns.iter().position(|c| c.eq_ignore_ascii_case(col)))
        .and_then(|idx| row.values.get(idx))
}

/// Returns true ONLY for deterministic SQLite row/data/constraint errors (`SQLITE_CONSTRAINT` = 19,
/// `SQLITE_MISMATCH` = 20, `SQLITE_TOOBIG` = 18). Connection drops, timeouts, busy/locked, readonly,
/// disk full, and auth/permission errors return false so batches are never downgraded to dirty rows.
pub fn is_sqlite_dirty_code(sqlite_code: i32) -> bool {
    let primary = sqlite_code & 0xFF;
    matches!(primary, 18..=20)
}

pub fn is_deterministic_dirty_error(err: &anyhow::Error) -> bool {
    err.downcast_ref::<ServerWireError>()
        .is_some_and(|e| e.sqlite_code != 0 && is_sqlite_dirty_code(e.sqlite_code))
}

/// Losslessly convert a native RustSQL `SqlValue` into a canonical `CellValue`,
/// honoring SQLite dynamic typing (never crashing or dropping values on dirty-typed columns).
pub fn sql_value_to_cell(val: &SqlValue, col_schema: Option<&ColumnSchema>) -> CellValue {
    let dt = col_schema
        .map(|c| c.data_type.trim().to_ascii_lowercase())
        .unwrap_or_default();
    match val {
        SqlValue::Null => CellValue::Null,
        SqlValue::Integer(n) => {
            if matches!(dt.as_str(), "bool" | "boolean") && (*n == 0 || *n == 1) {
                CellValue::Bool(*n != 0)
            } else {
                CellValue::Int(*n)
            }
        }
        SqlValue::Real(f) => {
            if f.is_finite() {
                CellValue::Float(*f)
            } else {
                CellValue::Null
            }
        }
        SqlValue::Text(s) => {
            if matches!(dt.as_str(), "json" | "jsonb") {
                if let Ok(jv) = serde_json::from_str::<serde_json::Value>(s) {
                    return CellValue::Json(jv);
                }
            }
            CellValue::String(s.clone())
        }
        SqlValue::Blob(b) => CellValue::Bytes(b.clone()),
    }
}

/// Convert a canonical `CellValue` into a native RustSQL `SqlValue` parameter.
pub fn cell_to_sql_value(cell: &CellValue, col_schema: Option<&ColumnSchema>) -> SqlValue {
    let target_dt = col_schema
        .map(|c| c.data_type.trim().to_ascii_lowercase())
        .unwrap_or_default();
    let target_is_text = matches!(
        target_dt.as_str(),
        "text" | "varchar" | "char" | "nvarchar" | "clob" | "string" | "json" | "jsonb"
    );

    match cell {
        CellValue::Null => SqlValue::Null,
        CellValue::Bool(b) => {
            if target_is_text {
                SqlValue::Text(if *b { "true" } else { "false" }.to_string())
            } else {
                SqlValue::Integer(i64::from(*b))
            }
        }
        CellValue::Int(n) => {
            if target_is_text {
                SqlValue::Text(n.to_string())
            } else {
                SqlValue::Integer(*n)
            }
        }
        CellValue::UInt(n) => {
            if target_is_text {
                SqlValue::Text(n.to_string())
            } else if let Ok(i) = i64::try_from(*n) {
                SqlValue::Integer(i)
            } else {
                // Preserve exact digits above i64::MAX without IEEE-754 precision loss
                SqlValue::Text(n.to_string())
            }
        }
        CellValue::Float(f) => {
            if !f.is_finite() {
                SqlValue::Null
            } else if target_is_text {
                SqlValue::Text(f.to_string())
            } else {
                SqlValue::Real(*f)
            }
        }
        CellValue::Decimal(s) => {
            if target_is_text {
                SqlValue::Text(s.clone())
            } else if matches!(
                target_dt.as_str(),
                "real" | "float" | "double" | "decimal" | "numeric"
            ) {
                if let Ok(i) = s.trim().parse::<i64>() {
                    SqlValue::Integer(i)
                } else if s.trim().chars().filter(|c| c.is_ascii_digit()).count() <= 15 {
                    if let Ok(f) = s.trim().parse::<f64>() {
                        if f.is_finite() {
                            return SqlValue::Real(f);
                        }
                    }
                    SqlValue::Text(s.clone())
                } else {
                    SqlValue::Text(s.clone())
                }
            } else {
                SqlValue::Text(s.clone())
            }
        }
        CellValue::String(s) => SqlValue::Text(s.clone()),
        CellValue::Bytes(b) => SqlValue::Blob(b.clone()),
        CellValue::Json(v) => SqlValue::Text(v.to_string()),
        CellValue::Array(_) | CellValue::Map(_) => SqlValue::Text(cell.to_json_value().to_string()),
    }
}

/// Returns true if a SQLite declared column type has integer affinity suitable for integer range splits.
pub fn is_rustsql_integer_type(decl_type: &str) -> bool {
    let lower = decl_type.trim().to_ascii_lowercase();
    lower.contains("int")
}

/// Parse an optional leading `<db>.<table>` qualifier in a translated DDL statement
/// (e.g. `ALTER TABLE "db1"."orders" ADD COLUMN "note" TEXT` or `DELETE FROM "db1"."orders"`)
/// and strip `"db1".` so native RustSQL can switch to `db1` via `UseDb` and execute on SQLite.
pub fn parse_ddl_db_and_rewrite_for_sqlite(ddl: &str) -> (Option<String>, String) {
    let trimmed = ddl.trim();
    let bytes = trimmed.as_bytes();
    let n = bytes.len();

    // Locate the first `TABLE` keyword or `DELETE FROM` pair outside quotes/comments.
    let mut i = 0usize;
    let mut saw_delete = false;
    let mut after_target_kw: Option<usize> = None;
    while i < n {
        let b = bytes[i];
        if b.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        if b == b'-' && i + 1 < n && bytes[i + 1] == b'-' {
            i += 2;
            while i < n && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        if b == b'/' && i + 1 < n && bytes[i + 1] == b'*' {
            i += 2;
            while i + 1 < n && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                i += 1;
            }
            i = (i + 2).min(n);
            continue;
        }
        if b == b'"' || b == b'`' || b == b'\'' {
            let q = b;
            i += 1;
            while i < n {
                if bytes[i] == q {
                    if i + 1 < n && bytes[i + 1] == q {
                        i += 2;
                        continue;
                    }
                    i += 1;
                    break;
                }
                i += 1;
            }
            saw_delete = false;
            continue;
        }
        if b.is_ascii_alphabetic() || b == b'_' {
            let start = i;
            while i < n && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
            let kw = &trimmed[start..i];
            if kw.eq_ignore_ascii_case("TABLE") {
                after_target_kw = Some(i);
                break;
            } else if kw.eq_ignore_ascii_case("DELETE") {
                saw_delete = true;
            } else if saw_delete && kw.eq_ignore_ascii_case("FROM") {
                after_target_kw = Some(i);
                break;
            } else {
                saw_delete = false;
            }
            continue;
        }
        saw_delete = false;
        i += 1;
    }

    let Some(mut pos) = after_target_kw else {
        return (None, strip_rename_to_db_qualifier(trimmed));
    };

    // Skip optional `IF EXISTS` or `IF NOT EXISTS`
    let skip_kw = |s: &str, mut p: usize, kw: &str| -> Option<usize> {
        let bs = s.as_bytes();
        while p < bs.len() && bs[p].is_ascii_whitespace() {
            p += 1;
        }
        if p + kw.len() <= bs.len() && s[p..p + kw.len()].eq_ignore_ascii_case(kw) {
            let end = p + kw.len();
            if end == bs.len() || !(bs[end].is_ascii_alphanumeric() || bs[end] == b'_') {
                return Some(end);
            }
        }
        None
    };
    if let Some(p1) = skip_kw(trimmed, pos, "IF") {
        if let Some(p2) = skip_kw(trimmed, p1, "NOT") {
            if let Some(p3) = skip_kw(trimmed, p2, "EXISTS") {
                pos = p3;
            }
        } else if let Some(p2) = skip_kw(trimmed, p1, "EXISTS") {
            pos = p2;
        }
    }

    while pos < n && bytes[pos].is_ascii_whitespace() {
        pos += 1;
    }
    let ident1_start = pos;
    let Some((db_name, ident1_end)) = parse_ident_at(trimmed, ident1_start) else {
        return (None, strip_rename_to_db_qualifier(trimmed));
    };
    let mut dot_pos = ident1_end;
    while dot_pos < n && bytes[dot_pos].is_ascii_whitespace() {
        dot_pos += 1;
    }
    if dot_pos >= n || bytes[dot_pos] != b'.' {
        return (None, strip_rename_to_db_qualifier(trimmed));
    }
    let mut ident2_start = dot_pos + 1;
    while ident2_start < n && bytes[ident2_start].is_ascii_whitespace() {
        ident2_start += 1;
    }
    if parse_ident_at(trimmed, ident2_start).is_none() {
        return (None, strip_rename_to_db_qualifier(trimmed));
    }

    let mut rewritten = String::with_capacity(trimmed.len());
    rewritten.push_str(&trimmed[..ident1_start]);
    rewritten.push_str(&trimmed[ident2_start..]);
    let rewritten = strip_rename_to_db_qualifier(&rewritten);
    (Some(db_name), rewritten)
}

/// Strip optional `<db>.` qualifier immediately after `RENAME TO` so SQLite accepts
/// `ALTER TABLE "old" RENAME TO "new"` even if the incoming DDL qualified the target table.
fn strip_rename_to_db_qualifier(ddl: &str) -> String {
    let bytes = ddl.as_bytes();
    let n = bytes.len();
    let mut i = 0usize;
    let mut saw_rename = false;
    let mut after_to: Option<usize> = None;
    while i < n {
        let b = bytes[i];
        if b.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        if b == b'-' && i + 1 < n && bytes[i + 1] == b'-' {
            i += 2;
            while i < n && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        if b == b'/' && i + 1 < n && bytes[i + 1] == b'*' {
            i += 2;
            while i + 1 < n && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                i += 1;
            }
            i = (i + 2).min(n);
            continue;
        }
        if b == b'"' || b == b'`' || b == b'\'' {
            let q = b;
            i += 1;
            while i < n {
                if bytes[i] == q {
                    if i + 1 < n && bytes[i + 1] == q {
                        i += 2;
                        continue;
                    }
                    i += 1;
                    break;
                }
                i += 1;
            }
            saw_rename = false;
            continue;
        }
        if b.is_ascii_alphabetic() || b == b'_' {
            let start = i;
            while i < n && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
            let kw = &ddl[start..i];
            if kw.eq_ignore_ascii_case("RENAME") {
                saw_rename = true;
            } else if saw_rename && kw.eq_ignore_ascii_case("TO") {
                after_to = Some(i);
                break;
            } else {
                saw_rename = false;
            }
            continue;
        }
        saw_rename = false;
        i += 1;
    }
    let Some(mut pos) = after_to else {
        return ddl.to_string();
    };
    while pos < n && bytes[pos].is_ascii_whitespace() {
        pos += 1;
    }
    let ident1_start = pos;
    let Some((_, ident1_end)) = parse_ident_at(ddl, ident1_start) else {
        return ddl.to_string();
    };
    let mut dot_pos = ident1_end;
    while dot_pos < n && bytes[dot_pos].is_ascii_whitespace() {
        dot_pos += 1;
    }
    if dot_pos >= n || bytes[dot_pos] != b'.' {
        return ddl.to_string();
    }
    let mut ident2_start = dot_pos + 1;
    while ident2_start < n && bytes[ident2_start].is_ascii_whitespace() {
        ident2_start += 1;
    }
    if parse_ident_at(ddl, ident2_start).is_none() {
        return ddl.to_string();
    }
    let mut out = String::with_capacity(ddl.len());
    out.push_str(&ddl[..ident1_start]);
    out.push_str(&ddl[ident2_start..]);
    out
}

fn parse_ident_at(s: &str, start: usize) -> Option<(String, usize)> {
    let bytes = s.as_bytes();
    let n = bytes.len();
    if start >= n {
        return None;
    }
    match bytes[start] {
        b'"' | b'`' => {
            let q = bytes[start];
            let mut i = start + 1;
            let mut name = String::new();
            while i < n {
                if bytes[i] == q {
                    if i + 1 < n && bytes[i + 1] == q {
                        name.push(q as char);
                        i += 2;
                        continue;
                    }
                    return Some((name, i + 1));
                }
                let ch = s[i..].chars().next()?;
                name.push(ch);
                i += ch.len_utf8();
            }
            None
        }
        b if b.is_ascii_alphabetic() || b == b'_' => {
            let mut i = start + 1;
            while i < n && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
            Some((s[start..i].to_string(), i))
        }
        _ => None,
    }
}
