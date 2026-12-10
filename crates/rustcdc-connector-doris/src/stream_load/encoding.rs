use super::{DorisBatchRow, DorisBatchRowRef, DorisStreamLoader};
use anyhow::{anyhow, Result};
use base64::engine::general_purpose::STANDARD as BASE64;
use base64::Engine;
use flate2::write::GzEncoder;
use flate2::Compression;
use std::io::Write;
use rustcdc_protocol::{BinaryHandlingMode, CellValue, DecimalHandlingMode, DmlOp};

/// Validates that all rows in a `partial_columns=true` Stream Load batch carry identical column
/// sets (case-insensitive) so Doris never fills missing columns on heterogeneous rows with NULL.
pub(crate) fn validate_partial_columns_homogeneous_refs(
    database: &str,
    table: &str,
    rows: &[DorisBatchRowRef<'_>],
) -> Result<()> {
    if rows.len() <= 1 {
        return Ok(());
    }
    let first = rows[0].columns;
    for (idx, row) in rows.iter().enumerate().skip(1) {
        let same_set = row.columns.len() == first.len()
            && first
                .iter()
                .all(|fc| row.columns.iter().any(|rc| rc.eq_ignore_ascii_case(fc)))
            && row
                .columns
                .iter()
                .all(|rc| first.iter().any(|fc| fc.eq_ignore_ascii_case(rc)));
        if !same_set {
            return Err(anyhow!(
                "Doris Stream Load partial_columns=true requires identical column sets across all rows on {}.{} (row 0={:?}, row {}={:?})",
                database,
                table,
                first,
                idx,
                row.columns
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
pub(crate) fn validate_partial_columns_homogeneous(
    database: &str,
    table: &str,
    rows: &[DorisBatchRow],
) -> Result<()> {
    let refs: Vec<DorisBatchRowRef<'_>> = rows.iter().map(DorisBatchRow::as_ref).collect();
    validate_partial_columns_homogeneous_refs(database, table, &refs)
}

impl DorisStreamLoader {
    /// Streams NDJSON directly into `writer` without allocating an intermediate `serde_json::Map`
    /// per row, slashing heap allocations and CPU usage on wide tables.
    fn write_json_lines_refs<W: Write>(
        writer: &mut W,
        rows: &[DorisBatchRowRef<'_>],
        include_delete_sign: bool,
        omit_null_fields: bool,
        binary_mode: BinaryHandlingMode,
        decimal_mode: DecimalHandlingMode,
    ) -> Result<Vec<String>> {
        if rows.is_empty() {
            return Ok(Vec::new());
        }
        let mut columns: Vec<String> = rows[0].columns.to_vec();
        for row in &rows[1..] {
            if row.columns != rows[0].columns {
                for c in row.columns {
                    if !columns.iter().any(|existing| existing.eq_ignore_ascii_case(c)) {
                        columns.push(c.clone());
                    }
                }
            }
        }
        if include_delete_sign
            && !columns
                .iter()
                .any(|c| c.eq_ignore_ascii_case("__DORIS_DELETE_SIGN__"))
        {
            columns.push("__DORIS_DELETE_SIGN__".to_string());
        }

        // Pre-serialize common batch column keys once: `"col":`
        let first_cols = rows[0].columns;
        let pre_keys: Vec<Vec<u8>> = first_cols
            .iter()
            .map(|c| {
                let mut k = serde_json::to_vec(c).unwrap_or_default();
                k.push(b':');
                k
            })
            .collect();

        for row in rows {
            writer.write_all(b"{")?;
            let same_cols = row.columns.len() == first_cols.len()
                && row.columns.iter().zip(first_cols.iter()).all(|(a, b)| a == b);
            let mut row_has_delete_sign = false;
            let mut written_any = false;

            for (idx, (col, val)) in row.columns.iter().zip(row.values.iter()).enumerate() {
                let is_del_sign = col.eq_ignore_ascii_case("__DORIS_DELETE_SIGN__");
                if is_del_sign {
                    row_has_delete_sign = true;
                }
                if omit_null_fields && !is_del_sign && is_json_null(val) {
                    continue;
                }
                if written_any {
                    writer.write_all(b",")?;
                }
                written_any = true;
                if same_cols {
                    writer.write_all(&pre_keys[idx])?;
                } else {
                    serde_json::to_writer(&mut *writer, col)?;
                    writer.write_all(b":")?;
                }
                write_cell_json_with_modes(&mut *writer, val, binary_mode, decimal_mode)?;
            }
            let will_emit_delete_sign = include_delete_sign && !row_has_delete_sign;
            // Doris NDJSON Stream Load rejects `{}` with DATA_QUALITY_ERROR on DUPLICATE tables
            // where every column in a row is NULL and no __DORIS_DELETE_SIGN__ is appended.
            if !written_any && !will_emit_delete_sign {
                if let Some(first_col) = row.columns.first() {
                    if same_cols {
                        writer.write_all(&pre_keys[0])?;
                    } else {
                        serde_json::to_writer(&mut *writer, first_col)?;
                        writer.write_all(b":")?;
                    }
                    writer.write_all(b"null")?;
                    written_any = true;
                }
            }
            if will_emit_delete_sign {
                if written_any {
                    writer.write_all(b",")?;
                }
                if row.op == DmlOp::Delete {
                    writer.write_all(b"\"__DORIS_DELETE_SIGN__\":1")?;
                } else {
                    writer.write_all(b"\"__DORIS_DELETE_SIGN__\":0")?;
                }
            }
            writer.write_all(b"}\n")?;
        }
        Ok(columns)
    }

    /// Encodes borrowed row views as UTF-8 JSON Lines (NDJSON) with explicit options & modes.
    pub fn encode_json_lines_refs_with_modes(
        rows: &[DorisBatchRowRef<'_>],
        include_delete_sign: bool,
        omit_null_fields: bool,
        binary_mode: BinaryHandlingMode,
        decimal_mode: DecimalHandlingMode,
    ) -> Result<(Vec<u8>, Vec<String>)> {
        if rows.is_empty() {
            return Ok((Vec::new(), Vec::new()));
        }
        let mut buf = Vec::with_capacity(rows.len() * 128);
        let columns = Self::write_json_lines_refs(
            &mut buf,
            rows,
            include_delete_sign,
            omit_null_fields,
            binary_mode,
            decimal_mode,
        )?;
        Ok((buf, columns))
    }

    /// Streams NDJSON from borrowed row views directly into a fast GZIP encoder with explicit options & modes.
    pub fn encode_json_lines_gzip_refs_with_modes(
        rows: &[DorisBatchRowRef<'_>],
        include_delete_sign: bool,
        omit_null_fields: bool,
        binary_mode: BinaryHandlingMode,
        decimal_mode: DecimalHandlingMode,
    ) -> Result<(Vec<u8>, Vec<String>)> {
        if rows.is_empty() {
            return Ok((Vec::new(), Vec::new()));
        }
        let mut gz = GzEncoder::new(Vec::with_capacity(rows.len() * 24), Compression::fast());
        let columns = Self::write_json_lines_refs(
            &mut gz,
            rows,
            include_delete_sign,
            omit_null_fields,
            binary_mode,
            decimal_mode,
        )?;
        let compressed = gz.finish()?;
        Ok((compressed, columns))
    }

    /// Encodes borrowed row views as UTF-8 JSON Lines (NDJSON) with explicit `omit_null_fields`.
    pub fn encode_json_lines_refs_with_options(
        rows: &[DorisBatchRowRef<'_>],
        include_delete_sign: bool,
        omit_null_fields: bool,
    ) -> Result<(Vec<u8>, Vec<String>)> {
        Self::encode_json_lines_refs_with_modes(
            rows,
            include_delete_sign,
            omit_null_fields,
            BinaryHandlingMode::Hex,
            DecimalHandlingMode::String,
        )
    }

    /// Streams NDJSON from borrowed row views directly into a fast GZIP encoder with explicit `omit_null_fields`.
    pub fn encode_json_lines_gzip_refs_with_options(
        rows: &[DorisBatchRowRef<'_>],
        include_delete_sign: bool,
        omit_null_fields: bool,
    ) -> Result<(Vec<u8>, Vec<String>)> {
        Self::encode_json_lines_gzip_refs_with_modes(
            rows,
            include_delete_sign,
            omit_null_fields,
            BinaryHandlingMode::Hex,
            DecimalHandlingMode::String,
        )
    }

    fn write_csv_lines_refs<W: Write>(
        writer: &mut W,
        rows: &[DorisBatchRowRef<'_>],
        include_delete_sign: bool,
        col_sep: &[u8],
        row_delim: &[u8],
        binary_mode: BinaryHandlingMode,
        decimal_mode: DecimalHandlingMode,
    ) -> Result<Vec<String>> {
        if rows.is_empty() {
            return Ok(Vec::new());
        }
        let mut columns: Vec<String> = rows[0].columns.to_vec();
        for row in &rows[1..] {
            if row.columns != rows[0].columns {
                for c in row.columns {
                    if !columns.iter().any(|existing| existing.eq_ignore_ascii_case(c)) {
                        columns.push(c.clone());
                    }
                }
            }
        }
        let append_del_sign = include_delete_sign
            && !columns
                .iter()
                .any(|c| c.eq_ignore_ascii_case("__DORIS_DELETE_SIGN__"));
        if append_del_sign {
            columns.push("__DORIS_DELETE_SIGN__".to_string());
        }

        let first_cols = rows[0].columns;
        let data_col_count = if append_del_sign {
            columns.len() - 1
        } else {
            columns.len()
        };

        for row in rows {
            let same_cols = row.columns.len() == first_cols.len()
                && data_col_count == first_cols.len()
                && row.columns.iter().zip(first_cols.iter()).all(|(a, b)| a == b);

            for (col_idx, col_name) in columns[..data_col_count].iter().enumerate() {
                if col_idx > 0 {
                    writer.write_all(col_sep)?;
                }
                let val_opt = if same_cols {
                    row.values.get(col_idx)
                } else {
                    row.columns
                        .iter()
                        .position(|rc| rc.eq_ignore_ascii_case(col_name))
                        .and_then(|pos| row.values.get(pos))
                };
                match val_opt {
                    Some(v) => write_cell_csv(
                        &mut *writer,
                        v,
                        col_sep,
                        row_delim,
                        binary_mode,
                        decimal_mode,
                    )?,
                    None => writer.write_all(b"\\N")?,
                }
            }
            if append_del_sign {
                if data_col_count > 0 {
                    writer.write_all(col_sep)?;
                }
                if row.op == DmlOp::Delete {
                    writer.write_all(b"1")?;
                } else {
                    writer.write_all(b"0")?;
                }
            }
            writer.write_all(row_delim)?;
        }
        Ok(columns)
    }

    /// Encodes borrowed row views as Doris CSV Stream Load payload.
    pub fn encode_csv_lines_refs_with_modes(
        rows: &[DorisBatchRowRef<'_>],
        include_delete_sign: bool,
        col_sep: &[u8],
        row_delim: &[u8],
        binary_mode: BinaryHandlingMode,
        decimal_mode: DecimalHandlingMode,
    ) -> Result<(Vec<u8>, Vec<String>)> {
        if rows.is_empty() {
            return Ok((Vec::new(), Vec::new()));
        }
        let mut buf = Vec::with_capacity(rows.len() * 96);
        let columns = Self::write_csv_lines_refs(
            &mut buf,
            rows,
            include_delete_sign,
            col_sep,
            row_delim,
            binary_mode,
            decimal_mode,
        )?;
        Ok((buf, columns))
    }

    /// Streams Doris CSV Stream Load payload directly into a fast GZIP encoder.
    pub fn encode_csv_lines_gzip_refs_with_modes(
        rows: &[DorisBatchRowRef<'_>],
        include_delete_sign: bool,
        col_sep: &[u8],
        row_delim: &[u8],
        binary_mode: BinaryHandlingMode,
        decimal_mode: DecimalHandlingMode,
    ) -> Result<(Vec<u8>, Vec<String>)> {
        if rows.is_empty() {
            return Ok((Vec::new(), Vec::new()));
        }
        let mut gz = GzEncoder::new(Vec::with_capacity(rows.len() * 24), Compression::fast());
        let columns = Self::write_csv_lines_refs(
            &mut gz,
            rows,
            include_delete_sign,
            col_sep,
            row_delim,
            binary_mode,
            decimal_mode,
        )?;
        let compressed = gz.finish()?;
        Ok((compressed, columns))
    }

    /// Encodes borrowed row views as UTF-8 JSON Lines (NDJSON) with zero row cloning (explicit `null`).
    pub fn encode_json_lines_refs(
        rows: &[DorisBatchRowRef<'_>],
        include_delete_sign: bool,
    ) -> Result<(Vec<u8>, Vec<String>)> {
        Self::encode_json_lines_refs_with_options(rows, include_delete_sign, false)
    }

    /// Streams NDJSON from borrowed row views directly into a fast GZIP encoder (explicit `null`).
    pub fn encode_json_lines_gzip_refs(
        rows: &[DorisBatchRowRef<'_>],
        include_delete_sign: bool,
    ) -> Result<(Vec<u8>, Vec<String>)> {
        Self::encode_json_lines_gzip_refs_with_options(rows, include_delete_sign, false)
    }

    /// Encodes rows as UTF-8 JSON Lines (NDJSON). For Doris Unique tables in `upsert` mode,
    /// includes `__DORIS_DELETE_SIGN__` (`0` for insert/update, `1` for delete).
    pub fn encode_json_lines(
        rows: &[DorisBatchRow],
        include_delete_sign: bool,
    ) -> Result<(Vec<u8>, Vec<String>)> {
        let refs: Vec<DorisBatchRowRef<'_>> = rows.iter().map(DorisBatchRow::as_ref).collect();
        Self::encode_json_lines_refs(&refs, include_delete_sign)
    }

    /// Streams NDJSON directly into a fast GZIP encoder (avoiding holding an uncompressed copy in RAM).
    pub fn encode_json_lines_gzip(
        rows: &[DorisBatchRow],
        include_delete_sign: bool,
    ) -> Result<(Vec<u8>, Vec<String>)> {
        let refs: Vec<DorisBatchRowRef<'_>> = rows.iter().map(DorisBatchRow::as_ref).collect();
        Self::encode_json_lines_gzip_refs(&refs, include_delete_sign)
    }
}

fn is_json_null(val: &CellValue) -> bool {
    matches!(val, CellValue::Null) || matches!(val, CellValue::Float(f) if !f.is_finite())
}

/// Encodes a top-level column value for Doris Stream Load NDJSON.
///
/// For `CellValue::Json`, scalar variants (`Null`, `Bool`, `String`) must be serialized as JSON
/// text strings (`"null"`, `"true"`, `"false"`, `"\"hello\""`) rather than bare JSON literals:
/// - Bare `null` is parsed by Doris Stream Load as SQL `NULL`, collapsing non-NULL JSON `null`
///   into SQL `NULL` (diverging from source MySQL/WeData on both `STRING` and native `JSON` cols).
/// - Bare `true`/`false` is coerced by Doris Stream Load into `'1'`/`'0'` (int).
/// - Bare `"hello"` strips quotes on `STRING` cols and fails JSON parsing (`NULL`) on `JSON` cols.
///
/// `Object`, `Array`, and `Number` preserve identical semantics in compact raw JSON across Doris
/// `STRING`, `JSON`, and `VARIANT` columns while avoiding double-escaping large documents.
#[cfg(test)]
pub(super) fn write_cell_json<W: Write>(writer: &mut W, val: &CellValue) -> Result<()> {
    write_cell_json_with_modes(
        writer,
        val,
        BinaryHandlingMode::Hex,
        DecimalHandlingMode::String,
    )
}

pub(super) fn write_cell_json_with_modes<W: Write>(
    writer: &mut W,
    val: &CellValue,
    binary_mode: BinaryHandlingMode,
    decimal_mode: DecimalHandlingMode,
) -> Result<()> {
    write_cell_json_inner(writer, val, true, binary_mode, decimal_mode)
}

fn write_cell_json_inner<W: Write>(
    writer: &mut W,
    val: &CellValue,
    top_level: bool,
    binary_mode: BinaryHandlingMode,
    decimal_mode: DecimalHandlingMode,
) -> Result<()> {
    match val {
        CellValue::Null => writer.write_all(b"null")?,
        CellValue::Bool(true) => writer.write_all(b"true")?,
        CellValue::Bool(false) => writer.write_all(b"false")?,
        CellValue::Int(i) => write!(writer, "{}", i)?,
        CellValue::UInt(u) => write!(writer, "{}", u)?,
        CellValue::Float(f) => {
            if f.is_finite() {
                serde_json::to_writer(&mut *writer, f)?;
            } else {
                writer.write_all(b"null")?;
            }
        }
        CellValue::Decimal(s) => match decimal_mode {
            DecimalHandlingMode::Double => {
                if let Ok(f) = s.trim().parse::<f64>() {
                    if f.is_finite() {
                        serde_json::to_writer(&mut *writer, &f)?;
                    } else {
                        serde_json::to_writer(&mut *writer, s)?;
                    }
                } else {
                    serde_json::to_writer(&mut *writer, s)?;
                }
            }
            DecimalHandlingMode::String => serde_json::to_writer(&mut *writer, s)?,
        },
        CellValue::String(s) => serde_json::to_writer(&mut *writer, s)?,
        CellValue::Bytes(bytes) => match binary_mode {
            BinaryHandlingMode::Hex => {
                let hex_str = hex::encode(bytes);
                serde_json::to_writer(&mut *writer, &hex_str)?;
            }
            BinaryHandlingMode::Base64 => {
                let b64 = BASE64.encode(bytes);
                serde_json::to_writer(&mut *writer, &b64)?;
            }
            BinaryHandlingMode::Bytes => {
                let lossy = String::from_utf8_lossy(bytes);
                serde_json::to_writer(&mut *writer, lossy.as_ref())?;
            }
        },
        CellValue::Json(v) => {
            if top_level {
                match v {
                    serde_json::Value::Null => writer.write_all(b"\"null\"")?,
                    serde_json::Value::Bool(true) => writer.write_all(b"\"true\"")?,
                    serde_json::Value::Bool(false) => writer.write_all(b"\"false\"")?,
                    serde_json::Value::String(_) => {
                        let json_text = serde_json::to_string(v)?;
                        serde_json::to_writer(&mut *writer, &json_text)?;
                    }
                    serde_json::Value::Number(_)
                    | serde_json::Value::Array(_)
                    | serde_json::Value::Object(_) => serde_json::to_writer(&mut *writer, v)?,
                }
            } else {
                serde_json::to_writer(&mut *writer, v)?;
            }
        }
        CellValue::Array(items) => {
            writer.write_all(b"[")?;
            for (idx, item) in items.iter().enumerate() {
                if idx > 0 {
                    writer.write_all(b",")?;
                }
                write_cell_json_inner(writer, item, false, binary_mode, decimal_mode)?;
            }
            writer.write_all(b"]")?;
        }
        CellValue::Map(entries) => {
            writer.write_all(b"{")?;
            for (idx, (k, v)) in entries.iter().enumerate() {
                if idx > 0 {
                    writer.write_all(b",")?;
                }
                serde_json::to_writer(&mut *writer, k)?;
                writer.write_all(b":")?;
                write_cell_json_inner(writer, v, false, binary_mode, decimal_mode)?;
            }
            writer.write_all(b"}")?;
        }
    }
    Ok(())
}

/// Unescapes Doris Stream Load delimiter notation (`\x01`, `\x02`, `\t`, `\n`, `\r`, `\\`) into raw bytes.
pub(crate) fn unescape_doris_delimiter(raw: &str) -> Vec<u8> {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'\\' && i + 1 < bytes.len() {
            match bytes[i + 1] {
                b'x' | b'X' if i + 3 < bytes.len() => {
                    if let (Some(hi), Some(lo)) = (
                        (bytes[i + 2] as char).to_digit(16),
                        (bytes[i + 3] as char).to_digit(16),
                    ) {
                        out.push(((hi << 4) | lo) as u8);
                        i += 4;
                        continue;
                    }
                }
                b't' => {
                    out.push(b'\t');
                    i += 2;
                    continue;
                }
                b'n' => {
                    out.push(b'\n');
                    i += 2;
                    continue;
                }
                b'r' => {
                    out.push(b'\r');
                    i += 2;
                    continue;
                }
                b'\\' => {
                    out.push(b'\\');
                    i += 2;
                    continue;
                }
                _ => {}
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    out
}

/// Formats a Doris CSV delimiter string safely for HTTP headers (`column_separator` / `line_delimiter`)
/// without trimming whitespace delimiters (`"\t"`, `" "`, `"\n"`), hex-escaping raw control bytes
/// (`\t` -> `\x09`, `\n` -> `\x0a`, `\r` -> `\x0d`, etc.) while keeping existing escape sequences intact.
pub(crate) fn format_doris_delimiter_header(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for ch in raw.chars() {
        let code = ch as u32;
        if code < 0x20 || code == 0x7F {
            out.push_str(&format!("\\x{:02x}", code));
        } else {
            out.push(ch);
        }
    }
    out
}

/// Writes a non-NULL CSV field using Doris Stream Load `enclose = '"'` and `escape = '\\'` rules.
/// Fields containing quotes, backslashes (including literal `\N`), CR/LF, or the active column/row
/// delimiters are enclosed in `"..."` with `\` and `"` backslash-escaped, preserving data losslessly
/// while keeping SQL NULLs (`CellValue::Null`) as unquoted `\N`.
fn write_csv_field_bytes<W: Write>(
    writer: &mut W,
    data: &[u8],
    col_sep: &[u8],
    row_delim: &[u8],
) -> Result<()> {
    if data.is_empty() {
        return Ok(());
    }
    let needs_enclose = data
        .iter()
        .any(|&b| matches!(b, b'"' | b'\\' | b'\r' | b'\n'))
        || (!col_sep.is_empty() && data.windows(col_sep.len()).any(|w| w == col_sep))
        || (!row_delim.is_empty() && data.windows(row_delim.len()).any(|w| w == row_delim));
    if !needs_enclose {
        writer.write_all(data)?;
        return Ok(());
    }
    writer.write_all(b"\"")?;
    for &b in data {
        if b == b'"' || b == b'\\' {
            writer.write_all(b"\\")?;
        }
        writer.write_all(&[b])?;
    }
    writer.write_all(b"\"")?;
    Ok(())
}

fn write_cell_csv<W: Write>(
    writer: &mut W,
    val: &CellValue,
    col_sep: &[u8],
    row_delim: &[u8],
    binary_mode: BinaryHandlingMode,
    decimal_mode: DecimalHandlingMode,
) -> Result<()> {
    match val {
        CellValue::Null => writer.write_all(b"\\N")?,
        CellValue::Bool(true) => writer.write_all(b"true")?,
        CellValue::Bool(false) => writer.write_all(b"false")?,
        CellValue::Int(i) => write!(writer, "{}", i)?,
        CellValue::UInt(u) => write!(writer, "{}", u)?,
        CellValue::Float(f) => {
            if f.is_finite() {
                write!(writer, "{}", f)?;
            } else {
                writer.write_all(b"\\N")?;
            }
        }
        CellValue::Decimal(s) => match decimal_mode {
            DecimalHandlingMode::Double => {
                if let Ok(f) = s.trim().parse::<f64>() {
                    if f.is_finite() {
                        write!(writer, "{}", f)?;
                    } else {
                        write_csv_field_bytes(writer, s.as_bytes(), col_sep, row_delim)?;
                    }
                } else {
                    write_csv_field_bytes(writer, s.as_bytes(), col_sep, row_delim)?;
                }
            }
            DecimalHandlingMode::String => {
                write_csv_field_bytes(writer, s.as_bytes(), col_sep, row_delim)?;
            }
        },
        CellValue::String(s) => {
            write_csv_field_bytes(writer, s.as_bytes(), col_sep, row_delim)?;
        }
        CellValue::Bytes(bytes) => match binary_mode {
            BinaryHandlingMode::Hex => {
                let hex_str = hex::encode(bytes);
                write_csv_field_bytes(writer, hex_str.as_bytes(), col_sep, row_delim)?;
            }
            BinaryHandlingMode::Base64 => {
                let b64 = BASE64.encode(bytes);
                write_csv_field_bytes(writer, b64.as_bytes(), col_sep, row_delim)?;
            }
            BinaryHandlingMode::Bytes => {
                let lossy = String::from_utf8_lossy(bytes);
                write_csv_field_bytes(writer, lossy.as_bytes(), col_sep, row_delim)?;
            }
        },
        CellValue::Json(v) => {
            let s = serde_json::to_string(v)?;
            write_csv_field_bytes(writer, s.as_bytes(), col_sep, row_delim)?;
        }
        CellValue::Array(_) | CellValue::Map(_) => {
            let mut tmp = Vec::new();
            write_cell_json_inner(&mut tmp, val, false, binary_mode, decimal_mode)?;
            write_csv_field_bytes(writer, &tmp, col_sep, row_delim)?;
        }
    }
    Ok(())
}
