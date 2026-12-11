use chrono::{DateTime, NaiveDateTime, Utc};
use serde_json::Value as JsonValue;
use std::borrow::Cow;
use std::cmp::Ordering;
use rustcdc_protocol::CellValue;
use rustcdc_schema::{ColumnSchema, TableSchema};

pub fn escape_pg_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

fn pg_scalar_cast_type(name: &str) -> Option<&'static str> {
    match name.trim().to_ascii_lowercase().as_str() {
        "boolean" | "bool" => Some("boolean"),
        "smallint" | "int2" | "smallserial" => Some("int2"),
        "integer" | "int" | "int4" | "serial" => Some("int4"),
        "bigint" | "int8" | "bigserial" => Some("int8"),
        "real" | "float4" => Some("float4"),
        "double precision" | "float8" | "double" => Some("float8"),
        "numeric" | "decimal" => Some("numeric"),
        "money" => Some("money"),
        "uuid" => Some("uuid"),
        "date" => Some("date"),
        "time" | "time without time zone" => Some("time"),
        "time with time zone" | "timetz" => Some("timetz"),
        "timestamp" | "timestamp without time zone" => Some("timestamp"),
        "timestamp with time zone" | "timestamptz" => Some("timestamptz"),
        "interval" => Some("interval"),
        "json" => Some("json"),
        "jsonb" => Some("jsonb"),
        "xml" => Some("xml"),
        "bit" => Some("bit"),
        "bit varying" | "varbit" => Some("varbit"),
        "bytea" => Some("bytea"),
        "inet" => Some("inet"),
        "cidr" => Some("cidr"),
        "macaddr" => Some("macaddr"),
        "macaddr8" => Some("macaddr8"),
        "oid" => Some("oid"),
        "tid" => Some("tid"),
        "int4range" => Some("int4range"),
        "int8range" => Some("int8range"),
        "numrange" => Some("numrange"),
        "tsrange" => Some("tsrange"),
        "tstzrange" => Some("tstzrange"),
        "daterange" => Some("daterange"),
        "point" => Some("point"),
        "line" => Some("line"),
        "lseg" => Some("lseg"),
        "box" => Some("box"),
        "path" => Some("path"),
        "polygon" => Some("polygon"),
        "circle" => Some("circle"),
        "geography" => Some("geography"),
        "geometry" => Some("geometry"),
        "tsvector" => Some("tsvector"),
        "tsquery" => Some("tsquery"),
        "text" | "character varying" | "varchar" | "character" | "char" | "bpchar" | "citext"
        | "name" => Some("text"),
        _ => None,
    }
}

/// Validates a strictly double-quoted schema-qualified PostgreSQL type name (`"schema"."type"` or `"schema"."type"[]`).
pub(crate) fn parse_pg_qualified_udt(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    let (body, is_array) = match trimmed.strip_suffix("[]") {
        Some(b) => (b, true),
        None => (trimmed, false),
    };
    let bytes = body.as_bytes();
    if bytes.len() < 5 || bytes[0] != b'"' {
        return None;
    }
    let mut i = 1usize;
    let mut saw_first = false;
    while i < bytes.len() {
        if bytes[i] == b'"' {
            if i + 1 < bytes.len() && bytes[i + 1] == b'"' {
                i += 2;
                continue;
            }
            saw_first = i > 1;
            i += 1;
            break;
        }
        i += 1;
    }
    if !saw_first || i + 2 >= bytes.len() || bytes[i] != b'.' || bytes[i + 1] != b'"' {
        return None;
    }
    i += 2;
    let second_start = i;
    while i < bytes.len() {
        if bytes[i] == b'"' {
            if i + 1 < bytes.len() && bytes[i + 1] == b'"' {
                i += 2;
                continue;
            }
            if i == second_start || i + 1 != bytes.len() {
                return None;
            }
            return Some(if is_array {
                format!("{}[]", body)
            } else {
                body.to_string()
            });
        }
        i += 1;
    }
    None
}

pub(crate) fn format_pg_raw_column_type(
    data_type: &str,
    udt_schema: &str,
    udt_name: &str,
    domain_schema: Option<&str>,
    domain_name: Option<&str>,
) -> String {
    if let Some(dname) = domain_name.map(str::trim).filter(|s| !s.is_empty()) {
        let dschema = domain_schema
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("public");
        return format!("{}.{}", escape_pg_ident(dschema), escape_pg_ident(dname));
    }
    if data_type.eq_ignore_ascii_case("USER-DEFINED")
        && !udt_schema.trim().is_empty()
        && !udt_name.trim().is_empty()
    {
        return format!(
            "{}.{}",
            escape_pg_ident(udt_schema.trim()),
            escape_pg_ident(udt_name.trim())
        );
    }
    if data_type.eq_ignore_ascii_case("ARRAY") && !udt_schema.trim().is_empty() {
        if let Some(elem) = udt_name.trim().strip_prefix('_') {
            if !elem.is_empty() && pg_scalar_cast_type(elem).is_none() {
                return format!(
                    "{}.{}[]",
                    escape_pg_ident(udt_schema.trim()),
                    escape_pg_ident(elem)
                );
            }
        }
    }
    data_type.to_string()
}

/// Maps a PostgreSQL `ColumnSchema` to a safe SQL cast type name (e.g. `int4`, `numeric`, `interval`, `int4[]`, `"public"."status_enum"`).
pub fn pg_safe_cast_type(col: &ColumnSchema) -> Option<Cow<'static, str>> {
    // Preserve exact-case schema-qualified ENUM / DOMAIN / custom array type names from introspection.
    if let Some(qualified) = parse_pg_qualified_udt(&col.raw_column_type) {
        return Some(Cow::Owned(qualified));
    }

    let dt = col.data_type.trim().to_ascii_lowercase();
    let raw = col.raw_column_type.trim().to_ascii_lowercase();

    // Array types: PostgreSQL udt_name starts with `_` (e.g. `_int4`, `_text`, `_uuid`, `_my_enum`) or `[]` suffix.
    // `_bit` / `bit[]` maps to `varbit[]` so PostgreSQL never silently truncates elements to `bit(1)[]`.
    if let Some(elem_orig) = col.data_type.trim().strip_prefix('_') {
        if elem_orig.eq_ignore_ascii_case("bit") {
            return Some(Cow::Borrowed("varbit[]"));
        }
        if let Some(scalar) = pg_scalar_cast_type(elem_orig) {
            return Some(Cow::Owned(format!("{}[]", scalar)));
        }
        if !elem_orig.is_empty() {
            return Some(Cow::Owned(format!("{}[]", escape_pg_ident(elem_orig))));
        }
        return None;
    }
    if let Some(elem) = dt.strip_suffix("[]") {
        if elem == "bit" {
            return Some(Cow::Borrowed("varbit[]"));
        }
        if let Some(scalar) = pg_scalar_cast_type(elem) {
            return Some(Cow::Owned(format!("{}[]", scalar)));
        }
        return None;
    }
    if let Some(elem) = raw.strip_suffix("[]") {
        if elem == "bit" {
            return Some(Cow::Borrowed("varbit[]"));
        }
        if let Some(scalar) = pg_scalar_cast_type(elem) {
            return Some(Cow::Owned(format!("{}[]", scalar)));
        }
        return None;
    }
    if dt == "array" || raw == "array" {
        return None;
    }

    // Fixed-length bit(n): casting to bare `bit` truncates to bit(1) in PostgreSQL; use bit(n) or varbit.
    if dt == "bit" || raw == "bit" || raw.starts_with("bit(") {
        if let Some(len) = col.char_max_len.filter(|&n| n > 0) {
            return Some(Cow::Owned(format!("bit({})", len)));
        }
        return Some(Cow::Borrowed("varbit"));
    }

    if let Some(scalar) = pg_scalar_cast_type(&dt) {
        return Some(Cow::Borrowed(scalar));
    }
    if let Some(scalar) = pg_scalar_cast_type(&raw) {
        return Some(Cow::Borrowed(scalar));
    }

    // Parameterized raw SQL types (strictly avoid prefix collisions like `interval` vs `int`)
    if raw == "interval" || raw.starts_with("interval ") {
        return Some(Cow::Borrowed("interval"));
    }
    if raw.starts_with("numeric") || raw.starts_with("decimal") {
        return Some(Cow::Borrowed("numeric"));
    }
    if raw.starts_with("bit varying") || raw.starts_with("varbit") {
        return Some(Cow::Borrowed("varbit"));
    }
    if raw.starts_with("timestamp") {
        return if raw.contains("with time zone") {
            Some(Cow::Borrowed("timestamptz"))
        } else {
            Some(Cow::Borrowed("timestamp"))
        };
    }
    if raw.starts_with("time") {
        return if raw.contains("with time zone") {
            Some(Cow::Borrowed("timetz"))
        } else {
            Some(Cow::Borrowed("time"))
        };
    }
    if raw.starts_with("character varying")
        || raw.starts_with("varchar")
        || raw.starts_with("character")
        || raw.starts_with("char(")
        || raw.starts_with("bpchar")
    {
        return Some(Cow::Borrowed("text"));
    }
    if raw == "user-defined" && !col.data_type.trim().is_empty() {
        return Some(Cow::Owned(escape_pg_ident(col.data_type.trim())));
    }
    None
}

/// Returns true if a PostgreSQL column should be projected via `col::text AS col` on SELECT
/// so binary protocol decoding never fails on ARRAY / INTERVAL / TIMETZ / MONEY / INET / BIT / ENUM / DOMAIN / geometry / range types.
pub fn pg_needs_text_projection(col: &ColumnSchema) -> bool {
    if parse_pg_qualified_udt(&col.raw_column_type).is_some() {
        return true;
    }
    let dt = col.data_type.trim().to_ascii_lowercase();
    let raw = col.raw_column_type.trim().to_ascii_lowercase();
    if dt.starts_with('_') || dt.ends_with("[]") || raw == "array" || raw.ends_with("[]") {
        return true;
    }
    !matches!(
        dt.as_str(),
        "bool"
            | "boolean"
            | "int2"
            | "smallint"
            | "int4"
            | "integer"
            | "int"
            | "int8"
            | "bigint"
            | "oid"
            | "float4"
            | "real"
            | "float8"
            | "double precision"
            | "numeric"
            | "decimal"
            | "uuid"
            | "json"
            | "jsonb"
            | "date"
            | "time"
            | "time without time zone"
            | "timestamp"
            | "timestamp without time zone"
            | "timestamptz"
            | "timestamp with time zone"
            | "bytea"
            | "text"
            | "varchar"
            | "character varying"
            | "bpchar"
            | "character"
            | "char"
            | "name"
    )
}

/// Builds a SELECT projection list, automatically projecting columns that lack direct binary decoders as `col::text AS col`.
pub fn build_pg_select_list(columns: &[String], schema: Option<&TableSchema>) -> String {
    let col_names: Vec<String> = if !columns.is_empty() {
        columns.to_vec()
    } else if let Some(ts) = schema {
        ts.columns.iter().map(|c| c.name.clone()).collect()
    } else {
        return "*".to_string();
    };
    col_names
        .iter()
        .map(|name| {
            let ident = escape_pg_ident(name);
            let needs_text = schema
                .and_then(|ts| ts.column(name))
                .is_some_and(pg_needs_text_projection);
            if needs_text {
                format!("{0}::text AS {0}", ident)
            } else {
                ident
            }
        })
        .collect::<Vec<_>>()
        .join(", ")
}

pub(crate) fn pg_param_placeholder(idx: usize, cast: Option<&str>) -> String {
    match cast {
        Some("text") | None => format!("${}", idx),
        Some("bytea") => format!("decode(${}::text, 'hex')", idx),
        // PostGIS `::geometry` / `::geography` casts accept both Hex-EWKB and EWKT natively.
        Some("geography") => format!("${}::text::geography", idx),
        Some("geometry") => format!("${}::text::geometry", idx),
        Some(ty) => format!("${}::text::{}", idx, ty),
    }
}

/// Returns true if `cast` is a PostgreSQL built-in range type (`int4range`, `tsrange`, etc.).
pub fn is_pg_range_cast(cast: Option<&str>) -> bool {
    matches!(
        cast,
        Some("int4range" | "int8range" | "numrange" | "tsrange" | "tstzrange" | "daterange")
    )
}

/// Validates a non-null PostgreSQL range literal (must be `"empty"` or start with `[`/`(` and end with `]`/`)`).
pub fn validate_pg_range_literal(cast: &str, raw: &str) -> Result<(), String> {
    let trimmed = raw.trim();
    if trimmed.eq_ignore_ascii_case("empty") {
        return Ok(());
    }
    if trimmed.len() >= 3
        && (trimmed.starts_with('[') || trimmed.starts_with('('))
        && (trimmed.ends_with(']') || trimmed.ends_with(')'))
        && trimmed.contains(',')
    {
        return Ok(());
    }
    Err(format!(
        "UNSUPPORTED_PG_RANGE_LITERAL: 列类型 '{}' 收到非法 range 字面量 '{}'（需形如 '[1,10)' 或 'empty'）",
        cast, trimmed
    ))
}

fn bytes_to_hex(bytes: &[u8]) -> String {
    let mut hex = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        hex.push_str(&format!("{:02x}", byte));
    }
    hex
}

fn push_pg_array_quoted(out: &mut String, s: &str) {
    out.push('"');
    for ch in s.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            c => out.push(c),
        }
    }
    out.push('"');
}

/// Formats a `CellValue` slice as a valid PostgreSQL array literal (`{elem1,elem2,...}`).
/// Properly escapes `\` and `"` inside quoted elements and emits unquoted `NULL` for null items.
pub fn format_pg_array_literal(items: &[CellValue]) -> String {
    let mut out = String::from("{");
    for (i, item) in items.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        match item {
            CellValue::Null => out.push_str("NULL"),
            CellValue::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
            CellValue::Int(n) => out.push_str(&n.to_string()),
            CellValue::UInt(n) => out.push_str(&n.to_string()),
            CellValue::Float(f) if f.is_finite() => out.push_str(&f.to_string()),
            CellValue::Float(f) => push_pg_array_quoted(&mut out, &f.to_string()),
            CellValue::Decimal(d) => push_pg_array_quoted(&mut out, d),
            CellValue::String(s) => push_pg_array_quoted(&mut out, s),
            CellValue::Bytes(b) => push_pg_array_quoted(&mut out, &format!("\\x{}", bytes_to_hex(b))),
            CellValue::Array(nested) => out.push_str(&format_pg_array_literal(nested)),
            CellValue::Json(JsonValue::Array(nested)) => {
                out.push_str(&format_pg_json_array_literal(nested))
            }
            CellValue::Json(j) => push_pg_array_quoted(&mut out, &j.to_string()),
            CellValue::Map(_) => {
                push_pg_array_quoted(&mut out, &item.to_json_value().to_string())
            }
        }
    }
    out.push('}');
    out
}

/// Formats a `serde_json::Value` array slice as a valid PostgreSQL array literal (`{elem1,elem2,...}`).
pub fn format_pg_json_array_literal(items: &[JsonValue]) -> String {
    let mut out = String::from("{");
    for (i, item) in items.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        match item {
            JsonValue::Null => out.push_str("NULL"),
            JsonValue::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
            JsonValue::Number(n) => out.push_str(&n.to_string()),
            JsonValue::String(s) => push_pg_array_quoted(&mut out, s),
            JsonValue::Array(nested) => out.push_str(&format_pg_json_array_literal(nested)),
            JsonValue::Object(_) => push_pg_array_quoted(&mut out, &item.to_string()),
        }
    }
    out.push('}');
    out
}

/// Converts a `CellValue` into a consistent text parameter value for `pg_param_placeholder`.
pub fn cell_to_pg_param(val: &CellValue, cast: Option<&str>) -> Option<String> {
    if val.is_null() {
        return None;
    }
    if cast.is_some_and(|c| c.ends_with("[]")) {
        match val {
            CellValue::Array(items) => return Some(format_pg_array_literal(items)),
            CellValue::Json(JsonValue::Array(items)) => {
                return Some(format_pg_json_array_literal(items));
            }
            CellValue::String(s) => {
                let trimmed = s.trim();
                if trimmed.starts_with('[') && trimmed.ends_with(']') {
                    if let Ok(JsonValue::Array(items)) = serde_json::from_str::<JsonValue>(trimmed)
                    {
                        return Some(format_pg_json_array_literal(&items));
                    }
                }
            }
            _ => {}
        }
    }
    if cast == Some("bytea") {
        return match val {
            CellValue::Null => None,
            CellValue::Bytes(b) => Some(bytes_to_hex(b)),
            CellValue::String(s) => {
                // Only treat explicit `\x` / `\X` prefixed strings as hex literals;
                // plain strings (including even-length hex-like digits such as "2026") are encoded as raw UTF-8 bytes.
                if let Some(hex_body) = s.strip_prefix("\\x").or_else(|| s.strip_prefix("\\X")) {
                    if hex_body.len().is_multiple_of(2)
                        && hex_body.bytes().all(|b| b.is_ascii_hexdigit())
                    {
                        return Some(hex_body.to_string());
                    }
                }
                Some(bytes_to_hex(s.as_bytes()))
            }
            other => other.to_display_string().map(|s| bytes_to_hex(s.as_bytes())),
        };
    }
    if matches!(cast, Some("boolean" | "json" | "jsonb")) {
        if let CellValue::Bool(b) = val {
            return Some(if *b {
                "true".to_string()
            } else {
                "false".to_string()
            });
        }
    }
    match val {
        // Non-`bytea` casts (e.g. DOMAIN over bytea cast via `$n::text::"schema"."domain"`) rely on
        // PostgreSQL's hex bytea text parser, which requires the leading `\x` prefix.
        CellValue::Bytes(b) => Some(format!("\\x{}", bytes_to_hex(b))),
        _ => val.to_display_string(),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum PgTimestampOrder {
    NegInfinity,
    Finite(DateTime<Utc>),
    PosInfinity,
}

/// Normalizes PostgreSQL `timestamptz::text` short timezone offsets (e.g. `+00`, `+08`, `-05`,
/// `+0530`) and space separator into strict RFC3339 format so `chrono` and `split_timestamp_range`
/// preserve exact offsets reliably.
pub(crate) fn normalize_pg_timestamptz_offset(raw: &str) -> String {
    let s = raw.trim();
    if s.eq_ignore_ascii_case("infinity") || s.eq_ignore_ascii_case("-infinity") {
        return s.to_ascii_lowercase();
    }
    let mut normalized = s.replacen(' ', "T", 1);
    if let Some(sign_pos) = normalized.rfind(['+', '-']) {
        if sign_pos >= 10 {
            let tz_part = &normalized[sign_pos + 1..];
            if tz_part.len() == 2 && tz_part.bytes().all(|b| b.is_ascii_digit()) {
                normalized.push_str(":00");
            } else if tz_part.len() == 4 && tz_part.bytes().all(|b| b.is_ascii_digit()) {
                normalized.insert(sign_pos + 3, ':');
            }
        }
    }
    normalized
}

pub(crate) fn parse_pg_timestamp_comparable(raw: &str) -> Option<PgTimestampOrder> {
    let s = raw.trim();
    if s.eq_ignore_ascii_case("infinity") {
        return Some(PgTimestampOrder::PosInfinity);
    }
    if s.eq_ignore_ascii_case("-infinity") {
        return Some(PgTimestampOrder::NegInfinity);
    }
    if let Ok(dt) = DateTime::parse_from_rfc3339(s) {
        return Some(PgTimestampOrder::Finite(dt.with_timezone(&Utc)));
    }
    // PostgreSQL `timestamptz::text` commonly emits `2026-12-06 00:00:00.123456+00` or `+08` (short TZ offset)
    let normalized = normalize_pg_timestamptz_offset(s);
    if let Ok(dt) = DateTime::parse_from_rfc3339(&normalized) {
        return Some(PgTimestampOrder::Finite(dt.with_timezone(&Utc)));
    }
    for fmt in [
        "%Y-%m-%d %H:%M:%S%.f",
        "%Y-%m-%dT%H:%M:%S%.f",
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%dT%H:%M:%S",
    ] {
        if let Ok(ndt) = NaiveDateTime::parse_from_str(s, fmt) {
            return Some(PgTimestampOrder::Finite(
                DateTime::<Utc>::from_naive_utc_and_offset(ndt, Utc),
            ));
        }
    }
    None
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum ParsedPgDecimal {
    NegInfinity,
    Finite {
        neg: bool,
        /// Position of most significant non-zero digit relative to decimal point (e.g. 1 => 1, 10 => 2, 0.1 => 0).
        mag: i64,
        /// Significant ASCII digits with no leading or trailing '0'.
        sig: String,
    },
    Zero,
    PosInfinity,
    NaN,
}

fn parse_pg_decimal_exact(raw: &str) -> Option<ParsedPgDecimal> {
    let s = raw.trim();
    if s.is_empty() {
        return None;
    }
    if s.eq_ignore_ascii_case("nan") {
        return Some(ParsedPgDecimal::NaN);
    }
    if s.eq_ignore_ascii_case("infinity") || s.eq_ignore_ascii_case("+infinity") {
        return Some(ParsedPgDecimal::PosInfinity);
    }
    if s.eq_ignore_ascii_case("-infinity") {
        return Some(ParsedPgDecimal::NegInfinity);
    }
    let (neg, rest) = if let Some(r) = s.strip_prefix('-') {
        (true, r)
    } else if let Some(r) = s.strip_prefix('+') {
        (false, r)
    } else {
        (false, s)
    };
    let (mantissa, exp) = match rest.find(['e', 'E']) {
        Some(pos) => {
            let exp_val = rest[pos + 1..].parse::<i64>().ok()?;
            (&rest[..pos], exp_val)
        }
        None => (rest, 0i64),
    };
    let (int_part, frac_part) = match mantissa.split_once('.') {
        Some((i, f)) => {
            if f.contains('.') {
                return None;
            }
            (i, f)
        }
        None => (mantissa, ""),
    };
    if int_part.is_empty() && frac_part.is_empty() {
        return None;
    }
    if !int_part.bytes().all(|b| b.is_ascii_digit())
        || !frac_part.bytes().all(|b| b.is_ascii_digit())
    {
        return None;
    }
    let mut digits = String::with_capacity(int_part.len() + frac_part.len());
    digits.push_str(int_part);
    digits.push_str(frac_part);
    let Some(first_nz) = digits.bytes().position(|b| b != b'0') else {
        return Some(ParsedPgDecimal::Zero);
    };
    let last_nz = digits.bytes().rposition(|b| b != b'0').unwrap();
    let mag = (int_part.len() as i64)
        .checked_sub(first_nz as i64)?
        .checked_add(exp)?;
    let sig = digits[first_nz..=last_nz].to_string();
    Some(ParsedPgDecimal::Finite { neg, mag, sig })
}

fn compare_pg_decimal_str(a: &str, b: &str) -> Option<Ordering> {
    let pa = parse_pg_decimal_exact(a)?;
    let pb = parse_pg_decimal_exact(b)?;
    fn rank(d: &ParsedPgDecimal) -> u8 {
        match d {
            ParsedPgDecimal::NegInfinity => 0,
            ParsedPgDecimal::Finite { neg: true, .. } => 1,
            ParsedPgDecimal::Zero => 2,
            ParsedPgDecimal::Finite { neg: false, .. } => 3,
            ParsedPgDecimal::PosInfinity => 4,
            ParsedPgDecimal::NaN => 5,
        }
    }
    let ra = rank(&pa);
    let rb = rank(&pb);
    if ra != rb {
        return Some(ra.cmp(&rb));
    }
    match (&pa, &pb) {
        (
            ParsedPgDecimal::Finite {
                neg: neg_a,
                mag: mag_a,
                sig: sig_a,
            },
            ParsedPgDecimal::Finite {
                mag: mag_b,
                sig: sig_b,
                ..
            },
        ) => {
            let pos_ord = mag_a.cmp(mag_b).then_with(|| sig_a.cmp(sig_b));
            Some(if *neg_a { pos_ord.reverse() } else { pos_ord })
        }
        _ => Some(Ordering::Equal),
    }
}

pub(crate) fn canonicalize_pg_decimal_str(raw: &str) -> Option<String> {
    match parse_pg_decimal_exact(raw)? {
        ParsedPgDecimal::NegInfinity => Some("-infinity".to_string()),
        ParsedPgDecimal::PosInfinity => Some("infinity".to_string()),
        ParsedPgDecimal::NaN => Some("nan".to_string()),
        ParsedPgDecimal::Zero => Some("0".to_string()),
        ParsedPgDecimal::Finite { neg, mag, sig } => Some(format!(
            "{}0.{}e{}",
            if neg { "-" } else { "" },
            sig,
            mag
        )),
    }
}

pub(crate) fn compare_pg_typed_value(a: &str, b: &str, cast: &str) -> Ordering {
    match cast {
        "int2" | "int4" | "int8" => match (a.trim().parse::<i128>(), b.trim().parse::<i128>()) {
            (Ok(x), Ok(y)) => x.cmp(&y),
            _ => a.cmp(b),
        },
        "oid" => match (a.trim().parse::<u128>(), b.trim().parse::<u128>()) {
            (Ok(x), Ok(y)) => x.cmp(&y),
            _ => a.cmp(b),
        },
        "numeric" | "decimal" => compare_pg_decimal_str(a, b).unwrap_or_else(|| a.cmp(b)),
        "float4" | "float8" => match (a.trim().parse::<f64>(), b.trim().parse::<f64>()) {
            (Ok(x), Ok(y)) => x.total_cmp(&y),
            _ => a.cmp(b),
        },
        "timestamp" | "timestamptz" => {
            match (
                parse_pg_timestamp_comparable(a),
                parse_pg_timestamp_comparable(b),
            ) {
                (Some(x), Some(y)) => x.cmp(&y),
                _ => a.cmp(b),
            }
        }
        _ => a.cmp(b),
    }
}
