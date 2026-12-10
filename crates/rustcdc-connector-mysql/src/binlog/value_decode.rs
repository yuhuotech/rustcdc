use super::jsonb_decode::jsonb_to_serde_value;
use crate::client::{adjust_two_digit_year_i64, mysql_value_to_cell_with_opts};
use anyhow::{anyhow, Result};
use chrono::{DateTime, FixedOffset, Utc};
use chrono_tz::Tz;
use mysql_async::binlog::value::BinlogValue;
use mysql_async::Value;
use rustcdc_protocol::CellValue;
use rustcdc_schema::ColumnSchema;

/// Parses MySQL `enum('a','b''c')` or `set('x','y')` member literals accurately.
/// MySQL `COLUMN_TYPE` escapes embedded single quotes strictly by doubling (`''`); backslashes
/// are literal characters and must NOT escape the closing quote.
pub(super) fn parse_enum_set_members(raw_column_type: &str) -> Vec<String> {
    let Some(open) = raw_column_type.find('(') else {
        return Vec::new();
    };
    let Some(close) = raw_column_type.rfind(')') else {
        return Vec::new();
    };
    if open + 1 >= close {
        return Vec::new();
    }
    let inner = &raw_column_type[open + 1..close];
    let mut members = Vec::new();
    let mut chars = inner.chars().peekable();
    while let Some(c) = chars.next() {
        if c != '\'' {
            continue;
        }
        let mut item = String::new();
        while let Some(ch) = chars.next() {
            if ch == '\'' {
                if chars.peek() == Some(&'\'') {
                    chars.next();
                    item.push('\'');
                } else {
                    break;
                }
            } else {
                item.push(ch);
            }
        }
        members.push(item);
    }
    members
}

pub(super) fn format_unix_timestamp_in_tz(secs: i64, micros: u32, precision: u8, tz_str: &str) -> String {
    if secs == 0 && micros == 0 {
        return "1970-01-01 00:00:00".to_string();
    }
    let micros = micros.min(999_999);
    let nanos = micros * 1_000;
    let Some(utc_dt) = DateTime::<Utc>::from_timestamp(secs, nanos) else {
        return "1970-01-01 00:00:00".to_string();
    };
    let trimmed = tz_str.trim();
    let (base, frac) = if let Ok(tz) = trimmed.parse::<Tz>() {
        let local = utc_dt.with_timezone(&tz);
        (local.format("%Y-%m-%d %H:%M:%S").to_string(), micros)
    } else if let Some(offset) = parse_fixed_offset(trimmed) {
        let local = utc_dt.with_timezone(&offset);
        (local.format("%Y-%m-%d %H:%M:%S").to_string(), micros)
    } else {
        if !trimmed.is_empty() {
            tracing::warn!(
                "Unrecognized MySQL binlog timezone '{}'; falling back to +08:00",
                trimmed
            );
        }
        let shanghai = FixedOffset::east_opt(8 * 3600).unwrap();
        let local = utc_dt.with_timezone(&shanghai);
        (local.format("%Y-%m-%d %H:%M:%S").to_string(), micros)
    };
    if frac > 0 || precision > 0 {
        let full = format!("{:06}", frac);
        let p = (precision as usize).clamp(1, 6);
        if precision > 0 {
            format!("{}.{}", base, &full[..p])
        } else {
            format!("{}.{}", base, full)
        }
    } else {
        base
    }
}

pub(super) fn parse_fixed_offset(s: &str) -> Option<FixedOffset> {
    let s = s.trim();
    if s.eq_ignore_ascii_case("UTC")
        || s.eq_ignore_ascii_case("Etc/UTC")
        || s.eq_ignore_ascii_case("GMT")
        || s.eq_ignore_ascii_case("Z")
    {
        return FixedOffset::east_opt(0);
    }
    let sign = match s.as_bytes().first()? {
        b'+' => 1,
        b'-' => -1,
        _ => return None,
    };
    let rest = &s[1..];
    let (hh_s, mm_s) = if let Some((h, m)) = rest.split_once(':') {
        (h, m)
    } else if rest.len() == 4 && rest.bytes().all(|b| b.is_ascii_digit()) {
        (&rest[..2], &rest[2..])
    } else {
        return None;
    };
    if hh_s.is_empty()
        || mm_s.len() != 2
        || !hh_s.bytes().all(|b| b.is_ascii_digit())
        || !mm_s.bytes().all(|b| b.is_ascii_digit())
    {
        return None;
    }
    let hh: i32 = hh_s.parse().ok()?;
    let mm: i32 = mm_s.parse().ok()?;
    if hh > 23 || mm > 59 {
        return None;
    }
    FixedOffset::east_opt(sign * (hh * 3600 + mm * 60))
}

pub(super) fn parse_epoch_bytes(raw: &[u8]) -> Option<(i64, u32)> {
    let s = std::str::from_utf8(raw).ok()?.trim();
    if s.is_empty() {
        return None;
    }
    if let Some((sec_s, frac_s)) = s.split_once('.') {
        if !sec_s.chars().all(|c| c.is_ascii_digit() || c == '-')
            || !frac_s.chars().all(|c| c.is_ascii_digit())
        {
            return None;
        }
        let secs: i64 = sec_s.parse().ok()?;
        let mut padded = frac_s.chars().take(6).collect::<String>();
        while padded.len() < 6 {
            padded.push('0');
        }
        let micros: u32 = padded.parse().ok()?;
        Some((secs, micros))
    } else if s.chars().all(|c| c.is_ascii_digit() || c == '-') {
        let secs: i64 = s.parse().ok()?;
        Some((secs, 0))
    } else {
        None
    }
}

/// Decodes a MySQL binary `DECIMAL` (`decimal2bin` layout) of `(precision, scale)` into its
/// exact decimal string representation (used by both JSONB `Opaque` `MYSQL_TYPE_NEWDECIMAL` and
/// the raw binlog row decoder for `TIME`-containing tables).
pub(crate) fn decode_mysql_binary_decimal(
    buf: &[u8],
    precision: usize,
    scale: usize,
) -> Result<(String, usize)> {
    const DIG_PER_DEC: usize = 9;
    const DIG_TO_BYTES: [usize; DIG_PER_DEC + 1] = [0, 1, 1, 2, 2, 3, 3, 4, 4, 4];
    if precision == 0 || scale > precision {
        return Err(anyhow!(
            "Invalid MySQL binary decimal precision={} scale={}",
            precision,
            scale
        ));
    }
    let intg = precision - scale;
    let prefix_len = intg % DIG_PER_DEC;
    let intg_full = intg / DIG_PER_DEC;
    let suffix_len = scale % DIG_PER_DEC;
    let frac_full = scale / DIG_PER_DEC;
    let bin_size =
        intg_full * 4 + DIG_TO_BYTES[prefix_len] + frac_full * 4 + DIG_TO_BYTES[suffix_len];
    if bin_size == 0 {
        return Ok(("0".to_string(), 0));
    }
    if buf.len() < bin_size {
        return Err(anyhow!(
            "Truncated MySQL binary decimal (need {} bytes, got {})",
            bin_size,
            buf.len()
        ));
    }
    let mut data = buf[..bin_size].to_vec();
    data[0] ^= 0x80;
    let is_neg = (data[0] & 0x80) != 0;
    let xor_byte: u8 = if is_neg { 0xFF } else { 0x00 };

    let read_be_word = |slice: &[u8]| -> u32 {
        let mut v = 0u32;
        for &b in slice {
            v = (v << 8) | ((b ^ xor_byte) as u32);
        }
        v
    };

    let mut pos = 0usize;
    let mut int_str = String::new();
    if prefix_len > 0 {
        let nb = DIG_TO_BYTES[prefix_len];
        let val = read_be_word(&data[pos..pos + nb]);
        pos += nb;
        if val > 0 {
            int_str.push_str(&val.to_string());
        }
    }
    for _ in 0..intg_full {
        let val = read_be_word(&data[pos..pos + 4]);
        pos += 4;
        if int_str.is_empty() {
            if val > 0 {
                int_str.push_str(&val.to_string());
            }
        } else {
            int_str.push_str(&format!("{:09}", val));
        }
    }
    if int_str.is_empty() {
        int_str.push('0');
    }

    let mut frac_str = String::with_capacity(scale);
    for _ in 0..frac_full {
        let val = read_be_word(&data[pos..pos + 4]);
        pos += 4;
        frac_str.push_str(&format!("{:09}", val));
    }
    if suffix_len > 0 {
        let nb = DIG_TO_BYTES[suffix_len];
        let val = read_be_word(&data[pos..pos + nb]);
        frac_str.push_str(&format!("{:0width$}", val, width = suffix_len));
    }

    let is_zero = int_str == "0" && frac_str.bytes().all(|b| b == b'0');
    let mut out = String::with_capacity(int_str.len() + frac_str.len() + 2);
    if is_neg && !is_zero {
        out.push('-');
    }
    out.push_str(&int_str);
    if !frac_str.is_empty() {
        out.push('.');
        out.push_str(&frac_str);
    }
    Ok((out, bin_size))
}
/// Decodes a single `BinlogValue` using authoritative `ColumnSchema` metadata:
/// - Reconstructs exact signed/unsigned integer values (immune to MySQL 5.7 missing SIGNEDNESS
///   and MySQL 8.0 `binlog_row_image=MINIMAL` misaligned `signedness_iterator` in `mysql_common`).
/// - Formats `TIMESTAMP`/`TIMESTAMP2` Unix epoch values into `YYYY-MM-DD HH:MM:SS[.ffffff]` in `tz_str`.
/// - Resolves `ENUM` 1-based ordinals and `SET` little-endian bitmasks into member strings.
/// - Fails fast on undecodable `Jsonb` or unsupported `PARTIAL_JSON` (`JsonDiff`) instead of
///   silently writing NULL or Rust Debug strings.
pub fn binlog_value_to_cell(
    bv: &BinlogValue,
    col_schema: Option<&ColumnSchema>,
    tz_str: &str,
) -> Result<CellValue> {
    binlog_value_to_cell_with_opts(bv, col_schema, tz_str, true)
}

pub fn binlog_value_to_cell_with_opts(
    bv: &BinlogValue,
    col_schema: Option<&ColumnSchema>,
    tz_str: &str,
    enable_time_adjuster: bool,
) -> Result<CellValue> {
    match bv {
        BinlogValue::Value(v) => {
            if matches!(v, Value::NULL) {
                return Ok(CellValue::Null);
            }
            if let Some(cs) = col_schema {
                match cs.data_type.as_str() {
                    "tinyint" | "smallint" | "mediumint" | "int" | "integer" | "bigint" => {
                        let raw_bits: Option<u64> = match v {
                            Value::Int(i) => Some(*i as u64),
                            Value::UInt(u) => Some(*u),
                            _ => None,
                        };
                        if let Some(bits) = raw_bits {
                            if cs.is_unsigned {
                                let masked = match cs.data_type.as_str() {
                                    "tinyint" => bits & 0xFF,
                                    "smallint" => bits & 0xFFFF,
                                    "mediumint" => bits & 0xFF_FFFF,
                                    "int" | "integer" => bits & 0xFFFF_FFFF,
                                    _ => bits,
                                };
                                return Ok(CellValue::UInt(masked));
                            } else {
                                let signed = match cs.data_type.as_str() {
                                    "tinyint" => (bits as u8 as i8) as i64,
                                    "smallint" => (bits as u16 as i16) as i64,
                                    "mediumint" => (((bits & 0xFF_FFFF) as i32) << 8 >> 8) as i64,
                                    "int" | "integer" => (bits as u32 as i32) as i64,
                                    _ => bits as i64,
                                };
                                return Ok(CellValue::Int(signed));
                            }
                        }
                    }
                    "timestamp" => {
                        let prec = cs.datetime_precision.unwrap_or(0);
                        let is_nullable_non_pk = cs.nullable && !cs.is_primary_key;
                        match v {
                            Value::Int(secs) => {
                                if *secs == 0 && is_nullable_non_pk {
                                    return Ok(CellValue::Null);
                                }
                                return Ok(CellValue::String(format_unix_timestamp_in_tz(
                                    *secs, 0, prec, tz_str,
                                )));
                            }
                            Value::UInt(secs) => {
                                if *secs == 0 && is_nullable_non_pk {
                                    return Ok(CellValue::Null);
                                }
                                return Ok(CellValue::String(format_unix_timestamp_in_tz(
                                    *secs as i64,
                                    0,
                                    prec,
                                    tz_str,
                                )));
                            }
                            Value::Bytes(b) => {
                                if let Some((secs, micros)) = parse_epoch_bytes(b) {
                                    if secs == 0 && micros == 0 && is_nullable_non_pk {
                                        return Ok(CellValue::Null);
                                    }
                                    return Ok(CellValue::String(format_unix_timestamp_in_tz(
                                        secs, micros, prec, tz_str,
                                    )));
                                }
                            }
                            _ => {}
                        }
                    }
                    "year" => {
                        // Work around mysql_common 0.32.4 decoding MySQL YEAR raw byte 0 (`0000`)
                        // as `1900 + 0 = "1900"`. Valid MySQL YEAR values are strictly 0000 and 1901..=2155.
                        match v {
                            Value::Bytes(b) => {
                                if let Ok(s) = std::str::from_utf8(b) {
                                    let trimmed = s.trim();
                                    if trimmed == "1900" || trimmed == "0000" || trimmed == "0" {
                                        return Ok(CellValue::Int(0));
                                    }
                                    if let Ok(y) = trimmed.parse::<i64>() {
                                        return Ok(CellValue::Int(adjust_two_digit_year_i64(
                                            y,
                                            enable_time_adjuster,
                                        )));
                                    }
                                }
                            }
                            Value::Int(y) => {
                                let base = if *y == 1900 { 0 } else { *y };
                                return Ok(CellValue::Int(adjust_two_digit_year_i64(
                                    base,
                                    enable_time_adjuster,
                                )));
                            }
                            Value::UInt(y) => {
                                let base = if *y == 1900 { 0 } else { *y as i64 };
                                return Ok(CellValue::Int(adjust_two_digit_year_i64(
                                    base,
                                    enable_time_adjuster,
                                )));
                            }
                            _ => {}
                        }
                    }
                    "time" => {
                        if let Value::Time(neg, days, hh, mm, ss, us) = v {
                            // Guard against mysql_common 0.32.4 negative TIME(1)/(2) fractional underflow
                            // producing corrupted minutes/seconds/microseconds instead of silently writing bad data.
                            if *mm >= 60 || *ss >= 60 || *us >= 1_000_000 {
                                return Err(anyhow!(
                                    "FATAL_POLICY_ERROR: 解码 MySQL binlog TIME 列 {:?} 检测到非法时间值 (neg={}, days={}, {}:{}:{}.{}), 拒绝静默写入错误时间数据",
                                    cs.name,
                                    neg,
                                    days,
                                    hh,
                                    mm,
                                    ss,
                                    us
                                ));
                            }
                        }
                    }
                    "enum" => {
                        let idx_opt: Option<usize> = match v {
                            Value::Int(i) if *i >= 0 => Some(*i as usize),
                            Value::UInt(u) => Some(*u as usize),
                            _ => None,
                        };
                        if let Some(idx) = idx_opt {
                            if idx == 0 {
                                return Ok(CellValue::String(String::new()));
                            }
                            let members = parse_enum_set_members(&cs.raw_column_type);
                            if let Some(val) = members.get(idx - 1) {
                                return Ok(CellValue::String(val.clone()));
                            }
                            return Ok(CellValue::String(idx.to_string()));
                        }
                    }
                    "set" => {
                        let mask_opt: Option<u64> = match v {
                            Value::Bytes(b) => {
                                let mut mask = 0u64;
                                for (i, byte) in b.iter().take(8).enumerate() {
                                    mask |= (*byte as u64) << (i * 8);
                                }
                                Some(mask)
                            }
                            Value::Int(i) => Some(*i as u64),
                            Value::UInt(u) => Some(*u),
                            _ => None,
                        };
                        if let Some(mask) = mask_opt {
                            let members = parse_enum_set_members(&cs.raw_column_type);
                            if !members.is_empty() {
                                let mut selected = Vec::new();
                                for (bit, member) in members.iter().enumerate() {
                                    if bit < 64 && (mask & (1u64 << bit)) != 0 {
                                        selected.push(member.as_str());
                                    }
                                }
                                return Ok(CellValue::String(selected.join(",")));
                            }
                        }
                    }
                    _ => {}
                }
            }
            Ok(mysql_value_to_cell_with_opts(
                Some(v),
                col_schema,
                enable_time_adjuster,
            ))
        }
        BinlogValue::Jsonb(jb) => {
            let jv = jsonb_to_serde_value(jb).map_err(|e| {
                anyhow!(
                    "Failed to decode MySQL binlog JSONB column {:?}: {}",
                    col_schema.map(|c| c.name.as_str()),
                    e
                )
            })?;
            Ok(CellValue::Json(jv))
        }
        BinlogValue::JsonDiff(_) => Err(anyhow!(
            "Unsupported MySQL binlog PARTIAL_JSON (JsonDiff) on column {:?}: disable binlog_row_value_options=PARTIAL_JSON on source",
            col_schema.map(|c| c.name.as_str())
        )),
    }
}
