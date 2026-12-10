use anyhow::{anyhow, Result};
use chrono::{NaiveDate, NaiveTime, SecondsFormat, Utc};
use serde_json::Value as JsonValue;
use std::error::Error as StdError;
use tokio_postgres::types::{FromSql, Kind, Type};
use tokio_postgres::Row;
use rustcdc_protocol::{CellValue, RowRecord};

/// Decodes a PostgreSQL wire-protocol binary `NUMERIC` payload (base-10000 digits) losslessly
/// into a decimal string without any floating-point precision loss.
pub fn decode_pg_numeric_binary(raw: &[u8]) -> Result<String> {
    if raw.len() < 8 {
        return Err(anyhow!(
            "invalid PostgreSQL NUMERIC binary length: {} bytes",
            raw.len()
        ));
    }
    let ndigits = u16::from_be_bytes([raw[0], raw[1]]) as usize;
    let weight = i16::from_be_bytes([raw[2], raw[3]]) as i32;
    let sign = u16::from_be_bytes([raw[4], raw[5]]);
    let dscale = u16::from_be_bytes([raw[6], raw[7]]) as usize;

    match sign {
        0xC000 => return Ok("NaN".to_string()),
        0xD000 => return Ok("Infinity".to_string()),
        0xF000 => return Ok("-Infinity".to_string()),
        0x0000 | 0x4000 => {}
        other => {
            return Err(anyhow!(
                "unsupported PostgreSQL NUMERIC sign flag: 0x{:04x}",
                other
            ));
        }
    }

    if raw.len() < 8 + ndigits * 2 {
        return Err(anyhow!(
            "truncated PostgreSQL NUMERIC binary payload: expected {} bytes, got {}",
            8 + ndigits * 2,
            raw.len()
        ));
    }
    let mut digits = Vec::with_capacity(ndigits);
    for i in 0..ndigits {
        let off = 8 + i * 2;
        digits.push(u16::from_be_bytes([raw[off], raw[off + 1]]));
    }

    let neg = sign == 0x4000;
    let mut out = String::new();
    if neg && (!digits.is_empty() || dscale > 0) {
        out.push('-');
    }

    // Integer part: groups from `weight` down to `0`
    if weight < 0 || digits.is_empty() {
        out.push('0');
    } else {
        let int_groups = (weight as usize) + 1;
        for g in 0..int_groups {
            let d = digits.get(g).copied().unwrap_or(0);
            if g == 0 {
                out.push_str(&d.to_string());
            } else {
                out.push_str(&format!("{:04}", d));
            }
        }
    }

    // Fractional part: `dscale` decimal digits after '.'
    if dscale > 0 {
        out.push('.');
        let mut frac = String::with_capacity(dscale + 4);
        let leading_zero_groups = if weight < -1 {
            ((-weight) - 1) as usize
        } else {
            0
        };
        for _ in 0..leading_zero_groups {
            frac.push_str("0000");
            if frac.len() >= dscale {
                break;
            }
        }
        let frac_start_idx = if weight >= 0 {
            (weight as usize) + 1
        } else {
            0
        };
        if frac.len() < dscale {
            for &d in digits.iter().skip(frac_start_idx) {
                frac.push_str(&format!("{:04}", d));
                if frac.len() >= dscale {
                    break;
                }
            }
        }
        while frac.len() < dscale {
            frac.push('0');
        }
        out.push_str(&frac[..dscale]);
    }

    Ok(out)
}

/// Decodes a PostgreSQL wire-protocol binary 16-byte `UUID` into canonical lowercase hyphenated text.
pub fn decode_pg_uuid_binary(raw: &[u8]) -> Result<String> {
    if raw.len() != 16 {
        return Err(anyhow!(
            "invalid PostgreSQL UUID binary length: expected 16, got {}",
            raw.len()
        ));
    }
    Ok(format!(
        "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        raw[0], raw[1], raw[2], raw[3],
        raw[4], raw[5],
        raw[6], raw[7],
        raw[8], raw[9],
        raw[10], raw[11], raw[12], raw[13], raw[14], raw[15]
    ))
}

/// Decodes a PostgreSQL wire-protocol binary 4-byte `DATE` (days since 2000-01-01),
/// handling `infinity` (`i32::MAX`) and `-infinity` (`i32::MIN`) safely without panicking.
pub fn decode_pg_date_binary(raw: &[u8]) -> Result<String> {
    if raw.len() != 4 {
        return Err(anyhow!(
            "invalid PostgreSQL DATE binary length: expected 4, got {}",
            raw.len()
        ));
    }
    let days = i32::from_be_bytes([raw[0], raw[1], raw[2], raw[3]]);
    if days == i32::MAX {
        return Ok("infinity".to_string());
    }
    if days == i32::MIN {
        return Ok("-infinity".to_string());
    }
    let epoch = NaiveDate::from_ymd_opt(2000, 1, 1).expect("valid PG date epoch");
    let date = epoch
        .checked_add_signed(chrono::Duration::days(days as i64))
        .ok_or_else(|| anyhow!("PostgreSQL DATE out of supported range: days={}", days))?;
    Ok(date.format("%Y-%m-%d").to_string())
}

/// Decodes a PostgreSQL wire-protocol binary 8-byte `TIMESTAMP` (microseconds since 2000-01-01 00:00:00),
/// handling `infinity` (`i64::MAX`) and `-infinity` (`i64::MIN`) safely.
pub fn decode_pg_timestamp_binary(raw: &[u8]) -> Result<String> {
    if raw.len() != 8 {
        return Err(anyhow!(
            "invalid PostgreSQL TIMESTAMP binary length: expected 8, got {}",
            raw.len()
        ));
    }
    let us = i64::from_be_bytes([
        raw[0], raw[1], raw[2], raw[3], raw[4], raw[5], raw[6], raw[7],
    ]);
    if us == i64::MAX {
        return Ok("infinity".to_string());
    }
    if us == i64::MIN {
        return Ok("-infinity".to_string());
    }
    let epoch = NaiveDate::from_ymd_opt(2000, 1, 1)
        .expect("valid PG epoch")
        .and_hms_opt(0, 0, 0)
        .expect("valid PG epoch time");
    let dt = epoch
        .checked_add_signed(chrono::Duration::microseconds(us))
        .ok_or_else(|| anyhow!("PostgreSQL TIMESTAMP out of supported range: us={}", us))?;
    Ok(dt.format("%Y-%m-%d %H:%M:%S%.6f").to_string())
}

/// Decodes a PostgreSQL wire-protocol binary 8-byte `TIMESTAMPTZ` (microseconds since 2000-01-01 00:00:00+00:00)
/// into RFC3339 with explicit `+00:00` UTC offset so writing back under non-UTC session timezones never shifts hours.
pub fn decode_pg_timestamptz_binary(raw: &[u8]) -> Result<String> {
    if raw.len() != 8 {
        return Err(anyhow!(
            "invalid PostgreSQL TIMESTAMPTZ binary length: expected 8, got {}",
            raw.len()
        ));
    }
    let us = i64::from_be_bytes([
        raw[0], raw[1], raw[2], raw[3], raw[4], raw[5], raw[6], raw[7],
    ]);
    if us == i64::MAX {
        return Ok("infinity".to_string());
    }
    if us == i64::MIN {
        return Ok("-infinity".to_string());
    }
    let epoch = NaiveDate::from_ymd_opt(2000, 1, 1)
        .expect("valid PG epoch")
        .and_hms_opt(0, 0, 0)
        .expect("valid PG epoch time");
    let ndt = epoch
        .checked_add_signed(chrono::Duration::microseconds(us))
        .ok_or_else(|| anyhow!("PostgreSQL TIMESTAMPTZ out of supported range: us={}", us))?;
    let dt = chrono::DateTime::<Utc>::from_naive_utc_and_offset(ndt, Utc);
    Ok(dt.to_rfc3339_opts(SecondsFormat::Micros, false))
}

/// Decodes a PostgreSQL wire-protocol binary 8-byte `TIME` (microseconds since `00:00:00.000000`),
/// safely handling PostgreSQL's valid `'24:00:00'` boundary which `chrono::NaiveTime` rejects.
pub fn decode_pg_time_binary(raw: &[u8]) -> Result<String> {
    if raw.len() != 8 {
        return Err(anyhow!(
            "invalid PostgreSQL TIME binary length: expected 8, got {}",
            raw.len()
        ));
    }
    let us = i64::from_be_bytes([
        raw[0], raw[1], raw[2], raw[3], raw[4], raw[5], raw[6], raw[7],
    ]);
    if !(0..=86_400_000_000).contains(&us) {
        return Err(anyhow!("PostgreSQL TIME out of supported range: us={}", us));
    }
    if us == 86_400_000_000 {
        return Ok("24:00:00.000000".to_string());
    }
    let secs = (us / 1_000_000) as u32;
    let rem_us = (us % 1_000_000) as u32;
    let t = NaiveTime::from_num_seconds_from_midnight_opt(secs, rem_us * 1_000)
        .ok_or_else(|| anyhow!("PostgreSQL TIME invalid microseconds: {}", us))?;
    Ok(t.format("%H:%M:%S%.6f").to_string())
}

/// Unwraps nested PostgreSQL `Kind::Domain(inner)` types to their underlying base `Type`.
fn unwrap_pg_domain_type(mut ty: &Type) -> (&Type, bool) {
    let mut is_domain = false;
    while let Kind::Domain(inner) = ty.kind() {
        is_domain = true;
        ty = inner;
    }
    (ty, is_domain)
}

/// Decodes raw binary wire bytes according to a resolved (non-domain) PostgreSQL `Type`.
pub(crate) fn decode_pg_raw_by_type(col_name: &str, col_type: &Type, raw: &[u8]) -> Result<CellValue> {
    let (base_ty, _) = unwrap_pg_domain_type(col_type);
    let map_from_sql = |e: Box<dyn StdError + Sync + Send>| {
        anyhow!(
            "PostgreSQL column '{}' (type={}) decode failed: {}",
            col_name,
            col_type.name(),
            e
        )
    };
    match *base_ty {
        Type::BOOL => Ok(CellValue::Bool(
            bool::from_sql(base_ty, raw).map_err(map_from_sql)?,
        )),
        Type::INT2 => Ok(CellValue::Int(
            i16::from_sql(base_ty, raw).map_err(map_from_sql)? as i64,
        )),
        Type::INT4 => Ok(CellValue::Int(
            i32::from_sql(base_ty, raw).map_err(map_from_sql)? as i64,
        )),
        Type::INT8 => Ok(CellValue::Int(
            i64::from_sql(base_ty, raw).map_err(map_from_sql)?,
        )),
        Type::OID => Ok(CellValue::UInt(
            u32::from_sql(base_ty, raw).map_err(map_from_sql)? as u64,
        )),
        Type::FLOAT4 => Ok(CellValue::Float(
            f32::from_sql(base_ty, raw).map_err(map_from_sql)? as f64,
        )),
        Type::FLOAT8 => Ok(CellValue::Float(
            f64::from_sql(base_ty, raw).map_err(map_from_sql)?,
        )),
        Type::NUMERIC => Ok(CellValue::Decimal(decode_pg_numeric_binary(raw)?)),
        Type::UUID => Ok(CellValue::String(decode_pg_uuid_binary(raw)?)),
        Type::JSON | Type::JSONB => Ok(CellValue::Json(
            JsonValue::from_sql(base_ty, raw).map_err(map_from_sql)?,
        )),
        Type::DATE => Ok(CellValue::String(decode_pg_date_binary(raw)?)),
        Type::TIME => Ok(CellValue::String(decode_pg_time_binary(raw)?)),
        Type::TIMESTAMP => Ok(CellValue::String(decode_pg_timestamp_binary(raw)?)),
        Type::TIMESTAMPTZ => Ok(CellValue::String(decode_pg_timestamptz_binary(raw)?)),
        Type::BYTEA => Ok(CellValue::Bytes(raw.to_vec())),
        Type::TEXT | Type::VARCHAR | Type::BPCHAR | Type::NAME | Type::UNKNOWN => Ok(
            CellValue::String(String::from_sql(base_ty, raw).map_err(map_from_sql)?),
        ),
        _ => {
            if matches!(base_ty.kind(), Kind::Enum(_)) {
                let s = std::str::from_utf8(raw).map_err(|e| {
                    anyhow!(
                        "PostgreSQL enum column '{}' (type={}) invalid UTF-8: {}",
                        col_name,
                        col_type.name(),
                        e
                    )
                })?;
                return Ok(CellValue::String(s.to_string()));
            }
            match String::from_sql(base_ty, raw) {
                Ok(s) => Ok(CellValue::String(s)),
                Err(e) => Err(anyhow!(
                    "Unsupported PostgreSQL column '{}' type '{}' (base='{}', binary decode failed: {}); cast to ::text in source query or add type support",
                    col_name,
                    col_type.name(),
                    base_ty.name(),
                    e
                )),
            }
        }
    }
}

/// Raw PostgreSQL binary wrapper implementing `FromSql` for `NUMERIC`, `UUID`, `DOMAIN`, and date/time/timestamp types
/// (surfacing errors loudly instead of silently turning non-NULL values into `CellValue::Null`).
struct PgRawBytes(Vec<u8>);

impl<'a> FromSql<'a> for PgRawBytes {
    fn from_sql(
        _ty: &Type,
        raw: &'a [u8],
    ) -> std::result::Result<Self, Box<dyn StdError + Sync + Send>> {
        Ok(PgRawBytes(raw.to_vec()))
    }

    fn accepts(_ty: &Type) -> bool {
        true
    }
}

pub(crate) fn uses_pg_raw_bytes_decode(col_type: &Type) -> bool {
    let (_, is_domain) = unwrap_pg_domain_type(col_type);
    is_domain || matches!(col_type.kind(), Kind::Enum(_))
}

pub(crate) fn pg_row_cell(row: &Row, idx: usize) -> Result<CellValue> {
    let col = &row.columns()[idx];
    let col_name = col.name();
    let col_type = col.type_();
    let map_err = |e: tokio_postgres::Error| {
        anyhow!(
            "PostgreSQL column '{}' (type={}) decode failed: {}",
            col_name,
            col_type.name(),
            e
        )
    };
    let (base_ty, _) = unwrap_pg_domain_type(col_type);
    if uses_pg_raw_bytes_decode(col_type) {
        return match row.try_get::<_, Option<PgRawBytes>>(idx).map_err(map_err)? {
            Some(PgRawBytes(raw)) => decode_pg_raw_by_type(col_name, base_ty, &raw),
            None => Ok(CellValue::Null),
        };
    }
    match *col_type {
        Type::BOOL => Ok(row
            .try_get::<_, Option<bool>>(idx)
            .map_err(map_err)?
            .map(CellValue::Bool)
            .unwrap_or(CellValue::Null)),
        Type::INT2 => Ok(row
            .try_get::<_, Option<i16>>(idx)
            .map_err(map_err)?
            .map(|v| CellValue::Int(v as i64))
            .unwrap_or(CellValue::Null)),
        Type::INT4 => Ok(row
            .try_get::<_, Option<i32>>(idx)
            .map_err(map_err)?
            .map(|v| CellValue::Int(v as i64))
            .unwrap_or(CellValue::Null)),
        Type::INT8 => Ok(row
            .try_get::<_, Option<i64>>(idx)
            .map_err(map_err)?
            .map(CellValue::Int)
            .unwrap_or(CellValue::Null)),
        Type::OID => Ok(row
            .try_get::<_, Option<u32>>(idx)
            .map_err(map_err)?
            .map(|v| CellValue::UInt(v as u64))
            .unwrap_or(CellValue::Null)),
        Type::FLOAT4 => Ok(row
            .try_get::<_, Option<f32>>(idx)
            .map_err(map_err)?
            .map(|v| CellValue::Float(v as f64))
            .unwrap_or(CellValue::Null)),
        Type::FLOAT8 => Ok(row
            .try_get::<_, Option<f64>>(idx)
            .map_err(map_err)?
            .map(CellValue::Float)
            .unwrap_or(CellValue::Null)),
        Type::NUMERIC => match row.try_get::<_, Option<PgRawBytes>>(idx).map_err(map_err)? {
            Some(PgRawBytes(raw)) => Ok(CellValue::Decimal(decode_pg_numeric_binary(&raw)?)),
            None => Ok(CellValue::Null),
        },
        Type::UUID => match row.try_get::<_, Option<PgRawBytes>>(idx).map_err(map_err)? {
            Some(PgRawBytes(raw)) => Ok(CellValue::String(decode_pg_uuid_binary(&raw)?)),
            None => Ok(CellValue::Null),
        },
        Type::JSON | Type::JSONB => Ok(row
            .try_get::<_, Option<JsonValue>>(idx)
            .map_err(map_err)?
            .map(CellValue::Json)
            .unwrap_or(CellValue::Null)),
        Type::DATE => match row.try_get::<_, Option<PgRawBytes>>(idx).map_err(map_err)? {
            Some(PgRawBytes(raw)) => Ok(CellValue::String(decode_pg_date_binary(&raw)?)),
            None => Ok(CellValue::Null),
        },
        Type::TIME => match row.try_get::<_, Option<PgRawBytes>>(idx).map_err(map_err)? {
            Some(PgRawBytes(raw)) => Ok(CellValue::String(decode_pg_time_binary(&raw)?)),
            None => Ok(CellValue::Null),
        },
        Type::TIMESTAMP => match row.try_get::<_, Option<PgRawBytes>>(idx).map_err(map_err)? {
            Some(PgRawBytes(raw)) => Ok(CellValue::String(decode_pg_timestamp_binary(&raw)?)),
            None => Ok(CellValue::Null),
        },
        Type::TIMESTAMPTZ => match row.try_get::<_, Option<PgRawBytes>>(idx).map_err(map_err)? {
            Some(PgRawBytes(raw)) => Ok(CellValue::String(decode_pg_timestamptz_binary(&raw)?)),
            None => Ok(CellValue::Null),
        },
        Type::BYTEA => Ok(row
            .try_get::<_, Option<Vec<u8>>>(idx)
            .map_err(map_err)?
            .map(CellValue::Bytes)
            .unwrap_or(CellValue::Null)),
        Type::TEXT | Type::VARCHAR | Type::BPCHAR | Type::NAME | Type::UNKNOWN => Ok(row
            .try_get::<_, Option<String>>(idx)
            .map_err(map_err)?
            .map(CellValue::String)
            .unwrap_or(CellValue::Null)),
        _ => {
            // Attempt string decode for text-compatible PG types (e.g. ENUM/CITEXT); fail loudly on
            // truly binary unsupported types so data is NEVER silently coerced to NULL.
            match row.try_get::<_, Option<String>>(idx) {
                Ok(opt) => Ok(opt.map(CellValue::String).unwrap_or(CellValue::Null)),
                Err(e) => Err(anyhow!(
                    "Unsupported PostgreSQL column '{}' type '{}' (binary decode failed: {}); cast to ::text in source query or add type support",
                    col_name,
                    col_type.name(),
                    e
                )),
            }
        }
    }
}

pub(crate) fn pg_row_to_record(row: &Row) -> Result<RowRecord> {
    let cols = row.columns();
    let mut names = Vec::with_capacity(cols.len());
    let mut vals = Vec::with_capacity(cols.len());
    for (i, c) in cols.iter().enumerate() {
        names.push(c.name().to_string());
        vals.push(pg_row_cell(row, i)?);
    }
    Ok(RowRecord {
        columns: names,
        values: vals,
    })
}
