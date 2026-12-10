use super::jsonb_decode::decode_raw_jsonb_bytes;
use super::value_decode::decode_mysql_binary_decimal;
use anyhow::{anyhow, Result};
use mysql_async::binlog::events::{RowsEventData, TableMapEvent};
use mysql_async::binlog::row::BinlogRow;
use mysql_async::binlog::value::BinlogValue;
use mysql_async::consts::ColumnType;
use mysql_async::Value;
use std::sync::Arc;

/// Decodes raw MySQL `MYSQL_TYPE_TIME2` bytes directly, fixing both `mysql_common 0.32.4` bugs:
/// 1) `TIME >= 256h` (up to `±838:59:59.999999`) no longer wraps via `h as u8` (stored as `days` + `hh`).
/// 2) Negative `TIME(1)`/`TIME(2)` fractional seconds no longer underflow `u32` (uses signed `i64`).
pub(crate) fn decode_mysql_time2_raw(bytes: &[u8], dec: u8) -> Result<(Value, usize)> {
    const TIMEF_INT_OFS: i64 = 0x80_0000;
    const TIMEF_OFS: i64 = 0x8000_0000_0000;
    let (packed, consumed) = match dec {
        1 | 2 => {
            if bytes.len() < 4 {
                return Err(anyhow!("Truncated MYSQL_TYPE_TIME2({}) value", dec));
            }
            let raw_int = ((bytes[0] as u32) << 16) | ((bytes[1] as u32) << 8) | (bytes[2] as u32);
            let mut intpart = raw_int as i64 - TIMEF_INT_OFS;
            let mut frac = bytes[3] as i64;
            if intpart < 0 && frac > 0 {
                intpart += 1;
                frac -= 0x100;
            }
            ((((intpart as u64) << 24) as i64).wrapping_add(frac * 10_000), 4)
        }
        3 | 4 => {
            if bytes.len() < 5 {
                return Err(anyhow!("Truncated MYSQL_TYPE_TIME2({}) value", dec));
            }
            let raw_int = ((bytes[0] as u32) << 16) | ((bytes[1] as u32) << 8) | (bytes[2] as u32);
            let mut intpart = raw_int as i64 - TIMEF_INT_OFS;
            let mut frac = (((bytes[3] as u32) << 8) | (bytes[4] as u32)) as i64;
            if intpart < 0 && frac > 0 {
                intpart += 1;
                frac -= 0x1_0000;
            }
            ((((intpart as u64) << 24) as i64).wrapping_add(frac * 100), 5)
        }
        5 | 6 => {
            if bytes.len() < 6 {
                return Err(anyhow!("Truncated MYSQL_TYPE_TIME2({}) value", dec));
            }
            let raw = ((bytes[0] as u64) << 40)
                | ((bytes[1] as u64) << 32)
                | ((bytes[2] as u64) << 24)
                | ((bytes[3] as u64) << 16)
                | ((bytes[4] as u64) << 8)
                | (bytes[5] as u64);
            ((raw as i64) - TIMEF_OFS, 6)
        }
        _ => {
            if bytes.len() < 3 {
                return Err(anyhow!("Truncated MYSQL_TYPE_TIME2({}) value", dec));
            }
            let raw_int = ((bytes[0] as u32) << 16) | ((bytes[1] as u32) << 8) | (bytes[2] as u32);
            let intpart = raw_int as i64 - TIMEF_INT_OFS;
            (((intpart as u64) << 24) as i64, 3)
        }
    };
    let neg = packed < 0;
    let abs = packed.unsigned_abs();
    let hms = abs >> 24;
    let total_h = ((hms >> 12) & 0x3FF) as u32;
    let mm = ((hms >> 6) & 0x3F) as u8;
    let ss = (hms & 0x3F) as u8;
    let us = (abs & 0xFF_FFFF) as u32;
    let days = total_h / 24;
    let hh = (total_h % 24) as u8;
    Ok((Value::Time(neg, days, hh, mm, ss, us), consumed))
}

/// Decodes raw pre-5.6.4 `MYSQL_TYPE_TIME` (signed 24-bit LE integer `HHMMSS`).
pub(crate) fn decode_mysql_time_v1_raw(bytes: &[u8]) -> Result<(Value, usize)> {
    if bytes.len() < 3 {
        return Err(anyhow!("Truncated MYSQL_TYPE_TIME value"));
    }
    let raw = ((bytes[0] as i32) | ((bytes[1] as i32) << 8) | ((bytes[2] as i32) << 16)) << 8 >> 8;
    let neg = raw < 0;
    let abs = raw.unsigned_abs();
    let total_h = abs / 10_000;
    let mm = ((abs % 10_000) / 100) as u8;
    let ss = (abs % 100) as u8;
    Ok((Value::Time(neg, total_h / 24, (total_h % 24) as u8, mm, ss, 0), 3))
}

pub(super) fn read_lenenc_u64(buf: &[u8]) -> Result<(u64, usize)> {
    let first = *buf.first().ok_or_else(|| anyhow!("Truncated lenenc integer"))?;
    match first {
        0..=0xFA => Ok((first as u64, 1)),
        0xFC if buf.len() >= 3 => {
            Ok((u16::from_le_bytes(buf[1..3].try_into().unwrap()) as u64, 3))
        }
        0xFD if buf.len() >= 4 => {
            let v = (buf[1] as u64) | ((buf[2] as u64) << 8) | ((buf[3] as u64) << 16);
            Ok((v, 4))
        }
        0xFE if buf.len() >= 9 => Ok((u64::from_le_bytes(buf[1..9].try_into().unwrap()), 9)),
        _ => Err(anyhow!("Invalid lenenc integer prefix 0x{:02x}", first)),
    }
}

pub(super) fn decode_raw_binlog_cell(
    mut col_type: ColumnType,
    col_meta: &[u8],
    is_partial_json: bool,
    buf: &[u8],
) -> Result<(BinlogValue<'static>, usize)> {
    use ColumnType::*;
    let mut string_len = 0usize;
    if col_type == MYSQL_TYPE_TYPED_ARRAY {
        let type_byte = *col_meta.first().ok_or_else(|| anyhow!("Missing TYPED_ARRAY meta"))?;
        col_type = ColumnType::try_from(type_byte).unwrap_or(col_type);
    }
    if col_type == MYSQL_TYPE_STRING {
        if col_meta.len() < 2 {
            return Err(anyhow!("Missing MYSQL_TYPE_STRING metadata"));
        }
        if col_meta[0] >= 1 {
            let byte0 = col_meta[0] as usize;
            let byte1 = col_meta[1] as usize;
            if (byte0 & 0x30) != 0x30 {
                string_len = byte1 | (((byte0 & 0x30) ^ 0x30) << 4);
            } else {
                string_len = byte1;
            }
        } else {
            string_len = u16::from_le_bytes([col_meta[0], col_meta[1]]) as usize;
        }
    }

    let need = |n: usize| -> Result<&[u8]> {
        buf.get(..n)
            .ok_or_else(|| anyhow!("Truncated binlog cell for {:?} (need {}, have {})", col_type, n, buf.len()))
    };

    match col_type {
        MYSQL_TYPE_TINY => {
            let b = need(1)?[0] as i8;
            Ok((BinlogValue::Value(Value::Int(b as i64)), 1))
        }
        MYSQL_TYPE_SHORT => {
            let b = need(2)?;
            Ok((
                BinlogValue::Value(Value::Int(i16::from_le_bytes(b.try_into().unwrap()) as i64)),
                2,
            ))
        }
        MYSQL_TYPE_INT24 => {
            let b = need(3)?;
            let raw = (b[0] as i32) | ((b[1] as i32) << 8) | ((b[2] as i32) << 16);
            let signed = (raw << 8) >> 8;
            Ok((BinlogValue::Value(Value::Int(signed as i64)), 3))
        }
        MYSQL_TYPE_LONG => {
            let b = need(4)?;
            Ok((
                BinlogValue::Value(Value::Int(i32::from_le_bytes(b.try_into().unwrap()) as i64)),
                4,
            ))
        }
        MYSQL_TYPE_LONGLONG => {
            let b = need(8)?;
            Ok((
                BinlogValue::Value(Value::Int(i64::from_le_bytes(b.try_into().unwrap()))),
                8,
            ))
        }
        MYSQL_TYPE_FLOAT => {
            let b = need(4)?;
            Ok((
                BinlogValue::Value(Value::Float(f32::from_le_bytes(b.try_into().unwrap()))),
                4,
            ))
        }
        MYSQL_TYPE_DOUBLE => {
            let b = need(8)?;
            Ok((
                BinlogValue::Value(Value::Double(f64::from_le_bytes(b.try_into().unwrap()))),
                8,
            ))
        }
        MYSQL_TYPE_TIMESTAMP => {
            let b = need(4)?;
            Ok((
                BinlogValue::Value(Value::Int(u32::from_le_bytes(b.try_into().unwrap()) as i64)),
                4,
            ))
        }
        MYSQL_TYPE_TIMESTAMP2 => {
            let dec = *col_meta.first().unwrap_or(&0);
            let frac_bytes = match dec {
                1 | 2 => 1,
                3 | 4 => 2,
                5 | 6 => 3,
                _ => 0,
            };
            let b = need(4 + frac_bytes)?;
            let sec = u32::from_be_bytes(b[0..4].try_into().unwrap()) as i64;
            let usec: i32 = match dec {
                1 | 2 => (b[4] as i8 as i32) * 10_000,
                3 | 4 => (i16::from_be_bytes([b[4], b[5]]) as i32) * 100,
                5 | 6 => {
                    let raw = ((b[4] as i32) << 16) | ((b[5] as i32) << 8) | (b[6] as i32);
                    (raw << 8) >> 8
                }
                _ => 0,
            };
            let bytes_val = if usec == 0 {
                sec.to_string().into_bytes()
            } else {
                format!("{}.{:06}", sec, usec.unsigned_abs()).into_bytes()
            };
            Ok((BinlogValue::Value(Value::Bytes(bytes_val)), 4 + frac_bytes))
        }
        MYSQL_TYPE_DATETIME => {
            let b = need(8)?;
            let raw = u64::from_le_bytes(b.try_into().unwrap());
            let d_part = raw / 1_000_000;
            let t_part = raw % 1_000_000;
            Ok((
                BinlogValue::Value(Value::Date(
                    (d_part / 10_000) as u16,
                    ((d_part % 10_000) / 100) as u8,
                    (d_part % 100) as u8,
                    (t_part / 10_000) as u8,
                    ((t_part % 10_000) / 100) as u8,
                    (t_part % 100) as u8,
                    0,
                )),
                8,
            ))
        }
        MYSQL_TYPE_DATETIME2 => {
            const DATETIMEF_INT_OFS: i64 = 0x80_0000_0000;
            let dec = *col_meta.first().unwrap_or(&0);
            let frac_bytes = match dec {
                1 | 2 => 1,
                3 | 4 => 2,
                5 | 6 => 3,
                _ => 0,
            };
            let b = need(5 + frac_bytes)?;
            let raw5 = ((b[0] as u64) << 32)
                | ((b[1] as u64) << 24)
                | ((b[2] as u64) << 16)
                | ((b[3] as u64) << 8)
                | (b[4] as u64);
            let intpart = (raw5 as i64) - DATETIMEF_INT_OFS;
            let frac: i64 = match dec {
                1 | 2 => (b[5] as i8 as i64) * 10_000,
                3 | 4 => (i16::from_be_bytes([b[5], b[6]]) as i64) * 100,
                5 | 6 => {
                    let raw = ((b[5] as i32) << 16) | ((b[6] as i32) << 8) | (b[7] as i32);
                    ((raw << 8) >> 8) as i64
                }
                _ => 0,
            };
            let packed = (((intpart as u64) << 24) as i64).wrapping_add(frac);
            let abs = packed.unsigned_abs();
            let usec = (abs & 0xFF_FFFF) as u32;
            let ymdhms = abs >> 24;
            let ymd = ymdhms >> 17;
            let hms = ymdhms & 0x1_FFFF;
            let ym = ymd >> 5;
            let day = (ymd & 0x1F) as u8;
            let mon = (ym % 13) as u8;
            let year = (ym / 13) as u16;
            let hour = (hms >> 12) as u8;
            let min = ((hms >> 6) & 0x3F) as u8;
            let sec = (hms & 0x3F) as u8;
            Ok((
                BinlogValue::Value(Value::Date(year, mon, day, hour, min, sec, usec)),
                5 + frac_bytes,
            ))
        }
        MYSQL_TYPE_TIME => {
            let (val, n) = decode_mysql_time_v1_raw(buf)?;
            Ok((BinlogValue::Value(val), n))
        }
        MYSQL_TYPE_TIME2 => {
            let dec = *col_meta.first().unwrap_or(&0);
            let (val, n) = decode_mysql_time2_raw(buf, dec)?;
            Ok((BinlogValue::Value(val), n))
        }
        MYSQL_TYPE_YEAR => {
            let y = need(1)?[0];
            if y == 0 {
                Ok((BinlogValue::Value(Value::Int(0)), 1))
            } else {
                Ok((
                    BinlogValue::Value(Value::Bytes((1900 + y as i32).to_string().into_bytes())),
                    1,
                ))
            }
        }
        MYSQL_TYPE_NEWDATE | MYSQL_TYPE_DATE => {
            let b = need(3)?;
            let tmp = (b[0] as u32) | ((b[1] as u32) << 8) | ((b[2] as u32) << 16);
            let d = (tmp & 31) as u8;
            let m = ((tmp >> 5) & 15) as u8;
            let y = (tmp >> 9) as u16;
            Ok((BinlogValue::Value(Value::Date(y, m, d, 0, 0, 0, 0)), 3))
        }
        MYSQL_TYPE_BIT => {
            if col_meta.len() < 2 {
                return Err(anyhow!("Missing MYSQL_TYPE_BIT metadata"));
            }
            let nbits = (col_meta[1] as usize) * 8 + (col_meta[0] as usize);
            let nbytes = nbits.div_ceil(8);
            let b = need(nbytes)?;
            Ok((BinlogValue::Value(Value::Bytes(b.to_vec())), nbytes))
        }
        MYSQL_TYPE_NEWDECIMAL => {
            if col_meta.len() < 2 {
                return Err(anyhow!("Missing MYSQL_TYPE_NEWDECIMAL metadata"));
            }
            let (dec_str, nbytes) =
                decode_mysql_binary_decimal(buf, col_meta[0] as usize, col_meta[1] as usize)?;
            Ok((BinlogValue::Value(Value::Bytes(dec_str.into_bytes())), nbytes))
        }
        MYSQL_TYPE_ENUM => {
            if col_meta.len() < 2 {
                return Err(anyhow!("Missing MYSQL_TYPE_ENUM metadata"));
            }
            match col_meta[1] {
                1 => {
                    let v = need(1)?[0];
                    Ok((BinlogValue::Value(Value::Int(v as i64)), 1))
                }
                2 => {
                    let b = need(2)?;
                    Ok((
                        BinlogValue::Value(Value::Int(u16::from_le_bytes(b.try_into().unwrap()) as i64)),
                        2,
                    ))
                }
                other => Err(anyhow!("Unknown MYSQL_TYPE_ENUM pack len {}", other)),
            }
        }
        MYSQL_TYPE_SET => {
            if col_meta.len() < 2 {
                return Err(anyhow!("Missing MYSQL_TYPE_SET metadata"));
            }
            let nbytes = col_meta[1] as usize;
            let b = need(nbytes)?;
            Ok((BinlogValue::Value(Value::Bytes(b.to_vec())), nbytes))
        }
        MYSQL_TYPE_TINY_BLOB
        | MYSQL_TYPE_MEDIUM_BLOB
        | MYSQL_TYPE_LONG_BLOB
        | MYSQL_TYPE_BLOB
        | MYSQL_TYPE_GEOMETRY => {
            let len_bytes = *col_meta.first().unwrap_or(&0) as usize;
            let nbytes = match len_bytes {
                1 => need(1)?[0] as usize,
                2 => u16::from_le_bytes(need(2)?.try_into().unwrap()) as usize,
                3 => {
                    let b = need(3)?;
                    (b[0] as usize) | ((b[1] as usize) << 8) | ((b[2] as usize) << 16)
                }
                4 => u32::from_le_bytes(need(4)?.try_into().unwrap()) as usize,
                other => return Err(anyhow!("Unknown BLOB/GEOMETRY length prefix {}", other)),
            };
            let payload = need(len_bytes + nbytes)?;
            Ok((
                BinlogValue::Value(Value::Bytes(payload[len_bytes..].to_vec())),
                len_bytes + nbytes,
            ))
        }
        MYSQL_TYPE_VARCHAR | MYSQL_TYPE_VAR_STRING => {
            if col_meta.len() < 2 {
                return Err(anyhow!("Missing VARCHAR metadata"));
            }
            let type_len = (col_meta[0] as u16 | ((col_meta[1] as u16) << 8)) as usize;
            let (len_bytes, nbytes) = if type_len < 256 {
                (1usize, need(1)?[0] as usize)
            } else {
                (2usize, u16::from_le_bytes(need(2)?.try_into().unwrap()) as usize)
            };
            let payload = need(len_bytes + nbytes)?;
            Ok((
                BinlogValue::Value(Value::Bytes(payload[len_bytes..].to_vec())),
                len_bytes + nbytes,
            ))
        }
        MYSQL_TYPE_STRING => {
            let (len_bytes, nbytes) = if string_len < 256 {
                (1usize, need(1)?[0] as usize)
            } else {
                (2usize, u16::from_le_bytes(need(2)?.try_into().unwrap()) as usize)
            };
            let payload = need(len_bytes + nbytes)?;
            Ok((
                BinlogValue::Value(Value::Bytes(payload[len_bytes..].to_vec())),
                len_bytes + nbytes,
            ))
        }
        MYSQL_TYPE_JSON => {
            let nbytes = u32::from_le_bytes(need(4)?.try_into().unwrap()) as usize;
            let payload = need(4 + nbytes)?;
            if is_partial_json {
                return Err(anyhow!(
                    "Unsupported MySQL binlog PARTIAL_JSON (JsonDiff): disable binlog_row_value_options=PARTIAL_JSON on source"
                ));
            }
            let jv = decode_raw_jsonb_bytes(&payload[4..])?;
            let json_bytes = serde_json::to_vec(&jv)?;
            Ok((BinlogValue::Value(Value::Bytes(json_bytes)), 4 + nbytes))
        }
        other => Err(anyhow!(
            "Unsupported MySQL binlog column type {:?} in raw TIME-safe row decoder",
            other
        )),
    }
}

fn decode_raw_single_row(
    data: &mut &[u8],
    ordinals: &[usize],
    have_shared_image: bool,
    tme: &TableMapEvent<'_>,
) -> Result<BinlogRow> {
    let mut partial_json_bits: Vec<bool> = Vec::new();
    let mut partial_json_idx = 0usize;
    if have_shared_image {
        let (value_options, used) = read_lenenc_u64(data)?;
        *data = &data[used..];
        if (value_options & 1) != 0 {
            let json_cnt = tme.json_column_count();
            let p_len = json_cnt.div_ceil(8);
            if data.len() < p_len {
                return Err(anyhow!("Truncated PARTIAL_JSON bitmap in RowsEvent"));
            }
            let raw_bits = &data[..p_len];
            *data = &data[p_len..];
            for i in 0..json_cnt {
                partial_json_bits.push(((raw_bits[i / 8] >> (i % 8)) & 1) != 0);
            }
        }
    }

    let null_len = ordinals.len().div_ceil(8);
    if data.len() < null_len {
        return Err(anyhow!("Truncated row null bitmap in RowsEvent"));
    }
    let null_bytes = &data[..null_len];
    *data = &data[null_len..];

    let mut values: Vec<Option<BinlogValue<'static>>> = Vec::with_capacity(ordinals.len());
    for (img_idx, &col_ord) in ordinals.iter().enumerate() {
        let col_type = tme
            .get_column_type(col_ord)
            .map_err(|e| anyhow!("Bad TableMapEvent column type at {}: {}", col_ord, e))?
            .ok_or_else(|| anyhow!("Missing TableMapEvent column type at {}", col_ord))?;
        let is_partial = if col_type == ColumnType::MYSQL_TYPE_JSON && !partial_json_bits.is_empty()
        {
            let flag = partial_json_bits.get(partial_json_idx).copied().unwrap_or(false);
            partial_json_idx += 1;
            flag
        } else {
            false
        };
        let is_null = ((null_bytes[img_idx / 8] >> (img_idx % 8)) & 1) != 0;
        if is_null {
            values.push(Some(BinlogValue::Value(Value::NULL)));
        } else {
            let col_meta = tme.get_column_metadata(col_ord).unwrap_or(&[]);
            let (val, used) = decode_raw_binlog_cell(col_type, col_meta, is_partial, data)?;
            *data = &data[used..];
            values.push(Some(val));
        }
    }
    let empty_cols: Arc<[mysql_async::Column]> = Vec::new().into_boxed_slice().into();
    Ok(BinlogRow::new(values, empty_cols))
}

fn table_has_time_column(tme: &TableMapEvent<'_>, num_table_cols: usize) -> bool {
    (0..num_table_cols).any(|i| {
        matches!(
            tme.get_column_type(i),
            Ok(Some(ColumnType::MYSQL_TYPE_TIME | ColumnType::MYSQL_TYPE_TIME2))
        )
    })
}

pub(super) fn decode_rows_event_pairs(
    rows_ev: &RowsEventData<'_>,
    tme: &TableMapEvent<'_>,
    before_ordinals: Option<&[usize]>,
    after_ordinals: Option<&[usize]>,
    num_table_cols: usize,
) -> Result<Vec<(Option<BinlogRow>, Option<BinlogRow>)>> {
    if !table_has_time_column(tme, num_table_cols) {
        let mut pairs = Vec::new();
        for pair_res in rows_ev.rows(tme) {
            pairs.push(pair_res.map_err(|e| anyhow!("{}", e))?);
        }
        return Ok(pairs);
    }

    let have_shared_image = matches!(rows_ev, RowsEventData::PartialUpdateRowsEvent(_));
    let mut cursor = rows_ev.rows_data();
    let mut pairs = Vec::new();
    while !cursor.is_empty() {
        let before = if let Some(b_ords) = before_ordinals {
            Some(decode_raw_single_row(&mut cursor, b_ords, false, tme)?)
        } else {
            None
        };
        let after = if let Some(a_ords) = after_ordinals {
            Some(decode_raw_single_row(
                &mut cursor,
                a_ords,
                have_shared_image,
                tme,
            )?)
        } else {
            None
        };
        pairs.push((before, after));
    }
    Ok(pairs)
}
