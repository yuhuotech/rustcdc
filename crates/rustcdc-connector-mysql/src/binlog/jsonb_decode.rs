use super::value_decode::decode_mysql_binary_decimal;
use anyhow::{anyhow, Result};
use mysql_async::binlog::jsonb;
use mysql_async::consts::ColumnType;

/// Decodes a MySQL JSONB `OpaqueValue` into a `serde_json::Value` instead of failing with
/// `JsonbToJsonError::Opaque` (CORE-P0-11).
fn decode_jsonb_opaque(col_type: ColumnType, raw: &[u8]) -> Result<serde_json::Value> {
    match col_type {
        ColumnType::MYSQL_TYPE_DATE | ColumnType::MYSQL_TYPE_NEWDATE if raw.len() == 8 => {
            let packed = i64::from_le_bytes(raw.try_into().unwrap());
            let ymdhms = packed.unsigned_abs() >> 24;
            let ymd = ymdhms >> 17;
            let ym = ymd >> 5;
            let day = (ymd & 0x1F) as u8;
            let mon = (ym % 13) as u8;
            let year = (ym / 13) as u16;
            Ok(serde_json::Value::String(format!(
                "{:04}-{:02}-{:02}",
                year, mon, day
            )))
        }
        ColumnType::MYSQL_TYPE_DATETIME
        | ColumnType::MYSQL_TYPE_DATETIME2
        | ColumnType::MYSQL_TYPE_TIMESTAMP
        | ColumnType::MYSQL_TYPE_TIMESTAMP2
            if raw.len() == 8 =>
        {
            let packed = i64::from_le_bytes(raw.try_into().unwrap());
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
            if usec == 0 {
                Ok(serde_json::Value::String(format!(
                    "{:04}-{:02}-{:02} {:02}:{:02}:{:02}",
                    year, mon, day, hour, min, sec
                )))
            } else {
                Ok(serde_json::Value::String(format!(
                    "{:04}-{:02}-{:02} {:02}:{:02}:{:02}.{:06}",
                    year, mon, day, hour, min, sec, usec
                )))
            }
        }
        ColumnType::MYSQL_TYPE_TIME | ColumnType::MYSQL_TYPE_TIME2 if raw.len() == 8 => {
            let packed = i64::from_le_bytes(raw.try_into().unwrap());
            let neg = packed < 0;
            let abs = packed.unsigned_abs();
            let usec = (abs & 0xFF_FFFF) as u32;
            let hms = abs >> 24;
            let total_h = ((hms >> 12) & 0x3FF) as u32;
            let min = ((hms >> 6) & 0x3F) as u8;
            let sec = (hms & 0x3F) as u8;
            let sign = if neg { "-" } else { "" };
            if usec == 0 {
                Ok(serde_json::Value::String(format!(
                    "{}{:02}:{:02}:{:02}",
                    sign, total_h, min, sec
                )))
            } else {
                Ok(serde_json::Value::String(format!(
                    "{}{:02}:{:02}:{:02}.{:06}",
                    sign, total_h, min, sec, usec
                )))
            }
        }
        ColumnType::MYSQL_TYPE_NEWDECIMAL | ColumnType::MYSQL_TYPE_DECIMAL if raw.len() >= 2 => {
            let precision = raw[0] as usize;
            let scale = raw[1] as usize;
            let (dec_str, _) = decode_mysql_binary_decimal(&raw[2..], precision, scale)?;
            if let Ok(num) = serde_json::from_str::<serde_json::Number>(&dec_str) {
                Ok(serde_json::Value::Number(num))
            } else {
                Ok(serde_json::Value::String(dec_str))
            }
        }
        _ => {
            if !raw.contains(&0) {
                if let Ok(s) = std::str::from_utf8(raw) {
                    return Ok(serde_json::Value::String(s.to_string()));
                }
            }
            Ok(serde_json::Value::String(hex::encode(raw)))
        }
    }
}

#[cfg(test)]
pub(crate) const MAX_JSONB_DEPTH: usize = 128;
#[cfg(not(test))]
const MAX_JSONB_DEPTH: usize = 128;

/// Recursively converts a MySQL binlog `jsonb::Value` into `serde_json::Value`, explicitly
/// decoding `Value::Opaque` (DATE/DATETIME/TIME/DECIMAL/binary/string) instead of failing.
pub fn jsonb_to_serde_value(jb: &jsonb::Value<'_>) -> Result<serde_json::Value> {
    jsonb_to_serde_value_depth(jb, 0)
}

pub(crate) fn jsonb_to_serde_value_depth(jb: &jsonb::Value<'_>, depth: usize) -> Result<serde_json::Value> {
    if depth > MAX_JSONB_DEPTH {
        return Err(anyhow!(
            "JSONB nesting depth exceeds maximum limit ({})",
            MAX_JSONB_DEPTH
        ));
    }
    match jb {
        jsonb::Value::Null => Ok(serde_json::Value::Null),
        jsonb::Value::Bool(b) => Ok(serde_json::Value::Bool(*b)),
        jsonb::Value::I16(x) => Ok(serde_json::Value::from(*x)),
        jsonb::Value::U16(x) => Ok(serde_json::Value::from(*x)),
        jsonb::Value::I32(x) => Ok(serde_json::Value::from(*x)),
        jsonb::Value::U32(x) => Ok(serde_json::Value::from(*x)),
        jsonb::Value::I64(x) => Ok(serde_json::Value::from(*x)),
        jsonb::Value::U64(x) => Ok(serde_json::Value::from(*x)),
        jsonb::Value::F64(x) => Ok(serde_json::Number::from_f64(*x)
            .map(serde_json::Value::Number)
            .unwrap_or(serde_json::Value::Null)),
        jsonb::Value::String(s) => {
            let txt = std::str::from_utf8(s.str_raw())
                .map_err(|e| anyhow!("JSONB string contains invalid UTF-8: {}", e))?;
            Ok(serde_json::Value::String(txt.to_string()))
        }
        jsonb::Value::SmallArray(arr) => {
            let mut items = Vec::with_capacity(arr.element_count() as usize);
            for elem in arr.iter() {
                let v = elem.map_err(|e| anyhow!("Invalid JSONB small array element: {}", e))?;
                items.push(jsonb_to_serde_value_depth(&v, depth + 1)?);
            }
            Ok(serde_json::Value::Array(items))
        }
        jsonb::Value::LargeArray(arr) => {
            let mut items = Vec::with_capacity(arr.element_count() as usize);
            for elem in arr.iter() {
                let v = elem.map_err(|e| anyhow!("Invalid JSONB large array element: {}", e))?;
                items.push(jsonb_to_serde_value_depth(&v, depth + 1)?);
            }
            Ok(serde_json::Value::Array(items))
        }
        jsonb::Value::SmallObject(obj) => {
            let mut map = serde_json::Map::with_capacity(obj.element_count() as usize);
            for entry in obj.iter() {
                let (k, v) =
                    entry.map_err(|e| anyhow!("Invalid JSONB small object entry: {}", e))?;
                let key = std::str::from_utf8(k.value_raw())
                    .map_err(|e| anyhow!("JSONB object key invalid UTF-8: {}", e))?
                    .to_string();
                map.insert(key, jsonb_to_serde_value_depth(&v, depth + 1)?);
            }
            Ok(serde_json::Value::Object(map))
        }
        jsonb::Value::LargeObject(obj) => {
            let mut map = serde_json::Map::with_capacity(obj.element_count() as usize);
            for entry in obj.iter() {
                let (k, v) =
                    entry.map_err(|e| anyhow!("Invalid JSONB large object entry: {}", e))?;
                let key = std::str::from_utf8(k.value_raw())
                    .map_err(|e| anyhow!("JSONB object key invalid UTF-8: {}", e))?
                    .to_string();
                map.insert(key, jsonb_to_serde_value_depth(&v, depth + 1)?);
            }
            Ok(serde_json::Value::Object(map))
        }
        jsonb::Value::Opaque(op) => decode_jsonb_opaque(op.value_type(), op.data_raw()),
    }
}

fn read_jsonb_varlen(buf: &[u8]) -> Result<(usize, usize)> {
    let mut val = 0usize;
    let mut shift = 0u32;
    for (idx, &b) in buf.iter().take(5).enumerate() {
        val |= ((b & 0x7F) as usize) << shift;
        if (b & 0x80) == 0 {
            return Ok((val, idx + 1));
        }
        shift += 7;
    }
    Err(anyhow!("Invalid or truncated JSONB varlen"))
}

fn decode_raw_jsonb_typed(type_byte: u8, buf: &[u8], depth: usize) -> Result<serde_json::Value> {
    if depth > MAX_JSONB_DEPTH {
        return Err(anyhow!(
            "JSONB nesting depth exceeds maximum limit ({})",
            MAX_JSONB_DEPTH
        ));
    }
    match type_byte {
        0x00 | 0x01 => {
            // SmallObject (2B offsets) / LargeObject (4B offsets)
            let is_large = type_byte == 0x01;
            let ofs_sz = if is_large { 4usize } else { 2usize };
            if buf.len() < ofs_sz * 2 {
                return Err(anyhow!("Truncated JSONB object header"));
            }
            let read_ofs = |s: &[u8]| -> usize {
                if is_large {
                    u32::from_le_bytes(s[0..4].try_into().unwrap()) as usize
                } else {
                    u16::from_le_bytes(s[0..2].try_into().unwrap()) as usize
                }
            };
            let elem_cnt = read_ofs(&buf[0..ofs_sz]);
            let byte_sz = read_ofs(&buf[ofs_sz..ofs_sz * 2]);
            if byte_sz > buf.len() {
                return Err(anyhow!("JSONB object size overflow"));
            }
            let obj_buf = &buf[..byte_sz];
            let key_entry_sz = ofs_sz + 2;
            let val_entry_sz = ofs_sz + 1;
            let keys_base = ofs_sz * 2;
            let vals_base = elem_cnt
                .checked_mul(key_entry_sz)
                .and_then(|n| keys_base.checked_add(n))
                .ok_or_else(|| anyhow!("JSONB object header overflow"))?;
            let header_end = elem_cnt
                .checked_mul(val_entry_sz)
                .and_then(|n| vals_base.checked_add(n))
                .ok_or_else(|| anyhow!("JSONB object header overflow"))?;
            if header_end > obj_buf.len() {
                return Err(anyhow!("JSONB object header exceeds payload"));
            }
            let mut map = serde_json::Map::with_capacity(elem_cnt);
            for i in 0..elem_cnt {
                let ke = keys_base + i * key_entry_sz;
                let k_ofs = read_ofs(&obj_buf[ke..ke + ofs_sz]);
                let k_len =
                    u16::from_le_bytes(obj_buf[ke + ofs_sz..ke + ofs_sz + 2].try_into().unwrap())
                        as usize;
                let Some(k_end) = k_ofs.checked_add(k_len) else {
                    return Err(anyhow!("JSONB key offset overflow"));
                };
                if k_ofs < header_end || k_end > obj_buf.len() {
                    return Err(anyhow!("JSONB key offset out of bounds"));
                }
                let key = std::str::from_utf8(&obj_buf[k_ofs..k_end])
                    .map_err(|e| anyhow!("JSONB object key invalid UTF-8: {}", e))?
                    .to_string();
                let ve = vals_base + i * val_entry_sz;
                let v_type = obj_buf[ve];
                let inlined = matches!(v_type, 0x04..=0x06)
                    || (is_large && matches!(v_type, 0x07 | 0x08));
                let val = if inlined {
                    decode_raw_jsonb_typed(v_type, &obj_buf[ve + 1..ve + val_entry_sz], depth + 1)?
                } else {
                    let v_ofs = read_ofs(&obj_buf[ve + 1..ve + 1 + ofs_sz]);
                    if v_ofs < header_end || v_ofs > obj_buf.len() {
                        return Err(anyhow!("JSONB value offset out of bounds"));
                    }
                    decode_raw_jsonb_typed(v_type, &obj_buf[v_ofs..], depth + 1)?
                };
                map.insert(key, val);
            }
            Ok(serde_json::Value::Object(map))
        }
        0x02 | 0x03 => {
            // SmallArray / LargeArray
            let is_large = type_byte == 0x03;
            let ofs_sz = if is_large { 4usize } else { 2usize };
            if buf.len() < ofs_sz * 2 {
                return Err(anyhow!("Truncated JSONB array header"));
            }
            let read_ofs = |s: &[u8]| -> usize {
                if is_large {
                    u32::from_le_bytes(s[0..4].try_into().unwrap()) as usize
                } else {
                    u16::from_le_bytes(s[0..2].try_into().unwrap()) as usize
                }
            };
            let elem_cnt = read_ofs(&buf[0..ofs_sz]);
            let byte_sz = read_ofs(&buf[ofs_sz..ofs_sz * 2]);
            if byte_sz > buf.len() {
                return Err(anyhow!("JSONB array size overflow"));
            }
            let arr_buf = &buf[..byte_sz];
            let val_entry_sz = ofs_sz + 1;
            let vals_base = ofs_sz * 2;
            let header_end = elem_cnt
                .checked_mul(val_entry_sz)
                .and_then(|n| vals_base.checked_add(n))
                .ok_or_else(|| anyhow!("JSONB array header overflow"))?;
            if header_end > arr_buf.len() {
                return Err(anyhow!("JSONB array header exceeds payload"));
            }
            let mut items = Vec::with_capacity(elem_cnt);
            for i in 0..elem_cnt {
                let ve = vals_base + i * val_entry_sz;
                let v_type = arr_buf[ve];
                let inlined = matches!(v_type, 0x04..=0x06)
                    || (is_large && matches!(v_type, 0x07 | 0x08));
                let val = if inlined {
                    decode_raw_jsonb_typed(v_type, &arr_buf[ve + 1..ve + val_entry_sz], depth + 1)?
                } else {
                    let v_ofs = read_ofs(&arr_buf[ve + 1..ve + 1 + ofs_sz]);
                    if v_ofs < header_end || v_ofs > arr_buf.len() {
                        return Err(anyhow!("JSONB array value offset out of bounds"));
                    }
                    decode_raw_jsonb_typed(v_type, &arr_buf[v_ofs..], depth + 1)?
                };
                items.push(val);
            }
            Ok(serde_json::Value::Array(items))
        }
        0x04 => match buf.first().copied() {
            Some(0x00) => Ok(serde_json::Value::Null),
            Some(0x01) => Ok(serde_json::Value::Bool(true)),
            Some(0x02) => Ok(serde_json::Value::Bool(false)),
            other => Err(anyhow!("Unknown JSONB literal {:?}", other)),
        },
        0x05 if buf.len() >= 2 => {
            Ok(serde_json::Value::from(i16::from_le_bytes(buf[0..2].try_into().unwrap())))
        }
        0x06 if buf.len() >= 2 => {
            Ok(serde_json::Value::from(u16::from_le_bytes(buf[0..2].try_into().unwrap())))
        }
        0x07 if buf.len() >= 4 => {
            Ok(serde_json::Value::from(i32::from_le_bytes(buf[0..4].try_into().unwrap())))
        }
        0x08 if buf.len() >= 4 => {
            Ok(serde_json::Value::from(u32::from_le_bytes(buf[0..4].try_into().unwrap())))
        }
        0x09 if buf.len() >= 8 => {
            Ok(serde_json::Value::from(i64::from_le_bytes(buf[0..8].try_into().unwrap())))
        }
        0x0A if buf.len() >= 8 => {
            Ok(serde_json::Value::from(u64::from_le_bytes(buf[0..8].try_into().unwrap())))
        }
        0x0B if buf.len() >= 8 => {
            let f = f64::from_le_bytes(buf[0..8].try_into().unwrap());
            Ok(serde_json::Number::from_f64(f)
                .map(serde_json::Value::Number)
                .unwrap_or(serde_json::Value::Null))
        }
        0x0C => {
            let (slen, vlen) = read_jsonb_varlen(buf)?;
            if buf.len() < vlen + slen {
                return Err(anyhow!("Truncated JSONB string"));
            }
            let txt = std::str::from_utf8(&buf[vlen..vlen + slen])
                .map_err(|e| anyhow!("JSONB string invalid UTF-8: {}", e))?;
            Ok(serde_json::Value::String(txt.to_string()))
        }
        0x0F => {
            if buf.is_empty() {
                return Err(anyhow!("Truncated JSONB opaque type"));
            }
            let col_type = ColumnType::try_from(buf[0])
                .map_err(|e| anyhow!("Unknown JSONB opaque column type: {}", e))?;
            let (dlen, vlen) = read_jsonb_varlen(&buf[1..])?;
            let start = 1 + vlen;
            if buf.len() < start + dlen {
                return Err(anyhow!("Truncated JSONB opaque payload"));
            }
            decode_jsonb_opaque(col_type, &buf[start..start + dlen])
        }
        other => Err(anyhow!("Unknown or truncated JSONB type 0x{:02x}", other)),
    }
}

pub(crate) fn decode_raw_jsonb_bytes(bytes: &[u8]) -> Result<serde_json::Value> {
    if bytes.is_empty() {
        return Ok(serde_json::Value::Null);
    }
    decode_raw_jsonb_typed(bytes[0], &bytes[1..], 0)
}
