use anyhow::{anyhow, Result};
use mongodb::bson::{doc, Bson, Document};
use std::collections::BTreeMap;
use rustcdc_protocol::{CellValue, RowRecord};
use rustcdc_schema::TableSchema;

struct ByteCounter(u64);

impl std::io::Write for ByteCounter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0 = self.0.saturating_add(buf.len() as u64);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

pub(crate) fn bson_doc_byte_len(doc: &Document) -> u64 {
    let mut counter = ByteCounter(0);
    let _ = doc.to_writer(&mut counter);
    counter.0
}

/// Recursively converts `serde_json::Value` to `Bson`, converting unsigned integers exceeding
/// `i64::MAX` into `Bson::Decimal128` so serialization never fails with `UnsignedIntegerExceededRange`.
pub fn json_value_to_bson(val: &serde_json::Value) -> Result<Bson> {
    match val {
        serde_json::Value::Null => Ok(Bson::Null),
        serde_json::Value::Bool(b) => Ok(Bson::Boolean(*b)),
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Ok(Bson::Int64(i))
            } else if let Some(u) = n.as_u64() {
                if u <= i64::MAX as u64 {
                    Ok(Bson::Int64(u as i64))
                } else if let Ok(dec) = u.to_string().parse::<mongodb::bson::Decimal128>() {
                    Ok(Bson::Decimal128(dec))
                } else {
                    Ok(Bson::String(u.to_string()))
                }
            } else if let Some(f) = n.as_f64() {
                Ok(Bson::Double(f))
            } else {
                Ok(Bson::String(n.to_string()))
            }
        }
        serde_json::Value::String(s) => Ok(Bson::String(s.clone())),
        serde_json::Value::Array(arr) => {
            let mut out = Vec::with_capacity(arr.len());
            for item in arr {
                out.push(json_value_to_bson(item)?);
            }
            Ok(Bson::Array(out))
        }
        serde_json::Value::Object(map) => {
            let mut d = Document::new();
            for (k, v) in map {
                d.insert(k.clone(), json_value_to_bson(v)?);
            }
            Ok(Bson::Document(d))
        }
    }
}

pub fn bson_to_cell(val: &Bson) -> CellValue {
    match val {
        Bson::Null | Bson::Undefined => CellValue::Null,
        Bson::Boolean(b) => CellValue::Bool(*b),
        Bson::Int32(i) => CellValue::Int(*i as i64),
        Bson::Int64(i) => CellValue::Int(*i),
        Bson::Double(f) => CellValue::Float(*f),
        Bson::Decimal128(d) => CellValue::Decimal(d.to_string()),
        Bson::String(s) => CellValue::String(s.clone()),
        Bson::ObjectId(oid) => CellValue::String(oid.to_hex()),
        Bson::DateTime(dt) => {
            let ms = dt.timestamp_millis();
            if let Some(cdt) = chrono::DateTime::from_timestamp_millis(ms) {
                CellValue::String(cdt.to_rfc3339_opts(chrono::SecondsFormat::Millis, true))
            } else {
                CellValue::Int(ms)
            }
        }
        Bson::Binary(bin) => CellValue::Bytes(bin.bytes.clone()),
        Bson::Array(arr) => CellValue::Array(arr.iter().map(bson_to_cell).collect()),
        Bson::Document(doc) => {
            let mut map = BTreeMap::new();
            for (k, v) in doc {
                map.insert(k.clone(), bson_to_cell(v));
            }
            CellValue::Map(map)
        }
        other => CellValue::String(other.to_string()),
    }
}

pub fn cell_to_bson(val: &CellValue) -> Result<Bson> {
    match val {
        CellValue::Null => Ok(Bson::Null),
        CellValue::Bool(b) => Ok(Bson::Boolean(*b)),
        CellValue::Int(i) => Ok(Bson::Int64(*i)),
        CellValue::UInt(u) => {
            if *u <= i64::MAX as u64 {
                Ok(Bson::Int64(*u as i64))
            } else if let Ok(dec) = u.to_string().parse::<mongodb::bson::Decimal128>() {
                Ok(Bson::Decimal128(dec))
            } else {
                Ok(Bson::String(u.to_string()))
            }
        }
        CellValue::Float(f) => Ok(Bson::Double(*f)),
        CellValue::Decimal(s) => Ok(s
            .trim()
            .parse::<mongodb::bson::Decimal128>()
            .map(Bson::Decimal128)
            .unwrap_or_else(|_| Bson::String(s.clone()))),
        CellValue::String(s) => Ok(Bson::String(s.clone())),
        CellValue::Bytes(b) => Ok(Bson::Binary(mongodb::bson::Binary {
            subtype: mongodb::bson::spec::BinarySubtype::Generic,
            bytes: b.clone(),
        })),
        CellValue::Json(j) => json_value_to_bson(j),
        CellValue::Array(items) => {
            let mut out = Vec::with_capacity(items.len());
            for item in items {
                out.push(cell_to_bson(item)?);
            }
            Ok(Bson::Array(out))
        }
        CellValue::Map(map) => {
            let mut d = Document::new();
            for (k, v) in map {
                d.insert(k.clone(), cell_to_bson(v)?);
            }
            Ok(Bson::Document(d))
        }
    }
}

/// Resolves whether 24-hex string `_id` values should be coerced into `Bson::ObjectId`.
/// Defaults to `false` so 24-digit string order IDs are NEVER silently mutated into ObjectIds,
/// unless explicitly enabled via `extra_config["parse_object_id"]` OR the target `_id` column schema
/// is introspected as `"objectId"`.
pub fn resolve_mongo_parse_object_id(
    extra_config: &BTreeMap<String, serde_json::Value>,
    target_schema: Option<&TableSchema>,
    primary_keys: &[String],
) -> bool {
    if let Some(v) = extra_config.get("parse_object_id") {
        if let Some(b) = v.as_bool() {
            return b;
        }
        if let Some(s) = v.as_str() {
            match s.trim().to_ascii_lowercase().as_str() {
                "true" | "1" | "yes" => return true,
                "false" | "0" | "no" => return false,
                _ => {}
            }
        }
    }
    let single_is_id = primary_keys.is_empty()
        || (primary_keys.len() == 1 && primary_keys[0] == "_id");
    if !single_is_id {
        return false;
    }
    target_schema
        .and_then(|ts| ts.column("_id"))
        .is_some_and(|col| {
            col.raw_column_type.eq_ignore_ascii_case("objectId")
                || col.data_type.eq_ignore_ascii_case("objectId")
        })
}

/// Converts a `_id` cell back to `Bson::ObjectId` when it is a canonical 24-hex ObjectId string
/// (when enabled), preventing string-vs-ObjectId key mismatches on MongoDB upserts/deletes.
pub fn cell_to_mongo_id_bson(val: &CellValue, parse_object_id: bool) -> Result<Bson> {
    if parse_object_id {
        if let CellValue::String(s) = val {
            if s.len() == 24 && s.bytes().all(|b| b.is_ascii_hexdigit()) {
                if let Ok(oid) = mongodb::bson::oid::ObjectId::parse_str(s) {
                    return Ok(Bson::ObjectId(oid));
                }
            }
        }
    }
    cell_to_bson(val)
}

/// Builds a MongoDB document `_id` BSON value supporting both single and composite primary keys.
pub fn build_mongo_doc_id(
    row: &RowRecord,
    primary_keys: &[String],
    parse_object_id: bool,
) -> Result<Option<Bson>> {
    if primary_keys.len() > 1 {
        let mut id_doc = Document::new();
        let mut any_non_null = false;
        for pk in primary_keys {
            let val = row.get(pk).unwrap_or(&CellValue::Null);
            if !val.is_null() {
                any_non_null = true;
            }
            id_doc.insert(pk.clone(), cell_to_bson(val)?);
        }
        return Ok(if any_non_null {
            Some(Bson::Document(id_doc))
        } else {
            None
        });
    }
    let single_pk = primary_keys.first().map(String::as_str).unwrap_or("_id");
    let cell = row
        .get(single_pk)
        .filter(|v| !v.is_null())
        .or_else(|| row.get("_id").filter(|v| !v.is_null()));
    match cell {
        Some(v) => Ok(Some(cell_to_mongo_id_bson(v, parse_object_id)?)),
        None => Ok(None),
    }
}

/// Converts a row into a MongoDB write document with consistent `_id` normalization:
/// - Applies `build_mongo_doc_id` (ObjectId hex parsing and composite PK `_id` construction)
/// - Strips `_id` when it is `None`/`Null` so MongoDB auto-generates `_id` without E11000 `{ _id: null }` collisions.
pub fn prepare_mongo_write_doc(
    row: &RowRecord,
    primary_keys: &[String],
    parse_object_id: bool,
) -> Result<(Document, Option<Bson>)> {
    let key_val = build_mongo_doc_id(row, primary_keys, parse_object_id)?;
    let mut doc = row_to_doc(row)?;
    match &key_val {
        Some(kv) => {
            doc.insert("_id", kv.clone());
        }
        None => {
            doc.remove("_id");
        }
    }
    Ok((doc, key_val))
}

/// Looks up a field or dot-separated nested path (e.g. `user.profile.city`) inside a BSON Document.
pub fn get_bson_path<'a>(doc: &'a Document, path: &str) -> Option<&'a Bson> {
    if let Some(direct) = doc.get(path) {
        return Some(direct);
    }
    let mut cur_doc = doc;
    let parts: Vec<&str> = path.split('.').filter(|s| !s.is_empty()).collect();
    if parts.is_empty() {
        return None;
    }
    for (idx, part) in parts.iter().enumerate() {
        let val = cur_doc.get(*part)?;
        if idx + 1 == parts.len() {
            return Some(val);
        }
        match val {
            Bson::Document(sub) => cur_doc = sub,
            _ => return None,
        }
    }
    None
}

/// Inserts a BSON value into a nested document structure when `path` contains dots (e.g. `user.name`).
pub fn insert_nested_bson_path(doc: &mut Document, path: &str, val: Bson) {
    if !path.contains('.') {
        doc.insert(path.to_string(), val);
        return;
    }
    let parts: Vec<&str> = path.split('.').filter(|s| !s.is_empty()).collect();
    if parts.len() <= 1 {
        doc.insert(path.to_string(), val);
        return;
    }
    let mut cur = doc;
    for seg in &parts[..parts.len() - 1] {
        let needs_doc = !matches!(cur.get(*seg), Some(Bson::Document(_)));
        if needs_doc {
            cur.insert((*seg).to_string(), Bson::Document(Document::new()));
        }
        if let Some(Bson::Document(sub)) = cur.get_mut(*seg) {
            cur = sub;
        } else {
            return;
        }
    }
    cur.insert(parts[parts.len() - 1].to_string(), val);
}

pub fn doc_to_row(doc: &Document, columns: &[String]) -> RowRecord {
    if columns.is_empty() {
        let mut cols = Vec::with_capacity(doc.len());
        let mut vals = Vec::with_capacity(doc.len());
        for (k, v) in doc {
            cols.push(k.clone());
            vals.push(bson_to_cell(v));
        }
        return RowRecord {
            columns: cols,
            values: vals,
        };
    }
    let vals = columns
        .iter()
        .map(|c| get_bson_path(doc, c).map(bson_to_cell).unwrap_or(CellValue::Null))
        .collect();
    RowRecord {
        columns: columns.to_vec(),
        values: vals,
    }
}

pub fn row_to_doc(row: &RowRecord) -> Result<Document> {
    let mut d = Document::new();
    for (c, v) in row.columns.iter().zip(row.values.iter()) {
        insert_nested_bson_path(&mut d, c, cell_to_bson(v)?);
    }
    Ok(d)
}

fn bson_type_name(val: &Bson) -> &'static str {
    match val {
        Bson::Boolean(_) => "bool",
        Bson::Int32(_) => "int",
        Bson::Int64(_) => "long",
        Bson::Double(_) => "double",
        Bson::Decimal128(_) => "decimal",
        Bson::ObjectId(_) => "objectId",
        Bson::DateTime(_) => "date",
        Bson::Binary(_) => "binData",
        Bson::Array(_) => "array",
        Bson::Document(_) => "object",
        _ => "string",
    }
}

fn collect_mongo_doc_fields(
    prefix: &str,
    doc: &Document,
    depth: usize,
    out: &mut BTreeMap<String, String>,
) {
    const MAX_DEPTH: usize = 5;
    for (k, v) in doc {
        if matches!(v, Bson::Null | Bson::Undefined) {
            continue;
        }
        let full_key = if prefix.is_empty() {
            k.clone()
        } else {
            format!("{}.{}", prefix, k)
        };
        out.entry(full_key.clone())
            .or_insert_with(|| bson_type_name(v).to_string());
        if let Bson::Document(sub) = v {
            if depth < MAX_DEPTH && !sub.is_empty() {
                collect_mongo_doc_fields(&full_key, sub, depth + 1, out);
            }
        }
    }
}

/// Samples actual field BSON types (including `_id` and recursively flattened nested sub-document
/// paths up to depth 5) from documents, only falling back to `"objectId"` for `_id` when unseen.
pub(crate) fn infer_mongo_field_types(docs: &[Document]) -> BTreeMap<String, String> {
    let mut field_types: BTreeMap<String, String> = BTreeMap::new();
    for d in docs {
        collect_mongo_doc_fields("", d, 0, &mut field_types);
    }
    field_types
        .entry("_id".to_string())
        .or_insert_with(|| "objectId".to_string());
    field_types
}

pub(crate) fn parse_filter_doc(filter: Option<&str>) -> Result<Document> {
    let Some(raw) = filter.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(doc! {});
    };
    let val: serde_json::Value = serde_json::from_str(raw)
        .map_err(|e| anyhow!("MongoDB filter must be valid JSON document: {}", e))?;
    match json_value_to_bson(&val)? {
        Bson::Document(d) => Ok(d),
        _ => Err(anyhow!("MongoDB filter must be a JSON object")),
    }
}
