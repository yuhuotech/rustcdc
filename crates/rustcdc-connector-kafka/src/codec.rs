use anyhow::{anyhow, Result};
use chrono::Utc;
use serde_json::{Map, Value as JsonValue};
use rustcdc_protocol::{CellValue, ChangeEvent, DmlOp, RowRecord};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KafkaMessageFormat {
    Json,
    Debezium,
    Canal,
}

impl KafkaMessageFormat {
    pub fn from_opt(raw: Option<&str>) -> Self {
        match raw.map(str::trim).unwrap_or("json").to_ascii_lowercase().as_str() {
            "debezium" | "debezium_json" | "debezium-json" => Self::Debezium,
            "canal" | "canal_json" | "canal-json" => Self::Canal,
            _ => Self::Json,
        }
    }
}

fn json_obj_to_row(obj: &Map<String, JsonValue>) -> RowRecord {
    let mut columns = Vec::with_capacity(obj.len());
    let mut values = Vec::with_capacity(obj.len());
    for (k, v) in obj {
        columns.push(k.clone());
        values.push(CellValue::from_json_value(v.clone()));
    }
    RowRecord { columns, values }
}

/// Decodes a Kafka message payload into zero or more `ChangeEvent`s according to `format`.
pub fn decode_kafka_message(
    format: KafkaMessageFormat,
    default_ns: &str,
    topic: &str,
    payload: &[u8],
    event_ts_ms: i64,
) -> Result<Vec<ChangeEvent>> {
    let parsed: JsonValue = serde_json::from_slice(payload)
        .map_err(|e| anyhow!("invalid JSON payload on topic '{}': {}", topic, e))?;
    let now_ms = Utc::now().timestamp_millis();
    let ts = if event_ts_ms > 0 { event_ts_ms } else { now_ms };

    match format {
        KafkaMessageFormat::Json => {
            if parsed.is_null() {
                return Ok(Vec::new());
            }
            let obj = parsed
                .as_object()
                .ok_or_else(|| anyhow!("expected JSON object message on topic '{}'", topic))?;
            let (op, strip_op_key) = match obj.get("__op").and_then(|v| v.as_str()) {
                Some(s) if s.eq_ignore_ascii_case("delete") || s.eq_ignore_ascii_case("d") => {
                    (DmlOp::Delete, true)
                }
                Some(s) if s.eq_ignore_ascii_case("update") || s.eq_ignore_ascii_case("u") => {
                    (DmlOp::Update, true)
                }
                Some(s)
                    if s.eq_ignore_ascii_case("insert")
                        || s.eq_ignore_ascii_case("c")
                        || s.eq_ignore_ascii_case("r") =>
                {
                    (DmlOp::Insert, true)
                }
                _ if obj.get("__deleted").and_then(|v| v.as_bool()) == Some(true) => {
                    (DmlOp::Delete, false)
                }
                _ => (DmlOp::Insert, false),
            };
            let row = if strip_op_key {
                let mut filtered = Map::with_capacity(obj.len().saturating_sub(1));
                for (k, v) in obj {
                    if k != "__op" {
                        filtered.insert(k.clone(), v.clone());
                    }
                }
                json_obj_to_row(&filtered)
            } else {
                json_obj_to_row(obj)
            };
            Ok(vec![ChangeEvent {
                source_db: default_ns.to_string(),
                source_table: topic.to_string(),
                op,
                row,
                before_row: None,
                event_ts_ms: ts,
                read_ts_ms: now_ms,
            }])
        }
        KafkaMessageFormat::Debezium => {
            if parsed.is_null() {
                return Ok(Vec::new());
            }
            let root = parsed.get("payload").unwrap_or(&parsed);
            if root.is_null() {
                // Schema-wrapped tombstone: {"schema": {...}, "payload": null}
                return Ok(Vec::new());
            }
            let op_str = root.get("op").and_then(|v| v.as_str()).unwrap_or("c");
            if matches!(op_str, "m" | "t") {
                // Legitimate Debezium message ("m") and truncate ("t") events carry no row payload
                return Ok(Vec::new());
            }
            let op = match op_str {
                "d" => DmlOp::Delete,
                "u" => DmlOp::Update,
                _ => DmlOp::Insert,
            };
            let before = root.get("before").and_then(|v| v.as_object()).map(json_obj_to_row);
            let after = root.get("after").and_then(|v| v.as_object()).map(json_obj_to_row);
            let row = match op {
                DmlOp::Delete => before.clone().or(after).ok_or_else(|| {
                    anyhow!("Debezium delete envelope missing before/after on '{}'", topic)
                })?,
                _ => after.or_else(|| before.clone()).ok_or_else(|| {
                    anyhow!("Debezium envelope missing after/before on '{}'", topic)
                })?,
            };
            let ts_ms = root.get("ts_ms").and_then(|v| v.as_i64()).unwrap_or(ts);
            Ok(vec![ChangeEvent {
                source_db: default_ns.to_string(),
                source_table: topic.to_string(),
                op,
                row,
                before_row: before,
                event_ts_ms: ts_ms,
                read_ts_ms: now_ms,
            }])
        }
        KafkaMessageFormat::Canal => {
            if parsed.get("isDdl").and_then(|v| v.as_bool()).unwrap_or(false) {
                return Ok(Vec::new());
            }
            let type_str = parsed
                .get("type")
                .and_then(|v| v.as_str())
                .unwrap_or("INSERT")
                .to_ascii_uppercase();
            let op = match type_str.as_str() {
                "DELETE" => DmlOp::Delete,
                "UPDATE" => DmlOp::Update,
                _ => DmlOp::Insert,
            };
            let ts_ms = parsed.get("es").and_then(|v| v.as_i64()).unwrap_or(ts);
            let data = parsed
                .get("data")
                .and_then(|v| v.as_array())
                .cloned()
                .unwrap_or_default();
            let old = parsed
                .get("old")
                .and_then(|v| v.as_array())
                .cloned()
                .unwrap_or_default();
            let mut events = Vec::with_capacity(data.len());
            for (idx, item) in data.iter().enumerate() {
                if let Some(obj) = item.as_object() {
                    let before_row = old
                        .get(idx)
                        .and_then(|v| v.as_object())
                        .map(|old_obj| {
                            let mut merged = obj.clone();
                            for (k, v) in old_obj {
                                merged.insert(k.clone(), v.clone());
                            }
                            json_obj_to_row(&merged)
                        });
                    events.push(ChangeEvent {
                        source_db: default_ns.to_string(),
                        source_table: topic.to_string(),
                        op,
                        row: json_obj_to_row(obj),
                        before_row,
                        event_ts_ms: ts_ms,
                        read_ts_ms: now_ms,
                    });
                }
            }
            Ok(events)
        }
    }
}

fn encode_kafka_key(row: &RowRecord, key_columns: &[String]) -> Option<Vec<u8>> {
    if key_columns.is_empty() {
        return None;
    }
    let vals: Vec<Option<String>> = key_columns
        .iter()
        .map(|k| row.get(k).and_then(|v| v.to_display_string()))
        .collect();
    if vals.iter().all(|v| v.is_none()) {
        return None;
    }
    if vals.len() == 1 {
        return vals[0].as_ref().map(|s| s.as_bytes().to_vec());
    }
    // Preserve column positions and distinguish NULL from non-NULL / delimiter characters
    // so `(1, NULL)` never collides with `(NULL, 1)` or `("a|b", "c")` with `("a", "b|c")`.
    let mut out = String::new();
    for (idx, item) in vals.iter().enumerate() {
        if idx > 0 {
            out.push('|');
        }
        match item {
            None => out.push('\0'),
            Some(s) => {
                for ch in s.chars() {
                    match ch {
                        '\\' => out.push_str("\\\\"),
                        '|' => out.push_str("\\|"),
                        '\0' => out.push_str("\\0"),
                        other => out.push(other),
                    }
                }
            }
        }
    }
    Some(out.into_bytes())
}

/// Encodes a `(DmlOp, RowRecord)` into a Kafka message `(optional_key_bytes, payload_bytes)`.
pub fn encode_kafka_message(
    format: KafkaMessageFormat,
    op: DmlOp,
    row: &RowRecord,
    key_columns: &[String],
    topic: &str,
) -> Result<(Option<Vec<u8>>, Vec<u8>)> {
    encode_kafka_message_with_db(format, op, row, key_columns, "", topic)
}

/// Encodes a `(DmlOp, RowRecord)` with explicit source/target database metadata (used for Canal/Debezium envelopes).
pub fn encode_kafka_message_with_db(
    format: KafkaMessageFormat,
    op: DmlOp,
    row: &RowRecord,
    key_columns: &[String],
    database: &str,
    topic: &str,
) -> Result<(Option<Vec<u8>>, Vec<u8>)> {
    let key = encode_kafka_key(row, key_columns);

    let mut obj = Map::with_capacity(row.columns.len());
    for (c, v) in row.columns.iter().zip(row.values.iter()) {
        obj.insert(c.clone(), v.to_json_value());
    }
    let now_ms = Utc::now().timestamp_millis();
    let val_json = match format {
        KafkaMessageFormat::Debezium => {
            let op_code = match op {
                DmlOp::Insert => "c",
                DmlOp::Update => "u",
                DmlOp::Delete => "d",
            };
            let (before, after) = if op == DmlOp::Delete {
                (JsonValue::Object(obj), JsonValue::Null)
            } else {
                (JsonValue::Null, JsonValue::Object(obj))
            };
            serde_json::json!({
                "op": op_code,
                "ts_ms": now_ms,
                "source": { "connector": "xsync", "db": database, "table": topic },
                "before": before,
                "after": after
            })
        }
        KafkaMessageFormat::Canal => {
            let type_str = match op {
                DmlOp::Insert => "INSERT",
                DmlOp::Update => "UPDATE",
                DmlOp::Delete => "DELETE",
            };
            serde_json::json!({
                "database": database,
                "table": topic,
                "type": type_str,
                "es": now_ms,
                "ts": now_ms,
                "isDdl": false,
                "data": [JsonValue::Object(obj)],
                "old": JsonValue::Null
            })
        }
        KafkaMessageFormat::Json => {
            if op == DmlOp::Delete {
                obj.insert("__op".to_string(), JsonValue::String("delete".to_string()));
            }
            JsonValue::Object(obj)
        }
    };
    Ok((key, serde_json::to_vec(&val_json)?))
}
