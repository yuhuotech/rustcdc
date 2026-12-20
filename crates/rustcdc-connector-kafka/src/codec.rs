use anyhow::{anyhow, Result};
use chrono::{DateTime, FixedOffset, NaiveDateTime, TimeZone, Utc};
use serde_json::{Map, Value as JsonValue};
use rustcdc_protocol::{
    CellValue, ChangeEvent, DataSourceSpec, DmlOp, EffectiveAdvancedParams, JsonPath, RowRecord,
    DEFAULT_MAX_EXPANDED_RECORDS,
};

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

    pub fn parse_strict(raw: Option<&str>) -> Result<Self> {
        let Some(trimmed) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
            return Ok(Self::Json);
        };
        match trimmed.to_ascii_lowercase().as_str() {
            "json" => Ok(Self::Json),
            "debezium" | "debezium_json" | "debezium-json" => Ok(Self::Debezium),
            "canal" | "canal_json" | "canal-json" => Ok(Self::Canal),
            other => Err(anyhow!(
                "FATAL_POLICY_ERROR: 不支持的 Kafka 消息格式 '{}'（仅支持 json / canal / debezium）",
                other
            )),
        }
    }
}

/// Effective Kafka decoding configuration (task-level `advanced_params` override datasource `extra_config`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KafkaDecodeConfig {
    pub format: KafkaMessageFormat,
    /// Optional JSONPath to expand 1-to-N record arrays in `json` mode (e.g. `$.data[*]`, `$[*]`).
    pub records_path: Option<JsonPath>,
    /// Optional JSONPath to extract DML operation in `json` mode (e.g. `$.meta.op`).
    pub op_path: Option<JsonPath>,
    /// Case-insensitive values treated as `DmlOp::Delete` when `op_path` is set (default `["delete", "d", "true"]`).
    pub delete_values: Vec<String>,
    /// Optional JSONPath to extract event timestamp in `json` mode (ms / sec / RFC3339 / `YYYY-MM-DD HH:MM:SS`).
    pub event_time_path: Option<JsonPath>,
    /// Upper bound on records expanded from a single Kafka message (prevents OOM on malformed payloads).
    pub max_expanded_records: usize,
}

impl Default for KafkaDecodeConfig {
    fn default() -> Self {
        Self::with_format(KafkaMessageFormat::Json)
    }
}

impl KafkaDecodeConfig {
    pub fn with_format(format: KafkaMessageFormat) -> Self {
        Self {
            format,
            records_path: None,
            op_path: None,
            delete_values: vec!["delete".into(), "d".into(), "true".into()],
            event_time_path: None,
            max_expanded_records: DEFAULT_MAX_EXPANDED_RECORDS,
        }
    }

    pub fn from_sources(ds: &DataSourceSpec, adv: &EffectiveAdvancedParams) -> Result<Self> {
        let raw_format = adv
            .kafka_format
            .as_deref()
            .or_else(|| {
                ds.extra_config
                    .get("format")
                    .or_else(|| ds.extra_config.get("codec"))
                    .and_then(|v| v.as_str())
            });
        let format = KafkaMessageFormat::parse_strict(raw_format)?;

        let raw_records_path = adv
            .kafka_records_path
            .as_deref()
            .or_else(|| ds.extra_config.get("records_path").and_then(|v| v.as_str()))
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let records_path = match raw_records_path {
            Some(p) => Some(JsonPath::parse(p).map_err(|e| {
                anyhow!(
                    "FATAL_POLICY_ERROR: 非法的 Kafka records_path '{}': {}",
                    p,
                    e
                )
            })?),
            None => None,
        };

        let raw_op_path = adv
            .kafka_op_path
            .as_deref()
            .or_else(|| ds.extra_config.get("op_path").and_then(|v| v.as_str()))
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let op_path = match raw_op_path {
            Some(p) => {
                let jp = JsonPath::parse(p).map_err(|e| {
                    anyhow!("FATAL_POLICY_ERROR: 非法的 Kafka op_path '{}': {}", p, e)
                })?;
                if jp.has_wildcard() {
                    return Err(anyhow!(
                        "FATAL_POLICY_ERROR: Kafka op_path '{}' 不支持通配符 '[*]'",
                        p
                    ));
                }
                Some(jp)
            }
            None => None,
        };

        let delete_values = if let Some(ref vals) = adv.kafka_delete_values {
            vals.iter()
                .map(|s| s.trim().to_ascii_lowercase())
                .filter(|s| !s.is_empty())
                .collect()
        } else if let Some(val) = ds.extra_config.get("delete_values") {
            let parsed_vals: Vec<String> = match val {
                JsonValue::String(s) => s
                    .split(',')
                    .map(|p| p.trim().to_ascii_lowercase())
                    .filter(|p| !p.is_empty())
                    .collect(),
                JsonValue::Array(arr) => arr
                    .iter()
                    .filter_map(|v| v.as_str())
                    .map(|p| p.trim().to_ascii_lowercase())
                    .filter(|p| !p.is_empty())
                    .collect(),
                _ => Vec::new(),
            };
            if parsed_vals.is_empty() {
                vec!["delete".into(), "d".into(), "true".into()]
            } else {
                parsed_vals
            }
        } else {
            vec!["delete".into(), "d".into(), "true".into()]
        };

        let raw_event_time_path = adv
            .kafka_event_time_path
            .as_deref()
            .or_else(|| ds.extra_config.get("event_time_path").and_then(|v| v.as_str()))
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let event_time_path = match raw_event_time_path {
            Some(p) => {
                let jp = JsonPath::parse(p).map_err(|e| {
                    anyhow!(
                        "FATAL_POLICY_ERROR: 非法的 Kafka event_time_path '{}': {}",
                        p,
                        e
                    )
                })?;
                if jp.has_wildcard() {
                    return Err(anyhow!(
                        "FATAL_POLICY_ERROR: Kafka event_time_path '{}' 不支持通配符 '[*]'",
                        p
                    ));
                }
                Some(jp)
            }
            None => None,
        };

        Ok(Self {
            format,
            records_path,
            op_path,
            delete_values,
            event_time_path,
            max_expanded_records: DEFAULT_MAX_EXPANDED_RECORDS,
        })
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

fn normalize_epoch_i64_to_ms(i: i64) -> Option<i64> {
    if i >= 100_000_000_000_000_000 {
        // Nanoseconds -> milliseconds
        Some(i / 1_000_000)
    } else if i >= 100_000_000_000_000 {
        // Microseconds -> milliseconds
        Some(i / 1_000)
    } else if i >= 100_000_000_000 {
        // Milliseconds
        Some(i)
    } else if i >= 1_000_000_000 {
        // Seconds -> milliseconds
        Some(i.saturating_mul(1000))
    } else {
        None
    }
}

fn normalize_epoch_f64_to_ms(f: f64) -> Option<i64> {
    if !f.is_finite() || f < 1_000_000_000.0 {
        return None;
    }
    if f >= 1e17 {
        Some((f / 1_000_000.0).round() as i64)
    } else if f >= 1e14 {
        Some((f / 1_000.0).round() as i64)
    } else if f >= 1e11 {
        Some(f.round() as i64)
    } else {
        Some((f * 1000.0).round() as i64)
    }
}

fn parse_json_timestamp_ms(val: &JsonValue) -> Option<i64> {
    match val {
        JsonValue::Number(n) => {
            if let Some(i) = n.as_i64() {
                return normalize_epoch_i64_to_ms(i);
            }
            if let Some(f) = n.as_f64() {
                return normalize_epoch_f64_to_ms(f);
            }
            None
        }
        JsonValue::String(s) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                return None;
            }
            if let Ok(i) = trimmed.parse::<i64>() {
                if let Some(ms) = normalize_epoch_i64_to_ms(i) {
                    return Some(ms);
                }
            }
            if let Ok(f) = trimmed.parse::<f64>() {
                if let Some(ms) = normalize_epoch_f64_to_ms(f) {
                    return Some(ms);
                }
            }
            if let Ok(dt) = DateTime::parse_from_rfc3339(trimmed) {
                return Some(dt.timestamp_millis());
            }
            let shanghai = FixedOffset::east_opt(8 * 3600)?;
            for fmt in [
                "%Y-%m-%d %H:%M:%S%.f",
                "%Y-%m-%d %H:%M:%S",
                "%Y-%m-%dT%H:%M:%S%.f",
                "%Y-%m-%dT%H:%M:%S",
            ] {
                if let Ok(ndt) = NaiveDateTime::parse_from_str(trimmed, fmt) {
                    if let Some(dt) = shanghai.from_local_datetime(&ndt).earliest() {
                        return Some(dt.timestamp_millis());
                    }
                }
            }
            None
        }
        _ => None,
    }
}

fn resolve_json_record_op(
    cfg: &KafkaDecodeConfig,
    record_val: &JsonValue,
    envelope_val: &JsonValue,
    obj: &Map<String, JsonValue>,
) -> (DmlOp, bool) {
    if let Some(ref op_path) = cfg.op_path {
        let extracted = op_path
            .extract_from_json(record_val)
            .or_else(|| op_path.extract_from_json(envelope_val));
        let op = match extracted {
            Some(JsonValue::Bool(b)) => {
                let norm = if b { "true" } else { "false" };
                if cfg.delete_values.iter().any(|v| v == norm) {
                    DmlOp::Delete
                } else {
                    DmlOp::Insert
                }
            }
            Some(JsonValue::String(s)) => {
                let norm = s.trim().to_ascii_lowercase();
                if cfg.delete_values.iter().any(|v| v == &norm) {
                    DmlOp::Delete
                } else if matches!(norm.as_str(), "update" | "u") {
                    DmlOp::Update
                } else {
                    DmlOp::Insert
                }
            }
            Some(JsonValue::Number(n)) => {
                let norm = n.to_string();
                if cfg.delete_values.iter().any(|v| v == &norm) {
                    DmlOp::Delete
                } else {
                    DmlOp::Insert
                }
            }
            _ => DmlOp::Insert,
        };
        return (op, false);
    }

    match obj.get("__op").and_then(|v| v.as_str()) {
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
        _ if obj.get("__deleted").and_then(|v| v.as_bool()) == Some(true) => (DmlOp::Delete, false),
        _ => (DmlOp::Insert, false),
    }
}

/// Decodes a Kafka message payload into zero or more `ChangeEvent`s according to `format`.
pub fn decode_kafka_message(
    format: KafkaMessageFormat,
    default_ns: &str,
    topic: &str,
    payload: &[u8],
    event_ts_ms: i64,
) -> Result<Vec<ChangeEvent>> {
    decode_kafka_message_with_config(
        &KafkaDecodeConfig::with_format(format),
        default_ns,
        topic,
        payload,
        event_ts_ms,
    )
}

/// Decodes a Kafka message payload using full `KafkaDecodeConfig` (supports arbitrary nested JSON,
/// optional `records_path` 1-to-N expansion, `op_path`, `delete_values`, and `event_time_path`).
pub fn decode_kafka_message_with_config(
    cfg: &KafkaDecodeConfig,
    default_ns: &str,
    topic: &str,
    payload: &[u8],
    event_ts_ms: i64,
) -> Result<Vec<ChangeEvent>> {
    let parsed: JsonValue = serde_json::from_slice(payload)
        .map_err(|e| anyhow!("invalid JSON payload on topic '{}': {}", topic, e))?;
    let now_ms = Utc::now().timestamp_millis();
    let ts = if event_ts_ms > 0 { event_ts_ms } else { now_ms };

    match cfg.format {
        KafkaMessageFormat::Json => {
            if parsed.is_null() {
                return Ok(Vec::new());
            }
            let record_values: Vec<JsonValue> = if let Some(ref rec_path) = cfg.records_path {
                rec_path
                    .extract_records(&parsed, cfg.max_expanded_records)
                    .map_err(|e| anyhow!("topic '{}' {}", topic, e))?
            } else if parsed.is_object() {
                vec![parsed.clone()]
            } else if parsed.is_array() {
                return Err(anyhow!(
                    "expected JSON object message on topic '{}' (got JSON array; configure kafka.records_path=$[*] to expand array messages)",
                    topic
                ));
            } else {
                return Err(anyhow!("expected JSON object message on topic '{}'", topic));
            };

            let mut events = Vec::with_capacity(record_values.len());
            for rec_val in record_values {
                let Some(obj) = rec_val.as_object() else {
                    return Err(anyhow!("expected JSON object message on topic '{}'", topic));
                };
                let (op, strip_op_key) = resolve_json_record_op(cfg, &rec_val, &parsed, obj);
                let rec_ts = if let Some(ref et_path) = cfg.event_time_path {
                    et_path
                        .extract_from_json(&rec_val)
                        .and_then(|v| parse_json_timestamp_ms(&v))
                        .or_else(|| {
                            et_path
                                .extract_from_json(&parsed)
                                .and_then(|v| parse_json_timestamp_ms(&v))
                        })
                        .unwrap_or(ts)
                } else {
                    ts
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
                events.push(ChangeEvent {
                    source_db: default_ns.to_string(),
                    source_table: topic.to_string(),
                    op,
                    row,
                    before_row: None,
                    event_ts_ms: rec_ts,
                    read_ts_ms: now_ms,
                });
            }
            Ok(events)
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
            if parsed.is_null() {
                // Skip JSON null tombstones cleanly (e.g. compacted Kafka topics)
                return Ok(Vec::new());
            }
            if parsed.get("isDdl").and_then(|v| v.as_bool()).unwrap_or(false) {
                return Ok(Vec::new());
            }
            let type_str = parsed
                .get("type")
                .and_then(|v| v.as_str())
                .map(|s| s.trim().to_ascii_uppercase());
            if matches!(
                type_str.as_deref(),
                Some(
                    "TRUNCATE"
                        | "QUERY"
                        | "CREATE"
                        | "ALTER"
                        | "DROP"
                        | "ERASE"
                        | "CINDEX"
                        | "DINDEX"
                        | "RENAME"
                        | "GTID"
                )
            ) {
                return Ok(Vec::new());
            }
            let data = parsed
                .get("data")
                .and_then(|v| v.as_array())
                .ok_or_else(|| {
                    anyhow!(
                        "malformed Canal envelope on topic '{}': missing or non-array 'data' field",
                        topic
                    )
                })?;
            let op = match type_str.as_deref() {
                Some("DELETE") => DmlOp::Delete,
                Some("UPDATE") => DmlOp::Update,
                _ => DmlOp::Insert,
            };
            let ts_ms = parsed.get("es").and_then(|v| v.as_i64()).unwrap_or(ts);
            let old = parsed
                .get("old")
                .and_then(|v| v.as_array())
                .cloned()
                .unwrap_or_default();
            let mut events = Vec::with_capacity(data.len());
            for (idx, item) in data.iter().enumerate() {
                let obj = item.as_object().ok_or_else(|| {
                    anyhow!(
                        "malformed Canal envelope on topic '{}': data[{}] is not a JSON object",
                        topic,
                        idx
                    )
                })?;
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
