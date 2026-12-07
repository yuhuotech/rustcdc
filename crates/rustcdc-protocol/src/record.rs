use crate::DmlOp;
use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;
use std::collections::BTreeMap;

/// Unified address of a syncable data object across relational, search, streaming, document, and object stores:
/// - MySQL / Doris / MongoDB: `namespace = db`, `schema = None`, `name = table/collection`
/// - PostgreSQL: `namespace = db`, `schema = Some("public")`, `name = table`
/// - Elasticsearch / Kafka / Redis: `namespace = ""`, `schema = None`, `name = index/topic/key_prefix`
/// - COS / S3: `namespace = bucket`, `schema = None`, `name = prefix_or_key`
#[derive(Debug, Clone, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct ResourceId {
    #[serde(default)]
    pub namespace: String,
    #[serde(default)]
    pub schema: Option<String>,
    pub name: String,
}

impl ResourceId {
    pub fn new(namespace: impl Into<String>, name: impl Into<String>) -> Self {
        Self::two_part(namespace, name)
    }

    pub fn two_part(namespace: impl Into<String>, name: impl Into<String>) -> Self {
        Self {
            namespace: namespace.into(),
            schema: None,
            name: name.into(),
        }
    }

    pub fn three_part(
        namespace: impl Into<String>,
        schema: impl Into<String>,
        name: impl Into<String>,
    ) -> Self {
        Self {
            namespace: namespace.into(),
            schema: Some(schema.into()),
            name: name.into(),
        }
    }

    pub fn single(name: impl Into<String>) -> Self {
        Self {
            namespace: String::new(),
            schema: None,
            name: name.into(),
        }
    }

    pub fn canonical_key(&self) -> String {
        match (&self.namespace.is_empty(), &self.schema) {
            (false, Some(s)) if !s.is_empty() => format!("{}.{}.{}", self.namespace, s, self.name),
            (false, _) => format!("{}.{}", self.namespace, self.name),
            (true, Some(s)) if !s.is_empty() => format!("{}.{}", s, self.name),
            (true, _) => self.name.clone(),
        }
    }
}

impl std::fmt::Display for ResourceId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.canonical_key())
    }
}

/// Unified lossless cell value across MySQL, Doris, Elasticsearch, Kafka, COS/Parquet, Postgres, MongoDB, and Redis.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum CellValue {
    Null,
    Bool(bool),
    Int(i64),
    UInt(u64),
    Float(f64),
    /// Arbitrary-precision decimal string
    Decimal(String),
    /// Lossless string representation for VARCHAR / TEXT / TIME / DATE / DATETIME
    String(String),
    Bytes(Vec<u8>),
    /// Structured JSON document/value (ES, MongoDB, PG JSONB, Kafka, Doris JSON/VARIANT)
    Json(JsonValue),
    /// Typed array value (Doris ARRAY, PG ARRAY, ES/Mongo array)
    Array(Vec<CellValue>),
    /// Key-value map value (Doris MAP/STRUCT, nested object)
    Map(BTreeMap<String, CellValue>),
}

impl CellValue {
    pub fn is_null(&self) -> bool {
        matches!(self, CellValue::Null)
    }

    pub fn from_json_value(v: JsonValue) -> Self {
        match v {
            JsonValue::Null => CellValue::Null,
            JsonValue::Bool(b) => CellValue::Bool(b),
            JsonValue::Number(n) => {
                if let Some(i) = n.as_i64() {
                    CellValue::Int(i)
                } else if let Some(u) = n.as_u64() {
                    CellValue::UInt(u)
                } else if let Some(f) = n.as_f64() {
                    CellValue::Float(f)
                } else {
                    CellValue::Decimal(n.to_string())
                }
            }
            JsonValue::String(s) => CellValue::String(s),
            other @ (JsonValue::Array(_) | JsonValue::Object(_)) => CellValue::Json(other),
        }
    }

    pub fn to_json_value(&self) -> JsonValue {
        match self {
            CellValue::Null => JsonValue::Null,
            CellValue::Bool(b) => JsonValue::Bool(*b),
            CellValue::Int(i) => JsonValue::Number((*i).into()),
            CellValue::UInt(u) => JsonValue::Number((*u).into()),
            CellValue::Float(f) => serde_json::Number::from_f64(*f)
                .map(JsonValue::Number)
                .unwrap_or(JsonValue::Null),
            CellValue::Decimal(d) => JsonValue::String(d.clone()),
            CellValue::String(s) => JsonValue::String(s.clone()),
            CellValue::Bytes(bytes) => match std::str::from_utf8(bytes) {
                Ok(s) => JsonValue::String(s.to_string()),
                Err(_) => JsonValue::String(hex::encode(bytes)),
            },
            CellValue::Json(j) => j.clone(),
            CellValue::Array(items) => JsonValue::Array(items.iter().map(|i| i.to_json_value()).collect()),
            CellValue::Map(map) => {
                let mut obj = serde_json::Map::with_capacity(map.len());
                for (k, v) in map {
                    obj.insert(k.clone(), v.to_json_value());
                }
                JsonValue::Object(obj)
            }
        }
    }

    pub fn to_display_string(&self) -> Option<String> {
        match self {
            CellValue::Null => None,
            CellValue::Bool(b) => Some(if *b { "1".into() } else { "0".into() }),
            CellValue::Int(i) => Some(i.to_string()),
            CellValue::UInt(u) => Some(u.to_string()),
            CellValue::Float(f) => Some(f.to_string()),
            CellValue::Decimal(d) => Some(d.clone()),
            CellValue::String(s) => Some(s.clone()),
            CellValue::Bytes(bytes) => Some(match std::str::from_utf8(bytes) {
                Ok(s) => s.to_string(),
                Err(_) => hex::encode(bytes),
            }),
            CellValue::Json(j) => Some(j.to_string()),
            CellValue::Array(_) | CellValue::Map(_) => Some(self.to_json_value().to_string()),
        }
    }
}

/// Ordered column-name/value row suitable for both streaming CDC and batch offline sync.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RowRecord {
    pub columns: Vec<String>,
    pub values: Vec<CellValue>,
}

impl RowRecord {
    pub fn get(&self, col_name: &str) -> Option<&CellValue> {
        self.columns
            .iter()
            .position(|c| c.eq_ignore_ascii_case(col_name))
            .and_then(|idx| self.values.get(idx))
    }

    /// Distinguishes `Null` / missing columns (`None`) from empty string `""` (`Some("")`)
    /// so primary-key folding never collides null and empty keys.
    pub fn primary_key_tuple(&self, pk_cols: &[String]) -> Vec<Option<String>> {
        pk_cols
            .iter()
            .map(|pk| self.get(pk).and_then(|v| v.to_display_string()))
            .collect()
    }
}

/// Single change event flowing through realtime CDC pipelines.
#[derive(Debug, Clone)]
pub struct ChangeEvent {
    pub source_db: String,
    pub source_table: String,
    pub op: DmlOp,
    pub row: RowRecord,
    /// Original pre-image row on UPDATE events (used for row-level `where_filter` transition detection).
    pub before_row: Option<RowRecord>,
    pub event_ts_ms: i64,
    pub read_ts_ms: i64,
}
