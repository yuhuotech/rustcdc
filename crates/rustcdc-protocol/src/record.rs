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

    /// Resolves either a top-level column or a nested path expression such as
    /// `user.profile.city`, `$.user.name`, `items[0].sku`, or `items.0.sku` across
    /// `CellValue::Map`, `CellValue::Json`, `CellValue::Array`, and JSON-encoded strings.
    pub fn get_path(&self, path: &str) -> Option<CellValue> {
        let trimmed = path.trim();
        if trimmed.is_empty() {
            return None;
        }
        // Fast path: exact match (covers both flat columns and already-flattened dotted keys like ES `user.name`)
        if let Some(v) = self.get(trimmed) {
            return Some(v.clone());
        }
        let normalized = strip_jsonpath_root(trimmed);
        if normalized.is_empty() {
            return None;
        }
        if let Some(v) = self.get(normalized) {
            return Some(v.clone());
        }
        let tokens = parse_path_tokens(normalized);
        if tokens.is_empty() {
            return None;
        }
        let PathToken::Key(root_key) = &tokens[0] else {
            return None;
        };
        let mut cur = self.get(root_key)?.clone();
        for tok in &tokens[1..] {
            cur = descend_cell(cur, tok)?;
        }
        Some(cur)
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

#[derive(Debug, Clone, PartialEq, Eq)]
enum PathToken {
    Key(String),
    Index(usize),
}

fn parse_path_tokens(path: &str) -> Vec<PathToken> {
    let mut out = Vec::new();
    let mut cur = String::new();
    let mut chars = path.chars().peekable();
    while let Some(ch) = chars.next() {
        match ch {
            '.' => {
                if !cur.is_empty() {
                    out.push(PathToken::Key(std::mem::take(&mut cur)));
                }
            }
            '[' => {
                if !cur.is_empty() {
                    out.push(PathToken::Key(std::mem::take(&mut cur)));
                }
                let mut idx_buf = String::new();
                for inner in chars.by_ref() {
                    if inner == ']' {
                        break;
                    }
                    idx_buf.push(inner);
                }
                let trimmed = idx_buf.trim();
                let quoted = (trimmed.starts_with('\'')
                    && trimmed.ends_with('\'')
                    && trimmed.len() >= 2)
                    || (trimmed.starts_with('"')
                        && trimmed.ends_with('"')
                        && trimmed.len() >= 2);
                if quoted {
                    let key = &trimmed[1..trimmed.len() - 1];
                    if !key.is_empty() {
                        out.push(PathToken::Key(key.to_string()));
                    }
                } else if let Ok(idx) = trimmed.parse::<usize>() {
                    out.push(PathToken::Index(idx));
                } else if !trimmed.is_empty() {
                    out.push(PathToken::Key(trimmed.to_string()));
                }
            }
            _ => cur.push(ch),
        }
    }
    if !cur.is_empty() {
        out.push(PathToken::Key(cur));
    }
    out
}

fn descend_json(val: &JsonValue, tok: &PathToken) -> Option<CellValue> {
    match (val, tok) {
        (JsonValue::Object(map), PathToken::Key(k)) => map
            .get(k)
            .or_else(|| map.iter().find(|(ek, _)| ek.eq_ignore_ascii_case(k)).map(|(_, v)| v))
            .cloned()
            .map(CellValue::from_json_value),
        (JsonValue::Array(arr), PathToken::Index(idx)) => {
            arr.get(*idx).cloned().map(CellValue::from_json_value)
        }
        (JsonValue::Array(arr), PathToken::Key(k)) => k
            .parse::<usize>()
            .ok()
            .and_then(|idx| arr.get(idx))
            .cloned()
            .map(CellValue::from_json_value),
        _ => None,
    }
}

fn descend_cell(cell: CellValue, tok: &PathToken) -> Option<CellValue> {
    match cell {
        CellValue::Map(map) => match tok {
            PathToken::Key(k) => map
                .get(k)
                .or_else(|| map.iter().find(|(ek, _)| ek.eq_ignore_ascii_case(k)).map(|(_, v)| v))
                .cloned(),
            PathToken::Index(_) => None,
        },
        CellValue::Array(arr) => match tok {
            PathToken::Index(idx) => arr.into_iter().nth(*idx),
            PathToken::Key(k) => k.parse::<usize>().ok().and_then(|idx| arr.into_iter().nth(idx)),
        },
        CellValue::Json(j) => descend_json(&j, tok),
        CellValue::String(s) => {
            let t = s.trim();
            if (t.starts_with('{') && t.ends_with('}')) || (t.starts_with('[') && t.ends_with(']'))
            {
                let parsed: JsonValue = serde_json::from_str(t).ok()?;
                descend_json(&parsed, tok)
            } else {
                None
            }
        }
        _ => None,
    }
}

fn strip_jsonpath_root(trimmed: &str) -> &str {
    if let Some(rest) = trimmed.strip_prefix("$.") {
        rest.trim_start_matches('.')
    } else if trimmed.starts_with("$[") {
        &trimmed[1..]
    } else {
        trimmed.trim_start_matches('.')
    }
}

/// Extracts the top-level root column name from a potentially nested path expression
/// (e.g. `$.user.profile.city` -> `user`, `items[0].sku` -> `items`, `$['user.name'].id` -> `user.name`).
pub fn extract_root_column_name(path: &str) -> &str {
    let stripped = strip_jsonpath_root(path.trim());
    if let Some(after_open) = stripped.strip_prefix('[') {
        if let Some(close_idx) = after_open.find(']') {
            let inner = after_open[..close_idx].trim();
            let quoted = (inner.starts_with('\'') && inner.ends_with('\'') && inner.len() >= 2)
                || (inner.starts_with('"') && inner.ends_with('"') && inner.len() >= 2);
            return if quoted {
                &inner[1..inner.len() - 1]
            } else {
                inner
            };
        }
    }
    match stripped.find(['.', '[']) {
        Some(idx) if idx > 0 => &stripped[..idx],
        _ => stripped,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn row_record_get_path_extracts_nested_map_json_array_and_json_string() {
        let mut addr = BTreeMap::new();
        addr.insert("city".to_string(), CellValue::String("Shanghai".to_string()));
        let mut user = BTreeMap::new();
        user.insert("name".to_string(), CellValue::String("Alice".to_string()));
        user.insert("addr".to_string(), CellValue::Map(addr));

        let row = RowRecord {
            columns: vec![
                "_id".into(),
                "user".into(),
                "items".into(),
                "raw_meta".into(),
                "flat.dotted".into(),
            ],
            values: vec![
                CellValue::String("doc-1".into()),
                CellValue::Map(user),
                CellValue::Json(serde_json::json!([
                    { "sku": "SKU-001", "price": 99 },
                    { "sku": "SKU-002", "price": 199 }
                ])),
                CellValue::String(r#"{"channel":{"code":"wechat"}}"#.into()),
                CellValue::Int(42),
            ],
        };

        assert_eq!(row.get_path("_id"), Some(CellValue::String("doc-1".into())));
        assert_eq!(row.get_path("user.name"), Some(CellValue::String("Alice".into())));
        assert_eq!(row.get_path("$.user.addr.city"), Some(CellValue::String("Shanghai".into())));
        assert_eq!(row.get_path("items[0].sku"), Some(CellValue::String("SKU-001".into())));
        assert_eq!(row.get_path("items.1.price"), Some(CellValue::Int(199)));
        assert_eq!(
            row.get_path("raw_meta.channel.code"),
            Some(CellValue::String("wechat".into()))
        );
        assert_eq!(row.get_path("flat.dotted"), Some(CellValue::Int(42)));
        assert_eq!(row.get_path("user.nonexistent"), None);

        assert_eq!(extract_root_column_name("$.user.addr.city"), "user");
        assert_eq!(extract_root_column_name("items[0].sku"), "items");
        assert_eq!(extract_root_column_name("_id"), "_id");
    }

    #[test]
    fn quoted_numeric_keys_and_dollar_prefixed_or_bracketed_roots_are_preserved() {
        assert_eq!(
            parse_path_tokens(r#"stats["0"]['2026'][1]"#),
            vec![
                PathToken::Key("stats".into()),
                PathToken::Key("0".into()),
                PathToken::Key("2026".into()),
                PathToken::Index(1),
            ]
        );

        let mut yearly = BTreeMap::new();
        yearly.insert("2026".to_string(), CellValue::Int(1200));
        yearly.insert("0".to_string(), CellValue::String("zero-key".into()));

        let mut meta = BTreeMap::new();
        meta.insert("city".to_string(), CellValue::String("Shenzhen".into()));

        let row = RowRecord {
            columns: vec![
                "stats".into(),
                "json_obj".into(),
                "$price".into(),
                "$meta".into(),
                "flat.dotted".into(),
            ],
            values: vec![
                CellValue::Map(yearly),
                CellValue::Json(serde_json::json!({"0": {"v": 7}, "2026": {"v": 9}})),
                CellValue::Int(88),
                CellValue::Map(meta),
                CellValue::String("ok".into()),
            ],
        };

        // Quoted numeric indices must resolve as object/map keys, not array indices
        assert_eq!(row.get_path("stats['2026']"), Some(CellValue::Int(1200)));
        assert_eq!(
            row.get_path(r#"stats["0"]"#),
            Some(CellValue::String("zero-key".into()))
        );
        assert_eq!(row.get_path(r#"$.json_obj["0"].v"#), Some(CellValue::Int(7)));
        assert_eq!(row.get_path("$.json_obj['2026'].v"), Some(CellValue::Int(9)));

        // Genuine leading `$` column names and bracketed root expressions
        assert_eq!(row.get_path("$price"), Some(CellValue::Int(88)));
        assert_eq!(
            row.get_path("$meta.city"),
            Some(CellValue::String("Shenzhen".into()))
        );
        assert_eq!(
            row.get_path(r#"$["flat.dotted"]"#),
            Some(CellValue::String("ok".into()))
        );
        assert_eq!(row.get_path("$['stats']['2026']"), Some(CellValue::Int(1200)));

        assert_eq!(extract_root_column_name("$price"), "$price");
        assert_eq!(extract_root_column_name("$meta.city"), "$meta");
        assert_eq!(extract_root_column_name("$['user'].addr.city"), "user");
        assert_eq!(extract_root_column_name(r#"$["user.name"].id"#), "user.name");
        assert_eq!(extract_root_column_name("$['2026'].total"), "2026");
        assert_eq!(extract_root_column_name("['raw_col'].x"), "raw_col");
    }
}

/// Single change event flowing through realtime CDC pipelines.
#[derive(Debug, Clone, Serialize, Deserialize)]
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
