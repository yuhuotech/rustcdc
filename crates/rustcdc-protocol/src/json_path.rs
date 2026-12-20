use crate::{CellValue, RowRecord};
use anyhow::{anyhow, Result};
use serde_json::{Map, Value as JsonValue};

/// Maximum nesting depth allowed in a JSONPath expression to prevent stack/DoS abuse.
pub const MAX_JSON_PATH_DEPTH: usize = 64;
/// Default safety cap for 1-to-N array expansion from a single Kafka/JSON message.
pub const DEFAULT_MAX_EXPANDED_RECORDS: usize = 100_000;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum PathSegment {
    Field(String),
    Index(i64),
    Wildcard,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct JsonPath {
    raw: String,
    segments: Vec<PathSegment>,
}

impl JsonPath {
    /// Returns true if `raw` looks like a JSONPath expression (`$`, `$.foo`, `$['foo']`, `$[0]`, `$[*]`).
    pub fn is_json_path(raw: &str) -> bool {
        let s = raw.trim();
        s == "$" || s.starts_with("$.") || s.starts_with("$[")
    }

    /// Strictly parses a JSONPath expression.
    ///
    /// Supported syntax:
    /// - Root: `$`
    /// - Dot properties: `$.a.b.c` (Unicode & `-`/`_`/`@` supported; rejects empty segments / `..`)
    /// - Quoted bracket properties: `$['a.b']["c d"]` (supports `\\`, `\'`, `\"`, `\n`, `\r`, `\t`)
    /// - Array indices: `$.items[0].sku`, `$.items[-1]`
    /// - Array wildcard: `$.data[*]`, `$[*]`
    ///
    /// Unsupported/malformed syntax (e.g. recursive descent `..`, filter expressions `[?(...)]`,
    /// unclosed quotes/brackets, trailing dot, depth > 64) fails fast with a descriptive error.
    pub fn parse(raw: &str) -> Result<Self> {
        let s = raw.trim();
        if s.is_empty() {
            return Err(anyhow!("JSONPath 不能为空"));
        }
        if !s.starts_with('$') {
            return Err(anyhow!("JSONPath 必须以 '$' 开头: '{}'", raw));
        }
        let bytes = s.as_bytes();
        let mut pos = 1usize;
        let mut segments = Vec::new();

        while pos < bytes.len() {
            if segments.len() >= MAX_JSON_PATH_DEPTH {
                return Err(anyhow!(
                    "JSONPath 嵌套层级超过上限 ({}): '{}'",
                    MAX_JSON_PATH_DEPTH,
                    raw
                ));
            }
            match bytes[pos] {
                b'.' => {
                    pos += 1;
                    if pos >= bytes.len() {
                        return Err(anyhow!("JSONPath 不能以 '.' 结尾: '{}'", raw));
                    }
                    if bytes[pos] == b'.' {
                        return Err(anyhow!("JSONPath 暂不支持递归通配 '..': '{}'", raw));
                    }
                    if bytes[pos] == b'*' {
                        return Err(anyhow!(
                            "JSONPath 对象通配 '.*' 不受支持，数组展开请使用 '[*]': '{}'",
                            raw
                        ));
                    }
                    if bytes[pos] == b'[' || bytes[pos] == b']' {
                        return Err(anyhow!("JSONPath 在 '.' 后出现非法符号: '{}'", raw));
                    }
                    let start = pos;
                    while pos < bytes.len() {
                        let ch = s[pos..].chars().next().unwrap();
                        if matches!(ch, '.' | '[' | ']') {
                            break;
                        }
                        if ch.is_whitespace()
                            || ch.is_control()
                            || matches!(ch, '\'' | '"' | '$' | '*')
                        {
                            return Err(anyhow!(
                                "JSONPath 点分字段名包含非法字符 '{}'（特殊字段名请使用 $['...'] 写法）: '{}'",
                                ch,
                                raw
                            ));
                        }
                        pos += ch.len_utf8();
                    }
                    if pos == start {
                        return Err(anyhow!("JSONPath 存在空属性段: '{}'", raw));
                    }
                    segments.push(PathSegment::Field(s[start..pos].to_string()));
                }
                b'[' => {
                    pos += 1;
                    if pos >= bytes.len() {
                        return Err(anyhow!("JSONPath 存在未闭合的 '[': '{}'", raw));
                    }
                    match bytes[pos] {
                        b'\'' | b'"' => {
                            let quote = bytes[pos];
                            pos += 1;
                            let mut key = String::new();
                            let mut closed = false;
                            while pos < bytes.len() {
                                let ch = s[pos..].chars().next().unwrap();
                                pos += ch.len_utf8();
                                if ch == '\\' {
                                    if pos >= bytes.len() {
                                        return Err(anyhow!(
                                            "JSONPath 存在悬空转义符 '\\': '{}'",
                                            raw
                                        ));
                                    }
                                    let esc = s[pos..].chars().next().unwrap();
                                    pos += esc.len_utf8();
                                    match esc {
                                        '\\' => key.push('\\'),
                                        '\'' => key.push('\''),
                                        '"' => key.push('"'),
                                        'n' => key.push('\n'),
                                        'r' => key.push('\r'),
                                        't' => key.push('\t'),
                                        other => {
                                            return Err(anyhow!(
                                                "JSONPath 不支持的转义序列 '\\{}': '{}'",
                                                other,
                                                raw
                                            ));
                                        }
                                    }
                                } else if ch as u32 == quote as u32 {
                                    closed = true;
                                    break;
                                } else {
                                    key.push(ch);
                                }
                            }
                            if !closed {
                                return Err(anyhow!("JSONPath 存在未闭合的字符串引号: '{}'", raw));
                            }
                            if pos >= bytes.len() || bytes[pos] != b']' {
                                return Err(anyhow!("JSONPath 引号属性后缺少闭合 ']': '{}'", raw));
                            }
                            pos += 1;
                            if key.is_empty() {
                                return Err(anyhow!("JSONPath 属性名不能为空: '{}'", raw));
                            }
                            segments.push(PathSegment::Field(key));
                        }
                        b'*' => {
                            pos += 1;
                            if pos >= bytes.len() || bytes[pos] != b']' {
                                return Err(anyhow!("JSONPath 通配段 '[*]' 语法非法: '{}'", raw));
                            }
                            pos += 1;
                            segments.push(PathSegment::Wildcard);
                        }
                        b']' => {
                            return Err(anyhow!("JSONPath 存在空的 '[]': '{}'", raw));
                        }
                        b'?' => {
                            return Err(anyhow!(
                                "JSONPath 暂不支持过滤表达式 '[?(...)]': '{}'",
                                raw
                            ));
                        }
                        _ => {
                            let start = pos;
                            while pos < bytes.len() && bytes[pos] != b']' {
                                pos += 1;
                            }
                            if pos >= bytes.len() || bytes[pos] != b']' {
                                return Err(anyhow!("JSONPath 存在未闭合的 '[': '{}'", raw));
                            }
                            let inner = s[start..pos].trim();
                            pos += 1; // skip ']'
                            if inner.is_empty() {
                                return Err(anyhow!("JSONPath 数组下标不能为空: '{}'", raw));
                            }
                            if inner.starts_with('+') {
                                return Err(anyhow!(
                                    "JSONPath 数组下标不能包含 '+' 号: '{}'",
                                    raw
                                ));
                            }
                            let idx = inner.parse::<i64>().map_err(|_| {
                                anyhow!(
                                    "JSONPath 非法的数组下标 '[{}]'（字符串属性请加引号如 $['{}']）: '{}'",
                                    inner,
                                    inner,
                                    raw
                                )
                            })?;
                            segments.push(PathSegment::Index(idx));
                        }
                    }
                }
                _ => {
                    return Err(anyhow!(
                        "JSONPath 语法错误（位置 {} 处期望 '.' 或 '['）: '{}'",
                        pos,
                        raw
                    ));
                }
            }
        }

        Ok(Self {
            raw: s.to_string(),
            segments,
        })
    }

    pub fn as_str(&self) -> &str {
        &self.raw
    }

    pub fn segments(&self) -> &[PathSegment] {
        &self.segments
    }

    pub fn is_root(&self) -> bool {
        self.segments.is_empty()
    }

    pub fn has_wildcard(&self) -> bool {
        self.segments.iter().any(|s| matches!(s, PathSegment::Wildcard))
    }

    /// Returns the top-level field name when the path starts with a property access (`$.user.id` -> `Some("user")`).
    pub fn root_column(&self) -> Option<&str> {
        match self.segments.first() {
            Some(PathSegment::Field(name)) => Some(name.as_str()),
            _ => None,
        }
    }

    /// Extracts a value from a `serde_json::Value`.
    ///
    /// - Returns `None` when any property/index along the path is absent or out of bounds.
    /// - Automatically parses embedded JSON strings when descending further into a `JsonValue::String`.
    /// - When the path contains `[*]`, collects matching descendants into a `JsonValue::Array`.
    pub fn extract_from_json(&self, root: &JsonValue) -> Option<JsonValue> {
        eval_segments_json(root, &self.segments)
    }

    /// Extracts a value from a `RowRecord` (supporting Kafka / MongoDB / ES / ObjectStore / MySQL JSON columns).
    ///
    /// Distinction between absent vs explicit null:
    /// - Root `$`: packs the full `RowRecord` into `Some(CellValue::Json(Object))`.
    /// - Top-level column absent from `row`: returns `None` (so `skip_absent_source_cols=true` preserves untouched target columns).
    /// - Top-level column present: returns the matched nested value, or `Some(CellValue::Null)` if a descendant key is missing on the present parent value.
    pub fn extract_from_row(&self, row: &RowRecord) -> Option<CellValue> {
        if self.segments.is_empty() {
            let mut obj = Map::with_capacity(row.columns.len());
            for (c, v) in row.columns.iter().zip(row.values.iter()) {
                obj.insert(c.clone(), v.to_json_value());
            }
            return Some(CellValue::Json(JsonValue::Object(obj)));
        }

        let Some(PathSegment::Field(root_col)) = self.segments.first() else {
            return None;
        };
        let parent = row_get_prefer_exact(row, root_col)?;
        let rest = &self.segments[1..];
        if rest.is_empty() {
            return Some(parent.clone());
        }

        let parent_json = match parent {
            CellValue::Null => return Some(CellValue::Null),
            CellValue::Json(v) => v.clone(),
            CellValue::String(s) => {
                let Some(parsed) = try_parse_embedded_json(s) else {
                    return Some(CellValue::Null);
                };
                parsed
            }
            CellValue::Map(_) | CellValue::Array(_) => parent.to_json_value(),
            // Scalar primitive cannot be indexed further
            _ => return Some(CellValue::Null),
        };

        match eval_segments_json(&parent_json, rest) {
            Some(val) => Some(CellValue::from_json_value(val)),
            None => Some(CellValue::Null),
        }
    }

    /// Expands a JSON document into zero or more JSON object records according to this `records_path`.
    ///
    /// Both `$.data` and `$.data[*]` expand an array at `data` into individual object items.
    /// Nested wildcards such as `$.batches[*].rows[*]` are also supported.
    /// - Missing path or `null`: returns `Ok(vec![])`.
    /// - Empty array `[]`: returns `Ok(vec![])`.
    /// - Non-object record items (e.g. numbers/strings) or scalar targets return `Err` (fail-fast).
    /// - Expansion exceeding `max_records` returns `Err("FATAL_POLICY_ERROR: ...")`.
    pub fn extract_records(&self, root: &JsonValue, max_records: usize) -> Result<Vec<JsonValue>> {
        let cap = max_records.max(1);
        let mut nodes: Vec<JsonValue> = vec![root.clone()];

        for seg in &self.segments {
            let mut next_nodes = Vec::new();
            for node in nodes {
                let effective = match &node {
                    JsonValue::String(s) => match try_parse_embedded_json(s) {
                        Some(parsed) => parsed,
                        None => node,
                    },
                    _ => node,
                };
                match seg {
                    PathSegment::Field(name) => {
                        if let Some(obj) = effective.as_object() {
                            if let Some(v) = lookup_object_field(obj, name) {
                                if !v.is_null() {
                                    next_nodes.push(v.clone());
                                }
                            }
                        }
                    }
                    PathSegment::Index(idx) => {
                        if let Some(arr) = effective.as_array() {
                            if let Some(v) = index_array(arr, *idx) {
                                if !v.is_null() {
                                    next_nodes.push(v.clone());
                                }
                            }
                        }
                    }
                    PathSegment::Wildcard => match effective {
                        JsonValue::Array(arr) => {
                            if next_nodes.len().saturating_add(arr.len()) > cap {
                                return Err(anyhow!(
                                    "FATAL_POLICY_ERROR: records_path '{}' 单条消息展开记录数超过上限 ({})",
                                    self.raw,
                                    cap
                                ));
                            }
                            for item in arr {
                                if !item.is_null() {
                                    next_nodes.push(item);
                                }
                            }
                        }
                        JsonValue::Null => {}
                        other => {
                            return Err(anyhow!(
                                "records_path '{}' 的通配段 '[*]' 期望数组，实际为 {}",
                                self.raw,
                                json_type_name(&other)
                            ));
                        }
                    },
                }
            }
            nodes = next_nodes;
            if nodes.is_empty() {
                return Ok(Vec::new());
            }
        }

        let mut records = Vec::new();
        for node in nodes {
            let effective = match node {
                JsonValue::String(s) => match try_parse_embedded_json(&s) {
                    Some(parsed) => parsed,
                    None => JsonValue::String(s),
                },
                other => other,
            };
            match effective {
                JsonValue::Null => continue,
                JsonValue::Object(_) => {
                    if records.len() >= cap {
                        return Err(anyhow!(
                            "FATAL_POLICY_ERROR: records_path '{}' 单条消息展开记录数超过上限 ({})",
                            self.raw,
                            cap
                        ));
                    }
                    records.push(effective);
                }
                JsonValue::Array(arr) => {
                    for (idx, item) in arr.into_iter().enumerate() {
                        let eff_item = match item {
                            JsonValue::String(s) => match try_parse_embedded_json(&s) {
                                Some(parsed) => parsed,
                                None => JsonValue::String(s),
                            },
                            other => other,
                        };
                        if eff_item.is_null() {
                            continue;
                        }
                        if !eff_item.is_object() {
                            return Err(anyhow!(
                                "records_path '{}' 展开结果第 {} 项不是 JSON 对象 (实际类型: {})",
                                self.raw,
                                idx,
                                json_type_name(&eff_item)
                            ));
                        }
                        if records.len() >= cap {
                            return Err(anyhow!(
                                "FATAL_POLICY_ERROR: records_path '{}' 单条消息展开记录数超过上限 ({})",
                                self.raw,
                                cap
                            ));
                        }
                        records.push(eff_item);
                    }
                }
                other => {
                    return Err(anyhow!(
                        "records_path '{}' 指向的值必须为 JSON 对象或对象数组，实际为 {}",
                        self.raw,
                        json_type_name(&other)
                    ));
                }
            }
        }
        Ok(records)
    }
}

fn json_type_name(v: &JsonValue) -> &'static str {
    match v {
        JsonValue::Null => "null",
        JsonValue::Bool(_) => "boolean",
        JsonValue::Number(_) => "number",
        JsonValue::String(_) => "string",
        JsonValue::Array(_) => "array",
        JsonValue::Object(_) => "object",
    }
}

fn row_get_prefer_exact<'a>(row: &'a RowRecord, name: &str) -> Option<&'a CellValue> {
    if let Some(pos) = row.columns.iter().position(|c| c == name) {
        return row.values.get(pos);
    }
    row.get(name)
}

fn lookup_object_field<'a>(obj: &'a Map<String, JsonValue>, key: &str) -> Option<&'a JsonValue> {
    if let Some(v) = obj.get(key) {
        return Some(v);
    }
    obj.iter()
        .find(|(k, _)| k.eq_ignore_ascii_case(key))
        .map(|(_, v)| v)
}

fn index_array(arr: &[JsonValue], idx: i64) -> Option<&JsonValue> {
    if idx >= 0 {
        usize::try_from(idx).ok().and_then(|i| arr.get(i))
    } else {
        let len = i128::from(arr.len() as u64);
        let pos = len + i128::from(idx);
        if pos < 0 {
            None
        } else {
            usize::try_from(pos).ok().and_then(|i| arr.get(i))
        }
    }
}

fn try_parse_embedded_json(raw: &str) -> Option<JsonValue> {
    let trimmed = raw.trim();
    if !(trimmed.starts_with('{') || trimmed.starts_with('[')) {
        return None;
    }
    serde_json::from_str::<JsonValue>(trimmed).ok()
}

fn eval_segments_json(cur: &JsonValue, segs: &[PathSegment]) -> Option<JsonValue> {
    if segs.is_empty() {
        return Some(cur.clone());
    }
    // Transparently parse embedded JSON strings when traversing deeper
    if let JsonValue::String(s) = cur {
        let parsed = try_parse_embedded_json(s)?;
        return eval_segments_json(&parsed, segs);
    }
    match &segs[0] {
        PathSegment::Field(name) => {
            let obj = cur.as_object()?;
            let next = lookup_object_field(obj, name)?;
            eval_segments_json(next, &segs[1..])
        }
        PathSegment::Index(idx) => {
            let arr = cur.as_array()?;
            let next = index_array(arr, *idx)?;
            eval_segments_json(next, &segs[1..])
        }
        PathSegment::Wildcard => {
            let arr = cur.as_array()?;
            let mut collected = Vec::with_capacity(arr.len());
            for item in arr {
                if let Some(val) = eval_segments_json(item, &segs[1..]) {
                    collected.push(val);
                }
            }
            Some(JsonValue::Array(collected))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn parse_valid_json_paths_and_properties() {
        let root = JsonPath::parse("$").unwrap();
        assert!(root.is_root());
        assert_eq!(root.root_column(), None);
        assert!(!root.has_wildcard());

        let nested = JsonPath::parse("$.user.profile.name").unwrap();
        assert_eq!(nested.root_column(), Some("user"));
        assert_eq!(nested.segments().len(), 3);

        let quoted = JsonPath::parse("$['a.b'][\"c d\"][0][-1].中文_key-1").unwrap();
        assert_eq!(quoted.root_column(), Some("a.b"));
        assert_eq!(
            quoted.segments(),
            &[
                PathSegment::Field("a.b".into()),
                PathSegment::Field("c d".into()),
                PathSegment::Index(0),
                PathSegment::Index(-1),
                PathSegment::Field("中文_key-1".into()),
            ]
        );

        let escaped = JsonPath::parse(r#"$['o\'clock']["line\\1"]"#).unwrap();
        assert_eq!(
            escaped.segments(),
            &[
                PathSegment::Field("o'clock".into()),
                PathSegment::Field("line\\1".into()),
            ]
        );

        let wild = JsonPath::parse("$.events[*].items[0].sku").unwrap();
        assert!(wild.has_wildcard());
    }

    #[test]
    fn parse_rejects_all_malformed_and_unsupported_json_paths() {
        let bad_cases = [
            "",
            "   ",
            "user.id",
            "a.b",
            "$.",
            "$.a.",
            "$.a..b",
            "$..id",
            "$.*",
            "$.a.*",
            "$.a[",
            "$.a[]",
            "$.a[abc]",
            "$.a[+1]",
            "$.a[0",
            "$.a[0]foo",
            "$.a[*foo]",
            "$['unclosed",
            "$['']",
            "$[\"\"]",
            "$['a'b]",
            "$['a' ]",
            r"$['bad\']",
            r"$['bad\x']",
            "$.a[?(@.x==1)]",
            "$.a b",
            "$.a$b",
            "$.a\"b",
            "$.a'b",
            "$.[0]",
        ];
        for case in bad_cases {
            assert!(
                JsonPath::parse(case).is_err(),
                "expected malformed JSONPath '{}' to be rejected",
                case
            );
        }

        // Depth > 64 must fail fast
        let too_deep = format!("${}", ".a".repeat(MAX_JSON_PATH_DEPTH + 1));
        assert!(JsonPath::parse(&too_deep).is_err());
    }

    #[test]
    fn extract_from_json_handles_nested_indices_wildcards_case_and_embedded_json() {
        let doc = json!({
            "user": {
                "ID": 101,
                "profile": { "name": "Alice" }
            },
            "a.b": { "v": 42 },
            "items": [
                { "sku": "S1", "qty": 2 },
                { "sku": "S2", "qty": 5 }
            ],
            "ext_str": r#"{"channel":"wechat","tags":["vip","new"]}"#
        });

        assert_eq!(
            JsonPath::parse("$.user.profile.name")
                .unwrap()
                .extract_from_json(&doc),
            Some(json!("Alice"))
        );
        // Case-insensitive fallback
        assert_eq!(
            JsonPath::parse("$.user.id").unwrap().extract_from_json(&doc),
            Some(json!(101))
        );
        // Quoted dotted key
        assert_eq!(
            JsonPath::parse("$['a.b'].v").unwrap().extract_from_json(&doc),
            Some(json!(42))
        );
        // Positive and negative array index
        assert_eq!(
            JsonPath::parse("$.items[0].sku").unwrap().extract_from_json(&doc),
            Some(json!("S1"))
        );
        assert_eq!(
            JsonPath::parse("$.items[-1].qty").unwrap().extract_from_json(&doc),
            Some(json!(5))
        );
        // Out of bounds -> None
        assert_eq!(
            JsonPath::parse("$.items[9].sku").unwrap().extract_from_json(&doc),
            None
        );
        assert_eq!(
            JsonPath::parse("$.items[-9].sku").unwrap().extract_from_json(&doc),
            None
        );
        // Wildcard projection collects into array
        assert_eq!(
            JsonPath::parse("$.items[*].sku").unwrap().extract_from_json(&doc),
            Some(json!(["S1", "S2"]))
        );
        // Embedded JSON string transparent descent
        assert_eq!(
            JsonPath::parse("$.ext_str.tags[1]").unwrap().extract_from_json(&doc),
            Some(json!("new"))
        );
    }

    #[test]
    fn extract_from_row_distinguishes_absent_top_level_vs_explicit_null() {
        let row = RowRecord {
            columns: vec!["id".into(), "user".into(), "raw_str".into()],
            values: vec![
                CellValue::Int(1),
                CellValue::Json(json!({"name": "Bob", "addr": null})),
                CellValue::String(r#"{"score":99}"#.into()),
            ],
        };

        // Present nested field
        assert_eq!(
            JsonPath::parse("$.user.name").unwrap().extract_from_row(&row),
            Some(CellValue::String("Bob".into()))
        );
        // Present parent object, absent child key -> Some(Null)
        assert_eq!(
            JsonPath::parse("$.user.missing").unwrap().extract_from_row(&row),
            Some(CellValue::Null)
        );
        // Present parent object, explicit null intermediate -> Some(Null)
        assert_eq!(
            JsonPath::parse("$.user.addr.city").unwrap().extract_from_row(&row),
            Some(CellValue::Null)
        );
        // Absent top-level column -> None (protects partial updates!)
        assert_eq!(
            JsonPath::parse("$.other.field").unwrap().extract_from_row(&row),
            None
        );
        // Embedded JSON string column
        assert_eq!(
            JsonPath::parse("$.raw_str.score").unwrap().extract_from_row(&row),
            Some(CellValue::Int(99))
        );
        // Root '$' packs full row as JSON object
        let root_cell = JsonPath::parse("$").unwrap().extract_from_row(&row).unwrap();
        match root_cell {
            CellValue::Json(JsonValue::Object(map)) => {
                assert_eq!(map.get("id"), Some(&json!(1)));
            }
            other => panic!("expected JSON object for '$', got {:?}", other),
        }
    }

    #[test]
    fn extract_records_handles_expansion_edge_cases_and_errors() {
        // 1. Standard envelope with array (`$.data[*]` and `$.data` both work)
        let msg = json!({
            "batch_id": "b1",
            "data": [{"id": 1}, null, {"id": 2}]
        });
        let recs1 = JsonPath::parse("$.data[*]")
            .unwrap()
            .extract_records(&msg, 100)
            .unwrap();
        assert_eq!(recs1.len(), 2);
        assert_eq!(recs1[0]["id"], json!(1));
        assert_eq!(recs1[1]["id"], json!(2));

        let recs2 = JsonPath::parse("$.data")
            .unwrap()
            .extract_records(&msg, 100)
            .unwrap();
        assert_eq!(recs2.len(), 2);

        // 2. Nested 2-level array expansion
        let nested = json!({
            "batches": [
                {"rows": [{"id": 10}, {"id": 11}]},
                {"rows": [{"id": 12}]}
            ]
        });
        let recs3 = JsonPath::parse("$.batches[*].rows[*]")
            .unwrap()
            .extract_records(&nested, 100)
            .unwrap();
        assert_eq!(recs3.len(), 3);

        // 3. Missing path / null / empty array -> Ok(empty)
        assert!(JsonPath::parse("$.missing[*]")
            .unwrap()
            .extract_records(&msg, 100)
            .unwrap()
            .is_empty());
        assert!(JsonPath::parse("$.data[*]")
            .unwrap()
            .extract_records(&json!({"data": []}), 100)
            .unwrap()
            .is_empty());
        assert!(JsonPath::parse("$.data")
            .unwrap()
            .extract_records(&json!({"data": null}), 100)
            .unwrap()
            .is_empty());

        // 4. Scalar item inside array or scalar target -> Err
        assert!(JsonPath::parse("$.data[*]")
            .unwrap()
            .extract_records(&json!({"data": [1, 2]}), 100)
            .is_err());
        assert!(JsonPath::parse("$.data")
            .unwrap()
            .extract_records(&json!({"data": "not_an_object"}), 100)
            .is_err());
        assert!(JsonPath::parse("$.data[*]")
            .unwrap()
            .extract_records(&json!({"data": {"not": "array"}}), 100)
            .is_err());

        // 5. Expansion cap enforcement
        let err = JsonPath::parse("$.data[*]")
            .unwrap()
            .extract_records(&json!({"data": [{"a":1},{"a":2},{"a":3}]}), 2)
            .unwrap_err();
        assert!(err.to_string().contains("FATAL_POLICY_ERROR"));

        // 6. Non-JSON string under wildcard MUST fail fast (not silently return empty),
        //    while embedded JSON string at leaf unwraps identically for $.data and $.data[*]
        assert!(
            JsonPath::parse("$.data[*]")
                .unwrap()
                .extract_records(&json!({"data": "not_json"}), 100)
                .is_err(),
            "wildcard over plain non-JSON string must return Err"
        );
        let embedded = json!({"data": "[{\"id\":1},{\"id\":2}]"});
        let r_leaf = JsonPath::parse("$.data")
            .unwrap()
            .extract_records(&embedded, 100)
            .unwrap();
        let r_wild = JsonPath::parse("$.data[*]")
            .unwrap()
            .extract_records(&embedded, 100)
            .unwrap();
        assert_eq!(r_leaf.len(), 2);
        assert_eq!(r_leaf, r_wild);
    }
}
