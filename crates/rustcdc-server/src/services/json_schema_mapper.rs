//! JSONPath validation and JSON Sample / JSON Schema recursive path expansion for RustCDC.

use regex::Regex;
use rustcdc_protocol::JsonPath;
use serde::Serialize;
use serde_json::{Map, Value};
use std::collections::{HashMap, HashSet};
use std::sync::OnceLock;

pub const MAX_INPUT_BYTES: usize = 512 * 1024;
pub const MAX_SAMPLE_RECORDS: usize = 200;
pub const MAX_EXPANDED_FIELDS: usize = 1000;

fn safe_dot_key_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r"^[A-Za-z_\u{4e00}-\u{9fff}][A-Za-z0-9_\u{4e00}-\u{9fff}@-]*$")
            .expect("valid dot key regex")
    })
}

fn iso_datetime_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(
            r"^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(?:\.\d{1,9})?(?:Z|[+-]\d{2}:?\d{2})?$",
        )
        .expect("valid iso datetime regex")
    })
}

fn iso_date_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"^\d{4}-\d{2}-\d{2}$").expect("valid iso date regex"))
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct ParsedJsonField {
    pub path: String,
    pub suggested_target_column: String,
    pub inferred_source_type: String,
    pub recommended_target_type: String,
    pub sample_value: Option<String>,
    pub is_leaf: bool,
    pub depth: usize,
    pub description: String,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct ParseJsonSchemaResponse {
    pub detected_mode: String,
    pub sample_count: usize,
    pub truncated: bool,
    pub fields: Vec<ParsedJsonField>,
}

/// Validates a JSONPath expression using the exact engine parser (`rustcdc_protocol::JsonPath`).
pub fn validate_json_path(raw: &str, allow_wildcard: bool) -> Result<String, String> {
    let jp = JsonPath::parse(raw).map_err(|e| e.to_string())?;
    if !allow_wildcard && jp.has_wildcard() {
        return Err(format!("JSONPath '{}' 在当前配置项中不支持通配符 '[*]'", raw.trim()));
    }
    Ok(jp.as_str().to_string())
}

/// Validates task-level Kafka decoding/envelope overrides in `advanced_params`.
pub fn validate_kafka_advanced_params(
    adv_map: &Map<String, Value>,
    scope_label: &str,
) -> Result<(), String> {
    for (raw_k, raw_v) in adv_map {
        let kl = raw_k.trim().to_ascii_lowercase();
        let val = match raw_v {
            Value::Null => String::new(),
            Value::String(s) => s.trim().to_string(),
            other => other.to_string().trim().to_string(),
        };
        if val.is_empty() {
            continue;
        }
        match kl.as_str() {
            "kafka.format" => {
                let lv = val.to_ascii_lowercase();
                if !matches!(
                    lv.as_str(),
                    "json" | "canal" | "canal_json" | "canal-json" | "debezium" | "debezium_json" | "debezium-json"
                ) {
                    return Err(format!(
                        "{}.{} 取值 '{}' 无效，仅支持 json / canal / debezium",
                        scope_label, raw_k, val
                    ));
                }
            }
            "kafka.records_path" | "kafka.records-path" | "json.records_path" => {
                validate_json_path(&val, true)
                    .map_err(|e| format!("{}.{} 非法: {}", scope_label, raw_k, e))?;
            }
            "kafka.op_path" | "kafka.op-path" | "json.op_path" => {
                validate_json_path(&val, false)
                    .map_err(|e| format!("{}.{} 非法: {}", scope_label, raw_k, e))?;
            }
            "kafka.event_time_path" | "kafka.event-time-path" | "json.event_time_path" => {
                validate_json_path(&val, false)
                    .map_err(|e| format!("{}.{} 非法: {}", scope_label, raw_k, e))?;
            }
            "kafka.auto_offset_reset" | "kafka.auto-offset-reset" => {
                let lv = val.to_ascii_lowercase();
                if !matches!(lv.as_str(), "earliest" | "latest" | "none" | "error") {
                    return Err(format!(
                        "{}.{} 取值 '{}' 无效，仅支持 earliest / latest / none",
                        scope_label, raw_k, val
                    ));
                }
            }
            _ => {}
        }
    }
    Ok(())
}

/// Formats field segments into a canonical JSONPath string accepted by `JsonPath::parse`.
pub fn format_json_path(parts: &[String]) -> String {
    if parts.is_empty() {
        return "$".to_string();
    }
    let re = safe_dot_key_re();
    let mut out = String::from("$");
    for key in parts {
        if re.is_match(key) {
            out.push('.');
            out.push_str(key);
        } else {
            let escaped = key
                .replace('\\', "\\\\")
                .replace('\'', "\\'")
                .replace('\n', "\\n")
                .replace('\r', "\\r")
                .replace('\t', "\\t");
            out.push_str("['");
            out.push_str(&escaped);
            out.push_str("']");
        }
    }
    out
}

pub fn recommend_target_type(inferred_source_type: &str, target_engine: &str) -> String {
    let src = inferred_source_type.trim().to_ascii_lowercase();
    let eng = target_engine.trim().to_ascii_lowercase();
    match eng.as_str() {
        "doris" | "starrocks" => match src.as_str() {
            "bigint" => "BIGINT",
            "double" => "DOUBLE",
            "boolean" => "BOOLEAN",
            "date" => "DATE",
            "datetime" => "DATETIME(3)",
            "json" | "array" => "JSON",
            _ => "VARCHAR(512)",
        }
        .to_string(),
        "mysql" | "oceanbase" => match src.as_str() {
            "bigint" => "BIGINT",
            "double" => "DOUBLE",
            "boolean" => "TINYINT(1)",
            "date" => "DATE",
            "datetime" => "DATETIME(3)",
            "json" | "array" => "JSON",
            _ => "VARCHAR(512)",
        }
        .to_string(),
        "postgres" | "postgresql" | "pg" | "kingbase" => match src.as_str() {
            "bigint" => "BIGINT",
            "double" => "DOUBLE PRECISION",
            "boolean" => "BOOLEAN",
            "date" => "DATE",
            "datetime" => "TIMESTAMP(3)",
            "json" | "array" => "JSONB",
            _ => "TEXT",
        }
        .to_string(),
        "clickhouse" => match src.as_str() {
            "bigint" => "Nullable(Int64)",
            "double" => "Nullable(Float64)",
            "boolean" => "Nullable(Bool)",
            "date" => "Nullable(Date32)",
            "datetime" => "Nullable(DateTime64(3))",
            _ => "Nullable(String)",
        }
        .to_string(),
        "snowflake" => match src.as_str() {
            "bigint" => "BIGINT",
            "double" => "DOUBLE",
            "boolean" => "BOOLEAN",
            "date" => "DATE",
            "datetime" => "TIMESTAMP_NTZ(3)",
            "json" | "array" => "VARIANT",
            _ => "VARCHAR",
        }
        .to_string(),
        "sqlserver" | "mssql" => match src.as_str() {
            "bigint" => "BIGINT",
            "double" => "FLOAT",
            "boolean" => "BIT",
            "date" => "DATE",
            "datetime" => "DATETIME2(3)",
            _ => "NVARCHAR(512)",
        }
        .to_string(),
        "rustsql" => match src.as_str() {
            "bigint" => "INTEGER",
            "double" => "REAL",
            "boolean" => "BOOLEAN",
            "date" => "DATE",
            "datetime" => "DATETIME",
            "json" | "array" => "JSON",
            _ => "TEXT",
        }
        .to_string(),
        _ => if src.is_empty() { "string".to_string() } else { src },
    }
}

fn suggest_target_column_name(
    parts: &[String],
    case_strategy: &str,
    used_lower: &mut HashSet<String>,
) -> String {
    let raw = if parts.is_empty() {
        "raw_payload".to_string()
    } else {
        parts.join("_")
    };
    let mut cleaned = String::with_capacity(raw.len());
    let mut prev_us = false;
    for ch in raw.chars() {
        let ok = ch.is_ascii_alphanumeric() || ch == '_' || ('\u{4e00}'..='\u{9fff}').contains(&ch);
        if ok && ch != '_' {
            cleaned.push(ch);
            prev_us = false;
        } else if !prev_us && !cleaned.is_empty() {
            cleaned.push('_');
            prev_us = true;
        }
    }
    while cleaned.ends_with('_') {
        cleaned.pop();
    }
    if cleaned.is_empty() {
        cleaned = "col".to_string();
    }
    if cleaned.chars().next().is_some_and(|c| c.is_ascii_digit()) {
        cleaned = format!("f_{}", cleaned);
    }
    let truncated: String = cleaned.chars().take(100).collect();
    let base = match case_strategy {
        "upper" => truncated.to_uppercase(),
        "lower" => truncated.to_lowercase(),
        _ => truncated,
    };

    let mut candidate = base.clone();
    let mut suffix = 2usize;
    while used_lower.contains(&candidate.to_lowercase()) {
        let prefix: String = base.chars().take(94).collect();
        candidate = format!("{}_{}", prefix, suffix);
        suffix += 1;
    }
    used_lower.insert(candidate.to_lowercase());
    candidate
}

fn infer_scalar_type(val: &Value) -> &'static str {
    match val {
        Value::Null => "null",
        Value::Bool(_) => "boolean",
        Value::Number(n) => {
            if n.is_i64() || n.is_u64() {
                "bigint"
            } else {
                "double"
            }
        }
        Value::String(s) => {
            let trimmed = s.trim();
            if !trimmed.is_empty() {
                if iso_datetime_re().is_match(trimmed) {
                    return "datetime";
                }
                if iso_date_re().is_match(trimmed) {
                    return "date";
                }
            }
            "string"
        }
        Value::Array(_) => "array",
        Value::Object(_) => "json",
    }
}

fn merge_inferred_types(a: &'static str, b: &'static str) -> &'static str {
    if a == b {
        return a;
    }
    if a == "null" {
        return b;
    }
    if b == "null" {
        return a;
    }
    match (a, b) {
        ("bigint", "double") | ("double", "bigint") => "double",
        ("date", "datetime") | ("datetime", "date") => "datetime",
        ("json", "array") | ("array", "json") => "json",
        _ => "string",
    }
}

fn format_sample_preview(val: &Value) -> Option<String> {
    if val.is_null() {
        return None;
    }
    let text = match val {
        Value::String(s) => s.clone(),
        Value::Object(_) | Value::Array(_) => serde_json::to_string(val).unwrap_or_default(),
        other => other.to_string(),
    };
    let count = text.chars().count();
    if count > 120 {
        let prefix: String = text.chars().take(117).collect();
        Some(format!("{}...", prefix))
    } else {
        Some(text)
    }
}

fn is_likely_json_schema(doc: &Value) -> bool {
    let Some(obj) = doc.as_object() else {
        return false;
    };
    if obj.contains_key("$schema") {
        return true;
    }
    let schema_type = obj.get("type");
    let props = obj.get("properties").and_then(|v| v.as_object());
    if let Some(p) = props {
        let is_obj_type = schema_type.is_some_and(|t| {
            t.as_str() == Some("object")
                || t.as_array()
                    .is_some_and(|a| a.iter().any(|x| x.as_str() == Some("object")))
        });
        if is_obj_type {
            return true;
        }
        if !p.is_empty() {
            let schema_like = p
                .values()
                .filter(|v| {
                    v.as_object().is_some_and(|m| {
                        [
                            "type",
                            "$ref",
                            "properties",
                            "items",
                            "anyOf",
                            "oneOf",
                            "allOf",
                            "enum",
                        ]
                        .iter()
                        .any(|k| m.contains_key(*k))
                    })
                })
                .count();
            if schema_like >= (p.len() / 2 + (p.len() % 2)).max(1) {
                return true;
            }
        }
    }
    false
}

fn resolve_json_pointer<'a>(root: &'a Value, reference: &str) -> Option<&'a Map<String, Value>> {
    let rest = reference.strip_prefix("#/")?;
    let mut cur = root;
    for raw_part in rest.split('/') {
        let part = raw_part.replace("~1", "/").replace("~0", "~");
        cur = cur.as_object()?.get(&part)?;
    }
    cur.as_object()
}

fn schema_scalar_type(node: &Map<String, Value>) -> &'static str {
    let raw_type: Option<String> = match node.get("type") {
        Some(Value::String(s)) => Some(s.clone()),
        Some(Value::Array(arr)) => {
            let non_null: Vec<&str> = arr
                .iter()
                .filter_map(|v| v.as_str())
                .filter(|&s| s != "null")
                .collect();
            if non_null.len() == 1 {
                Some(non_null[0].to_string())
            } else if non_null.len() == 2
                && non_null.contains(&"integer")
                && non_null.contains(&"number")
            {
                Some("number".to_string())
            } else if !non_null.is_empty() {
                Some("string".to_string())
            } else {
                Some("null".to_string())
            }
        }
        _ => None,
    };
    let fmt = node
        .get("format")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    match raw_type.as_deref() {
        Some("integer") => return "bigint",
        Some("number") => return "double",
        Some("boolean") => return "boolean",
        Some("array") => return "array",
        Some("object") => return "json",
        Some("string") => {
            return match fmt.as_str() {
                "date-time" => "datetime",
                "date" => "date",
                _ => "string",
            };
        }
        _ => {}
    }
    if node.get("properties").is_some_and(|v| v.is_object()) {
        return "json";
    }
    if let Some(arr) = node.get("enum").and_then(|v| v.as_array()) {
        if !arr.is_empty() {
            let mut inferred = "null";
            for item in arr {
                inferred = merge_inferred_types(inferred, infer_scalar_type(item));
            }
            return if inferred == "null" {
                "string"
            } else {
                inferred
            };
        }
    }
    "string"
}

fn inferred_to_schema_type(inferred: &str) -> &'static str {
    match inferred {
        "bigint" => "integer",
        "double" => "number",
        "boolean" => "boolean",
        "array" => "array",
        "json" => "object",
        _ => "string",
    }
}

struct NormalizedSchemaNode {
    node: Map<String, Value>,
    refs: HashSet<String>,
    /// Per-property ancestor `$ref` sets for properties contributed by `allOf`/`anyOf`/`oneOf`
    /// branches, so sibling branches reusing the same `$ref` never false-positive as cycles while
    /// genuine self-recursion inside a branch still terminates.
    prop_refs: HashMap<String, HashSet<String>>,
}

fn normalize_schema_node(
    node: &Map<String, Value>,
    root: &Value,
    visited_refs: &HashSet<String>,
) -> Result<NormalizedSchemaNode, String> {
    if let Some(ref_str) = node.get("$ref").and_then(|v| v.as_str()) {
        if visited_refs.contains(ref_str) {
            let mut m = Map::new();
            m.insert("type".into(), Value::String("object".into()));
            let desc = node
                .get("description")
                .and_then(|v| v.as_str())
                .map(ToString::to_string)
                .unwrap_or_else(|| format!("循环引用 {}", ref_str));
            m.insert("description".into(), Value::String(desc));
            return Ok(NormalizedSchemaNode {
                node: m,
                refs: visited_refs.clone(),
                prop_refs: HashMap::new(),
            });
        }
        let target = resolve_json_pointer(root, ref_str)
            .ok_or_else(|| format!("无法解析 JSON Schema 本地引用 $ref: '{}'", ref_str))?;
        let mut merged = target.clone();
        for (k, v) in node {
            if k != "$ref" {
                merged.insert(k.clone(), v.clone());
            }
        }
        let mut next_refs = visited_refs.clone();
        next_refs.insert(ref_str.to_string());
        return normalize_schema_node(&merged, root, &next_refs);
    }

    if let Some(all_of) = node.get("allOf").and_then(|v| v.as_array()) {
        if !all_of.is_empty() {
            let mut merged_props = node
                .get("properties")
                .and_then(|v| v.as_object())
                .cloned()
                .unwrap_or_default();
            let mut prop_refs: HashMap<String, HashSet<String>> = HashMap::new();
            for k in merged_props.keys() {
                prop_refs.insert(k.clone(), visited_refs.clone());
            }
            let mut merged_type = node.get("type").cloned();
            let mut merged_desc = node
                .get("description")
                .or_else(|| node.get("title"))
                .cloned();
            for sub in all_of {
                let Some(sub_obj) = sub.as_object() else {
                    continue;
                };
                // Evaluate each sibling branch against the parent's visited_refs (NOT prior siblings').
                let resolved = normalize_schema_node(sub_obj, root, visited_refs)?;
                if let Some(sp) = resolved.node.get("properties").and_then(|v| v.as_object()) {
                    for (k, v) in sp {
                        merged_props.insert(k.clone(), v.clone());
                        let child_ancestors = resolved
                            .prop_refs
                            .get(k)
                            .cloned()
                            .unwrap_or_else(|| resolved.refs.clone());
                        prop_refs.insert(k.clone(), child_ancestors);
                    }
                }
                if merged_type.is_none() {
                    if let Some(t) = resolved.node.get("type") {
                        merged_type = Some(t.clone());
                    }
                }
                if merged_desc.is_none() {
                    if let Some(d) = resolved
                        .node
                        .get("description")
                        .or_else(|| resolved.node.get("title"))
                    {
                        merged_desc = Some(d.clone());
                    }
                }
            }
            let mut out = node.clone();
            out.remove("allOf");
            if !merged_props.is_empty() {
                out.insert("properties".into(), Value::Object(merged_props));
                out.insert(
                    "type".into(),
                    merged_type.unwrap_or_else(|| Value::String("object".into())),
                );
            }
            if let Some(d) = merged_desc {
                out.insert("description".into(), d);
            }
            return Ok(NormalizedSchemaNode {
                node: out,
                refs: visited_refs.clone(),
                prop_refs,
            });
        }
    }

    for union_key in ["anyOf", "oneOf"] {
        if let Some(branches) = node.get(union_key).and_then(|v| v.as_array()) {
            if !branches.is_empty() {
                let mut non_null: Vec<NormalizedSchemaNode> = Vec::new();
                for br in branches {
                    let Some(br_obj) = br.as_object() else {
                        continue;
                    };
                    // Evaluate each union branch independently against parent's visited_refs.
                    let resolved = normalize_schema_node(br_obj, root, visited_refs)?;
                    if resolved.node.get("type").and_then(|v| v.as_str()) == Some("null") {
                        continue;
                    }
                    non_null.push(resolved);
                }
                if non_null.len() == 1 {
                    let mut chosen = non_null.remove(0);
                    if !chosen.node.contains_key("description") {
                        if let Some(d) = node.get("description") {
                            chosen.node.insert("description".into(), d.clone());
                        }
                    }
                    return Ok(chosen);
                }
                if non_null.len() > 1 {
                    let mut out = Map::new();
                    if let Some(d) = node.get("description") {
                        out.insert("description".into(), d.clone());
                    }
                    if non_null
                        .iter()
                        .all(|b| b.node.get("properties").is_some_and(|v| v.is_object()))
                    {
                        let mut props = Map::new();
                        let mut prop_refs: HashMap<String, HashSet<String>> = HashMap::new();
                        for b in non_null {
                            if let Some(p) = b.node.get("properties").and_then(|v| v.as_object()) {
                                for (k, v) in p {
                                    props.insert(k.clone(), v.clone());
                                    let child_ancestors = b
                                        .prop_refs
                                        .get(k)
                                        .cloned()
                                        .unwrap_or_else(|| b.refs.clone());
                                    prop_refs.insert(k.clone(), child_ancestors);
                                }
                            }
                        }
                        out.insert("type".into(), Value::String("object".into()));
                        out.insert("properties".into(), Value::Object(props));
                        return Ok(NormalizedSchemaNode {
                            node: out,
                            refs: visited_refs.clone(),
                            prop_refs,
                        });
                    }
                    let mut inferred = "null";
                    for b in &non_null {
                        inferred = merge_inferred_types(inferred, schema_scalar_type(&b.node));
                    }
                    out.insert(
                        "type".into(),
                        Value::String(inferred_to_schema_type(inferred).into()),
                    );
                    return Ok(NormalizedSchemaNode {
                        node: out,
                        refs: visited_refs.clone(),
                        prop_refs: HashMap::new(),
                    });
                }
            }
        }
    }

    Ok(NormalizedSchemaNode {
        node: node.clone(),
        refs: visited_refs.clone(),
        prop_refs: HashMap::new(),
    })
}

fn extract_fields_from_json_schema(
    root: &Value,
    max_depth: usize,
    case_strategy: &str,
    target_engine: &str,
) -> Result<(Vec<ParsedJsonField>, bool), String> {
    let root_obj = root
        .as_object()
        .ok_or_else(|| "JSON Schema 根节点必须为 JSON 对象".to_string())?;
    let norm_root = normalize_schema_node(root_obj, root, &HashSet::new())?;
    let props = norm_root
        .node
        .get("properties")
        .and_then(|v| v.as_object())
        .filter(|p| !p.is_empty())
        .ok_or_else(|| "JSON Schema 根对象缺少非空的 properties 定义".to_string())?;

    let mut fields = Vec::new();
    let mut used_targets = HashSet::new();
    let mut truncated = false;

    #[allow(clippy::too_many_arguments)]
    fn walk(
        root: &Value,
        node_props: &Map<String, Value>,
        node_prop_refs: &HashMap<String, HashSet<String>>,
        prefix: &[String],
        depth: usize,
        max_depth: usize,
        case_strategy: &str,
        target_engine: &str,
        visited_refs: &HashSet<String>,
        fields: &mut Vec<ParsedJsonField>,
        used_targets: &mut HashSet<String>,
        truncated: &mut bool,
    ) -> Result<(), String> {
        for (prop_name, raw_child) in node_props {
            if prop_name.is_empty() {
                continue;
            }
            let Some(raw_obj) = raw_child.as_object() else {
                continue;
            };
            if fields.len() >= MAX_EXPANDED_FIELDS {
                *truncated = true;
                return Ok(());
            }
            let prop_visited = node_prop_refs.get(prop_name).unwrap_or(visited_refs);
            let child = normalize_schema_node(raw_obj, root, prop_visited)?;
            let mut cur_parts = prefix.to_vec();
            cur_parts.push(prop_name.clone());
            let path_str = format_json_path(&cur_parts);
            let desc = child
                .node
                .get("description")
                .or_else(|| child.node.get("title"))
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .trim()
                .to_string();
            let child_props = child
                .node
                .get("properties")
                .and_then(|v| v.as_object())
                .filter(|p| !p.is_empty());
            let has_nested = child_props.is_some() && depth < max_depth;
            let raw_inferred = if has_nested {
                "json"
            } else {
                schema_scalar_type(&child.node)
            };
            let inferred = if raw_inferred == "null" {
                "string"
            } else {
                raw_inferred
            };

            fields.push(ParsedJsonField {
                path: path_str,
                suggested_target_column: suggest_target_column_name(
                    &cur_parts,
                    case_strategy,
                    used_targets,
                ),
                inferred_source_type: inferred.to_string(),
                recommended_target_type: recommend_target_type(inferred, target_engine),
                sample_value: None,
                is_leaf: !has_nested,
                depth,
                description: desc,
            });
            if has_nested {
                if let Some(cp) = child_props {
                    walk(
                        root,
                        cp,
                        &child.prop_refs,
                        &cur_parts,
                        depth + 1,
                        max_depth,
                        case_strategy,
                        target_engine,
                        &child.refs,
                        fields,
                        used_targets,
                        truncated,
                    )?;
                }
            }
        }
        Ok(())
    }

    walk(
        root,
        props,
        &norm_root.prop_refs,
        &[],
        1,
        max_depth,
        case_strategy,
        target_engine,
        &norm_root.refs,
        &mut fields,
        &mut used_targets,
        &mut truncated,
    )?;
    Ok((fields, truncated))
}

struct SampleEntry {
    parts: Vec<String>,
    inferred_source_type: &'static str,
    sample_value: Option<String>,
    has_children: bool,
    depth: usize,
}

fn extract_fields_from_samples(
    samples: &[&Map<String, Value>],
    max_depth: usize,
    case_strategy: &str,
    target_engine: &str,
) -> (Vec<ParsedJsonField>, bool) {
    let mut order: Vec<String> = Vec::new();
    let mut entries: HashMap<String, SampleEntry> = HashMap::new();
    let mut truncated = false;

    fn walk_obj(
        obj: &Map<String, Value>,
        prefix: &[String],
        depth: usize,
        max_depth: usize,
        order: &mut Vec<String>,
        entries: &mut HashMap<String, SampleEntry>,
        truncated: &mut bool,
    ) {
        for (k, v) in obj {
            if k.is_empty() {
                continue;
            }
            let mut cur_parts = prefix.to_vec();
            cur_parts.push(k.clone());
            let path_str = format_json_path(&cur_parts);
            if !entries.contains_key(&path_str) && order.len() >= MAX_EXPANDED_FIELDS {
                *truncated = true;
                continue;
            }
            let nested_obj = v.as_object().filter(|m| !m.is_empty() && depth < max_depth);
            let is_nested = nested_obj.is_some();
            let inferred = if is_nested {
                "json"
            } else {
                infer_scalar_type(v)
            };

            if let Some(existing) = entries.get_mut(&path_str) {
                existing.inferred_source_type =
                    merge_inferred_types(existing.inferred_source_type, inferred);
                if existing.sample_value.is_none() && !v.is_null() {
                    existing.sample_value = format_sample_preview(v);
                }
                if is_nested {
                    existing.has_children = true;
                }
            } else {
                order.push(path_str.clone());
                entries.insert(
                    path_str,
                    SampleEntry {
                        parts: cur_parts.clone(),
                        inferred_source_type: inferred,
                        sample_value: format_sample_preview(v),
                        has_children: is_nested,
                        depth,
                    },
                );
            }

            if let Some(sub) = nested_obj {
                walk_obj(
                    sub,
                    &cur_parts,
                    depth + 1,
                    max_depth,
                    order,
                    entries,
                    truncated,
                );
            }
        }
    }

    for sample in samples {
        walk_obj(
            sample,
            &[],
            1,
            max_depth,
            &mut order,
            &mut entries,
            &mut truncated,
        );
    }

    let mut used_targets = HashSet::new();
    let mut fields = Vec::with_capacity(order.len());
    for path_str in order {
        let Some(ent) = entries.get(&path_str) else {
            continue;
        };
        let inferred = if ent.has_children {
            "json"
        } else if ent.inferred_source_type == "null" {
            "string"
        } else {
            ent.inferred_source_type
        };
        fields.push(ParsedJsonField {
            path: path_str,
            suggested_target_column: suggest_target_column_name(
                &ent.parts,
                case_strategy,
                &mut used_targets,
            ),
            inferred_source_type: inferred.to_string(),
            recommended_target_type: recommend_target_type(inferred, target_engine),
            sample_value: ent.sample_value.clone(),
            is_leaf: !ent.has_children,
            depth: ent.depth,
            description: String::new(),
        });
    }
    (fields, truncated)
}

/// Parses a sample JSON payload or a JSON Schema document into expandable JSONPath field definitions.
pub fn validate_rustsql_advanced_params(
    adv_map: &Map<String, Value>,
    scope_label: &str,
) -> Result<(), String> {
    for (raw_k, raw_v) in adv_map {
        let kl = raw_k.trim().to_ascii_lowercase().replace('-', "_");
        if !kl.starts_with("rustsql.") {
            continue;
        }
        if raw_v.is_null() {
            continue;
        }
        let sval_raw = match raw_v {
            Value::String(s) => s.trim().to_string(),
            Value::Number(n) => n.to_string(),
            Value::Bool(b) => {
                if matches!(
                    kl.as_str(),
                    "rustsql.cdc_wait_ms"
                        | "rustsql.cdc_batch_limit"
                        | "rustsql.poll_interval_ms"
                        | "rustsql.lookback_secs"
                ) {
                    return Err(format!("{}.{} 必须为整数", scope_label, raw_k));
                }
                b.to_string()
            }
            _ => raw_v.to_string(),
        };
        if sval_raw.is_empty() {
            continue;
        }
        let sval = sval_raw.to_ascii_lowercase();
        match kl.as_str() {
            "rustsql.cdc_mode" => {
                if !matches!(sval.as_str(), "auto" | "native_cdc" | "watermark") {
                    return Err(format!(
                        "{}.{} 取值 '{}' 无效，仅允许 auto / native_cdc / watermark",
                        scope_label, raw_k, sval_raw
                    ));
                }
            }
            "rustsql.engine_hint" => {
                if !matches!(sval.as_str(), "auto" | "sqlite" | "olap") {
                    return Err(format!(
                        "{}.{} 取值 '{}' 无效，仅允许 auto / sqlite / olap",
                        scope_label, raw_k, sval_raw
                    ));
                }
            }
            "rustsql.consistency" => {
                if !matches!(
                    sval.as_str(),
                    "local" | "session" | "strong" | "linearizable"
                ) {
                    return Err(format!(
                        "{}.{} 取值 '{}' 无效，仅允许 local / session / strong / linearizable",
                        scope_label, raw_k, sval_raw
                    ));
                }
            }
            "rustsql.optimize_after_load" => {
                if !matches!(
                    sval.as_str(),
                    "true" | "false" | "1" | "0" | "yes" | "no" | "on" | "off"
                ) {
                    return Err(format!(
                        "{}.{} 必须为布尔值 (true/false)",
                        scope_label, raw_k
                    ));
                }
            }
            "rustsql.cdc_wait_ms"
            | "rustsql.cdc_batch_limit"
            | "rustsql.poll_interval_ms"
            | "rustsql.lookback_secs" => {
                let iv: i64 = sval_raw
                    .parse()
                    .map_err(|_| format!("{}.{} 必须为整数", scope_label, raw_k))?;
                let (lo, hi) = match kl.as_str() {
                    "rustsql.cdc_wait_ms" => (0, 30_000),
                    "rustsql.cdc_batch_limit" => (1, 10_000),
                    "rustsql.poll_interval_ms" => (200, 60_000),
                    _ => (0, 86_400),
                };
                if iv < lo || iv > hi {
                    return Err(format!(
                        "{}.{} 超出允许范围 [{}, {}]",
                        scope_label, raw_k, lo, hi
                    ));
                }
            }
            _ => {}
        }
    }
    Ok(())
}

pub fn parse_json_or_schema(
    input_text: &str,
    mode: &str,
    records_path: Option<&str>,
    max_depth: usize,
    case_strategy: &str,
    target_engine: &str,
) -> Result<ParseJsonSchemaResponse, String> {
    if input_text.trim().is_empty() {
        return Err("请输入样例 JSON 或 JSON Schema 内容".to_string());
    }
    if input_text.len() > MAX_INPUT_BYTES {
        return Err(format!(
            "输入内容过大（上限 {} KB），请裁剪样例后重试",
            MAX_INPUT_BYTES / 1024
        ));
    }

    let norm_mode = if mode.trim().is_empty() {
        "auto".to_string()
    } else {
        mode.trim().to_ascii_lowercase()
    };
    if !matches!(norm_mode.as_str(), "auto" | "sample" | "json_schema") {
        return Err(format!(
            "不支持的解析模式 '{}'，仅支持 auto / sample / json_schema",
            mode
        ));
    }
    if !(1..=16).contains(&max_depth) {
        return Err("max_depth 必须为 1~16 之间的整数".to_string());
    }
    let norm_case = match case_strategy.trim().to_ascii_lowercase().as_str() {
        "" | "preserve" | "keep_source" => "keep_source",
        "upper" => "upper",
        "lower" => "lower",
        other => return Err(format!("不支持的大小写策略: '{}'", other)),
    };

    let doc: Value = serde_json::from_str(input_text)
        .map_err(|e| format!("JSON 语法解析失败: {}", e))?;

    let rp = records_path.map(str::trim).filter(|s| !s.is_empty());
    let detected_mode = if norm_mode == "auto" {
        if rp.is_some() {
            "sample"
        } else if is_likely_json_schema(&doc) {
            "json_schema"
        } else {
            "sample"
        }
    } else {
        norm_mode.as_str()
    };

    if detected_mode == "json_schema" {
        let (fields, truncated) =
            extract_fields_from_json_schema(&doc, max_depth, norm_case, target_engine)?;
        return Ok(ParseJsonSchemaResponse {
            detected_mode: "json_schema".to_string(),
            sample_count: 1,
            truncated,
            fields,
        });
    }

    let owned_records: Vec<Value>;
    let samples: Vec<&Map<String, Value>> = if let Some(rp_str) = rp {
        let jp = JsonPath::parse(rp_str).map_err(|e| e.to_string())?;
        owned_records = jp
            .extract_records(&doc, MAX_SAMPLE_RECORDS)
            .map_err(|e| e.to_string())?;
        if owned_records.is_empty() {
            return Err(format!(
                "使用 records_path '{}' 未在样例 JSON 中提取到任何记录对象",
                rp_str
            ));
        }
        owned_records
            .iter()
            .filter_map(|v| v.as_object())
            .collect()
    } else if let Some(obj) = doc.as_object() {
        vec![obj]
    } else if let Some(arr) = doc.as_array() {
        let mut out = Vec::new();
        for (idx, item) in arr.iter().take(MAX_SAMPLE_RECORDS).enumerate() {
            if item.is_null() {
                continue;
            }
            let Some(obj) = item.as_object() else {
                return Err(format!(
                    "样例 JSON 数组第 {} 项不是对象（如需从嵌套数组提取，请填写 records_path）",
                    idx
                ));
            };
            out.push(obj);
        }
        if out.is_empty() {
            return Err("样例 JSON 数组为空，无法推导字段".to_string());
        }
        out
    } else {
        return Err("样例 JSON 根节点必须为 JSON 对象或对象数组".to_string());
    };

    let (fields, truncated) =
        extract_fields_from_samples(&samples, max_depth, norm_case, target_engine);
    if fields.is_empty() {
        return Err("样例 JSON 对象为空，未提取到任何字段".to_string());
    }
    Ok(ParseJsonSchemaResponse {
        detected_mode: "sample".to_string(),
        sample_count: samples.len(),
        truncated,
        fields,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn validate_json_path_and_kafka_params() {
        for p in [
            "$",
            "$.id",
            "$.order.buyer.name",
            "$.items[0].sku",
            "$.items[-1].price",
            "$.data[*]",
            "$[*]",
            "$['a.b'][\"c d\"][0].中文-key_1",
        ] {
            assert_eq!(validate_json_path(p, true).unwrap(), p);
        }
        assert!(validate_json_path("$.events[*].op", false).is_err());
        for bad in ["", "user.id", "$.a..b", "$.*", "$.a[", "$.a[bad]", "$.a[?(@.x==1)]"] {
            assert!(validate_json_path(bad, true).is_err(), "expected err for {}", bad);
        }

        let good_map = json!({
            "kafka.format": "json",
            "kafka.records_path": "$.data[*]",
            "kafka.op_path": "$.meta.op",
            "kafka.delete_values": "DELETE,D",
            "kafka.event_time_path": "$.ts",
            "kafka.auto_offset_reset": "latest"
        });
        validate_kafka_advanced_params(good_map.as_object().unwrap(), "source.advanced_params")
            .unwrap();

        for bad_obj in [
            json!({"kafka.format": "avro"}),
            json!({"kafka.records_path": "data[*]"}),
            json!({"kafka.op_path": "$.data[*].op"}),
            json!({"kafka.event_time_path": "$.ts[bad]"}),
            json!({"kafka.auto_offset_reset": "from_start"}),
        ] {
            assert!(validate_kafka_advanced_params(bad_obj.as_object().unwrap(), "s").is_err());
        }
    }

    #[test]
    fn parse_json_sample_widening_dotted_keys_and_collision_dedup() {
        let sample = json!({
            "meta": {"batch": "b1"},
            "records": [
                {
                    "id": 1001,
                    "amount": 10,
                    "created_at": "2026-12-12 10:00:00",
                    "biz_date": "2026-12-12",
                    "paid": true,
                    "user": {"name": "Alice", "a.b": "dot-val"},
                    "user_name": "top-level-collision",
                    "tags": ["vip"]
                },
                {
                    "id": 1002,
                    "amount": 19.5,
                    "biz_date": "2026-12-12T08:00:00Z",
                    "user": {"name": null, "extra": "only-in-row-2"},
                    "nullable_only": null
                }
            ]
        })
        .to_string();

        let res =
            parse_json_or_schema(&sample, "auto", Some("$.records[*]"), 8, "lower", "doris")
                .unwrap();
        assert_eq!(res.detected_mode, "sample");
        assert_eq!(res.sample_count, 2);
        let by_path: HashMap<&str, &ParsedJsonField> =
            res.fields.iter().map(|f| (f.path.as_str(), f)).collect();

        assert_eq!(by_path["$.id"].inferred_source_type, "bigint");
        assert_eq!(by_path["$.id"].recommended_target_type, "BIGINT");
        assert_eq!(by_path["$.amount"].inferred_source_type, "double");
        assert_eq!(by_path["$.created_at"].recommended_target_type, "DATETIME(3)");
        assert_eq!(by_path["$.biz_date"].inferred_source_type, "datetime");
        assert_eq!(by_path["$.paid"].recommended_target_type, "BOOLEAN");
        assert_eq!(by_path["$.tags"].recommended_target_type, "JSON");
        assert!(!by_path["$.user"].is_leaf);
        assert!(by_path["$.user.name"].is_leaf);
        assert!(by_path["$.user.extra"].is_leaf);
        assert_eq!(by_path["$.nullable_only"].inferred_source_type, "string");

        let dotted = format_json_path(&["user".into(), "a.b".into()]);
        assert_eq!(dotted, "$.user['a.b']");
        assert!(by_path.contains_key(dotted.as_str()));

        let target_names: Vec<&str> = res
            .fields
            .iter()
            .map(|f| f.suggested_target_column.as_str())
            .collect();
        let unique_lower: HashSet<String> =
            target_names.iter().map(|s| s.to_lowercase()).collect();
        assert_eq!(target_names.len(), unique_lower.len());
        assert!(target_names.contains(&"user_name"));
        assert!(target_names.contains(&"user_name_2"));
    }

    #[test]
    fn parse_json_schema_refs_cycles_allof_anyof_and_invalid_inputs() {
        let schema = json!({
            "$schema": "https://json-schema.org/draft/2020-12/schema",
            "type": "object",
            "$defs": {
                "Address": {
                    "type": "object",
                    "properties": {
                        "city": {"type": "string", "description": "城市"},
                        "zip": {"type": ["integer", "null"]}
                    }
                },
                "RecursiveNode": {
                    "type": "object",
                    "properties": {
                        "label": {"type": "string"},
                        "parent": {"$ref": "#/$defs/RecursiveNode"}
                    }
                }
            },
            "properties": {
                "event_ts": {"type": "string", "format": "date-time", "description": "事件时间"},
                "biz_day": {"type": "string", "format": "date"},
                "buyer": {
                    "allOf": [
                        {"type": "object", "properties": {"id": {"type": "integer"}}},
                        {"type": "object", "properties": {"addr": {"$ref": "#/$defs/Address"}}}
                    ]
                },
                "nullable_score": {
                    "anyOf": [{"type": "null"}, {"type": "number"}],
                    "description": "可空得分"
                },
                "tree": {"$ref": "#/$defs/RecursiveNode"}
            }
        })
        .to_string();

        let res = parse_json_or_schema(&schema, "auto", None, 8, "keep_source", "mysql").unwrap();
        assert_eq!(res.detected_mode, "json_schema");
        let by_path: HashMap<&str, &ParsedJsonField> =
            res.fields.iter().map(|f| (f.path.as_str(), f)).collect();
        assert_eq!(by_path["$.event_ts"].recommended_target_type, "DATETIME(3)");
        assert_eq!(by_path["$.event_ts"].description, "事件时间");
        assert_eq!(by_path["$.biz_day"].recommended_target_type, "DATE");
        assert_eq!(by_path["$.buyer.id"].recommended_target_type, "BIGINT");
        assert_eq!(by_path["$.buyer.addr.city"].description, "城市");
        assert_eq!(by_path["$.buyer.addr.zip"].recommended_target_type, "BIGINT");
        assert_eq!(by_path["$.nullable_score"].recommended_target_type, "DOUBLE");
        assert!(by_path.contains_key("$.tree.label"));
        assert!(by_path.contains_key("$.tree.parent"));

        for (txt, mode, rp, depth) in [
            ("", "auto", None, 8),
            ("{bad json", "auto", None, 8),
            ("{}", "auto", None, 8),
            ("[]", "auto", None, 8),
            ("[1, 2]", "auto", None, 8),
            (r#"{"a":1}"#, "bogus", None, 8),
            (r#"{"a":1}"#, "auto", None, 0),
            (r#"{"a":1}"#, "auto", Some("$.missing[*]"), 8),
            (r#"{"type":"object","properties":{}}"#, "json_schema", None, 8),
            (
                r##"{"type":"object","properties":{"x":{"$ref":"#/$defs/Missing"}}}"##,
                "json_schema",
                None,
                8,
            ),
        ] {
            assert!(
                parse_json_or_schema(txt, mode, rp, depth, "keep_source", "doris").is_err(),
                "expected error for txt={}",
                txt
            );
        }
    }

    #[test]
    fn rustsql_target_type_and_advanced_param_validation() {
        let sample = serde_json::json!({
            "id": 1001,
            "amount": 99.5,
            "active": true,
            "created_at": "2026-12-13T08:00:00Z",
            "tags": ["a", "b"],
            "name": "alice"
        })
        .to_string();
        let res = parse_json_or_schema(&sample, "auto", None, 4, "keep_source", "rustsql").unwrap();
        let by_path: HashMap<&str, &str> = res
            .fields
            .iter()
            .map(|f| (f.path.as_str(), f.recommended_target_type.as_str()))
            .collect();
        assert_eq!(by_path["$.id"], "INTEGER");
        assert_eq!(by_path["$.amount"], "REAL");
        assert_eq!(by_path["$.active"], "BOOLEAN");
        assert_eq!(by_path["$.created_at"], "DATETIME");
        assert_eq!(by_path["$.tags"], "JSON");
        assert_eq!(by_path["$.name"], "TEXT");

        let good = serde_json::json!({
            "rustsql.cdc-mode": "native_cdc",
            "rustsql.cdc-wait-ms": "2000",
            "rustsql.cdc_batch_limit": 2000,
            "rustsql.engine-hint": "sqlite",
            "rustsql.consistency": "strong",
            "rustsql.optimize_after_load": "true"
        });
        validate_rustsql_advanced_params(good.as_object().unwrap(), "source").unwrap();

        for bad in [
            serde_json::json!({"rustsql.cdc-mode": "bad_mode"}),
            serde_json::json!({"rustsql.engine_hint": "mysql"}),
            serde_json::json!({"rustsql.consistency": "eventual"}),
            serde_json::json!({"rustsql.optimize_after_load": "maybe"}),
            serde_json::json!({"rustsql.cdc_wait_ms": 999999}),
            serde_json::json!({"rustsql.cdc_batch_limit": 0}),
            serde_json::json!({"rustsql.poll_interval_ms": true}),
        ] {
            assert!(
                validate_rustsql_advanced_params(bad.as_object().unwrap(), "source").is_err(),
                "expected invalid: {}",
                bad
            );
        }
    }

    #[test]
    fn json_schema_sibling_refs_do_not_false_cycle_and_truncated_is_exact() {
        // Two sibling allOf branches referencing the same $ref must both resolve their fields
        let schema = serde_json::json!({
            "$schema": "https://json-schema.org/draft/2020-12/schema",
            "type": "object",
            "$defs": {
                "Audit": {
                    "type": "object",
                    "properties": {
                        "created_by": { "type": "string" }
                    }
                },
                "WrapperA": {
                    "type": "object",
                    "properties": {
                        "audit_a": { "$ref": "#/$defs/Audit" }
                    }
                },
                "WrapperB": {
                    "type": "object",
                    "properties": {
                        "audit_b": { "$ref": "#/$defs/Audit" }
                    }
                }
            },
            "allOf": [
                {
                    "type": "object",
                    "properties": {
                        "first": { "allOf": [{ "$ref": "#/$defs/Audit" }] }
                    }
                },
                {
                    "type": "object",
                    "properties": {
                        "second": { "$ref": "#/$defs/Audit" }
                    }
                },
                { "$ref": "#/$defs/Audit" },
                {
                    "type": "object",
                    "properties": {
                        "extra": {
                            "anyOf": [
                                { "$ref": "#/$defs/WrapperA" },
                                { "$ref": "#/$defs/WrapperB" }
                            ]
                        }
                    }
                }
            ]
        })
        .to_string();

        // Direct sibling allOf reusing same $ref in a nested branch
        let sibling_ref_schema = serde_json::json!({
            "$schema": "https://json-schema.org/draft/2020-12/schema",
            "type": "object",
            "$defs": {
                "Money": {
                    "type": "object",
                    "properties": {
                        "amount": { "type": "number" },
                        "currency": { "type": "string" }
                    }
                }
            },
            "allOf": [
                { "$ref": "#/$defs/Money" },
                {
                    "allOf": [
                        { "$ref": "#/$defs/Money" }
                    ],
                    "properties": {
                        "tax": { "$ref": "#/$defs/Money" }
                    }
                }
            ]
        })
        .to_string();

        let _ = parse_json_or_schema(&schema, "json_schema", None, 6, "keep_source", "doris").unwrap();
        let res = parse_json_or_schema(
            &sibling_ref_schema,
            "json_schema",
            None,
            6,
            "keep_source",
            "doris",
        )
        .unwrap();
        let paths: Vec<&str> = res.fields.iter().map(|f| f.path.as_str()).collect();
        assert!(
            paths.contains(&"$.tax.amount") && paths.contains(&"$.tax.currency"),
            "sibling allOf branch must NOT falsely treat reused $ref as circular, got paths: {:?}",
            paths
        );

        // Exact boundary check for truncated flag (MAX_EXPANDED_FIELDS = 500)
        let mut exact_props = serde_json::Map::new();
        for i in 0..MAX_EXPANDED_FIELDS {
            exact_props.insert(format!("f{:04}", i), serde_json::json!({ "type": "string" }));
        }
        let exact_schema = serde_json::json!({
            "type": "object",
            "properties": exact_props
        })
        .to_string();
        let exact_res =
            parse_json_or_schema(&exact_schema, "json_schema", None, 4, "keep_source", "doris")
                .unwrap();
        assert_eq!(exact_res.fields.len(), MAX_EXPANDED_FIELDS);
        assert!(
            !exact_res.truncated,
            "exactly MAX_EXPANDED_FIELDS fields must report truncated=false"
        );

        let mut over_props = serde_json::Map::new();
        for i in 0..=MAX_EXPANDED_FIELDS {
            over_props.insert(format!("f{:04}", i), serde_json::json!({ "type": "string" }));
        }
        let over_schema = serde_json::json!({
            "type": "object",
            "properties": over_props
        })
        .to_string();
        let over_res =
            parse_json_or_schema(&over_schema, "json_schema", None, 4, "keep_source", "doris")
                .unwrap();
        assert_eq!(over_res.fields.len(), MAX_EXPANDED_FIELDS);
        assert!(
            over_res.truncated,
            "MAX_EXPANDED_FIELDS + 1 fields must report truncated=true"
        );
    }
}
