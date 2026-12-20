use crate::client::{
    ensure_es_shards_complete, urlencoding_seg, validate_es_index_name, ElasticsearchConnector,
};
use anyhow::{anyhow, Context, Result};
use async_trait::async_trait;
use serde_json::{Map, Value as JsonValue};
use std::collections::HashSet;
use tracing::debug;
use rustcdc_connector_api::CatalogClient;
use rustcdc_protocol::{CellValue, EngineType, ResourceId};
use rustcdc_schema::{map_column_type, ColumnSchema, CreateTableOptions, TableSchema};

/// Extracts a field or dot-separated nested path (e.g. `user.profile.age`) from an ES `_source` JSON object.
pub fn extract_nested_path(obj: &Map<String, JsonValue>, path: &str) -> CellValue {
    if let Some(direct) = obj.get(path) {
        return CellValue::from_json_value(direct.clone());
    }
    let mut cur_opt: Option<&JsonValue> = None;
    for (idx, part) in path.split('.').enumerate() {
        cur_opt = if idx == 0 {
            obj.get(part)
        } else {
            cur_opt.and_then(|v| v.as_object()).and_then(|m| m.get(part))
        };
    }
    match cur_opt {
        Some(v) => CellValue::from_json_value(v.clone()),
        None => CellValue::Null,
    }
}

pub(crate) fn flatten_es_properties(
    prefix: &str,
    props: &Map<String, JsonValue>,
    out: &mut Vec<ColumnSchema>,
) {
    for (name, def) in props {
        let full_name = if prefix.is_empty() {
            name.clone()
        } else {
            format!("{}.{}", prefix, name)
        };
        if let Some(nested_props) = def.get("properties").and_then(|v| v.as_object()) {
            let field_type = def.get("type").and_then(|v| v.as_str()).unwrap_or("object");
            if field_type == "nested" {
                let col = ColumnSchema::from_raw_type(full_name, "nested");
                out.push(col);
            } else {
                flatten_es_properties(&full_name, nested_props, out);
            }
        } else {
            let es_type = def.get("type").and_then(|v| v.as_str()).unwrap_or("text");
            out.push(ColumnSchema::from_raw_type(full_name, es_type));
        }
    }
}

/// Extracts deduplicated flattened columns across ALL backing indices returned by `GET /{index}/_mapping`
/// (supporting aliases and data streams spanning multiple rollover indices).
pub(crate) fn extract_es_mapping_columns(body: &JsonValue) -> Vec<ColumnSchema> {
    let mut id_col = ColumnSchema::from_raw_type("_id", "keyword");
    id_col.nullable = false;
    id_col.is_primary_key = true;
    id_col.pk_ordinal = Some(1);
    let mut cols = vec![id_col];
    let mut seen: HashSet<String> = HashSet::new();
    seen.insert("_id".to_string());

    if let Some(root_map) = body.as_object() {
        for idx_val in root_map.values() {
            let props = idx_val
                .pointer("/mappings/properties")
                .or_else(|| idx_val.pointer("/mappings/_doc/properties"))
                .and_then(|v| v.as_object());
            if let Some(p) = props {
                let mut idx_cols = Vec::new();
                flatten_es_properties("", p, &mut idx_cols);
                for col in idx_cols {
                    if seen.insert(col.name.clone()) {
                        cols.push(col);
                    }
                }
            }
        }
    }
    cols
}

fn insert_es_mapping_property(
    props: &mut Map<String, JsonValue>,
    parts: &[&str],
    leaf_def: JsonValue,
) {
    if parts.is_empty() {
        return;
    }
    if parts.len() == 1 {
        if let Some(existing) = props.get_mut(parts[0]).and_then(|v| v.as_object_mut()) {
            if existing.contains_key("properties") {
                if leaf_def
                    .get("type")
                    .and_then(|v| v.as_str())
                    .is_some_and(|t| t.eq_ignore_ascii_case("nested"))
                {
                    existing.insert("type".to_string(), JsonValue::String("nested".to_string()));
                }
                return;
            }
        }
        props.insert(parts[0].to_string(), leaf_def);
        return;
    }
    let entry = props
        .entry(parts[0].to_string())
        .or_insert_with(|| serde_json::json!({ "properties": {} }));
    if !entry.is_object() {
        *entry = serde_json::json!({ "properties": {} });
    }
    let obj = entry.as_object_mut().unwrap();
    // Elasticsearch only allows `properties` under `object` (implicit) or `nested` fields;
    // remove any conflicting scalar `type` (e.g. `text`/`keyword`) so index creation never fails.
    if obj
        .get("type")
        .and_then(|v| v.as_str())
        .is_some_and(|t| !t.eq_ignore_ascii_case("object") && !t.eq_ignore_ascii_case("nested"))
    {
        obj.remove("type");
    }
    let child_props = obj
        .entry("properties".to_string())
        .or_insert_with(|| JsonValue::Object(Map::new()));
    if !child_props.is_object() {
        *child_props = JsonValue::Object(Map::new());
    }
    insert_es_mapping_property(child_props.as_object_mut().unwrap(), &parts[1..], leaf_def);
}

/// Builds nested Elasticsearch `mappings.properties` from a `TableSchema`, expanding dotted
/// column names (e.g. `user.profile.city`) into nested `properties` objects and resolving
/// parent/child conflicts (preserving `"nested"` containers while stripping conflicting scalar types).
pub(crate) fn build_es_index_properties(
    source_schema: &TableSchema,
    opts: &CreateTableOptions,
) -> Map<String, JsonValue> {
    let mut parent_prefixes: HashSet<String> = HashSet::new();
    for col in &source_schema.columns {
        if col.name == "_id" {
            continue;
        }
        let parts: Vec<&str> = col.name.split('.').filter(|s| !s.is_empty()).collect();
        if parts.len() > 1 {
            let mut prefix = String::new();
            for seg in &parts[..parts.len() - 1] {
                if !prefix.is_empty() {
                    prefix.push('.');
                }
                prefix.push_str(seg);
                parent_prefixes.insert(prefix.clone());
            }
        }
    }

    let mut props = Map::new();
    for col in &source_schema.columns {
        if col.name == "_id" {
            continue;
        }
        let parts: Vec<&str> = col.name.split('.').filter(|s| !s.is_empty()).collect();
        if parts.is_empty() {
            continue;
        }
        let sql_type = opts
            .column_type_overrides
            .get(&col.name)
            .cloned()
            .unwrap_or_else(|| {
                map_column_type(
                    opts.source_engine,
                    EngineType::Elasticsearch,
                    col,
                    col.is_primary_key,
                    opts.timestamp_precision_override,
                )
                .sql_type
            });
        let norm_name = parts.join(".");
        if parent_prefixes.contains(&norm_name) && !sql_type.eq_ignore_ascii_case("nested") {
            continue;
        }
        insert_es_mapping_property(
            &mut props,
            &parts,
            serde_json::json!({ "type": sql_type }),
        );
    }
    props
}

impl ElasticsearchConnector {
    pub(crate) async fn introspect_schema_detailed(
        &self,
        resource: &ResourceId,
    ) -> std::result::Result<TableSchema, (Option<u16>, anyhow::Error)> {
        let index = self.index_name(resource);
        if let Err(e) = validate_es_index_name(&index, false) {
            return Err((None, e));
        }
        let body = self
            .get_json_with_retry(
                &self.url(&format!("{}/_mapping", urlencoding_seg(&index))),
                &format!("ES mapping introspection for '{}'", index),
            )
            .await?;
        let cols = extract_es_mapping_columns(&body);
        Ok(TableSchema {
            database: "_default".to_string(),
            table: index,
            columns: cols,
            primary_keys: vec!["_id".to_string()],
            unique_keys: Vec::new(),
            comment: None,
            table_model: Some("ELASTICSEARCH".to_string()),
        })
    }
}

#[async_trait]
impl CatalogClient for ElasticsearchConnector {
    async fn ping(&self) -> Result<()> {
        let (maj, min) = self.detect_version().await?;
        debug!("Connected to Elasticsearch {}.{} at {}", maj, min, self.base_url);
        Ok(())
    }

    async fn list_namespaces(&self) -> Result<Vec<String>> {
        Ok(vec!["_default".to_string()])
    }

    async fn list_resources(&self, _namespace: &str) -> Result<Vec<String>> {
        let resp = self
            .http
            .get(self.url("/_cat/indices?format=json&h=index"))
            .headers(self.base_headers("application/json"))
            .send()
            .await
            .context("ES _cat/indices request failed")?;
        let st = resp.status();
        let body: JsonValue = resp.json().await?;
        if !st.is_success() {
            return Err(anyhow!("ES _cat/indices failed (HTTP {}): {}", st, body));
        }
        let mut indices: Vec<String> = body
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|item| item.get("index").and_then(|v| v.as_str()))
            .filter(|name| !name.starts_with('.'))
            .map(String::from)
            .collect();
        indices.sort();
        indices.dedup();
        Ok(indices)
    }

    async fn introspect_schema(&self, resource: &ResourceId) -> Result<TableSchema> {
        self.introspect_schema_detailed(resource)
            .await
            .map_err(|(_, e)| e)
    }

    async fn ensure_resource(
        &self,
        resource: &ResourceId,
        source_schema: &TableSchema,
        opts: &CreateTableOptions,
    ) -> Result<()> {
        let index = self.index_name(resource);
        validate_es_index_name(&index, true)?;
        let head = self
            .http
            .head(self.url(&urlencoding_seg(&index)))
            .headers(self.base_headers("application/json"))
            .send()
            .await?;
        if head.status().is_success() {
            return Ok(());
        }
        let props = build_es_index_properties(source_schema, opts);
        let payload = serde_json::json!({
            "mappings": {
                "properties": props
            }
        });
        let put_resp = self
            .http
            .put(self.url(&urlencoding_seg(&index)))
            .headers(self.base_headers("application/json"))
            .json(&payload)
            .send()
            .await?;
        if !put_resp.status().is_success() {
            let st = put_resp.status();
            let txt = put_resp.text().await.unwrap_or_default();
            if !txt.contains("resource_already_exists_exception") {
                return Err(anyhow!(
                    "ES create index '{}' failed (HTTP {}): {}",
                    index,
                    st,
                    txt
                ));
            }
        }
        Ok(())
    }

    async fn count_rows(&self, resource: &ResourceId, filter: Option<&str>) -> Result<Option<i64>> {
        let index = self.index_name(resource);
        validate_es_index_name(&index, false)?;
        let query = Self::parse_filter_query(filter);
        let resp = self
            .http
            .post(self.url(&format!("{}/_count", urlencoding_seg(&index))))
            .headers(self.base_headers("application/json"))
            .json(&serde_json::json!({ "query": query }))
            .send()
            .await?;
        let st = resp.status();
        let body: JsonValue = resp.json().await?;
        if !st.is_success() {
            return Err(anyhow!("ES _count failed for '{}' (HTTP {}): {}", index, st, body));
        }
        ensure_es_shards_complete(&body, &format!("_count on '{}'", index))?;
        Ok(body.get("count").and_then(|v| v.as_i64()))
    }

    async fn cluster_fingerprint(&self) -> Result<Option<String>> {
        let resp = self
            .http
            .get(self.url("/"))
            .headers(self.base_headers("application/json"))
            .send()
            .await
            .with_context(|| format!("Elasticsearch GET / failed ({})", self.base_url))?;
        let status = resp.status();
        let body: JsonValue = resp
            .json()
            .await
            .with_context(|| format!("Elasticsearch GET / returned non-JSON (HTTP {})", status))?;
        if !status.is_success() {
            return Err(anyhow!(
                "Elasticsearch cluster_fingerprint failed (HTTP {}): {}",
                status,
                body
            ));
        }
        Ok(body
            .get("cluster_uuid")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|uuid| format!("es:{}", uuid)))
    }
}
