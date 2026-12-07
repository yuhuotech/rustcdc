use crate::client::{urlencoding_seg, ElasticsearchConnector};
use anyhow::{anyhow, Context, Result};
use async_trait::async_trait;
use serde_json::{Map, Value as JsonValue};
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
        let index = self.index_name(resource);
        let resp = self
            .http
            .get(self.url(&format!("{}/_mapping", urlencoding_seg(index))))
            .headers(self.base_headers("application/json"))
            .send()
            .await
            .with_context(|| format!("ES GET /{}/_mapping failed", index))?;
        let st = resp.status();
        let body: JsonValue = resp.json().await?;
        if !st.is_success() {
            return Err(anyhow!(
                "ES mapping introspection failed for '{}' (HTTP {}): {}",
                index,
                st,
                body
            ));
        }
        let mut id_col = ColumnSchema::from_raw_type("_id", "keyword");
        id_col.nullable = false;
        id_col.is_primary_key = true;
        id_col.pk_ordinal = Some(1);
        let mut cols = vec![id_col];

        if let Some(root_map) = body.as_object() {
            if let Some((_, idx_val)) = root_map.iter().next() {
                let props = idx_val
                    .pointer("/mappings/properties")
                    .or_else(|| idx_val.pointer("/mappings/_doc/properties"))
                    .and_then(|v| v.as_object());
                if let Some(p) = props {
                    flatten_es_properties("", p, &mut cols);
                }
            }
        }
        Ok(TableSchema {
            database: "_default".to_string(),
            table: index.to_string(),
            columns: cols,
            primary_keys: vec!["_id".to_string()],
            unique_keys: Vec::new(),
            comment: None,
            table_model: Some("ELASTICSEARCH".to_string()),
        })
    }

    async fn ensure_resource(
        &self,
        resource: &ResourceId,
        source_schema: &TableSchema,
        opts: &CreateTableOptions,
    ) -> Result<()> {
        let index = self.index_name(resource);
        let head = self
            .http
            .head(self.url(&urlencoding_seg(index)))
            .headers(self.base_headers("application/json"))
            .send()
            .await?;
        if head.status().is_success() {
            return Ok(());
        }
        let mut props = Map::new();
        for col in &source_schema.columns {
            if col.name == "_id" {
                continue;
            }
            let mapped = map_column_type(
                opts.source_engine,
                EngineType::Elasticsearch,
                col,
                col.is_primary_key,
                opts.timestamp_precision_override,
            );
            props.insert(col.name.clone(), serde_json::json!({ "type": mapped.sql_type }));
        }
        let payload = serde_json::json!({
            "mappings": {
                "properties": props
            }
        });
        let put_resp = self
            .http
            .put(self.url(&urlencoding_seg(index)))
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
        let query = Self::parse_filter_query(filter);
        let resp = self
            .http
            .post(self.url(&format!("{}/_count", urlencoding_seg(index))))
            .headers(self.base_headers("application/json"))
            .json(&serde_json::json!({ "query": query }))
            .send()
            .await?;
        let st = resp.status();
        let body: JsonValue = resp.json().await?;
        if !st.is_success() {
            return Err(anyhow!("ES _count failed for '{}' (HTTP {}): {}", index, st, body));
        }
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
