use crate::client::{
    parse_es_u64_config, urlencoding_seg, validate_es_index_name, ElasticsearchConnector,
};
use anyhow::{anyhow, Context, Result};
use async_trait::async_trait;
use serde_json::{Map, Value as JsonValue};
use std::collections::HashSet;
use std::time::Duration;
use tracing::warn;
use rustcdc_connector_api::{BatchSink, SinkWriteOutcome};
use rustcdc_protocol::{DmlOp, ResourceId, RowRecord, WriteMode};
use rustcdc_schema::TableSchema;

pub(crate) fn is_es_retryable_status(status: u16, is_update: bool) -> bool {
    status == 429 || status == 408 || status >= 500 || (is_update && status == 409)
}

/// Returns true for ES `_bulk` item errors that indicate cluster/auth/index infrastructure faults
/// and MUST fail the batch loudly even when `isolate_dirty = true` (never silently dropped as dirty rows).
pub fn is_es_fatal_bulk_item_error(status: u16, err_val: Option<&JsonValue>) -> bool {
    if matches!(status, 401 | 403) {
        return true;
    }
    let err_type = err_val
        .and_then(|e| e.get("type"))
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_ascii_lowercase();
    if matches!(
        err_type.as_str(),
        "cluster_block_exception"
            | "security_exception"
            | "authorization_exception"
            | "index_closed_exception"
            | "index_not_found_exception"
    ) {
        return true;
    }
    if let Some(raw) = err_val.map(|v| v.to_string().to_ascii_lowercase()) {
        if raw.contains("cluster_block_exception")
            || raw.contains("security_exception")
            || raw.contains("index_closed_exception")
            || raw.contains("index_not_found_exception")
        {
            return true;
        }
    }
    false
}

pub(crate) fn validate_es_delete_by_query_response(index: &str, body: &JsonValue) -> Result<()> {
    if body.get("timed_out").and_then(|v| v.as_bool()) == Some(true) {
        return Err(anyhow!(
            "ES truncate (_delete_by_query) timed out on '{}': {}",
            index,
            body
        ));
    }
    if let Some(failures) = body.get("failures").and_then(|v| v.as_array()) {
        if !failures.is_empty() {
            return Err(anyhow!(
                "ES truncate (_delete_by_query) reported {} failure(s) on '{}': {}",
                failures.len(),
                index,
                body
            ));
        }
    }
    Ok(())
}

pub(crate) struct BulkPendingItem {
    pub(crate) event_idx: usize,
    pub(crate) doc_id: Option<String>,
    pub(crate) ndjson_chunk: String,
}

const DEFAULT_BULK_MAX_BYTES: usize = 5 * 1024 * 1024;

/// Builds a collision-free ES `_id` from primary key columns.
/// Single-column primary keys are kept verbatim; composite keys escape `%` and `_` before joining with `_`.
pub(crate) fn build_es_doc_id(id_cols: &[String], row: &RowRecord) -> Option<String> {
    let parts: Vec<String> = id_cols
        .iter()
        .filter_map(|c| row.get_path(c).and_then(|v| v.to_display_string()))
        .collect();
    if parts.len() != id_cols.len() || parts.is_empty() {
        return None;
    }
    if parts.len() == 1 {
        let s = parts.into_iter().next()?;
        if s.is_empty() {
            return None;
        }
        return Some(s);
    }
    let escaped: Vec<String> = parts
        .iter()
        .map(|p| p.replace('%', "%25").replace('_', "%5F"))
        .collect();
    Some(escaped.join("_"))
}

/// Splits `_bulk` items whenever a duplicate `_id` occurs (strict causal ordering under 429 retries)
/// OR whenever adding an item would exceed `max_bytes` (avoiding HTTP 413 on managed Elasticsearch).
pub(crate) fn split_bulk_items(
    items: Vec<BulkPendingItem>,
    max_bytes: usize,
) -> Vec<Vec<BulkPendingItem>> {
    let max_bytes = max_bytes.max(1);
    let mut batches: Vec<Vec<BulkPendingItem>> = Vec::new();
    let mut cur: Vec<BulkPendingItem> = Vec::new();
    let mut cur_bytes: usize = 0;
    let mut seen: HashSet<String> = HashSet::new();
    for item in items {
        let item_len = item.ndjson_chunk.len();
        let dup_id = item.doc_id.as_ref().is_some_and(|id| seen.contains(id));
        let exceeds_bytes = !cur.is_empty() && cur_bytes.saturating_add(item_len) > max_bytes;
        if !cur.is_empty() && (dup_id || exceeds_bytes) {
            batches.push(std::mem::take(&mut cur));
            cur_bytes = 0;
            seen.clear();
        }
        if let Some(ref id) = item.doc_id {
            seen.insert(id.clone());
        }
        cur_bytes = cur_bytes.saturating_add(item_len);
        cur.push(item);
    }
    if !cur.is_empty() {
        batches.push(cur);
    }
    batches
}

#[cfg(test)]
pub(crate) fn split_bulk_items_by_unique_id(items: Vec<BulkPendingItem>) -> Vec<Vec<BulkPendingItem>> {
    split_bulk_items(items, usize::MAX)
}

fn merge_json_objects(target: &mut Map<String, JsonValue>, src: Map<String, JsonValue>) {
    for (k, v) in src {
        match (target.get_mut(&k), v) {
            (Some(JsonValue::Object(existing_sub)), JsonValue::Object(src_sub)) => {
                merge_json_objects(existing_sub, src_sub);
            }
            (Some(JsonValue::Object(_)), JsonValue::Null) => {
                // Keep populated nested object rather than wiping it with a trailing parent Null
            }
            (_, other) => {
                target.insert(k, other);
            }
        }
    }
}

fn insert_or_merge_json_leaf(target: &mut Map<String, JsonValue>, key: &str, val: JsonValue) {
    match (target.get_mut(key), val) {
        (Some(JsonValue::Object(existing)), JsonValue::Object(src)) => {
            merge_json_objects(existing, src);
        }
        (Some(JsonValue::Object(_)), JsonValue::Null) => {
            // Preserve previously populated child sub-object keys
        }
        (_, other) => {
            target.insert(key.to_string(), other);
        }
    }
}

/// Inserts a JSON value into a nested JSON object tree when `path` contains dots (e.g. `user.name`).
/// - Skips inserting `JsonValue::Null` for dotted child paths whose parent is absent or non-object
///   (so `"user": null` is never corrupted into `"user": { "age": null }`).
/// - Merges `JsonValue::Object` values into any existing sub-object instead of clobbering it.
pub fn insert_nested_json_path(obj: &mut Map<String, JsonValue>, path: &str, val: JsonValue) {
    if !path.contains('.') {
        insert_or_merge_json_leaf(obj, path, val);
        return;
    }
    let parts: Vec<&str> = path.split('.').filter(|s| !s.is_empty()).collect();
    if parts.len() <= 1 {
        insert_or_merge_json_leaf(obj, path, val);
        return;
    }
    if val.is_null() {
        let mut cur_ro: &Map<String, JsonValue> = obj;
        for seg in &parts[..parts.len() - 1] {
            match cur_ro.get(*seg) {
                Some(JsonValue::Object(sub)) => cur_ro = sub,
                _ => return,
            }
        }
    }
    let mut cur = obj;
    for seg in &parts[..parts.len() - 1] {
        let entry = cur
            .entry((*seg).to_string())
            .or_insert_with(|| JsonValue::Object(Map::new()));
        if !entry.is_object() {
            *entry = JsonValue::Object(Map::new());
        }
        if let Some(sub) = entry.as_object_mut() {
            cur = sub;
        } else {
            return;
        }
    }
    insert_or_merge_json_leaf(cur, parts[parts.len() - 1], val);
}

#[async_trait]
impl BatchSink for ElasticsearchConnector {
    async fn prepare_target(
        &self,
        resource: &ResourceId,
        truncate_before_write: bool,
        pre_sql: Option<&str>,
    ) -> Result<()> {
        if pre_sql.map(str::trim).is_some_and(|s| !s.is_empty()) {
            return Err(anyhow!(
                "FATAL_POLICY_ERROR: Elasticsearch 目标连接器不支持前置 SQL (pre_sql, resource={})",
                resource
            ));
        }
        if truncate_before_write {
            let index = self.index_name(resource);
            validate_es_index_name(&index, true)?;
            let resp = self
                .http
                .post(self.url(&format!(
                    "{}/_delete_by_query?conflicts=proceed&refresh=true",
                    urlencoding_seg(&index)
                )))
                .headers(self.base_headers("application/json"))
                .json(&serde_json::json!({ "query": { "match_all": {} } }))
                .send()
                .await?;
            let st = resp.status();
            if st.as_u16() == 404 {
                return Ok(());
            }
            if !st.is_success() {
                let txt = resp.text().await.unwrap_or_default();
                return Err(anyhow!(
                    "ES truncate (_delete_by_query) failed on '{}' (HTTP {}): {}",
                    index,
                    st,
                    txt
                ));
            }
            let body: JsonValue = resp.json().await.with_context(|| {
                format!("ES truncate (_delete_by_query) returned invalid JSON on '{}'", index)
            })?;
            validate_es_delete_by_query_response(&index, &body)?;
        }
        Ok(())
    }

    async fn write_batch(
        &self,
        resource: &ResourceId,
        events: &[(DmlOp, RowRecord)],
        mode: WriteMode,
        target_schema: Option<&TableSchema>,
        isolate_dirty: bool,
    ) -> Result<SinkWriteOutcome> {
        if events.is_empty() {
            return Ok(SinkWriteOutcome::default());
        }
        let index = self.index_name(resource);
        validate_es_index_name(&index, true)?;
        let configured_id_field = self
            .ds
            .extra_config
            .get("id_field")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(String::from);

        let id_cols: Vec<String> = if let Some(f) = configured_id_field {
            vec![f]
        } else if let Some(ts) = target_schema {
            if !ts.primary_keys.is_empty() {
                ts.primary_keys.clone()
            } else {
                vec!["_id".to_string()]
            }
        } else {
            vec!["_id".to_string()]
        };

        let mut dirty_rows: Vec<(RowRecord, String)> = Vec::new();
        let mut to_send: Vec<BulkPendingItem> = Vec::with_capacity(events.len());

        for (orig_idx, (op, row)) in events.iter().enumerate() {
            let doc_id: Option<String> = if mode == WriteMode::Append && *op != DmlOp::Delete {
                None
            } else {
                build_es_doc_id(&id_cols, row)
            };

            if *op == DmlOp::Delete {
                if mode == WriteMode::Append {
                    continue;
                }
                let Some(id) = doc_id else {
                    let msg = format!(
                        "ES _bulk DELETE missing document id columns {:?} on '{}'",
                        id_cols, index
                    );
                    if !isolate_dirty {
                        return Err(anyhow!(msg));
                    }
                    dirty_rows.push((row.clone(), msg));
                    continue;
                };
                let meta = serde_json::json!({ "delete": { "_index": index, "_id": id } });
                let mut chunk = serde_json::to_string(&meta)?;
                chunk.push('\n');
                to_send.push(BulkPendingItem {
                    event_idx: orig_idx,
                    doc_id: Some(id),
                    ndjson_chunk: chunk,
                });
                continue;
            }

            let partial_update = self
                .ds
                .extra_config
                .get("partial_update")
                .and_then(|v| v.as_bool())
                .unwrap_or(false);

            let mut doc = Map::with_capacity(row.columns.len());
            for (c, v) in row.columns.iter().zip(row.values.iter()) {
                if c == "_id" || c == "_index" {
                    continue;
                }
                insert_nested_json_path(&mut doc, c, v.to_json_value());
            }

            if partial_update && *op == DmlOp::Update {
                if let Some(id) = doc_id.as_ref() {
                    let meta = serde_json::json!({ "update": { "_index": index, "_id": id } });
                    let mut chunk = serde_json::to_string(&meta)?;
                    chunk.push('\n');
                    let body = serde_json::json!({
                        "doc": JsonValue::Object(doc),
                        "doc_as_upsert": true
                    });
                    chunk.push_str(&serde_json::to_string(&body)?);
                    chunk.push('\n');
                    to_send.push(BulkPendingItem {
                        event_idx: orig_idx,
                        doc_id,
                        ndjson_chunk: chunk,
                    });
                    continue;
                }
            }

            let meta = match &doc_id {
                Some(id) => serde_json::json!({ "index": { "_index": index, "_id": id } }),
                None => serde_json::json!({ "index": { "_index": index } }),
            };
            let mut chunk = serde_json::to_string(&meta)?;
            chunk.push('\n');
            chunk.push_str(&serde_json::to_string(&JsonValue::Object(doc))?);
            chunk.push('\n');
            to_send.push(BulkPendingItem {
                event_idx: orig_idx,
                doc_id,
                ndjson_chunk: chunk,
            });
        }

        if to_send.is_empty() {
            return Ok(SinkWriteOutcome {
                written_rows: 0,
                bytes_written: 0,
                filtered_rows: 0,
                dirty_rows,
                extra_error_url: None,
            });
        }

        let refresh = self
            .ds
            .extra_config
            .get("refresh")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let bulk_path = match refresh {
            Some(r) => format!("/_bulk?refresh={}", urlencoding_seg(r)),
            None => "/_bulk".to_string(),
        };
        let max_retries = self
            .ds
            .extra_config
            .get("bulk_max_retries")
            .and_then(|v| v.as_u64())
            .unwrap_or(5)
            .clamp(0, 10) as u32;
        let retry_base_ms = self
            .ds
            .extra_config
            .get("bulk_retry_base_ms")
            .and_then(|v| v.as_u64())
            .unwrap_or(100)
            .clamp(1, 5_000);

        let bulk_max_bytes = parse_es_u64_config(&self.ds.extra_config, "bulk_max_bytes")
            .map(|n| (n as usize).clamp(1024, 100 * 1024 * 1024))
            .unwrap_or(DEFAULT_BULK_MAX_BYTES);

        let mut written = 0u64;
        let mut bytes_written = 0u64;

        for mut sub_batch in split_bulk_items(to_send, bulk_max_bytes) {
            let mut attempt = 0u32;
            loop {
                let total_len: usize = sub_batch.iter().map(|it| it.ndjson_chunk.len()).sum();
                let mut payload = String::with_capacity(total_len);
                for it in &sub_batch {
                    payload.push_str(&it.ndjson_chunk);
                }

                let all_have_doc_id = sub_batch.iter().all(|it| it.doc_id.is_some());
                let resp = match self
                    .http
                    .post(self.url(&bulk_path))
                    .headers(self.base_headers("application/x-ndjson"))
                    .body(payload)
                    .send()
                    .await
                {
                    Ok(r) => r,
                    Err(e) => {
                        let transient = e.is_connect() || e.is_timeout() || e.is_request();
                        let safe_to_retry = e.is_connect() || all_have_doc_id;
                        if transient && safe_to_retry && attempt < max_retries {
                            let delay = retry_base_ms.saturating_mul(1u64 << attempt.min(5));
                            warn!(
                                "ES _bulk transport error on '{}' (attempt {}/{}): {}; retrying in {}ms",
                                index,
                                attempt + 1,
                                max_retries,
                                e,
                                delay
                            );
                            tokio::time::sleep(Duration::from_millis(delay)).await;
                            attempt += 1;
                            continue;
                        }
                        return Err(anyhow::Error::from(e))
                            .with_context(|| format!("ES _bulk request failed on '{}'", index));
                    }
                };
                let st = resp.status();
                let body_text = match resp.text().await {
                    Ok(t) => t,
                    Err(e) => {
                        if all_have_doc_id && attempt < max_retries {
                            let delay = retry_base_ms.saturating_mul(1u64 << attempt.min(5));
                            warn!(
                                "ES _bulk response read error on '{}' (attempt {}/{}): {}; retrying in {}ms",
                                index,
                                attempt + 1,
                                max_retries,
                                e,
                                delay
                            );
                            tokio::time::sleep(Duration::from_millis(delay)).await;
                            attempt += 1;
                            continue;
                        }
                        return Err(anyhow::Error::from(e))
                            .with_context(|| format!("ES _bulk response read failed on '{}'", index));
                    }
                };

                if !st.is_success() {
                    if is_es_retryable_status(st.as_u16(), false) && attempt < max_retries {
                        let delay = retry_base_ms.saturating_mul(1u64 << attempt.min(5));
                        warn!(
                            "ES _bulk HTTP {} on '{}' (attempt {}/{}); retrying in {}ms",
                            st,
                            index,
                            attempt + 1,
                            max_retries,
                            delay
                        );
                        tokio::time::sleep(Duration::from_millis(delay)).await;
                        attempt += 1;
                        continue;
                    }
                    return Err(anyhow!(
                        "ES _bulk failed on '{}' after {} attempt(s) (HTTP {}): {}",
                        index,
                        attempt + 1,
                        st,
                        body_text
                    ));
                }

                let resp_json: JsonValue = serde_json::from_str(&body_text).with_context(|| {
                    format!("ES _bulk returned invalid JSON on '{}': {}", index, body_text)
                })?;
                let has_errors = resp_json
                    .get("errors")
                    .and_then(|v| v.as_bool())
                    .unwrap_or(false);

                let Some(items) = resp_json.get("items").and_then(|v| v.as_array()) else {
                    if has_errors {
                        return Err(anyhow!(
                            "ES _bulk reported errors=true without items array on '{}': {}",
                            index,
                            resp_json
                        ));
                    }
                    written += sub_batch.len() as u64;
                    bytes_written += total_len as u64;
                    break;
                };

                let mut retry_items: Vec<BulkPendingItem> = Vec::new();
                let mut last_retryable_reason = String::new();
                let sent_items = std::mem::take(&mut sub_batch);

                for (item_idx, pending_item) in sent_items.into_iter().enumerate() {
                    let Some(item) = items.get(item_idx) else {
                        return Err(anyhow!(
                            "ES _bulk response items length {} shorter than sent batch {}",
                            items.len(),
                            item_idx + 1
                        ));
                    };
                    let (action_name, action_obj) = item
                        .get("index")
                        .map(|v| ("index", v))
                        .or_else(|| item.get("delete").map(|v| ("delete", v)))
                        .or_else(|| item.get("create").map(|v| ("create", v)))
                        .or_else(|| item.get("update").map(|v| ("update", v)))
                        .ok_or_else(|| {
                            anyhow!(
                                "ES _bulk response item {} missing action object on '{}': {}",
                                item_idx,
                                index,
                                item
                            )
                        })?;
                    let item_status = action_obj
                        .get("status")
                        .and_then(|v| v.as_u64())
                        .and_then(|s| u16::try_from(s).ok())
                        .ok_or_else(|| {
                            anyhow!(
                                "ES _bulk response item {} ({}) missing numeric status on '{}': {}",
                                item_idx,
                                action_name,
                                index,
                                item
                            )
                        })?;
                    let err_val = action_obj.get("error");

                    let is_idempotent_delete_not_found =
                        action_name == "delete" && item_status == 404 && err_val.is_none();

                    if is_idempotent_delete_not_found {
                        written += 1;
                        bytes_written += pending_item.ndjson_chunk.len() as u64;
                    } else if is_es_retryable_status(item_status, action_name == "update") {
                        last_retryable_reason = err_val
                            .map(|e| e.to_string())
                            .unwrap_or_else(|| format!("HTTP status {}", item_status));
                        retry_items.push(pending_item);
                    } else if err_val.is_some() || item_status >= 400 {
                        let msg = err_val
                            .map(|e| e.to_string())
                            .unwrap_or_else(|| format!("HTTP status {}", item_status));
                        if is_es_fatal_bulk_item_error(item_status, err_val) {
                            return Err(anyhow!(
                                "FATAL_POLICY_ERROR: ES _bulk infrastructure/security error on '{}' (status={}): {}",
                                index,
                                item_status,
                                msg
                            ));
                        }
                        if !isolate_dirty {
                            return Err(anyhow!(
                                "ES _bulk item {} (event #{}) failed on '{}' (status={}): {}",
                                item_idx,
                                pending_item.event_idx,
                                index,
                                item_status,
                                msg
                            ));
                        }
                        if let Some((_, row)) = events.get(pending_item.event_idx) {
                            dirty_rows.push((row.clone(), msg));
                        }
                    } else {
                        written += 1;
                        bytes_written += pending_item.ndjson_chunk.len() as u64;
                    }
                }

                if retry_items.is_empty() {
                    break;
                }
                if attempt >= max_retries {
                    return Err(anyhow!(
                        "ES _bulk {} item(s) remained throttled/5xx on '{}' after {} retries (last error: {})",
                        retry_items.len(),
                        index,
                        attempt,
                        last_retryable_reason
                    ));
                }
                let delay = retry_base_ms.saturating_mul(1u64 << attempt.min(5));
                warn!(
                    "ES _bulk retrying {} throttled/5xx item(s) on '{}' (attempt {}/{}) in {}ms",
                    retry_items.len(),
                    index,
                    attempt + 1,
                    max_retries,
                    delay
                );
                tokio::time::sleep(Duration::from_millis(delay)).await;
                sub_batch = retry_items;
                attempt += 1;
            }
        }

        Ok(SinkWriteOutcome {
            written_rows: written,
            bytes_written,
            filtered_rows: 0,
            dirty_rows,
            extra_error_url: None,
        })
    }
}
