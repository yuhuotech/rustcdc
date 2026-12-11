use crate::client::{
    ensure_es_shards_complete, es_supports_pit_slice, urlencoding_seg, validate_es_index_name,
    ElasticsearchConnector, PitGuard, ScrollGuard,
};
use anyhow::{anyhow, Context, Result};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;
use std::collections::BTreeSet;
use tracing::{debug, warn};
use rustcdc_connector_api::{BatchCallback, BatchSource, CatalogClient, SplitPlan};
use rustcdc_protocol::{ResourceId, RowRecord};

#[derive(Debug, Clone, Serialize, Deserialize)]
struct EsSplitSpec {
    slice_id: u32,
    slice_max: u32,
    filter: Option<String>,
    /// Shared Point-In-Time snapshot opened once in `plan_splits` so all parallel slices
    /// read a consistent cluster-wide view even under concurrent writes.
    #[serde(default)]
    shared_pit_id: Option<String>,
}

impl ElasticsearchConnector {
    /// Reads one split via PIT. Returns `Ok(Some(total))` on completion, or `Ok(None)` ONLY when
    /// zero rows have been emitted AND the cluster explicitly reports `_pit` is unsupported (HTTP 400/404/405
    /// excluding `search_context_missing_exception`), signaling safe Scroll fallback.
    /// Any mid-stream PIT expiration (`total > 0` or `search_context_missing_exception`) returns `Err`
    /// so we NEVER re-scan from row 0 and duplicate already-written data.
    async fn read_via_pit(
        &self,
        index: &str,
        columns: &[String],
        spec: &EsSplitSpec,
        batch_size: usize,
        on_batch: &mut BatchCallback<'_>,
    ) -> Result<Option<u64>> {
        let owns_pit = spec.shared_pit_id.as_deref().is_none_or(str::is_empty);
        let mut pit_id = match spec.shared_pit_id.as_deref() {
            Some(existing) if !existing.is_empty() => existing.to_string(),
            _ => match self.open_pit_detailed(index, "5m").await {
                Ok(id) => id,
                Err((Some(400 | 404 | 405), e)) => {
                    warn!(
                        "ES _pit endpoint unavailable for '{}' ({}), falling back to Scroll before emitting any batch",
                        index, e
                    );
                    return Ok(None);
                }
                Err((_, e)) => return Err(e),
            },
        };
        let mut pit_guard = PitGuard::new(
            self.clone(),
            if owns_pit { Some(pit_id.clone()) } else { None },
        );

        let query = Self::parse_filter_query(spec.filter.as_deref());
        let mut search_after: Option<Vec<JsonValue>> = None;
        let mut total = 0u64;

        let read_result: Result<Option<u64>> = async {
            loop {
                let mut body = serde_json::json!({
                    "size": batch_size.clamp(1, 10_000),
                    "query": query,
                    "pit": { "id": pit_id, "keep_alive": "5m" },
                    "sort": [{ "_shard_doc": "asc" }],
                    "track_total_hits": false
                });
                if spec.slice_max > 1 {
                    body["slice"] = serde_json::json!({
                        "id": spec.slice_id,
                        "max": spec.slice_max
                    });
                }
                if let Some(ref sa) = search_after {
                    body["search_after"] = JsonValue::Array(sa.clone());
                }

                let resp = self
                    .http
                    .post(self.url("/_search"))
                    .headers(self.base_headers("application/json"))
                    .json(&body)
                    .send()
                    .await
                    .context("ES PIT _search request failed")?;
                let st = resp.status();
                let resp_json: JsonValue = resp.json().await?;
                if !st.is_success() {
                    let body_str = resp_json.to_string();
                    let is_expired_pit = body_str.contains("search_context_missing_exception")
                        || body_str.contains("pit")
                            && (body_str.contains("expired") || body_str.contains("No search context"));
                    if total == 0
                        && !is_expired_pit
                        && matches!(st.as_u16(), 400 | 404 | 405)
                    {
                        warn!(
                            "ES PIT _search rejected on first request for '{}' (HTTP {}, owns_pit={}), falling back to Scroll",
                            index, st, owns_pit
                        );
                        return Ok(None);
                    }
                    return Err(anyhow!(
                        "ES PIT _search failed (HTTP {}, emitted_rows={}): {}",
                        st,
                        total,
                        resp_json
                    ));
                }
                if let Some(new_pit) = resp_json.get("pit_id").and_then(|v| v.as_str()) {
                    pit_id = new_pit.to_string();
                    if owns_pit {
                        pit_guard.update(pit_id.clone());
                    }
                }
                ensure_es_shards_complete(&resp_json, &format!("PIT _search on '{}'", index))?;

                let hits = resp_json
                    .pointer("/hits/hits")
                    .and_then(|v| v.as_array())
                    .cloned()
                    .unwrap_or_default();
                if hits.is_empty() {
                    break;
                }
                if let Some(last_sort) = hits
                    .last()
                    .and_then(|h| h.get("sort"))
                    .and_then(|v| v.as_array())
                {
                    search_after = Some(last_sort.clone());
                } else {
                    break;
                }

                let rows: Vec<RowRecord> = hits
                    .iter()
                    .map(|h| Self::hit_to_row(h, columns))
                    .collect();
                total += rows.len() as u64;
                on_batch(rows).await?;

                if hits.len() < batch_size.clamp(1, 10_000) {
                    break;
                }
            }
            Ok(Some(total))
        }
        .await;

        // Release server-side PIT context if opened exclusively by this slice
        pit_guard.close().await;

        read_result
    }

    async fn read_via_scroll(
        &self,
        index: &str,
        columns: &[String],
        spec: &EsSplitSpec,
        batch_size: usize,
        on_batch: &mut BatchCallback<'_>,
    ) -> Result<u64> {
        let query = Self::parse_filter_query(spec.filter.as_deref());
        let mut init_body = serde_json::json!({
            "size": batch_size.clamp(1, 10_000),
            "query": query,
            "sort": ["_doc"]
        });
        if spec.slice_max > 1 {
            init_body["slice"] = serde_json::json!({
                "id": spec.slice_id,
                "max": spec.slice_max
            });
        }
        let resp = self
            .http
            .post(self.url(&format!("{}/_search?scroll=5m", urlencoding_seg(index))))
            .headers(self.base_headers("application/json"))
            .json(&init_body)
            .send()
            .await
            .context("ES scroll init _search failed")?;
        let st = resp.status();
        let mut resp_json: JsonValue = resp.json().await?;
        if !st.is_success() {
            return Err(anyhow!("ES scroll init failed (HTTP {}): {}", st, resp_json));
        }
        let scroll_id = resp_json
            .get("_scroll_id")
            .and_then(|v| v.as_str())
            .map(String::from);
        let mut scroll_guard = ScrollGuard::new(self.clone(), scroll_id);
        let mut total = 0u64;

        let res: Result<u64> = async {
            ensure_es_shards_complete(&resp_json, &format!("scroll init on '{}'", index))?;
            loop {
                let hits = resp_json
                    .pointer("/hits/hits")
                    .and_then(|v| v.as_array())
                    .cloned()
                    .unwrap_or_default();
                if hits.is_empty() {
                    break;
                }
                let rows: Vec<RowRecord> = hits
                    .iter()
                    .map(|h| Self::hit_to_row(h, columns))
                    .collect();
                total += rows.len() as u64;
                on_batch(rows).await?;

                let Some(sid) = scroll_guard.id().map(str::to_string) else {
                    break;
                };
                let next_resp = self
                    .http
                    .post(self.url("/_search/scroll"))
                    .headers(self.base_headers("application/json"))
                    .json(&serde_json::json!({ "scroll": "5m", "scroll_id": sid }))
                    .send()
                    .await
                    .context("ES scroll continuation failed")?;
                let next_st = next_resp.status();
                resp_json = next_resp.json().await?;
                if !next_st.is_success() {
                    return Err(anyhow!(
                        "ES scroll continuation failed (HTTP {}): {}",
                        next_st,
                        resp_json
                    ));
                }
                if let Some(new_sid) = resp_json.get("_scroll_id").and_then(|v| v.as_str()) {
                    scroll_guard.update(new_sid.to_string());
                }
                ensure_es_shards_complete(
                    &resp_json,
                    &format!("scroll continuation on '{}'", index),
                )?;
            }
            Ok(total)
        }
        .await;

        scroll_guard.close().await;
        res
    }
}

#[async_trait]
impl BatchSource for ElasticsearchConnector {
    async fn plan_splits(
        &self,
        resource: &ResourceId,
        _split_key: Option<&str>,
        filter: Option<&str>,
        concurrency: u32,
    ) -> Result<Vec<SplitPlan>> {
        let slice_max = concurrency.clamp(1, 32);
        let index = self.index_name(resource);
        validate_es_index_name(&index, false)?;
        let total_est = self
            .count_rows(resource, filter)
            .await
            .ok()
            .flatten()
            .map(|n| n.max(0) as u64);
        let per_slice = total_est.map(|t| (t / slice_max as u64).max(1));

        // Open ONE shared PIT for multi-slice offline reads so every parallel slice reads the
        // exact same consistent cluster snapshot even when source documents are being updated.
        // PIT + `_shard_doc` + `slice` requires Elasticsearch >= 7.12.
        let shared_pit_id = if slice_max > 1 {
            let (maj, min) = self.detect_version().await?;
            if es_supports_pit_slice(maj, min) {
                self.open_pit(&index, "10m").await.ok()
            } else {
                None
            }
        } else {
            None
        };
        let mut shared_pit_guard = PitGuard::new(self.clone(), shared_pit_id.clone());

        let mut splits = Vec::with_capacity(slice_max as usize);
        for slice_id in 0..slice_max {
            let spec = EsSplitSpec {
                slice_id,
                slice_max,
                filter: filter.map(String::from),
                shared_pit_id: shared_pit_id.clone(),
            };
            splits.push(SplitPlan {
                split_id: slice_id as u64,
                description: format!("es {} slice {}/{}", index, slice_id + 1, slice_max),
                spec: serde_json::to_value(spec)?,
                estimated_rows: per_slice,
            });
        }
        shared_pit_guard.disarm();
        Ok(splits)
    }

    async fn read_split(
        &self,
        resource: &ResourceId,
        columns: &[String],
        split: &SplitPlan,
        batch_size: usize,
        on_batch: &mut BatchCallback<'_>,
    ) -> Result<u64> {
        let index = self.index_name(resource);
        validate_es_index_name(&index, false)?;
        let spec: EsSplitSpec = serde_json::from_value(split.spec.clone())
            .context("invalid Elasticsearch split spec")?;
        if spec.shared_pit_id.as_deref().is_some_and(|s| !s.is_empty()) {
            if let Some(n) = self
                .read_via_pit(&index, columns, &spec, batch_size, on_batch)
                .await?
            {
                return Ok(n);
            }
            return self
                .read_via_scroll(&index, columns, &spec, batch_size, on_batch)
                .await;
        }
        let (maj, min) = self.detect_version().await?;
        let supports_pit = es_supports_pit_slice(maj, min);
        if supports_pit {
            if let Some(n) = self
                .read_via_pit(&index, columns, &spec, batch_size, on_batch)
                .await?
            {
                return Ok(n);
            }
        }
        self.read_via_scroll(&index, columns, &spec, batch_size, on_batch)
            .await
    }

    async fn finish_splits(&self, splits: &[SplitPlan]) -> Result<()> {
        let mut pit_ids: BTreeSet<String> = BTreeSet::new();
        for split in splits {
            if let Ok(spec) = serde_json::from_value::<EsSplitSpec>(split.spec.clone()) {
                if let Some(pid) = spec.shared_pit_id.filter(|s| !s.trim().is_empty()) {
                    pit_ids.insert(pid);
                }
            }
        }
        for pid in pit_ids {
            debug!("Closing shared ES PIT '{}'", pid);
            self.close_pit(&pid).await;
        }
        Ok(())
    }
}
