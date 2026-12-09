use anyhow::{anyhow, Result};
use async_trait::async_trait;
use futures::StreamExt;
use mongodb::bson::{doc, Bson, Document};
use serde::{Deserialize, Serialize};
use tracing::{debug, info, warn};
use rustcdc_connector_api::{BatchCallback, BatchSource, CatalogClient, SplitPlan};
use rustcdc_protocol::ResourceId;

use crate::bson_conv::{doc_to_row, parse_filter_doc};
use crate::client::MongoDbConnector;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct MongoSplitSpec {
    pub(crate) filter_json: Option<String>,
    #[serde(default)]
    pub(crate) split_field: Option<String>,
    #[serde(default)]
    pub(crate) lower_bound_ejson: Option<serde_json::Value>,
    #[serde(default)]
    pub(crate) upper_bound_ejson: Option<serde_json::Value>,
}

/// Pure testable builder constructing `split_points.len() + 1` disjoint, gapless half-open
/// MongoDB range splits `(-inf, p0), [p0, p1), ..., [p_{k-1}, +inf)` using Extended JSON bounds.
pub(crate) fn build_mongo_range_splits(
    resource: &ResourceId,
    filter_json: Option<&str>,
    split_field: &str,
    mut split_points: Vec<Bson>,
    est_total: Option<u64>,
) -> Result<Vec<SplitPlan>> {
    // Deduplicate adjacent equal split points while preserving order
    split_points.dedup();
    if split_points.is_empty() {
        return Ok(vec![SplitPlan {
            split_id: 0,
            description: format!("mongodb {} full scan", resource),
            spec: serde_json::to_value(MongoSplitSpec {
                filter_json: filter_json.map(String::from),
                split_field: None,
                lower_bound_ejson: None,
                upper_bound_ejson: None,
            })?,
            estimated_rows: est_total,
        }]);
    }

    let n_splits = split_points.len() + 1;
    let est_per_split = est_total.map(|t| (t / n_splits as u64).max(1));
    let mut splits = Vec::with_capacity(n_splits);
    for i in 0..n_splits {
        let lower = if i == 0 {
            None
        } else {
            Some(serde_json::to_value(&split_points[i - 1])?)
        };
        let upper = if i == split_points.len() {
            None
        } else {
            Some(serde_json::to_value(&split_points[i])?)
        };
        splits.push(SplitPlan {
            split_id: i as u64,
            description: format!(
                "mongodb {} {} range split {}/{}",
                resource,
                split_field,
                i + 1,
                n_splits
            ),
            spec: serde_json::to_value(MongoSplitSpec {
                filter_json: filter_json.map(String::from),
                split_field: Some(split_field.to_string()),
                lower_bound_ejson: lower,
                upper_bound_ejson: upper,
            })?,
            estimated_rows: est_per_split,
        });
    }
    Ok(splits)
}

/// Builds the combined MongoDB `find` filter document merging optional user `filter_json`
/// with a split's half-open `[lower, upper)` bound on `split_field` without clobbering user keys.
pub(crate) fn build_mongo_split_filter(spec: &MongoSplitSpec) -> Result<Document> {
    let base_filter = parse_filter_doc(spec.filter_json.as_deref())?;
    let Some(field) = spec.split_field.as_deref().filter(|s| !s.is_empty()) else {
        return Ok(base_filter);
    };
    let mut range_doc = Document::new();
    if let Some(ref lo_val) = spec.lower_bound_ejson {
        let lo_bson: Bson = serde_json::from_value(lo_val.clone())
            .map_err(|e| anyhow!("invalid MongoDB split lower_bound_ejson: {}", e))?;
        range_doc.insert("$gte", lo_bson);
    }
    if let Some(ref hi_val) = spec.upper_bound_ejson {
        let hi_bson: Bson = serde_json::from_value(hi_val.clone())
            .map_err(|e| anyhow!("invalid MongoDB split upper_bound_ejson: {}", e))?;
        range_doc.insert("$lt", hi_bson);
    }
    if range_doc.is_empty() {
        return Ok(base_filter);
    }
    let mut bound_filter = Document::new();
    bound_filter.insert(field, Bson::Document(range_doc));
    if base_filter.is_empty() {
        Ok(bound_filter)
    } else {
        Ok(doc! { "$and": [base_filter, bound_filter] })
    }
}

/// Picks `target_points` evenly spaced quantile split points from a sorted sample vector.
pub(crate) fn pick_evenly_spaced_points(sorted_vals: &[Bson], target_points: usize) -> Vec<Bson> {
    if sorted_vals.is_empty() || target_points == 0 {
        return Vec::new();
    }
    let n = sorted_vals.len();
    let step = (n as f64) / ((target_points + 1) as f64);
    let mut out = Vec::with_capacity(target_points);
    for k in 1..=target_points {
        let idx = ((k as f64) * step).floor() as usize;
        if let Some(v) = sorted_vals.get(idx.min(n - 1)) {
            if out.last() != Some(v) {
                out.push(v.clone());
            }
        }
    }
    out
}

#[async_trait]
impl BatchSource for MongoDbConnector {
    async fn plan_splits(
        &self,
        resource: &ResourceId,
        split_key: Option<&str>,
        filter: Option<&str>,
        concurrency: u32,
    ) -> Result<Vec<SplitPlan>> {
        let est = self
            .count_rows(resource, filter)
            .await
            .ok()
            .flatten()
            .map(|n| n.max(0) as u64);

        let parts = concurrency.clamp(1, 256);
        if parts <= 1 || est.is_some_and(|n| n < 100) {
            return build_mongo_range_splits(resource, filter, "_id", Vec::new(), est);
        }

        let client = self.get_client().await?;
        let db_name = self.resolve_db(resource);
        let db = client.database(&db_name);
        let split_field = split_key
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("_id");
        let target_points = (parts - 1) as usize;

        // Strategy 1: Try MongoDB `splitVector` (O(1) B-tree index boundaries, DataX CollectionSplitUtil)
        let mut split_points: Vec<Bson> = Vec::new();
        let ns = format!("{}.{}", db_name, resource.name);
        let mut key_pat = Document::new();
        key_pat.insert(split_field, 1i32);
        let coll_stats_size = tokio::time::timeout(
            self.timeout,
            db.run_command(doc! { "collStats": &resource.name }),
        )
        .await
        .ok()
        .and_then(|r| r.ok())
        .and_then(|d| {
            d.get_i64("size")
                .ok()
                .or_else(|| d.get_i32("size").ok().map(|v| v as i64))
                .or_else(|| d.get_f64("size").ok().map(|v| v as i64))
        })
        .unwrap_or(0);
        let max_chunk_mb = if coll_stats_size > 0 {
            ((coll_stats_size / (parts as i64)) / (1024 * 1024)).clamp(1, 1024) as i32
        } else {
            16
        };
        let sv_cmd = doc! {
            "splitVector": ns,
            "keyPattern": key_pat,
            "maxChunkSize": max_chunk_mb,
        };
        match tokio::time::timeout(self.timeout, db.run_command(sv_cmd)).await {
            Ok(Ok(reply)) => {
                if let Ok(keys_arr) = reply.get_array("splitKeys") {
                    let all_keys: Vec<Bson> = keys_arr
                        .iter()
                        .filter_map(|item| item.as_document()?.get(split_field).cloned())
                        .collect();
                    if all_keys.len() > target_points {
                        split_points = pick_evenly_spaced_points(&all_keys, target_points);
                    } else {
                        split_points = all_keys;
                    }
                    debug!(
                        "MongoDB splitVector produced {} split points for {}.{}",
                        split_points.len(),
                        db_name,
                        resource.name
                    );
                }
            }
            Ok(Err(e)) => {
                debug!(
                    "MongoDB splitVector unavailable on {}.{} ({}); falling back to $sample",
                    db_name, resource.name, e
                );
            }
            Err(_) => {
                warn!(
                    "MongoDB splitVector timed out on {}.{}; falling back to $sample",
                    db_name, resource.name
                );
            }
        }

        // Strategy 2: Automatic fallback to `$sample` quantile sampling for non-admin users
        // (mirrors DataX CollectionSplitUtil.java OVER_SAMPLING_MULTIPLE fallback).
        if split_points.is_empty() {
            let sample_size = (target_points.saturating_mul(32)).clamp(64, 4096) as i64;
            let base_match = parse_filter_doc(filter)?;
            let mut pipeline = Vec::new();
            if !base_match.is_empty() {
                pipeline.push(doc! { "$match": base_match });
            }
            let mut proj = Document::new();
            proj.insert(split_field, 1i32);
            let mut sort_doc = Document::new();
            sort_doc.insert(split_field, 1i32);
            pipeline.push(doc! { "$sample": { "size": sample_size } });
            pipeline.push(doc! { "$project": proj });
            pipeline.push(doc! { "$sort": sort_doc });

            let coll = db.collection::<Document>(&resource.name);
            if let Ok(Ok(mut cur)) =
                tokio::time::timeout(self.timeout, coll.aggregate(pipeline)).await
            {
                let mut sampled = Vec::new();
                while let Ok(Some(Ok(d))) =
                    tokio::time::timeout(self.timeout, cur.next()).await
                {
                    if let Some(v) = d.get(split_field) {
                        if !matches!(v, Bson::Null | Bson::Undefined) {
                            sampled.push(v.clone());
                        }
                    }
                }
                split_points = pick_evenly_spaced_points(&sampled, target_points);
            }
        }

        let splits = build_mongo_range_splits(resource, filter, split_field, split_points, est)?;
        info!(
            "Planned {} parallel MongoDB splits on {}.{} (split_field={}, requested={})",
            splits.len(),
            db_name,
            resource.name,
            split_field,
            parts
        );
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
        let client = self.get_client().await?;
        let db_name = self.resolve_db(resource);
        let spec: MongoSplitSpec = serde_json::from_value(split.spec.clone())?;
        let filter_doc = build_mongo_split_filter(&spec)?;
        let coll = client.database(&db_name).collection::<Document>(&resource.name);
        let mut cursor = tokio::time::timeout(self.timeout, coll.find(filter_doc))
            .await
            .map_err(|_| anyhow!("MongoDB read_split find timed out on {}", resource))??;

        let mut buf = Vec::with_capacity(batch_size.clamp(1, 10_000));
        let mut total = 0u64;
        while let Some(doc_res) = tokio::time::timeout(self.timeout, cursor.next())
            .await
            .map_err(|_| anyhow!("MongoDB read_split cursor next timed out on {}", resource))?
        {
            let doc = doc_res?;
            buf.push(doc_to_row(&doc, columns));
            total += 1;
            if buf.len() >= batch_size.max(1) {
                let b = std::mem::take(&mut buf);
                on_batch(b).await?;
            }
        }
        if !buf.is_empty() {
            on_batch(buf).await?;
        }
        Ok(total)
    }
}
