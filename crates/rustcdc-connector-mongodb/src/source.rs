use anyhow::{anyhow, Result};
use async_trait::async_trait;
use futures::StreamExt;
use mongodb::bson::{doc, Bson, Document};
use mongodb::options::Hint;
use serde::{Deserialize, Serialize};
use tracing::{debug, info, warn};
use rustcdc_connector_api::{BatchCallback, BatchSource, CatalogClient, SplitPlan};
use rustcdc_protocol::ResourceId;

use crate::bson_conv::{doc_to_row, get_bson_path, parse_filter_doc};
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
    #[serde(default)]
    pub(crate) use_index_bounds: bool,
}

#[derive(Debug, Clone)]
pub(crate) struct MongoSplitQuery {
    pub(crate) filter: Document,
    pub(crate) hint: Option<Document>,
    pub(crate) min: Option<Document>,
    pub(crate) max: Option<Document>,
}

pub(crate) fn index_matches_single_asc_key(keys: &Document, split_field: &str) -> bool {
    if keys.len() != 1 {
        return false;
    }
    matches!(
        keys.get(split_field),
        Some(Bson::Int32(1)) | Some(Bson::Int64(1))
    ) || matches!(keys.get(split_field), Some(Bson::Double(v)) if (*v - 1.0).abs() < f64::EPSILON)
}

/// Pure testable builder constructing `split_points.len() + 1` disjoint, gapless half-open
/// MongoDB range splits `(-inf, p0), [p0, p1), ..., [p_{k-1}, +inf)` using Extended JSON bounds.
pub(crate) fn build_mongo_range_splits(
    resource: &ResourceId,
    filter_json: Option<&str>,
    split_field: &str,
    mut split_points: Vec<Bson>,
    est_total: Option<u64>,
    use_index_bounds: bool,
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
                use_index_bounds: false,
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
                use_index_bounds,
            })?,
            estimated_rows: est_per_split,
        });
    }
    Ok(splits)
}

/// Builds the MongoDB `find` filter + optional index bounds (`hint`/`min`/`max`) for one split.
/// - When `spec.use_index_bounds` is true (indexed `_id` or `splitVector` key), uses cursor
///   `.hint({ field: 1 })` + `.min` / `.max` in total BSON index order (no BSON type bracketing).
/// - Otherwise (unindexed `$sample` splits), builds `$expr` with `{ "$literal": bound }` in
///   aggregation total BSON comparison order (covering null/missing and mixed types cleanly).
pub(crate) fn build_mongo_split_query(spec: &MongoSplitSpec) -> Result<MongoSplitQuery> {
    let base_filter = parse_filter_doc(spec.filter_json.as_deref())?;
    let Some(field) = spec.split_field.as_deref().filter(|s| !s.is_empty()) else {
        return Ok(MongoSplitQuery {
            filter: base_filter,
            hint: None,
            min: None,
            max: None,
        });
    };
    let lo_bson = match spec.lower_bound_ejson {
        Some(ref lo_val) => Some(
            serde_json::from_value::<Bson>(lo_val.clone())
                .map_err(|e| anyhow!("invalid MongoDB split lower_bound_ejson: {}", e))?,
        ),
        None => None,
    };
    let hi_bson = match spec.upper_bound_ejson {
        Some(ref hi_val) => Some(
            serde_json::from_value::<Bson>(hi_val.clone())
                .map_err(|e| anyhow!("invalid MongoDB split upper_bound_ejson: {}", e))?,
        ),
        None => None,
    };
    if lo_bson.is_none() && hi_bson.is_none() {
        return Ok(MongoSplitQuery {
            filter: base_filter,
            hint: None,
            min: None,
            max: None,
        });
    }

    if spec.use_index_bounds {
        let mut hint_doc = Document::new();
        hint_doc.insert(field, 1i32);
        let min_doc = lo_bson.map(|lo| {
            let mut d = Document::new();
            d.insert(field, lo);
            d
        });
        let max_doc = hi_bson.map(|hi| {
            let mut d = Document::new();
            d.insert(field, hi);
            d
        });
        return Ok(MongoSplitQuery {
            filter: base_filter,
            hint: Some(hint_doc),
            min: min_doc,
            max: max_doc,
        });
    }

    let field_ref = Bson::String(format!("${}", field));
    let expr_pred = match (lo_bson, hi_bson) {
        (Some(lo), Some(hi)) => doc! {
            "$and": [
                { "$gte": [field_ref.clone(), { "$literal": lo }] },
                { "$lt": [field_ref, { "$literal": hi }] },
            ]
        },
        (Some(lo), None) => doc! { "$gte": [field_ref, { "$literal": lo }] },
        (None, Some(hi)) => doc! { "$lt": [field_ref, { "$literal": hi }] },
        (None, None) => unreachable!(),
    };
    let bound_filter = doc! { "$expr": expr_pred };
    let filter = if base_filter.is_empty() {
        bound_filter
    } else {
        doc! { "$and": [base_filter, bound_filter] }
    };
    Ok(MongoSplitQuery {
        filter,
        hint: None,
        min: None,
        max: None,
    })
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
            return build_mongo_range_splits(resource, filter, "_id", Vec::new(), est, false);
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
        let mut split_vector_succeeded = false;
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
                        .filter_map(|item| get_bson_path(item.as_document()?, split_field).cloned())
                        .collect();
                    if all_keys.len() > target_points {
                        split_points = pick_evenly_spaced_points(&all_keys, target_points);
                    } else {
                        split_points = all_keys;
                    }
                    if !split_points.is_empty() {
                        split_vector_succeeded = true;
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
                    if let Some(v) = get_bson_path(&d, split_field) {
                        if !matches!(v, Bson::Null | Bson::Undefined) {
                            sampled.push(v.clone());
                        }
                    }
                }
                split_points = pick_evenly_spaced_points(&sampled, target_points);
            }
        }

        let has_exact_single_index = if split_field == "_id" {
            true
        } else if split_vector_succeeded {
            let coll = db.collection::<Document>(&resource.name);
            let mut exact = false;
            if let Ok(Ok(mut idx_cur)) =
                tokio::time::timeout(self.timeout, coll.list_indexes()).await
            {
                while let Ok(Some(Ok(idx_model))) =
                    tokio::time::timeout(self.timeout, idx_cur.next()).await
                {
                    if index_matches_single_asc_key(&idx_model.keys, split_field) {
                        exact = true;
                        break;
                    }
                }
            }
            exact
        } else {
            false
        };
        let use_index_bounds =
            split_field == "_id" || (split_vector_succeeded && has_exact_single_index);
        let splits = build_mongo_range_splits(
            resource,
            filter,
            split_field,
            split_points,
            est,
            use_index_bounds,
        )?;
        info!(
            "Planned {} parallel MongoDB splits on {}.{} (split_field={}, use_index_bounds={}, requested={})",
            splits.len(),
            db_name,
            resource.name,
            split_field,
            use_index_bounds,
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
        let query = build_mongo_split_query(&spec)?;
        let coll = client.database(&db_name).collection::<Document>(&resource.name);
        let mut find = coll.find(query.filter);
        if let Some(hint) = query.hint {
            find = find.hint(Hint::Keys(hint));
        }
        if let Some(min) = query.min {
            find = find.min(min);
        }
        if let Some(max) = query.max {
            find = find.max(max);
        }
        let mut cursor = tokio::time::timeout(self.timeout, find)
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
