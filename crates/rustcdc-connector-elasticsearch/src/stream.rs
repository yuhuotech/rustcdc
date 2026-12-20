use crate::client::{
    ensure_es_shards_complete, parse_es_u64_config, urlencoding_seg, validate_es_index_name,
    ElasticsearchConnector, PitGuard,
};
use anyhow::{anyhow, Context, Result};
use async_trait::async_trait;
use chrono::Utc;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value as JsonValue};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::time::Duration;
use tokio::sync::watch;
use tracing::{error, warn};
use rustcdc_connector_api::{StreamCallback, StreamMessage, StreamingSource};
use rustcdc_protocol::{ChangeEvent, DmlOp, ResourceId};

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub(crate) struct EsStreamOffset {
    #[serde(default)]
    pub(crate) last_sort: Vec<JsonValue>,
    #[serde(default)]
    pub(crate) last_wm: Option<JsonValue>,
    /// Seen `_id`s at the exact `last_wm` boundary (prevents duplicates under `gte` when no `tie_breaker_field` exists).
    #[serde(default)]
    pub(crate) boundary_ids: Vec<String>,
}

pub(crate) fn parse_es_initial_offsets(
    initial_offset: Option<serde_json::Value>,
) -> Result<BTreeMap<String, EsStreamOffset>> {
    let Some(val) = initial_offset else {
        return Ok(BTreeMap::new());
    };
    if val.is_null() {
        return Ok(BTreeMap::new());
    }
    let JsonValue::Object(map) = val else {
        return Err(anyhow!(
            "FATAL_POLICY_ERROR: invalid Elasticsearch initial_offset JSON (expected object)"
        ));
    };
    let mut out = BTreeMap::new();
    for (k, v) in map {
        match v {
            JsonValue::Array(arr) => {
                let last_wm = arr.first().cloned();
                out.insert(
                    k,
                    EsStreamOffset {
                        last_sort: arr,
                        last_wm,
                        boundary_ids: Vec::new(),
                    },
                );
            }
            JsonValue::Object(_) => {
                let off: EsStreamOffset = serde_json::from_value(v).with_context(|| {
                    format!("invalid Elasticsearch initial_offset entry for '{}'", k)
                })?;
                out.insert(k, off);
            }
            _ => {
                return Err(anyhow!(
                    "FATAL_POLICY_ERROR: invalid Elasticsearch initial_offset value for '{}'",
                    k
                ));
            }
        }
    }
    Ok(out)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum EsWatermarkKind {
    DateMillis,
    DateNanos,
    NonDate,
}

pub(crate) fn classify_es_watermark_kind(raw_type: &str) -> EsWatermarkKind {
    let raw = raw_type.trim().to_ascii_lowercase();
    if raw == "date_nanos" {
        EsWatermarkKind::DateNanos
    } else if raw == "date" {
        EsWatermarkKind::DateMillis
    } else {
        EsWatermarkKind::NonDate
    }
}

fn format_epoch_nanos_rfc3339(nanos: i64) -> String {
    chrono::DateTime::from_timestamp_nanos(nanos)
        .to_rfc3339_opts(chrono::SecondsFormat::Nanos, true)
}

fn es_wm_as_i64(val: &JsonValue) -> Option<i64> {
    val.as_i64()
        .or_else(|| val.as_u64().and_then(|u| i64::try_from(u).ok()))
}

pub(crate) fn es_wm_cmp(a: &JsonValue, b: &JsonValue) -> Option<std::cmp::Ordering> {
    if let (Some(ai), Some(bi)) = (es_wm_as_i64(a), es_wm_as_i64(b)) {
        return Some(ai.cmp(&bi));
    }
    if let (Some(af), Some(bf)) = (a.as_f64(), b.as_f64()) {
        return Some(af.total_cmp(&bf));
    }
    if let (Some(as_), Some(bs)) = (a.as_str(), b.as_str()) {
        if let (Ok(at), Ok(bt)) = (
            chrono::DateTime::parse_from_rfc3339(as_),
            chrono::DateTime::parse_from_rfc3339(bs),
        ) {
            return Some(at.cmp(&bt));
        }
        return Some(as_.cmp(bs));
    }
    None
}

pub(crate) fn truncate_persisted_sort(mut sort: Vec<JsonValue>, max_len: usize) -> Vec<JsonValue> {
    if sort.len() > max_len {
        sort.truncate(max_len);
    }
    sort
}

/// Bounded in-memory deduplicator for ES boundary / lookback watermarks.
/// Tracks `doc_id -> watermark_bucket` so updates to a document with a newer watermark are never dropped,
/// older buckets outside the lookback window are pruned deterministically, and total memory stays capped.
#[derive(Debug, Default)]
pub(crate) struct EsSeenTracker {
    by_wm: BTreeMap<i64, HashSet<String>>,
    id_to_wm: HashMap<String, i64>,
    max_entries: usize,
}

impl EsSeenTracker {
    pub(crate) fn new(max_entries: usize) -> Self {
        Self {
            by_wm: BTreeMap::new(),
            id_to_wm: HashMap::new(),
            max_entries: max_entries.max(1),
        }
    }

    pub(crate) fn seed_boundary(&mut self, wm_bucket: i64, ids: &[String]) {
        for id in ids {
            if self.id_to_wm.len() >= self.max_entries {
                break;
            }
            self.insert(id.clone(), wm_bucket);
        }
    }

    pub(crate) fn contains(&self, doc_id: &str, wm_bucket: i64) -> bool {
        self.id_to_wm.get(doc_id) == Some(&wm_bucket)
    }

    pub(crate) fn insert(&mut self, doc_id: String, wm_bucket: i64) {
        let _ = self.insert_bounded(doc_id, wm_bucket, None, true);
    }

    /// Inserts `(doc_id, wm_bucket)` while protecting entries at or above `protected_wm`
    /// from silent eviction. Returns `true` when the active `protected_wm` bucket itself
    /// overflows `max_entries` (so callers can abort/warn instead of triggering a duplicate storm).
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn insert_protected(
        &mut self,
        doc_id: String,
        wm_bucket: i64,
        protected_wm: Option<i64>,
    ) -> bool {
        self.insert_bounded(doc_id, wm_bucket, protected_wm, false)
    }

    /// Inserts `(doc_id, wm_bucket)` with optional active-bucket protection.
    /// When `evict_on_overflow` is `true` (e.g. `tie_breaker_field` + lookback mode), still
    /// enforces `max_entries` by evicting from the oldest bucket so memory remains bounded,
    /// while returning `true` to signal that the protected bucket overflowed.
    pub(crate) fn insert_bounded(
        &mut self,
        doc_id: String,
        wm_bucket: i64,
        protected_wm: Option<i64>,
        evict_on_overflow: bool,
    ) -> bool {
        if let Some(prev_wm) = self.id_to_wm.insert(doc_id.clone(), wm_bucket) {
            if prev_wm == wm_bucket {
                return false;
            }
            if let Some(set) = self.by_wm.get_mut(&prev_wm) {
                set.remove(&doc_id);
                if set.is_empty() {
                    self.by_wm.remove(&prev_wm);
                }
            }
        }
        self.by_wm
            .entry(wm_bucket)
            .or_default()
            .insert(doc_id.clone());
        self.evict_excess(protected_wm, evict_on_overflow, &doc_id)
    }

    pub(crate) fn prune_before(&mut self, min_wm: i64) {
        let keep = self.by_wm.split_off(&min_wm);
        let expired = std::mem::replace(&mut self.by_wm, keep);
        for (wm, ids) in expired {
            for id in ids {
                if self.id_to_wm.get(&id) == Some(&wm) {
                    self.id_to_wm.remove(&id);
                }
            }
        }
    }

    pub(crate) fn clear(&mut self) {
        self.by_wm.clear();
        self.id_to_wm.clear();
    }

    fn evict_excess(
        &mut self,
        protected_wm: Option<i64>,
        evict_on_overflow: bool,
        newest_id: &str,
    ) -> bool {
        let mut overflowed = false;
        while self.id_to_wm.len() > self.max_entries {
            let Some(&oldest_wm) = self.by_wm.keys().next() else {
                self.id_to_wm.clear();
                break;
            };
            if protected_wm.is_some_and(|pw| oldest_wm >= pw) {
                overflowed = true;
                if !evict_on_overflow {
                    return true;
                }
            }
            let removed_id = self.by_wm.get(&oldest_wm).and_then(|set| {
                set.iter()
                    .find(|id| id.as_str() != newest_id)
                    .or_else(|| set.iter().next())
                    .cloned()
            });
            if let Some(ref id) = removed_id {
                if let Some(set) = self.by_wm.get_mut(&oldest_wm) {
                    set.remove(id);
                }
            }
            if self.by_wm.get(&oldest_wm).is_some_and(|s| s.is_empty()) {
                self.by_wm.remove(&oldest_wm);
            }
            if let Some(id) = removed_id {
                if self.id_to_wm.get(&id) == Some(&oldest_wm) {
                    self.id_to_wm.remove(&id);
                }
            }
        }
        overflowed
    }

    pub(crate) fn bucket_len(&self, wm_bucket: i64) -> usize {
        self.by_wm.get(&wm_bucket).map_or(0, HashSet::len)
    }

    pub(crate) fn boundary_ids_for(&self, wm_bucket: i64, limit: usize) -> Vec<String> {
        self.by_wm
            .get(&wm_bucket)
            .map(|set| set.iter().take(limit).cloned().collect())
            .unwrap_or_default()
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.id_to_wm.len()
    }
}

pub(crate) fn build_es_watermark_range_query(
    wm_field: &str,
    last_wm: Option<&JsonValue>,
    wm_kind: EsWatermarkKind,
    lookback_secs: u64,
    refresh_delay_secs: u64,
    now_ns: i64,
) -> Option<JsonValue> {
    let mut cond = Map::new();
    let mut format_opt: Option<&'static str> = None;

    if let Some(wm) = last_wm {
        match wm_kind {
            EsWatermarkKind::DateMillis => {
                if let Some(ms) = es_wm_as_i64(wm) {
                    let lb_ms = i64::try_from(lookback_secs.saturating_mul(1_000)).unwrap_or(i64::MAX);
                    let adj = ms.saturating_sub(lb_ms);
                    cond.insert("gte".to_string(), JsonValue::from(adj));
                    format_opt = Some("epoch_millis");
                } else if let Some(s) = wm.as_str() {
                    if lookback_secs > 0 {
                        if let Ok(dt) = chrono::DateTime::parse_from_rfc3339(s) {
                            let adj = dt - chrono::Duration::seconds(lookback_secs as i64);
                            cond.insert(
                                "gte".to_string(),
                                JsonValue::String(adj.to_rfc3339_opts(chrono::SecondsFormat::Millis, true)),
                            );
                        } else {
                            cond.insert("gte".to_string(), wm.clone());
                        }
                    } else {
                        cond.insert("gte".to_string(), wm.clone());
                    }
                } else {
                    cond.insert("gte".to_string(), wm.clone());
                }
            }
            EsWatermarkKind::DateNanos => {
                // `date_nanos` sort values are epoch nanoseconds; NEVER send `"format": "epoch_millis"`
                // (or raw nano integer under default `epoch_millis`) which shifts dates to year ~55840.
                if let Some(ns) = es_wm_as_i64(wm) {
                    let lb_ns = i64::try_from(lookback_secs.saturating_mul(1_000_000_000))
                        .unwrap_or(i64::MAX);
                    let adj = ns.saturating_sub(lb_ns);
                    cond.insert(
                        "gte".to_string(),
                        JsonValue::String(format_epoch_nanos_rfc3339(adj)),
                    );
                    format_opt = Some("strict_date_optional_time");
                } else if let Some(s) = wm.as_str() {
                    if lookback_secs > 0 {
                        if let Ok(dt) = chrono::DateTime::parse_from_rfc3339(s) {
                            let adj = dt - chrono::Duration::seconds(lookback_secs as i64);
                            cond.insert(
                                "gte".to_string(),
                                JsonValue::String(adj.to_rfc3339_opts(chrono::SecondsFormat::Nanos, true)),
                            );
                        } else {
                            cond.insert("gte".to_string(), wm.clone());
                        }
                    } else {
                        cond.insert("gte".to_string(), wm.clone());
                    }
                    format_opt = Some("strict_date_optional_time");
                } else {
                    cond.insert("gte".to_string(), wm.clone());
                }
            }
            EsWatermarkKind::NonDate => {
                cond.insert("gte".to_string(), wm.clone());
            }
        }
    }

    if refresh_delay_secs > 0 {
        match wm_kind {
            EsWatermarkKind::DateMillis => {
                let now_ms = now_ns / 1_000_000;
                let delay_ms =
                    i64::try_from(refresh_delay_secs.saturating_mul(1_000)).unwrap_or(i64::MAX);
                let upper = now_ms.saturating_sub(delay_ms);
                if format_opt.is_none() && cond.contains_key("gte") {
                    // Mixed string gte + numeric lte: emit RFC3339 upper bound to keep format consistent.
                    let upper_dt = chrono::DateTime::from_timestamp_millis(upper)
                        .unwrap_or_else(Utc::now);
                    cond.insert(
                        "lte".to_string(),
                        JsonValue::String(
                            upper_dt.to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
                        ),
                    );
                } else {
                    cond.insert("lte".to_string(), JsonValue::from(upper));
                    format_opt = Some("epoch_millis");
                }
            }
            EsWatermarkKind::DateNanos => {
                let delay_ns = i64::try_from(refresh_delay_secs.saturating_mul(1_000_000_000))
                    .unwrap_or(i64::MAX);
                let upper = now_ns.saturating_sub(delay_ns);
                cond.insert(
                    "lte".to_string(),
                    JsonValue::String(format_epoch_nanos_rfc3339(upper)),
                );
                format_opt = Some("strict_date_optional_time");
            }
            EsWatermarkKind::NonDate => {}
        }
    }

    if cond.is_empty() {
        return None;
    }
    if let Some(fmt) = format_opt {
        cond.insert("format".to_string(), JsonValue::String(fmt.to_string()));
    }
    let mut range_inner = Map::new();
    range_inner.insert(wm_field.to_string(), JsonValue::Object(cond));
    Some(serde_json::json!({ "range": range_inner }))
}

pub(crate) fn build_es_stream_query(
    wm_field: &str,
    last_wm: Option<&JsonValue>,
    wm_kind: EsWatermarkKind,
    lookback_secs: u64,
    refresh_delay_secs: u64,
    now_ns: i64,
) -> JsonValue {
    let mut filters = vec![serde_json::json!({ "exists": { "field": wm_field } })];
    if let Some(range_q) = build_es_watermark_range_query(
        wm_field,
        last_wm,
        wm_kind,
        lookback_secs,
        refresh_delay_secs,
        now_ns,
    ) {
        filters.push(range_q);
    }
    serde_json::json!({
        "bool": {
            "filter": filters
        }
    })
}

pub(crate) fn effective_es_query_wm_kind(
    wm_field: &str,
    wm_kind: EsWatermarkKind,
    wm_kind_confirmed: bool,
) -> EsWatermarkKind {
    if wm_kind_confirmed || wm_field == "@timestamp" {
        wm_kind
    } else {
        EsWatermarkKind::NonDate
    }
}

pub(crate) fn handle_es_seen_bucket_overflow(
    index: &str,
    wm_field: &str,
    last_wm: Option<&JsonValue>,
    bucket_len: usize,
    max_seen_ids: usize,
    has_tie_breaker: bool,
) -> Result<()> {
    if !has_tie_breaker {
        error!(
            "Elasticsearch index '{}' watermark field '{}' single bucket ({:?}) exceeded max_seen_ids={} (current={}) without tie_breaker_field; refusing silent eviction that would cause an infinite duplicate storm",
            index, wm_field, last_wm, max_seen_ids, bucket_len
        );
        return Err(anyhow!(
            "FATAL_POLICY_ERROR: Elasticsearch index '{}' has >{} documents sharing identical watermark '{}'={:?} without 'tie_breaker_field'. Configure extra_config.tie_breaker_field (monotonic keyword/numeric field) or a higher-resolution watermark_field to prevent duplicate storms.",
            index,
            max_seen_ids,
            wm_field,
            last_wm
        ));
    }
    warn!(
        "Elasticsearch index '{}' watermark field '{}' active bucket ({:?}) exceeded max_seen_ids={} (current={}) while lookback deduplication is active",
        index, wm_field, last_wm, max_seen_ids, bucket_len
    );
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum EsPitOpenFailure {
    /// Target index/alias does not exist yet (`404 index_not_found_exception`).
    IndexNotFound,
    /// Cluster does not support `_pit` (`400`/`405`/`501`, or `404` without `index_not_found_exception`).
    Unsupported,
    /// Transient/network/auth failure (`429`, `5xx`, `401`, `403`, transport error) — must retry, not FATAL.
    TransientOrAuth,
}

pub(crate) fn classify_es_open_pit_error(
    status: Option<u16>,
    err: &anyhow::Error,
) -> EsPitOpenFailure {
    let lower = err.to_string().to_ascii_lowercase();
    match status {
        Some(404) => {
            if lower.contains("index_not_found_exception") || lower.contains("no such index") {
                EsPitOpenFailure::IndexNotFound
            } else {
                EsPitOpenFailure::Unsupported
            }
        }
        Some(400 | 405 | 501) => EsPitOpenFailure::Unsupported,
        _ => EsPitOpenFailure::TransientOrAuth,
    }
}

pub(crate) fn is_es_missing_sort_sentinel(val: &JsonValue) -> bool {
    matches!(val.as_i64(), Some(i64::MAX) | Some(i64::MIN))
}

pub(crate) fn es_unmapped_type_for_column(raw_type: Option<&str>) -> &'static str {
    match raw_type.map(|s| s.trim().to_ascii_lowercase()).as_deref() {
        Some("date_nanos") => "date_nanos",
        Some("date") => "date",
        Some("long" | "integer" | "short" | "byte" | "unsigned_long") => "long",
        Some("double" | "float" | "half_float" | "scaled_float") => "double",
        Some("boolean") => "boolean",
        Some("keyword" | "text" | "ip" | "version") => "keyword",
        _ => "keyword",
    }
}

#[async_trait]
impl StreamingSource for ElasticsearchConnector {
    async fn run_stream(
        &self,
        resources: &[ResourceId],
        initial_offset: Option<serde_json::Value>,
        on_message: &mut StreamCallback<'_>,
        mut stop_rx: watch::Receiver<bool>,
    ) -> Result<()> {
        let wm_field = self
            .ds
            .extra_config
            .get("watermark_field")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("@timestamp")
            .to_string();
        let poll_interval_secs = parse_es_u64_config(&self.ds.extra_config, "poll_interval_secs")
            .unwrap_or(5)
            .max(1);
        let page_size = parse_es_u64_config(&self.ds.extra_config, "page_size")
            .unwrap_or(1000)
            .clamp(1, 10_000) as usize;
        let lookback_secs = parse_es_u64_config(&self.ds.extra_config, "watermark_lookback_secs")
            .unwrap_or(0)
            .min(86_400);
        let refresh_delay_secs = parse_es_u64_config(&self.ds.extra_config, "refresh_delay_secs")
            .unwrap_or(0)
            .min(3_600);

        let tie_field = self
            .ds
            .extra_config
            .get("tie_breaker_field")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty() && *s != "_id")
            .map(str::to_string);

        const MAX_PERSISTED_BOUNDARY_IDS: usize = 10_000;
        let max_seen_ids = if lookback_secs > 0 {
            50_000
        } else {
            MAX_PERSISTED_BOUNDARY_IDS
        };

        let mut offsets = parse_es_initial_offsets(initial_offset)?;
        let mut boundary_sets: BTreeMap<String, EsSeenTracker> = offsets
            .iter()
            .map(|(k, off)| {
                let mut tracker = EsSeenTracker::new(max_seen_ids);
                let bucket = off.last_wm.as_ref().and_then(es_wm_as_i64).unwrap_or(0);
                tracker.seed_boundary(bucket, &off.boundary_ids);
                (k.clone(), tracker)
            })
            .collect();

        // Detect whether `wm_field` is `date` (epoch_millis), `date_nanos`, or non-date per index.
        // Track whether the mapping actually defined `wm_field` so empty/new indices re-check once docs appear.
        let mut wm_kind_map: BTreeMap<String, EsWatermarkKind> = BTreeMap::new();
        let mut wm_unmapped_map: BTreeMap<String, &'static str> = BTreeMap::new();
        let mut wm_kind_confirmed: BTreeMap<String, bool> = BTreeMap::new();
        for res in resources {
            let index = self.index_name(res);
            validate_es_index_name(&index, false)?;
            let (kind, wm_unmapped, confirmed) = match self.introspect_schema_detailed(res).await {
                Ok(ts) => match ts.column(&wm_field) {
                    Some(col) => (
                        classify_es_watermark_kind(&col.raw_column_type),
                        Some(es_unmapped_type_for_column(Some(&col.raw_column_type))),
                        true,
                    ),
                    None => (EsWatermarkKind::DateMillis, None, false),
                },
                // Only HTTP 404 represents a lazily created index; propagate auth/5xx/transport errors.
                Err((Some(404), _)) => (EsWatermarkKind::DateMillis, None, false),
                Err((_, err)) => {
                    return Err(err.context(format!(
                        "ES streaming initial mapping introspection failed for '{}'",
                        index
                    )));
                }
            };
            wm_kind_map.insert(index.clone(), kind);
            if let Some(wu) = wm_unmapped {
                wm_unmapped_map.insert(index.clone(), wu);
            }
            wm_kind_confirmed.insert(index, confirmed);
        }

        while !*stop_rx.borrow() {
            for res in resources {
                if *stop_rx.borrow() {
                    break;
                }
                let index = self.index_name(res);
                validate_es_index_name(&index, false)?;
                // E-2: Re-introspect mapping at the start of each poll round while unconfirmed,
                // BEFORE constructing `base_query` / `sort_spec`.
                if !wm_kind_confirmed.get(&index).copied().unwrap_or(false) {
                    match self.introspect_schema_detailed(res).await {
                        Ok(ts) => {
                            if let Some(col) = ts.column(&wm_field) {
                                let detected = classify_es_watermark_kind(&col.raw_column_type);
                                wm_kind_map.insert(index.clone(), detected);
                                wm_unmapped_map.insert(
                                    index.clone(),
                                    es_unmapped_type_for_column(Some(&col.raw_column_type)),
                                );
                                wm_kind_confirmed.insert(index.clone(), true);
                            }
                        }
                        Err((Some(404), _)) => {}
                        Err((_, err)) => {
                            return Err(err.context(format!(
                                "ES streaming pre-round mapping introspection failed for '{}'",
                                index
                            )));
                        }
                    }
                }
                let confirmed = wm_kind_confirmed.get(&index).copied().unwrap_or(false);
                let mut wm_kind = wm_kind_map
                    .get(&index)
                    .copied()
                    .unwrap_or(EsWatermarkKind::DateMillis);
                let query_wm_kind = effective_es_query_wm_kind(&wm_field, wm_kind, confirmed);
                let unmapped_type = wm_unmapped_map
                    .get(&index)
                    .copied()
                    .unwrap_or(match query_wm_kind {
                        EsWatermarkKind::DateMillis => "date",
                        EsWatermarkKind::DateNanos => "date_nanos",
                        EsWatermarkKind::NonDate => "long",
                    });
                let mut sort_spec = vec![serde_json::json!({
                    &wm_field: { "order": "asc", "unmapped_type": unmapped_type }
                })];
                let mut active_pit: Option<String> = None;
                let search_url = if let Some(ref tf) = tie_field {
                    sort_spec.push(serde_json::json!({ tf: { "order": "asc" } }));
                    match self.open_pit_detailed(&index, "2m").await {
                        Ok(pid) => {
                            active_pit = Some(pid);
                            self.url("/_search")
                        }
                        Err((status, pit_err)) => match classify_es_open_pit_error(status, &pit_err)
                        {
                            EsPitOpenFailure::IndexNotFound => {
                                continue;
                            }
                            EsPitOpenFailure::Unsupported => {
                                self.url(&format!("{}/_search", urlencoding_seg(&index)))
                            }
                            EsPitOpenFailure::TransientOrAuth => {
                                return Err(pit_err.context(format!(
                                    "ES streaming open_pit failed transiently on '{}'",
                                    index
                                )));
                            }
                        },
                    }
                } else {
                    match self.open_pit_detailed(&index, "2m").await {
                        Ok(pid) => {
                            sort_spec.push(serde_json::json!({ "_shard_doc": "asc" }));
                            active_pit = Some(pid);
                            self.url("/_search")
                        }
                        Err((status, pit_err)) => match classify_es_open_pit_error(status, &pit_err)
                        {
                            EsPitOpenFailure::IndexNotFound => {
                                continue;
                            }
                            EsPitOpenFailure::Unsupported => {
                                return Err(anyhow!(
                                    "FATAL_POLICY_ERROR: Elasticsearch cluster does not support PIT (open_pit failed on '{}': {}) and no 'tie_breaker_field' is configured; refusing single-field search_after that silently drops documents sharing the same watermark. Please configure extra_config.tie_breaker_field for ES < 7.12.",
                                    index,
                                    pit_err
                                ));
                            }
                            EsPitOpenFailure::TransientOrAuth => {
                                return Err(pit_err.context(format!(
                                    "ES streaming open_pit failed transiently on '{}'",
                                    index
                                )));
                            }
                        },
                    }
                };
                let mut pit_guard = PitGuard::new(self.clone(), active_pit);

                let use_lookback_range =
                    lookback_secs > 0 && query_wm_kind != EsWatermarkKind::NonDate;
                let use_range_mode = tie_field.is_none() || use_lookback_range;
                let round_now_ns = Utc::now().timestamp_nanos_opt().unwrap_or_else(|| {
                    Utc::now().timestamp_millis().saturating_mul(1_000_000)
                });
                let base_query = if use_range_mode {
                    build_es_stream_query(
                        &wm_field,
                        offsets.get(&index).and_then(|o| o.last_wm.as_ref()),
                        query_wm_kind,
                        lookback_secs,
                        refresh_delay_secs,
                        round_now_ns,
                    )
                } else {
                    build_es_stream_query(
                        &wm_field,
                        None,
                        query_wm_kind,
                        0,
                        refresh_delay_secs,
                        round_now_ns,
                    )
                };

                let mut round_search_after: Option<Vec<JsonValue>> = if !use_range_mode {
                    offsets
                        .get(&index)
                        .map(|o| truncate_persisted_sort(o.last_sort.clone(), sort_spec.len()))
                        .filter(|s| !s.is_empty())
                } else {
                    None
                };

                // Drain ALL available pages within this single short-lived PIT without sleeping between full pages.
                let poll_res: Result<()> = async {
                    let mut warned_bucket_overflow = false;
                    loop {
                        if *stop_rx.borrow() {
                            break;
                        }
                        let mut body = serde_json::json!({
                            "size": page_size,
                            "query": base_query,
                            "sort": sort_spec
                        });
                        if let Some(pid) = pit_guard.id() {
                            body["pit"] = serde_json::json!({ "id": pid, "keep_alive": "2m" });
                        }
                        if let Some(ref sa) = round_search_after {
                            body["search_after"] = JsonValue::Array(sa.clone());
                        }

                        let resp = self
                            .http
                            .post(&search_url)
                            .headers(self.base_headers("application/json"))
                            .json(&body)
                            .send()
                            .await
                            .with_context(|| format!("ES streaming poll failed on '{}'", index))?;
                        let st = resp.status();
                        let resp_json: JsonValue = resp.json().await?;
                        if !st.is_success() {
                            return Err(anyhow!(
                                "ES streaming poll failed on '{}' (HTTP {}): {}",
                                index,
                                st,
                                resp_json
                            ));
                        }
                        if let Some(new_pit) = resp_json.get("pit_id").and_then(|v| v.as_str()) {
                            pit_guard.update(new_pit.to_string());
                        }
                        ensure_es_shards_complete(
                            &resp_json,
                            &format!("streaming poll on '{}'", index),
                        )?;
                        let hits = resp_json
                            .pointer("/hits/hits")
                            .and_then(|v| v.as_array())
                            .cloned()
                            .unwrap_or_default();
                        if hits.is_empty() {
                            break;
                        }

                        // Refresh `wm_kind` once the first document appears in a previously empty/unmapped index.
                        if !wm_kind_confirmed.get(&index).copied().unwrap_or(false) {
                            match self.introspect_schema_detailed(res).await {
                                Ok(ts) => {
                                    if let Some(col) = ts.column(&wm_field) {
                                        wm_kind = classify_es_watermark_kind(&col.raw_column_type);
                                        wm_kind_map.insert(index.clone(), wm_kind);
                                        wm_unmapped_map.insert(
                                            index.clone(),
                                            es_unmapped_type_for_column(Some(&col.raw_column_type)),
                                        );
                                        wm_kind_confirmed.insert(index.clone(), true);
                                    }
                                }
                                Err((Some(404), _)) => {}
                                Err((_, err)) => {
                                    return Err(err.context(format!(
                                        "ES streaming post-hit mapping introspection failed for '{}'",
                                        index
                                    )));
                                }
                            }
                        }

                        let now_ms = Utc::now().timestamp_millis();
                        let entry = offsets.entry(index.clone()).or_default();
                        let seen_ids = boundary_sets
                            .entry(index.clone())
                            .or_insert_with(|| EsSeenTracker::new(max_seen_ids));
                        let mut page_changed = false;

                        for h in &hits {
                            let hit_sort = h.get("sort").and_then(|v| v.as_array());
                            let hit_wm = hit_sort
                                .and_then(|a| a.first())
                                .filter(|v| !is_es_missing_sort_sentinel(v))
                                .cloned();
                            let doc_id = h.get("_id").and_then(|v| v.as_str()).unwrap_or_default();

                            if use_range_mode && !doc_id.is_empty() {
                                if let Some(ref wm) = hit_wm {
                                    let is_dup = if let Some(wm_i64) = es_wm_as_i64(wm) {
                                        seen_ids.contains(doc_id, wm_i64)
                                    } else {
                                        entry.last_wm.as_ref() == Some(wm)
                                            && seen_ids.contains(doc_id, 0)
                                    };
                                    if is_dup {
                                        continue;
                                    }
                                }
                            }

                            let row = Self::hit_to_row(h, &[]);
                            on_message(StreamMessage::Change(ChangeEvent {
                                source_db: res.namespace.clone(),
                                source_table: res.name.clone(),
                                op: DmlOp::Insert,
                                row,
                                before_row: None,
                                event_ts_ms: now_ms,
                                read_ts_ms: now_ms,
                            }))
                            .await?;
                            page_changed = true;

                            if let Some(wm) = hit_wm {
                                let should_advance = match entry.last_wm.as_ref() {
                                    None => true,
                                    Some(cur) => {
                                        es_wm_cmp(&wm, cur) == Some(std::cmp::Ordering::Greater)
                                    }
                                };
                                if should_advance {
                                    if es_wm_as_i64(&wm).is_none() {
                                        seen_ids.clear();
                                    }
                                    entry.last_wm = Some(wm.clone());
                                    warned_bucket_overflow = false;
                                }
                                if use_range_mode {
                                    if let Some(wm_i64) = es_wm_as_i64(&wm) {
                                        let active_wm =
                                            entry.last_wm.as_ref().and_then(es_wm_as_i64);
                                        if let Some(max_wm_i64) = active_wm {
                                            let lb_units: i64 = match wm_kind {
                                                EsWatermarkKind::DateMillis => {
                                                    i64::try_from(lookback_secs.saturating_mul(1_000))
                                                        .unwrap_or(i64::MAX)
                                                }
                                                EsWatermarkKind::DateNanos => i64::try_from(
                                                    lookback_secs.saturating_mul(1_000_000_000),
                                                )
                                                .unwrap_or(i64::MAX),
                                                EsWatermarkKind::NonDate => 0,
                                            };
                                            seen_ids.prune_before(max_wm_i64.saturating_sub(lb_units));
                                        }
                                        if !doc_id.is_empty()
                                            && seen_ids.insert_bounded(
                                                doc_id.to_string(),
                                                wm_i64,
                                                active_wm,
                                                tie_field.is_some(),
                                            )
                                            && (!warned_bucket_overflow || tie_field.is_none())
                                        {
                                            warned_bucket_overflow = true;
                                            let blen = seen_ids.bucket_len(active_wm.unwrap_or(wm_i64));
                                            handle_es_seen_bucket_overflow(
                                                &index,
                                                &wm_field,
                                                entry.last_wm.as_ref(),
                                                blen,
                                                max_seen_ids,
                                                tie_field.is_some(),
                                            )?;
                                        }
                                    } else if !doc_id.is_empty()
                                        && seen_ids.insert_bounded(
                                            doc_id.to_string(),
                                            0,
                                            Some(0),
                                            tie_field.is_some(),
                                        )
                                        && (!warned_bucket_overflow || tie_field.is_none())
                                    {
                                        warned_bucket_overflow = true;
                                        let blen = seen_ids.bucket_len(0);
                                        handle_es_seen_bucket_overflow(
                                            &index,
                                            &wm_field,
                                            entry.last_wm.as_ref(),
                                            blen,
                                            max_seen_ids,
                                            tie_field.is_some(),
                                        )?;
                                    }
                                }
                            }
                        }

                        if let Some(last_sort) = hits
                            .last()
                            .and_then(|h| h.get("sort"))
                            .and_then(|v| v.as_array())
                            .cloned()
                        {
                            let is_sentinel = last_sort
                                .first()
                                .is_some_and(is_es_missing_sort_sentinel);
                            // Keep the full `last_sort` (including PIT implicit `_shard_doc`) ONLY within
                            // this active PIT pagination loop.
                            round_search_after = Some(last_sort.clone());
                            if !is_sentinel {
                                // Truncate to `sort_spec.len()` before persisting so an implicit 3rd
                                // `_shard_doc` from a closed PIT NEVER leaks across PIT rounds or into
                                // non-PIT `_search` fallback.
                                let persisted_sort =
                                    truncate_persisted_sort(last_sort, sort_spec.len());
                                let allow_sort_update = !use_range_mode
                                    || match (persisted_sort.first(), entry.last_wm.as_ref()) {
                                        (Some(s0), Some(cur)) => !matches!(
                                            es_wm_cmp(s0, cur),
                                            Some(std::cmp::Ordering::Less)
                                        ),
                                        _ => true,
                                    };
                                if allow_sort_update {
                                    entry.last_sort = persisted_sort;
                                }
                                if use_range_mode {
                                    let bucket = entry
                                        .last_wm
                                        .as_ref()
                                        .and_then(es_wm_as_i64)
                                        .unwrap_or(0);
                                    entry.boundary_ids =
                                        seen_ids.boundary_ids_for(bucket, MAX_PERSISTED_BOUNDARY_IDS);
                                }
                                if page_changed {
                                    on_message(StreamMessage::Offset(serde_json::to_value(
                                        &offsets,
                                    )?))
                                    .await?;
                                }
                            } else {
                                warn!(
                                    "ES streaming hit contained Long.MAX_VALUE/MIN missing-field sort sentinel on '{}'; refusing to persist poisoned watermark",
                                    index
                                );
                            }
                        } else {
                            break;
                        }

                        if hits.len() < page_size {
                            break;
                        }
                    }
                    Ok(())
                }
                .await;

                pit_guard.close().await;
                poll_res?;
            }
            on_message(StreamMessage::Heartbeat {
                ts_ms: Utc::now().timestamp_millis(),
            })
            .await?;
            tokio::select! {
                _ = tokio::time::sleep(Duration::from_secs(poll_interval_secs)) => {}
                changed = stop_rx.changed() => {
                    if changed.is_err() || *stop_rx.borrow() {
                        break;
                    }
                }
            }
        }
        Ok(())
    }
}
