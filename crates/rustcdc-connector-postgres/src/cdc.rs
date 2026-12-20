use anyhow::{anyhow, Result};
use async_trait::async_trait;
use chrono::{DateTime, SecondsFormat, Utc};
use serde_json::Value as JsonValue;
use std::borrow::Cow;
use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;
use tokio::sync::watch;
use tokio_postgres::types::ToSql;
use tracing::warn;
use rustcdc_connector_api::{CatalogClient, StreamCallback, StreamMessage, StreamingSource};
use rustcdc_protocol::{ChangeEvent, DmlOp, ResourceId, RowRecord};
use rustcdc_schema::TableSchema;

use crate::client::PostgresConnector;
use crate::decode::pg_row_cell;
use crate::types::{
    build_pg_select_list, compare_pg_typed_value, escape_pg_ident, parse_pg_timestamp_comparable,
    pg_param_placeholder, pg_safe_cast_type, PgTimestampOrder,
};

#[derive(Debug, Clone)]
pub(crate) struct PgStreamMeta {
    pub(crate) wm_col_name: String,
    pub(crate) wm_cast: Cow<'static, str>,
    pub(crate) tie_cols: Vec<(String, Cow<'static, str>)>,
    pub(crate) select_cols: String,
    pub(crate) num_data_cols: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PgStreamCursor {
    pub(crate) wm: String,
    pub(crate) ties: Vec<String>,
}

pub(crate) fn resolve_pg_stream_meta(
    res: &ResourceId,
    ts: &TableSchema,
    wm_col: &str,
    configured_tie_cols: &[String],
) -> Result<PgStreamMeta> {
    let wm_schema = ts.column(wm_col).ok_or_else(|| {
        anyhow!(
            "PostgreSQL table {} does not contain watermark_column '{}'",
            res,
            wm_col
        )
    })?;
    let wm_col_name = wm_schema.name.clone();
    let wm_cast = pg_safe_cast_type(wm_schema).unwrap_or(Cow::Borrowed("text"));

    let (tie_names, validate_non_null): (Vec<String>, bool) = if !ts.primary_keys.is_empty() {
        (ts.primary_keys.clone(), false)
    } else if !configured_tie_cols.is_empty() {
        (configured_tie_cols.to_vec(), true)
    } else if let Some(uk) = ts.unique_keys.first() {
        (uk.clone(), true)
    } else {
        return Err(anyhow!(
            "FATAL_POLICY_ERROR: PostgreSQL table {} has no primary key or NOT NULL unique key (and no tie_breaker_columns configured); refusing ctid cursor to prevent silent row loss after VACUUM",
            res
        ));
    };

    let mut tie_cols = Vec::with_capacity(tie_names.len());
    for name in tie_names {
        let col_schema = ts.column(&name).ok_or_else(|| {
            anyhow!(
                "FATAL_POLICY_ERROR: PostgreSQL table {} tie-breaker column '{}' not found",
                res,
                name
            )
        })?;
        if validate_non_null && col_schema.nullable {
            return Err(anyhow!(
                "FATAL_POLICY_ERROR: PostgreSQL table {} tie-breaker column '{}' must be NOT NULL (nullable tie-breaker causes silent row loss in tuple comparison)",
                res,
                col_schema.name
            ));
        }
        let cast = pg_safe_cast_type(col_schema).unwrap_or(Cow::Borrowed("text"));
        tie_cols.push((col_schema.name.clone(), cast));
    }

    let select_cols = build_pg_select_list(&[], Some(ts));
    Ok(PgStreamMeta {
        wm_col_name,
        wm_cast,
        tie_cols,
        select_cols,
        num_data_cols: ts.columns.len(),
    })
}

#[cfg(test)]
pub(crate) fn build_pg_stream_query(
    fq: &str,
    meta: &PgStreamMeta,
    cursor: Option<&PgStreamCursor>,
    lookback_secs: u64,
    in_pagination: bool,
    page_limit: usize,
) -> (String, Vec<String>) {
    build_pg_stream_query_with_floor(fq, meta, cursor, lookback_secs, None, in_pagination, page_limit)
}

pub(crate) fn build_pg_stream_query_with_floor(
    fq: &str,
    meta: &PgStreamMeta,
    cursor: Option<&PgStreamCursor>,
    lookback_secs: u64,
    overflow_floor: Option<DateTime<Utc>>,
    in_pagination: bool,
    page_limit: usize,
) -> (String, Vec<String>) {
    let wm_id = escape_pg_ident(&meta.wm_col_name);
    let wm_select = if meta.wm_cast.as_ref() == "bytea" {
        format!("encode({}, 'hex') AS __xsync_wm__", wm_id)
    } else {
        format!("{}::text AS __xsync_wm__", wm_id)
    };
    let tie_select = meta
        .tie_cols
        .iter()
        .enumerate()
        .map(|(i, (name, cast))| {
            let ident = escape_pg_ident(name);
            if cast.as_ref() == "bytea" {
                format!("encode({}, 'hex') AS __xsync_tie_{}__", ident, i)
            } else {
                format!("({})::text AS __xsync_tie_{}__", ident, i)
            }
        })
        .collect::<Vec<_>>()
        .join(", ");
    let tie_order = meta
        .tie_cols
        .iter()
        .map(|(name, _)| format!("{} ASC", escape_pg_ident(name)))
        .collect::<Vec<_>>()
        .join(", ");

    let is_ts_wm = matches!(meta.wm_cast.as_ref(), "timestamp" | "timestamptz");

    match cursor {
        Some(cur) if !in_pagination && lookback_secs > 0 && is_ts_wm => {
            let wm_ph = pg_param_placeholder(1, Some(meta.wm_cast.as_ref()));
            if let Some(floor_dt) = overflow_floor {
                let floor_ph = pg_param_placeholder(2, Some(meta.wm_cast.as_ref()));
                let floor_str = floor_dt.to_rfc3339_opts(SecondsFormat::Micros, true);
                let sql = format!(
                    "SELECT {cols}, {wm_sel}, {tie_sel} \
                     FROM {fq} \
                     WHERE {wm} >= ({wm_ph} - INTERVAL '{lb} seconds') AND {wm} > {floor_ph} \
                     ORDER BY {wm} ASC, {tie_ord} LIMIT {lim}",
                    cols = meta.select_cols,
                    wm_sel = wm_select,
                    wm = wm_id,
                    tie_sel = tie_select,
                    fq = fq,
                    wm_ph = wm_ph,
                    floor_ph = floor_ph,
                    lb = lookback_secs,
                    tie_ord = tie_order,
                    lim = page_limit,
                );
                (sql, vec![cur.wm.clone(), floor_str])
            } else {
                let sql = format!(
                    "SELECT {cols}, {wm_sel}, {tie_sel} \
                     FROM {fq} \
                     WHERE {wm} >= ({wm_ph} - INTERVAL '{lb} seconds') \
                     ORDER BY {wm} ASC, {tie_ord} LIMIT {lim}",
                    cols = meta.select_cols,
                    wm_sel = wm_select,
                    wm = wm_id,
                    tie_sel = tie_select,
                    fq = fq,
                    wm_ph = wm_ph,
                    lb = lookback_secs,
                    tie_ord = tie_order,
                    lim = page_limit,
                );
                (sql, vec![cur.wm.clone()])
            }
        }
        Some(cur) if cur.ties.len() == meta.tie_cols.len() => {
            let mut lhs = Vec::with_capacity(1 + meta.tie_cols.len());
            let mut rhs = Vec::with_capacity(1 + meta.tie_cols.len());
            let mut params = Vec::with_capacity(1 + meta.tie_cols.len());
            lhs.push(wm_id.clone());
            rhs.push(pg_param_placeholder(1, Some(meta.wm_cast.as_ref())));
            params.push(cur.wm.clone());
            for (i, ((name, cast), val)) in meta.tie_cols.iter().zip(cur.ties.iter()).enumerate() {
                lhs.push(escape_pg_ident(name));
                rhs.push(pg_param_placeholder(i + 2, Some(cast.as_ref())));
                params.push(val.clone());
            }
            let sql = format!(
                "SELECT {cols}, {wm_sel}, {tie_sel} \
                 FROM {fq} \
                 WHERE ({lhs}) > ({rhs}) \
                 ORDER BY {wm} ASC, {tie_ord} LIMIT {lim}",
                cols = meta.select_cols,
                wm_sel = wm_select,
                wm = wm_id,
                tie_sel = tie_select,
                fq = fq,
                lhs = lhs.join(", "),
                rhs = rhs.join(", "),
                tie_ord = tie_order,
                lim = page_limit,
            );
            (sql, params)
        }
        Some(cur) => {
            let wm_ph = pg_param_placeholder(1, Some(meta.wm_cast.as_ref()));
            let sql = format!(
                "SELECT {cols}, {wm_sel}, {tie_sel} \
                 FROM {fq} \
                 WHERE {wm} > {wm_ph} \
                 ORDER BY {wm} ASC, {tie_ord} LIMIT {lim}",
                cols = meta.select_cols,
                wm_sel = wm_select,
                wm = wm_id,
                tie_sel = tie_select,
                fq = fq,
                wm_ph = wm_ph,
                tie_ord = tie_order,
                lim = page_limit,
            );
            (sql, vec![cur.wm.clone()])
        }
        None => {
            let sql = format!(
                "SELECT {cols}, {wm_sel}, {tie_sel} \
                 FROM {fq} \
                 WHERE {wm} IS NOT NULL \
                 ORDER BY {wm} ASC, {tie_ord} LIMIT {lim}",
                cols = meta.select_cols,
                wm_sel = wm_select,
                wm = wm_id,
                tie_sel = tie_select,
                fq = fq,
                tie_ord = tie_order,
                lim = page_limit,
            );
            (sql, Vec::new())
        }
    }
}

/// Type-aware comparable tie-breaker tuple for `PgLookbackDedup` so integer/numeric PKs
/// compare numerically (`2 < 10 < 101`, never lexicographically `"10" < "101" < "2"`)
/// while maintaining a strict total order consistent with `Eq` (no transitivity cycles,
/// no lossy `f64` collapsing, and zero-padded distinct strings like `"001"` vs `"01"` never collide).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PgTieTuple(pub(crate) Vec<String>);

/// Parses an exact signed base-10 integer or decimal literal into `(is_neg, int_digits, frac_digits)`
/// with leading zeros stripped from `int_digits`, trailing zeros stripped from `frac_digits`,
/// and negative zero normalized to `(false, "", "")`.
fn parse_exact_decimal_parts(raw: &str) -> Option<(bool, &str, &str)> {
    let s = raw.trim();
    if s.is_empty() {
        return None;
    }
    let (is_neg, rest) = if let Some(r) = s.strip_prefix('-') {
        (true, r)
    } else if let Some(r) = s.strip_prefix('+') {
        (false, r)
    } else {
        (false, s)
    };
    if rest.is_empty() {
        return None;
    }
    let (int_raw, frac_raw) = match rest.split_once('.') {
        Some((i, f)) => {
            if f.contains('.') {
                return None;
            }
            (i, f)
        }
        None => (rest, ""),
    };
    if int_raw.is_empty() && frac_raw.is_empty() {
        return None;
    }
    if !int_raw.bytes().all(|b| b.is_ascii_digit())
        || !frac_raw.bytes().all(|b| b.is_ascii_digit())
    {
        return None;
    }
    let int_norm = int_raw.trim_start_matches('0');
    let frac_norm = frac_raw.trim_end_matches('0');
    let neg_norm = is_neg && !(int_norm.is_empty() && frac_norm.is_empty());
    Some((neg_norm, int_norm, frac_norm))
}

fn cmp_exact_decimal(
    a: (bool, &str, &str),
    b: (bool, &str, &str),
) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    match (a.0, b.0) {
        (true, false) => Ordering::Less,
        (false, true) => Ordering::Greater,
        (neg, _) => {
            let mag = a
                .1
                .len()
                .cmp(&b.1.len())
                .then_with(|| a.1.cmp(b.1))
                .then_with(|| a.2.cmp(b.2));
            if neg {
                mag.reverse()
            } else {
                mag
            }
        }
    }
}

pub(crate) fn compare_pg_tie_component(a: &str, b: &str) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    match (parse_exact_decimal_parts(a), parse_exact_decimal_parts(b)) {
        (Some(da), Some(db)) => cmp_exact_decimal(da, db).then_with(|| a.cmp(b)),
        // Partition numeric values strictly before non-numeric strings to guarantee transitivity
        // (eliminating cycles such as "2" < "10" < "1a" < "2").
        (Some(_), None) => Ordering::Less,
        (None, Some(_)) => Ordering::Greater,
        (None, None) => a.cmp(b),
    }
}

impl Ord for PgTieTuple {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        for (a, b) in self.0.iter().zip(other.0.iter()) {
            let c = compare_pg_tie_component(a, b);
            if c != std::cmp::Ordering::Equal {
                return c;
            }
        }
        self.0.len().cmp(&other.0.len())
    }
}

impl PartialOrd for PgTieTuple {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

/// Time-ordered bounded deduplicator for PostgreSQL temporal lookback polling.
/// - Prunes entries strictly older than `max_wm - lookback_secs`.
/// - When capacity is exceeded across multiple timestamps, evicts the ENTIRE oldest timestamp bucket
///   so `overflow_floor()` advances strictly past that timestamp (`wm > floor`), preventing partial-
///   bucket re-emission storms while retaining any late-arriving timestamps strictly after it.
/// - When a single timestamp bursts past `max_entries`, evicts lowest `ties` in ascending numeric/lex
///   order and tracks `single_ts_evicted_tie_floor` so newer rows at the same timestamp still emit
///   without loss while re-scanning evicted keys is suppressed.
#[derive(Debug)]
pub(crate) struct PgLookbackDedup {
    by_ts: BTreeMap<PgTimestampOrder, BTreeSet<PgTieTuple>>,
    total_len: usize,
    max_entries: usize,
    evicted_total: u64,
    /// Strict exclusive lower-bound timestamp for fully evicted timestamp buckets.
    max_evicted_ts: Option<PgTimestampOrder>,
    /// Highest evicted tie tuple within a single-timestamp burst overflow.
    single_ts_evicted_tie_floor: Option<(PgTimestampOrder, PgTieTuple)>,
}

impl PgLookbackDedup {
    pub(crate) fn new(max_entries: usize) -> Self {
        Self {
            by_ts: BTreeMap::new(),
            total_len: 0,
            max_entries: max_entries.max(1),
            evicted_total: 0,
            max_evicted_ts: None,
            single_ts_evicted_tie_floor: None,
        }
    }

    pub(crate) fn insert(&mut self, wm: String, ties: Vec<String>) -> bool {
        let ts_key = parse_pg_timestamp_comparable(&wm).unwrap_or(PgTimestampOrder::NegInfinity);
        let tie_key = PgTieTuple(ties);
        if self.max_evicted_ts.is_some_and(|ev| ts_key <= ev) {
            return false;
        }
        if let Some((ev_ts, ref ev_ties)) = self.single_ts_evicted_tie_floor {
            if ts_key < ev_ts || (ts_key == ev_ts && tie_key <= *ev_ties) {
                return false;
            }
        }
        let inserted = self.by_ts.entry(ts_key).or_default().insert(tie_key);
        if inserted {
            self.total_len += 1;
            self.evict_excess();
        }
        inserted
    }

    pub(crate) fn prune_before(&mut self, cutoff: PgTimestampOrder) {
        let keep = self.by_ts.split_off(&cutoff);
        let expired = std::mem::replace(&mut self.by_ts, keep);
        for (_, set) in expired {
            self.total_len = self.total_len.saturating_sub(set.len());
        }
        if self.max_evicted_ts.is_some_and(|ev| ev < cutoff) {
            self.max_evicted_ts = None;
        }
        if self
            .single_ts_evicted_tie_floor
            .as_ref()
            .is_some_and(|(ev_ts, _)| *ev_ts < cutoff)
        {
            self.single_ts_evicted_tie_floor = None;
        }
        if self.max_evicted_ts.is_none() && self.single_ts_evicted_tie_floor.is_none() {
            self.evicted_total = 0;
        }
    }

    /// Returns the strict exclusive lower bound (`wm > floor`) when capacity eviction has occurred,
    /// so the next lookback poll never re-scans already evicted timestamps endlessly.
    pub(crate) fn overflow_floor(&self) -> Option<DateTime<Utc>> {
        let max_floor = match (
            self.max_evicted_ts,
            self.single_ts_evicted_tie_floor.as_ref().map(|(t, _)| *t),
        ) {
            (Some(a), Some(b)) => Some(a.max(b)),
            (Some(a), None) => Some(a),
            (None, Some(b)) => Some(b),
            (None, None) => None,
        };
        match max_floor {
            Some(PgTimestampOrder::Finite(dt)) => Some(dt),
            _ => None,
        }
    }

    fn evict_excess(&mut self) {
        while self.total_len > self.max_entries {
            let Some(&oldest_ts) = self.by_ts.keys().next() else {
                self.total_len = 0;
                break;
            };
            if self.by_ts.len() > 1 {
                if let Some(removed_set) = self.by_ts.remove(&oldest_ts) {
                    let cnt = removed_set.len();
                    self.total_len = self.total_len.saturating_sub(cnt);
                    self.evicted_total = self.evicted_total.saturating_add(cnt as u64);
                    self.max_evicted_ts = Some(match self.max_evicted_ts {
                        Some(prev) => prev.max(oldest_ts),
                        None => oldest_ts,
                    });
                    if self
                        .single_ts_evicted_tie_floor
                        .as_ref()
                        .is_some_and(|(ev_ts, _)| *ev_ts <= oldest_ts)
                    {
                        self.single_ts_evicted_tie_floor = None;
                    }
                    if self.evicted_total == cnt as u64 || self.evicted_total.is_multiple_of(10_000) {
                        warn!(
                            "PostgreSQL lookback dedup window exceeded capacity ({} entries, total evicted={}); advancing strict lookback floor past evicted bucket",
                            self.max_entries, self.evicted_total
                        );
                    }
                }
            } else {
                let popped = self
                    .by_ts
                    .get_mut(&oldest_ts)
                    .and_then(|set| set.pop_first());
                if let Some(evicted_ties) = popped {
                    self.total_len = self.total_len.saturating_sub(1);
                    self.evicted_total = self.evicted_total.saturating_add(1);
                    let replace = match &self.single_ts_evicted_tie_floor {
                        None => true,
                        Some((prev_ts, prev_ties)) => {
                            oldest_ts > *prev_ts
                                || (oldest_ts == *prev_ts && evicted_ties > *prev_ties)
                        }
                    };
                    if replace {
                        self.single_ts_evicted_tie_floor = Some((oldest_ts, evicted_ties));
                    }
                    if self.evicted_total == 1 || self.evicted_total.is_multiple_of(10_000) {
                        warn!(
                            "PostgreSQL lookback dedup single-timestamp burst exceeded capacity ({} entries, total evicted={}); tracking composite tie eviction floor",
                            self.max_entries, self.evicted_total
                        );
                    }
                } else {
                    self.by_ts.remove(&oldest_ts);
                    break;
                }
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.total_len
    }

    #[cfg(test)]
    pub(crate) fn evicted_total(&self) -> u64 {
        self.evicted_total
    }
}

/// Parses a `u64` option from `extra_config` accepting both JSON numbers and numeric strings.
pub(crate) fn parse_pg_u64_extra(
    extra: &BTreeMap<String, JsonValue>,
    key: &str,
    default: u64,
) -> u64 {
    extra
        .get(key)
        .and_then(|v| {
            v.as_u64()
                .or_else(|| v.as_str().and_then(|s| s.trim().parse::<u64>().ok()))
        })
        .unwrap_or(default)
}

/// Returns true for permanent PostgreSQL connection/authentication/permission/TLS errors that
/// should fail fast instead of spinning forever in the reconnect loop.
pub(crate) fn is_pg_fatal_connect_error(err: &anyhow::Error) -> bool {
    if let Some(pg_err) = err.downcast_ref::<tokio_postgres::Error>() {
        if let Some(code) = pg_err.code().map(|s| s.code()) {
            if code.starts_with("28") || matches!(code, "3D000" | "3F000" | "42501") {
                return true;
            }
        }
    }
    let lower = format!("{:#}", err).to_ascii_lowercase();
    lower.contains("password authentication failed")
        || lower.contains("no pg_hba.conf entry")
        || lower.contains("permission denied")
        || lower.contains("invalid peer certificate")
        || lower.contains("certificate verify failed")
        || lower.contains("unknown ca")
        || (lower.contains("database \"") && lower.contains("does not exist"))
        || (lower.contains("role \"") && lower.contains("does not exist"))
}

pub(crate) fn should_advance_pg_watermark(
    prev: Option<&PgStreamCursor>,
    cur: &PgStreamCursor,
    use_lookback_dedup: bool,
    meta: &PgStreamMeta,
) -> bool {
    let Some(prev) = prev else {
        return true;
    };
    if !use_lookback_dedup {
        // Without lookback re-scan, SQL `WHERE (wm, ties) > (...)` guarantees native-type monotonic advance.
        return true;
    }
    let wm_ord = match (
        parse_pg_timestamp_comparable(&cur.wm),
        parse_pg_timestamp_comparable(&prev.wm),
    ) {
        (Some(c), Some(p)) => c.cmp(&p),
        _ => cur.wm.cmp(&prev.wm),
    };
    match wm_ord {
        Ordering::Greater => true,
        Ordering::Less => false,
        Ordering::Equal => {
            if prev.ties.is_empty() && !cur.ties.is_empty() {
                return true;
            }
            if cur.ties.len() < prev.ties.len() {
                return false;
            }
            for (i, (c_tie, p_tie)) in cur.ties.iter().zip(prev.ties.iter()).enumerate() {
                let cast = meta
                    .tie_cols
                    .get(i)
                    .map(|(_, c)| c.as_ref())
                    .unwrap_or("text");
                match compare_pg_typed_value(c_tie, p_tie, cast) {
                    Ordering::Greater => return true,
                    Ordering::Less => return false,
                    Ordering::Equal => continue,
                }
            }
            false
        }
    }
}

pub(crate) fn parse_pg_initial_offsets(
    initial_offset: Option<serde_json::Value>,
) -> Result<BTreeMap<String, PgStreamCursor>> {
    let Some(val) = initial_offset else {
        return Ok(BTreeMap::new());
    };
    if val.is_null() {
        return Ok(BTreeMap::new());
    }
    let JsonValue::Object(map) = val else {
        return Err(anyhow!(
            "Invalid PostgreSQL initial_offset: expected JSON object"
        ));
    };
    let mut out = BTreeMap::new();
    for (k, v) in map {
        match v {
            JsonValue::String(s) => {
                out.insert(k, PgStreamCursor { wm: s, ties: Vec::new() });
            }
            JsonValue::Object(obj) => {
                let wm = obj
                    .get("wm")
                    .and_then(|x| x.as_str())
                    .ok_or_else(|| {
                        anyhow!(
                            "Invalid PostgreSQL initial_offset for '{}': missing string 'wm'",
                            k
                        )
                    })?
                    .to_string();
                let ties = if let Some(arr) = obj.get("ties").and_then(|x| x.as_array()) {
                    arr.iter()
                        .filter_map(|x| x.as_str().map(str::to_string))
                        .collect()
                } else if let Some(single) = obj.get("tie").and_then(|x| x.as_str()) {
                    vec![single.to_string()]
                } else {
                    Vec::new()
                };
                out.insert(k, PgStreamCursor { wm, ties });
            }
            _ => {
                return Err(anyhow!(
                    "Invalid PostgreSQL initial_offset entry for '{}'",
                    k
                ));
            }
        }
    }
    Ok(out)
}

pub(crate) fn build_pg_anchor_sql(fq: &str, meta: &PgStreamMeta) -> String {
    let wm_id = escape_pg_ident(&meta.wm_col_name);
    if meta.wm_cast.as_ref() == "timestamptz" {
        return "SELECT (CURRENT_TIMESTAMP - INTERVAL '1 second')::text".to_string();
    }
    if meta.wm_cast.as_ref() == "timestamp" {
        return format!(
            "SELECT COALESCE(MAX({0})::text, (LOCALTIMESTAMP - INTERVAL '1 second')::text) FROM {1}",
            wm_id, fq
        );
    }
    let wm_select = if meta.wm_cast.as_ref() == "bytea" {
        format!("encode({}, 'hex')", wm_id)
    } else {
        format!("{}::text", wm_id)
    };
    let tie_select = meta
        .tie_cols
        .iter()
        .enumerate()
        .map(|(i, (name, cast))| {
            let ident = escape_pg_ident(name);
            if cast.as_ref() == "bytea" {
                format!("encode({}, 'hex') AS __t_{}", ident, i)
            } else {
                format!("({})::text AS __t_{}", ident, i)
            }
        })
        .collect::<Vec<_>>()
        .join(", ");
    let tie_order_desc = meta
        .tie_cols
        .iter()
        .map(|(name, _)| format!("{} DESC", escape_pg_ident(name)))
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        "SELECT {}, {} FROM {} WHERE {} IS NOT NULL ORDER BY {} DESC, {} LIMIT 1",
        wm_select, tie_select, fq, wm_id, wm_id, tie_order_desc
    )
}

#[async_trait]
impl StreamingSource for PostgresConnector {
    async fn capture_initial_anchor(
        &self,
        resources: &[ResourceId],
    ) -> Result<Option<serde_json::Value>> {
        if self.is_pgoutput_mode() {
            return Ok(Some(self.capture_pgoutput_initial_anchor(resources).await?));
        }
        let wm_col = self
            .ds
            .extra_config
            .get("watermark_column")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("updated_at")
            .to_string();
        let configured_tie_cols: Vec<String> = match self.ds.extra_config.get("tie_breaker_columns")
        {
            Some(JsonValue::Array(arr)) => arr
                .iter()
                .filter_map(|v| v.as_str().map(str::trim).filter(|s| !s.is_empty()))
                .map(str::to_string)
                .collect(),
            Some(JsonValue::String(s)) => s
                .split(',')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
                .collect(),
            _ => Vec::new(),
        };

        let client = self.connect().await?;
        self.apply_statement_timeout(&client).await?;
        let mut anchors: BTreeMap<String, JsonValue> = BTreeMap::new();
        for res in resources {
            let ts = self.introspect_schema(res).await?;
            let meta = resolve_pg_stream_meta(res, &ts, &wm_col, &configured_tie_cols)?;
            let schema = self.resolve_schema(res);
            let fq = format!("{}.{}", escape_pg_ident(&schema), escape_pg_ident(&res.name));
            let sql = build_pg_anchor_sql(&fq, &meta);
            let is_ts_wm = matches!(meta.wm_cast.as_ref(), "timestamp" | "timestamptz");
            if is_ts_wm {
                let row = client.query_one(&sql, &[]).await?;
                let wm: String = row.get(0);
                anchors.insert(res.canonical_key(), serde_json::json!({ "wm": wm }));
            } else if let Some(row) = client.query_opt(&sql, &[]).await? {
                if let Ok(Some(wm)) = row.try_get::<_, Option<String>>(0) {
                    let mut ties = Vec::with_capacity(meta.tie_cols.len());
                    for idx in 0..meta.tie_cols.len() {
                        if let Ok(Some(v)) = row.try_get::<_, Option<String>>(1 + idx) {
                            ties.push(v);
                        }
                    }
                    anchors.insert(
                        res.canonical_key(),
                        serde_json::json!({ "wm": wm, "ties": ties }),
                    );
                }
            }
        }
        if anchors.is_empty() {
            Ok(None)
        } else {
            Ok(Some(serde_json::to_value(anchors)?))
        }
    }

    async fn run_stream(
        &self,
        resources: &[ResourceId],
        initial_offset: Option<serde_json::Value>,
        on_message: &mut StreamCallback<'_>,
        mut stop_rx: watch::Receiver<bool>,
    ) -> Result<()> {
        if self.is_pgoutput_mode() {
            return self
                .run_pgoutput_stream(resources, initial_offset, on_message, stop_rx)
                .await;
        }
        let wm_col = self
            .ds
            .extra_config
            .get("watermark_column")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("updated_at")
            .to_string();
        let poll_secs = parse_pg_u64_extra(&self.ds.extra_config, "poll_interval_secs", 5).max(1);
        let lookback_secs = parse_pg_u64_extra(&self.ds.extra_config, "watermark_lookback_secs", 0);
        let configured_tie_cols: Vec<String> = match self.ds.extra_config.get("tie_breaker_columns")
        {
            Some(JsonValue::Array(arr)) => arr
                .iter()
                .filter_map(|v| v.as_str().map(str::trim).filter(|s| !s.is_empty()))
                .map(str::to_string)
                .collect(),
            Some(JsonValue::String(s)) => s
                .split(',')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
                .collect(),
            _ => Vec::new(),
        };

        let mut watermarks = parse_pg_initial_offsets(initial_offset)?;
        let initial_client = self.connect().await?;
        self.apply_statement_timeout(&initial_client).await?;
        let mut client_opt = Some(initial_client);

        let mut table_metas: BTreeMap<String, PgStreamMeta> = BTreeMap::new();
        for res in resources {
            let ts = self.introspect_schema(res).await?;
            let meta = resolve_pg_stream_meta(res, &ts, &wm_col, &configured_tie_cols)?;
            table_metas.insert(res.canonical_key(), meta);
        }

        const PAGE_LIMIT: usize = 5_000;
        const MAX_SEEN_WINDOW: usize = 50_000;
        const MAX_CONSECUTIVE_RECONNECT_FAILURES: u32 = 20;
        let mut page_cursors: BTreeMap<String, PgStreamCursor> = BTreeMap::new();
        let mut seen_lookback: BTreeMap<String, PgLookbackDedup> = BTreeMap::new();
        let mut reconnect_backoff_secs: u64 = 1;
        let mut consecutive_reconnect_failures: u32 = 0;

        while !*stop_rx.borrow() {
            if client_opt.as_ref().is_none_or(|c| c.is_closed()) {
                client_opt = None;
                match self.connect().await {
                    Ok(new_client) => {
                        if let Err(e) = self.apply_statement_timeout(&new_client).await {
                            consecutive_reconnect_failures += 1;
                            if is_pg_fatal_connect_error(&e)
                                || consecutive_reconnect_failures >= MAX_CONSECUTIVE_RECONNECT_FAILURES
                            {
                                return Err(anyhow!(
                                    "PostgreSQL stream reconnect aborted after {} failures: {}",
                                    consecutive_reconnect_failures,
                                    e
                                ));
                            }
                            warn!(
                                "PostgreSQL stream SET statement_timeout failed after reconnect (attempt {}/{}): {}; retrying in {}s",
                                consecutive_reconnect_failures,
                                MAX_CONSECUTIVE_RECONNECT_FAILURES,
                                e,
                                reconnect_backoff_secs
                            );
                            tokio::select! {
                                _ = tokio::time::sleep(Duration::from_secs(reconnect_backoff_secs)) => {}
                                changed = stop_rx.changed() => {
                                    if changed.is_err() || *stop_rx.borrow() {
                                        break;
                                    }
                                }
                            }
                            reconnect_backoff_secs = (reconnect_backoff_secs * 2).min(30);
                            continue;
                        }
                        client_opt = Some(new_client);
                        reconnect_backoff_secs = 1;
                        consecutive_reconnect_failures = 0;
                    }
                    Err(e) => {
                        consecutive_reconnect_failures += 1;
                        if is_pg_fatal_connect_error(&e) {
                            return Err(anyhow!(
                                "FATAL_POLICY_ERROR: PostgreSQL stream permanent connection/auth failure: {}",
                                e
                            ));
                        }
                        if consecutive_reconnect_failures >= MAX_CONSECUTIVE_RECONNECT_FAILURES {
                            return Err(anyhow!(
                                "PostgreSQL stream reconnect failed {} consecutive times: {}",
                                consecutive_reconnect_failures,
                                e
                            ));
                        }
                        warn!(
                            "PostgreSQL stream reconnect failed (attempt {}/{}): {}; retrying in {}s",
                            consecutive_reconnect_failures,
                            MAX_CONSECUTIVE_RECONNECT_FAILURES,
                            e,
                            reconnect_backoff_secs
                        );
                        tokio::select! {
                            _ = tokio::time::sleep(Duration::from_secs(reconnect_backoff_secs)) => {}
                            changed = stop_rx.changed() => {
                                if changed.is_err() || *stop_rx.borrow() {
                                    break;
                                }
                            }
                        }
                        reconnect_backoff_secs = (reconnect_backoff_secs * 2).min(30);
                        continue;
                    }
                }
            }
            let client = client_opt.as_ref().unwrap();
            let mut hit_page_limit = false;
            for res in resources {
                if *stop_rx.borrow() {
                    break;
                }
                let schema = self.resolve_schema(res);
                let fq = format!("{}.{}", escape_pg_ident(&schema), escape_pg_ident(&res.name));
                let key = res.canonical_key();
                let meta = &table_metas[&key];
                let in_pagination = page_cursors.contains_key(&key);
                let active_cursor = if in_pagination {
                    page_cursors.get(&key)
                } else {
                    watermarks.get(&key)
                };
                let overflow_floor = seen_lookback.get(&key).and_then(|s| s.overflow_floor());
                let (sql, params_owned) = build_pg_stream_query_with_floor(
                    &fq,
                    meta,
                    active_cursor,
                    lookback_secs,
                    overflow_floor,
                    in_pagination,
                    PAGE_LIMIT,
                );
                let param_refs: Vec<&(dyn ToSql + Sync)> = params_owned
                    .iter()
                    .map(|s| s as &(dyn ToSql + Sync))
                    .collect();
                let rows = tokio::time::timeout(self.timeout, client.query(&sql, &param_refs))
                    .await
                    .map_err(|_| {
                        anyhow!(
                            "PostgreSQL stream poll query timed out on {} after {}s",
                            res,
                            self.timeout.as_secs()
                        )
                    })??;
                let page_full = rows.len() >= PAGE_LIMIT;
                if page_full {
                    hit_page_limit = true;
                }

                let use_lookback_dedup = lookback_secs > 0
                    && matches!(meta.wm_cast.as_ref(), "timestamp" | "timestamptz");
                let seen_set = seen_lookback
                    .entry(key.clone())
                    .or_insert_with(|| PgLookbackDedup::new(MAX_SEEN_WINDOW));

                let mut latest_cursor: Option<PgStreamCursor> = None;
                let now_ms = Utc::now().timestamp_millis();
                for r in rows {
                    let wm_text: Option<String> = r.try_get(meta.num_data_cols).ok().flatten();
                    let mut tie_vals = Vec::with_capacity(meta.tie_cols.len());
                    for t_idx in 0..meta.tie_cols.len() {
                        if let Ok(Some(v)) = r.try_get::<_, Option<String>>(meta.num_data_cols + 1 + t_idx) {
                            tie_vals.push(v);
                        }
                    }
                    if let Some(ref wm_val) = wm_text {
                        latest_cursor = Some(PgStreamCursor {
                            wm: wm_val.clone(),
                            ties: tie_vals.clone(),
                        });
                        if use_lookback_dedup
                            && !seen_set.insert(wm_val.clone(), tie_vals.clone())
                        {
                            continue;
                        }
                    }
                    let mut names = Vec::with_capacity(meta.num_data_cols);
                    let mut vals = Vec::with_capacity(meta.num_data_cols);
                    for i in 0..meta.num_data_cols {
                        names.push(r.columns()[i].name().to_string());
                        vals.push(pg_row_cell(&r, i)?);
                    }
                    let rec = RowRecord {
                        columns: names,
                        values: vals,
                    };
                    on_message(StreamMessage::Change(ChangeEvent {
                        source_db: res.namespace.clone(),
                        source_table: res.name.clone(),
                        op: DmlOp::Insert,
                        row: rec,
                        before_row: None,
                        event_ts_ms: now_ms,
                        read_ts_ms: now_ms,
                    }))
                    .await?;
                }
                if let Some(cur) = latest_cursor {
                    if page_full {
                        page_cursors.insert(key.clone(), cur.clone());
                    } else {
                        page_cursors.remove(&key);
                    }
                    let should_advance = should_advance_pg_watermark(
                        watermarks.get(&key),
                        &cur,
                        use_lookback_dedup,
                        meta,
                    );
                    if should_advance {
                        if use_lookback_dedup {
                            if let Some(PgTimestampOrder::Finite(max_dt)) =
                                parse_pg_timestamp_comparable(&cur.wm)
                            {
                                let cutoff = PgTimestampOrder::Finite(
                                    max_dt - chrono::Duration::seconds(lookback_secs as i64 + 1),
                                );
                                seen_set.prune_before(cutoff);
                            }
                        }
                        watermarks.insert(key, cur);
                        let serialized: BTreeMap<String, JsonValue> = watermarks
                            .iter()
                            .map(|(k, c)| {
                                let mut obj = serde_json::json!({
                                    "wm": c.wm,
                                    "ties": c.ties,
                                });
                                if c.ties.len() == 1 {
                                    obj["tie"] = JsonValue::String(c.ties[0].clone());
                                }
                                (k.clone(), obj)
                            })
                            .collect();
                        on_message(StreamMessage::Offset(serde_json::to_value(&serialized)?))
                            .await?;
                    }
                } else {
                    page_cursors.remove(&key);
                }
            }
            on_message(StreamMessage::Heartbeat {
                ts_ms: Utc::now().timestamp_millis(),
            })
            .await?;
            if !hit_page_limit {
                tokio::select! {
                    _ = tokio::time::sleep(Duration::from_secs(poll_secs)) => {}
                    changed = stop_rx.changed() => {
                        if changed.is_err() || *stop_rx.borrow() {
                            break;
                        }
                    }
                }
            }
        }
        Ok(())
    }
}
