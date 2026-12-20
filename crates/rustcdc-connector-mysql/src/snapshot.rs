use crate::client::{mysql_value_to_cell_with_opts, MysqlClient};
use anyhow::{anyhow, Result};
use mysql_async::prelude::*;
use mysql_async::{Row, Value};
use tracing::{info, warn};
use rustcdc_protocol::{RowRecord, SnapshotPlanBounds};
use rustcdc_schema::TableSchema;

const TARGET_SQL_PAGE_BYTES: u64 = 16 * 1024 * 1024;
const TARGET_CHUNK_BYTES: u64 = 64 * 1024 * 1024;
const MIN_WIDE_PAGE_ROWS: usize = 50;
const MIN_WIDE_CHUNK_ROWS: usize = 200;
const MAX_BATCH_BYTES: usize = 16 * 1024 * 1024;

#[derive(Debug, Clone)]
pub struct SnapshotChunkPlan {
    pub chunk_id: u64,
    pub pk_column: Option<String>,
    pub lower_inclusive: Option<String>,
    pub upper_exclusive: Option<String>,
    /// When true, `upper_exclusive` is treated as closed inclusive (`<= max_id`), avoiding
    /// `u64::MAX + 1` / `i64::MAX + 1` DECIMAL promotion that disables PK indexes in MySQL.
    pub upper_inclusive: bool,
    /// When true, scans rows where `pk_column IS NULL` (nullable `split_pk_override`).
    pub is_null_only: bool,
    pub is_numeric_range: bool,
    pub custom_where: Option<String>,
    /// Constant leading PK prefix predicates (`(col, int_value)`) peeled off on constant-prefix
    /// composite PKs (e.g. `source_id = 1` on `PK(source_id, source_row_id)`).
    pub prefix_eq: Vec<(String, String)>,
    /// Ordered PK columns for parallel sampled non-integer keyset chunks.
    pub keyset_pk_columns: Vec<String>,
    /// Exclusive lower bound tuple `(k1, k2, ...) > lower` for parallel keyset chunks.
    pub keyset_lower_exclusive: Option<Vec<String>>,
    /// Inclusive upper bound tuple `(k1, k2, ...) <= upper` for parallel keyset chunks.
    pub keyset_upper_inclusive: Option<Vec<String>>,
    /// Runtime hint from `information_schema.tables.avg_row_length` (not persisted in frozen plan)
    /// used to cap per-query `LIMIT` on ultra-wide / LOB tables.
    pub avg_row_bytes: u64,
}

impl SnapshotChunkPlan {
    pub fn is_keyset_range(&self) -> bool {
        !self.keyset_pk_columns.is_empty()
            && (self.keyset_lower_exclusive.is_some() || self.keyset_upper_inclusive.is_some())
    }
}

/// Caps per-SQL-page `LIMIT` using `information_schema.tables.avg_row_length` so ultra-wide /
/// LOB tables (e.g. 100 KB–470 KB/row) stay near ~16 MiB per query instead of buffering GBs.
/// Normal tables (<= ~1.6 KB/row) retain the full `requested_limit` untouched.
pub fn compute_effective_page_limit(requested_limit: usize, avg_row_bytes: u64) -> usize {
    let clamped = requested_limit.clamp(1, 50_000);
    if avg_row_bytes == 0 {
        return clamped;
    }
    let byte_cap = (TARGET_SQL_PAGE_BYTES / avg_row_bytes)
        .clamp(MIN_WIDE_PAGE_ROWS as u64, 50_000) as usize;
    clamped.min(byte_cap)
}

/// Caps logical chunk target rows by a 64 MiB byte budget on wide tables so a 30 GB / 67k-row
/// LOB table splits into ~335 parallel chunks instead of 3 giant 10 GB chunks.
pub(crate) fn compute_effective_chunk_size(
    requested_chunk_size: usize,
    avg_row_bytes: u64,
) -> usize {
    let base = requested_chunk_size.max(1);
    if avg_row_bytes == 0 {
        return base;
    }
    let byte_cap = (TARGET_CHUNK_BYTES / avg_row_bytes)
        .clamp(MIN_WIDE_CHUNK_ROWS as u64, base as u64) as usize;
    base.min(byte_cap)
}

fn is_mysql_integer_type(dt: &str) -> bool {
    matches!(
        dt,
        "tinyint" | "smallint" | "mediumint" | "int" | "integer" | "bigint"
    )
}

async fn fetch_mysql_min_max(
    conn: &mut mysql_async::Conn,
    is_ob: bool,
    db: &str,
    tbl: &str,
    col: &str,
    prefix_sql: Option<&str>,
    where_str: Option<&str>,
) -> Result<(Option<i128>, Option<i128>)> {
    let mut conds: Vec<String> = Vec::new();
    if let Some(w) = where_str {
        conds.push(format!("({})", w));
    }
    if let Some(p) = prefix_sql {
        conds.push(p.to_string());
    }
    let col_esc = col.replace('`', "``");
    let db_esc = db.replace('`', "``");
    let tbl_esc = tbl.replace('`', "``");
    if is_ob {
        // OceanBase does not push down `SELECT MIN(pk), MAX(pk)` to two index range scans,
        // often triggering a full table scan. Use two O(log N) ORDER BY ... LIMIT 1 probes
        // (mirroring DataX SingleTableSplitUtil.java:305-319).
        conds.push(format!("`{}` IS NOT NULL", col_esc));
        let where_clause = format!(" WHERE {}", conds.join(" AND "));
        let min_sql = format!(
            "SELECT `{}` FROM `{}`.`{}`{} ORDER BY `{}` ASC LIMIT 1",
            col_esc, db_esc, tbl_esc, where_clause, col_esc
        );
        let max_sql = format!(
            "SELECT `{}` FROM `{}`.`{}`{} ORDER BY `{}` DESC LIMIT 1",
            col_esc, db_esc, tbl_esc, where_clause, col_esc
        );
        let min_row: Option<Row> = conn.query_first(&min_sql).await?;
        let max_row: Option<Row> = conn.query_first(&max_sql).await?;
        return Ok((
            min_row.and_then(|r| val_to_i128(r.as_ref(0))),
            max_row.and_then(|r| val_to_i128(r.as_ref(0))),
        ));
    }
    let mut s = format!(
        "SELECT MIN(`{}`), MAX(`{}`) FROM `{}`.`{}`",
        col_esc, col_esc, db_esc, tbl_esc
    );
    if !conds.is_empty() {
        s.push_str(" WHERE ");
        s.push_str(&conds.join(" AND "));
    }
    let row: Option<Row> = conn.query_first(&s).await?;
    Ok(match row {
        Some(r) => (val_to_i128(r.as_ref(0)), val_to_i128(r.as_ref(1))),
        None => (None, None),
    })
}

/// Deterministically rebuilds snapshot chunk plans from frozen `SnapshotPlanBounds` so
/// restarts and cross-node failovers always map every `chunk_id` to the exact same PK slice.
/// Supports:
/// - Parallel sampled non-integer keyset bounds (`keyset_split_points`)
/// - Sampled skewed/Snowflake integer split points (`split_points`)
/// - Standard equal-width integer range bounds (`min_id`, `max_id`, `step`), with optional `prefix_eq`
pub fn build_mysql_chunks_from_bounds(
    bounds: &SnapshotPlanBounds,
    base_where: Option<String>,
) -> Result<Vec<SnapshotChunkPlan>> {
    // 1. Parallel sampled non-integer keyset chunks: (-inf, p0], (p0, p1], ..., (p_{k-1}, +inf)
    if !bounds.keyset_split_points.is_empty() {
        if bounds.keyset_pk_columns.is_empty() {
            return Err(anyhow!(
                "invalid frozen keyset snapshot bounds: keyset_pk_columns is empty"
            ));
        }
        let pk_len = bounds.keyset_pk_columns.len();
        for pt in &bounds.keyset_split_points {
            if pt.len() != pk_len {
                return Err(anyhow!(
                    "invalid frozen keyset split point len {} != pk len {}",
                    pt.len(),
                    pk_len
                ));
            }
        }
        let k = bounds.keyset_split_points.len();
        let mut chunks = Vec::with_capacity(k + 1);
        for i in 0..=k {
            let lower = if i == 0 {
                None
            } else {
                Some(bounds.keyset_split_points[i - 1].clone())
            };
            let upper = if i == k {
                None
            } else {
                Some(bounds.keyset_split_points[i].clone())
            };
            chunks.push(SnapshotChunkPlan {
                chunk_id: i as u64,
                pk_column: Some(bounds.keyset_pk_columns[0].clone()),
                lower_inclusive: None,
                upper_exclusive: None,
                upper_inclusive: false,
                is_null_only: false,
                is_numeric_range: false,
                custom_where: base_where.clone(),
                prefix_eq: Vec::new(),
                keyset_pk_columns: bounds.keyset_pk_columns.clone(),
                keyset_lower_exclusive: lower,
                keyset_upper_inclusive: upper,
                avg_row_bytes: 0,
            });
        }
        return Ok(chunks);
    }

    // 2. Sampled integer split points `[b0, b1, ..., bk]` -> `[b0, b1)`, ..., `[b_{k-1}, bk]`
    if !bounds.split_points.is_empty() {
        if bounds.split_points.len() < 2 {
            return Err(anyhow!(
                "invalid frozen snapshot split_points: need at least 2 points"
            ));
        }
        let mut pts: Vec<i128> = Vec::with_capacity(bounds.split_points.len());
        for raw in &bounds.split_points {
            let v: i128 = raw
                .trim()
                .parse()
                .map_err(|_| anyhow!("invalid frozen snapshot split point: {}", raw))?;
            if let Some(&prev) = pts.last() {
                if v < prev {
                    return Err(anyhow!(
                        "frozen snapshot split_points not ascending: {} < {}",
                        v,
                        prev
                    ));
                }
            }
            pts.push(v);
        }
        let n_chunks = pts.len() - 1;
        let mut chunks = Vec::with_capacity(n_chunks);
        for i in 0..n_chunks {
            let is_last = i + 1 == n_chunks;
            chunks.push(SnapshotChunkPlan {
                chunk_id: i as u64,
                pk_column: Some(bounds.pk_column.clone()),
                lower_inclusive: Some(pts[i].to_string()),
                upper_exclusive: Some(pts[i + 1].to_string()),
                upper_inclusive: is_last,
                is_null_only: false,
                is_numeric_range: true,
                custom_where: base_where.clone(),
                prefix_eq: bounds.prefix_eq.clone(),
                keyset_pk_columns: Vec::new(),
                keyset_lower_exclusive: None,
                keyset_upper_inclusive: None,
                avg_row_bytes: 0,
            });
        }
        return Ok(chunks);
    }

    // 3. Classic equal-width integer range bounds
    let min_id: i128 = bounds
        .min_id
        .trim()
        .parse()
        .map_err(|_| anyhow!("invalid frozen snapshot min_id: {}", bounds.min_id))?;
    let max_id: i128 = bounds
        .max_id
        .trim()
        .parse()
        .map_err(|_| anyhow!("invalid frozen snapshot max_id: {}", bounds.max_id))?;
    let step: i128 = bounds
        .step
        .trim()
        .parse()
        .map_err(|_| anyhow!("invalid frozen snapshot step: {}", bounds.step))?;
    if step <= 0 || min_id > max_id {
        return Err(anyhow!(
            "invalid frozen snapshot bounds min={} max={} step={}",
            min_id,
            max_id,
            step
        ));
    }

    let mut chunks = Vec::new();
    let mut cur = min_id;
    let mut cid = 0u64;
    while cur <= max_id {
        let next_raw = cur.saturating_add(step);
        let is_last = next_raw > max_id;
        chunks.push(SnapshotChunkPlan {
            chunk_id: cid,
            pk_column: Some(bounds.pk_column.clone()),
            lower_inclusive: Some(cur.to_string()),
            upper_exclusive: Some(if is_last {
                max_id.to_string()
            } else {
                next_raw.to_string()
            }),
            upper_inclusive: is_last,
            is_null_only: false,
            is_numeric_range: true,
            custom_where: base_where.clone(),
            prefix_eq: bounds.prefix_eq.clone(),
            keyset_pk_columns: Vec::new(),
            keyset_lower_exclusive: None,
            keyset_upper_inclusive: None,
            avg_row_bytes: 0,
        });
        cid += 1;
        if is_last || next_raw <= cur {
            break;
        }
        cur = next_raw;
    }
    Ok(chunks)
}

fn format_integer_prefix_eq_sql(prefix_eq: &[(String, String)]) -> Result<Option<String>> {
    if prefix_eq.is_empty() {
        return Ok(None);
    }
    let mut parts = Vec::with_capacity(prefix_eq.len());
    for (col, val) in prefix_eq {
        let num: i128 = val
            .trim()
            .parse()
            .map_err(|_| anyhow!("invalid integer prefix_eq value `{}` for `{}`", val, col))?;
        parts.push(format!("`{}` = {}", col.replace('`', "``"), num));
    }
    Ok(Some(parts.join(" AND ")))
}

#[allow(clippy::too_many_arguments)]
async fn sample_integer_pk_split_points(
    conn: &mut mysql_async::Conn,
    database: &str,
    table: &str,
    pk_name: &str,
    prefix_eq: &[(String, String)],
    min_id: i128,
    max_id: i128,
    est_rows: u64,
    eff_chunk_size: usize,
) -> Result<Vec<String>> {
    const MAX_SAMPLED_CHUNKS: usize = 64;
    let desired_chunks = (est_rows / (eff_chunk_size as u64).max(1))
        .clamp(8, MAX_SAMPLED_CHUNKS as u64) as usize;
    let stride = (est_rows / desired_chunks as u64).max(eff_chunk_size as u64);
    let db_esc = database.replace('`', "``");
    let tbl_esc = table.replace('`', "``");
    let pk_esc = pk_name.replace('`', "``");
    let prefix_sql = format_integer_prefix_eq_sql(prefix_eq)?;

    let mut points: Vec<i128> = Vec::with_capacity(desired_chunks + 2);
    points.push(min_id);
    let mut cur = min_id;

    for _ in 0..MAX_SAMPLED_CHUNKS {
        let where_clause = match prefix_sql.as_deref() {
            Some(p) => format!("{} AND `{}` > {}", p, pk_esc, cur),
            None => format!("`{}` > {}", pk_esc, cur),
        };
        let probe_sql = format!(
            "SELECT `{}` FROM `{}`.`{}` WHERE {} ORDER BY `{}` ASC LIMIT 1 OFFSET {}",
            pk_esc, db_esc, tbl_esc, where_clause, pk_esc, stride
        );
        let row: Option<Row> = conn.query_first(&probe_sql).await?;
        let Some(mut next_id) = row.and_then(|r| val_to_i128(r.as_ref(0))) else {
            break;
        };
        if next_id <= cur {
            let jump_sql = format!(
                "SELECT `{}` FROM `{}`.`{}` WHERE {} ORDER BY `{}` ASC LIMIT 1",
                pk_esc, db_esc, tbl_esc, where_clause, pk_esc
            );
            let jump_row: Option<Row> = conn.query_first(&jump_sql).await?;
            let Some(jumped) = jump_row.and_then(|r| val_to_i128(r.as_ref(0))) else {
                break;
            };
            if jumped <= cur {
                break;
            }
            next_id = jumped;
        }
        if next_id >= max_id {
            break;
        }
        points.push(next_id);
        cur = next_id;
    }
    if points.last().copied() != Some(max_id) {
        points.push(max_id);
    }
    Ok(points.into_iter().map(|v| v.to_string()).collect())
}

async fn sample_keyset_pk_split_points(
    conn: &mut mysql_async::Conn,
    schema: &TableSchema,
    pk_cols: &[String],
    est_rows: u64,
) -> Result<Vec<Vec<String>>> {
    const MAX_KEYSET_PROBES: usize = 31;
    let desired_chunks = (est_rows / 100_000).clamp(4, (MAX_KEYSET_PROBES + 1) as u64) as usize;
    let stride = (est_rows / desired_chunks as u64).max(50_000);
    let pk_refs: Vec<&str> = pk_cols.iter().map(String::as_str).collect();
    let pk_schemas: Vec<Option<rustcdc_schema::ColumnSchema>> = pk_cols
        .iter()
        .map(|c| schema.column(c).cloned())
        .collect();
    let select_list = pk_cols
        .iter()
        .map(|c| format!("`{}`", c.replace('`', "``")))
        .collect::<Vec<_>>()
        .join(", ");
    let order_by = pk_cols
        .iter()
        .map(|c| format!("`{}` ASC", c.replace('`', "``")))
        .collect::<Vec<_>>()
        .join(", ");
    let db_esc = schema.database.replace('`', "``");
    let tbl_esc = schema.table.replace('`', "``");

    let first_sql = format!(
        "SELECT {} FROM `{}`.`{}` ORDER BY {} LIMIT 1 OFFSET {}",
        select_list, db_esc, tbl_esc, order_by, stride
    );
    let gt_pred = if pk_refs.len() == 1 {
        let ph = mysql_keyset_placeholder(pk_schemas.first().and_then(|s| s.as_ref()));
        format!("`{}` > {}", pk_refs[0].replace('`', "``"), ph)
    } else {
        build_composite_keyset_or_predicate_with_schemas(&pk_refs, &pk_schemas, None)
    };
    let next_sql = format!(
        "SELECT {} FROM `{}`.`{}` WHERE {} ORDER BY {} LIMIT 1 OFFSET {}",
        select_list, db_esc, tbl_esc, gt_pred, order_by, stride
    );

    let mut split_points: Vec<Vec<String>> = Vec::with_capacity(desired_chunks);
    let mut prev_raw: Option<Vec<Value>> = None;

    for _ in 0..MAX_KEYSET_PROBES {
        let row: Option<Row> = match prev_raw.as_ref() {
            None => conn.exec_first(&first_sql, mysql_async::Params::Empty).await?,
            Some(cur) if cur.len() == 1 => {
                conn.exec_first(&next_sql, mysql_async::Params::Positional(cur.clone()))
                    .await?
            }
            Some(cur) => {
                conn.exec_first(
                    &next_sql,
                    mysql_async::Params::Positional(build_composite_keyset_or_params(cur, None)),
                )
                .await?
            }
        };
        let Some(r) = row else {
            break;
        };
        let mut raw_tuple = Vec::with_capacity(pk_cols.len());
        let mut str_tuple = Vec::with_capacity(pk_cols.len());
        let mut ok = true;
        for i in 0..pk_cols.len() {
            match r.as_ref(i) {
                Some(v) if !matches!(v, Value::NULL) => {
                    raw_tuple.push(v.clone());
                    if let Some(s) = raw_mysql_value_to_cursor_string(v) {
                        str_tuple.push(s);
                    } else {
                        ok = false;
                        break;
                    }
                }
                _ => {
                    ok = false;
                    break;
                }
            }
        }
        if !ok {
            break;
        }
        if prev_raw.as_ref() == Some(&raw_tuple) || split_points.last() == Some(&str_tuple) {
            break;
        }
        split_points.push(str_tuple);
        prev_raw = Some(raw_tuple);
    }

    Ok(split_points)
}

/// Plans lock-free incremental snapshot chunks for a MySQL table.
/// - For integer primary/split keys: computes [MIN, MAX] and splits into even `chunk_size` slices
///   (with wide-table byte budgeting, composite-PK anti-collapse, constant-prefix drill-down, and
///   adaptive covering-index sampling on severely skewed / Snowflake-ID tables).
/// - For large non-integer PK tables: samples disjoint parallel keyset split points.
/// - For small non-integer PK or keyless tables: falls back cleanly to a single cursor chunk.
pub async fn plan_mysql_chunks(
    client: &MysqlClient,
    schema: &TableSchema,
    split_pk_override: Option<&str>,
    where_clause: Option<&str>,
    chunk_size: usize,
) -> Result<(Vec<SnapshotChunkPlan>, u64)> {
    let (chunks, est_rows, _) = plan_mysql_chunks_with_bounds(
        client,
        schema,
        split_pk_override,
        where_clause,
        chunk_size,
        None,
    )
    .await?;
    Ok((chunks, est_rows))
}

/// Plans lock-free snapshot chunks while honoring frozen `existing_bounds` when resuming an
/// interrupted snapshot so `completed_chunks` indices never drift if `MAX(pk)` grows.
pub async fn plan_mysql_chunks_with_bounds(
    client: &MysqlClient,
    schema: &TableSchema,
    split_pk_override: Option<&str>,
    where_clause: Option<&str>,
    chunk_size: usize,
    existing_bounds: Option<&SnapshotPlanBounds>,
) -> Result<(Vec<SnapshotChunkPlan>, u64, Option<SnapshotPlanBounds>)> {
    plan_mysql_chunks_with_options(
        client,
        schema,
        split_pk_override,
        where_clause,
        chunk_size,
        existing_bounds,
        true,
    )
    .await
}

/// Plans lock-free snapshot chunks with explicit `use_default_chunk_strategy` toggle:
/// - `true` (default): auto-scales chunk size down under a 64 MiB byte budget on wide LOB tables.
/// - `false` (`use.default.chunk-strategy=false`): honors `chunk_size` verbatim for explicit JM/TM tuning.
pub async fn plan_mysql_chunks_with_options(
    client: &MysqlClient,
    schema: &TableSchema,
    split_pk_override: Option<&str>,
    where_clause: Option<&str>,
    chunk_size: usize,
    existing_bounds: Option<&SnapshotPlanBounds>,
    use_default_chunk_strategy: bool,
) -> Result<(Vec<SnapshotChunkPlan>, u64, Option<SnapshotPlanBounds>)> {
    let base_where = where_clause
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from);

    let mut conn = client.get_initialized_conn().await?;
    let tbl_stats: Option<(u64, u64)> = conn
        .exec_first(
            "SELECT COALESCE(table_rows, 0), COALESCE(avg_row_length, 0) \
             FROM information_schema.tables \
             WHERE table_schema = ? AND table_name = ?",
            (&schema.database, &schema.table),
        )
        .await?;
    let (approx_rows, avg_row_bytes) = tbl_stats.unwrap_or((0, 0));

    let mut stats_stale_fallback = false;
    let est_rows = if base_where.is_none() {
        if approx_rows > 0 {
            approx_rows
        } else {
            // Freshly populated tables can report table_rows=0 before InnoDB stats refresh.
            // Probe a bounded count (LIMIT 100001) so small snowflake-ID tables get an accurate row
            // count instead of exploding into 4,000 chunks, while huge tables avoid full COUNT(*).
            const PROBE_LIMIT: u64 = 100_000;
            let probed: Option<u64> = conn
                .query_first(format!(
                    "SELECT COUNT(*) FROM (SELECT 1 FROM `{}`.`{}` LIMIT {}) AS _xsync_probe",
                    schema.database.replace('`', "``"),
                    schema.table.replace('`', "``"),
                    PROBE_LIMIT + 1
                ))
                .await?;
            let cnt = probed.unwrap_or(0);
            if cnt > PROBE_LIMIT {
                stats_stale_fallback = true;
                cnt
            } else {
                cnt
            }
        }
    } else {
        client
            .count_rows(&schema.database, &schema.table, base_where.as_deref())
            .await?
            .max(0) as u64
    };

    if let Some(bounds) = existing_bounds {
        let valid_frozen = if !bounds.keyset_split_points.is_empty() {
            !bounds.keyset_pk_columns.is_empty()
                && bounds
                    .keyset_pk_columns
                    .iter()
                    .all(|c| schema.column(c).is_some())
        } else {
            schema.column(&bounds.pk_column).is_some()
                && bounds
                    .prefix_eq
                    .iter()
                    .all(|(c, _)| schema.column(c).is_some())
        };
        if valid_frozen {
            if let Ok(mut chunks) = build_mysql_chunks_from_bounds(bounds, base_where.clone()) {
                for ch in &mut chunks {
                    ch.avg_row_bytes = avg_row_bytes;
                }
                if bounds.keyset_split_points.is_empty()
                    && schema
                        .column(&bounds.pk_column)
                        .is_some_and(|pk_col| pk_col.nullable)
                {
                    let cid = chunks.len() as u64;
                    chunks.push(SnapshotChunkPlan {
                        chunk_id: cid,
                        pk_column: Some(bounds.pk_column.clone()),
                        lower_inclusive: None,
                        upper_exclusive: None,
                        upper_inclusive: false,
                        is_null_only: true,
                        is_numeric_range: false,
                        custom_where: base_where.clone(),
                        prefix_eq: bounds.prefix_eq.clone(),
                        keyset_pk_columns: Vec::new(),
                        keyset_lower_exclusive: None,
                        keyset_upper_inclusive: None,
                        avg_row_bytes,
                    });
                }
                info!(
                    "Reused frozen snapshot plan ({} chunks, avg_row_bytes={}) for MySQL {}.{} (pk={}, split_points={}, keyset_splits={})",
                    chunks.len(),
                    avg_row_bytes,
                    schema.database,
                    schema.table,
                    bounds.pk_column,
                    bounds.split_points.len(),
                    bounds.keyset_split_points.len()
                );
                return Ok((chunks, est_rows, Some(bounds.clone())));
            }
        }
    }

    if est_rows == 0 {
        return Ok((Vec::new(), 0, None));
    }

    let eff_chunk_size = if use_default_chunk_strategy {
        compute_effective_chunk_size(chunk_size, avg_row_bytes)
    } else {
        chunk_size.max(1)
    };
    let override_pk = split_pk_override
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from);
    let chosen_pk = override_pk
        .clone()
        .or_else(|| schema.primary_keys.first().cloned());

    let Some(mut pk_name) = chosen_pk else {
        return Ok((
            vec![SnapshotChunkPlan {
                chunk_id: 0,
                pk_column: None,
                lower_inclusive: None,
                upper_exclusive: None,
                upper_inclusive: false,
                is_null_only: false,
                is_numeric_range: false,
                custom_where: base_where,
                prefix_eq: Vec::new(),
                keyset_pk_columns: Vec::new(),
                keyset_lower_exclusive: None,
                keyset_upper_inclusive: None,
                avg_row_bytes,
            }],
            est_rows,
            None,
        ));
    };

    let pk_col_schema = schema.column(&pk_name);
    let mut pk_nullable = pk_col_schema.map(|c| c.nullable).unwrap_or(false);
    let is_int_pk = pk_col_schema
        .map(|c| is_mysql_integer_type(c.data_type.as_str()))
        .unwrap_or(false);

    if !is_int_pk {
        // Large non-integer PK tables (e.g. 6M-row `VARCHAR+BIGINT` or 3M-row `VARCHAR` PK):
        // sample disjoint covering-index keyset boundaries so they run across parallel chunk workers.
        if base_where.is_none() && override_pk.is_none() && est_rows >= 200_000 {
            if let Some(pk_cols) = eligible_keyset_pk_columns(schema) {
                match sample_keyset_pk_split_points(&mut conn, schema, &pk_cols, est_rows).await {
                    Ok(split_tuples) if !split_tuples.is_empty() => {
                        let bounds = SnapshotPlanBounds {
                            pk_column: pk_cols[0].clone(),
                            min_id: String::new(),
                            max_id: String::new(),
                            step: String::new(),
                            prefix_eq: Vec::new(),
                            split_points: Vec::new(),
                            keyset_pk_columns: pk_cols.clone(),
                            keyset_split_points: split_tuples,
                        };
                        let mut chunks =
                            build_mysql_chunks_from_bounds(&bounds, base_where.clone())?;
                        for ch in &mut chunks {
                            ch.avg_row_bytes = avg_row_bytes;
                        }
                        info!(
                            "Planned {} parallel keyset-sampled chunks for MySQL {}.{} (pk={:?}, rows~={}, avg_row_bytes={})",
                            chunks.len(),
                            schema.database,
                            schema.table,
                            pk_cols,
                            est_rows,
                            avg_row_bytes
                        );
                        return Ok((chunks, est_rows, Some(bounds)));
                    }
                    Ok(_) => {}
                    Err(e) => {
                        warn!(
                            "Keyset boundary sampling skipped for {}.{} (falling back to single keyset stream): {}",
                            schema.database, schema.table, e
                        );
                    }
                }
            }
        }
        return Ok((
            vec![SnapshotChunkPlan {
                chunk_id: 0,
                pk_column: Some(pk_name),
                lower_inclusive: None,
                upper_exclusive: None,
                upper_inclusive: false,
                is_null_only: false,
                is_numeric_range: false,
                custom_where: base_where,
                prefix_eq: Vec::new(),
                keyset_pk_columns: Vec::new(),
                keyset_lower_exclusive: None,
                keyset_upper_inclusive: None,
                avg_row_bytes,
            }],
            est_rows,
            None,
        ));
    }

    let (lo, hi) = fetch_mysql_min_max(
        &mut conn,
        client.is_oceanbase(),
        &schema.database,
        &schema.table,
        &pk_name,
        None,
        base_where.as_deref(),
    )
    .await?;

    let (Some(mut min_id), Some(mut max_id)) = (lo, hi) else {
        // Table may contain only rows with `split_pk IS NULL` when split_pk is nullable
        if pk_nullable {
            return Ok((
                vec![SnapshotChunkPlan {
                    chunk_id: 0,
                    pk_column: Some(pk_name),
                    lower_inclusive: None,
                    upper_exclusive: None,
                    upper_inclusive: false,
                    is_null_only: true,
                    is_numeric_range: false,
                    custom_where: base_where,
                    prefix_eq: Vec::new(),
                    keyset_pk_columns: Vec::new(),
                    keyset_lower_exclusive: None,
                    keyset_upper_inclusive: None,
                    avg_row_bytes,
                }],
                est_rows,
                None,
            ));
        }
        return Ok((Vec::new(), 0, None));
    };

    // Constant leading PK prefix drill-down: when a composite PK starts with a single constant
    // column (e.g. `source_id = 1` on `PK(source_id, source_row_id)` with 1.2M rows), peel the
    // constant prefix and slice on the next non-nullable integer PK column to unlock full parallelism.
    let mut prefix_eq: Vec<(String, String)> = Vec::new();
    if override_pk.is_none() && schema.primary_keys.len() >= 2 {
        let mut pk_idx = 0usize;
        while min_id == max_id && pk_idx + 1 < schema.primary_keys.len() {
            let next_pk = &schema.primary_keys[pk_idx + 1];
            let Some(next_col) = schema.column(next_pk) else {
                break;
            };
            if next_col.nullable || !is_mysql_integer_type(next_col.data_type.as_str()) {
                break;
            }
            let mut next_prefix = prefix_eq.clone();
            next_prefix.push((pk_name.clone(), min_id.to_string()));
            let Ok(prefix_sql) = format_integer_prefix_eq_sql(&next_prefix) else {
                break;
            };
            let (dlo, dhi) = fetch_mysql_min_max(
                &mut conn,
                client.is_oceanbase(),
                &schema.database,
                &schema.table,
                next_pk,
                prefix_sql.as_deref(),
                base_where.as_deref(),
            )
            .await?;
            let (Some(next_min), Some(next_max)) = (dlo, dhi) else {
                break;
            };
            prefix_eq = next_prefix;
            pk_name = next_pk.clone();
            pk_nullable = next_col.nullable;
            min_id = next_min;
            max_id = next_max;
            pk_idx += 1;
        }
    }

    let is_composite_pk =
        override_pk.is_none() && schema.primary_keys.len() > prefix_eq.len().saturating_add(1);
    let span = (max_id - min_id).max(0).saturating_add(1);
    let (_target_chunks, step) = compute_snapshot_chunk_step(
        min_id,
        max_id,
        est_rows,
        eff_chunk_size,
        stats_stale_fallback,
        is_composite_pk,
    );

    // Adaptive covering-index sampling for severely skewed / gapped / Snowflake integer PKs
    // (e.g. `span/rows >= 10` such as `oms_delivery_batch_goods`, `ec.aa1_orders`, `sp_apilog_copy1`,
    // `wework_msgtemplate_send_record`), bounded to `est_rows <= 20M` so every `OFFSET` probe stays
    // fast (< ~0.5s) and never triggers a MySQL slow query during planning.
    let mut split_points: Vec<String> = Vec::new();
    let is_pk_aligned = override_pk.is_none()
        && schema
            .primary_keys
            .get(prefix_eq.len())
            .is_some_and(|p| p.eq_ignore_ascii_case(&pk_name));
    let sparsity_ratio = (span as f64) / (est_rows as f64).max(1.0);
    if base_where.is_none()
        && is_pk_aligned
        && (100_000..=20_000_000).contains(&est_rows)
        && sparsity_ratio >= client.even_dist_upper_bound()
    {
        match sample_integer_pk_split_points(
            &mut conn,
            &schema.database,
            &schema.table,
            &pk_name,
            &prefix_eq,
            min_id,
            max_id,
            est_rows,
            eff_chunk_size,
        )
        .await
        {
            Ok(pts) if pts.len() >= 2 => {
                split_points = pts;
            }
            Ok(_) => {}
            Err(e) => {
                warn!(
                    "Adaptive integer PK sampling skipped for {}.{} (falling back to equal-width bounds): {}",
                    schema.database, schema.table, e
                );
            }
        }
    }

    let bounds = SnapshotPlanBounds {
        pk_column: pk_name.clone(),
        min_id: min_id.to_string(),
        max_id: max_id.to_string(),
        step: step.to_string(),
        prefix_eq: prefix_eq.clone(),
        split_points: split_points.clone(),
        keyset_pk_columns: Vec::new(),
        keyset_split_points: Vec::new(),
    };
    let mut chunks = build_mysql_chunks_from_bounds(&bounds, base_where.clone())?;
    for ch in &mut chunks {
        ch.avg_row_bytes = avg_row_bytes;
    }
    if pk_nullable {
        let cid = chunks.len() as u64;
        chunks.push(SnapshotChunkPlan {
            chunk_id: cid,
            pk_column: Some(pk_name.clone()),
            lower_inclusive: None,
            upper_exclusive: None,
            upper_inclusive: false,
            is_null_only: true,
            is_numeric_range: false,
            custom_where: base_where,
            prefix_eq,
            keyset_pk_columns: Vec::new(),
            keyset_lower_exclusive: None,
            keyset_upper_inclusive: None,
            avg_row_bytes,
        });
    }

    info!(
        "Planned {} lock-free chunks for MySQL {}.{} (pk={}, prefix_eq={:?}, sampled_points={}, rows~={}, avg_row_bytes={}, range=[{}..={}])",
        chunks.len(),
        schema.database,
        schema.table,
        pk_name,
        bounds.prefix_eq,
        bounds.split_points.len(),
        est_rows,
        avg_row_bytes,
        min_id,
        max_id
    );
    Ok((chunks, est_rows, Some(bounds)))
}

/// Returns ordered active-suffix `(pk_name, col_idx_in_target_cols)` when a numeric snapshot chunk
/// can safely use intra-chunk primary-key keyset pagination (`ORDER BY pk... ASC LIMIT N`):
/// - Numeric-range chunk (`is_numeric_range && !is_null_only`)
/// - No custom `WHERE` predicate (avoids MySQL optimizer choosing PK scan over a selective secondary index)
/// - All PRIMARY KEY columns are keyset-comparable (per `eligible_keyset_pk_columns`), `prefix_eq`
///   matches the leading PK columns in order, the next PK column matches `plan.pk_column`, and
///   every active-suffix PK column is present in `target_cols`.
pub fn intra_chunk_pk_pagination_columns(
    schema: &TableSchema,
    plan: &SnapshotChunkPlan,
    target_cols: &[String],
) -> Option<Vec<(String, usize)>> {
    if !plan.is_numeric_range || plan.is_null_only {
        return None;
    }
    if plan
        .custom_where
        .as_deref()
        .map(str::trim)
        .is_some_and(|w| !w.is_empty())
    {
        return None;
    }
    let split_pk = plan.pk_column.as_deref()?;
    let eligible_pks = eligible_keyset_pk_columns(schema)?;
    let prefix_len = plan.prefix_eq.len();
    if eligible_pks.len() <= prefix_len {
        return None;
    }
    for (i, (pcol, pval)) in plan.prefix_eq.iter().enumerate() {
        if !eligible_pks[i].eq_ignore_ascii_case(pcol) || pval.trim().parse::<i128>().is_err() {
            return None;
        }
    }
    if !eligible_pks[prefix_len].eq_ignore_ascii_case(split_pk) {
        return None;
    }
    let mut out = Vec::with_capacity(eligible_pks.len() - prefix_len);
    for pk in eligible_pks.into_iter().skip(prefix_len) {
        let idx = target_cols.iter().position(|c| c.eq_ignore_ascii_case(&pk))?;
        out.push((pk, idx));
    }
    Some(out)
}

/// Builds a bounded clustered-index range-page query inside a single-column active integer PK
/// chunk (optionally prefixed with constant leading PK predicates like `source_id = 1`).
#[allow(clippy::too_many_arguments)]
pub(crate) fn build_intra_chunk_pk_page_sql_with_prefix(
    database: &str,
    table: &str,
    select_list: &str,
    prefix_eq: &[(String, String)],
    pk_name: &str,
    lower_bound: i128,
    lower_inclusive: bool,
    upper_bound: i128,
    upper_inclusive: bool,
    page_limit: usize,
) -> Result<String> {
    let pk_esc = pk_name.replace('`', "``");
    let lo_op = if lower_inclusive { ">=" } else { ">" };
    let hi_op = if upper_inclusive { "<=" } else { "<" };
    let prefix_sql = format_integer_prefix_eq_sql(prefix_eq)?;
    let where_expr = match prefix_sql {
        Some(p) => format!(
            "{} AND (`{}` {} {} AND `{}` {} {})",
            p, pk_esc, lo_op, lower_bound, pk_esc, hi_op, upper_bound
        ),
        None => format!(
            "(`{}` {} {} AND `{}` {} {})",
            pk_esc, lo_op, lower_bound, pk_esc, hi_op, upper_bound
        ),
    };
    let mut order_cols: Vec<String> = prefix_eq
        .iter()
        .map(|(c, _)| format!("`{}` ASC", c.replace('`', "``")))
        .collect();
    order_cols.push(format!("`{}` ASC", pk_esc));
    Ok(format!(
        "SELECT {} FROM `{}`.`{}` WHERE {} ORDER BY {} LIMIT {}",
        select_list,
        database.replace('`', "``"),
        table.replace('`', "``"),
        where_expr,
        order_cols.join(", "),
        page_limit.max(1)
    ))
}

#[allow(clippy::too_many_arguments, dead_code)]
pub(crate) fn build_intra_chunk_pk_page_sql(
    database: &str,
    table: &str,
    select_list: &str,
    pk_name: &str,
    lower_bound: i128,
    lower_inclusive: bool,
    upper_bound: i128,
    upper_inclusive: bool,
    page_limit: usize,
) -> String {
    build_intra_chunk_pk_page_sql_with_prefix(
        database,
        table,
        select_list,
        &[],
        pk_name,
        lower_bound,
        lower_inclusive,
        upper_bound,
        upper_inclusive,
        page_limit,
    )
    .expect("empty prefix_eq is infallible")
}

fn mysql_keyset_placeholder(
    col_schema: Option<&rustcdc_schema::ColumnSchema>,
) -> std::borrow::Cow<'static, str> {
    if let Some(cs) = col_schema {
        let dt = cs.data_type.to_ascii_lowercase();
        if matches!(dt.as_str(), "decimal" | "numeric" | "dec" | "fixed") {
            let p = cs.numeric_precision.unwrap_or(65).clamp(1, 65);
            let s = cs.numeric_scale.unwrap_or(0).min(30).min(p);
            return std::borrow::Cow::Owned(format!("CAST(? AS DECIMAL({}, {}))", p, s));
        }
    }
    std::borrow::Cow::Borrowed("?")
}

fn mysql_keyset_value_eq(a: &Value, b: &Value) -> bool {
    if a == b {
        return true;
    }
    match (
        raw_mysql_value_to_cursor_string(a),
        raw_mysql_value_to_cursor_string(b),
    ) {
        (Some(sa), Some(sb)) => sa == sb,
        _ => false,
    }
}

fn mysql_keyset_tuple_eq(a: &[Value], b: &[Value]) -> bool {
    a.len() == b.len()
        && a.iter()
            .zip(b.iter())
            .all(|(va, vb)| mysql_keyset_value_eq(va, vb))
}

/// Builds a lexicographical OR predicate for composite PK cursor advancement:
/// `((k1 = ? AND k2 = ? AND k3 > ?) OR (k1 = ? AND k2 > ?) OR (k1 > ? [AND k1 < ?]))`.
///
/// On MySQL 5.7, expanded OR predicates consistently unlock full composite `key_len` range scans
/// (`type=range`, zero filesort) even on partitioned tables and mixed `VARCHAR + BIGINT` PKs where
/// row constructors `(k1, k2) > (?, ?)` degrade to leading-column-only or `type=index` full scans.
pub(crate) fn build_composite_keyset_or_predicate_with_schemas(
    pk_names: &[&str],
    pk_schemas: &[Option<rustcdc_schema::ColumnSchema>],
    lead_upper_op: Option<&str>,
) -> String {
    debug_assert!(pk_names.len() >= 2);
    let escaped: Vec<String> = pk_names
        .iter()
        .map(|p| format!("`{}`", p.replace('`', "``")))
        .collect();
    let phs: Vec<std::borrow::Cow<'static, str>> = (0..pk_names.len())
        .map(|i| mysql_keyset_placeholder(pk_schemas.get(i).and_then(|s| s.as_ref())))
        .collect();
    let mut branches = Vec::with_capacity(escaped.len());
    for j in (1..escaped.len()).rev() {
        let mut parts = Vec::with_capacity(j + 1);
        for i in 0..j {
            parts.push(format!("{} = {}", escaped[i], phs[i]));
        }
        parts.push(format!("{} > {}", escaped[j], phs[j]));
        branches.push(format!("({})", parts.join(" AND ")));
    }
    if let Some(hi_op) = lead_upper_op {
        branches.push(format!(
            "({} > {} AND {} {} {})",
            escaped[0], phs[0], escaped[0], hi_op, phs[0]
        ));
    } else {
        branches.push(format!("({} > {})", escaped[0], phs[0]));
    }
    format!("({})", branches.join(" OR "))
}

/// Builds `((k1 = ? AND k2 <= ?) OR (k1 < ?))` (and general m-column form) for upper-bounded
/// parallel keyset range chunks on MySQL 5.7/8.0.
#[cfg(test)]
pub(crate) fn build_composite_keyset_le_predicate(pk_names: &[&str]) -> String {
    build_composite_keyset_le_predicate_with_schemas(pk_names, &[])
}

pub(crate) fn build_composite_keyset_le_predicate_with_schemas(
    pk_names: &[&str],
    pk_schemas: &[Option<rustcdc_schema::ColumnSchema>],
) -> String {
    debug_assert!(pk_names.len() >= 2);
    let escaped: Vec<String> = pk_names
        .iter()
        .map(|p| format!("`{}`", p.replace('`', "``")))
        .collect();
    let phs: Vec<std::borrow::Cow<'static, str>> = (0..pk_names.len())
        .map(|i| mysql_keyset_placeholder(pk_schemas.get(i).and_then(|s| s.as_ref())))
        .collect();
    let last = escaped.len() - 1;
    let mut branches = Vec::with_capacity(escaped.len());
    for j in (1..escaped.len()).rev() {
        let mut parts = Vec::with_capacity(j + 1);
        for i in 0..j {
            parts.push(format!("{} = {}", escaped[i], phs[i]));
        }
        let op = if j == last { "<=" } else { "<" };
        parts.push(format!("{} {} {}", escaped[j], op, phs[j]));
        branches.push(format!("({})", parts.join(" AND ")));
    }
    branches.push(format!("({} < {})", escaped[0], phs[0]));
    format!("({})", branches.join(" OR "))
}

/// Builds positional parameters matching `build_composite_keyset_or_predicate` and
/// `build_composite_keyset_le_predicate`.
pub(crate) fn build_composite_keyset_or_params(
    cursor: &[Value],
    lead_upper_bound: Option<&Value>,
) -> Vec<Value> {
    let n = cursor.len();
    let cap = (n * (n + 1)) / 2 + usize::from(lead_upper_bound.is_some());
    let mut params = Vec::with_capacity(cap);
    for j in (1..n).rev() {
        for v in &cursor[..j] {
            params.push(v.clone());
        }
        params.push(cursor[j].clone());
    }
    params.push(cursor[0].clone());
    if let Some(hi) = lead_upper_bound {
        params.push(hi.clone());
    }
    params
}

/// Builds SQL and positional params for a bounded or unbounded keyset page `(lower_excl, upper_incl]`,
/// automatically factoring out any identical leading PK prefix (e.g. `ChildType = ? AND SaasId > ? AND SaasId <= ?`)
/// so MySQL 5.7 hits a single tight full-`key_len` B+Tree range scan.
#[cfg(test)]
pub(crate) fn build_bounded_keyset_page_sql_and_params(
    database: &str,
    table: &str,
    select_list: &str,
    pk_names: &[&str],
    lower_excl: Option<&[Value]>,
    upper_incl: Option<&[Value]>,
    page_limit: usize,
) -> (String, mysql_async::Params) {
    build_bounded_keyset_page_sql_and_params_with_schemas(BoundedKeysetPageQuery {
        database,
        table,
        select_list,
        pk_names,
        pk_schemas: &[],
        lower_excl,
        upper_incl,
        custom_where: None,
        page_limit,
    })
}

pub(crate) struct BoundedKeysetPageQuery<'a> {
    pub(crate) database: &'a str,
    pub(crate) table: &'a str,
    pub(crate) select_list: &'a str,
    pub(crate) pk_names: &'a [&'a str],
    pub(crate) pk_schemas: &'a [Option<rustcdc_schema::ColumnSchema>],
    pub(crate) lower_excl: Option<&'a [Value]>,
    pub(crate) upper_incl: Option<&'a [Value]>,
    pub(crate) custom_where: Option<&'a str>,
    pub(crate) page_limit: usize,
}

pub(crate) fn build_bounded_keyset_page_sql_and_params_with_schemas(
    query: BoundedKeysetPageQuery<'_>,
) -> (String, mysql_async::Params) {
    let BoundedKeysetPageQuery {
        database,
        table,
        select_list,
        pk_names,
        pk_schemas,
        lower_excl,
        upper_incl,
        custom_where,
        page_limit,
    } = query;
    let order_by = pk_names
        .iter()
        .map(|p| format!("`{}` ASC", p.replace('`', "``")))
        .collect::<Vec<_>>()
        .join(", ");
    let mut predicates: Vec<String> = Vec::new();
    let mut params: Vec<Value> = Vec::new();
    if let Some(w) = custom_where.map(str::trim).filter(|s| !s.is_empty()) {
        predicates.push(format!("({})", w));
    }

    match (lower_excl, upper_incl) {
        (Some(lo), Some(hi)) => {
            let prefix_len = (0..pk_names.len().saturating_sub(1))
                .take_while(|&i| mysql_keyset_value_eq(&lo[i], &hi[i]))
                .count();
            for i in 0..prefix_len {
                let ph = mysql_keyset_placeholder(pk_schemas.get(i).and_then(|s| s.as_ref()));
                predicates.push(format!("`{}` = {}", pk_names[i].replace('`', "``"), ph));
                params.push(lo[i].clone());
            }
            let rem_names = &pk_names[prefix_len..];
            let rem_schemas = if pk_schemas.len() >= prefix_len {
                &pk_schemas[prefix_len..]
            } else {
                &[]
            };
            let rem_lo = &lo[prefix_len..];
            let rem_hi = &hi[prefix_len..];
            if rem_names.len() == 1 {
                let col_esc = rem_names[0].replace('`', "``");
                let ph = mysql_keyset_placeholder(rem_schemas.first().and_then(|s| s.as_ref()));
                predicates.push(format!("(`{}` > {} AND `{}` <= {})", col_esc, ph, col_esc, ph));
                params.push(rem_lo[0].clone());
                params.push(rem_hi[0].clone());
            } else {
                predicates.push(build_composite_keyset_or_predicate_with_schemas(
                    rem_names,
                    rem_schemas,
                    None,
                ));
                params.extend(build_composite_keyset_or_params(rem_lo, None));
                predicates.push(build_composite_keyset_le_predicate_with_schemas(
                    rem_names,
                    rem_schemas,
                ));
                params.extend(build_composite_keyset_or_params(rem_hi, None));
            }
        }
        (Some(lo), None) => {
            if pk_names.len() == 1 {
                let ph = mysql_keyset_placeholder(pk_schemas.first().and_then(|s| s.as_ref()));
                predicates.push(format!("`{}` > {}", pk_names[0].replace('`', "``"), ph));
                params.push(lo[0].clone());
            } else {
                predicates.push(build_composite_keyset_or_predicate_with_schemas(
                    pk_names,
                    pk_schemas,
                    None,
                ));
                params.extend(build_composite_keyset_or_params(lo, None));
            }
        }
        (None, Some(hi)) => {
            if pk_names.len() == 1 {
                let ph = mysql_keyset_placeholder(pk_schemas.first().and_then(|s| s.as_ref()));
                predicates.push(format!("`{}` <= {}", pk_names[0].replace('`', "``"), ph));
                params.push(hi[0].clone());
            } else {
                predicates.push(build_composite_keyset_le_predicate_with_schemas(
                    pk_names,
                    pk_schemas,
                ));
                params.extend(build_composite_keyset_or_params(hi, None));
            }
        }
        (None, None) => {}
    }

    let mut sql = format!(
        "SELECT {} FROM `{}`.`{}`",
        select_list,
        database.replace('`', "``"),
        table.replace('`', "``")
    );
    if !predicates.is_empty() {
        sql.push_str(" WHERE ");
        sql.push_str(&predicates.join(" AND "));
    }
    sql.push_str(&format!(" ORDER BY {} LIMIT {}", order_by, page_limit.max(1)));
    let bound = if params.is_empty() {
        mysql_async::Params::Empty
    } else {
        mysql_async::Params::Positional(params)
    };
    (sql, bound)
}

/// Builds a parameterized bounded range-page query inside a numeric chunk for a composite PK
/// whose active leading column is the integer chunk key (e.g. `PRIMARY KEY (Id, StartTime)`),
/// with optional constant prefix predicates `prefix_eq`.
#[allow(clippy::too_many_arguments)]
pub(crate) fn build_intra_chunk_composite_pk_page_sql_with_prefix_and_schemas(
    database: &str,
    table: &str,
    select_list: &str,
    prefix_eq: &[(String, String)],
    pk_names: &[&str],
    pk_schemas: &[Option<rustcdc_schema::ColumnSchema>],
    upper_inclusive: bool,
    has_cursor: bool,
    page_limit: usize,
) -> Result<String> {
    let lead_esc = pk_names[0].replace('`', "``");
    let hi_op = if upper_inclusive { "<=" } else { "<" };
    let mut order_cols: Vec<String> = prefix_eq
        .iter()
        .map(|(c, _)| format!("`{}` ASC", c.replace('`', "``")))
        .collect();
    order_cols.extend(
        pk_names
            .iter()
            .map(|p| format!("`{}` ASC", p.replace('`', "``"))),
    );
    let prefix_sql = format_integer_prefix_eq_sql(prefix_eq)?;
    let core_pred = if !has_cursor {
        format!("(`{}` >= ? AND `{}` {} ?)", lead_esc, lead_esc, hi_op)
    } else {
        build_composite_keyset_or_predicate_with_schemas(pk_names, pk_schemas, Some(hi_op))
    };
    let where_expr = match prefix_sql {
        Some(p) => format!("{} AND {}", p, core_pred),
        None => core_pred,
    };
    Ok(format!(
        "SELECT {} FROM `{}`.`{}` WHERE {} ORDER BY {} LIMIT {}",
        select_list,
        database.replace('`', "``"),
        table.replace('`', "``"),
        where_expr,
        order_cols.join(", "),
        page_limit.max(1)
    ))
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn build_intra_chunk_composite_pk_page_sql_with_prefix(
    database: &str,
    table: &str,
    select_list: &str,
    prefix_eq: &[(String, String)],
    pk_names: &[&str],
    upper_inclusive: bool,
    has_cursor: bool,
    page_limit: usize,
) -> Result<String> {
    build_intra_chunk_composite_pk_page_sql_with_prefix_and_schemas(
        database,
        table,
        select_list,
        prefix_eq,
        pk_names,
        &[],
        upper_inclusive,
        has_cursor,
        page_limit,
    )
}

#[allow(dead_code)]
pub(crate) fn build_intra_chunk_composite_pk_page_sql(
    database: &str,
    table: &str,
    select_list: &str,
    pk_names: &[&str],
    upper_inclusive: bool,
    has_cursor: bool,
    page_limit: usize,
) -> String {
    build_intra_chunk_composite_pk_page_sql_with_prefix(
        database,
        table,
        select_list,
        &[],
        pk_names,
        upper_inclusive,
        has_cursor,
        page_limit,
    )
    .expect("empty prefix_eq is infallible")
}

fn i128_to_mysql_value(v: i128, is_unsigned: bool) -> Value {
    if is_unsigned {
        if let Ok(u) = u64::try_from(v) {
            return Value::UInt(u);
        }
    }
    if let Ok(i) = i64::try_from(v) {
        Value::Int(i)
    } else if let Ok(u) = u64::try_from(v) {
        Value::UInt(u)
    } else {
        Value::Bytes(v.to_string().into_bytes())
    }
}

fn mysql_value_to_i128(v: &Value) -> Option<i128> {
    match v {
        Value::Int(i) => Some(*i as i128),
        Value::UInt(u) => Some(*u as i128),
        Value::Bytes(b) => std::str::from_utf8(b).ok()?.trim().parse::<i128>().ok(),
        _ => None,
    }
}

/// Bounded 1-slot pipeline emitter with adaptive sink coalescing:
/// - Ships immediately with zero added latency whenever downstream sink is idle (`try_send` succeeds).
/// - Under sink backpressure (e.g. Doris Stream Load slower than narrow-table MySQL page reads),
///   coalesces consecutive small pages up to `max_bytes` (~16 MiB) / `max_rows` (up to 4x fetch size,
///   max 50k) before blocking on `tx.send`, cutting Doris Stream Load transactions by 4-5x while
///   keeping MySQL queries small and overlapping read/write latency.
struct CoalescingEmitter {
    tx: tokio::sync::mpsc::Sender<Vec<RowRecord>>,
    pending: Vec<RowRecord>,
    pending_bytes: usize,
    max_rows: usize,
    max_bytes: usize,
}

impl CoalescingEmitter {
    fn new(tx: tokio::sync::mpsc::Sender<Vec<RowRecord>>, requested_batch_size: usize) -> Self {
        // Keep tiny explicit batch sizes (e.g. unit tests with batch_size=10) uncoalesced;
        // for production fetch sizes (>=1000), coalesce under backpressure up to 4x / 50k rows or 16 MiB.
        let max_rows = if requested_batch_size >= 1_000 {
            requested_batch_size
                .saturating_mul(4)
                .clamp(requested_batch_size, 50_000)
        } else {
            requested_batch_size.max(1)
        };
        Self {
            tx,
            pending: Vec::new(),
            pending_bytes: 0,
            max_rows,
            max_bytes: MAX_BATCH_BYTES,
        }
    }

    async fn emit(&mut self, rows: Vec<RowRecord>, bytes: usize) -> std::result::Result<(), ()> {
        if rows.is_empty() {
            return Ok(());
        }
        if self.pending.is_empty() {
            if rows.len() >= self.max_rows || bytes >= self.max_bytes {
                return self.tx.send(rows).await.map_err(|_| ());
            }
            match self.tx.try_send(rows) {
                Ok(()) => return Ok(()),
                Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => return Err(()),
                Err(tokio::sync::mpsc::error::TrySendError::Full(returned)) => {
                    self.pending = returned;
                    self.pending_bytes = bytes;
                    return Ok(());
                }
            }
        }

        if self.pending.len() + rows.len() > self.max_rows
            || self.pending_bytes + bytes > self.max_bytes
        {
            let to_send = std::mem::take(&mut self.pending);
            self.pending_bytes = 0;
            self.tx.send(to_send).await.map_err(|_| ())?;
            if rows.len() >= self.max_rows || bytes >= self.max_bytes {
                return self.tx.send(rows).await.map_err(|_| ());
            }
            match self.tx.try_send(rows) {
                Ok(()) => return Ok(()),
                Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => return Err(()),
                Err(tokio::sync::mpsc::error::TrySendError::Full(returned)) => {
                    self.pending = returned;
                    self.pending_bytes = bytes;
                    return Ok(());
                }
            }
        }

        self.pending.extend(rows);
        self.pending_bytes = self.pending_bytes.saturating_add(bytes);
        if self.pending.len() >= self.max_rows || self.pending_bytes >= self.max_bytes {
            let to_send = std::mem::take(&mut self.pending);
            self.pending_bytes = 0;
            self.tx.send(to_send).await.map_err(|_| ())?;
        }
        Ok(())
    }

    async fn finish(mut self) -> std::result::Result<(), ()> {
        if !self.pending.is_empty() {
            let to_send = std::mem::take(&mut self.pending);
            self.tx.send(to_send).await.map_err(|_| ())?;
        }
        Ok(())
    }
}

/// Drains one bounded MySQL page stream into `<= MAX_BATCH_BYTES` chunks and extracts the tail
/// row's raw `mysql_async::Value` cursor at `cursor_col_indices` (untouched by Doris sanitization).
async fn drain_mysql_page<P: Protocol>(
    stream: &mut mysql_async::QueryResult<'_, '_, P>,
    target_cols: &[String],
    col_schemas: &[Option<rustcdc_schema::ColumnSchema>],
    cursor_col_indices: &[usize],
    row_fixed_heap_bytes: usize,
    init_cap: usize,
    enable_time_adjuster: bool,
) -> Result<(Vec<(Vec<RowRecord>, usize)>, usize, Option<Vec<Value>>)> {
    let mut page_batches: Vec<(Vec<RowRecord>, usize)> = Vec::new();
    let mut buf: Vec<RowRecord> = Vec::with_capacity(init_cap);
    let mut batch_bytes = 0usize;
    let mut fetched = 0usize;
    let mut last_cursor: Option<Vec<Value>> = None;

    while let Some(row) = stream.next().await? {
        if !cursor_col_indices.is_empty() {
            let mut row_cursor: Option<Vec<Value>> =
                Some(Vec::with_capacity(cursor_col_indices.len()));
            for &pi in cursor_col_indices {
                match row.as_ref(pi) {
                    Some(v) if !matches!(v, Value::NULL) => {
                        if let Some(ref mut c) = row_cursor {
                            c.push(v.clone());
                        }
                    }
                    _ => {
                        row_cursor = None;
                        break;
                    }
                }
            }
            if let Some(c) = row_cursor {
                last_cursor = Some(c);
            }
        }
        let mut vals = Vec::with_capacity(target_cols.len());
        let mut row_bytes = row_fixed_heap_bytes;
        for (idx, cs) in col_schemas.iter().enumerate() {
            let cell = mysql_value_to_cell_with_opts(
                row.as_ref(idx),
                cs.as_ref(),
                enable_time_adjuster,
            );
            row_bytes += estimate_snapshot_cell_bytes(&cell);
            vals.push(cell);
        }
        buf.push(RowRecord {
            columns: target_cols.to_vec(),
            values: vals,
        });
        fetched += 1;
        batch_bytes += row_bytes;
        if batch_bytes >= MAX_BATCH_BYTES {
            page_batches.push((
                std::mem::replace(&mut buf, Vec::with_capacity(init_cap)),
                batch_bytes,
            ));
            batch_bytes = 0;
        }
    }
    if !buf.is_empty() {
        page_batches.push((buf, batch_bytes));
    }
    Ok((page_batches, fetched, last_cursor))
}

/// Reads a single planned chunk from MySQL in streaming batches using a 1-slot bounded prefetch
/// pipeline + adaptive sink coalescing:
/// - Integer-leading PK chunks (single-column, composite, or constant-prefix composite): bounded
///   `ORDER BY pk... ASC LIMIT eff_page_limit` (byte-capped for wide/LOB tables).
/// - Parallel sampled non-integer keyset chunks and unsplit non-integer PK chunks: bounded
///   expanded-OR keyset pagination (`type=range` on MySQL 5.7/8.0).
/// - Every short MySQL query closes BEFORE downstream writes, while the next page prefetches
///   concurrently into the 1-slot channel so MySQL & Doris never serialize needlessly.
pub async fn read_mysql_chunk_in_batches<F, Fut>(
    client: &MysqlClient,
    schema: &TableSchema,
    columns: &[String],
    plan: &SnapshotChunkPlan,
    batch_size: usize,
    mut on_batch: F,
) -> Result<u64>
where
    F: FnMut(Vec<RowRecord>) -> Fut,
    Fut: std::future::Future<Output = Result<()>>,
{
    let target_cols: Vec<String> = if columns.is_empty() {
        schema.columns.iter().map(|c| c.name.clone()).collect()
    } else {
        columns.to_vec()
    };
    let (tx, mut rx) = tokio::sync::mpsc::channel::<Vec<RowRecord>>(1);
    let client_c = client.clone();
    let schema_c = schema.clone();
    let plan_c = plan.clone();

    let reader_handle = tokio::spawn(async move {
        read_mysql_chunk_into_tx(client_c, schema_c, target_cols, plan_c, batch_size, tx).await
    });

    let mut cb_err: Option<anyhow::Error> = None;
    while let Some(batch) = rx.recv().await {
        if let Err(e) = on_batch(batch).await {
            cb_err = Some(e);
            break;
        }
    }
    drop(rx);
    if let Some(err) = cb_err {
        reader_handle.abort();
        let _ = reader_handle.await;
        return Err(err);
    }
    match reader_handle.await {
        Ok(res) => res,
        Err(join_err) => Err(anyhow!(
            "MySQL snapshot reader task terminated unexpectedly: {}",
            join_err
        )),
    }
}

async fn read_mysql_chunk_into_tx(
    client: MysqlClient,
    schema: TableSchema,
    target_cols: Vec<String>,
    plan: SnapshotChunkPlan,
    batch_size: usize,
    tx: tokio::sync::mpsc::Sender<Vec<RowRecord>>,
) -> Result<u64> {
    let mut conn = client.get_initialized_conn().await?;
    // Relax max_execution_time and net_write_timeout on snapshot read connections so large
    // streaming chunk scans are never aborted prematurely while downstream compacts.
    let _ = conn.query_drop("SET SESSION max_execution_time = 0").await;
    let _ = conn.query_drop("SET SESSION net_write_timeout = 600").await;

    let col_schemas: Vec<Option<rustcdc_schema::ColumnSchema>> = target_cols
        .iter()
        .map(|name| schema.column(name).cloned())
        .collect();
    let select_list = target_cols
        .iter()
        .map(|c| format!("`{}`", c.replace('`', "``")))
        .collect::<Vec<_>>()
        .join(", ");

    let row_fixed_heap_bytes = estimate_snapshot_row_fixed_heap_bytes(&target_cols);
    let page_limit = compute_effective_page_limit(batch_size, plan.avg_row_bytes);
    let init_cap = page_limit.min((MAX_BATCH_BYTES / row_fixed_heap_bytes.max(64)).max(64));
    let mut emitter = CoalescingEmitter::new(tx, batch_size);

    // Path 1: Integer-leading PRIMARY KEY numeric range chunks (single, composite, or prefix_eq)
    if let Some(pk_cols) = intra_chunk_pk_pagination_columns(&schema, &plan, &target_cols) {
        if let (Some(lo), Some(hi)) = (
            plan.lower_inclusive.as_deref(),
            plan.upper_exclusive.as_deref(),
        ) {
            let mut cur_lo: i128 = lo
                .trim()
                .parse()
                .map_err(|_| anyhow!("invalid numeric snapshot chunk lower bound: {}", lo))?;
            let hi_num: i128 = hi
                .trim()
                .parse()
                .map_err(|_| anyhow!("invalid numeric snapshot chunk upper bound: {}", hi))?;
            let mut total = 0u64;

            if pk_cols.len() == 1 {
                let (pk_name, pk_idx) = (pk_cols[0].0.as_str(), pk_cols[0].1);
                let mut is_first_page = true;

                loop {
                    let page_sql = build_intra_chunk_pk_page_sql_with_prefix(
                        &schema.database,
                        &schema.table,
                        &select_list,
                        &plan.prefix_eq,
                        pk_name,
                        cur_lo,
                        is_first_page,
                        hi_num,
                        plan.upper_inclusive,
                        page_limit,
                    )?;
                    let (page_batches, fetched, last_cursor) = {
                        let mut stream = conn.query_iter(&page_sql).await?;
                        drain_mysql_page(
                            &mut stream,
                            &target_cols,
                            &col_schemas,
                            &[pk_idx],
                            row_fixed_heap_bytes,
                            init_cap,
                            client.enable_time_adjuster(),
                        )
                        .await?
                    };
                    if fetched == 0 {
                        break;
                    }
                    for (b, bytes) in page_batches {
                        if emitter.emit(b, bytes).await.is_err() {
                            return Ok(total);
                        }
                    }
                    total += fetched as u64;
                    if fetched < page_limit {
                        break;
                    }
                    let Some(next_lo) = last_cursor
                        .as_deref()
                        .and_then(|c| c.first())
                        .and_then(mysql_value_to_i128)
                    else {
                        return Err(anyhow!(
                            "Failed to extract integer PK `{}` from snapshot page on {}.{}",
                            pk_name,
                            schema.database,
                            schema.table
                        ));
                    };
                    if !is_first_page && next_lo <= cur_lo {
                        return Err(anyhow!(
                            "Intra-chunk PK cursor stalled at {} on {}.{}",
                            next_lo,
                            schema.database,
                            schema.table
                        ));
                    }
                    if plan.upper_inclusive {
                        if next_lo >= hi_num {
                            break;
                        }
                    } else if next_lo.saturating_add(1) >= hi_num {
                        break;
                    }
                    cur_lo = next_lo;
                    is_first_page = false;
                }
                let _ = emitter.finish().await;
                return Ok(total);
            }

            // Composite active PK suffix (e.g. partitioned `PRIMARY KEY (Id, StartTime)` or 3+ cols)
            let pk_names: Vec<&str> = pk_cols.iter().map(|(name, _)| name.as_str()).collect();
            let pk_indices: Vec<usize> = pk_cols.iter().map(|(_, idx)| *idx).collect();
            let lead_unsigned = col_schemas[pk_indices[0]]
                .as_ref()
                .map(|c| c.is_unsigned)
                .unwrap_or(false);
            let lo_val = i128_to_mysql_value(cur_lo, lead_unsigned);
            let hi_val = i128_to_mysql_value(hi_num, lead_unsigned);
            let pk_schemas: Vec<Option<rustcdc_schema::ColumnSchema>> = pk_indices
                .iter()
                .map(|&pi| col_schemas[pi].clone())
                .collect();
            let first_page_sql = build_intra_chunk_composite_pk_page_sql_with_prefix_and_schemas(
                &schema.database,
                &schema.table,
                &select_list,
                &plan.prefix_eq,
                &pk_names,
                &pk_schemas,
                plan.upper_inclusive,
                false,
                page_limit,
            )?;
            let next_page_sql = build_intra_chunk_composite_pk_page_sql_with_prefix_and_schemas(
                &schema.database,
                &schema.table,
                &select_list,
                &plan.prefix_eq,
                &pk_names,
                &pk_schemas,
                plan.upper_inclusive,
                true,
                page_limit,
            )?;
            let mut prev_cursor: Option<Vec<Value>> = None;

            loop {
                let (page_sql, params): (&str, Vec<Value>) = match prev_cursor.as_ref() {
                    None => (&first_page_sql, vec![lo_val.clone(), hi_val.clone()]),
                    Some(cur) => (
                        &next_page_sql,
                        build_composite_keyset_or_params(cur, Some(&hi_val)),
                    ),
                };
                let (page_batches, fetched, last_cursor) = {
                    let mut stream = conn
                        .exec_iter(page_sql, mysql_async::Params::Positional(params))
                        .await?;
                    drain_mysql_page(
                        &mut stream,
                        &target_cols,
                        &col_schemas,
                        &pk_indices,
                        row_fixed_heap_bytes,
                        init_cap,
                        client.enable_time_adjuster(),
                    )
                    .await?
                };
                if fetched == 0 {
                    break;
                }
                for (b, bytes) in page_batches {
                    if emitter.emit(b, bytes).await.is_err() {
                        return Ok(total);
                    }
                }
                total += fetched as u64;
                if fetched < page_limit {
                    break;
                }
                let Some(next_cursor) = last_cursor else {
                    return Err(anyhow!(
                        "Failed to extract composite PK cursor {:?} from snapshot page on {}.{}",
                        pk_names,
                        schema.database,
                        schema.table
                    ));
                };
                if prev_cursor.as_ref() == Some(&next_cursor) {
                    return Err(anyhow!(
                        "Intra-chunk composite PK cursor stalled at {:?} on {}.{}",
                        next_cursor,
                        schema.database,
                        schema.table
                    ));
                }
                let Some(next_lead) = mysql_value_to_i128(&next_cursor[0]) else {
                    return Err(anyhow!(
                        "Failed to parse leading integer PK `{}` from composite cursor on {}.{}",
                        pk_names[0],
                        schema.database,
                        schema.table
                    ));
                };
                if next_lead < cur_lo {
                    return Err(anyhow!(
                        "Intra-chunk composite PK leading cursor regressed ({} < {}) on {}.{}",
                        next_lead,
                        cur_lo,
                        schema.database,
                        schema.table
                    ));
                }
                cur_lo = next_lead;
                prev_cursor = Some(next_cursor);
            }
            let _ = emitter.finish().await;
            return Ok(total);
        }
    }

    // Path 2: Parallel sampled non-integer keyset chunks AND unsplit non-numeric PK chunks
    // (covers realtime parallel VARCHAR/DECIMAL-PK chunks, optional custom_where, and subsets
    // where PK columns are omitted from `target_cols` by appending & stripping them transparently)
    if !plan.is_numeric_range && !plan.is_null_only {
        let keyset_pks: Option<Vec<String>> = if plan.is_keyset_range() {
            Some(plan.keyset_pk_columns.clone())
        } else if plan
            .custom_where
            .as_deref()
            .map(str::trim)
            .is_none_or(str::is_empty)
        {
            eligible_keyset_pk_columns(&schema)
        } else {
            None
        };
        if let Some(pk_names) = keyset_pks {
            let mut query_cols = target_cols.clone();
            let mut query_col_schemas = col_schemas.clone();
            let mut pk_indices = Vec::with_capacity(pk_names.len());
            let mut all_pks_known = true;
            for pk in &pk_names {
                if let Some(pos) = query_cols.iter().position(|c| c.eq_ignore_ascii_case(pk)) {
                    pk_indices.push(pos);
                } else if let Some(cs) = schema.column(pk).cloned() {
                    let pos = query_cols.len();
                    query_cols.push(cs.name.clone());
                    query_col_schemas.push(Some(cs));
                    pk_indices.push(pos);
                } else {
                    all_pks_known = false;
                    break;
                }
            }
            if all_pks_known {
                let extra_pk_count = query_cols.len().saturating_sub(target_cols.len());
                let query_select_list = if extra_pk_count == 0 {
                    select_list.clone()
                } else {
                    query_cols
                        .iter()
                        .map(|c| format!("`{}`", c.replace('`', "``")))
                        .collect::<Vec<_>>()
                        .join(", ")
                };
                let pk_refs: Vec<&str> = pk_names.iter().map(String::as_str).collect();
                let pk_schemas: Vec<Option<rustcdc_schema::ColumnSchema>> = pk_indices
                    .iter()
                    .map(|&pi| query_col_schemas[pi].clone())
                    .collect();
                let mut cur_lower: Option<Vec<Value>> =
                    plan.keyset_lower_exclusive.as_ref().map(|vals| {
                        vals.iter()
                            .zip(pk_indices.iter())
                            .map(|(s, &pi)| {
                                keyset_cursor_str_to_mysql_value(s, query_col_schemas[pi].as_ref())
                            })
                            .collect()
                    });
                let upper_bound: Option<Vec<Value>> =
                    plan.keyset_upper_inclusive.as_ref().map(|vals| {
                        vals.iter()
                            .zip(pk_indices.iter())
                            .map(|(s, &pi)| {
                                keyset_cursor_str_to_mysql_value(s, query_col_schemas[pi].as_ref())
                            })
                            .collect()
                    });
                let mut total = 0u64;

                loop {
                    let (page_sql, params) =
                        build_bounded_keyset_page_sql_and_params_with_schemas(
                            BoundedKeysetPageQuery {
                                database: &schema.database,
                                table: &schema.table,
                                select_list: &query_select_list,
                                pk_names: &pk_refs,
                                pk_schemas: &pk_schemas,
                                lower_excl: cur_lower.as_deref(),
                                upper_incl: upper_bound.as_deref(),
                                custom_where: plan.custom_where.as_deref(),
                                page_limit,
                            },
                        );
                    let (mut page_batches, fetched, last_cursor) = {
                        let mut stream = conn.exec_iter(&page_sql, params).await?;
                        drain_mysql_page(
                            &mut stream,
                            &query_cols,
                            &query_col_schemas,
                            &pk_indices,
                            row_fixed_heap_bytes,
                            init_cap,
                            client.enable_time_adjuster(),
                        )
                        .await?
                    };
                    if fetched == 0 {
                        break;
                    }
                    if extra_pk_count > 0 {
                        let keep_len = target_cols.len();
                        for (batch, _) in &mut page_batches {
                            for rec in batch.iter_mut() {
                                rec.columns.truncate(keep_len);
                                rec.values.truncate(keep_len);
                            }
                        }
                    }
                    for (b, bytes) in page_batches {
                        if emitter.emit(b, bytes).await.is_err() {
                            return Ok(total);
                        }
                    }
                    total += fetched as u64;
                    if fetched < page_limit {
                        break;
                    }
                    let Some(next_cursor) = last_cursor else {
                        return Err(anyhow!(
                            "Failed to extract keyset PK cursor {:?} from snapshot page on {}.{}",
                            pk_names,
                            schema.database,
                            schema.table
                        ));
                    };
                    if cur_lower
                        .as_deref()
                        .is_some_and(|lo| mysql_keyset_tuple_eq(lo, &next_cursor))
                    {
                        return Err(anyhow!(
                            "Keyset PK cursor stalled at {:?} on {}.{}",
                            next_cursor,
                            schema.database,
                            schema.table
                        ));
                    }
                    if upper_bound
                        .as_deref()
                        .is_some_and(|hi| mysql_keyset_tuple_eq(hi, &next_cursor))
                    {
                        break;
                    }
                    cur_lower = Some(next_cursor);
                }
                let _ = emitter.finish().await;
                return Ok(total);
            }
        }
    }

    if plan.is_keyset_range() {
        return Err(anyhow!(
            "FATAL_POLICY_ERROR: MySQL keyset range snapshot chunk {:?} on {}.{} could not resolve PK columns; refusing full-table scan fallback",
            plan.keyset_pk_columns,
            schema.database,
            schema.table
        ));
    }

    // Path 3: Fallback streaming scan (custom WHERE, IS NULL chunk, PK-less table, non-PK split_pk)
    let mut predicates: Vec<String> = Vec::new();
    if let Some(w) = &plan.custom_where {
        predicates.push(format!("({})", w));
    }
    if let Some(p) = format_integer_prefix_eq_sql(&plan.prefix_eq)? {
        predicates.push(p);
    }
    if plan.is_null_only {
        if let Some(pk) = plan.pk_column.as_deref() {
            let pk_esc = pk.replace('`', "``");
            predicates.push(format!("`{}` IS NULL", pk_esc));
        }
    } else if plan.is_numeric_range {
        if let (Some(pk), Some(lo), Some(hi)) = (
            plan.pk_column.as_deref(),
            plan.lower_inclusive.as_deref(),
            plan.upper_exclusive.as_deref(),
        ) {
            let lo_num: i128 = lo
                .trim()
                .parse()
                .map_err(|_| anyhow!("invalid numeric snapshot chunk lower bound: {}", lo))?;
            let hi_num: i128 = hi
                .trim()
                .parse()
                .map_err(|_| anyhow!("invalid numeric snapshot chunk upper bound: {}", hi))?;
            let pk_esc = pk.replace('`', "``");
            let upper_op = if plan.upper_inclusive { "<=" } else { "<" };
            predicates.push(format!(
                "(`{}` >= {} AND `{}` {} {})",
                pk_esc, lo_num, pk_esc, upper_op, hi_num
            ));
        }
    }

    let mut sql = format!(
        "SELECT {} FROM `{}`.`{}`",
        select_list,
        schema.database.replace('`', "``"),
        schema.table.replace('`', "``")
    );
    if !predicates.is_empty() {
        sql.push_str(" WHERE ");
        sql.push_str(&predicates.join(" AND "));
    }

    let mut total = 0u64;
    let mut batch_bytes = 0usize;
    let mut buf: Vec<RowRecord> = Vec::with_capacity(init_cap);
    let mut stream = conn.query_iter(&sql).await?;

    while let Some(row) = stream.next().await? {
        let mut vals = Vec::with_capacity(target_cols.len());
        let mut row_bytes = row_fixed_heap_bytes;
        for (idx, cs) in col_schemas.iter().enumerate() {
            let cell = mysql_value_to_cell_with_opts(
                row.as_ref(idx),
                cs.as_ref(),
                client.enable_time_adjuster(),
            );
            row_bytes += estimate_snapshot_cell_bytes(&cell);
            vals.push(cell);
        }
        buf.push(RowRecord {
            columns: target_cols.clone(),
            values: vals,
        });
        total += 1;
        batch_bytes += row_bytes;
        if buf.len() >= page_limit || batch_bytes >= MAX_BATCH_BYTES {
            let batch = std::mem::replace(&mut buf, Vec::with_capacity(init_cap));
            let b_bytes = batch_bytes;
            batch_bytes = 0;
            if emitter.emit(batch, b_bytes).await.is_err() {
                return Ok(total);
            }
        }
    }
    drop(stream);
    if !buf.is_empty() {
        let _ = emitter.emit(buf, batch_bytes).await;
    }
    let _ = emitter.finish().await;
    Ok(total)
}

/// Returns the ordered primary-key column names eligible for deterministic keyset pagination
/// (`WHERE (k1, k2) > (?, ?) ORDER BY k1, k2 LIMIT N`), enabling crash/restart checkpoint resume
/// for VARCHAR / UUID / composite-PK tables that cannot use integer range chunking.
pub fn eligible_keyset_pk_columns(schema: &TableSchema) -> Option<Vec<String>> {
    if schema.primary_keys.is_empty() {
        return None;
    }
    for pk in &schema.primary_keys {
        let col = schema.column(pk)?;
        let dt = col.data_type.to_ascii_lowercase();
        let supported = matches!(
            dt.as_str(),
            "tinyint"
                | "smallint"
                | "mediumint"
                | "int"
                | "integer"
                | "bigint"
                | "decimal"
                | "numeric"
                | "char"
                | "varchar"
                | "tinytext"
                | "text"
                | "date"
                | "datetime"
                | "timestamp"
                | "time"
                | "year"
        );
        if !supported {
            return None;
        }
    }
    Some(schema.primary_keys.clone())
}

/// Converts a raw `mysql_async::Value` directly into a lossless keyset cursor string without
/// applying display/sink mutations (`zero_date_cell` or `adjust_two_digit_year`), ensuring
/// `WHERE pk > ?` comparisons match MySQL's exact stored key values.
pub(crate) fn raw_mysql_value_to_cursor_string(v: &Value) -> Option<String> {
    match v {
        Value::NULL | Value::Float(_) | Value::Double(_) => None,
        Value::Int(i) => Some(i.to_string()),
        Value::UInt(u) => Some(u.to_string()),
        Value::Bytes(b) => std::str::from_utf8(b).ok().map(str::to_string),
        Value::Date(y, m, d, hh, mm, ss, us) => {
            if *hh == 0 && *mm == 0 && *ss == 0 && *us == 0 {
                Some(format!("{:04}-{:02}-{:02}", y, m, d))
            } else if *us == 0 {
                Some(format!(
                    "{:04}-{:02}-{:02} {:02}:{:02}:{:02}",
                    y, m, d, hh, mm, ss
                ))
            } else {
                Some(format!(
                    "{:04}-{:02}-{:02} {:02}:{:02}:{:02}.{:06}",
                    y,
                    m,
                    d,
                    hh,
                    mm,
                    ss,
                    (*us).min(999_999)
                ))
            }
        }
        Value::Time(neg, days, hh, mm, ss, us) => {
            let total_h = (*days as u64) * 24 + (*hh as u64);
            let sign = if *neg { "-" } else { "" };
            let clamped_us = (*us).min(999_999);
            if clamped_us == 0 {
                Some(format!("{}{:02}:{:02}:{:02}", sign, total_h, mm, ss))
            } else {
                Some(format!(
                    "{}{:02}:{:02}:{:02}.{:06}",
                    sign, total_h, mm, ss, clamped_us
                ))
            }
        }
    }
}

/// Converts a primary-key `CellValue` into a lossless string cursor for keyset checkpointing.
pub fn cell_to_keyset_cursor_string(cell: &rustcdc_protocol::CellValue) -> Option<String> {
    match cell {
        rustcdc_protocol::CellValue::Int(i) => Some(i.to_string()),
        rustcdc_protocol::CellValue::UInt(u) => Some(u.to_string()),
        rustcdc_protocol::CellValue::String(s) | rustcdc_protocol::CellValue::Decimal(s) => {
            Some(s.clone())
        }
        rustcdc_protocol::CellValue::Bool(b) => Some(if *b { "1" } else { "0" }.to_string()),
        _ => None,
    }
}

/// Builds a parameterized keyset-paginated `SELECT` statement for MySQL 5.7/8.0+ using the
/// PRIMARY KEY index (`WHERE ((k1 = ? AND k2 > ?) OR (k1 > ?)) ORDER BY k1 ASC, k2 ASC LIMIT N`).
pub fn build_keyset_page_sql(
    database: &str,
    table: &str,
    select_cols: &[String],
    pk_columns: &[String],
    custom_where: Option<&str>,
    has_cursor: bool,
    page_size: usize,
) -> String {
    build_keyset_page_sql_with_schema(KeysetPageSqlSpec {
        database,
        table,
        select_cols,
        pk_columns,
        schema: None,
        custom_where,
        has_cursor,
        page_size,
    })
}

pub struct KeysetPageSqlSpec<'a> {
    pub database: &'a str,
    pub table: &'a str,
    pub select_cols: &'a [String],
    pub pk_columns: &'a [String],
    pub schema: Option<&'a TableSchema>,
    pub custom_where: Option<&'a str>,
    pub has_cursor: bool,
    pub page_size: usize,
}

pub fn build_keyset_page_sql_with_schema(spec: KeysetPageSqlSpec<'_>) -> String {
    let KeysetPageSqlSpec {
        database,
        table,
        select_cols,
        pk_columns,
        schema,
        custom_where,
        has_cursor,
        page_size,
    } = spec;
    let select_list = select_cols
        .iter()
        .map(|c| format!("`{}`", c.replace('`', "``")))
        .collect::<Vec<_>>()
        .join(", ");
    let mut predicates: Vec<String> = Vec::new();
    if let Some(w) = custom_where.map(str::trim).filter(|s| !s.is_empty()) {
        predicates.push(format!("({})", w));
    }
    if has_cursor && !pk_columns.is_empty() {
        let pk_schemas: Vec<Option<rustcdc_schema::ColumnSchema>> = pk_columns
            .iter()
            .map(|pk| schema.and_then(|s| s.column(pk).cloned()))
            .collect();
        if pk_columns.len() == 1 {
            let ph = mysql_keyset_placeholder(pk_schemas.first().and_then(|s| s.as_ref()));
            predicates.push(format!("`{}` > {}", pk_columns[0].replace('`', "``"), ph));
        } else {
            let pk_refs: Vec<&str> = pk_columns.iter().map(String::as_str).collect();
            predicates.push(build_composite_keyset_or_predicate_with_schemas(
                &pk_refs,
                &pk_schemas,
                None,
            ));
        }
    }
    let order_by = pk_columns
        .iter()
        .map(|c| format!("`{}` ASC", c.replace('`', "``")))
        .collect::<Vec<_>>()
        .join(", ");
    let mut sql = format!(
        "SELECT {} FROM `{}`.`{}`",
        select_list,
        database.replace('`', "``"),
        table.replace('`', "``")
    );
    if !predicates.is_empty() {
        sql.push_str(" WHERE ");
        sql.push_str(&predicates.join(" AND "));
    }
    if !order_by.is_empty() {
        sql.push_str(" ORDER BY ");
        sql.push_str(&order_by);
    }
    sql.push_str(&format!(" LIMIT {}", page_size.max(1)));
    sql
}

fn keyset_cursor_str_to_mysql_value(
    s: &str,
    col_schema: Option<&rustcdc_schema::ColumnSchema>,
) -> Value {
    if let Some(cs) = col_schema {
        if matches!(
            cs.data_type.as_str(),
            "tinyint" | "smallint" | "mediumint" | "int" | "integer" | "bigint"
        ) {
            let trimmed = s.trim();
            if cs.is_unsigned {
                if let Ok(u) = trimmed.parse::<u64>() {
                    return Value::UInt(u);
                }
            } else if let Ok(i) = trimmed.parse::<i64>() {
                return Value::Int(i);
            } else if let Ok(u) = trimmed.parse::<u64>() {
                return Value::UInt(u);
            }
        }
    }
    Value::Bytes(s.as_bytes().to_vec())
}

/// Reads a MySQL table in resumable keyset-paginated batches ordered by `pk_columns`,
/// passing `(rows, next_cursor)` to `on_page` after each page so callers can durably persist
/// `snapshot_keyset_cursor` and resume from the exact PK boundary after any restart.
#[allow(clippy::too_many_arguments)]
pub async fn read_mysql_table_keyset_pages<F, Fut>(
    client: &MysqlClient,
    schema: &TableSchema,
    columns: &[String],
    pk_columns: &[String],
    custom_where: Option<&str>,
    initial_cursor: Option<Vec<String>>,
    page_size: usize,
    mut on_page: F,
) -> Result<u64>
where
    F: FnMut(Vec<RowRecord>, Vec<String>) -> Fut,
    Fut: std::future::Future<Output = Result<()>>,
{
    if pk_columns.is_empty() {
        return Err(anyhow!("keyset pagination requires at least one primary key column"));
    }
    let mut conn = client.get_initialized_conn().await?;
    let _ = conn.query_drop("SET SESSION max_execution_time = 0").await;
    let _ = conn.query_drop("SET SESSION net_write_timeout = 600").await;

    // Keep caller-requested output columns strictly separate from internally appended PK columns
    // so extra PK columns needed only for cursor advancement never leak into emitted RowRecords.
    let requested_cols: Vec<String> = if columns.is_empty() {
        schema.columns.iter().map(|c| c.name.clone()).collect()
    } else {
        columns.to_vec()
    };
    let mut select_cols = requested_cols.clone();
    for pk in pk_columns {
        if !select_cols.iter().any(|c| c.eq_ignore_ascii_case(pk)) {
            select_cols.push(pk.clone());
        }
    }
    let pk_indices: Vec<usize> = pk_columns
        .iter()
        .map(|pk| {
            select_cols
                .iter()
                .position(|c| c.eq_ignore_ascii_case(pk))
                .ok_or_else(|| anyhow!("keyset PK column `{}` missing from select list", pk))
        })
        .collect::<Result<Vec<_>>>()?;

    let select_col_schemas: Vec<Option<rustcdc_schema::ColumnSchema>> = select_cols
        .iter()
        .map(|name| schema.column(name).cloned())
        .collect();
    let output_col_schemas = &select_col_schemas[..requested_cols.len()];

    let avg_row_bytes: u64 = conn
        .exec_first(
            "SELECT COALESCE(avg_row_length, 0) FROM information_schema.tables \
             WHERE table_schema = ? AND table_name = ?",
            (&schema.database, &schema.table),
        )
        .await
        .ok()
        .flatten()
        .unwrap_or(0);
    let row_fixed_heap_bytes = estimate_snapshot_row_fixed_heap_bytes(&select_cols);
    let max_wide_page =
        (16 * 1024 * 1024 / row_fixed_heap_bytes.max(64)).clamp(MIN_WIDE_PAGE_ROWS, 50_000);
    let byte_budget_page = compute_effective_page_limit(page_size, avg_row_bytes);
    let eff_page_size = page_size
        .min(byte_budget_page)
        .clamp(MIN_WIDE_PAGE_ROWS, max_wide_page);
    let mut cursor = initial_cursor.filter(|c| c.len() == pk_columns.len());
    let mut total = 0u64;

    loop {
        let sql = build_keyset_page_sql_with_schema(KeysetPageSqlSpec {
            database: &schema.database,
            table: &schema.table,
            select_cols: &select_cols,
            pk_columns,
            schema: Some(schema),
            custom_where,
            has_cursor: cursor.is_some(),
            page_size: eff_page_size,
        });
        let mut records: Vec<RowRecord> = Vec::with_capacity(eff_page_size.min(4096));
        let mut next_cursor: Option<Vec<String>> = None;
        let mut fetched: usize = 0;

        if let Some(ref cur) = cursor {
            let cur_vals: Vec<Value> = cur
                .iter()
                .zip(pk_indices.iter())
                .map(|(s, &pi)| keyset_cursor_str_to_mysql_value(s, select_col_schemas[pi].as_ref()))
                .collect();
            let params: Vec<Value> = if cur_vals.len() <= 1 {
                cur_vals
            } else {
                build_composite_keyset_or_params(&cur_vals, None)
            };
            let mut stream = conn
                .exec_iter(&sql, mysql_async::Params::Positional(params))
                .await?;
            while let Some(row) = stream.next().await? {
                fetched += 1;
                let mut cur_tuple = Vec::with_capacity(pk_indices.len());
                let mut all_ok = true;
                for &pi in &pk_indices {
                    if let Some(s) = row.as_ref(pi).and_then(raw_mysql_value_to_cursor_string) {
                        cur_tuple.push(s);
                    } else {
                        all_ok = false;
                        break;
                    }
                }
                if all_ok {
                    next_cursor = Some(cur_tuple);
                }
                let mut vals = Vec::with_capacity(requested_cols.len());
                for (idx, cs) in output_col_schemas.iter().enumerate() {
                    vals.push(mysql_value_to_cell_with_opts(
                        row.as_ref(idx),
                        cs.as_ref(),
                        client.enable_time_adjuster(),
                    ));
                }
                records.push(RowRecord {
                    columns: requested_cols.clone(),
                    values: vals,
                });
            }
        } else {
            let mut stream = conn.query_iter(&sql).await?;
            while let Some(row) = stream.next().await? {
                fetched += 1;
                let mut cur_tuple = Vec::with_capacity(pk_indices.len());
                let mut all_ok = true;
                for &pi in &pk_indices {
                    if let Some(s) = row.as_ref(pi).and_then(raw_mysql_value_to_cursor_string) {
                        cur_tuple.push(s);
                    } else {
                        all_ok = false;
                        break;
                    }
                }
                if all_ok {
                    next_cursor = Some(cur_tuple);
                }
                let mut vals = Vec::with_capacity(requested_cols.len());
                for (idx, cs) in output_col_schemas.iter().enumerate() {
                    vals.push(mysql_value_to_cell_with_opts(
                        row.as_ref(idx),
                        cs.as_ref(),
                        client.enable_time_adjuster(),
                    ));
                }
                records.push(RowRecord {
                    columns: requested_cols.clone(),
                    values: vals,
                });
            }
        }
        if fetched == 0 {
            break;
        }
        let page_cursor = next_cursor.ok_or_else(|| {
            anyhow!(
                "Failed to extract keyset cursor for {}.{} (pk={:?})",
                schema.database,
                schema.table,
                pk_columns
            )
        })?;
        // Guard against infinite loop if collation/cursor failed to advance
        if cursor.as_ref() == Some(&page_cursor) {
            return Err(anyhow!(
                "Keyset cursor stalled at {:?} on {}.{}",
                page_cursor,
                schema.database,
                schema.table
            ));
        }
        total += fetched as u64;
        on_page(records, page_cursor.clone()).await?;
        cursor = Some(page_cursor);
        if fetched < eff_page_size {
            break;
        }
    }
    Ok(total)
}

/// Computes `(target_chunks, step)` for numeric-PK snapshot range chunking.
/// - Caps `stats_stale_fallback` conservatively (<= 64 chunks) so sparse snowflake-ID tables with
///   stale InnoDB stats never explode into thousands of empty range queries.
/// - For composite PKs (`is_composite_pk = true`), avoids clamping `step` up to `chunk_size` so
///   low-cardinality leading PKs (e.g. `snapshot_id` span=459 with 12.8M rows) do not collapse into 1 chunk.
pub(crate) fn compute_snapshot_chunk_step(
    min_id: i128,
    max_id: i128,
    est_rows: u64,
    chunk_size: usize,
    stats_stale_fallback: bool,
    is_composite_pk: bool,
) -> (usize, i128) {
    const MAX_CHUNKS_PER_TABLE: usize = 4_000;
    const MAX_STALE_STATS_CHUNKS: usize = 64;
    let span = (max_id - min_id).max(0).saturating_add(1);
    let max_chunks = if stats_stale_fallback {
        MAX_STALE_STATS_CHUNKS
    } else {
        MAX_CHUNKS_PER_TABLE
    };
    let eff_chunk = chunk_size.max(1) as u64;
    let target_chunks = if stats_stale_fallback {
        let span_u64 = u64::try_from(span).unwrap_or(u64::MAX).max(est_rows);
        (span_u64 / eff_chunk).clamp(1, max_chunks as u64) as usize
    } else {
        (est_rows / eff_chunk).clamp(1, max_chunks as u64) as usize
    };
    let step = if is_composite_pk {
        let tc = (target_chunks as i128).max(1);
        (span.saturating_add(tc - 1) / tc).max(1)
    } else {
        (span / (target_chunks as i128)).max(chunk_size as i128).max(1)
    };
    (target_chunks, step)
}

/// Estimates serialized byte weight for snapshot batch memory capping (`MAX_BATCH_BYTES`),
/// accounting for `Json`, `Decimal`, `Array`, and `Map` payloads in addition to strings/bytes.
/// Estimates the fixed per-row heap footprint of a `RowRecord` (`Vec<String>` column clones +
/// `Vec<CellValue>` slots + per-column allocator overhead) so wide tables respect `MAX_BATCH_BYTES`
/// instead of silently inflating 50-column snapshot batches to 100+ MB per chunk.
pub(crate) fn estimate_snapshot_row_fixed_heap_bytes(columns: &[String]) -> usize {
    let slot_bytes = columns.len().saturating_mul(
        std::mem::size_of::<String>() + std::mem::size_of::<rustcdc_protocol::CellValue>(),
    );
    let col_str_heap: usize = columns.iter().map(|c| c.len().max(16) + 16).sum();
    std::mem::size_of::<RowRecord>()
        .saturating_add(slot_bytes)
        .saturating_add(col_str_heap)
}

pub(crate) fn estimate_snapshot_cell_bytes(cell: &rustcdc_protocol::CellValue) -> usize {
    match cell {
        rustcdc_protocol::CellValue::String(s) | rustcdc_protocol::CellValue::Decimal(s) => {
            s.len() + 4
        }
        rustcdc_protocol::CellValue::Bytes(b) => b.len() * 2 + 4,
        rustcdc_protocol::CellValue::Json(j) => j.to_string().len() + 4,
        rustcdc_protocol::CellValue::Array(items) => {
            items.iter().map(estimate_snapshot_cell_bytes).sum::<usize>() + 8
        }
        rustcdc_protocol::CellValue::Map(entries) => {
            entries
                .iter()
                .map(|(k, v)| k.len() + estimate_snapshot_cell_bytes(v) + 4)
                .sum::<usize>()
                + 8
        }
        _ => 12,
    }
}

fn val_to_i128(v: Option<&Value>) -> Option<i128> {
    match v? {
        Value::Int(i) => Some(*i as i128),
        Value::UInt(u) => Some(*u as i128),
        Value::Bytes(b) => std::str::from_utf8(b).ok()?.trim().parse::<i128>().ok(),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn frozen_bounds_reconstruct_contiguous_gapless_chunks() {
        let bounds = SnapshotPlanBounds {
            pk_column: "id".to_string(),
            min_id: "100".to_string(),
            max_id: "350".to_string(),
            step: "100".to_string(),
            ..Default::default()
        };
        let chunks = build_mysql_chunks_from_bounds(&bounds, Some("status = 1".to_string())).unwrap();
        assert_eq!(chunks.len(), 3);
        assert_eq!(chunks[0].chunk_id, 0);
        assert_eq!(chunks[0].lower_inclusive.as_deref(), Some("100"));
        assert_eq!(chunks[0].upper_exclusive.as_deref(), Some("200"));
        assert_eq!(chunks[1].chunk_id, 1);
        assert_eq!(chunks[1].lower_inclusive.as_deref(), Some("200"));
        assert_eq!(chunks[1].upper_exclusive.as_deref(), Some("300"));
        assert_eq!(chunks[2].chunk_id, 2);
        assert_eq!(chunks[2].lower_inclusive.as_deref(), Some("300"));
        assert_eq!(chunks[2].upper_exclusive.as_deref(), Some("350"));
        assert!(chunks[2].upper_inclusive);
        assert_eq!(chunks[2].custom_where.as_deref(), Some("status = 1"));

        // Rebuilding again produces byte-for-byte identical slices regardless of live table growth
        let chunks_again = build_mysql_chunks_from_bounds(&bounds, Some("status = 1".to_string())).unwrap();
        assert_eq!(chunks.len(), chunks_again.len());
        for (a, b) in chunks.iter().zip(chunks_again.iter()) {
            assert_eq!(a.chunk_id, b.chunk_id);
            assert_eq!(a.lower_inclusive, b.lower_inclusive);
            assert_eq!(a.upper_exclusive, b.upper_exclusive);
        }
    }

    #[test]
    fn frozen_bounds_rejects_invalid_step_or_order() {
        let bad_step = SnapshotPlanBounds {
            pk_column: "id".to_string(),
            min_id: "1".to_string(),
            max_id: "10".to_string(),
            step: "0".to_string(),
            ..Default::default()
        };
        assert!(build_mysql_chunks_from_bounds(&bad_step, None).is_err());

        let bad_range = SnapshotPlanBounds {
            pk_column: "id".to_string(),
            min_id: "20".to_string(),
            max_id: "10".to_string(),
            step: "5".to_string(),
            ..Default::default()
        };
        assert!(build_mysql_chunks_from_bounds(&bad_range, None).is_err());
    }

    #[test]
    fn stale_stats_fallback_caps_snowflake_id_chunk_explosion() {
        // 10 rows with huge snowflake IDs after bounded probe gives est_rows=10, stats_stale_fallback=false -> 1 chunk
        let (chunks_small, _) = compute_snapshot_chunk_step(
            1_000_000_000_000_000_001i128,
            1_000_000_000_999_999_999i128,
            10,
            50_000,
            false,
            false,
        );
        assert_eq!(chunks_small, 1);

        // Large table exceeding probe limit with stale stats caps at <= 64 chunks instead of 4,000
        let (chunks_stale, step) = compute_snapshot_chunk_step(
            1_000_000_000_000_000_001i128,
            1_000_000_999_999_999_999i128,
            100_001,
            50_000,
            true,
            false,
        );
        assert_eq!(chunks_stale, 64);
        assert!(step > 0);
    }

    #[test]
    fn snapshot_cell_bytes_accounts_for_json_and_decimal_payloads() {
        let large_json = rustcdc_protocol::CellValue::Json(serde_json::json!({
            "payload": "x".repeat(4096)
        }));
        let json_bytes = estimate_snapshot_cell_bytes(&large_json);
        assert!(json_bytes > 4100, "json_bytes={}", json_bytes);

        let high_prec_dec = rustcdc_protocol::CellValue::Decimal("9".repeat(65));
        assert_eq!(estimate_snapshot_cell_bytes(&high_prec_dec), 69);

        // 50-column wide table fixed per-row heap footprint must reflect Vec<String> + Vec<CellValue>
        // overhead (~4 KB/row) rather than the old 50*12=600B underestimate.
        let wide_cols: Vec<String> = (0..50).map(|i| format!("column_name_{:02}", i)).collect();
        let fixed_bytes = estimate_snapshot_row_fixed_heap_bytes(&wide_cols);
        assert!(
            fixed_bytes >= 3_500,
            "expected realistic wide-table per-row heap >= 3500B, got {}",
            fixed_bytes
        );
    }

    #[test]
    fn keyset_pk_eligibility_and_sql_generation() {
        let mut uuid_schema = TableSchema {
            database: "app".into(),
            table: "orders_uuid".into(),
            columns: vec![
                rustcdc_schema::ColumnSchema::from_raw_type("tenant_id", "varchar(32)"),
                rustcdc_schema::ColumnSchema::from_raw_type("order_id", "char(36)"),
                rustcdc_schema::ColumnSchema::from_raw_type("amount", "decimal(10,2)"),
            ],
            primary_keys: vec!["tenant_id".into(), "order_id".into()],
            unique_keys: vec![],
            comment: None,
            table_model: None,
        };
        let pks = eligible_keyset_pk_columns(&uuid_schema).expect("composite varchar/char PK must be eligible");
        assert_eq!(pks, vec!["tenant_id", "order_id"]);

        let sql_first = build_keyset_page_sql(
            "app",
            "orders_uuid",
            &["tenant_id".into(), "order_id".into(), "amount".into()],
            &pks,
            Some("amount > 0"),
            false,
            10_000,
        );
        assert!(sql_first.contains("WHERE (amount > 0) ORDER BY `tenant_id` ASC, `order_id` ASC LIMIT 10000"));

        let sql_next = build_keyset_page_sql(
            "app",
            "orders_uuid",
            &["tenant_id".into(), "order_id".into(), "amount".into()],
            &pks,
            Some("amount > 0"),
            true,
            10_000,
        );
        assert!(sql_next.contains(
            "WHERE (amount > 0) AND ((`tenant_id` = ? AND `order_id` > ?) OR (`tenant_id` > ?))"
        ));

        let or_params = build_composite_keyset_or_params(
            &[Value::Bytes(b"t1".to_vec()), Value::Int(42)],
            None,
        );
        assert_eq!(
            or_params,
            vec![
                Value::Bytes(b"t1".to_vec()),
                Value::Int(42),
                Value::Bytes(b"t1".to_vec()),
            ]
        );

        // Blob PK is not keyset-eligible
        uuid_schema.columns.push(rustcdc_schema::ColumnSchema::from_raw_type("raw_key", "varbinary(32)"));
        uuid_schema.primary_keys = vec!["raw_key".into()];
        assert!(eligible_keyset_pk_columns(&uuid_schema).is_none());

        // M-3: ENUM PK must NOT be keyset-eligible (index-order ORDER BY vs string-order WHERE)
        uuid_schema.columns.push(rustcdc_schema::ColumnSchema::from_raw_type("state", "enum('b','a')"));
        uuid_schema.primary_keys = vec!["state".into()];
        assert!(eligible_keyset_pk_columns(&uuid_schema).is_none());
        uuid_schema.primary_keys = vec!["tenant_id".into(), "state".into()];
        assert!(eligible_keyset_pk_columns(&uuid_schema).is_none());

        // M-4: Raw Value cursor extraction preserves zero-dates & 2-digit years verbatim
        assert_eq!(
            raw_mysql_value_to_cursor_string(&Value::Date(0, 0, 0, 0, 0, 0, 0)).as_deref(),
            Some("0000-00-00")
        );
        assert_eq!(
            raw_mysql_value_to_cursor_string(&Value::Date(2, 5, 1, 0, 0, 0, 0)).as_deref(),
            Some("0002-05-01")
        );
        assert_eq!(
            raw_mysql_value_to_cursor_string(&Value::Date(2024, 1, 2, 3, 4, 5, 123_000)).as_deref(),
            Some("2024-01-02 03:04:05.123000")
        );
        assert_eq!(
            raw_mysql_value_to_cursor_string(&Value::Bytes(b"0000-00-00".to_vec())).as_deref(),
            Some("0000-00-00")
        );
        assert_eq!(
            raw_mysql_value_to_cursor_string(&Value::Bytes(b"0002-05-01".to_vec())).as_deref(),
            Some("0002-05-01")
        );
        assert_eq!(
            raw_mysql_value_to_cursor_string(&Value::Int(-42)).as_deref(),
            Some("-42")
        );
        assert_eq!(
            raw_mysql_value_to_cursor_string(&Value::UInt(u64::MAX)).as_deref(),
            Some("18446744073709551615")
        );
        assert_eq!(
            raw_mysql_value_to_cursor_string(&Value::Time(true, 1, 2, 3, 4, 500_000)).as_deref(),
            Some("-26:03:04.500000")
        );
        assert_eq!(raw_mysql_value_to_cursor_string(&Value::NULL), None);

        assert_eq!(
            cell_to_keyset_cursor_string(&rustcdc_protocol::CellValue::String("u-001".into())).as_deref(),
            Some("u-001")
        );
        assert_eq!(
            cell_to_keyset_cursor_string(&rustcdc_protocol::CellValue::Int(-42)).as_deref(),
            Some("-42")
        );
    }

    #[test]
    fn intra_chunk_pk_pagination_eligibility_and_sql_generation() {
        let mut schema = TableSchema {
            database: "crm_core".into(),
            table: "cc_call_record".into(),
            columns: vec![
                rustcdc_schema::ColumnSchema::from_raw_type("Id", "bigint"),
                rustcdc_schema::ColumnSchema::from_raw_type("CustomerId", "bigint"),
                rustcdc_schema::ColumnSchema::from_raw_type("StartTime", "datetime"),
                rustcdc_schema::ColumnSchema::from_raw_type("RawBin", "varbinary(32)"),
            ],
            primary_keys: vec!["Id".into()],
            unique_keys: vec![],
            comment: None,
            table_model: None,
        };
        let cols = vec!["Id".into(), "CustomerId".into(), "StartTime".into()];
        let mut plan = SnapshotChunkPlan {
            chunk_id: 1,
            pk_column: Some("Id".into()),
            lower_inclusive: Some("1014529554".into()),
            upper_exclusive: Some("1014886207".into()),
            upper_inclusive: false,
            is_null_only: false,
            is_numeric_range: true,
            custom_where: None,
            prefix_eq: Vec::new(),
            keyset_pk_columns: Vec::new(),
            keyset_lower_exclusive: None,
            keyset_upper_inclusive: None,
            avg_row_bytes: 0,
        };

        assert_eq!(
            intra_chunk_pk_pagination_columns(&schema, &plan, &cols),
            Some(vec![("Id".into(), 0)])
        );

        let first_sql = build_intra_chunk_pk_page_sql(
            "crm_core",
            "cc_call_record",
            "`Id`, `CustomerId`",
            "Id",
            1014529554,
            true,
            1014886207,
            false,
            10_000,
        );
        assert_eq!(
            first_sql,
            "SELECT `Id`, `CustomerId` FROM `crm_core`.`cc_call_record` WHERE (`Id` >= 1014529554 AND `Id` < 1014886207) ORDER BY `Id` ASC LIMIT 10000"
        );

        let next_sql = build_intra_chunk_pk_page_sql(
            "crm_core",
            "cc_call_record",
            "`Id`, `CustomerId`",
            "Id",
            1014539553,
            false,
            1014886207,
            true,
            10_000,
        );
        assert_eq!(
            next_sql,
            "SELECT `Id`, `CustomerId` FROM `crm_core`.`cc_call_record` WHERE (`Id` > 1014539553 AND `Id` <= 1014886207) ORDER BY `Id` ASC LIMIT 10000"
        );

        // Must support composite PK whose leading column is the integer chunk key (e.g. partitioned `(Id, StartTime)`)
        schema.primary_keys = vec!["Id".into(), "StartTime".into()];
        assert_eq!(
            intra_chunk_pk_pagination_columns(&schema, &plan, &cols),
            Some(vec![("Id".into(), 0), ("StartTime".into(), 2)])
        );
        let comp_first = build_intra_chunk_composite_pk_page_sql(
            "crm_core",
            "cc_call_record",
            "`Id`, `CustomerId`, `StartTime`",
            &["Id", "StartTime"],
            false,
            false,
            10_000,
        );
        assert_eq!(
            comp_first,
            "SELECT `Id`, `CustomerId`, `StartTime` FROM `crm_core`.`cc_call_record` WHERE (`Id` >= ? AND `Id` < ?) ORDER BY `Id` ASC, `StartTime` ASC LIMIT 10000"
        );
        let comp_next = build_intra_chunk_composite_pk_page_sql(
            "crm_core",
            "cc_call_record",
            "`Id`, `CustomerId`, `StartTime`",
            &["Id", "StartTime"],
            false,
            true,
            10_000,
        );
        assert_eq!(
            comp_next,
            "SELECT `Id`, `CustomerId`, `StartTime` FROM `crm_core`.`cc_call_record` WHERE ((`Id` = ? AND `StartTime` > ?) OR (`Id` > ? AND `Id` < ?)) ORDER BY `Id` ASC, `StartTime` ASC LIMIT 10000"
        );
        let comp_last_incl = build_intra_chunk_composite_pk_page_sql(
            "crm_core",
            "cc_call_record",
            "`Id`, `CustomerId`, `StartTime`",
            &["Id", "StartTime"],
            true,
            true,
            10_000,
        );
        assert_eq!(
            comp_last_incl,
            "SELECT `Id`, `CustomerId`, `StartTime` FROM `crm_core`.`cc_call_record` WHERE ((`Id` = ? AND `StartTime` > ?) OR (`Id` > ? AND `Id` <= ?)) ORDER BY `Id` ASC, `StartTime` ASC LIMIT 10000"
        );
        let comp_3col = build_intra_chunk_composite_pk_page_sql(
            "crm_core",
            "ods_members_t_user_bind_info_rt",
            "`tenant_id`, `id`, `uid`",
            &["tenant_id", "id", "uid"],
            false,
            true,
            10_000,
        );
        assert_eq!(
            comp_3col,
            "SELECT `tenant_id`, `id`, `uid` FROM `crm_core`.`ods_members_t_user_bind_info_rt` WHERE ((`tenant_id` = ? AND `id` = ? AND `uid` > ?) OR (`tenant_id` = ? AND `id` > ?) OR (`tenant_id` > ? AND `tenant_id` < ?)) ORDER BY `tenant_id` ASC, `id` ASC, `uid` ASC LIMIT 10000"
        );
        let comp_3col_params = build_composite_keyset_or_params(
            &[Value::Int(1), Value::Int(2), Value::Int(3)],
            Some(&Value::Int(100)),
        );
        assert_eq!(
            comp_3col_params,
            vec![
                Value::Int(1),
                Value::Int(2),
                Value::Int(3),
                Value::Int(1),
                Value::Int(2),
                Value::Int(1),
                Value::Int(100),
            ]
        );

        // Must disable when any secondary PK column is absent from projected select list
        assert_eq!(
            intra_chunk_pk_pagination_columns(&schema, &plan, &["Id".into(), "CustomerId".into()]),
            None
        );

        // Must disable when secondary PK column has unsupported binary type
        schema.primary_keys = vec!["Id".into(), "RawBin".into()];
        assert_eq!(
            intra_chunk_pk_pagination_columns(
                &schema,
                &plan,
                &["Id".into(), "CustomerId".into(), "RawBin".into()],
            ),
            None
        );
        schema.primary_keys = vec!["Id".into(), "StartTime".into()];

        // Must disable when custom_where is set (avoid ORDER BY PK LIMIT optimizer pitfall)
        plan.custom_where = Some("Status = 1".into());
        assert_eq!(
            intra_chunk_pk_pagination_columns(&schema, &plan, &cols),
            None
        );
        plan.custom_where = None;

        // Must disable when split column is NOT the leading PK column
        plan.pk_column = Some("CustomerId".into());
        assert_eq!(
            intra_chunk_pk_pagination_columns(&schema, &plan, &cols),
            None
        );
        plan.pk_column = Some("StartTime".into());
        assert_eq!(
            intra_chunk_pk_pagination_columns(&schema, &plan, &cols),
            None
        );
        plan.pk_column = Some("Id".into());

        // Unsigned / signed i128 <-> mysql_async::Value conversions
        assert_eq!(i128_to_mysql_value(180318827, false), Value::Int(180318827));
        assert_eq!(i128_to_mysql_value(180318827, true), Value::UInt(180318827));
        assert_eq!(
            i128_to_mysql_value(u64::MAX as i128, false),
            Value::UInt(u64::MAX)
        );
        assert_eq!(mysql_value_to_i128(&Value::Int(-42)), Some(-42));
        assert_eq!(
            mysql_value_to_i128(&Value::UInt(u64::MAX)),
            Some(u64::MAX as i128)
        );
        assert_eq!(
            mysql_value_to_i128(&Value::Bytes(b"180675800".to_vec())),
            Some(180675800)
        );
    }

    #[test]
    fn wide_table_byte_budget_and_composite_anti_collapse_work() {
        // Normal 380B row (cc_call_record) keeps full 10,000 fetch & 20,000 chunk size
        assert_eq!(compute_effective_page_limit(10_000, 380), 10_000);
        assert_eq!(compute_effective_chunk_size(20_000, 380), 20_000);

        // 15 KB row (call_script_assessment) scales down to ~16 MiB page (~1,118 rows)
        assert_eq!(compute_effective_page_limit(10_000, 15_006), 1_118);

        // 108 KB row (oauth2_authorization) scales down to ~155 rows (~16 MiB instead of 1 GB)
        assert_eq!(compute_effective_page_limit(10_000, 108_220), 155);

        // 470 KB row (health_goods_diary_report_analysis) caps at 50 rows/page & 200 rows/chunk
        assert_eq!(compute_effective_page_limit(10_000, 470_964), 50);
        assert_eq!(compute_effective_chunk_size(20_000, 470_964), 200);

        // Low-cardinality composite PK (scp.inbound_call_snapshot: span=459, 12.8M rows)
        // MUST NOT clamp step up to chunk_size=20,000 (which collapsed it into 1 chunk!)
        let (_, comp_step) =
            compute_snapshot_chunk_step(8454, 8912, 12_812_204, 20_000, false, true);
        assert_eq!(comp_step, 1);

        // Single-column PK with small span keeps chunk_size floor
        let (_, single_step) = compute_snapshot_chunk_step(1, 500, 100_000, 20_000, false, false);
        assert_eq!(single_step, 20_000);
    }

    #[test]
    fn sampled_split_points_prefix_eq_and_parallel_keyset_bounds_roundtrip() {
        // Legacy SnapshotPlanBounds JSON without new optional fields must deserialize cleanly
        let legacy: SnapshotPlanBounds = serde_json::from_str(
            r#"{"pk_column":"Id","min_id":"1","max_id":"100","step":"20"}"#,
        )
        .unwrap();
        assert!(legacy.prefix_eq.is_empty());
        assert!(legacy.split_points.is_empty());
        assert!(legacy.keyset_split_points.is_empty());

        // 1. Sampled skewed integer split_points + prefix_eq (e.g. oms_delivery_batch_goods / media_bill_control)
        let sampled_bounds = SnapshotPlanBounds {
            pk_column: "source_row_id".into(),
            min_id: "1".into(),
            max_id: "100000000000".into(),
            step: "1".into(),
            prefix_eq: vec![("source_id".into(), "1".into())],
            split_points: vec!["1".into(), "50000".into(), "100000".into(), "100000000000".into()],
            keyset_pk_columns: Vec::new(),
            keyset_split_points: Vec::new(),
        };
        let chunks = build_mysql_chunks_from_bounds(&sampled_bounds, None).unwrap();
        assert_eq!(chunks.len(), 3);
        assert_eq!(chunks[0].lower_inclusive.as_deref(), Some("1"));
        assert_eq!(chunks[0].upper_exclusive.as_deref(), Some("50000"));
        assert!(!chunks[0].upper_inclusive);
        assert_eq!(chunks[0].prefix_eq, vec![("source_id".into(), "1".into())]);
        assert_eq!(chunks[2].lower_inclusive.as_deref(), Some("100000"));
        assert_eq!(chunks[2].upper_exclusive.as_deref(), Some("100000000000"));
        assert!(chunks[2].upper_inclusive);

        // Verify prefix_eq SQL generation and eligibility on PK(source_id, source_row_id)
        let media_schema = TableSchema {
            database: "scp".into(),
            table: "media_bill_control".into(),
            columns: vec![
                rustcdc_schema::ColumnSchema::from_raw_type("source_id", "bigint"),
                rustcdc_schema::ColumnSchema::from_raw_type("source_row_id", "bigint"),
                rustcdc_schema::ColumnSchema::from_raw_type("payload", "varchar(64)"),
            ],
            primary_keys: vec!["source_id".into(), "source_row_id".into()],
            unique_keys: vec![],
            comment: None,
            table_model: None,
        };
        let media_cols = vec!["source_id".into(), "source_row_id".into(), "payload".into()];
        assert_eq!(
            intra_chunk_pk_pagination_columns(&media_schema, &chunks[0], &media_cols),
            Some(vec![("source_row_id".into(), 1)])
        );
        let prefix_sql = build_intra_chunk_pk_page_sql_with_prefix(
            "scp",
            "media_bill_control",
            "`source_id`, `source_row_id`, `payload`",
            &chunks[0].prefix_eq,
            "source_row_id",
            1,
            true,
            50_000,
            false,
            10_000,
        )
        .unwrap();
        assert_eq!(
            prefix_sql,
            "SELECT `source_id`, `source_row_id`, `payload` FROM `scp`.`media_bill_control` WHERE `source_id` = 1 AND (`source_row_id` >= 1 AND `source_row_id` < 50000) ORDER BY `source_id` ASC, `source_row_id` ASC LIMIT 10000"
        );

        // 2. Parallel sampled non-integer keyset chunks: (-inf, p0], (p0, p1], (p1, +inf)
        let ks_bounds = SnapshotPlanBounds {
            pk_column: "ChildType".into(),
            keyset_pk_columns: vec!["ChildType".into(), "SaasId".into()],
            keyset_split_points: vec![
                vec!["courier".into(), "100000".into()],
                vec!["courier".into(), "200000".into()],
            ],
            ..Default::default()
        };
        let ks_chunks = build_mysql_chunks_from_bounds(&ks_bounds, None).unwrap();
        assert_eq!(ks_chunks.len(), 3);
        assert!(ks_chunks[0].is_keyset_range());
        assert_eq!(ks_chunks[0].keyset_lower_exclusive, None);
        assert_eq!(
            ks_chunks[0].keyset_upper_inclusive,
            Some(vec!["courier".into(), "100000".into()])
        );
        assert_eq!(
            ks_chunks[1].keyset_lower_exclusive,
            Some(vec!["courier".into(), "100000".into()])
        );
        assert_eq!(
            ks_chunks[1].keyset_upper_inclusive,
            Some(vec!["courier".into(), "200000".into()])
        );
        assert_eq!(
            ks_chunks[2].keyset_lower_exclusive,
            Some(vec!["courier".into(), "200000".into()])
        );
        assert_eq!(ks_chunks[2].keyset_upper_inclusive, None);

        // Same leading ChildType factors out common prefix for single razor-sharp range scan!
        let (same_prefix_sql, same_params) = build_bounded_keyset_page_sql_and_params(
            "zhaoqing",
            "mta_call_child_id_mapping",
            "`ChildType`, `SaasId`",
            &["ChildType", "SaasId"],
            Some(&[Value::Bytes(b"courier".to_vec()), Value::Int(100_000)]),
            Some(&[Value::Bytes(b"courier".to_vec()), Value::Int(200_000)]),
            10_000,
        );
        assert_eq!(
            same_prefix_sql,
            "SELECT `ChildType`, `SaasId` FROM `zhaoqing`.`mta_call_child_id_mapping` WHERE `ChildType` = ? AND (`SaasId` > ? AND `SaasId` <= ?) ORDER BY `ChildType` ASC, `SaasId` ASC LIMIT 10000"
        );
        assert_eq!(
            same_params,
            mysql_async::Params::Positional(vec![
                Value::Bytes(b"courier".to_vec()),
                Value::Int(100_000),
                Value::Int(200_000),
            ])
        );

        // Different leading ChildType uses expanded OR for both lower > and upper <=
        let (cross_sql, _) = build_bounded_keyset_page_sql_and_params(
            "zhaoqing",
            "mta_call_child_id_mapping",
            "`ChildType`, `SaasId`",
            &["ChildType", "SaasId"],
            Some(&[Value::Bytes(b"a".to_vec()), Value::Int(10)]),
            Some(&[Value::Bytes(b"b".to_vec()), Value::Int(20)]),
            10_000,
        );
        assert_eq!(
            cross_sql,
            "SELECT `ChildType`, `SaasId` FROM `zhaoqing`.`mta_call_child_id_mapping` WHERE ((`ChildType` = ? AND `SaasId` > ?) OR (`ChildType` > ?)) AND ((`ChildType` = ? AND `SaasId` <= ?) OR (`ChildType` < ?)) ORDER BY `ChildType` ASC, `SaasId` ASC LIMIT 10000"
        );

        // 3-column composite PK: upper <= predicate MUST use `<` on intermediate columns
        // and `<=` ONLY on the final column so `(k1=1, k2=5, k3=999)` is not matched for upper `(1, 5, 10)`.
        assert_eq!(
            build_composite_keyset_le_predicate(&["k1", "k2", "k3"]),
            "((`k1` = ? AND `k2` = ? AND `k3` <= ?) OR (`k1` = ? AND `k2` < ?) OR (`k1` < ?))"
        );
    }

    #[tokio::test]
    async fn coalescing_emitter_ships_immediately_when_idle_and_coalesces_under_backpressure() {
        let mk_rows = |n: usize| -> Vec<RowRecord> {
            (0..n)
                .map(|i| RowRecord {
                    columns: vec!["id".into()],
                    values: vec![rustcdc_protocol::CellValue::Int(i as i64)],
                })
                .collect()
        };

        let (tx, mut rx) = tokio::sync::mpsc::channel::<Vec<RowRecord>>(1);
        let mut emitter = CoalescingEmitter::new(tx, 1_000);
        // 1. Channel idle -> Page 1 ships immediately without blocking (1,000 rows)
        emitter.emit(mk_rows(1_000), 100_000).await.unwrap();
        // 2. Channel now full (Page 1 unconsumed) -> Page 2 & Page 3 coalesce into pending (2,000 rows)
        emitter.emit(mk_rows(1_000), 100_000).await.unwrap();
        emitter.emit(mk_rows(1_000), 100_000).await.unwrap();

        let first = rx.recv().await.unwrap();
        assert_eq!(first.len(), 1_000);

        emitter.finish().await.unwrap();
        let coalesced = rx.recv().await.unwrap();
        assert_eq!(coalesced.len(), 2_000);
        assert!(rx.recv().await.is_none());
    }

    #[test]
    fn enum_pk_rejected_for_keyset_and_decimal_date_cursor_handled_accurately() {
        let mut enum_col = rustcdc_schema::ColumnSchema::from_raw_type("st", "enum('z','a')");
        enum_col.is_primary_key = true;
        let enum_schema = TableSchema {
            database: "app".into(),
            table: "t_enum".into(),
            columns: vec![enum_col],
            primary_keys: vec!["st".into()],
            unique_keys: vec![],
            comment: None,
            table_model: None,
        };
        assert!(
            eligible_keyset_pk_columns(&enum_schema).is_none(),
            "ENUM primary keys must NOT use value-based keyset pagination (ordinal vs lexical mismatch)"
        );

        // Path 2 prefix equality must match Value::Date vs Value::Bytes("2026-01-01")
        let (sql, _params) = build_bounded_keyset_page_sql_and_params(
            "app",
            "t_date",
            "`biz_date`, `id`",
            &["biz_date", "id"],
            Some(&[Value::Date(2026, 1, 1, 0, 0, 0, 0), Value::Int(10)]),
            Some(&[Value::Bytes(b"2026-01-01".to_vec()), Value::Int(20)]),
            1000,
        );
        assert!(
            sql.contains("`biz_date` = ? AND (`id` > ? AND `id` <= ?)"),
            "identical Date vs Bytes leading prefix should factor out equality predicate, got: {sql}"
        );

        let mut dec_pk = rustcdc_schema::ColumnSchema::from_raw_type("id", "decimal(20,0)");
        dec_pk.is_primary_key = true;
        dec_pk.numeric_precision = Some(20);
        dec_pk.numeric_scale = Some(0);
        let dec_schema = TableSchema {
            database: "app".into(),
            table: "t_dec".into(),
            columns: vec![dec_pk],
            primary_keys: vec!["id".into()],
            unique_keys: vec![],
            comment: None,
            table_model: None,
        };
        let ks_sql = build_keyset_page_sql_with_schema(KeysetPageSqlSpec {
            database: "app",
            table: "t_dec",
            select_cols: &["id".into()],
            pk_columns: &["id".into()],
            schema: Some(&dec_schema),
            custom_where: None,
            has_cursor: true,
            page_size: 1000,
        });
        assert!(
            ks_sql.contains("`id` > CAST(? AS DECIMAL(20, 0))"),
            "keyset pagination on DECIMAL PK must emit CAST(? AS DECIMAL(p, s)), got: {ks_sql}"
        );

        // Bounded keyset query preserves custom_where alongside keyset bounds
        let (bounded_sql, _) = build_bounded_keyset_page_sql_and_params_with_schemas(
            BoundedKeysetPageQuery {
                database: "app",
                table: "t_dec",
                select_list: "`val`, `id`",
                pk_names: &["id"],
                pk_schemas: &[Some(dec_schema.columns[0].clone())],
                lower_excl: Some(&[Value::Bytes(b"100000000000000001".to_vec())]),
                upper_incl: Some(&[Value::Bytes(b"100000000000000099".to_vec())]),
                custom_where: Some("tenant_id = 7"),
                page_limit: 500,
            },
        );
        assert!(
            bounded_sql.contains("(tenant_id = 7)")
                && bounded_sql.contains("CAST(? AS DECIMAL(20, 0))"),
            "bounded keyset query must include custom_where and DECIMAL cast, got: {bounded_sql}"
        );

        // Intra-chunk composite PK with trailing DECIMAL(20,2) must emit CAST(? AS DECIMAL(20, 2))
        let int_col = rustcdc_schema::ColumnSchema::from_raw_type("tenant_id", "bigint");
        let mut amt_col = rustcdc_schema::ColumnSchema::from_raw_type("seq_dec", "decimal(20,2)");
        amt_col.numeric_precision = Some(20);
        amt_col.numeric_scale = Some(2);
        let intra_sql = build_intra_chunk_composite_pk_page_sql_with_prefix_and_schemas(
            "app",
            "t_comp",
            "`tenant_id`, `seq_dec`",
            &[],
            &["tenant_id", "seq_dec"],
            &[Some(int_col), Some(amt_col)],
            true,
            true,
            1000,
        )
        .unwrap();
        assert!(
            intra_sql.contains("CAST(? AS DECIMAL(20, 2))"),
            "intra-chunk composite PK must cast trailing DECIMAL PKs, got: {intra_sql}"
        );
    }
}
