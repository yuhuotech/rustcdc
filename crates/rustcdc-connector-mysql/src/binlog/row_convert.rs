use super::value_decode::binlog_value_to_cell_with_opts;
use anyhow::{anyhow, Result};
use mysql_async::binlog::row::BinlogRow;
use mysql_async::binlog::value::BinlogValue;
use rustcdc_protocol::{DmlOp, RowRecord};
use rustcdc_schema::TableSchema;

/// Converts a `BinlogRow` (or merged `before` + `after` pair for `UPDATE`) into a `RowRecord`.
///
/// Correctly handles both `binlog_row_image=FULL` and `binlog_row_image=MINIMAL`:
/// - `mysql_common::binlog::row::BinlogRow` stores ONLY columns whose bit is set in
///   `columns_before_image` / `columns_after_image` as a **dense** vector.
/// - `before_ordinals` / `after_ordinals` map each dense entry back to its real table column ordinal.
/// - Omitted ordinals are excluded from `RowRecord.columns` so partial `MINIMAL` inserts/updates
///   never shift columns or overwrite untouched columns with NULL.
/// - Explicit `BinlogValue::Value(Value::NULL)` IS included whenever its bit is set.
#[allow(clippy::too_many_arguments)]
pub fn binlog_rows_to_record(
    before: Option<&BinlogRow>,
    before_ordinals: Option<&[usize]>,
    after: Option<&BinlogRow>,
    after_ordinals: Option<&[usize]>,
    num_table_cols: usize,
    op: DmlOp,
    schema: Option<&TableSchema>,
) -> RowRecord {
    binlog_rows_to_records_with_tz(
        before,
        before_ordinals,
        after,
        after_ordinals,
        num_table_cols,
        op,
        schema,
        "Asia/Shanghai",
    )
    .ok()
    .and_then(|mut v| v.pop().map(|(_, r)| r))
    .unwrap_or(RowRecord {
        columns: Vec::new(),
        values: Vec::new(),
    })
}
/// Converts a decoded `BinlogRow` (before/after) into one or more `(DmlOp, RowRecord)` events,
/// honoring exact `before_ordinals`/`after_ordinals` bitmaps so `binlog_row_image=MINIMAL`
/// never shifts column positions, and using `schema` + `tz_str` for accurate unsigned/timestamp/enum/set decoding.
///
/// When an `UPDATE` modifies any primary key column, emits `(Delete, before_pk_row)` followed by
/// `(Insert, after_row)` so target tables never retain orphaned old-PK rows.
#[allow(clippy::too_many_arguments)]
pub fn binlog_rows_to_records_with_tz(
    before: Option<&BinlogRow>,
    before_ordinals: Option<&[usize]>,
    after: Option<&BinlogRow>,
    after_ordinals: Option<&[usize]>,
    num_table_cols: usize,
    op: DmlOp,
    schema: Option<&TableSchema>,
    tz_str: &str,
) -> Result<Vec<(DmlOp, RowRecord)>> {
    Ok(binlog_rows_to_events_with_tz(
        before,
        before_ordinals,
        after,
        after_ordinals,
        num_table_cols,
        op,
        schema,
        tz_str,
    )?
    .into_iter()
    .map(|(op, row, _)| (op, row))
    .collect())
}

/// Variant of `binlog_rows_to_records_with_tz` that also preserves the pre-image `before_row`
/// on `UPDATE` events so downstream row filters (`where_filter`) can detect rows entering/leaving
/// the filter predicate.
#[allow(clippy::too_many_arguments)]
pub fn binlog_rows_to_events_with_tz(
    before: Option<&BinlogRow>,
    before_ordinals: Option<&[usize]>,
    after: Option<&BinlogRow>,
    after_ordinals: Option<&[usize]>,
    num_table_cols: usize,
    op: DmlOp,
    schema: Option<&TableSchema>,
    tz_str: &str,
) -> Result<Vec<(DmlOp, RowRecord, Option<RowRecord>)>> {
    binlog_rows_to_events_with_tz_opts(
        before,
        before_ordinals,
        after,
        after_ordinals,
        num_table_cols,
        op,
        schema,
        tz_str,
        true,
    )
}

/// Configurable variant of `binlog_rows_to_events_with_tz`. When `retain_before_row` is `false`
/// (tables without `where_filter`), avoids decoding/retaining the full pre-image `before_row` on
/// non-PK `UPDATE`s, cutting UPDATE memory usage and CPU decoding overhead roughly in half while
/// still detecting primary-key updates accurately.
#[allow(clippy::too_many_arguments)]
pub fn binlog_rows_to_events_with_tz_opts(
    before: Option<&BinlogRow>,
    before_ordinals: Option<&[usize]>,
    after: Option<&BinlogRow>,
    after_ordinals: Option<&[usize]>,
    num_table_cols: usize,
    op: DmlOp,
    schema: Option<&TableSchema>,
    tz_str: &str,
    retain_before_row: bool,
) -> Result<Vec<(DmlOp, RowRecord, Option<RowRecord>)>> {
    binlog_rows_to_events_with_tz_and_adjuster(
        before,
        before_ordinals,
        after,
        after_ordinals,
        num_table_cols,
        op,
        schema,
        tz_str,
        retain_before_row,
        true,
    )
}

#[allow(clippy::too_many_arguments)]
pub fn binlog_rows_to_events_with_tz_and_adjuster(
    before: Option<&BinlogRow>,
    before_ordinals: Option<&[usize]>,
    after: Option<&BinlogRow>,
    after_ordinals: Option<&[usize]>,
    num_table_cols: usize,
    op: DmlOp,
    schema: Option<&TableSchema>,
    tz_str: &str,
    retain_before_row: bool,
    enable_time_adjuster: bool,
) -> Result<Vec<(DmlOp, RowRecord, Option<RowRecord>)>> {
    let total_cols = num_table_cols
        .max(schema.map(|s| s.columns.len()).unwrap_or(0))
        .max(before.map(|r| r.len()).unwrap_or(0))
        .max(after.map(|r| r.len()).unwrap_or(0));

    let mut before_sparse: Vec<Option<&BinlogValue>> = vec![None; total_cols];
    if let Some(b_row) = before {
        if let Some(ords) = before_ordinals {
            for (dense_idx, &ord) in ords.iter().enumerate() {
                if ord < total_cols {
                    before_sparse[ord] = b_row.as_ref(dense_idx);
                }
            }
        } else {
            for (idx, slot) in before_sparse.iter_mut().enumerate().take(b_row.len().min(total_cols)) {
                *slot = b_row.as_ref(idx);
            }
        }
    }

    let mut after_sparse: Vec<Option<&BinlogValue>> = vec![None; total_cols];
    if let Some(a_row) = after {
        if let Some(ords) = after_ordinals {
            for (dense_idx, &ord) in ords.iter().enumerate() {
                if ord < total_cols {
                    after_sparse[ord] = a_row.as_ref(dense_idx);
                }
            }
        } else {
            for (idx, slot) in after_sparse.iter_mut().enumerate().take(a_row.len().min(total_cols)) {
                *slot = a_row.as_ref(idx);
            }
        }
    }

    let build_from_slice = |sparse: &[Option<&BinlogValue>]| -> Result<RowRecord> {
        let mut columns = Vec::with_capacity(total_cols);
        let mut values = Vec::with_capacity(total_cols);
        for (ord, bv_opt) in sparse.iter().enumerate() {
            let Some(bv) = bv_opt else {
                continue;
            };
            let col_schema = schema.and_then(|s| s.columns.get(ord));
            let col_name = col_schema
                .map(|c| c.name.clone())
                .unwrap_or_else(|| format!("col_{}", ord));
            let cell = binlog_value_to_cell_with_opts(
                bv,
                col_schema,
                tz_str,
                enable_time_adjuster,
            )?;
            columns.push(col_name);
            values.push(cell);
        }
        Ok(RowRecord { columns, values })
    };

    if op == DmlOp::Update && before.is_some() && after.is_some() {
        let merged_sparse: Vec<Option<&BinlogValue>> = (0..total_cols)
            .map(|ord| after_sparse[ord].or(before_sparse[ord]))
            .collect();
        let merged_after = build_from_slice(&merged_sparse)?;

        // Fast path: when downstream does not need `before_row` (no `where_filter`), only decode
        // primary-key columns from `before_sparse` to detect PK changes, and materialize the full
        // `before_rec` ONLY in the rare case that a primary key actually changed.
        if !retain_before_row {
            let mut pk_changed = false;
            if let Some(sc) = schema {
                if !sc.primary_keys.is_empty() {
                    let mut before_pk_vals: Vec<Option<String>> =
                        Vec::with_capacity(sc.primary_keys.len());
                    let mut all_pk_present = true;
                    for pk in &sc.primary_keys {
                        let Some(ord) = sc
                            .columns
                            .iter()
                            .position(|c| c.name.eq_ignore_ascii_case(pk))
                        else {
                            all_pk_present = false;
                            break;
                        };
                        let Some(bv) = before_sparse.get(ord).and_then(|v| *v) else {
                            all_pk_present = false;
                            break;
                        };
                        if merged_after.get(pk).is_none() {
                            all_pk_present = false;
                            break;
                        }
                        let cell = binlog_value_to_cell_with_opts(
                            bv,
                            sc.columns.get(ord),
                            tz_str,
                            enable_time_adjuster,
                        )?;
                        before_pk_vals.push(cell.to_display_string());
                    }
                    if all_pk_present
                        && before_pk_vals != merged_after.primary_key_tuple(&sc.primary_keys)
                    {
                        pk_changed = true;
                    }
                }
            }
            if !pk_changed {
                return Ok(vec![(DmlOp::Update, merged_after, None)]);
            }
            let before_rec = build_from_slice(&before_sparse)?;
            if let Some(sc) = schema {
                if !sc.columns.is_empty() && merged_after.columns.len() < sc.columns.len() {
                    return Err(anyhow!(
                        "FATAL_POLICY_ERROR: MySQL binlog_row_image=MINIMAL 下检测到主键更新且行镜像列不全 ({}.{} 仅含 {}/{} 列)，拆分为 Delete+Insert 会导致未修改非主键列永久丢失，请将源库 binlog_row_image 设为 FULL",
                        sc.database,
                        sc.table,
                        merged_after.columns.len(),
                        sc.columns.len()
                    ));
                }
            }
            return Ok(vec![
                (DmlOp::Delete, before_rec, None),
                (DmlOp::Insert, merged_after, None),
            ]);
        }

        let before_rec = build_from_slice(&before_sparse)?;
        if let Some(sc) = schema {
            if !sc.primary_keys.is_empty() {
                let has_all_before_pks = sc
                    .primary_keys
                    .iter()
                    .all(|pk| before_rec.get(pk).is_some());
                let has_all_after_pks = sc
                    .primary_keys
                    .iter()
                    .all(|pk| merged_after.get(pk).is_some());
                if has_all_before_pks
                    && has_all_after_pks
                    && before_rec.primary_key_tuple(&sc.primary_keys)
                        != merged_after.primary_key_tuple(&sc.primary_keys)
                {
                    if !sc.columns.is_empty() && merged_after.columns.len() < sc.columns.len() {
                        return Err(anyhow!(
                            "FATAL_POLICY_ERROR: MySQL binlog_row_image=MINIMAL 下检测到主键更新且行镜像列不全 ({}.{} 仅含 {}/{} 列)，拆分为 Delete+Insert 会导致未修改非主键列永久丢失，请将源库 binlog_row_image 设为 FULL",
                            sc.database,
                            sc.table,
                            merged_after.columns.len(),
                            sc.columns.len()
                        ));
                    }
                    return Ok(vec![
                        (DmlOp::Delete, before_rec, None),
                        (DmlOp::Insert, merged_after, None),
                    ]);
                }
            }
        }
        return Ok(vec![(DmlOp::Update, merged_after, Some(before_rec))]);
    }

    let rec = match op {
        DmlOp::Delete => build_from_slice(&before_sparse)?,
        DmlOp::Insert | DmlOp::Update => {
            let merged_sparse: Vec<Option<&BinlogValue>> = (0..total_cols)
                .map(|ord| after_sparse[ord].or(before_sparse[ord]))
                .collect();
            build_from_slice(&merged_sparse)?
        }
    };
    Ok(vec![(op, rec, None)])
}
