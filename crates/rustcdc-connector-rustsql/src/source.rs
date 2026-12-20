use crate::catalog::introspect_table_on_client;
use crate::types::{
    apply_consistency_hint, escape_sqlite_ident, find_col, is_rustsql_integer_type,
    sql_value_to_cell,
};
use crate::wire::{EngineHint, SqlValue};
use crate::RustSqlConnector;
use anyhow::{Context, Result};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use tracing::warn;
use rustcdc_connector_api::{BatchCallback, BatchSource, SplitPlan};
use rustcdc_protocol::{ResourceId, RowRecord};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RustSqlSplitSpec {
    pub where_clause: Option<String>,
    #[serde(default)]
    pub custom_sql: Option<String>,
}

/// Build balanced integer range splits (plus `IS NULL` split if nullable) for concurrent reading.
pub fn build_rustsql_integer_splits(
    resource: &ResourceId,
    split_col: &str,
    base_where: Option<&str>,
    is_nullable: bool,
    min_max: Option<(i64, i64)>,
    parts: u32,
) -> Result<Vec<SplitPlan>> {
    let base_where_owned = base_where
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from);
    let col_id = escape_sqlite_ident(split_col);

    let make_null_split = |sid: u64| -> Result<SplitPlan> {
        let null_pred = format!("{} IS NULL", col_id);
        let combined = match &base_where_owned {
            Some(w) => format!("({}) AND ({})", w, null_pred),
            None => null_pred,
        };
        Ok(SplitPlan {
            split_id: sid,
            description: format!("rustsql {} split {} (IS NULL)", resource, sid),
            spec: serde_json::to_value(RustSqlSplitSpec {
                where_clause: Some(combined),
                custom_sql: None,
            })?,
            estimated_rows: None,
        })
    };

    let Some((lo, hi)) = min_max else {
        if is_nullable {
            return Ok(vec![make_null_split(0)?]);
        }
        return Ok(Vec::new());
    };

    if hi <= lo || parts <= 1 {
        return Ok(vec![SplitPlan {
            split_id: 0,
            description: format!("rustsql {} single split", resource),
            spec: serde_json::to_value(RustSqlSplitSpec {
                where_clause: base_where_owned,
                custom_sql: None,
            })?,
            estimated_rows: Some(1),
        }]);
    }

    let span = (hi as i128 - lo as i128 + 1).max(1);
    let step = (span / parts as i128).max(1);
    let mut splits = Vec::new();
    let mut cur = lo as i128;
    let mut sid = 0u64;
    while cur <= hi as i128 {
        let next = cur + step;
        let is_last = (sid as u32 + 1 >= parts) || next > hi as i128;
        let range = if is_last {
            format!("({0} >= {1} AND {0} <= {2})", col_id, cur, hi)
        } else {
            format!("({0} >= {1} AND {0} < {2})", col_id, cur, next)
        };
        let combined = match &base_where_owned {
            Some(w) => format!("({}) AND {}", w, range),
            None => range,
        };
        splits.push(SplitPlan {
            split_id: sid,
            description: format!("rustsql {} split {}", resource, sid),
            spec: serde_json::to_value(RustSqlSplitSpec {
                where_clause: Some(combined),
                custom_sql: None,
            })?,
            estimated_rows: None,
        });
        sid += 1;
        if is_last {
            break;
        }
        cur = next;
    }
    if is_nullable {
        splits.push(make_null_split(sid)?);
    }
    Ok(splits)
}

#[async_trait]
impl BatchSource for RustSqlConnector {
    async fn plan_splits(
        &self,
        resource: &ResourceId,
        split_key: Option<&str>,
        filter: Option<&str>,
        concurrency: u32,
    ) -> Result<Vec<SplitPlan>> {
        let base_where = filter
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(String::from);

        if let Some(ref csql) = self.cfg.custom_sql {
            return Ok(vec![SplitPlan {
                split_id: 0,
                description: format!("rustsql custom_sql {}", resource),
                spec: serde_json::to_value(RustSqlSplitSpec {
                    where_clause: base_where,
                    custom_sql: Some(csql.clone()),
                })?,
                estimated_rows: None,
            }]);
        }

        let parts = concurrency.clamp(1, 32);

        let single_fallback = || -> Result<Vec<SplitPlan>> {
            Ok(vec![SplitPlan {
                split_id: 0,
                description: format!("rustsql {} full scan", resource),
                spec: serde_json::to_value(RustSqlSplitSpec {
                    where_clause: base_where.clone(),
                    custom_sql: None,
                })?,
                estimated_rows: None,
            }])
        };

        if parts <= 1 {
            return single_fallback();
        }

        let db = self.resolve_db_name(&resource.namespace);
        let mut client = self.connect_db(Some(&db)).await?;
        let schema = introspect_table_on_client(
            &mut client,
            &db,
            &resource.name,
            self.cfg.consistency.as_deref(),
        )
        .await?;

        // Choose split column: explicit integer split_key -> single integer PK -> implicit _rowid_ (non-WITHOUT ROWID)
        let candidate: Option<(String, bool)> = if let Some(sk) =
            split_key.map(str::trim).filter(|s| !s.is_empty())
        {
            match find_col(&schema, sk) {
                Some(col) if is_rustsql_integer_type(&col.raw_column_type) => {
                    Some((col.name.clone(), col.nullable))
                }
                Some(col) => {
                    warn!(
                        "RustSQL split_key '{}' on {}.{} has non-integer type '{}'; falling back to single split",
                        sk, db, resource.name, col.raw_column_type
                    );
                    None
                }
                None => {
                    warn!(
                        "RustSQL split_key '{}' not found on {}.{}; falling back to single split",
                        sk, db, resource.name
                    );
                    None
                }
            }
        } else if schema.primary_keys.len() == 1 {
            find_col(&schema, &schema.primary_keys[0])
                .filter(|c| is_rustsql_integer_type(&c.raw_column_type))
                .map(|c| (c.name.clone(), c.nullable))
        } else if schema.table_model.as_deref() != Some("RUSTSQL_WITHOUT_ROWID")
            && find_col(&schema, "_rowid_").is_none()
        {
            Some(("_rowid_".to_string(), false))
        } else {
            None
        };

        let Some((col_name, is_nullable)) = candidate else {
            return single_fallback();
        };

        let tbl_id = escape_sqlite_ident(&resource.name);
        let col_id = escape_sqlite_ident(&col_name);
        let mm_raw = match &base_where {
            Some(w) => format!(
                "SELECT MIN({0}), MAX({0}) FROM {1} WHERE ({2}) AND typeof({0}) = 'integer'",
                col_id, tbl_id, w
            ),
            None => format!(
                "SELECT MIN({0}), MAX({0}) FROM {1} WHERE typeof({0}) = 'integer'",
                col_id, tbl_id
            ),
        };
        let mm_sql = apply_consistency_hint(&mm_raw, self.cfg.consistency.as_deref());
        let mm_out = match client.query(&mm_sql, &[], EngineHint::Sqlite).await {
            Ok(o) => o,
            Err(e) => {
                warn!(
                    "RustSQL plan_splits MIN/MAX failed on {}.{}: {}; falling back to single split",
                    db, resource.name, e
                );
                return single_fallback();
            }
        };

        // Guard against mixed-type (SQLite dynamic typing) split column values: if any non-integer
        // non-NULL rows exist in the split column, fall back safely to single scan to avoid skipping rows.
        if col_name != "_rowid_" {
            let mixed_raw = match &base_where {
                Some(w) => format!(
                    "SELECT 1 FROM {1} WHERE ({2}) AND {0} IS NOT NULL AND typeof({0}) != 'integer' LIMIT 1",
                    col_id, tbl_id, w
                ),
                None => format!(
                    "SELECT 1 FROM {1} WHERE {0} IS NOT NULL AND typeof({0}) != 'integer' LIMIT 1",
                    col_id, tbl_id
                ),
            };
            match client
                .query(
                    &apply_consistency_hint(&mixed_raw, self.cfg.consistency.as_deref()),
                    &[],
                    EngineHint::Sqlite,
                )
                .await
            {
                Ok(mixed_out) if !mixed_out.rows.is_empty() => {
                    warn!(
                        "RustSQL {}.{} column '{}' contains mixed dynamic types; falling back to single scan",
                        db, resource.name, col_name
                    );
                    return single_fallback();
                }
                Ok(_) => {}
                Err(e) => {
                    warn!(
                        "RustSQL {}.{} mixed-type check on '{}' failed ({}); falling back to single scan",
                        db, resource.name, col_name, e
                    );
                    return single_fallback();
                }
            }
        }

        let min_max = mm_out.rows.first().and_then(|r| {
            match (r.first(), r.get(1)) {
                (Some(SqlValue::Integer(lo)), Some(SqlValue::Integer(hi))) => Some((*lo, *hi)),
                _ => None,
            }
        });

        build_rustsql_integer_splits(
            resource,
            &col_name,
            base_where.as_deref(),
            is_nullable,
            min_max,
            parts,
        )
    }

    async fn read_split(
        &self,
        resource: &ResourceId,
        columns: &[String],
        split: &SplitPlan,
        batch_size: usize,
        on_batch: &mut BatchCallback<'_>,
    ) -> Result<u64> {
        let split_spec: RustSqlSplitSpec = serde_json::from_value(split.spec.clone())
            .context("invalid RustSQL split spec")?;
        let db = self.resolve_db_name(&resource.namespace);
        let mut client = self.connect_db(Some(&db)).await?;
        let cap = batch_size.clamp(1, 50_000);

        if let Some(csql) = split_spec
            .custom_sql
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let trimmed_sql = csql.trim_end_matches(';').trim();
            let raw_sql = match split_spec
                .where_clause
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                Some(w) => format!(
                    "SELECT * FROM ({}) AS _rustcdc_csql WHERE {}",
                    trimmed_sql, w
                ),
                None => trimmed_sql.to_string(),
            };
            let sql = apply_consistency_hint(&raw_sql, self.cfg.consistency.as_deref());
            let header = client
                .begin_query_stream(&sql, &[], self.cfg.engine_hint)
                .await?;
            let out_cols: Vec<String> = header.iter().map(|c| c.name.clone()).collect();
            let mut total = 0u64;
            let mut pending: Vec<RowRecord> = Vec::with_capacity(cap);
            while let Some(chunk_rows) = client.next_query_chunk().await? {
                for raw_row in chunk_rows {
                    let row_cols = if out_cols.is_empty() {
                        (0..raw_row.len()).map(|i| format!("col_{}", i)).collect()
                    } else {
                        out_cols.clone()
                    };
                    let values = raw_row
                        .iter()
                        .map(|v| sql_value_to_cell(v, None))
                        .collect();
                    pending.push(RowRecord {
                        columns: row_cols,
                        values,
                    });
                    if pending.len() >= cap {
                        let batch = std::mem::replace(&mut pending, Vec::with_capacity(cap));
                        total = total.saturating_add(batch.len() as u64);
                        on_batch(batch).await?;
                    }
                }
            }
            if !pending.is_empty() {
                total = total.saturating_add(pending.len() as u64);
                on_batch(pending).await?;
            }
            return Ok(total);
        }

        let schema = introspect_table_on_client(
            &mut client,
            &db,
            &resource.name,
            self.cfg.consistency.as_deref(),
        )
        .await?;

        let effective_cols: Vec<String> = if columns.is_empty() {
            schema.columns.iter().map(|c| c.name.clone()).collect()
        } else {
            columns.to_vec()
        };
        if effective_cols.is_empty() {
            return Ok(0);
        }

        let col_schemas: Vec<Option<&rustcdc_schema::ColumnSchema>> = effective_cols
            .iter()
            .map(|c| find_col(&schema, c))
            .collect();

        let select_list = effective_cols
            .iter()
            .map(|c| escape_sqlite_ident(c))
            .collect::<Vec<_>>()
            .join(", ");
        let tbl_id = escape_sqlite_ident(&resource.name);

        let raw_sql = match split_spec.where_clause.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
            Some(w) => format!("SELECT {} FROM {} WHERE {}", select_list, tbl_id, w),
            None => format!("SELECT {} FROM {}", select_list, tbl_id),
        };
        let sql = apply_consistency_hint(&raw_sql, self.cfg.consistency.as_deref());

        let mut total = 0u64;
        let mut pending: Vec<RowRecord> = Vec::with_capacity(cap);
        // Stream wire chunks directly from SQLite WAL snapshot without OFFSET O(N^2) overhead.
        let _header = client
            .begin_query_stream(&sql, &[], EngineHint::Sqlite)
            .await?;
        while let Some(chunk_rows) = client.next_query_chunk().await? {
            for raw_row in chunk_rows {
                let mut values = Vec::with_capacity(effective_cols.len());
                for (idx, cs) in col_schemas.iter().enumerate() {
                    let cell = raw_row
                        .get(idx)
                        .map(|v| sql_value_to_cell(v, *cs))
                        .unwrap_or(rustcdc_protocol::CellValue::Null);
                    values.push(cell);
                }
                pending.push(RowRecord {
                    columns: effective_cols.clone(),
                    values,
                });
                if pending.len() >= cap {
                    let batch = std::mem::replace(&mut pending, Vec::with_capacity(cap));
                    total = total.saturating_add(batch.len() as u64);
                    on_batch(batch).await?;
                }
            }
        }

        if !pending.is_empty() {
            total = total.saturating_add(pending.len() as u64);
            on_batch(pending).await?;
        }
        Ok(total)
    }
}
