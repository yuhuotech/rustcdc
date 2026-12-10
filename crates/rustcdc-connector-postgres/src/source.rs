use anyhow::Result;
use async_trait::async_trait;
use futures::StreamExt;
use serde::{Deserialize, Serialize};
use tracing::warn;
use rustcdc_connector_api::{BatchCallback, BatchSource, CatalogClient, SplitPlan};
use rustcdc_protocol::ResourceId;

use crate::client::PostgresConnector;
use crate::decode::pg_row_to_record;
use crate::types::{build_pg_select_list, escape_pg_ident, normalize_pg_timestamptz_offset};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct PgSplitSpec {
    pub(crate) where_clause: Option<String>,
    #[serde(default)]
    pub(crate) custom_sql: Option<String>,
}

pub fn is_pg_integer_split_udt(udt_name: &str) -> bool {
    matches!(
        udt_name.trim().to_ascii_lowercase().as_str(),
        "int2" | "int4" | "int8"
    )
}

pub fn is_pg_string_split_udt(udt_name: &str) -> bool {
    matches!(
        udt_name.trim().to_ascii_lowercase().as_str(),
        "varchar" | "text" | "bpchar" | "char" | "uuid" | "name"
    )
}

pub fn is_pg_temporal_split_udt(udt_name: &str) -> bool {
    matches!(
        udt_name.trim().to_ascii_lowercase().as_str(),
        "timestamp" | "timestamptz" | "date"
    )
}

fn quote_pg_literal(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

pub(crate) fn build_pg_min_max_sql(
    fq: &str,
    pk: &str,
    udt_name: &str,
    base_where: Option<&str>,
) -> String {
    let pk_id = escape_pg_ident(pk);
    let where_suffix = match base_where.map(str::trim).filter(|s| !s.is_empty()) {
        Some(w) => format!(" WHERE {}", w),
        None => String::new(),
    };
    if udt_name.eq_ignore_ascii_case("uuid") {
        format!(
            "SELECT MIN({0}::text COLLATE \"C\"), MAX({0}::text COLLATE \"C\") FROM {1}{2}",
            pk_id, fq, where_suffix
        )
    } else if is_pg_string_split_udt(udt_name) {
        format!(
            "SELECT MIN({0} COLLATE \"C\")::text, MAX({0} COLLATE \"C\")::text FROM {1}{2}",
            pk_id, fq, where_suffix
        )
    } else {
        format!(
            "SELECT MIN({0})::text, MAX({0})::text FROM {1}{2}",
            pk_id, fq, where_suffix
        )
    }
}

pub fn build_pg_string_or_temporal_splits(
    resource: &ResourceId,
    pk: &str,
    base_where: Option<&str>,
    udt_name: &str,
    is_nullable: bool,
    min_max: Option<(String, String)>,
    parts: u32,
) -> Result<Vec<SplitPlan>> {
    let base_where_owned = base_where
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from);
    let pk_id = escape_pg_ident(pk);
    let make_null_split = |sid: u64| -> Result<SplitPlan> {
        let null_pred = format!("{} IS NULL", pk_id);
        let combined = match &base_where_owned {
            Some(w) => format!("({}) AND ({})", w, null_pred),
            None => null_pred,
        };
        Ok(SplitPlan {
            split_id: sid,
            description: format!("pg {} split {} (IS NULL)", resource, sid),
            spec: serde_json::to_value(PgSplitSpec {
                where_clause: Some(combined),
                custom_sql: None,
            })?,
            estimated_rows: None,
        })
    };

    let Some((raw_lo, raw_hi)) = min_max else {
        if is_nullable {
            return Ok(vec![make_null_split(0)?]);
        }
        return Ok(Vec::new());
    };
    let (lo, hi) = if udt_name.eq_ignore_ascii_case("timestamptz") {
        (
            normalize_pg_timestamptz_offset(&raw_lo),
            normalize_pg_timestamptz_offset(&raw_hi),
        )
    } else {
        (raw_lo, raw_hi)
    };
    if lo == hi || parts <= 1 {
        return Ok(vec![SplitPlan {
            split_id: 0,
            description: format!("pg {} single range", resource),
            spec: serde_json::to_value(PgSplitSpec {
                where_clause: base_where_owned,
                custom_sql: None,
            })?,
            estimated_rows: Some(1),
        }]);
    }

    let is_temporal = is_pg_temporal_split_udt(udt_name);
    let ranges = if is_temporal {
        rustcdc_connector_api::split_util::split_timestamp_range(&lo, &hi, parts as usize)
    } else {
        rustcdc_connector_api::split_util::split_ascii_string_range(&lo, &hi, parts as usize)
    };
    let Ok(ranges) = ranges else {
        return Ok(vec![SplitPlan {
            split_id: 0,
            description: format!("pg {} non-splittable {} fallback", resource, udt_name),
            spec: serde_json::to_value(PgSplitSpec {
                where_clause: base_where_owned,
                custom_sql: None,
            })?,
            estimated_rows: None,
        }]);
    };

    let lhs_expr = if udt_name.eq_ignore_ascii_case("uuid") {
        format!("{}::text COLLATE \"C\"", pk_id)
    } else if !is_temporal {
        format!("{} COLLATE \"C\"", pk_id)
    } else {
        pk_id.clone()
    };
    let mut splits = Vec::with_capacity(ranges.len() + usize::from(is_nullable));
    for (sid, (r_lo, r_hi, is_last)) in ranges.into_iter().enumerate() {
        let range = if is_last {
            format!(
                "({0} >= {1} AND {0} <= {2})",
                lhs_expr,
                quote_pg_literal(&r_lo),
                quote_pg_literal(&r_hi),
            )
        } else {
            format!(
                "({0} >= {1} AND {0} < {2})",
                lhs_expr,
                quote_pg_literal(&r_lo),
                quote_pg_literal(&r_hi),
            )
        };
        let combined = match &base_where_owned {
            Some(w) => format!("({}) AND {}", w, range),
            None => range,
        };
        splits.push(SplitPlan {
            split_id: sid as u64,
            description: format!("pg {} {} split {}", resource, udt_name, sid),
            spec: serde_json::to_value(PgSplitSpec {
                where_clause: Some(combined),
                custom_sql: None,
            })?,
            estimated_rows: None,
        });
    }
    if is_nullable {
        let sid = splits.len() as u64;
        splits.push(make_null_split(sid)?);
    }
    Ok(splits)
}

pub fn build_pg_integer_splits(
    resource: &ResourceId,
    pk: &str,
    base_where: Option<&str>,
    udt_name: &str,
    is_nullable: bool,
    min_max: Option<(i64, i64)>,
    parts: u32,
) -> Result<Vec<SplitPlan>> {
    let base_where_owned = base_where
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from);

    if !is_pg_integer_split_udt(udt_name) {
        return Ok(vec![SplitPlan {
            split_id: 0,
            description: format!("pg {} non-integer split_key ({}) fallback", resource, udt_name),
            spec: serde_json::to_value(PgSplitSpec {
                where_clause: base_where_owned,
                custom_sql: None,
            })?,
            estimated_rows: None,
        }]);
    }

    let pk_id = escape_pg_ident(pk);
    let make_null_split = |sid: u64| -> Result<SplitPlan> {
        let null_pred = format!("{} IS NULL", pk_id);
        let combined = match &base_where_owned {
            Some(w) => format!("({}) AND ({})", w, null_pred),
            None => null_pred,
        };
        Ok(SplitPlan {
            split_id: sid,
            description: format!("pg {} split {} (IS NULL)", resource, sid),
            spec: serde_json::to_value(PgSplitSpec {
                where_clause: Some(combined),
                custom_sql: None,
            })?,
            estimated_rows: None,
        })
    };

    let Some((lo, hi)) = min_max else {
        // When the split column is nullable, all matching rows may have split_key IS NULL.
        if is_nullable {
            return Ok(vec![make_null_split(0)?]);
        }
        return Ok(Vec::new());
    };

    if hi <= lo || parts <= 1 {
        // Single unfiltered (or base_where-only) split covers both the single value and any NULLs.
        return Ok(vec![SplitPlan {
            split_id: 0,
            description: format!("pg {} single value", resource),
            spec: serde_json::to_value(PgSplitSpec {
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
            format!("({0} >= {1} AND {0} <= {2})", pk_id, cur, hi)
        } else {
            format!("({0} >= {1} AND {0} < {2})", pk_id, cur, next)
        };
        let combined = match &base_where_owned {
            Some(w) => format!("({}) AND {}", w, range),
            None => range,
        };
        splits.push(SplitPlan {
            split_id: sid,
            description: format!("pg {} split {}", resource, sid),
            spec: serde_json::to_value(PgSplitSpec {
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
impl BatchSource for PostgresConnector {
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
        if let Some(csql) = self
            .ds
            .extra_config
            .get("__custom_sql__")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            return Ok(vec![SplitPlan {
                split_id: 0,
                description: format!("pg custom_sql {}", resource),
                spec: serde_json::to_value(PgSplitSpec {
                    where_clause: base_where,
                    custom_sql: Some(csql.to_string()),
                })?,
                estimated_rows: None,
            }]);
        }
        let parts = concurrency.clamp(1, 256);
        let Some(pk) = split_key.map(str::trim).filter(|s| !s.is_empty()) else {
            return Ok(vec![SplitPlan {
                split_id: 0,
                description: format!("pg {} full scan", resource),
                spec: serde_json::to_value(PgSplitSpec {
                    where_clause: base_where,
                    custom_sql: None,
                })?,
                estimated_rows: None,
            }]);
        };
        if parts <= 1 {
            return Ok(vec![SplitPlan {
                split_id: 0,
                description: format!("pg {} single split", resource),
                spec: serde_json::to_value(PgSplitSpec {
                    where_clause: base_where,
                    custom_sql: None,
                })?,
                estimated_rows: None,
            }]);
        }

        let client = self.connect().await?;
        let schema = self.resolve_schema(resource);
        let col_meta = client
            .query_opt(
                "SELECT udt_name, is_nullable FROM information_schema.columns \
                 WHERE table_schema = $1 AND table_name = $2 AND column_name = $3",
                &[&schema, &resource.name, &pk],
            )
            .await?;
        let Some(col_row) = col_meta else {
            warn!(
                "PostgreSQL split_key '{}' not found in {}.{}; falling back to single split",
                pk, schema, resource.name
            );
            return Ok(vec![SplitPlan {
                split_id: 0,
                description: format!("pg {} missing split_key fallback", resource),
                spec: serde_json::to_value(PgSplitSpec {
                    where_clause: base_where,
                    custom_sql: None,
                })?,
                estimated_rows: None,
            }]);
        };
        let udt_name: String = col_row.get(0);
        let is_nullable = col_row.get::<_, String>(1).eq_ignore_ascii_case("YES");
        let fq = format!("{}.{}", escape_pg_ident(&schema), escape_pg_ident(&resource.name));
        let pk_id = escape_pg_ident(pk);

        if is_pg_string_split_udt(&udt_name) || is_pg_temporal_split_udt(&udt_name) {
            let mm_sql = build_pg_min_max_sql(&fq, pk, &udt_name, base_where.as_deref());
            let row = match client.query_one(&mm_sql, &[]).await {
                Ok(r) => r,
                Err(_) => {
                    return Ok(vec![SplitPlan {
                        split_id: 0,
                        description: format!("pg {} non-int query fallback", resource),
                        spec: serde_json::to_value(PgSplitSpec {
                            where_clause: base_where,
                            custom_sql: None,
                        })?,
                        estimated_rows: None,
                    }]);
                }
            };
            let lo: Option<String> = row.try_get(0).ok().flatten();
            let hi: Option<String> = row.try_get(1).ok().flatten();
            return build_pg_string_or_temporal_splits(
                resource,
                pk,
                base_where.as_deref(),
                &udt_name,
                is_nullable,
                lo.zip(hi),
                parts,
            );
        }

        if !is_pg_integer_split_udt(&udt_name) {
            return build_pg_integer_splits(
                resource,
                pk,
                base_where.as_deref(),
                &udt_name,
                is_nullable,
                None,
                parts,
            );
        }

        let mm_sql = match &base_where {
            Some(w) => format!(
                "SELECT MIN({0})::BIGINT, MAX({0})::BIGINT FROM {1} WHERE {2}",
                pk_id, fq, w
            ),
            None => format!("SELECT MIN({0})::BIGINT, MAX({0})::BIGINT FROM {1}", pk_id, fq),
        };
        let row = match client.query_one(&mm_sql, &[]).await {
            Ok(r) => r,
            Err(_) => {
                return Ok(vec![SplitPlan {
                    split_id: 0,
                    description: format!("pg {} query fallback", resource),
                    spec: serde_json::to_value(PgSplitSpec {
                        where_clause: base_where,
                        custom_sql: None,
                    })?,
                    estimated_rows: None,
                }]);
            }
        };
        let lo: Option<i64> = row.try_get(0).ok().flatten();
        let hi: Option<i64> = row.try_get(1).ok().flatten();
        let min_max = lo.zip(hi);
        build_pg_integer_splits(
            resource,
            pk,
            base_where.as_deref(),
            &udt_name,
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
        let spec: PgSplitSpec = serde_json::from_value(split.spec.clone())?;
        let sql = if let Some(ref csql) = spec.custom_sql {
            let trimmed = csql.trim().trim_end_matches(';');
            let last_line = trimmed.rsplit('\n').next().unwrap_or(trimmed);
            let inner = if last_line.contains("--") || last_line.contains('#') {
                format!("{trimmed}\n")
            } else {
                trimmed.to_string()
            };
            match spec.where_clause.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
                Some(w) => format!("SELECT * FROM ({inner}) _rcdc_q WHERE ({w})"),
                None => format!("SELECT * FROM ({inner}) _rcdc_q"),
            }
        } else {
            let schema = self.resolve_schema(resource);
            let table_schema = self.introspect_schema(resource).await.ok();
            let col_sql = build_pg_select_list(columns, table_schema.as_ref());
            let fq = format!("{}.{}", escape_pg_ident(&schema), escape_pg_ident(&resource.name));
            match spec.where_clause.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
                Some(w) => format!("SELECT {} FROM {} WHERE {}", col_sql, fq, w),
                None => format!("SELECT {} FROM {}", col_sql, fq),
            }
        };

        let mut client = self.connect().await?;
        let tx = tokio::time::timeout(self.timeout, client.transaction())
            .await
            .map_err(|_| anyhow::anyhow!("PostgreSQL snapshot BEGIN timed out"))??;
        tokio::time::timeout(
            self.timeout,
            tx.batch_execute("SET LOCAL statement_timeout = 0"),
        )
        .await
        .map_err(|_| anyhow::anyhow!("PostgreSQL SET LOCAL statement_timeout timed out"))??;

        let mut total = 0u64;
        {
            let stream = tx.query_raw(&sql, std::iter::empty::<&str>()).await?;
            futures::pin_mut!(stream);
            let mut buf = Vec::with_capacity(batch_size.clamp(1, 10_000));
            while let Some(row_res) = stream.next().await {
                let row = row_res?;
                buf.push(pg_row_to_record(&row)?);
                total += 1;
                if buf.len() >= batch_size.max(1) {
                    let b = std::mem::take(&mut buf);
                    on_batch(b).await?;
                }
            }
            if !buf.is_empty() {
                on_batch(buf).await?;
            }
        }
        let _ = tx.commit().await;
        Ok(total)
    }
}
