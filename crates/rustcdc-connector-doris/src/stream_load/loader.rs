use super::types::{
    DorisBatchRow, DorisBatchRowRef, RetryAction, StreamLoadOutcome, StreamLoadResponse,
};
use super::url_label::{
    build_probe_label, build_retry_label, redact_url_credentials, rewrite_be_url_with_base,
    sanitize_doris_label, truncate_chars, validate_doris_redirect_url,
};
use super::encoding::{format_doris_delimiter_header, unescape_doris_delimiter};
use super::{validate_partial_columns_homogeneous_refs, DorisStreamLoader};
use anyhow::{anyhow, Context, Result};
use bytes::Bytes;
use reqwest::header::{HeaderMap, HeaderName, HeaderValue, AUTHORIZATION, EXPECT};
use std::collections::BTreeMap;
use std::sync::atomic::Ordering;
use std::time::Duration;
use tracing::{debug, warn};
use rustcdc_protocol::{CellValue, WriteMode};

fn probe_response_has_unexpected_2pc(probe_text: &str, parsed: &StreamLoadResponse) -> bool {
    if parsed
        .existing_job_status
        .as_deref()
        .is_some_and(|s| s.eq_ignore_ascii_case("PRECOMMITTED"))
    {
        return true;
    }
    if parsed.message.to_ascii_lowercase().contains("precommit") {
        return true;
    }
    if let Ok(v) = serde_json::from_str::<serde_json::Value>(probe_text) {
        if let Some(tpc) = v
            .get("TwoPhaseCommit")
            .or_else(|| v.get("two_phase_commit"))
        {
            if tpc.as_bool() == Some(true)
                || tpc.as_str().is_some_and(|s| s.eq_ignore_ascii_case("true"))
            {
                return true;
            }
        }
    }
    false
}

pub(super) fn is_confirmed_direct_be_probe_response(parsed: &StreamLoadResponse) -> bool {
    if parsed.status.eq_ignore_ascii_case("Success")
        || parsed.status.eq_ignore_ascii_case("Publish Timeout")
        || (parsed.status.eq_ignore_ascii_case("Label Already Exists")
            && parsed.existing_job_status.as_deref().is_some_and(|s| {
                s.eq_ignore_ascii_case("FINISHED")
                    || s.eq_ignore_ascii_case("VISIBLE")
                    || s.eq_ignore_ascii_case("COMMITTED")
                    || s.eq_ignore_ascii_case("PRECOMMITTED")
            }))
    {
        return true;
    }
    // Some Doris BE versions reject the 0-byte direct probe with a deterministic empty-payload Fail
    // response (FE itself never parses Stream Load bodies, so this confirms direct BE reachability).
    if parsed.status.eq_ignore_ascii_case("Fail") {
        let msg = parsed.message.to_ascii_lowercase();
        return msg.contains("file is empty")
            || msg.contains("empty file")
            || msg.contains("empty body")
            || msg.contains("content length is 0")
            || msg.contains("data size is 0")
            || msg.contains("load file size is 0")
            || msg.contains("no data");
    }
    false
}

pub(super) fn compute_remaining_deadline_secs(
    deadline_at: Option<tokio::time::Instant>,
    configured_timeout_secs: u64,
    database: &str,
    table: &str,
    label: &str,
) -> Result<u64> {
    let Some(dl) = deadline_at else {
        return Ok(configured_timeout_secs);
    };
    let now = tokio::time::Instant::now();
    let rem = dl.saturating_duration_since(now);
    if rem.is_zero() {
        return Err(anyhow!(
            "FENCING_CONFLICT: Doris Stream Load 剩余租约窗口已耗尽，停止重试 (db={}, table={}, label={})",
            database,
            table,
            label
        ));
    }
    let ceil_secs = rem.as_secs().saturating_add(u64::from(rem.subsec_nanos() > 0)).max(1);
    Ok(configured_timeout_secs.min(ceil_secs))
}

async fn sleep_retry_bounded(
    backoff_secs: u64,
    deadline_at: Option<tokio::time::Instant>,
    database: &str,
    table: &str,
    label: &str,
) -> Result<()> {
    let wanted = Duration::from_secs(backoff_secs);
    let sleep_dur = if let Some(dl) = deadline_at {
        let rem = dl.saturating_duration_since(tokio::time::Instant::now());
        // Require at least 500ms left for a meaningful subsequent HTTP attempt.
        let min_attempt_margin = Duration::from_millis(500);
        if rem <= min_attempt_margin {
            return Err(anyhow!(
                "FENCING_CONFLICT: Doris Stream Load 剩余租约窗口 ({:.2}s) 不足以继续重试 (db={}, table={}, label={})",
                rem.as_secs_f64(),
                database,
                table,
                label
            ));
        }
        wanted.min(rem.saturating_sub(min_attempt_margin))
    } else {
        wanted
    };
    tokio::time::sleep(sleep_dur).await;
    Ok(())
}

pub(super) fn classify_doris_retry(
    status: &str,
    existing_job_status: Option<&str>,
    msg: &str,
) -> RetryAction {
    let lower_status = status.to_ascii_lowercase();
    let lower_existing = existing_job_status.unwrap_or("").to_ascii_lowercase();
    let lower_msg = msg.to_ascii_lowercase();
    if lower_status == "label already exists" {
        if matches!(
            lower_existing.as_str(),
            "prepare" | "preparing" | "loading" | "running"
        ) || lower_msg.contains("preparing")
        {
            return RetryAction::SameLabel;
        }
        if matches!(
            lower_existing.as_str(),
            "aborted" | "cancelled" | "canceled"
        ) {
            return RetryAction::FreshLabel;
        }
        return RetryAction::None;
    }
    // D-2: Uncertain outcome errors MUST retry with the SAME label so Doris label idempotency
    // prevents duplicate commits if the prior attempt actually succeeded on the server.
    if lower_msg.contains("service unavailable")
        || lower_msg.contains("connection reset")
        || lower_msg.contains("broken pipe")
        || lower_msg.contains("timed out")
    {
        return RetryAction::SameLabel;
    }
    if lower_msg.contains("too many versions")
        || lower_msg.contains("-235")
        || lower_msg.contains("too many tablet versions")
        || lower_msg.contains("mem_limit_exceeded")
        || lower_msg.contains("memory limit exceeded")
        || lower_msg.contains("execute again after enough memory")
        || lower_msg.contains("process has no memory available")
    {
        return RetryAction::FreshLabel;
    }
    RetryAction::None
}

#[cfg(test)]
pub(super) fn is_retryable_doris_load_error(status: &str, msg: &str) -> bool {
    classify_doris_retry(status, None, msg) != RetryAction::None
}

const RESERVED_STREAM_LOAD_HEADERS: &[&str] = &[
    "authorization",
    "expect",
    "host",
    "content-length",
    "transfer-encoding",
    "content-encoding",
    "connection",
    "label",
    "format",
    "read_json_by_line",
    "strip_outer_array",
    "jsonpaths",
    "json_root",
    "column_separator",
    "line_delimiter",
    "row_delimiter",
    "enclose",
    "escape",
    "compress_type",
    "two_phase_commit",
    "columns",
    "merge_type",
    "partial_columns",
];

/// Determines whether Doris HTTP `COPY INTO` may safely be used for this batch.
/// `COPY INTO` does not support 2PC, `partial_columns` updates, or derived `columns` expressions
/// (`BITMAP`/`HLL`/`to_binary`); when any of those are active, fall back to Stream Load so columns
/// are never silently nullified or unmapped.
pub(crate) fn should_use_copy_into_path(
    use_copy_into: bool,
    two_phase_commit: bool,
    partial_columns: bool,
    special_column_exprs: Option<&BTreeMap<String, String>>,
) -> bool {
    use_copy_into
        && !two_phase_commit
        && !partial_columns
        && !special_column_exprs.is_some_and(|m| !m.is_empty())
}

/// Builds the Doris Stream Load `columns` header.
/// All raw input columns are emitted first in exact payload order (`col1,col2,...`), followed by
/// any derived transform expressions (`bm=to_bitmap(bm)`, `bin=to_binary(bin, 'hex')`) so both
/// positional CSV and JSON Stream Load bind the raw input field before evaluating the expression.
pub(crate) fn build_doris_stream_load_columns_header(
    columns: &[String],
    special_column_exprs: Option<&BTreeMap<String, String>>,
) -> String {
    let mut parts: Vec<String> = Vec::with_capacity(columns.len() + 2);
    let mut derived: Vec<String> = Vec::new();
    for c in columns {
        let esc = format!("`{}`", c.replace('`', "``"));
        parts.push(esc.clone());
        if let Some(expr_fn) = special_column_exprs
            .and_then(|m| m.iter().find(|(k, _)| k.eq_ignore_ascii_case(c)))
            .map(|(_, v)| v.as_str())
        {
            if expr_fn.contains("{col}") {
                derived.push(format!("{}={}", esc, expr_fn.replace("{col}", &esc)));
            } else {
                derived.push(format!("{0}={1}({0})", esc, expr_fn));
            }
        }
    }
    parts.extend(derived);
    parts.join(",")
}

impl DorisStreamLoader {
    /// Executes a Stream Load batch against Doris with automatic FE->BE 307 redirect handling,
    /// loopback rewriting, deterministic Label idempotency, optional 2PC, optional `partial_columns`
    /// (for MySQL `binlog_row_image=MINIMAL` updates/deletes), and ErrorURL capture.
    #[allow(clippy::too_many_arguments)]
    pub async fn load_batch(
        &self,
        database: &str,
        table: &str,
        label: &str,
        rows: &[DorisBatchRow],
        write_mode: WriteMode,
        target_is_unique: bool,
        two_phase_commit: bool,
    ) -> Result<StreamLoadOutcome> {
        self.load_batch_with_options(
            database,
            table,
            label,
            rows,
            write_mode,
            target_is_unique,
            two_phase_commit,
            false,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn load_batch_with_options(
        &self,
        database: &str,
        table: &str,
        label: &str,
        rows: &[DorisBatchRow],
        write_mode: WriteMode,
        target_is_unique: bool,
        two_phase_commit: bool,
        partial_columns: bool,
    ) -> Result<StreamLoadOutcome> {
        self.load_batch_with_schema_options(
            database,
            table,
            label,
            rows,
            write_mode,
            target_is_unique,
            two_phase_commit,
            partial_columns,
            None,
        )
        .await
    }

    /// Zero-copy borrowed-row variant of `load_batch_with_schema_options_and_deadline` that avoids
    /// duplicating `Vec<String>` columns and `Vec<CellValue>` values during snapshot/incremental loads.
    #[allow(clippy::too_many_arguments)]
    pub async fn load_batch_refs_with_schema_options_and_deadline(
        &self,
        database: &str,
        table: &str,
        label: &str,
        rows: &[DorisBatchRowRef<'_>],
        write_mode: WriteMode,
        target_is_unique: bool,
        two_phase_commit: bool,
        partial_columns: bool,
        special_column_exprs: Option<&BTreeMap<String, String>>,
        max_deadline_secs: Option<u64>,
    ) -> Result<StreamLoadOutcome> {
        let clamped_opt = max_deadline_secs.map(|s| s.max(1));
        let fut = self.load_batch_refs_with_schema_options_inner(
            database,
            table,
            label,
            rows,
            write_mode,
            target_is_unique,
            two_phase_commit,
            partial_columns,
            special_column_exprs,
            clamped_opt,
        );
        if let Some(clamped) = clamped_opt {
            tokio::time::timeout(Duration::from_secs(clamped), fut)
                .await
                .map_err(|_| {
                    anyhow!(
                        "FENCING_CONFLICT: Doris Stream Load 超过剩余租约窗口 ({}s)，已取消在途请求 (label={})",
                        clamped,
                        label
                    )
                })?
        } else {
            fut.await
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn load_batch_with_schema_options_and_deadline(
        &self,
        database: &str,
        table: &str,
        label: &str,
        rows: &[DorisBatchRow],
        write_mode: WriteMode,
        target_is_unique: bool,
        two_phase_commit: bool,
        partial_columns: bool,
        special_column_exprs: Option<&BTreeMap<String, String>>,
        max_deadline_secs: Option<u64>,
    ) -> Result<StreamLoadOutcome> {
        let refs: Vec<DorisBatchRowRef<'_>> = rows.iter().map(DorisBatchRow::as_ref).collect();
        self.load_batch_refs_with_schema_options_and_deadline(
            database,
            table,
            label,
            &refs,
            write_mode,
            target_is_unique,
            two_phase_commit,
            partial_columns,
            special_column_exprs,
            max_deadline_secs,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn load_batch_with_schema_options(
        &self,
        database: &str,
        table: &str,
        label: &str,
        rows: &[DorisBatchRow],
        write_mode: WriteMode,
        target_is_unique: bool,
        two_phase_commit: bool,
        partial_columns: bool,
        special_column_exprs: Option<&BTreeMap<String, String>>,
    ) -> Result<StreamLoadOutcome> {
        let refs: Vec<DorisBatchRowRef<'_>> = rows.iter().map(DorisBatchRow::as_ref).collect();
        self.load_batch_refs_with_schema_options_inner(
            database,
            table,
            label,
            &refs,
            write_mode,
            target_is_unique,
            two_phase_commit,
            partial_columns,
            special_column_exprs,
            None,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn load_batch_refs_with_schema_options_inner(
        &self,
        database: &str,
        table: &str,
        label: &str,
        rows: &[DorisBatchRowRef<'_>],
        write_mode: WriteMode,
        target_is_unique: bool,
        two_phase_commit: bool,
        partial_columns: bool,
        special_column_exprs: Option<&BTreeMap<String, String>>,
        max_deadline_secs: Option<u64>,
    ) -> Result<StreamLoadOutcome> {
        if rows.is_empty() {
            return Ok(StreamLoadOutcome {
                response: StreamLoadResponse {
                    txn_id: 0,
                    label: label.to_string(),
                    status: "Success".to_string(),
                    existing_job_status: None,
                    message: "empty batch".to_string(),
                    number_total_rows: 0,
                    number_loaded_rows: 0,
                    number_filtered_rows: 0,
                    number_unselected_rows: 0,
                    load_bytes: 0,
                    load_time_ms: 0,
                    error_url: None,
                },
                bytes_sent: 0,
                error_detail: None,
            });
        }

        let group_commit_enabled = self
            .extra_props
            .iter()
            .any(|(k, v)| {
                k.eq_ignore_ascii_case("group_commit")
                    && !v.eq_ignore_ascii_case("off_mode")
                    && !v.trim().is_empty()
            });
        if group_commit_enabled && two_phase_commit {
            return Err(anyhow!(
                "FATAL_POLICY_ERROR: Doris Stream Load 不允许同时启用 group_commit 与 two_phase_commit (db={}, table={})",
                database,
                table
            ));
        }

        if partial_columns {
            validate_partial_columns_homogeneous_refs(database, table, rows)?;
        }

        let use_delete_sign =
            target_is_unique && matches!(write_mode, WriteMode::Upsert | WriteMode::Replace);
        // Enable streaming GZIP when batch has >= 100 rows OR estimated payload >= 64 KB (wide rows).
        // Short-circuit immediately when rows.len() >= 100 or once 64 KB is reached so large batches
        // never pay redundant per-row Json serialization just to estimate payload size.
        let use_gzip = if rows.len() >= 100 {
            true
        } else {
            let mut est_bytes: usize = 0;
            'est: for r in rows {
                for v in r.values {
                    est_bytes += match v {
                        CellValue::String(s) | CellValue::Decimal(s) => s.len() + 4,
                        CellValue::Bytes(b) => b.len() * 2 + 4,
                        CellValue::Json(j) => j.to_string().len() + 4,
                        CellValue::Array(a) => a.len() * 24 + 8,
                        CellValue::Map(m) => m.len() * 32 + 8,
                        _ => 12,
                    };
                    if est_bytes >= 64 * 1024 {
                        break 'est;
                    }
                }
            }
            est_bytes >= 64 * 1024
        };

        // D-5: COPY INTO always declares `'file.type' = 'json'` and does not support 2PC,
        // `partial_columns`, or derived `special_column_exprs`; fall back to Stream Load when needed.
        let use_copy_into_path = should_use_copy_into_path(
            self.use_copy_into,
            two_phase_commit,
            partial_columns,
            special_column_exprs,
        );
        if self.use_copy_into && !use_copy_into_path {
            debug!(
                "Falling back from Doris COPY INTO to Stream Load on {}.{} (2pc={}, partial_columns={}, special_exprs={})",
                database,
                table,
                two_phase_commit,
                partial_columns,
                special_column_exprs.map_or(0, BTreeMap::len)
            );
        }
        let use_csv = !use_copy_into_path
            && self
                .extra_props
                .iter()
                .find(|(k, _)| k.eq_ignore_ascii_case("format"))
                .map(|(_, v)| v.trim().eq_ignore_ascii_case("csv"))
                .unwrap_or(false);
        // D-4: Never `.trim()` delimiter strings so raw `"\t"`, `" "`, `"\n"` are preserved.
        let csv_col_sep_raw = self
            .extra_props
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case("column_separator"))
            .map(|(_, v)| v.clone())
            .filter(|v| !v.is_empty())
            .unwrap_or_else(|| "\\x01".to_string());
        let csv_row_delim_raw = self
            .extra_props
            .iter()
            .find(|(k, _)| {
                k.eq_ignore_ascii_case("line_delimiter") || k.eq_ignore_ascii_case("row_delimiter")
            })
            .map(|(_, v)| v.clone())
            .filter(|v| !v.is_empty())
            .unwrap_or_else(|| "\\x02".to_string());

        // Under `partial_columns=true`, omitting a NULL column causes Doris to retain the old
        // column value instead of updating it to NULL! Always emit explicit `"col": null` there.
        let effective_omit_null = self.omit_null_fields && !partial_columns;
        let (raw_body, columns) = if use_csv {
            let col_sep_bytes = unescape_doris_delimiter(&csv_col_sep_raw);
            let row_delim_bytes = unescape_doris_delimiter(&csv_row_delim_raw);
            let eff_col_sep = if col_sep_bytes.is_empty() {
                vec![0x01]
            } else {
                col_sep_bytes
            };
            let eff_row_delim = if row_delim_bytes.is_empty() {
                vec![0x02]
            } else {
                row_delim_bytes
            };
            if use_gzip {
                Self::encode_csv_lines_gzip_refs_with_modes(
                    rows,
                    use_delete_sign,
                    &eff_col_sep,
                    &eff_row_delim,
                    self.binary_handling_mode,
                    self.decimal_handling_mode,
                )?
            } else {
                Self::encode_csv_lines_refs_with_modes(
                    rows,
                    use_delete_sign,
                    &eff_col_sep,
                    &eff_row_delim,
                    self.binary_handling_mode,
                    self.decimal_handling_mode,
                )?
            }
        } else if use_gzip {
            Self::encode_json_lines_gzip_refs_with_modes(
                rows,
                use_delete_sign,
                effective_omit_null,
                self.binary_handling_mode,
                self.decimal_handling_mode,
            )?
        } else {
            Self::encode_json_lines_refs_with_modes(
                rows,
                use_delete_sign,
                effective_omit_null,
                self.binary_handling_mode,
                self.decimal_handling_mode,
            )?
        };
        let bytes_sent = raw_body.len() as u64;
        let body = Bytes::from(raw_body);

        let deadline_at =
            max_deadline_secs.map(|clamped| tokio::time::Instant::now() + Duration::from_secs(clamped.max(1)));
        let initial_timeout_secs = compute_remaining_deadline_secs(
            deadline_at,
            self.timeout_secs,
            database,
            table,
            label,
        )?;

        let base_label = sanitize_doris_label(label);
        if use_copy_into_path {
            return self
                .execute_copy_into(
                    database,
                    table,
                    &base_label,
                    rows.len() as u64,
                    &columns,
                    body,
                    bytes_sent,
                    use_gzip,
                    deadline_at,
                )
                .await;
        }
        let mut headers = HeaderMap::new();
        headers.insert(AUTHORIZATION, self.auth_header_value());
        headers.insert(EXPECT, HeaderValue::from_static("100-continue"));
        if !group_commit_enabled {
            headers.insert("label", HeaderValue::from_str(&base_label)?);
        }
        if use_csv {
            let col_sep_hdr = format_doris_delimiter_header(&csv_col_sep_raw);
            let row_delim_hdr = format_doris_delimiter_header(&csv_row_delim_raw);
            headers.insert("format", HeaderValue::from_static("csv"));
            headers.insert(
                "column_separator",
                HeaderValue::from_bytes(col_sep_hdr.as_bytes()).with_context(|| {
                    format!("invalid Doris CSV column_separator: {}", col_sep_hdr)
                })?,
            );
            headers.insert(
                "line_delimiter",
                HeaderValue::from_bytes(row_delim_hdr.as_bytes()).with_context(|| {
                    format!("invalid Doris CSV line_delimiter: {}", row_delim_hdr)
                })?,
            );
            headers.insert("enclose", HeaderValue::from_static("\""));
            headers.insert("escape", HeaderValue::from_static("\\"));
        } else {
            headers.insert("format", HeaderValue::from_static("json"));
            headers.insert("read_json_by_line", HeaderValue::from_static("true"));
            headers.insert("strip_outer_array", HeaderValue::from_static("false"));
        }
        if use_gzip {
            headers.insert("compress_type", HeaderValue::from_static("gz"));
        }
        headers.insert(
            "timeout",
            HeaderValue::from_str(&initial_timeout_secs.to_string())?,
        );

        let cols_header = build_doris_stream_load_columns_header(&columns, special_column_exprs);
        // Use `from_bytes` instead of `from_str` so UTF-8 non-ASCII column names (e.g. Chinese columns)
        // are accepted by `http::HeaderValue` and forwarded cleanly to Doris FE/BE.
        headers.insert(
            "columns",
            HeaderValue::from_bytes(cols_header.as_bytes())
                .with_context(|| format!("invalid Doris Stream Load columns header: {}", cols_header))?,
        );

        if use_delete_sign {
            headers.insert("merge_type", HeaderValue::from_static("APPEND"));
            if partial_columns {
                headers.insert("partial_columns", HeaderValue::from_static("true"));
            }
        }
        if two_phase_commit {
            headers.insert("two_phase_commit", HeaderValue::from_static("true"));
        }
        for (k, v) in &self.extra_props {
            let lower_k = k.trim().to_ascii_lowercase();
            if RESERVED_STREAM_LOAD_HEADERS.contains(&lower_k.as_str()) {
                debug!("Ignoring reserved Stream Load extra_prop override: {}", k);
                continue;
            }
            if lower_k == "timeout" {
                // Already folded into `self.timeout_secs` and clamped by `max_deadline_secs`
                continue;
            }
            match (
                HeaderName::from_bytes(lower_k.as_bytes()),
                HeaderValue::from_bytes(v.as_bytes()),
            ) {
                (Ok(hn), Ok(hv)) => {
                    headers.insert(hn, hv);
                }
                _ => {
                    warn!("Skipping invalid Doris Stream Load header '{}'", k);
                }
            }
        }

        let fe_url = self.build_api_url(&[database, table, "_stream_load"])?;
        debug!(
            "Doris Stream Load start: db={} table={} label={} rows={} bytes={}",
            database,
            table,
            label,
            rows.len(),
            bytes_sent
        );

        let max_attempts = self.max_retries.max(1);
        let mut backoff_secs = 2u64;
        let mut label_revision = 0u32;

        for attempt in 1..=max_attempts {
            // Recompute remaining lease deadline on EVERY retry attempt so the Doris `timeout`
            // header and per-request HTTP timeout never outlive the worker's lease (CONN-P1-2).
            let attempt_timeout_secs = compute_remaining_deadline_secs(
                deadline_at,
                self.timeout_secs,
                database,
                table,
                label,
            )?;
            let per_req_timeout = deadline_at.map(|_| Duration::from_secs(attempt_timeout_secs));

            // Preserve the exact same label on uncertain retries (transport error / timeout / 5xx /
            // PREPARE / LOADING / RUNNING) so Doris Label idempotency prevents duplicate writes.
            // Only bump `_r{rev}` after Doris explicitly confirmed failure, ABORTED, or CANCELLED.
            let attempt_label = build_retry_label(&base_label, label_revision);
            let mut attempt_headers = headers.clone();
            attempt_headers.insert(
                "timeout",
                HeaderValue::from_str(&attempt_timeout_secs.to_string())?,
            );
            if !group_commit_enabled {
                attempt_headers.insert("label", HeaderValue::from_str(&attempt_label)?);
            }

            let (status_code, text) = if self.direct_mode.load(Ordering::Relaxed) {
                let mut req = self
                    .http
                    .put(&fe_url)
                    .headers(attempt_headers.clone())
                    .body(body.clone());
                if let Some(t) = per_req_timeout {
                    req = req.timeout(t);
                }
                let direct_resp = match req.send().await {
                    Ok(r) => r,
                    Err(e) if attempt < max_attempts => {
                        warn!(
                            "Doris direct Stream Load transport error on {}.{} label={} (attempt {}/{}): {}; retrying same label in {}s",
                            database, table, attempt_label, attempt, max_attempts, e, backoff_secs
                        );
                        sleep_retry_bounded(backoff_secs, deadline_at, database, table, label)
                            .await?;
                        backoff_secs = (backoff_secs * 2).min(30);
                        continue;
                    }
                    Err(e) => {
                        return Err(e).with_context(|| {
                            format!("Doris direct Stream Load failed: {}", fe_url)
                        });
                    }
                };
                // CORE-P0-7: If an endpoint previously treated as direct starts issuing 307
                // redirects (e.g. FE recovered), immediately clear `direct_mode` and follow Location!
                if direct_resp.status().is_redirection() {
                    self.direct_mode.store(false, Ordering::Relaxed);
                    let loc = direct_resp
                        .headers()
                        .get("location")
                        .and_then(|v| v.to_str().ok())
                        .ok_or_else(|| {
                            anyhow!("Doris FE returned redirect without Location header")
                        })?;
                    let target_be_url = rewrite_be_url_with_base(
                        loc,
                        Some(&fe_url),
                        &self.ds.host,
                        self.redirect_host_override.as_deref(),
                    )
                    .and_then(|u| {
                        validate_doris_redirect_url(
                            &u,
                            self.scheme(),
                            self.ds.verify_ssl,
                            &self.ds.host,
                            self.redirect_host_override.as_deref(),
                        )
                    })?;
                    let safe_be_url = redact_url_credentials(&target_be_url);
                    debug!(
                        "Doris direct_mode encountered redirect; reset direct_mode=false and redirected to BE: {}",
                        safe_be_url
                    );
                    let mut be_req = self
                        .http
                        .put(&target_be_url)
                        .headers(attempt_headers)
                        .body(body.clone());
                    if let Some(t) = per_req_timeout {
                        be_req = be_req.timeout(t);
                    }
                    let be_resp = match be_req.send().await {
                        Ok(r) => r,
                        Err(e) if attempt < max_attempts => {
                            warn!(
                                "Doris BE Stream Load transport error on {}.{} be={} label={} (attempt {}/{}): {}; retrying same label in {}s",
                                database, table, safe_be_url, attempt_label, attempt, max_attempts, e, backoff_secs
                            );
                            sleep_retry_bounded(backoff_secs, deadline_at, database, table, label)
                                .await?;
                            backoff_secs = (backoff_secs * 2).min(30);
                            continue;
                        }
                        Err(e) => {
                            return Err(e).with_context(|| {
                                format!("Doris BE Stream Load request failed: {}", safe_be_url)
                            });
                        }
                    };
                    let sc = be_resp.status();
                    let body_txt = be_resp.text().await.unwrap_or_default();
                    (sc, body_txt)
                } else {
                    let sc = direct_resp.status();
                    let body_txt = direct_resp.text().await.unwrap_or_default();
                    (sc, body_txt)
                }
            } else {
                // Step 1: Lightweight empty-body PUT to FE to get 307 BE redirect without double-uploading payload.
                // Use a dedicated probe-only label so a non-redirecting endpoint (direct BE or proxy)
                // NEVER consumes the real business `attempt_label` with a 0-row load, ensuring retries
                // can never mistake a finished 0-row probe for a committed business batch (P0-7).
                let probe_label = build_probe_label(&attempt_label);
                let mut probe_headers = attempt_headers.clone();
                // D-1: Strip `two_phase_commit` from the empty FE redirect probe so a direct BE or
                // proxy never opens an orphaned PRECOMMITTED transaction on the probe label.
                probe_headers.remove("two_phase_commit");
                if !group_commit_enabled {
                    probe_headers.insert("label", HeaderValue::from_str(&probe_label)?);
                }
                let mut probe_req = self
                    .http
                    .put(&fe_url)
                    .headers(probe_headers)
                    .body(Vec::new());
                if let Some(t) = per_req_timeout {
                    probe_req = probe_req.timeout(t);
                }
                let first_resp = match probe_req.send().await {
                    Ok(r) => r,
                    Err(e) if attempt < max_attempts => {
                        warn!(
                            "Doris FE Stream Load transport error on {}.{} label={} (attempt {}/{}): {}; retrying same label in {}s",
                            database, table, attempt_label, attempt, max_attempts, e, backoff_secs
                        );
                        sleep_retry_bounded(backoff_secs, deadline_at, database, table, label)
                            .await?;
                        backoff_secs = (backoff_secs * 2).min(30);
                        continue;
                    }
                    Err(e) => {
                        return Err(e).with_context(|| {
                            format!("Doris FE Stream Load request failed: {}", fe_url)
                        });
                    }
                };

                if first_resp.status().is_redirection() {
                    let loc = first_resp
                        .headers()
                        .get("location")
                        .and_then(|v| v.to_str().ok())
                        .ok_or_else(|| anyhow!("Doris FE returned redirect without Location header"))?;
                    let target_be_url = rewrite_be_url_with_base(
                        loc,
                        Some(&fe_url),
                        &self.ds.host,
                        self.redirect_host_override.as_deref(),
                    )
                    .and_then(|u| {
                        validate_doris_redirect_url(
                            &u,
                            self.scheme(),
                            self.ds.verify_ssl,
                            &self.ds.host,
                            self.redirect_host_override.as_deref(),
                        )
                    })?;
                    let safe_be_url = redact_url_credentials(&target_be_url);
                    debug!("Doris Stream Load redirected to BE: {}", safe_be_url);

                    let mut be_req = self
                        .http
                        .put(&target_be_url)
                        .headers(attempt_headers)
                        .body(body.clone());
                    if let Some(t) = per_req_timeout {
                        be_req = be_req.timeout(t);
                    }
                    let be_resp = match be_req.send().await {
                        Ok(r) => r,
                        Err(e) if attempt < max_attempts => {
                            warn!(
                                "Doris BE Stream Load transport error on {}.{} be={} label={} (attempt {}/{}): {}; retrying same label in {}s",
                                database, table, safe_be_url, attempt_label, attempt, max_attempts, e, backoff_secs
                            );
                            sleep_retry_bounded(backoff_secs, deadline_at, database, table, label)
                                .await?;
                            backoff_secs = (backoff_secs * 2).min(30);
                            continue;
                        }
                        Err(e) => {
                            return Err(e).with_context(|| {
                                format!("Doris BE Stream Load request failed: {}", safe_be_url)
                            });
                        }
                    };
                    let sc = be_resp.status();
                    let body_txt = be_resp.text().await.unwrap_or_default();
                    (sc, body_txt)
                } else if first_resp.status().is_success() {
                    // CORE-P0-7: Parse probe JSON BEFORE deciding whether to latch `direct_mode=true`!
                    // Doris FE returns HTTP 200 + `{"Status":"Fail",...}` on FE-side errors (e.g.
                    // `no alive backends`, `not master`, `table not found`); never confuse that
                    // with a direct BE/proxy endpoint.
                    let probe_status = first_resp.status();
                    let probe_text = first_resp.text().await.unwrap_or_default();
                    let probe_parsed = serde_json::from_str::<StreamLoadResponse>(&probe_text).ok();
                    // D-1: Best-effort abort if a direct BE / proxy ever unexpectedly returned a
                    // 2PC PRECOMMITTED transaction on the empty redirect probe.
                    if let Some(ref pp) = probe_parsed {
                        if probe_response_has_unexpected_2pc(&probe_text, pp) {
                            if pp.txn_id > 0 {
                                let _ = self.finish_2pc(database, pp.txn_id, false).await;
                            } else if !group_commit_enabled {
                                let lbl = if !pp.label.is_empty() {
                                    pp.label.as_str()
                                } else {
                                    probe_label.as_str()
                                };
                                let _ = self
                                    .finish_2pc_by_label_for_table(database, table, lbl, false)
                                    .await;
                            }
                        }
                    }
                    let confirmed_direct = probe_parsed
                        .as_ref()
                        .is_some_and(is_confirmed_direct_be_probe_response);
                    if confirmed_direct {
                        self.direct_mode.store(true, Ordering::Relaxed);
                        let mut direct_req = self
                            .http
                            .put(&fe_url)
                            .headers(attempt_headers)
                            .body(body.clone());
                        if let Some(t) = per_req_timeout {
                            direct_req = direct_req.timeout(t);
                        }
                        let direct_resp = match direct_req.send().await {
                            Ok(r) => r,
                            Err(e) if attempt < max_attempts => {
                                warn!(
                                    "Doris direct Stream Load transport error on {}.{} label={} (attempt {}/{}): {}; retrying same label in {}s",
                                    database, table, attempt_label, attempt, max_attempts, e, backoff_secs
                                );
                                sleep_retry_bounded(
                                    backoff_secs,
                                    deadline_at,
                                    database,
                                    table,
                                    label,
                                )
                                .await?;
                                backoff_secs = (backoff_secs * 2).min(30);
                                continue;
                            }
                            Err(e) => {
                                return Err(e).with_context(|| {
                                    format!("Doris Stream Load direct PUT failed: {}", fe_url)
                                });
                            }
                        };
                        let sc = direct_resp.status();
                        let body_txt = direct_resp.text().await.unwrap_or_default();
                        (sc, body_txt)
                    } else {
                        // FE returned HTTP 200 error (or non-JSON): keep direct_mode=false and pass
                        // the FE response straight into the normal error/retry inspection path.
                        (probe_status, probe_text)
                    }
                } else {
                    // 4xx/5xx directly from FE: inspect/retry without wasting a second body upload
                    let sc = first_resp.status();
                    let body_txt = first_resp.text().await.unwrap_or_default();
                    (sc, body_txt)
                }
            };

            let mut parsed: StreamLoadResponse = match serde_json::from_str(&text) {
                Ok(p) => p,
                Err(e) if attempt < max_attempts && (status_code.is_server_error() || text.is_empty()) => {
                    warn!(
                        "Doris Stream Load HTTP {} non-JSON response on {}.{} label={} (attempt {}/{}): {}; retrying same label in {}s",
                        status_code, database, table, attempt_label, attempt, max_attempts, e, backoff_secs
                    );
                    sleep_retry_bounded(backoff_secs, deadline_at, database, table, label).await?;
                    backoff_secs = (backoff_secs * 2).min(30);
                    continue;
                }
                Err(e) => {
                    return Err(anyhow!(
                        "Failed to parse Doris Stream Load response (HTTP {}): {} | raw={}",
                        status_code,
                        e,
                        truncate_chars(&text, 400)
                    ));
                }
            };

            // Rewrite ErrorURL so operators & diagnostics can read it remotely.
            // Stream at most 16 KiB to avoid OOM if BE produced a multi-hundred-MB error file.
            let mut error_detail = None;
            if let Some(raw_err_url) = parsed.error_url.clone() {
                if let Ok(rewritten) = rewrite_be_url_with_base(
                    &raw_err_url,
                    Some(&fe_url),
                    &self.ds.host,
                    self.redirect_host_override.as_deref(),
                )
                .and_then(|u| {
                    validate_doris_redirect_url(
                        &u,
                        self.scheme(),
                        self.ds.verify_ssl,
                        &self.ds.host,
                        self.redirect_host_override.as_deref(),
                    )
                }) {
                    parsed.error_url = Some(redact_url_credentials(&rewritten));
                    if let Ok(mut resp) = self.http.get(&rewritten).timeout(Duration::from_secs(5)).send().await {
                        const MAX_ERR_DETAIL_BYTES: usize = 16 * 1024;
                        let mut buf = Vec::with_capacity(4096);
                        while buf.len() < MAX_ERR_DETAIL_BYTES {
                            match resp.chunk().await {
                                Ok(Some(chunk)) => {
                                    let remain = MAX_ERR_DETAIL_BYTES - buf.len();
                                    let take = chunk.len().min(remain);
                                    buf.extend_from_slice(&chunk[..take]);
                                    if chunk.len() > remain {
                                        break;
                                    }
                                }
                                _ => break,
                            }
                        }
                        if !buf.is_empty() {
                            let detail = String::from_utf8_lossy(&buf);
                            error_detail = Some(detail.chars().take(2048).collect());
                        }
                    }
                }
            }

            if parsed.label.is_empty() {
                parsed.label = attempt_label.clone();
            }

            // Idempotent label recovery
            let existing_ok = parsed
                .existing_job_status
                .as_deref()
                .map(|s| {
                    s.eq_ignore_ascii_case("FINISHED")
                        || s.eq_ignore_ascii_case("VISIBLE")
                        || s.eq_ignore_ascii_case("COMMITTED")
                        || (two_phase_commit && s.eq_ignore_ascii_case("PRECOMMITTED"))
                })
                .unwrap_or(false);
            let ok = parsed.status.eq_ignore_ascii_case("Success")
                || parsed.status.eq_ignore_ascii_case("Publish Timeout")
                || (parsed.status.eq_ignore_ascii_case("Label Already Exists") && existing_ok);

            if ok {
                return Ok(StreamLoadOutcome {
                    response: parsed,
                    bytes_sent,
                    error_detail,
                });
            }

            let retry_action = classify_doris_retry(
                &parsed.status,
                parsed.existing_job_status.as_deref(),
                &parsed.message,
            );
            if attempt < max_attempts && retry_action != RetryAction::None {
                if retry_action == RetryAction::FreshLabel {
                    label_revision += 1;
                }
                warn!(
                    "Doris Stream Load retryable error on {}.{} label={} status={} existing={:?} msg={} (attempt {}/{}, action={:?}), sleeping {}s",
                    database,
                    table,
                    attempt_label,
                    parsed.status,
                    parsed.existing_job_status,
                    parsed.message,
                    attempt,
                    max_attempts,
                    retry_action,
                    backoff_secs
                );
                sleep_retry_bounded(backoff_secs, deadline_at, database, table, label).await?;
                backoff_secs = (backoff_secs * 2).min(30);
                continue;
            }

            warn!(
                "Doris Stream Load failed: db={} table={} label={} status={} msg={} detail={:?}",
                database, table, attempt_label, parsed.status, parsed.message, error_detail
            );
            return Err(anyhow!(
                "Doris Stream Load failed on {}.{} (status={}, msg={}, filtered={}, error_url={:?}, detail={:?})",
                database,
                table,
                parsed.status,
                parsed.message,
                parsed.number_filtered_rows,
                parsed.error_url,
                error_detail
            ));
        }

        Err(anyhow!(
            "Doris Stream Load exhausted retries on {}.{} label={}",
            database,
            table,
            label
        ))
    }

    /// Alternative Doris / SelectDB Cloud 2-step HTTP `COPY INTO` write path (matching DataX
    /// `SelectdbCopyIntoObserver`):
    /// 1. `PUT /copy/upload` (empty body, `fileName` header) -> HTTP 307 redirect to object stage URL
    /// 2. `PUT <stage_url>` with NDJSON (optional `.gz`) payload
    /// 3. `POST /copy/query` executing synchronous `COPY INTO db.tbl FROM @~('<file_name>')`
    #[allow(clippy::too_many_arguments)]
    async fn execute_copy_into(
        &self,
        database: &str,
        table: &str,
        label: &str,
        row_count: u64,
        columns: &[String],
        body: Bytes,
        bytes_sent: u64,
        use_gzip: bool,
        deadline_at: Option<tokio::time::Instant>,
    ) -> Result<StreamLoadOutcome> {
        let upload_url = self.build_root_url(&["copy", "upload"])?;
        let commit_url = self.build_root_url(&["copy", "query"])?;
        let file_name = if use_gzip {
            format!("{}.json.gz", label)
        } else {
            format!("{}.json", label)
        };

        // Step 1: Request 307 pre-signed stage upload redirect from FE
        let step1_timeout = compute_remaining_deadline_secs(
            deadline_at,
            self.timeout_secs,
            database,
            table,
            label,
        )?;
        let mut stage_headers = HeaderMap::new();
        stage_headers.insert(AUTHORIZATION, self.auth_header_value());
        stage_headers.insert("fileName", HeaderValue::from_str(&file_name)?);
        let stage_resp = self
            .http
            .put(&upload_url)
            .headers(stage_headers)
            .timeout(Duration::from_secs(step1_timeout))
            .send()
            .await
            .with_context(|| format!("Doris COPY INTO /copy/upload failed ({})", upload_url))?;
        let st = stage_resp.status();
        let target_put_url = if st.as_u16() == 307 || st.is_redirection() {
            let loc = stage_resp
                .headers()
                .get(reqwest::header::LOCATION)
                .and_then(|v| v.to_str().ok())
                .ok_or_else(|| anyhow!("Doris COPY INTO 307 redirect missing Location header"))?;
            rewrite_be_url_with_base(
                loc,
                Some(&upload_url),
                &self.ds.host,
                self.redirect_host_override.as_deref(),
            )
            .and_then(|u| {
                validate_doris_redirect_url(
                    &u,
                    self.scheme(),
                    self.ds.verify_ssl,
                    &self.ds.host,
                    self.redirect_host_override.as_deref(),
                )
            })?
        } else {
            let txt = stage_resp.text().await.unwrap_or_default();
            return Err(anyhow!(
                "Doris COPY INTO /copy/upload expected 307 redirect, got HTTP {}: {}",
                st,
                truncate_chars(&txt, 300)
            ));
        };

        // Step 2: Upload serialized batch payload directly to the redirected stage URL
        let step2_timeout = compute_remaining_deadline_secs(
            deadline_at,
            self.timeout_secs,
            database,
            table,
            label,
        )?;
        let put_resp = self
            .http
            .put(&target_put_url)
            .timeout(Duration::from_secs(step2_timeout))
            .body(body)
            .send()
            .await
            .with_context(|| {
                format!(
                    "Doris COPY INTO stage PUT failed ({})",
                    redact_url_credentials(&target_put_url)
                )
            })?;
        if !put_resp.status().is_success() {
            let pst = put_resp.status();
            let ptxt = put_resp.text().await.unwrap_or_default();
            return Err(anyhow!(
                "Doris COPY INTO stage PUT failed (HTTP {}): {}",
                pst,
                truncate_chars(&ptxt, 300)
            ));
        }

        // Step 3: Commit uploaded file via `POST /copy/query`
        let db_esc = database.replace('`', "``");
        let tbl_esc = table.replace('`', "``");
        let cols_clause = if columns.is_empty() {
            String::new()
        } else {
            let joined = columns
                .iter()
                .map(|c| format!("`{}`", c.replace('`', "``")))
                .collect::<Vec<_>>()
                .join(", ");
            format!(" ({})", joined)
        };
        let mut props = vec![
            "'file.type' = 'json'".to_string(),
            "'file.read_json_by_line' = 'true'".to_string(),
            "'file.strip_outer_array' = 'false'".to_string(),
            "'copy.async' = 'false'".to_string(),
        ];
        if use_gzip {
            props.push("'file.compression' = 'gz'".to_string());
        }
        let copy_sql = format!(
            "COPY INTO `{}`.`{}`{} FROM @~('{}') PROPERTIES ({})",
            db_esc,
            tbl_esc,
            cols_clause,
            file_name.replace('\'', "''"),
            props.join(", ")
        );
        let commit_payload = serde_json::json!({ "sql": copy_sql });
        let step3_timeout = compute_remaining_deadline_secs(
            deadline_at,
            self.timeout_secs,
            database,
            table,
            label,
        )?;
        let commit_resp = self
            .http
            .post(&commit_url)
            .timeout(Duration::from_secs(step3_timeout))
            .header(AUTHORIZATION, self.auth_header_value())
            .json(&commit_payload)
            .send()
            .await
            .with_context(|| format!("Doris COPY INTO /copy/query failed ({})", commit_url))?;
        let cst = commit_resp.status();
        let ctxt = commit_resp.text().await.unwrap_or_default();
        if !cst.is_success() {
            return Err(anyhow!(
                "Doris COPY INTO /copy/query failed (HTTP {}): {}",
                cst,
                truncate_chars(&ctxt, 300)
            ));
        }
        let parsed_json: serde_json::Value = serde_json::from_str(&ctxt).unwrap_or_default();
        let code = parsed_json.get("code").and_then(|v| v.as_i64()).unwrap_or(-1);
        let result_obj = parsed_json
            .pointer("/data/result")
            .or_else(|| parsed_json.get("data"));
        let state = result_obj
            .and_then(|o| o.get("state"))
            .and_then(|v| v.as_str())
            .unwrap_or("");
        let msg = parsed_json
            .get("msg")
            .and_then(|v| v.as_str())
            .or_else(|| result_obj.and_then(|o| o.get("msg")).and_then(|v| v.as_str()))
            .unwrap_or("");
        let already_committed = msg.contains("No files can be copied")
            && msg.contains("files may be loading or loaded");
        if code != 0
            || (!state.is_empty()
                && !state.eq_ignore_ascii_case("FINISHED")
                && !already_committed)
        {
            return Err(anyhow!(
                "Doris COPY INTO commit rejected on {}.{} (code={}, state={}, msg={})",
                database,
                table,
                code,
                state,
                truncate_chars(msg, 300)
            ));
        }
        let parse_u64 = |key: &str| -> Option<u64> {
            result_obj.and_then(|o| o.get(key)).and_then(|v| {
                v.as_u64()
                    .or_else(|| v.as_str().and_then(|s| s.parse::<u64>().ok()))
            })
        };
        let loaded = parse_u64("loadedRows").unwrap_or(row_count);
        let filtered = parse_u64("filterRows").unwrap_or(0);
        let error_url = result_obj
            .and_then(|o| o.get("errorUrl"))
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
            .map(String::from);

        Ok(StreamLoadOutcome {
            response: StreamLoadResponse {
                txn_id: 0,
                label: label.to_string(),
                status: "Success".to_string(),
                existing_job_status: None,
                message: if msg.is_empty() {
                    "COPY INTO FINISHED".to_string()
                } else {
                    msg.to_string()
                },
                number_total_rows: row_count,
                number_loaded_rows: loaded,
                number_filtered_rows: filtered,
                number_unselected_rows: 0,
                load_bytes: bytes_sent,
                load_time_ms: 0,
                error_url,
            },
            bytes_sent,
            error_detail: None,
        })
    }
}
