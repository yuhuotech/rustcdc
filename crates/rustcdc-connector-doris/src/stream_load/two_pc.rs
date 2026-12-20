use super::url_label::{
    redact_url_credentials, rewrite_be_url_with_base, sanitize_doris_label, truncate_chars,
    validate_doris_redirect_url,
};
use super::DorisStreamLoader;
use anyhow::{anyhow, Context, Result};
use reqwest::header::AUTHORIZATION;
use std::time::Duration;
use tracing::warn;

impl DorisStreamLoader {
    /// Commits or aborts a pre-committed 2PC Stream Load transaction by `txn_id`
    /// (`txn_operation`: `"commit"` or `"abort"`), with bounded retry and idempotent handling.
    pub async fn finish_2pc(&self, database: &str, txn_id: i64, commit: bool) -> Result<()> {
        let txn_str = txn_id.to_string();
        self.finish_2pc_inner(database, None, "txn_id", &txn_str, txn_id, commit)
            .await
    }

    /// Commits or aborts a pre-committed 2PC Stream Load transaction by `label` header.
    /// Delegates to `finish_2pc_by_label_for_table` with empty table (database-level endpoint).
    pub async fn finish_2pc_by_label(&self, database: &str, label: &str, commit: bool) -> Result<()> {
        self.finish_2pc_by_label_for_table(database, "", label, commit)
            .await
    }

    /// Commits or aborts a pre-committed 2PC Stream Load transaction by `label` header, targeting
    /// `/api/{db}/{table}/_stream_load_2pc` when `table` is non-empty and falling back to
    /// `/api/{db}/_stream_load_2pc` when `table` is empty (CONN-P1-2).
    pub async fn finish_2pc_by_label_for_table(
        &self,
        database: &str,
        table: &str,
        label: &str,
        commit: bool,
    ) -> Result<()> {
        let clean = sanitize_doris_label(label);
        if clean.is_empty() {
            return Err(anyhow!("Doris 2PC label is empty"));
        }
        let tbl_opt = if table.trim().is_empty() {
            None
        } else {
            Some(table)
        };
        self.finish_2pc_inner(database, tbl_opt, "label", &clean, 0, commit)
            .await
    }

    async fn finish_2pc_inner(
        &self,
        database: &str,
        table: Option<&str>,
        id_header_name: &'static str,
        id_header_val: &str,
        txn_id_for_log: i64,
        commit: bool,
    ) -> Result<()> {
        let fe_url = if let Some(tbl) = table {
            self.build_api_url(&[database, tbl, "_stream_load_2pc"])?
        } else {
            self.build_api_url(&[database, "_stream_load_2pc"])?
        };
        let op = if commit { "commit" } else { "abort" };
        let req_timeout = Duration::from_secs(self.timeout_secs.clamp(15, 60));
        let max_attempts = 4u32;
        let mut backoff_secs = 1u64;

        for attempt in 1..=max_attempts {
            let first_resp = match self
                .http
                .put(&fe_url)
                .header(AUTHORIZATION, self.auth_header_value())
                .header(id_header_name, id_header_val)
                .header("txn_operation", op)
                .timeout(req_timeout)
                .send()
                .await
            {
                Ok(r) => r,
                Err(e) if attempt < max_attempts => {
                    warn!(
                        "Doris 2PC {} FE transport error for {}={} (attempt {}/{}): {}; retrying in {}s",
                        op, id_header_name, id_header_val, attempt, max_attempts, e, backoff_secs
                    );
                    tokio::time::sleep(Duration::from_secs(backoff_secs)).await;
                    backoff_secs = (backoff_secs * 2).min(10);
                    continue;
                }
                Err(e) => {
                    return Err(e).with_context(|| {
                        format!(
                            "Doris 2PC {} FE request failed for {}={}",
                            op, id_header_name, id_header_val
                        )
                    });
                }
            };

            let final_resp = if first_resp.status().is_redirection() {
                let loc = first_resp
                    .headers()
                    .get(reqwest::header::LOCATION)
                    .and_then(|v| v.to_str().ok())
                    .ok_or_else(|| {
                        anyhow!(
                            "Doris 2PC {} redirect ({}) missing Location header for {}={}",
                            op,
                            first_resp.status(),
                            id_header_name,
                            id_header_val
                        )
                    })?;
                let be_url = rewrite_be_url_with_base(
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
                match self
                    .http
                    .put(&be_url)
                    .header(AUTHORIZATION, self.auth_header_value())
                    .header(id_header_name, id_header_val)
                    .header("txn_operation", op)
                    .timeout(req_timeout)
                    .send()
                    .await
                {
                    Ok(r) => r,
                    Err(e) if attempt < max_attempts => {
                        warn!(
                            "Doris 2PC {} BE transport error for {}={} url={} (attempt {}/{}): {}; retrying in {}s",
                            op,
                            id_header_name,
                            id_header_val,
                            redact_url_credentials(&be_url),
                            attempt,
                            max_attempts,
                            e,
                            backoff_secs
                        );
                        tokio::time::sleep(Duration::from_secs(backoff_secs)).await;
                        backoff_secs = (backoff_secs * 2).min(10);
                        continue;
                    }
                    Err(e) => {
                        return Err(e).with_context(|| {
                            format!(
                                "Doris 2PC {} BE request failed for {}={} url={}",
                                op,
                                id_header_name,
                                id_header_val,
                                redact_url_credentials(&be_url)
                            )
                        });
                    }
                }
            } else {
                first_resp
            };

            let status_code = final_resp.status();
            let text = match final_resp.text().await {
                Ok(t) => t,
                Err(e) if attempt < max_attempts => {
                    warn!(
                        "Doris 2PC {} response read error for {}={} (http={}, attempt {}/{}): {}; retrying in {}s",
                        op, id_header_name, id_header_val, status_code, attempt, max_attempts, e, backoff_secs
                    );
                    tokio::time::sleep(Duration::from_secs(backoff_secs)).await;
                    backoff_secs = (backoff_secs * 2).min(10);
                    continue;
                }
                Err(e) => {
                    return Err(e).with_context(|| {
                        format!(
                            "Doris 2PC {} response read failed for {}={} (http={})",
                            op, id_header_name, id_header_val, status_code
                        )
                    });
                }
            };
            if status_code.is_server_error() && attempt < max_attempts {
                warn!(
                    "Doris 2PC {} HTTP {} for {}={} (attempt {}/{}), retrying in {}s",
                    op, status_code, id_header_name, id_header_val, attempt, max_attempts, backoff_secs
                );
                tokio::time::sleep(Duration::from_secs(backoff_secs)).await;
                backoff_secs = (backoff_secs * 2).min(10);
                continue;
            }
            match parse_2pc_response(&text, status_code.as_u16(), txn_id_for_log, op, commit) {
                Ok(()) => return Ok(()),
                Err(err) if attempt < max_attempts && is_retryable_2pc_error(&text) => {
                    warn!(
                        "Doris 2PC {} transient JSON error for {}={} (attempt {}/{}): {}; retrying in {}s",
                        op, id_header_name, id_header_val, attempt, max_attempts, err, backoff_secs
                    );
                    tokio::time::sleep(Duration::from_secs(backoff_secs)).await;
                    backoff_secs = (backoff_secs * 2).min(10);
                    continue;
                }
                Err(err) => return Err(err),
            }
        }
        Err(anyhow!(
            "Doris 2PC {} exhausted retries for {}={}",
            op,
            id_header_name,
            id_header_val
        ))
    }
}

pub(super) fn is_retryable_2pc_error(text: &str) -> bool {
    let low = text.to_ascii_lowercase();
    low.contains("publish timeout")
        || low.contains("not master")
        || low.contains("fail to connect")
        || low.contains("failed to connect")
        || low.contains("try again")
        || low.contains("timed out")
        || low.contains("service unavailable")
        || low.contains("connection reset")
        || low.contains("mem_limit_exceeded")
        || low.contains("memory limit exceeded")
        || low.contains("execute again after enough memory")
}

pub(super) fn parse_2pc_response(text: &str, status_code: u16, txn_id: i64, op: &str, commit: bool) -> Result<()> {
    if let Ok(v) = serde_json::from_str::<serde_json::Value>(text) {
        let st = v
            .get("status")
            .or_else(|| v.get("Status"))
            .and_then(|s| s.as_str())
            .unwrap_or("");
        let msg = v
            .get("msg")
            .or_else(|| v.get("Message"))
            .and_then(|s| s.as_str())
            .unwrap_or("");
        if st.eq_ignore_ascii_case("success")
            || (commit && st.eq_ignore_ascii_case("publish timeout"))
        {
            return Ok(());
        }
        let low = msg.to_ascii_lowercase();
        if commit && (low.contains("already visible") || low.contains("already committed")) {
            return Ok(());
        }
        if !commit
            && (low.contains("already aborted")
                || low.contains("is aborted")
                || low.contains("not found")
                || low.contains("does not exist")
                || low.contains("unknown transaction"))
        {
            return Ok(());
        }
    }
    if (200..300).contains(&status_code)
        && (text.contains("\"status\":\"Success\"") || text.contains("\"Status\":\"Success\""))
    {
        return Ok(());
    }
    Err(anyhow!(
        "Doris 2PC {} rejected for txn_id={} (http={}): {}",
        op,
        txn_id,
        status_code,
        truncate_chars(text, 400)
    ))
}
