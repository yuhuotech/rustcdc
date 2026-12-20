use crate::client::DorisSqlClient;
use crate::stream_load::{sanitize_doris_label, DorisBatchRowRef, DorisStreamLoader};
use anyhow::{anyhow, Context, Result};
use async_trait::async_trait;
use chrono::Utc;
use std::collections::hash_map::RandomState;
use std::collections::BTreeMap;
use std::hash::BuildHasher;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use rustcdc_connector_api::{
    BatchCallback, BatchSink, BatchSource, CatalogClient, ConnectorCapabilities, ConnectorFactory,
    SinkWriteOutcome, SplitPlan,
};
use rustcdc_protocol::{
    DataSourceSpec, DmlOp, EffectiveAdvancedParams, EngineType, ResourceId, RowRecord, WriteMode,
};
use rustcdc_schema::{build_create_table_ddl, CreateTableOptions, TableSchema};

static DORIS_LABEL_SEQ: AtomicU64 = AtomicU64::new(1);
static PROCESS_LABEL_NONCE: OnceLock<String> = OnceLock::new();

fn process_label_nonce() -> &'static str {
    PROCESS_LABEL_NONCE.get_or_init(|| {
        let rs = RandomState::new();
        let h = rs.hash_one((std::process::id(), Utc::now().timestamp_nanos_opt().unwrap_or(0)));
        format!("{:08x}", (h & 0xffff_ffff) as u32)
    })
}

/// Generates a process-isolated Doris Stream Load label with PID + random 8-hex entropy + timestamp + seq,
/// sanitized to Doris's `[A-Za-z0-9_-]` charset and <= 128-byte cap (G-01).
pub fn generate_generic_doris_label() -> String {
    let seq = DORIS_LABEL_SEQ.fetch_add(1, Ordering::Relaxed);
    let raw = format!(
        "xsync_g_{}_{}_{}_{}",
        std::process::id(),
        process_label_nonce(),
        Utc::now().timestamp_millis(),
        seq
    );
    sanitize_doris_label(&raw)
}

pub struct DorisConnector {
    sql: DorisSqlClient,
    loader: DorisStreamLoader,
    two_phase_commit: bool,
    is_starrocks: bool,
}

impl DorisConnector {
    pub fn new(ds: &DataSourceSpec, adv: &EffectiveAdvancedParams) -> Result<Self> {
        let two_phase_commit = adv
            .doris_stream_load_props
            .iter()
            .find(|(k, _)| k.trim().eq_ignore_ascii_case("two_phase_commit"))
            .map(|(_, v)| v.trim().eq_ignore_ascii_case("true"))
            .unwrap_or(false);
        let is_starrocks = ds
            .extra_config
            .get("dialect")
            .and_then(|v| v.as_str())
            .is_some_and(|s| s.eq_ignore_ascii_case("starrocks"))
            || ds
                .extra_config
                .get("is_starrocks")
                .and_then(|v| v.as_bool())
                .unwrap_or(false);
        Ok(Self {
            sql: DorisSqlClient::connect(ds, adv)?,
            loader: DorisStreamLoader::new(ds.clone(), adv)?,
            two_phase_commit,
            is_starrocks,
        })
    }
}

#[async_trait]
impl CatalogClient for DorisConnector {
    async fn ping(&self) -> Result<()> {
        self.sql.ping().await
    }

    async fn list_namespaces(&self) -> Result<Vec<String>> {
        self.sql.list_databases().await
    }

    async fn list_resources(&self, namespace: &str) -> Result<Vec<String>> {
        self.sql.list_tables(namespace).await
    }

    async fn introspect_schema(&self, resource: &ResourceId) -> Result<TableSchema> {
        self.sql
            .introspect_table_schema(&resource.namespace, &resource.name)
            .await
    }

    async fn list_indexes(&self, resource: &ResourceId) -> Result<Vec<rustcdc_schema::TableIndexMeta>> {
        self.sql
            .list_table_indexes(&resource.namespace, &resource.name)
            .await
    }

    async fn ensure_resource(
        &self,
        resource: &ResourceId,
        source_schema: &TableSchema,
        opts: &CreateTableOptions,
    ) -> Result<()> {
        rustcdc_schema::validate_create_table_overrides(opts)?;
        self.sql.ensure_database(&resource.namespace).await?;
        let mut eff_opts = opts.clone();
        eff_opts.doris_replication_num = self
            .sql
            .detect_effective_replication_num(opts.doris_replication_num)
            .await;
        let built = build_create_table_ddl(source_schema, &eff_opts);
        if !built.ddl.is_empty() {
            self.sql.execute_sql(&built.ddl).await?;
        }
        Ok(())
    }

    async fn count_rows(&self, resource: &ResourceId, filter: Option<&str>) -> Result<Option<i64>> {
        let count = self
            .sql
            .count_rows(&resource.namespace, &resource.name, filter)
            .await?;
        Ok(Some(count))
    }

    async fn execute_ddl(&self, ddl: &str) -> Result<bool> {
        let trimmed = ddl.trim();
        if trimmed.is_empty() {
            return Ok(true);
        }
        self.sql.execute_sql(trimmed).await?;
        Ok(true)
    }

    async fn cluster_fingerprint(&self) -> Result<Option<String>> {
        let fp = self.sql.cluster_identity().await?;
        Ok(Some(fp))
    }
}

#[async_trait]
impl BatchSource for DorisConnector {
    async fn plan_splits(
        &self,
        resource: &ResourceId,
        split_key: Option<&str>,
        filter: Option<&str>,
        concurrency: u32,
    ) -> Result<Vec<SplitPlan>> {
        let chunks = self
            .sql
            .plan_chunks(&resource.namespace, &resource.name, split_key, filter, concurrency)
            .await?;
        Ok(chunks
            .into_iter()
            .map(|c| SplitPlan {
                split_id: c.chunk_id,
                description: format!(
                    "doris {}.{} chunk {}",
                    resource.namespace, resource.name, c.chunk_id
                ),
                spec: serde_json::json!({ "where_clause": c.where_clause }),
                estimated_rows: None,
            })
            .collect())
    }

    async fn read_split(
        &self,
        resource: &ResourceId,
        columns: &[String],
        split: &SplitPlan,
        batch_size: usize,
        on_batch: &mut BatchCallback<'_>,
    ) -> Result<u64> {
        let where_clause = split
            .spec
            .get("where_clause")
            .and_then(|v| v.as_str())
            .map(String::from);
        self.sql
            .read_rows_in_batches(
                &resource.namespace,
                &resource.name,
                columns,
                where_clause.as_deref(),
                batch_size,
                &mut *on_batch,
            )
            .await
    }
}

#[async_trait]
impl BatchSink for DorisConnector {
    async fn prepare_target(
        &self,
        resource: &ResourceId,
        truncate_before_write: bool,
        pre_sql: Option<&str>,
    ) -> Result<()> {
        if let Some(sql) = pre_sql.map(str::trim).filter(|s| !s.is_empty()) {
            self.sql.execute_statements(sql).await?;
        }
        if truncate_before_write {
            let sql = format!(
                "TRUNCATE TABLE `{}`.`{}`",
                resource.namespace.replace('`', "``"),
                resource.name.replace('`', "``")
            );
            self.sql.execute_sql(&sql).await?;
        }
        Ok(())
    }

    async fn write_batch(
        &self,
        resource: &ResourceId,
        events: &[(DmlOp, RowRecord)],
        mode: WriteMode,
        target_schema: Option<&TableSchema>,
        _isolate_dirty: bool,
    ) -> Result<SinkWriteOutcome> {
        if events.is_empty() {
            return Ok(SinkWriteOutcome::default());
        }
        let target_is_unique = target_schema
            .map(|s| s.is_doris_unique())
            .unwrap_or(matches!(mode, WriteMode::Upsert | WriteMode::Replace));
        let use_delete_sign =
            target_is_unique && matches!(mode, WriteMode::Upsert | WriteMode::Replace);
        let is_starrocks = self.is_starrocks;
        let mut special_exprs = BTreeMap::new();
        if let Some(ts) = target_schema {
            for col in &ts.columns {
                if col.data_type.eq_ignore_ascii_case("bitmap") {
                    special_exprs.insert(col.name.clone(), "to_bitmap".to_string());
                } else if col.data_type.eq_ignore_ascii_case("hll") {
                    special_exprs.insert(col.name.clone(), "hll_hash".to_string());
                } else if is_starrocks
                    && matches!(
                        col.data_type.to_ascii_lowercase().as_str(),
                        "binary" | "varbinary"
                    )
                {
                    // StarRocks Stream Load requires `to_binary(col, 'hex')` for hex-encoded JSON bytes.
                    special_exprs
                        .insert(col.name.clone(), "to_binary({col}, 'hex')".to_string());
                }
            }
        }
        // G-03: In Append/Replace or non-Unique targets without `__DORIS_DELETE_SIGN__`, filter out
        // `DmlOp::Delete` events so deletions are never silently inserted as new rows.
        // MYD-P1-2: Split heterogeneous batches into contiguous ordered sub-batches ONLY when
        // column lists differ or a partial-column Update/Delete requires `partial_columns=true`
        // (full-column Insert/Update/Delete rows all share one Stream Load batch), while strictly
        // preserving same-PK operation order and avoiding cloning row columns/values.
        let mut groups: Vec<(bool, Vec<DorisBatchRowRef<'_>>)> = Vec::new();
        for (op, r) in events {
            if !use_delete_sign && *op == DmlOp::Delete {
                continue;
            }
            let row_omits_target_cols = target_schema.is_some_and(|ts| {
                !ts.columns.is_empty()
                    && ts.columns.iter().any(|tc| {
                        !r.columns
                            .iter()
                            .any(|rc| rc.eq_ignore_ascii_case(&tc.name))
                    })
            });
            let needs_partial_split = use_delete_sign && row_omits_target_cols && *op != DmlOp::Insert;
            let row = DorisBatchRowRef {
                columns: &r.columns,
                values: &r.values,
                op: *op,
            };
            let same_group = groups.last().is_some_and(|(prev_partial, prev_rows)| {
                *prev_partial == needs_partial_split
                    && prev_rows
                        .first()
                        .is_some_and(|first| first.columns == row.columns)
            });
            if same_group {
                groups.last_mut().unwrap().1.push(row);
            } else {
                groups.push((needs_partial_split, vec![row]));
            }
        }
        if groups.is_empty() {
            return Ok(SinkWriteOutcome::default());
        }

        let mut total_written_rows = 0u64;
        let mut total_bytes_written = 0u64;
        let mut total_filtered_rows = 0u64;
        let mut last_error_url: Option<String> = None;
        // CONN-P1-2: In 2PC mode across multiple split groups, pre-commit ALL groups first and
        // commit them together at the end; if any group fails during pre-commit, abort all
        // earlier pre-committed transactions so no partial batch becomes visible.
        let mut pending_2pc: Vec<(i64, String)> = Vec::new();

        let precommit_res: Result<()> = async {
            for (_needs_partial, rows) in groups {
                let sub_cols = rows[0].columns;
                let has_update = rows.iter().any(|r| r.op == DmlOp::Update);
                let sub_omits_target_cols = target_schema.is_some_and(|ts| {
                    !ts.columns.is_empty()
                        && ts.columns.iter().any(|tc| {
                            !sub_cols
                                .iter()
                                .any(|rc| rc.eq_ignore_ascii_case(&tc.name))
                        })
                });
                let partial_columns = if use_delete_sign && sub_omits_target_cols {
                    if has_update {
                        if target_schema.is_some_and(|ts| !ts.is_doris_unique_mow()) {
                            return Err(anyhow!(
                                "FATAL_POLICY_ERROR: Doris 目标表 {}.{} 为非 Merge-on-Write 模型 ({:?})，不支持部分列更新 (partial_columns=true)；请改用 Unique MoW 表或在源库开启 binlog_row_image=FULL",
                                resource.namespace,
                                resource.name,
                                target_schema.and_then(|ts| ts.table_model.as_deref())
                            ));
                        }
                        true
                    } else {
                        // Partial-column DELETE on Unique MoW table also benefits from partial_columns=true
                        target_schema.is_some_and(|ts| ts.is_doris_unique_mow())
                            && rows.iter().all(|r| r.op == DmlOp::Delete)
                    }
                } else {
                    false
                };

                let label = generate_generic_doris_label();
                let outcome = self
                    .loader
                    .load_batch_refs_with_schema_options_and_deadline(
                        &resource.namespace,
                        &resource.name,
                        &label,
                        &rows,
                        mode,
                        target_is_unique,
                        self.two_phase_commit,
                        partial_columns,
                        if special_exprs.is_empty() {
                            None
                        } else {
                            Some(&special_exprs)
                        },
                        None,
                    )
                    .await?;
                if self.two_phase_commit {
                    let already_committed = outcome
                        .response
                        .existing_job_status
                        .as_deref()
                        .is_some_and(|s| {
                            s.eq_ignore_ascii_case("FINISHED")
                                || s.eq_ignore_ascii_case("VISIBLE")
                                || s.eq_ignore_ascii_case("COMMITTED")
                        });
                    if !already_committed {
                        let commit_label = if !outcome.response.label.is_empty() {
                            outcome.response.label.clone()
                        } else {
                            label
                        };
                        pending_2pc.push((outcome.response.txn_id, commit_label));
                    }
                }
                total_written_rows =
                    total_written_rows.saturating_add(outcome.response.number_loaded_rows);
                total_bytes_written = total_bytes_written.saturating_add(outcome.bytes_sent);
                total_filtered_rows =
                    total_filtered_rows.saturating_add(outcome.response.number_filtered_rows);
                if outcome.response.error_url.is_some() {
                    last_error_url = outcome.response.error_url;
                }
            }
            Ok(())
        }
        .await;

        if let Err(err) = precommit_res {
            for (txn_id, lbl) in &pending_2pc {
                if *txn_id > 0 {
                    let _ = self
                        .loader
                        .finish_2pc(&resource.namespace, *txn_id, false)
                        .await;
                } else {
                    let _ = self
                        .loader
                        .finish_2pc_by_label_for_table(
                            &resource.namespace,
                            &resource.name,
                            lbl,
                            false,
                        )
                        .await;
                }
            }
            return Err(err);
        }

        for (idx, (txn_id, commit_label)) in pending_2pc.iter().enumerate() {
            let commit_res = if *txn_id > 0 {
                self.loader
                    .finish_2pc(&resource.namespace, *txn_id, true)
                    .await
            } else {
                // G-02 / CONN-P1-2: PRECOMMITTED with txn_id == 0 commits via table-scoped
                // `/api/{db}/{table}/_stream_load_2pc` label header.
                self.loader
                    .finish_2pc_by_label_for_table(
                        &resource.namespace,
                        &resource.name,
                        commit_label,
                        true,
                    )
                    .await
                    .with_context(|| {
                        format!(
                            "Doris 2PC commit by label failed after PRECOMMITTED with txn_id=0 (db={}, table={}, label={})",
                            resource.namespace, resource.name, commit_label
                        )
                    })
            };
            if let Err(err) = commit_res {
                // D-3: Best-effort abort all remaining un-attempted 2PC transactions so they are
                // not leaked in PRECOMMITTED state, and explicitly report partial-commit state.
                let mut aborted_remaining = 0usize;
                for (rem_txn_id, rem_label) in &pending_2pc[(idx + 1)..] {
                    let abort_res = if *rem_txn_id > 0 {
                        self.loader
                            .finish_2pc(&resource.namespace, *rem_txn_id, false)
                            .await
                    } else {
                        self.loader
                            .finish_2pc_by_label_for_table(
                                &resource.namespace,
                                &resource.name,
                                rem_label,
                                false,
                            )
                            .await
                    };
                    if abort_res.is_ok() {
                        aborted_remaining += 1;
                    }
                }
                let remaining_total = pending_2pc.len().saturating_sub(idx + 1);
                return Err(err.context(format!(
                    "Doris 2PC partial-commit failure on {}.{} (committed={}/{}, failed_group={}, failed_txn_id={}, failed_label={}, aborted_remaining={}/{})",
                    resource.namespace,
                    resource.name,
                    idx,
                    pending_2pc.len(),
                    idx,
                    txn_id,
                    commit_label,
                    aborted_remaining,
                    remaining_total
                )));
            }
        }
        Ok(SinkWriteOutcome {
            written_rows: total_written_rows,
            bytes_written: total_bytes_written,
            filtered_rows: total_filtered_rows,
            dirty_rows: Vec::new(),
            extra_error_url: last_error_url,
        })
    }

    async fn finalize_target(
        &self,
        _resource: &ResourceId,
        post_sql: Option<&str>,
    ) -> Result<()> {
        if let Some(sql) = post_sql.map(str::trim).filter(|s| !s.is_empty()) {
            self.sql.execute_statements(sql).await?;
        }
        Ok(())
    }
}

pub struct DorisConnectorFactory;

impl ConnectorFactory for DorisConnectorFactory {
    fn engine_type(&self) -> EngineType {
        EngineType::Doris
    }

    fn capabilities(&self) -> ConnectorCapabilities {
        ConnectorCapabilities {
            batch_source: true,
            batch_sink: true,
            streaming_source: true,
            streaming_sink: true,
            supports_ddl: true,
            supports_upsert: true,
            supports_delete: true,
        }
    }

    fn create_catalog(
        &self,
        ds: &DataSourceSpec,
        adv: &EffectiveAdvancedParams,
    ) -> Result<Arc<dyn CatalogClient>> {
        Ok(Arc::new(DorisConnector::new(ds, adv)?))
    }

    fn create_batch_source(
        &self,
        ds: &DataSourceSpec,
        adv: &EffectiveAdvancedParams,
    ) -> Result<Arc<dyn BatchSource>> {
        Ok(Arc::new(DorisConnector::new(ds, adv)?))
    }

    fn create_batch_sink(
        &self,
        ds: &DataSourceSpec,
        adv: &EffectiveAdvancedParams,
    ) -> Result<Arc<dyn BatchSink>> {
        Ok(Arc::new(DorisConnector::new(ds, adv)?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn generic_doris_label_includes_pid_entropy_and_is_unique() {
        let l1 = generate_generic_doris_label();
        let l2 = generate_generic_doris_label();
        let pid_prefix = format!("xsync_g_{}_", std::process::id());
        assert!(l1.starts_with(&pid_prefix), "label={}", l1);
        assert!(l2.starts_with(&pid_prefix), "label={}", l2);
        assert_ne!(l1, l2);
        assert!(l1.len() <= 128);
        assert!(l1
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-'));
    }

    #[tokio::test]
    async fn doris_connector_2pc_precommitted_txn_id_zero_commits_by_label() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();

        let server = tokio::spawn(async move {
            let mut commit_headers: Vec<(String, String)> = Vec::new();
            for req_idx in 0..3 {
                let (mut sock, _) = listener.accept().await.unwrap();
                let mut buf = Vec::new();
                let mut tmp = [0u8; 4096];
                let mut header_end = None;
                let mut content_len = 0usize;
                loop {
                    let n = sock.read(&mut tmp).await.unwrap();
                    if n == 0 {
                        break;
                    }
                    buf.extend_from_slice(&tmp[..n]);
                    if header_end.is_none() {
                        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                            header_end = Some(pos + 4);
                            let hdr = String::from_utf8_lossy(&buf[..pos]);
                            for line in hdr.lines() {
                                if let Some((k, v)) = line.split_once(':') {
                                    if k.eq_ignore_ascii_case("content-length") {
                                        content_len = v.trim().parse().unwrap_or(0);
                                    }
                                }
                            }
                        }
                    }
                    if let Some(he) = header_end {
                        if buf.len() >= he + content_len {
                            break;
                        }
                    }
                }
                let he = header_end.unwrap_or(buf.len());
                let hdr_str = String::from_utf8_lossy(&buf[..he]);
                let mut label = String::new();
                let mut txn_op = String::new();
                for line in hdr_str.lines() {
                    if let Some((k, v)) = line.split_once(':') {
                        if k.eq_ignore_ascii_case("label") {
                            label = v.trim().to_string();
                        } else if k.eq_ignore_ascii_case("txn_operation") {
                            txn_op = v.trim().to_string();
                        }
                    }
                }
                let json = match req_idx {
                    0 => format!(
                        r#"{{"Status":"Success","Label":"{}","NumberLoadedRows":0}}"#,
                        label
                    ),
                    1 => format!(
                        r#"{{"TxnId":0,"Status":"Label Already Exists","ExistingJobStatus":"PRECOMMITTED","Label":"{}","NumberLoadedRows":1}}"#,
                        label
                    ),
                    _ => {
                        commit_headers.push((label.clone(), txn_op.clone()));
                        r#"{"status":"Success","msg":"commit ok"}"#.to_string()
                    }
                };
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    json.len(),
                    json
                );
                sock.write_all(resp.as_bytes()).await.unwrap();
                let _ = sock.shutdown().await;
            }
            commit_headers
        });

        let ds = DataSourceSpec {
            id: 1,
            name: "mock-doris-2pc".into(),
            engine_type: EngineType::Doris,
            protocol: Some("http".into()),
            host: "127.0.0.1".into(),
            port: 9030,
            http_port: Some(port),
            database: "ods".into(),
            username: "root".into(),
            password: "".into(),
            verify_ssl: false,
            extra_config: BTreeMap::new(),
        };
        let mut adv = EffectiveAdvancedParams::default();
        adv.doris_stream_load_props
            .insert("two_phase_commit".into(), "true".into());
        let conn = DorisConnector::new(&ds, &adv).unwrap();
        let events = vec![(
            DmlOp::Insert,
            RowRecord {
                columns: vec!["id".into()],
                values: vec![rustcdc_protocol::CellValue::Int(1)],
            },
        )];
        let res = ResourceId::new("ods", "t1");
        conn.write_batch(&res, &events, WriteMode::Upsert, None, false)
            .await
            .unwrap();
        let commits = server.await.unwrap();
        assert_eq!(commits.len(), 1);
        assert!(commits[0].0.starts_with("xsync_g_"));
        assert_eq!(commits[0].1, "commit");
    }

    #[tokio::test]
    async fn doris_connector_append_skips_delete_events_without_http_call() {
        let ds = DataSourceSpec {
            id: 1,
            name: "mock-doris-append".into(),
            engine_type: EngineType::Doris,
            protocol: Some("http".into()),
            host: "127.0.0.1".into(),
            port: 9030,
            http_port: Some(1), // unreachable port; must not be called when all events are filtered
            database: "ods".into(),
            username: "root".into(),
            password: "".into(),
            verify_ssl: false,
            extra_config: BTreeMap::new(),
        };
        let adv = EffectiveAdvancedParams::default();
        let conn = DorisConnector::new(&ds, &adv).unwrap();
        let events = vec![(
            DmlOp::Delete,
            RowRecord {
                columns: vec!["id".into()],
                values: vec![rustcdc_protocol::CellValue::Int(99)],
            },
        )];
        let out = conn
            .write_batch(&ResourceId::new("ods", "t1"), &events, WriteMode::Append, None, false)
            .await
            .unwrap();
        assert_eq!(out.written_rows, 0);
        assert_eq!(out.bytes_written, 0);
        assert_eq!(out.filtered_rows, 0);
    }

    #[tokio::test]
    async fn doris_connector_splits_heterogeneous_batches_enables_partial_columns_and_reports_filtered_rows() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;
        use rustcdc_schema::ColumnSchema;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();

        let server = tokio::spawn(async move {
            let mut recorded: Vec<(Option<String>, String)> = Vec::new();
            // Request 0: empty probe -> 200 OK (flips direct_mode)
            // Request 1: sub-batch 1 (Insert full row: id, name, amt -> no partial_columns)
            // Request 2: sub-batch 2 (Update partial row: id, amt -> partial_columns=true, filtered=2)
            for req_idx in 0..3 {
                let (mut sock, _) = listener.accept().await.unwrap();
                let mut buf = Vec::new();
                let mut tmp = [0u8; 4096];
                let mut header_end = None;
                let mut content_len = 0usize;
                loop {
                    let n = sock.read(&mut tmp).await.unwrap();
                    if n == 0 {
                        break;
                    }
                    buf.extend_from_slice(&tmp[..n]);
                    if header_end.is_none() {
                        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                            header_end = Some(pos + 4);
                            let hdr = String::from_utf8_lossy(&buf[..pos]);
                            for line in hdr.lines() {
                                if let Some((k, v)) = line.split_once(':') {
                                    if k.eq_ignore_ascii_case("content-length") {
                                        content_len = v.trim().parse().unwrap_or(0);
                                    }
                                }
                            }
                        }
                    }
                    if let Some(he) = header_end {
                        if buf.len() >= he + content_len {
                            break;
                        }
                    }
                }
                let he = header_end.unwrap_or(buf.len());
                let hdr_str = String::from_utf8_lossy(&buf[..he]);
                let mut partial_hdr = None;
                let mut cols_hdr = String::new();
                for line in hdr_str.lines() {
                    if let Some((k, v)) = line.split_once(':') {
                        if k.eq_ignore_ascii_case("partial_columns") {
                            partial_hdr = Some(v.trim().to_string());
                        } else if k.eq_ignore_ascii_case("columns") {
                            cols_hdr = v.trim().to_string();
                        }
                    }
                }
                if req_idx > 0 {
                    recorded.push((partial_hdr, cols_hdr));
                }
                let json = match req_idx {
                    0 => r#"{"Status":"Success","Label":"p","NumberLoadedRows":0,"NumberFilteredRows":0}"#,
                    1 => r#"{"Status":"Success","Label":"b1","NumberLoadedRows":1,"NumberFilteredRows":0}"#,
                    _ => r#"{"Status":"Success","Label":"b2","NumberLoadedRows":1,"NumberFilteredRows":2}"#,
                };
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    json.len(),
                    json
                );
                sock.write_all(resp.as_bytes()).await.unwrap();
                let _ = sock.shutdown().await;
            }
            recorded
        });

        let ds = DataSourceSpec {
            id: 1,
            name: "mock-doris-mow".into(),
            engine_type: EngineType::Doris,
            protocol: Some("http".into()),
            host: "127.0.0.1".into(),
            port: 9030,
            http_port: Some(port),
            database: "ods".into(),
            username: "root".into(),
            password: "".into(),
            verify_ssl: false,
            extra_config: BTreeMap::new(),
        };
        let adv = EffectiveAdvancedParams::default();
        let conn = DorisConnector::new(&ds, &adv).unwrap();

        let mow_schema = TableSchema {
            database: "ods".into(),
            table: "orders".into(),
            columns: vec![
                ColumnSchema::from_raw_type("id", "bigint"),
                ColumnSchema::from_raw_type("name", "varchar(64)"),
                ColumnSchema::from_raw_type("amt", "int"),
            ],
            primary_keys: vec!["id".into()],
            unique_keys: vec![],
            comment: None,
            table_model: Some("UNIQUE".into()),
        };

        let events = vec![
            (
                DmlOp::Insert,
                RowRecord {
                    columns: vec!["id".into(), "name".into(), "amt".into()],
                    values: vec![
                        rustcdc_protocol::CellValue::Int(1),
                        rustcdc_protocol::CellValue::String("alice".into()),
                        rustcdc_protocol::CellValue::Int(100),
                    ],
                },
            ),
            (
                DmlOp::Update,
                RowRecord {
                    columns: vec!["id".into(), "amt".into()],
                    values: vec![
                        rustcdc_protocol::CellValue::Int(1),
                        rustcdc_protocol::CellValue::Int(200),
                    ],
                },
            ),
        ];

        let outcome = conn
            .write_batch(
                &ResourceId::new("ods", "orders"),
                &events,
                WriteMode::Upsert,
                Some(&mow_schema),
                false,
            )
            .await
            .unwrap();
        assert_eq!(outcome.written_rows, 2);
        assert_eq!(outcome.filtered_rows, 2);
        let reqs = server.await.unwrap();
        assert_eq!(reqs.len(), 2);
        assert_eq!(reqs[0].0, None);
        assert!(reqs[0].1.contains("`name`"));
        assert_eq!(reqs[1].0.as_deref(), Some("true"));
        assert!(!reqs[1].1.contains("`name`"));

        // Partial update on UNIQUE_MOR must fail fast with FATAL_POLICY_ERROR
        let mut mor_schema = mow_schema;
        mor_schema.table_model = Some("UNIQUE_MOR".into());
        let mor_err = conn
            .write_batch(
                &ResourceId::new("ods", "orders"),
                &events[1..],
                WriteMode::Upsert,
                Some(&mor_schema),
                false,
            )
            .await
            .unwrap_err();
        assert!(mor_err.to_string().contains("FATAL_POLICY_ERROR"));
    }

    #[tokio::test]
    async fn doris_connector_2pc_precommits_all_groups_first_and_aborts_on_failure_and_replace_deletes() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;
        use rustcdc_schema::ColumnSchema;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();

        let server = tokio::spawn(async move {
            // Sequence of 4 requests for atomic multi-group 2PC failure rollback:
            // 0: empty probe -> 200 Success (direct_mode = true)
            // 1: Group 0 (Insert) -> 200 PRECOMMITTED TxnId=101
            // 2: Group 1 (Delete in Replace mode -> must contain __DORIS_DELETE_SIGN__:1) -> 200 Fail (data quality)
            // 3: 2PC ABORT for TxnId=101 (NOT commit!)
            let mut ops_log: Vec<(String, String, String, String)> = Vec::new();
            for req_idx in 0..4 {
                let (mut sock, _) = listener.accept().await.unwrap();
                let mut buf = Vec::new();
                let mut tmp = [0u8; 4096];
                let mut header_end = None;
                let mut content_len = 0usize;
                loop {
                    let n = sock.read(&mut tmp).await.unwrap();
                    if n == 0 {
                        break;
                    }
                    buf.extend_from_slice(&tmp[..n]);
                    if header_end.is_none() {
                        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                            header_end = Some(pos + 4);
                            let hdr = String::from_utf8_lossy(&buf[..pos]);
                            for line in hdr.lines() {
                                if let Some((k, v)) = line.split_once(':') {
                                    if k.eq_ignore_ascii_case("content-length") {
                                        content_len = v.trim().parse().unwrap_or(0);
                                    }
                                }
                            }
                        }
                    }
                    if let Some(he) = header_end {
                        if buf.len() >= he + content_len {
                            break;
                        }
                    }
                }
                let he = header_end.unwrap_or(buf.len());
                let hdr_str = String::from_utf8_lossy(&buf[..he]);
                let path = hdr_str
                    .lines()
                    .next()
                    .and_then(|l| l.split_whitespace().nth(1))
                    .unwrap_or("")
                    .to_string();
                let mut txn_op = String::new();
                let mut txn_id = String::new();
                for line in hdr_str.lines() {
                    if let Some((k, v)) = line.split_once(':') {
                        if k.eq_ignore_ascii_case("txn_operation") {
                            txn_op = v.trim().to_string();
                        } else if k.eq_ignore_ascii_case("txn_id") {
                            txn_id = v.trim().to_string();
                        }
                    }
                }
                let body = String::from_utf8_lossy(&buf[he..]).into_owned();
                ops_log.push((path, txn_op, txn_id, body));

                let json = match req_idx {
                    0 => r#"{"Status":"Success","Label":"p","NumberLoadedRows":0}"#,
                    1 => r#"{"TxnId":101,"Status":"Success","Label":"g0","NumberLoadedRows":1}"#,
                    2 => r#"{"TxnId":102,"Status":"Fail","Message":"[DATA_QUALITY_ERROR] bad row"}"#,
                    _ => r#"{"status":"Success","msg":"aborted"}"#,
                };
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    json.len(),
                    json
                );
                sock.write_all(resp.as_bytes()).await.unwrap();
                let _ = sock.shutdown().await;
            }
            ops_log
        });

        let ds = DataSourceSpec {
            id: 1,
            name: "mock-doris-2pc-abort".into(),
            engine_type: EngineType::Doris,
            protocol: Some("http".into()),
            host: "127.0.0.1".into(),
            port: 9030,
            http_port: Some(port),
            database: "ods".into(),
            username: "root".into(),
            password: "".into(),
            verify_ssl: false,
            extra_config: BTreeMap::new(),
        };
        let mut adv = EffectiveAdvancedParams::default();
        adv.doris_stream_load_props
            .insert("two_phase_commit".into(), "true".into());
        let conn = DorisConnector::new(&ds, &adv).unwrap();

        let uniq_schema = TableSchema {
            database: "ods".into(),
            table: "t1".into(),
            columns: vec![
                ColumnSchema::from_raw_type("id", "bigint"),
                ColumnSchema::from_raw_type("name", "varchar(64)"),
            ],
            primary_keys: vec!["id".into()],
            unique_keys: vec![],
            comment: None,
            table_model: Some("UNIQUE".into()),
        };

        let events = vec![
            (
                DmlOp::Insert,
                RowRecord {
                    columns: vec!["id".into(), "name".into()],
                    values: vec![
                        rustcdc_protocol::CellValue::Int(1),
                        rustcdc_protocol::CellValue::String("a".into()),
                    ],
                },
            ),
            (
                DmlOp::Delete,
                RowRecord {
                    columns: vec!["id".into()],
                    values: vec![rustcdc_protocol::CellValue::Int(2)],
                },
            ),
        ];

        let err = conn
            .write_batch(
                &ResourceId::new("ods", "t1"),
                &events,
                WriteMode::Replace,
                Some(&uniq_schema),
                false,
            )
            .await
            .unwrap_err();
        assert!(err.to_string().contains("DATA_QUALITY_ERROR"));

        let ops_log = server.await.unwrap();
        assert_eq!(ops_log.len(), 4);
        // Group 1 was a Delete in Replace mode on Unique table -> carried __DORIS_DELETE_SIGN__:1
        assert!(
            ops_log[2].3.contains("\"__DORIS_DELETE_SIGN__\":1"),
            "body={}",
            ops_log[2].3
        );
        // Group 0 (TxnId=101) was ABORTED (never committed!) when Group 1 failed
        assert_eq!(ops_log[3].1, "abort");
        assert_eq!(ops_log[3].2, "101");
    }

    #[tokio::test]
    async fn doris_connector_2pc_commits_all_groups_only_after_all_precommit_with_table_label_url() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();

        let server = tokio::spawn(async move {
            // 0: empty probe -> 200 ok
            // 1: group 0 (Insert) -> precommit TxnId=201
            // 2: group 1 (Update) -> precommit Label Already Exists + PRECOMMITTED TxnId=0
            // 3: commit TxnId=201
            // 4: commit group 1 by label -> MUST hit /api/ods/t1/_stream_load_2pc!
            let mut log: Vec<(String, String, String)> = Vec::new();
            for req_idx in 0..5 {
                let (mut sock, _) = listener.accept().await.unwrap();
                let mut buf = Vec::new();
                let mut tmp = [0u8; 4096];
                let mut header_end = None;
                let mut content_len = 0usize;
                loop {
                    let n = sock.read(&mut tmp).await.unwrap();
                    if n == 0 {
                        break;
                    }
                    buf.extend_from_slice(&tmp[..n]);
                    if header_end.is_none() {
                        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                            header_end = Some(pos + 4);
                            let hdr = String::from_utf8_lossy(&buf[..pos]);
                            for line in hdr.lines() {
                                if let Some((k, v)) = line.split_once(':') {
                                    if k.eq_ignore_ascii_case("content-length") {
                                        content_len = v.trim().parse().unwrap_or(0);
                                    }
                                }
                            }
                        }
                    }
                    if let Some(he) = header_end {
                        if buf.len() >= he + content_len {
                            break;
                        }
                    }
                }
                let he = header_end.unwrap_or(buf.len());
                let hdr_str = String::from_utf8_lossy(&buf[..he]);
                let path = hdr_str
                    .lines()
                    .next()
                    .and_then(|l| l.split_whitespace().nth(1))
                    .unwrap_or("")
                    .to_string();
                let mut txn_op = String::new();
                let mut label = String::new();
                for line in hdr_str.lines() {
                    if let Some((k, v)) = line.split_once(':') {
                        if k.eq_ignore_ascii_case("txn_operation") {
                            txn_op = v.trim().to_string();
                        } else if k.eq_ignore_ascii_case("label") {
                            label = v.trim().to_string();
                        }
                    }
                }
                log.push((path, txn_op, label.clone()));
                let json = match req_idx {
                    0 => r#"{"Status":"Success","Label":"p","NumberLoadedRows":0}"#.to_string(),
                    1 => format!(r#"{{"TxnId":201,"Status":"Success","Label":"{}","NumberLoadedRows":1}}"#, label),
                    2 => format!(r#"{{"TxnId":0,"Status":"Label Already Exists","ExistingJobStatus":"PRECOMMITTED","Label":"{}","NumberLoadedRows":1}}"#, label),
                    _ => r#"{"status":"Success","msg":"commit ok"}"#.to_string(),
                };
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    json.len(),
                    json
                );
                sock.write_all(resp.as_bytes()).await.unwrap();
                let _ = sock.shutdown().await;
            }
            log
        });

        let ds = DataSourceSpec {
            id: 1,
            name: "mock-doris-2pc-ok".into(),
            engine_type: EngineType::Doris,
            protocol: Some("http".into()),
            host: "127.0.0.1".into(),
            port: 9030,
            http_port: Some(port),
            database: "ods".into(),
            username: "root".into(),
            password: "".into(),
            verify_ssl: false,
            extra_config: BTreeMap::new(),
        };
        let mut adv = EffectiveAdvancedParams::default();
        adv.doris_stream_load_props
            .insert("two_phase_commit".into(), "true".into());
        let conn = DorisConnector::new(&ds, &adv).unwrap();

        let events = vec![
            (
                DmlOp::Insert,
                RowRecord {
                    columns: vec!["id".into()],
                    values: vec![rustcdc_protocol::CellValue::Int(1)],
                },
            ),
            (
                DmlOp::Update,
                RowRecord {
                    columns: vec!["id".into(), "name".into()],
                    values: vec![
                        rustcdc_protocol::CellValue::Int(2),
                        rustcdc_protocol::CellValue::String("u".into()),
                    ],
                },
            ),
        ];
        conn.write_batch(&ResourceId::new("ods", "t1"), &events, WriteMode::Upsert, None, false)
            .await
            .unwrap();
        let log = server.await.unwrap();
        assert_eq!(log.len(), 5);
        // Both pre-commits occurred BEFORE either commit
        assert_eq!(log[1].0, "/api/ods/t1/_stream_load");
        assert_eq!(log[2].0, "/api/ods/t1/_stream_load");
        assert_eq!(log[3].1, "commit");
        assert_eq!(log[4].0, "/api/ods/t1/_stream_load_2pc");
        assert_eq!(log[4].1, "commit");
    }

    #[tokio::test]
    async fn doris_connector_2pc_aborts_remaining_groups_and_reports_partial_commit_on_mid_commit_failure() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();

        let server = tokio::spawn(async move {
            // 0: empty probe -> 200 ok (direct_mode=true)
            // 1: group 0 precommit -> TxnId=301
            // 2: group 1 precommit -> TxnId=302
            // 3: group 2 precommit -> TxnId=303
            // 4: commit 301 -> Success
            // 5: commit 302 -> non-retryable Fail
            // 6: abort 303 -> Success (best-effort cleanup of remaining un-attempted group!)
            let mut log: Vec<(String, String, String)> = Vec::new();
            for req_idx in 0..7 {
                let (mut sock, _) = listener.accept().await.unwrap();
                let mut buf = Vec::new();
                let mut tmp = [0u8; 4096];
                let mut header_end = None;
                let mut content_len = 0usize;
                loop {
                    let n = sock.read(&mut tmp).await.unwrap();
                    if n == 0 {
                        break;
                    }
                    buf.extend_from_slice(&tmp[..n]);
                    if header_end.is_none() {
                        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                            header_end = Some(pos + 4);
                            let hdr = String::from_utf8_lossy(&buf[..pos]);
                            for line in hdr.lines() {
                                if let Some((k, v)) = line.split_once(':') {
                                    if k.eq_ignore_ascii_case("content-length") {
                                        content_len = v.trim().parse().unwrap_or(0);
                                    }
                                }
                            }
                        }
                    }
                    if let Some(he) = header_end {
                        if buf.len() >= he + content_len {
                            break;
                        }
                    }
                }
                let he = header_end.unwrap_or(buf.len());
                let hdr_str = String::from_utf8_lossy(&buf[..he]);
                let path = hdr_str
                    .lines()
                    .next()
                    .and_then(|l| l.split_whitespace().nth(1))
                    .unwrap_or("")
                    .to_string();
                let mut txn_op = String::new();
                let mut txn_id = String::new();
                for line in hdr_str.lines() {
                    if let Some((k, v)) = line.split_once(':') {
                        if k.eq_ignore_ascii_case("txn_operation") {
                            txn_op = v.trim().to_string();
                        } else if k.eq_ignore_ascii_case("txn_id") {
                            txn_id = v.trim().to_string();
                        }
                    }
                }
                log.push((path, txn_op, txn_id));
                let json = match req_idx {
                    0 => r#"{"Status":"Success","Label":"p","NumberLoadedRows":0}"#,
                    1 => r#"{"TxnId":301,"Status":"Success","Label":"g0","NumberLoadedRows":1}"#,
                    2 => r#"{"TxnId":302,"Status":"Success","Label":"g1","NumberLoadedRows":1}"#,
                    3 => r#"{"TxnId":303,"Status":"Success","Label":"g2","NumberLoadedRows":1}"#,
                    4 => r#"{"status":"Success","msg":"commit ok"}"#,
                    5 => r#"{"status":"Fail","msg":"transaction [302] aborted by coordinator"}"#,
                    _ => r#"{"status":"Success","msg":"abort ok"}"#,
                };
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    json.len(),
                    json
                );
                sock.write_all(resp.as_bytes()).await.unwrap();
                let _ = sock.shutdown().await;
            }
            log
        });

        let ds = DataSourceSpec {
            id: 1,
            name: "mock-doris-2pc-partial-commit".into(),
            engine_type: EngineType::Doris,
            protocol: Some("http".into()),
            host: "127.0.0.1".into(),
            port: 9030,
            http_port: Some(port),
            database: "ods".into(),
            username: "root".into(),
            password: "".into(),
            verify_ssl: false,
            extra_config: BTreeMap::new(),
        };
        let mut adv = EffectiveAdvancedParams::default();
        adv.doris_stream_load_props
            .insert("two_phase_commit".into(), "true".into());
        let conn = DorisConnector::new(&ds, &adv).unwrap();

        // 3 distinct column sets -> 3 split Stream Load groups -> 3 2PC txns
        let events = vec![
            (
                DmlOp::Insert,
                RowRecord {
                    columns: vec!["id".into()],
                    values: vec![rustcdc_protocol::CellValue::Int(1)],
                },
            ),
            (
                DmlOp::Insert,
                RowRecord {
                    columns: vec!["id".into(), "a".into()],
                    values: vec![
                        rustcdc_protocol::CellValue::Int(2),
                        rustcdc_protocol::CellValue::Int(10),
                    ],
                },
            ),
            (
                DmlOp::Insert,
                RowRecord {
                    columns: vec!["id".into(), "b".into()],
                    values: vec![
                        rustcdc_protocol::CellValue::Int(3),
                        rustcdc_protocol::CellValue::Int(20),
                    ],
                },
            ),
        ];
        let err = conn
            .write_batch(&ResourceId::new("ods", "t1"), &events, WriteMode::Upsert, None, false)
            .await
            .unwrap_err();
        let err_msg = format!("{:#}", err);
        assert!(err_msg.contains("partial-commit"), "err={}", err_msg);
        assert!(err_msg.contains("committed=1/3"), "err={}", err_msg);
        assert!(err_msg.contains("aborted_remaining=1/1"), "err={}", err_msg);

        let log = server.await.unwrap();
        assert_eq!(log.len(), 7);
        assert_eq!(log[4].1, "commit");
        assert_eq!(log[4].2, "301");
        assert_eq!(log[5].1, "commit");
        assert_eq!(log[5].2, "302");
        // Remaining group 2 (303) MUST be aborted!
        assert_eq!(log[6].1, "abort");
        assert_eq!(log[6].2, "303");
    }
}
