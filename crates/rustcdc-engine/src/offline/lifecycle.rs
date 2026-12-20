use super::*;

/// Generates a short fixed-bound temporary table name (`<= 36` chars, safe under MySQL's 64-char
/// identifier limit regardless of source table name length) for offline `atomic_swap` (CORE-P0-12).
/// `tag` is `"s"` (staging), `"o"` (old backup), or `"f"` (failed swap).
pub fn build_atomic_swap_temp_table_name(tag: &str, real_table: &str, run_id: i64) -> String {
    let digest = Sha256::digest(real_table.as_bytes());
    let hash8 = hex::encode(&digest[..4]);
    format!("_xs_{}_{}_{}", tag, hash8, run_id.unsigned_abs())
}

pub(crate) fn check_offline_lease_and_fencing(
    control_plane: Option<&ControlPlaneClient>,
    fencing_triggered: &AtomicBool,
) -> Result<()> {
    if let Some(cp) = control_plane {
        cp.ensure_lease_valid("控制面失联已超过本地安全租约窗口，拒绝继续写入或换表")?;
    }
    if fencing_triggered.load(Ordering::Acquire) {
        return Err(anyhow!(
            "FENCING_CONFLICT: 控制面已拒绝当前离线实例租约 (409 Conflict)，中止后续写入与换表"
        ));
    }
    Ok(())
}

#[derive(Debug, Clone, Default)]
pub struct OfflineRunSummary {
    pub rows_read: u64,
    pub rows_written: u64,
    pub rows_filtered: u64,
    pub bytes_written: u64,
    pub dirty_rows: u64,
    pub read_ms: u64,
    pub transform_ms: u64,
    pub write_ms: u64,
    pub wait_reader_ms: u64,
    pub wait_writer_ms: u64,
    pub split_retries: u64,
}

/// Classifies whether a split-level error is a retryable transient infrastructure fault
/// (network glitch, timeout, deadlock, 502/503/504) vs a fatal policy/config/data error.
pub(crate) fn is_transient_split_error(err: &anyhow::Error) -> bool {
    let msg = format!("{:#}", err).to_ascii_lowercase();
    for fatal in [
        "fatal_policy_error",
        "fencing_conflict",
        "cancelled",
        "canceled",
        "sibling chunk",
        "dirty rows",
        "dirty ratio",
        "numeric_overflow",
        "syntax",
        "access denied",
        "permission denied",
        "authentication failed",
        "doesn't exist",
        "does not exist",
        "unknown column",
        "unknown table",
        "duplicate entry",
        "constraint",
        "not null violation",
        "unsupported",
    ] {
        if msg.contains(fatal) {
            return false;
        }
    }
    for transient in [
        "timed out",
        "timeout",
        "connection reset",
        "connection refused",
        "connection closed",
        "broken pipe",
        "unexpected eof",
        "deadlock",
        "lock wait",
        "try again",
        "temporarily unavailable",
        "502",
        "503",
        "504",
        "too many connections",
        "gone away",
        "lost connection",
        "transport error",
        "network",
        "i/o error",
        "io error",
        "reset by peer",
        "connection aborted",
        "hyper::error",
    ] {
        if msg.contains(transient) {
            return true;
        }
    }
    false
}

/// Determines whether writing to `target_schema` under `write_mode` on `target_engine`
/// is idempotent (safe for duplicate batch replay without duplicating rows).
pub(crate) fn is_target_write_idempotent(
    write_mode: rustcdc_protocol::WriteMode,
    target_engine: EngineType,
    target_schema: &TableSchema,
) -> bool {
    matches!(
        write_mode,
        rustcdc_protocol::WriteMode::Upsert | rustcdc_protocol::WriteMode::Replace
    ) && !target_schema.primary_keys.is_empty()
        && (target_engine != EngineType::Doris || target_schema.is_doris_unique())
}

/// Determines whether retrying a failed split is safe without introducing duplicate rows.
/// Always safe if no batches were committed yet; once batches have been written, retry is
/// ONLY safe when the target write mode and target schema are truly idempotent (ENG-13).
pub(crate) fn can_retry_split(
    batches_written_in_attempt: u64,
    write_mode: rustcdc_protocol::WriteMode,
    target_is_idempotent: bool,
) -> bool {
    batches_written_in_attempt == 0
        || (target_is_idempotent
            && matches!(
                write_mode,
                rustcdc_protocol::WriteMode::Upsert | rustcdc_protocol::WriteMode::Replace
            ))
}

/// Deterministic Doris Stream Load label per `(task_id, run_id, split_idx, attempt, batch_idx)`.
/// Initial attempt uses `xsync_off_{task}_{run}_s{split}_b{batch}`; retries include `_a{attempt}`
/// so live-DB row shifts across a split retry never silently lose rows to `Label Already Exists`
/// on idempotent Unique tables.
pub(crate) fn deterministic_offline_doris_label_attempt(
    task_id: i64,
    run_id: i64,
    split_idx: usize,
    attempt: u32,
    batch_idx: u64,
) -> String {
    if attempt == 0 {
        format!("xsync_off_{}_{}_s{}_b{}", task_id, run_id, split_idx, batch_idx)
    } else {
        format!(
            "xsync_off_{}_{}_s{}_a{}_b{}",
            task_id, run_id, split_idx, attempt, batch_idx
        )
    }
}

#[cfg(test)]
pub(crate) fn deterministic_offline_doris_label(
    task_id: i64,
    run_id: i64,
    split_idx: usize,
    batch_idx: u64,
) -> String {
    deterministic_offline_doris_label_attempt(task_id, run_id, split_idx, 0, batch_idx)
}

/// Guard that aborts a spawned child task on drop unless disarmed via `into_inner()` before normal
/// awaiting, preventing detached orphan writers when parent `JoinSet::abort_all()` fires (ENG-19).
pub(crate) struct AbortOnDropGuard<T>(Option<tokio::task::JoinHandle<T>>);

impl<T> AbortOnDropGuard<T> {
    pub(crate) fn new(handle: tokio::task::JoinHandle<T>) -> Self {
        Self(Some(handle))
    }

    pub(crate) fn into_inner(mut self) -> tokio::task::JoinHandle<T> {
        self.0
            .take()
            .expect("AbortOnDropGuard handle already taken")
    }
}

impl<T> Drop for AbortOnDropGuard<T> {
    fn drop(&mut self) {
        if let Some(h) = self.0.take() {
            h.abort();
        }
    }
}

/// Computes source columns to project for an offline read, falling back to all source columns
/// whenever `field_mappings` is empty, `row_filter` is configured, OR any mapping uses `template:`
/// (in `constant_expr` or `transform`) so template placeholders `${col}` are always populated (ENG-20).
/// Also extracts top-level root column names for nested JSON/document paths on non-ES sources.
pub(crate) fn resolve_offline_read_columns(
    src_schema: &TableSchema,
    field_mappings: &[rustcdc_protocol::FieldMappingItem],
    has_row_filter: bool,
    source_engine: EngineType,
) -> Vec<String> {
    let has_template = field_mappings.iter().any(|m| {
        m.constant_expr
            .as_deref()
            .map(str::trim)
            .is_some_and(|e| e.starts_with("template:"))
            || m.transform.as_deref().is_some_and(|tf| {
                tf.trim_start().starts_with("template:") || tf.contains("template:")
            })
    });
    if field_mappings.is_empty() || has_row_filter || has_template {
        return src_schema.columns.iter().map(|c| c.name.clone()).collect();
    }
    let mut set = Vec::new();
    for m in field_mappings {
        if let Some(sc) = m
            .source_column
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            if sc.starts_with('$') {
                if let Ok(jp) = rustcdc_protocol::JsonPath::parse(sc) {
                    if jp.is_root() {
                        return src_schema.columns.iter().map(|c| c.name.clone()).collect();
                    }
                    if let Some(root_col) = jp.root_column() {
                        if !set
                            .iter()
                            .any(|x: &String| x.eq_ignore_ascii_case(root_col))
                        {
                            set.push(root_col.to_string());
                        }
                    }
                    continue;
                }
            }
            let is_nested_path = sc.contains('.') || sc.contains('[') || sc.starts_with('$');
            let col_to_read = if is_nested_path && source_engine != EngineType::Elasticsearch {
                rustcdc_protocol::extract_root_column_name(sc)
            } else {
                sc.strip_prefix("$.")
                    .or_else(|| sc.strip_prefix('$'))
                    .unwrap_or(sc)
            };
            if !col_to_read.is_empty()
                && !set
                    .iter()
                    .any(|x: &String| x.eq_ignore_ascii_case(col_to_read))
            {
                set.push(col_to_read.to_string());
            }
        }
    }
    if set.is_empty() {
        src_schema.columns.iter().map(|c| c.name.clone()).collect()
    } else {
        set
    }
}

/// Decision for post-offline reconciliation (ENG-24).
#[derive(Debug, Clone)]
#[allow(clippy::large_enum_variant)]
pub(crate) enum PostOfflineReconcilePlan {
    Skip(&'static str),
    Run(ReconcileTablePair),
}

pub(crate) fn build_post_offline_reconcile_plan(
    config: &OfflineTaskConfig,
    rendered_where: Option<&str>,
    biz_date: &str,
    scheduled_for: Option<&str>,
    timezone: &str,
    target_primary_keys: &[String],
) -> PostOfflineReconcilePlan {
    if config
        .source
        .custom_sql
        .as_deref()
        .map(str::trim)
        .is_some_and(|s| !s.is_empty())
    {
        return PostOfflineReconcilePlan::Skip(
            "源端使用了自定义查询 SQL (custom_sql)，跳过离线后置单表对账",
        );
    }
    let is_sharded = match expand_db_table_patterns(&config.source.database, &config.source.table) {
        Ok(pairs) => {
            pairs.len() > 1
                || pairs.first().is_some_and(|(d, t)| {
                    d != &config.source.database || t != &config.source.table
                })
        }
        Err(_) => {
            config.source.database.contains(',')
                || config.source.table.contains(',')
                || config.source.database.contains('[')
                || config.source.table.contains('[')
        }
    };
    if is_sharded {
        return PostOfflineReconcilePlan::Skip(
            "源端使用了分库分表通配模式，跳过离线后置单表对账",
        );
    }

    let rendered_row_filter = config
        .source
        .row_filter
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|rf| {
            render_schedule_macros_at_tz(
                rf,
                biz_date,
                scheduled_for,
                &config.schedule_params,
                timezone,
            )
        })
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());

    let combined_where = match (
        rendered_where.map(str::trim).filter(|s| !s.is_empty()),
        rendered_row_filter.as_deref(),
    ) {
        (Some(w), Some(rf)) => Some(format!("({}) AND ({})", w, rf)),
        (Some(w), None) => Some(w.to_string()),
        (None, Some(rf)) => Some(rf.to_string()),
        (None, None) => None,
    };

    // Only apply source WHERE clause to target if table was not truncated and mappings did not rename columns
    // (constant_expr columns with empty/None source_column do not rename existing source columns).
    let mappings_preserve_names = config.field_mappings.is_empty()
        || config.field_mappings.iter().all(|m| {
            !m.source_column
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .is_some_and(|sc| !sc.eq_ignore_ascii_case(&m.target_column))
        });

    let combine_where = |a: Option<&str>, b: Option<&str>| -> Option<String> {
        let pa = a.map(str::trim).filter(|s| !s.is_empty());
        let pb = b.map(str::trim).filter(|s| !s.is_empty());
        match (pa, pb) {
            (Some(x), Some(y)) => Some(format!("({}) AND ({})", x, y)),
            (Some(x), None) => Some(x.to_string()),
            (None, Some(y)) => Some(y.to_string()),
            (None, None) => None,
        }
    };
    let rendered_rec_src_filter = config
        .reconcile
        .source_filter
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|f| {
            render_schedule_macros_at_tz(
                f,
                biz_date,
                scheduled_for,
                &config.schedule_params,
                timezone,
            )
        });
    let rendered_rec_tgt_filter = config
        .reconcile
        .target_filter
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|f| {
            render_schedule_macros_at_tz(
                f,
                biz_date,
                scheduled_for,
                &config.schedule_params,
                timezone,
            )
        });
    let base_target_where = if config.target.truncate_before_write || !mappings_preserve_names {
        None
    } else {
        combined_where.as_deref()
    };

    PostOfflineReconcilePlan::Run(ReconcileTablePair {
        source_db: config.source.database.clone(),
        source_table: config.source.table.clone(),
        target_db: config.target.database.clone(),
        target_table: config.target.table.clone(),
        where_clause: combine_where(
            combined_where.as_deref(),
            rendered_rec_src_filter.as_deref(),
        ),
        target_where_clause: combine_where(
            base_target_where,
            rendered_rec_tgt_filter.as_deref(),
        ),
        primary_keys: target_primary_keys.to_vec(),
        mode_override: None,
        excluded_columns: Vec::new(),
        field_mappings: config.field_mappings.clone(),
        unisolated_fanin: false,
    })
}

#[derive(Clone)]
pub(super) enum TargetSinkClient {
    Doris(DorisStreamLoader),
    Mysql(MysqlClient),
}

impl TargetSinkClient {
    pub(super) fn connect(
        ds: &DataSourceSpec,
        adv: &EffectiveAdvancedParams,
        timezone: &str,
    ) -> Result<Self> {
        match ds.engine_type {
            EngineType::Doris => Ok(Self::Doris(DorisStreamLoader::new(ds.clone(), adv)?)),
            EngineType::Mysql => Ok(Self::Mysql(MysqlClient::connect(ds, adv, timezone)?)),
            other => Err(anyhow!(
                "TargetSinkClient fast path only supports MySQL/Doris, got {:?}",
                other
            )),
        }
    }
}

#[derive(Clone)]
pub(crate) struct SharedCounters {
    pub(crate) rows_read: Arc<AtomicU64>,
    pub(crate) rows_written: Arc<AtomicU64>,
    pub(crate) rows_filtered: Arc<AtomicU64>,
    pub(crate) bytes_written: Arc<AtomicU64>,
    pub(crate) dirty_rows: Arc<AtomicU64>,
    pub(crate) total_rows: Arc<AtomicU64>,
    pub(crate) total_bytes: Arc<AtomicU64>,
    pub(crate) read_ms: Arc<AtomicU64>,
    pub(crate) transform_ms: Arc<AtomicU64>,
    pub(crate) write_ms: Arc<AtomicU64>,
    pub(crate) wait_reader_ms: Arc<AtomicU64>,
    pub(crate) wait_writer_ms: Arc<AtomicU64>,
    pub(crate) split_retries: Arc<AtomicU64>,
    last_logged_rows: Arc<AtomicU64>,
    throughput: Arc<std::sync::Mutex<ThroughputWindow>>,
    started_at: std::time::Instant,
}

impl SharedCounters {
    pub(crate) fn new() -> Self {
        Self {
            rows_read: Arc::new(AtomicU64::new(0)),
            rows_written: Arc::new(AtomicU64::new(0)),
            rows_filtered: Arc::new(AtomicU64::new(0)),
            bytes_written: Arc::new(AtomicU64::new(0)),
            dirty_rows: Arc::new(AtomicU64::new(0)),
            total_rows: Arc::new(AtomicU64::new(0)),
            total_bytes: Arc::new(AtomicU64::new(0)),
            read_ms: Arc::new(AtomicU64::new(0)),
            transform_ms: Arc::new(AtomicU64::new(0)),
            write_ms: Arc::new(AtomicU64::new(0)),
            wait_reader_ms: Arc::new(AtomicU64::new(0)),
            wait_writer_ms: Arc::new(AtomicU64::new(0)),
            split_retries: Arc::new(AtomicU64::new(0)),
            last_logged_rows: Arc::new(AtomicU64::new(0)),
            throughput: Arc::new(std::sync::Mutex::new(ThroughputWindow::new(60))),
            started_at: std::time::Instant::now(),
        }
    }

    /// Commits a successful split attempt's local counters into the shared run counters so
    /// retried/aborted attempts never double-count `rows_read`, `rows_written`, or `dirty_rows`.
    pub(crate) fn commit_attempt(&self, local: &SharedCounters, task_id: i64, target_table: &str) {
        self.rows_read
            .fetch_add(local.rows_read.load(Ordering::Relaxed), Ordering::Relaxed);
        self.rows_written
            .fetch_add(local.rows_written.load(Ordering::Relaxed), Ordering::Relaxed);
        self.rows_filtered
            .fetch_add(local.rows_filtered.load(Ordering::Relaxed), Ordering::Relaxed);
        self.bytes_written
            .fetch_add(local.bytes_written.load(Ordering::Relaxed), Ordering::Relaxed);
        self.dirty_rows
            .fetch_add(local.dirty_rows.load(Ordering::Relaxed), Ordering::Relaxed);
        self.read_ms
            .fetch_add(local.read_ms.load(Ordering::Relaxed), Ordering::Relaxed);
        self.transform_ms
            .fetch_add(local.transform_ms.load(Ordering::Relaxed), Ordering::Relaxed);
        self.write_ms
            .fetch_add(local.write_ms.load(Ordering::Relaxed), Ordering::Relaxed);
        self.wait_reader_ms
            .fetch_add(local.wait_reader_ms.load(Ordering::Relaxed), Ordering::Relaxed);
        self.wait_writer_ms
            .fetch_add(local.wait_writer_ms.load(Ordering::Relaxed), Ordering::Relaxed);
        self.maybe_log_progress(task_id, target_table);
    }

    pub(super) fn build_telemetry(&self, finished: bool) -> RuntimeTelemetry {
        let now_ms = Utc::now().timestamp_millis();
        let rows_read = self.rows_read.load(Ordering::Relaxed);
        let rows_written = self.rows_written.load(Ordering::Relaxed);
        let bytes_written = self.bytes_written.load(Ordering::Relaxed);
        let total_rows = self.total_rows.load(Ordering::Relaxed);
        let total_bytes = self.total_bytes.load(Ordering::Relaxed);
        let elapsed = self.started_at.elapsed().as_secs_f64();

        let mono_ms = self.started_at.elapsed().as_millis() as i64;
        let (rps, bps) = if let Ok(mut tw) = self.throughput.lock() {
            tw.record(mono_ms, rows_written, bytes_written, bytes_written);
            let r = tw.rates();
            let eff_rps = if r.rows_per_sec >= 1.0 {
                r.rows_per_sec
            } else if elapsed >= 1.0 {
                rows_written as f64 / elapsed
            } else {
                0.0
            };
            let eff_bps = if r.bytes_per_sec >= 1.0 {
                r.bytes_per_sec
            } else if elapsed >= 1.0 {
                bytes_written as f64 / elapsed
            } else {
                0.0
            };
            (eff_rps, eff_bps)
        } else {
            (0.0, 0.0)
        };

        let eta_secs = if finished {
            Some(0)
        } else {
            // Use `rows_written` consistently with `rps` (computed from `rows_written`) so
            // read-ahead never prematurely reports ETA=0 while writes are still in flight.
            let _ = rows_read;
            compute_offline_eta(total_rows, rows_written, rps, elapsed)
        };

        RuntimeTelemetry {
            rows_per_sec: (rps * 10.0).round() / 10.0,
            bytes_per_sec: (bps * 10.0).round() / 10.0,
            reported_at_ms: now_ms,
            offline_total_rows: if total_rows > 0 { Some(total_rows) } else { None },
            offline_total_bytes: if total_bytes > 0 { Some(total_bytes) } else { None },
            offline_eta_secs: eta_secs,
            rows_filtered: self.rows_filtered.load(Ordering::Relaxed),
            read_ms: self.read_ms.load(Ordering::Relaxed),
            transform_ms: self.transform_ms.load(Ordering::Relaxed),
            write_ms: self.write_ms.load(Ordering::Relaxed),
            wait_reader_ms: self.wait_reader_ms.load(Ordering::Relaxed),
            wait_writer_ms: self.wait_writer_ms.load(Ordering::Relaxed),
            split_retries: self.split_retries.load(Ordering::Relaxed),
            ..Default::default()
        }
    }

    pub(super) fn maybe_log_progress(&self, task_id: i64, table: &str) {
        let written = self.rows_written.load(Ordering::Relaxed);
        let prev = self.last_logged_rows.load(Ordering::Relaxed);
        if written >= prev + 250_000
            && self
                .last_logged_rows
                .compare_exchange(prev, written, Ordering::Relaxed, Ordering::Relaxed)
                .is_ok()
        {
            let secs = self.started_at.elapsed().as_secs_f64().max(0.001);
            let mb = self.bytes_written.load(Ordering::Relaxed) as f64 / (1024.0 * 1024.0);
            info!(
                "Offline progress task={} table={} written={} ({:.0} rows/s, {:.2} MB/s, elapsed={:.1}s, dirty={})",
                task_id,
                table,
                written,
                written as f64 / secs,
                mb / secs,
                secs,
                self.dirty_rows.load(Ordering::Relaxed)
            );
        }
    }

    pub(super) fn snapshot(&self) -> OfflineRunSummary {
        OfflineRunSummary {
            rows_read: self.rows_read.load(Ordering::Relaxed),
            rows_written: self.rows_written.load(Ordering::Relaxed),
            rows_filtered: self.rows_filtered.load(Ordering::Relaxed),
            bytes_written: self.bytes_written.load(Ordering::Relaxed),
            dirty_rows: self.dirty_rows.load(Ordering::Relaxed),
            read_ms: self.read_ms.load(Ordering::Relaxed),
            transform_ms: self.transform_ms.load(Ordering::Relaxed),
            write_ms: self.write_ms.load(Ordering::Relaxed),
            wait_reader_ms: self.wait_reader_ms.load(Ordering::Relaxed),
            wait_writer_ms: self.wait_writer_ms.load(Ordering::Relaxed),
            split_retries: self.split_retries.load(Ordering::Relaxed),
        }
    }
}

pub(crate) fn check_dirty_threshold(
    dirty_rows: u64,
    read_rows: u64,
    threshold: f64,
    unit: DirtyThresholdUnit,
) -> Result<()> {
    match unit {
        DirtyThresholdUnit::Rows => {
            if (dirty_rows as f64) > threshold {
                return Err(anyhow!(
                    "Dirty rows {} exceeded configured threshold {} rows",
                    dirty_rows,
                    threshold
                ));
            }
        }
        DirtyThresholdUnit::Percent => {
            if read_rows > 0 {
                let pct = (dirty_rows as f64) * 100.0 / (read_rows as f64);
                if pct > threshold {
                    return Err(anyhow!(
                        "Dirty ratio {:.2}% ({}/{}) exceeded threshold {:.2}%",
                        pct,
                        dirty_rows,
                        read_rows,
                        threshold
                    ));
                }
            }
        }
    }
    Ok(())
}

/// Runs a complete offline sync task for any directional pair (MySQL/Doris -> MySQL/Doris)
/// with pre/post SQL, auto table creation, sharded concurrency, rate limiting, dirty-row bounds,
/// and post-run data reconciliation.
#[allow(clippy::too_many_arguments)]
pub async fn run_offline_task(
    task_id: i64,
    run_id: i64,
    fencing_token: i64,
    biz_date: &str,
    source_ds: &DataSourceSpec,
    target_ds: &DataSourceSpec,
    config: &OfflineTaskConfig,
    control_plane: Option<&ControlPlaneClient>,
    stop_rx: watch::Receiver<bool>,
) -> Result<OfflineRunSummary> {
    run_offline_task_at(
        task_id,
        run_id,
        fencing_token,
        biz_date,
        None,
        source_ds,
        target_ds,
        config,
        control_plane,
        stop_rx,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn run_offline_task_at(
    task_id: i64,
    run_id: i64,
    fencing_token: i64,
    biz_date: &str,
    scheduled_for: Option<&str>,
    source_ds: &DataSourceSpec,
    target_ds: &DataSourceSpec,
    config: &OfflineTaskConfig,
    control_plane: Option<&ControlPlaneClient>,
    stop_rx: watch::Receiver<bool>,
) -> Result<OfflineRunSummary> {
    run_offline_task_with_wal(
        task_id,
        run_id,
        fencing_token,
        biz_date,
        scheduled_for,
        None,
        source_ds,
        target_ds,
        config,
        control_plane,
        stop_rx,
    )
    .await
}

/// Checks whether the manager stopped this offline run via a planned `"drain"` marker (rolling
/// deploy / service restart) vs an explicit user `"stop"` marker.
pub(super) fn offline_stop_exit_status(
    wal_dir: Option<&str>,
    task_id: i64,
    run_id: i64,
) -> (&'static str, &'static str) {
    let is_drain = wal_dir
        .map(|dir| {
            let run_marker = std::path::PathBuf::from(dir)
                .join(format!("task_{}_run_{}.stop", task_id, run_id));
            let task_marker = std::path::PathBuf::from(dir).join(format!("task_{}.stop", task_id));
            std::fs::read_to_string(&run_marker)
                .or_else(|_| std::fs::read_to_string(&task_marker))
                .map(|s| s.trim().eq_ignore_ascii_case("drain"))
                .unwrap_or(false)
        })
        .unwrap_or(false);
    if is_drain {
        (
            "recovering",
            "节点服务重启排水中断，等待自动重新调度执行",
        )
    } else {
        ("stopped", "离线同步任务收到停止指令并中止")
    }
}

#[allow(clippy::too_many_arguments)]
pub async fn run_offline_task_with_wal(
    task_id: i64,
    run_id: i64,
    fencing_token: i64,
    biz_date: &str,
    scheduled_for: Option<&str>,
    wal_dir: Option<&str>,
    source_ds: &DataSourceSpec,
    target_ds: &DataSourceSpec,
    config: &OfflineTaskConfig,
    control_plane: Option<&ControlPlaneClient>,
    stop_rx: watch::Receiver<bool>,
) -> Result<OfflineRunSummary> {
    let timezone = config
        .source
        .advanced_params
        .get("timezone")
        .or_else(|| config.target.advanced_params.get("timezone"))
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "Asia/Shanghai".to_string());

    // Render schedule macros (`${yyyyMMdd}`, `${HH}`, `${HHmmss}`, `${bizdate}`, custom schedule_params)
    // anchored to `scheduled_for` (respecting explicit `biz_date` override) in the configured timezone.
    let mut rendered_config = config.clone();
    rendered_config.source.database = render_schedule_macros_at_tz(
        &config.source.database,
        biz_date,
        scheduled_for,
        &config.schedule_params,
        &timezone,
    );
    rendered_config.source.table = render_schedule_macros_at_tz(
        &config.source.table,
        biz_date,
        scheduled_for,
        &config.schedule_params,
        &timezone,
    );
    rendered_config.target.database = render_schedule_macros_at_tz(
        &config.target.database,
        biz_date,
        scheduled_for,
        &config.schedule_params,
        &timezone,
    );
    rendered_config.target.table = render_schedule_macros_at_tz(
        &config.target.table,
        biz_date,
        scheduled_for,
        &config.schedule_params,
        &timezone,
    );
    for v in rendered_config.source.advanced_params.values_mut() {
        *v = render_schedule_macros_at_tz(v, biz_date, scheduled_for, &config.schedule_params, &timezone);
    }
    for v in rendered_config.target.advanced_params.values_mut() {
        *v = render_schedule_macros_at_tz(v, biz_date, scheduled_for, &config.schedule_params, &timezone);
    }
    if let Some(ref rf) = rendered_config.source.row_filter {
        let rendered_rf = render_schedule_macros_at_tz(
            rf,
            biz_date,
            scheduled_for,
            &config.schedule_params,
            &timezone,
        );
        rendered_config.source.row_filter = if rendered_rf.trim().is_empty() {
            None
        } else {
            Some(rendered_rf)
        };
    }
    let config = &rendered_config;

    // Validate optional offline RowFilterExpr fail-fast BEFORE touching target tables
    if let Some(rf) = config.source.row_filter.as_deref().filter(|s| !s.trim().is_empty()) {
        RowFilterExpr::parse(rf).map_err(|e| {
            anyhow!(
                "FATAL_POLICY_ERROR: 离线行过滤条件 row_filter 语法错误 ({}): {}",
                rf,
                e
            )
        })?;
    }

    let adv_src = EffectiveAdvancedParams::from_maps(&[&config.source.advanced_params]);
    let mut adv_tgt = EffectiveAdvancedParams::from_maps(&[&config.target.advanced_params]);
    // Automatically set Doris Stream Load max_filter_ratio=1.0 when dirty_threshold > 0
    // (unless explicitly overridden) so localized dirty rows in a single small batch never
    // prematurely abort a job-level percent threshold; the engine enforces exact job-level bounds.
    if config.channel.dirty_threshold > 0.0
        && !adv_tgt.doris_stream_load_props.contains_key("max_filter_ratio")
    {
        adv_tgt
            .doris_stream_load_props
            .insert("max_filter_ratio".to_string(), "1.000000".to_string());
    }
    let adv_all = EffectiveAdvancedParams::from_maps(&[
        &config.source.advanced_params,
        &config.target.advanced_params,
    ]);

    let rendered_where = config
        .source
        .where_clause
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|w| render_schedule_macros_at_tz(w, biz_date, scheduled_for, &config.schedule_params, &timezone))
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    let rendered_pre_sql = config
        .target
        .pre_sql
        .as_deref()
        .map(|s| render_schedule_macros_at_tz(s, biz_date, scheduled_for, &config.schedule_params, &timezone));
    let rendered_post_sql = config
        .target
        .post_sql
        .as_deref()
        .map(|s| render_schedule_macros_at_tz(s, biz_date, scheduled_for, &config.schedule_params, &timezone));

    // P0-5: Pre-flight AST syntax validation for pre_sql and post_sql BEFORE syncing any rows
    if target_ds.engine_type.is_relational_sql() {
        if let Some(pre) = rendered_pre_sql.as_deref().filter(|s| !s.trim().is_empty()) {
            validate_hook_sql_ast(pre, target_ds.engine_type, "pre_sql")
                .map_err(|e| anyhow!("FATAL_POLICY_ERROR: {}", e))?;
        }
        if let Some(post) = rendered_post_sql.as_deref().filter(|s| !s.trim().is_empty()) {
            validate_hook_sql_ast(post, target_ds.engine_type, "post_sql")
                .map_err(|e| anyhow!("FATAL_POLICY_ERROR: {}", e))?;
        }
    }

    info!(
        "Starting offline sync task={} run={} biz_date={} {:?}({}.{}) -> {:?}({}.{})",
        task_id,
        run_id,
        biz_date,
        source_ds.engine_type,
        config.source.database,
        config.source.table,
        target_ds.engine_type,
        config.target.database,
        config.target.table
    );

    if let Some(cp) = control_plane {
        if let Err(e) = cp
            .report_status(&TaskStatusReport {
                task_id,
                run_id,
                fencing_token,
                worker_pid: Some(std::process::id()),
                status: "running".to_string(),
                rows_read: 0,
                rows_written: 0,
                bytes_written: 0,
                dirty_rows: 0,
                business_lag_ms: 0,
                transport_lag_ms: 0,
                backpressure_pct: 0.0,
                rss_mb: 0.0,
                error_summary: None,
                table_statuses: vec![],
                telemetry: None,
            })
            .await
        {
            if matches!(e, ControlPlaneError::FencingRejected(_)) {
                return Err(anyhow!("FENCING_CONFLICT: {}", e));
            }
            warn!("Initial offline status report failed (non-fatal): {}", e);
        }
        cp.report_log_line(
            task_id,
            run_id,
            fencing_token,
            "INFO",
            format!(
                "开始离线同步: {:?}({}.{}) -> {:?}({}.{}), biz_date={}",
                source_ds.engine_type,
                config.source.database,
                config.source.table,
                target_ds.engine_type,
                config.target.database,
                config.target.table,
                biz_date
            ),
        )
        .await;
    }

    let counters = SharedCounters::new();
    let fencing_triggered = Arc::new(AtomicBool::new(false));
    // Unified stop channel combining external stop signal AND control-plane Fencing/lease loss (CORE-P0-08).
    let (eff_stop_tx, eff_stop_rx) = watch::channel(*stop_rx.borrow());
    let stop_bridge = {
        let mut ext_rx = stop_rx.clone();
        let tx = eff_stop_tx.clone();
        tokio::spawn(async move {
            loop {
                if *ext_rx.borrow() {
                    let _ = tx.send(true);
                    break;
                }
                if ext_rx.changed().await.is_err() {
                    break;
                }
            }
        })
    };

    // Periodic 5s progress reporter & lease-renewing heartbeat for offline jobs.
    // On 409 FencingRejected or local lease expiry, immediately trips `fencing_triggered` + `eff_stop_tx`
    // so all concurrent chunk workers abort before stale writes or atomic_swap can execute.
    let progress_reporter = control_plane.cloned().map(|cp_r| {
        let counters_r = counters.clone();
        let stop_r = eff_stop_rx.clone();
        let stop_tx_r = eff_stop_tx.clone();
        let fencing_r = fencing_triggered.clone();
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(std::time::Duration::from_secs(5));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            ticker.tick().await;
            loop {
                ticker.tick().await;
                if *stop_r.borrow() {
                    break;
                }
                let snap = counters_r.snapshot();
                let telem = counters_r.build_telemetry(false);
                match cp_r
                    .report_status(&TaskStatusReport {
                        task_id,
                        run_id,
                        fencing_token,
                        worker_pid: Some(std::process::id()),
                        status: "running".to_string(),
                        rows_read: snap.rows_read,
                        rows_written: snap.rows_written,
                        bytes_written: snap.bytes_written,
                        dirty_rows: snap.dirty_rows,
                        business_lag_ms: 0,
                        transport_lag_ms: 0,
                        backpressure_pct: 0.0,
                        rss_mb: 0.0,
                        error_summary: None,
                        table_statuses: vec![],
                        telemetry: Some(telem),
                    })
                    .await
                {
                    Ok(()) => {}
                    Err(ControlPlaneError::FencingRejected(msg)) => {
                        error!(
                            "Offline run task={} run={} rejected by control-plane fencing: {}; aborting all chunks",
                            task_id, run_id, msg
                        );
                        fencing_r.store(true, Ordering::Release);
                        let _ = stop_tx_r.send(true);
                        break;
                    }
                    Err(e) => {
                        warn!(
                            "Offline status heartbeat failed task={} run={}: {}",
                            task_id, run_id, e
                        );
                        if cp_r.is_lease_expired() {
                            error!(
                                "Offline run task={} run={} local lease expired; self-fencing all chunks",
                                task_id, run_id
                            );
                            fencing_r.store(true, Ordering::Release);
                            let _ = stop_tx_r.send(true);
                            break;
                        }
                    }
                }
            }
        })
    });

    let exec_res = execute_offline_pipeline(
        task_id,
        run_id,
        fencing_token,
        biz_date,
        scheduled_for,
        source_ds,
        target_ds,
        config,
        &adv_src,
        &adv_tgt,
        &adv_all,
        rendered_where.as_deref(),
        rendered_pre_sql.as_deref(),
        rendered_post_sql.as_deref(),
        &counters,
        control_plane,
        &fencing_triggered,
        eff_stop_rx,
        &timezone,
    )
    .await;
    stop_bridge.abort();
    if let Some(h) = progress_reporter {
        h.abort();
    }

    let summary = counters.snapshot();
    let target_schema = match exec_res {
        Ok(schema) => schema,
        Err(err) => {
            let msg = format!("{:#}", err);
            let external_stop =
                !fencing_triggered.load(Ordering::Acquire) && *stop_rx.borrow() && !msg.contains("FENCING_CONFLICT");
            if external_stop {
                let (exit_status, exit_msg) = offline_stop_exit_status(wal_dir, task_id, run_id);
                info!(
                    "Offline run task={} run={} stopped cleanly via external signal (status={}): {}",
                    task_id, run_id, exit_status, exit_msg
                );
                if let Some(cp) = control_plane {
                    cp.report_log_line(
                        task_id,
                        run_id,
                        fencing_token,
                        "INFO",
                        exit_msg.to_string(),
                    )
                    .await;
                    let _ = cp
                        .report_status(&TaskStatusReport {
                            task_id,
                            run_id,
                            fencing_token,
                            worker_pid: Some(std::process::id()),
                            status: exit_status.to_string(),
                            rows_read: summary.rows_read,
                            rows_written: summary.rows_written,
                            bytes_written: summary.bytes_written,
                            dirty_rows: summary.dirty_rows,
                            business_lag_ms: 0,
                            transport_lag_ms: 0,
                            backpressure_pct: 0.0,
                            rss_mb: 0.0,
                            error_summary: Some(exit_msg.to_string()),
                            table_statuses: vec![],
                            telemetry: Some(counters.build_telemetry(false)),
                        })
                        .await;
                }
                return Ok(summary);
            }
            error!("Offline run task={} run={} failed: {}", task_id, run_id, msg);
            if !msg.contains("FENCING_CONFLICT") {
                if let Some(cp) = control_plane {
                    cp.report_log_line(
                        task_id,
                        run_id,
                        fencing_token,
                        "ERROR",
                        format!("离线同步失败: {}", msg),
                    )
                    .await;
                    let _ = cp
                        .report_status(&TaskStatusReport {
                            task_id,
                            run_id,
                            fencing_token,
                            worker_pid: Some(std::process::id()),
                            status: "failed".to_string(),
                            rows_read: summary.rows_read,
                            rows_written: summary.rows_written,
                            bytes_written: summary.bytes_written,
                            dirty_rows: summary.dirty_rows,
                            business_lag_ms: 0,
                            transport_lag_ms: 0,
                            backpressure_pct: 0.0,
                            rss_mb: 0.0,
                            error_summary: Some(msg),
                            table_statuses: vec![],
                            telemetry: Some(counters.build_telemetry(false)),
                        })
                        .await;
                }
            }
            return Err(err);
        }
    };

    // 7. Report success to control plane
    if let Some(cp) = control_plane {
        cp.report_log_line(
            task_id,
            run_id,
            fencing_token,
            "INFO",
            format!(
                "离线同步成功: read={}, written={}, filtered={}, dirty={}, retries={}, timing(read={}ms, transform={}ms, write={}ms, wait_r={}ms, wait_w={}ms)",
                summary.rows_read,
                summary.rows_written,
                summary.rows_filtered,
                summary.dirty_rows,
                summary.split_retries,
                summary.read_ms,
                summary.transform_ms,
                summary.write_ms,
                summary.wait_reader_ms,
                summary.wait_writer_ms,
            ),
        )
        .await;
        if let Err(e) = cp
            .report_status(&TaskStatusReport {
                task_id,
                run_id,
                fencing_token,
                worker_pid: Some(std::process::id()),
                status: "success".to_string(),
                rows_read: summary.rows_read,
                rows_written: summary.rows_written,
                bytes_written: summary.bytes_written,
                dirty_rows: summary.dirty_rows,
                business_lag_ms: 0,
                transport_lag_ms: 0,
                backpressure_pct: 0.0,
                rss_mb: 0.0,
                error_summary: None,
                table_statuses: vec![rustcdc_protocol::TableStatusReportItem {
                    source_db: config.source.database.clone(),
                    source_table: config.source.table.clone(),
                    target_db: config.target.database.clone(),
                    target_table: config.target.table.clone(),
                    stage: "done".to_string(),
                    snapshot_total_rows: summary.rows_read,
                    snapshot_done_rows: summary.rows_written,
                    snapshot_total_bytes: summary.bytes_written,
                    snapshot_done_bytes: summary.bytes_written,
                    snapshot_eta_secs: Some(0),
                    inc_rows: 0,
                    last_event_at: Some(chrono::Utc::now()),
                    last_error: None,
                }],
                telemetry: Some(counters.build_telemetry(true)),
            })
            .await
        {
            if matches!(e, ControlPlaneError::FencingRejected(_)) {
                return Err(anyhow!("FENCING_CONFLICT: {}", e));
            }
            warn!("Final offline success status report failed: {}", e);
        }
    }

    // 8. Post-success reconciliation (WeData behavior: runs only on success, never fails sync status)
    if config.reconcile.enabled {
        match build_post_offline_reconcile_plan(
            config,
            rendered_where.as_deref(),
            biz_date,
            scheduled_for,
            &timezone,
            &target_schema.primary_keys,
        ) {
            PostOfflineReconcilePlan::Skip(reason) => {
                info!("Post-offline reconciliation skipped task={} run={}: {}", task_id, run_id, reason);
                if let Some(cp) = control_plane {
                    cp.report_log_line(task_id, run_id, fencing_token, "INFO", reason)
                        .await;
                }
            }
            PostOfflineReconcilePlan::Run(pair) => {
                match run_reconciliation_full_with_tz(
                    None,
                    task_id,
                    Some(run_id),
                    "post_offline_run",
                    config.reconcile.mode,
                    2,
                    0,
                    source_ds,
                    target_ds,
                    &[pair],
                    &adv_all,
                    &timezone,
                )
                .await
                {
                    Ok(rep) => {
                        if let Some(cp) = control_plane {
                            cp.report_log_line(
                                task_id,
                                run_id,
                                fencing_token,
                                if rep.diff_tables > 0 { "WARN" } else { "INFO" },
                                format!(
                                    "离线对账完成: status={}, matched={}/{}",
                                    rep.status, rep.matched_tables, rep.total_tables
                                ),
                            )
                            .await;
                            let _ = cp.report_reconcile(&rep).await;
                        }
                    }
                    Err(e) => {
                        warn!("Post-offline reconciliation failed (non-fatal): {}", e);
                        if let Some(cp) = control_plane {
                            cp.report_log_line(
                                task_id,
                                run_id,
                                fencing_token,
                                "WARN",
                                format!("离线后置对账异常(不影响任务成功状态): {}", e),
                            )
                            .await;
                        }
                    }
                }
            }
        }
    }

    info!(
        "Offline sync succeeded task={} run={} read={} written={} dirty={}",
        task_id, run_id, summary.rows_read, summary.rows_written, summary.dirty_rows
    );
    Ok(summary)
}
