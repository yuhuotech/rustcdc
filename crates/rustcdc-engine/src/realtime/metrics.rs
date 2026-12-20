use super::*;


pub(super) struct TableSessionStart {
    pub(super) started_at: std::time::Instant,
    pub(super) initial_completed_chunks: usize,
    pub(super) initial_done_rows: u64,
}

pub(super) struct BacklogProbeSnapshot {
    pub(super) mono_ms: i64,
    pub(super) backlog_bytes: u64,
    pub(super) read_bytes_at_probe: u64,
    pub(super) master_pos: BinlogPosition,
}

pub(super) struct TelemetryState {
    pub(super) throughput: ThroughputWindow,
    pub(super) lag_tracker: LagCatchupTracker,
    pub(super) table_started_at: HashMap<String, TableSessionStart>,
    pub(super) binlog_backlog_bytes: Option<u64>,
    pub(super) last_backlog_probe: Option<BacklogProbeSnapshot>,
    pub(super) pending_probe_for_tracker: Option<(i64, u64)>,
    pub(super) last_stream_pos: Option<BinlogPosition>,
    pub(super) last_produce_bps: Option<f64>,
    pub(super) snapshot_started_at: Option<std::time::Instant>,
    pub(super) baseline_done_rows: u64,
    pub(super) baseline_done_bytes: u64,
}

impl TelemetryState {
    /// Returns live remaining binlog backlog bytes for display and ETA numerator.
    /// Between probes (once `last_produce_bps` is calibrated from >=2 real probes), smoothly
    /// interpolates using exact consumed bytes and estimated source produce rate without ever
    /// feeding synthetic points into OLS regression.
    pub(super) fn live_backlog_bytes(&self, mono_ms: i64, binlog_read_bytes: u64) -> Option<u64> {
        if let Some(ref p) = self.last_backlog_probe {
            if let Some(produce_bps) = self.last_produce_bps {
                let dt_secs = (mono_ms - p.mono_ms).max(0) as f64 / 1000.0;
                let consumed = binlog_read_bytes.saturating_sub(p.read_bytes_at_probe) as f64;
                let est = (p.backlog_bytes as f64 + produce_bps * dt_secs - consumed)
                    .max(0.0)
                    .round() as u64;
                return Some(est);
            }
            return Some(p.backlog_bytes);
        }
        self.binlog_backlog_bytes
    }
}

pub(super) struct SharedMetrics {
    pub(super) boot_id: String,
    pub(super) started_at: std::time::Instant,
    pub(super) rows_read: AtomicU64,
    pub(super) rows_written: AtomicU64,
    pub(super) bytes_written: AtomicU64,
    pub(super) dirty_rows: AtomicU64,
    pub(super) business_lag_ms: AtomicI64,
    pub(super) transport_lag_ms: AtomicI64,
    pub(super) backpressure: std::sync::Mutex<SinkBackpressureWindow>,
    pub(super) label_seq: AtomicU64,
    pub(super) binlog_read_bytes: AtomicU64,
    pub(super) last_event_ts_ms: AtomicI64,
    pub(super) last_source_clock_ms: AtomicI64,
    pub(super) last_stream_progress_ms: AtomicI64,
    pub(super) last_caught_up_heartbeat_ms: AtomicI64,
    pub(super) hb_grace_ms: i64,
    pub(super) rate_limiter: Option<TokenBucketLimiter>,
    pub(super) stop_rx: Option<watch::Receiver<bool>>,
    pub(super) telemetry: std::sync::Mutex<TelemetryState>,
}

impl SharedMetrics {
    pub(super) fn new(heartbeat_interval_ms: u64) -> Self {
        let hb_grace_ms = (heartbeat_interval_ms as i64).clamp(10_000, 120_000) + 10_000;
        let full_uuid = uuid::Uuid::new_v4().simple().to_string();
        let boot_id = full_uuid[..8].to_string();
        Self {
            boot_id,
            started_at: std::time::Instant::now(),
            rows_read: AtomicU64::new(0),
            rows_written: AtomicU64::new(0),
            bytes_written: AtomicU64::new(0),
            dirty_rows: AtomicU64::new(0),
            business_lag_ms: AtomicI64::new(0),
            transport_lag_ms: AtomicI64::new(0),
            backpressure: std::sync::Mutex::new(SinkBackpressureWindow::new(30)),
            label_seq: AtomicU64::new(0),
            binlog_read_bytes: AtomicU64::new(0),
            last_event_ts_ms: AtomicI64::new(0),
            last_source_clock_ms: AtomicI64::new(0),
            last_stream_progress_ms: AtomicI64::new(0),
            last_caught_up_heartbeat_ms: AtomicI64::new(0),
            hb_grace_ms,
            rate_limiter: None,
            stop_rx: None,
            telemetry: std::sync::Mutex::new(TelemetryState {
                throughput: ThroughputWindow::new(60),
                lag_tracker: LagCatchupTracker::new(90),
                table_started_at: HashMap::new(),
                binlog_backlog_bytes: None,
                last_backlog_probe: None,
                pending_probe_for_tracker: None,
                last_stream_pos: None,
                last_produce_bps: None,
                snapshot_started_at: None,
                baseline_done_rows: 0,
                baseline_done_bytes: 0,
            }),
        }
    }

    pub(super) fn with_rate_limit(mut self, adv: &EffectiveAdvancedParams) -> Self {
        let has_rows = adv.rate_limit_rows_per_sec.is_some_and(|r| r > 0);
        let has_mb = adv
            .rate_limit_mb_per_sec
            .is_some_and(|mb| mb.is_finite() && mb > 0.0);
        if has_rows || has_mb {
            self.rate_limiter = Some(TokenBucketLimiter::new_dual(
                adv.rate_limit_rows_per_sec,
                adv.rate_limit_mb_per_sec,
            ));
        }
        self
    }

    pub(super) fn with_stop_rx(mut self, stop_rx: watch::Receiver<bool>) -> Self {
        self.stop_rx = Some(stop_rx);
        self
    }

    pub(super) fn mono_ms(&self) -> i64 {
        self.started_at.elapsed().as_millis() as i64
    }

    pub(super) fn begin_sink_flush(&self) -> SinkFlushGuard<'_> {
        let now_ms = self.mono_ms();
        if let Ok(mut bp) = self.backpressure.lock() {
            bp.begin_flush(now_ms);
        }
        SinkFlushGuard {
            metrics: self,
            failed_backlog_pct_x10: 0,
        }
    }

    pub(super) fn current_backpressure_pct(&self) -> f64 {
        let now_ms = self.mono_ms();
        let pct_x10 = self
            .backpressure
            .lock()
            .map(|mut bp| bp.current_pct_x10(now_ms))
            .unwrap_or(0);
        (pct_x10 as f64) / 10.0
    }

    pub(super) fn mark_snapshot_started(&self, cp: &CheckpointState) {
        if let Ok(mut g) = self.telemetry.lock() {
            if g.snapshot_started_at.is_none() {
                let empty_tables = HashMap::new();
                let init = compute_snapshot_progress(
                    cp,
                    &empty_tables,
                    ThroughputSnapshot::default(),
                    SnapshotSessionBaseline::default(),
                );
                g.snapshot_started_at = Some(std::time::Instant::now());
                g.baseline_done_rows = init.done_rows;
                g.baseline_done_bytes = init.done_bytes;
                // Anchor sliding window to this exact resumed baseline before any new rows are written.
                g.throughput = ThroughputWindow::new(60);
                g.throughput.record(
                    self.mono_ms(),
                    self.rows_written.load(Ordering::Relaxed),
                    self.bytes_written.load(Ordering::Relaxed),
                    init.done_bytes,
                );
            }
        }
    }

    pub(super) fn reset_snapshot_session(&self, cp: &CheckpointState) {
        if let Ok(mut g) = self.telemetry.lock() {
            let empty_tables = HashMap::new();
            let init = compute_snapshot_progress(
                cp,
                &empty_tables,
                ThroughputSnapshot::default(),
                SnapshotSessionBaseline::default(),
            );
            g.snapshot_started_at = Some(std::time::Instant::now());
            g.baseline_done_rows = init.done_rows;
            g.baseline_done_bytes = init.done_bytes;
            g.throughput.reset();
            g.throughput.record(
                self.mono_ms(),
                self.rows_written.load(Ordering::Relaxed),
                self.bytes_written.load(Ordering::Relaxed),
                init.done_bytes,
            );
        }
    }

    pub(super) fn mark_incremental_started(&self) {
        let mono_ms = self.mono_ms();
        let rows_written = self.rows_written.load(Ordering::Relaxed);
        let bytes_written = self.bytes_written.load(Ordering::Relaxed);
        if let Ok(mut bp) = self.backpressure.lock() {
            bp.reset();
        }
        if let Ok(mut g) = self.telemetry.lock() {
            // Reset throughput window, lag tracker & snapshot-phase backlog so Phase 2 starts
            // cleanly without trailing snapshot write bursts or synthetic (lag=0, large_backlog) points.
            g.throughput.reset();
            g.throughput.record(mono_ms, rows_written, bytes_written, 0);
            g.lag_tracker.reset();
            g.binlog_backlog_bytes = None;
            g.last_backlog_probe = None;
            g.pending_probe_for_tracker = None;
            g.last_stream_pos = None;
            g.last_produce_bps = None;
        }
    }

    pub(super) fn mark_table_started(&self, key: &str, initial_completed_chunks: usize, initial_done_rows: u64) {
        if let Ok(mut g) = self.telemetry.lock() {
            g.table_started_at.insert(
                key.to_string(),
                TableSessionStart {
                    started_at: std::time::Instant::now(),
                    initial_completed_chunks,
                    initial_done_rows,
                },
            );
        }
    }

    pub(super) fn mark_table_finished(&self, key: &str) {
        if let Ok(mut g) = self.telemetry.lock() {
            g.table_started_at.remove(key);
        }
    }

    pub(super) fn record_stream_position(&self, pos: &BinlogPosition) {
        if let Ok(mut g) = self.telemetry.lock() {
            g.last_stream_pos = Some(pos.clone());
        }
    }

    pub(super) fn latest_stream_position(&self) -> Option<BinlogPosition> {
        self.telemetry
            .lock()
            .ok()
            .and_then(|g| g.last_stream_pos.clone())
    }

    pub(super) fn record_backlog_probe_at(
        &self,
        mono_ms: i64,
        probe: Option<(u64, BinlogPosition)>,
        read_bytes_at_probe: u64,
    ) {
        if let Ok(mut g) = self.telemetry.lock() {
            match probe {
                Some((bytes, master_pos)) => {
                    g.binlog_backlog_bytes = Some(bytes);
                    g.last_backlog_probe = Some(BacklogProbeSnapshot {
                        mono_ms,
                        backlog_bytes: bytes,
                        read_bytes_at_probe,
                        master_pos,
                    });
                    g.pending_probe_for_tracker = Some((mono_ms, bytes));
                }
                None => {
                    g.binlog_backlog_bytes = None;
                    g.last_backlog_probe = None;
                    g.pending_probe_for_tracker = None;
                }
            }
        }
    }

    pub(super) fn record_backlog_probe(&self, probe: Option<(u64, BinlogPosition)>, read_bytes_at_probe: u64) {
        self.record_backlog_probe_at(self.mono_ms(), probe, read_bytes_at_probe);
    }

    pub(super) fn is_lagging_for_probe(&self) -> bool {
        if self.business_lag_ms.load(Ordering::Relaxed) > 5_000 {
            return true;
        }
        let mono_ms = self.mono_ms();
        let read_bytes = self.binlog_read_bytes.load(Ordering::Relaxed);
        self.telemetry
            .lock()
            .ok()
            .map(|g| match g.live_backlog_bytes(mono_ms, read_bytes) {
                Some(b) => b > 1_048_576,
                None => true,
            })
            .unwrap_or(true)
    }

    pub(super) fn reset_lag_tracker(&self) {
        if let Ok(mut g) = self.telemetry.lock() {
            g.lag_tracker.reset();
            g.last_backlog_probe = None;
            g.pending_probe_for_tracker = None;
            g.last_produce_bps = None;
        }
    }

    pub(super) fn record_source_event(&self, event_ts_ms: i64, now_ms: i64) {
        if event_ts_ms <= 0 {
            return;
        }
        let lag = (now_ms - event_ts_ms).max(0);
        self.business_lag_ms.store(lag, Ordering::Relaxed);
        self.last_event_ts_ms.store(event_ts_ms, Ordering::Relaxed);
        self.last_source_clock_ms.store(event_ts_ms, Ordering::Relaxed);
        self.last_stream_progress_ms.store(now_ms, Ordering::Relaxed);
        if lag > 5_000 {
            self.last_caught_up_heartbeat_ms.store(0, Ordering::Relaxed);
        }
    }

    /// Records a source event timestamp while respecting an active `StartupMode::Timestamp`
    /// fast-forward cutoff (`min_ts_ms`).
    ///
    /// Events strictly before `min_ts_ms` only refresh `last_stream_progress_ms` without polluting
    /// `business_lag_ms` or `last_source_clock_ms`. Returns `true` when an active cutoff has been
    /// reached (`min_ts_ms > 0 && event_ts_ms >= min_ts_ms`).
    pub(super) fn record_source_event_respecting_cutoff(
        &self,
        event_ts_ms: i64,
        now_ms: i64,
        min_ts_ms: i64,
    ) -> bool {
        if event_ts_ms <= 0 {
            return false;
        }
        if min_ts_ms > 0 && event_ts_ms < min_ts_ms {
            self.last_stream_progress_ms.store(now_ms, Ordering::Relaxed);
            return false;
        }
        self.record_source_event(event_ts_ms, now_ms);
        min_ts_ms > 0
    }

    pub(super) fn record_heartbeat(&self, ts_ms: i64) {
        self.record_heartbeat_at_pos(ts_ms, None);
    }

    pub(super) fn record_binlog_heartbeat(&self, ts_ms: i64, pos: &BinlogPosition) {
        self.record_heartbeat_at_pos(ts_ms, Some(pos));
    }

    pub(super) fn record_heartbeat_at_pos(&self, ts_ms: i64, pos: Option<&BinlogPosition>) {
        self.last_stream_progress_ms.store(ts_ms, Ordering::Relaxed);
        let mono_ms = self.mono_ms();
        let read_bytes = self.binlog_read_bytes.load(Ordering::Relaxed);
        let caught_up_backlog = if let Ok(mut g) = self.telemetry.lock() {
            if let Some(p) = pos {
                g.last_stream_pos = Some(p.clone());
            }
            let reached_probed_master = match (pos, g.last_backlog_probe.as_ref()) {
                (Some(cur), Some(probe)) => {
                    cur.has_reached(&probe.master_pos)
                        || matches!(
                            cur.cmp_file_pos(&probe.master_pos),
                            Some(std::cmp::Ordering::Greater | std::cmp::Ordering::Equal)
                        )
                }
                _ => false,
            };
            if reached_probed_master {
                // Stream already reached/passed the last probed master head and MySQL sent EOF heartbeat:
                // immediately clear stale cached backlog instead of staying stuck until the next probe tick.
                g.binlog_backlog_bytes = Some(0);
                g.last_backlog_probe = None;
                g.pending_probe_for_tracker = None;
                true
            } else {
                g.live_backlog_bytes(mono_ms, read_bytes)
                    .map(|b| b <= 1_048_576)
                    .unwrap_or(true)
            }
        } else {
            true
        };
        if caught_up_backlog {
            self.business_lag_ms.store(0, Ordering::Relaxed);
            self.last_source_clock_ms.store(ts_ms, Ordering::Relaxed);
            self.last_caught_up_heartbeat_ms.store(ts_ms, Ordering::Relaxed);
        }
    }

    pub(super) fn compute_live_business_lag_ms(&self, status: &str) -> i64 {
        if status == "running_snapshot" {
            return 0;
        }
        let now_ms = Utc::now().timestamp_millis();
        let stored = self.business_lag_ms.load(Ordering::Relaxed).max(0);
        let last_hb = self.last_caught_up_heartbeat_ms.load(Ordering::Relaxed);
        let last_prog = self.last_stream_progress_ms.load(Ordering::Relaxed);
        let last_clk = self.last_source_clock_ms.load(Ordering::Relaxed);

        if last_hb > 0 && now_ms.saturating_sub(last_hb) <= self.hb_grace_ms && stored <= 5_000 {
            return stored;
        }
        // If the stream/flush loop has been stalled beyond heartbeat grace, lag grows 1s per wall second.
        if last_clk > 0 && last_prog > 0 && now_ms.saturating_sub(last_prog) > self.hb_grace_ms {
            return stored.max(now_ms.saturating_sub(last_clk));
        }
        stored
    }

    pub(super) fn build_telemetry(
        &self,
        status: &str,
        cp: &CheckpointState,
        live_lag_ms: i64,
    ) -> (RuntimeTelemetry, HashMap<String, u64>, HashMap<String, u64>) {
        self.build_telemetry_at(self.mono_ms(), Utc::now().timestamp_millis(), status, cp, live_lag_ms)
    }

    pub(super) fn build_telemetry_at(
        &self,
        mono_ms: i64,
        now_ms: i64,
        status: &str,
        cp: &CheckpointState,
        live_lag_ms: i64,
    ) -> (RuntimeTelemetry, HashMap<String, u64>, HashMap<String, u64>) {
        let rows_written = self.rows_written.load(Ordering::Relaxed);
        let bytes_written = self.bytes_written.load(Ordering::Relaxed);
        let binlog_read_bytes = self.binlog_read_bytes.load(Ordering::Relaxed);
        let last_ev = self.last_event_ts_ms.load(Ordering::Relaxed);
        let last_clk = self.last_source_clock_ms.load(Ordering::Relaxed);

        let Ok(mut g) = self.telemetry.lock() else {
            return (
                RuntimeTelemetry {
                    reported_at_ms: now_ms,
                    ..Default::default()
                },
                HashMap::new(),
                HashMap::new(),
            );
        };

        let table_sessions: HashMap<String, TableSessionProgress> = g
            .table_started_at
            .iter()
            .map(|(k, st)| {
                (
                    k.clone(),
                    TableSessionProgress {
                        elapsed_secs: st.started_at.elapsed().as_secs_f64(),
                        initial_completed_chunks: st.initial_completed_chunks,
                        initial_done_rows: st.initial_done_rows,
                    },
                )
            })
            .collect();
        let snap_started = g.snapshot_started_at.is_some();
        let snap_elapsed = g
            .snapshot_started_at
            .map(|ins| ins.elapsed().as_secs_f64())
            .unwrap_or(0.0);
        let session_baseline = SnapshotSessionBaseline {
            started: snap_started,
            elapsed_secs: snap_elapsed,
            baseline_done_rows: g.baseline_done_rows,
            baseline_done_bytes: g.baseline_done_bytes,
            session_rows_written: rows_written,
        };

        // Only feed ThroughputWindow once active sync (snapshot or incremental) has started, so
        // pre-snapshot schema-init backfills never create phantom throughput spikes.
        let prelim = compute_snapshot_progress(cp, &table_sessions, g.throughput.rates(), session_baseline);
        if snap_started || status == "running_incremental" || cp.phase == TaskPhase::Incremental {
            g.throughput
                .record(mono_ms, rows_written, bytes_written, prelim.done_bytes);
        }
        let rates = g.throughput.rates();
        let snap = compute_snapshot_progress(cp, &table_sessions, rates, session_baseline);

        let live_backlog = g.live_backlog_bytes(mono_ms, binlog_read_bytes);
        // Require a genuine post-cutoff source event or heartbeat clock before feeding LagCatchupTracker
        // so pre-cutoff timestamp fast-forwarding never injects synthetic (lag=0, huge_backlog) points.
        let has_stream_sample = last_clk > 0 || last_ev > 0;
        let lag_est = if status == "running_incremental" || cp.phase == TaskPhase::Incremental {
            if has_stream_sample {
                // Feed ONLY genuine fresh backlog probes into LagCatchupTracker (None on non-probe ticks)
                // so stale cached values never flatten the OLS drain slope.
                let fresh_probe = g.pending_probe_for_tracker.take().and_then(|(p_ms, b)| {
                    if mono_ms.saturating_sub(p_ms) <= 5_000 {
                        Some(b)
                    } else {
                        None
                    }
                });
                g.lag_tracker
                    .record(mono_ms, live_lag_ms, fresh_probe, binlog_read_bytes);
                let est = g.lag_tracker.estimate(live_lag_ms, live_backlog);
                if let Some(pbps) = est.binlog_produce_bps {
                    g.last_produce_bps = Some(pbps);
                }
                Some(est)
            } else {
                // Discard pre-stream probe so it cannot be stamped with a much later timestamp.
                g.pending_probe_for_tracker = None;
                Some(crate::telemetry::LagCatchupEstimate {
                    lag_trend: "unknown".to_string(),
                    ..Default::default()
                })
            }
        } else {
            g.pending_probe_for_tracker = None;
            None
        };

        let telemetry = RuntimeTelemetry {
            rows_per_sec: (rates.rows_per_sec * 10.0).round() / 10.0,
            bytes_per_sec: (rates.bytes_per_sec * 10.0).round() / 10.0,
            snapshot_total_rows: snap.total_rows,
            snapshot_done_rows: snap.done_rows,
            snapshot_total_bytes: snap.total_bytes,
            snapshot_done_bytes: snap.done_bytes,
            snapshot_eta_secs: snap.eta_secs,
            snapshot_eta_basis: snap.eta_basis,
            lag_trend: lag_est.as_ref().map(|e| e.lag_trend.clone()),
            lag_drain_rate: lag_est.as_ref().and_then(|e| e.lag_drain_rate),
            catchup_eta_secs: lag_est.as_ref().and_then(|e| e.catchup_eta_secs),
            binlog_backlog_bytes: live_backlog,
            binlog_consume_bps: lag_est.as_ref().and_then(|e| e.binlog_consume_bps),
            binlog_produce_bps: lag_est.as_ref().and_then(|e| e.binlog_produce_bps),
            last_event_ts_ms: if last_clk > 0 {
                Some(last_clk)
            } else if last_ev > 0 {
                Some(last_ev)
            } else {
                None
            },
            reported_at_ms: now_ms,
            offline_total_rows: None,
            offline_total_bytes: None,
            offline_eta_secs: None,
            ..Default::default()
        };
        (telemetry, snap.per_table_eta_secs, snap.per_table_done_bytes)
    }
}

pub(super) async fn probe_mysql_binlog_backlog(
    src_mysql: &MysqlClient,
    current_pos: Option<&BinlogPosition>,
) -> Option<(u64, BinlogPosition)> {
    let cur = current_pos?;
    if cur.file.is_empty() {
        return None;
    }
    let master = src_mysql.read_master_status().await.ok()?;
    if cur.file == master.file {
        let bytes = master.pos.saturating_sub(cur.pos);
        return Some((bytes, master));
    }
    let logs = src_mysql.read_binary_logs().await.ok()?;
    compute_binlog_backlog_bytes(cur, &master, &logs).map(|bytes| (bytes, master))
}



#[allow(clippy::too_many_arguments)]
fn build_runtime_status_report(
    task_id: i64,
    run_id: i64,
    fencing_token: i64,
    status: &str,
    metrics: &SharedMetrics,
    cp: &CheckpointState,
    error_summary: Option<String>,
) -> TaskStatusReport {
    let live_lag_ms = metrics.compute_live_business_lag_ms(status);
    let (telemetry, per_table_eta, per_table_done_bytes) =
        metrics.build_telemetry(status, cp, live_lag_ms);
    let table_statuses: Vec<TableStatusReportItem> = cp
        .tables
        .iter()
        .map(|(k, t)| {
            let live_done_bytes = if t.stage == TableStage::Snapshotting {
                per_table_done_bytes
                    .get(k)
                    .copied()
                    .unwrap_or(t.snapshot_done_bytes)
            } else {
                t.snapshot_done_bytes
            };
            TableStatusReportItem {
                source_db: t.source_db.clone(),
                source_table: t.source_table.clone(),
                target_db: t.target_db.clone(),
                target_table: t.target_table.clone(),
                stage: stage_to_str(t.stage).to_string(),
                snapshot_total_rows: t.snapshot_total_rows,
                snapshot_done_rows: t.snapshot_done_rows,
                snapshot_total_bytes: t.snapshot_total_bytes,
                snapshot_done_bytes: live_done_bytes,
                snapshot_eta_secs: per_table_eta.get(k).copied(),
                inc_rows: t.inc_rows,
                last_event_at: t
                    .last_event_ts_ms
                    .and_then(chrono::DateTime::from_timestamp_millis),
                last_error: t.last_error.clone(),
            }
        })
        .collect();

    TaskStatusReport {
        task_id,
        run_id,
        fencing_token,
        worker_pid: Some(std::process::id()),
        status: status.to_string(),
        rows_read: metrics.rows_read.load(Ordering::Relaxed),
        rows_written: metrics.rows_written.load(Ordering::Relaxed),
        bytes_written: metrics.bytes_written.load(Ordering::Relaxed),
        dirty_rows: metrics.dirty_rows.load(Ordering::Relaxed),
        business_lag_ms: live_lag_ms,
        transport_lag_ms: metrics.transport_lag_ms.load(Ordering::Relaxed),
        backpressure_pct: metrics.current_backpressure_pct(),
        rss_mb: 0.0,
        error_summary,
        table_statuses,
        telemetry: Some(telemetry),
    }
}

async fn send_runtime_status_report(
    rep: &TaskStatusReport,
    api: &ControlPlaneClient,
) -> Result<()> {
    match api.report_status(rep).await {
        Ok(()) => Ok(()),
        Err(ControlPlaneError::FencingRejected(msg)) => Err(anyhow!("FENCING_CONFLICT: {}", msg)),
        Err(e) => {
            warn!("Status report transient error: {}", e);
            ensure_lease_valid(Some(api))?;
            Ok(())
        }
    }
}

/// Builds and sends a runtime status report directly under a brief `checkpoint` lock without
/// deep-cloning `CheckpointState` (which holds thousands of `SavedColumnSchema` strings for
/// whole-DB tasks and would otherwise churn megabytes of heap every 5s).
#[allow(clippy::too_many_arguments)]
pub(super) async fn report_runtime_status_locked(
    task_id: i64,
    run_id: i64,
    fencing_token: i64,
    status: &str,
    metrics: &SharedMetrics,
    checkpoint: &Arc<Mutex<CheckpointState>>,
    error_summary: Option<String>,
    control_plane: Option<&ControlPlaneClient>,
) -> Result<()> {
    let Some(api) = control_plane else {
        return Ok(());
    };
    let rep = {
        let cp = checkpoint.lock().await;
        build_runtime_status_report(
            task_id,
            run_id,
            fencing_token,
            status,
            metrics,
            &cp,
            error_summary,
        )
    };
    send_runtime_status_report(&rep, api).await
}

pub(super) struct SinkFlushGuard<'a> {
    metrics: &'a SharedMetrics,
    failed_backlog_pct_x10: u64,
}

impl SinkFlushGuard<'_> {
    pub(super) fn set_failed_backlog_pct_x10(&mut self, pct_x10: u64) {
        self.failed_backlog_pct_x10 = pct_x10.min(1000);
    }
}

impl Drop for SinkFlushGuard<'_> {
    fn drop(&mut self) {
        let now_ms = self.metrics.mono_ms();
        if let Ok(mut bp) = self.metrics.backpressure.lock() {
            bp.end_flush(now_ms, self.failed_backlog_pct_x10);
        }
    }
}

pub(super) fn stage_to_str(s: TableStage) -> &'static str {
    match s {
        TableStage::PendingSnapshot => "pending_snapshot",
        TableStage::Snapshotting => "snapshotting",
        TableStage::Streaming => "streaming",
        TableStage::Recovering => "recovering",
        TableStage::PausedError => "paused_error",
        TableStage::Failed => "failed",
    }
}

