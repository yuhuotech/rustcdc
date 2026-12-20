use std::collections::{HashMap, VecDeque};
use rustcdc_protocol::{CheckpointState, TableStage};

/// Upper cap for displayed ETA (30 days) to avoid nonsensical overflow numbers on near-zero rates.
const MAX_ETA_SECS: u64 = 30 * 86_400;

/// Returns freed allocator pages back to the OS promptly after memory-intensive phases
/// (e.g. concurrent full snapshot, binlog catch-up bursts, or periodic resnapshots).
/// Forces an eager mimalloc segment/page purge (Rust global allocator) and also calls glibc
/// `malloc_trim(0)` on Linux GNU targets for C-library heaps (`zstd-sys`, `aws-lc-sys`, etc.).
pub fn release_unused_heap_to_os() {
    // SAFETY: `mi_collect(true)` is a thread-safe mimalloc API taking a boolean flag with no pointers.
    unsafe {
        libmimalloc_sys::mi_collect(true);
    }
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    {
        extern "C" {
            fn malloc_trim(pad: usize) -> std::ffi::c_int;
        }
        // SAFETY: `malloc_trim(0)` is a thread-safe glibc allocator hint taking no pointers.
        unsafe {
            let _ = malloc_trim(0);
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct ThroughputPoint {
    wall_ms: i64,
    rows: u64,
    bytes: u64,
    /// Work progress expressed in source table `data_length` equivalent bytes (unit-matched to total_bytes).
    work_bytes: u64,
}

/// 60-second sliding window throughput estimator for rows/s, physical write bytes/s,
/// and unit-matched snapshot work bytes/s.
#[derive(Debug, Clone)]
pub struct ThroughputWindow {
    window_ms: i64,
    points: VecDeque<ThroughputPoint>,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct ThroughputSnapshot {
    pub rows_per_sec: f64,
    pub bytes_per_sec: f64,
    pub work_bytes_per_sec: f64,
}

impl ThroughputWindow {
    pub fn new(window_secs: u64) -> Self {
        Self {
            window_ms: (window_secs.max(10) as i64) * 1000,
            points: VecDeque::with_capacity(32),
        }
    }

    pub fn reset(&mut self) {
        self.points.clear();
    }

    pub fn record(&mut self, wall_ms: i64, rows: u64, bytes: u64, work_bytes: u64) {
        if let Some(last) = self.points.back() {
            if wall_ms < last.wall_ms {
                // Backward clock jump (NTP adjustment) or progress reset: re-anchor cleanly instead of freezing.
                self.points.clear();
            } else if wall_ms == last.wall_ms {
                return;
            } else if work_bytes < last.work_bytes || rows < last.rows {
                // Plan drift or session reset caused cumulative counter drop: re-anchor window.
                self.points.clear();
            }
        }
        self.points.push_back(ThroughputPoint {
            wall_ms,
            rows,
            bytes,
            work_bytes,
        });
        let cutoff = wall_ms - self.window_ms;
        while self.points.len() > 2 {
            if let Some(front) = self.points.front() {
                if front.wall_ms < cutoff {
                    self.points.pop_front();
                    continue;
                }
            }
            break;
        }
    }

    pub fn rates(&self) -> ThroughputSnapshot {
        let (Some(first), Some(last)) = (self.points.front(), self.points.back()) else {
            return ThroughputSnapshot::default();
        };
        let dt_secs = (last.wall_ms - first.wall_ms) as f64 / 1000.0;
        if dt_secs < 1.0 {
            return ThroughputSnapshot::default();
        }
        ThroughputSnapshot {
            rows_per_sec: last.rows.saturating_sub(first.rows) as f64 / dt_secs,
            bytes_per_sec: last.bytes.saturating_sub(first.bytes) as f64 / dt_secs,
            work_bytes_per_sec: last.work_bytes.saturating_sub(first.work_bytes) as f64 / dt_secs,
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct LagSample {
    wall_ms: i64,
    lag_ms: i64,
    backlog_bytes: Option<u64>,
    binlog_read_bytes: u64,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct LagCatchupEstimate {
    /// "caught_up" | "draining" | "steady" | "growing" | "unknown"
    pub lag_trend: String,
    /// Seconds of lag drained per wall-clock second (>0 converging, <0 growing).
    pub lag_drain_rate: Option<f64>,
    pub catchup_eta_secs: Option<u64>,
    pub binlog_consume_bps: Option<f64>,
    pub binlog_produce_bps: Option<f64>,
}

/// 120-second sliding window lag & binlog-backlog catch-up estimator.
#[derive(Debug, Clone)]
pub struct LagCatchupTracker {
    window_ms: i64,
    samples: VecDeque<LagSample>,
}

/// Minimum wall-clock gap between regular lag samples so back-to-back checkpoint + timer reports
/// never double-weight ordinary least squares regression.
const MIN_LAG_SAMPLE_GAP_MS: i64 = 2_000;
/// Exponential recency decay time constant (seconds) for weighted OLS (~31s half-life):
/// exact on linear ramps while adapting ~2x faster when catch-up accelerates or decelerates.
const OLS_DECAY_TAU_SECS: f64 = 45.0;

impl LagCatchupTracker {
    pub fn new(window_secs: u64) -> Self {
        Self {
            window_ms: (window_secs.max(30) as i64) * 1000,
            samples: VecDeque::with_capacity(32),
        }
    }

    pub fn reset(&mut self) {
        self.samples.clear();
    }

    /// Records a telemetry point. `backlog_bytes` MUST be `Some(...)` ONLY when a fresh source
    /// backlog probe completed (pass `None` on intermediate ticks) so stale cached plateaus never
    /// flatten the net drain slope.
    pub fn record(
        &mut self,
        wall_ms: i64,
        lag_ms: i64,
        backlog_bytes: Option<u64>,
        binlog_read_bytes: u64,
    ) {
        if let Some(last) = self.samples.back_mut() {
            if wall_ms < last.wall_ms {
                // Backward clock step (NTP): re-anchor instead of permanently freezing tracker.
                self.samples.clear();
            } else if wall_ms == last.wall_ms {
                if backlog_bytes.is_some() && last.backlog_bytes.is_none() {
                    last.backlog_bytes = backlog_bytes;
                }
                return;
            } else if wall_ms - last.wall_ms < MIN_LAG_SAMPLE_GAP_MS
                && !(backlog_bytes.is_some() && last.backlog_bytes.is_some())
            {
                // Coalesce clustered reports (e.g. checkpoint flush right after 5s reporter)
                // without advancing `last.wall_ms`, preserving steady window cadence.
                last.lag_ms = lag_ms.max(0);
                last.binlog_read_bytes = binlog_read_bytes;
                if backlog_bytes.is_some() {
                    last.backlog_bytes = backlog_bytes;
                }
                return;
            }
        }
        self.samples.push_back(LagSample {
            wall_ms,
            lag_ms: lag_ms.max(0),
            backlog_bytes,
            binlog_read_bytes,
        });
        let cutoff = wall_ms - self.window_ms;
        while self.samples.len() > 2 {
            if let Some(front) = self.samples.front() {
                if front.wall_ms < cutoff {
                    self.samples.pop_front();
                    continue;
                }
            }
            break;
        }
    }

    pub fn estimate(&self, current_lag_ms: i64, current_backlog_bytes: Option<u64>) -> LagCatchupEstimate {
        let cur_lag_ms = current_lag_ms.max(0);
        let backlog_tiny = current_backlog_bytes.map(|b| b <= 1_048_576).unwrap_or(true);
        if cur_lag_ms <= 5_000 && backlog_tiny {
            return LagCatchupEstimate {
                lag_trend: "caught_up".to_string(),
                lag_drain_rate: Some(0.0),
                catchup_eta_secs: Some(0),
                binlog_consume_bps: self.compute_consume_bps(),
                binlog_produce_bps: None,
            };
        }

        let consume_bps = self.compute_consume_bps();
        let (backlog_drain_bps, produce_bps) = self.compute_backlog_rates(consume_bps);

        let Some(first) = self.samples.front() else {
            return LagCatchupEstimate {
                lag_trend: "unknown".to_string(),
                binlog_consume_bps: consume_bps,
                binlog_produce_bps: produce_bps,
                ..Default::default()
            };
        };
        let Some(last) = self.samples.back() else {
            return LagCatchupEstimate {
                lag_trend: "unknown".to_string(),
                binlog_consume_bps: consume_bps,
                binlog_produce_bps: produce_bps,
                ..Default::default()
            };
        };
        let span_secs = (last.wall_ms - first.wall_ms) as f64 / 1000.0;
        if self.samples.len() < 2 || span_secs < 15.0 {
            return LagCatchupEstimate {
                lag_trend: "unknown".to_string(),
                binlog_consume_bps: consume_bps,
                binlog_produce_bps: produce_bps,
                ..Default::default()
            };
        }

        // Recency-weighted OLS slope of lag_secs vs elapsed wall_secs across the window.
        let t0 = first.wall_ms as f64 / 1000.0;
        let pts: Vec<(f64, f64)> = self
            .samples
            .iter()
            .map(|s| ((s.wall_ms as f64 / 1000.0) - t0, s.lag_ms as f64 / 1000.0))
            .collect();
        let slope_lag_per_sec = weighted_linear_slope(&pts, OLS_DECAY_TAU_SECS).unwrap_or(0.0);
        // Positive drain_rate means lag is decreasing by `drain_rate` seconds per wall second.
        let drain_rate = -slope_lag_per_sec;
        let rounded_drain = (drain_rate * 100.0).round() / 100.0;
        let cur_lag_secs = cur_lag_ms as f64 / 1000.0;

        let byte_eta_opt = match (current_backlog_bytes, backlog_drain_bps) {
            (Some(b), Some(d)) if b > 0 && d > 1024.0 => Some((b as f64 / d).min(MAX_ETA_SECS as f64)),
            _ => None,
        };

        if let Some(be) = byte_eta_opt {
            // Physical binlog backlog bytes from real MySQL probes are far more linear with remaining
            // work than event-time lag (which stalls during dense bursts and leaps across idle gaps).
            // Anchor on `byte_eta` and only let `lag_eta` adjust within [0.5x, 2.0x] when converging.
            let combined = if drain_rate >= 0.05 {
                let lag_eta = (cur_lag_secs / drain_rate).min(MAX_ETA_SECS as f64);
                let damped_lag_eta = lag_eta.clamp(be * 0.5, be * 2.0);
                (0.75 * be + 0.25 * damped_lag_eta).min(MAX_ETA_SECS as f64)
            } else {
                be
            };
            LagCatchupEstimate {
                lag_trend: "draining".to_string(),
                lag_drain_rate: Some(rounded_drain),
                catchup_eta_secs: Some(combined.round().max(1.0) as u64),
                binlog_consume_bps: consume_bps,
                binlog_produce_bps: produce_bps,
            }
        } else if drain_rate >= 0.05 {
            let lag_eta = (cur_lag_secs / drain_rate).min(MAX_ETA_SECS as f64);
            LagCatchupEstimate {
                lag_trend: "draining".to_string(),
                lag_drain_rate: Some(rounded_drain),
                catchup_eta_secs: Some(lag_eta.round().max(1.0) as u64),
                binlog_consume_bps: consume_bps,
                binlog_produce_bps: produce_bps,
            }
        } else if drain_rate <= -0.05 || matches!(backlog_drain_bps, Some(d) if d < -4096.0) {
            LagCatchupEstimate {
                lag_trend: "growing".to_string(),
                lag_drain_rate: Some(rounded_drain),
                catchup_eta_secs: None,
                binlog_consume_bps: consume_bps,
                binlog_produce_bps: produce_bps,
            }
        } else {
            LagCatchupEstimate {
                lag_trend: "steady".to_string(),
                lag_drain_rate: Some(rounded_drain),
                catchup_eta_secs: None,
                binlog_consume_bps: consume_bps,
                binlog_produce_bps: produce_bps,
            }
        }
    }

    fn compute_consume_bps(&self) -> Option<f64> {
        let (Some(first), Some(last)) = (self.samples.front(), self.samples.back()) else {
            return None;
        };
        let dt = (last.wall_ms - first.wall_ms) as f64 / 1000.0;
        if dt < 5.0 {
            return None;
        }
        let t0 = first.wall_ms as f64 / 1000.0;
        let pts: Vec<(f64, f64)> = self
            .samples
            .iter()
            .map(|s| ((s.wall_ms as f64 / 1000.0) - t0, s.binlog_read_bytes as f64))
            .collect();
        let slope = weighted_linear_slope(&pts, OLS_DECAY_TAU_SECS)?;
        Some((slope.max(0.0) * 10.0).round() / 10.0)
    }

    fn compute_backlog_rates(&self, consume_bps: Option<f64>) -> (Option<f64>, Option<f64>) {
        let bpts: Vec<(i64, u64)> = self
            .samples
            .iter()
            .filter_map(|s| s.backlog_bytes.map(|b| (s.wall_ms, b)))
            .collect();
        if bpts.len() < 2 {
            return (None, None);
        }
        let dt = (bpts.last().unwrap().0 - bpts.first().unwrap().0) as f64 / 1000.0;
        if dt < 9.0 {
            return (None, None);
        }
        let t0 = bpts[0].0 as f64 / 1000.0;
        let xy: Vec<(f64, f64)> = bpts
            .iter()
            .map(|(t, b)| ((*t as f64 / 1000.0) - t0, *b as f64))
            .collect();
        let Some(slope_bps) = weighted_linear_slope(&xy, OLS_DECAY_TAU_SECS) else {
            return (None, None);
        };
        let drain_bps = -slope_bps;
        let produce_bps = consume_bps.map(|c| ((c - drain_bps).max(0.0) * 10.0).round() / 10.0);
        (Some(drain_bps), produce_bps)
    }
}

fn weighted_linear_slope(points: &[(f64, f64)], decay_tau_secs: f64) -> Option<f64> {
    if points.len() < 2 {
        return None;
    }
    let x_max = points.last().map(|(x, _)| *x).unwrap_or(0.0);
    let mut sum_w = 0.0;
    let mut sum_wx = 0.0;
    let mut sum_wy = 0.0;
    for (x, y) in points {
        let age = (x_max - *x).max(0.0);
        let w = if decay_tau_secs > 0.0 {
            (-age / decay_tau_secs).exp()
        } else {
            1.0
        };
        sum_w += w;
        sum_wx += w * *x;
        sum_wy += w * *y;
    }
    if sum_w <= 1e-12 {
        return None;
    }
    let mean_x = sum_wx / sum_w;
    let mean_y = sum_wy / sum_w;
    let mut num = 0.0;
    let mut den = 0.0;
    for (x, y) in points {
        let age = (x_max - *x).max(0.0);
        let w = if decay_tau_secs > 0.0 {
            (-age / decay_tau_secs).exp()
        } else {
            1.0
        };
        let dx = *x - mean_x;
        num += w * dx * (*y - mean_y);
        den += w * dx * dx;
    }
    if den <= 1e-9 {
        return None;
    }
    Some(num / den)
}

#[derive(Debug, Clone, Copy, Default)]
pub struct TableSessionProgress {
    pub elapsed_secs: f64,
    pub initial_completed_chunks: usize,
    pub initial_done_rows: u64,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct SnapshotSessionBaseline {
    pub started: bool,
    pub elapsed_secs: f64,
    pub baseline_done_rows: u64,
    pub baseline_done_bytes: u64,
    pub session_rows_written: u64,
}

#[derive(Debug, Clone, Default)]
pub struct SnapshotProgressSummary {
    pub total_rows: u64,
    pub done_rows: u64,
    pub total_bytes: u64,
    pub done_bytes: u64,
    pub eta_secs: Option<u64>,
    pub eta_basis: Option<String>,
    pub per_table_eta_secs: HashMap<String, u64>,
    pub per_table_done_bytes: HashMap<String, u64>,
}

/// Computes unit-consistent global snapshot progress & ETA (preferring source `data_length`
/// bytes so narrow vs wide tables don't skew ETA, falling back to rows) plus per-table ETAs.
/// Uses `session` baselines so resumed checkpoints never mistake prior runs' progress for instant speed.
pub fn compute_snapshot_progress(
    cp: &CheckpointState,
    table_sessions: &HashMap<String, TableSessionProgress>,
    throughput: ThroughputSnapshot,
    session: SnapshotSessionBaseline,
) -> SnapshotProgressSummary {
    let mut total_rows: u64 = 0;
    let mut done_rows: u64 = 0;
    let mut total_bytes: u64 = 0;
    let mut done_bytes: u64 = 0;
    let mut any_incomplete = false;
    let mut per_table_eta_secs = HashMap::new();
    let mut per_table_done_bytes = HashMap::new();

    for (key, t) in &cp.tables {
        match t.stage {
            TableStage::Streaming => {
                let eff_rows = t.snapshot_total_rows.max(t.snapshot_done_rows);
                let eff_bytes = t.snapshot_total_bytes.max(t.snapshot_done_bytes);
                total_rows = total_rows.saturating_add(eff_rows);
                done_rows = done_rows.saturating_add(eff_rows);
                total_bytes = total_bytes.saturating_add(eff_bytes);
                done_bytes = done_bytes.saturating_add(eff_bytes);
            }
            TableStage::PendingSnapshot => {
                any_incomplete = true;
                total_rows = total_rows.saturating_add(t.snapshot_total_rows);
                total_bytes = total_bytes.saturating_add(t.snapshot_total_bytes);
            }
            TableStage::Snapshotting => {
                any_incomplete = true;
                let eff_rows = t.snapshot_total_rows.max(t.snapshot_done_rows);
                total_rows = total_rows.saturating_add(eff_rows);
                done_rows = done_rows.saturating_add(t.snapshot_done_rows);
                total_bytes = total_bytes.saturating_add(t.snapshot_total_bytes);

                // Normalized progress fraction within this table [0.0, 0.99] so InnoDB data_length
                // units stay consistent regardless of JSON Stream Load expansion ratio.
                let chunk_frac = if t.total_chunks > 1 && !t.completed_chunks.is_empty() {
                    Some((t.completed_chunks.len() as f64 / t.total_chunks as f64).clamp(0.0, 0.99))
                } else {
                    None
                };
                // Guard against InnoDB stale `table_rows=0` -> `est_rows=1` fallback jumping `row_frac`
                // to 0.99 on the first batch and fabricating gigabytes of instant `done_bytes`.
                let row_frac = if t.snapshot_total_rows > 1 && t.snapshot_done_rows > 0 {
                    Some((t.snapshot_done_rows as f64 / t.snapshot_total_rows as f64).clamp(0.0, 0.99))
                } else {
                    None
                };
                let frac = match (chunk_frac, row_frac) {
                    (Some(cf), Some(rf)) => {
                        // If rows exceeded InnoDB estimate, chunk ratio is much more faithful.
                        if t.snapshot_done_rows >= t.snapshot_total_rows {
                            cf
                        } else {
                            rf.max(cf * 0.85)
                        }
                    }
                    (Some(cf), None) => cf,
                    (None, Some(rf)) => rf,
                    (None, None) => 0.0,
                };
                let table_done_b = ((t.snapshot_total_bytes as f64) * frac)
                    .round()
                    .min(t.snapshot_total_bytes as f64) as u64;
                done_bytes = done_bytes.saturating_add(table_done_b);
                if t.snapshot_total_bytes > 0 {
                    per_table_done_bytes.insert(key.clone(), table_done_b);
                }

                // Per-table ETA using ONLY chunks/rows completed in THIS session (resume-safe).
                if let Some(ts) = table_sessions.get(key) {
                    if ts.elapsed_secs >= 3.0 {
                        let session_done_c = t
                            .completed_chunks
                            .len()
                            .saturating_sub(ts.initial_completed_chunks) as u64;
                        let session_done_r =
                            t.snapshot_done_rows.saturating_sub(ts.initial_done_rows);
                        let eta_opt = if t.total_chunks > 1 && session_done_c >= 2 {
                            let rem_c = t.total_chunks.saturating_sub(t.completed_chunks.len() as u64);
                            Some(((ts.elapsed_secs * rem_c as f64) / session_done_c as f64).round() as u64)
                        } else if session_done_r > 0 && t.snapshot_total_rows > t.snapshot_done_rows {
                            let rem_r = t.snapshot_total_rows - t.snapshot_done_rows;
                            Some(((ts.elapsed_secs * rem_r as f64) / session_done_r as f64).round() as u64)
                        } else {
                            None
                        };
                        if let Some(eta) = eta_opt {
                            per_table_eta_secs.insert(key.clone(), eta.min(MAX_ETA_SECS));
                        }
                    }
                }
            }
            TableStage::Recovering | TableStage::PausedError | TableStage::Failed => {
                // Exclude recovering/isolated/failed tables from active ETA denominator so ETA doesn't freeze forever
                total_rows = total_rows.saturating_add(t.snapshot_done_rows);
                done_rows = done_rows.saturating_add(t.snapshot_done_rows);
            }
        }
    }

    if !any_incomplete {
        return SnapshotProgressSummary {
            total_rows,
            done_rows,
            total_bytes,
            done_bytes,
            eta_secs: Some(0),
            eta_basis: Some(if total_bytes > 0 { "bytes" } else { "rows" }.to_string()),
            per_table_eta_secs,
            per_table_done_bytes,
        };
    }

    // Do not emit ETA before snapshot actually starts writing rows in THIS session.
    if !session.started || session.session_rows_written == 0 {
        return SnapshotProgressSummary {
            total_rows,
            done_rows,
            total_bytes,
            done_bytes,
            eta_secs: None,
            eta_basis: if total_bytes > 0 {
                Some("bytes".to_string())
            } else if total_rows > 0 {
                Some("rows".to_string())
            } else {
                None
            },
            per_table_eta_secs,
            per_table_done_bytes,
        };
    }

    let session_delta_bytes = done_bytes.saturating_sub(session.baseline_done_bytes);
    let session_delta_rows = done_rows.saturating_sub(session.baseline_done_rows);

    // Prefer source data_length byte rate (unit-matched) ONLY when incomplete tables actually
    // contribute remaining bytes (>0); otherwise fall back to row rate so missing `data_length`
    // on pending tables never emits a bogus 1-second ETA.
    let rem_bytes = total_bytes.saturating_sub(done_bytes);
    let (eta_secs, eta_basis) = if total_bytes > 0 && done_bytes > 0 && rem_bytes > 0 {
        let rate_bps = if throughput.work_bytes_per_sec >= 1024.0 {
            throughput.work_bytes_per_sec
        } else if session.elapsed_secs >= 3.0 && session_delta_bytes > 0 {
            session_delta_bytes as f64 / session.elapsed_secs
        } else {
            0.0
        };
        if rate_bps >= 1024.0 {
            let secs = ((rem_bytes as f64) / rate_bps).round().clamp(1.0, MAX_ETA_SECS as f64) as u64;
            (Some(secs), Some("bytes".to_string()))
        } else if total_rows > 0 && throughput.rows_per_sec >= 1.0 {
            // Fallback to row rate when active table has data_length=0 (e.g. stats missing)
            let rem_rows = total_rows.saturating_sub(done_rows);
            let secs = ((rem_rows as f64) / throughput.rows_per_sec)
                .round()
                .clamp(1.0, MAX_ETA_SECS as f64) as u64;
            (Some(secs), Some("rows".to_string()))
        } else {
            (None, Some("bytes".to_string()))
        }
    } else if total_rows > 0 && done_rows > 0 {
        let rem_rows = total_rows.saturating_sub(done_rows);
        let rate_rps = if throughput.rows_per_sec >= 1.0 {
            throughput.rows_per_sec
        } else if session.elapsed_secs >= 3.0 && session_delta_rows > 0 {
            session_delta_rows as f64 / session.elapsed_secs
        } else {
            0.0
        };
        if rate_rps >= 1.0 {
            let secs = ((rem_rows as f64) / rate_rps).round().clamp(1.0, MAX_ETA_SECS as f64) as u64;
            (Some(secs), Some("rows".to_string()))
        } else {
            (None, Some("rows".to_string()))
        }
    } else {
        (None, None)
    };

    SnapshotProgressSummary {
        total_rows,
        done_rows,
        total_bytes,
        done_bytes,
        eta_secs,
        eta_basis,
        per_table_eta_secs,
        per_table_done_bytes,
    }
}

/// Computes estimated remaining seconds for an offline single-table sync run.
pub fn compute_offline_eta(
    total_rows: u64,
    done_rows: u64,
    rows_per_sec: f64,
    elapsed_secs: f64,
) -> Option<u64> {
    if total_rows == 0 || done_rows == 0 {
        return None;
    }
    if done_rows >= total_rows {
        return Some(0);
    }
    let eff_rps = if rows_per_sec >= 1.0 {
        rows_per_sec
    } else if elapsed_secs >= 3.0 {
        done_rows as f64 / elapsed_secs
    } else {
        return None;
    };
    let rem = total_rows.saturating_sub(done_rows) as f64;
    Some((rem / eff_rps).round().clamp(1.0, MAX_ETA_SECS as f64) as u64)
}

/// Sliding-window sink backpressure estimator based on the fraction of time spent
/// blocked in downstream flushes, combined with any failed-flush backlog restored into memory.
///
/// Unlike instantaneous `buffer_rows / sink_max_rows`, a normal full-batch flush that completes
/// in a few seconds stays low (e.g. 2s / 30s = 6.7%), whereas sustained slow writes or stalled
/// Stream Loads climb smoothly toward 100%.
#[derive(Debug, Clone)]
pub struct SinkBackpressureWindow {
    window_ms: i64,
    in_flight_depth: usize,
    in_flight_start_ms: Option<i64>,
    completed: VecDeque<(i64, i64)>,
    failed_backlog_pct_x10: u64,
}

impl SinkBackpressureWindow {
    pub fn new(window_secs: u64) -> Self {
        Self {
            window_ms: (window_secs.max(10) as i64) * 1000,
            in_flight_depth: 0,
            in_flight_start_ms: None,
            completed: VecDeque::with_capacity(32),
            failed_backlog_pct_x10: 0,
        }
    }

    pub fn reset(&mut self) {
        self.in_flight_depth = 0;
        self.in_flight_start_ms = None;
        self.completed.clear();
        self.failed_backlog_pct_x10 = 0;
    }

    pub fn begin_flush(&mut self, now_ms: i64) {
        if self.in_flight_depth == 0 {
            self.in_flight_start_ms = Some(now_ms);
        }
        self.in_flight_depth += 1;
    }

    pub fn end_flush(&mut self, now_ms: i64, failed_backlog_pct_x10: u64) {
        self.failed_backlog_pct_x10 = failed_backlog_pct_x10.min(1000);
        if self.in_flight_depth == 0 {
            return;
        }
        self.in_flight_depth -= 1;
        if self.in_flight_depth == 0 {
            if let Some(start_ms) = self.in_flight_start_ms.take() {
                if now_ms > start_ms {
                    if let Some(last) = self.completed.back_mut() {
                        if last.1 >= start_ms {
                            last.1 = last.1.max(now_ms);
                        } else {
                            self.completed.push_back((start_ms, now_ms));
                        }
                    } else {
                        self.completed.push_back((start_ms, now_ms));
                    }
                }
            }
            self.prune(now_ms);
        }
    }

    pub fn current_pct_x10(&mut self, now_ms: i64) -> u64 {
        self.prune(now_ms);
        let cutoff = now_ms - self.window_ms;
        let mut busy_ms: i64 = 0;
        for &(start, end) in &self.completed {
            let cs = start.max(cutoff);
            let ce = end.min(now_ms);
            if ce > cs {
                busy_ms = busy_ms.saturating_add(ce - cs);
            }
        }
        if let Some(start) = self.in_flight_start_ms {
            let cs = start.max(cutoff);
            if now_ms > cs {
                busy_ms = busy_ms.saturating_add(now_ms - cs);
            }
        }
        let busy_pct_x10 = ((busy_ms.clamp(0, self.window_ms) as u64).saturating_mul(1000)
            / (self.window_ms as u64))
            .min(1000);
        busy_pct_x10.max(self.failed_backlog_pct_x10).min(1000)
    }

    fn prune(&mut self, now_ms: i64) {
        let cutoff = now_ms - self.window_ms;
        while let Some(&(_, end)) = self.completed.front() {
            if end <= cutoff {
                self.completed.pop_front();
            } else {
                break;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustcdc_protocol::{TableCheckpointState, TaskPhase};

    #[test]
    fn lag_tracker_detects_caught_up_draining_steady_and_growing() {
        // 1. Caught up
        let t0 = LagCatchupTracker::new(120);
        let est0 = t0.estimate(2_000, Some(1024));
        assert_eq!(est0.lag_trend, "caught_up");
        assert_eq!(est0.catchup_eta_secs, Some(0));

        // 2. Draining: lag shrinks from 600s -> 420s over 60s => drain_rate = 3.0 s/s => ETA = 140s
        let mut t1 = LagCatchupTracker::new(120);
        for i in 0..=6 {
            t1.record(i * 10_000, (600 - i * 30) * 1000, None, (i as u64) * 5_000_000);
        }
        let est1 = t1.estimate(420_000, None);
        assert_eq!(est1.lag_trend, "draining");
        assert!((est1.lag_drain_rate.unwrap() - 3.0).abs() < 0.05);
        assert_eq!(est1.catchup_eta_secs, Some(140));

        // 3. Draining with binlog backlog calibration
        let mut t2 = LagCatchupTracker::new(120);
        // Backlog shrinks 120MB -> 60MB over 60s (1 MB/s net drain => byte ETA = 60s),
        // consumer reads 1.5 MB/s (15MB per 10s) => source produce rate = 0.5 MB/s,
        // lag shrinks 300s -> 240s over 60s (1 s/s => lag ETA = 240s, damped to 2*60=120s).
        // Combined = 0.75*60 + 0.25*120 = 75s.
        for i in 0..=6 {
            let backlog = (120 - i * 10) as u64 * 1_000_000;
            t2.record(i * 10_000, (300 - i * 10) * 1000, Some(backlog), (i as u64) * 15_000_000);
        }
        let est2 = t2.estimate(240_000, Some(60_000_000));
        assert_eq!(est2.lag_trend, "draining");
        assert!((est2.catchup_eta_secs.unwrap() as i64 - 75).abs() <= 2);
        assert!((est2.binlog_consume_bps.unwrap() - 1_500_000.0).abs() < 1_000.0);
        assert!((est2.binlog_produce_bps.unwrap() - 500_000.0).abs() < 1_000.0);

        // 3b. Dense traffic burst: lag barely shrinks (0.5 s/s => lag_eta = 4132s) or even grows
        // temporarily inside a long tx, while genuine 10s backlog probes show steady 10 MB/s drain
        // with 1.3 GB left (byte_eta = 130s). Must NOT explode to 29 minutes or false "growing"!
        let mut t_burst = LagCatchupTracker::new(90);
        // Fresh probes only at 0s, 10s, 20s, 30s; intermediate 5s ticks pass None.
        let mut read_b = 0u64;
        for step in 0..=6 {
            let wall_ms = step * 5_000;
            let lag_ms = (2081 - step * 2 - (step % 2)) * 1000; // ~0.5 s/s slow lag drain
            let probe = if step % 2 == 0 {
                Some(1_600_000_000u64 - (step as u64 / 2) * 100_000_000u64)
            } else {
                None
            };
            t_burst.record(wall_ms, lag_ms, probe, read_b);
            // Simulate duplicate checkpoint report 80ms later: must be coalesced without skewing OLS.
            t_burst.record(wall_ms + 80, lag_ms, None, read_b);
            read_b += 55_000_000;
        }
        let est_burst = t_burst.estimate(2_066_000, Some(1_300_000_000));
        assert_eq!(est_burst.lag_trend, "draining");
        // byte_eta = 130s, damped lag_eta = 260s => combined ~163s (not 1700s!)
        let eta_burst = est_burst.catchup_eta_secs.unwrap();
        assert!((150..=175).contains(&eta_burst), "expected ~163s, got {}", eta_burst);

        // 3c. Long transaction where event_ts_ms is pinned (lag grows +1 s/s) while physical backlog
        // actively shrinks 10 MB/s: must remain "draining" using byte_eta instead of false "growing".
        let mut t_long_tx = LagCatchupTracker::new(90);
        for i in 0..=3 {
            t_long_tx.record(
                i * 10_000,
                (1800 + i * 10) * 1000,
                Some(1_000_000_000 - (i as u64) * 100_000_000),
                (i as u64) * 110_000_000,
            );
        }
        let est_ltx = t_long_tx.estimate(1_830_000, Some(700_000_000));
        assert_eq!(est_ltx.lag_trend, "draining");
        assert!((est_ltx.catchup_eta_secs.unwrap() as i64 - 70).abs() <= 2);

        // 4. Growing: lag expands 100s -> 160s over 60s => drain_rate = -1.0 s/s
        let mut t3 = LagCatchupTracker::new(120);
        for i in 0..=6 {
            t3.record(i * 10_000, (100 + i * 10) * 1000, None, 0);
        }
        let est3 = t3.estimate(160_000, None);
        assert_eq!(est3.lag_trend, "growing");
        assert!(est3.lag_drain_rate.unwrap() < -0.9);
        assert_eq!(est3.catchup_eta_secs, None);

        // 5. Steady: lag stays ~120s over 60s
        let mut t4 = LagCatchupTracker::new(120);
        for i in 0..=6 {
            t4.record(i * 10_000, 120_000, None, 0);
        }
        let est4 = t4.estimate(120_000, None);
        assert_eq!(est4.lag_trend, "steady");
        assert_eq!(est4.catchup_eta_secs, None);
    }

    #[test]
    fn snapshot_eta_uses_unit_consistent_bytes_and_per_table_chunks() {
        let mut cp = CheckpointState::new(1, 1);
        cp.phase = TaskPhase::Snapshot;
        cp.tables.insert(
            "db.done_tbl".into(),
            TableCheckpointState {
                source_db: "db".into(),
                source_table: "done_tbl".into(),
                target_db: "ods".into(),
                target_table: "done_tbl".into(),
                stage: TableStage::Streaming,
                completed_chunks: vec![],
                total_chunks: 1,
                snapshot_plan: None,
                snapshot_low_watermark: None,
                snapshot_high_watermark: None,
                snapshot_total_rows: 1_000_000,
                snapshot_done_rows: 1_000_000,
                snapshot_total_bytes: 100_000_000,
                snapshot_done_bytes: 100_000_000,
                inc_rows: 0,
                schema_version: 1,
                ..Default::default()
            },
        );
        cp.tables.insert(
            "db.active_tbl".into(),
            TableCheckpointState {
                source_db: "db".into(),
                source_table: "active_tbl".into(),
                target_db: "ods".into(),
                target_table: "active_tbl".into(),
                stage: TableStage::Snapshotting,
                completed_chunks: vec![0, 1, 2, 3],
                total_chunks: 10,
                snapshot_plan: None,
                snapshot_low_watermark: None,
                snapshot_high_watermark: None,
                snapshot_total_rows: 100_000,
                snapshot_done_rows: 40_000,
                snapshot_total_bytes: 200_000_000,
                snapshot_done_bytes: 0,
                inc_rows: 0,
                schema_version: 1,
                ..Default::default()
            },
        );
        cp.tables.insert(
            "db.pending_tbl".into(),
            TableCheckpointState {
                source_db: "db".into(),
                source_table: "pending_tbl".into(),
                target_db: "ods".into(),
                target_table: "pending_tbl".into(),
                stage: TableStage::PendingSnapshot,
                completed_chunks: vec![],
                total_chunks: 0,
                snapshot_plan: None,
                snapshot_low_watermark: None,
                snapshot_high_watermark: None,
                snapshot_total_rows: 500_000,
                snapshot_done_rows: 0,
                snapshot_total_bytes: 300_000_000,
                snapshot_done_bytes: 0,
                inc_rows: 0,
                schema_version: 1,
                ..Default::default()
            },
        );

        let mut table_sessions = HashMap::new();
        table_sessions.insert(
            "db.active_tbl".into(),
            TableSessionProgress {
                elapsed_secs: 40.0,
                initial_completed_chunks: 0,
                initial_done_rows: 0,
            },
        );
        // Total bytes = 600MB, done = 100MB + 0.4*200MB = 180MB, rem = 420MB
        // At 10 MB/s => global ETA = 42s; active_tbl 4/10 chunks in 40s => per-table ETA = 60s
        let summary = compute_snapshot_progress(
            &cp,
            &table_sessions,
            ThroughputSnapshot {
                rows_per_sec: 10_000.0,
                bytes_per_sec: 15_000_000.0,
                work_bytes_per_sec: 10_000_000.0,
            },
            SnapshotSessionBaseline {
                started: true,
                elapsed_secs: 40.0,
                baseline_done_rows: 0,
                baseline_done_bytes: 0,
                session_rows_written: 1_040_000,
            },
        );
        assert_eq!(summary.total_bytes, 600_000_000);
        assert_eq!(summary.done_bytes, 180_000_000);
        assert_eq!(summary.per_table_done_bytes.get("db.active_tbl"), Some(&80_000_000));
        assert_eq!(summary.eta_basis.as_deref(), Some("bytes"));
        assert_eq!(summary.eta_secs, Some(42));
        assert_eq!(summary.per_table_eta_secs.get("db.active_tbl"), Some(&60));

        // Resume safety: immediately after restart (0 rows written in this session, 180MB already done
        // from prior runs), ETA must be None instead of dividing historical 180MB by elapsed_secs!
        let resumed_zero = compute_snapshot_progress(
            &cp,
            &table_sessions,
            ThroughputSnapshot::default(),
            SnapshotSessionBaseline {
                started: true,
                elapsed_secs: 20.0,
                baseline_done_rows: 1_040_000,
                baseline_done_bytes: 180_000_000,
                session_rows_written: 0,
            },
        );
        assert_eq!(resumed_zero.eta_secs, None);

        // Resume per-table safety: if 2 of 4 chunks were already done before restart, only 2 chunks
        // finished in 40s => remaining 6 chunks should take 120s (not 60s).
        let mut resumed_tbl = HashMap::new();
        resumed_tbl.insert(
            "db.active_tbl".into(),
            TableSessionProgress {
                elapsed_secs: 40.0,
                initial_completed_chunks: 2,
                initial_done_rows: 20_000,
            },
        );
        let resumed_active = compute_snapshot_progress(
            &cp,
            &resumed_tbl,
            ThroughputSnapshot {
                rows_per_sec: 500.0,
                bytes_per_sec: 1_000_000.0,
                work_bytes_per_sec: 1_000_000.0,
            },
            SnapshotSessionBaseline {
                started: true,
                elapsed_secs: 40.0,
                baseline_done_rows: 1_020_000,
                baseline_done_bytes: 140_000_000,
                session_rows_written: 20_000,
            },
        );
        assert_eq!(resumed_active.per_table_eta_secs.get("db.active_tbl"), Some(&120));
    }

    #[test]
    fn per_table_done_bytes_uses_chunk_ratio_when_rows_exceed_estimate() {
        let mut cp = CheckpointState::new(1, 1);
        cp.tables.insert(
            "crm_core.cc_call_record".into(),
            TableCheckpointState {
                source_db: "crm_core".into(),
                source_table: "cc_call_record".into(),
                target_db: "ods_crm".into(),
                target_table: "cc_call_record".into(),
                stage: TableStage::Snapshotting,
                completed_chunks: (0..50).collect(),
                total_chunks: 200,
                snapshot_total_rows: 46_800_000,
                snapshot_done_rows: 55_000_000,
                snapshot_total_bytes: 16_600_000_000,
                snapshot_done_bytes: 0,
                schema_version: 1,
                ..Default::default()
            },
        );
        let summary = compute_snapshot_progress(
            &cp,
            &HashMap::new(),
            ThroughputSnapshot::default(),
            SnapshotSessionBaseline::default(),
        );
        // 50 / 200 chunks = 25% of 16.6 GB = 4.15 GB (must NOT jump to 99% or 100%)
        assert_eq!(
            summary.per_table_done_bytes.get("crm_core.cc_call_record"),
            Some(&4_150_000_000)
        );
        assert_eq!(summary.done_bytes, 4_150_000_000);

        // Even after all chunks finish during catch-up (stage still Snapshotting), clamp at 99%.
        cp.tables
            .get_mut("crm_core.cc_call_record")
            .unwrap()
            .completed_chunks = (0..200).collect();
        let catchup_summary = compute_snapshot_progress(
            &cp,
            &HashMap::new(),
            ThroughputSnapshot::default(),
            SnapshotSessionBaseline::default(),
        );
        assert_eq!(
            catchup_summary.per_table_done_bytes.get("crm_core.cc_call_record"),
            Some(&16_434_000_000)
        );
    }

    #[test]
    fn offline_eta_computes_remaining_seconds() {
        assert_eq!(compute_offline_eta(1_000_000, 250_000, 25_000.0, 10.0), Some(30));
        assert_eq!(compute_offline_eta(1_000_000, 1_000_000, 25_000.0, 40.0), Some(0));
        assert_eq!(compute_offline_eta(0, 1000, 100.0, 10.0), None);
    }

    #[test]
    fn sink_backpressure_window_filters_normal_bursts_and_catches_sustained_stalls() {
        let mut w = SinkBackpressureWindow::new(30);
        assert_eq!(w.current_pct_x10(0), 0);

        // 1. Single normal 50k-row flush finishing in 2s stays low (2s / 30s = 6.6%) and decays to 0
        w.begin_flush(10_000);
        assert_eq!(w.current_pct_x10(11_000), 33);
        w.end_flush(12_000, 0);
        assert_eq!(w.current_pct_x10(12_000), 66);
        assert_eq!(w.current_pct_x10(42_000), 0);

        // 2. Healthy high throughput (1.6s read + 0.4s flush every 2s) stays around 20%
        w.reset();
        for i in 0..15 {
            let start = i * 2_000 + 1_600;
            w.begin_flush(start);
            w.end_flush(start + 400, 0);
        }
        assert_eq!(w.current_pct_x10(30_000), 200);

        // 3. Real slow sink (1s read + 9s flush every 10s) reports 90.0%
        w.reset();
        for i in 0..3 {
            let start = i * 10_000 + 1_000;
            w.begin_flush(start);
            w.end_flush(start + 9_000, 0);
        }
        assert_eq!(w.current_pct_x10(30_000), 900);

        // 4. Stalled in-flight flush climbs smoothly to 100% without waiting for end_flush
        w.reset();
        w.begin_flush(100_000);
        assert_eq!(w.current_pct_x10(118_000), 600);
        assert_eq!(w.current_pct_x10(126_000), 866);
        assert_eq!(w.current_pct_x10(135_000), 1000);

        // 5. Nested begin/end does not double-count; failed backlog takes effect & clears on success
        w.reset();
        w.begin_flush(200_000);
        w.begin_flush(201_000);
        w.end_flush(202_000, 0);
        w.end_flush(203_000, 880);
        assert_eq!(w.current_pct_x10(203_000), 880);
        w.begin_flush(204_000);
        w.end_flush(205_000, 0);
        assert_eq!(w.current_pct_x10(205_000), 133);
    }
}
