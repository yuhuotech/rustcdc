use super::lifecycle::stop_worker_process;
use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};
use tokio::process::Child;
use tokio::sync::{watch, Mutex as TokioMutex};
use rustcdc_protocol::{SyncMode, WorkerBootstrapPayload};

pub(super) struct ManagedWorker {
    pub(super) task_id: i64,
    pub(super) run_id: i64,
    pub(super) fencing_token: i64,
    pub(super) sync_mode: SyncMode,
    pub(super) max_restarts: i32,
    pub(super) restart_count: i32,
    pub(super) started_at: Instant,
    pub(super) crash_times: Vec<Instant>,
    pub(super) backoff_secs: u64,
    pub(super) next_restart_at: Option<Instant>,
    pub(super) intentionally_stopped: bool,
    pub(super) bootstrap: WorkerBootstrapPayload,
    pub(super) child: Option<Child>,
    pub(super) pid: u32,
}

pub(super) fn worker_key(sync_mode: SyncMode, task_id: i64, run_id: i64) -> (i64, i64) {
    match sync_mode {
        SyncMode::Realtime => (task_id, 0),
        SyncMode::Offline => (task_id, run_id),
    }
}

/// Checks whether a Pause/Stop command targets `worker` (enforcing `run_id` match for Realtime too
/// so a late Stop for an older run_id never kills a newly restarted worker).
pub(super) fn stop_command_matches_worker(
    worker_task_id: i64,
    worker_run_id: i64,
    cmd_task_id: i64,
    cmd_run_id: Option<i64>,
) -> bool {
    if worker_task_id != cmd_task_id {
        return false;
    }
    match cmd_run_id.filter(|rid| *rid > 0) {
        Some(target_run) => worker_run_id == target_run,
        None => true,
    }
}

/// Graceful worker drain/stop timeout before escalating to SIGKILL.
/// Defaults to 45s (matching systemd `TimeoutStopSec=60`), overridable via `RUSTCDC_DRAIN_TIMEOUT_SECS`.
pub(super) fn graceful_stop_timeout() -> Duration {
    let secs = std::env::var("RUSTCDC_DRAIN_TIMEOUT_SECS")
        .ok()
        .and_then(|s| s.trim().parse::<u64>().ok())
        .unwrap_or(120)
        .clamp(5, 300);
    Duration::from_secs(secs)
}

/// Staggered worker spawn pacing (default 250ms between spawns) so 15+ tasks resuming after a
/// rolling restart don't hammer MySQL/Doris/API in the exact same millisecond.
pub(super) async fn pace_worker_spawn(spawn_pacer: &Arc<TokioMutex<Option<Instant>>>) {
    let min_gap = Duration::from_millis(
        std::env::var("RUSTCDC_SPAWN_PACE_MS")
            .ok()
            .and_then(|s| s.trim().parse::<u64>().ok())
            .unwrap_or(250)
            .clamp(0, 5_000),
    );
    if min_gap.is_zero() {
        return;
    }
    let mut last = spawn_pacer.lock().await;
    if let Some(prev) = *last {
        let elapsed = prev.elapsed();
        if elapsed < min_gap {
            tokio::time::sleep(min_gap - elapsed).await;
        }
    }
    *last = Some(Instant::now());
}

/// Maps worker key `(task_id, key_run_id)` -> `(actual_run_id, done_watch_rx)`.
/// Using `std::sync::Mutex` (never held across `.await`) enables synchronous RAII cleanup guards
/// even when background tasks panic or are cancelled.
pub(super) type StoppingWorkersMap = Arc<StdMutex<HashMap<(i64, i64), (i64, watch::Receiver<bool>)>>>;

/// Maps worker key `(task_id, key_run_id)` -> `(actual_run_id, done_watch_rx, cancel_flag)`.
pub(super) type StartingWorkersMap =
    Arc<StdMutex<HashMap<(i64, i64), (i64, watch::Receiver<bool>, Arc<AtomicBool>)>>>;

/// Lock-protected handoff queue for freshly spawned/rescheduled workers.
/// Lock order across shared maps is strictly: `stopping_workers` -> `starting_workers` -> `pending_spawned`.
pub(super) type PendingSpawnedQueue = Arc<StdMutex<Vec<((i64, i64), ManagedWorker)>>>;

/// RAII guard that removes `stopping_workers` entries and notifies waiters even on panic.
pub(super) struct StoppingWorkersGuard {
    map: StoppingWorkersMap,
    senders: Vec<((i64, i64), watch::Sender<bool>)>,
}

impl StoppingWorkersGuard {
    pub(super) fn new(map: StoppingWorkersMap, senders: Vec<((i64, i64), watch::Sender<bool>)>) -> Self {
        Self { map, senders }
    }

    pub(super) fn finish(self) {
        // Drop executes deterministic cleanup and sends `true` to all waiters.
    }
}

impl Drop for StoppingWorkersGuard {
    fn drop(&mut self) {
        let mut smap = self.map.lock().unwrap_or_else(|e| e.into_inner());
        for (k, tx) in self.senders.drain(..) {
            if smap
                .get(&k)
                .is_some_and(|(_, rx)| rx.same_channel(&tx.subscribe()))
            {
                smap.remove(&k);
            }
            let _ = tx.send(true);
        }
    }
}

/// RAII guard for an in-flight background Start / auto-restart task.
/// Guarantees atomic `cancel_flag` verification + enqueue into `pending_spawned` + removal from
/// `starting_workers`, eliminating the Start vs Stop/Pause TOCTOU race (CORE-P0-3).
pub(super) struct StartingWorkerGuard {
    map: StartingWorkersMap,
    key: (i64, i64),
    tx: Option<watch::Sender<bool>>,
}

impl StartingWorkerGuard {
    pub(super) fn new(map: StartingWorkersMap, key: (i64, i64), tx: watch::Sender<bool>) -> Self {
        Self {
            map,
            key,
            tx: Some(tx),
        }
    }

    /// Atomically checks `cancel_flag` under `starting_workers` lock, enqueues `managed` into
    /// `pending_spawned` if not cancelled, removes the starting entry, and notifies waiters.
    /// Returns `Some(managed)` if cancelled so the caller stops the freshly spawned worker;
    /// returns `None` when committed.
    pub(super) fn commit_spawned(
        &mut self,
        cancel_flag: &AtomicBool,
        pending_spawned: &PendingSpawnedQueue,
        spawn_key: (i64, i64),
        managed: ManagedWorker,
    ) -> Option<ManagedWorker> {
        let mut stmap = self.map.lock().unwrap_or_else(|e| e.into_inner());
        if cancel_flag.load(Ordering::Acquire) {
            return Some(managed);
        }
        {
            let mut q = pending_spawned.lock().unwrap_or_else(|e| e.into_inner());
            q.push((spawn_key, managed));
        }
        if let Some(tx) = self.tx.take() {
            if stmap
                .get(&self.key)
                .is_some_and(|(_, rx, _)| rx.same_channel(&tx.subscribe()))
            {
                stmap.remove(&self.key);
            }
            let _ = tx.send(true);
        }
        None
    }
}

impl Drop for StartingWorkerGuard {
    fn drop(&mut self) {
        if let Some(tx) = self.tx.take() {
            let mut stmap = self.map.lock().unwrap_or_else(|e| e.into_inner());
            if stmap
                .get(&self.key)
                .is_some_and(|(_, rx, _)| rx.same_channel(&tx.subscribe()))
            {
                stmap.remove(&self.key);
            }
            let _ = tx.send(true);
        }
    }
}

pub(super) fn take_matching_pending_spawned(
    pending_spawned: &PendingSpawnedQueue,
    task_id: i64,
    cmd_run_id: Option<i64>,
) -> Vec<((i64, i64), ManagedWorker)> {
    let mut q = pending_spawned.lock().unwrap_or_else(|e| e.into_inner());
    let mut matched = Vec::new();
    let mut keep = Vec::with_capacity(q.len());
    for (k, mut w) in q.drain(..) {
        if stop_command_matches_worker(w.task_id, w.run_id, task_id, cmd_run_id) {
            w.intentionally_stopped = true;
            matched.push((k, w));
        } else {
            keep.push((k, w));
        }
    }
    *q = keep;
    matched
}

pub(super) fn count_occupied_slots(
    workers: &HashMap<(i64, i64), ManagedWorker>,
    stopping_workers: &StoppingWorkersMap,
    starting_workers: &StartingWorkersMap,
    pending_spawned: &PendingSpawnedQueue,
) -> u32 {
    let mut keys: HashSet<(i64, i64)> = workers
        .iter()
        .filter(|(_, w)| w.child.is_some() || w.next_restart_at.is_some())
        .map(|(k, _)| *k)
        .collect();
    {
        let smap = stopping_workers.lock().unwrap_or_else(|e| e.into_inner());
        for k in smap.keys() {
            keys.insert(*k);
        }
    }
    {
        let stmap = starting_workers.lock().unwrap_or_else(|e| e.into_inner());
        for k in stmap.keys() {
            keys.insert(*k);
        }
    }
    {
        let q = pending_spawned.lock().unwrap_or_else(|e| e.into_inner());
        for (k, w) in q.iter() {
            if w.child.is_some() || w.next_restart_at.is_some() {
                keys.insert(*k);
            }
        }
    }
    keys.len() as u32
}

pub(super) async fn drain_spawned_workers(
    workers: &mut HashMap<(i64, i64), ManagedWorker>,
    pending_spawned: &PendingSpawnedQueue,
    wal_dir: &Path,
) {
    let incoming: Vec<((i64, i64), ManagedWorker)> = {
        let mut q = pending_spawned.lock().unwrap_or_else(|e| e.into_inner());
        std::mem::take(&mut *q)
    };
    for (k, w) in incoming {
        if let Some(mut prev) = workers.insert(k, w) {
            prev.intentionally_stopped = true;
            stop_worker_process(&mut prev, wal_dir, false).await;
        }
    }
}

pub(super) fn remaining_until(deadline_at: Instant, now: Instant) -> Duration {
    deadline_at.saturating_duration_since(now)
}
