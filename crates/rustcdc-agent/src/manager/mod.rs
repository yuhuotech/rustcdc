mod commands;
mod dedup;
mod lifecycle;
mod metrics;
mod reconcile;
mod state;

#[cfg(test)]
mod tests;

use anyhow::{Context, Result};
use commands::handle_node_command;
use dedup::HandledCommandStore;
use lifecycle::{
    gracefully_stop_all_workers, gracefully_stop_all_workers_with_timeout, reap_and_recover_workers,
};
use metrics::{detect_local_ip, HostCpuSampler, WorkerProcessSampler};
use state::{
    count_occupied_slots, drain_spawned_workers, graceful_stop_timeout, self_fence_cutoff,
    ManagedWorker, PendingSpawnedQueue, StartingWorkersMap, StoppingWorkersMap,
};
use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};
use sysinfo::{CpuRefreshKind, MemoryRefreshKind, RefreshKind, System};
use tokio::sync::{watch, Mutex as TokioMutex, Semaphore};
use tracing::{error, info, warn};
use rustcdc_engine::ControlPlaneClient;
use rustcdc_protocol::{HeartbeatRequest, NodeMaintenanceRequest, SyncMode, WorkerHeartbeatEntry};

#[derive(Debug, Clone)]
pub struct ManagerConfig {
    pub api_url: String,
    pub node_key: String,
    pub node_secret: String,
    pub max_slots: u32,
    pub wal_dir: PathBuf,
    pub heartbeat_interval_secs: u64,
}

/// Runs the single master supervisor daemon (`rustcdc agent`) that isolates each sync task
/// in its own child OS process (`rustcdc worker`), handles graceful pause/stop, crash auto-restart,
/// dynamic table reloads, and continuous heartbeat/metric reporting.
pub async fn run_manager(cfg: ManagerConfig) -> Result<()> {
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    tokio::spawn(async move {
        let _ = wait_shutdown_signal().await;
        info!("Manager received shutdown signal; draining child workers...");
        let _ = shutdown_tx.send(true);
    });
    run_manager_with_shutdown(cfg, shutdown_rx).await
}

pub async fn run_manager_with_shutdown(
    cfg: ManagerConfig,
    mut shutdown_rx: watch::Receiver<bool>,
) -> Result<()> {
    fs::create_dir_all(&cfg.wal_dir)
        .with_context(|| format!("failed to create WAL dir {:?}", cfg.wal_dir))?;

    let api = ControlPlaneClient::new(
        cfg.api_url.clone(),
        cfg.node_key.clone(),
        cfg.node_secret.clone(),
    )?;

    let host_name = hostname::get()
        .ok()
        .and_then(|h| h.into_string().ok())
        .unwrap_or_else(|| "unknown-host".to_string());
    let host_ip = detect_local_ip(Some(&cfg.api_url)).unwrap_or_else(|| "127.0.0.1".to_string());

    let mut sys = System::new_with_specifics(
        RefreshKind::new()
            .with_cpu(CpuRefreshKind::new().with_cpu_usage())
            .with_memory(MemoryRefreshKind::everything()),
    );
    let mut cpu_sampler = HostCpuSampler::new(&mut sys);
    let mut worker_sampler = WorkerProcessSampler::new();
    let mut workers: HashMap<(i64, i64), ManagedWorker> = HashMap::new();
    let stopping_workers: StoppingWorkersMap = Arc::new(StdMutex::new(HashMap::new()));
    let starting_workers: StartingWorkersMap = Arc::new(StdMutex::new(HashMap::new()));
    let pending_spawned: PendingSpawnedQueue = Arc::new(StdMutex::new(Vec::new()));
    let handled_cmds = Arc::new(StdMutex::new(HandledCommandStore::load(&cfg.wal_dir)));
    let mut last_cp_ok = Instant::now();
    let mut lease_ttl_secs: u64 = 75;
    let reconcile_sem = Arc::new(Semaphore::new(4));
    let test_conn_sem = Arc::new(Semaphore::new(4));
    let spawn_pacer: Arc<TokioMutex<Option<Instant>>> = Arc::new(TokioMutex::new(None));
    let manager_boot_id = uuid::Uuid::new_v4().simple().to_string();

    info!(
        "rustcdc agent manager started (node_key={}, boot_id={}, api={}, max_slots={}, wal_dir={:?})",
        cfg.node_key, manager_boot_id, cfg.api_url, cfg.max_slots, cfg.wal_dir
    );

    let tick_interval = Duration::from_secs(cfg.heartbeat_interval_secs.max(2));
    loop {
        drain_spawned_workers(&mut workers, &stopping_workers, &pending_spawned, &cfg.wal_dir);
        if *shutdown_rx.borrow() {
            // Notify control plane of planned in-place restart window BEFORE draining workers so
            // scheduler keeps pinned tasks on this node during the brief restart instead of
            // panic-migrating 15 whole-DB tasks to sibling nodes or firing false slot alerts.
            let maint_ttl = graceful_stop_timeout().as_secs().saturating_add(60).clamp(60, 600);
            let _ = tokio::time::timeout(
                Duration::from_secs(3),
                api.set_maintenance(&NodeMaintenanceRequest {
                    action: "enter_restart".to_string(),
                    ttl_secs: Some(maint_ttl),
                    reason: Some("manager_sigterm_restart".to_string()),
                    respect_rolling_lock: false,
                }),
            )
            .await;
            gracefully_stop_all_workers(
                &mut workers,
                &stopping_workers,
                &starting_workers,
                &pending_spawned,
                &cfg.wal_dir,
            )
            .await;
            info!("All child workers stopped cleanly; manager exiting.");
            return Ok(());
        }

        // 1. Reap exited workers and schedule exponential-backoff auto-restart for realtime crashes
        //    (all HTTP calls & respawns are offloaded to background tasks so heartbeats never stall)
        reap_and_recover_workers(
            &mut workers,
            &stopping_workers,
            &starting_workers,
            &pending_spawned,
            &cfg,
            &api,
        );

        // 2. Collect host & per-worker OS metrics (CPU, RSS MB)
        let cpu_usage = cpu_sampler.sample(&mut sys);
        sys.refresh_memory();
        let worker_pids: Vec<u32> = workers
            .values()
            .filter(|w| w.child.is_some() && w.pid > 0)
            .map(|w| w.pid)
            .collect();
        let worker_metrics = worker_sampler.sample(&mut sys, &worker_pids);

        let mem_total_mb = sys.total_memory() / (1024 * 1024);
        let mem_usage_mb = sys.used_memory() / (1024 * 1024);

        let mut worker_entries = Vec::new();
        for w in workers.values() {
            if w.child.is_some() {
                let (rss_mb, cpu_pct) = worker_metrics.get(&w.pid).copied().unwrap_or((0.0, 0.0));
                worker_entries.push(WorkerHeartbeatEntry {
                    task_id: w.task_id,
                    run_id: w.run_id,
                    fencing_token: w.fencing_token,
                    pid: w.pid,
                    status: "running".to_string(),
                    rss_mb,
                    cpu_pct,
                    rows_read: 0,
                    rows_written: 0,
                    bytes_written: 0,
                    dirty_rows: 0,
                    business_lag_ms: 0,
                    transport_lag_ms: 0,
                    backpressure_pct: 0.0,
                });
            }
        }
        // Count active, backoff-restarting, stopping, starting, and pending-spawned workers so the scheduler never oversubscribes slots
        let occupied_slots = count_occupied_slots(
            &workers,
            &stopping_workers,
            &starting_workers,
            &pending_spawned,
        );

        // 3. Send signed heartbeat & receive control commands
        let hb = HeartbeatRequest {
            hostname: host_name.clone(),
            host_ip: host_ip.clone(),
            version: env!("CARGO_PKG_VERSION").to_string(),
            max_slots: cfg.max_slots,
            used_slots: occupied_slots,
            cpu_usage,
            mem_usage_mb,
            mem_total_mb,
            boot_id: Some(manager_boot_id.clone()),
            workers: worker_entries,
        };

        let hb_started_at = Instant::now();
        match api.send_heartbeat(&hb).await {
            Ok(resp) => {
                last_cp_ok = hb_started_at;
                if resp.lease_ttl_secs >= 15 {
                    lease_ttl_secs = resp.lease_ttl_secs;
                }
                for cmd in resp.commands {
                    drain_spawned_workers(
                        &mut workers,
                        &stopping_workers,
                        &pending_spawned,
                        &cfg.wal_dir,
                    );
                    handle_node_command(
                        cmd,
                        &api,
                        &cfg,
                        &mut workers,
                        &stopping_workers,
                        &starting_workers,
                        &pending_spawned,
                        &handled_cmds,
                        &reconcile_sem,
                        &test_conn_sem,
                        &spawn_pacer,
                    )
                    .await;
                }
            }
            Err(e) => {
                let lease_cutoff = self_fence_cutoff(lease_ttl_secs);
                let current_occupied = count_occupied_slots(
                    &workers,
                    &stopping_workers,
                    &starting_workers,
                    &pending_spawned,
                );
                if current_occupied > 0 && last_cp_ok.elapsed() >= lease_cutoff {
                    error!(
                        "Control plane unreachable for {}s (>= local lease safety cutoff {}s): self-fencing and stopping all {} occupied worker slot(s) within 5s to prevent split-brain writes ({})",
                        last_cp_ok.elapsed().as_secs(),
                        lease_cutoff.as_secs(),
                        current_occupied,
                        e
                    );
                    gracefully_stop_all_workers_with_timeout(
                        &mut workers,
                        &stopping_workers,
                        &starting_workers,
                        &pending_spawned,
                        &cfg.wal_dir,
                        Duration::from_secs(5),
                    )
                    .await;
                } else {
                    warn!(
                        "Heartbeat to control plane failed ({}s since last ok; self-fence at {}s): {}",
                        last_cp_ok.elapsed().as_secs(),
                        lease_cutoff.as_secs(),
                        e
                    );
                }
            }
        }

        tokio::select! {
            _ = tokio::time::sleep(tick_interval) => {}
            _ = shutdown_rx.changed() => {}
        }
    }
}

pub fn stop_marker_path(wal_dir: &Path, task_id: i64) -> PathBuf {
    wal_dir.join(format!("task_{}.stop", task_id))
}

pub fn stop_marker_for_worker(
    wal_dir: &Path,
    _sync_mode: SyncMode,
    task_id: i64,
    run_id: i64,
) -> PathBuf {
    if run_id > 0 {
        wal_dir.join(format!("task_{}_run_{}.stop", task_id, run_id))
    } else {
        stop_marker_path(wal_dir, task_id)
    }
}

pub fn dynamic_command_file_path(wal_dir: &Path, task_id: i64) -> PathBuf {
    wal_dir.join(format!("task_{}.dyn.jsonl", task_id))
}

pub fn dynamic_command_dir_path(wal_dir: &Path, task_id: i64) -> PathBuf {
    wal_dir.join(format!("dyn_task_{}", task_id))
}

async fn wait_shutdown_signal() -> Result<()> {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut sigterm = signal(SignalKind::terminate())?;
        let mut sigint = signal(SignalKind::interrupt())?;
        tokio::select! {
            _ = sigterm.recv() => {}
            _ = sigint.recv() => {}
        }
        Ok(())
    }
    #[cfg(not(unix))]
    {
        tokio::signal::ctrl_c().await?;
        Ok(())
    }
}
