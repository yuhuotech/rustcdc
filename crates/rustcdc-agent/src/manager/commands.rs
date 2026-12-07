use super::dedup::{CommandDedupState, HandledCommandStore, InFlightCommandGuard};
use super::lifecycle::{spawn_worker_process, stop_worker_process, wait_for_pending_stop};
use super::reconcile::execute_reconcile_command;
use super::state::{
    count_occupied_slots, pace_worker_spawn, stop_command_matches_worker,
    take_matching_pending_spawned, worker_key, ManagedWorker, PendingSpawnedQueue,
    StartingWorkerGuard, StartingWorkersMap, StoppingWorkersGuard, StoppingWorkersMap,
};
use super::{dynamic_command_dir_path, ManagerConfig};
use anyhow::{anyhow, Result};
use chrono::Utc;
use std::collections::HashMap;
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};
use tokio::sync::{watch, Mutex as TokioMutex, Semaphore};
use tracing::{error, info, warn};
use rustcdc_engine::ControlPlaneClient;
use rustcdc_protocol::{
    CommandAckRequest, CommandType, EffectiveAdvancedParams, NodeCommand, SyncMode, TaskRuntimeSpec,
};

#[allow(clippy::too_many_arguments)]
pub(super) async fn handle_node_command(
    cmd: NodeCommand,
    api: &ControlPlaneClient,
    cfg: &ManagerConfig,
    workers: &mut HashMap<(i64, i64), ManagedWorker>,
    stopping_workers: &StoppingWorkersMap,
    starting_workers: &StartingWorkersMap,
    pending_spawned: &PendingSpawnedQueue,
    handled_cmds: &Arc<StdMutex<HandledCommandStore>>,
    bg_cmd_sem: &Arc<Semaphore>,
    spawn_pacer: &Arc<TokioMutex<Option<Instant>>>,
) {
    info!(
        "Processing control command id={} type={:?} task_id={:?} run_id={:?}",
        cmd.command_id, cmd.command_type, cmd.task_id, cmd.run_id
    );
    let command_id = cmd.command_id;

    // Idempotent deduplication for redelivered & in-flight commands (P1-2)
    let dedup_state = handled_cmds
        .lock()
        .map(|mut s| s.begin(command_id))
        .unwrap_or(CommandDedupState::Proceed);
    match dedup_state {
        CommandDedupState::AlreadyDone(prev_ack) => {
            info!(
                "Command id={} already executed locally (status={}); re-sending cached ACK without side effects",
                command_id, prev_ack.status
            );
            let _ = api.ack_command(command_id, &prev_ack).await;
            return;
        }
        CommandDedupState::InFlight => {
            info!(
                "Command id={} is already executing in-flight; skipping redelivery",
                command_id
            );
            return;
        }
        CommandDedupState::Proceed => {}
    }

    let guard = InFlightCommandGuard::new(handled_cmds.clone(), command_id);

    // Offload long-running / external-IO commands (Reconcile & TestConnection) to background
    // tasks AND immediately send `acked` so the control plane's 30s unacked redelivery never fires.
    if matches!(
        cmd.command_type,
        CommandType::Reconcile | CommandType::TestConnection
    ) {
        let _ = api
            .ack_command(
                command_id,
                &CommandAckRequest {
                    status: "acked".to_string(),
                    message: Some("accepted for background execution".to_string()),
                    result: None,
                },
            )
            .await;
        let api_bg = api.clone();
        let sem_bg = bg_cmd_sem.clone();
        tokio::spawn(async move {
            let guard = guard;
            let Ok(_permit) = sem_bg.acquire_owned().await else {
                return;
            };
            let res = match cmd.command_type {
                CommandType::Reconcile => execute_reconcile_command(cmd, &api_bg).await,
                CommandType::TestConnection => execute_test_connection_command(cmd, &api_bg).await,
                _ => unreachable!(),
            };
            let ack = match res {
                Ok(val) => CommandAckRequest {
                    status: "done".to_string(),
                    message: None,
                    result: Some(val),
                },
                Err(err) => {
                    error!("Background command id={} failed: {}", command_id, err);
                    CommandAckRequest {
                        status: "failed".to_string(),
                        message: Some(err.to_string()),
                        result: None,
                    }
                }
            };
            guard.record(ack.clone());
            let _ = api_bg.ack_command(command_id, &ack).await;
        });
        return;
    }

    // Offload Pause/Stop graceful drains to concurrent background tasks after synchronously
    // detaching matching workers so batches of Stop commands never stall Manager heartbeats.
    // Also await any already in-flight `stopping_workers` or `starting_workers` for the same task
    // before sending `ack=done` so two-phase node_drain NEVER triggers split-brain double-writes.
    if matches!(cmd.command_type, CommandType::Pause | CommandType::Stop) {
        let mut detached: Vec<((i64, i64), ManagedWorker)> = Vec::new();
        let mut existing_stop_rxs: Vec<watch::Receiver<bool>> = Vec::new();
        let mut existing_start_rxs: Vec<watch::Receiver<bool>> = Vec::new();
        let cmd_task_id = cmd.task_id;
        let cmd_run_id = cmd.run_id;
        if let Some(task_id) = cmd_task_id {
            let matching_keys: Vec<(i64, i64)> = workers
                .iter()
                .filter(|(_, w)| {
                    stop_command_matches_worker(w.task_id, w.run_id, task_id, cmd_run_id)
                })
                .map(|(k, _)| *k)
                .collect();
            for k in matching_keys {
                if let Some(mut w) = workers.remove(&k) {
                    w.intentionally_stopped = true;
                    detached.push((k, w));
                }
            }
            {
                let smap = stopping_workers.lock().unwrap_or_else(|e| e.into_inner());
                for (k, (w_run_id, rx)) in smap.iter() {
                    if stop_command_matches_worker(k.0, *w_run_id, task_id, cmd_run_id) {
                        existing_stop_rxs.push(rx.clone());
                    }
                }
            }
            {
                // Atomically cancel matching in-flight Starts AND drain any already-committed
                // pending_spawned workers under the `starting_workers -> pending_spawned` lock order
                // so no freshly spawned worker can escape a concurrent Stop/Pause (CORE-P0-3).
                let stmap = starting_workers.lock().unwrap_or_else(|e| e.into_inner());
                for (k, (w_run_id, rx, cancel_flag)) in stmap.iter() {
                    if stop_command_matches_worker(k.0, *w_run_id, task_id, cmd_run_id) {
                        cancel_flag.store(true, Ordering::Release);
                        existing_start_rxs.push(rx.clone());
                    }
                }
                detached.extend(take_matching_pending_spawned(
                    pending_spawned,
                    task_id,
                    cmd_run_id,
                ));
            }
        }
        if detached.is_empty() && existing_stop_rxs.is_empty() && existing_start_rxs.is_empty() {
            let ack = CommandAckRequest {
                status: "done".to_string(),
                message: None,
                result: Some(serde_json::json!({"stopped": true})),
            };
            guard.record(ack.clone());
            let _ = api.ack_command(command_id, &ack).await;
            return;
        }
        let mut stop_senders: Vec<((i64, i64), watch::Sender<bool>)> =
            Vec::with_capacity(detached.len());
        {
            let mut smap = stopping_workers.lock().unwrap_or_else(|e| e.into_inner());
            for (k, w) in &detached {
                let (tx, rx) = watch::channel(false);
                smap.insert(*k, (w.run_id, rx));
                stop_senders.push((*k, tx));
            }
        }
        let stop_guard = StoppingWorkersGuard::new(stopping_workers.clone(), stop_senders);
        let _ = api
            .ack_command(
                command_id,
                &CommandAckRequest {
                    status: "acked".to_string(),
                    message: Some(format!(
                        "stopping {} worker(s) (awaiting {} in-flight drain(s))",
                        detached.len(),
                        existing_stop_rxs.len() + existing_start_rxs.len()
                    )),
                    result: None,
                },
            )
            .await;
        let api_bg = api.clone();
        let wal_dir = cfg.wal_dir.clone();
        let pending_spawned_bg = pending_spawned.clone();
        tokio::spawn(async move {
            let guard = guard;
            let stop_guard = stop_guard;
            let stop_futs = detached.into_iter().map(|(_, mut w)| {
                let wd = wal_dir.clone();
                async move {
                    stop_worker_process(&mut w, &wd, false).await;
                }
            });
            futures::future::join_all(stop_futs).await;
            for mut rx in existing_stop_rxs {
                let _ = rx.wait_for(|&done| done).await;
            }
            for mut rx in existing_start_rxs {
                let _ = rx.wait_for(|&done| done).await;
            }
            // Final sweep of pending_spawned after all matching Starts settled, ensuring zero
            // freshly committed worker escapes before ACK done (CORE-P0-3).
            if let Some(tid) = cmd_task_id {
                let late = take_matching_pending_spawned(&pending_spawned_bg, tid, cmd_run_id);
                if !late.is_empty() {
                    let late_futs = late.into_iter().map(|(_, mut w)| {
                        let wd = wal_dir.clone();
                        async move {
                            stop_worker_process(&mut w, &wd, false).await;
                        }
                    });
                    futures::future::join_all(late_futs).await;
                }
            }
            stop_guard.finish();
            let ack = CommandAckRequest {
                status: "done".to_string(),
                message: None,
                result: Some(serde_json::json!({"stopped": true})),
            };
            guard.record(ack.clone());
            let _ = api_bg.ack_command(command_id, &ack).await;
        });
        return;
    }

    // Offload Start/Resume/Restart/RunOffline to background when replacing an active/stopping worker
    // or fetching bootstrap so slow graceful drains (up to 45s) NEVER stall Manager heartbeats (>60s).
    if matches!(
        cmd.command_type,
        CommandType::Start | CommandType::Resume | CommandType::Restart | CommandType::RunOffline
    ) {
        let (task_id, run_id) = match (cmd.task_id, cmd.run_id) {
            (Some(t), Some(r)) => (t, r),
            _ => {
                let ack = CommandAckRequest {
                    status: "failed".to_string(),
                    message: Some("missing task_id or run_id".to_string()),
                    result: None,
                };
                guard.record(ack.clone());
                let _ = api.ack_command(command_id, &ack).await;
                return;
            }
        };
        let anticipated_key = match cmd.command_type {
            CommandType::RunOffline => worker_key(SyncMode::Offline, task_id, run_id),
            _ => worker_key(SyncMode::Realtime, task_id, run_id),
        };
        let is_replacing = workers.contains_key(&anticipated_key)
            || stopping_workers
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .contains_key(&anticipated_key)
            || starting_workers
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .contains_key(&anticipated_key)
            || pending_spawned
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .iter()
                .any(|(k, _)| *k == anticipated_key);
        let occupied = count_occupied_slots(
            workers,
            stopping_workers,
            starting_workers,
            pending_spawned,
        );
        if !is_replacing && occupied >= cfg.max_slots {
            let ack = CommandAckRequest {
                status: "failed".to_string(),
                message: Some(format!(
                    "Node slot capacity reached ({}/{}) while starting task={} run={}",
                    occupied, cfg.max_slots, task_id, run_id
                )),
                result: None,
            };
            guard.record(ack.clone());
            let _ = api.ack_command(command_id, &ack).await;
            return;
        }

        // Synchronously detach any existing worker on this key (in active map OR pending_spawned)
        let mut detached_olds: Vec<ManagedWorker> = Vec::new();
        if let Some(mut w) = workers.remove(&anticipated_key) {
            w.intentionally_stopped = true;
            detached_olds.push(w);
        }
        let prev_start_rx = {
            let mut stmap = starting_workers.lock().unwrap_or_else(|e| e.into_inner());
            let prev = stmap.get(&anticipated_key).map(|(_, rx, cancel)| {
                cancel.store(true, Ordering::Release);
                rx.clone()
            });
            {
                let mut q = pending_spawned.lock().unwrap_or_else(|e| e.into_inner());
                let mut keep = Vec::with_capacity(q.len());
                for (k, mut w) in q.drain(..) {
                    if k == anticipated_key {
                        w.intentionally_stopped = true;
                        detached_olds.push(w);
                    } else {
                        keep.push((k, w));
                    }
                }
                *q = keep;
            }
            // Register new starting entry right after cancelling previous under the same lock
            let cancel_flag = Arc::new(AtomicBool::new(false));
            let (start_done_tx, start_done_rx) = watch::channel(false);
            stmap.insert(
                anticipated_key,
                (run_id, start_done_rx, cancel_flag.clone()),
            );
            (prev, cancel_flag, start_done_tx)
        };
        let (prev_start_rx, cancel_flag, start_done_tx) = prev_start_rx;
        let start_guard =
            StartingWorkerGuard::new(starting_workers.clone(), anticipated_key, start_done_tx);

        let old_stop_guard = if let Some(first_old) = detached_olds.first() {
            let (tx, rx) = watch::channel(false);
            stopping_workers
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(anticipated_key, (first_old.run_id, rx));
            Some(StoppingWorkersGuard::new(
                stopping_workers.clone(),
                vec![(anticipated_key, tx)],
            ))
        } else {
            None
        };

        let _ = api
            .ack_command(
                command_id,
                &CommandAckRequest {
                    status: "acked".to_string(),
                    message: Some(format!("starting task={} run={}", task_id, run_id)),
                    result: None,
                },
            )
            .await;

        let api_bg = api.clone();
        let cfg_bg = cfg.clone();
        let stopping_bg = stopping_workers.clone();
        let pending_spawned_bg = pending_spawned.clone();
        let pacer_bg = spawn_pacer.clone();
        tokio::spawn(async move {
            let guard = guard;
            let mut start_guard = start_guard;
            let res: Result<serde_json::Value> = async {
                if !detached_olds.is_empty() {
                    let stop_futs = detached_olds.into_iter().map(|mut old_w| {
                        let wd = cfg_bg.wal_dir.clone();
                        async move {
                            stop_worker_process(&mut old_w, &wd, false).await;
                        }
                    });
                    futures::future::join_all(stop_futs).await;
                    if let Some(sg) = old_stop_guard {
                        sg.finish();
                    }
                } else {
                    wait_for_pending_stop(&stopping_bg, anticipated_key).await;
                }
                if let Some(mut prx) = prev_start_rx {
                    let _ = prx.wait_for(|&done| done).await;
                }
                if cancel_flag.load(Ordering::Acquire) {
                    return Ok(serde_json::json!({"cancelled_before_start": true}));
                }

                pace_worker_spawn(&pacer_bg).await;
                if cancel_flag.load(Ordering::Acquire) {
                    return Ok(serde_json::json!({"cancelled_before_start": true}));
                }
                let mut payload = api_bg.fetch_bootstrap(task_id, run_id).await?;
                let key = worker_key(payload.sync_mode, task_id, run_id);
                if key != anticipated_key {
                    wait_for_pending_stop(&stopping_bg, key).await;
                }
                if cancel_flag.load(Ordering::Acquire) {
                    return Ok(serde_json::json!({"cancelled_before_start": true}));
                }
                payload.api_base_url = cfg_bg.api_url.clone();
                payload.wal_dir = cfg_bg.wal_dir.to_string_lossy().to_string();
                let (child, pid) = spawn_worker_process(&payload, &cfg_bg.wal_dir).await?;
                let max_restarts = match &payload.spec {
                    TaskRuntimeSpec::Realtime { config, .. } => {
                        config.runtime.max_restart_attempts
                    }
                    TaskRuntimeSpec::Offline { .. } => 0,
                };
                let managed = ManagedWorker {
                    task_id,
                    run_id,
                    fencing_token: payload.fencing_token,
                    sync_mode: payload.sync_mode,
                    max_restarts,
                    restart_count: 0,
                    started_at: Instant::now(),
                    crash_times: Vec::new(),
                    backoff_secs: 5,
                    next_restart_at: None,
                    intentionally_stopped: false,
                    bootstrap: payload,
                    child: Some(child),
                    pid,
                };
                match start_guard.commit_spawned(&cancel_flag, &pending_spawned_bg, key, managed) {
                    None => Ok(serde_json::json!({"pid": pid})),
                    Some(mut cancelled_worker) => {
                        cancelled_worker.intentionally_stopped = true;
                        stop_worker_process(&mut cancelled_worker, &cfg_bg.wal_dir, false).await;
                        Ok(serde_json::json!({"cancelled_after_spawn": true}))
                    }
                }
            }
            .await;

            // Ensure starting_workers entry is released before sending final ACK
            drop(start_guard);
            let ack = match res {
                Ok(val) => CommandAckRequest {
                    status: "done".to_string(),
                    message: None,
                    result: Some(val),
                },
                Err(err) => {
                    error!("Start command id={} failed: {}", command_id, err);
                    CommandAckRequest {
                        status: "failed".to_string(),
                        message: Some(err.to_string()),
                        result: None,
                    }
                }
            };
            guard.record(ack.clone());
            let _ = api_bg.ack_command(command_id, &ack).await;
        });
        return;
    }

    if cmd.command_type == CommandType::ReloadTables {
        match queue_reload_tables_file(&cmd, cfg) {
            Ok(final_path) => {
                // ACK `acked` immediately once queued on disk, then confirm `done` only AFTER the
                // worker unlinks the file (meaning it has durably persisted/processed the op).
                // If this node crashes/fails over beforehand, control plane sees `acked` and replays!
                let _ = api
                    .ack_command(
                        command_id,
                        &CommandAckRequest {
                            status: "acked".to_string(),
                            message: Some("queued dynamic table reload; awaiting worker persistence".to_string()),
                            result: Some(serde_json::json!({"queued_dynamic_reload": true})),
                        },
                    )
                    .await;
                let api_bg = api.clone();
                tokio::spawn(async move {
                    let guard = guard;
                    let deadline = Instant::now() + Duration::from_secs(150);
                    while final_path.exists() && Instant::now() < deadline {
                        tokio::time::sleep(Duration::from_secs(1)).await;
                    }
                    if !final_path.exists() {
                        let ack = CommandAckRequest {
                            status: "done".to_string(),
                            message: None,
                            result: Some(serde_json::json!({"queued_dynamic_reload": true, "consumed": true})),
                        };
                        guard.record(ack.clone());
                        let _ = api_bg.ack_command(command_id, &ack).await;
                    } else {
                        warn!(
                            "ReloadTables command id={} still unconsumed at {:?} after 150s; leaving acked for control-plane tracking",
                            command_id, final_path
                        );
                    }
                });
            }
            Err(err) => {
                error!("ReloadTables command id={} failed: {}", command_id, err);
                let ack = CommandAckRequest {
                    status: "failed".to_string(),
                    message: Some(err.to_string()),
                    result: None,
                };
                guard.record(ack.clone());
                let _ = api.ack_command(command_id, &ack).await;
            }
        }
        return;
    }

    let res = execute_node_command(cmd, cfg).await;
    let ack = match res {
        Ok(val) => CommandAckRequest {
            status: "done".to_string(),
            message: None,
            result: Some(val),
        },
        Err(err) => {
            error!("Command id={} failed: {}", command_id, err);
            CommandAckRequest {
                status: "failed".to_string(),
                message: Some(err.to_string()),
                result: None,
            }
        }
    };
    guard.record(ack.clone());
    let _ = api.ack_command(command_id, &ack).await;
}

async fn execute_test_connection_command(
    cmd: NodeCommand,
    api: &ControlPlaneClient,
) -> Result<serde_json::Value> {
    let ds_id = cmd
        .payload
        .get("data_source_id")
        .and_then(|v| v.as_i64())
        .ok_or_else(|| anyhow!("missing data_source_id"))?;
    let ds = api.fetch_data_source(ds_id).await?;
    let adv = EffectiveAdvancedParams::default();
    let t0 = Instant::now();
    rustcdc_engine::test_data_source_connection(&ds, &adv).await?;
    let latency_ms = t0.elapsed().as_millis() as u64;
    Ok(serde_json::json!({
        "reachable": true,
        "latency_ms": latency_ms,
        "checked_at": Utc::now().to_rfc3339(),
    }))
}

pub(super) fn queue_reload_tables_file(cmd: &NodeCommand, cfg: &ManagerConfig) -> Result<PathBuf> {
    let task_id = cmd
        .task_id
        .ok_or_else(|| anyhow!("missing task_id for reload_tables"))?;
    let dyn_dir = dynamic_command_dir_path(&cfg.wal_dir, task_id);
    fs::create_dir_all(&dyn_dir)?;
    let file_stem = format!("{:020}_{}", cmd.command_id, uuid::Uuid::new_v4().simple());
    let tmp_path = dyn_dir.join(format!("{}.json.tmp", file_stem));
    let final_path = dyn_dir.join(format!("{}.json", file_stem));
    let content = serde_json::to_string(&cmd.payload)?;
    fs::write(&tmp_path, content.as_bytes())?;
    fs::rename(&tmp_path, &final_path)?;
    Ok(final_path)
}

async fn execute_node_command(
    cmd: NodeCommand,
    cfg: &ManagerConfig,
) -> Result<serde_json::Value> {
    match cmd.command_type {
        CommandType::Start | CommandType::Resume | CommandType::Restart | CommandType::RunOffline => {
            unreachable!("Start/Resume/Restart/RunOffline are handled asynchronously in handle_node_command")
        }
        CommandType::Pause | CommandType::Stop => {
            unreachable!("Pause and Stop are handled asynchronously in handle_node_command")
        }
        CommandType::ReloadTables => {
            let _ = queue_reload_tables_file(&cmd, cfg)?;
            Ok(serde_json::json!({"queued_dynamic_reload": true}))
        }
        CommandType::Reconcile | CommandType::TestConnection => {
            unreachable!("Reconcile and TestConnection are dispatched asynchronously")
        }
    }
}
