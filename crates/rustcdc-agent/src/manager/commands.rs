use super::dedup::{CommandDedupState, HandledCommandStore, InFlightCommandGuard};
use super::lifecycle::{spawn_worker_process, stop_worker_process, wait_for_pending_stop};
use super::reconcile::execute_reconcile_command;
use super::state::{
    count_occupied_slots, pace_worker_spawn, stop_command_matches_worker,
    take_matching_pending_spawned, worker_key, ManagedWorker, PendingSpawnedQueue,
    StartingWorkerEntry, StartingWorkerGuard, StartingWorkersMap, StoppingWorkerEntry,
    StoppingWorkersGuard, StoppingWorkersMap,
};
use super::{dynamic_command_dir_path, stop_marker_for_worker, stop_marker_path, ManagerConfig};
use anyhow::{anyhow, Result};
use chrono::Utc;
use std::collections::{BTreeMap, HashMap};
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

pub(super) const TEST_CONNECTION_TIMEOUT: Duration = Duration::from_secs(30);
const ORPHAN_STOP_GRACE_WAIT: Duration = Duration::from_millis(1200);
const RELOAD_TABLES_WAIT_TIMEOUT: Duration = Duration::from_secs(150);

/// Offloads control-plane command ACK HTTP calls so slow ACKs never starve heartbeats (AGT-08).
fn spawn_ack_command_bg(api: &ControlPlaneClient, command_id: i64, ack: CommandAckRequest) {
    let api_bg = api.clone();
    tokio::spawn(async move {
        let _ = api_bg.ack_command(command_id, &ack).await;
    });
}

/// Checks whether a realtime worker for `task_id` is currently active, scheduled for restart,
/// starting, or freshly committed into `pending_spawned` (AGT-15).
pub(super) fn has_active_or_starting_realtime_worker(
    task_id: i64,
    workers: &HashMap<(i64, i64), ManagedWorker>,
    starting_workers: &StartingWorkersMap,
    pending_spawned: &PendingSpawnedQueue,
) -> bool {
    let rt_key = worker_key(SyncMode::Realtime, task_id, 0);
    if workers
        .get(&rt_key)
        .is_some_and(|w| w.child.is_some() || w.next_restart_at.is_some())
    {
        return true;
    }
    if starting_workers
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .contains_key(&rt_key)
    {
        return true;
    }
    pending_spawned
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .iter()
        .any(|(k, w)| *k == rt_key && (w.child.is_some() || w.next_restart_at.is_some()))
}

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
    reconcile_sem: &Arc<Semaphore>,
    test_conn_sem: &Arc<Semaphore>,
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
            spawn_ack_command_bg(api, command_id, prev_ack);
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
    // tasks on separate semaphores with bounded timeouts (AGT-08, AGT-14).
    if matches!(
        cmd.command_type,
        CommandType::Reconcile | CommandType::TestConnection
    ) {
        spawn_ack_command_bg(
            api,
            command_id,
            CommandAckRequest {
                status: "acked".to_string(),
                message: Some("accepted for background execution".to_string()),
                result: None,
            },
        );
        let api_bg = api.clone();
        let sem_bg = match cmd.command_type {
            CommandType::Reconcile => reconcile_sem.clone(),
            CommandType::TestConnection => test_conn_sem.clone(),
            _ => unreachable!(),
        };
        tokio::spawn(async move {
            let guard = guard;
            let Ok(_permit) = sem_bg.acquire_owned().await else {
                return;
            };
            let res = match cmd.command_type {
                CommandType::Reconcile => execute_reconcile_command(cmd, &api_bg).await,
                CommandType::TestConnection => {
                    match tokio::time::timeout(
                        TEST_CONNECTION_TIMEOUT,
                        execute_test_connection_command(cmd, &api_bg),
                    )
                    .await
                    {
                        Ok(r) => r,
                        Err(_) => Err(anyhow!(
                            "test_connection timed out after {}s",
                            TEST_CONNECTION_TIMEOUT.as_secs()
                        )),
                    }
                }
                _ => unreachable!(),
            };
            let ack = match res {
                Ok(val) => CommandAckRequest {
                    status: "done".to_string(),
                    message: None,
                    result: Some(val),
                },
                Err(err) => {
                    let err_chain = format!("{:#}", err);
                    error!("Background command id={} failed: {}", command_id, err_chain);
                    CommandAckRequest {
                        status: "failed".to_string(),
                        message: Some(err_chain),
                        result: None,
                    }
                }
            };
            guard.record_async(ack.clone()).await;
            let _ = api_bg.ack_command(command_id, &ack).await;
        });
        return;
    }

    // Offload Pause/Stop graceful drains to concurrent background tasks after synchronously
    // detaching matching workers so batches of Stop commands never stall Manager heartbeats.
    // Enforce fencing_token monotonicity (AGT-04), register a barrier in `stopping_workers`
    // whenever spawning a background wait/sweep (AGT-04), and write a short-lived stop marker
    // when no tracked worker exists to catch orphaned processes (AGT-03).
    if matches!(cmd.command_type, CommandType::Pause | CommandType::Stop) {
        let mut detached: Vec<((i64, i64), ManagedWorker)> = Vec::new();
        let mut existing_stop_rxs: Vec<watch::Receiver<bool>> = Vec::new();
        let mut existing_start_rxs: Vec<watch::Receiver<bool>> = Vec::new();
        let mut barrier_keys: BTreeMap<(i64, i64), (i64, i64)> = BTreeMap::new();
        let mut has_unmatched_tracked_for_task = false;
        let cmd_task_id = cmd.task_id;
        let cmd_run_id = cmd.run_id;
        let cmd_fencing_token = cmd
            .payload
            .get("fencing_token")
            .and_then(|v| v.as_i64())
            .filter(|t| *t > 0);
        if let Some(task_id) = cmd_task_id {
            let mut matching_keys: Vec<(i64, i64)> = Vec::new();
            for (k, w) in workers.iter() {
                if w.task_id == task_id {
                    if stop_command_matches_worker(
                        w.task_id,
                        w.run_id,
                        w.fencing_token,
                        task_id,
                        cmd_run_id,
                        cmd_fencing_token,
                    ) {
                        matching_keys.push(*k);
                    } else {
                        has_unmatched_tracked_for_task = true;
                    }
                }
            }
            for k in matching_keys {
                if let Some(mut w) = workers.remove(&k) {
                    w.intentionally_stopped = true;
                    barrier_keys.insert(k, (w.run_id, w.fencing_token));
                    detached.push((k, w));
                }
            }
            {
                let smap = stopping_workers.lock().unwrap_or_else(|e| e.into_inner());
                for (k, entry) in smap.iter() {
                    if k.0 == task_id {
                        if stop_command_matches_worker(
                            k.0,
                            entry.run_id,
                            entry.fencing_token,
                            task_id,
                            cmd_run_id,
                            cmd_fencing_token,
                        ) {
                            existing_stop_rxs.push(entry.done_rx.clone());
                            barrier_keys
                                .entry(*k)
                                .or_insert((entry.run_id, entry.fencing_token));
                        } else {
                            has_unmatched_tracked_for_task = true;
                        }
                    }
                }
            }
            {
                // Atomically cancel matching in-flight Starts AND drain any already-committed
                // pending_spawned workers under the `starting_workers -> pending_spawned` lock order
                // so no freshly spawned worker can escape a concurrent Stop/Pause (CORE-P0-3).
                let stmap = starting_workers.lock().unwrap_or_else(|e| e.into_inner());
                for (k, entry) in stmap.iter() {
                    if k.0 == task_id {
                        if stop_command_matches_worker(
                            k.0,
                            entry.run_id,
                            entry.fencing_token,
                            task_id,
                            cmd_run_id,
                            cmd_fencing_token,
                        ) {
                            entry.cancel_flag.store(true, Ordering::Release);
                            existing_start_rxs.push(entry.done_rx.clone());
                            barrier_keys
                                .entry(*k)
                                .or_insert((entry.run_id, entry.fencing_token));
                        } else {
                            has_unmatched_tracked_for_task = true;
                        }
                    }
                }
                let pending_matched = take_matching_pending_spawned(
                    pending_spawned,
                    task_id,
                    cmd_run_id,
                    cmd_fencing_token,
                );
                for (k, w) in pending_matched {
                    barrier_keys.insert(k, (w.run_id, w.fencing_token));
                    detached.push((k, w));
                }
                if !has_unmatched_tracked_for_task {
                    let q = pending_spawned.lock().unwrap_or_else(|e| e.into_inner());
                    if q.iter().any(|(_, w)| w.task_id == task_id) {
                        has_unmatched_tracked_for_task = true;
                    }
                }
            }
        }

        if detached.is_empty() && existing_stop_rxs.is_empty() && existing_start_rxs.is_empty() {
            // AGT-03: If no tracked worker matched, still write a short-lived stop marker to stop
            // any orphaned worker process UNLESS a newer live worker for this task was intentionally
            // skipped by fencing_token / run_id and no distinct run_id was targeted.
            let orphan_marker = cmd_task_id.and_then(|task_id| {
                if let Some(rid) = cmd_run_id.filter(|&r| r > 0) {
                    let mut keys = vec![(task_id, rid)];
                    if !has_unmatched_tracked_for_task {
                        keys.push((task_id, 0));
                    }
                    Some((
                        stop_marker_for_worker(&cfg.wal_dir, SyncMode::Offline, task_id, rid),
                        rid,
                        keys,
                    ))
                } else if !has_unmatched_tracked_for_task {
                    Some((stop_marker_path(&cfg.wal_dir, task_id), 0, vec![(task_id, 0)]))
                } else {
                    None
                }
            });

            if let Some((marker_path, marker_run_id, marker_barrier_keys)) = orphan_marker {
                let mut stop_senders = Vec::with_capacity(marker_barrier_keys.len());
                {
                    let mut smap = stopping_workers.lock().unwrap_or_else(|e| e.into_inner());
                    for k in marker_barrier_keys {
                        let (tx, rx) = watch::channel(false);
                        smap.insert(
                            k,
                            StoppingWorkerEntry {
                                run_id: marker_run_id,
                                fencing_token: cmd_fencing_token.unwrap_or(0),
                                done_rx: rx,
                            },
                        );
                        stop_senders.push((k, tx));
                    }
                }
                let stop_guard = StoppingWorkersGuard::new(stopping_workers.clone(), stop_senders);
                let _ = fs::write(&marker_path, b"stop");
                spawn_ack_command_bg(
                    api,
                    command_id,
                    CommandAckRequest {
                        status: "acked".to_string(),
                        message: Some(
                            "no tracked worker found; wrote short-lived orphan stop marker"
                                .to_string(),
                        ),
                        result: None,
                    },
                );
                let api_bg = api.clone();
                tokio::spawn(async move {
                    let guard = guard;
                    let stop_guard = stop_guard;
                    tokio::time::sleep(ORPHAN_STOP_GRACE_WAIT).await;
                    let _ = fs::remove_file(&marker_path);
                    stop_guard.finish();
                    let ack = CommandAckRequest {
                        status: "done".to_string(),
                        message: None,
                        result: Some(serde_json::json!({"stopped": true, "orphan_marker": true})),
                    };
                    guard.record_async(ack.clone()).await;
                    let _ = api_bg.ack_command(command_id, &ack).await;
                });
                return;
            }

            let ack = CommandAckRequest {
                status: "done".to_string(),
                message: None,
                result: Some(serde_json::json!({
                    "stopped": true,
                    "stale_ignored": has_unmatched_tracked_for_task,
                })),
            };
            guard.record_bg(ack.clone());
            spawn_ack_command_bg(api, command_id, ack);
            return;
        }

        // Always ensure at least one barrier key exists in `stopping_workers` whenever a Pause/Stop
        // background task is spawned (even when `detached` is empty) (AGT-04).
        if barrier_keys.is_empty() {
            if let Some(task_id) = cmd_task_id {
                let fallback_key = match cmd_run_id.filter(|&r| r > 0) {
                    Some(rid) => (task_id, rid),
                    None => (task_id, 0),
                };
                barrier_keys.insert(
                    fallback_key,
                    (cmd_run_id.unwrap_or(0), cmd_fencing_token.unwrap_or(0)),
                );
            }
        }

        let mut stop_senders: Vec<((i64, i64), watch::Sender<bool>)> =
            Vec::with_capacity(barrier_keys.len());
        {
            let mut smap = stopping_workers.lock().unwrap_or_else(|e| e.into_inner());
            for (k, (run_id, fencing_token)) in barrier_keys {
                let (tx, rx) = watch::channel(false);
                smap.insert(
                    k,
                    StoppingWorkerEntry {
                        run_id,
                        fencing_token,
                        done_rx: rx,
                    },
                );
                stop_senders.push((k, tx));
            }
        }
        let stop_guard = StoppingWorkersGuard::new(stopping_workers.clone(), stop_senders);
        spawn_ack_command_bg(
            api,
            command_id,
            CommandAckRequest {
                status: "acked".to_string(),
                message: Some(format!(
                    "stopping {} worker(s) (awaiting {} in-flight drain(s))",
                    detached.len(),
                    existing_stop_rxs.len() + existing_start_rxs.len()
                )),
                result: None,
            },
        );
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
                let late = take_matching_pending_spawned(
                    &pending_spawned_bg,
                    tid,
                    cmd_run_id,
                    cmd_fencing_token,
                );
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
            guard.record_async(ack.clone()).await;
            let _ = api_bg.ack_command(command_id, &ack).await;
        });
        return;
    }

    // Offload Start/Resume/Restart/RunOffline to background when replacing an active/stopping worker
    // or fetching bootstrap so slow graceful drains NEVER stall Manager heartbeats.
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
                guard.record_bg(ack.clone());
                spawn_ack_command_bg(api, command_id, ack);
                return;
            }
        };
        let cmd_fencing_token = cmd
            .payload
            .get("fencing_token")
            .and_then(|v| v.as_i64())
            .unwrap_or(0);
        let anticipated_key = match cmd.command_type {
            CommandType::RunOffline => worker_key(SyncMode::Offline, task_id, run_id),
            _ => worker_key(SyncMode::Realtime, task_id, run_id),
        };
        // Reject stale Start/Resume/Restart/RunOffline commands whose fencing_token is strictly
        // older than an active, starting, stopping, or pending worker on the same key.
        if cmd_fencing_token > 0 {
            let max_existing_tok = {
                let mut m = workers
                    .get(&anticipated_key)
                    .map(|w| w.fencing_token)
                    .unwrap_or(0);
                let smap = stopping_workers.lock().unwrap_or_else(|e| e.into_inner());
                if let Some(e) = smap.get(&anticipated_key) {
                    m = m.max(e.fencing_token);
                }
                let stmap = starting_workers.lock().unwrap_or_else(|e| e.into_inner());
                if let Some(e) = stmap.get(&anticipated_key) {
                    m = m.max(e.fencing_token);
                }
                let pq = pending_spawned.lock().unwrap_or_else(|e| e.into_inner());
                for (k, w) in pq.iter() {
                    if *k == anticipated_key {
                        m = m.max(w.fencing_token);
                    }
                }
                m
            };
            if max_existing_tok > cmd_fencing_token {
                warn!(
                    "Ignoring stale {:?} command {} for task={} run={} (cmd_token={} < active_token={})",
                    cmd.command_type, command_id, task_id, run_id, cmd_fencing_token, max_existing_tok
                );
                let ack = CommandAckRequest {
                    status: "failed".to_string(),
                    message: Some(format!(
                        "stale fencing_token {} rejected (active/starting token={})",
                        cmd_fencing_token, max_existing_tok
                    )),
                    result: None,
                };
                guard.record_bg(ack.clone());
                spawn_ack_command_bg(api, command_id, ack);
                return;
            }
        }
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
            guard.record_bg(ack.clone());
            spawn_ack_command_bg(api, command_id, ack);
            return;
        }

        // Synchronously detach any existing worker on this key (in active map OR pending_spawned)
        let mut detached_olds: Vec<ManagedWorker> = Vec::new();
        if let Some(mut w) = workers.remove(&anticipated_key) {
            w.intentionally_stopped = true;
            detached_olds.push(w);
        }
        // Strictly maintain lock order: `stopping_workers` -> `starting_workers` -> `pending_spawned`.
        // Capture any pre-existing `stopping_workers` receiver BEFORE inserting `old_stop_guard` (AGT-10).
        let (prev_stop_rx, old_stop_guard, prev_start_rx, cancel_flag, start_done_tx) = {
            let mut smap = stopping_workers.lock().unwrap_or_else(|e| e.into_inner());
            let prev_stop_rx = smap.get(&anticipated_key).map(|entry| entry.done_rx.clone());

            let mut stmap = starting_workers.lock().unwrap_or_else(|e| e.into_inner());
            let prev_start_rx = stmap.get(&anticipated_key).map(|entry| {
                entry.cancel_flag.store(true, Ordering::Release);
                entry.done_rx.clone()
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
                StartingWorkerEntry {
                    run_id,
                    fencing_token: cmd_fencing_token,
                    done_rx: start_done_rx,
                    cancel_flag: cancel_flag.clone(),
                },
            );

            let old_stop_guard = if let Some(first_old) = detached_olds.first() {
                let (tx, rx) = watch::channel(false);
                smap.insert(
                    anticipated_key,
                    StoppingWorkerEntry {
                        run_id: first_old.run_id,
                        fencing_token: first_old.fencing_token,
                        done_rx: rx,
                    },
                );
                Some(StoppingWorkersGuard::new(
                    stopping_workers.clone(),
                    vec![(anticipated_key, tx)],
                ))
            } else {
                None
            };
            (
                prev_stop_rx,
                old_stop_guard,
                prev_start_rx,
                cancel_flag,
                start_done_tx,
            )
        };
        let start_guard =
            StartingWorkerGuard::new(starting_workers.clone(), anticipated_key, start_done_tx);

        spawn_ack_command_bg(
            api,
            command_id,
            CommandAckRequest {
                status: "acked".to_string(),
                message: Some(format!("starting task={} run={}", task_id, run_id)),
                result: None,
            },
        );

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
                }
                if let Some(mut srx) = prev_stop_rx {
                    let _ = srx.wait_for(|&done| done).await;
                }
                if let Some(sg) = old_stop_guard {
                    sg.finish();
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
                let fencing_token = payload.fencing_token;
                let sync_mode = payload.sync_mode;
                let max_restarts = match &payload.spec {
                    TaskRuntimeSpec::Realtime { config, .. } => {
                        config.runtime.max_restart_attempts
                    }
                    TaskRuntimeSpec::Offline { .. } => 0,
                };
                drop(payload);
                let managed = ManagedWorker {
                    task_id,
                    run_id,
                    fencing_token,
                    sync_mode,
                    max_restarts,
                    restart_count: 0,
                    started_at: Instant::now(),
                    crash_times: Vec::new(),
                    backoff_secs: 5,
                    next_restart_at: None,
                    intentionally_stopped: false,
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
                    let err_chain = format!("{:#}", err);
                    error!("Start command id={} failed: {}", command_id, err_chain);
                    CommandAckRequest {
                        status: "failed".to_string(),
                        message: Some(err_chain),
                        result: None,
                    }
                }
            };
            guard.record_async(ack.clone()).await;
            let _ = api_bg.ack_command(command_id, &ack).await;
        });
        return;
    }

    if cmd.command_type == CommandType::ReloadTables {
        let Some(task_id) = cmd.task_id else {
            let ack = CommandAckRequest {
                status: "failed".to_string(),
                message: Some("missing task_id for reload_tables".to_string()),
                result: None,
            };
            guard.record_bg(ack.clone());
            spawn_ack_command_bg(api, command_id, ack);
            return;
        };
        if !has_active_or_starting_realtime_worker(
            task_id,
            workers,
            starting_workers,
            pending_spawned,
        ) {
            let msg = format!(
                "ReloadTables command id={} rejected: no active or starting realtime worker for task_id={}",
                command_id, task_id
            );
            warn!("{}", msg);
            let ack = CommandAckRequest {
                status: "failed".to_string(),
                message: Some(msg),
                result: None,
            };
            guard.record_bg(ack.clone());
            spawn_ack_command_bg(api, command_id, ack);
            return;
        }
        match queue_reload_tables_file(&cmd, cfg) {
            Ok(final_path) => {
                // ACK `acked` immediately once queued on disk, then confirm `done` only AFTER the
                // worker unlinks the file (meaning it has durably persisted/processed the op).
                // On timeout, remove the stale file and report terminal `failed` ACK (AGT-15).
                spawn_ack_command_bg(
                    api,
                    command_id,
                    CommandAckRequest {
                        status: "acked".to_string(),
                        message: Some(
                            "queued dynamic table reload; awaiting worker persistence".to_string(),
                        ),
                        result: Some(serde_json::json!({"queued_dynamic_reload": true})),
                    },
                );
                let api_bg = api.clone();
                tokio::spawn(async move {
                    let guard = guard;
                    let ack = await_reload_file_consumption(
                        command_id,
                        &final_path,
                        RELOAD_TABLES_WAIT_TIMEOUT,
                    )
                    .await;
                    guard.record_async(ack.clone()).await;
                    let _ = api_bg.ack_command(command_id, &ack).await;
                });
            }
            Err(err) => {
                let err_chain = format!("{:#}", err);
                error!("ReloadTables command id={} failed: {}", command_id, err_chain);
                let ack = CommandAckRequest {
                    status: "failed".to_string(),
                    message: Some(err_chain),
                    result: None,
                };
                guard.record_bg(ack.clone());
                spawn_ack_command_bg(api, command_id, ack);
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
            let err_chain = format!("{:#}", err);
            error!("Command id={} failed: {}", command_id, err_chain);
            CommandAckRequest {
                status: "failed".to_string(),
                message: Some(err_chain),
                result: None,
            }
        }
    };
    guard.record_bg(ack.clone());
    spawn_ack_command_bg(api, command_id, ack);
}

pub(super) async fn await_reload_file_consumption(
    command_id: i64,
    final_path: &std::path::Path,
    timeout: Duration,
) -> CommandAckRequest {
    let deadline = Instant::now() + timeout;
    while final_path.exists() && Instant::now() < deadline {
        let sleep_dur = deadline
            .saturating_duration_since(Instant::now())
            .min(Duration::from_secs(1));
        if sleep_dur.is_zero() {
            break;
        }
        tokio::time::sleep(sleep_dur).await;
    }
    if !final_path.exists() {
        CommandAckRequest {
            status: "done".to_string(),
            message: None,
            result: Some(serde_json::json!({"queued_dynamic_reload": true, "consumed": true})),
        }
    } else {
        let _ = fs::remove_file(final_path);
        let msg = format!(
            "ReloadTables command id={} was not consumed by worker within {}s; removed stale command file",
            command_id,
            timeout.as_secs()
        );
        warn!("{} ({:?})", msg, final_path);
        CommandAckRequest {
            status: "failed".to_string(),
            message: Some(msg),
            result: Some(serde_json::json!({
                "queued_dynamic_reload": true,
                "consumed": false,
                "timed_out": true
            })),
        }
    }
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
    // Deterministic filename `{command_id:020}.json` so redelivery overwrites idempotently (AGT-15).
    let file_stem = format!("{:020}", cmd.command_id);
    let tmp_path = dyn_dir.join(format!(
        "{}.{}.json.tmp",
        file_stem,
        uuid::Uuid::new_v4().simple()
    ));
    let final_path = dyn_dir.join(format!("{}.json", file_stem));
    let content = serde_json::to_string(&cmd.payload)?;
    if let Err(e) = fs::write(&tmp_path, content.as_bytes()) {
        let _ = fs::remove_file(&tmp_path);
        return Err(e.into());
    }
    if let Err(e) = fs::rename(&tmp_path, &final_path) {
        let _ = fs::remove_file(&tmp_path);
        return Err(e.into());
    }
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
