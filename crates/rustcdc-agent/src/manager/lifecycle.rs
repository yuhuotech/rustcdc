use super::state::{
    graceful_stop_timeout, remaining_until, ManagedWorker, PendingSpawnedQueue,
    StartingWorkerEntry, StartingWorkerGuard, StartingWorkersMap, StoppingWorkersMap,
};
use super::{stop_marker_for_worker, stop_marker_path, ManagerConfig};
use anyhow::{anyhow, Context, Result};
use std::collections::HashMap;
use std::fs;
use std::path::Path;
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::AsyncWriteExt;
use tokio::process::{Child, Command};
use tokio::sync::watch;
use tracing::{error, info, warn};
use rustcdc_engine::{ControlPlaneClient, ControlPlaneError};
use rustcdc_protocol::{SyncMode, TaskRuntimeSpec, TaskStatusReport, WorkerBootstrapPayload};
use zeroize::Zeroize;

pub(super) const SENSITIVE_WORKER_ENV_VARS: &[&str] = &[
    "RUSTCDC_MASTER_KEY",
    "RUSTCDC_DATABASE_URL",
    "RUSTCDC_ADMIN_PASS",
    "RUSTCDC_METRICS_TOKEN",
    "RUSTCDC_NODE_SECRET",
    "RUSTCDC_NODE_KEY",
];

pub(super) const BOOTSTRAP_STDIN_TIMEOUT: Duration = Duration::from_secs(15);

pub(super) async fn wait_for_pending_stop(stopping_workers: &StoppingWorkersMap, key: (i64, i64)) {
    loop {
        let rx_opt = {
            let map = stopping_workers.lock().unwrap_or_else(|e| e.into_inner());
            map.get(&key).map(|entry| entry.done_rx.clone())
        };
        match rx_opt {
            Some(mut rx) => {
                let waited_ok = rx.wait_for(|&done| done).await.is_ok();
                let mut map = stopping_workers.lock().unwrap_or_else(|e| e.into_inner());
                if map
                    .get(&key)
                    .is_some_and(|entry| entry.done_rx.same_channel(&rx))
                {
                    map.remove(&key);
                }
                if !waited_ok {
                    // Sender dropped (e.g., background stop task panicked); stale entry removed,
                    // exit loop immediately instead of spinning at 100% CPU forever (ENG-P1-5).
                    break;
                }
            }
            None => break,
        }
    }
}

/// Configures the isolated worker child process command with piped stdin, `kill_on_drop(true)`,
/// and control-plane/agent secret env vars stripped (AGT-03, AGT-05).
pub(super) fn configure_worker_command(cmd: &mut Command) {
    cmd.arg("worker")
        .stdin(Stdio::piped())
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .kill_on_drop(true);
    for var in SENSITIVE_WORKER_ENV_VARS {
        cmd.env_remove(var);
    }
}

/// Writes serialized bootstrap JSON to child stdin with a bounded timeout so a stuck child
/// cannot hang spawn indefinitely (AGT-13).
pub(super) async fn deliver_bootstrap_stdin(
    child: &mut Child,
    json_bytes: &[u8],
    timeout: Duration,
) -> Result<()> {
    let mut stdin = child
        .stdin
        .take()
        .ok_or_else(|| anyhow!("worker child stdin pipe unavailable"))?;
    let write_res = tokio::time::timeout(timeout, async {
        stdin.write_all(json_bytes).await?;
        stdin.shutdown().await?;
        Ok::<(), std::io::Error>(())
    })
    .await;
    match write_res {
        Ok(Ok(())) => Ok(()),
        Ok(Err(e)) => Err(anyhow!("stdin write failed: {}", e)),
        Err(_) => Err(anyhow!(
            "timed out after {}s writing bootstrap payload to worker stdin",
            timeout.as_secs()
        )),
    }
}

/// Spawns an isolated `rustcdc worker` child process and pipes `WorkerBootstrapPayload`
/// exclusively over anonymous stdin (zero plaintext secrets on disk, env, or CLI arguments).
pub(super) async fn spawn_worker_process(
    payload: &WorkerBootstrapPayload,
    wal_dir: &Path,
) -> Result<(Child, u32)> {
    // Serialize BEFORE spawning so malformed/unserializable payloads never leave a dead child (AGT-13).
    let mut json_bytes = serde_json::to_vec(payload)
        .context("failed to serialize WorkerBootstrapPayload")?;

    // Clear any stale stop marker file before spawn
    let stop_file =
        stop_marker_for_worker(wal_dir, payload.sync_mode, payload.task_id, payload.run_id);
    let _ = fs::remove_file(&stop_file);
    if payload.sync_mode == SyncMode::Realtime {
        let _ = fs::remove_file(stop_marker_path(wal_dir, payload.task_id));
    }

    let exe = match std::env::current_exe().context("cannot determine current executable path") {
        Ok(e) => e,
        Err(err) => {
            json_bytes.zeroize();
            return Err(err);
        }
    };
    let mut cmd = Command::new(exe);
    configure_worker_command(&mut cmd);
    // Intentionally do NOT set Linux PR_SET_PDEATHSIG here: in Tokio's multi-threaded runtime,
    // PR_SET_PDEATHSIG fires when the spawning OS worker thread exits, falsely killing healthy
    // child workers. Instead, `kill_on_drop(true)` + worker ppid monitoring + lease expiry handle orphans.

    let mut child = match cmd
        .spawn()
        .context("failed to spawn rustcdc worker child process")
    {
        Ok(c) => c,
        Err(err) => {
            json_bytes.zeroize();
            return Err(err);
        }
    };

    let pid = child.id().unwrap_or(0);
    let deliver_res = deliver_bootstrap_stdin(&mut child, &json_bytes, BOOTSTRAP_STDIN_TIMEOUT).await;
    json_bytes.zeroize();
    if let Err(e) = deliver_res {
        let _ = child.kill().await;
        let _ = child.wait().await;
        return Err(anyhow!(
            "failed to deliver bootstrap payload to worker pid={}: {}",
            pid,
            e
        ));
    }
    info!(
        "Spawned isolated worker process pid={} for task={} run={} mode={:?}",
        pid, payload.task_id, payload.run_id, payload.sync_mode
    );
    Ok((child, pid))
}

#[cfg(unix)]
pub(super) fn send_sigterm(pid: u32) -> std::io::Result<()> {
    const SIGTERM: i32 = 15;
    extern "C" {
        fn kill(pid: i32, sig: i32) -> i32;
    }
    let pid_i32 = i32::try_from(pid).map_err(|_| {
        std::io::Error::new(std::io::ErrorKind::InvalidInput, "pid overflows i32")
    })?;
    if pid_i32 <= 0 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "pid must be strictly positive",
        ));
    }
    // SAFETY: POSIX kill(2) with a strictly positive pid targets only that single process
    // (never pid 0 or -1 process groups) and delivers SIGTERM (15).
    let rc = unsafe { kill(pid_i32, SIGTERM) };
    if rc == 0 {
        Ok(())
    } else {
        let err = std::io::Error::last_os_error();
        // ESRCH = 3 on Linux and macOS/BSD (target process already exited).
        if err.raw_os_error() == Some(3) {
            Ok(())
        } else {
            Err(err)
        }
    }
}

pub(super) async fn stop_worker_process(w: &mut ManagedWorker, wal_dir: &Path, drain: bool) {
    stop_worker_process_with_timeout(w, wal_dir, drain, graceful_stop_timeout()).await;
}

async fn stop_worker_process_with_timeout(
    w: &mut ManagedWorker,
    wal_dir: &Path,
    drain: bool,
    timeout: Duration,
) {
    // Signal worker via per-run stop marker ("drain" for manager shutdown/restart vs "stop"
    // for explicit user pause/stop) + direct SIGTERM on Unix (only if child handle is still alive!).
    // During full-node drain (`drain == true`), also write legacy `task_{id}.stop` = "drain" so
    // `rustcdc-engine` classifies the exit as `recovering`; normal per-run stops never touch
    // `task_{id}.stop` so stopping an older run cannot kill a replacement run (AGT-10).
    let stop_file = stop_marker_for_worker(wal_dir, w.sync_mode, w.task_id, w.run_id);
    let marker_bytes = if drain {
        b"drain".as_slice()
    } else {
        b"stop".as_slice()
    };
    let _ = fs::write(&stop_file, marker_bytes);
    let legacy_drain_marker = (drain && w.sync_mode == SyncMode::Realtime && w.run_id > 0)
        .then(|| stop_marker_path(wal_dir, w.task_id));
    if let Some(ref legacy_path) = legacy_drain_marker {
        let _ = fs::write(legacy_path, b"drain");
    }

    if let Some(mut child) = w.child.take() {
        let live_pid = w.pid;
        // If already exited, reap immediately without signalling or waiting.
        if let Ok(Some(status)) = child.try_wait() {
            info!(
                "Worker pid={} (task={}) already exited cleanly: {}",
                live_pid, w.task_id, status
            );
        } else {
            #[cfg(unix)]
            if live_pid > 0 {
                if let Err(e) = send_sigterm(live_pid) {
                    warn!(
                        "Failed to send SIGTERM to worker pid={} (task={}): {}",
                        live_pid, w.task_id, e
                    );
                }
            }
            let waited = if timeout.is_zero() {
                Err(())
            } else {
                tokio::time::timeout(timeout, child.wait())
                    .await
                    .map_err(|_| ())
            };
            match waited {
                Ok(Ok(status)) => {
                    info!(
                        "Worker pid={} (task={}) exited cleanly: {}",
                        live_pid, w.task_id, status
                    );
                }
                _ => {
                    warn!(
                        "Worker pid={} (task={}) did not stop within {}s; sending SIGKILL",
                        live_pid,
                        w.task_id,
                        timeout.as_secs()
                    );
                    let _ = child.kill().await;
                    let _ = child.wait().await;
                }
            }
        }
    }
    w.pid = 0;
    w.next_restart_at = None;
    let _ = fs::remove_file(&stop_file);
    if let Some(ref legacy_path) = legacy_drain_marker {
        let _ = fs::remove_file(legacy_path);
    }
}

fn spawn_report_status_bg(api: &ControlPlaneClient, report: TaskStatusReport) {
    let api_bg = api.clone();
    tokio::spawn(async move {
        let _ = api_bg.report_status(&report).await;
    });
}

pub(super) fn reap_and_recover_workers(
    workers: &mut HashMap<(i64, i64), ManagedWorker>,
    stopping_workers: &StoppingWorkersMap,
    starting_workers: &StartingWorkersMap,
    pending_spawned: &PendingSpawnedQueue,
    cfg: &ManagerConfig,
    api: &ControlPlaneClient,
) {
    let mut to_remove = Vec::new();
    let mut to_restart: Vec<(i64, i64)> = Vec::new();
    let now = Instant::now();

    for (key, w) in workers.iter_mut() {
        let task_id = w.task_id;
        if let Some(child) = w.child.as_mut() {
            match child.try_wait() {
                Ok(Some(exit_status)) => {
                    let exited_pid = w.pid;
                    w.child = None;
                    w.pid = 0;
                    let code = exit_status.code().unwrap_or(-1);
                    if w.intentionally_stopped || exit_status.success() {
                        info!(
                            "Worker task={} run={} pid={} finished (code={}, mode={:?})",
                            task_id, w.run_id, exited_pid, code, w.sync_mode
                        );
                        to_remove.push(*key);
                    } else if code == 49 {
                        // Exit code 49 = Fencing conflict (yielded cleanly to new owner node)
                        warn!("Worker task={} yielded due to fencing token conflict", task_id);
                        to_remove.push(*key);
                    } else if code == 50 {
                        // Exit code 50 = Local lease self-fence during transient control-plane outage.
                        // Report `recovering` asynchronously so once control plane returns, the task
                        // resumes within seconds instead of waiting 90s for server lease expiry.
                        warn!(
                            "Worker task={} self-fenced due to local lease expiry (code=50); reporting recovering for fast resume",
                            task_id
                        );
                        spawn_report_status_bg(
                            api,
                            TaskStatusReport {
                                task_id: w.task_id,
                                run_id: w.run_id,
                                fencing_token: w.fencing_token,
                                worker_pid: Some(exited_pid),
                                status: "recovering".to_string(),
                                rows_read: 0,
                                rows_written: 0,
                                bytes_written: 0,
                                dirty_rows: 0,
                                business_lag_ms: 0,
                                transport_lag_ms: 0,
                                backpressure_pct: 0.0,
                                rss_mb: 0.0,
                                error_summary: Some(
                                    "控制面短暂不可达触发本地租约保护停机，等待自动快速恢复".to_string(),
                                ),
                                table_statuses: vec![],
                                telemetry: None,
                            },
                        );
                        to_remove.push(*key);
                    } else if code == 42 {
                        // Exit code 42 = Fatal policy/config error (DDL ErrorStop, bad regex, etc.)
                        // Do NOT auto-restart; task already reported `failed` status.
                        error!(
                            "Worker task={} stopped permanently due to fatal policy/config error (code=42)",
                            task_id
                        );
                        to_remove.push(*key);
                    } else if w.sync_mode == SyncMode::Offline {
                        // Exit code 1 means the offline worker returned a normal Rust Err and
                        // already reported its real error_summary (and retry eligibility) to the
                        // control plane. Only report `worker_crash` on signals (code < 0 / >= 128)
                        // or unexpected crashes so we never overwrite real error_summary or fire
                        // duplicate critical alerts.
                        let is_signal_or_unexpected = exit_status.code().is_none() || code >= 128 || code != 1;
                        if is_signal_or_unexpected {
                            error!(
                                "Offline worker task={} run={} pid={} crashed unexpectedly (code={})",
                                task_id, w.run_id, exited_pid, code
                            );
                            spawn_report_status_bg(
                                api,
                                TaskStatusReport {
                                    task_id: w.task_id,
                                    run_id: w.run_id,
                                    fencing_token: w.fencing_token,
                                    worker_pid: Some(exited_pid),
                                    status: "worker_crash".to_string(),
                                    rows_read: 0,
                                    rows_written: 0,
                                    bytes_written: 0,
                                    dirty_rows: 0,
                                    business_lag_ms: 0,
                                    transport_lag_ms: 0,
                                    backpressure_pct: 0.0,
                                    rss_mb: 0.0,
                                    error_summary: Some(format!(
                                        "Offline worker pid={} crashed abnormally (code={})",
                                        exited_pid, code
                                    )),
                                    table_statuses: vec![],
                                    telemetry: None,
                                },
                            );
                        } else {
                            warn!(
                                "Offline worker task={} run={} pid={} exited with code=1 (error already reported by worker)",
                                task_id, w.run_id, exited_pid
                            );
                        }
                        to_remove.push(*key);
                    } else {
                        // Unexpected crash -> report worker_crash / restart_burst in background + enforce max_restart_attempts
                        w.crash_times
                            .retain(|t| now.duration_since(*t) <= Duration::from_secs(600));
                        w.crash_times.push(now);
                        let burst = w.crash_times.len() > 1;
                        spawn_report_status_bg(
                            api,
                            TaskStatusReport {
                                task_id: w.task_id,
                                run_id: w.run_id,
                                fencing_token: w.fencing_token,
                                worker_pid: Some(exited_pid),
                                status: if burst {
                                    "restart_burst".to_string()
                                } else {
                                    "worker_crash".to_string()
                                },
                                rows_read: 0,
                                rows_written: 0,
                                bytes_written: 0,
                                dirty_rows: 0,
                                business_lag_ms: 0,
                                transport_lag_ms: 0,
                                backpressure_pct: 0.0,
                                rss_mb: 0.0,
                                error_summary: Some(format!(
                                    "Worker pid={} exited unexpectedly (code={}), 10min crashes={}",
                                    exited_pid,
                                    code,
                                    w.crash_times.len()
                                )),
                                table_statuses: vec![],
                                telemetry: None,
                            },
                        );

                        let can_restart = w.max_restarts < 0 || w.restart_count < w.max_restarts;
                        if can_restart {
                            w.restart_count += 1;
                            let delay = w.backoff_secs;
                            w.backoff_secs = (w.backoff_secs * 2).min(60);
                            w.next_restart_at = Some(now + Duration::from_secs(delay));
                            warn!(
                                "Worker task={} pid={} crashed (code={}); scheduling auto-restart #{} in {}s",
                                task_id, exited_pid, code, w.restart_count, delay
                            );
                        } else {
                            let err_msg = format!(
                                "Worker task={} exceeded max_restart_attempts={} (last exit code={})",
                                task_id, w.max_restarts, code
                            );
                            error!("{}; marking failed", err_msg);
                            spawn_report_status_bg(
                                api,
                                TaskStatusReport {
                                    task_id: w.task_id,
                                    run_id: w.run_id,
                                    fencing_token: w.fencing_token,
                                    worker_pid: Some(exited_pid),
                                    status: "failed".to_string(),
                                    rows_read: 0,
                                    rows_written: 0,
                                    bytes_written: 0,
                                    dirty_rows: 0,
                                    business_lag_ms: 0,
                                    transport_lag_ms: 0,
                                    backpressure_pct: 0.0,
                                    rss_mb: 0.0,
                                    error_summary: Some(err_msg),
                                    table_statuses: vec![],
                                    telemetry: None,
                                },
                            );
                            to_remove.push(*key);
                        }
                    }
                }
                Ok(None) => {
                    // Reset backoff & retry counters once worker stays healthy for >= 10 minutes
                    if w.restart_count > 0
                        && now.duration_since(w.started_at) >= Duration::from_secs(600)
                    {
                        info!(
                            "Worker task={} healthy for >=10m; resetting restart_count={} and backoff",
                            task_id, w.restart_count
                        );
                        w.restart_count = 0;
                        w.backoff_secs = 5;
                    }
                }
                Err(e) => {
                    warn!("try_wait failed for task={}: {}", task_id, e);
                }
            }
        } else if let Some(restart_at) = w.next_restart_at {
            if now >= restart_at {
                w.next_restart_at = None;
                to_restart.push(*key);
            }
        }
    }

    for k in to_remove {
        workers.remove(&k);
    }

    // Offload auto-restart bootstrap fetch + child spawn into background tasks reusing
    // `starting_workers` + `pending_spawned` so crashing workers never stall Manager heartbeats (ENG-P1-5).
    for key in to_restart {
        let Some(mut w) = workers.remove(&key) else {
            continue;
        };
        let (cancel_flag, start_done_tx) = {
            let mut stmap = starting_workers.lock().unwrap_or_else(|e| e.into_inner());
            if stmap.contains_key(&key) {
                // An explicit Start/Restart command already supersedes this backoff restart.
                continue;
            }
            let cancel_flag = Arc::new(AtomicBool::new(false));
            let (tx, rx) = watch::channel(false);
            stmap.insert(
                key,
                StartingWorkerEntry {
                    run_id: w.run_id,
                    fencing_token: w.fencing_token,
                    done_rx: rx,
                    cancel_flag: cancel_flag.clone(),
                },
            );
            (cancel_flag, tx)
        };
        let start_guard = StartingWorkerGuard::new(starting_workers.clone(), key, start_done_tx);
        let api_bg = api.clone();
        let cfg_bg = cfg.clone();
        let stopping_bg = stopping_workers.clone();
        let pending_spawned_bg = pending_spawned.clone();

        tokio::spawn(async move {
            let mut start_guard = start_guard;
            let task_id = w.task_id;
            wait_for_pending_stop(&stopping_bg, key).await;
            if cancel_flag.load(Ordering::Acquire) {
                return;
            }

            // Strictly require fresh control-plane bootstrap before auto-restarting so a partitioned
            // node NEVER respawns a worker with stale fencing_token/bootstrap config (P0-6).
            match api_bg.fetch_bootstrap_typed(w.task_id, w.run_id).await {
                Ok(mut fresh) => {
                    if cancel_flag.load(Ordering::Acquire) {
                        return;
                    }
                    fresh.api_base_url = cfg_bg.api_url.clone();
                    fresh.wal_dir = cfg_bg.wal_dir.to_string_lossy().to_string();
                    w.fencing_token = fresh.fencing_token;
                    w.max_restarts = match &fresh.spec {
                        TaskRuntimeSpec::Realtime { config, .. } => {
                            config.runtime.max_restart_attempts
                        }
                        TaskRuntimeSpec::Offline { .. } => 0,
                    };
                    let spawn_res = spawn_worker_process(&fresh, &cfg_bg.wal_dir).await;
                    drop(fresh);
                    match spawn_res {
                        Ok((child, pid)) => {
                            w.child = Some(child);
                            w.pid = pid;
                            w.started_at = Instant::now();
                            if let Some(mut cancelled_w) = start_guard.commit_spawned(
                                &cancel_flag,
                                &pending_spawned_bg,
                                key,
                                w,
                            ) {
                                cancelled_w.intentionally_stopped = true;
                                stop_worker_process(&mut cancelled_w, &cfg_bg.wal_dir, false).await;
                            }
                        }
                        Err(e) => {
                            error!("Auto-restart spawn failed for task={}: {}", task_id, e);
                            w.restart_count += 1;
                            let delay = w.backoff_secs;
                            w.backoff_secs = (w.backoff_secs * 2).min(60);
                            if w.max_restarts >= 0 && w.restart_count > w.max_restarts {
                                let err_msg = format!(
                                    "Worker task={} auto-restart spawn failed {} times (max={}): {}",
                                    task_id, w.restart_count, w.max_restarts, e
                                );
                                error!("{}; reporting failed and freeing slot", err_msg);
                                let _ = api_bg
                                    .report_status(&TaskStatusReport {
                                        task_id: w.task_id,
                                        run_id: w.run_id,
                                        fencing_token: w.fencing_token,
                                        worker_pid: None,
                                        status: "failed".to_string(),
                                        rows_read: 0,
                                        rows_written: 0,
                                        bytes_written: 0,
                                        dirty_rows: 0,
                                        business_lag_ms: 0,
                                        transport_lag_ms: 0,
                                        backpressure_pct: 0.0,
                                        rss_mb: 0.0,
                                        error_summary: Some(err_msg),
                                        table_statuses: vec![],
                                        telemetry: None,
                                    })
                                    .await;
                            } else {
                                w.next_restart_at = Some(Instant::now() + Duration::from_secs(delay));
                                let _ = start_guard.commit_spawned(
                                    &cancel_flag,
                                    &pending_spawned_bg,
                                    key,
                                    w,
                                );
                            }
                        }
                    }
                }
                Err(e) => {
                    let is_permanent_reject = matches!(
                        e,
                        ControlPlaneError::FencingRejected(_)
                            | ControlPlaneError::Http {
                                status: 403 | 404,
                                ..
                            }
                    );
                    let msg = e.to_string();
                    if is_permanent_reject {
                        warn!(
                            "Control plane rejected auto-restart bootstrap for task={} run={} ({}); dropping local worker",
                            task_id, w.run_id, msg
                        );
                    } else if !cancel_flag.load(Ordering::Acquire) {
                        w.restart_count += 1;
                        let delay = w.backoff_secs;
                        w.backoff_secs = (w.backoff_secs * 2).min(60);
                        if w.max_restarts >= 0 && w.restart_count > w.max_restarts {
                            let err_msg = format!(
                                "Control plane bootstrap failed {} times for task={} (max={}): {}",
                                w.restart_count, task_id, w.max_restarts, msg
                            );
                            error!("{}; reporting failed and releasing slot", err_msg);
                            let _ = api_bg
                                .report_status(&TaskStatusReport {
                                    task_id: w.task_id,
                                    run_id: w.run_id,
                                    fencing_token: w.fencing_token,
                                    worker_pid: None,
                                    status: "failed".to_string(),
                                    rows_read: 0,
                                    rows_written: 0,
                                    bytes_written: 0,
                                    dirty_rows: 0,
                                    business_lag_ms: 0,
                                    transport_lag_ms: 0,
                                    backpressure_pct: 0.0,
                                    rss_mb: 0.0,
                                    error_summary: Some(err_msg),
                                    table_statuses: vec![],
                                    telemetry: None,
                                })
                                .await;
                        } else {
                            warn!(
                                "Deferring auto-restart #{} for task={} in {}s because control plane bootstrap failed ({})",
                                w.restart_count, task_id, delay, msg
                            );
                            w.next_restart_at = Some(Instant::now() + Duration::from_secs(delay));
                            let _ = start_guard.commit_spawned(
                                &cancel_flag,
                                &pending_spawned_bg,
                                key,
                                w,
                            );
                        }
                    }
                }
            }
        });
    }
}

pub(super) async fn gracefully_stop_all_workers(
    workers: &mut HashMap<(i64, i64), ManagedWorker>,
    stopping_workers: &StoppingWorkersMap,
    starting_workers: &StartingWorkersMap,
    pending_spawned: &PendingSpawnedQueue,
    wal_dir: &Path,
) {
    gracefully_stop_all_workers_with_timeout(
        workers,
        stopping_workers,
        starting_workers,
        pending_spawned,
        wal_dir,
        graceful_stop_timeout(),
    )
    .await;
}

pub(super) async fn gracefully_stop_all_workers_with_timeout(
    workers: &mut HashMap<(i64, i64), ManagedWorker>,
    stopping_workers: &StoppingWorkersMap,
    starting_workers: &StartingWorkersMap,
    pending_spawned: &PendingSpawnedQueue,
    wal_dir: &Path,
    max_wait: Duration,
) {
    // Share ONE single deadline across all phases so total drain NEVER exceeds `max_wait`
    // (120s < systemd TimeoutStopSec=150 on normal shutdown; 5s during self-fencing) (AGT-02).
    let deadline_at = Instant::now() + max_wait;

    // 1. Immediately cancel any in-flight background Start commands AND collect active workers
    // so healthy running workers start flushing concurrently instead of starving behind a hung starter.
    let start_rxs: Vec<watch::Receiver<bool>> = {
        let stmap = starting_workers.lock().unwrap_or_else(|e| e.into_inner());
        stmap
            .values()
            .map(|entry| {
                entry.cancel_flag.store(true, Ordering::Release);
                entry.done_rx.clone()
            })
            .collect()
    };

    let mut active_to_stop: Vec<ManagedWorker> = workers.drain().map(|(_, w)| w).collect();
    {
        let mut q = pending_spawned.lock().unwrap_or_else(|e| e.into_inner());
        for (_, w) in q.drain(..) {
            active_to_stop.push(w);
        }
    }

    // 2. Run active-worker graceful stop CONCURRENTLY with capped waiting for cancelled starters.
    // Cap starter wait to at most half the budget (<= 5s) so hung bootstrap HTTP calls during
    // self-fencing never consume the entire drain budget and force immediate SIGKILL on healthy workers.
    let active_stop_fut = async {
        let rem = remaining_until(deadline_at, Instant::now());
        let futs = active_to_stop.iter_mut().map(|w| {
            w.intentionally_stopped = true;
            stop_worker_process_with_timeout(w, wal_dir, true, rem)
        });
        futures::future::join_all(futs).await;
    };

    let starter_drain_fut = async {
        if !start_rxs.is_empty() {
            let starter_cap = remaining_until(deadline_at, Instant::now())
                .min(max_wait / 2)
                .min(Duration::from_secs(5));
            if !starter_cap.is_zero() {
                let _ = tokio::time::timeout(
                    starter_cap,
                    futures::future::join_all(start_rxs.into_iter().map(|mut rx| async move {
                        let _ = rx.wait_for(|&done| done).await;
                    })),
                )
                .await;
            }
        }
        let mut late_spawned: Vec<ManagedWorker> = {
            let mut q = pending_spawned.lock().unwrap_or_else(|e| e.into_inner());
            q.drain(..).map(|(_, w)| w).collect()
        };
        if !late_spawned.is_empty() {
            let rem = remaining_until(deadline_at, Instant::now());
            let futs = late_spawned.iter_mut().map(|w| {
                w.intentionally_stopped = true;
                stop_worker_process_with_timeout(w, wal_dir, true, rem)
            });
            futures::future::join_all(futs).await;
        }
    };

    tokio::join!(active_stop_fut, starter_drain_fut);

    // Final sweep for any late worker committed right after join!
    let mut final_spawned: Vec<ManagedWorker> = {
        let mut q = pending_spawned.lock().unwrap_or_else(|e| e.into_inner());
        q.drain(..).map(|(_, w)| w).collect()
    };
    if !final_spawned.is_empty() {
        let rem = remaining_until(deadline_at, Instant::now());
        let futs = final_spawned.iter_mut().map(|w| {
            w.intentionally_stopped = true;
            stop_worker_process_with_timeout(w, wal_dir, true, rem)
        });
        futures::future::join_all(futs).await;
    }

    // 3. Also wait for all already-detached `stopping_workers` to complete their flush/2PC
    // within the SAME remaining shared budget before MainPID exits.
    let stop_rxs: Vec<watch::Receiver<bool>> = {
        let smap = stopping_workers.lock().unwrap_or_else(|e| e.into_inner());
        smap.values().map(|entry| entry.done_rx.clone()).collect()
    };
    if !stop_rxs.is_empty() {
        let rem = remaining_until(deadline_at, Instant::now());
        if !rem.is_zero() {
            let _ = tokio::time::timeout(
                rem,
                futures::future::join_all(stop_rxs.into_iter().map(|mut rx| async move {
                    let _ = rx.wait_for(|&done| done).await;
                })),
            )
            .await;
        }
    }
}
