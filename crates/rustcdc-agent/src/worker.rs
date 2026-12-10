use crate::manager::{
    dynamic_command_dir_path, dynamic_command_file_path, stop_marker_for_worker, stop_marker_path,
};
use anyhow::{anyhow, Context, Result};
use std::collections::HashSet;
use std::fs;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::time::Duration;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinSet;
use tracing::{error, info, warn};
use rustcdc_engine::{
    run_realtime_task, ControlPlaneClient, DynamicCommandAck, DynamicTableCommand,
    FATAL_POLICY_PREFIX,
};
use rustcdc_protocol::{
    CheckpointState, EffectiveAdvancedParams, LocalCheckpointStore, SyncMode, TaskRuntimeSpec,
    TaskStatusReport, WorkerBootstrapPayload, WriteMode,
};
use zeroize::Zeroize;

fn extract_db_table(val: &serde_json::Value) -> Option<(String, String)> {
    let db = val
        .get("source_db")
        .or_else(|| val.get("database"))
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())?;
    let tbl = val
        .get("source_table")
        .or_else(|| val.get("table"))
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())?;
    Some((db.to_string(), tbl.to_string()))
}

fn parse_dynamic_value(val: &serde_json::Value, cmds: &mut Vec<DynamicTableCommand>) {
    // Server-originated action schemas (`task_ops.rs`: add_tables / recover_table / resnapshot_table)
    if let Some(action) = val.get("action").and_then(|v| v.as_str()) {
        match action {
            "add_tables" => {
                if let Some(arr) = val.get("tables").and_then(|v| v.as_array()) {
                    let tables: Vec<(String, String)> =
                        arr.iter().filter_map(extract_db_table).collect();
                    if !tables.is_empty() {
                        cmds.push(DynamicTableCommand::AddTables(tables));
                    }
                }
            }
            "recover_table" => {
                if let Some((source_db, source_table)) = extract_db_table(val) {
                    cmds.push(DynamicTableCommand::RecoverTable {
                        source_db,
                        source_table,
                    });
                }
            }
            "resnapshot_table" => {
                if let Some((source_db, source_table)) = extract_db_table(val) {
                    cmds.push(DynamicTableCommand::ResnapshotTable {
                        source_db,
                        source_table,
                    });
                }
            }
            _ => {}
        }
    }

    // Legacy batch schemas (`added_tables` / `recover_tables` / `resnapshot_tables`)
    if let Some(arr) = val.get("added_tables").and_then(|v| v.as_array()) {
        let tables: Vec<(String, String)> = arr.iter().filter_map(extract_db_table).collect();
        if !tables.is_empty() {
            cmds.push(DynamicTableCommand::AddTables(tables));
        }
    }
    if let Some(arr) = val.get("recover_tables").and_then(|v| v.as_array()) {
        for (source_db, source_table) in arr.iter().filter_map(extract_db_table) {
            cmds.push(DynamicTableCommand::RecoverTable {
                source_db,
                source_table,
            });
        }
    }
    if let Some(arr) = val.get("resnapshot_tables").and_then(|v| v.as_array()) {
        for (source_db, source_table) in arr.iter().filter_map(extract_db_table) {
            cmds.push(DynamicTableCommand::ResnapshotTable {
                source_db,
                source_table,
            });
        }
    }
}

fn parse_dynamic_commands(content: &str) -> Vec<DynamicTableCommand> {
    let mut cmds = Vec::new();
    for line in content.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        if let Ok(val) = serde_json::from_str::<serde_json::Value>(trimmed) {
            parse_dynamic_value(&val, &mut cmds);
        }
    }
    if cmds.is_empty() {
        let trimmed = content.trim();
        if !trimmed.is_empty() {
            if let Ok(val) = serde_json::from_str::<serde_json::Value>(trimmed) {
                parse_dynamic_value(&val, &mut cmds);
            }
        }
    }
    cmds
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DynamicDispatchOutcome {
    Consumed,
    Malformed,
    Aborted,
}

/// Dispatches all parsed commands in a dynamic command file and waits until every consumer shard
/// acknowledges persistence before returning `Consumed` so the caller may safely delete the file.
/// Returns `Malformed` (never silently consuming) when non-empty content parses to zero commands,
/// and `Aborted` promptly if any consumer drops its receiver, signals failure, or stop triggers.
async fn dispatch_dynamic_command_file_detailed(
    content: &str,
    expected_consumers: usize,
    dyn_tx: &mpsc::Sender<DynamicTableCommand>,
    stop_rx: &mut watch::Receiver<bool>,
) -> DynamicDispatchOutcome {
    let cmds = parse_dynamic_commands(content);
    if cmds.is_empty() {
        if content.trim().is_empty() {
            return DynamicDispatchOutcome::Consumed;
        }
        error!(
            "Unrecognized or malformed dynamic table command payload (0 commands parsed); refusing to mark consumed: {}",
            content.trim()
        );
        return DynamicDispatchOutcome::Malformed;
    }
    let mut waiters = Vec::with_capacity(cmds.len());
    for cmd in cmds {
        if *stop_rx.borrow() {
            return DynamicDispatchOutcome::Aborted;
        }
        let (ack, waiter) = DynamicCommandAck::channel(expected_consumers);
        let tracked = DynamicTableCommand::Tracked {
            command: Box::new(cmd),
            ack,
        };
        if dyn_tx.send(tracked).await.is_err() {
            return DynamicDispatchOutcome::Aborted;
        }
        waiters.push(waiter);
    }
    for waiter in waiters {
        tokio::select! {
            ok = waiter.wait() => {
                if !ok {
                    warn!("Dynamic table command failed or consumer shard channel closed before ACK");
                    return DynamicDispatchOutcome::Aborted;
                }
            }
            _ = stop_rx.changed() => {
                if *stop_rx.borrow() {
                    return DynamicDispatchOutcome::Aborted;
                }
            }
        }
    }
    DynamicDispatchOutcome::Consumed
}

#[cfg(test)]
async fn dispatch_dynamic_command_file(
    content: &str,
    expected_consumers: usize,
    dyn_tx: &mpsc::Sender<DynamicTableCommand>,
    stop_rx: &mut watch::Receiver<bool>,
) -> bool {
    matches!(
        dispatch_dynamic_command_file_detailed(content, expected_consumers, dyn_tx, stop_rx).await,
        DynamicDispatchOutcome::Consumed
    )
}

async fn report_worker_terminal_failure(
    api: &ControlPlaneClient,
    payload: &WorkerBootstrapPayload,
    msg: &str,
) {
    let _ = api
        .report_status(&TaskStatusReport {
            task_id: payload.task_id,
            run_id: payload.run_id,
            fencing_token: payload.fencing_token,
            worker_pid: Some(std::process::id()),
            status: "failed".to_string(),
            rows_read: 0,
            rows_written: 0,
            bytes_written: 0,
            dirty_rows: 0,
            business_lag_ms: 0,
            transport_lag_ms: 0,
            backpressure_pct: 0.0,
            rss_mb: 0.0,
            error_summary: Some(msg.to_string()),
            table_statuses: vec![],
            telemetry: None,
        })
        .await;
}

fn pick_fresher_checkpoint(
    local: Option<CheckpointState>,
    remote: Option<CheckpointState>,
) -> Option<CheckpointState> {
    match (local, remote) {
        (Some(l), Some(r)) => {
            if r.fencing_token > l.fencing_token {
                Some(r)
            } else if l.fencing_token > r.fencing_token {
                Some(l)
            } else if r.updated_at >= l.updated_at {
                Some(r)
            } else {
                Some(l)
            }
        }
        (Some(l), None) => Some(l),
        (None, Some(r)) => Some(r),
        (None, None) => None,
    }
}

/// Initializes the shared multi-source checkpoint aggregator by merging primary + every shard's
/// local WAL with the remote control-plane checkpoint, honoring `reset=true` by wiping ALL local
/// shard WAL files and clearing the `reset` sentinel so it is never re-persisted (CORE-P0-09).
fn load_fresher_local_wal(dir: &Path, task_id: i64) -> Option<CheckpointState> {
    let wal_a = LocalCheckpointStore::new(dir.join(format!("task_{}.wal.json", task_id)))
        .load()
        .ok()
        .flatten();
    let wal_b = LocalCheckpointStore::new(dir.join(format!("task_{}.checkpoint.json", task_id)))
        .load()
        .ok()
        .flatten();
    pick_fresher_checkpoint(wal_a, wal_b)
}

fn remove_all_local_wal_files(dir: &Path, task_id: i64) {
    let _ = fs::remove_file(dir.join(format!("task_{}.wal.json", task_id)));
    let _ = fs::remove_file(dir.join(format!("task_{}.checkpoint.json", task_id)));
}

pub(crate) fn build_multi_source_initial_checkpoint(
    wal_dir: &Path,
    task_id: i64,
    fencing_token: i64,
    extra_ds_ids: &[i64],
    remote_initial: Option<&CheckpointState>,
) -> CheckpointState {
    if remote_initial.is_some_and(|r| r.reset || r.phase == rustcdc_protocol::TaskPhase::Reset) {
        remove_all_local_wal_files(wal_dir, task_id);
        for ds_id in extra_ds_ids {
            let shard_dir = wal_dir.join(format!("shard_{}", ds_id));
            remove_all_local_wal_files(&shard_dir, task_id);
        }
        let mut clean = CheckpointState::new(task_id, fencing_token);
        clean.reset = false;
        return clean;
    }

    let primary_local = load_fresher_local_wal(wal_dir, task_id);
    let mut agg = pick_fresher_checkpoint(primary_local, remote_initial.cloned())
        .unwrap_or_else(|| CheckpointState::new(task_id, fencing_token));

    for ds_id in extra_ds_ids {
        let shard_key = ds_id.to_string();
        let shard_dir = wal_dir.join(format!("shard_{}", ds_id));
        let mut local_shard = load_fresher_local_wal(&shard_dir, task_id);
        let remote_has_shard = remote_initial.is_some_and(|r| r.shards.contains_key(&shard_key));
        if let (Some(remote), Some(local)) = (remote_initial, local_shard.as_ref()) {
            if !remote_has_shard && remote.fencing_token > local.fencing_token {
                warn!(
                    "Ignoring stale local shard WAL for task={} shard={} (local_fencing={}, remote_fencing={}) because remote checkpoint does not include this shard",
                    task_id, shard_key, local.fencing_token, remote.fencing_token
                );
                remove_all_local_wal_files(&shard_dir, task_id);
                local_shard = None;
            }
        }
        let remote_shard = remote_initial
            .and_then(|r| r.shards.get(&shard_key).cloned())
            .or_else(|| agg.shards.get(&shard_key).cloned());
        if let Some(mut best) = pick_fresher_checkpoint(local_shard, remote_shard) {
            best.reset = false;
            best.fencing_token = fencing_token;
            agg.shards.insert(shard_key, best);
        }
    }

    agg.reset = false;
    agg.fencing_token = fencing_token;
    agg
}

/// Deterministically derives collision-free MySQL replication `server_id` values for all shards
/// (`shard_idx == 0` for primary, `1..total_shards` for extra shards), properly honoring explicit
/// `server-id` ranges like `"5400-5410"` (CORE-P0-09).
pub(crate) fn derive_multi_source_server_id(
    adv: &EffectiveAdvancedParams,
    task_id: i64,
    shard_idx: usize,
    shard_ds_id: i64,
    total_shards: usize,
) -> Result<u32> {
    if let Some((lo, hi)) = adv.server_id_range {
        let span = (hi as u64).saturating_sub(lo as u64).saturating_add(1);
        if span < total_shards as u64 {
            return Err(anyhow!(
                "{} 多源分片数 ({}) 超过 server-id 区间 {}-{} 的可用容量 ({})，请扩大 server-id 区间避免同实例互踢",
                FATAL_POLICY_PREFIX,
                total_shards,
                lo,
                hi,
                span
            ));
        }
        let base_id = adv.resolved_server_id(task_id);
        let base_off = (base_id as u64).saturating_sub(lo as u64);
        let derived = lo as u64 + ((base_off + shard_idx as u64) % span);
        return Ok(derived.max(1) as u32);
    }
    if let Some(explicit_id) = adv.server_id {
        let derived = explicit_id
            .checked_add(shard_idx as u32)
            .filter(|&id| id > 0)
            .ok_or_else(|| {
                anyhow!(
                    "{} 多源分片派生 server-id 溢出 (base={}, shard_idx={})",
                    FATAL_POLICY_PREFIX,
                    explicit_id,
                    shard_idx
                )
            })?;
        return Ok(derived);
    }
    if shard_idx == 0 {
        return Ok(adv.resolved_server_id(task_id));
    }
    // Hash (task_id, shard_ds_id, shard_idx) into dedicated 1_000_000..=1_999_999 shard space,
    // strictly disjoint from primary auto range (100_000..=899_999) and catchup range (900_000..=998_999).
    let mut hash: u64 = 0xcbf29ce484222325;
    for b in task_id
        .to_le_bytes()
        .into_iter()
        .chain(shard_ds_id.to_le_bytes())
        .chain((shard_idx as u64).to_le_bytes())
    {
        hash ^= b as u64;
        hash = hash.wrapping_mul(0x100000001b3);
    }
    let candidate = 1_000_000 + (hash % 1_000_000) as u32;
    Ok(candidate)
}

/// Derives deduplicated `server_id` values for primary + all extra shards within a single task.
pub(crate) fn derive_all_multi_source_server_ids(
    adv: &EffectiveAdvancedParams,
    task_id: i64,
    primary_ds_id: i64,
    extra_ds_ids: &[i64],
) -> Result<(u32, Vec<u32>)> {
    let total_shards = 1 + extra_ds_ids.len();
    let primary_sid = derive_multi_source_server_id(adv, task_id, 0, primary_ds_id, total_shards)?;
    let mut used = std::collections::HashSet::with_capacity(total_shards);
    used.insert(primary_sid);

    let mut extra_sids = Vec::with_capacity(extra_ds_ids.len());
    for (idx, &ds_id) in extra_ds_ids.iter().enumerate() {
        let mut sid = derive_multi_source_server_id(adv, task_id, idx + 1, ds_id, total_shards)?;
        if adv.server_id_range.is_none() && adv.server_id.is_none() {
            // Linear-probe within 1_000_000..=1_999_999 to guarantee intra-task uniqueness
            let mut probes = 0u32;
            while !used.insert(sid) {
                probes += 1;
                if probes >= 1_000_000 {
                    return Err(anyhow!(
                        "{} 无法为多源分片分配唯一的 server-id",
                        FATAL_POLICY_PREFIX
                    ));
                }
                sid = 1_000_000 + ((sid.saturating_sub(1_000_000) + 1) % 1_000_000);
            }
        } else if !used.insert(sid) {
            return Err(anyhow!(
                "{} 多源分片派生 server-id 冲突 ({})，请扩大 server-id 区间",
                FATAL_POLICY_PREFIX,
                sid
            ));
        }
        extra_sids.push(sid);
    }
    Ok((primary_sid, extra_sids))
}

#[cfg(unix)]
fn parent_process_exited(initial_ppid: u32, current_ppid: u32) -> bool {
    current_ppid != initial_ppid
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WorkerErrorDisposition {
    LocalLeaseExpired,
    FencingConflict,
    FatalRealtimePolicy,
    ErrorExit { report_terminal_failure: bool },
}

fn classify_worker_error(
    sync_mode: SyncMode,
    has_extra_sources: bool,
    msg: &str,
) -> WorkerErrorDisposition {
    if msg.contains("LOCAL_LEASE_EXPIRED") {
        WorkerErrorDisposition::LocalLeaseExpired
    } else if msg.contains("FENCING_CONFLICT") {
        WorkerErrorDisposition::FencingConflict
    } else if sync_mode == SyncMode::Realtime && rustcdc_engine::is_fatal_realtime_error(msg) {
        WorkerErrorDisposition::FatalRealtimePolicy
    } else {
        WorkerErrorDisposition::ErrorExit {
            report_terminal_failure: sync_mode == SyncMode::Realtime && has_extra_sources,
        }
    }
}

/// Entrypoint for isolated task child process (`ddp-xsync worker`).
/// Reads `WorkerBootstrapPayload` strictly from stdin so database passwords never touch disk or argv.
pub async fn run_worker_from_stdin() -> Result<i32> {
    // Raise worker OOM score above manager's -500 so Linux OOM killer reclaims a runaway
    // worker child instead of terminating the supervisor or co-located services.
    #[cfg(target_os = "linux")]
    {
        let _ = fs::write("/proc/self/oom_score_adj", "300");
    }

    let (stop_tx, stop_rx) = watch::channel(false);
    #[cfg(unix)]
    let initial_ppid = std::os::unix::process::parent_id();

    // Register OS SIGTERM/SIGINT handlers synchronously BEFORE reading stdin or making any
    // control-plane HTTP calls so an early SIGTERM never kills the worker via default disposition.
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let sigterm = signal(SignalKind::terminate());
        let sigint = signal(SignalKind::interrupt());
        let stop_tx_sig = stop_tx.clone();
        match (sigterm, sigint) {
            (Ok(mut st), Ok(mut si)) => {
                tokio::spawn(async move {
                    tokio::select! {
                        _ = st.recv() => {}
                        _ = si.recv() => {}
                    }
                    let _ = stop_tx_sig.send(true);
                });
            }
            (Ok(mut st), Err(e)) => {
                warn!("Failed to register SIGINT handler: {}", e);
                tokio::spawn(async move {
                    let _ = st.recv().await;
                    let _ = stop_tx_sig.send(true);
                });
            }
            (Err(e), Ok(mut si)) => {
                warn!("Failed to register SIGTERM handler: {}", e);
                tokio::spawn(async move {
                    let _ = si.recv().await;
                    let _ = stop_tx_sig.send(true);
                });
            }
            (Err(e1), Err(e2)) => {
                warn!(
                    "Failed to register SIGTERM ({}) and SIGINT ({}) handlers",
                    e1, e2
                );
            }
        }
    }
    #[cfg(not(unix))]
    {
        let stop_tx_sig = stop_tx.clone();
        tokio::spawn(async move {
            let _ = tokio::signal::ctrl_c().await;
            let _ = stop_tx_sig.send(true);
        });
    }

    let mut raw = Vec::new();
    std::io::stdin()
        .read_to_end(&mut raw)
        .context("failed to read WorkerBootstrapPayload from stdin")?;
    let parse_res =
        serde_json::from_slice::<WorkerBootstrapPayload>(&raw).context("failed to parse WorkerBootstrapPayload");
    // Zeroize and immediately free raw stdin buffer (can be several MB when resuming a
    // whole-DB checkpoint with hundreds of tables) on ALL paths so secrets never stay in RAM.
    raw.zeroize();
    drop(raw);
    let mut payload = parse_res?;

    if *stop_rx.borrow() {
        info!(
            "Worker pid={} task_id={} received stop signal before startup; exiting cleanly",
            std::process::id(),
            payload.task_id
        );
        return Ok(0);
    }

    info!(
        "Worker started pid={} task_id={} ({}) run_id={} fencing_token={} mode={:?}",
        std::process::id(),
        payload.task_id,
        payload.task_name,
        payload.run_id,
        payload.fencing_token,
        payload.sync_mode
    );

    let api = ControlPlaneClient::new(
        payload.api_base_url.clone(),
        payload.node_key.clone(),
        payload.node_secret.clone(),
    )?;
    api.set_lease_ttl_secs(payload.lease_ttl_secs);

    if !payload.extra_source_ds.is_empty() {
        let wrong_mode = !matches!(payload.spec, TaskRuntimeSpec::Realtime { .. });
        let wrong_engine = payload
            .extra_source_ds
            .iter()
            .any(|eds| eds.engine_type != payload.source_ds.engine_type);
        if wrong_mode || wrong_engine {
            let msg = format!(
                "{} 多源分库分表合流仅支持同引擎实时同步任务 (primary={:?}, extra_count={})",
                FATAL_POLICY_PREFIX,
                payload.source_ds.engine_type,
                payload.extra_source_ds.len()
            );
            error!("{}", msg);
            api.report_log_line(
                payload.task_id,
                payload.run_id,
                payload.fencing_token,
                "ERROR",
                msg.clone(),
            )
            .await;
            report_worker_terminal_failure(&api, &payload, &msg).await;
            return Ok(42);
        }
    }
    api.report_log_line(
        payload.task_id,
        payload.run_id,
        payload.fencing_token,
        "INFO",
        format!(
            "Worker 子进程启动 (pid={}, mode={:?}, fencing_token={})",
            std::process::id(),
            payload.sync_mode,
            payload.fencing_token
        ),
    )
    .await;

    let wal_dir = PathBuf::from(&payload.wal_dir);
    let stop_file = stop_marker_for_worker(
        &wal_dir,
        payload.sync_mode,
        payload.task_id,
        payload.run_id,
    );
    let task_stop_file = (payload.run_id > 0).then(|| stop_marker_path(&wal_dir, payload.task_id));

    let stop_tx_file = stop_tx.clone();
    let stop_rx_file = stop_rx.clone();
    tokio::spawn(async move {
        loop {
            if *stop_rx_file.borrow() {
                break;
            }
            #[cfg(unix)]
            {
                let cur_ppid = std::os::unix::process::parent_id();
                if parent_process_exited(initial_ppid, cur_ppid) {
                    warn!(
                        "Parent manager process exited (ppid {} -> {}); initiating worker graceful stop",
                        initial_ppid, cur_ppid
                    );
                    let _ = stop_tx_file.send(true);
                    break;
                }
            }
            if stop_file.exists() || task_stop_file.as_ref().is_some_and(|p| p.exists()) {
                let _ = stop_tx_file.send(true);
                break;
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    });

    // Dynamic table command watcher: consumes atomic per-command files in `dyn_task_{id}/`
    // (plus legacy `task_{id}.dyn.jsonl` if present) and ONLY unlinks each file AFTER every
    // consumer shard has persisted/acknowledged the command so restarts never drop commands.
    let expected_consumers = 1 + payload.extra_source_ds.len();
    let (dyn_tx, dyn_rx) = mpsc::channel::<DynamicTableCommand>(64);
    let dyn_dir = dynamic_command_dir_path(&wal_dir, payload.task_id);
    let legacy_dyn_file = dynamic_command_file_path(&wal_dir, payload.task_id);
    let mut stop_rx_dyn = stop_rx.clone();
    tokio::spawn(async move {
        let mut rejected_files: HashSet<PathBuf> = HashSet::new();
        loop {
            if *stop_rx_dyn.borrow() {
                break;
            }
            rejected_files.retain(|p| p.exists());
            if let Ok(entries) = fs::read_dir(&dyn_dir) {
                let mut cmd_files: Vec<PathBuf> = entries
                    .flatten()
                    .map(|e| e.path())
                    .filter(|p| {
                        p.extension()
                            .and_then(|ext| ext.to_str())
                            .is_some_and(|ext| ext == "json")
                    })
                    .collect();
                cmd_files.sort();
                for path in cmd_files {
                    if *stop_rx_dyn.borrow() {
                        break;
                    }
                    if rejected_files.contains(&path) {
                        continue;
                    }
                    match fs::read_to_string(&path) {
                        Ok(content) => {
                            match dispatch_dynamic_command_file_detailed(
                                &content,
                                expected_consumers,
                                &dyn_tx,
                                &mut stop_rx_dyn,
                            )
                            .await
                            {
                                DynamicDispatchOutcome::Consumed => {
                                    let _ = fs::remove_file(&path);
                                }
                                DynamicDispatchOutcome::Malformed => {
                                    // Keep the file intact so Manager never falsely ACKs `done`,
                                    // while avoiding repeated log spam or head-of-line blocking.
                                    rejected_files.insert(path);
                                }
                                DynamicDispatchOutcome::Aborted => {
                                    break;
                                }
                            }
                        }
                        Err(e) => {
                            warn!("Failed to read dynamic command file {:?}: {}", path, e);
                        }
                    }
                }
            }
            if !*stop_rx_dyn.borrow()
                && legacy_dyn_file.exists()
                && !rejected_files.contains(&legacy_dyn_file)
            {
                if let Ok(content) = fs::read_to_string(&legacy_dyn_file) {
                    match dispatch_dynamic_command_file_detailed(
                        &content,
                        expected_consumers,
                        &dyn_tx,
                        &mut stop_rx_dyn,
                    )
                    .await
                    {
                        DynamicDispatchOutcome::Consumed => {
                            let _ = fs::remove_file(&legacy_dyn_file);
                        }
                        DynamicDispatchOutcome::Malformed => {
                            rejected_files.insert(legacy_dyn_file.clone());
                        }
                        DynamicDispatchOutcome::Aborted => {}
                    }
                }
            }
            tokio::select! {
                _ = tokio::time::sleep(Duration::from_secs(1)) => {}
                _ = stop_rx_dyn.changed() => {}
            }
        }
    });

    let res = match &mut payload.spec {
        TaskRuntimeSpec::Realtime {
            config,
            initial_checkpoint,
        } => {
            if payload.extra_source_ds.is_empty() {
                // Move initial_checkpoint out of `payload.spec` instead of cloning so the startup
                // copy (potentially several MB of saved column schemas) is freed right after init.
                let initial_cp = initial_checkpoint.take();
                run_realtime_task(
                    payload.task_id,
                    payload.run_id,
                    payload.fencing_token,
                    &payload.wal_dir,
                    &payload.source_ds,
                    &payload.target_ds,
                    config,
                    initial_cp,
                    Some(&api),
                    dyn_rx,
                    stop_rx,
                )
                .await
            } else {
                // Multi-source sharding merge: enforce PK collision safety, merge local shard WALs,
                // override per-shard `data_source_id` & collision-free `server-id`, and run under JoinSet.
                let mut base_multi_cfg = config.clone();
                let allow_no_ds_id = base_multi_cfg
                    .runtime
                    .advanced_params
                    .get("allow-multi-source-without-ds-id")
                    .is_some_and(|v| v.trim().eq_ignore_ascii_case("true"));
                if base_multi_cfg.target.system_metadata.enabled {
                    base_multi_cfg.target.system_metadata.include_source_ds_id = true;
                } else if base_multi_cfg.target.write_mode != WriteMode::Append && !allow_no_ds_id {
                    let msg = format!(
                        "{} 多源分库分表合流在 {:?} 模式下必须开启目标系统元数据以注入 `__src_ds_id__` 区分分片主键（或确认全局主键唯一后在高级参数配置 allow-multi-source-without-ds-id=true）",
                        FATAL_POLICY_PREFIX, base_multi_cfg.target.write_mode
                    );
                    error!("{}", msg);
                    api.report_log_line(
                        payload.task_id,
                        payload.run_id,
                        payload.fencing_token,
                        "ERROR",
                        msg.clone(),
                    )
                    .await;
                    report_worker_terminal_failure(&api, &payload, &msg).await;
                    return Ok(42);
                }

                let adv_base = EffectiveAdvancedParams::from_maps(&[
                    &base_multi_cfg.source.advanced_params,
                    &base_multi_cfg.target.advanced_params,
                    &base_multi_cfg.runtime.advanced_params,
                ]);
                let total_shards = 1 + payload.extra_source_ds.len();
                let extra_ds_ids_for_sid: Vec<i64> =
                    payload.extra_source_ds.iter().map(|ds| ds.id).collect();
                let (primary_sid, extra_sids) = match derive_all_multi_source_server_ids(
                    &adv_base,
                    payload.task_id,
                    payload.source_ds.id,
                    &extra_ds_ids_for_sid,
                ) {
                    Ok(pair) => pair,
                    Err(e) => {
                        let msg = format!("{:#}", e);
                        error!("{}", msg);
                        report_worker_terminal_failure(&api, &payload, &msg).await;
                        return Ok(42);
                    }
                };

                api.report_log_line(
                    payload.task_id,
                    payload.run_id,
                    payload.fencing_token,
                    "INFO",
                    format!(
                        "多源分库分表合流模式启动：主分片 {} + {} 个附加分片并发同步至 {}",
                        payload.source_ds.name,
                        payload.extra_source_ds.len(),
                        payload.target_ds.name
                    ),
                )
                .await;

                let extra_ds_ids: Vec<i64> =
                    payload.extra_source_ds.iter().map(|ds| ds.id).collect();
                let remote_initial_cp = initial_checkpoint.take();
                let init_agg_cp = build_multi_source_initial_checkpoint(
                    &wal_dir,
                    payload.task_id,
                    payload.fencing_token,
                    &extra_ds_ids,
                    remote_initial_cp.as_ref(),
                );
                drop(remote_initial_cp);
                let shared_cp_agg =
                    std::sync::Arc::new(tokio::sync::Mutex::new(init_agg_cp.clone()));

                // Fan-out dynamic table commands from single watcher channel to primary + every extra shard
                let mut shard_dyn_txs: Vec<mpsc::Sender<DynamicTableCommand>> =
                    Vec::with_capacity(total_shards);
                let (p_dyn_tx, p_dyn_rx) = mpsc::channel::<DynamicTableCommand>(16);
                shard_dyn_txs.push(p_dyn_tx);

                let mut join_set: JoinSet<Result<()>> = JoinSet::new();
                let stop_tx_p = stop_tx.clone();
                let primary_wal = payload.wal_dir.clone();
                let primary_src = payload.source_ds.clone();
                let primary_tgt = payload.target_ds.clone();
                let mut primary_cfg = base_multi_cfg.clone();
                primary_cfg.source.data_source_id = payload.source_ds.id;
                primary_cfg.target.advanced_params.remove("server-id");
                primary_cfg.runtime.advanced_params.remove("server-id");
                primary_cfg
                    .source
                    .advanced_params
                    .insert("server-id".to_string(), primary_sid.to_string());
                let primary_cp = Some(init_agg_cp.clone());
                let api_p = api.with_shard_aggregator(None, shared_cp_agg.clone(), false);
                let stop_rx_p = stop_rx.clone();
                let tid = payload.task_id;
                let rid = payload.run_id;
                let ftok = payload.fencing_token;
                join_set.spawn(async move {
                    let r = run_realtime_task(
                        tid,
                        rid,
                        ftok,
                        &primary_wal,
                        &primary_src,
                        &primary_tgt,
                        &primary_cfg,
                        primary_cp,
                        Some(&api_p),
                        p_dyn_rx,
                        stop_rx_p,
                    )
                    .await;
                    if r.is_err() {
                        api_p.suppress_pause_reports();
                        let _ = stop_tx_p.send(true);
                    }
                    r
                });

                for (idx, extra_ds) in payload.extra_source_ds.iter().enumerate() {
                    let shard_key = extra_ds.id.to_string();
                    let shard_wal = PathBuf::from(&payload.wal_dir)
                        .join(format!("shard_{}", extra_ds.id));
                    let _ = fs::create_dir_all(&shard_wal);
                    let mut shard_cfg = base_multi_cfg.clone();
                    shard_cfg.source.data_source_id = extra_ds.id;
                    shard_cfg.target.advanced_params.remove("server-id");
                    shard_cfg.runtime.advanced_params.remove("server-id");
                    shard_cfg
                        .source
                        .advanced_params
                        .insert("server-id".to_string(), extra_sids[idx].to_string());
                    // Recover this extra shard's merged WAL + central checkpoint
                    let shard_initial_cp = init_agg_cp.shards.get(&shard_key).cloned();
                    let shard_src = extra_ds.clone();
                    let shard_tgt = payload.target_ds.clone();
                    let shard_wal_str = shard_wal.to_string_lossy().to_string();
                    let stop_rx_s = stop_rx.clone();
                    let stop_tx_s = stop_tx.clone();
                    let api_s = api.with_shard_aggregator(
                        Some(shard_key),
                        shared_cp_agg.clone(),
                        true,
                    );
                    let (sdtx, sdrx) = mpsc::channel::<DynamicTableCommand>(16);
                    shard_dyn_txs.push(sdtx);
                    join_set.spawn(async move {
                        let r = run_realtime_task(
                            tid,
                            rid,
                            ftok,
                            &shard_wal_str,
                            &shard_src,
                            &shard_tgt,
                            &shard_cfg,
                            shard_initial_cp,
                            Some(&api_s),
                            sdrx,
                            stop_rx_s,
                        )
                        .await;
                        if let Err(ref e) = r {
                            // Suppress primary shard's `paused`/`recovering` report before broadcasting stop
                            // so a sibling shard failure never triggers a cluster failover ping-pong loop.
                            api_s.suppress_pause_reports();
                            api_s
                                .report_log_line(
                                    tid,
                                    rid,
                                    ftok,
                                    "ERROR",
                                    format!("[shard:{}] 同步异常退出: {:#}", shard_src.name, e),
                                )
                                .await;
                            let _ = stop_tx_s.send(true);
                        }
                        r
                    });
                }

                // Forward incoming dynamic commands to primary + every extra shard.
                // If any shard channel is closed (e.g. generic realtime dropped dynamic_rx or shard
                // exited), fail the tracked ACK immediately so dispatch_dynamic_command_file never hangs (ENG-P1-11).
                let mut dyn_rx_fwd = dyn_rx;
                let dyn_fanout_handle = tokio::spawn(async move {
                    while let Some(cmd) = dyn_rx_fwd.recv().await {
                        let mut any_failed = false;
                        for tx in &shard_dyn_txs {
                            if tx.send(cmd.clone()).await.is_err() {
                                any_failed = true;
                            }
                        }
                        if any_failed {
                            if let DynamicTableCommand::Tracked { ref ack, .. } = cmd {
                                ack.fail();
                            }
                        }
                    }
                });

                // Monitor all shards via JoinSet so ANY shard failure or panic triggers
                // immediate stop_tx broadcast to sibling shards instead of running half-broken.
                let mut first_err = None;
                while let Some(joined) = join_set.join_next().await {
                    match joined {
                        Ok(Ok(())) => {}
                        Ok(Err(e)) => {
                            api.suppress_pause_reports();
                            let _ = stop_tx.send(true);
                            if first_err.is_none() {
                                first_err = Some(e);
                            }
                        }
                        Err(je) => {
                            api.suppress_pause_reports();
                            let _ = stop_tx.send(true);
                            if first_err.is_none() {
                                first_err =
                                    Some(anyhow::anyhow!("shard worker task panicked: {}", je));
                            }
                        }
                    }
                }
                dyn_fanout_handle.abort();
                match first_err {
                    Some(e) => Err(e),
                    None => Ok(()),
                }
            }
        }
        TaskRuntimeSpec::Offline {
            config,
            biz_date,
            scheduled_for,
        } => rustcdc_engine::run_offline_task_with_wal(
            payload.task_id,
            payload.run_id,
            payload.fencing_token,
            biz_date,
            scheduled_for.as_deref(),
            Some(&payload.wal_dir),
            &payload.source_ds,
            &payload.target_ds,
            config,
            Some(&api),
            stop_rx,
        )
        .await
        .map(|_| ()),
    };

    match res {
        Ok(()) => Ok(0),
        Err(e) => {
            let msg = format!("{:#}", e);
            match classify_worker_error(payload.sync_mode, !payload.extra_source_ds.is_empty(), &msg)
            {
                WorkerErrorDisposition::LocalLeaseExpired => {
                    warn!("Worker exiting with code 50 (local lease self-fence): {}", msg);
                    Ok(50)
                }
                WorkerErrorDisposition::FencingConflict => {
                    warn!("Worker exiting with code 49 (fencing conflict): {}", msg);
                    Ok(49)
                }
                WorkerErrorDisposition::FatalRealtimePolicy => {
                    let fatal_msg = if msg.contains(FATAL_POLICY_PREFIX) {
                        msg
                    } else {
                        format!("{} {}", FATAL_POLICY_PREFIX, msg)
                    };
                    error!(
                        "Worker task={} exiting with code 42 (non-retryable policy/config error): {}",
                        payload.task_id, fatal_msg
                    );
                    // Always guarantee primary control-plane handle reports terminal `failed` status
                    // before returning code 42 (including errors originating from extra shards or early checks).
                    report_worker_terminal_failure(&api, &payload, &fatal_msg).await;
                    Ok(42)
                }
                WorkerErrorDisposition::ErrorExit {
                    report_terminal_failure,
                } => {
                    error!("Worker task={} failed: {}", payload.task_id, msg);
                    if report_terminal_failure {
                        report_worker_terminal_failure(&api, &payload, &msg).await;
                    }
                    Ok(1)
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;
    use rustcdc_protocol::{BinlogPosition, TaskPhase};

    #[test]
    fn derive_multi_source_server_id_honors_range_and_rejects_undersized_range() {
        let mut map = BTreeMap::new();
        map.insert("server-id".to_string(), "5400-5405".to_string());
        let adv = EffectiveAdvancedParams::from_maps(&[&map]);
        let s0 = derive_multi_source_server_id(&adv, 7, 0, 10, 3).unwrap();
        let s1 = derive_multi_source_server_id(&adv, 7, 1, 20, 3).unwrap();
        let s2 = derive_multi_source_server_id(&adv, 7, 2, 30, 3).unwrap();
        assert!((5400..=5405).contains(&s0));
        assert!((5400..=5405).contains(&s1));
        assert!((5400..=5405).contains(&s2));
        assert_ne!(s0, s1);
        assert_ne!(s1, s2);
        assert_ne!(s0, s2);

        // Range of 2 IDs for 3 shards MUST fail fast
        let mut small = BTreeMap::new();
        small.insert("server-id".to_string(), "5400-5401".to_string());
        let adv_small = EffectiveAdvancedParams::from_maps(&[&small]);
        let err = derive_multi_source_server_id(&adv_small, 7, 0, 10, 3).unwrap_err();
        assert!(err.to_string().contains(FATAL_POLICY_PREFIX));

        // Auto mode: primary is in 100_000..=899_999, extra shards in 1_000_000..=1_999_999 with zero collisions
        let adv_auto = EffectiveAdvancedParams::default();
        let (p_sid, extra_sids) =
            derive_all_multi_source_server_ids(&adv_auto, 7, 1, &[2, 3, 4, 5, 6]).unwrap();
        assert!((100_000..=899_999).contains(&p_sid));
        let mut seen = std::collections::HashSet::new();
        seen.insert(p_sid);
        for sid in extra_sids {
            assert!((1_000_000..=1_999_999).contains(&sid));
            assert!(seen.insert(sid));
        }
    }

    #[tokio::test]
    async fn dispatch_dynamic_command_file_returns_false_promptly_when_shard_drops_or_fails() {
        let content = r#"{"added_tables":[{"database":"app","table":"orders"}]}"#;
        let (dyn_tx, mut dyn_rx) = mpsc::channel::<DynamicTableCommand>(8);
        let (_stop_tx, mut stop_rx) = watch::channel(false);

        // Simulate a fanout where one of 2 shards fails/drops and calls ack.fail()
        let consumer = tokio::spawn(async move {
            if let Some(DynamicTableCommand::Tracked { ack, .. }) = dyn_rx.recv().await {
                ack.fail();
            }
        });
        let ok = tokio::time::timeout(
            Duration::from_secs(2),
            dispatch_dynamic_command_file(content, 2, &dyn_tx, &mut stop_rx),
        )
        .await
        .expect("dispatch must not hang on ack.fail()");
        assert!(!ok);
        let _ = consumer.await;

        // Simulate consumer dropping DynamicCommandAck without completing or failing
        let (dyn_tx2, mut dyn_rx2) = mpsc::channel::<DynamicTableCommand>(8);
        let consumer2 = tokio::spawn(async move {
            let _received = dyn_rx2.recv().await;
            // dropped without complete()
        });
        let ok2 = tokio::time::timeout(
            Duration::from_secs(2),
            dispatch_dynamic_command_file(content, 2, &dyn_tx2, &mut stop_rx),
        )
        .await
        .expect("dispatch must not hang when consumer drops ack");
        assert!(!ok2);
        let _ = consumer2.await;
    }

    #[test]
    fn multi_source_initial_checkpoint_merges_local_shard_wals_and_clears_reset_sentinel() {
        let dir = std::env::temp_dir().join(format!(
            "xsync_multi_wal_test_{}",
            uuid::Uuid::new_v4()
        ));
        let shard_dir = dir.join("shard_202");
        fs::create_dir_all(&shard_dir).unwrap();

        let p_wal = LocalCheckpointStore::new(dir.join("task_99.wal.json"));
        let mut p_cp = CheckpointState::new(99, 5);
        p_cp.phase = TaskPhase::Incremental;
        p_cp.binlog = Some(BinlogPosition {
            file: "mysql-bin.000005".into(),
            pos: 500,
            gtid_set: Some("u1:1-50".into()),
        });
        p_wal.save(&p_cp).unwrap();

        let s_wal = LocalCheckpointStore::new(shard_dir.join("task_99.wal.json"));
        let mut s_cp = CheckpointState::new(99, 5);
        s_cp.phase = TaskPhase::Incremental;
        s_cp.binlog = Some(BinlogPosition {
            file: "mysql-bin.000008".into(),
            pos: 800,
            gtid_set: Some("u2:1-80".into()),
        });
        s_wal.save(&s_cp).unwrap();

        // Remote has older fencing_token=4 -> local primary & shard WALs win!
        let remote_old = CheckpointState::new(99, 4);
        let merged =
            build_multi_source_initial_checkpoint(&dir, 99, 6, &[202], Some(&remote_old));
        assert!(!merged.reset);
        assert_eq!(merged.fencing_token, 6);
        assert_eq!(merged.binlog.as_ref().unwrap().pos, 500);
        assert_eq!(
            merged.shards.get("202").unwrap().binlog.as_ref().unwrap().pos,
            800
        );

        // Remote reset=true -> wipes ALL local primary + shard WAL files (both .wal.json & .checkpoint.json)
        let p_ckpt = LocalCheckpointStore::new(dir.join("task_99.checkpoint.json"));
        p_ckpt.save(&p_cp).unwrap();
        let s_ckpt = LocalCheckpointStore::new(shard_dir.join("task_99.checkpoint.json"));
        s_ckpt.save(&s_cp).unwrap();

        let mut remote_reset = CheckpointState::new(99, 7);
        remote_reset.phase = TaskPhase::Reset;
        let reset_cp =
            build_multi_source_initial_checkpoint(&dir, 99, 7, &[202], Some(&remote_reset));
        assert!(!reset_cp.reset);
        assert!(reset_cp.binlog.is_none());
        assert!(reset_cp.shards.is_empty());
        assert!(!dir.join("task_99.wal.json").exists());
        assert!(!dir.join("task_99.checkpoint.json").exists());
        assert!(!shard_dir.join("task_99.wal.json").exists());
        assert!(!shard_dir.join("task_99.checkpoint.json").exists());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn parse_dynamic_commands_supports_server_action_and_legacy_schemas() {
        // Server-originated `action: add_tables` with both `database`/`table` and `source_db`/`source_table`
        let add_payload = r#"{"action":"add_tables","tables":[{"database":"shop","table":"orders"},{"source_db":"shop","source_table":"items"}]}"#;
        let cmds = parse_dynamic_commands(add_payload);
        assert_eq!(cmds.len(), 1);
        match &cmds[0] {
            DynamicTableCommand::AddTables(tbls) => {
                assert_eq!(
                    tbls,
                    &vec![
                        ("shop".to_string(), "orders".to_string()),
                        ("shop".to_string(), "items".to_string())
                    ]
                );
            }
            other => panic!("expected AddTables, got {:?}", other),
        }

        // Server-originated `action: recover_table`
        let rec_payload =
            r#"{"action":"recover_table","source_db":"crm","source_table":"users"}"#;
        let cmds = parse_dynamic_commands(rec_payload);
        assert_eq!(cmds.len(), 1);
        match &cmds[0] {
            DynamicTableCommand::RecoverTable {
                source_db,
                source_table,
            } => {
                assert_eq!(source_db, "crm");
                assert_eq!(source_table, "users");
            }
            other => panic!("expected RecoverTable, got {:?}", other),
        }

        // Server-originated `action: resnapshot_table` using database/table fallback
        let resnap_payload =
            r#"{"action":"resnapshot_table","database":"erp","table":"invoices"}"#;
        let cmds = parse_dynamic_commands(resnap_payload);
        assert_eq!(cmds.len(), 1);
        match &cmds[0] {
            DynamicTableCommand::ResnapshotTable {
                source_db,
                source_table,
            } => {
                assert_eq!(source_db, "erp");
                assert_eq!(source_table, "invoices");
            }
            other => panic!("expected ResnapshotTable, got {:?}", other),
        }

        // Legacy schemas continue working
        let legacy = r#"{"added_tables":[{"database":"a","table":"b"}],"recover_tables":[{"database":"c","table":"d"}],"resnapshot_tables":[{"database":"e","table":"f"}]}"#;
        assert_eq!(parse_dynamic_commands(legacy).len(), 3);

        // Unknown / malformed payload yields empty
        assert!(parse_dynamic_commands(r#"{"action":"bogus","foo":1}"#).is_empty());
        assert!(parse_dynamic_commands("not-json").is_empty());
    }

    #[tokio::test]
    async fn dispatch_dynamic_command_file_rejects_nonempty_malformed_payload() {
        let (dyn_tx, _dyn_rx) = mpsc::channel::<DynamicTableCommand>(4);
        let (_stop_tx, mut stop_rx) = watch::channel(false);

        // Truly empty/whitespace payload is safely consumed
        assert_eq!(
            dispatch_dynamic_command_file_detailed("   \n\t ", 1, &dyn_tx, &mut stop_rx).await,
            DynamicDispatchOutcome::Consumed
        );

        // Unknown action or invalid JSON MUST NOT be silently treated as consumed (AGT-01)
        assert_eq!(
            dispatch_dynamic_command_file_detailed(
                r#"{"action":"unknown_op","source_db":"a","source_table":"b"}"#,
                1,
                &dyn_tx,
                &mut stop_rx
            )
            .await,
            DynamicDispatchOutcome::Malformed
        );
        assert_eq!(
            dispatch_dynamic_command_file_detailed("{broken json", 1, &dyn_tx, &mut stop_rx).await,
            DynamicDispatchOutcome::Malformed
        );
    }

    #[test]
    fn worker_error_classification_protects_offline_and_reports_multi_source_failures() {
        let fatal_msg = format!("{} invalid regex", FATAL_POLICY_PREFIX);
        // AGT-06: Offline tasks must NOT hit FatalRealtimePolicy (would double-report rows_written=0)
        assert_eq!(
            classify_worker_error(SyncMode::Offline, false, &fatal_msg),
            WorkerErrorDisposition::ErrorExit {
                report_terminal_failure: false
            }
        );
        // Realtime single-source fatal policy error hits FatalRealtimePolicy (exit 42)
        assert_eq!(
            classify_worker_error(SyncMode::Realtime, false, &fatal_msg),
            WorkerErrorDisposition::FatalRealtimePolicy
        );
        // Single-source non-fatal error returns exit 1 without duplicate terminal report
        assert_eq!(
            classify_worker_error(SyncMode::Realtime, false, "connection reset by peer"),
            WorkerErrorDisposition::ErrorExit {
                report_terminal_failure: false
            }
        );
        // AGT-16: Multi-source non-fatal error/panic MUST report terminal failure before exit 1
        assert_eq!(
            classify_worker_error(SyncMode::Realtime, true, "shard worker task panicked: boom"),
            WorkerErrorDisposition::ErrorExit {
                report_terminal_failure: true
            }
        );
        assert_eq!(
            classify_worker_error(SyncMode::Realtime, true, "LOCAL_LEASE_EXPIRED"),
            WorkerErrorDisposition::LocalLeaseExpired
        );
        assert_eq!(
            classify_worker_error(SyncMode::Realtime, true, "FENCING_CONFLICT"),
            WorkerErrorDisposition::FencingConflict
        );
    }

    #[test]
    fn multi_source_checkpoint_drops_stale_local_shard_wal_absent_from_newer_remote() {
        // AGT-09: Remote has strictly higher fencing_token and omits shard "202" ->
        // local stale shard WAL MUST be ignored and deleted rather than resurrected.
        let dir = std::env::temp_dir().join(format!(
            "xsync_multi_wal_agt09_{}",
            uuid::Uuid::new_v4()
        ));
        let shard_dir = dir.join("shard_202");
        fs::create_dir_all(&shard_dir).unwrap();

        let s_wal = LocalCheckpointStore::new(shard_dir.join("task_77.wal.json"));
        let mut stale_shard = CheckpointState::new(77, 5);
        stale_shard.phase = TaskPhase::Incremental;
        stale_shard.binlog = Some(BinlogPosition {
            file: "mysql-bin.000001".into(),
            pos: 123,
            gtid_set: Some("old-gtid:1-5".into()),
        });
        s_wal.save(&stale_shard).unwrap();

        let mut remote_newer = CheckpointState::new(77, 8);
        remote_newer.phase = TaskPhase::Incremental;
        remote_newer.binlog = Some(BinlogPosition {
            file: "mysql-bin.000010".into(),
            pos: 999,
            gtid_set: Some("new-gtid:1-99".into()),
        });

        let built =
            build_multi_source_initial_checkpoint(&dir, 77, 9, &[202], Some(&remote_newer));
        assert!(
            !built.shards.contains_key("202"),
            "stale pre-reset shard WAL must not be resurrected"
        );
        assert!(
            !shard_dir.join("task_77.wal.json").exists(),
            "stale local shard WAL file should be removed from disk"
        );
        let _ = fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn parent_process_exited_detects_ppid_change() {
        assert!(!parent_process_exited(1234, 1234));
        assert!(parent_process_exited(1234, 1));
        assert!(parent_process_exited(1234, 5678));
    }
}
