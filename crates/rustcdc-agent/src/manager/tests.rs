use super::commands::{
    await_reload_file_consumption, handle_node_command, has_active_or_starting_realtime_worker,
    queue_reload_tables_file, TEST_CONNECTION_TIMEOUT,
};
use super::dedup::{
    persist_snapshot, CommandDedupState, HandledCommandStore, InFlightCommandGuard,
};
use super::lifecycle::{
    configure_worker_command, deliver_bootstrap_stdin, gracefully_stop_all_workers_with_timeout,
    wait_for_pending_stop, SENSITIVE_WORKER_ENV_VARS,
};
#[cfg(unix)]
use super::lifecycle::send_sigterm;
use super::metrics::{
    compute_linux_proc_cpu_pct, compute_sysinfo_update_pids, detect_local_ip, extract_probe_addr,
    parse_linux_proc_stat_ticks, parse_linux_proc_statm_rss_mb, LinuxCpuTimes,
};
use super::reconcile::{execute_reconcile_command, RECONCILE_COMMAND_TIMEOUT};
use super::state::{
    count_occupied_slots, drain_spawned_workers, graceful_stop_timeout, remaining_until,
    self_fence_cutoff, stop_command_matches_worker, take_matching_pending_spawned, worker_key,
    ManagedWorker, PendingSpawnedQueue, StartingWorkerEntry, StartingWorkerGuard,
    StartingWorkersMap, StoppingWorkerEntry, StoppingWorkersGuard, StoppingWorkersMap,
};
use super::{
    dynamic_command_dir_path, dynamic_command_file_path, stop_marker_for_worker, stop_marker_path,
    ManagerConfig,
};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::{watch, Mutex as TokioMutex, Semaphore};
use rustcdc_engine::ControlPlaneClient;
use rustcdc_protocol::{CommandAckRequest, CommandType, NodeCommand, SyncMode};

#[test]
fn linux_cpu_sampler_handles_normal_multicore_and_iowait_regression() {
    let stat1 = "cpu  10000 0 2000 90000 500 100 100 0 0 0\ncpu0 2500 0 500 22500 125 25 25 0 0 0\n";
    let stat2 = "cpu  10116 0 2009 90872 500 100 103 0 0 0\n";
    let t1 = LinuxCpuTimes::parse_proc_stat(stat1).unwrap();
    let t2 = LinuxCpuTimes::parse_proc_stat(stat2).unwrap();
    // busy = 116 + 9 + 3 = 128, idle = 872, total = 1000 => 12.8%
    assert_eq!(t2.usage_pct_since(&t1, 100), Some(12.8));

    // Simulate Linux NO_HZ_IDLE non-monotonic iowait dropping by 500 ticks:
    // sysinfo 0.32.1 subtracts totals (total_delta=500-500=0 -> fallback 1 -> 100.0%!),
    // whereas per-field saturating_sub stays accurate at 10.0%.
    let prev = LinuxCpuTimes {
        user: 1000,
        nice: 0,
        system: 0,
        idle: 9000,
        iowait: 500,
        irq: 0,
        softirq: 0,
        steal: 0,
    };
    let cur = LinuxCpuTimes {
        user: 1050,
        nice: 0,
        system: 0,
        idle: 9450,
        iowait: 0,
        irq: 0,
        softirq: 0,
        steal: 0,
    };
    assert_eq!(cur.usage_pct_since(&prev, 100), Some(10.0));

    // Reject stalled / anomalously small tick deltas instead of emitting 100%
    let tiny = LinuxCpuTimes {
        user: 1005,
        nice: 0,
        system: 0,
        idle: 8999,
        iowait: 500,
        irq: 0,
        softirq: 0,
        steal: 0,
    };
    assert_eq!(tiny.usage_pct_since(&prev, 100), None);
}

#[test]
fn stop_command_verifies_run_id_and_fencing_token_for_workers() {
    // Stale Stop for old run_id=10 MUST NOT kill newly restarted realtime worker run_id=11
    assert!(!stop_command_matches_worker(42, 11, 5, 42, Some(10), None));
    // Exact run_id match stops worker
    assert!(stop_command_matches_worker(42, 11, 5, 42, Some(11), None));
    // Task-level Stop without run_id (None or 0) stops any run of that task
    assert!(stop_command_matches_worker(42, 11, 5, 42, None, None));
    assert!(stop_command_matches_worker(42, 11, 5, 42, Some(0), None));
    // Different task_id never matches
    assert!(!stop_command_matches_worker(42, 11, 5, 99, None, None));

    // AGT-04: Stale Stop with older fencing_token MUST NOT stop newer lease holder
    assert!(!stop_command_matches_worker(42, 11, 5, 42, Some(11), Some(4)));
    assert!(!stop_command_matches_worker(42, 11, 5, 42, None, Some(4)));
    // Matching or newer fencing_token is allowed
    assert!(stop_command_matches_worker(42, 11, 5, 42, Some(11), Some(5)));
    assert!(stop_command_matches_worker(42, 11, 5, 42, None, Some(6)));
}

#[test]
fn in_flight_command_guard_clears_on_drop_and_persists_on_record() {
    let dir = std::env::temp_dir().join(format!(
        "xsync_handled_cmd_test_{}",
        uuid::Uuid::new_v4()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let store = Arc::new(Mutex::new(HandledCommandStore::load(&dir)));

    // Unrecorded drop (e.g. panic / early return) MUST release in_flight so retries proceed
    assert!(matches!(
        store.lock().unwrap().begin(101),
        CommandDedupState::Proceed
    ));
    {
        let _guard = InFlightCommandGuard::new(store.clone(), 101);
        assert!(matches!(
            store.lock().unwrap().begin(101),
            CommandDedupState::InFlight
        ));
    }
    assert!(matches!(
        store.lock().unwrap().begin(101),
        CommandDedupState::Proceed
    ));

    // Recorded guard persists durable ACK to disk
    let guard = InFlightCommandGuard::new(store.clone(), 101);
    guard.record(CommandAckRequest {
        status: "done".into(),
        message: None,
        result: None,
    });
    assert!(matches!(
        store.lock().unwrap().begin(101),
        CommandDedupState::AlreadyDone(_)
    ));
    let reloaded = HandledCommandStore::load(&dir);
    assert!(reloaded.entries.contains_key(&101));
    assert_eq!(graceful_stop_timeout().as_secs(), 120);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn dedup_persist_cleans_tmp_on_rename_failure_and_prevents_stale_generation_overwrite() {
    // AGT-17: 1) Temp file is cleaned up even when fs::rename fails (target is non-empty dir)
    let dir = std::env::temp_dir().join(format!(
        "xsync_dedup_rename_fail_{}",
        uuid::Uuid::new_v4()
    ));
    let blocking_dir = dir.join("handled_commands.json");
    std::fs::create_dir_all(&blocking_dir).unwrap();
    std::fs::write(blocking_dir.join("keep"), b"x").unwrap();

    let mut store = HandledCommandStore::load(&dir);
    let snap = store
        .record_in_memory(
            501,
            CommandAckRequest {
                status: "done".into(),
                message: None,
                result: None,
            },
        )
        .unwrap();
    persist_snapshot(snap);
    let leftover_tmps: Vec<_> = std::fs::read_dir(&dir)
        .unwrap()
        .flatten()
        .filter(|e| e.file_name().to_string_lossy().contains(".tmp."))
        .collect();
    assert!(
        leftover_tmps.is_empty(),
        "tmp file must be cleaned up when rename fails"
    );
    let _ = std::fs::remove_dir_all(&dir);

    // 2) Out-of-order older snapshot must NEVER overwrite a newer generation already on disk
    let dir2 = std::env::temp_dir().join(format!(
        "xsync_dedup_gen_order_{}",
        uuid::Uuid::new_v4()
    ));
    std::fs::create_dir_all(&dir2).unwrap();
    let mut store2 = HandledCommandStore::load(&dir2);
    let snap1 = store2
        .record_in_memory(
            1,
            CommandAckRequest {
                status: "done".into(),
                message: None,
                result: None,
            },
        )
        .unwrap();
    let snap2 = store2
        .record_in_memory(
            2,
            CommandAckRequest {
                status: "done".into(),
                message: None,
                result: None,
            },
        )
        .unwrap();
    // Persist newer snap2 first, then older snap1
    persist_snapshot(snap2);
    persist_snapshot(snap1);
    let reloaded = HandledCommandStore::load(&dir2);
    assert!(reloaded.entries.contains_key(&1));
    assert!(
        reloaded.entries.contains_key(&2),
        "older snapshot must not clobber newer generation on disk"
    );
    let _ = std::fs::remove_dir_all(&dir2);
}

fn dummy_managed_worker(task_id: i64, run_id: i64) -> ManagedWorker {
    dummy_managed_worker_with_fencing(task_id, run_id, 1)
}

fn dummy_managed_worker_with_fencing(
    task_id: i64,
    run_id: i64,
    fencing_token: i64,
) -> ManagedWorker {
    ManagedWorker {
        task_id,
        run_id,
        fencing_token,
        sync_mode: SyncMode::Realtime,
        max_restarts: 3,
        restart_count: 0,
        started_at: Instant::now(),
        crash_times: vec![],
        backoff_secs: 5,
        next_restart_at: None,
        intentionally_stopped: false,
        child: None,
        pid: 0,
    }
}

#[test]
fn managed_worker_omits_bootstrap_payload_from_ram() {
    // AGT-12: ManagedWorker should stay lean without pinning multi-MB WorkerBootstrapPayload
    assert!(
        std::mem::size_of::<ManagedWorker>() < 512,
        "ManagedWorker unexpectedly large: {} bytes",
        std::mem::size_of::<ManagedWorker>()
    );
}

#[tokio::test]
async fn start_stop_race_and_wait_for_pending_stop_panic_cleanup() {
    // 1. CORE-P0-3: Once Stop sets cancel_flag under starting_workers lock, Start's
    //    atomic commit_spawned MUST refuse to enqueue into pending_spawned.
    let starting: StartingWorkersMap = Arc::new(Mutex::new(HashMap::new()));
    let pending: PendingSpawnedQueue = Arc::new(Mutex::new(Vec::new()));
    let cancel = Arc::new(AtomicBool::new(false));
    let (tx, rx) = watch::channel(false);
    starting.lock().unwrap().insert(
        (42, 0),
        StartingWorkerEntry {
            run_id: 10,
            fencing_token: 1,
            done_rx: rx.clone(),
            cancel_flag: cancel.clone(),
        },
    );
    let mut sguard = StartingWorkerGuard::new(starting.clone(), (42, 0), tx);

    // Concurrent Stop sets cancel_flag
    cancel.store(true, Ordering::Release);
    let res = sguard.commit_spawned(&cancel, &pending, (42, 0), dummy_managed_worker(42, 10));
    assert!(res.is_some(), "cancelled Start must not enqueue worker");
    assert!(pending.lock().unwrap().is_empty());
    drop(sguard);
    assert!(starting.lock().unwrap().is_empty());
    assert!(*rx.borrow());

    // 2. CORE-P0-3 + AGT-04: If Start commits right BEFORE Stop arrives, Stop drains matching
    //    fencing_token from pending_spawned while preserving strictly newer fencing_token entries.
    let cancel2 = Arc::new(AtomicBool::new(false));
    let (tx2, rx2) = watch::channel(false);
    starting.lock().unwrap().insert(
        (43, 0),
        StartingWorkerEntry {
            run_id: 11,
            fencing_token: 5,
            done_rx: rx2.clone(),
            cancel_flag: cancel2.clone(),
        },
    );
    let mut sguard2 = StartingWorkerGuard::new(starting.clone(), (43, 0), tx2);
    assert!(sguard2
        .commit_spawned(
            &cancel2,
            &pending,
            (43, 0),
            dummy_managed_worker_with_fencing(43, 11, 5)
        )
        .is_none());
    assert!(starting.lock().unwrap().is_empty());
    assert!(*rx2.borrow());
    // Stale Stop with fencing_token=4 MUST NOT drain fencing_token=5 worker
    let stale_drained = take_matching_pending_spawned(&pending, 43, Some(11), Some(4));
    assert!(stale_drained.is_empty());
    assert_eq!(pending.lock().unwrap().len(), 1);
    // Matching fencing_token=5 drains cleanly
    let drained = take_matching_pending_spawned(&pending, 43, Some(11), Some(5));
    assert_eq!(drained.len(), 1);
    assert!(drained[0].1.intentionally_stopped);
    assert!(pending.lock().unwrap().is_empty());

    // 3. ENG-P1-5: Dropped watch::Sender (panic) MUST NOT spin forever in wait_for_pending_stop
    let stopping: StoppingWorkersMap = Arc::new(Mutex::new(HashMap::new()));
    let (stx, srx) = watch::channel(false);
    stopping.lock().unwrap().insert(
        (77, 0),
        StoppingWorkerEntry {
            run_id: 1,
            fencing_token: 1,
            done_rx: srx,
        },
    );
    drop(stx); // Simulate panic dropping sender without sending true
    tokio::time::timeout(Duration::from_secs(2), wait_for_pending_stop(&stopping, (77, 0)))
        .await
        .expect("wait_for_pending_stop must exit promptly on dropped sender");
    assert!(!stopping.lock().unwrap().contains_key(&(77, 0)));

    // 4. OPS-P1-1: Shared single deadline saturates cleanly to 0 across sequential phases
    let t0 = Instant::now();
    let deadline = t0 + Duration::from_secs(45);
    assert_eq!(
        remaining_until(deadline, t0 + Duration::from_secs(20)),
        Duration::from_secs(25)
    );
    assert_eq!(
        remaining_until(deadline, t0 + Duration::from_secs(50)),
        Duration::ZERO
    );
}

#[test]
fn worker_keys_paths_cutoff_and_slot_accounting_helpers() {
    use std::path::Path;

    assert_eq!(worker_key(SyncMode::Realtime, 7, 99), (7, 0));
    assert_eq!(worker_key(SyncMode::Offline, 7, 99), (7, 99));

    // AGT-02: self_fence_cutoff strictly tighter than 75s TASK_LEASE_TTL_SECS
    assert_eq!(self_fence_cutoff(75), Duration::from_secs(55));
    assert_eq!(self_fence_cutoff(45), Duration::from_secs(25));
    assert_eq!(self_fence_cutoff(25), Duration::from_secs(15));
    assert_eq!(self_fence_cutoff(10), Duration::from_secs(15));

    // AGT-10: per-run stop marker files for BOTH Realtime and Offline when run_id > 0
    let wal = Path::new("/tmp/xsync_wal");
    assert_eq!(stop_marker_path(wal, 7), wal.join("task_7.stop"));
    assert_eq!(
        stop_marker_for_worker(wal, SyncMode::Realtime, 7, 99),
        wal.join("task_7_run_99.stop")
    );
    assert_eq!(
        stop_marker_for_worker(wal, SyncMode::Realtime, 7, 0),
        wal.join("task_7.stop")
    );
    assert_eq!(
        stop_marker_for_worker(wal, SyncMode::Offline, 7, 99),
        wal.join("task_7_run_99.stop")
    );
    assert_eq!(
        dynamic_command_file_path(wal, 7),
        wal.join("task_7.dyn.jsonl")
    );
    assert_eq!(dynamic_command_dir_path(wal, 7), wal.join("dyn_task_7"));

    let mut workers = HashMap::new();
    // Idle worker (no child, no next_restart_at) must not occupy a slot
    workers.insert((1, 0), dummy_managed_worker(1, 10));
    // Backoff-restarting worker must occupy a slot
    let mut restarting = dummy_managed_worker(2, 20);
    restarting.next_restart_at = Some(Instant::now() + Duration::from_secs(10));
    workers.insert((2, 0), restarting);

    let stopping: StoppingWorkersMap = Arc::new(Mutex::new(HashMap::new()));
    let starting: StartingWorkersMap = Arc::new(Mutex::new(HashMap::new()));
    let pending: PendingSpawnedQueue = Arc::new(Mutex::new(Vec::new()));

    let (_stx1, srx1) = watch::channel(false);
    let (_stx2, srx2) = watch::channel(false);
    // Key (2, 0) overlaps with `workers`, key (3, 0) is unique
    stopping.lock().unwrap().insert(
        (2, 0),
        StoppingWorkerEntry {
            run_id: 20,
            fencing_token: 1,
            done_rx: srx1,
        },
    );
    stopping.lock().unwrap().insert(
        (3, 0),
        StoppingWorkerEntry {
            run_id: 30,
            fencing_token: 1,
            done_rx: srx2,
        },
    );

    let (_tx3, rx3) = watch::channel(false);
    starting.lock().unwrap().insert(
        (4, 0),
        StartingWorkerEntry {
            run_id: 40,
            fencing_token: 1,
            done_rx: rx3,
            cancel_flag: Arc::new(AtomicBool::new(false)),
        },
    );

    let mut pending_active = dummy_managed_worker(5, 50);
    pending_active.next_restart_at = Some(Instant::now() + Duration::from_secs(5));
    pending.lock().unwrap().push(((5, 0), pending_active));
    pending
        .lock()
        .unwrap()
        .push(((6, 0), dummy_managed_worker(6, 60)));

    // Occupied unique keys: (2,0), (3,0), (4,0), (5,0) => 4
    assert_eq!(
        count_occupied_slots(&workers, &stopping, &starting, &pending),
        4
    );

    // StoppingWorkersGuard removes matching channel on drop, preserving newer replacement channel
    let (gtx1, grx1) = watch::channel(false);
    let (gtx2, grx2) = watch::channel(false);
    let (_gtx2_new, grx2_new) = watch::channel(false);
    let gmap: StoppingWorkersMap = Arc::new(Mutex::new(HashMap::new()));
    gmap.lock().unwrap().insert(
        (10, 0),
        StoppingWorkerEntry {
            run_id: 1,
            fencing_token: 1,
            done_rx: grx1.clone(),
        },
    );
    gmap.lock().unwrap().insert(
        (11, 0),
        StoppingWorkerEntry {
            run_id: 2,
            fencing_token: 1,
            done_rx: grx2_new,
        },
    );
    let guard = StoppingWorkersGuard::new(gmap.clone(), vec![((10, 0), gtx1), ((11, 0), gtx2)]);
    guard.finish();
    assert!(*grx1.borrow());
    assert!(*grx2.borrow());
    assert!(!gmap.lock().unwrap().contains_key(&(10, 0)));
    assert!(gmap.lock().unwrap().contains_key(&(11, 0)));
}

#[test]
fn queue_reload_tables_file_is_deterministic_idempotent_and_requires_task_id() {
    let dir = std::env::temp_dir().join(format!(
        "xsync_reload_cmd_test_{}",
        uuid::Uuid::new_v4()
    ));
    let cfg = ManagerConfig {
        api_url: "http://127.0.0.1:16002".into(),
        node_key: "nk".into(),
        node_secret: "ns".into(),
        max_slots: 4,
        wal_dir: dir.clone(),
        heartbeat_interval_secs: 5,
    };

    let missing_tid = NodeCommand {
        command_id: 1,
        command_type: CommandType::ReloadTables,
        task_id: None,
        run_id: None,
        payload: serde_json::json!({}),
        created_at: chrono::Utc::now(),
    };
    assert!(queue_reload_tables_file(&missing_tid, &cfg).is_err());

    let cmd = NodeCommand {
        command_id: 42,
        command_type: CommandType::ReloadTables,
        task_id: Some(9),
        run_id: None,
        payload: serde_json::json!({"action": "add_tables", "tables": [{"database": "shop", "table": "orders"}]}),
        created_at: chrono::Utc::now(),
    };
    let path1 = queue_reload_tables_file(&cmd, &cfg).unwrap();
    let path2 = queue_reload_tables_file(&cmd, &cfg).unwrap();
    assert_eq!(path1, path2, "AGT-15: redelivery must map to same deterministic filename");
    assert!(path1.starts_with(dynamic_command_dir_path(&dir, 9)));
    assert_eq!(
        path1.file_name().unwrap().to_string_lossy(),
        "00000000000000000042.json"
    );
    let entries_count = std::fs::read_dir(dynamic_command_dir_path(&dir, 9))
        .unwrap()
        .count();
    assert_eq!(entries_count, 1, "redelivery must overwrite idempotently without duplicates");
    let raw = std::fs::read_to_string(&path1).unwrap();
    let val: serde_json::Value = serde_json::from_str(&raw).unwrap();
    assert_eq!(val["tables"][0]["table"], "orders");

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn reload_tables_timeout_removes_stale_file_and_returns_failed_ack() {
    // AGT-15: Unconsumed file must be deleted on timeout and report terminal `failed` ACK
    let dir = std::env::temp_dir().join(format!(
        "xsync_reload_timeout_test_{}",
        uuid::Uuid::new_v4()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let file_path = dir.join("00000000000000000099.json");
    std::fs::write(&file_path, br#"{"action":"add_tables","tables":[]}"#).unwrap();

    let ack = await_reload_file_consumption(99, &file_path, Duration::from_millis(80)).await;
    assert_eq!(ack.status, "failed");
    assert!(!file_path.exists(), "stale command file must be deleted on timeout");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn worker_command_strips_sensitive_control_plane_env_vars() {
    // AGT-05: Every control-plane/agent secret must be explicitly removed from child env
    let mut cmd = tokio::process::Command::new("echo");
    configure_worker_command(&mut cmd);
    let envs: HashMap<String, Option<String>> = cmd
        .as_std()
        .get_envs()
        .map(|(k, v)| {
            (
                k.to_string_lossy().to_string(),
                v.map(|val| val.to_string_lossy().to_string()),
            )
        })
        .collect();
    for var in SENSITIVE_WORKER_ENV_VARS {
        assert_eq!(
            envs.get(*var),
            Some(&None),
            "sensitive env var {} must be explicitly removed from worker child process",
            var
        );
    }
}

#[test]
fn linux_per_worker_proc_parsers_and_sysinfo_eviction_work_accurately() {
    // AGT-11: /proc/<pid>/stat with spaces and parens inside (comm)
    let stat_line = "4321 (rustcdc (worker 1)) S 100 4321 100 0 -1 4194304 10 0 2 0 150 50 0 0 20 0 4 0 987654 12345 100";
    let (ticks, starttime) = parse_linux_proc_stat_ticks(stat_line).unwrap();
    assert_eq!(ticks, 200);
    assert_eq!(starttime, 987654);

    // 50 ticks over 1.0s at CLK_TCK=100 => 50.0%
    assert_eq!(
        compute_linux_proc_cpu_pct(150, 987654, 200, 987654, 1.0, 100),
        Some(50.0)
    );
    // Reused PID (different starttime) must return None instead of bogus spike
    assert_eq!(
        compute_linux_proc_cpu_pct(150, 987654, 200, 999999, 1.0, 100),
        None
    );

    // /proc/<pid>/statm: 1024 resident pages * 4096 bytes = 4.0 MiB
    assert_eq!(
        parse_linux_proc_statm_rss_mb("5000 1024 200 10 0 800 0", 4096),
        Some(4.0)
    );

    // Non-Linux sysinfo eviction list includes exited PIDs once
    let prev: HashSet<u32> = [101, 102, 103].into_iter().collect();
    let update = compute_sysinfo_update_pids(&prev, &[101, 104]);
    let update_set: HashSet<u32> = update.into_iter().collect();
    assert_eq!(update_set, [101, 102, 103, 104].into_iter().collect());
}

#[test]
fn extract_probe_addr_and_detect_local_ip_support_intranet_urls() {
    // AGT-18
    assert_eq!(
        extract_probe_addr("http://10.20.30.40:16002/api/v1"),
        Some("10.20.30.40:16002".to_string())
    );
    assert_eq!(
        extract_probe_addr("https://cp.internal/health"),
        Some("cp.internal:443".to_string())
    );
    assert_eq!(
        extract_probe_addr("http://[::1]:8080"),
        Some("[::1]:8080".to_string())
    );
    assert_eq!(
        extract_probe_addr("https://[2001:db8::1]/v1"),
        Some("[2001:db8::1]:443".to_string())
    );
    assert_eq!(
        extract_probe_addr("http://user:pass@10.0.0.2:9000"),
        Some("10.0.0.2:9000".to_string())
    );
    assert_eq!(extract_probe_addr(""), None);
    assert_eq!(
        detect_local_ip(Some("http://127.0.0.1:8080")).as_deref(),
        Some("127.0.0.1")
    );
}

#[tokio::test]
async fn gracefully_stop_all_workers_with_timeout_respects_short_self_fence_budget() {
    // AGT-02: Custom short budget (e.g., 5s for self-fence, 150ms in test) bounds total wait
    let dir = std::env::temp_dir().join(format!(
        "xsync_self_fence_timeout_{}",
        uuid::Uuid::new_v4()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let mut workers = HashMap::new();
    let stopping: StoppingWorkersMap = Arc::new(Mutex::new(HashMap::new()));
    let starting: StartingWorkersMap = Arc::new(Mutex::new(HashMap::new()));
    let pending: PendingSpawnedQueue = Arc::new(Mutex::new(Vec::new()));

    // Register a stuck stopping worker that never signals completion
    let (_stx, srx) = watch::channel(false);
    stopping.lock().unwrap().insert(
        (55, 0),
        StoppingWorkerEntry {
            run_id: 1,
            fencing_token: 1,
            done_rx: srx,
        },
    );

    let t0 = Instant::now();
    gracefully_stop_all_workers_with_timeout(
        &mut workers,
        &stopping,
        &starting,
        &pending,
        &dir,
        Duration::from_millis(150),
    )
    .await;
    assert!(
        t0.elapsed() < Duration::from_secs(2),
        "self-fence stop timeout must not wait for 120s graceful default"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(unix)]
#[tokio::test]
async fn send_sigterm_and_deliver_bootstrap_stdin_timeout_and_drain_spawned_nonblocking() {
    // AGT-19: Guard invalid pids & directly signal live process via POSIX kill(2)
    assert!(send_sigterm(0).is_err());
    assert!(send_sigterm(u32::MAX).is_err());

    let mut sleeper = tokio::process::Command::new("sleep")
        .arg("30")
        .kill_on_drop(true)
        .spawn()
        .expect("spawn sleep");
    let sleep_pid = sleeper.id().unwrap();
    send_sigterm(sleep_pid).expect("SIGTERM to live child must succeed");
    let _ = tokio::time::timeout(Duration::from_secs(2), sleeper.wait())
        .await
        .expect("sleep should exit promptly on SIGTERM");
    // Re-signalling exited PID returns Ok (ESRCH treated as benign)
    assert!(send_sigterm(sleep_pid).is_ok());

    // AGT-13: deliver_bootstrap_stdin times out cleanly if child refuses to drain stdin
    let mut stuck_child = tokio::process::Command::new("sleep")
        .arg("30")
        .stdin(std::process::Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .expect("spawn stuck child");
    // 1 MiB exceeds OS pipe buffer so write_all blocks until timeout
    let big_payload = vec![b'a'; 1024 * 1024];
    let err = deliver_bootstrap_stdin(&mut stuck_child, &big_payload, Duration::from_millis(120))
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("timed out"),
        "expected timeout error, got: {}",
        err
    );
    let _ = stuck_child.kill().await;
    let _ = stuck_child.wait().await;

    // AGT-10: drain_spawned_workers offloads stopping `prev` off the heartbeat loop
    let dir = std::env::temp_dir().join(format!(
        "xsync_drain_spawned_bg_{}",
        uuid::Uuid::new_v4()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let old_child = tokio::process::Command::new("sleep")
        .arg("30")
        .kill_on_drop(true)
        .spawn()
        .expect("spawn old worker");
    let old_pid = old_child.id().unwrap();
    let mut old_worker = dummy_managed_worker(88, 1);
    old_worker.child = Some(old_child);
    old_worker.pid = old_pid;

    let mut workers = HashMap::new();
    workers.insert((88, 0), old_worker);
    let stopping: StoppingWorkersMap = Arc::new(Mutex::new(HashMap::new()));
    let pending: PendingSpawnedQueue = Arc::new(Mutex::new(Vec::new()));
    pending
        .lock()
        .unwrap()
        .push(((88, 0), dummy_managed_worker(88, 2)));

    let t0 = Instant::now();
    drain_spawned_workers(&mut workers, &stopping, &pending, &dir);
    assert!(
        t0.elapsed() < Duration::from_millis(200),
        "drain_spawned_workers must not block heartbeat loop"
    );
    assert_eq!(workers.get(&(88, 0)).unwrap().run_id, 2);
    // Background task stops `prev` and clears its stopping_workers barrier
    tokio::time::timeout(
        Duration::from_secs(3),
        wait_for_pending_stop(&stopping, (88, 1)),
    )
    .await
    .expect("background stop of replaced worker should finish promptly");
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn reconcile_failure_reports_failed_status_to_control_plane() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    // AGT-07 + AGT-14: Verify bounded timeout constants and failure reporting on reconcile error
    assert_eq!(RECONCILE_COMMAND_TIMEOUT, Duration::from_secs(30 * 60));
    assert_eq!(TEST_CONNECTION_TIMEOUT, Duration::from_secs(30));

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let recorded_reports: Arc<Mutex<Vec<serde_json::Value>>> = Arc::new(Mutex::new(Vec::new()));
    let recorded_clone = recorded_reports.clone();

    let server = tokio::spawn(async move {
        for _ in 0..8 {
            let Ok((mut sock, _)) = listener.accept().await else {
                break;
            };
            let mut buf = vec![0u8; 8192];
            let n = sock.read(&mut buf).await.unwrap_or(0);
            if n == 0 {
                continue;
            }
            let req = String::from_utf8_lossy(&buf[..n]);
            let first_line = req.lines().next().unwrap_or("");
            if first_line.contains("/api/v1/agent/reconcile-report") {
                if let Some((_, body)) = req.split_once("\r\n\r\n") {
                    if let Ok(val) = serde_json::from_str::<serde_json::Value>(body) {
                        recorded_clone.lock().unwrap().push(val);
                    }
                }
                let resp = "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 11\r\nConnection: close\r\n\r\n{\"ok\":true}";
                let _ = sock.write_all(resp.as_bytes()).await;
                break;
            } else {
                // Fail bootstrap with non-retryable 404 so execute_reconcile_inner fails immediately
                let body = r#"{"error":"task not found"}"#;
                let resp = format!(
                    "HTTP/1.1 404 Not Found\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = sock.write_all(resp.as_bytes()).await;
            }
        }
    });

    let api = ControlPlaneClient::new(format!("http://{}", addr), "nk".into(), "ns".into()).unwrap();
    let cmd = NodeCommand {
        command_id: 901,
        command_type: CommandType::Reconcile,
        task_id: Some(77),
        run_id: None,
        payload: serde_json::json!({"reconcile_job_id": 777, "mode": "row_count"}),
        created_at: chrono::Utc::now(),
    };
    let res = execute_reconcile_command(cmd, &api).await;
    assert!(res.is_err());
    let _ = tokio::time::timeout(Duration::from_secs(2), server).await;

    let reports = recorded_reports.lock().unwrap();
    assert_eq!(reports.len(), 1, "reconcile failure must report status=failed");
    assert_eq!(reports[0]["reconcile_job_id"], 777);
    assert_eq!(reports[0]["status"], "failed");
    assert!(reports[0]["details"][0]["error"].as_str().is_some());
}

#[tokio::test]
async fn handle_node_command_nonblocking_ack_pause_barriers_orphan_marker_and_reload_failfast() {
    use tokio::net::TcpListener;

    // AGT-08: Control plane that accepts TCP and stalls forever on /ack must NOT stall main loop
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let _stalled_server = tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((sock, _)) = listener.accept().await {
            held.push(sock);
        }
    });

    let dir = std::env::temp_dir().join(format!(
        "xsync_cmd_behavior_test_{}",
        uuid::Uuid::new_v4()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let cfg = ManagerConfig {
        api_url: format!("http://{}", addr),
        node_key: "nk".into(),
        node_secret: "ns".into(),
        max_slots: 4,
        wal_dir: dir.clone(),
        heartbeat_interval_secs: 5,
    };
    let api = ControlPlaneClient::new(cfg.api_url.clone(), "nk".into(), "ns".into()).unwrap();
    let mut workers: HashMap<(i64, i64), ManagedWorker> = HashMap::new();
    let stopping: StoppingWorkersMap = Arc::new(Mutex::new(HashMap::new()));
    let starting: StartingWorkersMap = Arc::new(Mutex::new(HashMap::new()));
    let pending: PendingSpawnedQueue = Arc::new(Mutex::new(Vec::new()));
    let handled = Arc::new(Mutex::new(HandledCommandStore::load(&dir)));
    let reconcile_sem = Arc::new(Semaphore::new(4));
    let test_conn_sem = Arc::new(Semaphore::new(4));
    let spawn_pacer: Arc<TokioMutex<Option<Instant>>> = Arc::new(TokioMutex::new(None));

    // AGT-15: ReloadTables fails fast without creating a file if no realtime worker is active/starting
    assert!(!has_active_or_starting_realtime_worker(
        50, &workers, &starting, &pending
    ));
    let t0 = Instant::now();
    handle_node_command(
        NodeCommand {
            command_id: 1001,
            command_type: CommandType::ReloadTables,
            task_id: Some(50),
            run_id: None,
            payload: serde_json::json!({"action":"add_tables","tables":[{"database":"d","table":"t"}]}),
            created_at: chrono::Utc::now(),
        },
        &api,
        &cfg,
        &mut workers,
        &stopping,
        &starting,
        &pending,
        &handled,
        &reconcile_sem,
        &test_conn_sem,
        &spawn_pacer,
    )
    .await;
    assert!(
        t0.elapsed() < Duration::from_millis(200),
        "AGT-08: handle_node_command must not block on stalled ACK HTTP"
    );
    assert!(
        !dynamic_command_dir_path(&dir, 50).exists(),
        "AGT-15: fail-fast ReloadTables must not queue any file"
    );
    assert!(matches!(
        handled.lock().unwrap().begin(1001),
        CommandDedupState::AlreadyDone(ref ack) if ack.status == "failed"
    ));

    // AGT-04: Pause with detached.is_empty() but active starting_workers MUST register a barrier in stopping_workers
    let cancel_flag = Arc::new(AtomicBool::new(false));
    let (st_tx, st_rx) = watch::channel(false);
    starting.lock().unwrap().insert(
        (60, 0),
        StartingWorkerEntry {
            run_id: 7,
            fencing_token: 3,
            done_rx: st_rx,
            cancel_flag: cancel_flag.clone(),
        },
    );
    handle_node_command(
        NodeCommand {
            command_id: 1002,
            command_type: CommandType::Pause,
            task_id: Some(60),
            run_id: Some(7),
            payload: serde_json::json!({"fencing_token": 3}),
            created_at: chrono::Utc::now(),
        },
        &api,
        &cfg,
        &mut workers,
        &stopping,
        &starting,
        &pending,
        &handled,
        &reconcile_sem,
        &test_conn_sem,
        &spawn_pacer,
    )
    .await;
    assert!(cancel_flag.load(Ordering::Acquire));
    assert!(
        stopping.lock().unwrap().contains_key(&(60, 0)),
        "AGT-04: Pause must register stopping_workers barrier even when detached is empty"
    );
    // Releasing starting_workers unblocks the Pause background task and clears the barrier
    let _ = st_tx.send(true);
    tokio::time::timeout(Duration::from_secs(2), wait_for_pending_stop(&stopping, (60, 0)))
        .await
        .expect("Pause barrier should clear once starting_workers settles");

    // AGT-03: Pause with NO tracked worker writes short-lived orphan stop marker + barrier, then cleans up
    handle_node_command(
        NodeCommand {
            command_id: 1003,
            command_type: CommandType::Stop,
            task_id: Some(61),
            run_id: None,
            payload: serde_json::json!({}),
            created_at: chrono::Utc::now(),
        },
        &api,
        &cfg,
        &mut workers,
        &stopping,
        &starting,
        &pending,
        &handled,
        &reconcile_sem,
        &test_conn_sem,
        &spawn_pacer,
    )
    .await;
    let orphan_marker = stop_marker_path(&dir, 61);
    assert!(
        orphan_marker.exists(),
        "AGT-03: Stop without tracked worker must write short-lived orphan stop marker"
    );
    assert!(
        stopping.lock().unwrap().contains_key(&(61, 0)),
        "AGT-04: Orphan stop wait must register stopping_workers barrier"
    );
    tokio::time::timeout(Duration::from_secs(3), wait_for_pending_stop(&stopping, (61, 0)))
        .await
        .expect("orphan stop barrier should finish after grace wait");
    assert!(
        !orphan_marker.exists(),
        "orphan stop marker should be removed after grace wait"
    );

    // AGT-04: Stale Stop with older fencing_token MUST NOT stop newer worker OR write task-wide stop marker
    workers.insert((62, 0), dummy_managed_worker_with_fencing(62, 20, 9));
    handle_node_command(
        NodeCommand {
            command_id: 1004,
            command_type: CommandType::Stop,
            task_id: Some(62),
            run_id: None,
            payload: serde_json::json!({"fencing_token": 8}),
            created_at: chrono::Utc::now(),
        },
        &api,
        &cfg,
        &mut workers,
        &stopping,
        &starting,
        &pending,
        &handled,
        &reconcile_sem,
        &test_conn_sem,
        &spawn_pacer,
    )
    .await;
    assert!(
        workers.contains_key(&(62, 0)),
        "stale Stop must leave newer worker untouched"
    );
    assert!(
        !stop_marker_path(&dir, 62).exists(),
        "stale Stop must not write task-wide stop marker that would kill newer worker"
    );

    // Stale Start with older fencing_token MUST NOT detach/kill newer worker or register starting entry
    handle_node_command(
        NodeCommand {
            command_id: 10041,
            command_type: CommandType::Start,
            task_id: Some(62),
            run_id: Some(19),
            payload: serde_json::json!({"fencing_token": 8}),
            created_at: chrono::Utc::now(),
        },
        &api,
        &cfg,
        &mut workers,
        &stopping,
        &starting,
        &pending,
        &handled,
        &reconcile_sem,
        &test_conn_sem,
        &spawn_pacer,
    )
    .await;
    assert!(
        workers.contains_key(&(62, 0)),
        "stale Start (token=8) must leave newer worker (token=9) untouched"
    );
    assert!(
        !starting.lock().unwrap().contains_key(&(62, 0)),
        "stale Start must not register starting_workers entry"
    );

    // AGT-10: Start with BOTH an existing worker AND a pre-existing stopping_workers barrier
    // MUST await the pre-existing stopping_workers barrier before completing its own old_stop_guard!
    let (pre_stop_tx, pre_stop_rx) = watch::channel(false);
    stopping.lock().unwrap().insert(
        (63, 0),
        StoppingWorkerEntry {
            run_id: 1,
            fencing_token: 1,
            done_rx: pre_stop_rx,
        },
    );
    workers.insert((63, 0), dummy_managed_worker_with_fencing(63, 2, 2));
    handle_node_command(
        NodeCommand {
            command_id: 1005,
            command_type: CommandType::Start,
            task_id: Some(63),
            run_id: Some(3),
            payload: serde_json::json!({"fencing_token": 3}),
            created_at: chrono::Utc::now(),
        },
        &api,
        &cfg,
        &mut workers,
        &stopping,
        &starting,
        &pending,
        &handled,
        &reconcile_sem,
        &test_conn_sem,
        &spawn_pacer,
    )
    .await;
    // The new old_stop_guard is now in stopping_workers[(63, 0)] and must STAY pending until pre_stop_tx fires!
    let new_stop_rx = stopping
        .lock()
        .unwrap()
        .get(&(63, 0))
        .expect("Start must register old_stop_guard")
        .done_rx
        .clone();
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert!(
        !*new_stop_rx.borrow(),
        "AGT-10: Start must wait for pre-existing stopping_workers barrier before releasing old_stop_guard"
    );
    let _ = pre_stop_tx.send(true);
    let mut wait_new = new_stop_rx.clone();
    tokio::time::timeout(Duration::from_secs(2), wait_new.wait_for(|&done| done))
        .await
        .expect("old_stop_guard should finish once pre-existing stop finishes")
        .unwrap();

    // AGT-14: Separate semaphores ensure saturating reconcile_sem does NOT block test_conn_sem
    let _r_permits: Vec<_> = (0..4)
        .map(|_| reconcile_sem.clone().try_acquire_owned().unwrap())
        .collect();
    assert!(reconcile_sem.clone().try_acquire_owned().is_err());
    assert!(
        test_conn_sem.clone().try_acquire_owned().is_ok(),
        "AGT-14: saturated reconcile_sem must not starve test_conn_sem"
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(unix)]
#[tokio::test]
async fn self_fence_stops_active_workers_concurrently_without_waiting_for_hung_starter() {
    use tokio::process::Command;

    let dir = std::env::temp_dir().join(format!(
        "xsync_self_fence_concurrent_{}",
        uuid::Uuid::new_v4()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let marker = dir.join("graceful_exit.ok");
    let ready = dir.join("child_ready.ok");
    let script = format!(
        "trap 'sleep 0.15; touch \"{}\"; exit 0' TERM; touch \"{}\"; while true; do sleep 0.05; done",
        marker.display(),
        ready.display()
    );
    let child = Command::new("/bin/sh")
        .arg("-c")
        .arg(&script)
        .spawn()
        .expect("spawn test worker shell");
    let pid = child.id().expect("child pid");
    // Wait until trap is installed
    for _ in 0..50 {
        if ready.exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(ready.exists(), "child trap did not initialize");

    let mut worker = dummy_managed_worker_with_fencing(90, 901, 1);
    worker.pid = pid;
    worker.child = Some(child);

    let mut workers: HashMap<(i64, i64), ManagedWorker> = HashMap::new();
    workers.insert((90, 0), worker);

    let stopping: StoppingWorkersMap = Arc::new(Mutex::new(HashMap::new()));
    let starting: StartingWorkersMap = Arc::new(Mutex::new(HashMap::new()));
    let pending: PendingSpawnedQueue = Arc::new(Mutex::new(Vec::new()));

    // Insert a hung starting_worker that NEVER completes even after cancel_flag is set
    let (_hung_tx, hung_rx) = watch::channel(false);
    starting.lock().unwrap().insert(
        (91, 0),
        StartingWorkerEntry {
            run_id: 911,
            fencing_token: 1,
            cancel_flag: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            done_rx: hung_rx,
        },
    );

    gracefully_stop_all_workers_with_timeout(
        &mut workers,
        &stopping,
        &starting,
        &pending,
        &dir,
        Duration::from_secs(2),
    )
    .await;

    assert!(
        marker.exists(),
        "active healthy worker must receive SIGTERM and finish graceful flush even when another worker is hung in starting_workers"
    );
    let _ = std::fs::remove_dir_all(&dir);
}
