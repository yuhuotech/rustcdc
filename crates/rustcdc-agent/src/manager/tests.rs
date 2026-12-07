use super::commands::queue_reload_tables_file;
use super::dedup::{CommandDedupState, HandledCommandStore, InFlightCommandGuard};
use super::lifecycle::wait_for_pending_stop;
use super::metrics::LinuxCpuTimes;
use super::state::{
    count_occupied_slots, graceful_stop_timeout, remaining_until, stop_command_matches_worker,
    take_matching_pending_spawned, worker_key, ManagedWorker, PendingSpawnedQueue,
    StartingWorkerGuard, StartingWorkersMap, StoppingWorkersGuard, StoppingWorkersMap,
};
use super::{
    dynamic_command_dir_path, dynamic_command_file_path, stop_marker_for_worker, stop_marker_path,
    ManagerConfig,
};
use std::sync::{Arc, Mutex};
use rustcdc_protocol::CommandAckRequest;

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
fn stop_command_verifies_run_id_for_realtime_workers() {
    // Stale Stop for old run_id=10 MUST NOT kill newly restarted realtime worker run_id=11
    assert!(!stop_command_matches_worker(42, 11, 42, Some(10)));
    // Exact run_id match stops worker
    assert!(stop_command_matches_worker(42, 11, 42, Some(11)));
    // Task-level Stop without run_id (None or 0) stops any run of that task
    assert!(stop_command_matches_worker(42, 11, 42, None));
    assert!(stop_command_matches_worker(42, 11, 42, Some(0)));
    // Different task_id never matches
    assert!(!stop_command_matches_worker(42, 11, 99, None));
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

fn dummy_managed_worker(task_id: i64, run_id: i64) -> ManagedWorker {
    let dummy_ds = rustcdc_protocol::DataSourceSpec {
        id: 1,
        name: "ds".into(),
        engine_type: rustcdc_protocol::EngineType::Mysql,
        protocol: Some("mysql".into()),
        host: "127.0.0.1".into(),
        port: 3306,
        http_port: None,
        database: "db".into(),
        username: "u".into(),
        password: "p".into(),
        verify_ssl: false,
        extra_config: std::collections::BTreeMap::new(),
    };
    let boot = rustcdc_protocol::WorkerBootstrapPayload {
        task_id,
        task_name: format!("task_{}", task_id),
        run_id,
        fencing_token: 1,
        sync_mode: rustcdc_protocol::SyncMode::Realtime,
        api_base_url: "http://127.0.0.1:16002".into(),
        node_key: "nk".into(),
        node_secret: "ns".into(),
        wal_dir: "/tmp".into(),
        lease_ttl_secs: 45,
        source_ds: dummy_ds.clone(),
        extra_source_ds: vec![],
        target_ds: dummy_ds,
        spec: rustcdc_protocol::TaskRuntimeSpec::Realtime {
            config: serde_json::from_value(serde_json::json!({
                "task_type": "whole_db",
                "source": { "engine_type": "mysql", "data_source_id": 1 },
                "target": { "engine_type": "doris", "data_source_id": 2 }
            }))
            .unwrap(),
            initial_checkpoint: None,
        },
    };
    ManagedWorker {
        task_id,
        run_id,
        fencing_token: 1,
        sync_mode: rustcdc_protocol::SyncMode::Realtime,
        max_restarts: 3,
        restart_count: 0,
        started_at: std::time::Instant::now(),
        crash_times: vec![],
        backoff_secs: 5,
        next_restart_at: None,
        intentionally_stopped: false,
        bootstrap: boot,
        child: None,
        pid: 0,
    }
}

#[tokio::test]
async fn start_stop_race_and_wait_for_pending_stop_panic_cleanup() {
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::{Duration, Instant};
    use tokio::sync::watch;

    // 1. CORE-P0-3: Once Stop sets cancel_flag under starting_workers lock, Start's
    //    atomic commit_spawned MUST refuse to enqueue into pending_spawned.
    let starting: StartingWorkersMap = Arc::new(Mutex::new(HashMap::new()));
    let pending: PendingSpawnedQueue = Arc::new(Mutex::new(Vec::new()));
    let cancel = Arc::new(AtomicBool::new(false));
    let (tx, rx) = watch::channel(false);
    starting
        .lock()
        .unwrap()
        .insert((42, 0), (10, rx.clone(), cancel.clone()));
    let mut sguard = StartingWorkerGuard::new(starting.clone(), (42, 0), tx);

    // Concurrent Stop sets cancel_flag
    cancel.store(true, Ordering::Release);
    let res = sguard.commit_spawned(&cancel, &pending, (42, 0), dummy_managed_worker(42, 10));
    assert!(res.is_some(), "cancelled Start must not enqueue worker");
    assert!(pending.lock().unwrap().is_empty());
    drop(sguard);
    assert!(starting.lock().unwrap().is_empty());
    assert!(*rx.borrow());

    // 2. CORE-P0-3: If Start commits right BEFORE Stop arrives, Stop drains it from pending_spawned
    let cancel2 = Arc::new(AtomicBool::new(false));
    let (tx2, rx2) = watch::channel(false);
    starting
        .lock()
        .unwrap()
        .insert((43, 0), (11, rx2.clone(), cancel2.clone()));
    let mut sguard2 = StartingWorkerGuard::new(starting.clone(), (43, 0), tx2);
    assert!(sguard2
        .commit_spawned(&cancel2, &pending, (43, 0), dummy_managed_worker(43, 11))
        .is_none());
    assert!(starting.lock().unwrap().is_empty());
    assert!(*rx2.borrow());
    let drained = take_matching_pending_spawned(&pending, 43, Some(11));
    assert_eq!(drained.len(), 1);
    assert!(drained[0].1.intentionally_stopped);
    assert!(pending.lock().unwrap().is_empty());

    // 3. ENG-P1-5: Dropped watch::Sender (panic) MUST NOT spin forever in wait_for_pending_stop
    let stopping: StoppingWorkersMap = Arc::new(Mutex::new(HashMap::new()));
    let (stx, srx) = watch::channel(false);
    stopping.lock().unwrap().insert((77, 0), (1, srx));
    drop(stx); // Simulate panic dropping sender without sending true
    tokio::time::timeout(Duration::from_secs(2), wait_for_pending_stop(&stopping, (77, 0)))
        .await
        .expect("wait_for_pending_stop must exit promptly on dropped sender");
    assert!(!stopping.lock().unwrap().contains_key(&(77, 0)));

    // 4. OPS-P1-1: Shared single deadline saturates cleanly to 0 across sequential phases
    let t0 = Instant::now();
    let deadline = t0 + Duration::from_secs(45);
    assert_eq!(remaining_until(deadline, t0 + Duration::from_secs(20)), Duration::from_secs(25));
    assert_eq!(remaining_until(deadline, t0 + Duration::from_secs(50)), Duration::ZERO);
}

#[test]
fn worker_keys_paths_and_slot_accounting_helpers() {
    use std::collections::HashMap;
    use std::path::Path;
    use std::sync::atomic::AtomicBool;
    use std::time::{Duration, Instant};
    use tokio::sync::watch;
    use rustcdc_protocol::SyncMode;

    assert_eq!(worker_key(SyncMode::Realtime, 7, 99), (7, 0));
    assert_eq!(worker_key(SyncMode::Offline, 7, 99), (7, 99));

    let wal = Path::new("/tmp/xsync_wal");
    assert_eq!(stop_marker_path(wal, 7), wal.join("task_7.stop"));
    assert_eq!(
        stop_marker_for_worker(wal, SyncMode::Realtime, 7, 99),
        wal.join("task_7.stop")
    );
    assert_eq!(
        stop_marker_for_worker(wal, SyncMode::Offline, 7, 99),
        wal.join("task_7_run_99.stop")
    );
    assert_eq!(dynamic_command_file_path(wal, 7), wal.join("task_7.dyn.jsonl"));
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
    stopping.lock().unwrap().insert((2, 0), (20, srx1));
    stopping.lock().unwrap().insert((3, 0), (30, srx2));

    let (_tx3, rx3) = watch::channel(false);
    starting
        .lock()
        .unwrap()
        .insert((4, 0), (40, rx3, Arc::new(AtomicBool::new(false))));

    let mut pending_active = dummy_managed_worker(5, 50);
    pending_active.next_restart_at = Some(Instant::now() + Duration::from_secs(5));
    pending.lock().unwrap().push(((5, 0), pending_active));
    pending
        .lock()
        .unwrap()
        .push(((6, 0), dummy_managed_worker(6, 60)));

    // Occupied unique keys: (2,0), (3,0), (4,0), (5,0) => 4
    assert_eq!(count_occupied_slots(&workers, &stopping, &starting, &pending), 4);

    // StoppingWorkersGuard removes matching channel on drop, preserving newer replacement channel
    let (gtx1, grx1) = watch::channel(false);
    let (gtx2, grx2) = watch::channel(false);
    let (_gtx2_new, grx2_new) = watch::channel(false);
    let gmap: StoppingWorkersMap = Arc::new(Mutex::new(HashMap::new()));
    gmap.lock().unwrap().insert((10, 0), (1, grx1.clone()));
    gmap.lock().unwrap().insert((11, 0), (2, grx2_new));
    let guard = StoppingWorkersGuard::new(gmap.clone(), vec![((10, 0), gtx1), ((11, 0), gtx2)]);
    guard.finish();
    assert!(*grx1.borrow());
    assert!(*grx2.borrow());
    assert!(!gmap.lock().unwrap().contains_key(&(10, 0)));
    assert!(gmap.lock().unwrap().contains_key(&(11, 0)));
}

#[test]
fn queue_reload_tables_file_writes_atomic_payload_and_requires_task_id() {
    use rustcdc_protocol::{CommandType, NodeCommand};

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
        payload: serde_json::json!({"added_tables": [{"database": "shop", "table": "orders"}]}),
        created_at: chrono::Utc::now(),
    };
    let path = queue_reload_tables_file(&cmd, &cfg).unwrap();
    assert!(path.starts_with(dynamic_command_dir_path(&dir, 9)));
    assert!(path
        .file_name()
        .unwrap()
        .to_string_lossy()
        .starts_with("00000000000000000042_"));
    let raw = std::fs::read_to_string(&path).unwrap();
    let val: serde_json::Value = serde_json::from_str(&raw).unwrap();
    assert_eq!(val["added_tables"][0]["table"], "orders");

    let _ = std::fs::remove_dir_all(&dir);
}
