use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex as StdMutex};
use rustcdc_protocol::CommandAckRequest;

/// Durable command deduplication store (`wal_dir/handled_commands.json`) shared across
/// main loop and background tasks with in-flight tracking so redeliveries never execute twice (P1-2).
pub(super) struct HandledCommandStore {
    path: PathBuf,
    pub(super) entries: std::collections::BTreeMap<i64, CommandAckRequest>,
    in_flight: std::collections::HashSet<i64>,
    generation: u64,
    persist_lock: Arc<StdMutex<u64>>,
}

pub(super) enum CommandDedupState {
    AlreadyDone(CommandAckRequest),
    InFlight,
    Proceed,
}

pub(super) struct PersistSnapshot {
    path: PathBuf,
    bytes: Vec<u8>,
    command_id: i64,
    generation: u64,
    persist_lock: Arc<StdMutex<u64>>,
}

impl HandledCommandStore {
    pub(super) fn load(wal_dir: &Path) -> Self {
        let path = wal_dir.join("handled_commands.json");
        let entries = fs::read(&path)
            .ok()
            .and_then(|raw| serde_json::from_slice(&raw).ok())
            .unwrap_or_default();
        Self {
            path,
            entries,
            in_flight: std::collections::HashSet::new(),
            generation: 0,
            persist_lock: Arc::new(StdMutex::new(0)),
        }
    }

    pub(super) fn begin(&mut self, command_id: i64) -> CommandDedupState {
        if let Some(prev) = self.entries.get(&command_id) {
            return CommandDedupState::AlreadyDone(prev.clone());
        }
        if !self.in_flight.insert(command_id) {
            return CommandDedupState::InFlight;
        }
        CommandDedupState::Proceed
    }

    /// Updates in-memory state and serializes a snapshot under a short lock, returning the
    /// disk payload to be written & fsynced strictly OUTSIDE the store mutex (AGT-17).
    pub(super) fn record_in_memory(
        &mut self,
        command_id: i64,
        ack: CommandAckRequest,
    ) -> Option<PersistSnapshot> {
        self.in_flight.remove(&command_id);
        self.entries.insert(command_id, ack);
        while self.entries.len() > 2000 {
            if let Some(oldest_key) = self.entries.keys().next().copied() {
                self.entries.remove(&oldest_key);
            } else {
                break;
            }
        }
        self.generation = self.generation.saturating_add(1);
        serde_json::to_vec(&self.entries).ok().map(|bytes| PersistSnapshot {
            path: self.path.clone(),
            bytes,
            command_id,
            generation: self.generation,
            persist_lock: self.persist_lock.clone(),
        })
    }
}

/// Persists a serialized dedup snapshot atomically via temp file + fsync + rename,
/// preventing stale generations from clobbering newer snapshots and cleaning up `tmp`
/// on BOTH write/fsync failure AND rename failure (AGT-17).
pub(super) fn persist_snapshot(snap: PersistSnapshot) {
    let tmp = snap
        .path
        .with_extension(format!("json.tmp.{}.{}", snap.command_id, snap.generation));
    let write_ok = File::create(&tmp)
        .and_then(|mut f| {
            f.write_all(&snap.bytes)?;
            f.sync_all()
        })
        .is_ok();
    if !write_ok {
        let _ = fs::remove_file(&tmp);
        return;
    }
    let mut last_gen = snap.persist_lock.lock().unwrap_or_else(|e| e.into_inner());
    if *last_gen >= snap.generation {
        let _ = fs::remove_file(&tmp);
        return;
    }
    match fs::rename(&tmp, &snap.path) {
        Ok(()) => {
            *last_gen = snap.generation;
        }
        Err(_) => {
            let _ = fs::remove_file(&tmp);
        }
    }
}

/// RAII guard ensuring a command_id is removed from `in_flight` even if the background task panics
/// or returns early before calling `record()`.
pub(super) struct InFlightCommandGuard {
    store: Arc<StdMutex<HandledCommandStore>>,
    command_id: i64,
    recorded: bool,
}

impl InFlightCommandGuard {
    pub(super) fn new(store: Arc<StdMutex<HandledCommandStore>>, command_id: i64) -> Self {
        Self {
            store,
            command_id,
            recorded: false,
        }
    }

    fn take_snapshot(&mut self, ack: CommandAckRequest) -> Option<PersistSnapshot> {
        let snap = self
            .store
            .lock()
            .ok()
            .and_then(|mut s| s.record_in_memory(self.command_id, ack));
        self.recorded = true;
        snap
    }

    /// Updates in-memory state under a short lock and persists synchronously OUTSIDE the lock.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(super) fn record(mut self, ack: CommandAckRequest) {
        if let Some(snap) = self.take_snapshot(ack) {
            persist_snapshot(snap);
        }
    }

    /// Updates in-memory state immediately and awaits durable disk flush on a blocking thread
    /// so neither the store mutex nor Tokio worker threads are blocked by `fsync`.
    pub(super) async fn record_async(mut self, ack: CommandAckRequest) {
        if let Some(snap) = self.take_snapshot(ack) {
            let _ = tokio::task::spawn_blocking(move || persist_snapshot(snap)).await;
        }
    }

    /// Updates in-memory state immediately and offloads disk `fsync` to a blocking pool task
    /// so synchronous Manager main-loop paths never stall heartbeats.
    pub(super) fn record_bg(mut self, ack: CommandAckRequest) {
        if let Some(snap) = self.take_snapshot(ack) {
            tokio::task::spawn_blocking(move || persist_snapshot(snap));
        }
    }
}

impl Drop for InFlightCommandGuard {
    fn drop(&mut self) {
        if !self.recorded {
            if let Ok(mut s) = self.store.lock() {
                s.in_flight.remove(&self.command_id);
            }
        }
    }
}
