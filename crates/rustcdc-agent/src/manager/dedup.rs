use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use rustcdc_protocol::CommandAckRequest;

/// Durable command deduplication store (`wal_dir/handled_commands.json`) shared across
/// main loop and background tasks with in-flight tracking so redeliveries never execute twice (P1-2).
pub(super) struct HandledCommandStore {
    path: PathBuf,
    pub(super) entries: std::collections::BTreeMap<i64, CommandAckRequest>,
    in_flight: std::collections::HashSet<i64>,
}

pub(super) enum CommandDedupState {
    AlreadyDone(CommandAckRequest),
    InFlight,
    Proceed,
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

    pub(super) fn record(&mut self, command_id: i64, ack: CommandAckRequest) {
        self.in_flight.remove(&command_id);
        self.entries.insert(command_id, ack);
        while self.entries.len() > 2000 {
            if let Some(oldest_key) = self.entries.keys().next().copied() {
                self.entries.remove(&oldest_key);
            } else {
                break;
            }
        }
        if let Ok(bytes) = serde_json::to_vec(&self.entries) {
            let tmp = self
                .path
                .with_extension(format!("json.tmp.{}", command_id));
            let write_ok = File::create(&tmp)
                .and_then(|mut f| {
                    f.write_all(&bytes)?;
                    f.sync_all()
                })
                .is_ok();
            if write_ok {
                let _ = fs::rename(&tmp, &self.path);
            } else {
                let _ = fs::remove_file(&tmp);
            }
        }
    }
}

/// RAII guard ensuring a command_id is removed from `in_flight` even if the background task panics
/// or returns early before calling `record()`.
pub(super) struct InFlightCommandGuard {
    store: Arc<std::sync::Mutex<HandledCommandStore>>,
    command_id: i64,
    recorded: bool,
}

impl InFlightCommandGuard {
    pub(super) fn new(store: Arc<std::sync::Mutex<HandledCommandStore>>, command_id: i64) -> Self {
        Self {
            store,
            command_id,
            recorded: false,
        }
    }

    pub(super) fn record(mut self, ack: CommandAckRequest) {
        if let Ok(mut s) = self.store.lock() {
            s.record(self.command_id, ack);
        }
        self.recorded = true;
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
