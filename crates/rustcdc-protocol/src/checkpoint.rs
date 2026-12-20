use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};
use thiserror::Error;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskPhase {
    Snapshot,
    Incremental,
    Reset,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TableStage {
    #[default]
    PendingSnapshot,
    Snapshotting,
    Streaming,
    Recovering,
    PausedError,
    Failed,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct BinlogPosition {
    pub file: String,
    pub pos: u64,
    #[serde(default)]
    pub gtid_set: Option<String>,
}

impl BinlogPosition {
    /// Compares two binlog file+pos offsets when both carry non-empty filenames.
    /// Compares trailing numeric suffix after the last `.` numerically so rollovers like
    /// `mysql-bin.999999` -> `mysql-bin.1000000` never invert lexicographically.
    /// Returns `None` if filenames are missing (e.g. GTID-only before first rotate).
    pub fn cmp_file_pos(&self, other: &Self) -> Option<std::cmp::Ordering> {
        if self.file.is_empty() || other.file.is_empty() {
            return None;
        }
        let file_ord = match (self.file.rsplit_once('.'), other.file.rsplit_once('.')) {
            (Some((lp, ls)), Some((rp, rs))) if lp == rp => {
                match (ls.parse::<u64>(), rs.parse::<u64>()) {
                    (Ok(ln), Ok(rn)) => ln.cmp(&rn),
                    _ => self.file.cmp(&other.file),
                }
            }
            _ => self.file.cmp(&other.file),
        };
        Some(file_ord.then_with(|| self.pos.cmp(&other.pos)))
    }

    /// Returns true if `self` is earlier than or equal to (already covered by) `committed`.
    /// When both positions carry GTID sets, checks GTID subset containment instead of raw binlog
    /// filename ordering so MySQL master failovers (where the new master starts at a smaller binlog
    /// sequence number) NEVER silently drop events.
    pub fn is_already_covered_by(&self, committed: &Self) -> bool {
        if let (Some(cur_gtid), Some(comm_gtid)) = (
            self.gtid_set.as_deref().map(str::trim).filter(|s| !s.is_empty()),
            committed.gtid_set.as_deref().map(str::trim).filter(|s| !s.is_empty()),
        ) {
            return gtid_set_is_subset(cur_gtid, comm_gtid);
        }
        matches!(
            self.cmp_file_pos(committed),
            Some(std::cmp::Ordering::Less | std::cmp::Ordering::Equal)
        )
    }

    /// Returns true if `self` has reached or passed `target` (GTID-aware when both carry GTID sets).
    pub fn has_reached(&self, target: &Self) -> bool {
        if let (Some(cur_gtid), Some(tgt_gtid)) = (
            self.gtid_set.as_deref().map(str::trim).filter(|s| !s.is_empty()),
            target.gtid_set.as_deref().map(str::trim).filter(|s| !s.is_empty()),
        ) {
            return gtid_set_is_subset(tgt_gtid, cur_gtid);
        }
        matches!(
            self.cmp_file_pos(target),
            Some(std::cmp::Ordering::Greater | std::cmp::Ordering::Equal)
        )
    }
}

fn parse_gtid_interval(seg: &str) -> Option<(u64, u64)> {
    if let Some((a, b)) = seg.split_once('-') {
        let lo = a.parse::<u64>().ok()?;
        let hi = b.parse::<u64>().ok()?;
        Some((lo.min(hi), lo.max(hi)))
    } else {
        let v = seg.parse::<u64>().ok()?;
        Some((v, v))
    }
}

/// Parses a MySQL GTID set string (e.g. `uuid1:1-100:105,uuid2:tag1:1-5`) into normalized intervals.
pub fn parse_gtid_intervals(raw: &str) -> BTreeMap<String, Vec<(u64, u64)>> {
    let mut map: BTreeMap<String, Vec<(u64, u64)>> = BTreeMap::new();
    let cleaned: String = raw.chars().filter(|c| !c.is_ascii_whitespace()).collect();
    for part in cleaned.split(',') {
        if part.is_empty() {
            continue;
        }
        let mut segs = part.split(':');
        let Some(uuid) = segs.next().filter(|u| !u.is_empty()) else {
            continue;
        };
        let uuid_key = uuid.to_ascii_lowercase();
        let mut current_key = uuid_key.clone();
        let mut local_ivs: Vec<(u64, u64)> = Vec::new();
        for seg in segs {
            if seg.is_empty() {
                continue;
            }
            if let Some(iv) = parse_gtid_interval(seg) {
                local_ivs.push(iv);
            } else {
                // Non-interval segment denotes a MySQL 8.0+ GTID tag (e.g. `uuid:tag:1-10` or
                // `uuid:1-5:tag1:1-10:tag2:1-3`). Flush prior intervals and scope subsequent ones
                // under `uuid:tag` so tagged and untagged GTIDs are never conflated.
                if !local_ivs.is_empty() {
                    map.entry(current_key).or_default().append(&mut local_ivs);
                }
                current_key = format!("{}:{}", uuid_key, seg.to_ascii_lowercase());
            }
        }
        if !local_ivs.is_empty() {
            map.entry(current_key).or_default().extend(local_ivs);
        }
    }
    for ivs in map.values_mut() {
        ivs.sort_by_key(|x| x.0);
        let mut merged: Vec<(u64, u64)> = Vec::new();
        for (s, e) in ivs.drain(..) {
            if let Some(last) = merged.last_mut() {
                if s <= last.1.saturating_add(1) {
                    last.1 = last.1.max(e);
                    continue;
                }
            }
            merged.push((s, e));
        }
        *ivs = merged;
    }
    map
}

/// Returns true iff every `(uuid, gno)` in `candidate` is contained inside `superset`.
pub fn gtid_set_is_subset(candidate: &str, superset: &str) -> bool {
    let cand = parse_gtid_intervals(candidate);
    if cand.is_empty() {
        return false;
    }
    let sup = parse_gtid_intervals(superset);
    for (uuid, c_ivs) in &cand {
        let Some(s_ivs) = sup.get(uuid) else {
            return false;
        };
        for &(c_lo, c_hi) in c_ivs {
            let covered = s_ivs.iter().any(|&(s_lo, s_hi)| s_lo <= c_lo && c_hi <= s_hi);
            if !covered {
                return false;
            }
        }
    }
    true
}

/// Returns true iff a single transaction `(uuid, gno)` is already contained inside `gtid_set`.
/// Scans `gtid_set` with zero heap allocations on standard formatted GTID sets (handling untagged
/// and MySQL 8.0+ tagged `uuid:tag:lo-hi` entries identically to `parse_gtid_intervals`).
pub fn gtid_set_contains_tx(gtid_set: &str, uuid: &str, gno: u64) -> bool {
    let trimmed_key = uuid.trim();
    if trimmed_key.is_empty() || gno == 0 || gtid_set.is_empty() {
        return false;
    }
    let (want_uuid, want_tag) = match trimmed_key.split_once(':') {
        Some((u, t)) => (u.trim(), Some(t.trim()).filter(|s| !s.is_empty())),
        None => (trimmed_key, None),
    };
    if want_uuid.is_empty() {
        return false;
    }

    for raw_part in gtid_set.split(',') {
        let part = raw_part.trim();
        if part.is_empty() {
            continue;
        }
        // Fallback if malformed/internal whitespace appears inside a single UUID:interval token
        if part.bytes().any(|b| b.is_ascii_whitespace()) {
            let key = trimmed_key.to_ascii_lowercase();
            let intervals = parse_gtid_intervals(gtid_set);
            return intervals
                .get(&key)
                .is_some_and(|ivs| ivs.iter().any(|&(lo, hi)| lo <= gno && gno <= hi));
        }
        let mut segs = part.split(':');
        let Some(part_uuid) = segs.next().filter(|u| !u.is_empty()) else {
            continue;
        };
        if !part_uuid.eq_ignore_ascii_case(want_uuid) {
            continue;
        }
        let mut current_tag: Option<&str> = None;
        for seg in segs {
            if seg.is_empty() {
                continue;
            }
            if let Some((lo, hi)) = parse_gtid_interval(seg) {
                let tag_matches = match (current_tag, want_tag) {
                    (None, None) => true,
                    (Some(cur), Some(want)) => cur.eq_ignore_ascii_case(want),
                    _ => false,
                };
                if tag_matches && lo <= gno && gno <= hi {
                    return true;
                }
            } else {
                current_tag = Some(seg);
            }
        }
    }
    false
}

/// Computes the normalized lattice join (set union) of two MySQL GTID set strings so merging
/// incomparable GTID sets never drops executed intervals from either side.
pub fn union_gtid_sets(a: &str, b: &str) -> String {
    let combined = format!("{},{}", a, b);
    let merged = parse_gtid_intervals(&combined);
    let mut parts = Vec::with_capacity(merged.len());
    for (uuid, ivs) in merged {
        if ivs.is_empty() {
            continue;
        }
        let iv_strs: Vec<String> = ivs
            .into_iter()
            .map(|(lo, hi)| {
                if lo == hi {
                    lo.to_string()
                } else {
                    format!("{}-{}", lo, hi)
                }
            })
            .collect();
        parts.push(format!("{}:{}", uuid, iv_strs.join(":")));
    }
    parts.join(",")
}

/// Persisted point-in-time source column definition so restarts across DDL decode historical
/// Binlog row ordinals accurately instead of misapplying the latest MySQL table schema.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SavedColumnSchema {
    pub name: String,
    pub data_type: String,
    pub column_type: String,
    pub nullable: bool,
    #[serde(default)]
    pub default_value: Option<String>,
    #[serde(default)]
    pub is_primary_key: bool,
    #[serde(default)]
    pub pk_ordinal: u32,
    #[serde(default)]
    pub auto_increment: bool,
    #[serde(default)]
    pub comment: Option<String>,
    #[serde(default)]
    pub char_max_len: Option<u64>,
    #[serde(default)]
    pub numeric_precision: Option<u32>,
    #[serde(default)]
    pub numeric_scale: Option<u32>,
    #[serde(default)]
    pub datetime_precision: Option<u8>,
    #[serde(default)]
    pub is_unsigned: bool,
    #[serde(default)]
    pub is_generated: bool,
    #[serde(default)]
    pub is_virtual_generated: bool,
}

/// Persisted precommitted Doris 2PC transaction recorded BEFORE commit so crash recovery
/// can deterministically finish commit instead of duplicating rows under a fresh label.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct Pending2PcTxn {
    pub target_db: String,
    #[serde(default)]
    pub target_table: String,
    pub txn_id: i64,
    #[serde(default)]
    pub label: String,
    /// Canonical source table key (`db.table`) so 2PC crash recovery can also advance per-table progress.
    #[serde(default)]
    pub source_key: Option<String>,
    /// Snapshot chunk ID atomically bound to this snapshot 2PC transaction group.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot_chunk_id: Option<u64>,
    /// Snapshot keyset cursor atomically bound to this snapshot 2PC transaction group.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot_next_cursor: Option<Vec<String>>,
    /// Row count written by the snapshot chunk/page represented by this 2PC transaction group.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot_rows: Option<u64>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct SnapshotPlanBounds {
    pub pk_column: String,
    /// Decimal string representation preserves full i128 range across JSON / Python.
    pub min_id: String,
    pub max_id: String,
    pub step: String,
    /// Constant leading PK prefix values (`(col, value)`) peeled off before integer chunking
    /// when a composite PK starts with a constant column (e.g. `source_id = 1`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub prefix_eq: Vec<(String, String)>,
    /// Explicit sampled integer split boundaries `[b0, b1, ..., bk]` for severely skewed or
    /// Snowflake-ID tables, producing `[b0, b1)`, ..., `[b_{k-1}, bk]` (last inclusive).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub split_points: Vec<String>,
    /// Ordered PK column names for parallel sampled non-integer keyset chunks.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub keyset_pk_columns: Vec<String>,
    /// Strictly ascending sampled keyset split tuples `[p0, p1, ..., p_{k-1}]`, partitioning
    /// large non-integer PK tables into `k + 1` disjoint ranges: `(-inf, p0]`, `(p0, p1]`, ..., `(p_{k-1}, +inf)`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub keyset_split_points: Vec<Vec<String>>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct TableCheckpointState {
    pub source_db: String,
    pub source_table: String,
    pub target_db: String,
    pub target_table: String,
    pub stage: TableStage,
    #[serde(default)]
    pub completed_chunks: Vec<u64>,
    #[serde(default)]
    pub total_chunks: u64,
    #[serde(default)]
    pub snapshot_plan: Option<SnapshotPlanBounds>,
    /// Keyset-pagination resume cursor for non-integer / composite primary key tables so restarts
    /// resume from the last committed key tuple instead of restarting from 0%.
    #[serde(default)]
    pub snapshot_keyset_columns: Vec<String>,
    #[serde(default)]
    pub snapshot_keyset_cursor: Option<Vec<String>>,
    #[serde(default)]
    pub snapshot_low_watermark: Option<BinlogPosition>,
    #[serde(default)]
    pub snapshot_high_watermark: Option<BinlogPosition>,
    #[serde(default)]
    pub snapshot_total_rows: u64,
    #[serde(default)]
    pub snapshot_done_rows: u64,
    #[serde(default)]
    pub snapshot_total_bytes: u64,
    #[serde(default)]
    pub snapshot_done_bytes: u64,
    #[serde(default)]
    pub inc_rows: u64,
    #[serde(default)]
    pub schema_version: u64,
    /// Wire-only hint set when compact control-plane checkpoint upload omits unchanged `source_columns`
    /// so the control plane merges the previously stored column list without losing DDL history.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub schema_omitted: bool,
    #[serde(default)]
    pub source_columns: Vec<SavedColumnSchema>,
    #[serde(default)]
    pub source_primary_keys: Vec<String>,
    #[serde(default)]
    pub committed_pos: Option<BinlogPosition>,
    #[serde(default)]
    pub paused_at_pos: Option<BinlogPosition>,
    #[serde(default)]
    pub doris_watermark_value: Option<String>,
    #[serde(default)]
    pub doris_initial_cutoff: Option<String>,
    /// Generic opaque streaming offset (ES search_after/PIT, Kafka partition offsets, PG LSN, MongoDB ResumeToken, COS watermark)
    #[serde(default)]
    pub source_offset: Option<serde_json::Value>,
    #[serde(default)]
    pub last_event_ts_ms: Option<i64>,
    #[serde(default)]
    pub last_error: Option<String>,
    /// Active shadow table name during atomic single-table rebuild (`ResnapshotTable`),
    /// persisted so graceful stop/restart seamlessly resumes snapshot/catch-up into the same
    /// shadow table before atomic swap.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rebuild_shadow_table: Option<String>,
}

impl TableCheckpointState {
    /// Clones everything except `source_columns` and `source_primary_keys` and marks
    /// `schema_omitted = true`, avoiding thousands of short-lived String allocations when
    /// building compact wire checkpoints for the control plane.
    pub fn clone_omitting_schema(&self) -> Self {
        Self {
            source_db: self.source_db.clone(),
            source_table: self.source_table.clone(),
            target_db: self.target_db.clone(),
            target_table: self.target_table.clone(),
            stage: self.stage,
            completed_chunks: self.completed_chunks.clone(),
            total_chunks: self.total_chunks,
            snapshot_plan: self.snapshot_plan.clone(),
            snapshot_keyset_columns: self.snapshot_keyset_columns.clone(),
            snapshot_keyset_cursor: self.snapshot_keyset_cursor.clone(),
            snapshot_low_watermark: self.snapshot_low_watermark.clone(),
            snapshot_high_watermark: self.snapshot_high_watermark.clone(),
            snapshot_total_rows: self.snapshot_total_rows,
            snapshot_done_rows: self.snapshot_done_rows,
            snapshot_total_bytes: self.snapshot_total_bytes,
            snapshot_done_bytes: self.snapshot_done_bytes,
            inc_rows: self.inc_rows,
            schema_version: self.schema_version,
            schema_omitted: true,
            source_columns: Vec::new(),
            source_primary_keys: Vec::new(),
            committed_pos: self.committed_pos.clone(),
            paused_at_pos: self.paused_at_pos.clone(),
            doris_watermark_value: self.doris_watermark_value.clone(),
            doris_initial_cutoff: self.doris_initial_cutoff.clone(),
            source_offset: self.source_offset.clone(),
            last_event_ts_ms: self.last_event_ts_ms,
            last_error: self.last_error.clone(),
            rebuild_shadow_table: self.rebuild_shadow_table.clone(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CheckpointState {
    pub task_id: i64,
    pub fencing_token: i64,
    pub phase: TaskPhase,
    #[serde(default)]
    pub reset: bool,
    #[serde(default)]
    pub binlog: Option<BinlogPosition>,
    #[serde(default)]
    pub timestamp_filter_ms: Option<i64>,
    #[serde(default)]
    pub pending_2pc_txns: Vec<Pending2PcTxn>,
    #[serde(default)]
    pub pending_2pc_target_pos: Option<BinlogPosition>,
    #[serde(default)]
    pub pending_2pc_committed_any: bool,
    /// Per-table keys whose 2PC transactions were already committed during a partial commit failure.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pending_2pc_committed_keys: Vec<String>,
    /// Precommitted Doris 2PC transactions that were decided to ABORT (e.g. strict persist failed)
    /// and whose abort RPC also failed before crash; recovery MUST strictly ABORT these, never COMMIT.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pending_2pc_abort_txns: Vec<Pending2PcTxn>,
    /// Isolated Doris 2PC WAL for snapshot pages/chunks so runtime incremental reconnect recovery
    /// never races with or mutates in-flight snapshot transactions.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub snapshot_pending_2pc_txns: Vec<Pending2PcTxn>,
    /// Generic task-level opaque streaming offset for non-MySQL connectors (Kafka, ES, MongoDB, PG, COS)
    #[serde(default)]
    pub source_offset: Option<serde_json::Value>,
    #[serde(default)]
    pub tables: BTreeMap<String, TableCheckpointState>,
    /// Multi-source sharding per-shard checkpoints keyed by `source_ds.id.to_string()`
    #[serde(default)]
    pub shards: BTreeMap<String, CheckpointState>,
    pub updated_at: DateTime<Utc>,
}

impl CheckpointState {
    pub fn new(task_id: i64, fencing_token: i64) -> Self {
        Self {
            task_id,
            fencing_token,
            phase: TaskPhase::Snapshot,
            reset: false,
            binlog: None,
            timestamp_filter_ms: None,
            pending_2pc_txns: Vec::new(),
            pending_2pc_target_pos: None,
            pending_2pc_committed_any: false,
            pending_2pc_committed_keys: Vec::new(),
            pending_2pc_abort_txns: Vec::new(),
            snapshot_pending_2pc_txns: Vec::new(),
            source_offset: None,
            tables: BTreeMap::new(),
            shards: BTreeMap::new(),
            updated_at: Utc::now(),
        }
    }

    pub fn table_key(source_db: &str, source_table: &str) -> String {
        format!("{}.{}", source_db, source_table)
    }
}

#[derive(Debug, Serialize, Deserialize)]
struct WalEnvelope {
    sha256: String,
    payload: Box<serde_json::value::RawValue>,
}

#[derive(Debug, Error)]
pub enum WalError {
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("serialization error: {0}")]
    Serde(#[from] serde_json::Error),
    #[error("checkpoint wal checksum mismatch (corrupted file)")]
    ChecksumMismatch,
}

/// Crash-safe local atomic checkpoint store using fsync + temp file rename + SHA-256 verification.
#[derive(Debug, Clone)]
pub struct LocalCheckpointStore {
    path: PathBuf,
}

impl LocalCheckpointStore {
    pub fn new<P: Into<PathBuf>>(path: P) -> Self {
        Self { path: path.into() }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn save(&self, state: &CheckpointState) -> Result<(), WalError> {
        let parent_dir = self.path.parent().filter(|p| !p.as_os_str().is_empty());
        if let Some(parent) = parent_dir {
            fs::create_dir_all(parent)?;
        }
        let payload_json = serde_json::to_string(state)?;
        let digest = hex::encode(Sha256::digest(payload_json.as_bytes()));
        let raw_payload = serde_json::value::RawValue::from_string(payload_json)?;
        let env = WalEnvelope {
            sha256: digest,
            payload: raw_payload,
        };
        let env_bytes = serde_json::to_vec_pretty(&env)?;

        // Unique temp filename prevents races if multiple processes ever touch the same directory.
        let pid = std::process::id();
        let nonce = uuid::Uuid::new_v4().simple();
        let tmp_name = format!(
            "{}.{}.{}.wal.tmp",
            self.path
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap_or("checkpoint"),
            pid,
            nonce
        );
        let tmp_path = match parent_dir {
            Some(parent) => parent.join(tmp_name),
            None => PathBuf::from(tmp_name),
        };
        let write_and_rename = || -> std::io::Result<()> {
            {
                let mut file = File::create(&tmp_path)?;
                file.write_all(&env_bytes)?;
                file.sync_all()?;
            }
            fs::rename(&tmp_path, &self.path)?;
            Ok(())
        };
        if let Err(err) = write_and_rename() {
            let _ = fs::remove_file(&tmp_path);
            return Err(err.into());
        }
        // fsync parent directory so the atomic rename entry is durable across power loss.
        let sync_dir = parent_dir.unwrap_or_else(|| Path::new("."));
        if let Ok(dir) = File::open(sync_dir) {
            let _ = dir.sync_all();
        }
        Ok(())
    }

    pub fn load(&self) -> Result<Option<CheckpointState>, WalError> {
        if !self.path.exists() {
            return Ok(None);
        }
        let raw = fs::read(&self.path)?;
        let env: WalEnvelope = serde_json::from_slice(&raw)?;
        let raw_payload_bytes = env.payload.get().as_bytes();
        let actual_digest = hex::encode(Sha256::digest(raw_payload_bytes));
        if actual_digest == env.sha256 {
            let state: CheckpointState = serde_json::from_str(env.payload.get())?;
            return Ok(Some(state));
        }
        // Backward compatibility for legacy pretty-printed WAL files whose sha256 was computed
        // over compact `serde_json::to_vec(&state)` before RawValue envelope was introduced.
        if env.payload.get().contains('\n') {
            if let Ok(state) = serde_json::from_str::<CheckpointState>(env.payload.get()) {
                let legacy_bytes = serde_json::to_vec(&state)?;
                if hex::encode(Sha256::digest(&legacy_bytes)) == env.sha256 {
                    return Ok(Some(state));
                }
            }
        }
        Err(WalError::ChecksumMismatch)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn local_wal_atomic_save_load_and_corruption_detection() {
        let dir = tempfile::tempdir().unwrap();
        let wal_path = dir.path().join("task_42.wal.json");
        let store = LocalCheckpointStore::new(&wal_path);

        assert!(store.load().unwrap().is_none());

        let mut cp = CheckpointState::new(42, 7);
        cp.phase = TaskPhase::Incremental;
        cp.binlog = Some(BinlogPosition {
            file: "mysql-bin.000123".to_string(),
            pos: 987654,
            gtid_set: Some("uuid-1:1-99".to_string()),
        });
        cp.tables.insert(
            CheckpointState::table_key("app_db", "users"),
            TableCheckpointState {
                source_db: "app_db".to_string(),
                source_table: "users".to_string(),
                target_db: "ods_analytics".to_string(),
                target_table: "users".to_string(),
                stage: TableStage::Streaming,
                completed_chunks: vec![0, 1, 2],
                total_chunks: 3,
                snapshot_plan: Some(SnapshotPlanBounds {
                    pk_column: "id".to_string(),
                    min_id: "1".to_string(),
                    max_id: "60000".to_string(),
                    step: "20000".to_string(),
                    ..Default::default()
                }),
                snapshot_keyset_columns: vec![],
                snapshot_keyset_cursor: None,
                snapshot_low_watermark: None,
                snapshot_high_watermark: None,
                snapshot_total_rows: 50_000,
                snapshot_done_rows: 50_000,
                snapshot_total_bytes: 4_096_000,
                snapshot_done_bytes: 4_096_000,
                inc_rows: 120,
                schema_version: 2,
                schema_omitted: false,
                source_columns: vec![],
                source_primary_keys: vec![],
                committed_pos: None,
                paused_at_pos: None,
                doris_watermark_value: None,
                doris_initial_cutoff: None,
                source_offset: None,
                last_event_ts_ms: Some(1_765_000_000_000),
                last_error: None,
                rebuild_shadow_table: None,
            },
        );

        store.save(&cp).unwrap();
        let loaded = store.load().unwrap().expect("checkpoint must exist");
        assert_eq!(loaded.task_id, 42);
        assert_eq!(loaded.fencing_token, 7);
        assert_eq!(loaded.binlog.as_ref().unwrap().pos, 987654);
        assert_eq!(
            loaded
                .tables
                .get("app_db.users")
                .and_then(|t| t.snapshot_plan.as_ref())
                .map(|p| p.step.as_str()),
            Some("20000")
        );

        // Legacy TableCheckpointState JSON without snapshot_plan must deserialize cleanly
        let legacy_json = serde_json::json!({
            "source_db": "db1",
            "source_table": "t1",
            "target_db": "db1",
            "target_table": "t1",
            "stage": "snapshotting",
            "completed_chunks": [0, 1],
            "total_chunks": 10
        });
        let legacy: TableCheckpointState = serde_json::from_value(legacy_json).unwrap();
        assert!(legacy.snapshot_plan.is_none());
        assert_eq!(legacy.completed_chunks, vec![0, 1]);

        // Forward-compatible schema evolution: older WAL JSON missing newly added #[serde(default)]
        // fields must still pass SHA-256 verification because hash validates exact raw payload bytes.
        let older_payload = serde_json::json!({
            "task_id": 42,
            "fencing_token": 7,
            "phase": "incremental",
            "tables": {},
            "updated_at": "2026-12-05T10:00:00Z"
        })
        .to_string();
        let older_digest = hex::encode(Sha256::digest(older_payload.as_bytes()));
        let older_env = format!(
            "{{\n  \"sha256\": \"{}\",\n  \"payload\": {}\n}}",
            older_digest, older_payload
        );
        let evolved_path = dir.path().join("evolved.wal.json");
        fs::write(&evolved_path, older_env).unwrap();
        let evolved_loaded = LocalCheckpointStore::new(&evolved_path)
            .load()
            .unwrap()
            .expect("schema-evolved WAL must verify");
        assert_eq!(evolved_loaded.task_id, 42);
        assert!(!evolved_loaded.reset);

        // Tamper file content to verify checksum guard
        let corrupted = fs::read_to_string(&wal_path)
            .unwrap()
            .replace("987654", "999999");
        fs::write(&wal_path, corrupted).unwrap();
        let err = store.load().unwrap_err();
        assert!(matches!(err, WalError::ChecksumMismatch));
    }

    #[test]
    fn gtid_failover_comparison_never_drops_lower_filename_new_master_events() {
        let old_committed = BinlogPosition {
            file: "mysql-bin.000500".to_string(),
            pos: 99_000,
            gtid_set: Some("uuid-old:1-100".to_string()),
        };
        // After failover, new master starts at mysql-bin.000001 with new UUID transaction
        let new_master_ev = BinlogPosition {
            file: "mysql-bin.000001".to_string(),
            pos: 256,
            gtid_set: Some("uuid-old:1-100,uuid-new:1".to_string()),
        };
        assert!(!new_master_ev.is_already_covered_by(&old_committed));
        assert!(new_master_ev.has_reached(&old_committed));

        // Replaying an already-committed GTID event IS covered
        let replayed_ev = BinlogPosition {
            file: "mysql-bin.000499".to_string(),
            pos: 100,
            gtid_set: Some("uuid-old:1-90".to_string()),
        };
        assert!(replayed_ev.is_already_covered_by(&old_committed));
    }

    #[test]
    fn cmp_file_pos_compares_numeric_suffix_across_rollover_and_gtid_contains_tx() {
        let p999999 = BinlogPosition {
            file: "mysql-bin.999999".to_string(),
            pos: 500,
            gtid_set: None,
        };
        let p1000000 = BinlogPosition {
            file: "mysql-bin.1000000".to_string(),
            pos: 100,
            gtid_set: None,
        };
        assert_eq!(p999999.cmp_file_pos(&p1000000), Some(std::cmp::Ordering::Less));
        assert_eq!(p1000000.cmp_file_pos(&p999999), Some(std::cmp::Ordering::Greater));
        assert!(p999999.is_already_covered_by(&p1000000));
        assert!(!p1000000.is_already_covered_by(&p999999));

        assert!(gtid_set_contains_tx("UUID-A:1-10:15", "uuid-a", 10));
        assert!(gtid_set_contains_tx("UUID-A:1-10:15", "uuid-a", 15));
        assert!(!gtid_set_contains_tx("UUID-A:1-10:15", "uuid-a", 11));
        assert!(!gtid_set_contains_tx("UUID-A:1-10:15", "uuid-b", 1));
    }

    #[test]
    fn pending_2pc_new_fields_are_backward_compatible_and_roundtrip() {
        // Legacy JSON missing target_table and pending_2pc_committed_any must deserialize cleanly
        let legacy = serde_json::json!({
            "task_id": 99,
            "fencing_token": 3,
            "phase": "incremental",
            "pending_2pc_txns": [
                { "target_db": "ods", "txn_id": 12345, "label": "lbl_0" }
            ],
            "tables": {},
            "updated_at": "2026-12-06T00:00:00Z"
        });
        let parsed: CheckpointState = serde_json::from_value(legacy).unwrap();
        assert!(!parsed.pending_2pc_committed_any);
        assert_eq!(parsed.pending_2pc_txns.len(), 1);
        assert_eq!(parsed.pending_2pc_txns[0].target_table, "");

        let mut cp = CheckpointState::new(99, 4);
        cp.pending_2pc_committed_any = true;
        cp.pending_2pc_txns.push(Pending2PcTxn {
            target_db: "ods".to_string(),
            target_table: "orders".to_string(),
            txn_id: 555,
            label: "xsync_lbl_1".to_string(),
            source_key: Some("app.orders".to_string()),
            ..Default::default()
        });
        let raw = serde_json::to_string(&cp).unwrap();
        let rt: CheckpointState = serde_json::from_str(&raw).unwrap();
        assert!(rt.pending_2pc_committed_any);
        assert_eq!(rt.pending_2pc_txns[0].target_table, "orders");
    }

    #[test]
    fn table_checkpoint_clone_omitting_schema_preserves_all_other_fields() {
        let orig = TableCheckpointState {
            source_db: "app".to_string(),
            source_table: "orders".to_string(),
            target_db: "ods".to_string(),
            target_table: "orders".to_string(),
            stage: TableStage::Streaming,
            completed_chunks: vec![1, 2, 3],
            total_chunks: 3,
            snapshot_plan: Some(SnapshotPlanBounds {
                pk_column: "id".to_string(),
                min_id: "1".to_string(),
                max_id: "100".to_string(),
                step: "50".to_string(),
                ..Default::default()
            }),
            snapshot_keyset_columns: vec!["id".to_string()],
            snapshot_keyset_cursor: Some(vec!["100".to_string()]),
            snapshot_low_watermark: Some(BinlogPosition {
                file: "mysql-bin.000010".to_string(),
                pos: 120,
                gtid_set: None,
            }),
            snapshot_high_watermark: Some(BinlogPosition {
                file: "mysql-bin.000010".to_string(),
                pos: 456,
                gtid_set: None,
            }),
            snapshot_total_rows: 100,
            snapshot_done_rows: 100,
            snapshot_total_bytes: 4096,
            snapshot_done_bytes: 4096,
            inc_rows: 42,
            schema_version: 5,
            schema_omitted: false,
            source_columns: vec![SavedColumnSchema {
                name: "id".to_string(),
                data_type: "bigint".to_string(),
                column_type: "bigint".to_string(),
                nullable: false,
                default_value: None,
                is_primary_key: true,
                pk_ordinal: 1,
                auto_increment: true,
                comment: Some("pk".to_string()),
                char_max_len: None,
                numeric_precision: Some(20),
                numeric_scale: Some(0),
                datetime_precision: None,
                is_unsigned: false,
                is_generated: false,
                is_virtual_generated: false,
            }],
            source_primary_keys: vec!["id".to_string()],
            committed_pos: Some(BinlogPosition {
                file: "mysql-bin.000011".to_string(),
                pos: 999,
                gtid_set: None,
            }),
            paused_at_pos: None,
            doris_watermark_value: Some("2026-12-09".to_string()),
            doris_initial_cutoff: Some("2026-12-01".to_string()),
            source_offset: Some(serde_json::json!({"lsn": 7})),
            last_event_ts_ms: Some(1_796_800_000_000),
            last_error: Some("none".to_string()),
            rebuild_shadow_table: Some("task_instances__rcdc_rb_deadbeef".to_string()),
        };

        let compact = orig.clone_omitting_schema();
        assert!(compact.schema_omitted);
        assert!(compact.source_columns.is_empty());
        assert!(compact.source_primary_keys.is_empty());
        assert_eq!(
            compact.rebuild_shadow_table.as_deref(),
            Some("task_instances__rcdc_rb_deadbeef")
        );

        let mut expected = orig.clone();
        expected.source_columns.clear();
        expected.source_primary_keys.clear();
        expected.schema_omitted = true;
        assert_eq!(compact, expected);
    }

    #[test]
    fn local_wal_save_handles_bare_relative_path_and_cleans_up_tmp_on_failure() {
        struct RemoveOnDrop(PathBuf);
        impl Drop for RemoveOnDrop {
            fn drop(&mut self) {
                let _ = fs::remove_file(&self.0);
            }
        }

        // Bare filename with empty parent() must not fail with ENOENT from create_dir_all("")
        let bare_name = format!(
            ".rustcdc_bare_wal_test_{}_{}.wal.json",
            std::process::id(),
            uuid::Uuid::new_v4().simple()
        );
        let bare_path = PathBuf::from(&bare_name);
        assert_eq!(bare_path.parent(), Some(Path::new("")));
        let _cleanup = RemoveOnDrop(bare_path.clone());

        let store = LocalCheckpointStore::new(&bare_path);
        let cp = CheckpointState::new(77, 1);
        store.save(&cp).expect("bare relative WAL path must save cleanly");
        let loaded = store.load().unwrap().expect("bare relative WAL must load");
        assert_eq!(loaded.task_id, 77);

        // If rename fails (target path is an existing directory), no .wal.tmp file may leak
        let dir = tempfile::tempdir().unwrap();
        let target_dir = dir.path().join("occupied_dir");
        fs::create_dir(&target_dir).unwrap();
        let failing_store = LocalCheckpointStore::new(&target_dir);
        assert!(failing_store.save(&cp).is_err());

        let leaked_tmps: Vec<_> = fs::read_dir(dir.path())
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| e.file_name().to_string_lossy().ends_with(".wal.tmp"))
            .collect();
        assert!(
            leaked_tmps.is_empty(),
            "temp WAL file leaked after failed rename: {:?}",
            leaked_tmps
        );
    }

    #[test]
    fn parse_gtid_intervals_strips_tabs_rejects_corrupt_and_supports_tagged_gtids() {
        // ASCII whitespace including tabs
        let tabbed = parse_gtid_intervals("UUID-A:\t1-5\t:\t6-10,\tUUID-B:\n1-3\r");
        assert_eq!(tabbed.get("uuid-a"), Some(&vec![(1, 10)]));
        assert_eq!(tabbed.get("uuid-b"), Some(&vec![(1, 3)]));

        // Corrupt / empty interval must not insert an empty entry that makes subset return true
        assert!(parse_gtid_intervals("uuid-a:corrupt").is_empty());
        assert!(!gtid_set_is_subset("uuid-a:corrupt", "uuid-a:1-10"));
        assert!(!gtid_set_is_subset("uuid-a:corrupt", "uuid-a:corrupt:1-10"));

        // MySQL 8.0+ tagged GTIDs must never be conflated with untagged GTIDs
        let tagged = parse_gtid_intervals("UUID-A:Tag1:1-10");
        assert_eq!(tagged.get("uuid-a:tag1"), Some(&vec![(1, 10)]));
        assert!(!tagged.contains_key("uuid-a"));

        assert!(!gtid_set_is_subset("uuid-a:tag1:1-5", "uuid-a:1-10"));
        assert!(!gtid_set_is_subset("uuid-a:1-5", "uuid-a:tag1:1-10"));
        assert!(gtid_set_is_subset("UUID-A:TAG1:1-5", "uuid-a:tag1:1-10"));
        assert!(!gtid_set_contains_tx("uuid-a:tag1:1-10", "uuid-a", 5));

        // Combined untagged + multiple tagged groups under one UUID
        let multi = parse_gtid_intervals("uuid-a:1-5:tag1:1-10:tag2:1-3");
        assert_eq!(multi.get("uuid-a"), Some(&vec![(1, 5)]));
        assert_eq!(multi.get("uuid-a:tag1"), Some(&vec![(1, 10)]));
        assert_eq!(multi.get("uuid-a:tag2"), Some(&vec![(1, 3)]));
    }

    #[test]
    fn is_already_covered_by_treats_equal_file_pos_consistently_with_gtid() {
        let p1 = BinlogPosition {
            file: "mysql-bin.000010".to_string(),
            pos: 500,
            gtid_set: None,
        };
        let p_same = p1.clone();
        let p_later = BinlogPosition {
            file: "mysql-bin.000010".to_string(),
            pos: 600,
            gtid_set: None,
        };
        assert!(p1.is_already_covered_by(&p_same));
        assert!(p1.is_already_covered_by(&p_later));
        assert!(!p_later.is_already_covered_by(&p1));

        let g1 = BinlogPosition {
            file: "mysql-bin.000010".to_string(),
            pos: 500,
            gtid_set: Some("uuid-1:1-10".to_string()),
        };
        assert!(g1.is_already_covered_by(&g1));
    }
}
