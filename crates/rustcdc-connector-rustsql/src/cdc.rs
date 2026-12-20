use crate::catalog::introspect_table_on_client;
use crate::types::{apply_consistency_hint, escape_sqlite_ident, find_col, sql_value_to_cell};
use crate::wire::{
    CdcBatch, CdcEvent, CdcMode, CdcOp, EngineHint, RustSqlConfig, RustSqlWireClient, SqlValue,
};
use crate::RustSqlConnector;
use anyhow::{anyhow, Result};
use async_trait::async_trait;
use chrono::Utc;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::{File, OpenOptions};
use std::hash::{BuildHasher, Hasher};
use std::io::{BufRead, BufReader, BufWriter, Write};
#[cfg(unix)]
use std::os::unix::fs::OpenOptionsExt;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, watch, Mutex, Semaphore};
use tokio::task::JoinSet;
use tracing::{debug, info, warn};
use rustcdc_connector_api::{StreamCallback, StreamMessage, StreamingSource};
use rustcdc_protocol::{CellValue, ChangeEvent, DmlOp, ResourceId, RowRecord};
use rustcdc_schema::TableSchema;

const MAX_CONCURRENT_SNAPSHOT_DBS: usize = 4;
const MAX_DEDICATED_CDC_CONNS: usize = 12;
const MAX_DRAIN_BATCHES_PER_TURN: usize = 16;
const STREAM_CHANNEL_CAPACITY: usize = 128;
const DEFAULT_SPOOL_MEM_LIMIT: usize = 8_192;

static SPOOL_FILE_SEQ: AtomicU64 = AtomicU64::new(1);

fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DbCdcCursor {
    pub db_uuid: String,
    pub event_id: u64,
    /// True once all tables in this database have finished their initial snapshot.
    /// Defaults to `true` for legacy checkpoints written before per-DB snapshot tracking.
    #[serde(default = "default_true")]
    pub snapshot_done: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct NativeCdcOffset {
    pub mode: String,
    pub per_db: BTreeMap<String, DbCdcCursor>,
}

/// Hybrid memory + disk-spill spool holding CDC events for a single table while it is
/// snapshotting so live CDC can continuously advance past RustSQL's pruning window without
/// unbounded worker RSS growth.
pub(crate) struct HybridCdcSpool {
    mem_limit: usize,
    in_mem: Vec<CdcEvent>,
    spill_path: Option<PathBuf>,
    spill_writer: Option<BufWriter<File>>,
    spilled_count: usize,
}

fn sanitize_sql_values_for_json(vals: &mut [SqlValue]) {
    for v in vals {
        if let SqlValue::Real(f) = v {
            if !f.is_finite() {
                *v = SqlValue::Null;
            }
        }
    }
}

fn sanitize_cdc_event_for_spool(mut ev: CdcEvent) -> CdcEvent {
    if let Some(ref mut before) = ev.before {
        sanitize_sql_values_for_json(before);
    }
    if let Some(ref mut after) = ev.after {
        sanitize_sql_values_for_json(after);
    }
    ev
}

fn create_private_spool_file() -> Result<(PathBuf, File)> {
    let base_dir = std::env::temp_dir();
    for _ in 0..8 {
        let seq = SPOOL_FILE_SEQ.fetch_add(1, Ordering::Relaxed);
        let rs = std::collections::hash_map::RandomState::new();
        let mut h = rs.build_hasher();
        h.write_u64(seq);
        h.write_u32(std::process::id());
        let rand_hex = format!("{:016x}", h.finish());
        let path = base_dir.join(format!(
            "rustcdc_rustsql_cdc_spool_{}_{}_{}.jsonl",
            std::process::id(),
            seq,
            rand_hex
        ));
        let mut opts = OpenOptions::new();
        opts.write(true).create_new(true);
        #[cfg(unix)]
        {
            opts.mode(0o600);
        }
        match opts.open(&path) {
            Ok(f) => return Ok((path, f)),
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(e) => return Err(e.into()),
        }
    }
    Err(anyhow!("无法创建唯一的 RustSQL CDC 临时落盘文件"))
}

struct AbortOnDrop<T>(Option<tokio::task::JoinHandle<T>>);

impl<T> AbortOnDrop<T> {
    fn new(handle: tokio::task::JoinHandle<T>) -> Self {
        Self(Some(handle))
    }

    async fn join(mut self) -> std::result::Result<T, tokio::task::JoinError> {
        self.0
            .take()
            .expect("AbortOnDrop join called once")
            .await
    }
}

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        if let Some(h) = self.0.take() {
            h.abort();
        }
    }
}

impl HybridCdcSpool {
    pub(crate) fn new() -> Self {
        Self::with_mem_limit(DEFAULT_SPOOL_MEM_LIMIT)
    }

    pub(crate) fn with_mem_limit(mem_limit: usize) -> Self {
        Self {
            mem_limit: mem_limit.max(1),
            in_mem: Vec::new(),
            spill_path: None,
            spill_writer: None,
            spilled_count: 0,
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.in_mem.is_empty() && self.spilled_count == 0
    }

    pub(crate) fn push(&mut self, ev: CdcEvent) -> Result<()> {
        if self.spill_writer.is_none() && self.in_mem.len() < self.mem_limit {
            self.in_mem.push(ev);
            return Ok(());
        }
        if self.spill_writer.is_none() {
            let (path, file) = create_private_spool_file()?;
            self.spill_writer = Some(BufWriter::new(file));
            self.spill_path = Some(path);
        }
        let clean_ev = sanitize_cdc_event_for_spool(ev);
        if let Some(writer) = self.spill_writer.as_mut() {
            serde_json::to_writer(&mut *writer, &clean_ev)?;
            writer.write_all(b"\n")?;
            self.spilled_count += 1;
        }
        Ok(())
    }

    pub(crate) fn take_all(&mut self) -> Result<SpoolDrain> {
        let in_mem = std::mem::take(&mut self.in_mem);
        if let Some(mut writer) = self.spill_writer.take() {
            writer.flush()?;
        }
        let spill_path = self.spill_path.take();
        self.spilled_count = 0;
        Ok(SpoolDrain {
            in_mem: in_mem.into_iter(),
            spill_path,
            reader: None,
        })
    }
}

impl Drop for HybridCdcSpool {
    fn drop(&mut self) {
        self.spill_writer.take();
        if let Some(path) = self.spill_path.take() {
            let _ = std::fs::remove_file(path);
        }
    }
}

pub(crate) struct SpoolDrain {
    in_mem: std::vec::IntoIter<CdcEvent>,
    spill_path: Option<PathBuf>,
    reader: Option<BufReader<File>>,
}

impl SpoolDrain {
    pub(crate) fn next_chunk(&mut self, max_items: usize) -> Result<Option<Vec<CdcEvent>>> {
        let cap = max_items.max(1);
        let mut out = Vec::with_capacity(cap.min(1024));
        while out.len() < cap {
            if let Some(ev) = self.in_mem.next() {
                out.push(ev);
            } else {
                break;
            }
        }
        if !out.is_empty() {
            return Ok(Some(out));
        }
        if self.reader.is_none() {
            if let Some(ref path) = self.spill_path {
                self.reader = Some(BufReader::new(File::open(path)?));
            }
        }
        if let Some(reader) = self.reader.as_mut() {
            let mut line = String::new();
            while out.len() < cap {
                line.clear();
                let n = reader.read_line(&mut line)?;
                if n == 0 {
                    break;
                }
                let trimmed = line.trim();
                if trimmed.is_empty() {
                    continue;
                }
                let ev: CdcEvent = serde_json::from_str(trimmed)?;
                out.push(ev);
            }
            if !out.is_empty() {
                return Ok(Some(out));
            }
            self.reader.take();
            if let Some(path) = self.spill_path.take() {
                let _ = std::fs::remove_file(path);
            }
        }
        Ok(None)
    }
}

impl Drop for SpoolDrain {
    fn drop(&mut self) {
        self.reader.take();
        if let Some(path) = self.spill_path.take() {
            let _ = std::fs::remove_file(path);
        }
    }
}

struct DbSpoolState {
    pending_tables: HashSet<String>,
    spools: HashMap<String, HybridCdcSpool>,
}

impl DbSpoolState {
    fn new(res_list: &[ResourceId]) -> Self {
        let pending_tables = res_list
            .iter()
            .map(|r| r.name.to_ascii_lowercase())
            .collect();
        Self {
            pending_tables,
            spools: HashMap::new(),
        }
    }
}

struct MultiplexDbState {
    db: String,
    table_names: Vec<String>,
    cursor: DbCdcCursor,
}

enum DbStreamItem {
    SchemaUpdates {
        db: String,
        updates: Vec<(String, TableSchema)>,
    },
    SnapshotTableStart {
        resource: ResourceId,
        total_rows: u64,
    },
    SnapshotChange(ChangeEvent),
    SnapshotTableDone {
        resource: ResourceId,
        done_rows: u64,
    },
    SpooledCdc {
        db: String,
        events: Vec<CdcEvent>,
        schema_updates: Vec<(String, TableSchema)>,
    },
    DbSnapshotDone {
        db: String,
        db_uuid: String,
        event_id: u64,
    },
    CdcDeliver {
        db: String,
        batch: CdcBatch,
        schema_updates: Vec<(String, TableSchema)>,
        advance_checkpoint: bool,
    },
    Fatal(anyhow::Error),
}

async fn fetch_cdc_batch_with_progress(
    client: &mut RustSqlWireClient,
    after_event_id: u64,
    table_names: &[String],
    limit: u32,
    wait_ms: u32,
) -> Result<CdcBatch> {
    let batch = client
        .cdc_fetch(after_event_id, table_names, limit, wait_ms)
        .await?;
    if !batch.gap_detected && batch.events.is_empty() && batch.has_more && !table_names.is_empty() {
        // Defensive fallback: if server applied `LIMIT` before table filtering and returned an
        // empty page with `has_more=true`, re-fetch unfiltered so `after_event_id` always makes
        // forward progress instead of livelocking until CDC logs are pruned.
        debug!(
            "RustSQL CDC returned empty page with has_more=true at cursor={}; falling back to unfiltered fetch",
            after_event_id
        );
        return client.cdc_fetch(after_event_id, &[], limit, 0).await;
    }
    Ok(batch)
}

async fn refresh_ddl_schemas(
    client: &mut RustSqlWireClient,
    db: &str,
    events: &[CdcEvent],
    consistency: Option<&str>,
) -> Vec<(String, TableSchema)> {
    let mut updates = Vec::new();
    let mut seen: HashSet<String> = HashSet::new();
    for ev in events {
        if ev.op != CdcOp::Ddl {
            continue;
        }
        let tbl_lower = ev.table.to_ascii_lowercase();
        if !seen.insert(tbl_lower.clone()) {
            continue;
        }
        if let Ok(fresh) = introspect_table_on_client(client, db, &ev.table, consistency).await {
            updates.push((tbl_lower, fresh));
        }
    }
    updates
}

fn validate_batch_continuity(db: &str, cur: &DbCdcCursor, batch: &CdcBatch) -> Result<()> {
    if !cur.db_uuid.is_empty() && !batch.db_uuid.is_empty() && cur.db_uuid != batch.db_uuid {
        return Err(anyhow!(
            "FATAL_POLICY_ERROR: RustSQL 数据库 '{}' 实例 UUID 在运行期间变更 (old={}, new={})，停止同步防止位点错位",
            db,
            cur.db_uuid,
            batch.db_uuid
        ));
    }
    if batch.gap_detected {
        return Err(anyhow!(
            "FATAL_POLICY_ERROR: RustSQL 数据库 '{}' CDC 日志已被裁剪 (cursor={} < pruned_through_id={})，拒绝静默跳过变更，请重置位点重新全量同步",
            db,
            cur.event_id,
            batch.pruned_through_id
        ));
    }
    Ok(())
}

fn compute_batch_next_event_id(cur_event_id: u64, batch: &CdcBatch) -> u64 {
    let mut next_id = cur_event_id;
    for ev in &batch.events {
        next_id = next_id.max(ev.event_id);
    }
    if !batch.has_more && batch.latest_event_id > next_id {
        next_id = batch.latest_event_id;
    }
    next_id
}

async fn send_item_cancellable(
    tx: &mpsc::Sender<DbStreamItem>,
    item: DbStreamItem,
    abort_rx: &mut watch::Receiver<bool>,
) -> bool {
    if *abort_rx.borrow() {
        return false;
    }
    tokio::select! {
        res = tx.send(item) => res.is_ok(),
        _ = abort_rx.changed() => false,
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_single_db_cdc_loop(
    cfg: RustSqlConfig,
    db: String,
    table_names: Vec<String>,
    initial_client: Option<RustSqlWireClient>,
    mut cur: DbCdcCursor,
    tx: mpsc::Sender<DbStreamItem>,
    abort_tx: watch::Sender<bool>,
    mut abort_rx: watch::Receiver<bool>,
) {
    let idle_wait_ms = cfg.cdc_wait_ms.clamp(50, 5_000);
    let mut client = initial_client;
    let mut backoff_ms = 200u64;
    let mut drain_fast = true;

    loop {
        if *abort_rx.borrow() {
            break;
        }
        if client.is_none() {
            match RustSqlWireClient::connect(&cfg, Some(&db)).await {
                Ok(c) => client = Some(c),
                Err(e) => {
                    warn!("RustSQL CDC 重连数据库 '{}' 失败: {}", db, e);
                    tokio::select! {
                        _ = abort_rx.changed() => break,
                        _ = tokio::time::sleep(Duration::from_millis(backoff_ms)) => {}
                    }
                    backoff_ms = (backoff_ms * 2).min(5_000);
                    continue;
                }
            }
        }
        let wait_ms = if drain_fast { 0 } else { idle_wait_ms };
        let fetch_res = {
            let c = client.as_mut().unwrap();
            fetch_cdc_batch_with_progress(
                c,
                cur.event_id,
                &table_names,
                cfg.cdc_batch_limit,
                wait_ms,
            )
            .await
        };
        let batch = match fetch_res {
            Ok(b) => {
                backoff_ms = 200;
                b
            }
            Err(e) => {
                let msg = format!("{:#}", e);
                if msg.contains("CDC is disabled") || msg.contains("FATAL_POLICY_ERROR") {
                    let _ = tx.send(DbStreamItem::Fatal(anyhow!("FATAL_POLICY_ERROR: {}", msg))).await;
                    let _ = abort_tx.send(true);
                    break;
                }
                warn!("RustSQL CDC 拉取数据库 '{}' 失败，准备重连: {}", db, msg);
                client = None;
                tokio::select! {
                    _ = abort_rx.changed() => break,
                    _ = tokio::time::sleep(Duration::from_millis(backoff_ms)) => {}
                }
                backoff_ms = (backoff_ms * 2).min(5_000);
                continue;
            }
        };

        if let Err(fatal) = validate_batch_continuity(&db, &cur, &batch) {
            let _ = tx.send(DbStreamItem::Fatal(fatal)).await;
            let _ = abort_tx.send(true);
            break;
        }

        let schema_updates = if batch.events.iter().any(|e| e.op == CdcOp::Ddl) {
            if let Some(c) = client.as_mut() {
                refresh_ddl_schemas(c, &db, &batch.events, cfg.consistency.as_deref()).await
            } else {
                Vec::new()
            }
        } else {
            Vec::new()
        };

        let next_event_id = compute_batch_next_event_id(cur.event_id, &batch);
        let stalled_empty_has_more = batch.events.is_empty() && batch.has_more && next_event_id == cur.event_id;
        drain_fast = (batch.has_more && !stalled_empty_has_more) || !batch.events.is_empty();

        if cur.db_uuid.is_empty() && !batch.db_uuid.is_empty() {
            cur.db_uuid = batch.db_uuid.clone();
        }
        let progressed = next_event_id > cur.event_id;
        cur.event_id = next_event_id;

        if !batch.events.is_empty() || progressed {
            if !send_item_cancellable(
                &tx,
                DbStreamItem::CdcDeliver {
                    db: db.clone(),
                    batch,
                    schema_updates,
                    advance_checkpoint: true,
                },
                &mut abort_rx,
            )
            .await
            {
                break;
            }
        } else if stalled_empty_has_more {
            warn!(
                "RustSQL CDC 数据库 '{}' 无过滤重试后仍返回空页且 has_more=true (cursor={})，短暂退避防止空转",
                db, cur.event_id
            );
            tokio::select! {
                _ = abort_rx.changed() => break,
                _ = tokio::time::sleep(Duration::from_millis(200)) => {}
            }
        }
    }
}

async fn run_multiplexed_cdc_worker(
    cfg: RustSqlConfig,
    mut initial_dbs: Vec<MultiplexDbState>,
    mut incoming_rx: mpsc::UnboundedReceiver<MultiplexDbState>,
    tx: mpsc::Sender<DbStreamItem>,
    abort_tx: watch::Sender<bool>,
    mut abort_rx: watch::Receiver<bool>,
) {
    let idle_sleep_ms = cfg.cdc_wait_ms.clamp(50, 250);
    let single_wait_ms = cfg.cdc_wait_ms.clamp(50, 5_000);
    let mut client: Option<RustSqlWireClient> = None;
    let mut backoff_ms = 200u64;
    let mut incoming_open = true;
    let mut rr_offset = 0usize;

    loop {
        if *abort_rx.borrow() {
            break;
        }
        if incoming_open {
            loop {
                match incoming_rx.try_recv() {
                    Ok(new_db) => initial_dbs.push(new_db),
                    Err(mpsc::error::TryRecvError::Empty) => break,
                    Err(mpsc::error::TryRecvError::Disconnected) => {
                        incoming_open = false;
                        break;
                    }
                }
            }
        }
        if initial_dbs.is_empty() {
            if !incoming_open {
                break;
            }
            tokio::select! {
                _ = abort_rx.changed() => break,
                maybe = incoming_rx.recv() => {
                    match maybe {
                        Some(st) => initial_dbs.push(st),
                        None => break,
                    }
                }
            }
            continue;
        }

        let mut any_busy = false;
        let mut had_transient_err = false;
        let db_count = initial_dbs.len();
        let only_one_db = db_count == 1;
        let start_idx = rr_offset % db_count;
        rr_offset = rr_offset.wrapping_add(1);

        for step in 0..db_count {
            let st = &mut initial_dbs[(start_idx + step) % db_count];
            if *abort_rx.borrow() {
                return;
            }
            if client.is_none() {
                match RustSqlWireClient::connect(&cfg, Some(&st.db)).await {
                    Ok(c) => client = Some(c),
                    Err(e) => {
                        if e.downcast_ref::<crate::wire::ServerWireError>()
                            .is_some_and(crate::wire::ServerWireError::is_fail_fast_connect_error)
                        {
                            let _ = tx
                                .send(DbStreamItem::Fatal(anyhow!(
                                    "FATAL_POLICY_ERROR: RustSQL 多路复用 CDC 连接数据库 '{}' 失败: {:#}",
                                    st.db,
                                    e
                                )))
                                .await;
                            let _ = abort_tx.send(true);
                            return;
                        }
                        warn!("RustSQL 多路复用 CDC 连接数据库 '{}' 失败: {}", st.db, e);
                        had_transient_err = true;
                        continue;
                    }
                }
            }
            if let Some(c) = client.as_mut() {
                if let Err(e) = c.use_database(&st.db).await {
                    if e.downcast_ref::<crate::wire::ServerWireError>()
                        .is_some_and(crate::wire::ServerWireError::is_fail_fast_connect_error)
                    {
                        let _ = tx
                            .send(DbStreamItem::Fatal(anyhow!(
                                "FATAL_POLICY_ERROR: RustSQL 多路复用 CDC 切换数据库 '{}' 失败: {:#}",
                                st.db,
                                e
                            )))
                            .await;
                        let _ = abort_tx.send(true);
                        return;
                    }
                    warn!("RustSQL 多路复用 CDC 切换数据库 '{}' 失败，准备重连: {}", st.db, e);
                    client = None;
                    had_transient_err = true;
                    continue;
                }
            }

            // Drain up to MAX_DRAIN_BATCHES_PER_TURN batches continuously for busy DBs (`wait_ms = 0`)
            for turn in 0..MAX_DRAIN_BATCHES_PER_TURN {
                if *abort_rx.borrow() {
                    return;
                }
                let wait_ms = if only_one_db && turn == 0 && !any_busy {
                    single_wait_ms
                } else {
                    0
                };
                let fetch_res = {
                    let c = client.as_mut().unwrap();
                    fetch_cdc_batch_with_progress(
                        c,
                        st.cursor.event_id,
                        &st.table_names,
                        cfg.cdc_batch_limit,
                        wait_ms,
                    )
                    .await
                };
                let batch = match fetch_res {
                    Ok(b) => {
                        backoff_ms = 200;
                        b
                    }
                    Err(e) => {
                        let msg = format!("{:#}", e);
                        if msg.contains("CDC is disabled")
                            || msg.contains("FATAL_POLICY_ERROR")
                            || e.downcast_ref::<crate::wire::ServerWireError>().is_some_and(
                                crate::wire::ServerWireError::is_fail_fast_connect_error,
                            )
                        {
                            let _ = tx.send(DbStreamItem::Fatal(anyhow!("FATAL_POLICY_ERROR: {}", msg))).await;
                            let _ = abort_tx.send(true);
                            return;
                        }
                        warn!("RustSQL 多路复用 CDC 拉取 '{}' 失败，准备重连: {}", st.db, msg);
                        client = None;
                        had_transient_err = true;
                        break;
                    }
                };

                if let Err(fatal) = validate_batch_continuity(&st.db, &st.cursor, &batch) {
                    let _ = tx.send(DbStreamItem::Fatal(fatal)).await;
                    let _ = abort_tx.send(true);
                    return;
                }

                let schema_updates = if batch.events.iter().any(|e| e.op == CdcOp::Ddl) {
                    if let Some(c) = client.as_mut() {
                        refresh_ddl_schemas(c, &st.db, &batch.events, cfg.consistency.as_deref()).await
                    } else {
                        Vec::new()
                    }
                } else {
                    Vec::new()
                };

                let next_event_id = compute_batch_next_event_id(st.cursor.event_id, &batch);
                let stalled = batch.events.is_empty() && batch.has_more && next_event_id == st.cursor.event_id;
                let has_more = batch.has_more && !stalled;
                let non_empty = !batch.events.is_empty();
                if st.cursor.db_uuid.is_empty() && !batch.db_uuid.is_empty() {
                    st.cursor.db_uuid = batch.db_uuid.clone();
                }
                let progressed = next_event_id > st.cursor.event_id;
                st.cursor.event_id = next_event_id;

                if (non_empty || progressed)
                    && !send_item_cancellable(
                        &tx,
                        DbStreamItem::CdcDeliver {
                            db: st.db.clone(),
                            batch,
                            schema_updates,
                            advance_checkpoint: true,
                        },
                        &mut abort_rx,
                    )
                    .await
                {
                    return;
                }
                if has_more || non_empty {
                    any_busy = true;
                }
                if !has_more {
                    break;
                }
            }
        }

        if had_transient_err {
            tokio::select! {
                _ = abort_rx.changed() => break,
                _ = tokio::time::sleep(Duration::from_millis(backoff_ms)) => {}
            }
            backoff_ms = (backoff_ms * 2).min(5_000);
        } else if !any_busy && !only_one_db {
            tokio::select! {
                _ = abort_rx.changed() => break,
                maybe = incoming_rx.recv(), if incoming_open => {
                    match maybe {
                        Some(st) => initial_dbs.push(st),
                        None => {
                            incoming_open = false;
                            tokio::select! {
                                _ = abort_rx.changed() => break,
                                _ = tokio::time::sleep(Duration::from_millis(idle_sleep_ms as u64)) => {}
                            }
                        }
                    }
                }
                _ = tokio::time::sleep(Duration::from_millis(idle_sleep_ms as u64)) => {}
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_db_snapshot_then_cdc(
    cfg: RustSqlConfig,
    db: String,
    res_list: Vec<ResourceId>,
    prev_cursor: Option<DbCdcCursor>,
    snapshot_sem: Arc<Semaphore>,
    use_dedicated_cdc: bool,
    pool_handoff_tx: Option<mpsc::UnboundedSender<MultiplexDbState>>,
    tx: mpsc::Sender<DbStreamItem>,
    abort_tx: watch::Sender<bool>,
    mut abort_rx: watch::Receiver<bool>,
) {
    // 1. Acquire snapshot slot BEFORE capturing CDC anchor so queued databases never freeze
    // an old cursor while waiting behind other databases' snapshots!
    let permit = tokio::select! {
        res = snapshot_sem.acquire_owned() => match res {
            Ok(p) => p,
            Err(_) => return,
        },
        _ = abort_rx.changed() => return,
    };
    if *abort_rx.borrow() {
        return;
    }

    // 2. Connect & capture fresh CDC anchor right as this database's snapshot begins
    let mut cdc_client = match RustSqlWireClient::connect(&cfg, Some(&db)).await {
        Ok(c) => c,
        Err(e) => {
            let _ = tx.send(DbStreamItem::Fatal(e)).await;
            let _ = abort_tx.send(true);
            return;
        }
    };
    if !cdc_client.supports_cdc() {
        let _ = tx
            .send(DbStreamItem::Fatal(anyhow!(
                "FATAL_POLICY_ERROR: RustSQL 节点不支持原生 CDC 协议 (CAP_CDC)，请升级 RustSQL"
            )))
            .await;
        let _ = abort_tx.send(true);
        return;
    }
    let st = match cdc_client.cdc_status().await {
        Ok(s) => s,
        Err(e) => {
            let _ = tx.send(DbStreamItem::Fatal(e)).await;
            let _ = abort_tx.send(true);
            return;
        }
    };
    if !st.enabled {
        let _ = tx
            .send(DbStreamItem::Fatal(anyhow!(
                "FATAL_POLICY_ERROR: RustSQL 数据库 '{}' 未启用原生 CDC，请在 rustsql.toml 配置 [cdc] enabled = true",
                db
            )))
            .await;
        let _ = abort_tx.send(true);
        return;
    }
    if let Some(ref prev) = prev_cursor {
        if !prev.db_uuid.is_empty() && !st.db_uuid.is_empty() && prev.db_uuid != st.db_uuid {
            let _ = tx
                .send(DbStreamItem::Fatal(anyhow!(
                    "FATAL_POLICY_ERROR: RustSQL 数据库 '{}' 实例 UUID 已变更 (saved={}, current={})，疑似重建库，请重置位点重新同步",
                    db,
                    prev.db_uuid,
                    st.db_uuid
                )))
                .await;
            let _ = abort_tx.send(true);
            return;
        }
    }

    let anchor_id = st.latest_event_id;
    let db_uuid = st.db_uuid.clone();
    let table_names: Vec<String> = res_list.iter().map(|r| r.name.clone()).collect();

    // Introspect schemas on `cdc_client` before spawning spooler
    let mut init_schemas: Vec<(String, TableSchema)> = Vec::with_capacity(res_list.len());
    for res in &res_list {
        match introspect_table_on_client(
            &mut cdc_client,
            &db,
            &res.name,
            cfg.consistency.as_deref(),
        )
        .await
        {
            Ok(ts) => init_schemas.push((res.name.to_ascii_lowercase(), ts)),
            Err(e) => {
                let _ = tx
                    .send(DbStreamItem::Fatal(anyhow!(
                        "FATAL_POLICY_ERROR: RustSQL 源表 {}.{} 不存在或无法获取表结构: {:#}",
                        db,
                        res.name,
                        e
                    )))
                    .await;
                let _ = abort_tx.send(true);
                return;
            }
        }
    }
    let schema_map: HashMap<String, TableSchema> = init_schemas.iter().cloned().collect();
    if !send_item_cancellable(
        &tx,
        DbStreamItem::SchemaUpdates {
            db: db.clone(),
            updates: init_schemas,
        },
        &mut abort_rx,
    )
    .await
    {
        return;
    }

    // 3. Spawn live background CDC spooler starting immediately at `anchor_id` so high-write DBs
    // (e.g. `shared_call`) continuously advance past RustSQL's CDC pruning window during snapshot!
    let spool_state = Arc::new(Mutex::new(DbSpoolState::new(&res_list)));
    let (live_cursor_tx, mut live_cursor_rx) = watch::channel(anchor_id);
    let (snap_done_tx, mut snap_done_rx) = watch::channel(false);

    let spooler_handle = AbortOnDrop::new({
        let cfg_sp = cfg.clone();
        let db_sp = db.clone();
        let table_names_sp = table_names.clone();
        let spool_state_sp = spool_state.clone();
        let tx_sp = tx.clone();
        let abort_tx_sp = abort_tx.clone();
        let mut abort_rx_sp = abort_rx.clone();
        let mut cur_sp = DbCdcCursor {
            db_uuid: db_uuid.clone(),
            event_id: anchor_id,
            snapshot_done: false,
        };
        tokio::spawn(async move {
            let mut client_opt = Some(cdc_client);
            let mut backoff_ms = 200u64;
            let mut drain_fast = true;
            loop {
                if *abort_rx_sp.borrow() {
                    return None;
                }
                if *snap_done_rx.borrow() {
                    return Some((client_opt, cur_sp));
                }
                if client_opt.is_none() {
                    match RustSqlWireClient::connect(&cfg_sp, Some(&db_sp)).await {
                        Ok(c) => client_opt = Some(c),
                        Err(e) => {
                            warn!("RustSQL 快照期 CDC 重连数据库 '{}' 失败: {}", db_sp, e);
                            tokio::select! {
                                _ = abort_rx_sp.changed() => return None,
                                _ = snap_done_rx.changed() => {
                                    if *snap_done_rx.borrow() {
                                        return Some((client_opt, cur_sp));
                                    }
                                }
                                _ = tokio::time::sleep(Duration::from_millis(backoff_ms)) => {}
                            }
                            backoff_ms = (backoff_ms * 2).min(5_000);
                            continue;
                        }
                    }
                }
                let wait_ms = if drain_fast { 0 } else { 100 };
                let fetch_res = {
                    let c = client_opt.as_mut().unwrap();
                    fetch_cdc_batch_with_progress(
                        c,
                        cur_sp.event_id,
                        &table_names_sp,
                        cfg_sp.cdc_batch_limit,
                        wait_ms,
                    )
                    .await
                };
                let batch = match fetch_res {
                    Ok(b) => {
                        backoff_ms = 200;
                        b
                    }
                    Err(e) => {
                        let msg = format!("{:#}", e);
                        if msg.contains("CDC is disabled") || msg.contains("FATAL_POLICY_ERROR") {
                            let _ = tx_sp
                                .send(DbStreamItem::Fatal(anyhow!("FATAL_POLICY_ERROR: {}", msg)))
                                .await;
                            let _ = abort_tx_sp.send(true);
                            return None;
                        }
                        warn!("RustSQL 快照期 CDC 拉取 '{}' 失败，准备重连: {}", db_sp, msg);
                        client_opt = None;
                        tokio::select! {
                            _ = abort_rx_sp.changed() => return None,
                            _ = snap_done_rx.changed() => {
                                if *snap_done_rx.borrow() {
                                    return Some((client_opt, cur_sp));
                                }
                            }
                            _ = tokio::time::sleep(Duration::from_millis(backoff_ms)) => {}
                        }
                        backoff_ms = (backoff_ms * 2).min(5_000);
                        continue;
                    }
                };

                if let Err(fatal) = validate_batch_continuity(&db_sp, &cur_sp, &batch) {
                    let _ = tx_sp.send(DbStreamItem::Fatal(fatal)).await;
                    let _ = abort_tx_sp.send(true);
                    return None;
                }

                let schema_updates = if batch.events.iter().any(|e| e.op == CdcOp::Ddl) {
                    if let Some(c) = client_opt.as_mut() {
                        refresh_ddl_schemas(
                            c,
                            &db_sp,
                            &batch.events,
                            cfg_sp.consistency.as_deref(),
                        )
                        .await
                    } else {
                        Vec::new()
                    }
                } else {
                    Vec::new()
                };

                let next_event_id = compute_batch_next_event_id(cur_sp.event_id, &batch);
                let stalled =
                    batch.events.is_empty() && batch.has_more && next_event_id == cur_sp.event_id;
                drain_fast = (batch.has_more && !stalled) || !batch.events.is_empty();
                if cur_sp.db_uuid.is_empty() && !batch.db_uuid.is_empty() {
                    cur_sp.db_uuid = batch.db_uuid.clone();
                }

                let mut live_events = Vec::new();
                let mut live_schema_updates = Vec::new();
                {
                    let mut g = spool_state_sp.lock().await;
                    for (tbl_lower, ts) in schema_updates {
                        if !g.pending_tables.contains(&tbl_lower) {
                            live_schema_updates.push((tbl_lower, ts));
                        }
                    }
                    for ev in batch.events {
                        let tbl_lower = ev.table.to_ascii_lowercase();
                        if g.pending_tables.contains(&tbl_lower) {
                            let sp = g
                                .spools
                                .entry(tbl_lower)
                                .or_insert_with(HybridCdcSpool::new);
                            if let Err(e) = sp.push(ev) {
                                let _ = tx_sp
                                    .send(DbStreamItem::Fatal(anyhow!(
                                        "RustSQL 快照期 CDC Spool 落盘失败 ({}): {:#}",
                                        db_sp,
                                        e
                                    )))
                                    .await;
                                let _ = abort_tx_sp.send(true);
                                return None;
                            }
                        } else {
                            live_events.push(ev);
                        }
                    }
                }

                if !live_events.is_empty() || !live_schema_updates.is_empty() {
                    let live_batch = CdcBatch {
                        db_uuid: batch.db_uuid,
                        latest_event_id: batch.latest_event_id,
                        pruned_through_id: batch.pruned_through_id,
                        gap_detected: false,
                        has_more: batch.has_more,
                        events: live_events,
                    };
                    if !send_item_cancellable(
                        &tx_sp,
                        DbStreamItem::CdcDeliver {
                            db: db_sp.clone(),
                            batch: live_batch,
                            schema_updates: live_schema_updates,
                            advance_checkpoint: false,
                        },
                        &mut abort_rx_sp,
                    )
                    .await
                    {
                        return None;
                    }
                }

                cur_sp.event_id = next_event_id;
                let _ = live_cursor_tx.send(cur_sp.event_id);
            }
        })
    });

    // 4. Snapshot every table in this database while `spooler_handle` keeps CDC drained live
    let mut snap_client = match RustSqlWireClient::connect(&cfg, Some(&db)).await {
        Ok(c) => c,
        Err(e) => {
            let _ = abort_tx.send(true);
            let _ = tx.send(DbStreamItem::Fatal(e)).await;
            let _ = spooler_handle.join().await;
            return;
        }
    };

    for res in &res_list {
        if *abort_rx.borrow() {
            let _ = spooler_handle.join().await;
            return;
        }
        let tbl_lower = res.name.to_ascii_lowercase();
        let Some(schema) = schema_map.get(&tbl_lower) else {
            continue;
        };
        // Best-effort total row count for accurate snapshot progress & ETA
        let count_sql = apply_consistency_hint(
            &format!("SELECT COUNT(*) FROM {}", escape_sqlite_ident(&res.name)),
            cfg.consistency.as_deref(),
        );
        let total_rows = snap_client
            .query(&count_sql, &[], cfg.engine_hint)
            .await
            .ok()
            .and_then(|out| {
                out.rows
                    .first()
                    .and_then(|r| r.first())
                    .and_then(SqlValue::as_i64)
            })
            .map(|n| n.max(0) as u64)
            .unwrap_or(0);

        if !send_item_cancellable(
            &tx,
            DbStreamItem::SnapshotTableStart {
                resource: res.clone(),
                total_rows,
            },
            &mut abort_rx,
        )
        .await
        {
            let _ = spooler_handle.join().await;
            return;
        }

        // Match CDC physical column layout (exclude virtual/generated columns)
        let snap_cols: Vec<&rustcdc_schema::ColumnSchema> = schema
            .columns
            .iter()
            .filter(|c| !c.is_generated)
            .collect();
        let col_names: Vec<String> = snap_cols.iter().map(|c| c.name.clone()).collect();
        let mut done_rows = 0u64;

        if !col_names.is_empty() {
            let select_list = col_names
                .iter()
                .map(|c| escape_sqlite_ident(c))
                .collect::<Vec<_>>()
                .join(", ");
            let raw_sql = format!(
                "SELECT {} FROM {}",
                select_list,
                escape_sqlite_ident(&res.name)
            );
            let sql = apply_consistency_hint(&raw_sql, cfg.consistency.as_deref());
            if let Err(e) = snap_client
                .begin_query_stream(&sql, &[], EngineHint::Sqlite)
                .await
            {
                let _ = tx.send(DbStreamItem::Fatal(e)).await;
                let _ = abort_tx.send(true);
                let _ = spooler_handle.join().await;
                return;
            }
            let snap_ts = Utc::now().timestamp_millis();
            loop {
                let chunk_opt = match snap_client.next_query_chunk().await {
                    Ok(c) => c,
                    Err(e) => {
                        let _ = tx.send(DbStreamItem::Fatal(e)).await;
                        let _ = abort_tx.send(true);
                        let _ = spooler_handle.join().await;
                        return;
                    }
                };
                let Some(chunk) = chunk_opt else {
                    break;
                };
                if *abort_rx.borrow() {
                    let _ = spooler_handle.join().await;
                    return;
                }
                for raw_row in chunk {
                    let values = snap_cols
                        .iter()
                        .enumerate()
                        .map(|(idx, cs)| {
                            raw_row
                                .get(idx)
                                .map(|v| sql_value_to_cell(v, Some(cs)))
                                .unwrap_or(CellValue::Null)
                        })
                        .collect();
                    let ev = ChangeEvent {
                        source_db: res.namespace.clone(),
                        source_table: res.name.clone(),
                        op: DmlOp::Insert,
                        row: RowRecord {
                            columns: col_names.clone(),
                            values,
                        },
                        before_row: None,
                        event_ts_ms: snap_ts,
                        read_ts_ms: snap_ts,
                    };
                    if !send_item_cancellable(&tx, DbStreamItem::SnapshotChange(ev), &mut abort_rx)
                        .await
                    {
                        let _ = spooler_handle.join().await;
                        return;
                    }
                    done_rows += 1;
                }
            }
        }

        if !send_item_cancellable(
            &tx,
            DbStreamItem::SnapshotTableDone {
                resource: res.clone(),
                done_rows,
            },
            &mut abort_rx,
        )
        .await
        {
            let _ = spooler_handle.join().await;
            return;
        }

        // Wait until live CDC spooler has caught up past `post_snap_id` so every concurrent write
        // during this table's snapshot is guaranteed to be captured in spool before handoff.
        let post_snap_id = snap_client
            .cdc_status()
            .await
            .map(|s| s.latest_event_id)
            .unwrap_or(anchor_id);
        while *live_cursor_rx.borrow() < post_snap_id {
            if *abort_rx.borrow() {
                let _ = spooler_handle.join().await;
                return;
            }
            tokio::select! {
                res = live_cursor_rx.changed() => {
                    if res.is_err() {
                        break;
                    }
                }
                _ = abort_rx.changed() => {
                    let _ = spooler_handle.join().await;
                    return;
                }
            }
        }

        // Drain spooled CDC events for this table in exact order, then atomically release it to live CDC.
        loop {
            if *abort_rx.borrow() {
                let _ = spooler_handle.join().await;
                return;
            }
            let drain_opt = {
                let mut g = spool_state.lock().await;
                let has_data = g
                    .spools
                    .get(&tbl_lower)
                    .is_some_and(|sp| !sp.is_empty());
                if !has_data {
                    g.spools.remove(&tbl_lower);
                    g.pending_tables.remove(&tbl_lower);
                    None
                } else {
                    match g.spools.get_mut(&tbl_lower).unwrap().take_all() {
                        Ok(d) => Some(d),
                        Err(e) => {
                            let _ = tx.send(DbStreamItem::Fatal(e)).await;
                            let _ = abort_tx.send(true);
                            let _ = spooler_handle.join().await;
                            return;
                        }
                    }
                }
            };
            let Some(mut drain) = drain_opt else {
                break;
            };
            loop {
                // Offload potentially disk-backed spill reads onto the blocking pool so the async
                // executor is never stalled while draining large spooled tables.
                let (returned_drain, chunk_res) =
                    tokio::task::spawn_blocking(move || {
                        let res = drain.next_chunk(1_000);
                        (drain, res)
                    })
                    .await
                    .unwrap_or_else(|je| {
                        (
                            SpoolDrain {
                                in_mem: Vec::new().into_iter(),
                                spill_path: None,
                                reader: None,
                            },
                            Err(anyhow!("RustSQL spool drain task panicked: {}", je)),
                        )
                    });
                drain = returned_drain;
                let chunk = match chunk_res {
                    Ok(Some(c)) => c,
                    Ok(None) => break,
                    Err(e) => {
                        let _ = tx.send(DbStreamItem::Fatal(e)).await;
                        let _ = abort_tx.send(true);
                        let _ = spooler_handle.join().await;
                        return;
                    }
                };
                let schema_updates = if chunk.iter().any(|e| e.op == CdcOp::Ddl) {
                    refresh_ddl_schemas(
                        &mut snap_client,
                        &db,
                        &chunk,
                        cfg.consistency.as_deref(),
                    )
                    .await
                } else {
                    Vec::new()
                };
                if !send_item_cancellable(
                    &tx,
                    DbStreamItem::SpooledCdc {
                        db: db.clone(),
                        events: chunk,
                        schema_updates,
                    },
                    &mut abort_rx,
                )
                .await
                {
                    let _ = spooler_handle.join().await;
                    return;
                }
            }
        }
    }

    // 5. Release snapshot connection & semaphore slot immediately so queued DBs start snapshotting
    drop(snap_client);
    drop(permit);

    // 6. Stop snapshot-phase spooler and hand off seamlessly to steady-state incremental CDC
    let _ = snap_done_tx.send(true);
    let Some((cdc_client_opt, mut final_cur)) = spooler_handle.join().await.ok().flatten() else {
        return;
    };
    final_cur.snapshot_done = true;

    if !send_item_cancellable(
        &tx,
        DbStreamItem::DbSnapshotDone {
            db: db.clone(),
            db_uuid: final_cur.db_uuid.clone(),
            event_id: final_cur.event_id,
        },
        &mut abort_rx,
    )
    .await
    {
        return;
    }

    if use_dedicated_cdc {
        run_single_db_cdc_loop(
            cfg,
            db,
            table_names,
            cdc_client_opt,
            final_cur,
            tx,
            abort_tx,
            abort_rx,
        )
        .await;
    } else {
        drop(cdc_client_opt);
        if let Some(pool_tx) = pool_handoff_tx {
            let _ = pool_tx.send(MultiplexDbState {
                db,
                table_names,
                cursor: final_cur,
            });
        }
    }
}

/// Typed watermark/tie-breaker cursor value so SQLite tuple comparisons (`(wm, pk) > (?, ?)`)
/// preserve exact numeric vs text ordering (`10 > 9`, never lexicographical `'10' < '9'`).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(untagged)]
pub enum WatermarkValue {
    Null,
    Int(i64),
    Float(f64),
    Text(String),
    Blob(Vec<u8>),
}

impl WatermarkValue {
    pub fn from_sql_value(val: &SqlValue) -> Self {
        match val {
            SqlValue::Null => Self::Null,
            SqlValue::Integer(n) => Self::Int(*n),
            SqlValue::Real(f) if f.is_finite() => Self::Float(*f),
            SqlValue::Real(_) => Self::Null,
            SqlValue::Text(s) => Self::Text(s.clone()),
            SqlValue::Blob(b) => Self::Blob(b.clone()),
        }
    }

    pub fn to_sql_value(&self) -> SqlValue {
        match self {
            Self::Null => SqlValue::Null,
            Self::Int(n) => SqlValue::Integer(*n),
            Self::Float(f) => SqlValue::Real(*f),
            Self::Text(s) => SqlValue::Text(s.clone()),
            Self::Blob(b) => SqlValue::Blob(b.clone()),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct WatermarkTableCursor {
    pub wm: WatermarkValue,
    pub ties: Vec<WatermarkValue>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct WatermarkOffset {
    pub mode: String,
    pub per_table: BTreeMap<String, WatermarkTableCursor>,
}

/// Convert a wire `CdcEvent` into zero, one, or two `ChangeEvent`s.
/// When an `UPDATE` modifies a primary-key column, splits into `Delete(before)` + `Insert(after)`
/// so downstream targets never retain orphaned old-PK rows.
pub fn cdc_event_to_change_events(
    resource: &ResourceId,
    ev: &CdcEvent,
    schema: Option<&TableSchema>,
) -> Vec<ChangeEvent> {
    let build_row = |vals: &[SqlValue]| -> RowRecord {
        let mut columns = Vec::with_capacity(vals.len());
        let mut values = Vec::with_capacity(vals.len());
        for (i, v) in vals.iter().enumerate() {
            let cname = ev
                .columns
                .get(i)
                .cloned()
                .or_else(|| schema.and_then(|s| s.columns.get(i).map(|c| c.name.clone())))
                .unwrap_or_else(|| format!("col_{}", i));
            let cschema = schema.and_then(|s| find_col(s, &cname));
            columns.push(cname);
            values.push(sql_value_to_cell(v, cschema));
        }
        RowRecord { columns, values }
    };

    let pks: &[String] = schema.map(|s| s.primary_keys.as_slice()).unwrap_or(&[]);
    let read_ts_ms = Utc::now().timestamp_millis();

    match ev.op {
        CdcOp::Insert => {
            let Some(after_vals) = ev.after.as_deref() else {
                return Vec::new();
            };
            vec![ChangeEvent {
                source_db: resource.namespace.clone(),
                source_table: resource.name.clone(),
                op: DmlOp::Insert,
                row: build_row(after_vals),
                before_row: None,
                event_ts_ms: ev.ts_ms,
                read_ts_ms,
            }]
        }
        CdcOp::Update => {
            let Some(after_vals) = ev.after.as_deref() else {
                return Vec::new();
            };
            let after_row = build_row(after_vals);
            let before_row = ev.before.as_deref().map(build_row);

            let pk_changed = if !pks.is_empty() {
                if let Some(ref b) = before_row {
                    b.primary_key_tuple(pks) != after_row.primary_key_tuple(pks)
                } else {
                    false
                }
            } else {
                false
            };

            if pk_changed {
                let mut out = Vec::with_capacity(2);
                if let Some(b) = before_row {
                    out.push(ChangeEvent {
                        source_db: resource.namespace.clone(),
                        source_table: resource.name.clone(),
                        op: DmlOp::Delete,
                        row: b,
                        before_row: None,
                        event_ts_ms: ev.ts_ms,
                        read_ts_ms,
                    });
                }
                out.push(ChangeEvent {
                    source_db: resource.namespace.clone(),
                    source_table: resource.name.clone(),
                    op: DmlOp::Insert,
                    row: after_row,
                    before_row: None,
                    event_ts_ms: ev.ts_ms,
                    read_ts_ms,
                });
                out
            } else {
                vec![ChangeEvent {
                    source_db: resource.namespace.clone(),
                    source_table: resource.name.clone(),
                    op: DmlOp::Update,
                    row: after_row,
                    before_row,
                    event_ts_ms: ev.ts_ms,
                    read_ts_ms,
                }]
            }
        }
        CdcOp::Delete => {
            let Some(before_vals) = ev.before.as_deref() else {
                return Vec::new();
            };
            vec![ChangeEvent {
                source_db: resource.namespace.clone(),
                source_table: resource.name.clone(),
                op: DmlOp::Delete,
                row: build_row(before_vals),
                before_row: None,
                event_ts_ms: ev.ts_ms,
                read_ts_ms,
            }]
        }
        CdcOp::Ddl => Vec::new(),
    }
}

pub fn parse_native_cdc_offset(val: &serde_json::Value) -> Result<NativeCdcOffset> {
    if let Some(mode) = val.get("mode").and_then(|m| m.as_str()) {
        if mode != "native_cdc" {
            return Err(anyhow!(
                "FATAL_POLICY_ERROR: RustSQL 位点模式不匹配（期望 native_cdc，实际 {}）",
                mode
            ));
        }
    }
    let off: NativeCdcOffset = serde_json::from_value(val.clone()).map_err(|e| {
        anyhow!(
            "FATAL_POLICY_ERROR: 无效的 RustSQL 原生 CDC 位点格式，拒绝静默跳过历史变更: {}",
            e
        )
    })?;
    if off.mode != "native_cdc" {
        return Err(anyhow!(
            "FATAL_POLICY_ERROR: RustSQL 位点模式不匹配（期望 native_cdc，实际 {}）",
            off.mode
        ));
    }
    Ok(off)
}

#[async_trait]
impl StreamingSource for RustSqlConnector {
    async fn run_stream(
        &self,
        resources: &[ResourceId],
        initial_offset: Option<serde_json::Value>,
        on_message: &mut StreamCallback<'_>,
        stop_rx: watch::Receiver<bool>,
    ) -> Result<()> {
        if resources.is_empty() {
            return Err(anyhow!(
                "FATAL_POLICY_ERROR: RustSQL 实时同步至少需要选择一张源表"
            ));
        }

        // Check if existing checkpoint dictates mode explicitly
        let saved_mode = initial_offset
            .as_ref()
            .and_then(|v| v.get("mode"))
            .and_then(|m| m.as_str())
            .map(String::from);

        let use_native = match self.cfg.cdc_mode {
            CdcMode::NativeCdc => true,
            CdcMode::Watermark => false,
            CdcMode::Auto => match saved_mode.as_deref() {
                Some("watermark") => false,
                Some("native_cdc") => true,
                _ => {
                    let first_db = self.resolve_db_name(&resources[0].namespace);
                    let mut probe = self.connect_db(Some(&first_db)).await?;
                    if probe.supports_cdc() {
                        match probe.cdc_status().await {
                            Ok(st) if st.enabled => true,
                            _ => {
                                if self.cfg.watermark_column.is_some() {
                                    warn!(
                                        "RustSQL 数据库 '{}' 未启用原生 CDC，自动回退至 watermark 模式",
                                        first_db
                                    );
                                    false
                                } else {
                                    return Err(anyhow!(
                                        "FATAL_POLICY_ERROR: RustSQL 服务端未开启原生 CDC（请在 rustsql.toml 配置 [cdc] enabled = true），且未配置水位列 rustsql.watermark_column"
                                    ));
                                }
                            }
                        }
                    } else if self.cfg.watermark_column.is_some() {
                        false
                    } else {
                        return Err(anyhow!(
                            "FATAL_POLICY_ERROR: 目标 RustSQL 服务端版本不支持原生 CDC 协议（CAP_CDC），请升级 RustSQL 或配置 rustsql.cdc_mode=watermark + rustsql.watermark_column"
                        ));
                    }
                }
            },
        };

        if use_native {
            self.run_native_cdc_stream(resources, initial_offset, on_message, stop_rx)
                .await
        } else {
            self.run_watermark_stream(resources, initial_offset, on_message, stop_rx)
                .await
        }
    }
}

impl RustSqlConnector {
    async fn run_native_cdc_stream(
        &self,
        resources: &[ResourceId],
        initial_offset: Option<serde_json::Value>,
        on_message: &mut StreamCallback<'_>,
        stop_rx: watch::Receiver<bool>,
    ) -> Result<()> {
        // Group resources by resolved physical database name.
        // If any resource has an empty db and datasource has no default db, probe once to learn server default DB.
        let mut probed_default_db: Option<String> = None;
        for res in resources {
            if self.resolve_db_name(&res.namespace).is_empty() {
                let c = self.connect_db(None).await?;
                probed_default_db = Some(c.current_db().to_string());
                break;
            }
        }
        let resolve_effective_db = |ns: &str| -> String {
            let db = self.resolve_db_name(ns);
            if db.is_empty() {
                probed_default_db
                    .clone()
                    .unwrap_or_else(|| "default".to_string())
            } else {
                db
            }
        };

        let mut db_resources: BTreeMap<String, Vec<ResourceId>> = BTreeMap::new();
        let mut res_lookup: HashMap<(String, String), ResourceId> = HashMap::new();
        for res in resources {
            let db = resolve_effective_db(&res.namespace);
            db_resources.entry(db.clone()).or_default().push(res.clone());
            res_lookup.insert((db, res.name.to_ascii_lowercase()), res.clone());
        }

        let mut schemas: HashMap<(String, String), TableSchema> = HashMap::new();
        let mut cursors: BTreeMap<String, DbCdcCursor> = BTreeMap::new();

        let saved_offset = match initial_offset {
            Some(ref v) if !v.is_null() => Some(parse_native_cdc_offset(v)?),
            _ => None,
        };
        let saved_has_incomplete_snapshot = saved_offset
            .as_ref()
            .is_some_and(|s| s.per_db.values().any(|c| !c.snapshot_done));

        let mut snapshot_dbs: Vec<(String, Vec<ResourceId>, Option<DbCdcCursor>)> = Vec::new();
        let mut incremental_dbs: Vec<(String, Vec<ResourceId>, Option<DbCdcCursor>)> = Vec::new();

        for (db, res_list) in &db_resources {
            let prev = saved_offset
                .as_ref()
                .and_then(|s| s.per_db.get(db))
                .cloned();
            let needs_snapshot = match (&saved_offset, &prev) {
                (None, _) => self.cfg.initial_snapshot,
                (Some(_), Some(p)) => self.cfg.initial_snapshot && !p.snapshot_done,
                (Some(_), None) => self.cfg.initial_snapshot && saved_has_incomplete_snapshot,
            };
            if needs_snapshot {
                cursors.insert(
                    db.clone(),
                    DbCdcCursor {
                        db_uuid: prev
                            .as_ref()
                            .map(|p| p.db_uuid.clone())
                            .unwrap_or_default(),
                        event_id: 0,
                        snapshot_done: false,
                    },
                );
                snapshot_dbs.push((db.clone(), res_list.clone(), prev));
            } else {
                incremental_dbs.push((db.clone(), res_list.clone(), prev));
            }
        }

        let use_dedicated_cdc = db_resources.len() <= MAX_DEDICATED_CDC_CONNS;
        let mut initial_inc_clients: BTreeMap<String, RustSqlWireClient> = BTreeMap::new();
        let mut shared_probe_client: Option<RustSqlWireClient> = None;

        for (db, res_list, prev) in &incremental_dbs {
            let mut client = if use_dedicated_cdc {
                self.connect_db(Some(db)).await?
            } else {
                let mut c = match shared_probe_client.take() {
                    Some(existing) => existing,
                    None => self.connect_db(Some(db)).await?,
                };
                c.use_database(db).await?;
                c
            };
            if !client.supports_cdc() {
                return Err(anyhow!(
                    "FATAL_POLICY_ERROR: RustSQL 节点不支持原生 CDC 协议 (CAP_CDC)，请升级 RustSQL"
                ));
            }
            let st = client.cdc_status().await?;
            if !st.enabled {
                return Err(anyhow!(
                    "FATAL_POLICY_ERROR: RustSQL 数据库 '{}' 未启用原生 CDC，请在 rustsql.toml 配置 [cdc] enabled = true",
                    db
                ));
            }
            let cur = if let Some(prev_cur) = prev {
                if !prev_cur.db_uuid.is_empty()
                    && !st.db_uuid.is_empty()
                    && prev_cur.db_uuid != st.db_uuid
                {
                    return Err(anyhow!(
                        "FATAL_POLICY_ERROR: RustSQL 数据库 '{}' 实例 UUID 已变更 (saved={}, current={})，疑似重建库，请重置位点重新同步",
                        db,
                        prev_cur.db_uuid,
                        st.db_uuid
                    ));
                }
                DbCdcCursor {
                    db_uuid: if prev_cur.db_uuid.is_empty() {
                        st.db_uuid.clone()
                    } else {
                        prev_cur.db_uuid.clone()
                    },
                    event_id: prev_cur.event_id,
                    snapshot_done: true,
                }
            } else {
                DbCdcCursor {
                    db_uuid: st.db_uuid.clone(),
                    event_id: st.latest_event_id,
                    snapshot_done: true,
                }
            };
            cursors.insert(db.clone(), cur);

            for res in res_list {
                let ts = introspect_table_on_client(
                    &mut client,
                    db,
                    &res.name,
                    self.cfg.consistency.as_deref(),
                )
                .await
                .map_err(|e| {
                    anyhow!(
                        "FATAL_POLICY_ERROR: RustSQL 源表 {}.{} 不存在或无法获取表结构: {:#}",
                        db,
                        res.name,
                        e
                    )
                })?;
                schemas.insert((db.clone(), res.name.to_ascii_lowercase()), ts);
            }

            if use_dedicated_cdc {
                initial_inc_clients.insert(db.clone(), client);
            } else {
                shared_probe_client = Some(client);
            }
        }
        drop(shared_probe_client);

        // Emit initial offset immediately when starting fresh without snapshot (IncrementalOnly)
        if saved_offset.is_none() && snapshot_dbs.is_empty() {
            let init_off = serde_json::to_value(NativeCdcOffset {
                mode: "native_cdc".to_string(),
                per_db: cursors.clone(),
            })?;
            on_message(StreamMessage::Offset(init_off)).await?;
        }

        if !snapshot_dbs.is_empty() {
            let snap_tbl_cnt: usize = snapshot_dbs.iter().map(|(_, r, _)| r.len()).sum();
            info!(
                "RustSQL native CDC starting concurrent per-DB snapshot ({} DB(s), {} table(s), concurrency={}) with live CDC spooling",
                snapshot_dbs.len(),
                snap_tbl_cnt,
                MAX_CONCURRENT_SNAPSHOT_DBS.min(snapshot_dbs.len())
            );
        }

        let (tx, mut rx) = mpsc::channel::<DbStreamItem>(STREAM_CHANNEL_CAPACITY);
        let (abort_tx, abort_rx) = watch::channel(*stop_rx.borrow());
        let mut workers: JoinSet<()> = JoinSet::new();

        // Bridge external stop signal into worker abort watch
        {
            let mut ext_stop = stop_rx.clone();
            let ab_tx = abort_tx.clone();
            workers.spawn(async move {
                loop {
                    if *ext_stop.borrow() {
                        let _ = ab_tx.send(true);
                        break;
                    }
                    if ext_stop.changed().await.is_err() {
                        let _ = ab_tx.send(true);
                        break;
                    }
                }
            });
        }

        let mut pool_txs: Vec<mpsc::UnboundedSender<MultiplexDbState>> = Vec::new();
        if !use_dedicated_cdc {
            let pool_size = MAX_DEDICATED_CDC_CONNS.min(db_resources.len().max(1));
            let mut shard_init: Vec<Vec<MultiplexDbState>> =
                (0..pool_size).map(|_| Vec::new()).collect();
            let db_index: HashMap<String, usize> = db_resources
                .keys()
                .enumerate()
                .map(|(idx, name)| (name.clone(), idx))
                .collect();
            for (db, res_list, _) in &incremental_dbs {
                if let Some(cur) = cursors.get(db).cloned() {
                    let shard = db_index.get(db).copied().unwrap_or(0) % pool_size;
                    shard_init[shard].push(MultiplexDbState {
                        db: db.clone(),
                        table_names: res_list.iter().map(|r| r.name.clone()).collect(),
                        cursor: cur,
                    });
                }
            }
            for init_list in shard_init {
                let (ptx, prx) = mpsc::unbounded_channel();
                pool_txs.push(ptx);
                workers.spawn(run_multiplexed_cdc_worker(
                    self.cfg.clone(),
                    init_list,
                    prx,
                    tx.clone(),
                    abort_tx.clone(),
                    abort_rx.clone(),
                ));
            }
        } else {
            for (db, res_list, _) in &incremental_dbs {
                if let Some(cur) = cursors.get(db).cloned() {
                    let table_names = res_list.iter().map(|r| r.name.clone()).collect();
                    let client_opt = initial_inc_clients.remove(db);
                    workers.spawn(run_single_db_cdc_loop(
                        self.cfg.clone(),
                        db.clone(),
                        table_names,
                        client_opt,
                        cur,
                        tx.clone(),
                        abort_tx.clone(),
                        abort_rx.clone(),
                    ));
                }
            }
        }

        let remaining_snapshot_dbs_total = snapshot_dbs.len();
        let mut remaining_snapshot_dbs = remaining_snapshot_dbs_total;
        if !snapshot_dbs.is_empty() {
            let snapshot_sem = Arc::new(Semaphore::new(
                MAX_CONCURRENT_SNAPSHOT_DBS.min(snapshot_dbs.len().max(1)),
            ));
            let db_index: HashMap<String, usize> = db_resources
                .keys()
                .enumerate()
                .map(|(idx, name)| (name.clone(), idx))
                .collect();
            for (db, res_list, prev_cur) in snapshot_dbs {
                let handoff_tx = if !use_dedicated_cdc && !pool_txs.is_empty() {
                    let shard = db_index.get(&db).copied().unwrap_or(0) % pool_txs.len();
                    Some(pool_txs[shard].clone())
                } else {
                    None
                };
                workers.spawn(run_db_snapshot_then_cdc(
                    self.cfg.clone(),
                    db,
                    res_list,
                    prev_cur,
                    snapshot_sem.clone(),
                    use_dedicated_cdc,
                    handoff_tx,
                    tx.clone(),
                    abort_tx.clone(),
                    abort_rx.clone(),
                ));
            }
        }
        drop(tx);
        drop(pool_txs);

        let mut hb_ticker = tokio::time::interval(Duration::from_secs(5));
        hb_ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        hb_ticker.tick().await;
        let mut stop_wait = stop_rx.clone();
        let mut stream_err: Option<anyhow::Error> = None;

        'consume: loop {
            if *stop_rx.borrow() {
                break;
            }
            let item = tokio::select! {
                biased;
                _ = stop_wait.changed() => {
                    if *stop_wait.borrow() {
                        break;
                    }
                    continue;
                }
                maybe = rx.recv() => match maybe {
                    Some(it) => it,
                    None => break,
                },
                _ = hb_ticker.tick() => {
                    if let Err(e) = on_message(StreamMessage::Heartbeat {
                        ts_ms: Utc::now().timestamp_millis(),
                    })
                    .await
                    {
                        stream_err = Some(e);
                        break;
                    }
                    continue;
                }
            };

            match item {
                DbStreamItem::SchemaUpdates { db, updates } => {
                    for (tbl_lower, ts) in updates {
                        schemas.insert((db.clone(), tbl_lower), ts);
                    }
                }
                DbStreamItem::SnapshotTableStart {
                    resource,
                    total_rows,
                } => {
                    if let Err(e) = on_message(StreamMessage::SnapshotTableStart {
                        resource,
                        total_rows,
                    })
                    .await
                    {
                        stream_err = Some(e);
                        break;
                    }
                }
                DbStreamItem::SnapshotChange(ev) => {
                    if let Err(e) = on_message(StreamMessage::Change(ev)).await {
                        stream_err = Some(e);
                        break;
                    }
                }
                DbStreamItem::SnapshotTableDone {
                    resource,
                    done_rows,
                } => {
                    if let Err(e) = on_message(StreamMessage::SnapshotTableDone {
                        resource,
                        done_rows,
                    })
                    .await
                    {
                        stream_err = Some(e);
                        break;
                    }
                }
                DbStreamItem::SpooledCdc {
                    db,
                    events,
                    schema_updates,
                } => {
                    for (tbl_lower, ts) in schema_updates {
                        schemas.insert((db.clone(), tbl_lower), ts);
                    }
                    for ev in &events {
                        if *stop_rx.borrow() {
                            break 'consume;
                        }
                        let key = (db.clone(), ev.table.to_ascii_lowercase());
                        if ev.op == CdcOp::Ddl {
                            info!(
                                "RustSQL CDC observed spooled DDL on {}.{}: {:?}",
                                db, ev.table, ev.ddl_sql
                            );
                            if let (Some(target_res), Some(ddl_sql)) =
                                (res_lookup.get(&key), ev.ddl_sql.as_deref())
                            {
                                let trimmed_ddl = ddl_sql.trim();
                                if !trimmed_ddl.is_empty() {
                                    if let Err(e) = on_message(StreamMessage::Ddl {
                                        resource: target_res.clone(),
                                        sql: trimmed_ddl.to_string(),
                                        event_ts_ms: ev.ts_ms,
                                    })
                                    .await
                                    {
                                        stream_err = Some(e);
                                        break 'consume;
                                    }
                                }
                            }
                            continue;
                        }
                        let Some(target_res) = res_lookup.get(&key) else {
                            continue;
                        };
                        let ts = schemas.get(&key);
                        for ce in cdc_event_to_change_events(target_res, ev, ts) {
                            if let Err(e) = on_message(StreamMessage::Change(ce)).await {
                                stream_err = Some(e);
                                break 'consume;
                            }
                        }
                    }
                }
                DbStreamItem::DbSnapshotDone {
                    db,
                    db_uuid,
                    event_id,
                } => {
                    cursors.insert(
                        db.clone(),
                        DbCdcCursor {
                            db_uuid,
                            event_id,
                            snapshot_done: true,
                        },
                    );
                    let off_val = serde_json::to_value(NativeCdcOffset {
                        mode: "native_cdc".to_string(),
                        per_db: cursors.clone(),
                    })?;
                    if let Err(e) = on_message(StreamMessage::Offset(off_val)).await {
                        stream_err = Some(e);
                        break;
                    }
                    remaining_snapshot_dbs = remaining_snapshot_dbs.saturating_sub(1);
                    if remaining_snapshot_dbs == 0 && remaining_snapshot_dbs_total > 0 {
                        info!("RustSQL native CDC all initial DB snapshots completed; fully incremental");
                        if let Err(e) = on_message(StreamMessage::SnapshotAllDone).await {
                            stream_err = Some(e);
                            break;
                        }
                    }
                }
                DbStreamItem::CdcDeliver {
                    db,
                    batch,
                    schema_updates,
                    advance_checkpoint,
                } => {
                    for (tbl_lower, ts) in schema_updates {
                        schemas.insert((db.clone(), tbl_lower), ts);
                    }
                    let old_event_id = cursors.get(&db).map(|c| c.event_id).unwrap_or(0);
                    let mut new_event_id = old_event_id;
                    let mut stopped_mid_batch = false;

                    for ev in &batch.events {
                        if *stop_rx.borrow() {
                            stopped_mid_batch = true;
                            break;
                        }
                        let key = (db.clone(), ev.table.to_ascii_lowercase());
                        if ev.op == CdcOp::Ddl {
                            info!(
                                "RustSQL CDC observed DDL on {}.{}: {:?}",
                                db, ev.table, ev.ddl_sql
                            );
                            if let (Some(target_res), Some(ddl_sql)) =
                                (res_lookup.get(&key), ev.ddl_sql.as_deref())
                            {
                                let trimmed_ddl = ddl_sql.trim();
                                if !trimmed_ddl.is_empty() {
                                    if let Err(e) = on_message(StreamMessage::Ddl {
                                        resource: target_res.clone(),
                                        sql: trimmed_ddl.to_string(),
                                        event_ts_ms: ev.ts_ms,
                                    })
                                    .await
                                    {
                                        stream_err = Some(e);
                                        break 'consume;
                                    }
                                }
                            }
                            new_event_id = new_event_id.max(ev.event_id);
                            continue;
                        }
                        let Some(target_res) = res_lookup.get(&key) else {
                            new_event_id = new_event_id.max(ev.event_id);
                            continue;
                        };
                        let ts = schemas.get(&key);
                        for ce in cdc_event_to_change_events(target_res, ev, ts) {
                            if let Err(e) = on_message(StreamMessage::Change(ce)).await {
                                stream_err = Some(e);
                                break 'consume;
                            }
                        }
                        new_event_id = new_event_id.max(ev.event_id);
                    }

                    // Advance cursor past unselected-table writes ONLY when the full batch finished
                    // without a mid-batch stop interrupt (otherwise remaining events would be skipped!).
                    if !stopped_mid_batch && !batch.has_more && batch.latest_event_id > new_event_id
                    {
                        new_event_id = batch.latest_event_id;
                    }

                    if advance_checkpoint {
                        let advanced = new_event_id > old_event_id;
                        if let Some(entry) = cursors.get_mut(&db) {
                            if entry.db_uuid.is_empty() && !batch.db_uuid.is_empty() {
                                entry.db_uuid = batch.db_uuid.clone();
                            }
                            entry.event_id = new_event_id;
                        }
                        if advanced {
                            let off_val = serde_json::to_value(NativeCdcOffset {
                                mode: "native_cdc".to_string(),
                                per_db: cursors.clone(),
                            })?;
                            if let Err(e) = on_message(StreamMessage::Offset(off_val)).await {
                                stream_err = Some(e);
                                break;
                            }
                        }
                    }

                    if stopped_mid_batch {
                        break;
                    }
                }
                DbStreamItem::Fatal(err) => {
                    stream_err = Some(err);
                    break;
                }
            }
        }

        let _ = abort_tx.send(true);
        workers.abort_all();
        while workers.join_next().await.is_some() {}

        if let Some(err) = stream_err {
            return Err(err);
        }
        Ok(())
    }

    /// Fallback incremental watermark polling mode (when server CDC is disabled or explicitly chosen).
    async fn run_watermark_stream(
        &self,
        resources: &[ResourceId],
        initial_offset: Option<serde_json::Value>,
        on_message: &mut StreamCallback<'_>,
        stop_rx: watch::Receiver<bool>,
    ) -> Result<()> {
        if self.cfg.lookback_secs > 0 {
            return Err(anyhow!(
                "FATAL_POLICY_ERROR: RustSQL watermark 模式使用严格单调 (watermark, pk) 游标分页，暂不支持 rustsql.lookback_secs > 0（当前={}）；请将其设为 0 或启用 native_cdc 模式",
                self.cfg.lookback_secs
            ));
        }
        let wm_col = self
            .cfg
            .watermark_column
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                anyhow!(
                    "FATAL_POLICY_ERROR: RustSQL watermark 模式必须配置水位列 (rustsql.watermark_column)"
                )
            })?
            .to_string();

        let mut cursors: BTreeMap<String, WatermarkTableCursor> = match initial_offset {
            Some(ref v) if !v.is_null() => {
                if let Some(mode) = v.get("mode").and_then(|m| m.as_str()) {
                    if mode != "watermark" {
                        return Err(anyhow!(
                            "FATAL_POLICY_ERROR: RustSQL 位点模式不匹配（期望 watermark，实际 {}）",
                            mode
                        ));
                    }
                }
                let off: WatermarkOffset = serde_json::from_value(v.clone()).map_err(|e| {
                    anyhow!(
                        "FATAL_POLICY_ERROR: 无效的 RustSQL watermark 位点格式: {}",
                        e
                    )
                })?;
                if off.mode != "watermark" {
                    return Err(anyhow!(
                        "FATAL_POLICY_ERROR: RustSQL 位点模式不匹配（期望 watermark，实际 {}）",
                        off.mode
                    ));
                }
                off.per_table
            }
            _ => BTreeMap::new(),
        };

        let page_limit = self.cfg.cdc_batch_limit.clamp(100, 5_000) as usize;
        let poll_interval = Duration::from_millis(self.cfg.poll_interval_ms);
        let mut last_hb = Instant::now();
        let mut clients: BTreeMap<String, RustSqlWireClient> = BTreeMap::new();
        let mut schema_cache: HashMap<String, TableSchema> = HashMap::new();
        let mut backoff_ms = 200u64;

        let mut probed_default_db: Option<String> = None;
        for res in resources {
            if self.resolve_db_name(&res.namespace).is_empty() {
                let c = self.connect_db(None).await?;
                let actual_db = c.current_db().to_string();
                probed_default_db = Some(actual_db.clone());
                clients.insert(actual_db, c);
                break;
            }
        }

        loop {
            if *stop_rx.borrow() {
                break;
            }
            let mut progressed = false;
            let mut had_transient_err = false;

            for res in resources {
                if *stop_rx.borrow() {
                    break;
                }
                let db = {
                    let d = self.resolve_db_name(&res.namespace);
                    if d.is_empty() {
                        probed_default_db
                            .clone()
                            .unwrap_or_else(|| "default".to_string())
                    } else {
                        d
                    }
                };
                let tbl_key = format!("{}.{}", db, res.name);
                if !clients.contains_key(&db) {
                    match self.connect_db(Some(&db)).await {
                        Ok(c) => {
                            clients.insert(db.clone(), c);
                        }
                        Err(e) => {
                            warn!("RustSQL watermark 重连数据库 '{}' 失败: {}", db, e);
                            had_transient_err = true;
                            continue;
                        }
                    }
                }
                let client = clients.get_mut(&db).unwrap();
                let schema = if let Some(cached) = schema_cache.get(&tbl_key) {
                    cached.clone()
                } else {
                    match introspect_table_on_client(
                        client,
                        &db,
                        &res.name,
                        self.cfg.consistency.as_deref(),
                    )
                    .await
                    {
                        Ok(s) => {
                            schema_cache.insert(tbl_key.clone(), s.clone());
                            s
                        }
                        Err(e) => {
                            let msg = format!("{:#}", e);
                            if msg.contains("不存在") {
                                return Err(anyhow!("FATAL_POLICY_ERROR: {}", msg));
                            }
                            warn!(
                                "RustSQL watermark 查询表结构 {}.{} 失败，准备重连: {}",
                                db, res.name, msg
                            );
                            clients.remove(&db);
                            had_transient_err = true;
                            continue;
                        }
                    }
                };
                if find_col(&schema, &wm_col).is_none() {
                    return Err(anyhow!(
                        "FATAL_POLICY_ERROR: RustSQL 表 {}.{} 不存在水位列 '{}'",
                        db,
                        res.name,
                        wm_col
                    ));
                }
                let tie_cols: Vec<String> = if !schema.primary_keys.is_empty() {
                    schema.primary_keys.clone()
                } else if !self.cfg.tie_breaker_columns.is_empty() {
                    for tc in &self.cfg.tie_breaker_columns {
                        if find_col(&schema, tc).is_none() {
                            return Err(anyhow!(
                                "FATAL_POLICY_ERROR: RustSQL 表 {}.{} 不存在 tie_breaker_columns 指定的列 '{}'",
                                db,
                                res.name,
                                tc
                            ));
                        }
                    }
                    self.cfg.tie_breaker_columns.clone()
                } else if let Some(uk) = schema.unique_keys.first() {
                    uk.clone()
                } else {
                    return Err(anyhow!(
                        "FATAL_POLICY_ERROR: RustSQL 表 {}.{} 无主键或唯一键，无法安全执行 watermark 游标分页",
                        db,
                        res.name
                    ));
                };

                let col_names: Vec<String> =
                    schema.columns.iter().map(|c| c.name.clone()).collect();
                let data_select = col_names
                    .iter()
                    .map(|c| escape_sqlite_ident(c))
                    .collect::<Vec<_>>()
                    .join(", ");
                let wm_id = escape_sqlite_ident(&wm_col);
                let tie_select = tie_cols
                    .iter()
                    .enumerate()
                    .map(|(i, c)| format!("{} AS __rustcdc_tie_{}__", escape_sqlite_ident(c), i))
                    .collect::<Vec<_>>()
                    .join(", ");
                let order_clause = std::iter::once(format!("{} ASC", wm_id))
                    .chain(tie_cols.iter().map(|c| format!("{} ASC", escape_sqlite_ident(c))))
                    .collect::<Vec<_>>()
                    .join(", ");
                let tbl_id = escape_sqlite_ident(&res.name);

                loop {
                    if *stop_rx.borrow() {
                        break;
                    }
                    let (raw_sql, params) = if let Some(cur) = cursors.get(&tbl_key) {
                        if cur.ties.len() != tie_cols.len() {
                            return Err(anyhow!(
                                "FATAL_POLICY_ERROR: RustSQL 表 {}.{} 保存的 watermark 游标 tie_breaker 数量 ({}) 与当前表键列数量 ({}) 不一致，请重置位点",
                                db,
                                res.name,
                                cur.ties.len(),
                                tie_cols.len()
                            ));
                        }
                        let tuple_lhs = std::iter::once(wm_id.clone())
                            .chain(tie_cols.iter().map(|c| escape_sqlite_ident(c)))
                            .collect::<Vec<_>>()
                            .join(", ");
                        let tuple_phs = std::iter::repeat_n("?", 1 + tie_cols.len())
                            .collect::<Vec<_>>()
                            .join(", ");
                        let mut p = Vec::with_capacity(1 + tie_cols.len());
                        p.push(cur.wm.to_sql_value());
                        for t in &cur.ties {
                            p.push(t.to_sql_value());
                        }
                        (
                            format!(
                                "SELECT {}, {} AS __rustcdc_wm__, {} FROM {} WHERE {} IS NOT NULL AND ({}) > ({}) ORDER BY {} LIMIT {}",
                                data_select, wm_id, tie_select, tbl_id, wm_id, tuple_lhs, tuple_phs, order_clause, page_limit
                            ),
                            p,
                        )
                    } else {
                        (
                            format!(
                                "SELECT {}, {} AS __rustcdc_wm__, {} FROM {} WHERE {} IS NOT NULL ORDER BY {} LIMIT {}",
                                data_select, wm_id, tie_select, tbl_id, wm_id, order_clause, page_limit
                            ),
                            Vec::new(),
                        )
                    };

                    let sql = apply_consistency_hint(&raw_sql, self.cfg.consistency.as_deref());
                    let out = match client.query(&sql, &params, EngineHint::Sqlite).await {
                        Ok(o) => {
                            backoff_ms = 200;
                            o
                        }
                        Err(e) => {
                            warn!("RustSQL watermark 拉取 {}.{} 失败，准备重连: {:#}", db, res.name, e);
                            clients.remove(&db);
                            schema_cache.remove(&tbl_key);
                            had_transient_err = true;
                            break;
                        }
                    };
                    if out.rows.is_empty() {
                        break;
                    }
                    let row_count = out.rows.len();
                    let ev_ts = Utc::now().timestamp_millis();
                    let data_len = col_names.len();
                    let mut stopped_mid_page = false;

                    for raw_row in out.rows {
                        if *stop_rx.borrow() {
                            stopped_mid_page = true;
                            break;
                        }
                        let values = schema
                            .columns
                            .iter()
                            .enumerate()
                            .map(|(i, cs)| {
                                raw_row
                                    .get(i)
                                    .map(|v| sql_value_to_cell(v, Some(cs)))
                                    .unwrap_or(CellValue::Null)
                            })
                            .collect();
                        let wm_val = raw_row
                            .get(data_len)
                            .map(WatermarkValue::from_sql_value)
                            .unwrap_or(WatermarkValue::Null);
                        let ties: Vec<WatermarkValue> = (0..tie_cols.len())
                            .map(|i| {
                                raw_row
                                    .get(data_len + 1 + i)
                                    .map(WatermarkValue::from_sql_value)
                                    .unwrap_or(WatermarkValue::Null)
                            })
                            .collect();
                        on_message(StreamMessage::Change(ChangeEvent {
                            source_db: res.namespace.clone(),
                            source_table: res.name.clone(),
                            op: DmlOp::Insert,
                            row: RowRecord {
                                columns: col_names.clone(),
                                values,
                            },
                            before_row: None,
                            event_ts_ms: ev_ts,
                            read_ts_ms: ev_ts,
                        }))
                        .await?;
                        cursors.insert(
                            tbl_key.clone(),
                            WatermarkTableCursor { wm: wm_val, ties },
                        );
                        progressed = true;
                    }

                    let off_val = serde_json::to_value(WatermarkOffset {
                        mode: "watermark".to_string(),
                        per_table: cursors.clone(),
                    })?;
                    on_message(StreamMessage::Offset(off_val)).await?;

                    if stopped_mid_page || row_count < page_limit {
                        break;
                    }
                }
            }

            if last_hb.elapsed() >= Duration::from_secs(5) {
                last_hb = Instant::now();
                on_message(StreamMessage::Heartbeat {
                    ts_ms: Utc::now().timestamp_millis(),
                })
                .await?;
            }

            if had_transient_err {
                let mut stop_wait = stop_rx.clone();
                tokio::select! {
                    _ = stop_wait.changed() => break,
                    _ = tokio::time::sleep(Duration::from_millis(backoff_ms)) => {}
                }
                backoff_ms = (backoff_ms * 2).min(5_000);
            } else if !progressed {
                let mut stop_wait = stop_rx.clone();
                tokio::select! {
                    _ = stop_wait.changed() => break,
                    _ = tokio::time::sleep(poll_interval) => {}
                }
            }
        }
        Ok(())
    }
}
