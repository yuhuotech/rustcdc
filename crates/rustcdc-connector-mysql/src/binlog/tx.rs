use super::gtid::merge_single_gtid;
use super::BinlogMessage;
use anyhow::{anyhow, Context, Result};
use rustcdc_protocol::{BinlogPosition, CellValue, ChangeEvent, RowRecord};
use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io::{BufRead, BufReader, BufWriter, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use tracing::{info, warn};

static SPILL_FILE_SEQ: AtomicU64 = AtomicU64::new(1);

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct XaXidKey {
    pub(super) format_id: i32,
    pub(super) gtrid: Vec<u8>,
    pub(super) bqual: Vec<u8>,
}

/// Strips leading whitespace, `-- ...`, `# ...`, and regular `/* ... */` comments
/// (preserving MySQL conditional comments `/*!...*/` for caller inspection).
pub(crate) fn strip_leading_sql_comments(mut s: &str) -> &str {
    loop {
        s = s.trim_start();
        if s.starts_with("/*") && !s.starts_with("/*!") {
            if let Some(end) = s[2..].find("*/") {
                s = &s[2 + end + 2..];
                continue;
            }
            break;
        }
        if s.starts_with("--") {
            if let Some(nl) = s.find('\n') {
                s = &s[nl + 1..];
                continue;
            }
            return "";
        }
        if s.starts_with('#') {
            if let Some(nl) = s.find('\n') {
                s = &s[nl + 1..];
                continue;
            }
            return "";
        }
        break;
    }
    s.trim()
}

/// Detects temporary-table DDL statements emitted into MySQL binlog (including MySQL's automatic
/// `DROP /*!40005 TEMPORARY */ TABLE IF EXISTS ...`) so they are ignored without clearing `table_maps`.
pub(crate) fn is_temporary_table_ddl(sql: &str) -> bool {
    let cleaned = strip_leading_sql_comments(sql);
    let mut normalized = String::with_capacity(cleaned.len());
    let bytes = cleaned.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'*' {
            if i + 2 < bytes.len() && bytes[i + 2] == b'!' {
                // Expand conditional comment body `/*!40005 TEMPORARY */` -> ` TEMPORARY `
                i += 3;
                while i < bytes.len() && bytes[i].is_ascii_digit() {
                    i += 1;
                }
                if let Some(end_rel) = cleaned[i..].find("*/") {
                    normalized.push(' ');
                    normalized.push_str(&cleaned[i..i + end_rel]);
                    normalized.push(' ');
                    i += end_rel + 2;
                    continue;
                }
            } else if let Some(end_rel) = cleaned[i + 2..].find("*/") {
                normalized.push(' ');
                i += 2 + end_rel + 2;
                continue;
            }
        }
        let ch = cleaned[i..].chars().next().unwrap();
        normalized.push(ch);
        i += ch.len_utf8();
    }
    let words: Vec<String> = normalized
        .split_whitespace()
        .take(4)
        .map(|w| w.to_ascii_uppercase())
        .collect();
    matches!(
        words.as_slice(),
        [a, b, c, ..]
            if matches!(a.as_str(), "CREATE" | "DROP" | "ALTER" | "TRUNCATE")
                && b == "TEMPORARY"
                && c == "TABLE"
    )
}

/// Reads the next whitespace-delimited SQL keyword token and remaining slice (whitespace-trimmed).
fn next_sql_word(s: &str) -> Option<(&str, &str)> {
    let trimmed = s.trim_start();
    if trimmed.is_empty() {
        return None;
    }
    let end = trimmed
        .find(|c: char| c.is_whitespace() || c == ';')
        .unwrap_or(trimmed.len());
    if end == 0 {
        return None;
    }
    Some((&trimmed[..end], trimmed[end..].trim_start()))
}

fn estimate_row_bytes(row: &RowRecord) -> usize {
    row.values
        .iter()
        .map(|v| match v {
            CellValue::String(s) | CellValue::Decimal(s) => s.len() + 16,
            CellValue::Bytes(b) => b.len() + 16,
            CellValue::Json(j) => j.to_string().len() + 16,
            CellValue::Array(a) => a.len() * 24 + 24,
            CellValue::Map(m) => m.len() * 32 + 24,
            _ => 16,
        })
        .sum::<usize>()
        .saturating_add(row.columns.len() * 16)
}

fn estimate_change_event_bytes(ev: &ChangeEvent) -> usize {
    128usize
        .saturating_add(ev.source_db.len())
        .saturating_add(ev.source_table.len())
        .saturating_add(estimate_row_bytes(&ev.row))
        .saturating_add(ev.before_row.as_ref().map(estimate_row_bytes).unwrap_or(0))
}

/// Default total ceiling (2 GiB) for buffered uncommitted transaction + prepared XA events
/// (in-memory + temporary spill files).
pub const MAX_TX_BUFFER_BYTES: usize = 2 * 1024 * 1024 * 1024;
/// Default in-memory threshold (64 MiB) above which an active transaction automatically spills to
/// a temporary NDJSON file on disk so Worker RSS stays bounded.
pub const DEFAULT_TX_SPILL_THRESHOLD_BYTES: usize = 64 * 1024 * 1024;
/// Deterministic per-chunk limits used when replaying a spilled committed transaction downstream.
pub const TX_SPILL_CHUNK_MAX_ROWS: usize = 10_000;
pub const TX_SPILL_CHUNK_MAX_BYTES: usize = 16 * 1024 * 1024;

/// Removes leftover `tx_spill_*.ndjson` files from an earlier hard crash (`SIGKILL`) in a
/// task-scoped spill directory.
pub fn cleanup_stale_tx_spill_files(dir: &Path) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let name = entry.file_name();
        let name_str = name.to_string_lossy();
        if name_str.starts_with("tx_spill_") && name_str.ends_with(".ndjson") {
            let _ = std::fs::remove_file(entry.path());
        }
    }
}

#[derive(Debug)]
struct SpillPathGuard(PathBuf);

impl Drop for SpillPathGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

#[derive(Debug)]
pub(crate) struct TxSpillFile {
    _guard: SpillPathGuard,
    path: PathBuf,
    file: File,
    file_bytes: u64,
    event_count: usize,
    estimated_bytes: usize,
}

impl TxSpillFile {
    fn create(dir: &Path) -> Result<Self> {
        std::fs::create_dir_all(dir)
            .with_context(|| format!("failed to create tx spill directory {}", dir.display()))?;
        let pid = std::process::id();
        let seq = SPILL_FILE_SEQ.fetch_add(1, Ordering::Relaxed);
        let path = dir.join(format!("tx_spill_{}_{}.ndjson", pid, seq));
        let file = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&path)
            .with_context(|| format!("failed to open tx spill file {}", path.display()))?;
        Ok(Self {
            _guard: SpillPathGuard(path.clone()),
            path,
            file,
            file_bytes: 0,
            event_count: 0,
            estimated_bytes: 0,
        })
    }

    fn append_events(&mut self, events: &[ChangeEvent], est_bytes: usize) -> Result<()> {
        if events.is_empty() {
            return Ok(());
        }
        {
            let mut writer = BufWriter::with_capacity(256 * 1024, &mut self.file);
            for ev in events {
                serde_json::to_writer(&mut writer, ev)
                    .with_context(|| format!("failed to serialize tx spill event to {}", self.path.display()))?;
                writer
                    .write_all(b"\n")
                    .with_context(|| format!("failed to write tx spill newline to {}", self.path.display()))?;
            }
            writer
                .flush()
                .with_context(|| format!("failed to flush tx spill file {}", self.path.display()))?;
        }
        self.file_bytes = self
            .file
            .stream_position()
            .with_context(|| format!("failed to query tx spill position {}", self.path.display()))?;
        self.event_count = self.event_count.saturating_add(events.len());
        self.estimated_bytes = self.estimated_bytes.saturating_add(est_bytes);
        Ok(())
    }

    fn truncate(&mut self, keep_events: usize, file_offset: u64, new_est_bytes: usize) -> Result<()> {
        self.file
            .set_len(file_offset)
            .with_context(|| format!("failed to truncate tx spill file {}", self.path.display()))?;
        self.file
            .seek(SeekFrom::Start(file_offset))
            .with_context(|| format!("failed to seek tx spill file {}", self.path.display()))?;
        self.file_bytes = file_offset;
        self.event_count = keep_events;
        self.estimated_bytes = new_est_bytes;
        Ok(())
    }

    fn accounting_bytes(&self) -> usize {
        self.estimated_bytes
            .max(usize::try_from(self.file_bytes).unwrap_or(usize::MAX))
    }
}

/// Committed large transaction backed by a temporary spill file + optional in-memory tail.
/// Streamed downstream in deterministic fixed-size chunks, automatically unlinking the file on drop.
#[derive(Debug)]
pub(crate) struct SpilledTxCommit {
    spill: TxSpillFile,
    tail_events: Vec<ChangeEvent>,
    pub position: BinlogPosition,
    pub tx_gtid: Option<(String, u64)>,
    pub event_ts_ms: Option<i64>,
    pub bytes_read: u64,
}

impl SpilledTxCommit {
    pub(crate) fn into_chunk_reader(self) -> Result<SpilledTxChunkReader> {
        let SpilledTxCommit {
            mut spill,
            tail_events,
            position,
            tx_gtid,
            event_ts_ms,
            bytes_read,
        } = self;
        spill
            .file
            .seek(SeekFrom::Start(0))
            .with_context(|| format!("failed to rewind tx spill file {}", spill.path.display()))?;
        let reader = BufReader::with_capacity(256 * 1024, spill.file);
        Ok(SpilledTxChunkReader {
            _guard: spill._guard,
            path: spill.path,
            reader,
            line_buf: String::with_capacity(4096),
            disk_eof: false,
            tail: tail_events.into_iter(),
            position,
            tx_gtid,
            event_ts_ms,
            bytes_read,
        })
    }
}

pub(crate) struct SpilledTxChunkReader {
    _guard: SpillPathGuard,
    path: PathBuf,
    reader: BufReader<File>,
    line_buf: String,
    disk_eof: bool,
    tail: std::vec::IntoIter<ChangeEvent>,
    pub position: BinlogPosition,
    pub tx_gtid: Option<(String, u64)>,
    pub event_ts_ms: Option<i64>,
    pub bytes_read: u64,
}

impl SpilledTxChunkReader {
    pub(crate) fn next_chunk(
        &mut self,
        max_rows: usize,
        max_bytes: usize,
    ) -> Result<Option<Vec<ChangeEvent>>> {
        let max_rows = max_rows.max(1);
        let max_bytes = max_bytes.max(1);
        let mut chunk = Vec::with_capacity(max_rows.min(1024));
        let mut chunk_bytes = 0usize;

        while !self.disk_eof && chunk.len() < max_rows && chunk_bytes < max_bytes {
            self.line_buf.clear();
            let n = self.reader.read_line(&mut self.line_buf).with_context(|| {
                format!("failed to read tx spill file {}", self.path.display())
            })?;
            if n == 0 {
                self.disk_eof = true;
                break;
            }
            let trimmed = self.line_buf.trim();
            if trimmed.is_empty() {
                continue;
            }
            let ev: ChangeEvent = serde_json::from_str(trimmed).with_context(|| {
                format!("failed to deserialize tx spill event from {}", self.path.display())
            })?;
            chunk_bytes = chunk_bytes.saturating_add(estimate_change_event_bytes(&ev));
            chunk.push(ev);
        }

        while self.disk_eof && chunk.len() < max_rows && chunk_bytes < max_bytes {
            let Some(ev) = self.tail.next() else {
                break;
            };
            chunk_bytes = chunk_bytes.saturating_add(estimate_change_event_bytes(&ev));
            chunk.push(ev);
        }

        if chunk.is_empty() {
            Ok(None)
        } else {
            Ok(Some(chunk))
        }
    }
}

fn parse_xa_string_token(raw: &str) -> Option<(Vec<u8>, &str)> {
    let s = raw.trim_start();
    if let Some(rest) = s.strip_prefix("X'").or_else(|| s.strip_prefix("x'")) {
        let end = rest.find('\'')?;
        let hex_part = &rest[..end];
        let bytes = hex::decode(hex_part).ok()?;
        return Some((bytes, &rest[end + 1..]));
    }
    if let Some(rest) = s.strip_prefix('\'') {
        let mut out = Vec::new();
        let mut chars = rest.char_indices().peekable();
        while let Some((idx, ch)) = chars.next() {
            if ch == '\'' {
                if chars.peek().is_some_and(|&(_, next_ch)| next_ch == '\'') {
                    chars.next();
                    out.push(b'\'');
                } else {
                    return Some((out, &rest[idx + 1..]));
                }
            } else if ch == '\\' {
                if let Some((_, esc)) = chars.next() {
                    let mut buf = [0u8; 4];
                    out.extend_from_slice(esc.encode_utf8(&mut buf).as_bytes());
                }
            } else {
                let mut buf = [0u8; 4];
                out.extend_from_slice(ch.encode_utf8(&mut buf).as_bytes());
            }
        }
        return None;
    }
    None
}

/// Parses an XA XID specification `'gtrid'[,'bqual'[,formatID]]` from `XA START`/`END`/`COMMIT`/`ROLLBACK`.
pub(crate) fn parse_xa_query_xid(after_verb: &str) -> Option<XaXidKey> {
    let (gtrid, mut rest) = parse_xa_string_token(after_verb)?;
    let mut bqual = Vec::new();
    let mut format_id = 1i32;
    rest = rest.trim_start();
    if let Some(after_comma) = rest.strip_prefix(',') {
        let (bq, after_bq) = parse_xa_string_token(after_comma)?;
        bqual = bq;
        rest = after_bq.trim_start();
        if let Some(after_comma2) = rest.strip_prefix(',') {
            let num_tok = after_comma2
                .split_whitespace()
                .next()
                .unwrap_or("1");
            if let Ok(fid) = num_tok.parse::<i32>() {
                format_id = fid;
            }
        }
    }
    Some(XaXidKey {
        format_id,
        gtrid,
        bqual,
    })
}

/// Parses MySQL `XA_PREPARE_LOG_EVENT` raw binary payload:
/// `[1B one_phase][4B LE format_id][4B LE gtrid_len][4B LE bqual_len][gtrid][bqual]`.
pub(crate) fn parse_xa_prepare_payload(raw: &[u8]) -> Result<(bool, XaXidKey)> {
    if raw.len() < 13 {
        return Err(anyhow!(
            "Truncated XA_PREPARE_LOG_EVENT payload (len={})",
            raw.len()
        ));
    }
    let one_phase = raw[0] != 0;
    let format_id = i32::from_le_bytes([raw[1], raw[2], raw[3], raw[4]]);
    let gtrid_len = u32::from_le_bytes([raw[5], raw[6], raw[7], raw[8]]) as usize;
    let bqual_len = u32::from_le_bytes([raw[9], raw[10], raw[11], raw[12]]) as usize;
    let expected_end = 13usize
        .checked_add(gtrid_len)
        .and_then(|v| v.checked_add(bqual_len))
        .ok_or_else(|| anyhow!("XA_PREPARE_LOG_EVENT length overflow"))?;
    if raw.len() < expected_end {
        return Err(anyhow!(
            "XA_PREPARE_LOG_EVENT payload shorter than declared XID lengths ({} < {})",
            raw.len(),
            expected_end
        ));
    }
    let gtrid = raw[13..13 + gtrid_len].to_vec();
    let bqual = raw[13 + gtrid_len..expected_end].to_vec();
    Ok((
        one_phase,
        XaXidKey {
            format_id,
            gtrid,
            bqual,
        },
    ))
}

#[derive(Debug)]
pub(crate) struct BinlogTxAction {
    pub message: Option<BinlogMessage>,
    pub spilled_commit: Option<SpilledTxCommit>,
    pub clear_table_maps: bool,
}

impl BinlogTxAction {
    fn empty(clear_table_maps: bool) -> Self {
        Self {
            message: None,
            spilled_commit: None,
            clear_table_maps,
        }
    }

    fn with_message(message: BinlogMessage, clear_table_maps: bool) -> Self {
        Self {
            message: Some(message),
            spilled_commit: None,
            clear_table_maps,
        }
    }
}

#[derive(Debug)]
struct PreparedXaTx {
    seq: u64,
    prepare_start_pos: BinlogPosition,
    prepare_gtid: Option<(String, u64)>,
    events: Vec<ChangeEvent>,
    spill: Option<TxSpillFile>,
    bytes: usize,
}

/// Stateful per-transaction / XA-transaction accumulator for MySQL Binlog events (CORE-P0-01/02/04/07/08).
/// Buffers `RowsEvent` changes until `XidEvent` / `COMMIT` / `XA COMMIT`.
/// - Ordinary `BEGIN` transactions below `spill_threshold_bytes` stay strictly in memory.
/// - When `streaming_large_tx` is enabled, ordinary `BEGIN` transactions without active savepoints
///   automatically switch to deterministic streaming-emit mode once they exceed
///   `spill_threshold_bytes` (no single-transaction size ceiling, bounded memory, zero disk I/O),
///   while failing fast if a streamed transaction ever encounters `ROLLBACK`.
/// - `XA` transactions and transactions with active `SAVEPOINT`s automatically spill to temporary
///   NDJSON files when `spill_dir` is configured and enforce `max_tx_buffer_bytes`.
pub(crate) struct BinlogTxAccumulator {
    pub use_gtid: bool,
    pub in_tx: bool,
    pub pending_gtid: Option<(String, u64)>,
    pub bytes_since_advance: u64,
    tx_start_pos: Option<BinlogPosition>,
    tx_buffer: Vec<ChangeEvent>,
    tx_buffer_bytes: usize,
    tx_spill: Option<TxSpillFile>,
    tx_row_count: usize,
    tx_tables: HashMap<(String, String), (usize, usize)>,
    /// `(savepoint_name, total_event_count, spill_file_offset, spill_estimated_bytes)`
    pub(super) tx_savepoints: Vec<(String, usize, u64, usize)>,
    in_xa_tx: bool,
    current_xa_xid: Option<XaXidKey>,
    xa_prepared_seq: u64,
    xa_prepared_txs: HashMap<XaXidKey, PreparedXaTx>,
    xa_prepared_bytes: usize,
    max_tx_buffer_bytes: usize,
    spill_threshold_bytes: usize,
    spill_dir: Option<PathBuf>,
    streaming_large_tx: bool,
    stream_chunk_max_rows: usize,
    stream_chunk_max_bytes: usize,
    tx_streaming_active: bool,
    tx_streamed_chunks: u32,
    tx_streamed_rows: usize,
    tx_stream_label_anchor: Option<BinlogPosition>,
}

impl BinlogTxAccumulator {
    #[cfg(test)]
    pub(crate) fn new() -> Self {
        Self::new_with_gtid(true)
    }

    pub(crate) fn new_with_gtid(use_gtid: bool) -> Self {
        Self {
            use_gtid,
            in_tx: false,
            pending_gtid: None,
            bytes_since_advance: 0,
            tx_start_pos: None,
            tx_buffer: Vec::new(),
            tx_buffer_bytes: 0,
            tx_spill: None,
            tx_row_count: 0,
            tx_tables: HashMap::new(),
            tx_savepoints: Vec::new(),
            in_xa_tx: false,
            current_xa_xid: None,
            xa_prepared_seq: 0,
            xa_prepared_txs: HashMap::new(),
            xa_prepared_bytes: 0,
            max_tx_buffer_bytes: MAX_TX_BUFFER_BYTES,
            spill_threshold_bytes: DEFAULT_TX_SPILL_THRESHOLD_BYTES,
            spill_dir: None,
            streaming_large_tx: false,
            stream_chunk_max_rows: TX_SPILL_CHUNK_MAX_ROWS,
            stream_chunk_max_bytes: TX_SPILL_CHUNK_MAX_BYTES,
            tx_streaming_active: false,
            tx_streamed_chunks: 0,
            tx_streamed_rows: 0,
            tx_stream_label_anchor: None,
        }
    }

    pub(crate) fn with_max_tx_buffer_bytes(mut self, max_bytes: usize) -> Self {
        self.max_tx_buffer_bytes = max_bytes.max(1);
        if self.spill_threshold_bytes > self.max_tx_buffer_bytes {
            self.spill_threshold_bytes = self.max_tx_buffer_bytes;
        }
        self
    }

    pub(crate) fn with_spill_config(
        mut self,
        spill_dir: Option<PathBuf>,
        spill_threshold_bytes: usize,
    ) -> Self {
        self.spill_dir = spill_dir;
        self.spill_threshold_bytes = spill_threshold_bytes
            .max(1)
            .min(self.max_tx_buffer_bytes);
        self
    }

    pub(crate) fn with_streaming_large_tx(mut self, enabled: bool) -> Self {
        self.streaming_large_tx = enabled;
        self
    }

    #[cfg(test)]
    pub(crate) fn with_stream_chunk_limits(mut self, max_rows: usize, max_bytes: usize) -> Self {
        self.stream_chunk_max_rows = max_rows.max(1);
        self.stream_chunk_max_bytes = max_bytes.max(1);
        self
    }

    fn compute_stream_label_anchor(&self, fallback_pos: &BinlogPosition) -> BinlogPosition {
        if let Some((ref uuid, gno)) = self.pending_gtid {
            // Single-transaction GTID is globally immutable across crashes and master failovers.
            BinlogPosition {
                file: String::new(),
                pos: 0,
                gtid_set: Some(format!("{}:{}", uuid, gno)),
            }
        } else {
            self.tx_start_pos
                .clone()
                .unwrap_or_else(|| fallback_pos.clone())
        }
    }

    fn drain_ready_streaming_chunks(
        &mut self,
        event_pos: &BinlogPosition,
        opt_event_ts_ms: Option<i64>,
    ) -> Vec<BinlogMessage> {
        let max_rows = self.stream_chunk_max_rows.max(1);
        let max_bytes = self
            .stream_chunk_max_bytes
            .min(self.spill_threshold_bytes)
            .max(1);
        let pending = std::mem::take(&mut self.tx_buffer);
        self.tx_buffer_bytes = 0;

        let mut emitted = Vec::new();
        let mut cur_chunk = Vec::new();
        let mut cur_bytes = 0usize;

        for ev in pending {
            let b = estimate_change_event_bytes(&ev);
            cur_bytes = cur_bytes.saturating_add(b);
            cur_chunk.push(ev);
            if cur_chunk.len() >= max_rows || cur_bytes >= max_bytes {
                let seq = self.tx_streamed_chunks;
                self.tx_streamed_chunks = self.tx_streamed_chunks.saturating_add(1);
                self.tx_streamed_rows = self.tx_streamed_rows.saturating_add(cur_chunk.len());
                let chunk_events = std::mem::take(&mut cur_chunk);
                cur_bytes = 0;
                emitted.push(BinlogMessage::Transaction {
                    events: chunk_events,
                    position: event_pos.clone(),
                    label_pos: self.tx_stream_label_anchor.clone(),
                    tx_gtid: self.pending_gtid.clone(),
                    event_ts_ms: opt_event_ts_ms,
                    bytes_read: std::mem::take(&mut self.bytes_since_advance),
                    chunk_seq: Some(seq),
                    is_tx_end: false,
                });
            }
        }

        self.tx_buffer = cur_chunk;
        self.tx_buffer_bytes = cur_bytes;
        emitted
    }

    fn capture_tx_start(&mut self, position: &BinlogPosition) {
        if self.tx_start_pos.is_none() {
            self.tx_start_pos = Some(position.clone());
        }
    }

    fn active_spill_bytes(&self) -> usize {
        self.tx_spill
            .as_ref()
            .map(|s| s.accounting_bytes())
            .unwrap_or(0)
    }

    fn active_total_events(&self) -> usize {
        self.tx_streamed_rows
            .saturating_add(self.tx_spill.as_ref().map(|s| s.event_count).unwrap_or(0))
            .saturating_add(self.tx_buffer.len())
    }

    fn format_top_tables_summary(&self, incoming_db: &str, incoming_tbl: &str, incoming_bytes: usize) -> String {
        let mut counts = self.tx_tables.clone();
        let entry = counts
            .entry((incoming_db.to_string(), incoming_tbl.to_string()))
            .or_insert((0, 0));
        entry.0 = entry.0.saturating_add(1);
        entry.1 = entry.1.saturating_add(incoming_bytes);
        let mut ranked: Vec<((String, String), (usize, usize))> = counts.into_iter().collect();
        ranked.sort_by(|a, b| b.1 .1.cmp(&a.1 .1).then_with(|| b.1 .0.cmp(&a.1 .0)));
        ranked
            .into_iter()
            .take(5)
            .map(|((db, tbl), (rows, bytes))| {
                format!(
                    "{}.{}(rows={}, {:.1}MB)",
                    db,
                    tbl,
                    rows,
                    (bytes as f64) / (1024.0 * 1024.0)
                )
            })
            .collect::<Vec<_>>()
            .join(", ")
    }

    fn flush_active_buffer_to_spill(&mut self, position: &BinlogPosition) -> Result<()> {
        if self.tx_buffer.is_empty() {
            return Ok(());
        }
        let Some(dir) = self.spill_dir.clone() else {
            return Ok(());
        };
        let first_spill = self.tx_spill.is_none();
        if self.tx_spill.is_none() {
            self.tx_spill = Some(TxSpillFile::create(&dir)?);
        }
        let prev_spill_events = self.tx_spill.as_ref().map(|s| s.event_count).unwrap_or(0);
        let batch_rows = self.tx_buffer.len();
        let batch_bytes = self.tx_buffer_bytes;
        let end_total = prev_spill_events.saturating_add(batch_rows);

        // Split flushed slice at every pre-spill savepoint boundary in (prev_spill_events..=end_total]
        // so each savepoint records its exact on-disk byte offset & estimated bytes before spill.
        let mut split_points: Vec<usize> = self
            .tx_savepoints
            .iter()
            .filter_map(|(_, saved_total, _, _)| {
                if *saved_total > prev_spill_events && *saved_total <= end_total {
                    Some(*saved_total - prev_spill_events)
                } else {
                    None
                }
            })
            .collect();
        split_points.sort_unstable();
        split_points.dedup();

        if let Some(ref mut spill) = self.tx_spill {
            if split_points.is_empty() {
                spill.append_events(&self.tx_buffer, batch_bytes)?;
            } else {
                let mut cursor = 0usize;
                for cut in split_points {
                    let slice = &self.tx_buffer[cursor..cut];
                    if !slice.is_empty() {
                        let slice_est: usize =
                            slice.iter().map(estimate_change_event_bytes).sum();
                        spill.append_events(slice, slice_est)?;
                    }
                    let target_total = prev_spill_events.saturating_add(cut);
                    for sp in &mut self.tx_savepoints {
                        if sp.1 == target_total {
                            sp.2 = spill.file_bytes;
                            sp.3 = spill.estimated_bytes;
                        }
                    }
                    cursor = cut;
                }
                if cursor < self.tx_buffer.len() {
                    let rem = &self.tx_buffer[cursor..];
                    let rem_est: usize = rem.iter().map(estimate_change_event_bytes).sum();
                    spill.append_events(rem, rem_est)?;
                }
            }
            if first_spill {
                let start = self.tx_start_pos.as_ref().unwrap_or(position);
                info!(
                    "Large MySQL binlog transaction spilled to temporary file {} (start={}:{}, cur={}:{}, spilled_rows={}, est_mb={:.1})",
                    spill.path.display(),
                    start.file,
                    start.pos,
                    position.file,
                    position.pos,
                    batch_rows,
                    (batch_bytes as f64) / (1024.0 * 1024.0)
                );
            }
        }
        self.tx_buffer.clear();
        self.tx_buffer.shrink_to(0);
        self.tx_buffer_bytes = 0;
        Ok(())
    }

    /// Returns the safe durable checkpoint position: pinned to the earliest uncommitted
    /// `XA_PREPARE` start position whenever `xa_prepared_txs` is non-empty so crashes never skip
    /// uncommitted XA payloads (CORE-P0-8), and advancing to `live_pos` once all XA txns finish.
    pub(crate) fn safe_checkpoint_position(&self, live_pos: &BinlogPosition) -> BinlogPosition {
        self.xa_prepared_txs
            .values()
            .min_by_key(|p| p.seq)
            .map(|p| p.prepare_start_pos.clone())
            .unwrap_or_else(|| live_pos.clone())
    }

    pub(crate) fn on_gtid(&mut self, uuid: String, gno: u64, position: &BinlogPosition) {
        self.capture_tx_start(position);
        self.pending_gtid = Some((uuid, gno));
    }

    #[cfg(test)]
    pub(crate) fn push_change(
        &mut self,
        ev: ChangeEvent,
        position: &BinlogPosition,
    ) -> Result<()> {
        let _ = self.push_change_streaming(ev, position, position, None)?;
        Ok(())
    }

    /// Pushes a decoded row change into the active transaction.
    ///
    /// For ordinary `BEGIN` transactions (non-XA, no active savepoints) when `streaming_large_tx`
    /// is enabled, automatically transitions into deterministic streaming-emit mode once buffered
    /// memory exceeds `spill_threshold_bytes`, returning ready chunks for immediate downstream
    /// delivery with zero single-transaction size cap and zero temp disk I/O.
    pub(crate) fn push_change_streaming(
        &mut self,
        ev: ChangeEvent,
        tx_anchor_position: &BinlogPosition,
        event_position: &BinlogPosition,
        opt_event_ts_ms: Option<i64>,
    ) -> Result<Vec<BinlogMessage>> {
        self.capture_tx_start(tx_anchor_position);
        let ev_bytes = estimate_change_event_bytes(&ev);

        let can_stream = self.streaming_large_tx
            && !self.in_xa_tx
            && self.tx_spill.is_none()
            && (self.tx_streaming_active || self.tx_savepoints.is_empty());

        if can_stream {
            if !self.tx_streaming_active
                && self.tx_buffer_bytes.saturating_add(ev_bytes) > self.spill_threshold_bytes
            {
                self.tx_streaming_active = true;
                self.tx_stream_label_anchor =
                    Some(self.compute_stream_label_anchor(tx_anchor_position));
                let start = self.tx_start_pos.as_ref().unwrap_or(tx_anchor_position);
                let top_tables =
                    self.format_top_tables_summary(&ev.source_db, &ev.source_table, ev_bytes);
                info!(
                    "Large ordinary MySQL binlog transaction switched to streaming-emit mode (start={}:{}, cur={}:{}, buffered_rows={}, buffered_mb={:.1}, top_tables=[{}])",
                    start.file,
                    start.pos,
                    event_position.file,
                    event_position.pos,
                    self.tx_row_count.saturating_add(1),
                    (self.tx_buffer_bytes.saturating_add(ev_bytes) as f64) / (1024.0 * 1024.0),
                    top_tables
                );
            }

            if self.tx_streaming_active {
                self.in_tx = true;
                self.tx_row_count = self.tx_row_count.saturating_add(1);
                let tbl_entry = self
                    .tx_tables
                    .entry((ev.source_db.clone(), ev.source_table.clone()))
                    .or_insert((0, 0));
                tbl_entry.0 = tbl_entry.0.saturating_add(1);
                tbl_entry.1 = tbl_entry.1.saturating_add(ev_bytes);
                self.tx_buffer_bytes = self.tx_buffer_bytes.saturating_add(ev_bytes);
                self.tx_buffer.push(ev);

                let effective_chunk_bytes = self
                    .stream_chunk_max_bytes
                    .min(self.spill_threshold_bytes)
                    .max(1);
                if self.tx_buffer.len() >= self.stream_chunk_max_rows.max(1)
                    || self.tx_buffer_bytes >= effective_chunk_bytes
                {
                    return Ok(self.drain_ready_streaming_chunks(event_position, opt_event_ts_ms));
                }
                return Ok(Vec::new());
            }
        }

        let spill_bytes = self.active_spill_bytes();
        let total = self
            .tx_buffer_bytes
            .saturating_add(spill_bytes)
            .saturating_add(self.xa_prepared_bytes)
            .saturating_add(ev_bytes);
        if total > self.max_tx_buffer_bytes {
            let start = self.tx_start_pos.as_ref().unwrap_or(tx_anchor_position);
            let top_tables =
                self.format_top_tables_summary(&ev.source_db, &ev.source_table, ev_bytes);
            return Err(anyhow!(
                "FATAL_POLICY_ERROR: MySQL binlog 事务缓冲超过上限 ({} > {} bytes, mem={} bytes, spill={} bytes, rows={}, pending_xa={}, start={}:{}, cur={}:{}, top_tables=[{}])，拒绝继续缓冲以防资源耗尽（请拆分超大事务、及时提交悬挂 XA 事务，或通过高级参数 binlog.tx-buffer.max-mb 调大上限）",
                total,
                self.max_tx_buffer_bytes,
                self.tx_buffer_bytes,
                spill_bytes,
                self.tx_row_count.saturating_add(1),
                self.xa_prepared_txs.len(),
                start.file,
                start.pos,
                event_position.file,
                event_position.pos,
                top_tables
            ));
        }

        if self.spill_dir.is_some()
            && !self.tx_buffer.is_empty()
            && self.tx_buffer_bytes.saturating_add(ev_bytes) > self.spill_threshold_bytes
        {
            self.flush_active_buffer_to_spill(event_position)?;
            // Re-check against actual serialized disk size so on-disk JSON never quietly breaches cap.
            let post_spill_total = self
                .tx_buffer_bytes
                .saturating_add(self.active_spill_bytes())
                .saturating_add(self.xa_prepared_bytes)
                .saturating_add(ev_bytes);
            if post_spill_total > self.max_tx_buffer_bytes {
                let start = self.tx_start_pos.as_ref().unwrap_or(tx_anchor_position);
                let top_tables =
                    self.format_top_tables_summary(&ev.source_db, &ev.source_table, ev_bytes);
                return Err(anyhow!(
                    "FATAL_POLICY_ERROR: MySQL binlog 事务溢写缓冲超过上限 ({} > {} bytes, spill={} bytes, rows={}, pending_xa={}, start={}:{}, cur={}:{}, top_tables=[{}])，拒绝继续缓冲以防磁盘耗尽（请拆分超大事务或通过高级参数 binlog.tx-buffer.max-mb 调大上限）",
                    post_spill_total,
                    self.max_tx_buffer_bytes,
                    self.active_spill_bytes(),
                    self.tx_row_count.saturating_add(1),
                    self.xa_prepared_txs.len(),
                    start.file,
                    start.pos,
                    event_position.file,
                    event_position.pos,
                    top_tables
                ));
            }
        }

        self.in_tx = true;
        self.tx_row_count = self.tx_row_count.saturating_add(1);
        let tbl_entry = self
            .tx_tables
            .entry((ev.source_db.clone(), ev.source_table.clone()))
            .or_insert((0, 0));
        tbl_entry.0 = tbl_entry.0.saturating_add(1);
        tbl_entry.1 = tbl_entry.1.saturating_add(ev_bytes);
        self.tx_buffer_bytes = self.tx_buffer_bytes.saturating_add(ev_bytes);
        self.tx_buffer.push(ev);
        Ok(Vec::new())
    }

    fn merge_gtid_into_pos(&self, position: &mut BinlogPosition, gtid: Option<&(String, u64)>) {
        // CORE-P0-7: In File+Pos mode (`use_gtid == false`), NEVER mutate `position.gtid_set`
        // with a partial single-txn GTID set.
        if self.use_gtid {
            if let Some((uuid, gno)) = gtid {
                position.gtid_set =
                    Some(merge_single_gtid(position.gtid_set.as_deref(), uuid, *gno));
            }
        }
    }

    fn commit_pending_gtid(&mut self, position: &mut BinlogPosition) -> Option<(String, u64)> {
        if let Some((uuid, gno)) = self.pending_gtid.take() {
            if self.use_gtid {
                position.gtid_set =
                    Some(merge_single_gtid(position.gtid_set.as_deref(), &uuid, gno));
            }
            Some((uuid, gno))
        } else {
            None
        }
    }

    fn clear_active_tx_buffer(&mut self) {
        self.tx_buffer.clear();
        self.tx_buffer_bytes = 0;
        self.tx_spill = None;
        self.tx_row_count = 0;
        self.tx_tables.clear();
        self.tx_savepoints.clear();
        self.tx_start_pos = None;
        self.in_xa_tx = false;
        self.tx_streaming_active = false;
        self.tx_streamed_chunks = 0;
        self.tx_streamed_rows = 0;
        self.tx_stream_label_anchor = None;
    }

    #[allow(clippy::too_many_arguments)]
    fn build_commit_action(
        &self,
        spill: Option<TxSpillFile>,
        events: Vec<ChangeEvent>,
        emit_pos: BinlogPosition,
        tx_gtid: Option<(String, u64)>,
        opt_event_ts_ms: Option<i64>,
        bytes: u64,
        streamed_final: Option<(u32, Option<BinlogPosition>)>,
    ) -> BinlogTxAction {
        if let Some((final_seq, label_anchor)) = streamed_final {
            return BinlogTxAction::with_message(
                BinlogMessage::Transaction {
                    events,
                    position: emit_pos,
                    label_pos: label_anchor,
                    tx_gtid,
                    event_ts_ms: opt_event_ts_ms,
                    bytes_read: bytes,
                    chunk_seq: Some(final_seq),
                    is_tx_end: true,
                },
                true,
            );
        }
        if let Some(spill_file) = spill {
            if spill_file.event_count > 0 || !events.is_empty() {
                return BinlogTxAction {
                    message: None,
                    spilled_commit: Some(SpilledTxCommit {
                        spill: spill_file,
                        tail_events: events,
                        position: emit_pos,
                        tx_gtid,
                        event_ts_ms: opt_event_ts_ms,
                        bytes_read: bytes,
                    }),
                    clear_table_maps: true,
                };
            }
        }
        if !events.is_empty() {
            BinlogTxAction::with_message(
                BinlogMessage::Transaction {
                    events,
                    position: emit_pos,
                    label_pos: None,
                    tx_gtid,
                    event_ts_ms: opt_event_ts_ms,
                    bytes_read: bytes,
                    chunk_seq: None,
                    is_tx_end: true,
                },
                true,
            )
        } else {
            BinlogTxAction::with_message(
                BinlogMessage::PositionAdvanced {
                    position: emit_pos,
                    event_ts_ms: opt_event_ts_ms,
                    bytes_read: bytes,
                },
                true,
            )
        }
    }

    pub(crate) fn on_xid(
        &mut self,
        position: &mut BinlogPosition,
        next_log_pos: u64,
        opt_event_ts_ms: Option<i64>,
    ) -> BinlogTxAction {
        let tx_gtid = self.commit_pending_gtid(position);
        let streamed_final = if self.tx_streaming_active {
            Some((self.tx_streamed_chunks, self.tx_stream_label_anchor.take()))
        } else {
            None
        };
        self.in_tx = false;
        self.in_xa_tx = false;
        self.current_xa_xid = None;
        self.tx_savepoints.clear();
        self.tx_start_pos = None;
        self.tx_buffer_bytes = 0;
        self.tx_row_count = 0;
        self.tx_tables.clear();
        self.tx_streaming_active = false;
        self.tx_streamed_chunks = 0;
        self.tx_streamed_rows = 0;
        self.tx_stream_label_anchor = None;
        if next_log_pos > 0 {
            position.pos = next_log_pos;
        }
        let emit_pos = self.safe_checkpoint_position(position);
        let bytes = std::mem::take(&mut self.bytes_since_advance);
        let events = std::mem::take(&mut self.tx_buffer);
        let spill = self.tx_spill.take();
        self.build_commit_action(
            spill,
            events,
            emit_pos,
            tx_gtid,
            opt_event_ts_ms,
            bytes,
            streamed_final,
        )
    }

    fn buffer_xa_prepare_events(
        &mut self,
        xid_key: Option<XaXidKey>,
        one_phase: bool,
        position: &mut BinlogPosition,
        next_log_pos: u64,
        opt_event_ts_ms: Option<i64>,
    ) -> Result<BinlogTxAction> {
        if !one_phase && self.tx_streaming_active && self.tx_streamed_chunks > 0 {
            let start = self.tx_start_pos.as_ref().unwrap_or(position);
            return Err(anyhow!(
                "FATAL_POLICY_ERROR: MySQL binlog 超大事务已进入流式直推模式（已下推 {} 批 / {} 行，start={}:{}），却意外遇到 XA_PREPARE，拒绝继续以防未提交 XA 脏写",
                self.tx_streamed_chunks,
                self.tx_streamed_rows,
                start.file,
                start.pos
            ));
        }
        let start_pos = self.tx_start_pos.take().unwrap_or_else(|| position.clone());
        let streamed_final = if self.tx_streaming_active {
            Some((self.tx_streamed_chunks, self.tx_stream_label_anchor.take()))
        } else {
            None
        };
        let events = std::mem::take(&mut self.tx_buffer);
        let ev_bytes = std::mem::take(&mut self.tx_buffer_bytes);
        let spill = self.tx_spill.take();
        let spill_bytes = spill.as_ref().map(|s| s.accounting_bytes()).unwrap_or(0);
        let total_ev_bytes = ev_bytes.saturating_add(spill_bytes);
        self.in_tx = false;
        self.in_xa_tx = false;
        self.current_xa_xid = None;
        self.tx_savepoints.clear();
        self.tx_row_count = 0;
        self.tx_tables.clear();
        self.tx_streaming_active = false;
        self.tx_streamed_chunks = 0;
        self.tx_streamed_rows = 0;
        self.tx_stream_label_anchor = None;
        let bytes = std::mem::take(&mut self.bytes_since_advance);

        if one_phase {
            let tx_gtid = self.commit_pending_gtid(position);
            if next_log_pos > 0 {
                position.pos = next_log_pos;
            }
            let emit_pos = self.safe_checkpoint_position(position);
            return Ok(self.build_commit_action(
                spill,
                events,
                emit_pos,
                tx_gtid,
                opt_event_ts_ms,
                bytes,
                streamed_final,
            ));
        }

        let has_changes = !events.is_empty() || spill.as_ref().is_some_and(|s| s.event_count > 0);
        if has_changes {
            if let Some(xk) = xid_key {
                // CORE-P0-8: Do NOT merge the uncommitted XA PREPARE GTID into `position.gtid_set`
                // yet; defer it until `XA COMMIT` / `XA ROLLBACK`, and pin emitted checkpoints to
                // `prepare_start_pos` so crash recovery replays the prepared transaction cleanly.
                let deferred_gtid = self.pending_gtid.take();
                self.xa_prepared_seq = self.xa_prepared_seq.wrapping_add(1);
                if let Some(old) = self.xa_prepared_txs.insert(
                    xk,
                    PreparedXaTx {
                        seq: self.xa_prepared_seq,
                        prepare_start_pos: start_pos,
                        prepare_gtid: deferred_gtid,
                        events,
                        spill,
                        bytes: total_ev_bytes,
                    },
                ) {
                    self.xa_prepared_bytes = self.xa_prepared_bytes.saturating_sub(old.bytes);
                }
                self.xa_prepared_bytes = self.xa_prepared_bytes.saturating_add(total_ev_bytes);
            } else {
                let _ = self.commit_pending_gtid(position);
            }
        } else {
            let _ = self.commit_pending_gtid(position);
        }

        if next_log_pos > 0 {
            position.pos = next_log_pos;
        }
        let emit_pos = self.safe_checkpoint_position(position);
        Ok(BinlogTxAction::with_message(
            BinlogMessage::PositionAdvanced {
                position: emit_pos,
                event_ts_ms: opt_event_ts_ms,
                bytes_read: bytes,
            },
            true,
        ))
    }

    pub(crate) fn on_xa_prepare(
        &mut self,
        raw_payload: &[u8],
        position: &mut BinlogPosition,
        next_log_pos: u64,
        opt_event_ts_ms: Option<i64>,
    ) -> Result<BinlogTxAction> {
        let (one_phase, xid_key) = parse_xa_prepare_payload(raw_payload)?;
        self.buffer_xa_prepare_events(
            Some(xid_key),
            one_phase,
            position,
            next_log_pos,
            opt_event_ts_ms,
        )
    }

    pub(crate) fn on_query(
        &mut self,
        schema: String,
        query: String,
        position: &mut BinlogPosition,
        next_log_pos: u64,
        event_ts_ms: i64,
        opt_event_ts_ms: Option<i64>,
    ) -> Result<BinlogTxAction> {
        let stripped = strip_leading_sql_comments(&query)
            .trim_end_matches(|c: char| c.is_whitespace() || c == ';')
            .trim();
        let Some((w1_raw, rest1)) = next_sql_word(stripped) else {
            return Ok(BinlogTxAction::empty(false));
        };
        let w1 = w1_raw.to_ascii_uppercase();
        let w2_pair = next_sql_word(rest1);
        let w2 = w2_pair.map(|(w, _)| w.to_ascii_uppercase());

        if w1 == "BEGIN" && rest1.is_empty() {
            self.capture_tx_start(position);
            self.in_tx = true;
            self.in_xa_tx = false;
            self.tx_buffer.clear();
            self.tx_buffer_bytes = 0;
            self.tx_spill = None;
            self.tx_row_count = 0;
            self.tx_tables.clear();
            self.tx_savepoints.clear();
            self.current_xa_xid = None;
            self.tx_streaming_active = false;
            self.tx_streamed_chunks = 0;
            self.tx_streamed_rows = 0;
            self.tx_stream_label_anchor = None;
            return Ok(BinlogTxAction::empty(false));
        }
        if w1 == "XA" && w2.as_deref() == Some("START") {
            let after_start = w2_pair.map(|(_, r)| r).unwrap_or("");
            self.capture_tx_start(position);
            self.in_tx = true;
            self.in_xa_tx = true;
            self.tx_buffer.clear();
            self.tx_buffer_bytes = 0;
            self.tx_spill = None;
            self.tx_row_count = 0;
            self.tx_tables.clear();
            self.tx_savepoints.clear();
            self.current_xa_xid = parse_xa_query_xid(after_start);
            self.tx_streaming_active = false;
            self.tx_streamed_chunks = 0;
            self.tx_streamed_rows = 0;
            self.tx_stream_label_anchor = None;
            return Ok(BinlogTxAction::empty(false));
        }
        if w1 == "SAVEPOINT" {
            let sp_name = rest1.trim().trim_matches('`').to_ascii_lowercase();
            if !sp_name.is_empty() {
                if self.tx_spill.is_some() && !self.tx_buffer.is_empty() {
                    self.flush_active_buffer_to_spill(position)?;
                }
                let (saved_total, saved_offset, saved_est) = if let Some(ref spill) = self.tx_spill
                {
                    (spill.event_count, spill.file_bytes, spill.estimated_bytes)
                } else {
                    (self.active_total_events(), 0, 0)
                };
                self.tx_savepoints.retain(|(n, _, _, _)| n != &sp_name);
                self.tx_savepoints
                    .push((sp_name, saved_total, saved_offset, saved_est));
            }
            return Ok(BinlogTxAction::empty(false));
        }
        if w1 == "RELEASE" && w2.as_deref() == Some("SAVEPOINT") {
            let sp_name = w2_pair
                .map(|(_, r)| r)
                .unwrap_or("")
                .trim()
                .trim_matches('`')
                .to_ascii_lowercase();
            if let Some(pos_idx) = self
                .tx_savepoints
                .iter()
                .rposition(|(n, _, _, _)| n == &sp_name)
            {
                self.tx_savepoints.truncate(pos_idx);
            }
            return Ok(BinlogTxAction::empty(false));
        }
        if w1 == "ROLLBACK" && w2.as_deref() == Some("TO") {
            let after_to = w2_pair.map(|(_, r)| r).unwrap_or("");
            let sp_raw = match next_sql_word(after_to) {
                Some((kw, rest_sp)) if kw.eq_ignore_ascii_case("SAVEPOINT") => rest_sp,
                _ => after_to,
            };
            let sp_name = sp_raw.trim().trim_matches('`').to_ascii_lowercase();
            if let Some(pos_idx) = self
                .tx_savepoints
                .iter()
                .rposition(|(n, _, _, _)| n == &sp_name)
            {
                let (_, saved_total, saved_offset, saved_est) = self.tx_savepoints[pos_idx].clone();
                if self.tx_streaming_active && saved_total < self.tx_streamed_rows {
                    let start = self.tx_start_pos.as_ref().unwrap_or(position);
                    return Err(anyhow!(
                        "FATAL_POLICY_ERROR: MySQL binlog 超大事务已进入流式直推模式（已下推 {} 批 / {} 行，start={}:{}, cur={}:{}），遇到 ROLLBACK TO SAVEPOINT `{}`（回滚点位于已下推的第 {} 行之前），无法撤回已写入目标端的数据，已中止任务以防静默脏写，请对相关表执行单表重刷",
                        self.tx_streamed_chunks,
                        self.tx_streamed_rows,
                        start.file,
                        start.pos,
                        position.file,
                        next_log_pos,
                        sp_name,
                        saved_total
                    ));
                }
                if self.tx_streaming_active {
                    let keep_mem = saved_total.saturating_sub(self.tx_streamed_rows);
                    if keep_mem < self.tx_buffer.len() {
                        let removed_bytes: usize = self.tx_buffer[keep_mem..]
                            .iter()
                            .map(estimate_change_event_bytes)
                            .sum();
                        self.tx_buffer.truncate(keep_mem);
                        self.tx_buffer_bytes =
                            self.tx_buffer_bytes.saturating_sub(removed_bytes);
                    }
                } else if let Some(ref mut spill) = self.tx_spill {
                    if saved_total >= spill.event_count {
                        let keep_mem = saved_total - spill.event_count;
                        if keep_mem < self.tx_buffer.len() {
                            let removed_bytes: usize = self.tx_buffer[keep_mem..]
                                .iter()
                                .map(estimate_change_event_bytes)
                                .sum();
                            self.tx_buffer.truncate(keep_mem);
                            self.tx_buffer_bytes =
                                self.tx_buffer_bytes.saturating_sub(removed_bytes);
                        }
                    } else {
                        self.tx_buffer.clear();
                        self.tx_buffer_bytes = 0;
                        spill.truncate(saved_total, saved_offset, saved_est)?;
                        if saved_total == 0 {
                            self.tx_spill = None;
                        }
                    }
                } else if saved_total < self.tx_buffer.len() {
                    let removed_bytes: usize = self.tx_buffer[saved_total..]
                        .iter()
                        .map(estimate_change_event_bytes)
                        .sum();
                    self.tx_buffer.truncate(saved_total);
                    self.tx_buffer_bytes = self.tx_buffer_bytes.saturating_sub(removed_bytes);
                }
                self.tx_row_count = self.active_total_events();
                // Discard nested savepoints established after `sp_name` (CDC-P1-5)
                self.tx_savepoints.truncate(pos_idx + 1);
            } else if self.tx_streaming_active && self.tx_streamed_chunks > 0 {
                let start = self.tx_start_pos.as_ref().unwrap_or(position);
                return Err(anyhow!(
                    "FATAL_POLICY_ERROR: MySQL binlog 超大事务已进入流式直推模式（已下推 {} 批 / {} 行，start={}:{}, cur={}:{}），遇到未知 SAVEPOINT `{}` 回滚，已中止任务以防静默脏写",
                    self.tx_streamed_chunks,
                    self.tx_streamed_rows,
                    start.file,
                    start.pos,
                    position.file,
                    next_log_pos,
                    sp_name
                ));
            }
            return Ok(BinlogTxAction::empty(false));
        }
        if w1 == "XA" && w2.as_deref() == Some("END") {
            self.in_xa_tx = true;
            if self.current_xa_xid.is_none() {
                let after_end = w2_pair.map(|(_, r)| r).unwrap_or("");
                self.current_xa_xid = parse_xa_query_xid(after_end);
            }
            return Ok(BinlogTxAction::empty(false));
        }
        if w1 == "XA" && w2.as_deref() == Some("PREPARE") {
            let after_prep = w2_pair.map(|(_, r)| r).unwrap_or("");
            let xid_key = parse_xa_query_xid(after_prep).or_else(|| self.current_xa_xid.clone());
            return self.buffer_xa_prepare_events(
                xid_key,
                false,
                position,
                next_log_pos,
                opt_event_ts_ms,
            );
        }
        if (w1 == "COMMIT" && rest1.is_empty()) || (w1 == "XA" && w2.as_deref() == Some("COMMIT")) {
            let is_xa = w1 == "XA";
            let streamed_final = if !is_xa && self.tx_streaming_active {
                Some((self.tx_streamed_chunks, self.tx_stream_label_anchor.take()))
            } else {
                None
            };
            let (spill, events, deferred_gtid) = if is_xa {
                let after_commit = w2_pair.map(|(_, r)| r).unwrap_or("");
                let xid_key = parse_xa_query_xid(after_commit);
                let from_prepared = xid_key
                    .as_ref()
                    .and_then(|k| self.xa_prepared_txs.remove(k));
                match from_prepared {
                    Some(prep) => {
                        self.xa_prepared_bytes =
                            self.xa_prepared_bytes.saturating_sub(prep.bytes);
                        self.clear_active_tx_buffer();
                        (prep.spill, prep.events, prep.prepare_gtid)
                    }
                    None => {
                        let sp = self.tx_spill.take();
                        let evs = std::mem::take(&mut self.tx_buffer);
                        self.tx_buffer_bytes = 0;
                        self.tx_row_count = 0;
                        self.tx_tables.clear();
                        self.tx_start_pos = None;
                        if evs.is_empty() && sp.is_none() {
                            warn!(
                                "MySQL binlog XA COMMIT received for unknown/unbuffered XID {:?} at {}:{} (table may be out-of-scope or stream started after XA PREPARE)",
                                xid_key, position.file, next_log_pos
                            );
                        }
                        (sp, evs, None)
                    }
                }
            } else {
                let sp = self.tx_spill.take();
                let evs = std::mem::take(&mut self.tx_buffer);
                self.tx_buffer_bytes = 0;
                self.tx_row_count = 0;
                self.tx_tables.clear();
                self.tx_start_pos = None;
                (sp, evs, None)
            };
            self.merge_gtid_into_pos(position, deferred_gtid.as_ref());
            let tx_gtid = self.commit_pending_gtid(position);
            self.in_tx = false;
            self.in_xa_tx = false;
            self.current_xa_xid = None;
            self.tx_savepoints.clear();
            self.tx_streaming_active = false;
            self.tx_streamed_chunks = 0;
            self.tx_streamed_rows = 0;
            self.tx_stream_label_anchor = None;
            if next_log_pos > 0 {
                position.pos = next_log_pos;
            }
            let emit_pos = self.safe_checkpoint_position(position);
            let bytes = std::mem::take(&mut self.bytes_since_advance);
            return Ok(self.build_commit_action(
                spill,
                events,
                emit_pos,
                tx_gtid,
                opt_event_ts_ms,
                bytes,
                streamed_final,
            ));
        }
        if (w1 == "ROLLBACK" && rest1.is_empty())
            || (w1 == "XA" && w2.as_deref() == Some("ROLLBACK"))
        {
            if w1 != "XA" && self.tx_streaming_active && self.tx_streamed_chunks > 0 {
                let start = self.tx_start_pos.as_ref().unwrap_or(position);
                return Err(anyhow!(
                    "FATAL_POLICY_ERROR: MySQL binlog 超大事务已进入流式直推模式（已下推 {} 批 / {} 行，start={}:{}, cur={}:{}），但事务末尾遇到 ROLLBACK（通常因源库混写非事务引擎表回滚），无法撤回已写入目标端的数据，已中止任务以防静默脏写，请核对源库并对相关表执行单表重刷",
                    self.tx_streamed_chunks,
                    self.tx_streamed_rows,
                    start.file,
                    start.pos,
                    position.file,
                    next_log_pos
                ));
            }
            // Merge deferred XA PREPARE GTID (if any) and the rollback GTID so reconnect never
            // replays them, while discarding all buffered/spilled events so zero dirty writes reach target.
            if w1 == "XA" {
                let after_rb = w2_pair.map(|(_, r)| r).unwrap_or("");
                if let Some(xk) = parse_xa_query_xid(after_rb) {
                    if let Some(prep) = self.xa_prepared_txs.remove(&xk) {
                        self.xa_prepared_bytes =
                            self.xa_prepared_bytes.saturating_sub(prep.bytes);
                        self.merge_gtid_into_pos(position, prep.prepare_gtid.as_ref());
                    }
                }
            }
            let _ = self.commit_pending_gtid(position);
            self.clear_active_tx_buffer();
            self.in_tx = false;
            self.current_xa_xid = None;
            if next_log_pos > 0 {
                position.pos = next_log_pos;
            }
            let emit_pos = self.safe_checkpoint_position(position);
            let bytes = std::mem::take(&mut self.bytes_since_advance);
            return Ok(BinlogTxAction::with_message(
                BinlogMessage::PositionAdvanced {
                    position: emit_pos,
                    event_ts_ms: opt_event_ts_ms,
                    bytes_read: bytes,
                },
                true,
            ));
        }

        // Ignore temporary-table DDL (`CREATE/DROP/ALTER/TRUNCATE [/*!40005 TEMPORARY */] TABLE ...`)
        // without clearing `table_maps` or terminating an active transaction.
        if is_temporary_table_ddl(&query) {
            if !self.in_tx {
                let _ = self.commit_pending_gtid(position);
                self.tx_start_pos = None;
                if next_log_pos > 0 {
                    position.pos = next_log_pos;
                }
                let emit_pos = self.safe_checkpoint_position(position);
                let bytes = std::mem::take(&mut self.bytes_since_advance);
                return Ok(BinlogTxAction::with_message(
                    BinlogMessage::PositionAdvanced {
                        position: emit_pos,
                        event_ts_ms: opt_event_ts_ms,
                        bytes_read: bytes,
                    },
                    false,
                ));
            }
            return Ok(BinlogTxAction::empty(false));
        }

        // CDC-P1-5: Statement-based DML inside a transaction indicates binlog_format=STATEMENT/MIXED;
        // fail fast instead of silently clearing buffered row changes and losing rows.
        if self.in_tx && matches!(w1.as_str(), "INSERT" | "UPDATE" | "DELETE" | "REPLACE" | "LOAD")
        {
            return Err(anyhow!(
                "FATAL_POLICY_ERROR: 检测到基于语句的 DML QueryEvent ({}) 出现在事务中 (pos={}:{})，源 MySQL 可能使用了 binlog_format=STATEMENT/MIXED，请切换为 binlog_format=ROW 以防丢数据",
                w1,
                position.file,
                next_log_pos
            ));
        }

        // Permanent autocommit DDL statement
        if self.tx_streaming_active && self.tx_streamed_chunks > 0 {
            let start = self.tx_start_pos.as_ref().unwrap_or(position);
            return Err(anyhow!(
                "FATAL_POLICY_ERROR: MySQL binlog 超大事务已进入流式直推模式（已下推 {} 批 / {} 行，start={}:{}, cur={}:{}），却在未收到 COMMIT/XID 前遇到非临时 DDL ({})，拒绝静默丢弃尾批数据",
                self.tx_streamed_chunks,
                self.tx_streamed_rows,
                start.file,
                start.pos,
                position.file,
                next_log_pos,
                w1
            ));
        }
        let tx_gtid = self.commit_pending_gtid(position);
        self.clear_active_tx_buffer();
        self.in_tx = false;
        self.current_xa_xid = None;
        if next_log_pos > 0 {
            position.pos = next_log_pos;
        }
        let emit_pos = self.safe_checkpoint_position(position);
        Ok(BinlogTxAction::with_message(
            BinlogMessage::Ddl {
                schema,
                sql: query,
                event_ts_ms,
                position: emit_pos,
                tx_gtid,
            },
            true,
        ))
    }
}
