use super::gtid::merge_single_gtid;
use super::BinlogMessage;
use anyhow::{anyhow, Result};
use std::collections::HashMap;
use tracing::warn;
use rustcdc_protocol::{BinlogPosition, CellValue, ChangeEvent, RowRecord};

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

/// Default memory ceiling (256 MiB) for buffered uncommitted transaction + prepared XA events.
pub const MAX_TX_BUFFER_BYTES: usize = 256 * 1024 * 1024;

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
                .trim_start()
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

#[derive(Debug, Clone)]
pub(crate) struct BinlogTxAction {
    pub message: Option<BinlogMessage>,
    pub clear_table_maps: bool,
}

#[derive(Debug, Clone)]
struct PreparedXaTx {
    seq: u64,
    prepare_start_pos: BinlogPosition,
    prepare_gtid: Option<(String, u64)>,
    events: Vec<ChangeEvent>,
    bytes: usize,
}

/// Stateful per-transaction / XA-transaction accumulator for MySQL Binlog events (CORE-P0-01/02/04/07/08).
/// Buffers `RowsEvent` changes until `XidEvent` / `COMMIT` / `XA COMMIT`, discards on `ROLLBACK` /
/// `XA ROLLBACK`, truncates on `ROLLBACK TO SAVEPOINT`, pins emitted checkpoints while any
/// `XA_PREPARE` transaction remains uncommitted, and enforces `max_tx_buffer_bytes` against OOM.
pub(crate) struct BinlogTxAccumulator {
    pub use_gtid: bool,
    pub in_tx: bool,
    pub pending_gtid: Option<(String, u64)>,
    pub bytes_since_advance: u64,
    tx_start_pos: Option<BinlogPosition>,
    tx_buffer: Vec<ChangeEvent>,
    tx_buffer_bytes: usize,
    pub(super) tx_savepoints: Vec<(String, usize)>,
    current_xa_xid: Option<XaXidKey>,
    xa_prepared_seq: u64,
    xa_prepared_txs: HashMap<XaXidKey, PreparedXaTx>,
    xa_prepared_bytes: usize,
    max_tx_buffer_bytes: usize,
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
            tx_savepoints: Vec::new(),
            current_xa_xid: None,
            xa_prepared_seq: 0,
            xa_prepared_txs: HashMap::new(),
            xa_prepared_bytes: 0,
            max_tx_buffer_bytes: MAX_TX_BUFFER_BYTES,
        }
    }

    #[cfg(test)]
    pub(crate) fn with_max_tx_buffer_bytes(mut self, max_bytes: usize) -> Self {
        self.max_tx_buffer_bytes = max_bytes;
        self
    }

    fn capture_tx_start(&mut self, position: &BinlogPosition) {
        if self.tx_start_pos.is_none() {
            self.tx_start_pos = Some(position.clone());
        }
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

    pub(crate) fn push_change(
        &mut self,
        ev: ChangeEvent,
        position: &BinlogPosition,
    ) -> Result<()> {
        self.capture_tx_start(position);
        let ev_bytes = estimate_change_event_bytes(&ev);
        let total = self
            .tx_buffer_bytes
            .saturating_add(self.xa_prepared_bytes)
            .saturating_add(ev_bytes);
        if total > self.max_tx_buffer_bytes {
            return Err(anyhow!(
                "FATAL_POLICY_ERROR: MySQL binlog 事务内存缓冲超过上限 ({} > {} bytes, pending_xa={})，拒绝继续缓冲以防 OOM（请拆分超大事务或及时提交悬挂 XA 事务）",
                total,
                self.max_tx_buffer_bytes,
                self.xa_prepared_txs.len()
            ));
        }
        self.in_tx = true;
        self.tx_buffer_bytes = self.tx_buffer_bytes.saturating_add(ev_bytes);
        self.tx_buffer.push(ev);
        Ok(())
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
        self.tx_savepoints.clear();
        self.tx_start_pos = None;
    }

    pub(crate) fn on_xid(
        &mut self,
        position: &mut BinlogPosition,
        next_log_pos: u64,
        opt_event_ts_ms: Option<i64>,
    ) -> BinlogTxAction {
        let tx_gtid = self.commit_pending_gtid(position);
        self.in_tx = false;
        self.current_xa_xid = None;
        self.tx_savepoints.clear();
        self.tx_start_pos = None;
        self.tx_buffer_bytes = 0;
        if next_log_pos > 0 {
            position.pos = next_log_pos;
        }
        let emit_pos = self.safe_checkpoint_position(position);
        let bytes = std::mem::take(&mut self.bytes_since_advance);
        let events = std::mem::take(&mut self.tx_buffer);
        let message = if !events.is_empty() {
            Some(BinlogMessage::Transaction {
                events,
                position: emit_pos,
                tx_gtid,
                event_ts_ms: opt_event_ts_ms,
                bytes_read: bytes,
            })
        } else {
            Some(BinlogMessage::PositionAdvanced {
                position: emit_pos,
                event_ts_ms: opt_event_ts_ms,
                bytes_read: bytes,
            })
        };
        BinlogTxAction {
            message,
            clear_table_maps: true,
        }
    }

    fn buffer_xa_prepare_events(
        &mut self,
        xid_key: Option<XaXidKey>,
        one_phase: bool,
        position: &mut BinlogPosition,
        next_log_pos: u64,
        opt_event_ts_ms: Option<i64>,
    ) -> BinlogTxAction {
        let start_pos = self.tx_start_pos.take().unwrap_or_else(|| position.clone());
        let events = std::mem::take(&mut self.tx_buffer);
        let ev_bytes = std::mem::take(&mut self.tx_buffer_bytes);
        self.in_tx = false;
        self.current_xa_xid = None;
        self.tx_savepoints.clear();
        let bytes = std::mem::take(&mut self.bytes_since_advance);

        if one_phase {
            let tx_gtid = self.commit_pending_gtid(position);
            if next_log_pos > 0 {
                position.pos = next_log_pos;
            }
            let emit_pos = self.safe_checkpoint_position(position);
            let message = if !events.is_empty() {
                Some(BinlogMessage::Transaction {
                    events,
                    position: emit_pos,
                    tx_gtid,
                    event_ts_ms: opt_event_ts_ms,
                    bytes_read: bytes,
                })
            } else {
                Some(BinlogMessage::PositionAdvanced {
                    position: emit_pos,
                    event_ts_ms: opt_event_ts_ms,
                    bytes_read: bytes,
                })
            };
            return BinlogTxAction {
                message,
                clear_table_maps: true,
            };
        }

        if !events.is_empty() {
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
                        bytes: ev_bytes,
                    },
                ) {
                    self.xa_prepared_bytes = self.xa_prepared_bytes.saturating_sub(old.bytes);
                }
                self.xa_prepared_bytes = self.xa_prepared_bytes.saturating_add(ev_bytes);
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
        BinlogTxAction {
            message: Some(BinlogMessage::PositionAdvanced {
                position: emit_pos,
                event_ts_ms: opt_event_ts_ms,
                bytes_read: bytes,
            }),
            clear_table_maps: true,
        }
    }

    pub(crate) fn on_xa_prepare(
        &mut self,
        raw_payload: &[u8],
        position: &mut BinlogPosition,
        next_log_pos: u64,
        opt_event_ts_ms: Option<i64>,
    ) -> Result<BinlogTxAction> {
        let (one_phase, xid_key) = parse_xa_prepare_payload(raw_payload)?;
        Ok(self.buffer_xa_prepare_events(
            Some(xid_key),
            one_phase,
            position,
            next_log_pos,
            opt_event_ts_ms,
        ))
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
            return Ok(BinlogTxAction {
                message: None,
                clear_table_maps: false,
            });
        };
        let w1 = w1_raw.to_ascii_uppercase();
        let w2_pair = next_sql_word(rest1);
        let w2 = w2_pair.map(|(w, _)| w.to_ascii_uppercase());

        if w1 == "BEGIN" && rest1.is_empty() {
            self.capture_tx_start(position);
            self.in_tx = true;
            self.tx_buffer.clear();
            self.tx_buffer_bytes = 0;
            self.tx_savepoints.clear();
            self.current_xa_xid = None;
            return Ok(BinlogTxAction {
                message: None,
                clear_table_maps: false,
            });
        }
        if w1 == "XA" && w2.as_deref() == Some("START") {
            let after_start = w2_pair.map(|(_, r)| r).unwrap_or("");
            self.capture_tx_start(position);
            self.in_tx = true;
            self.tx_buffer.clear();
            self.tx_buffer_bytes = 0;
            self.tx_savepoints.clear();
            self.current_xa_xid = parse_xa_query_xid(after_start);
            return Ok(BinlogTxAction {
                message: None,
                clear_table_maps: false,
            });
        }
        if w1 == "SAVEPOINT" {
            let sp_name = rest1.trim().trim_matches('`').to_ascii_lowercase();
            if !sp_name.is_empty() {
                self.tx_savepoints.retain(|(n, _)| n != &sp_name);
                self.tx_savepoints.push((sp_name, self.tx_buffer.len()));
            }
            return Ok(BinlogTxAction {
                message: None,
                clear_table_maps: false,
            });
        }
        if w1 == "RELEASE" && w2.as_deref() == Some("SAVEPOINT") {
            let sp_name = w2_pair
                .map(|(_, r)| r)
                .unwrap_or("")
                .trim()
                .trim_matches('`')
                .to_ascii_lowercase();
            if let Some(pos_idx) = self.tx_savepoints.iter().rposition(|(n, _)| n == &sp_name) {
                self.tx_savepoints.truncate(pos_idx);
            }
            return Ok(BinlogTxAction {
                message: None,
                clear_table_maps: false,
            });
        }
        if w1 == "ROLLBACK" && w2.as_deref() == Some("TO") {
            let after_to = w2_pair.map(|(_, r)| r).unwrap_or("");
            let sp_raw = match next_sql_word(after_to) {
                Some((kw, rest_sp)) if kw.eq_ignore_ascii_case("SAVEPOINT") => rest_sp,
                _ => after_to,
            };
            let sp_name = sp_raw.trim().trim_matches('`').to_ascii_lowercase();
            if let Some(pos_idx) = self.tx_savepoints.iter().rposition(|(n, _)| n == &sp_name) {
                let saved_len = self.tx_savepoints[pos_idx].1;
                if saved_len < self.tx_buffer.len() {
                    let removed_bytes: usize = self.tx_buffer[saved_len..]
                        .iter()
                        .map(estimate_change_event_bytes)
                        .sum();
                    self.tx_buffer.truncate(saved_len);
                    self.tx_buffer_bytes = self.tx_buffer_bytes.saturating_sub(removed_bytes);
                }
                // Discard nested savepoints established after `sp_name` (CDC-P1-5)
                self.tx_savepoints.truncate(pos_idx + 1);
            }
            return Ok(BinlogTxAction {
                message: None,
                clear_table_maps: false,
            });
        }
        if w1 == "XA" && w2.as_deref() == Some("END") {
            if self.current_xa_xid.is_none() {
                let after_end = w2_pair.map(|(_, r)| r).unwrap_or("");
                self.current_xa_xid = parse_xa_query_xid(after_end);
            }
            return Ok(BinlogTxAction {
                message: None,
                clear_table_maps: false,
            });
        }
        if w1 == "XA" && w2.as_deref() == Some("PREPARE") {
            let after_prep = w2_pair.map(|(_, r)| r).unwrap_or("");
            let xid_key = parse_xa_query_xid(after_prep).or_else(|| self.current_xa_xid.clone());
            return Ok(self.buffer_xa_prepare_events(
                xid_key,
                false,
                position,
                next_log_pos,
                opt_event_ts_ms,
            ));
        }
        if (w1 == "COMMIT" && rest1.is_empty()) || (w1 == "XA" && w2.as_deref() == Some("COMMIT")) {
            let is_xa = w1 == "XA";
            let (events, deferred_gtid) = if is_xa {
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
                        (prep.events, prep.prepare_gtid)
                    }
                    None => {
                        let evs = std::mem::take(&mut self.tx_buffer);
                        self.tx_buffer_bytes = 0;
                        self.tx_start_pos = None;
                        if evs.is_empty() {
                            warn!(
                                "MySQL binlog XA COMMIT received for unknown/unbuffered XID {:?} at {}:{} (table may be out-of-scope or stream started after XA PREPARE)",
                                xid_key, position.file, next_log_pos
                            );
                        }
                        (evs, None)
                    }
                }
            } else {
                let evs = std::mem::take(&mut self.tx_buffer);
                self.tx_buffer_bytes = 0;
                self.tx_start_pos = None;
                (evs, None)
            };
            self.merge_gtid_into_pos(position, deferred_gtid.as_ref());
            let tx_gtid = self.commit_pending_gtid(position);
            self.in_tx = false;
            self.current_xa_xid = None;
            self.tx_savepoints.clear();
            if next_log_pos > 0 {
                position.pos = next_log_pos;
            }
            let emit_pos = self.safe_checkpoint_position(position);
            let bytes = std::mem::take(&mut self.bytes_since_advance);
            let message = if !events.is_empty() {
                Some(BinlogMessage::Transaction {
                    events,
                    position: emit_pos,
                    tx_gtid,
                    event_ts_ms: opt_event_ts_ms,
                    bytes_read: bytes,
                })
            } else {
                Some(BinlogMessage::PositionAdvanced {
                    position: emit_pos,
                    event_ts_ms: opt_event_ts_ms,
                    bytes_read: bytes,
                })
            };
            return Ok(BinlogTxAction {
                message,
                clear_table_maps: true,
            });
        }
        if (w1 == "ROLLBACK" && rest1.is_empty())
            || (w1 == "XA" && w2.as_deref() == Some("ROLLBACK"))
        {
            // Merge deferred XA PREPARE GTID (if any) and the rollback GTID so reconnect never
            // replays them, while discarding all buffered events so zero dirty writes reach target.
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
            return Ok(BinlogTxAction {
                message: Some(BinlogMessage::PositionAdvanced {
                    position: emit_pos,
                    event_ts_ms: opt_event_ts_ms,
                    bytes_read: bytes,
                }),
                clear_table_maps: true,
            });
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
                return Ok(BinlogTxAction {
                    message: Some(BinlogMessage::PositionAdvanced {
                        position: emit_pos,
                        event_ts_ms: opt_event_ts_ms,
                        bytes_read: bytes,
                    }),
                    clear_table_maps: false,
                });
            }
            return Ok(BinlogTxAction {
                message: None,
                clear_table_maps: false,
            });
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
        let tx_gtid = self.commit_pending_gtid(position);
        self.clear_active_tx_buffer();
        self.in_tx = false;
        self.current_xa_xid = None;
        if next_log_pos > 0 {
            position.pos = next_log_pos;
        }
        let emit_pos = self.safe_checkpoint_position(position);
        Ok(BinlogTxAction {
            message: Some(BinlogMessage::Ddl {
                schema,
                sql: query,
                event_ts_ms,
                position: emit_pos,
                tx_gtid,
            }),
            clear_table_maps: true,
        })
    }
}
