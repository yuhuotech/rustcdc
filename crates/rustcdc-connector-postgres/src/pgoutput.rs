//! Pure-Rust PostgreSQL `pgoutput` logical replication binary protocol decoder
//! and crash-safe `peek -> downstream flush -> advance` slot consumer.

use anyhow::{anyhow, Context, Result};
use chrono::{DateTime, SecondsFormat, Utc};
use serde_json::{json, Value as JsonValue};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::time::Duration;
use tokio::sync::watch;
use tracing::{info, warn};
use rustcdc_connector_api::{CatalogClient, StreamCallback, StreamMessage};
use rustcdc_protocol::{CellValue, ChangeEvent, DmlOp, EngineType, ResourceId, RowRecord};

use crate::client::PostgresConnector;
use crate::types::{escape_pg_ident, normalize_pg_timestamptz_offset};

/// PostgreSQL epoch: 2000-01-01T00:00:00Z in Unix microseconds.
const PG_EPOCH_UNIX_US: i64 = 946_684_800_000_000;

pub(crate) const PG_SLOT_LOOKUP_SQL: &str = "\
SELECT confirmed_flush_lsn::text, restart_lsn::text \
FROM pg_replication_slots \
WHERE slot_name = $1 AND database = current_database() AND slot_type = 'logical'";

pub(crate) const PGOUTPUT_SESSION_INIT_SQL: &str =
    "SET bytea_output = 'hex'; SET DateStyle = 'ISO, MDY';";

const DEFAULT_MAX_CHANGES_PER_PEEK: i32 = 4096;
const MAX_EXPANDED_PEEK_CHANGES: i32 = 1_048_576;

pub fn format_pg_lsn(lsn: u64) -> String {
    format!("{:X}/{:X}", lsn >> 32, lsn & 0xFFFF_FFFF)
}

pub fn parse_pg_lsn(raw: &str) -> Option<u64> {
    let (hi_s, lo_s) = raw.trim().split_once('/')?;
    let hi = u32::from_str_radix(hi_s, 16).ok()?;
    let lo = u32::from_str_radix(lo_s, 16).ok()?;
    Some(((hi as u64) << 32) | (lo as u64))
}

pub(crate) fn resolve_commit_lsn(row_lsn: &str, end_lsn: u64) -> String {
    match (parse_pg_lsn(row_lsn), end_lsn != 0) {
        (Some(row_val), true) => format_pg_lsn(row_val.max(end_lsn)),
        (None, true) => format_pg_lsn(end_lsn),
        (_, false) => row_lsn.to_string(),
    }
}

pub(crate) fn format_pgoutput_publication_names(pub_name: &str) -> String {
    escape_pg_ident(pub_name)
}

pub(crate) fn find_missing_publication_tables(
    resources: &[(String, String)],
    existing_pub_tables: &[(String, String)],
) -> Vec<(String, String)> {
    let existing: HashSet<(String, String)> = existing_pub_tables
        .iter()
        .map(|(s, t)| (s.to_ascii_lowercase(), t.to_ascii_lowercase()))
        .collect();
    resources
        .iter()
        .filter(|(s, t)| !existing.contains(&(s.to_ascii_lowercase(), t.to_ascii_lowercase())))
        .cloned()
        .collect()
}

pub(crate) fn build_alter_publication_add_tables_sql(
    pub_name: &str,
    missing: &[(String, String)],
) -> Option<String> {
    if missing.is_empty() {
        return None;
    }
    let tbl_list: Vec<String> = missing
        .iter()
        .map(|(s, t)| format!("{}.{}", escape_pg_ident(s), escape_pg_ident(t)))
        .collect();
    Some(format!(
        "ALTER PUBLICATION {} ADD TABLE {}",
        escape_pg_ident(pub_name),
        tbl_list.join(", ")
    ))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PgOutputColumn {
    pub flags: u8,
    pub name: String,
    pub type_oid: u32,
    pub type_mod: i32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PgOutputRelation {
    pub rel_id: u32,
    pub namespace: String,
    pub name: String,
    pub replica_identity: u8,
    pub columns: Vec<PgOutputColumn>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum PgTupleField {
    Null,
    UnchangedToast,
    Text(String),
}

#[derive(Debug, Clone, PartialEq)]
pub enum PgOutputMessage {
    Begin {
        final_lsn: u64,
        commit_ts_ms: i64,
        xid: u32,
    },
    Commit {
        flags: u8,
        commit_lsn: u64,
        end_lsn: u64,
        commit_ts_ms: i64,
    },
    Relation(PgOutputRelation),
    Insert {
        rel_id: u32,
        new_tuple: Vec<PgTupleField>,
    },
    Update {
        rel_id: u32,
        old_tuple: Option<Vec<PgTupleField>>,
        old_is_key_only: bool,
        new_tuple: Vec<PgTupleField>,
    },
    Delete {
        rel_id: u32,
        old_tuple: Vec<PgTupleField>,
    },
    Truncate {
        rel_ids: Vec<u32>,
    },
    Other(u8),
}

struct Cursor<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Cursor<'a> {
    fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    fn read_u8(&mut self) -> Result<u8> {
        if self.pos >= self.buf.len() {
            return Err(anyhow!("unexpected EOF reading u8 in pgoutput frame"));
        }
        let b = self.buf[self.pos];
        self.pos += 1;
        Ok(b)
    }

    fn read_i16(&mut self) -> Result<i16> {
        let b = self.read_exact(2)?;
        Ok(i16::from_be_bytes([b[0], b[1]]))
    }

    fn read_u16(&mut self) -> Result<u16> {
        let b = self.read_exact(2)?;
        Ok(u16::from_be_bytes([b[0], b[1]]))
    }

    fn read_i32(&mut self) -> Result<i32> {
        let b = self.read_exact(4)?;
        Ok(i32::from_be_bytes([b[0], b[1], b[2], b[3]]))
    }

    fn read_u32(&mut self) -> Result<u32> {
        let b = self.read_exact(4)?;
        Ok(u32::from_be_bytes([b[0], b[1], b[2], b[3]]))
    }

    fn read_i64(&mut self) -> Result<i64> {
        let b = self.read_exact(8)?;
        Ok(i64::from_be_bytes([
            b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
        ]))
    }

    fn read_u64(&mut self) -> Result<u64> {
        let b = self.read_exact(8)?;
        Ok(u64::from_be_bytes([
            b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
        ]))
    }

    fn remaining(&self) -> usize {
        self.buf.len().saturating_sub(self.pos)
    }

    fn read_exact(&mut self, len: usize) -> Result<&'a [u8]> {
        if len > self.remaining() {
            return Err(anyhow!(
                "unexpected EOF reading {} bytes at offset {} (len={})",
                len,
                self.pos,
                self.buf.len()
            ));
        }
        let s = &self.buf[self.pos..self.pos + len];
        self.pos += len;
        Ok(s)
    }

    fn read_cstr(&mut self) -> Result<String> {
        let start = self.pos;
        while self.pos < self.buf.len() && self.buf[self.pos] != 0 {
            self.pos += 1;
        }
        if self.pos >= self.buf.len() {
            return Err(anyhow!("unterminated C string in pgoutput frame"));
        }
        let s = String::from_utf8_lossy(&self.buf[start..self.pos]).to_string();
        self.pos += 1; // skip NUL
        Ok(s)
    }

    fn read_tuple_data(&mut self) -> Result<Vec<PgTupleField>> {
        let ncols = self.read_u16()? as usize;
        if ncols > self.remaining() {
            return Err(anyhow!(
                "truncated pgoutput tuple: declares {} columns but only {} bytes remain",
                ncols,
                self.remaining()
            ));
        }
        let mut out = Vec::with_capacity(ncols);
        for _ in 0..ncols {
            match self.read_u8()? {
                b'n' => out.push(PgTupleField::Null),
                b'u' => out.push(PgTupleField::UnchangedToast),
                b't' => {
                    let len = self.read_i32()?;
                    if len < 0 {
                        return Err(anyhow!("negative pgoutput text length: {}", len));
                    }
                    let raw = self.read_exact(len as usize)?;
                    out.push(PgTupleField::Text(
                        String::from_utf8_lossy(raw).to_string(),
                    ));
                }
                other => {
                    return Err(anyhow!(
                        "unsupported pgoutput tuple field tag: 0x{:02x}",
                        other
                    ));
                }
            }
        }
        Ok(out)
    }
}

fn pg_ts_us_to_unix_ms(pg_us: i64) -> i64 {
    pg_us.saturating_add(PG_EPOCH_UNIX_US) / 1000
}

/// Decodes a single PostgreSQL `pgoutput` logical replication binary message (proto_version = 1).
pub fn decode_pgoutput_message(data: &[u8]) -> Result<PgOutputMessage> {
    if data.is_empty() {
        return Err(anyhow!("empty pgoutput message"));
    }
    let mut cur = Cursor::new(data);
    let tag = cur.read_u8()?;
    match tag {
        b'B' => {
            let final_lsn = cur.read_u64()?;
            let commit_ts = cur.read_i64()?;
            let xid = cur.read_u32()?;
            Ok(PgOutputMessage::Begin {
                final_lsn,
                commit_ts_ms: pg_ts_us_to_unix_ms(commit_ts),
                xid,
            })
        }
        b'C' => {
            let flags = cur.read_u8()?;
            let commit_lsn = cur.read_u64()?;
            let end_lsn = cur.read_u64()?;
            let commit_ts = cur.read_i64()?;
            Ok(PgOutputMessage::Commit {
                flags,
                commit_lsn,
                end_lsn,
                commit_ts_ms: pg_ts_us_to_unix_ms(commit_ts),
            })
        }
        b'R' => {
            let rel_id = cur.read_u32()?;
            let namespace = cur.read_cstr()?;
            let name = cur.read_cstr()?;
            let replica_identity = cur.read_u8()?;
            let ncols = cur.read_i16()?.max(0) as usize;
            let mut columns = Vec::with_capacity(ncols);
            for _ in 0..ncols {
                let flags = cur.read_u8()?;
                let col_name = cur.read_cstr()?;
                let type_oid = cur.read_u32()?;
                let type_mod = cur.read_i32()?;
                columns.push(PgOutputColumn {
                    flags,
                    name: col_name,
                    type_oid,
                    type_mod,
                });
            }
            Ok(PgOutputMessage::Relation(PgOutputRelation {
                rel_id,
                namespace,
                name,
                replica_identity,
                columns,
            }))
        }
        b'I' => {
            let rel_id = cur.read_u32()?;
            let marker = cur.read_u8()?;
            if marker != b'N' {
                return Err(anyhow!("expected 'N' tuple marker in Insert, got {}", marker));
            }
            let new_tuple = cur.read_tuple_data()?;
            Ok(PgOutputMessage::Insert { rel_id, new_tuple })
        }
        b'U' => {
            let rel_id = cur.read_u32()?;
            let marker = cur.read_u8()?;
            let (old_tuple, old_is_key_only, new_tuple) = match marker {
                b'K' => {
                    let old = cur.read_tuple_data()?;
                    let next = cur.read_u8()?;
                    if next != b'N' {
                        return Err(anyhow!(
                            "expected 'N' after old key tuple in Update, got {}",
                            next
                        ));
                    }
                    (Some(old), true, cur.read_tuple_data()?)
                }
                b'O' => {
                    let old = cur.read_tuple_data()?;
                    let next = cur.read_u8()?;
                    if next != b'N' {
                        return Err(anyhow!(
                            "expected 'N' after old tuple in Update, got {}",
                            next
                        ));
                    }
                    (Some(old), false, cur.read_tuple_data()?)
                }
                b'N' => (None, false, cur.read_tuple_data()?),
                other => {
                    return Err(anyhow!("unexpected marker in Update: 0x{:02x}", other));
                }
            };
            Ok(PgOutputMessage::Update {
                rel_id,
                old_tuple,
                old_is_key_only,
                new_tuple,
            })
        }
        b'D' => {
            let rel_id = cur.read_u32()?;
            let marker = cur.read_u8()?;
            if marker != b'K' && marker != b'O' {
                return Err(anyhow!("expected 'K' or 'O' in Delete, got 0x{:02x}", marker));
            }
            let old_tuple = cur.read_tuple_data()?;
            Ok(PgOutputMessage::Delete { rel_id, old_tuple })
        }
        b'T' => {
            let nrels = cur.read_u32()? as usize;
            let _options = cur.read_u8()?;
            let needed = nrels
                .checked_mul(4)
                .ok_or_else(|| anyhow!("pgoutput Truncate nrels overflow: {}", nrels))?;
            if needed > cur.remaining() {
                return Err(anyhow!(
                    "truncated pgoutput Truncate frame: declares {} relations ({} bytes) but only {} bytes remain",
                    nrels,
                    needed,
                    cur.remaining()
                ));
            }
            let mut rel_ids = Vec::with_capacity(nrels);
            for _ in 0..nrels {
                rel_ids.push(cur.read_u32()?);
            }
            Ok(PgOutputMessage::Truncate { rel_ids })
        }
        other => Ok(PgOutputMessage::Other(other)),
    }
}

/// Converts a `pgoutput` text value into a typed `CellValue` based on PostgreSQL `type_oid`.
pub fn pgoutput_text_to_cell(type_oid: u32, text: &str) -> CellValue {
    match type_oid {
        16 => {
            // BOOL
            CellValue::Bool(matches!(text, "t" | "true" | "TRUE" | "1"))
        }
        20 | 21 | 23 => {
            // INT8 / INT2 / INT4
            text.parse::<i64>()
                .map(CellValue::Int)
                .unwrap_or_else(|_| CellValue::String(text.to_string()))
        }
        26 => {
            // OID (unsigned 32-bit object identifier)
            text.parse::<u64>()
                .map(CellValue::UInt)
                .unwrap_or_else(|_| CellValue::String(text.to_string()))
        }
        700 | 701 => {
            // FLOAT4 / FLOAT8
            text.parse::<f64>()
                .map(CellValue::Float)
                .unwrap_or_else(|_| CellValue::String(text.to_string()))
        }
        1700 => CellValue::Decimal(text.to_string()),
        114 | 3802 => {
            // JSON / JSONB
            serde_json::from_str::<JsonValue>(text)
                .map(CellValue::Json)
                .unwrap_or_else(|_| CellValue::String(text.to_string()))
        }
        17 => {
            // BYTEA: prefer hex format ("\xdeadbeef"), falling back to PostgreSQL escape format.
            if let Some(hex_str) = text.strip_prefix("\\x").or_else(|| text.strip_prefix("\\X")) {
                if let Ok(bytes) = decode_hex_bytes(hex_str) {
                    return CellValue::Bytes(bytes);
                }
            }
            CellValue::Bytes(decode_pg_bytea_escape(text))
        }
        1082 | 1114 => {
            // DATE / TIMESTAMP (without time zone)
            CellValue::String(text.to_string())
        }
        1184 => {
            // TIMESTAMPTZ: normalize PG short offsets (+00 / +08) and preserve explicit +00:00 UTC offset
            // matching `decode_pg_timestamptz_binary`.
            let trimmed = text.trim();
            if trimmed.eq_ignore_ascii_case("infinity") {
                CellValue::String("infinity".to_string())
            } else if trimmed.eq_ignore_ascii_case("-infinity") {
                CellValue::String("-infinity".to_string())
            } else {
                let norm = normalize_pg_timestamptz_offset(trimmed);
                if let Ok(dt) = DateTime::parse_from_rfc3339(&norm) {
                    CellValue::String(
                        dt.with_timezone(&Utc)
                            .to_rfc3339_opts(SecondsFormat::Micros, false),
                    )
                } else {
                    CellValue::String(text.to_string())
                }
            }
        }
        _ => CellValue::String(text.to_string()),
    }
}

fn decode_hex_bytes(hex: &str) -> Result<Vec<u8>> {
    if !hex.len().is_multiple_of(2) {
        return Err(anyhow!("odd hex length"));
    }
    let mut out = Vec::with_capacity(hex.len() / 2);
    let b = hex.as_bytes();
    for i in (0..b.len()).step_by(2) {
        let hi = (b[i] as char).to_digit(16).ok_or_else(|| anyhow!("bad hex"))?;
        let lo = (b[i + 1] as char).to_digit(16).ok_or_else(|| anyhow!("bad hex"))?;
        out.push(((hi << 4) | lo) as u8);
    }
    Ok(out)
}

/// Decodes PostgreSQL `bytea_output = 'escape'` text (`\\` and `\ooo` octal sequences) into raw bytes.
pub(crate) fn decode_pg_bytea_escape(input: &str) -> Vec<u8> {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'\\' && i + 1 < bytes.len() {
            if bytes[i + 1] == b'\\' {
                out.push(b'\\');
                i += 2;
                continue;
            }
            if i + 3 < bytes.len()
                && (b'0'..=b'3').contains(&bytes[i + 1])
                && (b'0'..=b'7').contains(&bytes[i + 2])
                && (b'0'..=b'7').contains(&bytes[i + 3])
            {
                let val = ((bytes[i + 1] - b'0') << 6)
                    | ((bytes[i + 2] - b'0') << 3)
                    | (bytes[i + 3] - b'0');
                out.push(val);
                i += 4;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    out
}

pub fn tuple_to_row_record(
    rel: &PgOutputRelation,
    tuple: &[PgTupleField],
    fallback_old: Option<&[PgTupleField]>,
) -> RowRecord {
    let mut columns = Vec::with_capacity(rel.columns.len());
    let mut values = Vec::with_capacity(rel.columns.len());
    for (idx, col) in rel.columns.iter().enumerate() {
        let field = tuple.get(idx).unwrap_or(&PgTupleField::Null);
        let cell = match field {
            PgTupleField::Null => CellValue::Null,
            PgTupleField::Text(s) => pgoutput_text_to_cell(col.type_oid, s),
            PgTupleField::UnchangedToast => {
                // Preserve previous column value only if PostgreSQL sent a full old tuple (`b'O'`).
                // Otherwise OMIT the column so downstream UPDATE never overwrites TOAST data with NULL.
                match fallback_old.and_then(|o| o.get(idx)) {
                    Some(PgTupleField::Text(s)) => pgoutput_text_to_cell(col.type_oid, s),
                    _ => continue,
                }
            }
        };
        columns.push(col.name.clone());
        values.push(cell);
    }
    RowRecord { columns, values }
}

pub(crate) fn has_unrecoverable_unchanged_toast(
    new_tuple: &[PgTupleField],
    fallback_old: Option<&[PgTupleField]>,
) -> bool {
    new_tuple.iter().enumerate().any(|(idx, field)| {
        matches!(field, PgTupleField::UnchangedToast)
            && !matches!(fallback_old.and_then(|o| o.get(idx)), Some(PgTupleField::Text(_)))
    })
}

pub(crate) fn key_columns_changed(
    rel: &PgOutputRelation,
    old_tuple: &[PgTupleField],
    new_tuple: &[PgTupleField],
    actual_pks: Option<&[String]>,
) -> bool {
    let is_full = rel.replica_identity == b'f';
    if is_full {
        // PostgreSQL sets LOGICALREP_IS_REPLICA_IDENTITY (flags & 1) on EVERY published column
        // under REPLICA IDENTITY FULL. Compare only verified table PK columns; if the table has
        // no PK, keep DmlOp::Update (with full before_row) rather than splitting every update.
        let Some(pks) = actual_pks.filter(|p| !p.is_empty()) else {
            return false;
        };
        for (idx, col) in rel.columns.iter().enumerate() {
            if !pks.iter().any(|pk| pk.eq_ignore_ascii_case(&col.name)) {
                continue;
            }
            let old_f = old_tuple.get(idx).unwrap_or(&PgTupleField::Null);
            let new_f = new_tuple.get(idx).unwrap_or(&PgTupleField::Null);
            if matches!(old_f, PgTupleField::UnchangedToast)
                || matches!(new_f, PgTupleField::UnchangedToast)
            {
                continue;
            }
            let old_cell = match old_f {
                PgTupleField::Text(s) => pgoutput_text_to_cell(col.type_oid, s),
                PgTupleField::Null => CellValue::Null,
                PgTupleField::UnchangedToast => continue,
            };
            let new_cell = match new_f {
                PgTupleField::Text(s) => pgoutput_text_to_cell(col.type_oid, s),
                PgTupleField::Null => CellValue::Null,
                PgTupleField::UnchangedToast => continue,
            };
            if old_cell != new_cell {
                return true;
            }
        }
        return false;
    }

    for (idx, col) in rel.columns.iter().enumerate() {
        if (col.flags & 1) == 0 {
            continue;
        }
        let old_f = old_tuple.get(idx).unwrap_or(&PgTupleField::Null);
        let new_f = new_tuple.get(idx).unwrap_or(&PgTupleField::Null);
        if matches!(old_f, PgTupleField::UnchangedToast)
            || matches!(new_f, PgTupleField::UnchangedToast)
        {
            continue;
        }
        let old_cell = match old_f {
            PgTupleField::Text(s) => pgoutput_text_to_cell(col.type_oid, s),
            PgTupleField::Null => CellValue::Null,
            PgTupleField::UnchangedToast => continue,
        };
        let new_cell = match new_f {
            PgTupleField::Text(s) => pgoutput_text_to_cell(col.type_oid, s),
            PgTupleField::Null => CellValue::Null,
            PgTupleField::UnchangedToast => continue,
        };
        if old_cell != new_cell {
            return true;
        }
    }
    false
}

/// Processes a single peeked batch of `(lsn, data)` pgoutput frames.
/// Buffers each transaction's events until `Commit` so partial/uncommitted transactions are never
/// emitted and `last_committed_lsn` advances ONLY on completed `Commit` boundaries.
pub(crate) async fn process_pgoutput_peek_batch(
    frames: Vec<(String, Vec<u8>)>,
    relations: &mut HashMap<u32, PgOutputRelation>,
    subscribed: &BTreeMap<(String, String), ResourceId>,
    subscribed_pks: &HashMap<(String, String), Vec<String>>,
    current_commit_ts_ms: &mut i64,
    on_message: &mut StreamCallback<'_>,
    stop_rx: &watch::Receiver<bool>,
) -> Result<Option<String>> {
    let mut last_committed_lsn: Option<String> = None;
    let mut pending_tx_messages: Vec<StreamMessage> = Vec::new();

    for (lsn, data) in frames {
        if *stop_rx.borrow() {
            break;
        }
        let msg = decode_pgoutput_message(&data)
            .with_context(|| format!("Failed to decode pgoutput message at lsn={}", lsn))?;
        let now_ms = Utc::now().timestamp_millis();
        match msg {
            PgOutputMessage::Begin { commit_ts_ms, .. } => {
                *current_commit_ts_ms = commit_ts_ms;
                pending_tx_messages.clear();
            }
            PgOutputMessage::Relation(rel) => {
                relations.insert(rel.rel_id, rel);
            }
            PgOutputMessage::Insert { rel_id, new_tuple } => {
                if let Some(rel) = relations.get(&rel_id) {
                    let key = (
                        rel.namespace.to_ascii_lowercase(),
                        rel.name.to_ascii_lowercase(),
                    );
                    if let Some(res) = subscribed.get(&key) {
                        let rec = tuple_to_row_record(rel, &new_tuple, None);
                        pending_tx_messages.push(StreamMessage::Change(ChangeEvent {
                            source_db: res.namespace.clone(),
                            source_table: res.name.clone(),
                            op: DmlOp::Insert,
                            row: rec,
                            before_row: None,
                            event_ts_ms: *current_commit_ts_ms,
                            read_ts_ms: now_ms,
                        }));
                    }
                }
            }
            PgOutputMessage::Update {
                rel_id,
                old_tuple,
                old_is_key_only,
                new_tuple,
            } => {
                if let Some(rel) = relations.get(&rel_id) {
                    let key = (
                        rel.namespace.to_ascii_lowercase(),
                        rel.name.to_ascii_lowercase(),
                    );
                    if let Some(res) = subscribed.get(&key) {
                        let fallback_old = if old_is_key_only {
                            None
                        } else {
                            old_tuple.as_deref()
                        };
                        let new_row = tuple_to_row_record(rel, &new_tuple, fallback_old);
                        if let Some(old) = old_tuple.as_deref() {
                            let actual_pks = subscribed_pks.get(&key).map(|v| v.as_slice());
                            if key_columns_changed(rel, old, &new_tuple, actual_pks) {
                                if has_unrecoverable_unchanged_toast(&new_tuple, fallback_old) {
                                    return Err(anyhow!(
                                        "FATAL_POLICY_ERROR: PostgreSQL 表 {}.{} 主键发生变更且包含未发送的 TOAST 列 (UnchangedToast)，无法在无完整旧行镜像时安全拆分为 Delete+Insert，请先执行 ALTER TABLE \"{}\".\"{}\" REPLICA IDENTITY FULL",
                                        rel.namespace,
                                        rel.name,
                                        rel.namespace.replace('"', "\"\""),
                                        rel.name.replace('"', "\"\"")
                                    ));
                                }
                                let old_key_row = tuple_to_row_record(rel, old, None);
                                pending_tx_messages.push(StreamMessage::Change(ChangeEvent {
                                    source_db: res.namespace.clone(),
                                    source_table: res.name.clone(),
                                    op: DmlOp::Delete,
                                    row: old_key_row,
                                    before_row: None,
                                    event_ts_ms: *current_commit_ts_ms,
                                    read_ts_ms: now_ms,
                                }));
                                pending_tx_messages.push(StreamMessage::Change(ChangeEvent {
                                    source_db: res.namespace.clone(),
                                    source_table: res.name.clone(),
                                    op: DmlOp::Insert,
                                    row: new_row,
                                    before_row: None,
                                    event_ts_ms: *current_commit_ts_ms,
                                    read_ts_ms: now_ms,
                                }));
                                continue;
                            }
                        }
                        // Only attach `before_row` when PostgreSQL sent a full pre-image (`b'O'`).
                        let before_row = if old_is_key_only {
                            None
                        } else {
                            old_tuple
                                .as_deref()
                                .map(|o| tuple_to_row_record(rel, o, None))
                        };
                        pending_tx_messages.push(StreamMessage::Change(ChangeEvent {
                            source_db: res.namespace.clone(),
                            source_table: res.name.clone(),
                            op: DmlOp::Update,
                            row: new_row,
                            before_row,
                            event_ts_ms: *current_commit_ts_ms,
                            read_ts_ms: now_ms,
                        }));
                    }
                }
            }
            PgOutputMessage::Delete { rel_id, old_tuple } => {
                if let Some(rel) = relations.get(&rel_id) {
                    let key = (
                        rel.namespace.to_ascii_lowercase(),
                        rel.name.to_ascii_lowercase(),
                    );
                    if let Some(res) = subscribed.get(&key) {
                        let rec = tuple_to_row_record(rel, &old_tuple, None);
                        pending_tx_messages.push(StreamMessage::Change(ChangeEvent {
                            source_db: res.namespace.clone(),
                            source_table: res.name.clone(),
                            op: DmlOp::Delete,
                            row: rec,
                            before_row: None,
                            event_ts_ms: *current_commit_ts_ms,
                            read_ts_ms: now_ms,
                        }));
                    }
                }
            }
            PgOutputMessage::Truncate { rel_ids } => {
                for rel_id in rel_ids {
                    if let Some(rel) = relations.get(&rel_id) {
                        let key = (
                            rel.namespace.to_ascii_lowercase(),
                            rel.name.to_ascii_lowercase(),
                        );
                        if let Some(res) = subscribed.get(&key) {
                            warn!(
                                "PostgreSQL logical replication received TRUNCATE on subscribed table {}.{} at lsn={}",
                                rel.namespace, rel.name, lsn
                            );
                            pending_tx_messages.push(StreamMessage::Dirty {
                                resource: res.clone(),
                                reason: format!(
                                    "TRUNCATE on subscribed PostgreSQL table {}.{} at lsn={} is not applied automatically by row-level pgoutput stream",
                                    rel.namespace, rel.name, lsn
                                ),
                                raw_sample: Some(json!({
                                    "op": "TRUNCATE",
                                    "schema": rel.namespace,
                                    "table": rel.name,
                                    "rel_id": rel_id,
                                    "lsn": lsn,
                                })),
                            });
                        }
                    } else {
                        warn!(
                            "PostgreSQL logical replication received TRUNCATE for unknown rel_id={} at lsn={}",
                            rel_id, lsn
                        );
                    }
                }
            }
            PgOutputMessage::Commit { end_lsn, .. } => {
                let mut completed_tx = true;
                for pending in pending_tx_messages.drain(..) {
                    if *stop_rx.borrow() {
                        completed_tx = false;
                        break;
                    }
                    on_message(pending).await?;
                }
                if !completed_tx {
                    break;
                }
                last_committed_lsn = Some(resolve_commit_lsn(&lsn, end_lsn));
            }
            PgOutputMessage::Other(_) => {}
        }
    }

    Ok(last_committed_lsn)
}

impl PostgresConnector {
    pub(crate) fn is_pgoutput_mode(&self) -> bool {
        self.ds
            .extra_config
            .get("cdc_mode")
            .and_then(|v| v.as_str())
            .is_some_and(|s| matches!(s.trim().to_ascii_lowercase().as_str(), "pgoutput" | "logical" | "logical_replication"))
            || self.ds.extra_config.contains_key("replication_slot")
    }

    fn pgoutput_config(&self) -> (String, String, bool, u64) {
        let slot_name = self
            .ds
            .extra_config
            .get("replication_slot")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("rustcdc_slot")
            .to_string();
        let pub_name = self
            .ds
            .extra_config
            .get("publication_name")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("rustcdc_pub")
            .to_string();
        let auto_create_slot = self
            .ds
            .extra_config
            .get("auto_create_slot")
            .and_then(|v| v.as_bool())
            .unwrap_or(true);
        let poll_ms = self
            .ds
            .extra_config
            .get("poll_interval_ms")
            .and_then(|v| v.as_u64())
            .unwrap_or(1000)
            .clamp(200, 30_000);
        (slot_name, pub_name, auto_create_slot, poll_ms)
    }

    pub(crate) fn resolve_replication_plugin(&self) -> String {
        if let Some(p) = self
            .ds
            .extra_config
            .get("replication_plugin")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            return p.to_string();
        }
        if self.ds.engine_type == EngineType::Kingbase {
            "syslogical_output".to_string()
        } else {
            "pgoutput".to_string()
        }
    }

    async fn query_current_wal_lsn(&self, client: &tokio_postgres::Client) -> Result<String> {
        if let Ok(row) = client
            .query_one("SELECT pg_current_wal_lsn()::text", &[])
            .await
        {
            return Ok(row.get(0));
        }
        if self.ds.engine_type == EngineType::Kingbase {
            let row = client
                .query_one("SELECT sys_current_wal_lsn()::text", &[])
                .await
                .context("Kingbase sys_current_wal_lsn() failed")?;
            return Ok(row.get(0));
        }
        Err(anyhow!("pg_current_wal_lsn() failed"))
    }

    async fn advance_logical_slot(
        &self,
        client: &tokio_postgres::Client,
        slot_name: &str,
        lsn: &str,
    ) -> Result<()> {
        match client
            .query_opt(
                "SELECT pg_replication_slot_advance($1, $2::pg_lsn)",
                &[&slot_name, &lsn],
            )
            .await
        {
            Ok(_) => Ok(()),
            Err(e) if self.ds.engine_type == EngineType::Kingbase => {
                client
                    .query_opt(
                        "SELECT sys_replication_slot_advance($1, $2::pg_lsn)",
                        &[&slot_name, &lsn],
                    )
                    .await
                    .with_context(|| {
                        format!(
                            "Kingbase sys_replication_slot_advance failed on slot '{}' (pg_err={})",
                            slot_name, e
                        )
                    })?;
                Ok(())
            }
            Err(e) => Err(anyhow::Error::from(e)).with_context(|| {
                format!(
                    "failed to advance replication slot '{}' to lsn {}",
                    slot_name, lsn
                )
            }),
        }
    }

    /// Ensures the PostgreSQL / KingbaseES publication and logical replication slot exist, returning the
    /// slot's anchored LSN (newly created slot LSN or existing `confirmed_flush_lsn` / current WAL LSN).
    async fn ensure_pgoutput_publication_and_slot(
        &self,
        client: &tokio_postgres::Client,
        resources: &[ResourceId],
        slot_name: &str,
        pub_name: &str,
        auto_create_slot: bool,
    ) -> Result<String> {
        if resources.is_empty() {
            return Err(anyhow!(
                "FATAL_POLICY_ERROR: cannot configure pgoutput publication '{}' with an empty resource list",
                pub_name
            ));
        }

        let subscribed_pairs: Vec<(String, String)> = resources
            .iter()
            .map(|r| (self.resolve_schema(r), r.name.clone()))
            .collect();

        let pub_row = client
            .query_opt(
                "SELECT puballtables FROM pg_publication WHERE pubname = $1",
                &[&pub_name],
            )
            .await?;

        match pub_row {
            None if auto_create_slot => {
                let tbl_list: Vec<String> = subscribed_pairs
                    .iter()
                    .map(|(s, t)| format!("{}.{}", escape_pg_ident(s), escape_pg_ident(t)))
                    .collect();
                let create_pub_sql = format!(
                    "CREATE PUBLICATION {} FOR TABLE {}",
                    escape_pg_ident(pub_name),
                    tbl_list.join(", ")
                );
                client
                    .batch_execute(&create_pub_sql)
                    .await
                    .with_context(|| format!("failed to auto-create publication '{}'", pub_name))?;
                info!("Auto-created publication '{}'", pub_name);
            }
            Some(row) => {
                let pub_all_tables: bool = row.try_get(0).unwrap_or(false);
                if !pub_all_tables {
                    let pub_tbl_rows = client
                        .query(
                            "SELECT schemaname::text, tablename::text FROM pg_publication_tables WHERE pubname = $1",
                            &[&pub_name],
                        )
                        .await
                        .with_context(|| {
                            format!(
                                "failed to inspect pg_publication_tables for publication '{}'",
                                pub_name
                            )
                        })?;
                    let existing_tables: Vec<(String, String)> = pub_tbl_rows
                        .into_iter()
                        .map(|r| (r.get::<_, String>(0), r.get::<_, String>(1)))
                        .collect();
                    let missing =
                        find_missing_publication_tables(&subscribed_pairs, &existing_tables);
                    if let Some(alter_sql) =
                        build_alter_publication_add_tables_sql(pub_name, &missing)
                    {
                        if auto_create_slot {
                            match client.batch_execute(&alter_sql).await {
                                Ok(()) => {
                                    info!(
                                        "Added {} missing subscribed table(s) to publication '{}'",
                                        missing.len(),
                                        pub_name
                                    );
                                }
                                Err(e)
                                    if e.code()
                                        .is_some_and(|c| c.code() == "42501") =>
                                {
                                    warn!(
                                        "Lacking privilege to alter publication '{}' for missing tables {:?} ({}); run manually: {}",
                                        pub_name, missing, e, alter_sql
                                    );
                                }
                                Err(e) => {
                                    return Err(anyhow::Error::from(e)).with_context(|| {
                                        format!(
                                            "failed to add missing tables {:?} to publication '{}'",
                                            missing, pub_name
                                        )
                                    });
                                }
                            }
                        } else {
                            warn!(
                                "Existing publication '{}' is missing subscribed tables {:?} (auto_create_slot=false); run: {}",
                                pub_name, missing, alter_sql
                            );
                        }
                    }
                }
            }
            None => {}
        }

        let existing_slot = client
            .query_opt(PG_SLOT_LOOKUP_SQL, &[&slot_name])
            .await?;

        if let Some(row) = existing_slot {
            let confirmed: Option<String> = row.get(0);
            let restart: Option<String> = row.get(1);
            if let Some(lsn) = confirmed.or(restart) {
                return Ok(lsn);
            }
            return self.query_current_wal_lsn(client).await;
        }

        if !auto_create_slot {
            return Err(anyhow!(
                "FATAL_POLICY_ERROR: logical replication slot '{}' does not exist and auto_create_slot=false",
                slot_name
            ));
        }

        let primary_plugin = self.resolve_replication_plugin();
        let mut plugins_to_try = vec![primary_plugin.clone()];
        if self.ds.engine_type == EngineType::Kingbase && primary_plugin != "pgoutput" {
            plugins_to_try.push("pgoutput".to_string());
        }

        let mut last_err: Option<anyhow::Error> = None;
        for plugin in &plugins_to_try {
            let pg_try = client
                .query_one(
                    "SELECT lsn::text FROM pg_create_logical_replication_slot($1, $2)",
                    &[&slot_name, plugin],
                )
                .await;
            match pg_try {
                Ok(created) => {
                    let lsn: String = created.get(0);
                    info!(
                        "Auto-created logical replication slot '{}' (plugin={}) anchored at lsn={}",
                        slot_name, plugin, lsn
                    );
                    return Ok(lsn);
                }
                Err(e) => {
                    if self.ds.engine_type == EngineType::Kingbase {
                        if let Ok(created) = client
                            .query_one(
                                "SELECT lsn::text FROM sys_create_logical_replication_slot($1, $2)",
                                &[&slot_name, plugin],
                            )
                            .await
                        {
                            let lsn: String = created.get(0);
                            info!(
                                "Auto-created Kingbase logical replication slot '{}' (plugin={}) anchored at lsn={}",
                                slot_name, plugin, lsn
                            );
                            return Ok(lsn);
                        }
                    }
                    last_err = Some(anyhow::Error::from(e));
                }
            }
        }
        Err(last_err.unwrap_or_else(|| anyhow!("failed to create logical replication slot")))
            .with_context(|| {
                format!(
                    "failed to auto-create logical replication slot '{}' (plugins={:?}; verify wal_level=logical and REPLICATION privilege)",
                    slot_name, plugins_to_try
                )
            })
    }

    /// Creates/verifies publication & logical slot BEFORE initial full snapshot starts, anchoring
    /// the exact WAL LSN so concurrent writes during full scan are retained by PostgreSQL WAL
    /// and replayed idempotently during streaming handoff (zero data loss).
    pub(crate) async fn capture_pgoutput_initial_anchor(
        &self,
        resources: &[ResourceId],
    ) -> Result<serde_json::Value> {
        let (slot_name, pub_name, auto_create_slot, _) = self.pgoutput_config();
        let client = self.connect().await?;
        self.apply_statement_timeout(&client).await?;
        let slot_lsn = self
            .ensure_pgoutput_publication_and_slot(
                &client,
                resources,
                &slot_name,
                &pub_name,
                auto_create_slot,
            )
            .await?;
        // Capture current WAL LSN right before snapshot begins: any transaction committed
        // strictly before snapshot is already in snapshot; any concurrent transaction committing
        // during/after snapshot has LSN >= current_lsn and is retained by the slot.
        let current_lsn: String = self
            .query_current_wal_lsn(&client)
            .await
            .unwrap_or(slot_lsn);
        Ok(json!({
            "mode": "pgoutput",
            "slot": slot_name,
            "publication": pub_name,
            "lsn": current_lsn,
            "anchored_before_snapshot": true,
        }))
    }

    /// Runs PostgreSQL native `pgoutput` logical replication via crash-safe `peek -> downstream emit -> advance`.
    pub(crate) async fn run_pgoutput_stream(
        &self,
        resources: &[ResourceId],
        initial_offset: Option<serde_json::Value>,
        on_message: &mut StreamCallback<'_>,
        mut stop_rx: watch::Receiver<bool>,
    ) -> Result<()> {
        let (slot_name, pub_name, auto_create_slot, poll_ms) = self.pgoutput_config();

        let client = self.connect().await?;
        self.apply_statement_timeout(&client).await?;
        tokio::time::timeout(
            self.timeout,
            client.batch_execute(PGOUTPUT_SESSION_INIT_SQL),
        )
        .await
        .map_err(|_| anyhow!("PostgreSQL pgoutput session SET options timed out"))??;

        // Build subscribed table lookup set and introspect real PKs for REPLICA IDENTITY FULL
        let mut subscribed: BTreeMap<(String, String), ResourceId> = BTreeMap::new();
        let mut subscribed_pks: HashMap<(String, String), Vec<String>> = HashMap::new();
        for res in resources {
            let schema = self.resolve_schema(res);
            let key = (schema.to_ascii_lowercase(), res.name.to_ascii_lowercase());
            subscribed.insert(key.clone(), res.clone());
            if let Ok(ts) = self.introspect_schema(res).await {
                if !ts.primary_keys.is_empty() {
                    subscribed_pks.insert(key, ts.primary_keys);
                }
            }
        }

        let slot_lsn = self
            .ensure_pgoutput_publication_and_slot(
                &client,
                resources,
                &slot_name,
                &pub_name,
                auto_create_slot,
            )
            .await?;

        // If we resumed with a confirmed LSN in checkpoint, advance slot up to already-committed LSN
        // only when it is strictly ahead of the slot's current position, logging/propagating errors explicitly.
        if let Some(confirmed_lsn) = initial_offset
            .as_ref()
            .and_then(|v| v.get("lsn"))
            .and_then(|v| v.as_str())
        {
            let already_ahead = match (parse_pg_lsn(confirmed_lsn), parse_pg_lsn(&slot_lsn)) {
                (Some(chk), Some(cur)) => cur >= chk,
                _ => false,
            };
            if already_ahead {
                info!(
                    "PostgreSQL logical slot '{}' is already at/ahead of checkpoint LSN {} (slot_lsn={}); skipping initial advance",
                    slot_name, confirmed_lsn, slot_lsn
                );
            } else if let Err(e) = self
                .advance_logical_slot(&client, &slot_name, confirmed_lsn)
                .await
            {
                let msg_lower = e.to_string().to_ascii_lowercase();
                if msg_lower.contains("cannot move")
                    || msg_lower.contains("minimum is")
                    || msg_lower.contains("backwards")
                {
                    warn!(
                        "PostgreSQL logical slot '{}' already ahead of checkpoint LSN {} (slot_lsn={}): {}",
                        slot_name, confirmed_lsn, slot_lsn, e
                    );
                } else {
                    return Err(e);
                }
            }
        }

        let quoted_pub_name = format_pgoutput_publication_names(&pub_name);
        let mut relations: HashMap<u32, PgOutputRelation> = HashMap::new();
        let mut current_commit_ts_ms: i64 = Utc::now().timestamp_millis();
        let mut current_peek_limit: i32 = DEFAULT_MAX_CHANGES_PER_PEEK;

        while !*stop_rx.borrow() {
            let rows = match client
                .query(
                    "SELECT lsn::text, xid::text, data FROM pg_logical_slot_peek_binary_changes($1, NULL, $2, 'proto_version', '1', 'publication_names', $3)",
                    &[&slot_name, &current_peek_limit, &quoted_pub_name],
                )
                .await
            {
                Ok(r) => r,
                Err(e) if self.ds.engine_type == EngineType::Kingbase => client
                    .query(
                        "SELECT lsn::text, xid::text, data FROM sys_logical_slot_peek_binary_changes($1, NULL, $2, 'proto_version', '1', 'publication_names', $3)",
                        &[&slot_name, &current_peek_limit, &quoted_pub_name],
                    )
                    .await
                    .with_context(|| {
                        format!(
                            "Kingbase logical slot peek failed on slot '{}' (pg_err={})",
                            slot_name, e
                        )
                    })?,
                Err(e) => {
                    return Err(e).with_context(|| {
                        format!(
                            "pg_logical_slot_peek_binary_changes failed on slot '{}'",
                            slot_name
                        )
                    });
                }
            };

            let batch_full = rows.len() >= current_peek_limit as usize;
            let frames: Vec<(String, Vec<u8>)> = rows
                .into_iter()
                .map(|row| (row.get::<_, String>(0), row.get::<_, Vec<u8>>(2)))
                .collect();

            let last_committed_lsn = process_pgoutput_peek_batch(
                frames,
                &mut relations,
                &subscribed,
                &subscribed_pks,
                &mut current_commit_ts_ms,
                on_message,
                &stop_rx,
            )
            .await?;

            if let Some(ref confirmed_lsn) = last_committed_lsn {
                on_message(StreamMessage::Offset(json!({
                    "mode": "pgoutput",
                    "slot": slot_name,
                    "publication": pub_name,
                    "lsn": confirmed_lsn,
                })))
                .await?;
                self.advance_logical_slot(&client, &slot_name, confirmed_lsn)
                    .await?;
                current_peek_limit = DEFAULT_MAX_CHANGES_PER_PEEK;
            } else if batch_full && !*stop_rx.borrow() {
                if current_peek_limit >= MAX_EXPANDED_PEEK_CHANGES {
                    return Err(anyhow!(
                        "PostgreSQL logical replication single transaction exceeded max peek window ({} frames) on slot '{}'",
                        MAX_EXPANDED_PEEK_CHANGES,
                        slot_name
                    ));
                }
                current_peek_limit = current_peek_limit
                    .saturating_mul(2)
                    .min(MAX_EXPANDED_PEEK_CHANGES);
                continue;
            }

            if *stop_rx.borrow() {
                break;
            }

            on_message(StreamMessage::Heartbeat {
                ts_ms: Utc::now().timestamp_millis(),
            })
            .await?;

            if !batch_full {
                tokio::select! {
                    _ = tokio::time::sleep(Duration::from_millis(poll_ms)) => {}
                    changed = stop_rx.changed() => {
                        if changed.is_err() || *stop_rx.borrow() {
                            break;
                        }
                    }
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn push_cstr(buf: &mut Vec<u8>, s: &str) {
        buf.extend_from_slice(s.as_bytes());
        buf.push(0);
    }

    fn push_text_col(buf: &mut Vec<u8>, val: &str) {
        buf.push(b't');
        buf.extend_from_slice(&(val.len() as i32).to_be_bytes());
        buf.extend_from_slice(val.as_bytes());
    }

    #[test]
    fn decodes_pgoutput_relation_insert_update_delete_frames() {
        // 1. Relation frame
        let mut rel_buf = vec![b'R'];
        rel_buf.extend_from_slice(&16384u32.to_be_bytes());
        push_cstr(&mut rel_buf, "public");
        push_cstr(&mut rel_buf, "orders");
        rel_buf.push(b'd'); // replica identity default
        rel_buf.extend_from_slice(&3i16.to_be_bytes());
        // col 1: id (int8 = 20)
        rel_buf.push(1);
        push_cstr(&mut rel_buf, "id");
        rel_buf.extend_from_slice(&20u32.to_be_bytes());
        rel_buf.extend_from_slice(&(-1i32).to_be_bytes());
        // col 2: amount (numeric = 1700)
        rel_buf.push(0);
        push_cstr(&mut rel_buf, "amount");
        rel_buf.extend_from_slice(&1700u32.to_be_bytes());
        rel_buf.extend_from_slice(&(-1i32).to_be_bytes());
        // col 3: paid (bool = 16)
        rel_buf.push(0);
        push_cstr(&mut rel_buf, "paid");
        rel_buf.extend_from_slice(&16u32.to_be_bytes());
        rel_buf.extend_from_slice(&(-1i32).to_be_bytes());

        let rel = match decode_pgoutput_message(&rel_buf).unwrap() {
            PgOutputMessage::Relation(r) => r,
            other => panic!("expected Relation, got {:?}", other),
        };
        assert_eq!(rel.namespace, "public");
        assert_eq!(rel.name, "orders");
        assert_eq!(rel.columns.len(), 3);

        // 2. Insert frame
        let mut ins = vec![b'I'];
        ins.extend_from_slice(&16384u32.to_be_bytes());
        ins.push(b'N');
        ins.extend_from_slice(&3u16.to_be_bytes());
        push_text_col(&mut ins, "1001");
        push_text_col(&mut ins, "99.95");
        push_text_col(&mut ins, "t");
        let new_tuple = match decode_pgoutput_message(&ins).unwrap() {
            PgOutputMessage::Insert { rel_id, new_tuple } => {
                assert_eq!(rel_id, 16384);
                new_tuple
            }
            other => panic!("expected Insert, got {:?}", other),
        };
        let row = tuple_to_row_record(&rel, &new_tuple, None);
        assert_eq!(row.values[0], CellValue::Int(1001));
        assert_eq!(row.values[1], CellValue::Decimal("99.95".into()));
        assert_eq!(row.values[2], CellValue::Bool(true));

        // 3. Delete frame
        let mut del = vec![b'D'];
        del.extend_from_slice(&16384u32.to_be_bytes());
        del.push(b'K');
        del.extend_from_slice(&3u16.to_be_bytes());
        push_text_col(&mut del, "1001");
        del.push(b'n');
        del.push(b'n');
        match decode_pgoutput_message(&del).unwrap() {
            PgOutputMessage::Delete { rel_id, old_tuple } => {
                assert_eq!(rel_id, 16384);
                let del_row = tuple_to_row_record(&rel, &old_tuple, None);
                assert_eq!(del_row.values[0], CellValue::Int(1001));
                assert_eq!(del_row.values[1], CellValue::Null);
            }
            other => panic!("expected Delete, got {:?}", other),
        }
    }

    fn build_begin_frame(final_lsn: u64, xid: u32) -> Vec<u8> {
        let mut buf = vec![b'B'];
        buf.extend_from_slice(&final_lsn.to_be_bytes());
        buf.extend_from_slice(&1_000_000i64.to_be_bytes());
        buf.extend_from_slice(&xid.to_be_bytes());
        buf
    }

    fn build_commit_frame(commit_lsn: u64, end_lsn: u64) -> Vec<u8> {
        let mut buf = vec![b'C', 0u8];
        buf.extend_from_slice(&commit_lsn.to_be_bytes());
        buf.extend_from_slice(&end_lsn.to_be_bytes());
        buf.extend_from_slice(&1_000_000i64.to_be_bytes());
        buf
    }

    fn build_test_relation_frame(rel_id: u32, name: &str) -> Vec<u8> {
        let mut rel_buf = vec![b'R'];
        rel_buf.extend_from_slice(&rel_id.to_be_bytes());
        push_cstr(&mut rel_buf, "public");
        push_cstr(&mut rel_buf, name);
        rel_buf.push(b'd');
        rel_buf.extend_from_slice(&3i16.to_be_bytes());
        // col 0: id (PK flag=1, int8=20)
        rel_buf.push(1);
        push_cstr(&mut rel_buf, "id");
        rel_buf.extend_from_slice(&20u32.to_be_bytes());
        rel_buf.extend_from_slice(&(-1i32).to_be_bytes());
        // col 1: title (flag=0, text=25)
        rel_buf.push(0);
        push_cstr(&mut rel_buf, "title");
        rel_buf.extend_from_slice(&25u32.to_be_bytes());
        rel_buf.extend_from_slice(&(-1i32).to_be_bytes());
        // col 2: body (flag=0, text=25, TOAST candidate)
        rel_buf.push(0);
        push_cstr(&mut rel_buf, "body");
        rel_buf.extend_from_slice(&25u32.to_be_bytes());
        rel_buf.extend_from_slice(&(-1i32).to_be_bytes());
        rel_buf
    }

    #[test]
    fn pg2_unchanged_toast_omits_column_without_full_old_tuple_and_preserves_with_full_old() {
        let rel = match decode_pgoutput_message(&build_test_relation_frame(10, "docs")).unwrap() {
            PgOutputMessage::Relation(r) => r,
            _ => unreachable!(),
        };
        let new_tup = vec![
            PgTupleField::Text("1".into()),
            PgTupleField::Text("new title".into()),
            PgTupleField::UnchangedToast,
        ];
        // No old tuple -> omit TOAST column instead of emitting NULL
        let omitted = tuple_to_row_record(&rel, &new_tup, None);
        assert_eq!(omitted.columns, vec!["id", "title"]);
        assert_eq!(
            omitted.values,
            vec![CellValue::Int(1), CellValue::String("new title".into())]
        );

        // Old tuple has Null for non-key slot (like b'K') -> still omit TOAST column
        let key_only_old = vec![
            PgTupleField::Text("1".into()),
            PgTupleField::Null,
            PgTupleField::Null,
        ];
        let omitted2 = tuple_to_row_record(&rel, &new_tup, Some(&key_only_old));
        assert_eq!(omitted2.columns, vec!["id", "title"]);

        // Full old tuple has Text -> preserve old TOAST value
        let full_old = vec![
            PgTupleField::Text("1".into()),
            PgTupleField::Text("old title".into()),
            PgTupleField::Text("huge toast body".into()),
        ];
        let preserved = tuple_to_row_record(&rel, &new_tup, Some(&full_old));
        assert_eq!(preserved.columns, vec!["id", "title", "body"]);
        assert_eq!(
            preserved.values[2],
            CellValue::String("huge toast body".into())
        );
    }

    #[test]
    fn pg4_distinguishes_key_only_vs_full_old_tuple_in_update() {
        let mut upd_k = vec![b'U'];
        upd_k.extend_from_slice(&10u32.to_be_bytes());
        upd_k.push(b'K');
        upd_k.extend_from_slice(&3u16.to_be_bytes());
        push_text_col(&mut upd_k, "1");
        upd_k.push(b'n');
        upd_k.push(b'n');
        upd_k.push(b'N');
        upd_k.extend_from_slice(&3u16.to_be_bytes());
        push_text_col(&mut upd_k, "2");
        push_text_col(&mut upd_k, "renamed");
        upd_k.push(b'u');

        match decode_pgoutput_message(&upd_k).unwrap() {
            PgOutputMessage::Update {
                old_tuple,
                old_is_key_only,
                ..
            } => {
                assert!(old_tuple.is_some());
                assert!(old_is_key_only);
            }
            other => panic!("expected Update, got {:?}", other),
        }

        let mut upd_o = vec![b'U'];
        upd_o.extend_from_slice(&10u32.to_be_bytes());
        upd_o.push(b'O');
        upd_o.extend_from_slice(&3u16.to_be_bytes());
        push_text_col(&mut upd_o, "1");
        push_text_col(&mut upd_o, "old");
        push_text_col(&mut upd_o, "body");
        upd_o.push(b'N');
        upd_o.extend_from_slice(&3u16.to_be_bytes());
        push_text_col(&mut upd_o, "1");
        push_text_col(&mut upd_o, "new");
        upd_o.push(b'u');

        match decode_pgoutput_message(&upd_o).unwrap() {
            PgOutputMessage::Update {
                old_tuple,
                old_is_key_only,
                ..
            } => {
                assert!(old_tuple.is_some());
                assert!(!old_is_key_only);
            }
            other => panic!("expected Update, got {:?}", other),
        }
    }

    #[tokio::test]
    async fn pg1_pg3_pg4_pg5_batch_processing_commit_lsn_pk_change_stop_decode_err_and_truncate() {
        let res = ResourceId::three_part("db", "public", "docs");
        let mut subscribed = BTreeMap::new();
        subscribed.insert(("public".to_string(), "docs".to_string()), res.clone());

        let rel_frame = build_test_relation_frame(10, "docs");

        // Build Update(b'K') changing PK 1 -> 2 with UnchangedToast body
        let mut pk_change_upd = vec![b'U'];
        pk_change_upd.extend_from_slice(&10u32.to_be_bytes());
        pk_change_upd.push(b'K');
        pk_change_upd.extend_from_slice(&3u16.to_be_bytes());
        push_text_col(&mut pk_change_upd, "1");
        pk_change_upd.push(b'n');
        pk_change_upd.push(b'n');
        pk_change_upd.push(b'N');
        pk_change_upd.extend_from_slice(&3u16.to_be_bytes());
        push_text_col(&mut pk_change_upd, "2");
        push_text_col(&mut pk_change_upd, "moved");
        push_text_col(&mut pk_change_upd, "body_moved");

        // Build Update(b'K') changing PK 1->2 with unrecoverable UnchangedToast (must fail fast!)
        let mut pk_change_toast_upd = vec![b'U'];
        pk_change_toast_upd.extend_from_slice(&10u32.to_be_bytes());
        pk_change_toast_upd.push(b'K');
        pk_change_toast_upd.extend_from_slice(&3u16.to_be_bytes());
        push_text_col(&mut pk_change_toast_upd, "1");
        pk_change_toast_upd.push(b'n');
        pk_change_toast_upd.push(b'n');
        pk_change_toast_upd.push(b'N');
        pk_change_toast_upd.extend_from_slice(&3u16.to_be_bytes());
        push_text_col(&mut pk_change_toast_upd, "2");
        push_text_col(&mut pk_change_toast_upd, "moved");
        pk_change_toast_upd.push(b'u');

        // Build Update(b'O') keeping PK=2 with full old tuple
        let mut full_old_upd = vec![b'U'];
        full_old_upd.extend_from_slice(&10u32.to_be_bytes());
        full_old_upd.push(b'O');
        full_old_upd.extend_from_slice(&3u16.to_be_bytes());
        push_text_col(&mut full_old_upd, "2");
        push_text_col(&mut full_old_upd, "moved");
        push_text_col(&mut full_old_upd, "toast_v1");
        full_old_upd.push(b'N');
        full_old_upd.extend_from_slice(&3u16.to_be_bytes());
        push_text_col(&mut full_old_upd, "2");
        push_text_col(&mut full_old_upd, "edited");
        full_old_upd.push(b'u');

        // Build Insert for uncommitted trailing tx2
        let mut tx2_ins = vec![b'I'];
        tx2_ins.extend_from_slice(&10u32.to_be_bytes());
        tx2_ins.push(b'N');
        tx2_ins.extend_from_slice(&3u16.to_be_bytes());
        push_text_col(&mut tx2_ins, "3");
        push_text_col(&mut tx2_ins, "uncommitted");
        push_text_col(&mut tx2_ins, "b");

        let frames = vec![
            ("0/100".to_string(), build_begin_frame(0x150, 100)),
            ("0/100".to_string(), rel_frame.clone()),
            ("0/110".to_string(), pk_change_upd),
            ("0/120".to_string(), full_old_upd),
            ("0/160".to_string(), build_commit_frame(0x150, 0x160)),
            // Second tx without Commit must NOT emit or advance LSN
            ("0/200".to_string(), build_begin_frame(0x250, 101)),
            ("0/210".to_string(), tx2_ins),
        ];

        let mut relations = HashMap::new();
        let subscribed_pks = HashMap::new();
        let mut commit_ts = 0i64;
        let (_stop_tx, stop_rx) = watch::channel(false);
        let collected = std::sync::Arc::new(std::sync::Mutex::new(Vec::<StreamMessage>::new()));
        let collected_cb = collected.clone();
        let mut cb: StreamCallback<'_> = Box::new(move |msg| {
            let collected_cb = collected_cb.clone();
            Box::pin(async move {
                collected_cb.lock().unwrap().push(msg);
                Ok(())
            })
        });

        let committed_lsn = process_pgoutput_peek_batch(
            frames,
            &mut relations,
            &subscribed,
            &subscribed_pks,
            &mut commit_ts,
            &mut cb,
            &stop_rx,
        )
        .await
        .unwrap();

        assert_eq!(committed_lsn.as_deref(), Some("0/160"));
        {
            let msgs = collected.lock().unwrap();
            assert_eq!(msgs.len(), 3);
            // 1 & 2: PK-change update split into Delete(1) + Insert(2, preserving all cols)
            match &msgs[0] {
                StreamMessage::Change(ev) => {
                    assert_eq!(ev.op, DmlOp::Delete);
                    assert_eq!(ev.row.get("id"), Some(&CellValue::Int(1)));
                    assert!(ev.before_row.is_none());
                }
                other => panic!("expected Delete, got {:?}", other),
            }
            match &msgs[1] {
                StreamMessage::Change(ev) => {
                    assert_eq!(ev.op, DmlOp::Insert);
                    assert_eq!(ev.row.columns, vec!["id", "title", "body"]);
                    assert_eq!(ev.row.get("id"), Some(&CellValue::Int(2)));
                    assert_eq!(ev.row.get("body"), Some(&CellValue::String("body_moved".into())));
                }
                other => panic!("expected Insert, got {:?}", other),
            }
            // 3: Full old tuple update attaches before_row and preserves TOAST value
            match &msgs[2] {
                StreamMessage::Change(ev) => {
                    assert_eq!(ev.op, DmlOp::Update);
                    assert!(ev.before_row.is_some());
                    assert_eq!(
                        ev.row.get("body"),
                        Some(&CellValue::String("toast_v1".into()))
                    );
                }
                other => panic!("expected Update, got {:?}", other),
            }
        }

        // PK-change update with key-only old tuple + UnchangedToast MUST fail fast (no silent TOAST wipe)
        let toast_frames = vec![
            ("0/300".to_string(), build_begin_frame(0x350, 102)),
            ("0/300".to_string(), rel_frame.clone()),
            ("0/310".to_string(), pk_change_toast_upd),
            ("0/360".to_string(), build_commit_frame(0x350, 0x360)),
        ];
        let mut noop_cb: StreamCallback<'_> = Box::new(|_| Box::pin(async { Ok(()) }));
        let toast_err = process_pgoutput_peek_batch(
            toast_frames,
            &mut relations,
            &subscribed,
            &subscribed_pks,
            &mut commit_ts,
            &mut noop_cb,
            &stop_rx,
        )
        .await
        .unwrap_err();
        assert!(
            toast_err.to_string().contains("FATAL_POLICY_ERROR"),
            "PK change with unrecoverable UnchangedToast must return FATAL_POLICY_ERROR, got: {}",
            toast_err
        );

        // Corrupt frame returns Err instead of silently skipping & advancing LSN
        let corrupt_frames = vec![
            ("0/300".to_string(), build_begin_frame(0x350, 102)),
            ("0/310".to_string(), vec![b'I', 0, 0]), // truncated
            ("0/360".to_string(), build_commit_frame(0x350, 0x360)),
        ];
        let mut cb_noop: StreamCallback<'_> = Box::new(|_| Box::pin(async { Ok(()) }));
        assert!(process_pgoutput_peek_batch(
            corrupt_frames,
            &mut relations,
            &subscribed,
            &subscribed_pks,
            &mut commit_ts,
            &mut cb_noop,
            &stop_rx,
        )
        .await
        .is_err());

        // Mid-batch stop after tx1 commit returns ONLY tx1's commit LSN
        let (stop_tx2, stop_rx2) = watch::channel(false);
        let mut ins1 = vec![b'I'];
        ins1.extend_from_slice(&10u32.to_be_bytes());
        ins1.push(b'N');
        ins1.extend_from_slice(&3u16.to_be_bytes());
        push_text_col(&mut ins1, "10");
        push_text_col(&mut ins1, "a");
        push_text_col(&mut ins1, "b");
        let frames_stop = vec![
            ("0/400".to_string(), build_begin_frame(0x410, 103)),
            ("0/405".to_string(), ins1.clone()),
            ("0/420".to_string(), build_commit_frame(0x410, 0x420)),
            ("0/500".to_string(), build_begin_frame(0x510, 104)),
            ("0/505".to_string(), ins1),
            ("0/520".to_string(), build_commit_frame(0x510, 0x520)),
        ];
        let stop_tx_cb = stop_tx2.clone();
        let mut cb_stop: StreamCallback<'_> = Box::new(move |_| {
            let _ = stop_tx_cb.send(true);
            Box::pin(async { Ok(()) })
        });
        let stop_lsn = process_pgoutput_peek_batch(
            frames_stop,
            &mut relations,
            &subscribed,
            &subscribed_pks,
            &mut commit_ts,
            &mut cb_stop,
            &stop_rx2,
        )
        .await
        .unwrap();
        assert_eq!(stop_lsn.as_deref(), Some("0/420"));

        // Truncate on subscribed table emits StreamMessage::Dirty (no silent data loss)
        let mut trunc = vec![b'T'];
        trunc.extend_from_slice(&1u32.to_be_bytes());
        trunc.push(0u8);
        trunc.extend_from_slice(&10u32.to_be_bytes());
        let trunc_frames = vec![
            ("0/600".to_string(), build_begin_frame(0x610, 105)),
            ("0/605".to_string(), trunc),
            ("0/620".to_string(), build_commit_frame(0x610, 0x620)),
        ];
        let trunc_msgs = std::sync::Arc::new(std::sync::Mutex::new(Vec::<StreamMessage>::new()));
        let trunc_msgs_cb = trunc_msgs.clone();
        let mut cb_trunc: StreamCallback<'_> = Box::new(move |msg| {
            let trunc_msgs_cb = trunc_msgs_cb.clone();
            Box::pin(async move {
                trunc_msgs_cb.lock().unwrap().push(msg);
                Ok(())
            })
        });
        let trunc_lsn = process_pgoutput_peek_batch(
            trunc_frames,
            &mut relations,
            &subscribed,
            &subscribed_pks,
            &mut commit_ts,
            &mut cb_trunc,
            &stop_rx,
        )
        .await
        .unwrap();
        assert_eq!(trunc_lsn.as_deref(), Some("0/620"));
        assert!(matches!(
            trunc_msgs.lock().unwrap().first(),
            Some(StreamMessage::Dirty { reason, .. }) if reason.contains("TRUNCATE")
        ));
    }

    #[test]
    fn pg5_and_pg6_slot_sql_pub_quoting_missing_tables_bytea_escape_and_timestamptz() {
        // PG-5: slot lookup filters by current_database() and logical slot_type
        assert!(PG_SLOT_LOOKUP_SQL.contains("database = current_database()"));
        assert!(PG_SLOT_LOOKUP_SQL.contains("slot_type = 'logical'"));
        assert_eq!(
            format_pgoutput_publication_names("MyMixedPub"),
            r#""MyMixedPub""#
        );
        let missing = find_missing_publication_tables(
            &[
                ("public".into(), "orders".into()),
                ("app".into(), "Items".into()),
            ],
            &[("public".into(), "orders".into())],
        );
        assert_eq!(missing, vec![("app".into(), "Items".into())]);
        assert_eq!(
            build_alter_publication_add_tables_sql("MyPub", &missing).as_deref(),
            Some(r#"ALTER PUBLICATION "MyPub" ADD TABLE "app"."Items""#)
        );

        // PG-6: session init SQL, bytea hex & escape fallback, TIMESTAMPTZ +00:00 preservation
        assert!(PGOUTPUT_SESSION_INIT_SQL.contains("bytea_output = 'hex'"));
        assert!(PGOUTPUT_SESSION_INIT_SQL.contains("DateStyle = 'ISO, MDY'"));
        assert_eq!(
            pgoutput_text_to_cell(17, "\\xdeadbeef"),
            CellValue::Bytes(vec![0xde, 0xad, 0xbe, 0xef])
        );
        assert_eq!(
            pgoutput_text_to_cell(17, r#"a\\b\000\377"#),
            CellValue::Bytes(vec![b'a', b'\\', b'b', 0x00, 0xff])
        );
        assert_eq!(
            pgoutput_text_to_cell(1184, "2026-01-01 20:34:56.123456+08"),
            CellValue::String("2026-01-01T12:34:56.123456+00:00".into())
        );
        assert_eq!(
            pgoutput_text_to_cell(1184, "2026-01-01 12:34:56+00"),
            CellValue::String("2026-01-01T12:34:56.000000+00:00".into())
        );
        assert_eq!(
            pgoutput_text_to_cell(1114, "2026-01-01 12:34:56"),
            CellValue::String("2026-01-01 12:34:56".into())
        );
        assert_eq!(pgoutput_text_to_cell(26, "16384"), CellValue::UInt(16384));
        assert_eq!(format_pg_lsn(0x0000_0001_00AB_CDEF), "1/ABCDEF");
        assert_eq!(parse_pg_lsn("1/ABCDEF"), Some(0x0000_0001_00AB_CDEF));
    }

    #[tokio::test]
    async fn crit5_replica_identity_full_preserves_normal_updates_and_rejects_oversized_truncate() {
        // Under PostgreSQL REPLICA IDENTITY FULL ('f'), proto.c sets flags |= 1 on EVERY column.
        let rel = PgOutputRelation {
            rel_id: 42,
            namespace: "public".into(),
            name: "orders".into(),
            replica_identity: b'f',
            columns: vec![
                PgOutputColumn { flags: 1, name: "id".into(), type_oid: 20, type_mod: -1 },
                PgOutputColumn { flags: 1, name: "status".into(), type_oid: 25, type_mod: -1 },
            ],
        };
        let old_tuple = vec![
            PgTupleField::Text("100".into()),
            PgTupleField::Text("pending".into()),
        ];
        let new_non_pk_update = vec![
            PgTupleField::Text("100".into()),
            PgTupleField::Text("paid".into()),
        ];
        let new_pk_update = vec![
            PgTupleField::Text("101".into()),
            PgTupleField::Text("paid".into()),
        ];
        let pks = vec!["id".to_string()];

        // 1. Non-PK update under REPLICA IDENTITY FULL must NOT trigger PK-change split
        assert!(
            !key_columns_changed(&rel, &old_tuple, &new_non_pk_update, Some(&pks)),
            "non-PK update under REPLICA IDENTITY FULL must not be classified as PK change"
        );
        // 2. Actual PK change under REPLICA IDENTITY FULL MUST still split
        assert!(
            key_columns_changed(&rel, &old_tuple, &new_pk_update, Some(&pks)),
            "real PK update under REPLICA IDENTITY FULL must trigger Delete+Insert split"
        );
        // 3. Keyless table under REPLICA IDENTITY FULL must preserve DmlOp::Update with before_row
        assert!(
            !key_columns_changed(&rel, &old_tuple, &new_pk_update, None),
            "keyless REPLICA IDENTITY FULL table must preserve Update with before_row"
        );
        // 3b. Unrecoverable UnchangedToast detection on PK changes
        let toast_new = vec![
            PgTupleField::Text("101".into()),
            PgTupleField::UnchangedToast,
        ];
        assert!(
            has_unrecoverable_unchanged_toast(&toast_new, None),
            "key-only old tuple cannot recover UnchangedToast on PK change"
        );
        assert!(
            !has_unrecoverable_unchanged_toast(&toast_new, Some(&old_tuple)),
            "full old tuple with Text value recovers UnchangedToast safely"
        );

        // 4. End-to-end process_pgoutput_peek_batch with REPLICA IDENTITY FULL ('f')
        let mut rel_frame = vec![b'R'];
        rel_frame.extend_from_slice(&42u32.to_be_bytes());
        rel_frame.extend_from_slice(b"public\0");
        rel_frame.extend_from_slice(b"orders\0");
        rel_frame.push(b'f');
        rel_frame.extend_from_slice(&2u16.to_be_bytes());
        rel_frame.push(1);
        rel_frame.extend_from_slice(b"id\0");
        rel_frame.extend_from_slice(&20u32.to_be_bytes());
        rel_frame.extend_from_slice(&(-1i32).to_be_bytes());
        rel_frame.push(1);
        rel_frame.extend_from_slice(b"status\0");
        rel_frame.extend_from_slice(&25u32.to_be_bytes());
        rel_frame.extend_from_slice(&(-1i32).to_be_bytes());

        let mut normal_upd = vec![b'U'];
        normal_upd.extend_from_slice(&42u32.to_be_bytes());
        normal_upd.push(b'O');
        normal_upd.extend_from_slice(&2u16.to_be_bytes());
        push_text_col(&mut normal_upd, "100");
        push_text_col(&mut normal_upd, "pending");
        normal_upd.push(b'N');
        normal_upd.extend_from_slice(&2u16.to_be_bytes());
        push_text_col(&mut normal_upd, "100");
        push_text_col(&mut normal_upd, "paid");

        let mut pk_upd = vec![b'U'];
        pk_upd.extend_from_slice(&42u32.to_be_bytes());
        pk_upd.push(b'O');
        pk_upd.extend_from_slice(&2u16.to_be_bytes());
        push_text_col(&mut pk_upd, "100");
        push_text_col(&mut pk_upd, "paid");
        pk_upd.push(b'N');
        pk_upd.extend_from_slice(&2u16.to_be_bytes());
        push_text_col(&mut pk_upd, "101");
        push_text_col(&mut pk_upd, "paid");

        let mut subscribed = BTreeMap::new();
        subscribed.insert(
            ("public".into(), "orders".into()),
            ResourceId::new("public", "orders"),
        );
        let mut subscribed_pks = HashMap::new();
        subscribed_pks.insert(("public".into(), "orders".into()), vec!["id".into()]);
        let mut relations = HashMap::new();
        let mut commit_ts = 0i64;
        let (_tx, stop_rx) = watch::channel(false);
        let collected = std::sync::Arc::new(std::sync::Mutex::new(Vec::<StreamMessage>::new()));
        let collected_cb = collected.clone();
        let mut cb: StreamCallback<'_> = Box::new(move |msg| {
            let collected_cb = collected_cb.clone();
            Box::pin(async move {
                collected_cb.lock().unwrap().push(msg);
                Ok(())
            })
        });
        let frames = vec![
            ("0/10".into(), build_begin_frame(0x50, 200)),
            ("0/15".into(), rel_frame),
            ("0/20".into(), normal_upd),
            ("0/30".into(), pk_upd),
            ("0/60".into(), build_commit_frame(0x50, 0x60)),
        ];
        let lsn = process_pgoutput_peek_batch(
            frames,
            &mut relations,
            &subscribed,
            &subscribed_pks,
            &mut commit_ts,
            &mut cb,
            &stop_rx,
        )
        .await
        .unwrap();
        assert_eq!(lsn.as_deref(), Some("0/60"));
        let msgs = collected.lock().unwrap();
        assert_eq!(msgs.len(), 3, "expected 1 Update + 1 Delete + 1 Insert, got {:?}", *msgs);
        assert!(matches!(&msgs[0], StreamMessage::Change(ev) if ev.op == DmlOp::Update && ev.before_row.is_some()));
        assert!(matches!(&msgs[1], StreamMessage::Change(ev) if ev.op == DmlOp::Delete && ev.row.get("id") == Some(&CellValue::Int(100))));
        assert!(matches!(&msgs[2], StreamMessage::Change(ev) if ev.op == DmlOp::Insert && ev.row.get("id") == Some(&CellValue::Int(101))));

        // 5. Malformed Truncate frame declaring 0x7fff_ffff relations must fail cleanly without OOM
        let mut bad_trunc = vec![b'T'];
        bad_trunc.extend_from_slice(&0x7fff_ffffu32.to_be_bytes());
        bad_trunc.push(0u8);
        assert!(decode_pgoutput_message(&bad_trunc).is_err());
    }
}
