use anyhow::{anyhow, Result};
use bytes::{Buf, BufMut, BytesMut};
use flate2::read::MultiGzDecoder;
use std::collections::HashMap;
use std::fmt;
use std::io::Read;

const MAX_DECOMPRESSED_BATCH_BYTES: u64 = 64 * 1024 * 1024;
const MAX_ARRAY_LEN: usize = 100_000;

/// Structured Kafka broker error code so callers can distinguish fatal errors
/// (auth failure, unsupported codec) from retryable leader/network errors.
#[derive(Debug, Clone)]
pub struct KafkaProtocolError {
    pub api: &'static str,
    pub error_code: i16,
    pub message: Option<String>,
}

impl KafkaProtocolError {
    pub fn new(api: &'static str, error_code: i16, message: Option<String>) -> Self {
        Self {
            api,
            error_code,
            message,
        }
    }
}

impl fmt::Display for KafkaProtocolError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.message {
            Some(msg) if !msg.is_empty() => {
                write!(f, "Kafka {} error_code={}: {}", self.api, self.error_code, msg)
            }
            _ => write!(f, "Kafka {} error_code={}", self.api, self.error_code),
        }
    }
}

impl std::error::Error for KafkaProtocolError {}

pub fn try_get_i8(cur: &mut &[u8]) -> Result<i8> {
    if cur.remaining() < 1 {
        return Err(anyhow!("unexpected EOF reading kafka i8"));
    }
    Ok(cur.get_i8())
}

pub fn try_get_i16(cur: &mut &[u8]) -> Result<i16> {
    if cur.remaining() < 2 {
        return Err(anyhow!("unexpected EOF reading kafka i16"));
    }
    Ok(cur.get_i16())
}

pub fn try_get_i32(cur: &mut &[u8]) -> Result<i32> {
    if cur.remaining() < 4 {
        return Err(anyhow!("unexpected EOF reading kafka i32"));
    }
    Ok(cur.get_i32())
}

pub fn try_get_i64(cur: &mut &[u8]) -> Result<i64> {
    if cur.remaining() < 8 {
        return Err(anyhow!("unexpected EOF reading kafka i64"));
    }
    Ok(cur.get_i64())
}

pub fn try_get_bytes<'a>(cur: &mut &'a [u8], len: usize) -> Result<&'a [u8]> {
    if cur.remaining() < len {
        return Err(anyhow!(
            "unexpected EOF reading kafka {} bytes (remaining {})",
            len,
            cur.remaining()
        ));
    }
    let slice = &cur[..len];
    cur.advance(len);
    Ok(slice)
}

fn checked_array_len(raw_len: i32, ctx: &str) -> Result<usize> {
    if raw_len < 0 {
        return Ok(0);
    }
    let len = raw_len as usize;
    if len > MAX_ARRAY_LEN {
        return Err(anyhow!(
            "Kafka {} array length {} exceeds safety limit {}",
            ctx,
            len,
            MAX_ARRAY_LEN
        ));
    }
    Ok(len)
}

const CRC32C_TABLE: [u32; 256] = {
    let mut table = [0u32; 256];
    let mut i = 0usize;
    while i < 256 {
        let mut crc = i as u32;
        let mut bit = 0;
        while bit < 8 {
            let mask = (crc & 1).wrapping_neg();
            crc = (crc >> 1) ^ (0x82F6_3B78u32 & mask);
            bit += 1;
        }
        table[i] = crc;
        i += 1;
    }
    table
};

/// Castagnoli CRC-32C (polynomial 0x82F63B78) required by Apache Kafka RecordBatch v2,
/// accelerated via a compile-time 256-entry lookup table.
pub fn crc32c(data: &[u8]) -> u32 {
    let mut crc = !0u32;
    for &byte in data {
        let idx = ((crc ^ byte as u32) & 0xFF) as usize;
        crc = (crc >> 8) ^ CRC32C_TABLE[idx];
    }
    !crc
}

/// Kafka Java client compatible Murmur2 hash (seed `0x9747b28c`) for key-based partition routing.
pub fn kafka_murmur2(data: &[u8]) -> u32 {
    const SEED: u32 = 0x9747_b28c;
    const M: u32 = 0x5bd1_e995;
    const R: u32 = 24;
    let len = data.len();
    let mut h = SEED ^ (len as u32);
    let chunks = len / 4;
    for i in 0..chunks {
        let base = i * 4;
        let mut k = u32::from_le_bytes([data[base], data[base + 1], data[base + 2], data[base + 3]]);
        k = k.wrapping_mul(M);
        k ^= k >> R;
        k = k.wrapping_mul(M);
        h = h.wrapping_mul(M);
        h ^= k;
    }
    let tail = chunks * 4;
    match len & 3 {
        3 => {
            h ^= (data[tail + 2] as u32) << 16;
            h ^= (data[tail + 1] as u32) << 8;
            h ^= data[tail] as u32;
            h = h.wrapping_mul(M);
        }
        2 => {
            h ^= (data[tail + 1] as u32) << 8;
            h ^= data[tail] as u32;
            h = h.wrapping_mul(M);
        }
        1 => {
            h ^= data[tail] as u32;
            h = h.wrapping_mul(M);
        }
        _ => {}
    }
    h ^= h >> 13;
    h = h.wrapping_mul(M);
    h ^= h >> 15;
    h & 0x7fff_ffff
}

pub fn write_kafka_string(buf: &mut BytesMut, s: &str) {
    buf.put_i16(s.len() as i16);
    buf.put_slice(s.as_bytes());
}

pub fn write_kafka_nullable_string(buf: &mut BytesMut, s: Option<&str>) {
    match s {
        Some(v) => write_kafka_string(buf, v),
        None => buf.put_i16(-1),
    }
}

pub fn write_kafka_bytes(buf: &mut BytesMut, b: &[u8]) {
    buf.put_i32(b.len() as i32);
    buf.put_slice(b);
}

pub fn read_kafka_string(cur: &mut &[u8]) -> Result<String> {
    if cur.remaining() < 2 {
        return Err(anyhow!("unexpected EOF reading kafka string length"));
    }
    let len = cur.get_i16();
    if len < 0 {
        return Ok(String::new());
    }
    let len = len as usize;
    if cur.remaining() < len {
        return Err(anyhow!("unexpected EOF reading kafka string body"));
    }
    let s = std::str::from_utf8(&cur[..len])
        .unwrap_or_default()
        .to_string();
    cur.advance(len);
    Ok(s)
}

pub fn read_kafka_nullable_string(cur: &mut &[u8]) -> Result<Option<String>> {
    if cur.remaining() < 2 {
        return Err(anyhow!("unexpected EOF reading kafka nullable string length"));
    }
    let len = cur.get_i16();
    if len < 0 {
        return Ok(None);
    }
    let len = len as usize;
    if cur.remaining() < len {
        return Err(anyhow!("unexpected EOF reading kafka nullable string body"));
    }
    let s = std::str::from_utf8(&cur[..len])
        .unwrap_or_default()
        .to_string();
    cur.advance(len);
    Ok(Some(s))
}

pub fn read_kafka_nullable_bytes(cur: &mut &[u8]) -> Result<Option<Vec<u8>>> {
    if cur.remaining() < 4 {
        return Err(anyhow!("unexpected EOF reading kafka bytes length"));
    }
    let len = cur.get_i32();
    if len < 0 {
        return Ok(None);
    }
    let len = len as usize;
    if cur.remaining() < len {
        return Err(anyhow!("unexpected EOF reading kafka bytes body"));
    }
    let out = cur[..len].to_vec();
    cur.advance(len);
    Ok(Some(out))
}

pub fn write_varint(buf: &mut BytesMut, val: i64) {
    let mut u = ((val << 1) ^ (val >> 63)) as u64;
    loop {
        let mut byte = (u & 0x7f) as u8;
        u >>= 7;
        if u != 0 {
            byte |= 0x80;
        }
        buf.put_u8(byte);
        if u == 0 {
            break;
        }
    }
}

pub fn read_varint(cur: &mut &[u8]) -> Result<i64> {
    let mut shift = 0u32;
    let mut u = 0u64;
    loop {
        if !cur.has_remaining() {
            return Err(anyhow!("unexpected EOF reading kafka varint"));
        }
        let b = cur.get_u8();
        u |= ((b & 0x7f) as u64) << shift;
        if (b & 0x80) == 0 {
            break;
        }
        shift += 7;
        if shift >= 64 {
            return Err(anyhow!("kafka varint overflow"));
        }
    }
    Ok(((u >> 1) as i64) ^ -((u & 1) as i64))
}

#[derive(Debug, Clone)]
pub struct KafkaRecord {
    pub offset: i64,
    pub timestamp_ms: i64,
    pub key: Option<Vec<u8>>,
    pub value: Option<Vec<u8>>,
}

/// Encodes records into an Apache Kafka RecordBatch v2 frame with CRC32C Castagnoli checksum.
pub fn encode_record_batch_v2(records: &[(Option<Vec<u8>>, Vec<u8>)], first_ts_ms: i64) -> Vec<u8> {
    let mut records_buf = BytesMut::new();
    for (idx, (key, value)) in records.iter().enumerate() {
        let mut single = BytesMut::new();
        single.put_i8(0); // attributes
        write_varint(&mut single, 0); // timestamp_delta
        write_varint(&mut single, idx as i64); // offset_delta
        match key {
            Some(k) => {
                write_varint(&mut single, k.len() as i64);
                single.put_slice(k);
            }
            None => write_varint(&mut single, -1),
        }
        write_varint(&mut single, value.len() as i64);
        single.put_slice(value);
        write_varint(&mut single, 0); // headers_count

        write_varint(&mut records_buf, single.len() as i64);
        records_buf.put_slice(&single);
    }

    let mut crc_payload = BytesMut::with_capacity(40 + records_buf.len());
    crc_payload.put_i16(0); // attributes: no compression
    crc_payload.put_i32((records.len().saturating_sub(1)) as i32); // last_offset_delta
    crc_payload.put_i64(first_ts_ms); // first_timestamp
    crc_payload.put_i64(first_ts_ms); // max_timestamp
    crc_payload.put_i64(-1); // producer_id
    crc_payload.put_i16(-1); // producer_epoch
    crc_payload.put_i32(-1); // base_sequence
    crc_payload.put_i32(records.len() as i32);
    crc_payload.put_slice(&records_buf);

    let checksum = crc32c(&crc_payload);
    let batch_len = 4 + 1 + 4 + crc_payload.len(); // leader_epoch + magic + crc + crc_payload

    let mut out = BytesMut::with_capacity(12 + batch_len);
    out.put_i64(0); // base_offset
    out.put_i32(batch_len as i32);
    out.put_i32(0); // partition_leader_epoch
    out.put_i8(2); // magic = 2 (RecordBatch v2)
    out.put_u32(checksum);
    out.put_slice(&crc_payload);
    out.to_vec()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AbortedTransaction {
    pub producer_id: i64,
    pub first_offset: i64,
}

#[derive(Debug, Clone)]
pub struct DecodedBatches {
    pub records: Vec<KafkaRecord>,
    /// Next offset to fetch (`max(base_offset + last_offset_delta + 1)` across all complete batches,
    /// including Control Batches, empty/compacted batches, and aborted transactional batches).
    pub next_offset: Option<i64>,
    /// True when the very first batch in the buffer was truncated by broker `max_bytes`.
    pub first_batch_truncated: bool,
}

/// Decodes Kafka `Fetch` record bytes (supports RecordBatch v2 + GZIP/Snappy and legacy MessageSet v0/v1),
/// skipping Control Batches (`attributes & 0x20 != 0`) and aborted transactional batches while always advancing `next_offset`.
pub fn decode_record_batches_ex(
    raw: &[u8],
    aborted_transactions: &[AbortedTransaction],
) -> Result<DecodedBatches> {
    let mut out = Vec::new();
    let mut next_offset: Option<i64> = None;
    let mut first_batch_truncated = false;
    let mut pending_aborted: Vec<AbortedTransaction> = aborted_transactions.to_vec();
    let mut pos = 0usize;

    while pos + 12 <= raw.len() {
        let base_offset = i64::from_be_bytes(raw[pos..pos + 8].try_into().unwrap());
        let batch_len = i32::from_be_bytes(raw[pos + 8..pos + 12].try_into().unwrap());
        if batch_len <= 0 {
            break;
        }
        let Some(end) = pos
            .checked_add(12)
            .and_then(|v| v.checked_add(batch_len as usize))
        else {
            break;
        };
        if end > raw.len() {
            if pos == 0 {
                first_batch_truncated = true;
            }
            // Trailing partial record batch clipped by Fetch max_bytes — stop cleanly
            break;
        }
        let frame = &raw[pos + 12..end];
        if frame.len() >= 5 && frame[4] == 2 {
            // RecordBatch v2: [leader_epoch:4][magic:1][crc:4][attributes:2][last_delta:4][first_ts:8][max_ts:8][pid:8][pe:2][seq:4][count:4]
            if frame.len() < 49 {
                return Err(anyhow!(
                    "corrupted Kafka RecordBatch v2 header at base_offset={}: frame length {} < 49",
                    base_offset,
                    frame.len()
                ));
            }
            let expected_crc = u32::from_be_bytes(frame[5..9].try_into().unwrap());
            let actual_crc = crc32c(&frame[9..]);
            if expected_crc != actual_crc {
                return Err(anyhow!(
                    "corrupted Kafka RecordBatch v2 at base_offset={}: CRC32C mismatch (header=0x{:08x}, computed=0x{:08x})",
                    base_offset,
                    expected_crc,
                    actual_crc
                ));
            }
            let attributes = i16::from_be_bytes(frame[9..11].try_into().unwrap());
            let last_offset_delta = i32::from_be_bytes(frame[11..15].try_into().unwrap());
            let first_ts = i64::from_be_bytes(frame[15..23].try_into().unwrap());
            let max_ts = i64::from_be_bytes(frame[23..31].try_into().unwrap());
            let producer_id = i64::from_be_bytes(frame[31..39].try_into().unwrap());
            let rec_count = i32::from_be_bytes(frame[45..49].try_into().unwrap()).max(0) as usize;

            let batch_next = base_offset
                .saturating_add(last_offset_delta.max(0) as i64)
                .saturating_add(1);

            let is_transactional = (attributes & 0x10) != 0;
            let is_control = (attributes & 0x20) != 0;

            if is_control {
                next_offset = Some(next_offset.map_or(batch_next, |prev| prev.max(batch_next)));
                // Passing a control marker finishes any pending aborted transaction for this producer_id
                if is_transactional && producer_id >= 0 {
                    if let Some(idx) = pending_aborted
                        .iter()
                        .position(|ab| ab.producer_id == producer_id && ab.first_offset <= base_offset)
                    {
                        pending_aborted.remove(idx);
                    }
                }
                pos = end;
                continue;
            }

            if is_transactional
                && producer_id >= 0
                && pending_aborted
                    .iter()
                    .any(|ab| ab.producer_id == producer_id && base_offset >= ab.first_offset)
            {
                next_offset = Some(next_offset.map_or(batch_next, |prev| prev.max(batch_next)));
                // Skip data records belonging to an aborted transaction (READ_COMMITTED)
                pos = end;
                continue;
            }

            let body_slice = &frame[49..];
            let compression = attributes & 0x07;
            let decompressed: Vec<u8>;
            let mut rec_cur: &[u8] = match compression {
                0 => body_slice,
                1 => {
                    let dec = MultiGzDecoder::new(body_slice);
                    let mut limited = dec.take(MAX_DECOMPRESSED_BATCH_BYTES + 1);
                    let mut v = Vec::new();
                    limited.read_to_end(&mut v)?;
                    if v.len() as u64 > MAX_DECOMPRESSED_BATCH_BYTES {
                        return Err(anyhow!(
                            "FATAL_POLICY_ERROR: Kafka GZIP RecordBatch decompressed size exceeds {} bytes limit",
                            MAX_DECOMPRESSED_BATCH_BYTES
                        ));
                    }
                    decompressed = v;
                    &decompressed
                }
                2 => {
                    // Kafka Snappy supports both xerial framed (`\x82SNAPPY\0` + 8-byte header + chunked len/data)
                    // and raw Snappy blocks.
                    decompressed = decompress_kafka_snappy(body_slice)?;
                    &decompressed
                }
                3 => {
                    decompressed = decompress_kafka_lz4(body_slice)?;
                    &decompressed
                }
                4 => {
                    decompressed = decompress_kafka_zstd(body_slice)?;
                    &decompressed
                }
                other => {
                    return Err(anyhow!(
                        "FATAL_POLICY_ERROR: Unsupported Kafka RecordBatch compression codec id={} (supported: none=0, gzip=1, snappy=2, lz4=3, zstd=4)",
                        other
                    ));
                }
            };
            for rec_idx in 0..rec_count {
                if !rec_cur.has_remaining() {
                    return Err(anyhow!(
                        "corrupted Kafka RecordBatch v2 at base_offset={}: expected {} records, truncated at record {}",
                        base_offset,
                        rec_count,
                        rec_idx
                    ));
                }
                let rec_len = read_varint(&mut rec_cur)?;
                if rec_len <= 0 || (rec_len as usize) > rec_cur.remaining() {
                    return Err(anyhow!(
                        "corrupted Kafka RecordBatch v2 at base_offset={}: record {} length {} out of bounds (remaining {})",
                        base_offset,
                        rec_idx,
                        rec_len,
                        rec_cur.remaining()
                    ));
                }
                let mut r = &rec_cur[..rec_len as usize];
                rec_cur.advance(rec_len as usize);

                let _attrs = try_get_i8(&mut r)?;
                let ts_delta = read_varint(&mut r)?;
                let off_delta = read_varint(&mut r)?;
                let key_len = read_varint(&mut r)?;
                let key = if key_len >= 0 {
                    let kl = key_len as usize;
                    if r.remaining() < kl {
                        return Err(anyhow!(
                            "corrupted Kafka RecordBatch v2 at base_offset={}: record {} key length {} exceeds remaining {}",
                            base_offset,
                            rec_idx,
                            kl,
                            r.remaining()
                        ));
                    }
                    let k = r[..kl].to_vec();
                    r.advance(kl);
                    Some(k)
                } else {
                    None
                };
                let val_len = read_varint(&mut r)?;
                let value = if val_len >= 0 {
                    let vl = val_len as usize;
                    if r.remaining() < vl {
                        return Err(anyhow!(
                            "corrupted Kafka RecordBatch v2 at base_offset={}: record {} value length {} exceeds remaining {}",
                            base_offset,
                            rec_idx,
                            vl,
                            r.remaining()
                        ));
                    }
                    let v = r[..vl].to_vec();
                    r.advance(vl);
                    Some(v)
                } else {
                    None
                };
                let timestamp_ms = if (attributes & 0x08) != 0 {
                    max_ts
                } else {
                    first_ts.saturating_add(ts_delta)
                };
                out.push(KafkaRecord {
                    offset: base_offset.saturating_add(off_delta),
                    timestamp_ms,
                    key,
                    value,
                });
            }
            next_offset = Some(next_offset.map_or(batch_next, |prev| prev.max(batch_next)));
        } else if frame.len() >= 14 {
            // Legacy MessageSet v0 / v1: [crc:4][magic:1][attrs:1]([ts:8 if v1])[key:bytes][val:bytes]
            let magic = frame[4];
            if magic != 0 && magic != 1 {
                return Err(anyhow!(
                    "corrupted Kafka message frame at base_offset={}: unsupported magic={} (frame len={})",
                    base_offset,
                    magic,
                    frame.len()
                ));
            }
            if magic == 1 && frame.len() < 22 {
                return Err(anyhow!(
                    "corrupted Kafka legacy MessageSet v1 at base_offset={}: frame length {} < 22",
                    base_offset,
                    frame.len()
                ));
            }
            let attrs = frame[5];
            let compression = attrs & 0x07;
            if compression != 0 {
                return Err(anyhow!(
                    "FATAL_POLICY_ERROR: Unsupported compressed legacy Kafka MessageSet v{} (compression codec id={})",
                    magic,
                    compression
                ));
            }
            let batch_next = base_offset.saturating_add(1);
            next_offset = Some(next_offset.map_or(batch_next, |prev| prev.max(batch_next)));
            let mut r = if magic == 1 {
                &frame[14..]
            } else {
                &frame[6..]
            };
            let ts = if magic == 1 {
                i64::from_be_bytes(frame[6..14].try_into().unwrap())
            } else {
                0
            };
            let key = read_kafka_nullable_bytes(&mut r)?;
            let value = read_kafka_nullable_bytes(&mut r)?;
            out.push(KafkaRecord {
                offset: base_offset,
                timestamp_ms: ts,
                key,
                value,
            });
        } else {
            return Err(anyhow!(
                "corrupted Kafka non-v2 frame at base_offset={}: frame length {} < 14",
                base_offset,
                frame.len()
            ));
        }
        pos = end;
    }
    Ok(DecodedBatches {
        records: out,
        next_offset,
        first_batch_truncated,
    })
}

/// Decodes Kafka `Fetch` record bytes (supports both RecordBatch v2 + GZIP/Snappy and legacy MessageSet v0/v1).
pub fn decode_record_batches(raw: &[u8]) -> Result<Vec<KafkaRecord>> {
    Ok(decode_record_batches_ex(raw, &[])?.records)
}

#[derive(Debug, Clone)]
pub struct BrokerEndpoint {
    pub node_id: i32,
    pub host: String,
    pub port: u16,
}

#[derive(Debug, Clone)]
pub struct PartitionMeta {
    pub partition_id: i32,
    pub leader: i32,
    pub error_code: i16,
}

impl PartitionMeta {
    pub fn is_healthy(&self) -> bool {
        self.error_code == 0 && self.leader >= 0
    }
}

#[derive(Debug, Clone)]
pub struct TopicMeta {
    pub name: String,
    pub is_internal: bool,
    pub error_code: i16,
    pub partitions: Vec<PartitionMeta>,
}

impl TopicMeta {
    pub fn is_healthy(&self) -> bool {
        self.error_code == 0
    }
}

#[derive(Debug, Clone)]
pub struct ClusterMetadata {
    pub brokers: Vec<BrokerEndpoint>,
    pub topics: Vec<TopicMeta>,
}

pub(crate) fn decompress_kafka_snappy(input: &[u8]) -> Result<Vec<u8>> {
    const XERIAL_MAGIC: &[u8; 8] = b"\x82SNAPPY\x00";
    let mut decoder = snap::raw::Decoder::new();
    if input.len() >= 16 && &input[..8] == XERIAL_MAGIC {
        let mut out = Vec::new();
        let mut pos = 16usize; // skip 8-byte magic + 4-byte version + 4-byte compat
        let mut total_decompressed: u64 = 0;
        while pos + 4 <= input.len() {
            let chunk_len = u32::from_be_bytes(input[pos..pos + 4].try_into().unwrap()) as usize;
            pos += 4;
            if chunk_len == 0 {
                continue;
            }
            let Some(end) = pos.checked_add(chunk_len) else {
                return Err(anyhow!(
                    "Kafka xerial Snappy chunk length overflow at offset {}",
                    pos
                ));
            };
            if end > input.len() {
                return Err(anyhow!("truncated xerial Snappy chunk in Kafka RecordBatch"));
            }
            let chunk = &input[pos..end];
            let expected_len = snap::raw::decompress_len(chunk)
                .map_err(|e| anyhow!("Kafka xerial Snappy invalid block header: {}", e))?
                as u64;
            total_decompressed = total_decompressed.checked_add(expected_len).ok_or_else(|| {
                anyhow!("FATAL_POLICY_ERROR: Kafka Snappy RecordBatch decompressed size overflow")
            })?;
            if total_decompressed > MAX_DECOMPRESSED_BATCH_BYTES {
                return Err(anyhow!(
                    "FATAL_POLICY_ERROR: Kafka Snappy RecordBatch decompressed size ({} bytes) exceeds {} bytes limit",
                    total_decompressed,
                    MAX_DECOMPRESSED_BATCH_BYTES
                ));
            }
            let block = decoder
                .decompress_vec(chunk)
                .map_err(|e| anyhow!("Kafka xerial Snappy decompress failed: {}", e))?;
            out.extend_from_slice(&block);
            pos = end;
        }
        if pos != input.len() {
            return Err(anyhow!(
                "truncated trailing header in xerial Snappy Kafka RecordBatch ({} leftover bytes)",
                input.len() - pos
            ));
        }
        Ok(out)
    } else {
        let expected_len = snap::raw::decompress_len(input)
            .map_err(|e| anyhow!("Kafka raw Snappy invalid block header: {}", e))?
            as u64;
        if expected_len > MAX_DECOMPRESSED_BATCH_BYTES {
            return Err(anyhow!(
                "FATAL_POLICY_ERROR: Kafka Snappy RecordBatch decompressed size ({} bytes) exceeds {} bytes limit",
                expected_len,
                MAX_DECOMPRESSED_BATCH_BYTES
            ));
        }
        decoder
            .decompress_vec(input)
            .map_err(|e| anyhow!("Kafka raw Snappy decompress failed: {}", e))
    }
}

pub(crate) fn xxh32(input: &[u8], seed: u32) -> u32 {
    const P1: u32 = 0x9E37_79B1;
    const P2: u32 = 0x85EB_CA77;
    const P3: u32 = 0xC2B2_AE3D;
    const P4: u32 = 0x27D4_EB2F;
    const P5: u32 = 0x1656_67B1;

    let mut pos = 0usize;
    let mut h32: u32 = if input.len() >= 16 {
        let mut v1 = seed.wrapping_add(P1).wrapping_add(P2);
        let mut v2 = seed.wrapping_add(P2);
        let mut v3 = seed;
        let mut v4 = seed.wrapping_sub(P1);
        while pos + 16 <= input.len() {
            let k1 = u32::from_le_bytes(input[pos..pos + 4].try_into().unwrap());
            let k2 = u32::from_le_bytes(input[pos + 4..pos + 8].try_into().unwrap());
            let k3 = u32::from_le_bytes(input[pos + 8..pos + 12].try_into().unwrap());
            let k4 = u32::from_le_bytes(input[pos + 12..pos + 16].try_into().unwrap());
            v1 = v1.wrapping_add(k1.wrapping_mul(P2)).rotate_left(13).wrapping_mul(P1);
            v2 = v2.wrapping_add(k2.wrapping_mul(P2)).rotate_left(13).wrapping_mul(P1);
            v3 = v3.wrapping_add(k3.wrapping_mul(P2)).rotate_left(13).wrapping_mul(P1);
            v4 = v4.wrapping_add(k4.wrapping_mul(P2)).rotate_left(13).wrapping_mul(P1);
            pos += 16;
        }
        v1.rotate_left(1)
            .wrapping_add(v2.rotate_left(7))
            .wrapping_add(v3.rotate_left(12))
            .wrapping_add(v4.rotate_left(18))
    } else {
        seed.wrapping_add(P5)
    };

    h32 = h32.wrapping_add(input.len() as u32);
    while pos + 4 <= input.len() {
        let k = u32::from_le_bytes(input[pos..pos + 4].try_into().unwrap());
        h32 = h32.wrapping_add(k.wrapping_mul(P3)).rotate_left(17).wrapping_mul(P4);
        pos += 4;
    }
    while pos < input.len() {
        h32 = h32
            .wrapping_add((input[pos] as u32).wrapping_mul(P5))
            .rotate_left(11)
            .wrapping_mul(P1);
        pos += 1;
    }
    h32 ^= h32 >> 15;
    h32 = h32.wrapping_mul(P2);
    h32 ^= h32 >> 13;
    h32 = h32.wrapping_mul(P3);
    h32 ^= h32 >> 16;
    h32
}

fn decompress_lz4_block(
    block: &[u8],
    out: &mut Vec<u8>,
    block_out_start: usize,
    b_indep: bool,
    max_output: usize,
) -> Result<()> {
    let mut pos = 0usize;
    while pos < block.len() {
        let token = block[pos];
        pos += 1;

        let mut lit_len = (token >> 4) as usize;
        if lit_len == 15 {
            loop {
                if pos >= block.len() {
                    return Err(anyhow!("Kafka LZ4 block truncated reading literal length"));
                }
                let ext = block[pos] as usize;
                pos += 1;
                lit_len = lit_len
                    .checked_add(ext)
                    .ok_or_else(|| anyhow!("Kafka LZ4 literal length overflow"))?;
                if ext != 255 {
                    break;
                }
            }
        }
        let lit_end = pos
            .checked_add(lit_len)
            .ok_or_else(|| anyhow!("Kafka LZ4 literal end overflow"))?;
        if lit_end > block.len() {
            return Err(anyhow!("Kafka LZ4 block truncated reading literals"));
        }
        let next_out_len = out
            .len()
            .checked_add(lit_len)
            .ok_or_else(|| anyhow!("FATAL_POLICY_ERROR: Kafka LZ4 decompressed size overflow"))?;
        if next_out_len > max_output {
            return Err(anyhow!(
                "FATAL_POLICY_ERROR: Kafka LZ4 RecordBatch decompressed size exceeds {} bytes limit",
                max_output
            ));
        }
        out.extend_from_slice(&block[pos..lit_end]);
        pos = lit_end;

        // End of block: last sequence contains literals only
        if pos == block.len() {
            break;
        }
        if pos + 2 > block.len() {
            return Err(anyhow!("Kafka LZ4 block truncated reading match offset"));
        }
        let offset = u16::from_le_bytes([block[pos], block[pos + 1]]) as usize;
        pos += 2;
        if offset == 0 {
            return Err(anyhow!("Kafka LZ4 invalid zero match offset"));
        }
        let min_start = if b_indep { block_out_start } else { 0 };
        let available = out.len().saturating_sub(min_start);
        if offset > available {
            return Err(anyhow!(
                "Kafka LZ4 match offset {} exceeds available window {} (independent={})",
                offset,
                available,
                b_indep
            ));
        }

        let mut match_len = ((token & 0x0F) as usize) + 4;
        if (token & 0x0F) == 15 {
            loop {
                if pos >= block.len() {
                    return Err(anyhow!("Kafka LZ4 block truncated reading match length"));
                }
                let ext = block[pos] as usize;
                pos += 1;
                match_len = match_len
                    .checked_add(ext)
                    .ok_or_else(|| anyhow!("Kafka LZ4 match length overflow"))?;
                if ext != 255 {
                    break;
                }
            }
        }
        let after_match_len = out
            .len()
            .checked_add(match_len)
            .ok_or_else(|| anyhow!("FATAL_POLICY_ERROR: Kafka LZ4 decompressed size overflow"))?;
        if after_match_len > max_output {
            return Err(anyhow!(
                "FATAL_POLICY_ERROR: Kafka LZ4 RecordBatch decompressed size exceeds {} bytes limit",
                max_output
            ));
        }

        let match_start = out.len() - offset;
        if offset >= match_len {
            out.extend_from_within(match_start..match_start + match_len);
        } else {
            // Overlapping match (e.g. offset == 1 RLE repeat)
            out.reserve(match_len);
            for i in 0..match_len {
                let b = out[match_start + i];
                out.push(b);
            }
        }
    }
    Ok(())
}

/// Pure-Rust LZ4 Frame Format decoder (magic `0x184D2204`, independent & dependent blocks,
/// optional content size / block checksums / content checksum, with 64 MiB bomb cap).
pub(crate) fn decompress_kafka_lz4(input: &[u8]) -> Result<Vec<u8>> {
    const LZ4_FRAME_MAGIC: u32 = 0x184D_2204;
    const LZ4_SKIPPABLE_MIN: u32 = 0x184D_2A50;
    const LZ4_SKIPPABLE_MAX: u32 = 0x184D_2A5F;
    let max_output = MAX_DECOMPRESSED_BATCH_BYTES as usize;

    if input.len() < 7 {
        return Err(anyhow!("Kafka LZ4 frame too short ({} bytes)", input.len()));
    }
    let mut out = Vec::new();
    let mut pos = 0usize;

    while pos < input.len() {
        if pos + 4 > input.len() {
            return Err(anyhow!("Kafka LZ4 truncated frame magic"));
        }
        let frame_start = pos;
        let magic = u32::from_le_bytes(input[pos..pos + 4].try_into().unwrap());
        pos += 4;

        if (LZ4_SKIPPABLE_MIN..=LZ4_SKIPPABLE_MAX).contains(&magic) {
            if pos + 4 > input.len() {
                return Err(anyhow!("Kafka LZ4 truncated skippable frame size"));
            }
            let skip_len = u32::from_le_bytes(input[pos..pos + 4].try_into().unwrap()) as usize;
            pos = pos
                .checked_add(4)
                .and_then(|p| p.checked_add(skip_len))
                .filter(|&end| end <= input.len())
                .ok_or_else(|| anyhow!("Kafka LZ4 truncated skippable frame body"))?;
            continue;
        }
        if magic != LZ4_FRAME_MAGIC {
            return Err(anyhow!(
                "Kafka LZ4 invalid frame magic: 0x{:08x} (expected 0x184D2204)",
                magic
            ));
        }

        let desc_start = pos;
        if pos + 2 > input.len() {
            return Err(anyhow!("Kafka LZ4 truncated frame descriptor"));
        }
        let flg = input[pos];
        let bd = input[pos + 1];
        pos += 2;

        let version = (flg >> 6) & 0x03;
        if version != 0x01 {
            return Err(anyhow!("Kafka LZ4 unsupported frame version {}", version));
        }
        if (flg & 0x02) != 0 {
            return Err(anyhow!("Kafka LZ4 reserved FLG bit set: 0x{:02x}", flg));
        }
        let b_indep = (flg & 0x20) != 0;
        let b_checksum = (flg & 0x10) != 0;
        let has_content_size = (flg & 0x08) != 0;
        let c_checksum = (flg & 0x04) != 0;
        let has_dict_id = (flg & 0x01) != 0;

        let block_max_id = (bd >> 4) & 0x07;
        if !(4..=7).contains(&block_max_id) {
            return Err(anyhow!("Kafka LZ4 invalid BD block max size id {}", block_max_id));
        }

        let expected_content_size = if has_content_size {
            if pos + 8 > input.len() {
                return Err(anyhow!("Kafka LZ4 truncated content size field"));
            }
            let sz = u64::from_le_bytes(input[pos..pos + 8].try_into().unwrap());
            pos += 8;
            if sz > MAX_DECOMPRESSED_BATCH_BYTES
                || (out.len() as u64).saturating_add(sz) > MAX_DECOMPRESSED_BATCH_BYTES
            {
                return Err(anyhow!(
                    "FATAL_POLICY_ERROR: Kafka LZ4 RecordBatch declared content size ({} bytes) exceeds {} bytes limit",
                    sz,
                    MAX_DECOMPRESSED_BATCH_BYTES
                ));
            }
            Some(sz)
        } else {
            None
        };

        if has_dict_id {
            if pos + 4 > input.len() {
                return Err(anyhow!("Kafka LZ4 truncated dictionary id"));
            }
            return Err(anyhow!(
                "FATAL_POLICY_ERROR: Kafka LZ4 preset dictionary frames are not supported"
            ));
        }

        let desc_end = pos;
        if pos >= input.len() {
            return Err(anyhow!("Kafka LZ4 truncated header checksum"));
        }
        let hc = input[pos];
        pos += 1;

        let std_hc = ((xxh32(&input[desc_start..desc_end], 0) >> 8) & 0xFF) as u8;
        let kafka_legacy_hc = ((xxh32(&input[frame_start..desc_end], 0) >> 8) & 0xFF) as u8;
        if hc != std_hc && hc != kafka_legacy_hc {
            return Err(anyhow!(
                "Kafka LZ4 header checksum mismatch: got 0x{:02x}, expected 0x{:02x}",
                hc,
                std_hc
            ));
        }

        let frame_out_start = out.len();
        loop {
            if pos + 4 > input.len() {
                return Err(anyhow!("Kafka LZ4 truncated block size"));
            }
            let block_hdr = u32::from_le_bytes(input[pos..pos + 4].try_into().unwrap());
            pos += 4;
            if block_hdr == 0 {
                break; // EndMark
            }
            let uncompressed = (block_hdr & 0x8000_0000) != 0;
            let block_len = (block_hdr & 0x7FFF_FFFF) as usize;
            let block_end = pos
                .checked_add(block_len)
                .ok_or_else(|| anyhow!("Kafka LZ4 block length overflow"))?;
            if block_end > input.len() {
                return Err(anyhow!("Kafka LZ4 truncated block payload"));
            }
            let block_bytes = &input[pos..block_end];
            pos = block_end;

            if b_checksum {
                if pos + 4 > input.len() {
                    return Err(anyhow!("Kafka LZ4 truncated block checksum"));
                }
                let expected_bchk = u32::from_le_bytes(input[pos..pos + 4].try_into().unwrap());
                pos += 4;
                let actual_bchk = xxh32(block_bytes, 0);
                if actual_bchk != expected_bchk {
                    return Err(anyhow!(
                        "Kafka LZ4 block checksum mismatch: got 0x{:08x}, expected 0x{:08x}",
                        actual_bchk,
                        expected_bchk
                    ));
                }
            }

            let block_out_start = out.len();
            if uncompressed {
                let next_len = out.len().checked_add(block_len).ok_or_else(|| {
                    anyhow!("FATAL_POLICY_ERROR: Kafka LZ4 decompressed size overflow")
                })?;
                if next_len > max_output {
                    return Err(anyhow!(
                        "FATAL_POLICY_ERROR: Kafka LZ4 RecordBatch decompressed size exceeds {} bytes limit",
                        max_output
                    ));
                }
                out.extend_from_slice(block_bytes);
            } else {
                decompress_lz4_block(block_bytes, &mut out, block_out_start, b_indep, max_output)?;
            }
        }

        if c_checksum {
            if pos + 4 > input.len() {
                return Err(anyhow!("Kafka LZ4 truncated content checksum"));
            }
            let expected_cchk = u32::from_le_bytes(input[pos..pos + 4].try_into().unwrap());
            pos += 4;
            let actual_cchk = xxh32(&out[frame_out_start..], 0);
            if actual_cchk != expected_cchk {
                return Err(anyhow!(
                    "Kafka LZ4 content checksum mismatch: got 0x{:08x}, expected 0x{:08x}",
                    actual_cchk,
                    expected_cchk
                ));
            }
        }

        if let Some(expected_sz) = expected_content_size {
            let actual_sz = (out.len() - frame_out_start) as u64;
            if actual_sz != expected_sz {
                return Err(anyhow!(
                    "Kafka LZ4 content size mismatch: decoded {} bytes, header declared {}",
                    actual_sz,
                    expected_sz
                ));
            }
        }
    }

    Ok(out)
}

/// Streaming ZSTD decoder for Kafka RecordBatch compression codec=4 with 64 MiB decompression bomb cap.
pub(crate) fn decompress_kafka_zstd(input: &[u8]) -> Result<Vec<u8>> {
    let dec = zstd::stream::read::Decoder::new(input)
        .map_err(|e| anyhow!("Kafka ZSTD decoder init failed: {}", e))?;
    let mut limited = dec.take(MAX_DECOMPRESSED_BATCH_BYTES + 1);
    let mut out = Vec::new();
    limited
        .read_to_end(&mut out)
        .map_err(|e| anyhow!("Kafka ZSTD decompress failed: {}", e))?;
    if out.len() as u64 > MAX_DECOMPRESSED_BATCH_BYTES {
        return Err(anyhow!(
            "FATAL_POLICY_ERROR: Kafka ZSTD RecordBatch decompressed size exceeds {} bytes limit",
            MAX_DECOMPRESSED_BATCH_BYTES
        ));
    }
    Ok(out)
}

pub fn build_request_frame(
    api_key: i16,
    api_version: i16,
    correlation_id: i32,
    client_id: &str,
    body: &[u8],
) -> Vec<u8> {
    let mut payload = BytesMut::with_capacity(10 + client_id.len() + body.len());
    payload.put_i16(api_key);
    payload.put_i16(api_version);
    payload.put_i32(correlation_id);
    write_kafka_string(&mut payload, client_id);
    payload.put_slice(body);

    let mut frame = BytesMut::with_capacity(4 + payload.len());
    frame.put_i32(payload.len() as i32);
    frame.put_slice(&payload);
    frame.to_vec()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NegotiatedApiVersions {
    pub metadata: i16,
    pub list_offsets: i16,
    pub fetch: i16,
    pub produce: i16,
}

impl Default for NegotiatedApiVersions {
    fn default() -> Self {
        Self {
            metadata: 1,
            list_offsets: 1,
            fetch: 4,
            produce: 3,
        }
    }
}

pub fn parse_api_versions_v0_response(mut cur: &[u8]) -> Result<HashMap<i16, (i16, i16)>> {
    let err = try_get_i16(&mut cur)?;
    if err != 0 {
        return Err(KafkaProtocolError::new("ApiVersions", err, None).into());
    }
    let cnt = checked_array_len(try_get_i32(&mut cur)?, "ApiVersions")?;
    let mut map = HashMap::with_capacity(cnt);
    for _ in 0..cnt {
        let api_key = try_get_i16(&mut cur)?;
        let min_v = try_get_i16(&mut cur)?;
        let max_v = try_get_i16(&mut cur)?;
        map.insert(api_key, (min_v, max_v));
    }
    Ok(map)
}

fn negotiate_one(
    ranges: &HashMap<i16, (i16, i16)>,
    api_key: i16,
    preferred_min: i16,
    preferred_max: i16,
    fallback: i16,
) -> i16 {
    if let Some(&(min_v, max_v)) = ranges.get(&api_key) {
        let lo = min_v.max(preferred_min);
        let hi = max_v.min(preferred_max);
        if lo <= hi {
            return hi;
        }
        if fallback >= min_v && fallback <= max_v {
            return fallback;
        }
    }
    fallback
}

/// Negotiates compatible non-flexible API versions from broker `ApiVersions` response
/// (supports Kafka 0.11 through Kafka 4.0+ where Metadata v0..v3 were removed).
pub fn negotiate_api_versions(ranges: &HashMap<i16, (i16, i16)>) -> NegotiatedApiVersions {
    NegotiatedApiVersions {
        // Metadata v4..v7 are supported in Kafka 0.11..4.0+ (v4+ required in Kafka 4.0)
        metadata: negotiate_one(ranges, 3, 4, 7, 1),
        // ListOffsets v2 adds READ_COMMITTED isolation_level; fallback v1
        list_offsets: negotiate_one(ranges, 2, 1, 2, 1),
        // Fetch v4..v5 support RecordBatch v2 + READ_COMMITTED + aborted_transactions (supported in Kafka 4.0+)
        fetch: negotiate_one(ranges, 1, 4, 5, 4),
        // Produce v3..v7 support RecordBatch v2 (supported in Kafka 4.0+)
        produce: negotiate_one(ranges, 0, 3, 7, 3),
    }
}

pub fn build_metadata_request_body(topics: Option<&[String]>) -> Vec<u8> {
    build_metadata_request_body_versioned(topics, 1)
}

pub fn build_metadata_request_body_versioned(topics: Option<&[String]>, version: i16) -> Vec<u8> {
    let mut b = BytesMut::new();
    match topics {
        None => b.put_i32(-1),
        Some(list) => {
            b.put_i32(list.len() as i32);
            for t in list {
                write_kafka_string(&mut b, t);
            }
        }
    }
    if version >= 4 {
        b.put_i8(0); // allow_auto_topic_creation = false
    }
    b.to_vec()
}

pub fn parse_metadata_response_v1(cur: &[u8]) -> Result<ClusterMetadata> {
    parse_metadata_response_versioned(cur, 1)
}

pub fn parse_metadata_response_versioned(mut cur: &[u8], version: i16) -> Result<ClusterMetadata> {
    if version >= 3 {
        let _throttle_ms = try_get_i32(&mut cur)?;
    }
    let broker_cnt = checked_array_len(try_get_i32(&mut cur)?, "Metadata.brokers")?;
    let mut brokers = Vec::with_capacity(broker_cnt);
    for _ in 0..broker_cnt {
        let node_id = try_get_i32(&mut cur)?;
        let host = read_kafka_string(&mut cur)?;
        let port = try_get_i32(&mut cur)? as u16;
        let _rack = read_kafka_nullable_string(&mut cur)?;
        brokers.push(BrokerEndpoint { node_id, host, port });
    }
    if version >= 2 {
        let _cluster_id = read_kafka_nullable_string(&mut cur)?;
    }
    let _controller_id = try_get_i32(&mut cur)?;
    let topic_cnt = checked_array_len(try_get_i32(&mut cur)?, "Metadata.topics")?;
    let mut topics = Vec::with_capacity(topic_cnt);
    for _ in 0..topic_cnt {
        let err_code = try_get_i16(&mut cur)?;
        let name = read_kafka_string(&mut cur)?;
        let is_internal = try_get_i8(&mut cur)? != 0;
        let part_cnt = checked_array_len(try_get_i32(&mut cur)?, "Metadata.partitions")?;
        let mut partitions = Vec::with_capacity(part_cnt);
        for _ in 0..part_cnt {
            let p_err = try_get_i16(&mut cur)?;
            let partition_id = try_get_i32(&mut cur)?;
            let leader = try_get_i32(&mut cur)?;
            if version >= 7 {
                let _leader_epoch = try_get_i32(&mut cur)?;
            }
            let rep_cnt = checked_array_len(try_get_i32(&mut cur)?, "Metadata.replicas")?;
            for _ in 0..rep_cnt {
                let _ = try_get_i32(&mut cur)?;
            }
            let isr_cnt = checked_array_len(try_get_i32(&mut cur)?, "Metadata.isr")?;
            for _ in 0..isr_cnt {
                let _ = try_get_i32(&mut cur)?;
            }
            if version >= 5 {
                let off_cnt =
                    checked_array_len(try_get_i32(&mut cur)?, "Metadata.offline_replicas")?;
                for _ in 0..off_cnt {
                    let _ = try_get_i32(&mut cur)?;
                }
            }
            // Keep ALL partitions (including electing/leaderless ones where leader == -1 or p_err != 0)
            // so callers never silently lose splits or shrink partition count for murmur2 routing.
            partitions.push(PartitionMeta {
                partition_id,
                leader,
                error_code: p_err,
            });
        }
        if err_code == 29 || err_code == 31 {
            return Err(KafkaProtocolError::new("Metadata", err_code, Some(name)).into());
        }
        partitions.sort_by_key(|p| p.partition_id);
        topics.push(TopicMeta {
            name,
            is_internal,
            error_code: err_code,
            partitions,
        });
    }
    Ok(ClusterMetadata { brokers, topics })
}

pub fn build_list_offsets_v1_body(topic: &str, partition: i32, timestamp: i64) -> Vec<u8> {
    build_list_offsets_body_versioned(topic, partition, timestamp, 1)
}

pub fn build_list_offsets_body_versioned(
    topic: &str,
    partition: i32,
    timestamp: i64,
    version: i16,
) -> Vec<u8> {
    let mut b = BytesMut::new();
    b.put_i32(-1); // replica_id
    if version >= 2 {
        b.put_i8(1); // isolation_level = READ_COMMITTED
    }
    b.put_i32(1); // 1 topic
    write_kafka_string(&mut b, topic);
    b.put_i32(1); // 1 partition
    b.put_i32(partition);
    b.put_i64(timestamp);
    b.to_vec()
}

pub fn parse_list_offsets_v1_response(cur: &[u8]) -> Result<i64> {
    parse_list_offsets_response_versioned(cur, 1)
}

pub fn parse_list_offsets_response_versioned(mut cur: &[u8], version: i16) -> Result<i64> {
    if version >= 2 {
        let _throttle_ms = try_get_i32(&mut cur)?;
    }
    let tcnt = try_get_i32(&mut cur)?;
    if tcnt <= 0 {
        return Err(anyhow!("empty ListOffsets response"));
    }
    let _topic = read_kafka_string(&mut cur)?;
    let pcnt = try_get_i32(&mut cur)?;
    if pcnt <= 0 {
        return Err(anyhow!("empty ListOffsets partition list"));
    }
    let _part = try_get_i32(&mut cur)?;
    let err = try_get_i16(&mut cur)?;
    let _ts = try_get_i64(&mut cur)?;
    let offset = try_get_i64(&mut cur)?;
    if err != 0 {
        return Err(KafkaProtocolError::new("ListOffsets", err, None).into());
    }
    Ok(offset)
}

pub fn build_fetch_v4_body(
    topic: &str,
    partition: i32,
    fetch_offset: i64,
    max_wait_ms: i32,
    max_bytes: i32,
) -> Vec<u8> {
    build_fetch_body_versioned(topic, partition, fetch_offset, max_wait_ms, max_bytes, 4)
}

pub fn build_fetch_body_versioned(
    topic: &str,
    partition: i32,
    fetch_offset: i64,
    max_wait_ms: i32,
    max_bytes: i32,
    version: i16,
) -> Vec<u8> {
    let mut b = BytesMut::new();
    b.put_i32(-1); // replica_id
    b.put_i32(max_wait_ms);
    b.put_i32(1); // min_bytes
    b.put_i32(max_bytes);
    b.put_i8(1); // isolation_level = READ_COMMITTED
    b.put_i32(1); // 1 topic
    write_kafka_string(&mut b, topic);
    b.put_i32(1); // 1 partition
    b.put_i32(partition);
    b.put_i64(fetch_offset);
    if version >= 5 {
        b.put_i64(-1); // log_start_offset (added in FetchRequest v5)
    }
    b.put_i32(max_bytes);
    b.to_vec()
}

pub struct FetchPartitionResult {
    pub high_watermark: i64,
    pub last_stable_offset: i64,
    pub records: Vec<KafkaRecord>,
    pub next_offset: Option<i64>,
    pub first_batch_truncated: bool,
}

pub fn parse_fetch_v4_response(cur: &[u8]) -> Result<FetchPartitionResult> {
    parse_fetch_response_versioned(cur, 4)
}

pub fn parse_fetch_response_versioned(mut cur: &[u8], version: i16) -> Result<FetchPartitionResult> {
    let _throttle_ms = try_get_i32(&mut cur)?;
    let tcnt = try_get_i32(&mut cur)?;
    if tcnt <= 0 {
        return Ok(FetchPartitionResult {
            high_watermark: 0,
            last_stable_offset: 0,
            records: Vec::new(),
            next_offset: None,
            first_batch_truncated: false,
        });
    }
    let _topic = read_kafka_string(&mut cur)?;
    let pcnt = try_get_i32(&mut cur)?;
    if pcnt <= 0 {
        return Ok(FetchPartitionResult {
            high_watermark: 0,
            last_stable_offset: 0,
            records: Vec::new(),
            next_offset: None,
            first_batch_truncated: false,
        });
    }
    let _part = try_get_i32(&mut cur)?;
    let err = try_get_i16(&mut cur)?;
    let high_watermark = try_get_i64(&mut cur)?;
    let last_stable_offset = try_get_i64(&mut cur)?;
    if version >= 5 {
        let _log_start_offset = try_get_i64(&mut cur)?;
    }
    let aborted_cnt = checked_array_len(try_get_i32(&mut cur)?, "Fetch.aborted_transactions")?;
    let mut aborted = Vec::with_capacity(aborted_cnt);
    for _ in 0..aborted_cnt {
        let producer_id = try_get_i64(&mut cur)?;
        let first_offset = try_get_i64(&mut cur)?;
        aborted.push(AbortedTransaction {
            producer_id,
            first_offset,
        });
    }
    let rec_bytes = read_kafka_nullable_bytes(&mut cur)?.unwrap_or_default();
    if err != 0 {
        return Err(KafkaProtocolError::new("Fetch", err, None).into());
    }
    let decoded = if rec_bytes.is_empty() {
        DecodedBatches {
            records: Vec::new(),
            next_offset: None,
            first_batch_truncated: false,
        }
    } else {
        decode_record_batches_ex(&rec_bytes, &aborted)?
    };
    Ok(FetchPartitionResult {
        high_watermark,
        last_stable_offset,
        records: decoded.records,
        next_offset: decoded.next_offset,
        first_batch_truncated: decoded.first_batch_truncated,
    })
}

pub fn build_produce_v3_body(
    acks: i16,
    timeout_ms: i32,
    topic: &str,
    partition: i32,
    record_batch_bytes: &[u8],
) -> Vec<u8> {
    let mut b = BytesMut::new();
    write_kafka_nullable_string(&mut b, None); // transactional_id
    b.put_i16(acks);
    b.put_i32(timeout_ms);
    b.put_i32(1); // 1 topic
    write_kafka_string(&mut b, topic);
    b.put_i32(1); // 1 partition
    b.put_i32(partition);
    write_kafka_bytes(&mut b, record_batch_bytes);
    b.to_vec()
}

pub fn parse_produce_v3_response(mut cur: &[u8]) -> Result<i64> {
    let tcnt = try_get_i32(&mut cur)?;
    if tcnt <= 0 {
        return Err(anyhow!("empty Produce response"));
    }
    let _topic = read_kafka_string(&mut cur)?;
    let pcnt = try_get_i32(&mut cur)?;
    if pcnt <= 0 {
        return Err(anyhow!("empty Produce partition response"));
    }
    let _part = try_get_i32(&mut cur)?;
    let err = try_get_i16(&mut cur)?;
    let base_offset = try_get_i64(&mut cur)?;
    let _log_append_time = try_get_i64(&mut cur)?;
    if err != 0 {
        return Err(KafkaProtocolError::new("Produce", err, None).into());
    }
    Ok(base_offset)
}
