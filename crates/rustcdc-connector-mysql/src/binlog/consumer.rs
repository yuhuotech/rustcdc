use super::gtid::parse_gtid_set_to_sids;
use super::raw_row::decode_rows_event_pairs;
use super::row_convert::binlog_rows_to_events_with_tz_and_adjuster;
use super::tx::{
    BinlogTxAccumulator, BinlogTxAction, DEFAULT_TX_SPILL_THRESHOLD_BYTES, MAX_TX_BUFFER_BYTES,
    TX_SPILL_CHUNK_MAX_BYTES, TX_SPILL_CHUNK_MAX_ROWS,
};
use super::BinlogMessage;
use anyhow::{anyhow, Context, Result};
use futures::StreamExt;
use mysql_async::binlog::events::{EventData, RowsEventData, TableMapEvent};
use mysql_async::{BinlogStreamRequest, Conn, OptsBuilder, SslOpts};
use rustcdc_protocol::{BinlogPosition, ChangeEvent, DataSourceSpec, DmlOp};
use rustcdc_schema::TableSchema;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tracing::{debug, info, warn};

/// Computes standard IEEE 802.3 CRC32 (matching MySQL's `binlog_checksum=CRC32`).
pub(super) fn ieee_crc32(parts: &[&[u8]]) -> u32 {
    let mut crc: u32 = 0xFFFF_FFFF;
    for chunk in parts {
        for &byte in *chunk {
            crc ^= byte as u32;
            for _ in 0..8 {
                let mask = (crc & 1).wrapping_neg();
                crc = (crc >> 1) ^ (0xEDB8_8320 & mask);
            }
        }
    }
    !crc
}

fn is_valid_binlog_filename_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'_' | b'/' | b'+')
}

/// Extracts and validates the binlog filename from a `RotateEvent`, stripping any unstripped
/// trailing 4-byte CRC32 checksum attached to pre-FDE Fake RotateEvents (MySQL 5.7/8.0/9.x).
pub(crate) fn sanitize_rotate_event_filename(
    raw_name: &[u8],
    header_bytes: &[u8; 19],
    raw_event_data: &[u8],
    checksum_already_stripped: bool,
    seen_fde: bool,
    server_uses_crc32: bool,
    is_fake_rotate: bool,
) -> Result<String> {
    let mut slice = raw_name;
    if !checksum_already_stripped && !seen_fde && slice.len() > 4 && raw_event_data.len() >= 12 {
        let tail = &raw_event_data[raw_event_data.len() - 4..];
        let tail_u32 = u32::from_le_bytes([tail[0], tail[1], tail[2], tail[3]]);
        let computed = ieee_crc32(&[header_bytes, &raw_event_data[..raw_event_data.len() - 4]]);
        let prefix = &slice[..slice.len() - 4];
        let crc_matches = computed == tail_u32;
        let zero_checksum_on_fake = server_uses_crc32 && is_fake_rotate && tail == [0, 0, 0, 0];
        let non_filename_tail = server_uses_crc32
            && is_fake_rotate
            && !prefix.is_empty()
            && prefix.iter().all(|&b| is_valid_binlog_filename_byte(b))
            && !tail.iter().all(|&b| is_valid_binlog_filename_byte(b));
        if crc_matches || zero_checksum_on_fake || non_filename_tail {
            slice = prefix;
        }
    }
    if slice.is_empty() {
        return Ok(String::new());
    }
    let name = std::str::from_utf8(slice).map_err(|_| {
        anyhow!(
            "Invalid non-UTF8 binlog filename in RotateEvent (raw bytes={:?})",
            raw_name
        )
    })?;
    if !name.bytes().all(is_valid_binlog_filename_byte) {
        return Err(anyhow!(
            "Invalid characters in RotateEvent binlog filename {:?} (raw bytes={:?})",
            name,
            raw_name
        ));
    }
    Ok(name.to_string())
}
pub type TableFilterFn = Arc<dyn Fn(&str, &str) -> bool + Send + Sync>;
pub type RowSkipPredicateFn = Arc<
    dyn Fn(&str, &str, &BinlogPosition, Option<&(String, u64)>, Option<i64>) -> bool
        + Send
        + Sync,
>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RawBinlogEventAction {
    DecodeNormally,
    HeartbeatV2,
}

/// Inspects raw MySQL binlog event type codes that `mysql_common 0.32.4` either rejects or
/// silently returns `Ok(None)` for before calling `ev.read_data()`.
pub(crate) fn classify_raw_binlog_event_type(
    event_type_raw: u8,
    file: &str,
    next_log_pos: u64,
) -> Result<RawBinlogEventAction> {
    match event_type_raw {
        // Event type 40 (0x28): MySQL 8.0 TRANSACTION_PAYLOAD_EVENT (ZSTD-compressed tx).
        40 => Err(anyhow!(
            "FATAL_POLICY_ERROR: 源 MySQL 开启了 binlog_transaction_compression=ON (遇到 TRANSACTION_PAYLOAD_EVENT at {}:{}), 当前引擎拒绝静默跳过压缩事务，请在源库或复制会话关闭 binlog_transaction_compression",
            file,
            next_log_pos
        )),
        // Event type 41 (0x29): MySQL 8.0.26+/8.4 HEARTBEAT_LOG_EVENT_V2.
        41 => Ok(RawBinlogEventAction::HeartbeatV2),
        // Event type 42 (0x2A): MySQL 8.4+ GTID_TAGGED_LOG_EVENT.
        42 => Err(anyhow!(
            "FATAL_POLICY_ERROR: 源 MySQL 使用了 MySQL 8.4 GTID_TAGGED_LOG_EVENT (type=42 at {}:{}), 当前引擎拒绝静默跳过带标签 GTID 事务，请关闭源库 tagged GTID 或改用无标签 GTID",
            file,
            next_log_pos
        )),
        _ => Ok(RawBinlogEventAction::DecodeNormally),
    }
}

/// Delivers `msg` (if any) before committing `next_pos` onto `position`.
/// If `on_message` fails, rolls `position` back to `rollback_pos` so reusing the consumer
/// never skips an unacknowledged transaction, DDL, rotate, or uncommitted XA prepare (CONN-P1-4).
pub(crate) async fn deliver_with_position_guard<F, Fut>(
    position: &mut BinlogPosition,
    rollback_pos: BinlogPosition,
    next_pos: BinlogPosition,
    msg: Option<BinlogMessage>,
    on_message: &mut F,
) -> Result<()>
where
    F: FnMut(BinlogMessage) -> Fut,
    Fut: std::future::Future<Output = Result<()>>,
{
    if let Some(m) = msg {
        if let Err(err) = on_message(m).await {
            *position = rollback_pos;
            return Err(err);
        }
    }
    *position = next_pos;
    Ok(())
}

/// Delivers either an ordinary `BinlogTxAction::message` or a large spilled transaction in
/// deterministic fixed-size chunks before advancing `position` to `next_pos`. Any error on any
/// chunk rolls `position` back to `rollback_pos` and unlinks the temporary spill file on drop.
pub(crate) async fn deliver_tx_action_with_position_guard<F, Fut>(
    position: &mut BinlogPosition,
    rollback_pos: BinlogPosition,
    next_pos: BinlogPosition,
    action: BinlogTxAction,
    on_message: &mut F,
) -> Result<()>
where
    F: FnMut(BinlogMessage) -> Fut,
    Fut: std::future::Future<Output = Result<()>>,
{
    if let Some(spilled) = action.spilled_commit {
        let mut reader = match spilled.into_chunk_reader() {
            Ok(r) => r,
            Err(err) => {
                *position = rollback_pos;
                return Err(err);
            }
        };
        let mut current = match reader.next_chunk(TX_SPILL_CHUNK_MAX_ROWS, TX_SPILL_CHUNK_MAX_BYTES)
        {
            Ok(c) => c,
            Err(err) => {
                *position = rollback_pos;
                return Err(err);
            }
        };
        let mut seq: u32 = 0;
        let mut first_bytes_read = reader.bytes_read;
        while let Some(events) = current {
            let next_chunk =
                match reader.next_chunk(TX_SPILL_CHUNK_MAX_ROWS, TX_SPILL_CHUNK_MAX_BYTES) {
                    Ok(c) => c,
                    Err(err) => {
                        *position = rollback_pos;
                        return Err(err);
                    }
                };
            let is_tx_end = next_chunk.is_none();
            let msg = BinlogMessage::Transaction {
                events,
                position: reader.position.clone(),
                label_pos: None,
                tx_gtid: reader.tx_gtid.clone(),
                event_ts_ms: reader.event_ts_ms,
                bytes_read: std::mem::take(&mut first_bytes_read),
                chunk_seq: Some(seq),
                is_tx_end,
            };
            if let Err(err) = on_message(msg).await {
                *position = rollback_pos;
                return Err(err);
            }
            seq = seq.saturating_add(1);
            current = next_chunk;
        }
        *position = next_pos;
        return Ok(());
    }
    deliver_with_position_guard(position, rollback_pos, next_pos, action.message, on_message).await
}

/// Resolves whether the actual MySQL dump stream will run in GTID mode (`COM_BINLOG_DUMP_GTID`)
/// along with its parsed `Sid` list. Falling back to File+Pos dump when `gtid_set` is empty must
/// return `stream_uses_gtid = false` so `BinlogTxAccumulator` never corrupts `position.gtid_set`
/// into a single-GNO set.
pub(crate) fn resolve_stream_gtid_sids(
    use_gtid: bool,
    gtid_set: Option<&str>,
) -> Result<(bool, Vec<mysql_async::Sid<'static>>)> {
    if !use_gtid {
        return Ok((false, Vec::new()));
    }
    let sids = match gtid_set {
        Some(gtid_str) if !gtid_str.trim().is_empty() => parse_gtid_set_to_sids(gtid_str)?,
        _ => Vec::new(),
    };
    let stream_uses_gtid = !sids.is_empty();
    Ok((stream_uses_gtid, sids))
}

/// Returns true iff a binlog Heartbeat / HeartbeatV2 event may safely advance the live file offset.
/// Must never advance while inside a transaction OR after a `GtidEvent` whose `BEGIN`/`RowsEvent`
/// has not yet arrived (`pending_gtid.is_some()`).
pub(crate) fn should_advance_pos_on_heartbeat(
    in_tx: bool,
    pending_gtid: Option<&(String, u64)>,
    next_log_pos: u64,
    current_pos: u64,
) -> bool {
    !in_tx && pending_gtid.is_none() && next_log_pos > current_pos
}

/// Pure-Rust streaming MySQL Binlog CDC consumer supporting both GTID and File+Position resumption.
pub struct MysqlBinlogConsumer {
    ds: DataSourceSpec,
    server_id: u32,
    position: BinlogPosition,
    use_gtid: bool,
    heartbeat_interval_ms: u64,
    tcp_keepalive_ms: u32,
    connect_timeout_secs: u64,
    connect_max_retries: u32,
    enable_time_adjuster: bool,
    timezone: String,
    table_filter: Option<TableFilterFn>,
    before_row_predicate: Option<TableFilterFn>,
    min_event_ts_ms: Option<i64>,
    pub(super) row_skip_predicate: Option<RowSkipPredicateFn>,
    max_tx_buffer_bytes: usize,
    tx_spill_dir: Option<PathBuf>,
    tx_spill_threshold_bytes: usize,
    streaming_large_tx: bool,
    table_maps: HashMap<u64, TableMapEvent<'static>>,
}

impl MysqlBinlogConsumer {
    pub fn new(
        ds: DataSourceSpec,
        server_id: u32,
        start_pos: BinlogPosition,
        use_gtid: bool,
    ) -> Self {
        Self {
            ds,
            server_id,
            position: start_pos,
            use_gtid,
            heartbeat_interval_ms: 30_000,
            tcp_keepalive_ms: 30_000,
            connect_timeout_secs: 15,
            connect_max_retries: 3,
            enable_time_adjuster: true,
            timezone: "Asia/Shanghai".to_string(),
            table_filter: None,
            before_row_predicate: None,
            min_event_ts_ms: None,
            row_skip_predicate: None,
            max_tx_buffer_bytes: MAX_TX_BUFFER_BYTES,
            tx_spill_dir: None,
            tx_spill_threshold_bytes: DEFAULT_TX_SPILL_THRESHOLD_BYTES,
            streaming_large_tx: false,
            table_maps: HashMap::new(),
        }
    }

    pub fn with_heartbeat_interval_ms(mut self, ms: u64) -> Self {
        if ms >= 1000 {
            self.heartbeat_interval_ms = ms;
        }
        self
    }

    pub fn with_connect_keep_alive_interval_ms(mut self, ms: u64) -> Self {
        if ms >= 1000 {
            let clamped = ms.min(300_000);
            self.tcp_keepalive_ms = clamped as u32;
            self.heartbeat_interval_ms = self.heartbeat_interval_ms.min(clamped);
        }
        self
    }

    pub fn with_enable_time_adjuster(mut self, enabled: bool) -> Self {
        self.enable_time_adjuster = enabled;
        self
    }

    pub fn with_connect_timeout_secs(mut self, secs: u64) -> Self {
        if secs >= 1 {
            self.connect_timeout_secs = secs.min(600);
        }
        self
    }

    pub fn with_connect_max_retries(mut self, retries: u32) -> Self {
        self.connect_max_retries = retries.min(20);
        self
    }

    pub fn with_timezone(mut self, tz: impl Into<String>) -> Self {
        let s = tz.into();
        if !s.trim().is_empty() {
            self.timezone = s;
        }
        self
    }

    pub fn with_table_filter<F>(mut self, filter: F) -> Self
    where
        F: Fn(&str, &str) -> bool + Send + Sync + 'static,
    {
        self.table_filter = Some(Arc::new(filter));
        self
    }

    /// Controls whether full UPDATE pre-images (`before_row`) are decoded and retained per table.
    /// Returning `false` for tables without row-level `where_filter` cuts UPDATE memory & CPU ~50%.
    pub fn with_before_row_predicate<F>(mut self, predicate: F) -> Self
    where
        F: Fn(&str, &str) -> bool + Send + Sync + 'static,
    {
        self.before_row_predicate = Some(Arc::new(predicate));
        self
    }

    pub fn with_max_tx_buffer_bytes(mut self, max_bytes: usize) -> Self {
        if max_bytes > 0 {
            self.max_tx_buffer_bytes = max_bytes;
        }
        self
    }

    pub fn with_tx_spill_dir(mut self, dir: PathBuf) -> Self {
        self.tx_spill_dir = Some(dir);
        self
    }

    pub fn with_tx_spill_threshold_bytes(mut self, threshold_bytes: usize) -> Self {
        if threshold_bytes > 0 {
            self.tx_spill_threshold_bytes = threshold_bytes;
        }
        self
    }

    /// Enables WeData/Flink-CDC-style unbounded streaming emit for ordinary `BEGIN` transactions
    /// exceeding `tx_spill_threshold_bytes` (no single-tx size cap, bounded memory, zero spill I/O).
    pub fn with_streaming_large_tx(mut self, enabled: bool) -> Self {
        self.streaming_large_tx = enabled;
        self
    }

    /// Skips decoding `RowsEvent`s whose event timestamp is strictly below `min_ts_ms` BEFORE
    /// schema column-count validation, preventing historical pre-filter events from failing on
    /// post-DDL live schema column counts (CORE-P0-7).
    pub fn with_min_event_ts_ms(mut self, min_ts_ms: Option<i64>) -> Self {
        self.min_event_ts_ms = min_ts_ms;
        self
    }

    /// Skips decoding `RowsEvent`s when `f(db, table, event_pos, pending_gtid, event_ts_ms)` returns `true`
    /// BEFORE schema column-count validation (e.g. events at/before `committed_pos` or `snap_low_wm`).
    pub fn with_row_skip_predicate<F>(mut self, f: F) -> Self
    where
        F: Fn(&str, &str, &BinlogPosition, Option<&(String, u64)>, Option<i64>) -> bool
            + Send
            + Sync
            + 'static,
    {
        self.row_skip_predicate = Some(Arc::new(f));
        self
    }

    pub fn current_position(&self) -> &BinlogPosition {
        &self.position
    }

    /// Resolves the TCP endpoint for Binlog streaming. For OceanBase MySQL mode (or any MySQL source
    /// with a dedicated Binlog service), honors `obbinlog_host`/`binlog_host` and `obbinlog_port`/`binlog_port`
    /// from `ds.extra_config`, falling back cleanly to `(ds.host, ds.port)`.
    pub fn resolve_binlog_endpoint(ds: &DataSourceSpec) -> (String, u16) {
        let host = ["obbinlog_host", "binlog_host"]
            .iter()
            .find_map(|k| {
                ds.extra_config
                    .get(*k)
                    .and_then(|v| v.as_str())
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
            })
            .unwrap_or(&ds.host)
            .to_string();
        let port = ["obbinlog_port", "binlog_port"]
            .iter()
            .find_map(|k| {
                ds.extra_config.get(*k).and_then(|v| {
                    v.as_u64()
                        .and_then(|n| u16::try_from(n).ok())
                        .or_else(|| v.as_str().and_then(|s| s.trim().parse::<u16>().ok()))
                })
            })
            .filter(|&p| p > 0)
            .unwrap_or(ds.port);
        (host, port)
    }

    /// Streams decoded Binlog events until `stop_rx` signals cancellation or the connection drops.
    /// The caller provides a schema lookup callback and an event handler.
    pub async fn run_stream<FSchema, FEvent, FutEvent>(
        &mut self,
        mut schema_lookup: FSchema,
        mut on_message: FEvent,
        mut stop_rx: tokio::sync::watch::Receiver<bool>,
    ) -> Result<()>
    where
        FSchema: FnMut(&str, &str) -> Option<TableSchema>,
        FEvent: FnMut(BinlogMessage) -> FutEvent,
        FutEvent: std::future::Future<Output = Result<()>>,
    {
        let (binlog_host, binlog_port) = Self::resolve_binlog_endpoint(&self.ds);
        let mut opts = OptsBuilder::default()
            .ip_or_hostname(binlog_host.clone())
            .tcp_port(binlog_port)
            .user(Some(self.ds.username.clone()))
            .pass(Some(self.ds.password.clone()))
            .tcp_keepalive(Some(self.tcp_keepalive_ms))
            .max_allowed_packet(Some(1024 * 1024 * 1024));
        if self.ds.verify_ssl {
            opts = opts.ssl_opts(SslOpts::default());
        }
        let total_attempts = self.connect_max_retries.saturating_add(1).max(1);
        let timeout_secs = self.connect_timeout_secs.max(1);
        let mut last_err: Option<anyhow::Error> = None;
        let mut conn_opt: Option<Conn> = None;
        for attempt in 1..=total_attempts {
            match tokio::time::timeout(
                Duration::from_secs(timeout_secs),
                Conn::new(opts.clone()),
            )
            .await
            {
                Ok(Ok(c)) => {
                    conn_opt = Some(c);
                    break;
                }
                Ok(Err(e)) => {
                    let wrapped = anyhow!(
                        "Binlog connect failed: {}:{}: {}",
                        binlog_host,
                        binlog_port,
                        e
                    );
                    if attempt < total_attempts {
                        let backoff_ms = (500u64 << (attempt - 1).min(4)).min(8_000);
                        warn!(
                            "Binlog connect attempt {}/{} failed ({}:{}); retrying in {}ms: {}",
                            attempt, total_attempts, binlog_host, binlog_port, backoff_ms, e
                        );
                        tokio::select! {
                            biased;
                            _ = stop_rx.changed() => {
                                if *stop_rx.borrow() {
                                    return Ok(());
                                }
                            }
                            _ = tokio::time::sleep(Duration::from_millis(backoff_ms)) => {}
                        }
                    }
                    last_err = Some(wrapped);
                }
                Err(_) => {
                    let wrapped = anyhow!(
                        "Binlog connect timed out after {}s: {}:{}",
                        timeout_secs,
                        binlog_host,
                        binlog_port
                    );
                    if attempt < total_attempts {
                        let backoff_ms = (500u64 << (attempt - 1).min(4)).min(8_000);
                        warn!(
                            "Binlog connect attempt {}/{} timed out after {}s ({}:{}); retrying in {}ms",
                            attempt, total_attempts, timeout_secs, binlog_host, binlog_port, backoff_ms
                        );
                        tokio::select! {
                            biased;
                            _ = stop_rx.changed() => {
                                if *stop_rx.borrow() {
                                    return Ok(());
                                }
                            }
                            _ = tokio::time::sleep(Duration::from_millis(backoff_ms)) => {}
                        }
                    }
                    last_err = Some(wrapped);
                }
            }
        }
        let mut conn = match conn_opt {
            Some(c) => c,
            None => return Err(last_err.unwrap_or_else(|| anyhow!("Binlog connect failed"))),
        };

        // Ensure UTF-8 session charset & CRC32 checksum handshake on MySQL 5.7/8.0/8.4,
        // bounded by `connect_timeout_secs` and interruptible by `stop_rx`.
        use mysql_async::prelude::Queryable;
        let handshake_timeout = Duration::from_secs(timeout_secs);
        let hb_ns = self.heartbeat_interval_ms.saturating_mul(1_000_000);
        let handshake_fut = async {
            let _ = conn.query_drop("SET NAMES utf8mb4").await;
            let _ = conn
                .query_drop("SET @master_binlog_checksum = @@global.binlog_checksum")
                .await;
            let _ = conn
                .query_drop("SET @source_binlog_checksum = @@global.binlog_checksum")
                .await;
            let server_uses_crc32 = conn
                .query_first::<Option<String>, _>("SELECT @@global.binlog_checksum")
                .await
                .ok()
                .flatten()
                .flatten()
                .map(|v| !v.trim().eq_ignore_ascii_case("NONE") && !v.trim().is_empty())
                .unwrap_or(true);
            let _ = conn
                .query_drop(format!("SET @master_heartbeat_period = {}", hb_ns))
                .await;
            let _ = conn
                .query_drop(format!("SET @source_heartbeat_period = {}", hb_ns))
                .await;
            server_uses_crc32
        };
        let server_uses_crc32 = tokio::select! {
            biased;
            _ = stop_rx.changed() => {
                if *stop_rx.borrow() {
                    info!("Binlog handshake cancelled on shutdown signal");
                    return Ok(());
                }
                return Err(anyhow!("Binlog handshake interrupted before stream start"));
            }
            res = tokio::time::timeout(handshake_timeout, handshake_fut) => {
                match res {
                    Ok(v) => v,
                    Err(_) => {
                        return Err(anyhow!(
                            "MySQL binlog handshake SQL timed out after {}s ({}:{})",
                            timeout_secs,
                            binlog_host,
                            binlog_port
                        ));
                    }
                }
            }
        };

        let filename_bytes = self.position.file.as_bytes().to_vec();
        let mut req = BinlogStreamRequest::new(self.server_id);
        let (stream_uses_gtid, sids) =
            resolve_stream_gtid_sids(self.use_gtid, self.position.gtid_set.as_deref())?;
        if self.use_gtid {
            if stream_uses_gtid {
                info!(
                    "Starting MySQL Binlog GTID stream (server_id={}, sids={})",
                    self.server_id,
                    sids.len()
                );
                req = req.with_gtid().with_gtid_set(sids);
            } else if !filename_bytes.is_empty() {
                req = req.with_filename(&filename_bytes).with_pos(self.position.pos.max(4));
            } else {
                return Err(anyhow!(
                    "FATAL_POLICY_ERROR: use_gtid=true 但 gtid_set 与 binlog file 均为空，拒绝从历史首号 binlog 全量重放"
                ));
            }
        } else {
            info!(
                "Starting MySQL Binlog file/pos stream (server_id={}, file={}, pos={})",
                self.server_id, self.position.file, self.position.pos
            );
            req = req
                .with_filename(&filename_bytes)
                .with_pos(self.position.pos.max(4));
        }

        let mut stream = tokio::select! {
            biased;
            _ = stop_rx.changed() => {
                if *stop_rx.borrow() {
                    info!("Binlog dump open cancelled on shutdown signal");
                    return Ok(());
                }
                return Err(anyhow!("Binlog dump open interrupted"));
            }
            res = tokio::time::timeout(handshake_timeout, conn.get_binlog_stream(req)) => {
                match res {
                    Ok(r) => r.context("Failed to open MySQL binlog dump stream")?,
                    Err(_) => {
                        return Err(anyhow!(
                            "Opening MySQL binlog dump stream timed out after {}s ({}:{})",
                            timeout_secs,
                            binlog_host,
                            binlog_port
                        ));
                    }
                }
            }
        };

        let read_timeout = Duration::from_millis(self.heartbeat_interval_ms.saturating_mul(3).max(30_000));
        let mut tx_acc = BinlogTxAccumulator::new_with_gtid(stream_uses_gtid)
            .with_max_tx_buffer_bytes(self.max_tx_buffer_bytes)
            .with_spill_config(self.tx_spill_dir.clone(), self.tx_spill_threshold_bytes)
            .with_streaming_large_tx(self.streaming_large_tx);
        let mut seen_fde = false;

        loop {
            if *stop_rx.borrow() {
                self.position = tx_acc.safe_checkpoint_position(&self.position);
                info!("Binlog stream stopping cleanly on shutdown signal");
                return Ok(());
            }
            let next_ev = tokio::select! {
                biased;
                _ = stop_rx.changed() => {
                    if *stop_rx.borrow() {
                        self.position = tx_acc.safe_checkpoint_position(&self.position);
                        info!("Binlog stream stopping cleanly on shutdown signal");
                        return Ok(());
                    }
                    continue;
                }
                timed = tokio::time::timeout(read_timeout, stream.next()) => {
                    match timed {
                        Ok(item) => item,
                        Err(_) => {
                            self.position = tx_acc.safe_checkpoint_position(&self.position);
                            return Err(anyhow!(
                                "MySQL binlog stream read timed out after {}s (no event or heartbeat)",
                                read_timeout.as_secs()
                            ));
                        }
                    }
                }
            };

            let Some(ev_res) = next_ev else {
                self.position = tx_acc.safe_checkpoint_position(&self.position);
                return Err(anyhow!("MySQL binlog stream closed by server"));
            };
            let ev = match ev_res.context("Binlog event decode error") {
                Ok(e) => e,
                Err(err) => {
                    self.position = tx_acc.safe_checkpoint_position(&self.position);
                    return Err(err);
                }
            };
            let header = ev.header();
            let raw_ts = header.timestamp();
            let event_ts_ms = (raw_ts as i64) * 1000;
            let opt_event_ts_ms = if raw_ts > 0 { Some(event_ts_ms) } else { None };
            let next_log_pos = header.log_pos() as u64;
            let read_ts_ms = chrono::Utc::now().timestamp_millis();
            tx_acc.bytes_since_advance = tx_acc
                .bytes_since_advance
                .saturating_add(header.event_size() as u64);

            // Only clone raw event payload bytes prior to the first FormatDescriptionEvent when
            // checksum has not yet been stripped (needed solely for pre-FDE fake Rotate CRC32 stripping).
            // Avoids an unconditional heap allocation + memcpy on every hot-path DML binlog event.
            let checksum_stripped = ev.checksum().is_some();
            let raw_event_data = if !seen_fde && !checksum_stripped {
                ev.data().to_vec()
            } else {
                Vec::new()
            };
            let mut header_bytes = [0u8; 19];
            header_bytes[0..4].copy_from_slice(&header.timestamp().to_le_bytes());
            header_bytes[4] = header.event_type_raw();
            header_bytes[5..9].copy_from_slice(&header.server_id().to_le_bytes());
            header_bytes[9..13].copy_from_slice(&header.event_size().to_le_bytes());
            header_bytes[13..17].copy_from_slice(&header.log_pos().to_le_bytes());
            header_bytes[17..19].copy_from_slice(&header.flags().bits().to_le_bytes());

            match classify_raw_binlog_event_type(
                header.event_type_raw(),
                &self.position.file,
                next_log_pos,
            ) {
                Ok(RawBinlogEventAction::HeartbeatV2) => {
                    let prev_position = self.position.clone();
                    let rollback_pos = tx_acc.safe_checkpoint_position(&prev_position);
                    let mut next_position = prev_position;
                    if should_advance_pos_on_heartbeat(
                        tx_acc.in_tx,
                        tx_acc.pending_gtid.as_ref(),
                        next_log_pos,
                        next_position.pos,
                    ) {
                        next_position.pos = next_log_pos;
                    }
                    let emit_pos = tx_acc.safe_checkpoint_position(&next_position);
                    let bytes = std::mem::take(&mut tx_acc.bytes_since_advance);
                    deliver_with_position_guard(
                        &mut self.position,
                        rollback_pos,
                        next_position,
                        Some(BinlogMessage::Heartbeat {
                            position: emit_pos,
                            ts_ms: read_ts_ms,
                            bytes_read: bytes,
                        }),
                        &mut on_message,
                    )
                    .await?;
                    continue;
                }
                Ok(RawBinlogEventAction::DecodeNormally) => {}
                Err(err) => {
                    self.position = tx_acc.safe_checkpoint_position(&self.position);
                    return Err(err);
                }
            }

            let data = match ev.read_data() {
                Ok(Some(d)) => d.into_owned(),
                Ok(None) => continue,
                Err(e) => {
                    self.position = tx_acc.safe_checkpoint_position(&self.position);
                    return Err(anyhow!(
                        "Failed to decode MySQL binlog event at {}:{}: {}",
                        self.position.file,
                        next_log_pos,
                        e
                    ));
                }
            };

            match data {
                EventData::FormatDescriptionEvent(_) => {
                    seen_fde = true;
                    self.table_maps.clear();
                }
                EventData::RotateEvent(rot) => {
                    let is_fake_rotate = raw_ts == 0 && next_log_pos == 0;
                    let new_file = match sanitize_rotate_event_filename(
                        rot.name_raw(),
                        &header_bytes,
                        &raw_event_data,
                        checksum_stripped,
                        seen_fde,
                        server_uses_crc32,
                        is_fake_rotate,
                    ) {
                        Ok(f) => f,
                        Err(err) => {
                            self.position = tx_acc.safe_checkpoint_position(&self.position);
                            return Err(err);
                        }
                    };
                    let new_pos = rot.position();
                    if !new_file.is_empty() {
                        debug!("Binlog rotate: {} @ {} (fake={})", new_file, new_pos, is_fake_rotate);
                        self.table_maps.clear();
                        if tx_acc.in_tx {
                            if !is_fake_rotate {
                                self.position = tx_acc.safe_checkpoint_position(&self.position);
                                return Err(anyhow!(
                                    "FATAL_POLICY_ERROR: Unexpected non-fake RotateEvent to {} @ {} inside active binlog transaction (current={}:{})",
                                    new_file,
                                    new_pos,
                                    self.position.file,
                                    self.position.pos
                                ));
                            }
                        } else {
                            let prev_position = self.position.clone();
                            let rollback_pos = tx_acc.safe_checkpoint_position(&prev_position);
                            let mut next_position = prev_position;
                            let same_file = next_position.file == new_file;
                            next_position.file = new_file;
                            if !is_fake_rotate {
                                next_position.pos = new_pos.max(4);
                            } else if new_pos > 0 && (!same_file || new_pos >= next_position.pos) {
                                // CDC-P1-6: Never regress position on Fake RotateEvent for same file
                                next_position.pos = new_pos.max(4);
                            }
                            let emit_pos = tx_acc.safe_checkpoint_position(&next_position);
                            let bytes = std::mem::take(&mut tx_acc.bytes_since_advance);
                            deliver_with_position_guard(
                                &mut self.position,
                                rollback_pos,
                                next_position,
                                Some(BinlogMessage::PositionAdvanced {
                                    position: emit_pos,
                                    event_ts_ms: opt_event_ts_ms,
                                    bytes_read: bytes,
                                }),
                                &mut on_message,
                            )
                            .await?;
                        }
                    }
                }
                EventData::IncidentEvent(inc) => {
                    let cur_file = self.position.file.clone();
                    self.position = tx_acc.safe_checkpoint_position(&self.position);
                    return Err(anyhow!(
                        "FATAL_POLICY_ERROR: 源 MySQL binlog 遇到 INCIDENT_EVENT (type={:?}, msg={:?}, pos={}:{})，主库可能发生数据不一致或日志丢失，停止同步以防静默缺数",
                        inc.incident_type(),
                        inc.message(),
                        cur_file,
                        next_log_pos
                    ));
                }
                EventData::GtidEvent(gtid) => {
                    let uuid_hex = hex::encode(gtid.sid());
                    let formatted_uuid = format!(
                        "{}-{}-{}-{}-{}",
                        &uuid_hex[0..8],
                        &uuid_hex[8..12],
                        &uuid_hex[12..16],
                        &uuid_hex[16..20],
                        &uuid_hex[20..32]
                    );
                    tx_acc.on_gtid(formatted_uuid, gtid.gno(), &self.position);
                }
                EventData::TableMapEvent(tme) => {
                    self.table_maps.insert(tme.table_id(), tme);
                }
                EventData::RowsEvent(rows_ev) => {
                    let table_id = rows_ev.table_id();
                    let Some(tme) = self.table_maps.get(&table_id) else {
                        let cur_file = self.position.file.clone();
                        self.position = tx_acc.safe_checkpoint_position(&self.position);
                        return Err(anyhow!(
                            "RowsEvent missing TableMapEvent for table_id={} at {}:{}",
                            table_id,
                            cur_file,
                            next_log_pos
                        ));
                    };
                    let db_name = tme.database_name().into_owned();
                    let tbl_name = tme.table_name().into_owned();
                    // Pre-filter out-of-scope tables BEFORE decoding rows to avoid CPU/alloc waste
                    if let Some(filter) = &self.table_filter {
                        if !filter(&db_name, &tbl_name) {
                            continue;
                        }
                    }
                    // CORE-P0-7: Skip historical events prior to `min_event_ts_ms` or matching
                    // `row_skip_predicate` BEFORE column-count validation & row decoding.
                    if let Some(min_ts) = self.min_event_ts_ms {
                        if opt_event_ts_ms.is_some_and(|ts| ts < min_ts) {
                            continue;
                        }
                    }
                    if let Some(skip_pred) = &self.row_skip_predicate {
                        let mut event_pos = self.position.clone();
                        if next_log_pos > 0 {
                            event_pos.pos = next_log_pos;
                        }
                        if skip_pred(
                            &db_name,
                            &tbl_name,
                            &event_pos,
                            tx_acc.pending_gtid.as_ref(),
                            opt_event_ts_ms,
                        ) {
                            continue;
                        }
                    }
                    let schema = schema_lookup(&db_name, &tbl_name);

                    let op = match &rows_ev {
                        RowsEventData::WriteRowsEvent(_) | RowsEventData::WriteRowsEventV1(_) => {
                            DmlOp::Insert
                        }
                        RowsEventData::UpdateRowsEvent(_)
                        | RowsEventData::UpdateRowsEventV1(_)
                        | RowsEventData::PartialUpdateRowsEvent(_) => DmlOp::Update,
                        RowsEventData::DeleteRowsEvent(_) | RowsEventData::DeleteRowsEventV1(_) => {
                            DmlOp::Delete
                        }
                    };

                    let num_table_cols = rows_ev.num_columns() as usize;
                    let effective_schema = match resolve_binlog_event_schema(schema, num_table_cols)
                    {
                        Ok(sc) => sc,
                        Err(cached_len) => {
                            let cur_file = self.position.file.clone();
                            self.position = tx_acc.safe_checkpoint_position(&self.position);
                            return Err(anyhow!(
                                "FATAL_POLICY_ERROR: Binlog column count mismatch for {}.{} at {}:{} (binlog event has {} columns, cached schema has {} columns); refusing silent ordinal misdecode",
                                db_name,
                                tbl_name,
                                cur_file,
                                next_log_pos,
                                num_table_cols,
                                cached_len
                            ));
                        }
                    };
                    let before_ordinals: Option<Vec<usize>> =
                        rows_ev.columns_before_image().map(|bits| {
                            (0..num_table_cols)
                                .filter(|&i| bits.get(i).as_deref().copied().unwrap_or(false))
                                .collect()
                        });
                    let after_ordinals: Option<Vec<usize>> =
                        rows_ev.columns_after_image().map(|bits| {
                            (0..num_table_cols)
                                .filter(|&i| bits.get(i).as_deref().copied().unwrap_or(false))
                                .collect()
                        });

                    let decoded_pairs = match decode_rows_event_pairs(
                        &rows_ev,
                        tme,
                        before_ordinals.as_deref(),
                        after_ordinals.as_deref(),
                        num_table_cols,
                    ) {
                        Ok(pairs) => pairs,
                        Err(e) => {
                            let cur_file = self.position.file.clone();
                            self.position = tx_acc.safe_checkpoint_position(&self.position);
                            return Err(anyhow!(
                                "Failed to decode binlog row in {}.{} at {}:{}: {}",
                                db_name,
                                tbl_name,
                                cur_file,
                                next_log_pos,
                                e
                            ));
                        }
                    };

                    let retain_before_row = self
                        .before_row_predicate
                        .as_ref()
                        .map(|pred| pred(&db_name, &tbl_name))
                        .unwrap_or(true);
                    let mut event_pos = self.position.clone();
                    if next_log_pos > 0 {
                        event_pos.pos = next_log_pos;
                    }
                    for (before_opt, after_opt) in decoded_pairs {
                        if before_opt.is_some() || after_opt.is_some() {
                            let records = match binlog_rows_to_events_with_tz_and_adjuster(
                                before_opt.as_ref(),
                                before_ordinals.as_deref(),
                                after_opt.as_ref(),
                                after_ordinals.as_deref(),
                                num_table_cols,
                                op,
                                effective_schema.as_ref(),
                                &self.timezone,
                                retain_before_row,
                                self.enable_time_adjuster,
                            ) {
                                Ok(r) => r,
                                Err(err) => {
                                    self.position = tx_acc.safe_checkpoint_position(&self.position);
                                    return Err(err);
                                }
                            };
                            for (emit_op, record, before_row) in records {
                                if !record.columns.is_empty() {
                                    let ready_chunks = match tx_acc.push_change_streaming(
                                        ChangeEvent {
                                            source_db: db_name.clone(),
                                            source_table: tbl_name.clone(),
                                            op: emit_op,
                                            row: record,
                                            before_row,
                                            event_ts_ms,
                                            read_ts_ms,
                                        },
                                        &self.position,
                                        &event_pos,
                                        opt_event_ts_ms,
                                    ) {
                                        Ok(chunks) => chunks,
                                        Err(err) => {
                                            self.position =
                                                tx_acc.safe_checkpoint_position(&self.position);
                                            return Err(err);
                                        }
                                    };
                                    for chunk_msg in ready_chunks {
                                        if let Err(err) = on_message(chunk_msg).await {
                                            self.position =
                                                tx_acc.safe_checkpoint_position(&self.position);
                                            return Err(err);
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
                EventData::QueryEvent(qe) => {
                    let query = qe.query().into_owned();
                    let schema = qe.schema().into_owned();
                    let prev_position = self.position.clone();
                    let rollback_pos = tx_acc.safe_checkpoint_position(&prev_position);
                    let mut next_position = prev_position;
                    let action = match tx_acc.on_query(
                        schema,
                        query,
                        &mut next_position,
                        next_log_pos,
                        event_ts_ms,
                        opt_event_ts_ms,
                    ) {
                        Ok(a) => a,
                        Err(err) => {
                            self.position = rollback_pos;
                            return Err(err);
                        }
                    };
                    if action.clear_table_maps {
                        self.table_maps.clear();
                    }
                    deliver_tx_action_with_position_guard(
                        &mut self.position,
                        rollback_pos,
                        next_position,
                        action,
                        &mut on_message,
                    )
                    .await?;
                }
                EventData::XaPrepareLogEvent(raw_xa) => {
                    let prev_position = self.position.clone();
                    let rollback_pos = tx_acc.safe_checkpoint_position(&prev_position);
                    let mut next_position = prev_position;
                    let action = match tx_acc.on_xa_prepare(
                        raw_xa.as_ref(),
                        &mut next_position,
                        next_log_pos,
                        opt_event_ts_ms,
                    ) {
                        Ok(a) => a,
                        Err(err) => {
                            self.position = rollback_pos;
                            return Err(err);
                        }
                    };
                    if action.clear_table_maps {
                        self.table_maps.clear();
                    }
                    deliver_tx_action_with_position_guard(
                        &mut self.position,
                        rollback_pos,
                        next_position,
                        action,
                        &mut on_message,
                    )
                    .await?;
                }
                EventData::XidEvent(_) => {
                    let prev_position = self.position.clone();
                    let rollback_pos = tx_acc.safe_checkpoint_position(&prev_position);
                    let mut next_position = prev_position;
                    let action =
                        tx_acc.on_xid(&mut next_position, next_log_pos, opt_event_ts_ms);
                    if action.clear_table_maps {
                        self.table_maps.clear();
                    }
                    deliver_tx_action_with_position_guard(
                        &mut self.position,
                        rollback_pos,
                        next_position,
                        action,
                        &mut on_message,
                    )
                    .await?;
                }
                EventData::HeartbeatEvent => {
                    // CDC-P1-6: Advance live file position on HeartbeatEvent when outside active tx
                    let prev_position = self.position.clone();
                    let rollback_pos = tx_acc.safe_checkpoint_position(&prev_position);
                    let mut next_position = prev_position;
                    if should_advance_pos_on_heartbeat(
                        tx_acc.in_tx,
                        tx_acc.pending_gtid.as_ref(),
                        next_log_pos,
                        next_position.pos,
                    ) {
                        next_position.pos = next_log_pos;
                    }
                    let emit_pos = tx_acc.safe_checkpoint_position(&next_position);
                    let bytes = std::mem::take(&mut tx_acc.bytes_since_advance);
                    deliver_with_position_guard(
                        &mut self.position,
                        rollback_pos,
                        next_position,
                        Some(BinlogMessage::Heartbeat {
                            position: emit_pos,
                            ts_ms: read_ts_ms,
                            bytes_read: bytes,
                        }),
                        &mut on_message,
                    )
                    .await?;
                }
                _ => {
                    if !tx_acc.in_tx && tx_acc.pending_gtid.is_none() && next_log_pos > 0 {
                        self.position.pos = next_log_pos;
                    }
                }
            }
        }
    }
}

/// Validates and resolves the cached table schema against a binlog RowsEvent column count.
///
/// - Oracle MySQL 5.7/8.0 & TXSQL include `VIRTUAL GENERATED` columns in `TableMapEvent`/`RowsEvent`,
///   so `sc.columns.len() == num_table_cols` hits the fast path directly.
/// - MariaDB omits `VIRTUAL GENERATED` columns from ROW binlog events; ONLY when removing columns
///   marked `is_virtual_generated` matches `num_table_cols` exactly do we project them out so
///   remaining ordinals stay 1:1 aligned.
/// - Any other mismatch returns `Err(cached_len)` to fail fast instead of misdecoding ordinals.
pub(crate) fn resolve_binlog_event_schema(
    schema: Option<TableSchema>,
    num_table_cols: usize,
) -> std::result::Result<Option<TableSchema>, usize> {
    let Some(sc) = schema else {
        return Ok(None);
    };
    if sc.columns.is_empty() || sc.columns.len() == num_table_cols {
        return Ok(Some(sc));
    }
    let non_virtual_cols: Vec<_> = sc
        .columns
        .iter()
        .filter(|c| !c.is_virtual_generated)
        .cloned()
        .collect();
    if non_virtual_cols.len() < sc.columns.len() && non_virtual_cols.len() == num_table_cols {
        let mut projected = sc;
        projected.columns = non_virtual_cols;
        return Ok(Some(projected));
    }
    Err(sc.columns.len())
}
