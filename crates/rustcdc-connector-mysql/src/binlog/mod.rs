mod consumer;
mod gtid;
mod jsonb_decode;
mod locator;
mod raw_row;
mod row_convert;
mod tx;
mod value_decode;

#[cfg(test)]
mod tests;

pub use consumer::{MysqlBinlogConsumer, RowSkipPredicateFn, TableFilterFn};
pub use gtid::{merge_single_gtid, parse_gtid_set_to_sids};
pub use jsonb_decode::jsonb_to_serde_value;
pub use locator::{
    binary_search_binlog_for_timestamp, locate_binlog_file_for_timestamp,
    probe_binlog_file_start_ts_ms, LocatedBinlogFile, BINLOG_LOCATOR_SAFETY_MARGIN_MS,
};
pub use row_convert::{
    binlog_rows_to_events_with_tz, binlog_rows_to_events_with_tz_opts, binlog_rows_to_record,
    binlog_rows_to_records_with_tz,
};
pub use tx::{
    cleanup_stale_tx_spill_files, DEFAULT_TX_SPILL_THRESHOLD_BYTES, MAX_TX_BUFFER_BYTES,
    TX_SPILL_CHUNK_MAX_BYTES, TX_SPILL_CHUNK_MAX_ROWS,
};
pub use value_decode::binlog_value_to_cell;

#[allow(unused_imports)]
pub(crate) use consumer::{
    classify_raw_binlog_event_type, deliver_tx_action_with_position_guard,
    deliver_with_position_guard, sanitize_rotate_event_filename, RawBinlogEventAction,
};
#[allow(unused_imports)]
pub(crate) use jsonb_decode::decode_raw_jsonb_bytes;
#[allow(unused_imports)]
pub(crate) use raw_row::{decode_mysql_time2_raw, decode_mysql_time_v1_raw};
#[allow(unused_imports)]
pub(crate) use tx::{
    is_temporary_table_ddl, parse_xa_prepare_payload, parse_xa_query_xid,
    strip_leading_sql_comments, BinlogTxAccumulator, BinlogTxAction, SpilledTxCommit, XaXidKey,
};
#[allow(unused_imports)]
pub(crate) use value_decode::decode_mysql_binary_decimal;

use rustcdc_protocol::{BinlogPosition, ChangeEvent};

/// Decoded high-level event emitted by `MysqlBinlogConsumer`.
#[derive(Debug, Clone)]
pub enum BinlogMessage {
    /// A committed transaction's row events delivered together with its binlog position and
    /// single-transaction GTID `(uuid, gno)` (CORE-P0-01/02/04).
    ///
    /// - Normal in-memory transaction: `chunk_seq = None`, `is_tx_end = true`, `label_pos = None`.
    /// - Large spilled transaction (XA / SAVEPOINT): deterministic chunks delivered at commit time
    ///   with `chunk_seq = Some(0, 1, ...)`, `is_tx_end = true` on the final chunk, `label_pos = None`.
    /// - Large ordinary `BEGIN` transaction in streaming-emit mode: chunks delivered on the fly
    ///   before `XidEvent`/`COMMIT` with `chunk_seq = Some(0, 1, ...)`, `is_tx_end = false` on
    ///   intermediate chunks (consumers MUST NOT advance checkpoint until `is_tx_end = true`), and
    ///   `label_pos = Some(tx_anchor_pos)` providing a crash-stable Doris 2PC label anchor across
    ///   every chunk of the transaction.
    Transaction {
        events: Vec<ChangeEvent>,
        position: BinlogPosition,
        /// Optional crash-stable position anchor for deterministic Doris 2PC labels (used by
        /// streaming-emit large transactions where `position` varies per chunk).
        label_pos: Option<BinlogPosition>,
        tx_gtid: Option<(String, u64)>,
        event_ts_ms: Option<i64>,
        bytes_read: u64,
        chunk_seq: Option<u32>,
        is_tx_end: bool,
    },
    Ddl {
        schema: String,
        sql: String,
        event_ts_ms: i64,
        position: BinlogPosition,
        tx_gtid: Option<(String, u64)>,
    },
    PositionAdvanced {
        position: BinlogPosition,
        event_ts_ms: Option<i64>,
        bytes_read: u64,
    },
    Heartbeat {
        position: BinlogPosition,
        ts_ms: i64,
        bytes_read: u64,
    },
}
