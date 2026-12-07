mod consumer;
mod gtid;
mod jsonb_decode;
mod raw_row;
mod row_convert;
mod tx;
mod value_decode;

#[cfg(test)]
mod tests;

pub use consumer::{MysqlBinlogConsumer, RowSkipPredicateFn, TableFilterFn};
pub use gtid::{merge_single_gtid, parse_gtid_set_to_sids};
pub use jsonb_decode::jsonb_to_serde_value;
pub use row_convert::{
    binlog_rows_to_events_with_tz, binlog_rows_to_record, binlog_rows_to_records_with_tz,
};
pub use tx::MAX_TX_BUFFER_BYTES;
pub use value_decode::binlog_value_to_cell;

#[allow(unused_imports)]
pub(crate) use consumer::{
    classify_raw_binlog_event_type, deliver_with_position_guard, sanitize_rotate_event_filename,
    RawBinlogEventAction,
};
#[allow(unused_imports)]
pub(crate) use jsonb_decode::decode_raw_jsonb_bytes;
#[allow(unused_imports)]
pub(crate) use raw_row::{decode_mysql_time2_raw, decode_mysql_time_v1_raw};
#[allow(unused_imports)]
pub(crate) use tx::{
    is_temporary_table_ddl, parse_xa_prepare_payload, parse_xa_query_xid,
    strip_leading_sql_comments, BinlogTxAccumulator, BinlogTxAction, XaXidKey,
};
#[allow(unused_imports)]
pub(crate) use value_decode::decode_mysql_binary_decimal;

use rustcdc_protocol::{BinlogPosition, ChangeEvent};

/// Decoded high-level event emitted by `MysqlBinlogConsumer`.
#[derive(Debug, Clone)]
pub enum BinlogMessage {
    /// A complete committed transaction's row events delivered atomically together with its final
    /// binlog position and single-transaction GTID `(uuid, gno)` (CORE-P0-01/02/04).
    Transaction {
        events: Vec<ChangeEvent>,
        position: BinlogPosition,
        tx_gtid: Option<(String, u64)>,
        event_ts_ms: Option<i64>,
        bytes_read: u64,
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
