use serde::{Deserialize, Serialize};
use rustcdc_protocol::{CellValue, DmlOp};

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct StreamLoadResponse {
    #[serde(rename = "TxnId", default)]
    pub txn_id: i64,
    #[serde(rename = "Label", default)]
    pub label: String,
    #[serde(rename = "Status", default)]
    pub status: String,
    #[serde(rename = "ExistingJobStatus", default)]
    pub existing_job_status: Option<String>,
    #[serde(rename = "Message", default)]
    pub message: String,
    #[serde(rename = "NumberTotalRows", default)]
    pub number_total_rows: u64,
    #[serde(rename = "NumberLoadedRows", default)]
    pub number_loaded_rows: u64,
    #[serde(rename = "NumberFilteredRows", default)]
    pub number_filtered_rows: u64,
    #[serde(rename = "NumberUnselectedRows", default)]
    pub number_unselected_rows: u64,
    #[serde(rename = "LoadBytes", default)]
    pub load_bytes: u64,
    #[serde(rename = "LoadTimeMs", default)]
    pub load_time_ms: u64,
    #[serde(rename = "ErrorURL", default)]
    pub error_url: Option<String>,
}

#[derive(Debug, Clone)]
pub struct DorisBatchRow {
    pub columns: Vec<String>,
    pub values: Vec<CellValue>,
    pub op: DmlOp,
}

/// Zero-copy borrowed view of a row for Doris Stream Load encoding, avoiding cloning millions of
/// column-name `String`s and `CellValue`s when writing buffered or snapshot batches.
#[derive(Debug, Clone, Copy)]
pub struct DorisBatchRowRef<'a> {
    pub columns: &'a [String],
    pub values: &'a [CellValue],
    pub op: DmlOp,
}

impl DorisBatchRow {
    pub fn as_ref(&self) -> DorisBatchRowRef<'_> {
        DorisBatchRowRef {
            columns: &self.columns,
            values: &self.values,
            op: self.op,
        }
    }
}

#[derive(Debug, Clone)]
pub struct StreamLoadOutcome {
    pub response: StreamLoadResponse,
    pub bytes_sent: u64,
    pub error_detail: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RetryAction {
    None,
    /// In-flight or uncertain state (`PREPARE`/`LOADING`): retry with the EXACT same label.
    SameLabel,
    /// Confirmed aborted/failed load (`-235 too many versions`, `ABORTED`, etc.): retry with a fresh label.
    FreshLabel,
}
