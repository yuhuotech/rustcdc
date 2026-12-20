use anyhow::{anyhow, Result};
use chrono::{DateTime, Duration as ChronoDuration, NaiveDate, NaiveDateTime, TimeZone, Utc};
use chrono_tz::Asia::Shanghai;
use regex::Regex;
use std::collections::{BTreeMap, HashMap};
use std::fmt::Write as _;
use std::sync::{Arc, OnceLock, RwLock};
use tokio::sync::{watch, Mutex};
use tokio::time::{Duration, Instant};
use rustcdc_protocol::{
    CaseStrategy, CellValue, DmlOp, FieldMappingItem, JsonPath, NotNullEnforcer, RateLimitUnit,
    RowRecord, SystemMetadataConfig,
};
use rustcdc_schema::{apply_case, TableSchema};

mod mapping;
mod row_filter;

#[cfg(test)]
mod tests;

pub use mapping::{
    apply_empty_as_null, apply_field_mappings, apply_field_mappings_at, apply_field_mappings_at_tz,
    apply_field_mappings_with_options, apply_field_mappings_with_options_at,
    apply_field_mappings_with_options_at_tz, apply_mandatory_encoding, estimate_row_bytes,
    eval_offline_row_filter, prepare_realtime_target_row, prepare_realtime_target_row_with_ds,
    render_schedule_macros, render_schedule_macros_at, render_schedule_macros_at_tz,
    validate_field_mapping_paths, TokenBucketLimiter,
};
pub use row_filter::RowFilterExpr;

#[cfg(test)]
use mapping::{apply_single_transform, default_zero_value_for_type};
