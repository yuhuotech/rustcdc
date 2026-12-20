mod catalog;
mod cdc;
mod sink;
mod source;
mod types;
mod wire;

#[cfg(test)]
mod tests;

pub use catalog::split_ddl_statements;
pub use cdc::{
    cdc_event_to_change_events, parse_native_cdc_offset, DbCdcCursor, NativeCdcOffset,
    WatermarkOffset, WatermarkTableCursor, WatermarkValue,
};
pub use sink::{build_rustsql_delete_sql, build_rustsql_upsert_sql};
pub use source::{build_rustsql_integer_splits, RustSqlSplitSpec};
pub use types::{
    apply_consistency_hint, cell_to_sql_value, escape_sqlite_ident, is_deterministic_dirty_error,
    is_rustsql_integer_type, is_sqlite_dirty_code, parse_ddl_db_and_rewrite_for_sqlite,
    sql_value_to_cell,
};
pub use wire::{
    compute_native_auth_mac, parse_endpoints, parse_pem_certificates, read_wire_message_limited,
    write_wire_message, CdcBatch, CdcEvent, CdcMode, CdcOp, CdcStatus, Endpoint, EngineHint,
    MsgType, QueryOutput, RustSqlConfig, RustSqlWireClient, ServerWireError, SqlValue, TlsMode,
    WireColumn, WireMessage, CAP_CDC, CAP_ZSTD,
};

use anyhow::Result;
use std::sync::Arc;
use tokio::sync::Mutex;
use rustcdc_connector_api::{
    BatchSink, BatchSource, CatalogClient, ConnectorCapabilities, ConnectorFactory, StreamingSource,
};
use rustcdc_protocol::{DataSourceSpec, EffectiveAdvancedParams, EngineType};

pub struct RustSqlConnector {
    pub(crate) cfg: RustSqlConfig,
    pub(crate) sink_conn: Mutex<Option<RustSqlWireClient>>,
}

impl RustSqlConnector {
    pub fn new(ds: &DataSourceSpec, adv: &EffectiveAdvancedParams) -> Result<Self> {
        let cfg = RustSqlConfig::from_spec(ds, adv)?;
        Ok(Self {
            cfg,
            sink_conn: Mutex::new(None),
        })
    }

    pub(crate) fn resolve_db_name(&self, namespace: &str) -> String {
        let trimmed = namespace.trim();
        if trimmed.is_empty() || trimmed == "_default" {
            self.cfg.default_database.clone()
        } else {
            trimmed.to_string()
        }
    }

    pub(crate) async fn connect_db(&self, db_override: Option<&str>) -> Result<RustSqlWireClient> {
        RustSqlWireClient::connect(&self.cfg, db_override).await
    }

    /// Executes a read-only SQL query against the configured default database and returns rows as `RowRecord`s.
    pub async fn query_records(&self, sql: &str) -> Result<Vec<rustcdc_protocol::RowRecord>> {
        let mut client = self.connect_db(None).await?;
        let eff_sql = apply_consistency_hint(sql, self.cfg.consistency.as_deref());
        let out = client.query(&eff_sql, &[], self.cfg.engine_hint).await?;
        let col_names: Vec<String> = out.columns.iter().map(|c| c.name.clone()).collect();
        let rows = out
            .rows
            .into_iter()
            .map(|r| rustcdc_protocol::RowRecord {
                columns: col_names.clone(),
                values: r.iter().map(|v| sql_value_to_cell(v, None)).collect(),
            })
            .collect();
        Ok(rows)
    }

    /// Takes the cached sink wire client out of the slot (cancel-safe: if the caller is dropped
    /// mid-transaction or returns an error, the connection is automatically closed rather than
    /// left poisoned inside `sink_conn`).
    pub(crate) async fn take_or_connect_cached(
        &self,
        slot: &mut Option<RustSqlWireClient>,
        db: &str,
    ) -> Result<RustSqlWireClient> {
        if let Some(mut c) = slot.take() {
            if c.current_db().eq_ignore_ascii_case(db) || c.use_database(db).await.is_ok() {
                return Ok(c);
            }
        }
        self.connect_db(Some(db)).await
    }
}

pub struct RustSqlConnectorFactory;

impl ConnectorFactory for RustSqlConnectorFactory {
    fn engine_type(&self) -> EngineType {
        EngineType::Rustsql
    }

    fn capabilities(&self) -> ConnectorCapabilities {
        ConnectorCapabilities {
            batch_source: true,
            batch_sink: true,
            streaming_source: true,
            streaming_sink: true,
            supports_ddl: true,
            supports_upsert: true,
            supports_delete: true,
        }
    }

    fn create_catalog(
        &self,
        ds: &DataSourceSpec,
        adv: &EffectiveAdvancedParams,
    ) -> Result<Arc<dyn CatalogClient>> {
        Ok(Arc::new(RustSqlConnector::new(ds, adv)?))
    }

    fn create_batch_source(
        &self,
        ds: &DataSourceSpec,
        adv: &EffectiveAdvancedParams,
    ) -> Result<Arc<dyn BatchSource>> {
        Ok(Arc::new(RustSqlConnector::new(ds, adv)?))
    }

    fn create_streaming_source(
        &self,
        ds: &DataSourceSpec,
        adv: &EffectiveAdvancedParams,
    ) -> Result<Arc<dyn StreamingSource>> {
        Ok(Arc::new(RustSqlConnector::new(ds, adv)?))
    }

    fn create_batch_sink(
        &self,
        ds: &DataSourceSpec,
        adv: &EffectiveAdvancedParams,
    ) -> Result<Arc<dyn BatchSink>> {
        Ok(Arc::new(RustSqlConnector::new(ds, adv)?))
    }
}
