mod catalog;
mod cdc;
mod client;
mod decode;
pub mod pgoutput;
mod sink;
mod source;
mod types;

#[cfg(test)]
mod tests;

pub use client::*;
pub use decode::*;
pub use sink::*;
pub use source::*;
pub use types::*;

use anyhow::Result;
use std::sync::Arc;
use rustcdc_connector_api::{
    BatchSink, BatchSource, CatalogClient, ConnectorCapabilities, ConnectorFactory, StreamingSource,
};
use rustcdc_protocol::{DataSourceSpec, EffectiveAdvancedParams, EngineType};

pub struct PostgresConnectorFactory;

impl ConnectorFactory for PostgresConnectorFactory {
    fn engine_type(&self) -> EngineType {
        EngineType::Postgres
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
        Ok(Arc::new(PostgresConnector::new(ds, adv)?))
    }

    fn create_batch_source(
        &self,
        ds: &DataSourceSpec,
        adv: &EffectiveAdvancedParams,
    ) -> Result<Arc<dyn BatchSource>> {
        Ok(Arc::new(PostgresConnector::new(ds, adv)?))
    }

    fn create_streaming_source(
        &self,
        ds: &DataSourceSpec,
        adv: &EffectiveAdvancedParams,
    ) -> Result<Arc<dyn StreamingSource>> {
        Ok(Arc::new(PostgresConnector::new(ds, adv)?))
    }

    fn create_batch_sink(
        &self,
        ds: &DataSourceSpec,
        adv: &EffectiveAdvancedParams,
    ) -> Result<Arc<dyn BatchSink>> {
        Ok(Arc::new(PostgresConnector::new(ds, adv)?))
    }
}

/// KingbaseES (人大金仓 V8/V9) pure-Rust connector reusing PostgreSQL wire protocol
/// + `syslogical_output` (pgoutput-compatible) logical replication & `sys_*` catalog fallbacks.
pub struct KingbaseConnectorFactory;

impl ConnectorFactory for KingbaseConnectorFactory {
    fn engine_type(&self) -> EngineType {
        EngineType::Kingbase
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
        Ok(Arc::new(PostgresConnector::new(ds, adv)?))
    }

    fn create_batch_source(
        &self,
        ds: &DataSourceSpec,
        adv: &EffectiveAdvancedParams,
    ) -> Result<Arc<dyn BatchSource>> {
        Ok(Arc::new(PostgresConnector::new(ds, adv)?))
    }

    fn create_streaming_source(
        &self,
        ds: &DataSourceSpec,
        adv: &EffectiveAdvancedParams,
    ) -> Result<Arc<dyn StreamingSource>> {
        Ok(Arc::new(PostgresConnector::new(ds, adv)?))
    }

    fn create_batch_sink(
        &self,
        ds: &DataSourceSpec,
        adv: &EffectiveAdvancedParams,
    ) -> Result<Arc<dyn BatchSink>> {
        Ok(Arc::new(PostgresConnector::new(ds, adv)?))
    }
}
