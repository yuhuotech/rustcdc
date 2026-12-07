mod bson_conv;
mod catalog;
mod cdc;
mod client;
mod sink;
mod source;

#[cfg(test)]
mod tests;

pub use bson_conv::*;
pub use cdc::*;
pub use client::*;
pub use sink::*;

use anyhow::Result;
use std::sync::Arc;
use rustcdc_connector_api::{
    BatchSink, BatchSource, CatalogClient, ConnectorCapabilities, ConnectorFactory, StreamingSource,
};
use rustcdc_protocol::{DataSourceSpec, EffectiveAdvancedParams, EngineType};

pub struct MongoDbConnectorFactory;

impl ConnectorFactory for MongoDbConnectorFactory {
    fn engine_type(&self) -> EngineType {
        EngineType::Mongodb
    }

    fn capabilities(&self) -> ConnectorCapabilities {
        ConnectorCapabilities {
            batch_source: true,
            batch_sink: true,
            streaming_source: true,
            streaming_sink: true,
            supports_ddl: false,
            supports_upsert: true,
            supports_delete: true,
        }
    }

    fn create_catalog(
        &self,
        ds: &DataSourceSpec,
        adv: &EffectiveAdvancedParams,
    ) -> Result<Arc<dyn CatalogClient>> {
        Ok(Arc::new(MongoDbConnector::new(ds, adv)?))
    }

    fn create_batch_source(
        &self,
        ds: &DataSourceSpec,
        adv: &EffectiveAdvancedParams,
    ) -> Result<Arc<dyn BatchSource>> {
        Ok(Arc::new(MongoDbConnector::new(ds, adv)?))
    }

    fn create_streaming_source(
        &self,
        ds: &DataSourceSpec,
        adv: &EffectiveAdvancedParams,
    ) -> Result<Arc<dyn StreamingSource>> {
        Ok(Arc::new(MongoDbConnector::new(ds, adv)?))
    }

    fn create_batch_sink(
        &self,
        ds: &DataSourceSpec,
        adv: &EffectiveAdvancedParams,
    ) -> Result<Arc<dyn BatchSink>> {
        Ok(Arc::new(MongoDbConnector::new(ds, adv)?))
    }
}
