use anyhow::Result;
use std::sync::Arc;
use rustcdc_connector_api::ConnectorRegistry;
use rustcdc_connector_doris::DorisConnectorFactory;
use rustcdc_connector_elasticsearch::ElasticsearchConnectorFactory;
use rustcdc_connector_kafka::KafkaConnectorFactory;
use rustcdc_connector_mongodb::MongoDbConnectorFactory;
use rustcdc_connector_mysql::MysqlConnectorFactory;
use rustcdc_connector_objectstore::ObjectStoreConnectorFactory;
use rustcdc_connector_postgres::PostgresConnectorFactory;
use rustcdc_connector_redis::RedisConnectorFactory;
use rustcdc_protocol::{DataSourceSpec, EffectiveAdvancedParams};

/// Builds the default `ConnectorRegistry` containing all 8 compiled-in pure-Rust connectors.
pub fn build_default_registry() -> ConnectorRegistry {
    let mut reg = ConnectorRegistry::new();
    reg.register(Arc::new(MysqlConnectorFactory));
    reg.register(Arc::new(DorisConnectorFactory));
    reg.register(Arc::new(ElasticsearchConnectorFactory));
    reg.register(Arc::new(KafkaConnectorFactory));
    reg.register(Arc::new(ObjectStoreConnectorFactory));
    reg.register(Arc::new(PostgresConnectorFactory));
    reg.register(Arc::new(MongoDbConnectorFactory));
    reg.register(Arc::new(RedisConnectorFactory));
    reg
}

/// Tests connectivity against any registered `EngineType` using its `CatalogClient::ping()`.
pub async fn test_data_source_connection(
    ds: &DataSourceSpec,
    adv: &EffectiveAdvancedParams,
) -> Result<()> {
    let reg = build_default_registry();
    reg.test_connection(ds, adv).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustcdc_protocol::EngineType;

    #[test]
    fn default_registry_registers_all_eight_engines() {
        let reg = build_default_registry();
        assert_eq!(reg.registered_engines().len(), 8);
        assert!(reg.get(EngineType::Mysql).unwrap().capabilities().streaming_source);
        assert!(reg.get(EngineType::Doris).unwrap().capabilities().batch_sink);
        assert!(reg.get(EngineType::Elasticsearch).unwrap().capabilities().batch_source);
        assert!(reg.get(EngineType::Kafka).unwrap().capabilities().streaming_source);
        assert!(reg.get(EngineType::Cos).unwrap().capabilities().batch_source);
        assert!(reg.get(EngineType::Postgres).unwrap().capabilities().supports_ddl);
        assert!(reg.get(EngineType::Mongodb).unwrap().capabilities().streaming_source);
        let redis_cap = reg.get(EngineType::Redis).unwrap().capabilities();
        assert!(!redis_cap.batch_source && redis_cap.batch_sink && redis_cap.streaming_sink);
    }
}
