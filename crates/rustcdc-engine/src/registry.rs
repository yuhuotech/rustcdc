use anyhow::Result;
use std::sync::Arc;
use rustcdc_connector_api::ConnectorRegistry;
use rustcdc_connector_clickhouse::ClickhouseConnectorFactory;
use rustcdc_connector_doris::DorisConnectorFactory;
use rustcdc_connector_elasticsearch::ElasticsearchConnectorFactory;
use rustcdc_connector_file::FileConnectorFactory;
use rustcdc_connector_hdfs::HdfsConnectorFactory;
use rustcdc_connector_kafka::KafkaConnectorFactory;
use rustcdc_connector_mongodb::MongoDbConnectorFactory;
use rustcdc_connector_mysql::{MysqlConnectorFactory, OceanbaseConnectorFactory};
use rustcdc_connector_objectstore::ObjectStoreConnectorFactory;
use rustcdc_connector_postgres::{KingbaseConnectorFactory, PostgresConnectorFactory};
use rustcdc_connector_redis::RedisConnectorFactory;
use rustcdc_connector_rustsql::RustSqlConnectorFactory;
use rustcdc_connector_snowflake::SnowflakeConnectorFactory;
use rustcdc_connector_sqlserver::SqlServerConnectorFactory;
use rustcdc_connector_stream::StreamConnectorFactory;
use rustcdc_protocol::{DataSourceSpec, EffectiveAdvancedParams};

/// Builds the default `ConnectorRegistry` containing all 17 compiled-in pure-Rust connectors.
pub fn build_default_registry() -> ConnectorRegistry {
    let mut reg = ConnectorRegistry::new();
    reg.register(Arc::new(MysqlConnectorFactory));
    reg.register(Arc::new(OceanbaseConnectorFactory));
    reg.register(Arc::new(DorisConnectorFactory));
    reg.register(Arc::new(ElasticsearchConnectorFactory));
    reg.register(Arc::new(KafkaConnectorFactory));
    reg.register(Arc::new(ObjectStoreConnectorFactory));
    reg.register(Arc::new(PostgresConnectorFactory));
    reg.register(Arc::new(KingbaseConnectorFactory));
    reg.register(Arc::new(MongoDbConnectorFactory));
    reg.register(Arc::new(RedisConnectorFactory));
    reg.register(Arc::new(RustSqlConnectorFactory));
    reg.register(Arc::new(ClickhouseConnectorFactory));
    reg.register(Arc::new(HdfsConnectorFactory));
    reg.register(Arc::new(SnowflakeConnectorFactory));
    reg.register(Arc::new(SqlServerConnectorFactory));
    reg.register(Arc::new(StreamConnectorFactory));
    reg.register(Arc::new(FileConnectorFactory));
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
    fn default_registry_registers_all_seventeen_engines() {
        let reg = build_default_registry();
        assert_eq!(reg.registered_engines().len(), 17);
        assert!(reg.get(EngineType::Mysql).unwrap().capabilities().streaming_source);
        assert!(reg.get(EngineType::Oceanbase).unwrap().capabilities().streaming_source);
        assert!(reg.get(EngineType::Doris).unwrap().capabilities().batch_sink);
        assert!(reg.get(EngineType::Elasticsearch).unwrap().capabilities().batch_source);
        assert!(reg.get(EngineType::Kafka).unwrap().capabilities().streaming_source);
        assert!(reg.get(EngineType::Cos).unwrap().capabilities().batch_source);
        assert!(reg.get(EngineType::Postgres).unwrap().capabilities().supports_ddl);
        assert!(reg.get(EngineType::Kingbase).unwrap().capabilities().streaming_source);
        assert!(reg.get(EngineType::Mongodb).unwrap().capabilities().streaming_source);
        let redis_cap = reg.get(EngineType::Redis).unwrap().capabilities();
        assert!(!redis_cap.batch_source && redis_cap.batch_sink && redis_cap.streaming_sink);
        let ch_cap = reg.get(EngineType::Clickhouse).unwrap().capabilities();
        assert!(ch_cap.batch_source && ch_cap.batch_sink && ch_cap.streaming_source && ch_cap.supports_ddl);
        let hdfs_cap = reg.get(EngineType::Hdfs).unwrap().capabilities();
        assert!(hdfs_cap.batch_source && hdfs_cap.batch_sink && !hdfs_cap.streaming_source);
        let sf_cap = reg.get(EngineType::Snowflake).unwrap().capabilities();
        assert!(sf_cap.batch_source && sf_cap.batch_sink && sf_cap.supports_ddl && sf_cap.supports_upsert);
        let mssql_cap = reg.get(EngineType::Sqlserver).unwrap().capabilities();
        assert!(mssql_cap.batch_source && mssql_cap.batch_sink && mssql_cap.streaming_source && mssql_cap.supports_ddl);
        let stream_cap = reg.get(EngineType::Stream).unwrap().capabilities();
        assert!(stream_cap.batch_source && stream_cap.batch_sink);
        let file_cap = reg.get(EngineType::File).unwrap().capabilities();
        assert!(file_cap.batch_source && file_cap.batch_sink);
        let rs_cap = reg.get(EngineType::Rustsql).unwrap().capabilities();
        assert!(
            rs_cap.batch_source
                && rs_cap.batch_sink
                && rs_cap.streaming_source
                && rs_cap.streaming_sink
                && rs_cap.supports_ddl
                && rs_cap.supports_upsert
                && rs_cap.supports_delete
        );
    }
}
