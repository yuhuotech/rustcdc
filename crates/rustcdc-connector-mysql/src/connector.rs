use crate::client::{mysql_value_to_cell_with_opts, MysqlClient};
use crate::snapshot::{
    estimate_snapshot_cell_bytes, estimate_snapshot_row_fixed_heap_bytes, plan_mysql_chunks,
    read_mysql_chunk_in_batches, SnapshotChunkPlan,
};
use crate::writer::write_mysql_batch_with_schema;
use anyhow::{anyhow, Result};
use async_trait::async_trait;
use mysql_async::prelude::Queryable;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use rustcdc_connector_api::{
    BatchCallback, BatchSink, BatchSource, CatalogClient, ConnectorCapabilities, ConnectorFactory,
    SinkWriteOutcome, SplitPlan,
};
use rustcdc_protocol::{
    DataSourceSpec, DmlOp, EffectiveAdvancedParams, EngineType, ResourceId, RowRecord, WriteMode,
};
use rustcdc_schema::{build_create_table_ddl, CreateTableOptions, TableSchema};

#[derive(Debug, Clone, Serialize, Deserialize)]
struct MysqlSplitSpec {
    pk_column: Option<String>,
    lower_inclusive: Option<String>,
    upper_exclusive: Option<String>,
    upper_inclusive: bool,
    is_null_only: bool,
    is_numeric_range: bool,
    custom_where: Option<String>,
    #[serde(default)]
    prefix_eq: Vec<(String, String)>,
    #[serde(default)]
    keyset_pk_columns: Vec<String>,
    #[serde(default)]
    keyset_lower_exclusive: Option<Vec<String>>,
    #[serde(default)]
    keyset_upper_inclusive: Option<Vec<String>>,
    #[serde(default)]
    avg_row_bytes: u64,
    #[serde(default)]
    custom_sql: Option<String>,
}

const MAX_CUSTOM_SQL_BATCH_BYTES: usize = 16 * 1024 * 1024;

fn build_custom_sql_query(custom_sql: &str, custom_where: Option<&str>) -> String {
    let trimmed = custom_sql.trim().trim_end_matches(';');
    let last_line = trimmed.rsplit('\n').next().unwrap_or(trimmed);
    let inner = if last_line.contains("--") || last_line.contains('#') {
        format!("{trimmed}\n")
    } else {
        trimmed.to_string()
    };
    match custom_where.map(str::trim).filter(|s| !s.is_empty()) {
        Some(w) => format!("SELECT * FROM ({inner}) _rcdc_q WHERE ({w})"),
        None => format!("SELECT * FROM ({inner}) _rcdc_q"),
    }
}

fn should_flush_custom_sql_batch(
    buf_len: usize,
    batch_bytes: usize,
    batch_size: usize,
    max_batch_bytes: usize,
) -> bool {
    buf_len >= batch_size.max(1) || batch_bytes >= max_batch_bytes.max(1)
}

fn resolve_connector_timezone(ds: &DataSourceSpec) -> String {
    for key in ["timezone", "time_zone", "server_timezone"] {
        if let Some(v) = ds.extra_config.get(key).and_then(|v| v.as_str()) {
            let trimmed = v.trim();
            if !trimmed.is_empty() {
                return trimmed.to_string();
            }
        }
    }
    "Asia/Shanghai".to_string()
}

pub struct MysqlConnector {
    client: MysqlClient,
    ds: DataSourceSpec,
    adv: EffectiveAdvancedParams,
}

impl MysqlConnector {
    pub fn new(ds: &DataSourceSpec, adv: &EffectiveAdvancedParams) -> Result<Self> {
        let tz = resolve_connector_timezone(ds);
        Ok(Self {
            client: MysqlClient::connect(ds, adv, &tz)?,
            ds: ds.clone(),
            adv: adv.clone(),
        })
    }

    pub fn with_timezone(mut self, tz: impl Into<String>) -> Self {
        let s = tz.into();
        let trimmed = s.trim();
        if !trimmed.is_empty() {
            if let Ok(c) = MysqlClient::connect(&self.ds, &self.adv, trimmed) {
                self.client = c;
            }
        }
        self
    }

    pub fn timezone(&self) -> &str {
        self.client.timezone()
    }
}

#[async_trait]
impl CatalogClient for MysqlConnector {
    async fn ping(&self) -> Result<()> {
        self.client.ping().await
    }

    async fn list_namespaces(&self) -> Result<Vec<String>> {
        self.client.list_databases().await
    }

    async fn list_resources(&self, namespace: &str) -> Result<Vec<String>> {
        self.client.list_tables(namespace).await
    }

    async fn introspect_schema(&self, resource: &ResourceId) -> Result<TableSchema> {
        self.client
            .introspect_table_schema(&resource.namespace, &resource.name)
            .await
    }

    async fn list_indexes(&self, resource: &ResourceId) -> Result<Vec<rustcdc_schema::TableIndexMeta>> {
        self.client
            .list_table_indexes(&resource.namespace, &resource.name)
            .await
    }

    async fn ensure_resource(
        &self,
        resource: &ResourceId,
        source_schema: &TableSchema,
        opts: &CreateTableOptions,
    ) -> Result<()> {
        rustcdc_schema::validate_create_table_overrides(opts)?;
        self.client.ensure_database(&resource.namespace).await?;
        let built = build_create_table_ddl(source_schema, opts);
        if !built.ddl.is_empty() {
            self.client.execute_sql(&built.ddl).await?;
        }
        Ok(())
    }

    async fn count_rows(&self, resource: &ResourceId, filter: Option<&str>) -> Result<Option<i64>> {
        let count = self
            .client
            .count_rows(&resource.namespace, &resource.name, filter)
            .await?;
        Ok(Some(count))
    }

    async fn execute_ddl(&self, ddl: &str) -> Result<bool> {
        let trimmed = ddl.trim();
        if trimmed.is_empty() {
            return Ok(true);
        }
        self.client.execute_sql(trimmed).await?;
        Ok(true)
    }

    async fn cluster_fingerprint(&self) -> Result<Option<String>> {
        let fp = self.client.server_identity().await?;
        Ok(Some(fp))
    }
}

#[async_trait]
impl BatchSource for MysqlConnector {
    async fn plan_splits(
        &self,
        resource: &ResourceId,
        split_key: Option<&str>,
        filter: Option<&str>,
        concurrency: u32,
    ) -> Result<Vec<SplitPlan>> {
        if let Some(csql) = self
            .ds
            .extra_config
            .get("__custom_sql__")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let spec = MysqlSplitSpec {
                pk_column: None,
                lower_inclusive: None,
                upper_exclusive: None,
                upper_inclusive: false,
                is_null_only: false,
                is_numeric_range: false,
                custom_where: filter.map(str::trim).filter(|s| !s.is_empty()).map(String::from),
                prefix_eq: Vec::new(),
                keyset_pk_columns: Vec::new(),
                keyset_lower_exclusive: None,
                keyset_upper_inclusive: None,
                avg_row_bytes: 0,
                custom_sql: Some(csql.to_string()),
            };
            return Ok(vec![SplitPlan {
                split_id: 0,
                description: format!("mysql custom_sql {}", resource),
                spec: serde_json::to_value(spec)?,
                estimated_rows: None,
            }]);
        }
        let schema = self
            .client
            .introspect_table_schema(&resource.namespace, &resource.name)
            .await?;
        let chunk_size = (50_000usize / concurrency.max(1) as usize).max(5_000);
        let (chunks, est_rows) =
            plan_mysql_chunks(&self.client, &schema, split_key, filter, chunk_size).await?;
        let per_split = if chunks.is_empty() {
            None
        } else {
            Some((est_rows / chunks.len() as u64).max(1))
        };
        Ok(chunks
            .into_iter()
            .map(|c| {
                let spec = MysqlSplitSpec {
                    pk_column: c.pk_column,
                    lower_inclusive: c.lower_inclusive,
                    upper_exclusive: c.upper_exclusive,
                    upper_inclusive: c.upper_inclusive,
                    is_null_only: c.is_null_only,
                    is_numeric_range: c.is_numeric_range,
                    custom_where: c.custom_where,
                    prefix_eq: c.prefix_eq,
                    keyset_pk_columns: c.keyset_pk_columns,
                    keyset_lower_exclusive: c.keyset_lower_exclusive,
                    keyset_upper_inclusive: c.keyset_upper_inclusive,
                    avg_row_bytes: c.avg_row_bytes,
                    custom_sql: None,
                };
                SplitPlan {
                    split_id: c.chunk_id,
                    description: format!(
                        "mysql {}.{} chunk {}",
                        resource.namespace, resource.name, c.chunk_id
                    ),
                    spec: serde_json::to_value(spec).unwrap_or(serde_json::Value::Null),
                    estimated_rows: per_split,
                }
            })
            .collect())
    }

    async fn read_split(
        &self,
        resource: &ResourceId,
        columns: &[String],
        split: &SplitPlan,
        batch_size: usize,
        on_batch: &mut BatchCallback<'_>,
    ) -> Result<u64> {
        let spec: MysqlSplitSpec = serde_json::from_value(split.spec.clone())
            .map_err(|e| anyhow!("invalid MySQL split spec: {}", e))?;
        if let Some(ref csql) = spec.custom_sql {
            let sql = build_custom_sql_query(csql, spec.custom_where.as_deref());
            let mut conn = self.client.get_initialized_conn().await?;
            let _ = conn.query_drop("SET SESSION max_execution_time = 0").await;
            let _ = conn.query_drop("SET SESSION net_write_timeout = 600").await;
            let chunk_sz = batch_size.max(1);
            let init_cap = chunk_sz.min(4_096);
            let enable_time_adjuster = self.client.enable_time_adjuster();
            let mut stream = conn.query_iter(&sql).await?;
            let mut col_names: Option<Vec<String>> = None;
            let mut fixed_row_bytes = 0usize;
            let mut buf: Vec<RowRecord> = Vec::with_capacity(init_cap);
            let mut batch_bytes = 0usize;
            let mut total = 0u64;

            while let Some(row) = stream.next().await? {
                let cols = col_names.get_or_insert_with(|| {
                    let names: Vec<String> = row
                        .columns_ref()
                        .iter()
                        .map(|cm| cm.name_str().to_string())
                        .collect();
                    fixed_row_bytes = estimate_snapshot_row_fixed_heap_bytes(&names);
                    names
                });
                let mut values = Vec::with_capacity(cols.len());
                let mut row_bytes = fixed_row_bytes;
                for i in 0..cols.len() {
                    let cell =
                        mysql_value_to_cell_with_opts(row.as_ref(i), None, enable_time_adjuster);
                    row_bytes += estimate_snapshot_cell_bytes(&cell);
                    values.push(cell);
                }
                buf.push(RowRecord {
                    columns: cols.clone(),
                    values,
                });
                total += 1;
                batch_bytes += row_bytes;
                if should_flush_custom_sql_batch(
                    buf.len(),
                    batch_bytes,
                    chunk_sz,
                    MAX_CUSTOM_SQL_BATCH_BYTES,
                ) {
                    let batch = std::mem::replace(&mut buf, Vec::with_capacity(init_cap));
                    batch_bytes = 0;
                    on_batch(batch).await?;
                }
            }
            drop(stream);
            if !buf.is_empty() {
                on_batch(buf).await?;
            }
            return Ok(total);
        }
        let schema = self
            .client
            .introspect_table_schema(&resource.namespace, &resource.name)
            .await?;
        let plan = SnapshotChunkPlan {
            chunk_id: split.split_id,
            pk_column: spec.pk_column,
            lower_inclusive: spec.lower_inclusive,
            upper_exclusive: spec.upper_exclusive,
            upper_inclusive: spec.upper_inclusive,
            is_null_only: spec.is_null_only,
            is_numeric_range: spec.is_numeric_range,
            custom_where: spec.custom_where,
            prefix_eq: spec.prefix_eq,
            keyset_pk_columns: spec.keyset_pk_columns,
            keyset_lower_exclusive: spec.keyset_lower_exclusive,
            keyset_upper_inclusive: spec.keyset_upper_inclusive,
            avg_row_bytes: spec.avg_row_bytes,
        };
        read_mysql_chunk_in_batches(&self.client, &schema, columns, &plan, batch_size, |batch| {
            on_batch(batch)
        })
        .await
    }
}

#[async_trait]
impl BatchSink for MysqlConnector {
    async fn prepare_target(
        &self,
        resource: &ResourceId,
        truncate_before_write: bool,
        pre_sql: Option<&str>,
    ) -> Result<()> {
        if let Some(sql) = pre_sql.map(str::trim).filter(|s| !s.is_empty()) {
            self.client.execute_statements(sql).await?;
        }
        if truncate_before_write {
            let sql = format!(
                "TRUNCATE TABLE `{}`.`{}`",
                resource.namespace.replace('`', "``"),
                resource.name.replace('`', "``")
            );
            self.client.execute_sql(&sql).await?;
        }
        Ok(())
    }

    async fn write_batch(
        &self,
        resource: &ResourceId,
        events: &[(DmlOp, RowRecord)],
        mode: WriteMode,
        target_schema: Option<&TableSchema>,
        isolate_dirty: bool,
    ) -> Result<SinkWriteOutcome> {
        let pks: Vec<String> = target_schema
            .map(|s| s.primary_keys.clone())
            .unwrap_or_default();
        let report = write_mysql_batch_with_schema(
            &self.client,
            &resource.namespace,
            &resource.name,
            &pks,
            events,
            mode,
            isolate_dirty,
            target_schema,
        )
        .await?;
        Ok(SinkWriteOutcome {
            written_rows: report.written_rows,
            bytes_written: 0,
            filtered_rows: 0,
            dirty_rows: report
                .dirty_rows
                .into_iter()
                .map(|d| (d.row, d.error))
                .collect(),
            extra_error_url: None,
        })
    }

    async fn finalize_target(
        &self,
        _resource: &ResourceId,
        post_sql: Option<&str>,
    ) -> Result<()> {
        if let Some(sql) = post_sql.map(str::trim).filter(|s| !s.is_empty()) {
            self.client.execute_statements(sql).await?;
        }
        Ok(())
    }
}

pub struct MysqlConnectorFactory;

impl ConnectorFactory for MysqlConnectorFactory {
    fn engine_type(&self) -> EngineType {
        EngineType::Mysql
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
        Ok(Arc::new(MysqlConnector::new(ds, adv)?))
    }

    fn create_batch_source(
        &self,
        ds: &DataSourceSpec,
        adv: &EffectiveAdvancedParams,
    ) -> Result<Arc<dyn BatchSource>> {
        Ok(Arc::new(MysqlConnector::new(ds, adv)?))
    }

    fn create_batch_sink(
        &self,
        ds: &DataSourceSpec,
        adv: &EffectiveAdvancedParams,
    ) -> Result<Arc<dyn BatchSink>> {
        Ok(Arc::new(MysqlConnector::new(ds, adv)?))
    }
}

/// OceanBase (MySQL Tenant) pure-Rust connector reusing MySQL protocol + `obbinlog` Binlog V4 streaming.
pub struct OceanbaseConnectorFactory;

impl ConnectorFactory for OceanbaseConnectorFactory {
    fn engine_type(&self) -> EngineType {
        EngineType::Oceanbase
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
        Ok(Arc::new(MysqlConnector::new(ds, adv)?))
    }

    fn create_batch_source(
        &self,
        ds: &DataSourceSpec,
        adv: &EffectiveAdvancedParams,
    ) -> Result<Arc<dyn BatchSource>> {
        Ok(Arc::new(MysqlConnector::new(ds, adv)?))
    }

    fn create_batch_sink(
        &self,
        ds: &DataSourceSpec,
        adv: &EffectiveAdvancedParams,
    ) -> Result<Arc<dyn BatchSink>> {
        Ok(Arc::new(MysqlConnector::new(ds, adv)?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    fn sample_ds(extra: BTreeMap<String, serde_json::Value>) -> DataSourceSpec {
        DataSourceSpec {
            id: 1,
            name: "mysql-test".into(),
            engine_type: EngineType::Mysql,
            protocol: None,
            host: "127.0.0.1".into(),
            port: 3306,
            http_port: None,
            database: "shop".into(),
            username: "root".into(),
            password: "".into(),
            verify_ssl: false,
            extra_config: extra,
        }
    }

    #[test]
    fn mysql_connector_reads_configured_timezone_and_supports_with_timezone() {
        let adv = EffectiveAdvancedParams::default();

        // Default timezone when unspecified
        let default_conn = MysqlConnector::new(&sample_ds(BTreeMap::new()), &adv).unwrap();
        assert_eq!(default_conn.timezone(), "Asia/Shanghai");

        // Configured timezone from DataSourceSpec.extra_config
        let mut extra = BTreeMap::new();
        extra.insert("timezone".into(), serde_json::json!("America/New_York"));
        let configured_conn = MysqlConnector::new(&sample_ds(extra), &adv).unwrap();
        assert_eq!(configured_conn.timezone(), "America/New_York");

        // Explicit with_timezone builder override
        let overridden = configured_conn.with_timezone("UTC");
        assert_eq!(overridden.timezone(), "UTC");

        // OceanBase dedicated obbinlog endpoint resolution
        let mut ob_extra = BTreeMap::new();
        ob_extra.insert("obbinlog_host".into(), serde_json::json!("10.0.0.88"));
        ob_extra.insert("obbinlog_port".into(), serde_json::json!(2983));
        let mut ob_ds = sample_ds(ob_extra);
        ob_ds.engine_type = EngineType::Oceanbase;
        assert_eq!(
            crate::binlog::MysqlBinlogConsumer::resolve_binlog_endpoint(&ob_ds),
            ("10.0.0.88".to_string(), 2983)
        );
        assert_eq!(
            OceanbaseConnectorFactory.engine_type(),
            EngineType::Oceanbase
        );

        // M-16: custom_sql streaming wrapper and row/byte flush thresholds
        assert_eq!(
            build_custom_sql_query("SELECT id FROM t;", None),
            "SELECT * FROM (SELECT id FROM t) _rcdc_q"
        );
        assert_eq!(
            build_custom_sql_query("SELECT id FROM t;", Some("id > 10")),
            "SELECT * FROM (SELECT id FROM t) _rcdc_q WHERE (id > 10)"
        );
        assert!(!should_flush_custom_sql_batch(99, 1024, 100, MAX_CUSTOM_SQL_BATCH_BYTES));
        assert!(should_flush_custom_sql_batch(100, 1024, 100, MAX_CUSTOM_SQL_BATCH_BYTES));
        assert!(should_flush_custom_sql_batch(1, MAX_CUSTOM_SQL_BATCH_BYTES, 100, MAX_CUSTOM_SQL_BATCH_BYTES));
    }
}
