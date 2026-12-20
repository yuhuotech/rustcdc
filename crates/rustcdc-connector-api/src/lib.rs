use anyhow::{anyhow, Result};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use tokio::sync::watch;
use rustcdc_protocol::{
    ChangeEvent, DataSourceSpec, DmlOp, EffectiveAdvancedParams, EngineType, ResourceId, RowRecord,
    WriteMode,
};
use rustcdc_schema::{CreateTableOptions, TableIndexMeta, TableSchema};

pub mod split_util;

/// Describes what sync directions and capabilities a connector supports.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct ConnectorCapabilities {
    pub batch_source: bool,
    pub batch_sink: bool,
    pub streaming_source: bool,
    pub streaming_sink: bool,
    pub supports_ddl: bool,
    pub supports_upsert: bool,
    pub supports_delete: bool,
}

/// A single unit of parallel batch reading produced by `BatchSource::plan_splits`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SplitPlan {
    pub split_id: u64,
    pub description: String,
    /// Connector-specific split predicate (SQL WHERE, ES slice id/max, COS object key list, Mongo _id range, etc.)
    pub spec: serde_json::Value,
    #[serde(default)]
    pub estimated_rows: Option<u64>,
}

/// Result of writing a batch of records to a `BatchSink`.
#[derive(Debug, Clone, Default)]
pub struct SinkWriteOutcome {
    pub written_rows: u64,
    pub bytes_written: u64,
    pub filtered_rows: u64,
    pub dirty_rows: Vec<(RowRecord, String)>,
    pub extra_error_url: Option<String>,
}

/// Messages yielded by a `StreamingSource`.
#[derive(Debug, Clone)]
pub enum StreamMessage {
    /// Emitted when an inline initial snapshot starts for a specific table.
    SnapshotTableStart {
        resource: ResourceId,
        total_rows: u64,
    },
    /// Emitted once all initial snapshot rows for a specific table have been yielded.
    SnapshotTableDone {
        resource: ResourceId,
        done_rows: u64,
    },
    /// Emitted once all tables in the initial snapshot phase have completed and the
    /// stream has fully transitioned to incremental capture.
    SnapshotAllDone,
    Change(ChangeEvent),
    /// Online DDL statement observed on a relational streaming source (e.g. RustSQL native CDC).
    Ddl {
        resource: ResourceId,
        sql: String,
        event_ts_ms: i64,
    },
    Offset(serde_json::Value),
    Heartbeat { ts_ms: i64 },
    /// Undecodable / malformed source record that must follow task dirty-data policy instead of silent skip.
    Dirty {
        resource: ResourceId,
        reason: String,
        raw_sample: Option<serde_json::Value>,
    },
}

pub type BatchCallback<'a> =
    Box<dyn FnMut(Vec<RowRecord>) -> Pin<Box<dyn Future<Output = Result<()>> + Send>> + Send + 'a>;

pub type StreamCallback<'a> =
    Box<dyn FnMut(StreamMessage) -> Pin<Box<dyn Future<Output = Result<()>> + Send>> + Send + 'a>;

/// Metadata & connectivity catalog interface implemented by every connector.
#[async_trait]
pub trait CatalogClient: Send + Sync {
    async fn ping(&self) -> Result<()>;
    async fn list_namespaces(&self) -> Result<Vec<String>>;
    async fn list_resources(&self, namespace: &str) -> Result<Vec<String>>;
    async fn introspect_schema(&self, resource: &ResourceId) -> Result<TableSchema>;
    /// Lists secondary / non-PK indexes on a relational resource (used on-demand by `IndexDiff` reconciliation).
    async fn list_indexes(&self, _resource: &ResourceId) -> Result<Vec<TableIndexMeta>> {
        Ok(Vec::new())
    }
    async fn ensure_resource(
        &self,
        _resource: &ResourceId,
        _source_schema: &TableSchema,
        _opts: &CreateTableOptions,
    ) -> Result<()> {
        Ok(())
    }
    async fn count_rows(&self, _resource: &ResourceId, _filter: Option<&str>) -> Result<Option<i64>> {
        Ok(None)
    }
    /// Execute a translated DDL statement on targets that support online DDL (e.g. PostgreSQL).
    /// Returns `Ok(true)` if executed, or `Ok(false)` when this engine does not support online DDL.
    async fn execute_ddl(&self, _ddl: &str) -> Result<bool> {
        Ok(false)
    }
    /// Best-effort physical cluster/instance fingerprint (e.g. PG system_identifier + db, ES cluster_uuid,
    /// MongoDB setName/hosts, MySQL server_uuid, Doris frontends) for same-instance self-truncate/self-loop guards.
    async fn cluster_fingerprint(&self) -> Result<Option<String>> {
        Ok(None)
    }
}

/// Parallel batch reader interface for offline / snapshot sync across all engines.
#[async_trait]
pub trait BatchSource: Send + Sync {
    async fn plan_splits(
        &self,
        resource: &ResourceId,
        split_key: Option<&str>,
        filter: Option<&str>,
        concurrency: u32,
    ) -> Result<Vec<SplitPlan>>;

    async fn read_split(
        &self,
        resource: &ResourceId,
        columns: &[String],
        split: &SplitPlan,
        batch_size: usize,
        on_batch: &mut BatchCallback<'_>,
    ) -> Result<u64>;

    /// Release any shared server-side cursor/snapshot resources created by `plan_splits` (e.g. ES shared PIT).
    async fn finish_splits(&self, _splits: &[SplitPlan]) -> Result<()> {
        Ok(())
    }
}

/// Streaming / incremental source interface (Kafka, ES watermark/PIT, MongoDB Change Streams, PG, etc.).
#[async_trait]
pub trait StreamingSource: Send + Sync {
    /// Captures a consistent replication/stream anchor BEFORE initial full snapshot begins
    /// (e.g., creating a PostgreSQL logical replication slot + recording LSN, or capturing
    /// MongoDB ReplicaSet `operationTime`) so concurrent writes during full scan are never lost.
    async fn capture_initial_anchor(
        &self,
        _resources: &[ResourceId],
    ) -> Result<Option<serde_json::Value>> {
        Ok(None)
    }

    async fn run_stream(
        &self,
        resources: &[ResourceId],
        initial_offset: Option<serde_json::Value>,
        on_message: &mut StreamCallback<'_>,
        stop_rx: watch::Receiver<bool>,
    ) -> Result<()>;
}

/// Unified batch/streaming sink interface across all target engines.
#[async_trait]
pub trait BatchSink: Send + Sync {
    async fn prepare_target(
        &self,
        resource: &ResourceId,
        truncate_before_write: bool,
        pre_sql: Option<&str>,
    ) -> Result<()> {
        if truncate_before_write {
            return Err(anyhow!(
                "FATAL_POLICY_ERROR: 目标连接器不支持清表写入 (truncate_before_write=true, resource={})",
                resource
            ));
        }
        if pre_sql.map(str::trim).is_some_and(|s| !s.is_empty()) {
            return Err(anyhow!(
                "FATAL_POLICY_ERROR: 目标连接器不支持前置 SQL (pre_sql, resource={})",
                resource
            ));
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
    ) -> Result<SinkWriteOutcome>;

    async fn finalize_target(
        &self,
        resource: &ResourceId,
        post_sql: Option<&str>,
    ) -> Result<()> {
        if post_sql.map(str::trim).is_some_and(|s| !s.is_empty()) {
            return Err(anyhow!(
                "FATAL_POLICY_ERROR: 目标连接器不支持后置 SQL (post_sql, resource={})",
                resource
            ));
        }
        Ok(())
    }

    /// Returns true if this sink supports staging-table atomic swap (`sink.atomic-swap=true`).
    fn supports_atomic_swap(&self) -> bool {
        false
    }

    /// Creates and returns a staging resource mirroring `target` so offline load writes into
    /// an isolated staging table without truncating or disrupting readers on `target`.
    async fn begin_atomic_swap(
        &self,
        target: &ResourceId,
        _run_id: i64,
        _pre_sql: Option<&str>,
    ) -> Result<ResourceId> {
        Err(anyhow!(
            "FATAL_POLICY_ERROR: 目标连接器不支持 sink.atomic-swap=true 原子换表 (target={})",
            target
        ))
    }

    /// Atomically swaps `staging` into `target`, drops the replaced table, and runs optional `post_sql`.
    async fn commit_atomic_swap(
        &self,
        target: &ResourceId,
        _staging: &ResourceId,
        _post_sql: Option<&str>,
    ) -> Result<()> {
        Err(anyhow!(
            "FATAL_POLICY_ERROR: 目标连接器不支持 sink.atomic-swap=true 原子换表提交 (target={})",
            target
        ))
    }

    /// Best-effort cleanup of an uncommitted staging table on run failure or cancellation.
    async fn abort_atomic_swap(
        &self,
        _target: &ResourceId,
        _staging: &ResourceId,
    ) -> Result<()> {
        Ok(())
    }
}

/// Factory registered in `ConnectorRegistry` for one `EngineType`.
pub trait ConnectorFactory: Send + Sync {
    fn engine_type(&self) -> EngineType;
    fn capabilities(&self) -> ConnectorCapabilities;

    fn create_catalog(
        &self,
        ds: &DataSourceSpec,
        adv: &EffectiveAdvancedParams,
    ) -> Result<Arc<dyn CatalogClient>>;

    fn create_batch_source(
        &self,
        _ds: &DataSourceSpec,
        _adv: &EffectiveAdvancedParams,
    ) -> Result<Arc<dyn BatchSource>> {
        Err(anyhow!(
            "Connector {:?} does not support batch source reading",
            self.engine_type()
        ))
    }

    fn create_streaming_source(
        &self,
        _ds: &DataSourceSpec,
        _adv: &EffectiveAdvancedParams,
    ) -> Result<Arc<dyn StreamingSource>> {
        Err(anyhow!(
            "Connector {:?} does not support streaming source reading",
            self.engine_type()
        ))
    }

    fn create_batch_sink(
        &self,
        _ds: &DataSourceSpec,
        _adv: &EffectiveAdvancedParams,
    ) -> Result<Arc<dyn BatchSink>> {
        Err(anyhow!(
            "Connector {:?} does not support sink writing",
            self.engine_type()
        ))
    }
}

/// Central pluggable registry dispatching connector operations by `EngineType`.
#[derive(Default, Clone)]
pub struct ConnectorRegistry {
    factories: HashMap<EngineType, Arc<dyn ConnectorFactory>>,
}

impl ConnectorRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register(&mut self, factory: Arc<dyn ConnectorFactory>) {
        self.factories.insert(factory.engine_type(), factory);
    }

    pub fn get(&self, engine_type: EngineType) -> Result<Arc<dyn ConnectorFactory>> {
        self.factories
            .get(&engine_type)
            .cloned()
            .ok_or_else(|| anyhow!("No connector registered for engine {:?}", engine_type))
    }

    pub fn registered_engines(&self) -> Vec<EngineType> {
        self.factories.keys().copied().collect()
    }

    pub async fn test_connection(
        &self,
        ds: &DataSourceSpec,
        adv: &EffectiveAdvancedParams,
    ) -> Result<()> {
        let factory = self.get(ds.engine_type)?;
        let catalog = factory.create_catalog(ds, adv)?;
        catalog.ping().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct DummySink;

    #[async_trait]
    impl BatchSink for DummySink {
        async fn write_batch(
            &self,
            _resource: &ResourceId,
            _events: &[(DmlOp, RowRecord)],
            _mode: WriteMode,
            _target_schema: Option<&TableSchema>,
            _isolate_dirty: bool,
        ) -> Result<SinkWriteOutcome> {
            Ok(SinkWriteOutcome::default())
        }
    }

    #[tokio::test]
    async fn default_batch_sink_rejects_unsupported_truncate_pre_and_post_sql() {
        let sink = DummySink;
        let res = ResourceId::new("db", "tbl");
        assert!(sink.prepare_target(&res, false, None).await.is_ok());
        assert!(sink.finalize_target(&res, None).await.is_ok());

        let err_trunc = sink.prepare_target(&res, true, None).await.unwrap_err();
        assert!(err_trunc.to_string().contains("FATAL_POLICY_ERROR"));

        let err_pre = sink
            .prepare_target(&res, false, Some("DELETE FROM tbl"))
            .await
            .unwrap_err();
        assert!(err_pre.to_string().contains("FATAL_POLICY_ERROR"));

        let err_post = sink
            .finalize_target(&res, Some("OPTIMIZE TABLE tbl"))
            .await
            .unwrap_err();
        assert!(err_post.to_string().contains("FATAL_POLICY_ERROR"));
    }
}
