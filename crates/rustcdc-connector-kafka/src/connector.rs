use crate::codec::{decode_kafka_message_with_config, KafkaDecodeConfig, KafkaMessageFormat};
use crate::config::{is_loopback_host, parse_host_port_entry, KAFKA_BROKER_POOL_MAX_PER_HOST};
use crate::connection::KafkaConn;
use crate::protocol::ClusterMetadata;
use anyhow::{anyhow, Result};
use async_trait::async_trait;
use std::collections::BTreeMap;
use std::sync::atomic::AtomicUsize;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Mutex;
use tracing::{debug, warn};
use rustcdc_connector_api::{
    BatchSink, BatchSource, CatalogClient, ConnectorCapabilities, ConnectorFactory,
    StreamingSource,
};
use rustcdc_protocol::{CellValue, DataSourceSpec, EffectiveAdvancedParams, EngineType, ResourceId};
use rustcdc_schema::{ColumnSchema, TableSchema};

pub(crate) const KAFKA_BROKER_POOL_IDLE_TTL: Duration = Duration::from_secs(60);
pub(crate) type BrokerConnPool =
    Arc<Mutex<BTreeMap<(String, u16), Vec<(tokio::time::Instant, KafkaConn)>>>>;

/// Pure-Rust Apache Kafka / Tencent Cloud CKafka connector (Source + Sink).
#[derive(Clone)]
pub struct KafkaConnector {
    pub(crate) ds: DataSourceSpec,
    pub(crate) format: KafkaMessageFormat,
    pub(crate) decode_config: KafkaDecodeConfig,
    pub(crate) auto_offset_reset: String,
    connect_timeout: Duration,
    rpc_timeout: Duration,
    pub(crate) rr_counter: Arc<AtomicUsize>,
    pub(crate) broker_pool: BrokerConnPool,
    meta_cache: Arc<Mutex<BTreeMap<String, (tokio::time::Instant, ClusterMetadata)>>>,
}

impl KafkaConnector {
    pub fn new(ds: &DataSourceSpec, adv: &EffectiveAdvancedParams) -> Result<Self> {
        let decode_config = KafkaDecodeConfig::from_sources(ds, adv)?;
        let format = decode_config.format;
        let raw_reset = adv
            .kafka_auto_offset_reset
            .as_deref()
            .or_else(|| ds.extra_config.get("auto_offset_reset").and_then(|v| v.as_str()))
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("earliest")
            .to_ascii_lowercase();
        if !matches!(raw_reset.as_str(), "earliest" | "latest" | "none" | "error") {
            return Err(anyhow!(
                "FATAL_POLICY_ERROR: 不支持的 Kafka auto_offset_reset '{}'（仅支持 earliest / latest / none）",
                raw_reset
            ));
        }
        let connect_timeout = Duration::from_secs(adv.connect_timeout_secs.clamp(3, 60));
        let rpc_timeout_secs = ds
            .extra_config
            .get("request_timeout_secs")
            .and_then(|v| {
                v.as_u64()
                    .or_else(|| v.as_str().and_then(|s| s.trim().parse::<u64>().ok()))
            })
            .map(|s| s.clamp(5, 120))
            .unwrap_or_else(|| adv.query_timeout_secs.clamp(10, 30));
        Ok(Self {
            ds: ds.clone(),
            format,
            decode_config,
            auto_offset_reset: raw_reset,
            connect_timeout,
            rpc_timeout: Duration::from_secs(rpc_timeout_secs),
            rr_counter: Arc::new(AtomicUsize::new(0)),
            broker_pool: Arc::new(Mutex::new(BTreeMap::new())),
            meta_cache: Arc::new(Mutex::new(BTreeMap::new())),
        })
    }

    pub fn connect_timeout(&self) -> Duration {
        self.connect_timeout
    }

    pub fn rpc_timeout(&self) -> Duration {
        self.rpc_timeout
    }

    pub(crate) async fn take_or_connect_broker(&self, host: &str, port: u16) -> Result<KafkaConn> {
        let key = (host.to_string(), port);
        loop {
            let candidate = {
                let mut guard = self.broker_pool.lock().await;
                let popped = guard.get_mut(&key).and_then(|v| v.pop());
                if guard.get(&key).is_some_and(|v| v.is_empty()) {
                    guard.remove(&key);
                }
                popped
            };
            let Some((returned_at, conn)) = candidate else {
                break;
            };
            if returned_at.elapsed() <= KAFKA_BROKER_POOL_IDLE_TTL && conn.is_healthy_for_reuse() {
                return Ok(conn);
            }
        }
        self.connect_broker(host, port).await
    }

    pub(crate) async fn return_broker(&self, host: String, port: u16, conn: KafkaConn) {
        if !conn.is_healthy_for_reuse() {
            return;
        }
        let mut guard = self.broker_pool.lock().await;
        let list = guard.entry((host, port)).or_default();
        list.retain(|(ts, _)| ts.elapsed() <= KAFKA_BROKER_POOL_IDLE_TTL);
        if list.len() < KAFKA_BROKER_POOL_MAX_PER_HOST {
            list.push((tokio::time::Instant::now(), conn));
        }
    }

    pub(crate) async fn get_topic_metadata(&self, topic: &str, force_refresh: bool) -> Result<ClusterMetadata> {
        const META_TTL: Duration = Duration::from_secs(60);
        if !force_refresh {
            let guard = self.meta_cache.lock().await;
            if let Some((ts, meta)) = guard.get(topic) {
                if ts.elapsed() < META_TTL {
                    return Ok(meta.clone());
                }
            }
        }
        let mut meta_conn = self.connect_any_bootstrap().await?;
        let meta = meta_conn.metadata(Some(&[topic.to_string()])).await?;
        // Never cache incomplete metadata (e.g. missing topic, 0 partitions, or any leaderless/erroring partition)
        let is_complete = meta
            .topics
            .iter()
            .find(|t| t.name == topic)
            .is_some_and(|tm| {
                tm.is_healthy()
                    && !tm.partitions.is_empty()
                    && tm.partitions.iter().all(|p| p.is_healthy())
            });
        if is_complete {
            self.meta_cache
                .lock()
                .await
                .insert(topic.to_string(), (tokio::time::Instant::now(), meta.clone()));
        } else {
            self.meta_cache.lock().await.remove(topic);
        }
        Ok(meta)
    }

    pub(crate) fn bootstrap_brokers(&self) -> Vec<(String, u16)> {
        let default_port = if self.ds.port > 0 { self.ds.port } else { 9092 };
        if let Some(raw) = self
            .ds
            .extra_config
            .get("bootstrap_servers")
            .or_else(|| self.ds.extra_config.get("brokers"))
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let parsed: Vec<(String, u16)> = raw
                .split(',')
                .filter_map(|item| parse_host_port_entry(item, default_port))
                .collect();
            if !parsed.is_empty() {
                return parsed;
            }
        }
        if !self.ds.host.trim().is_empty() {
            if let Some(pair) = parse_host_port_entry(&self.ds.host, default_port) {
                return vec![pair];
            }
        }
        vec![(self.ds.host.clone(), default_port)]
    }

    pub(crate) fn effective_sasl_credentials(&self) -> (&str, &str) {
        let user = self
            .ds
            .extra_config
            .get("sasl_username")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(self.ds.username.as_str());
        let pass = self
            .ds
            .extra_config
            .get("sasl_password")
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
            .unwrap_or(self.ds.password.as_str());
        (user, pass)
    }

    pub fn security_params(&self) -> (bool, Option<String>) {
        let (eff_user, _) = self.effective_sasl_credentials();
        let explicit_sec = self
            .ds
            .extra_config
            .get("security_protocol")
            .and_then(|v| v.as_str())
            .map(|s| s.trim().to_ascii_uppercase())
            .filter(|s| !s.is_empty());
        let explicit_proto = self
            .ds
            .protocol
            .as_deref()
            .map(|p| p.trim().to_ascii_lowercase())
            .filter(|s| !s.is_empty());

        let (sec_proto, has_explicit_plaintext) = if let Some(sp) = explicit_sec {
            let is_plain = sp == "PLAINTEXT" || sp == "SASL_PLAINTEXT";
            (sp, is_plain)
        } else {
            match explicit_proto.as_deref() {
                Some("ssl") | Some("tls") => ("SSL".to_string(), false),
                Some("sasl_ssl") => ("SASL_SSL".to_string(), false),
                Some("sasl_plaintext") => ("SASL_PLAINTEXT".to_string(), true),
                Some("plaintext") | Some("tcp") | Some("kafka") => {
                    if !eff_user.trim().is_empty() {
                        ("SASL_PLAINTEXT".to_string(), true)
                    } else {
                        ("PLAINTEXT".to_string(), true)
                    }
                }
                _ => {
                    if !eff_user.trim().is_empty() {
                        ("SASL_PLAINTEXT".to_string(), false)
                    } else {
                        ("PLAINTEXT".to_string(), false)
                    }
                }
            }
        };
        let use_tls = if has_explicit_plaintext {
            false
        } else {
            sec_proto.contains("SSL") || self.ds.verify_ssl
        };
        let sasl_mech = if sec_proto.contains("SASL") {
            Some(
                self.ds
                    .extra_config
                    .get("sasl_mechanism")
                    .and_then(|v| v.as_str())
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .unwrap_or("PLAIN")
                    .to_string(),
            )
        } else {
            None
        };
        (use_tls, sasl_mech)
    }

    pub(crate) async fn connect_broker(&self, host: &str, port: u16) -> Result<KafkaConn> {
        let (use_tls, sasl_mech) = self.security_params();
        let (user, pass) = self.effective_sasl_credentials();
        KafkaConn::connect(
            host,
            port,
            use_tls,
            self.ds.verify_ssl,
            sasl_mech.as_deref(),
            user,
            pass,
            self.connect_timeout,
            self.rpc_timeout,
        )
        .await
    }

    pub(crate) async fn connect_any_bootstrap(&self) -> Result<KafkaConn> {
        let mut last_err = None;
        for (host, port) in self.bootstrap_brokers() {
            match self.connect_broker(&host, port).await {
                Ok(c) => return Ok(c),
                Err(e) => {
                    warn!("Kafka bootstrap {}:{} failed: {}", host, port, e);
                    last_err = Some(e);
                }
            }
        }
        Err(last_err.unwrap_or_else(|| anyhow!("no Kafka bootstrap brokers configured")))
    }

    pub(crate) fn resolve_leader_addr(
        &self,
        meta: &ClusterMetadata,
        leader_id: i32,
    ) -> (String, u16) {
        let bootstraps = self.bootstrap_brokers();
        let fallback = bootstraps
            .iter()
            .find(|(h, _)| !h.trim().is_empty())
            .cloned()
            .unwrap_or_else(|| (self.ds.host.clone(), self.ds.port));
        let remote_bootstrap = bootstraps
            .iter()
            .find(|(h, _)| !h.trim().is_empty() && !is_loopback_host(h))
            .cloned();

        if let Some(b) = meta.brokers.iter().find(|b| b.node_id == leader_id) {
            if is_loopback_host(&b.host) {
                if let Some((remote_host, _)) = remote_bootstrap {
                    return (remote_host, b.port);
                }
            }
            if !b.host.trim().is_empty() {
                return (b.host.clone(), b.port);
            }
        }
        fallback
    }

    pub(crate) fn topic_name<'a>(&'a self, res: &'a ResourceId) -> &'a str {
        if !res.name.trim().is_empty() {
            res.name.trim()
        } else {
            res.namespace.trim()
        }
    }
}

pub(crate) fn infer_col_type(val: &CellValue) -> &'static str {
    match val {
        CellValue::Bool(_) => "boolean",
        CellValue::Int(_) | CellValue::UInt(_) => "bigint",
        CellValue::Float(_) => "double",
        CellValue::Decimal(_) => "decimal",
        CellValue::Bytes(_) => "binary",
        CellValue::Json(_) | CellValue::Map(_) => "json",
        CellValue::Array(_) => "array",
        _ => "string",
    }
}

#[async_trait]
impl CatalogClient for KafkaConnector {
    async fn ping(&self) -> Result<()> {
        let mut conn = self.connect_any_bootstrap().await?;
        let meta = conn.metadata(Some(&[])).await?;
        debug!("Kafka ping ok: {} brokers discovered", meta.brokers.len());
        Ok(())
    }

    async fn list_namespaces(&self) -> Result<Vec<String>> {
        Ok(vec!["_default".to_string()])
    }

    async fn list_resources(&self, _namespace: &str) -> Result<Vec<String>> {
        let mut conn = self.connect_any_bootstrap().await?;
        let meta = conn.metadata(None).await?;
        let mut topics: Vec<String> = meta
            .topics
            .into_iter()
            .filter(|t| t.is_healthy() && !t.is_internal && !t.name.starts_with("__"))
            .map(|t| t.name)
            .collect();
        topics.sort();
        topics.dedup();
        Ok(topics)
    }

    async fn introspect_schema(&self, resource: &ResourceId) -> Result<TableSchema> {
        let topic = self.topic_name(resource);
        let mut conn = self.connect_any_bootstrap().await?;
        let meta = conn.metadata(Some(&[topic.to_string()])).await?;
        let mut col_types: BTreeMap<String, Option<String>> = BTreeMap::new();
        let mut sampled_records = 0usize;

        if let Some(tmeta) = meta.topics.iter().find(|t| t.name == topic) {
            for part in tmeta.partitions.iter().filter(|p| p.is_healthy()).take(16) {
                if sampled_records >= 20 {
                    break;
                }
                let (lh, lp) = self.resolve_leader_addr(&meta, part.leader);
                if let Ok(mut lconn) = self.connect_broker(&lh, lp).await {
                    let earliest = lconn.list_offsets(topic, part.partition_id, -2).await.unwrap_or(0);
                    let latest = lconn.list_offsets(topic, part.partition_id, -1).await.unwrap_or(earliest);
                    if latest <= earliest {
                        continue;
                    }
                    let sample_off = (latest - 10).max(earliest);
                    if let Ok(fetched) = lconn
                        .fetch(topic, part.partition_id, sample_off, 1000, 1024 * 1024)
                        .await
                    {
                        for rec in fetched.records.iter().take(20usize.saturating_sub(sampled_records)) {
                            if let Some(ref payload) = rec.value {
                                if let Ok(evs) = decode_kafka_message_with_config(
                                    &self.decode_config,
                                    "_default",
                                    topic,
                                    payload,
                                    rec.timestamp_ms,
                                ) {
                                    sampled_records += 1;
                                    for ev in evs {
                                        for (c, v) in ev.row.columns.iter().zip(ev.row.values.iter()) {
                                            let slot = col_types.entry(c.clone()).or_insert(None);
                                            if !v.is_null() {
                                                let inferred = infer_col_type(v);
                                                match slot {
                                                    None => *slot = Some(inferred.to_string()),
                                                    Some(existing) if existing != inferred => {
                                                        let widened = match (existing.as_str(), inferred) {
                                                            ("bigint", "double") | ("double", "bigint") => "double",
                                                            _ => "string",
                                                        };
                                                        *existing = widened.to_string();
                                                    }
                                                    _ => {}
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }

        let columns: Vec<ColumnSchema> = col_types
            .into_iter()
            .map(|(name, dt)| ColumnSchema::from_raw_type(name, dt.unwrap_or_else(|| "string".to_string())))
            .collect();
        Ok(TableSchema {
            database: "_default".to_string(),
            table: topic.to_string(),
            columns,
            primary_keys: Vec::new(),
            unique_keys: Vec::new(),
            comment: None,
            table_model: Some("KAFKA".to_string()),
        })
    }
}

pub struct KafkaConnectorFactory;

impl ConnectorFactory for KafkaConnectorFactory {
    fn engine_type(&self) -> EngineType {
        EngineType::Kafka
    }

    fn capabilities(&self) -> ConnectorCapabilities {
        ConnectorCapabilities {
            batch_source: true,
            batch_sink: true,
            streaming_source: true,
            streaming_sink: true,
            supports_ddl: false,
            supports_upsert: false,
            supports_delete: true,
        }
    }

    fn create_catalog(
        &self,
        ds: &DataSourceSpec,
        adv: &EffectiveAdvancedParams,
    ) -> Result<Arc<dyn CatalogClient>> {
        Ok(Arc::new(KafkaConnector::new(ds, adv)?))
    }

    fn create_batch_source(
        &self,
        ds: &DataSourceSpec,
        adv: &EffectiveAdvancedParams,
    ) -> Result<Arc<dyn BatchSource>> {
        Ok(Arc::new(KafkaConnector::new(ds, adv)?))
    }

    fn create_streaming_source(
        &self,
        ds: &DataSourceSpec,
        adv: &EffectiveAdvancedParams,
    ) -> Result<Arc<dyn StreamingSource>> {
        Ok(Arc::new(KafkaConnector::new(ds, adv)?))
    }

    fn create_batch_sink(
        &self,
        ds: &DataSourceSpec,
        adv: &EffectiveAdvancedParams,
    ) -> Result<Arc<dyn BatchSink>> {
        Ok(Arc::new(KafkaConnector::new(ds, adv)?))
    }
}
