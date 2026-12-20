use crate::codec::encode_kafka_message_with_db;
use crate::config::{
    is_retryable_produce_error, parse_kafka_acks, DEFAULT_PRODUCE_BATCH_BYTES,
};
use crate::connector::KafkaConnector;
use crate::protocol::{encode_record_batch_v2, kafka_murmur2, KafkaProtocolError};
use anyhow::{anyhow, Result};
use async_trait::async_trait;
use chrono::Utc;
use std::collections::BTreeMap;
use std::sync::atomic::Ordering;
use std::time::Duration;
use tracing::warn;
use rustcdc_connector_api::{BatchSink, SinkWriteOutcome};
use rustcdc_protocol::{DmlOp, ResourceId, RowRecord, WriteMode};
use rustcdc_schema::TableSchema;

pub type KeyValueRecord = (Option<Vec<u8>>, Vec<u8>);

/// Splits records destined for one partition into size-bounded batches so no single
/// `RecordBatch v2` exceeds `max_batch_bytes` (preventing Kafka `MESSAGE_TOO_LARGE` errors).
pub fn split_record_batches_by_size(
    recs: &[KeyValueRecord],
    max_batch_bytes: usize,
) -> Vec<&[KeyValueRecord]> {
    if recs.is_empty() {
        return Vec::new();
    }
    let limit = max_batch_bytes.max(1024);
    const BATCH_HEADER_OVERHEAD: usize = 64;
    const RECORD_OVERHEAD: usize = 32;
    let mut chunks = Vec::new();
    let mut start = 0usize;
    let mut acc = BATCH_HEADER_OVERHEAD;
    for (idx, (key, val)) in recs.iter().enumerate() {
        let rec_size = RECORD_OVERHEAD + key.as_ref().map_or(0, |k| k.len()) + val.len();
        if idx > start && acc + rec_size > limit {
            chunks.push(&recs[start..idx]);
            start = idx;
            acc = BATCH_HEADER_OVERHEAD + rec_size;
        } else {
            acc += rec_size;
        }
    }
    if start < recs.len() {
        chunks.push(&recs[start..]);
    }
    chunks
}

#[async_trait]
impl BatchSink for KafkaConnector {
    async fn write_batch(
        &self,
        resource: &ResourceId,
        events: &[(DmlOp, RowRecord)],
        _mode: WriteMode,
        target_schema: Option<&TableSchema>,
        _isolate_dirty: bool,
    ) -> Result<SinkWriteOutcome> {
        if events.is_empty() {
            return Ok(SinkWriteOutcome::default());
        }
        let topic = self.topic_name(resource);
        let mut meta = self.get_topic_metadata(topic, false).await?;
        let mut sorted_parts = {
            let tmeta = meta
                .topics
                .iter()
                .find(|t| t.name == topic)
                .ok_or_else(|| {
                    anyhow!("Kafka target topic '{}' not found in broker metadata", topic)
                })?;
            if !tmeta.is_healthy() {
                return Err(KafkaProtocolError::new(
                    "Metadata",
                    tmeta.error_code,
                    Some(format!("target topic '{}'", topic)),
                )
                .into());
            }
            let mut p = tmeta.partitions.clone();
            p.sort_by_key(|x| x.partition_id);
            p
        };
        if sorted_parts.is_empty() {
            return Err(anyhow!("Kafka target topic '{}' has 0 partitions", topic));
        }
        let part_count = sorted_parts.len();

        let key_cols: Vec<String> = self
            .ds
            .extra_config
            .get("key_columns")
            .and_then(|v| v.as_str())
            .map(|s| {
                s.split(',')
                    .map(|x| x.trim().to_string())
                    .filter(|x| !x.is_empty())
                    .collect()
            })
            .filter(|v: &Vec<String>| !v.is_empty())
            .or_else(|| target_schema.map(|s| s.primary_keys.clone()))
            .unwrap_or_default();

        let mut by_part: BTreeMap<i32, Vec<(Option<Vec<u8>>, Vec<u8>)>> = BTreeMap::new();
        let mut bytes_written = 0u64;
        for (op, row) in events {
            let (key, val) = encode_kafka_message_with_db(
                self.format,
                *op,
                row,
                &key_cols,
                &resource.namespace,
                topic,
            )?;
            bytes_written += val.len() as u64 + key.as_ref().map(|k| k.len() as u64).unwrap_or(0);
            let idx = if let Some(ref k) = key {
                (kafka_murmur2(k) as usize) % part_count
            } else {
                self.rr_counter.fetch_add(1, Ordering::Relaxed) % part_count
            };
            let part_id = sorted_parts[idx].partition_id;
            by_part.entry(part_id).or_default().push((key, val));
        }

        let acks = parse_kafka_acks(&self.ds.extra_config)?;
        let max_batch_bytes = self
            .ds
            .extra_config
            .get("max_batch_bytes")
            .and_then(|v| v.as_u64())
            .map(|v| (v as usize).clamp(16 * 1024, 32 * 1024 * 1024))
            .unwrap_or(DEFAULT_PRODUCE_BATCH_BYTES);
        let now_ms = Utc::now().timestamp_millis();

        for (part_id, recs) in by_part {
            for sub_batch in split_record_batches_by_size(&recs, max_batch_bytes) {
                let batch_bytes = encode_record_batch_v2(sub_batch, now_ms);
                let mut attempt = 0u32;
                loop {
                    attempt += 1;
                    let part_meta = sorted_parts.iter().find(|p| p.partition_id == part_id);
                    let leader = match part_meta {
                        Some(p) if p.is_healthy() => p.leader,
                        other => {
                            let code = other
                                .map(|p| if p.error_code != 0 { p.error_code } else { 5 })
                                .unwrap_or(3);
                            let err: anyhow::Error = KafkaProtocolError::new(
                                "Metadata",
                                code,
                                Some(format!(
                                    "topic '{}' partition {} leader unavailable (meta={:?})",
                                    topic, part_id, other
                                )),
                            )
                            .into();
                            if attempt < 3 {
                                warn!(
                                    "Kafka produce to {}[p{}] waiting for leader on attempt {} ({}); refreshing metadata",
                                    topic, part_id, attempt, err
                                );
                                tokio::time::sleep(Duration::from_millis(150 * attempt as u64)).await;
                                if let Ok(fresh) = self.get_topic_metadata(topic, true).await {
                                    meta = fresh;
                                    if let Some(tm) = meta.topics.iter().find(|t| t.name == topic) {
                                        sorted_parts = tm.partitions.clone();
                                        sorted_parts.sort_by_key(|x| x.partition_id);
                                    }
                                }
                                continue;
                            }
                            return Err(err);
                        }
                    };
                    let (lh, lp) = self.resolve_leader_addr(&meta, leader);
                    let conn_res = if attempt == 1 {
                        self.take_or_connect_broker(&lh, lp).await
                    } else {
                        self.connect_broker(&lh, lp).await
                    };
                    let mut lconn = match conn_res {
                        Ok(c) => c,
                        Err(e) if attempt < 3 && is_retryable_produce_error(&e) => {
                            tokio::time::sleep(Duration::from_millis(100 * attempt as u64)).await;
                            if let Ok(fresh) = self.get_topic_metadata(topic, true).await {
                                meta = fresh;
                                if let Some(tm) = meta.topics.iter().find(|t| t.name == topic) {
                                    sorted_parts = tm.partitions.clone();
                                    sorted_parts.sort_by_key(|x| x.partition_id);
                                }
                            }
                            continue;
                        }
                        Err(e) => return Err(e),
                    };

                    match lconn
                        .produce(acks, 30_000, topic, part_id, &batch_bytes)
                        .await
                    {
                        Ok(_) => {
                            self.return_broker(lh, lp, lconn).await;
                            break;
                        }
                        Err(e) if attempt < 3 && is_retryable_produce_error(&e) => {
                            warn!(
                                "Kafka produce to {}[p{}] failed on attempt {} ({}); refreshing metadata & retrying",
                                topic, part_id, attempt, e
                            );
                            drop(lconn);
                            tokio::time::sleep(Duration::from_millis(150 * attempt as u64)).await;
                            if let Ok(fresh) = self.get_topic_metadata(topic, true).await {
                                meta = fresh;
                                if let Some(tm) = meta.topics.iter().find(|t| t.name == topic) {
                                    sorted_parts = tm.partitions.clone();
                                    sorted_parts.sort_by_key(|x| x.partition_id);
                                }
                            }
                        }
                        Err(e) => return Err(e),
                    }
                }
            }
        }

        Ok(SinkWriteOutcome {
            written_rows: events.len() as u64,
            bytes_written,
            filtered_rows: 0,
            dirty_rows: Vec::new(),
            extra_error_url: None,
        })
    }
}
