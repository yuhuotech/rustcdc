use crate::codec::decode_kafka_message_with_config;
use crate::config::{
    classify_kafka_error, KafkaErrorClass, DEFAULT_SPLIT_FETCH_BYTES, DEFAULT_STREAM_FETCH_BYTES,
    MAX_FETCH_BYTES,
};
use crate::connection::KafkaConn;
use crate::connector::KafkaConnector;
use crate::protocol::KafkaProtocolError;
use anyhow::{anyhow, Context, Result};
use async_trait::async_trait;
use chrono::Utc;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::time::Duration;
use tokio::sync::watch;
use tracing::{debug, warn};
use rustcdc_connector_api::{
    BatchCallback, BatchSource, SplitPlan, StreamCallback, StreamMessage, StreamingSource,
};
use rustcdc_protocol::{CellValue, ResourceId, RowRecord};

#[derive(Debug, Clone, Serialize, Deserialize)]
struct KafkaSplitSpec {
    topic: String,
    partition: i32,
    leader_host: String,
    leader_port: u16,
    start_offset: i64,
    end_offset: i64,
}

pub(crate) fn compute_fetch_wait_ms(target_count: usize, idx: usize, fetched_any: bool) -> i32 {
    if fetched_any {
        return 0;
    }
    if target_count <= 1 {
        return 500;
    }
    if idx + 1 < target_count {
        0
    } else {
        (500 / target_count as i32).clamp(20, 500)
    }
}

#[async_trait]
impl BatchSource for KafkaConnector {
    async fn plan_splits(
        &self,
        resource: &ResourceId,
        _split_key: Option<&str>,
        _filter: Option<&str>,
        _concurrency: u32,
    ) -> Result<Vec<SplitPlan>> {
        let topic = self.topic_name(resource);
        let mut conn = self.connect_any_bootstrap().await?;
        let meta = conn.metadata(Some(&[topic.to_string()])).await?;
        let tmeta = meta
            .topics
            .iter()
            .find(|t| t.name == topic)
            .ok_or_else(|| anyhow!("Kafka topic '{}' not found in broker metadata", topic))?;
        if !tmeta.is_healthy() {
            return Err(KafkaProtocolError::new(
                "Metadata",
                tmeta.error_code,
                Some(format!("topic '{}'", topic)),
            )
            .into());
        }

        let mut splits = Vec::new();
        for p in &tmeta.partitions {
            if !p.is_healthy() {
                let code = if p.error_code != 0 { p.error_code } else { 5 };
                return Err(KafkaProtocolError::new(
                    "Metadata",
                    code,
                    Some(format!(
                        "topic '{}' partition {} leader unavailable (leader={}, error_code={})",
                        topic, p.partition_id, p.leader, p.error_code
                    )),
                )
                .into());
            }
            let (lh, lp) = self.resolve_leader_addr(&meta, p.leader);
            let mut lconn = self.connect_broker(&lh, lp).await?;
            let start = lconn.list_offsets(topic, p.partition_id, -2).await?;
            let end = lconn.list_offsets(topic, p.partition_id, -1).await?;
            if end <= start {
                continue;
            }
            let spec = KafkaSplitSpec {
                topic: topic.to_string(),
                partition: p.partition_id,
                leader_host: lh,
                leader_port: lp,
                start_offset: start,
                end_offset: end,
            };
            splits.push(SplitPlan {
                split_id: p.partition_id as u64,
                description: format!("kafka {}[p{}] [{}..{})", topic, p.partition_id, start, end),
                spec: serde_json::to_value(spec)?,
                estimated_rows: Some((end - start) as u64),
            });
        }
        Ok(splits)
    }

    async fn read_split(
        &self,
        _resource: &ResourceId,
        columns: &[String],
        split: &SplitPlan,
        batch_size: usize,
        on_batch: &mut BatchCallback<'_>,
    ) -> Result<u64> {
        let spec: KafkaSplitSpec = serde_json::from_value(split.spec.clone())
            .context("invalid Kafka split spec")?;
        let mut leader_host = spec.leader_host.clone();
        let mut leader_port = spec.leader_port;
        let mut conn: Option<KafkaConn> = None;
        let mut cursor = spec.start_offset;
        let mut total = 0u64;
        let mut buf: Vec<RowRecord> = Vec::with_capacity(batch_size.clamp(1, 10_000));
        let mut fetch_max_bytes: i32 = DEFAULT_SPLIT_FETCH_BYTES;
        let mut empty_fetches_at_max: u32 = 0;

        while cursor < spec.end_offset {
            let res = {
                const MAX_FETCH_ATTEMPTS: u32 = 5;
                let mut attempt = 0u32;
                loop {
                    attempt += 1;
                    if conn.is_none() {
                        match self.connect_broker(&leader_host, leader_port).await {
                            Ok(c) => conn = Some(c),
                            Err(e)
                                if attempt < MAX_FETCH_ATTEMPTS
                                    && classify_kafka_error(&e)
                                        == KafkaErrorClass::RetryableLeaderOrNetwork =>
                            {
                                warn!(
                                    "Kafka read_split leader connect {}:{} failed for {}[p{}] (attempt {}/{}): {}; refreshing metadata",
                                    leader_host,
                                    leader_port,
                                    spec.topic,
                                    spec.partition,
                                    attempt,
                                    MAX_FETCH_ATTEMPTS,
                                    e
                                );
                                tokio::time::sleep(Duration::from_millis(150 * attempt as u64))
                                    .await;
                                if let Ok(meta) = self.get_topic_metadata(&spec.topic, true).await {
                                    if let Some(p) = meta
                                        .topics
                                        .iter()
                                        .find(|t| t.name == spec.topic)
                                        .and_then(|tm| {
                                            tm.partitions.iter().find(|p| {
                                                p.partition_id == spec.partition && p.is_healthy()
                                            })
                                        })
                                    {
                                        let (lh, lp) = self.resolve_leader_addr(&meta, p.leader);
                                        leader_host = lh;
                                        leader_port = lp;
                                    }
                                }
                                continue;
                            }
                            Err(e) => return Err(e),
                        }
                    }
                    match conn
                        .as_mut()
                        .unwrap()
                        .fetch(&spec.topic, spec.partition, cursor, 1000, fetch_max_bytes)
                        .await
                    {
                        Ok(r) => break r,
                        Err(e)
                            if attempt < MAX_FETCH_ATTEMPTS
                                && classify_kafka_error(&e)
                                    == KafkaErrorClass::RetryableLeaderOrNetwork =>
                        {
                            warn!(
                                "Kafka read_split fetch failed for {}[p{}]@{} (attempt {}/{}): {}; refreshing metadata & reconnecting",
                                spec.topic,
                                spec.partition,
                                cursor,
                                attempt,
                                MAX_FETCH_ATTEMPTS,
                                e
                            );
                            conn = None;
                            tokio::time::sleep(Duration::from_millis(150 * attempt as u64)).await;
                            if let Ok(meta) = self.get_topic_metadata(&spec.topic, true).await {
                                if let Some(p) = meta
                                    .topics
                                    .iter()
                                    .find(|t| t.name == spec.topic)
                                    .and_then(|tm| {
                                        tm.partitions.iter().find(|p| {
                                            p.partition_id == spec.partition && p.is_healthy()
                                        })
                                    })
                                {
                                    let (lh, lp) = self.resolve_leader_addr(&meta, p.leader);
                                    leader_host = lh;
                                    leader_port = lp;
                                }
                            }
                            continue;
                        }
                        Err(e) => return Err(e),
                    }
                }
            };
            let readable_end = if res.last_stable_offset >= 0 {
                res.last_stable_offset.min(spec.end_offset)
            } else {
                res.high_watermark.min(spec.end_offset)
            };

            if res.records.is_empty() {
                if let Some(next_off) = res.next_offset {
                    if next_off > cursor {
                        cursor = next_off;
                        fetch_max_bytes = DEFAULT_SPLIT_FETCH_BYTES;
                        empty_fetches_at_max = 0;
                        continue;
                    }
                }
                if res.first_batch_truncated {
                    if fetch_max_bytes < MAX_FETCH_BYTES {
                        fetch_max_bytes = (fetch_max_bytes * 2).min(MAX_FETCH_BYTES);
                        continue;
                    }
                    return Err(anyhow!(
                        "FATAL_POLICY_ERROR: Kafka record batch at {}[p{}]@{} exceeds max fetch size ({} bytes)",
                        spec.topic,
                        spec.partition,
                        cursor,
                        MAX_FETCH_BYTES
                    ));
                }
                if res.next_offset.is_none() && readable_end > cursor {
                    if fetch_max_bytes < MAX_FETCH_BYTES {
                        fetch_max_bytes = (fetch_max_bytes * 2).min(MAX_FETCH_BYTES);
                        continue;
                    }
                    // Allow bounded retries at MAX_FETCH_BYTES before concluding compacted/aborted tail
                    if empty_fetches_at_max < 2 {
                        empty_fetches_at_max += 1;
                        continue;
                    }
                    debug!(
                        "Kafka read_split reached compacted/empty tail on {}[p{}] at offset {} (readable_end={})",
                        spec.topic, spec.partition, cursor, readable_end
                    );
                }
                break;
            }
            fetch_max_bytes = DEFAULT_SPLIT_FETCH_BYTES;
            empty_fetches_at_max = 0;
            let mut max_off = res.next_offset.unwrap_or(cursor);
            for rec in res.records {
                if rec.offset < cursor {
                    continue;
                }
                if rec.offset >= spec.end_offset {
                    break;
                }
                max_off = max_off.max(rec.offset + 1);
                if let Some(ref payload) = rec.value {
                    let evs = decode_kafka_message_with_config(
                        &self.decode_config,
                        "_default",
                        &spec.topic,
                        payload,
                        rec.timestamp_ms,
                    )
                    .with_context(|| {
                        format!(
                            "Kafka offline message decode failed at {}[p{}]@{}",
                            spec.topic, spec.partition, rec.offset
                        )
                    })?;
                    for ev in evs {
                        if ev.op == rustcdc_protocol::DmlOp::Delete {
                            // Offline BatchSource emits untagged RowRecords; skip CDC delete tombstones
                            // so deleted records are never inserted as live rows.
                            continue;
                        }
                        let row = if columns.is_empty() {
                            ev.row
                        } else {
                            let vals = columns
                                .iter()
                                .map(|c| ev.row.get(c).cloned().unwrap_or(CellValue::Null))
                                .collect();
                            RowRecord {
                                columns: columns.to_vec(),
                                values: vals,
                            }
                        };
                        buf.push(row);
                        total += 1;
                        if buf.len() >= batch_size.max(1) {
                            let b = std::mem::take(&mut buf);
                            on_batch(b).await?;
                        }
                    }
                }
            }
            if max_off <= cursor {
                break;
            }
            cursor = max_off;
        }
        if !buf.is_empty() {
            on_batch(buf).await?;
        }
        Ok(total)
    }
}

#[async_trait]
impl StreamingSource for KafkaConnector {
    async fn run_stream(
        &self,
        resources: &[ResourceId],
        initial_offset: Option<serde_json::Value>,
        on_message: &mut StreamCallback<'_>,
        mut stop_rx: watch::Receiver<bool>,
    ) -> Result<()> {
        // Offsets map: topic -> partition_str -> next_offset (strict validation; never silently reset corrupted offset)
        let mut offsets: BTreeMap<String, BTreeMap<String, i64>> = match initial_offset {
            None | Some(serde_json::Value::Null) => BTreeMap::new(),
            Some(v) => serde_json::from_value(v).map_err(|e| {
                anyhow!(
                    "FATAL_POLICY_ERROR: invalid Kafka initial_offset JSON (refusing silent reset): {}",
                    e
                )
            })?,
        };

        let auto_offset_reset = self.auto_offset_reset.clone();
        let strict_no_reset = auto_offset_reset == "none" || auto_offset_reset == "error";
        let reset_ts: i64 = if auto_offset_reset == "latest" { -1 } else { -2 };
        let max_consecutive_errors: u32 = self
            .ds
            .extra_config
            .get("max_consecutive_errors")
            .and_then(|v| v.as_u64())
            .unwrap_or(10)
            .clamp(1, 1000) as u32;

        let topic_names: Vec<String> = resources
            .iter()
            .map(|r| self.topic_name(r).to_string())
            .collect();
        let mut meta_conn = self.connect_any_bootstrap().await?;
        let meta = meta_conn.metadata(Some(&topic_names)).await?;

        #[derive(Clone)]
        struct StreamTarget {
            res: ResourceId,
            topic: String,
            partition_id: i32,
            leader: Option<(String, u16)>,
            discovered_after_start: bool,
        }

        // Build per-(topic, partition) leader endpoint list sorted by partition_id.
        // Keep leaderless/electing partitions in `targets` (leader = None) so we refresh quickly
        // instead of dropping them for 60s.
        let mut targets: Vec<StreamTarget> = Vec::new();
        let mut initial_has_unhealthy = false;
        for res in resources {
            let topic = self.topic_name(res);
            let Some(tmeta) = meta.topics.iter().find(|t| t.name == topic) else {
                return Err(KafkaProtocolError::new(
                    "Metadata",
                    3,
                    Some(format!("topic '{}' missing from broker metadata", topic)),
                )
                .into());
            };
            if !tmeta.is_healthy() {
                let err: anyhow::Error = KafkaProtocolError::new(
                    "Metadata",
                    tmeta.error_code,
                    Some(format!("topic '{}'", topic)),
                )
                .into();
                if classify_kafka_error(&err) == KafkaErrorClass::Fatal {
                    return Err(anyhow!("FATAL_POLICY_ERROR: {}", err));
                }
                return Err(err);
            }
            if tmeta.partitions.is_empty() {
                return Err(KafkaProtocolError::new(
                    "Metadata",
                    3,
                    Some(format!("topic '{}' has 0 partitions", topic)),
                )
                .into());
            }
            {
                let mut parts = tmeta.partitions.clone();
                parts.sort_by_key(|p| p.partition_id);
                for p in &parts {
                    if !p.is_healthy() {
                        warn!(
                            "Kafka partition {}[p{}] has no leader at startup (leader={}, err={}); keeping target for fast metadata refresh",
                            topic, p.partition_id, p.leader, p.error_code
                        );
                        initial_has_unhealthy = true;
                        targets.push(StreamTarget {
                            res: res.clone(),
                            topic: topic.to_string(),
                            partition_id: p.partition_id,
                            leader: None,
                            discovered_after_start: false,
                        });
                        continue;
                    }
                    let (lh, lp) = self.resolve_leader_addr(&meta, p.leader);
                    let entry = offsets.entry(topic.to_string()).or_default();
                    let pkey = p.partition_id.to_string();
                    if let std::collections::btree_map::Entry::Vacant(e) = entry.entry(pkey) {
                        if strict_no_reset {
                            return Err(anyhow!(
                                "FATAL_POLICY_ERROR: Kafka partition {}[p{}] has no initial offset and auto_offset_reset={}",
                                topic,
                                p.partition_id,
                                auto_offset_reset
                            ));
                        }
                        match self.connect_broker(&lh, lp).await {
                            Ok(mut lconn) => {
                                match lconn.list_offsets(topic, p.partition_id, reset_ts).await {
                                    Ok(start_off) => {
                                        e.insert(start_off);
                                    }
                                    Err(err) if classify_kafka_error(&err) == KafkaErrorClass::Fatal => {
                                        return Err(err);
                                    }
                                    Err(err) => {
                                        warn!(
                                            "Kafka startup list_offsets failed for {}[p{}] (will retry on refresh): {}",
                                            topic, p.partition_id, err
                                        );
                                        initial_has_unhealthy = true;
                                        targets.push(StreamTarget {
                                            res: res.clone(),
                                            topic: topic.to_string(),
                                            partition_id: p.partition_id,
                                            leader: None,
                                            discovered_after_start: false,
                                        });
                                        continue;
                                    }
                                }
                            }
                            Err(err) if classify_kafka_error(&err) == KafkaErrorClass::Fatal => {
                                return Err(err);
                            }
                            Err(err) => {
                                warn!(
                                    "Kafka startup leader connect failed for {}[p{}] (will retry on refresh): {}",
                                    topic, p.partition_id, err
                                );
                                initial_has_unhealthy = true;
                                targets.push(StreamTarget {
                                    res: res.clone(),
                                    topic: topic.to_string(),
                                    partition_id: p.partition_id,
                                    leader: None,
                                    discovered_after_start: false,
                                });
                                continue;
                            }
                        }
                    }
                    targets.push(StreamTarget {
                        res: res.clone(),
                        topic: topic.to_string(),
                        partition_id: p.partition_id,
                        leader: Some((lh, lp)),
                        discovered_after_start: false,
                    });
                }
            }
        }
        if targets.is_empty() {
            return Err(anyhow!(
                "No readable Kafka partitions found for topics: {:?}",
                topic_names
            ));
        }

        let mut broker_conns: BTreeMap<(String, u16), KafkaConn> = BTreeMap::new();
        let mut part_max_bytes: BTreeMap<(String, i32), i32> = BTreeMap::new();
        let meta_refresh_interval = Duration::from_secs(60);
        let mut last_meta_refresh = if initial_has_unhealthy {
            tokio::time::Instant::now()
                .checked_sub(meta_refresh_interval)
                .unwrap_or_else(tokio::time::Instant::now)
        } else {
            tokio::time::Instant::now()
        };
        let mut consecutive_errors: u32 = 0;

        while !*stop_rx.borrow() {
            let mut fetched_any = false;
            let mut round_successes: usize = 0;
            let mut last_round_err: Option<String> = None;
            let mut need_meta_refresh = last_meta_refresh.elapsed() >= meta_refresh_interval;
            let mut has_leaderless_target = false;
            let target_count = targets.len();
            for (target_idx, target) in targets.iter().enumerate() {
                if *stop_rx.borrow() {
                    break;
                }
                let res = &target.res;
                let topic = &target.topic;
                let part_id = &target.partition_id;
                let Some((lh, lp)) = target.leader.as_ref() else {
                    has_leaderless_target = true;
                    need_meta_refresh = true;
                    last_round_err = Some(format!(
                        "Kafka partition {}[p{}] has no elected leader",
                        topic, part_id
                    ));
                    continue;
                };
                let key = (lh.clone(), *lp);
                if !broker_conns.contains_key(&key) {
                    match self.connect_broker(lh, *lp).await {
                        Ok(c) => {
                            broker_conns.insert(key.clone(), c);
                        }
                        Err(e) => {
                            if classify_kafka_error(&e) == KafkaErrorClass::Fatal {
                                return Err(anyhow!("FATAL_POLICY_ERROR: {}", e));
                            }
                            warn!(
                                "Kafka leader connect failed {}:{} for {}[p{}] (will refresh metadata): {}",
                                lh, lp, topic, part_id, e
                            );
                            last_round_err = Some(e.to_string());
                            need_meta_refresh = true;
                            continue;
                        }
                    }
                }
                let conn = broker_conns.get_mut(&key).unwrap();
                let next_off = match offsets.get(topic).and_then(|m| m.get(&part_id.to_string())).copied() {
                    Some(off) => off,
                    None => {
                        if strict_no_reset && !target.discovered_after_start {
                            return Err(anyhow!(
                                "FATAL_POLICY_ERROR: Kafka partition {}[p{}] has no initial offset and auto_offset_reset={}",
                                topic,
                                part_id,
                                auto_offset_reset
                            ));
                        }
                        let init_ts = if target.discovered_after_start { -2 } else { reset_ts };
                        match conn.list_offsets(topic, *part_id, init_ts).await {
                            Ok(start_off) => {
                                offsets
                                    .entry(topic.clone())
                                    .or_default()
                                    .insert(part_id.to_string(), start_off);
                                start_off
                            }
                            Err(e) if classify_kafka_error(&e) == KafkaErrorClass::Fatal => {
                                return Err(anyhow!("FATAL_POLICY_ERROR: {}", e));
                            }
                            Err(e) => {
                                warn!(
                                    "Kafka list_offsets init failed for {}[p{}]: {}",
                                    topic, part_id, e
                                );
                                broker_conns.remove(&key);
                                last_round_err = Some(e.to_string());
                                need_meta_refresh = true;
                                continue;
                            }
                        }
                    }
                };
                let fetch_limit = part_max_bytes
                    .get(&(topic.clone(), *part_id))
                    .copied()
                    .unwrap_or(DEFAULT_STREAM_FETCH_BYTES);
                let wait_ms = compute_fetch_wait_ms(target_count, target_idx, fetched_any);
                match conn.fetch(topic, *part_id, next_off, wait_ms, fetch_limit).await {
                    Ok(batch) => {
                        round_successes += 1;
                        consecutive_errors = 0;
                        let readable_end = if batch.last_stable_offset >= 0 {
                            batch.last_stable_offset
                        } else {
                            batch.high_watermark
                        };

                        if batch.records.is_empty() && batch.next_offset.is_none() {
                            if batch.first_batch_truncated {
                                if fetch_limit < MAX_FETCH_BYTES {
                                    let grown = (fetch_limit * 2).min(MAX_FETCH_BYTES);
                                    part_max_bytes.insert((topic.clone(), *part_id), grown);
                                    fetched_any = true;
                                    continue;
                                }
                                return Err(anyhow!(
                                    "FATAL_POLICY_ERROR: Kafka record batch at {}[p{}]@{} exceeds max fetch limit ({} bytes)",
                                    topic,
                                    part_id,
                                    next_off,
                                    MAX_FETCH_BYTES
                                ));
                            } else if readable_end > next_off {
                                if fetch_limit < MAX_FETCH_BYTES {
                                    let grown = (fetch_limit * 2).min(MAX_FETCH_BYTES);
                                    part_max_bytes.insert((topic.clone(), *part_id), grown);
                                    fetched_any = true;
                                    continue;
                                }
                                // Already tried MAX_FETCH_BYTES without truncation (e.g. compacted tail);
                                // reset back to default so normal fetches never stay pinned at 32 MiB.
                                part_max_bytes.remove(&(topic.clone(), *part_id));
                            } else {
                                // Caught up at tail: ensure fetch_limit resets to default.
                                part_max_bytes.remove(&(topic.clone(), *part_id));
                            }
                            continue;
                        }

                        part_max_bytes.remove(&(topic.clone(), *part_id));
                        let mut advanced = next_off;
                        for rec in batch.records {
                            if rec.offset < next_off {
                                continue;
                            }
                            fetched_any = true;
                            if let Some(ref payload) = rec.value {
                                match decode_kafka_message_with_config(
                                    &self.decode_config,
                                    &res.namespace,
                                    &res.name,
                                    payload,
                                    rec.timestamp_ms,
                                ) {
                                    Ok(evs) => {
                                        for ev in evs {
                                            on_message(StreamMessage::Change(ev)).await?;
                                        }
                                    }
                                    Err(e) => {
                                        // Report bad record to pipeline dirty policy; if Abort, this
                                        // returns Err BEFORE advancing offset so bad records are never silently skipped.
                                        let preview = String::from_utf8_lossy(
                                            &payload[..payload.len().min(512)],
                                        )
                                        .to_string();
                                        on_message(StreamMessage::Dirty {
                                            resource: res.clone(),
                                            reason: format!(
                                                "Kafka message decode failed at {}[p{}]@{}: {}",
                                                topic, part_id, rec.offset, e
                                            ),
                                            raw_sample: Some(serde_json::json!({
                                                "topic": topic,
                                                "partition": part_id,
                                                "offset": rec.offset,
                                                "payload_preview": preview,
                                            })),
                                        })
                                        .await?;
                                    }
                                }
                            }
                            advanced = advanced.max(rec.offset + 1);
                        }
                        if let Some(batch_next) = batch.next_offset {
                            if batch_next > advanced {
                                advanced = batch_next;
                                fetched_any = true;
                            }
                        }
                        if advanced > next_off {
                            offsets
                                .entry(topic.clone())
                                .or_default()
                                .insert(part_id.to_string(), advanced);
                            on_message(StreamMessage::Offset(serde_json::to_value(&offsets)?))
                                .await?;
                        }
                    }
                    Err(e) => match classify_kafka_error(&e) {
                        KafkaErrorClass::Fatal => {
                            return Err(if e.to_string().contains("FATAL_POLICY_ERROR") {
                                e
                            } else {
                                anyhow!("FATAL_POLICY_ERROR: {}", e)
                            });
                        }
                        KafkaErrorClass::OffsetOutOfRange => {
                            if auto_offset_reset == "none" || auto_offset_reset == "error" {
                                return Err(anyhow!(
                                    "FATAL_POLICY_ERROR: Kafka OFFSET_OUT_OF_RANGE on {}[p{}]@{} with auto_offset_reset={}",
                                    topic,
                                    part_id,
                                    next_off,
                                    auto_offset_reset
                                ));
                            }
                            warn!(
                                "Kafka OFFSET_OUT_OF_RANGE on {}[p{}]@{}; resetting according to auto_offset_reset={}",
                                topic, part_id, next_off, auto_offset_reset
                            );
                            match conn.list_offsets(topic, *part_id, reset_ts).await {
                                Ok(new_off) => {
                                    offsets
                                        .entry(topic.clone())
                                        .or_default()
                                        .insert(part_id.to_string(), new_off);
                                    on_message(StreamMessage::Offset(serde_json::to_value(
                                        &offsets,
                                    )?))
                                    .await?;
                                    round_successes += 1;
                                    consecutive_errors = 0;
                                    fetched_any = true;
                                }
                                Err(reset_err) => {
                                    warn!(
                                        "Kafka list_offsets reset failed on {}[p{}]: {}",
                                        topic, part_id, reset_err
                                    );
                                    broker_conns.remove(&key);
                                    last_round_err = Some(reset_err.to_string());
                                    need_meta_refresh = true;
                                }
                            }
                        }
                        KafkaErrorClass::RetryableLeaderOrNetwork => {
                            warn!(
                                "Kafka fetch error on {}[p{}] (reconnecting & refreshing metadata): {}",
                                topic, part_id, e
                            );
                            broker_conns.remove(&key);
                            last_round_err = Some(e.to_string());
                            need_meta_refresh = true;
                        }
                    },
                }
            }

            if round_successes == 0 && last_round_err.is_some() {
                consecutive_errors += 1;
                if consecutive_errors >= max_consecutive_errors {
                    return Err(anyhow!(
                        "Kafka stream circuit breaker tripped after {} consecutive failed poll rounds; last error: {}",
                        consecutive_errors,
                        last_round_err.unwrap_or_default()
                    ));
                }
            }

            if need_meta_refresh {
                let prev_discovered: std::collections::HashMap<(String, i32), bool> = targets
                    .iter()
                    .map(|t| ((t.topic.clone(), t.partition_id), t.discovered_after_start))
                    .collect();
                let mut still_unhealthy = false;
                match self.connect_any_bootstrap().await {
                    Ok(mut mc) => match mc.metadata(Some(&topic_names)).await {
                        Ok(new_meta) => {
                            let mut refreshed = Vec::new();
                            let mut had_new_part_init_failure = false;
                            for res in resources {
                                let topic = self.topic_name(res);
                                match new_meta.topics.iter().find(|t| t.name == topic) {
                                    Some(tmeta) if !tmeta.is_healthy() => {
                                        let err: anyhow::Error = KafkaProtocolError::new(
                                            "Metadata",
                                            tmeta.error_code,
                                            Some(format!("topic '{}'", topic)),
                                        )
                                        .into();
                                        if classify_kafka_error(&err) == KafkaErrorClass::Fatal {
                                            return Err(anyhow!("FATAL_POLICY_ERROR: {}", err));
                                        }
                                        warn!(
                                            "Kafka topic '{}' returned metadata error_code={}; preserving existing targets with leader=None",
                                            topic, tmeta.error_code
                                        );
                                        still_unhealthy = true;
                                        for prev in targets.iter().filter(|t| t.topic == topic) {
                                            refreshed.push(StreamTarget {
                                                res: prev.res.clone(),
                                                topic: prev.topic.clone(),
                                                partition_id: prev.partition_id,
                                                leader: None,
                                                discovered_after_start: prev.discovered_after_start,
                                            });
                                        }
                                    }
                                    Some(tmeta) if !tmeta.partitions.is_empty() => {
                                    let mut parts = tmeta.partitions.clone();
                                    parts.sort_by_key(|p| p.partition_id);
                                    for p in &parts {
                                        let is_new = prev_discovered
                                            .get(&(topic.to_string(), p.partition_id))
                                            .copied()
                                            .unwrap_or(true);
                                        if !p.is_healthy() {
                                            warn!(
                                                "Kafka partition {}[p{}] still leaderless (leader={}, err={}); retaining in targets for fast retry",
                                                topic, p.partition_id, p.leader, p.error_code
                                            );
                                            still_unhealthy = true;
                                            refreshed.push(StreamTarget {
                                                res: res.clone(),
                                                topic: topic.to_string(),
                                                partition_id: p.partition_id,
                                                leader: None,
                                                discovered_after_start: is_new,
                                            });
                                            continue;
                                        }
                                        let (lh, lp) =
                                            self.resolve_leader_addr(&new_meta, p.leader);
                                        let entry =
                                            offsets.entry(topic.to_string()).or_default();
                                        let pkey = p.partition_id.to_string();
                                        if let std::collections::btree_map::Entry::Vacant(e) =
                                            entry.entry(pkey)
                                        {
                                            if strict_no_reset && !is_new {
                                                return Err(anyhow!(
                                                    "FATAL_POLICY_ERROR: Kafka partition {}[p{}] has no initial offset and auto_offset_reset={}",
                                                    topic,
                                                    p.partition_id,
                                                    auto_offset_reset
                                                ));
                                            }
                                            // Runtime newly discovered partitions MUST initialize from earliest (-2);
                                            // startup partitions that were leaderless use `reset_ts`.
                                            let init_ts = if is_new { -2 } else { reset_ts };
                                            match self.connect_broker(&lh, lp).await {
                                                Ok(mut lconn) => match lconn
                                                    .list_offsets(topic, p.partition_id, init_ts)
                                                    .await
                                                {
                                                    Ok(start_off) => {
                                                        e.insert(start_off);
                                                    }
                                                    Err(err)
                                                        if classify_kafka_error(&err)
                                                            == KafkaErrorClass::Fatal =>
                                                    {
                                                        return Err(if err
                                                            .to_string()
                                                            .contains("FATAL_POLICY_ERROR")
                                                        {
                                                            err
                                                        } else {
                                                            anyhow!("FATAL_POLICY_ERROR: {}", err)
                                                        });
                                                    }
                                                    Err(err) => {
                                                        warn!(
                                                            "Kafka partition {}[p{}] list_offsets failed (will retry): {}",
                                                            topic, p.partition_id, err
                                                        );
                                                        had_new_part_init_failure = true;
                                                        refreshed.push(StreamTarget {
                                                            res: res.clone(),
                                                            topic: topic.to_string(),
                                                            partition_id: p.partition_id,
                                                            leader: None,
                                                            discovered_after_start: is_new,
                                                        });
                                                        continue;
                                                    }
                                                },
                                                Err(err)
                                                    if classify_kafka_error(&err)
                                                        == KafkaErrorClass::Fatal =>
                                                {
                                                    return Err(if err
                                                        .to_string()
                                                        .contains("FATAL_POLICY_ERROR")
                                                    {
                                                        err
                                                    } else {
                                                        anyhow!("FATAL_POLICY_ERROR: {}", err)
                                                    });
                                                }
                                                Err(err) => {
                                                    warn!(
                                                        "Kafka partition {}[p{}] leader connect failed (will retry): {}",
                                                        topic, p.partition_id, err
                                                    );
                                                    had_new_part_init_failure = true;
                                                    refreshed.push(StreamTarget {
                                                        res: res.clone(),
                                                        topic: topic.to_string(),
                                                        partition_id: p.partition_id,
                                                        leader: None,
                                                        discovered_after_start: is_new,
                                                    });
                                                    continue;
                                                }
                                            }
                                        }
                                        refreshed.push(StreamTarget {
                                            res: res.clone(),
                                            topic: topic.to_string(),
                                            partition_id: p.partition_id,
                                            leader: Some((lh, lp)),
                                            discovered_after_start: false,
                                        });
                                    }
                                    }
                                    _ => {
                                        warn!(
                                            "Kafka metadata refresh omitted subscribed topic '{}' or returned 0 partitions; marking unhealthy and preserving existing targets with leader=None",
                                            topic
                                        );
                                        still_unhealthy = true;
                                        for prev in targets.iter().filter(|t| t.topic == topic) {
                                            refreshed.push(StreamTarget {
                                                res: prev.res.clone(),
                                                topic: prev.topic.clone(),
                                                partition_id: prev.partition_id,
                                                leader: None,
                                                discovered_after_start: prev.discovered_after_start,
                                            });
                                        }
                                    }
                                }
                            }
                            if !refreshed.is_empty() {
                                targets = refreshed;
                            }
                            last_meta_refresh = if still_unhealthy || had_new_part_init_failure {
                                tokio::time::Instant::now()
                                    .checked_sub(meta_refresh_interval - Duration::from_secs(1))
                                    .unwrap_or_else(tokio::time::Instant::now)
                            } else {
                                tokio::time::Instant::now()
                            };
                        }
                        Err(me) if classify_kafka_error(&me) == KafkaErrorClass::Fatal => {
                            return Err(anyhow!("FATAL_POLICY_ERROR: {}", me));
                        }
                        Err(_) => {
                            still_unhealthy = true;
                            last_meta_refresh = tokio::time::Instant::now()
                                .checked_sub(meta_refresh_interval.saturating_sub(Duration::from_secs(2)))
                                .unwrap_or_else(tokio::time::Instant::now);
                        }
                    },
                    Err(ce) if classify_kafka_error(&ce) == KafkaErrorClass::Fatal => {
                        return Err(anyhow!("FATAL_POLICY_ERROR: {}", ce));
                    }
                    Err(_) => {
                        still_unhealthy = true;
                        last_meta_refresh = tokio::time::Instant::now()
                            .checked_sub(meta_refresh_interval.saturating_sub(Duration::from_secs(2)))
                            .unwrap_or_else(tokio::time::Instant::now);
                    }
                }
                if has_leaderless_target || still_unhealthy {
                    tokio::select! {
                        _ = tokio::time::sleep(Duration::from_millis(250)) => {}
                        changed = stop_rx.changed() => {
                            if changed.is_err() || *stop_rx.borrow() {
                                break;
                            }
                        }
                    }
                }
            }

            if round_successes > 0 {
                on_message(StreamMessage::Heartbeat {
                    ts_ms: Utc::now().timestamp_millis(),
                })
                .await?;
            }
            if !fetched_any {
                tokio::select! {
                    _ = tokio::time::sleep(Duration::from_millis(250)) => {}
                    changed = stop_rx.changed() => {
                        if changed.is_err() || *stop_rx.borrow() {
                            break;
                        }
                    }
                }
            }
        }
        Ok(())
    }
}
