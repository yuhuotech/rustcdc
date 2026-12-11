use anyhow::{anyhow, Context, Result};
use async_trait::async_trait;
use chrono::Utc;
use mongodb::bson::{doc, Document};
use mongodb::change_stream::event::OperationType;
use mongodb::error::ErrorKind;
use mongodb::options::FullDocumentType;
use std::collections::BTreeMap;
use std::time::Duration;
use tokio::sync::watch;
use tracing::warn;
use rustcdc_connector_api::{StreamCallback, StreamMessage, StreamingSource};
use rustcdc_protocol::{ChangeEvent, DmlOp, ResourceId};

use crate::bson_conv::doc_to_row;
use crate::client::MongoDbConnector;

pub fn is_mongo_fatal_resume_error_code(code: i32) -> bool {
    // 286=ChangeStreamHistoryLost, 260=InvalidResumeToken, 136=CappedPositionLost
    matches!(code, 286 | 260 | 136)
}

fn classify_mongo_stream_error(err: mongodb::error::Error) -> anyhow::Error {
    if let ErrorKind::Command(ref ce) = *err.kind {
        if is_mongo_fatal_resume_error_code(ce.code) {
            return anyhow!(
                "FATAL_POLICY_ERROR: MongoDB Change Stream unrecoverable resume token/oplog error (code={}): {}",
                ce.code,
                err
            );
        }
    }
    err.into()
}

pub(crate) fn build_db_watch_pipeline(db_name: &str, colls: &[String]) -> Vec<Document> {
    vec![doc! {
        "$match": {
            "$or": [
                { "ns.coll": { "$in": colls } },
                { "operationType": "invalidate" },
                { "operationType": "dropDatabase", "ns.db": { "$in": [db_name] } },
            ]
        }
    }]
}

pub(crate) fn build_deployment_watch_pipeline(
    pairs: &[(String, String)],
    dbs: &[String],
) -> Vec<Document> {
    let mut or_filters: Vec<Document> = pairs
        .iter()
        .map(|(db, coll)| doc! { "ns.db": db, "ns.coll": coll })
        .collect();
    or_filters.push(doc! { "operationType": "invalidate" });
    or_filters.push(doc! { "operationType": "dropDatabase", "ns.db": { "$in": dbs } });
    vec![doc! { "$match": { "$or": or_filters } }]
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MissingUpdateLookupPolicy {
    /// Skip missing-`full_document` Update/Replace events with a warning (normal when a document
    /// is rapidly updated and deleted before Change Stream `UpdateLookup` executes).
    Skip,
    /// Emit `StreamMessage::Dirty` so the pipeline's dirty-record policy decides.
    Dirty,
}

pub fn parse_missing_update_lookup_policy(
    extra_config: &BTreeMap<String, serde_json::Value>,
) -> MissingUpdateLookupPolicy {
    match extra_config
        .get("missing_update_lookup_policy")
        .and_then(|v| v.as_str())
        .map(|s| s.trim().to_ascii_lowercase())
        .as_deref()
    {
        Some("dirty" | "abort" | "error") => MissingUpdateLookupPolicy::Dirty,
        _ => MissingUpdateLookupPolicy::Skip,
    }
}

/// Extracts source event timestamp in epoch milliseconds from MongoDB Change Stream
/// `wall_time` (MongoDB 6.0+), falling back to `cluster_time` seconds, then `fallback_now_ms`.
pub fn extract_change_stream_event_ts_ms(
    wall_time: Option<mongodb::bson::DateTime>,
    cluster_time: Option<mongodb::bson::Timestamp>,
    fallback_now_ms: i64,
) -> i64 {
    wall_time
        .map(|dt| dt.timestamp_millis())
        .or_else(|| cluster_time.map(|ts| (ts.time as i64) * 1000))
        .unwrap_or(fallback_now_ms)
}

/// Translates one MongoDB Change Stream event into a `StreamMessage` (or `Err` on destructive DDL/Invalidate)
/// with distinct `event_ts_ms` and `read_ts_ms` so replication lag is tracked accurately.
/// Guarantees `Update`/`Replace`/`Insert` with `full_document = None` NEVER falls back to `_id`-only `document_key`
/// that would overwrite target business columns with NULL.
#[allow(clippy::too_many_arguments)]
pub fn map_change_stream_event_with_timestamps(
    op_type: &OperationType,
    matched_res: &ResourceId,
    full_document: Option<Document>,
    document_key: Option<Document>,
    has_update_description: bool,
    event_ts_ms: i64,
    read_ts_ms: i64,
    missing_lookup_policy: MissingUpdateLookupPolicy,
) -> Result<Option<StreamMessage>> {
    match op_type {
        OperationType::Invalidate => Err(anyhow!(
            "FATAL_POLICY_ERROR: MongoDB Change Stream invalidated on {} (collection dropped/renamed/rebuilt)",
            matched_res
        )),
        OperationType::Drop | OperationType::DropDatabase | OperationType::Rename => Err(anyhow!(
            "FATAL_POLICY_ERROR: MongoDB Change Stream received destructive DDL {:?} on {}; aborting stream",
            op_type,
            matched_res
        )),
        OperationType::Insert => match full_document {
            Some(doc) => Ok(Some(StreamMessage::Change(ChangeEvent {
                source_db: matched_res.namespace.clone(),
                source_table: matched_res.name.clone(),
                op: DmlOp::Insert,
                row: doc_to_row(&doc, &[]),
                before_row: None,
                event_ts_ms,
                read_ts_ms,
            }))),
            None => Ok(Some(StreamMessage::Dirty {
                resource: matched_res.clone(),
                reason: "MongoDB Change Stream Insert missing full_document".to_string(),
                raw_sample: document_key.as_ref().and_then(|d| serde_json::to_value(d).ok()),
            })),
        },
        OperationType::Update | OperationType::Replace => match full_document {
            Some(doc) => Ok(Some(StreamMessage::Change(ChangeEvent {
                source_db: matched_res.namespace.clone(),
                source_table: matched_res.name.clone(),
                op: DmlOp::Update,
                row: doc_to_row(&doc, &[]),
                before_row: None,
                event_ts_ms,
                read_ts_ms,
            }))),
            None => match missing_lookup_policy {
                MissingUpdateLookupPolicy::Skip => {
                    warn!(
                        "MongoDB Change Stream {:?} on {} missing full_document (likely rapid update-then-delete; doc_key={:?}, has_update_description={}); skipping to avoid NULL-wipe or abort loop",
                        op_type, matched_res, document_key, has_update_description
                    );
                    Ok(None)
                }
                MissingUpdateLookupPolicy::Dirty => Ok(Some(StreamMessage::Dirty {
                    resource: matched_res.clone(),
                    reason: format!(
                        "MongoDB Change Stream {:?} missing full_document (document deleted before UpdateLookup or lookup unavailable; has_update_description={}); refusing document_key-only overwrite that would wipe target columns",
                        op_type, has_update_description
                    ),
                    raw_sample: document_key.as_ref().and_then(|d| serde_json::to_value(d).ok()),
                })),
            },
        },
        OperationType::Delete => match document_key {
            Some(doc) => Ok(Some(StreamMessage::Change(ChangeEvent {
                source_db: matched_res.namespace.clone(),
                source_table: matched_res.name.clone(),
                op: DmlOp::Delete,
                row: doc_to_row(&doc, &[]),
                before_row: None,
                event_ts_ms,
                read_ts_ms,
            }))),
            None => Ok(Some(StreamMessage::Dirty {
                resource: matched_res.clone(),
                reason: "MongoDB Change Stream Delete missing document_key".to_string(),
                raw_sample: None,
            })),
        },
        _ => Ok(None),
    }
}

/// Translates one MongoDB Change Stream event into a `StreamMessage` (or `Err` on destructive DDL/Invalidate).
pub fn map_change_stream_event_with_policy(
    op_type: &OperationType,
    matched_res: &ResourceId,
    full_document: Option<Document>,
    document_key: Option<Document>,
    has_update_description: bool,
    now_ms: i64,
    missing_lookup_policy: MissingUpdateLookupPolicy,
) -> Result<Option<StreamMessage>> {
    map_change_stream_event_with_timestamps(
        op_type,
        matched_res,
        full_document,
        document_key,
        has_update_description,
        now_ms,
        now_ms,
        missing_lookup_policy,
    )
}

pub fn map_change_stream_event(
    op_type: &OperationType,
    matched_res: &ResourceId,
    full_document: Option<Document>,
    document_key: Option<Document>,
    has_update_description: bool,
    now_ms: i64,
) -> Result<Option<StreamMessage>> {
    map_change_stream_event_with_policy(
        op_type,
        matched_res,
        full_document,
        document_key,
        has_update_description,
        now_ms,
        MissingUpdateLookupPolicy::Dirty,
    )
}

const MONGO_OPTIME_ANCHOR_KIND: &str = "operation_time";

/// Parsed initial starting position for a MongoDB Change Stream.
#[derive(Debug, Clone)]
pub enum MongoStartPosition {
    None,
    ResumeToken(mongodb::change_stream::event::ResumeToken),
    OperationTime(mongodb::bson::Timestamp),
}

/// Extracts `operationTime` (or `$clusterTime.clusterTime`) from a MongoDB `hello`/`ping` command reply.
pub fn extract_mongo_operation_time(reply: &Document) -> Option<mongodb::bson::Timestamp> {
    if let Ok(ts) = reply.get_timestamp("operationTime") {
        return Some(ts);
    }
    if let Ok(ct_doc) = reply.get_document("$clusterTime") {
        if let Ok(ts) = ct_doc.get_timestamp("clusterTime") {
            return Some(ts);
        }
    }
    None
}

/// Encodes a MongoDB `bson::Timestamp` into our structured pre-snapshot anchor JSON.
pub fn encode_mongo_operation_time_anchor(ts: mongodb::bson::Timestamp) -> serde_json::Value {
    serde_json::json!({
        "__rustcdc_anchor_kind": MONGO_OPTIME_ANCHOR_KIND,
        "time": ts.time,
        "increment": ts.increment,
    })
}

/// Parses either a pre-snapshot `operationTime` anchor or a native MongoDB `ResumeToken`.
pub fn parse_mongo_initial_offset(
    initial_offset: Option<serde_json::Value>,
) -> Result<MongoStartPosition> {
    let Some(off_val) = initial_offset else {
        return Ok(MongoStartPosition::None);
    };
    if off_val.is_null() {
        return Ok(MongoStartPosition::None);
    }
    let Some(obj) = off_val.as_object() else {
        return Err(anyhow!(
            "FATAL_POLICY_ERROR: 无效的 MongoDB Change Stream 初始位点（必须为 JSON 对象），拒绝静默从最新位点跳过历史变更"
        ));
    };
    if obj
        .get("__rustcdc_anchor_kind")
        .and_then(|v| v.as_str())
        .is_some_and(|k| k == MONGO_OPTIME_ANCHOR_KIND)
    {
        let time = obj
            .get("time")
            .and_then(|v| v.as_u64())
            .and_then(|v| u32::try_from(v).ok())
            .ok_or_else(|| {
                anyhow!(
                    "FATAL_POLICY_ERROR: 无效的 MongoDB operationTime 锚点 (缺少合法 u32 time)"
                )
            })?;
        let increment = obj
            .get("increment")
            .and_then(|v| v.as_u64())
            .and_then(|v| u32::try_from(v).ok())
            .ok_or_else(|| {
                anyhow!(
                    "FATAL_POLICY_ERROR: 无效的 MongoDB operationTime 锚点 (缺少合法 u32 increment)"
                )
            })?;
        return Ok(MongoStartPosition::OperationTime(
            mongodb::bson::Timestamp { time, increment },
        ));
    }
    if !obj.contains_key("_data") {
        return Err(anyhow!(
            "FATAL_POLICY_ERROR: 无效的 MongoDB Change Stream ResumeToken (缺少 _data 字段)，拒绝静默从最新位点跳过历史变更"
        ));
    }
    let tok = serde_json::from_value::<mongodb::change_stream::event::ResumeToken>(off_val)
        .map_err(|e| {
            anyhow!(
                "FATAL_POLICY_ERROR: 无效的 MongoDB Change Stream ResumeToken，拒绝静默从最新位点跳过历史变更: {}",
                e
            )
        })?;
    Ok(MongoStartPosition::ResumeToken(tok))
}

#[async_trait]
impl StreamingSource for MongoDbConnector {
    async fn capture_initial_anchor(
        &self,
        _resources: &[ResourceId],
    ) -> Result<Option<serde_json::Value>> {
        let client = self.get_client().await?;
        let reply = tokio::time::timeout(
            self.timeout,
            client.database("admin").run_command(doc! { "hello": 1 }),
        )
        .await
        .map_err(|_| anyhow!("MongoDB hello command timed out while capturing pre-snapshot operationTime"))?
        .context("MongoDB hello command failed while capturing pre-snapshot operationTime")?;
        if let Some(op_time) = extract_mongo_operation_time(&reply) {
            return Ok(Some(encode_mongo_operation_time_anchor(op_time)));
        }
        // Fallback: ping reply on replica sets also carries operationTime / $clusterTime
        let ping_reply = tokio::time::timeout(
            self.timeout,
            client.database("admin").run_command(doc! { "ping": 1 }),
        )
        .await
        .map_err(|_| anyhow!("MongoDB ping timed out while capturing pre-snapshot operationTime"))?
        .context("MongoDB ping failed while capturing pre-snapshot operationTime")?;
        if let Some(op_time) = extract_mongo_operation_time(&ping_reply) {
            return Ok(Some(encode_mongo_operation_time_anchor(op_time)));
        }
        Err(anyhow!(
            "FATAL_POLICY_ERROR: MongoDB 节点未返回 operationTime / $clusterTime，请确认已部署为 ReplicaSet 或 Sharded Cluster 以支持零丢数 Change Stream"
        ))
    }

    async fn run_stream(
        &self,
        resources: &[ResourceId],
        initial_offset: Option<serde_json::Value>,
        on_message: &mut StreamCallback<'_>,
        stop_rx: watch::Receiver<bool>,
    ) -> Result<()> {
        if resources.is_empty() {
            return Err(anyhow!("MongoDB streaming requires at least one collection"));
        }
        let client = self.get_client().await?;

        // Build lookup map `(resolved_db, coll_name) -> original ResourceId` so ALL selected
        // collections are watched via database/deployment Change Stream + `$match` pipeline.
        let mut res_lookup: std::collections::HashMap<(String, String), ResourceId> =
            std::collections::HashMap::new();
        let mut distinct_dbs: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
        for res in resources {
            let db_name = self.resolve_db(res);
            distinct_dbs.insert(db_name.clone());
            res_lookup.insert((db_name, res.name.clone()), res.clone());
        }

        let start_pos = parse_mongo_initial_offset(initial_offset)?;

        const WATCH_MAX_AWAIT: Duration = Duration::from_secs(5);
        let watch_rpc_timeout = self.timeout.max(WATCH_MAX_AWAIT + Duration::from_secs(15));
        let missing_lookup_policy = parse_missing_update_lookup_policy(&self.ds.extra_config);
        let mut stream = if resources.len() == 1 {
            let only = &resources[0];
            let db_name = self.resolve_db(only);
            let coll = client
                .database(&db_name)
                .collection::<Document>(&only.name);
            let mut watch = coll
                .watch()
                .full_document(FullDocumentType::UpdateLookup)
                .max_await_time(WATCH_MAX_AWAIT);
            match start_pos {
                MongoStartPosition::ResumeToken(tok) => {
                    watch = watch.resume_after(tok);
                }
                MongoStartPosition::OperationTime(ts) => {
                    watch = watch.start_at_operation_time(ts);
                }
                MongoStartPosition::None => {}
            }
            tokio::time::timeout(watch_rpc_timeout, watch)
                .await
                .map_err(|_| anyhow!("MongoDB collection Change Stream watch() timed out"))?
                .map_err(classify_mongo_stream_error)
                .context("MongoDB collection Change Stream watch() failed (requires ReplicaSet)")?
        } else if distinct_dbs.len() == 1 {
            let db_name = distinct_dbs.into_iter().next().unwrap();
            let colls: Vec<String> = resources.iter().map(|r| r.name.clone()).collect();
            let pipeline = build_db_watch_pipeline(&db_name, &colls);
            let db = client.database(&db_name);
            let mut watch = db
                .watch()
                .pipeline(pipeline)
                .full_document(FullDocumentType::UpdateLookup)
                .max_await_time(WATCH_MAX_AWAIT);
            match start_pos {
                MongoStartPosition::ResumeToken(tok) => {
                    watch = watch.resume_after(tok);
                }
                MongoStartPosition::OperationTime(ts) => {
                    watch = watch.start_at_operation_time(ts);
                }
                MongoStartPosition::None => {}
            }
            tokio::time::timeout(watch_rpc_timeout, watch)
                .await
                .map_err(|_| anyhow!("MongoDB database Change Stream watch() timed out"))?
                .map_err(classify_mongo_stream_error)
                .context("MongoDB database Change Stream watch() failed (requires ReplicaSet)")?
        } else {
            let pairs: Vec<(String, String)> = res_lookup.keys().cloned().collect();
            let dbs: Vec<String> = distinct_dbs.into_iter().collect();
            let pipeline = build_deployment_watch_pipeline(&pairs, &dbs);
            let mut watch = client
                .watch()
                .pipeline(pipeline)
                .full_document(FullDocumentType::UpdateLookup)
                .max_await_time(WATCH_MAX_AWAIT);
            match start_pos {
                MongoStartPosition::ResumeToken(tok) => {
                    watch = watch.resume_after(tok);
                }
                MongoStartPosition::OperationTime(ts) => {
                    watch = watch.start_at_operation_time(ts);
                }
                MongoStartPosition::None => {}
            }
            tokio::time::timeout(watch_rpc_timeout, watch)
                .await
                .map_err(|_| anyhow!("MongoDB deployment Change Stream watch() timed out"))?
                .map_err(classify_mongo_stream_error)
                .context("MongoDB deployment Change Stream watch() failed (requires ReplicaSet)")?
        };

        let hb_period = Duration::from_secs(15);
        let offset_emit_period = Duration::from_secs(1);
        const OFFSET_EMIT_BATCH: usize = 500;
        let mut last_hb = tokio::time::Instant::now();
        let mut last_offset_emit = tokio::time::Instant::now();
        let mut events_since_offset: usize = 0;
        let mut last_persisted_tok: Option<serde_json::Value> = None;
        let mut last_delivered_tok: Option<serde_json::Value> = None;

        // Sequential `next_if_any()` loop bounded by `max_await_time(5s)`:
        // `stream.resume_token()` and `stream.is_alive()` are ONLY called while `stream` is
        // strictly Idle between `next_if_any()` calls (never racing `stream.next()` in `select!`,
        // which would trigger mongodb 3.x `poll_panic!`).
        while !*stop_rx.borrow() {
            if !stream.is_alive() {
                return Err(anyhow!(
                    "MongoDB Change Stream ended unexpectedly before stop signal"
                ));
            }
            let ev_opt = tokio::time::timeout(watch_rpc_timeout, stream.next_if_any())
                .await
                .map_err(|_| anyhow!("MongoDB Change Stream next_if_any() timed out"))?
                .map_err(classify_mongo_stream_error)?;
            if *stop_rx.borrow() {
                // Only flush the token of the last *delivered* event — `stream.resume_token()`
                // may already have advanced to an undelivered `ev_opt` returned above.
                if events_since_offset > 0 {
                    if let Some(v) = last_delivered_tok.take() {
                        if last_persisted_tok.as_ref() != Some(&v) {
                            last_persisted_tok = Some(v.clone());
                            let _ = on_message(StreamMessage::Offset(v)).await;
                        }
                    }
                    events_since_offset = 0;
                }
                break;
            }
            if let Some(ev) = ev_opt {
                if matches!(
                    ev.operation_type,
                    OperationType::Invalidate
                        | OperationType::Drop
                        | OperationType::DropDatabase
                        | OperationType::Rename
                ) {
                    return Err(anyhow!(
                        "FATAL_POLICY_ERROR: MongoDB Change Stream received terminal/DDL event {:?} on {:?}",
                        ev.operation_type,
                        ev.ns
                    ));
                }
                let matched_res = ev.ns.as_ref().and_then(|ns| {
                    ns.coll
                        .as_ref()
                        .and_then(|c| res_lookup.get(&(ns.db.clone(), c.clone())))
                });
                if let Some(matched_res) = matched_res {
                    let now_ms = Utc::now().timestamp_millis();
                    let event_ts_ms =
                        extract_change_stream_event_ts_ms(ev.wall_time, ev.cluster_time, now_ms);
                    if let Some(msg) = map_change_stream_event_with_timestamps(
                        &ev.operation_type,
                        matched_res,
                        ev.full_document,
                        ev.document_key,
                        ev.update_description.is_some(),
                        event_ts_ms,
                        now_ms,
                        missing_lookup_policy,
                    )? {
                        on_message(msg).await?;
                    }
                } else {
                    warn!(
                        "MongoDB Change Stream event for unsubscribed namespace {:?}; skipping",
                        ev.ns
                    );
                }
                events_since_offset += 1;
                if let Some(tok) = stream.resume_token() {
                    if let Ok(v) = serde_json::to_value(&tok) {
                        last_delivered_tok = Some(v);
                    }
                }
                if events_since_offset >= OFFSET_EMIT_BATCH
                    || last_offset_emit.elapsed() >= offset_emit_period
                {
                    if let Some(v) = last_delivered_tok.clone() {
                        if last_persisted_tok.as_ref() != Some(&v) {
                            last_persisted_tok = Some(v.clone());
                            on_message(StreamMessage::Offset(v)).await?;
                        }
                    }
                    events_since_offset = 0;
                    last_offset_emit = tokio::time::Instant::now();
                }
            } else if events_since_offset > 0 {
                // Stream went idle after a burst: flush the latest delivered resume token immediately.
                if let Some(v) = last_delivered_tok.clone() {
                    if last_persisted_tok.as_ref() != Some(&v) {
                        last_persisted_tok = Some(v.clone());
                        on_message(StreamMessage::Offset(v)).await?;
                    }
                }
                events_since_offset = 0;
                last_offset_emit = tokio::time::Instant::now();
            }
            if last_hb.elapsed() >= hb_period {
                // Persist latest postBatchResumeToken so idle collections keep pace with oplog rollover.
                if let Some(tok) = stream.resume_token() {
                    if let Ok(v) = serde_json::to_value(&tok) {
                        if last_persisted_tok.as_ref() != Some(&v) {
                            last_persisted_tok = Some(v.clone());
                            on_message(StreamMessage::Offset(v)).await?;
                        }
                    }
                }
                events_since_offset = 0;
                last_offset_emit = tokio::time::Instant::now();
                on_message(StreamMessage::Heartbeat {
                    ts_ms: Utc::now().timestamp_millis(),
                })
                .await?;
                last_hb = tokio::time::Instant::now();
            }
        }
        // Flush any remaining delivered resume token if stop_rx turned true between iterations.
        if events_since_offset > 0 {
            if let Some(v) = last_delivered_tok {
                if last_persisted_tok.as_ref() != Some(&v) {
                    let _ = on_message(StreamMessage::Offset(v)).await;
                }
            }
        }
        Ok(())
    }
}
