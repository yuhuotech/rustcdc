use anyhow::{anyhow, Result};
use async_trait::async_trait;
use mongodb::bson::{doc, Bson, Document};
use mongodb::error::ErrorKind;
use mongodb::options::{
    DeleteOneModel, InsertManyOptions, InsertOneModel, ReplaceOneModel, WriteModel,
};
use mongodb::Namespace;
use std::collections::HashSet;
use std::sync::atomic::Ordering;
use std::time::Duration;
use tracing::{debug, warn};
use rustcdc_connector_api::{BatchSink, SinkWriteOutcome};
use rustcdc_protocol::{DmlOp, ResourceId, RowRecord, WriteMode};
use rustcdc_schema::TableSchema;

use crate::bson_conv::{
    bson_doc_byte_len, build_mongo_doc_id_with_schema, prepare_mongo_write_doc_with_schema,
    resolve_mongo_parse_object_id, resolve_mongo_uuid_subtype,
};
use crate::client::MongoDbConnector;

pub(crate) fn is_mongo_bulk_write_isolatable(
    bw_err: &mongodb::error::BulkWriteError,
    has_source_error: bool,
) -> bool {
    !has_source_error
        && bw_err.write_concern_errors.is_empty()
        && !bw_err.write_errors.is_empty()
        && bw_err
            .write_errors
            .values()
            .all(|we| is_mongo_dirty_error_code(we.code))
}

pub fn is_mongo_dirty_error_code(code: i32) -> bool {
    // Deterministic data/key/schema errors:
    // 2=BadValue, 14=TypeMismatch, 52=DollarPrefixedFieldName, 57=DottedFieldName,
    // 66=ImmutableField, 121=DocumentValidationFailure, 10334=BSONObjectTooLarge,
    // 11000/11001=DuplicateKey, 16755=GeoJSON/Location error
    matches!(
        code,
        2 | 14 | 52 | 57 | 66 | 121 | 10334 | 11000 | 11001 | 16755
    )
}

pub(crate) fn is_mongo_retryable_write_error_code(code: i32) -> bool {
    // Standard MongoDB retryable failover/election/network codes:
    // 6=HostUnreachable, 7=HostNotFound, 89=NetworkTimeout, 91=ShutdownInProgress,
    // 189=PrimarySteppedDown, 262=ExceededTimeLimit, 9001=SocketException,
    // 10107=NotWritablePrimary, 11600=InterruptedAtShutdown,
    // 11602=InterruptedDueToReplStateChange, 13435=NotPrimaryNoSecondaryOk,
    // 13436=NotPrimaryOrSecondary
    matches!(
        code,
        6 | 7 | 89 | 91 | 189 | 262 | 9001 | 10107 | 11600 | 11602 | 13435 | 13436
    )
}

pub(crate) fn is_mongo_retryable_cmd_error(err: &mongodb::error::Error) -> bool {
    if err.contains_label("RetryableWriteError") || err.contains_label("ResetPool") {
        return true;
    }
    match &*err.kind {
        ErrorKind::Io(_) | ErrorKind::ConnectionPoolCleared { .. } => true,
        ErrorKind::Command(ce) => is_mongo_retryable_write_error_code(ce.code),
        _ => false,
    }
}

/// Inspects an `ok: 1` MongoDB batch write command reply for transient failover/election
/// `writeConcernError` or `writeErrors` codes so pre-8.0 `run_command` retries cleanly.
pub(crate) fn is_mongo_reply_retryable(reply: &Document) -> bool {
    if let Ok(wce) = reply.get_document("writeConcernError") {
        if let Ok(code) = wce.get_i32("code") {
            if is_mongo_retryable_write_error_code(code) {
                return true;
            }
        }
    }
    if let Ok(write_errors) = reply.get_array("writeErrors") {
        for item in write_errors {
            if let Some(we_doc) = item.as_document() {
                if let Ok(code) = we_doc.get_i32("code") {
                    if is_mongo_retryable_write_error_code(code) {
                        return true;
                    }
                }
            }
        }
    }
    false
}

/// Resolves MongoDB target primary keys, honoring explicit `extra_config["id_field"]` override
/// before falling back to introspected/DDL `target_schema.primary_keys` and finally `["_id"]`.
pub(crate) fn resolve_mongo_primary_keys(
    extra_config: &std::collections::BTreeMap<String, serde_json::Value>,
    target_schema: Option<&TableSchema>,
) -> Vec<String> {
    if let Some(val) = extra_config.get("id_field") {
        if let Some(s) = val.as_str() {
            let cols: Vec<String> = s
                .split(',')
                .map(str::trim)
                .filter(|c| !c.is_empty())
                .map(ToString::to_string)
                .collect();
            if !cols.is_empty() {
                return cols;
            }
        } else if let Some(arr) = val.as_array() {
            let cols: Vec<String> = arr
                .iter()
                .filter_map(|v| v.as_str().map(str::trim))
                .filter(|c| !c.is_empty())
                .map(ToString::to_string)
                .collect();
            if !cols.is_empty() {
                return cols;
            }
        }
    }
    target_schema
        .map(|s| s.primary_keys.clone())
        .filter(|pks| !pks.is_empty())
        .unwrap_or_else(|| vec!["_id".to_string()])
}

const MONGO_BULK_MAX_OPS: usize = 1_000;
pub(crate) const MONGO_BULK_MAX_BYTES: u64 = 8 * 1024 * 1024;

#[derive(Debug)]
pub(crate) enum MongoPreparedOp {
    Replace {
        event_idx: usize,
        key: Bson,
        doc: Document,
        bytes: u64,
    },
    Delete {
        event_idx: usize,
        key: Bson,
        bytes: u64,
    },
    Insert {
        event_idx: usize,
        doc: Document,
        bytes: u64,
    },
}

impl MongoPreparedOp {
    fn event_idx(&self) -> usize {
        match self {
            Self::Replace { event_idx, .. }
            | Self::Delete { event_idx, .. }
            | Self::Insert { event_idx, .. } => *event_idx,
        }
    }

    fn bytes(&self) -> u64 {
        match self {
            Self::Replace { bytes, .. }
            | Self::Delete { bytes, .. }
            | Self::Insert { bytes, .. } => *bytes,
        }
    }

    fn key_signature(&self) -> Option<Vec<u8>> {
        match self {
            Self::Replace { key, .. } | Self::Delete { key, .. } => {
                mongodb::bson::to_vec(&doc! { "_id": key.clone() }).ok()
            }
            Self::Insert { .. } => None,
        }
    }

    fn kind_tag(&self) -> u8 {
        match self {
            Self::Replace { .. } => 0,
            Self::Delete { .. } => 1,
            Self::Insert { .. } => 2,
        }
    }
}

/// Splits prepared MongoDB write operations into causality-safe sub-batches:
/// - Never places two operations targeting the same `_id` in the same sub-batch (so `ordered: false`
///   dirty-isolation never reorders mutations to the same document);
/// - Bounds each sub-batch to `max_ops` operations and `max_bytes` BSON bytes (safely under 16 MiB).
pub(crate) fn split_mongo_prepared_ops(
    ops: Vec<MongoPreparedOp>,
    max_ops: usize,
    max_bytes: u64,
) -> Vec<Vec<MongoPreparedOp>> {
    let max_ops = max_ops.max(1);
    let max_bytes = max_bytes.max(1);
    let mut batches: Vec<Vec<MongoPreparedOp>> = Vec::new();
    let mut cur: Vec<MongoPreparedOp> = Vec::new();
    let mut cur_bytes: u64 = 0;
    let mut seen_keys: HashSet<Vec<u8>> = HashSet::new();

    for op in ops {
        let op_bytes = op.bytes();
        let sig = op.key_signature();
        let dup_key = sig.as_ref().is_some_and(|s| seen_keys.contains(s));
        let exceeds_limits =
            !cur.is_empty() && (cur.len() >= max_ops || cur_bytes.saturating_add(op_bytes) > max_bytes);
        if !cur.is_empty() && (dup_key || exceeds_limits) {
            batches.push(std::mem::take(&mut cur));
            cur_bytes = 0;
            seen_keys.clear();
        }
        if let Some(s) = sig {
            seen_keys.insert(s);
        }
        cur_bytes = cur_bytes.saturating_add(op_bytes);
        cur.push(op);
    }
    if !cur.is_empty() {
        batches.push(cur);
    }
    batches
}

/// Parses `writeConcernError` / `writeErrors` from MongoDB native `update` / `delete` batch command replies.
pub(crate) fn process_mongo_batch_cmd_reply(
    cmd_name: &str,
    reply: &Document,
    run: &[MongoPreparedOp],
    events: &[(DmlOp, RowRecord)],
    isolate_dirty: bool,
    dirty_rows: &mut Vec<(RowRecord, String)>,
) -> Result<(u64, u64)> {
    if let Some(wce) = reply.get("writeConcernError") {
        return Err(anyhow!("MongoDB batch {} writeConcernError: {}", cmd_name, wce));
    }
    if let Ok(write_errors) = reply.get_array("writeErrors") {
        if !write_errors.is_empty() {
            let mut failed_indices: Vec<(usize, i32, String)> = Vec::with_capacity(write_errors.len());
            for item in write_errors {
                let Some(we_doc) = item.as_document() else {
                    return Err(anyhow!(
                        "MongoDB batch {} returned malformed writeError: {}",
                        cmd_name,
                        item
                    ));
                };
                let raw_idx = we_doc
                    .get_i32("index")
                    .map(i64::from)
                    .or_else(|_| we_doc.get_i64("index"))
                    .map_err(|_| {
                        anyhow!(
                            "MongoDB batch {} returned writeError missing integer index: {}",
                            cmd_name,
                            we_doc
                        )
                    })?;
                let idx = usize::try_from(raw_idx).ok().filter(|&i| i < run.len()).ok_or_else(
                    || {
                        anyhow!(
                            "MongoDB batch {} returned out-of-bounds writeError index {} (batch size={}): {}",
                            cmd_name,
                            raw_idx,
                            run.len(),
                            we_doc
                        )
                    },
                )?;
                let code = we_doc
                    .get_i32("code")
                    .or_else(|_| {
                        we_doc
                            .get_i64("code")
                            .ok()
                            .and_then(|c| i32::try_from(c).ok())
                            .ok_or(())
                    })
                    .unwrap_or(-1);
                let msg = we_doc
                    .get_str("errmsg")
                    .unwrap_or("unknown writeError")
                    .to_string();
                failed_indices.push((idx, code, msg));
            }
            if !isolate_dirty
                || !failed_indices
                    .iter()
                    .all(|(_, code, _)| is_mongo_dirty_error_code(*code))
            {
                let (first_idx, first_code, first_msg) = &failed_indices[0];
                return Err(anyhow!(
                    "MongoDB batch {} failed at index {} (code={}): {}",
                    cmd_name,
                    first_idx,
                    first_code,
                    first_msg
                ));
            }
            let mut failed_set: HashSet<usize> = HashSet::with_capacity(failed_indices.len());
            for (local_idx, code, msg) in failed_indices {
                failed_set.insert(local_idx);
                dirty_rows.push((
                    events[run[local_idx].event_idx()].1.clone(),
                    format!("code={}: {}", code, msg),
                ));
            }
            let mut ok_rows = 0u64;
            let mut ok_bytes = 0u64;
            for (local_idx, op) in run.iter().enumerate() {
                if !failed_set.contains(&local_idx) {
                    ok_rows += 1;
                    ok_bytes += op.bytes();
                }
            }
            return Ok((ok_rows, ok_bytes));
        }
    }
    let ok_rows = run.len() as u64;
    let ok_bytes: u64 = run.iter().map(|o| o.bytes()).sum();
    Ok((ok_rows, ok_bytes))
}

impl MongoDbConnector {
    async fn run_batch_cmd_with_retry(
        &self,
        db: &mongodb::Database,
        cmd: Document,
        op_desc: &str,
        resource: &ResourceId,
    ) -> Result<Document> {
        const MAX_RETRIES: u32 = 3;
        let mut attempt = 0u32;
        loop {
            match tokio::time::timeout(self.timeout, db.run_command(cmd.clone())).await {
                Ok(Ok(reply)) if is_mongo_reply_retryable(&reply) && attempt < MAX_RETRIES => {
                    let delay_ms = 150u64 << attempt.min(4);
                    warn!(
                        "MongoDB batch {} ok:1 reply contains retryable failover writeError/writeConcernError on {} (attempt {}/{}); retrying in {}ms",
                        op_desc,
                        resource,
                        attempt + 1,
                        MAX_RETRIES,
                        delay_ms
                    );
                    tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                    attempt += 1;
                }
                Ok(Ok(reply)) => return Ok(reply),
                Ok(Err(e)) if is_mongo_retryable_cmd_error(&e) && attempt < MAX_RETRIES => {
                    let delay_ms = 150u64 << attempt.min(4);
                    warn!(
                        "MongoDB batch {} transient error on {} (attempt {}/{}): {}; retrying in {}ms",
                        op_desc,
                        resource,
                        attempt + 1,
                        MAX_RETRIES,
                        e,
                        delay_ms
                    );
                    tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                    attempt += 1;
                }
                Ok(Err(e)) => return Err(e.into()),
                Err(_) if attempt < MAX_RETRIES => {
                    let delay_ms = 150u64 << attempt.min(4);
                    warn!(
                        "MongoDB batch {} timed out on {} (attempt {}/{}); retrying in {}ms",
                        op_desc,
                        resource,
                        attempt + 1,
                        MAX_RETRIES,
                        delay_ms
                    );
                    tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                    attempt += 1;
                }
                Err(_) => {
                    return Err(anyhow!(
                        "MongoDB batch {} command timed out on {}",
                        op_desc,
                        resource
                    ));
                }
            }
        }
    }
}

#[async_trait]
impl BatchSink for MongoDbConnector {
    async fn prepare_target(
        &self,
        resource: &ResourceId,
        truncate_before_write: bool,
        pre_sql: Option<&str>,
    ) -> Result<()> {
        if pre_sql.map(str::trim).is_some_and(|s| !s.is_empty()) {
            return Err(anyhow!(
                "FATAL_POLICY_ERROR: MongoDB 目标连接器不支持前置 SQL (pre_sql, resource={})",
                resource
            ));
        }
        if truncate_before_write {
            let client = self.get_client().await?;
            let db_name = self.resolve_db(resource);
            tokio::time::timeout(
                self.timeout,
                client
                    .database(&db_name)
                    .collection::<Document>(&resource.name)
                    .delete_many(doc! {}),
            )
            .await
            .map_err(|_| anyhow!("MongoDB truncate delete_many timed out on {}", resource))??;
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
        if events.is_empty() {
            return Ok(SinkWriteOutcome::default());
        }
        let client = self.get_client().await?;
        let db_name = self.resolve_db(resource);
        let db = client.database(&db_name);
        let coll = db.collection::<Document>(&resource.name);

        let primary_keys = resolve_mongo_primary_keys(&self.ds.extra_config, target_schema);
        let parse_oid =
            resolve_mongo_parse_object_id(&self.ds.extra_config, target_schema, &primary_keys);
        let uuid_subtype = resolve_mongo_uuid_subtype(&self.ds.extra_config);

        let mut written = 0u64;
        let mut bytes_written = 0u64;
        let mut dirty_rows: Vec<(RowRecord, String)> = Vec::new();

        // EXT-P0-10: WriteMode::Append ALWAYS filters out DmlOp::Delete first and uses insert_many
        // (NEVER falling through to replace_one(..., upsert=true) which would overwrite existing docs!).
        if mode == WriteMode::Append {
            let mut prepared: Vec<(usize, Document, u64)> = Vec::with_capacity(events.len());
            for (idx, (op, r)) in events.iter().enumerate() {
                if *op == DmlOp::Delete {
                    continue;
                }
                match prepare_mongo_write_doc_with_schema(
                    r,
                    &primary_keys,
                    parse_oid,
                    target_schema,
                    uuid_subtype,
                ) {
                    Ok((d, _)) => {
                        let b = bson_doc_byte_len(&d);
                        prepared.push((idx, d, b));
                    }
                    Err(e) if !isolate_dirty => return Err(e),
                    Err(e) => dirty_rows.push((r.clone(), e.to_string())),
                }
            }
            if prepared.is_empty() {
                return Ok(SinkWriteOutcome {
                    written_rows: 0,
                    bytes_written: 0,
                    filtered_rows: 0,
                    dirty_rows,
                    extra_error_url: None,
                });
            }

            let mut start = 0usize;
            while start < prepared.len() {
                let mut end = start;
                let mut chunk_bytes = 0u64;
                while end < prepared.len() && (end - start) < MONGO_BULK_MAX_OPS {
                    let b = prepared[end].2;
                    if end > start && chunk_bytes.saturating_add(b) > MONGO_BULK_MAX_BYTES {
                        break;
                    }
                    chunk_bytes = chunk_bytes.saturating_add(b);
                    end += 1;
                }
                let slice = &prepared[start..end];
                start = end;
                let docs: Vec<Document> = slice.iter().map(|(_, d, _)| d.clone()).collect();
                let opts = InsertManyOptions::builder().ordered(!isolate_dirty).build();
                match tokio::time::timeout(self.timeout, coll.insert_many(docs).with_options(opts))
                    .await
                {
                    Ok(Ok(res)) => {
                        written += res.inserted_ids.len() as u64;
                        bytes_written += chunk_bytes;
                    }
                    Ok(Err(e)) => {
                        if !isolate_dirty {
                            return Err(e.into());
                        }
                        if let ErrorKind::InsertMany(ref im_err) = *e.kind {
                            if im_err.write_concern_error.is_none() {
                                if let Some(ref wes) = im_err.write_errors {
                                    if !wes.is_empty()
                                        && wes.iter().all(|we| is_mongo_dirty_error_code(we.code))
                                    {
                                        let mut failed_set: HashSet<usize> =
                                            HashSet::with_capacity(wes.len());
                                        for we in wes {
                                            if let Some((orig_idx, _, _)) = slice.get(we.index) {
                                                failed_set.insert(we.index);
                                                dirty_rows.push((
                                                    events[*orig_idx].1.clone(),
                                                    format!("code={}: {}", we.code, we.message),
                                                ));
                                            }
                                        }
                                        for (local_i, (_, _, b)) in slice.iter().enumerate() {
                                            if !failed_set.contains(&local_i) {
                                                written += 1;
                                                bytes_written += *b;
                                            }
                                        }
                                        continue;
                                    }
                                }
                            }
                        }
                        return Err(e.into());
                    }
                    Err(_) => {
                        return Err(anyhow!(
                            "MongoDB Append insert_many timed out on {}",
                            resource
                        ));
                    }
                }
            }

            return Ok(SinkWriteOutcome {
                written_rows: written,
                bytes_written,
                filtered_rows: 0,
                dirty_rows,
                extra_error_url: None,
            });
        }

        // Upsert / Replace / Delete path: build prepared ops and execute via batched `client.bulk_write`
        // (MongoDB 8.0+) with seamless batched `update` / `delete` / `insert_many` fallback (MongoDB < 8.0).
        let mut ops: Vec<MongoPreparedOp> = Vec::with_capacity(events.len());
        for (orig_idx, (op, row)) in events.iter().enumerate() {
            if *op == DmlOp::Delete {
                let key_val = match build_mongo_doc_id_with_schema(
                    row,
                    &primary_keys,
                    parse_oid,
                    target_schema,
                    uuid_subtype,
                ) {
                    Ok(v) => v,
                    Err(e) if !isolate_dirty => return Err(e),
                    Err(e) => {
                        dirty_rows.push((row.clone(), e.to_string()));
                        continue;
                    }
                };
                let Some(kv) = key_val else {
                    let msg = format!(
                        "MongoDB DELETE missing primary key columns {:?} on {}",
                        primary_keys, resource
                    );
                    if !isolate_dirty {
                        return Err(anyhow!(msg));
                    }
                    dirty_rows.push((row.clone(), msg));
                    continue;
                };
                let bytes = bson_doc_byte_len(&doc! { "_id": kv.clone() });
                ops.push(MongoPreparedOp::Delete {
                    event_idx: orig_idx,
                    key: kv,
                    bytes,
                });
                continue;
            }
            let (target_doc, key_val) = match prepare_mongo_write_doc_with_schema(
                row,
                &primary_keys,
                parse_oid,
                target_schema,
                uuid_subtype,
            ) {
                Ok(pair) => pair,
                Err(e) if !isolate_dirty => return Err(e),
                Err(e) => {
                    dirty_rows.push((row.clone(), e.to_string()));
                    continue;
                }
            };
            let bytes = bson_doc_byte_len(&target_doc);
            match key_val {
                Some(kv) => ops.push(MongoPreparedOp::Replace {
                    event_idx: orig_idx,
                    key: kv,
                    doc: target_doc,
                    bytes,
                }),
                None => {
                    if *op == DmlOp::Update || !primary_keys.is_empty() {
                        let msg = format!(
                            "MongoDB {:?} missing primary key columns {:?} on {} (refusing keyless random-_id Insert fallback under Upsert/Replace)",
                            op, primary_keys, resource
                        );
                        if !isolate_dirty {
                            return Err(anyhow!(msg));
                        }
                        dirty_rows.push((row.clone(), msg));
                    } else {
                        ops.push(MongoPreparedOp::Insert {
                            event_idx: orig_idx,
                            doc: target_doc,
                            bytes,
                        });
                    }
                }
            }
        }

        let ns = Namespace::new(db_name.clone(), resource.name.clone());
        for sub_batch in split_mongo_prepared_ops(ops, MONGO_BULK_MAX_OPS, MONGO_BULK_MAX_BYTES) {
            if self.bulk_write_supported.load(Ordering::Relaxed) {
                let models: Vec<WriteModel> = sub_batch
                    .iter()
                    .map(|op| match op {
                        MongoPreparedOp::Replace { key, doc, .. } => WriteModel::ReplaceOne(
                            ReplaceOneModel::builder()
                                .namespace(ns.clone())
                                .filter(doc! { "_id": key.clone() })
                                .replacement(doc.clone())
                                .upsert(true)
                                .build(),
                        ),
                        MongoPreparedOp::Delete { key, .. } => WriteModel::DeleteOne(
                            DeleteOneModel::builder()
                                .namespace(ns.clone())
                                .filter(doc! { "_id": key.clone() })
                                .build(),
                        ),
                        MongoPreparedOp::Insert { doc, .. } => WriteModel::InsertOne(
                            InsertOneModel::builder()
                                .namespace(ns.clone())
                                .document(doc.clone())
                                .build(),
                        ),
                    })
                    .collect();

                match tokio::time::timeout(
                    self.timeout,
                    client.bulk_write(models).ordered(!isolate_dirty),
                )
                .await
                {
                    Ok(Ok(_)) => {
                        written += sub_batch.len() as u64;
                        bytes_written += sub_batch.iter().map(|o| o.bytes()).sum::<u64>();
                        continue;
                    }
                    Ok(Err(e)) if matches!(*e.kind, ErrorKind::IncompatibleServer { .. }) => {
                        debug!(
                            "MongoDB server < 8.0 does not support client bulkWrite; falling back to native batched update/delete/insert commands"
                        );
                        self.bulk_write_supported.store(false, Ordering::Relaxed);
                        // Fall through to legacy batched command execution below
                    }
                    Ok(Err(e)) => {
                        if isolate_dirty && std::error::Error::source(&e).is_none() {
                            if let ErrorKind::BulkWrite(ref bw_err) = *e.kind {
                                if is_mongo_bulk_write_isolatable(bw_err, false) {
                                    for (&local_idx, we) in &bw_err.write_errors {
                                        if let Some(op) = sub_batch.get(local_idx) {
                                            dirty_rows.push((
                                                events[op.event_idx()].1.clone(),
                                                format!("code={}: {}", we.code, we.message),
                                            ));
                                        }
                                    }
                                    for (local_idx, op) in sub_batch.iter().enumerate() {
                                        if !bw_err.write_errors.contains_key(&local_idx) {
                                            written += 1;
                                            bytes_written += op.bytes();
                                        }
                                    }
                                    continue;
                                }
                            }
                        }
                        return Err(e.into());
                    }
                    Err(_) => {
                        return Err(anyhow!("MongoDB bulk_write timed out on {}", resource));
                    }
                }
            }

            // Native MongoDB 3.6..8.0+ batched write commands (1 RTT per contiguous op-kind run)
            let mut pos = 0usize;
            while pos < sub_batch.len() {
                let tag = sub_batch[pos].kind_tag();
                let start = pos;
                while pos < sub_batch.len() && sub_batch[pos].kind_tag() == tag {
                    pos += 1;
                }
                let run = &sub_batch[start..pos];
                match tag {
                    0 => {
                        // Batched `update` command with upsert=true replacement docs
                        let updates: Vec<Bson> = run
                            .iter()
                            .map(|op| match op {
                                MongoPreparedOp::Replace { key, doc, .. } => Bson::Document(doc! {
                                    "q": { "_id": key.clone() },
                                    "u": doc.clone(),
                                    "upsert": true,
                                }),
                                _ => unreachable!(),
                            })
                            .collect();
                        let cmd = doc! {
                            "update": &resource.name,
                            "updates": updates,
                            "ordered": !isolate_dirty,
                        };
                        let reply = self
                            .run_batch_cmd_with_retry(&db, cmd, "update", resource)
                            .await?;
                        let (ok_r, ok_b) = process_mongo_batch_cmd_reply(
                            "update",
                            &reply,
                            run,
                            events,
                            isolate_dirty,
                            &mut dirty_rows,
                        )?;
                        written += ok_r;
                        bytes_written += ok_b;
                    }
                    1 => {
                        // Batched `delete` command with limit=1
                        let deletes: Vec<Bson> = run
                            .iter()
                            .map(|op| match op {
                                MongoPreparedOp::Delete { key, .. } => Bson::Document(doc! {
                                    "q": { "_id": key.clone() },
                                    "limit": 1i32,
                                }),
                                _ => unreachable!(),
                            })
                            .collect();
                        let cmd = doc! {
                            "delete": &resource.name,
                            "deletes": deletes,
                            "ordered": !isolate_dirty,
                        };
                        let reply = self
                            .run_batch_cmd_with_retry(&db, cmd, "delete", resource)
                            .await?;
                        let (ok_r, ok_b) = process_mongo_batch_cmd_reply(
                            "delete",
                            &reply,
                            run,
                            events,
                            isolate_dirty,
                            &mut dirty_rows,
                        )?;
                        written += ok_r;
                        bytes_written += ok_b;
                    }
                    _ => {
                        // Batched `insert_many` for keyless documents
                        let docs: Vec<Document> = run
                            .iter()
                            .map(|op| match op {
                                MongoPreparedOp::Insert { doc, .. } => doc.clone(),
                                _ => unreachable!(),
                            })
                            .collect();
                        let opts = InsertManyOptions::builder().ordered(!isolate_dirty).build();
                        match tokio::time::timeout(
                            self.timeout,
                            coll.insert_many(docs).with_options(opts),
                        )
                        .await
                        {
                            Ok(Ok(_)) => {
                                written += run.len() as u64;
                                bytes_written += run.iter().map(|o| o.bytes()).sum::<u64>();
                            }
                            Ok(Err(e)) => {
                                if isolate_dirty {
                                    if let ErrorKind::InsertMany(ref im_err) = *e.kind {
                                        if im_err.write_concern_error.is_none() {
                                            if let Some(ref wes) = im_err.write_errors {
                                                if !wes.is_empty()
                                                    && wes
                                                        .iter()
                                                        .all(|we| is_mongo_dirty_error_code(we.code))
                                                {
                                                    let mut failed_set: HashSet<usize> =
                                                        HashSet::with_capacity(wes.len());
                                                    for we in wes {
                                                        if let Some(op) = run.get(we.index) {
                                                            failed_set.insert(we.index);
                                                            dirty_rows.push((
                                                                events[op.event_idx()].1.clone(),
                                                                format!(
                                                                    "code={}: {}",
                                                                    we.code, we.message
                                                                ),
                                                            ));
                                                        }
                                                    }
                                                    for (local_i, op) in run.iter().enumerate() {
                                                        if !failed_set.contains(&local_i) {
                                                            written += 1;
                                                            bytes_written += op.bytes();
                                                        }
                                                    }
                                                    continue;
                                                }
                                            }
                                        }
                                    }
                                }
                                return Err(e.into());
                            }
                            Err(_) => {
                                return Err(anyhow!(
                                    "MongoDB batch insert_many timed out on {}",
                                    resource
                                ));
                            }
                        }
                    }
                }
            }
        }

        Ok(SinkWriteOutcome {
            written_rows: written,
            bytes_written,
            filtered_rows: 0,
            dirty_rows,
            extra_error_url: None,
        })
    }
}
