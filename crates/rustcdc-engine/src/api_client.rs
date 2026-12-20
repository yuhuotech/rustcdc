use anyhow::{anyhow, Context, Result};
use chrono::Utc;
use flate2::write::GzEncoder;
use flate2::Compression;
use reqwest::{Client, StatusCode};
use serde::de::DeserializeOwned;
use serde::Serialize;
use std::collections::{HashMap, HashSet};
use std::io::Write;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};
use thiserror::Error;
use tracing::warn;
use url::Url;
use uuid::Uuid;
use rustcdc_protocol::{
    sign_request, CheckpointState, CommandAckRequest, DataSourceSpec, DdlAuditReport,
    DirtyRecordReport, HeartbeatRequest, HeartbeatResponse, LogBatchRequest, LogEntryItem,
    NodeMaintenanceRequest, NodeMaintenanceResponse, PingResponse, ReconcileReportRequest,
    TableStatusReportItem, TaskStatusReport, WorkerBootstrapPayload, HEADER_NODE_KEY, HEADER_NONCE,
    HEADER_SIGNATURE, HEADER_TIMESTAMP,
};
use zeroize::Zeroizing;

/// Extracts the exact server-visible URL path + optional query string for HMAC signing,
/// supporting reverse-proxy path prefixes and authenticating GET query parameters (e.g. `?run_id=`).
fn canonical_sign_target(full_url: &str, fallback_path: &str, query: &str) -> String {
    if let Ok(parsed) = Url::parse(full_url) {
        match parsed.query() {
            Some(q) if !q.is_empty() => format!("{}?{}", parsed.path(), q),
            _ => parsed.path().to_string(),
        }
    } else if !query.is_empty() {
        format!("{}?{}", fallback_path, query)
    } else {
        fallback_path.to_string()
    }
}

fn is_transient_control_plane_err(err: &ControlPlaneError) -> bool {
    match err {
        ControlPlaneError::Transport(_) => true,
        ControlPlaneError::Http { status, .. } => *status >= 500 || *status == 429,
        ControlPlaneError::FencingRejected(_)
        | ControlPlaneError::Unauthorized(_)
        | ControlPlaneError::Serialize(_) => false,
    }
}

#[derive(Debug, Error)]
pub enum ControlPlaneError {
    #[error("fencing token rejected (409 Conflict): {0}")]
    FencingRejected(String),
    #[error("authentication failed (401 Unauthorized): {0}")]
    Unauthorized(String),
    #[error("control plane http error ({status}): {body}")]
    Http { status: u16, body: String },
    #[error("payload serialization error: {0}")]
    Serialize(String),
    #[error("transport error: {0}")]
    Transport(#[from] reqwest::Error),
}

#[derive(Clone)]
pub struct ControlPlaneClient {
    http: Client,
    log_http: Client,
    api_base_url: String,
    node_key: String,
    node_secret: Arc<Zeroizing<String>>,
    /// Monotonic anchor immune to NTP wall-clock jumps (CORE-P0-08).
    lease_epoch: Arc<Instant>,
    /// Monotonic ms since `lease_epoch` recorded BEFORE the most recent successful
    /// lease-renewing request (`/heartbeat` or active `/status`).
    last_ok_mono_ms: Arc<AtomicU64>,
    lease_ttl_secs: Arc<AtomicU64>,
    /// Multi-source sharding coordinator: `(Option<shard_ds_id_key>, shared_merged_checkpoint)`.
    /// `None` key = primary shard (updates root fields while preserving `shards`),
    /// `Some(k)` key = extra shard (updates `shards[k]` and POSTs merged checkpoint).
    shard_aggregator: Option<(Option<String>, Arc<tokio::sync::Mutex<CheckpointState>>)>,
    /// Serializes sharded checkpoint HTTP POSTs across shards so out-of-order/retried packets
    /// can never overwrite newer shard positions on the control plane (CORE-P0-09).
    shard_send_lock: Arc<tokio::sync::Mutex<()>>,
    /// Extra shards suppress top-level status overwrites while sharing lease & checkpoint sync.
    suppress_status_reports: bool,
    /// Shared flag set when a sibling shard errors so primary shard never emits a bogus
    /// `paused`/`recovering` report before worker reports terminal `failed`.
    suppress_pause_reports: Arc<AtomicBool>,
    /// Flipped to `true` only after `/api/v1/agent/checkpoint` explicitly responds with
    /// `"schema_merge_supported": true`, preventing compact uploads from wiping `source_columns`
    /// when a newer worker runs against an older control-plane API during rolling upgrades.
    server_supports_schema_merge: Arc<AtomicBool>,
    /// Tracks last successfully uploaded `(scope, table_key) -> (schema_version, schema_fingerprint)`
    /// so repeated `/checkpoint` POSTs omit unchanged `source_columns` arrays only when both version
    /// and column content match (and dropped tables are evicted immediately).
    uploaded_schema_versions: Arc<StdMutex<HashMap<String, (u64, u64)>>>,
    /// Tracks `(last_full_reconcile_at, last_sent_per_table, current_full_sweep_synced_keys)` so
    /// periodic active `/status` heartbeats send deltas and >5000-table full sweeps paginate cleanly
    /// across ticks without starving tail tables.
    last_table_status_state: Arc<StdMutex<LastTableStatusState>>,
}

type LastTableStatusState = (
    Option<Instant>,
    HashMap<(String, String), TableStatusReportItem>,
    HashSet<(String, String)>,
);

const MAX_TABLE_STATUSES_PER_REPORT: usize = 5000;

/// Threshold above which compressible control-plane JSON POST bodies (`/checkpoint`, `/status`)
/// are GZIP-compressed (`Content-Encoding: gzip`) so 500+ table whole-DB checkpoints (~2.4 MB JSON
/// -> ~115 KB gzip) never hit Nginx's default 1 MB `client_max_body_size` (413).
const GZIP_COMPRESS_THRESHOLD_BYTES: usize = 64 * 1024;

impl ControlPlaneClient {
    pub fn new(api_base_url: String, node_key: String, node_secret: String) -> Result<Self> {
        // Keep per-request timeout tight (12s) so bounded retries stay well within the 45s lease.
        let http = Client::builder()
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_secs(12))
            .build()
            .context("failed to build ControlPlaneClient HTTP client")?;
        // Dedicated short-timeout client for best-effort log pushes so control-plane hiccups
        // never stall data hot paths.
        let log_http = Client::builder()
            .connect_timeout(Duration::from_secs(3))
            .timeout(Duration::from_secs(5))
            .build()
            .context("failed to build ControlPlaneClient log HTTP client")?;
        Ok(Self {
            http,
            log_http,
            api_base_url: api_base_url.trim_end_matches('/').to_string(),
            node_key,
            node_secret: Arc::new(Zeroizing::new(node_secret)),
            lease_epoch: Arc::new(Instant::now()),
            last_ok_mono_ms: Arc::new(AtomicU64::new(0)),
            lease_ttl_secs: Arc::new(AtomicU64::new(75)),
            shard_aggregator: None,
            shard_send_lock: Arc::new(tokio::sync::Mutex::new(())),
            suppress_status_reports: false,
            suppress_pause_reports: Arc::new(AtomicBool::new(false)),
            server_supports_schema_merge: Arc::new(AtomicBool::new(false)),
            uploaded_schema_versions: Arc::new(StdMutex::new(HashMap::new())),
            last_table_status_state: Arc::new(StdMutex::new((
                None,
                HashMap::new(),
                HashSet::new(),
            ))),
        })
    }

    pub fn suppress_pause_reports(&self) {
        self.suppress_pause_reports.store(true, Ordering::Release);
    }

    fn mono_now_ms(&self) -> u64 {
        self.lease_epoch
            .elapsed()
            .as_millis()
            .min(u64::MAX as u128) as u64
    }

    fn mark_lease_renewed_at(&self, req_start_mono_ms: u64) {
        self.last_ok_mono_ms
            .fetch_max(req_start_mono_ms, Ordering::Release);
    }

    /// Creates a shard-scoped handle sharing the same monotonic lease clock and
    /// serialized merged central checkpoint sender across primary + extra sharding workers.
    pub fn with_shard_aggregator(
        &self,
        shard_key: Option<String>,
        aggregator: Arc<tokio::sync::Mutex<CheckpointState>>,
        suppress_status_reports: bool,
    ) -> Self {
        let mut cloned = self.clone();
        cloned.shard_aggregator = Some((shard_key, aggregator));
        cloned.suppress_status_reports = suppress_status_reports;
        cloned
    }

    pub fn set_lease_ttl_secs(&self, ttl_secs: u64) {
        if ttl_secs >= 10 {
            self.lease_ttl_secs.store(ttl_secs, Ordering::Relaxed);
        }
    }

    pub fn mark_contact_ok(&self) {
        self.mark_lease_renewed_at(self.mono_now_ms());
    }

    /// Returns true when the worker has not confirmed a lease-renewing control-plane call within
    /// its local monotonic safety margin (`lease_ttl - 5s`, strictly less than `lease_ttl`) — triggers self-fencing.
    pub fn is_lease_expired(&self) -> bool {
        let ttl = self.lease_ttl_secs.load(Ordering::Relaxed);
        let safe_window_ms = ttl.saturating_sub(5).max(1).saturating_mul(1000);
        let last = self.last_ok_mono_ms.load(Ordering::Acquire);
        self.mono_now_ms().saturating_sub(last) >= safe_window_ms
    }

    pub fn lease_ttl_secs(&self) -> u64 {
        self.lease_ttl_secs.load(Ordering::Relaxed)
    }

    /// Formats a standardized local lease expiration error message containing `[LOCAL_LEASE_EXPIRED]`
    /// so the Agent worker supervisor treats transient control-plane disconnect differently from 409 fencing.
    pub fn local_lease_expired_message(&self, detail: &str) -> String {
        format!(
            "FENCING_CONFLICT [LOCAL_LEASE_EXPIRED]: {} (lease_ttl={}s)",
            detail,
            self.lease_ttl_secs()
        )
    }

    /// Returns `Err("FENCING_CONFLICT [LOCAL_LEASE_EXPIRED]: ...")` when the local monotonic lease has expired.
    pub fn ensure_lease_valid(&self, context: &str) -> Result<()> {
        if self.is_lease_expired() {
            return Err(anyhow!("{}", self.local_lease_expired_message(context)));
        }
        Ok(())
    }

    /// Remaining seconds before the worker's local self-fencing deadline (`lease_ttl - 5s`).
    /// Used to bound in-flight MySQL/Doris write timeouts so blocked writes abort before failover.
    pub fn lease_remaining_secs(&self) -> u64 {
        let ttl = self.lease_ttl_secs.load(Ordering::Relaxed);
        let safe_window_ms = ttl.saturating_sub(5).max(1).saturating_mul(1000);
        let elapsed_ms = self
            .mono_now_ms()
            .saturating_sub(self.last_ok_mono_ms.load(Ordering::Acquire));
        safe_window_ms.saturating_sub(elapsed_ms) / 1000
    }

    async fn post_signed_raw_with_client<Resp: DeserializeOwned>(
        &self,
        client: &Client,
        path: &str,
        body: &[u8],
        content_encoding: Option<&str>,
        max_attempts: u32,
        renews_lease: bool,
    ) -> std::result::Result<Resp, ControlPlaneError> {
        let url = format!("{}{}", self.api_base_url, path);
        let sign_target = canonical_sign_target(&url, path, "");
        let mut backoff_ms = 400u64;
        let call_deadline = Instant::now() + Duration::from_secs(18);

        for attempt in 1..=max_attempts.max(1) {
            let req_start_mono_ms = self.mono_now_ms();
            let ts = Utc::now().timestamp();
            let nonce = Uuid::new_v4().simple().to_string();
            let sig = sign_request(&self.node_secret, "POST", &sign_target, ts, &nonce, body);

            let mut req_builder = client
                .post(&url)
                .header("Content-Type", "application/json")
                .header(HEADER_NODE_KEY, &self.node_key)
                .header(HEADER_TIMESTAMP, ts.to_string())
                .header(HEADER_NONCE, &nonce)
                .header(HEADER_SIGNATURE, sig);
            if let Some(enc) = content_encoding {
                req_builder = req_builder.header("Content-Encoding", enc);
            }

            let res = match req_builder.body(body.to_vec()).send().await {
                Ok(resp) => Self::handle_response(resp).await,
                Err(e) => Err(ControlPlaneError::Transport(e)),
            };

            match res {
                Ok(v) => {
                    if renews_lease {
                        self.mark_lease_renewed_at(req_start_mono_ms);
                    }
                    return Ok(v);
                }
                Err(e)
                    if attempt < max_attempts
                        && is_transient_control_plane_err(&e)
                        && Instant::now() + Duration::from_millis(backoff_ms) < call_deadline =>
                {
                    tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
                    backoff_ms = (backoff_ms * 2).min(2_000);
                }
                Err(e) => return Err(e),
            }
        }
        unreachable!()
    }

    async fn post_signed_with_client<Req: Serialize, Resp: DeserializeOwned>(
        &self,
        client: &Client,
        path: &str,
        payload: &Req,
        max_attempts: u32,
        renews_lease: bool,
    ) -> std::result::Result<Resp, ControlPlaneError> {
        let body = serde_json::to_vec(payload)
            .map_err(|e| ControlPlaneError::Serialize(e.to_string()))?;
        self.post_signed_raw_with_client(client, path, &body, None, max_attempts, renews_lease)
            .await
    }

    /// Sends a signed JSON POST, transparently GZIP-compressing payloads larger than 64 KB with
    /// HMAC computed over the exact compressed wire bytes. Falls back once to uncompressed JSON
    /// if an older control plane rejects `Content-Encoding: gzip` with 400/415/422.
    async fn post_signed_compressible<Req: Serialize, Resp: DeserializeOwned>(
        &self,
        path: &str,
        payload: &Req,
        renews_lease: bool,
    ) -> std::result::Result<Resp, ControlPlaneError> {
        let raw_body = serde_json::to_vec(payload)
            .map_err(|e| ControlPlaneError::Serialize(e.to_string()))?;
        if raw_body.len() > GZIP_COMPRESS_THRESHOLD_BYTES {
            let mut encoder = GzEncoder::new(Vec::with_capacity(raw_body.len() / 8), Compression::fast());
            if encoder.write_all(&raw_body).is_ok() {
                if let Ok(gz_body) = encoder.finish() {
                    if gz_body.len() < raw_body.len() {
                        match self
                            .post_signed_raw_with_client(
                                &self.http,
                                path,
                                &gz_body,
                                Some("gzip"),
                                3,
                                renews_lease,
                            )
                            .await
                        {
                            Ok(v) => return Ok(v),
                            Err(ControlPlaneError::Http {
                                status: 400 | 415 | 422,
                                ..
                            }) => {
                                // Rolling upgrade compatibility: older control plane rejected gzip
                            }
                            Err(e) => return Err(e),
                        }
                    }
                }
            }
        }
        self.post_signed_raw_with_client(&self.http, path, &raw_body, None, 3, renews_lease)
            .await
    }

    async fn post_signed<Req: Serialize, Resp: DeserializeOwned>(
        &self,
        path: &str,
        payload: &Req,
        renews_lease: bool,
    ) -> std::result::Result<Resp, ControlPlaneError> {
        self.post_signed_with_client(&self.http, path, payload, 3, renews_lease)
            .await
    }

    async fn get_signed<Resp: DeserializeOwned>(
        &self,
        path: &str,
        query: &str,
    ) -> std::result::Result<Resp, ControlPlaneError> {
        let url = if query.is_empty() {
            format!("{}{}", self.api_base_url, path)
        } else {
            format!("{}{}?{}", self.api_base_url, path, query)
        };
        let sign_target = canonical_sign_target(&url, path, query);
        let max_attempts = 3u32;
        let mut backoff_ms = 400u64;
        let call_deadline = Instant::now() + Duration::from_secs(18);

        for attempt in 1..=max_attempts {
            let ts = Utc::now().timestamp();
            let nonce = Uuid::new_v4().simple().to_string();
            let sig = sign_request(&self.node_secret, "GET", &sign_target, ts, &nonce, b"");

            let res = match self
                .http
                .get(&url)
                .header(HEADER_NODE_KEY, &self.node_key)
                .header(HEADER_TIMESTAMP, ts.to_string())
                .header(HEADER_NONCE, &nonce)
                .header(HEADER_SIGNATURE, sig)
                .send()
                .await
            {
                Ok(resp) => Self::handle_response(resp).await,
                Err(e) => Err(ControlPlaneError::Transport(e)),
            };

            match res {
                Ok(v) => return Ok(v),
                Err(e)
                    if attempt < max_attempts
                        && is_transient_control_plane_err(&e)
                        && Instant::now() + Duration::from_millis(backoff_ms) < call_deadline =>
                {
                    tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
                    backoff_ms = (backoff_ms * 2).min(2_000);
                }
                Err(e) => return Err(e),
            }
        }
        unreachable!()
    }

    async fn handle_response<Resp: DeserializeOwned>(
        resp: reqwest::Response,
    ) -> std::result::Result<Resp, ControlPlaneError> {
        let status = resp.status();
        let text = resp.text().await.unwrap_or_default();
        if status == StatusCode::CONFLICT {
            return Err(ControlPlaneError::FencingRejected(text));
        }
        if status == StatusCode::UNAUTHORIZED {
            return Err(ControlPlaneError::Unauthorized(text));
        }
        if !status.is_success() {
            return Err(ControlPlaneError::Http {
                status: status.as_u16(),
                body: text,
            });
        }
        // Never include raw response body on JSON decode failure: /bootstrap and /data-sources
        // contain plaintext node_secret and datasource passwords within the first 200 bytes.
        serde_json::from_str(&text).map_err(|e| ControlPlaneError::Http {
            status: status.as_u16(),
            body: format!("decode json error: {} (body_len={})", e, text.len()),
        })
    }

    pub async fn send_heartbeat(
        &self,
        req: &HeartbeatRequest,
    ) -> std::result::Result<HeartbeatResponse, ControlPlaneError> {
        let resp: HeartbeatResponse = self
            .post_signed_with_client(&self.http, "/api/v1/agent/heartbeat", req, 1, true)
            .await?;
        self.set_lease_ttl_secs(resp.lease_ttl_secs);
        Ok(resp)
    }

    /// Read-only connectivity & HMAC authentication check that NEVER mutates node state or claims commands.
    pub async fn ping(&self) -> std::result::Result<PingResponse, ControlPlaneError> {
        let resp: PingResponse = self.get_signed("/api/v1/agent/ping", "").await?;
        self.set_lease_ttl_secs(resp.lease_ttl_secs);
        Ok(resp)
    }

    /// Notifies the control plane of a planned maintenance / rolling restart window.
    pub async fn set_maintenance(
        &self,
        req: &NodeMaintenanceRequest,
    ) -> std::result::Result<NodeMaintenanceResponse, ControlPlaneError> {
        self.post_signed_with_client(&self.http, "/api/v1/agent/maintenance", req, 2, false)
            .await
    }

    pub async fn ack_command(
        &self,
        command_id: i64,
        req: &CommandAckRequest,
    ) -> std::result::Result<serde_json::Value, ControlPlaneError> {
        let path = format!("/api/v1/agent/commands/{}/ack", command_id);
        self.post_signed(&path, req, false).await
    }

    pub async fn fetch_bootstrap_typed(
        &self,
        task_id: i64,
        run_id: i64,
    ) -> std::result::Result<WorkerBootstrapPayload, ControlPlaneError> {
        let path = format!("/api/v1/agent/tasks/{}/bootstrap", task_id);
        let query = if run_id > 0 {
            format!("run_id={}", run_id)
        } else {
            String::new()
        };
        self.get_signed(&path, &query).await
    }

    pub async fn fetch_bootstrap(
        &self,
        task_id: i64,
        run_id: i64,
    ) -> Result<WorkerBootstrapPayload> {
        self.fetch_bootstrap_typed(task_id, run_id)
            .await
            .map_err(|e| anyhow!("fetch bootstrap failed: {}", e))
    }

    pub async fn fetch_data_source(&self, ds_id: i64) -> Result<DataSourceSpec> {
        let path = format!("/api/v1/agent/data-sources/{}", ds_id);
        self.get_signed(&path, "")
            .await
            .map_err(|e| anyhow!("fetch data_source failed: {}", e))
    }

    /// Deterministic 64-bit FNV-1a fingerprint over a table's saved column layout and PKs so a
    /// DROP + CREATE reuse of `schema_version = 1` with different columns never hits a stale cache.
    fn schema_layout_fingerprint(t: &rustcdc_protocol::TableCheckpointState) -> u64 {
        let mut hash: u64 = 0xcbf29ce484222325;
        let mix_bytes = |h: &mut u64, bytes: &[u8]| {
            for &b in bytes {
                *h ^= b as u64;
                *h = h.wrapping_mul(0x100000001b3);
            }
            *h ^= 0xff;
            *h = h.wrapping_mul(0x100000001b3);
        };
        if let Ok(raw) = serde_json::to_vec(&(&t.source_columns, &t.source_primary_keys)) {
            mix_bytes(&mut hash, &raw);
        }
        hash
    }

    /// Builds a compact checkpoint payload for wire upload without deep-cloning unchanged
    /// `source_columns` / `source_primary_keys`, while returning `(newly_sent_entries,
    /// active_table_cache_keys)` so cache updates and eviction of dropped tables happen ONLY
    /// after the HTTP POST succeeds and the server confirms support.
    fn compact_checkpoint_for_wire(
        &self,
        cp: &CheckpointState,
    ) -> (CheckpointState, Vec<(String, u64, u64)>, HashSet<String>) {
        let mut newly_sent: Vec<(String, u64, u64)> = Vec::new();
        let mut active_keys: HashSet<String> = HashSet::new();
        let allow_omit = self.server_supports_schema_merge.load(Ordering::Acquire);
        let guard = self
            .uploaded_schema_versions
            .lock()
            .unwrap_or_else(|e| e.into_inner());

        let mut compact_tables = |scope: &str,
                                  src_tables: &std::collections::BTreeMap<
            String,
            rustcdc_protocol::TableCheckpointState,
        >|
         -> std::collections::BTreeMap<String, rustcdc_protocol::TableCheckpointState> {
            let mut out = std::collections::BTreeMap::new();
            for (k, t) in src_tables {
                let cache_k = format!("{}::{}", scope, k);
                active_keys.insert(cache_k.clone());
                if t.source_columns.is_empty() || t.schema_version == 0 {
                    let mut cloned = t.clone();
                    cloned.schema_omitted = false;
                    out.insert(k.clone(), cloned);
                    continue;
                }
                let fp = Self::schema_layout_fingerprint(t);
                if allow_omit && guard.get(&cache_k) == Some(&(t.schema_version, fp)) {
                    out.insert(k.clone(), t.clone_omitting_schema());
                } else {
                    let mut cloned = t.clone();
                    cloned.schema_omitted = false;
                    out.insert(k.clone(), cloned);
                    newly_sent.push((cache_k, t.schema_version, fp));
                }
            }
            out
        };

        let tables = compact_tables("root", &cp.tables);
        let mut shards = std::collections::BTreeMap::new();
        for (sk, shard_cp) in &cp.shards {
            shards.insert(
                sk.clone(),
                CheckpointState {
                    task_id: shard_cp.task_id,
                    fencing_token: shard_cp.fencing_token,
                    phase: shard_cp.phase,
                    reset: shard_cp.reset,
                    binlog: shard_cp.binlog.clone(),
                    timestamp_filter_ms: shard_cp.timestamp_filter_ms,
                    pending_2pc_txns: shard_cp.pending_2pc_txns.clone(),
                    pending_2pc_target_pos: shard_cp.pending_2pc_target_pos.clone(),
                    pending_2pc_committed_any: shard_cp.pending_2pc_committed_any,
                    pending_2pc_committed_keys: shard_cp.pending_2pc_committed_keys.clone(),
                    pending_2pc_abort_txns: shard_cp.pending_2pc_abort_txns.clone(),
                    snapshot_pending_2pc_txns: shard_cp.snapshot_pending_2pc_txns.clone(),
                    source_offset: shard_cp.source_offset.clone(),
                    tables: compact_tables(sk, &shard_cp.tables),
                    shards: std::collections::BTreeMap::new(),
                    updated_at: shard_cp.updated_at,
                },
            );
        }
        let wire = CheckpointState {
            task_id: cp.task_id,
            fencing_token: cp.fencing_token,
            phase: cp.phase,
            reset: cp.reset,
            binlog: cp.binlog.clone(),
            timestamp_filter_ms: cp.timestamp_filter_ms,
            pending_2pc_txns: cp.pending_2pc_txns.clone(),
            pending_2pc_target_pos: cp.pending_2pc_target_pos.clone(),
            pending_2pc_committed_any: cp.pending_2pc_committed_any,
            pending_2pc_committed_keys: cp.pending_2pc_committed_keys.clone(),
            pending_2pc_abort_txns: cp.pending_2pc_abort_txns.clone(),
            snapshot_pending_2pc_txns: cp.snapshot_pending_2pc_txns.clone(),
            source_offset: cp.source_offset.clone(),
            tables,
            shards,
            updated_at: cp.updated_at,
        };
        (wire, newly_sent, active_keys)
    }

    fn record_uploaded_schema_versions(
        &self,
        newly_sent: Vec<(String, u64, u64)>,
        active_keys: &HashSet<String>,
    ) {
        let mut guard = self
            .uploaded_schema_versions
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        // Evict dropped tables immediately so a subsequent CREATE TABLE with the same name
        // and `schema_version = 1` never omits `source_columns`.
        guard.retain(|k, _| active_keys.contains(k));
        for (k, ver, fp) in newly_sent {
            guard.insert(k, (ver, fp));
        }
    }

    fn clear_uploaded_schema_versions(&self) {
        let mut guard = self
            .uploaded_schema_versions
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        guard.clear();
    }

    async fn post_checkpoint_payload(
        &self,
        cp: &CheckpointState,
    ) -> std::result::Result<(), ControlPlaneError> {
        let (wire, newly_sent, active_keys) = self.compact_checkpoint_for_wire(cp);
        let resp: serde_json::Value = self
            .post_signed_compressible("/api/v1/agent/checkpoint", &wire, false)
            .await?;
        let merge_supported = resp
            .get("schema_merge_supported")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        let resync_required = resp
            .get("schema_resync_required")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);

        if !merge_supported {
            self.server_supports_schema_merge
                .store(false, Ordering::Release);
            self.clear_uploaded_schema_versions();
            return Ok(());
        }

        self.server_supports_schema_merge
            .store(true, Ordering::Release);
        if resync_required {
            self.clear_uploaded_schema_versions();
            let (full_wire, full_sent, full_active) = self.compact_checkpoint_for_wire(cp);
            let _: serde_json::Value = self
                .post_signed_compressible("/api/v1/agent/checkpoint", &full_wire, false)
                .await?;
            self.record_uploaded_schema_versions(full_sent, &full_active);
        } else {
            self.record_uploaded_schema_versions(newly_sent, &active_keys);
        }
        Ok(())
    }

    pub async fn report_checkpoint(
        &self,
        cp: &CheckpointState,
    ) -> std::result::Result<(), ControlPlaneError> {
        if let Some((ref shard_key, ref agg)) = self.shard_aggregator {
            // Step 1: Merge this shard's latest checkpoint into shared state under brief lock.
            {
                let mut guard = agg.lock().await;
                guard.reset = false;
                if let Some(sk) = shard_key {
                    let mut child = cp.clone();
                    child.shards.clear();
                    child.reset = false;
                    guard.shards.insert(sk.clone(), child);
                    guard.updated_at = Utc::now();
                } else {
                    let preserved_shards = std::mem::take(&mut guard.shards);
                    *guard = cp.clone();
                    guard.reset = false;
                    guard.shards = preserved_shards;
                }
            }
            // Step 2: Serialize HTTP POST across shards so an older slow/retried request can NEVER
            // arrive after a newer shard report and roll back control-plane positions (CORE-P0-09).
            let _send_guard = self.shard_send_lock.lock().await;
            let merged = agg.lock().await.clone();
            return self.post_checkpoint_payload(&merged).await;
        }
        let _send_guard = self.shard_send_lock.lock().await;
        self.post_checkpoint_payload(cp).await
    }

    fn table_status_priority(item: &TableStatusReportItem) -> u8 {
        if item.last_error.is_some()
            || matches!(
                item.stage.as_str(),
                "failed" | "paused_error" | "recovering"
            )
        {
            0
        } else if matches!(item.stage.as_str(), "snapshotting" | "pending_snapshot") {
            1
        } else {
            2
        }
    }

    pub async fn report_status(
        &self,
        report: &TaskStatusReport,
    ) -> std::result::Result<(), ControlPlaneError> {
        if self.suppress_status_reports {
            return Ok(());
        }
        if self.suppress_pause_reports.load(Ordering::Acquire)
            && matches!(report.status.as_str(), "paused" | "recovering")
        {
            return Ok(());
        }
        // Only allowlisted active status reports renew the server-side task lease (CORE-P0-08).
        // Must stay aligned with server-side `agent_report_status` which renews leases for `starting`.
        let is_active = matches!(
            report.status.as_str(),
            "starting" | "running" | "running_snapshot" | "running_incremental"
        );
        // Delta table_statuses optimization: for large multi-table tasks (>10 tables), send only
        // changed tables on active periodic ticks and perform a full reconciliation every 60s
        // (or on terminal/phase reports), slashing DB lock time under 15+ whole-DB tasks.
        // Local incremental updates (<=10 tables) never reset the 60s full-reconciliation timer.
        let mut wire_report_opt: Option<TaskStatusReport> = None;
        let mut sent_full_reconcile = false;
        let mut truncated = false;
        if is_active && report.table_statuses.len() > 10 {
            let guard = self
                .last_table_status_state
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let (last_full_opt, prev_map, full_synced) = &*guard;
            let due_full = last_full_opt
                .map(|t| t.elapsed() >= Duration::from_secs(60))
                .unwrap_or(true);
            if !due_full {
                let delta: Vec<TableStatusReportItem> = report
                    .table_statuses
                    .iter()
                    .filter(|item| {
                        let k = (
                            item.source_db.to_ascii_lowercase(),
                            item.source_table.to_ascii_lowercase(),
                        );
                        prev_map.get(&k) != Some(*item)
                    })
                    .cloned()
                    .collect();
                let mut compact = report.clone();
                compact.table_statuses = delta;
                wire_report_opt = Some(compact);
            } else {
                sent_full_reconcile = true;
                if report.table_statuses.len() > MAX_TABLE_STATUSES_PER_REPORT {
                    // Paginate >5000-table full sweeps across consecutive ticks: exclude tables
                    // already synced unchanged in the current sweep so tail tables are never starved.
                    let mut remaining: Vec<TableStatusReportItem> = report
                        .table_statuses
                        .iter()
                        .filter(|item| {
                            let k = (
                                item.source_db.to_ascii_lowercase(),
                                item.source_table.to_ascii_lowercase(),
                            );
                            !full_synced.contains(&k) || prev_map.get(&k) != Some(*item)
                        })
                        .cloned()
                        .collect();
                    remaining.sort_by_key(|item| {
                        let k = (
                            item.source_db.to_ascii_lowercase(),
                            item.source_table.to_ascii_lowercase(),
                        );
                        let unchanged_in_cache = prev_map.get(&k) == Some(item);
                        (Self::table_status_priority(item), unchanged_in_cache)
                    });
                    if remaining.len() > MAX_TABLE_STATUSES_PER_REPORT {
                        warn!(
                            task_id = report.task_id,
                            total_tables = remaining.len(),
                            cap = MAX_TABLE_STATUSES_PER_REPORT,
                            "Paginating status report table_statuses to control-plane cap to preserve lease renewal"
                        );
                        remaining.truncate(MAX_TABLE_STATUSES_PER_REPORT);
                        truncated = true;
                    }
                    let mut paged = report.clone();
                    paged.table_statuses = remaining;
                    wire_report_opt = Some(paged);
                }
            }
        } else if !is_active && report.table_statuses.len() > 10 {
            sent_full_reconcile = true;
        }

        // Guard against >5000 table_statuses triggering control-plane 422 and blocking lease renewal.
        let current_len = wire_report_opt
            .as_ref()
            .map(|r| r.table_statuses.len())
            .unwrap_or(report.table_statuses.len());
        if current_len > MAX_TABLE_STATUSES_PER_REPORT {
            let mut capped = wire_report_opt.unwrap_or_else(|| report.clone());
            capped
                .table_statuses
                .sort_by_key(Self::table_status_priority);
            warn!(
                task_id = report.task_id,
                total_tables = current_len,
                cap = MAX_TABLE_STATUSES_PER_REPORT,
                "Truncating status report table_statuses to control-plane cap to preserve lease renewal"
            );
            capped.table_statuses.truncate(MAX_TABLE_STATUSES_PER_REPORT);
            wire_report_opt = Some(capped);
            truncated = true;
        }

        let payload_ref = wire_report_opt.as_ref().unwrap_or(report);
        let _: serde_json::Value = self
            .post_signed_compressible("/api/v1/agent/status", payload_ref, is_active)
            .await?;

        if !report.table_statuses.is_empty() {
            let mut guard = self
                .last_table_status_state
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            for item in &payload_ref.table_statuses {
                let k = (
                    item.source_db.to_ascii_lowercase(),
                    item.source_table.to_ascii_lowercase(),
                );
                guard.1.insert(k.clone(), item.clone());
                if sent_full_reconcile && truncated {
                    guard.2.insert(k);
                }
            }
            if sent_full_reconcile && !truncated {
                guard.0 = Some(Instant::now());
                guard.2.clear();
                let current_keys: HashSet<(String, String)> = report
                    .table_statuses
                    .iter()
                    .map(|item| {
                        (
                            item.source_db.to_ascii_lowercase(),
                            item.source_table.to_ascii_lowercase(),
                        )
                    })
                    .collect();
                guard.1.retain(|k, _| current_keys.contains(k));
            }
        }
        Ok(())
    }

    pub async fn report_ddl_audit(
        &self,
        report: &DdlAuditReport,
    ) -> std::result::Result<(), ControlPlaneError> {
        // Non-idempotent append-only audit log: send at most 1 attempt so timeout/5xx after
        // server commit never inserts duplicate audit rows.
        let _: serde_json::Value = self
            .post_signed_with_client(&self.http, "/api/v1/agent/ddl-audit", report, 1, false)
            .await?;
        Ok(())
    }

    pub async fn report_dirty_record(
        &self,
        report: &DirtyRecordReport,
    ) -> std::result::Result<(), ControlPlaneError> {
        // Non-idempotent append-only dirty record: send at most 1 attempt to prevent duplicate rows.
        let _: serde_json::Value = self
            .post_signed_with_client(
                &self.http,
                "/api/v1/agent/dirty-records",
                report,
                1,
                false,
            )
            .await?;
        Ok(())
    }

    pub async fn report_reconcile(
        &self,
        report: &ReconcileReportRequest,
    ) -> std::result::Result<(), ControlPlaneError> {
        let _: serde_json::Value = self
            .post_signed("/api/v1/agent/reconcile-report", report, false)
            .await?;
        Ok(())
    }

    pub async fn report_logs(
        &self,
        batch: &LogBatchRequest,
    ) -> std::result::Result<(), ControlPlaneError> {
        let _: serde_json::Value = self
            .post_signed_with_client(&self.log_http, "/api/v1/agent/logs", batch, 1, false)
            .await?;
        Ok(())
    }

    /// Best-effort single structured log push to DDP control plane (never aborts sync).
    pub async fn report_log_line(
        &self,
        task_id: i64,
        run_id: i64,
        fencing_token: i64,
        level: &str,
        message: impl Into<String>,
    ) {
        let batch = LogBatchRequest {
            task_id,
            run_id,
            fencing_token,
            entries: vec![LogEntryItem {
                level: level.to_string(),
                timestamp: Utc::now(),
                message: message.into(),
                fields: std::collections::BTreeMap::new(),
            }],
        };
        let _ = self.report_logs(&batch).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn non_lease_endpoints_never_renew_monotonic_lease_while_active_status_does() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            for _ in 0..3 {
                let (mut sock, _) = listener.accept().await.unwrap();
                let mut buf = [0u8; 4096];
                let _ = sock.read(&mut buf).await;
                let body = r#"{"ok":true}"#;
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                sock.write_all(resp.as_bytes()).await.unwrap();
                let _ = sock.shutdown().await;
            }
        });

        let client = ControlPlaneClient::new(
            format!("http://{}", addr),
            "node-k".into(),
            "node-s".into(),
        )
        .unwrap();
        client.set_lease_ttl_secs(20);
        let initial_mono = client.last_ok_mono_ms.load(Ordering::Acquire);
        tokio::time::sleep(Duration::from_millis(40)).await;

        // 1. `/logs` MUST NOT renew local lease
        client
            .report_logs(&LogBatchRequest {
                task_id: 1,
                run_id: 1,
                fencing_token: 1,
                entries: vec![],
            })
            .await
            .unwrap();
        assert_eq!(client.last_ok_mono_ms.load(Ordering::Acquire), initial_mono);

        // 2. `/checkpoint` MUST NOT renew local lease
        client
            .report_checkpoint(&CheckpointState::new(1, 1))
            .await
            .unwrap();
        assert_eq!(client.last_ok_mono_ms.load(Ordering::Acquire), initial_mono);

        // 3. Active `/status` MUST advance monotonic lease timestamp
        client
            .report_status(&TaskStatusReport {
                task_id: 1,
                run_id: 1,
                fencing_token: 1,
                worker_pid: None,
                status: "running_incremental".into(),
                rows_read: 0,
                rows_written: 0,
                bytes_written: 0,
                dirty_rows: 0,
                business_lag_ms: 0,
                transport_lag_ms: 0,
                backpressure_pct: 0.0,
                rss_mb: 0.0,
                error_summary: None,
                table_statuses: vec![],
                telemetry: None,
            })
            .await
            .unwrap();
        assert!(client.last_ok_mono_ms.load(Ordering::Acquire) > initial_mono);
        server.await.unwrap();
    }

    #[test]
    fn compact_checkpoint_omits_unchanged_schema_after_ack_and_resends_on_ddl_version_bump() {
        let client = ControlPlaneClient::new(
            "http://127.0.0.1:16002".into(),
            "nk".into(),
            "ns".into(),
        )
        .unwrap();

        let mut cp = CheckpointState::new(10, 1);
        cp.tables.insert(
            "app.orders".into(),
            rustcdc_protocol::TableCheckpointState {
                source_db: "app".into(),
                source_table: "orders".into(),
                target_db: "ods".into(),
                target_table: "orders".into(),
                schema_version: 1,
                source_columns: vec![rustcdc_protocol::SavedColumnSchema {
                    name: "id".into(),
                    data_type: "bigint".into(),
                    column_type: "bigint".into(),
                    nullable: false,
                    default_value: None,
                    is_primary_key: true,
                    pk_ordinal: 1,
                    auto_increment: true,
                    comment: None,
                    char_max_len: None,
                    numeric_precision: None,
                    numeric_scale: None,
                    datetime_precision: None,
                    is_unsigned: false,
                    is_generated: false,
                    is_virtual_generated: false,
                }],
                source_primary_keys: vec!["id".into()],
                ..Default::default()
            },
        );

        // 1st upload: sends full schema
        let (wire1, sent1, active1) = client.compact_checkpoint_for_wire(&cp);
        let t1 = wire1.tables.get("app.orders").unwrap();
        assert!(!t1.schema_omitted);
        assert_eq!(t1.source_columns.len(), 1);
        assert_eq!(sent1.len(), 1);

        // Before server confirms `schema_merge_supported`, MUST keep sending full schema
        client.record_uploaded_schema_versions(sent1.clone(), &active1);
        let (wire_unconfirmed, _, _) = client.compact_checkpoint_for_wire(&cp);
        assert!(!wire_unconfirmed.tables.get("app.orders").unwrap().schema_omitted);
        assert_eq!(wire_unconfirmed.tables.get("app.orders").unwrap().source_columns.len(), 1);

        // Once server confirms `schema_merge_supported`, 2nd upload omits unchanged schema
        client
            .server_supports_schema_merge
            .store(true, Ordering::Release);
        let (wire2, sent2, active2) = client.compact_checkpoint_for_wire(&cp);
        let t2 = wire2.tables.get("app.orders").unwrap();
        assert!(t2.schema_omitted);
        assert!(t2.source_columns.is_empty());
        assert!(sent2.is_empty());
        client.record_uploaded_schema_versions(sent2, &active2);

        // DROP TABLE removes table from checkpoint -> cache MUST evict it so a later
        // CREATE TABLE with the same name and `schema_version = 1` sends full schema!
        let dropped_table = cp.tables.remove("app.orders").unwrap();
        let (_wire_drop, sent_drop, active_drop) = client.compact_checkpoint_for_wire(&cp);
        client.record_uploaded_schema_versions(sent_drop, &active_drop);
        cp.tables.insert("app.orders".into(), dropped_table);
        let (wire_recreate, sent_recreate, active_recreate) = client.compact_checkpoint_for_wire(&cp);
        let tr = wire_recreate.tables.get("app.orders").unwrap();
        assert!(!tr.schema_omitted);
        assert_eq!(tr.source_columns.len(), 1);
        client.record_uploaded_schema_versions(sent_recreate, &active_recreate);

        // Same schema_version = 1 but different columns (DROP + CREATE within same flush interval)
        // MUST miss fingerprint cache and resend full columns
        cp.tables.get_mut("app.orders").unwrap().source_columns.push(
            rustcdc_protocol::SavedColumnSchema {
                name: "amount".into(),
                data_type: "bigint".into(),
                column_type: "bigint".into(),
                nullable: true,
                default_value: None,
                is_primary_key: false,
                pk_ordinal: 0,
                auto_increment: false,
                comment: None,
                char_max_len: None,
                numeric_precision: None,
                numeric_scale: None,
                datetime_precision: None,
                is_unsigned: false,
                is_generated: false,
                is_virtual_generated: false,
            },
        );
        let (wire_fp, sent_fp, active_fp) = client.compact_checkpoint_for_wire(&cp);
        let tfp = wire_fp.tables.get("app.orders").unwrap();
        assert!(!tfp.schema_omitted);
        assert_eq!(tfp.source_columns.len(), 2);
        client.record_uploaded_schema_versions(sent_fp, &active_fp);

        // After DDL bumps schema_version -> 2, next upload sends full schema again
        cp.tables.get_mut("app.orders").unwrap().schema_version = 2;
        let (wire3, sent3, _) = client.compact_checkpoint_for_wire(&cp);
        let t3 = wire3.tables.get("app.orders").unwrap();
        assert!(!t3.schema_omitted);
        assert_eq!(t3.source_columns.len(), 2);
        assert_eq!(sent3.len(), 1);
    }

    #[tokio::test]
    async fn large_checkpoint_uses_gzip_with_hmac_and_falls_back_on_legacy_422() {
        use flate2::read::GzDecoder;
        use std::io::Read;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let secret = "test-secret".to_string();
        let secret_srv = secret.clone();

        let server = tokio::spawn(async move {
            let mut seen_encodings: Vec<Option<String>> = Vec::new();
            for req_idx in 0..3 {
                let (mut sock, _) = listener.accept().await.unwrap();
                let mut buf = Vec::new();
                let mut tmp = [0u8; 8192];
                let mut header_end = None;
                let mut content_len = 0usize;
                loop {
                    let n = sock.read(&mut tmp).await.unwrap();
                    if n == 0 {
                        break;
                    }
                    buf.extend_from_slice(&tmp[..n]);
                    if header_end.is_none() {
                        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                            header_end = Some(pos + 4);
                            let hdr = String::from_utf8_lossy(&buf[..pos]);
                            for line in hdr.lines() {
                                if let Some((k, v)) = line.split_once(':') {
                                    if k.eq_ignore_ascii_case("content-length") {
                                        content_len = v.trim().parse().unwrap_or(0);
                                    }
                                }
                            }
                        }
                    }
                    if let Some(he) = header_end {
                        if buf.len() >= he + content_len {
                            break;
                        }
                    }
                }
                let he = header_end.unwrap();
                let hdr_str = String::from_utf8_lossy(&buf[..he]);
                let raw_body = &buf[he..he + content_len];
                let mut enc = None;
                let mut ts = 0i64;
                let mut nonce = String::new();
                let mut sig = String::new();
                for line in hdr_str.lines() {
                    if let Some((k, v)) = line.split_once(':') {
                        if k.eq_ignore_ascii_case("content-encoding") {
                            enc = Some(v.trim().to_ascii_lowercase());
                        } else if k.eq_ignore_ascii_case(HEADER_TIMESTAMP) {
                            ts = v.trim().parse().unwrap_or(0);
                        } else if k.eq_ignore_ascii_case(HEADER_NONCE) {
                            nonce = v.trim().to_string();
                        } else if k.eq_ignore_ascii_case(HEADER_SIGNATURE) {
                            sig = v.trim().to_string();
                        }
                    }
                }
                // Verify HMAC matches exact wire bytes (compressed or raw)
                let expected_sig = sign_request(
                    &secret_srv,
                    "POST",
                    "/api/v1/agent/checkpoint",
                    ts,
                    &nonce,
                    raw_body,
                );
                assert_eq!(sig, expected_sig, "HMAC mismatch on req {}", req_idx);

                if enc.as_deref() == Some("gzip") {
                    let mut dec = GzDecoder::new(raw_body);
                    let mut out = String::new();
                    dec.read_to_string(&mut out).unwrap();
                    assert!(out.len() > GZIP_COMPRESS_THRESHOLD_BYTES);
                    assert!(raw_body.len() < out.len() / 5);
                }
                seen_encodings.push(enc);

                // Req 0: accept gzip; Req 1: simulate legacy server returning 422 on gzip; Req 2: accept fallback raw
                let resp = if req_idx == 1 {
                    "HTTP/1.1 422 Unprocessable Entity\r\nContent-Type: application/json\r\nContent-Length: 16\r\nConnection: close\r\n\r\n{\"detail\":\"old\"}"
                } else {
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 31\r\nConnection: close\r\n\r\n{\"schema_merge_supported\":true}"
                };
                sock.write_all(resp.as_bytes()).await.unwrap();
            }
            seen_encodings
        });

        let client = ControlPlaneClient::new(
            format!("http://127.0.0.1:{}", port),
            "node-k".into(),
            secret,
        )
        .unwrap();
        let big_payload = serde_json::json!({
            "task_id": 3,
            "pad": "a".repeat(120_000),
        });
        let _: serde_json::Value = client
            .post_signed_compressible("/api/v1/agent/checkpoint", &big_payload, false)
            .await
            .unwrap();
        let _: serde_json::Value = client
            .post_signed_compressible("/api/v1/agent/checkpoint", &big_payload, false)
            .await
            .unwrap();

        let encodings = server.await.unwrap();
        assert_eq!(
            encodings,
            vec![Some("gzip".to_string()), Some("gzip".to_string()), None]
        );
        let msg = client.local_lease_expired_message("test context");
        assert!(msg.contains("FENCING_CONFLICT"));
        assert!(msg.contains("[LOCAL_LEASE_EXPIRED]"));
    }

    #[tokio::test]
    async fn review2_status_report_over_5000_tables_drains_remaining_without_starvation() {
        use flate2::read::GzDecoder;
        use std::io::Read;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let mut seen_tables: HashSet<String> = HashSet::new();
            let mut counts: Vec<usize> = Vec::new();
            for _ in 0..3 {
                let (mut sock, _) = listener.accept().await.unwrap();
                let mut buf = Vec::new();
                let mut tmp = [0u8; 8192];
                let mut header_end = None;
                let mut content_len = 0usize;
                loop {
                    let n = sock.read(&mut tmp).await.unwrap();
                    if n == 0 {
                        break;
                    }
                    buf.extend_from_slice(&tmp[..n]);
                    if header_end.is_none() {
                        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                            header_end = Some(pos + 4);
                            let hdr = String::from_utf8_lossy(&buf[..pos]);
                            for line in hdr.lines() {
                                if let Some((k, v)) = line.split_once(':') {
                                    if k.eq_ignore_ascii_case("content-length") {
                                        content_len = v.trim().parse().unwrap_or(0);
                                    }
                                }
                            }
                        }
                    }
                    if let Some(he) = header_end {
                        if buf.len() >= he + content_len {
                            break;
                        }
                    }
                }
                let he = header_end.unwrap();
                let hdr_str = String::from_utf8_lossy(&buf[..he]);
                let is_gzip = hdr_str.lines().any(|l| {
                    l.to_ascii_lowercase().starts_with("content-encoding:")
                        && l.to_ascii_lowercase().contains("gzip")
                });
                let raw_body = &buf[he..he + content_len];
                let parsed: TaskStatusReport = if is_gzip {
                    let mut dec = GzDecoder::new(raw_body);
                    let mut out = String::new();
                    dec.read_to_string(&mut out).unwrap();
                    serde_json::from_str(&out).unwrap()
                } else {
                    serde_json::from_slice(raw_body).unwrap()
                };
                counts.push(parsed.table_statuses.len());
                for item in parsed.table_statuses {
                    seen_tables.insert(item.source_table);
                }
                let resp = "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 11\r\nConnection: close\r\n\r\n{\"ok\":true}";
                sock.write_all(resp.as_bytes()).await.unwrap();
            }
            (counts, seen_tables.len())
        });

        let client =
            ControlPlaneClient::new(format!("http://{}", addr), "k".into(), "s".into()).unwrap();
        let items: Vec<TableStatusReportItem> = (0..5010)
            .map(|i| TableStatusReportItem {
                source_db: "app".into(),
                source_table: format!("t_{:04}", i),
                target_db: "ods".into(),
                target_table: format!("t_{:04}", i),
                stage: "streaming".into(),
                snapshot_total_rows: 10,
                snapshot_done_rows: 10,
                snapshot_total_bytes: 100,
                snapshot_done_bytes: 100,
                snapshot_eta_secs: None,
                inc_rows: 1,
                last_event_at: None,
                last_error: None,
            })
            .collect();
        let rep = TaskStatusReport {
            task_id: 19,
            run_id: 19,
            fencing_token: 1,
            worker_pid: None,
            status: "running_incremental".into(),
            rows_read: 0,
            rows_written: 0,
            bytes_written: 0,
            dirty_rows: 0,
            business_lag_ms: 0,
            transport_lag_ms: 0,
            backpressure_pct: 0.0,
            rss_mb: 0.0,
            error_summary: None,
            table_statuses: items,
            telemetry: None,
        };

        // Tick 1: first 5000 tables; Tick 2: remaining 10 tables; Tick 3: delta mode = 0 tables
        client.report_status(&rep).await.unwrap();
        client.report_status(&rep).await.unwrap();
        client.report_status(&rep).await.unwrap();

        let (counts, unique_seen) = server.await.unwrap();
        assert_eq!(counts, vec![5000, 10, 0]);
        assert_eq!(
            unique_seen, 5010,
            "all 5010 tables must be reported without starving tail tables"
        );
    }

    #[tokio::test]
    async fn starting_status_report_renews_local_lease() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 4096];
            let _ = sock.read(&mut buf).await;
            let resp = "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 11\r\nConnection: close\r\n\r\n{\"ok\":true}";
            sock.write_all(resp.as_bytes()).await.unwrap();
        });

        let client = ControlPlaneClient::new(format!("http://{}", addr), "k".into(), "s".into())
            .unwrap();
        // Simulate time elapsed since creation (> lease_ttl) so only an active status renewal keeps lease valid
        client
            .last_ok_mono_ms
            .store(0, std::sync::atomic::Ordering::Release);
        let rep = TaskStatusReport {
            task_id: 21,
            run_id: 21,
            fencing_token: 1,
            worker_pid: None,
            status: "starting".into(),
            rows_read: 0,
            rows_written: 0,
            bytes_written: 0,
            dirty_rows: 0,
            business_lag_ms: 0,
            transport_lag_ms: 0,
            backpressure_pct: 0.0,
            rss_mb: 0.0,
            error_summary: None,
            table_statuses: vec![],
            telemetry: None,
        };
        client.report_status(&rep).await.unwrap();
        server.await.unwrap();
        assert!(
            client
                .last_ok_mono_ms
                .load(std::sync::atomic::Ordering::Acquire)
                > 0,
            "HTTP 200 for status='starting' must renew local lease timestamp"
        );
    }
}
