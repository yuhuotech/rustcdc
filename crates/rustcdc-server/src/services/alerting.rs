use crate::crypto::CryptoService;
use crate::db::{iso_before_secs, now_iso, MetaDb};
use crate::services::http_guard::{
    notify_semaphore, sanitize_upstream_body, shared_http_client, validate_outbound_host_port,
    validate_outbound_url,
};
use anyhow::{anyhow, Result};
use chrono::Utc;
use lettre::{
    message::header::ContentType, transport::smtp::authentication::Credentials, AsyncSmtpTransport,
    AsyncTransport, Message, Tokio1Executor,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

pub const DEFAULT_REALTIME_RULE_NAME: &str = "RustCDC 实时同步默认告警规则";
pub const DEFAULT_OFFLINE_RULE_NAME: &str = "RustCDC 离线同步默认告警规则";

pub const BACKPRESSURE_WARN_THRESHOLD_PCT: f64 = 60.0;
pub const BACKPRESSURE_HIGH_THRESHOLD_PCT: f64 = 85.0;
pub const BACKPRESSURE_HIGH_HYSTERESIS_PCT: f64 = 70.0;
pub const BACKPRESSURE_RECOVERY_PCT: f64 = 40.0;
pub const BACKPRESSURE_WARN_SUSTAINED_SECS: u64 = 180;
pub const BACKPRESSURE_HIGH_SUSTAINED_SECS: u64 = 120;
pub const BACKPRESSURE_MIN_SAMPLES: u32 = 6;
pub const BACKPRESSURE_MAX_GAP_SECS: f64 = 90.0;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BackpressureAlertLevel {
    Warn,
    High,
}

#[derive(Debug, Clone, Copy)]
struct BackpressureStreak {
    warn_since: f64,
    warn_samples: u32,
    high_since: Option<f64>,
    high_samples: u32,
    last_ts: f64,
}

/// Tracks sustained worker backpressure across consecutive status reports with hysteresis,
/// minimum sample count, and gap/non-running resets so transient bursts never false-alarm.
#[derive(Clone, Default)]
pub struct TaskBackpressureTracker {
    state: Arc<Mutex<HashMap<i64, BackpressureStreak>>>,
}

impl TaskBackpressureTracker {
    pub fn reset(&self, task_id: Option<i64>) {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        match task_id {
            Some(tid) => {
                guard.remove(&tid);
            }
            None => guard.clear(),
        }
    }

    pub fn record(
        &self,
        task_id: i64,
        backpressure_pct: f64,
        active: bool,
        warn_threshold_pct: f64,
        high_threshold_pct: f64,
    ) -> (Option<BackpressureAlertLevel>, f64, u32) {
        let now_ts = Utc::now().timestamp_millis() as f64 / 1000.0;
        self.record_at(
            task_id,
            backpressure_pct,
            active,
            now_ts,
            warn_threshold_pct,
            high_threshold_pct,
        )
    }

    pub fn record_at(
        &self,
        task_id: i64,
        backpressure_pct: f64,
        active: bool,
        now_ts: f64,
        warn_threshold_pct: f64,
        high_threshold_pct: f64,
    ) -> (Option<BackpressureAlertLevel>, f64, u32) {
        let eff_warn = warn_threshold_pct.max(1.0);
        let eff_high = high_threshold_pct.max(eff_warn);
        let eff_recovery = BACKPRESSURE_RECOVERY_PCT.min(eff_warn);
        let eff_high_hysteresis = BACKPRESSURE_HIGH_HYSTERESIS_PCT
            .max(eff_warn)
            .min(eff_high);

        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if !active || !backpressure_pct.is_finite() || backpressure_pct < eff_recovery {
            guard.remove(&task_id);
            return (None, 0.0, 0);
        }

        let mut prev = guard.get(&task_id).copied();
        if let Some(p) = prev {
            let dt = now_ts - p.last_ts;
            if !(0.0..=BACKPRESSURE_MAX_GAP_SECS).contains(&dt) {
                prev = None;
            }
        }

        if backpressure_pct < eff_warn {
            if let Some(p) = prev {
                guard.insert(
                    task_id,
                    BackpressureStreak {
                        warn_since: p.warn_since,
                        warn_samples: p.warn_samples,
                        high_since: None,
                        high_samples: 0,
                        last_ts: now_ts,
                    },
                );
                return (None, (now_ts - p.warn_since).max(0.0), p.warn_samples);
            }
            guard.remove(&task_id);
            return (None, 0.0, 0);
        }

        let (warn_since, warn_samples) = match prev {
            Some(p) => (p.warn_since, p.warn_samples.saturating_add(1)),
            None => (now_ts, 1),
        };
        let (high_since, high_samples) = if backpressure_pct >= eff_high {
            match prev.and_then(|p| p.high_since.map(|hs| (hs, p.high_samples))) {
                Some((hs, hc)) => (Some(hs), hc.saturating_add(1)),
                None => (Some(now_ts), 1),
            }
        } else if backpressure_pct >= eff_high_hysteresis {
            match prev.and_then(|p| p.high_since.map(|hs| (hs, p.high_samples))) {
                Some((hs, hc)) => (Some(hs), hc),
                None => (None, 0),
            }
        } else {
            (None, 0)
        };

        if guard.len() > 2048 && !guard.contains_key(&task_id) {
            // Evict expired streaks instead of wiping active trackers across large clusters.
            guard.retain(|_, v| now_ts - v.last_ts <= BACKPRESSURE_MAX_GAP_SECS);
            if guard.len() > 4096 {
                if let Some(oldest_k) = guard
                    .iter()
                    .min_by(|a, b| a.1.last_ts.total_cmp(&b.1.last_ts))
                    .map(|(k, _)| *k)
                {
                    guard.remove(&oldest_k);
                }
            }
        }
        guard.insert(
            task_id,
            BackpressureStreak {
                warn_since,
                warn_samples,
                high_since,
                high_samples,
                last_ts: now_ts,
            },
        );

        if backpressure_pct >= eff_high {
            if let Some(hs) = high_since {
                let high_dur = (now_ts - hs).max(0.0);
                if high_dur >= BACKPRESSURE_HIGH_SUSTAINED_SECS as f64
                    && high_samples >= BACKPRESSURE_MIN_SAMPLES
                {
                    return (Some(BackpressureAlertLevel::High), high_dur, high_samples);
                }
            }
        }

        let warn_dur = (now_ts - warn_since).max(0.0);
        if warn_dur >= BACKPRESSURE_WARN_SUSTAINED_SECS as f64
            && warn_samples >= BACKPRESSURE_MIN_SAMPLES
        {
            return (Some(BackpressureAlertLevel::Warn), warn_dur, warn_samples);
        }

        (None, warn_dur, warn_samples)
    }
}

type CpuWindowMap = HashMap<i64, (Instant, Instant, u32)>;

/// Tracks sustained high CPU across consecutive heartbeats to suppress transient single-sample spikes.
#[derive(Clone, Default)]
pub struct NodeCpuTracker {
    state: Arc<Mutex<CpuWindowMap>>,
}

impl NodeCpuTracker {
    /// Returns `(should_alert, sustained_secs, samples)` when CPU stays >= threshold for >= sustained_secs & min_samples.
    pub fn record(
        &self,
        node_id: i64,
        cpu_pct: f64,
        threshold_pct: f64,
        sustained_secs: u64,
        min_samples: u32,
    ) -> (bool, u64, u32) {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if !cpu_pct.is_finite() || cpu_pct < threshold_pct {
            guard.remove(&node_id);
            return (false, 0, 0);
        }
        let now = Instant::now();
        let (since, samples) = match guard.get(&node_id).copied() {
            Some((s, last, cnt)) if now.duration_since(last).as_secs() <= 90 => (s, cnt + 1),
            _ => (now, 1),
        };
        guard.insert(node_id, (since, now, samples));
        let dur = now.duration_since(since).as_secs();
        (dur >= sustained_secs && samples >= min_samples, dur, samples)
    }
}

/// Resolves enabled threshold value for a metric code from project/global alert rules.
pub async fn resolve_rule_threshold(
    db: &MetaDb,
    project_id: Option<i64>,
    scope: &str,
    code: &str,
    default_val: f64,
) -> (bool, f64, i64) {
    let all_rules = match project_id {
        Some(pid) => db
            .fetch_all(
                "SELECT id, project_id, enabled, metrics_config_json, cooldown_secs FROM alert_rules \
                 WHERE (scope = ? OR scope = 'all') AND (project_id = ? OR project_id IS NULL) \
                 ORDER BY CASE WHEN project_id IS NULL THEN 1 ELSE 0 END ASC, id ASC",
                vec![scope.into(), pid.into()],
            )
            .await
            .unwrap_or_default(),
        None => db
            .fetch_all(
                "SELECT id, project_id, enabled, metrics_config_json, cooldown_secs FROM alert_rules \
                 WHERE (scope = ? OR scope = 'all') AND project_id IS NULL \
                 ORDER BY id ASC",
                vec![scope.into()],
            )
            .await
            .unwrap_or_default(),
    };
    if all_rules.is_empty() {
        return (true, default_val, 300);
    }
    let enabled_rules: Vec<_> = all_rules
        .into_iter()
        .filter(|r| r.get_bool("enabled").unwrap_or(false))
        .collect();
    if enabled_rules.is_empty() {
        return (false, default_val, 300);
    }
    let mut fallback: Option<(f64, i64)> = None;
    let mut explicitly_disabled: Option<(f64, i64)> = None;
    let mut project_explicitly_disabled: Option<(f64, i64)> = None;
    for row in enabled_rules {
        let is_project_rule = row.get_opt_i64("project_id").ok().flatten().is_some();
        // Once project-scoped rules explicitly disabled `code`, do not fall through to global rules.
        if !is_project_rule {
            if let Some((val, cd)) = project_explicitly_disabled {
                return (false, val, cd);
            }
        }
        let cooldown = row.get_i64("cooldown_secs").unwrap_or(300);
        if let Ok(items) = serde_json::from_str::<Vec<MetricThresholdItem>>(
            &row.get_str("metrics_config_json").unwrap_or_default(),
        ) {
            if let Some(m) = items.into_iter().find(|i| i.code == code) {
                if m.enabled {
                    return (true, m.threshold, cooldown);
                }
                if is_project_rule && project_explicitly_disabled.is_none() {
                    project_explicitly_disabled = Some((m.threshold, cooldown));
                }
                if explicitly_disabled.is_none() {
                    explicitly_disabled = Some((m.threshold, cooldown));
                }
                continue;
            }
        }
        if fallback.is_none() {
            fallback = Some((default_val, cooldown));
        }
    }
    if let Some((val, cd)) = project_explicitly_disabled.or(explicitly_disabled) {
        return (false, val, cd);
    }
    if let Some((val, cd)) = fallback {
        return (true, val, cd);
    }
    (false, default_val, 300)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MetricThresholdItem {
    pub code: String,
    pub label: String,
    pub threshold: f64,
    pub unit: String,
    pub enabled: bool,
}

pub fn default_realtime_thresholds() -> Vec<MetricThresholdItem> {
    vec![
        MetricThresholdItem { code: "restart_burst".into(), label: "每10分钟内累计重启次数超过阈值".into(), threshold: 1.0, unit: "次/10min".into(), enabled: true },
        MetricThresholdItem { code: "business_lag".into(), label: "作业业务延迟超过阈值".into(), threshold: 600.0, unit: "秒".into(), enabled: true },
        MetricThresholdItem { code: "transport_lag".into(), label: "作业传输延迟超过阈值".into(), threshold: 600.0, unit: "秒".into(), enabled: true },
        MetricThresholdItem { code: "schedule_no_resource".into(), label: "作业调度失败（执行节点资源不足）".into(), threshold: 1.0, unit: "次".into(), enabled: true },
        MetricThresholdItem { code: "task_failed".into(), label: "任务运行失败".into(), threshold: 1.0, unit: "次".into(), enabled: true },
        MetricThresholdItem { code: "backpressure_high".into(), label: "Worker 背压持续严重(>=85%持续2分钟)".into(), threshold: 85.0, unit: "%".into(), enabled: true },
        MetricThresholdItem { code: "node_cpu_high".into(), label: "执行节点 CPU 持续高负载".into(), threshold: 90.0, unit: "%".into(), enabled: true },
        MetricThresholdItem { code: "write_error".into(), label: "目标端写入异常".into(), threshold: 1.0, unit: "次".into(), enabled: true },
        MetricThresholdItem { code: "worker_crash".into(), label: "Worker 子进程异常退出".into(), threshold: 1.0, unit: "次".into(), enabled: true },
        MetricThresholdItem { code: "worker_memory_high".into(), label: "Worker 内存占用过高".into(), threshold: 90.0, unit: "%".into(), enabled: true },
        MetricThresholdItem { code: "backpressure_warn".into(), label: "Worker 背压持续较高(>=60%持续3分钟)".into(), threshold: 60.0, unit: "%".into(), enabled: true },
        MetricThresholdItem { code: "node_offline".into(), label: "执行节点心跳超时失联".into(), threshold: 75.0, unit: "秒".into(), enabled: true },
    ]
}

pub fn default_offline_thresholds() -> Vec<MetricThresholdItem> {
    vec![
        MetricThresholdItem { code: "task_failed".into(), label: "离线任务运行失败".into(), threshold: 1.0, unit: "次".into(), enabled: true },
        MetricThresholdItem { code: "reconcile_diff".into(), label: "数据对账存在差异".into(), threshold: 1.0, unit: "表".into(), enabled: true },
        MetricThresholdItem { code: "dirty_threshold_exceeded".into(), label: "脏数据超过阈值触发熔断".into(), threshold: 1.0, unit: "次".into(), enabled: true },
        MetricThresholdItem { code: "write_error".into(), label: "目标端写入异常/脏数据".into(), threshold: 1.0, unit: "次".into(), enabled: true },
    ]
}

pub async fn ensure_default_alert_rules(db: &MetaDb, project_id: Option<i64>) -> Result<()> {
    let now = now_iso();
    for (name, scope, metrics) in [
        (
            DEFAULT_REALTIME_RULE_NAME,
            "realtime",
            serde_json::to_string(&default_realtime_thresholds())?,
        ),
        (
            DEFAULT_OFFLINE_RULE_NAME,
            "offline",
            serde_json::to_string(&default_offline_thresholds())?,
        ),
    ] {
        let existing = match project_id {
            Some(pid) => {
                db.fetch_optional(
                    "SELECT id FROM alert_rules WHERE project_id = ? AND name = ?",
                    vec![pid.into(), name.into()],
                )
                .await?
            }
            None => {
                db.fetch_optional(
                    "SELECT id FROM alert_rules WHERE project_id IS NULL AND name = ?",
                    vec![name.into()],
                )
                .await?
            }
        };
        if existing.is_none() {
            db.execute(
                "INSERT INTO alert_rules (project_id, name, scope, enabled, metrics_config_json, channel_ids_json, cooldown_secs, notify_on_recovery, is_default, created_at, updated_at) \
                 VALUES (?, ?, ?, 1, ?, '[]', 300, 1, 1, ?, ?)",
                vec![
                    project_id.into(),
                    name.into(),
                    scope.into(),
                    metrics.into(),
                    now.clone().into(),
                    now.clone().into(),
                ],
            )
            .await?;
        }
    }
    Ok(())
}

pub fn alert_group_key(event_type: &str, scope: &str, target_id: i64) -> String {
    alert_group_key_with_payload(event_type, scope, target_id, None)
}

/// Computes a collision-free incident group key for alert/recovery pairs.
/// For `write_error` / `table_recovery` events carrying `payload.isolated_table`, isolates
/// incidents per `(scope, task_id, isolated_table)` (clamped to <= 128 bytes with a SHA-256
/// suffix) so multiple isolated tables in one task alert and recover independently.
pub fn alert_group_key_with_payload(
    event_type: &str,
    scope: &str,
    target_id: i64,
    payload: Option<&Value>,
) -> String {
    if matches!(event_type, "write_error" | "table_recovery") {
        if let Some(iso_tbl) = payload
            .and_then(|p| p.get("isolated_table"))
            .and_then(|v| v.as_str())
            .map(|s| s.trim().to_ascii_lowercase())
            .filter(|s| !s.is_empty())
        {
            let prefix = format!("{}:{}:tbl:", scope, target_id);
            let raw = format!("{}{}", prefix, iso_tbl);
            if raw.len() <= 128 {
                return raw;
            }
            let digest = hex::encode(Sha256::digest(iso_tbl.as_bytes()));
            let short_digest = &digest[..16];
            let budget = 128usize.saturating_sub(prefix.len() + 1 + short_digest.len());
            let mut end = budget.min(iso_tbl.len());
            while end > 0 && !iso_tbl.is_char_boundary(end) {
                end -= 1;
            }
            return format!("{}{}_{}", prefix, &iso_tbl[..end], short_digest);
        }
    }
    match event_type {
        "node_cpu_high" | "node_cpu_recovery" => format!("node_cpu:{}", target_id),
        "node_offline" | "node_recovery" => format!("node_offline:{}", target_id),
        "business_lag" | "business_lag_recovery" | "lag_recovery" => {
            format!("{}:{}:business_lag", scope, target_id)
        }
        "transport_lag" | "transport_lag_recovery" => {
            format!("{}:{}:transport_lag", scope, target_id)
        }
        "backpressure_high" | "backpressure_warn" | "backpressure_recovery" => {
            format!("{}:{}:backpressure", scope, target_id)
        }
        "reconcile_diff" => format!("{}:{}:reconcile", scope, target_id),
        "write_error" | "table_recovery" => format!("{}:{}:write_error", scope, target_id),
        "dirty_threshold_exceeded" | "dirty_recovery" => format!("{}:{}:dirty", scope, target_id),
        "schedule_no_resource" => format!("{}:{}:schedule", scope, target_id),
        "worker_memory_high" | "worker_memory_recovery" => {
            format!("{}:{}:memory", scope, target_id)
        }
        _ => format!("{}:{}:task", scope, target_id),
    }
}

fn severity_rank(sev: &str) -> u8 {
    match sev.to_ascii_lowercase().as_str() {
        "critical" => 3,
        "warning" => 2,
        _ => 1,
    }
}

fn matching_rule_event_codes(event_type: &str) -> &'static [&'static str] {
    match event_type {
        "lag_recovery" | "business_lag_recovery" => &["business_lag"],
        "transport_lag_recovery" => &["transport_lag"],
        "backpressure_recovery" => &["backpressure_high", "backpressure_warn"],
        "worker_memory_recovery" => &["worker_memory_high"],
        "node_recovery" => &["node_offline"],
        "node_cpu_recovery" => &["node_cpu_high"],
        "table_recovery" => &["write_error"],
        "dirty_recovery" => &["dirty_threshold_exceeded"],
        _ => &[],
    }
}

/// Evaluates whether an alert event is enabled by matching rules and returns the primary matching rule ID.
async fn evaluate_alert_rules_enabled(
    db: &MetaDb,
    project_id: Option<i64>,
    scope: &str,
    event_type: &str,
) -> Result<(bool, Option<i64>)> {
    let rules = match project_id {
        Some(pid) => {
            db.fetch_all(
                "SELECT id, project_id, enabled, metrics_config_json FROM alert_rules \
                 WHERE (scope = ? OR scope = 'all') AND (project_id = ? OR project_id IS NULL) \
                 ORDER BY CASE WHEN project_id IS NULL THEN 1 ELSE 0 END ASC, id ASC",
                vec![scope.into(), pid.into()],
            )
            .await?
        }
        None => {
            db.fetch_all(
                "SELECT id, project_id, enabled, metrics_config_json FROM alert_rules \
                 WHERE (scope = ? OR scope = 'all') AND project_id IS NULL \
                 ORDER BY id ASC",
                vec![scope.into()],
            )
            .await?
        }
    };
    if rules.is_empty() {
        return Ok((true, None));
    }
    let enabled_rules: Vec<_> = rules
        .into_iter()
        .filter(|r| r.get_bool("enabled").unwrap_or(false))
        .collect();
    if enabled_rules.is_empty() {
        return Ok((false, None));
    }
    let mut fallback_rule_id: Option<i64> = None;
    let mut explicitly_disabled = false;
    let mut project_explicitly_disabled = false;
    for r in enabled_rules {
        let is_project_rule = r.get_opt_i64("project_id").ok().flatten().is_some();
        if !is_project_rule && project_explicitly_disabled {
            return Ok((false, None));
        }
        let rid = r.get_i64("id").ok();
        let metrics_raw = r.get_str("metrics_config_json").unwrap_or_default();
        if let Ok(items) = serde_json::from_str::<Vec<MetricThresholdItem>>(&metrics_raw) {
            if let Some(item) = items.into_iter().find(|i| i.code == event_type) {
                if item.enabled {
                    return Ok((true, rid));
                }
                if is_project_rule {
                    project_explicitly_disabled = true;
                }
                explicitly_disabled = true;
                continue;
            }
        }
        if fallback_rule_id.is_none() {
            fallback_rule_id = rid;
        }
    }
    if project_explicitly_disabled || explicitly_disabled {
        return Ok((false, None));
    }
    match fallback_rule_id {
        Some(rid) => Ok((true, Some(rid))),
        None => Ok((false, None)),
    }
}

#[derive(Debug, Clone)]
pub struct AlertEmitInput {
    pub project_id: Option<i64>,
    pub task_id: Option<i64>,
    pub node_id: Option<i64>,
    pub scope: String, // "realtime" | "offline" | "node"
    pub event_type: String,
    pub severity: String, // "critical" | "warning" | "info"
    pub title: String,
    pub message: String,
    pub payload: Value,
    pub cooldown_secs: i64,
}

/// Evaluates cooldown / active incident state, persists incident, and dispatches notifications to matching channels.
pub async fn emit_alert(
    db: &MetaDb,
    crypto: &CryptoService,
    input: AlertEmitInput,
) -> Result<Option<i64>> {
    let (allowed, rule_id) =
        evaluate_alert_rules_enabled(db, input.project_id, &input.scope, &input.event_type).await?;
    if !allowed {
        return Ok(None);
    }

    let target_id = input.task_id.or(input.node_id).unwrap_or(0);
    let group_key =
        alert_group_key_with_payload(&input.event_type, &input.scope, target_id, Some(&input.payload));
    let now = now_iso();

    // Check active firing or silenced incident with same group_key
    let existing = db
        .fetch_optional(
            "SELECT id, status, severity, last_notified_at, silenced_until FROM alert_incidents \
             WHERE group_key = ? AND status IN ('firing', 'silenced') ORDER BY id DESC LIMIT 1",
            vec![group_key.clone().into()],
        )
        .await?;

    if let Some(row) = existing {
        let inc_id = row.get_i64("id")?;
        let status = row.get_str("status")?;
        let existing_sev = row.get_str("severity").unwrap_or_default();
        let is_escalation = severity_rank(&input.severity) > severity_rank(&existing_sev);
        if status == "silenced" {
            if let Some(until) = row.get_opt_str("silenced_until")? {
                if until > now {
                    return Ok(Some(inc_id));
                }
            }
        }
        // Severity escalation (e.g. backpressure_warn -> backpressure_high) bypasses cooldown
        // so critical alerts are never swallowed by a prior warning's cooldown window.
        if !is_escalation && input.cooldown_secs > 0 {
            if let Some(last) = row.get_opt_str("last_notified_at")? {
                let cutoff = iso_before_secs(input.cooldown_secs);
                if last >= cutoff {
                    return Ok(Some(inc_id));
                }
            }
        }
        // Update firing incident (including event_type/severity) and re-notify
        db.execute(
            "UPDATE alert_incidents SET status = 'firing', silenced_until = NULL, event_type = ?, severity = ?, title = ?, message = ?, payload_json = ?, last_notified_at = ? WHERE id = ?",
            vec![
                input.event_type.clone().into(),
                input.severity.clone().into(),
                input.title.clone().into(),
                input.message.clone().into(),
                serde_json::to_string(&input.payload)?.into(),
                now.into(),
                inc_id.into(),
            ],
        )
        .await?;
        dispatch_notifications(
            db,
            crypto,
            input.project_id,
            &input.scope,
            &input.event_type,
            &input.severity,
            &input.title,
            &input.message,
            false,
        )
        .await;
        return Ok(Some(inc_id));
    }

    let inc_id = db
        .insert_returning_id(
            "INSERT INTO alert_incidents (rule_id, group_key, project_id, task_id, node_id, event_type, severity, status, title, message, payload_json, fired_at, last_notified_at) \
             VALUES (?, ?, ?, ?, ?, ?, ?, 'firing', ?, ?, ?, ?, ?)",
            vec![
                rule_id.into(),
                group_key.into(),
                input.project_id.into(),
                input.task_id.into(),
                input.node_id.into(),
                input.event_type.clone().into(),
                input.severity.clone().into(),
                input.title.clone().into(),
                input.message.clone().into(),
                serde_json::to_string(&input.payload)?.into(),
                now.clone().into(),
                now.into(),
            ],
        )
        .await?;

    dispatch_notifications(
        db,
        crypto,
        input.project_id,
        &input.scope,
        &input.event_type,
        &input.severity,
        &input.title,
        &input.message,
        false,
    )
    .await;

    Ok(Some(inc_id))
}

/// Emits a per-table critical isolation alert under `write_error` (already bound to all
/// existing realtime alert rules) with an `isolated_table` payload key so each isolated
/// table alerts and recovers independently without suppressing sibling tables.
#[allow(clippy::too_many_arguments)]
pub async fn emit_table_isolated_alert(
    db: &MetaDb,
    crypto: &CryptoService,
    project_id: Option<i64>,
    task_id: i64,
    node_id: Option<i64>,
    scope: &str,
    source_db: &str,
    source_table: &str,
    title: String,
    message: String,
    extra: Option<Value>,
    cooldown_secs: i64,
) -> Result<Option<i64>> {
    let table_key = format!("{}.{}", source_db, source_table)
        .trim()
        .to_ascii_lowercase();
    let mut payload_map = match extra {
        Some(Value::Object(m)) => m,
        _ => serde_json::Map::new(),
    };
    payload_map.insert("isolated_table".into(), json!(table_key));
    payload_map.insert("source_db".into(), json!(source_db));
    payload_map.insert("source_table".into(), json!(source_table));
    emit_alert(
        db,
        crypto,
        AlertEmitInput {
            project_id,
            task_id: Some(task_id),
            node_id,
            scope: scope.to_string(),
            event_type: "write_error".into(),
            severity: "critical".into(),
            title,
            message,
            payload: Value::Object(payload_map),
            cooldown_secs,
        },
    )
    .await
}

/// Resolves any active firing incident matching the group key and dispatches a recovery notice if enabled.
#[allow(clippy::too_many_arguments)]
pub async fn resolve_alert_if_firing(
    db: &MetaDb,
    crypto: &CryptoService,
    project_id: Option<i64>,
    scope: &str,
    event_type: &str,
    target_id: i64,
    recovery_title: &str,
    recovery_message: &str,
) -> Result<bool> {
    resolve_alert_if_firing_with_payload(
        db,
        crypto,
        project_id,
        scope,
        event_type,
        target_id,
        None,
        recovery_title,
        recovery_message,
    )
    .await
}

/// Resolves any active firing incident matching the payload-aware group key (e.g. per-table
/// `table_recovery` targeting a single `isolated_table`) and dispatches a recovery notice.
#[allow(clippy::too_many_arguments)]
pub async fn resolve_alert_if_firing_with_payload(
    db: &MetaDb,
    crypto: &CryptoService,
    project_id: Option<i64>,
    scope: &str,
    event_type: &str,
    target_id: i64,
    payload: Option<&Value>,
    recovery_title: &str,
    recovery_message: &str,
) -> Result<bool> {
    let group_key = alert_group_key_with_payload(event_type, scope, target_id, payload);
    let existing = db
        .fetch_optional(
            "SELECT id, project_id, status FROM alert_incidents WHERE group_key = ? AND status IN ('firing', 'silenced') ORDER BY id DESC LIMIT 1",
            vec![group_key.clone().into()],
        )
        .await?;
    let Some(row) = existing else {
        return Ok(false);
    };
    let inc_id = row.get_i64("id")?;
    let was_firing = row.get_str("status").unwrap_or_default() == "firing";
    let pid = project_id.or(row.get_opt_i64("project_id")?);
    let now = now_iso();
    db.execute(
        "UPDATE alert_incidents SET status = 'resolved', silenced_until = NULL, resolved_at = ? WHERE group_key = ? AND status IN ('firing', 'silenced')",
        vec![now.into(), group_key.into()],
    )
    .await?;
    tracing::info!("Resolved alert incident #{} ({})", inc_id, recovery_title);

    if was_firing {
        dispatch_notifications(
            db,
            crypto,
            pid,
            scope,
            event_type,
            "info",
            recovery_title,
            recovery_message,
            true,
        )
        .await;
    }
    Ok(true)
}

#[allow(clippy::too_many_arguments)]
async fn dispatch_notifications(
    db: &MetaDb,
    crypto: &CryptoService,
    project_id: Option<i64>,
    scope: &str,
    event_type: &str,
    severity: &str,
    title: &str,
    message: &str,
    is_recovery: bool,
) {
    // Gather channel IDs from enabled rules matching scope + project + event_type
    let rules = match project_id {
        Some(pid) => db
            .fetch_all(
                "SELECT channel_ids_json, notify_on_recovery, metrics_config_json FROM alert_rules \
                 WHERE enabled = 1 AND (scope = ? OR scope = 'all') AND (project_id = ? OR project_id IS NULL)",
                vec![scope.into(), pid.into()],
            )
            .await
            .unwrap_or_default(),
        None => db
            .fetch_all(
                "SELECT channel_ids_json, notify_on_recovery, metrics_config_json FROM alert_rules \
                 WHERE enabled = 1 AND (scope = ? OR scope = 'all') AND project_id IS NULL",
                vec![scope.into()],
            )
            .await
            .unwrap_or_default(),
    };

    let recovery_targets = matching_rule_event_codes(event_type);
    let mut channel_ids = std::collections::BTreeSet::<i64>::new();
    for r in rules {
        if is_recovery && !r.get_bool("notify_on_recovery").unwrap_or(true) {
            continue;
        }
        if let Ok(metrics_raw) = r.get_str("metrics_config_json") {
            if let Ok(items) = serde_json::from_str::<Vec<MetricThresholdItem>>(&metrics_raw) {
                if !items.is_empty() {
                    let rule_allows_event = if !recovery_targets.is_empty() {
                        let any_configured = recovery_targets
                            .iter()
                            .any(|code| items.iter().any(|i| i.code == *code));
                        if any_configured {
                            recovery_targets
                                .iter()
                                .any(|code| items.iter().any(|i| i.code == *code && i.enabled))
                        } else {
                            // Symmetric with firing path: metrics absent from metrics_config_json default to enabled.
                            true
                        }
                    } else if let Some(item) = items.iter().find(|i| i.code == event_type) {
                        item.enabled
                    } else {
                        true
                    };
                    if !rule_allows_event {
                        continue;
                    }
                }
            }
        }
        if let Ok(raw) = r.get_str("channel_ids_json") {
            if let Ok(ids) = serde_json::from_str::<Vec<i64>>(&raw) {
                for id in ids {
                    channel_ids.insert(id);
                }
            }
        }
    }

    for cid in channel_ids {
        let ch_opt = db
            .fetch_optional(
                "SELECT channel_type, config_encrypted, enabled FROM alert_channels WHERE id = ?",
                vec![cid.into()],
            )
            .await
            .ok()
            .flatten();
        let Some(ch) = ch_opt else {
            continue;
        };
        if !ch.get_bool("enabled").unwrap_or(false) {
            continue;
        }
        let ch_type = ch.get_str("channel_type").unwrap_or_default();
        let cfg_enc = ch.get_str("config_encrypted").unwrap_or_default();
        let cfg_str = if cfg_enc.starts_with("v1:") {
            crypto.decrypt_secret(&cfg_enc).unwrap_or_else(|_| "{}".into())
        } else {
            cfg_enc
        };
        let cfg: Value = serde_json::from_str(&cfg_str).unwrap_or(json!({}));
        let title_owned = title.to_string();
        let msg_owned = message.to_string();
        let sev_owned = severity.to_string();
        let sem = Arc::clone(notify_semaphore());
        tokio::spawn(async move {
            let Ok(_permit) = sem.acquire_owned().await else {
                return;
            };
            if let Err(e) = send_channel_notification(
                &ch_type,
                &cfg,
                &sev_owned,
                &title_owned,
                &msg_owned,
                is_recovery,
            )
            .await
            {
                tracing::warn!("Alert channel #{} ({}) delivery failed: {}", cid, ch_type, e);
            }
        });
    }
}

/// Sends a real notification via Feishu, DingTalk, WeCom, Slack, Generic Webhook, or Email (SMTP).
pub async fn send_channel_notification(
    channel_type: &str,
    cfg: &Value,
    severity: &str,
    title: &str,
    message: &str,
    is_recovery: bool,
) -> Result<()> {
    let prefix = if is_recovery {
        "[已恢复]"
    } else if severity == "critical" {
        "[严重告警]"
    } else {
        "[告警通知]"
    };
    let full_title = format!("{} {}", prefix, title);
    let ts = Utc::now().format("%Y-%m-%d %H:%M:%S UTC").to_string();

    if channel_type.eq_ignore_ascii_case("email") {
        let smtp_host = cfg
            .get("smtp_host")
            .and_then(|v| v.as_str())
            .filter(|s| !s.trim().is_empty())
            .ok_or_else(|| anyhow!("Email 渠道缺少 smtp_host"))?;
        let smtp_port = cfg.get("smtp_port").and_then(|v| v.as_u64()).unwrap_or(465) as u16;
        validate_outbound_host_port(smtp_host, smtp_port).await?;
        let username = cfg.get("smtp_user").and_then(|v| v.as_str()).unwrap_or("");
        let password = cfg.get("smtp_pass").and_then(|v| v.as_str()).unwrap_or("");
        let from_addr = cfg
            .get("from")
            .and_then(|v| v.as_str())
            .filter(|s| !s.trim().is_empty())
            .unwrap_or(username);
        let to_raw = cfg
            .get("to")
            .and_then(|v| v.as_str())
            .filter(|s| !s.trim().is_empty())
            .ok_or_else(|| anyhow!("Email 渠道缺少收件人 to"))?;

        let mut builder = Message::builder()
            .from(from_addr.parse()?)
            .subject(full_title.clone())
            .header(ContentType::TEXT_PLAIN);
        for recipient in to_raw.split(',').map(str::trim).filter(|s| !s.is_empty()) {
            builder = builder.to(recipient.parse()?);
        }
        let email = builder.body(format!("{}\n\n时间: {}\n平台: RustCDC", message, ts))?;
        let mut transport_builder = if smtp_port == 465 {
            AsyncSmtpTransport::<Tokio1Executor>::relay(smtp_host)?
                .port(smtp_port)
                .timeout(Some(Duration::from_secs(15)))
        } else {
            AsyncSmtpTransport::<Tokio1Executor>::starttls_relay(smtp_host)?
                .port(smtp_port)
                .timeout(Some(Duration::from_secs(15)))
        };
        if !username.is_empty() {
            transport_builder =
                transport_builder.credentials(Credentials::new(username.into(), password.into()));
        }
        let mailer = transport_builder.build();
        mailer.send(email).await?;
        return Ok(());
    }

    let webhook_url = cfg
        .get("webhook_url")
        .or_else(|| cfg.get("url"))
        .and_then(|v| v.as_str())
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(|| anyhow!("通知渠道 '{}' 缺少 webhook_url", channel_type))?;

    let body = match channel_type.to_ascii_lowercase().as_str() {
        "feishu" => json!({
            "msg_type": "interactive",
            "card": {
                "header": {
                    "title": { "tag": "plain_text", "content": full_title },
                    "template": if is_recovery { "green" } else if severity == "critical" { "red" } else { "orange" }
                },
                "elements": [
                    { "tag": "markdown", "content": format!("{}\n\n**时间**: {}", message, ts) }
                ]
            }
        }),
        "dingtalk" => json!({
            "msgtype": "markdown",
            "markdown": {
                "title": full_title,
                "text": format!("### {}\n\n{}\n\n> 时间: {}", full_title, message, ts)
            }
        }),
        "wecom" => json!({
            "msgtype": "markdown",
            "markdown": {
                "content": format!("### {}\n{}\n> 时间: {}", full_title, message, ts)
            }
        }),
        "slack" => json!({
            "text": format!("*{}*\n{}\n_时间: {}_", full_title, message, ts)
        }),
        _ => json!({
            "source": "rustcdc",
            "is_recovery": is_recovery,
            "severity": severity,
            "title": full_title,
            "message": message,
            "timestamp": ts,
        }),
    };

    let validated_url = validate_outbound_url(webhook_url).await?;
    let mut req = shared_http_client()
        .post(validated_url)
        .timeout(Duration::from_secs(10))
        .json(&body);
    if let Some(secret) = cfg.get("secret").and_then(|v| v.as_str()) {
        if !secret.is_empty() {
            req = req.header("X-RustCDC-Webhook-Secret", secret);
        }
    }
    let resp = req.send().await?;
    if !resp.status().is_success() {
        let code = resp.status();
        let raw_bytes = crate::services::http_guard::read_bounded_body(resp, 64 * 1024)
            .await
            .unwrap_or_default();
        let text = String::from_utf8_lossy(&raw_bytes);
        let summary = sanitize_upstream_body(&text, 200);
        return Err(anyhow!("Webhook 返回 HTTP {}: {}", code, summary));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn alert_group_keys_isolate_domains_and_emit_alert_honors_rule_enabled() {
        // 1. Domain isolation: write_error, dirty_threshold_exceeded, schedule_no_resource must not collide with task_failed
        let gk_task = alert_group_key("task_failed", "realtime", 42);
        let gk_write = alert_group_key("write_error", "realtime", 42);
        let gk_dirty = alert_group_key("dirty_threshold_exceeded", "offline", 42);
        let gk_sched = alert_group_key("schedule_no_resource", "realtime", 42);
        assert_ne!(gk_write, gk_task);
        assert_ne!(gk_dirty, alert_group_key("task_failed", "offline", 42));
        assert_ne!(gk_sched, gk_task);

        let db = MetaDb::connect("sqlite::memory:").await.unwrap();
        db.run_migrations().await.unwrap();
        let crypto = CryptoService::from_master_key("alert-test-key");
        let now = now_iso();
        let pid = db
            .insert_returning_id(
                "INSERT INTO projects (name, code, created_at, updated_at) VALUES ('p1', 'p1', ?, ?)",
                vec![now.clone().into(), now.clone().into()],
            )
            .await
            .unwrap();
        ensure_default_alert_rules(&db, Some(pid)).await.unwrap();

        // 2. Firing write_error must NOT suppress subsequent critical task_failed within cooldown
        let inc1 = emit_alert(
            &db,
            &crypto,
            AlertEmitInput {
                project_id: Some(pid),
                task_id: Some(42),
                node_id: None,
                scope: "realtime".into(),
                event_type: "write_error".into(),
                severity: "warning".into(),
                title: "dirty row".into(),
                message: "dirty".into(),
                payload: json!({}),
                cooldown_secs: 300,
            },
        )
        .await
        .unwrap();
        let inc2 = emit_alert(
            &db,
            &crypto,
            AlertEmitInput {
                project_id: Some(pid),
                task_id: Some(42),
                node_id: None,
                scope: "realtime".into(),
                event_type: "task_failed".into(),
                severity: "critical".into(),
                title: "task crashed".into(),
                message: "fatal".into(),
                payload: json!({}),
                cooldown_secs: 300,
            },
        )
        .await
        .unwrap();
        assert!(inc1.is_some() && inc2.is_some() && inc1 != inc2);

        // 3. Disabling metric `write_error` in the rule suppresses new write_error alerts
        let mut metrics = default_realtime_thresholds();
        for m in &mut metrics {
            if m.code == "write_error" {
                m.enabled = false;
            }
        }
        db.execute(
            "UPDATE alert_rules SET metrics_config_json = ? WHERE project_id = ? AND scope = 'realtime'",
            vec![serde_json::to_string(&metrics).unwrap().into(), pid.into()],
        )
        .await
        .unwrap();
        let suppressed_metric = emit_alert(
            &db,
            &crypto,
            AlertEmitInput {
                project_id: Some(pid),
                task_id: Some(99),
                node_id: None,
                scope: "realtime".into(),
                event_type: "write_error".into(),
                severity: "warning".into(),
                title: "suppressed".into(),
                message: "suppressed".into(),
                payload: json!({}),
                cooldown_secs: 60,
            },
        )
        .await
        .unwrap();
        assert!(
            suppressed_metric.is_none(),
            "disabled metric write_error must be suppressed"
        );

        // 3b. Adding a second enabled rule that omits `write_error` must NOT override explicit disable
        db.execute(
            "INSERT INTO alert_rules (project_id, name, scope, enabled, metrics_config_json, channel_ids_json, cooldown_secs, created_at, updated_at) \
             VALUES (?, 'latency-only-rule', 'realtime', 1, '[]', '[]', 60, ?, ?)",
            vec![pid.into(), now.clone().into(), now.clone().into()],
        )
        .await
        .unwrap();
        let (thr_enabled, _, _) =
            resolve_rule_threshold(&db, Some(pid), "realtime", "write_error", 1.0).await;
        assert!(!thr_enabled, "unrelated rule omitting write_error must not override explicit disable");
        let still_suppressed = emit_alert(
            &db,
            &crypto,
            AlertEmitInput {
                project_id: Some(pid),
                task_id: Some(99),
                node_id: None,
                scope: "realtime".into(),
                event_type: "write_error".into(),
                severity: "warning".into(),
                title: "still suppressed".into(),
                message: "still suppressed".into(),
                payload: json!({}),
                cooldown_secs: 60,
            },
        )
        .await
        .unwrap();
        assert!(
            still_suppressed.is_none(),
            "unrelated rule omitting write_error must not re-enable disabled metric"
        );

        // 4. Disabling all matching rules suppresses alerts for that scope
        db.execute(
            "UPDATE alert_rules SET enabled = 0 WHERE project_id = ? AND scope = 'realtime'",
            vec![pid.into()],
        )
        .await
        .unwrap();
        let suppressed_rule = emit_alert(
            &db,
            &crypto,
            AlertEmitInput {
                project_id: Some(pid),
                task_id: Some(100),
                node_id: None,
                scope: "realtime".into(),
                event_type: "task_failed".into(),
                severity: "critical".into(),
                title: "suppressed rule".into(),
                message: "suppressed".into(),
                payload: json!({}),
                cooldown_secs: 60,
            },
        )
        .await
        .unwrap();
        assert!(
            suppressed_rule.is_none(),
            "alert must be suppressed when all matching rules are disabled"
        );
    }

    #[test]
    fn task_backpressure_tracker_enforces_sustained_duration_samples_hysteresis_and_reset() {
        let tracker = TaskBackpressureTracker::default();
        let tid = 42;

        // 1. Single 100% burst must NOT alert; drop < 40% clears immediately
        assert_eq!(
            tracker.record_at(tid, 100.0, true, 1000.0, 60.0, 85.0),
            (None, 0.0, 1)
        );
        assert_eq!(
            tracker.record_at(tid, 15.0, true, 1010.0, 60.0, 85.0),
            (None, 0.0, 0)
        );

        // 2. Sustained warn (>=60% for >=180s and >=6 samples), with hysteresis [40, 60) hold
        for idx in 0..5 {
            let (lvl, _, cnt) =
                tracker.record_at(tid, 65.0, true, 2000.0 + idx as f64 * 30.0, 60.0, 85.0);
            assert_eq!(lvl, None);
            assert_eq!(cnt, idx + 1);
        }
        // Dip into [40, 60) holds warn streak without firing or incrementing samples
        let (lvl, dur, cnt) = tracker.record_at(tid, 50.0, true, 2160.0, 60.0, 85.0);
        assert_eq!(lvl, None);
        assert_eq!(cnt, 5);
        assert!((dur - 160.0).abs() < 1e-6);
        // Back >=60% at +180s (6th sample) fires Warn
        let (lvl, dur, cnt) = tracker.record_at(tid, 68.0, true, 2180.0, 60.0, 85.0);
        assert_eq!(lvl, Some(BackpressureAlertLevel::Warn));
        assert!(dur >= 180.0);
        assert_eq!(cnt, 6);

        // 3. Sustained high (>=85% for >=120s and >=6 samples), with [70, 85) hold
        tracker.reset(Some(tid));
        for idx in 0..5 {
            let (lvl, _, cnt) =
                tracker.record_at(tid, 92.0, true, 3000.0 + idx as f64 * 20.0, 60.0, 85.0);
            assert_eq!(lvl, None);
            assert_eq!(cnt, idx + 1);
        }
        let (lvl, _, _) = tracker.record_at(tid, 75.0, true, 3100.0, 60.0, 85.0);
        assert_eq!(lvl, None);
        let (lvl, dur, cnt) = tracker.record_at(tid, 95.0, true, 3120.0, 60.0, 85.0);
        assert_eq!(lvl, Some(BackpressureAlertLevel::High));
        assert!(dur >= 120.0);
        assert_eq!(cnt, 6);

        // 4. Gap > 90s resets streak; non-running and NaN reset streak
        let (lvl, dur, cnt) = tracker.record_at(tid, 98.0, true, 3300.0, 60.0, 85.0);
        assert_eq!((lvl, dur, cnt), (None, 0.0, 1));
        assert_eq!(
            tracker.record_at(tid, 98.0, false, 3305.0, 60.0, 85.0),
            (None, 0.0, 0)
        );
        assert_eq!(
            tracker.record_at(tid, f64::NAN, true, 3310.0, 60.0, 85.0),
            (None, 0.0, 0)
        );
    }

    #[tokio::test]
    async fn per_table_isolation_alert_grouping_clamping_dedup_and_selective_recovery() {
        // 1. Per-table group keys isolate tables within the same task & match write_error/table_recovery
        let p_a = json!({ "isolated_table": "Shop.Goods_Warehouse" });
        let p_b = json!({ "isolated_table": "shop.orders" });
        let gk_a = alert_group_key_with_payload("write_error", "realtime", 42, Some(&p_a));
        let gk_a_rec = alert_group_key_with_payload("table_recovery", "realtime", 42, Some(&p_a));
        let gk_b = alert_group_key_with_payload("write_error", "realtime", 42, Some(&p_b));
        let gk_generic = alert_group_key("write_error", "realtime", 42);
        assert_eq!(gk_a, "realtime:42:tbl:shop.goods_warehouse");
        assert_eq!(gk_a, gk_a_rec);
        assert_ne!(gk_a, gk_b);
        assert_ne!(gk_a, gk_generic);

        // 2. Long (>128 bytes) ASCII and multi-byte UTF-8 table keys clamp deterministically to <= 128 bytes
        let long_ascii = format!("analytics_db.{}", "very_long_table_segment_".repeat(8));
        let gk_long_1 = alert_group_key_with_payload(
            "write_error",
            "realtime",
            7,
            Some(&json!({ "isolated_table": long_ascii })),
        );
        let gk_long_2 = alert_group_key_with_payload(
            "table_recovery",
            "realtime",
            7,
            Some(&json!({ "isolated_table": long_ascii })),
        );
        assert!(gk_long_1.len() <= 128);
        assert_eq!(gk_long_1, gk_long_2);

        let long_utf8 = format!("db.{}", "订单明细流水表".repeat(20));
        let gk_utf8 = alert_group_key_with_payload(
            "write_error",
            "realtime",
            7,
            Some(&json!({ "isolated_table": long_utf8 })),
        );
        assert!(gk_utf8.len() <= 128);
        assert!(gk_utf8.starts_with("realtime:7:tbl:"));

        // 3. End-to-end DB incident lifecycle: table A dedups within cooldown, table B stays independent,
        //    and recovering table A resolves ONLY table A while leaving table B firing.
        let db = MetaDb::connect("sqlite::memory:").await.unwrap();
        db.run_migrations().await.unwrap();
        let crypto = CryptoService::from_master_key("table-iso-test-key");
        let now = now_iso();
        let pid = db
            .insert_returning_id(
                "INSERT INTO projects (name, code, created_at, updated_at) VALUES ('p_iso', 'p_iso', ?, ?)",
                vec![now.clone().into(), now.into()],
            )
            .await
            .unwrap();
        ensure_default_alert_rules(&db, Some(pid)).await.unwrap();

        let inc_a1 = emit_table_isolated_alert(
            &db,
            &crypto,
            Some(pid),
            101,
            Some(1),
            "realtime",
            "shop",
            "goods_warehouse",
            "单表 DDL 失败已自动隔离: t1 (shop.goods_warehouse)".into(),
            "Can not change DATETIMEV2 to VARCHAR".into(),
            Some(json!({ "ddl_type": "AlterColumn" })),
            0,
        )
        .await
        .unwrap()
        .expect("table A isolation alert should create an incident");

        // Follow-up status report within cooldown reuses the same incident for table A
        let inc_a2 = emit_table_isolated_alert(
            &db,
            &crypto,
            Some(pid),
            101,
            Some(1),
            "realtime",
            "shop",
            "goods_warehouse",
            "单表异常已自动隔离: t1 (shop.goods_warehouse)".into(),
            "status heartbeat dup".into(),
            None,
            60,
        )
        .await
        .unwrap()
        .expect("table A follow-up should return existing incident id");
        assert_eq!(inc_a1, inc_a2);

        // Sibling table B in the same task gets its own independent firing incident
        let inc_b = emit_table_isolated_alert(
            &db,
            &crypto,
            Some(pid),
            101,
            Some(1),
            "realtime",
            "shop",
            "orders",
            "单表 DDL 失败已自动隔离: t1 (shop.orders)".into(),
            "incompatible column type".into(),
            None,
            0,
        )
        .await
        .unwrap()
        .expect("table B isolation alert should create a separate incident");
        assert_ne!(inc_a1, inc_b);

        // Recovering table A resolves ONLY table A; table B must remain firing
        let resolved_a = resolve_alert_if_firing_with_payload(
            &db,
            &crypto,
            Some(pid),
            "realtime",
            "table_recovery",
            101,
            Some(&json!({
                "isolated_table": "shop.goods_warehouse",
                "source_db": "shop",
                "source_table": "goods_warehouse",
            })),
            "隔离单表已恢复同步: t1 (shop.goods_warehouse)",
            "表 shop.goods_warehouse 已重新进入实时增量同步状态",
        )
        .await
        .unwrap();
        assert!(resolved_a);

        // Second recovery call for already-resolved table A is a no-op
        let resolved_a_again = resolve_alert_if_firing_with_payload(
            &db,
            &crypto,
            Some(pid),
            "realtime",
            "table_recovery",
            101,
            Some(&json!({ "isolated_table": "shop.goods_warehouse" })),
            "noop",
            "noop",
        )
        .await
        .unwrap();
        assert!(!resolved_a_again);

        let st_a = db
            .fetch_optional(
                "SELECT status FROM alert_incidents WHERE id = ?",
                vec![inc_a1.into()],
            )
            .await
            .unwrap()
            .unwrap()
            .get_str("status")
            .unwrap();
        let st_b = db
            .fetch_optional(
                "SELECT status FROM alert_incidents WHERE id = ?",
                vec![inc_b.into()],
            )
            .await
            .unwrap()
            .unwrap()
            .get_str("status")
            .unwrap();
        assert_eq!(st_a, "resolved");
        assert_eq!(st_b, "firing");
    }

    #[tokio::test]
    async fn lag_group_keys_isolated_severity_escalation_bypasses_cooldown_and_silenced_resolves() {
        let db = MetaDb::connect("sqlite::memory:").await.unwrap();
        db.run_migrations().await.unwrap();
        let crypto = CryptoService::from_master_key("alert-unit-test-master-key-123456");
        let now = now_iso();
        let pid = db
            .insert_returning_id(
                "INSERT INTO projects (name, code, created_at, updated_at) VALUES ('p_alert', 'p_alert', ?, ?)",
                vec![now.clone().into(), now.into()],
            )
            .await
            .unwrap();
        ensure_default_alert_rules(&db, None).await.unwrap();
        ensure_default_alert_rules(&db, Some(pid)).await.unwrap();

        // 1. business_lag & transport_lag must use separate group_keys so low business_lag never resolves transport_lag
        let tr_inc = emit_alert(
            &db,
            &crypto,
            AlertEmitInput {
                project_id: Some(pid),
                task_id: Some(201),
                node_id: Some(1),
                scope: "realtime".into(),
                event_type: "transport_lag".into(),
                severity: "warning".into(),
                title: "transport lag".into(),
                message: "tr lag 900s".into(),
                payload: json!({ "transport_lag_ms": 900_000 }),
                cooldown_secs: 300,
            },
        )
        .await
        .unwrap()
        .expect("transport_lag must fire");
        let resolved_by_biz = resolve_alert_if_firing(
            &db,
            &crypto,
            Some(pid),
            "realtime",
            "lag_recovery",
            201,
            "biz lag recovered",
            "biz lag 0s",
        )
        .await
        .unwrap();
        assert!(
            !resolved_by_biz,
            "business lag recovery must NOT resolve an active transport_lag incident"
        );
        let tr_status = db
            .fetch_optional(
                "SELECT status FROM alert_incidents WHERE id = ?",
                vec![tr_inc.into()],
            )
            .await
            .unwrap()
            .unwrap()
            .get_str("status")
            .unwrap();
        assert_eq!(tr_status, "firing");

        // 2. backpressure_warn -> backpressure_high within cooldown MUST immediately escalate severity & event_type
        let bp_inc = emit_alert(
            &db,
            &crypto,
            AlertEmitInput {
                project_id: Some(pid),
                task_id: Some(202),
                node_id: Some(1),
                scope: "realtime".into(),
                event_type: "backpressure_warn".into(),
                severity: "warning".into(),
                title: "bp warn".into(),
                message: "65%".into(),
                payload: json!({ "backpressure_pct": 65.0 }),
                cooldown_secs: 300,
            },
        )
        .await
        .unwrap()
        .unwrap();
        let bp_inc2 = emit_alert(
            &db,
            &crypto,
            AlertEmitInput {
                project_id: Some(pid),
                task_id: Some(202),
                node_id: Some(1),
                scope: "realtime".into(),
                event_type: "backpressure_high".into(),
                severity: "critical".into(),
                title: "bp high".into(),
                message: "95%".into(),
                payload: json!({ "backpressure_pct": 95.0 }),
                cooldown_secs: 300,
            },
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(bp_inc, bp_inc2);
        let bp_row = db
            .fetch_optional(
                "SELECT severity, event_type FROM alert_incidents WHERE id = ?",
                vec![bp_inc.into()],
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            bp_row.get_str("severity").unwrap(),
            "critical",
            "severity escalation from warning to critical must bypass cooldown"
        );
        assert_eq!(bp_row.get_str("event_type").unwrap(), "backpressure_high");

        // 3. Silenced incident MUST still resolve automatically when the fault clears
        db.execute(
            "UPDATE alert_incidents SET status = 'silenced', silenced_until = '2099-01-01T00:00:00.000Z' WHERE id = ?",
            vec![bp_inc.into()],
        )
        .await
        .unwrap();
        let resolved_silenced = resolve_alert_if_firing(
            &db,
            &crypto,
            Some(pid),
            "realtime",
            "backpressure_recovery",
            202,
            "bp recovered",
            "bp 10%",
        )
        .await
        .unwrap();
        assert!(resolved_silenced, "silenced alert must auto-resolve on recovery");
        let bp_final_st = db
            .fetch_optional(
                "SELECT status FROM alert_incidents WHERE id = ?",
                vec![bp_inc.into()],
            )
            .await
            .unwrap()
            .unwrap()
            .get_str("status")
            .unwrap();
        assert_eq!(bp_final_st, "resolved");

        // 4. Project-level explicit disable must take precedence over global enabled default rule
        let proj_rule = db
            .fetch_optional(
                "SELECT id, metrics_config_json FROM alert_rules WHERE project_id = ? AND scope = 'realtime' LIMIT 1",
                vec![pid.into()],
            )
            .await
            .unwrap()
            .unwrap();
        let prid = proj_rule.get_i64("id").unwrap();
        let mut items: Vec<MetricThresholdItem> =
            serde_json::from_str(&proj_rule.get_str("metrics_config_json").unwrap()).unwrap();
        for it in &mut items {
            if it.code == "business_lag" {
                it.enabled = false;
            }
        }
        db.execute(
            "UPDATE alert_rules SET metrics_config_json = ? WHERE id = ?",
            vec![serde_json::to_string(&items).unwrap().into(), prid.into()],
        )
        .await
        .unwrap();
        let (biz_en, _, _) =
            resolve_rule_threshold(&db, Some(pid), "realtime", "business_lag", 600.0).await;
        assert!(
            !biz_en,
            "project-level disabled metric must override global enabled rule"
        );

        // 5. Recovery for metrics absent from default_realtime_thresholds (e.g. dirty_recovery)
        // must remain allowed symmetrically with firing, while explicitly disabled targets stay suppressed.
        let default_items = default_realtime_thresholds();
        assert!(!default_items
            .iter()
            .any(|i| i.code == "dirty_threshold_exceeded"));
        let dirty_targets = matching_rule_event_codes("dirty_recovery");
        assert_eq!(dirty_targets, &["dirty_threshold_exceeded"]);
        let any_dirty_cfg = dirty_targets
            .iter()
            .any(|code| default_items.iter().any(|i| i.code == *code));
        assert!(!any_dirty_cfg);
        // Explicitly disabling business_lag suppresses business_lag_recovery
        let lag_targets = matching_rule_event_codes("business_lag_recovery");
        assert!(lag_targets
            .iter()
            .any(|code| items.iter().any(|i| i.code == *code)));
        assert!(!lag_targets
            .iter()
            .any(|code| items.iter().any(|i| i.code == *code && i.enabled)));
    }
}
