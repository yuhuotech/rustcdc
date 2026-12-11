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

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

pub const DEFAULT_REALTIME_RULE_NAME: &str = "RustCDC 实时同步默认告警规则";
pub const DEFAULT_OFFLINE_RULE_NAME: &str = "RustCDC 离线同步默认告警规则";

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
                "SELECT id, enabled, metrics_config_json, cooldown_secs FROM alert_rules \
                 WHERE (scope = ? OR scope = 'all') AND (project_id = ? OR project_id IS NULL) \
                 ORDER BY CASE WHEN project_id IS NULL THEN 1 ELSE 0 END ASC, id ASC",
                vec![scope.into(), pid.into()],
            )
            .await
            .unwrap_or_default(),
        None => db
            .fetch_all(
                "SELECT id, enabled, metrics_config_json, cooldown_secs FROM alert_rules \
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
    for row in enabled_rules {
        let cooldown = row.get_i64("cooldown_secs").unwrap_or(300);
        if let Ok(items) = serde_json::from_str::<Vec<MetricThresholdItem>>(
            &row.get_str("metrics_config_json").unwrap_or_default(),
        ) {
            if let Some(m) = items.into_iter().find(|i| i.code == code) {
                if m.enabled {
                    return (true, m.threshold, cooldown);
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
    if let Some((val, cd)) = explicitly_disabled {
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
        MetricThresholdItem { code: "backpressure_high".into(), label: "Worker 背压严重".into(), threshold: 85.0, unit: "%".into(), enabled: true },
        MetricThresholdItem { code: "node_cpu_high".into(), label: "执行节点 CPU 持续高负载".into(), threshold: 90.0, unit: "%".into(), enabled: true },
        MetricThresholdItem { code: "write_error".into(), label: "目标端写入异常".into(), threshold: 1.0, unit: "次".into(), enabled: true },
        MetricThresholdItem { code: "worker_crash".into(), label: "Worker 子进程异常退出".into(), threshold: 1.0, unit: "次".into(), enabled: true },
        MetricThresholdItem { code: "worker_memory_high".into(), label: "Worker 内存占用过高".into(), threshold: 90.0, unit: "%".into(), enabled: true },
        MetricThresholdItem { code: "backpressure_warn".into(), label: "Worker 背压偏高预警".into(), threshold: 60.0, unit: "%".into(), enabled: true },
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
    match event_type {
        "node_cpu_high" | "node_cpu_recovery" => format!("node_cpu:{}", target_id),
        "node_offline" | "node_recovery" => format!("node_offline:{}", target_id),
        "business_lag" | "transport_lag" | "lag_recovery" => format!("{}:{}:lag", scope, target_id),
        "backpressure_high" | "backpressure_warn" | "backpressure_recovery" => {
            format!("{}:{}:backpressure", scope, target_id)
        }
        "reconcile_diff" => format!("{}:{}:reconcile", scope, target_id),
        "write_error" => format!("{}:{}:write_error", scope, target_id),
        "dirty_threshold_exceeded" => format!("{}:{}:dirty", scope, target_id),
        "schedule_no_resource" => format!("{}:{}:schedule", scope, target_id),
        "worker_memory_high" => format!("{}:{}:memory", scope, target_id),
        _ => format!("{}:{}:task", scope, target_id),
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
                "SELECT id, enabled, metrics_config_json FROM alert_rules \
                 WHERE (scope = ? OR scope = 'all') AND (project_id = ? OR project_id IS NULL) \
                 ORDER BY CASE WHEN project_id IS NULL THEN 1 ELSE 0 END ASC, id ASC",
                vec![scope.into(), pid.into()],
            )
            .await?
        }
        None => {
            db.fetch_all(
                "SELECT id, enabled, metrics_config_json FROM alert_rules \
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
    for r in enabled_rules {
        let rid = r.get_i64("id").ok();
        let metrics_raw = r.get_str("metrics_config_json").unwrap_or_default();
        if let Ok(items) = serde_json::from_str::<Vec<MetricThresholdItem>>(&metrics_raw) {
            if let Some(item) = items.into_iter().find(|i| i.code == event_type) {
                if item.enabled {
                    return Ok((true, rid));
                }
                explicitly_disabled = true;
                continue;
            }
        }
        if fallback_rule_id.is_none() {
            fallback_rule_id = rid;
        }
    }
    if explicitly_disabled {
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
    let group_key = alert_group_key(&input.event_type, &input.scope, target_id);
    let now = now_iso();

    // Check active firing or silenced incident with same group_key
    let existing = db
        .fetch_optional(
            "SELECT id, status, last_notified_at, silenced_until FROM alert_incidents \
             WHERE group_key = ? AND status IN ('firing', 'silenced') ORDER BY id DESC LIMIT 1",
            vec![group_key.clone().into()],
        )
        .await?;

    if let Some(row) = existing {
        let inc_id = row.get_i64("id")?;
        let status = row.get_str("status")?;
        if status == "silenced" {
            if let Some(until) = row.get_opt_str("silenced_until")? {
                if until > now {
                    return Ok(Some(inc_id));
                }
            }
        }
        if input.cooldown_secs > 0 {
            if let Some(last) = row.get_opt_str("last_notified_at")? {
                let cutoff = iso_before_secs(input.cooldown_secs);
                if last >= cutoff {
                    return Ok(Some(inc_id));
                }
            }
        }
        // Update firing incident message and re-notify after cooldown (resetting expired silence)
        db.execute(
            "UPDATE alert_incidents SET status = 'firing', silenced_until = NULL, severity = ?, title = ?, message = ?, payload_json = ?, last_notified_at = ? WHERE id = ?",
            vec![
                input.severity.clone().into(),
                input.title.clone().into(),
                input.message.clone().into(),
                serde_json::to_string(&input.payload)?.into(),
                now.into(),
                inc_id.into(),
            ],
        )
        .await?;
        dispatch_notifications(db, crypto, input.project_id, &input.scope, &input.severity, &input.title, &input.message, false).await;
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
        &input.severity,
        &input.title,
        &input.message,
        false,
    )
    .await;

    Ok(Some(inc_id))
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
    let group_key = alert_group_key(event_type, scope, target_id);
    let existing = db
        .fetch_optional(
            "SELECT id, project_id FROM alert_incidents WHERE group_key = ? AND status = 'firing' ORDER BY id DESC LIMIT 1",
            vec![group_key.clone().into()],
        )
        .await?;
    let Some(row) = existing else {
        return Ok(false);
    };
    let inc_id = row.get_i64("id")?;
    let pid = project_id.or(row.get_opt_i64("project_id")?);
    let now = now_iso();
    db.execute(
        "UPDATE alert_incidents SET status = 'resolved', resolved_at = ? WHERE group_key = ? AND status = 'firing'",
        vec![now.into(), group_key.into()],
    )
    .await?;
    tracing::info!("Resolved alert incident #{} ({})", inc_id, recovery_title);

    dispatch_notifications(
        db,
        crypto,
        pid,
        scope,
        "info",
        recovery_title,
        recovery_message,
        true,
    )
    .await;
    Ok(true)
}

#[allow(clippy::too_many_arguments)]
async fn dispatch_notifications(
    db: &MetaDb,
    crypto: &CryptoService,
    project_id: Option<i64>,
    scope: &str,
    severity: &str,
    title: &str,
    message: &str,
    is_recovery: bool,
) {
    // Gather channel IDs from enabled rules matching scope + project (plus global rules)
    let rules = match project_id {
        Some(pid) => db
            .fetch_all(
                "SELECT channel_ids_json, notify_on_recovery FROM alert_rules \
                 WHERE enabled = 1 AND (scope = ? OR scope = 'all') AND (project_id = ? OR project_id IS NULL)",
                vec![scope.into(), pid.into()],
            )
            .await
            .unwrap_or_default(),
        None => db
            .fetch_all(
                "SELECT channel_ids_json, notify_on_recovery FROM alert_rules \
                 WHERE enabled = 1 AND (scope = ? OR scope = 'all') AND project_id IS NULL",
                vec![scope.into()],
            )
            .await
            .unwrap_or_default(),
    };

    let mut channel_ids = std::collections::BTreeSet::<i64>::new();
    for r in rules {
        if is_recovery && !r.get_bool("notify_on_recovery").unwrap_or(true) {
            continue;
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
            AsyncSmtpTransport::<Tokio1Executor>::relay(smtp_host)?.port(smtp_port)
        } else {
            AsyncSmtpTransport::<Tokio1Executor>::starttls_relay(smtp_host)?.port(smtp_port)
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
}
