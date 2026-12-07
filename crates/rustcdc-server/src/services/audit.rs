use crate::db::{now_iso, MetaDb};
use serde_json::Value;

#[allow(clippy::too_many_arguments)]
pub async fn record_audit(
    db: &MetaDb,
    project_id: Option<i64>,
    actor_id: Option<i64>,
    actor_name: Option<&str>,
    actor_ip: Option<&str>,
    action: &str,
    resource_type: &str,
    resource_id: Option<i64>,
    detail: Value,
) {
    let detail_str = serde_json::to_string(&detail).unwrap_or_else(|_| "{}".to_string());
    let res = db
        .execute(
            "INSERT INTO audit_logs (project_id, actor_id, actor_name, actor_ip, action, resource_type, resource_id, detail_json, created_at) \
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            vec![
                project_id.into(),
                actor_id.into(),
                actor_name.into(),
                actor_ip.into(),
                action.into(),
                resource_type.into(),
                resource_id.into(),
                Some(detail_str).into(),
                now_iso().into(),
            ],
        )
        .await;
    if let Err(e) = res {
        tracing::warn!("Failed to record audit log ({} {}): {}", action, resource_type, e);
    }
}
