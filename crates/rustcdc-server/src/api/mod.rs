pub mod agent;
pub mod alerts;
pub mod auth;
pub mod cluster;
pub mod datasources;
pub mod iam;
pub mod install;
pub mod lineage;
pub mod middleware;
pub mod migration;
pub mod runs_and_obs;
pub mod sso;
pub mod task_merge;
pub mod task_ops;
pub mod tasks;

use crate::AppState;
use axum::{
    extract::State,
    http::{header, HeaderMap, StatusCode, Uri},
    response::{IntoResponse, Response},
    routing::get,
    Json, Router,
};
use rust_embed::Embed;
use serde_json::{json, Value};
use tower_http::cors::{Any, CorsLayer};
use tower_http::trace::TraceLayer;

/// Embedded Ant Design React SPA built from `web/dist`.
/// At dev time before `web/dist` is built, `web/dist` contains a placeholder `index.html`.
#[derive(Embed)]
#[folder = "../../web/dist"]
struct WebAssets;

fn is_hidden_web_asset(path: &str) -> bool {
    path.split('/').any(|seg| seg.starts_with('.'))
}

pub fn build_router(state: AppState) -> Router {
    let api_v1 = Router::new()
        .route("/openapi.json", get(openapi_spec))
        .route("/grafana-dashboard.json", get(grafana_dashboard))
        .nest("/auth", auth::router())
        .nest("/agent", agent::router())
        .merge(install::installed_router())
        .merge(iam::router())
        .merge(sso::router())
        .merge(datasources::router())
        .merge(lineage::router())
        .merge(tasks::router())
        .merge(task_merge::router())
        .merge(migration::router())
        .merge(task_ops::router())
        .merge(runs_and_obs::router())
        .merge(cluster::router())
        .merge(alerts::router());

    let cors = CorsLayer::new()
        .allow_origin(Any)
        .allow_methods(Any)
        .allow_headers(Any);

    Router::new()
        .route("/healthz", get(healthz))
        .route("/metrics", get(prometheus_metrics))
        .nest("/api/v1", api_v1)
        .fallback(serve_embedded_spa)
        .layer(cors)
        .layer(TraceLayer::new_for_http())
        .with_state(state)
}

async fn healthz(State(state): State<AppState>) -> impl IntoResponse {
    Json(json!({
        "status": "ok",
        "service": "rustcdc-server",
        "version": env!("CARGO_PKG_VERSION"),
        "db_dialect": state.db.dialect().as_str(),
    }))
}

async fn openapi_spec() -> impl IntoResponse {
    let mut paths = serde_json::Map::new();
    for (path, spec) in [
        ("/healthz", json!({ "get": { "summary": "Service health check" } })),
        ("/metrics", json!({ "get": { "summary": "Prometheus granular metrics scrape endpoint (optional Bearer token)" } })),
        ("/api/v1/grafana-dashboard.json", json!({ "get": { "summary": "Download official Grafana dashboard template" } })),
        ("/api/v1/install/status", json!({ "get": { "summary": "First-boot installation & schema version status" } })),
        ("/api/v1/system/migrations", json!({ "get": { "summary": "Inspect database dialect, config path, and applied schema migrations" } })),
        ("/api/v1/auth/status", json!({ "get": { "summary": "Initialization status" } })),
        ("/api/v1/auth/login", json!({ "post": { "summary": "Login and issue JWT + Refresh token" } })),
        ("/api/v1/auth/me", json!({ "get": { "summary": "Current user profile and workspace roles" } })),
        ("/api/v1/auth/sso/providers", json!({ "get": { "summary": "List enabled OIDC/OAuth2 SSO providers for login" } })),
        ("/api/v1/auth/sso/{id}/authorize", json!({ "get": { "summary": "Redirect to OIDC/OAuth2 authorization endpoint" } })),
        ("/api/v1/auth/sso/{id}/callback", json!({ "get": { "summary": "OIDC/OAuth2 authorization code callback" } })),
        ("/api/v1/sso-providers", json!({ "get": { "summary": "Admin list SSO providers" }, "post": { "summary": "Create OIDC/OAuth2 SSO provider" } })),
        ("/api/v1/engines", json!({ "get": { "summary": format!("Supported connector capabilities matrix ({} engines)", crate::domain::engines::engine_capabilities().len()) } })),
        ("/api/v1/projects/{pid}/data-sources", json!({ "get": { "summary": "List data sources" }, "post": { "summary": "Create data source" } })),
        ("/api/v1/projects/{pid}/data-sources/{id}/clone", json!({ "post": { "summary": "Clone data source with encrypted secrets intact" } })),
        ("/api/v1/projects/{pid}/lineage", json!({ "get": { "summary": "Project-wide cross-task data lineage DAG (database/table/field)" } })),
        ("/api/v1/projects/{pid}/data-sources/export", json!({ "get": { "summary": "Export redacted data source templates" } })),
        ("/api/v1/projects/{pid}/data-sources/import", json!({ "post": { "summary": "Batch import data sources" } })),
        ("/api/v1/projects/{pid}/data-sources/{id}/test", json!({ "post": { "summary": "Test data source connectivity" } })),
        ("/api/v1/projects/{pid}/data-sources/{id}/preflight", json!({ "post": { "summary": "Run live CDC preflight checks" } })),
        ("/api/v1/projects/{pid}/acls", json!({ "get": { "summary": "List fine-grained resource ACLs" }, "post": { "summary": "Grant or deny resource-level ACL" } })),
        ("/api/v1/projects/{pid}/tasks", json!({ "get": { "summary": "List realtime/offline sync tasks" }, "post": { "summary": "Create sync task" } })),
        ("/api/v1/projects/{pid}/tasks/merge-preview", json!({ "post": { "summary": "Preview lossless merge plan and conflicts for 2+ same-source/same-target realtime tasks" } })),
        ("/api/v1/projects/{pid}/tasks/merge", json!({ "post": { "summary": "Synthesize a new unsubmitted draft realtime task merged from 2+ compatible tasks" } })),
        ("/api/v1/projects/{pid}/migration/profiles", json!({ "get": { "summary": "List saved encrypted cloud migration profiles" }, "post": { "summary": "Create encrypted Tencent/Aliyun migration profile" } })),
        ("/api/v1/projects/{pid}/migration/profiles/{id}", json!({ "put": { "summary": "Update saved migration profile" }, "delete": { "summary": "Delete saved migration profile" } })),
        ("/api/v1/projects/{pid}/migration/profiles/{id}/test", json!({ "post": { "summary": "Test saved cloud migration profile connectivity" } })),
        ("/api/v1/projects/{pid}/migration/test", json!({ "post": { "summary": "Test Tencent WeData / Aliyun DataWorks / Aliyun DTS credentials" } })),
        ("/api/v1/projects/{pid}/migration/discover", json!({ "post": { "summary": "Read-only discovery of remote cloud tasks and data sources" } })),
        ("/api/v1/projects/{pid}/migration/preview", json!({ "post": { "summary": "Convert selected cloud tasks to RustCDC draft previews" } })),
        ("/api/v1/projects/{pid}/migration/import", json!({ "post": { "summary": "Import previewed cloud tasks as unsubmitted RustCDC drafts" } })),
        ("/api/v1/projects/{pid}/transform/preview", json!({ "post": { "summary": "Dry-run field mapping, transform pipelines, and row filters" } })),
        ("/api/v1/projects/{pid}/parse-json-schema", json!({ "post": { "summary": "Parse sample JSON or JSON Schema into flattened JSONPath field mapping candidates" } })),
        ("/api/v1/projects/{pid}/tasks/{id}/submit", json!({ "post": { "summary": "Publish task version" } })),
        ("/api/v1/projects/{pid}/tasks/{id}/start", json!({ "post": { "summary": "Start realtime CDC task" } })),
        ("/api/v1/projects/{pid}/tasks/{id}/pause", json!({ "post": { "summary": "Pause realtime CDC task" } })),
        ("/api/v1/projects/{pid}/tasks/{id}/stop", json!({ "post": { "summary": "Stop realtime CDC task" } })),
        ("/api/v1/projects/{pid}/tasks/{id}/run-now", json!({ "post": { "summary": "Trigger offline task immediately" } })),
        ("/api/v1/projects/{pid}/tasks/{id}/backfill", json!({ "post": { "summary": "Expand and trigger historical backfill" } })),
        ("/api/v1/projects/{pid}/tasks/{id}/precheck", json!({ "post": { "summary": "Run pre-start type, length, PK, and NOT NULL compatibility precheck" } })),
        ("/api/v1/projects/{pid}/tasks/{id}/promote-realtime", json!({ "post": { "summary": "Promote offline sync task to realtime CDC task with lossless pre-snapshot anchor" } })),
        ("/api/v1/projects/{pid}/tasks/{id}/dirty-records/{dirty_id}/replay", json!({ "post": { "summary": "Edit and directly replay a single dirty record to target table" } })),
        ("/api/v1/projects/{pid}/tasks/{id}/reconcile", json!({ "post": { "summary": "Trigger data/schema/index reconciliation" } })),
        ("/api/v1/projects/{pid}/tasks/{id}/reconcile/diff-detail", json!({ "post": { "summary": "Inspect live 3-column field value diffs for mismatched keys" } })),
        ("/api/v1/projects/{pid}/tasks/{id}/reconcile/repair", json!({ "post": { "summary": "Repair mismatched diff primary keys (with reverse-delete guard)" } })),
        ("/api/v1/projects/{pid}/tasks/{id}/versions/diff", json!({ "get": { "summary": "Diff two task versions" } })),
        ("/api/v1/projects/{pid}/runs/{run_id}/logs/stream", json!({ "get": { "summary": "SSE real-time run log stream" } })),
        ("/api/v1/projects/{pid}/alert-channels", json!({ "get": { "summary": "List alert channels" }, "post": { "summary": "Create Feishu/DingTalk/WeCom/Slack/Webhook/Email channel" } })),
        ("/api/v1/projects/{pid}/alert-rules", json!({ "get": { "summary": "List alert rules" }, "post": { "summary": "Create alert rule" } })),
        ("/api/v1/projects/{pid}/alert-incidents", json!({ "get": { "summary": "List alert incidents" } })),
        ("/api/v1/resource-groups", json!({ "get": { "summary": "List resource groups" }, "post": { "summary": "Create resource group" } })),
        ("/api/v1/nodes", json!({ "get": { "summary": "List execution agent nodes" }, "post": { "summary": "Register agent node" } })),
        ("/api/v1/audit-logs", json!({ "get": { "summary": "Query platform audit logs" } })),
    ] {
        paths.insert(path.to_string(), spec);
    }

    Json(json!({
        "openapi": "3.1.0",
        "info": {
            "title": "RustCDC OpenAPI",
            "version": env!("CARGO_PKG_VERSION"),
            "license": { "name": "Apache-2.0" },
            "description": "Rust-native high-performance heterogenous CDC & data integration platform control plane API."
        },
        "components": {
            "securitySchemes": {
                "BearerAuth": { "type": "http", "scheme": "bearer", "bearerFormat": "JWT or rcdc_pat_*" }
            }
        },
        "security": [{ "BearerAuth": [] }],
        "paths": Value::Object(paths)
    }))
}

async fn grafana_dashboard() -> impl IntoResponse {
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/json; charset=utf-8")],
        include_str!("../../../../deploy/grafana/rustcdc-dashboard.json"),
    )
}

fn prom_escape(s: &str) -> String {
    s.replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace(['\r', '\n'], " ")
}

async fn prometheus_metrics(State(state): State<AppState>, headers: HeaderMap) -> Response {
    if let Some(ref expected) = state.metrics_token {
        let provided = headers
            .get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.strip_prefix("Bearer "))
            .unwrap_or("");
        if !crate::crypto::constant_time_str_eq(provided, expected) {
            return (
                StatusCode::UNAUTHORIZED,
                [(header::WWW_AUTHENTICATE, "Bearer")],
                "unauthorized: valid RUSTCDC_METRICS_TOKEN required",
            )
                .into_response();
        }
    }

    let nodes_total = state
        .db
        .fetch_count("SELECT COUNT(*) AS cnt FROM agent_nodes", vec![])
        .await
        .unwrap_or(0);
    let nodes_online = state
        .db
        .fetch_count(
            "SELECT COUNT(*) AS cnt FROM agent_nodes WHERE status = 'online'",
            vec![],
        )
        .await
        .unwrap_or(0);
    let tasks_total = state
        .db
        .fetch_count("SELECT COUNT(*) AS cnt FROM sync_tasks", vec![])
        .await
        .unwrap_or(0);
    let tasks_running = state
        .db
        .fetch_count(
            "SELECT COUNT(*) AS cnt FROM sync_tasks WHERE status IN ('starting', 'running', 'running_snapshot', 'running_incremental')",
            vec![],
        )
        .await
        .unwrap_or(0);
    let tasks_failed = state
        .db
        .fetch_count(
            "SELECT COUNT(*) AS cnt FROM sync_tasks WHERE status = 'failed'",
            vec![],
        )
        .await
        .unwrap_or(0);
    let alerts_firing = state
        .db
        .fetch_count(
            "SELECT COUNT(*) AS cnt FROM alert_incidents WHERE status = 'firing'",
            vec![],
        )
        .await
        .unwrap_or(0);

    let mut body = format!(
        "# HELP rustcdc_nodes_total Total registered agent nodes\n\
         # TYPE rustcdc_nodes_total gauge\n\
         rustcdc_nodes_total {nodes_total}\n\
         # HELP rustcdc_nodes_online Currently online agent nodes\n\
         # TYPE rustcdc_nodes_online gauge\n\
         rustcdc_nodes_online {nodes_online}\n\
         # HELP rustcdc_tasks_total Total configured sync tasks\n\
         # TYPE rustcdc_tasks_total gauge\n\
         rustcdc_tasks_total {tasks_total}\n\
         # HELP rustcdc_tasks_running Currently running realtime sync tasks\n\
         # TYPE rustcdc_tasks_running gauge\n\
         rustcdc_tasks_running {tasks_running}\n\
         # HELP rustcdc_tasks_failed Currently failed sync tasks\n\
         # TYPE rustcdc_tasks_failed gauge\n\
         rustcdc_tasks_failed {tasks_failed}\n\
         # HELP rustcdc_alerts_firing Active firing alert incidents\n\
         # TYPE rustcdc_alerts_firing gauge\n\
         rustcdc_alerts_firing {alerts_firing}\n"
    );

    // Per-node granular gauges (grouped by metric family for OpenMetrics/Prometheus compliance)
    if let Ok(node_rows) = state
        .db
        .fetch_all(
            "SELECT id, name, status, cpu_usage, mem_usage_mb, used_slots, max_slots FROM agent_nodes ORDER BY id ASC",
            vec![],
        )
        .await
    {
        if !node_rows.is_empty() {
            let mut cpu_lines = String::new();
            let mut mem_lines = String::new();
            let mut used_lines = String::new();
            let mut max_lines = String::new();
            for r in node_rows {
                let id = r.get_i64("id").unwrap_or(0);
                let name = prom_escape(&r.get_str("name").unwrap_or_default());
                let st = prom_escape(&r.get_str("status").unwrap_or_default());
                let cpu = r.get_f64("cpu_usage").unwrap_or(0.0);
                let mem = r.get_i64("mem_usage_mb").unwrap_or(0);
                let used = r.get_i64("used_slots").unwrap_or(0);
                let max_s = r.get_i64("max_slots").unwrap_or(0);
                cpu_lines.push_str(&format!(
                    "rustcdc_node_cpu_percent{{node_id=\"{id}\",name=\"{name}\",status=\"{st}\"}} {cpu:.2}\n"
                ));
                mem_lines.push_str(&format!(
                    "rustcdc_node_memory_mb{{node_id=\"{id}\",name=\"{name}\"}} {mem}\n"
                ));
                used_lines.push_str(&format!(
                    "rustcdc_node_used_slots{{node_id=\"{id}\",name=\"{name}\"}} {used}\n"
                ));
                max_lines.push_str(&format!(
                    "rustcdc_node_max_slots{{node_id=\"{id}\",name=\"{name}\"}} {max_s}\n"
                ));
            }
            body.push_str("# HELP rustcdc_node_cpu_percent Agent node CPU usage percentage\n# TYPE rustcdc_node_cpu_percent gauge\n");
            body.push_str(&cpu_lines);
            body.push_str("# HELP rustcdc_node_memory_mb Agent node memory usage in MB\n# TYPE rustcdc_node_memory_mb gauge\n");
            body.push_str(&mem_lines);
            body.push_str("# HELP rustcdc_node_used_slots Agent node occupied worker slots\n# TYPE rustcdc_node_used_slots gauge\n");
            body.push_str(&used_lines);
            body.push_str("# HELP rustcdc_node_max_slots Agent node max worker slots\n# TYPE rustcdc_node_max_slots gauge\n");
            body.push_str(&max_lines);
        }
    }

    // Per-task realtime telemetry gauges (grouped by metric family for OpenMetrics/Prometheus compliance)
    if let Ok(task_rows) = state
        .db
        .fetch_all(
            "SELECT id, name, source_engine, target_engine, status FROM sync_tasks WHERE sync_mode = 'realtime' ORDER BY id ASC LIMIT 200",
            vec![],
        )
        .await
    {
        if !task_rows.is_empty() {
            let task_ids: Vec<i64> = task_rows
                .iter()
                .filter_map(|t| t.get_i64("id").ok())
                .collect();
            let mut latest_runs: std::collections::HashMap<i64, crate::db::DbRow> =
                std::collections::HashMap::with_capacity(task_ids.len());
            if !task_ids.is_empty() {
                let ph = vec!["?"; task_ids.len()].join(", ");
                let sql = format!(
                    "SELECT r.task_id, r.business_lag_ms, r.transport_lag_ms, r.backpressure_pct, r.rss_mb, r.telemetry_json \
                     FROM sync_runs r \
                     INNER JOIN (SELECT task_id, MAX(id) AS max_id FROM sync_runs WHERE task_id IN ({}) GROUP BY task_id) latest \
                     ON r.id = latest.max_id",
                    ph
                );
                let params: Vec<crate::db::DbParam> =
                    task_ids.iter().copied().map(Into::into).collect();
                if let Ok(run_rows) = state.db.fetch_all(&sql, params).await {
                    for lr in run_rows {
                        if let Ok(tid) = lr.get_i64("task_id") {
                            latest_runs.insert(tid, lr);
                        }
                    }
                }
            }
            let mut rps_lines = String::new();
            let mut bps_lines = String::new();
            let mut blag_lines = String::new();
            let mut tlag_lines = String::new();
            let mut bp_lines = String::new();
            let mut rss_lines = String::new();
            for t in task_rows {
                let tid = t.get_i64("id").unwrap_or(0);
                let name = prom_escape(&t.get_str("name").unwrap_or_default());
                let src = prom_escape(&t.get_str("source_engine").unwrap_or_default());
                let tgt = prom_escape(&t.get_str("target_engine").unwrap_or_default());
                let st = prom_escape(&t.get_str("status").unwrap_or_default());
                if let Some(lr) = latest_runs.get(&tid) {
                    let telem = lr.get_json("telemetry_json");
                    let rps = telem.get("rows_per_sec").and_then(|v| v.as_f64()).unwrap_or(0.0);
                    let bps = telem.get("bytes_per_sec").and_then(|v| v.as_f64()).unwrap_or(0.0);
                    let blag = lr.get_i64("business_lag_ms").unwrap_or(0);
                    let tlag = lr.get_i64("transport_lag_ms").unwrap_or(0);
                    let bp = lr.get_f64("backpressure_pct").unwrap_or(0.0);
                    let rss = lr.get_f64("rss_mb").unwrap_or(0.0);
                    rps_lines.push_str(&format!(
                        "rustcdc_task_rps{{task_id=\"{tid}\",name=\"{name}\",source=\"{src}\",target=\"{tgt}\",status=\"{st}\"}} {rps:.2}\n"
                    ));
                    bps_lines.push_str(&format!(
                        "rustcdc_task_bps{{task_id=\"{tid}\",name=\"{name}\"}} {bps:.2}\n"
                    ));
                    blag_lines.push_str(&format!(
                        "rustcdc_task_business_lag_ms{{task_id=\"{tid}\",name=\"{name}\"}} {blag}\n"
                    ));
                    tlag_lines.push_str(&format!(
                        "rustcdc_task_transport_lag_ms{{task_id=\"{tid}\",name=\"{name}\"}} {tlag}\n"
                    ));
                    bp_lines.push_str(&format!(
                        "rustcdc_task_backpressure_percent{{task_id=\"{tid}\",name=\"{name}\"}} {bp:.2}\n"
                    ));
                    rss_lines.push_str(&format!(
                        "rustcdc_task_rss_mb{{task_id=\"{tid}\",name=\"{name}\"}} {rss:.2}\n"
                    ));
                }
            }
            if !rps_lines.is_empty() {
                body.push_str("# HELP rustcdc_task_rps Realtime task throughput in rows per second\n# TYPE rustcdc_task_rps gauge\n");
                body.push_str(&rps_lines);
                body.push_str("# HELP rustcdc_task_bps Realtime task throughput in bytes per second\n# TYPE rustcdc_task_bps gauge\n");
                body.push_str(&bps_lines);
                body.push_str("# HELP rustcdc_task_business_lag_ms Realtime task business lag in milliseconds\n# TYPE rustcdc_task_business_lag_ms gauge\n");
                body.push_str(&blag_lines);
                body.push_str("# HELP rustcdc_task_transport_lag_ms Realtime task transport lag in milliseconds\n# TYPE rustcdc_task_transport_lag_ms gauge\n");
                body.push_str(&tlag_lines);
                body.push_str("# HELP rustcdc_task_backpressure_percent Realtime task worker backpressure percentage\n# TYPE rustcdc_task_backpressure_percent gauge\n");
                body.push_str(&bp_lines);
                body.push_str("# HELP rustcdc_task_rss_mb Realtime task worker RSS memory in MB\n# TYPE rustcdc_task_rss_mb gauge\n");
                body.push_str(&rss_lines);
            }
        }
    }

    (
        StatusCode::OK,
        [(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        body,
    )
        .into_response()
}

pub(crate) async fn serve_embedded_spa(uri: Uri) -> Response {
    let path = uri.path().trim_start_matches('/');
    if path.starts_with("api/") {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "code": "NOT_FOUND", "detail": "API endpoint not found" })),
        )
            .into_response();
    }

    let asset_path = if path.is_empty() { "index.html" } else { path };
    if is_hidden_web_asset(asset_path) {
        return StatusCode::NOT_FOUND.into_response();
    }
    if let Some(content) = WebAssets::get(asset_path) {
        let mime = mime_guess::from_path(asset_path).first_or_octet_stream();
        return (
            StatusCode::OK,
            [(header::CONTENT_TYPE, mime.as_ref())],
            content.data.into_owned(),
        )
            .into_response();
    }

    // SPA client-side routing fallback to index.html
    if let Some(index) = WebAssets::get("index.html") {
        return (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "text/html; charset=utf-8")],
            index.data.into_owned(),
        )
            .into_response();
    }

    (
        StatusCode::NOT_FOUND,
        "RustCDC Web UI bundle not found. Run `npm run build` in web/.",
    )
        .into_response()
}

#[cfg(test)]
mod web_asset_tests {
    use super::is_hidden_web_asset;

    #[test]
    fn web_assets_blocks_hidden_dotfiles() {
        assert!(is_hidden_web_asset(".gitkeep"));
        assert!(is_hidden_web_asset("assets/.DS_Store"));
        assert!(!is_hidden_web_asset("index.html"));
        assert!(!is_hidden_web_asset("assets/index.js"));
    }
}
