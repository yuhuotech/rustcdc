pub mod agent;
pub mod alerts;
pub mod auth;
pub mod cluster;
pub mod datasources;
pub mod iam;
pub mod middleware;
pub mod runs_and_obs;
pub mod task_ops;
pub mod tasks;

use crate::AppState;
use axum::{
    extract::State,
    http::{header, StatusCode, Uri},
    response::{IntoResponse, Response},
    routing::get,
    Json, Router,
};
use rust_embed::Embed;
use serde_json::json;
use tower_http::cors::{Any, CorsLayer};
use tower_http::trace::TraceLayer;

/// Embedded Ant Design React SPA built from `web/dist`.
/// At dev time before `web/dist` is built, `web/dist` contains a placeholder `index.html`.
#[derive(Embed)]
#[folder = "../../web/dist"]
struct WebAssets;

pub fn build_router(state: AppState) -> Router {
    let api_v1 = Router::new()
        .route("/openapi.json", get(openapi_spec))
        .nest("/auth", auth::router())
        .nest("/agent", agent::router())
        .merge(iam::router())
        .merge(datasources::router())
        .merge(tasks::router())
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
        "paths": {
            "/healthz": { "get": { "summary": "Service health check" } },
            "/metrics": { "get": { "summary": "Prometheus metrics scrape endpoint" } },
            "/api/v1/auth/status": { "get": { "summary": "Initialization status" } },
            "/api/v1/auth/login": { "post": { "summary": "Login and issue JWT + Refresh token" } },
            "/api/v1/auth/me": { "get": { "summary": "Current user profile and workspace roles" } },
            "/api/v1/engines": { "get": { "summary": "Supported connector capabilities matrix (8 engines)" } },
            "/api/v1/projects/{pid}/data-sources": { "get": { "summary": "List data sources" }, "post": { "summary": "Create data source" } },
            "/api/v1/projects/{pid}/data-sources/{id}/test": { "post": { "summary": "Test data source connectivity" } },
            "/api/v1/projects/{pid}/data-sources/{id}/preflight": { "post": { "summary": "Run live CDC preflight checks" } },
            "/api/v1/projects/{pid}/tasks": { "get": { "summary": "List realtime/offline sync tasks" }, "post": { "summary": "Create sync task" } },
            "/api/v1/projects/{pid}/tasks/{id}/submit": { "post": { "summary": "Publish task version" } },
            "/api/v1/projects/{pid}/tasks/{id}/start": { "post": { "summary": "Start realtime CDC task" } },
            "/api/v1/projects/{pid}/tasks/{id}/pause": { "post": { "summary": "Pause realtime CDC task" } },
            "/api/v1/projects/{pid}/tasks/{id}/stop": { "post": { "summary": "Stop realtime CDC task" } },
            "/api/v1/projects/{pid}/tasks/{id}/run-now": { "post": { "summary": "Trigger offline task immediately" } },
            "/api/v1/projects/{pid}/tasks/{id}/backfill": { "post": { "summary": "Expand and trigger historical backfill" } },
            "/api/v1/projects/{pid}/tasks/{id}/reconcile": { "post": { "summary": "Trigger data reconciliation" } },
            "/api/v1/projects/{pid}/tasks/{id}/reconcile/repair": { "post": { "summary": "Repair mismatched diff primary keys" } },
            "/api/v1/projects/{pid}/tasks/{id}/versions/diff": { "get": { "summary": "Diff two task versions" } },
            "/api/v1/projects/{pid}/runs/{run_id}/logs/stream": { "get": { "summary": "SSE real-time run log stream" } },
            "/api/v1/projects/{pid}/alert-channels": { "get": { "summary": "List alert channels" }, "post": { "summary": "Create Feishu/DingTalk/WeCom/Slack/Webhook/Email channel" } },
            "/api/v1/projects/{pid}/alert-rules": { "get": { "summary": "List alert rules" }, "post": { "summary": "Create alert rule" } },
            "/api/v1/projects/{pid}/alert-incidents": { "get": { "summary": "List alert incidents" } },
            "/api/v1/resource-groups": { "get": { "summary": "List resource groups" }, "post": { "summary": "Create resource group" } },
            "/api/v1/nodes": { "get": { "summary": "List execution agent nodes" }, "post": { "summary": "Register agent node" } },
            "/api/v1/audit-logs": { "get": { "summary": "Query platform audit logs" } }
        }
    }))
}

async fn prometheus_metrics(State(state): State<AppState>) -> impl IntoResponse {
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

    let body = format!(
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

    (
        StatusCode::OK,
        [(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        body,
    )
}

async fn serve_embedded_spa(uri: Uri) -> Response {
    let path = uri.path().trim_start_matches('/');
    if path.starts_with("api/") {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "code": "NOT_FOUND", "detail": "API endpoint not found" })),
        )
            .into_response();
    }

    let asset_path = if path.is_empty() { "index.html" } else { path };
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
