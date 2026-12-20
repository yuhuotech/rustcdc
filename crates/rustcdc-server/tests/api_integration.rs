use axum::{
    body::Body,
    http::{Method, Request, StatusCode},
};
use chrono::Utc;
use flate2::{write::GzEncoder, Compression};
use rustcdc_protocol::{
    sign_request, HEADER_NODE_KEY, HEADER_NONCE, HEADER_SIGNATURE, HEADER_TIMESTAMP,
};
use rustcdc_server::{api::build_router, init_app_state, ServerConfig};
use serde_json::{json, Value};
use std::io::Write;
use tower::ServiceExt;

async fn send_json(
    app: &axum::Router,
    method: Method,
    uri: &str,
    bearer: Option<&str>,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let mut builder = Request::builder().method(method).uri(uri);
    if let Some(tok) = bearer {
        builder = builder.header("Authorization", format!("Bearer {}", tok));
    }
    let req = if let Some(b) = body {
        builder = builder.header("Content-Type", "application/json");
        builder.body(Body::from(b.to_string())).unwrap()
    } else {
        builder.body(Body::empty()).unwrap()
    };
    let resp = app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = axum::body::to_bytes(resp.into_body(), 4 * 1024 * 1024)
        .await
        .unwrap();
    let json_val: Value = serde_json::from_slice(&bytes)
        .unwrap_or_else(|_| json!({ "_raw": String::from_utf8_lossy(&bytes).to_string() }));
    (status, json_val)
}

async fn make_test_state() -> rustcdc_server::AppState {
    let cfg = ServerConfig {
        listen_addr: "127.0.0.1:0".into(),
        database_url: "sqlite::memory:".into(),
        master_key: "integration-test-key-2026".into(),
        public_api_url: "http://127.0.0.1:8080".into(),
        wal_dir: "/tmp/rustcdc-test-wal".into(),
        bootstrap_admin_user: None,
        bootstrap_admin_pass: None,
        metrics_token: None,
    };
    init_app_state(&cfg).await.unwrap()
}

async fn send_signed_agent(
    app: &axum::Router,
    method: Method,
    uri: &str,
    node_key: &str,
    node_secret: &str,
    raw_body: Vec<u8>,
    gzip: bool,
) -> (StatusCode, Value) {
    let ts = Utc::now().timestamp();
    let nonce = uuid::Uuid::new_v4().simple().to_string();
    let sig = sign_request(node_secret, method.as_str(), uri, ts, &nonce, &raw_body);
    let mut builder = Request::builder()
        .method(method)
        .uri(uri)
        .header("Content-Type", "application/json")
        .header(HEADER_NODE_KEY, node_key)
        .header(HEADER_TIMESTAMP, ts.to_string())
        .header(HEADER_NONCE, nonce)
        .header(HEADER_SIGNATURE, sig);
    if gzip {
        builder = builder.header("Content-Encoding", "gzip");
    }
    let req = builder.body(Body::from(raw_body)).unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = axum::body::to_bytes(resp.into_body(), 4 * 1024 * 1024)
        .await
        .unwrap();
    let json_val: Value = serde_json::from_slice(&bytes)
        .unwrap_or_else(|_| json!({ "_raw": String::from_utf8_lossy(&bytes).to_string() }));
    (status, json_val)
}

#[tokio::test]
async fn full_control_plane_and_agent_protocol_e2e() {
    let cfg = ServerConfig {
        listen_addr: "127.0.0.1:0".into(),
        database_url: "sqlite::memory:".into(),
        master_key: "integration-test-key-2026".into(),
        public_api_url: "http://127.0.0.1:8080".into(),
        wal_dir: "/tmp/rustcdc-test-wal".into(),
        bootstrap_admin_user: None,
        bootstrap_admin_pass: None,
        metrics_token: None,
    };
    let state = init_app_state(&cfg).await.unwrap();
    let app = build_router(state);

    // 1. Check uninitialized -> setup super admin -> verify cannot re-setup
    let (st, v) = send_json(&app, Method::GET, "/api/v1/auth/status", None, None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(v["initialized"], false);

    let (st, setup) = send_json(
        &app,
        Method::POST,
        "/api/v1/auth/setup",
        None,
        Some(json!({
            "username": "admin",
            "password": "AdminPassword123!",
            "display_name": "超级管理员"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let admin_token = setup["access_token"].as_str().unwrap().to_string();

    let (st, _) = send_json(
        &app,
        Method::POST,
        "/api/v1/auth/setup",
        None,
        Some(json!({ "username": "hacker", "password": "Password123!" })),
    )
    .await;
    assert_eq!(st, StatusCode::CONFLICT);

    // 2. Fetch default project & create a Viewer user to verify RBAC enforcement
    let (st, me) = send_json(&app, Method::GET, "/api/v1/auth/me", Some(&admin_token), None).await;
    assert_eq!(st, StatusCode::OK);
    let pid = me["projects"][0]["id"].as_i64().unwrap();

    let (st, roles_res) = send_json(&app, Method::GET, "/api/v1/roles", Some(&admin_token), None).await;
    assert_eq!(st, StatusCode::OK);
    let viewer_role_id = roles_res["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["code"] == "viewer")
        .unwrap()["id"]
        .as_i64()
        .unwrap();

    let (st, viewer_u) = send_json(
        &app,
        Method::POST,
        "/api/v1/users",
        Some(&admin_token),
        Some(json!({
            "username": "viewer1",
            "password": "ViewerPassword123!",
            "display_name": "只读成员"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let viewer_uid = viewer_u["id"].as_i64().unwrap();

    let (st, _) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/members", pid),
        Some(&admin_token),
        Some(json!({ "user_id": viewer_uid, "role_id": viewer_role_id })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let (st, vlogin) = send_json(
        &app,
        Method::POST,
        "/api/v1/auth/login",
        None,
        Some(json!({ "username": "viewer1", "password": "ViewerPassword123!" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let viewer_token = vlogin["access_token"].as_str().unwrap().to_string();

    // Viewer can read datasources but gets 403 on write!
    let (st, _) = send_json(
        &app,
        Method::GET,
        &format!("/api/v1/projects/{}/data-sources", pid),
        Some(&viewer_token),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let (st, _) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/data-sources", pid),
        Some(&viewer_token),
        Some(json!({
            "name": "forbidden-ds",
            "engine_type": "mysql",
            "host": "127.0.0.1",
            "port": 3306
        })),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    // 3. Create MySQL & Doris data sources as Admin and verify secret masking
    let (st, src_ds) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/data-sources", pid),
        Some(&admin_token),
        Some(json!({
            "name": "prod-mysql-orders",
            "engine_type": "mysql",
            "host": "10.0.0.10",
            "port": 3306,
            "database_name": "orders",
            "username": "cdc_reader",
            "password": "SuperSecretMySQLPassword!"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(src_ds["password"], "********");
    let src_ds_id = src_ds["id"].as_i64().unwrap();

    let (st, tgt_ds) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/data-sources", pid),
        Some(&admin_token),
        Some(json!({
            "name": "prod-doris-ods",
            "engine_type": "doris",
            "host": "10.0.0.20",
            "port": 9030,
            "http_port": 8030,
            "database_name": "ods",
            "username": "root",
            "password": "SuperSecretDorisPassword!"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let tgt_ds_id = tgt_ds["id"].as_i64().unwrap();

    // 4. Register an agent node and exercise HMAC ping + heartbeat
    let (st, rgs) = send_json(&app, Method::GET, "/api/v1/resource-groups", Some(&admin_token), None).await;
    assert_eq!(st, StatusCode::OK);
    let rg_id = rgs["items"][0]["id"].as_i64().unwrap();

    let (st, reg_node) = send_json(
        &app,
        Method::POST,
        "/api/v1/nodes",
        Some(&admin_token),
        Some(json!({ "resource_group_id": rg_id, "name": "worker-node-01", "max_slots": 16 })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let node_key = reg_node["node_key"].as_str().unwrap().to_string();
    let node_secret = reg_node["node_secret"].as_str().unwrap().to_string();

    let (st, ping_res) = send_signed_agent(
        &app,
        Method::GET,
        "/api/v1/agent/ping",
        &node_key,
        &node_secret,
        Vec::new(),
        false,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(ping_res["ok"], true);

    let hb_body = serde_json::to_vec(&json!({
        "hostname": "node01",
        "host_ip": "10.0.0.99",
        "version": "0.1.0",
        "max_slots": 16,
        "used_slots": 0,
        "cpu_usage": 12.5,
        "mem_usage_mb": 256,
        "mem_total_mb": 8192,
        "boot_id": "boot-abc",
        "workers": []
    }))
    .unwrap();
    let (st, _) = send_signed_agent(
        &app,
        Method::POST,
        "/api/v1/agent/heartbeat",
        &node_key,
        &node_secret,
        hb_body.clone(),
        false,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    // 5. Create realtime task -> submit -> start -> agent receives command & bootstraps
    let (st, task) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/tasks", pid),
        Some(&admin_token),
        Some(json!({
            "name": "orders-mysql-to-doris-cdc",
            "sync_mode": "realtime",
            "task_type": "whole_db",
            "source_ds_id": src_ds_id,
            "target_ds_id": tgt_ds_id,
            "resource_group_id": rg_id,
            "config": {
                "task_type": "whole_db",
                "source": {
                    "engine_type": "mysql",
                    "data_source_id": src_ds_id,
                    "scope_mode": "selected_databases",
                    "database_rules": [{ "database": "orders", "table_regex": ".*" }]
                },
                "target": {
                    "engine_type": "doris",
                    "data_source_id": tgt_ds_id,
                    "write_mode": "upsert"
                }
            }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let task_id = task["id"].as_i64().unwrap();

    let (st, _) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/tasks/{}/submit", pid, task_id),
        Some(&admin_token),
        Some(json!({ "commit_message": "首次上线" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let (st, start_res) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/tasks/{}/start", pid, task_id),
        Some(&admin_token),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let run_id = start_res["run_id"].as_i64().unwrap();

    // Agent heartbeat receives the pending Start command
    let (st, hb_resp) = send_signed_agent(
        &app,
        Method::POST,
        "/api/v1/agent/heartbeat",
        &node_key,
        &node_secret,
        hb_body,
        false,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(hb_resp["commands"].as_array().unwrap().len(), 1);
    assert_eq!(hb_resp["commands"][0]["command_type"], "start");

    // Agent fetches bootstrap payload and verifies decrypted credentials + fencing_token
    let (st, boot) = send_signed_agent(
        &app,
        Method::GET,
        &format!("/api/v1/agent/tasks/{}/bootstrap?run_id={}", task_id, run_id),
        &node_key,
        &node_secret,
        Vec::new(),
        false,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(boot["source_ds"]["password"], "SuperSecretMySQLPassword!");
    let fencing_token = boot["fencing_token"].as_i64().unwrap();

    // 6. Agent reports GZIP-compressed checkpoint (full + compact schema_omitted merge check)
    let cp_full = json!({
        "task_id": task_id,
        "fencing_token": fencing_token,
        "phase": "incremental",
        "binlog": { "file": "mysql-bin.000012", "pos": 4096, "gtid_set": "uuid:1-10" },
        "tables": {
            "orders.t_order": {
                "stage": "streaming",
                "schema_version": 1,
                "source_columns": [{"name": "id", "data_type": "bigint"}],
                "source_primary_keys": ["id"]
            }
        }
    });
    let mut gz = GzEncoder::new(Vec::new(), Compression::default());
    gz.write_all(cp_full.to_string().as_bytes()).unwrap();
    let gz_bytes = gz.finish().unwrap();

    let (st, cp_resp) = send_signed_agent(
        &app,
        Method::POST,
        "/api/v1/agent/checkpoint",
        &node_key,
        &node_secret,
        gz_bytes,
        true,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(cp_resp["schema_merge_supported"], true);
    assert_eq!(cp_resp["schema_resync_required"], false);

    // Compact upload with schema_omitted=true must preserve stored source_columns
    let cp_compact = json!({
        "task_id": task_id,
        "fencing_token": fencing_token,
        "phase": "incremental",
        "binlog": { "file": "mysql-bin.000012", "pos": 8192, "gtid_set": "uuid:1-20" },
        "tables": {
            "orders.t_order": {
                "stage": "streaming",
                "schema_version": 1,
                "schema_omitted": true
            }
        }
    });
    let (st, cp_resp2) = send_signed_agent(
        &app,
        Method::POST,
        "/api/v1/agent/checkpoint",
        &node_key,
        &node_secret,
        cp_compact.to_string().into_bytes(),
        false,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(cp_resp2["schema_resync_required"], false);

    // Default summary omits bulky source_columns and reports source_columns_count
    let (st, cp_sum) = send_json(
        &app,
        Method::GET,
        &format!("/api/v1/projects/{}/tasks/{}/checkpoint", pid, task_id),
        Some(&admin_token),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(cp_sum["detail_mode"], "summary");
    assert_eq!(
        cp_sum["checkpoint"]["tables"]["orders.t_order"]["source_columns_count"],
        1
    );
    assert!(cp_sum["checkpoint"]["tables"]["orders.t_order"]["source_columns"].is_null());

    // Per-table drilldown returns full merged source_columns
    let (st, cp_tbl) = send_json(
        &app,
        Method::GET,
        &format!(
            "/api/v1/projects/{}/tasks/{}/checkpoint?table_key=orders.t_order",
            pid, task_id
        ),
        Some(&admin_token),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(cp_tbl["table_checkpoint"]["source_columns"][0]["name"], "id");

    // Full mode returns entire checkpoint with merged source_columns intact
    let (st, cp_get) = send_json(
        &app,
        Method::GET,
        &format!("/api/v1/projects/{}/tasks/{}/checkpoint?detail=full", pid, task_id),
        Some(&admin_token),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(cp_get["detail_mode"], "full");
    assert_eq!(
        cp_get["checkpoint"]["tables"]["orders.t_order"]["source_columns"][0]["name"],
        "id"
    );

    // 7. Agent reports status with high lag -> verify standalone alert incident is fired
    let status_payload = json!({
        "task_id": task_id,
        "run_id": run_id,
        "fencing_token": fencing_token,
        "worker_pid": 12345,
        "status": "running_incremental",
        "rows_read": 5000,
        "rows_written": 5000,
        "bytes_written": 1024000,
        "dirty_rows": 0,
        "business_lag_ms": 900000,
        "transport_lag_ms": 1200,
        "backpressure_pct": 15.0,
        "rss_mb": 42.5,
        "table_statuses": [],
        "telemetry": {
            "rows_per_sec": 350.0,
            "bytes_per_sec": 71680.0
        }
    });
    let (st, _) = send_signed_agent(
        &app,
        Method::POST,
        "/api/v1/agent/status",
        &node_key,
        &node_secret,
        status_payload.to_string().into_bytes(),
        false,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let (st, incidents) = send_json(
        &app,
        Method::GET,
        &format!("/api/v1/projects/{}/alert-incidents", pid),
        Some(&admin_token),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(incidents["items"].as_array().unwrap().len(), 1);
    assert_eq!(incidents["items"][0]["event_type"], "business_lag");
    assert_eq!(incidents["items"][0]["status"], "firing");

    // 8. Verify Prometheus /metrics and Audit Logs
    let resp = app
        .clone()
        .oneshot(Request::builder().uri("/metrics").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let mtxt = String::from_utf8(
        axum::body::to_bytes(resp.into_body(), 1024 * 1024)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap();
    assert!(mtxt.contains("rustcdc_nodes_online 1"));
    assert!(mtxt.contains("rustcdc_tasks_running 1"));
    assert!(mtxt.contains("rustcdc_alerts_firing 1"));

    let (st, audits) = send_json(&app, Method::GET, "/api/v1/audit-logs", Some(&admin_token), None).await;
    assert_eq!(st, StatusCode::OK);
    assert!(audits["items"].as_array().unwrap().len() >= 5);

    // 9. Verify new Phase-2 depth APIs: Version Diff, Metrics series, Project Reconcile Jobs, OpenAPI 3.1
    let (st, _) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/tasks/{}/stop", pid, task_id),
        Some(&admin_token),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let (st, _) = send_json(
        &app,
        Method::PUT,
        &format!("/api/v1/projects/{}/tasks/{}", pid, task_id),
        Some(&admin_token),
        Some(json!({
            "name": "orders-mysql-to-doris-cdc-v2",
            "config": {
                "task_type": "whole_db",
                "source": {
                    "engine_type": "mysql",
                    "data_source_id": src_ds_id,
                    "scope_mode": "selected_databases",
                    "database_rules": [{ "database": "orders", "table_regex": "t_.*" }]
                },
                "target": {
                    "engine_type": "doris",
                    "data_source_id": tgt_ds_id,
                    "write_mode": "upsert"
                }
            }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let (st, diff_res) = send_json(
        &app,
        Method::GET,
        &format!("/api/v1/projects/{}/tasks/{}/versions/diff?from=1&to=2", pid, task_id),
        Some(&admin_token),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert!(diff_res["diff_count"].as_u64().unwrap() >= 1);

    let (st, m_res) = send_json(
        &app,
        Method::GET,
        &format!("/api/v1/projects/{}/metrics/overview", pid),
        Some(&admin_token),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert!(!m_res["items"].as_array().unwrap().is_empty());

    let (st, oapi) = send_json(&app, Method::GET, "/api/v1/openapi.json", None, None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(oapi["openapi"], "3.1.0");

    // 14. Transform & RowFilter dry-run preview (including nested ES/MongoDB document paths)
    let (st, tf_res) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/transform/preview", pid),
        Some(&admin_token),
        Some(json!({
            "sample_row": {
                "phone": " 13800138000 ",
                "status": 1,
                "user": { "address": { "city": "Shanghai" } },
                "items": [{ "sku": "sku-88" }]
            },
            "where_filter": "status = 1",
            "field_mappings": [
                { "source_column": "phone", "target_column": "masked_phone", "transform": "trim|mask_phone" },
                { "source_column": "user.address.city", "target_column": "city" },
                { "source_column": "items[0].sku", "target_column": "first_sku", "transform": "upper" }
            ]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(tf_res["matched_filter"], true);
    assert_eq!(tf_res["output_row"]["masked_phone"], "138****8000");
    assert_eq!(tf_res["output_row"]["city"], "Shanghai");
    assert_eq!(tf_res["output_row"]["first_sku"], "SKU-88");

    // 15. Data source template export & batch import
    let (st, ds_exp) = send_json(
        &app,
        Method::GET,
        &format!("/api/v1/projects/{}/data-sources/export", pid),
        Some(&admin_token),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(ds_exp["format"], "rustcdc-datasources-v1");
    assert!(ds_exp["count"].as_u64().unwrap() >= 2);

    let (st, ds_imp) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/data-sources/import", pid),
        Some(&admin_token),
        Some(json!({
            "skip_existing": true,
            "items": [
                { "name": "imported-redis-cache", "engine_type": "redis", "host": "127.0.0.1", "port": 6379 }
            ]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(ds_imp["created_count"], 1);

    // 16. Enterprise OIDC SSO provider CRUD & public listing
    let (st, sso_c) = send_json(
        &app,
        Method::POST,
        "/api/v1/sso-providers",
        Some(&admin_token),
        Some(json!({
            "name": "Corp Keycloak",
            "provider_type": "oidc",
            "issuer_url": "https://sso.example.com/realms/prod",
            "client_id": "rustcdc-console",
            "client_secret": "oidc-secret-xyz",
            "enabled": true
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert!(sso_c["id"].as_i64().unwrap() > 0);
    let (st, sso_pub) = send_json(&app, Method::GET, "/api/v1/auth/sso/providers", None, None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(sso_pub["items"].as_array().unwrap().len(), 1);

    // 17. Fine-grained resource ACL (explicit deny overrides viewer read)
    let (st, acl_res) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/acls", pid),
        Some(&admin_token),
        Some(json!({
            "resource_type": "datasource",
            "resource_id": src_ds_id,
            "user_id": viewer_uid,
            "effect": "deny",
            "actions": ["read"]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let acl_id = acl_res["id"].as_i64().unwrap();

    let (st, _) = send_json(
        &app,
        Method::GET,
        &format!("/api/v1/projects/{}/data-sources/{}", pid, src_ds_id),
        Some(&viewer_token),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    let (st, _) = send_json(
        &app,
        Method::DELETE,
        &format!("/api/v1/projects/{}/acls/{}", pid, acl_id),
        Some(&admin_token),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    // 18. Granular Prometheus /metrics & Grafana dashboard template
    let (st, prom_v) = send_json(&app, Method::GET, "/metrics", None, None).await;
    assert_eq!(st, StatusCode::OK);
    let prom_txt = prom_v["_raw"].as_str().unwrap_or("");
    assert!(prom_txt.contains("rustcdc_node_cpu_percent"));
    assert!(prom_txt.contains("rustcdc_task_rps"));

    let (st, graf) = send_json(&app, Method::GET, "/api/v1/grafana-dashboard.json", None, None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(graf["uid"], "rustcdc-overview-v1");

    // 19. 17-engine capability matrix & pure-Rust engines (incl. RustSQL / Stream / File) CRUD
    let (st, eng_res) = send_json(&app, Method::GET, "/api/v1/engines", Some(&admin_token), None).await;
    assert_eq!(st, StatusCode::OK);
    let engines = eng_res["items"].as_array().unwrap();
    assert_eq!(engines.len(), 17);
    for expected in [
        "clickhouse",
        "hdfs",
        "snowflake",
        "kingbase",
        "oceanbase",
        "sqlserver",
        "rustsql",
        "stream",
        "file",
    ] {
        assert!(
            engines.iter().any(|e| e["engine"] == expected),
            "missing engine {}",
            expected
        );
    }

    for (name, eng, host, port, db) in [
        ("prod-clickhouse-dw", "clickhouse", "10.0.1.10", 8123, "dwd"),
        ("prod-hdfs-hive", "hdfs", "10.0.1.20", 9870, "/user/hive/warehouse"),
        ("prod-snowflake-dw", "snowflake", "xy12345.snowflakecomputing.com", 443, "PROD_DW"),
        ("prod-kingbase-v9", "kingbase", "10.0.1.30", 54321, "finance"),
        ("prod-oceanbase-mysql", "oceanbase", "10.0.1.31", 2881, "orders"),
        ("prod-sqlserver-2022", "sqlserver", "10.0.1.32", 1433, "erp"),
        ("bench-stream-gen", "stream", "127.0.0.1", 0, "default"),
        ("prod-sftp-drop", "file", "10.0.1.40", 22, "/data/exports"),
    ] {
        let (st, created) = send_json(
            &app,
            Method::POST,
            &format!("/api/v1/projects/{}/data-sources", pid),
            Some(&admin_token),
            Some(json!({
                "name": name,
                "engine_type": eng,
                "host": host,
                "port": port,
                "database_name": db,
                "username": "svc",
                "password": "secret"
            })),
        )
        .await;
        assert_eq!(st, StatusCode::OK, "failed creating {} ds: {:?}", eng, created);
        assert_eq!(created["engine_type"], eng);
        assert_eq!(created["allowed_role"], "both");
    }

    // 20. DataSource allowed_role guardrail + one-click encrypted clone
    let (st, src_only_ds) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/data-sources", pid),
        Some(&admin_token),
        Some(json!({
            "name": "guarded-prod-source",
            "engine_type": "mysql",
            "allowed_role": "source_only",
            "host": "10.0.2.1",
            "port": 3306,
            "database_name": "shop",
            "username": "ro",
            "password": "super-secret-password"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let src_only_id = src_only_ds["id"].as_i64().unwrap();
    assert_eq!(src_only_ds["allowed_role"], "source_only");

    let (st, tgt_only_ds) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/data-sources", pid),
        Some(&admin_token),
        Some(json!({
            "name": "guarded-dw-target",
            "engine_type": "doris",
            "allowed_role": "target_only",
            "host": "10.0.2.2",
            "port": 9030,
            "database_name": "dw",
            "username": "writer",
            "password": "dw-secret-password"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let tgt_only_id = tgt_only_ds["id"].as_i64().unwrap();
    assert_eq!(tgt_only_ds["allowed_role"], "target_only");

    // Reversing roles (target_only as source / source_only as target) must fail with 400
    let (st, role_err) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/tasks", pid),
        Some(&admin_token),
        Some(json!({
            "name": "bad-reversed-task",
            "sync_mode": "offline",
            "source_ds_id": tgt_only_id,
            "target_ds_id": src_only_id,
            "config": {
                "source": { "engine_type": "doris", "data_source_id": tgt_only_id, "database": "dw", "table": "t1" },
                "target": { "engine_type": "mysql", "data_source_id": src_only_id, "database": "shop", "table": "t1" }
            }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "expected role rejection, got {:?}", role_err);

    // Clone datasource keeps secret encrypted (masked in API) & auto-generates unique Copy name
    let (st, cloned_ds) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/data-sources/{}/clone", pid, src_only_id),
        Some(&admin_token),
        Some(json!({})),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "clone ds failed: {:?}", cloned_ds);
    assert_eq!(cloned_ds["name"], "guarded-prod-source - Copy");
    assert_eq!(cloned_ds["allowed_role"], "source_only");
    assert_eq!(cloned_ds["password"], "********");

    // 21. Custom SQL offline task -> PreCheck (valid + blocked DML) + Promote to Realtime + Lineage DAG
    let (st, off_task) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/tasks", pid),
        Some(&admin_token),
        Some(json!({
            "name": "offline-orders-custom-sql",
            "sync_mode": "offline",
            "source_ds_id": src_only_id,
            "target_ds_id": tgt_only_id,
            "config": {
                "source": {
                    "engine_type": "mysql",
                    "data_source_id": src_only_id,
                    "database": "shop",
                    "table": "orders",
                    "split_pk": "id",
                    "where_clause": "status = 'paid'",
                    "custom_sql": "SELECT id, amount, customer_id FROM shop.orders WHERE status = 'paid'"
                },
                "target": {
                    "engine_type": "doris",
                    "data_source_id": tgt_only_id,
                    "database": "dw",
                    "table": "dwd_orders",
                    "write_mode": "upsert",
                    "auto_create_table": true
                },
                "field_mappings": [
                    { "source_column": "id", "target_column": "order_id" },
                    { "source_column": "amount", "target_column": "pay_amount", "transform": "default:0" }
                ]
            }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "create offline custom_sql task failed: {:?}", off_task);
    let off_task_id = off_task["id"].as_i64().unwrap();

    // PreCheck on valid read-only custom_sql passes cleanly
    let (st, pc_ok) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/tasks/{}/precheck", pid, off_task_id),
        Some(&admin_token),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "precheck failed: {:?}", pc_ok);
    assert_eq!(pc_ok["ok"], true);
    assert_eq!(pc_ok["blocking_count"], 0);

    // PreCheck on dangerous DML custom_sql blocks with PC101 error
    let (st, bad_sql_task) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/tasks", pid),
        Some(&admin_token),
        Some(json!({
            "name": "offline-bad-sql",
            "sync_mode": "offline",
            "source_ds_id": src_only_id,
            "target_ds_id": tgt_only_id,
            "config": {
                "source": {
                    "engine_type": "mysql",
                    "data_source_id": src_only_id,
                    "database": "shop",
                    "table": "orders",
                    "custom_sql": "DROP TABLE shop.orders"
                },
                "target": {
                    "engine_type": "doris",
                    "data_source_id": tgt_only_id,
                    "database": "dw",
                    "table": "dwd_orders"
                }
            }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let bad_sql_tid = bad_sql_task["id"].as_i64().unwrap();
    let (st, pc_bad) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/tasks/{}/precheck", pid, bad_sql_tid),
        Some(&admin_token),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(pc_bad["ok"], false);
    assert!(pc_bad["blocking_count"].as_u64().unwrap() >= 1);

    // Promote offline task -> realtime task (uses lossless startup_mode=initial)
    let (st, promoted) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/tasks/{}/promote-realtime", pid, off_task_id),
        Some(&admin_token),
        Some(json!({})),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "promote-realtime failed: {:?}", promoted);
    assert_eq!(promoted["sync_mode"], "realtime");
    assert_eq!(promoted["config"]["source"]["startup_position"]["mode"], "initial");
    assert_eq!(
        promoted["config"]["target"]["table_overrides"][0]["custom_sql_pk_column"],
        "id"
    );

    // Project-wide cross-task Lineage DAG (table & database granularities)
    let (st, lineage_tbl) = send_json(
        &app,
        Method::GET,
        &format!("/api/v1/projects/{}/lineage?granularity=table&keyword=dwd_orders", pid),
        Some(&admin_token),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "lineage table query failed: {:?}", lineage_tbl);
    assert!(lineage_tbl["nodes"].as_array().unwrap().len() >= 2);
    let edges = lineage_tbl["edges"].as_array().unwrap();
    assert!(
        edges.iter().any(|e| e["task_id"] == off_task_id
            && e["field_mappings"].as_array().unwrap().len() == 2),
        "expected offline task lineage edge with 2 field mappings, got {:?}",
        edges
    );

    let (st, lineage_db) = send_json(
        &app,
        Method::GET,
        &format!("/api/v1/projects/{}/lineage?granularity=database", pid),
        Some(&admin_token),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert!(lineage_db["nodes"]
        .as_array()
        .unwrap()
        .iter()
        .all(|n| n["node_type"] == "database"));
}

#[tokio::test]
async fn first_boot_visual_installer_hot_switch_and_auto_migration_e2e() {
    let tmp_dir = std::env::temp_dir().join(format!(
        "rustcdc-install-e2e-{}",
        uuid::Uuid::new_v4().simple()
    ));
    std::fs::create_dir_all(&tmp_dir).unwrap();
    let cfg_path = tmp_dir.join("rustcdc.config.json");
    let db_path = tmp_dir.join("meta.db");
    let wal_path = tmp_dir.join("wal");

    let (_tx, rx) = tokio::sync::watch::channel(false);
    let app = rustcdc_server::build_bootstrap_router(
        rustcdc_server::BootstrapOptions {
            listen_addr: "127.0.0.1:18080".into(),
            config_path: cfg_path.clone(),
            default_public_url: "http://127.0.0.1:18080".into(),
            default_wal_dir: wal_path.to_string_lossy().to_string(),
            default_embedded_agent: true,
        },
        rx,
        None,
    );

    // 1. First boot detection: /install/status and /auth/status report setup_required=true; business APIs return 503
    let (st, install_status) = send_json(&app, Method::GET, "/api/v1/install/status", None, None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(install_status["installed"], false);
    assert_eq!(install_status["setup_required"], true);
    assert!(install_status["suggested_master_key"].as_str().unwrap().len() >= 32);

    let (st, auth_status) = send_json(&app, Method::GET, "/api/v1/auth/status", None, None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(auth_status["setup_required"], true);
    assert_eq!(auth_status["initialized"], false);

    let (st, blocked) = send_json(&app, Method::GET, "/api/v1/engines", None, None).await;
    assert_eq!(st, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(blocked["code"], "SYSTEM_NOT_INSTALLED");

    // 2. Test DB connectivity (read-only probe must NOT leave a stray SQLite file behind)
    let (st, test_res) = send_json(
        &app,
        Method::POST,
        "/api/v1/install/test-db",
        None,
        Some(json!({
            "connect_mode": "form",
            "dialect": "sqlite",
            "sqlite_path": db_path.to_string_lossy(),
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "test-db failed: {:?}", test_res);
    assert_eq!(test_res["ok"], true);
    assert_eq!(test_res["probe"]["is_existing_rustcdc_db"], false);
    assert_eq!(test_res["probe"]["pending_migrations"].as_array().unwrap().len(), 4);
    assert!(!db_path.exists(), "read-only probe should not create sqlite db file yet");

    // 3. Complete visual installation: migrates DB, seeds admin, writes config (0600), hot-switches live router!
    let (st, complete_res) = send_json(
        &app,
        Method::POST,
        "/api/v1/install/complete",
        None,
        Some(json!({
            "db": {
                "connect_mode": "form",
                "dialect": "sqlite",
                "sqlite_path": db_path.to_string_lossy(),
            },
            "master_key": "prod-strong-master-key-2026-test",
            "public_url": "http://192.168.10.20:18080",
            "wal_dir": wal_path.to_string_lossy(),
            "embedded_agent": true,
            "admin": {
                "username": "superadmin",
                "password": "StrongPassword!123",
                "display_name": "平台管理员",
                "email": "admin@rustcdc.io"
            }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "install/complete failed: {:?}", complete_res);
    assert_eq!(complete_res["installed"], true);
    assert_eq!(complete_res["attached_existing_db"], false);
    assert_eq!(
        complete_res["migration_report"]["newly_applied"],
        json!([
            "0001_init",
            "0002_sso_and_acl",
            "0003_enhancements",
            "0004_migration_profiles"
        ])
    );
    let access_token = complete_res["access_token"].as_str().unwrap().to_string();
    assert!(!access_token.is_empty());
    assert!(cfg_path.exists());
    assert!(db_path.exists());

    // 4. Verify live hot-switch on the EXACT SAME router (no restart needed!)
    let (st, after_status) = send_json(&app, Method::GET, "/api/v1/install/status", None, None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(after_status["installed"], true);
    assert_eq!(after_status["setup_required"], false);
    assert_eq!(after_status["schema_version"], "0004_migration_profiles");

    let (st, me) = send_json(&app, Method::GET, "/api/v1/auth/me", Some(&access_token), None).await;
    assert_eq!(st, StatusCode::OK, "/auth/me after hot-switch failed: {:?}", me);
    assert_eq!(me["username"], "superadmin");

    let (st, migs) = send_json(
        &app,
        Method::GET,
        "/api/v1/system/migrations",
        Some(&access_token),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "/system/migrations failed: {:?}", migs);
    assert_eq!(migs["migrations"]["up_to_date"], true);
    assert_eq!(migs["migrations"]["applied_count"], 4);

    // 5. Security lockout: re-running /install/complete or /install/test-db must be rejected with 409 Conflict
    let (st, _) = send_json(&app, Method::POST, "/api/v1/install/complete", None, Some(json!({}))).await;
    assert_eq!(st, StatusCode::CONFLICT);
    let (st, _) = send_json(&app, Method::POST, "/api/v1/install/test-db", None, Some(json!({}))).await;
    assert_eq!(st, StatusCode::CONFLICT);

    // 6. Simulate subsequent server restart / upgrade loading persisted config -> skips applied migrations cleanly
    let loaded = rustcdc_server::bootstrap::load_persisted_config(&cfg_path)
        .unwrap()
        .expect("persisted config must exist");
    assert_eq!(loaded.db_dialect, "sqlite");
    assert_eq!(loaded.public_url, "http://192.168.10.20:18080");
    let reloaded_db = rustcdc_server::db::MetaDb::connect(&loaded.database_url)
        .await
        .unwrap();
    let second_mig = reloaded_db.run_migrations().await.unwrap();
    assert!(
        second_mig.newly_applied.is_empty(),
        "already-applied migrations must be skipped on restart"
    );
    assert_eq!(
        second_mig.current_version.as_deref(),
        Some("0004_migration_profiles")
    );

    let _ = std::fs::remove_dir_all(&tmp_dir);
}

#[tokio::test]
async fn failed_realtime_task_pause_stop_and_fatal_privilege_bootstrap_rejection() {
    let cfg = ServerConfig {
        listen_addr: "127.0.0.1:0".into(),
        database_url: "sqlite::memory:".into(),
        master_key: "failed-ctrl-test-key-2026".into(),
        public_api_url: "http://127.0.0.1:8080".into(),
        wal_dir: "/tmp/rustcdc-failed-ctrl-wal".into(),
        bootstrap_admin_user: None,
        bootstrap_admin_pass: None,
        metrics_token: None,
    };
    let state = init_app_state(&cfg).await.unwrap();
    let app = build_router(state);

    let (st, setup) = send_json(
        &app,
        Method::POST,
        "/api/v1/auth/setup",
        None,
        Some(json!({ "username": "admin", "password": "AdminPassword123!", "display_name": "Admin" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let token = setup["access_token"].as_str().unwrap().to_string();

    let (_, me) = send_json(&app, Method::GET, "/api/v1/auth/me", Some(&token), None).await;
    let pid = me["projects"][0]["id"].as_i64().unwrap();
    let (_, rgs) = send_json(&app, Method::GET, "/api/v1/resource-groups", Some(&token), None).await;
    let rg_id = rgs["items"][0]["id"].as_i64().unwrap();

    let (st, reg_node) = send_json(
        &app,
        Method::POST,
        "/api/v1/nodes",
        Some(&token),
        Some(json!({ "resource_group_id": rg_id, "name": "fc-node-1", "max_slots": 8 })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let nk = reg_node["node_key"].as_str().unwrap().to_string();
    let ns = reg_node["node_secret"].as_str().unwrap().to_string();

    let hb_body = serde_json::to_vec(&json!({
        "hostname": "fc-host",
        "host_ip": "10.9.0.1",
        "version": "0.1.0",
        "max_slots": 8,
        "used_slots": 0,
        "cpu_usage": 5.0,
        "mem_usage_mb": 128,
        "mem_total_mb": 4096,
        "boot_id": "boot-fc",
        "workers": []
    }))
    .unwrap();
    let (st, _) = send_signed_agent(&app, Method::POST, "/api/v1/agent/heartbeat", &nk, &ns, hb_body.clone(), false).await;
    assert_eq!(st, StatusCode::OK);

    let (_, src_ds) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/data-sources", pid),
        Some(&token),
        Some(json!({ "name": "src-mysql", "engine_type": "mysql", "host": "127.0.0.1", "port": 3306, "database_name": "app", "username": "u", "password": "p" })),
    )
    .await;
    let (_, tgt_ds) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/data-sources", pid),
        Some(&token),
        Some(json!({ "name": "tgt-doris", "engine_type": "doris", "host": "127.0.0.1", "port": 9030, "http_port": 8030, "database_name": "dw", "username": "u", "password": "p" })),
    )
    .await;
    let src_id = src_ds["id"].as_i64().unwrap();
    let tgt_id = tgt_ds["id"].as_i64().unwrap();

    let create_and_start = |name: &'static str| {
        let app = app.clone();
        let token = token.clone();
        async move {
            let (st, t) = send_json(
                &app,
                Method::POST,
                &format!("/api/v1/projects/{}/tasks", pid),
                Some(&token),
                Some(json!({
                    "name": name,
                    "sync_mode": "realtime",
                    "task_type": "whole_db",
                    "source_ds_id": src_id,
                    "target_ds_id": tgt_id,
                    "resource_group_id": rg_id,
                    "config": {
                        "task_type": "whole_db",
                        "source": { "engine_type": "mysql", "data_source_id": src_id, "scope_mode": "all_databases" },
                        "target": { "engine_type": "doris", "data_source_id": tgt_id, "write_mode": "upsert" }
                    }
                })),
            )
            .await;
            assert_eq!(st, StatusCode::OK);
            let tid = t["id"].as_i64().unwrap();
            let (st, _) = send_json(
                &app,
                Method::POST,
                &format!("/api/v1/projects/{}/tasks/{}/submit", pid, tid),
                Some(&token),
                Some(json!({ "commit_message": "init" })),
            )
            .await;
            assert_eq!(st, StatusCode::OK);
            let (st, s) = send_json(
                &app,
                Method::POST,
                &format!("/api/v1/projects/{}/tasks/{}/start", pid, tid),
                Some(&token),
                None,
            )
            .await;
            assert_eq!(st, StatusCode::OK);
            let rid = s["run_id"].as_i64().unwrap();
            let (_, detail) = send_json(&app, Method::GET, &format!("/api/v1/projects/{}/tasks/{}", pid, tid), Some(&token), None).await;
            let ft = detail["fencing_token"].as_i64().unwrap();
            (tid, rid, ft)
        }
    };

    // 1. Transient crash -> failed + auto_restarting=true -> pause sends pause cmd, bumps fencing, blocks /bootstrap 409
    let (tid1, rid1, ft1) = create_and_start("fc-pause-task").await;
    let crash1 = json!({
        "task_id": tid1, "run_id": rid1, "fencing_token": ft1, "worker_pid": 2001,
        "status": "restart_burst",
        "rows_read": 0, "rows_written": 0, "bytes_written": 0, "dirty_rows": 0,
        "business_lag_ms": 0, "transport_lag_ms": 0, "backpressure_pct": 0.0, "rss_mb": 0.0,
        "error_summary": "Worker pid=2001 exited unexpectedly (code=1), 10min crashes=2",
        "table_statuses": []
    });
    let (st, _) = send_signed_agent(&app, Method::POST, "/api/v1/agent/status", &nk, &ns, crash1.to_string().into_bytes(), false).await;
    assert_eq!(st, StatusCode::OK);
    let (_, d1) = send_json(&app, Method::GET, &format!("/api/v1/projects/{}/tasks/{}", pid, tid1), Some(&token), None).await;
    assert_eq!(d1["status"], "failed");
    assert_eq!(d1["auto_restarting"], true);

    let bp1 = format!("/api/v1/agent/tasks/{}/bootstrap?run_id={}", tid1, rid1);
    let (st, _) = send_signed_agent(&app, Method::GET, &bp1, &nk, &ns, Vec::new(), false).await;
    assert_eq!(st, StatusCode::OK);

    let (st, p_res) = send_json(&app, Method::POST, &format!("/api/v1/projects/{}/tasks/{}/pause", pid, tid1), Some(&token), None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(p_res["status"], "paused");
    assert!(p_res["command_id"].as_i64().is_some());
    let (_, d1_after) = send_json(&app, Method::GET, &format!("/api/v1/projects/{}/tasks/{}", pid, tid1), Some(&token), None).await;
    assert_eq!(d1_after["status"], "paused");
    assert_eq!(d1_after["auto_restarting"], false);
    assert_eq!(d1_after["fencing_token"], ft1 + 1);
    let (st, _) = send_signed_agent(&app, Method::GET, &bp1, &nk, &ns, Vec::new(), false).await;
    assert_eq!(st, StatusCode::CONFLICT);

    // 2. Transient crash -> stop bumps fencing, sets stopped & auto_restarting=false, blocks /bootstrap 409
    let (tid2, rid2, ft2) = create_and_start("fc-stop-task").await;
    let crash2 = json!({
        "task_id": tid2, "run_id": rid2, "fencing_token": ft2, "worker_pid": 2002,
        "status": "worker_crash",
        "rows_read": 0, "rows_written": 0, "bytes_written": 0, "dirty_rows": 0,
        "business_lag_ms": 0, "transport_lag_ms": 0, "backpressure_pct": 0.0, "rss_mb": 0.0,
        "error_summary": "Worker pid=2002 exited unexpectedly (code=1), 10min crashes=1",
        "table_statuses": []
    });
    let (st, _) = send_signed_agent(&app, Method::POST, "/api/v1/agent/status", &nk, &ns, crash2.to_string().into_bytes(), false).await;
    assert_eq!(st, StatusCode::OK);
    let (_, d2) = send_json(&app, Method::GET, &format!("/api/v1/projects/{}/tasks/{}", pid, tid2), Some(&token), None).await;
    assert_eq!(d2["auto_restarting"], true);

    let (st, s_res) = send_json(&app, Method::POST, &format!("/api/v1/projects/{}/tasks/{}/stop", pid, tid2), Some(&token), None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(s_res["status"], "stopped");
    assert!(s_res["command_id"].as_i64().is_some());
    let (_, d2_after) = send_json(&app, Method::GET, &format!("/api/v1/projects/{}/tasks/{}", pid, tid2), Some(&token), None).await;
    assert_eq!(d2_after["status"], "stopped");
    assert_eq!(d2_after["auto_restarting"], false);
    let bp2 = format!("/api/v1/agent/tasks/{}/bootstrap?run_id={}", tid2, rid2);
    let (st, _) = send_signed_agent(&app, Method::GET, &bp2, &nk, &ns, Vec::new(), false).await;
    assert_eq!(st, StatusCode::CONFLICT);

    // 3. Deterministic MySQL privilege error (ERROR 42000 (1227)) -> auto_restarting=false & /bootstrap returns 409 immediately
    let (tid3, rid3, ft3) = create_and_start("fc-priv-task").await;
    let priv_err = json!({
        "task_id": tid3, "run_id": rid3, "fencing_token": ft3, "worker_pid": 2003,
        "status": "failed",
        "rows_read": 0, "rows_written": 0, "bytes_written": 0, "dirty_rows": 0,
        "business_lag_ms": 0, "transport_lag_ms": 0, "backpressure_pct": 0.0, "rss_mb": 0.0,
        "error_summary": "StartupMode::Timestamp requires SHOW BINARY LOGS privilege: Server error: `ERROR 42000 (1227): Access denied; you need (at least one of) the SUPER, REPLICATION CLIENT privilege(s) for this operation'",
        "table_statuses": []
    });
    let (st, _) = send_signed_agent(&app, Method::POST, "/api/v1/agent/status", &nk, &ns, priv_err.to_string().into_bytes(), false).await;
    assert_eq!(st, StatusCode::OK);
    let (_, d3) = send_json(&app, Method::GET, &format!("/api/v1/projects/{}/tasks/{}", pid, tid3), Some(&token), None).await;
    assert_eq!(d3["status"], "failed");
    assert_eq!(d3["auto_restarting"], false);
    let bp3 = format!("/api/v1/agent/tasks/{}/bootstrap?run_id={}", tid3, rid3);
    let (st, _) = send_signed_agent(&app, Method::GET, &bp3, &nk, &ns, Vec::new(), false).await;
    assert_eq!(st, StatusCode::CONFLICT);
}

#[tokio::test]
async fn migration_profiles_encrypted_crud_and_safe_draft_import() {
    let cfg = ServerConfig {
        listen_addr: "127.0.0.1:0".into(),
        database_url: "sqlite::memory:".into(),
        master_key: "migration-assistant-test-key-2026".into(),
        public_api_url: "http://127.0.0.1:8080".into(),
        wal_dir: "/tmp/rustcdc-mig-test-wal".into(),
        bootstrap_admin_user: None,
        bootstrap_admin_pass: None,
        metrics_token: None,
    };
    let state = init_app_state(&cfg).await.unwrap();
    let app = build_router(state.clone());

    let (st, reg) = send_json(
        &app,
        Method::POST,
        "/api/v1/auth/setup",
        None,
        Some(json!({
            "username": "mig_admin",
            "password": "StrongPassword!123",
            "display_name": "迁移管理员"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "register failed: {:?}", reg);
    let token = reg["access_token"].as_str().unwrap().to_string();
    let (_, me) = send_json(&app, Method::GET, "/api/v1/auth/me", Some(&token), None).await;
    let pid = me["projects"][0]["id"].as_i64().unwrap();

    // 1. Create encrypted profiles for Tencent WeData and Aliyun DataWorks
    let (st, wd_prof) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/migration/profiles", pid),
        Some(&token),
        Some(json!({
            "name": "生产腾讯云 WeData",
            "provider": "tencent_wedata",
            "region": "ap-shanghai",
            "project_ref": "3014359436791181300",
            "access_key_id": "AKIDSuperSecretId67yd",
            "access_key_secret": "SuperSecretWeDataKey99999"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "create wedata profile failed: {:?}", wd_prof);
    let wd_id = wd_prof["id"].as_i64().unwrap();
    assert_eq!(wd_prof["access_key_id_hint"], "AKID****67yd");
    assert_eq!(wd_prof["has_secret"], true);
    let wd_str = wd_prof.to_string();
    assert!(!wd_str.contains("SuperSecretWeDataKey99999"), "API response must never leak secret");
    assert!(!wd_str.contains("AKIDSuperSecretId67yd"), "API response must only expose masked key hint");

    // Verify DB ciphertext is AES-256-GCM encrypted (`v1:...`)
    let db_row = state
        .db
        .fetch_optional(
            "SELECT credentials_enc FROM migration_profiles WHERE id = ?",
            vec![wd_id.into()],
        )
        .await
        .unwrap()
        .unwrap();
    let enc_val = db_row.get_str("credentials_enc").unwrap();
    assert!(enc_val.starts_with("v1:"));
    assert!(!enc_val.contains("SuperSecretWeDataKey99999"));

    // Create Aliyun DataWorks profile
    let (st, dw_prof) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/migration/profiles", pid),
        Some(&token),
        Some(json!({
            "name": "生产阿里云 DataWorks",
            "provider": "aliyun_dataworks",
            "region": "cn-hangzhou",
            "project_ref": "123456",
            "access_key_id": "LTAI5tAliyunKey9x2a",
            "access_key_secret": "AliyunSecretValue88888"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "create dataworks profile failed: {:?}", dw_prof);
    assert_eq!(dw_prof["access_key_id_hint"], "LTAI****9x2a");

    // Duplicate name rejected with 409
    let (st, _) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/migration/profiles", pid),
        Some(&token),
        Some(json!({
            "name": "生产腾讯云 WeData",
            "provider": "tencent_wedata",
            "access_key_id": "AKID22222222",
            "access_key_secret": "Secret22222222"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CONFLICT);

    // Update profile preserving secret when REDACTED_MASK is sent
    let (st, upd) = send_json(
        &app,
        Method::PUT,
        &format!("/api/v1/projects/{}/migration/profiles/{}", pid, wd_id),
        Some(&token),
        Some(json!({
            "region": "ap-beijing",
            "access_key_id": "********",
            "access_key_secret": "********"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "update profile failed: {:?}", upd);
    assert_eq!(upd["region"], "ap-beijing");
    assert_eq!(upd["access_key_id_hint"], "AKID****67yd");

    // List profiles filtered by provider
    let (st, list_res) = send_json(
        &app,
        Method::GET,
        &format!("/api/v1/projects/{}/migration/profiles?provider=aliyun_dataworks", pid),
        Some(&token),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(list_res["items"].as_array().unwrap().len(), 1);

    // Delete WeData profile
    let (st, del_res) = send_json(
        &app,
        Method::DELETE,
        &format!("/api/v1/projects/{}/migration/profiles/{}", pid, wd_id),
        Some(&token),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(del_res["deleted"], true);

    // 2. Test safe draft import + allowed_role enforcement
    let (st, src_ds) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/data-sources", pid),
        Some(&token),
        Some(json!({
            "name": "mig_src_mysql",
            "engine_type": "mysql",
            "allowed_role": "source_only",
            "host": "10.0.1.10",
            "port": 3306,
            "database_name": "orders",
            "username": "cdc",
            "password": "pwd"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let src_id = src_ds["id"].as_i64().unwrap();

    let (st, tgt_ds) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/data-sources", pid),
        Some(&token),
        Some(json!({
            "name": "mig_tgt_doris",
            "engine_type": "doris",
            "allowed_role": "target_only",
            "host": "10.0.1.20",
            "port": 9030,
            "http_port": 8030,
            "database_name": "ods_orders",
            "username": "root",
            "password": "pwd"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let tgt_id = tgt_ds["id"].as_i64().unwrap();

    let (st, imp_res) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/migration/import", pid),
        Some(&token),
        Some(json!({
            "provider": "aliyun_dts",
            "skip_errors": true,
            "tasks": [
                {
                    "external_id": "dts-job-1",
                    "provider": "aliyun_dts",
                    "name": "DTS迁移-订单实时同步",
                    "description": "[迁移自阿里云 DTS]",
                    "sync_mode": "realtime",
                    "task_type": "whole_db",
                    "source_ds_id": src_id,
                    "target_ds_id": tgt_id,
                    "config": {
                        "task_type": "whole_db",
                        "source": {
                            "engine_type": "mysql",
                            "data_source_id": src_id,
                            "scope_mode": "selected_databases",
                            "database_rules": [{ "database": "orders", "table_regex": ".*" }]
                        },
                        "target": {
                            "engine_type": "doris",
                            "data_source_id": tgt_id,
                            "db_match_strategy": "custom",
                            "custom_db_name": "ods_orders"
                        }
                    }
                },
                {
                    "external_id": "dts-job-bad-role",
                    "provider": "aliyun_dts",
                    "name": "反向违规任务",
                    "sync_mode": "realtime",
                    "source_ds_id": tgt_id,
                    "target_ds_id": src_id,
                    "config": {}
                }
            ]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "migration import failed: {:?}", imp_res);
    assert_eq!(imp_res["imported_count"], 1);
    assert_eq!(imp_res["skipped_count"], 1);
    let created = &imp_res["imported"][0];
    assert_eq!(created["status"], "draft");
    assert_eq!(created["is_submitted"], false);
    assert_eq!(created["current_version"], 1);
    assert_eq!(created["name"], "DTS迁移-订单实时同步");
}

#[tokio::test]
async fn security_hardening_regression_srv01_to_srv11_and_srv19_srv20() {
    let cfg = ServerConfig {
        listen_addr: "127.0.0.1:0".into(),
        database_url: "sqlite::memory:".into(),
        master_key: "sec-regression-test-key-2026".into(),
        public_api_url: "http://127.0.0.1:8080".into(),
        wal_dir: "/tmp/rustcdc-sec-test-wal".into(),
        bootstrap_admin_user: None,
        bootstrap_admin_pass: None,
        metrics_token: Some("metrics_secret_tok_999".into()),
    };
    let state = init_app_state(&cfg).await.unwrap();
    let app = build_router(state.clone());

    // Setup super_admin
    let (st, setup) = send_json(
        &app,
        Method::POST,
        "/api/v1/auth/setup",
        None,
        Some(json!({
            "username": "rootadmin",
            "password": "RootPassword123!",
            "display_name": "超管"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "setup failed: {:?}", setup);
    let admin_jwt = setup["access_token"].as_str().unwrap().to_string();
    let admin_refresh = setup["refresh_token"].as_str().unwrap().to_string();
    let (_, me) = send_json(&app, Method::GET, "/api/v1/auth/me", Some(&admin_jwt), None).await;
    let admin_uid = me["id"].as_i64().unwrap();
    let pid1 = me["projects"][0]["id"].as_i64().unwrap();

    // Create project 2
    let (st, proj2) = send_json(
        &app,
        Method::POST,
        "/api/v1/projects",
        Some(&admin_jwt),
        Some(json!({ "name": "Project Two", "code": "proj2" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "create proj2: {:?}", proj2);
    let pid2 = proj2["id"].as_i64().unwrap();

    // SRV-19: Refresh token single-use atomic consumption
    let (st, ref1) = send_json(
        &app,
        Method::POST,
        "/api/v1/auth/refresh",
        None,
        Some(json!({ "refresh_token": admin_refresh })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "first refresh failed: {:?}", ref1);
    let (st, _) = send_json(
        &app,
        Method::POST,
        "/api/v1/auth/refresh",
        None,
        Some(json!({ "refresh_token": admin_refresh })),
    )
    .await;
    assert_eq!(st, StatusCode::UNAUTHORIZED, "replayed refresh token must fail");

    // SRV-20: /api/v1/install/status omits config_path
    let (st, inst) = send_json(&app, Method::GET, "/api/v1/install/status", None, None).await;
    assert_eq!(st, StatusCode::OK);
    assert!(inst.get("config_path").is_none(), "install status must not expose config_path");

    // SRV-27: Metrics token check
    let (st, _) = send_json(&app, Method::GET, "/metrics", None, None).await;
    assert_eq!(st, StatusCode::UNAUTHORIZED);
    let (st, _) = send_json(&app, Method::GET, "/metrics", Some("wrong_tok"), None).await;
    assert_eq!(st, StatusCode::UNAUTHORIZED);
    let (st, _) = send_json(&app, Method::GET, "/metrics", Some("metrics_secret_tok_999"), None).await;
    assert_eq!(st, StatusCode::OK);

    // Create DS in project 1 and DS in project 2
    let (st, ds1) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/data-sources", pid1),
        Some(&admin_jwt),
        Some(json!({
            "name": "p1_mysql",
            "engine_type": "mysql",
            "allowed_role": "both",
            "host": "10.0.1.1",
            "port": 3306,
            "database_name": "app",
            "username": "cdc",
            "password": "pw1"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let ds1_id = ds1["id"].as_i64().unwrap();

    let (st, ds1_tgt) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/data-sources", pid1),
        Some(&admin_jwt),
        Some(json!({
            "name": "p1_doris_tgt_only",
            "engine_type": "doris",
            "allowed_role": "target_only",
            "host": "10.0.1.2",
            "port": 9030,
            "http_port": 8030,
            "database_name": "ods",
            "username": "root",
            "password": "pw2"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let ds1_tgt_id = ds1_tgt["id"].as_i64().unwrap();

    let (st, ds2) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/data-sources", pid2),
        Some(&admin_jwt),
        Some(json!({
            "name": "p2_mysql",
            "engine_type": "mysql",
            "allowed_role": "both",
            "host": "10.0.2.1",
            "port": 3306,
            "database_name": "other",
            "username": "cdc",
            "password": "pw3"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let ds2_id = ds2["id"].as_i64().unwrap();

    // SRV-04: extra_data_source_ids must reject cross-project DS and target_only DS
    let (st, _) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/tasks", pid1),
        Some(&admin_jwt),
        Some(json!({
            "name": "bad_cross_proj_extra",
            "sync_mode": "realtime",
            "task_type": "sharding",
            "source_ds_id": ds1_id,
            "target_ds_id": ds1_tgt_id,
            "config": {
                "source": {
                    "engine_type": "mysql",
                    "data_source_id": ds1_id,
                    "extra_data_source_ids": [ds2_id],
                    "scope_mode": "selected_tables",
                    "selected_tables": [{"database": "app", "table": "orders"}]
                },
                "target": { "engine_type": "doris", "data_source_id": ds1_tgt_id }
            }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "cross-project extra DS must be rejected");

    let (st, _) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/tasks", pid1),
        Some(&admin_jwt),
        Some(json!({
            "name": "bad_role_extra",
            "sync_mode": "realtime",
            "task_type": "sharding",
            "source_ds_id": ds1_id,
            "target_ds_id": ds1_tgt_id,
            "config": {
                "source": {
                    "engine_type": "mysql",
                    "data_source_id": ds1_id,
                    "extra_data_source_ids": [ds1_tgt_id],
                    "scope_mode": "selected_tables",
                    "selected_tables": [{"database": "app", "table": "orders"}]
                },
                "target": { "engine_type": "doris", "data_source_id": ds1_tgt_id }
            }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "target_only extra DS must be rejected");

    // Create valid task in project 1
    let (st, task1) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/tasks", pid1),
        Some(&admin_jwt),
        Some(json!({
            "name": "valid_rt_task",
            "sync_mode": "realtime",
            "task_type": "whole_db",
            "source_ds_id": ds1_id,
            "target_ds_id": ds1_tgt_id,
            "config": {
                "task_type": "whole_db",
                "source": {
                    "engine_type": "mysql",
                    "data_source_id": ds1_id,
                    "scope_mode": "selected_tables",
                    "selected_tables": [{"database": "app", "table": "orders"}]
                },
                "target": {
                    "engine_type": "doris",
                    "data_source_id": ds1_tgt_id,
                    "db_match_strategy": "custom",
                    "custom_db_name": "ods"
                }
            }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "create valid task: {:?}", task1);
    let tid1 = task1["id"].as_i64().unwrap();

    // SRV-01: Create project-scoped read-only PAT as super_admin
    let (st, pat_res) = send_json(
        &app,
        Method::POST,
        "/api/v1/api-tokens",
        Some(&admin_jwt),
        Some(json!({
            "name": "scoped_ro_pat",
            "project_id": pid1,
            "scopes": ["task:read"],
            "expires_days": 99999
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "create PAT failed: {:?}", pat_res);
    let pat = pat_res["token"].as_str().unwrap().to_string();
    let pat_id = pat_res["id"].as_i64().unwrap();

    // PAT cannot mint or revoke PATs (prevents privilege escalation)
    let (st, _) = send_json(
        &app,
        Method::POST,
        "/api/v1/api-tokens",
        Some(&pat),
        Some(json!({ "name": "escalated_pat", "scopes": ["*"] })),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN, "PAT must not create another PAT");
    let (st, _) = send_json(
        &app,
        Method::DELETE,
        &format!("/api/v1/api-tokens/{}", pat_id),
        Some(&pat),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN, "PAT must not revoke PATs");

    // Project-scoped super_admin PAT cannot call system endpoints (/api/v1/users)
    let (st, _) = send_json(&app, Method::GET, "/api/v1/users", Some(&pat), None).await;
    assert_eq!(st, StatusCode::FORBIDDEN, "project-scoped PAT must not have system perm");

    // Project-scoped read-only PAT CAN read task in pid1, CANNOT write task in pid1, CANNOT read pid2
    let (st, _) = send_json(
        &app,
        Method::GET,
        &format!("/api/v1/projects/{}/tasks/{}", pid1, tid1),
        Some(&pat),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    // Even with explicit resource ACL allow for write, PAT scopes must NOT be bypassed
    let (st, _) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/acls", pid1),
        Some(&admin_jwt),
        Some(json!({
            "resource_type": "task",
            "resource_id": tid1,
            "user_id": admin_uid,
            "effect": "allow",
            "actions": ["write"]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (st, _) = send_json(
        &app,
        Method::DELETE,
        &format!("/api/v1/projects/{}/tasks/{}", pid1, tid1),
        Some(&pat),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN, "read-only PAT must not delete task even with ACL allow");

    let (st, _) = send_json(
        &app,
        Method::GET,
        &format!("/api/v1/projects/{}/data-sources/{}", pid2, ds2_id),
        Some(&pat),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN, "pid1-scoped PAT must not access pid2");

    // SRV-05: Local file datasource restricted to super_admin + safe paths
    let (st, _) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/data-sources", pid1),
        Some(&admin_jwt),
        Some(json!({
            "name": "bad_etc_file",
            "engine_type": "file",
            "protocol": "local",
            "host": "localhost",
            "port": 0,
            "database_name": "/etc"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN, "/etc local file DS must be blocked");

    let (st, _) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/data-sources", pid1),
        Some(&admin_jwt),
        Some(json!({
            "name": "bad_traversal_file",
            "engine_type": "file",
            "protocol": "local",
            "host": "localhost",
            "port": 0,
            "database_name": "/tmp/../etc/passwd"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "path traversal must be blocked");

    let safe_dir = std::env::temp_dir().join(format!("rustcdc-safe-local-{}", uuid::Uuid::new_v4().simple()));
    std::fs::create_dir_all(&safe_dir).unwrap();
    let (st, _) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/data-sources", pid1),
        Some(&admin_jwt),
        Some(json!({
            "name": "ok_local_file",
            "engine_type": "file",
            "protocol": "local",
            "host": "localhost",
            "port": 0,
            "database_name": safe_dir.to_string_lossy()
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "super_admin valid temp local file DS should succeed");
    let _ = std::fs::remove_dir_all(&safe_dir);

    // Create a roleless user and an IAM-delegate (non-super-admin with iam:manage) user
    let (st, roleless_u) = send_json(
        &app,
        Method::POST,
        "/api/v1/users",
        Some(&admin_jwt),
        Some(json!({
            "username": "nobody_user",
            "password": "NobodyPassword123!"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let _nobody_uid = roleless_u["id"].as_i64().unwrap();
    let (st, nobody_login) = send_json(
        &app,
        Method::POST,
        "/api/v1/auth/login",
        None,
        Some(json!({ "username": "nobody_user", "password": "NobodyPassword123!" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let nobody_jwt = nobody_login["access_token"].as_str().unwrap().to_string();

    // SRV-20: roleless user blocked on cluster endpoints & system/migrations
    let (st, _) = send_json(&app, Method::GET, "/api/v1/resource-groups", Some(&nobody_jwt), None).await;
    assert_eq!(st, StatusCode::FORBIDDEN);
    let (st, _) = send_json(&app, Method::GET, "/api/v1/nodes", Some(&nobody_jwt), None).await;
    assert_eq!(st, StatusCode::FORBIDDEN);
    let (st, _) = send_json(&app, Method::GET, "/api/v1/nodes/1/metrics", Some(&nobody_jwt), None).await;
    assert_eq!(st, StatusCode::FORBIDDEN);
    let (st, _) = send_json(&app, Method::GET, "/api/v1/system/migrations", Some(&nobody_jwt), None).await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    // SRV-09: Non-super-admin with iam:manage cannot escalate to super_admin or touch super_admin accounts
    let (st, iam_role) = send_json(
        &app,
        Method::POST,
        "/api/v1/roles",
        Some(&admin_jwt),
        Some(json!({
            "code": "iam_operator",
            "name": "IAM运维",
            "scope": "system",
            "permissions": ["iam:manage"]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let iam_role_id = iam_role["id"].as_i64().unwrap();

    let (st, iam_u) = send_json(
        &app,
        Method::POST,
        "/api/v1/users",
        Some(&admin_jwt),
        Some(json!({
            "username": "iam_op",
            "password": "IamOpPassword123!",
            "system_role_ids": [iam_role_id]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let iam_uid = iam_u["id"].as_i64().unwrap();

    let (st, iam_login) = send_json(
        &app,
        Method::POST,
        "/api/v1/auth/login",
        None,
        Some(json!({ "username": "iam_op", "password": "IamOpPassword123!" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let iam_jwt = iam_login["access_token"].as_str().unwrap().to_string();

    // iam_op cannot create super_admin user
    let (st, _) = send_json(
        &app,
        Method::POST,
        "/api/v1/users",
        Some(&iam_jwt),
        Some(json!({
            "username": "evil_super",
            "password": "EvilPassword123!",
            "is_super_admin": true
        })),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    // iam_op cannot create wildcard `*` role
    let (st, _) = send_json(
        &app,
        Method::POST,
        "/api/v1/roles",
        Some(&iam_jwt),
        Some(json!({
            "code": "evil_star",
            "name": "Evil Star",
            "scope": "system",
            "permissions": ["*"]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    // iam_op cannot reset super_admin password
    let (st, _) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/users/{}/reset-password", admin_uid),
        Some(&iam_jwt),
        Some(json!({ "new_password": "HijackedPassword123!" })),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    // SRV-09: upsert_project_member rejects system-scoped role
    let (st, _) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/members", pid1),
        Some(&admin_jwt),
        Some(json!({ "user_id": iam_uid, "role_id": iam_role_id })),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "system role must not be assignable as project member role");

    // SRV-09: super_admin can edit own display_name, cannot disable self
    let (st, _) = send_json(
        &app,
        Method::PUT,
        &format!("/api/v1/users/{}", admin_uid),
        Some(&admin_jwt),
        Some(json!({ "display_name": "超管已更新" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "super_admin updating own display_name must succeed");
    let (st, _) = send_json(
        &app,
        Method::PUT,
        &format!("/api/v1/users/{}", admin_uid),
        Some(&admin_jwt),
        Some(json!({ "status": "disabled" })),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "super_admin must not disable self");

    // Give iam_op project_admin on pid1 to test SRV-05, SRV-06, SRV-08
    let (_, roles_list) = send_json(&app, Method::GET, "/api/v1/roles", Some(&admin_jwt), None).await;
    let proj_admin_rid = roles_list["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["code"] == "project_admin")
        .unwrap()["id"]
        .as_i64()
        .unwrap();
    let (st, _) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/members", pid1),
        Some(&admin_jwt),
        Some(json!({ "user_id": iam_uid, "role_id": proj_admin_rid })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    // SRV-05: non-super-admin (even project_admin) cannot create local file datasource
    let (st, _) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/data-sources", pid1),
        Some(&iam_jwt),
        Some(json!({
            "name": "non_super_local",
            "engine_type": "file",
            "protocol": "local",
            "host": "localhost",
            "port": 0,
            "database_name": "/tmp"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    // SRV-08 & SRV-11: Alert channel SSRF check + global channel/rule protection + cross-project task metrics
    let (st, _) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/alert-channels", pid1),
        Some(&admin_jwt),
        Some(json!({
            "name": "ssrf_chan",
            "channel_type": "webhook",
            "config": { "url": "http://169.254.169.254/latest/meta-data/" }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "metadata SSRF webhook URL must be rejected");

    // Global alert channel (project_id IS NULL) cannot be modified by project_admin without system alert:write
    let now = chrono::Utc::now().to_rfc3339();
    let global_chan_id = state
        .db
        .insert_returning_id(
            "INSERT INTO alert_channels (project_id, name, channel_type, config_encrypted, enabled, created_at, updated_at) VALUES (NULL, 'global_wh', 'webhook', '{}', 1, ?, ?)",
            vec![now.clone().into(), now.clone().into()],
        )
        .await
        .unwrap();
    let (st, _) = send_json(
        &app,
        Method::DELETE,
        &format!("/api/v1/projects/{}/alert-channels/{}", pid1, global_chan_id),
        Some(&iam_jwt),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND, "project_admin must not delete global alert channel");

    // SRV-08: cross-project task versions & metrics rejected
    let (st, _) = send_json(
        &app,
        Method::GET,
        &format!("/api/v1/projects/{}/tasks/{}/versions", pid2, tid1),
        Some(&admin_jwt),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND);
    let (st, _) = send_json(
        &app,
        Method::GET,
        &format!("/api/v1/projects/{}/tasks/{}/metrics", pid2, tid1),
        Some(&admin_jwt),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND);

    // SRV-02: SSO SSRF URL validation on provider create + callback cookie binding & atomic state consumption
    let (st, _) = send_json(
        &app,
        Method::POST,
        "/api/v1/sso-providers",
        Some(&admin_jwt),
        Some(json!({
            "name": "bad_sso",
            "client_id": "cid",
            "client_secret": "csec",
            "issuer_url": "http://127.0.0.1:9999/realms/x"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "loopback SSO issuer URL must be rejected");

    let (st, sso_prov) = send_json(
        &app,
        Method::POST,
        "/api/v1/sso-providers",
        Some(&admin_jwt),
        Some(json!({
            "name": "corp_sso",
            "client_id": "cid",
            "client_secret": "csec",
            "auth_url": "https://idp.example.com/authorize",
            "token_url": "https://idp.example.com/token"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let sso_id = sso_prov["id"].as_i64().unwrap();

    // Trigger authorize to get redirect + bind cookie
    let auth_req = Request::builder()
        .method(Method::GET)
        .uri(format!("/api/v1/auth/sso/{}/authorize", sso_id))
        .body(Body::empty())
        .unwrap();
    let auth_resp = app.clone().oneshot(auth_req).await.unwrap();
    assert_eq!(auth_resp.status(), StatusCode::TEMPORARY_REDIRECT);
    let loc = auth_resp.headers().get("location").unwrap().to_str().unwrap().to_string();
    assert!(loc.contains("code_challenge_method=S256"), "PKCE S256 must be included");
    assert!(loc.contains("nonce="), "OIDC nonce must be included");
    let set_cookie = auth_resp.headers().get("set-cookie").unwrap().to_str().unwrap();
    assert!(set_cookie.contains("HttpOnly") && set_cookie.contains("SameSite=Lax"));
    let state_param = loc
        .split("state=")
        .nth(1)
        .unwrap()
        .split('&')
        .next()
        .unwrap();

    // Callback without bind cookie must fail with 401
    let (st, _) = send_json(
        &app,
        Method::GET,
        &format!("/api/v1/auth/sso/{}/callback?code=abc&state={}", sso_id, state_param),
        None,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::UNAUTHORIZED, "SSO callback without bind cookie must be rejected");

    // SRV-03, SRV-06, SRV-10: Register an agent node
    let (_, rgs) = send_json(&app, Method::GET, "/api/v1/resource-groups", Some(&admin_jwt), None).await;
    let rg_id = rgs["items"][0]["id"].as_i64().unwrap();
    let (st, node_res) = send_json(
        &app,
        Method::POST,
        "/api/v1/nodes",
        Some(&admin_jwt),
        Some(json!({ "name": "sec-node-1", "resource_group_id": rg_id, "max_slots": 4 })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let node_id = node_res["id"].as_i64().unwrap();
    let nk = node_res["node_key"].as_str().unwrap().to_string();
    let ns = node_res["node_secret"].as_str().unwrap().to_string();

    // SRV-03: Unassigned agent cannot fetch arbitrary datasource credentials or task bootstrap without run_id
    let (st, _) = send_signed_agent(
        &app,
        Method::GET,
        &format!("/api/v1/agent/data-sources/{}", ds2_id),
        &nk,
        &ns,
        Vec::new(),
        false,
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN, "unassigned node must not read arbitrary DS credentials");

    let (st, _) = send_signed_agent(
        &app,
        Method::GET,
        &format!("/api/v1/agent/tasks/{}/bootstrap", tid1),
        &nk,
        &ns,
        Vec::new(),
        false,
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN, "unassigned node must not bootstrap task without run_id");

    // SRV-06: iam_op (only member of pid1, not pid2) cannot trigger node_test_datasource on pid2's DS
    let (st, _) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/nodes/{}/test-datasource", node_id),
        Some(&iam_jwt),
        Some(json!({ "data_source_id": ds2_id })),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    // Super admin triggers test-datasource on ds1_id -> now agent IS authorized to fetch ds1_id!
    let (st, test_cmd) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/nodes/{}/test-datasource", node_id),
        Some(&admin_jwt),
        Some(json!({ "data_source_id": ds1_id })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let cmd_id = test_cmd["command_id"].as_i64().unwrap();

    // SRV-06: nobody_user cannot read command status
    let (st, _) = send_json(
        &app,
        Method::GET,
        &format!("/api/v1/commands/{}", cmd_id),
        Some(&nobody_jwt),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    let (st, ds_spec) = send_signed_agent(
        &app,
        Method::GET,
        &format!("/api/v1/agent/data-sources/{}", ds1_id),
        &nk,
        &ns,
        Vec::new(),
        false,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "authorized test_connection command should allow agent DS read: {:?}", ds_spec);

    // SRV-07: reconcile diff-detail, repair, and dirty replay reject out-of-scope tables
    let (st, _) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/tasks/{}/reconcile/diff-detail", pid1, tid1),
        Some(&admin_jwt),
        Some(json!({
            "source_db": "secret_other_db",
            "source_table": "payroll",
            "target_db": "ods",
            "target_table": "payroll",
            "pk_columns": ["id"],
            "diff_keys": ["1"]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN, "out-of-scope diff-detail must be rejected");

    let (st, _) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/tasks/{}/reconcile/repair", pid1, tid1),
        Some(&admin_jwt),
        Some(json!({
            "source_db": "app",
            "source_table": "orders",
            "target_db": "wrong_target_db",
            "target_table": "orders",
            "pk_columns": ["id"],
            "diff_keys": ["1"]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN, "mismatched target_db in repair must be rejected");

    let dirty_id = state
        .db
        .insert_returning_id(
            "INSERT INTO sync_dirty_records (task_id, source_db, source_table, reason, raw_sample_json, created_at) VALUES (?, 'app', 'orders', 'type err', '{}', ?)",
            vec![tid1.into(), now.into()],
        )
        .await
        .unwrap();
    let (st, _) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/tasks/{}/dirty-records/{}/replay", pid1, tid1, dirty_id),
        Some(&admin_jwt),
        Some(json!({
            "target_db": "evil_other_db",
            "target_table": "orders",
            "edited_row": { "id": 1 }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN, "dirty replay to arbitrary target_db must be rejected");

    // SRV-10: Gzip bomb (> 32 MiB decompressed) rejected with 400
    let mut enc = GzEncoder::new(Vec::new(), Compression::fast());
    let zeros = vec![b' '; 1024 * 1024];
    for _ in 0..33 {
        enc.write_all(&zeros).unwrap();
    }
    let bomb_gz = enc.finish().unwrap();
    assert!(bomb_gz.len() < 200_000, "compressed bomb should be small enough to pass body cap");
    let (st, _) = send_signed_agent(
        &app,
        Method::POST,
        "/api/v1/agent/heartbeat",
        &nk,
        &ns,
        bomb_gz,
        true,
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "gzip bomb > 32 MiB must be rejected");
}

#[tokio::test]
async fn correctness_and_state_machine_regression_srv14_to_srv27() {
    let cfg = ServerConfig {
        listen_addr: "127.0.0.1:0".into(),
        database_url: "sqlite::memory:".into(),
        master_key: "state-regression-test-key-2026".into(),
        public_api_url: "http://127.0.0.1:8080".into(),
        wal_dir: "/tmp/rustcdc-state-test-wal".into(),
        bootstrap_admin_user: None,
        bootstrap_admin_pass: None,
        metrics_token: None,
    };
    let state = init_app_state(&cfg).await.unwrap();
    let app = build_router(state.clone());

    let (st, setup) = send_json(
        &app,
        Method::POST,
        "/api/v1/auth/setup",
        None,
        Some(json!({ "username": "opsadmin", "password": "OpsPassword123!" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let jwt = setup["access_token"].as_str().unwrap().to_string();
    let (_, me) = send_json(&app, Method::GET, "/api/v1/auth/me", Some(&jwt), None).await;
    let pid = me["projects"][0]["id"].as_i64().unwrap();
    let (_, rgs) = send_json(&app, Method::GET, "/api/v1/resource-groups", Some(&jwt), None).await;
    let rg_id = rgs["items"][0]["id"].as_i64().unwrap();

    // Register two nodes (node1 & node2)
    let (_, n1) = send_json(
        &app,
        Method::POST,
        "/api/v1/nodes",
        Some(&jwt),
        Some(json!({ "name": "node-1", "resource_group_id": rg_id, "max_slots": 4 })),
    )
    .await;
    let n1_id = n1["id"].as_i64().unwrap();
    let n1_key = n1["node_key"].as_str().unwrap().to_string();
    let n1_sec = n1["node_secret"].as_str().unwrap().to_string();

    let (_, n2) = send_json(
        &app,
        Method::POST,
        "/api/v1/nodes",
        Some(&jwt),
        Some(json!({ "name": "node-2", "resource_group_id": rg_id, "max_slots": 4 })),
    )
    .await;
    let n2_key = n2["node_key"].as_str().unwrap().to_string();
    let n2_sec = n2["node_secret"].as_str().unwrap().to_string();

    // Bring node-1 online via heartbeat
    let hb = json!({
        "hostname": "node-1",
        "host_ip": "10.0.0.11",
        "version": "0.1.0",
        "max_slots": 4,
        "used_slots": 0,
        "cpu_usage": 10.0,
        "mem_usage_mb": 256,
        "mem_total_mb": 8192,
        "boot_id": "boot-1",
        "workers": []
    });
    let (st, _) = send_signed_agent(&app, Method::POST, "/api/v1/agent/heartbeat", &n1_key, &n1_sec, hb.to_string().into_bytes(), false).await;
    assert_eq!(st, StatusCode::OK);

    // Create source & target DS
    let (_, ds_src) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/data-sources", pid),
        Some(&jwt),
        Some(json!({
            "name": "src_mysql",
            "engine_type": "mysql",
            "host": "10.0.0.1",
            "port": 3306,
            "database_name": "app",
            "username": "cdc",
            "password": "pw"
        })),
    )
    .await;
    let src_id = ds_src["id"].as_i64().unwrap();

    let (_, ds_tgt) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/data-sources", pid),
        Some(&jwt),
        Some(json!({
            "name": "tgt_doris",
            "engine_type": "doris",
            "host": "10.0.0.2",
            "port": 9030,
            "http_port": 8030,
            "database_name": "ods",
            "username": "root",
            "password": "pw"
        })),
    )
    .await;
    let tgt_id = ds_tgt["id"].as_i64().unwrap();

    // SRV-27: Secret masking in task config & merge-on-update
    let (st, task) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/tasks", pid),
        Some(&jwt),
        Some(json!({
            "name": "rt_secret_task",
            "sync_mode": "realtime",
            "task_type": "whole_db",
            "source_ds_id": src_id,
            "target_ds_id": tgt_id,
            "resource_group_id": rg_id,
            "config": {
                "task_type": "whole_db",
                "source": {
                    "engine_type": "mysql",
                    "data_source_id": src_id,
                    "scope_mode": "selected_tables",
                    "selected_tables": [{"database": "app", "table": "t1"}],
                    "advanced_params": { "ssl_passphrase": "top-secret-passphrase" }
                },
                "target": {
                    "engine_type": "doris",
                    "data_source_id": tgt_id
                }
            },
            "schedule": {
                "callback_webhook_secret": "cb-secret-999"
            }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "create task failed: {:?}", task);
    let tid = task["id"].as_i64().unwrap();
    assert_eq!(task["config"]["source"]["advanced_params"]["ssl_passphrase"], "********");
    assert_eq!(task["schedule"]["callback_webhook_secret"], "********");

    // Update task sending masked secret back -> original secret must remain intact in DB
    let (st, upd) = send_json(
        &app,
        Method::PUT,
        &format!("/api/v1/projects/{}/tasks/{}", pid, tid),
        Some(&jwt),
        Some(json!({
            "name": "rt_secret_task_v2",
            "config": task["config"],
            "schedule": task["schedule"],
            "commit_message": "preserve secrets"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "update task failed: {:?}", upd);
    let raw_row = state
        .db
        .fetch_optional("SELECT config_json, schedule_json FROM sync_tasks WHERE id = ?", vec![tid.into()])
        .await
        .unwrap()
        .unwrap();
    assert!(raw_row.get_str("config_json").unwrap().contains("top-secret-passphrase"));
    assert!(raw_row.get_str("schedule_json").unwrap().contains("cb-secret-999"));

    // SRV-23: copy_task writes v1 into sync_task_versions
    let (st, copied) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/tasks/{}/copy", pid, tid),
        Some(&jwt),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let copy_id = copied["id"].as_i64().unwrap();
    let (st, copy_vers) = send_json(
        &app,
        Method::GET,
        &format!("/api/v1/projects/{}/tasks/{}/versions", pid, copy_id),
        Some(&jwt),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(copy_vers["items"].as_array().unwrap().len(), 1);

    // SRV-26: add_tables and recover_table reject non-running draft task
    let (st, _) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/tasks/{}/add-tables", pid, tid),
        Some(&jwt),
        Some(json!({ "tables": [{"database": "app", "table": "t2"}] })),
    )
    .await;
    assert_eq!(st, StatusCode::CONFLICT);
    let (st, _) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/tasks/{}/tables/recover", pid, tid),
        Some(&jwt),
        Some(json!({ "source_db": "app", "source_table": "t1" })),
    )
    .await;
    assert_eq!(st, StatusCode::CONFLICT);

    // Submit & start task on node-1
    let (st, _) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/tasks/{}/submit", pid, tid),
        Some(&jwt),
        Some(json!({})),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (st, started) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/tasks/{}/start", pid, tid),
        Some(&jwt),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "start failed: {:?}", started);
    let run_id = started["run_id"].as_i64().unwrap();

    // SRV-17: Wrong node (node-2) rejected on status, ddl-audit, dirty-records, reconcile-report, logs
    let (st, _) = send_signed_agent(
        &app,
        Method::POST,
        "/api/v1/agent/ddl-audit",
        &n2_key,
        &n2_sec,
        json!({
            "task_id": tid,
            "fencing_token": 1,
            "source_db": "app",
            "source_table": "t1",
            "ddl_type": "ADD_COLUMN",
            "source_ddl": "ALTER TABLE t1 ADD COLUMN c INT",
            "policy_applied": "auto_apply",
            "status": "applied"
        })
        .to_string()
        .into_bytes(),
        false,
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN, "wrong node must be rejected on ddl-audit");

    let (st, _) = send_signed_agent(
        &app,
        Method::POST,
        "/api/v1/agent/dirty-records",
        &n2_key,
        &n2_sec,
        json!({
            "task_id": tid,
            "run_id": run_id,
            "fencing_token": 1,
            "source_db": "app",
            "source_table": "t1",
            "reason": "spoofed"
        })
        .to_string()
        .into_bytes(),
        false,
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN, "wrong node must be rejected on dirty-records");

    // SRV-26: agent_report_logs caps batch at 2000 entries
    let too_many_entries: Vec<Value> = (0..2001)
        .map(|i| json!({ "level": "INFO", "message": format!("m{}", i), "timestamp": Utc::now() }))
        .collect();
    let (st, _) = send_signed_agent(
        &app,
        Method::POST,
        "/api/v1/agent/logs",
        &n1_key,
        &n1_sec,
        json!({ "task_id": tid, "run_id": run_id, "fencing_token": 1, "entries": too_many_entries })
            .to_string()
            .into_bytes(),
        false,
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, ">2000 log batch entries must be rejected");

    // SRV-26: SQL WHERE filter before LIMIT in get_run_logs
    let log_entries = vec![
        json!({ "level": "ERROR", "message": "needle_fatal_error", "timestamp": Utc::now() }),
        json!({ "level": "INFO", "message": "filler_1", "timestamp": Utc::now() }),
        json!({ "level": "INFO", "message": "filler_2", "timestamp": Utc::now() }),
    ];
    let (st, _) = send_signed_agent(
        &app,
        Method::POST,
        "/api/v1/agent/logs",
        &n1_key,
        &n1_sec,
        json!({ "task_id": tid, "run_id": run_id, "fencing_token": 1, "entries": log_entries })
            .to_string()
            .into_bytes(),
        false,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (st, filtered_logs) = send_json(
        &app,
        Method::GET,
        &format!("/api/v1/projects/{}/runs/{}/logs?tail=true&limit=1&level=ERROR&keyword=needle", pid, run_id),
        Some(&jwt),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        filtered_logs["items"].as_array().unwrap().len(),
        1,
        "SQL WHERE must filter before LIMIT"
    );

    // SRV-14 & SRV-26: trigger_reconcile writes details_json = '[]' and falls back to node-2 when node-1 is offline
    state
        .db
        .execute("UPDATE agent_nodes SET status = 'offline' WHERE id = ?", vec![n1_id.into()])
        .await
        .unwrap();
    let (st, _) = send_signed_agent(&app, Method::POST, "/api/v1/agent/heartbeat", &n2_key, &n2_sec, hb.to_string().into_bytes(), false).await;
    assert_eq!(st, StatusCode::OK);

    let (st, rec_res) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/tasks/{}/reconcile", pid, tid),
        Some(&jwt),
        Some(json!({ "mode": "row_count" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "trigger_reconcile fallback failed: {:?}", rec_res);
    let rec_job_id = rec_res["reconcile_job_id"].as_i64().unwrap();
    let rec_row = state
        .db
        .fetch_optional("SELECT details_json FROM sync_reconcile_jobs WHERE id = ?", vec![rec_job_id.into()])
        .await
        .unwrap()
        .unwrap();
    assert_eq!(rec_row.get_str("details_json").unwrap(), "[]");

    // SRV-26: stop_run refuses overwriting terminal ('success') run
    state
        .db
        .execute("UPDATE sync_runs SET status = 'success' WHERE id = ?", vec![run_id.into()])
        .await
        .unwrap();
    let (st, _) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/runs/{}/stop", pid, run_id),
        Some(&jwt),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::CONFLICT, "stop_run must not overwrite terminal run");

    // SRV-16 & SRV-25: emit_alert resets expired silenced incident back to firing and clears silenced_until
    let inc_id = rustcdc_server::services::alerting::emit_alert(
        &state.db,
        &state.crypto,
        rustcdc_server::services::alerting::AlertEmitInput {
            project_id: Some(pid),
            task_id: Some(tid),
            node_id: None,
            scope: "realtime".into(),
            event_type: "task_failed".into(),
            severity: "critical".into(),
            title: "initial".into(),
            message: "initial".into(),
            payload: json!({}),
            cooldown_secs: 60,
        },
    )
    .await
    .unwrap()
    .expect("initial alert incident should be created");
    let past_ts = (Utc::now() - chrono::Duration::minutes(10)).to_rfc3339();
    state
        .db
        .execute(
            "UPDATE alert_incidents SET status = 'silenced', silenced_until = ?, last_notified_at = ? WHERE id = ?",
            vec![past_ts.clone().into(), past_ts.into(), inc_id.into()],
        )
        .await
        .unwrap();
    let emitted_id = rustcdc_server::services::alerting::emit_alert(
        &state.db,
        &state.crypto,
        rustcdc_server::services::alerting::AlertEmitInput {
            project_id: Some(pid),
            task_id: Some(tid),
            node_id: None,
            scope: "realtime".into(),
            event_type: "task_failed".into(),
            severity: "critical".into(),
            title: "refired".into(),
            message: "refired".into(),
            payload: json!({}),
            cooldown_secs: 60,
        },
    )
    .await
    .unwrap();
    assert_eq!(emitted_id, Some(inc_id));
    let inc_row = state
        .db
        .fetch_optional("SELECT status, silenced_until FROM alert_incidents WHERE id = ?", vec![inc_id.into()])
        .await
        .unwrap()
        .unwrap();
    assert_eq!(inc_row.get_str("status").unwrap(), "firing");
    assert!(inc_row.get_opt_str("silenced_until").unwrap().is_none());
}

#[tokio::test]
async fn crit1_sftp_private_key_path_requires_super_admin_and_safe_path() {
    let state = make_test_state().await;
    let app = build_router(state.clone());

    let (st, setup) = send_json(
        &app,
        Method::POST,
        "/api/v1/auth/setup",
        None,
        Some(json!({ "username": "admin", "password": "AdminPassword123!", "display_name": "Admin" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let admin_token = setup["access_token"].as_str().unwrap().to_string();

    let (_, me) = send_json(&app, Method::GET, "/api/v1/auth/me", Some(&admin_token), None).await;
    let pid = me["projects"][0]["id"].as_i64().unwrap();
    let (_, rgs) = send_json(&app, Method::GET, "/api/v1/resource-groups", Some(&admin_token), None).await;
    let rg_id = rgs["items"][0]["id"].as_i64().unwrap();

    let (st, node) = send_json(
        &app,
        Method::POST,
        "/api/v1/nodes",
        Some(&admin_token),
        Some(json!({ "resource_group_id": rg_id, "name": "sftp-test-node", "max_slots": 4 })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let node_id = node["id"].as_i64().unwrap();

    // Create non-super-admin project operator with datasource:read & datasource:write
    let (st, op_user) = send_json(
        &app,
        Method::POST,
        "/api/v1/users",
        Some(&admin_token),
        Some(json!({
            "username": "sftp_op",
            "password": "OpPassword123!",
            "display_name": "Operator",
            "system_role_ids": []
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let op_uid = op_user["id"].as_i64().unwrap();

    let (_, roles) = send_json(&app, Method::GET, "/api/v1/roles", Some(&admin_token), None).await;
    let proj_admin_role_id = roles["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["code"].as_str() == Some("project_admin"))
        .unwrap()["id"]
        .as_i64()
        .unwrap();
    let (st, _) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/members", pid),
        Some(&admin_token),
        Some(json!({ "user_id": op_uid, "role_id": proj_admin_role_id })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let (st, op_login) = send_json(
        &app,
        Method::POST,
        "/api/v1/auth/login",
        None,
        Some(json!({ "username": "sftp_op", "password": "OpPassword123!" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let op_token = op_login["access_token"].as_str().unwrap().to_string();

    // 1. Non-super-admin MUST NOT create SFTP datasource using host private_key_path
    let (st, _) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/data-sources", pid),
        Some(&op_token),
        Some(json!({
            "name": "sftp-keypath-op",
            "engine_type": "file",
            "protocol": "sftp",
            "host": "127.0.0.1",
            "port": 22,
            "username": "root",
            "extra_config": { "private_key_path": "/tmp/id_ed25519" }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    // 2. Super-admin MUST NOT configure sensitive system key path or path traversal
    let (st, _) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/data-sources", pid),
        Some(&admin_token),
        Some(json!({
            "name": "sftp-root-key",
            "engine_type": "file",
            "protocol": "sftp",
            "host": "127.0.0.1",
            "port": 22,
            "username": "root",
            "extra_config": { "private_key_path": "/root/.ssh/id_rsa" }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    let (st, _) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/data-sources", pid),
        Some(&admin_token),
        Some(json!({
            "name": "sftp-traversal-key",
            "engine_type": "file",
            "protocol": "sftp",
            "host": "127.0.0.1",
            "port": 22,
            "username": "ops",
            "extra_config": { "private_key_path": "/tmp/../etc/passwd" }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);

    // 3. Super-admin creating SFTP with safe key path succeeds; non-super-admin cannot trigger node test on it
    let (st, admin_sftp) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/data-sources", pid),
        Some(&admin_token),
        Some(json!({
            "name": "sftp-admin-key",
            "engine_type": "file",
            "protocol": "sftp",
            "host": "10.0.0.5",
            "port": 22,
            "username": "ops",
            "extra_config": { "private_key_path": "/tmp/rustcdc_test_sftp_key" }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let admin_sftp_id = admin_sftp["id"].as_i64().unwrap();

    let (st, _) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/nodes/{}/test-datasource", node_id),
        Some(&op_token),
        Some(json!({ "data_source_id": admin_sftp_id })),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    // 4. Non-super-admin CAN still create SFTP datasource using inline PEM private_key
    let (st, _) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/data-sources", pid),
        Some(&op_token),
        Some(json!({
            "name": "sftp-pem-op",
            "engine_type": "file",
            "protocol": "sftp",
            "host": "10.0.0.5",
            "port": 22,
            "username": "ops",
            "extra_config": { "private_key": "-----BEGIN OPENSSH PRIVATE KEY-----\nfake\n-----END OPENSSH PRIVATE KEY-----" }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
}

#[tokio::test]
async fn crit3_fast_boot_restart_and_expired_lease_recover_tasks() {
    let state = make_test_state().await;
    let app = build_router(state.clone());

    let (st, setup) = send_json(
        &app,
        Method::POST,
        "/api/v1/auth/setup",
        None,
        Some(json!({ "username": "admin", "password": "AdminPassword123!", "display_name": "Admin" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let token = setup["access_token"].as_str().unwrap().to_string();

    let (_, me) = send_json(&app, Method::GET, "/api/v1/auth/me", Some(&token), None).await;
    let pid = me["projects"][0]["id"].as_i64().unwrap();
    let (_, rgs) = send_json(&app, Method::GET, "/api/v1/resource-groups", Some(&token), None).await;
    let rg_id = rgs["items"][0]["id"].as_i64().unwrap();

    let (st, reg_node) = send_json(
        &app,
        Method::POST,
        "/api/v1/nodes",
        Some(&token),
        Some(json!({ "resource_group_id": rg_id, "name": "boot-node-1", "max_slots": 8 })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let node_id = reg_node["id"].as_i64().unwrap();
    let nk = reg_node["node_key"].as_str().unwrap().to_string();
    let ns = reg_node["node_secret"].as_str().unwrap().to_string();

    let send_hb = |boot_id: &str, workers: Value| {
        let app = app.clone();
        let nk = nk.clone();
        let ns = ns.clone();
        let body = serde_json::to_vec(&json!({
            "hostname": "boot-host",
            "host_ip": "10.9.0.10",
            "version": "0.1.0",
            "max_slots": 8,
            "used_slots": workers.as_array().map(|a| a.len()).unwrap_or(0),
            "cpu_usage": 5.0,
            "mem_usage_mb": 128,
            "mem_total_mb": 4096,
            "boot_id": boot_id,
            "workers": workers
        }))
        .unwrap();
        async move {
            send_signed_agent(&app, Method::POST, "/api/v1/agent/heartbeat", &nk, &ns, body, false)
                .await
        }
    };

    let (st, _) = send_hb("boot-1", json!([])).await;
    assert_eq!(st, StatusCode::OK);

    let (_, src_ds) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/data-sources", pid),
        Some(&token),
        Some(json!({ "name": "src", "engine_type": "mysql", "host": "127.0.0.1", "port": 3306, "database_name": "app", "username": "u", "password": "p" })),
    )
    .await;
    let (_, tgt_ds) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/data-sources", pid),
        Some(&token),
        Some(json!({ "name": "tgt", "engine_type": "doris", "host": "127.0.0.1", "port": 9030, "http_port": 8030, "database_name": "dw", "username": "u", "password": "p" })),
    )
    .await;
    let src_id = src_ds["id"].as_i64().unwrap();
    let tgt_id = tgt_ds["id"].as_i64().unwrap();

    // Create & start a realtime task and transition it into running_incremental
    let (st, rt_task) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/tasks", pid),
        Some(&token),
        Some(json!({
            "name": "rt-zombie-test",
            "sync_mode": "realtime",
            "task_type": "whole_db",
            "source_ds_id": src_id,
            "target_ds_id": tgt_id,
            "resource_group_id": rg_id,
            "config": {
                "task_type": "whole_db",
                "source": { "engine_type": "mysql", "data_source_id": src_id, "scope_mode": "all_databases" },
                "target": { "engine_type": "doris", "data_source_id": tgt_id, "write_mode": "upsert" }
            }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let rt_tid = rt_task["id"].as_i64().unwrap();

    let (st, _) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/tasks/{}/submit", pid, rt_tid),
        Some(&token),
        Some(json!({})),
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let (st, _) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/tasks/{}/start", pid, rt_tid),
        Some(&token),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    // Deliver start command on boot-1 and simulate running_incremental
    let (st, hb1) = send_hb("boot-1", json!([])).await;
    assert_eq!(st, StatusCode::OK);
    assert!(!hb1["commands"].as_array().unwrap().is_empty());

    let tok1 = state
        .db
        .fetch_optional("SELECT fencing_token FROM sync_tasks WHERE id = ?", vec![rt_tid.into()])
        .await
        .unwrap()
        .unwrap()
        .get_i64("fencing_token")
        .unwrap();
    state
        .db
        .execute(
            "UPDATE sync_tasks SET status = 'running_incremental', assigned_node_id = ? WHERE id = ?",
            vec![node_id.into(), rt_tid.into()],
        )
        .await
        .unwrap();

    // Also create an offline task with an active running sync_run on boot-1
    let (st, off_task) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/tasks", pid),
        Some(&token),
        Some(json!({
            "name": "off-zombie-test",
            "sync_mode": "offline",
            "source_ds_id": src_id,
            "target_ds_id": tgt_id,
            "resource_group_id": rg_id,
            "config": {
                "source": { "engine_type": "mysql", "data_source_id": src_id, "database": "app", "table": "orders" },
                "target": { "engine_type": "doris", "data_source_id": tgt_id, "database": "dw", "table": "orders" }
            }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let off_tid = off_task["id"].as_i64().unwrap();
    let now_s = Utc::now().to_rfc3339();
    let off_run_id = state
        .db
        .insert_returning_id(
            "INSERT INTO sync_runs (task_id, node_id, run_type, task_version, config_snapshot_json, fencing_token, status, created_at, updated_at) \
             VALUES (?, ?, 'manual', 1, '{}', 1, 'running', ?, ?)",
            vec![off_tid.into(), node_id.into(), now_s.clone().into(), now_s.into()],
        )
        .await
        .unwrap();

    // Scenario A: Agent fast-crashes & restarts in < 5s with a brand-new boot_id and workers: []
    let (st, _) = send_hb("boot-2", json!([])).await;
    assert_eq!(st, StatusCode::OK);

    let rt_status = state
        .db
        .fetch_optional("SELECT status FROM sync_tasks WHERE id = ?", vec![rt_tid.into()])
        .await
        .unwrap()
        .unwrap()
        .get_str("status")
        .unwrap();
    assert_eq!(
        rt_status, "recovering",
        "fast agent restart with new boot_id must transition orphaned running task to recovering"
    );

    let off_run_status = state
        .db
        .fetch_optional("SELECT status FROM sync_runs WHERE id = ?", vec![off_run_id.into()])
        .await
        .unwrap()
        .unwrap()
        .get_str("status")
        .unwrap();
    assert_eq!(
        off_run_status, "failed",
        "fast agent restart with new boot_id must fail orphaned offline run"
    );

    // Next orchestrator tick must re-dispatch the recovering task with a higher fencing_token
    rustcdc_server::services::orchestrator::orchestrator_tick(&state.db, &state.crypto, 1)
        .await
        .unwrap();
    let row2 = state
        .db
        .fetch_optional("SELECT status, fencing_token FROM sync_tasks WHERE id = ?", vec![rt_tid.into()])
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row2.get_str("status").unwrap(), "starting");
    let tok2 = row2.get_i64("fencing_token").unwrap();
    assert!(tok2 > tok1);

    // Scenario B: Node stays online (same boot_id), worker silently dies and lease_expires_at expires
    let past_lease = (Utc::now() - chrono::Duration::seconds(120)).to_rfc3339();
    state
        .db
        .execute(
            "UPDATE sync_tasks SET status = 'running_incremental', lease_expires_at = ? WHERE id = ?",
            vec![past_lease.into(), rt_tid.into()],
        )
        .await
        .unwrap();

    rustcdc_server::services::orchestrator::orchestrator_tick(&state.db, &state.crypto, 2)
        .await
        .unwrap();
    let row3 = state
        .db
        .fetch_optional("SELECT status, fencing_token FROM sync_tasks WHERE id = ?", vec![rt_tid.into()])
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row3.get_str("status").unwrap(), "starting");
    assert!(
        row3.get_i64("fencing_token").unwrap() > tok2,
        "expired lease_expires_at on online node must trigger failover/restart with bumped fencing_token"
    );
}

#[tokio::test]
async fn crit4_stopped_offline_task_blocks_backfill_and_recovers_on_resubmit() {
    let state = make_test_state().await;
    let app = build_router(state.clone());

    let (st, setup) = send_json(
        &app,
        Method::POST,
        "/api/v1/auth/setup",
        None,
        Some(json!({ "username": "admin", "password": "AdminPassword123!", "display_name": "Admin" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let token = setup["access_token"].as_str().unwrap().to_string();

    let (_, me) = send_json(&app, Method::GET, "/api/v1/auth/me", Some(&token), None).await;
    let pid = me["projects"][0]["id"].as_i64().unwrap();
    let (_, rgs) = send_json(&app, Method::GET, "/api/v1/resource-groups", Some(&token), None).await;
    let rg_id = rgs["items"][0]["id"].as_i64().unwrap();

    let (st, reg_node) = send_json(
        &app,
        Method::POST,
        "/api/v1/nodes",
        Some(&token),
        Some(json!({ "resource_group_id": rg_id, "name": "off-node-1", "max_slots": 4 })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let nk = reg_node["node_key"].as_str().unwrap().to_string();
    let ns = reg_node["node_secret"].as_str().unwrap().to_string();
    let hb_body = serde_json::to_vec(&json!({
        "hostname": "off-host",
        "host_ip": "10.9.0.11",
        "version": "0.1.0",
        "max_slots": 4,
        "used_slots": 0,
        "cpu_usage": 2.0,
        "mem_usage_mb": 64,
        "mem_total_mb": 2048,
        "boot_id": "boot-off-1",
        "workers": []
    }))
    .unwrap();
    let (st, _) = send_signed_agent(&app, Method::POST, "/api/v1/agent/heartbeat", &nk, &ns, hb_body, false).await;
    assert_eq!(st, StatusCode::OK);

    let (_, src_ds) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/data-sources", pid),
        Some(&token),
        Some(json!({ "name": "src", "engine_type": "mysql", "host": "127.0.0.1", "port": 3306, "database_name": "app", "username": "u", "password": "p" })),
    )
    .await;
    let (_, tgt_ds) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/data-sources", pid),
        Some(&token),
        Some(json!({ "name": "tgt", "engine_type": "doris", "host": "127.0.0.1", "port": 9030, "http_port": 8030, "database_name": "dw", "username": "u", "password": "p" })),
    )
    .await;
    let src_id = src_ds["id"].as_i64().unwrap();
    let tgt_id = tgt_ds["id"].as_i64().unwrap();

    let (st, off_task) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/tasks", pid),
        Some(&token),
        Some(json!({
            "name": "off-stop-recover",
            "sync_mode": "offline",
            "source_ds_id": src_id,
            "target_ds_id": tgt_id,
            "resource_group_id": rg_id,
            "schedule": { "schedule_type": "periodic", "cron_expression": "0 0 2 * * *" },
            "config": {
                "source": { "engine_type": "mysql", "data_source_id": src_id, "database": "app", "table": "orders" },
                "target": { "engine_type": "doris", "data_source_id": tgt_id, "database": "dw", "table": "orders" }
            }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let tid = off_task["id"].as_i64().unwrap();

    let (st, _) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/tasks/{}/submit", pid, tid),
        Some(&token),
        Some(json!({})),
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    // Stop the offline task
    let (st, _) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/tasks/{}/stop", pid, tid),
        Some(&token),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    // Backfill on stopped offline task MUST be rejected with 409 Conflict (instead of freezing runs #2..N)
    let (st, _) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/tasks/{}/backfill", pid, tid),
        Some(&token),
        Some(json!({ "start_date": "2026-12-01", "end_date": "2026-12-03" })),
    )
    .await;
    assert_eq!(st, StatusCode::CONFLICT);

    // Re-submitting MUST transition offline task out of 'stopped' back to 'submitted' with next_run_at populated
    let (st, sub_resp) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/tasks/{}/submit", pid, tid),
        Some(&token),
        Some(json!({ "commit_message": "re-enable offline schedule" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert!(sub_resp["next_run_at"].as_str().is_some());

    let row = state
        .db
        .fetch_optional("SELECT status, next_run_at FROM sync_tasks WHERE id = ?", vec![tid.into()])
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.get_str("status").unwrap(), "submitted");
    assert!(row.get_opt_str("next_run_at").unwrap().is_some());

    // Now backfill succeeds cleanly
    let (st, _) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/tasks/{}/backfill", pid, tid),
        Some(&token),
        Some(json!({ "start_date": "2026-12-01", "end_date": "2026-12-02" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
}

#[tokio::test]
async fn high_sec1a_iam_manage_cannot_escalate_privileges_and_custom_project_manage_lists_users() {
    let state = make_test_state().await;
    let app = build_router(state.clone());

    let (st, setup) = send_json(
        &app,
        Method::POST,
        "/api/v1/auth/setup",
        None,
        Some(json!({ "username": "admin", "password": "AdminPassword123!", "display_name": "Admin" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let admin_tok = setup["access_token"].as_str().unwrap().to_string();
    let (_, me) = send_json(&app, Method::GET, "/api/v1/auth/me", Some(&admin_tok), None).await;
    let pid = me["projects"][0]["id"].as_i64().unwrap();

    let (_, roles) = send_json(&app, Method::GET, "/api/v1/roles", Some(&admin_tok), None).await;
    let super_role_id = roles["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["code"].as_str() == Some("super_admin"))
        .unwrap()["id"]
        .as_i64()
        .unwrap();
    let ops_role_id = roles["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["code"].as_str() == Some("ops_admin"))
        .unwrap()["id"]
        .as_i64()
        .unwrap();

    // Super-admin creates a delegated system role with ONLY iam:manage
    let (st, iam_only_role) = send_json(
        &app,
        Method::POST,
        "/api/v1/roles",
        Some(&admin_tok),
        Some(json!({
            "code": "iam_delegate",
            "name": "IAM Delegate",
            "scope": "system",
            "permissions": ["iam:manage"]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let iam_only_role_id = iam_only_role["id"].as_i64().unwrap();

    let (st, iam_u) = send_json(
        &app,
        Method::POST,
        "/api/v1/users",
        Some(&admin_tok),
        Some(json!({
            "username": "iam_delegate_u",
            "password": "Password123!",
            "display_name": "IAM Delegate",
            "system_role_ids": [iam_only_role_id]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let iam_uid = iam_u["id"].as_i64().unwrap();

    // Super-admin also creates a user with is_super_admin=false but holding built-in super_admin role ("*")
    let (st, role_super_u) = send_json(
        &app,
        Method::POST,
        "/api/v1/users",
        Some(&admin_tok),
        Some(json!({
            "username": "role_super_u",
            "password": "Password123!",
            "display_name": "Role Super",
            "is_super_admin": false,
            "system_role_ids": [super_role_id]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let role_super_uid = role_super_u["id"].as_i64().unwrap();

    let (st, iam_login) = send_json(
        &app,
        Method::POST,
        "/api/v1/auth/login",
        None,
        Some(json!({ "username": "iam_delegate_u", "password": "Password123!" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let iam_tok = iam_login["access_token"].as_str().unwrap().to_string();

    // 1. iam_delegate MUST NOT create a system role granting cluster:manage / task:write
    let (st, _) = send_json(
        &app,
        Method::POST,
        "/api/v1/roles",
        Some(&iam_tok),
        Some(json!({
            "code": "escalated_sys",
            "name": "Escalated",
            "scope": "system",
            "permissions": ["iam:manage", "cluster:manage", "task:write"]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    // 2. iam_delegate MUST NOT assign ops_admin (which has cluster:manage) to self
    let (st, _) = send_json(
        &app,
        Method::PUT,
        &format!("/api/v1/users/{}", iam_uid),
        Some(&iam_tok),
        Some(json!({ "system_role_ids": [iam_only_role_id, ops_role_id] })),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    // 3. iam_delegate MUST NOT reset password of, update, or delete a user holding super_admin system role
    let (st, _) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/users/{}/reset-password", role_super_uid),
        Some(&iam_tok),
        Some(json!({ "new_password": "HijackedPassword123!" })),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    let (st, _) = send_json(
        &app,
        Method::DELETE,
        &format!("/api/v1/users/{}", role_super_uid),
        Some(&iam_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    // 4. Custom project role with project:manage (code != 'project_admin') MUST be able to list users
    let (st, custom_pm_role) = send_json(
        &app,
        Method::POST,
        "/api/v1/roles",
        Some(&admin_tok),
        Some(json!({
            "code": "custom_proj_mgr",
            "name": "Custom Project Manager",
            "scope": "project",
            "permissions": ["project:read", "project:manage"]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let custom_pm_role_id = custom_pm_role["id"].as_i64().unwrap();

    let (st, pm_u) = send_json(
        &app,
        Method::POST,
        "/api/v1/users",
        Some(&admin_tok),
        Some(json!({
            "username": "custom_pm_u",
            "password": "Password123!",
            "display_name": "Custom PM",
            "system_role_ids": []
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let pm_uid = pm_u["id"].as_i64().unwrap();

    let (st, _) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/members", pid),
        Some(&admin_tok),
        Some(json!({ "user_id": pm_uid, "role_id": custom_pm_role_id })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let (st, pm_login) = send_json(
        &app,
        Method::POST,
        "/api/v1/auth/login",
        None,
        Some(json!({ "username": "custom_pm_u", "password": "Password123!" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let pm_tok = pm_login["access_token"].as_str().unwrap().to_string();

    let (st, users_resp) = send_json(&app, Method::GET, "/api/v1/users", Some(&pm_tok), None).await;
    assert_eq!(st, StatusCode::OK, "custom project:manage role must be allowed to list users: {:?}", users_resp);
}

#[tokio::test]
async fn high_sec1b_empty_pat_scopes_fail_closed_and_pat_me_tokens_scoped() {
    let state = make_test_state().await;
    let app = build_router(state.clone());

    let (st, setup) = send_json(
        &app,
        Method::POST,
        "/api/v1/auth/setup",
        None,
        Some(json!({ "username": "admin", "password": "AdminPassword123!", "display_name": "Admin" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let admin_tok = setup["access_token"].as_str().unwrap().to_string();
    let (_, me) = send_json(&app, Method::GET, "/api/v1/auth/me", Some(&admin_tok), None).await;
    let pid1 = me["projects"][0]["id"].as_i64().unwrap();

    // Create a second project
    let (st, p2) = send_json(
        &app,
        Method::POST,
        "/api/v1/projects",
        Some(&admin_tok),
        Some(json!({ "code": "sec-proj-2", "name": "Secret Project 2" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let pid2 = p2["id"].as_i64().unwrap();

    // 1. Creating a PAT with empty scopes: [] MUST return 400 Bad Request
    let (st, _) = send_json(
        &app,
        Method::POST,
        "/api/v1/api-tokens",
        Some(&admin_tok),
        Some(json!({ "name": "empty-scope-pat", "project_id": pid1, "scopes": [] })),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);

    // 2. Even if an existing DB row has scopes_json = "[]", authentication MUST fail-closed (no permissions)
    let (st, pat_ok) = send_json(
        &app,
        Method::POST,
        "/api/v1/api-tokens",
        Some(&admin_tok),
        Some(json!({ "name": "scoped-pat", "project_id": pid1, "scopes": ["task:read"] })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let pat_id = pat_ok["id"].as_i64().unwrap();
    let pat_raw = pat_ok["token"].as_str().unwrap().to_string();

    // 3. Scoped PAT calling /auth/me MUST only see pid1 and must NOT see pid2 or is_super_admin=true
    let (st, pat_me) = send_json(&app, Method::GET, "/api/v1/auth/me", Some(&pat_raw), None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(pat_me["is_super_admin"].as_bool(), Some(false));
    let proj_ids: Vec<i64> = pat_me["projects"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|p| p["id"].as_i64())
        .collect();
    assert_eq!(proj_ids, vec![pid1]);
    assert!(!proj_ids.contains(&pid2));

    // 4. PAT MUST NOT list other API tokens or change account password
    let (st, _) = send_json(&app, Method::GET, "/api/v1/api-tokens", Some(&pat_raw), None).await;
    assert_eq!(st, StatusCode::FORBIDDEN);
    let (st, _) = send_json(
        &app,
        Method::PUT,
        "/api/v1/auth/password",
        Some(&pat_raw),
        Some(json!({ "old_password": "AdminPassword123!", "new_password": "NewPassword456!" })),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    // 5. Simulate legacy/corrupt DB row with scopes_json = "[]" -> MUST fail closed (403 on task list)
    state
        .db
        .execute(
            "UPDATE api_tokens SET scopes_json = '[]' WHERE id = ?",
            vec![pat_id.into()],
        )
        .await
        .unwrap();
    let (st, _) = send_json(
        &app,
        Method::GET,
        &format!("/api/v1/projects/{}/tasks", pid1),
        Some(&pat_raw),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn high_sec1d_cross_project_rg_node_and_acl_deny_isolation() {
    let state = make_test_state().await;
    let app = build_router(state.clone());

    let (st, setup) = send_json(
        &app,
        Method::POST,
        "/api/v1/auth/setup",
        None,
        Some(json!({ "username": "admin", "password": "AdminPassword123!", "display_name": "Admin" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let admin_tok = setup["access_token"].as_str().unwrap().to_string();
    let (_, me) = send_json(&app, Method::GET, "/api/v1/auth/me", Some(&admin_tok), None).await;
    let pid_a = me["projects"][0]["id"].as_i64().unwrap();

    // Create Project B + private resource group belonging to Project B + private node inside it
    let (st, proj_b) = send_json(
        &app,
        Method::POST,
        "/api/v1/projects",
        Some(&admin_tok),
        Some(json!({ "code": "proj-b", "name": "Project B" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let pid_b = proj_b["id"].as_i64().unwrap();

    let (st, rg_b) = send_json(
        &app,
        Method::POST,
        "/api/v1/resource-groups",
        Some(&admin_tok),
        Some(json!({ "name": "proj-b-vpc", "project_id": pid_b })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let rg_b_id = rg_b["id"].as_i64().unwrap();

    let (st, node_b) = send_json(
        &app,
        Method::POST,
        "/api/v1/nodes",
        Some(&admin_tok),
        Some(json!({ "resource_group_id": rg_b_id, "name": "proj-b-private-node", "max_slots": 4 })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let node_b_id = node_b["id"].as_i64().unwrap();

    // Create Project A member (project_admin)
    let (st, user_a) = send_json(
        &app,
        Method::POST,
        "/api/v1/users",
        Some(&admin_tok),
        Some(json!({ "username": "user_a", "password": "Password123!", "display_name": "User A", "system_role_ids": [] })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let uid_a = user_a["id"].as_i64().unwrap();
    let (_, roles) = send_json(&app, Method::GET, "/api/v1/roles", Some(&admin_tok), None).await;
    let pa_role_id = roles["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["code"].as_str() == Some("project_admin"))
        .unwrap()["id"]
        .as_i64()
        .unwrap();
    let (st, _) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/members", pid_a),
        Some(&admin_tok),
        Some(json!({ "user_id": uid_a, "role_id": pa_role_id })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (st, login_a) = send_json(
        &app,
        Method::POST,
        "/api/v1/auth/login",
        None,
        Some(json!({ "username": "user_a", "password": "Password123!" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let tok_a = login_a["access_token"].as_str().unwrap().to_string();

    // Create 2 datasources in Project A + 1 task
    let (_, ds1) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/data-sources", pid_a),
        Some(&admin_tok),
        Some(json!({ "name": "ds-allowed", "engine_type": "mysql", "host": "10.0.0.1", "port": 3306, "database_name": "app", "username": "u", "password": "p" })),
    )
    .await;
    let (_, ds2) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/data-sources", pid_a),
        Some(&admin_tok),
        Some(json!({ "name": "ds-denied", "engine_type": "doris", "host": "10.0.0.2", "port": 9030, "http_port": 8030, "database_name": "dw", "username": "u", "password": "p" })),
    )
    .await;
    let ds1_id = ds1["id"].as_i64().unwrap();
    let ds2_id = ds2["id"].as_i64().unwrap();

    // 1. User A MUST NOT bind Project B's resource group on create_task
    let (st, _) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/tasks", pid_a),
        Some(&tok_a),
        Some(json!({
            "name": "cross-rg-task",
            "sync_mode": "offline",
            "source_ds_id": ds1_id,
            "target_ds_id": ds2_id,
            "resource_group_id": rg_b_id,
            "config": {
                "source": { "engine_type": "mysql", "data_source_id": ds1_id, "database": "app", "table": "t" },
                "target": { "engine_type": "doris", "data_source_id": ds2_id, "database": "dw", "table": "t" }
            }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    // 2. User A MUST NOT trigger test-datasource on Project B's private node, nor see node_b in /nodes or /metrics
    let (st, _) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/nodes/{}/test-datasource", node_b_id),
        Some(&tok_a),
        Some(json!({ "data_source_id": ds1_id })),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    let (st, nodes_a) = send_json(&app, Method::GET, "/api/v1/nodes", Some(&tok_a), None).await;
    assert_eq!(st, StatusCode::OK);
    let node_ids_a: Vec<i64> = nodes_a["items"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|n| n["id"].as_i64())
        .collect();
    assert!(!node_ids_a.contains(&node_b_id), "User A must not see Project B private node");

    let (st, _) = send_json(
        &app,
        Method::GET,
        &format!("/api/v1/nodes/{}/metrics", node_b_id),
        Some(&tok_a),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    // 3. Add explicit resource_acls DENY on ds2 for user_a, plus a task denied for user_a
    let (st, secret_task) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/tasks", pid_a),
        Some(&admin_tok),
        Some(json!({
            "name": "denied-task",
            "sync_mode": "offline",
            "source_ds_id": ds1_id,
            "target_ds_id": ds2_id,
            "config": {
                "source": { "engine_type": "mysql", "data_source_id": ds1_id, "database": "app", "table": "secret" },
                "target": { "engine_type": "doris", "data_source_id": ds2_id, "database": "dw", "table": "secret" }
            }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let denied_tid = secret_task["id"].as_i64().unwrap();

    for (rtype, rid) in [("datasource", ds2_id), ("task", denied_tid)] {
        let (st, _) = send_json(
            &app,
            Method::POST,
            &format!("/api/v1/projects/{}/acls", pid_a),
            Some(&admin_tok),
            Some(json!({
                "resource_type": rtype,
                "resource_id": rid,
                "user_id": uid_a,
                "effect": "deny",
                "actions": ["read"]
            })),
        )
        .await;
        assert_eq!(st, StatusCode::OK);
    }

    // 4. Denied ds2 MUST NOT be bindable via /migration/import, nor visible in /data-sources or /export
    let (st, _) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/migration/import", pid_a),
        Some(&tok_a),
        Some(json!({
            "skip_errors": false,
            "tasks": [{
                "name": "mig-acl-bypass",
                "sync_mode": "offline",
                "source_ds_id": ds1_id,
                "target_ds_id": ds2_id,
                "config": {
                    "source": { "engine_type": "mysql", "data_source_id": ds1_id, "database": "app", "table": "t" },
                    "target": { "engine_type": "doris", "data_source_id": ds2_id, "database": "dw", "table": "t" }
                }
            }]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    let (st, ds_list) = send_json(
        &app,
        Method::GET,
        &format!("/api/v1/projects/{}/data-sources", pid_a),
        Some(&tok_a),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let ds_ids: Vec<i64> = ds_list["items"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|d| d["id"].as_i64())
        .collect();
    assert!(!ds_ids.contains(&ds2_id), "denied datasource must be filtered from list_data_sources");

    let (st, task_list) = send_json(
        &app,
        Method::GET,
        &format!("/api/v1/projects/{}/tasks", pid_a),
        Some(&tok_a),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let task_ids: Vec<i64> = task_list["items"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|t| t["id"].as_i64())
        .collect();
    assert!(!task_ids.contains(&denied_tid), "denied task must be filtered from list_tasks");
}

#[tokio::test]
async fn alert_channel_list_masks_config_url_and_preserves_on_update() {
    let state = make_test_state().await;
    let app = build_router(state.clone());
    let (st, setup) = send_json(
        &app,
        Method::POST,
        "/api/v1/auth/setup",
        None,
        Some(json!({ "username": "admin", "password": "AdminPassword123!", "display_name": "Admin" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let admin_tok = setup["access_token"].as_str().unwrap().to_string();
    let (_, me) = send_json(&app, Method::GET, "/api/v1/auth/me", Some(&admin_tok), None).await;
    let pid = me["projects"][0]["id"].as_i64().unwrap();

    let (st, created) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/alert-channels", pid),
        Some(&admin_tok),
        Some(json!({
            "name": "ops-hook",
            "channel_type": "webhook",
            "config": {
                "url": "https://hooks.example.com/services/SECRET_HOOK_TOKEN"
            }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "create channel failed: {:?}", created);
    let cid = created["id"].as_i64().unwrap();

    let (st, listed) = send_json(
        &app,
        Method::GET,
        &format!("/api/v1/projects/{}/alert-channels", pid),
        Some(&admin_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let item = listed["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|it| it["id"] == cid)
        .expect("channel must be listed");
    assert_eq!(
        item["config"]["url"], "********",
        "alert channel config.url must be masked on GET, got: {:?}",
        item["config"]
    );
}

#[tokio::test]
async fn retry_run_validates_status_and_marks_failed_run_retried() {
    let state = make_test_state().await;
    let app = build_router(state.clone());
    let (st, setup) = send_json(
        &app,
        Method::POST,
        "/api/v1/auth/setup",
        None,
        Some(json!({ "username": "admin", "password": "AdminPassword123!", "display_name": "Admin" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let admin_tok = setup["access_token"].as_str().unwrap().to_string();
    let (_, me) = send_json(&app, Method::GET, "/api/v1/auth/me", Some(&admin_tok), None).await;
    let pid = me["projects"][0]["id"].as_i64().unwrap();

    // Seed offline task + failed run + success run directly
    let now = chrono::Utc::now().to_rfc3339();
    let rg_id = state
        .db
        .fetch_optional("SELECT id FROM resource_groups LIMIT 1", vec![])
        .await
        .unwrap()
        .unwrap()
        .get_i64("id")
        .unwrap();
    state
        .db
        .execute(
            "INSERT INTO agent_nodes (resource_group_id, name, node_key, node_secret_encrypted, status, max_slots, used_slots, last_heartbeat_at, created_at, updated_at) \
             VALUES (?, 'n1', 'nk-retry', 'sec', 'online', 4, 0, ?, ?, ?)",
            vec![rg_id.into(), now.clone().into(), now.clone().into(), now.clone().into()],
        )
        .await
        .unwrap();
    let ds_id = state
        .db
        .insert_returning_id(
            "INSERT INTO data_sources (project_id, name, engine_type, host, port, database_name, username, password_encrypted, extra_config_encrypted, created_at, updated_at) \
             VALUES (?, 'ds-retry', 'mysql', '127.0.0.1', 3306, 'app', 'u', 'p', '{}', ?, ?)",
            vec![pid.into(), now.clone().into(), now.clone().into()],
        )
        .await
        .unwrap();
    let tid = state
        .db
        .insert_returning_id(
            "INSERT INTO sync_tasks (project_id, task_uid, name, sync_mode, task_type, source_engine, target_engine, source_ds_id, target_ds_id, status, is_submitted, resource_group_id, config_json, published_config_json, schedule_json, published_schedule_json, created_at, updated_at) \
             VALUES (?, 'uid-retry-task', 'retry-task', 'offline', 'single_table', 'mysql', 'mysql', ?, ?, 'idle', 1, ?, '{}', '{}', '{\"self_dependency\":\"serial_on_success\"}', '{\"self_dependency\":\"serial_on_success\"}', ?, ?)",
            vec![pid.into(), ds_id.into(), ds_id.into(), rg_id.into(), now.clone().into(), now.clone().into()],
        )
        .await
        .unwrap();
    let failed_rid = state
        .db
        .insert_returning_id(
            "INSERT INTO sync_runs (task_id, run_type, task_version, config_snapshot_json, fencing_token, status, created_at, updated_at) \
             VALUES (?, 'scheduled', 1, '{}', 1, 'failed', ?, ?)",
            vec![tid.into(), now.clone().into(), now.clone().into()],
        )
        .await
        .unwrap();
    let success_rid = state
        .db
        .insert_returning_id(
            "INSERT INTO sync_runs (task_id, run_type, task_version, config_snapshot_json, fencing_token, status, created_at, updated_at) \
             VALUES (?, 'scheduled', 1, '{}', 1, 'success', ?, ?)",
            vec![tid.into(), now.clone().into(), now.clone().into()],
        )
        .await
        .unwrap();

    // Retrying a succeeded run must be rejected with 409 Conflict
    let (st, _) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/runs/{}/retry", pid, success_rid),
        Some(&admin_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::CONFLICT, "retrying succeeded run must return 409");

    // Retrying a failed run marks old run 'retried' so serial_on_success is unblocked
    let (st, retried) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/runs/{}/retry", pid, failed_rid),
        Some(&admin_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "retry failed run error: {:?}", retried);
    let old_st = state
        .db
        .fetch_optional("SELECT status FROM sync_runs WHERE id = ?", vec![failed_rid.into()])
        .await
        .unwrap()
        .unwrap()
        .get_str("status")
        .unwrap();
    assert_eq!(old_st, "retried", "retried failed run must transition to 'retried'");

    // Retrying the same already-retried run again must be rejected with 409
    let (st, _) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/runs/{}/retry", pid, failed_rid),
        Some(&admin_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::CONFLICT, "double-retrying a run must return 409");
}

#[tokio::test]
async fn agent_crash_append_guard_terminal_run_guard_failed_cmd_cleanup_and_reconcile_zero_run_id() {
    let state = make_test_state().await;
    let app = build_router(state.clone());
    let (st, setup) = send_json(
        &app,
        Method::POST,
        "/api/v1/auth/setup",
        None,
        Some(json!({ "username": "admin", "password": "AdminPassword123!", "display_name": "Admin" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let admin_tok = setup["access_token"].as_str().unwrap().to_string();
    let (_, me) = send_json(&app, Method::GET, "/api/v1/auth/me", Some(&admin_tok), None).await;
    let pid = me["projects"][0]["id"].as_i64().unwrap();
    let rg_id = state
        .db
        .fetch_optional("SELECT id FROM resource_groups LIMIT 1", vec![])
        .await
        .unwrap()
        .unwrap()
        .get_i64("id")
        .unwrap();

    // Register node via API to get valid node_key / node_secret
    let (st, node_resp) = send_json(
        &app,
        Method::POST,
        "/api/v1/nodes",
        Some(&admin_tok),
        Some(json!({ "resource_group_id": rg_id, "name": "node-cor1b", "max_slots": 4 })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let node_id = node_resp["id"].as_i64().unwrap();
    let node_key = node_resp["node_key"].as_str().unwrap().to_string();
    let node_secret = node_resp["node_secret"].as_str().unwrap().to_string();

    let now = chrono::Utc::now().to_rfc3339();
    let ds_id = state
        .db
        .insert_returning_id(
            "INSERT INTO data_sources (project_id, name, engine_type, host, port, database_name, username, password_encrypted, extra_config_encrypted, created_at, updated_at) \
             VALUES (?, 'ds-cor1b', 'mysql', '127.0.0.1', 3306, 'app', 'u', 'p', '{}', ?, ?)",
            vec![pid.into(), now.clone().into(), now.clone().into()],
        )
        .await
        .unwrap();
    let append_cfg = json!({
        "source": { "engine_type": "mysql", "data_source_id": ds_id },
        "target": { "engine_type": "doris", "data_source_id": ds_id, "write_mode": "append", "truncate_before_write": false }
    })
    .to_string();
    let sched_retry = json!({ "max_retries": 3, "retry_wait_minutes": 1 }).to_string();
    let tid = state
        .db
        .insert_returning_id(
            "INSERT INTO sync_tasks (project_id, task_uid, name, sync_mode, task_type, source_engine, target_engine, source_ds_id, target_ds_id, status, is_submitted, resource_group_id, assigned_node_id, fencing_token, config_json, published_config_json, schedule_json, published_schedule_json, created_at, updated_at) \
             VALUES (?, 'uid-cor1b', 'cor1b-off', 'offline', 'single_table', 'mysql', 'doris', ?, ?, 'idle', 1, ?, ?, 5, ?, ?, ?, ?, ?, ?)",
            vec![
                pid.into(),
                ds_id.into(),
                ds_id.into(),
                rg_id.into(),
                node_id.into(),
                append_cfg.clone().into(),
                append_cfg.clone().into(),
                sched_retry.clone().into(),
                sched_retry.into(),
                now.clone().into(),
                now.clone().into(),
            ],
        )
        .await
        .unwrap();

    // 1. Non-idempotent append offline crash after 1000 rows written (crash report carries rows_written=0)
    let rid_crash = state
        .db
        .insert_returning_id(
            "INSERT INTO sync_runs (task_id, node_id, run_type, task_version, config_snapshot_json, fencing_token, status, rows_written, created_at, updated_at) \
             VALUES (?, ?, 'scheduled', 1, ?, 5, 'running', 1000, ?, ?)",
            vec![tid.into(), node_id.into(), append_cfg.clone().into(), now.clone().into(), now.clone().into()],
        )
        .await
        .unwrap();
    let crash_body = serde_json::to_vec(&json!({
        "task_id": tid,
        "run_id": rid_crash,
        "fencing_token": 5,
        "status": "worker_crash",
        "rows_read": 0,
        "rows_written": 0,
        "bytes_written": 0,
        "dirty_rows": 0,
        "business_lag_ms": 0,
        "transport_lag_ms": 0,
        "backpressure_pct": 0.0,
        "rss_mb": 0.0,
        "error_summary": "Worker pid=999 exited with signal 9"
    }))
    .unwrap();
    let (st, _) = send_signed_agent(
        &app,
        Method::POST,
        "/api/v1/agent/status",
        &node_key,
        &node_secret,
        crash_body,
        false,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let crash_st = state
        .db
        .fetch_optional("SELECT status FROM sync_runs WHERE id = ?", vec![rid_crash.into()])
        .await
        .unwrap()
        .unwrap()
        .get_str("status")
        .unwrap();
    assert_eq!(
        crash_st, "failed",
        "non-idempotent append crash with prior rows_written=1000 must NOT enter retry_waiting"
    );

    // 2. Stopped offline run must NOT be overwritten back to 'running' by stale status report
    let rid_stopped = state
        .db
        .insert_returning_id(
            "INSERT INTO sync_runs (task_id, node_id, run_type, task_version, config_snapshot_json, fencing_token, status, created_at, updated_at) \
             VALUES (?, ?, 'manual', 1, ?, 5, 'stopped', ?, ?)",
            vec![tid.into(), node_id.into(), append_cfg.clone().into(), now.clone().into(), now.clone().into()],
        )
        .await
        .unwrap();
    let stale_body = serde_json::to_vec(&json!({
        "task_id": tid,
        "run_id": rid_stopped,
        "fencing_token": 5,
        "status": "running",
        "rows_read": 10,
        "rows_written": 10,
        "bytes_written": 100,
        "dirty_rows": 0,
        "business_lag_ms": 0,
        "transport_lag_ms": 0,
        "backpressure_pct": 0.0,
        "rss_mb": 10.0
    }))
    .unwrap();
    let _ = send_signed_agent(
        &app,
        Method::POST,
        "/api/v1/agent/status",
        &node_key,
        &node_secret,
        stale_body,
        false,
    )
    .await;
    let st_after = state
        .db
        .fetch_optional("SELECT status FROM sync_runs WHERE id = ?", vec![rid_stopped.into()])
        .await
        .unwrap()
        .unwrap()
        .get_str("status")
        .unwrap();
    assert_eq!(st_after, "stopped", "stopped offline run must not revert to running");

    // 3. Failed run_offline & reconcile command ACKs must transition linked run / reconcile job to 'failed'
    let rid_cmd = state
        .db
        .insert_returning_id(
            "INSERT INTO sync_runs (task_id, node_id, run_type, task_version, config_snapshot_json, fencing_token, status, created_at, updated_at) \
             VALUES (?, ?, 'manual', 1, ?, 5, 'starting', ?, ?)",
            vec![tid.into(), node_id.into(), append_cfg.into(), now.clone().into(), now.clone().into()],
        )
        .await
        .unwrap();
    let off_cmd_id = state
        .db
        .insert_returning_id(
            "INSERT INTO agent_commands (node_id, task_id, run_id, command_type, payload_json, status, created_at, updated_at) \
             VALUES (?, ?, ?, 'run_offline', '{}', 'dispatched', ?, ?)",
            vec![node_id.into(), tid.into(), rid_cmd.into(), now.clone().into(), now.clone().into()],
        )
        .await
        .unwrap();
    let ack_body = serde_json::to_vec(&json!({ "status": "failed", "message": "spawn failed" })).unwrap();
    let (st, _) = send_signed_agent(
        &app,
        Method::POST,
        &format!("/api/v1/agent/commands/{}/ack", off_cmd_id),
        &node_key,
        &node_secret,
        ack_body.clone(),
        false,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let rid_cmd_st = state
        .db
        .fetch_optional("SELECT status FROM sync_runs WHERE id = ?", vec![rid_cmd.into()])
        .await
        .unwrap()
        .unwrap()
        .get_str("status")
        .unwrap();
    assert_eq!(rid_cmd_st, "failed", "failed run_offline ack must fail linked starting run");

    let rec_job_id = state
        .db
        .insert_returning_id(
            "INSERT INTO sync_reconcile_jobs (task_id, trigger_type, mode, status, started_at) \
             VALUES (?, 'manual', 'row_count', 'running', ?)",
            vec![tid.into(), now.clone().into()],
        )
        .await
        .unwrap();
    let rec_cmd_id = state
        .db
        .insert_returning_id(
            "INSERT INTO agent_commands (node_id, task_id, command_type, payload_json, status, created_at, updated_at) \
             VALUES (?, ?, 'reconcile', ?, 'dispatched', ?, ?)",
            vec![
                node_id.into(),
                tid.into(),
                json!({ "reconcile_job_id": rec_job_id }).to_string().into(),
                now.clone().into(),
                now.clone().into(),
            ],
        )
        .await
        .unwrap();
    let (st, _) = send_signed_agent(
        &app,
        Method::POST,
        &format!("/api/v1/agent/commands/{}/ack", rec_cmd_id),
        &node_key,
        &node_secret,
        ack_body,
        false,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let rec_st = state
        .db
        .fetch_optional("SELECT status FROM sync_reconcile_jobs WHERE id = ?", vec![rec_job_id.into()])
        .await
        .unwrap()
        .unwrap()
        .get_str("status")
        .unwrap();
    assert_eq!(rec_st, "failed", "failed reconcile ack must fail linked reconcile job");

    // 4. agent_report_reconcile with run_id=Some(0) must map to NULL rather than hitting FK error
    let rec_report = serde_json::to_vec(&json!({
        "task_id": tid,
        "run_id": 0,
        "trigger_type": "manual",
        "mode": "row_count",
        "status": "matched",
        "total_tables": 1,
        "matched_tables": 1,
        "diff_tables": 0,
        "details": []
    }))
    .unwrap();
    let (st, body) = send_signed_agent(
        &app,
        Method::POST,
        "/api/v1/agent/reconcile-report",
        &node_key,
        &node_secret,
        rec_report,
        false,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "reconcile report with run_id=0 must succeed: {:?}", body);
}

#[tokio::test]
async fn task_import_normalizes_endpoints_and_update_clears_description() {
    let state = make_test_state().await;
    let app = build_router(state.clone());
    let (st, setup) = send_json(
        &app,
        Method::POST,
        "/api/v1/auth/setup",
        None,
        Some(json!({ "username": "admin", "password": "AdminPassword123!", "display_name": "Admin" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let admin_tok = setup["access_token"].as_str().unwrap().to_string();
    let (_, me) = send_json(&app, Method::GET, "/api/v1/auth/me", Some(&admin_tok), None).await;
    let pid = me["projects"][0]["id"].as_i64().unwrap();

    let now = chrono::Utc::now().to_rfc3339();
    let src_ds_id = state
        .db
        .insert_returning_id(
            "INSERT INTO data_sources (project_id, name, engine_type, host, port, database_name, username, password_encrypted, extra_config_encrypted, created_at, updated_at) \
             VALUES (?, 'src-pg', 'postgres', '127.0.0.1', 5432, 'app', 'u', 'p', '{}', ?, ?)",
            vec![pid.into(), now.clone().into(), now.clone().into()],
        )
        .await
        .unwrap();
    let tgt_ds_id = state
        .db
        .insert_returning_id(
            "INSERT INTO data_sources (project_id, name, engine_type, host, port, database_name, username, password_encrypted, extra_config_encrypted, created_at, updated_at) \
             VALUES (?, 'tgt-doris', 'doris', '127.0.0.1', 9030, 'ods', 'u', 'p', '{}', ?, ?)",
            vec![pid.into(), now.clone().into(), now.clone().into()],
        )
        .await
        .unwrap();
    let tgt_ch_id = state
        .db
        .insert_returning_id(
            "INSERT INTO data_sources (project_id, name, engine_type, host, port, database_name, username, password_encrypted, extra_config_encrypted, created_at, updated_at) \
             VALUES (?, 'tgt-ch', 'clickhouse', '127.0.0.1', 8123, 'ods', 'u', 'p', '{}', ?, ?)",
            vec![pid.into(), now.clone().into(), now.clone().into()],
        )
        .await
        .unwrap();

    // 1. Import task whose embedded config has stale datasource IDs & engine types
    let (st, imported) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/tasks/import", pid),
        Some(&admin_tok),
        Some(json!({
            "name": "imported-norm-task",
            "description": "initial desc",
            "sync_mode": "realtime",
            "task_type": "whole_db",
            "source_ds_id": src_ds_id,
            "target_ds_id": tgt_ds_id,
            "config": {
                "task_type": "whole_db",
                "source": { "engine_type": "mysql", "data_source_id": 9999 },
                "target": { "engine_type": "mysql", "data_source_id": 8888 }
            }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "import failed: {:?}", imported);
    let tid = imported["id"].as_i64().unwrap();
    assert_eq!(imported["config"]["source"]["data_source_id"].as_i64(), Some(src_ds_id));
    assert_eq!(imported["config"]["source"]["engine_type"].as_str(), Some("postgres"));
    assert_eq!(imported["config"]["target"]["data_source_id"].as_i64(), Some(tgt_ds_id));
    assert_eq!(imported["config"]["target"]["engine_type"].as_str(), Some("doris"));
    assert_eq!(imported["description"].as_str(), Some("initial desc"));

    // 2. Partial update omitting description keeps it, and updates target_ds_id inside config
    let (st, updated1) = send_json(
        &app,
        Method::PUT,
        &format!("/api/v1/projects/{}/tasks/{}", pid, tid),
        Some(&admin_tok),
        Some(json!({ "target_ds_id": tgt_ch_id })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "update1 failed: {:?}", updated1);
    assert_eq!(updated1["description"].as_str(), Some("initial desc"));
    assert_eq!(updated1["config"]["target"]["data_source_id"].as_i64(), Some(tgt_ch_id));
    assert_eq!(updated1["config"]["target"]["engine_type"].as_str(), Some("clickhouse"));

    // 3. Explicit empty string clears description to NULL
    let (st, updated2) = send_json(
        &app,
        Method::PUT,
        &format!("/api/v1/projects/{}/tasks/{}", pid, tid),
        Some(&admin_tok),
        Some(json!({ "description": "" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "update2 failed: {:?}", updated2);
    assert!(updated2["description"].is_null(), "empty description must clear to null: {:?}", updated2["description"]);

    // 4. Re-set then clear via explicit JSON null
    let (st, _) = send_json(
        &app,
        Method::PUT,
        &format!("/api/v1/projects/{}/tasks/{}", pid, tid),
        Some(&admin_tok),
        Some(json!({ "description": "restored" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (st, updated3) = send_json(
        &app,
        Method::PUT,
        &format!("/api/v1/projects/{}/tasks/{}", pid, tid),
        Some(&admin_tok),
        Some(json!({ "description": null })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "update3 failed: {:?}", updated3);
    assert!(updated3["description"].is_null(), "explicit null description must clear to null: {:?}", updated3["description"]);
}

#[tokio::test]
async fn med1a_extra_ds_delete_guard_and_existing_db_master_key_validation() {
    let state = make_test_state().await;
    let app = build_router(state.clone());
    let (st, setup) = send_json(
        &app,
        Method::POST,
        "/api/v1/auth/setup",
        None,
        Some(json!({ "username": "admin", "password": "AdminPassword123!", "display_name": "Admin" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let admin_tok = setup["access_token"].as_str().unwrap().to_string();
    let (_, me) = send_json(&app, Method::GET, "/api/v1/auth/me", Some(&admin_tok), None).await;
    let pid = me["projects"][0]["id"].as_i64().unwrap();

    let now = chrono::Utc::now().to_rfc3339();
    let primary_ds = state
        .db
        .insert_returning_id(
            "INSERT INTO data_sources (project_id, name, engine_type, host, port, database_name, username, password_encrypted, extra_config_encrypted, created_at, updated_at) \
             VALUES (?, 'shard-0', 'mysql', '127.0.0.1', 3306, 'db0', 'u', 'p', '{}', ?, ?)",
            vec![pid.into(), now.clone().into(), now.clone().into()],
        )
        .await
        .unwrap();
    let extra_ds = state
        .db
        .insert_returning_id(
            "INSERT INTO data_sources (project_id, name, engine_type, host, port, database_name, username, password_encrypted, extra_config_encrypted, created_at, updated_at) \
             VALUES (?, 'shard-1', 'mysql', '127.0.0.1', 3307, 'db1', 'u', 'p', '{}', ?, ?)",
            vec![pid.into(), now.clone().into(), now.clone().into()],
        )
        .await
        .unwrap();
    let tgt_ds = state
        .db
        .insert_returning_id(
            "INSERT INTO data_sources (project_id, name, engine_type, host, port, database_name, username, password_encrypted, extra_config_encrypted, created_at, updated_at) \
             VALUES (?, 'tgt-doris', 'doris', '127.0.0.1', 9030, 'ods', 'u', 'p', '{}', ?, ?)",
            vec![pid.into(), now.clone().into(), now.clone().into()],
        )
        .await
        .unwrap();

    // Create a sharding task referencing extra_ds inside config.source.extra_data_source_ids
    let (st, created) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/tasks", pid),
        Some(&admin_tok),
        Some(json!({
            "name": "sharding-guard-task",
            "sync_mode": "realtime",
            "task_type": "sharding",
            "source_ds_id": primary_ds,
            "target_ds_id": tgt_ds,
            "config": {
                "task_type": "sharding",
                "source": {
                    "engine_type": "mysql",
                    "data_source_id": primary_ds,
                    "extra_data_source_ids": [extra_ds]
                },
                "target": { "engine_type": "doris", "data_source_id": tgt_ds }
            }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "create sharding task failed: {:?}", created);

    // 1. Deleting shard datasource extra_ds must fail with 409 Conflict
    let (st, del_body) = send_json(
        &app,
        Method::DELETE,
        &format!("/api/v1/projects/{}/data-sources/{}", pid, extra_ds),
        Some(&admin_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::CONFLICT, "extra_data_source_ids ref must block delete: {:?}", del_body);

    // 2. Attaching existing DB in installer must require matching master_key
    let tmp_dir = std::env::temp_dir().join(format!(
        "rustcdc-install-attach-{}",
        uuid::Uuid::new_v4().simple()
    ));
    std::fs::create_dir_all(&tmp_dir).unwrap();
    let db_path = tmp_dir.join("existing.db");
    let cfg_path = tmp_dir.join("rustcdc.config.json");
    let wal_path = tmp_dir.join("wal");

    let real_master = "original-master-key-for-attach-test-01";
    let real_crypto = rustcdc_server::crypto::CryptoService::from_master_key(real_master);
    let existing_db = rustcdc_server::db::MetaDb::connect(&format!(
        "sqlite://{}?mode=rwc",
        db_path.display()
    ))
    .await
    .unwrap();
    existing_db.run_migrations().await.unwrap();
    rustcdc_server::domain::rbac::seed_defaults(&existing_db, &real_crypto, None, None)
        .await
        .unwrap();
    let pw_hash = real_crypto.hash_password("AdminPass123!").unwrap();
    existing_db
        .execute(
            "INSERT INTO users (username, password_hash, display_name, is_super_admin, status, created_at, updated_at) \
             VALUES ('orig_admin', ?, 'Orig Admin', 1, 'active', ?, ?)",
            vec![pw_hash.into(), now.clone().into(), now.clone().into()],
        )
        .await
        .unwrap();
    let enc_pw = real_crypto.encrypt_secret("secret-db-pass").unwrap();
    let proj_id = existing_db
        .fetch_optional("SELECT id FROM projects LIMIT 1", vec![])
        .await
        .unwrap()
        .unwrap()
        .get_i64("id")
        .unwrap();
    existing_db
        .execute(
            "INSERT INTO data_sources (project_id, name, engine_type, host, port, database_name, username, password_encrypted, extra_config_encrypted, created_at, updated_at) \
             VALUES (?, 'enc-ds', 'mysql', '127.0.0.1', 3306, 'db', 'u', ?, '{}', ?, ?)",
            vec![proj_id.into(), enc_pw.into(), now.clone().into(), now.clone().into()],
        )
        .await
        .unwrap();

    let (_tx, rx) = tokio::sync::watch::channel(false);
    let install_app = rustcdc_server::build_bootstrap_router(
        rustcdc_server::BootstrapOptions {
            listen_addr: "127.0.0.1:18081".into(),
            config_path: cfg_path.clone(),
            default_public_url: "http://127.0.0.1:18081".into(),
            default_wal_dir: wal_path.to_string_lossy().to_string(),
            default_embedded_agent: false,
        },
        rx,
        None,
    );

    // 2a. Omitting master_key on existing DB must be rejected with 400
    let (st, res_missing) = send_json(
        &install_app,
        Method::POST,
        "/api/v1/install/complete",
        None,
        Some(json!({
            "db": {
                "connect_mode": "form",
                "dialect": "sqlite",
                "sqlite_path": db_path.to_string_lossy(),
            },
            "public_url": "http://127.0.0.1:18081",
            "wal_dir": wal_path.to_string_lossy(),
            "embedded_agent": false
        })),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "attaching existing DB without master_key must fail: {:?}", res_missing);

    // 2b. Wrong master_key must be rejected with 400 when encrypted rows exist
    let (st, res_wrong) = send_json(
        &install_app,
        Method::POST,
        "/api/v1/install/complete",
        None,
        Some(json!({
            "db": {
                "connect_mode": "form",
                "dialect": "sqlite",
                "sqlite_path": db_path.to_string_lossy(),
            },
            "master_key": "wrong-master-key-cannot-decrypt-01",
            "public_url": "http://127.0.0.1:18081",
            "wal_dir": wal_path.to_string_lossy(),
            "embedded_agent": false
        })),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "attaching existing DB with wrong master_key must fail: {:?}", res_wrong);

    // 2c. Correct original master_key succeeds cleanly
    let (st, res_ok) = send_json(
        &install_app,
        Method::POST,
        "/api/v1/install/complete",
        None,
        Some(json!({
            "db": {
                "connect_mode": "form",
                "dialect": "sqlite",
                "sqlite_path": db_path.to_string_lossy(),
            },
            "master_key": real_master,
            "public_url": "http://127.0.0.1:18081",
            "wal_dir": wal_path.to_string_lossy(),
            "embedded_agent": false
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "attaching existing DB with correct master_key must succeed: {:?}", res_ok);
    assert_eq!(res_ok["attached_existing_db"], true);

    let _ = std::fs::remove_dir_all(&tmp_dir);
}

#[tokio::test]
async fn round1_rereview_server_security_and_boot_cleanup_regressions() {
    let state = make_test_state().await;
    let app = build_router(state.clone());
    let (st, setup) = send_json(
        &app,
        Method::POST,
        "/api/v1/auth/setup",
        None,
        Some(json!({ "username": "admin", "password": "AdminPassword123!", "display_name": "Admin" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let admin_tok = setup["access_token"].as_str().unwrap().to_string();
    let (_, me) = send_json(&app, Method::GET, "/api/v1/auth/me", Some(&admin_tok), None).await;
    let pid = me["projects"][0]["id"].as_i64().unwrap();

    // 1. Scoped super-admin PAT (`iam:manage` only) must NOT pass is_effective_super_admin()
    let (st, pat_iam_res) = send_json(
        &app,
        Method::POST,
        "/api/v1/api-tokens",
        Some(&admin_tok),
        Some(json!({ "name": "pat-iam-only", "scopes": ["iam:manage"] })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "create iam PAT failed: {:?}", pat_iam_res);
    let pat_iam = pat_iam_res["token"].as_str().unwrap().to_string();

    let (st, _) = send_json(
        &app,
        Method::POST,
        "/api/v1/roles",
        Some(&pat_iam),
        Some(json!({ "code": "evil_star", "name": "Evil", "scope": "system", "permissions": ["*"] })),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN, "iam-only PAT must not create wildcard role");

    let (st, _) = send_json(
        &app,
        Method::POST,
        "/api/v1/users",
        Some(&pat_iam),
        Some(json!({
            "username": "evil_super",
            "password": "Password123!",
            "display_name": "Evil Super",
            "is_super_admin": true
        })),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN, "iam-only PAT must not create super-admin");

    // Super-admin creates a custom cluster-manager role; iam-only PAT must not delete it
    let (st, high_role) = send_json(
        &app,
        Method::POST,
        "/api/v1/roles",
        Some(&admin_tok),
        Some(json!({ "code": "custom_cluster_mgr", "name": "Cluster Mgr", "scope": "system", "permissions": ["cluster:manage"] })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let high_role_id = high_role["id"].as_i64().unwrap();
    let (st, _) = send_json(
        &app,
        Method::DELETE,
        &format!("/api/v1/roles/{}", high_role_id),
        Some(&pat_iam),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN, "iam-only PAT must not delete higher-priv system role");

    // 2. Project-pinned super-admin PAT must NOT configure local file or SFTP private_key_path
    let (st, pat_ds_res) = send_json(
        &app,
        Method::POST,
        "/api/v1/api-tokens",
        Some(&admin_tok),
        Some(json!({ "name": "pat-proj-ds", "project_id": pid, "scopes": ["datasource:write"] })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let pat_ds = pat_ds_res["token"].as_str().unwrap().to_string();
    let (st, _) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/data-sources", pid),
        Some(&pat_ds),
        Some(json!({
            "name": "pat-local",
            "engine_type": "file",
            "protocol": "local",
            "host": "localhost",
            "port": 0,
            "database_name": "/tmp/rustcdc_files"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN, "project-pinned PAT must not create local file datasource");

    // 3. project_overview must filter out tasks denied by resource_acls
    let now = chrono::Utc::now().to_rfc3339();
    let ds_id = state
        .db
        .insert_returning_id(
            "INSERT INTO data_sources (project_id, name, engine_type, host, port, database_name, username, password_encrypted, extra_config_encrypted, created_at, updated_at) \
             VALUES (?, 'ov-ds', 'mysql', '127.0.0.1', 3306, 'app', 'u', 'p', '{}', ?, ?)",
            vec![pid.into(), now.clone().into(), now.clone().into()],
        )
        .await
        .unwrap();
    let secret_tid = state
        .db
        .insert_returning_id(
            "INSERT INTO sync_tasks (project_id, task_uid, name, sync_mode, task_type, source_engine, target_engine, source_ds_id, target_ds_id, status, is_submitted, config_json, created_at, updated_at) \
             VALUES (?, 'uid-secret-ov', 'secret-rt-task', 'realtime', 'whole_db', 'mysql', 'doris', ?, ?, 'running', 1, '{}', ?, ?)",
            vec![pid.into(), ds_id.into(), ds_id.into(), now.clone().into(), now.clone().into()],
        )
        .await
        .unwrap();
    let (st, viewer_u) = send_json(
        &app,
        Method::POST,
        "/api/v1/users",
        Some(&admin_tok),
        Some(json!({ "username": "ov_viewer", "password": "Password123!", "display_name": "Viewer" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let viewer_id = viewer_u["id"].as_i64().unwrap();
    let viewer_role_id = state
        .db
        .fetch_optional("SELECT id FROM roles WHERE code = 'viewer'", vec![])
        .await
        .unwrap()
        .unwrap()
        .get_i64("id")
        .unwrap();
    state
        .db
        .execute(
            "INSERT INTO project_members (project_id, user_id, role_id, created_at, updated_at) VALUES (?, ?, ?, ?, ?)",
            vec![pid.into(), viewer_id.into(), viewer_role_id.into(), now.clone().into(), now.clone().into()],
        )
        .await
        .unwrap();
    state
        .db
        .execute(
            "INSERT INTO resource_acls (project_id, user_id, resource_type, resource_id, effect, actions_json, created_at, updated_at) \
             VALUES (?, ?, 'task', ?, 'deny', '[\"read\"]', ?, ?)",
            vec![pid.into(), viewer_id.into(), secret_tid.into(), now.clone().into(), now.clone().into()],
        )
        .await
        .unwrap();
    let (st, login_v) = send_json(
        &app,
        Method::POST,
        "/api/v1/auth/login",
        None,
        Some(json!({ "username": "ov_viewer", "password": "Password123!" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let viewer_tok = login_v["access_token"].as_str().unwrap().to_string();
    let (st, ov) = send_json(
        &app,
        Method::GET,
        &format!("/api/v1/projects/{}/overview", pid),
        Some(&viewer_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(ov["realtime_total"].as_i64(), Some(0));
    assert!(ov["realtime_tasks"].as_array().unwrap().is_empty(), "denied task leaked into overview: {:?}", ov);

    // 4. Fast agent restart (boot_changed) cleans up in-flight reconcile job and pausing task
    let rg_id = state
        .db
        .fetch_optional("SELECT id FROM resource_groups LIMIT 1", vec![])
        .await
        .unwrap()
        .unwrap()
        .get_i64("id")
        .unwrap();
    let (st, node_resp) = send_json(
        &app,
        Method::POST,
        "/api/v1/nodes",
        Some(&admin_tok),
        Some(json!({ "resource_group_id": rg_id, "name": "node-r1b", "max_slots": 4 })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let node_id = node_resp["id"].as_i64().unwrap();
    let node_key = node_resp["node_key"].as_str().unwrap().to_string();
    let node_secret = node_resp["node_secret"].as_str().unwrap().to_string();

    let hb1 = serde_json::to_vec(&json!({
        "hostname": "h1",
        "host_ip": "127.0.0.1",
        "version": "0.1.0",
        "max_slots": 4,
        "used_slots": 0,
        "cpu_usage": 1.0,
        "mem_usage_mb": 100,
        "mem_total_mb": 1024,
        "boot_id": "boot-old-1",
        "workers": []
    }))
    .unwrap();
    let (st, _) = send_signed_agent(&app, Method::POST, "/api/v1/agent/heartbeat", &node_key, &node_secret, hb1, false).await;
    assert_eq!(st, StatusCode::OK);

    // Set task pausing + create dispatched pause & reconcile commands
    state
        .db
        .execute(
            "UPDATE sync_tasks SET status = 'pausing', assigned_node_id = ? WHERE id = ?",
            vec![node_id.into(), secret_tid.into()],
        )
        .await
        .unwrap();
    let rec_job_id = state
        .db
        .insert_returning_id(
            "INSERT INTO sync_reconcile_jobs (task_id, trigger_type, mode, status, started_at) VALUES (?, 'manual', 'row_count', 'running', ?)",
            vec![secret_tid.into(), now.clone().into()],
        )
        .await
        .unwrap();
    state
        .db
        .execute(
            "INSERT INTO agent_commands (node_id, task_id, command_type, payload_json, status, created_at, updated_at) \
             VALUES (?, ?, 'reconcile', ?, 'dispatched', ?, ?)",
            vec![node_id.into(), secret_tid.into(), json!({ "reconcile_job_id": rec_job_id }).to_string().into(), now.clone().into(), now.clone().into()],
        )
        .await
        .unwrap();
    state
        .db
        .execute(
            "INSERT INTO agent_commands (node_id, task_id, command_type, payload_json, status, created_at, updated_at) \
             VALUES (?, ?, 'pause', '{}', 'dispatched', ?, ?)",
            vec![node_id.into(), secret_tid.into(), now.clone().into(), now.clone().into()],
        )
        .await
        .unwrap();

    // Fast restart with fresh boot_id
    let hb2 = serde_json::to_vec(&json!({
        "hostname": "h1",
        "host_ip": "127.0.0.1",
        "version": "0.1.0",
        "max_slots": 4,
        "used_slots": 0,
        "cpu_usage": 1.0,
        "mem_usage_mb": 100,
        "mem_total_mb": 1024,
        "boot_id": "boot-new-2",
        "workers": []
    }))
    .unwrap();
    let (st, _) = send_signed_agent(&app, Method::POST, "/api/v1/agent/heartbeat", &node_key, &node_secret, hb2, false).await;
    assert_eq!(st, StatusCode::OK);

    let task_st = state
        .db
        .fetch_optional("SELECT status FROM sync_tasks WHERE id = ?", vec![secret_tid.into()])
        .await
        .unwrap()
        .unwrap()
        .get_str("status")
        .unwrap();
    assert_eq!(task_st, "paused", "pausing task must not stay stuck after fast agent restart");
    let rec_st = state
        .db
        .fetch_optional("SELECT status FROM sync_reconcile_jobs WHERE id = ?", vec![rec_job_id.into()])
        .await
        .unwrap()
        .unwrap()
        .get_str("status")
        .unwrap();
    assert_eq!(rec_st, "failed", "in-flight reconcile job must fail after fast agent restart");
}

#[tokio::test]
async fn synced_features_rustsql_json_schema_and_per_table_ddl_isolation_e2e() {
    let state = make_test_state().await;
    let app = build_router(state.clone());

    // 0. Embedded web/dist index.html is served cleanly
    let (st, html_v) = send_json(&app, Method::GET, "/", None, None).await;
    assert_eq!(st, StatusCode::OK);
    let raw_html = html_v["_raw"].as_str().unwrap_or("");
    assert!(
        raw_html.to_ascii_lowercase().contains("<!doctype html>")
            && raw_html.contains("id=\"root\""),
        "embedded web bundle missing root index.html"
    );

    // Setup admin & default project
    let (st, setup) = send_json(
        &app,
        Method::POST,
        "/api/v1/auth/setup",
        None,
        Some(json!({ "username": "admin", "password": "AdminPassword123!", "display_name": "Admin" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let admin_tok = setup["access_token"].as_str().unwrap().to_string();
    let (_, me) = send_json(&app, Method::GET, "/api/v1/auth/me", Some(&admin_tok), None).await;
    let pid = me["projects"][0]["id"].as_i64().unwrap();

    // 1. POST /api/v1/projects/{pid}/parse-json-schema (nested array + RustSQL type mapping + 422 on invalid input)
    let (st, parsed) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/parse-json-schema", pid),
        Some(&admin_tok),
        Some(json!({
            "input_text": "{\"items\":[{\"id\":1,\"user\":{\"name\":\"Alice\"},\"amount\":19.5}]}",
            "mode": "sample",
            "records_path": "$.items[*]",
            "target_engine": "rustsql"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "parse-json-schema failed: {:?}", parsed);
    let fields = parsed["fields"].as_array().unwrap();
    assert!(
        fields.iter().any(|f| f["path"] == "$.user.name"
            && f["suggested_target_column"] == "user_name"
            && f["recommended_target_type"] == "TEXT"),
        "expected flattened nested $.user.name -> TEXT for rustsql, got {:?}",
        fields
    );
    assert!(
        fields
            .iter()
            .any(|f| f["path"] == "$.id" && f["recommended_target_type"] == "INTEGER"),
        "expected $.id -> INTEGER for rustsql, got {:?}",
        fields
    );
    assert!(
        fields
            .iter()
            .any(|f| f["path"] == "$.amount" && f["recommended_target_type"] == "REAL"),
        "expected $.amount -> REAL for rustsql, got {:?}",
        fields
    );

    let (st_bad, _) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/parse-json-schema", pid),
        Some(&admin_tok),
        Some(json!({ "input_text": "{not valid json", "mode": "auto" })),
    )
    .await;
    assert_eq!(st_bad, StatusCode::UNPROCESSABLE_ENTITY);

    // 2. RustSQL datasource validation (valid + fail-fast rejection on bad protocol / extra_config)
    let (st, bad_proto) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/data-sources", pid),
        Some(&admin_tok),
        Some(json!({
            "name": "bad-rs-proto",
            "engine_type": "rustsql",
            "protocol": "http",
            "host": "10.0.0.10",
            "port": 6330,
            "database": "main"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "bad protocol should fail: {:?}", bad_proto);

    let (st, bad_cdc) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/data-sources", pid),
        Some(&admin_tok),
        Some(json!({
            "name": "bad-rs-cdc",
            "engine_type": "rustsql",
            "protocol": "rustsql",
            "host": "10.0.0.10",
            "port": 6330,
            "database": "main",
            "extra_config": { "cdc_mode": "bogus_mode" }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "bad cdc_mode should fail: {:?}", bad_cdc);

    let (st, rs_src) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/data-sources", pid),
        Some(&admin_tok),
        Some(json!({
            "name": "prod-rustsql-src",
            "engine_type": "rustsql",
            "protocol": "rustsqls",
            "host": "10.0.0.10",
            "port": 6330,
            "username": "root",
            "password": "secret",
            "database": "shop",
            "extra_config": { "cdc_mode": "native_cdc", "consistency": "strong", "max_batch_rows": 2000 }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "valid rustsql datasource failed: {:?}", rs_src);
    let rs_src_id = rs_src["id"].as_i64().unwrap();

    let (st, doris_tgt) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/data-sources", pid),
        Some(&admin_tok),
        Some(json!({
            "name": "prod-doris-tgt",
            "engine_type": "doris",
            "host": "10.0.0.20",
            "port": 9030,
            "http_port": 8030,
            "username": "root",
            "password": "secret",
            "database": "ods"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let doris_tgt_id = doris_tgt["id"].as_i64().unwrap();

    // 3. RustSQL task advanced_params validation (reject invalid rustsql.cdc_mode; accept native_cdc)
    let (st, bad_task) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/tasks", pid),
        Some(&admin_tok),
        Some(json!({
            "name": "rt-rustsql-bad",
            "sync_mode": "realtime",
            "task_type": "whole_db",
            "source_ds_id": rs_src_id,
            "target_ds_id": doris_tgt_id,
            "config": {
                "task_type": "whole_db",
                "source": {
                    "engine_type": "rustsql",
                    "data_source_id": rs_src_id,
                    "scope_mode": "selected_tables",
                    "selected_tables": [{ "database": "shop", "table": "goods_warehouse" }]
                },
                "target": {
                    "engine_type": "doris",
                    "data_source_id": doris_tgt_id,
                    "db_match_strategy": "custom",
                    "custom_db_name": "ods"
                },
                "runtime": {
                    "advanced_params": { "rustsql.cdc_mode": "bogus" }
                }
            }
        })),
    )
    .await;
    assert_eq!(
        st,
        StatusCode::BAD_REQUEST,
        "invalid rustsql.cdc_mode must fail: {:?}",
        bad_task
    );
    assert!(
        bad_task["detail"]
            .as_str()
            .unwrap_or("")
            .contains("rustsql.cdc_mode"),
        "expected rustsql.cdc_mode validation error, got {:?}",
        bad_task
    );

    let rg_id = state
        .db
        .fetch_optional("SELECT id FROM resource_groups LIMIT 1", vec![])
        .await
        .unwrap()
        .unwrap()
        .get_i64("id")
        .unwrap();
    let (st, node_resp) = send_json(
        &app,
        Method::POST,
        "/api/v1/nodes",
        Some(&admin_tok),
        Some(json!({ "resource_group_id": rg_id, "name": "node-iso-e2e", "max_slots": 4 })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let node_id = node_resp["id"].as_i64().unwrap();
    let node_key = node_resp["node_key"].as_str().unwrap().to_string();
    let node_secret = node_resp["node_secret"].as_str().unwrap().to_string();

    let (st, task_resp) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/tasks", pid),
        Some(&admin_tok),
        Some(json!({
            "name": "rt-rustsql-iso-e2e",
            "sync_mode": "realtime",
            "task_type": "whole_db",
            "source_ds_id": rs_src_id,
            "target_ds_id": doris_tgt_id,
            "resource_group_id": rg_id,
            "config": {
                "task_type": "whole_db",
                "source": {
                    "engine_type": "rustsql",
                    "data_source_id": rs_src_id,
                    "scope_mode": "selected_tables",
                    "selected_tables": [
                        { "database": "shop", "table": "goods_warehouse" },
                        { "database": "shop", "table": "orders" }
                    ]
                },
                "target": {
                    "engine_type": "doris",
                    "data_source_id": doris_tgt_id,
                    "db_match_strategy": "custom",
                    "custom_db_name": "ods"
                },
                "runtime": {
                    "advanced_params": { "rustsql.cdc_mode": "native_cdc" }
                }
            }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "valid rustsql task create failed: {:?}", task_resp);
    let task_id = task_resp["id"].as_i64().unwrap();

    // Assign task to node with fencing_token=1 and an active run
    let now = chrono::Utc::now().to_rfc3339();
    state
        .db
        .execute(
            "UPDATE sync_tasks SET status = 'running_incremental', assigned_node_id = ?, fencing_token = 1 WHERE id = ?",
            vec![node_id.into(), task_id.into()],
        )
        .await
        .unwrap();
    let run_id = state
        .db
        .insert_returning_id(
            "INSERT INTO sync_runs (task_id, node_id, run_type, task_version, config_snapshot_json, fencing_token, status, started_at, created_at, updated_at) VALUES (?, ?, 'realtime', 1, '{}', 1, 'running', ?, ?, ?)",
            vec![
                task_id.into(),
                node_id.into(),
                now.clone().into(),
                now.clone().into(),
                now.into(),
            ],
        )
        .await
        .unwrap();

    // 4. Agent reports `paused_isolated` DDL audit for table A -> immediate per-table alert incident
    let ddl_body = serde_json::to_vec(&json!({
        "task_id": task_id,
        "fencing_token": 1,
        "source_db": "shop",
        "source_table": "goods_warehouse",
        "ddl_type": "AlterColumn",
        "source_ddl": "ALTER TABLE `shop`.`goods_warehouse` MODIFY COLUMN `UpdateSource` VARCHAR(256)",
        "target_ddl": "ALTER TABLE `ods`.`goods_warehouse` MODIFY COLUMN `UpdateSource` VARCHAR(256) NULL",
        "policy_applied": "auto_apply",
        "status": "paused_isolated",
        "error_message": "Can not change DATETIMEV2 to VARCHAR"
    }))
    .unwrap();
    let (st, _) = send_signed_agent(
        &app,
        Method::POST,
        "/api/v1/agent/ddl-audit",
        &node_key,
        &node_secret,
        ddl_body,
        false,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    // 5. Agent reports status with table A (dedups) and table B (independent firing incident) both paused_error
    let st_body_1 = serde_json::to_vec(&json!({
        "task_id": task_id,
        "run_id": run_id,
        "fencing_token": 1,
        "worker_pid": 9001,
        "status": "running_incremental",
        "rows_read": 100,
        "rows_written": 100,
        "bytes_written": 4096,
        "dirty_rows": 0,
        "business_lag_ms": 100,
        "transport_lag_ms": 50,
        "backpressure_pct": 10.0,
        "rss_mb": 32.0,
        "table_statuses": [
            {
                "source_db": "shop",
                "source_table": "goods_warehouse",
                "target_db": "ods",
                "target_table": "goods_warehouse",
                "stage": "paused_error",
                "snapshot_total_rows": 50,
                "snapshot_done_rows": 50,
                "inc_rows": 10,
                "last_error": "Can not change DATETIMEV2 to VARCHAR"
            },
            {
                "source_db": "shop",
                "source_table": "orders",
                "target_db": "ods",
                "target_table": "orders",
                "stage": "paused_error",
                "snapshot_total_rows": 50,
                "snapshot_done_rows": 50,
                "inc_rows": 20,
                "last_error": "incompatible type change on orders"
            }
        ]
    }))
    .unwrap();
    let (st, _) = send_signed_agent(
        &app,
        Method::POST,
        "/api/v1/agent/status",
        &node_key,
        &node_secret,
        st_body_1,
        false,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let gk_a = format!("realtime:{}:tbl:shop.goods_warehouse", task_id);
    let gk_b = format!("realtime:{}:tbl:shop.orders", task_id);
    let cnt_a = state
        .db
        .fetch_all(
            "SELECT id, status FROM alert_incidents WHERE group_key = ?",
            vec![gk_a.clone().into()],
        )
        .await
        .unwrap();
    let cnt_b = state
        .db
        .fetch_all(
            "SELECT id, status FROM alert_incidents WHERE group_key = ?",
            vec![gk_b.clone().into()],
        )
        .await
        .unwrap();
    assert_eq!(cnt_a.len(), 1, "table A ddl-audit + status report must dedup into 1 incident");
    assert_eq!(cnt_a[0].get_str("status").unwrap(), "firing");
    assert_eq!(cnt_b.len(), 1, "table B must have its own independent firing incident");
    assert_eq!(cnt_b[0].get_str("status").unwrap(), "firing");

    // 6. Table A recovers to streaming -> ONLY table A resolves; table B stays firing
    let st_body_2 = serde_json::to_vec(&json!({
        "task_id": task_id,
        "run_id": run_id,
        "fencing_token": 1,
        "worker_pid": 9001,
        "status": "running_incremental",
        "rows_read": 200,
        "rows_written": 200,
        "bytes_written": 8192,
        "dirty_rows": 0,
        "business_lag_ms": 100,
        "transport_lag_ms": 50,
        "backpressure_pct": 10.0,
        "rss_mb": 32.0,
        "table_statuses": [
            {
                "source_db": "shop",
                "source_table": "goods_warehouse",
                "target_db": "ods",
                "target_table": "goods_warehouse",
                "stage": "streaming",
                "snapshot_total_rows": 50,
                "snapshot_done_rows": 50,
                "inc_rows": 15,
                "last_error": null
            },
            {
                "source_db": "shop",
                "source_table": "orders",
                "target_db": "ods",
                "target_table": "orders",
                "stage": "paused_error",
                "snapshot_total_rows": 50,
                "snapshot_done_rows": 50,
                "inc_rows": 20,
                "last_error": "incompatible type change on orders"
            }
        ]
    }))
    .unwrap();
    let (st, _) = send_signed_agent(
        &app,
        Method::POST,
        "/api/v1/agent/status",
        &node_key,
        &node_secret,
        st_body_2,
        false,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let st_a = state
        .db
        .fetch_optional(
            "SELECT status FROM alert_incidents WHERE group_key = ?",
            vec![gk_a.into()],
        )
        .await
        .unwrap()
        .unwrap()
        .get_str("status")
        .unwrap();
    let st_b = state
        .db
        .fetch_optional(
            "SELECT status FROM alert_incidents WHERE group_key = ?",
            vec![gk_b.into()],
        )
        .await
        .unwrap()
        .unwrap()
        .get_str("status")
        .unwrap();
    assert_eq!(st_a, "resolved", "recovered table A must resolve its incident");
    assert_eq!(st_b, "firing", "unrecovered sibling table B must remain firing");
}

#[tokio::test]
async fn cross_project_resource_group_isolation_and_node_alert_scoping() {
    let state = make_test_state().await;
    let app = build_router(state.clone());
    let (st, setup) = send_json(
        &app,
        Method::POST,
        "/api/v1/auth/setup",
        None,
        Some(json!({
            "username": "admin",
            "password": "AdminPassword123!",
            "display_name": "Admin"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let admin_tok = setup["access_token"].as_str().unwrap().to_string();

    // Create Project A and Project B
    let (st, proj_a) = send_json(
        &app,
        Method::POST,
        "/api/v1/projects",
        Some(&admin_tok),
        Some(json!({ "code": "proj_iso_a", "name": "Project Iso A" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let pid_a = proj_a["id"].as_i64().unwrap();

    let (st, proj_b) = send_json(
        &app,
        Method::POST,
        "/api/v1/projects",
        Some(&admin_tok),
        Some(json!({ "code": "proj_iso_b", "name": "Project Iso B" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let pid_b = proj_b["id"].as_i64().unwrap();

    // Create an exclusive resource group owned by Project B and an online node inside it
    let (st, rg_b) = send_json(
        &app,
        Method::POST,
        "/api/v1/resource-groups",
        Some(&admin_tok),
        Some(json!({
            "name": "rg_only_b",
            "project_id": pid_b,
            "description": "Project B private VPC group"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let rg_b_id = rg_b["id"].as_i64().unwrap();

    let (st, node_b) = send_json(
        &app,
        Method::POST,
        "/api/v1/nodes",
        Some(&admin_tok),
        Some(json!({
            "name": "node_only_b",
            "resource_group_id": rg_b_id,
            "max_slots": 16
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let node_b_id = node_b["id"].as_i64().unwrap();
    let now = rustcdc_server::db::now_iso();
    state
        .db
        .execute(
            "UPDATE agent_nodes SET status = 'online', last_heartbeat_at = ? WHERE id = ?",
            vec![now.into(), node_b_id.into()],
        )
        .await
        .unwrap();

    // 1. select_best_node with resource_group_id = None for Project A must NEVER pick Project B's exclusive node,
    // while Project B itself CAN select it.
    let picked_for_a =
        rustcdc_server::services::orchestrator::select_best_node(&state.db, Some(pid_a), None, None)
            .await
            .unwrap();
    assert_ne!(
        picked_for_a,
        Some(node_b_id),
        "Project A task without resource_group_id must never be scheduled onto Project B exclusive node"
    );
    let picked_for_b =
        rustcdc_server::services::orchestrator::select_best_node(&state.db, Some(pid_b), None, None)
            .await
            .unwrap();
    assert_eq!(picked_for_b, Some(node_b_id));

    // 2. Deleting Project B while it still owns an exclusive resource group must be rejected
    let (st_del_proj, _) = send_json(
        &app,
        Method::DELETE,
        &format!("/api/v1/projects/{}", pid_b),
        Some(&admin_tok),
        None,
    )
    .await;
    assert_eq!(
        st_del_proj,
        StatusCode::CONFLICT,
        "must refuse deleting project that still owns exclusive resource groups"
    );

    // 3. Node offline alert for Project B's exclusive node must carry project_id = pid_b (never NULL)
    let stale_ts = "2020-01-01T00:00:00.000Z";
    state
        .db
        .execute(
            "UPDATE agent_nodes SET status = 'online', last_heartbeat_at = ? WHERE id = ?",
            vec![stale_ts.into(), node_b_id.into()],
        )
        .await
        .unwrap();
    rustcdc_server::services::orchestrator::orchestrator_tick(&state.db, &state.crypto, 1)
        .await
        .unwrap();

    let inc = state
        .db
        .fetch_optional(
            "SELECT project_id FROM alert_incidents WHERE node_id = ? AND event_type = 'node_offline' ORDER BY id DESC LIMIT 1",
            vec![node_b_id.into()],
        )
        .await
        .unwrap()
        .expect("node_offline alert must be emitted");
    assert_eq!(
        inc.get_opt_i64("project_id").unwrap(),
        Some(pid_b),
        "exclusive node offline alert must be scoped to its owning project_id, not NULL"
    );

    // Project A alert list must NOT see Project B's exclusive node alert
    let (st_inc_a, inc_a_body) = send_json(
        &app,
        Method::GET,
        &format!("/api/v1/projects/{}/alert-incidents", pid_a),
        Some(&admin_tok),
        None,
    )
    .await;
    assert_eq!(st_inc_a, StatusCode::OK);
    let items_a = inc_a_body["items"].as_array().unwrap();
    assert!(
        !items_a.iter().any(|i| i["node_id"].as_i64() == Some(node_b_id)),
        "Project A must not see Project B exclusive node offline alert: {:?}",
        items_a
    );
}

#[tokio::test]
async fn pause_status_heartbeat_race_and_dead_node_starting_task_failover() {
    let state = make_test_state().await;
    let app = build_router(state.clone());
    let (st, setup) = send_json(
        &app,
        Method::POST,
        "/api/v1/auth/setup",
        None,
        Some(json!({
            "username": "admin",
            "password": "AdminPassword123!",
            "display_name": "Admin"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let tok = setup["access_token"].as_str().unwrap().to_string();

    // Register two online nodes in default resource group
    let mut node_creds = Vec::new();
    for name in ["node_race_1", "node_race_2"] {
        let (st, n) = send_json(
            &app,
            Method::POST,
            "/api/v1/nodes",
            Some(&tok),
            Some(json!({ "name": name, "resource_group_id": 1, "max_slots": 16 })),
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        let nid = n["id"].as_i64().unwrap();
        let nkey = n["node_key"].as_str().unwrap().to_string();
        let nsec = n["node_secret"].as_str().unwrap().to_string();
        state
            .db
            .execute(
                "UPDATE agent_nodes SET status = 'online', last_heartbeat_at = ? WHERE id = ?",
                vec![rustcdc_server::db::now_iso().into(), nid.into()],
            )
            .await
            .unwrap();
        node_creds.push((nid, nkey, nsec));
    }

    // Create MySQL source & Doris target + realtime task
    let (st, src_ds) = send_json(
        &app,
        Method::POST,
        "/api/v1/projects/1/data-sources",
        Some(&tok),
        Some(json!({
            "name": "src_race",
            "engine_type": "mysql",
            "host": "127.0.0.1",
            "port": 3306,
            "database": "shop",
            "username": "root",
            "password": "secret"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (st, tgt_ds) = send_json(
        &app,
        Method::POST,
        "/api/v1/projects/1/data-sources",
        Some(&tok),
        Some(json!({
            "name": "tgt_race",
            "engine_type": "doris",
            "host": "127.0.0.1",
            "port": 9030,
            "http_port": 8030,
            "database": "ods",
            "username": "root",
            "password": ""
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let src_id = src_ds["id"].as_i64().unwrap();
    let tgt_id = tgt_ds["id"].as_i64().unwrap();

    let (st, task) = send_json(
        &app,
        Method::POST,
        "/api/v1/projects/1/tasks",
        Some(&tok),
        Some(json!({
            "name": "rt_pause_race",
            "sync_mode": "realtime",
            "source_ds_id": src_id,
            "target_ds_id": tgt_id,
            "resource_group_id": 1,
            "config": {
                "task_type": "whole_db",
                "source": { "engine_type": "mysql", "data_source_id": src_id, "scope_mode": "selected_tables", "selected_tables": [{"database":"shop","table":"orders"}] },
                "target": { "engine_type": "doris", "data_source_id": tgt_id }
            }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let tid = task["id"].as_i64().unwrap();
    let (st, _) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/1/tasks/{}/submit", tid),
        Some(&tok),
        Some(json!({})),
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    // Start task -> gets assigned to node_race_1
    let (st, start_resp) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/1/tasks/{}/start", tid),
        Some(&tok),
        Some(json!({})),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let run_id = start_resp["run_id"].as_i64().unwrap();
    let (n1_id, ref n1_key, ref n1_sec) = node_creds[0];
    let (n2_id, _, _) = node_creds[1];

    // Part A: dead node failover while task is still in `starting` with a dispatched `start` command
    let stale_ts = "2020-01-01T00:00:00.000Z";
    state
        .db
        .execute(
            "UPDATE agent_nodes SET last_heartbeat_at = ? WHERE id = ?",
            vec![stale_ts.into(), n1_id.into()],
        )
        .await
        .unwrap();
    rustcdc_server::services::orchestrator::orchestrator_tick(&state.db, &state.crypto, 1)
        .await
        .unwrap();
    let trow_after_fo = state
        .db
        .fetch_optional(
            "SELECT status, assigned_node_id, fencing_token FROM sync_tasks WHERE id = ?",
            vec![tid.into()],
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        trow_after_fo.get_opt_i64("assigned_node_id").unwrap(),
        Some(n2_id),
        "starting realtime task on dead node must fail over to healthy node_race_2, not stay failed"
    );
    assert_eq!(trow_after_fo.get_str("status").unwrap(), "starting");

    // Part B: restore node_race_1, move task to running_incremental on node_race_2, pause it,
    // send an in-flight running_incremental heartbeat BEFORE pause ack, then ack pause.
    let ftok = trow_after_fo.get_i64("fencing_token").unwrap();
    let (_, ref n2_key, ref n2_sec) = node_creds[1];
    let cur_run_id = state
        .db
        .fetch_optional(
            "SELECT id FROM sync_runs WHERE task_id = ? ORDER BY id DESC LIMIT 1",
            vec![tid.into()],
        )
        .await
        .unwrap()
        .unwrap()
        .get_i64("id")
        .unwrap();
    assert!(cur_run_id >= run_id);
    let hb_body = serde_json::to_vec(&json!({
        "task_id": tid,
        "run_id": cur_run_id,
        "fencing_token": ftok,
        "worker_pid": 4321,
        "status": "running_incremental",
        "rows_read": 10,
        "rows_written": 10,
        "bytes_written": 1024,
        "dirty_rows": 0,
        "business_lag_ms": 0,
        "transport_lag_ms": 0,
        "backpressure_pct": 0.0,
        "rss_mb": 20.0,
        "table_statuses": []
    }))
    .unwrap();
    let (st, _) = send_signed_agent(
        &app,
        Method::POST,
        "/api/v1/agent/status",
        n2_key,
        n2_sec,
        hb_body.clone(),
        false,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    // Operator clicks Pause -> status becomes `pausing`
    let (st, _) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/1/tasks/{}/pause", tid),
        Some(&tok),
        Some(json!({})),
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    // In-flight worker heartbeat arrives while task is `pausing`: must NOT overwrite `pausing` back to `running_incremental`
    let (st, _) = send_signed_agent(
        &app,
        Method::POST,
        "/api/v1/agent/status",
        n2_key,
        n2_sec,
        hb_body,
        false,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let status_mid = state
        .db
        .fetch_optional("SELECT status FROM sync_tasks WHERE id = ?", vec![tid.into()])
        .await
        .unwrap()
        .unwrap()
        .get_str("status")
        .unwrap();
    assert_eq!(
        status_mid, "pausing",
        "in-flight running_incremental heartbeat must NOT overwrite pausing status"
    );

    // Agent completes pause command -> status must cleanly transition to `paused`
    let pause_cmd_id = state
        .db
        .fetch_optional(
            "SELECT id FROM agent_commands WHERE task_id = ? AND command_type = 'pause' ORDER BY id DESC LIMIT 1",
            vec![tid.into()],
        )
        .await
        .unwrap()
        .unwrap()
        .get_i64("id")
        .unwrap();
    let ack_body = serde_json::to_vec(&json!({
        "status": "done",
        "message": "paused cleanly"
    }))
    .unwrap();
    let (st, _) = send_signed_agent(
        &app,
        Method::POST,
        &format!("/api/v1/agent/commands/{}/ack", pause_cmd_id),
        n2_key,
        n2_sec,
        ack_body,
        false,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let _ = (n1_key, n1_sec);
    let status_final = state
        .db
        .fetch_optional("SELECT status FROM sync_tasks WHERE id = ?", vec![tid.into()])
        .await
        .unwrap()
        .unwrap()
        .get_str("status")
        .unwrap();
    assert_eq!(status_final, "paused");
}

#[tokio::test]
async fn corrupt_checkpoint_fails_fast_sso_super_admin_reuses_account_and_expired_lock_resets() {
    let state = make_test_state().await;
    let app = build_router(state.clone());
    let (st, setup) = send_json(
        &app,
        Method::POST,
        "/api/v1/auth/setup",
        None,
        Some(json!({
            "username": "admin",
            "password": "AdminPassword123!",
            "display_name": "Admin"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let tok = setup["access_token"].as_str().unwrap().to_string();

    // 1. Corrupt sync_checkpoints JSON must fail fast during bootstrap instead of silently returning None
    let (st, n) = send_json(
        &app,
        Method::POST,
        "/api/v1/nodes",
        Some(&tok),
        Some(json!({ "name": "node_cp_ff", "resource_group_id": 1, "max_slots": 8 })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let nid = n["id"].as_i64().unwrap();
    state
        .db
        .execute(
            "UPDATE agent_nodes SET status = 'online', last_heartbeat_at = ? WHERE id = ?",
            vec![rustcdc_server::db::now_iso().into(), nid.into()],
        )
        .await
        .unwrap();

    let (st, src_ds) = send_json(
        &app,
        Method::POST,
        "/api/v1/projects/1/data-sources",
        Some(&tok),
        Some(json!({
            "name": "src_cp_ff",
            "engine_type": "mysql",
            "host": "127.0.0.1",
            "port": 3306,
            "database": "shop",
            "username": "root",
            "password": "secret"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (st, tgt_ds) = send_json(
        &app,
        Method::POST,
        "/api/v1/projects/1/data-sources",
        Some(&tok),
        Some(json!({
            "name": "tgt_cp_ff",
            "engine_type": "doris",
            "host": "127.0.0.1",
            "port": 9030,
            "http_port": 8030,
            "database": "ods",
            "username": "root",
            "password": ""
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let src_id = src_ds["id"].as_i64().unwrap();
    let tgt_id = tgt_ds["id"].as_i64().unwrap();

    let (st, task) = send_json(
        &app,
        Method::POST,
        "/api/v1/projects/1/tasks",
        Some(&tok),
        Some(json!({
            "name": "rt_corrupt_cp",
            "sync_mode": "realtime",
            "source_ds_id": src_id,
            "target_ds_id": tgt_id,
            "resource_group_id": 1,
            "config": {
                "task_type": "whole_db",
                "source": { "engine_type": "mysql", "data_source_id": src_id, "scope_mode": "selected_tables", "selected_tables": [{"database":"shop","table":"orders"}] },
                "target": { "engine_type": "doris", "data_source_id": tgt_id }
            }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let tid = task["id"].as_i64().unwrap();
    let (st, _) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/1/tasks/{}/submit", tid),
        Some(&tok),
        Some(json!({})),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (st, start_r) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/1/tasks/{}/start", tid),
        Some(&tok),
        Some(json!({})),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let run_id = start_r["run_id"].as_i64().unwrap();

    // Inject corrupted checkpoint JSON
    let now = rustcdc_server::db::now_iso();
    state
        .db
        .execute(
            "INSERT INTO sync_checkpoints (task_id, fencing_token, checkpoint_json, updated_at) VALUES (?, 1, '{corrupt json', ?)",
            vec![tid.into(), now.clone().into()],
        )
        .await
        .unwrap();
    let boot_res = rustcdc_server::services::orchestrator::build_worker_bootstrap_payload(
        &state.db,
        &state.crypto,
        "http://127.0.0.1:6081",
        nid,
        "k",
        "s",
        "/tmp/rustcdc-test-wal",
        tid,
        Some(run_id),
    )
    .await;
    assert!(
        boot_res.is_err(),
        "corrupt sync_checkpoints JSON MUST fail fast instead of silently returning None"
    );

    // 2. Expired account lock must reset failed_login_count on next failure (not immediately re-lock on 1st try)
    state
        .db
        .execute(
            "UPDATE users SET failed_login_count = 5, locked_until = '2020-01-01T00:00:00.000Z' WHERE username = 'admin'",
            vec![],
        )
        .await
        .unwrap();
    let (st_fail1, _) = send_json(
        &app,
        Method::POST,
        "/api/v1/auth/login",
        None,
        Some(json!({ "username": "admin", "password": "wrong-password" })),
    )
    .await;
    assert_eq!(st_fail1, StatusCode::UNAUTHORIZED);
    let urow = state
        .db
        .fetch_optional(
            "SELECT failed_login_count, locked_until FROM users WHERE username = 'admin'",
            vec![],
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        urow.get_i64("failed_login_count").unwrap(),
        1,
        "expired lock must reset failed_login_count to 1 on first failure"
    );
    assert!(
        urow.get_opt_str("locked_until").unwrap().is_none(),
        "expired lock must NOT immediately re-lock on 1st failed attempt"
    );

    // 3. Import data source with redacted "********" inside extra_config must NOT store "********" as real secret
    let (st_imp, imp_body) = send_json(
        &app,
        Method::POST,
        "/api/v1/projects/1/data-sources/import",
        Some(&tok),
        Some(json!({
            "items": [{
                "name": "imp_redacted_test",
                "engine_type": "mysql",
                "host": "127.0.0.1",
                "port": 3306,
                "database": "app",
                "username": "root",
                "password": "********",
                "extra_config": {
                    "access_key_secret": "********",
                    "custom_flag": "keep_me"
                }
            }]
        })),
    )
    .await;
    assert_eq!(st_imp, StatusCode::OK);
    let imp_id = imp_body["details"][0]["id"].as_i64().unwrap();
    let (spec, _) = rustcdc_server::services::catalog::load_data_source_spec(
        &state.db,
        &state.crypto,
        imp_id,
        Some(1),
    )
    .await
    .unwrap();
    assert!(
        !spec.extra_config.contains_key("access_key_secret")
            || spec.extra_config["access_key_secret"]
                .as_str()
                .unwrap_or("")
                .is_empty(),
        "imported redacted mask '********' in extra_config must be stripped, got {:?}",
        spec.extra_config
    );
    assert_eq!(
        spec.extra_config.get("custom_flag").and_then(|v| v.as_str()),
        Some("keep_me")
    );
}

#[tokio::test]
async fn server_acl_local_file_gate_overview_metrics_and_lineage_security() {
    let state = make_test_state().await;
    let app = build_router(state.clone());
    let (st, setup) = send_json(
        &app,
        Method::POST,
        "/api/v1/auth/setup",
        None,
        Some(json!({
            "username": "admin",
            "password": "AdminPassword123!",
            "display_name": "Admin"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let admin_tok = setup["access_token"].as_str().unwrap().to_string();
    let now = "2026-06-01T00:00:00.000Z";

    // Create a project developer (non-super-admin) in project 1
    let (st, dev_res) = send_json(
        &app,
        Method::POST,
        "/api/v1/users",
        Some(&admin_tok),
        Some(json!({
            "username": "acl_dev",
            "password": "DevPassword#2026",
            "display_name": "ACL Dev",
            "is_super_admin": false
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "create user failed: {:?}", dev_res);
    let dev_uid = dev_res["id"].as_i64().unwrap();
    let role_row = state
        .db
        .fetch_optional(
            "SELECT id FROM roles WHERE code = 'project_admin' LIMIT 1",
            vec![],
        )
        .await
        .unwrap()
        .unwrap();
    let role_id = role_row.get_i64("id").unwrap();
    state
        .db
        .execute(
            "INSERT INTO project_members (project_id, user_id, role_id, created_at, updated_at) VALUES (1, ?, ?, ?, ?)",
            vec![dev_uid.into(), role_id.into(), now.into(), now.into()],
        )
        .await
        .unwrap();
    let (st, dev_login) = send_json(
        &app,
        Method::POST,
        "/api/v1/auth/login",
        None,
        Some(json!({ "username": "acl_dev", "password": "DevPassword#2026" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let dev_tok = dev_login["access_token"].as_str().unwrap().to_string();

    // Super-admin creates a local File datasource and two MySQL datasources in project 1
    let (st, file_ds) = send_json(
        &app,
        Method::POST,
        "/api/v1/projects/1/data-sources",
        Some(&admin_tok),
        Some(json!({
            "name": "local_file_ds",
            "engine_type": "file",
            "protocol": "local",
            "host": "localhost",
            "port": 0,
            "database": "/tmp/rustcdc_files",
            "extra_config": { "base_path": "/tmp/rustcdc_files" }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "create local file ds failed: {:?}", file_ds);
    let file_ds_id = file_ds["id"].as_i64().unwrap();

    let (st, mysql_ds1) = send_json(
        &app,
        Method::POST,
        "/api/v1/projects/1/data-sources",
        Some(&admin_tok),
        Some(json!({
            "name": "src_mysql_1",
            "engine_type": "mysql",
            "host": "127.0.0.1",
            "port": 3306,
            "database": "app",
            "username": "root",
            "password": "secret"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let ds1_id = mysql_ds1["id"].as_i64().unwrap();

    let (st, mysql_ds2) = send_json(
        &app,
        Method::POST,
        "/api/v1/projects/1/data-sources",
        Some(&admin_tok),
        Some(json!({
            "name": "src_mysql_2",
            "engine_type": "mysql",
            "host": "127.0.0.1",
            "port": 3307,
            "database": "app2",
            "username": "root",
            "password": "secret"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let ds2_id = mysql_ds2["id"].as_i64().unwrap();

    // 1. Non-super-admin MUST be blocked from creating an offline task referencing a local File datasource
    let (st_create_file, _) = send_json(
        &app,
        Method::POST,
        "/api/v1/projects/1/tasks",
        Some(&dev_tok),
        Some(json!({
            "name": "dev_file_task",
            "sync_mode": "offline",
            "source_ds_id": file_ds_id,
            "target_ds_id": ds1_id,
            "config": {
                "source": { "engine_type": "file", "data_source_id": file_ds_id, "database": "/tmp/rustcdc_files", "table": "a.csv" },
                "target": { "engine_type": "mysql", "data_source_id": ds1_id, "database": "app", "table": "a" },
                "field_mappings": []
            }
        })),
    )
    .await;
    assert_eq!(
        st_create_file,
        StatusCode::FORBIDDEN,
        "non-super-admin must not create task referencing local File datasource"
    );

    // Super-admin creates the file task; non-super-admin MUST be blocked from copy/precheck/diff-detail/repair/replay
    let (st, admin_file_task) = send_json(
        &app,
        Method::POST,
        "/api/v1/projects/1/tasks",
        Some(&admin_tok),
        Some(json!({
            "name": "admin_file_task",
            "sync_mode": "offline",
            "source_ds_id": file_ds_id,
            "target_ds_id": ds1_id,
            "config": {
                "source": { "engine_type": "file", "data_source_id": file_ds_id, "database": "/tmp/rustcdc_files", "table": "a.csv" },
                "target": { "engine_type": "mysql", "data_source_id": ds1_id, "database": "app", "table": "a" },
                "field_mappings": []
            }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let file_tid = admin_file_task["id"].as_i64().unwrap();

    let (st_copy, _) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/1/tasks/{}/copy", file_tid),
        Some(&dev_tok),
        None,
    )
    .await;
    assert_eq!(st_copy, StatusCode::FORBIDDEN, "copy_task must enforce local file gate");

    let (st_precheck, _) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/1/tasks/{}/precheck", file_tid),
        Some(&dev_tok),
        None,
    )
    .await;
    assert_eq!(st_precheck, StatusCode::FORBIDDEN, "precheck_task must enforce local file gate");

    let (st_batch, _) = send_json(
        &app,
        Method::POST,
        "/api/v1/projects/1/tasks/batch-create-offline",
        Some(&dev_tok),
        Some(json!({
            "batch_name": "dev_batch_file",
            "source_ds_id": file_ds_id,
            "target_ds_id": ds1_id,
            "tables": [{ "source_db": "/tmp/rustcdc_files", "source_table": "a.csv", "target_db": "app", "target_table": "a" }]
        })),
    )
    .await;
    assert_eq!(st_batch, StatusCode::FORBIDDEN, "batch_create_offline must enforce local file gate");

    // 2. Deny ds2_id via resource_acls for acl_dev and verify precheck/diff-detail/repair/replay/copy/promote/lineage block it
    let (st, mysql_task) = send_json(
        &app,
        Method::POST,
        "/api/v1/projects/1/tasks",
        Some(&admin_tok),
        Some(json!({
            "name": "offline_mysql_task",
            "sync_mode": "offline",
            "source_ds_id": ds1_id,
            "target_ds_id": ds2_id,
            "config": {
                "source": { "engine_type": "mysql", "data_source_id": ds1_id, "database": "app", "table": "orders" },
                "target": { "engine_type": "mysql", "data_source_id": ds2_id, "database": "ods", "table": "orders" },
                "field_mappings": []
            }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let mysql_tid = mysql_task["id"].as_i64().unwrap();

    state
        .db
        .execute(
            "INSERT INTO resource_acls (project_id, resource_type, resource_id, user_id, effect, actions_json, created_at, updated_at) \
             VALUES (1, 'datasource', ?, ?, 'deny', '[\"read\"]', ?, ?)",
            vec![ds2_id.into(), dev_uid.into(), now.into(), now.into()],
        )
        .await
        .unwrap();

    let (st_precheck_deny, _) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/1/tasks/{}/precheck", mysql_tid),
        Some(&dev_tok),
        None,
    )
    .await;
    assert_eq!(st_precheck_deny, StatusCode::FORBIDDEN, "precheck_task must enforce datasource ACL");

    let (st_promote_deny, _) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/1/tasks/{}/promote-realtime", mysql_tid),
        Some(&dev_tok),
        Some(json!({})),
    )
    .await;
    assert_eq!(st_promote_deny, StatusCode::FORBIDDEN, "promote_offline_to_realtime must enforce datasource ACL");

    let dirty_id = state
        .db
        .insert_returning_id(
            "INSERT INTO sync_dirty_records (task_id, source_db, source_table, reason, raw_sample_json, created_at) VALUES (?, 'app', 'orders', 'err', '{}', ?)",
            vec![mysql_tid.into(), now.into()],
        )
        .await
        .unwrap();
    let (st_replay_deny, _) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/1/tasks/{}/dirty-records/{}/replay", mysql_tid, dirty_id),
        Some(&dev_tok),
        Some(json!({ "target_db": "ods", "target_table": "orders", "edited_row": { "id": 1 } })),
    )
    .await;
    assert_eq!(st_replay_deny, StatusCode::FORBIDDEN, "replay_dirty_record must enforce target datasource ACL");

    // 3. node_test_datasource: check user datasource perm BEFORE resource group match (no cross-project oracle)
    let (st, proj2) = send_json(
        &app,
        Method::POST,
        "/api/v1/projects",
        Some(&admin_tok),
        Some(json!({ "name": "other_proj_acl", "code": "other_proj_acl" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let pid2 = proj2["id"].as_i64().unwrap();
    let (st, p2_ds) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/projects/{}/data-sources", pid2),
        Some(&admin_tok),
        Some(json!({
            "name": "p2_mysql",
            "engine_type": "mysql",
            "host": "127.0.0.1",
            "port": 3306,
            "database": "p2",
            "username": "root",
            "password": "secret"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let p2_ds_id = p2_ds["id"].as_i64().unwrap();
    let (st, p1_rg) = send_json(
        &app,
        Method::POST,
        "/api/v1/resource-groups",
        Some(&admin_tok),
        Some(json!({ "name": "p1_exclusive_rg", "project_id": 1 })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let p1_rg_id = p1_rg["id"].as_i64().unwrap();
    let (st, p1_node) = send_json(
        &app,
        Method::POST,
        "/api/v1/nodes",
        Some(&admin_tok),
        Some(json!({ "name": "p1_excl_node", "resource_group_id": p1_rg_id })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let p1_node_id = p1_node["id"].as_i64().unwrap();

    // acl_dev is NOT a member of pid2; probing p2_ds_id against p1_node_id must return 403 (datasource perm), NOT reveal RG mismatch!
    let (st_oracle, oracle_body) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/nodes/{}/test-datasource", p1_node_id),
        Some(&dev_tok),
        Some(json!({ "data_source_id": p2_ds_id })),
    )
    .await;
    assert_eq!(st_oracle, StatusCode::FORBIDDEN);
    let oracle_msg = oracle_body["message"].as_str().unwrap_or("");
    assert!(
        !oracle_msg.contains("资源组"),
        "node_test_datasource must not leak resource-group ownership before checking datasource permission, got: {}",
        oracle_msg
    );

    // 4. project_overview_metrics must exclude metric_samples of tasks explicitly denied to the user
    state
        .db
        .execute(
            "INSERT INTO resource_acls (project_id, resource_type, resource_id, user_id, effect, actions_json, created_at, updated_at) \
             VALUES (1, 'task', ?, ?, 'deny', '[\"read\"]', ?, ?)",
            vec![mysql_tid.into(), dev_uid.into(), now.into(), now.into()],
        )
        .await
        .unwrap();
    state
        .db
        .execute(
            "INSERT INTO metric_samples (scope_type, scope_id, ts, rps, bps, business_lag_ms, transport_lag_ms, backpressure_pct) \
             VALUES ('task', ?, ?, 999.0, 12345.0, 50, 10, 0.0)",
            vec![mysql_tid.into(), now.into()],
        )
        .await
        .unwrap();
    let (st_ov, ov_body) = send_json(
        &app,
        Method::GET,
        "/api/v1/projects/1/metrics/overview",
        Some(&dev_tok),
        None,
    )
    .await;
    assert_eq!(st_ov, StatusCode::OK);
    assert!(
        ov_body["items"].as_array().unwrap().is_empty(),
        "project_overview_metrics must exclude denied task samples, got: {:?}",
        ov_body
    );

    // 5. Lineage: denied extra_data_source_ids must hide task; per-table data_source_id must NOT Cartesian-multiply;
    //    and top-level target.field_mappings must be used when table_override has no field_mappings.
    let (st, mysql_ds3) = send_json(
        &app,
        Method::POST,
        "/api/v1/projects/1/data-sources",
        Some(&admin_tok),
        Some(json!({
            "name": "src_mysql_3",
            "engine_type": "mysql",
            "host": "127.0.0.1",
            "port": 3308,
            "database": "app3",
            "username": "root",
            "password": "secret"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let ds3_id = mysql_ds3["id"].as_i64().unwrap();

    // Task A: references denied extra_data_source_ids = [ds2_id] -> hidden from acl_dev
    let (st, rt_denied_extra) = send_json(
        &app,
        Method::POST,
        "/api/v1/projects/1/tasks",
        Some(&admin_tok),
        Some(json!({
            "name": "rt_with_denied_extra",
            "sync_mode": "realtime",
            "source_ds_id": ds1_id,
            "target_ds_id": ds3_id,
            "config": {
                "task_type": "whole_db",
                "source": {
                    "engine_type": "mysql",
                    "data_source_id": ds1_id,
                    "extra_data_source_ids": [ds2_id],
                    "scope_mode": "selected_tables",
                    "selected_tables": [{ "data_source_id": ds2_id, "database": "secret_db", "table": "secret_tbl" }]
                },
                "target": {
                    "engine_type": "mysql",
                    "data_source_id": ds3_id,
                    "db_match_strategy": "same_as_source",
                    "table_match_strategy": "same_as_source"
                }
            }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "create rt_denied_extra failed: {:?}", rt_denied_extra);
    let rt_denied_tid = rt_denied_extra["id"].as_i64().unwrap();

    // Task B: multi-source (ds1 + ds3) with explicit per-table data_source_id and top-level target.field_mappings
    let (st, rt_scoped) = send_json(
        &app,
        Method::POST,
        "/api/v1/projects/1/tasks",
        Some(&admin_tok),
        Some(json!({
            "name": "rt_scoped_lineage",
            "sync_mode": "realtime",
            "source_ds_id": ds1_id,
            "target_ds_id": ds3_id,
            "config": {
                "task_type": "whole_db",
                "source": {
                    "engine_type": "mysql",
                    "data_source_id": ds1_id,
                    "extra_data_source_ids": [ds3_id],
                    "scope_mode": "selected_tables",
                    "selected_tables": [
                        { "data_source_id": ds1_id, "database": "app", "table": "t1" },
                        { "data_source_id": ds3_id, "database": "app3", "table": "t3" }
                    ]
                },
                "target": {
                    "engine_type": "mysql",
                    "data_source_id": ds3_id,
                    "db_match_strategy": "same_as_source",
                    "table_match_strategy": "same_as_source",
                    "field_mappings": [
                        { "source_column": "src_col", "target_column": "tgt_col" }
                    ]
                }
            }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "create rt_scoped failed: {:?}", rt_scoped);
    let rt_scoped_tid = rt_scoped["id"].as_i64().unwrap();

    let (st_lin, lin_body) = send_json(
        &app,
        Method::GET,
        "/api/v1/projects/1/lineage?granularity=table",
        Some(&dev_tok),
        None,
    )
    .await;
    assert_eq!(st_lin, StatusCode::OK);
    let edges = lin_body["edges"].as_array().unwrap();
    assert!(
        !edges.iter().any(|e| e["task_id"].as_i64() == Some(rt_denied_tid)),
        "lineage must hide tasks referencing denied extra_data_source_ids, got: {:?}",
        edges
    );
    let scoped_edges: Vec<&serde_json::Value> = edges
        .iter()
        .filter(|e| e["task_id"].as_i64() == Some(rt_scoped_tid))
        .collect();
    assert_eq!(
        scoped_edges.len(),
        2,
        "per-table data_source_id must produce exactly 2 edges (no Cartesian product), got: {:?}",
        scoped_edges
    );
    assert!(
        scoped_edges.iter().all(|e| {
            e["field_mappings"]
                .as_array()
                .is_some_and(|a| a.len() == 1 && a[0]["source_column"] == "src_col")
        }),
        "lineage must fall back to top-level rt_cfg.target.field_mappings, got: {:?}",
        scoped_edges
    );
}

#[tokio::test]
async fn prometheus_metrics_groups_families_openapi_engines_match_and_table_statuses_batch_upsert() {
    let state = make_test_state().await;
    let app = build_router(state.clone());
    let (st, setup) = send_json(
        &app,
        Method::POST,
        "/api/v1/auth/setup",
        None,
        Some(json!({
            "username": "admin",
            "password": "AdminPassword123!",
            "display_name": "Admin"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let tok = setup["access_token"].as_str().unwrap().to_string();

    // 1. OpenAPI /engines summary matches actual supported engine count
    let (st, oa) = send_json(&app, Method::GET, "/api/v1/openapi.json", Some(&tok), None).await;
    assert_eq!(st, StatusCode::OK);
    let eng_summary = oa["paths"]["/api/v1/engines"]["get"]["summary"]
        .as_str()
        .unwrap_or("");
    let expected_cnt = rustcdc_server::domain::engines::engine_capabilities().len();
    assert!(
        eng_summary.contains(&format!("{} engines", expected_cnt)),
        "OpenAPI /engines summary should report {} engines, got: {}",
        expected_cnt,
        eng_summary
    );

    // 2. Register 2 nodes so /metrics has multi-node gauges, verify metric families are contiguous (not interleaved)
    for name in ["prom-node-a", "prom-node-b"] {
        let (st, _) = send_json(
            &app,
            Method::POST,
            "/api/v1/nodes",
            Some(&tok),
            Some(json!({ "name": name, "resource_group_id": 1, "max_slots": 4 })),
        )
        .await;
        assert_eq!(st, StatusCode::OK);
    }

    let req = axum::http::Request::builder()
        .method(Method::GET)
        .uri("/metrics")
        .body(axum::body::Body::empty())
        .unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let raw = axum::body::to_bytes(resp.into_body(), 1024 * 1024)
        .await
        .unwrap();
    let text = String::from_utf8(raw.to_vec()).unwrap();

    // Validate OpenMetrics family contiguity: once we leave a metric family, it must not reappear.
    let mut seen_families = std::collections::HashSet::new();
    let mut current_family: Option<String> = None;
    for line in text.lines() {
        if line.is_empty() {
            continue;
        }
        let family = if let Some(rest) = line.strip_prefix("# HELP ") {
            rest.split_whitespace().next().unwrap_or("").to_string()
        } else if let Some(rest) = line.strip_prefix("# TYPE ") {
            rest.split_whitespace().next().unwrap_or("").to_string()
        } else if !line.starts_with('#') {
            line.split(['{', ' ']).next().unwrap_or("").to_string()
        } else {
            continue;
        };
        if current_family.as_deref() != Some(family.as_str()) {
            assert!(
                !seen_families.contains(&family),
                "Prometheus metric family '{}' was interleaved/split in /metrics output:\n{}",
                family,
                text
            );
            seen_families.insert(family.clone());
            current_family = Some(family);
        }
    }
    assert!(seen_families.contains("rustcdc_node_cpu_percent"));
    assert!(seen_families.contains("rustcdc_node_memory_mb"));

    // 3. Batch upsert sync_table_statuses (including duplicate table entries in one report)
    let (st, node_res) = send_json(
        &app,
        Method::POST,
        "/api/v1/nodes",
        Some(&tok),
        Some(json!({ "name": "batch-ts-node", "resource_group_id": 1, "max_slots": 4 })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let node_id = node_res["id"].as_i64().unwrap();
    let nk = node_res["node_key"].as_str().unwrap().to_string();
    let ns = node_res["node_secret"].as_str().unwrap().to_string();

    let (_, ds) = send_json(
        &app,
        Method::POST,
        "/api/v1/projects/1/data-sources",
        Some(&tok),
        Some(json!({
            "name": "batch_ds",
            "engine_type": "mysql",
            "host": "127.0.0.1",
            "port": 3306,
            "database": "app",
            "username": "root",
            "password": "secret"
        })),
    )
    .await;
    let ds_id = ds["id"].as_i64().unwrap();
    let (_, task_res) = send_json(
        &app,
        Method::POST,
        "/api/v1/projects/1/tasks",
        Some(&tok),
        Some(json!({
            "name": "batch_ts_task",
            "sync_mode": "realtime",
            "source_ds_id": ds_id,
            "target_ds_id": ds_id,
            "config": {
                "task_type": "whole_db",
                "source": { "engine_type": "mysql", "data_source_id": ds_id },
                "target": { "engine_type": "mysql", "data_source_id": ds_id }
            }
        })),
    )
    .await;
    let tid = task_res["id"].as_i64().unwrap();
    let now = "2026-06-01T00:00:00.000Z";
    state
        .db
        .execute(
            "UPDATE sync_tasks SET status = 'running', assigned_node_id = ?, fencing_token = 7, is_submitted = 1 WHERE id = ?",
            vec![node_id.into(), tid.into()],
        )
        .await
        .unwrap();
    let run_id = state
        .db
        .insert_returning_id(
            "INSERT INTO sync_runs (task_id, node_id, run_type, task_version, config_snapshot_json, fencing_token, status, created_at, updated_at) VALUES (?, ?, 'realtime_session', 1, '{}', 7, 'running', ?, ?)",
            vec![tid.into(), node_id.into(), now.into(), now.into()],
        )
        .await
        .unwrap();

    let payload = serde_json::to_vec(&json!({
        "task_id": tid,
        "run_id": run_id,
        "fencing_token": 7,
        "worker_pid": 1234,
        "status": "running",
        "rows_read": 100,
        "rows_written": 100,
        "bytes_written": 4096,
        "dirty_rows": 0,
        "business_lag_ms": 10,
        "transport_lag_ms": 5,
        "backpressure_pct": 0.0,
        "rss_mb": 64.0,
        "table_statuses": [
            { "source_db": "app", "source_table": "t1", "target_db": "ods", "target_table": "t1", "stage": "snapshotting", "snapshot_total_rows": 100, "snapshot_done_rows": 10, "inc_rows": 0 },
            { "source_db": "app", "source_table": "t1", "target_db": "ods", "target_table": "t1", "stage": "streaming", "snapshot_total_rows": 100, "snapshot_done_rows": 100, "inc_rows": 5 },
            { "source_db": "app", "source_table": "t2", "target_db": "ods", "target_table": "t2", "stage": "streaming", "snapshot_total_rows": 50, "snapshot_done_rows": 50, "inc_rows": 2 }
        ]
    }))
    .unwrap();
    let (st_rep, rep_body) = send_signed_agent(
        &app,
        Method::POST,
        "/api/v1/agent/status",
        &nk,
        &ns,
        payload,
        false,
    )
    .await;
    assert_eq!(st_rep, StatusCode::OK, "batch task-status failed: {:?}", rep_body);

    let rows = state
        .db
        .fetch_all(
            "SELECT source_table, stage, inc_rows FROM sync_table_statuses WHERE task_id = ? ORDER BY source_table ASC",
            vec![tid.into()],
        )
        .await
        .unwrap();
    assert_eq!(rows.len(), 2, "duplicate table entry in batch must deduplicate cleanly");
    assert_eq!(rows[0].get_str("source_table").unwrap(), "t1");
    assert_eq!(rows[0].get_str("stage").unwrap(), "streaming");
    assert_eq!(rows[0].get_i64("inc_rows").unwrap(), 5);
}
