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

    // 19. 16-engine capability matrix & pure-Rust engines (incl. Stream / File) CRUD
    let (st, eng_res) = send_json(&app, Method::GET, "/api/v1/engines", Some(&admin_token), None).await;
    assert_eq!(st, StatusCode::OK);
    let engines = eng_res["items"].as_array().unwrap();
    assert_eq!(engines.len(), 16);
    for expected in [
        "clickhouse",
        "hdfs",
        "snowflake",
        "kingbase",
        "oceanbase",
        "sqlserver",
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
