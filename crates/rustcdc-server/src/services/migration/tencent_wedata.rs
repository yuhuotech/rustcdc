//! Tencent Cloud WeData Data Integration read-only migration adapter.
//!
//! - Auth: Pure-Rust `TC3-HMAC-SHA256` signer (`wedata.tencentcloudapi.com`, version `2021-08-20`).
//! - Read-only allowlist enforced strictly at transport boundary:
//!   `DescribeIntegrationTasks`, `DescribeIntegrationTask`, `DescribeIntegrationNode`,
//!   `DescribeDataSourceList`, `DescribeTaskDetail`.
//! - Converts both realtime (`TaskType = 201`) and offline (`TaskType = 202`) tasks into
//!   RustCDC `RealtimeTaskConfig` / `OfflineTaskConfig` draft payloads.

use super::{
    apply_name_affixes, build_default_realtime_runtime, build_offline_schedule, map_external_engine,
    parse_host_port_from_url, resolve_mapped_ds, resolve_realtime_cutover, split_table_regex_safe,
    ConversionOptions, ConvertedTaskPreview, DiscoverInventoryResult, ExternalDataSource,
    ExternalTaskSummary, MigrationConnectionConfig, MigrationProvider, TestConnectionResult,
};
use anyhow::{anyhow, Context, Result};
use chrono::{DateTime, Utc};
use hmac::{Hmac, Mac};
use reqwest::header::{HeaderMap, HeaderValue, CONTENT_TYPE};
use rustcdc_protocol::{
    CaseStrategy, ColumnNotMatchPolicy, ConsistencySemantics, DatabaseTableRule, DdlAction,
    DdlErrorPolicy, DdlPolicyConfig, DmlOp, EngineType, FieldMappingItem, NameMatchStrategy,
    OfflineChannelConfig, OfflineSourceConfig, OfflineTargetConfig, OfflineTaskConfig,
    RealtimeSourceConfig, RealtimeTargetConfig, RealtimeTaskConfig, ReconcileConfig,
    SelectedTableRef, SystemMetadataConfig, TableMappingOverride, TableScopeMode, TaskType,
    WriteMode,
};
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::time::Duration;

type HmacSha256 = Hmac<Sha256>;

const WEDATA_DEFAULT_HOST: &str = "wedata.tencentcloudapi.com";
const WEDATA_SERVICE: &str = "wedata";
const WEDATA_VERSION: &str = "2021-08-20";

const ALLOWED_ACTIONS: &[&str] = &[
    "DescribeIntegrationTasks",
    "DescribeIntegrationTask",
    "DescribeIntegrationNode",
    "DescribeDataSourceList",
    "DescribeTaskDetail",
];

fn hmac_sha256(key: &[u8], msg: &[u8]) -> Result<Vec<u8>> {
    let mut mac =
        HmacSha256::new_from_slice(key).map_err(|e| anyhow!("TC3 HMAC init failed: {}", e))?;
    mac.update(msg);
    Ok(mac.finalize().into_bytes().to_vec())
}

/// Pure-Rust Tencent Cloud V3 (`TC3-HMAC-SHA256`) Authorization header builder.
pub fn build_tc3_authorization(
    secret_id: &str,
    secret_key: &str,
    host: &str,
    service: &str,
    action: &str,
    payload: &str,
    timestamp: i64,
) -> Result<String> {
    let dt = DateTime::<Utc>::from_timestamp(timestamp, 0)
        .ok_or_else(|| anyhow!("invalid TC3 timestamp"))?;
    let date = dt.format("%Y-%m-%d").to_string();

    let canonical_headers = format!(
        "content-type:application/json; charset=utf-8\nhost:{}\nx-tc-action:{}\n",
        host.trim().to_ascii_lowercase(),
        action.trim().to_ascii_lowercase()
    );
    let signed_headers = "content-type;host;x-tc-action";
    let hashed_payload = hex::encode(Sha256::digest(payload.as_bytes()));
    let canonical_request = format!(
        "POST\n/\n\n{}\n{}\n{}",
        canonical_headers, signed_headers, hashed_payload
    );

    let credential_scope = format!("{}/{}/tc3_request", date, service);
    let hashed_canonical_req = hex::encode(Sha256::digest(canonical_request.as_bytes()));
    let string_to_sign = format!(
        "TC3-HMAC-SHA256\n{}\n{}\n{}",
        timestamp, credential_scope, hashed_canonical_req
    );

    let secret_date = hmac_sha256(format!("TC3{}", secret_key.trim()).as_bytes(), date.as_bytes())?;
    let secret_service = hmac_sha256(&secret_date, service.as_bytes())?;
    let secret_signing = hmac_sha256(&secret_service, b"tc3_request")?;
    let signature = hex::encode(hmac_sha256(&secret_signing, string_to_sign.as_bytes())?);

    Ok(format!(
        "TC3-HMAC-SHA256 Credential={}/{}, SignedHeaders={}, Signature={}",
        secret_id.trim(),
        credential_scope,
        signed_headers,
        signature
    ))
}

struct WeDataClient {
    http: reqwest::Client,
    host: String,
    scheme: &'static str,
    region: String,
    secret_id: String,
    secret_key: String,
    token: Option<String>,
}

impl WeDataClient {
    fn from_config(cfg: &MigrationConnectionConfig) -> Result<Self> {
        let sid = cfg.credentials.access_key_id.trim();
        let skey = cfg.credentials.access_key_secret.trim();
        if sid.is_empty() || skey.is_empty() {
            return Err(anyhow!("请填写完整的腾讯云 SecretId 和 SecretKey"));
        }
        let region = if cfg.region.trim().is_empty() {
            "ap-shanghai".to_string()
        } else {
            cfg.region.trim().to_string()
        };
        let (host, scheme) =
            super::aliyun_acs3::normalize_host(cfg.endpoint.as_deref(), WEDATA_DEFAULT_HOST);
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(25))
            .connect_timeout(Duration::from_secs(10))
            .build()
            .context("初始化腾讯云 HTTP 客户端失败")?;
        Ok(Self {
            http,
            host,
            scheme,
            region,
            secret_id: sid.to_string(),
            secret_key: skey.to_string(),
            token: cfg
                .credentials
                .security_token
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToString::to_string),
        })
    }

    async fn call_readonly(&self, action: &str, body: Value) -> Result<Value> {
        if !ALLOWED_ACTIONS.contains(&action) {
            return Err(anyhow!(
                "安全拦截：WeData 迁移助手严格限制只读接口，拒绝调用 '{}'",
                action
            ));
        }

        let payload = serde_json::to_string(&body)?;
        let ts = Utc::now().timestamp();
        let auth = build_tc3_authorization(
            &self.secret_id,
            &self.secret_key,
            &self.host,
            WEDATA_SERVICE,
            action,
            &payload,
            ts,
        )?;

        let mut headers = HeaderMap::new();
        headers.insert(
            CONTENT_TYPE,
            HeaderValue::from_static("application/json; charset=utf-8"),
        );
        headers.insert(
            "X-TC-Action",
            HeaderValue::from_str(action).context("invalid X-TC-Action")?,
        );
        headers.insert(
            "X-TC-Version",
            HeaderValue::from_static(WEDATA_VERSION),
        );
        headers.insert(
            "X-TC-Region",
            HeaderValue::from_str(&self.region).context("invalid X-TC-Region")?,
        );
        headers.insert(
            "X-TC-Timestamp",
            HeaderValue::from_str(&ts.to_string()).context("invalid X-TC-Timestamp")?,
        );
        headers.insert(
            "Authorization",
            HeaderValue::from_str(&auth).context("invalid Authorization")?,
        );
        if let Some(ref tok) = self.token {
            headers.insert(
                "X-TC-Token",
                HeaderValue::from_str(tok).context("invalid X-TC-Token")?,
            );
        }

        let url = format!("{}://{}/", self.scheme, self.host);
        let resp = self
            .http
            .post(&url)
            .headers(headers)
            .body(payload)
            .send()
            .await
            .with_context(|| format!("调用腾讯云 WeData {} ({}) 网络失败", action, self.host))?;

        let status = resp.status();
        let text = resp.text().await.unwrap_or_default();
        let parsed: Value = serde_json::from_str(&text).unwrap_or_else(|_| {
            json!({
                "Response": {
                    "Error": {
                        "Code": format!("HTTP_{}", status.as_u16()),
                        "Message": text.chars().take(400).collect::<String>(),
                    }
                }
            })
        });
        let inner = parsed.get("Response").cloned().unwrap_or(parsed);
        if let Some(err) = inner.get("Error") {
            let code = err
                .get("Code")
                .and_then(|v| v.as_str())
                .unwrap_or("TencentCloudError");
            let msg = err
                .get("Message")
                .and_then(|v| v.as_str())
                .unwrap_or("未知错误");
            let req_id = inner
                .get("RequestId")
                .and_then(|v| v.as_str())
                .unwrap_or("-");
            return Err(anyhow!(
                "腾讯云 WeData {} 调用失败 [{}]: {} (RequestId: {})",
                action,
                code,
                msg,
                req_id
            ));
        }
        if !status.is_success() {
            return Err(anyhow!(
                "腾讯云 WeData {} 返回异常 HTTP {}",
                action,
                status.as_u16()
            ));
        }
        Ok(inner)
    }
}

fn require_project_id(cfg: &MigrationConnectionConfig) -> Result<String> {
    let pid = cfg.project_ref.trim();
    if pid.is_empty() {
        return Err(anyhow!("请填写腾讯云 WeData 项目 ID（ProjectId）"));
    }
    Ok(pid.to_string())
}

fn str_field<'a>(obj: &'a Value, keys: &[&str]) -> Option<&'a str> {
    for k in keys {
        if let Some(s) = obj.get(*k).and_then(|v| v.as_str()).map(str::trim) {
            if !s.is_empty() {
                return Some(s);
            }
        }
    }
    None
}

fn val_as_string(v: Option<&Value>) -> Option<String> {
    let val = v?;
    match val {
        Value::String(s) => {
            let t = s.trim();
            if t.is_empty() {
                None
            } else {
                Some(t.to_string())
            }
        }
        Value::Number(n) => Some(n.to_string()),
        _ => None,
    }
}

fn parse_kv_list(items: Option<&Value>) -> HashMap<String, String> {
    let mut map = HashMap::new();
    let Some(arr) = items.and_then(|v| v.as_array()) else {
        return map;
    };
    for it in arr {
        let k = str_field(it, &["Name", "name", "Key", "key"]);
        let v = val_as_string(it.get("Value").or_else(|| it.get("value")));
        if let (Some(k), Some(v)) = (k, v) {
            map.insert(k.to_string(), v);
        }
    }
    map
}

fn has_top_level_pipe(pattern: &str) -> bool {
    let mut depth = 0usize;
    let mut in_char_class = false;
    let bytes = pattern.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        let ch = bytes[i];
        if ch == b'\\' {
            i += 2;
            continue;
        }
        if in_char_class {
            if ch == b']' {
                in_char_class = false;
            }
        } else if ch == b'[' {
            in_char_class = true;
        } else if ch == b'(' {
            depth += 1;
        } else if ch == b')' && depth > 0 {
            depth -= 1;
        } else if ch == b'|' && depth == 0 {
            return true;
        }
        i += 1;
    }
    false
}

fn is_single_target_truncate_sql_str(raw_sql: &str, target_db: &str, target_table: &str) -> bool {
    let trimmed = raw_sql.trim().trim_end_matches(';').trim();
    if trimmed.is_empty() || trimmed.contains(';') {
        return false;
    }
    let tokens: Vec<&str> = trimmed.split_whitespace().collect();
    if tokens.len() < 2 || tokens.len() > 3 || !tokens[0].eq_ignore_ascii_case("truncate") {
        return false;
    }
    let ident = if tokens.len() == 3 {
        if !tokens[1].eq_ignore_ascii_case("table") {
            return false;
        }
        tokens[2]
    } else {
        tokens[1]
    };
    fn clean(s: &str) -> &str {
        s.trim().trim_matches('`').trim_matches('"')
    }
    if let Some((db_part, tbl_part)) = ident.split_once('.') {
        clean(db_part).eq_ignore_ascii_case(target_db)
            && clean(tbl_part).eq_ignore_ascii_case(target_table)
    } else {
        clean(ident).eq_ignore_ascii_case(target_table)
    }
}

fn parse_properties_lines(raw: &str) -> Vec<(String, String)> {
    let mut out = Vec::new();
    for line in raw.lines() {
        let t = line.trim();
        if t.is_empty() || t.starts_with('#') {
            continue;
        }
        if let Some((k, v)) = t.split_once('=') {
            let ks = k.trim();
            if !ks.is_empty() {
                out.push((ks.to_string(), v.trim().to_string()));
            }
        }
    }
    out
}

fn parse_wedata_datasource(item: &Value) -> Option<ExternalDataSource> {
    let ext_id = val_as_string(item.get("ID").or_else(|| item.get("Id")).or_else(|| item.get("DatasourceId")))?;
    let name = str_field(item, &["Name", "DatasourceName"]).unwrap_or(&ext_id).to_string();
    let raw_type = str_field(item, &["Type", "DatabaseType", "Display"]).unwrap_or("").to_string();
    let engine_type = map_external_engine(&raw_type).map(ToString::to_string);

    let mut host: Option<String> = None;
    let mut port: Option<i64> = None;
    let mut database: Option<String> = None;

    // Parse ParamsString JSON if present
    if let Some(ps) = str_field(item, &["ParamsString", "Params"]) {
        if let Ok(pj) = serde_json::from_str::<Value>(ps) {
            if let Some(url) = str_field(&pj, &["url", "jdbcUrl", "connectUrl", "feNodes", "hosts", "bootstrapServers"]) {
                let (h, p, d) = parse_host_port_from_url(url);
                host = host.or(h);
                port = port.or(p);
                database = database.or(d);
            }
            if host.is_none() {
                host = str_field(&pj, &["host", "ip", "feHost", "hostName"]).map(ToString::to_string);
            }
            if port.is_none() {
                port = pj
                    .get("port")
                    .or_else(|| pj.get("fePort"))
                    .or_else(|| pj.get("vport"))
                    .and_then(|v| v.as_i64().or_else(|| v.as_str().and_then(|s| s.parse().ok())));
            }
            if database.is_none() {
                database = str_field(&pj, &["database", "dbName", "schema"]).map(ToString::to_string);
            }
        }
    }

    let env_hint = str_field(item, &["BizParams", "Category", "Description"]).map(ToString::to_string);

    Some(ExternalDataSource {
        external_id: ext_id,
        name,
        raw_type,
        engine_type,
        host,
        port,
        database,
        env_hint,
        matched_local_ds_id: None,
        matched_local_ds_name: None,
        match_reason: None,
    })
}

async fn fetch_wedata_datasources(
    client: &WeDataClient,
    project_id: &str,
) -> Result<Vec<ExternalDataSource>> {
    let mut all = Vec::new();
    let mut page = 1i64;
    let page_size = 100i64;
    loop {
        let resp = client
            .call_readonly(
                "DescribeDataSourceList",
                json!({
                    "PageNumber": page,
                    "PageSize": page_size,
                    "Filters": [{ "Name": "ProjectId", "Values": [project_id] }]
                }),
            )
            .await?;
        let rows = resp
            .get("Data")
            .and_then(|d| d.get("Rows"))
            .or_else(|| resp.get("Rows"))
            .and_then(|v| v.as_array())
            .cloned()
            .unwrap_or_default();
        let total = resp
            .get("Data")
            .and_then(|d| d.get("TotalCount"))
            .or_else(|| resp.get("TotalCount"))
            .and_then(|v| v.as_i64())
            .unwrap_or(rows.len() as i64);
        let batch_len = rows.len();
        for item in rows {
            if let Some(ds) = parse_wedata_datasource(&item) {
                all.push(ds);
            }
        }
        if batch_len == 0 || (all.len() as i64) >= total || page >= 20 {
            break;
        }
        page += 1;
    }
    Ok(all)
}

fn map_wedata_status(raw: Option<&Value>) -> String {
    match raw {
        Some(Value::Number(n)) => match n.as_i64().unwrap_or(-1) {
            0 => "draft".into(),
            1 | 2 | 3 => "running".into(),
            4 | 5 => "stopped".into(),
            6 => "paused".into(),
            _ => format!("status_{}", n),
        },
        Some(Value::String(s)) => {
            let t = s.trim();
            if t.is_empty() {
                "unknown".into()
            } else {
                t.to_ascii_lowercase()
            }
        }
        _ => "unknown".into(),
    }
}

fn map_wedata_task_type(sync_mode: &str, raw_mode: i64, sync_type: i64) -> (&'static str, String) {
    if sync_mode == "offline" {
        return ("single_table", "offline_202".to_string());
    }
    match (raw_mode, sync_type) {
        (_, 1) => ("whole_db", "whole_db".to_string()),
        (_, 2) => ("single_table", "single_table".to_string()),
        (_, 3) => ("sharding", "sharding".to_string()),
        (1, _) => ("whole_db", "whole_db".to_string()),
        _ => ("whole_db", format!("realtime_mode_{}_type_{}", raw_mode, sync_type)),
    }
}

pub async fn test_connection(cfg: &MigrationConnectionConfig) -> Result<TestConnectionResult> {
    let project_id = require_project_id(cfg)?;
    let client = WeDataClient::from_config(cfg)?;
    let resp = client
        .call_readonly(
            "DescribeIntegrationTasks",
            json!({
                "ProjectId": project_id,
                "TaskType": 201,
                "PageNumber": 1,
                "PageSize": 1,
            }),
        )
        .await?;
    let rt_total = resp
        .get("TotalCount")
        .and_then(|v| v.as_u64())
        .unwrap_or(0) as usize;

    let off_total = client
        .call_readonly(
            "DescribeIntegrationTasks",
            json!({
                "ProjectId": project_id,
                "TaskType": 202,
                "PageNumber": 1,
                "PageSize": 1,
            }),
        )
        .await
        .ok()
        .and_then(|r| r.get("TotalCount").and_then(|v| v.as_u64()))
        .unwrap_or(0) as usize;

    Ok(TestConnectionResult {
        ok: true,
        provider: MigrationProvider::TencentWedata.as_str().to_string(),
        message: format!(
            "腾讯云 WeData 连接成功（区域 {}，项目 {}：发现 {} 个实时任务、{} 个离线任务）",
            client.region, project_id, rt_total, off_total
        ),
        projects: Vec::new(),
        task_count_hint: Some(rt_total + off_total),
        datasource_count_hint: None,
    })
}

pub async fn discover_inventory(
    cfg: &MigrationConnectionConfig,
    sync_mode_filter: Option<&str>,
    keyword: Option<&str>,
    limit: usize,
) -> Result<DiscoverInventoryResult> {
    let project_id = require_project_id(cfg)?;
    let client = WeDataClient::from_config(cfg)?;
    let mut warnings = Vec::new();

    let ext_datasources = match fetch_wedata_datasources(&client, &project_id).await {
        Ok(list) => list,
        Err(e) => {
            warnings.push(format!("拉取 WeData 数据源列表失败（不影响拉取任务）：{}", e));
            Vec::new()
        }
    };
    let ds_name_by_id: HashMap<String, String> = ext_datasources
        .iter()
        .map(|d| (d.external_id.clone(), d.name.clone()))
        .collect();

    let task_types: Vec<(i64, &str)> = match sync_mode_filter.map(|s| s.trim().to_ascii_lowercase()).as_deref() {
        Some("realtime") => vec![(201, "realtime")],
        Some("offline") => vec![(202, "offline")],
        _ => vec![(201, "realtime"), (202, "offline")],
    };

    // Fetch live ProductionState=true positions for realtime tasks so we have accurate CurrentSyncPosition
    let mut prod_positions: HashMap<String, (Option<String>, Option<i64>)> = HashMap::new();
    if task_types.iter().any(|(tt, _)| *tt == 201) {
        if let Ok(prod_resp) = client
            .call_readonly(
                "DescribeIntegrationTasks",
                json!({
                    "ProjectId": project_id,
                    "TaskType": 201,
                    "PageNumber": 1,
                    "PageSize": 200,
                    "Filters": [{ "Name": "ProductionState", "Values": ["true"] }]
                }),
            )
            .await
        {
            if let Some(arr) = prod_resp.get("TaskInfoSet").and_then(|v| v.as_array()) {
                for t in arr {
                    if let Some(tid) = str_field(t, &["TaskId"]) {
                        let pos = str_field(t, &["CurrentSyncPosition", "SyncPosition"])
                            .map(ToString::to_string);
                        let lat = t
                            .get("BusinessLatency")
                            .or_else(|| t.get("Latency"))
                            .and_then(|v| v.as_i64());
                        prod_positions.insert(tid.to_string(), (pos, lat));
                    }
                }
            }
        }
    }

    let kw_lower = keyword
        .map(|s| s.trim().to_ascii_lowercase())
        .filter(|s| !s.is_empty());
    let mut tasks = Vec::new();
    let cap = limit.clamp(1, 500);

    for (tt_code, mode_str) in task_types {
        let mut page = 1i64;
        loop {
            let resp = client
                .call_readonly(
                    "DescribeIntegrationTasks",
                    json!({
                        "ProjectId": project_id,
                        "TaskType": tt_code,
                        "PageNumber": page,
                        "PageSize": 100,
                    }),
                )
                .await?;
            let list = resp
                .get("TaskInfoSet")
                .and_then(|v| v.as_array())
                .cloned()
                .unwrap_or_default();
            let total = resp
                .get("TotalCount")
                .and_then(|v| v.as_i64())
                .unwrap_or(list.len() as i64);
            let batch_len = list.len();

            for item in list {
                let Some(tid) = str_field(&item, &["TaskId"]).map(ToString::to_string) else {
                    continue;
                };
                let name = str_field(&item, &["TaskName"]).unwrap_or(&tid).to_string();
                if let Some(ref kw) = kw_lower {
                    if !name.to_ascii_lowercase().contains(kw)
                        && !tid.to_ascii_lowercase().contains(kw)
                    {
                        continue;
                    }
                }
                let src_raw = str_field(&item, &["SourceType", "InputDatasourceType"])
                    .unwrap_or("")
                    .to_string();
                let tgt_raw = str_field(&item, &["TargetType", "OutputDatasourceType"])
                    .unwrap_or("")
                    .to_string();
                let src_ds_id = val_as_string(
                    item.get("InputDatasourceId")
                        .or_else(|| item.get("SourceDatasourceId")),
                );
                let tgt_ds_id = val_as_string(
                    item.get("OutputDatasourceId")
                        .or_else(|| item.get("TargetDatasourceId")),
                );
                let src_ds_name = src_ds_id
                    .as_ref()
                    .and_then(|id| ds_name_by_id.get(id).cloned())
                    .or_else(|| str_field(&item, &["InputDatasourceName"]).map(ToString::to_string));
                let tgt_ds_name = tgt_ds_id
                    .as_ref()
                    .and_then(|id| ds_name_by_id.get(id).cloned())
                    .or_else(|| str_field(&item, &["OutputDatasourceName"]).map(ToString::to_string));

                let raw_mode = item.get("TaskMode").and_then(|v| v.as_i64()).unwrap_or(0);
                let sync_type = item.get("SyncType").and_then(|v| v.as_i64()).unwrap_or(0);
                let (task_type, raw_task_type) = map_wedata_task_type(mode_str, raw_mode, sync_type);

                let (prod_pos, prod_lat) = prod_positions.get(&tid).cloned().unwrap_or((None, None));
                let cur_pos = prod_pos.or_else(|| {
                    str_field(&item, &["CurrentSyncPosition", "SyncPosition"])
                        .map(ToString::to_string)
                });
                let biz_lat = prod_lat.or_else(|| {
                    item.get("BusinessLatency")
                        .or_else(|| item.get("Latency"))
                        .and_then(|v| v.as_i64())
                });

                tasks.push(ExternalTaskSummary {
                    external_id: tid,
                    name,
                    provider: MigrationProvider::TencentWedata.as_str().to_string(),
                    sync_mode: mode_str.to_string(),
                    task_type: task_type.to_string(),
                    raw_task_type,
                    source_engine: map_external_engine(&src_raw).map(ToString::to_string),
                    target_engine: map_external_engine(&tgt_raw).map(ToString::to_string),
                    source_raw_type: src_raw,
                    target_raw_type: tgt_raw,
                    source_ds_id: src_ds_id,
                    source_ds_name: src_ds_name,
                    target_ds_id: tgt_ds_id,
                    target_ds_name: tgt_ds_name,
                    status: map_wedata_status(item.get("Status")),
                    owner: str_field(&item, &["Incharge", "Creator"]).map(ToString::to_string),
                    create_time: str_field(&item, &["CreateTime"]).map(ToString::to_string),
                    update_time: str_field(&item, &["UpdateTime"]).map(ToString::to_string),
                    current_sync_position: cur_pos,
                    business_latency_ms: biz_lat,
                    description: str_field(&item, &["Description", "Notes"]).map(ToString::to_string),
                });
                if tasks.len() >= cap {
                    break;
                }
            }

            if tasks.len() >= cap || batch_len == 0 || (page * 100) >= total || page >= 15 {
                break;
            }
            page += 1;
        }
    }

    let total_tasks = tasks.len();
    Ok(DiscoverInventoryResult {
        provider: MigrationProvider::TencentWedata.as_str().to_string(),
        region: client.region,
        project_ref: project_id,
        tasks,
        external_data_sources: ext_datasources,
        total_tasks,
        warnings,
    })
}

fn parse_wedata_ddl_action(raw: &str) -> DdlAction {
    match raw.trim().to_ascii_uppercase().as_str() {
        "SYNC" | "AUTO" | "APPLY" | "AUTO_APPLY" | "1" | "TRUE" => DdlAction::AutoApply,
        "ERROR" | "STOP" | "FAIL" | "ERROR_STOP" | "2" => DdlAction::ErrorStop,
        _ => DdlAction::Ignore,
    }
}

fn parse_engine_enum(eng: &str) -> EngineType {
    serde_json::from_value(json!(eng)).unwrap_or(EngineType::Mysql)
}

/// Pure conversion function (unit-testable without network) for a WeData `DescribeIntegrationTask` payload.
pub fn convert_wedata_task_detail(
    task_info: &Value,
    output_node_detail: Option<&Value>,
    schedule_detail: Option<&Value>,
    hint: Option<&ExternalTaskSummary>,
    opts: &ConversionOptions,
) -> ConvertedTaskPreview {
    let ext_id = str_field(task_info, &["TaskId"])
        .map(ToString::to_string)
        .or_else(|| hint.map(|h| h.external_id.clone()))
        .unwrap_or_default();
    let ext_name = str_field(task_info, &["TaskName"])
        .map(ToString::to_string)
        .or_else(|| hint.map(|h| h.name.clone()))
        .unwrap_or_else(|| ext_id.clone());

    let task_type_code = task_info
        .get("TaskType")
        .and_then(|v| v.as_i64())
        .unwrap_or_else(|| {
            if hint.is_some_and(|h| h.sync_mode == "offline") {
                202
            } else {
                201
            }
        });
    let sync_mode = if task_type_code == 202 {
        "offline"
    } else {
        "realtime"
    };

    let nodes = task_info
        .get("Nodes")
        .and_then(|v| v.as_array())
        .cloned()
        .unwrap_or_default();
    let input_node = nodes.iter().find(|n| {
        str_field(n, &["NodeType"])
            .map(|s| s.eq_ignore_ascii_case("INPUT"))
            .unwrap_or(false)
    });
    let output_node = nodes.iter().find(|n| {
        str_field(n, &["NodeType"])
            .map(|s| s.eq_ignore_ascii_case("OUTPUT"))
            .unwrap_or(false)
    });

    let input_cfg = parse_kv_list(input_node.and_then(|n| n.get("Config")));
    let output_cfg = parse_kv_list(output_node.and_then(|n| n.get("Config")));
    let task_cfg = parse_kv_list(task_info.get("Config"));
    let task_ext = parse_kv_list(task_info.get("ExtConfig"));

    let src_ext_ds_id = input_node
        .and_then(|n| val_as_string(n.get("DatasourceId")))
        .or_else(|| input_cfg.get("datasourceId").cloned())
        .or_else(|| hint.and_then(|h| h.source_ds_id.clone()));
    let tgt_ext_ds_id = output_node
        .and_then(|n| val_as_string(n.get("DatasourceId")))
        .or_else(|| output_cfg.get("datasourceId").cloned())
        .or_else(|| hint.and_then(|h| h.target_ds_id.clone()));

    let src_raw_type = input_node
        .and_then(|n| str_field(n, &["DataSourceType"]))
        .or_else(|| str_field(task_info, &["SourceType"]))
        .or_else(|| hint.map(|h| h.source_raw_type.as_str()))
        .unwrap_or("");
    let tgt_raw_type = output_node
        .and_then(|n| str_field(n, &["DataSourceType"]))
        .or_else(|| str_field(task_info, &["TargetType"]))
        .or_else(|| hint.map(|h| h.target_raw_type.as_str()))
        .unwrap_or("");

    let mut warnings = Vec::new();
    let mut errors = Vec::new();

    let src_eng_opt = map_external_engine(src_raw_type);
    let tgt_eng_opt = map_external_engine(tgt_raw_type);
    if src_eng_opt.is_none() {
        errors.push(format!("不支持的源端引擎类型 '{}'", src_raw_type));
    }
    if tgt_eng_opt.is_none() {
        errors.push(format!("不支持的目标端引擎类型 '{}'", tgt_raw_type));
    }

    let mapped_src_ds_id = resolve_mapped_ds(
        src_ext_ds_id.as_deref(),
        src_eng_opt,
        true,
        opts,
        &mut errors,
        &mut warnings,
    );
    let mapped_tgt_ds_id = resolve_mapped_ds(
        tgt_ext_ds_id.as_deref(),
        tgt_eng_opt,
        false,
        opts,
        &mut errors,
        &mut warnings,
    );

    let eff_src_eng = mapped_src_ds_id
        .and_then(|id| opts.local_ds_by_id.get(&id))
        .map(|d| d.engine_type.clone())
        .or_else(|| src_eng_opt.map(ToString::to_string))
        .unwrap_or_else(|| "mysql".to_string());
    let eff_tgt_eng = mapped_tgt_ds_id
        .and_then(|id| opts.local_ds_by_id.get(&id))
        .map(|d| d.engine_type.clone())
        .or_else(|| tgt_eng_opt.map(ToString::to_string))
        .unwrap_or_else(|| "doris".to_string());

    let final_name = apply_name_affixes(&ext_name, &opts.name_prefix, &opts.name_suffix);
    let name_exists_locally = opts
        .existing_task_names
        .contains(&final_name.to_ascii_lowercase());
    if name_exists_locally {
        warnings.push(format!(
            "当前项目已存在同名任务「{}」，建议设置名称前缀/后缀区分",
            final_name
        ));
    }

    let desc_raw = str_field(task_info, &["Description", "Notes"]).unwrap_or("");
    let description = if desc_raw.is_empty() {
        format!("[迁移自腾讯云 WeData: {} ({})]", ext_name, ext_id)
    } else {
        format!("{} [迁移自腾讯云 WeData: {}]", desc_raw, ext_id)
            .chars()
            .take(500)
            .collect()
    };

    if sync_mode == "offline" {
        return build_wedata_offline_preview(
            &ext_id,
            &ext_name,
            final_name,
            description,
            &eff_src_eng,
            &eff_tgt_eng,
            mapped_src_ds_id,
            mapped_tgt_ds_id,
            src_ext_ds_id,
            tgt_ext_ds_id,
            hint,
            &input_cfg,
            &output_cfg,
            &task_cfg,
            output_node,
            output_node_detail,
            schedule_detail,
            opts,
            name_exists_locally,
            warnings,
            errors,
        );
    }

    // ==================== REALTIME (201) ====================
    let sync_type = task_info.get("SyncType").and_then(|v| v.as_i64()).unwrap_or(1);
    let task_type_enum = match sync_type {
        2 => TaskType::SingleTable,
        3 => TaskType::Sharding,
        _ => TaskType::WholeDb,
    };

    let mut database_rules: Vec<DatabaseTableRule> = Vec::new();
    let mut selected_tables: Vec<SelectedTableRef> = Vec::new();
    let mut table_overrides: Vec<TableMappingOverride> = Vec::new();
    let mut target_dbs_seen: HashSet<String> = HashSet::new();

    // Parse DataProxy / TaskMappings / TableMappings
    let task_mapping = task_info
        .get("TaskMapping")
        .or_else(|| task_info.get("TableMappings"));

    // Extract source databases & tables from input_cfg or DataProxy JSON
    let mut parsed_from_mapping = false;
    if let Some(dp_str) = input_cfg
        .get("dataProxy")
        .or_else(|| input_cfg.get("tableList"))
        .or_else(|| task_cfg.get("dataProxy"))
    {
        if let Ok(dp_val) = serde_json::from_str::<Value>(dp_str) {
            if let Some(arr) = dp_val.as_array() {
                for entry in arr {
                    let db = str_field(entry, &["databaseName", "dbName", "database", "schemaName"])
                        .unwrap_or("");
                    if db.is_empty() {
                        continue;
                    }
                    parsed_from_mapping = true;
                    if let Some(tbls) = entry.get("tableList").or_else(|| entry.get("tables")).and_then(|v| v.as_array()) {
                        for t in tbls {
                            if let Some(tn) = t.as_str().or_else(|| str_field(t, &["tableName", "name"])) {
                                if !tn.trim().is_empty() {
                                    selected_tables.push(SelectedTableRef {
                                        data_source_id: None,
                                        database: db.to_string(),
                                        table: tn.trim().to_string(),
                                    });
                                }
                            }
                        }
                    } else {
                        let raw_re = str_field(entry, &["tableName", "tablePattern", "tableRegex"])
                            .unwrap_or(".*");
                        let (inc, exc, mut w) = split_table_regex_safe(raw_re);
                        warnings.append(&mut w);
                        database_rules.push(DatabaseTableRule {
                            data_source_id: None,
                            database: db.to_string(),
                            table_regex: inc,
                            exclude_table_regex: exc,
                        });
                    }
                }
            }
        }
    }

    // Fallback: parse WeData `SourceRule=regexMatch` (`TableNames` = `db.expr,...`) or `databaseName` / `tableName`
    if !parsed_from_mapping {
        let source_rule = input_cfg
            .get("SourceRule")
            .map(|s| s.trim())
            .unwrap_or("");
        let raw_table_names = input_cfg
            .get("TableNames")
            .map(|s| s.trim())
            .unwrap_or("");
        if source_rule.eq_ignore_ascii_case("regexMatch") && !raw_table_names.is_empty() {
            let fallback_db = input_cfg
                .get("Database")
                .or_else(|| input_cfg.get("databaseName"))
                .and_then(|s| s.split(',').next())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or(".*");
            for entry in raw_table_names.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                let (db_name, tbl_expr) = match entry.split_once('.') {
                    Some((d, t)) => (d.trim(), if t.trim().is_empty() { ".*" } else { t.trim() }),
                    None => (fallback_db, entry),
                };
                let (inc, exc, mut w) = split_table_regex_safe(tbl_expr);
                warnings.append(&mut w);
                if has_top_level_pipe(&inc) {
                    warnings.push(format!(
                        "源规则 `{}.{}` 的表名正则含未加最外层括号的 `|`：WeData 侧拼接 `db.table` 可能意外扩大匹配（如跨前缀命中整库），而 RustCDC 按严格库内整表匹配解析；导入后请通过「映射预览」核对表数量，如需对齐 WeData 整库表可改为 `.*`",
                        db_name, tbl_expr
                    ));
                }
                database_rules.push(DatabaseTableRule {
                    data_source_id: None,
                    database: db_name.to_string(),
                    table_regex: inc,
                    exclude_table_regex: exc,
                });
            }
            parsed_from_mapping = !database_rules.is_empty();
        }
    }

    if !parsed_from_mapping {
        let db_raw = input_cfg
            .get("databaseName")
            .or_else(|| input_cfg.get("dbName"))
            .or_else(|| input_cfg.get("database"))
            .or_else(|| input_cfg.get("Database"))
            .map(String::as_str)
            .unwrap_or("");
        let tbl_raw = input_cfg
            .get("tableName")
            .or_else(|| input_cfg.get("table"))
            .or_else(|| input_cfg.get("TableNames"))
            .map(String::as_str)
            .unwrap_or("");

        if !db_raw.trim().is_empty() {
            let dbs: Vec<&str> = db_raw
                .split(',')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .collect();
            if tbl_raw.contains("(?!") || tbl_raw.contains(".*") || tbl_raw.is_empty() || tbl_raw == "*" {
                let (inc, exc, mut w) = split_table_regex_safe(tbl_raw);
                warnings.append(&mut w);
                if has_top_level_pipe(&inc) {
                    warnings.push(format!(
                        "源表正则 `{}` 含未加最外层括号的 `|`，导入后请通过「映射预览」核对匹配表数量",
                        tbl_raw
                    ));
                }
                for db in dbs {
                    database_rules.push(DatabaseTableRule {
                        data_source_id: None,
                        database: db.to_string(),
                        table_regex: inc.clone(),
                        exclude_table_regex: exc.clone(),
                    });
                }
            } else {
                let tbls: Vec<&str> = tbl_raw
                    .split(',')
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .collect();
                for tbl in &tbls {
                    if let Some((d, t)) = tbl.split_once('.') {
                        selected_tables.push(SelectedTableRef {
                            data_source_id: None,
                            database: d.trim().to_string(),
                            table: t.trim().to_string(),
                        });
                    } else {
                        for db in &dbs {
                            selected_tables.push(SelectedTableRef {
                                data_source_id: None,
                                database: (*db).to_string(),
                                table: (*tbl).to_string(),
                            });
                        }
                    }
                }
            }
        }
    }

    // Also inspect TaskMapping.DatabaseMappings / TableMappings for target overrides
    if let Some(tm) = task_mapping {
        if let Some(tmaps) = tm.get("TableMappings").and_then(|v| v.as_array()) {
            for m in tmaps {
                let sdb = str_field(m, &["SourceDatabase", "SourceDb", "sourceDb"]).unwrap_or("");
                let stbl = str_field(m, &["SourceTable", "sourceTable"]).unwrap_or("");
                let tdb = str_field(m, &["TargetDatabase", "SinkDb", "targetDb"]).map(ToString::to_string);
                let ttbl = str_field(m, &["TargetTable", "SinkTable", "targetTable"]).map(ToString::to_string);
                if let Some(ref td) = tdb {
                    target_dbs_seen.insert(td.clone());
                }
                if !sdb.is_empty() && !stbl.is_empty() {
                    if selected_tables.is_empty() && database_rules.is_empty() {
                        selected_tables.push(SelectedTableRef {
                            data_source_id: None,
                            database: sdb.to_string(),
                            table: stbl.to_string(),
                        });
                    }
                    if tdb.is_some() || ttbl.is_some() {
                        table_overrides.push(TableMappingOverride {
                            source_db: sdb.to_string(),
                            source_table: stbl.to_string(),
                            target_db: tdb,
                            target_table: ttbl,
                            custom_primary_keys: Vec::new(),
                            column_type_overrides: BTreeMap::new(),
                            excluded_columns: Vec::new(),
                            buckets: None,
                            where_filter: None,
                            custom_sql: None,
                            custom_sql_pk_column: None,
                            field_mappings: Vec::new(),
                        });
                    }
                }
            }
        }
    }

    let scope_mode = if !selected_tables.is_empty() && database_rules.is_empty() {
        TableScopeMode::SelectedTables
    } else if !database_rules.is_empty() {
        TableScopeMode::SelectedDatabases
    } else {
        warnings.push("未能从 WeData 接口提取明确的库表范围，已默认设置为「按库正则（待补充）」，导入后请检查源表配置".to_string());
        TableScopeMode::SelectedDatabases
    };

    // Target DB / table match strategy
    let out_db = output_cfg
        .get("databaseName")
        .or_else(|| output_cfg.get("dbName"))
        .or_else(|| output_cfg.get("database"))
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    let out_tbl_tpl = output_cfg
        .get("tableName")
        .or_else(|| output_cfg.get("tableNameTemplate"))
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());

    let (db_match_strategy, custom_db_name) = if let Some(odb) = out_db {
        (NameMatchStrategy::Custom, Some(odb))
    } else if target_dbs_seen.len() == 1 {
        (
            NameMatchStrategy::Custom,
            target_dbs_seen.into_iter().next(),
        )
    } else {
        (NameMatchStrategy::SameAsSource, None)
    };
    let (table_match_strategy, custom_table_template) = match out_tbl_tpl {
        Some(tpl) if tpl != "${table_name}" && tpl != "${TABLE_NAME}" => {
            (NameMatchStrategy::Custom, Some(tpl))
        }
        _ => (NameMatchStrategy::SameAsSource, None),
    };

    // Advanced params: parse WeData multiline `Properties` & convert `multi-table-key-columns` (`db.tbl#col` -> `db.tbl:col`)
    let mut src_adv = BTreeMap::new();
    let mut tgt_adv = BTreeMap::new();
    let mut rt_adv = BTreeMap::new();
    let mut absorb_prop = |k: &str, v: &str, default_bucket: &str| {
        if k == "multi-table-key-columns"
            || k == "scan.incremental.snapshot.chunk.multi-table-key-columns"
        {
            tgt_adv.insert(k.to_string(), v.replace('#', ":"));
        } else if k.starts_with("scan.")
            || k.starts_with("debezium.")
            || k.starts_with("split-key.")
            || k.starts_with("chunk-key.")
            || k.starts_with("connect.")
            || k == "use.default.chunk-strategy"
            || k == "heartbeat.interval.ms"
            || k == "server-id"
        {
            src_adv.insert(k.to_string(), v.to_string());
        } else if k.starts_with("sink.") || k.starts_with("doris.") {
            tgt_adv.insert(k.to_string(), v.to_string());
        } else if k.starts_with("execution.") || k.starts_with("table.exec.") {
            rt_adv.insert(k.to_string(), v.to_string());
        } else if default_bucket == "source" {
            src_adv.insert(k.to_string(), v.to_string());
        } else if default_bucket == "target" {
            tgt_adv.insert(k.to_string(), v.to_string());
        }
    };
    if let Some(props) = input_cfg.get("Properties") {
        for (k, v) in parse_properties_lines(props) {
            absorb_prop(&k, &v, "source");
        }
    }
    if let Some(props) = output_cfg.get("Properties") {
        for (k, v) in parse_properties_lines(props) {
            absorb_prop(&k, &v, "target");
        }
    }
    if let Some(props) = task_cfg.get("Properties") {
        for (k, v) in parse_properties_lines(props) {
            absorb_prop(&k, &v, "runtime");
        }
    }
    for (k, v) in &input_cfg {
        if k.starts_with("scan.")
            || k.starts_with("debezium.")
            || k.starts_with("split-key.")
            || k.starts_with("connect.")
            || k == "heartbeat.interval.ms"
            || k == "use.default.chunk-strategy"
        {
            absorb_prop(k, v, "source");
        }
    }
    for (k, v) in output_cfg.iter().chain(task_ext.iter()) {
        if k == "multi-table-key-columns"
            || k.starts_with("sink.")
            || k.starts_with("doris.")
            || k.starts_with("execution.")
            || k.starts_with("table.exec.")
        {
            absorb_prop(k, v, "target");
        }
    }

    // System metadata (`processing_time_wedata_di`): enabled by default unless explicitly turned off
    let enable_meta = output_cfg
        .get("TableMetaEnable")
        .or_else(|| output_cfg.get("enableProcessingTime"))
        .or_else(|| task_cfg.get("enableProcessingTime"))
        .map(|v| v.eq_ignore_ascii_case("true") || v == "1")
        .unwrap_or(true);
    let mut system_metadata = SystemMetadataConfig::default();
    system_metadata.enabled = enable_meta;
    system_metadata.include_processing_time = enable_meta;
    if let Some(col_name) = output_cfg
        .get("processingTimeColumn")
        .filter(|s| !s.trim().is_empty())
    {
        system_metadata.processing_time_column = col_name.clone();
    } else if let Some(meta_cols_raw) = output_cfg.get("TableMetaColumn") {
        if let Ok(arr) = serde_json::from_str::<Vec<Value>>(meta_cols_raw) {
            if let Some(first_name) = arr.first().and_then(|v| v.get("name")).and_then(|n| n.as_str()) {
                if !first_name.trim().is_empty() {
                    system_metadata.processing_time_column = first_name.trim().to_string();
                }
            }
        }
    }

    // Reconcile config (ValidateSchedulePeriod / ValidateSourceFilter / ValidateSinkFilter)
    let mut reconcile_cfg = ReconcileConfig::default();
    if let Some(period_mins) = task_cfg
        .get("ValidateSchedulePeriod")
        .and_then(|s| s.trim().parse::<u32>().ok())
        .filter(|&m| m >= 5)
    {
        reconcile_cfg.enabled = true;
        reconcile_cfg.schedule_interval_mins = Some(period_mins.min(10_080));
    }
    if let Some(sf) = task_cfg
        .get("ValidateSourceFilter")
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
    {
        reconcile_cfg.source_filter = Some(sf);
    }
    if let Some(tf) = task_cfg
        .get("ValidateSinkFilter")
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
    {
        reconcile_cfg.target_filter = Some(tf);
    }

    // Runtime dirty limit & column mismatch policy
    let max_dirty_rows = task_cfg
        .get("TolerateDirtyData")
        .and_then(|s| s.trim().parse::<u64>().ok())
        .unwrap_or(0);
    let col_not_match = match task_cfg
        .get("ColumnNotMatch")
        .map(|s| s.trim().to_ascii_lowercase())
        .as_deref()
    {
        Some("ignore") | Some("skip") => ColumnNotMatchPolicy::Ignore,
        _ => ColumnNotMatchPolicy::Stop,
    };

    // DDL policy
    let mut ddl_policy = DdlPolicyConfig::default();
    if let Some(v) = task_cfg.get("ddlAddColumn").or_else(|| output_cfg.get("addColumnPolicy")) {
        ddl_policy.add_column = parse_wedata_ddl_action(v);
    }
    if let Some(v) = task_cfg.get("ddlDropColumn").or_else(|| output_cfg.get("dropColumnPolicy")) {
        ddl_policy.drop_column = parse_wedata_ddl_action(v);
    }
    if let Some(v) = task_cfg.get("ddlDropTable") {
        ddl_policy.drop_table = parse_wedata_ddl_action(v);
    }
    if let Some(v) = task_cfg.get("ddlTruncateTable") {
        ddl_policy.truncate_table = parse_wedata_ddl_action(v);
    }
    ddl_policy.error_policy = DdlErrorPolicy::AllError;

    // DML filter ops
    let mut filtered_ops = Vec::new();
    if input_cfg
        .get("ignoreDelete")
        .or_else(|| output_cfg.get("ignoreDelete"))
        .is_some_and(|v| v.eq_ignore_ascii_case("true") || v == "1")
    {
        filtered_ops.push(DmlOp::Delete);
    }

    let cur_pos = hint
        .and_then(|h| h.current_sync_position.as_deref())
        .or_else(|| str_field(task_info, &["CurrentSyncPosition", "SyncPosition"]));
    let (read_mode, startup_position, cutover_summary) =
        resolve_realtime_cutover(cur_pos, &opts.cutover, &mut warnings);

    let parallelism = task_cfg
        .get("parallelism")
        .or_else(|| task_ext.get("parallelism"))
        .and_then(|s| s.parse::<u32>().ok())
        .unwrap_or(2);

    let rt_cfg = RealtimeTaskConfig {
        task_type: task_type_enum,
        source: RealtimeSourceConfig {
            engine_type: parse_engine_enum(&eff_src_eng),
            data_source_id: mapped_src_ds_id.unwrap_or(0),
            extra_data_source_ids: Vec::new(),
            scope_mode,
            database_rules: database_rules.clone(),
            selected_tables: selected_tables.clone(),
            read_mode,
            startup_position,
            consistency: ConsistencySemantics::AtLeastOnce,
            filtered_ops,
            timezone: "Asia/Shanghai".to_string(),
            sync_ghost_temp_tables: false,
            snapshot_fetch_size: 10_000,
            doris_incremental: None,
            advanced_params: src_adv,
        },
        target: RealtimeTargetConfig {
            engine_type: parse_engine_enum(&eff_tgt_eng),
            data_source_id: mapped_tgt_ds_id.unwrap_or(0),
            write_mode: WriteMode::Upsert,
            db_match_strategy,
            custom_db_name,
            table_match_strategy,
            custom_table_template,
            case_strategy: CaseStrategy::KeepSource,
            system_metadata,
            table_overrides,
            field_mappings: Vec::new(),
            advanced_params: tgt_adv,
        },
        reconcile: reconcile_cfg,
        runtime: {
            let mut rt = build_default_realtime_runtime(parallelism, ddl_policy, rt_adv);
            rt.max_dirty_rows = max_dirty_rows;
            rt.column_not_match_policy = col_not_match;
            rt
        },
    };

    let table_count_hint = if !selected_tables.is_empty() {
        selected_tables.len()
    } else {
        database_rules.len()
    };

    let can_import = errors.is_empty();
    ConvertedTaskPreview {
        external_id: ext_id,
        external_name: ext_name,
        provider: MigrationProvider::TencentWedata.as_str().to_string(),
        name: final_name,
        description,
        sync_mode: "realtime".to_string(),
        task_type: match task_type_enum {
            TaskType::SingleTable => "single_table",
            TaskType::Sharding => "sharding",
            TaskType::WholeDb => "whole_db",
        }
        .to_string(),
        source_engine: eff_src_eng,
        target_engine: eff_tgt_eng,
        source_ds_id: mapped_src_ds_id,
        target_ds_id: mapped_tgt_ds_id,
        source_external_ds_id: src_ext_ds_id,
        source_external_ds_name: hint.and_then(|h| h.source_ds_name.clone()),
        target_external_ds_id: tgt_ext_ds_id,
        target_external_ds_name: hint.and_then(|h| h.target_ds_name.clone()),
        resource_group_id: opts.resource_group_id,
        config: serde_json::to_value(rt_cfg).unwrap_or_else(|_| json!({})),
        schedule: None,
        warnings,
        errors,
        can_import,
        cutover_summary,
        table_count_hint,
        field_mapping_count: 0,
        name_exists_locally,
    }
}

#[allow(clippy::too_many_arguments)]
fn build_wedata_offline_preview(
    ext_id: &str,
    ext_name: &str,
    final_name: String,
    description: String,
    eff_src_eng: &str,
    eff_tgt_eng: &str,
    mapped_src_ds_id: Option<i64>,
    mapped_tgt_ds_id: Option<i64>,
    src_ext_ds_id: Option<String>,
    tgt_ext_ds_id: Option<String>,
    hint: Option<&ExternalTaskSummary>,
    input_cfg: &HashMap<String, String>,
    output_cfg: &HashMap<String, String>,
    task_cfg: &HashMap<String, String>,
    output_node: Option<&Value>,
    output_node_detail: Option<&Value>,
    schedule_detail: Option<&Value>,
    opts: &ConversionOptions,
    name_exists_locally: bool,
    mut warnings: Vec<String>,
    errors: Vec<String>,
) -> ConvertedTaskPreview {
    let src_db = input_cfg
        .get("databaseName")
        .or_else(|| input_cfg.get("dbName"))
        .or_else(|| input_cfg.get("database"))
        .cloned()
        .unwrap_or_default();
    let src_tbl = input_cfg
        .get("tableName")
        .or_else(|| input_cfg.get("table"))
        .cloned()
        .unwrap_or_default();
    let tgt_db = output_cfg
        .get("databaseName")
        .or_else(|| output_cfg.get("dbName"))
        .or_else(|| output_cfg.get("database"))
        .cloned()
        .unwrap_or_else(|| src_db.clone());
    let tgt_tbl = output_cfg
        .get("tableName")
        .or_else(|| output_cfg.get("table"))
        .cloned()
        .unwrap_or_else(|| src_tbl.clone());

    if src_tbl.is_empty() {
        warnings.push("未识别到离线源表名，导入草稿后请在向导中补全源库表".to_string());
    }

    // Parse SchemaMappings from DescribeIntegrationNode(OUTPUT) or inline output_node
    let mut field_mappings: Vec<FieldMappingItem> = Vec::new();
    let node_mapping = output_node_detail
        .and_then(|d| d.get("NodeInfo").unwrap_or(d).get("NodeMapping"))
        .or_else(|| output_node.and_then(|n| n.get("NodeMapping")));
    if let Some(smaps) = node_mapping
        .and_then(|m| m.get("SchemaMappings"))
        .and_then(|v| v.as_array())
    {
        for sm in smaps {
            let src_col = str_field(sm, &["SourceSchemaId", "SourceName", "sourceColumn"])
                .map(ToString::to_string);
            let tgt_col = str_field(sm, &["SinkSchemaId", "TargetName", "targetColumn"])
                .unwrap_or("")
                .to_string();
            if !tgt_col.is_empty() {
                field_mappings.push(FieldMappingItem {
                    source_column: src_col,
                    source_type: None,
                    constant_expr: None,
                    target_column: tgt_col,
                    target_type: None,
                    transform: None,
                });
            }
        }
    }

    let where_clause = input_cfg
        .get("where")
        .or_else(|| input_cfg.get("whereClause"))
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    let split_pk = input_cfg
        .get("splitPk")
        .or_else(|| input_cfg.get("splitColumn"))
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    let mut pre_sql = output_cfg
        .get("preSql")
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    let post_sql = output_cfg
        .get("postSql")
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    let swap_table_enabled = output_cfg
        .get("swapTable")
        .map(|s| s.eq_ignore_ascii_case("true") || s == "1")
        .unwrap_or(false);
    let mut tgt_adv = BTreeMap::new();
    if swap_table_enabled {
        tgt_adv.insert("sink.atomic-swap".to_string(), "true".to_string());
    }
    if let Some(hp) = output_cfg.get("highParam") {
        for (k, v) in parse_properties_lines(hp) {
            if k.eq_ignore_ascii_case("autoPartitionOverwriteMode") {
                tgt_adv.insert("autoPartitionOverwriteMode".to_string(), v.to_ascii_lowercase());
            } else {
                tgt_adv.insert(k, v);
            }
        }
    }
    let mut truncate_before_write = output_cfg
        .get("writeMode")
        .map(|s| s.to_ascii_lowercase().contains("truncate") || s.eq_ignore_ascii_case("overwrite"))
        .unwrap_or(false)
        || output_cfg
            .get("overwriteMode")
            .map(|s| s.eq_ignore_ascii_case("table"))
            .unwrap_or(false);
    let has_atomic_overwrite = swap_table_enabled
        || tgt_adv
            .get("autoPartitionOverwriteMode")
            .is_some_and(|v| v.eq_ignore_ascii_case("atomic"));
    if has_atomic_overwrite {
        if let Some(ref pre) = pre_sql {
            if is_single_target_truncate_sql_str(pre, &tgt_db, &tgt_tbl) {
                warnings.push(format!(
                    "已剥离与原子切换冲突的冗余 preSql（{}），改为启用原子切换覆写，防止同步期间清空线上原表",
                    pre
                ));
                pre_sql = None;
                truncate_before_write = true;
            }
        }
    }
    let write_mode = match output_cfg
        .get("writeMode")
        .map(|s| s.to_ascii_lowercase())
        .as_deref()
    {
        Some("replace") => WriteMode::Replace,
        Some("upsert") | Some("update") => WriteMode::Upsert,
        _ => WriteMode::Append,
    };
    let concurrency = task_cfg
        .get("channel")
        .or_else(|| task_cfg.get("parallelism"))
        .and_then(|s| s.parse::<u32>().ok())
        .unwrap_or(2)
        .clamp(1, 32);

    let cron_expr = schedule_detail.and_then(|d| {
        str_field(
            d.get("Data").unwrap_or(d),
            &["CrontabExpression", "CronExpression"],
        )
    });
    let cycle_hint = schedule_detail
        .and_then(|d| str_field(d.get("Data").unwrap_or(d), &["CycleType"]));
    let schedule = build_offline_schedule(cron_expr, cycle_hint, &mut warnings);
    let sched_val = serde_json::to_value(&schedule).unwrap_or_else(|_| json!({}));

    let mut channel = OfflineChannelConfig::default();
    channel.concurrency = concurrency;

    let off_cfg = OfflineTaskConfig {
        source: OfflineSourceConfig {
            engine_type: parse_engine_enum(eff_src_eng),
            data_source_id: mapped_src_ds_id.unwrap_or(0),
            database: src_db,
            table: src_tbl.clone(),
            split_pk,
            split_factor: None,
            where_clause,
            row_filter: None,
            custom_sql: None,
            mandatory_encoding: None,
            advanced_params: BTreeMap::new(),
        },
        target: OfflineTargetConfig {
            engine_type: parse_engine_enum(eff_tgt_eng),
            data_source_id: mapped_tgt_ds_id.unwrap_or(0),
            write_target_mode: "single_table".to_string(),
            database: tgt_db,
            table: tgt_tbl,
            truncate_before_write,
            write_mode,
            batch_size: 2048,
            pre_sql,
            post_sql,
            auto_create_table: false,
            empty_as_null: false,
            advanced_params: tgt_adv,
        },
        field_mappings: field_mappings.clone(),
        schedule_params: BTreeMap::new(),
        channel,
        reconcile: ReconcileConfig::default(),
        schedule,
    };

    let can_import = errors.is_empty();
    ConvertedTaskPreview {
        external_id: ext_id.to_string(),
        external_name: ext_name.to_string(),
        provider: MigrationProvider::TencentWedata.as_str().to_string(),
        name: final_name,
        description,
        sync_mode: "offline".to_string(),
        task_type: "single_table".to_string(),
        source_engine: eff_src_eng.to_string(),
        target_engine: eff_tgt_eng.to_string(),
        source_ds_id: mapped_src_ds_id,
        target_ds_id: mapped_tgt_ds_id,
        source_external_ds_id: src_ext_ds_id,
        source_external_ds_name: hint.and_then(|h| h.source_ds_name.clone()),
        target_external_ds_id: tgt_ext_ds_id,
        target_external_ds_name: hint.and_then(|h| h.target_ds_name.clone()),
        resource_group_id: opts.resource_group_id,
        config: serde_json::to_value(off_cfg).unwrap_or_else(|_| json!({})),
        schedule: Some(sched_val),
        warnings,
        errors,
        can_import,
        cutover_summary: json!({
            "mode": "offline_schedule",
            "label": "离线调度任务（草稿不自动触发，发布后按调度执行）",
        }),
        table_count_hint: usize::from(!src_tbl.is_empty()),
        field_mapping_count: field_mappings.len(),
        name_exists_locally,
    }
}

pub async fn preview_tasks(
    cfg: &MigrationConnectionConfig,
    external_ids: &[String],
    task_hints: &HashMap<String, ExternalTaskSummary>,
    opts: &ConversionOptions,
) -> Result<Vec<ConvertedTaskPreview>> {
    let project_id = require_project_id(cfg)?;
    let client = WeDataClient::from_config(cfg)?;
    let mut results = Vec::with_capacity(external_ids.len());

    for ext_id in external_ids {
        let hint = task_hints.get(ext_id);
        let detail_res = client
            .call_readonly(
                "DescribeIntegrationTask",
                json!({
                    "ProjectId": project_id,
                    "TaskId": ext_id,
                }),
            )
            .await;

        let detail = match detail_res {
            Ok(v) => v.get("TaskInfo").cloned().unwrap_or(v),
            Err(e) => {
                let mut err_map = Map::new();
                err_map.insert("TaskId".into(), json!(ext_id));
                let mut item = convert_wedata_task_detail(
                    &Value::Object(err_map),
                    None,
                    None,
                    hint,
                    opts,
                );
                item.errors.push(format!("拉取 WeData 任务详情失败: {}", e));
                item.can_import = false;
                results.push(item);
                continue;
            }
        };

        let is_offline = detail.get("TaskType").and_then(|v| v.as_i64()) == Some(202)
            || hint.is_some_and(|h| h.sync_mode == "offline");

        let mut output_node_detail = None;
        let mut schedule_detail = None;

        if is_offline {
            if let Some(out_node_id) = detail
                .get("Nodes")
                .and_then(|v| v.as_array())
                .and_then(|arr| {
                    arr.iter().find(|n| {
                        str_field(n, &["NodeType"])
                            .map(|s| s.eq_ignore_ascii_case("OUTPUT"))
                            .unwrap_or(false)
                    })
                })
                .and_then(|n| str_field(n, &["Id", "NodeId"]))
            {
                output_node_detail = client
                    .call_readonly(
                        "DescribeIntegrationNode",
                        json!({
                            "ProjectId": project_id,
                            "Id": out_node_id,
                            "TaskType": 202,
                        }),
                    )
                    .await
                    .ok();
            }
            schedule_detail = client
                .call_readonly(
                    "DescribeTaskDetail",
                    json!({
                        "ProjectId": project_id,
                        "TaskId": ext_id,
                    }),
                )
                .await
                .ok();
        }

        results.push(convert_wedata_task_detail(
            &detail,
            output_node_detail.as_ref(),
            schedule_detail.as_ref(),
            hint,
            opts,
        ));
    }

    Ok(results)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::services::migration::{CutoverOptions, LocalDataSourceInfo};

    #[test]
    fn tc3_signature_format_is_valid() {
        let auth = build_tc3_authorization(
            "AKIDtest1234",
            "SecretKey5678",
            "wedata.tencentcloudapi.com",
            "wedata",
            "DescribeIntegrationTasks",
            r#"{"ProjectId":"p1"}"#,
            1733788800,
        )
        .unwrap();
        assert!(auth.starts_with(
            "TC3-HMAC-SHA256 Credential=AKIDtest1234/2024-12-10/wedata/tc3_request, SignedHeaders=content-type;host;x-tc-action, Signature="
        ));
        let sig = auth.rsplit("Signature=").next().unwrap();
        assert_eq!(sig.len(), 64);
    }

    #[test]
    fn wedata_realtime_conversion_produces_valid_protocol_config() {
        let mut ds_map = HashMap::new();
        ds_map.insert("101".to_string(), 1);
        ds_map.insert("202".to_string(), 2);

        let mut local_by_id = HashMap::new();
        local_by_id.insert(
            1,
            LocalDataSourceInfo {
                id: 1,
                name: "prod_mysql".into(),
                engine_type: "mysql".into(),
                allowed_role: "source_only".into(),
                host: "10.0.0.1".into(),
                port: 3306,
                database_name: "orders".into(),
            },
        );
        local_by_id.insert(
            2,
            LocalDataSourceInfo {
                id: 2,
                name: "prod_doris".into(),
                engine_type: "doris".into(),
                allowed_role: "target_only".into(),
                host: "10.0.0.2".into(),
                port: 9030,
                database_name: "ods_orders".into(),
            },
        );

        let detail = json!({
            "TaskId": "wd-task-001",
            "TaskName": "订单库实时同步",
            "TaskType": 201,
            "SyncType": 1,
            "Nodes": [
                {
                    "NodeType": "INPUT",
                    "DatasourceId": "101",
                    "DataSourceType": "TDSQL_C_MYSQL",
                    "Config": [
                        { "Name": "databaseName", "Value": "orders_db" },
                        { "Name": "tableName", "Value": "(?!(tmp_log|bak_orders)$).*" }
                    ]
                },
                {
                    "NodeType": "OUTPUT",
                    "DatasourceId": "202",
                    "DataSourceType": "TCHOUSE_D",
                    "Config": [
                        { "Name": "databaseName", "Value": "ods_orders" },
                        { "Name": "multi-table-key-columns", "Value": "orders_db.t_order#id" },
                        { "Name": "enableProcessingTime", "Value": "true" }
                    ]
                }
            ]
        });

        let hint = ExternalTaskSummary {
            external_id: "wd-task-001".into(),
            name: "订单库实时同步".into(),
            provider: "tencent_wedata".into(),
            sync_mode: "realtime".into(),
            task_type: "whole_db".into(),
            raw_task_type: "whole_db".into(),
            source_engine: Some("mysql".into()),
            target_engine: Some("doris".into()),
            source_raw_type: "TDSQL_C_MYSQL".into(),
            target_raw_type: "TCHOUSE_D".into(),
            source_ds_id: Some("101".into()),
            source_ds_name: Some("prod_mysql".into()),
            target_ds_id: Some("202".into()),
            target_ds_name: Some("prod_doris".into()),
            status: "running".into(),
            owner: None,
            create_time: None,
            update_time: None,
            current_sync_position: Some("2026-12-10 08:00:00".into()),
            business_latency_ms: Some(1200),
            description: None,
        };

        let opts = ConversionOptions {
            ds_mapping: ds_map,
            local_ds_by_id: local_by_id,
            cutover: CutoverOptions {
                mode: "from_sync_position".into(),
                backtrack_minutes: 5,
                custom_timestamp_ms: None,
            },
            resource_group_id: Some(1),
            name_prefix: "".into(),
            name_suffix: "".into(),
            existing_task_names: HashSet::new(),
        };

        let preview = convert_wedata_task_detail(&detail, None, None, Some(&hint), &opts);
        assert!(preview.can_import, "errors: {:?}", preview.errors);
        assert_eq!(preview.source_ds_id, Some(1));
        assert_eq!(preview.target_ds_id, Some(2));
        // Validate strict protocol round-trip!
        let parsed: RealtimeTaskConfig = serde_json::from_value(preview.config.clone()).unwrap();
        assert_eq!(parsed.source.database_rules.len(), 1);
        assert_eq!(parsed.source.database_rules[0].database, "orders_db");
        assert_eq!(
            parsed.source.database_rules[0].exclude_table_regex.as_deref(),
            Some("tmp_log|bak_orders")
        );
        assert_eq!(
            parsed.target.advanced_params.get("multi-table-key-columns").map(String::as_str),
            Some("orders_db.t_order:id")
        );
        assert!(parsed.target.system_metadata.enabled);
        assert_eq!(parsed.source.startup_position.mode, rustcdc_protocol::StartupMode::Timestamp);
    }
}
