//! Alibaba Cloud DataWorks Data Integration (DI) read-only migration adapter.
//!
//! - Auth: Pure-Rust `ACS3-HMAC-SHA256` via `aliyun_acs3` (`dataworks.{region}.aliyuncs.com`,
//!   API version `2024-05-18`).
//! - Strictly read-only action allowlist:
//!   `ListProjects`, `ListDataSources`, `ListDIJobs`, `GetDIJob`.
//! - Supports both realtime (`FullAndRealtimeIncremental` / `RealtimeIncremental`) and
//!   offline (`Full` / `Offline` / `OfflineIncremental`) Data Integration tasks.

use super::{
    aliyun_acs3::AliyunAcs3Client, apply_name_affixes, build_default_realtime_runtime,
    build_offline_schedule, fold_selected_tables_into_db_rules, map_external_engine,
    parse_host_port_from_url, resolve_mapped_ds, resolve_realtime_cutover, split_table_regex_safe,
    validate_cloud_endpoint, validate_cloud_region, ConversionOptions, ConvertedTaskPreview,
    DiscoverInventoryResult, ExternalDataSource, ExternalProject, ExternalTaskSummary,
    MigrationConnectionConfig, MigrationProvider, TestConnectionResult,
};
use anyhow::{anyhow, Result};
use futures::stream::{self, StreamExt};
use regex::Regex;
use rustcdc_protocol::{
    CaseStrategy, ConsistencySemantics, DatabaseTableRule, DdlAction, DdlErrorPolicy,
    DdlPolicyConfig, EngineType, FieldMappingItem, NameMatchStrategy, OfflineChannelConfig,
    OfflineSourceConfig, OfflineTargetConfig, OfflineTaskConfig, RealtimeSourceConfig,
    RealtimeTargetConfig, RealtimeTaskConfig, ReconcileConfig, SelectedTableRef,
    SystemMetadataConfig, TableMappingOverride, TableScopeMode, TaskType, WriteMode,
};
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap, HashSet};

const DATAWORKS_VERSION: &str = "2024-05-18";

const ALLOWED_ACTIONS: &[&str] = &[
    "ListProjects",
    "ListDataSources",
    "ListDIJobs",
    "GetDIJob",
];

fn build_client(cfg: &MigrationConnectionConfig) -> Result<(AliyunAcs3Client, String)> {
    let raw_region = if cfg.region.trim().is_empty() {
        MigrationProvider::AliyunDataworks.default_region()
    } else {
        cfg.region.as_str()
    };
    let region = validate_cloud_region(raw_region)?;
    let default_host = MigrationProvider::AliyunDataworks.default_host(&region);
    let (host, scheme) = validate_cloud_endpoint(
        cfg.endpoint.as_deref(),
        &default_host,
        MigrationProvider::AliyunDataworks.allowed_endpoint_suffixes(),
    )?;
    let client = AliyunAcs3Client::new(
        host,
        scheme,
        DATAWORKS_VERSION,
        &cfg.credentials.access_key_id,
        &cfg.credentials.access_key_secret,
        cfg.credentials.security_token.as_deref(),
        ALLOWED_ACTIONS,
    )?;
    Ok((client, region))
}

fn merge_dataworks_datasource(
    ext_datasources: &mut Vec<ExternalDataSource>,
    index_by_id: &mut HashMap<String, usize>,
    ds: ExternalDataSource,
) {
    let new_is_prod = ds
        .env_hint
        .as_deref()
        .is_some_and(|e| e.trim().eq_ignore_ascii_case("Prod"));
    if let Some(&idx) = index_by_id.get(&ds.external_id) {
        let existing_is_prod = ext_datasources[idx]
            .env_hint
            .as_deref()
            .is_some_and(|e| e.trim().eq_ignore_ascii_case("Prod"));
        if new_is_prod && !existing_is_prod {
            ext_datasources[idx] = ds;
        }
    } else {
        index_by_id.insert(ds.external_id.clone(), ext_datasources.len());
        ext_datasources.push(ds);
    }
}

fn parse_schedule_parameters(raw: &str) -> BTreeMap<String, String> {
    let mut params = BTreeMap::new();
    let mut tokens: Vec<String> = Vec::new();
    let mut cur = String::new();
    let mut depth: usize = 0;
    let mut quote: Option<char> = None;
    let mut escaped = false;

    for ch in raw.chars() {
        if escaped {
            cur.push(ch);
            escaped = false;
            continue;
        }
        if let Some(q) = quote {
            if ch == '\\' {
                escaped = true;
            } else if ch == q {
                quote = None;
            }
            cur.push(ch);
            continue;
        }
        match ch {
            '\'' | '"' => {
                quote = Some(ch);
                cur.push(ch);
            }
            '(' | '[' | '{' => {
                depth += 1;
                cur.push(ch);
            }
            ')' | ']' | '}' => {
                depth = depth.saturating_sub(1);
                cur.push(ch);
            }
            c if depth == 0 && (c.is_whitespace() || c == ';') => {
                let t = cur.trim();
                if !t.is_empty() {
                    tokens.push(t.to_string());
                }
                cur.clear();
            }
            _ => cur.push(ch),
        }
    }
    let tail = cur.trim();
    if !tail.is_empty() {
        tokens.push(tail.to_string());
    }

    for t in tokens {
        if let Some((k, v)) = t.split_once('=') {
            let key = k.trim();
            let val = v.trim();
            if !key.is_empty() {
                params.insert(key.to_string(), val.to_string());
            }
        }
    }
    params
}

fn is_standard_processing_time_expr(expr: &str) -> bool {
    let norm = expr.trim().to_ascii_uppercase();
    matches!(
        norm.as_str(),
        "NOW()"
            | "CURRENT_TIMESTAMP"
            | "CURRENT_TIMESTAMP()"
            | "LOCALTIMESTAMP"
            | "LOCALTIMESTAMP()"
            | "PROCTIME()"
            | "SYSDATE"
            | "SYSDATE()"
            | "${PROCESSING_TIME}"
            | "${SYSTEM.CURRENT_TIME}"
    )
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

fn extract_array(resp: &Value, paths: &[&[&str]]) -> Vec<Value> {
    for path in paths {
        let mut cur = resp;
        let mut ok = true;
        for seg in *path {
            if let Some(next) = cur.get(*seg) {
                cur = next;
            } else {
                ok = false;
                break;
            }
        }
        if ok {
            if let Some(arr) = cur.as_array() {
                return arr.clone();
            }
        }
    }
    Vec::new()
}

fn parse_dataworks_projects(resp: &Value) -> Vec<ExternalProject> {
    let rows = extract_array(
        resp,
        &[
            &["PagingInfo", "Projects"],
            &["Data", "Projects"],
            &["Projects"],
        ],
    );
    rows.into_iter()
        .filter_map(|p| {
            let id = val_as_string(p.get("Id").or_else(|| p.get("ProjectId")))?;
            let name = str_field(&p, &["Name", "ProjectIdentifier"])
                .unwrap_or(&id)
                .to_string();
            let display_name = str_field(&p, &["DisplayName", "ProjectName"])
                .unwrap_or(&name)
                .to_string();
            Some(ExternalProject {
                id,
                name,
                display_name,
                status: str_field(&p, &["Status"]).map(ToString::to_string),
                description: str_field(&p, &["Description"]).map(ToString::to_string),
            })
        })
        .collect()
}

fn parse_dataworks_datasource(item: &Value) -> Option<ExternalDataSource> {
    let name = str_field(item, &["Name", "DataSourceName"])
        .map(ToString::to_string)
        .or_else(|| val_as_string(item.get("Id")))?;
    let ext_id = format!("dw:{}", name);
    let raw_type = str_field(item, &["Type", "DataSourceType"])
        .unwrap_or("")
        .to_string();
    let engine_type = map_external_engine(&raw_type).map(ToString::to_string);

    let mut host: Option<String> = None;
    let mut port: Option<i64> = None;
    let mut database: Option<String> = None;

    // DataWorks 2024-05-18 stores ConnectionProperties inside DataSourceInfo.ConnectionProperties or ConnectionProperties
    let conn_props = item
        .get("ConnectionProperties")
        .or_else(|| {
            item.get("DataSourceInfo")
                .and_then(|d| d.get("ConnectionProperties"))
        });

    let conn_obj: Option<Value> = match conn_props {
        Some(Value::Object(_)) => conn_props.cloned(),
        Some(Value::String(s)) => serde_json::from_str::<Value>(s).ok(),
        _ => None,
    };
    if let Some(ref c) = conn_obj {
        if let Some(url) = str_field(
            c,
            &[
                "jdbcUrl",
                "url",
                "address",
                "endpoint",
                "bootstrapServers",
                "feLoadUrl",
                "loadUrl",
            ],
        ) {
            let (h, p, d) = parse_host_port_from_url(url);
            host = host.or(h);
            port = port.or(p);
            database = database.or(d);
        }
        if host.is_none() {
            host = str_field(c, &["host", "ip", "instanceId", "endPoint"]).map(ToString::to_string);
        }
        if port.is_none() {
            port = c
                .get("port")
                .and_then(|v| v.as_i64().or_else(|| v.as_str().and_then(|s| s.parse().ok())));
        }
        if database.is_none() {
            database = str_field(c, &["database", "dbName", "schema"]).map(ToString::to_string);
        }
    }

    let env_hint = str_field(item, &["EnvType", "Description"]).map(ToString::to_string);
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

fn classify_dataworks_migration_type(raw: &str) -> (&'static str, &'static str) {
    let low = raw.trim().to_ascii_lowercase();
    if low.contains("realtime") || low.contains("stream") || low.contains("cdc") {
        ("realtime", "whole_db")
    } else if low.contains("offline") || low.contains("full") || low.contains("batch") {
        ("offline", "single_table")
    } else {
        ("realtime", "whole_db")
    }
}

pub async fn test_connection(cfg: &MigrationConnectionConfig) -> Result<TestConnectionResult> {
    let (client, region) = build_client(cfg)?;
    let resp = client
        .call_readonly(
            "ListProjects",
            &[
                ("PageNumber".into(), "1".into()),
                ("PageSize".into(), "50".into()),
            ],
        )
        .await?;
    let projects = parse_dataworks_projects(&resp);

    let mut task_hint = None;
    let project_ref = cfg.project_ref.trim();
    if !project_ref.is_empty() {
        let jobs_resp = client
            .call_readonly(
                "ListDIJobs",
                &[
                    ("ProjectId".into(), project_ref.to_string()),
                    ("PageNumber".into(), "1".into()),
                    ("PageSize".into(), "1".into()),
                ],
            )
            .await?;
        let total = jobs_resp
            .get("PagingInfo")
            .and_then(|p| p.get("TotalCount"))
            .or_else(|| jobs_resp.get("Data").and_then(|d| d.get("TotalCount")))
            .and_then(|v| v.as_u64())
            .map(|n| n as usize);
        task_hint = total;
    }

    let msg = if let Some(cnt) = task_hint {
        format!(
            "阿里云 DataWorks 连接成功（区域 {}，工作空间 {} 发现 {} 个集成任务，共可见 {} 个工作空间）",
            region,
            project_ref,
            cnt,
            projects.len()
        )
    } else {
        format!(
            "阿里云 DataWorks 凭证验证成功（区域 {}，共发现 {} 个工作空间，请选择目标工作空间 ID）",
            region,
            projects.len()
        )
    };

    Ok(TestConnectionResult {
        ok: true,
        provider: MigrationProvider::AliyunDataworks.as_str().to_string(),
        message: msg,
        projects,
        task_count_hint: task_hint,
        datasource_count_hint: None,
    })
}

pub async fn discover_inventory(
    cfg: &MigrationConnectionConfig,
    sync_mode_filter: Option<&str>,
    keyword: Option<&str>,
    limit: usize,
) -> Result<DiscoverInventoryResult> {
    let project_id = cfg.project_ref.trim();
    if project_id.is_empty() {
        return Err(anyhow!(
            "请先选择或填写阿里云 DataWorks 工作空间 ID（ProjectId），可点击「测试连接并拉取工作空间」自动获取"
        ));
    }
    let (client, region) = build_client(cfg)?;
    let mut warnings = Vec::new();

    // 1. Fetch DataSources (prefer EnvType=Prod over Dev on dw:{name} collision; track raw fetched count)
    let mut ext_datasources: Vec<ExternalDataSource> = Vec::new();
    let mut ds_index_by_id: HashMap<String, usize> = HashMap::new();
    let mut page = 1i64;
    let mut fetched_ds: usize = 0;
    loop {
        let mut params = vec![
            ("ProjectId".into(), project_id.to_string()),
            ("PageNumber".into(), page.to_string()),
            ("PageSize".into(), "100".into()),
        ];
        if let Some(env_t) = cfg
            .extra
            .get("env_type")
            .and_then(|v| v.as_str())
            .filter(|s| !s.trim().is_empty())
        {
            params.push(("EnvType".into(), env_t.trim().to_string()));
        }
        match client.call_readonly("ListDataSources", &params).await {
            Ok(resp) => {
                let rows = extract_array(
                    &resp,
                    &[
                        &["PagingInfo", "DataSources"],
                        &["Data", "DataSources"],
                        &["DataSources"],
                    ],
                );
                let total = resp
                    .get("PagingInfo")
                    .and_then(|p| p.get("TotalCount"))
                    .or_else(|| resp.get("Data").and_then(|d| d.get("TotalCount")))
                    .and_then(|v| v.as_i64())
                    .unwrap_or(rows.len() as i64);
                let batch_len = rows.len();
                fetched_ds = fetched_ds.saturating_add(batch_len);
                for r in rows {
                    if let Some(ds) = parse_dataworks_datasource(&r) {
                        merge_dataworks_datasource(&mut ext_datasources, &mut ds_index_by_id, ds);
                    }
                }
                if batch_len == 0 || (fetched_ds as i64) >= total || page >= 15 {
                    break;
                }
                page += 1;
            }
            Err(e) => {
                warnings.push(format!("拉取 DataWorks 数据源列表失败（仍可手动映射）：{}", e));
                break;
            }
        }
    }

    // 2. Fetch DI Jobs
    let kw_lower = keyword
        .map(|s| s.trim().to_ascii_lowercase())
        .filter(|s| !s.is_empty());
    let mode_filter = sync_mode_filter
        .map(|s| s.trim().to_ascii_lowercase())
        .filter(|s| !s.is_empty() && s != "all");
    let cap = limit.clamp(1, 500);
    let mut tasks = Vec::new();
    let mut jpage = 1i64;
    let mut cloud_total: usize = 0;
    let mut fetched_jobs: usize = 0;
    let mut truncated = false;

    loop {
        if tasks.len() >= cap {
            truncated = true;
            break;
        }
        let mut params = vec![
            ("ProjectId".into(), project_id.to_string()),
            ("PageNumber".into(), jpage.to_string()),
            ("PageSize".into(), "100".into()),
        ];
        if let Some(kw) = keyword.map(str::trim).filter(|s| !s.is_empty()) {
            params.push(("JobName".into(), kw.to_string()));
        }
        let resp = client.call_readonly("ListDIJobs", &params).await?;
        let jobs = extract_array(
            &resp,
            &[
                &["PagingInfo", "DIJobs"],
                &["Data", "DIJobs"],
                &["DIJobs"],
            ],
        );
        let total = resp
            .get("PagingInfo")
            .and_then(|p| p.get("TotalCount"))
            .or_else(|| resp.get("Data").and_then(|d| d.get("TotalCount")))
            .and_then(|v| v.as_i64())
            .unwrap_or(jobs.len() as i64);
        if jpage == 1 && total > 0 {
            cloud_total = total as usize;
        }
        let batch_len = jobs.len();
        fetched_jobs = fetched_jobs.saturating_add(batch_len);

        for job in jobs {
            if tasks.len() >= cap {
                truncated = true;
                break;
            }
            let Some(jid) = val_as_string(job.get("Id").or_else(|| job.get("DIJobId"))) else {
                continue;
            };
            let name = str_field(&job, &["JobName", "Name"])
                .unwrap_or(&jid)
                .to_string();
            if let Some(ref kw) = kw_lower {
                if !name.to_ascii_lowercase().contains(kw)
                    && !jid.to_ascii_lowercase().contains(kw)
                {
                    continue;
                }
            }
            let raw_mig = str_field(&job, &["MigrationType"])
                .unwrap_or("FullAndRealtimeIncremental")
                .to_string();
            let (sync_mode, task_type) = classify_dataworks_migration_type(&raw_mig);
            if let Some(ref mf) = mode_filter {
                if sync_mode != mf {
                    continue;
                }
            }

            let src_raw = str_field(&job, &["SourceDataSourceType"])
                .unwrap_or("")
                .to_string();
            let tgt_raw = str_field(&job, &["DestinationDataSourceType"])
                .unwrap_or("")
                .to_string();
            let src_ds_name = str_field(&job, &["SourceDataSourceName"]).map(ToString::to_string);
            let tgt_ds_name =
                str_field(&job, &["DestinationDataSourceName"]).map(ToString::to_string);
            let src_ds_id = src_ds_name.as_ref().map(|n| format!("dw:{}", n));
            let tgt_ds_id = tgt_ds_name.as_ref().map(|n| format!("dw:{}", n));

            // Ensure referenced datasource appears in external_data_sources even if ListDataSources missed it
            if let (Some(ref sid), Some(ref sname)) = (&src_ds_id, &src_ds_name) {
                merge_dataworks_datasource(
                    &mut ext_datasources,
                    &mut ds_index_by_id,
                    ExternalDataSource {
                        external_id: sid.clone(),
                        name: sname.clone(),
                        raw_type: src_raw.clone(),
                        engine_type: map_external_engine(&src_raw).map(ToString::to_string),
                        host: None,
                        port: None,
                        database: None,
                        env_hint: None,
                        matched_local_ds_id: None,
                        matched_local_ds_name: None,
                        match_reason: None,
                    },
                );
            }
            if let (Some(ref tid), Some(ref tname)) = (&tgt_ds_id, &tgt_ds_name) {
                merge_dataworks_datasource(
                    &mut ext_datasources,
                    &mut ds_index_by_id,
                    ExternalDataSource {
                        external_id: tid.clone(),
                        name: tname.clone(),
                        raw_type: tgt_raw.clone(),
                        engine_type: map_external_engine(&tgt_raw).map(ToString::to_string),
                        host: None,
                        port: None,
                        database: None,
                        env_hint: None,
                        matched_local_ds_id: None,
                        matched_local_ds_name: None,
                        match_reason: None,
                    },
                );
            }

            tasks.push(ExternalTaskSummary {
                external_id: jid,
                name,
                provider: MigrationProvider::AliyunDataworks.as_str().to_string(),
                sync_mode: sync_mode.to_string(),
                task_type: task_type.to_string(),
                raw_task_type: raw_mig,
                source_engine: map_external_engine(&src_raw).map(ToString::to_string),
                target_engine: map_external_engine(&tgt_raw).map(ToString::to_string),
                source_raw_type: src_raw,
                target_raw_type: tgt_raw,
                source_ds_id: src_ds_id,
                source_ds_name: src_ds_name,
                target_ds_id: tgt_ds_id,
                target_ds_name: tgt_ds_name,
                status: str_field(&job, &["JobStatus", "Status"])
                    .unwrap_or("unknown")
                    .to_ascii_lowercase(),
                owner: str_field(&job, &["Owner", "Creator"]).map(ToString::to_string),
                create_time: val_as_string(job.get("CreateTime")),
                update_time: val_as_string(job.get("UpdateTime")),
                current_sync_position: None,
                business_latency_ms: None,
                description: str_field(&job, &["Description"]).map(ToString::to_string),
            });
        }

        let more_pages = batch_len > 0 && (fetched_jobs as i64) < total;
        if tasks.len() >= cap {
            if more_pages {
                truncated = true;
            }
            break;
        }
        if !more_pages || jpage >= 15 {
            if more_pages {
                truncated = true;
            }
            break;
        }
        jpage += 1;
    }

    if truncated || (mode_filter.is_none() && cloud_total > tasks.len()) {
        warnings.push(format!(
            "阿里云 DataWorks 存在更多集成任务（云端共 {} 个，当前受单次上限 {} 或分页限制仅展示 {} 个），建议输入关键词缩小范围",
            cloud_total.max(tasks.len()),
            cap,
            tasks.len()
        ));
    }

    let total_tasks = tasks.len();
    Ok(DiscoverInventoryResult {
        provider: MigrationProvider::AliyunDataworks.as_str().to_string(),
        region,
        project_ref: project_id.to_string(),
        tasks,
        external_data_sources: ext_datasources,
        total_tasks,
        warnings,
    })
}

fn parse_engine_enum(eng: &str) -> EngineType {
    serde_json::from_value(json!(eng)).unwrap_or(EngineType::Mysql)
}

fn parse_dw_ddl_action(raw: &str) -> DdlAction {
    match raw.trim().to_ascii_uppercase().as_str() {
        "NORMAL" | "SYNC" | "AUTO" | "APPLY" => DdlAction::AutoApply,
        "CRITICAL" | "ERROR" | "STOP" | "FAIL" => DdlAction::ErrorStop,
        _ => DdlAction::Ignore,
    }
}

/// Pure conversion function for an Alibaba Cloud DataWorks `GetDIJob` payload.
pub fn convert_dataworks_job_detail(
    job: &Value,
    hint: Option<&ExternalTaskSummary>,
    opts: &ConversionOptions,
) -> ConvertedTaskPreview {
    let ext_id = val_as_string(job.get("Id").or_else(|| job.get("DIJobId")))
        .or_else(|| hint.map(|h| h.external_id.clone()))
        .unwrap_or_default();
    let ext_name = str_field(job, &["JobName", "Name"])
        .map(ToString::to_string)
        .or_else(|| hint.map(|h| h.name.clone()))
        .unwrap_or_else(|| ext_id.clone());

    let raw_mig = str_field(job, &["MigrationType"])
        .or_else(|| hint.map(|h| h.raw_task_type.as_str()))
        .unwrap_or("FullAndRealtimeIncremental");
    let (sync_mode, _) = classify_dataworks_migration_type(raw_mig);

    let src_raw = str_field(job, &["SourceDataSourceType"])
        .or_else(|| hint.map(|h| h.source_raw_type.as_str()))
        .unwrap_or("");
    let tgt_raw = str_field(job, &["DestinationDataSourceType"])
        .or_else(|| hint.map(|h| h.target_raw_type.as_str()))
        .unwrap_or("");

    let src_ds_name = job
        .get("SourceDataSourceSettings")
        .and_then(|v| v.as_array())
        .and_then(|a| a.first())
        .and_then(|x| str_field(x, &["DataSourceName"]))
        .map(ToString::to_string)
        .or_else(|| hint.and_then(|h| h.source_ds_name.clone()));
    let tgt_ds_name = job
        .get("DestinationDataSourceSettings")
        .and_then(|v| v.as_array())
        .and_then(|a| a.first())
        .and_then(|x| str_field(x, &["DataSourceName"]))
        .map(ToString::to_string)
        .or_else(|| hint.and_then(|h| h.target_ds_name.clone()));
    let src_ext_ds_id = src_ds_name.as_ref().map(|n| format!("dw:{}", n));
    let tgt_ext_ds_id = tgt_ds_name.as_ref().map(|n| format!("dw:{}", n));

    let mut warnings = Vec::new();
    let mut errors = Vec::new();

    let src_eng_opt = map_external_engine(src_raw);
    let tgt_eng_opt = map_external_engine(tgt_raw);
    if src_eng_opt.is_none() {
        errors.push(format!("不支持的源端引擎类型 '{}'", src_raw));
    }
    if tgt_eng_opt.is_none() {
        errors.push(format!("不支持的目标端引擎类型 '{}'", tgt_raw));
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

    let desc_raw = str_field(job, &["Description"]).unwrap_or("");
    let description = if desc_raw.is_empty() {
        format!("[迁移自阿里云 DataWorks: {} (#{})]", ext_name, ext_id)
    } else {
        format!("{} [迁移自阿里云 DataWorks: #{}]", desc_raw, ext_id)
            .chars()
            .take(500)
            .collect()
    };

    // Collect RuleNames referenced by TableMappings so Rename rules bind per-mapping instead of globally clobbering
    let mut referenced_rule_names: HashSet<String> = HashSet::new();
    if let Some(tmaps) = job.get("TableMappings").and_then(|v| v.as_array()) {
        for tm in tmaps {
            if let Some(tr_refs) = tm.get("TransformationRules").and_then(|v| v.as_array()) {
                for tr in tr_refs {
                    if let Some(rn) = str_field(tr, &["RuleName"]) {
                        referenced_rule_names.insert(rn.to_string());
                    }
                }
            }
        }
    }

    // Parse TransformationRules (job-level) for case strategy, primary key overrides, rename templates, system metadata
    let mut case_strategy = CaseStrategy::KeepSource;
    let mut custom_db_name: Option<String> = None;
    let mut custom_table_template: Option<String> = None;
    let field_mappings: Vec<FieldMappingItem> = Vec::new();
    let mut system_metadata = SystemMetadataConfig::default();
    let mut defined_pks_by_rule: HashMap<String, Vec<String>> = HashMap::new();
    let mut rename_db_by_rule: HashMap<String, String> = HashMap::new();
    let mut rename_table_by_rule: HashMap<String, String> = HashMap::new();

    if let Some(trules) = job.get("TransformationRules").and_then(|v| v.as_array()) {
        for r in trules {
            let rname = str_field(r, &["RuleName"]).unwrap_or("").to_string();
            let action = str_field(r, &["RuleActionType"]).unwrap_or("");
            let target_type = str_field(r, &["RuleTargetType"]).unwrap_or("");
            let expr_str = str_field(r, &["RuleExpression"]).unwrap_or("");
            let expr_json: Value = serde_json::from_str(expr_str).unwrap_or(Value::Null);
            let is_bound = !rname.is_empty() && referenced_rule_names.contains(&rname);

            match action {
                "ConvertCase" => {
                    if let Some(m) = str_field(&expr_json, &["mode", "caseMode", "targetCase"]) {
                        match m.to_ascii_lowercase().as_str() {
                            "upper" | "uppercase" => case_strategy = CaseStrategy::Upper,
                            "lower" | "lowercase" => case_strategy = CaseStrategy::Lower,
                            _ => {}
                        }
                    }
                }
                "Rename" => {
                    let expr_tpl = str_field(&expr_json, &["expression", "targetName", "newName"]);
                    if target_type.eq_ignore_ascii_case("Schema")
                        || target_type.eq_ignore_ascii_case("Database")
                    {
                        if let Some(t) = expr_tpl {
                            if t.contains("${") {
                                warnings.push(format!(
                                    "DataWorks 库重命名规则 '{}' 包含动态模板 '{}'，RustCDC 暂不支持库名模板变量，请在草稿中手动配置目标库",
                                    rname, t
                                ));
                            } else if is_bound {
                                rename_db_by_rule.insert(rname, t.to_string());
                            } else if custom_db_name.is_none() {
                                custom_db_name = Some(t.to_string());
                            } else if custom_db_name.as_deref() != Some(t) {
                                warnings.push(format!(
                                    "DataWorks 存在多条全局库重命名规则（规则 '{}' 目标 '{}'），已保留首个目标库，请按需核对",
                                    rname, t
                                ));
                            }
                        }
                    } else if target_type.eq_ignore_ascii_case("Table") {
                        if let Some(t) = expr_tpl {
                            let converted = super::normalize_target_name_template(t);
                            if is_bound {
                                rename_table_by_rule.insert(rname, converted);
                            } else if custom_table_template.is_none() {
                                custom_table_template = Some(converted);
                            } else if custom_table_template.as_deref() != Some(converted.as_str()) {
                                warnings.push(format!(
                                    "DataWorks 存在多条全局表重命名规则（规则 '{}' 目标 '{}'），已保留首个表模板，请按需核对表级映射",
                                    rname, converted
                                ));
                            }
                        }
                    }
                }
                "DefinePrimaryKey" => {
                    if let Some(cols) = expr_json.get("columns").and_then(|v| v.as_array()) {
                        let pks: Vec<String> = cols
                            .iter()
                            .filter_map(|c| c.as_str().map(str::trim).filter(|s| !s.is_empty()))
                            .map(ToString::to_string)
                            .collect();
                        if !pks.is_empty() && !rname.is_empty() {
                            defined_pks_by_rule.insert(rname, pks);
                        }
                    }
                }
                "AddColumn" => {
                    if let Some(col_name) = str_field(&expr_json, &["columnName", "name"]) {
                        let col_expr = str_field(&expr_json, &["columnValue", "expression"]);
                        let col_type = str_field(&expr_json, &["columnType"]);
                        if sync_mode == "realtime"
                            && !system_metadata.enabled
                            && col_expr.is_some_and(is_standard_processing_time_expr)
                        {
                            system_metadata.enabled = true;
                            system_metadata.include_processing_time = true;
                            system_metadata.processing_time_column = col_name.to_string();
                        } else {
                            // Never emit AddColumn-only entries into field_mappings when full source column
                            // mappings are absent (that would drop 100% of business columns!).
                            warnings.push(format!(
                                "检测到 DataWorks AddColumn 派生列 '{}'（表达式: {}，类型: {}）；因 DataWorks 未返回完整源列清单，未将其单独写入 field_mappings（避免覆盖丢弃源表业务列），导入后请手动补齐字段映射",
                                col_name,
                                col_expr.unwrap_or("-"),
                                col_type.unwrap_or("-")
                            ));
                        }
                    }
                }
                _ => {}
            }
        }
    }

    // Parse TableMappings
    let mut database_rules: Vec<DatabaseTableRule> = Vec::new();
    let mut selected_tables: Vec<SelectedTableRef> = Vec::new();
    let mut table_overrides: Vec<TableMappingOverride> = Vec::new();
    let mut first_src_db = String::new();
    let mut first_src_tbl = String::new();

    if let Some(tmaps) = job.get("TableMappings").and_then(|v| v.as_array()) {
        for tm in tmaps {
            let mut inc_dbs: Vec<String> = Vec::new();
            let mut inc_exact_tbls: Vec<String> = Vec::new();
            let mut inc_regex_tbls: Vec<String> = Vec::new();
            let mut exc_tbls: Vec<(String, bool)> = Vec::new();

            if let Some(rules) = tm.get("SourceObjectSelectionRules").and_then(|v| v.as_array()) {
                for r in rules {
                    let obj_type = str_field(r, &["ObjectType"]).unwrap_or("");
                    let action = str_field(r, &["Action"]).unwrap_or("Include");
                    let expr_type = str_field(r, &["ExpressionType"]).unwrap_or("Exact");
                    let expr = str_field(r, &["Expression"]).unwrap_or("");
                    if expr.is_empty() {
                        continue;
                    }
                    if obj_type.eq_ignore_ascii_case("Database")
                        || obj_type.eq_ignore_ascii_case("Schema")
                    {
                        if action.eq_ignore_ascii_case("Include") {
                            inc_dbs.push(expr.to_string());
                        } else if action.eq_ignore_ascii_case("Exclude") {
                            warnings.push(format!(
                                "DataWorks 源对象包含库级排除规则 ({}: '{}')，RustCDC 当前仅支持库级包含与表级排除，请在草稿中人工核对排除库范围",
                                obj_type, expr
                            ));
                        }
                    } else if obj_type.eq_ignore_ascii_case("Table") {
                        let is_regex = expr_type.eq_ignore_ascii_case("Regex")
                            || expr.contains('*')
                            || expr.contains("(?!");
                        if action.eq_ignore_ascii_case("Exclude") {
                            exc_tbls.push((expr.to_string(), is_regex));
                        } else if is_regex {
                            inc_regex_tbls.push(expr.to_string());
                        } else {
                            inc_exact_tbls.push(expr.to_string());
                        }
                    }
                }
            }

            // Collect per-mapping PKs and Rename rules bound via TableMapping.TransformationRules
            let mut rule_pks: Vec<String> = Vec::new();
            let mut rule_rename_db: Option<String> = None;
            let mut rule_rename_table: Option<String> = None;
            if let Some(tr_refs) = tm.get("TransformationRules").and_then(|v| v.as_array()) {
                for tr in tr_refs {
                    if let Some(rn) = str_field(tr, &["RuleName"]) {
                        if let Some(pks) = defined_pks_by_rule.get(rn) {
                            rule_pks.extend(pks.clone());
                        }
                        if let Some(rdb) = rename_db_by_rule.get(rn) {
                            rule_rename_db = Some(rdb.clone());
                        }
                        if let Some(rtbl) = rename_table_by_rule.get(rn) {
                            rule_rename_table = Some(rtbl.clone());
                        }
                    }
                }
            }

            if inc_dbs.is_empty() {
                inc_dbs.push("default".to_string());
            }
            if first_src_db.is_empty() {
                first_src_db = inc_dbs[0].clone();
            }

            let any_regex_db = inc_dbs
                .iter()
                .any(|d| super::contains_regex_metachar_common(d));
            if !any_regex_db
                && !inc_exact_tbls.is_empty()
                && inc_regex_tbls.is_empty()
                && exc_tbls.is_empty()
            {
                for db in &inc_dbs {
                    for tbl in &inc_exact_tbls {
                        if first_src_tbl.is_empty() {
                            first_src_tbl = tbl.clone();
                        }
                        selected_tables.push(SelectedTableRef {
                            data_source_id: None,
                            database: db.clone(),
                            table: tbl.clone(),
                        });
                        let target_table = rule_rename_table.as_ref().map(|tpl| {
                            tpl.replace("${source_table}", tbl)
                                .replace("${table_name}", tbl)
                                .replace("${source_db}", db)
                        });
                        if rule_rename_db.is_some()
                            || target_table.is_some()
                            || !rule_pks.is_empty()
                        {
                            table_overrides.push(TableMappingOverride {
                                source_db: db.clone(),
                                source_table: tbl.clone(),
                                target_db: rule_rename_db.clone(),
                                target_table,
                                custom_primary_keys: rule_pks.clone(),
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
            } else {
                // Combine exact + regex include tables so exact tables are never dropped when mixed with regex/excludes
                let mut inc_parts: Vec<String> =
                    inc_exact_tbls.iter().map(|t| regex::escape(t)).collect();
                let mut exc_parts: Vec<String> = Vec::new();

                for raw_re in &inc_regex_tbls {
                    let (inc_part, exc_part, mut w) = split_table_regex_safe(raw_re);
                    warnings.append(&mut w);
                    inc_parts.push(inc_part);
                    if let Some(ep) = exc_part {
                        exc_parts.push(ep);
                    }
                }

                let inc_re = if inc_parts.is_empty() {
                    ".*".to_string()
                } else {
                    let combined = inc_parts.join("|");
                    if Regex::new(&combined).is_ok()
                        && Regex::new(&format!("^(?:{})$", combined)).is_ok()
                    {
                        combined
                    } else {
                        warnings.push(format!(
                            "DataWorks 合并后的源表包含正则 '{}' 无法编译，已回退为 '.*'，请人工核对",
                            combined
                        ));
                        ".*".to_string()
                    }
                };

                for (raw_exc, is_regex) in &exc_tbls {
                    if *is_regex {
                        if Regex::new(raw_exc).is_ok()
                            && Regex::new(&format!("^(?:{})$", raw_exc)).is_ok()
                        {
                            exc_parts.push(raw_exc.clone());
                        } else {
                            warnings.push(format!(
                                "DataWorks 表排除正则 '{}' 无法被 Rust 正则引擎编译，已忽略该排除项，请人工核对",
                                raw_exc
                            ));
                        }
                    } else {
                        exc_parts.push(regex::escape(raw_exc));
                    }
                }

                let final_exclude = if exc_parts.is_empty() {
                    None
                } else {
                    let joined = exc_parts.join("|");
                    if Regex::new(&joined).is_ok()
                        && Regex::new(&format!("^(?:{})$", joined)).is_ok()
                    {
                        Some(joined)
                    } else {
                        warnings.push(format!(
                            "DataWorks 合并后的表排除正则 '{}' 无法编译，已忽略排除规则，请人工核对",
                            joined
                        ));
                        None
                    }
                };

                if !rule_pks.is_empty() {
                    warnings.push(format!(
                        "DataWorks 在正则范围映射（库: {}，正则: '{}'）上绑定了 DefinePrimaryKey ({})，正则整库规则无法自动绑定单表主键，导入后请在高级参数 multi-table-key-columns 或单表覆盖中配置",
                        inc_dbs.join(","),
                        inc_re,
                        rule_pks.join(",")
                    ));
                }
                if let Some(ref rdb) = rule_rename_db {
                    if custom_db_name.is_none() {
                        custom_db_name = Some(rdb.clone());
                    } else if custom_db_name.as_deref() != Some(rdb.as_str()) {
                        warnings.push(format!(
                            "DataWorks 存在多条不同的正则库重命名目标（'{}' vs '{}'），请按目标库拆分为独立任务或核对映射",
                            custom_db_name.as_deref().unwrap_or(""),
                            rdb
                        ));
                    }
                }
                if let Some(ref rtbl) = rule_rename_table {
                    if custom_table_template.is_none() {
                        custom_table_template = Some(rtbl.clone());
                    } else if custom_table_template.as_deref() != Some(rtbl.as_str()) {
                        warnings.push(format!(
                            "DataWorks 存在多条不同的正则表重命名模板（'{}' vs '{}'），已保留首个模板，请导入后核对",
                            custom_table_template.as_deref().unwrap_or(""),
                            rtbl
                        ));
                    }
                }

                for db in &inc_dbs {
                    database_rules.push(DatabaseTableRule {
                        data_source_id: None,
                        database: db.clone(),
                        table_regex: inc_re.clone(),
                        exclude_table_regex: final_exclude.clone(),
                    });
                }
            }
        }
    }

    // Parse JobSettings (DDL policy, runtime parallelism, schedule)
    let job_settings = job.get("JobSettings");
    let mut ddl_policy = DdlPolicyConfig::default();
    if let Some(ddls) = job_settings
        .and_then(|s| s.get("DdlHandlingSettings"))
        .and_then(|v| v.as_array())
    {
        for d in ddls {
            let dtype = str_field(d, &["Type"]).unwrap_or("");
            let action = parse_dw_ddl_action(str_field(d, &["Action"]).unwrap_or("Ignore"));
            match dtype {
                "CreateTable" => ddl_policy.create_table = action,
                "DropTable" => ddl_policy.drop_table = action,
                "RenameTable" => ddl_policy.rename_table = action,
                "TruncateTable" => ddl_policy.truncate_table = action,
                "AddColumn" => ddl_policy.add_column = action,
                "DropColumn" => ddl_policy.drop_column = action,
                "RenameColumn" => ddl_policy.rename_column = action,
                "ModifyColumn" => ddl_policy.modify_column_type = action,
                _ => {}
            }
        }
    }
    ddl_policy.error_policy = DdlErrorPolicy::AllError;

    let cu = job
        .get("ResourceSettings")
        .and_then(|rs| {
            rs.get("RealtimeResourceSettings")
                .or_else(|| rs.get("OfflineResourceSettings"))
        })
        .and_then(|x| x.get("RequestedCu"))
        .and_then(|v| v.as_f64())
        .unwrap_or(2.0);
    let parallelism = (cu.ceil() as u32).clamp(1, 32);

    // Offline conversion path
    if sync_mode == "offline" {
        let first_override = table_overrides.iter().find(|ov| {
            ov.source_db == first_src_db && ov.source_table == first_src_tbl
        });
        let tgt_db = first_override
            .and_then(|ov| ov.target_db.clone())
            .or_else(|| custom_db_name.clone())
            .unwrap_or_else(|| first_src_db.clone());
        let tgt_tbl = first_override
            .and_then(|ov| ov.target_table.clone())
            .or_else(|| {
                custom_table_template
                    .as_deref()
                    .filter(|s| !s.contains("${"))
                    .map(ToString::to_string)
            })
            .unwrap_or_else(|| first_src_tbl.clone());
        if first_src_tbl.is_empty() {
            warnings.push(
                "未从 DataWorks DI 任务提取到明确的单表名称，导入草稿后请在向导中核对源/目标表"
                    .to_string(),
            );
        }
        let cycle_settings = job_settings.and_then(|s| s.get("CycleScheduleSettings"));
        let cron_expr = cycle_settings.and_then(|c| str_field(c, &["CronExpression"]));
        let schedule_params = cycle_settings
            .and_then(|c| str_field(c, &["ScheduleParameters"]))
            .map(parse_schedule_parameters)
            .unwrap_or_default();
        let schedule = build_offline_schedule(cron_expr, None, &mut warnings);
        let sched_val = serde_json::to_value(&schedule).unwrap_or_else(|_| json!({}));

        let channel = OfflineChannelConfig {
            concurrency: parallelism,
            ..Default::default()
        };

        let off_cfg = OfflineTaskConfig {
            source: OfflineSourceConfig {
                engine_type: parse_engine_enum(&eff_src_eng),
                data_source_id: mapped_src_ds_id.unwrap_or(0),
                database: first_src_db,
                table: first_src_tbl.clone(),
                split_pk: None,
                split_factor: None,
                where_clause: None,
                row_filter: None,
                custom_sql: None,
                mandatory_encoding: None,
                advanced_params: BTreeMap::new(),
            },
            target: OfflineTargetConfig {
                engine_type: parse_engine_enum(&eff_tgt_eng),
                data_source_id: mapped_tgt_ds_id.unwrap_or(0),
                write_target_mode: "single_table".to_string(),
                database: tgt_db,
                table: tgt_tbl,
                truncate_before_write: false,
                write_mode: WriteMode::Append,
                batch_size: 2048,
                pre_sql: None,
                post_sql: None,
                auto_create_table: false,
                empty_as_null: false,
                advanced_params: BTreeMap::new(),
            },
            field_mappings: field_mappings.clone(),
            schedule_params,
            channel,
            reconcile: ReconcileConfig::default(),
            schedule,
        };

        let can_import = errors.is_empty();
        return ConvertedTaskPreview {
            external_id: ext_id,
            external_name: ext_name,
            provider: MigrationProvider::AliyunDataworks.as_str().to_string(),
            name: final_name,
            description,
            sync_mode: "offline".to_string(),
            task_type: "single_table".to_string(),
            source_engine: eff_src_eng,
            target_engine: eff_tgt_eng,
            source_ds_id: mapped_src_ds_id,
            target_ds_id: mapped_tgt_ds_id,
            source_external_ds_id: src_ext_ds_id,
            source_external_ds_name: src_ds_name,
            target_external_ds_id: tgt_ext_ds_id,
            target_external_ds_name: tgt_ds_name,
            resource_group_id: opts.resource_group_id,
            config: serde_json::to_value(off_cfg).unwrap_or_else(|_| json!({})),
            schedule: Some(sched_val),
            warnings,
            errors,
            can_import,
            cutover_summary: json!({
                "mode": "offline_schedule",
                "label": "阿里云 DataWorks 离线 DI 任务（导入为未发布草稿）",
            }),
            table_count_hint: usize::from(!first_src_tbl.is_empty()),
            field_mapping_count: field_mappings.len(),
            name_exists_locally,
        };
    }

    // Realtime conversion path
    let scope_mode = if !selected_tables.is_empty() && database_rules.is_empty() {
        TableScopeMode::SelectedTables
    } else if !database_rules.is_empty() {
        fold_selected_tables_into_db_rules(&mut database_rules, &mut selected_tables);
        TableScopeMode::SelectedDatabases
    } else {
        warnings.push("未能从 DataWorks TableMappings 解析出库表范围，请导入后手动核对同步对象".to_string());
        TableScopeMode::SelectedDatabases
    };

    let (read_mode, startup_position, cutover_summary) =
        resolve_realtime_cutover(None, &opts.cutover, &mut warnings);

    let db_match_strategy = if custom_db_name.is_some() {
        NameMatchStrategy::Custom
    } else {
        NameMatchStrategy::SameAsSource
    };
    let table_match_strategy = if custom_table_template.is_some() {
        NameMatchStrategy::Custom
    } else {
        NameMatchStrategy::SameAsSource
    };

    let rt_cfg = RealtimeTaskConfig {
        task_type: if selected_tables.len() == 1 && database_rules.is_empty() {
            TaskType::SingleTable
        } else {
            TaskType::WholeDb
        },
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
            filtered_ops: Vec::new(),
            timezone: "Asia/Shanghai".to_string(),
            sync_ghost_temp_tables: false,
            snapshot_fetch_size: 10_000,
            doris_incremental: None,
            advanced_params: BTreeMap::new(),
        },
        target: RealtimeTargetConfig {
            engine_type: parse_engine_enum(&eff_tgt_eng),
            data_source_id: mapped_tgt_ds_id.unwrap_or(0),
            write_mode: WriteMode::Upsert,
            db_match_strategy,
            custom_db_name,
            table_match_strategy,
            custom_table_template,
            case_strategy,
            system_metadata,
            table_overrides,
            field_mappings: field_mappings.clone(),
            advanced_params: BTreeMap::new(),
        },
        reconcile: ReconcileConfig::default(),
        runtime: build_default_realtime_runtime(parallelism, ddl_policy, BTreeMap::new()),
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
        provider: MigrationProvider::AliyunDataworks.as_str().to_string(),
        name: final_name,
        description,
        sync_mode: "realtime".to_string(),
        task_type: if rt_cfg.task_type == TaskType::SingleTable {
            "single_table"
        } else {
            "whole_db"
        }
        .to_string(),
        source_engine: eff_src_eng,
        target_engine: eff_tgt_eng,
        source_ds_id: mapped_src_ds_id,
        target_ds_id: mapped_tgt_ds_id,
        source_external_ds_id: src_ext_ds_id,
        source_external_ds_name: src_ds_name,
        target_external_ds_id: tgt_ext_ds_id,
        target_external_ds_name: tgt_ds_name,
        resource_group_id: opts.resource_group_id,
        config: serde_json::to_value(rt_cfg).unwrap_or_else(|_| json!({})),
        schedule: None,
        warnings,
        errors,
        can_import,
        cutover_summary,
        table_count_hint,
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
    let project_id = cfg.project_ref.trim();
    if project_id.is_empty() {
        return Err(anyhow!("请填写阿里云 DataWorks 工作空间 ID（ProjectId）"));
    }
    let (client, _) = build_client(cfg)?;
    let client_ref = &client;

    let results = stream::iter(external_ids.iter().cloned())
        .map(|ext_id| async move {
            let hint = task_hints.get(&ext_id);
            let resp = client_ref
                .call_readonly(
                    "GetDIJob",
                    &[
                        ("Id".into(), ext_id.clone()),
                        ("ProjectId".into(), project_id.to_string()),
                    ],
                )
                .await;

            match resp {
                Ok(v) => {
                    let job_obj = v
                        .get("Data")
                        .or_else(|| v.get("DIJob"))
                        .unwrap_or(&v);
                    convert_dataworks_job_detail(job_obj, hint, opts)
                }
                Err(e) => {
                    let mut item =
                        convert_dataworks_job_detail(&json!({ "Id": ext_id }), hint, opts);
                    item.errors.push(format!("拉取 DataWorks 任务详情失败: {}", e));
                    item.can_import = false;
                    item
                }
            }
        })
        .buffered(6)
        .collect()
        .await;

    Ok(results)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::services::migration::{CutoverOptions, LocalDataSourceInfo};

    #[test]
    fn dataworks_realtime_di_job_converts_cleanly() {
        let mut ds_map = HashMap::new();
        ds_map.insert("dw:rds_orders".to_string(), 10);
        ds_map.insert("dw:doris_ods".to_string(), 20);

        let mut local_by_id = HashMap::new();
        local_by_id.insert(
            10,
            LocalDataSourceInfo {
                id: 10,
                name: "rds_orders".into(),
                engine_type: "mysql".into(),
                allowed_role: "both".into(),
                host: "rm-1.mysql.rds.aliyuncs.com".into(),
                port: 3306,
                database_name: "orders".into(),
            },
        );
        local_by_id.insert(
            20,
            LocalDataSourceInfo {
                id: 20,
                name: "doris_ods".into(),
                engine_type: "doris".into(),
                allowed_role: "target_only".into(),
                host: "10.1.0.8".into(),
                port: 9030,
                database_name: "ods_trade".into(),
            },
        );

        let job = json!({
            "Id": 98765,
            "JobName": "trade_mysql_to_doris",
            "MigrationType": "FullAndRealtimeIncremental",
            "SourceDataSourceType": "MySQL",
            "DestinationDataSourceType": "Doris",
            "SourceDataSourceSettings": [{ "DataSourceName": "rds_orders" }],
            "DestinationDataSourceSettings": [{ "DataSourceName": "doris_ods" }],
            "TransformationRules": [
                {
                    "RuleName": "rename_db",
                    "RuleActionType": "Rename",
                    "RuleTargetType": "Schema",
                    "RuleExpression": "{\"expression\":\"ods_trade\"}"
                },
                {
                    "RuleName": "lower_case",
                    "RuleActionType": "ConvertCase",
                    "RuleTargetType": "Column",
                    "RuleExpression": "{\"mode\":\"Lower\"}"
                }
            ],
            "TableMappings": [
                {
                    "SourceObjectSelectionRules": [
                        { "ObjectType": "Database", "Action": "Include", "ExpressionType": "Exact", "Expression": "trade_db" },
                        { "ObjectType": "Table", "Action": "Include", "ExpressionType": "Regex", "Expression": "order_.*" },
                        { "ObjectType": "Table", "Action": "Exclude", "ExpressionType": "Exact", "Expression": "order_tmp" }
                    ]
                }
            ],
            "JobSettings": {
                "DdlHandlingSettings": [
                    { "Type": "AddColumn", "Action": "Normal" },
                    { "Type": "DropTable", "Action": "Ignore" }
                ]
            },
            "ResourceSettings": {
                "RealtimeResourceSettings": { "RequestedCu": 4.0 }
            }
        });

        let opts = ConversionOptions {
            ds_mapping: ds_map,
            local_ds_by_id: local_by_id,
            cutover: CutoverOptions {
                mode: "latest".into(),
                backtrack_minutes: 5,
                custom_timestamp_ms: None,
            },
            resource_group_id: Some(1),
            name_prefix: "".into(),
            name_suffix: "".into(),
            existing_task_names: HashSet::new(),
        };

        let preview = convert_dataworks_job_detail(&job, None, &opts);
        assert!(preview.can_import, "errors: {:?}", preview.errors);
        let parsed: RealtimeTaskConfig = serde_json::from_value(preview.config).unwrap();
        assert_eq!(parsed.source.database_rules.len(), 1);
        assert_eq!(parsed.source.database_rules[0].database, "trade_db");
        assert_eq!(parsed.source.database_rules[0].table_regex, "order_.*");
        assert_eq!(
            parsed.source.database_rules[0].exclude_table_regex.as_deref(),
            Some("order_tmp")
        );
        assert_eq!(parsed.target.custom_db_name.as_deref(), Some("ods_trade"));
        assert_eq!(parsed.target.case_strategy, CaseStrategy::Lower);
        assert_eq!(parsed.runtime.snapshot_resource.parallelism, 4);
    }

    fn sample_dw_opts() -> ConversionOptions {
        let mut ds_map = HashMap::new();
        ds_map.insert("dw:rds_orders".to_string(), 10);
        ds_map.insert("dw:doris_ods".to_string(), 20);

        let mut local_by_id = HashMap::new();
        local_by_id.insert(
            10,
            LocalDataSourceInfo {
                id: 10,
                name: "rds_orders".into(),
                engine_type: "mysql".into(),
                allowed_role: "both".into(),
                host: "rm-1.mysql.rds.aliyuncs.com".into(),
                port: 3306,
                database_name: "orders".into(),
            },
        );
        local_by_id.insert(
            20,
            LocalDataSourceInfo {
                id: 20,
                name: "doris_ods".into(),
                engine_type: "doris".into(),
                allowed_role: "target_only".into(),
                host: "10.1.0.8".into(),
                port: 9030,
                database_name: "ods_trade".into(),
            },
        );

        ConversionOptions {
            ds_mapping: ds_map,
            local_ds_by_id: local_by_id,
            cutover: CutoverOptions {
                mode: "latest".into(),
                backtrack_minutes: 5,
                custom_timestamp_ms: None,
            },
            resource_group_id: Some(1),
            name_prefix: "".into(),
            name_suffix: "".into(),
            existing_task_names: HashSet::new(),
        }
    }

    #[test]
    fn dataworks_mig05_add_column_does_not_drop_business_columns() {
        let job = json!({
            "Id": 1001,
            "JobName": "add_col_test",
            "MigrationType": "FullAndRealtimeIncremental",
            "SourceDataSourceType": "MySQL",
            "DestinationDataSourceType": "Doris",
            "SourceDataSourceSettings": [{ "DataSourceName": "rds_orders" }],
            "DestinationDataSourceSettings": [{ "DataSourceName": "doris_ods" }],
            "TransformationRules": [
                {
                    "RuleName": "add_env",
                    "RuleActionType": "AddColumn",
                    "RuleTargetType": "Table",
                    "RuleExpression": "{\"columnName\":\"src_env\",\"columnValue\":\"'prod'\",\"columnType\":\"VARCHAR(16)\"}"
                },
                {
                    "RuleName": "add_proc_time",
                    "RuleActionType": "AddColumn",
                    "RuleTargetType": "Table",
                    "RuleExpression": "{\"columnName\":\"etl_proc_time\",\"columnValue\":\"NOW()\",\"columnType\":\"DATETIME\"}"
                }
            ],
            "TableMappings": [{
                "SourceObjectSelectionRules": [
                    { "ObjectType": "Database", "Action": "Include", "ExpressionType": "Exact", "Expression": "trade_db" },
                    { "ObjectType": "Table", "Action": "Include", "ExpressionType": "Exact", "Expression": "t_order" }
                ]
            }]
        });

        let preview = convert_dataworks_job_detail(&job, None, &sample_dw_opts());
        let parsed: RealtimeTaskConfig = serde_json::from_value(preview.config).unwrap();
        assert!(parsed.target.field_mappings.is_empty());
        assert_eq!(preview.field_mapping_count, 0);
        assert!(parsed.target.system_metadata.enabled);
        assert!(parsed.target.system_metadata.include_processing_time);
        assert_eq!(parsed.target.system_metadata.processing_time_column, "etl_proc_time");
        assert!(preview
            .warnings
            .iter()
            .any(|w| w.contains("src_env") && w.contains("'prod'") && w.contains("VARCHAR(16)")));
    }

    #[test]
    fn dataworks_mig06_combines_exact_regex_escapes_excludes_and_folds_selected_tables() {
        let job = json!({
            "Id": 1002,
            "JobName": "mixed_scope_test",
            "MigrationType": "FullAndRealtimeIncremental",
            "SourceDataSourceType": "MySQL",
            "DestinationDataSourceType": "Doris",
            "SourceDataSourceSettings": [{ "DataSourceName": "rds_orders" }],
            "DestinationDataSourceSettings": [{ "DataSourceName": "doris_ods" }],
            "TableMappings": [
                {
                    "SourceObjectSelectionRules": [
                        { "ObjectType": "Database", "Action": "Include", "ExpressionType": "Exact", "Expression": "db1" },
                        { "ObjectType": "Table", "Action": "Include", "ExpressionType": "Exact", "Expression": "t.special" },
                        { "ObjectType": "Table", "Action": "Include", "ExpressionType": "Regex", "Expression": "order_.*" },
                        { "ObjectType": "Table", "Action": "Exclude", "ExpressionType": "Exact", "Expression": "order.tmp" }
                    ]
                },
                {
                    "SourceObjectSelectionRules": [
                        { "ObjectType": "Database", "Action": "Include", "ExpressionType": "Exact", "Expression": "db2" },
                        { "ObjectType": "Table", "Action": "Include", "ExpressionType": "Exact", "Expression": "users" },
                        { "ObjectType": "Table", "Action": "Include", "ExpressionType": "Exact", "Expression": "accounts" }
                    ]
                }
            ]
        });

        let preview = convert_dataworks_job_detail(&job, None, &sample_dw_opts());
        let parsed: RealtimeTaskConfig = serde_json::from_value(preview.config).unwrap();
        assert_eq!(parsed.source.scope_mode, TableScopeMode::SelectedDatabases);
        assert!(parsed.source.selected_tables.is_empty());
        assert_eq!(parsed.source.database_rules.len(), 2);
        assert_eq!(parsed.source.database_rules[0].database, "db1");
        assert_eq!(parsed.source.database_rules[0].table_regex, r"t\.special|order_.*");
        assert_eq!(
            parsed.source.database_rules[0].exclude_table_regex.as_deref(),
            Some(r"order\.tmp")
        );
        assert_eq!(parsed.source.database_rules[1].database, "db2");
        assert_eq!(parsed.source.database_rules[1].table_regex, "^(users|accounts)$");
    }

    #[test]
    fn dataworks_mig11_offline_reads_cron_and_schedule_params_separately() {
        let job = json!({
            "Id": 1003,
            "JobName": "offline_cron_test",
            "MigrationType": "Offline",
            "SourceDataSourceType": "MySQL",
            "DestinationDataSourceType": "Doris",
            "SourceDataSourceSettings": [{ "DataSourceName": "rds_orders" }],
            "DestinationDataSourceSettings": [{ "DataSourceName": "doris_ods" }],
            "TableMappings": [{
                "SourceObjectSelectionRules": [
                    { "ObjectType": "Database", "Action": "Include", "ExpressionType": "Exact", "Expression": "trade_db" },
                    { "ObjectType": "Table", "Action": "Include", "ExpressionType": "Exact", "Expression": "t_order" }
                ]
            }],
            "JobSettings": {
                "CycleScheduleSettings": {
                    "ScheduleParameters": "bizdate=$[yyyymmdd-1] env=prod",
                    "CronExpression": "0 15 3 * * ?"
                }
            }
        });

        let preview = convert_dataworks_job_detail(&job, None, &sample_dw_opts());
        let parsed: OfflineTaskConfig = serde_json::from_value(preview.config).unwrap();
        assert_eq!(
            parsed.schedule.cron_expression.as_deref(),
            Some("0 15 3 * * ? *")
        );
        assert_eq!(
            parsed.schedule_params.get("bizdate").map(String::as_str),
            Some("$[yyyymmdd-1]")
        );
        assert_eq!(
            parsed.schedule_params.get("env").map(String::as_str),
            Some("prod")
        );
    }

    #[test]
    fn dataworks_mig17_binds_rename_rules_per_mapping_and_warns_unsupported_rules() {
        let job = json!({
            "Id": 1004,
            "JobName": "bound_rename_test",
            "MigrationType": "FullAndRealtimeIncremental",
            "SourceDataSourceType": "MySQL",
            "DestinationDataSourceType": "Doris",
            "SourceDataSourceSettings": [{ "DataSourceName": "rds_orders" }],
            "DestinationDataSourceSettings": [{ "DataSourceName": "doris_ods" }],
            "TransformationRules": [
                {
                    "RuleName": "rename_t1",
                    "RuleActionType": "Rename",
                    "RuleTargetType": "Table",
                    "RuleExpression": "{\"expression\":\"ods_orders\"}"
                },
                {
                    "RuleName": "rename_t2",
                    "RuleActionType": "Rename",
                    "RuleTargetType": "Table",
                    "RuleExpression": "{\"expression\":\"ods_items\"}"
                },
                {
                    "RuleName": "tpl_db_rename",
                    "RuleActionType": "Rename",
                    "RuleTargetType": "Database",
                    "RuleExpression": "{\"expression\":\"ods_${dbName}\"}"
                },
                {
                    "RuleName": "pk_regex",
                    "RuleActionType": "DefinePrimaryKey",
                    "RuleTargetType": "Table",
                    "RuleExpression": "{\"columns\":[\"id\",\"tenant_id\"]}"
                }
            ],
            "TableMappings": [
                {
                    "SourceObjectSelectionRules": [
                        { "ObjectType": "Database", "Action": "Include", "ExpressionType": "Exact", "Expression": "trade_db" },
                        { "ObjectType": "Table", "Action": "Include", "ExpressionType": "Exact", "Expression": "t_order" }
                    ],
                    "TransformationRules": [{ "RuleName": "rename_t1" }]
                },
                {
                    "SourceObjectSelectionRules": [
                        { "ObjectType": "Database", "Action": "Include", "ExpressionType": "Exact", "Expression": "trade_db" },
                        { "ObjectType": "Table", "Action": "Include", "ExpressionType": "Exact", "Expression": "t_item" }
                    ],
                    "TransformationRules": [{ "RuleName": "rename_t2" }]
                },
                {
                    "SourceObjectSelectionRules": [
                        { "ObjectType": "Database", "Action": "Exclude", "ExpressionType": "Exact", "Expression": "sys_db" },
                        { "ObjectType": "Database", "Action": "Include", "ExpressionType": "Exact", "Expression": "log_db" },
                        { "ObjectType": "Table", "Action": "Include", "ExpressionType": "Regex", "Expression": "log_.*" }
                    ],
                    "TransformationRules": [{ "RuleName": "pk_regex" }]
                }
            ]
        });

        let preview = convert_dataworks_job_detail(&job, None, &sample_dw_opts());
        let parsed: RealtimeTaskConfig = serde_json::from_value(preview.config).unwrap();
        // Bound table renames MUST produce per-table overrides instead of globally clobbering custom_table_template
        assert!(parsed.target.custom_table_template.is_none());
        assert_eq!(parsed.target.table_overrides.len(), 2);
        assert_eq!(
            parsed.target.table_overrides[0].target_table.as_deref(),
            Some("ods_orders")
        );
        assert_eq!(
            parsed.target.table_overrides[1].target_table.as_deref(),
            Some("ods_items")
        );
        assert!(preview.warnings.iter().any(|w| w.contains("ods_${dbName}")));
        assert!(preview.warnings.iter().any(|w| w.contains("sys_db")));
        assert!(preview.warnings.iter().any(|w| w.contains("DefinePrimaryKey")));
    }

    #[test]
    fn dataworks_mig16_prefers_prod_over_dev_datasource_on_collision() {
        let mut list = Vec::new();
        let mut idx = HashMap::new();
        let dev = parse_dataworks_datasource(&json!({
            "Name": "rds_main",
            "Type": "mysql",
            "EnvType": "Dev",
            "ConnectionProperties": { "host": "dev.mysql.local", "port": 3306 }
        }))
        .unwrap();
        let prod = parse_dataworks_datasource(&json!({
            "Name": "rds_main",
            "Type": "mysql",
            "EnvType": "Prod",
            "ConnectionProperties": { "host": "prod.mysql.local", "port": 3306 }
        }))
        .unwrap();
        merge_dataworks_datasource(&mut list, &mut idx, dev);
        merge_dataworks_datasource(&mut list, &mut idx, prod);
        assert_eq!(list.len(), 1);
        assert_eq!(list[0].host.as_deref(), Some("prod.mysql.local"));
        assert_eq!(list[0].env_hint.as_deref(), Some("Prod"));
    }

    #[test]
    fn dataworks_schedule_params_preserve_spaces_and_regex_db_routes_to_rules() {
        let params = parse_schedule_parameters(
            r#"start_time=$[yyyy-mm-dd HH24:MI:SS] tag="hello world" bizdate=$[yyyymmdd-1];mode='a b'"#,
        );
        assert_eq!(
            params.get("start_time").map(String::as_str),
            Some("$[yyyy-mm-dd HH24:MI:SS]")
        );
        assert_eq!(params.get("tag").map(String::as_str), Some("\"hello world\""));
        assert_eq!(
            params.get("bizdate").map(String::as_str),
            Some("$[yyyymmdd-1]")
        );
        assert_eq!(params.get("mode").map(String::as_str), Some("'a b'"));

        let job = json!({
            "Id": 1005,
            "JobName": "regex_db_and_tpl_test",
            "MigrationType": "FullAndRealtimeIncremental",
            "SourceDataSourceType": "MySQL",
            "DestinationDataSourceType": "Doris",
            "SourceDataSourceSettings": [{ "DataSourceName": "rds_orders" }],
            "DestinationDataSourceSettings": [{ "DataSourceName": "doris_ods" }],
            "TransformationRules": [
                {
                    "RuleName": "global_tbl_tpl",
                    "RuleActionType": "Rename",
                    "RuleTargetType": "Table",
                    "RuleExpression": "{\"expression\":\"ods_${tableName}\"}"
                }
            ],
            "TableMappings": [{
                "SourceObjectSelectionRules": [
                    { "ObjectType": "Database", "Action": "Include", "ExpressionType": "Regex", "Expression": "shard_\\d{2}" },
                    { "ObjectType": "Table", "Action": "Include", "ExpressionType": "Exact", "Expression": "orders" }
                ]
            }]
        });

        let preview = convert_dataworks_job_detail(&job, None, &sample_dw_opts());
        let parsed: RealtimeTaskConfig = serde_json::from_value(preview.config).unwrap();
        assert_eq!(parsed.source.scope_mode, TableScopeMode::SelectedDatabases);
        assert!(parsed.source.selected_tables.is_empty());
        assert_eq!(parsed.source.database_rules.len(), 1);
        assert_eq!(parsed.source.database_rules[0].database, r"shard_\d{2}");
        assert_eq!(parsed.source.database_rules[0].table_regex, "orders");
        assert_eq!(
            parsed.target.custom_table_template.as_deref(),
            Some("ods_${source_table}")
        );
    }
}
