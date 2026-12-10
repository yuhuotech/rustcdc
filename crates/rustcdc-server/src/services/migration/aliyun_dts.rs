//! Alibaba Cloud DTS (Data Transmission Service) read-only migration adapter.
//!
//! - Auth: Pure-Rust `ACS3-HMAC-SHA256` via `aliyun_acs3` (`dts.{region}.aliyuncs.com`,
//!   API version `2020-01-01`).
//! - Strictly read-only action allowlist:
//!   `DescribeDtsJobs`, `DescribeDtsJobDetail`.
//! - Parses DTS `DbObject` JSON (whole-DB `all: true`, explicit tables, target DB/table `newname`
//!   renames, row `filter` -> `where_filter`, and `Checkpoint` -> cutover position).

use super::{
    aliyun_acs3::{normalize_host, AliyunAcs3Client},
    apply_name_affixes, build_default_realtime_runtime, map_external_engine, resolve_mapped_ds,
    resolve_realtime_cutover, ConversionOptions, ConvertedTaskPreview, DiscoverInventoryResult,
    ExternalDataSource, ExternalTaskSummary, MigrationConnectionConfig, MigrationProvider,
    TestConnectionResult,
};
use anyhow::Result;
use rustcdc_protocol::{
    CaseStrategy, ConsistencySemantics, DatabaseTableRule, DdlPolicyConfig, EngineType,
    NameMatchStrategy, ReadMode, RealtimeSourceConfig, RealtimeTargetConfig, RealtimeTaskConfig,
    ReconcileConfig, SelectedTableRef, StartupMode, StartupPosition, SystemMetadataConfig,
    TableMappingOverride, TableScopeMode, TaskType, WriteMode,
};
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap, HashSet};

const DTS_VERSION: &str = "2020-01-01";
const ALLOWED_ACTIONS: &[&str] = &["DescribeDtsJobs", "DescribeDtsJobDetail"];

fn build_client(cfg: &MigrationConnectionConfig) -> Result<(AliyunAcs3Client, String)> {
    let region = if cfg.region.trim().is_empty() {
        "cn-hangzhou".to_string()
    } else {
        cfg.region.trim().to_string()
    };
    let default_host = format!("dts.{}.aliyuncs.com", region);
    let (host, scheme) = normalize_host(cfg.endpoint.as_deref(), &default_host);
    let client = AliyunAcs3Client::new(
        host,
        scheme,
        DTS_VERSION,
        &cfg.credentials.access_key_id,
        &cfg.credentials.access_key_secret,
        cfg.credentials.security_token.as_deref(),
        ALLOWED_ACTIONS,
    )?;
    Ok((client, region))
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

/// Synthesizes a deterministic external datasource descriptor from a DTS endpoint JSON object
/// so multiple DTS tasks pointing at the same RDS/PolarDB/Doris endpoint collapse into one mapping row.
fn endpoint_to_external_ds(ep: Option<&Value>) -> Option<ExternalDataSource> {
    let obj = ep?;
    let raw_type = str_field(obj, &["EngineName", "InstanceType"])
        .unwrap_or("")
        .to_string();
    let ip = str_field(obj, &["Ip", "IP"]).map(ToString::to_string);
    let instance_id = str_field(obj, &["InstanceID", "InstanceId"]).map(ToString::to_string);
    let port = obj
        .get("Port")
        .and_then(|v| v.as_i64().or_else(|| v.as_str().and_then(|s| s.parse().ok())));
    let database = str_field(obj, &["DatabaseName"]).map(ToString::to_string);

    let host_or_inst = ip
        .clone()
        .or_else(|| instance_id.clone())
        .unwrap_or_else(|| "unknown".to_string());
    if raw_type.is_empty() && host_or_inst == "unknown" {
        return None;
    }

    let eng = map_external_engine(&raw_type).map(ToString::to_string);
    let eng_key = eng.as_deref().unwrap_or(raw_type.as_str()).to_ascii_lowercase();
    let port_str = port.map(|p| p.to_string()).unwrap_or_else(|| "0".to_string());
    let external_id = format!("dts:{}:{}:{}", eng_key, host_or_inst.to_ascii_lowercase(), port_str);

    let display_name = match (&instance_id, &ip, port) {
        (Some(inst), Some(h), Some(p)) if inst != h => format!("{} ({}:{})", inst, h, p),
        (_, Some(h), Some(p)) => format!("{}:{}", h, p),
        (Some(inst), _, _) => inst.clone(),
        _ => external_id.clone(),
    };

    Some(ExternalDataSource {
        external_id,
        name: display_name,
        raw_type,
        engine_type: eng,
        host: ip.or(instance_id),
        port,
        database,
        env_hint: str_field(obj, &["Region", "InstanceType"]).map(ToString::to_string),
        matched_local_ds_id: None,
        matched_local_ds_name: None,
        match_reason: None,
    })
}

pub async fn test_connection(cfg: &MigrationConnectionConfig) -> Result<TestConnectionResult> {
    let (client, region) = build_client(cfg)?;
    let sync_resp = client
        .call_readonly(
            "DescribeDtsJobs",
            &[
                ("RegionId".into(), region.clone()),
                ("JobType".into(), "SYNC".into()),
                ("PageNumber".into(), "1".into()),
                ("PageSize".into(), "1".into()),
            ],
        )
        .await?;
    let sync_total = sync_resp
        .get("TotalRecordCount")
        .and_then(|v| v.as_u64())
        .unwrap_or(0) as usize;

    let mig_total = client
        .call_readonly(
            "DescribeDtsJobs",
            &[
                ("RegionId".into(), region.clone()),
                ("JobType".into(), "MIGRATION".into()),
                ("PageNumber".into(), "1".into()),
                ("PageSize".into(), "1".into()),
            ],
        )
        .await
        .ok()
        .and_then(|r| r.get("TotalRecordCount").and_then(|v| v.as_u64()))
        .unwrap_or(0) as usize;

    Ok(TestConnectionResult {
        ok: true,
        provider: MigrationProvider::AliyunDts.as_str().to_string(),
        message: format!(
            "阿里云 DTS 连接成功（区域 {}：发现 {} 个数据同步作业、{} 个数据迁移作业）",
            region, sync_total, mig_total
        ),
        projects: Vec::new(),
        task_count_hint: Some(sync_total + mig_total),
        datasource_count_hint: None,
    })
}

pub async fn discover_inventory(
    cfg: &MigrationConnectionConfig,
    sync_mode_filter: Option<&str>,
    keyword: Option<&str>,
    limit: usize,
) -> Result<DiscoverInventoryResult> {
    let (client, region) = build_client(cfg)?;
    let mut warnings = Vec::new();

    // DTS jobs are realtime sync/migration tasks. If user explicitly asks only for offline, return empty with note.
    if sync_mode_filter.is_some_and(|m| m.eq_ignore_ascii_case("offline")) {
        warnings.push("阿里云 DTS 作业均为实时同步/迁移任务，不包含离线周期调度任务".to_string());
        return Ok(DiscoverInventoryResult {
            provider: MigrationProvider::AliyunDts.as_str().to_string(),
            region,
            project_ref: cfg.project_ref.trim().to_string(),
            tasks: Vec::new(),
            external_data_sources: Vec::new(),
            total_tasks: 0,
            warnings,
        });
    }

    let kw_lower = keyword
        .map(|s| s.trim().to_ascii_lowercase())
        .filter(|s| !s.is_empty());
    let cap = limit.clamp(1, 500);
    let mut tasks = Vec::new();
    let mut seen_jobs: HashSet<String> = HashSet::new();
    let mut ds_by_id: HashMap<String, ExternalDataSource> = HashMap::new();

    for job_type in ["SYNC", "MIGRATION"] {
        let mut page = 1i64;
        loop {
            let mut params = vec![
                ("RegionId".into(), region.clone()),
                ("JobType".into(), job_type.to_string()),
                ("PageNumber".into(), page.to_string()),
                ("PageSize".into(), "50".into()),
            ];
            if let Some(rg) = cfg
                .project_ref
                .trim()
                .strip_prefix("rg-")
                .map(|_| cfg.project_ref.trim())
            {
                params.push(("ResourceGroupId".into(), rg.to_string()));
            }

            let resp = match client.call_readonly("DescribeDtsJobs", &params).await {
                Ok(v) => v,
                Err(e) => {
                    if job_type == "SYNC" {
                        return Err(e);
                    }
                    warnings.push(format!("拉取 DTS MIGRATION 列表失败：{}", e));
                    break;
                }
            };

            let list = resp
                .get("DtsJobList")
                .and_then(|v| v.as_array())
                .cloned()
                .unwrap_or_default();
            let total = resp
                .get("TotalRecordCount")
                .and_then(|v| v.as_i64())
                .unwrap_or(list.len() as i64);
            let batch_len = list.len();

            for job in list {
                let Some(jid) = str_field(&job, &["DtsJobId"]).map(ToString::to_string) else {
                    continue;
                };
                if !seen_jobs.insert(jid.clone()) {
                    continue;
                }
                let name = str_field(&job, &["DtsJobName"])
                    .unwrap_or(&jid)
                    .to_string();
                if let Some(ref kw) = kw_lower {
                    if !name.to_ascii_lowercase().contains(kw)
                        && !jid.to_ascii_lowercase().contains(kw)
                    {
                        continue;
                    }
                }

                let src_ds = endpoint_to_external_ds(job.get("SourceEndpoint"));
                let tgt_ds = endpoint_to_external_ds(job.get("DestinationEndpoint"));

                let src_raw = src_ds
                    .as_ref()
                    .map(|d| d.raw_type.clone())
                    .unwrap_or_default();
                let tgt_raw = tgt_ds
                    .as_ref()
                    .map(|d| d.raw_type.clone())
                    .unwrap_or_default();
                let src_eng = src_ds.as_ref().and_then(|d| d.engine_type.clone());
                let tgt_eng = tgt_ds.as_ref().and_then(|d| d.engine_type.clone());

                let src_ds_id = src_ds.as_ref().map(|d| d.external_id.clone());
                let src_ds_name = src_ds.as_ref().map(|d| d.name.clone());
                let tgt_ds_id = tgt_ds.as_ref().map(|d| d.external_id.clone());
                let tgt_ds_name = tgt_ds.as_ref().map(|d| d.name.clone());

                if let Some(d) = src_ds {
                    ds_by_id.entry(d.external_id.clone()).or_insert(d);
                }
                if let Some(d) = tgt_ds {
                    ds_by_id.entry(d.external_id.clone()).or_insert(d);
                }

                let checkpoint = val_as_string(job.get("Checkpoint"));
                let delay_ms = job.get("Delay").and_then(|v| v.as_i64()).map(|s| s * 1000);

                tasks.push(ExternalTaskSummary {
                    external_id: jid,
                    name,
                    provider: MigrationProvider::AliyunDts.as_str().to_string(),
                    sync_mode: "realtime".to_string(),
                    task_type: "whole_db".to_string(),
                    raw_task_type: str_field(&job, &["JobType"])
                        .unwrap_or(job_type)
                        .to_string(),
                    source_engine: src_eng,
                    target_engine: tgt_eng,
                    source_raw_type: src_raw,
                    target_raw_type: tgt_raw,
                    source_ds_id: src_ds_id,
                    source_ds_name: src_ds_name,
                    target_ds_id: tgt_ds_id,
                    target_ds_name: tgt_ds_name,
                    status: str_field(&job, &["Status"])
                        .unwrap_or("unknown")
                        .to_ascii_lowercase(),
                    owner: None,
                    create_time: str_field(&job, &["CreateTime"]).map(ToString::to_string),
                    update_time: str_field(&job, &["BeginTimestamp"]).map(ToString::to_string),
                    current_sync_position: checkpoint,
                    business_latency_ms: delay_ms,
                    description: str_field(&job, &["DtsInstanceID"]).map(|id| format!("实例: {}", id)),
                });
                if tasks.len() >= cap {
                    break;
                }
            }

            if tasks.len() >= cap || batch_len == 0 || (page * 50) >= total || page >= 15 {
                break;
            }
            page += 1;
        }
    }

    let mut external_data_sources: Vec<ExternalDataSource> = ds_by_id.into_values().collect();
    external_data_sources.sort_by(|a, b| a.name.cmp(&b.name));
    let total_tasks = tasks.len();

    Ok(DiscoverInventoryResult {
        provider: MigrationProvider::AliyunDts.as_str().to_string(),
        region,
        project_ref: cfg.project_ref.trim().to_string(),
        tasks,
        external_data_sources,
        total_tasks,
        warnings,
    })
}

fn parse_engine_enum(eng: &str) -> EngineType {
    serde_json::from_value(json!(eng)).unwrap_or(EngineType::Mysql)
}

/// Pure conversion function for an Alibaba Cloud DTS `DescribeDtsJobDetail` payload.
pub fn convert_dts_job_detail(
    detail: &Value,
    hint: Option<&ExternalTaskSummary>,
    opts: &ConversionOptions,
) -> ConvertedTaskPreview {
    let ext_id = str_field(detail, &["DtsJobId"])
        .map(ToString::to_string)
        .or_else(|| hint.map(|h| h.external_id.clone()))
        .unwrap_or_default();
    let ext_name = str_field(detail, &["DtsJobName"])
        .map(ToString::to_string)
        .or_else(|| hint.map(|h| h.name.clone()))
        .unwrap_or_else(|| ext_id.clone());

    let src_ds = endpoint_to_external_ds(detail.get("SourceEndpoint"));
    let tgt_ds = endpoint_to_external_ds(detail.get("DestinationEndpoint"));

    let src_ext_ds_id = src_ds
        .as_ref()
        .map(|d| d.external_id.clone())
        .or_else(|| hint.and_then(|h| h.source_ds_id.clone()));
    let tgt_ext_ds_id = tgt_ds
        .as_ref()
        .map(|d| d.external_id.clone())
        .or_else(|| hint.and_then(|h| h.target_ds_id.clone()));
    let src_ext_ds_name = src_ds
        .as_ref()
        .map(|d| d.name.clone())
        .or_else(|| hint.and_then(|h| h.source_ds_name.clone()));
    let tgt_ext_ds_name = tgt_ds
        .as_ref()
        .map(|d| d.name.clone())
        .or_else(|| hint.and_then(|h| h.target_ds_name.clone()));

    let src_raw = src_ds
        .as_ref()
        .map(|d| d.raw_type.as_str())
        .or_else(|| hint.map(|h| h.source_raw_type.as_str()))
        .unwrap_or("");
    let tgt_raw = tgt_ds
        .as_ref()
        .map(|d| d.raw_type.as_str())
        .or_else(|| hint.map(|h| h.target_raw_type.as_str()))
        .unwrap_or("");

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

    let description = format!("[迁移自阿里云 DTS: {} ({})]", ext_name, ext_id);

    // Parse DTS `DbObject` JSON
    let mut database_rules: Vec<DatabaseTableRule> = Vec::new();
    let mut selected_tables: Vec<SelectedTableRef> = Vec::new();
    let mut table_overrides: Vec<TableMappingOverride> = Vec::new();
    let mut target_dbs_renamed: HashSet<String> = HashSet::new();
    let mut any_same_db = false;

    let db_obj_val: Option<Value> = match detail.get("DbObject") {
        Some(Value::String(s)) if !s.trim().is_empty() => serde_json::from_str::<Value>(s).ok(),
        Some(v @ Value::Object(_)) => Some(v.clone()),
        _ => None,
    };

    if let Some(Value::Object(db_map)) = db_obj_val {
        for (db_key, db_cfg) in db_map {
            let src_db = str_field(&db_cfg, &["name"])
                .unwrap_or(&db_key)
                .to_string();
            let tgt_db = str_field(&db_cfg, &["newname"])
                .filter(|n| !n.eq_ignore_ascii_case(&src_db))
                .map(ToString::to_string);
            if let Some(ref td) = tgt_db {
                target_dbs_renamed.insert(td.clone());
            } else {
                any_same_db = true;
            }

            let is_all = db_cfg.get("all").and_then(|v| v.as_bool()).unwrap_or(false);
            let tbl_map = db_cfg.get("Table").and_then(|v| v.as_object());

            if is_all || tbl_map.is_none_or(|m| m.is_empty()) {
                database_rules.push(DatabaseTableRule {
                    data_source_id: None,
                    database: src_db.clone(),
                    table_regex: ".*".to_string(),
                    exclude_table_regex: None,
                });
                // Even when `all: true`, DTS may still put per-table rename/filter overrides in `Table`
                if let Some(tm) = tbl_map {
                    for (tkey, tcfg) in tm {
                        let stbl = str_field(tcfg, &["name"]).unwrap_or(tkey).to_string();
                        let ttbl = str_field(tcfg, &["newname"])
                            .filter(|n| !n.eq_ignore_ascii_case(&stbl))
                            .map(ToString::to_string);
                        let filter = str_field(tcfg, &["filter"]).map(ToString::to_string);
                        if tgt_db.is_some() || ttbl.is_some() || filter.is_some() {
                            table_overrides.push(TableMappingOverride {
                                source_db: src_db.clone(),
                                source_table: stbl,
                                target_db: tgt_db.clone(),
                                target_table: ttbl,
                                custom_primary_keys: Vec::new(),
                                column_type_overrides: BTreeMap::new(),
                                excluded_columns: Vec::new(),
                                buckets: None,
                                where_filter: filter,
                                custom_sql: None,
                                custom_sql_pk_column: None,
                                field_mappings: Vec::new(),
                            });
                        }
                    }
                }
            } else if let Some(tm) = tbl_map {
                for (tkey, tcfg) in tm {
                    let stbl = str_field(tcfg, &["name"]).unwrap_or(tkey).to_string();
                    let ttbl = str_field(tcfg, &["newname"])
                        .filter(|n| !n.eq_ignore_ascii_case(&stbl))
                        .map(ToString::to_string);
                    let filter = str_field(tcfg, &["filter"]).map(ToString::to_string);

                    selected_tables.push(SelectedTableRef {
                        data_source_id: None,
                        database: src_db.clone(),
                        table: stbl.clone(),
                    });
                    if tgt_db.is_some() || ttbl.is_some() || filter.is_some() {
                        table_overrides.push(TableMappingOverride {
                            source_db: src_db.clone(),
                            source_table: stbl,
                            target_db: tgt_db.clone(),
                            target_table: ttbl,
                            custom_primary_keys: Vec::new(),
                            column_type_overrides: BTreeMap::new(),
                            excluded_columns: Vec::new(),
                            buckets: None,
                            where_filter: filter,
                            custom_sql: None,
                            custom_sql_pk_column: None,
                            field_mappings: Vec::new(),
                        });
                    }
                }
            }
        }
    } else {
        warnings.push("未能解析阿里云 DTS DbObject 对象列表，导入草稿后请在向导中手动选择同步库表".to_string());
    }

    // If mixed whole-DB + explicit tables exist, normalize explicit tables into database_rules or keep selected_tables
    let scope_mode = if !selected_tables.is_empty() && database_rules.is_empty() {
        TableScopeMode::SelectedTables
    } else if !database_rules.is_empty() {
        if !selected_tables.is_empty() {
            // Group remaining explicit tables per db as anchored regexes so nothing is lost
            let mut by_db: BTreeMap<String, Vec<String>> = BTreeMap::new();
            for st in &selected_tables {
                by_db
                    .entry(st.database.clone())
                    .or_default()
                    .push(regex::escape(&st.table));
            }
            for (db, tbls) in by_db {
                database_rules.push(DatabaseTableRule {
                    data_source_id: None,
                    database: db,
                    table_regex: format!("^({})$", tbls.join("|")),
                    exclude_table_regex: None,
                });
            }
            selected_tables.clear();
        }
        TableScopeMode::SelectedDatabases
    } else {
        TableScopeMode::SelectedDatabases
    };

    // Determine target DB strategy: if all source DBs rename to ONE single target DB, promote it to custom_db_name
    let (db_match_strategy, custom_db_name) = if target_dbs_renamed.len() == 1 && !any_same_db {
        let single_tdb = target_dbs_renamed.into_iter().next().unwrap();
        // Clean redundant table_overrides.target_db if identical to custom_db_name and no other override fields
        for ov in &mut table_overrides {
            if ov.target_db.as_deref() == Some(single_tdb.as_str()) {
                ov.target_db = None;
            }
        }
        table_overrides.retain(|ov| {
            ov.target_db.is_some()
                || ov.target_table.is_some()
                || ov.where_filter.is_some()
                || !ov.custom_primary_keys.is_empty()
        });
        (NameMatchStrategy::Custom, Some(single_tdb))
    } else {
        if !database_rules.is_empty() && !target_dbs_renamed.is_empty() {
            warnings.push(
                "检测到多源库各自重命名到不同目标库，已保留表级 target_db 覆盖，请在草稿中确认整库规则目标库映射"
                    .to_string(),
            );
        }
        (NameMatchStrategy::SameAsSource, None)
    };

    let checkpoint = val_as_string(detail.get("Checkpoint"))
        .or_else(|| hint.and_then(|h| h.current_sync_position.clone()));
    let (mut read_mode, mut startup_position, mut cutover_summary) =
        resolve_realtime_cutover(checkpoint.as_deref(), &opts.cutover, &mut warnings);

    // If user chose initial_snapshot or DTS itself has DataInitialization=true and DataSynchronization=false
    let data_init = detail
        .get("DataInitialization")
        .and_then(|v| v.as_bool())
        .unwrap_or(true);
    let data_sync = detail
        .get("DataSynchronization")
        .and_then(|v| v.as_bool())
        .unwrap_or(true);
    if !data_sync && data_init && opts.cutover.mode == "from_sync_position" {
        read_mode = ReadMode::FullAndIncremental;
        startup_position = StartupPosition {
            mode: StartupMode::Initial,
            ..StartupPosition::default()
        };
        cutover_summary = json!({
            "mode": "initial_snapshot",
            "label": "原 DTS 作业仅开启全量初始化，已设为全量+增量模式",
        });
    }

    let task_type_enum = if selected_tables.len() == 1 && database_rules.is_empty() {
        TaskType::SingleTable
    } else {
        TaskType::WholeDb
    };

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
            table_match_strategy: NameMatchStrategy::SameAsSource,
            custom_table_template: None,
            case_strategy: CaseStrategy::KeepSource,
            system_metadata: SystemMetadataConfig::default(),
            table_overrides,
            field_mappings: Vec::new(),
            advanced_params: BTreeMap::new(),
        },
        reconcile: ReconcileConfig::default(),
        runtime: build_default_realtime_runtime(2, DdlPolicyConfig::default(), BTreeMap::new()),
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
        provider: MigrationProvider::AliyunDts.as_str().to_string(),
        name: final_name,
        description,
        sync_mode: "realtime".to_string(),
        task_type: if task_type_enum == TaskType::SingleTable {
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
        source_external_ds_name: src_ext_ds_name,
        target_external_ds_id: tgt_ext_ds_id,
        target_external_ds_name: tgt_ext_ds_name,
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

pub async fn preview_tasks(
    cfg: &MigrationConnectionConfig,
    external_ids: &[String],
    task_hints: &HashMap<String, ExternalTaskSummary>,
    opts: &ConversionOptions,
) -> Result<Vec<ConvertedTaskPreview>> {
    let (client, region) = build_client(cfg)?;
    let mut results = Vec::with_capacity(external_ids.len());

    for ext_id in external_ids {
        let hint = task_hints.get(ext_id);
        let resp = client
            .call_readonly(
                "DescribeDtsJobDetail",
                &[
                    ("DtsJobId".into(), ext_id.clone()),
                    ("RegionId".into(), region.clone()),
                ],
            )
            .await;

        match resp {
            Ok(v) => results.push(convert_dts_job_detail(&v, hint, opts)),
            Err(e) => {
                let mut item = convert_dts_job_detail(&json!({ "DtsJobId": ext_id }), hint, opts);
                item.errors.push(format!("拉取 DTS 作业详情失败: {}", e));
                item.can_import = false;
                results.push(item);
            }
        }
    }

    Ok(results)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::services::migration::{CutoverOptions, LocalDataSourceInfo};

    #[test]
    fn dts_db_object_tables_renames_and_filter_convert_cleanly() {
        let mut ds_map = HashMap::new();
        ds_map.insert("dts:mysql:10.10.1.5:3306".to_string(), 1);
        ds_map.insert("dts:doris:10.10.2.8:9030".to_string(), 2);

        let mut local_by_id = HashMap::new();
        local_by_id.insert(
            1,
            LocalDataSourceInfo {
                id: 1,
                name: "aliyun_rds".into(),
                engine_type: "mysql".into(),
                allowed_role: "source_only".into(),
                host: "10.10.1.5".into(),
                port: 3306,
                database_name: "crm".into(),
            },
        );
        local_by_id.insert(
            2,
            LocalDataSourceInfo {
                id: 2,
                name: "local_doris".into(),
                engine_type: "doris".into(),
                allowed_role: "target_only".into(),
                host: "10.10.2.8".into(),
                port: 9030,
                database_name: "ods_crm".into(),
            },
        );

        let db_obj = json!({
            "crm_prod": {
                "name": "crm_prod",
                "newname": "ods_crm",
                "all": false,
                "Table": {
                    "t_user": {
                        "name": "t_user",
                        "newname": "ods_t_user",
                        "all": true,
                        "filter": "is_deleted = 0"
                    },
                    "t_order": {
                        "name": "t_order",
                        "all": true
                    }
                }
            }
        });

        let detail = json!({
            "DtsJobId": "dtsabc123",
            "DtsJobName": "CRM实时同步到Doris",
            "Checkpoint": "1765353600",
            "DataInitialization": true,
            "DataSynchronization": true,
            "SourceEndpoint": {
                "EngineName": "MySQL",
                "Ip": "10.10.1.5",
                "Port": "3306",
                "InstanceID": "rm-bp1xxx"
            },
            "DestinationEndpoint": {
                "EngineName": "Doris",
                "Ip": "10.10.2.8",
                "Port": "9030"
            },
            "DbObject": db_obj.to_string(),
        });

        let opts = ConversionOptions {
            ds_mapping: ds_map,
            local_ds_by_id: local_by_id,
            cutover: CutoverOptions {
                mode: "from_sync_position".into(),
                backtrack_minutes: 10,
                custom_timestamp_ms: None,
            },
            resource_group_id: Some(1),
            name_prefix: "[迁移] ".into(),
            name_suffix: "".into(),
            existing_task_names: HashSet::new(),
        };

        let preview = convert_dts_job_detail(&detail, None, &opts);
        assert!(preview.can_import, "errors: {:?}", preview.errors);
        assert_eq!(preview.name, "[迁移] CRM实时同步到Doris");
        let parsed: RealtimeTaskConfig = serde_json::from_value(preview.config).unwrap();
        assert_eq!(parsed.source.scope_mode, TableScopeMode::SelectedTables);
        assert_eq!(parsed.source.selected_tables.len(), 2);
        assert_eq!(parsed.target.custom_db_name.as_deref(), Some("ods_crm"));
        assert_eq!(parsed.target.table_overrides.len(), 1);
        assert_eq!(
            parsed.target.table_overrides[0].target_table.as_deref(),
            Some("ods_t_user")
        );
        assert_eq!(
            parsed.target.table_overrides[0].where_filter.as_deref(),
            Some("is_deleted = 0")
        );
        // Checkpoint 1765353600 sec - 10 min = 1765353000000 ms
        assert_eq!(parsed.source.startup_position.timestamp_ms, Some(1765353000000));
    }
}
