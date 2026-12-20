//! Realtime sync task merge endpoints (`/api/v1/projects/{pid}/tasks/merge*`).
//!
//! Combines 2+ compatible realtime tasks sharing the same source & target data source into a
//! brand-new unsubmitted draft task (`status = "draft"`, `is_submitted = false`) without
//! modifying or deleting any original tasks.

use crate::api::middleware::{extract_client_ip, require_project_perm, require_resource_perm};
use crate::api::tasks::{has_doris_2pc_group_commit_conflict, serialize_task};
use crate::db::{now_iso, DbRow};
use crate::domain::rbac::AuthUser;
use crate::error::{ApiError, ApiResult};
use crate::services::audit::record_audit;
use crate::AppState;
use axum::{
    extract::{Path, State},
    http::HeaderMap,
    routing::post,
    Json, Router,
};
use rustcdc_protocol::{
    CaseStrategy, DataSourceRole, EngineType, NameMatchStrategy, RealtimeTargetConfig,
    SystemMetadataConfig, WriteMode,
};
use rustcdc_schema::resolve_target_names;
use serde::Deserialize;
use serde_json::{json, Map, Value};
use std::collections::{BTreeMap, HashMap, HashSet};

const MAX_MERGE_TASKS: usize = 50;

const DDL_ACTION_FIELDS: &[&str] = &[
    "create_table",
    "drop_table",
    "rename_table",
    "truncate_table",
    "add_column",
    "drop_column",
    "rename_column",
    "modify_column_type",
    "sync_default_value",
    "error_policy",
];

pub fn router() -> Router<AppState> {
    Router::new()
        .route(
            "/projects/{pid}/tasks/merge-preview",
            post(preview_merge_realtime_tasks),
        )
        .route("/projects/{pid}/tasks/merge", post(merge_realtime_tasks))
}

#[derive(Debug, Deserialize)]
pub struct RealtimeTaskMergePreviewIn {
    pub task_ids: Vec<i64>,
    #[serde(default)]
    pub base_task_id: Option<i64>,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub resource_group_id: Option<i64>,
    #[serde(default)]
    pub resolutions: Option<Map<String, Value>>,
    #[serde(default = "default_startup_mode_choice")]
    pub startup_mode_choice: String,
    #[serde(default)]
    pub custom_timestamp_ms: Option<i64>,
}

#[derive(Debug, Deserialize)]
pub struct RealtimeTaskMergeIn {
    pub task_ids: Vec<i64>,
    pub name: String,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub base_task_id: Option<i64>,
    #[serde(default)]
    pub resource_group_id: Option<i64>,
    #[serde(default)]
    pub resolutions: Option<Map<String, Value>>,
    #[serde(default = "default_startup_mode_choice")]
    pub startup_mode_choice: String,
    #[serde(default)]
    pub custom_timestamp_ms: Option<i64>,
}

fn default_startup_mode_choice() -> String {
    "auto_earliest".to_string()
}

#[derive(Debug, Clone)]
pub(crate) struct MergeTaskInput {
    pub id: i64,
    pub task_uid: String,
    pub name: String,
    pub sync_mode: String,
    #[allow(dead_code)]
    pub task_type: String,
    pub status: String,
    pub source_ds_id: i64,
    pub target_ds_id: i64,
    pub resource_group_id: Option<i64>,
    pub config: Value,
}

#[derive(Debug, Clone)]
pub(crate) struct MergeDataSourceInfo {
    pub id: i64,
    pub name: String,
    pub engine_type: String,
    pub allowed_role: String,
}

#[derive(Debug, Clone)]
pub(crate) struct MergePlanOptions {
    pub base_task_id: Option<i64>,
    pub new_name: Option<String>,
    pub description: Option<String>,
    pub resource_group_id: Option<i64>,
    pub resolutions: Map<String, Value>,
    pub startup_mode_choice: String,
    pub custom_timestamp_ms: Option<i64>,
}

fn norm_system_meta(raw: Option<&Value>) -> Value {
    let Some(obj) = raw.and_then(|v| v.as_object()) else {
        return json!({
            "enabled": false,
            "include_processing_time": false,
            "processing_time_column": "processing_time_wedata_di",
            "include_op_type": false,
            "include_event_time": false,
            "include_source_db": false,
            "include_source_table": false,
            "include_source_ds_id": false,
        });
    };
    if !obj.get("enabled").and_then(|v| v.as_bool()).unwrap_or(false) {
        return json!({
            "enabled": false,
            "include_processing_time": false,
            "processing_time_column": "processing_time_wedata_di",
            "include_op_type": false,
            "include_event_time": false,
            "include_source_db": false,
            "include_source_table": false,
            "include_source_ds_id": false,
        });
    }
    let pcol = obj
        .get("processing_time_column")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("processing_time_wedata_di");
    json!({
        "enabled": true,
        "include_processing_time": obj.get("include_processing_time").and_then(|v| v.as_bool()).unwrap_or(true),
        "processing_time_column": pcol,
        "include_op_type": obj.get("include_op_type").and_then(|v| v.as_bool()).unwrap_or(false),
        "include_event_time": obj.get("include_event_time").and_then(|v| v.as_bool()).unwrap_or(false),
        "include_source_db": obj.get("include_source_db").and_then(|v| v.as_bool()).unwrap_or(false),
        "include_source_table": obj.get("include_source_table").and_then(|v| v.as_bool()).unwrap_or(false),
        "include_source_ds_id": obj.get("include_source_ds_id").and_then(|v| v.as_bool()).unwrap_or(false),
    })
}

fn norm_ddl_policy(raw: Option<&Value>) -> Value {
    let mut map = Map::new();
    for (k, d) in [
        ("create_table", "auto_apply"),
        ("drop_table", "ignore"),
        ("rename_table", "ignore"),
        ("truncate_table", "ignore"),
        ("add_column", "auto_apply"),
        ("drop_column", "auto_apply"),
        ("rename_column", "auto_apply"),
        ("modify_column_type", "auto_apply"),
        ("sync_default_value", "auto_apply"),
        ("error_policy", "all_error"),
    ] {
        map.insert(k.to_string(), json!(d));
    }
    if let Some(obj) = raw.and_then(|v| v.as_object()) {
        for &k in DDL_ACTION_FIELDS {
            if let Some(s) = obj
                .get(k)
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                map.insert(k.to_string(), json!(s));
            }
        }
    }
    Value::Object(map)
}

fn norm_filtered_ops(raw: Option<&Value>) -> Vec<String> {
    let Some(arr) = raw.and_then(|v| v.as_array()) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for item in arr {
        let s = item
            .as_str()
            .map(|x| x.trim().to_ascii_lowercase())
            .unwrap_or_default();
        if matches!(s.as_str(), "insert" | "update" | "delete") && !out.contains(&s) {
            out.push(s);
        }
    }
    out.sort();
    out
}

fn task_scope_mode(task: &MergeTaskInput) -> String {
    task.config
        .get("source")
        .and_then(|s| s.get("scope_mode"))
        .and_then(|v| v.as_str())
        .map(|s| s.trim().to_ascii_lowercase())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "selected_databases".to_string())
}

fn task_table_count(task: &MergeTaskInput) -> usize {
    let Some(src) = task.config.get("source") else {
        return 0;
    };
    if task_scope_mode(task) == "selected_tables" {
        src.get("selected_tables")
            .and_then(|v| v.as_array())
            .map(|a| a.len())
            .unwrap_or(0)
    } else {
        src.get("database_rules")
            .and_then(|v| v.as_array())
            .map(|a| a.len())
            .unwrap_or(0)
    }
}

fn merge_multi_table_key_columns(values: &[String]) -> String {
    let mut merged: Vec<(String, String)> = Vec::new();
    let mut seen: HashSet<String> = HashSet::new();
    for raw in values {
        for entry in raw.split(',') {
            let e = entry.trim();
            if e.is_empty() {
                continue;
            }
            let pair = e.split_once(':').or_else(|| e.split_once('#'));
            if let Some((tbl, col)) = pair {
                let t = tbl.trim();
                let c = col.trim();
                if !t.is_empty() && !c.is_empty() && seen.insert(t.to_string()) {
                    merged.push((t.to_string(), c.to_string()));
                }
            }
        }
    }
    merged
        .into_iter()
        .map(|(t, c)| format!("{}:{}", t, c))
        .collect::<Vec<_>>()
        .join(",")
}

fn merge_advanced_params(
    ordered_tasks: &[&MergeTaskInput],
    section: &str,
    warnings: &mut Vec<String>,
    label: &str,
) -> BTreeMap<String, String> {
    let mut key_values: BTreeMap<String, Vec<(String, String)>> = BTreeMap::new();
    for task in ordered_tasks {
        let Some(adv) = task
            .config
            .get(section)
            .and_then(|s| s.get("advanced_params"))
            .and_then(|v| v.as_object())
        else {
            continue;
        };
        for (k, v) in adv {
            let ks = k.trim();
            let vs = match v {
                Value::String(s) => s.trim().to_string(),
                Value::Null => String::new(),
                other => other.to_string(),
            };
            if ks.is_empty() || vs.is_empty() {
                continue;
            }
            key_values
                .entry(ks.to_string())
                .or_default()
                .push((task.name.clone(), vs));
        }
    }

    let mut merged = BTreeMap::new();
    for (k, pairs) in key_values {
        if k == "scan.incremental.snapshot.chunk.multi-table-key-columns" {
            let vals: Vec<String> = pairs.iter().map(|(_, v)| v.clone()).collect();
            merged.insert(k, merge_multi_table_key_columns(&vals));
            continue;
        }
        let mut distinct: Vec<&str> = Vec::new();
        for (_, v) in &pairs {
            if !distinct.contains(&v.as_str()) {
                distinct.push(v.as_str());
            }
        }
        let chosen = pairs[0].1.clone();
        if distinct.len() > 1 {
            let detail = pairs
                .iter()
                .take(4)
                .map(|(tn, val)| format!("{}={}", tn, val))
                .collect::<Vec<_>>()
                .join(" / ");
            warnings.push(format!(
                "{}高级参数 `{}` 在不同任务间存在差异（{}），已采用基准值 `{}`",
                label, k, detail, chosen
            ));
        }
        merged.insert(k, chosen);
    }
    merged
}

fn canonical_json_key(val: &Value) -> String {
    fn sort_value(v: &Value) -> Value {
        match v {
            Value::Object(m) => {
                let mut sorted: BTreeMap<&String, Value> = BTreeMap::new();
                for (k, val) in m {
                    sorted.insert(k, sort_value(val));
                }
                let mut out = Map::new();
                for (k, val) in sorted {
                    out.insert(k.clone(), val);
                }
                Value::Object(out)
            }
            Value::Array(arr) => Value::Array(arr.iter().map(sort_value).collect()),
            other => other.clone(),
        }
    }
    serde_json::to_string(&sort_value(val)).unwrap_or_default()
}

fn format_conflict_option_label(field: &str, value: &Value) -> String {
    match field {
        "filtered_ops" => {
            let arr: Vec<&str> = value
                .as_array()
                .map(|a| a.iter().filter_map(|x| x.as_str()).collect())
                .unwrap_or_default();
            if arr.is_empty() {
                "不过滤（同步全部 Insert/Update/Delete）".to_string()
            } else {
                format!("过滤 {}", arr.join(", "))
            }
        }
        "system_metadata" => {
            let enabled = value
                .get("enabled")
                .and_then(|v| v.as_bool())
                .unwrap_or(false);
            if !enabled {
                return "关闭系统元数据列".to_string();
            }
            let mut parts: Vec<String> = Vec::new();
            if value
                .get("include_processing_time")
                .and_then(|v| v.as_bool())
                .unwrap_or(false)
            {
                let pcol = value
                    .get("processing_time_column")
                    .and_then(|v| v.as_str())
                    .filter(|s| !s.is_empty())
                    .unwrap_or("processing_time_wedata_di");
                parts.push(pcol.to_string());
            }
            if value
                .get("include_op_type")
                .and_then(|v| v.as_bool())
                .unwrap_or(false)
            {
                parts.push("__op_type__".to_string());
            }
            if value
                .get("include_event_time")
                .and_then(|v| v.as_bool())
                .unwrap_or(false)
            {
                parts.push("__event_time__".to_string());
            }
            if value
                .get("include_source_db")
                .and_then(|v| v.as_bool())
                .unwrap_or(false)
            {
                parts.push("__src_db__".to_string());
            }
            if value
                .get("include_source_table")
                .and_then(|v| v.as_bool())
                .unwrap_or(false)
            {
                parts.push("__src_table__".to_string());
            }
            if parts.is_empty() {
                "开启（处理时间）".to_string()
            } else {
                format!("开启（{}）", parts.join(", "))
            }
        }
        "write_mode" => match value.as_str().unwrap_or("") {
            "upsert" => "Upsert（更新插入）".to_string(),
            "append" => "Append（仅追加）".to_string(),
            "replace" => "Replace（覆盖）".to_string(),
            other => other.to_string(),
        },
        "consistency" => {
            if value.as_str() == Some("exactly_once") {
                "Exactly-once (2PC)".to_string()
            } else {
                "At-least-once".to_string()
            }
        }
        "case_strategy" => match value.as_str().unwrap_or("") {
            "keep_source" => "保持源端大小写".to_string(),
            "upper" => "全部大写".to_string(),
            "lower" => "全部小写".to_string(),
            other => other.to_string(),
        },
        "sync_ghost_temp_tables" => {
            if value.as_bool().unwrap_or(false) {
                "同步 gh-ost/pt-osc 临时表".to_string()
            } else {
                "跳过 gh-ost/pt-osc 临时表".to_string()
            }
        }
        "ddl_policy" => {
            let short = |k: &str| match value.get(k).and_then(|v| v.as_str()).unwrap_or("") {
                "auto_apply" => "同步",
                "ignore" => "忽略",
                "error_stop" => "报错",
                _ => "?",
            };
            format!(
                "加列:{} / 删列:{} / 改类型:{} / 改列名:{} / 默认值:{}",
                short("add_column"),
                short("drop_column"),
                short("modify_column_type"),
                short("rename_column"),
                short("sync_default_value"),
            )
        }
        "write_error_policy" => match value.as_str().unwrap_or("") {
            "restart" => "报错重启".to_string(),
            "partial_stop" => "单表停止".to_string(),
            "ignore" => "忽略脏数据".to_string(),
            other => other.to_string(),
        },
        "reconcile_enabled" => {
            if value.as_bool().unwrap_or(false) {
                "开启数据校验".to_string()
            } else {
                "关闭数据校验".to_string()
            }
        }
        _ => value
            .as_str()
            .map(ToString::to_string)
            .unwrap_or_else(|| value.to_string()),
    }
}

fn parse_engine_type(s: &str) -> EngineType {
    serde_json::from_value(Value::String(s.trim().to_ascii_lowercase()))
        .unwrap_or(EngineType::Doris)
}

fn parse_name_match_strategy(s: &str) -> NameMatchStrategy {
    if s.eq_ignore_ascii_case("custom") {
        NameMatchStrategy::Custom
    } else {
        NameMatchStrategy::SameAsSource
    }
}

fn parse_case_strategy(s: &str) -> CaseStrategy {
    match s.trim().to_ascii_lowercase().as_str() {
        "upper" => CaseStrategy::Upper,
        "lower" => CaseStrategy::Lower,
        _ => CaseStrategy::KeepSource,
    }
}

#[allow(clippy::too_many_arguments)]
fn resolve_target_name_without_overrides(
    sdb: &str,
    stbl: &str,
    target_engine: EngineType,
    db_match_strategy: &str,
    custom_db_name: Option<&str>,
    table_match_strategy: &str,
    custom_table_template: Option<&str>,
    case_strategy: &str,
) -> (String, String) {
    let cfg = RealtimeTargetConfig {
        engine_type: target_engine,
        data_source_id: 0,
        write_mode: WriteMode::Upsert,
        db_match_strategy: parse_name_match_strategy(db_match_strategy),
        custom_db_name: custom_db_name.map(ToString::to_string),
        table_match_strategy: parse_name_match_strategy(table_match_strategy),
        custom_table_template: custom_table_template.map(ToString::to_string),
        case_strategy: parse_case_strategy(case_strategy),
        system_metadata: SystemMetadataConfig::default(),
        table_overrides: Vec::new(),
        field_mappings: Vec::new(),
        advanced_params: BTreeMap::new(),
    };
    resolve_target_names(sdb, stbl, &cfg)
}

fn extract_task_settings(task: &MergeTaskInput) -> BTreeMap<&'static str, Value> {
    let src = task.config.get("source");
    let tgt = task.config.get("target");
    let rt = task.config.get("runtime");
    let rec = task.config.get("reconcile");
    let mut m = BTreeMap::new();
    m.insert(
        "filtered_ops",
        json!(norm_filtered_ops(src.and_then(|s| s.get("filtered_ops")))),
    );
    m.insert(
        "system_metadata",
        norm_system_meta(tgt.and_then(|t| t.get("system_metadata"))),
    );
    m.insert(
        "write_mode",
        json!(tgt
            .and_then(|t| t.get("write_mode"))
            .and_then(|v| v.as_str())
            .map(|s| s.trim().to_ascii_lowercase())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "upsert".to_string())),
    );
    m.insert(
        "consistency",
        json!(src
            .and_then(|s| s.get("consistency"))
            .and_then(|v| v.as_str())
            .map(|s| s.trim().to_ascii_lowercase())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "at_least_once".to_string())),
    );
    m.insert(
        "case_strategy",
        json!(tgt
            .and_then(|t| t.get("case_strategy"))
            .and_then(|v| v.as_str())
            .map(|s| s.trim().to_ascii_lowercase())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "keep_source".to_string())),
    );
    m.insert(
        "timezone",
        json!(src
            .and_then(|s| s.get("timezone"))
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("Asia/Shanghai")),
    );
    m.insert(
        "sync_ghost_temp_tables",
        json!(src
            .and_then(|s| s.get("sync_ghost_temp_tables"))
            .and_then(|v| v.as_bool())
            .unwrap_or(false)),
    );
    m.insert(
        "ddl_policy",
        norm_ddl_policy(rt.and_then(|r| r.get("ddl_policy"))),
    );
    m.insert(
        "write_error_policy",
        json!(rt
            .and_then(|r| r.get("write_error_policy"))
            .and_then(|v| v.as_str())
            .map(|s| s.trim().to_ascii_lowercase())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "restart".to_string())),
    );
    m.insert(
        "reconcile_enabled",
        json!(rec
            .and_then(|r| r.get("enabled"))
            .and_then(|v| v.as_bool())
            .unwrap_or(false)),
    );
    m
}

fn validate_merge_resolutions(resolutions: &Map<String, Value>) -> ApiResult<()> {
    for (field, val) in resolutions {
        match field.as_str() {
            "write_mode" => {
                let s = val
                    .as_str()
                    .map(|v| v.trim().to_ascii_lowercase())
                    .unwrap_or_default();
                if !matches!(s.as_str(), "upsert" | "append" | "replace") {
                    return Err(ApiError::unprocessable(format!(
                        "无效的 write_mode 决议值: {}（允许 upsert / append / replace）",
                        val
                    )));
                }
            }
            "consistency" => {
                let s = val
                    .as_str()
                    .map(|v| v.trim().to_ascii_lowercase())
                    .unwrap_or_default();
                if !matches!(s.as_str(), "at_least_once" | "exactly_once") {
                    return Err(ApiError::unprocessable(format!(
                        "无效的 consistency 决议值: {}（允许 at_least_once / exactly_once）",
                        val
                    )));
                }
            }
            "case_strategy" => {
                let s = val
                    .as_str()
                    .map(|v| v.trim().to_ascii_lowercase())
                    .unwrap_or_default();
                if !matches!(s.as_str(), "keep_source" | "upper" | "lower") {
                    return Err(ApiError::unprocessable(format!(
                        "无效的 case_strategy 决议值: {}（允许 keep_source / upper / lower）",
                        val
                    )));
                }
            }
            "write_error_policy" => {
                let s = val
                    .as_str()
                    .map(|v| v.trim().to_ascii_lowercase())
                    .unwrap_or_default();
                if !matches!(s.as_str(), "restart" | "partial_stop" | "ignore") {
                    return Err(ApiError::unprocessable(format!(
                        "无效的 write_error_policy 决议值: {}（允许 restart / partial_stop / ignore）",
                        val
                    )));
                }
            }
            "timezone" => {
                let valid = val.as_str().map(str::trim).is_some_and(|s| !s.is_empty());
                if !valid {
                    return Err(ApiError::unprocessable("timezone 决议值不能为空"));
                }
            }
            "sync_ghost_temp_tables" | "reconcile_enabled" => {
                if !val.is_boolean() {
                    return Err(ApiError::unprocessable(format!(
                        "{} 决议值必须为布尔类型",
                        field
                    )));
                }
            }
            "filtered_ops" => {
                let Some(arr) = val.as_array() else {
                    return Err(ApiError::unprocessable("filtered_ops 决议值必须为数组"));
                };
                for item in arr {
                    let s = item
                        .as_str()
                        .map(|v| v.trim().to_ascii_lowercase())
                        .unwrap_or_default();
                    if !matches!(s.as_str(), "insert" | "update" | "delete") {
                        return Err(ApiError::unprocessable(format!(
                            "filtered_ops 包含无效 DML 类型: {}",
                            item
                        )));
                    }
                }
            }
            "ddl_policy" => {
                let Some(obj) = val.as_object() else {
                    return Err(ApiError::unprocessable("ddl_policy 决议值必须为对象"));
                };
                for (k, v) in obj {
                    if !DDL_ACTION_FIELDS.contains(&k.as_str()) {
                        return Err(ApiError::unprocessable(format!(
                            "ddl_policy 包含未知字段: {}",
                            k
                        )));
                    }
                    let s = v
                        .as_str()
                        .map(|x| x.trim().to_ascii_lowercase())
                        .unwrap_or_default();
                    if k == "error_policy" {
                        if !matches!(
                            s.as_str(),
                            "all_error"
                                | "ignore_if_consistent"
                                | "ignore_if_compatible"
                                | "ignore_all"
                        ) {
                            return Err(ApiError::unprocessable(format!(
                                "ddl_policy.error_policy 值无效: {}",
                                v
                            )));
                        }
                    } else if !matches!(s.as_str(), "auto_apply" | "ignore" | "error_stop") {
                        return Err(ApiError::unprocessable(format!(
                            "ddl_policy.{} 值无效: {}（允许 auto_apply / ignore / error_stop）",
                            k, v
                        )));
                    }
                }
            }
            "system_metadata" if !val.is_object() => {
                return Err(ApiError::unprocessable("system_metadata 决议值必须为对象"));
            }
            _ => {}
        }
    }
    Ok(())
}

pub(crate) fn build_realtime_merge_plan(
    tasks: &[MergeTaskInput],
    src_ds: &MergeDataSourceInfo,
    tgt_ds: &MergeDataSourceInfo,
    opts: &MergePlanOptions,
) -> ApiResult<Value> {
    validate_merge_resolutions(&opts.resolutions)?;
    let mut errors: Vec<String> = Vec::new();
    let mut warnings: Vec<String> = Vec::new();

    if tasks.len() < 2 {
        return Err(ApiError::unprocessable("请至少选择 2 个实时同步任务进行合并"));
    }
    if tasks.len() > MAX_MERGE_TASKS {
        return Err(ApiError::unprocessable(format!(
            "单次最多合并 {} 个任务",
            MAX_MERGE_TASKS
        )));
    }

    for t in tasks {
        if t.sync_mode != "realtime" {
            return Err(ApiError::unprocessable(format!(
                "任务「{}」不是实时同步任务，仅支持合并实时同步任务",
                t.name
            )));
        }
    }

    let src_ids: HashSet<i64> = tasks.iter().map(|t| t.source_ds_id).collect();
    let tgt_ids: HashSet<i64> = tasks.iter().map(|t| t.target_ds_id).collect();
    if src_ids.len() > 1 || tgt_ids.len() > 1 {
        return Err(ApiError::unprocessable(
            "所选任务的源数据源或目标数据源不一致，仅支持合并「同源数据源 + 同目标数据源」的实时任务",
        ));
    }

    let src_role = DataSourceRole::parse_str(&src_ds.allowed_role);
    if !src_role.can_be_source() {
        return Err(ApiError::bad_request(format!(
            "数据源 '{}' 已限制为「仅目标端 (target_only)」，不允许作为同步源端使用",
            src_ds.name
        )));
    }
    let tgt_role = DataSourceRole::parse_str(&tgt_ds.allowed_role);
    if !tgt_role.can_be_target() {
        return Err(ApiError::bad_request(format!(
            "数据源 '{}' 已限制为「仅源端 (source_only)」，不允许作为同步目标端写入",
            tgt_ds.name
        )));
    }

    for t in tasks {
        let extra_len = t
            .config
            .get("source")
            .and_then(|s| s.get("extra_data_source_ids"))
            .and_then(|v| v.as_array())
            .map(|a| a.len())
            .unwrap_or(0);
        if extra_len > 0 {
            return Err(ApiError::unprocessable(format!(
                "任务「{}」为多源分库分表合流任务，暂不支持参与合并",
                t.name
            )));
        }
    }

    let scope_modes: HashSet<String> = tasks.iter().map(task_scope_mode).collect();
    if scope_modes.contains("all_databases") {
        return Err(ApiError::unprocessable(
            "包含「全部库」同步范围的任务，无需与其他任务合并",
        ));
    }
    if scope_modes.len() > 1 {
        return Err(ApiError::unprocessable(
            "所选任务同时包含「指定表」和「按库正则」两种同步范围模式，引擎单任务暂不支持混用，请分批合并",
        ));
    }
    let merged_scope_mode = scope_modes
        .into_iter()
        .next()
        .unwrap_or_else(|| "selected_tables".to_string());

    // Pick base task: explicit base_task_id, else highest (table/rule count, -id)
    let base_task: &MergeTaskInput = if let Some(bid) = opts.base_task_id {
        tasks
            .iter()
            .find(|t| t.id == bid)
            .ok_or_else(|| ApiError::unprocessable("指定的基准任务不在所选合并任务列表中"))?
    } else {
        tasks
            .iter()
            .max_by(|a, b| {
                task_table_count(a)
                    .cmp(&task_table_count(b))
                    .then_with(|| b.id.cmp(&a.id))
            })
            .ok_or_else(|| ApiError::unprocessable("缺少可合并任务"))?
    };

    let mut ordered_tasks: Vec<&MergeTaskInput> = Vec::with_capacity(tasks.len());
    ordered_tasks.push(base_task);
    for t in tasks {
        if t.id != base_task.id {
            ordered_tasks.push(t);
        }
    }

    let per_task_settings: HashMap<i64, BTreeMap<&'static str, Value>> = ordered_tasks
        .iter()
        .map(|t| (t.id, extract_task_settings(t)))
        .collect();
    let base_settings = &per_task_settings[&base_task.id];

    let conflict_specs: &[(&str, &str, &str, &str)] = &[
        (
            "filtered_ops",
            "DML 删除/变更过滤",
            "high",
            "不同任务对 DELETE 等变更的过滤口径不一致，合并后将统一生效，请确认业务口径",
        ),
        (
            "system_metadata",
            "系统元数据列（如 processing_time_wedata_di）",
            "high",
            "开关不一致时，开启系统列需确认目标表均已包含对应元数据列（或已开启 DDL「新增列 → 自动同步」自动补齐）",
        ),
        (
            "write_mode",
            "目标写入模式",
            "medium",
            "Doris Duplicate 无主键表会自动按 Append 写入，Unique 主键表按此模式执行",
        ),
        (
            "consistency",
            "一致性语义",
            "medium",
            "At-least-once 与 Exactly-once (2PC) 存在差异，请选择统一模式",
        ),
        (
            "ddl_policy",
            "DDL 变更同步策略",
            "medium",
            "各任务对加列/删列/改类型/默认值同步的策略不同，合并后统一采用所选策略",
        ),
        (
            "case_strategy",
            "库表大小写转换策略",
            "medium",
            "大小写策略会影响目标表及列名匹配",
        ),
        ("timezone", "源库时区", "medium", "源端 DATETIME/TIMESTAMP 解析时区存在差异"),
        ("write_error_policy", "写入异常策略", "low", "各任务的写入失败处理策略不同"),
        (
            "sync_ghost_temp_tables",
            "gh-ost 临时表策略",
            "low",
            "是否同步 gh-ost / pt-osc 临时表配置不一致",
        ),
        (
            "reconcile_enabled",
            "数据对账校验开关",
            "low",
            "部分任务开启了自动校验，合并后可统一控制",
        ),
    ];

    let mut conflicts: Vec<Value> = Vec::new();
    let mut resolved_settings = base_settings.clone();

    for &(field, label, severity, hint) in conflict_specs {
        let mut option_order: Vec<String> = Vec::new();
        let mut by_key: HashMap<String, (Value, Vec<i64>, Vec<String>)> = HashMap::new();
        for t in &ordered_tasks {
            let val = &per_task_settings[&t.id][field];
            let ck = canonical_json_key(val);
            if !by_key.contains_key(&ck) {
                option_order.push(ck.clone());
                by_key.insert(ck.clone(), (val.clone(), Vec::new(), Vec::new()));
            }
            if let Some(entry) = by_key.get_mut(&ck) {
                entry.1.push(t.id);
                entry.2.push(t.name.clone());
            }
        }
        if by_key.len() > 1 {
            let raw_chosen = opts
                .resolutions
                .get(field)
                .cloned()
                .unwrap_or_else(|| base_settings[field].clone());
            let selected_val = match field {
                "filtered_ops" => json!(norm_filtered_ops(Some(&raw_chosen))),
                "system_metadata" => norm_system_meta(Some(&raw_chosen)),
                "ddl_policy" => norm_ddl_policy(Some(&raw_chosen)),
                "sync_ghost_temp_tables" | "reconcile_enabled" => {
                    json!(raw_chosen.as_bool().unwrap_or(false))
                }
                "write_mode" | "consistency" | "case_strategy" | "write_error_policy" => {
                    json!(raw_chosen
                        .as_str()
                        .map(|s| s.trim().to_ascii_lowercase())
                        .unwrap_or_default())
                }
                _ => json!(raw_chosen.as_str().map(str::trim).unwrap_or("")),
            };
            resolved_settings.insert(field, selected_val.clone());
            let options_json: Vec<Value> = option_order
                .into_iter()
                .filter_map(|ck| {
                    by_key.remove(&ck).map(|(val, tids, tnames)| {
                        json!({
                            "option_key": ck,
                            "label": format_conflict_option_label(field, &val),
                            "value": val,
                            "task_ids": tids,
                            "task_names": tnames,
                        })
                    })
                })
                .collect();
            conflicts.push(json!({
                "field": field,
                "label": label,
                "severity": severity,
                "hint": hint,
                "selected_option_key": canonical_json_key(&selected_val),
                "selected_value": selected_val,
                "options": options_json,
            }));
        }
    }

    let tgt_engine_enum = parse_engine_type(&tgt_ds.engine_type);
    let base_tgt = base_task.config.get("target");
    let base_db_strat = base_tgt
        .and_then(|t| t.get("db_match_strategy"))
        .and_then(|v| v.as_str())
        .map(|s| s.trim().to_ascii_lowercase())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "same_as_source".to_string());
    let base_custom_db = base_tgt
        .and_then(|t| t.get("custom_db_name"))
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string);
    let base_tbl_strat = base_tgt
        .and_then(|t| t.get("table_match_strategy"))
        .and_then(|v| v.as_str())
        .map(|s| s.trim().to_ascii_lowercase())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "same_as_source".to_string());
    let base_custom_tbl_tpl = base_tgt
        .and_then(|t| t.get("custom_table_template"))
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string);
    let eff_case = resolved_settings["case_strategy"]
        .as_str()
        .unwrap_or("keep_source")
        .to_string();

    let mut merged_selected_tables: Vec<Value> = Vec::new();
    let mut merged_database_rules: Vec<Value> = Vec::new();
    let mut merged_global_field_mappings: Vec<Value> = Vec::new();
    let mut duplicate_source_tables: Vec<Value> = Vec::new();
    let mut target_collisions: Vec<Value> = Vec::new();
    let mut cross_target_db_count: usize = 0;

    let mut override_order: Vec<(String, String)> = Vec::new();
    let mut overrides_by_key: HashMap<(String, String), Value> = HashMap::new();
    let mut override_owners: HashMap<(String, String), String> = HashMap::new();

    if merged_scope_mode == "selected_tables" {
        let mut table_order: Vec<(String, String)> = Vec::new();
        let mut table_orig_names: HashMap<(String, String), (String, String)> = HashMap::new();
        let mut table_sources_seen: HashMap<(String, String), Vec<String>> = HashMap::new();
        let mut resolved_targets_by_src: HashMap<(String, String), (String, String, String)> =
            HashMap::new();

        for task in &ordered_tasks {
            let src = task.config.get("source");
            let tgt = task.config.get("target");
            let t_db_strat = tgt
                .and_then(|t| t.get("db_match_strategy"))
                .and_then(|v| v.as_str())
                .map(|s| s.trim().to_ascii_lowercase())
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| "same_as_source".to_string());
            let t_custom_db = tgt
                .and_then(|t| t.get("custom_db_name"))
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToString::to_string);
            let t_tbl_strat = tgt
                .and_then(|t| t.get("table_match_strategy"))
                .and_then(|v| v.as_str())
                .map(|s| s.trim().to_ascii_lowercase())
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| "same_as_source".to_string());
            let t_custom_tbl_tpl = tgt
                .and_then(|t| t.get("custom_table_template"))
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToString::to_string);
            let t_case = tgt
                .and_then(|t| t.get("case_strategy"))
                .and_then(|v| v.as_str())
                .map(|s| s.trim().to_ascii_lowercase())
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| "keep_source".to_string());

            let top_level_field_mappings: Vec<Value> = tgt
                .and_then(|t| t.get("field_mappings"))
                .and_then(|v| v.as_array())
                .cloned()
                .unwrap_or_default();

            let mut task_ov_map: HashMap<(String, String), Value> = HashMap::new();
            if let Some(ovs) = tgt
                .and_then(|t| t.get("table_overrides"))
                .and_then(|v| v.as_array())
            {
                for raw_ov in ovs {
                    let Some(odb) = raw_ov
                        .get("source_db")
                        .and_then(|v| v.as_str())
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                    else {
                        continue;
                    };
                    let Some(otbl) = raw_ov
                        .get("source_table")
                        .and_then(|v| v.as_str())
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                    else {
                        continue;
                    };
                    task_ov_map.insert(
                        (odb.to_ascii_lowercase(), otbl.to_ascii_lowercase()),
                        raw_ov.clone(),
                    );
                }
            }

            let Some(sel_tables) = src
                .and_then(|s| s.get("selected_tables"))
                .and_then(|v| v.as_array())
            else {
                continue;
            };
            for item in sel_tables {
                let Some(sdb) = item
                    .get("database")
                    .and_then(|v| v.as_str())
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                else {
                    continue;
                };
                let Some(stbl) = item
                    .get("table")
                    .and_then(|v| v.as_str())
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                else {
                    continue;
                };
                let key = (sdb.to_ascii_lowercase(), stbl.to_ascii_lowercase());

                let orig_ov = task_ov_map.get(&key);
                let (mut orig_tdb, mut orig_ttbl) = resolve_target_name_without_overrides(
                    sdb,
                    stbl,
                    tgt_engine_enum,
                    &t_db_strat,
                    t_custom_db.as_deref(),
                    &t_tbl_strat,
                    t_custom_tbl_tpl.as_deref(),
                    &t_case,
                );
                if let Some(ov) = orig_ov {
                    if let Some(s) = ov
                        .get("target_db")
                        .and_then(|v| v.as_str())
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                    {
                        orig_tdb = s.to_string();
                    }
                    if let Some(s) = ov
                        .get("target_table")
                        .and_then(|v| v.as_str())
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                    {
                        orig_ttbl = s.to_string();
                    }
                }

                if let Some(seen_list) = table_sources_seen.get_mut(&key) {
                    seen_list.push(task.name.clone());
                    if let Some((prev_tdb, prev_ttbl, prev_tname)) =
                        resolved_targets_by_src.get(&key)
                    {
                        if !prev_tdb.eq_ignore_ascii_case(&orig_tdb)
                            || !prev_ttbl.eq_ignore_ascii_case(&orig_ttbl)
                        {
                            warnings.push(format!(
                                "重复源表 `{}.{}` 在「{}」写入 `{}.{}`，在「{}」写入 `{}.{}`；已去重并保留前者目标",
                                sdb, stbl, prev_tname, prev_tdb, prev_ttbl, task.name, orig_tdb, orig_ttbl
                            ));
                        }
                    }
                    continue;
                }

                table_order.push(key.clone());
                table_orig_names.insert(key.clone(), (sdb.to_string(), stbl.to_string()));
                table_sources_seen.insert(key.clone(), vec![task.name.clone()]);
                resolved_targets_by_src.insert(
                    key.clone(),
                    (orig_tdb.clone(), orig_ttbl.clone(), task.name.clone()),
                );
                merged_selected_tables.push(json!({ "database": sdb, "table": stbl }));

                let (def_tdb, def_ttbl) = resolve_target_name_without_overrides(
                    sdb,
                    stbl,
                    tgt_engine_enum,
                    &base_db_strat,
                    base_custom_db.as_deref(),
                    &base_tbl_strat,
                    base_custom_tbl_tpl.as_deref(),
                    &eff_case,
                );
                let mut merged_ov = orig_ov.cloned();
                let needs_db_ov = orig_tdb != def_tdb;
                let needs_tbl_ov = orig_ttbl != def_ttbl;
                let needs_lift_mappings = !top_level_field_mappings.is_empty()
                    && merged_ov
                        .as_ref()
                        .and_then(|o| o.get("field_mappings"))
                        .and_then(|v| v.as_array())
                        .map(|a| a.is_empty())
                        .unwrap_or(true);

                if needs_db_ov || needs_tbl_ov || needs_lift_mappings {
                    let ov_val = merged_ov.get_or_insert_with(|| {
                        json!({
                            "source_db": sdb,
                            "source_table": stbl,
                            "custom_primary_keys": [],
                            "column_type_overrides": {},
                            "excluded_columns": [],
                            "field_mappings": [],
                        })
                    });
                    if let Some(obj) = ov_val.as_object_mut() {
                        if needs_db_ov {
                            obj.insert("target_db".to_string(), json!(orig_tdb));
                            cross_target_db_count += 1;
                        }
                        if needs_tbl_ov {
                            obj.insert("target_table".to_string(), json!(orig_ttbl));
                        }
                        if needs_lift_mappings {
                            obj.insert(
                                "field_mappings".to_string(),
                                Value::Array(top_level_field_mappings.clone()),
                            );
                        }
                    }
                }

                if let Some(ov) = merged_ov {
                    if !overrides_by_key.contains_key(&key) {
                        override_order.push(key.clone());
                    }
                    overrides_by_key.insert(key.clone(), ov);
                    override_owners.insert(key, task.name.clone());
                }
            }
        }

        for key in &table_order {
            if let Some(from_names) = table_sources_seen.get(key) {
                if from_names.len() > 1 {
                    let (sdb, stbl) = &table_orig_names[key];
                    duplicate_source_tables.push(json!({
                        "database": sdb,
                        "table": stbl,
                        "from_tasks": from_names,
                    }));
                }
            }
        }
        if !duplicate_source_tables.is_empty() {
            let preview = duplicate_source_tables
                .iter()
                .take(5)
                .map(|d| {
                    format!(
                        "{}.{}",
                        d.get("database").and_then(|v| v.as_str()).unwrap_or(""),
                        d.get("table").and_then(|v| v.as_str()).unwrap_or("")
                    )
                })
                .collect::<Vec<_>>()
                .join(", ");
            let ellipsis = if duplicate_source_tables.len() > 5 {
                "..."
            } else {
                ""
            };
            warnings.push(format!(
                "检测到 {} 张重复源表（{}{}），已自动去重",
                duplicate_source_tables.len(),
                preview,
                ellipsis
            ));
        }
        if cross_target_db_count > 0 {
            warnings.push(format!(
                "所选任务包含不同目标库，已自动为 {} 张跨目标库表生成表级目标库覆盖（table_overrides.target_db）",
                cross_target_db_count
            ));
        }

        let mut tgt_order: Vec<(String, String)> = Vec::new();
        let mut by_tgt_key: HashMap<(String, String), Vec<Value>> = HashMap::new();
        for key in &table_order {
            let (sdb, stbl) = &table_orig_names[key];
            let (tdb, ttbl, tname) = &resolved_targets_by_src[key];
            let tk = (tdb.to_ascii_lowercase(), ttbl.to_ascii_lowercase());
            if !by_tgt_key.contains_key(&tk) {
                tgt_order.push(tk.clone());
            }
            by_tgt_key.entry(tk).or_default().push(json!({
                "source_db": sdb,
                "source_table": stbl,
                "target_db": tdb,
                "target_table": ttbl,
                "from_task": tname,
            }));
        }
        for tk in tgt_order {
            if let Some(srcs) = by_tgt_key.remove(&tk) {
                if srcs.len() > 1 {
                    target_collisions.push(json!({
                        "target_db": srcs[0]["target_db"],
                        "target_table": srcs[0]["target_table"],
                        "sources": srcs,
                    }));
                }
            }
        }
        if !target_collisions.is_empty() {
            let preview = target_collisions
                .iter()
                .take(4)
                .map(|c| {
                    format!(
                        "{}.{}",
                        c.get("target_db").and_then(|v| v.as_str()).unwrap_or(""),
                        c.get("target_table").and_then(|v| v.as_str()).unwrap_or("")
                    )
                })
                .collect::<Vec<_>>()
                .join(", ");
            let ellipsis = if target_collisions.len() > 4 {
                "..."
            } else {
                ""
            };
            warnings.push(format!(
                "注意：存在 {} 组不同源库的同名表映射到同一目标表（{}{}），请在合并后的草稿中通过表级目标表名映射区分，避免互相覆盖",
                target_collisions.len(),
                preview,
                ellipsis
            ));
        }
    } else {
        // selected_databases (regex rules)
        let mut seen_rule_keys: HashSet<(String, String, String)> = HashSet::new();
        let mut seen_db_exclude: HashMap<String, (String, String)> = HashMap::new();
        let base_field_mappings: Vec<Value> = base_task
            .config
            .get("target")
            .and_then(|t| t.get("field_mappings"))
            .and_then(|v| v.as_array())
            .cloned()
            .unwrap_or_default();
        merged_global_field_mappings = base_field_mappings.clone();
        for task in &ordered_tasks {
            let src = task.config.get("source");
            let tgt = task.config.get("target");
            let task_field_mappings: Vec<Value> = tgt
                .and_then(|t| t.get("field_mappings"))
                .and_then(|v| v.as_array())
                .cloned()
                .unwrap_or_default();
            if task_field_mappings != base_field_mappings {
                errors.push(format!(
                    "按库正则任务「{}」的全局字段映射 (field_mappings) 与基准任务「{}」不一致，动态正则表无法拆分为单表覆盖，暂不支持直接合并",
                    task.name, base_task.name
                ));
            }
            let t_db_strat = tgt
                .and_then(|t| t.get("db_match_strategy"))
                .and_then(|v| v.as_str())
                .map(|s| s.trim().to_ascii_lowercase())
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| "same_as_source".to_string());
            let t_custom_db = tgt
                .and_then(|t| t.get("custom_db_name"))
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToString::to_string);
            let t_tbl_strat = tgt
                .and_then(|t| t.get("table_match_strategy"))
                .and_then(|v| v.as_str())
                .map(|s| s.trim().to_ascii_lowercase())
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| "same_as_source".to_string());
            let t_custom_tbl_tpl = tgt
                .and_then(|t| t.get("custom_table_template"))
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToString::to_string);

            if t_db_strat != base_db_strat
                || !t_custom_db
                    .as_deref()
                    .unwrap_or("")
                    .eq_ignore_ascii_case(base_custom_db.as_deref().unwrap_or(""))
                || t_tbl_strat != base_tbl_strat
                || t_custom_tbl_tpl.as_deref().unwrap_or("")
                    != base_custom_tbl_tpl.as_deref().unwrap_or("")
            {
                errors.push(format!(
                    "按库正则任务「{}」的目标库/表名映射策略与基准任务「{}」不一致，动态正则表无法拆分为单表覆盖，暂不支持跨目标库合并",
                    task.name, base_task.name
                ));
            }

            if let Some(rules) = src
                .and_then(|s| s.get("database_rules"))
                .and_then(|v| v.as_array())
            {
                for r in rules {
                    let Some(db_pat) = r
                        .get("database")
                        .and_then(|v| v.as_str())
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                    else {
                        continue;
                    };
                    let tbl_re = r
                        .get("table_regex")
                        .and_then(|v| v.as_str())
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .unwrap_or(".*");
                    let ex_re = r
                        .get("exclude_table_regex")
                        .and_then(|v| v.as_str())
                        .map(str::trim)
                        .unwrap_or("");
                    let db_key = db_pat.to_ascii_lowercase();
                    if let Some((prev_ex, prev_task)) = seen_db_exclude.get(&db_key) {
                        if prev_ex != ex_re {
                            warnings.push(format!(
                                "库规则 `{}` 在「{}」与「{}」中存在不同的排除表正则（`{}` vs `{}`）；多条规则按并集匹配，请合并后复核排除范围",
                                db_pat,
                                prev_task,
                                task.name,
                                if prev_ex.is_empty() { "(无)" } else { prev_ex.as_str() },
                                if ex_re.is_empty() { "(无)" } else { ex_re }
                            ));
                        }
                    } else {
                        seen_db_exclude
                            .insert(db_key.clone(), (ex_re.to_string(), task.name.clone()));
                    }
                    let rk = (db_key, tbl_re.to_string(), ex_re.to_string());
                    if !seen_rule_keys.insert(rk) {
                        continue;
                    }
                    let mut rule_obj = Map::new();
                    rule_obj.insert("database".to_string(), json!(db_pat));
                    rule_obj.insert("table_regex".to_string(), json!(tbl_re));
                    if !ex_re.is_empty() {
                        rule_obj.insert("exclude_table_regex".to_string(), json!(ex_re));
                    }
                    merged_database_rules.push(Value::Object(rule_obj));
                }
            }

            if let Some(ovs) = tgt
                .and_then(|t| t.get("table_overrides"))
                .and_then(|v| v.as_array())
            {
                for raw_ov in ovs {
                    let Some(odb) = raw_ov
                        .get("source_db")
                        .and_then(|v| v.as_str())
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                    else {
                        continue;
                    };
                    let Some(otbl) = raw_ov
                        .get("source_table")
                        .and_then(|v| v.as_str())
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                    else {
                        continue;
                    };
                    let okey = (odb.to_ascii_lowercase(), otbl.to_ascii_lowercase());
                    if !overrides_by_key.contains_key(&okey) {
                        override_order.push(okey.clone());
                        overrides_by_key.insert(okey.clone(), raw_ov.clone());
                        override_owners.insert(okey, task.name.clone());
                    } else if let Some(prev) = override_owners.get(&okey) {
                        warnings.push(format!(
                            "表级覆盖 `{}.{}` 在「{}」与「{}」中均存在，已保留前者配置",
                            odb, otbl, prev, task.name
                        ));
                    }
                }
            }
        }
    }

    let merged_src_adv = merge_advanced_params(&ordered_tasks, "source", &mut warnings, "源端");
    let merged_tgt_adv = merge_advanced_params(&ordered_tasks, "target", &mut warnings, "目标端");
    let merged_rt_adv = merge_advanced_params(&ordered_tasks, "runtime", &mut warnings, "运行时");

    let mut snap_parallelism: i64 = 2;
    let mut inc_parallelism: i64 = 2;
    let mut snap_jm: f64 = 1.0;
    let mut snap_tm: f64 = 1.5;
    let mut inc_jm: f64 = 1.0;
    let mut inc_tm: f64 = 1.5;
    let mut cp_secs: Option<i64> = None;
    let mut restart_attempts: Option<i64> = None;
    let mut lag_threshold: Option<i64> = None;
    let mut snapshot_fetch_size: Option<i64> = None;

    for task in &ordered_tasks {
        let rt = task.config.get("runtime");
        let src = task.config.get("source");
        if let Some(sr) = rt.and_then(|r| r.get("snapshot_resource")) {
            snap_parallelism =
                snap_parallelism.max(sr.get("parallelism").and_then(|v| v.as_i64()).unwrap_or(2));
            snap_jm = snap_jm.max(
                sr.get("manager_spec")
                    .and_then(|v| v.as_f64())
                    .unwrap_or(1.0),
            );
            snap_tm = snap_tm.max(
                sr.get("worker_spec")
                    .and_then(|v| v.as_f64())
                    .unwrap_or(1.5),
            );
        }
        if let Some(ir) = rt.and_then(|r| r.get("incremental_resource")) {
            inc_parallelism =
                inc_parallelism.max(ir.get("parallelism").and_then(|v| v.as_i64()).unwrap_or(2));
            inc_jm = inc_jm.max(
                ir.get("manager_spec")
                    .and_then(|v| v.as_f64())
                    .unwrap_or(1.0),
            );
            inc_tm = inc_tm.max(
                ir.get("worker_spec")
                    .and_then(|v| v.as_f64())
                    .unwrap_or(1.5),
            );
        }
        if cp_secs.is_none() {
            cp_secs = rt
                .and_then(|r| r.get("checkpoint_interval_secs"))
                .and_then(|v| v.as_i64());
        }
        if restart_attempts.is_none() {
            restart_attempts = rt
                .and_then(|r| r.get("max_restart_attempts"))
                .and_then(|v| v.as_i64());
        }
        if lag_threshold.is_none() {
            lag_threshold = rt
                .and_then(|r| r.get("lag_alert_threshold_secs"))
                .and_then(|v| v.as_i64());
        }
        if snapshot_fetch_size.is_none() {
            snapshot_fetch_size = src
                .and_then(|s| s.get("snapshot_fetch_size"))
                .and_then(|v| v.as_i64());
        }
    }

    let snap_parallelism = snap_parallelism.clamp(1, 64);
    let inc_parallelism = inc_parallelism.clamp(1, 64);
    let cp_secs = cp_secs.unwrap_or(60).clamp(5, 86400);
    let restart_attempts = restart_attempts.unwrap_or(-1);
    let lag_threshold = lag_threshold.unwrap_or(600);
    let snapshot_fetch_size = snapshot_fetch_size.unwrap_or(10000).clamp(500, 50000);

    let mut task_timestamps: Vec<i64> = Vec::new();
    for task in &ordered_tasks {
        if let Some(sp) = task
            .config
            .get("source")
            .and_then(|s| s.get("startup_position"))
        {
            if sp.get("mode").and_then(|v| v.as_str()) == Some("timestamp") {
                if let Some(ts) = sp.get("timestamp_ms").and_then(|v| v.as_i64()) {
                    if ts > 0 {
                        task_timestamps.push(ts);
                    }
                }
            }
        }
    }
    let earliest_ts_ms = task_timestamps.iter().copied().min();
    let base_src = base_task.config.get("source");
    let base_read_mode = base_src
        .and_then(|s| s.get("read_mode"))
        .and_then(|v| v.as_str())
        .unwrap_or("full_and_incremental")
        .to_string();
    let base_startup_pos = base_src
        .and_then(|s| s.get("startup_position"))
        .cloned()
        .unwrap_or_else(|| json!({ "mode": "initial" }));

    let (read_mode, startup_position) = match opts.startup_mode_choice.as_str() {
        "custom_timestamp" => {
            if let Some(ts) = opts.custom_timestamp_ms.filter(|&v| v > 0) {
                (
                    "incremental_only".to_string(),
                    json!({ "mode": "timestamp", "timestamp_ms": ts }),
                )
            } else {
                errors.push("选择自定义增量时间点时必须提供有效时间戳".to_string());
                (
                    "incremental_only".to_string(),
                    json!({ "mode": "latest_offset" }),
                )
            }
        }
        "latest" => (
            "incremental_only".to_string(),
            json!({ "mode": "latest_offset" }),
        ),
        "initial" => (
            "full_and_incremental".to_string(),
            json!({ "mode": "initial" }),
        ),
        _ => {
            if let Some(ts) = earliest_ts_ms {
                if task_timestamps.len() < ordered_tasks.len() {
                    warnings.push(
                        "部分原任务未配置时间戳起始位点，已统一取其余任务中最早时间戳作为增量起点；若部分表尚未完成存量初始化，请切换为「全量 + 增量」".to_string(),
                    );
                }
                (
                    "incremental_only".to_string(),
                    json!({ "mode": "timestamp", "timestamp_ms": ts }),
                )
            } else {
                (base_read_mode, base_startup_pos)
            }
        }
    };

    let default_name = format!(
        "{}→{} 合并同步（{}任务）",
        src_ds.name,
        tgt_ds.name,
        ordered_tasks.len()
    );
    let final_name: String = opts
        .new_name
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
        .unwrap_or(default_name)
        .chars()
        .take(160)
        .collect();
    let source_names_str = ordered_tasks
        .iter()
        .map(|t| t.name.as_str())
        .collect::<Vec<_>>()
        .join("、");
    let auto_desc = format!(
        "[合并自 {} 个实时任务：{}]",
        ordered_tasks.len(),
        source_names_str
    );
    let final_desc: String = opts
        .description
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
        .unwrap_or(auto_desc)
        .chars()
        .take(500)
        .collect();
    let eff_rg_id = opts.resource_group_id.or(base_task.resource_group_id);

    let ordered_overrides: Vec<Value> = override_order
        .iter()
        .filter_map(|k| overrides_by_key.get(k).cloned())
        .collect();

    let base_rec = base_task.config.get("reconcile");
    let mut merged_reconcile_overrides: Vec<Value> = Vec::new();
    let mut seen_rec_ov_keys: HashSet<(String, String)> = HashSet::new();
    for task in &ordered_tasks {
        if let Some(ovs) = task
            .config
            .get("reconcile")
            .and_then(|r| r.get("table_overrides"))
            .and_then(|v| v.as_array())
        {
            for ov in ovs {
                let sdb = ov
                    .get("source_db")
                    .and_then(|v| v.as_str())
                    .map(str::trim)
                    .unwrap_or("");
                let stbl = ov
                    .get("source_table")
                    .and_then(|v| v.as_str())
                    .map(str::trim)
                    .unwrap_or("");
                if sdb.is_empty() || stbl.is_empty() {
                    continue;
                }
                let rk = (sdb.to_ascii_lowercase(), stbl.to_ascii_lowercase());
                if seen_rec_ov_keys.insert(rk) {
                    merged_reconcile_overrides.push(ov.clone());
                }
            }
        }
    }
    let mut reconcile_obj = Map::new();
    reconcile_obj.insert("enabled".to_string(), resolved_settings["reconcile_enabled"].clone());
    reconcile_obj.insert(
        "mode".to_string(),
        json!(base_rec
            .and_then(|r| r.get("mode"))
            .and_then(|v| v.as_str())
            .unwrap_or("row_count")),
    );
    if let Some(v) = base_rec.and_then(|r| r.get("schedule_cron")).filter(|v| !v.is_null()) {
        reconcile_obj.insert("schedule_cron".to_string(), v.clone());
    }
    if let Some(v) = base_rec
        .and_then(|r| r.get("schedule_interval_mins"))
        .filter(|v| !v.is_null())
    {
        reconcile_obj.insert("schedule_interval_mins".to_string(), v.clone());
    }
    if let Some(v) = base_rec.and_then(|r| r.get("source_filter")).filter(|v| !v.is_null()) {
        reconcile_obj.insert("source_filter".to_string(), v.clone());
    }
    if let Some(v) = base_rec.and_then(|r| r.get("target_filter")).filter(|v| !v.is_null()) {
        reconcile_obj.insert("target_filter".to_string(), v.clone());
    }
    reconcile_obj.insert(
        "lag_tolerance_secs".to_string(),
        json!(base_rec
            .and_then(|r| r.get("lag_tolerance_secs"))
            .and_then(|v| v.as_i64())
            .unwrap_or(120)),
    );
    reconcile_obj.insert(
        "max_concurrency".to_string(),
        json!(base_rec
            .and_then(|r| r.get("max_concurrency"))
            .and_then(|v| v.as_i64())
            .unwrap_or(2)),
    );
    reconcile_obj.insert(
        "table_overrides".to_string(),
        Value::Array(merged_reconcile_overrides),
    );

    let mut merged_config = json!({
        "task_type": "whole_db",
        "source": {
            "engine_type": src_ds.engine_type,
            "data_source_id": src_ds.id,
            "extra_data_source_ids": [],
            "scope_mode": merged_scope_mode,
            "database_rules": merged_database_rules,
            "selected_tables": merged_selected_tables,
            "read_mode": read_mode,
            "startup_position": startup_position,
            "consistency": resolved_settings["consistency"],
            "filtered_ops": resolved_settings["filtered_ops"],
            "timezone": resolved_settings["timezone"],
            "sync_ghost_temp_tables": resolved_settings["sync_ghost_temp_tables"],
            "snapshot_fetch_size": snapshot_fetch_size,
            "advanced_params": merged_src_adv,
        },
        "target": {
            "engine_type": tgt_ds.engine_type,
            "data_source_id": tgt_ds.id,
            "write_mode": resolved_settings["write_mode"],
            "db_match_strategy": base_db_strat,
            "custom_db_name": base_custom_db,
            "table_match_strategy": base_tbl_strat,
            "custom_table_template": base_custom_tbl_tpl,
            "case_strategy": eff_case,
            "system_metadata": resolved_settings["system_metadata"],
            "table_overrides": ordered_overrides,
            "field_mappings": merged_global_field_mappings,
            "advanced_params": merged_tgt_adv,
        },
        "reconcile": Value::Object(reconcile_obj),
        "runtime": {
            "resource_alloc_mode": "by_phase",
            "snapshot_resource": {
                "manager_spec": snap_jm,
                "worker_spec": snap_tm,
                "parallelism": snap_parallelism,
            },
            "incremental_resource": {
                "manager_spec": inc_jm,
                "worker_spec": inc_tm,
                "parallelism": inc_parallelism,
            },
            "ddl_policy": resolved_settings["ddl_policy"],
            "checkpoint_interval_secs": cp_secs,
            "write_error_policy": resolved_settings["write_error_policy"],
            "max_restart_attempts": restart_attempts,
            "lag_alert_threshold_secs": lag_threshold,
            "advanced_params": merged_rt_adv,
        },
    });

    if src_ds.engine_type.eq_ignore_ascii_case("doris") {
        if let Some(di) = base_src
            .and_then(|s| s.get("doris_incremental"))
            .filter(|v| v.is_object())
        {
            if let Some(src_obj) = merged_config.get_mut("source").and_then(|v| v.as_object_mut()) {
                src_obj.insert("doris_incremental".to_string(), di.clone());
            }
        }
    }

    // Safety guard: Doris 2PC (exactly_once) vs group_commit mutual exclusion
    if has_doris_2pc_group_commit_conflict(&merged_config) {
        errors.push("Doris 2PC (exactly_once) 与 group_commit 不可同时启用".to_string());
    }

    let source_tasks_json: Vec<Value> = ordered_tasks
        .iter()
        .map(|t| {
            let tdb = t
                .config
                .get("target")
                .and_then(|tg| tg.get("custom_db_name"))
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or("(同源库)");
            json!({
                "id": t.id,
                "task_uid": t.task_uid,
                "name": t.name,
                "status": t.status,
                "scope_mode": task_scope_mode(t),
                "table_count": task_table_count(t),
                "target_db": tdb,
                "is_base": t.id == base_task.id,
            })
        })
        .collect();

    let can_merge = errors.is_empty();
    Ok(json!({
        "can_merge": can_merge,
        "errors": errors,
        "warnings": warnings,
        "base_task_id": base_task.id,
        "source_data_source_id": src_ds.id,
        "source_data_source_name": src_ds.name,
        "target_data_source_id": tgt_ds.id,
        "target_data_source_name": tgt_ds.name,
        "source_engine": src_ds.engine_type,
        "target_engine": tgt_ds.engine_type,
        "suggested_name": final_name,
        "suggested_description": final_desc,
        "suggested_resource_group_id": eff_rg_id,
        "scope_mode": merged_scope_mode,
        "earliest_timestamp_ms": earliest_ts_ms,
        "source_tasks": source_tasks_json,
        "conflicts": conflicts,
        "duplicate_source_tables": duplicate_source_tables,
        "target_collisions": target_collisions,
        "summary": {
            "merged_task_count": ordered_tasks.len(),
            "selected_table_count": merged_selected_tables.len(),
            "database_rule_count": merged_database_rules.len(),
            "duplicate_table_count": duplicate_source_tables.len(),
            "cross_target_db_table_count": cross_target_db_count,
            "target_collision_count": target_collisions.len(),
            "table_override_count": overrides_by_key.len(),
            "conflict_count": conflicts.len(),
            "primary_target_db": base_custom_db.unwrap_or_else(|| "(同源库)".to_string()),
            "read_mode": read_mode,
            "startup_mode": startup_position.get("mode").and_then(|v| v.as_str()).unwrap_or("initial"),
            "startup_timestamp_ms": startup_position.get("timestamp_ms").and_then(|v| v.as_i64()),
        },
        "merged_config": if can_merge { merged_config } else { Value::Null },
    }))
}

fn row_to_merge_task(r: &DbRow) -> ApiResult<MergeTaskInput> {
    Ok(MergeTaskInput {
        id: r.get_i64("id")?,
        task_uid: r.get_str("task_uid").unwrap_or_default(),
        name: r.get_str("name").unwrap_or_default(),
        sync_mode: r.get_str("sync_mode").unwrap_or_default(),
        task_type: r.get_str("task_type").unwrap_or_default(),
        status: r.get_str("status").unwrap_or_default(),
        source_ds_id: r.get_i64("source_ds_id")?,
        target_ds_id: r.get_i64("target_ds_id")?,
        resource_group_id: r.get_opt_i64("resource_group_id").ok().flatten(),
        config: r.get_json("config_json"),
    })
}

async fn load_merge_inputs(
    state: &AppState,
    user: &AuthUser,
    pid: i64,
    task_ids: &[i64],
    resource_group_id: Option<i64>,
) -> ApiResult<(Vec<MergeTaskInput>, MergeDataSourceInfo, MergeDataSourceInfo)> {
    let mut unique_ids: Vec<i64> = Vec::new();
    for &id in task_ids {
        if !unique_ids.contains(&id) {
            unique_ids.push(id);
        }
    }
    if unique_ids.len() < 2 {
        return Err(ApiError::unprocessable(
            "请至少选择 2 个不同的实时同步任务进行合并",
        ));
    }
    if unique_ids.len() > MAX_MERGE_TASKS {
        return Err(ApiError::unprocessable(format!(
            "单次最多合并 {} 个任务",
            MAX_MERGE_TASKS
        )));
    }

    let mut ordered: Vec<MergeTaskInput> = Vec::with_capacity(unique_ids.len());
    let mut missing: Vec<i64> = Vec::new();
    for &tid in &unique_ids {
        if let Some(row) = state
            .db
            .fetch_optional(
                "SELECT * FROM sync_tasks WHERE id = ? AND project_id = ?",
                vec![tid.into(), pid.into()],
            )
            .await?
        {
            require_resource_perm(&state.db, user, pid, "task", tid, "read", "task:read").await?;
            ordered.push(row_to_merge_task(&row)?);
        } else {
            missing.push(tid);
        }
    }
    if !missing.is_empty() {
        return Err(ApiError::not_found(format!(
            "以下任务不存在或不属于当前项目: {:?}",
            missing
        )));
    }

    let src_ids: HashSet<i64> = ordered.iter().map(|t| t.source_ds_id).collect();
    let tgt_ids: HashSet<i64> = ordered.iter().map(|t| t.target_ds_id).collect();
    if src_ids.len() > 1 || tgt_ids.len() > 1 {
        return Err(ApiError::unprocessable(
            "所选任务的源数据源或目标数据源不一致，仅支持合并「同源数据源 + 同目标数据源」的实时任务",
        ));
    }

    let src_row = state
        .db
        .fetch_optional(
            "SELECT id, name, engine_type, allowed_role FROM data_sources WHERE id = ? AND project_id = ?",
            vec![ordered[0].source_ds_id.into(), pid.into()],
        )
        .await?
        .ok_or_else(|| ApiError::not_found("原任务关联的源数据源不存在"))?;
    let tgt_row = state
        .db
        .fetch_optional(
            "SELECT id, name, engine_type, allowed_role FROM data_sources WHERE id = ? AND project_id = ?",
            vec![ordered[0].target_ds_id.into(), pid.into()],
        )
        .await?
        .ok_or_else(|| ApiError::not_found("原任务关联的目标数据源不存在"))?;
    require_resource_perm(
        &state.db,
        user,
        pid,
        "datasource",
        ordered[0].source_ds_id,
        "read",
        "datasource:read",
    )
    .await?;
    require_resource_perm(
        &state.db,
        user,
        pid,
        "datasource",
        ordered[0].target_ds_id,
        "read",
        "datasource:read",
    )
    .await?;
    crate::api::datasources::validate_file_data_source_access_by_id(
        state,
        user,
        pid,
        ordered[0].source_ds_id,
        &src_row.get_str("engine_type").unwrap_or_default(),
    )
    .await?;
    crate::api::datasources::validate_file_data_source_access_by_id(
        state,
        user,
        pid,
        ordered[0].target_ds_id,
        &tgt_row.get_str("engine_type").unwrap_or_default(),
    )
    .await?;

    if let Some(rg_id) = resource_group_id {
        crate::api::middleware::verify_resource_group_accessible(&state.db, pid, rg_id).await?;
    }

    let src_ds = MergeDataSourceInfo {
        id: src_row.get_i64("id")?,
        name: src_row.get_str("name").unwrap_or_default(),
        engine_type: src_row.get_str("engine_type").unwrap_or_default(),
        allowed_role: src_row
            .get_opt_str("allowed_role")
            .ok()
            .flatten()
            .unwrap_or_else(|| "both".to_string()),
    };
    let tgt_ds = MergeDataSourceInfo {
        id: tgt_row.get_i64("id")?,
        name: tgt_row.get_str("name").unwrap_or_default(),
        engine_type: tgt_row.get_str("engine_type").unwrap_or_default(),
        allowed_role: tgt_row
            .get_opt_str("allowed_role")
            .ok()
            .flatten()
            .unwrap_or_else(|| "both".to_string()),
    };

    Ok((ordered, src_ds, tgt_ds))
}

async fn preview_merge_realtime_tasks(
    State(state): State<AppState>,
    user: AuthUser,
    Path(pid): Path<i64>,
    Json(body): Json<RealtimeTaskMergePreviewIn>,
) -> ApiResult<Json<Value>> {
    require_project_perm(&state.db, &user, pid, "task:read").await?;
    let (tasks, src_ds, tgt_ds) =
        load_merge_inputs(&state, &user, pid, &body.task_ids, body.resource_group_id).await?;
    let opts = MergePlanOptions {
        base_task_id: body.base_task_id,
        new_name: body.name,
        description: body.description,
        resource_group_id: body.resource_group_id,
        resolutions: body.resolutions.unwrap_or_default(),
        startup_mode_choice: body.startup_mode_choice,
        custom_timestamp_ms: body.custom_timestamp_ms,
    };
    let plan = build_realtime_merge_plan(&tasks, &src_ds, &tgt_ds, &opts)?;
    Ok(Json(plan))
}

async fn merge_realtime_tasks(
    State(state): State<AppState>,
    user: AuthUser,
    Path(pid): Path<i64>,
    headers: HeaderMap,
    Json(body): Json<RealtimeTaskMergeIn>,
) -> ApiResult<Json<Value>> {
    require_project_perm(&state.db, &user, pid, "task:write").await?;
    let trimmed_name = body.name.trim();
    if trimmed_name.is_empty() {
        return Err(ApiError::unprocessable("请填写合并后的新任务名称"));
    }

    let (tasks, src_ds, tgt_ds) =
        load_merge_inputs(&state, &user, pid, &body.task_ids, body.resource_group_id).await?;
    let opts = MergePlanOptions {
        base_task_id: body.base_task_id,
        new_name: Some(trimmed_name.to_string()),
        description: body.description,
        resource_group_id: body.resource_group_id,
        resolutions: body.resolutions.unwrap_or_default(),
        startup_mode_choice: body.startup_mode_choice,
        custom_timestamp_ms: body.custom_timestamp_ms,
    };
    let plan = build_realtime_merge_plan(&tasks, &src_ds, &tgt_ds, &opts)?;
    let can_merge = plan
        .get("can_merge")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    let merged_config = plan.get("merged_config").filter(|v| v.is_object());
    if !can_merge || merged_config.is_none() {
        let errs = plan
            .get("errors")
            .and_then(|v| v.as_array())
            .map(|a| {
                a.iter()
                    .filter_map(|x| x.as_str())
                    .collect::<Vec<_>>()
                    .join("；")
            })
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "合并校验未通过".to_string());
        return Err(ApiError::unprocessable(errs));
    }
    let merged_config = merged_config.unwrap();

    let eff_rg_id = match body
        .resource_group_id
        .or_else(|| plan.get("suggested_resource_group_id").and_then(|v| v.as_i64()))
    {
        Some(id) => Some(id),
        None => state
            .db
            .fetch_optional("SELECT id FROM resource_groups WHERE name = 'default'", vec![])
            .await?
            .and_then(|r| r.get_i64("id").ok()),
    };

    let task_uid = format!("rcdc-{}", &uuid::Uuid::new_v4().simple().to_string()[..12]);
    let final_name: String = trimmed_name.chars().take(160).collect();
    let final_desc = plan
        .get("suggested_description")
        .and_then(|v| v.as_str())
        .map(ToString::to_string);
    let cfg_json = serde_json::to_string(merged_config)?;
    let owners_json = serde_json::to_string(&vec![user.id])?;
    let alerts_json = "[]".to_string();
    let now = now_iso();

    let id = state
        .db
        .insert_returning_id(
            "INSERT INTO sync_tasks \
             (task_uid, project_id, name, description, sync_mode, task_type, config_mode, source_engine, target_engine, source_ds_id, target_ds_id, resource_group_id, status, is_submitted, current_version, owner_ids_json, config_json, schedule_json, alert_rule_ids_json, creator_id, creator_name, created_at, updated_at) \
             VALUES (?, ?, ?, ?, 'realtime', 'whole_db', 'form', ?, ?, ?, ?, ?, 'draft', 0, 1, ?, ?, NULL, ?, ?, ?, ?, ?)",
            vec![
                task_uid.into(),
                pid.into(),
                final_name.into(),
                final_desc.into(),
                src_ds.engine_type.clone().into(),
                tgt_ds.engine_type.clone().into(),
                src_ds.id.into(),
                tgt_ds.id.into(),
                eff_rg_id.into(),
                owners_json.into(),
                cfg_json.clone().into(),
                alerts_json.into(),
                Some(user.id).into(),
                Some(user.display_name.clone()).into(),
                now.clone().into(),
                now.clone().into(),
            ],
        )
        .await?;

    let source_ids: Vec<i64> = tasks.iter().map(|t| t.id).collect();
    let source_names: Vec<String> = tasks.iter().map(|t| t.name.clone()).collect();
    let commit_msg = format!(
        "合并自 {} 个实时任务（IDs: {}）",
        tasks.len(),
        source_ids
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join(",")
    );

    state
        .db
        .execute(
            "INSERT INTO sync_task_versions (task_id, version, source_ds_id, target_ds_id, config_json, schedule_json, commit_message, is_submitted, created_by, created_by_name, created_at) \
             VALUES (?, 1, ?, ?, ?, NULL, ?, 0, ?, ?, ?)",
            vec![
                id.into(),
                Some(src_ds.id).into(),
                Some(tgt_ds.id).into(),
                cfg_json.into(),
                commit_msg.into(),
                Some(user.id).into(),
                Some(user.display_name.clone()).into(),
                now.into(),
            ],
        )
        .await?;

    let conflict_fields: Vec<String> = plan
        .get("conflicts")
        .and_then(|v| v.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|c| c.get("field").and_then(|f| f.as_str()).map(ToString::to_string))
                .collect()
        })
        .unwrap_or_default();
    record_audit(
        &state.db,
        Some(pid),
        Some(user.id),
        Some(&user.username),
        extract_client_ip(&headers).as_deref(),
        "task.merge",
        "task",
        Some(id),
        json!({
            "source_task_ids": source_ids,
            "source_task_names": source_names,
            "base_task_id": plan["base_task_id"],
            "merged_table_count": plan["summary"]["selected_table_count"],
            "merged_rule_count": plan["summary"]["database_rule_count"],
            "duplicate_table_count": plan["summary"]["duplicate_table_count"],
            "cross_target_db_table_count": plan["summary"]["cross_target_db_table_count"],
            "conflict_fields": conflict_fields,
        }),
    )
    .await;

    let row = state
        .db
        .fetch_optional("SELECT * FROM sync_tasks WHERE id = ?", vec![id.into()])
        .await?
        .ok_or_else(|| ApiError::internal("failed to reload merged task"))?;

    Ok(Json(json!({
        "task": serialize_task(&row),
        "source_task_ids": source_ids,
        "summary": plan["summary"],
        "warnings": plan["warnings"],
    })))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mk_ds(id: i64, name: &str, engine: &str) -> MergeDataSourceInfo {
        MergeDataSourceInfo {
            id,
            name: name.to_string(),
            engine_type: engine.to_string(),
            allowed_role: "both".to_string(),
        }
    }

    fn mk_task(id: i64, name: &str, cfg: Value) -> MergeTaskInput {
        MergeTaskInput {
            id,
            task_uid: format!("rcdc-t{}", id),
            name: name.to_string(),
            sync_mode: "realtime".to_string(),
            task_type: "whole_db".to_string(),
            status: "draft".to_string(),
            source_ds_id: 10,
            target_ds_id: 20,
            resource_group_id: Some(1),
            config: cfg,
        }
    }

    fn default_opts() -> MergePlanOptions {
        MergePlanOptions {
            base_task_id: None,
            new_name: None,
            description: None,
            resource_group_id: None,
            resolutions: Map::new(),
            startup_mode_choice: "auto_earliest".to_string(),
            custom_timestamp_ms: None,
        }
    }

    #[test]
    fn merges_cross_target_db_tasks_dedups_tables_and_detects_collisions() {
        let src = mk_ds(10, "MySQL-CRM", "mysql");
        let tgt = mk_ds(20, "Doris-DW", "doris");

        let t1 = mk_task(
            1,
            "CRM主库同步",
            json!({
                "source": {
                    "scope_mode": "selected_tables",
                    "selected_tables": [
                        {"database": "crm_a", "table": "orders"},
                        {"database": "crm_a", "table": "users"}
                    ],
                    "startup_position": {"mode": "timestamp", "timestamp_ms": 1700000200000i64},
                    "filtered_ops": ["delete"]
                },
                "target": {
                    "db_match_strategy": "custom",
                    "custom_db_name": "ods_crm",
                    "table_overrides": [{
                        "source_db": "crm_a",
                        "source_table": "orders",
                        "excluded_columns": ["secret"],
                        "custom_sql": "SELECT id, name FROM crm_a.orders"
                    }]
                }
            }),
        );
        let t2 = mk_task(
            2,
            "CRM账单库同步",
            json!({
                "source": {
                    "scope_mode": "selected_tables",
                    "selected_tables": [
                        {"database": "crm_a", "table": "users"},
                        {"database": "crm_b", "table": "invoices"}
                    ],
                    "startup_position": {"mode": "timestamp", "timestamp_ms": 1700000100000i64},
                    "filtered_ops": []
                },
                "target": {
                    "db_match_strategy": "custom",
                    "custom_db_name": "ods_billing"
                }
            }),
        );

        let plan = build_realtime_merge_plan(&[t1, t2], &src, &tgt, &default_opts()).unwrap();
        assert_eq!(plan["can_merge"], true);
        assert_eq!(plan["base_task_id"], 1);
        assert_eq!(plan["summary"]["selected_table_count"], 3);
        assert_eq!(plan["summary"]["duplicate_table_count"], 1);
        assert_eq!(plan["summary"]["cross_target_db_table_count"], 1);
        assert_eq!(plan["summary"]["startup_timestamp_ms"], 1700000100000i64);
        assert_eq!(plan["conflicts"].as_array().unwrap().len(), 1);
        assert_eq!(plan["conflicts"][0]["field"], "filtered_ops");

        let ovs = plan["merged_config"]["target"]["table_overrides"]
            .as_array()
            .unwrap();
        let inv_ov = ovs
            .iter()
            .find(|o| o["source_table"] == "invoices")
            .expect("cross-target-db override synthesized");
        assert_eq!(inv_ov["target_db"], "ods_billing");
        let ord_ov = ovs
            .iter()
            .find(|o| o["source_table"] == "orders")
            .expect("existing override preserved");
        assert_eq!(ord_ov["custom_sql"], "SELECT id, name FROM crm_a.orders");
    }

    #[test]
    fn rejects_mixed_scope_modes_and_applies_conflict_resolutions() {
        let src = mk_ds(10, "MySQL-A", "mysql");
        let tgt = mk_ds(20, "Doris-A", "doris");

        let t_tbl = mk_task(
            1,
            "指定表任务",
            json!({
                "source": {
                    "scope_mode": "selected_tables",
                    "selected_tables": [{"database": "db1", "table": "t1"}]
                },
                "target": {}
            }),
        );
        let t_rule = mk_task(
            2,
            "按库正则任务",
            json!({
                "source": {
                    "scope_mode": "selected_databases",
                    "database_rules": [{"database": "db2", "table_regex": ".*"}]
                },
                "target": {}
            }),
        );
        assert!(build_realtime_merge_plan(&[t_tbl.clone(), t_rule], &src, &tgt, &default_opts()).is_err());

        let t_tbl2 = mk_task(
            3,
            "指定表任务2",
            json!({
                "source": {
                    "scope_mode": "selected_tables",
                    "selected_tables": [{"database": "db2", "table": "t1"}],
                    "filtered_ops": ["delete"]
                },
                "target": {}
            }),
        );
        let mut opts = default_opts();
        opts.resolutions
            .insert("filtered_ops".to_string(), json!(["delete"]));
        let plan = build_realtime_merge_plan(&[t_tbl, t_tbl2], &src, &tgt, &opts).unwrap();
        assert_eq!(plan["merged_config"]["source"]["filtered_ops"], json!(["delete"]));
    }

    #[test]
    fn srv24_validates_resolutions_preserves_reconcile_case_ov_mappings_and_group_commit() {
        let src = mk_ds(10, "MySQL-A", "mysql");
        let tgt = mk_ds(20, "Doris-A", "doris");

        let t1 = mk_task(
            1,
            "Task1",
            json!({
                "source": {
                    "scope_mode": "selected_tables",
                    "selected_tables": [{"database": "app", "table": "Orders"}],
                    "consistency": "exactly_once"
                },
                "target": {
                    "case_strategy": "lower",
                    "field_mappings": [{"source_column": "a", "target_column": "b"}],
                    "advanced_params": {"group_commit": "off_mode"}
                },
                "reconcile": {
                    "enabled": true,
                    "mode": "checksum",
                    "schedule_cron": "0 0 3 * * ? *",
                    "schedule_interval_mins": 60,
                    "source_filter": "deleted = 0",
                    "target_filter": "deleted = 0",
                    "table_overrides": [{"source_db": "app", "source_table": "Orders", "mode": "row_count"}]
                }
            }),
        );
        let t2 = mk_task(
            2,
            "Task2",
            json!({
                "source": {
                    "scope_mode": "selected_tables",
                    "selected_tables": [{"database": "app", "table": "Users"}],
                    "consistency": "exactly_once"
                },
                "target": {
                    "case_strategy": "keep_source",
                    "field_mappings": [{"source_column": "x", "target_column": "y"}]
                },
                "reconcile": {
                    "enabled": true,
                    "table_overrides": [{"source_db": "app", "source_table": "Users", "mode": "checksum"}]
                }
            }),
        );

        // 1. Invalid resolution enum must fail with error
        let mut bad_opts = default_opts();
        bad_opts
            .resolutions
            .insert("write_mode".into(), json!("invalid_mode"));
        assert!(build_realtime_merge_plan(&[t1.clone(), t2.clone()], &src, &tgt, &bad_opts).is_err());

        let mut bad_ddl = default_opts();
        bad_ddl
            .resolutions
            .insert("ddl_policy".into(), json!({ "add_column": "drop_all" }));
        assert!(build_realtime_merge_plan(&[t1.clone(), t2.clone()], &src, &tgt, &bad_ddl).is_err());

        // 2. Valid merge: case-sensitive target override, top-level field_mappings lifted for whole_db,
        // reconcile fields preserved & overrides merged, group_commit="off_mode" allowed with exactly_once
        let mut ok_opts = default_opts();
        ok_opts
            .resolutions
            .insert("case_strategy".into(), json!("lower"));
        let plan = build_realtime_merge_plan(&[t1, t2], &src, &tgt, &ok_opts).unwrap();
        assert_eq!(plan["can_merge"], true, "off_mode must not false-positive: {:?}", plan["errors"]);

        let rec = &plan["merged_config"]["reconcile"];
        assert_eq!(rec["schedule_cron"], "0 0 3 * * ? *");
        assert_eq!(rec["schedule_interval_mins"], 60);
        assert_eq!(rec["source_filter"], "deleted = 0");
        assert_eq!(rec["target_filter"], "deleted = 0");
        assert_eq!(rec["table_overrides"].as_array().unwrap().len(), 2);

        let ovs = plan["merged_config"]["target"]["table_overrides"]
            .as_array()
            .unwrap();
        let users_ov = ovs.iter().find(|o| o["source_table"] == "Users").unwrap();
        // Original task 2 used keep_source -> "Users", merged uses lower -> "users": exact `!=` must emit override!
        assert_eq!(users_ov["target_table"], "Users");
        assert_eq!(users_ov["field_mappings"][0]["target_column"], "y");
        let orders_ov = ovs.iter().find(|o| o["source_table"] == "Orders").unwrap();
        assert_eq!(orders_ov["field_mappings"][0]["target_column"], "b");

        // 3. Merging database_rules with same db_pat and different exclude_table_regex emits warning
        let r1 = mk_task(
            3,
            "Rule1",
            json!({
                "source": {
                    "scope_mode": "selected_databases",
                    "database_rules": [{"database": "shop", "table_regex": ".*", "exclude_table_regex": "^tmp_"}]
                },
                "target": {}
            }),
        );
        let r2 = mk_task(
            4,
            "Rule2",
            json!({
                "source": {
                    "scope_mode": "selected_databases",
                    "database_rules": [{"database": "shop", "table_regex": ".*", "exclude_table_regex": "^bak_"}]
                },
                "target": {}
            }),
        );
        let rplan = build_realtime_merge_plan(&[r1, r2], &src, &tgt, &default_opts()).unwrap();
        assert!(
            rplan["warnings"]
                .as_array()
                .unwrap()
                .iter()
                .any(|w| w.as_str().unwrap_or("").contains("排除表正则")),
            "expected warning for differing exclude_table_regex, got {:?}",
            rplan["warnings"]
        );
    }

    #[test]
    fn selected_databases_preserves_matching_field_mappings_and_flags_mismatch() {
        let src = mk_ds(1, "src", "mysql");
        let tgt = mk_ds(2, "tgt", "doris");
        let fm = json!([
            { "source_column": "user_id", "target_column": "uid" }
        ]);
        let r1 = mk_task(
            10,
            "DbRuleA",
            json!({
                "source": {
                    "scope_mode": "selected_databases",
                    "database_rules": [{ "database": "db_a", "table_regex": ".*" }]
                },
                "target": { "field_mappings": fm }
            }),
        );
        let r2_same = mk_task(
            11,
            "DbRuleB",
            json!({
                "source": {
                    "scope_mode": "selected_databases",
                    "database_rules": [{ "database": "db_b", "table_regex": ".*" }]
                },
                "target": { "field_mappings": fm }
            }),
        );
        let plan_ok = build_realtime_merge_plan(&[r1.clone(), r2_same], &src, &tgt, &default_opts()).unwrap();
        assert_eq!(plan_ok["can_merge"], true, "identical mappings must merge cleanly: {:?}", plan_ok["errors"]);
        assert_eq!(plan_ok["merged_config"]["target"]["field_mappings"], fm);

        let r2_diff = mk_task(
            12,
            "DbRuleC",
            json!({
                "source": {
                    "scope_mode": "selected_databases",
                    "database_rules": [{ "database": "db_c", "table_regex": ".*" }]
                },
                "target": { "field_mappings": [] }
            }),
        );
        let plan_err = build_realtime_merge_plan(&[r1, r2_diff], &src, &tgt, &default_opts()).unwrap();
        assert_eq!(plan_err["can_merge"], false, "conflicting global field_mappings on selected_databases must block merge");
    }
}
