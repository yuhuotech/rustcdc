use crate::api::middleware::require_project_perm;
use crate::domain::rbac::AuthUser;
use crate::error::ApiResult;
use crate::AppState;
use axum::{
    extract::{Path, Query, State},
    routing::get,
    Json, Router,
};
use rustcdc_protocol::{
    FieldMappingItem, LineageEdge, LineageFieldEdge, LineageGraphResponse, LineageNode,
    OfflineTaskConfig, RealtimeTaskConfig,
};
use rustcdc_schema::resolve_target_names;
use serde::Deserialize;
use std::collections::{BTreeMap, HashMap, HashSet};

pub fn router() -> Router<AppState> {
    Router::new().route("/projects/{pid}/lineage", get(get_project_lineage))
}

#[derive(Deserialize, Default)]
struct LineageQuery {
    /// "table" (default) | "database"
    granularity: Option<String>,
    engine_type: Option<String>,
    data_source_id: Option<i64>,
    keyword: Option<String>,
}

struct RawLineageLink {
    source_ds_id: i64,
    source_db: String,
    source_table: Option<String>,
    target_db: String,
    target_table: Option<String>,
    field_mappings: Vec<LineageFieldEdge>,
}

fn to_field_edges(items: &[FieldMappingItem]) -> Vec<LineageFieldEdge> {
    items
        .iter()
        .map(|m| LineageFieldEdge {
            source_column: m
                .source_column
                .clone()
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| {
                    m.constant_expr
                        .as_deref()
                        .map(|c| format!("[const:{}]", c))
                        .unwrap_or_else(|| "(const)".to_string())
                }),
            target_column: m.target_column.clone(),
            transform: m.transform.clone().filter(|s| !s.trim().is_empty()),
            constant_expr: m.constant_expr.clone().filter(|s| !s.trim().is_empty()),
        })
        .collect()
}

fn make_node(
    granularity: &str,
    ds_id: i64,
    ds_name: &str,
    engine_type: &str,
    db: &str,
    table: Option<&str>,
) -> LineageNode {
    let clean_db = if db.trim().is_empty() { "default" } else { db.trim() };
    if granularity == "database" || table.is_none() {
        let id = format!("ds:{}:db:{}", ds_id, clean_db);
        LineageNode {
            id,
            label: format!("{} / {}", ds_name, clean_db),
            node_type: "database".to_string(),
            data_source_id: ds_id,
            data_source_name: ds_name.to_string(),
            engine_type: engine_type.to_string(),
            database: clean_db.to_string(),
            table: None,
        }
    } else {
        let tbl = table.unwrap_or_default().trim();
        let id = format!("ds:{}:tbl:{}.{}", ds_id, clean_db, tbl);
        LineageNode {
            id,
            label: format!("{}.{}", clean_db, tbl),
            node_type: "table".to_string(),
            data_source_id: ds_id,
            data_source_name: ds_name.to_string(),
            engine_type: engine_type.to_string(),
            database: clean_db.to_string(),
            table: Some(tbl.to_string()),
        }
    }
}

async fn get_project_lineage(
    State(state): State<AppState>,
    user: AuthUser,
    Path(pid): Path<i64>,
    Query(q): Query<LineageQuery>,
) -> ApiResult<Json<LineageGraphResponse>> {
    require_project_perm(&state.db, &user, pid, "task:read").await?;
    let denied_tasks =
        crate::api::middleware::load_denied_resource_ids(&state.db, &user, pid, "task", "read")
            .await?;
    let denied_ds = crate::api::middleware::load_denied_resource_ids(
        &state.db,
        &user,
        pid,
        "datasource",
        "read",
    )
    .await?;
    let granularity = match q.granularity.as_deref().map(str::trim) {
        Some("database") => "database",
        _ => "table",
    };

    let ds_rows = state
        .db
        .fetch_all(
            "SELECT id, name, engine_type FROM data_sources WHERE project_id = ?",
            vec![pid.into()],
        )
        .await?;
    let mut ds_map: HashMap<i64, (String, String)> = HashMap::new();
    for r in ds_rows {
        let id = r.get_i64("id").unwrap_or(0);
        if denied_ds.contains(&id) {
            continue;
        }
        let name = r.get_str("name").unwrap_or_else(|_| format!("ds#{}", id));
        let eng = r.get_str("engine_type").unwrap_or_default();
        ds_map.insert(id, (name, eng));
    }

    let task_rows = state
        .db
        .fetch_all(
            "SELECT id, name, sync_mode, status, source_engine, target_engine, source_ds_id, target_ds_id, config_json \
             FROM sync_tasks WHERE project_id = ? ORDER BY id ASC",
            vec![pid.into()],
        )
        .await?;

    let mut nodes: BTreeMap<String, LineageNode> = BTreeMap::new();
    let mut edges_map: BTreeMap<String, LineageEdge> = BTreeMap::new();

    for t in task_rows {
        let task_id = t.get_i64("id").unwrap_or(0);
        let src_ds_id = t.get_i64("source_ds_id").unwrap_or(0);
        let tgt_ds_id = t.get_i64("target_ds_id").unwrap_or(0);
        if denied_tasks.contains(&task_id)
            || denied_ds.contains(&src_ds_id)
            || denied_ds.contains(&tgt_ds_id)
        {
            continue;
        }
        let task_name = t.get_str("name").unwrap_or_default();
        let sync_mode = t.get_str("sync_mode").unwrap_or_default();
        let task_status = t.get_str("status").unwrap_or_else(|_| "draft".into());
        let src_ds_id = t.get_i64("source_ds_id").unwrap_or(0);
        let tgt_ds_id = t.get_i64("target_ds_id").unwrap_or(0);
        let src_eng_fallback = t.get_str("source_engine").unwrap_or_default();
        let tgt_eng_fallback = t.get_str("target_engine").unwrap_or_default();
        let cfg_val = t.get_json("config_json");

        let (tgt_ds_name, tgt_eng) = ds_map
            .get(&tgt_ds_id)
            .cloned()
            .unwrap_or_else(|| (format!("ds#{}", tgt_ds_id), tgt_eng_fallback));

        let mut raw_links: Vec<RawLineageLink> = Vec::new();

        if sync_mode == "realtime" {
            if let Ok(rt_cfg) = serde_json::from_value::<RealtimeTaskConfig>(cfg_val) {
                let mut source_ds_ids = vec![src_ds_id];
                for extra_id in &rt_cfg.source.extra_data_source_ids {
                    if *extra_id > 0 && !source_ds_ids.contains(extra_id) {
                        source_ds_ids.push(*extra_id);
                    }
                }
                let references_denied_ds = source_ds_ids.iter().any(|id| denied_ds.contains(id))
                    || rt_cfg
                        .source
                        .selected_tables
                        .iter()
                        .filter_map(|st| st.data_source_id)
                        .any(|id| denied_ds.contains(&id))
                    || rt_cfg
                        .source
                        .database_rules
                        .iter()
                        .filter_map(|r| r.data_source_id)
                        .any(|id| denied_ds.contains(&id));
                if references_denied_ds {
                    continue;
                }
                if !rt_cfg.source.selected_tables.is_empty() {
                    let top_fms = to_field_edges(&rt_cfg.target.field_mappings);
                    for st in &rt_cfg.source.selected_tables {
                        let (tdb, ttbl) =
                            resolve_target_names(&st.database, &st.table, &rt_cfg.target);
                        let ov = rt_cfg
                            .target
                            .table_overrides
                            .iter()
                            .find(|o| o.source_db == st.database && o.source_table == st.table);
                        let fms = match ov {
                            Some(o) if !o.field_mappings.is_empty() => {
                                to_field_edges(&o.field_mappings)
                            }
                            _ => top_fms.clone(),
                        };
                        let target_ds_ids: Vec<i64> = match st.data_source_id {
                            Some(id) if id > 0 => vec![id],
                            _ => source_ds_ids.clone(),
                        };
                        for s_ds in target_ds_ids {
                            raw_links.push(RawLineageLink {
                                source_ds_id: s_ds,
                                source_db: st.database.clone(),
                                source_table: Some(st.table.clone()),
                                target_db: tdb.clone(),
                                target_table: Some(ttbl.clone()),
                                field_mappings: fms.clone(),
                            });
                        }
                    }
                } else if !rt_cfg.source.database_rules.is_empty() {
                    for rule in &rt_cfg.source.database_rules {
                        let (tdb, _) = resolve_target_names(&rule.database, "_", &rt_cfg.target);
                        let target_ds_ids: Vec<i64> = match rule.data_source_id {
                            Some(id) if id > 0 => vec![id],
                            _ => source_ds_ids.clone(),
                        };
                        for s_ds in target_ds_ids {
                            raw_links.push(RawLineageLink {
                                source_ds_id: s_ds,
                                source_db: rule.database.clone(),
                                source_table: None,
                                target_db: tdb.clone(),
                                target_table: None,
                                field_mappings: vec![],
                            });
                        }
                    }
                } else {
                    raw_links.push(RawLineageLink {
                        source_ds_id: src_ds_id,
                        source_db: "default".to_string(),
                        source_table: None,
                        target_db: "default".to_string(),
                        target_table: None,
                        field_mappings: vec![],
                    });
                }
            }
        } else if let Ok(off_cfg) = serde_json::from_value::<OfflineTaskConfig>(cfg_val) {
            let sdb = if off_cfg.source.database.trim().is_empty() {
                "custom_sql".to_string()
            } else {
                off_cfg.source.database.clone()
            };
            let stbl = if off_cfg
                .source
                .custom_sql
                .as_deref()
                .is_some_and(|s| !s.trim().is_empty())
                && off_cfg.source.table.trim().is_empty()
            {
                "(custom_sql)".to_string()
            } else {
                off_cfg.source.table.clone()
            };
            let fms = to_field_edges(&off_cfg.field_mappings);
            raw_links.push(RawLineageLink {
                source_ds_id: src_ds_id,
                source_db: sdb,
                source_table: if stbl.trim().is_empty() {
                    None
                } else {
                    Some(stbl)
                },
                target_db: off_cfg.target.database.clone(),
                target_table: if off_cfg.target.table.trim().is_empty() {
                    None
                } else {
                    Some(off_cfg.target.table.clone())
                },
                field_mappings: fms,
            });
        }

        for RawLineageLink {
            source_ds_id: s_ds_id,
            source_db: sdb,
            source_table: stbl,
            target_db: tdb,
            target_table: ttbl,
            field_mappings: fms,
        } in raw_links
        {
            let (s_ds_name, s_eng) = ds_map
                .get(&s_ds_id)
                .cloned()
                .unwrap_or_else(|| (format!("ds#{}", s_ds_id), src_eng_fallback.clone()));

            let src_node = make_node(
                granularity,
                s_ds_id,
                &s_ds_name,
                &s_eng,
                &sdb,
                stbl.as_deref(),
            );
            let tgt_node = make_node(
                granularity,
                tgt_ds_id,
                &tgt_ds_name,
                &tgt_eng,
                &tdb,
                ttbl.as_deref(),
            );

            let edge_key = format!("t:{}:{}->{}", task_id, src_node.id, tgt_node.id);
            let src_id = src_node.id.clone();
            let tgt_id = tgt_node.id.clone();
            nodes.entry(src_id.clone()).or_insert(src_node);
            nodes.entry(tgt_id.clone()).or_insert(tgt_node);

            edges_map
                .entry(edge_key.clone())
                .and_modify(|existing| {
                    if existing.field_mappings.len() < 100 {
                        for fm in &fms {
                            if !existing.field_mappings.iter().any(|x| {
                                x.source_column == fm.source_column
                                    && x.target_column == fm.target_column
                            }) {
                                existing.field_mappings.push(fm.clone());
                            }
                        }
                    }
                })
                .or_insert(LineageEdge {
                    id: edge_key,
                    source_id: src_id,
                    target_id: tgt_id,
                    task_id,
                    task_name: task_name.clone(),
                    sync_mode: sync_mode.clone(),
                    task_status: task_status.clone(),
                    granularity: granularity.to_string(),
                    field_mappings: fms,
                });
        }
    }

    let eng_filter = q
        .engine_type
        .as_deref()
        .map(|s| s.trim().to_ascii_lowercase())
        .filter(|s| !s.is_empty());
    let kw_filter = q
        .keyword
        .as_deref()
        .map(|s| s.trim().to_ascii_lowercase())
        .filter(|s| !s.is_empty());

    let filtered_edges: Vec<LineageEdge> = edges_map
        .into_values()
        .filter(|e| {
            let s_node = nodes.get(&e.source_id);
            let t_node = nodes.get(&e.target_id);
            if let Some(ref ef) = eng_filter {
                let s_ok = s_node.is_some_and(|n| n.engine_type.to_ascii_lowercase() == *ef);
                let t_ok = t_node.is_some_and(|n| n.engine_type.to_ascii_lowercase() == *ef);
                if !s_ok && !t_ok {
                    return false;
                }
            }
            if let Some(ds_f) = q.data_source_id {
                let s_ok = s_node.is_some_and(|n| n.data_source_id == ds_f);
                let t_ok = t_node.is_some_and(|n| n.data_source_id == ds_f);
                if !s_ok && !t_ok {
                    return false;
                }
            }
            if let Some(ref kw) = kw_filter {
                let hay = format!(
                    "{} {} {} {} {}",
                    e.task_name,
                    s_node.map(|n| n.label.as_str()).unwrap_or(""),
                    s_node.map(|n| n.data_source_name.as_str()).unwrap_or(""),
                    t_node.map(|n| n.label.as_str()).unwrap_or(""),
                    t_node.map(|n| n.data_source_name.as_str()).unwrap_or(""),
                )
                .to_ascii_lowercase();
                if !hay.contains(kw) {
                    return false;
                }
            }
            true
        })
        .collect();

    let referenced_ids: HashSet<String> = filtered_edges
        .iter()
        .flat_map(|e| [e.source_id.clone(), e.target_id.clone()])
        .collect();
    let filtered_nodes: Vec<LineageNode> = nodes
        .into_values()
        .filter(|n| referenced_ids.contains(&n.id))
        .collect();

    Ok(Json(LineageGraphResponse {
        nodes: filtered_nodes,
        edges: filtered_edges,
    }))
}
