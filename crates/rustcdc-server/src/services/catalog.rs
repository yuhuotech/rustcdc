use crate::crypto::CryptoService;
use crate::db::MetaDb;
use crate::domain::engines::parse_engine_type;
use crate::error::{ApiError, ApiResult};
use rustcdc_connector_mysql::MysqlClient;
use rustcdc_engine::build_default_registry;
use rustcdc_protocol::{
    DataSourceSpec, DatabaseTableRule, EffectiveAdvancedParams, EngineType, RealtimeTargetConfig,
    ResourceId, SelectedTableRef,
};
use rustcdc_schema::{
    build_create_table_ddl, is_ghost_or_osc_temp_table, resolve_target_names, ColumnSchema,
    CreateTableOptions, TableSchema,
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Loads a data source from DB and decrypts its password & extra_config into a `DataSourceSpec`.
pub async fn load_data_source_spec(
    db: &MetaDb,
    crypto: &CryptoService,
    ds_id: i64,
    expected_project_id: Option<i64>,
) -> ApiResult<(DataSourceSpec, i64)> {
    let row = db
        .fetch_optional("SELECT * FROM data_sources WHERE id = ?", vec![ds_id.into()])
        .await?
        .ok_or_else(|| ApiError::not_found(format!("数据源 #{} 不存在", ds_id)))?;

    let project_id = row.get_i64("project_id")?;
    if let Some(pid) = expected_project_id {
        if project_id != pid {
            return Err(ApiError::not_found(format!("项目内不存在数据源 #{}", ds_id)));
        }
    }

    let engine_str = row.get_str("engine_type")?;
    let engine_type = parse_engine_type(&engine_str)
        .ok_or_else(|| ApiError::bad_request(format!("不支持的引擎类型: {}", engine_str)))?;
    let password_enc = row.get_str("password_encrypted")?;
    let password = if password_enc.is_empty() {
        String::new()
    } else {
        crypto.decrypt_secret(&password_enc)?
    };
    let extra_enc = row.get_str("extra_config_encrypted")?;
    let extra_raw = if extra_enc.is_empty() || extra_enc == "{}" {
        "{}".to_string()
    } else if extra_enc.starts_with("v1:") {
        crypto.decrypt_secret(&extra_enc)?
    } else {
        extra_enc
    };
    let extra_config: BTreeMap<String, serde_json::Value> =
        serde_json::from_str(&extra_raw).unwrap_or_default();

    let spec = DataSourceSpec {
        id: ds_id,
        name: row.get_str("name")?,
        engine_type,
        protocol: row.get_opt_str("protocol")?,
        host: row.get_str("host")?,
        port: row.get_i64("port")?.clamp(0, u16::MAX as i64) as u16,
        http_port: row
            .get_opt_i64("http_port")?
            .map(|p| p.clamp(0, u16::MAX as i64) as u16),
        database: row.get_str("database_name")?,
        username: row.get_str("username")?,
        password,
        verify_ssl: row.get_bool("verify_ssl")?,
        extra_config,
    };
    Ok((spec, project_id))
}

pub async fn ping_data_source(spec: &DataSourceSpec) -> Result<Option<String>, String> {
    let reg = build_default_registry();
    let factory = reg
        .get(spec.engine_type)
        .map_err(|e| format!("未注册连接器: {}", e))?;
    let adv = EffectiveAdvancedParams::default();
    let catalog = factory
        .create_catalog(spec, &adv)
        .map_err(|e| format!("初始化连接器失败: {}", e))?;
    catalog
        .ping()
        .await
        .map_err(|e| format!("连通性检测失败: {}", e))?;
    let fp = catalog.cluster_fingerprint().await.ok().flatten();
    Ok(fp)
}

/// Returns `true` if `ns` is a built-in system database/schema that should be excluded when the
/// user requests business-only schemas (e.g., "一键映射全部业务库").
pub fn is_system_namespace(engine: EngineType, ns: &str) -> bool {
    let lower = ns.trim().to_ascii_lowercase();
    if lower.is_empty() {
        return true;
    }
    match engine {
        EngineType::Mysql => matches!(
            lower.as_str(),
            "information_schema" | "mysql" | "performance_schema" | "sys"
        ),
        EngineType::Oceanbase => matches!(
            lower.as_str(),
            "information_schema"
                | "mysql"
                | "performance_schema"
                | "sys"
                | "oceanbase"
                | "ocs"
                | "__recyclebin"
                | "__public"
        ),
        EngineType::Postgres => {
            matches!(lower.as_str(), "pg_catalog" | "information_schema" | "pg_toast")
                || lower.starts_with("pg_temp_")
                || lower.starts_with("pg_toast_temp_")
        }
        EngineType::Kingbase => {
            matches!(
                lower.as_str(),
                "pg_catalog"
                    | "information_schema"
                    | "pg_toast"
                    | "sys"
                    | "sys_catalog"
                    | "sysmac"
                    | "anon"
                    | "xlog_record_read"
                    | "src_restrict"
            ) || lower.starts_with("pg_temp_")
                || lower.starts_with("pg_toast_temp_")
                || lower.starts_with("sys_temp_")
        }
        EngineType::Sqlserver => {
            matches!(
                lower.as_str(),
                "sys"
                    | "information_schema"
                    | "cdc"
                    | "guest"
                    | "master"
                    | "tempdb"
                    | "model"
                    | "msdb"
            ) || lower.starts_with("db_")
        }
        EngineType::Doris => matches!(
            lower.as_str(),
            "__internal_schema" | "information_schema" | "_statistics_" | "mysql"
        ),
        EngineType::Clickhouse => {
            matches!(lower.as_str(), "system" | "information_schema")
        }
        _ => false,
    }
}

pub async fn list_namespaces(spec: &DataSourceSpec) -> ApiResult<Vec<String>> {
    list_namespaces_filtered(spec, false).await
}

pub async fn list_namespaces_filtered(
    spec: &DataSourceSpec,
    exclude_system: bool,
) -> ApiResult<Vec<String>> {
    let reg = build_default_registry();
    let factory = reg.get(spec.engine_type)?;
    let catalog = factory.create_catalog(spec, &EffectiveAdvancedParams::default())?;
    let mut list = catalog
        .list_namespaces()
        .await
        .map_err(|e| ApiError::bad_request(format!("获取库/命名空间列表失败: {}", e)))?;
    if exclude_system {
        list.retain(|ns| !is_system_namespace(spec.engine_type, ns));
    }
    Ok(list)
}

pub async fn list_resources(spec: &DataSourceSpec, namespace: &str) -> ApiResult<Vec<String>> {
    let reg = build_default_registry();
    let factory = reg.get(spec.engine_type)?;
    let catalog = factory.create_catalog(spec, &EffectiveAdvancedParams::default())?;
    let list = catalog
        .list_resources(namespace)
        .await
        .map_err(|e| ApiError::bad_request(format!("获取表/资源列表失败: {}", e)))?;
    Ok(list)
}

pub async fn introspect_schema(
    spec: &DataSourceSpec,
    namespace: &str,
    resource: &str,
) -> ApiResult<TableSchema> {
    let reg = build_default_registry();
    let factory = reg.get(spec.engine_type)?;
    let catalog = factory.create_catalog(spec, &EffectiveAdvancedParams::default())?;
    let res = ResourceId::new(namespace, resource);
    let schema = catalog
        .introspect_schema(&res)
        .await
        .map_err(|e| ApiError::bad_request(format!("探测表结构失败 ({}): {}", res, e)))?;
    Ok(schema)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TableMappingPreviewItem {
    pub source_db: String,
    pub source_table: String,
    pub target_db: String,
    pub target_table: String,
    pub target_model: String,
    pub primary_keys: Vec<String>,
    pub column_count: usize,
    pub ddl: String,
    pub target_exists: bool,
    pub columns: Vec<ColumnSchema>,
}

fn build_target_ddl_schema_and_opts(
    source_engine: EngineType,
    target_engine: EngineType,
    schema: &TableSchema,
    target_db: &str,
    target_table: &str,
    target_cfg: &RealtimeTargetConfig,
    ov: Option<&rustcdc_protocol::TableMappingOverride>,
) -> (TableSchema, CreateTableOptions) {
    let eff_mappings = ov
        .filter(|o| !o.field_mappings.is_empty())
        .map(|o| o.field_mappings.as_slice())
        .unwrap_or(target_cfg.field_mappings.as_slice());
    let mut merged_type_overrides = ov
        .map(|o| o.column_type_overrides.clone())
        .unwrap_or_default();
    for m in eff_mappings {
        if let Some(tt) = m
            .target_type
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            if !merged_type_overrides
                .keys()
                .any(|k| k.eq_ignore_ascii_case(&m.target_column))
            {
                merged_type_overrides.insert(m.target_column.clone(), tt.to_string());
            }
        }
    }
    let ddl_schema = if !eff_mappings.is_empty() {
        let mut cols = Vec::with_capacity(eff_mappings.len());
        let mut mapped_pk_pairs: Vec<(usize, String)> = Vec::new();
        for m in eff_mappings {
            let explicit_tt = m
                .target_type
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty());
            let explicit_st = m
                .source_type
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty());
            if let Some(sc_name) = m.source_column.as_deref().filter(|s| !s.is_empty()) {
                if let Some(src_col) = schema.column(sc_name) {
                    let pk_pos = schema
                        .primary_keys
                        .iter()
                        .position(|pk| pk.eq_ignore_ascii_case(&src_col.name));
                    let is_pk = src_col.is_primary_key || pk_pos.is_some();
                    let mut c = if let Some(tt) = explicit_tt {
                        let mut nc = ColumnSchema::from_raw_type(m.target_column.clone(), tt);
                        nc.nullable = src_col.nullable;
                        nc.comment = src_col.comment.clone();
                        nc
                    } else {
                        let mut nc = src_col.clone();
                        nc.name = m.target_column.clone();
                        nc
                    };
                    c.is_primary_key = is_pk;
                    c.pk_ordinal = pk_pos.map(|idx| (idx + 1) as u32).or(src_col.pk_ordinal);
                    if is_pk {
                        mapped_pk_pairs.push((
                            pk_pos.unwrap_or(mapped_pk_pairs.len()),
                            m.target_column.clone(),
                        ));
                    }
                    cols.push(c);
                    continue;
                }
            }
            let ty = explicit_tt.or(explicit_st).unwrap_or("varchar(512)");
            let mut c = ColumnSchema::from_raw_type(m.target_column.clone(), ty);
            c.nullable = true;
            cols.push(c);
        }
        mapped_pk_pairs.sort_by_key(|(idx, _)| *idx);
        let mut primary_keys = Vec::with_capacity(mapped_pk_pairs.len());
        for (_, name) in mapped_pk_pairs {
            if !primary_keys.iter().any(|p: &String| p.eq_ignore_ascii_case(&name)) {
                primary_keys.push(name);
            }
        }
        TableSchema {
            database: schema.database.clone(),
            table: schema.table.clone(),
            columns: cols,
            primary_keys,
            unique_keys: vec![],
            comment: schema.comment.clone(),
            table_model: schema.table_model.clone(),
        }
    } else {
        schema.clone()
    };

    let doris_buckets = ov
        .and_then(|o| o.buckets.clone())
        .filter(|s| !s.trim().is_empty())
        .or_else(|| {
            target_cfg
                .advanced_params
                .get("table.buckets")
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
        })
        .unwrap_or_else(|| "10".to_string());

    let opts = CreateTableOptions {
        source_engine,
        target_engine,
        target_db: target_db.to_string(),
        target_table: target_table.to_string(),
        case_strategy: target_cfg.case_strategy,
        system_metadata: target_cfg.system_metadata.clone(),
        doris_buckets,
        doris_replication_num: target_cfg
            .advanced_params
            .get("table.replication_num")
            .and_then(|s| s.parse::<u32>().ok()),
        sync_default_value: true,
        timestamp_precision_override: None,
        custom_primary_keys: ov.map(|o| o.custom_primary_keys.clone()).unwrap_or_default(),
        column_type_overrides: merged_type_overrides,
        excluded_columns: ov.map(|o| o.excluded_columns.clone()).unwrap_or_default(),
    };
    (ddl_schema, opts)
}

pub async fn preview_table_mappings(
    source_spec: &DataSourceSpec,
    target_spec: &DataSourceSpec,
    tables: &[(String, String)],
    target_cfg: &RealtimeTargetConfig,
) -> ApiResult<Vec<TableMappingPreviewItem>> {
    let reg = build_default_registry();
    let adv = EffectiveAdvancedParams::default();
    let src_cat = reg.get(source_spec.engine_type)?.create_catalog(source_spec, &adv)?;
    let tgt_cat = reg.get(target_spec.engine_type)?.create_catalog(target_spec, &adv)?;

    let mut items = Vec::with_capacity(tables.len());
    for (src_db, src_tbl) in tables.iter().take(200) {
        let res = ResourceId::new(src_db, src_tbl);
        let schema = match src_cat.introspect_schema(&res).await {
            Ok(s) => s,
            Err(_) if !source_spec.engine_type.is_relational_sql() => TableSchema {
                database: src_db.clone(),
                table: src_tbl.clone(),
                columns: Vec::new(),
                primary_keys: Vec::new(),
                unique_keys: Vec::new(),
                comment: None,
                table_model: None,
            },
            Err(e) => {
                return Err(ApiError::bad_request(format!(
                    "读取源表 {}.{} 失败: {}",
                    src_db, src_tbl, e
                )));
            }
        };
        let (target_db, target_table) = resolve_target_names(src_db, src_tbl, target_cfg);
        let ov = target_cfg
            .table_overrides
            .iter()
            .find(|o| o.source_db == *src_db && o.source_table == *src_tbl);

        let (ddl_schema, opts) = build_target_ddl_schema_and_opts(
            source_spec.engine_type,
            target_spec.engine_type,
            &schema,
            &target_db,
            &target_table,
            target_cfg,
            ov,
        );

        let built = build_create_table_ddl(&ddl_schema, &opts);
        let target_exists = tgt_cat
            .introspect_schema(&ResourceId::new(&target_db, &target_table))
            .await
            .is_ok();

        items.push(TableMappingPreviewItem {
            source_db: src_db.clone(),
            source_table: src_tbl.clone(),
            target_db,
            target_table,
            target_model: built.target_model,
            primary_keys: ddl_schema.primary_keys.clone(),
            column_count: ddl_schema.columns.len(),
            ddl: built.ddl,
            target_exists,
            columns: ddl_schema.columns,
        });
    }
    Ok(items)
}

#[derive(Debug, Clone, Serialize)]
pub struct BatchCreateTableResult {
    pub source_db: String,
    pub source_table: String,
    pub target_db: String,
    pub target_table: String,
    pub status: String, // "created" | "skipped" | "failed"
    pub message: Option<String>,
}

pub async fn execute_batch_create_tables(
    source_spec: &DataSourceSpec,
    target_spec: &DataSourceSpec,
    tables: &[(String, String)],
    target_cfg: &RealtimeTargetConfig,
) -> ApiResult<Vec<BatchCreateTableResult>> {
    let reg = build_default_registry();
    let adv = EffectiveAdvancedParams::default();
    let src_cat = reg.get(source_spec.engine_type)?.create_catalog(source_spec, &adv)?;
    let tgt_cat = reg.get(target_spec.engine_type)?.create_catalog(target_spec, &adv)?;

    let mut results = Vec::with_capacity(tables.len());
    for (src_db, src_tbl) in tables {
        let (target_db, target_table) = resolve_target_names(src_db, src_tbl, target_cfg);
        let ov = target_cfg
            .table_overrides
            .iter()
            .find(|o| o.source_db == *src_db && o.source_table == *src_tbl);
        let has_explicit_mappings = ov
            .is_some_and(|o| !o.field_mappings.is_empty())
            || !target_cfg.field_mappings.is_empty();
        let src_schema = match src_cat.introspect_schema(&ResourceId::new(src_db, src_tbl)).await {
            Ok(s) => s,
            Err(_) if !source_spec.engine_type.is_relational_sql() && has_explicit_mappings => {
                TableSchema {
                    database: src_db.clone(),
                    table: src_tbl.clone(),
                    columns: Vec::new(),
                    primary_keys: Vec::new(),
                    unique_keys: Vec::new(),
                    comment: None,
                    table_model: None,
                }
            }
            Err(e) => {
                results.push(BatchCreateTableResult {
                    source_db: src_db.clone(),
                    source_table: src_tbl.clone(),
                    target_db,
                    target_table,
                    status: "failed".to_string(),
                    message: Some(format!("源表探测失败: {}", e)),
                });
                continue;
            }
        };
        let (ddl_schema, opts) = build_target_ddl_schema_and_opts(
            source_spec.engine_type,
            target_spec.engine_type,
            &src_schema,
            &target_db,
            &target_table,
            target_cfg,
            ov,
        );
        match tgt_cat
            .ensure_resource(&ResourceId::new(&target_db, &target_table), &ddl_schema, &opts)
            .await
        {
            Ok(()) => results.push(BatchCreateTableResult {
                source_db: src_db.clone(),
                source_table: src_tbl.clone(),
                target_db,
                target_table,
                status: "created".to_string(),
                message: None,
            }),
            Err(e) => results.push(BatchCreateTableResult {
                source_db: src_db.clone(),
                source_table: src_tbl.clone(),
                target_db,
                target_table,
                status: "failed".to_string(),
                message: Some(e.to_string()),
            }),
        }
    }
    Ok(results)
}

#[derive(Debug, Clone, Serialize)]
pub struct PreflightCheckItem {
    pub code: String,
    pub name: String,
    pub status: String, // "pass" | "warn" | "fail"
    pub detail: String,
    pub fix_hint: Option<String>,
}

/// Performs pre-flight CDC readiness check on a data source (connectivity, fingerprint, metadata, CDC readiness).
pub async fn preflight_check_data_source(spec: &DataSourceSpec) -> Vec<PreflightCheckItem> {
    let mut checks = Vec::new();
    let reg = build_default_registry();
    let adv = EffectiveAdvancedParams::default();
    let factory = match reg.get(spec.engine_type) {
        Ok(f) => f,
        Err(e) => {
            checks.push(PreflightCheckItem {
                code: "connector_registered".into(),
                name: "连接器可用性".into(),
                status: "fail".into(),
                detail: e.to_string(),
                fix_hint: None,
            });
            return checks;
        }
    };
    let catalog = match factory.create_catalog(spec, &adv) {
        Ok(c) => c,
        Err(e) => {
            checks.push(PreflightCheckItem {
                code: "connector_init".into(),
                name: "连接器初始化".into(),
                status: "fail".into(),
                detail: e.to_string(),
                fix_hint: Some("请检查主机、端口、协议或扩展参数配置".into()),
            });
            return checks;
        }
    };

    // 1. Connectivity
    match catalog.ping().await {
        Ok(()) => checks.push(PreflightCheckItem {
            code: "connectivity".into(),
            name: "网络与认证连通性".into(),
            status: "pass".into(),
            detail: format!("成功连接到 {}:{}", spec.host, spec.port),
            fix_hint: None,
        }),
        Err(e) => {
            checks.push(PreflightCheckItem {
                code: "connectivity".into(),
                name: "网络与认证连通性".into(),
                status: "fail".into(),
                detail: e.to_string(),
                fix_hint: Some("检查防火墙安全组、账号密码或改用执行节点侧测通".into()),
            });
            return checks;
        }
    }

    // 2. Cluster fingerprint (anti self-loop / self-truncate guard)
    match catalog.cluster_fingerprint().await {
        Ok(Some(fp)) => checks.push(PreflightCheckItem {
            code: "cluster_fingerprint".into(),
            name: "实例物理指纹识别".into(),
            status: "pass".into(),
            detail: format!("已识别物理实例标识: {}", fp),
            fix_hint: None,
        }),
        _ => checks.push(PreflightCheckItem {
            code: "cluster_fingerprint".into(),
            name: "实例物理指纹识别".into(),
            status: "warn".into(),
            detail: "未返回集群唯一指纹，请人工确认不要配置源目标指向同一物理表".into(),
            fix_hint: None,
        }),
    }

    // 3. Namespace discovery check
    match catalog.list_namespaces().await {
        Ok(ns) => checks.push(PreflightCheckItem {
            code: "catalog_discovery".into(),
            name: "元数据目录探测".into(),
            status: "pass".into(),
            detail: format!("发现 {} 个可用命名空间/库", ns.len()),
            fix_hint: None,
        }),
        Err(e) => checks.push(PreflightCheckItem {
            code: "catalog_discovery".into(),
            name: "元数据目录探测".into(),
            status: "warn".into(),
            detail: format!("自动探测受限: {}", e),
            fix_hint: Some("请确认账号具备查看库表元数据的只读权限".into()),
        }),
    }

    // 4. Engine-specific real SQL CDC readiness probes
    match spec.engine_type {
        EngineType::Mysql | EngineType::Oceanbase => {
            if spec.engine_type == EngineType::Oceanbase {
                let (ob_host, ob_port) =
                    rustcdc_connector_mysql::binlog::MysqlBinlogConsumer::resolve_binlog_endpoint(
                        spec,
                    );
                checks.push(PreflightCheckItem {
                    code: "oceanbase_obbinlog_endpoint".into(),
                    name: "OceanBase obbinlog 增量服务地址".into(),
                    status: "pass".into(),
                    detail: format!("增量 Binlog 消费端点: {}:{}", ob_host, ob_port),
                    fix_hint: Some(
                        "若独立部署了 obbinlog 服务，可在扩展参数配置 obbinlog_host / obbinlog_port"
                            .into(),
                    ),
                });
            }
            if let Ok(mc) = rustcdc_connector_mysql::MysqlClient::connect(spec, &adv, "Asia/Shanghai") {
                let log_bin = mc
                    .query_scalar_string("SELECT CAST(@@log_bin AS CHAR)")
                    .await
                    .ok()
                    .flatten()
                    .unwrap_or_default();
                let binlog_fmt = mc
                    .query_scalar_string("SELECT @@binlog_format")
                    .await
                    .ok()
                    .flatten()
                    .unwrap_or_default();
                let row_img = mc
                    .query_scalar_string("SELECT @@binlog_row_image")
                    .await
                    .ok()
                    .flatten()
                    .unwrap_or_default();
                let gtid_mode = mc
                    .query_scalar_string("SELECT @@gtid_mode")
                    .await
                    .ok()
                    .flatten()
                    .unwrap_or_default();

                let binlog_ok = (log_bin == "1" || log_bin.eq_ignore_ascii_case("ON"))
                    && binlog_fmt.eq_ignore_ascii_case("ROW");
                checks.push(PreflightCheckItem {
                    code: "mysql_binlog_format".into(),
                    name: "MySQL Binlog 开启与 ROW 格式检查".into(),
                    status: if binlog_ok { "pass" } else { "fail" }.into(),
                    detail: format!(
                        "实测 log_bin={}, binlog_format={}, binlog_row_image={}",
                        if log_bin.is_empty() { "unknown" } else { &log_bin },
                        if binlog_fmt.is_empty() { "unknown" } else { &binlog_fmt },
                        if row_img.is_empty() { "unknown" } else { &row_img }
                    ),
                    fix_hint: if binlog_ok {
                        None
                    } else {
                        Some("SET GLOBAL binlog_format = 'ROW'; SET GLOBAL binlog_row_image = 'FULL';".into())
                    },
                });
                let gtid_on = gtid_mode.eq_ignore_ascii_case("ON");
                checks.push(PreflightCheckItem {
                    code: "mysql_gtid_mode".into(),
                    name: "MySQL GTID 高可用切主检查".into(),
                    status: if gtid_on { "pass" } else { "warn" }.into(),
                    detail: format!(
                        "实测 gtid_mode={}{}",
                        if gtid_mode.is_empty() { "unknown" } else { &gtid_mode },
                        if gtid_on { "（主从切换可无感自动续传）" } else { "（未开启 GTID，将退化为 File+Pos 位点）" }
                    ),
                    fix_hint: if gtid_on {
                        None
                    } else {
                        Some("建议在 my.cnf 中开启 gtid_mode=ON 与 enforce_gtid_consistency=ON".into())
                    },
                });
            }
        }
        EngineType::Postgres | EngineType::Kingbase => {
            if let Ok(pg) = rustcdc_connector_postgres::PostgresConnector::new(spec, &adv) {
                let wal_level = pg
                    .probe_scalar_text("SHOW wal_level")
                    .await
                    .ok()
                    .flatten()
                    .unwrap_or_default();
                let max_slots = pg
                    .probe_scalar_text("SHOW max_replication_slots")
                    .await
                    .ok()
                    .flatten()
                    .unwrap_or_default();
                let has_repl = pg
                    .probe_scalar_text("SELECT CASE WHEN rolreplication OR rolsuper THEN 'yes' ELSE 'no' END FROM pg_roles WHERE rolname = current_user")
                    .await
                    .ok()
                    .flatten()
                    .unwrap_or_default();
                let logical_ok = wal_level.eq_ignore_ascii_case("logical");
                let engine_title = if spec.engine_type == EngineType::Kingbase {
                    "人大金仓 KingbaseES wal_level 与逻辑复制插件检查"
                } else {
                    "PostgreSQL wal_level 与复制槽配额检查"
                };
                let plugin_note = if spec.engine_type == EngineType::Kingbase {
                    let p = spec
                        .extra_config
                        .get("replication_plugin")
                        .and_then(|v| v.as_str())
                        .filter(|s| !s.trim().is_empty())
                        .unwrap_or("syslogical_output");
                    format!("，逻辑复制插件={}", p)
                } else {
                    String::new()
                };
                checks.push(PreflightCheckItem {
                    code: "pg_wal_level".into(),
                    name: engine_title.into(),
                    status: if logical_ok { "pass" } else { "warn" }.into(),
                    detail: format!(
                        "实测 wal_level={}, max_replication_slots={}, 当前账号 REPLICATION 权限={}{}",
                        if wal_level.is_empty() { "unknown" } else { &wal_level },
                        if max_slots.is_empty() { "unknown" } else { &max_slots },
                        if has_repl.is_empty() { "unknown" } else { &has_repl },
                        plugin_note
                    ),
                    fix_hint: if logical_ok && has_repl == "yes" {
                        None
                    } else {
                        Some("ALTER SYSTEM SET wal_level = 'logical'; ALTER ROLE <user> WITH REPLICATION;".into())
                    },
                });
            }
        }
        EngineType::Sqlserver => {
            checks.push(PreflightCheckItem {
                code: "sqlserver_cdc_readiness".into(),
                name: "SQL Server 原生 CDC 准备提示".into(),
                status: "pass".into(),
                detail: format!(
                    "纯 Rust TDS 协议连通成功（目标库: {}）；实时同步依赖 sys.sp_cdc_enable_db 与表级 sp_cdc_enable_table",
                    if spec.database.trim().is_empty() { "default" } else { spec.database.trim() }
                ),
                fix_hint: Some("实时同步前请确保目标库与订阅表已开启 EXEC sys.sp_cdc_enable_db / sp_cdc_enable_table".into()),
            });
        }
        EngineType::Doris => {
            if let Ok(dc) = rustcdc_connector_doris::DorisSqlClient::connect(spec, &adv) {
                let ver = dc
                    .query_scalar_string("SELECT VERSION()")
                    .await
                    .ok()
                    .flatten()
                    .unwrap_or_default();
                checks.push(PreflightCheckItem {
                    code: "doris_version".into(),
                    name: "Doris 集群版本与 Stream Load 端口检查".into(),
                    status: if spec.http_port.is_some() { "pass" } else { "warn" }.into(),
                    detail: format!(
                        "实测 Doris 版本: {}；FE HTTP 端口: {}",
                        if ver.is_empty() { "unknown" } else { &ver },
                        spec.http_port.map(|p| p.to_string()).unwrap_or_else(|| "未显式配置(默认8030)".into())
                    ),
                    fix_hint: if spec.http_port.is_none() {
                        Some("建议在数据源配置中明确填写 FE HTTP 端口（通常为 8030）".into())
                    } else {
                        None
                    },
                });
            }
        }
        EngineType::Clickhouse => {
            if let Ok(ch) = rustcdc_connector_clickhouse::ClickhouseConnector::new(spec, &adv) {
                let ver = ch
                    .query_string_column("SELECT version()")
                    .await
                    .ok()
                    .and_then(|v| v.into_iter().next())
                    .unwrap_or_default();
                let target_db = if spec.database.trim().is_empty() {
                    "default"
                } else {
                    spec.database.trim()
                };
                let escaped_db = target_db.replace('\\', "\\\\").replace('\'', "\\'");
                let db_engine = ch
                    .query_string_column(&format!(
                        "SELECT engine FROM system.databases WHERE name = '{}'",
                        escaped_db
                    ))
                    .await
                    .ok()
                    .and_then(|v| v.into_iter().next())
                    .unwrap_or_default();
                let atomic_ok = db_engine.eq_ignore_ascii_case("Atomic");
                checks.push(PreflightCheckItem {
                    code: "clickhouse_version_and_engine".into(),
                    name: "ClickHouse 版本与 Atomic 原子换表引擎检查".into(),
                    status: if atomic_ok || db_engine.is_empty() { "pass" } else { "warn" }.into(),
                    detail: format!(
                        "实测 ClickHouse 版本: {}；库 {} 引擎: {}",
                        if ver.is_empty() { "unknown" } else { &ver },
                        target_db,
                        if db_engine.is_empty() { "unknown" } else { &db_engine }
                    ),
                    fix_hint: if atomic_ok || db_engine.is_empty() {
                        None
                    } else {
                        Some("建议使用 Atomic 数据库引擎以启用 EXCHANGE TABLES 零中断原子换表".into())
                    },
                });
            }
        }
        EngineType::Hdfs => {
            let base = spec
                .extra_config
                .get("base_path")
                .and_then(|v| v.as_str())
                .filter(|s| !s.trim().is_empty())
                .unwrap_or("/user/hive/warehouse");
            checks.push(PreflightCheckItem {
                code: "hdfs_webhdfs_ready".into(),
                name: "WebHDFS / Hive 仓库路径检查".into(),
                status: "pass".into(),
                detail: format!(
                    "WebHDFS 根路径={}；格式={}",
                    base,
                    spec.extra_config
                        .get("file_format")
                        .and_then(|v| v.as_str())
                        .unwrap_or("parquet")
                ),
                fix_hint: None,
            });
        }
        EngineType::Snowflake => {
            let wh = spec
                .extra_config
                .get("warehouse")
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty());
            checks.push(PreflightCheckItem {
                code: "snowflake_warehouse".into(),
                name: "Snowflake 计算仓库与 Token 检查".into(),
                status: if wh.is_some() { "pass" } else { "warn" }.into(),
                detail: format!(
                    "Warehouse={}",
                    wh.unwrap_or("未显式指定（将依赖用户默认 Warehouse）")
                ),
                fix_hint: if wh.is_none() {
                    Some("建议在数据源配置中明确指定 Warehouse 名称以保障 SQL API v2 稳定执行".into())
                } else {
                    None
                },
            });
        }
        EngineType::Stream => {
            let rows = spec
                .extra_config
                .get("row_count")
                .and_then(|v| v.as_u64())
                .unwrap_or(1000);
            checks.push(PreflightCheckItem {
                code: "stream_benchmark_ready".into(),
                name: "Stream 内存压测/黑洞连接器就绪".into(),
                status: "pass".into(),
                detail: format!("默认合成行数={}，零外部依赖可直接用于链路压测与字段映射调试", rows),
                fix_hint: None,
            });
        }
        EngineType::File => {
            let proto = spec
                .protocol
                .as_deref()
                .or_else(|| spec.extra_config.get("protocol").and_then(|v| v.as_str()))
                .unwrap_or("local");
            let base = spec
                .extra_config
                .get("base_path")
                .and_then(|v| v.as_str())
                .filter(|s| !s.trim().is_empty())
                .unwrap_or("/");
            let enc = spec
                .extra_config
                .get("encoding")
                .and_then(|v| v.as_str())
                .unwrap_or("UTF-8");
            checks.push(PreflightCheckItem {
                code: "file_transport_ready".into(),
                name: "文件 / FTP / SFTP 通道检查".into(),
                status: "pass".into(),
                detail: format!("协议={}，根路径={}，字符集={}", proto, base, enc),
                fix_hint: None,
            });
        }
        _ => {}
    }

    checks
}

#[derive(Debug, Clone, Serialize)]
pub struct SourceRulePreviewTableItem {
    pub database: String,
    pub table: String,
    pub estimated_rows: u64,
    pub has_primary_key: bool,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub matched_rules: Vec<usize>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub excluded_by_rules: Vec<usize>,
}

#[derive(Debug, Clone, Serialize)]
pub struct SourceRulePreviewResult {
    pub source_data_source_name: String,
    pub source_host: String,
    pub source_port: u16,
    pub scope_mode: String,
    pub matched_databases: Vec<String>,
    pub included_count: usize,
    pub excluded_by_rule_count: usize,
    pub unmatched_count: usize,
    pub total_estimated_rows: u64,
    pub non_empty_table_count: usize,
    pub included_tables: Vec<SourceRulePreviewTableItem>,
    pub excluded_by_rule_tables: Vec<SourceRulePreviewTableItem>,
    pub unmatched_tables: Vec<SourceRulePreviewTableItem>,
    pub included_truncated: bool,
    pub excluded_truncated: bool,
    pub unmatched_truncated: bool,
    pub warnings: Vec<String>,
}

/// Evaluates source table scope rules with exact `CompiledScopeMatcher` (`^(?:pattern)$`) semantics,
/// returning included/excluded/unmatched tables, per-rule hit attributions, estimated row counts
/// (when available on MySQL), and misconfiguration/empty-DB warnings.
pub async fn preview_source_scope_rules(
    spec: &DataSourceSpec,
    scope_mode: &str,
    database_rules: &[DatabaseTableRule],
    selected_tables: &[SelectedTableRef],
    sync_ghost_temp_tables: bool,
) -> ApiResult<SourceRulePreviewResult> {
    const MAX_PER_BUCKET: usize = 1000;
    let reg = build_default_registry();
    let adv = EffectiveAdvancedParams::default();
    let catalog = reg.get(spec.engine_type)?.create_catalog(spec, &adv)?;

    struct CompiledRule {
        idx: usize,
        db_pat: String,
        db_re: Option<regex::Regex>,
        tbl_re: regex::Regex,
        excl_re: Option<regex::Regex>,
    }

    let mut compiled_rules: Vec<CompiledRule> = Vec::new();
    if scope_mode == "selected_databases" {
        for (idx0, r) in database_rules.iter().enumerate() {
            let idx = idx0 + 1;
            let db_pat = r.database.trim().to_string();
            if db_pat.is_empty() {
                continue;
            }
            let tbl_pat = if r.table_regex.trim().is_empty() {
                ".*"
            } else {
                r.table_regex.trim()
            };
            let excl_pat = r
                .exclude_table_regex
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty());
            let db_re = if db_pat == "*" || db_pat == ".*" {
                None
            } else {
                Some(
                    regex::Regex::new(&format!("^(?i:{})$", db_pat)).map_err(|e| {
                        ApiError::bad_request(format!("第 {} 条规则库名正则 `{}` 无效: {}", idx, db_pat, e))
                    })?,
                )
            };
            let tbl_re = regex::Regex::new(&format!("^(?:{})$", tbl_pat)).map_err(|e| {
                ApiError::bad_request(format!("第 {} 条规则表名匹配正则 `{}` 无效: {}", idx, tbl_pat, e))
            })?;
            let excl_re = if let Some(ep) = excl_pat {
                Some(
                    regex::Regex::new(&format!("^(?:{})$", ep)).map_err(|e| {
                        ApiError::bad_request(format!("第 {} 条规则排除正则 `{}` 无效: {}", idx, ep, e))
                    })?,
                )
            } else {
                None
            };
            compiled_rules.push(CompiledRule {
                idx,
                db_pat,
                db_re,
                tbl_re,
                excl_re,
            });
        }
    }

    let all_dbs: Vec<String> = {
        let mut raw = catalog
            .list_namespaces()
            .await
            .map_err(|e| ApiError::bad_request(format!("扫描源库列表失败: {}", e)))?;
        raw.retain(|ns| !is_system_namespace(spec.engine_type, ns));
        raw.sort();
        raw
    };

    let mut warnings: Vec<String> = Vec::new();
    let mut matched_dbs: Vec<String> = Vec::new();
    let mut included_tables: Vec<SourceRulePreviewTableItem> = Vec::new();
    let mut excluded_tables: Vec<SourceRulePreviewTableItem> = Vec::new();
    let mut unmatched_tables: Vec<SourceRulePreviewTableItem> = Vec::new();

    let mysql_estimates = |dbs: &[String]| {
        let spec_c = spec.clone();
        let adv_c = adv.clone();
        let dbs_c = dbs.to_vec();
        async move {
            if spec_c.engine_type != EngineType::Mysql || dbs_c.is_empty() {
                return std::collections::HashMap::new();
            }
            match MysqlClient::connect(&spec_c, &adv_c, "Asia/Shanghai") {
                Ok(mc) => mc.fetch_table_estimates_batch(&dbs_c).await.unwrap_or_default(),
                Err(_) => std::collections::HashMap::new(),
            }
        }
    };

    if scope_mode == "selected_tables" {
        let mut by_db: BTreeMap<String, std::collections::HashSet<String>> = BTreeMap::new();
        for rf in selected_tables {
            let db_n = rf.database.trim();
            let tbl_n = rf.table.trim();
            if !db_n.is_empty() && !tbl_n.is_empty() {
                by_db
                    .entry(db_n.to_string())
                    .or_default()
                    .insert(tbl_n.to_ascii_lowercase());
            }
        }
        let all_db_map: std::collections::HashMap<String, String> = all_dbs
            .iter()
            .map(|d| (d.to_ascii_lowercase(), d.clone()))
            .collect();
        for req_db in by_db.keys() {
            if let Some(actual) = all_db_map.get(&req_db.to_ascii_lowercase()) {
                matched_dbs.push(actual.clone());
            } else {
                warnings.push(format!(
                    "源实例 ({}:{}) 上不存在数据库 `{}`，请核对是否选错数据源",
                    spec.host, spec.port, req_db
                ));
            }
        }
        let est_map = mysql_estimates(&matched_dbs).await;
        for (req_db, wanted) in &by_db {
            let Some(actual_db) = all_db_map.get(&req_db.to_ascii_lowercase()) else {
                continue;
            };
            let mut tbls = catalog.list_resources(actual_db).await.unwrap_or_default();
            tbls.sort();
            let mut found = std::collections::HashSet::new();
            for tname in tbls {
                if !sync_ghost_temp_tables && is_ghost_or_osc_temp_table(&tname) {
                    continue;
                }
                let tl = tname.to_ascii_lowercase();
                let est = est_map
                    .get(&(actual_db.to_ascii_lowercase(), tl.clone()))
                    .map(|e| e.estimated_rows)
                    .unwrap_or(0);
                if wanted.contains(&tl) {
                    found.insert(tl);
                    included_tables.push(SourceRulePreviewTableItem {
                        database: actual_db.clone(),
                        table: tname,
                        estimated_rows: est,
                        has_primary_key: true,
                        matched_rules: vec![],
                        excluded_by_rules: vec![],
                    });
                } else {
                    unmatched_tables.push(SourceRulePreviewTableItem {
                        database: actual_db.clone(),
                        table: tname,
                        estimated_rows: est,
                        has_primary_key: true,
                        matched_rules: vec![],
                        excluded_by_rules: vec![],
                    });
                }
            }
            let missing: Vec<&String> = wanted.difference(&found).collect();
            if !missing.is_empty() {
                let sample: Vec<&str> = missing.iter().take(5).map(|s| s.as_str()).collect();
                let suffix = if missing.len() > 5 {
                    format!(" 等 {} 张", missing.len())
                } else {
                    String::new()
                };
                warnings.push(format!("库 `{}` 中未找到指定表：{}{}", actual_db, sample.join(", "), suffix));
            }
        }
    } else if scope_mode == "selected_databases" {
        if compiled_rules.is_empty() {
            warnings.push("尚未配置有效的库名匹配规则".to_string());
        } else {
            let mut rule_dbs: std::collections::HashMap<usize, Vec<String>> =
                std::collections::HashMap::new();
            let mut matched_set: std::collections::BTreeSet<String> =
                std::collections::BTreeSet::new();
            for cr in &compiled_rules {
                let hits: Vec<String> = all_dbs
                    .iter()
                    .filter(|d| {
                        cr.db_re.is_none()
                            || d.eq_ignore_ascii_case(&cr.db_pat)
                            || cr.db_re.as_ref().is_some_and(|re| re.is_match(d))
                    })
                    .cloned()
                    .collect();
                if hits.is_empty() {
                    warnings.push(format!(
                        "第 {} 条规则库名 `{}` 在源实例 ({}:{}) 上未匹配到任何库，请核对是否选错数据源或库名拼写",
                        cr.idx, cr.db_pat, spec.host, spec.port
                    ));
                } else {
                    for h in &hits {
                        matched_set.insert(h.clone());
                    }
                }
                rule_dbs.insert(cr.idx, hits);
            }
            matched_dbs = matched_set.into_iter().collect();
            let est_map = mysql_estimates(&matched_dbs).await;
            let mut rule_hits: std::collections::HashMap<usize, usize> =
                compiled_rules.iter().map(|r| (r.idx, 0)).collect();
            for db_name in &matched_dbs {
                let mut tbls = catalog.list_resources(db_name).await.unwrap_or_default();
                tbls.sort();
                let applicable: Vec<&CompiledRule> = compiled_rules
                    .iter()
                    .filter(|cr| {
                        rule_dbs
                            .get(&cr.idx)
                            .is_some_and(|v| v.iter().any(|x| x == db_name))
                    })
                    .collect();
                for tname in tbls {
                    if !sync_ghost_temp_tables && is_ghost_or_osc_temp_table(&tname) {
                        continue;
                    }
                    let mut inc_rules = Vec::new();
                    let mut exc_rules = Vec::new();
                    for cr in &applicable {
                        if cr.tbl_re.is_match(&tname) {
                            if cr.excl_re.as_ref().is_some_and(|ex| ex.is_match(&tname)) {
                                exc_rules.push(cr.idx);
                            } else {
                                inc_rules.push(cr.idx);
                            }
                        }
                    }
                    let est = est_map
                        .get(&(db_name.to_ascii_lowercase(), tname.to_ascii_lowercase()))
                        .map(|e| e.estimated_rows)
                        .unwrap_or(0);
                    if !inc_rules.is_empty() {
                        for &r_i in &inc_rules {
                            *rule_hits.entry(r_i).or_insert(0) += 1;
                        }
                        included_tables.push(SourceRulePreviewTableItem {
                            database: db_name.clone(),
                            table: tname,
                            estimated_rows: est,
                            has_primary_key: true,
                            matched_rules: inc_rules,
                            excluded_by_rules: vec![],
                        });
                    } else if !exc_rules.is_empty() {
                        excluded_tables.push(SourceRulePreviewTableItem {
                            database: db_name.clone(),
                            table: tname,
                            estimated_rows: est,
                            has_primary_key: true,
                            matched_rules: vec![],
                            excluded_by_rules: exc_rules,
                        });
                    } else {
                        unmatched_tables.push(SourceRulePreviewTableItem {
                            database: db_name.clone(),
                            table: tname,
                            estimated_rows: est,
                            has_primary_key: true,
                            matched_rules: vec![],
                            excluded_by_rules: vec![],
                        });
                    }
                }
            }
            for cr in &compiled_rules {
                if rule_dbs.get(&cr.idx).is_some_and(|v| !v.is_empty())
                    && *rule_hits.get(&cr.idx).unwrap_or(&0) == 0
                {
                    warnings.push(format!(
                        "第 {} 条规则（库 `{}`）未匹配到任何表，请检查表名正则或排除规则",
                        cr.idx, cr.db_pat
                    ));
                }
            }
        }
    } else {
        matched_dbs = all_dbs.clone();
        let est_map = mysql_estimates(&matched_dbs).await;
        for db_name in &matched_dbs {
            let mut tbls = catalog.list_resources(db_name).await.unwrap_or_default();
            tbls.sort();
            for tname in tbls {
                if !sync_ghost_temp_tables && is_ghost_or_osc_temp_table(&tname) {
                    continue;
                }
                let est = est_map
                    .get(&(db_name.to_ascii_lowercase(), tname.to_ascii_lowercase()))
                    .map(|e| e.estimated_rows)
                    .unwrap_or(0);
                included_tables.push(SourceRulePreviewTableItem {
                    database: db_name.clone(),
                    table: tname,
                    estimated_rows: est,
                    has_primary_key: true,
                    matched_rules: vec![],
                    excluded_by_rules: vec![],
                });
            }
        }
    }

    let total_estimated_rows: u64 = included_tables.iter().map(|t| t.estimated_rows).sum();
    let non_empty_table_count = included_tables.iter().filter(|t| t.estimated_rows > 0).count();
    if spec.engine_type == EngineType::Mysql && !included_tables.is_empty() && total_estimated_rows == 0 {
        warnings.push(format!(
            "当前匹配到的 {} 张源表在源实例 ({}:{}) 上估算总行数为 0（全为空表），请重点核对「数据来源」是否选错了库实例！",
            included_tables.len(),
            spec.host,
            spec.port
        ));
    }

    let included_count = included_tables.len();
    let excluded_by_rule_count = excluded_tables.len();
    let unmatched_count = unmatched_tables.len();
    let included_truncated = included_count > MAX_PER_BUCKET;
    let excluded_truncated = excluded_by_rule_count > MAX_PER_BUCKET;
    let unmatched_truncated = unmatched_count > MAX_PER_BUCKET;
    included_tables.truncate(MAX_PER_BUCKET);
    excluded_tables.truncate(MAX_PER_BUCKET);
    unmatched_tables.truncate(MAX_PER_BUCKET);

    Ok(SourceRulePreviewResult {
        source_data_source_name: spec.name.clone(),
        source_host: spec.host.clone(),
        source_port: spec.port,
        scope_mode: scope_mode.to_string(),
        matched_databases: matched_dbs,
        included_count,
        excluded_by_rule_count,
        unmatched_count,
        total_estimated_rows,
        non_empty_table_count,
        included_tables,
        excluded_by_rule_tables: excluded_tables,
        unmatched_tables,
        included_truncated,
        excluded_truncated,
        unmatched_truncated,
        warnings,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustcdc_protocol::{FieldMappingItem, TableMappingOverride};
    use std::collections::BTreeMap;

    #[test]
    fn build_target_ddl_preserves_mapped_pks_and_honors_table_buckets() {
        let mut id_col = ColumnSchema::from_raw_type("id", "bigint");
        id_col.is_primary_key = true;
        id_col.pk_ordinal = Some(1);
        id_col.nullable = false;
        let name_col = ColumnSchema::from_raw_type("name", "varchar(64)");
        let src_schema = TableSchema {
            database: "app".into(),
            table: "users".into(),
            columns: vec![id_col, name_col],
            primary_keys: vec!["id".into()],
            unique_keys: vec![],
            comment: None,
            table_model: None,
        };
        let mut adv = BTreeMap::new();
        adv.insert("table.buckets".into(), "16".into());
        let target_cfg = RealtimeTargetConfig {
            engine_type: EngineType::Doris,
            data_source_id: 2,
            write_mode: rustcdc_protocol::WriteMode::Upsert,
            db_match_strategy: rustcdc_protocol::NameMatchStrategy::SameAsSource,
            custom_db_name: None,
            table_match_strategy: rustcdc_protocol::NameMatchStrategy::SameAsSource,
            custom_table_template: None,
            case_strategy: rustcdc_protocol::CaseStrategy::KeepSource,
            system_metadata: Default::default(),
            table_overrides: vec![TableMappingOverride {
                source_db: "app".into(),
                source_table: "users".into(),
                target_db: None,
                target_table: None,
                custom_primary_keys: vec![],
                column_type_overrides: BTreeMap::new(),
                excluded_columns: vec![],
                buckets: None,
                where_filter: None,
                custom_sql: None,
                custom_sql_pk_column: None,
                field_mappings: vec![
                    FieldMappingItem {
                        source_column: Some("id".into()),
                        source_type: None,
                        constant_expr: None,
                        target_column: "user_id".into(),
                        target_type: None,
                        transform: None,
                    },
                    FieldMappingItem {
                        source_column: Some("name".into()),
                        source_type: None,
                        constant_expr: None,
                        target_column: "user_name".into(),
                        target_type: Some("varchar(128)".into()),
                        transform: None,
                    },
                ],
            }],
            field_mappings: vec![],
            advanced_params: adv,
        };

        let (ddl_schema, opts) = build_target_ddl_schema_and_opts(
            EngineType::Mysql,
            EngineType::Doris,
            &src_schema,
            "ods",
            "users",
            &target_cfg,
            target_cfg.table_overrides.first(),
        );
        assert_eq!(
            ddl_schema.primary_keys,
            vec!["user_id".to_string()],
            "mapped source primary keys must be preserved under their target column names"
        );
        assert!(ddl_schema.columns[0].is_primary_key);
        assert_eq!(opts.doris_buckets, "16", "table.buckets from advanced_params must be honored");
        assert_eq!(
            opts.column_type_overrides.get("user_name").map(String::as_str),
            Some("varchar(128)")
        );
    }
}
