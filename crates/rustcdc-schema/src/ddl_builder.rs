use crate::mapper::{map_column_type, MappedType};
use crate::naming::apply_case;
use crate::types::{parse_sql_type, ColumnSchema, TableSchema};
use std::collections::BTreeMap;
use rustcdc_protocol::{CaseStrategy, EngineType, SystemMetadataConfig};

#[derive(Debug, Clone)]
pub struct CreateTableOptions {
    pub source_engine: EngineType,
    pub target_engine: EngineType,
    pub target_db: String,
    pub target_table: String,
    pub case_strategy: CaseStrategy,
    pub system_metadata: SystemMetadataConfig,
    pub doris_buckets: String,
    pub doris_replication_num: Option<u32>,
    pub sync_default_value: bool,
    pub timestamp_precision_override: Option<u8>,
    pub custom_primary_keys: Vec<String>,
    pub column_type_overrides: BTreeMap<String, String>,
    pub excluded_columns: Vec<String>,
}

#[derive(Debug, Clone)]
pub struct BuiltCreateTable {
    pub ddl: String,
    pub target_model: String, // "UNIQUE" | "DUPLICATE" | "MYSQL"
    pub ordered_columns: Vec<String>,
    pub key_columns: Vec<String>,
}

fn escape_ident(name: &str) -> String {
    format!("`{}`", name.replace('`', "``"))
}

fn escape_string_literal(val: &str) -> String {
    val.replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
        .replace('\r', "\\r")
}

fn parse_mysql_bit_literal(raw: &str) -> Option<u128> {
    let trimmed = raw.trim();
    let inner = trimmed
        .strip_prefix("b'")
        .or_else(|| trimmed.strip_prefix("B'"))
        .and_then(|s| s.strip_suffix('\''))?;
    if inner.is_empty() || !inner.chars().all(|c| c == '0' || c == '1') {
        return None;
    }
    u128::from_str_radix(inner, 2).ok()
}

fn format_doris_default(
    col: &ColumnSchema,
    mapped: &MappedType,
    effective_nullable: bool,
    sync_default: bool,
) -> String {
    if !sync_default || !mapped.doris_default_eligible {
        return String::new();
    }
    let Some(raw_def) = col.default_value.as_deref() else {
        return String::new();
    };
    let upper = raw_def.trim().to_ascii_uppercase();
    // Distinguish literal string default `'NULL'` on text columns vs SQL NULL default.
    if upper == "NULL"
        && !matches!(
            col.data_type.as_str(),
            "char" | "varchar" | "tinytext" | "text" | "mediumtext" | "longtext"
        )
    {
        return if effective_nullable {
            " DEFAULT NULL".to_string()
        } else {
            String::new()
        };
    }
    if upper.starts_with("CURRENT_TIMESTAMP") {
        // Doris requires matching precision: DATETIME(3) -> DEFAULT CURRENT_TIMESTAMP(3).
        if let Some(rest) = mapped.sql_type.strip_prefix("DATETIME") {
            let trimmed_rest = rest.trim();
            if trimmed_rest.starts_with('(') && trimmed_rest.ends_with(')') {
                return format!(" DEFAULT CURRENT_TIMESTAMP{}", trimmed_rest);
            }
            return " DEFAULT CURRENT_TIMESTAMP".to_string();
        }
        return String::new();
    }
    // MySQL zero-date fallback aligned with production ods_ddp tables
    if raw_def.starts_with("0000-00-00") {
        if mapped.sql_type.starts_with("DATETIME") {
            return " DEFAULT \"1970-01-01 00:00:00\"".to_string();
        }
        if mapped.sql_type == "DATE" {
            return " DEFAULT \"1970-01-01\"".to_string();
        }
    }
    if col.default_is_expr {
        return String::new();
    }
    // BIT literal like b'0' / b'1' / b'101'
    if mapped.sql_type == "BOOLEAN" {
        if raw_def == "1"
            || parse_mysql_bit_literal(raw_def).is_some_and(|v| v != 0)
            || raw_def.eq_ignore_ascii_case("true")
        {
            return " DEFAULT \"true\"".to_string();
        }
        return " DEFAULT \"false\"".to_string();
    }
    if let Some(bit_val) = parse_mysql_bit_literal(raw_def) {
        return format!(" DEFAULT \"{}\"", bit_val);
    }
    format!(" DEFAULT \"{}\"", escape_string_literal(raw_def))
}

fn format_mysql_default(
    col: &ColumnSchema,
    effective_nullable: bool,
    target_sql_type: &str,
    sync_default: bool,
) -> String {
    if !sync_default {
        return String::new();
    }
    let Some(raw_def) = col.default_value.as_deref() else {
        return String::new();
    };
    let trimmed = raw_def.trim();
    let upper = trimmed.to_ascii_uppercase();
    if upper == "NULL"
        && !matches!(
            col.data_type.as_str(),
            "char" | "varchar" | "tinytext" | "text" | "mediumtext" | "longtext"
        )
    {
        return if effective_nullable {
            " DEFAULT NULL".to_string()
        } else {
            String::new()
        };
    }
    let target_base = parse_sql_type(target_sql_type).base_type;
    // MySQL forbids literal DEFAULT values on TEXT/BLOB/JSON columns (expression defaults only in 8.0.13+)
    if !col.default_is_expr
        && matches!(
            target_base.as_str(),
            "tinytext"
                | "text"
                | "mediumtext"
                | "longtext"
                | "tinyblob"
                | "blob"
                | "mediumblob"
                | "longblob"
                | "json"
        )
    {
        return String::new();
    }
    if upper.starts_with("CURRENT_TIMESTAMP") {
        // MySQL requires CURRENT_TIMESTAMP(fsp) precision to match the column's DATETIME/TIMESTAMP(fsp).
        let target_parsed = parse_sql_type(target_sql_type);
        if !matches!(target_parsed.base_type.as_str(), "datetime" | "timestamp") {
            return String::new();
        }
        let fsp = target_parsed.args.first().copied().unwrap_or(0).min(6);
        let ts_expr = if fsp > 0 {
            format!("CURRENT_TIMESTAMP({})", fsp)
        } else {
            "CURRENT_TIMESTAMP".to_string()
        };
        if upper.contains("ON UPDATE") {
            return format!(" DEFAULT {} ON UPDATE {}", ts_expr, ts_expr);
        }
        return format!(" DEFAULT {}", ts_expr);
    }
    // MySQL 8.0 strict mode (`NO_ZERO_DATE`) rejects `DEFAULT '0000-00-00'` / `'0000-00-00 00:00:00'`
    if trimmed.starts_with("0000-00-00") {
        if matches!(target_base.as_str(), "datetime" | "timestamp") {
            return " DEFAULT '1970-01-01 00:00:00'".to_string();
        }
        if target_base == "date" {
            return " DEFAULT '1970-01-01'".to_string();
        }
    }
    if col.default_is_expr {
        // MySQL 8.0 requires parentheses around expression defaults (e.g. DEFAULT (uuid())).
        if trimmed.starts_with('(') && trimmed.ends_with(')') {
            return format!(" DEFAULT {}", trimmed);
        }
        return format!(" DEFAULT ({})", trimmed);
    }
    if parse_mysql_bit_literal(trimmed).is_some() {
        return format!(" DEFAULT {}", trimmed);
    }
    let escaped = raw_def.replace('\\', "\\\\").replace('\'', "''");
    format!(" DEFAULT '{}'", escaped)
}

/// Generates a production-grade `CREATE TABLE IF NOT EXISTS` DDL for Doris or MySQL targets.
pub fn build_create_table_ddl(
    src_schema: &TableSchema,
    opts: &CreateTableOptions,
) -> BuiltCreateTable {
    // Filter excluded columns
    let active_cols: Vec<&ColumnSchema> = src_schema
        .columns
        .iter()
        .filter(|c| {
            !opts
                .excluded_columns
                .iter()
                .any(|ex| ex.eq_ignore_ascii_case(&c.name))
        })
        .collect();

    let mut effective_pks: Vec<String> = if !opts.custom_primary_keys.is_empty() {
        opts.custom_primary_keys.clone()
    } else {
        src_schema.primary_keys.clone()
    };
    // CORE-P0-10: In multi-source merge tasks with `__src_ds_id__` enabled, automatically promote
    // `__src_ds_id__` to the front of `effective_pks` so identical PKs across distinct source
    // instances never overwrite each other on target.
    if opts.system_metadata.enabled
        && opts.system_metadata.include_source_ds_id
        && !effective_pks.is_empty()
        && !effective_pks
            .iter()
            .any(|k| k.eq_ignore_ascii_case("__src_ds_id__"))
    {
        effective_pks.insert(0, "__src_ds_id__".to_string());
    }

    match opts.target_engine {
        EngineType::Doris => build_doris_create_table(src_schema, &active_cols, &effective_pks, opts),
        EngineType::Mysql | EngineType::Oceanbase => {
            let mut built = build_mysql_create_table(src_schema, &active_cols, &effective_pks, opts);
            if opts.target_engine == EngineType::Oceanbase {
                built.target_model = "OCEANBASE".to_string();
            }
            built
        }
        EngineType::Postgres | EngineType::Kingbase => {
            let mut built =
                build_postgres_create_table(src_schema, &active_cols, &effective_pks, opts);
            if opts.target_engine == EngineType::Kingbase {
                built.target_model = "KINGBASE".to_string();
            }
            built
        }
        EngineType::Sqlserver => {
            build_sqlserver_create_table(src_schema, &active_cols, &effective_pks, opts)
        }
        EngineType::Clickhouse => {
            build_clickhouse_create_table(src_schema, &active_cols, &effective_pks, opts)
        }
        EngineType::Snowflake => {
            build_snowflake_create_table(src_schema, &active_cols, &effective_pks, opts)
        }
        other => build_schemaless_metadata(&active_cols, &effective_pks, opts, other),
    }
}

fn build_meta_pk_column(name: &str, opts: &CreateTableOptions) -> Option<ColumnSchema> {
    if !opts.system_metadata.enabled {
        return None;
    }
    let matches_meta = |enabled: bool, raw_name: &str| -> bool {
        enabled && name.eq_ignore_ascii_case(raw_name)
    };
    let raw_type = if matches_meta(opts.system_metadata.include_source_db, "__src_db__") {
        if opts.target_engine == EngineType::Doris {
            "varchar(256)"
        } else {
            "varchar(128)"
        }
    } else if matches_meta(opts.system_metadata.include_source_table, "__src_table__") {
        if opts.target_engine == EngineType::Doris {
            "varchar(256)"
        } else {
            "varchar(128)"
        }
    } else if matches_meta(opts.system_metadata.include_source_ds_id, "__src_ds_id__") {
        "bigint"
    } else if matches_meta(opts.system_metadata.include_op_type, "__op_type__") {
        "varchar(16)"
    } else {
        return None;
    };
    let mut col = ColumnSchema::from_raw_type(name.to_string(), raw_type);
    col.nullable = false;
    col.is_primary_key = true;
    Some(col)
}

fn resolve_doris_mapped_type(
    col: &ColumnSchema,
    is_key: bool,
    opts: &CreateTableOptions,
) -> MappedType {
    if let Some(ov) = opts
        .column_type_overrides
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case(&col.name))
        .map(|(_, v)| v.clone())
    {
        let ov_parsed = parse_sql_type(&ov);
        let non_default_type = matches!(
            ov_parsed.base_type.as_str(),
            "string"
                | "text"
                | "json"
                | "jsonb"
                | "array"
                | "map"
                | "struct"
                | "variant"
                | "bitmap"
                | "hll"
                | "quantile_state"
                | "agg_state"
        );
        let is_float = matches!(ov_parsed.base_type.as_str(), "float" | "double");
        MappedType {
            sql_type: ov,
            doris_key_eligible: !non_default_type && !is_float,
            doris_default_eligible: !non_default_type,
        }
    } else {
        map_column_type(
            opts.source_engine,
            EngineType::Doris,
            col,
            is_key,
            opts.timestamp_precision_override,
        )
    }
}

fn build_doris_create_table(
    src_schema: &TableSchema,
    active_cols: &[&ColumnSchema],
    effective_pks: &[String],
    opts: &CreateTableOptions,
) -> BuiltCreateTable {
    // Doris requires all KEY columns to be an ordered prefix of the table schema.
    // Supports promoting enabled system metadata columns (e.g. `__src_db__`, `__src_table__`)
    // into the composite UNIQUE KEY for sharded merge tables so auto-increment IDs never collide.
    let mut pk_cols: Vec<ColumnSchema> = Vec::new();
    let mut non_pk_cols: Vec<ColumnSchema> = Vec::new();

    for pk_name in effective_pks {
        if let Some(c) = active_cols
            .iter()
            .find(|c| c.name.eq_ignore_ascii_case(pk_name))
        {
            if !pk_cols.iter().any(|p| p.name.eq_ignore_ascii_case(&c.name)) {
                pk_cols.push((*c).clone());
            }
        } else if let Some(meta_pk) = build_meta_pk_column(pk_name, opts) {
            if !pk_cols
                .iter()
                .any(|p| p.name.eq_ignore_ascii_case(&meta_pk.name))
            {
                pk_cols.push(meta_pk);
            }
        }
    }
    let has_pk = !pk_cols.is_empty();

    if has_pk {
        for c in active_cols {
            if !pk_cols.iter().any(|p| p.name.eq_ignore_ascii_case(&c.name)) {
                non_pk_cols.push((*c).clone());
            }
        }
    } else {
        // Non-PK table (or custom PKs did not match active cols) -> DUPLICATE KEY.
        // Resolve `column_type_overrides` BEFORE selecting key-eligible prefix columns (up to 32)
        // so overridden STRING/FLOAT columns are never illegally placed into DUPLICATE KEY.
        for c in active_cols {
            let mapped = resolve_doris_mapped_type(c, false, opts);
            if mapped.doris_key_eligible && pk_cols.len() < 32 {
                pk_cols.push((*c).clone());
            } else {
                non_pk_cols.push((*c).clone());
            }
        }
    }

    let ordered_src: Vec<&ColumnSchema> = pk_cols.iter().chain(non_pk_cols.iter()).collect();
    let mut col_defs: Vec<String> = Vec::with_capacity(ordered_src.len() + 5);
    let mut ordered_col_names: Vec<String> = Vec::new();
    let mut key_col_names: Vec<String> = Vec::new();

    for (idx, col) in ordered_src.iter().enumerate() {
        let is_key = idx < pk_cols.len();
        let mapped = resolve_doris_mapped_type(col, is_key, opts);

        let target_col_name = apply_case(&col.name, opts.case_strategy);
        ordered_col_names.push(target_col_name.clone());
        if is_key {
            key_col_names.push(target_col_name.clone());
        }

        // Primary key columns in UNIQUE KEY must be NOT NULL; non-PK DUPLICATE key columns preserve nullability
        let effective_nullable = !(has_pk && is_key) && col.nullable;
        let null_str = if effective_nullable { "NULL" } else { "NOT NULL" };
        let default_str =
            format_doris_default(col, &mapped, effective_nullable, opts.sync_default_value);
        let comment_str = match col.comment.as_deref() {
            Some(cmt) if !cmt.is_empty() => {
                format!(" COMMENT \"{}\"", escape_string_literal(cmt))
            }
            _ => String::new(),
        };

        col_defs.push(format!(
            "  {} {} {}{}{}",
            escape_ident(&target_col_name),
            mapped.sql_type,
            null_str,
            default_str,
            comment_str
        ));
    }

    // Append system metadata columns when enabled (skipping any name already present in source)
    if opts.system_metadata.enabled {
        let mut push_meta_col = |raw_name: &str, def_suffix: &str| {
            let col_name = apply_case(raw_name, opts.case_strategy);
            if !ordered_col_names
                .iter()
                .any(|existing| existing.eq_ignore_ascii_case(&col_name))
            {
                ordered_col_names.push(col_name.clone());
                col_defs.push(format!("  {} {}", escape_ident(&col_name), def_suffix));
            }
        };
        if opts.system_metadata.include_processing_time {
            push_meta_col(
                &opts.system_metadata.processing_time_column,
                "DATETIME(3) NULL COMMENT \"数据写入时间\"",
            );
        }
        if opts.system_metadata.include_op_type {
            push_meta_col("__op_type__", "VARCHAR(16) NULL COMMENT \"操作类型(I/U/D)\"");
        }
        if opts.system_metadata.include_event_time {
            push_meta_col("__event_time__", "DATETIME(3) NULL COMMENT \"源端事件时间\"");
        }
        if opts.system_metadata.include_source_db {
            push_meta_col("__src_db__", "VARCHAR(256) NULL COMMENT \"来源库名\"");
        }
        if opts.system_metadata.include_source_table {
            push_meta_col("__src_table__", "VARCHAR(256) NULL COMMENT \"来源表名\"");
        }
        if opts.system_metadata.include_source_ds_id {
            push_meta_col("__src_ds_id__", "BIGINT NULL COMMENT \"来源数据源ID\"");
        }
    }

    let key_idents: Vec<String> = key_col_names.iter().map(|k| escape_ident(k)).collect();
    let buckets_clause = if opts.doris_buckets.trim().eq_ignore_ascii_case("auto") {
        "AUTO".to_string()
    } else if let Some(n) = opts.doris_buckets.trim().parse::<u32>().ok().filter(|&n| n > 0) {
        n.to_string()
    } else {
        "10".to_string()
    };

    let (model_clause, dist_clause, target_model) = if has_pk && !key_idents.is_empty() {
        let joined = key_idents.join(", ");
        (
            format!("UNIQUE KEY({})", joined),
            format!("DISTRIBUTED BY HASH({}) BUCKETS {}", joined, buckets_clause),
            "UNIQUE".to_string(),
        )
    } else if !key_idents.is_empty() {
        let joined = key_idents.join(", ");
        // For DUPLICATE KEY tables, hash on first key column (or up to 3 columns) for balanced distribution
        let hash_cols = key_idents[..key_idents.len().min(3)].join(", ");
        (
            format!("DUPLICATE KEY({})", joined),
            format!("DISTRIBUTED BY HASH({}) BUCKETS {}", hash_cols, buckets_clause),
            "DUPLICATE".to_string(),
        )
    } else {
        // Every column was STRING/TEXT/FLOAT: use RANDOM distribution (supported in Doris 2.1+/3.0+/4.0+)
        (
            String::new(),
            format!("DISTRIBUTED BY RANDOM BUCKETS {}", buckets_clause),
            "DUPLICATE".to_string(),
        )
    };

    let table_comment = match src_schema.comment.as_deref() {
        Some(c) if !c.is_empty() => format!("COMMENT \"{}\"\n", escape_string_literal(c)),
        _ => String::new(),
    };

    let mut props: Vec<String> = vec!["\"light_schema_change\" = \"true\"".to_string()];
    if target_model == "UNIQUE" {
        props.push("\"enable_unique_key_merge_on_write\" = \"true\"".to_string());
    }
    if let Some(rep) = opts.doris_replication_num {
        props.push(format!("\"replication_num\" = \"{}\"", rep));
    }

    let mut ddl = format!(
        "CREATE TABLE IF NOT EXISTS {}.{} (\n{}\n) ENGINE=OLAP\n",
        escape_ident(&opts.target_db),
        escape_ident(&opts.target_table),
        col_defs.join(",\n"),
    );
    if !model_clause.is_empty() {
        ddl.push_str(&model_clause);
        ddl.push('\n');
    }
    if !table_comment.is_empty() {
        ddl.push_str(&table_comment);
    }
    ddl.push_str(&dist_clause);
    ddl.push_str("\nPROPERTIES (\n  ");
    ddl.push_str(&props.join(",\n  "));
    ddl.push_str("\n);");

    BuiltCreateTable {
        ddl,
        target_model,
        ordered_columns: ordered_col_names,
        key_columns: key_col_names,
    }
}

fn estimate_mysql_inline_bytes(sql_type: &str) -> u64 {
    let parsed = parse_sql_type(sql_type);
    match parsed.base_type.as_str() {
        "varchar" => parsed
            .args
            .first()
            .copied()
            .unwrap_or(255)
            .saturating_mul(4)
            .saturating_add(2),
        "char" => parsed.args.first().copied().unwrap_or(1).saturating_mul(4),
        "varbinary" => parsed
            .args
            .first()
            .copied()
            .unwrap_or(255)
            .saturating_add(2),
        "binary" => parsed.args.first().copied().unwrap_or(1),
        "tinytext" | "text" | "mediumtext" | "longtext" | "tinyblob" | "blob" | "mediumblob"
        | "longblob" | "json" => 20,
        _ => 16,
    }
}

fn build_mysql_create_table(
    src_schema: &TableSchema,
    active_cols: &[&ColumnSchema],
    effective_pks: &[String],
    opts: &CreateTableOptions,
) -> BuiltCreateTable {
    let mut col_defs: Vec<String> = Vec::with_capacity(active_cols.len() + 6);
    let mut ordered_col_names: Vec<String> = Vec::new();
    let mut key_col_names: Vec<String> = Vec::new();

    // First pass: resolve MySQL types so wide Doris->MySQL tables can cap cumulative utf8mb4
    // inline row width below MySQL's 65,535-byte row limit by downgrading wide non-PK VARCHARs.
    struct ResolvedMysqlCol<'a> {
        col: &'a ColumnSchema,
        is_pk: bool,
        has_override: bool,
        sql_type: String,
    }
    let mut resolved: Vec<ResolvedMysqlCol<'_>> = active_cols
        .iter()
        .map(|col| {
            let is_pk = effective_pks
                .iter()
                .any(|pk| pk.eq_ignore_ascii_case(&col.name));
            let ov = opts
                .column_type_overrides
                .iter()
                .find(|(k, _)| k.eq_ignore_ascii_case(&col.name))
                .map(|(_, v)| v.clone());
            let has_override = ov.is_some();
            let sql_type = ov.unwrap_or_else(|| {
                map_column_type(
                    opts.source_engine,
                    EngineType::Mysql,
                    col,
                    is_pk,
                    opts.timestamp_precision_override,
                )
                .sql_type
            });
            ResolvedMysqlCol {
                col,
                is_pk,
                has_override,
                sql_type,
            }
        })
        .collect();

    const MYSQL_SAFE_INLINE_ROW_BYTES: u64 = 58_000;
    let meta_overhead_bytes: u64 = if opts.system_metadata.enabled { 1_536 } else { 256 };
    let mut total_inline_bytes: u64 = meta_overhead_bytes
        + resolved
            .iter()
            .map(|r| estimate_mysql_inline_bytes(&r.sql_type))
            .sum::<u64>();
    if total_inline_bytes > MYSQL_SAFE_INLINE_ROW_BYTES {
        let mut varchar_candidates: Vec<(usize, u64)> = resolved
            .iter()
            .enumerate()
            .filter_map(|(idx, r)| {
                if r.is_pk || r.has_override {
                    return None;
                }
                let p = parse_sql_type(&r.sql_type);
                if p.base_type == "varchar" {
                    let chars = p.args.first().copied().unwrap_or(255);
                    if chars > 64 {
                        return Some((idx, chars));
                    }
                }
                None
            })
            .collect();
        varchar_candidates.sort_by(|a, b| b.1.cmp(&a.1));
        for (idx, _) in varchar_candidates {
            if total_inline_bytes <= MYSQL_SAFE_INLINE_ROW_BYTES {
                break;
            }
            let old_bytes = estimate_mysql_inline_bytes(&resolved[idx].sql_type);
            resolved[idx].sql_type = "MEDIUMTEXT".to_string();
            total_inline_bytes = total_inline_bytes.saturating_sub(old_bytes).saturating_add(20);
        }
    }

    for r in resolved {
        let col = r.col;
        let is_pk = r.is_pk;
        let sql_type = r.sql_type;
        let target_col_name = apply_case(&col.name, opts.case_strategy);
        ordered_col_names.push(target_col_name.clone());
        let effective_nullable = !is_pk && col.nullable;
        let null_str = if effective_nullable { "NULL" } else { "NOT NULL" };
        let default_str = format_mysql_default(
            col,
            effective_nullable,
            &sql_type,
            opts.sync_default_value,
        );
        let comment_str = match col.comment.as_deref() {
            Some(cmt) if !cmt.is_empty() => {
                format!(" COMMENT '{}'", cmt.replace('\\', "\\\\").replace('\'', "''"))
            }
            _ => String::new(),
        };
        col_defs.push(format!(
            "  {} {} {}{}{}",
            escape_ident(&target_col_name),
            sql_type,
            null_str,
            default_str,
            comment_str
        ));
    }

    if opts.system_metadata.enabled {
        let mut push_meta_col = |raw_name: &str, def_suffix: &str| {
            let col_name = apply_case(raw_name, opts.case_strategy);
            if !ordered_col_names
                .iter()
                .any(|existing| existing.eq_ignore_ascii_case(&col_name))
            {
                let is_pk_meta = effective_pks
                    .iter()
                    .any(|pk| pk.eq_ignore_ascii_case(raw_name));
                let eff_suffix = if is_pk_meta {
                    def_suffix.replacen(" NULL ", " NOT NULL ", 1)
                } else {
                    def_suffix.to_string()
                };
                ordered_col_names.push(col_name.clone());
                col_defs.push(format!("  {} {}", escape_ident(&col_name), eff_suffix));
            }
        };
        if opts.system_metadata.include_processing_time {
            push_meta_col(
                &opts.system_metadata.processing_time_column,
                "DATETIME(3) NULL COMMENT '数据写入时间'",
            );
        }
        if opts.system_metadata.include_op_type {
            push_meta_col("__op_type__", "VARCHAR(16) NULL COMMENT 'CDC操作类型(I/U/D)'");
        }
        if opts.system_metadata.include_event_time {
            push_meta_col("__event_time__", "DATETIME(3) NULL COMMENT '源库事件时间'");
        }
        if opts.system_metadata.include_source_db {
            push_meta_col("__src_db__", "VARCHAR(128) NULL COMMENT '源库名'");
        }
        if opts.system_metadata.include_source_table {
            push_meta_col("__src_table__", "VARCHAR(128) NULL COMMENT '源表名'");
        }
        if opts.system_metadata.include_source_ds_id {
            push_meta_col("__src_ds_id__", "BIGINT NULL COMMENT '来源数据源ID'");
        }
    }

    for pk in effective_pks {
        let target_pk = apply_case(pk, opts.case_strategy);
        if ordered_col_names
            .iter()
            .any(|c| c.eq_ignore_ascii_case(&target_pk))
            && !key_col_names
                .iter()
                .any(|k| k.eq_ignore_ascii_case(&target_pk))
        {
            key_col_names.push(target_pk);
        }
    }
    if !key_col_names.is_empty() {
        let pks_escaped: Vec<String> = key_col_names.iter().map(|k| escape_ident(k)).collect();
        col_defs.push(format!("  PRIMARY KEY ({})", pks_escaped.join(", ")));
    }

    let table_comment = match src_schema.comment.as_deref() {
        Some(c) if !c.is_empty() => format!(
            " COMMENT='{}'",
            c.replace('\\', "\\\\").replace('\'', "''")
        ),
        _ => String::new(),
    };

    let ddl = format!(
        "CREATE TABLE IF NOT EXISTS {}.{} (\n{}\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4{};",
        escape_ident(&opts.target_db),
        escape_ident(&opts.target_table),
        col_defs.join(",\n"),
        table_comment
    );

    BuiltCreateTable {
        ddl,
        target_model: "MYSQL".to_string(),
        ordered_columns: ordered_col_names,
        key_columns: key_col_names,
    }
}

fn escape_pg_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

fn build_postgres_create_table(
    _src_schema: &TableSchema,
    active_cols: &[&ColumnSchema],
    effective_pks: &[String],
    opts: &CreateTableOptions,
) -> BuiltCreateTable {
    let mut col_defs: Vec<String> = Vec::with_capacity(active_cols.len() + 6);
    let mut ordered_col_names: Vec<String> = Vec::new();
    let mut key_col_names: Vec<String> = Vec::new();

    for col in active_cols {
        let is_pk = effective_pks
            .iter()
            .any(|pk| pk.eq_ignore_ascii_case(&col.name));
        let sql_type = opts
            .column_type_overrides
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(&col.name))
            .map(|(_, v)| v.clone())
            .unwrap_or_else(|| {
                map_column_type(
                    opts.source_engine,
                    EngineType::Postgres,
                    col,
                    is_pk,
                    opts.timestamp_precision_override,
                )
                .sql_type
            });
        let target_col_name = apply_case(&col.name, opts.case_strategy);
        ordered_col_names.push(target_col_name.clone());
        let null_str = if is_pk || !col.nullable {
            "NOT NULL"
        } else {
            "NULL"
        };
        col_defs.push(format!(
            "  {} {} {}",
            escape_pg_ident(&target_col_name),
            sql_type,
            null_str
        ));
    }

    if opts.system_metadata.enabled {
        let mut push_meta_col = |raw_name: &str, pg_type: &str| {
            let col_name = apply_case(raw_name, opts.case_strategy);
            if !ordered_col_names
                .iter()
                .any(|existing| existing.eq_ignore_ascii_case(&col_name))
            {
                let is_pk_meta = effective_pks
                    .iter()
                    .any(|pk| pk.eq_ignore_ascii_case(raw_name));
                ordered_col_names.push(col_name.clone());
                col_defs.push(format!(
                    "  {} {} {}",
                    escape_pg_ident(&col_name),
                    pg_type,
                    if is_pk_meta { "NOT NULL" } else { "NULL" }
                ));
            }
        };
        if opts.system_metadata.include_processing_time {
            push_meta_col(&opts.system_metadata.processing_time_column, "TIMESTAMP(3)");
        }
        if opts.system_metadata.include_op_type {
            push_meta_col("__op_type__", "VARCHAR(16)");
        }
        if opts.system_metadata.include_event_time {
            push_meta_col("__event_time__", "TIMESTAMP(3)");
        }
        if opts.system_metadata.include_source_db {
            push_meta_col("__src_db__", "VARCHAR(128)");
        }
        if opts.system_metadata.include_source_table {
            push_meta_col("__src_table__", "VARCHAR(128)");
        }
        if opts.system_metadata.include_source_ds_id {
            push_meta_col("__src_ds_id__", "BIGINT");
        }
    }

    for pk in effective_pks {
        let target_pk = apply_case(pk, opts.case_strategy);
        if ordered_col_names
            .iter()
            .any(|c| c.eq_ignore_ascii_case(&target_pk))
            && !key_col_names
                .iter()
                .any(|k| k.eq_ignore_ascii_case(&target_pk))
        {
            key_col_names.push(target_pk);
        }
    }
    if !key_col_names.is_empty() {
        let pks_escaped: Vec<String> = key_col_names.iter().map(|k| escape_pg_ident(k)).collect();
        col_defs.push(format!("  PRIMARY KEY ({})", pks_escaped.join(", ")));
    }

    let schema_name = if opts.target_db.trim().is_empty() {
        "public"
    } else {
        opts.target_db.trim()
    };
    let ddl = format!(
        "CREATE TABLE IF NOT EXISTS {}.{} (\n{}\n);",
        escape_pg_ident(schema_name),
        escape_pg_ident(&opts.target_table),
        col_defs.join(",\n")
    );
    BuiltCreateTable {
        ddl,
        target_model: "POSTGRES".to_string(),
        ordered_columns: ordered_col_names,
        key_columns: key_col_names,
    }
}

fn build_clickhouse_create_table(
    _src_schema: &TableSchema,
    active_cols: &[&ColumnSchema],
    effective_pks: &[String],
    opts: &CreateTableOptions,
) -> BuiltCreateTable {
    let mut col_defs: Vec<String> = Vec::with_capacity(active_cols.len() + 6);
    let mut ordered_col_names: Vec<String> = Vec::new();
    let mut key_col_names: Vec<String> = Vec::new();

    for col in active_cols {
        let is_pk = effective_pks
            .iter()
            .any(|pk| pk.eq_ignore_ascii_case(&col.name));
        let base_type = opts
            .column_type_overrides
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(&col.name))
            .map(|(_, v)| v.clone())
            .unwrap_or_else(|| {
                map_column_type(
                    opts.source_engine,
                    EngineType::Clickhouse,
                    col,
                    is_pk,
                    opts.timestamp_precision_override,
                )
                .sql_type
            });
        let target_col_name = apply_case(&col.name, opts.case_strategy);
        ordered_col_names.push(target_col_name.clone());
        // ClickHouse ORDER BY / sorting key columns must not be Nullable by default.
        let ch_type = if !is_pk
            && col.nullable
            && !base_type.starts_with("Nullable(")
            && !base_type.starts_with("Array(")
            && !base_type.starts_with("Map(")
        {
            format!("Nullable({})", base_type)
        } else {
            base_type
        };
        col_defs.push(format!("  {} {}", escape_ident(&target_col_name), ch_type));
    }

    if opts.system_metadata.enabled {
        let mut push_meta_col = |raw_name: &str, ch_type: &str| {
            let col_name = apply_case(raw_name, opts.case_strategy);
            if !ordered_col_names
                .iter()
                .any(|existing| existing.eq_ignore_ascii_case(&col_name))
            {
                let is_pk_meta = effective_pks
                    .iter()
                    .any(|pk| pk.eq_ignore_ascii_case(raw_name));
                ordered_col_names.push(col_name.clone());
                let eff_type = if is_pk_meta {
                    ch_type.to_string()
                } else {
                    format!("Nullable({})", ch_type)
                };
                col_defs.push(format!("  {} {}", escape_ident(&col_name), eff_type));
            }
        };
        if opts.system_metadata.include_processing_time {
            push_meta_col(&opts.system_metadata.processing_time_column, "DateTime64(3)");
        }
        if opts.system_metadata.include_op_type {
            push_meta_col("__op_type__", "String");
        }
        if opts.system_metadata.include_event_time {
            push_meta_col("__event_time__", "DateTime64(3)");
        }
        if opts.system_metadata.include_source_db {
            push_meta_col("__src_db__", "String");
        }
        if opts.system_metadata.include_source_table {
            push_meta_col("__src_table__", "String");
        }
        if opts.system_metadata.include_source_ds_id {
            push_meta_col("__src_ds_id__", "Int64");
        }
    }

    for pk in effective_pks {
        let target_pk = apply_case(pk, opts.case_strategy);
        if ordered_col_names
            .iter()
            .any(|c| c.eq_ignore_ascii_case(&target_pk))
            && !key_col_names
                .iter()
                .any(|k| k.eq_ignore_ascii_case(&target_pk))
        {
            key_col_names.push(target_pk);
        }
    }

    let db_name = if opts.target_db.trim().is_empty() {
        "default"
    } else {
        opts.target_db.trim()
    };
    let (engine_clause, order_clause, model) = if !key_col_names.is_empty() {
        let keys_sql: Vec<String> = key_col_names.iter().map(|k| escape_ident(k)).collect();
        (
            "ReplacingMergeTree()",
            format!("ORDER BY ({})", keys_sql.join(", ")),
            "CLICKHOUSE_REPLACING",
        )
    } else {
        ("MergeTree()", "ORDER BY tuple()".to_string(), "CLICKHOUSE_MERGETREE")
    };

    let ddl = format!(
        "CREATE TABLE IF NOT EXISTS {}.{} (\n{}\n) ENGINE = {}\n{}",
        escape_ident(db_name),
        escape_ident(&opts.target_table),
        col_defs.join(",\n"),
        engine_clause,
        order_clause
    );
    BuiltCreateTable {
        ddl,
        target_model: model.to_string(),
        ordered_columns: ordered_col_names,
        key_columns: key_col_names,
    }
}

fn build_snowflake_create_table(
    _src_schema: &TableSchema,
    active_cols: &[&ColumnSchema],
    effective_pks: &[String],
    opts: &CreateTableOptions,
) -> BuiltCreateTable {
    let mut col_defs: Vec<String> = Vec::with_capacity(active_cols.len() + 6);
    let mut ordered_col_names: Vec<String> = Vec::new();
    let mut key_col_names: Vec<String> = Vec::new();

    for col in active_cols {
        let is_pk = effective_pks
            .iter()
            .any(|pk| pk.eq_ignore_ascii_case(&col.name));
        let sql_type = opts
            .column_type_overrides
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(&col.name))
            .map(|(_, v)| v.clone())
            .unwrap_or_else(|| {
                map_column_type(
                    opts.source_engine,
                    EngineType::Snowflake,
                    col,
                    is_pk,
                    opts.timestamp_precision_override,
                )
                .sql_type
            });
        let target_col_name = apply_case(&col.name, opts.case_strategy);
        ordered_col_names.push(target_col_name.clone());
        let null_str = if is_pk || !col.nullable {
            "NOT NULL"
        } else {
            "NULL"
        };
        col_defs.push(format!(
            "  {} {} {}",
            escape_pg_ident(&target_col_name),
            sql_type,
            null_str
        ));
    }

    if opts.system_metadata.enabled {
        let mut push_meta_col = |raw_name: &str, sf_type: &str| {
            let col_name = apply_case(raw_name, opts.case_strategy);
            if !ordered_col_names
                .iter()
                .any(|existing| existing.eq_ignore_ascii_case(&col_name))
            {
                let is_pk_meta = effective_pks
                    .iter()
                    .any(|pk| pk.eq_ignore_ascii_case(raw_name));
                ordered_col_names.push(col_name.clone());
                col_defs.push(format!(
                    "  {} {} {}",
                    escape_pg_ident(&col_name),
                    sf_type,
                    if is_pk_meta { "NOT NULL" } else { "NULL" }
                ));
            }
        };
        if opts.system_metadata.include_processing_time {
            push_meta_col(&opts.system_metadata.processing_time_column, "TIMESTAMP_NTZ(6)");
        }
        if opts.system_metadata.include_op_type {
            push_meta_col("__op_type__", "VARCHAR(16)");
        }
        if opts.system_metadata.include_event_time {
            push_meta_col("__event_time__", "TIMESTAMP_NTZ(6)");
        }
        if opts.system_metadata.include_source_db {
            push_meta_col("__src_db__", "VARCHAR(128)");
        }
        if opts.system_metadata.include_source_table {
            push_meta_col("__src_table__", "VARCHAR(128)");
        }
        if opts.system_metadata.include_source_ds_id {
            push_meta_col("__src_ds_id__", "NUMBER(38, 0)");
        }
    }

    for pk in effective_pks {
        let target_pk = apply_case(pk, opts.case_strategy);
        if ordered_col_names
            .iter()
            .any(|c| c.eq_ignore_ascii_case(&target_pk))
            && !key_col_names
                .iter()
                .any(|k| k.eq_ignore_ascii_case(&target_pk))
        {
            key_col_names.push(target_pk);
        }
    }
    if !key_col_names.is_empty() {
        let pks_escaped: Vec<String> = key_col_names.iter().map(|k| escape_pg_ident(k)).collect();
        col_defs.push(format!("  PRIMARY KEY ({})", pks_escaped.join(", ")));
    }

    let schema_name = if opts.target_db.trim().is_empty() {
        "PUBLIC"
    } else {
        opts.target_db.trim()
    };
    let ddl = format!(
        "CREATE TABLE IF NOT EXISTS {}.{} (\n{}\n);",
        escape_pg_ident(schema_name),
        escape_pg_ident(&opts.target_table),
        col_defs.join(",\n")
    );
    BuiltCreateTable {
        ddl,
        target_model: "SNOWFLAKE".to_string(),
        ordered_columns: ordered_col_names,
        key_columns: key_col_names,
    }
}

fn escape_mssql_ident(name: &str) -> String {
    format!("[{}]", name.replace(']', "]]"))
}

fn build_sqlserver_create_table(
    _src_schema: &TableSchema,
    active_cols: &[&ColumnSchema],
    effective_pks: &[String],
    opts: &CreateTableOptions,
) -> BuiltCreateTable {
    let mut col_defs: Vec<String> = Vec::with_capacity(active_cols.len() + 6);
    let mut ordered_col_names: Vec<String> = Vec::new();
    let mut key_col_names: Vec<String> = Vec::new();

    for col in active_cols {
        let is_pk = effective_pks
            .iter()
            .any(|pk| pk.eq_ignore_ascii_case(&col.name));
        let sql_type = opts
            .column_type_overrides
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(&col.name))
            .map(|(_, v)| v.clone())
            .unwrap_or_else(|| {
                map_column_type(
                    opts.source_engine,
                    EngineType::Sqlserver,
                    col,
                    is_pk,
                    opts.timestamp_precision_override,
                )
                .sql_type
            });
        let target_col_name = apply_case(&col.name, opts.case_strategy);
        ordered_col_names.push(target_col_name.clone());
        let null_str = if is_pk || !col.nullable {
            "NOT NULL"
        } else {
            "NULL"
        };
        col_defs.push(format!(
            "  {} {} {}",
            escape_mssql_ident(&target_col_name),
            sql_type,
            null_str
        ));
    }

    if opts.system_metadata.enabled {
        let mut push_meta_col = |raw_name: &str, mssql_type: &str| {
            let col_name = apply_case(raw_name, opts.case_strategy);
            if !ordered_col_names
                .iter()
                .any(|existing| existing.eq_ignore_ascii_case(&col_name))
            {
                let is_pk_meta = effective_pks
                    .iter()
                    .any(|pk| pk.eq_ignore_ascii_case(raw_name));
                ordered_col_names.push(col_name.clone());
                col_defs.push(format!(
                    "  {} {} {}",
                    escape_mssql_ident(&col_name),
                    mssql_type,
                    if is_pk_meta { "NOT NULL" } else { "NULL" }
                ));
            }
        };
        if opts.system_metadata.include_processing_time {
            push_meta_col(&opts.system_metadata.processing_time_column, "DATETIME2(6)");
        }
        if opts.system_metadata.include_op_type {
            push_meta_col("__op_type__", "NVARCHAR(16)");
        }
        if opts.system_metadata.include_event_time {
            push_meta_col("__event_time__", "DATETIME2(6)");
        }
        if opts.system_metadata.include_source_db {
            push_meta_col("__src_db__", "NVARCHAR(128)");
        }
        if opts.system_metadata.include_source_table {
            push_meta_col("__src_table__", "NVARCHAR(128)");
        }
        if opts.system_metadata.include_source_ds_id {
            push_meta_col("__src_ds_id__", "BIGINT");
        }
    }

    for pk in effective_pks {
        let target_pk = apply_case(pk, opts.case_strategy);
        if ordered_col_names
            .iter()
            .any(|c| c.eq_ignore_ascii_case(&target_pk))
            && !key_col_names
                .iter()
                .any(|k| k.eq_ignore_ascii_case(&target_pk))
        {
            key_col_names.push(target_pk);
        }
    }
    if !key_col_names.is_empty() {
        let pks_escaped: Vec<String> = key_col_names
            .iter()
            .map(|k| escape_mssql_ident(k))
            .collect();
        col_defs.push(format!("  PRIMARY KEY ({})", pks_escaped.join(", ")));
    }

    let schema_name = if opts.target_db.trim().is_empty() {
        "dbo"
    } else {
        opts.target_db.trim()
    };
    let fq = format!(
        "{}.{}",
        escape_mssql_ident(schema_name),
        escape_mssql_ident(&opts.target_table)
    );
    let fq_lit = fq.replace('\'', "''");
    let ddl = format!(
        "IF OBJECT_ID(N'{fq_lit}', N'U') IS NULL\nCREATE TABLE {fq} (\n{}\n);",
        col_defs.join(",\n")
    );
    BuiltCreateTable {
        ddl,
        target_model: "SQLSERVER".to_string(),
        ordered_columns: ordered_col_names,
        key_columns: key_col_names,
    }
}

fn build_schemaless_metadata(
    active_cols: &[&ColumnSchema],
    effective_pks: &[String],
    opts: &CreateTableOptions,
    engine: EngineType,
) -> BuiltCreateTable {
    let ordered_columns: Vec<String> = active_cols
        .iter()
        .map(|c| apply_case(&c.name, opts.case_strategy))
        .collect();
    let key_columns: Vec<String> = effective_pks
        .iter()
        .map(|k| apply_case(k, opts.case_strategy))
        .collect();
    BuiltCreateTable {
        ddl: String::new(),
        target_model: engine.as_str().to_ascii_uppercase(),
        ordered_columns,
        key_columns,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn doris_pk_columns_reordered_to_prefix_with_mow_and_metadata() {
        let mut c1 = ColumnSchema::from_raw_type("remark", "text");
        c1.nullable = true;
        let mut c2 = ColumnSchema::from_raw_type("tenant_id", "bigint(20)");
        c2.nullable = false;
        c2.is_primary_key = true;
        let mut c3 = ColumnSchema::from_raw_type("order_id", "varchar(64)");
        c3.nullable = false;
        c3.is_primary_key = true;
        let mut c4 = ColumnSchema::from_raw_type("created_at", "datetime");
        c4.nullable = false;
        c4.default_value = Some("0000-00-00 00:00:00".to_string());

        let schema = TableSchema {
            database: "ec".to_string(),
            table: "orders".to_string(),
            columns: vec![c1, c2, c3, c4],
            primary_keys: vec!["order_id".to_string(), "tenant_id".to_string()],
            unique_keys: vec![],
            comment: Some("订单表".to_string()),
            table_model: None,
        };

        let opts = CreateTableOptions {
            source_engine: EngineType::Mysql,
            target_engine: EngineType::Doris,
            target_db: "ods_ec".to_string(),
            target_table: "orders".to_string(),
            case_strategy: CaseStrategy::KeepSource,
            system_metadata: SystemMetadataConfig {
                enabled: true,
                ..Default::default()
            },
            doris_buckets: "10".to_string(),
            doris_replication_num: None,
            sync_default_value: true,
            timestamp_precision_override: None,
            custom_primary_keys: vec![],
            column_type_overrides: BTreeMap::new(),
            excluded_columns: vec![],
        };

        let built = build_create_table_ddl(&schema, &opts);
        assert_eq!(built.target_model, "UNIQUE");
        // Composite PK must appear first in PK order
        assert_eq!(&built.ordered_columns[..2], &["order_id", "tenant_id"]);
        assert!(built.ddl.contains("`order_id` VARCHAR(256) NOT NULL"));
        assert!(built.ddl.contains("UNIQUE KEY(`order_id`, `tenant_id`)"));
        assert!(built.ddl.contains("DISTRIBUTED BY HASH(`order_id`, `tenant_id`) BUCKETS 10"));
        assert!(built.ddl.contains("\"enable_unique_key_merge_on_write\" = \"true\""));
        assert!(built.ddl.contains("\"light_schema_change\" = \"true\""));
        assert!(built.ddl.contains("DEFAULT \"1970-01-01 00:00:00\""));
        assert!(built.ddl.contains("`_rustcdc_ingest_time` DATETIME(3)"));
    }

    #[test]
    fn doris_non_pk_table_builds_duplicate_key() {
        let c1 = ColumnSchema::from_raw_type("log_body", "longtext");
        let c2 = ColumnSchema::from_raw_type("req_id", "int(11)");
        let schema = TableSchema {
            database: "oa".to_string(),
            table: "logs".to_string(),
            columns: vec![c1, c2],
            primary_keys: vec![],
            unique_keys: vec![],
            comment: None,
            table_model: None,
        };
        let opts = CreateTableOptions {
            source_engine: EngineType::Mysql,
            target_engine: EngineType::Doris,
            target_db: "ods_oa".to_string(),
            target_table: "logs".to_string(),
            case_strategy: CaseStrategy::Lower,
            system_metadata: SystemMetadataConfig::default(),
            doris_buckets: "AUTO".to_string(),
            doris_replication_num: Some(1),
            sync_default_value: true,
            timestamp_precision_override: None,
            custom_primary_keys: vec![],
            column_type_overrides: BTreeMap::new(),
            excluded_columns: vec![],
        };
        let built = build_create_table_ddl(&schema, &opts);
        assert_eq!(built.target_model, "DUPLICATE");
        assert_eq!(built.ordered_columns[0], "req_id"); // INT moved before STRING
        assert!(built.ddl.contains("DUPLICATE KEY(`req_id`)"));
        assert!(built.ddl.contains("BUCKETS AUTO"));
        assert!(built.ddl.contains("\"replication_num\" = \"1\""));
    }

    #[test]
    fn mysql_target_ddl_includes_all_system_metadata_columns_and_respects_sync_default_value() {
        let schema = TableSchema {
            database: "src".into(),
            table: "orders".into(),
            primary_keys: vec!["id".into()],
            unique_keys: vec![],
            comment: None,
            table_model: None,
            columns: vec![
                ColumnSchema {
                    name: "id".into(),
                    raw_column_type: "bigint".into(),
                    data_type: "bigint".into(),
                    char_max_len: None,
                    numeric_precision: Some(20),
                    numeric_scale: Some(0),
                    datetime_precision: None,
                    is_unsigned: false,
                    nullable: false,
                    default_value: None,
                    default_is_expr: false,
                    comment: None,
                    is_primary_key: true,
                    pk_ordinal: Some(1),
                    auto_increment: false,
                    is_identity: false,
                    identity_always: false,
                    is_generated: false,
                    is_virtual_generated: false,
                },
                ColumnSchema {
                    name: "status".into(),
                    raw_column_type: "varchar(32)".into(),
                    data_type: "varchar".into(),
                    char_max_len: Some(32),
                    numeric_precision: None,
                    numeric_scale: None,
                    datetime_precision: None,
                    is_unsigned: false,
                    nullable: false,
                    default_value: Some("active".into()),
                    default_is_expr: false,
                    comment: None,
                    is_primary_key: false,
                    pk_ordinal: None,
                    auto_increment: false,
                    is_identity: false,
                    identity_always: false,
                    is_generated: false,
                    is_virtual_generated: false,
                },
            ],
        };
        let res = build_create_table_ddl(
            &schema,
            &CreateTableOptions {
                source_engine: EngineType::Mysql,
                target_engine: EngineType::Mysql,
                target_db: "tgt".into(),
                target_table: "orders".into(),
                case_strategy: CaseStrategy::Upper,
                system_metadata: SystemMetadataConfig {
                    enabled: true,
                    include_processing_time: true,
                    processing_time_column: "sync_ts".into(),
                    include_op_type: true,
                    include_event_time: true,
                    include_source_db: true,
                    include_source_table: true,
                    include_source_ds_id: false,
                },
                doris_buckets: "10".into(),
                doris_replication_num: None,
                sync_default_value: false,
                timestamp_precision_override: None,
                custom_primary_keys: vec![],
                column_type_overrides: BTreeMap::new(),
                excluded_columns: vec![],
            },
        );
        assert!(res.ddl.contains("`SYNC_TS` DATETIME(3)"));
        assert!(res.ddl.contains("`__OP_TYPE__` VARCHAR(16)"));
        assert!(res.ddl.contains("`__EVENT_TIME__` DATETIME(3)"));
        assert!(res.ddl.contains("`__SRC_DB__` VARCHAR(128)"));
        assert!(res.ddl.contains("`__SRC_TABLE__` VARCHAR(128)"));
        assert!(!res.ddl.contains("DEFAULT 'active'"));
    }

    #[test]
    fn sharding_composite_pk_supports_system_metadata_columns_and_excludes_doris_complex_key() {
        let mut c1 = ColumnSchema::from_raw_type("id", "bigint");
        c1.nullable = false;
        c1.is_primary_key = true;
        let c2 = ColumnSchema::from_raw_type("tags", "array<varchar(64)>");
        let schema = TableSchema {
            database: "shop_01".into(),
            table: "orders_01".into(),
            columns: vec![c1, c2],
            primary_keys: vec!["id".into()],
            unique_keys: vec![],
            comment: None,
            table_model: None,
        };
        let built = build_create_table_ddl(
            &schema,
            &CreateTableOptions {
                source_engine: EngineType::Mysql,
                target_engine: EngineType::Doris,
                target_db: "ods".into(),
                target_table: "orders_all".into(),
                case_strategy: CaseStrategy::KeepSource,
                system_metadata: SystemMetadataConfig {
                    enabled: true,
                    include_processing_time: false,
                    include_source_db: true,
                    include_source_table: true,
                    ..Default::default()
                },
                doris_buckets: "10".into(),
                doris_replication_num: None,
                sync_default_value: false,
                timestamp_precision_override: None,
                custom_primary_keys: vec![
                    "__src_db__".into(),
                    "__src_table__".into(),
                    "id".into(),
                ],
                column_type_overrides: BTreeMap::new(),
                excluded_columns: vec![],
            },
        );
        assert_eq!(built.key_columns, vec!["__src_db__", "__src_table__", "id"]);
        assert!(built.ddl.contains("UNIQUE KEY(`__src_db__`, `__src_table__`, `id`)"));
        // System metadata columns promoted to PK must NOT be duplicated at table tail
        assert_eq!(built.ddl.matches("`__src_db__`").count(), 3); // col def + UNIQUE KEY + HASH

        // Non-PK Doris->Doris table containing ARRAY<T> must NOT put ARRAY into DUPLICATE KEY
        let non_pk_doris = TableSchema {
            database: "src_d".into(),
            table: "arr_tbl".into(),
            columns: vec![
                ColumnSchema::from_raw_type("tags", "array<varchar(64)>"),
                ColumnSchema::from_raw_type("uid", "bigint"),
            ],
            primary_keys: vec![],
            unique_keys: vec![],
            comment: None,
            table_model: Some("DUPLICATE".into()),
        };
        let built_arr = build_create_table_ddl(
            &non_pk_doris,
            &CreateTableOptions {
                source_engine: EngineType::Doris,
                target_engine: EngineType::Doris,
                target_db: "dst_d".into(),
                target_table: "arr_tbl".into(),
                case_strategy: CaseStrategy::KeepSource,
                system_metadata: SystemMetadataConfig::default(),
                doris_buckets: "AUTO".into(),
                doris_replication_num: None,
                sync_default_value: false,
                timestamp_precision_override: None,
                custom_primary_keys: vec![],
                column_type_overrides: BTreeMap::new(),
                excluded_columns: vec![],
            },
        );
        assert_eq!(built_arr.key_columns, vec!["uid"]);
        assert!(built_arr.ddl.contains("DUPLICATE KEY(`uid`)"));
    }

    #[test]
    fn auto_promotes_src_ds_id_into_primary_keys_for_doris_and_mysql() {
        let mut c1 = ColumnSchema::from_raw_type("id", "bigint");
        c1.nullable = false;
        c1.is_primary_key = true;
        let c2 = ColumnSchema::from_raw_type("name", "varchar(64)");
        let schema = TableSchema {
            database: "shop".into(),
            table: "orders".into(),
            columns: vec![c1, c2],
            primary_keys: vec!["id".into()],
            unique_keys: vec![],
            comment: None,
            table_model: None,
        };
        let sys_meta = SystemMetadataConfig {
            enabled: true,
            include_processing_time: false,
            include_source_ds_id: true,
            ..Default::default()
        };

        let doris = build_create_table_ddl(
            &schema,
            &CreateTableOptions {
                source_engine: EngineType::Mysql,
                target_engine: EngineType::Doris,
                target_db: "ods".into(),
                target_table: "orders_merged".into(),
                case_strategy: CaseStrategy::KeepSource,
                system_metadata: sys_meta.clone(),
                doris_buckets: "10".into(),
                doris_replication_num: None,
                sync_default_value: false,
                timestamp_precision_override: None,
                custom_primary_keys: vec![],
                column_type_overrides: BTreeMap::new(),
                excluded_columns: vec![],
            },
        );
        assert_eq!(doris.key_columns, vec!["__src_ds_id__", "id"]);
        assert!(doris.ddl.contains("UNIQUE KEY(`__src_ds_id__`, `id`)"));
        assert_eq!(doris.ddl.matches("`__src_ds_id__`").count(), 3); // col def + UNIQUE KEY + HASH

        let mysql = build_create_table_ddl(
            &schema,
            &CreateTableOptions {
                source_engine: EngineType::Mysql,
                target_engine: EngineType::Mysql,
                target_db: "ods".into(),
                target_table: "orders_merged".into(),
                case_strategy: CaseStrategy::KeepSource,
                system_metadata: sys_meta,
                doris_buckets: "10".into(),
                doris_replication_num: None,
                sync_default_value: false,
                timestamp_precision_override: None,
                custom_primary_keys: vec![],
                column_type_overrides: BTreeMap::new(),
                excluded_columns: vec![],
            },
        );
        assert_eq!(mysql.key_columns, vec!["__src_ds_id__", "id"]);
        assert!(mysql.ddl.contains("`__src_ds_id__` BIGINT NOT NULL"));
        assert!(mysql.ddl.contains("PRIMARY KEY (`__src_ds_id__`, `id`)"));
    }

    #[test]
    fn ddl_builder_fixes_duplicate_key_overrides_custom_pk_default_null_zero_date_and_wide_varchar() {
        // 1. column_type_overrides must resolve BEFORE Doris DUPLICATE KEY selection
        let non_pk = TableSchema {
            database: "d".into(),
            table: "t".into(),
            columns: vec![
                ColumnSchema::from_raw_type("a", "int"),
                ColumnSchema::from_raw_type("b", "text"),
            ],
            primary_keys: vec![],
            unique_keys: vec![],
            comment: None,
            table_model: None,
        };
        let mut overrides = BTreeMap::new();
        overrides.insert("a".into(), "STRING".into());
        overrides.insert("b".into(), "VARCHAR(128)".into());
        let doris_ov = build_create_table_ddl(
            &non_pk,
            &CreateTableOptions {
                source_engine: EngineType::Mysql,
                target_engine: EngineType::Doris,
                target_db: "ods".into(),
                target_table: "t".into(),
                case_strategy: CaseStrategy::KeepSource,
                system_metadata: SystemMetadataConfig::default(),
                doris_buckets: "AUTO".into(),
                doris_replication_num: None,
                sync_default_value: false,
                timestamp_precision_override: None,
                custom_primary_keys: vec![],
                column_type_overrides: overrides,
                excluded_columns: vec![],
            },
        );
        assert_eq!(doris_ov.key_columns, vec!["b"]);
        assert!(doris_ov.ddl.contains("DUPLICATE KEY(`b`)"));
        assert!(!doris_ov.ddl.contains("DUPLICATE KEY(`a`"));

        // 2. Custom PK promoted from nullable column with DEFAULT NULL must NOT emit NOT NULL DEFAULT NULL,
        // and MySQL zero-date defaults must be sanitized safely.
        let mut pk_col = ColumnSchema::from_raw_type("code", "int");
        pk_col.nullable = true;
        pk_col.default_value = Some("NULL".into());
        let mut dt_col = ColumnSchema::from_raw_type("d", "date");
        dt_col.nullable = false;
        dt_col.default_value = Some("0000-00-00".into());
        let mut ts_col = ColumnSchema::from_raw_type("dt", "datetime");
        ts_col.nullable = false;
        ts_col.default_value = Some("0000-00-00 00:00:00".into());
        let s2 = TableSchema {
            database: "d".into(),
            table: "t2".into(),
            columns: vec![pk_col, dt_col, ts_col],
            primary_keys: vec![],
            unique_keys: vec![],
            comment: None,
            table_model: None,
        };
        let m2 = build_create_table_ddl(
            &s2,
            &CreateTableOptions {
                source_engine: EngineType::Mysql,
                target_engine: EngineType::Mysql,
                target_db: "tgt".into(),
                target_table: "t2".into(),
                case_strategy: CaseStrategy::KeepSource,
                system_metadata: SystemMetadataConfig::default(),
                doris_buckets: "10".into(),
                doris_replication_num: None,
                sync_default_value: true,
                timestamp_precision_override: None,
                custom_primary_keys: vec!["code".into()],
                column_type_overrides: BTreeMap::new(),
                excluded_columns: vec![],
            },
        );
        assert!(!m2.ddl.contains("NOT NULL DEFAULT NULL"), "ddl={}", m2.ddl);
        assert!(m2.ddl.contains("DEFAULT '1970-01-01'"), "ddl={}", m2.ddl);
        assert!(m2.ddl.contains("DEFAULT '1970-01-01 00:00:00'"), "ddl={}", m2.ddl);

        let d2 = build_create_table_ddl(
            &s2,
            &CreateTableOptions {
                source_engine: EngineType::Mysql,
                target_engine: EngineType::Doris,
                target_db: "ods".into(),
                target_table: "t2".into(),
                case_strategy: CaseStrategy::KeepSource,
                system_metadata: SystemMetadataConfig::default(),
                doris_buckets: "10".into(),
                doris_replication_num: None,
                sync_default_value: true,
                timestamp_precision_override: None,
                custom_primary_keys: vec!["code".into()],
                column_type_overrides: BTreeMap::new(),
                excluded_columns: vec![],
            },
        );
        assert!(!d2.ddl.contains("NOT NULL DEFAULT NULL"), "ddl={}", d2.ddl);

        // 3. Doris -> MySQL wide VARCHAR row width cap downgrades wide non-PK VARCHARs to MEDIUMTEXT
        let mut wide_cols = vec![{
            let mut id = ColumnSchema::from_raw_type("id", "bigint");
            id.nullable = false;
            id.is_primary_key = true;
            id
        }];
        wide_cols.push(ColumnSchema::from_raw_type("small_code", "varchar(32)"));
        for i in 0..6 {
            wide_cols.push(ColumnSchema::from_raw_type(format!("wide_{}", i), "varchar(4000)"));
        }
        let wide_schema = TableSchema {
            database: "doris_src".into(),
            table: "wide_tbl".into(),
            columns: wide_cols,
            primary_keys: vec!["id".into()],
            unique_keys: vec![],
            comment: None,
            table_model: Some("UNIQUE".into()),
        };
        let wide_mysql = build_create_table_ddl(
            &wide_schema,
            &CreateTableOptions {
                source_engine: EngineType::Doris,
                target_engine: EngineType::Mysql,
                target_db: "mysql_tgt".into(),
                target_table: "wide_tbl".into(),
                case_strategy: CaseStrategy::KeepSource,
                system_metadata: SystemMetadataConfig::default(),
                doris_buckets: "10".into(),
                doris_replication_num: None,
                sync_default_value: true,
                timestamp_precision_override: None,
                custom_primary_keys: vec![],
                column_type_overrides: BTreeMap::new(),
                excluded_columns: vec![],
            },
        );
        assert!(wide_mysql.ddl.contains("`small_code` VARCHAR(32)"));
        assert!(wide_mysql.ddl.contains("MEDIUMTEXT"), "ddl={}", wide_mysql.ddl);
    }

    #[test]
    fn mysql_default_current_timestamp_aligns_fsp_with_target_sql_type() {
        let mut c_ts0 = ColumnSchema::from_raw_type("created_at", "datetime");
        c_ts0.nullable = false;
        c_ts0.default_value = Some("CURRENT_TIMESTAMP".into());

        let mut c_ts6 = ColumnSchema::from_raw_type("updated_at", "datetime(6)");
        c_ts6.nullable = false;
        c_ts6.default_value = Some("CURRENT_TIMESTAMP(6)".into());

        let schema = TableSchema {
            database: "doris_src".into(),
            table: "events".into(),
            columns: vec![c_ts0, c_ts6],
            primary_keys: vec![],
            unique_keys: vec![],
            comment: None,
            table_model: None,
        };

        // Precision overridden to 3 -> both DATETIME(3) columns get DEFAULT CURRENT_TIMESTAMP(3)
        let built_p3 = build_create_table_ddl(
            &schema,
            &CreateTableOptions {
                source_engine: EngineType::Doris,
                target_engine: EngineType::Mysql,
                target_db: "tgt".into(),
                target_table: "events".into(),
                case_strategy: CaseStrategy::KeepSource,
                system_metadata: SystemMetadataConfig::default(),
                doris_buckets: "10".into(),
                doris_replication_num: None,
                sync_default_value: true,
                timestamp_precision_override: Some(3),
                custom_primary_keys: vec![],
                column_type_overrides: BTreeMap::new(),
                excluded_columns: vec![],
            },
        );
        assert!(
            built_p3
                .ddl
                .contains("`created_at` DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3)"),
            "ddl={}",
            built_p3.ddl
        );
        assert!(
            built_p3
                .ddl
                .contains("`updated_at` DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3)"),
            "ddl={}",
            built_p3.ddl
        );

        // Precision overridden to 0 -> DATETIME (no fsp) gets DEFAULT CURRENT_TIMESTAMP (no (6)!)
        let built_p0 = build_create_table_ddl(
            &schema,
            &CreateTableOptions {
                source_engine: EngineType::Doris,
                target_engine: EngineType::Mysql,
                target_db: "tgt".into(),
                target_table: "events".into(),
                case_strategy: CaseStrategy::KeepSource,
                system_metadata: SystemMetadataConfig::default(),
                doris_buckets: "10".into(),
                doris_replication_num: None,
                sync_default_value: true,
                timestamp_precision_override: Some(0),
                custom_primary_keys: vec![],
                column_type_overrides: BTreeMap::new(),
                excluded_columns: vec![],
            },
        );
        assert!(
            built_p0
                .ddl
                .contains("`updated_at` DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP"),
            "ddl={}",
            built_p0.ddl
        );
        assert!(
            !built_p0.ddl.contains("CURRENT_TIMESTAMP(6)"),
            "ddl={}",
            built_p0.ddl
        );
    }

    #[test]
    fn builds_clickhouse_replacing_mergetree_and_snowflake_ddl() {
        let mut id = ColumnSchema::from_raw_type("id", "bigint");
        id.nullable = false;
        id.is_primary_key = true;
        let mut amount = ColumnSchema::from_raw_type("amount", "decimal(18, 4)");
        amount.nullable = true;
        let mut created_at = ColumnSchema::from_raw_type("created_at", "datetime(3)");
        created_at.nullable = true;

        let schema = TableSchema {
            database: "app".into(),
            table: "orders".into(),
            columns: vec![id, amount, created_at],
            primary_keys: vec!["id".into()],
            unique_keys: vec![],
            comment: None,
            table_model: None,
        };

        let ch_built = build_create_table_ddl(
            &schema,
            &CreateTableOptions {
                source_engine: EngineType::Mysql,
                target_engine: EngineType::Clickhouse,
                target_db: "dwd".into(),
                target_table: "orders".into(),
                case_strategy: CaseStrategy::KeepSource,
                system_metadata: SystemMetadataConfig::default(),
                doris_buckets: "10".into(),
                doris_replication_num: None,
                sync_default_value: true,
                timestamp_precision_override: None,
                custom_primary_keys: vec![],
                column_type_overrides: BTreeMap::new(),
                excluded_columns: vec![],
            },
        );
        assert_eq!(ch_built.target_model, "CLICKHOUSE_REPLACING");
        assert!(ch_built.ddl.contains("`id` Int64"), "ddl={}", ch_built.ddl);
        assert!(
            ch_built.ddl.contains("`amount` Nullable(Decimal(18, 4))"),
            "ddl={}",
            ch_built.ddl
        );
        assert!(ch_built.ddl.contains("ENGINE = ReplacingMergeTree()"));
        assert!(ch_built.ddl.contains("ORDER BY (`id`)"));

        let sf_built = build_create_table_ddl(
            &schema,
            &CreateTableOptions {
                source_engine: EngineType::Mysql,
                target_engine: EngineType::Snowflake,
                target_db: "ANALYTICS".into(),
                target_table: "ORDERS".into(),
                case_strategy: CaseStrategy::Upper,
                system_metadata: SystemMetadataConfig::default(),
                doris_buckets: "10".into(),
                doris_replication_num: None,
                sync_default_value: true,
                timestamp_precision_override: None,
                custom_primary_keys: vec![],
                column_type_overrides: BTreeMap::new(),
                excluded_columns: vec![],
            },
        );
        assert_eq!(sf_built.target_model, "SNOWFLAKE");
        assert!(sf_built.ddl.contains("\"ID\" NUMBER(38, 0) NOT NULL"), "ddl={}", sf_built.ddl);
        assert!(sf_built.ddl.contains("\"AMOUNT\" NUMBER(18, 4) NULL"), "ddl={}", sf_built.ddl);
        assert!(sf_built.ddl.contains("PRIMARY KEY (\"ID\")"));
    }
}
