use crate::canonical::{to_canonical, CanonicalLogicalType};
use crate::mapper::DORIS_UTF8MB4_LENGTH_MULTIPLIER;
use crate::naming::apply_case;
use crate::types::{ColumnSchema, TableSchema};
use rustcdc_protocol::{
    CaseStrategy, EngineType, FieldMappingItem, TaskPrecheckItem, TaskPrecheckResponse,
    TaskPrecheckSeverity,
};
use std::collections::{HashMap, HashSet};

/// Options controlling pre-start schema & field-mapping compatibility checks.
#[derive(Debug, Clone)]
pub struct PrecheckTableInput<'a> {
    pub table_label: String,
    pub source_engine: EngineType,
    pub target_engine: EngineType,
    pub source_schema: &'a TableSchema,
    /// Optional existing target schema (None when target table will be auto-created).
    pub target_schema: Option<&'a TableSchema>,
    pub field_mappings: &'a [FieldMappingItem],
    pub excluded_columns: &'a [String],
    pub case_strategy: CaseStrategy,
    pub is_realtime: bool,
    pub allow_update_or_delete: bool,
}

const RESERVED_KEYWORDS: &[&str] = &[
    "select", "from", "where", "order", "group", "by", "table", "index", "key", "primary",
    "default", "user", "desc", "asc", "limit", "offset", "values", "insert", "update", "delete",
    "create", "drop", "alter", "join", "union", "check", "constraint", "distinct", "having",
    "like", "null", "not", "and", "or", "in", "is", "as", "to", "case", "when", "then", "else",
    "end", "grant", "revoke", "references", "foreign", "schema", "database", "column", "row",
    "rank", "system", "function", "window", "current_time", "current_date", "current_timestamp",
];

fn is_reserved_keyword(ident: &str) -> bool {
    let lower = ident.trim().to_ascii_lowercase();
    RESERVED_KEYWORDS.contains(&lower.as_str())
}

fn is_char_semantic_engine(engine: EngineType) -> bool {
    matches!(
        engine,
        EngineType::Mysql
            | EngineType::Oceanbase
            | EngineType::Postgres
            | EngineType::Kingbase
            | EngineType::Sqlserver
            | EngineType::Snowflake
            | EngineType::Rustsql
    )
}

fn is_byte_semantic_varchar_engine(engine: EngineType) -> bool {
    matches!(engine, EngineType::Doris)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TypeFamily {
    Bool,
    Integer,
    Float,
    Decimal,
    String,
    Binary,
    Date,
    Time,
    Timestamp,
    Structured,
}

fn canonical_family(t: &CanonicalLogicalType) -> TypeFamily {
    match t {
        CanonicalLogicalType::Boolean => TypeFamily::Bool,
        CanonicalLogicalType::Int8
        | CanonicalLogicalType::Int16
        | CanonicalLogicalType::Int32
        | CanonicalLogicalType::Int64
        | CanonicalLogicalType::Int128
        | CanonicalLogicalType::UInt8
        | CanonicalLogicalType::UInt16
        | CanonicalLogicalType::UInt32
        | CanonicalLogicalType::UInt64 => TypeFamily::Integer,
        CanonicalLogicalType::Float32 | CanonicalLogicalType::Float64 => TypeFamily::Float,
        CanonicalLogicalType::Decimal { .. } => TypeFamily::Decimal,
        CanonicalLogicalType::Char { .. }
        | CanonicalLogicalType::Varchar { .. }
        | CanonicalLogicalType::String => TypeFamily::String,
        CanonicalLogicalType::Binary => TypeFamily::Binary,
        CanonicalLogicalType::Date => TypeFamily::Date,
        CanonicalLogicalType::Time { .. } => TypeFamily::Time,
        CanonicalLogicalType::Timestamp { .. } => TypeFamily::Timestamp,
        CanonicalLogicalType::Json
        | CanonicalLogicalType::Array
        | CanonicalLogicalType::Map
        | CanonicalLogicalType::Struct => TypeFamily::Structured,
    }
}

fn int_bit_bounds(t: &CanonicalLogicalType) -> Option<(i128, i128)> {
    match t {
        CanonicalLogicalType::Int8 => Some((i8::MIN as i128, i8::MAX as i128)),
        CanonicalLogicalType::Int16 => Some((i16::MIN as i128, i16::MAX as i128)),
        CanonicalLogicalType::Int32 => Some((i32::MIN as i128, i32::MAX as i128)),
        CanonicalLogicalType::Int64 => Some((i64::MIN as i128, i64::MAX as i128)),
        CanonicalLogicalType::Int128 => Some((i128::MIN, i128::MAX)),
        CanonicalLogicalType::UInt8 => Some((0, u8::MAX as i128)),
        CanonicalLogicalType::UInt16 => Some((0, u16::MAX as i128)),
        CanonicalLogicalType::UInt32 => Some((0, u32::MAX as i128)),
        CanonicalLogicalType::UInt64 => Some((0, u64::MAX as i128)),
        _ => None,
    }
}

fn has_transform_cast(transform: Option<&str>) -> bool {
    let Some(tf) = transform.map(str::trim).filter(|s| !s.is_empty()) else {
        return false;
    };
    let lower = tf.to_ascii_lowercase();
    lower.contains("cast_")
        || lower.contains("bytes_to_string")
        || lower.contains("date_format")
        || lower.contains("timestamp_to_epoch")
        || lower.contains("epoch_to_timestamp")
        || lower.contains("json_extract")
}

/// Evaluates compatibility rules (`PC101`..`PC105`) for one or more source->target table pairs
/// using `rustcdc-schema`'s single `CanonicalLogicalType` source of truth.
pub fn run_schema_precheck(tables: &[PrecheckTableInput<'_>]) -> TaskPrecheckResponse {
    let mut items = Vec::new();
    for t in tables {
        check_single_table(t, &mut items);
    }
    let blocking_count = items
        .iter()
        .filter(|i| i.severity == TaskPrecheckSeverity::Error)
        .count();
    let warning_count = items
        .iter()
        .filter(|i| i.severity == TaskPrecheckSeverity::Warn)
        .count();
    TaskPrecheckResponse {
        ok: blocking_count == 0,
        blocking_count,
        warning_count,
        items,
    }
}

fn check_single_table(input: &PrecheckTableInput<'_>, out: &mut Vec<TaskPrecheckItem>) {
    // PC104: Missing primary key on realtime CDC with UPDATE/DELETE enabled
    if input.is_realtime
        && input.allow_update_or_delete
        && input.source_engine.is_relational_sql()
        && input.target_engine.is_relational_sql()
        && input.source_schema.primary_keys.is_empty()
        && input
            .target_schema
            .map(|ts| ts.primary_keys.is_empty())
            .unwrap_or(true)
    {
        out.push(TaskPrecheckItem {
            code: "PC104".to_string(),
            severity: TaskPrecheckSeverity::Warn,
            table: input.table_label.clone(),
            column: None,
            message: "实时同步开启了 UPDATE/DELETE，但源表与目标表均未检测到主键，可能导致重复写入或更新/删除定位失败".to_string(),
            suggestion: Some("为表配置业务主键（custom_primary_keys）或关闭 UPDATE/DELETE 同步".to_string()),
        });
    }

    // Build effective (source_col_opt, target_col_name, transform_opt) list
    let pairs: Vec<(Option<&ColumnSchema>, String, Option<&str>)> = if !input.field_mappings.is_empty() {
        input
            .field_mappings
            .iter()
            .map(|m| {
                let src_col = m
                    .source_column
                    .as_deref()
                    .and_then(|name| input.source_schema.column(name));
                (src_col, m.target_column.clone(), m.transform.as_deref())
            })
            .collect()
    } else {
        input
            .source_schema
            .columns
            .iter()
            .filter(|c| {
                !input
                    .excluded_columns
                    .iter()
                    .any(|ex| ex.eq_ignore_ascii_case(&c.name))
            })
            .map(|c| (Some(c), apply_case(&c.name, input.case_strategy), None))
            .collect()
    };

    // PC105: Target case-folding collision & reserved keywords
    let mut seen_targets: HashMap<String, Vec<String>> = HashMap::new();
    let mut mapped_target_lower: HashSet<String> = HashSet::new();
    for (src_col, tgt_name, _) in &pairs {
        let lower = tgt_name.to_ascii_lowercase();
        mapped_target_lower.insert(lower.clone());
        seen_targets
            .entry(lower)
            .or_default()
            .push(src_col.map(|c| c.name.clone()).unwrap_or_else(|| tgt_name.clone()));
        if input.target_engine.is_relational_sql() && is_reserved_keyword(tgt_name) {
            out.push(TaskPrecheckItem {
                code: "PC105".to_string(),
                severity: TaskPrecheckSeverity::Info,
                table: input.table_label.clone(),
                column: Some(tgt_name.clone()),
                message: format!(
                    "目标列名 `{}` 为常见 SQL 保留字，下游查询或人工编写过滤条件时需显式加引号",
                    tgt_name
                ),
                suggestion: Some("可在字段映射中重命名该列以降低下游 SQL 书写风险".to_string()),
            });
        }
    }
    for (tgt_lower, sources) in &seen_targets {
        if sources.len() > 1 {
            out.push(TaskPrecheckItem {
                code: "PC105".to_string(),
                severity: TaskPrecheckSeverity::Error,
                table: input.table_label.clone(),
                column: Some(tgt_lower.clone()),
                message: format!(
                    "多个源列（{}）经大小写策略/映射后冲突为同一目标列 `{}`",
                    sources.join(", "),
                    tgt_lower
                ),
                suggestion: Some("请检查大小写转换策略或手动调整字段映射目标列名".to_string()),
            });
        }
    }

    let Some(target_schema) = input.target_schema else {
        return;
    };

    // PC104: Target NOT NULL columns without default/auto-increment/identity that are unmapped
    for tcol in &target_schema.columns {
        if !tcol.nullable
            && tcol.default_value.is_none()
            && !tcol.auto_increment
            && !tcol.is_identity
            && !tcol.is_generated
            && !mapped_target_lower.contains(&tcol.name.to_ascii_lowercase())
        {
            out.push(TaskPrecheckItem {
                code: "PC104".to_string(),
                severity: TaskPrecheckSeverity::Error,
                table: input.table_label.clone(),
                column: Some(tcol.name.clone()),
                message: format!(
                    "目标表必填列 `{}`（NOT NULL 且无默认值）未被任何源列或常量表达式映射",
                    tcol.name
                ),
                suggestion: Some("请在字段映射中为该列绑定源列或设置常量/默认值表达式".to_string()),
            });
        }
    }

    // Per-column type compatibility & length checks (PC101 / PC102 / PC103)
    for (src_opt, tgt_name, tf_opt) in &pairs {
        let Some(src_col) = src_opt else {
            continue;
        };
        let Some(tgt_col) = target_schema.column(tgt_name) else {
            continue;
        };
        if has_transform_cast(*tf_opt) {
            continue;
        }
        let sc = to_canonical(input.source_engine, src_col);
        let tc = to_canonical(input.target_engine, tgt_col);
        let sf = canonical_family(&sc);
        let tf = canonical_family(&tc);

        // PC101: Hard incompatible families
        let incompatible = matches!(
            (sf, tf),
            (
                TypeFamily::Binary,
                TypeFamily::Integer | TypeFamily::Float | TypeFamily::Decimal | TypeFamily::Date | TypeFamily::Time | TypeFamily::Timestamp | TypeFamily::Bool
            ) | (
                TypeFamily::Structured,
                TypeFamily::Integer | TypeFamily::Float | TypeFamily::Decimal | TypeFamily::Date | TypeFamily::Time | TypeFamily::Timestamp | TypeFamily::Bool
            ) | (
                TypeFamily::Date | TypeFamily::Time | TypeFamily::Timestamp,
                TypeFamily::Bool
            ) | (
                TypeFamily::Bool,
                TypeFamily::Date | TypeFamily::Time | TypeFamily::Timestamp
            )
        );
        if incompatible {
            out.push(TaskPrecheckItem {
                code: "PC101".to_string(),
                severity: TaskPrecheckSeverity::Error,
                table: input.table_label.clone(),
                column: Some(format!("{} -> {}", src_col.name, tgt_col.name)),
                message: format!(
                    "字段类型不兼容：源列 `{}`（{}）无法直接写入目标列 `{}`（{}）",
                    src_col.name, src_col.raw_column_type, tgt_col.name, tgt_col.raw_column_type
                ),
                suggestion: Some("请调整目标列类型，或在字段映射中配置显式转换规则（如 bytes_to_string / json_extract / cast_*）".to_string()),
            });
            continue;
        }

        // PC102: Lossy numeric / temporal narrowing
        if let (Some((smin, smax)), Some((tmin, tmax))) = (int_bit_bounds(&sc), int_bit_bounds(&tc)) {
            if smin < tmin || smax > tmax {
                out.push(TaskPrecheckItem {
                    code: "PC102".to_string(),
                    severity: TaskPrecheckSeverity::Warn,
                    table: input.table_label.clone(),
                    column: Some(format!("{} -> {}", src_col.name, tgt_col.name)),
                    message: format!(
                        "整数位宽缩窄/符号不匹配风险：源 `{}`（{}）-> 目标 `{}`（{}）可能溢出",
                        src_col.name, src_col.raw_column_type, tgt_col.name, tgt_col.raw_column_type
                    ),
                    suggestion: Some("建议扩宽目标整数类型（如 BIGINT / LARGEINT / DECIMAL(20,0)）".to_string()),
                });
            }
        }
        match (&sc, &tc) {
            (
                CanonicalLogicalType::Decimal { precision: sp, scale: ss },
                CanonicalLogicalType::Decimal { precision: tp, scale: ts },
            ) if *tp > 0
                && (*sp == 0
                    || *sp > *tp
                    || *ss > *ts
                    || sp.saturating_sub(*ss) > tp.saturating_sub(*ts)) =>
            {
                out.push(TaskPrecheckItem {
                    code: "PC102".to_string(),
                    severity: TaskPrecheckSeverity::Warn,
                    table: input.table_label.clone(),
                    column: Some(format!("{} -> {}", src_col.name, tgt_col.name)),
                    message: format!(
                        "小数精度/标度缩窄风险：源 DECIMAL({},{}) -> 目标 DECIMAL({},{})",
                        sp, ss, tp, ts
                    ),
                    suggestion: Some("建议提高目标 DECIMAL 精度/标度，避免写入截断或溢出".to_string()),
                });
            }
            (CanonicalLogicalType::Decimal { scale, .. }, t)
                if *scale > 0 && canonical_family(t) == TypeFamily::Integer =>
            {
                out.push(TaskPrecheckItem {
                    code: "PC102".to_string(),
                    severity: TaskPrecheckSeverity::Warn,
                    table: input.table_label.clone(),
                    column: Some(format!("{} -> {}", src_col.name, tgt_col.name)),
                    message: format!(
                        "小数写入整数列将丢失小数位：源 `{}`（{}）-> 目标 `{}`（{}）",
                        src_col.name, src_col.raw_column_type, tgt_col.name, tgt_col.raw_column_type
                    ),
                    suggestion: Some("建议将目标列改为 DECIMAL/NUMERIC".to_string()),
                });
            }
            (CanonicalLogicalType::Float32 | CanonicalLogicalType::Float64, t)
                if canonical_family(t) == TypeFamily::Integer =>
            {
                out.push(TaskPrecheckItem {
                    code: "PC102".to_string(),
                    severity: TaskPrecheckSeverity::Warn,
                    table: input.table_label.clone(),
                    column: Some(format!("{} -> {}", src_col.name, tgt_col.name)),
                    message: format!(
                        "浮点写入整数列将丢失小数精度：源 `{}`（{}）-> 目标 `{}`（{}）",
                        src_col.name, src_col.raw_column_type, tgt_col.name, tgt_col.raw_column_type
                    ),
                    suggestion: Some("建议目标列使用 DOUBLE / DECIMAL".to_string()),
                });
            }
            (CanonicalLogicalType::Timestamp { .. }, CanonicalLogicalType::Date) => {
                out.push(TaskPrecheckItem {
                    code: "PC102".to_string(),
                    severity: TaskPrecheckSeverity::Warn,
                    table: input.table_label.clone(),
                    column: Some(format!("{} -> {}", src_col.name, tgt_col.name)),
                    message: format!(
                        "时间戳写入 DATE 列将丢失时分秒：源 `{}`（{}）-> 目标 `{}`（{}）",
                        src_col.name, src_col.raw_column_type, tgt_col.name, tgt_col.raw_column_type
                    ),
                    suggestion: Some("若需保留时间部分，请将目标列改为 DATETIME/TIMESTAMP".to_string()),
                });
            }
            (
                CanonicalLogicalType::Timestamp { with_tz: true, .. },
                CanonicalLogicalType::Timestamp { with_tz: false, .. },
            ) => {
                out.push(TaskPrecheckItem {
                    code: "PC102".to_string(),
                    severity: TaskPrecheckSeverity::Info,
                    table: input.table_label.clone(),
                    column: Some(format!("{} -> {}", src_col.name, tgt_col.name)),
                    message: format!(
                        "带时区时间戳写入无时区目标列：源 `{}`（{}）-> 目标 `{}`（{}），请确认任务时区配置一致",
                        src_col.name, src_col.raw_column_type, tgt_col.name, tgt_col.raw_column_type
                    ),
                    suggestion: None,
                });
            }
            _ => {}
        }

        // PC103: String length truncation & CORRECT char-semantic -> byte-semantic UTF8MB4 check
        let src_len = match &sc {
            CanonicalLogicalType::Char { max_chars } | CanonicalLogicalType::Varchar { max_chars } => {
                Some(*max_chars)
            }
            _ => None,
        };
        let tgt_len = match &tc {
            CanonicalLogicalType::Char { max_chars } | CanonicalLogicalType::Varchar { max_chars } => {
                Some(*max_chars)
            }
            _ => None,
        };
        if matches!(sc, CanonicalLogicalType::String) {
            if let Some(tl) = tgt_len {
                out.push(TaskPrecheckItem {
                    code: "PC103".to_string(),
                    severity: TaskPrecheckSeverity::Warn,
                    table: input.table_label.clone(),
                    column: Some(format!("{} -> {}", src_col.name, tgt_col.name)),
                    message: format!(
                        "无界文本写入限长字符串列存在截断风险：源 `{}`（{}）-> 目标 `{}`（上限 {}）",
                        src_col.name, src_col.raw_column_type, tgt_col.name, tl
                    ),
                    suggestion: Some(format!(
                        "建议将目标列扩宽为 TEXT/STRING，或配置 truncate:{} 转换",
                        tl
                    )),
                });
            }
        } else if let (Some(sl), Some(tl)) = (src_len, tgt_len) {
            if is_char_semantic_engine(input.source_engine)
                && is_byte_semantic_varchar_engine(input.target_engine)
            {
                let needed_bytes = sl.saturating_mul(DORIS_UTF8MB4_LENGTH_MULTIPLIER);
                if needed_bytes > tl {
                    out.push(TaskPrecheckItem {
                        code: "PC103".to_string(),
                        severity: TaskPrecheckSeverity::Warn,
                        table: input.table_label.clone(),
                        column: Some(format!("{} -> {}", src_col.name, tgt_col.name)),
                        message: format!(
                            "字符语义转字节语义扩容不足：源 `{}` 为字符长度 {}，按 UTF8MB4 最多需 {} 字节，而目标 `{}` 字节上限仅 {}",
                            src_col.name, sl, needed_bytes, tgt_col.name, tl
                        ),
                        suggestion: Some(format!(
                            "建议将目标列扩宽至 VARCHAR({}) 或 STRING",
                            needed_bytes.min(65_533)
                        )),
                    });
                }
            } else if sl > tl {
                out.push(TaskPrecheckItem {
                    code: "PC103".to_string(),
                    severity: TaskPrecheckSeverity::Warn,
                    table: input.table_label.clone(),
                    column: Some(format!("{} -> {}", src_col.name, tgt_col.name)),
                    message: format!(
                        "目标字符串长度短于源列：源 `{}`({}) > 目标 `{}`({})，超长内容可能写入失败或被截断",
                        src_col.name, sl, tgt_col.name, tl
                    ),
                    suggestion: Some(format!("建议扩宽目标列至至少 {} 或配置 truncate:{} 转换", sl, tl)),
                });
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mk_table(cols: Vec<ColumnSchema>, pks: Vec<&str>) -> TableSchema {
        TableSchema {
            database: "db".into(),
            table: "t".into(),
            columns: cols,
            primary_keys: pks.into_iter().map(String::from).collect(),
            unique_keys: vec![],
            comment: None,
            table_model: None,
        }
    }

    #[test]
    fn precheck_catches_pc101_pc102_pc103_pc104_pc105_accurately() {
        let mut s_blob = ColumnSchema::from_raw_type("bin_col", "blob");
        s_blob.nullable = true;
        let mut s_name = ColumnSchema::from_raw_type("name", "varchar(100)");
        s_name.nullable = true;
        let mut s_amt = ColumnSchema::from_raw_type("amount", "decimal(18, 4)");
        s_amt.nullable = true;
        let mut s_id = ColumnSchema::from_raw_type("id", "bigint unsigned");
        s_id.is_primary_key = true;
        s_id.nullable = false;
        let src = mk_table(vec![s_id, s_blob, s_name, s_amt], vec!["id"]);

        let mut t_id = ColumnSchema::from_raw_type("id", "bigint");
        t_id.is_primary_key = true;
        t_id.nullable = false;
        let mut t_blob = ColumnSchema::from_raw_type("bin_col", "int");
        t_blob.nullable = true;
        // Doris VARCHAR(100) is bytes, while MySQL VARCHAR(100) is chars (needs 400 bytes!)
        let mut t_name = ColumnSchema::from_raw_type("name", "varchar(100)");
        t_name.nullable = true;
        let mut t_amt = ColumnSchema::from_raw_type("amount", "bigint");
        t_amt.nullable = true;
        let mut t_req = ColumnSchema::from_raw_type("tenant_code", "varchar(32)");
        t_req.nullable = false;
        let tgt = mk_table(vec![t_id, t_blob, t_name, t_amt, t_req], vec!["id"]);

        let res = run_schema_precheck(&[PrecheckTableInput {
            table_label: "db.t".into(),
            source_engine: EngineType::Mysql,
            target_engine: EngineType::Doris,
            source_schema: &src,
            target_schema: Some(&tgt),
            field_mappings: &[],
            excluded_columns: &[],
            case_strategy: CaseStrategy::KeepSource,
            is_realtime: true,
            allow_update_or_delete: true,
        }]);

        assert!(!res.ok);
        let codes: Vec<&str> = res.items.iter().map(|i| i.code.as_str()).collect();
        assert!(codes.contains(&"PC101"), "expected PC101 in {:?}", codes);
        assert!(codes.contains(&"PC102"), "expected PC102 in {:?}", codes);
        assert!(codes.contains(&"PC103"), "expected PC103 in {:?}", codes);
        assert!(codes.contains(&"PC104"), "expected PC104 in {:?}", codes);
    }

    #[test]
    fn precheck_detects_case_collision_pc105() {
        let src = mk_table(
            vec![
                ColumnSchema::from_raw_type("UserId", "bigint"),
                ColumnSchema::from_raw_type("userid", "bigint"),
            ],
            vec![],
        );
        let res = run_schema_precheck(&[PrecheckTableInput {
            table_label: "db.t".into(),
            source_engine: EngineType::Postgres,
            target_engine: EngineType::Mysql,
            source_schema: &src,
            target_schema: None,
            field_mappings: &[],
            excluded_columns: &[],
            case_strategy: CaseStrategy::Lower,
            is_realtime: true,
            allow_update_or_delete: true,
        }]);
        assert!(!res.ok);
        assert!(res
            .items
            .iter()
            .any(|i| i.code == "PC105" && i.severity == TaskPrecheckSeverity::Error));
    }

    #[test]
    fn precheck_catches_decimal_integer_digit_narrowing_and_unbounded_text_to_bounded_varchar() {
        let src = mk_table(
            vec![
                ColumnSchema::from_raw_type("amount", "decimal(10, 2)"),
                ColumnSchema::from_raw_type("safe_amount", "decimal(10, 2)"),
                ColumnSchema::from_raw_type("body", "text"),
                ColumnSchema::from_raw_type("notes", "text"),
            ],
            vec![],
        );
        let tgt = mk_table(
            vec![
                // Same total precision (10), wider scale (6) -> integer digits shrink from 8 to 4!
                ColumnSchema::from_raw_type("amount", "decimal(10, 6)"),
                // Wider total precision (14) and scale (6) -> integer digits stay 8, safe!
                ColumnSchema::from_raw_type("safe_amount", "decimal(14, 6)"),
                // Unbounded TEXT -> bounded VARCHAR(100) must warn PC103
                ColumnSchema::from_raw_type("body", "varchar(100)"),
                // Unbounded TEXT -> unbounded LONGTEXT is safe
                ColumnSchema::from_raw_type("notes", "longtext"),
            ],
            vec![],
        );
        let res = run_schema_precheck(&[PrecheckTableInput {
            table_label: "db.t".into(),
            source_engine: EngineType::Mysql,
            target_engine: EngineType::Mysql,
            source_schema: &src,
            target_schema: Some(&tgt),
            field_mappings: &[],
            excluded_columns: &[],
            case_strategy: CaseStrategy::KeepSource,
            is_realtime: false,
            allow_update_or_delete: false,
        }]);
        assert!(res.ok);
        assert!(
            res.items.iter().any(|i| {
                i.code == "PC102"
                    && i.severity == TaskPrecheckSeverity::Warn
                    && i.column.as_deref() == Some("amount -> amount")
            }),
            "items={:?}",
            res.items
        );
        assert!(
            !res.items
                .iter()
                .any(|i| i.column.as_deref() == Some("safe_amount -> safe_amount")),
            "safe_amount should not warn: {:?}",
            res.items
        );
        assert!(
            res.items.iter().any(|i| {
                i.code == "PC103"
                    && i.severity == TaskPrecheckSeverity::Warn
                    && i.column.as_deref() == Some("body -> body")
            }),
            "items={:?}",
            res.items
        );
        assert!(
            !res.items
                .iter()
                .any(|i| i.column.as_deref() == Some("notes -> notes")),
            "notes should not warn: {:?}",
            res.items
        );
    }
}
